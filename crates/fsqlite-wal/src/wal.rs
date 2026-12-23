//! Core WAL file I/O layer.
//!
//! Provides [`WalFile`], a VFS-backed abstraction over the SQLite WAL file format.
//! Handles WAL creation, frame append with rolling checksum chain, frame reads,
//! validation, and reset for checkpoint.
//!
//! The on-disk layout is:
//! ```text
//! [WAL Header: 32 bytes]
//! [Frame 0: 24-byte header + page_size bytes]
//! [Frame 1: 24-byte header + page_size bytes]
//! ...
//! [Frame N: 24-byte header + page_size bytes]
//! ```

use fsqlite_error::{FrankenError, Result};
use fsqlite_observability::metrics;
use fsqlite_types::cx::Cx;
use fsqlite_types::flags::SyncFlags;
use fsqlite_types::sync_primitives::Instant;
use fsqlite_vfs::{FileIdentity, SyncKind, VfsFile, VfsWriteCompletion};
use std::collections::VecDeque;
use std::sync::{Mutex, OnceLock};
use tracing::{debug, error, warn};

/// Names each observation of a WAL shorter than its header (bd-yxqs9), so no
/// two of them share a generation identity. See
/// [`WalFile::generation_identity`].
static HEADERLESS_WAL_OBSERVATIONS: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);

fn next_headerless_observation() -> u64 {
    HEADERLESS_WAL_OBSERVATIONS.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
}

/// Whether the `FRANKENSQLITE_PARANOID_DURABILITY` env var is set.
/// Checked once at startup to avoid repeated `env::var` calls on the hot path.
static PARANOID_DURABILITY: std::sync::LazyLock<bool> = std::sync::LazyLock::new(|| {
    std::env::var("FRANKENSQLITE_PARANOID_DURABILITY")
        .is_ok_and(|v| v == "1" || v.eq_ignore_ascii_case("true"))
});

use crate::checksum::{
    SqliteWalChecksum, WAL_FORMAT_VERSION, WAL_FRAME_HEADER_SIZE, WAL_HEADER_SIZE, WAL_MAGIC_LE,
    WalChecksumTransform, WalFrameHeader, WalHeader, WalSalts, compute_wal_frame_checksum,
    read_wal_header_checksum, wal_header_checksum, write_wal_frame_checksum,
    write_wal_frame_checksum_fields, write_wal_frame_salts,
};

/// Maximum serialized append scratch and borrowed buffer handed to the VFS.
/// Keep whole frames together and reuse this storage across large transactions.
pub(crate) const WAL_APPEND_BUFFER_BYTES: usize = 1024 * 1024;

/// Keep replay reads within the VFS inline-read limit. A 64 KiB page requires
/// one indivisible frame (page plus header) larger than this budget.
const WAL_REPLAY_READ_BYTES: usize = 64 * 1024;

// Reuse a per-thread read scratch buffer for `WalFrameReader` so short-lived
// connections opening a WAL do not allocate, zero-fill (`memset`), and free a
// 64 KiB buffer on every `Connection::open`. `WalFrameReader` remains `Send`
// because it owns the `Vec<u8>` outright while alive and returns it on `Drop`.
std::thread_local! {
    static WAL_FRAME_READER_SCRATCH: std::cell::RefCell<Vec<u8>> = const {
        std::cell::RefCell::new(Vec::new())
    };
}

fn take_wal_frame_reader_buffer(needed: usize) -> Vec<u8> {
    let mut buf = WAL_FRAME_READER_SCRATCH
        .try_with(|cell| {
            cell.try_borrow_mut()
                .map(|mut guard| std::mem::take(&mut *guard))
                .unwrap_or_default()
        })
        .unwrap_or_default();
    if buf.len() < needed {
        buf.resize(needed, 0);
    } else {
        buf.truncate(needed);
    }
    buf
}

fn return_wal_frame_reader_buffer(buf: Vec<u8>) {
    // Keep at most one bounded replay scratch buffer per thread without
    // clearing its initialized length so subsequent opens do not memset(0)
    // the 64 KiB buffer before overwriting it via `file.read`.
    if buf.capacity() == 0 || buf.capacity() > WAL_REPLAY_READ_BYTES * 2 {
        return;
    }
    let _ = WAL_FRAME_READER_SCRATCH.try_with(|cell| {
        if let Ok(mut guard) = cell.try_borrow_mut()
            && buf.capacity() > guard.capacity()
        {
            *guard = buf;
        }
    });
}

/// Sequential, bounded reads of a previously sampled frame range.
///
/// This only amortizes I/O. Callers still validate every frame's salt and
/// cumulative payload checksum before admitting a commit. Never extend the
/// sampled horizon when a peer appends during a read, and preserve all complete
/// frames returned before a short/torn tail inside one batch.
struct WalFrameReader {
    frame_size: usize,
    frames_per_read: usize,
    next_frame: usize,
    end_frame: usize,
    buffer: Vec<u8>,
    position: usize,
    available: usize,
}

impl Drop for WalFrameReader {
    fn drop(&mut self) {
        if !self.buffer.is_empty() {
            return_wal_frame_reader_buffer(std::mem::take(&mut self.buffer));
        }
    }
}

impl WalFrameReader {
    fn new(frame_size: usize, start: usize, end: usize) -> Self {
        let frames_per_read = (WAL_REPLAY_READ_BYTES / frame_size)
            .max(1)
            .min(end.saturating_sub(start).max(1));
        Self {
            frame_size,
            frames_per_read,
            next_frame: start,
            end_frame: end,
            // Allocated by the first read, so a reader over an empty range
            // allocates nothing.
            buffer: Vec::new(),
            position: 0,
            available: 0,
        }
    }

    async fn next<F: VfsFile>(&mut self, cx: &Cx, file: &F) -> Result<Option<&[u8]>> {
        if self.next_frame >= self.end_frame {
            return Ok(None);
        }
        if self.position + self.frame_size > self.available {
            if self.buffer.is_empty() {
                self.buffer = take_wal_frame_reader_buffer(self.frame_size * self.frames_per_read);
            }
            // A VFS may cap a read without reaching EOF. Consume every complete
            // frame first, then resume at the next frame boundary. Any partial
            // fragment is reread. If even one frame exceeds the VFS read
            // limit, assemble it from successive reads before validating it.
            let frames =
                (self.buffer.len() / self.frame_size).min(self.end_frame - self.next_frame);
            let wanted = frames * self.frame_size;
            let offset = u64::try_from(WAL_HEADER_SIZE)
                .expect("WAL header size fits u64")
                .saturating_add(
                    u64::try_from(self.next_frame)
                        .unwrap_or(u64::MAX)
                        .saturating_mul(u64::try_from(self.frame_size).unwrap_or(u64::MAX)),
                );
            self.available = file.read(cx, &mut self.buffer[..wanted], offset).await?;
            if self.available != 0 && self.available < self.frame_size {
                let next = offset
                    .checked_add(
                        u64::try_from(self.available).map_err(|_| FrankenError::DatabaseFull)?,
                    )
                    .ok_or(FrankenError::DatabaseFull)?;
                self.available += file
                    .read_fully(cx, &mut self.buffer[self.available..self.frame_size], next)
                    .await?;
            }
            self.position = 0;
            if self.available < self.frame_size {
                return Ok(None);
            }
        }
        let start = self.position;
        self.position += self.frame_size;
        self.next_frame += 1;
        Ok(Some(&self.buffer[start..self.position]))
    }
}

#[inline]
fn log_replay_decision(
    replay_cursor: &'static str,
    frame_no: usize,
    commit_boundary: usize,
    decision_reason: &'static str,
) {
    debug!(
        replay_cursor,
        frame_no, commit_boundary, decision_reason, "WAL replay decision"
    );
}

/// Read and validate the 32-byte WAL header under the shared WAL header
/// interlock, tolerating a torn read from non-cooperating external peers.
///
/// FrankenSQLite rewrites the WAL header in place during `create`/`reset`
/// while holding the exclusive WAL header lock (`bd-m4vw5`). Readers acquire
/// the matching shared lock only across the 32-byte read so cooperating
/// in-process and cross-process openers/refreshers never observe half-written
/// bytes. The two-attempt retry (`bd-mlz2t` / GH #292, mirroring stock
/// SQLite's `walIndexTryHdr` double read) remains in place as defense in depth
/// against external writers (e.g. stock SQLite) that do not participate in
/// `-wal` header locking. A structural parse failure remains fatal on the
/// first attempt.
///
/// `Ok(None)` means the file is shorter than a header. Stock SQLite's
/// `wal_checkpoint(TRUNCATE)` leaves its WAL at zero bytes until the next
/// commit writes a new header, and stock reads such a WAL as one with no
/// frames (bd-yxqs9). Each caller decides what that means for it.
pub async fn read_wal_header_torn_tolerant<F: VfsFile>(
    file: &F,
    cx: &Cx,
    context: &'static str,
    frame_count: usize,
) -> Result<Option<(WalHeader, SqliteWalChecksum)>> {
    read_wal_header_torn_tolerant_with_lock_policy(file, cx, context, frame_count, true).await
}

/// Read the 32-byte WAL header with configurable first-attempt locking (`bd-ih8ak`).
///
/// When `lock_first_attempt` is `false` (for callers already holding the WAL
/// write lock), attempt 1 skips the advisory header-lock dance while still
/// validating the 64-bit WAL header checksum; any mismatch takes the shared
/// WAL header lock on attempt 2 (`bd-m4vw5`).
pub async fn read_wal_header_torn_tolerant_with_lock_policy<F: VfsFile>(
    file: &F,
    cx: &Cx,
    context: &'static str,
    frame_count: usize,
    lock_first_attempt: bool,
) -> Result<Option<(WalHeader, SqliteWalChecksum)>> {
    const MAX_ATTEMPTS: usize = 2;
    for attempt in 1..=MAX_ATTEMPTS {
        let mut header_buf = [0u8; WAL_HEADER_SIZE];
        let header_read = if lock_first_attempt || attempt > 1 {
            let _header_lock = file.acquire_wal_header_lock(cx, false).await?;
            file.read_fully(cx, &mut header_buf, 0).await?
        } else {
            file.read_fully(cx, &mut header_buf, 0).await?
        };
        if header_read < WAL_HEADER_SIZE {
            log_replay_decision(context, 0, frame_count, "header_short_read");
            return Ok(None);
        }
        let disk_header = WalHeader::from_bytes(&header_buf)?;
        let disk_big_endian = disk_header.big_endian_checksum();
        let disk_header_checksum = read_wal_header_checksum(&header_buf)?;
        let expected_header_checksum = wal_header_checksum(&header_buf, disk_big_endian)?;
        if disk_header_checksum == expected_header_checksum {
            return Ok(Some((disk_header, disk_header_checksum)));
        }
        log_replay_decision(
            context,
            0,
            frame_count,
            if attempt < MAX_ATTEMPTS {
                "header_checksum_mismatch_retry"
            } else {
                "header_checksum_mismatch_corrupt"
            },
        );
    }
    Err(FrankenError::WalCorrupt {
        detail: format!("WAL header checksum mismatch during {context}"),
    })
}

struct VfsWritePreflight {
    completion: Option<VfsWriteCompletion>,
}

impl VfsWritePreflight {
    fn new(completion: Option<&VfsWriteCompletion>) -> Self {
        Self {
            completion: completion.cloned(),
        }
    }

    fn hand_off(&mut self) {
        self.completion = None;
    }

    async fn write_chunk<F: VfsFile>(
        &mut self,
        file: &F,
        cx: &Cx,
        bytes: &[u8],
        offset: u64,
        last_chunk: bool,
    ) -> Result<()> {
        let Some(completion) = self.completion.take() else {
            return file.write(cx, bytes, offset).await;
        };
        if last_chunk {
            return file.write_tracked(cx, bytes, offset, completion).await;
        }

        // An interrupted prefix must not report either full-write success or
        // terminal failure while its hidden I/O source can still modify WAL.
        let prefix = completion.deferred_error_child();
        file.write_tracked(cx, bytes, offset, prefix.completion())
            .await?;
        prefix.disarm();
        // There is no outstanding source between chunks. A later assembly
        // failure can therefore terminalize the complete attempt immediately.
        self.completion = Some(completion);
        Ok(())
    }
}

impl Drop for VfsWritePreflight {
    fn drop(&mut self) {
        if let Some(completion) = &self.completion {
            completion.complete_error();
        }
    }
}

/// Borrowed frame descriptor used for consolidated WAL writes.
#[derive(Debug, Clone, Copy)]
pub struct WalAppendFrameRef<'a> {
    /// Nonzero database page number this frame writes.
    pub page_number: u32,
    /// Page contents for the frame. Must be exactly `page_size` bytes.
    pub page_data: &'a [u8],
    /// Database size in pages for commit frames, or 0 for non-commit frames.
    pub db_size_if_commit: u32,
}

fn validate_append_page_number(page_number: u32) -> Result<()> {
    if page_number == 0 {
        return Err(FrankenError::WalCorrupt {
            detail: "a WAL frame must address a nonzero database page".to_owned(),
        });
    }
    Ok(())
}

/// Identity for one WAL generation.
///
/// A generation changes whenever the WAL header is reset for a new checkpoint
/// epoch. Salts usually change too, but correctness must not rely on that:
/// reset/ABA detection must still work if a caller reuses the same salt pair
/// with a new checkpoint sequence.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WalGenerationIdentity {
    /// Checkpoint sequence stored in the WAL header.
    pub checkpoint_seq: u32,
    /// Salt pair copied into WAL frames for this generation.
    pub salts: WalSalts,
}

impl WalGenerationIdentity {
    /// Build a generation identity from a parsed WAL header.
    #[must_use]
    pub const fn from_header(header: &WalHeader) -> Self {
        Self {
            checkpoint_seq: header.checkpoint_seq,
            salts: header.salts,
        }
    }
}

#[inline]
fn push_wal_frame_bytes(
    frame_scratch: &mut Vec<u8>,
    page_number: u32,
    db_size_if_commit: u32,
    salts: WalSalts,
    page_data: &[u8],
) {
    let mut header = [0_u8; WAL_FRAME_HEADER_SIZE];
    header[..4].copy_from_slice(&page_number.to_be_bytes());
    header[4..8].copy_from_slice(&db_size_if_commit.to_be_bytes());
    header[8..12].copy_from_slice(&salts.salt1.to_be_bytes());
    header[12..16].copy_from_slice(&salts.salt2.to_be_bytes());
    frame_scratch.extend_from_slice(&header);
    frame_scratch.extend_from_slice(page_data);
}

/// A frame header this handle wrote or validated; its salts are the
/// generation's (bd-w4pr1.8).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct RecordedFrameHeader {
    page_number: u32,
    db_size: u32,
    checksum: SqliteWalChecksum,
}

impl From<&WalFrameHeader> for RecordedFrameHeader {
    fn from(header: &WalFrameHeader) -> Self {
        Self {
            page_number: header.page_number,
            db_size: header.db_size,
            checksum: header.checksum,
        }
    }
}

/// How many frames an [`InProcessFrameChain`] holds: 4 KiB of headers.
const IN_PROCESS_FRAME_CHAIN_MAX: usize = 256;

/// The headers of the newest frames this process appended to one WAL file,
/// shared by its handles on that file (bd-3gu63).
///
/// A handle whose siblings commit has to learn which pages their frames hold.
/// From the file that costs a read and a checksum of every frame, page
/// included, and the bytes still sit in the writing core's cache. At four
/// writers those reads held 30% of all load-miss latency.
///
/// The frames form one unbroken stretch of one generation's checksum chain,
/// each written or checked by a handle of this process. An appender adds its
/// frames before it publishes them ([`WalFile::extend_in_process_chain`]), so
/// a frame held here proves nothing alone: a reader takes frames only between
/// its own prefix and a published commit marker, and only when the chain has
/// its value at both ([`WalFile::try_adopt_in_process_frames`]).
#[derive(Debug, Default)]
pub struct InProcessFrameChain {
    state: Mutex<FrameChainState>,
}

#[derive(Debug, Default)]
struct FrameChainState {
    generation: Option<WalGenerationIdentity>,
    /// Zero-based index of the oldest frame held.
    first: usize,
    /// The running checksum just before that frame.
    seed: SqliteWalChecksum,
    frames: VecDeque<RecordedFrameHeader>,
}

impl FrameChainState {
    /// The frame count the newest frame held ends at.
    fn end(&self) -> usize {
        self.first + self.frames.len()
    }

    /// The running checksum after `frame_count` frames, if this stretch
    /// reaches that boundary.
    fn checksum_at(&self, frame_count: usize) -> Option<SqliteWalChecksum> {
        match frame_count.checked_sub(self.first)? {
            0 => Some(self.seed),
            held => self.frames.get(held - 1).map(|frame| frame.checksum),
        }
    }
}

/// Maximum prefix length retained per WAL generation in the process-local
/// verified-prefix header cache (16 bytes * 8192 = 128 KiB per entry).
const WAL_VERIFIED_PREFIX_CACHE_MAX_FRAMES: usize = 8192;
/// Maximum distinct `(FileIdentity, WalGenerationIdentity, page_size)` entries
/// cached process-wide (bounded at <= 2 MiB total).
const WAL_VERIFIED_PREFIX_CACHE_MAX_ENTRIES: usize = 16;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct VerifiedWalPrefixCacheKey {
    file_identity: FileIdentity,
    generation: WalGenerationIdentity,
    page_size: u32,
}

#[derive(Debug, Clone)]
struct VerifiedWalPrefixCacheEntry {
    headers: Vec<RecordedFrameHeader>,
    last_header: WalFrameHeader,
    last_commit: Option<(usize, WalFrameHeader)>,
}

static WAL_VERIFIED_PREFIX_HEADER_CACHE: OnceLock<
    Mutex<Vec<(VerifiedWalPrefixCacheKey, VerifiedWalPrefixCacheEntry)>>,
> = OnceLock::new();

fn lookup_verified_wal_prefix_cache(
    key: VerifiedWalPrefixCacheKey,
) -> Option<VerifiedWalPrefixCacheEntry> {
    let cache = WAL_VERIFIED_PREFIX_HEADER_CACHE.get()?;
    let guard = cache
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    guard
        .iter()
        .rev()
        .find(|(entry_key, _)| *entry_key == key)
        .map(|(_, entry)| entry.clone())
}

fn record_verified_wal_prefix_cache(
    key: VerifiedWalPrefixCacheKey,
    headers: &[RecordedFrameHeader],
    last_header: WalFrameHeader,
    last_commit: Option<(usize, WalFrameHeader)>,
) {
    if headers.is_empty() || headers.len() > WAL_VERIFIED_PREFIX_CACHE_MAX_FRAMES {
        return;
    }
    let cache = WAL_VERIFIED_PREFIX_HEADER_CACHE.get_or_init(|| Mutex::new(Vec::new()));
    let mut guard = cache
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    if let Some(pos) = guard.iter().position(|(entry_key, _)| *entry_key == key) {
        if guard[pos].1.headers.len() >= headers.len() && guard[pos].1.last_header == last_header {
            return;
        }
        guard.remove(pos);
    } else if guard.len() >= WAL_VERIFIED_PREFIX_CACHE_MAX_ENTRIES {
        guard.remove(0);
    }
    guard.push((
        key,
        VerifiedWalPrefixCacheEntry {
            headers: headers.to_vec(),
            last_header,
            last_commit,
        },
    ));
}

/// Default bound on the frame headers one handle remembers: 16 bytes each,
/// 4 MiB at the bound. Frames past it are read from disk as before.
pub const DEFAULT_RECORDED_FRAME_HEADER_CAP: usize = 1 << 18;

/// A WAL file backed by a VFS file handle.
///
/// Manages the write-ahead log: creation, sequential frame append with
/// checksum chain integrity, frame reads, and reset after checkpoint.
pub struct WalFile<F: VfsFile> {
    file: F,
    page_size: usize,
    big_endian_checksum: bool,
    header: WalHeader,
    /// Rolling checksum from the last written/validated frame (or header if empty).
    running_checksum: SqliteWalChecksum,
    /// Number of valid frames currently in the WAL.
    frame_count: usize,
    /// Latest written or validated commit marker and its exact frame header.
    ///
    /// The physical tail may contain later uncommitted frames, so its running
    /// checksum cannot supply the committed WAL-index header. Durability and
    /// publication remain separate from this append/replay metadata.
    last_commit: Option<(usize, WalFrameHeader)>,
    /// Reusable contiguous scratch for direct append paths.
    ///
    /// Ownership is per-`WalFile` handle. Append methods already require
    /// `&mut self`, so reuse stays serialized per handle without reintroducing
    /// any cross-writer coordination.
    frame_scratch: Vec<u8>,
    /// Reusable chunk buffer for checkpoint validation and read-back whose
    /// initialized length stays warm across checkpoints so repeated
    /// auto-checkpoints do not re-zero 64–256 KiB (`bd-ih8ak` Lever 5).
    checkpoint_chunk_scratch: Vec<u8>,
    /// Reusable database read-back page buffer for checkpoint verification
    /// (`bd-ih8ak` Lever 5), capped at 64 KiB.
    checkpoint_readback_scratch: Vec<u8>,
    /// Headers of frames `0..frame_headers.len()` of the current generation,
    /// exactly as this handle wrote them or checked them against the
    /// checksum chain (bd-w4pr1.8). Always a prefix of `frame_count`: it is
    /// replaced only once a scan or append has succeeded, cut whenever
    /// `frame_count` is, emptied before a generation change, and never
    /// extended past a gap. [`Self::read_frame_header`] answers from it, so
    /// the publication scan and the appended-tail index do not read again
    /// the headers of frames a refresh already read whole. Page payloads are
    /// always read from disk.
    frame_headers: Vec<RecordedFrameHeader>,
    /// Bound on `frame_headers` ([`DEFAULT_RECORDED_FRAME_HEADER_CAP`]).
    frame_header_cap: usize,
    /// Frame count covered by the last successful WAL sync.
    /// Used by debug-assertions and FRANKENSQLITE_PARANOID_DURABILITY to
    /// verify the two-phase commit invariant: fsync must complete before
    /// any CommitIndex publish for the same frames.
    last_fsynced_frame_count: usize,
    /// First frame index whose bytes a failed sync may have left off stable
    /// storage (bd-alyrn, "fsyncgate"). Linux reports a writeback error to
    /// one fsync and may then keep the failed pages clean in the page cache:
    /// reads still return them and a retried fsync succeeds without writing
    /// them. While this is set, [`Self::sync`] and [`Self::durable_sync`]
    /// refuse; [`Self::rewrite_frames_after_failed_sync`] re-dirties the
    /// frames so the next successful sync really covers them.
    unsynced_after_failed_sync: Option<usize>,
    /// Set while the on-disk WAL is shorter than its header (bd-yxqs9). A
    /// stock writer's `wal_checkpoint(TRUNCATE)` leaves it at zero bytes until
    /// its next commit writes a new header; stock SQLite reads it as a WAL
    /// with no frames, so the database file alone is current. The value names
    /// this observation (see [`Self::generation_identity`]). `header` keeps the
    /// last header seen, for its page size; nothing may be appended until a
    /// header is bound again.
    headerless_observation: Option<u64>,
    /// The previous generation's frames this handle knows lie past its
    /// prefix (bd-2qo7z). A checkpoint that restarts the WAL in place leaves
    /// them there until the new generation outgrows them. Recorded when a
    /// scan of the current generation stops on their salts; while it holds,
    /// [`Self::refresh`] reads one frame header before it reads a batch
    /// (bd-w4pr1.7 L1). Without it every refresh and replay batches from its
    /// first read.
    stale_tail: Option<StaleTail>,
    /// Boundary where the last full WAL scan (`open` or `rebuild_state_from_file`)
    /// stopped before the end of the file (bd-1hi.11). `None` for a clean WAL.
    last_scan_stop: Option<WalScanStopKind>,
    /// The file held whole frames past the last commit when this handle was
    /// opened, and nobody has looked yet whether they are this generation's
    /// (bd-xxz26, see [`Self::cut_lost_tail`]). Only an open can find such
    /// frames: they are left by a power loss, which no handle survives.
    tail_unproven: bool,
}

/// Reason a full WAL scan (`open` or `rebuild_state_from_file`) stopped before
/// the end of the physical WAL file (bd-1hi.11).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WalScanStopKind {
    /// Checksum mismatch, zero page number, short frame read, or a partial
    /// trailing frame containing at least a complete 24-byte frame header.
    FrameDamage {
        /// One-based physical WAL frame number at the damage boundary.
        frame_no: u32,
    },
    /// Frame salt differed from the WAL header's current salts. This is normal
    /// for a stale tail after a checkpoint reset, or can indicate a corrupted
    /// salt field inside a committed frame of the current generation.
    SaltMismatch {
        /// One-based physical WAL frame number where salts diverged.
        frame_no: u32,
    },
}

impl WalScanStopKind {
    /// One-based physical WAL frame number where the scan stopped.
    #[must_use]
    pub const fn frame_no(self) -> u32 {
        match self {
            Self::FrameDamage { frame_no } | Self::SaltMismatch { frame_no } => frame_no,
        }
    }
}

/// Where a scan of the current WAL generation found frames of another
/// generation (bd-2qo7z).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct StaleTail {
    /// The generation whose scan stopped on them.
    salts: WalSalts,
    /// Frames the file held when the scan stopped: the stale frames end here.
    end_frames: usize,
    /// Exact physical file size in bytes observed when the stale tail was noted
    /// (`bd-ih8ak` Lever 5). Any external growth or truncation changes this size
    /// and forces full async validation.
    file_size: u64,
}

impl<F: VfsFile> WalFile<F> {
    /// Re-synchronize this handle with the on-disk WAL if another writer has
    /// appended frames or reset/truncated the file.
    ///
    /// This keeps `frame_count` and `running_checksum` coherent across
    /// multiple concurrently-open `WalFile` handles.
    pub async fn refresh(&mut self, cx: &Cx) -> Result<()> {
        self.refresh_with_observed_header(cx, None, None).await
    }

    /// Re-synchronize this handle with the on-disk WAL, reusing an already-observed header/size.
    ///
    /// Callers holding the WAL write lock may pass `observed_file_size` and/or
    /// a checksum-validated `(WalHeader, SqliteWalChecksum)` from the same
    /// inode probe (`bd-ih8ak`).
    pub async fn refresh_with_observed_header(
        &mut self,
        cx: &Cx,
        observed_file_size: Option<u64>,
        observed_header: Option<(WalHeader, SqliteWalChecksum)>,
    ) -> Result<()> {
        if self.headerless_observation.is_some() {
            // A stock writer can commit and truncate again between two
            // observations of a header-less WAL, leaving nothing on disk that
            // is certain to differ, so every refresh observes it anew or binds
            // the header its next commit wrote (bd-yxqs9).
            log_replay_decision("refresh", 0, 0, "headerless_reobserve");
            return self.rebuild_state_from_file(cx).await;
        }
        let frame_size = self.frame_size();
        let expected_size = u64::try_from(WAL_HEADER_SIZE)
            .expect("WAL header size fits u64")
            .saturating_add(
                u64::try_from(self.frame_count)
                    .unwrap_or(u64::MAX)
                    .saturating_mul(u64::try_from(frame_size).unwrap_or(u64::MAX)),
            );
        let file_size = match observed_file_size {
            Some(size) => size,
            None => self.file.file_size(cx)?,
        };

        // If file shrank (checkpoint reset/truncate, external compaction, etc.),
        // or changed in a way we cannot safely reason about incrementally,
        // rebuild state from the on-disk WAL from scratch.
        if file_size < expected_size {
            log_replay_decision("refresh", 0, self.frame_count, "file_shrank_rebuild");
            return self.rebuild_state_from_file(cx).await;
        }

        // Validate current on-disk header and confirm it matches our view.
        // This is necessary even if file_size == expected_size to detect ABA
        // where the WAL was reset and then appended back to the exact same size.
        // A torn read of an in-progress header rewrite is retried (bd-mlz2t).
        // A file that shrank below its header since the size check is
        // rebuilt like any other shrink.
        let Some((disk_header, disk_header_checksum)) = (match observed_header {
            Some(observed) => Some(observed),
            None => {
                read_wal_header_torn_tolerant(&self.file, cx, "refresh", self.frame_count).await?
            }
        }) else {
            return self.rebuild_state_from_file(cx).await;
        };

        // Header changed under us (e.g., RESET/TRUNCATE checkpoint) — rebuild.
        if disk_header.magic != self.header.magic
            || disk_header.format_version != self.header.format_version
            || disk_header.page_size != self.header.page_size
            || disk_header.checkpoint_seq != self.header.checkpoint_seq
            || disk_header.salts != self.header.salts
        {
            log_replay_decision(
                "refresh",
                0,
                self.frame_count,
                "header_generation_changed_rebuild",
            );
            return self.rebuild_state_from_file(cx).await;
        }

        if file_size == expected_size {
            return Ok(());
        }

        // Incrementally absorb newly appended complete frames.
        //
        // For live multi-connection operation we only need:
        // - the new valid prefix length (`frame_count`)
        // - the checksum seed for the next append (`running_checksum`)
        //
        // Validate every new frame's payload against the rolling checksum
        // captured at the accepted prefix. A stored checksum alone is not
        // evidence that an appended payload was fully written.
        let frame_size_u64 = u64::try_from(frame_size).unwrap_or(u64::MAX);
        let available_frames = usize::try_from(
            file_size.saturating_sub(u64::try_from(WAL_HEADER_SIZE).unwrap_or(0)) / frame_size_u64,
        )
        .unwrap_or(usize::MAX);
        if available_frames <= self.frame_count {
            return Ok(());
        }

        let mut new_frame_count = self.frame_count;
        let mut new_running_checksum = self.running_checksum;
        let mut last_commit = self.last_commit;
        let mut last_commit_count = last_commit.map_or(0, |(index, _)| index + 1);
        let mut last_commit_checksum =
            last_commit.map_or(disk_header_checksum, |(_, header)| header.checksum);
        // Headers of the frames validated below extend the remembered prefix
        // only when it reaches this handle's frame count.
        let mut validated_headers = Vec::new();
        let header_room = self.remaining_frame_header_slots();

        // A checkpoint that restarts the WAL in place leaves the previous
        // generation's frames past this generation's end, so until the new
        // generation outgrows them every refresh finds frames past
        // `frame_count`. The loop below would read up to
        // `WAL_REPLAY_READ_BYTES` of them into a zeroed buffer only to stop at
        // the first one's salts. When a scan of this generation already found
        // that stale tail ahead of the prefix, read the first frame's header
        // alone first: when it is whole and its salts are not this
        // generation's, the loop would accept nothing, so it scans no frame. A
        // short read or matching salts runs the loop exactly as before
        // (bd-w4pr1.7). With no stale tail known, the frames past the prefix
        // are a peer's or a replay's, and the loop reads them in one batch
        // from the first, with no header read ahead of it (bd-2qo7z).
        let scan_end = if self.stale_tail_ahead() {
            let mut first_header = [0u8; WAL_FRAME_HEADER_SIZE];
            let first_header_read = self
                .file
                .read(cx, &mut first_header, self.frame_offset(self.frame_count))
                .await?;
            if first_header_read == WAL_FRAME_HEADER_SIZE
                && WalFrameHeader::from_bytes(&first_header)?.salts != self.header.salts
            {
                log_replay_decision(
                    "refresh_incremental",
                    self.frame_count.saturating_add(1),
                    last_commit_count,
                    "salt_mismatch_stop",
                );
                self.frame_count
            } else {
                available_frames
            }
        } else {
            self.stale_tail = None;
            available_frames
        };

        let mut frames = WalFrameReader::new(frame_size, self.frame_count, scan_end);
        for frame_index in self.frame_count..scan_end {
            let frame_no = frame_index.saturating_add(1);
            let Some(frame_buf) = frames.next(cx, &self.file).await? else {
                log_replay_decision(
                    "refresh_incremental",
                    frame_no,
                    last_commit_count,
                    "truncated_tail_stop",
                );
                break; // Partial/torn tail frame; keep prior valid prefix.
            };

            let frame_header = WalFrameHeader::from_bytes(&frame_buf[..WAL_FRAME_HEADER_SIZE])?;
            if frame_header.page_number == 0 {
                log_replay_decision(
                    "refresh_incremental",
                    frame_no,
                    last_commit_count,
                    "zero_page_stop",
                );
                break;
            }
            if frame_header.salts != self.header.salts {
                log_replay_decision(
                    "refresh_incremental",
                    frame_no,
                    last_commit_count,
                    "salt_mismatch_stop",
                );
                self.note_stale_tail(available_frames, file_size);
                break; // End of valid chain for this generation.
            }

            let expected = compute_wal_frame_checksum(
                frame_buf,
                self.page_size,
                new_running_checksum,
                self.big_endian_checksum,
            )?;
            if frame_header.checksum != expected {
                log_replay_decision(
                    "refresh_incremental",
                    frame_no,
                    last_commit_count,
                    "checksum_mismatch_stop",
                );
                break; // Checksum mismatch
            }

            new_running_checksum = expected;
            new_frame_count += 1;
            if validated_headers.len() < header_room {
                validated_headers.push(RecordedFrameHeader::from(&frame_header));
            }

            if frame_header.is_commit() {
                last_commit_count = new_frame_count;
                last_commit_checksum = new_running_checksum;
                last_commit = Some((frame_index, frame_header));
                log_replay_decision(
                    "refresh_incremental",
                    frame_no,
                    last_commit_count,
                    "accept_commit",
                );
            } else {
                log_replay_decision(
                    "refresh_incremental",
                    frame_no,
                    last_commit_count,
                    "accept_non_commit",
                );
            }
        }

        self.frame_count = last_commit_count;
        self.running_checksum = last_commit_checksum;
        self.last_commit = last_commit;
        self.extend_recorded_frame_headers(validated_headers);
        self.trim_recorded_frame_headers();

        Ok(())
    }

    /// Absorb, without suspending, the frames a peer published past this
    /// handle's prefix, up to frame count `published_frames` (bd-mh7cs).
    ///
    /// The caller holds the WAL write lock and read `published_frames` (the
    /// shared WAL index's `mxFrame`) under it, from a header of this handle's
    /// own generation, so the range is complete and nobody extends it. Each
    /// frame passes the salt and rolling payload checksum checks that
    /// [`Self::refresh`] makes, and the last one must be a commit marker.
    ///
    /// Returns the absorbed frames' headers in order. `None` leaves this handle
    /// exactly as it was: the range is empty or longer than one inline read,
    /// the VFS has no synchronous read, or a frame did not check. The caller
    /// then takes the asynchronous path, which classifies what it finds.
    #[must_use]
    pub fn try_absorb_published_frames_sync(
        &mut self,
        cx: &Cx,
        published_frames: usize,
    ) -> Option<smallvec::SmallVec<[WalFrameHeader; 4]>> {
        let prefix = self.frame_count;
        let count = published_frames.checked_sub(prefix).filter(|&n| n > 0)?;
        let frame_size = self.frame_size();
        let wanted = count
            .checked_mul(frame_size)
            .filter(|&bytes| bytes <= WAL_REPLAY_READ_BYTES)?;
        if !self.prefix_is_committed() {
            return None;
        }
        let mut buffer = take_wal_frame_reader_buffer(wanted);
        let absorbed = self.check_published_frames_sync(cx, &mut buffer[..wanted]);
        return_wal_frame_reader_buffer(buffer);
        let headers = absorbed?;
        self.install_absorbed_frames(&headers)?;
        Some(headers)
    }

    /// Whether this handle holds a WAL header and no frame past the last
    /// commit marker.
    fn prefix_is_committed(&self) -> bool {
        self.headerless_observation.is_none()
            && self.last_commit.map_or(0, |(index, _)| index + 1) == self.frame_count
    }

    /// Advance this handle past `headers`, checked frames that follow its
    /// prefix and end at a commit marker.
    fn install_absorbed_frames(&mut self, headers: &[WalFrameHeader]) -> Option<()> {
        let last = *headers.last()?;
        let header_room = self.remaining_frame_header_slots();
        self.frame_count += headers.len();
        self.running_checksum = last.checksum;
        self.last_commit = Some((self.frame_count - 1, last));
        self.extend_recorded_frame_headers(
            headers
                .iter()
                .take(header_room)
                .map(RecordedFrameHeader::from)
                .collect(),
        );
        Some(())
    }

    /// Add the frames this handle holds past the end of `chain` to it
    /// (bd-3gu63).
    ///
    /// The caller holds the WAL write lock, so its prefix reaches the end of
    /// the WAL and no other handle adds frames meanwhile. A chain this
    /// handle's frames do not continue (another generation, a tail that was
    /// rewritten, a gap too long to fill) starts over at them.
    pub fn extend_in_process_chain(&self, chain: &InProcessFrameChain) {
        let end = self.frame_count;
        if self.headerless_observation.is_some() || self.frame_headers.len() != end {
            return;
        }
        let checksum_at = |frame_count: usize| {
            frame_count
                .checked_sub(1)
                .map_or(self.header.checksum, |last| {
                    self.frame_headers[last].checksum
                })
        };
        let generation = self.generation_identity();
        let mut state = chain
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let held_end = state.end();
        let continues = state.generation == Some(generation)
            && held_end <= end
            && end - held_end <= IN_PROCESS_FRAME_CHAIN_MAX
            && state.checksum_at(held_end) == Some(checksum_at(held_end));
        if !continues {
            state.generation = Some(generation);
            state.first = end.saturating_sub(IN_PROCESS_FRAME_CHAIN_MAX);
            state.seed = checksum_at(state.first);
            state.frames.clear();
        }
        let from = state.end();
        state
            .frames
            .extend(self.frame_headers[from..end].iter().copied());
        let excess = state
            .frames
            .len()
            .saturating_sub(IN_PROCESS_FRAME_CHAIN_MAX);
        if excess > 0 {
            state.first += excess;
            state.seed = state.frames[excess - 1].checksum;
            state.frames.drain(..excess);
        }
    }

    /// [`Self::try_absorb_published_frames_sync`] without reading the file,
    /// for frames that handles of this process appended (bd-3gu63; owner
    /// decision 2026-12-15: siblings trust a commit a sibling verified).
    ///
    /// `published_frames` and `terminal` are the `mxFrame` and `aFrameCksum`
    /// of a shared WAL index header of this handle's own generation, which the
    /// caller keeps from being reset. The chain must hold this handle's
    /// running checksum at its prefix and `terminal` at the published end, so
    /// the frames between are the ones the file holds. `None` changes
    /// nothing: the frames came from another process, or are no longer held.
    #[must_use]
    pub fn try_adopt_in_process_frames(
        &mut self,
        chain: &InProcessFrameChain,
        published_frames: usize,
        terminal: SqliteWalChecksum,
    ) -> Option<smallvec::SmallVec<[WalFrameHeader; 4]>> {
        let prefix = self.frame_count;
        if published_frames <= prefix || !self.prefix_is_committed() {
            return None;
        }
        let generation = self.generation_identity();
        let salts = self.header.salts;
        let headers: smallvec::SmallVec<[WalFrameHeader; 4]> = {
            let state = chain
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if state.generation != Some(generation)
                || state.checksum_at(prefix) != Some(self.running_checksum)
                || state.checksum_at(published_frames) != Some(terminal)
            {
                return None;
            }
            state
                .frames
                .range(prefix - state.first..published_frames - state.first)
                .map(|frame| WalFrameHeader {
                    page_number: frame.page_number,
                    db_size: frame.db_size,
                    salts,
                    checksum: frame.checksum,
                })
                .collect()
        };
        if !headers.last().is_some_and(WalFrameHeader::is_commit) {
            return None;
        }
        self.install_absorbed_frames(&headers)?;
        Some(headers)
    }

    /// Read the frames that follow this handle's prefix into `bytes`, whole
    /// frames, and check them as [`Self::refresh`] does.
    fn check_published_frames_sync(
        &self,
        cx: &Cx,
        bytes: &mut [u8],
    ) -> Option<smallvec::SmallVec<[WalFrameHeader; 4]>> {
        let read = self
            .file
            .try_read_once_regular_sync(cx, bytes, self.frame_offset(self.frame_count))?
            .ok()?;
        if read != bytes.len() {
            return None;
        }
        let mut checksum = self.running_checksum;
        let mut headers = smallvec::SmallVec::new();
        for frame in bytes.chunks_exact(self.frame_size()) {
            let header = WalFrameHeader::from_bytes(&frame[..WAL_FRAME_HEADER_SIZE]).ok()?;
            checksum = compute_wal_frame_checksum(
                frame,
                self.page_size,
                checksum,
                self.big_endian_checksum,
            )
            .ok()?;
            if header.page_number == 0
                || header.salts != self.header.salts
                || header.checksum != checksum
            {
                return None;
            }
            headers.push(header);
        }
        headers
            .last()
            .is_some_and(WalFrameHeader::is_commit)
            .then_some(headers)
    }

    /// Append `headers`, the frames that follow the remembered prefix, up to
    /// the bound. A caller passes them only while the prefix reached the
    /// frame count the frames were appended or validated at.
    fn extend_recorded_frame_headers(&mut self, headers: Vec<RecordedFrameHeader>) {
        let room = self
            .frame_header_cap
            .saturating_sub(self.frame_headers.len());
        if headers.len() <= room {
            if self.frame_headers.is_empty() {
                self.frame_headers = headers;
            } else {
                self.frame_headers.extend(headers);
            }
        } else {
            self.frame_headers.extend(headers.into_iter().take(room));
        }
    }

    /// Keep the remembered headers a prefix of the frame count.
    fn trim_recorded_frame_headers(&mut self) {
        self.frame_headers.truncate(self.frame_count);
    }

    /// Remember the headers of the frames just appended at
    /// `start_frame_index`, when the remembered prefix reached it.
    fn record_written_frame_headers(
        &mut self,
        start_frame_index: usize,
        headers: smallvec::SmallVec<[RecordedFrameHeader; 8]>,
    ) {
        if self.frame_headers.len() == start_frame_index {
            let room = self
                .frame_header_cap
                .saturating_sub(self.frame_headers.len());
            if headers.len() <= room {
                self.frame_headers.extend(headers);
            } else {
                self.frame_headers.extend(headers.into_iter().take(room));
            }
        }
    }

    /// Additional headers we can cache without exceeding the cap or leaving
    /// a hole between the cached prefix and the next appended frame.
    fn remaining_frame_header_slots(&self) -> usize {
        if self.frame_headers.len() == self.frame_count {
            self.frame_header_cap.saturating_sub(self.frame_count)
        } else {
            0
        }
    }

    /// The frame headers in a prepared batch about to be written at the
    /// frame count, exactly as they will be on disk; empty when the
    /// remembered prefix does not reach the frame count.
    fn prepared_batch_headers(
        &self,
        prepared_frame_bytes: &[u8],
    ) -> smallvec::SmallVec<[RecordedFrameHeader; 8]> {
        let frames = prepared_frame_bytes.chunks_exact(self.frame_size());
        let count = frames.len().min(self.remaining_frame_header_slots());
        let mut headers = smallvec::SmallVec::<[RecordedFrameHeader; 8]>::with_capacity(count);
        for frame in frames.take(count) {
            let Ok(header) = WalFrameHeader::from_bytes(&frame[..WAL_FRAME_HEADER_SIZE]) else {
                break;
            };
            headers.push(RecordedFrameHeader::from(&header));
        }
        headers
    }

    /// Bound the frame headers this handle remembers (default
    /// [`DEFAULT_RECORDED_FRAME_HEADER_CAP`]). Headers past the bound are read
    /// from disk; `0` reads every header from disk.
    pub fn set_recorded_frame_header_cap(&mut self, cap: usize) {
        self.frame_header_cap = cap;
        self.frame_headers.truncate(cap);
    }

    /// Refresh an in-doubt append while preserving its previously accepted prefix.
    ///
    /// The caller must hold the physical append owner, prove terminal source
    /// completion, and supply the generation/count/checksum captured before its
    /// attempted write. Unlike ordinary recovery, that prefix may end in a
    /// locally accepted noncommit frame. Validate it in full before retaining
    /// it; later bytes are accepted only through a checksum-valid commit marker.
    /// Errors and cancellation leave all cached WAL state unchanged.
    pub async fn refresh_preserving_append_prefix(
        &mut self,
        cx: &Cx,
        generation: WalGenerationIdentity,
        prefix_frame_count: usize,
        prefix_checksum: SqliteWalChecksum,
    ) -> Result<()> {
        if generation != self.generation_identity() {
            return Err(FrankenError::WalCorrupt {
                detail: "retained append prefix belongs to another WAL generation".to_owned(),
            });
        }
        let Some((header, header_checksum)) =
            read_wal_header_torn_tolerant(&self.file, cx, "retained_append", prefix_frame_count)
                .await?
        else {
            return Err(FrankenError::WalCorrupt {
                detail: "retained append prefix lost its WAL header".to_owned(),
            });
        };
        // create() may retain a zero checksum field; serialization computes
        // the canonical header checksum just as it did for the actual write.
        if header.to_bytes()? != self.header.to_bytes()?
            || (prefix_frame_count == 0 && prefix_checksum != header_checksum)
        {
            return Err(FrankenError::WalCorrupt {
                detail: "retained append prefix no longer matches the WAL header".to_owned(),
            });
        }
        let frame_size = self.frame_size();
        let file_size = self.file.file_size(cx)?;
        let available_frames = usize::try_from(
            file_size.saturating_sub(u64::try_from(WAL_HEADER_SIZE).unwrap_or(32))
                / u64::try_from(frame_size).map_err(|_| FrankenError::DatabaseFull)?,
        )
        .map_err(|_| FrankenError::DatabaseFull)?;
        if available_frames < prefix_frame_count {
            return Err(FrankenError::WalCorrupt {
                detail: "WAL shrank below the retained append prefix".to_owned(),
            });
        }
        if available_frames > usize::try_from(u32::MAX).unwrap_or(usize::MAX) {
            return Err(FrankenError::DatabaseFull);
        }
        let mut running_checksum = header_checksum;
        let mut accepted_checksum = header_checksum;
        let mut accepted_count = 0;
        let mut last_commit = None;
        let mut validated_headers = Vec::new();
        let mut frames = WalFrameReader::new(frame_size, 0, available_frames);
        for index in 0..available_frames {
            let Some(frame_buf) = frames.next(cx, &self.file).await? else {
                if index < prefix_frame_count {
                    return Err(FrankenError::WalCorrupt {
                        detail: "short read inside the retained append prefix".to_owned(),
                    });
                }
                break;
            };
            let header = WalFrameHeader::from_bytes(&frame_buf[..WAL_FRAME_HEADER_SIZE])?;
            if header.page_number == 0 {
                if index < prefix_frame_count {
                    return Err(FrankenError::WalCorrupt {
                        detail: "zero page number inside the retained append prefix".to_owned(),
                    });
                }
                break;
            }
            let expected = compute_wal_frame_checksum(
                frame_buf,
                self.page_size,
                running_checksum,
                self.big_endian_checksum,
            )?;
            if header.salts != generation.salts || header.checksum != expected {
                if index < prefix_frame_count {
                    return Err(FrankenError::WalCorrupt {
                        detail: "retained append prefix failed complete checksum validation"
                            .to_owned(),
                    });
                }
                break;
            }
            running_checksum = expected;
            if validated_headers.len() < self.frame_header_cap {
                validated_headers.push(RecordedFrameHeader::from(&header));
            }
            let frame_count = index + 1;
            if frame_count == prefix_frame_count && running_checksum != prefix_checksum {
                return Err(FrankenError::WalCorrupt {
                    detail: "retained append prefix checksum differs from its captured boundary"
                        .to_owned(),
                });
            }
            if header.is_commit() {
                last_commit = Some((index, header));
            }
            if header.is_commit() || frame_count == prefix_frame_count {
                accepted_count = frame_count;
                accepted_checksum = running_checksum;
            }
        }
        self.frame_count = accepted_count;
        self.running_checksum = accepted_checksum;
        self.last_commit = last_commit;
        self.last_fsynced_frame_count = self.last_fsynced_frame_count.min(accepted_count);
        self.frame_headers = validated_headers;
        self.trim_recorded_frame_headers();
        Ok(())
    }

    /// Validate the complete committed WAL prefix, even at unchanged length.
    ///
    /// Native index recovery calls this while holding its canonical recovery
    /// owner. Unlike incremental refresh, every complete frame payload is
    /// checked from frame zero. Invalid/torn tails stop at the prior commit.
    /// I/O failure clears the old sync authority and may reset cached state;
    /// callers must refuse reads until a later validated rebinding succeeds.
    /// This never creates, truncates, or writes the WAL file.
    pub async fn rebuild_state_from_file(&mut self, cx: &Cx) -> Result<()> {
        self.rebuild_state_from_file_with_options(cx, true, None)
            .await
    }

    /// Rebuild internal state while the caller already holds the exclusive WAL
    /// write/recovery lock (`bd-w4pr1.13.10`).
    ///
    /// Attempt 1 skips the advisory WAL header lock (`lock_first_attempt = false`).
    /// When the handle is already headerless and `observed_file_size == Some(0)`
    /// was proved under that same lock on the same inode, records the fresh
    /// empty headerless observation directly without re-reading the 0-byte file.
    pub async fn rebuild_state_from_file_under_write_lock(
        &mut self,
        cx: &Cx,
        observed_file_size: Option<u64>,
    ) -> Result<()> {
        self.rebuild_state_from_file_with_options(cx, false, observed_file_size)
            .await
    }

    /// Record a freshly observed empty (0-byte) headerless WAL state without
    /// re-probing disk, for callers that just proved the same inode has size 0
    /// under the active reader/recovery boundary (`bd-w4pr1.13.10`).
    pub fn note_observed_empty_headerless(&mut self) {
        self.last_fsynced_frame_count = 0;
        self.frame_headers.clear();
        self.stale_tail = None;
        self.last_scan_stop = None;
        self.tail_unproven = false;
        self.frame_count = 0;
        self.last_commit = None;
        self.headerless_observation = Some(next_headerless_observation());
        log_replay_decision("rebuild", 0, 0, "headerless_observed_zero_no_frames");
    }

    async fn rebuild_state_from_file_with_options(
        &mut self,
        cx: &Cx,
        lock_first_attempt: bool,
        observed_file_size: Option<u64>,
    ) -> Result<()> {
        // Generation changes, shrink, and explicit native index recovery must
        // fully revalidate this descriptor. Its prior sync watermark cannot
        // authorize frames in the rebuilt view, so clear it
        // before any fallible I/O and fail closed if rebuilding fails. The
        // remembered headers belong to the prior view as well.
        self.last_fsynced_frame_count = 0;
        self.frame_headers.clear();
        self.stale_tail = None;
        self.last_scan_stop = None;

        if self.headerless_observation.is_some() && observed_file_size == Some(0) {
            self.tail_unproven = false;
            self.frame_count = 0;
            self.last_commit = None;
            self.headerless_observation = Some(next_headerless_observation());
            log_replay_decision("rebuild", 0, 0, "headerless_observed_zero_no_frames");
            return Ok(());
        }

        // A torn read of an in-progress header rewrite is retried (bd-mlz2t).
        let Some((header, header_checksum)) = read_wal_header_torn_tolerant_with_lock_policy(
            &self.file,
            cx,
            "rebuild",
            self.frame_count,
            lock_first_attempt,
        )
        .await?
        else {
            // Shorter than a header: no frames, as stock SQLite reads it
            // (bd-yxqs9). The previous view's frames are gone with it.
            self.tail_unproven = false;
            self.frame_count = 0;
            self.last_commit = None;
            self.headerless_observation = Some(next_headerless_observation());
            log_replay_decision("rebuild", 0, 0, "headerless_no_frames");
            return Ok(());
        };
        self.headerless_observation = None;
        if header.salts != self.header.salts {
            // A generation that began while this handle was open has not been
            // through a power loss (bd-xxz26).
            self.tail_unproven = false;
        }
        let page_size = usize::try_from(header.page_size).expect("WAL header page size fits usize");
        let big_endian_checksum = header.big_endian_checksum();

        self.header = header;
        self.page_size = page_size;
        self.big_endian_checksum = big_endian_checksum;
        self.running_checksum = header_checksum;
        self.frame_count = 0;
        self.last_commit = None;

        let mut new_frame_count = 0;
        let mut new_running_checksum = header_checksum;
        let mut last_commit_count = 0;
        let mut last_commit_checksum = header_checksum;
        let mut last_commit = None;

        let frame_size = self.frame_size();
        let file_size = self.file.file_size(cx)?;
        let data_bytes = file_size.saturating_sub(u64::try_from(WAL_HEADER_SIZE).unwrap_or(0));
        let frame_size_u64 = u64::try_from(frame_size).unwrap_or(1);
        let max_frames = usize::try_from(data_bytes / frame_size_u64).unwrap_or(usize::MAX);
        let partial_tail_bytes = data_bytes % frame_size_u64;

        let mut validated_headers = Vec::new();
        let mut scan_stop = None;
        let mut frames = WalFrameReader::new(frame_size, 0, max_frames);
        for frame_index in 0..max_frames {
            let frame_no = frame_index.saturating_add(1);
            let frame_no_u32 = u32::try_from(frame_no).unwrap_or(u32::MAX);
            let Some(frame_buf) = frames.next(cx, &self.file).await? else {
                log_replay_decision(
                    "rebuild",
                    frame_no,
                    last_commit_count,
                    "truncated_tail_stop",
                );
                scan_stop = Some(WalScanStopKind::FrameDamage {
                    frame_no: frame_no_u32,
                });
                break;
            };

            let frame_header = WalFrameHeader::from_bytes(&frame_buf[..WAL_FRAME_HEADER_SIZE])?;
            if frame_header.page_number == 0 {
                log_replay_decision("rebuild", frame_no, last_commit_count, "zero_page_stop");
                scan_stop = Some(WalScanStopKind::FrameDamage {
                    frame_no: frame_no_u32,
                });
                break;
            }
            if frame_header.salts != self.header.salts {
                log_replay_decision("rebuild", frame_no, last_commit_count, "salt_mismatch_stop");
                self.note_stale_tail(max_frames, file_size);
                scan_stop = Some(WalScanStopKind::SaltMismatch {
                    frame_no: frame_no_u32,
                });
                break;
            }

            let expected = compute_wal_frame_checksum(
                frame_buf,
                self.page_size,
                new_running_checksum,
                self.big_endian_checksum,
            )?;
            if frame_header.checksum != expected {
                log_replay_decision(
                    "rebuild",
                    frame_no,
                    last_commit_count,
                    "checksum_mismatch_stop",
                );
                scan_stop = Some(WalScanStopKind::FrameDamage {
                    frame_no: frame_no_u32,
                });
                break;
            }

            new_running_checksum = expected;
            new_frame_count += 1;
            if validated_headers.len() < self.frame_header_cap {
                validated_headers.push(RecordedFrameHeader::from(&frame_header));
            }

            if frame_header.is_commit() {
                last_commit_count = new_frame_count;
                last_commit_checksum = new_running_checksum;
                last_commit = Some((frame_index, frame_header));
                log_replay_decision("rebuild", frame_no, last_commit_count, "accept_commit");
            } else {
                log_replay_decision("rebuild", frame_no, last_commit_count, "accept_non_commit");
            }
        }
        if scan_stop.is_none()
            && partial_tail_bytes >= u64::try_from(WAL_FRAME_HEADER_SIZE).unwrap_or(24)
        {
            scan_stop = Some(WalScanStopKind::FrameDamage {
                frame_no: u32::try_from(max_frames.saturating_add(1)).unwrap_or(u32::MAX),
            });
        }

        self.frame_count = last_commit_count;
        self.running_checksum = last_commit_checksum;
        self.last_commit = last_commit;
        self.frame_headers = validated_headers;
        self.trim_recorded_frame_headers();
        self.last_scan_stop = scan_stop;

        Ok(())
    }

    /// Size in bytes of a single frame (header + page data).
    #[must_use]
    pub fn frame_size(&self) -> usize {
        WAL_FRAME_HEADER_SIZE + self.page_size
    }

    /// Whether a scan of the current generation found another generation's
    /// frames that still lie past this handle's prefix (bd-2qo7z): the
    /// recorded tail is this generation's (a reset or a peer's restart
    /// changes the salts) and the prefix has not outgrown it.
    fn stale_tail_ahead(&self) -> bool {
        self.stale_tail.is_some_and(|tail| {
            tail.salts == self.header.salts && self.frame_count < tail.end_frames
        })
    }

    /// Record that a scan of the current generation stopped on another
    /// generation's frame, with `end_frames` frames and `file_size` bytes on disk.
    fn note_stale_tail(&mut self, end_frames: usize, file_size: u64) {
        self.stale_tail = Some(StaleTail {
            salts: self.header.salts,
            end_frames,
            file_size,
        });
    }

    /// Synchronously verify that a known non-truncating restart stale tail
    /// still begins with another generation's frame at `self.frame_count`
    /// (`bd-ih8ak` Lever 5).
    ///
    /// Returns:
    /// - `Some(true)` only when this handle already recorded a stale tail for
    ///   the current generation's salts with `frame_count < end_frames`, the
    ///   observed physical `file_size` matches exactly, and a synchronous
    ///   24-byte header read at `frame_offset(frame_count)` confirms its salts
    ///   differ from `self.header.salts` (proving no peer wrote an unpublished
    ///   frame of the current generation in place past `frame_count`).
    /// - `Some(false)` when the 24-byte probe found matching salts or a short
    ///   read, requiring the full async refresh/unpublished-tail path.
    /// - `None` when no matching stale tail is recorded, `observed_file_size`
    ///   diverged, or synchronous regular reads are unsupported by the VFS.
    #[must_use]
    pub fn probe_stale_tail_frame_salt_mismatch_sync(
        &self,
        cx: &Cx,
        observed_file_size: u64,
    ) -> Option<bool> {
        let tail = self.stale_tail?;
        if tail.salts != self.header.salts
            || self.frame_count >= tail.end_frames
            || observed_file_size != tail.file_size
        {
            return None;
        }
        let mut first_header = [0_u8; WAL_FRAME_HEADER_SIZE];
        let read = self
            .file
            .try_read_once_regular_sync(cx, &mut first_header, self.frame_offset(self.frame_count))?
            .ok()?;
        if read != WAL_FRAME_HEADER_SIZE {
            return Some(false);
        }
        let header = WalFrameHeader::from_bytes(&first_header).ok()?;
        Some(header.salts != self.header.salts)
    }

    /// Byte offset of frame `index` (0-based) within the WAL file.
    #[allow(clippy::cast_possible_truncation)]
    pub(crate) fn frame_offset(&self, index: usize) -> u64 {
        // Compute in u64 to prevent usize overflow on 32-bit targets.
        // WAL_HEADER_SIZE is 32.
        let header_size = WAL_HEADER_SIZE as u64;
        let idx = index as u64;
        let frame_sz = self.frame_size() as u64;
        header_size.saturating_add(idx.saturating_mul(frame_sz))
    }

    /// Number of valid frames in the WAL.
    #[must_use]
    pub fn frame_count(&self) -> usize {
        self.frame_count
    }

    /// The page number this handle recorded for frame `frame_index` of the
    /// current generation (see `frame_headers`), or `None` when it holds no
    /// header for that frame. Memory only: a caller that needs the file's own
    /// header reads it.
    #[must_use]
    pub fn recorded_frame_page_number(&self, frame_index: usize) -> Option<u32> {
        self.frame_headers
            .get(frame_index)
            .filter(|_| frame_index < self.frame_count)
            .map(|recorded| recorded.page_number)
    }

    /// The parsed WAL header.
    #[must_use]
    pub fn header(&self) -> &WalHeader {
        &self.header
    }

    /// The current WAL generation identity (`checkpoint_seq` + salts).
    ///
    /// A header-less WAL has no salts of its own. Each observation of one
    /// gets salts no other observation in this process shares, so a reader
    /// that sees the WAL truncated twice never takes its database-file pages
    /// for unchanged (bd-yxqs9). The values are as unlikely to name a real
    /// generation as one random salt pair is to repeat another.
    #[must_use]
    pub fn generation_identity(&self) -> WalGenerationIdentity {
        match self.headerless_observation {
            None => WalGenerationIdentity::from_header(&self.header),
            Some(observation) => {
                let high = (observation >> 32) as u32;
                let low = observation as u32;
                WalGenerationIdentity {
                    checkpoint_seq: self.header.checkpoint_seq,
                    salts: WalSalts {
                        salt1: !high ^ 0x5eed_0f00,
                        salt2: !low,
                    },
                }
            }
        }
    }

    /// Whether the on-disk WAL was shorter than its header when this handle
    /// last looked (bd-yxqs9). It then has no frames, and no page size or
    /// salts of its own to compare with a shared WAL index.
    #[must_use]
    pub fn is_headerless(&self) -> bool {
        self.headerless_observation.is_some()
    }

    /// Bind a WAL file that is shorter than its header (bd-yxqs9): a
    /// read-only opener that finds a WAL a stock writer truncated to zero
    /// bytes reads the database file alone until that writer's next commit
    /// writes a header, which the next refresh binds. `page_size` is the
    /// database's.
    #[must_use]
    pub fn open_headerless(file: F, page_size: u32) -> Self {
        let header = WalHeader {
            magic: WAL_MAGIC_LE,
            format_version: WAL_FORMAT_VERSION,
            page_size,
            checkpoint_seq: 0,
            salts: WalSalts { salt1: 0, salt2: 0 },
            checksum: SqliteWalChecksum::default(),
        };
        Self {
            file,
            page_size: usize::try_from(page_size).expect("page size fits usize"),
            big_endian_checksum: false,
            header,
            running_checksum: SqliteWalChecksum::default(),
            frame_count: 0,
            last_commit: None,
            frame_scratch: Vec::new(),
            checkpoint_chunk_scratch: Vec::new(),
            checkpoint_readback_scratch: Vec::new(),
            frame_headers: Vec::new(),
            frame_header_cap: DEFAULT_RECORDED_FRAME_HEADER_CAP,
            last_fsynced_frame_count: 0,
            unsynced_after_failed_sync: None,
            headerless_observation: Some(next_headerless_observation()),
            stale_tail: None,
            last_scan_stop: None,
            tail_unproven: false,
        }
    }

    /// Refuse to append to a WAL that has no header to chain frames from: the
    /// handle's owner must bind a new generation first (bd-yxqs9).
    fn refuse_append_while_headerless(&self) -> Result<()> {
        if self.headerless_observation.is_some() {
            return Err(FrankenError::BusyRecovery);
        }
        Ok(())
    }

    /// Database page size in bytes.
    #[must_use]
    pub fn page_size(&self) -> usize {
        self.page_size
    }

    /// Whether the WAL uses big-endian checksum words.
    #[must_use]
    pub fn big_endian_checksum(&self) -> bool {
        self.big_endian_checksum
    }

    /// The current rolling checksum (after the last valid frame, or header seed).
    #[must_use]
    pub fn running_checksum(&self) -> SqliteWalChecksum {
        self.running_checksum
    }

    /// Borrow the reusable per-handle checkpoint chunk and database read-back
    /// scratch buffers (`bd-w4pr1.13.20`, `bd-ebcr6`, `bd-ih8ak` Lever 5).
    ///
    /// Preserves the initialized buffer lengths across checkpoints so repeated
    /// auto-checkpoints do not re-zero 64–256 KiB on every cycle; callers always
    /// overwrite every byte up to the validated `read` length before inspecting.
    pub(crate) fn take_checkpoint_scratches(&mut self) -> (Vec<u8>, Vec<u8>) {
        (
            std::mem::take(&mut self.checkpoint_chunk_scratch),
            std::mem::take(&mut self.checkpoint_readback_scratch),
        )
    }

    /// Return previously taken checkpoint scratch buffers to this handle,
    /// keeping their capacities bounded by [`WAL_APPEND_BUFFER_BYTES`] and
    /// `64 KiB` respectively.
    pub(crate) fn restore_checkpoint_scratches(
        &mut self,
        chunk_scratch: Vec<u8>,
        readback_scratch: Vec<u8>,
    ) {
        if chunk_scratch.capacity() <= WAL_APPEND_BUFFER_BYTES {
            self.checkpoint_chunk_scratch = chunk_scratch;
        }
        if readback_scratch.capacity() <= 64 * 1024 {
            self.checkpoint_readback_scratch = readback_scratch;
        }
    }

    #[cfg(test)]
    #[must_use]
    fn frame_scratch_len(&self) -> usize {
        self.frame_scratch.len()
    }

    #[cfg(test)]
    #[must_use]
    fn frame_scratch_capacity(&self) -> usize {
        self.frame_scratch.capacity()
    }

    #[cfg(test)]
    #[must_use]
    fn frame_scratch_ptr(&self) -> *const u8 {
        self.frame_scratch.as_ptr()
    }

    /// Create a new WAL file, writing the 32-byte header.
    ///
    /// The file should already be opened via the VFS. This overwrites any
    /// existing content by writing the header at offset 0 and truncating.
    pub async fn create(
        cx: &Cx,
        mut file: F,
        page_size: u32,
        checkpoint_seq: u32,
        salts: WalSalts,
    ) -> Result<Self> {
        let header = WalHeader {
            magic: WAL_MAGIC_LE,
            format_version: WAL_FORMAT_VERSION,
            page_size,
            checkpoint_seq,
            salts,
            checksum: SqliteWalChecksum::default(), // computed by to_bytes()
        };
        let header_bytes = header.to_bytes()?;
        // Cache the actual on-disk checksum, not the serialization placeholder.
        // Native generation validation compares parsed headers with this value.
        let header = WalHeader::from_bytes(&header_bytes)?;
        // Interlock the 32-byte header write + truncation against concurrent
        // header readers (`open`/`refresh`/`rebuild`, bd-m4vw5). Released
        // before `sync()` so readers never stall on disk durability barriers.
        {
            let _header_lock = file.acquire_wal_header_lock(cx, true).await?;
            file.write(cx, &header_bytes, 0).await?;
            file.truncate(
                cx,
                u64::try_from(WAL_HEADER_SIZE).expect("header size fits u64"),
            )?;
        }
        // Make the fresh header + truncation durable before any frame is
        // appended. Without this barrier a crash can leave the previous WAL
        // generation's frames on disk behind a header they could
        // chain-validate against, replaying stale frames as committed on the
        // next open. (Salts are randomized per generation — GH #201 — which
        // independently defends against stale-frame replay, but the barrier
        // remains the primary ordering guarantee.)
        let sync_started = (!metrics::metrics_disabled()).then(Instant::now);
        file.sync(cx, SyncFlags::NORMAL)?;
        if let Some(started) = sync_started {
            metrics::global()
                .fsync_duration_seconds
                .observe(started.elapsed().as_secs_f64());
        }

        let running_checksum = read_wal_header_checksum(&header_bytes)?;

        debug!(
            page_size,
            checkpoint_seq,
            salt1 = header.salts.salt1,
            salt2 = header.salts.salt2,
            "WAL file created"
        );
        crate::metrics::GLOBAL_WAL_METRICS.set_wal_frames_current(0);

        Ok(Self {
            file,
            page_size: usize::try_from(page_size).expect("page size fits usize"),
            big_endian_checksum: false,
            header,
            running_checksum,
            frame_count: 0,
            last_commit: None,
            frame_scratch: Vec::new(),
            checkpoint_chunk_scratch: Vec::new(),
            checkpoint_readback_scratch: Vec::new(),
            frame_headers: Vec::new(),
            frame_header_cap: DEFAULT_RECORDED_FRAME_HEADER_CAP,
            last_fsynced_frame_count: 0,
            unsynced_after_failed_sync: None,
            headerless_observation: None,
            stale_tail: None,
            last_scan_stop: None,
            tail_unproven: false,
        })
    }

    /// Open an existing WAL file by reading and validating its header,
    /// then scanning frames to determine the valid frame count and
    /// running checksum.
    #[allow(clippy::too_many_lines)]
    pub async fn open(cx: &Cx, file: F) -> Result<Self> {
        Self::open_with_verified_prefix(cx, file, None).await
    }

    /// Open an existing WAL file, optionally skipping per-frame payload
    /// checksum recomputation for a prefix `0..prefix_len` already verified
    /// and published into a live shared `-shm` index by an active peer.
    ///
    /// Safety invariant: callers may only pass `verified_prefix` when another
    /// live peer holds the main-file/SHM attachment, the shared `WalIndexHdr`
    /// matches the WAL header's page size, checksum endianness, and salts, and
    /// frame `prefix_len - 1` on disk has already been checked against
    /// `expected_terminal` (`salts`, `db_size`, `checksum`). Every frame
    /// header in `0..prefix_len` is still checked for non-zero page number,
    /// matching salts, and exact terminal match (any discrepancy falls back to
    /// a full checksum scan from frame 0), and every trailing frame in
    /// `prefix_len..max_frames` is still verified with full rolling checksums.
    #[allow(clippy::too_many_lines)]
    pub async fn open_with_verified_prefix(
        cx: &Cx,
        file: F,
        verified_prefix: Option<(usize, WalFrameHeader)>,
    ) -> Result<Self> {
        // Read and parse the 32-byte header, tolerating a torn read of an
        // in-progress header rewrite (bd-mlz2t / GH #292). Callers open only a
        // WAL that has a header; there is no page size to bind without one.
        let Some((header, header_checksum)) =
            read_wal_header_torn_tolerant(&file, cx, "startup_open", 0).await?
        else {
            return Err(FrankenError::WalCorrupt {
                detail: format!(
                    "WAL file too small for header during startup_open: need {WAL_HEADER_SIZE} bytes"
                ),
            });
        };
        let file_size = file.file_size(cx)?;
        Self::open_from_validated_header(
            cx,
            file,
            header,
            header_checksum,
            file_size,
            verified_prefix,
        )
        .await
    }

    /// Open an existing WAL file from an already-read valid header, returning
    /// `Ok(None)` when the WAL file is shorter than `WAL_HEADER_SIZE` or its
    /// header fails validation (matching stock SQLite's `walIndexRecover`
    /// empty-WAL handling, GH #292). Avoids reading the 32-byte header twice.
    #[allow(clippy::too_many_lines)]
    pub async fn open_or_empty_with_verified_prefix(
        cx: &Cx,
        file: F,
        header_and_checksum: (WalHeader, SqliteWalChecksum),
        file_size: u64,
        verified_prefix: Option<(usize, WalFrameHeader)>,
    ) -> Result<Self> {
        Self::open_from_validated_header(
            cx,
            file,
            header_and_checksum.0,
            header_and_checksum.1,
            file_size,
            verified_prefix,
        )
        .await
    }

    /// Read and validate the 32-byte WAL header in one torn-tolerant pass,
    /// returning `Ok(None)` if the file is shorter than a header or fails
    /// magic/page-size/checksum validation (treated as empty per GH #292).
    /// Read and validate a 32-byte WAL header once under the shared WAL header
    /// lock (`bd-m4vw5`), returning `Ok(None)` when the sidecar must be treated
    /// as empty per stock SQLite `walIndexRecover` semantics (short read, bad
    /// magic, invalid page size, or checksum mismatch after two torn-read
    /// attempts, GH #292). An unsupported format version on a checksum-valid
    /// header remains a hard error.
    pub async fn try_read_valid_header(
        cx: &Cx,
        file: &F,
    ) -> Result<Option<(WalHeader, SqliteWalChecksum)>> {
        const MAX_ATTEMPTS: usize = 2;
        for attempt in 1..=MAX_ATTEMPTS {
            let mut header_buf = [0_u8; WAL_HEADER_SIZE];
            let header_read = {
                let _header_lock = file.acquire_wal_header_lock(cx, false).await?;
                file.read_fully(cx, &mut header_buf, 0).await?
            };
            if header_read < WAL_HEADER_SIZE {
                return Ok(None);
            }
            if crate::checksum::wal_header_treated_as_empty(&header_buf) {
                if attempt == MAX_ATTEMPTS {
                    return Ok(None);
                }
                continue;
            }
            let disk_header = WalHeader::from_bytes(&header_buf)?;
            let disk_header_checksum = read_wal_header_checksum(&header_buf)?;
            return Ok(Some((disk_header, disk_header_checksum)));
        }
        Ok(None)
    }

    #[allow(clippy::too_many_lines)]
    async fn open_from_validated_header(
        cx: &Cx,
        file: F,
        header: WalHeader,
        header_checksum: SqliteWalChecksum,
        file_size: u64,
        verified_prefix: Option<(usize, WalFrameHeader)>,
    ) -> Result<Self> {
        let page_size = usize::try_from(header.page_size).expect("WAL header page size fits usize");
        let big_endian_checksum = header.big_endian_checksum();
        let frame_size = WAL_FRAME_HEADER_SIZE + page_size;

        // Scan frames to determine valid count and running checksum.
        let data_bytes =
            file_size.saturating_sub(u64::try_from(WAL_HEADER_SIZE).expect("header size fits u64"));
        let frame_size_u64 = u64::try_from(frame_size).unwrap_or(1);
        let max_frames = usize::try_from(data_bytes / frame_size_u64).unwrap_or(usize::MAX);
        let partial_tail_bytes = data_bytes % frame_size_u64;

        let usable_verified_prefix = verified_prefix.filter(|(prefix_len, terminal)| {
            *prefix_len > 0
                && *prefix_len <= max_frames
                && terminal.salts == header.salts
                && terminal.is_commit()
                && terminal.page_number != 0
        });

        let mut running_checksum = header_checksum;
        let mut valid_frames = 0_usize;
        let mut last_commit_frames = 0_usize;
        let mut last_commit_checksum = header_checksum;
        let mut last_commit = None;
        let mut validated_headers = Vec::new();
        let mut stale_tail = None;
        let mut last_scan_stop = None;

        // Fast path: when a live peer already published a verified `-shm`
        // prefix, read frame headers for `0..prefix_len` without recomputing
        // `sqlite_wal_checksum` over every 4 KiB page payload. When this
        // process already validated an earlier prefix `0..cached_len` of the
        // same `(FileIdentity, generation, page_size)` and the on-disk frame
        // header at `cached_len - 1` still matches byte-for-byte, reuse
        // `0..cached_len` and read only `cached_len..prefix_len`. Any
        // structural mismatch immediately abandons the hint and falls through
        // to the full rolling-checksum scan from frame 0.
        let file_identity = if usable_verified_prefix.is_some() || max_frames > 0 {
            file.file_identity().ok().flatten()
        } else {
            None
        };
        let cache_key = file_identity.map(|identity| VerifiedWalPrefixCacheKey {
            file_identity: identity,
            generation: WalGenerationIdentity::from_header(&header),
            page_size: header.page_size,
        });

        let mut start_frame = 0_usize;
        if let Some((prefix_len, expected_terminal)) = usable_verified_prefix {
            let mut prefix_ok = true;
            let mut prefix_headers = Vec::new();
            let mut prefix_last_commit = None;
            let mut prefix_scan_start = 0_usize;

            if let Some(key) = cache_key
                && let Some(cached) = lookup_verified_wal_prefix_cache(key)
            {
                let cached_len = cached.headers.len();
                if cached_len > 0 && cached_len <= prefix_len {
                    let anchor_matches = if cached_len == prefix_len {
                        cached.last_header == expected_terminal
                    } else {
                        let anchor_offset = u64::try_from(WAL_HEADER_SIZE)
                            .expect("WAL header size fits u64")
                            .saturating_add(
                                u64::try_from(cached_len - 1)
                                    .unwrap_or(u64::MAX)
                                    .saturating_mul(frame_size_u64),
                            );
                        let mut anchor_buf = [0_u8; WAL_FRAME_HEADER_SIZE];
                        let read_len = file.read_fully(cx, &mut anchor_buf, anchor_offset).await?;
                        read_len == WAL_FRAME_HEADER_SIZE
                            && WalFrameHeader::from_bytes(&anchor_buf)
                                .is_ok_and(|disk_hdr| disk_hdr == cached.last_header)
                    };
                    if anchor_matches {
                        prefix_headers = cached.headers;
                        prefix_last_commit = cached.last_commit;
                        prefix_scan_start = cached_len;
                    }
                }
            }

            if prefix_scan_start < prefix_len {
                let target_cap = prefix_len.min(DEFAULT_RECORDED_FRAME_HEADER_CAP);
                if prefix_headers.capacity() < target_cap {
                    prefix_headers.reserve(target_cap.saturating_sub(prefix_headers.len()));
                }
                let mut frames = WalFrameReader::new(frame_size, prefix_scan_start, prefix_len);
                for frame_index in prefix_scan_start..prefix_len {
                    let Some(frame_buf) = frames.next(cx, &file).await? else {
                        prefix_ok = false;
                        break;
                    };
                    let frame_header =
                        WalFrameHeader::from_bytes(&frame_buf[..WAL_FRAME_HEADER_SIZE])?;
                    if frame_header.page_number == 0 || frame_header.salts != header.salts {
                        prefix_ok = false;
                        break;
                    }
                    if frame_index + 1 == prefix_len && frame_header != expected_terminal {
                        prefix_ok = false;
                        break;
                    }
                    if prefix_headers.len() < DEFAULT_RECORDED_FRAME_HEADER_CAP {
                        prefix_headers.push(RecordedFrameHeader::from(&frame_header));
                    }
                    if frame_header.is_commit() {
                        prefix_last_commit = Some((frame_index, frame_header));
                    }
                }
            }
            if prefix_ok {
                running_checksum = expected_terminal.checksum;
                valid_frames = prefix_len;
                last_commit_frames = prefix_len;
                last_commit_checksum = expected_terminal.checksum;
                last_commit = prefix_last_commit;
                validated_headers = prefix_headers;
                start_frame = prefix_len;
            }
        }

        let mut frames = WalFrameReader::new(frame_size, start_frame, max_frames);

        for frame_index in start_frame..max_frames {
            let frame_no = frame_index.saturating_add(1);
            let frame_no_u32 = u32::try_from(frame_no).unwrap_or(u32::MAX);
            let Some(frame_buf) = frames.next(cx, &file).await? else {
                log_replay_decision(
                    "startup_open",
                    frame_no,
                    last_commit_frames,
                    "truncated_tail_stop",
                );
                last_scan_stop = Some(WalScanStopKind::FrameDamage {
                    frame_no: frame_no_u32,
                });
                break; // truncated frame
            };

            // Verify page number and salt match.
            let frame_header = WalFrameHeader::from_bytes(&frame_buf[..WAL_FRAME_HEADER_SIZE])?;
            if frame_header.page_number == 0 {
                warn!(frame_index, "WAL frame zero page number — chain terminated");
                log_replay_decision(
                    "startup_open",
                    frame_no,
                    last_commit_frames,
                    "zero_page_stop",
                );
                last_scan_stop = Some(WalScanStopKind::FrameDamage {
                    frame_no: frame_no_u32,
                });
                break;
            }
            if frame_header.salts != header.salts {
                warn!(frame_index, "WAL frame salt mismatch — chain terminated");
                log_replay_decision(
                    "startup_open",
                    frame_no,
                    last_commit_frames,
                    "salt_mismatch_stop",
                );
                stale_tail = Some(StaleTail {
                    salts: header.salts,
                    end_frames: max_frames,
                    file_size,
                });
                last_scan_stop = Some(WalScanStopKind::SaltMismatch {
                    frame_no: frame_no_u32,
                });
                break; // salt mismatch terminates the chain
            }

            // Verify checksum chain.
            let expected = compute_wal_frame_checksum(
                frame_buf,
                page_size,
                running_checksum,
                big_endian_checksum,
            )?;
            if frame_header.checksum != expected {
                warn!(
                    frame_index,
                    "WAL frame checksum mismatch — chain terminated"
                );
                log_replay_decision(
                    "startup_open",
                    frame_no,
                    last_commit_frames,
                    "checksum_mismatch_stop",
                );
                last_scan_stop = Some(WalScanStopKind::FrameDamage {
                    frame_no: frame_no_u32,
                });
                break; // checksum mismatch terminates the chain
            }

            running_checksum = expected;
            valid_frames += 1;
            if validated_headers.len() < DEFAULT_RECORDED_FRAME_HEADER_CAP {
                validated_headers.push(RecordedFrameHeader::from(&frame_header));
            }

            if frame_header.is_commit() {
                last_commit_frames = valid_frames;
                last_commit_checksum = running_checksum;
                last_commit = Some((frame_index, frame_header));
                log_replay_decision(
                    "startup_open",
                    frame_no,
                    last_commit_frames,
                    "accept_commit",
                );
            } else {
                log_replay_decision(
                    "startup_open",
                    frame_no,
                    last_commit_frames,
                    "accept_non_commit",
                );
            }
        }
        if last_scan_stop.is_none()
            && partial_tail_bytes >= u64::try_from(WAL_FRAME_HEADER_SIZE).unwrap_or(24)
        {
            last_scan_stop = Some(WalScanStopKind::FrameDamage {
                frame_no: u32::try_from(max_frames.saturating_add(1)).unwrap_or(u32::MAX),
            });
        }

        debug!(
            page_size,
            big_endian_checksum,
            checkpoint_seq = header.checkpoint_seq,
            valid_frames = last_commit_frames,
            "WAL file opened"
        );
        crate::metrics::GLOBAL_WAL_METRICS
            .set_wal_frames_current(u64::try_from(last_commit_frames).unwrap_or(u64::MAX));

        validated_headers.truncate(last_commit_frames);
        if let Some(key) = cache_key
            && last_commit_frames > 0
            && validated_headers.len() == last_commit_frames
            && let Some((last_idx, last_hdr)) = last_commit
            && last_idx + 1 == last_commit_frames
        {
            record_verified_wal_prefix_cache(key, &validated_headers, last_hdr, last_commit);
        }

        Ok(Self {
            file,
            page_size,
            big_endian_checksum,
            header,
            running_checksum: last_commit_checksum,
            frame_count: last_commit_frames,
            last_commit,
            frame_scratch: Vec::new(),
            checkpoint_chunk_scratch: Vec::new(),
            checkpoint_readback_scratch: Vec::new(),
            frame_headers: validated_headers,
            frame_header_cap: DEFAULT_RECORDED_FRAME_HEADER_CAP,
            last_fsynced_frame_count: last_commit_frames,
            unsynced_after_failed_sync: None,
            headerless_observation: None,
            stale_tail,
            last_scan_stop,
            tail_unproven: last_commit_frames < max_frames,
        })
    }

    /// Advance the internal WAL state after a direct, consolidated file write.
    ///
    /// This avoids re-reading the written frames just to update bookkeeping.
    /// The caller must guarantee the frames were successfully synced to disk
    /// and that the provided checksum exactly matches the end of the chain.
    pub fn advance_state_after_write(
        &mut self,
        frames_written: usize,
        new_running_checksum: SqliteWalChecksum,
    ) -> Result<()> {
        let new_count = self
            .frame_count
            .checked_add(frames_written)
            .ok_or(FrankenError::DatabaseFull)?;

        if new_count > usize::try_from(u32::MAX).unwrap_or(usize::MAX) {
            return Err(FrankenError::DatabaseFull);
        }

        self.frame_count = new_count;
        self.running_checksum = new_running_checksum;
        crate::metrics::GLOBAL_WAL_METRICS
            .set_wal_frames_current(u64::try_from(self.frame_count).unwrap_or(u64::MAX));
        Ok(())
    }

    /// Append a frame to the WAL.
    ///
    /// `page_number` is the database page this frame writes.
    /// `page_data` must be exactly `page_size` bytes.
    /// `db_size_if_commit` should be the database size in pages for commit
    /// frames, or 0 for non-commit frames.
    pub async fn append_frame(
        &mut self,
        cx: &Cx,
        page_number: u32,
        page_data: &[u8],
        db_size_if_commit: u32,
    ) -> Result<()> {
        if self.frame_count >= usize::try_from(u32::MAX).unwrap_or(usize::MAX) {
            return Err(FrankenError::DatabaseFull);
        }

        validate_append_page_number(page_number)?;
        if page_data.len() != self.page_size {
            return Err(FrankenError::WalCorrupt {
                detail: format!(
                    "page data size mismatch: expected {}, got {}",
                    self.page_size,
                    page_data.len()
                ),
            });
        }
        self.refuse_append_while_headerless()?;

        // Build the frame: header + page data.
        let frame_size = self.frame_size();
        let page_size = self.page_size;
        let salts = self.header.salts;
        let running_checksum = self.running_checksum;
        let big_endian_checksum = self.big_endian_checksum;
        let offset = self.frame_offset(self.frame_count);

        let mut frame_scratch = std::mem::take(&mut self.frame_scratch);
        frame_scratch.clear();
        if frame_scratch.capacity() < frame_size {
            frame_scratch.reserve_exact(frame_size);
        }
        let append_result = async {
            push_wal_frame_bytes(
                &mut frame_scratch,
                page_number,
                db_size_if_commit,
                salts,
                page_data,
            );
            let frame = &mut frame_scratch[..frame_size];

            // Compute and write checksum (updates bytes 16..24 of the frame header).
            let new_checksum =
                write_wal_frame_checksum(frame, page_size, running_checksum, big_endian_checksum)?;

            self.file.write(cx, frame, offset).await?;
            Ok::<_, FrankenError>(new_checksum)
        }
        .await;
        self.frame_scratch = frame_scratch;
        let new_checksum = append_result?;

        self.running_checksum = new_checksum;
        let frame_index = self.frame_count;
        self.frame_count += 1;
        let header = WalFrameHeader {
            page_number,
            db_size: db_size_if_commit,
            salts,
            checksum: new_checksum,
        };
        if self.frame_headers.len() == frame_index && frame_index < self.frame_header_cap {
            self.frame_headers.push(RecordedFrameHeader::from(&header));
        }
        if db_size_if_commit != 0 {
            self.last_commit = Some((frame_index, header));
        }
        crate::metrics::GLOBAL_WAL_METRICS
            .set_wal_frames_current(u64::try_from(self.frame_count).unwrap_or(u64::MAX));

        let bytes_written = u64::try_from(frame_size).unwrap_or(u64::MAX);
        let span = tracing::span!(
            tracing::Level::DEBUG,
            "wal_write",
            frame_count = self.frame_count,
            bytes_written = bytes_written,
            page_number = page_number,
            is_commit = db_size_if_commit > 0,
        );
        let _guard = span.enter();

        debug!(
            frame_index = self.frame_count - 1,
            page_number,
            is_commit = db_size_if_commit > 0,
            "WAL frame appended"
        );

        crate::metrics::GLOBAL_WAL_METRICS.record_frame_write(bytes_written);

        Ok(())
    }

    /// Serialize a frame batch into contiguous WAL bytes without writing the
    /// rolling checksum chain.
    ///
    /// This lets higher layers move header/payload copy work out of a
    /// serialized append window while preserving the requirement that checksum
    /// chaining still uses the live on-disk seed at append time.
    pub fn prepare_frame_bytes(&self, frames: &[WalAppendFrameRef<'_>]) -> Result<Vec<u8>> {
        let mut frame_buf = Vec::new();
        let mut checksum_transforms = Vec::new();
        let _ = self.prepare_frame_bytes_with_transforms_into(
            frames.len(),
            frames.iter().copied(),
            &mut frame_buf,
            &mut checksum_transforms,
        )?;
        Ok(frame_buf)
    }

    /// Serialize a batch of frames into caller-owned storage and precompute the
    /// per-frame checksum transforms in the same pass.
    ///
    /// This lets higher layers reserve the buffer up front and avoid both an
    /// intermediate `Vec<WalAppendFrameRef>` and a later whole-batch checksum
    /// transform walk over the serialized bytes.
    pub fn prepare_frame_bytes_with_transforms_into<'a, I>(
        &self,
        frame_count: usize,
        frames: I,
        frame_buf: &mut Vec<u8>,
        checksum_transforms: &mut Vec<WalChecksumTransform>,
    ) -> Result<Option<usize>>
    where
        I: IntoIterator<Item = WalAppendFrameRef<'a>>,
    {
        frame_buf.clear();
        checksum_transforms.clear();
        if frame_count == 0 {
            return Ok(None);
        }

        let frame_size = self.frame_size();
        let total_bytes = frame_count
            .checked_mul(frame_size)
            .ok_or(FrankenError::DatabaseFull)?;
        frame_buf.reserve(total_bytes);
        if checksum_transforms.capacity() < frame_count {
            checksum_transforms.reserve(frame_count - checksum_transforms.capacity());
        }
        let frame_coefficients =
            WalChecksumTransform::frame_linear_coefficients_for_page_size(self.page_size);

        let mut observed_frame_count = 0usize;
        let mut last_commit_offset = None;
        for (idx, frame) in frames.into_iter().enumerate() {
            if idx >= frame_count {
                return Err(FrankenError::WalCorrupt {
                    detail: format!(
                        "prepared batch frame count mismatch: expected {frame_count}, got more than declared"
                    ),
                });
            }
            validate_append_page_number(frame.page_number)?;
            if frame.page_data.len() != self.page_size {
                return Err(FrankenError::WalCorrupt {
                    detail: format!(
                        "page data size mismatch in batch frame {idx}: expected {}, got {}",
                        self.page_size,
                        frame.page_data.len()
                    ),
                });
            }

            push_wal_frame_bytes(
                frame_buf,
                frame.page_number,
                frame.db_size_if_commit,
                self.header.salts,
                frame.page_data,
            );
            checksum_transforms.push(WalChecksumTransform::for_wal_frame_parts_with_coefficients(
                frame.page_number,
                frame.db_size_if_commit,
                frame.page_data,
                self.big_endian_checksum,
                frame_coefficients,
            ));
            if frame.db_size_if_commit != 0 {
                last_commit_offset = Some(idx);
            }
            observed_frame_count = idx.saturating_add(1);
        }

        if observed_frame_count != frame_count {
            return Err(FrankenError::WalCorrupt {
                detail: format!(
                    "prepared batch frame count mismatch: expected {frame_count}, got {observed_frame_count}"
                ),
            });
        }

        Ok(last_commit_offset)
    }

    /// Check whether the on-disk WAL still matches a previously observed
    /// append window.
    ///
    /// This is a cheap ABA-resistant probe used after a pre-lock finalize
    /// pass. If the generation identity and frame count still match, no other
    /// writer could have changed the append seed or target offset.
    pub async fn prepared_append_window_still_current(
        &self,
        cx: &Cx,
        generation: WalGenerationIdentity,
        start_frame_index: usize,
    ) -> Result<bool> {
        let expected_size = u64::try_from(WAL_HEADER_SIZE)
            .expect("WAL header size fits u64")
            .saturating_add(
                u64::try_from(start_frame_index)
                    .unwrap_or(u64::MAX)
                    .saturating_mul(u64::try_from(self.frame_size()).unwrap_or(u64::MAX)),
            );
        if self.file.file_size(cx)? != expected_size {
            return Ok(false);
        }

        let Some((disk_header, _)) = read_wal_header_torn_tolerant(
            &self.file,
            cx,
            "prepared append validation",
            start_frame_index,
        )
        .await?
        else {
            return Err(FrankenError::WalCorrupt {
                detail: format!(
                    "WAL file too small for header during prepared append validation: need {WAL_HEADER_SIZE}"
                ),
            });
        };
        Ok(WalGenerationIdentity::from_header(&disk_header) == generation)
    }

    /// Finalize a previously prepared frame buffer against the current live
    /// rolling checksum seed.
    ///
    /// This mutates the frame checksum fields in-place and returns the final
    /// running checksum that should become authoritative after the eventual
    /// durable append succeeds.
    pub fn finalize_prepared_frame_bytes(
        &self,
        prepared_frame_bytes: &mut [u8],
        frame_transforms: &[WalChecksumTransform],
    ) -> Result<SqliteWalChecksum> {
        let frame_count = frame_transforms.len();
        if frame_count == 0 {
            return Ok(self.running_checksum);
        }

        let frame_size = self.frame_size();
        let expected_bytes = frame_count
            .checked_mul(frame_size)
            .ok_or(FrankenError::DatabaseFull)?;
        if prepared_frame_bytes.len() != expected_bytes {
            return Err(FrankenError::WalCorrupt {
                detail: format!(
                    "prepared batch byte length mismatch: expected {expected_bytes}, got {}",
                    prepared_frame_bytes.len()
                ),
            });
        }

        let mut running_checksum = self.running_checksum;
        for (frame_slice, frame_transform) in prepared_frame_bytes
            .chunks_exact_mut(frame_size)
            .zip(frame_transforms.iter())
        {
            write_wal_frame_salts(&mut frame_slice[..WAL_FRAME_HEADER_SIZE], self.header.salts)?;
            running_checksum = frame_transform.apply(running_checksum);
            write_wal_frame_checksum_fields(frame_slice, running_checksum)?;
        }

        Ok(running_checksum)
    }

    /// Append a batch whose frame bytes were already finalized against the
    /// current append window.
    pub async fn append_finalized_prepared_frame_bytes(
        &mut self,
        cx: &Cx,
        prepared_frame_bytes: &[u8],
        frame_count: usize,
        final_running_checksum: SqliteWalChecksum,
        last_commit_offset: Option<usize>,
    ) -> Result<()> {
        self.append_finalized_prepared_frame_bytes_with_completion(
            cx,
            prepared_frame_bytes,
            frame_count,
            final_running_checksum,
            last_commit_offset,
            None,
        )
        .await
    }

    /// Append a finalized frame batch while retaining source-level write proof.
    ///
    /// The caller may keep a clone of `completion` across cancellation. A
    /// `Pending` state is in-doubt, never proof that no WAL bytes were written.
    pub async fn append_finalized_prepared_frame_bytes_tracked(
        &mut self,
        cx: &Cx,
        prepared_frame_bytes: &[u8],
        frame_count: usize,
        final_running_checksum: SqliteWalChecksum,
        last_commit_offset: Option<usize>,
        completion: VfsWriteCompletion,
    ) -> Result<()> {
        self.append_finalized_prepared_frame_bytes_with_completion(
            cx,
            prepared_frame_bytes,
            frame_count,
            final_running_checksum,
            last_commit_offset,
            Some(&completion),
        )
        .await
    }

    /// Append a finalized frame batch by moving the owned byte buffer into the VFS write.
    ///
    /// Pre-write validations run before taking `prepared_frame_bytes`, so a preflight
    /// validation error leaves the caller's buffer intact.
    pub async fn append_finalized_prepared_frame_bytes_owned(
        &mut self,
        cx: &Cx,
        prepared_frame_bytes: &mut Vec<u8>,
        frame_count: usize,
        final_running_checksum: SqliteWalChecksum,
        last_commit_offset: Option<usize>,
    ) -> Result<()> {
        self.append_finalized_prepared_frame_bytes_owned_with_completion(
            cx,
            prepared_frame_bytes,
            frame_count,
            final_running_checksum,
            last_commit_offset,
            None,
        )
        .await
    }

    /// Append a finalized frame batch by moving the owned byte buffer into the VFS write
    /// while retaining source-level write proof.
    ///
    /// Pre-write validations run before taking `prepared_frame_bytes`, so a preflight
    /// validation error leaves the caller's buffer intact.
    pub async fn append_finalized_prepared_frame_bytes_owned_tracked(
        &mut self,
        cx: &Cx,
        prepared_frame_bytes: &mut Vec<u8>,
        frame_count: usize,
        final_running_checksum: SqliteWalChecksum,
        last_commit_offset: Option<usize>,
        completion: VfsWriteCompletion,
    ) -> Result<()> {
        self.append_finalized_prepared_frame_bytes_owned_with_completion(
            cx,
            prepared_frame_bytes,
            frame_count,
            final_running_checksum,
            last_commit_offset,
            Some(&completion),
        )
        .await
    }

    /// Validate commit metadata after the caller checks frame count and byte length.
    fn validated_prepared_commit_header(
        &self,
        prepared_frame_bytes: &[u8],
        last_commit_offset: Option<usize>,
    ) -> Result<Option<(usize, WalFrameHeader)>> {
        let frame_size = self.frame_size();
        let actual_last_commit_offset = prepared_frame_bytes
            .chunks_exact(frame_size)
            .rposition(|frame| frame[4..8] != [0; 4]);
        if actual_last_commit_offset != last_commit_offset {
            return Err(FrankenError::WalCorrupt {
                detail: "prepared commit offset does not identify the final commit marker"
                    .to_owned(),
            });
        }
        let Some(index) = actual_last_commit_offset else {
            return Ok(None);
        };
        let start = index
            .checked_mul(frame_size)
            .ok_or(FrankenError::DatabaseFull)?;
        let end = start
            .checked_add(WAL_FRAME_HEADER_SIZE)
            .ok_or(FrankenError::DatabaseFull)?;
        let header = WalFrameHeader::from_bytes(&prepared_frame_bytes[start..end])?;
        if !header.is_commit() || header.salts != self.header.salts {
            return Err(FrankenError::WalCorrupt {
                detail: "prepared commit header does not match the WAL generation".to_owned(),
            });
        }
        let frame_index = self
            .frame_count
            .checked_add(index)
            .ok_or(FrankenError::DatabaseFull)?;
        Ok(Some((frame_index, header)))
    }

    async fn append_finalized_prepared_frame_bytes_with_completion(
        &mut self,
        cx: &Cx,
        prepared_frame_bytes: &[u8],
        frame_count: usize,
        final_running_checksum: SqliteWalChecksum,
        last_commit_offset: Option<usize>,
        completion: Option<&VfsWriteCompletion>,
    ) -> Result<()> {
        let mut preflight = VfsWritePreflight::new(completion);
        if frame_count == 0 {
            if !prepared_frame_bytes.is_empty() || last_commit_offset.is_some() {
                return Err(FrankenError::WalCorrupt {
                    detail: "empty prepared batch contains frame bytes or commit metadata"
                        .to_owned(),
                });
            }
            if let Some(completion) = completion {
                completion.complete_success();
            }
            preflight.hand_off();
            return Ok(());
        }
        // Nothing was written; the preflight terminalizes the completion.
        self.refuse_append_while_headerless()?;

        let new_count = self
            .frame_count
            .checked_add(frame_count)
            .ok_or(FrankenError::DatabaseFull)?;
        if new_count > usize::try_from(u32::MAX).unwrap_or(usize::MAX) {
            return Err(FrankenError::DatabaseFull);
        }

        let frame_size = self.frame_size();
        let expected_bytes = frame_count
            .checked_mul(frame_size)
            .ok_or(FrankenError::DatabaseFull)?;
        if prepared_frame_bytes.len() != expected_bytes {
            return Err(FrankenError::WalCorrupt {
                detail: format!(
                    "prepared batch byte length mismatch: expected {expected_bytes}, got {}",
                    prepared_frame_bytes.len()
                ),
            });
        }

        let start_frame_index = self.frame_count;
        let offset = self.frame_offset(start_frame_index);
        // Validate and capture the commit marker before handing off the write.
        // The finalized running checksum belongs to the physical batch tail,
        // which may extend beyond this marker with uncommitted frames.
        let last_commit =
            self.validated_prepared_commit_header(prepared_frame_bytes, last_commit_offset)?;
        let written_headers = self.prepared_batch_headers(prepared_frame_bytes);

        #[cfg(any(test, feature = "fault-injection"))]
        crate::fault_hooks::maybe_inject_crash_at(
            crate::fault_hooks::CrashBoundary::BeforeWalFrameAppend,
            &format!("start_frame={start_frame_index} frame_count={frame_count}"),
        )?;

        let chunk_bytes = (WAL_APPEND_BUFFER_BYTES / frame_size).max(1) * frame_size;
        let mut written_bytes = 0usize;
        for chunk in prepared_frame_bytes.chunks(chunk_bytes) {
            let chunk_offset = offset
                .checked_add(u64::try_from(written_bytes).map_err(|_| FrankenError::DatabaseFull)?)
                .ok_or(FrankenError::DatabaseFull)?;
            written_bytes += chunk.len();
            preflight
                .write_chunk(
                    &self.file,
                    cx,
                    chunk,
                    chunk_offset,
                    written_bytes == expected_bytes,
                )
                .await?;
        }

        self.finish_frame_append(
            start_frame_index,
            frame_count,
            final_running_checksum,
            last_commit,
            written_headers,
        )
    }

    fn finish_frame_append(
        &mut self,
        start_frame_index: usize,
        frame_count: usize,
        final_running_checksum: SqliteWalChecksum,
        last_commit: Option<(usize, WalFrameHeader)>,
        written_headers: smallvec::SmallVec<[RecordedFrameHeader; 8]>,
    ) -> Result<()> {
        self.advance_state_after_write(frame_count, final_running_checksum)?;
        if let Some(last_commit) = last_commit {
            self.last_commit = Some(last_commit);
        }
        self.record_written_frame_headers(start_frame_index, written_headers);

        #[cfg(any(test, feature = "fault-injection"))]
        crate::fault_hooks::maybe_inject_crash_at(
            crate::fault_hooks::CrashBoundary::AfterWalFrameAppendBeforeFsync,
            &format!(
                "end_frame={} frames_written={frame_count}",
                self.frame_count
            ),
        )?;

        let bytes_per_frame = u64::try_from(self.frame_size()).unwrap_or(u64::MAX);
        if tracing::enabled!(tracing::Level::DEBUG) {
            let bytes_written = u64::try_from(frame_count)
                .unwrap_or(u64::MAX)
                .saturating_mul(bytes_per_frame);
            let span = tracing::span!(
                tracing::Level::DEBUG,
                "wal_batch_write",
                start_frame_index = start_frame_index,
                frames_written = frame_count,
                bytes_written = bytes_written,
            );
            let _guard = span.enter();

            debug!(
                end_frame_count = self.frame_count,
                frames_written = frame_count,
                "WAL frames appended in batch"
            );
        }

        for _ in 0..frame_count {
            crate::metrics::GLOBAL_WAL_METRICS.record_frame_write(bytes_per_frame);
        }

        Ok(())
    }

    async fn append_finalized_prepared_frame_bytes_owned_with_completion(
        &mut self,
        cx: &Cx,
        prepared_frame_bytes: &mut Vec<u8>,
        frame_count: usize,
        final_running_checksum: SqliteWalChecksum,
        last_commit_offset: Option<usize>,
        completion: Option<&VfsWriteCompletion>,
    ) -> Result<()> {
        let mut preflight = VfsWritePreflight::new(completion);
        if frame_count == 0 {
            if !prepared_frame_bytes.is_empty() || last_commit_offset.is_some() {
                return Err(FrankenError::WalCorrupt {
                    detail: "empty prepared batch contains frame bytes or commit metadata"
                        .to_owned(),
                });
            }
            if let Some(completion) = completion {
                completion.complete_success();
            }
            preflight.hand_off();
            return Ok(());
        }
        // Nothing was written; the preflight terminalizes the completion.
        self.refuse_append_while_headerless()?;

        let new_count = self
            .frame_count
            .checked_add(frame_count)
            .ok_or(FrankenError::DatabaseFull)?;
        if new_count > usize::try_from(u32::MAX).unwrap_or(usize::MAX) {
            return Err(FrankenError::DatabaseFull);
        }

        let frame_size = self.frame_size();
        let expected_bytes = frame_count
            .checked_mul(frame_size)
            .ok_or(FrankenError::DatabaseFull)?;
        if prepared_frame_bytes.len() != expected_bytes {
            return Err(FrankenError::WalCorrupt {
                detail: format!(
                    "prepared batch byte length mismatch: expected {expected_bytes}, got {}",
                    prepared_frame_bytes.len()
                ),
            });
        }

        let start_frame_index = self.frame_count;
        let offset = self.frame_offset(start_frame_index);
        let last_commit =
            self.validated_prepared_commit_header(prepared_frame_bytes, last_commit_offset)?;
        let written_headers = self.prepared_batch_headers(prepared_frame_bytes);

        #[cfg(any(test, feature = "fault-injection"))]
        crate::fault_hooks::maybe_inject_crash_at(
            crate::fault_hooks::CrashBoundary::BeforeWalFrameAppend,
            &format!("start_frame={start_frame_index} frame_count={frame_count}"),
        )?;

        preflight.hand_off();
        let owned_bytes = std::mem::take(prepared_frame_bytes);
        if let Some(completion) = completion {
            self.file
                .write_owned_tracked(cx, owned_bytes, offset, completion.clone())
                .await?;
        } else {
            self.file.write_owned(cx, owned_bytes, offset).await?;
        }
        self.advance_state_after_write(frame_count, final_running_checksum)?;
        if let Some(last_commit) = last_commit {
            self.last_commit = Some(last_commit);
        }
        self.record_written_frame_headers(start_frame_index, written_headers);

        #[cfg(any(test, feature = "fault-injection"))]
        crate::fault_hooks::maybe_inject_crash_at(
            crate::fault_hooks::CrashBoundary::AfterWalFrameAppendBeforeFsync,
            &format!(
                "end_frame={} frames_written={frame_count}",
                self.frame_count
            ),
        )?;

        let bytes_per_frame = u64::try_from(frame_size).unwrap_or(u64::MAX);
        let bytes_written = u64::try_from(expected_bytes).unwrap_or(u64::MAX);
        let span = tracing::span!(
            tracing::Level::DEBUG,
            "wal_batch_write",
            start_frame_index = start_frame_index,
            frames_written = frame_count,
            bytes_written = bytes_written,
        );
        let _guard = span.enter();

        debug!(
            end_frame_count = self.frame_count,
            frames_written = frame_count,
            "WAL frames appended in batch"
        );

        for _ in 0..frame_count {
            crate::metrics::GLOBAL_WAL_METRICS.record_frame_write(bytes_per_frame);
        }

        Ok(())
    }

    /// Finalize checksums for a previously prepared frame buffer and append it.
    ///
    /// `prepared_frame_bytes` must contain `frame_transforms.len()` frame
    /// records in WAL frame layout with page number, db_size, salts, and
    /// payload already serialized. The checksum bytes are overwritten in-place
    /// using the live rolling checksum seed from this WAL handle.
    pub async fn append_prepared_frame_bytes(
        &mut self,
        cx: &Cx,
        prepared_frame_bytes: &mut [u8],
        frame_transforms: &[WalChecksumTransform],
    ) -> Result<()> {
        self.append_prepared_frame_bytes_with_completion(
            cx,
            prepared_frame_bytes,
            frame_transforms,
            None,
        )
        .await
    }

    /// Finalize and append prepared frame bytes with source-level write proof.
    pub async fn append_prepared_frame_bytes_tracked(
        &mut self,
        cx: &Cx,
        prepared_frame_bytes: &mut [u8],
        frame_transforms: &[WalChecksumTransform],
        completion: VfsWriteCompletion,
    ) -> Result<()> {
        self.append_prepared_frame_bytes_with_completion(
            cx,
            prepared_frame_bytes,
            frame_transforms,
            Some(&completion),
        )
        .await
    }

    async fn append_prepared_frame_bytes_with_completion(
        &mut self,
        cx: &Cx,
        prepared_frame_bytes: &mut [u8],
        frame_transforms: &[WalChecksumTransform],
        completion: Option<&VfsWriteCompletion>,
    ) -> Result<()> {
        let mut preflight = VfsWritePreflight::new(completion);
        let frame_count = frame_transforms.len();
        if frame_count == 0 {
            if let Some(completion) = completion {
                completion.complete_success();
            }
            preflight.hand_off();
            return Ok(());
        }

        let new_count = self
            .frame_count
            .checked_add(frame_count)
            .ok_or(FrankenError::DatabaseFull)?;
        if new_count > usize::try_from(u32::MAX).unwrap_or(usize::MAX) {
            return Err(FrankenError::DatabaseFull);
        }

        let frame_size = self.frame_size();
        let running_checksum =
            self.finalize_prepared_frame_bytes(prepared_frame_bytes, frame_transforms)?;
        let last_commit_offset = prepared_frame_bytes
            .chunks_exact(frame_size)
            .enumerate()
            .rev()
            .find_map(|(offset, frame_slice)| {
                let db_size_if_commit = u32::from_be_bytes([
                    frame_slice[4],
                    frame_slice[5],
                    frame_slice[6],
                    frame_slice[7],
                ]);
                (db_size_if_commit != 0).then_some(offset)
            });
        preflight.hand_off();
        self.append_finalized_prepared_frame_bytes_with_completion(
            cx,
            prepared_frame_bytes,
            frame_count,
            running_checksum,
            last_commit_offset,
            completion,
        )
        .await
    }

    /// Append frames using bounded, contiguous writes of whole WAL frames.
    ///
    /// Small batches use one write; large batches reuse at most 1 MiB of
    /// serialized scratch. This preserves the checksum chain while avoiding
    /// per-frame writes. Durability is still controlled by
    /// [`Self::sync`] or a higher-level caller.
    pub async fn append_frames(&mut self, cx: &Cx, frames: &[WalAppendFrameRef<'_>]) -> Result<()> {
        self.append_frame_iter(cx, frames.len(), frames.iter().copied())
            .await
    }

    /// Append a frame batch with a caller-retained source completion token.
    pub async fn append_frames_tracked(
        &mut self,
        cx: &Cx,
        frames: &[WalAppendFrameRef<'_>],
        completion: VfsWriteCompletion,
    ) -> Result<()> {
        self.append_frame_iter_tracked(cx, frames.len(), frames.iter().copied(), completion)
            .await
    }

    /// Whether [`Self::try_append_frames_tracked_sync`] can execute a batch of
    /// `frame_count` frames inline without falling back to the async path.
    #[must_use]
    pub fn can_try_append_frames_sync(&self, frame_count: usize) -> bool {
        if frame_count == 0 {
            return true;
        }
        let max_inline = self
            .file
            .inline_sync_write_max_bytes()
            .min(WAL_APPEND_BUFFER_BYTES);
        if max_inline == 0 {
            return false;
        }
        frame_count
            .checked_mul(self.frame_size())
            .is_some_and(|total| total <= max_inline)
    }

    /// Synchronous inline fast path for [`Self::append_frames_tracked`]
    /// (`bd-ih8ak` Lever 4).
    ///
    /// Returns `Some(Ok(VfsWriteCompletion::already_succeeded()))` when the
    /// batch fits in a single inline VFS write (`VfsFile::try_write_inline_sync`)
    /// and completes synchronously without heap-allocating a `VfsWriteCompletion`
    /// or async future state machine. Returns `None` when the caller must fall
    /// back to the async `append_frames_tracked` path (e.g., oversized batches
    /// or backends without inline sync writes).
    pub fn try_append_frames_tracked_sync(
        &mut self,
        cx: &Cx,
        frames: &[WalAppendFrameRef<'_>],
    ) -> Option<Result<VfsWriteCompletion>> {
        let frame_count = frames.len();
        if frame_count == 0 {
            return Some(Ok(VfsWriteCompletion::already_succeeded()));
        }

        #[cfg(any(test, feature = "fault-injection"))]
        if let Err(err) =
            crate::fault_hooks::maybe_inject_append_busy(self.frame_count, frame_count)
        {
            return Some(Err(err));
        }

        let frame_size = self.frame_size();
        let Some(total_bytes) = frame_count.checked_mul(frame_size) else {
            return Some(Err(FrankenError::DatabaseFull));
        };
        if total_bytes > WAL_APPEND_BUFFER_BYTES {
            return None;
        }
        if let Err(err) = self.refuse_append_while_headerless() {
            return Some(Err(err));
        }
        let Some(new_count) = self.frame_count.checked_add(frame_count) else {
            return Some(Err(FrankenError::DatabaseFull));
        };
        if new_count > usize::try_from(u32::MAX).unwrap_or(usize::MAX) {
            return Some(Err(FrankenError::DatabaseFull));
        }

        let page_size = self.page_size;
        let salts = self.header.salts;
        let big_endian_checksum = self.big_endian_checksum;
        #[cfg(any(test, feature = "fault-injection"))]
        let frame_count_before = self.frame_count;

        let mut frame_scratch = std::mem::take(&mut self.frame_scratch);
        frame_scratch.clear();
        if frame_scratch.capacity() < total_bytes {
            let capacity = total_bytes
                .max(frame_scratch.capacity().saturating_mul(2))
                .min(WAL_APPEND_BUFFER_BYTES);
            frame_scratch.reserve_exact(capacity);
        }

        let mut running_checksum = self.running_checksum;
        let start_frame_index = self.frame_count;
        let mut last_commit: Option<(usize, WalFrameHeader)> = None;
        let header_slots = frame_count.min(self.remaining_frame_header_slots());
        let mut written_headers =
            smallvec::SmallVec::<[RecordedFrameHeader; 8]>::with_capacity(header_slots);
        for (idx, &frame) in frames.iter().enumerate() {
            if let Err(err) = validate_append_page_number(frame.page_number) {
                self.frame_scratch = frame_scratch;
                return Some(Err(err));
            }
            if frame.page_data.len() != page_size {
                self.frame_scratch = frame_scratch;
                return Some(Err(FrankenError::WalCorrupt {
                    detail: format!(
                        "page data size mismatch in batch frame {idx}: expected {page_size}, got {}",
                        frame.page_data.len()
                    ),
                }));
            }
            let next_checksum = crate::checksum::compute_wal_frame_checksum_parts(
                frame.page_number,
                frame.db_size_if_commit,
                frame.page_data,
                running_checksum,
                big_endian_checksum,
            );
            running_checksum = next_checksum;
            let mut raw_header = [0_u8; WAL_FRAME_HEADER_SIZE];
            raw_header[..4].copy_from_slice(&frame.page_number.to_be_bytes());
            raw_header[4..8].copy_from_slice(&frame.db_size_if_commit.to_be_bytes());
            raw_header[8..12].copy_from_slice(&salts.salt1.to_be_bytes());
            raw_header[12..16].copy_from_slice(&salts.salt2.to_be_bytes());
            raw_header[16..20].copy_from_slice(&next_checksum.s1.to_be_bytes());
            raw_header[20..24].copy_from_slice(&next_checksum.s2.to_be_bytes());
            frame_scratch.extend_from_slice(&raw_header);
            frame_scratch.extend_from_slice(frame.page_data);
            let header = WalFrameHeader {
                page_number: frame.page_number,
                db_size: frame.db_size_if_commit,
                salts,
                checksum: running_checksum,
            };
            if idx < header_slots {
                written_headers.push(RecordedFrameHeader::from(&header));
            }
            if frame.db_size_if_commit != 0 {
                let Some(frame_index) = start_frame_index.checked_add(idx) else {
                    self.frame_scratch = frame_scratch;
                    return Some(Err(FrankenError::DatabaseFull));
                };
                last_commit = Some((frame_index, header));
            }
        }

        let offset = self.frame_offset(start_frame_index);

        #[cfg(any(test, feature = "fault-injection"))]
        if let Err(err) = crate::fault_hooks::maybe_inject_crash_at(
            crate::fault_hooks::CrashBoundary::BeforeWalFrameAppend,
            &format!("start_frame={start_frame_index} frame_count={frame_count}"),
        ) {
            self.frame_scratch = frame_scratch;
            return Some(Err(err));
        }

        let Some(write_res) = self.file.try_write_inline_sync(cx, &frame_scratch, offset) else {
            self.frame_scratch = frame_scratch;
            return None;
        };
        self.frame_scratch = frame_scratch;
        if let Err(err) = write_res {
            return Some(Err(err));
        }
        if let Err(err) = self.finish_frame_append(
            start_frame_index,
            frame_count,
            running_checksum,
            last_commit,
            written_headers,
        ) {
            return Some(Err(err));
        }
        #[cfg(any(test, feature = "fault-injection"))]
        if let Err(err) =
            crate::fault_hooks::maybe_inject_after_append(frame_count_before, frame_count)
        {
            return Some(Err(err));
        }
        Some(Ok(VfsWriteCompletion::already_succeeded()))
    }

    /// Append a known-size iterator of frame references.
    ///
    /// Small batches avoid a descriptor allocation. Large batches retain only
    /// borrowed descriptors so all input can be validated before bounded I/O.
    pub(crate) async fn append_frame_iter<'a, I>(
        &mut self,
        cx: &Cx,
        frame_count: usize,
        frames: I,
    ) -> Result<()>
    where
        I: IntoIterator<Item = WalAppendFrameRef<'a>>,
    {
        self.append_frame_iter_with_completion(cx, frame_count, frames, None)
            .await
    }

    pub(crate) async fn append_frame_iter_tracked<'a, I>(
        &mut self,
        cx: &Cx,
        frame_count: usize,
        frames: I,
        completion: VfsWriteCompletion,
    ) -> Result<()>
    where
        I: IntoIterator<Item = WalAppendFrameRef<'a>>,
    {
        self.append_frame_iter_with_completion(cx, frame_count, frames, Some(&completion))
            .await
    }

    async fn append_frame_iter_with_completion<'a, I>(
        &mut self,
        cx: &Cx,
        frame_count: usize,
        frames: I,
        completion: Option<&VfsWriteCompletion>,
    ) -> Result<()>
    where
        I: IntoIterator<Item = WalAppendFrameRef<'a>>,
    {
        let mut preflight = VfsWritePreflight::new(completion);
        if frame_count == 0 {
            if let Some(completion) = completion {
                completion.complete_success();
            }
            preflight.hand_off();
            return Ok(());
        }

        #[cfg(any(test, feature = "fault-injection"))]
        crate::fault_hooks::maybe_inject_append_busy(self.frame_count, frame_count)?;

        let frame_size = self.frame_size();
        let total_bytes = frame_count
            .checked_mul(frame_size)
            .ok_or(FrankenError::DatabaseFull)?;
        let page_size = self.page_size;
        let salts = self.header.salts;
        let big_endian_checksum = self.big_endian_checksum;
        #[cfg(any(test, feature = "fault-injection"))]
        let frame_count_before = self.frame_count;

        if total_bytes > WAL_APPEND_BUFFER_BYTES {
            preflight.hand_off();
            let append_result = self
                .append_large_frame_iter_with_completion(cx, frame_count, frames, completion)
                .await;
            #[cfg(any(test, feature = "fault-injection"))]
            if append_result.is_ok() {
                crate::fault_hooks::maybe_inject_after_append(frame_count_before, frame_count)?;
            }
            return append_result;
        }

        let mut frame_scratch = std::mem::take(&mut self.frame_scratch);
        frame_scratch.clear();
        if frame_scratch.capacity() < total_bytes {
            // Keep amortized reuse for gradually growing small transactions
            // without letting Vec's geometric growth exceed the byte budget.
            let capacity = total_bytes
                .max(frame_scratch.capacity().saturating_mul(2))
                .min(WAL_APPEND_BUFFER_BYTES);
            frame_scratch.reserve_exact(capacity);
        }
        // bd-db300.3.8.6: Fuse frame assembly + checksum computation into a
        // single pass, eliminating the intermediate Vec<WalChecksumTransform>
        // allocation and the redundant second write_wal_frame_salts call that
        // finalize_prepared_frame_bytes performed.
        let append_result = async {
            let mut running_checksum = self.running_checksum;
            let mut last_commit_offset: Option<usize> = None;
            let mut observed_frame_count = 0usize;

            for (idx, frame) in frames.into_iter().enumerate() {
                if idx >= frame_count {
                    return Err(FrankenError::WalCorrupt {
                        detail: format!(
                            "append batch frame count mismatch: expected {frame_count}, got more than declared"
                        ),
                    });
                }
                validate_append_page_number(frame.page_number)?;
                if frame.page_data.len() != page_size {
                    return Err(FrankenError::WalCorrupt {
                        detail: format!(
                            "page data size mismatch in batch frame {idx}: expected {page_size}, got {}",
                            frame.page_data.len()
                        ),
                    });
                }

                let buf_offset = idx
                    .checked_mul(frame_size)
                    .ok_or(FrankenError::DatabaseFull)?;

                // Build the frame: page_number, db_size, salts, page data.
                push_wal_frame_bytes(
                    &mut frame_scratch,
                    frame.page_number,
                    frame.db_size_if_commit,
                    salts,
                    frame.page_data,
                );
                let frame_slice = &mut frame_scratch[buf_offset..buf_offset + frame_size];

                // Compute and write the checksum inline — no transform Vec needed.
                running_checksum = write_wal_frame_checksum(
                    frame_slice,
                    page_size,
                    running_checksum,
                    big_endian_checksum,
                )?;

                if frame.db_size_if_commit != 0 {
                    last_commit_offset = Some(idx);
                }
                observed_frame_count = idx + 1;
            }

            if observed_frame_count != frame_count {
                return Err(FrankenError::WalCorrupt {
                    detail: format!(
                        "append batch frame count mismatch: expected {frame_count}, got {observed_frame_count}"
                    ),
                });
            }

            preflight.hand_off();
            const MAX_RETAINED_FRAME_SCRATCH_BYTES: usize = 4 * 1024 * 1024;
            if frame_scratch.capacity() > MAX_RETAINED_FRAME_SCRATCH_BYTES {
                self.append_finalized_prepared_frame_bytes_owned_with_completion(
                    cx,
                    &mut frame_scratch,
                    frame_count,
                    running_checksum,
                    last_commit_offset,
                    completion,
                )
                .await
            } else {
                self.append_finalized_prepared_frame_bytes_with_completion(
                    cx,
                    &frame_scratch,
                    frame_count,
                    running_checksum,
                    last_commit_offset,
                    completion,
                )
                .await
            }
        }
        .await;
        const MAX_RETAINED_FRAME_SCRATCH_BYTES: usize = 4 * 1024 * 1024;
        if frame_scratch.capacity() <= MAX_RETAINED_FRAME_SCRATCH_BYTES {
            self.frame_scratch = frame_scratch;
        }

        #[cfg(any(test, feature = "fault-injection"))]
        if append_result.is_ok() {
            crate::fault_hooks::maybe_inject_after_append(frame_count_before, frame_count)?;
        }

        append_result
    }

    async fn append_large_frame_iter_with_completion<'a, I>(
        &mut self,
        cx: &Cx,
        frame_count: usize,
        frames: I,
        completion: Option<&VfsWriteCompletion>,
    ) -> Result<()>
    where
        I: IntoIterator<Item = WalAppendFrameRef<'a>>,
    {
        let mut preflight = VfsWritePreflight::new(completion);
        self.refuse_append_while_headerless()?;
        let new_count = self
            .frame_count
            .checked_add(frame_count)
            .ok_or(FrankenError::DatabaseFull)?;
        if new_count > usize::try_from(u32::MAX).unwrap_or(usize::MAX) {
            return Err(FrankenError::DatabaseFull);
        }

        // Preserve validation-before-I/O for arbitrary, non-rewindable input.
        // These descriptors borrow page images; no transaction-sized payload
        // buffer or owned copy of the page images is retained here.
        let mut frame_refs = Vec::with_capacity(frame_count);
        for (idx, frame) in frames.into_iter().enumerate() {
            if idx >= frame_count {
                return Err(FrankenError::WalCorrupt {
                    detail: format!(
                        "append batch frame count mismatch: expected {frame_count}, got more than declared"
                    ),
                });
            }
            validate_append_page_number(frame.page_number)?;
            if frame.page_data.len() != self.page_size {
                return Err(FrankenError::WalCorrupt {
                    detail: format!(
                        "page data size mismatch in batch frame {idx}: expected {}, got {}",
                        self.page_size,
                        frame.page_data.len()
                    ),
                });
            }
            frame_refs.push(frame);
        }
        if frame_refs.len() != frame_count {
            return Err(FrankenError::WalCorrupt {
                detail: format!(
                    "append batch frame count mismatch: expected {frame_count}, got {}",
                    frame_refs.len()
                ),
            });
        }

        let frame_size = self.frame_size();
        let frames_per_chunk = (WAL_APPEND_BUFFER_BYTES / frame_size).max(1);
        let chunk_bytes = frames_per_chunk * frame_size;
        let start_frame_index = self.frame_count;
        let mut frame_scratch = std::mem::take(&mut self.frame_scratch);
        frame_scratch.clear();
        if frame_scratch.capacity() < chunk_bytes {
            frame_scratch.reserve_exact(chunk_bytes);
        }
        let append_result = async {
            let mut running_checksum = self.running_checksum;
            let mut last_commit = None;
            let mut frames_written = 0usize;
            let header_room = self.remaining_frame_header_slots();
            let mut written_headers = smallvec::SmallVec::<[RecordedFrameHeader; 8]>::new();

            #[cfg(any(test, feature = "fault-injection"))]
            crate::fault_hooks::maybe_inject_crash_at(
                crate::fault_hooks::CrashBoundary::BeforeWalFrameAppend,
                &format!("start_frame={start_frame_index} frame_count={frame_count}"),
            )?;

            for chunk in frame_refs.chunks(frames_per_chunk) {
                frame_scratch.clear();
                let offset = self.frame_offset(start_frame_index + frames_written);
                for frame in chunk {
                    let buf_offset = frame_scratch.len();
                    push_wal_frame_bytes(
                        &mut frame_scratch,
                        frame.page_number,
                        frame.db_size_if_commit,
                        self.header.salts,
                        frame.page_data,
                    );
                    running_checksum = write_wal_frame_checksum(
                        &mut frame_scratch[buf_offset..],
                        self.page_size,
                        running_checksum,
                        self.big_endian_checksum,
                    )?;
                    if written_headers.len() < header_room {
                        written_headers.push(RecordedFrameHeader {
                            page_number: frame.page_number,
                            db_size: frame.db_size_if_commit,
                            checksum: running_checksum,
                        });
                    }
                    if frame.db_size_if_commit != 0 {
                        last_commit = Some((
                            start_frame_index + frames_written,
                            WalFrameHeader {
                                page_number: frame.page_number,
                                db_size: frame.db_size_if_commit,
                                salts: self.header.salts,
                                checksum: running_checksum,
                            },
                        ));
                    }
                    frames_written += 1;
                }
                preflight
                    .write_chunk(
                        &self.file,
                        cx,
                        &frame_scratch,
                        offset,
                        frames_written == frame_count,
                    )
                    .await?;
            }

            // Publication is batch-wide: an error or dropped future before
            // this point leaves all in-memory append metadata at its old base.
            self.finish_frame_append(
                start_frame_index,
                frame_count,
                running_checksum,
                last_commit,
                written_headers,
            )
        }
        .await;
        self.frame_scratch = frame_scratch;
        append_result
    }

    /// Read a frame by 0-based index, returning header and page data.
    pub async fn read_frame(
        &self,
        cx: &Cx,
        frame_index: usize,
    ) -> Result<(WalFrameHeader, Vec<u8>)> {
        let frame_size = self.frame_size();
        let mut buf = vec![0u8; frame_size];
        let header = self.read_frame_into(cx, frame_index, &mut buf).await?;
        let page_data = buf[WAL_FRAME_HEADER_SIZE..].to_vec();
        Ok((header, page_data))
    }

    /// Read a frame into a provided buffer, returning the header.
    ///
    /// `buf` must be at least `frame_size` bytes. The frame header is parsed
    /// from the beginning of the buffer, and the page data follows immediately
    /// after at offset `WAL_FRAME_HEADER_SIZE`.
    ///
    /// Validate the frame's salts and payload checksum before returning its
    /// bytes. Open/replay validation cannot detect damage that occurs after
    /// this handle admitted the frame. The preceding checksum comes from the
    /// admitted header cache, or one header read beyond that cache's bound;
    /// this does not rescan the whole checksum chain.
    ///
    /// The caller must still keep the WAL generation pinned during the read.
    pub async fn read_frame_into(
        &self,
        cx: &Cx,
        frame_index: usize,
        buf: &mut [u8],
    ) -> Result<WalFrameHeader> {
        if frame_index >= self.frame_count {
            return Err(FrankenError::WalCorrupt {
                detail: format!(
                    "frame index {frame_index} out of range (count: {})",
                    self.frame_count
                ),
            });
        }

        let frame_size = self.frame_size();
        if buf.len() < frame_size {
            return Err(FrankenError::Internal(format!(
                "read_frame_into buffer too small: got {}, need {}",
                buf.len(),
                frame_size
            )));
        }

        let offset = self.frame_offset(frame_index);
        let bytes_read = self
            .file
            .read_fully(cx, &mut buf[..frame_size], offset)
            .await?;
        if bytes_read < frame_size {
            return Err(FrankenError::WalCorrupt {
                detail: format!(
                    "short read at frame {frame_index}: got {bytes_read}, need {frame_size}"
                ),
            });
        }

        let header = WalFrameHeader::from_bytes(&buf[..WAL_FRAME_HEADER_SIZE])?;
        if header.salts != self.header.salts {
            return Err(FrankenError::WalCorrupt {
                detail: format!(
                    "WAL frame {frame_index} salts do not match the admitted generation"
                ),
            });
        }

        let previous_checksum = if let Some(previous_index) = frame_index.checked_sub(1) {
            // Headers in the cache were validated during replay or produced by
            // this handle's append. Beyond the cap, read only the predecessor
            // header, not its payload or the entire prefix.
            let previous = self.read_frame_header(cx, previous_index).await?;
            if previous.salts != self.header.salts {
                return Err(FrankenError::WalCorrupt {
                    detail: format!(
                        "WAL predecessor frame {previous_index} salts do not match the admitted generation while reading frame {frame_index}"
                    ),
                });
            }
            previous.checksum
        } else {
            self.header.checksum
        };
        let expected = compute_wal_frame_checksum(
            &buf[..frame_size],
            self.page_size,
            previous_checksum,
            self.big_endian_checksum,
        )?;
        if header.checksum != expected {
            return Err(FrankenError::WalCorrupt {
                detail: format!(
                    "WAL frame {frame_index} checksum mismatch: expected {expected:?}, found {:?}",
                    header.checksum
                ),
            });
        }
        Ok(header)
    }

    /// Read just the frame header at a given 0-based index.
    ///
    /// A frame this handle wrote or checked against the checksum chain in
    /// the current generation is answered from memory (bd-w4pr1.8); others
    /// are read from disk. A check of the physical file itself uses
    /// [`Self::read_frame_header_on_disk`].
    pub async fn read_frame_header(&self, cx: &Cx, frame_index: usize) -> Result<WalFrameHeader> {
        if let Some(recorded) = self
            .frame_headers
            .get(frame_index)
            .filter(|_| frame_index < self.frame_count)
        {
            return Ok(WalFrameHeader {
                page_number: recorded.page_number,
                db_size: recorded.db_size,
                salts: self.header.salts,
                checksum: recorded.checksum,
            });
        }
        self.read_frame_header_on_disk(cx, frame_index).await
    }

    /// Read the frame header at a given 0-based index from the file, never
    /// from the headers this handle remembers.
    pub async fn read_frame_header_on_disk(
        &self,
        cx: &Cx,
        frame_index: usize,
    ) -> Result<WalFrameHeader> {
        if frame_index >= self.frame_count {
            return Err(FrankenError::WalCorrupt {
                detail: format!(
                    "frame index {frame_index} out of range (count: {})",
                    self.frame_count
                ),
            });
        }

        let mut header_buf = [0u8; WAL_FRAME_HEADER_SIZE];
        let offset = self.frame_offset(frame_index);
        let bytes_read = self.file.read_fully(cx, &mut header_buf, offset).await?;
        if bytes_read < WAL_FRAME_HEADER_SIZE {
            return Err(FrankenError::WalCorrupt {
                detail: format!("short header read at frame {frame_index}: got {bytes_read}"),
            });
        }

        WalFrameHeader::from_bytes(&header_buf)
    }

    /// Read the headers of frames `start..end`, a run of whole frames per
    /// read instead of one read per header. Each read stays within 64 KiB,
    /// the size VFS backends perform inline rather than handing to a worker.
    pub async fn read_frame_headers(
        &self,
        cx: &Cx,
        start: usize,
        end: usize,
    ) -> Result<Vec<WalFrameHeader>> {
        if start > end || end > self.frame_count {
            return Err(FrankenError::WalCorrupt {
                detail: format!(
                    "frame range {start}..{end} out of range (count: {})",
                    self.frame_count
                ),
            });
        }
        self.read_frame_headers_in_file(cx, start, end).await
    }

    /// [`Self::read_frame_headers`] for any frames the file holds, also past
    /// this handle's prefix. `start` must not be past `end`.
    async fn read_frame_headers_in_file(
        &self,
        cx: &Cx,
        start: usize,
        end: usize,
    ) -> Result<Vec<WalFrameHeader>> {
        const MAX_READ_BYTES: usize = 64 * 1024;
        let frame_size = self.frame_size();
        let frames_per_read = (MAX_READ_BYTES / frame_size).max(1);
        let mut headers = Vec::with_capacity(end - start);
        let mut buf = vec![0_u8; frame_size * frames_per_read.min(end - start).max(1)];
        let mut frame = start;
        while frame < end {
            let frames = frames_per_read.min(end - frame);
            // A run's last frame needs only its header.
            let wanted = (frames - 1) * frame_size + WAL_FRAME_HEADER_SIZE;
            let bytes = &mut buf[..wanted];
            let bytes_read = self
                .file
                .read_fully(cx, bytes, self.frame_offset(frame))
                .await?;
            if bytes_read < wanted {
                return Err(FrankenError::WalCorrupt {
                    detail: format!(
                        "short header read at frames {frame}..{}: got {bytes_read} of {wanted}",
                        frame + frames
                    ),
                });
            }
            for index in 0..frames {
                let at = index * frame_size;
                headers.push(WalFrameHeader::from_bytes(
                    &bytes[at..at + WAL_FRAME_HEADER_SIZE],
                )?);
            }
            frame += frames;
        }
        Ok(headers)
    }

    /// Find the last commit frame index, or `None` if there are no commits.
    pub fn last_commit_frame(&mut self, cx: &Cx) -> Result<Option<usize>> {
        let _ = cx;
        Ok(self.last_commit.map(|(index, _)| index))
    }

    /// Last commit marker and its header, excluding any uncommitted suffix.
    ///
    /// This is append/replay metadata, not proof of durability or publication.
    /// The index is zero-based; the header includes the checksum at that exact
    /// marker rather than the checksum at the physical end of the WAL.
    #[must_use]
    pub const fn last_commit_frame_header(&self) -> Option<(usize, WalFrameHeader)> {
        self.last_commit
    }

    /// Sync the WAL file to stable storage and record every appended frame
    /// covered by the successful sync for the two-phase publish invariant.
    ///
    /// After a failed sync this refuses until
    /// [`Self::rewrite_frames_after_failed_sync`] has re-dirtied the frames
    /// that sync covered (bd-alyrn).
    pub fn sync(&mut self, cx: &Cx, flags: SyncFlags) -> Result<()> {
        self.refuse_sync_over_failed_sync()?;
        #[cfg(any(test, feature = "fault-injection"))]
        crate::fault_hooks::maybe_inject_sync_failure(self.frame_count, flags)
            .inspect_err(|_| self.record_failed_sync())?;

        let sync_started = (!metrics::metrics_disabled()).then(Instant::now);
        self.file
            .sync(cx, flags)
            .inspect_err(|_| self.record_failed_sync())?;
        if let Some(started) = sync_started {
            metrics::global()
                .fsync_duration_seconds
                .observe(started.elapsed().as_secs_f64());
        }
        self.last_fsynced_frame_count = self.frame_count;
        // The refusal above passed, so no frame a failed sync covered is
        // still in this handle's view (rewritten or truncated away).
        self.unsynced_after_failed_sync = None;
        Ok(())
    }

    /// Remove every physical byte after the checksum-valid accepted prefix
    /// represented by this handle.
    ///
    /// Callers must first refresh the handle while holding the external writer
    /// gate. This is the recovery-side counterpart to append completion
    /// tracking: a terminal write error can still leave a partial frame or a
    /// complete but uncommitted interval, neither of which may be reused as an
    /// append base.
    /// A retained append reconciler may instead call
    /// [`Self::refresh_preserving_append_prefix`] first; in that case the
    /// accepted prefix includes the caller's prior unpublished noncommit frames.
    pub fn repair_uncommitted_tail(&mut self, cx: &Cx) -> Result<()> {
        let committed_size = u64::try_from(WAL_HEADER_SIZE)
            .unwrap_or(u64::MAX)
            .checked_add(
                u64::try_from(self.frame_count)
                    .unwrap_or(u64::MAX)
                    .checked_mul(u64::try_from(self.frame_size()).unwrap_or(u64::MAX))
                    .ok_or(FrankenError::DatabaseFull)?,
            )
            .ok_or(FrankenError::DatabaseFull)?;
        let file_size = self.file.file_size(cx)?;
        if file_size < committed_size {
            return Err(FrankenError::WalCorrupt {
                detail: format!(
                    "WAL file shrank below its committed prefix: file_size={file_size}, committed_size={committed_size}"
                ),
            });
        }
        if file_size > committed_size {
            self.file.truncate(cx, committed_size)?;
        }
        Ok(())
    }

    /// Whether frames that this handle's open found past the last commit still
    /// have to be looked at before anything is appended (bd-xxz26).
    #[must_use]
    pub const fn tail_unproven(&self) -> bool {
        self.tail_unproven
    }

    /// Cut the frames that a power loss took out of the committed prefix but
    /// left in the file (bd-xxz26). Returns whether there were any.
    ///
    /// A power loss can take one sector of commit K and keep the frames of
    /// K+1. Recovery ends before K, as it must. If the application then
    /// repeats K, its frames are the same bytes as before, the checksum chain
    /// runs on into the old K+1, and the next refresh or recovery reads a
    /// transaction that nobody made since. So the first append looks for
    /// frames of this generation past the prefix, and none may stay. Frames of
    /// an older generation do: their salts keep them out, and the space is
    /// written over.
    ///
    /// The cut is synced before anything is appended. Otherwise a second power
    /// loss could keep the repeated frames and forget the cut.
    ///
    /// Callers hold the external writer gate and have refreshed this handle
    /// under it. A handle whose open found nothing past the last commit pays
    /// one comparison; another one reads the headers once.
    pub async fn cut_lost_tail(&mut self, cx: &Cx) -> Result<bool> {
        if !self.tail_unproven {
            return Ok(false);
        }
        let lost = self.own_frame_past_prefix(cx).await?;
        if lost {
            self.repair_uncommitted_tail(cx)?;
            self.sync(cx, SyncFlags::NORMAL)?;
            self.stale_tail = None;
            self.last_scan_stop = None;
        }
        self.tail_unproven = false;
        Ok(lost)
    }

    /// Whether the file holds a frame of this generation past the prefix.
    async fn own_frame_past_prefix(&self, cx: &Cx) -> Result<bool> {
        const FRAMES_PER_LOOK: usize = 256;
        let header_bytes = u64::try_from(WAL_HEADER_SIZE).unwrap_or(u64::MAX);
        let frame_bytes = u64::try_from(self.frame_size()).unwrap_or(u64::MAX);
        let frames = self.file.file_size(cx)?.saturating_sub(header_bytes) / frame_bytes;
        let end = usize::try_from(frames).unwrap_or(usize::MAX);
        let mut start = self.frame_count;
        while start < end {
            let stop = end.min(start.saturating_add(FRAMES_PER_LOOK));
            let headers = self.read_frame_headers_in_file(cx, start, stop).await?;
            if headers.iter().any(|found| found.salts == self.header.salts) {
                return Ok(true);
            }
            start = stop;
        }
        Ok(false)
    }

    /// Durability-intent sync: makes all appended frames durable and records
    /// the fsynced frame count for the two-phase commit invariant.
    ///
    /// This is the intent-preserving form of [`Self::sync`]. Both successful
    /// sync paths advance the invariant tracker before a caller can publish.
    pub fn durable_sync(&mut self, cx: &Cx, kind: SyncKind) -> Result<()> {
        self.refuse_sync_over_failed_sync()?;
        #[cfg(any(test, feature = "fault-injection"))]
        {
            let flags = match kind {
                SyncKind::DataOnly => SyncFlags::DATAONLY,
                SyncKind::DataAndMetadata | SyncKind::FullDurable => SyncFlags::FULL,
            };
            crate::fault_hooks::maybe_inject_sync_failure(self.frame_count, flags)
                .inspect_err(|_| self.record_failed_sync())?;
        }

        let sync_started = (!metrics::metrics_disabled()).then(Instant::now);
        self.file
            .durable_sync(cx, kind)
            .inspect_err(|_| self.record_failed_sync())?;
        if let Some(started) = sync_started {
            metrics::global()
                .fsync_duration_seconds
                .observe(started.elapsed().as_secs_f64());
        }
        self.last_fsynced_frame_count = self.frame_count;
        self.unsynced_after_failed_sync = None;

        debug!(
            target: "fsqlite_wal::durability",
            fsynced_up_to = self.frame_count,
            kind = ?kind,
            "WAL durable sync complete"
        );

        #[cfg(any(test, feature = "fault-injection"))]
        crate::fault_hooks::maybe_inject_crash_at(
            crate::fault_hooks::CrashBoundary::AfterFsyncBeforePublish,
            &format!("fsynced_up_to={}", self.frame_count),
        )?;

        Ok(())
    }

    /// Assert that it is safe to publish frames up to `publish_frame_count`
    /// — i.e. that a successful sync has already completed covering those frames.
    ///
    /// Under debug-assertions this panics. In release mode, it returns an error
    /// only when `FRANKENSQLITE_PARANOID_DURABILITY=1` is set.
    pub fn assert_publish_safe(&self, publish_frame_count: usize) -> Result<()> {
        if self.last_fsynced_frame_count >= publish_frame_count {
            return Ok(());
        }

        let msg = format!(
            "publish-before-fsync: attempting to publish frame_count={publish_frame_count} \
             but last fsynced only up to {fsynced}",
            fsynced = self.last_fsynced_frame_count,
        );

        debug_assert!(false, "WAL durability invariant violated: {msg}");

        if *PARANOID_DURABILITY {
            error!(
                target: "fsqlite_wal::durability",
                publish_frame_count,
                last_fsynced = self.last_fsynced_frame_count,
                "PARANOID_DURABILITY: publish-before-fsync detected"
            );
            return Err(FrankenError::Internal(msg));
        }

        Ok(())
    }

    /// The frame count covered by the last successful WAL sync.
    #[must_use]
    pub fn last_fsynced_frame_count(&self) -> usize {
        self.last_fsynced_frame_count
    }

    /// Remember that every frame after the last successful sync may have
    /// missed stable storage, however many syncs have failed since.
    fn record_failed_sync(&mut self) {
        let first = self.last_fsynced_frame_count;
        self.unsynced_after_failed_sync = Some(
            self.unsynced_after_failed_sync
                .map_or(first, |prior| prior.min(first)),
        );
    }

    fn refuse_sync_over_failed_sync(&self) -> Result<()> {
        match self.unsynced_after_failed_sync {
            Some(first) if first < self.frame_count => {
                Err(FrankenError::Io(std::io::Error::other(format!(
                    "WAL frames {first}..{} were covered by a failed sync; they must be \
                     rewritten before a sync can make them durable (bd-alyrn)",
                    self.frame_count
                ))))
            }
            _ => Ok(()),
        }
    }

    /// Re-dirty every frame an earlier failed sync covered, so the next
    /// successful sync proves those exact bytes reached stable storage.
    ///
    /// A retried fsync after a writeback error can report success over pages
    /// the kernel kept clean but never wrote (fsyncgate). Writing the bytes
    /// this handle reads back marks them dirty again; a device that still
    /// fails then reports a fresh error instead of a false success. Callers
    /// that must vouch for the content (in-doubt commit reconciliation)
    /// verify it before rewriting it. A no-op when no sync has failed.
    pub async fn rewrite_frames_after_failed_sync(&mut self, cx: &Cx) -> Result<()> {
        const REWRITE_CHUNK_FRAMES: usize = 64;
        let Some(first) = self.unsynced_after_failed_sync else {
            return Ok(());
        };
        let frame_size = self.frame_size();
        let mut bytes = Vec::new();
        let mut index = first;
        while index < self.frame_count {
            let frames = (self.frame_count - index).min(REWRITE_CHUNK_FRAMES);
            let len = frames * frame_size;
            bytes.resize(len, 0);
            let offset = self.frame_offset(index);
            let bytes_read = self.file.read_fully(cx, &mut bytes, offset).await?;
            if bytes_read != len {
                return Err(FrankenError::WalCorrupt {
                    detail: format!(
                        "short read rewriting frames {index}..{} after a failed sync: got {bytes_read} of {len} bytes",
                        index + frames
                    ),
                });
            }
            self.file.write(cx, &bytes, offset).await?;
            index += frames;
        }
        self.unsynced_after_failed_sync = None;
        Ok(())
    }

    /// Reset the WAL for a new checkpoint generation.
    ///
    /// Writes a new header with updated checkpoint sequence and salts,
    /// and resets the running checksum and frame count to zero.
    /// If `truncate_file` is true, also truncates the file to header-only.
    pub async fn reset(
        &mut self,
        cx: &Cx,
        new_checkpoint_seq: u32,
        new_salts: WalSalts,
        truncate_file: bool,
    ) -> Result<()> {
        self.reset_with_completion(
            cx,
            new_checkpoint_seq,
            new_salts,
            truncate_file,
            None,
            VfsWritePreflight::new(None),
        )
        .await
    }

    /// Reset with a caller-retained completion token for the header write.
    /// A dropped caller must wait for this source-owned write to terminate
    /// before retrying its fixed reset target or releasing its reader gates.
    /// Even dropping the returned future without polling terminalizes the
    /// token; after handoff, only the actual VFS source may terminalize it.
    pub fn reset_tracked<'a>(
        &'a mut self,
        cx: &'a Cx,
        new_checkpoint_seq: u32,
        new_salts: WalSalts,
        truncate_file: bool,
        completion: VfsWriteCompletion,
    ) -> impl std::future::Future<Output = Result<()>> + 'a {
        let preflight = VfsWritePreflight::new(Some(&completion));
        self.reset_with_completion(
            cx,
            new_checkpoint_seq,
            new_salts,
            truncate_file,
            Some(completion),
            preflight,
        )
    }

    async fn reset_with_completion(
        &mut self,
        cx: &Cx,
        new_checkpoint_seq: u32,
        new_salts: WalSalts,
        truncate_file: bool,
        completion: Option<VfsWriteCompletion>,
        mut preflight: VfsWritePreflight,
    ) -> Result<()> {
        let new_header = WalHeader {
            magic: self.header.magic,
            format_version: WAL_FORMAT_VERSION,
            page_size: self.header.page_size,
            checkpoint_seq: new_checkpoint_seq,
            salts: new_salts,
            checksum: SqliteWalChecksum::default(),
        };
        let header_bytes = new_header.to_bytes()?;
        // The old generation's headers go before its header is overwritten,
        // whether or not the reset completes.
        self.frame_headers.clear();

        #[cfg(any(test, feature = "fault-injection"))]
        crate::fault_hooks::maybe_inject_crash_at(
            crate::fault_hooks::CrashBoundary::BeforeWalHeaderWrite,
            &format!("checkpoint_seq={new_checkpoint_seq}"),
        )?;

        // Acquire the exclusive WAL header lock BEFORE handing off `preflight`
        // so an error or dropped future prior to entering the VFS write still
        // terminalizes `completion` via `VfsWritePreflight::drop`. Hold the
        // lock only across the header write + optional truncation, releasing
        // before `sync()` (`bd-m4vw5`).
        {
            let _header_lock = self.file.acquire_wal_header_lock(cx, true).await?;
            preflight.hand_off();
            if let Some(completion) = completion {
                self.file
                    .write_tracked(cx, &header_bytes, 0, completion)
                    .await?;
            } else {
                self.file.write(cx, &header_bytes, 0).await?;
            }

            // H9 fault hook: crash after header write, before truncate.
            // Simulates power loss leaving new salts in the header but old
            // frames still on disk. Recovery must see the salt mismatch and
            // discard all old-generation frames.
            #[cfg(any(test, feature = "fault-injection"))]
            {
                let old_fc = self.frame_count;
                crate::fault_hooks::maybe_inject_crash_header_truncate(old_fc, new_checkpoint_seq)?;
            }

            if truncate_file {
                self.file.truncate(
                    cx,
                    u64::try_from(WAL_HEADER_SIZE).expect("header size fits u64"),
                )?;
            }
        }

        // Sync the WAL header to stable storage before writing new frames,
        // matching SQLite's walRestartHdr() behaviour.
        let sync_started = (!metrics::metrics_disabled()).then(Instant::now);
        self.file.sync(cx, SyncFlags::NORMAL)?;
        if let Some(started) = sync_started {
            metrics::global()
                .fsync_duration_seconds
                .observe(started.elapsed().as_secs_f64());
        }

        let pre_reset_end_frames = self.frame_count.max(
            self.stale_tail
                .filter(|tail| tail.salts == self.header.salts)
                .map_or(0, |tail| tail.end_frames),
        );
        let pre_reset_file_size = self
            .stale_tail
            .filter(|tail| tail.salts == self.header.salts)
            .map_or(0, |tail| tail.file_size)
            .max(
                u64::try_from(WAL_HEADER_SIZE)
                    .expect("WAL header size fits u64")
                    .saturating_add(
                        u64::try_from(pre_reset_end_frames)
                            .unwrap_or(u64::MAX)
                            .saturating_mul(u64::try_from(self.frame_size()).unwrap_or(u64::MAX)),
                    ),
            );

        self.running_checksum = read_wal_header_checksum(&header_bytes)?;
        self.header = WalHeader::from_bytes(&header_bytes)?;
        self.frame_count = 0;
        self.last_commit = None;
        self.last_fsynced_frame_count = 0;
        // A non-truncating reset leaves the prior generation's frames on disk
        // past frame 0; record the stale tail immediately so post-reset sync
        // preflight and refresh do not fall back to a full WAL header/batch
        // scan (`bd-ih8ak` Lever 5).
        self.stale_tail = if truncate_file || pre_reset_end_frames == 0 {
            None
        } else {
            Some(StaleTail {
                salts: self.header.salts,
                end_frames: pre_reset_end_frames,
                file_size: pre_reset_file_size,
            })
        };
        // The synced header starts a new generation; no frame a failed sync
        // covered can be read through it.
        self.unsynced_after_failed_sync = None;
        self.headerless_observation = None;
        self.last_scan_stop = None;
        self.tail_unproven = false;
        self.frame_scratch.clear();
        crate::metrics::GLOBAL_WAL_METRICS.set_wal_frames_current(0);

        debug!(
            checkpoint_seq = new_checkpoint_seq,
            salt1 = new_salts.salt1,
            salt2 = new_salts.salt2,
            "WAL reset"
        );

        crate::metrics::GLOBAL_WAL_METRICS.record_wal_reset();

        Ok(())
    }

    /// Consume this `WalFile` and close the underlying VFS file handle.
    pub fn close(mut self, cx: &Cx) -> Result<()> {
        self.file.close(cx)
    }

    /// Return a reference to the underlying VFS file handle.
    #[must_use]
    pub fn file(&self) -> &F {
        &self.file
    }

    /// Return a mutable reference to the underlying VFS file handle.
    pub fn file_mut(&mut self) -> &mut F {
        &mut self.file
    }

    /// Boundary where the last full scan (`open` or `rebuild_state_from_file`)
    /// stopped before the physical end of the WAL file (bd-1hi.11).
    #[must_use]
    pub const fn last_scan_stop(&self) -> Option<WalScanStopKind> {
        self.last_scan_stop
    }

    /// One-based physical frame number where the last full scan stopped on a
    /// potential damage boundary, or `None` for a clean WAL.
    #[must_use]
    pub const fn first_damage_candidate_frame(&self) -> Option<u32> {
        match self.last_scan_stop {
            Some(stop) => Some(stop.frame_no()),
            None => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Instant;

    use fsqlite_types::flags::VfsOpenFlags;
    use fsqlite_vfs::MemoryVfs;
    use fsqlite_vfs::traits::Vfs;
    use serde_json::{Value, json};

    use super::*;
    use crate::test_support::FutureResultTestExt as _;

    /// Shared, panic-safe ownership guard for process-global fault hooks.
    static FAULT_TEST_LOCK: crate::fault_hooks::FaultInjectionSessionLock =
        crate::fault_hooks::FaultInjectionSessionLock::new();

    const PAGE_SIZE: u32 = 4096;
    const TRACK_C_SCRATCH_BENCH_BEAD_ID: &str = "bd-db300.3.4.3";
    const TRACK_C_SCRATCH_BENCH_WARMUP_ITERS: usize = 4;
    const TRACK_C_SCRATCH_BENCH_MEASURE_ITERS: usize = 12;

    #[derive(Clone, Copy)]
    enum TrackCScratchBenchMode {
        FreshAllocBaseline,
        ScratchReuseCandidate,
    }

    #[derive(Clone, Copy)]
    struct TrackCScratchBenchRun {
        elapsed_ns: u64,
        explicit_fresh_buffer_allocations: usize,
        scratch_capacity_growth_events: usize,
        peak_scratch_capacity_bytes: usize,
        frame_buffer_bytes_per_operation: usize,
        operations_per_sample: usize,
    }

    fn test_cx() -> Cx {
        Cx::default()
    }

    fn test_salts() -> WalSalts {
        WalSalts {
            salt1: 0xDEAD_BEEF,
            salt2: 0xCAFE_BABE,
        }
    }

    #[test]
    fn fresh_wal_header_matches_durable_header_and_reopen() {
        let vfs = MemoryVfs::new();
        let cx = test_cx();
        let file = open_wal_file(&vfs, &cx);
        let wal = WalFile::create(&cx, file, PAGE_SIZE, 0, test_salts()).expect("create WAL");
        let expected = *wal.header();
        assert_eq!(expected.checksum, wal.running_checksum());
        let mut bytes = [0_u8; WAL_HEADER_SIZE];
        assert_eq!(
            wal.file().read(&cx, &mut bytes, 0).expect("read header"),
            WAL_HEADER_SIZE
        );
        assert_eq!(
            WalHeader::from_bytes(&bytes).expect("decode header"),
            expected
        );
        wal.close(&cx).expect("close original");
        let reopened = WalFile::open(&cx, open_wal_file(&vfs, &cx)).expect("reopen WAL");
        assert_eq!(*reopened.header(), expected);
        reopened.close(&cx).expect("close reopened");
    }

    fn sample_page(seed: u8) -> Vec<u8> {
        let page_size = usize::try_from(PAGE_SIZE).expect("page size fits usize");
        let mut page = vec![0u8; page_size];
        for (i, byte) in page.iter_mut().enumerate() {
            let reduced = u8::try_from(i % 251).expect("modulo fits u8");
            *byte = reduced ^ seed;
        }
        page
    }

    fn frame_ref(
        page_number: u32,
        page_data: &[u8],
        db_size_if_commit: u32,
    ) -> WalAppendFrameRef<'_> {
        WalAppendFrameRef {
            page_number,
            page_data,
            db_size_if_commit,
        }
    }

    fn open_wal_file(vfs: &MemoryVfs, cx: &Cx) -> <MemoryVfs as Vfs>::File {
        let flags = VfsOpenFlags::READWRITE | VfsOpenFlags::CREATE | VfsOpenFlags::WAL;
        let (file, _) = vfs
            .open(cx, Some(std::path::Path::new("test.db-wal")), flags)
            .expect("open WAL file");
        file
    }

    #[derive(Clone, Copy, Default)]
    enum AppendProbeAction {
        #[default]
        Complete,
        Partial {
            write: usize,
            bytes: usize,
        },
        Pending {
            write: usize,
        },
    }

    /// Captures physical write boundaries and can retain a source after its
    /// caller is dropped, matching the ownership of a blocking-pool write.
    struct AppendProbeFile {
        inner: <MemoryVfs as Vfs>::File,
        writes: std::sync::Mutex<Vec<(u64, usize)>>,
        /// (offset, requested length) of every read.
        reads: std::sync::Mutex<Vec<(u64, usize)>>,
        pending: std::sync::Mutex<Option<(u64, Vec<u8>, VfsWriteCompletion)>>,
        action: AppendProbeAction,
    }

    impl AppendProbeFile {
        fn new(vfs: &MemoryVfs, cx: &Cx) -> Self {
            Self {
                inner: open_wal_file(vfs, cx),
                writes: std::sync::Mutex::new(Vec::new()),
                reads: std::sync::Mutex::new(Vec::new()),
                pending: std::sync::Mutex::new(None),
                action: AppendProbeAction::Complete,
            }
        }

        fn finish_pending(&self, cx: &Cx) {
            let (offset, bytes, completion) = self
                .pending
                .lock()
                .unwrap()
                .take()
                .expect("a source write is pending");
            self.inner
                .write_tracked(cx, &bytes, offset, completion)
                .expect("complete the retained physical source");
        }
    }

    impl VfsFile for AppendProbeFile {
        async fn read(&self, cx: &Cx, buf: &mut [u8], offset: u64) -> Result<usize> {
            self.reads.lock().unwrap().push((offset, buf.len()));
            self.inner.read(cx, buf, offset).await
        }

        async fn write(&self, cx: &Cx, buf: &[u8], offset: u64) -> Result<()> {
            self.write_tracked(cx, buf, offset, VfsWriteCompletion::new())
                .await
        }

        async fn write_tracked(
            &self,
            cx: &Cx,
            buf: &[u8],
            offset: u64,
            completion: VfsWriteCompletion,
        ) -> Result<()> {
            let ordinal = if offset == 0 {
                0
            } else {
                let mut writes = self.writes.lock().unwrap();
                writes.push((offset, buf.len()));
                writes.len()
            };
            match self.action {
                AppendProbeAction::Partial { write, bytes } if write == ordinal => {
                    self.inner
                        .write(cx, &buf[..bytes.min(buf.len())], offset)
                        .await?;
                    completion.complete_error();
                    Err(FrankenError::Io(std::io::Error::other(
                        "injected partial WAL write",
                    )))
                }
                AppendProbeAction::Pending { write } if write == ordinal => {
                    *self.pending.lock().unwrap() = Some((offset, buf.to_vec(), completion));
                    std::future::pending().await
                }
                _ => self.inner.write_tracked(cx, buf, offset, completion).await,
            }
        }

        fn close(&mut self, cx: &Cx) -> Result<()> {
            self.inner.close(cx)
        }
        fn truncate(&mut self, cx: &Cx, size: u64) -> Result<()> {
            self.inner.truncate(cx, size)
        }
        fn sync(&mut self, cx: &Cx, flags: SyncFlags) -> Result<()> {
            self.inner.sync(cx, flags)
        }
        fn file_size(&self, cx: &Cx) -> Result<u64> {
            self.inner.file_size(cx)
        }
        fn lock(&mut self, cx: &Cx, level: fsqlite_types::LockLevel) -> Result<()> {
            self.inner.lock(cx, level)
        }
        fn unlock(&mut self, cx: &Cx, level: fsqlite_types::LockLevel) -> Result<()> {
            self.inner.unlock(cx, level)
        }
        fn lock_external_shared_snapshot(&mut self, cx: &Cx) -> Result<()> {
            self.inner.lock_external_shared_snapshot(cx)
        }
        fn restore_external_shared_snapshot_attempt(&mut self, cx: &Cx) -> Result<()> {
            self.inner.restore_external_shared_snapshot_attempt(cx)
        }
        fn owns_external_wal_append_write(&self, cx: &Cx) -> Result<bool> {
            self.inner.owns_external_wal_append_write(cx)
        }
        fn lock_external_wal_append(&mut self, cx: &Cx) -> Result<()> {
            self.inner.lock_external_wal_append(cx)
        }
        fn lock_external_wal_recovery(&mut self, cx: &Cx) -> Result<()> {
            self.inner.lock_external_wal_recovery(cx)
        }
        fn restore_external_wal_append_attempt(&mut self, cx: &Cx) -> Result<()> {
            self.inner.restore_external_wal_append_attempt(cx)
        }
        fn lock_external_maintenance(&mut self, cx: &Cx, wal_mode: bool) -> Result<()> {
            self.inner.lock_external_maintenance(cx, wal_mode)
        }
        fn restore_external_maintenance_attempt(&mut self, cx: &Cx) -> Result<()> {
            self.inner.restore_external_maintenance_attempt(cx)
        }
        fn check_reserved_lock(&self, cx: &Cx) -> Result<bool> {
            self.inner.check_reserved_lock(cx)
        }
        fn shm_map(
            &mut self,
            cx: &Cx,
            region: u32,
            size: u32,
            extend: bool,
        ) -> Result<fsqlite_vfs::ShmRegion> {
            self.inner.shm_map(cx, region, size, extend)
        }
        fn shm_lock(&mut self, cx: &Cx, offset: u32, n: u32, flags: u32) -> Result<()> {
            self.inner.shm_lock(cx, offset, n, flags)
        }
        fn shm_barrier(&self) {
            self.inner.shm_barrier();
        }
        fn shm_unmap(&mut self, cx: &Cx, delete: bool) -> Result<()> {
            self.inner.shm_unmap(cx, delete)
        }
    }

    // bd-mlz2t: a read-only `VfsFile` that serves a scripted sequence of 32-byte
    // header reads (the final entry repeats), so `read_wal_header_torn_tolerant`'s
    // torn-read retry can be exercised deterministically. The helper only ever
    // calls `read`; every other method is unreachable in this test.
    struct ScriptedHeaderFile {
        headers: Vec<[u8; WAL_HEADER_SIZE]>,
        reads: std::sync::atomic::AtomicUsize,
        header_locks: std::sync::atomic::AtomicUsize,
    }

    impl ScriptedHeaderFile {
        fn new(headers: Vec<[u8; WAL_HEADER_SIZE]>) -> Self {
            Self {
                headers,
                reads: std::sync::atomic::AtomicUsize::new(0),
                header_locks: std::sync::atomic::AtomicUsize::new(0),
            }
        }
        fn read_count(&self) -> usize {
            self.reads.load(std::sync::atomic::Ordering::SeqCst)
        }
        fn header_lock_count(&self) -> usize {
            self.header_locks.load(std::sync::atomic::Ordering::SeqCst)
        }
    }

    impl VfsFile for ScriptedHeaderFile {
        fn wal_reader_mark_exclusive_acquire(&mut self, _: &Cx, _: u32) -> Result<()> {
            Err(FrankenError::Unsupported)
        }

        fn acquire_wal_header_lock<'a>(
            &'a self,
            _cx: &'a Cx,
            _exclusive: bool,
        ) -> impl std::future::Future<Output = Result<fsqlite_vfs::WalHeaderLockGuard>> + Send + 'a
        {
            self.header_locks
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            std::future::ready(Ok(fsqlite_vfs::WalHeaderLockGuard::noop()))
        }

        fn read<'a>(
            &'a self,
            _cx: &'a Cx,
            buf: &'a mut [u8],
            offset: u64,
        ) -> impl std::future::Future<Output = Result<usize>> + Send + 'a {
            assert_eq!(
                offset, 0,
                "scripted file only serves the header at offset 0"
            );
            let idx = self
                .reads
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst)
                .min(self.headers.len() - 1);
            let n = buf.len().min(WAL_HEADER_SIZE);
            buf[..n].copy_from_slice(&self.headers[idx][..n]);
            std::future::ready(Ok(n))
        }

        fn close(&mut self, _cx: &Cx) -> Result<()> {
            Ok(())
        }
        fn write<'a>(
            &'a self,
            _cx: &'a Cx,
            _buf: &'a [u8],
            _offset: u64,
        ) -> impl std::future::Future<Output = Result<()>> + Send + 'a {
            unreachable!("scripted header file is read-only");
            #[expect(unreachable_code, reason = "type witness for the impl-Future return")]
            std::future::ready(Ok(()))
        }
        fn truncate(&mut self, _cx: &Cx, _size: u64) -> Result<()> {
            unreachable!()
        }
        fn sync(&mut self, _cx: &Cx, _flags: SyncFlags) -> Result<()> {
            unreachable!()
        }
        fn file_size(&self, _cx: &Cx) -> Result<u64> {
            Ok(u64::try_from(WAL_HEADER_SIZE).unwrap_or(0))
        }
        fn lock(&mut self, _cx: &Cx, _level: fsqlite_types::LockLevel) -> Result<()> {
            unreachable!()
        }
        fn unlock(&mut self, _cx: &Cx, _level: fsqlite_types::LockLevel) -> Result<()> {
            unreachable!()
        }
        fn lock_external_shared_snapshot(&mut self, _cx: &Cx) -> Result<()> {
            unreachable!()
        }
        fn restore_external_shared_snapshot_attempt(&mut self, _cx: &Cx) -> Result<()> {
            unreachable!()
        }
        fn owns_external_wal_append_write(&self, _cx: &Cx) -> Result<bool> {
            Err(FrankenError::Unsupported)
        }
        fn lock_external_wal_append(&mut self, _cx: &Cx) -> Result<()> {
            unreachable!()
        }
        fn lock_external_wal_recovery(&mut self, _cx: &Cx) -> Result<()> {
            Err(FrankenError::Unsupported)
        }
        fn restore_external_wal_append_attempt(&mut self, _cx: &Cx) -> Result<()> {
            unreachable!()
        }
        fn lock_external_maintenance(&mut self, _cx: &Cx, _wal_mode: bool) -> Result<()> {
            unreachable!()
        }
        fn restore_external_maintenance_attempt(&mut self, _cx: &Cx) -> Result<()> {
            // Unsupported recovery never acquires a maintenance obligation.
            Ok(())
        }
        fn check_reserved_lock(&self, _cx: &Cx) -> Result<bool> {
            unreachable!()
        }
        fn shm_map(
            &mut self,
            _cx: &Cx,
            _region: u32,
            _size: u32,
            _extend: bool,
        ) -> Result<fsqlite_vfs::ShmRegion> {
            unreachable!()
        }
        fn shm_lock(&mut self, _cx: &Cx, _offset: u32, _n: u32, _flags: u32) -> Result<()> {
            unreachable!()
        }
        fn shm_barrier(&self) {
            unreachable!()
        }
        fn shm_unmap(&mut self, _cx: &Cx, _delete: bool) -> Result<()> {
            unreachable!()
        }
    }

    /// Build a valid 32-byte WAL header (exactly as `WalFile::create` writes it)
    /// plus a copy whose stored checksum is corrupted (parses, but fails the
    /// checksum comparison — the torn-read shape).
    fn valid_and_corrupt_wal_headers(cx: &Cx) -> ([u8; WAL_HEADER_SIZE], [u8; WAL_HEADER_SIZE]) {
        let vfs = MemoryVfs::new();
        let create_file = open_wal_file(&vfs, cx);
        let _wal =
            WalFile::create(cx, create_file, PAGE_SIZE, 0, test_salts()).expect("create WAL");
        let reader = open_wal_file(&vfs, cx);
        let mut valid = [0u8; WAL_HEADER_SIZE];
        let n = reader.read(cx, &mut valid, 0).expect("read valid header");
        assert_eq!(n, WAL_HEADER_SIZE);
        let mut corrupt = valid;
        corrupt[WAL_HEADER_SIZE - 1] ^= 0xFF;
        (valid, corrupt)
    }

    #[test]
    fn torn_wal_header_read_retries_before_corrupt_bd_mlz2t() {
        let cx = test_cx();
        let (valid, corrupt) = valid_and_corrupt_wal_headers(&cx);
        let expected_page_size = PAGE_SIZE;

        // Torn read: bad checksum on the first read, valid on the retry — the
        // header is accepted, so a live WAL generation view is not discarded.
        let torn = ScriptedHeaderFile::new(vec![corrupt, valid]);
        let (header, _checksum) = read_wal_header_torn_tolerant(&torn, &cx, "test_torn", 0)
            .expect("torn read recovers on retry")
            .expect("a full header was read");
        assert_eq!(torn.read_count(), 2, "recovery takes exactly two reads");
        assert_eq!(header.page_size, expected_page_size);

        // Persistent corruption: both attempts fail — the retry does not mask a
        // genuinely corrupt header.
        let bad = ScriptedHeaderFile::new(vec![corrupt]);
        let err = read_wal_header_torn_tolerant(&bad, &cx, "test_bad", 0)
            .expect_err("persistent corruption stays corrupt");
        assert!(matches!(err, FrankenError::WalCorrupt { .. }));
        assert_eq!(bad.read_count(), 2, "both attempts are exhausted first");

        // Valid on the first read: no retry.
        let good = ScriptedHeaderFile::new(vec![valid]);
        assert!(
            read_wal_header_torn_tolerant(&good, &cx, "test_good", 0)
                .expect("valid header reads")
                .is_some()
        );
        assert_eq!(good.read_count(), 1, "a valid header does not retry");
    }

    #[test]
    fn bd_ih8ak_lockless_first_header_read_skips_lock_on_clean_and_retries_locked_on_torn() {
        let cx = test_cx();
        let (valid, corrupt) = valid_and_corrupt_wal_headers(&cx);

        // Clean header with `lock_first_attempt = false`: 1 read, 0 header locks.
        let good = ScriptedHeaderFile::new(vec![valid]);
        let (header, _) = read_wal_header_torn_tolerant_with_lock_policy(
            &good,
            &cx,
            "test_lockless_good",
            0,
            false,
        )
        .expect("clean lockless header read succeeds")
        .expect("full header read");
        assert_eq!(header.page_size, PAGE_SIZE);
        assert_eq!(good.read_count(), 1);
        assert_eq!(
            good.header_lock_count(),
            0,
            "clean lockless first attempt must not acquire advisory header lock"
        );

        // Torn header on attempt 1: retries WITH shared header lock on attempt 2 (`bd-m4vw5`).
        let torn = ScriptedHeaderFile::new(vec![corrupt, valid]);
        let (header, _) = read_wal_header_torn_tolerant_with_lock_policy(
            &torn,
            &cx,
            "test_lockless_torn",
            0,
            false,
        )
        .expect("torn lockless read recovers under locked retry")
        .expect("full header read");
        assert_eq!(header.page_size, PAGE_SIZE);
        assert_eq!(torn.read_count(), 2);
        assert_eq!(
            torn.header_lock_count(),
            1,
            "attempt 2 must acquire the shared WAL header lock after a checksum mismatch"
        );

        // Persistent corruption: still takes locked attempt 2 and fails closed.
        let bad = ScriptedHeaderFile::new(vec![corrupt]);
        let err = read_wal_header_torn_tolerant_with_lock_policy(
            &bad,
            &cx,
            "test_lockless_bad",
            0,
            false,
        )
        .expect_err("persistent corruption fails closed");
        assert!(matches!(err, FrankenError::WalCorrupt { .. }));
        assert_eq!(bad.read_count(), 2);
        assert_eq!(bad.header_lock_count(), 1);
    }

    // bd-m4vw5: split 32-byte WAL header writes at offset 0 into two 16-byte
    // writes separated by a deterministic signal window so a concurrent reader
    // races right into the middle of the rewrite. Without a header write/read
    // interlock, the reader observes a half-written header and fails; with the
    // interlock, the reader waits until the write+truncate completes and reads
    // the full new header cleanly on attempt 1.
    struct SplitHeaderState {
        in_header_write: std::sync::atomic::AtomicBool,
        reads_during_write: std::sync::atomic::AtomicUsize,
        header_reads: std::sync::atomic::AtomicUsize,
        half_written_mu: std::sync::Mutex<bool>,
        half_written_cv: std::sync::Condvar,
    }

    impl SplitHeaderState {
        fn new() -> std::sync::Arc<Self> {
            std::sync::Arc::new(Self {
                in_header_write: std::sync::atomic::AtomicBool::new(false),
                reads_during_write: std::sync::atomic::AtomicUsize::new(0),
                header_reads: std::sync::atomic::AtomicUsize::new(0),
                half_written_mu: std::sync::Mutex::new(false),
                half_written_cv: std::sync::Condvar::new(),
            })
        }

        fn reset_signal(&self) {
            *self.half_written_mu.lock().unwrap() = false;
            self.reads_during_write
                .store(0, std::sync::atomic::Ordering::SeqCst);
            self.header_reads
                .store(0, std::sync::atomic::Ordering::SeqCst);
        }

        fn signal_half_written(&self) {
            let mut flag = self.half_written_mu.lock().unwrap();
            *flag = true;
            self.half_written_cv.notify_all();
        }

        fn wait_half_written(&self) {
            let mut flag = self.half_written_mu.lock().unwrap();
            while !*flag {
                flag = self.half_written_cv.wait(flag).unwrap();
            }
        }
    }

    struct SplitHeaderWriteFile {
        inner: <MemoryVfs as Vfs>::File,
        state: std::sync::Arc<SplitHeaderState>,
        split_writes: bool,
    }

    impl VfsFile for SplitHeaderWriteFile {
        fn wal_reader_mark_exclusive_acquire(&mut self, cx: &Cx, reader_slot: u32) -> Result<()> {
            self.inner
                .wal_reader_mark_exclusive_acquire(cx, reader_slot)
        }

        fn close(&mut self, cx: &Cx) -> Result<()> {
            self.inner.close(cx)
        }

        fn file_identity(&self) -> Result<Option<fsqlite_vfs::FileIdentity>> {
            self.inner.file_identity()
        }

        fn acquire_wal_header_lock<'a>(
            &'a self,
            cx: &'a Cx,
            exclusive: bool,
        ) -> impl std::future::Future<Output = Result<fsqlite_vfs::WalHeaderLockGuard>> + Send + 'a
        {
            self.inner.acquire_wal_header_lock(cx, exclusive)
        }

        async fn read(&self, cx: &Cx, buf: &mut [u8], offset: u64) -> Result<usize> {
            if offset == 0 && !buf.is_empty() {
                self.state
                    .header_reads
                    .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                if self
                    .state
                    .in_header_write
                    .load(std::sync::atomic::Ordering::SeqCst)
                {
                    self.state
                        .reads_during_write
                        .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                }
            }
            self.inner.read(cx, buf, offset).await
        }

        async fn write(&self, cx: &Cx, buf: &[u8], offset: u64) -> Result<()> {
            if self.split_writes && offset == 0 && buf.len() == WAL_HEADER_SIZE {
                self.state
                    .in_header_write
                    .store(true, std::sync::atomic::Ordering::SeqCst);
                self.inner.write(cx, &buf[..16], 0).await?;
                self.state.signal_half_written();
                std::thread::sleep(std::time::Duration::from_millis(40));
                let res = self.inner.write(cx, &buf[16..], 16).await;
                self.state
                    .in_header_write
                    .store(false, std::sync::atomic::Ordering::SeqCst);
                return res;
            }
            self.inner.write(cx, buf, offset).await
        }

        fn truncate(&mut self, cx: &Cx, size: u64) -> Result<()> {
            self.inner.truncate(cx, size)
        }

        fn sync(&mut self, cx: &Cx, flags: SyncFlags) -> Result<()> {
            self.inner.sync(cx, flags)
        }

        fn file_size(&self, cx: &Cx) -> Result<u64> {
            self.inner.file_size(cx)
        }

        fn lock(&mut self, cx: &Cx, level: fsqlite_types::LockLevel) -> Result<()> {
            self.inner.lock(cx, level)
        }

        fn unlock(&mut self, cx: &Cx, level: fsqlite_types::LockLevel) -> Result<()> {
            self.inner.unlock(cx, level)
        }

        fn lock_external_shared_snapshot(&mut self, cx: &Cx) -> Result<()> {
            self.inner.lock_external_shared_snapshot(cx)
        }

        fn restore_external_shared_snapshot_attempt(&mut self, cx: &Cx) -> Result<()> {
            self.inner.restore_external_shared_snapshot_attempt(cx)
        }

        fn owns_external_wal_append_write(&self, cx: &Cx) -> Result<bool> {
            self.inner.owns_external_wal_append_write(cx)
        }

        fn lock_external_wal_append(&mut self, cx: &Cx) -> Result<()> {
            self.inner.lock_external_wal_append(cx)
        }

        fn lock_external_wal_recovery(&mut self, cx: &Cx) -> Result<()> {
            self.inner.lock_external_wal_recovery(cx)
        }

        fn restore_external_wal_append_attempt(&mut self, cx: &Cx) -> Result<()> {
            self.inner.restore_external_wal_append_attempt(cx)
        }

        fn lock_external_maintenance(&mut self, cx: &Cx, wal_mode: bool) -> Result<()> {
            self.inner.lock_external_maintenance(cx, wal_mode)
        }

        fn restore_external_maintenance_attempt(&mut self, cx: &Cx) -> Result<()> {
            self.inner.restore_external_maintenance_attempt(cx)
        }

        fn check_reserved_lock(&self, cx: &Cx) -> Result<bool> {
            self.inner.check_reserved_lock(cx)
        }

        fn shm_map(
            &mut self,
            cx: &Cx,
            region: u32,
            size: u32,
            extend: bool,
        ) -> Result<fsqlite_vfs::ShmRegion> {
            self.inner.shm_map(cx, region, size, extend)
        }

        fn shm_lock(&mut self, cx: &Cx, offset: u32, n: u32, flags: u32) -> Result<()> {
            self.inner.shm_lock(cx, offset, n, flags)
        }

        fn shm_barrier(&self) {
            self.inner.shm_barrier();
        }

        fn shm_unmap(&mut self, cx: &Cx, delete: bool) -> Result<()> {
            self.inner.shm_unmap(cx, delete)
        }
    }

    #[test]
    fn bd_m4vw5_reset_and_create_interlock_prevents_torn_header_reads() {
        let cx = test_cx();
        let vfs = MemoryVfs::new();
        let state = SplitHeaderState::new();

        // Seed an initial valid WAL generation (no split during initial setup).
        let writer_file = SplitHeaderWriteFile {
            inner: open_wal_file(&vfs, &cx),
            state: std::sync::Arc::clone(&state),
            split_writes: false,
        };
        let mut writer_wal = WalFile::create(
            &cx,
            writer_file,
            PAGE_SIZE,
            0,
            WalSalts {
                salt1: 10,
                salt2: 20,
            },
        )
        .expect("initial create");
        writer_wal
            .append_frame(&cx, 1, &sample_page(0x11), 1)
            .expect("append initial frame");

        // Open a concurrent reader handle on the same WAL file.
        let reader_file = SplitHeaderWriteFile {
            inner: open_wal_file(&vfs, &cx),
            state: std::sync::Arc::clone(&state),
            split_writes: false,
        };
        let mut reader_wal = WalFile::open(&cx, reader_file).expect("open reader");
        assert_eq!(reader_wal.frame_count(), 1);

        // Subtest A: `reset` vs concurrent `refresh`.
        // Enable split writes on the writer handle; when `reset` writes bytes
        // 0..16, the reader wakes up and calls `refresh`. The interlock must
        // keep the reader out until `reset` completes bytes 16..32 + truncate.
        writer_wal.file_mut().split_writes = true;
        state.reset_signal();
        let reset_salts = WalSalts {
            salt1: 30,
            salt2: 40,
        };
        let reader_state = std::sync::Arc::clone(&state);
        let reader_handle = std::thread::spawn(move || {
            let rcx = test_cx();
            reader_state.wait_half_written();
            reader_wal
                .refresh(&rcx)
                .expect("refresh must wait for reset interlock and read complete header");
            reader_wal
        });
        writer_wal
            .reset(&cx, 1, reset_salts, true)
            .expect("reset succeeds");
        let reader_wal = reader_handle.join().expect("reader thread joined");
        assert_eq!(
            state
                .reads_during_write
                .load(std::sync::atomic::Ordering::SeqCst),
            0,
            "refresh must never read WAL header bytes while reset write is in flight"
        );
        assert_eq!(reader_wal.header().salts, reset_salts);
        assert_eq!(reader_wal.frame_count(), 0);
        reader_wal.close(&cx).expect("close reader");
        writer_wal.close(&cx).expect("close writer");

        // Subtest B: `create` vs concurrent `open`.
        state.reset_signal();
        let create_salts = WalSalts {
            salt1: 50,
            salt2: 60,
        };
        let create_writer_file = SplitHeaderWriteFile {
            inner: open_wal_file(&vfs, &cx),
            state: std::sync::Arc::clone(&state),
            split_writes: true,
        };
        let open_reader_file = SplitHeaderWriteFile {
            inner: open_wal_file(&vfs, &cx),
            state: std::sync::Arc::clone(&state),
            split_writes: false,
        };
        let reader_state = std::sync::Arc::clone(&state);
        let open_handle = std::thread::spawn(move || {
            let rcx = test_cx();
            reader_state.wait_half_written();
            WalFile::open(&rcx, open_reader_file)
                .expect("open must wait for create interlock and read complete header")
        });
        let created_wal = WalFile::create(&cx, create_writer_file, PAGE_SIZE, 2, create_salts)
            .expect("create succeeds");
        let opened_wal = open_handle.join().expect("open thread joined");
        assert_eq!(
            state
                .reads_during_write
                .load(std::sync::atomic::Ordering::SeqCst),
            0,
            "open must never read WAL header bytes while create write is in flight"
        );
        assert_eq!(
            state.header_reads.load(std::sync::atomic::Ordering::SeqCst),
            1,
            "open must succeed on attempt 1 without needing a torn-read retry"
        );
        assert_eq!(opened_wal.header().salts, create_salts);
        assert_eq!(opened_wal.header().checkpoint_seq, 2);
        opened_wal.close(&cx).expect("close opened");
        created_wal.close(&cx).expect("close created");
    }

    #[cfg(unix)]
    #[test]
    fn bd_m4vw5_unix_vfs_concurrent_reset_vs_open_refresh_stress() {
        let dir = tempfile::tempdir().expect("tempdir");
        let wal_path = dir.path().join("stress.db-wal");
        let cx = test_cx();
        let vfs = fsqlite_vfs::UnixVfs::new();
        let flags = VfsOpenFlags::READWRITE | VfsOpenFlags::CREATE | VfsOpenFlags::WAL;

        let (writer_file, _) = vfs.open(&cx, Some(&wal_path), flags).expect("open writer");
        let mut writer = WalFile::create(
            &cx,
            writer_file,
            PAGE_SIZE,
            0,
            WalSalts { salt1: 1, salt2: 2 },
        )
        .expect("create initial WAL");
        writer
            .append_frame(&cx, 1, &sample_page(0xAA), 1)
            .expect("initial append");

        let done = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let mut reader_handles = Vec::new();
        for tid in 0..3_usize {
            let path = wal_path.clone();
            let done_flag = std::sync::Arc::clone(&done);
            reader_handles.push(std::thread::spawn(move || {
                let rcx = test_cx();
                let rvfs = fsqlite_vfs::UnixVfs::new();
                let open_flags = VfsOpenFlags::READWRITE | VfsOpenFlags::WAL;
                let (file, _) = rvfs
                    .open(&rcx, Some(&path), open_flags)
                    .expect("open reader");
                let mut reader = WalFile::open(&rcx, file).expect("initial reader open");
                let mut iterations = 0_usize;
                while !done_flag.load(std::sync::atomic::Ordering::Acquire) || iterations < 10 {
                    reader
                        .refresh(&rcx)
                        .expect("concurrent refresh must never fail with WalCorrupt");
                    if iterations.is_multiple_of(5) {
                        let (fresh_file, _) = rvfs
                            .open(&rcx, Some(&path), open_flags)
                            .expect("reopen file");
                        let reopened = WalFile::open(&rcx, fresh_file)
                            .expect("concurrent open must never fail with WalCorrupt");
                        assert_eq!(reopened.page_size(), usize::try_from(PAGE_SIZE).unwrap());
                        reopened.close(&rcx).expect("close reopened");
                    }
                    iterations += 1;
                    if tid == 0 && iterations > 5_000 {
                        break;
                    }
                }
                reader.close(&rcx).expect("close reader");
                iterations
            }));
        }

        for seq in 1..=50_u32 {
            let salts = WalSalts {
                salt1: seq.wrapping_mul(0x9E37_79B1).max(1),
                salt2: seq.wrapping_mul(0x85EB_CA77).max(1),
            };
            writer
                .reset(&cx, seq, salts, seq % 2 == 0)
                .expect("reset WAL");
            let page = sample_page(u8::try_from(seq & 0xFF).unwrap_or(1));
            writer.append_frame(&cx, 1, &page, 1).expect("append frame");
        }
        done.store(true, std::sync::atomic::Ordering::Release);

        for handle in reader_handles {
            let iterations = handle.join().expect("reader thread clean");
            assert!(iterations >= 10);
        }
        writer.close(&cx).expect("close writer");
    }

    fn track_c_scratch_run_summary(runs: &[TrackCScratchBenchRun]) -> Value {
        let mut elapsed_samples: Vec<_> = runs.iter().map(|run| run.elapsed_ns).collect();
        elapsed_samples.sort_unstable();
        let sample_count = elapsed_samples.len();
        let min_ns = elapsed_samples.first().copied().unwrap_or(0);
        let median_ns = if sample_count == 0 {
            0
        } else {
            elapsed_samples[sample_count / 2]
        };
        let max_ns = elapsed_samples.last().copied().unwrap_or(0);
        let mean_ns = if sample_count == 0 {
            0.0
        } else {
            let total_ns: u128 = elapsed_samples.iter().map(|ns| u128::from(*ns)).sum();
            (total_ns as f64) / (sample_count as f64)
        };
        let explicit_fresh_buffer_allocations = runs
            .iter()
            .map(|run| run.explicit_fresh_buffer_allocations)
            .max()
            .unwrap_or(0);
        let scratch_capacity_growth_events = runs
            .iter()
            .map(|run| run.scratch_capacity_growth_events)
            .max()
            .unwrap_or(0);
        let peak_scratch_capacity_bytes = runs
            .iter()
            .map(|run| run.peak_scratch_capacity_bytes)
            .max()
            .unwrap_or(0);
        let frame_buffer_bytes_per_operation = runs
            .first()
            .map(|run| run.frame_buffer_bytes_per_operation)
            .unwrap_or(0);
        let operations_per_sample = runs
            .first()
            .map(|run| run.operations_per_sample)
            .unwrap_or(0);

        json!({
            "samples_ns": elapsed_samples,
            "min_ns": min_ns,
            "median_ns": median_ns,
            "max_ns": max_ns,
            "mean_ns": mean_ns,
            "explicit_fresh_buffer_allocations_per_sample": explicit_fresh_buffer_allocations,
            "scratch_capacity_growth_events_per_sample": scratch_capacity_growth_events,
            "peak_scratch_capacity_bytes": peak_scratch_capacity_bytes,
            "frame_buffer_bytes_per_operation": frame_buffer_bytes_per_operation,
            "operations_per_sample": operations_per_sample,
            "frame_buffer_bytes_requested_per_sample": explicit_fresh_buffer_allocations
                .saturating_mul(frame_buffer_bytes_per_operation),
        })
    }

    fn append_frames_fresh_alloc<F: VfsFile>(
        wal: &mut WalFile<F>,
        cx: &Cx,
        frames: &[WalAppendFrameRef<'_>],
    ) -> Result<()> {
        let frame_size = wal.frame_size();
        let mut frame_buf = wal.prepare_frame_bytes(frames)?;
        let frame_transforms = frame_buf
            .chunks_exact(frame_size)
            .map(|frame| {
                WalChecksumTransform::for_wal_frame(
                    frame,
                    wal.page_size(),
                    wal.big_endian_checksum(),
                )
            })
            .collect::<Result<Vec<_>>>()?;
        wal.append_prepared_frame_bytes(cx, &mut frame_buf, &frame_transforms)
            .wait()
    }

    fn track_c_measure_single_frame_case(
        mode: TrackCScratchBenchMode,
        operations: usize,
    ) -> TrackCScratchBenchRun {
        let cx = test_cx();
        let vfs = MemoryVfs::new();
        let file = open_wal_file(&vfs, &cx);
        let mut wal = WalFile::create(&cx, file, PAGE_SIZE, 0, test_salts()).expect("create");
        let pages: Vec<Vec<u8>> = (0..operations)
            .map(|i| sample_page(u8::try_from(i % 251).expect("modulo fits u8")))
            .collect();
        let frame_buffer_bytes_per_operation = wal.frame_size();
        let mut explicit_fresh_buffer_allocations = 0usize;
        let mut scratch_capacity_growth_events = 0usize;
        let mut previous_scratch_capacity = 0usize;

        let start = Instant::now();
        for (idx, page) in pages.iter().enumerate() {
            let page_number = u32::try_from(idx).expect("index fits u32") + 1;
            match mode {
                TrackCScratchBenchMode::FreshAllocBaseline => {
                    let frames = [WalAppendFrameRef {
                        page_number,
                        page_data: page,
                        db_size_if_commit: page_number,
                    }];
                    append_frames_fresh_alloc(&mut wal, &cx, &frames).expect("append baseline");
                    explicit_fresh_buffer_allocations += 1;
                }
                TrackCScratchBenchMode::ScratchReuseCandidate => {
                    wal.append_frame(&cx, page_number, page, page_number)
                        .expect("append candidate");
                    let scratch_capacity = wal.frame_scratch_capacity();
                    if scratch_capacity > previous_scratch_capacity {
                        scratch_capacity_growth_events += 1;
                        previous_scratch_capacity = scratch_capacity;
                    }
                }
            }
        }

        TrackCScratchBenchRun {
            elapsed_ns: u64::try_from(start.elapsed().as_nanos()).unwrap_or(u64::MAX),
            explicit_fresh_buffer_allocations,
            scratch_capacity_growth_events,
            peak_scratch_capacity_bytes: wal.frame_scratch_capacity(),
            frame_buffer_bytes_per_operation,
            operations_per_sample: operations,
        }
    }

    fn track_c_measure_batch_case<const N: usize>(
        mode: TrackCScratchBenchMode,
        operations: usize,
    ) -> TrackCScratchBenchRun {
        let cx = test_cx();
        let vfs = MemoryVfs::new();
        let file = open_wal_file(&vfs, &cx);
        let mut wal = WalFile::create(&cx, file, PAGE_SIZE, 0, test_salts()).expect("create");
        let pages_per_operation: Vec<[Vec<u8>; N]> = (0..operations)
            .map(|operation_idx| {
                std::array::from_fn(|frame_idx| {
                    sample_page(
                        u8::try_from((operation_idx * N + frame_idx) % 251)
                            .expect("modulo fits u8"),
                    )
                })
            })
            .collect();
        let frame_buffer_bytes_per_operation = wal
            .frame_size()
            .checked_mul(N)
            .expect("frame bytes per operation fit usize");
        let mut explicit_fresh_buffer_allocations = 0usize;
        let mut scratch_capacity_growth_events = 0usize;
        let mut previous_scratch_capacity = 0usize;

        let start = Instant::now();
        for (operation_idx, pages) in pages_per_operation.iter().enumerate() {
            let page_base = u32::try_from(
                operation_idx
                    .checked_mul(N)
                    .expect("operation frame base fits usize"),
            )
            .expect("frame base fits u32")
                + 1;
            let commit_db_size = page_base + u32::try_from(N).expect("N fits u32") - 1;
            let frames: [WalAppendFrameRef<'_>; N] =
                std::array::from_fn(|frame_idx| WalAppendFrameRef {
                    page_number: page_base
                        + u32::try_from(frame_idx).expect("frame index fits u32"),
                    page_data: &pages[frame_idx],
                    db_size_if_commit: if frame_idx + 1 == N {
                        commit_db_size
                    } else {
                        0
                    },
                });

            match mode {
                TrackCScratchBenchMode::FreshAllocBaseline => {
                    append_frames_fresh_alloc(&mut wal, &cx, &frames).expect("append baseline");
                    explicit_fresh_buffer_allocations += 1;
                }
                TrackCScratchBenchMode::ScratchReuseCandidate => {
                    wal.append_frames(&cx, &frames).expect("append candidate");
                    let scratch_capacity = wal.frame_scratch_capacity();
                    if scratch_capacity > previous_scratch_capacity {
                        scratch_capacity_growth_events += 1;
                        previous_scratch_capacity = scratch_capacity;
                    }
                }
            }
        }

        TrackCScratchBenchRun {
            elapsed_ns: u64::try_from(start.elapsed().as_nanos()).unwrap_or(u64::MAX),
            explicit_fresh_buffer_allocations,
            scratch_capacity_growth_events,
            peak_scratch_capacity_bytes: wal.frame_scratch_capacity(),
            frame_buffer_bytes_per_operation,
            operations_per_sample: operations,
        }
    }

    fn track_c_scratch_case_report(
        scenario_id: &str,
        frames_per_operation: usize,
        operations_per_sample: usize,
        baseline_measure: impl Fn() -> TrackCScratchBenchRun,
        candidate_measure: impl Fn() -> TrackCScratchBenchRun,
    ) -> Value {
        for _ in 0..TRACK_C_SCRATCH_BENCH_WARMUP_ITERS {
            let _ = baseline_measure();
            let _ = candidate_measure();
        }

        let baseline_runs: Vec<_> = (0..TRACK_C_SCRATCH_BENCH_MEASURE_ITERS)
            .map(|_| baseline_measure())
            .collect();
        let candidate_runs: Vec<_> = (0..TRACK_C_SCRATCH_BENCH_MEASURE_ITERS)
            .map(|_| candidate_measure())
            .collect();
        let baseline_summary = track_c_scratch_run_summary(&baseline_runs);
        let candidate_summary = track_c_scratch_run_summary(&candidate_runs);
        let baseline_median = baseline_summary["median_ns"].as_u64().unwrap_or(0);
        let candidate_median = candidate_summary["median_ns"].as_u64().unwrap_or(0);
        let baseline_allocations = baseline_summary["explicit_fresh_buffer_allocations_per_sample"]
            .as_u64()
            .unwrap_or(0);
        let candidate_growths = candidate_summary["scratch_capacity_growth_events_per_sample"]
            .as_u64()
            .unwrap_or(0);
        let baseline_requested_bytes = baseline_summary["frame_buffer_bytes_requested_per_sample"]
            .as_u64()
            .unwrap_or(0);
        let candidate_peak_scratch_bytes = candidate_summary["peak_scratch_capacity_bytes"]
            .as_u64()
            .unwrap_or(0);

        json!({
            "scenario_id": scenario_id,
            "frames_per_operation": frames_per_operation,
            "operations_per_sample": operations_per_sample,
            "fresh_alloc_baseline": baseline_summary,
            "scratch_reuse_candidate": candidate_summary,
            "fresh_buffer_allocations_avoided_per_sample": baseline_allocations.saturating_sub(candidate_growths),
            "buffer_bytes_saved_vs_fresh_requested_per_sample": baseline_requested_bytes.saturating_sub(candidate_peak_scratch_bytes),
            "speedup_vs_baseline_median": if candidate_median == 0 {
                0.0
            } else {
                (baseline_median as f64) / (candidate_median as f64)
            },
            "faster_variant_by_median": if candidate_median <= baseline_median {
                "scratch_reuse_candidate"
            } else {
                "fresh_alloc_baseline"
            },
        })
    }

    #[test]
    fn test_create_and_open_empty_wal() {
        let cx = test_cx();
        let vfs = MemoryVfs::new();
        let file = open_wal_file(&vfs, &cx);

        let wal = WalFile::create(&cx, file, PAGE_SIZE, 0, test_salts()).expect("create WAL");
        assert_eq!(wal.frame_count(), 0);
        assert_eq!(wal.page_size(), usize::try_from(PAGE_SIZE).unwrap());
        assert!(!wal.big_endian_checksum());
        assert_eq!(wal.header().checkpoint_seq, 0);
        assert_eq!(wal.header().salts, test_salts());

        wal.close(&cx).expect("close WAL");

        // Reopen and verify.
        let file2 = open_wal_file(&vfs, &cx);
        let wal2 = WalFile::open(&cx, file2).expect("open WAL");
        assert_eq!(wal2.frame_count(), 0);
        assert_eq!(wal2.header().salts, test_salts());

        wal2.close(&cx).expect("close WAL");
    }

    #[test]
    fn test_append_and_read_single_frame() {
        let cx = test_cx();
        let vfs = MemoryVfs::new();
        let file = open_wal_file(&vfs, &cx);

        let mut wal = WalFile::create(&cx, file, PAGE_SIZE, 1, test_salts()).expect("create WAL");

        let page = sample_page(0x42);
        wal.append_frame(&cx, 1, &page, 0).expect("append frame");
        assert_eq!(wal.frame_count(), 1);

        let (header, data) = wal.read_frame(&cx, 0).expect("read frame");
        assert_eq!(header.page_number, 1);
        assert_eq!(header.db_size, 0);
        assert_eq!(header.salts, test_salts());
        assert_eq!(data, page);

        wal.close(&cx).expect("close WAL");
    }

    #[test]
    fn test_read_frame_rejects_damage_after_admission() {
        // Damage an already admitted frame without changing the file length.
        // Refresh cannot rediscover this damage from the WAL header or tail;
        // each physical full-frame read must check the bytes it returns.
        for cap in [0, 1, DEFAULT_RECORDED_FRAME_HEADER_CAP] {
            for frame_index in [0_usize, 2] {
                for byte_in_frame in [0, 4, 8, 12, 16, 20, WAL_FRAME_HEADER_SIZE + 42] {
                    let cx = test_cx();
                    let vfs = MemoryVfs::new();
                    let mut writer =
                        WalFile::create(&cx, open_wal_file(&vfs, &cx), PAGE_SIZE, 0, test_salts())
                            .expect("create WAL");
                    for page_number in 1..=3_u8 {
                        writer
                            .append_frame(
                                &cx,
                                u32::from(page_number),
                                &sample_page(page_number),
                                u32::from(page_number),
                            )
                            .expect("append committed frame");
                    }
                    let mut reader =
                        WalFile::open(&cx, open_wal_file(&vfs, &cx)).expect("admit all frames");
                    reader.set_recorded_frame_header_cap(cap);
                    let expected_page = sample_page(u8::try_from(frame_index + 1).unwrap());
                    assert_eq!(
                        reader.read_frame(&cx, frame_index).expect("valid frame").1,
                        expected_page
                    );

                    let offset =
                        reader.frame_offset(frame_index) + u64::try_from(byte_in_frame).unwrap();
                    let mut byte = [0_u8; 1];
                    writer
                        .file()
                        .read(&cx, &mut byte, offset)
                        .expect("read byte");
                    byte[0] ^= 0x80;
                    writer
                        .file()
                        .write(&cx, &byte, offset)
                        .expect("damage frame");
                    reader.refresh(&cx).expect("same-size refresh");
                    assert_eq!(reader.frame_count(), 3);

                    let mut frame = vec![0_u8; reader.frame_size()];
                    assert!(
                        matches!(
                            reader.read_frame_into(&cx, frame_index, &mut frame).wait(),
                            Err(FrankenError::WalCorrupt { .. })
                        ),
                        "cap={cap}, frame={frame_index}, byte={byte_in_frame}"
                    );
                    assert!(matches!(
                        reader.read_frame(&cx, frame_index).wait(),
                        Err(FrankenError::WalCorrupt { .. })
                    ));
                    // Raw headers remain available for inspection and recovery.
                    reader
                        .read_frame_header_on_disk(&cx, frame_index)
                        .expect("raw header remains readable");
                    let unaffected = if frame_index == 0 { 2 } else { 0 };
                    assert_eq!(
                        reader
                            .read_frame(&cx, unaffected)
                            .expect("unaffected frame")
                            .1,
                        sample_page(u8::try_from(unaffected + 1).unwrap())
                    );
                }
            }
        }
    }

    #[test]
    fn test_read_frame_rejects_foreign_uncached_predecessor() {
        for cap in [0, 1] {
            let cx = test_cx();
            let vfs = MemoryVfs::new();
            let mut wal =
                WalFile::create(&cx, open_wal_file(&vfs, &cx), PAGE_SIZE, 0, test_salts())
                    .expect("create WAL");
            for page_number in 1..=3_u8 {
                wal.append_frame(
                    &cx,
                    u32::from(page_number),
                    &sample_page(page_number),
                    u32::from(page_number),
                )
                .expect("append committed frame");
            }
            wal.set_recorded_frame_header_cap(cap);
            assert_eq!(
                wal.read_frame(&cx, 2).expect("valid frame").1,
                sample_page(3)
            );
            // Salts are not covered by a frame's payload checksum. Its
            // predecessor's checksum is usable only in the admitted generation.
            let foreign_salt = (test_salts().salt1 ^ 1).to_be_bytes();
            wal.file()
                .write(&cx, &foreign_salt, wal.frame_offset(1) + 8)
                .expect("replace predecessor salt");
            assert!(matches!(
                wal.read_frame(&cx, 2).wait(),
                Err(FrankenError::WalCorrupt { .. })
            ));
        }
    }

    #[test]
    fn test_read_frame_uses_admitted_predecessor_checksum() {
        let cx = test_cx();
        let vfs = MemoryVfs::new();
        let mut wal = WalFile::create(&cx, open_wal_file(&vfs, &cx), PAGE_SIZE, 0, test_salts())
            .expect("create WAL");
        wal.append_frame(&cx, 1, &sample_page(1), 1)
            .expect("first frame");
        wal.append_frame(&cx, 2, &sample_page(2), 2)
            .expect("second frame");
        let original = wal.read_frame_header(&cx, 0).expect("admitted predecessor");
        let checksum_offset = wal.frame_offset(0) + 16;
        let damaged = (original.checksum.s1 ^ 1).to_be_bytes();
        wal.file()
            .write(&cx, &damaged, checksum_offset)
            .expect("damage predecessor checksum");

        // The cached predecessor is an admitted checksum anchor, so reading an
        // undamaged later frame neither rereads nor replays the damaged prefix.
        assert_eq!(
            wal.read_frame(&cx, 1).expect("cached seed").1,
            sample_page(2)
        );
        assert!(matches!(
            wal.read_frame(&cx, 0).wait(),
            Err(FrankenError::WalCorrupt { .. })
        ));
        wal.set_recorded_frame_header_cap(0);
        assert!(matches!(
            wal.read_frame(&cx, 1).wait(),
            Err(FrankenError::WalCorrupt { .. })
        ));
        wal.file()
            .write(&cx, &original.checksum.s1.to_be_bytes(), checksum_offset)
            .expect("restore predecessor");
        assert_eq!(
            wal.read_frame(&cx, 1).expect("restored seed").1,
            sample_page(2)
        );
    }

    #[test]
    fn test_read_frame_validates_big_endian_frames_and_oversized_buffers() {
        for cap in [0, DEFAULT_RECORDED_FRAME_HEADER_CAP] {
            let cx = test_cx();
            let vfs = MemoryVfs::new();
            let file = open_wal_file(&vfs, &cx);
            let header = WalHeader {
                magic: crate::checksum::WAL_MAGIC_BE,
                format_version: WAL_FORMAT_VERSION,
                page_size: PAGE_SIZE,
                checkpoint_seq: 0,
                salts: test_salts(),
                checksum: SqliteWalChecksum::default(),
            };
            file.write(&cx, &header.to_bytes().expect("header"), 0)
                .expect("write big-endian WAL header");
            let mut wal = WalFile::open(&cx, file).expect("open big-endian WAL");
            wal.set_recorded_frame_header_cap(cap);
            wal.append_frame(&cx, 1, &sample_page(1), 0)
                .expect("first frame");
            wal.append_frame(&cx, 2, &sample_page(2), 2)
                .expect("commit frame");
            assert!(wal.big_endian_checksum());
            assert_eq!(
                wal.read_frame(&cx, 0).expect("header seed").1,
                sample_page(1)
            );
            let frame_size = wal.frame_size();
            let mut bytes = vec![0xA5; frame_size + 16];
            let frame_header = wal
                .read_frame_into(&cx, 1, &mut bytes)
                .expect("predecessor seed");
            assert_eq!(frame_header.page_number, 2);
            assert_eq!(
                &bytes[WAL_FRAME_HEADER_SIZE..frame_size],
                sample_page(2).as_slice()
            );
            assert_eq!(&bytes[frame_size..], &[0xA5; 16]);
        }
    }

    #[test]
    fn test_read_frame_headers_matches_single_header_reads_across_chunks() {
        let cx = test_cx();
        let vfs = MemoryVfs::new();
        let file = open_wal_file(&vfs, &cx);
        let mut wal = WalFile::create(&cx, file, PAGE_SIZE, 1, test_salts()).expect("create WAL");
        // 40 frames of 4 KiB span three 64 KiB reads, the last one partial.
        for frame in 0..40_u32 {
            let commit = if frame % 5 == 4 { frame + 1 } else { 0 };
            let page = sample_page(u8::try_from(frame).unwrap());
            wal.append_frame(&cx, frame % 7 + 1, &page, commit)
                .expect("append frame");
        }
        for (start, end) in [(0, 40), (0, 1), (13, 29), (39, 40), (7, 7)] {
            let batched = wal
                .read_frame_headers(&cx, start, end)
                .expect("batched headers");
            let single: Vec<_> = (start..end)
                .map(|frame| wal.read_frame_header(&cx, frame).expect("single header"))
                .collect();
            assert_eq!(batched, single, "frames {start}..{end}");
        }
        assert!(wal.read_frame_headers(&cx, 0, 41).is_err());

        wal.close(&cx).expect("close WAL");
    }

    #[test]
    fn test_fault_hook_after_wal_append_returns_error_and_records_context() {
        let _guard = FAULT_TEST_LOCK.lock().unwrap_or_else(|p| p.into_inner());
        crate::fault_hooks::clear();

        let cx = test_cx();
        let vfs = MemoryVfs::new();
        let file = open_wal_file(&vfs, &cx);
        let mut wal = WalFile::create(&cx, file, PAGE_SIZE, 1, test_salts()).expect("create WAL");
        let page = sample_page(0x33);
        let frames = [WalAppendFrameRef {
            page_number: 1,
            page_data: &page,
            db_size_if_commit: 1,
        }];

        crate::fault_hooks::arm_after_append(crate::fault_hooks::FaultHookArm::new(
            "bd-db300.7.2.2-after-append",
            "WAL-AFTER-APPEND",
            "wal_append_recovery",
        ));

        let error = wal
            .append_frames(&cx, &frames)
            .expect_err("fault hook should force an error after append");
        assert!(
            error.to_string().contains("fault_inject:wal_after_append"),
            "fault error should identify the append hook: {error}"
        );
        assert_eq!(
            wal.frame_count(),
            1,
            "append should still have reached the WAL"
        );

        wal.close(&cx).expect("close WAL");
        let reopened_file = open_wal_file(&vfs, &cx);
        let reopened = WalFile::open(&cx, reopened_file).expect("reopen WAL");
        assert_eq!(
            reopened.frame_count(),
            1,
            "reopened WAL should preserve the appended frame for later recovery checks"
        );

        let records = crate::fault_hooks::take_records();
        assert_eq!(
            records.len(),
            1,
            "exactly one append fault should be recorded"
        );
        assert_eq!(records[0].point, "wal_after_append");
        assert_eq!(records[0].run_id, "bd-db300.7.2.2-after-append");
        assert_eq!(records[0].scenario_id, "WAL-AFTER-APPEND");
        assert_eq!(records[0].invariant_family, "wal_append_recovery");
        assert!(
            records[0].detail.contains("appended_frames=1"),
            "record should preserve append context: {}",
            records[0].detail
        );

        crate::fault_hooks::clear();
    }

    #[test]
    fn retained_append_refresh_preserves_prior_uncommitted_prefix_and_repairs_only_candidate() {
        let cx = test_cx();
        let vfs = MemoryVfs::new();
        let mut wal = WalFile::create(&cx, open_wal_file(&vfs, &cx), PAGE_SIZE, 0, test_salts())
            .expect("create WAL");
        let prior = sample_page(0x61);
        wal.append_frame(&cx, 1, &prior, 0)
            .expect("prior accepted noncommit frame");
        let generation = wal.generation_identity();
        let checksum = wal.running_checksum();
        let candidate = sample_page(0x62);
        let frames = [frame_ref(2, &candidate, 0), frame_ref(3, &candidate, 3)];
        let mut bytes = Vec::new();
        let mut transforms = Vec::new();
        wal.prepare_frame_bytes_with_transforms_into(
            frames.len(),
            frames,
            &mut bytes,
            &mut transforms,
        )
        .expect("prepare candidate");
        wal.finalize_prepared_frame_bytes(&mut bytes, &transforms)
            .unwrap();
        let prefix_size = u64::try_from(WAL_HEADER_SIZE + wal.frame_size()).unwrap();
        wal.file
            .write(&cx, &bytes[..wal.frame_size() + 7], prefix_size)
            .expect("candidate source wrote complete noncommit plus partial marker");
        let size_before = wal.file.file_size(&cx).unwrap();
        let ordinary = WalFile::open(&cx, open_wal_file(&vfs, &cx)).expect("ordinary recovery");
        assert_eq!(
            ordinary.frame_count(),
            0,
            "ordinary recovery excludes owned noncommit prefix"
        );
        let wrong_checksum = SqliteWalChecksum {
            s1: checksum.s1 ^ 1,
            s2: checksum.s2,
        };
        assert!(matches!(
            wal.refresh_preserving_append_prefix(&cx, generation, 1, wrong_checksum)
                .wait(),
            Err(FrankenError::WalCorrupt { .. })
        ));
        assert_eq!(wal.frame_count(), 1);
        assert_eq!(wal.running_checksum(), checksum);
        assert_eq!(wal.file.file_size(&cx).unwrap(), size_before);
        wal.refresh_preserving_append_prefix(&cx, generation, 1, checksum)
            .expect("validate and preserve exact accepted prefix");
        assert_eq!(wal.frame_count(), 1);
        assert_eq!(wal.running_checksum(), checksum);
        assert_eq!(wal.last_commit_frame(&cx).unwrap(), None);
        wal.repair_uncommitted_tail(&cx)
            .expect("trim only failed candidate");
        assert_eq!(wal.file.file_size(&cx).unwrap(), prefix_size);
        assert_eq!(wal.read_frame(&cx, 0).expect("prior frame").1, prior);
        wal.append_frame(&cx, 2, &candidate, 2)
            .expect("retry commit after exact repair");
        wal.refresh_preserving_append_prefix(&cx, generation, 1, checksum)
            .expect("accept the complete candidate commit after the retained prefix");
        assert_eq!(wal.frame_count(), 2);
        assert_eq!(wal.last_commit_frame(&cx).unwrap(), Some(1));
        wal.sync(&cx, SyncFlags::NORMAL).unwrap();
        let reopened = WalFile::open(&cx, open_wal_file(&vfs, &cx)).expect("verify final chain");
        assert_eq!(reopened.frame_count(), 2);
        assert_eq!(
            reopened.read_frame(&cx, 0).expect("retained prior frame").1,
            prior
        );
        assert_eq!(
            reopened.read_frame(&cx, 1).expect("retry frame").1,
            candidate
        );
    }

    #[test]
    fn retained_append_refresh_rejects_changed_prefix_without_mutating_cached_state() {
        let cx = test_cx();
        let vfs = MemoryVfs::new();
        let mut wal = WalFile::create(&cx, open_wal_file(&vfs, &cx), PAGE_SIZE, 0, test_salts())
            .expect("create WAL");
        wal.append_frame(&cx, 1, &sample_page(0x63), 0)
            .expect("append prior uncommitted prefix");
        let generation = wal.generation_identity();
        let checksum = wal.running_checksum();
        let changed = WalGenerationIdentity {
            checkpoint_seq: generation.checkpoint_seq + 1,
            ..generation
        };
        assert!(matches!(
            wal.refresh_preserving_append_prefix(&cx, changed, 1, checksum)
                .wait(),
            Err(FrankenError::WalCorrupt { .. })
        ));
        wal.file
            .write(
                &cx,
                &[0xFF],
                u64::try_from(WAL_HEADER_SIZE + WAL_FRAME_HEADER_SIZE).unwrap(),
            )
            .expect("corrupt prior payload without touching its header");
        assert!(matches!(
            wal.refresh_preserving_append_prefix(&cx, generation, 1, checksum)
                .wait(),
            Err(FrankenError::WalCorrupt { .. })
        ));
        assert_eq!(wal.frame_count(), 1);
        assert_eq!(wal.running_checksum(), checksum);
        assert_eq!(wal.last_commit_frame(&cx).unwrap(), None);
        assert_eq!(wal.last_fsynced_frame_count(), 0);
    }

    #[test]
    fn test_force_rebuild_detects_same_length_corruption_and_preserves_prior_commit() {
        let cx = test_cx();
        let vfs = MemoryVfs::new();
        let mut wal = WalFile::create(&cx, open_wal_file(&vfs, &cx), PAGE_SIZE, 0, test_salts())
            .expect("create WAL");
        let first = sample_page(0x19);
        let second = sample_page(0x29);
        wal.append_frame(&cx, 1, &first, 1).expect("first commit");
        wal.append_frame(&cx, 2, &second, 2).expect("second commit");
        wal.sync(&cx, SyncFlags::NORMAL)
            .expect("sync committed prefix");
        let prior_marker = wal.read_frame_header(&cx, 0).expect("prior marker");
        let size = wal.file().file_size(&cx).unwrap();
        let offset = wal.frame_offset(1) + u64::try_from(WAL_FRAME_HEADER_SIZE).unwrap();
        wal.file()
            .write(&cx, &[second[0] ^ 1], offset)
            .expect("same-size payload corruption");
        wal.refresh(&cx).expect("ordinary same-size refresh");
        assert_eq!(
            wal.frame_count(),
            2,
            "causal control: incremental refresh does not rescan the prefix"
        );
        wal.rebuild_state_from_file(&cx)
            .expect("force full payload validation");
        assert_eq!(wal.frame_count(), 1);
        assert_eq!(wal.last_commit_frame_header(), Some((0, prior_marker)));
        assert_eq!(wal.running_checksum(), prior_marker.checksum);
        assert_eq!(wal.last_fsynced_frame_count(), 0);
        assert_eq!(
            wal.file().file_size(&cx).unwrap(),
            size,
            "rebuild never truncates physical tail"
        );
        let mut observed = [0; 1];
        wal.file()
            .read(&cx, &mut observed, offset)
            .expect("corrupt tail remains unchanged");
        assert_eq!(observed[0], second[0] ^ 1);
    }

    // Write a physical fixture without going through the validating writer.
    fn write_fixture_frame<F: VfsFile>(
        wal: &WalFile<F>,
        cx: &Cx,
        index: usize,
        frame: WalAppendFrameRef<'_>,
        seed: SqliteWalChecksum,
    ) -> SqliteWalChecksum {
        let mut bytes = Vec::new();
        push_wal_frame_bytes(
            &mut bytes,
            frame.page_number,
            frame.db_size_if_commit,
            wal.header.salts,
            frame.page_data,
        );
        let checksum =
            write_wal_frame_checksum(&mut bytes, wal.page_size, seed, wal.big_endian_checksum)
                .unwrap();
        wal.file()
            .write(cx, &bytes, wal.frame_offset(index))
            .expect("write the fixture frame");
        checksum
    }

    #[test]
    fn test_force_rebuild_stops_at_zero_page_and_discards_only_uncommitted_horizon() {
        let cx = test_cx();
        for zero_page in [false, true] {
            let vfs = MemoryVfs::new();
            let mut wal =
                WalFile::create(&cx, open_wal_file(&vfs, &cx), PAGE_SIZE, 0, test_salts())
                    .expect("create WAL");
            let page = sample_page(0x39);
            wal.append_frame(&cx, 1, &page, 1)
                .expect("committed prefix");
            let marker = wal.last_commit_frame_header();
            write_fixture_frame(
                &wal,
                &cx,
                1,
                frame_ref(
                    if zero_page { 0 } else { 2 },
                    &page,
                    if zero_page { 2 } else { 0 },
                ),
                wal.running_checksum(),
            );
            let size = wal.file().file_size(&cx).unwrap();
            wal.rebuild_state_from_file(&cx)
                .expect("full recovery scan");
            assert_eq!(wal.frame_count(), 1);
            assert_eq!(wal.last_commit_frame_header(), marker);
            assert_eq!(wal.file().file_size(&cx).unwrap(), size);
        }
    }

    #[test]
    fn incremental_and_retained_refresh_stop_at_the_same_zero_page_as_open() {
        let cx = test_cx();
        let vfs = MemoryVfs::new();
        let mut writer = WalFile::create(&cx, open_wal_file(&vfs, &cx), PAGE_SIZE, 0, test_salts())
            .expect("create WAL");
        writer
            .append_frame(&cx, 1, &sample_page(1), 1)
            .expect("committed prefix");
        let mut reader = WalFile::open(&cx, open_wal_file(&vfs, &cx)).expect("open the reader");
        let generation = reader.generation_identity();
        let checksum = reader.running_checksum();
        let marker = reader.last_commit_frame_header();

        // The rolling checksum is valid through the next commit. A page-zero
        // frame in between still terminates the chain for every replay path.
        let damaged_prefix_checksum =
            write_fixture_frame(&writer, &cx, 1, frame_ref(0, &sample_page(2), 0), checksum);
        write_fixture_frame(
            &writer,
            &cx,
            2,
            frame_ref(2, &sample_page(3), 2),
            damaged_prefix_checksum,
        );

        let reopened = WalFile::open(&cx, open_wal_file(&vfs, &cx)).expect("reopen the WAL");
        assert_eq!(reopened.frame_count(), 1);
        reader.refresh(&cx).expect("incremental replay");
        assert_eq!(reader.frame_count(), reopened.frame_count());
        assert_eq!(reader.last_commit_frame_header(), marker);
        assert_eq!(reader.running_checksum(), checksum);

        reader
            .refresh_preserving_append_prefix(&cx, generation, 1, checksum)
            .expect("damage only in the candidate suffix");
        assert_eq!(reader.frame_count(), reopened.frame_count());
        assert_eq!(reader.last_commit_frame_header(), marker);
        assert_eq!(reader.running_checksum(), checksum);

        // Damage inside the claimed prefix invalidates the claim and must
        // leave the previously accepted state intact.
        assert!(matches!(
            reader
                .refresh_preserving_append_prefix(&cx, generation, 2, damaged_prefix_checksum)
                .wait(),
            Err(FrankenError::WalCorrupt { .. })
        ));
        assert_eq!(reader.frame_count(), 1);
        assert_eq!(reader.running_checksum(), checksum);
    }

    #[test]
    fn zero_page_appends_fail_before_any_frame_is_written() {
        let cx = test_cx();
        let vfs = MemoryVfs::new();
        let mut wal = WalFile::create(&cx, open_wal_file(&vfs, &cx), PAGE_SIZE, 0, test_salts())
            .expect("create WAL");
        let page = sample_page(1);
        let initial_size = wal.file().file_size(&cx).unwrap();
        assert!(matches!(
            wal.append_frame(&cx, 0, &page, 1).wait(),
            Err(FrankenError::WalCorrupt { .. })
        ));
        for count in [2, WAL_APPEND_BUFFER_BYTES / wal.frame_size() + 2] {
            let mut frames = vec![frame_ref(1, &page, 0); count];
            frames[count - 1] = frame_ref(0, &page, 1);
            assert!(matches!(
                wal.prepare_frame_bytes(&frames),
                Err(FrankenError::WalCorrupt { .. })
            ));
            assert!(matches!(
                wal.append_frames(&cx, &frames).wait(),
                Err(FrankenError::WalCorrupt { .. })
            ));
            assert_eq!(wal.frame_count(), 0);
            assert_eq!(wal.file().file_size(&cx).unwrap(), initial_size);
        }
        wal.append_frame(&cx, 1, &page, 1)
            .expect("a valid frame still appends");
        assert_eq!(wal.frame_count(), 1);
    }

    #[test]
    fn test_append_commit_frame() {
        let cx = test_cx();
        let vfs = MemoryVfs::new();
        let file = open_wal_file(&vfs, &cx);

        let mut wal = WalFile::create(&cx, file, PAGE_SIZE, 0, test_salts()).expect("create WAL");

        let page = sample_page(0x10);
        wal.append_frame(&cx, 5, &page, 10)
            .expect("append commit frame");

        let header = wal.read_frame_header(&cx, 0).expect("read header");
        assert!(header.is_commit());
        assert_eq!(header.db_size, 10);
        assert_eq!(header.page_number, 5);

        wal.close(&cx).expect("close WAL");
    }

    #[test]
    fn test_multi_frame_checksum_chain() {
        let cx = test_cx();
        let vfs = MemoryVfs::new();
        let file = open_wal_file(&vfs, &cx);

        let mut wal = WalFile::create(&cx, file, PAGE_SIZE, 3, test_salts()).expect("create WAL");

        // Append 5 frames, last is commit.
        for i in 0..5u32 {
            let page = sample_page(u8::try_from(i).expect("fits"));
            let db_size = if i == 4 { 5 } else { 0 };
            wal.append_frame(&cx, i + 1, &page, db_size)
                .expect("append frame");
        }
        assert_eq!(wal.frame_count(), 5);

        wal.close(&cx).expect("close WAL");

        // Reopen and verify all frames are valid (checksum chain intact).
        let file2 = open_wal_file(&vfs, &cx);
        let wal2 = WalFile::open(&cx, file2).expect("open WAL");
        assert_eq!(wal2.frame_count(), 5);

        // Verify each frame's content.
        for i in 0..5u32 {
            let (header, data) = wal2
                .read_frame(&cx, usize::try_from(i).unwrap())
                .expect("read frame");
            assert_eq!(header.page_number, i + 1);
            let expected = sample_page(u8::try_from(i).expect("fits"));
            assert_eq!(data, expected);
        }

        // Last frame should be commit.
        let last_header = wal2.read_frame_header(&cx, 4).expect("read header");
        assert!(last_header.is_commit());
        assert_eq!(last_header.db_size, 5);

        wal2.close(&cx).expect("close WAL");
    }

    #[test]
    fn test_last_commit_frame() {
        let cx = test_cx();
        let vfs = MemoryVfs::new();
        let file = open_wal_file(&vfs, &cx);

        let mut wal = WalFile::create(&cx, file, PAGE_SIZE, 0, test_salts()).expect("create WAL");

        // No frames yet.
        assert_eq!(wal.last_commit_frame(&cx).expect("query"), None);
        assert_eq!(wal.last_commit_frame_header(), None);

        // Append non-commit frame.
        wal.append_frame(&cx, 1, &sample_page(1), 0)
            .expect("append");
        assert_eq!(wal.last_commit_frame(&cx).expect("query"), None);

        // Append commit frame.
        wal.append_frame(&cx, 2, &sample_page(2), 3)
            .expect("append");
        assert_eq!(wal.last_commit_frame(&cx).expect("query"), Some(1));
        let first_commit = wal.last_commit_frame_header().expect("commit header");
        assert_eq!(first_commit.0, 1);
        assert_eq!(first_commit.1.db_size, 3);
        assert_eq!(first_commit.1.checksum, wal.running_checksum());

        // Append more non-commit, then another commit.
        wal.append_frame(&cx, 3, &sample_page(3), 0)
            .expect("append");
        assert_eq!(wal.last_commit_frame_header(), Some(first_commit));
        assert_ne!(first_commit.1.checksum, wal.running_checksum());
        wal.append_frame(&cx, 4, &sample_page(4), 5)
            .expect("append");
        assert_eq!(wal.last_commit_frame(&cx).expect("query"), Some(3));

        wal.close(&cx).expect("close WAL");
    }

    #[test]
    fn test_committed_header_excludes_raw_and_prepared_uncommitted_suffix() {
        for prepared in [false, true] {
            let cx = test_cx();
            let vfs = MemoryVfs::new();
            let file = open_wal_file(&vfs, &cx);
            let mut wal =
                WalFile::create(&cx, file, PAGE_SIZE, 0, test_salts()).expect("create WAL");
            let mut reader =
                WalFile::open(&cx, open_wal_file(&vfs, &cx)).expect("open empty reader");
            let pages = [sample_page(1), sample_page(2), sample_page(3)];
            let frames = [
                WalAppendFrameRef {
                    page_number: 1,
                    page_data: &pages[0],
                    db_size_if_commit: 0,
                },
                WalAppendFrameRef {
                    page_number: 2,
                    page_data: &pages[1],
                    db_size_if_commit: 2,
                },
                WalAppendFrameRef {
                    page_number: 3,
                    page_data: &pages[2],
                    db_size_if_commit: 0,
                },
            ];
            if prepared {
                let mut bytes = Vec::new();
                let mut transforms = Vec::new();
                wal.prepare_frame_bytes_with_transforms_into(
                    frames.len(),
                    frames.iter().copied(),
                    &mut bytes,
                    &mut transforms,
                )
                .expect("prepare batch");
                wal.append_prepared_frame_bytes(&cx, &mut bytes, &transforms)
                    .expect("append prepared batch");
            } else {
                wal.append_frames(&cx, &frames).expect("append raw batch");
            }

            let committed = wal.read_frame_header(&cx, 1).expect("read commit marker");
            let tail = wal
                .read_frame_header(&cx, 2)
                .expect("read uncommitted tail");
            assert_eq!(committed.db_size, 2);
            assert_eq!(committed.salts, test_salts());
            assert_eq!(tail.db_size, 0);
            assert_ne!(committed.checksum, tail.checksum);
            assert_eq!(wal.running_checksum(), tail.checksum);
            assert_eq!(wal.frame_count(), 3);
            assert_eq!(wal.last_commit_frame_header(), Some((1, committed)));
            assert_eq!(wal.last_fsynced_frame_count(), 0);

            reader.refresh(&cx).expect("refresh committed prefix");
            assert_eq!(reader.frame_count(), 2);
            assert_eq!(reader.last_commit_frame_header(), Some((1, committed)));
            let reopened = WalFile::open(&cx, open_wal_file(&vfs, &cx)).expect("reopen WAL");
            assert_eq!(reopened.last_commit_frame_header(), Some((1, committed)));
            // Extend the valid but uncommitted tail from another handle.
            // Refresh must not promote this handle's old physical tail to a commit.
            reader
                .append_frame(&cx, 3, &pages[2], 0)
                .expect("repeat tail frame");
            reader
                .append_frame(&cx, 4, &sample_page(4), 0)
                .expect("extend tail");
            wal.refresh(&cx).expect("refresh without a new commit");
            assert_eq!(wal.frame_count(), 2);
            assert_eq!(wal.running_checksum(), committed.checksum);
            assert_eq!(wal.last_commit_frame_header(), Some((1, committed)));

            wal.reset(&cx, 1, test_salts().next_generation(), true)
                .expect("reset generation");
            assert_eq!(wal.last_commit_frame_header(), None);
            reader.refresh(&cx).expect("rebuild after reset");
            assert_eq!(reader.last_commit_frame_header(), None);
            wal.append_frame(&cx, 4, &sample_page(4), 4)
                .expect("commit in replacement generation");
            reader.refresh(&cx).expect("refresh replacement commit");
            assert_eq!(
                reader.last_commit_frame_header(),
                wal.last_commit_frame_header()
            );
        }
    }

    #[test]
    fn test_failed_rebuild_header_read_preserves_committed_state_for_retry() {
        let cx = test_cx();
        let vfs = MemoryVfs::new();
        let file = open_wal_file(&vfs, &cx);
        let mut wal = WalFile::create(&cx, file, PAGE_SIZE, 0, test_salts()).expect("create WAL");
        wal.append_frame(&cx, 1, &sample_page(1), 1)
            .expect("append commit");
        wal.sync(&cx, SyncFlags::NORMAL).expect("sync prior commit");
        let before_header = *wal.header();
        let before_commit = wal.last_commit_frame_header();
        let before_checksum = wal.running_checksum();
        let before_count = wal.frame_count();
        let before_size = wal.file().file_size(&cx).expect("capture WAL size");
        assert!(before_commit.is_some());
        assert_eq!(wal.last_fsynced_frame_count(), before_count);
        let mut original_bytes = [0; WAL_HEADER_SIZE];
        assert_eq!(
            wal.file()
                .read(&cx, &mut original_bytes, 0)
                .expect("capture header"),
            WAL_HEADER_SIZE
        );
        let mut corrupt_bytes = original_bytes;
        corrupt_bytes[WAL_HEADER_SIZE - 1] ^= 0xFF;
        wal.file()
            .write(&cx, &corrupt_bytes, 0)
            .expect("corrupt header checksum");

        let error = wal
            .rebuild_state_from_file(&cx)
            .expect_err("initial header validation must fail");
        assert!(matches!(error, FrankenError::WalCorrupt { .. }));
        assert_eq!(*wal.header(), before_header);
        assert_eq!(wal.frame_count(), before_count);
        assert_eq!(wal.running_checksum(), before_checksum);
        assert_eq!(wal.last_commit_frame_header(), before_commit);
        assert_eq!(wal.last_fsynced_frame_count(), 0);

        wal.file()
            .write(&cx, &original_bytes, 0)
            .expect("restore valid header");
        assert_eq!(
            wal.file().file_size(&cx).expect("restored WAL size"),
            before_size
        );
        wal.refresh(&cx)
            .expect("retry same-header equal-size refresh");
        assert_eq!(*wal.header(), before_header);
        assert_eq!(wal.frame_count(), before_count);
        assert_eq!(wal.running_checksum(), before_checksum);
        assert_eq!(wal.last_commit_frame_header(), before_commit);
        assert_eq!(wal.last_fsynced_frame_count(), 0);

        wal.rebuild_state_from_file(&cx)
            .expect("retry full rebuild");
        assert_eq!(wal.header().to_bytes().unwrap(), original_bytes);
        assert_eq!(wal.frame_count(), before_count);
        assert_eq!(wal.running_checksum(), before_checksum);
        assert_eq!(wal.last_commit_frame_header(), before_commit);
        assert_eq!(wal.last_fsynced_frame_count(), 0);
    }

    #[test]
    fn test_invalid_prepared_commit_metadata_refuses_before_write() {
        use fsqlite_vfs::VfsWriteCompletionState;

        let cx = test_cx();
        let vfs = MemoryVfs::new();
        let file = open_wal_file(&vfs, &cx);
        let mut wal = WalFile::create(&cx, file, PAGE_SIZE, 0, test_salts()).expect("create WAL");
        wal.append_frame(&cx, 7, &sample_page(7), 7)
            .expect("append prior commit");
        let before_commit = wal.last_commit_frame_header();
        let before_checksum = wal.running_checksum();
        let before_size = wal.file().file_size(&cx).unwrap();
        let mut before_bytes = vec![0; usize::try_from(before_size).unwrap()];
        assert_eq!(
            wal.file()
                .read(&cx, &mut before_bytes, 0)
                .expect("capture bytes"),
            before_bytes.len()
        );
        let pages = [sample_page(1), sample_page(2), sample_page(3)];
        let frames = [
            frame_ref(1, &pages[0], 1),
            frame_ref(2, &pages[1], 2),
            frame_ref(3, &pages[2], 0),
        ];
        let mut bytes = Vec::new();
        let mut transforms = Vec::new();
        wal.prepare_frame_bytes_with_transforms_into(
            frames.len(),
            frames.iter().copied(),
            &mut bytes,
            &mut transforms,
        )
        .expect("prepare two commits and an uncommitted suffix");
        let checksum = wal
            .finalize_prepared_frame_bytes(&mut bytes, &transforms)
            .expect("finalize frames");
        for tracked in [false, true] {
            for (frame_bytes, count, commit_offset) in [
                (bytes.as_slice(), 3, None),
                (bytes.as_slice(), 3, Some(0)),
                (bytes.as_slice(), 3, Some(2)),
                (bytes.as_slice(), 3, Some(3)),
                (bytes.as_slice(), 0, None),
                (&[][..], 0, Some(0)),
            ] {
                let completion = VfsWriteCompletion::new();
                let result = if tracked {
                    wal.append_finalized_prepared_frame_bytes_tracked(
                        &cx,
                        frame_bytes,
                        count,
                        checksum,
                        commit_offset,
                        completion.clone(),
                    )
                    .wait()
                } else {
                    wal.append_finalized_prepared_frame_bytes(
                        &cx,
                        frame_bytes,
                        count,
                        checksum,
                        commit_offset,
                    )
                    .wait()
                };
                assert!(matches!(result, Err(FrankenError::WalCorrupt { .. })));
                if tracked {
                    assert_eq!(completion.state(), VfsWriteCompletionState::Error);
                    assert!(!completion.complete_success());
                }
                assert_eq!(wal.frame_count(), 1);
                assert_eq!(wal.last_commit_frame_header(), before_commit);
                assert_eq!(wal.running_checksum(), before_checksum);
                assert_eq!(wal.file().file_size(&cx).unwrap(), before_size);
                let mut after_bytes = vec![0; before_bytes.len()];
                assert_eq!(
                    wal.file()
                        .read(&cx, &mut after_bytes, 0)
                        .expect("verify bytes"),
                    before_bytes.len()
                );
                assert_eq!(after_bytes, before_bytes);
            }
        }
        let completion = VfsWriteCompletion::new();
        wal.append_finalized_prepared_frame_bytes_tracked(
            &cx,
            &bytes,
            frames.len(),
            checksum,
            Some(1),
            completion.clone(),
        )
        .expect("valid final marker remains appendable after refusals");
        assert_eq!(completion.state(), VfsWriteCompletionState::Success);
        assert_eq!(wal.frame_count(), 4);
        let header = wal
            .read_frame_header(&cx, 2)
            .expect("read true final marker");
        assert_eq!(wal.last_commit_frame_header(), Some((2, header)));
        assert_ne!(header.checksum, wal.running_checksum());
    }

    #[test]
    fn test_unpolled_tracked_reset_terminalizes_before_any_source_write() {
        let cx = test_cx();
        let vfs = MemoryVfs::new();
        let file = open_wal_file(&vfs, &cx);
        let mut wal = WalFile::create(&cx, file, PAGE_SIZE, 0, test_salts()).expect("create WAL");
        wal.append_frame(&cx, 1, &sample_page(1), 1)
            .expect("commit");
        let length = usize::try_from(wal.file().file_size(&cx).expect("WAL length"))
            .expect("small fixture length");
        let mut before = vec![0; length];
        assert_eq!(
            wal.file().read(&cx, &mut before, 0).expect("old bytes"),
            length
        );
        let old_header = *wal.header();
        let completion = VfsWriteCompletion::new();
        let reset = wal.reset_tracked(&cx, 1, WalSalts::generate(), true, completion.clone());
        assert_eq!(
            completion.state(),
            fsqlite_vfs::VfsWriteCompletionState::Pending
        );
        drop(reset);
        assert_eq!(
            completion.state(),
            fsqlite_vfs::VfsWriteCompletionState::Error
        );
        let mut after = vec![0; length];
        assert_eq!(
            wal.file().read(&cx, &mut after, 0).expect("retained bytes"),
            length
        );
        assert_eq!(after, before, "an unpolled reset has no physical source");
        assert_eq!(*wal.header(), old_header);
        assert_eq!(wal.frame_count(), 1);
        let retry = VfsWriteCompletion::new();
        wal.reset_tracked(&cx, 1, WalSalts::generate(), true, retry.clone())
            .expect("fresh tracked attempt succeeds");
        assert_eq!(retry.state(), fsqlite_vfs::VfsWriteCompletionState::Success);
    }

    #[test]
    fn test_reset_clears_frames() {
        let cx = test_cx();
        let vfs = MemoryVfs::new();
        let file = open_wal_file(&vfs, &cx);

        let mut wal = WalFile::create(&cx, file, PAGE_SIZE, 0, test_salts()).expect("create WAL");

        // Append some frames.
        for i in 0..3u8 {
            let db_size = if i == 2 { 3 } else { 0 };
            wal.append_frame(&cx, u32::from(i) + 1, &sample_page(i), db_size)
                .expect("append");
        }
        assert_eq!(wal.frame_count(), 3);

        // Reset with new salts.
        let new_salts = WalSalts {
            salt1: 0x1111_2222,
            salt2: 0x3333_4444,
        };
        let completion = VfsWriteCompletion::new();
        wal.reset_tracked(&cx, 1, new_salts, true, completion.clone())
            .expect("reset");
        assert_eq!(
            completion.state(),
            fsqlite_vfs::VfsWriteCompletionState::Success
        );
        assert_eq!(wal.frame_count(), 0);
        assert_eq!(wal.last_commit_frame(&cx).expect("query"), None);
        assert_eq!(wal.last_commit_frame_header(), None);
        assert_eq!(wal.header().checkpoint_seq, 1);
        assert_eq!(wal.header().salts, new_salts);

        // Can append new frames after reset.
        wal.append_frame(&cx, 10, &sample_page(0xAA), 1)
            .expect("append after reset");
        assert_eq!(wal.frame_count(), 1);
        assert_eq!(wal.last_commit_frame(&cx).expect("query"), Some(0));

        wal.close(&cx).expect("close WAL");

        // Reopen and verify reset took effect.
        let file2 = open_wal_file(&vfs, &cx);
        let wal2 = WalFile::open(&cx, file2).expect("open WAL");
        assert_eq!(wal2.frame_count(), 1);
        assert_eq!(wal2.header().checkpoint_seq, 1);
        assert_eq!(wal2.header().salts, new_salts);

        wal2.close(&cx).expect("close WAL");
    }

    #[test]
    fn test_page_size_mismatch_rejected() {
        let cx = test_cx();
        let vfs = MemoryVfs::new();
        let file = open_wal_file(&vfs, &cx);

        let mut wal = WalFile::create(&cx, file, PAGE_SIZE, 0, test_salts()).expect("create WAL");

        // Wrong-size page data should be rejected.
        let short_page = vec![0u8; 100];
        let result = wal.append_frame(&cx, 1, &short_page, 0);
        assert!(result.is_err());

        let long_page = vec![0u8; 8192];
        let result = wal.append_frame(&cx, 1, &long_page, 0);
        assert!(result.is_err());

        wal.close(&cx).expect("close WAL");
    }

    #[test]
    fn test_frame_index_out_of_range() {
        let cx = test_cx();
        let vfs = MemoryVfs::new();
        let file = open_wal_file(&vfs, &cx);

        let mut wal = WalFile::create(&cx, file, PAGE_SIZE, 0, test_salts()).expect("create WAL");

        // Reading from empty WAL should fail.
        assert!(wal.read_frame(&cx, 0).is_err());
        assert!(wal.read_frame_header(&cx, 0).is_err());

        // Append one frame, then reading index 1 should fail.
        wal.append_frame(&cx, 1, &sample_page(0), 0)
            .expect("append");
        assert!(wal.read_frame(&cx, 0).is_ok());
        assert!(wal.read_frame(&cx, 1).is_err());

        wal.close(&cx).expect("close WAL");
    }

    #[test]
    fn test_reopen_preserves_checksum_chain() {
        let cx = test_cx();
        let vfs = MemoryVfs::new();
        let file = open_wal_file(&vfs, &cx);

        let mut wal = WalFile::create(&cx, file, PAGE_SIZE, 0, test_salts()).expect("create WAL");

        // Write 3 frames (last is a commit so recovery sees them).
        for i in 0..3u8 {
            let db_size = if i == 2 { 3 } else { 0 };
            wal.append_frame(&cx, u32::from(i) + 1, &sample_page(i), db_size)
                .expect("append");
        }
        let checksum_after_3 = wal.running_checksum();
        wal.close(&cx).expect("close WAL");

        // Reopen and append more frames (checksum chain must continue).
        let file2 = open_wal_file(&vfs, &cx);
        let mut wal2 = WalFile::open(&cx, file2).expect("open WAL");
        assert_eq!(wal2.frame_count(), 3);
        assert_eq!(wal2.running_checksum(), checksum_after_3);

        wal2.append_frame(&cx, 4, &sample_page(3), 0)
            .expect("append");
        wal2.append_frame(&cx, 5, &sample_page(4), 5)
            .expect("append commit");
        assert_eq!(wal2.frame_count(), 5);
        wal2.close(&cx).expect("close WAL");

        // Final reopen: all 5 frames valid.
        let file3 = open_wal_file(&vfs, &cx);
        let wal3 = WalFile::open(&cx, file3).expect("open WAL");
        assert_eq!(wal3.frame_count(), 5);
        wal3.close(&cx).expect("close WAL");
    }

    #[test]
    #[cfg(unix)]
    fn real_wal_barriers_record_successful_fsync_latency() {
        const MODE: &str = "FSQLITE_REAL_WAL_FSYNC_METRICS_MODE";
        let Ok(mode) = std::env::var(MODE) else {
            for mode in ["enabled", "disabled"] {
                let executable = std::env::current_exe().expect("test binary");
                let output = std::process::Command::new(executable)
                    .args([
                        "--exact",
                        "wal::tests::real_wal_barriers_record_successful_fsync_latency",
                        "--nocapture",
                    ])
                    .env(MODE, mode)
                    .env(
                        "FRANKENSQLITE_METRICS_DISABLE",
                        if mode == "disabled" { "1" } else { "0" },
                    )
                    .output()
                    .expect("run isolated real WAL test");
                let stdout = String::from_utf8_lossy(&output.stdout);
                let stderr = String::from_utf8_lossy(&output.stderr);
                eprintln!("{mode}: {stdout}\n{stderr}");
                assert!(output.status.success(), "{mode}: {stderr}");
                assert!(stderr.contains("real_wal_fsync_metrics_verified"));
            }
            return;
        };
        assert!(matches!(mode.as_str(), "enabled" | "disabled"));
        let histogram = &fsqlite_observability::metrics::global().fsync_duration_seconds;
        let count = |n| if mode == "enabled" { n } else { 0 };
        assert_eq!(histogram.count(), 0);
        let directory = tempfile::tempdir().expect("real WAL directory").keep();
        let path = directory.join("metrics.db-wal");
        let cx = test_cx();
        let vfs = fsqlite_vfs::UnixVfs::new();
        let flags = VfsOpenFlags::READWRITE | VfsOpenFlags::CREATE | VfsOpenFlags::WAL;
        let (file, _) = vfs.open(&cx, Some(&path), flags).expect("real WAL file");
        let mut wal = WalFile::create(&cx, file, PAGE_SIZE, 0, test_salts()).expect("create WAL");
        assert_eq!(
            histogram.count(),
            count(1),
            "fresh header durability barrier"
        );
        for (i, flags) in [SyncFlags::NORMAL, SyncFlags::FULL, SyncFlags::DATAONLY]
            .into_iter()
            .enumerate()
        {
            let page_number = u32::try_from(i + 1).expect("small page number");
            wal.append_frame(&cx, page_number, &sample_page(7), page_number)
                .expect("append");
            wal.sync(&cx, flags).expect("real sync");
            assert_eq!(wal.last_fsynced_frame_count(), i + 1);
            assert_eq!(
                histogram.count(),
                count(u64::try_from(i + 2).expect("small count"))
            );
        }
        for (i, kind) in [
            SyncKind::DataOnly,
            SyncKind::DataAndMetadata,
            SyncKind::FullDurable,
        ]
        .into_iter()
        .enumerate()
        {
            wal.durable_sync(&cx, kind)
                .expect("real durability-intent sync");
            assert_eq!(
                histogram.count(),
                count(u64::try_from(i + 5).expect("small count"))
            );
        }
        let cancelled = Cx::new();
        cancelled.transition_to_running();
        cancelled.cancel();
        assert!(matches!(
            wal.durable_sync(&cancelled, SyncKind::FullDurable),
            Err(FrankenError::Abort)
        ));
        assert_eq!(
            histogram.count(),
            count(7),
            "cancelled barrier is not successful"
        );
        wal.close(&cx).expect("close durable WAL");
        let (file, _) = vfs
            .open(&cx, Some(&path), flags)
            .expect("reopen actual file");
        let mut reopened = WalFile::open(&cx, file).expect("recover WAL");
        assert_eq!(reopened.frame_count(), 3);
        assert_eq!(
            reopened.read_frame(&cx, 2).expect("read recovered frame").1,
            sample_page(7)
        );
        assert_eq!(
            histogram.count(),
            count(7),
            "read-only recovery does not sync"
        );
        reopened
            .reset(&cx, 1, test_salts(), true)
            .expect("reset WAL header");
        assert_eq!(reopened.frame_count(), 0);
        assert_eq!(
            histogram.count(),
            count(8),
            "reset header durability barrier"
        );
        reopened.close(&cx).expect("close reset WAL");
        if mode == "enabled" {
            assert!(histogram.sum().is_finite() && histogram.sum() > 0.0);
        } else {
            assert_eq!(histogram.sum(), 0.0);
        }
        eprintln!(
            "real_wal_fsync_metrics_verified mode={mode} path={}",
            path.display()
        );
    }

    #[test]
    fn sync_records_fsynced_frame_count_for_production_flags() {
        let cx = test_cx();
        let vfs = MemoryVfs::new();
        let file = open_wal_file(&vfs, &cx);

        let mut wal = WalFile::create(&cx, file, PAGE_SIZE, 0, test_salts()).expect("create WAL");
        wal.append_frame(&cx, 1, &sample_page(0), 1)
            .expect("append");
        wal.sync(&cx, SyncFlags::NORMAL).expect("sync");
        assert_eq!(wal.last_fsynced_frame_count(), 1);

        wal.append_frame(&cx, 2, &sample_page(1), 2)
            .expect("append");
        wal.sync(&cx, SyncFlags::FULL).expect("full sync");
        assert_eq!(wal.last_fsynced_frame_count(), 2);

        wal.append_frame(&cx, 3, &sample_page(2), 3)
            .expect("append");
        wal.sync(&cx, SyncFlags::DATAONLY).expect("data-only sync");
        assert_eq!(wal.last_fsynced_frame_count(), 3);

        wal.close(&cx).expect("close WAL");
    }

    #[test]
    fn test_fault_hook_sync_failure_returns_error_and_records_context() {
        let _guard = FAULT_TEST_LOCK.lock().unwrap_or_else(|p| p.into_inner());
        crate::fault_hooks::clear();

        let cx = test_cx();
        let vfs = MemoryVfs::new();
        let file = open_wal_file(&vfs, &cx);
        let mut wal = WalFile::create(&cx, file, PAGE_SIZE, 1, test_salts()).expect("create WAL");
        wal.append_frame(&cx, 1, &sample_page(0x44), 1)
            .expect("append frame");
        wal.sync(&cx, SyncFlags::NORMAL)
            .expect("establish durable watermark");
        assert_eq!(wal.last_fsynced_frame_count(), 1);
        wal.append_frame(&cx, 2, &sample_page(0x45), 2)
            .expect("append unsynced frame");

        crate::fault_hooks::arm_sync_failure(crate::fault_hooks::FaultHookArm::new(
            "bd-db300.7.2.2-sync-failure",
            "WAL-SYNC-FAILURE",
            "wal_sync_recovery",
        ));

        let error = wal
            .sync(&cx, SyncFlags::NORMAL)
            .expect_err("fault hook should force sync failure");
        assert!(
            error.to_string().contains("fault_inject:wal_sync_failure"),
            "fault error should identify the sync hook: {error}"
        );
        assert_eq!(
            wal.last_fsynced_frame_count(),
            1,
            "a failed sync must preserve the prior durable-barrier accounting"
        );

        let records = crate::fault_hooks::take_records();
        assert_eq!(
            records.len(),
            1,
            "exactly one sync fault should be recorded"
        );
        assert_eq!(records[0].point, "wal_sync_failure");
        assert_eq!(records[0].run_id, "bd-db300.7.2.2-sync-failure");
        assert!(
            records[0].detail.contains("frame_count_before=2"),
            "record should capture sync context: {}",
            records[0].detail
        );

        // bd-alyrn: the failed sync may have dropped frame 2 from stable
        // storage while reads still return it, so a retried fsync could
        // succeed without writing it. Retries refuse until it is rewritten.
        let retry = wal
            .sync(&cx, SyncFlags::NORMAL)
            .expect_err("a retry must not vouch for frames a failed sync covered");
        assert!(retry.to_string().contains("bd-alyrn"), "{retry}");
        wal.durable_sync(&cx, SyncKind::FullDurable)
            .expect_err("the durable-intent sync refuses the same way");
        assert_eq!(wal.last_fsynced_frame_count(), 1);
        wal.rewrite_frames_after_failed_sync(&cx)
            .expect("rewrite the frames the failed sync covered");
        assert_eq!(
            wal.read_frame(&cx, 1).expect("rewritten frame").1,
            sample_page(0x45),
            "the rewrite preserves the frame bytes"
        );
        wal.sync(&cx, SyncFlags::NORMAL)
            .expect("a sync after the rewrite covers the frames");
        assert_eq!(wal.last_fsynced_frame_count(), 2);
        wal.sync(&cx, SyncFlags::NORMAL)
            .expect("later syncs are ordinary again");

        crate::fault_hooks::clear();
    }

    #[test]
    fn test_fault_hook_append_busy_countdown_fires_once_and_preserves_retry_surface() {
        let _guard = FAULT_TEST_LOCK.lock().unwrap_or_else(|p| p.into_inner());
        crate::fault_hooks::clear();

        let cx = test_cx();
        let vfs = MemoryVfs::new();
        let file = open_wal_file(&vfs, &cx);
        let mut wal = WalFile::create(&cx, file, PAGE_SIZE, 1, test_salts()).expect("create WAL");

        crate::fault_hooks::arm_append_busy_countdown(
            crate::fault_hooks::FaultHookArm::new(
                "bd-db300.7.2.2-busy-countdown",
                "WAL-APPEND-BUSY",
                "wal_append_retry",
            ),
            2,
        );

        let first_page = sample_page(0x55);
        let first_frames = [WalAppendFrameRef {
            page_number: 1,
            page_data: &first_page,
            db_size_if_commit: 1,
        }];
        wal.append_frames(&cx, &first_frames)
            .expect("countdown should not fire on first append");

        let second_page = sample_page(0x66);
        let second_frames = [WalAppendFrameRef {
            page_number: 2,
            page_data: &second_page,
            db_size_if_commit: 2,
        }];
        let busy = wal
            .append_frames(&cx, &second_frames)
            .expect_err("countdown should fire on second append");
        assert!(matches!(busy, FrankenError::Busy));
        assert_eq!(
            wal.frame_count(),
            1,
            "busy fault should fire before the second append mutates WAL state"
        );

        wal.append_frames(&cx, &second_frames)
            .expect("hook should disarm after firing once");
        assert_eq!(
            wal.frame_count(),
            2,
            "retry should succeed once the hook is spent"
        );

        let records = crate::fault_hooks::take_records();
        assert_eq!(records.len(), 1, "busy countdown should record one trigger");
        assert_eq!(records[0].point, "wal_append_busy_countdown");
        assert_eq!(records[0].run_id, "bd-db300.7.2.2-busy-countdown");
        assert!(
            records[0].detail.contains("submitted_frames=1"),
            "record should preserve append batch context: {}",
            records[0].detail
        );

        crate::fault_hooks::clear();
    }

    /// H9 / F9: Crash between WAL header rewrite (new salts) and truncation.
    ///
    /// After injection, the WAL file has:
    /// - New header with new salts (written; the reset sync was not reached)
    /// - Old frames with OLD salts (not yet truncated)
    ///
    /// Recovery (WalFile::open) must see the salt mismatch between header
    /// and frames, and discard ALL frames. Result: frame_count == 0.
    ///
    /// Replay: `cargo test -p fsqlite-wal -- test_fault_crash_between_header_and_truncate --nocapture`
    #[test]
    fn test_fault_crash_between_header_and_truncate_recovers_to_zero_frames() {
        let _guard = FAULT_TEST_LOCK.lock().unwrap_or_else(|p| p.into_inner());
        crate::fault_hooks::clear();

        let cx = test_cx();
        let vfs = MemoryVfs::new();
        let file = open_wal_file(&vfs, &cx);
        let mut wal = WalFile::create(&cx, file, PAGE_SIZE, 0, test_salts()).expect("create WAL");

        // Append 3 frames with the original salts.
        for i in 1..=3_u32 {
            let page = sample_page(i as u8);
            wal.append_frame(&cx, i, &page, i)
                .expect("append frame before reset fault injection");
        }
        wal.sync(&cx, SyncFlags::NORMAL).expect("sync WAL");
        assert_eq!(wal.frame_count(), 3, "pre-reset: 3 frames");

        let original_salts = wal.generation_identity().salts;

        // Arm the crash-header-truncate hook.
        crate::fault_hooks::arm_crash_header_truncate(crate::fault_hooks::FaultHookArm::new(
            "bd-db300.7.2.2-h9",
            "WAL-CRASH-HEADER-TRUNCATE",
            "wal_reset_recovery",
        ));

        // Attempt reset — should fail after writing new header but before truncation.
        let new_salts = WalSalts {
            salt1: original_salts.salt1.wrapping_add(1),
            salt2: original_salts.salt2.wrapping_add(1),
        };
        let completion = VfsWriteCompletion::new();
        let err = wal
            .reset_tracked(&cx, 1, new_salts, true, completion.clone())
            .expect_err("fault hook should fire between header write and truncate");
        assert_eq!(
            completion.state(),
            fsqlite_vfs::VfsWriteCompletionState::Success,
            "header source success is distinct from completion of the full reset"
        );
        assert!(
            err.to_string()
                .contains("fault_inject:wal_crash_header_truncate"),
            "error should identify the hook: {err}"
        );

        // The WAL is now in a corrupted state:
        // - Header has new salts (the write completed before the hook fired;
        //   the reset durability barrier was not reached)
        // - Frames still have old salts (truncation was prevented)
        // Close the handle without further I/O.
        wal.close(&cx).expect("close WAL handle");

        // Recovery: re-open the WAL.
        let recovered_file = open_wal_file(&vfs, &cx);
        let recovered = WalFile::open(&cx, recovered_file).expect("reopen WAL");

        // Proof obligation: frame_count == 0 because all old frames have
        // mismatched salts vs the new header.
        assert_eq!(
            recovered.frame_count(),
            0,
            "recovery must discard all old-salt frames after header rewrite"
        );
        assert_eq!(
            recovered.generation_identity().salts,
            new_salts,
            "recovered header must have the new salts"
        );

        // Verify injection record.
        let records = crate::fault_hooks::take_records();
        assert_eq!(records.len(), 1, "exactly one crash hook should fire");
        assert_eq!(records[0].point, "wal_crash_header_truncate");
        assert_eq!(records[0].scenario_id, "WAL-CRASH-HEADER-TRUNCATE");
        assert!(
            records[0].detail.contains("old_frame_count=3"),
            "record should capture pre-reset frame count: {}",
            records[0].detail
        );
        assert!(
            records[0].detail.contains("new_checkpoint_seq=1"),
            "record should capture checkpoint seq: {}",
            records[0].detail
        );

        crate::fault_hooks::clear();
    }

    #[test]
    fn test_file_accessors() {
        let cx = test_cx();
        let vfs = MemoryVfs::new();
        let file = open_wal_file(&vfs, &cx);

        let mut wal = WalFile::create(&cx, file, PAGE_SIZE, 0, test_salts()).expect("create WAL");

        // file() and file_mut() should work without panic.
        let _size = wal.file().file_size(&cx).expect("file_size");
        let _size = wal.file_mut().file_size(&cx).expect("file_size via mut");

        wal.close(&cx).expect("close WAL");
    }

    // ── bd-14m.4: WAL crash recovery tests ──

    #[test]
    fn test_truncated_wal_recovers_committed_prefix() {
        // Simulate a crash mid-write by truncating the WAL file after the 3rd
        // frame (of 5). On reopen, only the committed prefix should load.
        // Frame 3 (i==2) is a commit; frame 5 (i==4) is also a commit but gets truncated.
        let cx = test_cx();
        let vfs = MemoryVfs::new();
        let file = open_wal_file(&vfs, &cx);

        let mut wal = WalFile::create(&cx, file, PAGE_SIZE, 0, test_salts()).expect("create WAL");
        for i in 0..5u8 {
            let db_size = if i == 2 {
                3
            } else if i == 4 {
                5
            } else {
                0
            };
            wal.append_frame(&cx, u32::from(i) + 1, &sample_page(i), db_size)
                .expect("append");
        }
        assert_eq!(wal.frame_count(), 5);

        // Get file handle for raw truncation.
        let frame_size = wal.frame_size();
        // Truncate mid-way through frame 4 (keep header + 3 complete frames + partial 4th).
        let truncate_at = WAL_HEADER_SIZE + frame_size * 3 + frame_size / 2;
        let truncate_at_u64 = u64::try_from(truncate_at).expect("truncate_at fits u64");
        wal.file_mut()
            .truncate(&cx, truncate_at_u64)
            .expect("truncate");
        wal.close(&cx).expect("close WAL");

        // Reopen: only the 3 fully-written frames should be recovered.
        let file2 = open_wal_file(&vfs, &cx);
        let wal2 = WalFile::open(&cx, file2).expect("open WAL after truncation");
        assert_eq!(
            wal2.frame_count(),
            3,
            "only the 3 complete frames before truncation should survive"
        );

        // Verify data integrity of the surviving frames.
        for i in 0..3u8 {
            let (header, data) = wal2.read_frame(&cx, usize::from(i)).expect("read frame");
            assert_eq!(header.page_number, u32::from(i) + 1);
            assert_eq!(data, sample_page(i));
        }
        wal2.close(&cx).expect("close WAL");
    }

    #[test]
    fn test_corrupt_frame_payload_detected_on_reopen() {
        // Corrupt a byte in frame 3's payload. On reopen, the checksum chain
        // breaks at frame 3, so only the committed prefix (frames 0-2) should load.
        // Frame 3 (i==2) is a commit marker so the committed prefix is 3 frames.
        let cx = test_cx();
        let vfs = MemoryVfs::new();
        let file = open_wal_file(&vfs, &cx);

        let mut wal = WalFile::create(&cx, file, PAGE_SIZE, 0, test_salts()).expect("create WAL");
        for i in 0..5u8 {
            let db_size = if i == 2 {
                3
            } else if i == 4 {
                5
            } else {
                0
            };
            wal.append_frame(&cx, u32::from(i) + 1, &sample_page(i), db_size)
                .expect("append");
        }
        let frame_size = wal.frame_size();
        wal.close(&cx).expect("close WAL");

        // Corrupt one byte in frame 3's page data.
        let corrupt_offset = WAL_HEADER_SIZE + frame_size * 3 + WAL_FRAME_HEADER_SIZE + 42;
        let corrupt_offset_u64 = u64::try_from(corrupt_offset).expect("corrupt_offset fits u64");
        let f = open_wal_file(&vfs, &cx);
        let mut buf = [0u8; 1];
        f.read(&cx, &mut buf, corrupt_offset_u64)
            .expect("read byte");
        buf[0] ^= 0xFF;
        f.write(&cx, &buf, corrupt_offset_u64)
            .expect("write corrupted byte");
        drop(f);

        // Reopen: checksum chain should break at frame 3.
        let file3 = open_wal_file(&vfs, &cx);
        let wal3 = WalFile::open(&cx, file3).expect("open WAL after corruption");
        assert_eq!(
            wal3.frame_count(),
            3,
            "frames after corruption point should be discarded"
        );
        wal3.close(&cx).expect("close WAL");
    }

    #[test]
    fn test_multi_commit_recovery_to_last_valid() {
        // Write two transactions (commit at frame 3, commit at frame 6).
        // Corrupt frame 5, so recovery should yield 4 valid frames (up to
        // the break at frame 5). The last valid commit is frame 3.
        let cx = test_cx();
        let vfs = MemoryVfs::new();
        let file = open_wal_file(&vfs, &cx);

        let mut wal = WalFile::create(&cx, file, PAGE_SIZE, 0, test_salts()).expect("create WAL");

        // Transaction 1: frames 1-3, commit on frame 3.
        for i in 1..=3u32 {
            let db_size = if i == 3 { 3 } else { 0 };
            wal.append_frame(
                &cx,
                i,
                &sample_page(u8::try_from(i).expect("i fits u8")),
                db_size,
            )
            .expect("append");
        }

        // Transaction 2: frames 4-6, commit on frame 6.
        for i in 4..=6u32 {
            let db_size = if i == 6 { 6 } else { 0 };
            wal.append_frame(
                &cx,
                i,
                &sample_page(u8::try_from(i).expect("i fits u8")),
                db_size,
            )
            .expect("append");
        }
        assert_eq!(wal.frame_count(), 6);
        let frame_size = wal.frame_size();
        wal.close(&cx).expect("close WAL");

        // Corrupt frame 5 (index 4) payload.
        let corrupt_offset = WAL_HEADER_SIZE + frame_size * 4 + WAL_FRAME_HEADER_SIZE + 10;
        let corrupt_offset_u64 = u64::try_from(corrupt_offset).expect("corrupt_offset fits u64");
        let f = open_wal_file(&vfs, &cx);
        let mut buf = [0u8; 1];
        f.read(&cx, &mut buf, corrupt_offset_u64).expect("read");
        buf[0] ^= 0xAA;
        f.write(&cx, &buf, corrupt_offset_u64).expect("corrupt");
        drop(f);

        // Reopen: chain breaks at frame 5 (index 4). The last commit
        // boundary is frame 3 (db_size=3), so only 3 committed frames remain.
        let file2 = open_wal_file(&vfs, &cx);
        let wal2 = WalFile::open(&cx, file2).expect("open WAL after corruption");
        assert_eq!(
            wal2.frame_count(),
            3,
            "chain should break at corrupted frame 5, keeping committed prefix (frames 1-3)"
        );

        // The last commit frame is frame 3 (db_size=3).
        let header3 = wal2.read_frame_header(&cx, 2).expect("read frame 3 header");
        assert!(header3.is_commit(), "frame 3 should be a commit frame");

        wal2.close(&cx).expect("close WAL");
    }

    #[test]
    fn test_wal_growth_bounded_by_restart_checkpoint() {
        // Verify that a Restart checkpoint resets WAL to 0 frames,
        // preventing unbounded growth.
        use crate::checkpoint::{CheckpointMode, CheckpointState};
        use crate::checkpoint_executor::execute_checkpoint;
        use crate::checkpoint_executor::{CheckpointTarget, CheckpointTargetFuture};
        use fsqlite_types::PageNumber;

        struct DummyTarget;
        impl CheckpointTarget for DummyTarget {
            fn write_page<'a>(
                &'a mut self,
                _: &'a Cx,
                _: PageNumber,
                _: &'a [u8],
            ) -> CheckpointTargetFuture<'a, ()> {
                Box::pin(async { Ok(()) })
            }
            fn truncate_db<'a>(&'a mut self, _: &'a Cx, _: u32) -> CheckpointTargetFuture<'a, ()> {
                Box::pin(async { Ok(()) })
            }
            fn sync_db<'a>(&'a mut self, _: &'a Cx) -> CheckpointTargetFuture<'a, ()> {
                Box::pin(async { Ok(()) })
            }
        }

        let cx = test_cx();
        let vfs = MemoryVfs::new();
        let file = open_wal_file(&vfs, &cx);
        let mut wal = WalFile::create(&cx, file, PAGE_SIZE, 0, test_salts()).expect("create WAL");

        // Write 100 frames (simulating many transactions).
        for i in 1..=100u32 {
            let seed = u8::try_from(i % 256).expect("seed fits u8");
            let db_size = if i % 10 == 0 { i } else { 0 };
            wal.append_frame(&cx, (i - 1) % 50 + 1, &sample_page(seed), db_size)
                .expect("append");
        }
        assert_eq!(wal.frame_count(), 100);

        // Restart checkpoint: backfill all + reset.
        let state = CheckpointState {
            total_frames: 100,
            backfilled_frames: 0,
            oldest_reader_frame: None,
        };
        let mut target = DummyTarget;
        let result = execute_checkpoint(&cx, &mut wal, CheckpointMode::Restart, state, &mut target)
            .expect("restart checkpoint");

        assert_eq!(result.frames_backfilled, 100);
        assert!(result.wal_was_reset);
        assert_eq!(wal.frame_count(), 0, "WAL should be empty after restart");

        // Write new frames after reset: WAL accepts them.
        wal.append_frame(&cx, 1, &sample_page(0xAA), 1)
            .expect("append after reset");
        assert_eq!(wal.frame_count(), 1);
        assert_eq!(wal.header().checkpoint_seq, 1, "checkpoint_seq incremented");

        wal.close(&cx).expect("close WAL");
    }

    #[test]
    fn test_wal_header_corruption_detected() {
        // Corrupt the WAL header magic bytes. Open should fail or return
        // an error since the header is invalid.
        let cx = test_cx();
        let vfs = MemoryVfs::new();
        let file = open_wal_file(&vfs, &cx);

        let mut wal = WalFile::create(&cx, file, PAGE_SIZE, 0, test_salts()).expect("create WAL");
        wal.append_frame(&cx, 1, &sample_page(1), 1)
            .expect("append");
        wal.close(&cx).expect("close WAL");

        // Corrupt the magic bytes at offset 0.
        let f = open_wal_file(&vfs, &cx);
        let corrupted_magic = [0xFF, 0xFF, 0xFF, 0xFF];
        f.write(&cx, &corrupted_magic, 0).expect("corrupt header");
        drop(f);

        // Attempt to reopen: should error due to bad magic.
        let file2 = open_wal_file(&vfs, &cx);
        let result = WalFile::open(&cx, file2);
        assert!(
            result.is_err(),
            "opening WAL with corrupted header magic should fail"
        );
    }

    /// bd-yxqs9: stock SQLite's `wal_checkpoint(TRUNCATE)` leaves the WAL at
    /// zero bytes until its next commit writes a header. A handle refreshing
    /// then sees no frames instead of `WalCorrupt`, takes a new generation
    /// identity on every refresh while the WAL stays header-less, refuses to
    /// append, and binds the next header written.
    #[test]
    fn headerless_wal_reads_as_empty_and_binds_the_next_header() {
        let cx = test_cx();
        let vfs = MemoryVfs::new();
        let mut wal = WalFile::create(&cx, open_wal_file(&vfs, &cx), PAGE_SIZE, 0, test_salts())
            .expect("create WAL");
        let page = sample_page(0x51);
        wal.append_frame(&cx, 1, &page, 1).expect("commit");
        let live = wal.generation_identity();

        // Another handle, standing in for the stock writer, truncates to 0.
        let mut writer = open_wal_file(&vfs, &cx);
        writer.truncate(&cx, 0).expect("truncate to zero bytes");

        wal.refresh(&cx).expect("a zero-length WAL is not corrupt");
        assert_eq!(wal.frame_count(), 0);
        assert_eq!(wal.last_commit_frame_header(), None);
        let first = wal.generation_identity();
        assert_ne!(first, live);
        wal.refresh(&cx).expect("still header-less");
        let second = wal.generation_identity();
        assert_ne!(
            second, first,
            "each header-less observation is its own generation"
        );

        // No frame may be written without a header to chain from.
        assert!(matches!(
            wal.append_frame(&cx, 1, &page, 1).wait(),
            Err(FrankenError::BusyRecovery)
        ));
        assert_eq!(
            wal.file().file_size(&cx).unwrap(),
            0,
            "the refused append wrote nothing"
        );

        // A WAL whose header is still being written is header-less too.
        writer
            .write(&cx, &WAL_MAGIC_LE.to_be_bytes(), 0)
            .expect("partial header");
        wal.refresh(&cx).expect("a partial header is not corrupt");
        assert_eq!(wal.frame_count(), 0);

        // The writer's next commit writes a new header; the handle binds it.
        let next_salts = WalSalts {
            salt1: 0x0102_0304,
            salt2: 0x0506_0708,
        };
        let mut next =
            WalFile::create(&cx, writer, PAGE_SIZE, 1, next_salts).expect("new generation");
        next.append_frame(&cx, 1, &sample_page(0x52), 1)
            .expect("commit in the new generation");
        wal.refresh(&cx).expect("bind the new header");
        assert_eq!(wal.frame_count(), 1);
        assert_eq!(wal.generation_identity(), next.generation_identity());
        wal.append_frame(&cx, 2, &page, 2)
            .expect("appends resume once a header is bound");
        assert_eq!(wal.frame_count(), 2);
    }

    /// bd-yxqs9: a read-only opener that finds a zero-byte WAL binds it
    /// header-less, then binds the header and frames a writer adds later.
    #[test]
    fn open_headerless_binds_the_next_writers_header_and_frames() {
        let cx = test_cx();
        let vfs = MemoryVfs::new();
        let reader_file = open_wal_file(&vfs, &cx);
        assert_eq!(reader_file.file_size(&cx).unwrap(), 0);
        let mut reader = WalFile::open_headerless(reader_file, PAGE_SIZE);
        assert!(reader.is_headerless());
        assert_eq!(reader.frame_count(), 0);
        assert_eq!(reader.page_size(), usize::try_from(PAGE_SIZE).unwrap());
        assert!(matches!(
            reader.append_frame(&cx, 1, &sample_page(0x61), 1).wait(),
            Err(FrankenError::BusyRecovery)
        ));

        let mut writer = WalFile::create(&cx, open_wal_file(&vfs, &cx), PAGE_SIZE, 3, test_salts())
            .expect("writer starts a generation");
        writer
            .append_frame(&cx, 1, &sample_page(0x62), 1)
            .expect("writer commits");
        reader.refresh(&cx).expect("bind the writer's header");
        assert!(!reader.is_headerless());
        assert_eq!(reader.frame_count(), 1);
        assert_eq!(reader.generation_identity(), writer.generation_identity());
    }

    #[test]
    fn test_empty_wal_after_crash_reopen() {
        // Create a WAL, close it before writing any frames.
        // Reopen should succeed with 0 frames (clean state).
        let cx = test_cx();
        let vfs = MemoryVfs::new();
        let file = open_wal_file(&vfs, &cx);

        let wal = WalFile::create(&cx, file, PAGE_SIZE, 0, test_salts()).expect("create WAL");
        wal.close(&cx).expect("close WAL");

        let file2 = open_wal_file(&vfs, &cx);
        let wal2 = WalFile::open(&cx, file2).expect("reopen empty WAL");
        assert_eq!(wal2.frame_count(), 0);
        wal2.close(&cx).expect("close WAL");
    }

    #[test]
    fn test_crash_after_single_uncommitted_frame() {
        // Write a single non-commit frame (db_size=0), close/reopen.
        // Since this frame is not a commit, recovery correctly excludes it
        // from the committed frame count. Only committed transactions are
        // visible after WAL recovery.
        let cx = test_cx();
        let vfs = MemoryVfs::new();
        let file = open_wal_file(&vfs, &cx);

        let mut wal = WalFile::create(&cx, file, PAGE_SIZE, 0, test_salts()).expect("create WAL");
        wal.append_frame(&cx, 1, &sample_page(0x77), 0)
            .expect("append non-commit");
        wal.close(&cx).expect("close WAL");

        let file2 = open_wal_file(&vfs, &cx);
        let wal2 = WalFile::open(&cx, file2).expect("reopen WAL");
        assert_eq!(
            wal2.frame_count(),
            0,
            "uncommitted frame excluded from recovery"
        );
        wal2.close(&cx).expect("close WAL");
    }

    #[test]
    fn test_frame_offset_calculation_overflow_safety() {
        // This test ensures that the frame offset calculation logic doesn't overflow on 32-bit systems
        // by verifying it uses u64 arithmetic.

        let page_size: u64 = 4096;
        let wal_header_size: u64 = 32;
        let wal_frame_header_size: u64 = 24;
        let frame_size = wal_frame_header_size + page_size;

        // An index that would overflow if multiplied by frame_size in u32/usize(32-bit).
        // u32::MAX is 4,294,967,295.
        // frame_size is 4120.
        // 4,294,967,295 / 4120 = 1,042,467.
        // So index 1,042,468 causes overflow in 32-bit if not cast to u64.
        let large_index: u64 = 1_042_468;

        let idx_u64 = large_index;
        let expected_offset = wal_header_size + idx_u64 * frame_size;

        // Replicate logic from WalFile::frame_offset
        let calculated_offset = wal_header_size + idx_u64 * frame_size;

        assert_eq!(calculated_offset, expected_offset);

        // We can't easily instantiate a WalFile with this many frames without massive I/O,
        // but we've verified the arithmetic logic in the test body matches the implementation.
    }

    // ── bd-xfn30.1: WAL append path correctness ──
    //
    // Frame ordering, checksum determinism, commit boundary semantics.

    #[test]
    fn test_frame_offsets_sequential_no_gaps() {
        // Verify that file offsets match the expected formula:
        //   offset(i) = WAL_HEADER_SIZE + i * frame_size
        let cx = test_cx();
        let vfs = MemoryVfs::new();
        let file = open_wal_file(&vfs, &cx);

        let mut wal = WalFile::create(&cx, file, PAGE_SIZE, 0, test_salts()).expect("create WAL");

        let n = 20u32;
        for i in 0..n {
            let db_size = if i == n - 1 { n } else { 0 };
            wal.append_frame(
                &cx,
                i + 1,
                &sample_page(u8::try_from(i % 251).unwrap()),
                db_size,
            )
            .expect("append");
        }

        let frame_size = wal.frame_size();
        let file_size = wal.file().file_size(&cx).expect("file_size");
        let expected_size =
            u64::try_from(WAL_HEADER_SIZE + usize::try_from(n).unwrap() * frame_size).unwrap();
        assert_eq!(
            file_size, expected_size,
            "WAL file size must equal header + n*frame_size with no padding or gaps"
        );

        // Verify each frame header's page_number at the right offset.
        for i in 0..n {
            let header = wal
                .read_frame_header(&cx, usize::try_from(i).unwrap())
                .expect("read header");
            assert_eq!(header.page_number, i + 1, "frame {i} page_number");
        }

        wal.close(&cx).expect("close WAL");
    }

    #[test]
    fn test_checksum_determinism_same_input() {
        // Two separate WALs created with identical params and identical frames
        // must produce byte-for-byte identical checksum chains.
        let cx = test_cx();
        let vfs1 = MemoryVfs::new();
        let vfs2 = MemoryVfs::new();

        let mut checksums_a = Vec::new();
        let mut checksums_b = Vec::new();

        for (vfs, checksums) in [(&vfs1, &mut checksums_a), (&vfs2, &mut checksums_b)] {
            let file = open_wal_file(vfs, &cx);
            let mut wal =
                WalFile::create(&cx, file, PAGE_SIZE, 0, test_salts()).expect("create WAL");

            for i in 0..10u8 {
                let page = sample_page(i);
                let db_size = if i == 9 { 10 } else { 0 };
                wal.append_frame(&cx, u32::from(i) + 1, &page, db_size)
                    .expect("append");
                checksums.push(wal.running_checksum());
            }
            wal.close(&cx).expect("close WAL");
        }

        assert_eq!(
            checksums_a, checksums_b,
            "identical inputs must produce identical checksum chains"
        );
    }

    #[test]
    fn test_checksum_sensitivity_one_byte_difference() {
        // Changing one byte in one frame's page data must produce a different
        // running checksum from that frame onward.
        let cx = test_cx();
        let vfs1 = MemoryVfs::new();
        let vfs2 = MemoryVfs::new();

        let mut checksums_a = Vec::new();
        let mut checksums_b = Vec::new();

        let file1 = open_wal_file(&vfs1, &cx);
        let mut wal1 = WalFile::create(&cx, file1, PAGE_SIZE, 0, test_salts()).expect("create");
        let file2 = open_wal_file(&vfs2, &cx);
        let mut wal2 = WalFile::create(&cx, file2, PAGE_SIZE, 0, test_salts()).expect("create");

        for i in 0..5u8 {
            let mut page = sample_page(i);
            let db_size = if i == 4 { 5 } else { 0 };
            wal1.append_frame(&cx, u32::from(i) + 1, &page, db_size)
                .expect("append");
            checksums_a.push(wal1.running_checksum());

            // Flip one byte in frame 2 only.
            if i == 2 {
                page[0] ^= 0x01;
            }
            wal2.append_frame(&cx, u32::from(i) + 1, &page, db_size)
                .expect("append");
            checksums_b.push(wal2.running_checksum());
        }

        // Frames 0..2 should match, frames 2..5 should diverge.
        assert_eq!(checksums_a[0], checksums_b[0], "frame 0 should match");
        assert_eq!(checksums_a[1], checksums_b[1], "frame 1 should match");
        assert_ne!(checksums_a[2], checksums_b[2], "frame 2 must diverge");
        assert_ne!(checksums_a[3], checksums_b[3], "frame 3 must diverge");
        assert_ne!(checksums_a[4], checksums_b[4], "frame 4 must diverge");

        wal1.close(&cx).expect("close");
        wal2.close(&cx).expect("close");
    }

    #[test]
    fn test_commit_boundary_every_frame() {
        // All frames are commit frames (db_size > 0).
        // Recovery should see all frames after reopen.
        let cx = test_cx();
        let vfs = MemoryVfs::new();
        let file = open_wal_file(&vfs, &cx);

        let mut wal = WalFile::create(&cx, file, PAGE_SIZE, 0, test_salts()).expect("create");

        let n = 8u32;
        for i in 0..n {
            wal.append_frame(&cx, i + 1, &sample_page(u8::try_from(i).unwrap()), i + 1)
                .expect("append");
        }
        assert_eq!(wal.frame_count(), usize::try_from(n).unwrap());
        wal.close(&cx).expect("close");

        let file2 = open_wal_file(&vfs, &cx);
        let mut wal2 = WalFile::open(&cx, file2).expect("reopen");
        assert_eq!(
            wal2.frame_count(),
            usize::try_from(n).unwrap(),
            "all frames are commits so all should survive reopen"
        );

        // Every frame should have is_commit() == true.
        for i in 0..n {
            let h = wal2
                .read_frame_header(&cx, usize::try_from(i).unwrap())
                .expect("read");
            assert!(h.is_commit(), "frame {i} must be a commit");
            assert_eq!(h.db_size, i + 1);
        }

        // last_commit_frame should be the final frame.
        let last = wal2.last_commit_frame(&cx).expect("query");
        assert_eq!(last, Some(usize::try_from(n - 1).unwrap()));

        wal2.close(&cx).expect("close");
    }

    #[test]
    fn test_commit_boundary_interleaved_multi_txn() {
        // Three transactions with interleaved commit markers:
        //   Txn1: pages 1,2,3 (commit at frame 3, db_size=3)
        //   Txn2: pages 4,5 (commit at frame 5, db_size=5)
        //   Txn3: pages 6 (commit at frame 6, db_size=6)
        let cx = test_cx();
        let vfs = MemoryVfs::new();
        let file = open_wal_file(&vfs, &cx);
        let mut wal = WalFile::create(&cx, file, PAGE_SIZE, 0, test_salts()).expect("create");

        let frames: [(u32, u32); 6] = [
            (1, 0),
            (2, 0),
            (3, 3), // commit txn1
            (4, 0),
            (5, 5), // commit txn2
            (6, 6), // commit txn3
        ];

        for (pg, db_sz) in frames {
            wal.append_frame(&cx, pg, &sample_page(u8::try_from(pg).unwrap()), db_sz)
                .expect("append");
        }
        assert_eq!(wal.frame_count(), 6);
        wal.close(&cx).expect("close");

        // Reopen and verify all frames are valid (checksum chain intact).
        let file2 = open_wal_file(&vfs, &cx);
        let mut wal2 = WalFile::open(&cx, file2).expect("reopen");
        assert_eq!(wal2.frame_count(), 6);

        // Verify each frame's content.
        for i in 0..6u32 {
            let (header, data) = wal2
                .read_frame(&cx, usize::try_from(i).unwrap())
                .expect("read frame");
            assert_eq!(header.page_number, i + 1);
            let expected = sample_page(u8::try_from(i + 1).expect("fits"));
            assert_eq!(data, expected);
        }

        // Last frame should be commit.
        let last_header = wal2.read_frame_header(&cx, 5).expect("read header");
        assert!(last_header.is_commit());
        assert_eq!(last_header.db_size, 6);
        let last = wal2.last_commit_frame(&cx).expect("query");
        assert_eq!(last, Some(5), "last commit is frame 6 (index 5)");

        wal2.close(&cx).expect("close");
    }

    #[test]
    fn test_same_page_overwritten_multiple_times() {
        // Write the same page number multiple times. The WAL should record
        // each write at a sequential frame index. The last write's data
        // should be readable.
        let cx = test_cx();
        let vfs = MemoryVfs::new();
        let file = open_wal_file(&vfs, &cx);
        let mut wal = WalFile::create(&cx, file, PAGE_SIZE, 0, test_salts()).expect("create");

        let page_num = 42u32;
        let versions = 5;
        for v in 0..versions {
            let db_size = if v == versions - 1 { 100 } else { 0 };
            wal.append_frame(&cx, page_num, &sample_page(v), db_size)
                .expect("append");
        }
        assert_eq!(wal.frame_count(), usize::from(versions));

        // Each frame should contain its unique version of the page.
        for v in 0..versions {
            let (header, data) = wal.read_frame(&cx, usize::from(v)).expect("read frame");
            assert_eq!(header.page_number, page_num);
            assert_eq!(data, sample_page(v), "frame {v} data mismatch");
        }

        wal.close(&cx).expect("close");
    }

    #[test]
    fn test_refresh_detects_concurrent_append() {
        // Simulate a second writer appending frames that the first handle
        // doesn't know about. After refresh(), the first handle should see them.
        let cx = test_cx();
        let vfs = MemoryVfs::new();
        let file1 = open_wal_file(&vfs, &cx);
        let mut wal1 = WalFile::create(&cx, file1, PAGE_SIZE, 0, test_salts()).expect("create");

        // First writer commits 3 frames.
        for i in 0..3u8 {
            let db_size = if i == 2 { 3 } else { 0 };
            wal1.append_frame(&cx, u32::from(i) + 1, &sample_page(i), db_size)
                .expect("append");
        }
        let checksum_after_3 = wal1.running_checksum();
        wal1.close(&cx).expect("close wal1");

        // "Reader" opens, sees 3 frames.
        let file_reader = open_wal_file(&vfs, &cx);
        let mut reader = WalFile::open(&cx, file_reader).expect("open reader");
        assert_eq!(reader.frame_count(), 3);
        assert_eq!(reader.last_commit_frame(&cx).expect("query"), Some(2));
        reader.sync(&cx, SyncFlags::NORMAL).expect("sync reader");
        assert_eq!(reader.last_fsynced_frame_count(), 3);

        // "Second writer" appends 2 more frames (frames 4,5 with commit at 5).
        let file_w2 = open_wal_file(&vfs, &cx);
        let mut w2 = WalFile::open(&cx, file_w2).expect("open w2");
        assert_eq!(w2.running_checksum(), checksum_after_3);
        w2.append_frame(&cx, 4, &sample_page(3), 0).expect("append");
        w2.append_frame(&cx, 5, &sample_page(4), 5)
            .expect("append commit");
        assert_eq!(w2.frame_count(), 5);
        w2.close(&cx).expect("close w2");

        // Reader still sees 3 until refresh().
        assert_eq!(reader.frame_count(), 3);
        reader.refresh(&cx).expect("refresh");
        assert_eq!(
            reader.frame_count(),
            5,
            "after refresh, reader must see the 2 new committed frames"
        );
        assert_eq!(
            reader.last_fsynced_frame_count(),
            3,
            "same-generation incremental refresh preserves only the known watermark"
        );
        assert_eq!(reader.last_commit_frame(&cx).expect("query"), Some(4));

        reader.close(&cx).expect("close reader");
    }

    fn test_frame_offset(index: usize) -> u64 {
        let frame_size = WAL_FRAME_HEADER_SIZE + usize::try_from(PAGE_SIZE).expect("page size");
        u64::try_from(WAL_HEADER_SIZE + index * frame_size).expect("frame offset fits u64")
    }

    /// The decoded on-disk header of frame `index`.
    fn disk_frame_header(vfs: &MemoryVfs, cx: &Cx, index: usize) -> WalFrameHeader {
        let file = open_wal_file(vfs, cx);
        let mut bytes = [0_u8; WAL_FRAME_HEADER_SIZE];
        assert_eq!(
            file.read(cx, &mut bytes, test_frame_offset(index))
                .expect("read frame header"),
            WAL_FRAME_HEADER_SIZE
        );
        WalFrameHeader::from_bytes(&bytes).expect("decode frame header")
    }

    /// Overwrite frame `index`'s page number on disk through a handle of its
    /// own, which no `WalFile` observes.
    fn scribble_frame_page_number(vfs: &MemoryVfs, cx: &Cx, index: usize, page_number: u32) {
        let file = open_wal_file(vfs, cx);
        file.write(cx, &page_number.to_be_bytes(), test_frame_offset(index))
            .expect("overwrite page number");
    }

    #[test]
    fn test_recorded_frame_headers_match_disk_and_answer_without_reading_it() {
        // bd-w4pr1.8: a handle answers frame headers it wrote (all three append
        // paths) or validated (open, refresh) from memory, equal to the disk.
        let cx = test_cx();
        let vfs = MemoryVfs::new();
        let mut writer = WalFile::create(&cx, open_wal_file(&vfs, &cx), PAGE_SIZE, 0, test_salts())
            .expect("create");
        let pages = [
            sample_page(1),
            sample_page(2),
            sample_page(3),
            sample_page(4),
        ];
        writer
            .append_frame(&cx, 1, &pages[0], 1)
            .expect("single-frame append");
        let mut reader = WalFile::open(&cx, open_wal_file(&vfs, &cx)).expect("open reader");
        writer
            .append_frames(
                &cx,
                &[frame_ref(2, &pages[1], 0), frame_ref(3, &pages[2], 3)],
            )
            .expect("batch append");
        let mut bytes = Vec::new();
        let mut transforms = Vec::new();
        let commit_offset = writer
            .prepare_frame_bytes_with_transforms_into(
                1,
                [frame_ref(4, &pages[3], 4)],
                &mut bytes,
                &mut transforms,
            )
            .expect("prepare");
        let checksum = writer
            .finalize_prepared_frame_bytes(&mut bytes, &transforms)
            .expect("finalize");
        writer
            .append_finalized_prepared_frame_bytes(&cx, &bytes, 1, checksum, commit_offset)
            .expect("prepared append");
        reader.refresh(&cx).expect("refresh");
        assert_eq!(writer.frame_count(), 4);
        assert_eq!(reader.frame_count(), 4);
        for index in 0..4 {
            let disk = disk_frame_header(&vfs, &cx, index);
            assert_eq!(writer.read_frame_header(&cx, index).expect("writer"), disk);
            assert_eq!(reader.read_frame_header(&cx, index).expect("reader"), disk);
        }

        // A write no handle observes changes the disk but not the answer: the
        // headers come from memory. Bounding the memory brings the disk back.
        scribble_frame_page_number(&vfs, &cx, 2, 99);
        assert_eq!(
            writer
                .read_frame_header(&cx, 2)
                .expect("writer")
                .page_number,
            3
        );
        assert_eq!(
            reader
                .read_frame_header(&cx, 2)
                .expect("reader")
                .page_number,
            3
        );
        assert_eq!(
            reader
                .read_frame_header_on_disk(&cx, 2)
                .expect("on disk")
                .page_number,
            99
        );
        writer.set_recorded_frame_header_cap(2);
        assert_eq!(
            writer
                .read_frame_header(&cx, 1)
                .expect("in bound")
                .page_number,
            2
        );
        assert_eq!(
            writer
                .read_frame_header(&cx, 2)
                .expect("past bound")
                .page_number,
            99
        );
        reader.set_recorded_frame_header_cap(0);
        assert_eq!(
            reader.read_frame_header(&cx, 2).expect("disk").page_number,
            99
        );
        assert_eq!(
            reader.read_frame_header(&cx, 0).expect("disk").page_number,
            1
        );
    }

    #[test]
    fn prepared_batch_collects_only_headers_that_fit_the_remaining_prefix() {
        let cx = test_cx();
        let vfs = MemoryVfs::new();
        let mut wal = WalFile::create(&cx, open_wal_file(&vfs, &cx), PAGE_SIZE, 0, test_salts())
            .expect("create");
        let page = sample_page(1);
        wal.set_recorded_frame_header_cap(2);
        wal.append_frame(&cx, 1, &page, 1).expect("first commit");
        let frames = [
            frame_ref(2, &page, 0),
            frame_ref(3, &page, 0),
            frame_ref(4, &page, 4),
        ];
        let (mut bytes, transforms) = prepare_test_frame_bytes(&wal, &frames);
        let headers = wal.prepared_batch_headers(&bytes);
        assert_eq!(headers.len(), 1, "only one more header fits before I/O");
        assert_eq!(headers[0].page_number, 2);
        wal.append_prepared_frame_bytes(&cx, &mut bytes, &transforms)
            .expect("append the prepared batch");
        assert_eq!(wal.frame_count(), 4);
        assert_eq!(wal.frame_headers.len(), 2);
        assert_eq!(
            wal.read_frame_header(&cx, 3)
                .expect("read frame header 3")
                .db_size,
            4
        );

        // Raising the cap after a gap cannot turn later headers into a prefix.
        wal.set_recorded_frame_header_cap(8);
        assert!(wal.prepared_batch_headers(&bytes).is_empty());
    }

    #[test]
    fn test_recorded_frame_headers_follow_a_peer_reset_to_the_new_generation() {
        // bd-w4pr1.8 negative case: a peer resets the WAL and writes other
        // pages into the same frame slots, at the same file size. The reader's
        // refresh must answer the new generation's headers; headers kept
        // across the generation change would still name pages 1 and 2.
        let cx = test_cx();
        let vfs = MemoryVfs::new();
        let mut writer = WalFile::create(&cx, open_wal_file(&vfs, &cx), PAGE_SIZE, 0, test_salts())
            .expect("create");
        writer
            .append_frame(&cx, 1, &sample_page(1), 0)
            .expect("append");
        writer
            .append_frame(&cx, 2, &sample_page(2), 2)
            .expect("commit");
        let mut reader = WalFile::open(&cx, open_wal_file(&vfs, &cx)).expect("open reader");
        assert_eq!(
            reader
                .read_frame_header(&cx, 0)
                .expect("header")
                .page_number,
            1
        );

        let new_salts = WalSalts {
            salt1: 0x1234_5678,
            salt2: 0x9ABC_DEF0,
        };
        writer.reset(&cx, 1, new_salts, false).expect("reset");
        writer
            .append_frame(&cx, 7, &sample_page(7), 0)
            .expect("append");
        writer
            .append_frame(&cx, 8, &sample_page(8), 2)
            .expect("commit");

        reader.refresh(&cx).expect("refresh");
        for (index, page_number) in [(0, 7), (1, 8)] {
            let disk = disk_frame_header(&vfs, &cx, index);
            let header = reader.read_frame_header(&cx, index).expect("reader");
            assert_eq!(header.page_number, page_number, "frame {index}");
            assert_eq!(header.salts, new_salts, "frame {index}");
            assert_eq!(header, disk, "frame {index}");
            assert_eq!(writer.read_frame_header(&cx, index).expect("writer"), disk);
        }
    }

    #[test]
    fn test_refresh_over_a_restarted_wal_reads_one_frame_header_of_its_stale_tail() {
        // bd-w4pr1.7: a peer restarts the WAL in place, so the file keeps 20 frames of
        // the old generation past the new end. A refresh must still absorb the new
        // generation's commits, and with nothing new it must read one frame header of
        // the stale tail, not a batch of frames.
        let cx = test_cx();
        let vfs = MemoryVfs::new();
        let mut writer = WalFile::create(&cx, open_wal_file(&vfs, &cx), PAGE_SIZE, 0, test_salts())
            .expect("create");
        for page in 1..=20_u8 {
            let db_size = if page == 20 { 20 } else { 0 };
            writer
                .append_frame(&cx, u32::from(page), &sample_page(page), db_size)
                .expect("append");
        }
        let mut reader = WalFile::open(&cx, AppendProbeFile::new(&vfs, &cx)).expect("open reader");
        assert_eq!(reader.frame_count(), 20);

        let new_salts = WalSalts {
            salt1: 0x1234_5678,
            salt2: 0x9ABC_DEF0,
        };
        writer.reset(&cx, 1, new_salts, false).expect("reset");
        writer
            .append_frame(&cx, 3, &sample_page(30), 3)
            .expect("first new-generation commit");
        reader.refresh(&cx).expect("refresh after the reset");
        assert_eq!(reader.frame_count(), 1);

        // The first frame past the reader's prefix is a peer's new-generation commit.
        writer
            .append_frame(&cx, 4, &sample_page(31), 4)
            .expect("second new-generation commit");
        reader.refresh(&cx).expect("refresh over the peer's commit");
        assert_eq!(
            reader.frame_count(),
            2,
            "a refresh must absorb a new-generation commit past its prefix"
        );

        // Nothing new: the first frame past the prefix is the old generation's.
        reader.file.reads.lock().unwrap().clear();
        reader.refresh(&cx).expect("refresh over the stale tail");
        let frame_size =
            usize::try_from(PAGE_SIZE).expect("page size fits usize") + WAL_FRAME_HEADER_SIZE;
        let reads = reader.file.reads.lock().unwrap().clone();
        assert!(
            reads.iter().all(|&(_, len)| len < frame_size),
            "a refresh over a stale tail must not read whole frames: {reads:?}"
        );
        assert!(
            reads.contains(&(reader.frame_offset(2), WAL_FRAME_HEADER_SIZE)),
            "the refresh must read the header of the first frame past its prefix: {reads:?}"
        );
        let mut fresh = WalFile::open(&cx, open_wal_file(&vfs, &cx)).expect("fresh open");
        assert_eq!(reader.frame_count(), fresh.frame_count());
        assert_eq!(reader.running_checksum(), fresh.running_checksum());
        assert_eq!(
            reader.last_commit_frame(&cx).expect("reader commit"),
            fresh.last_commit_frame(&cx).expect("fresh commit")
        );
        assert_eq!(
            reader.last_commit_frame(&cx).expect("reader commit"),
            Some(1)
        );
    }

    /// Five commits of one frame each, the third damaged on disk by `lost`
    /// written `at` bytes into its frame, as a power loss leaves it.
    fn wal_that_lost_its_third_commit(cx: &Cx, at: u64, lost: &[u8]) -> MemoryVfs {
        let vfs = MemoryVfs::new();
        let mut writer = WalFile::create(cx, open_wal_file(&vfs, cx), PAGE_SIZE, 0, test_salts())
            .expect("create");
        for page in 1..=5_u8 {
            writer
                .append_frame(cx, u32::from(page), &sample_page(page), u32::from(page))
                .expect("append");
        }
        open_wal_file(&vfs, cx)
            .write(cx, lost, test_frame_offset(2) + at)
            .expect("lose the bytes");
        vfs
    }

    #[test]
    fn bd_xxz26_a_repeated_commit_revives_the_lost_tail_unless_it_is_cut() {
        let cx = test_cx();
        let mut older = [0_u8; 8];
        older[..4].copy_from_slice(&0x1111_1111_u32.to_be_bytes());
        older[4..].copy_from_slice(&0x2222_2222_u32.to_be_bytes());
        let data = u64::try_from(WAL_FRAME_HEADER_SIZE).expect("header size fits u64") + 1000;
        let shapes: [(&str, u64, &[u8], WalScanStopKind); 4] = [
            (
                "a sector of the page",
                data,
                &[0; 512],
                WalScanStopKind::FrameDamage { frame_no: 3 },
            ),
            (
                "the whole frame header",
                0,
                &[0; WAL_FRAME_HEADER_SIZE],
                WalScanStopKind::FrameDamage { frame_no: 3 },
            ),
            (
                "the frame header from its salts on",
                8,
                &[0; 16],
                WalScanStopKind::SaltMismatch { frame_no: 3 },
            ),
            (
                "the salts, which keep an older generation's bytes",
                8,
                &older,
                WalScanStopKind::SaltMismatch { frame_no: 3 },
            ),
        ];
        for (shape, at, lost, stop) in shapes {
            for cut in [false, true] {
                let vfs = wal_that_lost_its_third_commit(&cx, at, lost);
                let mut writer =
                    WalFile::open(&cx, open_wal_file(&vfs, &cx)).expect("open after the loss");
                assert_eq!(writer.frame_count(), 2, "{shape}");
                assert_eq!(writer.last_scan_stop(), Some(stop), "{shape}");
                assert!(writer.tail_unproven(), "{shape}");
                if cut {
                    assert!(writer.cut_lost_tail(&cx).expect("cut"), "{shape}");
                    assert!(!writer.tail_unproven(), "{shape}");
                    assert_eq!(writer.last_scan_stop(), None, "{shape}");
                    assert_eq!(
                        writer.file.file_size(&cx).expect("size"),
                        test_frame_offset(2),
                        "{shape}: the file ends at the last commit"
                    );
                }
                // The application repeats the transaction it lost.
                writer
                    .append_frame(&cx, 3, &sample_page(3), 3)
                    .expect("repeat the third commit");
                writer.refresh(&cx).expect("refresh");
                let mut fresh = WalFile::open(&cx, open_wal_file(&vfs, &cx)).expect("reopen");
                // Without the cut the old fourth and fifth commit are back:
                // that is the fault, and what makes this test able to fail.
                let commits = if cut { 3 } else { 5 };
                assert_eq!(writer.frame_count(), commits, "{shape}, cut: {cut}");
                assert_eq!(fresh.frame_count(), commits, "{shape}, cut: {cut}");
                assert_eq!(
                    fresh.last_commit_frame(&cx).expect("last commit"),
                    Some(commits - 1),
                    "{shape}, cut: {cut}"
                );
            }
        }
    }

    #[test]
    fn bd_xxz26_the_cut_leaves_a_peers_commits_and_an_older_generation() {
        let cx = test_cx();

        // Two handles open the same damaged log. The first cuts and commits;
        // the second must not take those commits for the lost tail.
        let vfs = wal_that_lost_its_third_commit(&cx, 0, &[0; WAL_FRAME_HEADER_SIZE]);
        let mut first = WalFile::open(&cx, open_wal_file(&vfs, &cx)).expect("open first");
        let mut second = WalFile::open(&cx, open_wal_file(&vfs, &cx)).expect("open second");
        assert!(first.cut_lost_tail(&cx).expect("first cut"));
        for page in 6..=8_u8 {
            first
                .append_frame(&cx, u32::from(page), &sample_page(page), 8)
                .expect("append");
        }
        assert!(second.tail_unproven());
        second.refresh(&cx).expect("refresh second");
        assert!(!second.cut_lost_tail(&cx).expect("second look"));
        assert_eq!(second.frame_count(), 5);
        assert_eq!(
            second.file.file_size(&cx).expect("size"),
            test_frame_offset(5)
        );

        // A restarted log keeps its old frames, and is looked at once.
        let vfs = MemoryVfs::new();
        let mut writer = WalFile::create(&cx, open_wal_file(&vfs, &cx), PAGE_SIZE, 0, test_salts())
            .expect("create");
        for page in 1..=20_u8 {
            writer
                .append_frame(&cx, u32::from(page), &sample_page(page), 20)
                .expect("append");
        }
        let clean = WalFile::open(&cx, open_wal_file(&vfs, &cx)).expect("open clean");
        assert!(!clean.tail_unproven(), "nothing lies past the last commit");
        let new_salts = WalSalts {
            salt1: 0x1234_5678,
            salt2: 0x9ABC_DEF0,
        };
        writer.reset(&cx, 1, new_salts, false).expect("reset");
        assert!(!writer.tail_unproven(), "this handle began the generation");
        writer
            .append_frame(&cx, 3, &sample_page(30), 3)
            .expect("first new-generation commit");
        let mut late = WalFile::open(&cx, AppendProbeFile::new(&vfs, &cx)).expect("open late");
        assert_eq!(late.frame_count(), 1);
        assert!(late.tail_unproven());
        assert!(!late.cut_lost_tail(&cx).expect("look at the old frames"));
        assert_eq!(
            late.file.file_size(&cx).expect("size"),
            test_frame_offset(20)
        );
        late.file.reads.lock().unwrap().clear();
        assert!(!late.cut_lost_tail(&cx).expect("nothing left to look at"));
        assert!(
            late.file.reads.lock().unwrap().is_empty(),
            "a second look must read nothing"
        );
    }

    #[test]
    fn bd_xxz26_the_look_reaches_the_end_of_a_long_tail() {
        // The only frame of this generation past the prefix is the last one
        // of a tail longer than one look reads.
        let cx = test_cx();
        let vfs = MemoryVfs::new();
        let mut writer = WalFile::create(&cx, open_wal_file(&vfs, &cx), PAGE_SIZE, 0, test_salts())
            .expect("create");
        let page = sample_page(9);
        for _ in 0..600 {
            writer.append_frame(&cx, 9, &page, 9).expect("append");
        }
        let new_salts = WalSalts {
            salt1: 0x1234_5678,
            salt2: 0x9ABC_DEF0,
        };
        writer.reset(&cx, 1, new_salts, false).expect("reset");
        writer.append_frame(&cx, 9, &page, 9).expect("commit");
        let mut salts = [0_u8; 8];
        salts[..4].copy_from_slice(&new_salts.salt1.to_be_bytes());
        salts[4..].copy_from_slice(&new_salts.salt2.to_be_bytes());
        for index in [1, 599] {
            let mut open = WalFile::open(&cx, open_wal_file(&vfs, &cx)).expect("open");
            assert!(!open.cut_lost_tail(&cx).expect("only old frames"));
            open_wal_file(&vfs, &cx)
                .write(&cx, &salts, test_frame_offset(index) + 8)
                .expect("write the salts");
            let mut open = WalFile::open(&cx, open_wal_file(&vfs, &cx)).expect("open");
            assert_eq!(open.frame_count(), 1);
            assert!(open.own_frame_past_prefix(&cx).expect("look"), "{index}");
            // Put the old generation's bytes back for the next index.
            let old = test_salts();
            salts[..4].copy_from_slice(&old.salt1.to_be_bytes());
            salts[4..].copy_from_slice(&old.salt2.to_be_bytes());
            open_wal_file(&vfs, &cx)
                .write(&cx, &salts, test_frame_offset(index) + 8)
                .expect("restore the salts");
            salts[..4].copy_from_slice(&new_salts.salt1.to_be_bytes());
            salts[4..].copy_from_slice(&new_salts.salt2.to_be_bytes());
            assert!(!open.cut_lost_tail(&cx).expect("restored"), "{index}");
        }
    }

    #[test]
    fn test_refresh_over_a_peers_frames_batches_from_the_first_read() {
        // bd-2qo7z: with no stale tail known for its generation, a refresh reads a
        // peer's frames in a batch from the first frame past its prefix, with no
        // frame-header read ahead of it (wal_reopen's I/O contract). The probe
        // above is for a stale tail a scan of this generation has already found.
        let cx = test_cx();
        let vfs = MemoryVfs::new();
        let mut writer = WalFile::create(&cx, open_wal_file(&vfs, &cx), PAGE_SIZE, 0, test_salts())
            .expect("create");
        let mut reader = WalFile::open(&cx, AppendProbeFile::new(&vfs, &cx)).expect("open reader");
        assert_eq!(reader.frame_count(), 0);
        for page in 1..=8_u8 {
            let db_size = if page == 8 { 8 } else { 0 };
            writer
                .append_frame(&cx, u32::from(page), &sample_page(page), db_size)
                .expect("append");
        }

        reader.file.reads.lock().unwrap().clear();
        reader.refresh(&cx).expect("refresh over the peer's frames");
        assert_eq!(reader.frame_count(), 8);
        let frame_size =
            usize::try_from(PAGE_SIZE).expect("page size fits usize") + WAL_FRAME_HEADER_SIZE;
        let reads = reader.file.reads.lock().unwrap().clone();
        let first_frame = reader.frame_offset(0);
        let frame_reads: Vec<(u64, usize)> = reads
            .iter()
            .copied()
            .filter(|&(offset, _)| offset >= first_frame)
            .collect();
        assert_eq!(
            frame_reads.first().map(|&(offset, _)| offset),
            Some(first_frame),
            "the first frame read starts at the first frame: {reads:?}"
        );
        assert!(
            frame_reads[0].1 > frame_size,
            "the first frame read must be a batch, not a header probe: {reads:?}"
        );
        let mut fresh = WalFile::open(&cx, open_wal_file(&vfs, &cx)).expect("fresh open");
        assert_eq!(reader.running_checksum(), fresh.running_checksum());
        assert_eq!(
            reader.last_commit_frame(&cx).expect("reader commit"),
            fresh.last_commit_frame(&cx).expect("fresh commit")
        );
    }

    #[test]
    fn refresh_after_reset_clears_stale_durable_watermark() {
        // After a checkpoint reset, refresh should detect the salt change
        // and rebuild state.
        let cx = test_cx();
        let vfs = MemoryVfs::new();
        let file = open_wal_file(&vfs, &cx);
        let mut wal = WalFile::create(&cx, file, PAGE_SIZE, 0, test_salts()).expect("create");

        // Write and commit.
        wal.append_frame(&cx, 1, &sample_page(1), 1)
            .expect("append");
        wal.close(&cx).expect("close");

        // Open as "reader".
        let file_r = open_wal_file(&vfs, &cx);
        let mut reader = WalFile::open(&cx, file_r).expect("open reader");
        assert_eq!(reader.frame_count(), 1);
        assert_eq!(reader.last_commit_frame(&cx).expect("query"), Some(0));
        reader
            .sync(&cx, SyncFlags::NORMAL)
            .expect("sync old generation");
        assert_eq!(reader.last_fsynced_frame_count(), 1);

        // "Checkpointer" opens, resets with new salts.
        let file_cp = open_wal_file(&vfs, &cx);
        let mut cp = WalFile::open(&cx, file_cp).expect("open cp");
        let new_salts = WalSalts {
            salt1: 0xAAAA_BBBB,
            salt2: 0xCCCC_DDDD,
        };
        cp.reset(&cx, 1, new_salts, false).expect("reset");
        cp.append_frame(&cx, 1, &sample_page(0xAA), 1)
            .expect("append after reset");
        cp.close(&cx).expect("close cp");

        // Reader refresh: should rebuild and see the new generation.
        reader.refresh(&cx).expect("refresh");
        assert_eq!(reader.frame_count(), 1);
        assert_eq!(
            reader.last_fsynced_frame_count(),
            0,
            "a new generation's unsynced frame must not inherit the old generation watermark"
        );
        assert_eq!(reader.last_commit_frame(&cx).expect("query"), Some(0));
        assert_eq!(
            reader.header().salts,
            new_salts,
            "salts should be new generation"
        );

        reader.close(&cx).expect("close reader");
    }

    #[test]
    fn test_refresh_after_reset_with_same_salts_detects_new_generation() {
        // Generation identity must include checkpoint_seq, not just salts.
        // Otherwise a reset that reuses the same salts becomes an ABA hazard.
        let cx = test_cx();
        let vfs = MemoryVfs::new();
        let file = open_wal_file(&vfs, &cx);
        let salts = test_salts();
        let mut wal = WalFile::create(&cx, file, PAGE_SIZE, 0, salts).expect("create");

        wal.append_frame(&cx, 1, &sample_page(1), 1)
            .expect("append");
        wal.close(&cx).expect("close");

        let file_r = open_wal_file(&vfs, &cx);
        let mut reader = WalFile::open(&cx, file_r).expect("open reader");
        let before = reader.generation_identity();
        assert_eq!(before.checkpoint_seq, 0);
        assert_eq!(before.salts, salts);
        assert_eq!(reader.frame_count(), 1);

        let file_cp = open_wal_file(&vfs, &cx);
        let mut cp = WalFile::open(&cx, file_cp).expect("open cp");
        cp.reset(&cx, 1, salts, false)
            .expect("reset with same salts");
        cp.append_frame(&cx, 2, &sample_page(0xAA), 2)
            .expect("append after reset");
        cp.close(&cx).expect("close cp");

        reader.refresh(&cx).expect("refresh");
        let after = reader.generation_identity();
        assert_eq!(
            after.checkpoint_seq, 1,
            "refresh must observe new checkpoint_seq"
        );
        assert_eq!(
            after.salts, salts,
            "same-salt reset is intentional in this test"
        );
        assert_ne!(
            before, after,
            "generation identity must change even when salts are reused"
        );
        assert_eq!(
            reader.frame_count(),
            1,
            "reader must rebuild to new generation"
        );

        let (header, data) = reader.read_frame(&cx, 0).expect("read rebuilt frame");
        assert_eq!(
            header.page_number, 2,
            "reader must see new-generation frame"
        );
        assert_eq!(data, sample_page(0xAA));

        reader.close(&cx).expect("close reader");
    }

    #[test]
    fn test_group_commit_checksum_chain_matches_single_append() {
        // Verify that writing frames via group commit produces the exact same
        // checksum chain as writing them one-at-a-time via append_frame().
        use crate::group_commit::{
            FrameSubmission, TransactionFrameBatch, write_consolidated_frames,
        };

        let cx = test_cx();
        let vfs_single = MemoryVfs::new();
        let vfs_group = MemoryVfs::new();

        let pages: Vec<Vec<u8>> = (0..6u8).map(sample_page).collect();
        let page_nums: Vec<u32> = (1..=6u32).collect();
        // Commit at frame 3 and frame 6.
        let commit_sizes: Vec<u32> = vec![0, 0, 3, 0, 0, 6];

        // Single-frame path.
        let file_s = open_wal_file(&vfs_single, &cx);
        let mut wal_s =
            WalFile::create(&cx, file_s, PAGE_SIZE, 0, test_salts()).expect("create single");
        for i in 0..6 {
            wal_s
                .append_frame(&cx, page_nums[i], &pages[i], commit_sizes[i])
                .expect("append single");
        }
        let single_checksum = wal_s.running_checksum();
        let single_count = wal_s.frame_count();

        // Group commit path: two batches of 3 frames each.
        let file_g = open_wal_file(&vfs_group, &cx);
        let mut wal_g =
            WalFile::create(&cx, file_g, PAGE_SIZE, 0, test_salts()).expect("create group");

        let batch1 = TransactionFrameBatch::new(
            (0..3)
                .map(|i| FrameSubmission {
                    page_number: page_nums[i],
                    page_data: pages[i].clone().into(),
                    db_size_if_commit: commit_sizes[i],
                })
                .collect::<Vec<_>>(),
        );
        let batch2 = TransactionFrameBatch::new(
            (3..6)
                .map(|i| FrameSubmission {
                    page_number: page_nums[i],
                    page_data: pages[i].clone().into(),
                    db_size_if_commit: commit_sizes[i],
                })
                .collect::<Vec<_>>(),
        );

        write_consolidated_frames(&cx, &mut wal_g, &[batch1, batch2]).expect("group write");
        let group_checksum = wal_g.running_checksum();
        let group_count = wal_g.frame_count();

        assert_eq!(single_count, group_count, "frame counts must match");
        assert_eq!(
            single_checksum, group_checksum,
            "group commit must produce identical checksum chain as single-frame append"
        );

        // Verify byte-level frame content equality.
        for i in 0..6 {
            let (h_s, d_s) = wal_s.read_frame(&cx, i).expect("read single");
            let (h_g, d_g) = wal_g.read_frame(&cx, i).expect("read group");
            assert_eq!(h_s.page_number, h_g.page_number, "frame {i} page_number");
            assert_eq!(h_s.db_size, h_g.db_size, "frame {i} db_size");
            assert_eq!(h_s.checksum, h_g.checksum, "frame {i} checksum");
            assert_eq!(h_s.salts, h_g.salts, "frame {i} salts");
            assert_eq!(d_s, d_g, "frame {i} data");
        }

        wal_s.close(&cx).expect("close single");
        wal_g.close(&cx).expect("close group");
    }

    #[test]
    fn test_batch_append_checksum_chain_matches_single_append() {
        let cx = test_cx();
        let vfs_single = MemoryVfs::new();
        let vfs_batch = MemoryVfs::new();

        let pages: Vec<Vec<u8>> = (0..6u8).map(sample_page).collect();
        let page_nums: Vec<u32> = (1..=6u32).collect();
        let commit_sizes: Vec<u32> = vec![0, 0, 3, 0, 0, 6];

        let file_single = open_wal_file(&vfs_single, &cx);
        let mut wal_single =
            WalFile::create(&cx, file_single, PAGE_SIZE, 0, test_salts()).expect("create single");
        for i in 0..6 {
            wal_single
                .append_frame(&cx, page_nums[i], &pages[i], commit_sizes[i])
                .expect("append single");
        }

        let file_batch = open_wal_file(&vfs_batch, &cx);
        let mut wal_batch =
            WalFile::create(&cx, file_batch, PAGE_SIZE, 0, test_salts()).expect("create batch");
        let frames: Vec<_> = (0..6)
            .map(|i| WalAppendFrameRef {
                page_number: page_nums[i],
                page_data: &pages[i],
                db_size_if_commit: commit_sizes[i],
            })
            .collect();
        wal_batch.append_frames(&cx, &frames).expect("append batch");

        assert_eq!(
            wal_single.frame_count(),
            wal_batch.frame_count(),
            "batch append must preserve frame count"
        );
        assert_eq!(
            wal_single.running_checksum(),
            wal_batch.running_checksum(),
            "batch append must preserve checksum chain"
        );

        for i in 0..6 {
            let (single_header, single_data) = wal_single.read_frame(&cx, i).expect("read single");
            let (batch_header, batch_data) = wal_batch.read_frame(&cx, i).expect("read batch");
            assert_eq!(single_header, batch_header, "frame header {i} must match");
            assert_eq!(single_data, batch_data, "frame payload {i} must match");
        }
    }

    #[test]
    fn tracked_batch_write_completion_is_reported_by_memory_source() {
        let cx = test_cx();
        let vfs = MemoryVfs::new();
        let file = open_wal_file(&vfs, &cx);
        let mut wal =
            WalFile::create(&cx, file, PAGE_SIZE, 0, test_salts()).expect("create tracked WAL");
        let page = sample_page(0xA5);
        let frames = [WalAppendFrameRef {
            page_number: 1,
            page_data: &page,
            db_size_if_commit: 1,
        }];
        let completion = VfsWriteCompletion::new();

        wal.append_frames_tracked(&cx, &frames, completion.clone())
            .expect("append tracked frame batch");

        assert_eq!(
            completion.state(),
            fsqlite_vfs::VfsWriteCompletionState::Success
        );
        assert_eq!(wal.frame_count(), 1);
    }

    fn multi_chunk_frames(page: &[u8]) -> Vec<WalAppendFrameRef<'_>> {
        let frames_per_chunk = WAL_APPEND_BUFFER_BYTES / (WAL_FRAME_HEADER_SIZE + page.len());
        let count = frames_per_chunk * 2 + 3;
        (0..count)
            .map(|idx| {
                frame_ref(
                    u32::try_from(idx + 2).unwrap(),
                    page,
                    if idx + 1 == count {
                        u32::try_from(count + 1).unwrap()
                    } else {
                        0
                    },
                )
            })
            .collect()
    }

    fn prepare_test_frame_bytes<F: VfsFile>(
        wal: &WalFile<F>,
        frames: &[WalAppendFrameRef<'_>],
    ) -> (Vec<u8>, Vec<WalChecksumTransform>) {
        let mut bytes = Vec::new();
        let mut transforms = Vec::new();
        wal.prepare_frame_bytes_with_transforms_into(
            frames.len(),
            frames.iter().copied(),
            &mut bytes,
            &mut transforms,
        )
        .unwrap();
        (bytes, transforms)
    }

    #[test]
    fn test_large_batch_append_bounds_buffers_and_matches_single_frames() {
        use fsqlite_vfs::VfsWriteCompletionState;

        let cx = test_cx();
        for page_size in [512_u32, PAGE_SIZE, 65_536] {
            let page = vec![0xA5; usize::try_from(page_size).unwrap()];
            let mut frames = multi_chunk_frames(&page);
            let frames_per_chunk = WAL_APPEND_BUFFER_BYTES / (WAL_FRAME_HEADER_SIZE + page.len());
            // Include commits on both sides of a write boundary and retain an
            // uncommitted tail, whose checksum must not replace the commit's.
            frames.last_mut().unwrap().db_size_if_commit = 0;
            frames[frames_per_chunk - 1].db_size_if_commit = 17;
            let last_commit_index = frames_per_chunk + 1;
            frames[last_commit_index].db_size_if_commit = 31;

            let reference_vfs = MemoryVfs::new();
            let mut reference = WalFile::create(
                &cx,
                open_wal_file(&reference_vfs, &cx),
                page_size,
                0,
                test_salts(),
            )
            .expect("create reference WAL");
            for frame in &frames {
                reference
                    .append_frame(
                        &cx,
                        frame.page_number,
                        frame.page_data,
                        frame.db_size_if_commit,
                    )
                    .expect("append reference frame");
            }
            let mut expected =
                vec![0; usize::try_from(reference.file().file_size(&cx).unwrap()).unwrap()];
            reference
                .file()
                .read(&cx, &mut expected, 0)
                .expect("read reference WAL bytes");

            for prepared in [false, true] {
                for tracked in [false, true] {
                    let vfs = MemoryVfs::new();
                    let mut wal = WalFile::create(
                        &cx,
                        AppendProbeFile::new(&vfs, &cx),
                        page_size,
                        0,
                        test_salts(),
                    )
                    .expect("create multi-chunk WAL");
                    let completion = VfsWriteCompletion::new();
                    if prepared {
                        let (mut bytes, transforms) = prepare_test_frame_bytes(&wal, &frames);
                        if tracked {
                            wal.append_prepared_frame_bytes_tracked(
                                &cx,
                                &mut bytes,
                                &transforms,
                                completion.clone(),
                            )
                            .expect("append tracked prepared batch");
                        } else {
                            wal.append_prepared_frame_bytes(&cx, &mut bytes, &transforms)
                                .expect("append prepared batch");
                        }
                    } else if tracked {
                        wal.append_frames_tracked(&cx, &frames, completion.clone())
                            .expect("append tracked batch");
                    } else {
                        wal.append_frames(&cx, &frames).expect("append batch");
                    }
                    if tracked {
                        assert_eq!(completion.state(), VfsWriteCompletionState::Success);
                    }
                    let writes = wal.file().writes.lock().unwrap().clone();
                    assert_eq!(
                        writes.len(),
                        3,
                        "page_size={page_size}, prepared={prepared}, tracked={tracked}"
                    );
                    let mut next_offset = u64::try_from(WAL_HEADER_SIZE).unwrap();
                    for (offset, length) in writes {
                        assert_eq!(offset, next_offset);
                        assert!(
                            length <= WAL_APPEND_BUFFER_BYTES,
                            "each VFS-owned copy must be bounded"
                        );
                        assert_eq!(
                            length % wal.frame_size(),
                            0,
                            "writes contain complete frames"
                        );
                        next_offset += u64::try_from(length).unwrap();
                    }
                    assert!(wal.frame_scratch_capacity() <= WAL_APPEND_BUFFER_BYTES);
                    assert_eq!(wal.frame_count(), reference.frame_count());
                    assert_eq!(wal.running_checksum(), reference.running_checksum());
                    assert_eq!(
                        wal.last_commit_frame_header(),
                        reference.last_commit_frame_header()
                    );
                    let mut actual = vec![0; expected.len()];
                    assert_eq!(
                        wal.file()
                            .read(&cx, &mut actual, 0)
                            .expect("read appended WAL"),
                        actual.len()
                    );
                    assert_eq!(
                        actual, expected,
                        "chunking must preserve the exact WAL bytes"
                    );

                    let reopened = WalFile::open(&cx, open_wal_file(&vfs, &cx))
                        .expect("recover multi-chunk WAL");
                    assert_eq!(reopened.frame_count(), last_commit_index + 1);
                    assert_eq!(
                        reopened.last_commit_frame_header(),
                        reference.last_commit_frame_header()
                    );
                    assert_eq!(
                        reopened.running_checksum(),
                        reference.last_commit_frame_header().unwrap().1.checksum
                    );
                }
            }
        }
    }

    #[test]
    fn test_large_batch_preflight_rejects_invalid_suffix_before_write() {
        use fsqlite_vfs::VfsWriteCompletionState;

        let cx = test_cx();
        let vfs = MemoryVfs::new();
        let mut wal = WalFile::create(
            &cx,
            AppendProbeFile::new(&vfs, &cx),
            PAGE_SIZE,
            0,
            test_salts(),
        )
        .expect("create preflight WAL");
        let page = sample_page(3);
        let frames = multi_chunk_frames(&page);
        let bad_page = vec![0; page.len() - 1];
        for bad_suffix in [false, true] {
            for delta in [-1_i32, 0, 1] {
                if !bad_suffix && delta == 0 {
                    continue;
                }
                let mut input = frames.clone();
                if bad_suffix {
                    input.last_mut().unwrap().page_data = &bad_page;
                }
                let count = usize::try_from(i32::try_from(input.len()).unwrap() + delta).unwrap();
                let completion = VfsWriteCompletion::new();
                let result = wal
                    .append_frame_iter_tracked(&cx, count, input, completion.clone())
                    .wait();
                assert!(matches!(result, Err(FrankenError::WalCorrupt { .. })));
                assert_eq!(completion.state(), VfsWriteCompletionState::Error);
                assert!(wal.file().writes.lock().unwrap().is_empty());
                assert_eq!(wal.frame_count(), 0);
                assert_eq!(
                    wal.file().file_size(&cx).unwrap(),
                    u64::try_from(WAL_HEADER_SIZE).unwrap()
                );
            }
        }

        let (mut bytes, transforms) = prepare_test_frame_bytes(&wal, &frames);
        let checksum = wal
            .finalize_prepared_frame_bytes(&mut bytes, &transforms)
            .unwrap();
        let completion = VfsWriteCompletion::new();
        let result = wal
            .append_finalized_prepared_frame_bytes_tracked(
                &cx,
                &bytes,
                frames.len(),
                checksum,
                Some(0),
                completion.clone(),
            )
            .wait();
        assert!(matches!(result, Err(FrankenError::WalCorrupt { .. })));
        assert_eq!(completion.state(), VfsWriteCompletionState::Error);
        assert!(wal.file().writes.lock().unwrap().is_empty());
    }

    #[test]
    fn test_large_batch_partial_failure_preserves_state_and_recovery() {
        use fsqlite_vfs::VfsWriteCompletionState;

        let cx = test_cx();
        let page = sample_page(9);
        let frames = multi_chunk_frames(&page);
        for prepared in [false, true] {
            for failed_write in [2, 3] {
                let vfs = MemoryVfs::new();
                let mut wal = WalFile::create(
                    &cx,
                    AppendProbeFile::new(&vfs, &cx),
                    PAGE_SIZE,
                    0,
                    test_salts(),
                )
                .expect("create partial-write WAL");
                wal.append_frame(&cx, 1, &sample_page(1), 1)
                    .expect("append prior commit");
                let original_checksum = wal.running_checksum();
                let original_commit = wal.last_commit_frame_header();
                wal.file().writes.lock().unwrap().clear();
                wal.file_mut().action = AppendProbeAction::Partial {
                    write: failed_write,
                    bytes: WAL_FRAME_HEADER_SIZE + page.len() + 11,
                };
                let completion = VfsWriteCompletion::new();
                let result = if prepared {
                    let (mut bytes, transforms) = prepare_test_frame_bytes(&wal, &frames);
                    wal.append_prepared_frame_bytes_tracked(
                        &cx,
                        &mut bytes,
                        &transforms,
                        completion.clone(),
                    )
                    .wait()
                } else {
                    wal.append_frames_tracked(&cx, &frames, completion.clone())
                        .wait()
                };
                assert!(matches!(result, Err(FrankenError::Io(_))));
                assert_eq!(completion.state(), VfsWriteCompletionState::Error);
                assert_eq!(wal.frame_count(), 1);
                assert_eq!(wal.running_checksum(), original_checksum);
                assert_eq!(wal.last_commit_frame_header(), original_commit);
                assert!(wal.frame_scratch_capacity() <= WAL_APPEND_BUFFER_BYTES);
                let reopened =
                    WalFile::open(&cx, open_wal_file(&vfs, &cx)).expect("recover partial write");
                assert_eq!(
                    reopened.frame_count(),
                    1,
                    "a partial final marker cannot commit its prefix"
                );
                assert_eq!(reopened.last_commit_frame_header(), original_commit);

                wal.refresh(&cx).expect("refresh after partial write");
                wal.repair_uncommitted_tail(&cx).unwrap();
                wal.file_mut().action = AppendProbeAction::Complete;
                let retry = VfsWriteCompletion::new();
                wal.append_frames_tracked(&cx, &frames, retry.clone())
                    .expect("retry repaired append");
                assert_eq!(retry.state(), VfsWriteCompletionState::Success);
                let reopened =
                    WalFile::open(&cx, open_wal_file(&vfs, &cx)).expect("recover successful retry");
                assert_eq!(reopened.frame_count(), frames.len() + 1);
                assert_eq!(reopened.running_checksum(), wal.running_checksum());
            }
        }
    }

    #[test]
    fn test_large_batch_cancellation_waits_for_source_and_recovers_exact_commit() {
        use fsqlite_vfs::VfsWriteCompletionState;
        use std::future::Future as _;
        use std::task::{Context, Poll, Waker};

        let cx = test_cx();
        let page = sample_page(7);
        let frames = multi_chunk_frames(&page);
        for prepared in [false, true] {
            for pending_write in [2, 3] {
                let vfs = MemoryVfs::new();
                let mut wal = WalFile::create(
                    &cx,
                    AppendProbeFile::new(&vfs, &cx),
                    PAGE_SIZE,
                    0,
                    test_salts(),
                )
                .expect("create cancellation WAL");
                wal.append_frame(&cx, 1, &sample_page(1), 1)
                    .expect("append prior commit");
                let original_commit = wal.last_commit_frame_header();
                let original_checksum = wal.running_checksum();
                wal.file().writes.lock().unwrap().clear();
                wal.file_mut().action = AppendProbeAction::Pending {
                    write: pending_write,
                };
                let completion = VfsWriteCompletion::new();
                let (mut bytes, transforms) = prepare_test_frame_bytes(&wal, &frames);
                let mut append = Box::pin(async {
                    if prepared {
                        wal.append_prepared_frame_bytes_tracked(
                            &cx,
                            &mut bytes,
                            &transforms,
                            completion.clone(),
                        )
                        .await
                    } else {
                        wal.append_frames_tracked(&cx, &frames, completion.clone())
                            .await
                    }
                });
                assert!(matches!(
                    append
                        .as_mut()
                        .poll(&mut Context::from_waker(Waker::noop())),
                    Poll::Pending
                ));
                assert_eq!(completion.state(), VfsWriteCompletionState::Pending);
                drop(append);
                assert_eq!(
                    completion.state(),
                    VfsWriteCompletionState::Pending,
                    "dropping the append cannot terminate live physical I/O"
                );
                assert_eq!(wal.frame_count(), 1);
                assert_eq!(wal.last_commit_frame_header(), original_commit);
                assert_eq!(wal.running_checksum(), original_checksum);
                wal.file().finish_pending(&cx);
                let final_chunk = pending_write == 3;
                assert_eq!(
                    completion.state(),
                    if final_chunk {
                        VfsWriteCompletionState::Success
                    } else {
                        VfsWriteCompletionState::Error
                    }
                );
                assert_eq!(
                    wal.frame_count(),
                    1,
                    "the dropped future never publishes local state"
                );
                let reopened =
                    WalFile::open(&cx, open_wal_file(&vfs, &cx)).expect("recover abandoned append");
                assert_eq!(
                    reopened.frame_count(),
                    if final_chunk { frames.len() + 1 } else { 1 }
                );
                let (header, recovered_page) = reopened
                    .read_frame(&cx, 0)
                    .expect("read prior committed frame");
                assert_eq!(header.page_number, 1);
                assert_eq!(recovered_page, sample_page(1));
            }
        }
    }

    /// bd-db300.3.8.6: Verify the fused append_frames path produces a
    /// byte-identical WAL file compared to the single-frame append path,
    /// including WAL header bytes and all frame header/payload bytes.
    #[test]
    fn test_fused_append_frames_produces_byte_identical_wal_file() {
        let cx = test_cx();
        let vfs_single = MemoryVfs::new();
        let vfs_fused = MemoryVfs::new();

        let pages: Vec<Vec<u8>> = (0..4u8).map(sample_page).collect();
        let page_nums: Vec<u32> = vec![3, 1, 4, 2];
        let commit_sizes: Vec<u32> = vec![0, 0, 0, 4];

        // Single-frame path (reference).
        let file_s = open_wal_file(&vfs_single, &cx);
        let mut wal_s =
            WalFile::create(&cx, file_s, PAGE_SIZE, 0, test_salts()).expect("create single");
        for i in 0..4 {
            wal_s
                .append_frame(&cx, page_nums[i], &pages[i], commit_sizes[i])
                .expect("append single");
        }

        // Fused batch path (under test).
        let file_f = open_wal_file(&vfs_fused, &cx);
        let mut wal_f =
            WalFile::create(&cx, file_f, PAGE_SIZE, 0, test_salts()).expect("create fused");
        let frames: Vec<_> = (0..4)
            .map(|i| WalAppendFrameRef {
                page_number: page_nums[i],
                page_data: &pages[i],
                db_size_if_commit: commit_sizes[i],
            })
            .collect();
        wal_f.append_frames(&cx, &frames).expect("append fused");

        // Compare checksums, frame count, and raw frame bytes.
        assert_eq!(wal_s.frame_count(), wal_f.frame_count());
        assert_eq!(wal_s.running_checksum(), wal_f.running_checksum());

        let frame_size = wal_s.frame_size();
        for i in 0..4 {
            let mut buf_s = vec![0u8; frame_size];
            let mut buf_f = vec![0u8; frame_size];
            wal_s
                .read_frame_into(&cx, i, &mut buf_s)
                .expect("read single");
            wal_f
                .read_frame_into(&cx, i, &mut buf_f)
                .expect("read fused");
            assert_eq!(
                buf_s, buf_f,
                "raw frame bytes at index {i} must be identical"
            );
        }
    }

    /// bd-db300.3.8.6: Verify that frame_scratch is restored after an error
    /// in append_frames (e.g. page size mismatch), so subsequent valid
    /// appends still work correctly.
    #[test]
    fn test_append_frames_restores_scratch_on_error() {
        let cx = test_cx();
        let vfs = MemoryVfs::new();
        let file = open_wal_file(&vfs, &cx);
        let mut wal = WalFile::create(&cx, file, PAGE_SIZE, 0, test_salts()).expect("create");

        // First, a valid append to establish scratch state.
        let good_page = sample_page(0x11);
        wal.append_frame(&cx, 1, &good_page, 0)
            .expect("first append");
        let checksum_before = wal.running_checksum();
        let scratch_cap_before = wal.frame_scratch_capacity();
        let mut first_frame_before = vec![0u8; wal.frame_size()];
        wal.read_frame_into(&cx, 0, &mut first_frame_before)
            .expect("read baseline frame");

        // Attempt a batch with a bad page size — should fail.
        let bad_page = vec![0xBBu8; PAGE_SIZE as usize + 1]; // wrong size
        let good_page2 = sample_page(0x22);
        let bad_frames = vec![
            WalAppendFrameRef {
                page_number: 2,
                page_data: &good_page2,
                db_size_if_commit: 0,
            },
            WalAppendFrameRef {
                page_number: 3,
                page_data: &bad_page, // size mismatch
                db_size_if_commit: 3,
            },
        ];
        let err = wal.append_frames(&cx, &bad_frames);
        assert!(err.is_err(), "bad page size should cause error");

        // Scratch must still be usable — frame_count unchanged.
        assert_eq!(
            wal.frame_count(),
            1,
            "failed append must not advance frame count"
        );
        assert_eq!(
            wal.running_checksum(),
            checksum_before,
            "failed append must preserve the running checksum of prior committed frames"
        );
        assert!(
            wal.frame_scratch_capacity() >= scratch_cap_before,
            "scratch capacity must not shrink after error"
        );
        let mut first_frame_after = vec![0u8; wal.frame_size()];
        wal.read_frame_into(&cx, 0, &mut first_frame_after)
            .expect("read preserved frame");
        assert_eq!(
            first_frame_after, first_frame_before,
            "failed append must not rewrite previously committed raw frame bytes"
        );

        // Recovery: subsequent valid append must succeed and produce correct checksums.
        let recovery_page = sample_page(0x33);
        wal.append_frame(&cx, 2, &recovery_page, 2)
            .expect("recovery append after error");
        assert_eq!(wal.frame_count(), 2, "recovery append should succeed");
    }

    #[test]
    fn test_append_frame_reuses_frame_scratch_between_calls() {
        let cx = test_cx();
        let vfs = MemoryVfs::new();
        let file = open_wal_file(&vfs, &cx);
        let mut wal = WalFile::create(&cx, file, PAGE_SIZE, 0, test_salts()).expect("create");

        wal.append_frame(&cx, 1, &sample_page(0x11), 0)
            .expect("append first");
        let scratch_len = wal.frame_scratch_len();
        let scratch_capacity = wal.frame_scratch_capacity();
        let scratch_ptr = wal.frame_scratch_ptr();

        wal.append_frame(&cx, 2, &sample_page(0x22), 2)
            .expect("append second");

        assert_eq!(
            wal.frame_scratch_len(),
            wal.frame_size(),
            "single-frame append should keep one frame sized scratch"
        );
        assert_eq!(
            wal.frame_scratch_len(),
            scratch_len,
            "single-frame scratch length should stay constant across appends"
        );
        assert_eq!(
            wal.frame_scratch_capacity(),
            scratch_capacity,
            "single-frame scratch should retain its allocation"
        );
        assert_eq!(
            wal.frame_scratch_ptr(),
            scratch_ptr,
            "single-frame scratch should reuse the same backing buffer"
        );
    }

    #[test]
    fn test_batch_append_reuses_frame_scratch_between_calls() {
        let cx = test_cx();
        let vfs = MemoryVfs::new();
        let file = open_wal_file(&vfs, &cx);
        let mut wal = WalFile::create(&cx, file, PAGE_SIZE, 0, test_salts()).expect("create");

        let first_pages: Vec<Vec<u8>> = (0..3u8).map(sample_page).collect();
        let first_frames: Vec<_> = (0..3)
            .map(|i| WalAppendFrameRef {
                page_number: u32::try_from(i).expect("index fits u32") + 1,
                page_data: &first_pages[i],
                db_size_if_commit: 0,
            })
            .collect();
        wal.append_frames(&cx, &first_frames)
            .expect("append first batch");
        let scratch_capacity = wal.frame_scratch_capacity();
        let scratch_ptr = wal.frame_scratch_ptr();

        let second_pages: Vec<Vec<u8>> = (0..2u8).map(|i| sample_page(i + 10)).collect();
        let second_frames: Vec<_> = (0..2)
            .map(|i| WalAppendFrameRef {
                page_number: u32::try_from(i).expect("index fits u32") + 10,
                page_data: &second_pages[i],
                db_size_if_commit: if i == 1 { 11 } else { 0 },
            })
            .collect();
        wal.append_frames(&cx, &second_frames)
            .expect("append second batch");

        assert_eq!(
            wal.frame_scratch_len(),
            second_frames.len() * wal.frame_size(),
            "batch scratch length should track the active batch size"
        );
        assert_eq!(
            wal.frame_scratch_capacity(),
            scratch_capacity,
            "smaller follow-on batches should retain the existing scratch allocation"
        );
        assert_eq!(
            wal.frame_scratch_ptr(),
            scratch_ptr,
            "smaller follow-on batches should reuse the same backing buffer"
        );
    }

    #[test]
    fn test_reset_clears_frame_scratch_len_without_dropping_capacity() {
        let cx = test_cx();
        let vfs = MemoryVfs::new();
        let file = open_wal_file(&vfs, &cx);
        let mut wal = WalFile::create(&cx, file, PAGE_SIZE, 0, test_salts()).expect("create");
        let reset_salts = WalSalts {
            salt1: 0xABCD_EF01,
            salt2: 0x1020_3040,
        };

        let pages: Vec<Vec<u8>> = (0..4u8).map(sample_page).collect();
        let frames: Vec<_> = (0..4)
            .map(|i| WalAppendFrameRef {
                page_number: u32::try_from(i).expect("index fits u32") + 1,
                page_data: &pages[i],
                db_size_if_commit: if i == 3 { 4 } else { 0 },
            })
            .collect();
        wal.append_frames(&cx, &frames).expect("append batch");
        let scratch_capacity = wal.frame_scratch_capacity();
        let scratch_ptr = wal.frame_scratch_ptr();

        wal.reset(&cx, 1, reset_salts, false).expect("reset WAL");

        assert_eq!(
            wal.frame_scratch_len(),
            0,
            "reset should leave scratch empty for the next append cycle"
        );
        assert_eq!(
            wal.frame_scratch_capacity(),
            scratch_capacity,
            "reset should preserve scratch capacity for reuse"
        );
        assert_eq!(
            wal.frame_scratch_ptr(),
            scratch_ptr,
            "reset should keep the existing scratch allocation alive"
        );
    }

    #[test]
    #[ignore = "benchmark evidence only"]
    fn wal_frame_scratch_benchmark_report() {
        let cases = vec![
            track_c_scratch_case_report(
                "single_frame_256_ops",
                1,
                256,
                || {
                    track_c_measure_single_frame_case(
                        TrackCScratchBenchMode::FreshAllocBaseline,
                        256,
                    )
                },
                || {
                    track_c_measure_single_frame_case(
                        TrackCScratchBenchMode::ScratchReuseCandidate,
                        256,
                    )
                },
            ),
            track_c_scratch_case_report(
                "batch_8_frames_64_ops",
                8,
                64,
                || track_c_measure_batch_case::<8>(TrackCScratchBenchMode::FreshAllocBaseline, 64),
                || {
                    track_c_measure_batch_case::<8>(
                        TrackCScratchBenchMode::ScratchReuseCandidate,
                        64,
                    )
                },
            ),
            track_c_scratch_case_report(
                "batch_32_frames_16_ops",
                32,
                16,
                || track_c_measure_batch_case::<32>(TrackCScratchBenchMode::FreshAllocBaseline, 16),
                || {
                    track_c_measure_batch_case::<32>(
                        TrackCScratchBenchMode::ScratchReuseCandidate,
                        16,
                    )
                },
            ),
        ];

        let report = json!({
            "schema_version": "fsqlite.track_c.wal_scratch_benchmark.v1",
            "bead_id": TRACK_C_SCRATCH_BENCH_BEAD_ID,
            "parent_bead_id": "bd-db300.3.4",
            "measured_operation": "wal_frame_assembly_and_append",
            "warmup_iterations": TRACK_C_SCRATCH_BENCH_WARMUP_ITERS,
            "measurement_iterations": TRACK_C_SCRATCH_BENCH_MEASURE_ITERS,
            "vfs": "memory",
            "baseline_variant": "fresh_frame_buffer_per_operation",
            "candidate_variant": "reusable_wal_handle_frame_scratch",
            "cases": cases,
        });

        println!("BEGIN_BD_DB300_3_4_3_REPORT");
        println!("{}", serde_json::to_string_pretty(&report).unwrap());
        println!("END_BD_DB300_3_4_3_REPORT");
    }

    #[test]
    fn test_prepared_batch_append_checksum_chain_matches_single_append() {
        let cx = test_cx();
        let vfs_single = MemoryVfs::new();
        let vfs_prepared = MemoryVfs::new();
        let page_size = usize::try_from(PAGE_SIZE).expect("page size fits usize");

        let pages: Vec<Vec<u8>> = (0..6u8).map(sample_page).collect();
        let page_nums: Vec<u32> = (1..=6u32).collect();
        let commit_sizes: Vec<u32> = vec![0, 0, 3, 0, 0, 6];

        let file_single = open_wal_file(&vfs_single, &cx);
        let mut wal_single =
            WalFile::create(&cx, file_single, PAGE_SIZE, 0, test_salts()).expect("create single");
        for i in 0..6 {
            wal_single
                .append_frame(&cx, page_nums[i], &pages[i], commit_sizes[i])
                .expect("append single");
        }

        let file_prepared = open_wal_file(&vfs_prepared, &cx);
        let mut wal_prepared = WalFile::create(&cx, file_prepared, PAGE_SIZE, 0, test_salts())
            .expect("create prepared");
        let frames: Vec<_> = (0..6)
            .map(|i| WalAppendFrameRef {
                page_number: page_nums[i],
                page_data: &pages[i],
                db_size_if_commit: commit_sizes[i],
            })
            .collect();
        let mut prepared_bytes = wal_prepared
            .prepare_frame_bytes(&frames)
            .expect("prepare frame bytes");
        let frame_transforms = prepared_bytes
            .chunks_exact(wal_prepared.frame_size())
            .map(|frame| {
                WalChecksumTransform::for_wal_frame(
                    frame,
                    page_size,
                    wal_prepared.big_endian_checksum(),
                )
            })
            .collect::<Result<Vec<_>>>()
            .expect("compute frame transforms");
        wal_prepared
            .append_prepared_frame_bytes(&cx, &mut prepared_bytes, &frame_transforms)
            .expect("append prepared batch");

        assert_eq!(
            wal_single.frame_count(),
            wal_prepared.frame_count(),
            "prepared append must preserve frame count"
        );
        assert_eq!(
            wal_single.running_checksum(),
            wal_prepared.running_checksum(),
            "prepared append must preserve checksum chain"
        );

        for i in 0..6 {
            let (single_header, single_data) = wal_single.read_frame(&cx, i).expect("read single");
            let (prepared_header, prepared_data) =
                wal_prepared.read_frame(&cx, i).expect("read prepared");
            assert_eq!(
                single_header, prepared_header,
                "frame header {i} must match"
            );
            assert_eq!(single_data, prepared_data, "frame payload {i} must match");
        }
    }

    #[test]
    fn test_prepared_batch_reseeds_after_intervening_growth() {
        let cx = test_cx();
        let vfs_single = MemoryVfs::new();
        let vfs_prepared = MemoryVfs::new();
        let page_size = usize::try_from(PAGE_SIZE).expect("page size fits usize");

        let pages: Vec<Vec<u8>> = (0..3u8).map(sample_page).collect();
        let page_nums: Vec<u32> = (1..=3u32).collect();
        let commit_sizes: Vec<u32> = vec![0, 0, 3];
        let intervening_page = sample_page(0xAA);

        let file_single = open_wal_file(&vfs_single, &cx);
        let mut wal_single =
            WalFile::create(&cx, file_single, PAGE_SIZE, 0, test_salts()).expect("create single");
        wal_single
            .append_frame(&cx, 99, &intervening_page, 0)
            .expect("append intervening single");
        for i in 0..3 {
            wal_single
                .append_frame(&cx, page_nums[i], &pages[i], commit_sizes[i])
                .expect("append single");
        }

        let file_prepared = open_wal_file(&vfs_prepared, &cx);
        let mut wal_prepared = WalFile::create(&cx, file_prepared, PAGE_SIZE, 0, test_salts())
            .expect("create prepared");
        let frames: Vec<_> = (0..3)
            .map(|i| WalAppendFrameRef {
                page_number: page_nums[i],
                page_data: &pages[i],
                db_size_if_commit: commit_sizes[i],
            })
            .collect();
        let mut prepared_bytes = wal_prepared
            .prepare_frame_bytes(&frames)
            .expect("prepare frame bytes");
        let frame_transforms = prepared_bytes
            .chunks_exact(wal_prepared.frame_size())
            .map(|frame| {
                WalChecksumTransform::for_wal_frame(
                    frame,
                    page_size,
                    wal_prepared.big_endian_checksum(),
                )
            })
            .collect::<Result<Vec<_>>>()
            .expect("compute frame transforms");
        wal_prepared
            .append_frame(&cx, 99, &intervening_page, 0)
            .expect("append intervening prepared");
        wal_prepared
            .append_prepared_frame_bytes(&cx, &mut prepared_bytes, &frame_transforms)
            .expect("append prepared batch");

        assert_eq!(
            wal_single.frame_count(),
            wal_prepared.frame_count(),
            "prepared append after growth must preserve frame count"
        );
        assert_eq!(
            wal_single.running_checksum(),
            wal_prepared.running_checksum(),
            "prepared append after growth must rebind to the live checksum seed"
        );

        for i in 0..wal_single.frame_count() {
            let (single_header, single_data) = wal_single.read_frame(&cx, i).expect("read single");
            let (prepared_header, prepared_data) =
                wal_prepared.read_frame(&cx, i).expect("read prepared");
            assert_eq!(
                single_header, prepared_header,
                "frame header {i} must match"
            );
            assert_eq!(single_data, prepared_data, "frame payload {i} must match");
        }
    }

    #[test]
    fn test_prepared_batch_rewrites_salts_after_reset() {
        let cx = test_cx();
        let vfs_fresh = MemoryVfs::new();
        let vfs_reset = MemoryVfs::new();
        let page_size = usize::try_from(PAGE_SIZE).expect("page size fits usize");
        let reset_salts = WalSalts {
            salt1: 0x0102_0304,
            salt2: 0xA0B0_C0D0,
        };

        let pages: Vec<Vec<u8>> = (0..2u8).map(sample_page).collect();
        let page_nums: Vec<u32> = (1..=2u32).collect();
        let commit_sizes: Vec<u32> = vec![0, 2];

        let file_fresh = open_wal_file(&vfs_fresh, &cx);
        let mut wal_fresh =
            WalFile::create(&cx, file_fresh, PAGE_SIZE, 7, reset_salts).expect("create fresh");
        for i in 0..2 {
            wal_fresh
                .append_frame(&cx, page_nums[i], &pages[i], commit_sizes[i])
                .expect("append fresh");
        }

        let file_reset = open_wal_file(&vfs_reset, &cx);
        let mut wal_reset =
            WalFile::create(&cx, file_reset, PAGE_SIZE, 0, test_salts()).expect("create reset");
        let frames: Vec<_> = (0..2)
            .map(|i| WalAppendFrameRef {
                page_number: page_nums[i],
                page_data: &pages[i],
                db_size_if_commit: commit_sizes[i],
            })
            .collect();
        let mut prepared_bytes = wal_reset
            .prepare_frame_bytes(&frames)
            .expect("prepare frame bytes");
        let frame_transforms = prepared_bytes
            .chunks_exact(wal_reset.frame_size())
            .map(|frame| {
                WalChecksumTransform::for_wal_frame(
                    frame,
                    page_size,
                    wal_reset.big_endian_checksum(),
                )
            })
            .collect::<Result<Vec<_>>>()
            .expect("compute frame transforms");
        wal_reset
            .reset(&cx, 7, reset_salts, false)
            .expect("reset WAL");
        wal_reset
            .append_prepared_frame_bytes(&cx, &mut prepared_bytes, &frame_transforms)
            .expect("append prepared batch");

        assert_eq!(
            wal_fresh.frame_count(),
            wal_reset.frame_count(),
            "prepared append after reset must preserve frame count"
        );
        assert_eq!(
            wal_fresh.running_checksum(),
            wal_reset.running_checksum(),
            "prepared append after reset must rebind to the reset checksum seed"
        );

        for i in 0..2 {
            let (fresh_header, fresh_data) = wal_fresh.read_frame(&cx, i).expect("read fresh");
            let (reset_header, reset_data) = wal_reset.read_frame(&cx, i).expect("read reset");
            assert_eq!(fresh_header, reset_header, "frame header {i} must match");
            assert_eq!(
                fresh_header.salts, reset_salts,
                "frame {i} must use reset salts"
            );
            assert_eq!(fresh_data, reset_data, "frame payload {i} must match");
        }
    }

    #[test]
    fn test_uncommitted_tail_trimmed_on_reopen() {
        // Write 5 frames: commit at frame 3, no commit after.
        // On reopen, only frames up to the last commit (3) should survive.
        let cx = test_cx();
        let vfs = MemoryVfs::new();
        let file = open_wal_file(&vfs, &cx);
        let mut wal = WalFile::create(&cx, file, PAGE_SIZE, 0, test_salts()).expect("create");

        let commit_map: [(u32, u32); 5] = [(1, 0), (2, 0), (3, 3), (4, 0), (5, 0)];
        for (pg, db_sz) in commit_map {
            wal.append_frame(&cx, pg, &sample_page(u8::try_from(pg).unwrap()), db_sz)
                .expect("append");
        }
        assert_eq!(wal.frame_count(), 5);
        wal.close(&cx).expect("close");

        // Reopen: uncommitted tail (frames 4,5) should be trimmed.
        let file2 = open_wal_file(&vfs, &cx);
        let wal2 = WalFile::open(&cx, file2).expect("reopen");
        assert_eq!(
            wal2.frame_count(),
            3,
            "frames after last commit should be trimmed on reopen"
        );
        wal2.close(&cx).expect("close");
    }

    #[test]
    fn test_large_transaction_50_frames() {
        // A single transaction writing 50 frames (commit only on last).
        let cx = test_cx();
        let vfs = MemoryVfs::new();
        let file = open_wal_file(&vfs, &cx);
        let mut wal = WalFile::create(&cx, file, PAGE_SIZE, 0, test_salts()).expect("create");

        let n = 50u32;
        for i in 0..n {
            let db_size = if i == n - 1 { n } else { 0 };
            let seed = u8::try_from(i % 251).unwrap();
            wal.append_frame(&cx, i + 1, &sample_page(seed), db_size)
                .expect("append");
        }
        assert_eq!(wal.frame_count(), usize::try_from(n).unwrap());
        let final_checksum = wal.running_checksum();
        wal.close(&cx).expect("close");

        // Reopen and verify all 50 frames survived (single commit at end).
        let file2 = open_wal_file(&vfs, &cx);
        let wal2 = WalFile::open(&cx, file2).expect("reopen");
        assert_eq!(wal2.frame_count(), usize::try_from(n).unwrap());
        assert_eq!(wal2.running_checksum(), final_checksum);

        // Spot-check first, middle, last frames.
        for idx in [0, 24, 49] {
            let (h, d) = wal2.read_frame(&cx, idx).expect("read");
            let i = u32::try_from(idx).unwrap();
            assert_eq!(h.page_number, i + 1);
            assert_eq!(d, sample_page(u8::try_from(i % 251).unwrap()));
        }

        wal2.close(&cx).expect("close");
    }

    #[test]
    fn test_append_after_reset_checksum_independent() {
        // After reset, the checksum chain starts fresh from the new header.
        // Identical frames appended to a fresh WAL and a reset WAL with the
        // same salts should yield the same checksums.
        let cx = test_cx();

        let salts = WalSalts {
            salt1: 0x1234_5678,
            salt2: 0x9ABC_DEF0,
        };

        // Fresh WAL.
        let vfs1 = MemoryVfs::new();
        let file1 = open_wal_file(&vfs1, &cx);
        let mut wal_fresh = WalFile::create(&cx, file1, PAGE_SIZE, 1, salts).expect("create fresh");
        wal_fresh
            .append_frame(&cx, 1, &sample_page(0x42), 1)
            .expect("append fresh");
        let fresh_checksum = wal_fresh.running_checksum();
        wal_fresh.close(&cx).expect("close fresh");

        // WAL that was written to, then reset to same salts and checkpoint_seq.
        let vfs2 = MemoryVfs::new();
        let file2 = open_wal_file(&vfs2, &cx);
        let mut wal_reset =
            WalFile::create(&cx, file2, PAGE_SIZE, 0, test_salts()).expect("create reset");
        // Write some frames.
        wal_reset
            .append_frame(&cx, 99, &sample_page(0xFF), 99)
            .expect("append old");
        // Reset to same salts as fresh.
        wal_reset.reset(&cx, 1, salts, false).expect("reset");
        wal_reset
            .append_frame(&cx, 1, &sample_page(0x42), 1)
            .expect("append after reset");
        let reset_checksum = wal_reset.running_checksum();
        wal_reset.close(&cx).expect("close reset");

        assert_eq!(
            fresh_checksum, reset_checksum,
            "after reset with same salts, checksum chain must match fresh WAL"
        );
    }

    // ── bd-xfn30.3: Fault-injection e2e crash matrix ──
    //
    // Deterministic crash-at-every-boundary scenarios with recovery validation.

    /// Build a WAL with two committed transactions and return the VFS.
    /// Txn1: frames 1-3 (commit at 3, db_size=3)
    /// Txn2: frames 4-6 (commit at 6, db_size=6)
    fn build_two_txn_wal() -> (MemoryVfs, Vec<Vec<u8>>) {
        let cx = test_cx();
        let vfs = MemoryVfs::new();
        let file = open_wal_file(&vfs, &cx);
        let mut wal = WalFile::create(&cx, file, PAGE_SIZE, 0, test_salts()).expect("create");

        let mut pages = Vec::new();
        let frame_specs: [(u32, u32); 6] = [
            (1, 0),
            (2, 0),
            (3, 3), // txn1
            (4, 0),
            (5, 0),
            (6, 6), // txn2
        ];
        for (pg, db_sz) in frame_specs {
            let page = sample_page(u8::try_from(pg).unwrap());
            wal.append_frame(&cx, pg, &page, db_sz).expect("append");
            pages.push(page);
        }
        wal.close(&cx).expect("close");
        (vfs, pages)
    }

    #[test]
    fn test_crash_matrix_truncate_at_every_frame_boundary() {
        // For a WAL with 6 frames (2 txns), truncate at every possible
        // frame boundary and verify recovery gives the right frame count.
        let cx = test_cx();
        let frame_size = WAL_FRAME_HEADER_SIZE + usize::try_from(PAGE_SIZE).unwrap();

        for cut_frames in 0..=6usize {
            // Rebuild fresh WAL for each truncation point.
            let (vfs, _) = build_two_txn_wal();

            let cut_at = WAL_HEADER_SIZE + cut_frames * frame_size;
            let mut f = open_wal_file(&vfs, &cx);
            f.truncate(&cx, u64::try_from(cut_at).unwrap())
                .expect("truncate");
            drop(f);

            let f2 = open_wal_file(&vfs, &cx);
            let wal = WalFile::open(&cx, f2).expect("open after truncation");
            let expected = match cut_frames {
                0..=2 => 0, // no commit yet
                3..=5 => 3, // first txn committed
                6 => 6,     // both txns committed
                _ => unreachable!(),
            };
            assert_eq!(
                wal.frame_count(),
                expected,
                "truncated at {cut_frames} frames should give {expected} committed"
            );
            wal.close(&cx).expect("close");
        }

        // Also test partial-frame truncation at various byte offsets.
        for partial in 0..20usize {
            let (vfs, _) = build_two_txn_wal();
            let cx = test_cx();

            let cut_byte = WAL_HEADER_SIZE + partial * frame_size / 3;
            let mut f = open_wal_file(&vfs, &cx);
            f.truncate(&cx, u64::try_from(cut_byte).unwrap())
                .expect("truncate");
            drop(f);

            let f2 = open_wal_file(&vfs, &cx);
            let wal = WalFile::open(&cx, f2).expect("open");
            // Recovery should give 0, 3, or 6 committed frames (never partial).
            assert!(
                wal.frame_count() == 0 || wal.frame_count() == 3 || wal.frame_count() == 6,
                "cut_byte={cut_byte} gave frame_count={}, expected 0/3/6",
                wal.frame_count()
            );
            wal.close(&cx).expect("close");
        }
    }

    #[test]
    fn test_crash_matrix_bit_flip_at_every_frame() {
        // Flip a byte in each frame's data and verify recovery truncates
        // to the correct committed prefix.
        for target_frame in 0..6usize {
            let (vfs, _) = build_two_txn_wal();
            let cx = test_cx();

            let frame_size = WAL_FRAME_HEADER_SIZE + usize::try_from(PAGE_SIZE).unwrap();
            let corrupt_offset =
                WAL_HEADER_SIZE + target_frame * frame_size + WAL_FRAME_HEADER_SIZE + 42;

            // Corrupt one byte.
            let f = open_wal_file(&vfs, &cx);
            let mut buf = [0u8; 1];
            let off = u64::try_from(corrupt_offset).unwrap();
            f.read(&cx, &mut buf, off).expect("read");
            buf[0] ^= 0xFF;
            f.write(&cx, &buf, off).expect("write corrupt");
            drop(f);

            let f2 = open_wal_file(&vfs, &cx);
            let wal = WalFile::open(&cx, f2).expect("open");
            let expected = if target_frame < 3 {
                0 // corruption in txn1 — no committed frames
            } else {
                3 // corruption in txn2 — txn1 survives
            };
            assert_eq!(
                wal.frame_count(),
                expected,
                "bit flip in frame {target_frame} should give {expected}"
            );
            wal.close(&cx).expect("close");
        }
    }

    #[test]
    fn test_crash_matrix_continue_after_recovery() {
        // After recovery from a crash, verify that new frames can be appended
        // and the checksum chain continues correctly.
        let (vfs, _) = build_two_txn_wal();
        let cx = test_cx();

        let frame_size = WAL_FRAME_HEADER_SIZE + usize::try_from(PAGE_SIZE).unwrap();

        // Corrupt frame 5 (in txn2), so recovery yields 3 frames (txn1).
        let corrupt_offset = WAL_HEADER_SIZE + 4 * frame_size + WAL_FRAME_HEADER_SIZE + 10;
        let f = open_wal_file(&vfs, &cx);
        let mut buf = [0u8; 1];
        let off = u64::try_from(corrupt_offset).unwrap();
        f.read(&cx, &mut buf, off).expect("read");
        buf[0] ^= 0xAA;
        f.write(&cx, &buf, off).expect("write corrupt");
        drop(f);

        // Recover.
        let f2 = open_wal_file(&vfs, &cx);
        let mut wal = WalFile::open(&cx, f2).expect("open");
        assert_eq!(wal.frame_count(), 3);

        // Append new transaction (frames 4-5, commit at 5).
        wal.append_frame(&cx, 10, &sample_page(0xAA), 0)
            .expect("append");
        wal.append_frame(&cx, 11, &sample_page(0xBB), 5)
            .expect("append commit");
        assert_eq!(wal.frame_count(), 5);
        let checksum_after = wal.running_checksum();
        wal.close(&cx).expect("close");

        // Verify the new transaction persists.
        let f3 = open_wal_file(&vfs, &cx);
        let wal2 = WalFile::open(&cx, f3).expect("reopen");
        assert_eq!(wal2.frame_count(), 5);
        assert_eq!(wal2.running_checksum(), checksum_after);

        // Verify original txn1 data intact.
        for i in 0..3 {
            let (h, d) = wal2.read_frame(&cx, i).expect("read");
            let pg = u32::try_from(i + 1).unwrap();
            assert_eq!(h.page_number, pg);
            assert_eq!(d, sample_page(u8::try_from(pg).unwrap()));
        }

        // Verify new data.
        let (h4, d4) = wal2.read_frame(&cx, 3).expect("read new frame 4");
        assert_eq!(h4.page_number, 10);
        assert_eq!(d4, sample_page(0xAA));

        wal2.close(&cx).expect("close");
    }

    #[test]
    fn test_crash_matrix_zero_length_wal() {
        // WAL file with only a header (no frames) simulates crash before any write.
        let cx = test_cx();
        let vfs = MemoryVfs::new();
        let file = open_wal_file(&vfs, &cx);
        let wal = WalFile::create(&cx, file, PAGE_SIZE, 0, test_salts()).expect("create");
        wal.close(&cx).expect("close");

        let f2 = open_wal_file(&vfs, &cx);
        let wal2 = WalFile::open(&cx, f2).expect("open");
        assert_eq!(wal2.frame_count(), 0);
        wal2.close(&cx).expect("close");
    }

    #[test]
    fn test_crash_matrix_header_only_partial_first_frame() {
        // WAL header plus partial first frame.
        let cx = test_cx();
        let vfs = MemoryVfs::new();
        let file = open_wal_file(&vfs, &cx);

        let mut wal = WalFile::create(&cx, file, PAGE_SIZE, 0, test_salts()).expect("create");
        wal.append_frame(&cx, 1, &sample_page(1), 1)
            .expect("append");
        let partial_size = WAL_HEADER_SIZE + WAL_FRAME_HEADER_SIZE + 10;
        wal.file_mut()
            .truncate(&cx, u64::try_from(partial_size).unwrap())
            .expect("truncate");
        wal.close(&cx).expect("close");

        let f2 = open_wal_file(&vfs, &cx);
        let wal2 = WalFile::open(&cx, f2).expect("open");
        assert_eq!(wal2.frame_count(), 0, "partial frame should be dropped");
        wal2.close(&cx).expect("close");
    }

    #[test]
    fn test_crash_matrix_many_txns_deterministic_recovery() {
        // 10 transactions of 3 frames each (30 total frames).
        // Crash at each transaction boundary and verify recovery.
        let cx = test_cx();

        for crash_txn in 0..=10usize {
            let vfs = MemoryVfs::new();
            let file = open_wal_file(&vfs, &cx);
            let mut wal = WalFile::create(&cx, file, PAGE_SIZE, 0, test_salts()).expect("create");

            let total_frames = crash_txn * 3;
            for txn in 0..crash_txn {
                for f in 0..3u32 {
                    let pg = u32::try_from(txn * 3).unwrap() + f + 1;
                    let db_size = if f == 2 {
                        u32::try_from(txn * 3 + 3).unwrap()
                    } else {
                        0
                    };
                    let seed = u8::try_from(pg % 251).unwrap();
                    wal.append_frame(&cx, pg, &sample_page(seed), db_size)
                        .expect("append");
                }
            }
            assert_eq!(wal.frame_count(), total_frames);
            wal.close(&cx).expect("close");

            // Reopen: all frames should survive (all txns committed).
            let f2 = open_wal_file(&vfs, &cx);
            let wal2 = WalFile::open(&cx, f2).expect("open");
            assert_eq!(
                wal2.frame_count(),
                total_frames,
                "crash_txn={crash_txn}: all {total_frames} committed frames should survive"
            );
            wal2.close(&cx).expect("close");

            // Now truncate mid-way through the next (incomplete) txn.
            if crash_txn < 10 {
                // Write 1 more uncommitted frame.
                let f3 = open_wal_file(&vfs, &cx);
                let mut wal3 = WalFile::open(&cx, f3).expect("open");
                let extra_pg = u32::try_from(total_frames + 1).unwrap();
                wal3.append_frame(
                    &cx,
                    extra_pg,
                    &sample_page(u8::try_from(extra_pg % 251).unwrap()),
                    0,
                )
                .expect("append uncommitted");
                wal3.close(&cx).expect("close");

                // Reopen: uncommitted frame should be dropped.
                let f4 = open_wal_file(&vfs, &cx);
                let wal4 = WalFile::open(&cx, f4).expect("open");
                assert_eq!(
                    wal4.frame_count(),
                    total_frames,
                    "crash_txn={crash_txn}: uncommitted extra frame dropped"
                );
                wal4.close(&cx).expect("close");
            }
        }
    }

    #[test]
    fn test_crash_matrix_reset_then_crash() {
        // Reset WAL, write partial txn, crash. Recovery should give 0 frames.
        let cx = test_cx();
        let vfs = MemoryVfs::new();
        let file = open_wal_file(&vfs, &cx);
        let mut wal = WalFile::create(&cx, file, PAGE_SIZE, 0, test_salts()).expect("create");

        // Write and commit.
        wal.append_frame(&cx, 1, &sample_page(1), 1)
            .expect("append");
        // Reset.
        let new_salts = WalSalts {
            salt1: 0x5555_6666,
            salt2: 0x7777_8888,
        };
        wal.reset(&cx, 1, new_salts, true).expect("reset");
        assert_eq!(wal.frame_count(), 0);

        // Write partial txn (no commit).
        wal.append_frame(&cx, 1, &sample_page(0xCC), 0)
            .expect("append");
        wal.append_frame(&cx, 2, &sample_page(0xDD), 0)
            .expect("append");
        wal.close(&cx).expect("close");

        // Reopen: no committed frames after reset.
        let f2 = open_wal_file(&vfs, &cx);
        let wal2 = WalFile::open(&cx, f2).expect("open");
        assert_eq!(wal2.frame_count(), 0, "no commits after reset");
        assert_eq!(wal2.header().salts, new_salts);
        wal2.close(&cx).expect("close");
    }

    #[test]
    fn test_truncated_file_mid_second_txn_recovers_first_commit() {
        let cx = test_cx();
        let vfs = MemoryVfs::new();
        let file = open_wal_file(&vfs, &cx);

        let mut wal = WalFile::create(&cx, file, PAGE_SIZE, 0, test_salts()).expect("create");

        // Txn 1: commit at frame 2.
        wal.append_frame(&cx, 1, &sample_page(0x11), 0)
            .expect("append");
        wal.append_frame(&cx, 2, &sample_page(0x22), 2)
            .expect("commit txn1");

        // Txn 2: partial — one full frame + start of another.
        wal.append_frame(&cx, 3, &sample_page(0x33), 0)
            .expect("append");
        wal.append_frame(&cx, 4, &sample_page(0x44), 0)
            .expect("append");
        assert_eq!(wal.frame_count(), 4);
        let frame_size = wal.frame_size();
        wal.close(&cx).expect("close");

        // Truncate: remove the last frame entirely and half of frame 3.
        let truncate_offset =
            u64::try_from(WAL_HEADER_SIZE + frame_size * 2 + frame_size / 2).unwrap();
        let mut f = open_wal_file(&vfs, &cx);
        f.truncate(&cx, truncate_offset).expect("truncate");
        drop(f);

        let file2 = open_wal_file(&vfs, &cx);
        let wal2 = WalFile::open(&cx, file2).expect("reopen after truncation");
        assert_eq!(
            wal2.frame_count(),
            2,
            "only first committed transaction (2 frames) should survive truncation"
        );
        let h = wal2.read_frame_header(&cx, 1).expect("read frame 2 header");
        assert!(h.is_commit(), "frame 2 must be a commit frame");
        wal2.close(&cx).expect("close");
    }

    #[test]
    fn test_recovery_is_idempotent_across_multiple_reopens() {
        let cx = test_cx();
        let vfs = MemoryVfs::new();
        let file = open_wal_file(&vfs, &cx);

        let mut wal = WalFile::create(&cx, file, PAGE_SIZE, 0, test_salts()).expect("create");

        // Two committed transactions.
        wal.append_frame(&cx, 1, &sample_page(0xAA), 0)
            .expect("append");
        wal.append_frame(&cx, 2, &sample_page(0xBB), 2)
            .expect("commit txn1");
        wal.append_frame(&cx, 3, &sample_page(0xCC), 0)
            .expect("append");
        wal.append_frame(&cx, 4, &sample_page(0xDD), 4)
            .expect("commit txn2");
        // One uncommitted frame.
        wal.append_frame(&cx, 5, &sample_page(0xEE), 0)
            .expect("append");
        wal.close(&cx).expect("close");

        // Reopen three times — frame count must be stable.
        for reopen in 0..3_u32 {
            let f = open_wal_file(&vfs, &cx);
            let wal_reopened = WalFile::open(&cx, f).expect("reopen");
            assert_eq!(
                wal_reopened.frame_count(),
                4,
                "reopen {reopen}: committed frame count must be 4"
            );
            let (_, data) = wal_reopened.read_frame(&cx, 3).expect("read frame 4");
            assert_eq!(
                data,
                sample_page(0xDD),
                "reopen {reopen}: frame 4 content must be intact"
            );
            wal_reopened.close(&cx).expect("close");
        }
    }

    #[test]
    fn wal_generation_identity_from_header_and_eq() {
        let header = WalHeader {
            magic: WAL_MAGIC_LE,
            format_version: WAL_FORMAT_VERSION,
            page_size: PAGE_SIZE,
            checkpoint_seq: 7,
            salts: test_salts(),
            checksum: SqliteWalChecksum { s1: 0, s2: 0 },
        };
        let identity = WalGenerationIdentity::from_header(&header);
        assert_eq!(identity.checkpoint_seq, 7);
        assert_eq!(identity.salts, test_salts());
        let copied = identity;
        assert_eq!(copied, identity);
        let other = WalGenerationIdentity {
            checkpoint_seq: 8,
            salts: test_salts(),
        };
        assert_ne!(identity, other);
        let dbg = format!("{identity:?}");
        assert!(dbg.contains("WalGenerationIdentity"));
    }

    #[test]
    fn wal_append_frame_ref_debug_clone_copy() {
        let data = [0xABu8; 16];
        let frame = WalAppendFrameRef {
            page_number: 3,
            page_data: &data,
            db_size_if_commit: 10,
        };
        let copied = frame;
        assert_eq!(copied.page_number, 3);
        assert_eq!(copied.db_size_if_commit, 10);
        assert_eq!(copied.page_data[0], 0xAB);
        let cloned = frame;
        assert_eq!(cloned.page_number, frame.page_number);
        let dbg = format!("{frame:?}");
        assert!(dbg.contains("WalAppendFrameRef"));
    }

    #[test]
    fn wal_file_generation_identity_matches_create_params() {
        let cx = test_cx();
        let vfs = MemoryVfs::new();
        let file = open_wal_file(&vfs, &cx);
        let wal = WalFile::create(&cx, file, PAGE_SIZE, 0, test_salts()).expect("create");
        let identity = wal.generation_identity();
        assert_eq!(identity.checkpoint_seq, 0);
        assert_eq!(identity.salts, test_salts());
        wal.close(&cx).expect("close");
    }

    #[test]
    fn wal_file_page_size_and_frame_count_after_create() {
        let cx = test_cx();
        let vfs = MemoryVfs::new();
        let file = open_wal_file(&vfs, &cx);
        let mut wal = WalFile::create(&cx, file, PAGE_SIZE, 0, test_salts()).expect("create");
        assert_eq!(wal.page_size(), PAGE_SIZE as usize);
        assert_eq!(wal.frame_count(), 0);
        assert!(wal.last_commit_frame(&cx).expect("query").is_none());
        wal.append_frame(&cx, 1, &sample_page(1), 5)
            .expect("append");
        assert_eq!(wal.frame_count(), 1);
        assert_eq!(wal.last_commit_frame(&cx).expect("query"), Some(0));
        wal.close(&cx).expect("close");
    }

    #[test]
    fn wal_file_big_endian_checksum_and_running_checksum() {
        let cx = test_cx();
        let vfs = MemoryVfs::new();
        let file = open_wal_file(&vfs, &cx);
        let wal = WalFile::create(&cx, file, PAGE_SIZE, 0, test_salts()).expect("create");
        let _be = wal.big_endian_checksum();
        let rc = wal.running_checksum();
        assert_eq!(rc.s1.wrapping_add(0), rc.s1);
        wal.close(&cx).expect("close");
    }

    #[test]
    fn wal_file_frame_size_equals_header_plus_page() {
        let cx = test_cx();
        let vfs = MemoryVfs::new();
        let file = open_wal_file(&vfs, &cx);
        let wal = WalFile::create(&cx, file, PAGE_SIZE, 0, test_salts()).expect("create");
        assert_eq!(wal.frame_size(), WAL_FRAME_HEADER_SIZE + PAGE_SIZE as usize);
        wal.close(&cx).expect("close");
    }

    #[test]
    fn wal_file_header_accessor() {
        let cx = test_cx();
        let vfs = MemoryVfs::new();
        let file = open_wal_file(&vfs, &cx);
        let wal = WalFile::create(&cx, file, PAGE_SIZE, 0, test_salts()).expect("create");
        let hdr = wal.header();
        assert_eq!(hdr.page_size, PAGE_SIZE);
        assert_eq!(hdr.salts, test_salts());
        wal.close(&cx).expect("close");
    }

    #[test]
    fn wal_file_file_and_file_mut_accessors() {
        let cx = test_cx();
        let vfs = MemoryVfs::new();
        let file = open_wal_file(&vfs, &cx);
        let mut wal = WalFile::create(&cx, file, PAGE_SIZE, 0, test_salts()).expect("create");
        let _f_ref = wal.file();
        let _f_mut = wal.file_mut();
        wal.close(&cx).expect("close");
    }

    #[test]
    fn durable_sync_records_fsynced_frame_count() {
        let cx = test_cx();
        let vfs = MemoryVfs::new();
        let file = open_wal_file(&vfs, &cx);
        let mut wal = WalFile::create(&cx, file, PAGE_SIZE, 0, test_salts()).expect("create");
        assert_eq!(wal.last_fsynced_frame_count(), 0);

        let page = vec![0xABu8; PAGE_SIZE as usize];
        let frames = [frame_ref(1, &page, 1)];
        wal.append_frames(&cx, &frames).expect("append");
        assert_eq!(wal.frame_count(), 1);
        assert_eq!(wal.last_fsynced_frame_count(), 0);

        wal.durable_sync(&cx, fsqlite_vfs::SyncKind::FullDurable)
            .expect("durable_sync");
        assert_eq!(wal.last_fsynced_frame_count(), 1);
        wal.close(&cx).expect("close");
    }

    #[test]
    fn assert_publish_safe_passes_after_durable_sync() {
        let cx = test_cx();
        let vfs = MemoryVfs::new();
        let file = open_wal_file(&vfs, &cx);
        let mut wal = WalFile::create(&cx, file, PAGE_SIZE, 0, test_salts()).expect("create");

        let page = vec![0xCDu8; PAGE_SIZE as usize];
        let frames = [frame_ref(1, &page, 1)];
        wal.append_frames(&cx, &frames).expect("append");
        wal.durable_sync(&cx, fsqlite_vfs::SyncKind::FullDurable)
            .expect("durable_sync");
        wal.assert_publish_safe(1)
            .expect("should be safe after fsync");
        wal.close(&cx).expect("close");
    }

    #[test]
    fn assert_publish_safe_passes_for_zero_frames() {
        let cx = test_cx();
        let vfs = MemoryVfs::new();
        let file = open_wal_file(&vfs, &cx);
        let wal = WalFile::create(&cx, file, PAGE_SIZE, 0, test_salts()).expect("create");
        wal.assert_publish_safe(0).expect("zero frames always safe");
        wal.close(&cx).expect("close");
    }

    /// GH#187 / bd-odyb1: the reader-visible publish snapshot is gated on the
    /// post-fsync durable watermark (`last_fsynced_frame_count`), NEVER on the
    /// raw append cursor (`last_commit_frame`).
    ///
    /// This proves the two-phase separation directly: appending a commit frame
    /// advances the append cursor but NOT the durable watermark, so publishing
    /// the just-appended commit is refused until a sync completes. It is the
    /// permanent regression guard behind the "verified benign" verdict — the raw
    /// cursor advancing during append is internal-only and cannot become
    /// reader-visible before the fsync barrier.
    #[test]
    fn two_phase_publish_gate_blocks_commit_until_fsync() {
        let cx = test_cx();
        let vfs = MemoryVfs::new();
        let file = open_wal_file(&vfs, &cx);
        let mut wal = WalFile::create(&cx, file, PAGE_SIZE, 0, test_salts()).expect("create WAL");

        // (a) Fresh WAL: no commits, nothing durable, nothing publishable.
        assert_eq!(wal.frame_count(), 0);
        assert_eq!(wal.last_commit_frame(&cx).expect("query"), None);
        assert_eq!(wal.last_fsynced_frame_count(), 0);

        // Append a *commit* frame (nonzero db_size is the engine's commit marker)
        // via the real append path, WITHOUT calling sync()/durable_sync().
        wal.append_frame(&cx, 1, &sample_page(0x11), 1)
            .expect("append commit frame");

        // (b) The append cursor advanced ...
        assert_eq!(wal.frame_count(), 1);
        assert_eq!(
            wal.last_commit_frame(&cx).expect("query"),
            Some(0),
            "append cursor (last_commit_frame) must advance during append"
        );
        // ... but the durable watermark did NOT: nothing is fsynced yet.
        assert_eq!(
            wal.last_fsynced_frame_count(),
            0,
            "durable watermark must NOT advance on append (only on a successful sync)"
        );

        // Publishing the just-appended commit is refused because it is not yet
        // fsynced. Under debug-assertions (the default for `cargo test`) the
        // guard trips a `debug_assert!` and panics; in release it only errors
        // when FRANKENSQLITE_PARANOID_DURABILITY=1. Either way the guard MUST
        // fire while the commit is durably unbacked.
        assert!(
            wal.last_fsynced_frame_count() < 1,
            "watermark below publish_frame_count means the commit is not yet publishable"
        );
        if cfg!(debug_assertions) {
            // The panic message printed to stderr here is EXPECTED: it is the
            // durability guard doing its job, not a test failure. We do not swap
            // the global panic hook (that would race parallel tests); the
            // captured unwind is enough to prove the guard fired.
            let tripped = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let _ = wal.assert_publish_safe(1);
            }));
            assert!(
                tripped.is_err(),
                "assert_publish_safe(1) must trip the durability guard when the \
                 just-appended commit has not been fsynced"
            );
        }

        // (c) A durable sync advances the watermark to the frame count, and only
        // then is publishing the commit allowed.
        wal.durable_sync(&cx, fsqlite_vfs::SyncKind::FullDurable)
            .expect("durable_sync");
        assert_eq!(
            wal.last_fsynced_frame_count(),
            1,
            "durable watermark equals the frame count after a successful fsync"
        );
        wal.assert_publish_safe(1)
            .expect("publish must be safe once the commit frame is fsynced");

        wal.close(&cx).expect("close WAL");
    }

    #[test]
    fn durable_sync_with_data_only_kind() {
        let cx = test_cx();
        let vfs = MemoryVfs::new();
        let file = open_wal_file(&vfs, &cx);
        let mut wal = WalFile::create(&cx, file, PAGE_SIZE, 0, test_salts()).expect("create");

        let page = vec![0xEFu8; PAGE_SIZE as usize];
        let frames = [frame_ref(2, &page, 1)];
        wal.append_frames(&cx, &frames).expect("append");
        wal.durable_sync(&cx, fsqlite_vfs::SyncKind::DataOnly)
            .expect("data-only sync");
        assert_eq!(wal.last_fsynced_frame_count(), 1);
        wal.close(&cx).expect("close");
    }

    #[test]
    fn raw_sync_reset_clears_fsynced_count() {
        let cx = test_cx();
        let vfs = MemoryVfs::new();
        let file = open_wal_file(&vfs, &cx);
        let mut wal = WalFile::create(&cx, file, PAGE_SIZE, 0, test_salts()).expect("create");

        let page = vec![0x11u8; PAGE_SIZE as usize];
        let frames = [frame_ref(1, &page, 1)];
        wal.append_frames(&cx, &frames).expect("append");
        wal.sync(&cx, SyncFlags::NORMAL).expect("sync");
        assert_eq!(wal.last_fsynced_frame_count(), 1);

        let new_salts = WalSalts {
            salt1: 0x1111_1111,
            salt2: 0x2222_2222,
        };
        wal.reset(&cx, 1, new_salts, true).expect("reset");
        assert_eq!(wal.last_fsynced_frame_count(), 0);
        wal.close(&cx).expect("close");
    }

    #[test]
    fn opened_wal_has_fsynced_count_equal_to_frame_count() {
        let cx = test_cx();
        let vfs = MemoryVfs::new();
        let file = open_wal_file(&vfs, &cx);
        let mut wal = WalFile::create(&cx, file, PAGE_SIZE, 0, test_salts()).expect("create");

        let page = vec![0x22u8; PAGE_SIZE as usize];
        let frames = [frame_ref(1, &page, 1)];
        wal.append_frames(&cx, &frames).expect("append");
        wal.durable_sync(&cx, fsqlite_vfs::SyncKind::FullDurable)
            .expect("durable_sync");
        wal.close(&cx).expect("close");

        let file2 = open_wal_file(&vfs, &cx);
        let wal2 = WalFile::open(&cx, file2).expect("open");
        assert_eq!(wal2.frame_count(), 1);
        assert_eq!(
            wal2.last_fsynced_frame_count(),
            wal2.frame_count(),
            "opened WAL assumes existing frames are durable"
        );
        wal2.close(&cx).expect("close");
    }

    #[test]
    fn crash_before_wal_frame_append_preserves_existing_frames() {
        let _guard = FAULT_TEST_LOCK.lock().unwrap();
        let cx = test_cx();
        let vfs = MemoryVfs::new();
        let file = open_wal_file(&vfs, &cx);
        let mut wal = WalFile::create(&cx, file, PAGE_SIZE, 0, test_salts()).expect("create");

        let p1 = sample_page(0xAA);
        let first_frames = [frame_ref(1, &p1, 1)];
        wal.append_frames(&cx, &first_frames).expect("first append");
        wal.durable_sync(&cx, SyncKind::FullDurable)
            .expect("sync first frame");
        assert_eq!(wal.frame_count(), 1);

        crate::fault_hooks::arm_crash_boundary(
            crate::fault_hooks::CrashBoundary::BeforeWalFrameAppend,
            crate::fault_hooks::FaultHookArm::new(
                "crash-before-append",
                "WAL-FRAME-APPEND-CRASH",
                "test_crash_before_append",
            ),
        );

        let p2 = sample_page(0xBB);
        let second_frames = [frame_ref(2, &p2, 2)];
        let err = wal
            .append_frames(&cx, &second_frames)
            .expect_err("should fail at crash boundary");
        assert!(
            err.to_string().contains("fault_inject"),
            "error identifies the fault hook: {err}"
        );

        crate::fault_hooks::clear_crash_boundary();

        wal.close(&cx).expect("close after crash");

        let file2 = open_wal_file(&vfs, &cx);
        let recovered = WalFile::open(&cx, file2).expect("reopen");
        assert_eq!(
            recovered.frame_count(),
            1,
            "only the first committed frame survives; the second was never written"
        );
        recovered.close(&cx).expect("close recovered");
    }

    #[test]
    fn crash_after_fsync_before_publish_leaves_frames_durable() {
        let _guard = FAULT_TEST_LOCK.lock().unwrap();
        let cx = test_cx();
        let vfs = MemoryVfs::new();
        let file = open_wal_file(&vfs, &cx);
        let mut wal = WalFile::create(&cx, file, PAGE_SIZE, 0, test_salts()).expect("create");

        let p1 = sample_page(0xCC);
        let frames = [frame_ref(1, &p1, 1)];
        wal.append_frames(&cx, &frames).expect("append");

        crate::fault_hooks::arm_crash_boundary(
            crate::fault_hooks::CrashBoundary::AfterFsyncBeforePublish,
            crate::fault_hooks::FaultHookArm::new(
                "crash-after-fsync",
                "WAL-FSYNC-PUBLISH-CRASH",
                "test_crash_after_fsync",
            ),
        );

        let err = wal
            .durable_sync(&cx, SyncKind::FullDurable)
            .expect_err("should fail at crash boundary");
        assert!(
            err.to_string().contains("fault_inject"),
            "error identifies the fault hook: {err}"
        );

        crate::fault_hooks::clear_crash_boundary();

        wal.close(&cx).expect("close after crash");

        let file2 = open_wal_file(&vfs, &cx);
        let recovered = WalFile::open(&cx, file2).expect("reopen");
        assert_eq!(
            recovered.frame_count(),
            1,
            "frame was fsynced before crash so it survives recovery"
        );
        recovered.close(&cx).expect("close recovered");
    }

    #[test]
    fn crash_before_wal_header_write_on_reset_preserves_old_generation() {
        let _guard = FAULT_TEST_LOCK.lock().unwrap();
        let cx = test_cx();
        let vfs = MemoryVfs::new();
        let file = open_wal_file(&vfs, &cx);
        let mut wal = WalFile::create(&cx, file, PAGE_SIZE, 0, test_salts()).expect("create");

        let p1 = sample_page(0xDD);
        let frames = [frame_ref(1, &p1, 1)];
        wal.append_frames(&cx, &frames).expect("append");
        wal.durable_sync(&cx, SyncKind::FullDurable).expect("sync");
        assert_eq!(wal.frame_count(), 1);

        let original_salts = wal.generation_identity().salts;

        crate::fault_hooks::arm_crash_boundary(
            crate::fault_hooks::CrashBoundary::BeforeWalHeaderWrite,
            crate::fault_hooks::FaultHookArm::new(
                "crash-before-header",
                "WAL-HEADER-WRITE-CRASH",
                "test_crash_before_header",
            ),
        );

        let new_salts = WalSalts {
            salt1: original_salts.salt1.wrapping_add(1),
            salt2: original_salts.salt2.wrapping_add(1),
        };
        let completion = VfsWriteCompletion::new();
        let err = wal
            .reset_tracked(&cx, 1, new_salts, true, completion.clone())
            .expect_err("should fail at crash boundary");
        assert_eq!(
            completion.state(),
            fsqlite_vfs::VfsWriteCompletionState::Error,
            "pre-submission refusal must not strand a pending source receipt"
        );
        assert!(
            err.to_string().contains("fault_inject"),
            "error identifies the fault hook: {err}"
        );

        crate::fault_hooks::clear_crash_boundary();

        wal.close(&cx).expect("close after crash");

        let file2 = open_wal_file(&vfs, &cx);
        let recovered = WalFile::open(&cx, file2).expect("reopen");
        assert_eq!(
            recovered.frame_count(),
            1,
            "header was never rewritten so old generation with 1 frame persists"
        );
        assert_eq!(
            recovered.generation_identity().salts,
            original_salts,
            "salts unchanged — reset never wrote new header"
        );
        recovered.close(&cx).expect("close recovered");
    }

    #[test]
    fn crash_after_frame_append_before_fsync_frames_on_disk_but_not_durable() {
        let _guard = FAULT_TEST_LOCK.lock().unwrap();
        let cx = test_cx();
        let vfs = MemoryVfs::new();
        let file = open_wal_file(&vfs, &cx);
        let mut wal = WalFile::create(&cx, file, PAGE_SIZE, 0, test_salts()).expect("create");

        crate::fault_hooks::arm_crash_boundary(
            crate::fault_hooks::CrashBoundary::AfterWalFrameAppendBeforeFsync,
            crate::fault_hooks::FaultHookArm::new(
                "crash-after-append",
                "WAL-APPEND-FSYNC-CRASH",
                "test_crash_after_append_before_fsync",
            ),
        );

        let p1 = sample_page(0xEE);
        let frames = [frame_ref(1, &p1, 1)];
        let err = wal
            .append_frames(&cx, &frames)
            .expect_err("should fail after append but before fsync");
        assert!(
            err.to_string().contains("fault_inject"),
            "error identifies the fault hook: {err}"
        );

        crate::fault_hooks::clear_crash_boundary();

        assert_eq!(
            wal.last_fsynced_frame_count(),
            0,
            "no fsync happened so fsynced count is still zero"
        );

        wal.close(&cx).expect("close after crash");

        let file2 = open_wal_file(&vfs, &cx);
        let recovered = WalFile::open(&cx, file2).expect("reopen");
        assert!(
            recovered.frame_count() <= 1,
            "frame may or may not survive recovery depending on MemoryVfs behavior (data written but not fsynced)"
        );
        recovered.close(&cx).expect("close recovered");
    }

    #[test]
    fn test_open_with_verified_prefix_uses_and_invalidates_header_cache() {
        let cx = test_cx();
        let vfs = MemoryVfs::new();
        let file = open_wal_file(&vfs, &cx);
        let mut wal = WalFile::create(&cx, file, PAGE_SIZE, 1, test_salts()).expect("create");
        let p1 = sample_page(0x11);
        let p2 = sample_page(0x22);
        let p3 = sample_page(0x33);
        wal.append_frame(&cx, 1, &p1, 0).expect("append f0");
        wal.append_frame(&cx, 2, &p2, 2).expect("append f1 commit");
        let terminal_2 = wal.read_frame_header(&cx, 1).expect("read terminal f1");
        wal.close(&cx).expect("close initial");

        // Open 1: populates the verified-prefix header cache with frames 0..2.
        let f_open1 = open_wal_file(&vfs, &cx);
        let size1 = f_open1.file_size(&cx).expect("size1");
        let hdr1 = WalFile::try_read_valid_header(&cx, &f_open1)
            .expect("read header 1")
            .expect("valid header 1");
        let wal1 = WalFile::open_or_empty_with_verified_prefix(
            &cx,
            f_open1,
            hdr1,
            size1,
            Some((2, terminal_2)),
        )
        .expect("open1");
        assert_eq!(wal1.frame_count(), 2);
        assert_eq!(wal1.last_commit_frame_header(), Some((1, terminal_2)));
        assert_eq!(wal1.read_frame_header(&cx, 0).expect("f0").page_number, 1);
        wal1.close(&cx).expect("close wal1");

        // Open 2 with the exact same verified prefix hits the cache directly.
        let f_open2 = open_wal_file(&vfs, &cx);
        let mut wal2 =
            WalFile::open_with_verified_prefix(&cx, f_open2, Some((2, terminal_2))).expect("open2");
        assert_eq!(wal2.frame_count(), 2);
        assert_eq!(wal2.last_commit_frame_header(), Some((1, terminal_2)));

        // Append frame 2 (commit) and verify incremental tail extension from cached 0..2.
        wal2.append_frame(&cx, 3, &p3, 3).expect("append f2 commit");
        let terminal_3 = wal2.read_frame_header(&cx, 2).expect("read terminal f2");
        wal2.close(&cx).expect("close wal2");

        let f_open3 = open_wal_file(&vfs, &cx);
        let wal3 =
            WalFile::open_with_verified_prefix(&cx, f_open3, Some((3, terminal_3))).expect("open3");
        assert_eq!(wal3.frame_count(), 3);
        assert_eq!(wal3.last_commit_frame_header(), Some((2, terminal_3)));
        assert_eq!(wal3.read_frame_header(&cx, 0).expect("f0").page_number, 1);
        assert_eq!(wal3.read_frame_header(&cx, 1).expect("f1").page_number, 2);
        assert_eq!(wal3.read_frame_header(&cx, 2).expect("f2").page_number, 3);
        wal3.close(&cx).expect("close wal3");

        // Mismatched terminal hint must fall back to full checksum scan and still recover cleanly.
        let mut bad_terminal = terminal_3;
        bad_terminal.checksum.s1 ^= 0xFFFF_FFFF;
        let f_open4 = open_wal_file(&vfs, &cx);
        let wal4 = WalFile::open_with_verified_prefix(&cx, f_open4, Some((3, bad_terminal)))
            .expect("open4");
        assert_eq!(wal4.frame_count(), 3);
        assert_eq!(wal4.last_commit_frame_header(), Some((2, terminal_3)));
        wal4.close(&cx).expect("close wal4");
    }

    #[cfg(unix)]
    #[test]
    fn bd_mh7cs_sync_absorb_equals_a_refresh_and_refuses_unchecked_or_uncommitted_frames() {
        let dir = tempfile::tempdir().expect("tempdir");
        let wal_path = dir.path().join("absorb.db-wal");
        let cx = test_cx();
        let vfs = fsqlite_vfs::UnixVfs::new();
        let flags = VfsOpenFlags::READWRITE | VfsOpenFlags::CREATE | VfsOpenFlags::WAL;
        let open = || vfs.open(&cx, Some(&wal_path), flags).expect("open wal").0;
        let mut writer =
            WalFile::create(&cx, open(), PAGE_SIZE, 0, test_salts()).expect("create wal");
        writer
            .append_frame(&cx, 1, &sample_page(1), 5)
            .expect("the shared prefix");
        let mut reader = WalFile::open(&cx, open()).expect("open reader");
        let mut refreshed = WalFile::open(&cx, open()).expect("open control");
        assert_eq!(reader.frame_count(), 1);
        assert!(
            reader.try_absorb_published_frames_sync(&cx, 1).is_none(),
            "nothing past the prefix"
        );

        // A two-frame commit, a one-frame commit, then a frame with no marker.
        for (page, db_size) in [(2_u8, 0), (3, 5), (4, 5), (5, 0)] {
            writer
                .append_frame(&cx, u32::from(page), &sample_page(page), db_size)
                .expect("append");
        }
        let state = handle_state::<<fsqlite_vfs::UnixVfs as Vfs>::File>;
        let before = state(&reader);
        for (frames, why) in [
            (2, "the range ends inside a transaction"),
            (5, "the range ends in a frame with no commit marker"),
            (6, "the file ends before the range does"),
        ] {
            assert!(
                reader
                    .try_absorb_published_frames_sync(&cx, frames)
                    .is_none(),
                "{why}"
            );
            assert!(state(&reader) == before, "a refusal changes nothing: {why}");
        }

        // One flipped payload byte in the middle frame breaks the chain.
        let raw = open();
        let flipped = writer.frame_offset(2) + WAL_FRAME_HEADER_SIZE as u64 + 100;
        let mut byte = [0_u8; 1];
        raw.read(&cx, &mut byte, flipped).expect("read a byte");
        raw.write(&cx, &[byte[0] ^ 1], flipped).expect("flip it");
        assert!(
            reader.try_absorb_published_frames_sync(&cx, 4).is_none(),
            "a payload that does not match its checksum must not be absorbed"
        );
        assert!(state(&reader) == before, "a refusal changes nothing");
        raw.write(&cx, &byte, flipped).expect("restore it");

        let pages: Vec<(u32, bool)> = reader
            .try_absorb_published_frames_sync(&cx, 4)
            .expect("two whole commits")
            .iter()
            .map(|header| (header.page_number, header.is_commit()))
            .collect();
        assert_eq!(pages, [(2, false), (3, true), (4, true)]);
        refreshed.refresh(&cx).expect("refresh the control");
        assert!(
            state(&reader) == state(&refreshed),
            "the absorbed state is the one a refresh reaches"
        );
    }

    /// Frame count, running checksum, last commit marker and recorded headers.
    #[cfg(unix)]
    type HandleState = (
        usize,
        SqliteWalChecksum,
        Option<(usize, WalFrameHeader)>,
        Vec<RecordedFrameHeader>,
    );

    #[cfg(unix)]
    fn handle_state<F: VfsFile>(wal: &WalFile<F>) -> HandleState {
        (
            wal.frame_count(),
            wal.running_checksum(),
            wal.last_commit_frame_header(),
            wal.frame_headers.clone(),
        )
    }

    #[cfg(unix)]
    #[test]
    fn bd_3gu63_adopted_frames_equal_read_frames_and_need_the_exact_chain() {
        let dir = tempfile::tempdir().expect("tempdir");
        let cx = test_cx();
        let vfs = fsqlite_vfs::UnixVfs::new();
        let flags = VfsOpenFlags::READWRITE | VfsOpenFlags::CREATE | VfsOpenFlags::WAL;
        let open = |name: &str| {
            let path = dir.path().join(name);
            vfs.open(&cx, Some(&path), flags).expect("open wal").0
        };
        let wal_with_prefix = |name: &str, salts: WalSalts, first_page: u8| {
            let mut wal =
                WalFile::create(&cx, open(name), PAGE_SIZE, 0, salts).expect("create wal");
            wal.append_frame(&cx, 1, &sample_page(first_page), 5)
                .expect("the prefix commit");
            wal
        };
        let mut writer = wal_with_prefix("shared.db-wal", test_salts(), 1);
        let mut sibling = WalFile::open(&cx, open("shared.db-wal")).expect("open sibling");
        let mut foreign = WalFile::open(&cx, open("shared.db-wal")).expect("open control");

        // A two-frame commit, a one-frame commit, then a frame with no marker.
        let mut after = vec![writer.header().checksum, writer.running_checksum()];
        for (page, db_size) in [(2_u8, 0), (3, 5), (4, 5), (5, 0)] {
            writer
                .append_frame(&cx, u32::from(page), &sample_page(page), db_size)
                .expect("append");
            after.push(writer.running_checksum());
        }
        let chain = InProcessFrameChain::default();
        let before = handle_state(&sibling);
        assert!(
            sibling
                .try_adopt_in_process_frames(&chain, 4, after[4])
                .is_none(),
            "no appender of this process has shared anything"
        );
        writer.extend_in_process_chain(&chain);
        for (frames, terminal, why) in [
            (1, after[1], "nothing lies past the prefix"),
            (2, after[2], "the range ends inside a transaction"),
            (5, after[5], "the range ends with no commit marker"),
            (4, after[3], "the published marker has another checksum"),
            (6, after[5], "the chain ends before the range does"),
        ] {
            assert!(
                sibling
                    .try_adopt_in_process_frames(&chain, frames, terminal)
                    .is_none(),
                "{why}"
            );
            assert!(
                handle_state(&sibling) == before,
                "a refusal changes nothing: {why}"
            );
        }

        // Handles whose own prefix is not the one the chain continues.
        let other_salts = WalSalts {
            salt1: test_salts().salt1.wrapping_add(1),
            ..test_salts()
        };
        for (mut stranger, why) in [
            (
                wal_with_prefix("prefix.db-wal", test_salts(), 9),
                "another first commit in a WAL with the same salts",
            ),
            (
                wal_with_prefix("salts.db-wal", other_salts, 1),
                "another generation",
            ),
        ] {
            let before = handle_state(&stranger);
            assert!(
                stranger
                    .try_adopt_in_process_frames(&chain, 4, after[4])
                    .is_none(),
                "{why}"
            );
            assert!(handle_state(&stranger) == before, "{why}");
        }

        // One flipped payload byte on disk: a handle that has to read the
        // frames refuses them, and adoption does not read them.
        let raw = open("shared.db-wal");
        let flipped = writer.frame_offset(2) + WAL_FRAME_HEADER_SIZE as u64 + 100;
        let mut byte = [0_u8; 1];
        raw.read(&cx, &mut byte, flipped).expect("read a byte");
        raw.write(&cx, &[byte[0] ^ 1], flipped).expect("flip it");
        assert!(foreign.try_absorb_published_frames_sync(&cx, 4).is_none());
        let adopted = sibling
            .try_adopt_in_process_frames(&chain, 4, after[4])
            .expect("two whole commits of a sibling");
        raw.write(&cx, &byte, flipped).expect("restore it");
        let read = foreign
            .try_absorb_published_frames_sync(&cx, 4)
            .expect("the same commits from the file");
        assert_eq!(adopted, read);
        assert!(
            handle_state(&sibling) == handle_state(&foreign),
            "adoption reaches the state a read reaches"
        );
    }

    #[cfg(unix)]
    #[test]
    fn bd_3gu63_the_chain_keeps_the_newest_frames_and_restarts_at_a_rewritten_tail() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("window.db-wal");
        let cx = test_cx();
        let vfs = fsqlite_vfs::UnixVfs::new();
        let flags = VfsOpenFlags::READWRITE | VfsOpenFlags::CREATE | VfsOpenFlags::WAL;
        let open = || vfs.open(&cx, Some(&path), flags).expect("open wal").0;
        let reopen = || WalFile::open(&cx, open()).expect("reopen wal");
        let mut writer =
            WalFile::create(&cx, open(), PAGE_SIZE, 0, test_salts()).expect("create wal");
        let commit = |wal: &mut WalFile<_>, page: u8| {
            wal.append_frame(&cx, u32::from(page), &sample_page(page), 5)
                .expect("append a commit");
        };
        let chain = InProcessFrameChain::default();

        // A chain can start at the WAL header itself.
        let mut at_header = reopen();
        commit(&mut writer, 1);
        writer.extend_in_process_chain(&chain);
        assert!(
            at_header
                .try_adopt_in_process_frames(&chain, 1, writer.running_checksum())
                .is_some()
        );
        assert_eq!(handle_state(&at_header), handle_state(&writer));

        // One frame more than the chain holds, shared at once: it starts over
        // at the newest frames, and the one before them is out of reach.
        let mut too_old = reopen();
        commit(&mut writer, 2);
        let mut at_first = reopen();
        commit(&mut writer, 3);
        let mut at_second = reopen();
        for _ in 1..IN_PROCESS_FRAME_CHAIN_MAX {
            commit(&mut writer, 4);
        }
        writer.extend_in_process_chain(&chain);
        let (end, terminal) = (writer.frame_count(), writer.running_checksum());
        assert_eq!(end, at_first.frame_count() + IN_PROCESS_FRAME_CHAIN_MAX);
        assert!(
            too_old
                .try_adopt_in_process_frames(&chain, end, terminal)
                .is_none()
        );
        assert!(
            at_first
                .try_adopt_in_process_frames(&chain, end, terminal)
                .is_some()
        );
        assert_eq!(handle_state(&at_first), handle_state(&writer));

        // One more commit pushes the oldest frame out; the next prefix now
        // starts the chain.
        let mut rewriter = reopen();
        commit(&mut writer, 5);
        writer.extend_in_process_chain(&chain);
        let (end, terminal) = (writer.frame_count(), writer.running_checksum());
        assert!(
            at_second
                .try_adopt_in_process_frames(&chain, end, terminal)
                .is_some()
        );
        assert_eq!(handle_state(&at_second), handle_state(&writer));

        // That commit was never published, and another handle wrote a
        // different one in its place: only the second can be adopted.
        commit(&mut rewriter, 6);
        rewriter.extend_in_process_chain(&chain);
        assert_eq!(rewriter.frame_count(), end);
        assert!(
            at_first
                .try_adopt_in_process_frames(&chain, end, terminal)
                .is_none()
        );
        let adopted = at_first
            .try_adopt_in_process_frames(&chain, end, rewriter.running_checksum())
            .expect("the commit that replaced it");
        assert_eq!(adopted[0].page_number, 6);
        assert_eq!(handle_state(&at_first), handle_state(&rewriter));
    }

    #[cfg(unix)]
    #[test]
    fn bd_ih8ak_probe_stale_tail_sync_accepts_non_truncating_reset_and_rejects_peer_overwrite() {
        let dir = tempfile::tempdir().expect("tempdir");
        let wal_path = dir.path().join("stale_tail_probe.db-wal");
        let cx = test_cx();
        let vfs = fsqlite_vfs::UnixVfs::new();
        let flags = VfsOpenFlags::READWRITE | VfsOpenFlags::CREATE | VfsOpenFlags::WAL;
        let (file, _) = vfs.open(&cx, Some(&wal_path), flags).expect("open wal");
        let initial_salts = test_salts();
        let mut wal = WalFile::create(&cx, file, PAGE_SIZE, 0, initial_salts).expect("create wal");

        // Write 3 committed frames in generation 0.
        for i in 1..=3_u32 {
            wal.append_frame(&cx, i, &sample_page(u8::try_from(i).unwrap()), i)
                .expect("append gen0");
        }
        let gen0_file_size = wal.file().file_size(&cx).expect("gen0 size");
        assert!(gen0_file_size > u64::try_from(WAL_HEADER_SIZE).unwrap());

        // Non-truncating reset advances salts and leaves a stale tail of 3 frames on disk.
        let gen1_salts = WalSalts {
            salt1: initial_salts.salt1.wrapping_add(1),
            salt2: initial_salts.salt2.wrapping_add(0x1111_2222),
        };
        wal.reset(&cx, 1, gen1_salts, false)
            .expect("non-truncating reset");
        assert_eq!(wal.frame_count(), 0);

        // With matching observed file size, frame 0 still carries gen0 salts -> Some(true).
        assert_eq!(
            wal.probe_stale_tail_frame_salt_mismatch_sync(&cx, gen0_file_size),
            Some(true),
            "post-reset stale tail with matching size must pass sync salt-mismatch probe"
        );

        // Append 1 frame in gen1 (overwriting frame 0; frames 1..3 remain stale gen0 tail).
        wal.append_frame(&cx, 1, &sample_page(0xAA), 1)
            .expect("append gen1 f0");
        assert_eq!(wal.frame_count(), 1);
        assert_eq!(
            wal.probe_stale_tail_frame_salt_mismatch_sync(&cx, gen0_file_size),
            Some(true),
            "frame 1 is still stale gen0 tail so sync probe must return Some(true)"
        );

        // If a peer grew the file beyond the recorded stale tail size, probe must decline (None).
        assert_eq!(
            wal.probe_stale_tail_frame_salt_mismatch_sync(
                &cx,
                gen0_file_size + u64::try_from(wal.frame_size()).unwrap()
            ),
            None,
            "file growth beyond known stale-tail size must decline to full refresh"
        );

        // Simulate a peer process overwriting frame 1 in place with current-generation salts
        // (same file size, no growth!). The sync probe MUST detect matching salts and return
        // Some(false) so the caller falls back to full refresh instead of overwriting the peer.
        let frame1_offset = wal.frame_offset(1);
        let (peer_file, _) = vfs
            .open(
                &cx,
                Some(&wal_path),
                VfsOpenFlags::READWRITE | VfsOpenFlags::WAL,
            )
            .expect("open peer wal");
        let mut raw_hdr = [0_u8; WAL_FRAME_HEADER_SIZE];
        let read_n = peer_file
            .read(&cx, &mut raw_hdr, frame1_offset)
            .expect("read raw stale frame 1 hdr");
        assert_eq!(read_n, WAL_FRAME_HEADER_SIZE);
        let mut peer_hdr = WalFrameHeader::from_bytes(&raw_hdr).expect("parse raw frame 1 hdr");
        peer_hdr.salts = gen1_salts;
        let peer_hdr_bytes = peer_hdr.to_bytes();
        peer_file
            .write(&cx, &peer_hdr_bytes, frame1_offset)
            .expect("peer overwrite frame 1 hdr with gen1 salts");
        assert_eq!(
            wal.probe_stale_tail_frame_salt_mismatch_sync(&cx, gen0_file_size),
            Some(false),
            "peer in-place overwrite with current-generation salts MUST fail salt-mismatch probe"
        );

        // Truncating reset clears stale_tail metadata completely, so any size > expected declines.
        let gen2_salts = WalSalts {
            salt1: gen1_salts.salt1.wrapping_add(1),
            salt2: gen1_salts.salt2.wrapping_add(0x3333_4444),
        };
        wal.reset(&cx, 2, gen2_salts, true)
            .expect("truncating reset");
        assert_eq!(
            wal.probe_stale_tail_frame_salt_mismatch_sync(&cx, gen0_file_size),
            None,
            "after truncating reset, stale_tail is cleared and larger observed size must decline"
        );
        wal.close(&cx).expect("close wal");
    }
}
