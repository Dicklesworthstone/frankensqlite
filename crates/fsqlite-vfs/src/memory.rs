use std::collections::HashMap;
#[cfg(not(target_arch = "wasm32"))]
use std::env;
use std::ffi::OsString;
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use crate::shm::{
    SQLITE_SHM_EXCLUSIVE, SQLITE_SHM_LOCK, SQLITE_SHM_SHARED, SQLITE_SHM_UNLOCK, ShmRegion,
    WAL_CKPT_LOCK, WAL_TOTAL_LOCKS, WAL_WRITE_LOCK,
};
use crate::traits::{
    FileIdentity, Vfs, VfsFile, VfsWriteCompletion, WalHeaderLockGuard, yield_once,
};
use fsqlite_error::{FrankenError, Result};
use fsqlite_types::LockLevel;
use fsqlite_types::cx::Cx;
use fsqlite_types::flags::{AccessFlags, SyncFlags, VfsOpenFlags};

const WASM_LINEAR_MEMORY_PAGE_BYTES: usize = 64 * 1024;

/// Shared storage for all files in the memory VFS.
///
/// Each file is stored as a named byte vector. Multiple `MemoryFile` handles
/// can reference the same underlying storage via `Arc<Mutex<..>>`.
#[derive(Debug)]
struct FileStorage {
    data: Vec<u8>,
    /// Bumped by every change to `data` through any handle, so a
    /// [`MemoryFileReader`] can refuse bytes newer than its snapshot.
    write_generation: u64,
    /// The `write_generation` that last changed each [`STAMP_BLOCK_BYTES`]
    /// block of `data`, one entry per block it holds, so a reader can name
    /// the pages written after a generation it recorded (bd-bx48n).
    block_stamps: Vec<u64>,
    /// `MemoryFile` handles on this storage that have not been dropped,
    /// counted under the VFS lock that opens take.
    open_handles: usize,
    identity_id: u64,
    wal_header_readers: u32,
    wal_header_writers: u32,
    wal_header_writers_waiting: u32,
}

impl FileStorage {
    fn with_reserved_capacity(bytes: usize) -> Result<Self> {
        let mut data = Vec::new();
        if bytes > 0 {
            data.try_reserve_exact(bytes)
                .map_err(|_| FrankenError::OutOfMemory)?;
        }
        Ok(Self {
            data,
            write_generation: 0,
            block_stamps: Vec::new(),
            open_handles: 0,
            identity_id: next_memory_identity_id(),
            wal_header_readers: 0,
            wal_header_writers: 0,
            wal_header_writers_waiting: 0,
        })
    }

    /// Record a change to `data`, which now holds its new bytes: the next
    /// generation stamps every block a range of `changed` touches and every
    /// block `data` grew by. A byte past the old end that the change filled
    /// must be in `changed`, since it shares its block with older bytes.
    fn note_write(&mut self, changed: impl IntoIterator<Item = Range<usize>>) {
        self.write_generation = self.write_generation.wrapping_add(1);
        let generation = self.write_generation;
        let len = self.data.len();
        self.block_stamps
            .resize(len.div_ceil(STAMP_BLOCK_BYTES), generation);
        for range in changed {
            let end = range.end.min(len);
            if range.start < end {
                let blocks = range.start / STAMP_BLOCK_BYTES..=(end - 1) / STAMP_BLOCK_BYTES;
                self.block_stamps[blocks].fill(generation);
            }
        }
    }
}

/// The granularity of [`FileStorage::block_stamps`]: a page of any size
/// spans whole blocks or shares one block with its neighbours, so a page
/// counts as changed when a block it touches does.
const STAMP_BLOCK_BYTES: usize = 4096;

/// A reader of one memory file's bytes that other threads can share.
///
/// bd-w4pr1.13.11.2: for a file held in process memory, it is what
/// [`VfsFile::positional_reader`]'s descriptor is for a file on disk, so
/// readers of one committed snapshot of a `:memory:` database can copy its
/// pages on threads outside the connection.
///
/// It reads the bytes the file held when it was made. Once any handle
/// writes to or truncates the file, every read fails with `BusySnapshot`,
/// never returning bytes of a later state.
#[derive(Debug, Clone)]
pub struct MemoryFileReader {
    storage: Arc<Mutex<FileStorage>>,
    /// The storage's `identity_id`, which never changes.
    identity: u64,
    generation: u64,
}

impl MemoryFileReader {
    /// Copy the bytes at `offset` into `buf`, as many as the file holds
    /// there, and return how many were copied (0 at or past its end).
    ///
    /// # Errors
    ///
    /// `BusySnapshot` once the file has changed since this reader was made.
    #[allow(clippy::significant_drop_tightening)] // the copy reads under the lock
    pub fn read_at(&self, buf: &mut [u8], offset: u64) -> Result<usize> {
        let storage = self.storage.lock().map_err(|_| lock_err())?;
        if storage.write_generation != self.generation {
            return Err(FrankenError::BusySnapshot {
                conflicting_pages: "memory file changed after its snapshot reader was made"
                    .to_owned(),
            });
        }
        let Some(available) = usize::try_from(offset)
            .ok()
            .and_then(|start| storage.data.len().checked_sub(start))
        else {
            return Ok(0);
        };
        let copied = buf.len().min(available);
        let start = storage.data.len() - available;
        buf[..copied].copy_from_slice(&storage.data[start..start + copied]);
        Ok(copied)
    }

    /// The file and the state of its bytes this reader reads.
    #[must_use]
    pub const fn version(&self) -> MemoryFileVersion {
        MemoryFileVersion {
            identity: self.identity,
            generation: self.generation,
        }
    }

    /// The pages of `page_size` bytes, numbered from 1 and ascending, that
    /// hold a byte this file changed after `since`, or that it does not hold
    /// in full. Pages wholly past its end are not listed.
    ///
    /// `None` when `since` is a version of another file, when `page_size` is
    /// 0, or when the file has changed since this reader was made: the answer
    /// always describes the bytes the reader reads. Stamps only grow, so a
    /// version is compared by generation within its file.
    #[must_use]
    pub fn pages_changed_since(
        &self,
        since: MemoryFileVersion,
        page_size: usize,
    ) -> Option<Vec<u32>> {
        let storage = self.storage.lock().ok()?;
        // A version of this file newer than the reader's means the file
        // changed since the reader was made, refused here as well.
        let file_changed = storage.write_generation != self.generation;
        if page_size == 0 || since.identity != self.identity || file_changed {
            return None;
        }
        let len = storage.data.len();
        let mut changed = Vec::new();
        for (index, start) in (0..len).step_by(page_size).enumerate() {
            let end = start.saturating_add(page_size);
            let blocks = start / STAMP_BLOCK_BYTES..=(end.min(len) - 1) / STAMP_BLOCK_BYTES;
            if end > len
                || storage.block_stamps[blocks]
                    .iter()
                    .any(|&stamp| stamp > since.generation)
            {
                changed.push(u32::try_from(index + 1).ok()?);
            }
        }
        Some(changed)
    }
}

/// One memory file at one write generation, as a [`MemoryFileReader`] names
/// it ([`MemoryFileReader::version`]), for asking later which of its pages
/// have changed since ([`MemoryFileReader::pages_changed_since`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MemoryFileVersion {
    identity: u64,
    generation: u64,
}

/// Configuration for heap growth inside [`MemoryVfs`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MemoryVfsConfig {
    /// Bytes to reserve for a newly created main database file.
    pub initial_reserve_bytes: usize,
    /// Bytes to grow allocations by when reserving additional capacity.
    pub growth_chunk_bytes: usize,
    /// Hard cap for tracked heap bytes inside this VFS.
    pub max_bytes: Option<usize>,
}

impl Default for MemoryVfsConfig {
    fn default() -> Self {
        Self {
            initial_reserve_bytes: 0,
            growth_chunk_bytes: WASM_LINEAR_MEMORY_PAGE_BYTES,
            max_bytes: None,
        }
    }
}

/// Point-in-time tracked heap usage for [`MemoryVfs`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct MemoryVfsUsageSnapshot {
    pub file_bytes: usize,
    pub file_reserved_bytes: usize,
    pub shm_bytes: usize,
    pub shm_reserved_bytes: usize,
    pub peak_reserved_bytes: usize,
    pub growth_events: u64,
    pub file_count: usize,
    pub shm_region_count: usize,
    pub initial_reserve_bytes: usize,
    pub growth_chunk_bytes: usize,
    pub max_bytes: Option<usize>,
}

impl MemoryVfsUsageSnapshot {
    #[must_use]
    pub const fn live_bytes(self) -> usize {
        self.file_bytes.saturating_add(self.shm_bytes)
    }

    #[must_use]
    pub const fn reserved_bytes(self) -> usize {
        self.file_reserved_bytes
            .saturating_add(self.shm_reserved_bytes)
    }

    #[must_use]
    pub const fn fragmentation_bytes(self) -> usize {
        self.reserved_bytes().saturating_sub(self.live_bytes())
    }
}

#[derive(Debug, Default)]
struct MemoryVfsUsageState {
    file_bytes: usize,
    file_reserved_bytes: usize,
    shm_bytes: usize,
    shm_reserved_bytes: usize,
    peak_reserved_bytes: usize,
    growth_events: u64,
}

impl MemoryVfsUsageState {
    fn total_reserved_bytes(&self) -> usize {
        self.file_reserved_bytes
            .saturating_add(self.shm_reserved_bytes)
    }

    fn refresh_peak(&mut self) {
        self.peak_reserved_bytes = self.peak_reserved_bytes.max(self.total_reserved_bytes());
    }

    fn apply_file_change(
        &mut self,
        old_len: usize,
        old_reserved: usize,
        new_len: usize,
        new_reserved: usize,
    ) {
        self.file_bytes = self
            .file_bytes
            .saturating_sub(old_len)
            .saturating_add(new_len);
        self.file_reserved_bytes = self
            .file_reserved_bytes
            .saturating_sub(old_reserved)
            .saturating_add(new_reserved);
        if new_reserved > old_reserved {
            self.growth_events = self.growth_events.saturating_add(1);
        }
        self.refresh_peak();
    }

    fn apply_shm_change(
        &mut self,
        old_len: usize,
        old_reserved: usize,
        new_len: usize,
        new_reserved: usize,
    ) {
        self.shm_bytes = self
            .shm_bytes
            .saturating_sub(old_len)
            .saturating_add(new_len);
        self.shm_reserved_bytes = self
            .shm_reserved_bytes
            .saturating_sub(old_reserved)
            .saturating_add(new_reserved);
        if new_reserved > old_reserved {
            self.growth_events = self.growth_events.saturating_add(1);
        }
        self.refresh_peak();
    }
}

/// Shared state for the entire memory VFS.
#[derive(Debug)]
struct MemoryVfsInner {
    files: HashMap<PathBuf, Arc<Mutex<FileStorage>>>,
    shm: HashMap<PathBuf, Arc<Mutex<MemoryShmInfo>>>,
    next_temp_id: u64,
    namespace_id: u64,
    config: MemoryVfsConfig,
    usage: MemoryVfsUsageState,
}

// ---------------------------------------------------------------------------
// SHM table — in-process SHM region + lock coordination for MemoryVfs
// ---------------------------------------------------------------------------

#[derive(Debug, Default)]
struct ShmSlotState {
    shared_holders: HashMap<u64, u32>,
    exclusive_owner: Option<u64>,
}

#[derive(Debug)]
struct MemoryShmInfo {
    regions: HashMap<u32, ShmRegion>,
    slots: Vec<ShmSlotState>,
    owner_refs: HashMap<u64, u32>,
}

impl MemoryShmInfo {
    fn new() -> Self {
        // Slots 0..WAL_TOTAL_LOCKS are the legacy WAL lock slots.
        // Slot WAL_TOTAL_LOCKS is reserved (deadman switch in C SQLite).
        let slot_count =
            usize::try_from(WAL_TOTAL_LOCKS.saturating_add(1)).expect("WAL lock count fits usize");
        Self {
            regions: HashMap::new(),
            slots: std::iter::repeat_with(ShmSlotState::default)
                .take(slot_count)
                .collect(),
            owner_refs: HashMap::new(),
        }
    }
}

static SHM_OWNER_SEQ: AtomicU64 = AtomicU64::new(1);
static MEMORY_IDENTITY_SEQ: AtomicU64 = AtomicU64::new(1);

fn next_shm_owner_id() -> u64 {
    SHM_OWNER_SEQ.fetch_add(1, Ordering::Relaxed)
}

fn next_memory_identity_id() -> u64 {
    MEMORY_IDENTITY_SEQ.fetch_add(1, Ordering::Relaxed)
}

fn sqlite_shm_path(path: &Path) -> PathBuf {
    let mut shm = OsString::from(path.as_os_str());
    shm.push("-shm");
    PathBuf::from(shm)
}

/// An in-memory VFS for testing and in-memory databases.
///
/// All files are stored in memory with no persistence. Multiple connections
/// can share the same `MemoryVfs` instance to access the same files.
#[derive(Debug, Clone)]
pub struct MemoryVfs {
    inner: Arc<Mutex<MemoryVfsInner>>,
    /// Made by [`Self::for_shared_database`].
    shared_database: bool,
}

impl Default for MemoryVfs {
    fn default() -> Self {
        Self::new_with_config(MemoryVfsConfig::default())
    }
}

impl MemoryVfs {
    /// Create a new empty in-memory VFS.
    pub fn new() -> Self {
        Self::default()
    }

    /// Create a new empty in-memory VFS with explicit growth limits.
    pub fn new_with_config(config: MemoryVfsConfig) -> Self {
        Self {
            inner: Arc::new(Mutex::new(MemoryVfsInner {
                files: HashMap::new(),
                shm: HashMap::new(),
                next_temp_id: 0,
                namespace_id: next_memory_identity_id(),
                config,
                usage: MemoryVfsUsageState::default(),
            })),
            shared_database: false,
        }
    }

    /// Create an empty in-memory VFS for a database that several connections
    /// open at once.
    ///
    /// [`Vfs::is_memory`] is `false` here. The pager's shortcuts for memory
    /// rest on one connection having the database to itself; without them it
    /// treats this database as a file, with a WAL and snapshots. Paths are
    /// plain names, whatever the current directory is.
    pub fn for_shared_database(config: MemoryVfsConfig) -> Self {
        Self {
            shared_database: true,
            ..Self::new_with_config(config)
        }
    }

    /// Return the configured growth policy.
    pub fn config(&self) -> Result<MemoryVfsConfig> {
        Ok(self.inner.lock().map_err(|_| lock_err())?.config)
    }

    /// Snapshot tracked heap usage.
    pub fn usage_snapshot(&self) -> Result<MemoryVfsUsageSnapshot> {
        let inner = self.inner.lock().map_err(|_| lock_err())?;
        Ok(MemoryVfsUsageSnapshot {
            file_bytes: inner.usage.file_bytes,
            file_reserved_bytes: inner.usage.file_reserved_bytes,
            shm_bytes: inner.usage.shm_bytes,
            shm_reserved_bytes: inner.usage.shm_reserved_bytes,
            peak_reserved_bytes: inner.usage.peak_reserved_bytes,
            growth_events: inner.usage.growth_events,
            file_count: inner.files.len(),
            shm_region_count: inner.shm.values().fold(0, |count, info_arc| {
                count.saturating_add(info_arc.lock().map_or(0, |info| info.regions.len()))
            }),
            initial_reserve_bytes: inner.config.initial_reserve_bytes,
            growth_chunk_bytes: inner.config.growth_chunk_bytes,
            max_bytes: inner.config.max_bytes,
        })
    }
}

fn lock_err() -> FrankenError {
    FrankenError::internal("MemoryVfs lock poisoned")
}

fn checkpoint_or_abort(cx: &Cx) -> Result<()> {
    cx.checkpoint().map_err(|_| FrankenError::Abort)
}

fn u64_to_usize(value: u64, what: &str) -> Result<usize> {
    usize::try_from(value).map_err(|_| FrankenError::OutOfRange {
        what: what.to_string(),
        value: value.to_string(),
    })
}

fn checked_memory_io_range(offset: u64, len: usize, what: &str) -> Result<(usize, usize)> {
    let offset = u64_to_usize(offset, what)?;
    let end = offset
        .checked_add(len)
        .ok_or_else(|| FrankenError::OutOfRange {
            what: format!("{what} + length"),
            value: format!("{offset}+{len}"),
        })?;
    Ok((offset, end))
}

fn round_up_to_chunk(required: usize, chunk: usize) -> usize {
    if chunk <= 1 {
        return required;
    }
    let remainder = required % chunk;
    if remainder == 0 {
        required
    } else {
        required.saturating_add(chunk - remainder)
    }
}

fn next_growth_target(
    current_reserved: usize,
    required_len: usize,
    initial_reserve_bytes: usize,
    growth_chunk_bytes: usize,
) -> usize {
    let chunk = growth_chunk_bytes.max(1);
    let rounded_required = round_up_to_chunk(required_len, chunk);
    let doubled = current_reserved.saturating_mul(2).max(chunk);
    rounded_required.max(doubled).max(initial_reserve_bytes)
}

fn ensure_total_reserved_within_limit(
    usage: &MemoryVfsUsageState,
    current_reserved: usize,
    proposed_reserved: usize,
    max_bytes: Option<usize>,
) -> Result<()> {
    let Some(max_bytes) = max_bytes else {
        return Ok(());
    };
    let total_without_current = usage
        .total_reserved_bytes()
        .saturating_sub(current_reserved);
    let proposed_total = total_without_current.saturating_add(proposed_reserved);
    if proposed_total > max_bytes {
        return Err(FrankenError::OutOfMemory);
    }
    Ok(())
}

fn shm_region_accounting(info: &MemoryShmInfo) -> (usize, usize) {
    info.regions
        .values()
        .fold((0, 0), |(live, reserved), region| {
            match region.heap_len_and_capacity() {
                Some((len, cap)) => (live.saturating_add(len), reserved.saturating_add(cap)),
                None => (live, reserved),
            }
        })
}

impl Vfs for MemoryVfs {
    type File = MemoryFile;

    fn name(&self) -> &'static str {
        "memory"
    }

    #[allow(clippy::significant_drop_tightening)]
    fn open(
        &self,
        cx: &Cx,
        path: Option<&Path>,
        flags: VfsOpenFlags,
    ) -> Result<(Self::File, VfsOpenFlags)> {
        checkpoint_or_abort(cx)?;
        let mut inner = self.inner.lock().map_err(|_| lock_err())?;

        let is_anonymous_temp = path.is_none();
        let resolved_path = if let Some(p) = path {
            p.to_path_buf()
        } else {
            // Named callers share this namespace and can occupy a generated
            // name. Never borrow their storage for a delete-on-close handle.
            // Selection and insertion stay under the same namespace mutex.
            loop {
                checkpoint_or_abort(cx)?;
                let id = inner.next_temp_id;
                inner.next_temp_id = id.checked_add(1).ok_or_else(|| FrankenError::OutOfRange {
                    what: "memory VFS temporary file sequence".to_owned(),
                    value: id.to_string(),
                })?;
                let candidate = PathBuf::from(format!("__temp_{id}__"));
                if !inner.files.contains_key(&candidate) {
                    break candidate;
                }
            }
        };

        let is_create = is_anonymous_temp || flags.contains(VfsOpenFlags::CREATE);
        // Access belongs to this open, not to the shared storage's creator.
        // CREATE (including anonymous scratch) requires a writable handle.
        let read_only = !is_create && !flags.contains(VfsOpenFlags::READWRITE);
        let storage = if let Some(existing) = inner.files.get(&resolved_path) {
            // EXCLUSIVE is a create-new condition, not a writer lock. Refuse
            // before constructing a handle or installing cleanup obligations.
            if is_create && flags.contains(VfsOpenFlags::EXCLUSIVE) {
                return Err(FrankenError::CannotOpen {
                    path: resolved_path,
                });
            }
            Arc::clone(existing)
        } else if is_create {
            let initial_reserve_bytes = if flags.contains(VfsOpenFlags::MAIN_DB)
                && !flags.contains(VfsOpenFlags::TEMP_DB)
            {
                inner.config.initial_reserve_bytes
            } else {
                0
            };
            ensure_total_reserved_within_limit(
                &inner.usage,
                0,
                initial_reserve_bytes,
                inner.config.max_bytes,
            )?;
            let storage = Arc::new(Mutex::new(FileStorage::with_reserved_capacity(
                initial_reserve_bytes,
            )?));
            inner
                .files
                .insert(resolved_path.clone(), Arc::clone(&storage));
            inner
                .usage
                .apply_file_change(0, 0, 0, initial_reserve_bytes);
            storage
        } else {
            return Err(FrankenError::CannotOpen {
                path: resolved_path,
            });
        };
        // Nothing below can fail: the handle built from it is dropped once.
        storage.lock().map_err(|_| lock_err())?.open_handles += 1;

        drop(inner);

        let shm_owner_id = next_shm_owner_id();
        let shm_path = sqlite_shm_path(&resolved_path);

        let file = MemoryFile {
            path: resolved_path,
            storage,
            read_only,
            lock_level: LockLevel::None,
            external_shared_snapshot_prior_level: None,
            external_wal_append_prior_level: None,
            external_maintenance_attempt: None,
            // SQLite temp opens pass a null path and expect delete-on-close semantics.
            delete_on_close: flags.contains(VfsOpenFlags::DELETEONCLOSE) || is_anonymous_temp,
            vfs: Arc::clone(&self.inner),
            shm_owner_id,
            shm_path,
            shm_info: None,
            shm_dms_claim: false,
            first_attach_dms: MemoryFirstAttachDms::Idle,
        };

        let mut out_flags = flags;
        out_flags.remove(VfsOpenFlags::READONLY | VfsOpenFlags::READWRITE);
        out_flags.insert(if read_only {
            VfsOpenFlags::READONLY
        } else {
            VfsOpenFlags::READWRITE
        });

        Ok((file, out_flags))
    }

    fn delete(&self, _cx: &Cx, path: &Path, _sync_dir: bool) -> Result<()> {
        let mut inner = self.inner.lock().map_err(|_| lock_err())?;
        if let Some(storage) = inner.files.remove(path) {
            let storage = storage.lock().map_err(|_| lock_err())?;
            inner
                .usage
                .apply_file_change(storage.data.len(), storage.data.capacity(), 0, 0);
        }
        // `xDelete` may target either the main database path or the explicit
        // `*-shm` sidecar. Clear both the exact path and the derived SHM sidecar
        // key so delete/recreate cycles do not inherit stale SHM regions/locks.
        for shm_path in [path.to_path_buf(), sqlite_shm_path(path)] {
            if let Some(info_arc) = inner.shm.remove(&shm_path) {
                let info = info_arc.lock().map_err(|_| lock_err())?;
                let (live_bytes, reserved_bytes) = shm_region_accounting(&info);
                inner
                    .usage
                    .apply_shm_change(live_bytes, reserved_bytes, 0, 0);
            }
        }
        Ok(())
    }

    fn access(&self, _cx: &Cx, path: &Path, _flags: AccessFlags) -> Result<bool> {
        Ok(self
            .inner
            .lock()
            .map_err(|_| lock_err())?
            .files
            .contains_key(path))
    }

    fn path_entry_exists(&self, cx: &Cx, path: &Path) -> Result<bool> {
        self.access(cx, path, AccessFlags::EXISTS)
    }

    fn full_pathname(&self, _cx: &Cx, path: &Path) -> Result<PathBuf> {
        #[cfg(target_arch = "wasm32")]
        {
            // Browser WASM has no ambient current directory. MemoryVfs paths
            // are opaque, deterministic virtual keys, so preserve them exactly.
            Ok(path.to_path_buf())
        }
        #[cfg(not(target_arch = "wasm32"))]
        {
            if self.shared_database || path.is_absolute() {
                Ok(path.to_path_buf())
            } else {
                Ok(env::current_dir()?.join(path))
            }
        }
    }

    fn is_memory(&self) -> bool {
        !self.shared_database
    }
}

/// A file handle in the memory VFS.
///
/// Reads and writes operate on a shared `Vec<u8>` protected by a mutex.
#[derive(Debug, Clone, Copy)]
struct MemoryExternalMaintenanceAttempt {
    prior_lock_level: LockLevel,
    wal_mode: bool,
    acquired_wal_write: bool,
    acquired_wal_checkpoint: bool,
}

impl MemoryExternalMaintenanceAttempt {
    const fn new(prior_lock_level: LockLevel, wal_mode: bool) -> Self {
        Self {
            prior_lock_level,
            wal_mode,
            acquired_wal_write: false,
            acquired_wal_checkpoint: false,
        }
    }

    fn acquired_slot(self, slot: u32) -> Result<bool> {
        match slot {
            WAL_WRITE_LOCK => Ok(self.acquired_wal_write),
            WAL_CKPT_LOCK => Ok(self.acquired_wal_checkpoint),
            _ => Err(FrankenError::internal(format!(
                "invalid MemoryVfs maintenance WAL slot {slot}"
            ))),
        }
    }

    fn set_acquired_slot(&mut self, slot: u32, acquired: bool) -> Result<()> {
        match slot {
            WAL_WRITE_LOCK => self.acquired_wal_write = acquired,
            WAL_CKPT_LOCK => self.acquired_wal_checkpoint = acquired,
            _ => {
                return Err(FrankenError::internal(format!(
                    "invalid MemoryVfs maintenance WAL slot {slot}"
                )));
            }
        }
        Ok(())
    }

    const fn has_acquired_wal_slot(self) -> bool {
        self.acquired_wal_write || self.acquired_wal_checkpoint
    }
}

#[derive(Debug)]
pub struct MemoryFile {
    path: PathBuf,
    storage: Arc<Mutex<FileStorage>>,
    read_only: bool,
    lock_level: LockLevel,
    external_shared_snapshot_prior_level: Option<LockLevel>,
    external_wal_append_prior_level: Option<LockLevel>,
    external_maintenance_attempt: Option<MemoryExternalMaintenanceAttempt>,
    delete_on_close: bool,
    vfs: Arc<Mutex<MemoryVfsInner>>,
    shm_owner_id: u64,
    shm_path: PathBuf,
    shm_info: Option<Arc<Mutex<MemoryShmInfo>>>,
    /// bd-ioq6x: this attachment's SHARED claim on the reserved DMS slot of
    /// the in-process SHM table (the analogue of stock's dead-man switch).
    shm_dms_claim: bool,
    /// bd-ioq6x: the first-attach EXCLUSIVE try on that slot.
    first_attach_dms: MemoryFirstAttachDms,
}

/// bd-ioq6x: a memory handle's part in the first-attach EXCLUSIVE try.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum MemoryFirstAttachDms {
    Idle,
    Requested,
    Held,
}

impl MemoryFile {
    /// bd-ioq6x: the in-process analogue of the unix `-shm` dead-man-switch
    /// claim. Every attachment holds the reserved DMS slot SHARED; a
    /// requested first attach takes it EXCLUSIVE when the slot is empty (no
    /// other handle of this VFS is attached). While another handle holds it
    /// EXCLUSIVE an attach is refused with `Busy`, as the unix DMS refuses;
    /// the caller's busy handling retries after the downgrade.
    fn retain_shm_dms_claim(&mut self, info: &Arc<Mutex<MemoryShmInfo>>) -> Result<()> {
        if self.shm_dms_claim {
            return Ok(());
        }
        let dms = usize::try_from(WAL_TOTAL_LOCKS).expect("DMS slot fits usize");
        let mut guard = info.lock().map_err(|_| lock_err())?;
        let slot = &mut guard.slots[dms];
        if slot
            .exclusive_owner
            .is_some_and(|owner| owner != self.shm_owner_id)
        {
            return Err(FrankenError::Busy);
        }
        if self.first_attach_dms == MemoryFirstAttachDms::Requested {
            self.first_attach_dms = MemoryFirstAttachDms::Idle;
            if slot.exclusive_owner.is_none() && slot.shared_holders.is_empty() {
                slot.exclusive_owner = Some(self.shm_owner_id);
                self.first_attach_dms = MemoryFirstAttachDms::Held;
            }
        }
        slot.shared_holders.insert(self.shm_owner_id, 1);
        self.shm_dms_claim = true;
        Ok(())
    }

    fn ensure_writable(&self) -> Result<()> {
        if self.read_only {
            Err(FrankenError::ReadOnly)
        } else {
            Ok(())
        }
    }

    fn write_into_storage(
        inner: &mut MemoryVfsInner,
        storage: &mut FileStorage,
        buf: &[u8],
        offset: u64,
    ) -> Result<()> {
        if buf.is_empty() {
            return Ok(());
        }

        let (offset, end) = checked_memory_io_range(offset, buf.len(), "write offset")?;

        let old_len = storage.data.len();
        let old_reserved = storage.data.capacity();
        if end > old_reserved {
            let proposed_reserved = next_growth_target(
                old_reserved,
                end,
                inner.config.initial_reserve_bytes,
                inner.config.growth_chunk_bytes,
            );
            ensure_total_reserved_within_limit(
                &inner.usage,
                old_reserved,
                proposed_reserved,
                inner.config.max_bytes,
            )?;
            // Vec reserves additional elements relative to LEN, not capacity.
            // Using old_reserved here can under-reserve when spare capacity
            // exists, leaving resize/extend to grow infallibly past the budget
            // we just checked. Reserve the entire target before changing data.
            storage
                .data
                .try_reserve_exact(proposed_reserved.saturating_sub(old_len))
                .map_err(|_| FrankenError::OutOfMemory)?;
        }

        if offset == storage.data.len() {
            // Fast path: appending exactly at the end. Skips zero-initialization.
            storage.data.extend_from_slice(buf);
        } else {
            if end > storage.data.len() {
                storage.data.resize(end, 0);
            }

            storage.data[offset..end].copy_from_slice(buf);
        }
        // A write past the end also zero-filled the gap from the old end.
        storage.note_write(std::iter::once(offset.min(old_len)..end));

        inner.usage.apply_file_change(
            old_len,
            old_reserved,
            storage.data.len(),
            storage.data.capacity(),
        );
        Ok(())
    }

    fn ensure_shm_info(&mut self) -> Result<Arc<Mutex<MemoryShmInfo>>> {
        if let Some(info) = &self.shm_info {
            let info = Arc::clone(info);
            self.retain_shm_dms_claim(&info)?;
            return Ok(info);
        }

        let info = {
            let mut inner = self.vfs.lock().map_err(|_| lock_err())?;
            let info_arc = Arc::clone(
                inner
                    .shm
                    .entry(self.shm_path.clone())
                    .or_insert_with(|| Arc::new(Mutex::new(MemoryShmInfo::new()))),
            );

            {
                let mut guard = info_arc.lock().map_err(|_| lock_err())?;
                *guard.owner_refs.entry(self.shm_owner_id).or_insert(0) += 1;
            }
            info_arc
        };

        self.shm_info = Some(Arc::clone(&info));
        self.retain_shm_dms_claim(&info)?;
        Ok(info)
    }

    fn release_shm_owner_state(&mut self, delete: bool) -> Result<()> {
        let Some(info_arc) = self.shm_info.as_ref().map(Arc::clone) else {
            return Ok(());
        };

        let mut inner = self.vfs.lock().map_err(|_| lock_err())?;
        let orphaned_accounting = {
            let mut info = info_arc.lock().map_err(|_| lock_err())?;

            for slot_state in &mut info.slots {
                if slot_state.exclusive_owner == Some(self.shm_owner_id) {
                    slot_state.exclusive_owner = None;
                }
                slot_state.shared_holders.remove(&self.shm_owner_id);
            }

            if let Some(count) = info.owner_refs.get_mut(&self.shm_owner_id) {
                if *count > 1 {
                    *count -= 1;
                } else {
                    info.owner_refs.remove(&self.shm_owner_id);
                }
            }

            info.owner_refs
                .is_empty()
                .then(|| shm_region_accounting(&info))
        };

        let still_names_this_generation = inner
            .shm
            .get(&self.shm_path)
            .is_some_and(|mapped| Arc::ptr_eq(mapped, &info_arc));
        if let Some((live_bytes, reserved_bytes)) = orphaned_accounting {
            if still_names_this_generation {
                inner.shm.remove(&self.shm_path);
                inner
                    .usage
                    .apply_shm_change(live_bytes, reserved_bytes, 0, 0);
            }
        } else if delete && still_names_this_generation {
            // Match SQLite's xShmUnmap(deleteFlag): the shared backing only
            // disappears when the last reference goes away.
            debug_assert!(inner.shm.contains_key(&self.shm_path));
        }

        // Publish terminal cleanup only after every fallible lock acquisition
        // and all owner/accounting updates succeed. A failed attempt retains
        // the exact SHM generation so a caller that retains the handle can
        // retry.
        self.shm_info = None;
        self.shm_dms_claim = false;
        self.first_attach_dms = MemoryFirstAttachDms::Idle;
        Ok(())
    }

    fn remove_delete_on_close_storage(&mut self) -> Result<()> {
        if !self.delete_on_close {
            return Ok(());
        }

        let mut inner = self.vfs.lock().map_err(|_| lock_err())?;
        let still_names_this_file = inner
            .files
            .get(&self.path)
            .is_some_and(|storage| Arc::ptr_eq(storage, &self.storage));
        if still_names_this_file && let Some(storage) = inner.files.remove(&self.path) {
            let storage = storage.lock().map_err(|_| lock_err())?;
            inner
                .usage
                .apply_file_change(storage.data.len(), storage.data.capacity(), 0, 0);
        }
        self.delete_on_close = false;
        Ok(())
    }

    fn validate_shm_request(offset: u32, n: u32) -> Result<()> {
        if n == 0 {
            return Err(FrankenError::LockFailed {
                detail: "shm_lock called with n=0".to_string(),
            });
        }
        let Some(end) = offset.checked_add(n) else {
            return Err(FrankenError::LockFailed {
                detail: "shm_lock range overflow".to_string(),
            });
        };
        if end > WAL_TOTAL_LOCKS {
            return Err(FrankenError::LockFailed {
                detail: format!("shm_lock range {offset}..{end} exceeds WAL lock table"),
            });
        }
        Ok(())
    }

    fn acquire_shm_shared_slot(&self, info: &mut MemoryShmInfo, slot: u32) -> Result<()> {
        let slot_idx = usize::try_from(slot).map_err(|_| FrankenError::LockFailed {
            detail: format!("invalid SHM slot {slot}"),
        })?;
        let slot_state = info
            .slots
            .get_mut(slot_idx)
            .ok_or_else(|| FrankenError::LockFailed {
                detail: format!("invalid SHM slot {slot}"),
            })?;

        if let Some(owner) = slot_state.exclusive_owner {
            if owner != self.shm_owner_id {
                return Err(FrankenError::Busy);
            }
            return Ok(());
        }

        let holder_count = slot_state
            .shared_holders
            .entry(self.shm_owner_id)
            .or_insert(0);
        *holder_count = holder_count
            .checked_add(1)
            .ok_or_else(|| FrankenError::LockFailed {
                detail: format!("shared SHM lock reference count exhausted for slot {slot}"),
            })?;
        Ok(())
    }

    fn release_shm_shared_slot(&self, info: &mut MemoryShmInfo, slot: u32) -> Result<()> {
        let slot_idx = usize::try_from(slot).map_err(|_| FrankenError::LockFailed {
            detail: format!("invalid SHM slot {slot}"),
        })?;
        let slot_state = info
            .slots
            .get_mut(slot_idx)
            .ok_or_else(|| FrankenError::LockFailed {
                detail: format!("invalid SHM slot {slot}"),
            })?;

        let Some(holder_count) = slot_state.shared_holders.get_mut(&self.shm_owner_id) else {
            return Err(FrankenError::LockFailed {
                detail: format!(
                    "owner {} does not hold shared slot {slot}",
                    self.shm_owner_id
                ),
            });
        };

        if *holder_count > 1 {
            *holder_count -= 1;
        } else {
            slot_state.shared_holders.remove(&self.shm_owner_id);
        }
        Ok(())
    }

    fn acquire_shm_exclusive_slot(&self, info: &mut MemoryShmInfo, slot: u32) -> Result<()> {
        let slot_idx = usize::try_from(slot).map_err(|_| FrankenError::LockFailed {
            detail: format!("invalid SHM slot {slot}"),
        })?;
        let slot_state = info
            .slots
            .get_mut(slot_idx)
            .ok_or_else(|| FrankenError::LockFailed {
                detail: format!("invalid SHM slot {slot}"),
            })?;

        if slot_state.exclusive_owner == Some(self.shm_owner_id) {
            return Ok(());
        }
        if slot_state.exclusive_owner.is_some() {
            return Err(FrankenError::Busy);
        }

        let shared_from_others = slot_state
            .shared_holders
            .iter()
            .any(|(owner, count)| *owner != self.shm_owner_id && *count > 0);
        if shared_from_others {
            return Err(FrankenError::Busy);
        }

        // Exclusive lock does NOT clear any shared lock held by this owner,
        // allowing it to be downgraded properly later.
        slot_state.exclusive_owner = Some(self.shm_owner_id);
        Ok(())
    }

    fn release_shm_exclusive_slot(&self, info: &mut MemoryShmInfo, slot: u32) -> Result<()> {
        let slot_idx = usize::try_from(slot).map_err(|_| FrankenError::LockFailed {
            detail: format!("invalid SHM slot {slot}"),
        })?;
        let slot_state = info
            .slots
            .get_mut(slot_idx)
            .ok_or_else(|| FrankenError::LockFailed {
                detail: format!("invalid SHM slot {slot}"),
            })?;

        if slot_state.exclusive_owner != Some(self.shm_owner_id) {
            return Err(FrankenError::LockFailed {
                detail: format!(
                    "owner {} does not hold exclusive slot {slot}",
                    self.shm_owner_id
                ),
            });
        }

        slot_state.exclusive_owner = None;
        Ok(())
    }

    fn restore_external_lock_level(&mut self, cx: &Cx, prior_level: LockLevel) -> Result<()> {
        match self.lock_level.cmp(&prior_level) {
            std::cmp::Ordering::Greater => self.unlock(cx, prior_level),
            std::cmp::Ordering::Less => self.lock(cx, prior_level),
            std::cmp::Ordering::Equal => Ok(()),
        }
    }

    fn acquire_external_maintenance_wal_slot(&mut self, cx: &Cx, slot: u32) -> Result<()> {
        checkpoint_or_abort(cx)?;
        let shm_info = self.ensure_shm_info()?;
        let mut info = shm_info.lock().map_err(|_| lock_err())?;
        let slot_idx = usize::try_from(slot).map_err(|_| FrankenError::LockFailed {
            detail: format!("invalid SHM slot {slot}"),
        })?;
        let already_owned = info
            .slots
            .get(slot_idx)
            .ok_or_else(|| FrankenError::LockFailed {
                detail: format!("invalid SHM slot {slot}"),
            })?
            .exclusive_owner
            == Some(self.shm_owner_id);

        if !already_owned {
            self.external_maintenance_attempt
                .as_mut()
                .ok_or_else(|| {
                    FrankenError::internal(
                        "MemoryVfs maintenance WAL acquisition has no attempt marker",
                    )
                })?
                .set_acquired_slot(slot, true)?;
        }

        let result = self.acquire_shm_exclusive_slot(&mut info, slot);
        if result.is_err() && !already_owned {
            self.external_maintenance_attempt
                .as_mut()
                .ok_or_else(|| {
                    FrankenError::internal(
                        "MemoryVfs maintenance WAL acquisition lost its attempt marker",
                    )
                })?
                .set_acquired_slot(slot, false)?;
        }
        result
    }

    fn release_external_maintenance_wal_slot(&mut self, cx: &Cx, slot: u32) -> Result<()> {
        checkpoint_or_abort(cx)?;
        let shm_info = self.ensure_shm_info()?;
        let mut info = shm_info.lock().map_err(|_| lock_err())?;
        self.release_shm_exclusive_slot(&mut info, slot)
    }
}

impl Drop for MemoryFile {
    fn drop(&mut self) {
        // `VfsFile::close` is explicit because native backends can report I/O
        // failures, but Rust callers are not required to invoke it before a
        // handle leaves scope. Never strand WAL-index ownership or SHM locks
        // in that common path. Drop cannot return an error, so cleanup is
        // deliberately best-effort and non-panicking.
        self.lock_level = LockLevel::None;
        let _ = self.release_shm_owner_state(self.delete_on_close);
        let _ = self.remove_delete_on_close_storage();
        let mut storage = self
            .storage
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        storage.open_handles = storage.open_handles.saturating_sub(1);
    }
}

impl VfsFile for MemoryFile {
    fn wal_reader_mark_exclusive_acquire(&mut self, _: &Cx, _: u32) -> Result<()> {
        Err(FrankenError::Unsupported)
    }

    fn close(&mut self, cx: &Cx) -> Result<()> {
        self.restore_external_wal_append_attempt(cx)?;
        self.restore_external_shared_snapshot_attempt(cx)?;
        // Release any file locks.
        self.unlock(cx, LockLevel::None)?;

        self.release_shm_owner_state(self.delete_on_close)?;
        self.external_shared_snapshot_prior_level = None;
        self.external_maintenance_attempt = None;
        self.remove_delete_on_close_storage()?;
        Ok(())
    }

    fn file_identity(&self) -> Result<Option<FileIdentity>> {
        // Cloned VFS handles share monotonic process-local namespace/object
        // tokens, while independent VFS instances and delete/recreate cycles
        // receive fresh tokens. Unlike pointer-derived identities, these
        // cannot alias after allocator address reuse. They remain strictly
        // in-process coordination values.
        let namespace = self.vfs.lock().map_err(|_| lock_err())?.namespace_id;
        let object = self.storage.lock().map_err(|_| lock_err())?.identity_id;
        Ok(Some(FileIdentity::from_memory_parts(namespace, object)))
    }

    /// Offered only while this is the file's one open handle (bd-w4pr1.13.11.2),
    /// so no other handle can have changed the bytes since the caller's
    /// snapshot. Opens count their handle under the VFS lock held here.
    /// Readers are not handles: they never write.
    #[allow(clippy::significant_drop_tightening)] // both locks span the check
    fn memory_reader(&self) -> Option<MemoryFileReader> {
        let _opens = self.vfs.lock().ok()?;
        let storage = self.storage.lock().ok()?;
        (storage.open_handles == 1).then(|| MemoryFileReader {
            storage: Arc::clone(&self.storage),
            identity: storage.identity_id,
            generation: storage.write_generation,
        })
    }

    // The in-memory backend completes synchronously, but `VfsFile` requires a
    // lazy future; the `async` with no awaits is deliberate.
    #[allow(clippy::unused_async_trait_impl)]
    async fn read(&self, cx: &Cx, buf: &mut [u8], offset: u64) -> Result<usize> {
        checkpoint_or_abort(cx)?;
        let storage = self.storage.lock().map_err(|_| lock_err())?;

        let (offset, _) = checked_memory_io_range(offset, buf.len(), "read offset")?;
        let file_len = storage.data.len();

        if offset >= file_len {
            drop(storage);
            buf.fill(0);
            return Ok(0);
        }

        let available = file_len - offset;
        let to_read = buf.len().min(available);
        buf[..to_read].copy_from_slice(&storage.data[offset..offset + to_read]);
        drop(storage);

        // Zero-fill the rest if short read.
        if to_read < buf.len() {
            buf[to_read..].fill(0);
        }

        Ok(to_read)
    }

    #[allow(clippy::significant_drop_tightening)]
    #[allow(clippy::unused_async_trait_impl)] // lazy future required by the trait; body is synchronous
    async fn write(&self, cx: &Cx, buf: &[u8], offset: u64) -> Result<()> {
        checkpoint_or_abort(cx)?;
        self.ensure_writable()?;
        let mut inner = self.vfs.lock().map_err(|_| lock_err())?;
        let mut storage = self.storage.lock().map_err(|_| lock_err())?;
        Self::write_into_storage(&mut inner, &mut storage, buf, offset)
    }

    #[allow(clippy::significant_drop_tightening)]
    #[allow(clippy::unused_async_trait_impl)] // lazy future required by the trait; body is synchronous
    async fn write_tracked(
        &self,
        cx: &Cx,
        buf: &[u8],
        offset: u64,
        completion: VfsWriteCompletion,
    ) -> Result<()> {
        let result = (|| {
            checkpoint_or_abort(cx)?;
            // Refusal must still terminate the completion token below.
            self.ensure_writable()?;
            let mut inner = self.vfs.lock().map_err(|_| lock_err())?;
            let mut storage = self.storage.lock().map_err(|_| lock_err())?;
            Self::write_into_storage(&mut inner, &mut storage, buf, offset)
        })();
        if result.is_ok() {
            completion.complete_success();
        } else {
            completion.complete_error();
        }
        result
    }

    #[allow(clippy::significant_drop_tightening)]
    #[allow(clippy::unused_async_trait_impl)] // lazy future required by the trait; body is synchronous
    async fn write_page_batch(&self, cx: &Cx, writes: &[(u64, &[u8])]) -> Result<()> {
        checkpoint_or_abort(cx)?;
        self.ensure_writable()?;
        if writes.is_empty() {
            return Ok(());
        }
        let mut inner = self.vfs.lock().map_err(|_| lock_err())?;
        let mut storage = self.storage.lock().map_err(|_| lock_err())?;

        if writes.len() == 1 {
            let (offset, data) = writes[0];
            return Self::write_into_storage(&mut inner, &mut storage, data, offset);
        }

        let mut normalized_writes = Vec::with_capacity(writes.len());
        let mut required_len = storage.data.len();
        for &(offset, data) in writes {
            if data.is_empty() {
                continue;
            }
            let (offset, end) = checked_memory_io_range(offset, data.len(), "write offset")?;
            required_len = required_len.max(end);
            normalized_writes.push((offset, data));
        }

        if normalized_writes.is_empty() {
            return Ok(());
        }

        let old_len = storage.data.len();
        let old_reserved = storage.data.capacity();
        if required_len > old_reserved {
            let proposed_reserved = next_growth_target(
                old_reserved,
                required_len,
                inner.config.initial_reserve_bytes,
                inner.config.growth_chunk_bytes,
            );
            ensure_total_reserved_within_limit(
                &inner.usage,
                old_reserved,
                proposed_reserved,
                inner.config.max_bytes,
            )?;
            // As in write_into_storage, additional capacity is measured from
            // the current length. The whole batch must reserve its approved
            // target fallibly before resize or the first byte is overwritten.
            storage
                .data
                .try_reserve_exact(proposed_reserved.saturating_sub(old_len))
                .map_err(|_| FrankenError::OutOfMemory)?;
        }

        if required_len > storage.data.len() {
            storage.data.resize(required_len, 0);
        }

        for &(offset, data) in &normalized_writes {
            let end = offset + data.len();
            if end == storage.data.len() && offset == storage.data.len() - data.len() {
                storage.data[offset..].copy_from_slice(data);
            } else {
                storage.data[offset..end].copy_from_slice(data);
            }
        }
        // Growth zero-filled everything from the old end that no write covered.
        storage.note_write(
            normalized_writes
                .iter()
                .map(|&(offset, data)| offset..offset + data.len())
                .chain(std::iter::once(old_len..required_len)),
        );
        inner.usage.apply_file_change(
            old_len,
            old_reserved,
            storage.data.len(),
            storage.data.capacity(),
        );
        Ok(())
    }

    fn truncate(&mut self, _cx: &Cx, size: u64) -> Result<()> {
        self.ensure_writable()?;
        let new_len = u64_to_usize(size, "truncate size")?;
        let mut inner = self.vfs.lock().map_err(|_| lock_err())?;
        let mut storage = self.storage.lock().map_err(|_| lock_err())?;
        let old_len = storage.data.len();
        let old_reserved = storage.data.capacity();
        if new_len > old_len {
            // Grow to the requested EOF through the same fallible, budgeted
            // zero-fill path as a write beyond the end of the file.
            return Self::write_into_storage(&mut inner, &mut storage, &[0], size - 1);
        }
        if new_len < old_len {
            storage.data.truncate(new_len);
            // No byte left changed. A page the cut leaves partial is one the
            // file no longer holds in full, which a reader reports anyway.
            storage.note_write([]);

            // Opportunistically shrink allocation if we've truncated significantly.
            if storage.data.capacity() > 1024 && new_len < storage.data.capacity() / 2 {
                storage.data.shrink_to_fit();
            }
        }
        inner.usage.apply_file_change(
            old_len,
            old_reserved,
            storage.data.len(),
            storage.data.capacity(),
        );
        drop(storage);
        Ok(())
    }

    fn sync(&mut self, _cx: &Cx, _flags: SyncFlags) -> Result<()> {
        Ok(())
    }

    fn file_size(&self, _cx: &Cx) -> Result<u64> {
        Ok(self.storage.lock().map_err(|_| lock_err())?.data.len() as u64)
    }

    fn lock(&mut self, _cx: &Cx, level: LockLevel) -> Result<()> {
        // MemoryVfs deliberately does not serialize writers at file scope.
        // FrankenSQLite's page-level MVCC/WAL layer owns conflict detection
        // and concurrent publication; these hooks only preserve the VFS state
        // machine expected by pager call sites.
        if self.lock_level < level {
            self.lock_level = level;
        }
        Ok(())
    }

    fn unlock(&mut self, _cx: &Cx, level: LockLevel) -> Result<()> {
        if self.lock_level > level {
            self.lock_level = level;
        }
        Ok(())
    }

    #[allow(clippy::manual_async_fn)]
    fn acquire_wal_header_lock<'a>(
        &'a self,
        cx: &'a Cx,
        exclusive: bool,
    ) -> impl std::future::Future<Output = Result<WalHeaderLockGuard>> + Send + 'a {
        async move {
            const WAL_HEADER_LOCK_FAST_YIELDS: u32 = 16;
            #[cfg(not(target_arch = "wasm32"))]
            const WAL_HEADER_LOCK_TIMEOUT_MS: u64 = 2_000;
            #[cfg(not(target_arch = "wasm32"))]
            const WAL_HEADER_LOCK_INITIAL_BACKOFF: std::time::Duration =
                std::time::Duration::from_micros(50);
            #[cfg(not(target_arch = "wasm32"))]
            const WAL_HEADER_LOCK_MAX_BACKOFF: std::time::Duration =
                std::time::Duration::from_millis(1);
            #[cfg(target_arch = "wasm32")]
            const WAL_HEADER_LOCK_WASM_MAX_YIELDS: u32 = 10_000;

            struct ExclusiveWaiterGuard {
                storage: Arc<Mutex<FileStorage>>,
                active: bool,
            }

            impl Drop for ExclusiveWaiterGuard {
                fn drop(&mut self) {
                    if self.active {
                        let mut storage = self
                            .storage
                            .lock()
                            .unwrap_or_else(std::sync::PoisonError::into_inner);
                        storage.wal_header_writers_waiting =
                            storage.wal_header_writers_waiting.saturating_sub(1);
                    }
                }
            }

            checkpoint_or_abort(cx)?;
            if exclusive {
                self.ensure_writable()?;
            }
            let storage_arc = Arc::clone(&self.storage);
            let mut waiter = ExclusiveWaiterGuard {
                storage: Arc::clone(&storage_arc),
                active: false,
            };
            let mut spins = 0_u32;
            #[cfg(not(target_arch = "wasm32"))]
            let mut wait_started = None;
            #[cfg(not(target_arch = "wasm32"))]
            let mut backoff = WAL_HEADER_LOCK_INITIAL_BACKOFF;

            loop {
                let acquired = {
                    let mut storage = storage_arc.lock().map_err(|_| lock_err())?;
                    if exclusive {
                        if storage.wal_header_writers == 0 && storage.wal_header_readers == 0 {
                            storage.wal_header_writers = 1;
                            if waiter.active {
                                storage.wal_header_writers_waiting =
                                    storage.wal_header_writers_waiting.saturating_sub(1);
                                waiter.active = false;
                            }
                            true
                        } else {
                            if !waiter.active {
                                storage.wal_header_writers_waiting =
                                    storage.wal_header_writers_waiting.saturating_add(1);
                                waiter.active = true;
                            }
                            false
                        }
                    } else if storage.wal_header_writers == 0
                        && storage.wal_header_writers_waiting == 0
                    {
                        storage.wal_header_readers =
                            storage.wal_header_readers.checked_add(1).ok_or_else(|| {
                                FrankenError::internal("WAL header shared reader count overflow")
                            })?;
                        true
                    } else {
                        false
                    }
                };

                if acquired {
                    let release_storage = Arc::clone(&storage_arc);
                    return Ok(WalHeaderLockGuard::with_release(move || {
                        let mut storage = release_storage
                            .lock()
                            .unwrap_or_else(std::sync::PoisonError::into_inner);
                        if exclusive {
                            storage.wal_header_writers =
                                storage.wal_header_writers.saturating_sub(1);
                        } else {
                            storage.wal_header_readers =
                                storage.wal_header_readers.saturating_sub(1);
                        }
                    }));
                }

                checkpoint_or_abort(cx)?;
                #[cfg(not(target_arch = "wasm32"))]
                {
                    let budget = std::time::Duration::from_millis(WAL_HEADER_LOCK_TIMEOUT_MS);
                    let started = *wait_started.get_or_insert_with(std::time::Instant::now);
                    let remaining = budget.saturating_sub(started.elapsed());
                    let remaining = cx
                        .busy_wait_budget()
                        .map_or(remaining, |shared| remaining.min(shared.remaining()));
                    if remaining.is_zero() {
                        return Err(FrankenError::Busy);
                    }
                    if spins < WAL_HEADER_LOCK_FAST_YIELDS {
                        spins = spins.saturating_add(1);
                        yield_once().await;
                        std::thread::yield_now();
                    } else {
                        yield_once().await;
                        std::thread::sleep(backoff.min(remaining));
                        backoff = (backoff * 2).min(WAL_HEADER_LOCK_MAX_BACKOFF);
                    }
                }
                #[cfg(target_arch = "wasm32")]
                {
                    if spins >= WAL_HEADER_LOCK_WASM_MAX_YIELDS {
                        return Err(FrankenError::Busy);
                    }
                    spins = spins.saturating_add(1);
                    yield_once().await;
                }
            }
        }
    }

    fn lock_external_shared_snapshot(&mut self, cx: &Cx) -> Result<()> {
        if self.external_wal_append_prior_level.is_some() {
            return Err(FrankenError::internal(
                "cannot acquire a MemoryVfs shared snapshot during a WAL append attempt",
            ));
        }
        if self.external_shared_snapshot_prior_level.is_some() {
            return Err(FrankenError::internal(
                "MemoryVfs external shared-snapshot attempt is already active",
            ));
        }
        if self.external_maintenance_attempt.is_some() {
            return Err(FrankenError::internal(
                "cannot acquire a MemoryVfs shared snapshot during external maintenance",
            ));
        }

        // Publish the exact baseline before changing the raw lock state. If a
        // future backend implementation makes `lock` fallible after a partial
        // side effect, the attempt remains retry-restorable.
        self.external_shared_snapshot_prior_level = Some(self.lock_level);
        self.lock(cx, LockLevel::Shared)
    }

    fn restore_external_shared_snapshot_attempt(&mut self, cx: &Cx) -> Result<()> {
        if self.external_wal_append_prior_level.is_some() {
            return Err(FrankenError::internal(
                "cannot restore a MemoryVfs shared snapshot before its WAL append attempt",
            ));
        }
        let Some(prior_level) = self.external_shared_snapshot_prior_level else {
            return Ok(());
        };

        // Raw state first, bookkeeping second: an error retains the baseline
        // for a later retry.
        self.restore_external_lock_level(cx, prior_level)?;
        self.external_shared_snapshot_prior_level = None;
        Ok(())
    }

    fn owns_external_wal_append_write(&self, cx: &Cx) -> Result<bool> {
        checkpoint_or_abort(cx)?;
        // Memory append ownership is bookkeeping, without a physical WRITE lock.
        Err(FrankenError::Unsupported)
    }

    fn lock_external_wal_append(&mut self, cx: &Cx) -> Result<()> {
        checkpoint_or_abort(cx)?;
        if self.external_wal_append_prior_level.is_some() {
            return Err(FrankenError::internal(
                "MemoryVfs WAL append attempt is already active",
            ));
        }
        if self.external_maintenance_attempt.is_some() {
            return Err(FrankenError::internal(
                "cannot acquire a MemoryVfs WAL append attempt during external maintenance",
            ));
        }

        // This is bookkeeping only. In-memory MVCC writers must remain free
        // to overlap: do not acquire a SHM slot or introduce a file-level gate.
        self.external_wal_append_prior_level = Some(self.lock_level);
        self.lock(cx, LockLevel::Reserved)
    }

    fn restore_external_wal_append_attempt(&mut self, cx: &Cx) -> Result<()> {
        let Some(prior_level) = self.external_wal_append_prior_level else {
            return Ok(());
        };
        self.restore_external_lock_level(cx, prior_level)?;
        self.external_wal_append_prior_level = None;
        Ok(())
    }

    fn lock_external_maintenance(&mut self, cx: &Cx, wal_mode: bool) -> Result<()> {
        checkpoint_or_abort(cx)?;
        if self.external_wal_append_prior_level.is_some() {
            return Err(FrankenError::internal(
                "cannot acquire MemoryVfs external maintenance during a WAL append attempt",
            ));
        }
        if self.external_shared_snapshot_prior_level.is_some() {
            return Err(FrankenError::internal(
                "cannot acquire MemoryVfs external maintenance during a shared snapshot",
            ));
        }
        if self.external_maintenance_attempt.is_some() {
            return Err(FrankenError::internal(
                "MemoryVfs external maintenance attempt is already active",
            ));
        }

        // The marker must exist before either WAL slot or the main-file state
        // changes. Slot bits are intents while their raw acquisition runs and
        // become exact ownership records only when that acquisition succeeds.
        self.external_maintenance_attempt = Some(MemoryExternalMaintenanceAttempt::new(
            self.lock_level,
            wal_mode,
        ));

        // Match native ordering without introducing a serializing writer
        // lock: this backend's main-file level remains local bookkeeping.
        self.lock(cx, LockLevel::Exclusive)?;
        if wal_mode {
            self.acquire_external_maintenance_wal_slot(cx, WAL_WRITE_LOCK)?;
            self.acquire_external_maintenance_wal_slot(cx, WAL_CKPT_LOCK)?;
        }
        Ok(())
    }

    fn lock_external_wal_recovery(&mut self, cx: &Cx) -> Result<()> {
        checkpoint_or_abort(cx)?;
        // Native WAL-index recovery requires excluding physical appenders.
        // MemoryVfs writers deliberately do not participate in writer SHM
        // locking, so this native capability cannot be claimed here. Its
        // private in-memory WAL index remains independent of this operation.
        Err(FrankenError::Unsupported)
    }

    fn restore_external_maintenance_attempt(&mut self, cx: &Cx) -> Result<()> {
        let Some(attempt) = self.external_maintenance_attempt else {
            return Ok(());
        };

        let mut failures = Vec::new();

        // Reverse acquisition order: checkpoint slot, write slot, main file.
        // Every surface is attempted even after an earlier error. A successful
        // raw WAL unlock clears only its own bit; failures remain retryable.
        if attempt.wal_mode {
            for (slot, label) in [
                (WAL_CKPT_LOCK, "WAL checkpoint slot"),
                (WAL_WRITE_LOCK, "WAL write slot"),
            ] {
                let acquired = self
                    .external_maintenance_attempt
                    .as_ref()
                    .ok_or_else(|| {
                        FrankenError::internal(
                            "MemoryVfs maintenance restore lost its attempt marker",
                        )
                    })?
                    .acquired_slot(slot)?;
                if !acquired {
                    continue;
                }

                match self.release_external_maintenance_wal_slot(cx, slot) {
                    Ok(()) => {
                        self.external_maintenance_attempt
                            .as_mut()
                            .ok_or_else(|| {
                                FrankenError::internal(
                                    "MemoryVfs maintenance restore lost its attempt marker",
                                )
                            })?
                            .set_acquired_slot(slot, false)?;
                    }
                    Err(error) => failures.push(format!("{label}: {error}")),
                }
            }
        }

        if let Err(error) = self.restore_external_lock_level(cx, attempt.prior_lock_level) {
            failures.push(format!("main file: {error}"));
        }

        let remaining_wal_lock = self
            .external_maintenance_attempt
            .is_some_and(MemoryExternalMaintenanceAttempt::has_acquired_wal_slot);
        if failures.is_empty() && !remaining_wal_lock {
            self.external_maintenance_attempt = None;
        }

        if failures.is_empty() {
            Ok(())
        } else {
            Err(FrankenError::internal(format!(
                "MemoryVfs external maintenance restore was incomplete: {}",
                failures.join("; ")
            )))
        }
    }

    fn check_reserved_lock(&self, _cx: &Cx) -> Result<bool> {
        Ok(false)
    }

    fn shm_map(
        &mut self,
        cx: &Cx,
        region: u32,
        size: u32,
        extend: bool,
    ) -> Result<crate::shm::ShmRegion> {
        checkpoint_or_abort(cx)?;
        if size == 0 {
            return Err(FrankenError::LockFailed {
                detail: "shm_map size must be > 0".to_string(),
            });
        }

        let shm_info = self.ensure_shm_info()?;
        let mut info = shm_info.lock().map_err(|_| lock_err())?;
        if let Some(existing) = info.regions.get(&region).map(ShmRegion::share) {
            let requested_size = usize::try_from(size).map_err(|_| FrankenError::LockFailed {
                detail: format!("shm_map size too large: {size}"),
            })?;
            if existing.len() >= requested_size {
                drop(info);
                return Ok(existing);
            }
            if !extend {
                drop(info);
                return Err(FrankenError::LockFailed {
                    detail: format!(
                        "shm region {region} is {} bytes, requested {requested_size} bytes without extend",
                        existing.len()
                    ),
                });
            }

            // Grow the region in place to match WAL-index expectations
            // when a caller remaps with a larger size.
            let mut updated_region = existing;
            updated_region.try_resize_heap(requested_size)?;
            info.regions.insert(region, updated_region.share());
            drop(info);
            return Ok(updated_region);
        }
        if !extend {
            drop(info);
            return Err(FrankenError::CannotOpen {
                path: self.shm_path.clone(),
            });
        }

        let map_size = usize::try_from(size).map_err(|_| FrankenError::LockFailed {
            detail: format!("shm_map size too large: {size}"),
        })?;
        let new_region = ShmRegion::new(map_size);
        info.regions.insert(region, new_region.share());
        drop(info);
        Ok(new_region)
    }

    fn shm_lock(&mut self, cx: &Cx, offset: u32, n: u32, flags: u32) -> Result<()> {
        checkpoint_or_abort(cx)?;
        Self::validate_shm_request(offset, n)?;

        let lock_requested = flags & SQLITE_SHM_LOCK != 0;
        let unlock_requested = flags & SQLITE_SHM_UNLOCK != 0;
        if lock_requested == unlock_requested {
            return Err(FrankenError::LockFailed {
                detail: "invalid shm_lock flags (must set exactly one of LOCK/UNLOCK)".to_string(),
            });
        }

        let shared_mode = flags & SQLITE_SHM_SHARED != 0;
        let exclusive_mode = flags & SQLITE_SHM_EXCLUSIVE != 0;
        if shared_mode == exclusive_mode {
            return Err(FrankenError::LockFailed {
                detail: "invalid shm_lock flags (must set exactly one of SHARED/EXCLUSIVE)"
                    .to_string(),
            });
        }

        let shm_info = self.ensure_shm_info()?;
        let mut info = shm_info.lock().map_err(|_| lock_err())?;

        if lock_requested {
            let mut acquired = Vec::new();
            for slot in offset..offset + n {
                // Both helpers are no-ops under an exclusive lock already
                // owned by this handle. Only this request's actual additions
                // belong to its undo list. The same mutex guards both steps.
                let already_exclusive = info
                    .slots
                    .get(slot as usize)
                    .is_some_and(|state| state.exclusive_owner == Some(self.shm_owner_id));
                let result = if exclusive_mode {
                    self.acquire_shm_exclusive_slot(&mut info, slot)
                } else {
                    self.acquire_shm_shared_slot(&mut info, slot)
                };
                match result {
                    Ok(()) if !already_exclusive => acquired.push(slot),
                    Ok(()) => {}
                    Err(err) => {
                        for acquired_slot in acquired.into_iter().rev() {
                            if exclusive_mode {
                                let _ = self.release_shm_exclusive_slot(&mut info, acquired_slot);
                            } else {
                                let _ = self.release_shm_shared_slot(&mut info, acquired_slot);
                            }
                        }
                        return Err(err);
                    }
                }
            }
            return Ok(());
        }

        for slot in offset..offset + n {
            if exclusive_mode {
                self.release_shm_exclusive_slot(&mut info, slot)?;
            } else {
                self.release_shm_shared_slot(&mut info, slot)?;
            }
        }

        Ok(())
    }

    fn shm_barrier(&self) {}

    fn shm_unmap(&mut self, cx: &Cx, delete: bool) -> Result<()> {
        if self.external_wal_append_prior_level.is_some() {
            return Err(FrankenError::internal(
                "cannot unmap MemoryVfs SHM during a WAL append attempt",
            ));
        }
        checkpoint_or_abort(cx)?;
        self.release_shm_owner_state(delete)
    }

    fn request_first_attach_exclusive(&mut self) {
        if self.shm_info.is_none() && !self.shm_dms_claim {
            self.first_attach_dms = MemoryFirstAttachDms::Requested;
        }
    }

    fn holds_first_attach_exclusive(&self) -> bool {
        self.first_attach_dms == MemoryFirstAttachDms::Held
    }

    fn end_first_attach_exclusive(&mut self, _cx: &Cx) -> Result<()> {
        if self.first_attach_dms == MemoryFirstAttachDms::Held
            && let Some(info) = self.shm_info.as_ref()
        {
            let dms = usize::try_from(WAL_TOTAL_LOCKS).expect("DMS slot fits usize");
            let mut guard = info.lock().map_err(|_| lock_err())?;
            if guard.slots[dms].exclusive_owner == Some(self.shm_owner_id) {
                guard.slots[dms].exclusive_owner = None;
            }
        }
        self.first_attach_dms = MemoryFirstAttachDms::Idle;
        Ok(())
    }
}

#[cfg(test)]
impl MemoryFile {
    fn read(&self, cx: &Cx, buf: &mut [u8], offset: u64) -> Result<usize> {
        crate::block_on_test_io(cx, <Self as VfsFile>::read(self, cx, buf, offset))
    }

    fn write(&self, cx: &Cx, buf: &[u8], offset: u64) -> Result<()> {
        crate::block_on_test_io(cx, <Self as VfsFile>::write(self, cx, buf, offset))
    }

    fn write_page_batch(&self, cx: &Cx, writes: &[(u64, &[u8])]) -> Result<()> {
        crate::block_on_test_io(cx, <Self as VfsFile>::write_page_batch(self, cx, writes))
    }
}

#[cfg(test)]
#[allow(clippy::cast_possible_truncation)]
mod tests {
    use super::*;

    fn make_vfs() -> MemoryVfs {
        MemoryVfs::new()
    }

    /// bd-w4pr1.13.11.2: a memory reader is offered only to a file's one open
    /// handle, reads the bytes the file held when it was made (zeros past the
    /// end are the caller's: it reports how many it copied), and refuses
    /// every read once any handle writes, batch-writes or truncates. Growing
    /// by truncate is a write too. Live earlier readers are not handles.
    #[test]
    fn memory_reader_reads_one_state_of_a_sole_handle_and_refuses_later_bytes() {
        let cx = Cx::new();
        let vfs = make_vfs();
        let path = Path::new("reader.db");
        let flags = VfsOpenFlags::CREATE | VfsOpenFlags::READWRITE | VfsOpenFlags::MAIN_DB;
        let (mut file, _) = vfs.open(&cx, Some(path), flags).unwrap();
        file.write(&cx, b"0123456789", 0).unwrap();

        let reader = file.memory_reader().expect("a sole handle offers a reader");
        let mut buf = [0xAA_u8; 4];
        assert_eq!(reader.read_at(&mut buf, 2).unwrap(), 4);
        assert_eq!(&buf, b"2345");
        let mut tail = [0xAA_u8; 4];
        assert_eq!(reader.read_at(&mut tail, 8).unwrap(), 2);
        assert_eq!(&tail[..2], b"89");
        assert_eq!(reader.read_at(&mut tail, 10).unwrap(), 0);
        assert_eq!(reader.read_at(&mut tail, u64::MAX).unwrap(), 0);
        let clone = reader.clone();
        assert_eq!(clone.read_at(&mut buf, 0).unwrap(), 4);
        assert_eq!(&buf, b"0123");

        // A second handle on the same file: no reader while it is open.
        let (second, _) = vfs.open(&cx, Some(path), flags).unwrap();
        assert!(file.memory_reader().is_none(), "a second handle is open");
        assert!(second.memory_reader().is_none(), "a second handle is open");
        // The earlier reader still reads the unchanged bytes.
        assert_eq!(reader.read_at(&mut buf, 0).unwrap(), 4);
        // Any handle's write ends every earlier reader.
        second.write(&cx, b"x", 0).unwrap();
        for stale in [&reader, &clone] {
            assert!(matches!(
                stale.read_at(&mut buf, 0),
                Err(FrankenError::BusySnapshot { .. })
            ));
        }
        drop(second);

        let mutations: [&dyn Fn(&mut MemoryFile); 4] = [
            &|f| f.write(&cx, b"y", 3).unwrap(),
            &|f| f.write_page_batch(&cx, &[(0, b"ab"), (20, b"cd")]).unwrap(),
            &|f| f.truncate(&cx, 4).unwrap(),
            &|f| f.truncate(&cx, 64).unwrap(),
        ];
        for mutate in mutations {
            let reader = file.memory_reader().expect("sole handle again");
            assert!(reader.read_at(&mut buf, 0).is_ok());
            mutate(&mut file);
            assert!(matches!(
                reader.read_at(&mut buf, 0),
                Err(FrankenError::BusySnapshot { .. })
            ));
        }
        // Reads, syncs and an empty write leave a reader valid.
        let reader = file.memory_reader().unwrap();
        file.write(&cx, b"", 0).unwrap();
        file.sync(&cx, SyncFlags::NORMAL).unwrap();
        let _ = file.read(&cx, &mut buf, 0).unwrap();
        assert!(reader.read_at(&mut buf, 0).is_ok());
    }

    /// bd-bx48n: a reader names the pages that changed after an earlier
    /// version of its file: the pages a write, a batch write or the zero
    /// fill of growth touched, at block granularity (a 1 KiB page shares
    /// its 4 KiB block with three others), plus a page a truncate left
    /// partial. It refuses another file's version, a version newer than its
    /// own, and any question once its file has changed.
    #[test]
    fn memory_reader_names_pages_changed_since_a_version() {
        const P: usize = 4096;
        let cx = Cx::new();
        let vfs = make_vfs();
        let flags = VfsOpenFlags::CREATE | VfsOpenFlags::READWRITE | VfsOpenFlags::MAIN_DB;
        let (mut file, _) = vfs.open(&cx, Some(Path::new("stamps.db")), flags).unwrap();
        file.write(&cx, &[1; 3 * P], 0).unwrap();
        let v1 = file.memory_reader().unwrap().version();
        let changed = |file: &MemoryFile, since, page_size| {
            file.memory_reader()
                .unwrap()
                .pages_changed_since(since, page_size)
                .unwrap()
        };
        assert_eq!(changed(&file, v1, P), Vec::<u32>::new());

        // One byte of page 2.
        file.write(&cx, &[2], (P + 7) as u64).unwrap();
        assert_eq!(changed(&file, v1, P), [2]);
        // As 1 KiB pages: page 2's block holds pages 5..=8.
        assert_eq!(changed(&file, v1, 1024), [5, 6, 7, 8]);
        let v2 = file.memory_reader().unwrap().version();
        assert_eq!(changed(&file, v2, P), Vec::<u32>::new());

        // Writing page 6 past the end zero-fills pages 4 and 5.
        file.write(&cx, &[6; P], (5 * P) as u64).unwrap();
        assert_eq!(changed(&file, v2, P), [4, 5, 6]);
        assert_eq!(changed(&file, v1, P), [2, 4, 5, 6]);
        let v3 = file.memory_reader().unwrap().version();

        // A batch: page 1, and page 8 past the end, which zero-fills page 7.
        file.write_page_batch(&cx, &[(0, &[9; 16]), ((7 * P) as u64, &[8; P])])
            .unwrap();
        assert_eq!(changed(&file, v3, P), [1, 7, 8]);
        let v4 = file.memory_reader().unwrap().version();

        // Cutting into page 3 leaves it partial; pages 1 and 2 are intact.
        file.truncate(&cx, (2 * P + 100) as u64).unwrap();
        assert_eq!(changed(&file, v4, P), [3]);
        // Growing back by truncate is a zero fill of the cut tail.
        let v5 = file.memory_reader().unwrap().version();
        file.truncate(&cx, (4 * P) as u64).unwrap();
        assert_eq!(changed(&file, v5, P), [3, 4]);

        // Refusals.
        let reader = file.memory_reader().unwrap();
        assert_eq!(reader.pages_changed_since(v1, 0), None, "page size 0");
        let (other, _) = vfs.open(&cx, Some(Path::new("other.db")), flags).unwrap();
        other.write(&cx, &[1; P], 0).unwrap();
        let foreign = other.memory_reader().unwrap().version();
        assert_eq!(reader.pages_changed_since(foreign, P), None, "another file");
        let early = file.memory_reader().unwrap();
        file.write(&cx, &[3], 0).unwrap();
        let later = file.memory_reader().unwrap().version();
        assert_eq!(early.pages_changed_since(v1, P), None, "file changed since");
        let newest = file.memory_reader().unwrap();
        assert_eq!(newest.pages_changed_since(later, P), Some(Vec::new()));
        assert_eq!(
            reader.pages_changed_since(later, P),
            None,
            "a version newer than the reader"
        );
    }

    #[test]
    fn readonly_handle_refuses_every_file_mutation_before_side_effects() {
        use crate::traits::VfsWriteCompletionState;

        let cx = Cx::new();
        let vfs = make_vfs();
        let path = Path::new("readonly.db");
        let flags = VfsOpenFlags::CREATE | VfsOpenFlags::READWRITE | VfsOpenFlags::MAIN_DB;
        let (writer, _) = vfs.open(&cx, Some(path), flags).unwrap();
        writer.write(&cx, b"original", 0).unwrap();
        let (mut reader, actual) = vfs
            .open(
                &cx,
                Some(path),
                VfsOpenFlags::READONLY | VfsOpenFlags::MAIN_DB,
            )
            .unwrap();
        assert!(actual.contains(VfsOpenFlags::READONLY));
        assert!(!actual.contains(VfsOpenFlags::READWRITE));
        assert_eq!(
            reader.file_identity().unwrap(),
            writer.file_identity().unwrap()
        );
        let before = vfs.usage_snapshot().unwrap();
        assert!(matches!(
            reader.write(&cx, b"bad", 0),
            Err(FrankenError::ReadOnly)
        ));
        assert!(matches!(
            reader.write(&cx, b"grow", 100_000),
            Err(FrankenError::ReadOnly)
        ));
        assert!(matches!(
            reader.write(&cx, b"", 0),
            Err(FrankenError::ReadOnly)
        ));
        assert!(matches!(
            reader.write_page_batch(&cx, &[]),
            Err(FrankenError::ReadOnly)
        ));
        assert!(matches!(
            reader.write_page_batch(&cx, &[(0, b"bad")]),
            Err(FrankenError::ReadOnly)
        ));
        assert!(matches!(
            reader.write_page_batch(&cx, &[(0, b"bad"), (100_000, b"grow")]),
            Err(FrankenError::ReadOnly)
        ));
        for size in [0, 4, 100_000] {
            assert!(matches!(
                reader.truncate(&cx, size),
                Err(FrankenError::ReadOnly)
            ));
        }

        let completion = VfsWriteCompletion::new();
        let write = VfsFile::write_tracked(&reader, &cx, b"bad", 0, completion.clone());
        assert_eq!(completion.state(), VfsWriteCompletionState::Pending);
        assert!(matches!(
            crate::block_on_test_io(&cx, write),
            Err(FrankenError::ReadOnly)
        ));
        assert_eq!(completion.state(), VfsWriteCompletionState::Error);
        assert!(
            !completion.complete_success(),
            "refusal cannot later become success"
        );
        assert_eq!(vfs.usage_snapshot().unwrap(), before);
        let mut contents = [0; 8];
        assert_eq!(reader.read(&cx, &mut contents, 0).unwrap(), 8);
        assert_eq!(&contents, b"original");

        writer.write(&cx, b"updated!", 0).unwrap();
        reader.read(&cx, &mut contents, 0).unwrap();
        assert_eq!(&contents, b"updated!");
        reader.close(&cx).unwrap();
        assert!(vfs.access(&cx, path, AccessFlags::EXISTS).unwrap());
    }

    #[test]
    fn memory_open_reports_one_actual_access_mode() {
        let cx = Cx::new();
        let vfs = make_vfs();
        let path = Path::new("modes.db");
        let (seed, _) = vfs.open(&cx, Some(path), VfsOpenFlags::CREATE).unwrap();
        for (flags, expected) in [
            (VfsOpenFlags::READONLY, VfsOpenFlags::READONLY),
            (VfsOpenFlags::empty(), VfsOpenFlags::READONLY),
            (VfsOpenFlags::READWRITE, VfsOpenFlags::READWRITE),
            (VfsOpenFlags::CREATE, VfsOpenFlags::READWRITE),
            (
                VfsOpenFlags::CREATE | VfsOpenFlags::READONLY,
                VfsOpenFlags::READWRITE,
            ),
            (
                VfsOpenFlags::READONLY | VfsOpenFlags::READWRITE,
                VfsOpenFlags::READWRITE,
            ),
        ] {
            let (file, actual) = vfs
                .open(&cx, Some(path), flags | VfsOpenFlags::MAIN_DB)
                .unwrap();
            assert_eq!(
                actual & (VfsOpenFlags::READONLY | VfsOpenFlags::READWRITE),
                expected
            );
            assert!(actual.contains(VfsOpenFlags::MAIN_DB));
            assert_eq!(file.file_identity().unwrap(), seed.file_identity().unwrap());
            let result = file.write(&cx, b"x", 0);
            if expected == VfsOpenFlags::READONLY {
                assert!(matches!(result, Err(FrankenError::ReadOnly)));
            } else {
                result.unwrap();
            }
        }
    }

    #[test]
    fn readonly_identity_reopen_cannot_create_or_gain_write_access() {
        let cx = Cx::new();
        let vfs = make_vfs();
        let before = vfs.usage_snapshot().unwrap();
        assert!(matches!(
            vfs.open(&cx, Some(Path::new("missing.db")), VfsOpenFlags::READONLY),
            Err(FrankenError::CannotOpen { .. })
        ));
        assert_eq!(vfs.usage_snapshot().unwrap(), before);
        let path = Path::new("identity.db");
        let (owner, _) = vfs.open(&cx, Some(path), VfsOpenFlags::CREATE).unwrap();
        owner.write(&cx, b"keep", 0).unwrap();
        let identity = owner.file_identity().unwrap().unwrap();
        let (reader, actual) = vfs
            .open_with_expected_identity(
                &cx,
                path,
                VfsOpenFlags::READONLY | VfsOpenFlags::CREATE | VfsOpenFlags::EXCLUSIVE,
                identity,
            )
            .unwrap();
        assert!(actual.contains(VfsOpenFlags::READONLY));
        assert!(
            !actual.intersects(
                VfsOpenFlags::READWRITE | VfsOpenFlags::CREATE | VfsOpenFlags::EXCLUSIVE
            )
        );
        assert!(matches!(
            reader.write(&cx, b"bad!", 0),
            Err(FrankenError::ReadOnly)
        ));
        let mut contents = [0; 4];
        owner.read(&cx, &mut contents, 0).unwrap();
        assert_eq!(&contents, b"keep");
    }

    #[test]
    fn anonymous_scratch_open_reports_writable_access_and_cleans_up() {
        let cx = Cx::new();
        let vfs = make_vfs();
        let (file, actual) = vfs
            .open(&cx, None, VfsOpenFlags::TEMP_DB | VfsOpenFlags::READONLY)
            .unwrap();
        assert!(actual.contains(VfsOpenFlags::READWRITE));
        assert!(!actual.contains(VfsOpenFlags::READONLY));
        file.write(&cx, b"scratch", 0).unwrap();
        let path = file.path.clone();
        drop(file);
        assert!(!vfs.access(&cx, &path, AccessFlags::EXISTS).unwrap());
        assert_eq!(vfs.usage_snapshot().unwrap().file_bytes, 0);
    }

    #[test]
    fn exclusive_create_refuses_existing_file_without_side_effects() {
        let cx = Cx::new();
        let vfs = MemoryVfs::new_with_config(MemoryVfsConfig {
            initial_reserve_bytes: 64,
            growth_chunk_bytes: 1,
            max_bytes: Some(64),
        });
        let path = Path::new("exclusive.db");
        let flags = VfsOpenFlags::MAIN_DB | VfsOpenFlags::CREATE | VfsOpenFlags::READWRITE;
        let (owner, _) = vfs
            .open(&cx, Some(path), flags | VfsOpenFlags::EXCLUSIVE)
            .unwrap();
        owner.write(&cx, b"owned", 0).unwrap();
        let identity = owner.file_identity().unwrap();
        let before = vfs.usage_snapshot().unwrap();
        let refused = vfs.open(
            &cx,
            Some(path),
            flags | VfsOpenFlags::EXCLUSIVE | VfsOpenFlags::DELETEONCLOSE,
        );
        assert!(
            matches!(refused, Err(FrankenError::CannotOpen { path: failed }) if failed == path)
        );
        assert_eq!(vfs.usage_snapshot().unwrap(), before);
        assert!(vfs.access(&cx, path, AccessFlags::EXISTS).unwrap());
        let mut contents = [0; 5];
        assert_eq!(owner.read(&cx, &mut contents, 0).unwrap(), 5);
        assert_eq!(&contents, b"owned");
        assert_eq!(owner.file_identity().unwrap(), identity);
        for reopen_flags in [flags, VfsOpenFlags::READWRITE | VfsOpenFlags::EXCLUSIVE] {
            let (peer, _) = vfs.open(&cx, Some(path), reopen_flags).unwrap();
            assert_eq!(peer.file_identity().unwrap(), identity);
            peer.write(&cx, b"peer!", 0).unwrap();
        }
        owner.read(&cx, &mut contents, 0).unwrap();
        assert_eq!(&contents, b"peer!");
    }

    #[cfg(not(target_arch = "wasm32"))]
    #[test]
    // Collecting the handles spawns every creator before any join; joining
    // lazily would run them one at a time and remove the contention.
    #[allow(clippy::needless_collect)]
    fn competing_exclusive_creators_have_exactly_one_winner() {
        const CREATORS: usize = 8;
        let vfs = make_vfs();
        let barrier = Arc::new(std::sync::Barrier::new(CREATORS));
        let handles: Vec<_> = (0..CREATORS)
            .map(|_| {
                let vfs = vfs.clone();
                let barrier = Arc::clone(&barrier);
                std::thread::spawn(move || {
                    let cx = Cx::new();
                    let flags = VfsOpenFlags::CREATE
                        | VfsOpenFlags::EXCLUSIVE
                        | VfsOpenFlags::READWRITE
                        | VfsOpenFlags::MAIN_DB;
                    barrier.wait();
                    match vfs.open(&cx, Some(Path::new("contended.db")), flags) {
                        Ok((_file, _)) => 1,
                        Err(FrankenError::CannotOpen { .. }) => 0,
                        Err(error) => panic!("unexpected exclusive-create failure: {error}"),
                    }
                })
            })
            .collect();
        let winners: usize = handles
            .into_iter()
            .map(|handle| handle.join().unwrap())
            .sum();
        assert_eq!(winners, 1);
        assert_eq!(vfs.usage_snapshot().unwrap().file_count, 1);
    }

    #[test]
    fn anonymous_files_skip_named_collisions_and_never_delete_their_owners() {
        for explicit_close in [false, true] {
            let cx = Cx::new();
            let vfs = make_vfs();
            let flags = VfsOpenFlags::CREATE | VfsOpenFlags::READWRITE | VfsOpenFlags::MAIN_DB;
            let mut owners = Vec::new();
            for name in ["__temp_0__", "__temp_1__"] {
                let (file, _) = vfs.open(&cx, Some(Path::new(name)), flags).unwrap();
                file.write(&cx, b"keep", 0).unwrap();
                owners.push(file);
            }
            let before = vfs.usage_snapshot().unwrap();
            let (mut first, actual) = vfs
                .open(&cx, None, VfsOpenFlags::TEMP_DB | VfsOpenFlags::READWRITE)
                .unwrap();
            let (second, _) = vfs
                .open(
                    &cx,
                    None,
                    VfsOpenFlags::TEMP_DB | VfsOpenFlags::CREATE | VfsOpenFlags::READWRITE,
                )
                .unwrap();
            assert!(actual.contains(VfsOpenFlags::READWRITE));
            assert_ne!(
                first.file_identity().unwrap(),
                second.file_identity().unwrap()
            );
            for owner in &owners {
                assert_ne!(
                    first.file_identity().unwrap(),
                    owner.file_identity().unwrap()
                );
                assert_ne!(
                    second.file_identity().unwrap(),
                    owner.file_identity().unwrap()
                );
            }
            let first_path = first.path.clone();
            let second_path = second.path.clone();
            first.write(&cx, b"scratch", 0).unwrap();
            second.write(&cx, b"other", 0).unwrap();
            if explicit_close {
                first.close(&cx).unwrap();
            }
            drop(first);
            drop(second);
            assert!(!vfs.access(&cx, &first_path, AccessFlags::EXISTS).unwrap());
            assert!(!vfs.access(&cx, &second_path, AccessFlags::EXISTS).unwrap());
            let after = vfs.usage_snapshot().unwrap();
            assert_eq!(after.file_count, before.file_count);
            assert_eq!(after.file_bytes, before.file_bytes);
            assert_eq!(after.file_reserved_bytes, before.file_reserved_bytes);
            for owner in owners {
                assert!(vfs.access(&cx, &owner.path, AccessFlags::EXISTS).unwrap());
                let mut contents = [0; 4];
                assert_eq!(owner.read(&cx, &mut contents, 0).unwrap(), 4);
                assert_eq!(&contents, b"keep");
            }
        }
    }

    #[test]
    fn exhausted_temporary_sequence_fails_without_wrapping_or_poisoning() {
        let cx = Cx::new();
        let vfs = make_vfs();
        let flags = VfsOpenFlags::CREATE | VfsOpenFlags::READWRITE;
        let (owner, _) = vfs.open(&cx, Some(Path::new("__temp_0__")), flags).unwrap();
        owner.write(&cx, b"keep", 0).unwrap();
        vfs.inner.lock().unwrap().next_temp_id = u64::MAX;
        let before = vfs.usage_snapshot().unwrap();
        assert!(matches!(
            vfs.open(&cx, None, flags | VfsOpenFlags::TEMP_DB),
            Err(FrankenError::OutOfRange { .. })
        ));
        assert_eq!(vfs.inner.lock().unwrap().next_temp_id, u64::MAX);
        assert_eq!(vfs.usage_snapshot().unwrap(), before);
        let (peer, _) = vfs.open(&cx, Some(Path::new("__temp_0__")), flags).unwrap();
        assert_eq!(
            peer.file_identity().unwrap(),
            owner.file_identity().unwrap()
        );
        let mut contents = [0; 4];
        peer.read(&cx, &mut contents, 0).unwrap();
        assert_eq!(&contents, b"keep");
    }

    #[test]
    fn failed_exclusive_shm_range_retains_locks_owned_before_the_call() {
        for first in 0..WAL_TOTAL_LOCKS - 2 {
            for owned_offset in [0, 1] {
                let cx = Cx::new();
                let vfs = make_vfs();
                let flags = VfsOpenFlags::CREATE | VfsOpenFlags::READWRITE;
                let path = Path::new("exclusive_range.db");
                let (mut owner, _) = vfs.open(&cx, Some(path), flags).unwrap();
                let (mut blocker, _) = vfs.open(&cx, Some(path), flags).unwrap();
                let (mut observer, _) = vfs.open(&cx, Some(path), flags).unwrap();
                let lock = SQLITE_SHM_LOCK | SQLITE_SHM_EXCLUSIVE;
                let unlock = SQLITE_SHM_UNLOCK | SQLITE_SHM_EXCLUSIVE;
                let owned = first + owned_offset;
                let fresh = first + (1 - owned_offset);
                let blocked = first + 2;
                owner.shm_lock(&cx, owned, 1, lock).unwrap();
                blocker.shm_lock(&cx, blocked, 1, lock).unwrap();
                assert!(matches!(
                    owner.shm_lock(&cx, first, 3, lock),
                    Err(FrankenError::Busy)
                ));
                for mode in [SQLITE_SHM_SHARED, SQLITE_SHM_EXCLUSIVE] {
                    assert!(
                        matches!(
                            observer.shm_lock(&cx, owned, 1, SQLITE_SHM_LOCK | mode),
                            Err(FrankenError::Busy)
                        ),
                        "pre-existing slot {owned} must remain excluded"
                    );
                }
                observer.shm_lock(&cx, fresh, 1, lock).unwrap();
                observer.shm_lock(&cx, fresh, 1, unlock).unwrap();
                assert!(matches!(
                    observer.shm_lock(&cx, blocked, 1, lock),
                    Err(FrankenError::Busy)
                ));
                owner.shm_lock(&cx, owned, 1, unlock).unwrap();
                observer.shm_lock(&cx, owned, 1, lock).unwrap();
                observer.shm_lock(&cx, owned, 1, unlock).unwrap();
                blocker.shm_lock(&cx, blocked, 1, unlock).unwrap();
            }
        }
    }

    #[test]
    fn failed_shared_shm_range_preserves_refs_borrowed_under_exclusive_lock() {
        let cx = Cx::new();
        let vfs = make_vfs();
        let flags = VfsOpenFlags::CREATE | VfsOpenFlags::READWRITE;
        let path = Path::new("shared_range.db");
        let (mut owner, _) = vfs.open(&cx, Some(path), flags).unwrap();
        let (mut blocker, _) = vfs.open(&cx, Some(path), flags).unwrap();
        let (mut observer, _) = vfs.open(&cx, Some(path), flags).unwrap();
        let shared = SQLITE_SHM_LOCK | SQLITE_SHM_SHARED;
        let exclusive = SQLITE_SHM_LOCK | SQLITE_SHM_EXCLUSIVE;
        let unshare = SQLITE_SHM_UNLOCK | SQLITE_SHM_SHARED;
        let unexclude = SQLITE_SHM_UNLOCK | SQLITE_SHM_EXCLUSIVE;
        owner.shm_lock(&cx, 0, 1, shared).unwrap();
        owner.shm_lock(&cx, 0, 1, shared).unwrap();
        owner.shm_lock(&cx, 0, 1, exclusive).unwrap();
        blocker.shm_lock(&cx, 2, 1, exclusive).unwrap();
        assert!(matches!(
            owner.shm_lock(&cx, 0, 3, shared),
            Err(FrankenError::Busy)
        ));
        observer.shm_lock(&cx, 1, 1, exclusive).unwrap();
        observer.shm_lock(&cx, 1, 1, unexclude).unwrap();
        owner.shm_lock(&cx, 0, 1, unexclude).unwrap();
        for _ in 0..2 {
            assert!(matches!(
                observer.shm_lock(&cx, 0, 1, exclusive),
                Err(FrankenError::Busy)
            ));
            owner.shm_lock(&cx, 0, 1, unshare).unwrap();
        }
        observer.shm_lock(&cx, 0, 1, exclusive).unwrap();
        observer.shm_lock(&cx, 0, 1, unexclude).unwrap();
        blocker.shm_lock(&cx, 2, 1, unexclude).unwrap();
    }

    #[test]
    fn failed_shm_upgrade_restores_shared_refs_and_keeps_preexisting_exclusive() {
        let cx = Cx::new();
        let vfs = make_vfs();
        let flags = VfsOpenFlags::CREATE | VfsOpenFlags::READWRITE;
        let path = Path::new("upgrade_range.db");
        let (mut owner, _) = vfs.open(&cx, Some(path), flags).unwrap();
        let (mut blocker, _) = vfs.open(&cx, Some(path), flags).unwrap();
        let (mut observer, _) = vfs.open(&cx, Some(path), flags).unwrap();
        let shared = SQLITE_SHM_LOCK | SQLITE_SHM_SHARED;
        let exclusive = SQLITE_SHM_LOCK | SQLITE_SHM_EXCLUSIVE;
        let unshare = SQLITE_SHM_UNLOCK | SQLITE_SHM_SHARED;
        let unexclude = SQLITE_SHM_UNLOCK | SQLITE_SHM_EXCLUSIVE;
        owner.shm_lock(&cx, 0, 1, shared).unwrap();
        owner.shm_lock(&cx, 0, 1, shared).unwrap();
        owner.shm_lock(&cx, 1, 1, exclusive).unwrap();
        blocker.shm_lock(&cx, 2, 1, shared).unwrap();
        assert!(matches!(
            owner.shm_lock(&cx, 0, 3, exclusive),
            Err(FrankenError::Busy)
        ));
        observer.shm_lock(&cx, 0, 1, shared).unwrap();
        observer.shm_lock(&cx, 0, 1, unshare).unwrap();
        assert!(matches!(
            observer.shm_lock(&cx, 0, 1, exclusive),
            Err(FrankenError::Busy)
        ));
        assert!(matches!(
            observer.shm_lock(&cx, 1, 1, shared),
            Err(FrankenError::Busy)
        ));
        for _ in 0..2 {
            owner.shm_lock(&cx, 0, 1, unshare).unwrap();
        }
        observer.shm_lock(&cx, 0, 1, exclusive).unwrap();
        observer.shm_lock(&cx, 0, 1, unexclude).unwrap();
        owner.shm_lock(&cx, 1, 1, unexclude).unwrap();
        blocker.shm_lock(&cx, 2, 1, unshare).unwrap();
    }

    #[test]
    fn shm_range_retry_after_contention_retains_one_exclusive_ownership() {
        let cx = Cx::new();
        let vfs = make_vfs();
        let flags = VfsOpenFlags::CREATE | VfsOpenFlags::READWRITE;
        let path = Path::new("retry_range.db");
        let (mut owner, _) = vfs.open(&cx, Some(path), flags).unwrap();
        let (mut blocker, _) = vfs.open(&cx, Some(path), flags).unwrap();
        let (mut observer, _) = vfs.open(&cx, Some(path), flags).unwrap();
        let lock = SQLITE_SHM_LOCK | SQLITE_SHM_EXCLUSIVE;
        let unlock = SQLITE_SHM_UNLOCK | SQLITE_SHM_EXCLUSIVE;
        owner.shm_lock(&cx, 0, 1, lock).unwrap();
        blocker.shm_lock(&cx, 2, 1, lock).unwrap();
        for _ in 0..3 {
            assert!(matches!(
                owner.shm_lock(&cx, 0, 3, lock),
                Err(FrankenError::Busy)
            ));
            assert!(matches!(
                observer.shm_lock(&cx, 0, 1, lock),
                Err(FrankenError::Busy)
            ));
        }
        blocker.shm_lock(&cx, 2, 1, unlock).unwrap();
        owner.shm_lock(&cx, 0, 3, lock).unwrap();
        for slot in 0..3 {
            assert!(matches!(
                observer.shm_lock(&cx, slot, 1, lock),
                Err(FrankenError::Busy)
            ));
        }
        owner.shm_lock(&cx, 0, 3, unlock).unwrap();
        observer.shm_lock(&cx, 0, 3, lock).unwrap();
        observer.shm_lock(&cx, 0, 3, unlock).unwrap();
    }

    #[test]
    fn shared_shm_reference_exhaustion_rolls_back_only_this_range_attempt() {
        let cx = Cx::new();
        let vfs = make_vfs();
        let flags = VfsOpenFlags::CREATE | VfsOpenFlags::READWRITE;
        let path = Path::new("refcount_range.db");
        let (mut owner, _) = vfs.open(&cx, Some(path), flags).unwrap();
        let (mut observer, _) = vfs.open(&cx, Some(path), flags).unwrap();
        let shared = SQLITE_SHM_LOCK | SQLITE_SHM_SHARED;
        owner.shm_lock(&cx, 0, 1, shared).unwrap();
        owner.shm_lock(&cx, 2, 1, shared).unwrap();
        {
            let mut info = owner.shm_info.as_ref().unwrap().lock().unwrap();
            info.slots[2]
                .shared_holders
                .insert(owner.shm_owner_id, u32::MAX);
        }
        assert!(matches!(
            owner.shm_lock(&cx, 0, 3, shared),
            Err(FrankenError::LockFailed { .. })
        ));
        {
            let info = owner.shm_info.as_ref().unwrap().lock().unwrap();
            assert_eq!(
                info.slots[0].shared_holders.get(&owner.shm_owner_id),
                Some(&1)
            );
            assert!(
                !info.slots[1]
                    .shared_holders
                    .contains_key(&owner.shm_owner_id)
            );
            assert_eq!(
                info.slots[2].shared_holders.get(&owner.shm_owner_id),
                Some(&u32::MAX)
            );
        }
        observer
            .shm_lock(&cx, 1, 1, SQLITE_SHM_LOCK | SQLITE_SHM_EXCLUSIVE)
            .unwrap();
        observer
            .shm_lock(&cx, 1, 1, SQLITE_SHM_UNLOCK | SQLITE_SHM_EXCLUSIVE)
            .unwrap();
        drop(owner);
        observer
            .shm_lock(&cx, 0, 3, SQLITE_SHM_LOCK | SQLITE_SHM_EXCLUSIVE)
            .unwrap();
        observer
            .shm_lock(&cx, 0, 3, SQLITE_SHM_UNLOCK | SQLITE_SHM_EXCLUSIVE)
            .unwrap();
    }

    #[test]
    fn growth_reservation_uses_length_with_spare_or_truncated_capacity() {
        for mode in 0..3 {
            for truncated in [false, true] {
                let cx = Cx::new();
                let vfs = MemoryVfs::new_with_config(MemoryVfsConfig {
                    initial_reserve_bytes: 64,
                    growth_chunk_bytes: 1,
                    max_bytes: Some(128),
                });
                let flags = VfsOpenFlags::MAIN_DB | VfsOpenFlags::CREATE | VfsOpenFlags::READWRITE;
                let (mut file, _) = vfs.open(&cx, Some(Path::new("growth.db")), flags).unwrap();
                if truncated {
                    file.write(&cx, &[0x11; 64], 0).unwrap();
                    file.truncate(&cx, 32).unwrap();
                } else {
                    file.write(&cx, &[0x11; 32], 0).unwrap();
                }
                let before = vfs.usage_snapshot().unwrap();
                assert_eq!(before.file_bytes, 32);
                assert_eq!(before.file_reserved_bytes, 64);
                let tail = [0x22; 68];
                // Ordinary writes (also used by tracked writes), one-element
                // batches and the independent multi-element batch path.
                match mode {
                    0 => file.write(&cx, &tail, 32).unwrap(),
                    1 => file.write_page_batch(&cx, &[(32, &tail)]).unwrap(),
                    _ => file
                        .write_page_batch(&cx, &[(32, &tail[..34]), (66, &tail[34..])])
                        .unwrap(),
                }
                let after = vfs.usage_snapshot().unwrap();
                assert_eq!(after.file_bytes, 100);
                assert_eq!(
                    after.file_reserved_bytes, 128,
                    "mode={mode}, truncated={truncated}"
                );
                assert_eq!(after.peak_reserved_bytes, 128);
                assert_eq!(after.growth_events, before.growth_events + 1);
                let mut contents = [0_u8; 100];
                assert_eq!(file.read(&cx, &mut contents, 0).unwrap(), contents.len());
                assert_eq!(&contents[..32], &[0x11; 32]);
                assert_eq!(&contents[32..], &tail);

                // Writes inside the already approved allocation must not
                // reserve again, including growth within its spare capacity.
                file.write(&cx, &[0x33; 28], 100).unwrap();
                let filled = vfs.usage_snapshot().unwrap();
                assert_eq!(filled.file_bytes, 128);
                assert_eq!(filled.file_reserved_bytes, 128);
                assert_eq!(filled.growth_events, after.growth_events);
            }
        }
    }

    #[test]
    fn sparse_growth_respects_aggregate_quota_and_zero_fills_gap() {
        for batch in [false, true] {
            let cx = Cx::new();
            let vfs = MemoryVfs::new_with_config(MemoryVfsConfig {
                initial_reserve_bytes: 64,
                growth_chunk_bytes: 1,
                max_bytes: Some(192),
            });
            let flags = VfsOpenFlags::MAIN_DB | VfsOpenFlags::CREATE | VfsOpenFlags::READWRITE;
            let (file, _) = vfs.open(&cx, Some(Path::new("sparse.db")), flags).unwrap();
            let (peer, _) = vfs.open(&cx, Some(Path::new("peer.db")), flags).unwrap();
            file.write(&cx, &[0x11; 32], 0).unwrap();
            peer.write(&cx, b"peer", 0).unwrap();
            if batch {
                file.write_page_batch(&cx, &[(0, &[0x11]), (99, &[0x22])])
                    .unwrap();
            } else {
                file.write(&cx, &[0x22], 99).unwrap();
            }
            let usage = vfs.usage_snapshot().unwrap();
            assert_eq!(usage.file_bytes, 104);
            assert_eq!(usage.file_reserved_bytes, 192);
            assert_eq!(usage.reserved_bytes(), usage.max_bytes.unwrap());
            let mut contents = [0xff_u8; 100];
            assert_eq!(file.read(&cx, &mut contents, 0).unwrap(), contents.len());
            assert_eq!(&contents[..32], &[0x11; 32]);
            assert!(contents[32..99].iter().all(|byte| *byte == 0));
            assert_eq!(contents[99], 0x22);
            let mut peer_contents = [0_u8; 4];
            assert_eq!(peer.read(&cx, &mut peer_contents, 0).unwrap(), 4);
            assert_eq!(&peer_contents, b"peer");
        }
    }

    #[test]
    fn refused_growth_preserves_bytes_and_accounting_for_entire_batch() {
        for batch in [false, true] {
            let cx = Cx::new();
            let vfs = MemoryVfs::new_with_config(MemoryVfsConfig {
                initial_reserve_bytes: 64,
                growth_chunk_bytes: 1,
                max_bytes: Some(127),
            });
            let flags = VfsOpenFlags::MAIN_DB | VfsOpenFlags::CREATE | VfsOpenFlags::READWRITE;
            let (file, _) = vfs.open(&cx, Some(Path::new("limited.db")), flags).unwrap();
            file.write(&cx, &[0x11; 32], 0).unwrap();
            let before = vfs.usage_snapshot().unwrap();
            let result = if batch {
                // A later growth refusal must not leave the earlier overwrite.
                file.write_page_batch(&cx, &[(0, &[0x55]), (99, &[0x22])])
            } else {
                file.write(&cx, &[0x22; 100], 0)
            };
            assert!(matches!(result, Err(FrankenError::OutOfMemory)));
            assert_eq!(vfs.usage_snapshot().unwrap(), before);
            let mut contents = [0_u8; 32];
            assert_eq!(file.read(&cx, &mut contents, 0).unwrap(), contents.len());
            assert_eq!(contents, [0x11; 32]);
            // Refusal must leave the file usable within its existing budget.
            file.write(&cx, &[0x44; 32], 32).unwrap();
            assert_eq!(file.file_size(&cx).unwrap(), 64);
            assert_eq!(vfs.usage_snapshot().unwrap().file_reserved_bytes, 64);
        }
    }

    #[test]
    fn create_and_read_file() {
        let cx = Cx::new();
        let vfs = make_vfs();
        let path = Path::new("test.db");
        let flags = VfsOpenFlags::MAIN_DB | VfsOpenFlags::CREATE | VfsOpenFlags::READWRITE;

        let (file, _) = vfs.open(&cx, Some(path), flags).unwrap();

        file.write(&cx, b"hello", 0).unwrap();
        assert_eq!(file.file_size(&cx).unwrap(), 5);

        let mut buf = [0u8; 5];
        let n = file.read(&cx, &mut buf, 0).unwrap();
        assert_eq!(n, 5);
        assert_eq!(&buf, b"hello");
    }

    #[test]
    fn test_memory_vfs_write_read_1mb() {
        let cx = Cx::new();
        let vfs = make_vfs();
        let path = Path::new("one_mb.db");
        let flags = VfsOpenFlags::MAIN_DB | VfsOpenFlags::CREATE | VfsOpenFlags::READWRITE;

        let payload = (0..(1024 * 1024))
            .map(|idx| u8::try_from(idx % 251).expect("mod value must fit in u8"))
            .collect::<Vec<_>>();

        let (file, _) = vfs.open(&cx, Some(path), flags).unwrap();
        file.write(&cx, &payload, 0).unwrap();
        assert_eq!(file.file_size(&cx).unwrap(), payload.len() as u64);

        let mut roundtrip = vec![0_u8; payload.len()];
        let read = file.read(&cx, &mut roundtrip, 0).unwrap();
        assert_eq!(read, payload.len());
        assert_eq!(roundtrip, payload);
    }

    #[test]
    fn read_past_end_zeroes() {
        let cx = Cx::new();
        let vfs = make_vfs();
        let path = Path::new("test.db");
        let flags = VfsOpenFlags::MAIN_DB | VfsOpenFlags::CREATE | VfsOpenFlags::READWRITE;

        let (file, _) = vfs.open(&cx, Some(path), flags).unwrap();
        file.write(&cx, b"hi", 0).unwrap();

        let mut buf = [0xFFu8; 10];
        let n = file.read(&cx, &mut buf, 0).unwrap();
        assert_eq!(n, 2);
        assert_eq!(&buf[..2], b"hi");
        assert!(buf[2..].iter().all(|&b| b == 0));
    }

    #[test]
    fn read_from_empty_file() {
        let cx = Cx::new();
        let vfs = make_vfs();
        let path = Path::new("empty.db");
        let flags = VfsOpenFlags::MAIN_DB | VfsOpenFlags::CREATE | VfsOpenFlags::READWRITE;

        let (file, _) = vfs.open(&cx, Some(path), flags).unwrap();

        let mut buf = [0xFFu8; 4];
        let n = file.read(&cx, &mut buf, 0).unwrap();
        assert_eq!(n, 0);
        assert!(buf.iter().all(|&b| b == 0));
    }

    #[test]
    fn write_extends_file() {
        let cx = Cx::new();
        let vfs = make_vfs();
        let flags = VfsOpenFlags::MAIN_DB | VfsOpenFlags::CREATE | VfsOpenFlags::READWRITE;

        let (file, _) = vfs.open(&cx, Some(Path::new("test.db")), flags).unwrap();

        file.write(&cx, b"world", 10).unwrap();
        assert_eq!(file.file_size(&cx).unwrap(), 15);

        let mut buf = [0xFFu8; 15];
        file.read(&cx, &mut buf, 0).unwrap();
        assert!(buf[..10].iter().all(|&b| b == 0));
        assert_eq!(&buf[10..], b"world");
    }

    #[test]
    fn truncate() {
        let cx = Cx::new();
        let vfs = make_vfs();
        let flags = VfsOpenFlags::MAIN_DB | VfsOpenFlags::CREATE | VfsOpenFlags::READWRITE;

        let (mut file, _) = vfs.open(&cx, Some(Path::new("test.db")), flags).unwrap();
        file.write(&cx, b"hello world", 0).unwrap();
        assert_eq!(file.file_size(&cx).unwrap(), 11);

        file.truncate(&cx, 5).unwrap();
        assert_eq!(file.file_size(&cx).unwrap(), 5);

        let mut buf = [0u8; 5];
        file.read(&cx, &mut buf, 0).unwrap();
        assert_eq!(&buf, b"hello");
    }

    #[test]
    fn test_memory_vfs_truncate() {
        let cx = Cx::new();
        let vfs = make_vfs();
        let flags = VfsOpenFlags::MAIN_DB | VfsOpenFlags::CREATE | VfsOpenFlags::READWRITE;

        let payload = vec![0xAB_u8; 1024 * 1024];
        let (mut file, _) = vfs
            .open(&cx, Some(Path::new("truncate_1mb.db")), flags)
            .unwrap();
        file.write(&cx, &payload, 0).unwrap();

        file.truncate(&cx, 512 * 1024).unwrap();
        assert_eq!(file.file_size(&cx).unwrap(), 512 * 1024);

        let mut buf = vec![0_u8; 512 * 1024];
        let n = file.read(&cx, &mut buf, 0).unwrap();
        assert_eq!(n, 512 * 1024);
        assert!(buf.iter().all(|byte| *byte == 0xAB));
    }

    #[test]
    fn open_nonexistent_without_create_fails() {
        let cx = Cx::new();
        let vfs = make_vfs();
        let flags = VfsOpenFlags::MAIN_DB | VfsOpenFlags::READWRITE;

        let result = vfs.open(&cx, Some(Path::new("nope.db")), flags);
        assert!(result.is_err());
    }

    #[test]
    fn delete_file() {
        let cx = Cx::new();
        let vfs = make_vfs();
        let path = Path::new("test.db");
        let flags = VfsOpenFlags::MAIN_DB | VfsOpenFlags::CREATE | VfsOpenFlags::READWRITE;

        let (mut file, _) = vfs.open(&cx, Some(path), flags).unwrap();
        file.write(&cx, b"data", 0).unwrap();
        file.close(&cx).unwrap();

        assert!(vfs.access(&cx, path, AccessFlags::EXISTS).unwrap());
        vfs.delete(&cx, path, false).unwrap();
        assert!(!vfs.access(&cx, path, AccessFlags::EXISTS).unwrap());
    }

    #[test]
    fn delete_on_close() {
        let cx = Cx::new();
        let vfs = make_vfs();
        let path = Path::new("temp.db");
        let flags = VfsOpenFlags::MAIN_DB
            | VfsOpenFlags::CREATE
            | VfsOpenFlags::READWRITE
            | VfsOpenFlags::DELETEONCLOSE;

        let (mut file, _) = vfs.open(&cx, Some(path), flags).unwrap();
        file.write(&cx, b"temp data", 0).unwrap();
        assert!(vfs.access(&cx, path, AccessFlags::EXISTS).unwrap());

        file.close(&cx).unwrap();
        assert!(!vfs.access(&cx, path, AccessFlags::EXISTS).unwrap());
    }

    #[test]
    fn temp_file_auto_naming() {
        let cx = Cx::new();
        let vfs = make_vfs();
        let flags = VfsOpenFlags::TEMP_DB | VfsOpenFlags::CREATE | VfsOpenFlags::READWRITE;

        let (mut file1, _) = vfs.open(&cx, None, flags).unwrap();
        let (mut file2, _) = vfs.open(&cx, None, flags).unwrap();

        file1.write(&cx, b"file1", 0).unwrap();
        file2.write(&cx, b"file2", 0).unwrap();

        let mut buf = [0u8; 5];
        file1.read(&cx, &mut buf, 0).unwrap();
        assert_eq!(&buf, b"file1");

        file2.read(&cx, &mut buf, 0).unwrap();
        assert_eq!(&buf, b"file2");

        assert_eq!(vfs.inner.lock().unwrap().files.len(), 2);
        file1.close(&cx).unwrap();
        file2.close(&cx).unwrap();
        assert_eq!(
            vfs.inner.lock().unwrap().files.len(),
            0,
            "anonymous temp files must be deleted on close"
        );
    }

    #[test]
    fn shared_file_across_handles() {
        let cx = Cx::new();
        let vfs = make_vfs();
        let path = Path::new("shared.db");
        let flags = VfsOpenFlags::MAIN_DB | VfsOpenFlags::CREATE | VfsOpenFlags::READWRITE;

        let (file1, _) = vfs.open(&cx, Some(path), flags).unwrap();
        file1.write(&cx, b"shared data", 0).unwrap();

        let open_flags = VfsOpenFlags::MAIN_DB | VfsOpenFlags::READWRITE;
        let (file2, _) = vfs.open(&cx, Some(path), open_flags).unwrap();
        let mut buf = [0u8; 11];
        let n = file2.read(&cx, &mut buf, 0).unwrap();
        assert_eq!(n, 11);
        assert_eq!(&buf, b"shared data");
    }

    #[test]
    fn full_pathname() {
        let cx = Cx::new();
        let vfs = make_vfs();
        let resolved = vfs.full_pathname(&cx, Path::new("test.db")).unwrap();
        assert!(resolved.is_absolute());

        let already_abs_input = std::env::current_dir().unwrap().join("tmp").join("test.db");
        let already_abs = vfs.full_pathname(&cx, &already_abs_input).unwrap();
        assert_eq!(already_abs, already_abs_input);
    }

    #[test]
    fn locking() {
        let cx = Cx::new();
        let vfs = make_vfs();
        let flags = VfsOpenFlags::MAIN_DB | VfsOpenFlags::CREATE | VfsOpenFlags::READWRITE;
        let (mut file, _) = vfs.open(&cx, Some(Path::new("lock.db")), flags).unwrap();

        file.lock(&cx, LockLevel::Shared).unwrap();
        file.lock(&cx, LockLevel::Reserved).unwrap();
        file.lock(&cx, LockLevel::Exclusive).unwrap();

        assert!(!file.check_reserved_lock(&cx).unwrap());

        file.unlock(&cx, LockLevel::Shared).unwrap();
        file.unlock(&cx, LockLevel::None).unwrap();
    }

    #[test]
    fn sync_is_noop() {
        let cx = Cx::new();
        let vfs = make_vfs();
        let flags = VfsOpenFlags::MAIN_DB | VfsOpenFlags::CREATE | VfsOpenFlags::READWRITE;
        let (mut file, _) = vfs.open(&cx, Some(Path::new("sync.db")), flags).unwrap();
        file.sync(&cx, SyncFlags::FULL).unwrap();
    }

    #[test]
    fn write_overwrite() {
        let cx = Cx::new();
        let vfs = make_vfs();
        let flags = VfsOpenFlags::MAIN_DB | VfsOpenFlags::CREATE | VfsOpenFlags::READWRITE;
        let (file, _) = vfs.open(&cx, Some(Path::new("test.db")), flags).unwrap();

        file.write(&cx, b"AAAAAAAAAA", 0).unwrap();
        file.write(&cx, b"BB", 3).unwrap();

        let mut buf = [0u8; 10];
        file.read(&cx, &mut buf, 0).unwrap();
        assert_eq!(&buf, b"AAABBAAAAA");
    }

    #[test]
    fn vfs_name() {
        let vfs = make_vfs();
        assert_eq!(vfs.name(), "memory");
    }

    #[test]
    fn vfs_default_current_time() {
        let cx = Cx::new();
        let vfs = make_vfs();
        // Use deterministic time from Cx (no ambient authority).
        cx.set_unix_millis_for_testing(1_700_000_000_000);
        let time = vfs.current_time(&cx);
        #[allow(clippy::cast_precision_loss)]
        let expected = 2_440_587.5 + ((1_700_000_000_000_f64 / 1000.0) / 86_400.0);
        assert!(
            (time - expected).abs() < 1e-9,
            "unexpected julian day: got={time} expected≈{expected}"
        );
    }

    #[test]
    fn vfs_default_randomness() {
        let cx = Cx::new();
        let vfs = make_vfs();
        let mut buf1 = [0u8; 16];
        let mut buf2 = [0u8; 16];
        vfs.randomness(&cx, &mut buf1);
        vfs.randomness(&cx, &mut buf2);
        assert_ne!(buf1, buf2);
    }

    #[test]
    fn page_read_write_roundtrip() {
        let cx = Cx::new();
        let vfs = make_vfs();
        let flags = VfsOpenFlags::MAIN_DB | VfsOpenFlags::CREATE | VfsOpenFlags::READWRITE;
        let (file, _) = vfs.open(&cx, Some(Path::new("pages.db")), flags).unwrap();

        let page1 = vec![0xAA_u8; 4096];
        let page2 = vec![0xBB_u8; 4096];

        file.write(&cx, &page1, 0).unwrap();
        file.write(&cx, &page2, 4096).unwrap();
        assert_eq!(file.file_size(&cx).unwrap(), 8192);

        let mut buf = vec![0u8; 4096];
        file.read(&cx, &mut buf, 0).unwrap();
        assert!(buf.iter().all(|&b| b == 0xAA));

        file.read(&cx, &mut buf, 4096).unwrap();
        assert!(buf.iter().all(|&b| b == 0xBB));
    }

    #[test]
    fn clone_vfs_shares_state() {
        let cx = Cx::new();
        let vfs1 = make_vfs();
        let vfs2 = vfs1.clone();
        let flags = VfsOpenFlags::MAIN_DB | VfsOpenFlags::CREATE | VfsOpenFlags::READWRITE;

        let (file, _) = vfs1.open(&cx, Some(Path::new("shared.db")), flags).unwrap();
        file.write(&cx, b"from vfs1", 0).unwrap();

        // vfs2 should see the same file since they share inner state.
        let open_flags = VfsOpenFlags::MAIN_DB | VfsOpenFlags::READWRITE;
        let (file2, _) = vfs2
            .open(&cx, Some(Path::new("shared.db")), open_flags)
            .unwrap();
        let mut buf = [0u8; 9];
        let n = file2.read(&cx, &mut buf, 0).unwrap();
        assert_eq!(n, 9);
        assert_eq!(&buf, b"from vfs1");
    }

    #[test]
    fn write_zero_bytes() {
        let cx = Cx::new();
        let vfs = make_vfs();
        let flags = VfsOpenFlags::MAIN_DB | VfsOpenFlags::CREATE | VfsOpenFlags::READWRITE;
        let (file, _) = vfs.open(&cx, Some(Path::new("zero.db")), flags).unwrap();

        file.write(&cx, b"abc", 0).unwrap();
        file.write(&cx, b"", 0).unwrap(); // zero-length write
        assert_eq!(file.file_size(&cx).unwrap(), 3);

        let mut buf = [0u8; 3];
        file.read(&cx, &mut buf, 0).unwrap();
        assert_eq!(&buf, b"abc");
    }

    #[test]
    fn write_offset_overflow_returns_error() {
        let cx = Cx::new();
        let vfs = make_vfs();
        let flags = VfsOpenFlags::MAIN_DB | VfsOpenFlags::CREATE | VfsOpenFlags::READWRITE;
        let (file, _) = vfs
            .open(&cx, Some(Path::new("overflow_offset.db")), flags)
            .unwrap();

        let err = file.write(&cx, b"ab", u64::MAX).unwrap_err();
        assert!(matches!(err, FrankenError::OutOfRange { .. }));
    }

    #[test]
    fn read_offset_overflow_returns_error() {
        let cx = Cx::new();
        let vfs = make_vfs();
        let flags = VfsOpenFlags::MAIN_DB | VfsOpenFlags::CREATE | VfsOpenFlags::READWRITE;
        let (file, _) = vfs
            .open(&cx, Some(Path::new("read_overflow_offset.db")), flags)
            .unwrap();

        let mut buf = [0_u8; 2];
        let err = file.read(&cx, &mut buf, u64::MAX).unwrap_err();
        assert!(matches!(err, FrankenError::OutOfRange { .. }));
    }

    #[test]
    fn write_page_batch_offset_overflow_returns_error() {
        let cx = Cx::new();
        let vfs = make_vfs();
        let flags = VfsOpenFlags::MAIN_DB | VfsOpenFlags::CREATE | VfsOpenFlags::READWRITE;
        let (file, _) = vfs
            .open(&cx, Some(Path::new("batch_overflow_offset.db")), flags)
            .unwrap();

        let err = file
            .write_page_batch(&cx, &[(u64::MAX, &[1_u8, 2_u8][..])])
            .unwrap_err();
        assert!(matches!(err, FrankenError::OutOfRange { .. }));
    }

    #[test]
    fn read_zero_bytes() {
        let cx = Cx::new();
        let vfs = make_vfs();
        let flags = VfsOpenFlags::MAIN_DB | VfsOpenFlags::CREATE | VfsOpenFlags::READWRITE;
        let (file, _) = vfs.open(&cx, Some(Path::new("rz.db")), flags).unwrap();

        file.write(&cx, b"data", 0).unwrap();
        let mut buf = [];
        let n = file.read(&cx, &mut buf, 0).unwrap();
        assert_eq!(n, 0);
    }

    #[test]
    fn read_at_exact_end() {
        let cx = Cx::new();
        let vfs = make_vfs();
        let flags = VfsOpenFlags::MAIN_DB | VfsOpenFlags::CREATE | VfsOpenFlags::READWRITE;
        let (file, _) = vfs.open(&cx, Some(Path::new("end.db")), flags).unwrap();

        file.write(&cx, b"12345", 0).unwrap();
        let mut buf = [0xFFu8; 4];
        let n = file.read(&cx, &mut buf, 5).unwrap();
        assert_eq!(n, 0);
        assert!(buf.iter().all(|&b| b == 0));
    }

    #[test]
    fn truncate_to_zero() {
        let cx = Cx::new();
        let vfs = make_vfs();
        let flags = VfsOpenFlags::MAIN_DB | VfsOpenFlags::CREATE | VfsOpenFlags::READWRITE;
        let (mut file, _) = vfs.open(&cx, Some(Path::new("tz.db")), flags).unwrap();

        file.write(&cx, b"content", 0).unwrap();
        file.truncate(&cx, 0).unwrap();
        assert_eq!(file.file_size(&cx).unwrap(), 0);
    }

    #[test]
    fn truncate_growth_zero_fills_and_respects_capacity() {
        let cx = Cx::new();
        let vfs = MemoryVfs::new_with_config(MemoryVfsConfig {
            initial_reserve_bytes: 0,
            growth_chunk_bytes: 1,
            max_bytes: Some(8),
        });
        let flags = VfsOpenFlags::MAIN_DB | VfsOpenFlags::CREATE | VfsOpenFlags::READWRITE;
        let (mut file, _) = vfs.open(&cx, Some(Path::new("tb.db")), flags).unwrap();

        file.write(&cx, b"history", 0).unwrap();
        file.truncate(&cx, 2).unwrap();
        file.truncate(&cx, 7).unwrap();
        let mut bytes = [0xff; 7];
        assert_eq!(file.read(&cx, &mut bytes, 0).unwrap(), bytes.len());
        assert_eq!(&bytes, b"hi\0\0\0\0\0");
        let before = vfs.usage_snapshot().unwrap();
        assert_eq!(before.file_bytes, 7);
        assert!(matches!(
            file.truncate(&cx, 9),
            Err(FrankenError::OutOfMemory)
        ));
        assert_eq!(vfs.usage_snapshot().unwrap(), before);
        assert_eq!(file.file_size(&cx).unwrap(), 7);
    }

    #[test]
    fn close_without_delete_preserves_file() {
        let cx = Cx::new();
        let vfs = make_vfs();
        let path = Path::new("keep.db");
        let flags = VfsOpenFlags::MAIN_DB | VfsOpenFlags::CREATE | VfsOpenFlags::READWRITE;

        let (mut file, _) = vfs.open(&cx, Some(path), flags).unwrap();
        file.write(&cx, b"persist", 0).unwrap();
        file.close(&cx).unwrap();

        assert!(vfs.access(&cx, path, AccessFlags::EXISTS).unwrap());
    }

    #[test]
    fn shm_map_roundtrip_shared_between_handles() {
        let cx = Cx::new();
        let vfs = make_vfs();
        let flags = VfsOpenFlags::MAIN_DB | VfsOpenFlags::CREATE | VfsOpenFlags::READWRITE;
        let (mut file1, _) = vfs.open(&cx, Some(Path::new("shm.db")), flags).unwrap();
        let (mut file2, _) = vfs.open(&cx, Some(Path::new("shm.db")), flags).unwrap();

        let region1 = file1.shm_map(&cx, 0, 64, true).unwrap();
        {
            let mut g = region1.lock();
            g[0] = 0xAA;
            g[1] = 0xBB;
        }

        let region2 = file2.shm_map(&cx, 0, 64, true).unwrap();
        let (b0, b1) = {
            let g2 = region2.lock();
            (g2[0], g2[1])
        };
        assert_eq!(b0, 0xAA);
        assert_eq!(b1, 0xBB);
    }

    /// bd-ioq6x R2b, in-process on the memory VFS: a handle that wins the
    /// first-attach EXCLUSIVE try keeps every other attacher out (refused
    /// with `Busy`, for the caller's busy handling to retry) until it
    /// downgrades; the refused attacher gets in after the downgrade; and a
    /// try made while another handle is attached does not win.
    #[test]
    fn first_attach_exclusive_holds_other_attachers_until_downgrade() {
        let cx = Cx::new();
        let vfs = make_vfs();
        let flags = VfsOpenFlags::MAIN_DB | VfsOpenFlags::CREATE | VfsOpenFlags::READWRITE;
        let (mut first, _) = vfs.open(&cx, Some(Path::new("r2b.db")), flags).unwrap();
        first.request_first_attach_exclusive();
        first.shm_map(&cx, 0, 64, true).unwrap();
        assert!(
            first.holds_first_attach_exclusive(),
            "the sole attacher's requested try must win"
        );

        let (mut impatient, _) = vfs.open(&cx, Some(Path::new("r2b.db")), flags).unwrap();
        assert!(
            matches!(impatient.shm_map(&cx, 0, 64, true), Err(FrankenError::Busy)),
            "bd-ioq6x: no attach while the first attacher holds the claim"
        );

        // A retry while the claim is still held is refused again.
        assert!(
            matches!(impatient.shm_map(&cx, 0, 64, true), Err(FrankenError::Busy)),
            "bd-ioq6x: no attach on retry before the downgrade"
        );
        first.end_first_attach_exclusive(&cx).unwrap();
        assert!(!first.holds_first_attach_exclusive());
        impatient
            .shm_map(&cx, 0, 64, true)
            .expect("bd-ioq6x: the refused attacher gets in after the downgrade");

        let (mut late, _) = vfs.open(&cx, Some(Path::new("r2b.db")), flags).unwrap();
        late.request_first_attach_exclusive();
        late.shm_map(&cx, 0, 64, true).unwrap();
        assert!(
            !late.holds_first_attach_exclusive(),
            "bd-ioq6x: a try made while others are attached must not win"
        );
    }

    #[test]
    fn shm_map_extend_false_rejects_missing_region() {
        let cx = Cx::new();
        let vfs = make_vfs();
        let flags = VfsOpenFlags::MAIN_DB | VfsOpenFlags::CREATE | VfsOpenFlags::READWRITE;
        let (mut file, _) = vfs
            .open(&cx, Some(Path::new("shm_missing.db")), flags)
            .unwrap();

        let err = file.shm_map(&cx, 2, 64, false).unwrap_err();
        assert!(matches!(err, FrankenError::CannotOpen { .. }));
    }

    #[test]
    fn shm_map_existing_region_grows_on_larger_extend_request() {
        let cx = Cx::new();
        let vfs = make_vfs();
        let flags = VfsOpenFlags::MAIN_DB | VfsOpenFlags::CREATE | VfsOpenFlags::READWRITE;
        let (mut file, _) = vfs
            .open(&cx, Some(Path::new("shm_grow.db")), flags)
            .unwrap();

        let region_small = file.shm_map(&cx, 0, 64, true).unwrap();
        {
            let mut guard = region_small.lock();
            guard[0] = 0x11;
            guard[63] = 0x22;
        }

        let region_big = file.shm_map(&cx, 0, 128, true).unwrap();
        assert_eq!(region_big.len(), 128);
        {
            let guard = region_big.lock();
            assert_eq!(guard[0], 0x11);
            assert_eq!(guard[63], 0x22);
            assert_eq!(guard[127], 0x00);
            drop(guard);
        }
    }

    #[test]
    fn shm_lock_shared_and_exclusive_conflict() {
        let cx = Cx::new();
        let vfs = make_vfs();
        let flags = VfsOpenFlags::MAIN_DB | VfsOpenFlags::CREATE | VfsOpenFlags::READWRITE;
        let (mut file1, _) = vfs
            .open(&cx, Some(Path::new("shm_lock.db")), flags)
            .unwrap();
        let (mut file2, _) = vfs
            .open(&cx, Some(Path::new("shm_lock.db")), flags)
            .unwrap();

        file1
            .shm_lock(&cx, 0, 1, SQLITE_SHM_LOCK | SQLITE_SHM_SHARED)
            .unwrap();
        file2
            .shm_lock(&cx, 0, 1, SQLITE_SHM_LOCK | SQLITE_SHM_SHARED)
            .unwrap();

        let err = file2
            .shm_lock(&cx, 0, 1, SQLITE_SHM_LOCK | SQLITE_SHM_EXCLUSIVE)
            .unwrap_err();
        assert!(matches!(err, FrankenError::Busy));

        file2
            .shm_lock(&cx, 0, 1, SQLITE_SHM_UNLOCK | SQLITE_SHM_SHARED)
            .unwrap();
        file1
            .shm_lock(&cx, 0, 1, SQLITE_SHM_UNLOCK | SQLITE_SHM_SHARED)
            .unwrap();

        file2
            .shm_lock(&cx, 0, 1, SQLITE_SHM_LOCK | SQLITE_SHM_EXCLUSIVE)
            .unwrap();
        file2
            .shm_lock(&cx, 0, 1, SQLITE_SHM_UNLOCK | SQLITE_SHM_EXCLUSIVE)
            .unwrap();
    }

    #[test]
    fn close_releases_shm_locks() {
        let cx = Cx::new();
        let vfs = make_vfs();
        let flags = VfsOpenFlags::MAIN_DB | VfsOpenFlags::CREATE | VfsOpenFlags::READWRITE;
        let (mut file1, _) = vfs
            .open(&cx, Some(Path::new("shm_close.db")), flags)
            .unwrap();
        let (mut file2, _) = vfs
            .open(&cx, Some(Path::new("shm_close.db")), flags)
            .unwrap();

        file1
            .shm_lock(&cx, 0, 1, SQLITE_SHM_LOCK | SQLITE_SHM_EXCLUSIVE)
            .unwrap();
        file1.close(&cx).unwrap();

        file2
            .shm_lock(&cx, 0, 1, SQLITE_SHM_LOCK | SQLITE_SHM_EXCLUSIVE)
            .unwrap();
    }

    #[test]
    fn drop_releases_shm_locks_and_owner_registration() {
        let cx = Cx::new();
        let vfs = make_vfs();
        let path = Path::new("shm_drop.db");
        let shm_path = sqlite_shm_path(path);
        let flags = VfsOpenFlags::MAIN_DB | VfsOpenFlags::CREATE | VfsOpenFlags::READWRITE;
        let (mut file1, _) = vfs.open(&cx, Some(path), flags).unwrap();
        let (mut file2, _) = vfs.open(&cx, Some(path), flags).unwrap();

        let _region1 = file1.shm_map(&cx, 0, 64, true).unwrap();
        file1
            .shm_lock(&cx, 0, 1, SQLITE_SHM_LOCK | SQLITE_SHM_EXCLUSIVE)
            .unwrap();
        drop(file1);

        // A handle that leaves scope without xClose must not strand either
        // its exclusive slot or its owner reference.
        let _region2 = file2.shm_map(&cx, 0, 64, true).unwrap();
        file2
            .shm_lock(&cx, 0, 1, SQLITE_SHM_LOCK | SQLITE_SHM_EXCLUSIVE)
            .unwrap();
        file2
            .shm_lock(&cx, 0, 1, SQLITE_SHM_UNLOCK | SQLITE_SHM_EXCLUSIVE)
            .unwrap();
        drop(file2);

        assert!(
            !vfs.inner.lock().unwrap().shm.contains_key(&shm_path),
            "dropping the last mapped handle must remove orphaned SHM state"
        );
    }

    #[test]
    fn failed_shm_owner_cleanup_retains_exact_generation_for_retry() {
        let cx = Cx::new();
        let vfs = make_vfs();
        let path = Path::new("shm_cleanup_retry.db");
        let flags = VfsOpenFlags::MAIN_DB | VfsOpenFlags::CREATE | VfsOpenFlags::READWRITE;
        let (mut file, _) = vfs.open(&cx, Some(path), flags).unwrap();

        let _region = file.shm_map(&cx, 0, 64, true).unwrap();
        let shm_generation = Arc::clone(
            file.shm_info
                .as_ref()
                .expect("mapping SHM must retain its exact generation"),
        );
        let generation_to_poison = Arc::clone(&shm_generation);
        let poisoned = std::panic::catch_unwind(move || {
            let _guard = generation_to_poison
                .lock()
                .expect("SHM generation starts unpoisoned");
            panic!("poison SHM generation for retry test");
        });
        assert!(poisoned.is_err());

        assert!(
            file.release_shm_owner_state(false).is_err(),
            "a poisoned generation must make cleanup fail"
        );
        assert!(
            file.shm_info
                .as_ref()
                .is_some_and(|retained| Arc::ptr_eq(retained, &shm_generation)),
            "failed cleanup must retain the exact generation for a later retry"
        );

        shm_generation.clear_poison();
        file.release_shm_owner_state(false)
            .expect("cleanup must succeed after the transient failure clears");
        assert!(
            file.shm_info.is_none(),
            "terminal cleanup must forget the released SHM generation"
        );
    }

    #[test]
    fn dropping_detached_old_handle_does_not_remove_recreated_shm_generation() {
        let cx = Cx::new();
        let vfs = make_vfs();
        let path = Path::new("shm_recreate_drop_old.db");
        let flags = VfsOpenFlags::MAIN_DB | VfsOpenFlags::CREATE | VfsOpenFlags::READWRITE;
        let (mut old_file, _) = vfs.open(&cx, Some(path), flags).unwrap();
        let _old_region = old_file.shm_map(&cx, 0, 64, true).unwrap();
        old_file
            .shm_lock(&cx, 0, 1, SQLITE_SHM_LOCK | SQLITE_SHM_EXCLUSIVE)
            .unwrap();

        // Detach the old database/SHM generation, then create a replacement
        // at the same pathname before the final old handle is dropped.
        vfs.delete(&cx, path, false).unwrap();
        let (mut replacement, _) = vfs.open(&cx, Some(path), flags).unwrap();
        let _replacement_region = replacement.shm_map(&cx, 0, 64, true).unwrap();
        replacement
            .shm_lock(&cx, 0, 1, SQLITE_SHM_LOCK | SQLITE_SHM_EXCLUSIVE)
            .unwrap();

        drop(old_file);

        let (mut third, _) = vfs.open(&cx, Some(path), flags).unwrap();
        let _third_region = third.shm_map(&cx, 0, 64, true).unwrap();
        assert!(matches!(
            third.shm_lock(&cx, 0, 1, SQLITE_SHM_LOCK | SQLITE_SHM_EXCLUSIVE),
            Err(FrankenError::Busy)
        ));

        replacement
            .shm_lock(&cx, 0, 1, SQLITE_SHM_UNLOCK | SQLITE_SHM_EXCLUSIVE)
            .unwrap();
        third
            .shm_lock(&cx, 0, 1, SQLITE_SHM_LOCK | SQLITE_SHM_EXCLUSIVE)
            .unwrap();
    }

    #[test]
    fn shm_barrier_is_noop() {
        let cx = Cx::new();
        let vfs = make_vfs();
        let flags = VfsOpenFlags::MAIN_DB | VfsOpenFlags::CREATE | VfsOpenFlags::READWRITE;
        let (file, _) = vfs.open(&cx, Some(Path::new("shmb.db")), flags).unwrap();

        file.shm_barrier(); // should not panic
    }

    #[test]
    fn shm_unmap_succeeds() {
        let cx = Cx::new();
        let vfs = make_vfs();
        let flags = VfsOpenFlags::MAIN_DB | VfsOpenFlags::CREATE | VfsOpenFlags::READWRITE;
        let (mut file, _) = vfs.open(&cx, Some(Path::new("shmu.db")), flags).unwrap();

        file.shm_unmap(&cx, false).unwrap();
        file.shm_unmap(&cx, true).unwrap(); // idempotent
    }

    #[test]
    fn shm_unmap_delete_clears_registered_shm_state() {
        let cx = Cx::new();
        let vfs = make_vfs();
        let path = Path::new("shm_unmap_delete.db");
        let flags = VfsOpenFlags::MAIN_DB | VfsOpenFlags::CREATE | VfsOpenFlags::READWRITE;
        let (mut file, _) = vfs.open(&cx, Some(path), flags).unwrap();

        let shm_path = sqlite_shm_path(path);
        let _region = file.shm_map(&cx, 0, 64, true).unwrap();
        assert!(
            vfs.inner.lock().unwrap().shm.contains_key(&shm_path),
            "mapping SHM should register per-path SHM state"
        );

        file.shm_unmap(&cx, true).unwrap();
        assert!(
            !vfs.inner.lock().unwrap().shm.contains_key(&shm_path),
            "shm_unmap(delete=true) should clear the registered SHM state entry"
        );

        file.close(&cx).unwrap();
    }

    #[test]
    fn shm_unmap_delete_keeps_shared_state_while_other_owner_remains() {
        let cx = Cx::new();
        let vfs = make_vfs();
        let path = Path::new("shm_unmap_shared_delete.db");
        let flags = VfsOpenFlags::MAIN_DB | VfsOpenFlags::CREATE | VfsOpenFlags::READWRITE;
        let (mut file1, _) = vfs.open(&cx, Some(path), flags).unwrap();
        let (mut file2, _) = vfs.open(&cx, Some(path), flags).unwrap();

        let shm_path = sqlite_shm_path(path);
        let region1 = file1.shm_map(&cx, 0, 64, true).unwrap();
        {
            let mut guard = region1.lock();
            guard[0] = 0x5A;
        }
        let region2 = file2.shm_map(&cx, 0, 64, true).unwrap();
        assert_eq!(region2.lock()[0], 0x5A);

        file1.shm_unmap(&cx, true).unwrap();
        assert!(
            vfs.inner.lock().unwrap().shm.contains_key(&shm_path),
            "delete=true must not clear SHM state while another owner still references it"
        );

        let (mut file3, _) = vfs.open(&cx, Some(path), flags).unwrap();
        let region3 = file3.shm_map(&cx, 0, 64, true).unwrap();
        assert_eq!(
            region3.lock()[0],
            0x5A,
            "new handles must join the existing SHM node rather than a split replacement"
        );

        file2.shm_unmap(&cx, false).unwrap();
        assert!(
            vfs.inner.lock().unwrap().shm.contains_key(&shm_path),
            "shared SHM state should persist until the final owner unmaps"
        );

        file3.shm_unmap(&cx, false).unwrap();
        assert!(
            !vfs.inner.lock().unwrap().shm.contains_key(&shm_path),
            "shared SHM state should clear once the final owner releases it"
        );
    }

    #[test]
    fn delete_nonexistent_is_silent() {
        let cx = Cx::new();
        let vfs = make_vfs();
        // Deleting a path that doesn't exist should not error (HashMap::remove is a no-op).
        vfs.delete(&cx, Path::new("ghost.db"), false).unwrap();
    }

    #[test]
    fn delete_shm_path_clears_shm_state() {
        let cx = Cx::new();
        let vfs = make_vfs();
        let path = Path::new("shm_delete.db");
        let flags = VfsOpenFlags::MAIN_DB | VfsOpenFlags::CREATE | VfsOpenFlags::READWRITE;
        let (mut file, _) = vfs.open(&cx, Some(path), flags).unwrap();

        let shm_path = sqlite_shm_path(path);
        let _region = file.shm_map(&cx, 0, 64, true).unwrap();
        assert!(
            vfs.inner.lock().unwrap().shm.contains_key(&shm_path),
            "mapping SHM should register per-path SHM state"
        );

        vfs.delete(&cx, &shm_path, false).unwrap();
        assert!(
            !vfs.inner.lock().unwrap().shm.contains_key(&shm_path),
            "explicit SHM delete should clear the SHM state table entry"
        );

        file.close(&cx).unwrap();
    }

    #[test]
    fn delete_db_path_clears_derived_shm_state() {
        let cx = Cx::new();
        let vfs = make_vfs();
        let path = Path::new("db_delete.db");
        let flags = VfsOpenFlags::MAIN_DB | VfsOpenFlags::CREATE | VfsOpenFlags::READWRITE;
        let (mut file, _) = vfs.open(&cx, Some(path), flags).unwrap();

        let shm_path = sqlite_shm_path(path);
        let _region = file.shm_map(&cx, 0, 64, true).unwrap();
        assert!(
            vfs.inner.lock().unwrap().shm.contains_key(&shm_path),
            "mapping SHM should register per-path SHM state"
        );

        vfs.delete(&cx, path, false).unwrap();
        assert!(
            !vfs.inner.lock().unwrap().shm.contains_key(&shm_path),
            "deleting the main database path should also clear the derived SHM state entry"
        );

        file.close(&cx).unwrap();
    }

    #[test]
    fn new_file_size_is_zero() {
        let cx = Cx::new();
        let vfs = make_vfs();
        let flags = VfsOpenFlags::MAIN_DB | VfsOpenFlags::CREATE | VfsOpenFlags::READWRITE;
        let (file, _) = vfs
            .open(&cx, Some(Path::new("empty_sz.db")), flags)
            .unwrap();
        assert_eq!(file.file_size(&cx).unwrap(), 0);
    }

    #[test]
    fn open_with_create_adds_readwrite_flag() {
        let cx = Cx::new();
        let vfs = make_vfs();
        let flags = VfsOpenFlags::MAIN_DB | VfsOpenFlags::CREATE;
        let (_, out_flags) = vfs.open(&cx, Some(Path::new("flag.db")), flags).unwrap();
        assert!(out_flags.contains(VfsOpenFlags::READWRITE));
    }

    #[test]
    fn access_readwrite_on_existing_file() {
        let cx = Cx::new();
        let vfs = make_vfs();
        let flags = VfsOpenFlags::MAIN_DB | VfsOpenFlags::CREATE | VfsOpenFlags::READWRITE;

        let (file, _) = vfs.open(&cx, Some(Path::new("acc.db")), flags).unwrap();
        file.write(&cx, b"test", 0).unwrap();

        // MemoryVfs always returns true for access if file exists.
        assert!(
            vfs.access(&cx, Path::new("acc.db"), AccessFlags::READWRITE)
                .unwrap()
        );
    }

    #[test]
    fn access_nonexistent() {
        let cx = Cx::new();
        let vfs = make_vfs();
        assert!(
            !vfs.access(&cx, Path::new("nope.db"), AccessFlags::EXISTS)
                .unwrap()
        );
    }

    #[test]
    fn unlock_below_current_level_is_noop() {
        let cx = Cx::new();
        let vfs = make_vfs();
        let flags = VfsOpenFlags::MAIN_DB | VfsOpenFlags::CREATE | VfsOpenFlags::READWRITE;
        let (mut file, _) = vfs.open(&cx, Some(Path::new("unlock.db")), flags).unwrap();

        file.lock(&cx, LockLevel::Shared).unwrap();
        // Unlocking to a higher level should be a no-op.
        file.unlock(&cx, LockLevel::Exclusive).unwrap();
        // The lock level should remain at Shared (unlock doesn't escalate).
    }

    #[test]
    fn multiple_temp_files_distinct() {
        let cx = Cx::new();
        let vfs = make_vfs();
        let flags = VfsOpenFlags::TEMP_DB | VfsOpenFlags::CREATE | VfsOpenFlags::READWRITE;

        let (f1, _) = vfs.open(&cx, None, flags).unwrap();
        let (f2, _) = vfs.open(&cx, None, flags).unwrap();
        let (f3, _) = vfs.open(&cx, None, flags).unwrap();

        f1.write(&cx, b"one", 0).unwrap();
        f2.write(&cx, b"two", 0).unwrap();
        f3.write(&cx, b"three", 0).unwrap();

        let mut buf = [0u8; 5];
        f1.read(&cx, &mut buf, 0).unwrap();
        assert_eq!(&buf[..3], b"one");

        f2.read(&cx, &mut buf, 0).unwrap();
        assert_eq!(&buf[..3], b"two");

        f3.read(&cx, &mut buf, 0).unwrap();
        assert_eq!(&buf[..5], b"three");
    }

    #[test]
    fn full_pathname_relative_gets_root_prefix() {
        let cx = Cx::new();
        let vfs = make_vfs();
        let result = vfs.full_pathname(&cx, Path::new("foo/bar.db")).unwrap();
        let expected = std::env::current_dir().unwrap().join("foo/bar.db");
        assert_eq!(result, expected);
    }

    #[test]
    fn memory_vfs_default_trait() {
        let vfs = MemoryVfs::default();
        assert_eq!(vfs.name(), "memory");
    }

    #[test]
    fn concurrent_write_via_shared_handle() {
        let cx = Cx::new();
        let vfs = make_vfs();
        let flags = VfsOpenFlags::MAIN_DB | VfsOpenFlags::CREATE | VfsOpenFlags::READWRITE;

        let (f1, _) = vfs.open(&cx, Some(Path::new("conc.db")), flags).unwrap();
        f1.write(&cx, b"AAAA", 0).unwrap();

        // Open a second handle to the same file.
        let open_flags = VfsOpenFlags::MAIN_DB | VfsOpenFlags::READWRITE;
        let (f2, _) = vfs
            .open(&cx, Some(Path::new("conc.db")), open_flags)
            .unwrap();
        f2.write(&cx, b"BB", 1).unwrap();

        // Both handles should see the merged result.
        let mut buf = [0u8; 4];
        f1.read(&cx, &mut buf, 0).unwrap();
        assert_eq!(&buf, b"ABBA");
    }

    #[test]
    fn close_resets_lock_to_none() {
        let cx = Cx::new();
        let vfs = make_vfs();
        let flags = VfsOpenFlags::MAIN_DB | VfsOpenFlags::CREATE | VfsOpenFlags::READWRITE;
        let (mut file, _) = vfs.open(&cx, Some(Path::new("clr.db")), flags).unwrap();

        file.lock(&cx, LockLevel::Exclusive).unwrap();
        file.close(&cx).unwrap();
        // Internal lock_level should be reset to None after close.
        assert_eq!(file.lock_level, LockLevel::None);
    }

    #[test]
    fn lock_full_escalation_and_downgrade() {
        let cx = Cx::new();
        let vfs = make_vfs();
        let flags = VfsOpenFlags::MAIN_DB | VfsOpenFlags::CREATE | VfsOpenFlags::READWRITE;
        let (mut file, _) = vfs.open(&cx, Some(Path::new("esc.db")), flags).unwrap();

        // Full SQLite lock escalation: None → Shared → Reserved → Pending → Exclusive
        file.lock(&cx, LockLevel::Shared).unwrap();
        file.lock(&cx, LockLevel::Reserved).unwrap();
        file.lock(&cx, LockLevel::Pending).unwrap();
        file.lock(&cx, LockLevel::Exclusive).unwrap();

        // Full downgrade: Exclusive → Shared → None
        file.unlock(&cx, LockLevel::Shared).unwrap();
        file.unlock(&cx, LockLevel::None).unwrap();

        // The reservation disappears once the handle downgrades below it.
        assert!(!file.check_reserved_lock(&cx).unwrap());
    }

    #[test]
    fn sector_size_and_device_characteristics_defaults() {
        let cx = Cx::new();
        let vfs = make_vfs();
        let flags = VfsOpenFlags::MAIN_DB | VfsOpenFlags::CREATE | VfsOpenFlags::READWRITE;
        let (file, _) = vfs.open(&cx, Some(Path::new("dev.db")), flags).unwrap();

        assert_eq!(file.sector_size(), 4096);
        assert_eq!(file.device_characteristics(), 0);
    }

    #[test]
    fn sync_with_different_flags() {
        let cx = Cx::new();
        let vfs = make_vfs();
        let flags = VfsOpenFlags::MAIN_DB | VfsOpenFlags::CREATE | VfsOpenFlags::READWRITE;
        let (mut file, _) = vfs.open(&cx, Some(Path::new("sync2.db")), flags).unwrap();

        // All sync flag variants should be no-ops for MemoryVfs.
        file.sync(&cx, SyncFlags::NORMAL).unwrap();
        file.sync(&cx, SyncFlags::FULL).unwrap();
        file.sync(&cx, SyncFlags::DATAONLY).unwrap();
    }

    #[test]
    fn write_page_batch_applies_multiple_writes() {
        let cx = Cx::new();
        let vfs = make_vfs();
        let flags = VfsOpenFlags::MAIN_DB | VfsOpenFlags::CREATE | VfsOpenFlags::READWRITE;
        let (file, _) = vfs
            .open(&cx, Some(Path::new("batch_write.db")), flags)
            .unwrap();

        file.write(&cx, b"01234567", 0).unwrap();
        file.write_page_batch(&cx, &[(2, &b"AB"[..]), (8, &b"XYZ"[..])])
            .unwrap();

        let mut buf = [0_u8; 11];
        file.read(&cx, &mut buf, 0).unwrap();
        assert_eq!(&buf, b"01AB4567XYZ");
    }

    #[test]
    fn test_locking_contention() {
        let cx = Cx::new();
        let vfs = make_vfs();
        let flags = VfsOpenFlags::MAIN_DB | VfsOpenFlags::CREATE | VfsOpenFlags::READWRITE;
        let path = Path::new("contention.db");

        let (mut f1, _) = vfs.open(&cx, Some(path), flags).unwrap();
        let (mut f2, _) = vfs.open(&cx, Some(path), flags).unwrap();

        // MemoryVfs locking is intentionally non-serializing: locks are local
        // compatibility state while page-level MVCC owns writer conflicts.
        f1.lock(&cx, LockLevel::Shared).unwrap();
        f2.lock(&cx, LockLevel::Shared).unwrap();

        f1.lock(&cx, LockLevel::Reserved).unwrap();
        f2.lock(&cx, LockLevel::Reserved).unwrap();
        assert!(!f2.check_reserved_lock(&cx).unwrap());
        assert!(!f1.check_reserved_lock(&cx).unwrap());

        f1.lock(&cx, LockLevel::Exclusive).unwrap();
        f2.lock(&cx, LockLevel::Exclusive).unwrap();

        // Lock() should not downgrade.
        f1.lock(&cx, LockLevel::Shared).unwrap();
        assert_eq!(f1.lock_level, LockLevel::Exclusive);

        // Unlock() should downgrade.
        f1.unlock(&cx, LockLevel::None).unwrap();
        assert_eq!(f1.lock_level, LockLevel::None);
        f2.unlock(&cx, LockLevel::Shared).unwrap();
        assert_eq!(f2.lock_level, LockLevel::Shared);
    }

    #[test]
    fn external_snapshot_attempt_restores_exact_prior_level_idempotently() {
        let cx = Cx::new();
        let vfs = make_vfs();
        let flags = VfsOpenFlags::MAIN_DB | VfsOpenFlags::CREATE | VfsOpenFlags::READWRITE;
        let (mut file, _) = vfs
            .open(&cx, Some(Path::new("snapshot_attempt.db")), flags)
            .unwrap();

        file.restore_external_shared_snapshot_attempt(&cx).unwrap();
        file.lock(&cx, LockLevel::Reserved).unwrap();
        file.lock_external_shared_snapshot(&cx).unwrap();
        assert_eq!(file.lock_level, LockLevel::Reserved);
        assert_eq!(
            file.external_shared_snapshot_prior_level,
            Some(LockLevel::Reserved)
        );

        file.restore_external_shared_snapshot_attempt(&cx).unwrap();
        assert_eq!(file.lock_level, LockLevel::Reserved);
        assert_eq!(file.external_shared_snapshot_prior_level, None);
        file.restore_external_shared_snapshot_attempt(&cx).unwrap();
        assert_eq!(file.lock_level, LockLevel::Reserved);

        file.unlock(&cx, LockLevel::None).unwrap();
        file.lock_external_shared_snapshot(&cx).unwrap();
        assert_eq!(file.lock_level, LockLevel::Shared);
        file.restore_external_shared_snapshot_attempt(&cx).unwrap();
        assert_eq!(file.lock_level, LockLevel::None);
    }

    #[test]
    fn external_wal_recovery_refusal_preserves_memory_state() {
        let cx = Cx::new();
        let vfs = make_vfs();
        let flags = VfsOpenFlags::MAIN_DB | VfsOpenFlags::CREATE | VfsOpenFlags::READWRITE;
        let (mut file, _) = vfs
            .open(&cx, Some(Path::new("recovery_refusal.db")), flags)
            .unwrap();
        file.write(&cx, b"unchanged", 0).unwrap();
        for baseline in [LockLevel::None, LockLevel::Shared, LockLevel::Reserved] {
            file.lock(&cx, baseline).unwrap();
            assert!(matches!(
                file.owns_external_wal_append_write(&cx),
                Err(FrankenError::Unsupported)
            ));
            assert!(matches!(
                file.lock_external_wal_recovery(&cx),
                Err(FrankenError::Unsupported)
            ));
            file.restore_external_maintenance_attempt(&cx).unwrap();
            assert_eq!(file.lock_level, baseline);
            assert!(file.external_maintenance_attempt.is_none());
            assert!(file.external_shared_snapshot_prior_level.is_none());
            assert!(file.external_wal_append_prior_level.is_none());
            assert!(file.shm_info.is_none());
            let mut bytes = [0_u8; 9];
            assert_eq!(file.read(&cx, &mut bytes, 0).unwrap(), bytes.len());
            assert_eq!(&bytes, b"unchanged");
            file.unlock(&cx, LockLevel::None).unwrap();
        }
        let cancelled = Cx::new();
        cancelled.cancel();
        assert!(matches!(
            file.owns_external_wal_append_write(&cancelled),
            Err(FrankenError::Abort)
        ));
        assert!(matches!(
            file.lock_external_wal_recovery(&cancelled),
            Err(FrankenError::Abort)
        ));
        assert_eq!(file.lock_level, LockLevel::None);
        assert!(file.external_maintenance_attempt.is_none());
        assert!(file.shm_info.is_none());
        file.close(&cx).unwrap();
    }

    #[test]
    fn external_wal_append_does_not_serialize_memory_writers() {
        let cx = Cx::new();
        let vfs = make_vfs();
        let flags = VfsOpenFlags::MAIN_DB | VfsOpenFlags::CREATE | VfsOpenFlags::READWRITE;
        let path = Path::new("append_non_serializing.db");
        let (mut first, _) = vfs.open(&cx, Some(path), flags).unwrap();
        let (mut second, _) = vfs.open(&cx, Some(path), flags).unwrap();
        let (mut slot_owner, _) = vfs.open(&cx, Some(path), flags).unwrap();
        slot_owner
            .shm_lock(
                &cx,
                WAL_WRITE_LOCK,
                1,
                SQLITE_SHM_LOCK | SQLITE_SHM_EXCLUSIVE,
            )
            .unwrap();

        first.lock_external_wal_append(&cx).unwrap();
        second.lock_external_wal_append(&cx).unwrap();
        for writer in [&mut first, &mut second] {
            assert!(matches!(
                writer.owns_external_wal_append_write(&cx),
                Err(FrankenError::Unsupported)
            ));
            assert!(matches!(
                writer.lock_external_wal_recovery(&cx),
                Err(FrankenError::Unsupported)
            ));
            assert_eq!(
                writer.external_wal_append_prior_level,
                Some(LockLevel::None)
            );
            assert!(writer.external_maintenance_attempt.is_none());
            writer.restore_external_maintenance_attempt(&cx).unwrap();
        }
        assert_eq!(first.lock_level, LockLevel::Reserved);
        assert_eq!(second.lock_level, LockLevel::Reserved);
        assert!(first.shm_info.is_none());
        assert!(second.shm_info.is_none());
        assert!(!first.check_reserved_lock(&cx).unwrap());
        assert!(!second.check_reserved_lock(&cx).unwrap());

        first.restore_external_wal_append_attempt(&cx).unwrap();
        second.restore_external_wal_append_attempt(&cx).unwrap();
        slot_owner
            .shm_lock(
                &cx,
                WAL_WRITE_LOCK,
                1,
                SQLITE_SHM_UNLOCK | SQLITE_SHM_EXCLUSIVE,
            )
            .unwrap();
        assert_eq!(first.lock_level, LockLevel::None);
        assert_eq!(second.lock_level, LockLevel::None);
    }

    #[test]
    fn external_wal_append_restores_exact_baseline_and_outer_snapshot() {
        let cx = Cx::new();
        let vfs = make_vfs();
        let flags = VfsOpenFlags::MAIN_DB | VfsOpenFlags::CREATE | VfsOpenFlags::READWRITE;
        let (mut file, _) = vfs
            .open(&cx, Some(Path::new("append_baselines.db")), flags)
            .unwrap();
        file.restore_external_wal_append_attempt(&cx).unwrap();
        assert!(file.shm_info.is_none());

        for baseline in [
            LockLevel::None,
            LockLevel::Shared,
            LockLevel::Reserved,
            LockLevel::Pending,
            LockLevel::Exclusive,
        ] {
            file.lock(&cx, baseline).unwrap();
            file.lock_external_wal_append(&cx).unwrap();
            assert_eq!(file.external_wal_append_prior_level, Some(baseline));
            file.restore_external_wal_append_attempt(&cx).unwrap();
            file.restore_external_wal_append_attempt(&cx).unwrap();
            assert_eq!(file.lock_level, baseline);
            file.unlock(&cx, LockLevel::None).unwrap();
        }

        file.lock_external_shared_snapshot(&cx).unwrap();
        file.lock_external_wal_append(&cx).unwrap();
        assert!(file.restore_external_shared_snapshot_attempt(&cx).is_err());
        assert!(file.lock_external_wal_append(&cx).is_err());
        assert!(file.lock_external_shared_snapshot(&cx).is_err());
        assert!(file.lock_external_maintenance(&cx, true).is_err());
        assert!(file.shm_unmap(&cx, false).is_err());
        assert!(file.shm_unmap(&cx, true).is_err());
        assert_eq!(file.lock_level, LockLevel::Reserved);
        assert_eq!(
            file.external_shared_snapshot_prior_level,
            Some(LockLevel::None)
        );
        file.restore_external_wal_append_attempt(&cx).unwrap();
        assert_eq!(file.lock_level, LockLevel::Shared);
        file.restore_external_shared_snapshot_attempt(&cx).unwrap();
        assert_eq!(file.lock_level, LockLevel::None);

        file.lock_external_shared_snapshot(&cx).unwrap();
        file.lock_external_wal_append(&cx).unwrap();
        file.close(&cx).unwrap();
        assert_eq!(file.lock_level, LockLevel::None);
        assert!(file.external_wal_append_prior_level.is_none());
        assert!(file.external_shared_snapshot_prior_level.is_none());
    }

    #[test]
    fn external_wal_append_refuses_cancelled_or_maintenance_attempts() {
        let cx = Cx::new();
        let vfs = make_vfs();
        let flags = VfsOpenFlags::MAIN_DB | VfsOpenFlags::CREATE | VfsOpenFlags::READWRITE;
        let (mut file, _) = vfs
            .open(&cx, Some(Path::new("append_refusal.db")), flags)
            .unwrap();
        let cancelled = Cx::new();
        cancelled.cancel();
        assert!(file.lock_external_wal_append(&cancelled).is_err());
        file.restore_external_wal_append_attempt(&cx).unwrap();
        assert_eq!(file.lock_level, LockLevel::None);
        assert!(file.external_wal_append_prior_level.is_none());
        assert!(file.shm_info.is_none());

        file.lock_external_maintenance(&cx, false).unwrap();
        assert!(file.lock_external_wal_append(&cx).is_err());
        assert_eq!(file.lock_level, LockLevel::Exclusive);
        assert!(file.external_wal_append_prior_level.is_none());
        file.restore_external_maintenance_attempt(&cx).unwrap();
    }

    #[test]
    fn external_maintenance_partial_wal_acquisition_is_retry_restorable() {
        let cx = Cx::new();
        let vfs = make_vfs();
        let flags = VfsOpenFlags::MAIN_DB | VfsOpenFlags::CREATE | VfsOpenFlags::READWRITE;
        let path = Path::new("maintenance_partial.db");
        let (mut attempt, _) = vfs.open(&cx, Some(path), flags).unwrap();
        let (mut checkpoint_blocker, _) = vfs.open(&cx, Some(path), flags).unwrap();
        let (mut probe, _) = vfs.open(&cx, Some(path), flags).unwrap();

        checkpoint_blocker
            .shm_lock(
                &cx,
                WAL_CKPT_LOCK,
                1,
                SQLITE_SHM_LOCK | SQLITE_SHM_EXCLUSIVE,
            )
            .unwrap();

        assert!(matches!(
            attempt.lock_external_maintenance(&cx, true),
            Err(FrankenError::Busy)
        ));
        let marker = attempt
            .external_maintenance_attempt
            .expect("failed acquisition retains its exact attempt marker");
        assert!(marker.acquired_wal_write);
        assert!(!marker.acquired_wal_checkpoint);
        assert_eq!(attempt.lock_level, LockLevel::Exclusive);

        attempt.restore_external_maintenance_attempt(&cx).unwrap();
        assert!(attempt.external_maintenance_attempt.is_none());
        assert_eq!(attempt.lock_level, LockLevel::None);
        probe
            .shm_lock(
                &cx,
                WAL_WRITE_LOCK,
                1,
                SQLITE_SHM_LOCK | SQLITE_SHM_EXCLUSIVE,
            )
            .unwrap();
        probe
            .shm_lock(
                &cx,
                WAL_WRITE_LOCK,
                1,
                SQLITE_SHM_UNLOCK | SQLITE_SHM_EXCLUSIVE,
            )
            .unwrap();
        checkpoint_blocker
            .shm_lock(
                &cx,
                WAL_CKPT_LOCK,
                1,
                SQLITE_SHM_UNLOCK | SQLITE_SHM_EXCLUSIVE,
            )
            .unwrap();
    }

    #[test]
    fn external_maintenance_restore_uses_backend_recorded_wal_mode() {
        let cx = Cx::new();
        let vfs = make_vfs();
        let flags = VfsOpenFlags::MAIN_DB | VfsOpenFlags::CREATE | VfsOpenFlags::READWRITE;
        let path = Path::new("maintenance_recorded_mode.db");
        let (mut owner, _) = vfs.open(&cx, Some(path), flags).unwrap();
        let (mut probe, _) = vfs.open(&cx, Some(path), flags).unwrap();

        owner.lock_external_maintenance(&cx, true).unwrap();
        assert!(
            owner
                .external_maintenance_attempt
                .is_some_and(|attempt| attempt.wal_mode),
            "the backend must record whether the attempt acquired WAL surfaces"
        );

        owner.restore_external_maintenance_attempt(&cx).unwrap();
        assert!(owner.external_maintenance_attempt.is_none());
        for slot in [WAL_WRITE_LOCK, WAL_CKPT_LOCK] {
            probe
                .shm_lock(&cx, slot, 1, SQLITE_SHM_LOCK | SQLITE_SHM_EXCLUSIVE)
                .unwrap();
            probe
                .shm_lock(&cx, slot, 1, SQLITE_SHM_UNLOCK | SQLITE_SHM_EXCLUSIVE)
                .unwrap();
        }

        owner.restore_external_maintenance_attempt(&cx).unwrap();
    }

    #[test]
    fn external_maintenance_preserves_preexisting_same_owner_wal_slot() {
        let cx = Cx::new();
        let vfs = make_vfs();
        let flags = VfsOpenFlags::MAIN_DB | VfsOpenFlags::CREATE | VfsOpenFlags::READWRITE;
        let path = Path::new("maintenance_same_owner.db");
        let (mut owner, _) = vfs.open(&cx, Some(path), flags).unwrap();
        let (mut probe, _) = vfs.open(&cx, Some(path), flags).unwrap();

        owner
            .shm_lock(
                &cx,
                WAL_WRITE_LOCK,
                1,
                SQLITE_SHM_LOCK | SQLITE_SHM_EXCLUSIVE,
            )
            .unwrap();
        owner.lock(&cx, LockLevel::Reserved).unwrap();
        owner.lock_external_maintenance(&cx, true).unwrap();

        let marker = owner
            .external_maintenance_attempt
            .expect("successful maintenance retains a restore marker");
        assert!(!marker.acquired_wal_write);
        assert!(marker.acquired_wal_checkpoint);
        assert_eq!(owner.lock_level, LockLevel::Exclusive);

        owner.restore_external_maintenance_attempt(&cx).unwrap();
        assert_eq!(owner.lock_level, LockLevel::Reserved);
        assert!(owner.external_maintenance_attempt.is_none());

        assert!(matches!(
            probe.shm_lock(
                &cx,
                WAL_WRITE_LOCK,
                1,
                SQLITE_SHM_LOCK | SQLITE_SHM_EXCLUSIVE,
            ),
            Err(FrankenError::Busy)
        ));
        probe
            .shm_lock(
                &cx,
                WAL_CKPT_LOCK,
                1,
                SQLITE_SHM_LOCK | SQLITE_SHM_EXCLUSIVE,
            )
            .unwrap();
        probe
            .shm_lock(
                &cx,
                WAL_CKPT_LOCK,
                1,
                SQLITE_SHM_UNLOCK | SQLITE_SHM_EXCLUSIVE,
            )
            .unwrap();
        owner
            .shm_lock(
                &cx,
                WAL_WRITE_LOCK,
                1,
                SQLITE_SHM_UNLOCK | SQLITE_SHM_EXCLUSIVE,
            )
            .unwrap();
    }

    #[test]
    fn external_maintenance_restore_retries_failed_wal_surfaces_independently() {
        let cx = Cx::new();
        let vfs = make_vfs();
        let flags = VfsOpenFlags::MAIN_DB | VfsOpenFlags::CREATE | VfsOpenFlags::READWRITE;
        let (mut file, _) = vfs
            .open(
                &cx,
                Some(Path::new("maintenance_cancelled_restore.db")),
                flags,
            )
            .unwrap();

        file.lock(&cx, LockLevel::Reserved).unwrap();
        file.restore_external_maintenance_attempt(&cx).unwrap();
        file.lock_external_maintenance(&cx, true).unwrap();

        let cancelled_cx = Cx::new();
        cancelled_cx.cancel();
        let error = file
            .restore_external_maintenance_attempt(&cancelled_cx)
            .unwrap_err()
            .to_string();
        assert!(
            error.contains("WAL checkpoint slot"),
            "checkpoint failure must be retained: {error}"
        );
        assert!(
            error.contains("WAL write slot"),
            "write-slot cleanup must still be attempted: {error}"
        );
        assert_eq!(
            file.lock_level,
            LockLevel::Reserved,
            "main lock restoration must not depend on WAL cleanup success"
        );
        let marker = file
            .external_maintenance_attempt
            .expect("failed raw unlocks retain their exact ownership bits");
        assert!(marker.acquired_wal_checkpoint);
        assert!(marker.acquired_wal_write);

        file.restore_external_maintenance_attempt(&cx).unwrap();
        assert!(file.external_maintenance_attempt.is_none());
        assert_eq!(file.lock_level, LockLevel::Reserved);
        file.restore_external_maintenance_attempt(&cx).unwrap();
    }

    #[test]
    fn file_identity_tracks_shared_storage_not_path_text() {
        let cx = Cx::new();
        let shared_vfs = make_vfs();
        let independent_vfs = make_vfs();
        let path = Path::new("identity.db");
        let flags = VfsOpenFlags::MAIN_DB | VfsOpenFlags::CREATE | VfsOpenFlags::READWRITE;

        let (shared_first, _) = shared_vfs.open(&cx, Some(path), flags).unwrap();
        let (shared_second, _) = shared_vfs.open(&cx, Some(path), flags).unwrap();
        let (independent, _) = independent_vfs.open(&cx, Some(path), flags).unwrap();

        assert_eq!(
            shared_first.file_identity().unwrap(),
            shared_second.file_identity().unwrap()
        );
        assert_ne!(
            shared_first.file_identity().unwrap(),
            independent.file_identity().unwrap()
        );
    }

    // =========================================================================
    // bd-3u7.4 VFS contract tests: systematic trait method coverage
    // =========================================================================

    const VFS_BEAD: &str = "bd-3u7.4";

    #[test]
    fn test_vfs_contract_sync_idempotency() {
        let cx = Cx::new();
        let vfs = make_vfs();
        let flags = VfsOpenFlags::MAIN_DB | VfsOpenFlags::CREATE | VfsOpenFlags::READWRITE;
        let (mut file, _) = vfs
            .open(&cx, Some(Path::new("sync_idem.db")), flags)
            .unwrap();

        file.write(&cx, b"data", 0).unwrap();
        file.sync(&cx, SyncFlags::NORMAL).unwrap();
        file.sync(&cx, SyncFlags::NORMAL).unwrap();
        file.sync(&cx, SyncFlags::FULL).unwrap();

        let mut buf = [0u8; 4];
        let n = file.read(&cx, &mut buf, 0).unwrap();
        assert_eq!(n, 4);
        assert_eq!(&buf, b"data", "bead_id={VFS_BEAD} case=sync_idempotency");
    }

    #[test]
    fn test_vfs_contract_write_page_batch() {
        let cx = Cx::new();
        let vfs = make_vfs();
        let flags = VfsOpenFlags::MAIN_DB | VfsOpenFlags::CREATE | VfsOpenFlags::READWRITE;
        let (file, _) = vfs
            .open(&cx, Some(Path::new("batch_write.db")), flags)
            .unwrap();

        let page_a = vec![0xAA_u8; 4096];
        let page_b = vec![0xBB_u8; 4096];
        let page_c = vec![0xCC_u8; 4096];

        let writes: Vec<(u64, &[u8])> = vec![(0, &page_a), (4096, &page_b), (8192, &page_c)];
        file.write_page_batch(&cx, &writes).unwrap();

        assert_eq!(
            file.file_size(&cx).unwrap(),
            12288,
            "bead_id={VFS_BEAD} case=batch_write_file_size"
        );

        for (offset, expected_fill) in [(0_u64, 0xAA), (4096, 0xBB), (8192, 0xCC)] {
            let mut buf = [0_u8; 4096];
            file.read(&cx, &mut buf, offset).unwrap();
            assert!(
                buf.iter().all(|&b| b == expected_fill),
                "bead_id={VFS_BEAD} case=batch_write_content offset={offset}"
            );
        }
    }

    #[test]
    fn test_vfs_contract_lock_escalation_full_ladder() {
        let cx = Cx::new();
        let vfs = make_vfs();
        let flags = VfsOpenFlags::MAIN_DB | VfsOpenFlags::CREATE | VfsOpenFlags::READWRITE;
        let (mut file, _) = vfs
            .open(&cx, Some(Path::new("lock_ladder.db")), flags)
            .unwrap();

        for level in [LockLevel::Shared, LockLevel::Reserved, LockLevel::Exclusive] {
            file.lock(&cx, level).unwrap();
        }

        for level in [LockLevel::Reserved, LockLevel::Shared, LockLevel::None] {
            file.unlock(&cx, level).unwrap();
        }
    }

    #[test]
    fn test_vfs_contract_close_reopen_persistence() {
        let cx = Cx::new();
        let vfs = make_vfs();
        let path = Path::new("persist.db");
        let flags = VfsOpenFlags::MAIN_DB | VfsOpenFlags::CREATE | VfsOpenFlags::READWRITE;

        {
            let (mut file, _) = vfs.open(&cx, Some(path), flags).unwrap();
            file.write(&cx, b"persisted data", 0).unwrap();
            file.close(&cx).unwrap();
        }

        {
            let (file, _) = vfs.open(&cx, Some(path), flags).unwrap();
            let mut buf = [0u8; 14];
            let n = file.read(&cx, &mut buf, 0).unwrap();
            assert_eq!(n, 14);
            assert_eq!(
                &buf, b"persisted data",
                "bead_id={VFS_BEAD} case=close_reopen_persistence"
            );
        }
    }

    #[test]
    fn test_vfs_contract_access_checks() {
        let cx = Cx::new();
        let vfs = make_vfs();
        let path = Path::new("access_check.db");
        let flags = VfsOpenFlags::MAIN_DB | VfsOpenFlags::CREATE | VfsOpenFlags::READWRITE;

        assert!(
            !vfs.access(&cx, path, AccessFlags::EXISTS).unwrap(),
            "bead_id={VFS_BEAD} case=access_before_create"
        );

        let (mut file, _) = vfs.open(&cx, Some(path), flags).unwrap();
        file.write(&cx, b"x", 0).unwrap();
        file.close(&cx).unwrap();

        assert!(
            vfs.access(&cx, path, AccessFlags::EXISTS).unwrap(),
            "bead_id={VFS_BEAD} case=access_after_create"
        );
        assert!(
            vfs.access(&cx, path, AccessFlags::READWRITE).unwrap(),
            "bead_id={VFS_BEAD} case=access_readwrite"
        );
    }

    #[test]
    fn test_vfs_contract_full_pathname() {
        let cx = Cx::new();
        let vfs = make_vfs();
        let result = vfs.full_pathname(&cx, Path::new("relative.db")).unwrap();
        assert!(
            !result.as_os_str().is_empty(),
            "bead_id={VFS_BEAD} case=full_pathname_non_empty"
        );
    }

    #[test]
    fn test_vfs_contract_randomness_determinism() {
        let cx = Cx::new();
        let vfs_a = make_vfs();
        let vfs_b = make_vfs();

        let mut buf_a = [0u8; 32];
        let mut buf_b = [0u8; 32];
        vfs_a.randomness(&cx, &mut buf_a);
        vfs_b.randomness(&cx, &mut buf_b);

        assert_ne!(
            buf_a, buf_b,
            "bead_id={VFS_BEAD} case=randomness_unique — \
             sequential calls must produce different output"
        );
        assert!(
            buf_a.iter().any(|&b| b != 0),
            "bead_id={VFS_BEAD} case=randomness_nonzero"
        );
    }

    #[test]
    fn test_vfs_contract_overwrite_in_place() {
        let cx = Cx::new();
        let vfs = make_vfs();
        let flags = VfsOpenFlags::MAIN_DB | VfsOpenFlags::CREATE | VfsOpenFlags::READWRITE;
        let (file, _) = vfs
            .open(&cx, Some(Path::new("overwrite.db")), flags)
            .unwrap();

        file.write(&cx, b"AAAA", 0).unwrap();
        file.write(&cx, b"BB", 1).unwrap();

        let mut buf = [0u8; 4];
        file.read(&cx, &mut buf, 0).unwrap();
        assert_eq!(&buf, b"ABBA", "bead_id={VFS_BEAD} case=overwrite_in_place");
    }

    #[test]
    fn test_vfs_contract_sector_size_and_characteristics() {
        let cx = Cx::new();
        let vfs = make_vfs();
        let flags = VfsOpenFlags::MAIN_DB | VfsOpenFlags::CREATE | VfsOpenFlags::READWRITE;
        let (file, _) = vfs.open(&cx, Some(Path::new("props.db")), flags).unwrap();

        assert!(
            file.sector_size() > 0,
            "bead_id={VFS_BEAD} case=sector_size_positive"
        );
        let _ = file.device_characteristics();
    }

    #[test]
    fn test_vfs_contract_is_memory() {
        let vfs = make_vfs();
        assert!(
            vfs.is_memory(),
            "bead_id={VFS_BEAD} case=is_memory_true_for_memory_vfs"
        );
    }

    #[test]
    fn test_vfs_contract_truncate_then_read_zeros() {
        let cx = Cx::new();
        let vfs = make_vfs();
        let flags = VfsOpenFlags::MAIN_DB | VfsOpenFlags::CREATE | VfsOpenFlags::READWRITE;
        let (mut file, _) = vfs
            .open(&cx, Some(Path::new("trunc_zero.db")), flags)
            .unwrap();

        file.write(&cx, &[0xFF; 8192], 0).unwrap();
        file.truncate(&cx, 4096).unwrap();

        let size = file.file_size(&cx).unwrap();
        assert_eq!(size, 4096, "bead_id={VFS_BEAD} case=truncate_size");

        let mut buf = [0xFF_u8; 4096];
        let n = file.read(&cx, &mut buf, 4096).unwrap();
        assert_eq!(
            n, 0,
            "bead_id={VFS_BEAD} case=read_past_truncation_returns_zero_bytes"
        );
    }

    #[test]
    fn test_vfs_contract_vfs_name() {
        let vfs = make_vfs();
        let name = vfs.name();
        assert!(
            !name.is_empty(),
            "bead_id={VFS_BEAD} case=vfs_name_non_empty"
        );
    }

    #[test]
    fn test_vfs_contract_delete_then_access_is_gone() {
        let cx = Cx::new();
        let vfs = make_vfs();
        let path = Path::new("delete_then_access.db");
        let flags = VfsOpenFlags::MAIN_DB | VfsOpenFlags::CREATE | VfsOpenFlags::READWRITE;

        let (mut file, _) = vfs.open(&cx, Some(path), flags).unwrap();
        file.write(&cx, b"data", 0).unwrap();
        file.close(&cx).unwrap();

        assert!(vfs.access(&cx, path, AccessFlags::EXISTS).unwrap());
        vfs.delete(&cx, path, false).unwrap();
        assert!(
            !vfs.access(&cx, path, AccessFlags::EXISTS).unwrap(),
            "bead_id={VFS_BEAD} case=delete_then_access_is_gone"
        );
    }

    #[test]
    fn test_vfs_contract_file_size_tracks_writes_and_truncates() {
        let cx = Cx::new();
        let vfs = make_vfs();
        let path = Path::new("size_track.db");
        let flags = VfsOpenFlags::MAIN_DB | VfsOpenFlags::CREATE | VfsOpenFlags::READWRITE;
        let (mut file, _) = vfs.open(&cx, Some(path), flags).unwrap();

        assert_eq!(file.file_size(&cx).unwrap(), 0, "empty file");

        file.write(&cx, &[0xAA; 100], 0).unwrap();
        assert_eq!(
            file.file_size(&cx).unwrap(),
            100,
            "after 100-byte write at 0"
        );

        file.write(&cx, &[0xBB; 50], 200).unwrap();
        assert_eq!(
            file.file_size(&cx).unwrap(),
            250,
            "sparse write at 200 extends file to 250"
        );

        file.truncate(&cx, 80).unwrap();
        assert_eq!(file.file_size(&cx).unwrap(), 80, "truncate to 80");

        file.truncate(&cx, 0).unwrap();
        assert_eq!(file.file_size(&cx).unwrap(), 0, "truncate to 0");
    }

    #[test]
    fn test_vfs_contract_read_beyond_eof_zeros_remainder() {
        let cx = Cx::new();
        let vfs = make_vfs();
        let path = Path::new("read_eof.db");
        let flags = VfsOpenFlags::MAIN_DB | VfsOpenFlags::CREATE | VfsOpenFlags::READWRITE;
        let (file, _) = vfs.open(&cx, Some(path), flags).unwrap();

        file.write(&cx, &[0xCC; 10], 0).unwrap();

        let mut buf = [0xFF_u8; 20];
        let n = file.read(&cx, &mut buf, 0).unwrap();
        assert_eq!(n, 10, "short read returns actual bytes read");
        assert_eq!(&buf[..10], &[0xCC; 10], "data portion correct");
        assert!(
            buf[10..].iter().all(|&b| b == 0),
            "remainder zeroed on short read"
        );

        let mut buf2 = [0xFF_u8; 10];
        let n2 = file.read(&cx, &mut buf2, 100).unwrap();
        assert_eq!(n2, 0, "read entirely past EOF returns 0 bytes");
        assert!(
            buf2.iter().all(|&b| b == 0),
            "buffer zeroed when read past EOF"
        );
    }

    #[test]
    fn test_vfs_contract_sparse_write_fills_gap_with_zeros() {
        let cx = Cx::new();
        let vfs = make_vfs();
        let path = Path::new("sparse.db");
        let flags = VfsOpenFlags::MAIN_DB | VfsOpenFlags::CREATE | VfsOpenFlags::READWRITE;
        let (file, _) = vfs.open(&cx, Some(path), flags).unwrap();

        file.write(&cx, &[0xDD; 4], 100).unwrap();
        assert_eq!(file.file_size(&cx).unwrap(), 104);

        let mut buf = [0xFF_u8; 104];
        let n = file.read(&cx, &mut buf, 0).unwrap();
        assert_eq!(n, 104);
        assert!(
            buf[..100].iter().all(|&b| b == 0),
            "gap before sparse write must be zeros"
        );
        assert_eq!(&buf[100..], &[0xDD; 4], "sparse-written data intact");
    }

    #[test]
    fn test_vfs_contract_two_handles_share_state() {
        let cx = Cx::new();
        let vfs = make_vfs();
        let path = Path::new("shared.db");
        let flags = VfsOpenFlags::MAIN_DB | VfsOpenFlags::CREATE | VfsOpenFlags::READWRITE;

        let (f1, _) = vfs.open(&cx, Some(path), flags).unwrap();
        f1.write(&cx, &[0x11; 16], 0).unwrap();

        let (f2, _) = vfs.open(&cx, Some(path), flags).unwrap();
        let mut buf = [0u8; 16];
        let n = f2.read(&cx, &mut buf, 0).unwrap();
        assert_eq!(n, 16);
        assert_eq!(
            &buf, &[0x11; 16],
            "second handle sees first handle's writes"
        );

        assert_eq!(
            f2.file_size(&cx).unwrap(),
            16,
            "second handle reports correct file size"
        );
    }

    #[test]
    fn test_usage_snapshot_live_reserved_fragmentation() {
        let snap = MemoryVfsUsageSnapshot {
            file_bytes: 100,
            file_reserved_bytes: 200,
            shm_bytes: 50,
            shm_reserved_bytes: 80,
            peak_reserved_bytes: 300,
            growth_events: 2,
            file_count: 1,
            shm_region_count: 1,
            initial_reserve_bytes: 0,
            growth_chunk_bytes: 64 * 1024,
            max_bytes: None,
        };
        assert_eq!(snap.live_bytes(), 150);
        assert_eq!(snap.reserved_bytes(), 280);
        assert_eq!(snap.fragmentation_bytes(), 130);
    }

    #[test]
    fn test_memory_vfs_config_default() {
        let cfg = MemoryVfsConfig::default();
        assert_eq!(cfg.initial_reserve_bytes, 0);
        assert_eq!(cfg.growth_chunk_bytes, WASM_LINEAR_MEMORY_PAGE_BYTES);
        assert_eq!(cfg.max_bytes, None);
        let cfg2 = cfg;
        assert_eq!(cfg, cfg2);
    }

    #[test]
    fn test_new_with_config_and_config_accessor() {
        let cfg = MemoryVfsConfig {
            initial_reserve_bytes: 8192,
            growth_chunk_bytes: 4096,
            max_bytes: Some(1_000_000),
        };
        let vfs = MemoryVfs::new_with_config(cfg);
        let retrieved = vfs.config().unwrap();
        assert_eq!(retrieved, cfg);
    }

    #[test]
    fn test_usage_snapshot_default_all_zero() {
        let snap = MemoryVfsUsageSnapshot::default();
        assert_eq!(snap.live_bytes(), 0);
        assert_eq!(snap.reserved_bytes(), 0);
        assert_eq!(snap.fragmentation_bytes(), 0);
        assert_eq!(snap.file_count, 0);
        assert_eq!(snap.growth_events, 0);
        assert_eq!(snap.peak_reserved_bytes, 0);
    }

    #[test]
    fn memory_vfs_config_default_values() {
        let cfg = MemoryVfsConfig::default();
        assert_eq!(cfg.initial_reserve_bytes, 0);
        assert_eq!(cfg.growth_chunk_bytes, WASM_LINEAR_MEMORY_PAGE_BYTES);
        assert!(cfg.max_bytes.is_none());
    }

    #[test]
    fn usage_snapshot_computed_methods_with_data() {
        let snap = MemoryVfsUsageSnapshot {
            file_bytes: 100,
            file_reserved_bytes: 200,
            shm_bytes: 50,
            shm_reserved_bytes: 80,
            peak_reserved_bytes: 300,
            growth_events: 3,
            file_count: 2,
            shm_region_count: 1,
            initial_reserve_bytes: 0,
            growth_chunk_bytes: 65536,
            max_bytes: Some(1_000_000),
        };
        assert_eq!(snap.live_bytes(), 150);
        assert_eq!(snap.reserved_bytes(), 280);
        assert_eq!(snap.fragmentation_bytes(), 130);
    }

    #[test]
    fn usage_snapshot_debug_clone_copy_eq() {
        let a = MemoryVfsUsageSnapshot {
            file_bytes: 10,
            file_reserved_bytes: 20,
            shm_bytes: 5,
            shm_reserved_bytes: 8,
            peak_reserved_bytes: 28,
            growth_events: 1,
            file_count: 1,
            shm_region_count: 0,
            initial_reserve_bytes: 0,
            growth_chunk_bytes: 65536,
            max_bytes: None,
        };
        let copied = a;
        assert_eq!(copied, a);
        let b = MemoryVfsUsageSnapshot {
            file_bytes: 99,
            ..a
        };
        assert_ne!(a, b);
        let dbg = format!("{a:?}");
        assert!(dbg.contains("MemoryVfsUsageSnapshot"));
    }

    #[test]
    fn memory_vfs_with_config_respects_settings() {
        let cfg = MemoryVfsConfig {
            initial_reserve_bytes: 4096,
            growth_chunk_bytes: 8192,
            max_bytes: Some(1_048_576),
        };
        let vfs = MemoryVfs::new_with_config(cfg);
        let snap = vfs.usage_snapshot().unwrap();
        assert_eq!(snap.initial_reserve_bytes, 4096);
        assert_eq!(snap.growth_chunk_bytes, 8192);
        assert_eq!(snap.max_bytes, Some(1_048_576));
    }

    #[test]
    fn bd_m4vw5_memory_wal_header_lock_shared_exclusive_and_cancel_safety() {
        let cx = Cx::new();
        let vfs = MemoryVfs::new();
        let path = Path::new("/mem_wal_hdr_lock.db-wal");
        let flags = VfsOpenFlags::READWRITE | VfsOpenFlags::CREATE | VfsOpenFlags::WAL;

        let (mut f1, _) = vfs.open(&cx, Some(path), flags).expect("open f1");
        let (mut f2, _) = vfs.open(&cx, Some(path), flags).expect("open f2");

        let r1 = crate::block_on_test_io(&cx, f1.acquire_wal_header_lock(&cx, false))
            .expect("shared r1");
        let r2 = crate::block_on_test_io(&cx, f2.acquire_wal_header_lock(&cx, false))
            .expect("shared r2");

        // Zero-budget exclusive fails Busy without wedging wal_header_writers_waiting.
        let busy_cx = Cx::new().with_busy_wait_budget(fsqlite_types::cx::BusyWaitBudget::new(
            std::time::Duration::ZERO,
        ));
        assert!(matches!(
            crate::block_on_test_io(&busy_cx, f1.acquire_wal_header_lock(&busy_cx, true)),
            Err(FrankenError::Busy)
        ));

        // Additional shared reader still succeeds after failed exclusive attempt.
        let r3 = crate::block_on_test_io(&cx, f2.acquire_wal_header_lock(&cx, false))
            .expect("shared r3 not starved");
        drop(r1);
        drop(r2);
        drop(r3);

        // Exclusive lock excludes shared readers until dropped.
        let w1 = crate::block_on_test_io(&cx, f1.acquire_wal_header_lock(&cx, true))
            .expect("exclusive w1");
        assert!(matches!(
            crate::block_on_test_io(&busy_cx, f2.acquire_wal_header_lock(&busy_cx, false)),
            Err(FrankenError::Busy)
        ));
        drop(w1);

        let r4 = crate::block_on_test_io(&cx, f2.acquire_wal_header_lock(&cx, false))
            .expect("shared r4 after exclusive drop");
        drop(r4);

        f1.close(&cx).expect("close f1");
        f2.close(&cx).expect("close f2");
    }
}
