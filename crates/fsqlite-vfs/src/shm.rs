//! Safe shared-memory region handle for WAL index coordination.
//!
//! This replaces raw `*mut u8` pointers in the [`VfsFile`] SHM API with a safe,
//! bounds-checked wrapper.
//!
//! Note: this type is intentionally backend-agnostic. Concrete VFS backends can
//! construct `ShmRegion` from their own backing storage (in-process heap buffers
//! for `MemoryVfs`, mmap-backed regions for `UnixVfs`, etc.).
//!
//! [`VfsFile`]: crate::traits::VfsFile

use std::ops::{Deref, DerefMut, Range};
use std::sync::atomic::Ordering;
#[cfg(unix)]
use std::sync::atomic::{AtomicU16, AtomicU32, AtomicU64};
use std::sync::{Arc, Mutex, MutexGuard};

use fsqlite_error::{FrankenError, Result};

// ---------------------------------------------------------------------------
// Mmap-backed SHM region support (Unix only)
// ---------------------------------------------------------------------------

/// Raw mmap-backed shared memory region.
///
/// This is the actual backing storage for `ShmRegion` when using the Unix VFS.
/// It maps a region of the `*-shm` file via `mmap(MAP_SHARED)`, so writes are
/// visible to all processes that map the same file region.
///
/// # Safety
///
/// The `ptr` must point to a valid `mmap`-allocated region of `len` bytes.
/// The region must not be unmapped while any `MmapBacking` referring to it
/// is alive.
#[cfg(unix)]
struct MmapBacking {
    ptr: *mut u8,
    len: usize,
    mutex: Mutex<()>,
    // Field destruction follows Drop::drop, so this owner outlives munmap.
    lifetime: Option<Box<dyn Send + Sync>>,
}

#[cfg(unix)]
impl Drop for MmapBacking {
    fn drop(&mut self) {
        if !self.ptr.is_null() && self.len > 0 {
            // SAFETY: `ptr` and `len` were returned by a successful `mmap` call.
            unsafe {
                libc::munmap(self.ptr.cast::<libc::c_void>(), self.len);
            }
        }
    }
}

// SAFETY: The mmap region is backed by a `MAP_SHARED` file mapping.
// Multiple processes/threads can safely access it via the POSIX shared memory
// contract (coordinated by fcntl locks and memory barriers). Byte guards and
// atomic accesses hold the same backing mutex, so local aliases cannot race
// non-atomic or mixed-width accesses. Independent mappings must obey the
// access protocol required by `ShmRegion::from_mmap`.
#[cfg(unix)]
unsafe impl Send for MmapBacking {}
#[cfg(unix)]
unsafe impl Sync for MmapBacking {}

/// The backing storage for a `ShmRegion`.
enum ShmRegionBacking {
    /// Heap-allocated storage (used by `MemoryVfs` and tests).
    Heap(Arc<Mutex<Vec<u8>>>),
    /// Mmap-backed storage (used by `UnixVfs` for real multi-process SHM).
    #[cfg(unix)]
    Mmap(Arc<MmapBacking>),
}

impl std::fmt::Debug for ShmRegionBacking {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Heap(v) => f
                .debug_tuple("Heap")
                .field(&format_args!(
                    "Vec<u8>[{}]",
                    v.lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .len()
                ))
                .finish(),
            #[cfg(unix)]
            Self::Mmap(m) => f
                .debug_tuple("Mmap")
                .field(&format_args!("ptr={:?}, len={}", m.ptr, m.len))
                .finish(),
        }
    }
}

impl Clone for ShmRegionBacking {
    fn clone(&self) -> Self {
        match self {
            // Deep-copy heap-backed regions so `Clone` produces an independent
            // buffer (matching Rust convention that `Clone` is a value copy,
            // not an `Arc`-style alias). Multi-process sharing of mmap-backed
            // regions still aliases by design — that's the whole point of
            // `MAP_SHARED`.
            Self::Heap(v) => {
                let guard = v.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
                Self::Heap(Arc::new(Mutex::new(guard.clone())))
            }
            #[cfg(unix)]
            Self::Mmap(m) => Self::Mmap(Arc::clone(m)),
        }
    }
}

/// `xShmLock` flag: unlock the requested slot range.
pub const SQLITE_SHM_UNLOCK: u32 = 0x01;
/// `xShmLock` flag: lock the requested slot range.
pub const SQLITE_SHM_LOCK: u32 = 0x02;
/// `xShmLock` flag: shared lock mode for the requested slot range.
pub const SQLITE_SHM_SHARED: u32 = 0x04;
/// `xShmLock` flag: exclusive lock mode for the requested slot range.
pub const SQLITE_SHM_EXCLUSIVE: u32 = 0x08;

/// Legacy SQLite WAL lock slot for writer coordination.
pub const WAL_WRITE_LOCK: u32 = 0;
/// Legacy SQLite WAL lock slot for checkpoint coordination.
pub const WAL_CKPT_LOCK: u32 = 1;
/// Legacy SQLite WAL lock slot for recovery coordination.
pub const WAL_RECOVER_LOCK: u32 = 2;
/// Legacy SQLite WAL lock slot base for reader slots.
pub const WAL_READ_LOCK_BASE: u32 = 3;
/// Number of legacy SQLite WAL reader lock slots.
pub const WAL_NREADER: u32 = 5;
/// Number of legacy SQLite WAL reader lock slots (`usize` form).
pub const WAL_NREADER_USIZE: usize = 5;
/// Total number of legacy SQLite WAL lock slots.
pub const WAL_TOTAL_LOCKS: u32 = WAL_READ_LOCK_BASE + WAL_NREADER;

/// Standard SHM segment size in bytes (32 KiB, matching C SQLite).
pub const SHM_SEGMENT_SIZE: u32 = 32 * 1024;

/// Absolute byte offset of `aReadMark[0]` in SHM segment 0.
///
/// The SHM header layout is:
/// - `[0..48)`:   `WalIndexHdr` copy 1
/// - `[48..96)`:  `WalIndexHdr` copy 2
/// - `[96..100)`: `nBackfill` (u32)
/// - `[100..120)`: `aReadMark[0..5]` (5 × u32, native byte order)
/// - `[120..128)`: `aLock[0..8]` (lock slot bytes)
/// - `[128..132)`: `nBackfillAttempted` (u32)
/// - `[132..136)`: reserved
pub const SHM_READ_MARK_OFFSET: usize = 100;

/// `aReadMark[i]` value marking an unused reader slot.
///
/// C SQLite's `READMARK_NOT_USED`: a checkpointer parks every reader slot it
/// can lock exclusively at this value so a later reader never mistakes a
/// stale mark for a shareable snapshot horizon (GH#399).
pub const WAL_READ_MARK_NOT_USED: u32 = 0xFFFF_FFFF;

/// Legacy SQLite POSIX SHM lock-byte base offset in the `*-shm` file.
const SQLITE_SHM_LOCK_BASE: u64 = 120;

/// Return the lock slot for `WAL_READ_LOCK(i)`.
#[must_use]
pub const fn wal_read_lock_slot(index: u32) -> Option<u32> {
    if index < WAL_NREADER {
        Some(WAL_READ_LOCK_BASE + index)
    } else {
        None
    }
}

/// Return the byte offset in the `*-shm` lock area for a WAL lock slot.
#[must_use]
pub const fn wal_lock_byte(slot: u32) -> Option<u64> {
    if slot < WAL_TOTAL_LOCKS {
        Some(SQLITE_SHM_LOCK_BASE + slot as u64)
    } else {
        None
    }
}

/// A handle to a mapped shared-memory region.
///
/// Provides safe, bounds-checked byte-level access to SHM regions used for
/// WAL index coordination. No raw pointers in the public API.
///
/// # Region semantics
///
/// Each region is a fixed-size chunk (typically 32 KB) of the SHM file.
/// Regions are 0-indexed and grow on demand when `VfsFile::shm_map` is
/// called with `extend = true`.
///
/// # Backing types
///
/// - **Heap**: In-process `Vec<u8>` behind a `Mutex`. Used by `MemoryVfs` and
///   tests. Changes are only visible within the same process.
/// - **Mmap** (Unix only): `MAP_SHARED` mapping of the `*-shm` file. Changes
///   are visible across processes. Coordinated by `fcntl` locks and memory
///   barriers (`shm_barrier`).
///
/// # Atomic access protocol
///
/// All byte and atomic accesses through handles sharing one backing hold
/// the same mutex. This also serializes overlapping accesses of different
/// widths through those handles. The mutex does not cover independent
/// mappings or other processes: their concurrent accesses to a written field
/// must use the same atomic width and byte range, or be externally synchronized.
/// In particular, a `u16` hash slot must not race an overlapping `u32`/`u64`
/// access or a byte-slice write. Read-only accesses may overlap.
///
/// These scalar operations do not provide a coherent multi-field snapshot
/// or implement WAL-index publication; the caller still owns that protocol.
#[derive(Debug, Clone)]
pub struct ShmRegion {
    len: usize,
    backing: ShmRegionBacking,
}

impl ShmRegion {
    /// Create a new zeroed SHM region of the given size (heap-backed).
    #[must_use]
    pub fn new(size: usize) -> Self {
        Self {
            len: size,
            backing: ShmRegionBacking::Heap(Arc::new(Mutex::new(vec![0; size]))),
        }
    }

    /// Create a region from existing data (heap-backed).
    #[must_use]
    pub fn from_vec(data: Vec<u8>) -> Self {
        let len = data.len();
        Self {
            len,
            backing: ShmRegionBacking::Heap(Arc::new(Mutex::new(data))),
        }
    }

    /// Create a region backed by an existing `mmap(MAP_SHARED)` mapping.
    ///
    /// # Safety
    ///
    /// - `ptr` must have been returned by a successful `mmap` call with
    ///   `MAP_SHARED` and `PROT_READ | PROT_WRITE`.
    /// - The mapped region must be exactly `len` bytes.
    /// - The caller must not `munmap` the region; `ShmRegion` will do it on
    ///   drop (when all clones are dropped).
    /// - Access through independent mappings or raw pointers must obey the
    ///   atomic access protocol above: conflicting non-atomic accesses and
    ///   partially overlapping atomic accesses require synchronization.
    #[cfg(unix)]
    pub unsafe fn from_mmap(ptr: *mut u8, len: usize) -> Self {
        Self {
            len,
            backing: ShmRegionBacking::Mmap(Arc::new(MmapBacking {
                ptr,
                len,
                mutex: Mutex::new(()),
                lifetime: None,
            })),
        }
    }

    /// Attach the native file/lock lifetime to a fresh, uniquely owned mapping.
    /// The owner's destructor runs only after the final alias is unmapped.
    #[cfg(unix)]
    pub(crate) fn retain_mmap_lifetime(&mut self, lifetime: Box<dyn Send + Sync>) {
        let ShmRegionBacking::Mmap(backing) = &mut self.backing else {
            unreachable!("only a native mapping may retain a native lifetime");
        };
        let backing = Arc::get_mut(backing).expect("fresh mapping must be uniquely owned");
        assert!(
            backing.lifetime.is_none(),
            "mapping lifetime is installed once"
        );
        backing.lifetime = Some(lifetime);
    }

    /// Return an aliased view of this region — a handle that shares the
    /// underlying buffer with `self`.
    ///
    /// Use this for SHM coordination across handles to the same physical
    /// region (multi-connection WAL-index, mvcc txn counters, etc.). Writes
    /// through one handle are visible to all others via the shared `Arc`.
    ///
    /// Use [`Clone`] when you want a deep, independent copy of the buffer.
    #[must_use]
    pub fn share(&self) -> Self {
        Self {
            len: self.len,
            backing: match &self.backing {
                ShmRegionBacking::Heap(v) => ShmRegionBacking::Heap(Arc::clone(v)),
                #[cfg(unix)]
                ShmRegionBacking::Mmap(m) => ShmRegionBacking::Mmap(Arc::clone(m)),
            },
        }
    }

    /// The size of this region in bytes.
    #[must_use]
    pub fn len(&self) -> usize {
        self.len
    }

    /// Whether this region is empty (zero-length).
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// Acquire a lock and borrow the region as a byte slice.
    ///
    /// For heap-backed regions, this acquires the inner mutex.
    /// For mmap-backed regions, this acquires an in-process mutex to coordinate
    /// concurrent access from multiple threads in the same process.
    ///
    /// The returned guard derefs to `&[u8]` / `&mut [u8]` and releases the lock
    /// on drop.
    #[must_use]
    pub fn lock(&self) -> ShmRegionGuard<'_> {
        match &self.backing {
            ShmRegionBacking::Heap(data) => ShmRegionGuard {
                inner: ShmRegionGuardInner::Heap {
                    guard: data
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner),
                    visible_len: self.len,
                },
            },
            #[cfg(unix)]
            ShmRegionBacking::Mmap(m) => ShmRegionGuard {
                inner: ShmRegionGuardInner::Mmap {
                    ptr: m.ptr,
                    visible_len: self.len.min(m.len),
                    _guard: m
                        .mutex
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner),
                    _backing: m,
                },
            },
        }
    }

    /// Read a little-endian `u32` at the given byte offset.
    ///
    /// # Errors
    ///
    /// Returns [`FrankenError::OutOfRange`] if the offset would overflow or
    /// `offset + 4 > self.len()`.
    pub fn read_u32_le(&self, offset: usize) -> Result<u32> {
        let bytes: [u8; 4] = {
            let guard = self.lock();
            let range = self.checked_range(offset, 4, guard.len(), "SHM u32 LE read")?;
            guard[range].try_into().expect("slice is exactly 4 bytes")
        };
        Ok(u32::from_le_bytes(bytes))
    }

    /// Write a little-endian `u32` at the given byte offset.
    ///
    /// # Errors
    ///
    /// Returns [`FrankenError::OutOfRange`] if the offset would overflow or
    /// `offset + 4 > self.len()`.
    pub fn write_u32_le(&self, offset: usize, val: u32) -> Result<()> {
        let mut guard = self.lock();
        let range = self.checked_range(offset, 4, guard.len(), "SHM u32 LE write")?;
        guard[range].copy_from_slice(&val.to_le_bytes());
        Ok(())
    }

    /// Read a native-endian `u32` at the given byte offset.
    ///
    /// SHM WAL-index fields use native byte order (the SHM file is not
    /// portable across architectures — it is reconstructed from the WAL
    /// on startup).
    ///
    /// # Errors
    ///
    /// Returns [`FrankenError::OutOfRange`] if the offset would overflow or
    /// `offset + 4 > self.len()`.
    pub fn read_u32_ne(&self, offset: usize) -> Result<u32> {
        let bytes: [u8; 4] = {
            let guard = self.lock();
            let range = self.checked_range(offset, 4, guard.len(), "SHM u32 native-endian read")?;
            guard[range].try_into().expect("slice is exactly 4 bytes")
        };
        Ok(u32::from_ne_bytes(bytes))
    }

    /// Write a native-endian `u32` at the given byte offset.
    ///
    /// SHM WAL-index fields use native byte order.
    ///
    /// # Errors
    ///
    /// Returns [`FrankenError::OutOfRange`] if the offset would overflow or
    /// `offset + 4 > self.len()`.
    pub fn write_u32_ne(&self, offset: usize, val: u32) -> Result<()> {
        let mut guard = self.lock();
        let range = self.checked_range(offset, 4, guard.len(), "SHM u32 native-endian write")?;
        guard[range].copy_from_slice(&val.to_ne_bytes());
        Ok(())
    }

    /// Read a little-endian `u64` at the given byte offset.
    ///
    /// # Errors
    ///
    /// Returns [`FrankenError::OutOfRange`] if the offset would overflow or
    /// `offset + 8 > self.len()`.
    pub fn read_u64_le(&self, offset: usize) -> Result<u64> {
        let bytes: [u8; 8] = {
            let guard = self.lock();
            let range = self.checked_range(offset, 8, guard.len(), "SHM u64 LE read")?;
            guard[range].try_into().expect("slice is exactly 8 bytes")
        };
        Ok(u64::from_le_bytes(bytes))
    }

    /// Write a little-endian `u64` at the given byte offset.
    ///
    /// # Errors
    ///
    /// Returns [`FrankenError::OutOfRange`] if the offset would overflow or
    /// `offset + 8 > self.len()`.
    pub fn write_u64_le(&self, offset: usize, val: u64) -> Result<()> {
        let mut guard = self.lock();
        let range = self.checked_range(offset, 8, guard.len(), "SHM u64 LE write")?;
        guard[range].copy_from_slice(&val.to_le_bytes());
        Ok(())
    }

    /// Atomically load a native-endian `u32` at the given byte offset.
    ///
    /// Heap-backed regions emulate the atomic through the region mutex.
    /// Mmap-backed regions use `AtomicU32` while holding that same mutex for
    /// local aliases. Independent mappings must follow the region's atomic
    /// access protocol.
    ///
    /// # Errors
    ///
    /// Returns [`FrankenError::OutOfRange`] if the offset is not 4-byte aligned,
    /// would overflow, or exceeds the visible or backing length.
    ///
    /// # Panics
    ///
    /// Mmap-backed loads panic for `Release` or `AcqRel` ordering, like
    /// `AtomicU32::load`.
    #[inline]
    pub fn atomic_load_u32_ne(&self, offset: usize, ordering: Ordering) -> Result<u32> {
        #[cfg(not(unix))]
        let _ = ordering;
        match &self.backing {
            ShmRegionBacking::Heap(data) => {
                let guard = data
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                let range = self.checked_aligned_u32_offset(offset, guard.len())?;
                let bytes: [u8; 4] = guard[range].try_into().expect("slice is exactly 4 bytes");
                Ok(u32::from_ne_bytes(bytes))
            }
            #[cfg(unix)]
            ShmRegionBacking::Mmap(m) => {
                self.checked_aligned_u32_offset(offset, m.len)?;
                let _guard = m
                    .mutex
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                // SAFETY: Bounds/alignment were checked; the backing owns the
                // mapping and its mutex excludes local conflicting accesses.
                Ok(unsafe { atomic_u32_at(m, offset) }.load(ordering))
            }
        }
    }

    /// Copy native-endian `u32` words while holding the local backing mutex once.
    ///
    /// Mmap words are still loaded individually with `AtomicU32`; independent
    /// mappings may change between words, so this is not an atomic snapshot.
    /// No shared byte slice is formed over the mmap storage.
    ///
    /// # Errors
    ///
    /// Returns [`FrankenError::OutOfRange`] before changing `output` if the
    /// offset or output length is not a multiple of four, or the whole range
    /// exceeds either the visible or backing length. Empty aligned ranges are
    /// allowed, including at the end of the region.
    ///
    /// # Panics
    ///
    /// Nonempty mmap copies panic for `Release` or `AcqRel` ordering.
    pub fn atomic_copy_u32_ne(
        &self,
        offset: usize,
        output: &mut [u8],
        ordering: Ordering,
    ) -> Result<()> {
        if !offset.is_multiple_of(4) || !output.len().is_multiple_of(4) {
            return Err(FrankenError::OutOfRange {
                what: "SHM atomic u32 copy".to_owned(),
                value: format!("unaligned offset={offset} length={}", output.len()),
            });
        }
        #[cfg(not(unix))]
        let _ = ordering;
        match &self.backing {
            ShmRegionBacking::Heap(data) => {
                let guard = data
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                let range =
                    self.checked_range(offset, output.len(), guard.len(), "SHM atomic u32 copy")?;
                output.copy_from_slice(&guard[range]);
            }
            #[cfg(unix)]
            ShmRegionBacking::Mmap(m) => {
                self.checked_range(offset, output.len(), m.len, "SHM atomic u32 copy")?;
                let _guard = m
                    .mutex
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                // SAFETY: The whole aligned range was checked above; the
                // mapping and its local exclusion lock remain live.
                unsafe { mmap_load_u32_words_ne(m, offset, output, ordering) };
            }
        }
        Ok(())
    }

    /// Copy two aligned native-endian `u32` ranges separated by a
    /// [`Ordering::SeqCst`] fence while holding the local backing mutex once
    /// (bd-ih8ak Lever 3).
    ///
    /// Matches two [`Self::atomic_copy_u32_ne`] calls with a `SeqCst` fence
    /// between them (e.g. reading both copies of the WAL-index header) while
    /// avoiding a second acquisition of the intra-process backing mutex.
    ///
    /// # Errors
    ///
    /// Returns [`FrankenError::OutOfRange`] before modifying either output if
    /// either offset or length is not a multiple of four or exceeds the
    /// visible or backing length.
    pub fn atomic_copy_u32_pair_ne(
        &self,
        first_offset: usize,
        first_output: &mut [u8],
        second_offset: usize,
        second_output: &mut [u8],
        ordering: Ordering,
    ) -> Result<()> {
        if !first_offset.is_multiple_of(4)
            || !first_output.len().is_multiple_of(4)
            || !second_offset.is_multiple_of(4)
            || !second_output.len().is_multiple_of(4)
        {
            return Err(FrankenError::OutOfRange {
                what: "SHM atomic u32 pair copy".to_owned(),
                value: format!(
                    "unaligned first=({first_offset}, {}) second=({second_offset}, {})",
                    first_output.len(),
                    second_output.len()
                ),
            });
        }
        #[cfg(not(unix))]
        let _ = ordering;
        match &self.backing {
            ShmRegionBacking::Heap(data) => {
                let guard = data
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                let first_range = self.checked_range(
                    first_offset,
                    first_output.len(),
                    guard.len(),
                    "SHM atomic u32 pair copy",
                )?;
                let second_range = self.checked_range(
                    second_offset,
                    second_output.len(),
                    guard.len(),
                    "SHM atomic u32 pair copy",
                )?;
                first_output.copy_from_slice(&guard[first_range]);
                std::sync::atomic::fence(Ordering::SeqCst);
                second_output.copy_from_slice(&guard[second_range]);
            }
            #[cfg(unix)]
            ShmRegionBacking::Mmap(m) => {
                self.checked_range(
                    first_offset,
                    first_output.len(),
                    m.len,
                    "SHM atomic u32 pair copy",
                )?;
                self.checked_range(
                    second_offset,
                    second_output.len(),
                    m.len,
                    "SHM atomic u32 pair copy",
                )?;
                let _guard = m
                    .mutex
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                // SAFETY: Both aligned ranges were checked above; the mapping
                // and its local exclusion lock remain live.
                unsafe { mmap_load_u32_words_ne(m, first_offset, first_output, ordering) };
                std::sync::atomic::fence(Ordering::SeqCst);
                unsafe { mmap_load_u32_words_ne(m, second_offset, second_output, ordering) };
            }
        }
        Ok(())
    }

    /// Compare two aligned native-endian `u32` ranges against `expected` bytes,
    /// separated by a [`Ordering::SeqCst`] fence while holding the local backing
    /// mutex once (`bd-ih8ak` Lever 4).
    ///
    /// Matches [`Self::atomic_copy_u32_pair_ne`] followed by byte equality
    /// against `expected` for both copies, without stack buffer zeroing,
    /// intermediate byte copies, or redundant range checks.
    ///
    /// # Errors
    ///
    /// Returns [`FrankenError::OutOfRange`] if either offset or `expected.len()`
    /// is not a multiple of four or exceeds the visible or backing length.
    #[inline]
    pub fn atomic_u32_pair_matches_ne(
        &self,
        first_offset: usize,
        second_offset: usize,
        expected: &[u8],
        ordering: Ordering,
    ) -> Result<bool> {
        let width = expected.len();
        if !first_offset.is_multiple_of(4)
            || !second_offset.is_multiple_of(4)
            || !width.is_multiple_of(4)
        {
            return Err(Self::out_of_range_unaligned_pair(
                first_offset,
                second_offset,
                width,
            ));
        }
        #[cfg(not(unix))]
        let _ = ordering;
        match &self.backing {
            ShmRegionBacking::Heap(data) => {
                let guard = data
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                let first_range = self.checked_range(
                    first_offset,
                    width,
                    guard.len(),
                    "SHM atomic u32 pair match",
                )?;
                let second_range = self.checked_range(
                    second_offset,
                    width,
                    guard.len(),
                    "SHM atomic u32 pair match",
                )?;
                if &guard[first_range] != expected {
                    return Ok(false);
                }
                std::sync::atomic::fence(Ordering::SeqCst);
                Ok(&guard[second_range] == expected)
            }
            #[cfg(unix)]
            ShmRegionBacking::Mmap(m) => {
                self.checked_range(first_offset, width, m.len, "SHM atomic u32 pair match")?;
                self.checked_range(second_offset, width, m.len, "SHM atomic u32 pair match")?;
                let (words, _) = expected.as_chunks::<4>();
                let _guard = m
                    .mutex
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                // SAFETY: Both aligned ranges were checked above; the mapping
                // and its local exclusion lock remain live.
                if !unsafe { mmap_u32_words_match_ne(m, first_offset, words, ordering) } {
                    return Ok(false);
                }
                std::sync::atomic::fence(Ordering::SeqCst);
                Ok(unsafe { mmap_u32_words_match_ne(m, second_offset, words, ordering) })
            }
        }
    }

    #[cold]
    #[inline(never)]
    fn out_of_range_unaligned_pair(
        first_offset: usize,
        second_offset: usize,
        width: usize,
    ) -> FrankenError {
        FrankenError::OutOfRange {
            what: "SHM atomic u32 pair match".to_owned(),
            value: format!("unaligned first={first_offset} second={second_offset} len={width}"),
        }
    }

    /// Store native-endian `u32` words from `input` while holding the local
    /// backing mutex once: the store-side mirror of [`Self::atomic_copy_u32_ne`].
    ///
    /// Mmap words are still stored individually with `AtomicU32`, in ascending
    /// offset order and each at `ordering`, as a run of
    /// [`Self::atomic_store_u32_ne`] calls stores them; only the per-word
    /// range check and the per-word hold of the local mutex are hoisted
    /// (bd-fuwx0). Independent mappings may observe any prefix of the run, as
    /// before. Local aliases, which take the same mutex, now observe none or
    /// all of it.
    ///
    /// # Errors
    ///
    /// Returns [`FrankenError::OutOfRange`] before storing any word if the
    /// offset or input length is not a multiple of four, or the whole range
    /// exceeds either the visible or backing length. Empty aligned ranges are
    /// allowed, including at the end of the region.
    ///
    /// # Panics
    ///
    /// Nonempty mmap stores panic for `Acquire` or `AcqRel` ordering, like
    /// `AtomicU32::store`.
    pub fn atomic_store_words_u32_ne(
        &self,
        offset: usize,
        input: &[u8],
        ordering: Ordering,
    ) -> Result<()> {
        if !offset.is_multiple_of(4) || !input.len().is_multiple_of(4) {
            return Err(FrankenError::OutOfRange {
                what: "SHM atomic u32 store run".to_owned(),
                value: format!("unaligned offset={offset} length={}", input.len()),
            });
        }
        #[cfg(not(unix))]
        let _ = ordering;
        match &self.backing {
            ShmRegionBacking::Heap(data) => {
                let mut guard = data
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                let range = self.checked_range(
                    offset,
                    input.len(),
                    guard.len(),
                    "SHM atomic u32 store run",
                )?;
                guard[range].copy_from_slice(input);
            }
            #[cfg(unix)]
            ShmRegionBacking::Mmap(m) => {
                self.checked_range(offset, input.len(), m.len, "SHM atomic u32 store run")?;
                let _guard = m
                    .mutex
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                // SAFETY: The whole aligned range was checked above; the
                // mapping and its local exclusion lock remain live.
                unsafe { mmap_store_u32_words_ne(m, offset, input, ordering) };
            }
        }
        Ok(())
    }

    /// Store the same aligned native-endian `u32` byte slice at `first_offset`
    /// and `second_offset`, separated by a [`Ordering::SeqCst`] fence while
    /// holding the local backing mutex once (`bd-ih8ak` Lever 5 v13).
    ///
    /// Matches two [`Self::atomic_store_words_u32_ne`] calls with a `SeqCst`
    /// fence between them (copy 2 then copy 1 of the WAL-index header).
    ///
    /// # Errors
    ///
    /// Returns [`FrankenError::OutOfRange`] before modifying either range if
    /// either offset or `input.len()` is not a multiple of four or exceeds the
    /// visible or backing length.
    ///
    /// # Panics
    ///
    /// Nonempty mmap stores panic for `Acquire` or `AcqRel` ordering, like
    /// `AtomicU32::store`.
    pub fn atomic_store_u32_pair_ne(
        &self,
        first_offset: usize,
        second_offset: usize,
        input: &[u8],
        ordering: Ordering,
    ) -> Result<()> {
        let width = input.len();
        if !first_offset.is_multiple_of(4)
            || !second_offset.is_multiple_of(4)
            || !width.is_multiple_of(4)
        {
            return Err(Self::out_of_range_unaligned_pair(
                first_offset,
                second_offset,
                width,
            ));
        }
        #[cfg(not(unix))]
        let _ = ordering;
        match &self.backing {
            ShmRegionBacking::Heap(data) => {
                let mut guard = data
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                let first_range = self.checked_range(
                    first_offset,
                    width,
                    guard.len(),
                    "SHM atomic u32 pair store",
                )?;
                let second_range = self.checked_range(
                    second_offset,
                    width,
                    guard.len(),
                    "SHM atomic u32 pair store",
                )?;
                guard[first_range].copy_from_slice(input);
                std::sync::atomic::fence(Ordering::SeqCst);
                guard[second_range].copy_from_slice(input);
            }
            #[cfg(unix)]
            ShmRegionBacking::Mmap(m) => {
                self.checked_range(first_offset, width, m.len, "SHM atomic u32 pair store")?;
                self.checked_range(second_offset, width, m.len, "SHM atomic u32 pair store")?;
                let _guard = m
                    .mutex
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                // SAFETY: Both aligned ranges were checked above; the mapping
                // and its local exclusion lock remain live.
                unsafe { mmap_store_u32_words_ne(m, first_offset, input, ordering) };
                std::sync::atomic::fence(Ordering::SeqCst);
                unsafe { mmap_store_u32_words_ne(m, second_offset, input, ordering) };
            }
        }
        Ok(())
    }

    /// Atomically load two adjacent native-endian `u32` words at `offset` and
    /// `offset + 4` while holding the local backing mutex once (`bd-ih8ak`
    /// Lever 5 v13).
    ///
    /// # Errors
    ///
    /// Returns [`FrankenError::OutOfRange`] if `offset` is not 4-byte aligned
    /// or `offset..offset + 8` exceeds the visible or backing length.
    #[inline]
    pub fn atomic_load_u32_pair_ne(&self, offset: usize, ordering: Ordering) -> Result<(u32, u32)> {
        if !offset.is_multiple_of(4) {
            return Err(FrankenError::OutOfRange {
                what: "SHM atomic u32 pair load".to_owned(),
                value: format!("unaligned offset={offset}"),
            });
        }
        #[cfg(not(unix))]
        let _ = ordering;
        match &self.backing {
            ShmRegionBacking::Heap(data) => {
                let guard = data
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                let range =
                    self.checked_range(offset, 8, guard.len(), "SHM atomic u32 pair load")?;
                let bytes = &guard[range];
                let first = u32::from_ne_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]);
                let second = u32::from_ne_bytes([bytes[4], bytes[5], bytes[6], bytes[7]]);
                Ok((first, second))
            }
            #[cfg(unix)]
            ShmRegionBacking::Mmap(m) => {
                self.checked_range(offset, 8, m.len, "SHM atomic u32 pair load")?;
                let _guard = m
                    .mutex
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                // SAFETY: `offset..offset + 8` was checked above and is 4-byte
                // aligned; the mapping and its local exclusion lock remain live.
                let (first, second) = match ordering {
                    Ordering::Acquire => unsafe {
                        (
                            atomic_u32_at(m, offset).load(Ordering::Acquire),
                            atomic_u32_at(m, offset + 4).load(Ordering::Acquire),
                        )
                    },
                    Ordering::Relaxed => unsafe {
                        (
                            atomic_u32_at(m, offset).load(Ordering::Relaxed),
                            atomic_u32_at(m, offset + 4).load(Ordering::Relaxed),
                        )
                    },
                    Ordering::SeqCst => unsafe {
                        (
                            atomic_u32_at(m, offset).load(Ordering::SeqCst),
                            atomic_u32_at(m, offset + 4).load(Ordering::SeqCst),
                        )
                    },
                    other => unsafe {
                        (
                            atomic_u32_at(m, offset).load(other),
                            atomic_u32_at(m, offset + 4).load(other),
                        )
                    },
                };
                Ok((first, second))
            }
        }
    }

    /// Atomically store one native-endian `u32` and one native-endian `u16`
    /// while holding the local backing mutex once (`bd-ih8ak` Lever 5 v13).
    ///
    /// # Errors
    ///
    /// Returns [`FrankenError::OutOfRange`] before modifying either word if
    /// alignment or bounds checks fail.
    #[inline]
    pub fn atomic_store_u32_and_u16_ne(
        &self,
        u32_offset: usize,
        u32_value: u32,
        u16_offset: usize,
        u16_value: u16,
        ordering: Ordering,
    ) -> Result<()> {
        if !u32_offset.is_multiple_of(4) || !u16_offset.is_multiple_of(2) {
            return Err(FrankenError::OutOfRange {
                what: "SHM atomic u32+u16 store".to_owned(),
                value: format!("unaligned u32_offset={u32_offset} u16_offset={u16_offset}"),
            });
        }
        #[cfg(not(unix))]
        let _ = ordering;
        match &self.backing {
            ShmRegionBacking::Heap(data) => {
                let mut guard = data
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                let r32 =
                    self.checked_range(u32_offset, 4, guard.len(), "SHM atomic u32+u16 store")?;
                let r16 =
                    self.checked_range(u16_offset, 2, guard.len(), "SHM atomic u32+u16 store")?;
                guard[r32].copy_from_slice(&u32_value.to_ne_bytes());
                guard[r16].copy_from_slice(&u16_value.to_ne_bytes());
            }
            #[cfg(unix)]
            ShmRegionBacking::Mmap(m) => {
                self.checked_range(u32_offset, 4, m.len, "SHM atomic u32+u16 store")?;
                self.checked_range(u16_offset, 2, m.len, "SHM atomic u32+u16 store")?;
                let _guard = m
                    .mutex
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                // SAFETY: Both offsets were alignment- and bounds-checked
                // above; the mapping and its local exclusion lock remain live.
                match ordering {
                    Ordering::Release => unsafe {
                        atomic_u32_at(m, u32_offset).store(u32_value, Ordering::Release);
                        atomic_u16_at(m, u16_offset).store(u16_value, Ordering::Release);
                    },
                    Ordering::Relaxed => unsafe {
                        atomic_u32_at(m, u32_offset).store(u32_value, Ordering::Relaxed);
                        atomic_u16_at(m, u16_offset).store(u16_value, Ordering::Relaxed);
                    },
                    Ordering::SeqCst => unsafe {
                        atomic_u32_at(m, u32_offset).store(u32_value, Ordering::SeqCst);
                        atomic_u16_at(m, u16_offset).store(u16_value, Ordering::SeqCst);
                    },
                    other => unsafe {
                        atomic_u32_at(m, u32_offset).store(u32_value, other);
                        atomic_u16_at(m, u16_offset).store(u16_value, other);
                    },
                }
            }
        }
        Ok(())
    }

    /// Revalidate a WAL-index reader boundary (`nBackfill`, optional read mark,
    /// and copy 1 of the WAL-index header) under one backing-mutex acquisition
    /// while preserving the exact `SeqCst` fence between `nBackfill` and the
    /// read-mark / header checks (`bd-ih8ak` Lever 5 v13).
    ///
    /// Returns `Ok(Some(backfilled_frames))` when both the optional read mark
    /// and copy 1 of the header match `expected_header`; `Ok(None)` on any
    /// mismatch.
    ///
    /// # Errors
    ///
    /// Returns [`FrankenError::OutOfRange`] if any offset or `expected_header`
    /// length is unaligned or exceeds the region bounds.
    #[inline]
    pub fn atomic_revalidate_wal_reader_ne(
        &self,
        backfill_offset: usize,
        read_mark_check: Option<(usize, u32)>,
        expected_header: &[u8],
    ) -> Result<Option<u32>> {
        let header_len = expected_header.len();
        if !backfill_offset.is_multiple_of(4)
            || !header_len.is_multiple_of(4)
            || read_mark_check.is_some_and(|(off, _)| !off.is_multiple_of(4))
        {
            return Err(FrankenError::OutOfRange {
                what: "SHM atomic WAL reader revalidate".to_owned(),
                value: format!(
                    "unaligned backfill={backfill_offset} header_len={header_len} mark={read_mark_check:?}"
                ),
            });
        }
        match &self.backing {
            ShmRegionBacking::Heap(data) => {
                let guard = data
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                let backfill_range = self.checked_range(
                    backfill_offset,
                    4,
                    guard.len(),
                    "SHM atomic WAL reader revalidate",
                )?;
                let mark_range = if let Some((mark_offset, _)) = read_mark_check {
                    Some(self.checked_range(
                        mark_offset,
                        4,
                        guard.len(),
                        "SHM atomic WAL reader revalidate",
                    )?)
                } else {
                    None
                };
                let hdr_range = self.checked_range(
                    0,
                    header_len,
                    guard.len(),
                    "SHM atomic WAL reader revalidate",
                )?;
                let b = &guard[backfill_range];
                let backfilled_frames = u32::from_ne_bytes([b[0], b[1], b[2], b[3]]);
                std::sync::atomic::fence(Ordering::SeqCst);
                if let (Some((_, expected_mark)), Some(mr)) = (read_mark_check, mark_range) {
                    let mb = &guard[mr];
                    let actual_mark = u32::from_ne_bytes([mb[0], mb[1], mb[2], mb[3]]);
                    if actual_mark != expected_mark {
                        return Ok(None);
                    }
                }
                if &guard[hdr_range] != expected_header {
                    return Ok(None);
                }
                Ok(Some(backfilled_frames))
            }
            #[cfg(unix)]
            ShmRegionBacking::Mmap(m) => {
                self.checked_range(
                    backfill_offset,
                    4,
                    m.len,
                    "SHM atomic WAL reader revalidate",
                )?;
                if let Some((mark_offset, _)) = read_mark_check {
                    self.checked_range(mark_offset, 4, m.len, "SHM atomic WAL reader revalidate")?;
                }
                self.checked_range(0, header_len, m.len, "SHM atomic WAL reader revalidate")?;
                let (words, _) = expected_header.as_chunks::<4>();
                let _guard = m
                    .mutex
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                // SAFETY: All ranges were alignment- and bounds-checked above;
                // the mapping and its local exclusion lock remain live.
                let backfilled_frames =
                    unsafe { atomic_u32_at(m, backfill_offset) }.load(Ordering::Acquire);
                std::sync::atomic::fence(Ordering::SeqCst);
                if let Some((mark_offset, expected_mark)) = read_mark_check {
                    let actual_mark =
                        unsafe { atomic_u32_at(m, mark_offset) }.load(Ordering::Acquire);
                    if actual_mark != expected_mark {
                        return Ok(None);
                    }
                }
                if !unsafe { mmap_u32_words_match_ne(m, 0, words, Ordering::Acquire) } {
                    return Ok(None);
                }
                Ok(Some(backfilled_frames))
            }
        }
    }

    /// Atomically store a native-endian `u32` at the given byte offset.
    ///
    /// Uses the same backing and access protocol as [`Self::atomic_load_u32_ne`].
    ///
    /// # Errors
    ///
    /// Returns [`FrankenError::OutOfRange`] if the offset is not 4-byte aligned,
    /// would overflow, or exceeds the visible or backing length.
    ///
    /// # Panics
    ///
    /// Mmap-backed stores panic for `Acquire` or `AcqRel` ordering, like
    /// `AtomicU32::store`.
    pub fn atomic_store_u32_ne(&self, offset: usize, val: u32, ordering: Ordering) -> Result<()> {
        #[cfg(not(unix))]
        let _ = ordering;
        match &self.backing {
            ShmRegionBacking::Heap(data) => {
                let mut guard = data
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                let range = self.checked_aligned_u32_offset(offset, guard.len())?;
                guard[range].copy_from_slice(&val.to_ne_bytes());
                Ok(())
            }
            #[cfg(unix)]
            ShmRegionBacking::Mmap(m) => {
                self.checked_aligned_u32_offset(offset, m.len)?;
                let _guard = m
                    .mutex
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                // SAFETY: Bounds/alignment were checked; the backing owns the
                // mapping and its mutex excludes local conflicting accesses.
                unsafe { atomic_u32_at(m, offset) }.store(val, ordering);
                Ok(())
            }
        }
    }

    /// Whether any native-endian `u32` word among the `count` words starting
    /// at `offset` is nonzero, holding the local backing mutex once. Each
    /// word is read with a fixed-width load at `ordering`.
    ///
    /// # Errors
    ///
    /// Returns [`FrankenError::OutOfRange`] if the offset is not 4-byte
    /// aligned or the range exceeds the visible or backing length.
    ///
    /// # Panics
    ///
    /// Nonempty mmap ranges panic for `Release` or `AcqRel` ordering.
    pub fn atomic_any_nonzero_u32_ne(
        &self,
        offset: usize,
        count: usize,
        ordering: Ordering,
    ) -> Result<bool> {
        #[cfg(not(unix))]
        let _ = ordering;
        if !offset.is_multiple_of(4) {
            return Err(FrankenError::OutOfRange {
                what: "SHM atomic u32 scan".to_owned(),
                value: format!("unaligned offset={offset}"),
            });
        }
        let width = count
            .checked_mul(4)
            .ok_or_else(|| FrankenError::OutOfRange {
                what: "SHM atomic u32 scan".to_owned(),
                value: format!("count={count}"),
            })?;
        match &self.backing {
            ShmRegionBacking::Heap(data) => {
                let guard = data
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                let range =
                    self.checked_range(offset, width, guard.len(), "SHM atomic u32 scan")?;
                Ok(guard[range].iter().any(|&byte| byte != 0))
            }
            #[cfg(unix)]
            ShmRegionBacking::Mmap(m) => {
                self.checked_range(offset, width, m.len, "SHM atomic u32 scan")?;
                let _guard = m
                    .mutex
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                // SAFETY: The complete aligned range was checked; the mapping
                // and backing mutex span every load.
                Ok((0..count).any(|index| {
                    unsafe { atomic_u32_at(m, offset + index * 4) }.load(ordering) != 0
                }))
            }
        }
    }

    /// Zero every nonzero native-endian `u32` word among the `count` words
    /// starting at `offset`, holding the local backing mutex once.
    ///
    /// Each word is read with a `Relaxed` fixed-width load and, only when
    /// nonzero, stored as zero with `ordering`. Words already zero are not
    /// written, so the caller must be the only writer of the range (as the
    /// WAL write-lock owner is for WAL-index slots).
    ///
    /// # Errors
    ///
    /// Returns [`FrankenError::OutOfRange`] before any store if the offset is
    /// not 4-byte aligned or the range exceeds the visible or backing length.
    ///
    /// # Panics
    ///
    /// Nonempty mmap ranges panic for `Acquire` or `AcqRel` ordering.
    pub fn atomic_clear_nonzero_u32_ne(
        &self,
        offset: usize,
        count: usize,
        ordering: Ordering,
    ) -> Result<()> {
        #[cfg(not(unix))]
        let _ = ordering;
        if !offset.is_multiple_of(4) {
            return Err(FrankenError::OutOfRange {
                what: "SHM atomic u32 clear".to_owned(),
                value: format!("unaligned offset={offset}"),
            });
        }
        let width = count
            .checked_mul(4)
            .ok_or_else(|| FrankenError::OutOfRange {
                what: "SHM atomic u32 clear".to_owned(),
                value: format!("count={count}"),
            })?;
        match &self.backing {
            ShmRegionBacking::Heap(data) => {
                let mut guard = data
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                let range =
                    self.checked_range(offset, width, guard.len(), "SHM atomic u32 clear")?;
                guard[range].fill(0);
                Ok(())
            }
            #[cfg(unix)]
            ShmRegionBacking::Mmap(m) => {
                self.checked_range(offset, width, m.len, "SHM atomic u32 clear")?;
                let _guard = m
                    .mutex
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                for index in 0..count {
                    // SAFETY: The complete aligned range was checked; the
                    // mapping and backing mutex span every access.
                    let word = unsafe { atomic_u32_at(m, offset + index * 4) };
                    if word.load(Ordering::Relaxed) != 0 {
                        word.store(0, ordering);
                    }
                }
                Ok(())
            }
        }
    }

    /// Atomically load a native-endian `u16` at the given byte offset.
    ///
    /// Heap-backed regions emulate the atomic through the region mutex.
    /// Mmap-backed regions use `AtomicU16` while holding that same mutex for
    /// local aliases. Independent mappings must follow the region's atomic
    /// access protocol, including fixed-width access to WAL-index hash slots.
    ///
    /// # Errors
    ///
    /// Returns [`FrankenError::OutOfRange`] if the offset is not 2-byte aligned,
    /// would overflow, or exceeds the visible or backing length.
    ///
    /// # Panics
    ///
    /// Mmap-backed loads panic for `Release` or `AcqRel` ordering, like
    /// `AtomicU16::load`.
    pub fn atomic_load_u16_ne(&self, offset: usize, ordering: Ordering) -> Result<u16> {
        #[cfg(not(unix))]
        let _ = ordering;
        match &self.backing {
            ShmRegionBacking::Heap(data) => {
                let guard = data
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                let range = self.checked_aligned_u16_offset(offset, guard.len())?;
                let bytes: [u8; 2] = guard[range].try_into().expect("slice is exactly 2 bytes");
                Ok(u16::from_ne_bytes(bytes))
            }
            #[cfg(unix)]
            ShmRegionBacking::Mmap(m) => {
                self.checked_aligned_u16_offset(offset, m.len)?;
                let _guard = m
                    .mutex
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                // SAFETY: Bounds/alignment were checked; the backing owns the
                // mapping and its mutex excludes local conflicting accesses.
                Ok(unsafe { atomic_u16_at(m, offset) }.load(ordering))
            }
        }
    }

    /// Copy native-endian `u16` words while holding the local backing mutex once.
    ///
    /// Mmap words retain individual `AtomicU16` loads and the same fixed-width
    /// protocol as [`Self::atomic_load_u16_ne`]. This is not an atomic snapshot
    /// across words or independent mappings.
    ///
    /// # Errors
    ///
    /// Returns [`FrankenError::OutOfRange`] before changing `output` if the
    /// offset or output length is not even, or the whole range exceeds either
    /// the visible or backing length. Empty aligned ranges are allowed.
    ///
    /// # Panics
    ///
    /// Nonempty mmap copies panic for `Release` or `AcqRel` ordering.
    pub fn atomic_copy_u16_ne(
        &self,
        offset: usize,
        output: &mut [u8],
        ordering: Ordering,
    ) -> Result<()> {
        if !offset.is_multiple_of(2) || !output.len().is_multiple_of(2) {
            return Err(FrankenError::OutOfRange {
                what: "SHM atomic u16 copy".to_owned(),
                value: format!("unaligned offset={offset} length={}", output.len()),
            });
        }
        #[cfg(not(unix))]
        let _ = ordering;
        match &self.backing {
            ShmRegionBacking::Heap(data) => {
                let guard = data
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                let range =
                    self.checked_range(offset, output.len(), guard.len(), "SHM atomic u16 copy")?;
                output.copy_from_slice(&guard[range]);
            }
            #[cfg(unix)]
            ShmRegionBacking::Mmap(m) => {
                self.checked_range(offset, output.len(), m.len, "SHM atomic u16 copy")?;
                let _guard = m
                    .mutex
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                for (index, bytes) in output.as_chunks_mut::<2>().0.iter_mut().enumerate() {
                    // SAFETY: The complete aligned range and both lengths were
                    // checked; the mapping and backing mutex span every load.
                    let value = unsafe { atomic_u16_at(m, offset + index * 2) }.load(ordering);
                    *bytes = value.to_ne_bytes();
                }
            }
        }
        Ok(())
    }

    /// Index of the first zero native-endian `u16` word among the `count`
    /// words starting at `offset`, holding the local backing mutex once;
    /// `None` when every word is nonzero.
    ///
    /// Words are read in ascending order with fixed-width loads at `ordering`
    /// and no word after the first zero is read, so the answer is the one a
    /// loop of [`Self::atomic_load_u16_ne`] calls gives when nothing stores to
    /// the range meanwhile. This is not an atomic snapshot across words or
    /// independent mappings.
    ///
    /// # Errors
    ///
    /// Returns [`FrankenError::OutOfRange`] if the offset is not 2-byte
    /// aligned or the range exceeds the visible or backing length. Empty
    /// aligned ranges are allowed.
    ///
    /// # Panics
    ///
    /// Nonempty mmap ranges panic for `Release` or `AcqRel` ordering.
    pub fn atomic_first_zero_u16_ne(
        &self,
        offset: usize,
        count: usize,
        ordering: Ordering,
    ) -> Result<Option<usize>> {
        #[cfg(not(unix))]
        let _ = ordering;
        if !offset.is_multiple_of(2) {
            return Err(FrankenError::OutOfRange {
                what: "SHM atomic u16 scan".to_owned(),
                value: format!("unaligned offset={offset}"),
            });
        }
        let width = count
            .checked_mul(2)
            .ok_or_else(|| FrankenError::OutOfRange {
                what: "SHM atomic u16 scan".to_owned(),
                value: format!("count={count}"),
            })?;
        match &self.backing {
            ShmRegionBacking::Heap(data) => {
                let guard = data
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                let range =
                    self.checked_range(offset, width, guard.len(), "SHM atomic u16 scan")?;
                Ok(guard[range]
                    .as_chunks::<2>()
                    .0
                    .iter()
                    .position(|word| *word == [0, 0]))
            }
            #[cfg(unix)]
            ShmRegionBacking::Mmap(m) => {
                self.checked_range(offset, width, m.len, "SHM atomic u16 scan")?;
                let _guard = m
                    .mutex
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                // SAFETY: The complete aligned range was checked; the mapping
                // and backing mutex span every load.
                Ok((0..count).position(|index| {
                    unsafe { atomic_u16_at(m, offset + index * 2) }.load(ordering) == 0
                }))
            }
        }
    }

    /// Atomically store a native-endian `u16` at the given byte offset.
    ///
    /// Uses the same backing and access protocol as [`Self::atomic_load_u16_ne`].
    ///
    /// # Errors
    ///
    /// Returns [`FrankenError::OutOfRange`] if the offset is not 2-byte aligned,
    /// would overflow, or exceeds the visible or backing length.
    ///
    /// # Panics
    ///
    /// Mmap-backed stores panic for `Acquire` or `AcqRel` ordering, like
    /// `AtomicU16::store`.
    pub fn atomic_store_u16_ne(&self, offset: usize, val: u16, ordering: Ordering) -> Result<()> {
        #[cfg(not(unix))]
        let _ = ordering;
        match &self.backing {
            ShmRegionBacking::Heap(data) => {
                let mut guard = data
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                let range = self.checked_aligned_u16_offset(offset, guard.len())?;
                guard[range].copy_from_slice(&val.to_ne_bytes());
                Ok(())
            }
            #[cfg(unix)]
            ShmRegionBacking::Mmap(m) => {
                self.checked_aligned_u16_offset(offset, m.len)?;
                let _guard = m
                    .mutex
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                // SAFETY: Bounds/alignment were checked; the backing owns the
                // mapping and its mutex excludes local conflicting accesses.
                unsafe { atomic_u16_at(m, offset) }.store(val, ordering);
                Ok(())
            }
        }
    }

    /// Atomically load a little-endian `u64` at the given byte offset.
    ///
    /// Heap-backed regions emulate the atomic through the region mutex.
    /// Mmap-backed regions use a native `AtomicU64` over the shared mapping so
    /// updates are visible across processes that map the same file.
    ///
    /// # Errors
    ///
    /// Returns [`FrankenError::OutOfRange`] if the offset is unaligned, would
    /// overflow, or `offset + 8 > self.len()`.
    pub fn atomic_load_u64_le(&self, offset: usize, ordering: Ordering) -> Result<u64> {
        #[cfg(not(unix))]
        let _ = ordering;
        match &self.backing {
            ShmRegionBacking::Heap(data) => {
                let guard = data
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                let range = self.checked_aligned_u64_offset(offset, guard.len())?;
                let bytes: [u8; 8] = guard[range].try_into().expect("slice is exactly 8 bytes");
                Ok(u64::from_le_bytes(bytes))
            }
            #[cfg(unix)]
            ShmRegionBacking::Mmap(m) => {
                self.checked_aligned_u64_offset(offset, m.len)?;
                let _guard = m
                    .mutex
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                // SAFETY: `offset` bounds/alignment were validated above and
                // the mapping stays alive for the duration of the guard.
                let raw = unsafe { atomic_u64_at(m.ptr, offset) }.load(ordering);
                Ok(u64::from_le(raw))
            }
        }
    }

    /// Atomically store a little-endian `u64` at the given byte offset.
    ///
    /// # Errors
    ///
    /// Returns [`FrankenError::OutOfRange`] if the offset is unaligned, would
    /// overflow, or `offset + 8 > self.len()`.
    pub fn atomic_store_u64_le(&self, offset: usize, val: u64, ordering: Ordering) -> Result<()> {
        #[cfg(not(unix))]
        let _ = ordering;
        match &self.backing {
            ShmRegionBacking::Heap(data) => {
                let mut guard = data
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                let range = self.checked_aligned_u64_offset(offset, guard.len())?;
                guard[range].copy_from_slice(&val.to_le_bytes());
                Ok(())
            }
            #[cfg(unix)]
            ShmRegionBacking::Mmap(m) => {
                self.checked_aligned_u64_offset(offset, m.len)?;
                let _guard = m
                    .mutex
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                // SAFETY: `offset` bounds/alignment were validated above and
                // the mapping stays alive for the duration of the guard.
                unsafe { atomic_u64_at(m.ptr, offset) }.store(val.to_le(), ordering);
                Ok(())
            }
        }
    }

    /// Atomically add `delta` to a little-endian `u64`, returning the previous value.
    ///
    /// # Errors
    ///
    /// Returns [`FrankenError::OutOfRange`] if the offset is unaligned, would
    /// overflow, or `offset + 8 > self.len()`.
    pub fn atomic_fetch_add_u64_le(
        &self,
        offset: usize,
        delta: u64,
        ordering: Ordering,
    ) -> Result<u64> {
        #[cfg(not(unix))]
        let _ = ordering;
        match &self.backing {
            ShmRegionBacking::Heap(data) => {
                let mut guard = data
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                let range = self.checked_aligned_u64_offset(offset, guard.len())?;
                let current = u64::from_le_bytes(
                    guard[range.clone()]
                        .try_into()
                        .expect("slice is exactly 8 bytes"),
                );
                let next = current.wrapping_add(delta);
                guard[range].copy_from_slice(&next.to_le_bytes());
                Ok(current)
            }
            #[cfg(unix)]
            ShmRegionBacking::Mmap(m) => {
                self.checked_aligned_u64_offset(offset, m.len)?;
                let _guard = m
                    .mutex
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                loop {
                    // SAFETY: `offset` bounds/alignment were validated above and
                    // the mapping stays alive for the duration of the guard.
                    let atom = unsafe { atomic_u64_at(m.ptr, offset) };
                    let current = u64::from_le(atom.load(Ordering::Acquire));
                    let next = current.wrapping_add(delta);
                    if atom
                        .compare_exchange(
                            current.to_le(),
                            next.to_le(),
                            ordering,
                            Ordering::Acquire,
                        )
                        .is_ok()
                    {
                        return Ok(current);
                    }
                }
            }
        }
    }

    /// Atomically compare-exchange a little-endian `u64`.
    ///
    /// Returns `Ok(Ok(previous))` on success and `Ok(Err(actual))` on compare
    /// failure, matching `AtomicU64::compare_exchange`.
    ///
    /// # Errors
    ///
    /// Returns [`FrankenError::OutOfRange`] if the offset is unaligned, would
    /// overflow, or `offset + 8 > self.len()`.
    pub fn atomic_compare_exchange_u64_le(
        &self,
        offset: usize,
        current: u64,
        new: u64,
        success: Ordering,
        failure: Ordering,
    ) -> Result<std::result::Result<u64, u64>> {
        #[cfg(not(unix))]
        let _ = (success, failure);
        match &self.backing {
            ShmRegionBacking::Heap(data) => {
                let mut guard = data
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                let range = self.checked_aligned_u64_offset(offset, guard.len())?;
                let actual = u64::from_le_bytes(
                    guard[range.clone()]
                        .try_into()
                        .expect("slice is exactly 8 bytes"),
                );
                if actual == current {
                    guard[range].copy_from_slice(&new.to_le_bytes());
                    Ok(Ok(actual))
                } else {
                    Ok(Err(actual))
                }
            }
            #[cfg(unix)]
            ShmRegionBacking::Mmap(m) => {
                self.checked_aligned_u64_offset(offset, m.len)?;
                let _guard = m
                    .mutex
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                // SAFETY: `offset` bounds/alignment were validated above and
                // the mapping stays alive for the duration of the guard.
                Ok(unsafe { atomic_u64_at(m.ptr, offset) }
                    .compare_exchange(current.to_le(), new.to_le(), success, failure)
                    .map(u64::from_le)
                    .map_err(u64::from_le))
            }
        }
    }

    /// Resize a heap-backed shared-memory region without panicking on OOM.
    ///
    /// Note that `Clone` on a heap-backed `ShmRegion` deep-copies the buffer,
    /// so existing clones are independent and unaffected by this resize.
    /// Mmap-backed regions (when present) still alias by design and would
    /// share the new size if they could be resized — but mmap-backed resizing
    /// is not supported here and must go through `shm_map` again.
    ///
    /// # Errors
    ///
    /// Returns [`FrankenError::Unsupported`] for mmap-backed regions, which
    /// must be remapped by calling `shm_map` again with the new size.
    pub fn try_resize_heap(&mut self, new_size: usize) -> Result<()> {
        match &self.backing {
            ShmRegionBacking::Heap(data) => {
                let mut guard = data
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                if new_size > guard.len() {
                    let current_len = guard.len();
                    guard
                        .try_reserve_exact(new_size.saturating_sub(current_len))
                        .map_err(|_| FrankenError::OutOfMemory)?;
                    guard.resize(new_size, 0);
                } else if new_size < guard.len() {
                    guard.truncate(new_size);
                }
                self.len = new_size;
                Ok(())
            }
            #[cfg(unix)]
            ShmRegionBacking::Mmap(_) => Err(FrankenError::Unsupported),
        }
    }

    /// Heap-backed storage accounting, when available.
    #[must_use]
    pub fn heap_len_and_capacity(&self) -> Option<(usize, usize)> {
        match &self.backing {
            ShmRegionBacking::Heap(data) => {
                let guard = data
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                Some((guard.len(), guard.capacity()))
            }
            #[cfg(unix)]
            ShmRegionBacking::Mmap(_) => None,
        }
    }

    /// Returns `true` if this region is backed by mmap (multi-process visible).
    #[must_use]
    pub fn is_mmap_backed(&self) -> bool {
        match &self.backing {
            ShmRegionBacking::Heap(_) => false,
            #[cfg(unix)]
            ShmRegionBacking::Mmap(_) => true,
        }
    }

    #[inline]
    fn checked_range(
        &self,
        offset: usize,
        width: usize,
        actual_len: usize,
        what: &'static str,
    ) -> Result<Range<usize>> {
        Self::checked_range_for_len(offset, width, self.len.min(actual_len), what)
    }

    #[inline]
    fn checked_aligned_u32_offset(&self, offset: usize, actual_len: usize) -> Result<Range<usize>> {
        if !offset.is_multiple_of(4) {
            return Err(Self::out_of_range_unaligned_offset(
                "SHM atomic u32 access",
                offset,
            ));
        }
        self.checked_range(offset, 4, actual_len, "SHM atomic u32 access")
    }

    #[inline]
    fn checked_aligned_u16_offset(&self, offset: usize, actual_len: usize) -> Result<Range<usize>> {
        if !offset.is_multiple_of(2) {
            return Err(Self::out_of_range_unaligned_offset(
                "SHM atomic u16 access",
                offset,
            ));
        }
        self.checked_range(offset, 2, actual_len, "SHM atomic u16 access")
    }

    #[inline]
    fn checked_aligned_u64_offset(&self, offset: usize, actual_len: usize) -> Result<Range<usize>> {
        if !offset.is_multiple_of(std::mem::align_of::<u64>()) {
            return Err(Self::out_of_range_unaligned_offset(
                "SHM atomic u64 access",
                offset,
            ));
        }
        self.checked_range(offset, 8, actual_len, "SHM atomic u64 access")
    }

    #[inline]
    fn checked_range_for_len(
        offset: usize,
        width: usize,
        len: usize,
        what: &'static str,
    ) -> Result<Range<usize>> {
        match offset.checked_add(width) {
            Some(end) if end <= len => Ok(offset..end),
            _ => Err(Self::out_of_range_bounds(what, offset, width, len)),
        }
    }

    #[cold]
    #[inline(never)]
    fn out_of_range_unaligned_offset(what: &'static str, offset: usize) -> FrankenError {
        FrankenError::OutOfRange {
            what: what.to_owned(),
            value: format!("unaligned offset={offset}"),
        }
    }

    #[cold]
    #[inline(never)]
    fn out_of_range_bounds(
        what: &'static str,
        offset: usize,
        width: usize,
        len: usize,
    ) -> FrankenError {
        FrankenError::OutOfRange {
            what: what.to_owned(),
            value: format!("offset={offset} width={width} len={len}"),
        }
    }
}

#[cfg(unix)]
#[allow(clippy::cast_ptr_alignment)]
unsafe fn atomic_u32_at(backing: &MmapBacking, offset: usize) -> &AtomicU32 {
    // SAFETY: Callers hold the backing mutex and validate 4-byte alignment and
    // bounds. mmap supplies a page-aligned base; the borrow keeps it mapped.
    // The atomic reference never escapes the caller's locked operation.
    unsafe { &*backing.ptr.add(offset).cast::<AtomicU32>() }
}

#[cfg(unix)]
#[allow(clippy::cast_ptr_alignment)]
unsafe fn atomic_u16_at(backing: &MmapBacking, offset: usize) -> &AtomicU16 {
    // SAFETY: Callers hold the backing mutex and validate 2-byte alignment and
    // bounds. mmap supplies a page-aligned base; the borrow keeps it mapped.
    // The atomic reference never escapes the caller's locked operation.
    unsafe { &*backing.ptr.add(offset).cast::<AtomicU16>() }
}

#[cfg(unix)]
#[allow(clippy::cast_ptr_alignment)]
unsafe fn atomic_u64_at<'a>(ptr: *mut u8, offset: usize) -> &'a AtomicU64 {
    // SAFETY: callers only use this on MAP_SHARED mmap regions. mmap returns
    // page-aligned base addresses, and `checked_aligned_u64_offset()` ensures
    // the final byte offset stays 8-byte aligned and in-bounds.
    unsafe { &*ptr.add(offset).cast::<AtomicU64>() }
}

/// Load a contiguous run of 4-byte-aligned native-endian `u32` words from an
/// mmap SHM region, dispatching `ordering` once outside the word loop so LLVM
/// emits straight atomic loads without a per-word ordering switch (`bd-ih8ak`
/// Lever 5 v13).
#[cfg(unix)]
#[inline]
unsafe fn mmap_load_u32_words_ne(
    backing: &MmapBacking,
    offset: usize,
    output: &mut [u8],
    ordering: Ordering,
) {
    let (chunks, _) = output.as_chunks_mut::<4>();
    match ordering {
        Ordering::Acquire => {
            for (index, bytes) in chunks.iter_mut().enumerate() {
                let value =
                    unsafe { atomic_u32_at(backing, offset + index * 4) }.load(Ordering::Acquire);
                *bytes = value.to_ne_bytes();
            }
        }
        Ordering::Relaxed => {
            for (index, bytes) in chunks.iter_mut().enumerate() {
                let value =
                    unsafe { atomic_u32_at(backing, offset + index * 4) }.load(Ordering::Relaxed);
                *bytes = value.to_ne_bytes();
            }
        }
        Ordering::SeqCst => {
            for (index, bytes) in chunks.iter_mut().enumerate() {
                let value =
                    unsafe { atomic_u32_at(backing, offset + index * 4) }.load(Ordering::SeqCst);
                *bytes = value.to_ne_bytes();
            }
        }
        other => {
            for (index, bytes) in chunks.iter_mut().enumerate() {
                let value = unsafe { atomic_u32_at(backing, offset + index * 4) }.load(other);
                *bytes = value.to_ne_bytes();
            }
        }
    }
}

/// Compare a contiguous run of 4-byte-aligned native-endian `u32` words in an
/// mmap SHM region against `words`, dispatching `ordering` once outside the
/// word loop (`bd-ih8ak` Lever 5 v13).
#[cfg(unix)]
#[inline]
unsafe fn mmap_u32_words_match_ne(
    backing: &MmapBacking,
    offset: usize,
    words: &[[u8; 4]],
    ordering: Ordering,
) -> bool {
    match ordering {
        Ordering::Acquire => {
            for (index, &exp_bytes) in words.iter().enumerate() {
                let actual =
                    unsafe { atomic_u32_at(backing, offset + index * 4) }.load(Ordering::Acquire);
                if actual != u32::from_ne_bytes(exp_bytes) {
                    return false;
                }
            }
        }
        Ordering::Relaxed => {
            for (index, &exp_bytes) in words.iter().enumerate() {
                let actual =
                    unsafe { atomic_u32_at(backing, offset + index * 4) }.load(Ordering::Relaxed);
                if actual != u32::from_ne_bytes(exp_bytes) {
                    return false;
                }
            }
        }
        Ordering::SeqCst => {
            for (index, &exp_bytes) in words.iter().enumerate() {
                let actual =
                    unsafe { atomic_u32_at(backing, offset + index * 4) }.load(Ordering::SeqCst);
                if actual != u32::from_ne_bytes(exp_bytes) {
                    return false;
                }
            }
        }
        other => {
            for (index, &exp_bytes) in words.iter().enumerate() {
                let actual = unsafe { atomic_u32_at(backing, offset + index * 4) }.load(other);
                if actual != u32::from_ne_bytes(exp_bytes) {
                    return false;
                }
            }
        }
    }
    true
}

/// Store a contiguous run of 4-byte-aligned native-endian `u32` words into an
/// mmap SHM region, dispatching `ordering` once outside the word loop
/// (`bd-ih8ak` Lever 5 v13).
#[cfg(unix)]
#[inline]
unsafe fn mmap_store_u32_words_ne(
    backing: &MmapBacking,
    offset: usize,
    input: &[u8],
    ordering: Ordering,
) {
    let (chunks, _) = input.as_chunks::<4>();
    match ordering {
        Ordering::Release => {
            for (index, &bytes) in chunks.iter().enumerate() {
                unsafe { atomic_u32_at(backing, offset + index * 4) }
                    .store(u32::from_ne_bytes(bytes), Ordering::Release);
            }
        }
        Ordering::Relaxed => {
            for (index, &bytes) in chunks.iter().enumerate() {
                unsafe { atomic_u32_at(backing, offset + index * 4) }
                    .store(u32::from_ne_bytes(bytes), Ordering::Relaxed);
            }
        }
        Ordering::SeqCst => {
            for (index, &bytes) in chunks.iter().enumerate() {
                unsafe { atomic_u32_at(backing, offset + index * 4) }
                    .store(u32::from_ne_bytes(bytes), Ordering::SeqCst);
            }
        }
        other => {
            for (index, &bytes) in chunks.iter().enumerate() {
                unsafe { atomic_u32_at(backing, offset + index * 4) }
                    .store(u32::from_ne_bytes(bytes), other);
            }
        }
    }
}

/// Locked SHM region access guard.
///
/// For heap-backed regions, holds the inner `MutexGuard`.
/// For mmap-backed regions, provides direct access to the mapped memory
/// while keeping a reference to the `MmapBacking` to prevent unmapping.
pub struct ShmRegionGuard<'a> {
    inner: ShmRegionGuardInner<'a>,
}

enum ShmRegionGuardInner<'a> {
    Heap {
        guard: MutexGuard<'a, Vec<u8>>,
        visible_len: usize,
    },
    #[cfg(unix)]
    Mmap {
        ptr: *mut u8,
        visible_len: usize,
        /// The in-process lock protecting this region.
        _guard: MutexGuard<'a, ()>,
        /// Prevent the `MmapBacking` from being dropped while we hold a
        /// reference to the mapped memory.
        _backing: &'a Arc<MmapBacking>,
    },
}

impl Deref for ShmRegionGuard<'_> {
    type Target = [u8];

    fn deref(&self) -> &[u8] {
        match &self.inner {
            ShmRegionGuardInner::Heap { guard, visible_len } => {
                &guard[..(*visible_len).min(guard.len())]
            }
            #[cfg(unix)]
            ShmRegionGuardInner::Mmap {
                ptr, visible_len, ..
            } => {
                // SAFETY: The MmapBacking reference guarantees the region is
                // still mapped. `visible_len` is capped to the successful
                // `mmap` length when the guard is created.
                unsafe { std::slice::from_raw_parts(*ptr, *visible_len) }
            }
        }
    }
}

impl DerefMut for ShmRegionGuard<'_> {
    fn deref_mut(&mut self) -> &mut [u8] {
        match &mut self.inner {
            ShmRegionGuardInner::Heap { guard, visible_len } => {
                let end = (*visible_len).min(guard.len());
                &mut guard[..end]
            }
            #[cfg(unix)]
            ShmRegionGuardInner::Mmap {
                ptr, visible_len, ..
            } => {
                // SAFETY: Same invariants as Deref. The mmap was created with
                // PROT_READ | PROT_WRITE.
                unsafe { std::slice::from_raw_parts_mut(*ptr, *visible_len) }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_shm_region_new_zeroed() {
        let region = ShmRegion::new(4096);
        assert_eq!(region.len(), 4096);
        assert!(region.lock().iter().all(|&b| b == 0));
    }

    #[test]
    fn test_shm_region_read_write_u32() {
        let region = ShmRegion::new(64);
        region.write_u32_le(0, 0xDEAD_BEEF).unwrap();
        region.write_u32_le(4, 42).unwrap();
        assert_eq!(region.read_u32_le(0).unwrap(), 0xDEAD_BEEF);
        assert_eq!(region.read_u32_le(4).unwrap(), 42);
    }

    #[test]
    fn test_shm_region_read_write_u64() {
        let region = ShmRegion::new(64);
        region.write_u64_le(0, 0x0102_0304_0506_0708).unwrap();
        assert_eq!(region.read_u64_le(0).unwrap(), 0x0102_0304_0506_0708);
    }

    #[test]
    fn test_shm_region_atomic_u64_round_trip() {
        let region = ShmRegion::new(64);

        region.atomic_store_u64_le(8, 41, Ordering::SeqCst).unwrap();
        assert_eq!(region.atomic_load_u64_le(8, Ordering::SeqCst).unwrap(), 41);

        let before = region
            .atomic_fetch_add_u64_le(8, 1, Ordering::SeqCst)
            .unwrap();
        assert_eq!(before, 41);
        assert_eq!(region.atomic_load_u64_le(8, Ordering::SeqCst).unwrap(), 42);

        assert_eq!(
            region
                .atomic_compare_exchange_u64_le(8, 42, 99, Ordering::SeqCst, Ordering::SeqCst)
                .unwrap(),
            Ok(42)
        );
        assert_eq!(region.atomic_load_u64_le(8, Ordering::SeqCst).unwrap(), 99);
    }

    #[test]
    fn test_shm_region_atomic_native_bytes_and_aliases() {
        let region = ShmRegion::from_vec(vec![0xA5; 16]);
        let shared = region.share();
        region
            .atomic_store_u32_ne(0, 0x1234_5678, Ordering::Release)
            .unwrap();
        shared
            .atomic_store_u16_ne(6, 0x9ABC, Ordering::Release)
            .unwrap();
        region
            .atomic_store_u32_ne(12, u32::MAX, Ordering::SeqCst)
            .unwrap();
        assert_eq!(
            shared.atomic_load_u32_ne(0, Ordering::Acquire).unwrap(),
            0x1234_5678
        );
        assert_eq!(
            region.atomic_load_u16_ne(6, Ordering::Acquire).unwrap(),
            0x9ABC
        );
        let mut expected = [0xA5; 16];
        expected[..4].copy_from_slice(&0x1234_5678_u32.to_ne_bytes());
        expected[6..8].copy_from_slice(&0x9ABC_u16.to_ne_bytes());
        expected[12..].copy_from_slice(&u32::MAX.to_ne_bytes());
        assert_eq!(&*region.lock(), &expected);

        let copied = region.clone();
        shared.atomic_store_u32_ne(0, 0, Ordering::Relaxed).unwrap();
        shared
            .atomic_store_u16_ne(14, u16::MAX, Ordering::Relaxed)
            .unwrap();
        assert_eq!(region.atomic_load_u32_ne(0, Ordering::Relaxed).unwrap(), 0);
        assert_eq!(
            copied.atomic_load_u32_ne(0, Ordering::Relaxed).unwrap(),
            0x1234_5678
        );
        assert_eq!(
            region.atomic_load_u16_ne(14, Ordering::Relaxed).unwrap(),
            u16::MAX
        );
        shared
            .atomic_store_u16_ne(14, 0, Ordering::Relaxed)
            .unwrap();
        assert_eq!(region.atomic_load_u16_ne(14, Ordering::Relaxed).unwrap(), 0);
    }

    #[test]
    fn test_shm_region_atomic_native_bad_offsets_preserve_bytes() {
        let region = ShmRegion::from_vec(vec![0xA5; 14]);
        for offset in [1, 2, 12, usize::MAX - 3] {
            assert!(matches!(
                region.atomic_load_u32_ne(offset, Ordering::SeqCst),
                Err(FrankenError::OutOfRange { .. })
            ));
            assert!(matches!(
                region.atomic_store_u32_ne(offset, 0, Ordering::SeqCst),
                Err(FrankenError::OutOfRange { .. })
            ));
        }
        for offset in [1, 13, 14, usize::MAX - 1] {
            assert!(matches!(
                region.atomic_load_u16_ne(offset, Ordering::SeqCst),
                Err(FrankenError::OutOfRange { .. })
            ));
            assert!(matches!(
                region.atomic_store_u16_ne(offset, 0, Ordering::SeqCst),
                Err(FrankenError::OutOfRange { .. })
            ));
        }
        assert_eq!(&*region.lock(), &[0xA5; 14]);
        region.atomic_store_u32_ne(8, 0, Ordering::SeqCst).unwrap();
        region.atomic_store_u16_ne(12, 0, Ordering::SeqCst).unwrap();
        let empty = ShmRegion::new(0);
        assert!(empty.atomic_load_u32_ne(0, Ordering::Relaxed).is_err());
        assert!(empty.atomic_store_u32_ne(0, 0, Ordering::Relaxed).is_err());
        assert!(empty.atomic_load_u16_ne(0, Ordering::Relaxed).is_err());
        assert!(empty.atomic_store_u16_ne(0, 0, Ordering::Relaxed).is_err());
    }

    /// bd-fuwx0: a run of word stores lands exactly where a word-at-a-time run
    /// does, and an invalid run stores nothing.
    fn assert_atomic_store_words_and_bounds(region: &ShmRegion) {
        let end = region.len();
        let shared = region.share();
        let mut run = [0_u8; 12];
        for (index, value) in [0x0102_0304_u32, u32::MAX, 0xA5A5_5A5A]
            .into_iter()
            .enumerate()
        {
            run[index * 4..index * 4 + 4].copy_from_slice(&value.to_ne_bytes());
        }
        region
            .atomic_store_words_u32_ne(end - 12, &run, Ordering::Release)
            .unwrap();
        for (index, word) in run.as_chunks::<4>().0.iter().enumerate() {
            assert_eq!(
                shared
                    .atomic_load_u32_ne(end - 12 + index * 4, Ordering::Acquire)
                    .unwrap(),
                u32::from_ne_bytes(*word),
                "word {index} of the run"
            );
        }
        let mut copied = [0_u8; 12];
        shared
            .atomic_copy_u32_ne(end - 12, &mut copied, Ordering::Acquire)
            .unwrap();
        assert_eq!(copied, run, "the run must land in ascending order");
        let before = region.lock()[end - 16..].to_vec();
        for (offset, length) in [
            (end - 9, 8),
            (end - 12, 6),
            (end - 8, 12),
            (usize::MAX - 3, 4),
        ] {
            assert!(matches!(
                region.atomic_store_words_u32_ne(offset, &[0x77; 12][..length], Ordering::Release),
                Err(FrankenError::OutOfRange { .. })
            ));
            assert_eq!(
                region.lock()[end - 16..].to_vec(),
                before,
                "an invalid run must not store any word"
            );
        }
        region
            .atomic_store_words_u32_ne(end, &[], Ordering::Release)
            .unwrap();
        assert!(
            region
                .atomic_store_words_u32_ne(usize::MAX - 3, &[], Ordering::Release)
                .is_err()
        );
        assert_eq!(region.lock()[end - 16..].to_vec(), before);
    }

    fn assert_atomic_copy_words_and_bounds(region: &ShmRegion) {
        let shared = region.share();
        let mut expected_words = [0_u8; 8];
        for (index, value) in [0x1234_5678_u32, u32::MAX].into_iter().enumerate() {
            shared
                .atomic_store_u32_ne(index * 4, value, Ordering::Release)
                .unwrap();
            expected_words[index * 4..index * 4 + 4].copy_from_slice(&value.to_ne_bytes());
        }
        let mut expected_slots = [0_u8; 8];
        for (index, value) in [0x1234_u16, 0, u16::MAX, 0xABCD].into_iter().enumerate() {
            shared
                .atomic_store_u16_ne(8 + index * 2, value, Ordering::Release)
                .unwrap();
            expected_slots[index * 2..index * 2 + 2].copy_from_slice(&value.to_ne_bytes());
        }
        let mut copied = [0_u8; 8];
        region
            .atomic_copy_u32_ne(0, &mut copied, Ordering::Acquire)
            .unwrap();
        assert_eq!(copied, expected_words);
        region
            .atomic_copy_u16_ne(8, &mut copied, Ordering::Acquire)
            .unwrap();
        assert_eq!(copied, expected_slots);

        for (offset, length) in [(1, 4), (0, 3), (region.len() - 4, 8), (usize::MAX - 3, 8)] {
            let mut output = [0xA5; 8];
            assert!(matches!(
                region.atomic_copy_u32_ne(offset, &mut output[..length], Ordering::Acquire),
                Err(FrankenError::OutOfRange { .. })
            ));
            assert_eq!(
                output, [0xA5; 8],
                "invalid copy must not partially fill output"
            );
        }
        for (offset, length) in [(1, 2), (0, 3), (region.len() - 2, 4), (usize::MAX - 1, 4)] {
            let mut output = [0xA5; 8];
            assert!(matches!(
                region.atomic_copy_u16_ne(offset, &mut output[..length], Ordering::Acquire),
                Err(FrankenError::OutOfRange { .. })
            ));
            assert_eq!(
                output, [0xA5; 8],
                "invalid copy must not partially fill output"
            );
        }
        region
            .atomic_copy_u32_ne(region.len(), &mut [], Ordering::Acquire)
            .unwrap();
        region
            .atomic_copy_u16_ne(region.len(), &mut [], Ordering::Acquire)
            .unwrap();
        assert!(
            region
                .atomic_copy_u32_ne(usize::MAX - 3, &mut [], Ordering::Acquire)
                .is_err()
        );
        assert!(
            region
                .atomic_copy_u16_ne(usize::MAX - 1, &mut [], Ordering::Acquire)
                .is_err()
        );
        region
            .atomic_copy_u32_ne(0, &mut copied, Ordering::Acquire)
            .unwrap();
        assert_eq!(
            copied, expected_words,
            "copies must not change shared words"
        );
        region
            .atomic_copy_u16_ne(8, &mut copied, Ordering::Acquire)
            .unwrap();
        assert_eq!(
            copied, expected_slots,
            "copies must not change shared slots"
        );
    }

    fn assert_atomic_clear_nonzero_words(region: &ShmRegion) {
        let words = [7_u32, 0, u32::MAX, 0x1234_5678];
        for (index, value) in words.into_iter().enumerate() {
            region
                .atomic_store_u32_ne(index * 4, value, Ordering::Release)
                .unwrap();
        }
        assert!(
            region
                .atomic_any_nonzero_u32_ne(4, 2, Ordering::Acquire)
                .unwrap()
        );
        assert!(
            !region
                .atomic_any_nonzero_u32_ne(4, 1, Ordering::Acquire)
                .unwrap()
        );
        assert!(
            !region
                .atomic_any_nonzero_u32_ne(4, 0, Ordering::Acquire)
                .unwrap()
        );
        // Clear words 1..=2 only: the zero stays zero, the nonzero goes.
        region
            .atomic_clear_nonzero_u32_ne(4, 2, Ordering::Release)
            .unwrap();
        assert!(
            !region
                .atomic_any_nonzero_u32_ne(4, 2, Ordering::Acquire)
                .unwrap()
        );
        let read = |index: usize| {
            region
                .atomic_load_u32_ne(index * 4, Ordering::Acquire)
                .unwrap()
        };
        assert_eq!([read(0), read(1), read(2), read(3)], [7, 0, 0, 0x1234_5678]);

        // Unaligned or out-of-range requests store nothing.
        for (offset, count) in [(2, 1), (region.len() - 4, 2), (0, usize::MAX)] {
            assert!(matches!(
                region.atomic_clear_nonzero_u32_ne(offset, count, Ordering::Release),
                Err(FrankenError::OutOfRange { .. })
            ));
        }
        assert_eq!(read(0), 7, "a rejected clear must not store");
        region
            .atomic_clear_nonzero_u32_ne(region.len(), 0, Ordering::Release)
            .unwrap();
    }

    /// The first-zero scan must answer what a loop of single loads answers,
    /// for every start and length of a range with zeros at known places.
    fn assert_atomic_first_zero_slot(region: &ShmRegion) {
        let slots = [9_u16, 0, u16::MAX, 3, 0, 1, 2, 4];
        for (index, value) in slots.into_iter().enumerate() {
            region
                .atomic_store_u16_ne(index * 2, value, Ordering::Release)
                .unwrap();
        }
        for start in 0..=slots.len() {
            for count in 0..=slots.len() - start {
                let by_single_loads = (0..count).find(|&index| {
                    region
                        .atomic_load_u16_ne((start + index) * 2, Ordering::Acquire)
                        .unwrap()
                        == 0
                });
                assert_eq!(
                    region
                        .atomic_first_zero_u16_ne(start * 2, count, Ordering::Acquire)
                        .unwrap(),
                    by_single_loads,
                    "start={start} count={count}"
                );
            }
        }
        // Spot checks a wrong scan direction or an off-by-one would fail.
        let first_zero = |start: usize, count: usize| {
            region
                .atomic_first_zero_u16_ne(start * 2, count, Ordering::Acquire)
                .unwrap()
        };
        assert_eq!(first_zero(0, 8), Some(1), "the first zero, not the last");
        assert_eq!(first_zero(2, 6), Some(2), "an index within the range");
        assert_eq!(first_zero(2, 2), None, "a zero past the range is not seen");
        assert_eq!(first_zero(5, 3), None);
        assert_eq!(first_zero(4, 0), None, "an empty range holds no zero");

        for (offset, count) in [(1, 1), (region.len() - 2, 2), (0, usize::MAX)] {
            assert!(matches!(
                region.atomic_first_zero_u16_ne(offset, count, Ordering::Acquire),
                Err(FrankenError::OutOfRange { .. })
            ));
        }
        assert_eq!(
            region
                .atomic_first_zero_u16_ne(region.len(), 0, Ordering::Acquire)
                .unwrap(),
            None
        );
        // Leave the words as the other helpers expect to find them.
        for index in 0..slots.len() {
            region
                .atomic_store_u16_ne(index * 2, 0, Ordering::Release)
                .unwrap();
        }
    }

    #[test]
    fn test_shm_region_atomic_copy_words_and_bounds() {
        assert_atomic_copy_words_and_bounds(&ShmRegion::new(16));
        assert_atomic_store_words_and_bounds(&ShmRegion::new(16));
        assert_atomic_clear_nonzero_words(&ShmRegion::new(16));
        assert_atomic_first_zero_slot(&ShmRegion::new(16));
        let empty = ShmRegion::new(0);
        empty
            .atomic_copy_u32_ne(0, &mut [], Ordering::Acquire)
            .unwrap();
        empty
            .atomic_copy_u16_ne(0, &mut [], Ordering::Acquire)
            .unwrap();
        assert!(
            empty
                .atomic_copy_u32_ne(0, &mut [0; 4], Ordering::Acquire)
                .is_err()
        );
        assert!(
            empty
                .atomic_copy_u16_ne(0, &mut [0; 2], Ordering::Acquire)
                .is_err()
        );
    }

    #[test]
    fn test_shm_region_atomic_native_shared_resize_bounds() {
        let mut region = ShmRegion::new(4);
        let shared = region.share();
        region.try_resize_heap(8).unwrap();
        region
            .atomic_store_u32_ne(4, u32::MAX, Ordering::SeqCst)
            .unwrap();
        assert!(shared.atomic_load_u32_ne(4, Ordering::SeqCst).is_err());
        assert!(shared.atomic_store_u32_ne(4, 0, Ordering::SeqCst).is_err());
        assert!(shared.atomic_load_u16_ne(4, Ordering::SeqCst).is_err());
        assert!(shared.atomic_store_u16_ne(4, 0, Ordering::SeqCst).is_err());
        let mut copied = [0xA5; 8];
        assert!(
            shared
                .atomic_copy_u32_ne(0, &mut copied, Ordering::Acquire)
                .is_err()
        );
        assert!(
            shared
                .atomic_copy_u16_ne(0, &mut copied, Ordering::Acquire)
                .is_err()
        );
        assert_eq!(
            copied, [0xA5; 8],
            "a shared view cannot read newly grown bytes"
        );

        region.try_resize_heap(2).unwrap();
        assert!(shared.atomic_load_u32_ne(0, Ordering::SeqCst).is_err());
        assert!(shared.atomic_store_u32_ne(0, 0, Ordering::SeqCst).is_err());
        assert!(shared.atomic_load_u16_ne(2, Ordering::SeqCst).is_err());
        assert!(shared.atomic_store_u16_ne(2, 0, Ordering::SeqCst).is_err());
        assert!(
            shared
                .atomic_copy_u32_ne(0, &mut copied[..4], Ordering::Acquire)
                .is_err()
        );
        assert!(
            shared
                .atomic_copy_u16_ne(0, &mut copied[..4], Ordering::Acquire)
                .is_err()
        );
        assert_eq!(
            copied, [0xA5; 8],
            "a shared view cannot read truncated backing bytes"
        );
        shared
            .atomic_store_u16_ne(0, u16::MAX, Ordering::Release)
            .unwrap();
        assert_eq!(
            region.atomic_load_u16_ne(0, Ordering::Acquire).unwrap(),
            u16::MAX
        );
    }

    #[test]
    fn test_shm_region_atomic_native_shared_mixed_width_serialization() {
        let region = ShmRegion::new(8);
        let word = region.share();
        let half = region.share();
        // Partial overlap is valid here because both handles hold the same
        // backing mutex. This does not model independently mapped peers.
        std::thread::scope(|scope| {
            scope.spawn(|| {
                for _ in 0..1_000 {
                    word.atomic_store_u32_ne(0, 0x1234_5678, Ordering::Relaxed)
                        .unwrap();
                }
            });
            scope.spawn(|| {
                for _ in 0..1_000 {
                    half.atomic_store_u16_ne(0, 0x9ABC, Ordering::Relaxed)
                        .unwrap();
                }
            });
        });
        let mut overlaid = 0x1234_5678_u32.to_ne_bytes();
        overlaid[..2].copy_from_slice(&0x9ABC_u16.to_ne_bytes());
        let observed = region.atomic_load_u32_ne(0, Ordering::Acquire).unwrap();
        assert!(observed == 0x1234_5678 || observed == u32::from_ne_bytes(overlaid));
        assert_eq!(&region.lock()[4..], &[0; 4]);
    }

    #[cfg(all(feature = "native", unix))]
    #[test]
    fn test_shm_region_atomic_native_mmap_aliases_and_boundaries() {
        use crate::traits::{Vfs, VfsFile};
        use crate::unix::UnixVfs;
        use fsqlite_types::cx::Cx;
        use fsqlite_types::flags::VfsOpenFlags;

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("native-atomics.db");
        let cx = Cx::new();
        let flags = VfsOpenFlags::MAIN_DB | VfsOpenFlags::CREATE | VfsOpenFlags::READWRITE;
        let (mut file, _) = UnixVfs::new().open(&cx, Some(&path), flags).unwrap();
        let region = file.shm_map(&cx, 0, SHM_SEGMENT_SIZE, true).unwrap();
        assert!(region.is_mmap_backed());
        assert_atomic_copy_words_and_bounds(&region);
        assert_atomic_store_words_and_bounds(&region);
        assert_atomic_clear_nonzero_words(&region);
        assert_atomic_first_zero_slot(&region);
        let shared = region.share();
        let cloned = region.clone();
        let end = region.len();
        region
            .atomic_store_u32_ne(end - 4, 0x1234_5678, Ordering::Release)
            .unwrap();
        assert_eq!(
            shared
                .atomic_load_u32_ne(end - 4, Ordering::Acquire)
                .unwrap(),
            0x1234_5678
        );
        cloned
            .atomic_store_u16_ne(end - 2, 0x9ABC, Ordering::Release)
            .unwrap();
        assert_eq!(
            region
                .atomic_load_u16_ne(end - 2, Ordering::Acquire)
                .unwrap(),
            0x9ABC
        );
        let mut expected = 0x1234_5678_u32.to_ne_bytes();
        expected[2..].copy_from_slice(&0x9ABC_u16.to_ne_bytes());
        assert_eq!(&region.lock()[end - 4..], &expected);
        let bytes = std::fs::read(dir.path().join("native-atomics.db-shm")).unwrap();
        assert_eq!(&bytes[end - 4..end], &expected);
        for offset in [1, end - 2, end, usize::MAX - 3] {
            assert!(region.atomic_load_u32_ne(offset, Ordering::SeqCst).is_err());
            assert!(
                region
                    .atomic_store_u32_ne(offset, 0, Ordering::SeqCst)
                    .is_err()
            );
        }
        for offset in [1, end - 1, end, usize::MAX - 1] {
            assert!(region.atomic_load_u16_ne(offset, Ordering::SeqCst).is_err());
            assert!(
                region
                    .atomic_store_u16_ne(offset, 0, Ordering::SeqCst)
                    .is_err()
            );
        }
        assert_eq!(&region.lock()[end - 4..], &expected);
        file.shm_unmap(&cx, false).unwrap();
        file.close(&cx).unwrap();
        drop(region);
        drop(shared);
        assert_eq!(
            cloned
                .atomic_load_u16_ne(end - 2, Ordering::SeqCst)
                .unwrap(),
            0x9ABC,
            "the last alias keeps the mapping alive after VFS unmap and close"
        );
    }

    #[test]
    fn test_shm_region_atomic_compare_exchange_reports_actual_value() {
        let region = ShmRegion::new(64);
        region.atomic_store_u64_le(16, 7, Ordering::SeqCst).unwrap();

        assert_eq!(
            region
                .atomic_compare_exchange_u64_le(16, 8, 9, Ordering::SeqCst, Ordering::SeqCst)
                .unwrap(),
            Err(7)
        );
        assert_eq!(region.atomic_load_u64_le(16, Ordering::SeqCst).unwrap(), 7);
    }

    #[test]
    fn test_shm_region_deref() {
        let region = ShmRegion::new(8);
        {
            let mut g = region.lock();
            g[0] = 0xFF;
        }
        assert_eq!(region.lock()[0], 0xFF);
    }

    #[test]
    fn test_shm_region_from_vec() {
        let data = vec![1, 2, 3, 4];
        let region = ShmRegion::from_vec(data);
        assert_eq!(region.len(), 4);
        assert_eq!(&*region.lock(), &[1, 2, 3, 4]);
    }

    #[test]
    fn test_wal_lock_slots_and_bytes() {
        assert_eq!(WAL_WRITE_LOCK, 0);
        assert_eq!(WAL_CKPT_LOCK, 1);
        assert_eq!(WAL_RECOVER_LOCK, 2);
        assert_eq!(wal_read_lock_slot(0), Some(3));
        assert_eq!(wal_read_lock_slot(4), Some(7));
        assert_eq!(wal_read_lock_slot(5), None);

        assert_eq!(wal_lock_byte(WAL_WRITE_LOCK), Some(120));
        assert_eq!(wal_lock_byte(7), Some(127));
        assert_eq!(wal_lock_byte(8), None);
    }

    #[test]
    fn test_shm_region_is_empty() {
        let empty = ShmRegion::new(0);
        assert!(empty.is_empty());
        assert_eq!(empty.len(), 0);

        let non_empty = ShmRegion::new(1);
        assert!(!non_empty.is_empty());
    }

    #[test]
    fn test_shm_region_from_vec_empty() {
        let region = ShmRegion::from_vec(vec![]);
        assert!(region.is_empty());
        assert_eq!(region.len(), 0);
        assert!(region.lock().is_empty());
    }

    #[test]
    fn test_shm_region_clone_copies_existing_data() {
        // `Clone` produces an independent buffer that initially mirrors the
        // source's contents (see also `test_shm_region_clone_is_independent`
        // for the post-clone divergence invariant).
        let r1 = ShmRegion::new(16);
        r1.write_u32_le(0, 0x1234_5678).unwrap();
        let r2 = r1.clone();
        assert_eq!(r2.read_u32_le(0).unwrap(), 0x1234_5678);
        // r1 must remain readable (clone copies, doesn't move) — using the
        // original here also keeps clippy from flagging the clone as
        // redundant under `-D clippy::nursery`.
        assert_eq!(r1.read_u32_le(0).unwrap(), 0x1234_5678);
    }

    #[test]
    fn test_shm_region_guard_deref_mut() {
        let region = ShmRegion::new(8);
        {
            let mut guard = region.lock();
            guard[0] = 0xAA;
            guard[7] = 0xBB;
        }
        let guard = region.lock();
        assert_eq!(guard[0], 0xAA);
        assert_eq!(guard[7], 0xBB);
        drop(guard);
    }

    #[test]
    fn test_shm_region_u32_at_nonzero_offset() {
        let region = ShmRegion::new(32);
        region.write_u32_le(12, 999).unwrap();
        region.write_u32_le(28, u32::MAX).unwrap();
        assert_eq!(region.read_u32_le(12).unwrap(), 999);
        assert_eq!(region.read_u32_le(28).unwrap(), u32::MAX);
        // Bytes in between should still be zero.
        assert_eq!(region.read_u32_le(16).unwrap(), 0);
    }

    #[test]
    fn test_shm_region_u64_at_nonzero_offset() {
        let region = ShmRegion::new(32);
        region.write_u64_le(8, u64::MAX).unwrap();
        assert_eq!(region.read_u64_le(8).unwrap(), u64::MAX);
        assert_eq!(region.read_u64_le(0).unwrap(), 0);
    }

    #[test]
    fn test_shm_region_u32_min_max() {
        let region = ShmRegion::new(8);
        region.write_u32_le(0, 0).unwrap();
        assert_eq!(region.read_u32_le(0).unwrap(), 0);
        region.write_u32_le(0, u32::MAX).unwrap();
        assert_eq!(region.read_u32_le(0).unwrap(), u32::MAX);
    }

    #[test]
    fn test_shm_region_u64_min_max() {
        let region = ShmRegion::new(16);
        region.write_u64_le(0, 0).unwrap();
        assert_eq!(region.read_u64_le(0).unwrap(), 0);
        region.write_u64_le(0, u64::MAX).unwrap();
        assert_eq!(region.read_u64_le(0).unwrap(), u64::MAX);
    }

    #[test]
    fn test_shm_flag_constants() {
        assert_eq!(SQLITE_SHM_UNLOCK, 0x01);
        assert_eq!(SQLITE_SHM_LOCK, 0x02);
        assert_eq!(SQLITE_SHM_SHARED, 0x04);
        assert_eq!(SQLITE_SHM_EXCLUSIVE, 0x08);

        // Lock + shared and unlock + exclusive are distinct flag combos.
        assert_ne!(
            SQLITE_SHM_LOCK | SQLITE_SHM_SHARED,
            SQLITE_SHM_UNLOCK | SQLITE_SHM_EXCLUSIVE
        );
    }

    #[test]
    fn test_wal_read_lock_slot_all_valid() {
        for i in 0..WAL_NREADER {
            assert_eq!(wal_read_lock_slot(i), Some(WAL_READ_LOCK_BASE + i));
        }
    }

    #[test]
    fn test_wal_lock_byte_all_valid() {
        for slot in 0..WAL_TOTAL_LOCKS {
            let byte = wal_lock_byte(slot);
            assert!(byte.is_some());
            assert_eq!(byte.unwrap(), 120 + u64::from(slot));
        }
    }

    #[test]
    fn test_wal_total_locks_consistent() {
        assert_eq!(WAL_TOTAL_LOCKS, WAL_READ_LOCK_BASE + WAL_NREADER);
        assert_eq!(WAL_NREADER_USIZE, WAL_NREADER as usize);
    }

    #[test]
    fn test_shm_region_read_u32_out_of_bounds() {
        let region = ShmRegion::new(4);
        let err = region.read_u32_le(2).unwrap_err(); // offset 2 + 4 = 6 > 4
        assert!(matches!(err, FrankenError::OutOfRange { .. }));
    }

    #[test]
    fn test_shm_region_read_u64_out_of_bounds() {
        let region = ShmRegion::new(8);
        let err = region.read_u64_le(4).unwrap_err(); // offset 4 + 8 = 12 > 8
        assert!(matches!(err, FrankenError::OutOfRange { .. }));
    }

    #[test]
    fn test_shm_region_write_out_of_bounds_returns_error() {
        let region = ShmRegion::new(4);
        let err = region.write_u32_le(2, 99).unwrap_err();
        assert!(matches!(err, FrankenError::OutOfRange { .. }));

        let region = ShmRegion::new(8);
        let err = region.write_u64_le(4, 99).unwrap_err();
        assert!(matches!(err, FrankenError::OutOfRange { .. }));
    }

    #[test]
    fn test_shm_region_offset_overflow_returns_error() {
        let region = ShmRegion::new(64);

        let err = region.read_u32_le(usize::MAX - 1).unwrap_err();
        assert!(matches!(err, FrankenError::OutOfRange { .. }));

        let err = region.write_u64_le(usize::MAX - 7, 99).unwrap_err();
        assert!(matches!(err, FrankenError::OutOfRange { .. }));
    }

    #[test]
    fn test_shm_region_atomic_bad_offsets_return_error() {
        let region = ShmRegion::new(16);

        let err = region.atomic_load_u64_le(4, Ordering::SeqCst).unwrap_err();
        assert!(matches!(err, FrankenError::OutOfRange { .. }));

        let err = region
            .atomic_store_u64_le(12, 99, Ordering::SeqCst)
            .unwrap_err();
        assert!(matches!(err, FrankenError::OutOfRange { .. }));

        let err = region
            .atomic_compare_exchange_u64_le(usize::MAX, 0, 1, Ordering::SeqCst, Ordering::SeqCst)
            .unwrap_err();
        assert!(matches!(err, FrankenError::OutOfRange { .. }));
    }

    #[test]
    fn test_shm_region_clone_unaffected_by_original_shrink() {
        // Since `Clone` deep-copies heap-backed regions, shrinking the
        // original must not invalidate reads on the clone — the clone owns
        // an independent 16-byte buffer.
        let mut region = ShmRegion::new(16);
        let clone = region.clone();
        region.try_resize_heap(4).unwrap();

        assert_eq!(clone.len(), 16);
        assert_eq!(clone.lock().len(), 16);
        // Reading the full 16 bytes of the clone must succeed.
        clone.read_u64_le(8).unwrap();
        // The shrunk original, however, must reject the out-of-range read.
        let err = region.read_u64_le(8).unwrap_err();
        assert!(matches!(err, FrankenError::OutOfRange { .. }));
    }

    #[test]
    fn test_shm_region_stale_clone_after_grow_lock_respects_cached_len() {
        let mut region = ShmRegion::new(4);
        let clone = region.clone();
        region.try_resize_heap(8).unwrap();

        assert_eq!(region.len(), 8);
        assert_eq!(region.lock().len(), 8);
        assert_eq!(clone.len(), 4);
        assert_eq!(
            clone.lock().len(),
            4,
            "stale clones must not see newly mapped bytes until remapped"
        );
    }

    #[test]
    fn test_shm_region_debug() {
        let region = ShmRegion::new(4);
        let debug_str = format!("{region:?}");
        assert!(debug_str.contains("ShmRegion"));
    }

    #[test]
    fn test_shm_region_interleaved_u32_u64() {
        let region = ShmRegion::new(16);
        region.write_u32_le(0, 42).unwrap();
        region.write_u64_le(8, 0xCAFE_BABE_DEAD_BEEF).unwrap();
        assert_eq!(region.read_u32_le(0).unwrap(), 42);
        assert_eq!(region.read_u64_le(8).unwrap(), 0xCAFE_BABE_DEAD_BEEF);
    }

    #[test]
    fn test_shm_region_read_write_u32_ne() {
        let region = ShmRegion::new(64);
        region.write_u32_ne(0, 0xDEAD_BEEF).unwrap();
        region.write_u32_ne(4, 42).unwrap();
        assert_eq!(region.read_u32_ne(0).unwrap(), 0xDEAD_BEEF);
        assert_eq!(region.read_u32_ne(4).unwrap(), 42);
    }

    #[test]
    fn test_shm_region_native_endian_consistency() {
        let region = ShmRegion::new(16);
        let value = 0x1234_5678_u32;
        region.write_u32_ne(0, value).unwrap();
        // Native endian read should round-trip.
        assert_eq!(region.read_u32_ne(0).unwrap(), value);
        // On little-endian platforms, ne == le.
        if cfg!(target_endian = "little") {
            assert_eq!(region.read_u32_le(0).unwrap(), value);
        }
    }

    #[test]
    fn test_shm_read_mark_offset_constant() {
        // aReadMark starts at absolute SHM offset 100 (after 2×48B headers + 4B nBackfill).
        assert_eq!(SHM_READ_MARK_OFFSET, 100);
        assert_eq!(SHM_SEGMENT_SIZE, 32 * 1024);
    }

    #[test]
    fn test_shm_region_try_resize_heap_preserves_data() {
        let mut region = ShmRegion::new(8);
        region.write_u32_le(0, 0xDEAD).unwrap();
        region.write_u32_le(4, 0xBEEF).unwrap();

        region.try_resize_heap(16).unwrap();
        assert_eq!(region.len(), 16);
        assert_eq!(region.read_u32_le(0).unwrap(), 0xDEAD);
        assert_eq!(region.read_u32_le(4).unwrap(), 0xBEEF);
        assert_eq!(
            region.read_u32_le(8).unwrap(),
            0,
            "grown region zero-filled"
        );

        region.try_resize_heap(4).unwrap();
        assert_eq!(region.len(), 4);
        assert_eq!(region.read_u32_le(0).unwrap(), 0xDEAD);
    }

    #[test]
    fn test_shm_region_heap_len_and_capacity() {
        let region = ShmRegion::new(32);
        let (len, cap) = region.heap_len_and_capacity().expect("heap-backed");
        assert_eq!(len, 32);
        assert!(cap >= 32);
    }

    #[test]
    fn test_shm_region_is_mmap_backed_false_for_heap() {
        let region = ShmRegion::new(16);
        assert!(!region.is_mmap_backed());
    }

    #[test]
    fn test_shm_region_atomic_fetch_add_u64_le() {
        let region = ShmRegion::new(16);
        region.write_u64_le(0, 100).unwrap();

        let prev = region
            .atomic_fetch_add_u64_le(0, 42, Ordering::SeqCst)
            .unwrap();
        assert_eq!(prev, 100);
        assert_eq!(region.read_u64_le(0).unwrap(), 142);

        let prev2 = region
            .atomic_fetch_add_u64_le(0, u64::MAX, Ordering::SeqCst)
            .unwrap();
        assert_eq!(prev2, 142);
        assert_eq!(region.read_u64_le(0).unwrap(), 141, "wrapping add");
    }

    #[test]
    fn test_shm_region_clone_is_independent() {
        let region = ShmRegion::new(16);
        region.write_u32_le(0, 0xDEAD).unwrap();
        let cloned = region.clone();
        assert_eq!(cloned.read_u32_le(0).unwrap(), 0xDEAD);
        assert_eq!(cloned.len(), 16);
        region.write_u32_le(0, 0xBEEF).unwrap();
        assert_eq!(
            cloned.read_u32_le(0).unwrap(),
            0xDEAD,
            "clone must be independent"
        );
    }

    #[test]
    fn test_shm_region_share_aliases_buffer() {
        let region = ShmRegion::new(16);
        region.write_u32_le(0, 0xDEAD).unwrap();
        let shared = region.share();
        assert_eq!(
            shared.read_u32_le(0).unwrap(),
            0xDEAD,
            "share() handle sees post-write state",
        );
        region.write_u32_le(0, 0xBEEF).unwrap();
        assert_eq!(
            shared.read_u32_le(0).unwrap(),
            0xBEEF,
            "share() handle aliases the original buffer — subsequent writes through one are visible to the other",
        );
        shared.write_u32_le(4, 0xCAFE).unwrap();
        assert_eq!(
            region.read_u32_le(4).unwrap(),
            0xCAFE,
            "writes through the shared handle are also visible to the original",
        );
    }

    #[test]
    fn test_wal_read_lock_slot_out_of_range() {
        assert!(wal_read_lock_slot(WAL_NREADER).is_none());
        assert!(wal_read_lock_slot(WAL_NREADER + 1).is_none());
        assert!(wal_read_lock_slot(u32::MAX).is_none());
    }

    #[test]
    fn test_wal_lock_byte_out_of_range() {
        assert!(wal_lock_byte(WAL_TOTAL_LOCKS).is_none());
        assert!(wal_lock_byte(WAL_TOTAL_LOCKS + 1).is_none());
        assert!(wal_lock_byte(u32::MAX).is_none());
    }

    #[test]
    fn test_shm_segment_size_is_32kib() {
        assert_eq!(SHM_SEGMENT_SIZE, 32 * 1024);
        assert_eq!(WAL_TOTAL_LOCKS, WAL_READ_LOCK_BASE + WAL_NREADER);
    }
}
