//! Page-aligned buffer allocation and pooling (§1.5 Mechanical Sympathy, bd-22n.1).
//!
//! All page I/O buffers are aligned to `page_size` boundaries, enabling
//! `O_DIRECT` where physically compatible and avoiding partial-page kernel
//! copies.  The alignment guarantee is achieved by over-allocating a `Vec<u8>`
//! and using a sub-slice starting at the first aligned offset — no `unsafe`
//! code is required in this crate.
//!
//! # Key types
//!
//! - [`PageBuf`]: owned, page-sized, page-aligned buffer (`Send + 'static`).
//!   When dropped, the backing allocation is recycled within the pool's idle
//!   byte budget or freed. Checked-out buffers are never reclaimed early.
//! - [`PageBufPool`]: bounded pool keyed by `page_size`.  Avoids repeated heap
//!   allocation on the hot path by reusing returned buffers.

use std::fmt;
use std::ops::{Deref, DerefMut};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};

use fsqlite_types::sync_primitives::Mutex;

use fsqlite_error::{FrankenError, Result};
use fsqlite_types::PageSize;

const PAGE_BUF_POOL_FREE_LIST_INITIAL_CAPACITY: usize = 64;
const GLOBAL_PAGE_BUF_RECYCLE_CAPACITY: usize = 256;
/// Bound idle backing allocations independently of the active transaction cap.
/// Includes alignment headroom and spare `Vec` capacity, not allocator metadata.
const PAGE_BUF_POOL_MAX_IDLE_BYTES: usize = 8 * 1024 * 1024;
/// Maximum scratch aligned I/O buffers kept per pool for compact clean cache
/// admissions (`Arc<[u8]>` entries, GH #525). Bounded to <= 4 buffers so read
/// pools do not retain megabytes of over-allocated alignment headroom.
const PAGE_BUF_POOL_MAX_READ_SCRATCH: usize = 4;

// ---------------------------------------------------------------------------
// PageBuf
// ---------------------------------------------------------------------------

/// Owned, page-sized, page-aligned buffer handle.
///
/// `Send + 'static` — suitable for cross-task transfer.  When dropped, the
/// underlying allocation is recycled or freed by the originating pool (if any),
/// making the type cancellation-safe per §4.10.
pub struct PageBuf {
    /// Backing storage.  `None` only transiently during `Drop`.
    backing: Option<Vec<u8>>,
    /// Byte offset into `backing` where the aligned region begins.
    offset: usize,
    /// Page size (= length of the aligned region).
    page_size: usize,
    /// Pool to return the buffer to on drop (`None` for standalone buffers).
    pool: Option<Arc<PageBufPoolInner>>,
}

// Compile-time assertion: PageBuf must be Send + 'static.
const _: () = {
    const fn assert_send_static<T: Send + 'static>() {}
    assert_send_static::<PageBuf>();
};

impl PageBuf {
    /// Create a standalone page-aligned buffer (not pool-backed).
    ///
    /// The buffer is zero-filled.  On drop the allocation is freed normally.
    #[must_use]
    pub fn new(page_size: PageSize) -> Self {
        let size = page_size.as_usize();
        let (backing, offset) = allocate_aligned(size);
        Self {
            backing: Some(backing),
            offset,
            page_size: size,
            pool: None,
        }
    }

    /// The page size (in bytes) of this buffer.
    #[inline]
    #[must_use]
    pub fn page_size(&self) -> usize {
        self.page_size
    }

    /// Get the aligned region as a byte slice.
    #[inline]
    #[must_use]
    pub fn as_slice(&self) -> &[u8] {
        let backing = self.backing.as_ref().expect("PageBuf backing consumed");
        &backing[self.offset..self.offset + self.page_size]
    }

    /// Get the aligned region as a mutable byte slice.
    #[inline]
    pub fn as_mut_slice(&mut self) -> &mut [u8] {
        let backing = self.backing.as_mut().expect("PageBuf backing consumed");
        &mut backing[self.offset..self.offset + self.page_size]
    }

    /// Returns `true` if this buffer is backed by a pool.
    #[inline]
    #[must_use]
    pub fn is_pooled(&self) -> bool {
        self.pool.is_some()
    }

    /// Whether dropping this buffer releases an outstanding slot in `pool`.
    /// The allocation may be retained for reuse or freed at the idle byte cap.
    #[inline]
    #[must_use]
    pub(crate) fn returns_to_pool(&self, pool: &PageBufPool) -> bool {
        self.pool
            .as_ref()
            .is_some_and(|origin| Arc::ptr_eq(origin, &pool.inner))
    }

    /// Raw pointer to the start of the aligned region (useful for alignment
    /// verification in tests).
    #[inline]
    #[must_use]
    pub fn as_ptr(&self) -> *const u8 {
        self.as_slice().as_ptr()
    }

    /// Convert a read `PageBuf` into a compact shared `Arc<[u8]>` plus an
    /// optional pool-slot permit (GH #525).
    ///
    /// Releases the over-allocated alignment-padded backing `Vec<u8>` back to
    /// the pool's tiny read-scratch cache (up to 4 buffers) while keeping the
    /// pool's `total_buffers` slot reserved until the returned permit drops.
    pub(crate) fn into_shared_with_permit(mut self) -> (Arc<[u8]>, Option<PageBufSlotPermit>) {
        let shared = Arc::<[u8]>::from(self.as_slice());
        let backing = self.backing.take();
        let pool = self.pool.take();
        let page_size = self.page_size;
        let offset = self.offset;
        if let Some(pool) = pool {
            if let Some(backing) = backing {
                pool.recycle_read_scratch(backing, offset, page_size);
            }
            (
                shared,
                Some(PageBufSlotPermit {
                    pool: Some(pool),
                    page_size,
                }),
            )
        } else {
            (shared, None)
        }
    }
}

/// Slot reservation in a [`PageBufPool`] backing a compact clean cache image
/// (`Arc<[u8]>`, GH #525).
///
/// Counts against `pool.total_buffers()` and `pool.capacity()` identically to a
/// checked-out [`PageBuf`] without holding an over-allocated page-aligned
/// `Vec<u8>` while resident in the read cache.
pub(crate) struct PageBufSlotPermit {
    pool: Option<Arc<PageBufPoolInner>>,
    page_size: usize,
}

impl PageBufSlotPermit {
    #[inline]
    #[must_use]
    pub(crate) fn returns_to_pool(&self, pool: &PageBufPool) -> bool {
        self.pool
            .as_ref()
            .is_some_and(|origin| Arc::ptr_eq(origin, &pool.inner))
    }

    /// Materialize a writable [`PageBuf`] carrying `bytes` while preserving
    /// this permit's existing pool slot atomically (no drop/reacquire race).
    pub(crate) fn into_page_buf_with_bytes(mut self, bytes: &[u8]) -> PageBuf {
        let page_size = self.page_size;
        let pool = self.pool.take();
        let (mut backing, offset) = pool
            .as_ref()
            .and_then(|p| p.take_read_scratch(page_size))
            .or_else(|| take_global_page_buf(page_size))
            .unwrap_or_else(|| allocate_aligned(page_size));
        let copy_len = page_size.min(bytes.len());
        backing[offset..offset + copy_len].copy_from_slice(&bytes[..copy_len]);
        if copy_len < page_size {
            backing[offset + copy_len..offset + page_size].fill(0);
        }
        PageBuf {
            backing: Some(backing),
            offset,
            page_size,
            pool,
        }
    }
}

impl Drop for PageBufSlotPermit {
    fn drop(&mut self) {
        if let Some(pool) = self.pool.take() {
            let previous = pool.total_buffers.fetch_sub(1, Ordering::AcqRel);
            debug_assert!(previous > 0, "slot permit must own an allocated slot");
        }
    }
}

impl fmt::Debug for PageBufSlotPermit {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PageBufSlotPermit")
            .field("page_size", &self.page_size)
            .field("pooled", &self.pool.is_some())
            .finish()
    }
}

impl Deref for PageBuf {
    type Target = [u8];

    #[inline]
    fn deref(&self) -> &[u8] {
        self.as_slice()
    }
}

impl DerefMut for PageBuf {
    #[inline]
    fn deref_mut(&mut self) -> &mut [u8] {
        self.as_mut_slice()
    }
}

impl Drop for PageBuf {
    fn drop(&mut self) {
        // With no pool attached, the backing Vec drops and frees normally.
        if let Some(backing) = self.backing.take()
            && let Some(ref pool) = self.pool
        {
            pool.return_buf(backing, self.offset, self.page_size);
        }
    }
}

impl Clone for PageBuf {
    /// Clone produces a standalone (non-pooled) copy of the buffer contents.
    fn clone(&self) -> Self {
        let src = self.as_slice();
        let (mut backing, offset) = allocate_aligned(self.page_size);
        backing[offset..offset + self.page_size].copy_from_slice(src);
        Self {
            backing: Some(backing),
            offset,
            page_size: self.page_size,
            pool: None,
        }
    }
}

impl fmt::Debug for PageBuf {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PageBuf")
            .field("page_size", &self.page_size)
            .field("aligned_ptr", &format_args!("{:?}", self.as_ptr()))
            .field("pooled", &self.is_pooled())
            .finish_non_exhaustive()
    }
}

// ---------------------------------------------------------------------------
// Aligned allocation helper
// ---------------------------------------------------------------------------

/// Allocate a zero-filled `Vec<u8>` whose sub-region at the returned offset
/// is aligned to `page_size`.
///
/// # Invariant
///
/// `(vec.as_ptr() as usize + offset) % page_size == 0`
fn allocate_aligned(page_size: usize) -> (Vec<u8>, usize) {
    debug_assert!(page_size.is_power_of_two(), "page_size must be power of 2");
    debug_assert!(page_size >= 512, "page_size must be >= 512");

    // Over-allocate by up to page_size − 1 bytes to guarantee alignment.
    let total = page_size
        .checked_add(page_size - 1)
        .expect("page_size overflow");
    let backing = vec![0u8; total];
    let ptr = backing.as_ptr() as usize;
    let misalignment = ptr & (page_size - 1); // fast modulo for power-of-2
    let offset = if misalignment == 0 {
        0
    } else {
        page_size - misalignment
    };

    debug_assert_eq!((ptr + offset) & (page_size - 1), 0);
    debug_assert!(offset + page_size <= backing.len());

    (backing, offset)
}

// ---------------------------------------------------------------------------
// PageBufPool
// ---------------------------------------------------------------------------

struct PageBufPoolInner {
    page_size: AtomicUsize,
    free: Mutex<IdlePageBufs>,
    /// Tiny scratch recycler (<= `PAGE_BUF_POOL_MAX_READ_SCRATCH`) used by
    /// `acquire_for_read` / `into_shared_with_permit` so clean read misses do
    /// not allocate a fresh aligned `Vec<u8>` per page or hoard 8 MiB idle.
    read_scratch: Mutex<Vec<(Vec<u8>, usize)>>,
    max_buffers: usize,
    total_buffers: AtomicUsize,
    acquire_hits: AtomicUsize,
    acquire_misses: AtomicUsize,
}

struct IdlePageBufs {
    buffers: Vec<(Vec<u8>, usize)>,
    /// Sum of backing `Vec` capacities, protected by the same lock as buffers.
    retained_bytes: usize,
}

struct GlobalPageBuf {
    page_size: usize,
    backing: Vec<u8>,
    offset: usize,
}

static GLOBAL_PAGE_BUF_RECYCLE: OnceLock<Mutex<Vec<GlobalPageBuf>>> = OnceLock::new();

fn global_page_buf_recycle() -> &'static Mutex<Vec<GlobalPageBuf>> {
    GLOBAL_PAGE_BUF_RECYCLE
        .get_or_init(|| Mutex::new(Vec::with_capacity(GLOBAL_PAGE_BUF_RECYCLE_CAPACITY)))
}

fn take_global_page_buf(page_size: usize) -> Option<(Vec<u8>, usize)> {
    let mut recycle = global_page_buf_recycle().lock();
    let idx = recycle
        .iter()
        .rposition(|candidate| candidate.page_size == page_size)?;
    let GlobalPageBuf {
        mut backing,
        offset,
        ..
    } = recycle.swap_remove(idx);
    backing[offset..offset + page_size].fill(0);
    Some((backing, offset))
}

fn recycle_global_page_buf(page_size: usize, backing: Vec<u8>, offset: usize) {
    let mut recycle = global_page_buf_recycle().lock();
    if recycle.len() < GLOBAL_PAGE_BUF_RECYCLE_CAPACITY {
        recycle.push(GlobalPageBuf {
            page_size,
            backing,
            offset,
        });
    }
}

impl PageBufPoolInner {
    fn take_read_scratch(&self, page_size: usize) -> Option<(Vec<u8>, usize)> {
        if self.page_size.load(Ordering::Acquire) != page_size {
            return None;
        }
        let mut scratch = self.read_scratch.lock();
        if self.page_size.load(Ordering::Acquire) != page_size {
            scratch.clear();
            return None;
        }
        let (backing, offset) = scratch.pop()?;
        if offset.checked_add(page_size).is_some_and(|end| end <= backing.len()) {
            Some((backing, offset))
        } else {
            None
        }
    }

    fn recycle_read_scratch(&self, backing: Vec<u8>, offset: usize, buf_page_size: usize) {
        if self.page_size.load(Ordering::Acquire) != buf_page_size {
            return;
        }
        let mut scratch = self.read_scratch.lock();
        if self.page_size.load(Ordering::Acquire) == buf_page_size
            && scratch.len() < PAGE_BUF_POOL_MAX_READ_SCRATCH
        {
            scratch.push((backing, offset));
        }
    }

    /// Retain only a bounded idle working set after a large transaction.
    fn return_buf(&self, backing: Vec<u8>, offset: usize, buf_page_size: usize) {
        let mut free = self.free.lock();
        let current_page_size = self.page_size.load(Ordering::Acquire);
        let bytes = backing.capacity();
        if buf_page_size == current_page_size
            && bytes <= PAGE_BUF_POOL_MAX_IDLE_BYTES - free.retained_bytes
        {
            free.buffers.push((backing, offset));
            free.retained_bytes += bytes;
            return;
        }
        drop(free);
        // Do not move overflow to the global recycler: that would merely
        // relocate retained memory. Release the allocation before reopening
        // its capacity slot so a new acquire cannot exceed the active cap.
        drop(backing);
        let previous = self.total_buffers.fetch_sub(1, Ordering::AcqRel);
        debug_assert!(previous > 0, "returned buffer must own an allocated slot");
    }
}

impl Drop for PageBufPoolInner {
    fn drop(&mut self) {
        let page_size = self.page_size.load(Ordering::Acquire);
        let mut free = self.free.lock();
        while let Some((backing, offset)) = free.buffers.pop() {
            free.retained_bytes -= backing.capacity();
            recycle_global_page_buf(page_size, backing, offset);
        }
    }
}

/// Bounded pool of page-aligned buffers keyed by `page_size`.
///
/// Avoids repeated heap allocation on the hot path by reusing returned
/// buffers. [`acquire`](Self::acquire) may allocate up to the configured
/// `max_buffers` active-plus-idle bound; it fails when that bound is exhausted.
/// Independently, each pool retains at most 8 MiB of idle backing allocations.
/// Excess returns are freed without reducing the active transaction capacity.
/// This releases heap ownership, not necessarily RSS held by the allocator.
///
/// Thread-safe and cheaply cloneable (backed by `Arc`).
#[derive(Clone)]
pub struct PageBufPool {
    inner: Arc<PageBufPoolInner>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PageBufPoolMetricsSnapshot {
    pub page_buffer_pool_hits: u64,
    pub page_buffer_pool_misses: u64,
}

static FSQLITE_PAGE_BUFFER_POOL_HITS_TOTAL: AtomicUsize = AtomicUsize::new(0);
static FSQLITE_PAGE_BUFFER_POOL_MISSES_TOTAL: AtomicUsize = AtomicUsize::new(0);

#[must_use]
pub fn page_buffer_pool_metrics_snapshot() -> PageBufPoolMetricsSnapshot {
    PageBufPoolMetricsSnapshot {
        page_buffer_pool_hits: u64::try_from(
            FSQLITE_PAGE_BUFFER_POOL_HITS_TOTAL.load(Ordering::Relaxed),
        )
        .unwrap_or(u64::MAX),
        page_buffer_pool_misses: u64::try_from(
            FSQLITE_PAGE_BUFFER_POOL_MISSES_TOTAL.load(Ordering::Relaxed),
        )
        .unwrap_or(u64::MAX),
    }
}

pub fn reset_page_buffer_pool_metrics() {
    FSQLITE_PAGE_BUFFER_POOL_HITS_TOTAL.store(0, Ordering::Relaxed);
    FSQLITE_PAGE_BUFFER_POOL_MISSES_TOTAL.store(0, Ordering::Relaxed);
}

impl PageBufPool {
    /// Create a new pool for the given `page_size`.
    ///
    /// `max_buffers` is the maximum number of outstanding buffers the pool will
    /// allow to exist (idle + in-use). Once the bound is reached, further
    /// acquisitions fail with [`FrankenError::OutOfMemory`].
    #[must_use]
    pub fn new(page_size: PageSize, max_buffers: usize) -> Self {
        let free_list_capacity = max_buffers.min(PAGE_BUF_POOL_FREE_LIST_INITIAL_CAPACITY);
        Self {
            inner: Arc::new(PageBufPoolInner {
                page_size: AtomicUsize::new(page_size.as_usize()),
                free: Mutex::new(IdlePageBufs {
                    buffers: Vec::with_capacity(free_list_capacity),
                    retained_bytes: 0,
                }),
                read_scratch: Mutex::new(Vec::with_capacity(PAGE_BUF_POOL_MAX_READ_SCRATCH)),
                max_buffers,
                total_buffers: AtomicUsize::new(0),
                acquire_hits: AtomicUsize::new(0),
                acquire_misses: AtomicUsize::new(0),
            }),
        }
    }

    /// Reconfigure the pool's page size after the owning cache has been cleared
    /// and no transactions are active (bd-4kzzp / VACUUM page-size changes).
    ///
    /// Drains all idle buffers of the previous page size under the free-list
    /// lock so subsequent [`acquire`](Self::acquire) calls never observe a
    /// buffer sized for the old page size.
    pub fn reconfigure_page_size(&self, new_page_size: PageSize) {
        let new_size = new_page_size.as_usize();
        let mut free = self.inner.free.lock();
        let old_size = self.inner.page_size.swap(new_size, Ordering::AcqRel);
        if old_size == new_size {
            return;
        }
        self.inner.read_scratch.lock().clear();
        while let Some((backing, offset)) = free.buffers.pop() {
            free.retained_bytes -= backing.capacity();
            let previous = self.inner.total_buffers.fetch_sub(1, Ordering::AcqRel);
            debug_assert!(previous > 0, "idle buffer must own an allocated slot");
            recycle_global_page_buf(old_size, backing, offset);
        }
    }

    /// Acquire a page-aligned buffer from the pool.
    ///
    /// Returns a recycled buffer if one is available, or allocates a new one
    /// if the pool has not yet reached its `max_buffers` bound.
    /// Freshly allocated buffers are zero-filled; recycled buffers retain
    /// their previous contents (callers should overwrite via I/O).
    pub fn acquire(&self) -> Result<PageBuf> {
        let (page_size, recycled) = {
            let mut free = self.inner.free.lock();
            let page_size = self.inner.page_size.load(Ordering::Acquire);
            let recycled = free.buffers.pop();
            if let Some((backing, _)) = &recycled {
                free.retained_bytes -= backing.capacity();
            }
            (page_size, recycled)
        };

        if let Some((backing, offset)) = recycled {
            self.inner.acquire_hits.fetch_add(1, Ordering::Relaxed);
            FSQLITE_PAGE_BUFFER_POOL_HITS_TOTAL.fetch_add(1, Ordering::Relaxed);
            return Ok(PageBuf {
                backing: Some(backing),
                offset,
                page_size,
                pool: Some(Arc::clone(&self.inner)),
            });
        }

        loop {
            let current = self.inner.total_buffers.load(Ordering::Acquire);
            if current >= self.inner.max_buffers {
                return Err(FrankenError::OutOfMemory);
            }
            if self
                .inner
                .total_buffers
                .compare_exchange(current, current + 1, Ordering::AcqRel, Ordering::Relaxed)
                .is_ok()
            {
                break;
            }
        }

        self.inner.acquire_misses.fetch_add(1, Ordering::Relaxed);
        FSQLITE_PAGE_BUFFER_POOL_MISSES_TOTAL.fetch_add(1, Ordering::Relaxed);
        let (backing, offset) =
            take_global_page_buf(page_size).unwrap_or_else(|| allocate_aligned(page_size));
        Ok(PageBuf {
            backing: Some(backing),
            offset,
            page_size,
            pool: Some(Arc::clone(&self.inner)),
        })
    }

    /// Acquire a page-aligned scratch buffer for a cache-miss VFS read that
    /// will immediately convert into a compact `Arc<[u8]>` + [`PageBufSlotPermit`]
    /// via [`PageBuf::into_shared_with_permit`] (GH #525).
    ///
    /// Honors the same `max_buffers` / `total_buffers` capacity bound and hit/miss
    /// metrics as [`Self::acquire`], while reusing the pool's tiny `read_scratch`
    /// cache before allocating a new alignment-padded `Vec<u8>`.
    pub(crate) fn acquire_for_read(&self) -> Result<PageBuf> {
        let (page_size, recycled) = {
            let mut free = self.inner.free.lock();
            let page_size = self.inner.page_size.load(Ordering::Acquire);
            let recycled = free.buffers.pop();
            if let Some((backing, _)) = &recycled {
                free.retained_bytes -= backing.capacity();
            }
            (page_size, recycled)
        };

        if let Some((backing, offset)) = recycled {
            self.inner.acquire_hits.fetch_add(1, Ordering::Relaxed);
            FSQLITE_PAGE_BUFFER_POOL_HITS_TOTAL.fetch_add(1, Ordering::Relaxed);
            return Ok(PageBuf {
                backing: Some(backing),
                offset,
                page_size,
                pool: Some(Arc::clone(&self.inner)),
            });
        }

        loop {
            let current = self.inner.total_buffers.load(Ordering::Acquire);
            if current >= self.inner.max_buffers {
                return Err(FrankenError::OutOfMemory);
            }
            if self
                .inner
                .total_buffers
                .compare_exchange(current, current + 1, Ordering::AcqRel, Ordering::Relaxed)
                .is_ok()
            {
                break;
            }
        }

        self.inner.acquire_misses.fetch_add(1, Ordering::Relaxed);
        FSQLITE_PAGE_BUFFER_POOL_MISSES_TOTAL.fetch_add(1, Ordering::Relaxed);
        let (backing, offset) = self
            .inner
            .take_read_scratch(page_size)
            .or_else(|| take_global_page_buf(page_size))
            .unwrap_or_else(|| allocate_aligned(page_size));
        Ok(PageBuf {
            backing: Some(backing),
            offset,
            page_size,
            pool: Some(Arc::clone(&self.inner)),
        })
    }

    /// The page size (in bytes) this pool serves.
    #[inline]
    #[must_use]
    pub fn page_size(&self) -> usize {
        self.inner.page_size.load(Ordering::Acquire)
    }

    /// Number of idle buffers currently available in the pool.
    #[must_use]
    pub fn available(&self) -> usize {
        self.inner.free.lock().buffers.len()
    }

    /// Bytes owned by idle backing allocations, including alignment headroom.
    ///
    /// Excludes checked-out buffers, free-list metadata, the separately
    /// bounded cross-pool recycler, and allocator-internal retained memory.
    #[must_use]
    pub fn retained_bytes(&self) -> usize {
        self.inner.free.lock().retained_bytes
    }

    /// Maximum number of outstanding buffers the pool will allow.
    #[inline]
    #[must_use]
    pub fn capacity(&self) -> usize {
        self.inner.max_buffers
    }

    /// Number of buffers currently allocated by this pool, including both
    /// idle and checked-out buffers.
    #[inline]
    #[must_use]
    pub fn total_buffers(&self) -> usize {
        self.inner.total_buffers.load(Ordering::Acquire)
    }

    #[must_use]
    pub fn metrics_snapshot(&self) -> PageBufPoolMetricsSnapshot {
        PageBufPoolMetricsSnapshot {
            page_buffer_pool_hits: u64::try_from(self.inner.acquire_hits.load(Ordering::Relaxed))
                .unwrap_or(u64::MAX),
            page_buffer_pool_misses: u64::try_from(
                self.inner.acquire_misses.load(Ordering::Relaxed),
            )
            .unwrap_or(u64::MAX),
        }
    }
}

impl fmt::Debug for PageBufPool {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PageBufPool")
            .field("page_size", &self.page_size())
            .field("capacity", &self.inner.max_buffers)
            .field("available", &self.available())
            .finish()
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    const BEAD_ID: &str = "bd-22n.1";

    // --- Alignment tests ---

    #[test]
    fn test_page_buf_4096_aligned() {
        let buf = PageBuf::new(PageSize::DEFAULT);
        let ptr = buf.as_ptr() as usize;
        assert_eq!(
            ptr % 4096,
            0,
            "bead_id={BEAD_ID} case=page_buf_4096_aligned ptr={ptr:#x}"
        );
        assert_eq!(buf.page_size(), 4096);
        assert_eq!(buf.len(), 4096);
    }

    #[test]
    fn test_page_buf_multiple_sizes() {
        for &size in &[512u32, 1024, 2048, 4096, 8192, 16384, 32768, 65536] {
            let ps = PageSize::new(size).expect("valid page size");
            let buf = PageBuf::new(ps);
            let ptr = buf.as_ptr() as usize;
            assert_eq!(
                ptr % (size as usize),
                0,
                "bead_id={BEAD_ID} case=page_buf_multiple_sizes size={size} ptr={ptr:#x}"
            );
            assert_eq!(buf.len(), size as usize);
        }
    }

    #[test]
    fn test_page_buf_alignment_stress() {
        // Keep all buffers alive simultaneously to stress-test alignment
        // across different heap layouts.
        let mut bufs = Vec::with_capacity(64);
        for i in 0..64u32 {
            let buf = PageBuf::new(PageSize::DEFAULT);
            let ptr = buf.as_ptr() as usize;
            assert_eq!(
                ptr % 4096,
                0,
                "bead_id={BEAD_ID} case=alignment_stress iteration={i} ptr={ptr:#x}"
            );
            bufs.push(buf);
        }
        drop(bufs);
    }

    // --- Zero-fill and read/write ---

    #[test]
    fn test_page_buf_is_zero_filled() {
        let buf = PageBuf::new(PageSize::DEFAULT);
        assert!(
            buf.iter().all(|&b| b == 0),
            "bead_id={BEAD_ID} case=zero_filled"
        );
    }

    #[test]
    fn test_page_buf_read_write() {
        let mut buf = PageBuf::new(PageSize::DEFAULT);
        buf[0] = 0xDE;
        buf[1] = 0xAD;
        buf[4095] = 0xFF;
        assert_eq!(buf[0], 0xDE);
        assert_eq!(buf[1], 0xAD);
        assert_eq!(buf[4095], 0xFF);
    }

    // --- Pool tests ---

    #[test]
    fn test_page_buf_owned_send_static() {
        fn assert_send_static<T: Send + 'static>() {}
        assert_send_static::<PageBuf>();
    }

    #[test]
    fn test_page_buf_page_aligned() {
        let buf = PageBuf::new(PageSize::DEFAULT);
        let ptr = buf.as_ptr() as usize;
        assert_eq!(ptr % PageSize::DEFAULT.as_usize(), 0);
    }

    #[test]
    fn test_page_buf_pool_reuse() {
        let pool = PageBufPool::new(PageSize::DEFAULT, 4);
        assert_eq!(pool.available(), 0);

        // Acquire and drop — should return to pool.
        let buf = pool.acquire().unwrap();
        let ptr1 = buf.as_ptr() as usize;
        drop(buf);
        assert_eq!(pool.available(), 1);

        // Acquire again — should reuse the same allocation.
        let buf2 = pool.acquire().unwrap();
        let ptr2 = buf2.as_ptr() as usize;
        assert_eq!(
            ptr1, ptr2,
            "bead_id={BEAD_ID} case=pool_reuse should reuse same allocation"
        );
        assert_eq!(pool.available(), 0);
        assert_eq!(
            pool.metrics_snapshot(),
            PageBufPoolMetricsSnapshot {
                page_buffer_pool_hits: 1,
                page_buffer_pool_misses: 1,
            },
            "bead_id={BEAD_ID} case=pool_reuse_metrics should count one fresh allocation and one pooled reuse"
        );
    }

    #[test]
    fn test_page_buf_drop_returns_to_pool() {
        let pool = PageBufPool::new(PageSize::DEFAULT, 4);
        assert_eq!(pool.available(), 0);
        {
            let _buf = pool.acquire().unwrap();
            assert_eq!(pool.available(), 0);
        }
        assert_eq!(pool.available(), 1, "dropped buffers must be recycled");
    }

    #[test]
    fn test_page_buf_pool_capacity_limit() {
        let pool = PageBufPool::new(PageSize::DEFAULT, 2);

        let b1 = pool.acquire().unwrap();
        let b2 = pool.acquire().unwrap();
        assert!(
            pool.acquire().is_err(),
            "pool must enforce max_buffers bound"
        );

        drop(b1);
        drop(b2);
        assert_eq!(pool.available(), 2, "pool should retain returned buffers");
    }

    #[test]
    fn test_page_buf_pool_free_list_capacity_is_lazy() {
        let pool = PageBufPool::new(PageSize::DEFAULT, 262_144);
        let capacity = pool.inner.free.lock().buffers.capacity();
        assert_eq!(
            capacity, PAGE_BUF_POOL_FREE_LIST_INITIAL_CAPACITY,
            "pool construction must not preallocate one idle-list slot per possible buffer"
        );
    }

    #[test]
    fn test_page_buf_pool_bounded() {
        let pool = PageBufPool::new(PageSize::DEFAULT, 2);

        let _b1 = pool.acquire().unwrap();
        let _b2 = pool.acquire().unwrap();
        let err = pool.acquire().unwrap_err();
        assert!(
            matches!(err, FrankenError::OutOfMemory),
            "pool must fail when capacity is exhausted: {err}"
        );
    }

    #[test]
    fn test_page_buf_pool_acquired_is_aligned() {
        for &size in &[512u32, 1024, 4096, 16384, 65536] {
            let ps = PageSize::new(size).expect("valid page size");
            let pool = PageBufPool::new(ps, 4);
            let buf = pool.acquire().unwrap();
            let ptr = buf.as_ptr() as usize;
            assert_eq!(
                ptr % (size as usize),
                0,
                "bead_id={BEAD_ID} case=pool_multiple_sizes size={size}"
            );
            assert_eq!(buf.page_size(), size as usize);
        }
    }

    #[test]
    fn test_page_buf_pool_keyed_by_page_size() {
        let pool_4k = PageBufPool::new(PageSize::DEFAULT, 4);
        let pool_8k = PageBufPool::new(PageSize::new(8192).unwrap(), 4);

        {
            let _buf_4k = pool_4k.acquire().unwrap();
            let _buf_8k = pool_8k.acquire().unwrap();
            assert_eq!(pool_4k.page_size(), 4096);
            assert_eq!(pool_8k.page_size(), 8192);
        }

        assert_eq!(pool_4k.available(), 1);
        assert_eq!(pool_8k.available(), 1);
    }

    #[test]
    fn test_page_buf_pool_cross_pool_recycle_returns_zeroed_buffer() {
        let ps = PageSize::new(32768).unwrap();
        {
            let pool = PageBufPool::new(ps, 1);
            let mut buf = pool.acquire().unwrap();
            buf.as_mut_slice()[0] = 0xAA;
            buf.as_mut_slice()[ps.as_usize() - 1] = 0x55;
        }

        let pool = PageBufPool::new(ps, 1);
        let buf = pool.acquire().unwrap();
        assert!(
            buf.as_slice().iter().all(|byte| *byte == 0),
            "cross-pool recycled buffers must preserve first-acquire zero-fill semantics"
        );
    }

    #[test]
    fn test_page_buf_pool_recycled_alignment() {
        // Acquire, drop, re-acquire — recycled buffer must still be aligned.
        let pool = PageBufPool::new(PageSize::DEFAULT, 4);
        let buf = pool.acquire().unwrap();
        drop(buf);

        let buf2 = pool.acquire().unwrap();
        let ptr = buf2.as_ptr() as usize;
        assert_eq!(ptr % 4096, 0, "bead_id={BEAD_ID} case=recycled_alignment");
    }

    // --- Standalone vs pooled ---

    #[test]
    fn test_page_buf_standalone_not_pooled() {
        let buf = PageBuf::new(PageSize::DEFAULT);
        assert!(!buf.is_pooled());
    }

    #[test]
    fn test_page_buf_pooled() {
        let pool = PageBufPool::new(PageSize::DEFAULT, 4);
        let buf = pool.acquire().unwrap();
        assert!(buf.is_pooled());
    }

    // --- Deref gives &[u8] reference, not copy ---

    #[test]
    fn test_page_buf_ref_not_copy() {
        let buf = PageBuf::new(PageSize::DEFAULT);
        // Deref gives &[u8] — a reference to the backing store, not a copy.
        let slice: &[u8] = &buf;
        assert_eq!(slice.len(), 4096);
        // The slice pointer must point into the same allocation.
        let slice_ptr = slice.as_ptr() as usize;
        let buf_ptr = buf.as_ptr() as usize;
        assert_eq!(
            slice_ptr, buf_ptr,
            "bead_id={BEAD_ID} case=ref_not_copy Deref must return reference to same memory"
        );
    }

    // --- Debug ---

    #[test]
    fn test_page_buf_debug() {
        let buf = PageBuf::new(PageSize::DEFAULT);
        let debug = format!("{buf:?}");
        assert!(debug.contains("PageBuf"));
        assert!(debug.contains("4096"));
    }

    #[test]
    fn test_page_buf_pool_debug() {
        let pool = PageBufPool::new(PageSize::DEFAULT, 8);
        let debug = format!("{pool:?}");
        assert!(debug.contains("PageBufPool"));
        assert!(debug.contains("4096"));
    }

    // --- Clone (pool) ---

    #[test]
    fn test_page_buf_pool_clone_shares_state() {
        let pool1 = PageBufPool::new(PageSize::DEFAULT, 4);
        let pool2 = pool1.clone();

        let buf = pool1.acquire().unwrap();
        drop(buf);

        // Both clones see the returned buffer.
        assert_eq!(pool1.available(), 1);
        assert_eq!(pool2.available(), 1);
    }

    // --- No-unsafe workspace assertion ---

    #[test]
    fn test_page_buf_no_unsafe_in_workspace() {
        // The workspace enforces `unsafe_code = "forbid"` in [workspace.lints.rust].
        // If unsafe were present in any workspace crate, compilation would fail
        // before this test runs.  The aligned allocation uses only safe Vec<u8>
        // over-allocation — no external alignment crate is needed.
        //
        // This test verifies the workspace Cargo.toml lint setting by parsing it.
        let manifest = include_str!("../../../Cargo.toml");
        assert!(
            manifest.contains(r#"unsafe_code = "forbid""#),
            "bead_id={BEAD_ID} case=no_unsafe_in_workspace \
             Workspace must have unsafe_code = forbid"
        );
    }

    #[test]
    fn test_page_buf_clone_is_standalone_copy() {
        let pool = PageBufPool::new(PageSize::DEFAULT, 4);
        let mut buf = pool.acquire().unwrap();
        buf[0] = 0xAB;
        buf[4095] = 0xCD;
        assert!(buf.is_pooled());

        let cloned = buf.clone();
        assert!(!cloned.is_pooled(), "clone must be standalone");
        assert_eq!(cloned[0], 0xAB);
        assert_eq!(cloned[4095], 0xCD);
        assert_eq!(cloned.page_size(), buf.page_size());
        let ptr = cloned.as_ptr() as usize;
        assert_eq!(ptr % 4096, 0, "clone must remain aligned");
    }

    #[test]
    fn test_page_buf_pool_capacity_accessor() {
        let pool = PageBufPool::new(PageSize::DEFAULT, 16);
        assert_eq!(pool.capacity(), 16);
        let pool2 = PageBufPool::new(PageSize::new(512).unwrap(), 1);
        assert_eq!(pool2.capacity(), 1);
    }

    #[test]
    fn test_page_buf_pool_metrics_snapshot_equality() {
        let a = PageBufPoolMetricsSnapshot {
            page_buffer_pool_hits: 5,
            page_buffer_pool_misses: 3,
        };
        let b = PageBufPoolMetricsSnapshot {
            page_buffer_pool_hits: 5,
            page_buffer_pool_misses: 3,
        };
        let c = PageBufPoolMetricsSnapshot {
            page_buffer_pool_hits: 5,
            page_buffer_pool_misses: 4,
        };
        assert_eq!(a, b);
        assert_ne!(a, c);
    }

    #[test]
    fn test_page_buf_as_mut_slice_write_through() {
        let mut buf = PageBuf::new(PageSize::DEFAULT);
        let slice = buf.as_mut_slice();
        slice[0] = 0xFE;
        slice[2047] = 0xED;
        assert_eq!(buf.as_slice()[0], 0xFE);
        assert_eq!(buf.as_slice()[2047], 0xED);
    }

    #[test]
    fn test_metrics_snapshot_debug_clone_copy() {
        let snap = PageBufPoolMetricsSnapshot {
            page_buffer_pool_hits: 10,
            page_buffer_pool_misses: 3,
        };
        let dbg = format!("{snap:?}");
        assert!(dbg.contains("PageBufPoolMetricsSnapshot"));
        let copied = snap;
        assert_eq!(copied, snap);
        assert_eq!(snap.page_buffer_pool_hits, 10);
    }

    #[test]
    fn test_pool_available_tracks_idle_buffers() {
        let pool = PageBufPool::new(PageSize::DEFAULT, 4);
        assert_eq!(pool.available(), 0);
        let buf = pool.acquire().unwrap();
        assert_eq!(pool.available(), 0);
        drop(buf);
        assert_eq!(pool.available(), 1);
    }

    #[test]
    fn test_pool_per_instance_metrics_snapshot() {
        let pool = PageBufPool::new(PageSize::DEFAULT, 8);
        let snap0 = pool.metrics_snapshot();
        assert_eq!(snap0.page_buffer_pool_hits, 0);
        assert_eq!(snap0.page_buffer_pool_misses, 0);
        let _b1 = pool.acquire().unwrap();
        let snap1 = pool.metrics_snapshot();
        assert_eq!(snap1.page_buffer_pool_misses, 1);
    }

    #[test]
    fn test_page_buf_pool_idle_bytes_bounded_across_page_sizes_and_bursts() {
        for size in [512, 1024, 2048, 4096, 8192, 16384, 32768, 65536] {
            let page_size = PageSize::new(size).unwrap();
            let backing_bytes = 2 * page_size.as_usize() - 1;
            let capacity = PAGE_BUF_POOL_MAX_IDLE_BYTES / backing_bytes + 3;
            let pool = PageBufPool::new(page_size, capacity);
            for _ in 0..2 {
                let pages: Vec<_> = (0..capacity).map(|_| pool.acquire().unwrap()).collect();
                assert_eq!(pool.total_buffers(), capacity);
                assert_eq!(pool.retained_bytes(), 0);
                assert!(matches!(pool.acquire(), Err(FrankenError::OutOfMemory)));
                drop(pages);

                let free = pool.inner.free.lock();
                let owned_bytes: usize = free.buffers.iter().map(|(b, _)| b.capacity()).sum();
                assert_eq!(free.retained_bytes, owned_bytes);
                assert!(owned_bytes <= PAGE_BUF_POOL_MAX_IDLE_BYTES);
                assert!(
                    free.buffers.len() < capacity,
                    "the burst must release buffers"
                );
                assert_eq!(pool.total_buffers(), free.buffers.len());
            }
            assert_eq!(
                pool.capacity(),
                capacity,
                "idle eviction must not shrink admission"
            );
        }
    }

    #[test]
    fn test_page_buf_pool_retained_bytes_track_reuse_and_alignment_headroom() {
        let pool = PageBufPool::new(PageSize::DEFAULT, 2);
        let mut page = pool.acquire().unwrap();
        page.as_mut_slice().fill(0x6D);
        let bytes = page.backing.as_ref().unwrap().capacity();
        assert!(
            bytes > page.page_size(),
            "include alignment headroom, not just page bytes"
        );
        let ptr = page.as_ptr();
        assert_eq!(pool.retained_bytes(), 0);
        drop(page);
        assert_eq!(pool.retained_bytes(), bytes);
        let reused = pool.acquire().unwrap();
        assert_eq!(pool.retained_bytes(), 0);
        assert_eq!(reused.as_ptr(), ptr);
        assert!(reused.iter().all(|byte| *byte == 0x6D));
        drop(reused);
        assert_eq!(pool.retained_bytes(), bytes);
        assert_eq!(pool.total_buffers(), 1);
    }

    #[test]
    fn test_page_buf_pool_rejects_oversized_spare_capacity_and_reopens_slot() {
        let pool = PageBufPool::new(PageSize::DEFAULT, 1);
        let mut page = pool.acquire().unwrap();
        // Private instrumentation: no slice access after reserve moves the
        // allocation. This oversized backing must be freed, never recycled
        // using its old alignment offset. Counting len() would wrongly keep it.
        page.backing
            .as_mut()
            .unwrap()
            .reserve_exact(PAGE_BUF_POOL_MAX_IDLE_BYTES);
        drop(page);
        assert_eq!(pool.available(), 0);
        assert_eq!(pool.retained_bytes(), 0);
        assert_eq!(pool.total_buffers(), 0);
        let replacement = pool.acquire().unwrap();
        assert_eq!(replacement.as_ptr() as usize % 4096, 0);
        assert!(replacement.iter().all(|byte| *byte == 0));
    }

    #[test]
    fn test_page_buf_pool_overflow_does_not_reclaim_checked_out_or_cloned_pages() {
        let capacity = PAGE_BUF_POOL_MAX_IDLE_BYTES / (2 * 4096 - 1) + 4;
        let pool = PageBufPool::new(PageSize::DEFAULT, capacity);
        let mut live = pool.acquire().unwrap();
        live.as_mut_slice().fill(0xA7);
        let ptr = live.as_ptr();
        let cloned = live.clone();
        let other_pages: Vec<_> = (1..capacity).map(|_| pool.acquire().unwrap()).collect();
        drop(other_pages);
        assert_eq!(live.as_ptr(), ptr);
        assert!(live.iter().all(|byte| *byte == 0xA7));
        assert!(cloned.iter().all(|byte| *byte == 0xA7));
        assert_eq!(pool.total_buffers(), pool.available() + 1);
        let allocated = pool.total_buffers();
        drop(cloned);
        assert_eq!(
            pool.total_buffers(),
            allocated,
            "standalone clone owns no pool slot"
        );
        drop(live);
        assert_eq!(pool.total_buffers(), pool.available());
        assert!(pool.retained_bytes() <= PAGE_BUF_POOL_MAX_IDLE_BYTES);
    }

    #[test]
    fn test_page_buf_pool_concurrent_overflow_returns_preserve_capacity_accounting() {
        let capacity = PAGE_BUF_POOL_MAX_IDLE_BYTES / (2 * 4096 - 1) + 17;
        let pool = PageBufPool::new(PageSize::DEFAULT, capacity);
        let mut groups: [Vec<PageBuf>; 4] = std::array::from_fn(|_| Vec::new());
        for index in 0..capacity {
            let mut page = pool.acquire().unwrap();
            page.as_mut_slice().fill(0x3B);
            groups[index % 4].push(page);
        }
        std::thread::scope(|scope| {
            for pages in groups {
                scope.spawn(move || {
                    for page in pages {
                        assert!(page.iter().all(|byte| *byte == 0x3B));
                        drop(page);
                    }
                });
            }
        });
        assert!(pool.retained_bytes() <= PAGE_BUF_POOL_MAX_IDLE_BYTES);
        assert!(pool.available() < capacity);
        assert_eq!(pool.total_buffers(), pool.available());
        // Every freed slot must be available to a later large transaction.
        let next: Vec<_> = (0..capacity).map(|_| pool.acquire().unwrap()).collect();
        assert!(matches!(pool.acquire(), Err(FrankenError::OutOfMemory)));
        assert_eq!(pool.retained_bytes(), 0);
        drop(next);
        assert_eq!(pool.total_buffers(), pool.available());
    }

    #[test]
    fn test_page_buf_pool_zero_capacity_retains_nothing() {
        let pool = PageBufPool::new(PageSize::MAX, 0);
        assert!(matches!(pool.acquire(), Err(FrankenError::OutOfMemory)));
        assert_eq!(pool.retained_bytes(), 0);
        assert_eq!(pool.total_buffers(), 0);
        assert_eq!(pool.available(), 0);
    }

    #[test]
    fn test_reset_global_pool_metrics() {
        // bd-dti3t: the counters are process-wide, and every pool acquire in
        // a parallel test of this binary bumps them, so one landing between
        // the reset and the snapshot failed this test. The body runs in a
        // child process of this test binary, filtered to this test alone.
        const CHILD_ENV: &str = "FSQLITE_BD_DTI3T_POOL_METRICS_CHILD";
        const TEST: &str = "page_buf::tests::test_reset_global_pool_metrics";
        if std::env::var_os(CHILD_ENV).is_some() {
            reset_global_pool_metrics_body();
            return;
        }
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([TEST, "--exact", "--test-threads=1", "--nocapture"])
            .env(CHILD_ENV, "1")
            .output()
            .expect("run the isolated pool-metrics child");
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            output.status.success() && stdout.contains("1 passed"),
            "isolated pool-metrics child failed: {}\n{stdout}\n{}",
            output.status,
            String::from_utf8_lossy(&output.stderr)
        );
    }

    fn reset_global_pool_metrics_body() {
        // Non-vacuity: in the child nothing else touches the counters, so a
        // reset that did nothing would read 0 too. Make both nonzero first.
        let pool = PageBufPool::new(PageSize::DEFAULT, 2);
        drop(pool.acquire().unwrap());
        let _again = pool.acquire().unwrap();
        let primed = page_buffer_pool_metrics_snapshot();
        assert!(primed.page_buffer_pool_hits >= 1, "{primed:?}");
        assert!(primed.page_buffer_pool_misses >= 1, "{primed:?}");

        reset_page_buffer_pool_metrics();
        let before = page_buffer_pool_metrics_snapshot();
        assert_eq!(before.page_buffer_pool_hits, 0);
        assert_eq!(before.page_buffer_pool_misses, 0);
    }

    #[test]
    fn test_reconfigure_page_size_drains_idle_and_drops_stale_buffers() {
        let pool = PageBufPool::new(PageSize::DEFAULT, 4);
        let idle = pool.acquire().unwrap();
        let in_flight = pool.acquire().unwrap();
        assert_eq!(idle.len(), 4096);
        assert_eq!(in_flight.len(), 4096);
        drop(idle);
        assert_eq!(pool.available(), 1);
        assert_eq!(pool.total_buffers(), 2);

        // Shrink 4096 -> 1024: idle 4096-byte buffer is drained out of the free list.
        pool.reconfigure_page_size(PageSize::new(1024).unwrap());
        assert_eq!(pool.page_size(), 1024);
        assert_eq!(pool.available(), 0);
        assert_eq!(pool.total_buffers(), 1);

        let small = pool.acquire().unwrap();
        assert_eq!(small.len(), 1024);
        assert_eq!(pool.total_buffers(), 2);

        // Dropping the stale 4096-byte buffer must free it rather than poison the 1024-byte free list.
        drop(in_flight);
        assert_eq!(pool.available(), 0);
        assert_eq!(pool.total_buffers(), 1);

        // Returning the 1024-byte buffer recycles it normally.
        drop(small);
        assert_eq!(pool.available(), 1);
        assert_eq!(pool.total_buffers(), 1);

        // Grow 1024 -> 65536: idle 1024-byte buffer is drained and new buffers are 65536 bytes.
        pool.reconfigure_page_size(PageSize::new(65_536).unwrap());
        assert_eq!(pool.page_size(), 65_536);
        assert_eq!(pool.available(), 0);
        assert_eq!(pool.total_buffers(), 0);
        let max_buf = pool.acquire().unwrap();
        assert_eq!(max_buf.len(), 65_536);
        assert_eq!(max_buf.as_ptr() as usize % 65_536, 0);
    }
}
