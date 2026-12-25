//! Linux `io_uring`-backed VFS.
//!
//! This backend preserves Unix lock and SHM semantics by delegating lock/SHM
//! operations to [`UnixFile`]. Data-path reads can use `io_uring` when it is
//! available at runtime, and transparently fall back to the Unix path when
//! `io_uring` initialization fails. Writes always take the Unix path
//! (bd-2sf0f; see [`IoUringFile`]).
//! The shared driver requires synchronous cancellation support (Linux 6.0+)
//! to retain submitted buffers safely across driver errors. Kernels without
//! that operation use the same Unix fallback.

use std::collections::{HashMap, HashSet, VecDeque};
use std::fmt;
use std::fs::File;
use std::io;
use std::os::fd::{AsFd, AsRawFd, BorrowedFd};
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

#[cfg(feature = "linux-asupersync-uring")]
use asupersync::Cx as NativeCx;
#[cfg(feature = "linux-asupersync-uring")]
use asupersync::channel::oneshot;
#[cfg(feature = "linux-asupersync-uring")]
use asupersync::channel::oneshot::{Receiver, SendPermit};
#[cfg(feature = "linux-asupersync-uring")]
use io_uring::{IoUring, opcode, types};
#[cfg(feature = "linux-asupersync-uring")]
use nix::poll::{PollFd, PollFlags, PollTimeout, poll};
#[cfg(feature = "linux-asupersync-uring")]
use nix::sys::eventfd::{EfdFlags, EventFd};

use fsqlite_error::{FrankenError, Result};
use fsqlite_observability::{
    io_uring_latency_snapshot, record_io_uring_read_latency, record_io_uring_read_unix_fallback,
};
use fsqlite_types::LockLevel;
use fsqlite_types::cx::Cx;
use fsqlite_types::flags::{AccessFlags, SyncFlags, VfsOpenFlags};
use tracing::{info, trace, warn};

use crate::shm::ShmRegion;
use crate::traits::{FileIdentity, Vfs, VfsFile, VfsWriteCompletion};
use crate::unix::{
    INLINE_IO_MAX_BYTES, UnixFile, UnixVfs, checkpoint_or_abort_if_cancel_published, read_full_at,
};

#[cfg(not(feature = "linux-asupersync-uring"))]
compile_error!("fsqlite-vfs on Linux requires `linux-asupersync-uring`");

const IO_URING_READ_CONFORMAL_BREACH_MSG: &str = "io_uring read conformal tail breach";
const IO_URING_READ_ERROR_FALLBACK_MSG: &str = "io_uring read error fallback";
const IO_URING_DRIVER_FAILED_MSG: &str = "shared io_uring driver failed";
/// bd-2sf0f: the runtime's disable reason when a ring read passed
/// [`IO_URING_READ_DEADLINE`] without a completion.
#[cfg(feature = "linux-asupersync-uring")]
const IO_URING_READ_DEADLINE_MSG: &str = "io_uring read deadline";
/// bd-2sf0f: how long a submitted ring read may go without a completion
/// before the driver acts on it. A read past it is answered `TimedOut` (its
/// caller rereads through the Unix path, and the runtime is disabled: this
/// ring lost or stalled a completion). Writes never use the ring: a second
/// write of a range must never be issued while the first may still land
/// (2026-11-19 rule), so a ring write the kernel never answers could not be
/// recovered (see [`IoUringFile`]). Far above any device read, far below
/// busy_timeout scales.
#[cfg(feature = "linux-asupersync-uring")]
const IO_URING_READ_DEADLINE: Duration = Duration::from_secs(5);
const IO_URING_MAX_RW_CHUNK_BYTES: usize = 64 * 1024;
#[cfg(feature = "linux-asupersync-uring")]
const IO_URING_ASUPERSYNC_INIT_FAILED_MSG: &str = "asupersync shared io_uring backend init failed";
#[cfg(feature = "linux-asupersync-uring")]
const IO_URING_QUEUE_ENTRIES: u32 = 256;
#[cfg(feature = "linux-asupersync-uring")]
const IO_URING_CANCEL_TAG: u64 = 1_u64 << 63;
#[cfg(feature = "linux-asupersync-uring")]
const IO_URING_DRIVER_WAIT: Duration = Duration::from_millis(1);
/// Read buffers kept for reuse: enough for the reads a statement keeps in
/// flight, each no larger than one read chunk.
#[cfg(feature = "linux-asupersync-uring")]
const READ_BUFFER_POOL_MAX_BUFFERS: usize = 32;
#[cfg(feature = "linux-asupersync-uring")]
const READ_BUFFER_POOL_MAX_BYTES: usize = IO_URING_MAX_RW_CHUNK_BYTES;
#[cfg(all(test, feature = "linux-asupersync-uring"))]
static FORCE_ASUPERSYNC_INIT_FAIL: AtomicBool = AtomicBool::new(false);
#[cfg(all(test, feature = "linux-asupersync-uring"))]
static FORCE_ASUPERSYNC_READ_FAIL: AtomicBool = AtomicBool::new(false);
#[cfg(all(test, feature = "linux-asupersync-uring"))]
static FORCE_ASUPERSYNC_READ_ABORT: AtomicBool = AtomicBool::new(false);
/// Active reference count forcing newly opened `IoUringFile` instances to route
/// every read through the shared ring rather than `read_hot_inline`
/// (`bd-w4pr1.13.19`, `bd-bv4re`). Checked only on a file's initial
/// `HOT_READS_UNPROBED` probe, so steady-state production reads pay zero cost.
#[cfg(feature = "linux-asupersync-uring")]
static FORCE_RING_READS_DEPTH: AtomicUsize = AtomicUsize::new(0);

/// Scoped RAII guard forcing newly opened [`IoUringFile`] instances to route
/// reads through the shared `io_uring` ring regardless of kernel page-cache
/// residency (`bd-bv4re`).
#[cfg(feature = "linux-asupersync-uring")]
#[doc(hidden)]
pub struct ForceRingReadsGuard {
    _private: (),
}

#[cfg(feature = "linux-asupersync-uring")]
impl Drop for ForceRingReadsGuard {
    fn drop(&mut self) {
        FORCE_RING_READS_DEPTH.fetch_sub(1, Ordering::Release);
    }
}

/// Force newly opened [`IoUringFile`] instances in this process to route reads
/// through the shared `io_uring` ring until the returned guard is dropped.
///
/// Intended for serialized engagement tests that must prove the real kernel
/// `io_uring` read path without depending on `POSIX_FADV_DONTNEED` page-cache
/// eviction timing or host filesystem type (`bd-bv4re`).
#[cfg(feature = "linux-asupersync-uring")]
#[doc(hidden)]
#[must_use]
pub fn force_ring_reads_for_test() -> ForceRingReadsGuard {
    FORCE_RING_READS_DEPTH.fetch_add(1, Ordering::AcqRel);
    ForceRingReadsGuard { _private: () }
}

/// How a file's hot reads are routed (bd-w4pr1.13.19). A read whose bytes
/// the kernel already holds is done on the calling thread, as the Unix VFS
/// does every page read; the shared ring takes only reads that would wait on
/// the device. Unprobed until the file's first read.
const HOT_READS_UNPROBED: u8 = 0;
/// The file lives in memory (tmpfs, ramfs): no read of it waits on a device.
const HOT_READS_MEMORY_BACKED: u8 = 1;
/// Try `preadv2(RWF_NOWAIT)`, which answers `EAGAIN` instead of waiting.
const HOT_READS_NOWAIT: u8 = 2;
/// The filesystem refused `RWF_NOWAIT`: every read takes the ring.
const HOT_READS_RING_ONLY: u8 = 3;

/// Whether `file` lives on a memory-backed filesystem (tmpfs or ramfs).
fn file_is_memory_backed(file: &File) -> bool {
    const TMPFS_MAGIC: u32 = 0x0102_1994;
    const RAMFS_MAGIC: u32 = 0x8584_58f6;
    let mut filesystem = std::mem::MaybeUninit::<libc::statfs>::uninit();
    // SAFETY: `file` is an open descriptor for the whole call, and
    // `filesystem` points to writable memory of the exact `struct statfs`
    // size the call fills.
    if unsafe { libc::fstatfs(file.as_raw_fd(), filesystem.as_mut_ptr()) } != 0 {
        return false;
    }
    // SAFETY: `fstatfs` returned 0, so it initialized the whole struct.
    let filesystem_type = unsafe { filesystem.assume_init() }.f_type;
    // Filesystem magics are 32-bit; `f_type` is a signed word whose width
    // depends on the target.
    #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
    let magic = filesystem_type as u32;
    magic == TMPFS_MAGIC || magic == RAMFS_MAGIC
}

/// One `preadv2(RWF_NOWAIT)` into `buf` at `offset`: the bytes the page cache
/// already holds, or `EAGAIN` when the read would wait on the device.
fn pread_nowait(file: &File, buf: &mut [u8], offset: u64) -> io::Result<usize> {
    let offset =
        libc::off_t::try_from(offset).map_err(|_| io::Error::from(io::ErrorKind::InvalidInput))?;
    let iov = libc::iovec {
        iov_base: buf.as_mut_ptr().cast(),
        iov_len: buf.len(),
    };
    loop {
        // SAFETY: `iov` describes `buf`, writable for `buf.len()` bytes and
        // exclusively borrowed for the whole call; the descriptor stays open
        // while `file` is borrowed.
        let read = unsafe {
            libc::preadv2(
                file.as_raw_fd(),
                &raw const iov,
                1,
                offset,
                libc::RWF_NOWAIT,
            )
        };
        if read >= 0 {
            return Ok(usize::try_from(read).expect("non-negative read length fits usize"));
        }
        let error = io::Error::last_os_error();
        if error.kind() != io::ErrorKind::Interrupted {
            return Err(error);
        }
    }
}

/// Whether a `preadv2(RWF_NOWAIT)` failure means the file's filesystem (or the
/// kernel) cannot do non-blocking reads at all, rather than that this read
/// would have waited.
fn nowait_reads_unsupported(error: &io::Error) -> bool {
    matches!(
        error.raw_os_error(),
        Some(libc::EOPNOTSUPP | libc::EINVAL | libc::ENOSYS)
    )
}

/// Read `buf` at `offset` with `read_nowait` (one `preadv2(RWF_NOWAIT)` per
/// call) up to the end of the buffer or the end of the file: `Some(bytes
/// read)`, the tail past the end of the file zero-filled as the ring path
/// leaves it, or `None` when a byte of the range is not in the page cache.
///
/// A short transfer alone cannot tell the two apart: the kernel stops at the
/// first uncached page as it stops at the end of the file. So the read goes on
/// from where it stopped, as the ring path's own loop does. A `RWF_NOWAIT`
/// read that transfers nothing is at the end of the file (an uncached page
/// answers `EAGAIN`, never 0), and `EAGAIN` leaves the whole range to the
/// ring. Any other error is returned for the caller to route (bd-36hu8: the
/// 157-byte certificate read that ends at the file's 156th byte used to take
/// two ring round trips per commit).
fn read_nowait_to_end<R>(
    mut read_nowait: R,
    buf: &mut [u8],
    offset: u64,
) -> io::Result<Option<usize>>
where
    R: FnMut(&mut [u8], u64) -> io::Result<usize>,
{
    let mut total = 0_usize;
    while total < buf.len() {
        let off = u64::try_from(total)
            .ok()
            .and_then(|done| offset.checked_add(done))
            .ok_or_else(|| io::Error::from(io::ErrorKind::InvalidInput))?;
        match read_nowait(&mut buf[total..], off) {
            Ok(0) => {
                buf[total..].fill(0);
                return Ok(Some(total));
            }
            Ok(read) => total += read,
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => return Ok(None),
            Err(error) => return Err(error),
        }
    }
    Ok(Some(total))
}
#[cfg(all(test, feature = "linux-asupersync-uring"))]
static FORCE_ASUPERSYNC_DRIVER_WAIT_FAIL: AtomicBool = AtomicBool::new(false);
/// `IoUringRuntime::hold_cqes` bit: hold the CQEs of in-flight reads.
#[cfg(all(test, feature = "linux-asupersync-uring"))]
const HOLD_READ_CQES: u8 = 1;

/// The kind of database file `file` is, from its path's suffix: `main`,
/// `wal`, `wal-cert`, `shm`, `journal`, `temp` (an unlinked file), `other`
/// (not a path, such as a pipe) or `unknown`. Diagnostics only (bd-2sf0f).
#[cfg(feature = "linux-asupersync-uring")]
fn ring_file_kind(file: &File) -> &'static str {
    let Ok(target) = std::fs::read_link(format!("/proc/self/fd/{}", file.as_raw_fd())) else {
        return "unknown";
    };
    let target = target.to_string_lossy();
    if !target.starts_with('/') {
        return "other";
    }
    if target.ends_with(" (deleted)") {
        return "temp";
    }
    if target.ends_with("-wal") {
        "wal"
    } else if target.ends_with("-wal-cert") || target.ends_with("-wal-cert-head") {
        "wal-cert"
    } else if target.ends_with("-shm") {
        "shm"
    } else if target.ends_with("-journal") {
        "journal"
    } else {
        "main"
    }
}

/// Process-wide io-wq worker limits for rings created after
/// [`set_iowq_max_workers`], bounded in the high 32 bits and unbounded in the
/// low 32 (one word, so a reader never sees half of an update); `0` keeps the
/// kernel's limit for a class.
static IOWQ_MAX_WORKERS: AtomicU64 = AtomicU64::new(0);

/// Cap the kernel io-wq worker threads behind this crate's io_uring rings.
///
/// io_uring completes file I/O inline when it can and otherwise hands it to
/// io-wq worker threads (`iou-wrk-<tid>`), which the kernel keeps per
/// submitting thread. By default a thread may get up to the smaller of the
/// ring size and four times the online CPUs for bounded work, and up to its
/// `RLIMIT_NPROC` for unbounded work, so a caller that budgets its threads
/// cannot count them. Every ring created after this call registers these
/// limits (`IORING_REGISTER_IOWQ_MAX_WORKERS`, Linux 5.15+): each thread that
/// submits to such a ring gets at most `bounded` workers for regular-file and
/// block I/O and `unbounded` for work that may never complete. Linux 6.4 and
/// later apply them per thread; Linux 5.15 to 6.3 apply them per thread and
/// NUMA node. `0` keeps the kernel's limit for that class, and `(0, 0)` stops
/// capping rings created afterwards. Rings already created keep their limits,
/// so call this before opening connections (each file-backed connection
/// creates its own ring). The kernel keeps the limits with the submitting
/// thread's workers, which it shares across rings, so a thread that has used
/// a capped ring stays capped.
///
/// A ring whose limits the kernel refuses is not used: its files take the
/// Unix path, which starts no io-wq workers.
pub fn set_iowq_max_workers(bounded: u32, unbounded: u32) {
    IOWQ_MAX_WORKERS.store(
        (u64::from(bounded) << 32) | u64::from(unbounded),
        Ordering::Release,
    );
}

/// The limits set by [`set_iowq_max_workers`], or `None` when neither class
/// is capped.
#[must_use]
pub fn iowq_max_workers() -> Option<[u32; 2]> {
    let packed = IOWQ_MAX_WORKERS.load(Ordering::Acquire);
    let limits = [(packed >> 32) as u32, packed as u32];
    (limits != [0, 0]).then_some(limits)
}

fn checkpoint_or_abort(cx: &Cx) -> Result<()> {
    cx.checkpoint().map_err(|_| FrankenError::Abort)
}

fn should_fallback_to_unix_on_uring_error(err: &FrankenError) -> bool {
    match err {
        FrankenError::Abort => false,
        FrankenError::Io(io_err) if io_err.kind() == io::ErrorKind::InvalidInput => false,
        _ => true,
    }
}

fn should_disable_runtime_on_uring_fallback(err: &FrankenError) -> bool {
    match err {
        FrankenError::Abort => false,
        FrankenError::Io(io_err)
            if matches!(
                io_err.kind(),
                io::ErrorKind::Unsupported | io::ErrorKind::InvalidInput
            ) =>
        {
            false
        }
        _ => true,
    }
}

fn duration_to_micros_saturated(duration: std::time::Duration) -> u64 {
    #[allow(clippy::cast_possible_truncation)] // clamped to u64::MAX first
    {
        duration.as_micros().min(u128::from(u64::MAX)) as u64
    }
}

#[cfg(feature = "linux-asupersync-uring")]
fn duration_to_millis_saturated(duration: Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}

fn next_chunk_end(total: usize, len: usize) -> usize {
    let remaining = len - total;
    total + remaining.min(IO_URING_MAX_RW_CHUNK_BYTES)
}

/// Disable `runtime` for the rest of the process. Called only on a sustained
/// conformal tail breach (`IoLatencyVerdict::sustained_breach`): a single
/// sample over a 99% bound is expected once per hundred operations, and a
/// window under 99 samples has no bound at all (bd-0oa1b).
fn enforce_conformal_breach_policy(
    runtime: &IoUringRuntime,
    operation: &'static str,
    observed: Duration,
    conformal_upper_bound_us: u64,
    disable_reason: &'static str,
) {
    #[cfg(test)]
    if runtime.latency_policy_suspended.load(Ordering::Acquire) {
        return;
    }
    runtime.disable(disable_reason);
    info!(
        operation,
        observed_latency_us = duration_to_micros_saturated(observed),
        conformal_upper_bound_us,
        "io_uring latency exceeded its conformal upper bound in a sustained run (bd-0oa1b); \
         backend disabled and unix path will be used"
    );
}

#[cfg(feature = "linux-asupersync-uring")]
#[derive(Debug)]
enum DriverCompletion {
    Read { data: Vec<u8>, bytes_read: usize },
    Cancelled,
    Failed(io::Error),
}

/// One ring READ (bd-2sf0f: the ring serves reads only; every write takes
/// the Unix file's pwrite path, see [`IoUringFile`]).
#[cfg(feature = "linux-asupersync-uring")]
#[derive(Debug)]
struct DriverRequest {
    id: u64,
    file: Arc<File>,
    offset: u64,
    /// The read's target, owned here until the kernel answers the request.
    data: Vec<u8>,
    /// The waiter's answer. `None` once the read deadline answered it
    /// (bd-2sf0f): the request stays in flight, its buffer owned here, until
    /// its CQE arrives.
    completion: Option<SendPermit<DriverCompletion>>,
    /// When the driver staged the request's SQE (bd-2sf0f).
    staged_at: Option<Instant>,
    /// Whether the read deadline has answered the request (bd-2sf0f).
    past_deadline: bool,
}

#[cfg(feature = "linux-asupersync-uring")]
impl DriverRequest {
    /// The read deadline answered this request's waiter; the request waits
    /// only for its CQE.
    const fn is_abandoned(&self) -> bool {
        self.completion.is_none()
    }

    fn answer(&mut self, completion: DriverCompletion) {
        if let Some(permit) = self.completion.take() {
            let _ = permit.send(completion);
        }
    }

    fn complete(mut self, result: i32) {
        let Some(permit) = self.completion.take() else {
            // The read deadline answered this request's waiter. The kernel is
            // done with the buffer now; it is dropped, not recycled (the
            // runtime that abandoned the read is disabled).
            info!(
                event = "io_uring_abandoned_read_completed",
                request_id = self.id,
                result,
                age_ms = self
                    .staged_at
                    .map_or(0, |at| duration_to_millis_saturated(at.elapsed())),
                "an io_uring read answered by the read deadline reached its CQE (bd-2sf0f)"
            );
            return;
        };
        let request_id = self.id;
        let completion = if result == -libc::ECANCELED {
            DriverCompletion::Cancelled
        } else if result < 0 {
            DriverCompletion::Failed(io::Error::from_raw_os_error(-result))
        } else {
            let transferred = usize::try_from(result).expect("nonnegative i32 must fit usize");
            if transferred <= self.data.len() {
                DriverCompletion::Read {
                    data: self.data,
                    bytes_read: transferred,
                }
            } else {
                DriverCompletion::Failed(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "io_uring completion exceeded submitted buffer length",
                ))
            }
        };
        trace!(
            event = "read_at_complete",
            request_id,
            operation = "read",
            result,
            "io_uring request completed"
        );
        let _ = permit.send(completion);
    }

    fn fail(mut self, kind: io::ErrorKind, message: &str) {
        self.answer(DriverCompletion::Failed(io::Error::new(
            kind,
            message.to_owned(),
        )));
    }

    fn cancel(mut self) {
        self.answer(DriverCompletion::Cancelled);
    }
}

#[cfg(feature = "linux-asupersync-uring")]
fn push_submission(ring: &mut IoUring, entry: &io_uring::squeue::Entry) -> io::Result<()> {
    loop {
        // SAFETY: every data-path entry references a heap allocation owned by
        // the corresponding `DriverRequest` in the driver's `inflight` map.
        // Cancellation never releases that request; only its terminal CQE does.
        if unsafe { ring.submission().push(entry) }.is_ok() {
            return Ok(());
        }
        ring.submit()?;
    }
}

#[cfg(feature = "linux-asupersync-uring")]
#[derive(Debug, Default)]
struct DriverQueue {
    pending: VecDeque<DriverRequest>,
    live: HashSet<u64>,
    cancellations: VecDeque<u64>,
    cancellation_set: HashSet<u64>,
    next_request_id: u64,
    active: bool,
    waiting: bool,
}

#[cfg(feature = "linux-asupersync-uring")]
impl DriverQueue {
    fn allocate_request_id(&mut self) -> u64 {
        loop {
            let candidate = self.next_request_id.max(1);
            self.next_request_id = if candidate == IO_URING_CANCEL_TAG - 1 {
                1
            } else {
                candidate + 1
            };
            if self.live.insert(candidate) {
                return candidate;
            }
        }
    }
}

#[cfg(feature = "linux-asupersync-uring")]
struct RequestCancellationGuard {
    runtime: Arc<IoUringRuntime>,
    request_id: u64,
    armed: bool,
}

#[cfg(feature = "linux-asupersync-uring")]
impl RequestCancellationGuard {
    fn new(runtime: Arc<IoUringRuntime>, request_id: u64) -> Self {
        Self {
            runtime,
            request_id,
            armed: true,
        }
    }

    fn disarm(&mut self) {
        self.armed = false;
    }
}

#[cfg(feature = "linux-asupersync-uring")]
impl Drop for RequestCancellationGuard {
    fn drop(&mut self) {
        if self.armed {
            self.runtime.cancel_request(self.request_id);
        }
    }
}

#[cfg(feature = "linux-asupersync-uring")]
struct IoUringBackend {
    ring: Option<Mutex<IoUring>>,
    wakeup: Option<EventFd>,
    /// io-wq worker limits registered on `ring`; `None` when uncapped or unavailable.
    iowq_max_workers: Option<[u32; 2]>,
    initial_status: String,
}

struct IoUringRuntime {
    /// Lazily initialized kernel `IoUring` + `EventFd` (bd-36jpj).
    ///
    /// Short-lived connections (and connections whose reads hit tmpfs/page cache
    /// via `read_hot_inline` and whose writes stay on the inline WAL path) never
    /// submit an SQE. Initializing the kernel ring lazily avoids `io_uring_setup`,
    /// `io_uring_register`, `eventfd2`, and `mmap`/`munmap` TLB shootdowns per
    /// connection while keeping explicit status probes and first ring submissions
    /// identical to eager init.
    #[cfg(feature = "linux-asupersync-uring")]
    backend: OnceLock<IoUringBackend>,
    /// io-wq worker limits captured at construction time so lazy ring init honors
    /// the limits active when `IoUringVfs::new()` was called.
    requested_iowq_max_workers: Option<[u32; 2]>,
    #[cfg(all(test, feature = "linux-asupersync-uring"))]
    forced_init_failure: bool,
    #[cfg(feature = "linux-asupersync-uring")]
    queue: Mutex<DriverQueue>,
    #[cfg(feature = "linux-asupersync-uring")]
    driver_starts: AtomicU64,
    #[cfg(feature = "linux-asupersync-uring")]
    submitted_requests: AtomicU64,
    #[cfg(feature = "linux-asupersync-uring")]
    submitted_cancellations: AtomicU64,
    #[cfg(test)]
    first_cancel_queued_at: OnceLock<Instant>,
    #[cfg(test)]
    first_cancel_woken_at: OnceLock<Instant>,
    #[cfg(test)]
    first_cancel_submitted_at: OnceLock<Instant>,
    #[cfg(feature = "linux-asupersync-uring")]
    largest_submission_batch: AtomicU64,
    /// Completed read buffers kept for the next read (bd-w4pr1.11). A fresh
    /// zeroed `Vec` per page read was a malloc + free + memset each time,
    /// and under musl's allocator an mmap + munmap pair.
    #[cfg(feature = "linux-asupersync-uring")]
    read_buffers: Mutex<Vec<Vec<u8>>>,
    #[cfg(test)]
    driver_wait: Duration,
    /// Test-only: [`IO_URING_READ_DEADLINE`] for this runtime.
    #[cfg(test)]
    read_deadline: Duration,
    /// Test-only: while it is not zero (`HOLD_READ_CQES`, or every bit), the
    /// driver holds back the CQEs of in-flight reads, as a ring that consumed
    /// an SQE and posted no completion looks to it (bd-2sf0f).
    #[cfg(test)]
    hold_cqes: AtomicU8,
    #[cfg(test)]
    held_cqes: Mutex<Vec<(u64, i32)>>,
    /// Test-only: the conformal latency policy still records this runtime's
    /// samples but does not disable it (bd-dti3t). The policy's sample window
    /// is process-wide, so in a test binary the other tests' samples decide
    /// whether this runtime's next read breaches it.
    #[cfg(test)]
    latency_policy_suspended: AtomicBool,
    disabled: AtomicBool,
    disable_reason: OnceLock<&'static str>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct IoUringRuntimeStatus {
    pub backend: &'static str,
    pub available: bool,
    pub disabled: bool,
    pub initial_status: String,
    pub status: String,
    pub disable_reason: Option<&'static str>,
    /// io-wq worker limits (bounded, unbounded) registered on the ring, per
    /// submitting thread (and NUMA node before Linux 6.4); `None` when
    /// uncapped (see [`set_iowq_max_workers`]).
    pub iowq_max_workers: Option<[u32; 2]>,
}

impl fmt::Debug for IoUringRuntime {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        #[cfg(feature = "linux-asupersync-uring")]
        let backend = self.backend();
        #[cfg(feature = "linux-asupersync-uring")]
        let backend_available = backend.ring.is_some();

        f.debug_struct("IoUringRuntime")
            .field("backend", &Self::backend_name())
            .field("backend_available", &backend_available)
            .field("disabled", &self.disabled.load(Ordering::Relaxed))
            .field("status", &self.status())
            .field("disable_reason", &self.disable_reason())
            .field("iowq_max_workers", &backend.iowq_max_workers)
            .finish_non_exhaustive()
    }
}

impl IoUringRuntime {
    fn new() -> Self {
        Self::with_iowq_max_workers(iowq_max_workers())
    }

    /// A runtime whose ring registers `iowq_max_workers` (bounded,
    /// unbounded). A ring the kernel refuses them for is left unavailable, so
    /// no uncapped worker can start behind a caller that asked for a cap.
    fn with_iowq_max_workers(iowq_max_workers: Option<[u32; 2]>) -> Self {
        #[cfg(feature = "linux-asupersync-uring")]
        {
            #[cfg(test)]
            let forced_failure = FORCE_ASUPERSYNC_INIT_FAIL.load(Ordering::Acquire);
            #[cfg(not(test))]
            let forced_failure = false;

            let disable_reason = OnceLock::new();
            if forced_failure {
                let _ = disable_reason.set(IO_URING_ASUPERSYNC_INIT_FAILED_MSG);
            }
            Self {
                backend: OnceLock::new(),
                requested_iowq_max_workers: iowq_max_workers,
                #[cfg(test)]
                forced_init_failure: forced_failure,
                queue: Mutex::new(DriverQueue::default()),
                driver_starts: AtomicU64::new(0),
                submitted_requests: AtomicU64::new(0),
                submitted_cancellations: AtomicU64::new(0),
                #[cfg(test)]
                first_cancel_queued_at: OnceLock::new(),
                #[cfg(test)]
                first_cancel_woken_at: OnceLock::new(),
                #[cfg(test)]
                first_cancel_submitted_at: OnceLock::new(),
                largest_submission_batch: AtomicU64::new(0),
                read_buffers: Mutex::new(Vec::new()),
                #[cfg(test)]
                driver_wait: IO_URING_DRIVER_WAIT,
                #[cfg(test)]
                read_deadline: IO_URING_READ_DEADLINE,
                #[cfg(test)]
                hold_cqes: AtomicU8::new(0),
                #[cfg(test)]
                held_cqes: Mutex::new(Vec::new()),
                #[cfg(test)]
                latency_policy_suspended: AtomicBool::new(false),
                disabled: AtomicBool::new(forced_failure),
                disable_reason,
            }
        }
    }

    #[cfg(feature = "linux-asupersync-uring")]
    fn backend(&self) -> &IoUringBackend {
        self.backend.get_or_init(|| {
            #[cfg(test)]
            let forced_failure = self.forced_init_failure;
            #[cfg(not(test))]
            let forced_failure = false;

            let ring_result = if forced_failure {
                Err(io::Error::other("forced shared io_uring init failure"))
            } else {
                IoUring::new(IO_URING_QUEUE_ENTRIES).and_then(|ring| {
                    // Fatal driver errors need a kernel quiescence barrier
                    // before their submitted buffers can be released. Probe
                    // that operation on the empty ring before admitting I/O.
                    match ring.submitter().register_sync_cancel(
                        Some(types::Timespec::from(Duration::from_secs(1))),
                        types::CancelBuilder::any(),
                    ) {
                        Ok(()) => Ok(ring),
                        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(ring),
                        Err(error) => Err(io::Error::new(
                            error.kind(),
                            format!("synchronous io_uring cancellation unavailable: {error}"),
                        )),
                    }
                })
            };
            let ring_result = ring_result.and_then(|ring| {
                if let Some(limits) = self.requested_iowq_max_workers {
                    let mut max = limits;
                    ring.submitter()
                        .register_iowq_max_workers(&mut max)
                        .map_err(|error| {
                            io::Error::new(
                                error.kind(),
                                format!("io-wq worker limits {limits:?} unavailable: {error}"),
                            )
                        })?;
                }
                Ok(ring)
            });
            let ring_result = ring_result.and_then(|ring| {
                EventFd::from_flags(EfdFlags::EFD_CLOEXEC | EfdFlags::EFD_NONBLOCK)
                    .map(|wakeup| (ring, wakeup))
                    .map_err(io::Error::from)
            });
            let (ring, wakeup, initial_status) = match ring_result {
                Ok((ring, wakeup)) => (
                    Some(Mutex::new(ring)),
                    Some(wakeup),
                    "available:asupersync-shared-uring".to_owned(),
                ),
                Err(error) => (
                    None,
                    None,
                    format!("unavailable:asupersync-shared-uring:{error}"),
                ),
            };
            // Limits are reported only where a ring registered them.
            let iowq_max_workers = self.requested_iowq_max_workers.filter(|_| ring.is_some());
            IoUringBackend {
                ring,
                wakeup,
                iowq_max_workers,
                initial_status,
            }
        })
    }

    const fn backend_name() -> &'static str {
        #[cfg(feature = "linux-asupersync-uring")]
        {
            "asupersync-shared-uring"
        }
    }

    fn disable(&self, reason: &'static str) {
        if !self.disabled.swap(true, Ordering::AcqRel) {
            let _ = self.disable_reason.set(reason);
            if reason == IO_URING_READ_CONFORMAL_BREACH_MSG {
                info!(
                    backend = Self::backend_name(),
                    reason, "io_uring backend disabled; falling back to unix path"
                );
            } else {
                warn!(
                    backend = Self::backend_name(),
                    reason, "io_uring backend disabled; falling back to unix path"
                );
            }
        }
    }

    fn disable_reason(&self) -> Option<&'static str> {
        self.disable_reason.get().copied()
    }

    fn status(&self) -> String {
        match self.disable_reason() {
            Some(reason) => format!("disabled:{}:{reason}", Self::backend_name()),
            None => self.backend().initial_status.clone(),
        }
    }

    fn snapshot(&self) -> IoUringRuntimeStatus {
        let backend = self.backend();
        let disabled = self.disabled.load(Ordering::Acquire);
        let disable_reason = self.disable_reason();
        let status = match disable_reason {
            Some(reason) => format!("disabled:{}:{reason}", Self::backend_name()),
            None => backend.initial_status.clone(),
        };
        IoUringRuntimeStatus {
            backend: Self::backend_name(),
            available: backend.ring.is_some() && !disabled,
            disabled,
            initial_status: backend.initial_status.clone(),
            status,
            disable_reason,
            iowq_max_workers: backend.iowq_max_workers,
        }
    }

    fn is_disabled_fast(&self) -> bool {
        self.disabled.load(Ordering::Acquire)
    }

    #[cfg(test)]
    fn is_disabled(&self) -> bool {
        self.is_disabled_fast()
    }

    fn is_available(&self) -> bool {
        #[cfg(feature = "linux-asupersync-uring")]
        {
            !self.disabled.load(Ordering::Acquire) && self.backend().ring.is_some()
        }
    }

    #[cfg(feature = "linux-asupersync-uring")]
    fn enqueue_read(
        self: &Arc<Self>,
        cx: &Cx,
        native_cx: &NativeCx,
        file: Arc<File>,
        len: usize,
        offset: u64,
    ) -> Result<(u64, Receiver<DriverCompletion>)> {
        let data = self.take_read_buffer(len);
        checkpoint_or_abort(cx)?;
        if !self.is_available() {
            return Err(FrankenError::Io(io::Error::new(
                io::ErrorKind::Unsupported,
                "shared io_uring runtime is unavailable",
            )));
        }
        let (sender, receiver) = oneshot::channel();
        let completion = sender.reserve(native_cx).map_err(|_| FrankenError::Abort)?;
        let (id, wake_driver) = {
            let mut queue = self
                .queue
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            // Pair admission with failure cleanup under the queue lock. An
            // earlier availability check cannot exclude a concurrent disable.
            if !self.is_available() {
                return Err(FrankenError::Io(io::Error::new(
                    io::ErrorKind::Unsupported,
                    "shared io_uring runtime was disabled before admission",
                )));
            }
            let id = queue.allocate_request_id();
            queue.pending.push_back(DriverRequest {
                id,
                file,
                offset,
                data,
                completion: Some(completion),
                staged_at: None,
                past_deadline: false,
            });
            (id, std::mem::take(&mut queue.waiting))
        };
        if wake_driver {
            self.wake_driver();
        }
        trace!(
            event = "read_at_start",
            request_id = id,
            operation = "read",
            offset,
            len,
            "io_uring request enqueued"
        );
        Ok((id, receiver))
    }

    /// A `len`-byte read target, reused from an earlier read when one is
    /// pooled. Bytes past what the kernel transfers may be stale: consumers
    /// copy only the transferred prefix.
    #[cfg(feature = "linux-asupersync-uring")]
    fn take_read_buffer(&self, len: usize) -> Vec<u8> {
        let pooled = self
            .read_buffers
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .pop();
        match pooled {
            Some(mut buffer) => {
                buffer.resize(len, 0);
                buffer
            }
            None => vec![0_u8; len],
        }
    }

    /// Return a completed read target for reuse; large or surplus buffers are
    /// dropped so the pool stays bounded.
    #[cfg(feature = "linux-asupersync-uring")]
    fn recycle_read_buffer(&self, buffer: Vec<u8>) {
        if buffer.capacity() > READ_BUFFER_POOL_MAX_BYTES {
            return;
        }
        let mut pool = self
            .read_buffers
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if pool.len() < READ_BUFFER_POOL_MAX_BUFFERS {
            pool.push(buffer);
        }
    }

    #[cfg(feature = "linux-asupersync-uring")]
    fn ensure_driver(self: &Arc<Self>, native_cx: &NativeCx) -> io::Result<()> {
        let should_start = {
            let mut queue = self
                .queue
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if !self.is_available() || queue.active || queue.pending.is_empty() {
                false
            } else {
                queue.active = true;
                true
            }
        };
        if !should_start {
            return Ok(());
        }

        self.driver_starts.fetch_add(1, Ordering::Relaxed);
        let runtime = Arc::clone(self);
        match native_cx.spawn_blocking(move |_driver_cx| runtime.drive_to_quiescence()) {
            Ok(handle) => {
                // The task is owned by the request's region, not this observer.
                // Dropping the handle does not detach or cancel the task.
                drop(handle);
                Ok(())
            }
            Err(error) => {
                let mut queue = self
                    .queue
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                queue.active = false;
                Err(io::Error::other(format!(
                    "cannot start shared io_uring driver: {error}"
                )))
            }
        }
    }

    #[cfg(feature = "linux-asupersync-uring")]
    fn cancel_request(&self, request_id: u64) {
        let (queued_request, wake_driver) = {
            let mut queue = self
                .queue
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if let Some(index) = queue
                .pending
                .iter()
                .position(|request| request.id == request_id)
            {
                let request = queue
                    .pending
                    .remove(index)
                    .expect("located pending request must remain present");
                queue.live.remove(&request_id);
                (Some(request), false)
            } else if queue.live.contains(&request_id) && queue.cancellation_set.insert(request_id)
            {
                queue.cancellations.push_back(request_id);
                #[cfg(test)]
                let _ = self.first_cancel_queued_at.set(Instant::now());
                (None, std::mem::take(&mut queue.waiting))
            } else {
                (None, false)
            }
        };
        if wake_driver {
            self.wake_driver();
        }

        trace!(
            event = "io_uring_cancel_requested",
            request_id, "io_uring request cancellation requested"
        );
        if let Some(request) = queued_request {
            request.cancel();
        }
    }

    #[cfg(feature = "linux-asupersync-uring")]
    fn wake_driver(&self) {
        let Some(wakeup) = self
            .backend
            .get()
            .and_then(|backend| backend.wakeup.as_ref())
        else {
            return;
        };
        loop {
            match wakeup.write(1) {
                Ok(_) | Err(nix::errno::Errno::EAGAIN) => return,
                Err(nix::errno::Errno::EINTR) => {}
                Err(error) => {
                    // The periodic wait remains a fallback if notification
                    // fails. It must not release any submitted allocation.
                    warn!(%error, "io_uring driver wakeup failed");
                    return;
                }
            }
        }
    }

    #[cfg(feature = "linux-asupersync-uring")]
    fn wait_for_driver_work(&self, ring: &IoUring) -> io::Result<bool> {
        let wakeup = self
            .backend()
            .wakeup
            .as_ref()
            .expect("available ring has a wakeup fd");
        {
            let mut queue = self
                .queue
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if !queue.pending.is_empty() || !queue.cancellations.is_empty() {
                return Ok(true);
            }
            // Publish before polling while holding the same lock as producers.
            // An eventfd notification persists if it arrives before poll enters.
            queue.waiting = true;
        }
        // SAFETY: ring is borrowed for this entire synchronous poll; its owner
        // holds the ring mutex and cannot close the fd before these PollFds drop.
        let ring_fd = unsafe { BorrowedFd::borrow_raw(ring.as_raw_fd()) };
        let mut fds = [
            PollFd::new(ring_fd, PollFlags::POLLIN),
            PollFd::new(wakeup.as_fd(), PollFlags::POLLIN),
        ];
        #[cfg(test)]
        let wait = self.driver_wait;
        #[cfg(not(test))]
        let wait = IO_URING_DRIVER_WAIT;
        let result = poll(
            &mut fds,
            PollTimeout::try_from(wait).expect("bounded driver timeout"),
        );
        #[cfg(test)]
        if self.first_cancel_queued_at.get().is_some() {
            let _ = self.first_cancel_woken_at.set(Instant::now());
        }
        match result {
            Ok(_) | Err(nix::errno::Errno::EINTR) => {}
            Err(error) => return Err(io::Error::from(error)),
        }
        if fds.iter().any(|fd| {
            fd.revents().is_some_and(|events| {
                events.intersects(PollFlags::POLLERR | PollFlags::POLLHUP | PollFlags::POLLNVAL)
            })
        }) {
            return Err(io::Error::other("io_uring driver poll descriptor failed"));
        }
        let ring_ready = fds[0]
            .revents()
            .is_some_and(|events| events.contains(PollFlags::POLLIN));
        let wakeup_ready = fds[1]
            .revents()
            .is_some_and(|events| events.contains(PollFlags::POLLIN));
        // A single eventfd read consumes all coalesced queue notifications when
        // the wakeup fd was signaled; skip the syscall when woken solely by ring_fd.
        if wakeup_ready {
            loop {
                match wakeup.read() {
                    Ok(_) | Err(nix::errno::Errno::EAGAIN) => break,
                    Err(nix::errno::Errno::EINTR) => {}
                    Err(error) => return Err(io::Error::from(error)),
                }
            }
        }
        Ok(ring_ready)
    }

    #[cfg(feature = "linux-asupersync-uring")]
    fn drive_to_quiescence(self: Arc<Self>) {
        let Some(ring_mutex) = &self.backend().ring else {
            self.fail_driver(
                None,
                &mut HashMap::new(),
                &io::Error::new(io::ErrorKind::Unsupported, "io_uring is unavailable"),
            );
            return;
        };
        let mut ring = ring_mutex
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut inflight = HashMap::<u64, DriverRequest>::new();
        // bd-2sf0f: when the next in-flight request can pass the deadline,
        // and whether the deadline has abandoned any read.
        #[cfg(test)]
        let deadline = self.read_deadline;
        #[cfg(not(test))]
        let deadline = IO_URING_READ_DEADLINE;
        let mut next_deadline_check: Option<Instant> = None;
        let mut abandoned_reads = false;

        loop {
            let (requests, cancellations) = {
                let mut queue = self
                    .queue
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                queue.waiting = false;
                let request_limit = usize::try_from(IO_URING_QUEUE_ENTRIES / 2)
                    .expect("io_uring queue size must fit usize");
                let requests = (0..request_limit)
                    .filter_map(|_| queue.pending.pop_front())
                    .collect::<Vec<_>>();
                let cancellations = (0..request_limit)
                    .filter_map(|_| queue.cancellations.pop_front())
                    .collect::<Vec<_>>();
                (requests, cancellations)
            };

            self.largest_submission_batch.fetch_max(
                u64::try_from(requests.len()).expect("batch length must fit u64"),
                Ordering::Relaxed,
            );

            let now = Instant::now();
            if !requests.is_empty() {
                // A later request cannot pass the deadline before an earlier one.
                next_deadline_check.get_or_insert(now + deadline);
            }
            let mut submission_error = None;
            let mut staged_requests = 0;
            let mut staged_cancellations = 0;
            for request in requests {
                let id = request.id;
                let previous = inflight.insert(id, request);
                assert!(previous.is_none(), "request must only enter the ring once");
                let request = inflight
                    .get_mut(&id)
                    .expect("newly inserted request must remain present");
                request.staged_at = Some(now);
                let len = u32::try_from(request.data.len())
                    .expect("VFS chunks are bounded below u32::MAX");
                let entry = opcode::Read::new(
                    types::Fd(request.file.as_raw_fd()),
                    request.data.as_mut_ptr(),
                    len,
                )
                .offset(request.offset)
                .build()
                .user_data(id);
                if let Err(error) = push_submission(&mut ring, &entry) {
                    submission_error = Some(error);
                    break;
                }
                staged_requests += 1;
            }

            if submission_error.is_none() {
                for request_id in cancellations {
                    if !inflight.contains_key(&request_id) {
                        continue;
                    }
                    let entry = opcode::AsyncCancel::new(request_id)
                        .build()
                        .user_data(IO_URING_CANCEL_TAG | request_id);
                    if let Err(error) = push_submission(&mut ring, &entry) {
                        submission_error = Some(error);
                        break;
                    }
                    staged_cancellations += 1;
                }
            }

            if let Some(error) = submission_error {
                self.fail_driver(Some(&mut ring), &mut inflight, &error);
                return;
            }

            loop {
                match ring.submit() {
                    Ok(submitted) => {
                        if ring.submission().is_empty() {
                            break;
                        }
                        if submitted == 0 {
                            self.fail_driver(
                                Some(&mut ring),
                                &mut inflight,
                                &io::Error::new(
                                    io::ErrorKind::WouldBlock,
                                    "io_uring submission made no progress",
                                ),
                            );
                            return;
                        }
                    }
                    Err(error) => {
                        self.fail_driver(Some(&mut ring), &mut inflight, &error);
                        return;
                    }
                }
            }
            // SQE construction alone is not kernel submission. Publish these
            // counters only after the kernel consumed the whole staged batch,
            // including entries flushed while making room in push_submission.
            self.submitted_requests
                .fetch_add(staged_requests, Ordering::Release);
            #[cfg(test)]
            if staged_cancellations != 0 {
                let _ = self.first_cancel_submitted_at.set(Instant::now());
            }
            self.submitted_cancellations
                .fetch_add(staged_cancellations, Ordering::Release);

            let completed = ring
                .completion()
                .map(|entry| (entry.user_data(), entry.result()))
                .collect::<Vec<_>>();
            self.finish_completions(&mut inflight, completed);

            if next_deadline_check.is_some_and(|due| now >= due) {
                next_deadline_check = self.enforce_request_deadlines(
                    &mut inflight,
                    now,
                    deadline,
                    &mut abandoned_reads,
                );
            }

            if inflight.is_empty()
                || (abandoned_reads && Self::only_lost_reads_remain(&inflight, now, deadline))
            {
                let should_stop = {
                    let mut queue = self
                        .queue
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    if queue.pending.is_empty() && queue.cancellations.is_empty() {
                        queue.active = false;
                        true
                    } else {
                        false
                    }
                };
                if should_stop {
                    Self::leak_lost_reads(&mut inflight);
                    return;
                }
                continue;
            }

            #[cfg(test)]
            if FORCE_ASUPERSYNC_DRIVER_WAIT_FAIL.load(Ordering::Acquire) {
                self.fail_driver(
                    Some(&mut ring),
                    &mut inflight,
                    &io::Error::other("forced shared io_uring driver wait failure"),
                );
                return;
            }

            let ring_ready = match self.wait_for_driver_work(&ring) {
                Ok(ready) => ready,
                Err(error) => {
                    self.fail_driver(Some(&mut ring), &mut inflight, &error);
                    return;
                }
            };
            if ring_ready {
                let completed = ring
                    .completion()
                    .map(|entry| (entry.user_data(), entry.result()))
                    .collect::<Vec<_>>();
                self.finish_completions(&mut inflight, completed);
            }
        }
    }

    /// bd-2sf0f: act once on each in-flight read staged at least the read
    /// deadline before `now`, and return when the next one can pass it.
    ///
    /// The read is answered `TimedOut`. Its caller rereads the range through
    /// the Unix path (`read_data_path`'s fallback), and the runtime is
    /// disabled first, so the process stops using a ring that lost or stalled
    /// a completion and the disable reason names the deadline. The request
    /// stays in flight with its buffer, which the kernel may still write,
    /// until its CQE arrives; its cancellation is queued. Abandoning a read is
    /// safe: it changes no file byte, and a second read of the range is
    /// harmless. (No write ever waits on the ring; see [`IoUringFile`].)
    #[cfg(feature = "linux-asupersync-uring")]
    fn enforce_request_deadlines(
        &self,
        inflight: &mut HashMap<u64, DriverRequest>,
        now: Instant,
        deadline: Duration,
        abandoned_reads: &mut bool,
    ) -> Option<Instant> {
        let mut next_check: Option<Instant> = None;
        let mut cancellations = Vec::new();
        for request in inflight.values_mut() {
            let Some(staged_at) = request.staged_at else {
                continue;
            };
            if request.past_deadline {
                continue;
            }
            let due = staged_at + deadline;
            if now < due {
                next_check = Some(next_check.map_or(due, |at| at.min(due)));
                continue;
            }
            request.past_deadline = true;
            let age_ms = duration_to_millis_saturated(now.duration_since(staged_at));
            let len = request.data.len();
            self.disable(IO_URING_READ_DEADLINE_MSG);
            warn!(
                event = "io_uring_read_deadline",
                request_id = request.id,
                opcode = "IORING_OP_READ",
                file_kind = ring_file_kind(&request.file),
                offset = request.offset,
                len,
                age_ms,
                "an io_uring read passed its deadline without a completion; answered TimedOut, \
                 reread through the unix path, backend disabled (bd-2sf0f)"
            );
            request.answer(DriverCompletion::Failed(io::Error::new(
                io::ErrorKind::TimedOut,
                IO_URING_READ_DEADLINE_MSG,
            )));
            *abandoned_reads = true;
            cancellations.push(request.id);
        }
        for request_id in cancellations {
            self.cancel_request(request_id);
        }
        next_check
    }

    /// bd-2sf0f: every request still in flight is a read the deadline
    /// answered whose CQE has not arrived a second deadline period later (its
    /// cancellation was queued a full period ago).
    #[cfg(feature = "linux-asupersync-uring")]
    fn only_lost_reads_remain(
        inflight: &HashMap<u64, DriverRequest>,
        now: Instant,
        deadline: Duration,
    ) -> bool {
        let grace = deadline.saturating_mul(2);
        inflight.values().all(|request| {
            request.is_abandoned()
                && request
                    .staged_at
                    .is_some_and(|at| now.duration_since(at) >= grace)
        })
    }

    /// bd-2sf0f: the driver stops with reads whose CQEs never arrived. The
    /// kernel may still write into their buffers, so the buffers are leaked,
    /// never freed or recycled, and their ids stay live. The runtime is
    /// disabled, so no driver reaps this ring again.
    #[cfg(feature = "linux-asupersync-uring")]
    fn leak_lost_reads(inflight: &mut HashMap<u64, DriverRequest>) {
        if inflight.is_empty() {
            return;
        }
        warn!(
            event = "io_uring_lost_reads_leaked",
            requests = inflight.len(),
            "io_uring reads answered by the read deadline never reached a CQE; their buffers \
             are leaked and the driver stops (bd-2sf0f)"
        );
        for (_, request) in inflight.drain() {
            let DriverRequest { data, .. } = request;
            std::mem::forget(data);
        }
    }

    /// Test-only: while `hold_cqes` is not zero, keep back the CQEs of
    /// in-flight reads, releasing them once it is zero again. Cancellation
    /// CQEs are never held.
    #[cfg(all(test, feature = "linux-asupersync-uring"))]
    fn hold_test_cqes(
        &self,
        inflight: &HashMap<u64, DriverRequest>,
        completed: Vec<(u64, i32)>,
    ) -> Vec<(u64, i32)> {
        let hold = self.hold_cqes.load(Ordering::Acquire);
        let mut held = self
            .held_cqes
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if hold == 0 && held.is_empty() {
            return completed;
        }
        let mut released = Vec::with_capacity(held.len() + completed.len());
        let mut still_held = Vec::new();
        for (user_data, result) in held.drain(..).chain(completed) {
            let bit = if inflight.contains_key(&user_data) {
                HOLD_READ_CQES
            } else {
                0
            };
            if hold & bit == 0 {
                released.push((user_data, result));
            } else {
                still_held.push((user_data, result));
            }
        }
        *held = still_held;
        released
    }

    #[cfg(feature = "linux-asupersync-uring")]
    fn finish_completions(
        &self,
        inflight: &mut HashMap<u64, DriverRequest>,
        completed: Vec<(u64, i32)>,
    ) {
        #[cfg(test)]
        let completed = self.hold_test_cqes(inflight, completed);
        for (user_data, result) in completed {
            if user_data & IO_URING_CANCEL_TAG != 0 {
                continue;
            }
            let Some(request) = inflight.remove(&user_data) else {
                continue;
            };
            {
                let mut queue = self
                    .queue
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                queue.live.remove(&user_data);
                queue.cancellation_set.remove(&user_data);
            }
            request.complete(result);
        }
    }

    #[cfg(feature = "linux-asupersync-uring")]
    fn fail_driver(
        &self,
        ring: Option<&mut IoUring>,
        inflight: &mut HashMap<u64, DriverRequest>,
        error: &io::Error,
    ) {
        self.disable(IO_URING_DRIVER_FAILED_MSG);
        let kind = error.kind();
        let message = error.to_string();
        let queued = {
            let mut queue = self
                .queue
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            queue.waiting = false;
            let queued = queue.pending.drain(..).collect::<Vec<_>>();
            for request in &queued {
                queue.live.remove(&request.id);
                queue.cancellation_set.remove(&request.id);
            }
            queued
        };
        for request in queued {
            request.fail(kind, &message);
        }
        if let Some(ring) = ring {
            // Dropping the mutex guard does not close the ring or terminate
            // kernel access to inflight Vec allocations. Keep this structured
            // blocking driver and every buffer alive until cancellation has
            // actually completed. A timeout/error is not permission to free.
            let mut failed_barriers = 0_u64;
            loop {
                match ring.submitter().register_sync_cancel(
                    Some(types::Timespec::from(Duration::from_secs(1))),
                    types::CancelBuilder::any(),
                ) {
                    Ok(()) => break,
                    Err(error) if error.kind() == io::ErrorKind::NotFound => break,
                    Err(error) => {
                        failed_barriers = failed_barriers.saturating_add(1);
                        if failed_barriers.is_power_of_two() {
                            warn!(
                                event = "io_uring_failure_cleanup_wait",
                                failed_barriers,
                                inflight_requests = inflight.len(),
                                %error,
                                "retaining submitted buffers until kernel quiescence"
                            );
                        }
                        std::thread::sleep(IO_URING_DRIVER_WAIT);
                    }
                }
            }
            let mut completed = ring
                .completion()
                .map(|entry| (entry.user_data(), entry.result()))
                .collect::<Vec<_>>();
            // Cancellation performed by failure cleanup is an I/O failure,
            // not a cancellation requested by the caller's Cx. Preserve that
            // distinction so the existing Unix fallback can handle it. The
            // terminal CQE and barrier have already ended kernel buffer access.
            completed.retain(|(user_data, result)| {
                if *result == -libc::ECANCELED
                    && let Some(request) = inflight.remove(user_data)
                {
                    request.fail(kind, &message);
                    return false;
                }
                true
            });
            // Deliver the reads the kernel finished before the driver failed.
            self.finish_completions(inflight, completed);
        }
        // Remaining entries never reached the kernel. The ring is disabled,
        // admits no new driver, and will never submit its residual SQ entries.
        for (_, request) in inflight.drain() {
            request.fail(kind, &message);
        }
        let mut queue = self
            .queue
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        queue.active = false;
        queue.waiting = false;
        queue.live.clear();
        queue.cancellations.clear();
        queue.cancellation_set.clear();
    }
}

/// Linux VFS that prefers `io_uring` for the data path.
#[derive(Clone, Debug)]
pub struct IoUringVfs {
    unix: UnixVfs,
    runtime: Arc<IoUringRuntime>,
}

impl IoUringVfs {
    /// Create a new `io_uring` VFS.
    #[must_use]
    pub fn new() -> Self {
        Self {
            unix: UnixVfs::new(),
            runtime: Arc::new(IoUringRuntime::new()),
        }
    }

    /// Returns whether `io_uring` was successfully initialized.
    #[must_use]
    pub fn is_available(&self) -> bool {
        self.runtime.is_available()
    }

    /// Human-readable runtime status.
    #[must_use]
    pub fn status(&self) -> String {
        self.runtime.status()
    }

    /// Runtime status snapshot including disable reason.
    #[must_use]
    pub fn status_snapshot(&self) -> IoUringRuntimeStatus {
        self.runtime.snapshot()
    }

    fn wrap_unix_file(
        &self,
        file: UnixFile,
        out_flags: VfsOpenFlags,
    ) -> (IoUringFile, VfsOpenFlags) {
        (
            IoUringFile {
                inner: file,
                runtime: Arc::clone(&self.runtime),
                hot_reads: AtomicU8::new(HOT_READS_UNPROBED),
            },
            out_flags,
        )
    }
}

impl Default for IoUringVfs {
    fn default() -> Self {
        Self::new()
    }
}

/// File handle for [`IoUringVfs`].
///
/// bd-2sf0f: only reads use the shared ring. Every write takes the Unix
/// file's pwrite path, on the caller's thread, followed by the caller's own
/// sync, as the Unix VFS orders them. A ring write the kernel never answers
/// could be neither waited out nor retried: a retry, or any later writer of
/// its range in any process, would race its late landing, and a stale page
/// landing after a newer one is corruption. A read the kernel never answers
/// is safe to abandon (see [`IO_URING_READ_DEADLINE`]).
#[derive(Debug)]
pub struct IoUringFile {
    inner: UnixFile,
    runtime: Arc<IoUringRuntime>,
    /// One of the `HOT_READS_*` routes.
    hot_reads: AtomicU8,
}

impl Vfs for IoUringVfs {
    type File = IoUringFile;

    fn name(&self) -> &'static str {
        "io_uring"
    }

    fn open(
        &self,
        cx: &Cx,
        path: Option<&Path>,
        flags: VfsOpenFlags,
    ) -> Result<(Self::File, VfsOpenFlags)> {
        let (file, out_flags) = self.unix.open(cx, path, flags)?;
        Ok(self.wrap_unix_file(file, out_flags))
    }

    fn open_with_expected_identity(
        &self,
        cx: &Cx,
        path: &Path,
        flags: VfsOpenFlags,
        expected_identity: FileIdentity,
    ) -> Result<(Self::File, VfsOpenFlags)> {
        let (file, out_flags) =
            self.unix
                .open_with_expected_identity(cx, path, flags, expected_identity)?;
        Ok(self.wrap_unix_file(file, out_flags))
    }

    fn open_reserved_with_expected_identity(
        &self,
        cx: &Cx,
        path: &Path,
        flags: VfsOpenFlags,
        expected_identity: FileIdentity,
    ) -> Result<(Self::File, VfsOpenFlags)> {
        let (file, out_flags) =
            self.unix
                .open_reserved_with_expected_identity(cx, path, flags, expected_identity)?;
        Ok(self.wrap_unix_file(file, out_flags))
    }

    fn delete(&self, cx: &Cx, path: &Path, sync_dir: bool) -> Result<()> {
        self.unix.delete(cx, path, sync_dir)
    }

    fn sync_parent_directory(&self, cx: &Cx, path: &Path) -> Result<()> {
        self.unix.sync_parent_directory(cx, path)
    }

    fn access(&self, cx: &Cx, path: &Path, flags: AccessFlags) -> Result<bool> {
        self.unix.access(cx, path, flags)
    }

    fn path_entry_exists(&self, cx: &Cx, path: &Path) -> Result<bool> {
        self.unix.path_entry_exists(cx, path)
    }

    fn path_file_identity(&self, cx: &Cx, path: &Path) -> Result<Option<FileIdentity>> {
        self.unix.path_file_identity(cx, path)
    }

    fn path_file_identity_and_size(
        &self,
        cx: &Cx,
        path: &Path,
    ) -> Result<Option<(FileIdentity, Option<u64>)>> {
        self.unix.path_file_identity_and_size(cx, path)
    }

    fn probe_foreign_wal_participation(
        &self,
        cx: &Cx,
        path: &Path,
    ) -> Result<crate::traits::ForeignWalParticipation> {
        self.unix.probe_foreign_wal_participation(cx, path)
    }

    fn probe_foreign_shm_attachment(
        &self,
        cx: &Cx,
        path: &Path,
    ) -> Result<crate::traits::ForeignWalParticipation> {
        self.unix.probe_foreign_shm_attachment(cx, path)
    }

    fn full_pathname(&self, cx: &Cx, path: &Path) -> Result<PathBuf> {
        self.unix.full_pathname(cx, path)
    }

    fn randomness(&self, cx: &Cx, buf: &mut [u8]) {
        self.unix.randomness(cx, buf);
    }

    fn current_time(&self, cx: &Cx) -> f64 {
        self.unix.current_time(cx)
    }

    fn is_memory(&self) -> bool {
        self.unix.is_memory()
    }

    fn uses_host_filesystem(&self) -> bool {
        self.unix.uses_host_filesystem()
    }

    fn supports_native_wal_shm(&self) -> bool {
        self.unix.supports_native_wal_shm()
    }
}

impl VfsFile for IoUringFile {
    fn wal_reader_mark_exclusive_acquire(&mut self, cx: &Cx, reader_slot: u32) -> Result<()> {
        self.inner
            .wal_reader_mark_exclusive_acquire(cx, reader_slot)
    }

    fn try_wal_reader_mark_downgrade_to_shared(
        &mut self,
        cx: &Cx,
        reader_slot: u32,
    ) -> Result<bool> {
        self.inner
            .try_wal_reader_mark_downgrade_to_shared(cx, reader_slot)
    }

    fn close(&mut self, cx: &Cx) -> Result<()> {
        self.inner.close(cx)
    }

    fn file_identity(&self) -> Result<Option<FileIdentity>> {
        self.inner.file_identity()
    }

    fn refresh_file_identity(&self) -> Result<Option<FileIdentity>> {
        self.inner.refresh_file_identity()
    }

    fn read<'a>(
        &'a self,
        cx: &'a Cx,
        buf: &'a mut [u8],
        offset: u64,
    ) -> impl std::future::Future<Output = Result<usize>> + Send + 'a {
        self.read_data_path(cx, buf, offset)
    }

    async fn read_once_regular(&self, cx: &Cx, buf: &mut [u8], offset: u64) -> Result<usize> {
        if buf.is_empty() {
            checkpoint_or_abort(cx)?;
            return Ok(0);
        }
        if buf.len() <= INLINE_IO_MAX_BYTES && FORCE_RING_READS_DEPTH.load(Ordering::Acquire) == 0 {
            return self.inner.read_once_at_sync(cx, buf, offset);
        }
        self.read_data_path(cx, buf, offset).await
    }

    fn try_read_once_regular_sync(
        &self,
        cx: &Cx,
        buf: &mut [u8],
        offset: u64,
    ) -> Option<Result<usize>> {
        if buf.is_empty() {
            return Some(checkpoint_or_abort(cx).map(|()| 0));
        }
        if buf.len() <= INLINE_IO_MAX_BYTES && FORCE_RING_READS_DEPTH.load(Ordering::Acquire) == 0 {
            Some(self.inner.read_once_at_sync(cx, buf, offset))
        } else {
            None
        }
    }

    fn inline_sync_write_max_bytes(&self) -> usize {
        self.inner.inline_sync_write_max_bytes()
    }

    fn try_write_inline_sync(&self, cx: &Cx, buf: &[u8], offset: u64) -> Option<Result<()>> {
        if buf.is_empty() {
            return Some(checkpoint_or_abort(cx));
        }
        self.inner.try_write_inline_sync(cx, buf, offset)
    }

    fn positional_reader(&self) -> Option<Arc<std::fs::File>> {
        self.inner.positional_reader()
    }

    fn write<'a>(
        &'a self,
        cx: &'a Cx,
        buf: &'a [u8],
        offset: u64,
    ) -> impl std::future::Future<Output = Result<()>> + Send + 'a {
        self.write_data_path(cx, buf, offset)
    }

    fn write_owned<'a>(
        &'a self,
        cx: &'a Cx,
        buf: Vec<u8>,
        offset: u64,
    ) -> impl std::future::Future<Output = Result<()>> + Send + 'a {
        self.write_data_path_owned(cx, buf, offset)
    }

    fn write_tracked<'a>(
        &'a self,
        cx: &'a Cx,
        buf: &'a [u8],
        offset: u64,
        completion: VfsWriteCompletion,
    ) -> impl std::future::Future<Output = Result<()>> + Send + 'a {
        self.write_data_path_tracked(cx, buf, offset, completion)
    }

    fn write_owned_tracked<'a>(
        &'a self,
        cx: &'a Cx,
        buf: Vec<u8>,
        offset: u64,
        completion: VfsWriteCompletion,
    ) -> impl std::future::Future<Output = Result<()>> + Send + 'a {
        self.write_data_path_owned_tracked(cx, buf, offset, completion)
    }

    fn truncate(&mut self, cx: &Cx, size: u64) -> Result<()> {
        self.inner.truncate(cx, size)
    }

    fn sync(&mut self, cx: &Cx, flags: SyncFlags) -> Result<()> {
        self.inner.sync(cx, flags)
    }

    fn durable_sync(&mut self, cx: &Cx, kind: crate::SyncKind) -> Result<()> {
        self.inner.durable_sync(cx, kind)
    }

    fn file_size(&self, cx: &Cx) -> Result<u64> {
        self.inner.file_size(cx)
    }

    fn lock(&mut self, cx: &Cx, level: LockLevel) -> Result<()> {
        self.inner.lock(cx, level)
    }

    fn unlock(&mut self, cx: &Cx, level: LockLevel) -> Result<()> {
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

    fn wal_write_lock_is_free(&self, cx: &Cx) -> Result<bool> {
        self.inner.wal_write_lock_is_free(cx)
    }

    fn main_file_attached_elsewhere(&self, cx: &Cx) -> Result<bool> {
        self.inner.main_file_attached_elsewhere(cx)
    }

    fn lock_external_wal_append(&mut self, cx: &Cx) -> Result<()> {
        self.inner.lock_external_wal_append(cx)
    }

    fn external_wal_append_blocked_by_local_transaction(&self) -> bool {
        self.inner
            .external_wal_append_blocked_by_local_transaction()
    }

    fn restore_external_wal_append_attempt(&mut self, cx: &Cx) -> Result<()> {
        self.inner.restore_external_wal_append_attempt(cx)
    }

    fn lock_external_maintenance(&mut self, cx: &Cx, wal_mode: bool) -> Result<()> {
        self.inner.lock_external_maintenance(cx, wal_mode)
    }

    fn lock_external_rollback_recovery(&mut self, cx: &Cx, wal_mode: bool) -> Result<()> {
        self.inner.lock_external_rollback_recovery(cx, wal_mode)
    }

    fn live_writer_owns_rollback_journal(&self, cx: &Cx) -> Result<bool> {
        self.inner.live_writer_owns_rollback_journal(cx)
    }

    fn lock_external_wal_checkpoint(&mut self, cx: &Cx) -> Result<()> {
        self.inner.lock_external_wal_checkpoint(cx)
    }

    fn lock_external_wal_passive_checkpoint(&mut self, cx: &Cx) -> Result<()> {
        self.inner.lock_external_wal_passive_checkpoint(cx)
    }

    fn lock_external_wal_recovery(&mut self, cx: &Cx) -> Result<()> {
        self.inner.lock_external_wal_recovery(cx)
    }

    fn restore_external_maintenance_attempt(&mut self, cx: &Cx) -> Result<()> {
        self.inner.restore_external_maintenance_attempt(cx)
    }

    fn check_reserved_lock(&self, cx: &Cx) -> Result<bool> {
        self.inner.check_reserved_lock(cx)
    }

    fn sector_size(&self) -> u32 {
        self.inner.sector_size()
    }

    fn device_characteristics(&self) -> u32 {
        self.inner.device_characteristics()
    }

    fn shm_map(&mut self, cx: &Cx, region: u32, size: u32, extend: bool) -> Result<ShmRegion> {
        self.inner.shm_map(cx, region, size, extend)
    }

    fn shm_map_attached(&mut self, cx: &Cx, region: u32, size: u32) -> Result<ShmRegion> {
        self.inner.shm_map_attached(cx, region, size)
    }

    fn holds_main_wal_lifetime_read_lock(&self) -> bool {
        self.inner.holds_main_wal_lifetime_read_lock()
    }

    fn claim_wal_lifetime_before_join(&mut self, cx: &Cx) -> Result<bool> {
        self.inner.claim_wal_lifetime_before_join(cx)
    }

    fn promote_held_shared_to_wal_lifetime_claim(&mut self) -> Result<bool> {
        self.inner.promote_held_shared_to_wal_lifetime_claim()
    }

    fn mvcc_shm_map(&mut self, cx: &Cx, payload_bytes: u64, create: bool) -> Result<ShmRegion> {
        self.inner.mvcc_shm_map(cx, payload_bytes, create)
    }

    // bd-trfah/bd-bjm5d: forward the batch write to the wrapped UnixFile.
    // Without this, the trait default loops `self.write` page by page, and
    // the UnixFile single-hop batch override (4.9x on group-16 batches) is
    // unreachable on Linux, where IoUringFile wraps every file-backed
    // database. Writes never use the ring (bd-2sf0f; see `IoUringFile`).
    fn write_page_batch<'a>(
        &'a self,
        cx: &'a Cx,
        writes: &'a [(u64, &'a [u8])],
    ) -> impl std::future::Future<Output = Result<()>> + Send + 'a {
        self.inner.write_page_batch(cx, writes)
    }

    fn acquire_wal_header_lock<'a>(
        &'a self,
        cx: &'a Cx,
        exclusive: bool,
    ) -> impl std::future::Future<Output = Result<crate::traits::WalHeaderLockGuard>> + Send + 'a
    {
        self.inner.acquire_wal_header_lock(cx, exclusive)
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

    fn request_first_attach_exclusive(&mut self) {
        self.inner.request_first_attach_exclusive();
    }

    fn holds_first_attach_exclusive(&self) -> bool {
        self.inner.holds_first_attach_exclusive()
    }

    fn end_first_attach_exclusive(&mut self, cx: &Cx) -> Result<()> {
        self.inner.end_first_attach_exclusive(cx)
    }

    fn take_first_attach_shm_was_empty(&mut self) -> bool {
        self.inner.take_first_attach_shm_was_empty()
    }

    fn wal_reader_slot_acquire(&mut self, cx: &Cx, mx_frame: u32) -> Result<Option<u32>> {
        self.inner.wal_reader_slot_acquire(cx, mx_frame)
    }

    fn wal_reader_slot_release(&mut self, cx: &Cx, slot: u32) -> Result<()> {
        self.inner.wal_reader_slot_release(cx, slot)
    }

    fn wal_private_reader_claim_acquire(&mut self, cx: &Cx) -> Result<()> {
        self.inner.wal_private_reader_claim_acquire(cx)
    }

    fn wal_private_reader_claim_release(&mut self, cx: &Cx) -> Result<()> {
        self.inner.wal_private_reader_claim_release(cx)
    }

    fn wal_checkpoint_backfill_gate_acquire(&mut self, cx: &Cx) -> Result<bool> {
        self.inner.wal_checkpoint_backfill_gate_acquire(cx)
    }

    fn wal_checkpoint_backfill_gate_release(&mut self, cx: &Cx) -> Result<()> {
        self.inner.wal_checkpoint_backfill_gate_release(cx)
    }

    fn wal_checkpoint_reader_horizon(&mut self, cx: &Cx, mx_frame: u32) -> Result<u32> {
        self.inner.wal_checkpoint_reader_horizon(cx, mx_frame)
    }

    fn wal_checkpoint_reset_gate_acquire(&mut self, cx: &Cx) -> Result<bool> {
        self.inner.wal_checkpoint_reset_gate_acquire(cx)
    }

    fn wal_checkpoint_reset_gate_release(&mut self, cx: &Cx) -> Result<()> {
        self.inner.wal_checkpoint_reset_gate_release(cx)
    }

    fn set_busy_timeout_ms(&mut self, ms: u64) {
        self.inner.set_busy_timeout_ms(ms);
    }

    fn set_mmap_size(&self, cx: &Cx, limit_bytes: u64) -> Result<crate::traits::VfsMmapStatus> {
        self.inner.set_mmap_size(cx, limit_bytes)
    }

    fn mmap_status(&self) -> crate::traits::VfsMmapStatus {
        self.inner.mmap_status()
    }

    fn read_only_mmap_view(&self, snapshot_bytes: u64) -> Option<crate::traits::ReadOnlyMmapView> {
        self.inner.read_only_mmap_view(snapshot_bytes)
    }

    fn inject_mmap_failure(&self, remaining_failures: u64) -> Result<()> {
        self.inner.inject_mmap_failure(remaining_failures)
    }
}

#[cfg(feature = "linux-asupersync-uring")]
impl IoUringFile {
    async fn read_data_path(&self, cx: &Cx, buf: &mut [u8], offset: u64) -> Result<usize> {
        if buf.is_empty() {
            checkpoint_or_abort(cx)?;
            return Ok(0);
        }
        // bd-w4pr1.13.18 / bd-36jpj: check fast disabled flag and attached
        // native_cx before touching the lazy kernel ring, so sync callers and
        // hot-cache / tmpfs reads never pay `io_uring_setup` + `munmap` TLB
        // shootdowns. Each Unix fallback starts with `UnixFile::read`'s own
        // full checkpoint, so this function takes its checkpoint only on the
        // path that stays here.
        if self.runtime.is_disabled_fast() {
            record_io_uring_read_unix_fallback();
            return self.inner.read(cx, buf, offset).await;
        }
        // DO NOT "fix" this by falling back to `NativeCx::current()`.
        //
        // That looks correct — `page_cache.rs:3421` resolves its native context as
        // `Cx::current().or_else(|| cx.attached_native_cx())`, and this gate fails on
        // every production call because nothing on the `Connection::open` -> `execute`
        // path attaches a native `Cx` (measured: 100% unix fallback, bd-fo6xw). It was
        // tried on 2026-07-26 and it breaks the engine:
        //
        //     cannot start tracked shared io_uring write: cannot start shared io_uring
        //     driver: [ASUP-E001] runtime is no longer available — the runtime behind
        //     this handle was dropped or shut down
        //
        // followed by `no such table` on every subsequent statement. The reason is that
        // the ambient `Cx` inside a short-lived `block_on` belongs to a runtime that is
        // torn down when that call returns, and the *shared* io_uring driver needs a
        // spawner that outlives the operation. `page_cache.rs` gets away with it because
        // it spawns a task on that same runtime and joins it before returning.
        //
        // The attached context is therefore a deliberate contract, not an oversight: it
        // is how a caller states "here is a runtime whose lifetime I guarantee". The
        // real defect is upstream — the sync bridge gives every operation its own
        // runtime, so no such guarantee exists. See bd-fo6xw and bd-zavyn.
        let Some(native_cx) = cx.attached_native_cx() else {
            record_io_uring_read_unix_fallback();
            return self.inner.read(cx, buf, offset).await;
        };
        checkpoint_or_abort(cx)?;
        if let Some(total) = self.inner.try_read_via_mmap(cx, buf, offset)? {
            return Ok(total);
        }
        let file = self.inner.canonical_file()?;

        // bd-w4pr1.13.19: bytes the kernel already holds are read here, as the
        // Unix VFS reads every page (and as this file reads all of them once the
        // latency policy disables the ring). A hot read through the ring paid
        // two scheduler passes, the driver thread and about seven syscalls,
        // about 6k instructions and 9 us more than the read itself. The ring
        // keeps every read that would wait on the device.
        if buf.len() <= INLINE_IO_MAX_BYTES
            && let Some(total) = self.read_hot_inline(&file, buf, offset)?
        {
            // The full checkpoint above ran a read ago and nothing waited
            // since; only a cancellation published meanwhile can be new.
            checkpoint_or_abort_if_cancel_published(cx)?;
            return Ok(total);
        }
        if !self.runtime.is_available() {
            record_io_uring_read_unix_fallback();
            return self.inner.read(cx, buf, offset).await;
        }

        let start = Instant::now();
        let mut total = 0_usize;
        while total < buf.len() {
            checkpoint_or_abort(cx)?;
            let chunk_end = next_chunk_end(total, buf.len());
            let off = offset
                .checked_add(u64::try_from(total).expect("usize must fit into u64"))
                .ok_or_else(|| {
                    FrankenError::Io(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "offset overflow during async io_uring read",
                    ))
                })?;

            #[cfg(test)]
            if FORCE_ASUPERSYNC_READ_ABORT.load(Ordering::Acquire) {
                return Err(FrankenError::Abort);
            }

            #[cfg(test)]
            if FORCE_ASUPERSYNC_READ_FAIL.load(Ordering::Acquire) {
                self.runtime.disable(IO_URING_READ_ERROR_FALLBACK_MSG);
                record_io_uring_read_unix_fallback();
                return self.inner.read(cx, buf, offset).await;
            }

            let chunk_len = chunk_end - total;
            let (request_id, mut receiver) =
                self.runtime
                    .enqueue_read(cx, &native_cx, Arc::clone(&file), chunk_len, off)?;
            let mut cancel_guard =
                RequestCancellationGuard::new(Arc::clone(&self.runtime), request_id);
            asupersync::runtime::yield_now().await;
            if let Err(error) = self.runtime.ensure_driver(&native_cx) {
                drop(cancel_guard);
                warn!(
                    error = %error,
                    "shared io_uring driver unavailable for this context; using Unix async I/O"
                );
                record_io_uring_read_unix_fallback();
                return self.inner.read(cx, buf, offset).await;
            }

            let completion = receiver
                .recv(&native_cx)
                .await
                .map_err(|error| match error {
                    oneshot::RecvError::Cancelled => FrankenError::Abort,
                    oneshot::RecvError::Closed | oneshot::RecvError::PolledAfterCompletion => {
                        FrankenError::Io(io::Error::other(format!(
                            "shared io_uring response channel failed: {error}"
                        )))
                    }
                })?;
            cancel_guard.disarm();
            let bytes_read = match completion {
                DriverCompletion::Read { data, bytes_read } => {
                    // Only the transferred prefix is file data (a pooled
                    // buffer may hold stale bytes past it). The loop reads on
                    // from `total`, and any final shortfall is zero-filled.
                    buf[total..total + bytes_read].copy_from_slice(&data[..bytes_read]);
                    self.runtime.recycle_read_buffer(data);
                    bytes_read
                }
                DriverCompletion::Cancelled => return Err(FrankenError::Abort),
                DriverCompletion::Failed(error) => {
                    let error = FrankenError::Io(error);
                    if !should_fallback_to_unix_on_uring_error(&error) {
                        return Err(error);
                    }
                    if should_disable_runtime_on_uring_fallback(&error) {
                        self.runtime.disable(IO_URING_READ_ERROR_FALLBACK_MSG);
                    }
                    record_io_uring_read_unix_fallback();
                    return self.inner.read(cx, buf, offset).await;
                }
            };
            checkpoint_or_abort(cx)?;

            if bytes_read == 0 {
                break;
            }
            total += bytes_read;
        }

        if total < buf.len() {
            buf[total..].fill(0);
        }

        let elapsed = start.elapsed();
        if record_io_uring_read_latency(elapsed).sustained_breach {
            let snapshot = io_uring_latency_snapshot();
            enforce_conformal_breach_policy(
                &self.runtime,
                "read",
                elapsed,
                snapshot.read_conformal_upper_bound_us,
                IO_URING_READ_CONFORMAL_BREACH_MSG,
            );
        }
        Ok(total)
    }

    /// Read `buf` at `offset` on this thread when no byte of it waits on the
    /// device: the bytes read, the tail past the end of the file zero-filled
    /// as the ring path leaves it. `None` when the shared ring must read it
    /// (not cached, partly cached, or the filesystem cannot tell).
    fn read_hot_inline(&self, file: &File, buf: &mut [u8], offset: u64) -> Result<Option<usize>> {
        let mut route = self.hot_reads.load(Ordering::Relaxed);
        if route == HOT_READS_UNPROBED {
            route = if FORCE_RING_READS_DEPTH.load(Ordering::Acquire) > 0 {
                HOT_READS_RING_ONLY
            } else if file_is_memory_backed(file) {
                HOT_READS_MEMORY_BACKED
            } else {
                HOT_READS_NOWAIT
            };
            self.hot_reads.store(route, Ordering::Relaxed);
        }
        match route {
            HOT_READS_MEMORY_BACKED => {
                let total =
                    read_full_at(|chunk, off| file.read_at(chunk, off), buf, offset, "read")?;
                buf[total..].fill(0);
                Ok(Some(total))
            }
            HOT_READS_NOWAIT => {
                match read_nowait_to_end(|chunk, off| pread_nowait(file, chunk, off), buf, offset) {
                    // Whole, or proven to end at the end of the file. A partly
                    // cached range is `None`: the ring reads all of it.
                    Ok(read) => Ok(read),
                    Err(error) => {
                        if nowait_reads_unsupported(&error) {
                            self.hot_reads.store(HOT_READS_RING_ONLY, Ordering::Relaxed);
                        }
                        Ok(None)
                    }
                }
            }
            _ => Ok(None),
        }
    }

    // bd-2sf0f: every write takes the Unix file's pwrite path (see
    // `IoUringFile`). These keep the entry checks the ring path had: a
    // cancelled caller gets `Abort` before any byte moves, and an empty write
    // completes without a syscall.
    async fn write_data_path(&self, cx: &Cx, buf: &[u8], offset: u64) -> Result<()> {
        checkpoint_or_abort(cx)?;
        if buf.is_empty() {
            return Ok(());
        }
        self.inner.write(cx, buf, offset).await
    }

    async fn write_data_path_tracked(
        &self,
        cx: &Cx,
        buf: &[u8],
        offset: u64,
        completion: VfsWriteCompletion,
    ) -> Result<()> {
        if let Err(error) = checkpoint_or_abort(cx) {
            completion.complete_error();
            return Err(error);
        }
        if buf.is_empty() {
            completion.complete_success();
            return Ok(());
        }
        self.inner.write_tracked(cx, buf, offset, completion).await
    }

    async fn write_data_path_owned(&self, cx: &Cx, buf: Vec<u8>, offset: u64) -> Result<()> {
        checkpoint_or_abort(cx)?;
        if buf.is_empty() {
            return Ok(());
        }
        self.inner.write_owned(cx, buf, offset).await
    }

    async fn write_data_path_owned_tracked(
        &self,
        cx: &Cx,
        buf: Vec<u8>,
        offset: u64,
        completion: VfsWriteCompletion,
    ) -> Result<()> {
        if let Err(error) = checkpoint_or_abort(cx) {
            completion.complete_error();
            return Err(error);
        }
        if buf.is_empty() {
            completion.complete_success();
            return Ok(());
        }
        self.inner
            .write_owned_tracked(cx, buf, offset, completion)
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use asupersync::runtime::{Runtime, RuntimeBuilder};
    use fsqlite_observability::{io_uring_latency_snapshot, reset_io_uring_latency_metrics};
    use fsqlite_types::flags::VfsOpenFlags;
    use std::future::Future;
    use std::io::Write;
    use std::sync::{Mutex as StdMutex, MutexGuard as StdMutexGuard};
    use tracing_subscriber::prelude::*;

    static IO_URING_TEST_LOCK: StdMutex<()> = StdMutex::new(());

    const ASYNC_VFS_TRACE_CAPTURE_LIMIT_BYTES: usize = 512 * 1024;
    const ASYNC_VFS_TRACE_TARGET: &str = "fsqlite_vfs::uring";

    #[derive(Clone)]
    struct BoundedTraceWriter {
        bytes: Arc<StdMutex<Vec<u8>>>,
        truncated: Arc<AtomicBool>,
    }

    impl BoundedTraceWriter {
        fn new() -> Self {
            Self {
                bytes: Arc::new(StdMutex::new(Vec::with_capacity(
                    ASYNC_VFS_TRACE_CAPTURE_LIMIT_BYTES,
                ))),
                truncated: Arc::new(AtomicBool::new(false)),
            }
        }

        fn flush_to_stderr(&self) {
            let bytes = self
                .bytes
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            std::io::stderr()
                .write_all(&bytes)
                .expect("the bounded async-VFS trace must be written to stderr");
        }

        fn has_events(&self) -> bool {
            !self
                .bytes
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .is_empty()
        }

        fn is_truncated(&self) -> bool {
            self.truncated.load(Ordering::Acquire)
        }

        fn event_count(&self, event: &str) -> usize {
            let needle = format!(r#""event":"{event}""#);
            self.bytes
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .windows(needle.len())
                .filter(|window| *window == needle.as_bytes())
                .count()
        }
    }

    struct BoundedTraceWriteGuard<'a> {
        bytes: StdMutexGuard<'a, Vec<u8>>,
        truncated: &'a AtomicBool,
    }

    impl Write for BoundedTraceWriteGuard<'_> {
        fn write(&mut self, buffer: &[u8]) -> std::io::Result<usize> {
            let remaining = ASYNC_VFS_TRACE_CAPTURE_LIMIT_BYTES.saturating_sub(self.bytes.len());
            self.bytes
                .extend_from_slice(&buffer[..buffer.len().min(remaining)]);
            if buffer.len() > remaining {
                self.truncated.store(true, Ordering::Release);
            }
            Ok(buffer.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for BoundedTraceWriter {
        type Writer = BoundedTraceWriteGuard<'a>;

        fn make_writer(&'a self) -> Self::Writer {
            BoundedTraceWriteGuard {
                bytes: self
                    .bytes
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner),
                truncated: &self.truncated,
            }
        }
    }

    fn test_runtime() -> &'static Runtime {
        static RUNTIME: OnceLock<Runtime> = OnceLock::new();
        RUNTIME.get_or_init(|| {
            RuntimeBuilder::current_thread()
                .blocking_threads(1, 2)
                .build()
                .expect("VFS test runtime should build")
        })
    }

    fn block_on_test<F: Future>(cx: &Cx, future: F) -> F::Output {
        test_runtime().block_on(async {
            let native_cx = NativeCx::current().expect("runtime block_on should install Cx");
            cx.set_native_cx(native_cx);
            future.await
        })
    }

    fn open_flags_create() -> VfsOpenFlags {
        VfsOpenFlags::MAIN_DB | VfsOpenFlags::CREATE | VfsOpenFlags::READWRITE
    }

    fn open_flags_create_unlocked() -> VfsOpenFlags {
        VfsOpenFlags::CREATE | VfsOpenFlags::READWRITE
    }

    #[cfg(feature = "linux-asupersync-uring")]
    struct ScopedAtomicFlag<'a> {
        flag: &'a AtomicBool,
    }

    #[cfg(feature = "linux-asupersync-uring")]
    impl<'a> ScopedAtomicFlag<'a> {
        fn enable(flag: &'a AtomicBool) -> Self {
            flag.store(true, Ordering::Release);
            Self { flag }
        }
    }

    #[cfg(feature = "linux-asupersync-uring")]
    impl Drop for ScopedAtomicFlag<'_> {
        fn drop(&mut self) {
            self.flag.store(false, Ordering::Release);
        }
    }

    /// Serializes this module's tests. They prove the shared ring's read path,
    /// so while one holds the guard every newly opened file routes its reads
    /// through the ring, as all reads did before hot reads were routed inline
    /// (bd-w4pr1.13.19); tests of inline hot-read routing clear
    /// `force_ring_reads` under the guard before opening their file.
    struct IoUringTestGuard {
        // Declared before `_lock` so the depth counter decrements before the
        // mutex releases.
        #[cfg(feature = "linux-asupersync-uring")]
        force_ring_reads: Option<ForceRingReadsGuard>,
        _lock: StdMutexGuard<'static, ()>,
    }

    fn io_uring_test_guard() -> IoUringTestGuard {
        let lock = IO_URING_TEST_LOCK
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        #[cfg(feature = "linux-asupersync-uring")]
        let force_ring_reads = Some(force_ring_reads_for_test());
        IoUringTestGuard {
            #[cfg(feature = "linux-asupersync-uring")]
            force_ring_reads,
            _lock: lock,
        }
    }

    /// bd-2sf0f: a file opened with `VfsOpenFlags::WAL` (the WAL and its
    /// `-wal-cert` sidecars) writes through the Unix pwrite path, so its
    /// writes add no io_uring submission, and the bytes land; so does a
    /// main-database file since every write left the ring. Negative: reads
    /// through the same runtime still go through the ring. Red on 20fa52bc6's
    /// parent, where the WAL writes were ring submissions.
    #[cfg(feature = "linux-asupersync-uring")]
    #[test]
    fn bd_2sf0f_wal_and_main_file_writes_take_the_pwrite_path_and_reads_the_ring() {
        let _guard = io_uring_test_guard();
        let cx = Cx::new();
        let vfs = IoUringVfs::new();
        assert!(vfs.is_available(), "requires io_uring: {}", vfs.status());
        let dir = tempfile::tempdir().expect("tempdir");
        let (wal, _) = vfs
            .open(
                &cx,
                Some(&dir.path().join("t.db-wal")),
                VfsOpenFlags::READWRITE | VfsOpenFlags::CREATE | VfsOpenFlags::WAL,
            )
            .expect("open wal");
        let (main, _) = vfs
            .open(
                &cx,
                Some(&dir.path().join("t.db")),
                open_flags_create_unlocked(),
            )
            .expect("open main");
        let submitted = || vfs.runtime.submitted_requests.load(Ordering::Acquire);
        let before = submitted();
        block_on_test(&cx, wal.write(&cx, &[0x5A; 4096], 0)).expect("wal write");
        block_on_test(&cx, wal.write_owned(&cx, vec![0x5B; 156], 4096)).expect("wal write");
        assert_eq!(
            submitted(),
            before,
            "a WAL-flagged file's writes must not be io_uring submissions"
        );
        let mut back = vec![0_u8; 4096 + 156];
        let n = block_on_test(&cx, wal.read(&cx, &mut back, 0)).expect("read back");
        assert_eq!(n, back.len());
        assert!(back[..4096].iter().all(|byte| *byte == 0x5A));
        assert!(back[4096..].iter().all(|byte| *byte == 0x5B));

        let before_main = submitted();
        block_on_test(&cx, main.write(&cx, &[0xAB; 4096], 0)).expect("main write");
        assert_eq!(
            submitted(),
            before_main,
            "a main-file write must not be an io_uring submission either"
        );
        let mut page = vec![0_u8; 4096];
        let n = block_on_test(&cx, main.read(&cx, &mut page, 0)).expect("main read");
        assert_eq!(n, page.len());
        assert!(page.iter().all(|byte| *byte == 0xAB));
        assert!(
            submitted() > before_main,
            "negative: a main-file read still goes through the ring"
        );
    }

    /// bd-2sf0f (read deadline): a ring READ the kernel holds without a
    /// completion (an empty pipe: the SQE is consumed and no CQE comes) is
    /// answered `TimedOut` once the 5 s read deadline passes, and not before;
    /// the runtime is disabled with the deadline's reason; the request stays
    /// live, its buffer owned by the driver, until its CQE (the kernel's
    /// answer to the queued cancellation) arrives, and then the driver stops.
    /// Red on main: no answer comes, and the watchdog fails the test at the
    /// deadline plus 3 s.
    #[cfg(feature = "linux-asupersync-uring")]
    #[test]
    fn bd_2sf0f_a_ring_read_without_a_completion_is_answered_timed_out_at_the_deadline() {
        /// Ends the pipe read on drop, so no driver outlives a failed run.
        struct PipeReleaser(File);
        impl Drop for PipeReleaser {
            fn drop(&mut self) {
                let _ = self.0.write_all(b"x");
            }
        }
        const DEADLINE: Duration = Duration::from_secs(5);

        let _guard = io_uring_test_guard();
        let proof = test_runtime().handle().spawn(async {
            let driver_cx = NativeCx::current().expect("runtime task should install Cx");
            let native_cx = NativeCx::for_testing();
            let cx = Cx::new();
            cx.set_native_cx(native_cx.clone());
            let runtime = Arc::new(IoUringRuntime::new());
            assert!(
                runtime.is_available(),
                "requires io_uring: {}",
                runtime.status()
            );
            let (read_fd, write_fd) = nix::unistd::pipe().expect("pipe should open");
            let _release = PipeReleaser(File::from(write_fd));
            let (request_id, mut receiver) = runtime
                .enqueue_read(&cx, &native_cx, Arc::new(File::from(read_fd)), 1, 0)
                .expect("pipe read should enqueue");
            let started = Instant::now();
            runtime
                .ensure_driver(&driver_cx)
                .expect("driver should start");
            let watchdog = started + DEADLINE + Duration::from_secs(3);
            let completion = loop {
                match receiver.try_recv() {
                    Ok(completion) => break completion,
                    Err(oneshot::TryRecvError::Empty) => {
                        assert!(
                            Instant::now() < watchdog,
                            "a ring read without a completion got no answer within the 5 s \
                             read deadline plus 3 s"
                        );
                        // Yield, never block: the driver starts on this
                        // runtime's blocking pool.
                        asupersync::runtime::yield_now().await;
                    }
                    Err(oneshot::TryRecvError::Closed) => {
                        panic!("the driver dropped the read's answer")
                    }
                }
            };
            let answered_after = started.elapsed();
            assert!(
                matches!(
                    completion,
                    DriverCompletion::Failed(ref error)
                        if error.kind() == io::ErrorKind::TimedOut
                            && error.to_string() == "io_uring read deadline"
                ),
                "{completion:?}"
            );
            assert!(
                answered_after >= DEADLINE,
                "answered before the deadline: {answered_after:?}"
            );
            assert!(!runtime.is_available());
            assert_eq!(runtime.disable_reason(), Some("io_uring read deadline"));
            let reaped_by = Instant::now() + Duration::from_secs(2);
            loop {
                let (live, active) = {
                    let queue = runtime.queue.lock().unwrap();
                    (queue.live.contains(&request_id), queue.active)
                };
                if !live && !active {
                    break;
                }
                assert!(
                    Instant::now() < reaped_by,
                    "the abandoned read's cancellation CQE was not reaped (live={live}, \
                     driver active={active})"
                );
                asupersync::runtime::yield_now().await;
            }
            assert!(
                runtime.submitted_cancellations.load(Ordering::Acquire) >= 1,
                "the abandoned read's cancellation must reach the kernel"
            );
        });
        test_runtime().block_on(proof);
    }

    /// bd-2sf0f (read deadline), through the VFS: a page read whose ring CQE
    /// the driver holds back (as a ring that consumed the SQE and posted no
    /// completion looks to it) returns the file's bytes through the Unix path
    /// at the deadline; the runtime is disabled with the deadline's reason
    /// and the next read is the Unix path's; the ring buffer is not returned
    /// to the pool while its CQE is outstanding, and once the CQE arrives the
    /// driver drops it and stops. Negative: with nothing held, the same read
    /// completes on the ring and leaves the runtime enabled.
    #[cfg(feature = "linux-asupersync-uring")]
    #[test]
    fn bd_2sf0f_a_vfs_read_whose_cqe_is_held_returns_the_file_bytes_through_unix() {
        const PAGE: usize = 4096;
        let _guard = io_uring_test_guard();
        let cx = Cx::new();
        let vfs = IoUringVfs::new();
        assert!(vfs.is_available(), "requires io_uring: {}", vfs.status());
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("held_read.db");
        let seeded: Vec<u8> = (0..PAGE * 2)
            .map(|index| u8::try_from(index % 251).expect("below 251"))
            .collect();
        std::fs::write(&path, &seeded).expect("seed write");
        let (file, _) = vfs
            .open(&cx, Some(&path), open_flags_create_unlocked())
            .expect("open should succeed");
        let runtime = Arc::clone(&vfs.runtime);
        // Only the deadline may disable this runtime here: the latency
        // window is process-wide (bd-dti3t).
        runtime
            .latency_policy_suspended
            .store(true, Ordering::Release);
        let submitted = || runtime.submitted_requests.load(Ordering::Acquire);

        let before = submitted();
        let mut page = vec![0_u8; PAGE];
        let read = block_on_test(&cx, file.read(&cx, &mut page, 0)).expect("ring read");
        assert_eq!((read, &page[..]), (PAGE, &seeded[..PAGE]));
        assert_eq!(submitted() - before, 1, "negative: the read is the ring's");
        assert!(
            runtime.is_available(),
            "negative: a read that completes leaves the runtime enabled"
        );

        // The next ring read takes this buffer from the pool.
        let marker = vec![0_u8; PAGE];
        let marker_ptr = marker.as_ptr();
        *runtime.read_buffers.lock().unwrap() = vec![marker];
        let pooled_marker = || {
            runtime
                .read_buffers
                .lock()
                .unwrap()
                .iter()
                .any(|buffer| buffer.as_ptr() == marker_ptr)
        };
        runtime.hold_cqes.store(HOLD_READ_CQES, Ordering::Release);
        // Watchdog: a read nothing answers would block this thread for good.
        let (answered, watchdog_rx) = std::sync::mpsc::channel::<()>();
        let watchdog_runtime = Arc::clone(&runtime);
        let watchdog = std::thread::spawn(move || {
            if watchdog_rx
                .recv_timeout(IO_URING_READ_DEADLINE + Duration::from_secs(3))
                .is_err()
            {
                watchdog_runtime.hold_cqes.store(0, Ordering::Release);
            }
        });
        let before = submitted();
        let mut page = vec![0_u8; PAGE];
        let started = Instant::now();
        let second_page = u64::try_from(PAGE).expect("page size fits u64");
        let read = block_on_test(&cx, file.read(&cx, &mut page, second_page));
        let answered_after = started.elapsed();
        let _ = answered.send(());
        watchdog.join().expect("watchdog thread");
        assert_eq!(
            read.expect("a held read must still return the file's bytes"),
            PAGE
        );
        assert_eq!(page, seeded[PAGE..]);
        assert_eq!(
            submitted() - before,
            1,
            "the read was submitted to the ring"
        );
        assert!(
            answered_after >= IO_URING_READ_DEADLINE
                && answered_after < IO_URING_READ_DEADLINE + Duration::from_secs(2),
            "a held read must be answered at the 5 s deadline: {answered_after:?}"
        );
        assert_eq!(runtime.disable_reason(), Some(IO_URING_READ_DEADLINE_MSG));
        {
            let queue = runtime.queue.lock().unwrap();
            assert_eq!(
                queue.live.len(),
                1,
                "the abandoned read stays in flight until its CQE"
            );
            assert!(queue.active, "the driver keeps waiting for the CQE");
        }
        assert!(
            !pooled_marker(),
            "the abandoned read's buffer must not be recycled before its CQE"
        );

        let before = submitted();
        let mut again = vec![0_u8; PAGE];
        let read = block_on_test(&cx, file.read(&cx, &mut again, 0)).expect("unix read");
        assert_eq!((read, &again[..]), (PAGE, &seeded[..PAGE]));
        assert_eq!(submitted(), before, "a disabled runtime submits no read");

        runtime.hold_cqes.store(0, Ordering::Release);
        let reaped_by = Instant::now() + Duration::from_secs(2);
        loop {
            let (live, active) = {
                let queue = runtime.queue.lock().unwrap();
                (queue.live.len(), queue.active)
            };
            if live == 0 && !active {
                break;
            }
            assert!(
                Instant::now() < reaped_by,
                "the released CQE was not reaped (live={live}, driver active={active})"
            );
            std::thread::sleep(Duration::from_millis(1));
        }
        assert!(
            !pooled_marker(),
            "an abandoned read's buffer is dropped once its CQE arrives, not recycled"
        );
    }

    /// Test-only: stop holding a runtime's CQEs on drop, so a failed run
    /// leaves no driver waiting on a held completion.
    #[cfg(feature = "linux-asupersync-uring")]
    struct ReleaseHeldCqes(Arc<IoUringRuntime>);

    #[cfg(feature = "linux-asupersync-uring")]
    impl Drop for ReleaseHeldCqes {
        fn drop(&mut self) {
            self.0.hold_cqes.store(0, Ordering::Release);
        }
    }

    /// bd-2sf0f: a read answered by the deadline whose CQE never arrives does
    /// not keep the driver running: a second deadline period after the read
    /// was staged the driver stops, leaving the request live and its buffer
    /// leaked (never freed or recycled: the kernel may still write it). The
    /// runtime admits no request afterwards.
    #[cfg(feature = "linux-asupersync-uring")]
    #[test]
    fn bd_2sf0f_a_read_whose_cqe_never_arrives_is_leaked_and_the_driver_stops() {
        const DEADLINE: Duration = Duration::from_millis(500);
        let _guard = io_uring_test_guard();
        let proof = test_runtime().handle().spawn(async {
            let driver_cx = NativeCx::current().expect("runtime task should install Cx");
            let native_cx = NativeCx::for_testing();
            let cx = Cx::new();
            cx.set_native_cx(native_cx.clone());
            let mut runtime = IoUringRuntime::new();
            assert!(
                runtime.is_available(),
                "requires io_uring: {}",
                runtime.status()
            );
            runtime.read_deadline = DEADLINE;
            let runtime = Arc::new(runtime);
            let _release = ReleaseHeldCqes(Arc::clone(&runtime));
            runtime.hold_cqes.store(HOLD_READ_CQES, Ordering::Release);
            let dir = tempfile::tempdir().expect("tempdir");
            let path = dir.path().join("lost_read.db");
            std::fs::write(&path, [0x3C_u8; 512]).expect("seed write");
            let file = Arc::new(File::open(&path).expect("open"));
            let marker = vec![0_u8; 512];
            // An address, not a pointer: this future is sent to the runtime.
            let marker_addr = marker.as_ptr().addr();
            *runtime.read_buffers.lock().unwrap() = vec![marker];
            let (request_id, mut receiver) = runtime
                .enqueue_read(&cx, &native_cx, Arc::clone(&file), 512, 0)
                .expect("read should enqueue");
            let started = Instant::now();
            runtime
                .ensure_driver(&driver_cx)
                .expect("driver should start");
            let watchdog = started + DEADLINE * 4;
            let completion = loop {
                match receiver.try_recv() {
                    Ok(completion) => break completion,
                    Err(oneshot::TryRecvError::Empty) => {
                        assert!(
                            Instant::now() < watchdog,
                            "a read with a held CQE got no answer within four deadlines"
                        );
                        asupersync::runtime::yield_now().await;
                    }
                    Err(oneshot::TryRecvError::Closed) => {
                        panic!("the driver dropped the read's answer")
                    }
                }
            };
            assert!(
                matches!(
                    completion,
                    DriverCompletion::Failed(ref error) if error.kind() == io::ErrorKind::TimedOut
                ),
                "{completion:?}"
            );
            loop {
                let active = runtime.queue.lock().unwrap().active;
                if !active {
                    break;
                }
                assert!(
                    Instant::now() < watchdog,
                    "the driver kept running on a lost read past four deadlines"
                );
                asupersync::runtime::yield_now().await;
            }
            let stopped_after = started.elapsed();
            assert!(
                stopped_after >= DEADLINE * 2,
                "the driver gave a lost read up before its second deadline period: \
                 {stopped_after:?}"
            );
            assert!(
                runtime.queue.lock().unwrap().live.contains(&request_id),
                "a lost read's id stays live"
            );
            assert!(
                !runtime
                    .read_buffers
                    .lock()
                    .unwrap()
                    .iter()
                    .any(|buffer| buffer.as_ptr().addr() == marker_addr),
                "a lost read's buffer must never be recycled"
            );
            assert!(matches!(
                runtime.enqueue_read(&cx, &native_cx, file, 512, 0),
                Err(FrankenError::Io(ref error)) if error.kind() == io::ErrorKind::Unsupported
            ));
        });
        test_runtime().block_on(proof);
    }

    /// bd-2sf0f (writes): a main-database write (a file opened without the
    /// WAL flag: checkpoint backfill, the page-1 header, a rollback-mode
    /// commit) never waits on a ring completion. With the runtime holding
    /// every write CQE back (as a ring that consumed the SQE and posted no
    /// completion looks to it), the write returns at once, submits nothing
    /// to the ring, and its bytes are on disk exactly once. A ring write the
    /// kernel never answers could otherwise neither be waited out nor be
    /// retried: a retry, or any later writer of the range, races its late
    /// landing. Negative: the same file's reads still go to the ring, and
    /// the runtime stays enabled. Red on main, where the write is a ring
    /// submission answered only when the watchdog releases its CQE.
    #[cfg(feature = "linux-asupersync-uring")]
    #[test]
    fn bd_2sf0f_a_main_file_write_whose_ring_cqe_is_held_does_not_wait_for_it() {
        const PAGE: usize = 4096;
        let _guard = io_uring_test_guard();
        let cx = Cx::new();
        let vfs = IoUringVfs::new();
        assert!(vfs.is_available(), "requires io_uring: {}", vfs.status());
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("held_write.db");
        std::fs::write(&path, vec![0_u8; PAGE * 2]).expect("seed write");
        let (file, _) = vfs
            .open(&cx, Some(&path), open_flags_create_unlocked())
            .expect("open should succeed");
        let runtime = Arc::clone(&vfs.runtime);
        // Nothing but this test's hold may slow or disable this runtime: the
        // latency window is process-wide (bd-dti3t).
        runtime
            .latency_policy_suspended
            .store(true, Ordering::Release);
        let submitted = || runtime.submitted_requests.load(Ordering::Acquire);

        let before = submitted();
        let mut page = vec![0xFF_u8; PAGE];
        let read = block_on_test(&cx, file.read(&cx, &mut page, 0)).expect("ring read");
        assert_eq!((read, page.iter().all(|byte| *byte == 0)), (PAGE, true));
        assert_eq!(
            submitted() - before,
            1,
            "negative: the main file's reads are the ring's"
        );

        let _release = ReleaseHeldCqes(Arc::clone(&runtime));
        // Every CQE is held, whatever its request's kind.
        runtime.hold_cqes.store(u8::MAX, Ordering::Release);
        // Watchdog: a ring write nothing answers would block this thread for
        // good.
        let (answered, watchdog_rx) = std::sync::mpsc::channel::<()>();
        let watchdog_runtime = Arc::clone(&runtime);
        let watchdog = std::thread::spawn(move || {
            if watchdog_rx
                .recv_timeout(IO_URING_READ_DEADLINE + Duration::from_secs(3))
                .is_err()
            {
                watchdog_runtime.hold_cqes.store(0, Ordering::Release);
            }
        });
        let image: Vec<u8> = (0..PAGE)
            .map(|index| u8::try_from(index % 249).expect("below 249") ^ 0x5A)
            .collect();
        let before = submitted();
        let started = Instant::now();
        let second_page = u64::try_from(PAGE).expect("page size fits u64");
        let wrote = block_on_test(&cx, file.write(&cx, &image, second_page));
        let took = started.elapsed();
        let _ = answered.send(());
        watchdog.join().expect("watchdog thread");
        runtime.hold_cqes.store(0, Ordering::Release);
        wrote.expect("the main-file write succeeds");
        assert!(
            took < Duration::from_secs(1),
            "a main-file write must not wait on a ring completion: answered after {took:?}"
        );
        assert_eq!(
            submitted() - before,
            0,
            "a main-file write must not be an io_uring submission"
        );
        let on_disk = std::fs::read(&path).expect("read the file back");
        assert_eq!(on_disk.len(), PAGE * 2, "the write extended nothing");
        assert!(
            on_disk[..PAGE].iter().all(|byte| *byte == 0),
            "the write touched only its own range"
        );
        assert_eq!(&on_disk[PAGE..], &image[..], "the bytes landed as written");
        assert!(
            runtime.is_available(),
            "negative: the runtime stays enabled for reads"
        );
    }

    /// bd-2sf0f (writes), the other write entry points that checkpoint and
    /// journal code use: `write_owned` and `write_owned_tracked` (whose
    /// completion token must report success) on a main-database file, then
    /// `sync`. With every write CQE held, each write returns at once and
    /// submits nothing to the ring, and every page reads back as written.
    /// Red on main, where each write waits for the watchdog to release its
    /// CQE.
    #[cfg(feature = "linux-asupersync-uring")]
    #[test]
    fn bd_2sf0f_owned_and_tracked_main_file_writes_do_not_wait_on_held_ring_cqes() {
        const PAGE: usize = 4096;
        let _guard = io_uring_test_guard();
        let cx = Cx::new();
        let vfs = IoUringVfs::new();
        assert!(vfs.is_available(), "requires io_uring: {}", vfs.status());
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("held_tracked_write.db");
        let (mut file, _) = vfs
            .open(&cx, Some(&path), open_flags_create_unlocked())
            .expect("open should succeed");
        let runtime = Arc::clone(&vfs.runtime);
        runtime
            .latency_policy_suspended
            .store(true, Ordering::Release);
        let submitted = || runtime.submitted_requests.load(Ordering::Acquire);
        let _release = ReleaseHeldCqes(Arc::clone(&runtime));
        // Every CQE is held, whatever its request's kind.
        runtime.hold_cqes.store(u8::MAX, Ordering::Release);
        let (answered, watchdog_rx) = std::sync::mpsc::channel::<()>();
        let watchdog_runtime = Arc::clone(&runtime);
        let watchdog = std::thread::spawn(move || {
            if watchdog_rx
                .recv_timeout(IO_URING_READ_DEADLINE + Duration::from_secs(3))
                .is_err()
            {
                watchdog_runtime.hold_cqes.store(0, Ordering::Release);
            }
        });

        let before = submitted();
        let started = Instant::now();
        let owned = block_on_test(&cx, file.write_owned(&cx, vec![0xA1; PAGE], 0));
        let owned_took = started.elapsed();
        let completion = VfsWriteCompletion::new();
        let started = Instant::now();
        let second_page = u64::try_from(PAGE).expect("page size fits u64");
        let tracked = block_on_test(
            &cx,
            file.write_owned_tracked(&cx, vec![0xB2; PAGE], second_page, completion.clone()),
        );
        let tracked_took = started.elapsed();
        let _ = answered.send(());
        watchdog.join().expect("watchdog thread");
        runtime.hold_cqes.store(0, Ordering::Release);
        owned.expect("the owned write succeeds");
        tracked.expect("the tracked write succeeds");
        assert!(
            owned_took < Duration::from_secs(1) && tracked_took < Duration::from_secs(1),
            "main-file writes must not wait on a ring completion: owned {owned_took:?}, \
             tracked {tracked_took:?}"
        );
        assert_eq!(
            submitted() - before,
            0,
            "main-file writes must not be io_uring submissions"
        );
        assert_eq!(
            completion.state(),
            crate::traits::VfsWriteCompletionState::Success,
            "the tracked write's completion reports success"
        );
        file.sync(&cx, SyncFlags::NORMAL).expect("sync");
        let on_disk = std::fs::read(&path).expect("read the file back");
        assert_eq!(on_disk.len(), PAGE * 2);
        assert!(on_disk[..PAGE].iter().all(|byte| *byte == 0xA1));
        assert!(on_disk[PAGE..].iter().all(|byte| *byte == 0xB2));
    }

    #[cfg(feature = "linux-asupersync-uring")]
    #[test]
    fn test_hot_reads_route_inline_and_ring_only_files_keep_the_ring() {
        const PAGE: usize = 4096;
        let mut guard = io_uring_test_guard();
        guard.force_ring_reads = None;
        // No latency-window reset: the window is process-global, and the ring
        // tests that run after this one rely on the samples earlier tests left
        // in it (an empty window lets one slow sample disable a runtime).
        let cx = Cx::new();
        let vfs = IoUringVfs::new();
        if !vfs.is_available() {
            return;
        }
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("hot_read_routing.db");
        // Two whole pages and half of a third, so the last read runs past the
        // end of the file.
        let seeded: Vec<u8> = (0..PAGE * 2 + PAGE / 2)
            .map(|index| u8::try_from(index % 251).expect("below 251"))
            .collect();
        std::fs::write(&path, &seeded).expect("seed write");
        let (file, _) = vfs
            .open(&cx, Some(&path), open_flags_create_unlocked())
            .expect("open should succeed");
        let read = |offset: usize| {
            let mut page = vec![0xAA_u8; PAGE];
            let offset = u64::try_from(offset).expect("offset fits u64");
            let read = block_on_test(&cx, file.read(&cx, &mut page, offset)).expect("read");
            (read, page)
        };
        let expected = |offset: usize| {
            let end = (offset + PAGE).min(seeded.len());
            let mut page = vec![0_u8; PAGE];
            page[..end - offset].copy_from_slice(&seeded[offset..end]);
            (end - offset, page)
        };
        let submitted = || file.runtime.submitted_requests.load(Ordering::Relaxed);
        let canonical = file.inner.canonical_file().expect("canonical file");
        let hot = |offset: usize| {
            let mut page = vec![0xAA_u8; PAGE];
            let offset = u64::try_from(offset).expect("offset fits u64");
            file.read_hot_inline(&canonical, &mut page, offset)
                .expect("hot read")
                .map(move |read| (read, page))
        };

        // Through the whole read path: a ring-only file sends its page to the
        // ring. This is the runtime's first read, so no latency verdict can
        // have disabled the runtime before it.
        file.hot_reads.store(HOT_READS_RING_ONLY, Ordering::Relaxed);
        let before = submitted();
        assert_eq!(read(PAGE), expected(PAGE));
        assert_eq!(
            submitted() - before,
            1,
            "a ring-only file must read a whole page through the ring"
        );
        // ... and a memory-backed file does not, its tail past the end of the
        // file zero-filled as the ring path leaves it.
        file.hot_reads
            .store(HOT_READS_MEMORY_BACKED, Ordering::Relaxed);
        let before = submitted();
        assert_eq!(read(PAGE), expected(PAGE));
        assert_eq!(read(PAGE * 2), expected(PAGE * 2));
        assert_eq!(
            submitted(),
            before,
            "a hot inline read must not reach the ring"
        );

        // The routing itself, read by read, with no ring or latency state in
        // the way.
        assert_eq!(hot(PAGE), Some(expected(PAGE)));
        assert_eq!(hot(PAGE * 2), Some(expected(PAGE * 2)));
        file.hot_reads.store(HOT_READS_RING_ONLY, Ordering::Relaxed);
        assert_eq!(hot(PAGE), None, "a ring-only file reads nothing inline");
        // RWF_NOWAIT: a whole cached page inline (or nothing, where the
        // filesystem cannot say). A cached read that runs past the end of the
        // file is answered inline too, its tail zero-filled, once a second
        // NOWAIT read proves the end of the file (bd-36hu8); through the
        // whole read path it then sends nothing to the ring.
        file.hot_reads.store(HOT_READS_NOWAIT, Ordering::Relaxed);
        if let Some(page) = hot(0) {
            assert_eq!(page, expected(0));
            assert_eq!(
                hot(PAGE * 2),
                Some(expected(PAGE * 2)),
                "a cached read past the end of the file is read inline, its tail zero-filled"
            );
            let before = submitted();
            assert_eq!(read(PAGE * 2), expected(PAGE * 2));
            assert_eq!(
                submitted(),
                before,
                "a cached read past the end of the file must not reach the ring"
            );
        } else if let Some(answer) = hot(PAGE * 2) {
            // The filesystem could not answer page 0 inline (EAGAIN or
            // unsupported); whatever it answers inline must be the file's
            // bytes.
            assert_eq!(answer, expected(PAGE * 2));
        }

        // The first read probes the filesystem.
        file.hot_reads.store(HOT_READS_UNPROBED, Ordering::Relaxed);
        let first = hot(PAGE);
        let route = file.hot_reads.load(Ordering::Relaxed);
        if file_is_memory_backed(&canonical) {
            assert_eq!(route, HOT_READS_MEMORY_BACKED);
            assert_eq!(first, Some(expected(PAGE)));
        } else {
            assert!(matches!(route, HOT_READS_NOWAIT | HOT_READS_RING_ONLY));
        }
    }

    #[test]
    fn test_nowait_read_errors_split_unsupported_from_would_block() {
        for errno in [libc::EOPNOTSUPP, libc::EINVAL, libc::ENOSYS] {
            assert!(
                nowait_reads_unsupported(&io::Error::from_raw_os_error(errno)),
                "errno {errno}"
            );
        }
        for errno in [libc::EAGAIN, libc::EINTR, libc::EIO, libc::EBADF] {
            assert!(
                !nowait_reads_unsupported(&io::Error::from_raw_os_error(errno)),
                "errno {errno}"
            );
        }
    }

    /// `scripted_nowait_read`'s answer: the outcome, the buffer and each
    /// call's (offset, length).
    type ScriptedNowaitRead = (io::Result<Option<usize>>, Vec<u8>, Vec<(u64, usize)>);

    /// bd-36hu8: `read_nowait_to_end` against scripted `RWF_NOWAIT` answers,
    /// one per call (`Ok(n)` transfers `n` bytes of 0x5A, `Err(errno)`
    /// fails). Returns the outcome, the buffer (pre-filled with 0xAA, so an
    /// unwritten byte shows) and each call's (offset, length).
    fn scripted_nowait_read(
        answers: &[std::result::Result<usize, i32>],
        len: usize,
        offset: u64,
    ) -> ScriptedNowaitRead {
        let mut buf = vec![0xAA_u8; len];
        let mut calls = Vec::new();
        let mut next = answers.iter();
        let outcome = read_nowait_to_end(
            |chunk, off| {
                calls.push((off, chunk.len()));
                match next.next().expect("a scripted answer for every call") {
                    Ok(read) => {
                        chunk[..*read].fill(0x5A);
                        Ok(*read)
                    }
                    Err(errno) => Err(io::Error::from_raw_os_error(*errno)),
                }
            },
            &mut buf,
            offset,
        );
        (outcome, buf, calls)
    }

    #[test]
    fn test_nowait_read_proves_the_end_of_the_file_and_leaves_uncached_bytes_to_the_ring() {
        // The certificate shape: 157 bytes asked, the file ends after 156.
        // The second read transfers nothing, which proves the end of the
        // file: 156 bytes, the last byte zero-filled as the ring path leaves
        // it, and no ring request.
        let (outcome, buf, calls) = scripted_nowait_read(&[Ok(156), Ok(0)], 157, 4096);
        assert_eq!(outcome.expect("no error"), Some(156));
        assert!(buf[..156].iter().all(|&byte| byte == 0x5A));
        assert_eq!(
            buf[156], 0,
            "the tail past the end of the file is zero-filled"
        );
        assert_eq!(calls, vec![(4096, 157), (4096 + 156, 1)]);

        // NEGATIVE: a short transfer that stops at an uncached page. The
        // file holds bytes 100..200, so the read must go to the ring (None);
        // treating the short transfer as the end of the file would answer
        // 100 bytes and a zero-filled tail the file does not hold.
        let (outcome, _, calls) = scripted_nowait_read(&[Ok(100), Err(libc::EAGAIN)], 200, 0);
        assert_eq!(
            outcome.expect("EAGAIN is not an error"),
            None,
            "a partly cached range is the ring's to read, all of it"
        );
        assert_eq!(calls, vec![(0, 200), (100, 100)]);

        // Whole at once: one call.
        let (outcome, buf, calls) = scripted_nowait_read(&[Ok(200)], 200, 0);
        assert_eq!(outcome.expect("no error"), Some(200));
        assert!(buf.iter().all(|&byte| byte == 0x5A));
        assert_eq!(calls.len(), 1);

        // Several short transfers, then the end of the file.
        let (outcome, buf, calls) = scripted_nowait_read(&[Ok(50), Ok(50), Ok(0)], 157, 0);
        assert_eq!(outcome.expect("no error"), Some(100));
        assert!(buf[..100].iter().all(|&byte| byte == 0x5A));
        assert!(buf[100..].iter().all(|&byte| byte == 0));
        assert_eq!(calls, vec![(0, 157), (50, 107), (100, 57)]);

        // Entirely past the end of the file: nothing read, all zero.
        let (outcome, buf, _) = scripted_nowait_read(&[Ok(0)], 64, 1 << 20);
        assert_eq!(outcome.expect("no error"), Some(0));
        assert!(buf.iter().all(|&byte| byte == 0));

        // Uncached from the first byte.
        let (outcome, _, _) = scripted_nowait_read(&[Err(libc::EAGAIN)], 64, 0);
        assert_eq!(outcome.expect("EAGAIN is not an error"), None);

        // Other errors reach the caller, which keeps an unsupported
        // filesystem on the ring and sends any other failure to the ring read.
        let (outcome, _, _) = scripted_nowait_read(&[Err(libc::EOPNOTSUPP)], 64, 0);
        let error = outcome.expect_err("EOPNOTSUPP is returned");
        assert!(nowait_reads_unsupported(&error));
        let (outcome, _, _) = scripted_nowait_read(&[Ok(10), Err(libc::EIO)], 64, 0);
        assert_eq!(
            outcome.expect_err("EIO is returned").raw_os_error(),
            Some(libc::EIO)
        );
    }

    #[test]
    fn test_request_id_wrap_skips_live_requests_and_cancel_tag() {
        let mut queue = DriverQueue {
            next_request_id: IO_URING_CANCEL_TAG - 1,
            ..DriverQueue::default()
        };
        queue.live.insert(1);

        assert_eq!(queue.allocate_request_id(), IO_URING_CANCEL_TAG - 1);
        assert_eq!(queue.allocate_request_id(), 2);
        assert!(!queue.live.contains(&IO_URING_CANCEL_TAG));
    }

    #[test]
    fn test_driver_failure_quiesces_actual_kernel_poll_before_releasing_requests() {
        let _guard = io_uring_test_guard();
        let runtime = Arc::new(IoUringRuntime::new());
        assert!(runtime.is_available(), "{}", runtime.status());
        let cx = Cx::new();
        let native_cx = NativeCx::for_testing();
        let (read_fd, _write_fd) = nix::unistd::pipe().expect("create pending poll pipe");
        let file = Arc::new(File::from(read_fd));
        let (id, mut receiver) = runtime
            .enqueue_read(&cx, &native_cx, Arc::clone(&file), 0, 0)
            .expect("reserve a real request and completion permit");
        let request = runtime.queue.lock().unwrap().pending.pop_front().unwrap();
        let mut inflight = HashMap::from([(id, request)]);
        let (rescue_result, rescue_completions) = {
            let mut ring = runtime.backend().ring.as_ref().unwrap().lock().unwrap();
            // A real pending kernel operation without a userspace buffer makes
            // the old-cleanup negative safe: rescue it before any assertion.
            let entry = opcode::PollAdd::new(
                types::Fd(file.as_raw_fd()),
                u32::try_from(libc::POLLIN).unwrap(),
            )
            .build()
            .user_data(id);
            push_submission(&mut ring, &entry).expect("queue pending kernel poll");
            assert_eq!(ring.submit().expect("submit pending kernel poll"), 1);
            assert!(ring.completion().next().is_none());

            runtime.fail_driver(
                Some(&mut ring),
                &mut inflight,
                &io::Error::other("injected driver error with pending kernel poll"),
            );

            let rescue = ring.submitter().register_sync_cancel(
                Some(types::Timespec::from(Duration::from_secs(1))),
                types::CancelBuilder::any(),
            );
            // Consume rescue CQEs even when the production cleanup is broken.
            let rescued = ring
                .completion()
                .map(|entry| (entry.user_data(), entry.result()))
                .collect::<Vec<_>>();
            (rescue, rescued)
        };
        assert!(
            rescue_result.is_ok()
                || matches!(rescue_result, Err(ref error) if error.kind() == io::ErrorKind::NotFound),
            "rescue cancellation must quiesce the test operation: {rescue_result:?}"
        );
        // An empty ANY cancellation may return Ok on a supported kernel.
        // The terminal CQE is the evidence: cleanup must already have consumed
        // it, so rescue cannot expose this request still awaiting completion.
        assert!(
            !rescue_completions
                .iter()
                .any(|(user_data, _)| *user_data == id),
            "driver failure left the operation's terminal CQE for rescue: {rescue_completions:?}"
        );
        assert!(inflight.is_empty());
        assert!(!runtime.is_available());
        block_on_test(&cx, async {
            assert!(matches!(
                receiver.recv(&native_cx).await.expect("terminal poll CQE"),
                DriverCompletion::Failed(ref error) if error.kind() == io::ErrorKind::Other
            ));
        });
    }

    #[test]
    fn test_driver_failure_retains_pending_read_until_its_cancelled_cqe() {
        let _guard = io_uring_test_guard();
        let _forced_failure = ScopedAtomicFlag::enable(&FORCE_ASUPERSYNC_DRIVER_WAIT_FAIL);
        let proof = test_runtime().handle().spawn(async {
            let driver_cx = NativeCx::current().expect("runtime task should install Cx");
            let native_cx = NativeCx::for_testing();
            let cx = Cx::new();
            cx.set_native_cx(native_cx.clone());
            let runtime = Arc::new(IoUringRuntime::new());
            assert!(runtime.is_available(), "{}", runtime.status());
            let (read_fd, _write_fd) = nix::unistd::pipe().expect("create pending read pipe");
            let file = Arc::new(File::from(read_fd));
            let (id, mut receiver) = runtime
                .enqueue_read(&cx, &native_cx, Arc::clone(&file), 1, 0)
                .expect("enqueue actual buffered read");
            let mut cancel_guard = RequestCancellationGuard::new(Arc::clone(&runtime), id);
            runtime
                .ensure_driver(&driver_cx)
                .expect("start real driver");
            let deadline = Instant::now() + Duration::from_secs(5);
            loop {
                let active = runtime.queue.lock().unwrap().active;
                if !active {
                    break;
                }
                assert!(Instant::now() < deadline, "failed driver did not quiesce");
                asupersync::runtime::yield_now().await;
            }
            assert!(matches!(
                receiver.recv(&native_cx).await.expect("terminal read CQE"),
                DriverCompletion::Failed(ref error)
                    if error.kind() == io::ErrorKind::Other
                        && error.to_string().contains("forced shared io_uring driver wait failure")
            ));
            cx.checkpoint()
                .expect("driver failure must not cancel the caller");
            cancel_guard.disarm();
            assert_eq!(runtime.submitted_requests.load(Ordering::Acquire), 1);
            assert!(!runtime.is_available());
            assert!(runtime.queue.lock().unwrap().live.is_empty());
            assert!(matches!(
                runtime.enqueue_read(&cx, &native_cx, file, 1, 0),
                Err(FrankenError::Io(ref error)) if error.kind() == io::ErrorKind::Unsupported
            ));
        });
        test_runtime().block_on(proof);
    }

    #[test]
    fn test_io_uring_vfs_name_and_status() {
        let vfs = IoUringVfs::new();
        assert_eq!(vfs.name(), "io_uring");
        assert_ne!(vfs.status(), "");
        assert_eq!(vfs.is_memory(), vfs.unix.is_memory());
    }

    #[test]
    fn test_io_uring_vfs_forwards_expected_identity_open() {
        let cx = Cx::new();
        let vfs = IoUringVfs::new();
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("uring_identity.db");
        std::fs::write(&path, b"existing database bytes").expect("seed existing file");
        let identity_source = std::fs::File::open(&path).expect("open identity source");
        let expected_identity = FileIdentity::from_file(&identity_source)
            .expect("query identity")
            .expect("Unix files have stable identities");

        let requested_flags = VfsOpenFlags::MAIN_DB
            | VfsOpenFlags::READWRITE
            | VfsOpenFlags::CREATE
            | VfsOpenFlags::EXCLUSIVE;
        let (mut file, out_flags) = vfs
            .open_with_expected_identity(&cx, &path, requested_flags, expected_identity)
            .expect("matching identity should open through io_uring decorator");

        assert_eq!(
            file.file_identity().expect("wrapped identity"),
            Some(expected_identity)
        );
        assert!(!out_flags.intersects(VfsOpenFlags::CREATE | VfsOpenFlags::EXCLUSIVE));
        file.close(&cx).expect("close decorated file");
    }

    #[test]
    fn test_io_uring_vfs_forwards_reserved_identity_open() {
        let cx = Cx::new();
        let vfs = IoUringVfs::new();
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("uring_reserved.db");
        let identity_source = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(&path)
            .expect("create reservation");
        let expected_identity = FileIdentity::from_file(&identity_source)
            .expect("query identity")
            .expect("Unix files have stable identities");
        drop(identity_source);

        let requested_flags = VfsOpenFlags::MAIN_DB
            | VfsOpenFlags::READWRITE
            | VfsOpenFlags::CREATE
            | VfsOpenFlags::EXCLUSIVE;
        let (mut file, out_flags) = vfs
            .open_reserved_with_expected_identity(&cx, &path, requested_flags, expected_identity)
            .expect("matching empty reservation should open through io_uring decorator");

        assert_eq!(
            file.file_identity().expect("wrapped identity"),
            Some(expected_identity)
        );
        assert!(!out_flags.intersects(VfsOpenFlags::CREATE | VfsOpenFlags::EXCLUSIVE));
        file.close(&cx).expect("close decorated file");
    }

    #[test]
    fn test_io_uring_vfs_forwards_no_follow_path_entry_check() {
        use std::os::unix::fs::symlink;

        let cx = Cx::new();
        let vfs = IoUringVfs::new();
        let dir = tempfile::tempdir().expect("tempdir");
        let dangling = dir.path().join("dangling-wal");
        symlink(dir.path().join("missing-target"), &dangling).expect("create dangling symlink");

        assert!(
            vfs.path_entry_exists(&cx, &dangling)
                .expect("forward no-follow entry check")
        );
    }

    #[test]
    fn test_io_uring_vfs_roundtrip_write_read() {
        let _guard = io_uring_test_guard();
        let cx = Cx::new();
        let vfs = IoUringVfs::new();
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("uring_roundtrip.db");

        let (mut file, _) = vfs
            .open(&cx, Some(&path), open_flags_create_unlocked())
            .expect("open should succeed");
        block_on_test(&cx, file.write(&cx, b"hello io_uring", 0)).expect("write should succeed");

        let mut buf = [0_u8; 14];
        let n = block_on_test(&cx, file.read(&cx, &mut buf, 0)).expect("read should succeed");
        assert_eq!(n, 14);
        assert_eq!(&buf, b"hello io_uring");
        file.close(&cx).expect("close should succeed");
    }

    /// bd-w4pr1.11: read targets are pooled. A recycled buffer is longer than
    /// a later, smaller request and still holds the previous read's bytes:
    /// it must be cut to the request (or the kernel transfers past it), and a
    /// short read must still come back zero-filled past EOF.
    #[cfg(feature = "linux-asupersync-uring")]
    #[test]
    fn test_io_uring_recycled_read_buffer_is_sized_to_each_request() {
        let _guard = io_uring_test_guard();
        let cx = Cx::new();
        let vfs = IoUringVfs::new();
        assert!(vfs.is_available(), "requires io_uring: {}", vfs.status());
        // bd-dti3t: the conformal latency policy's window is process-wide.
        // With the other tests' samples in it (or only this test's first
        // write), one of the writes below could "breach" it and disable the
        // ring, so the reads went to the Unix path and the pool stayed empty.
        vfs.runtime
            .latency_policy_suspended
            .store(true, Ordering::Release);
        let dir = tempfile::tempdir().expect("tempdir");
        let (mut full, _) = vfs
            .open(
                &cx,
                Some(&dir.path().join("full.db")),
                open_flags_create_unlocked(),
            )
            .expect("open full");
        let (mut short, _) = vfs
            .open(
                &cx,
                Some(&dir.path().join("short.db")),
                open_flags_create_unlocked(),
            )
            .expect("open short");
        block_on_test(&cx, full.write(&cx, &[0xAB; 4096], 0)).expect("write full");
        block_on_test(&cx, short.write(&cx, &[0x11; 100], 0)).expect("write short");

        let mut page = [0_u8; 4096];
        let n = block_on_test(&cx, full.read(&cx, &mut page, 0)).expect("read full");
        assert_eq!(n, 4096);
        assert!(page.iter().all(|byte| *byte == 0xAB));
        assert!(
            !full.runtime.read_buffers.lock().unwrap().is_empty(),
            "a completed io_uring read must return its buffer to the pool: {}",
            full.runtime.status()
        );

        // The pooled 4096-byte buffer serves a 14-byte request: an uncut
        // buffer would let the kernel transfer 4096 bytes into a 14-byte slot.
        let mut small = [0_u8; 14];
        let n = block_on_test(&cx, full.read(&cx, &mut small, 10)).expect("small read");
        assert_eq!(n, 14);
        assert_eq!(small, [0xAB; 14]);

        let mut short_page = [0xEE_u8; 4096];
        let n = block_on_test(&cx, short.read(&cx, &mut short_page, 0)).expect("read short");
        assert_eq!(n, 100);
        assert!(short_page[..100].iter().all(|byte| *byte == 0x11));
        assert!(
            short_page[100..].iter().all(|byte| *byte == 0),
            "bytes past EOF must be zero, not a recycled buffer's stale 0xAB"
        );
        assert!(
            vfs.is_available(),
            "every read above must have gone through the ring: {}",
            vfs.status()
        );
        full.close(&cx).expect("close full");
        short.close(&cx).expect("close short");
    }

    /// bd-0oa1b keepers on the real ring. The latency window is process-wide,
    /// so the body runs in a child process of this test binary, filtered to
    /// this test alone, where no other test's samples share it. The policy is
    /// driven by ring READS: since bd-2sf0f no write uses the ring, and reads
    /// and writes share `enforce_conformal_breach_policy`.
    #[cfg(feature = "linux-asupersync-uring")]
    #[test]
    fn test_conformal_policy_spares_early_reads_and_disables_on_a_sustained_breach() {
        const CHILD_ENV: &str = "FSQLITE_BD_0OA1B_POLICY_CHILD";
        const TEST: &str = "uring::tests::test_conformal_policy_spares_early_reads_and_disables_on_a_sustained_breach";
        if std::env::var_os(CHILD_ENV).is_some() {
            conformal_policy_child_body();
            return;
        }
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([TEST, "--exact", "--test-threads=1", "--nocapture"])
            .env(CHILD_ENV, "1")
            .output()
            .expect("run the isolated conformal-policy child");
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            output.status.success() && stdout.contains("1 passed"),
            "isolated conformal-policy child failed: {}\n{stdout}\n{}",
            output.status,
            String::from_utf8_lossy(&output.stderr)
        );
    }

    #[cfg(feature = "linux-asupersync-uring")]
    fn conformal_policy_child_body() {
        let cx = Cx::new();
        let vfs = IoUringVfs::new();
        assert!(vfs.is_available(), "requires io_uring: {}", vfs.status());
        // Every read takes the ring, cached or not.
        let _ring_reads = force_ring_reads_for_test();
        reset_io_uring_latency_metrics();
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("policy.db");
        std::fs::write(&path, [0x5A_u8; 4096]).expect("seed write");
        let (mut file, _) = vfs
            .open(&cx, Some(&path), open_flags_create_unlocked())
            .expect("open");
        let mut page = [0_u8; 4096];
        let mut read = |file: &mut IoUringFile| {
            let n = block_on_test(&cx, file.read(&cx, &mut page, 0)).expect("read");
            assert_eq!(n, page.len());
        };

        // A process's first 99 ring reads cannot breach, whatever their
        // latencies: with fewer than 99 calibration scores the 99% conformal
        // bound is unbounded. On main the bound of such a window was its
        // running maximum; the CLI lost io_uring at its 58th ring write.
        for _ in 0..99 {
            read(&mut file);
        }
        let early = io_uring_latency_snapshot();
        assert_eq!(
            early.read_samples_total, 99,
            "every early read went through the ring"
        );
        assert_eq!(early.read_tail_violations_total, 0);
        assert!(
            vfs.is_available(),
            "early reads must not disable io_uring: {}",
            vfs.status()
        );

        // A sustained breach on a full window still disables it. Calibrate
        // the window at 1 ns, so that every real ring read exceeds the bound
        // until about 11 of them have entered the window; the policy needs 10
        // violations among the last 64 calibrated samples.
        for _ in 0..2_000 {
            let _ = record_io_uring_read_latency(Duration::from_nanos(1));
        }
        for violation in 1..10 {
            read(&mut file);
            assert!(
                vfs.is_available(),
                "{violation} violations are not a sustained breach: {}",
                vfs.status()
            );
        }
        read(&mut file);
        let status = vfs.status();
        assert!(
            !vfs.is_available(),
            "the tenth violation is a sustained breach: {status}"
        );
        assert!(
            status.contains(IO_URING_READ_CONFORMAL_BREACH_MSG),
            "{status}"
        );
        assert_eq!(io_uring_latency_snapshot().read_tail_violations_total, 10);
        file.close(&cx).expect("close");
    }

    #[test]
    fn test_io_uring_paths_emit_latency_or_fallback_metrics() {
        let _guard = io_uring_test_guard();
        reset_io_uring_latency_metrics();

        let cx = Cx::new();
        let vfs = IoUringVfs::new();
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("uring_metrics.db");

        let (file, _) = vfs
            .open(&cx, Some(&path), open_flags_create_unlocked())
            .expect("open should succeed");
        block_on_test(&cx, file.write(&cx, b"metrics", 0)).expect("write should succeed");

        let mut buf = [0_u8; 7];
        let _ = block_on_test(&cx, file.read(&cx, &mut buf, 0)).expect("read should succeed");

        let snapshot = io_uring_latency_snapshot();
        if vfs.is_available() {
            // bd-2sf0f: a write takes the Unix path by design, which is
            // neither a ring sample nor a fallback.
            assert_eq!(
                (
                    snapshot.write_samples_total,
                    snapshot.write_unix_fallbacks_total
                ),
                (0, 0),
                "the write path records no io_uring latency and no fallback"
            );
            assert!(
                snapshot.read_samples_total >= 1 || snapshot.read_unix_fallbacks_total >= 1,
                "read path should either record io_uring latency or fallback"
            );
        }
    }

    #[cfg(feature = "linux-asupersync-uring")]
    #[test]
    fn test_shared_ring_multiplexes_one_hundred_concurrent_reads() {
        const READ_COUNT: usize = 100;
        const READ_SIZE: usize = 4096;

        let _guard = io_uring_test_guard();
        if run_async_vfs_trace_in_subprocess() {
            return;
        }
        let trace_writer = init_async_vfs_test_tracing();
        test_runtime().block_on(async {
            let native_cx = NativeCx::current().expect("runtime block_on should install Cx");
            let cx = Cx::new();
            cx.set_native_cx(native_cx.clone());
            let vfs = IoUringVfs::new();
            assert!(
                vfs.is_available(),
                "strict multiplexing proof requires io_uring: {}",
                vfs.status()
            );

            let dir = tempfile::tempdir().expect("tempdir");
            let path = dir.path().join("shared_ring_100_reads.db");
            let mut seeded = vec![0_u8; READ_COUNT * READ_SIZE];
            for (page_index, page) in seeded.as_chunks_mut::<READ_SIZE>().0.iter_mut().enumerate() {
                page.fill(u8::try_from(page_index).expect("100 pages fit in u8"));
            }
            std::fs::write(&path, seeded).expect("synchronous seed write should succeed");
            let (file, _) = vfs
                .open(&cx, Some(&path), open_flags_create_unlocked())
                .expect("open should succeed");

            let starts_before = file.runtime.driver_starts.load(Ordering::Relaxed);
            let submitted_before = file.runtime.submitted_requests.load(Ordering::Relaxed);
            let runtime = Arc::clone(&file.runtime);
            let backing_file = file
                .inner
                .canonical_file()
                .expect("opened file must retain its canonical handle");
            let mut requests = Vec::with_capacity(READ_COUNT);
            for page_index in 0..READ_COUNT {
                let offset = u64::try_from(page_index * READ_SIZE).expect("offset fits u64");
                let (request_id, receiver) = runtime
                    .enqueue_read(
                        &cx,
                        &native_cx,
                        Arc::clone(&backing_file),
                        READ_SIZE,
                        offset,
                    )
                    .expect("read request should enqueue");
                requests.push((page_index, request_id, receiver));
            }
            runtime
                .ensure_driver(&native_cx)
                .expect("one driver should start after all reads are queued");
            for (page_index, request_id, mut receiver) in requests {
                let completion = receiver
                    .recv(&native_cx)
                    .await
                    .expect("queued read should complete");
                let DriverCompletion::Read { data, bytes_read } = completion else {
                    panic!("request {request_id} must complete as a read");
                };
                assert_eq!(bytes_read, READ_SIZE);
                assert!(
                    data.iter().all(|byte| *byte
                        == u8::try_from(page_index).expect("100 pages fit in u8"))
                );
            }

            assert_eq!(
                file.runtime.submitted_requests.load(Ordering::Relaxed) - submitted_before,
                u64::try_from(READ_COUNT).expect("read count fits u64"),
                "each page read must produce exactly one SQE"
            );
            assert_eq!(
                file.runtime.driver_starts.load(Ordering::Relaxed) - starts_before,
                1,
                "all concurrent reads must share one driver activation"
            );
            assert!(
                file.runtime
                    .largest_submission_batch
                    .load(Ordering::Relaxed)
                    >= u64::try_from(READ_COUNT).expect("read count fits u64"),
                "all one hundred reads must reach one submission queue batch"
            );
        });
        if let Some(trace_writer) = trace_writer {
            assert!(
                trace_writer.has_events(),
                "FSQLITE_ASYNC_VFS_TRACE must retain bounded JSON trace output"
            );
            assert!(
                !trace_writer.is_truncated(),
                "FSQLITE_ASYNC_VFS_TRACE must retain the complete bounded JSON trace"
            );
            assert_eq!(
                trace_writer.event_count("read_at_start"),
                READ_COUNT,
                "FSQLITE_ASYNC_VFS_TRACE must retain every read start"
            );
            assert_eq!(
                trace_writer.event_count("read_at_complete"),
                READ_COUNT,
                "FSQLITE_ASYNC_VFS_TRACE must retain every read completion"
            );
            trace_writer.flush_to_stderr();
        }
    }

    const ASYNC_VFS_TRACE_ENV: &str = "FSQLITE_ASYNC_VFS_TRACE";
    const ASYNC_VFS_TRACE_SUBPROCESS_ENV: &str = "FSQLITE_ASYNC_VFS_TRACE_SUBPROCESS";
    const SHARED_RING_TRACE_TEST: &str =
        "uring::tests::test_shared_ring_multiplexes_one_hundred_concurrent_reads";

    /// Installs the verbose JSON subscriber only in the dedicated trace child.
    ///
    /// The 100-read workload spans runtime threads, so a thread-local
    /// subscriber would omit events. The parent test therefore starts a child
    /// filtered to this one test when tracing is requested; no later test can
    /// observe this process-global subscriber.
    fn init_async_vfs_test_tracing() -> Option<BoundedTraceWriter> {
        if std::env::var_os(ASYNC_VFS_TRACE_ENV).is_none()
            || std::env::var_os(ASYNC_VFS_TRACE_SUBPROCESS_ENV).is_none()
        {
            return None;
        }

        let writer = BoundedTraceWriter::new();
        assert!(
            !tracing::dispatcher::has_been_set(),
            "the dedicated async-VFS trace process must start without a subscriber"
        );
        tracing_subscriber::registry()
            .with(
                tracing_subscriber::fmt::layer()
                    .json()
                    .with_writer(writer.clone())
                    .with_filter(tracing_subscriber::filter::filter_fn(|metadata| {
                        metadata.target() == ASYNC_VFS_TRACE_TARGET
                    })),
            )
            .try_init()
            .expect("the dedicated async-VFS trace process must install its subscriber");
        Some(writer)
    }

    /// Runs trace-enabled async-VFS work in a process that executes no other
    /// libtest test, retaining the opt-in trace contract without polluting the
    /// normal shared test binary.
    fn run_async_vfs_trace_in_subprocess() -> bool {
        if std::env::var_os(ASYNC_VFS_TRACE_ENV).is_none()
            || std::env::var_os(ASYNC_VFS_TRACE_SUBPROCESS_ENV).is_some()
        {
            return false;
        }

        let status = std::process::Command::new(
            std::env::current_exe().expect("the libtest binary path must be available"),
        )
        .arg(SHARED_RING_TRACE_TEST)
        .arg("--exact")
        .arg("--nocapture")
        .env(ASYNC_VFS_TRACE_ENV, "1")
        .env(ASYNC_VFS_TRACE_SUBPROCESS_ENV, "1")
        .status()
        .expect("the dedicated async-VFS trace process must start");

        assert!(
            status.success(),
            "the dedicated async-VFS trace process must complete successfully"
        );
        true
    }

    #[test]
    fn async_vfs_trace_opt_in_does_not_install_a_process_global_subscriber() {
        const PROBE_ENV: &str = "FSQLITE_ASYNC_VFS_TRACE_GLOBAL_SUBSCRIBER_PROBE";
        const TEST_FILTER: &str =
            "async_vfs_trace_opt_in_does_not_install_a_process_global_subscriber";

        if std::env::var_os(PROBE_ENV).is_some() {
            assert!(
                !tracing::dispatcher::has_been_set(),
                "the fresh keeper process must start without a tracing subscriber"
            );
            assert!(
                run_async_vfs_trace_in_subprocess(),
                "the trace opt-in must isolate the traced workload in a child process"
            );
            assert!(
                !tracing::dispatcher::has_been_set(),
                "the trace-enabled child must not leak a subscriber to a later parent test"
            );
            return;
        }

        let status = std::process::Command::new(
            std::env::current_exe().expect("the libtest binary path must be available"),
        )
        .arg(TEST_FILTER)
        .arg("--test-threads=1")
        .env(ASYNC_VFS_TRACE_ENV, "1")
        .env(PROBE_ENV, "1")
        .status()
        .expect("the fresh keeper process must start");

        assert!(
            status.success(),
            "the fresh keeper process must confirm the trace opt-in leaves no global subscriber"
        );
    }

    #[cfg(feature = "linux-asupersync-uring")]
    #[test]
    fn test_local_cx_cancellation_submits_async_cancel_within_five_ms() {
        let _guard = io_uring_test_guard();
        let proof = test_runtime().handle().spawn(async {
            let driver_cx = NativeCx::current().expect("runtime task should install Cx");
            let request_native_cx = NativeCx::for_testing();
            let request_cx = Cx::new();
            request_cx.set_native_cx(request_native_cx.clone());
            let runtime = Arc::new(IoUringRuntime::new());
            assert!(
                runtime.is_available(),
                "strict cancellation proof requires io_uring: {}",
                runtime.status()
            );

            let (read_fd, _write_fd) = nix::unistd::pipe().expect("pipe should open");
            let read_file = Arc::new(File::from(read_fd));
            let (request_id, mut receiver) = runtime
                .enqueue_read(&request_cx, &request_native_cx, read_file, 1, 0)
                .expect("pipe read should enqueue");
            let cancel_guard = RequestCancellationGuard::new(Arc::clone(&runtime), request_id);
            runtime
                .ensure_driver(&driver_cx)
                .expect("driver should start");

            let submit_deadline = Instant::now() + Duration::from_secs(1);
            while runtime.submitted_requests.load(Ordering::Acquire) == 0 {
                assert!(
                    Instant::now() < submit_deadline,
                    "pipe read was not submitted before deadline"
                );
                asupersync::runtime::yield_now().await;
            }

            let cancellation_started = Instant::now();
            request_cx.cancel();
            let context_cancelled_after = cancellation_started.elapsed();
            let recv_error = receiver
                .recv(&request_native_cx)
                .await
                .expect_err("cancelled request context must interrupt receive");
            assert_eq!(recv_error, oneshot::RecvError::Cancelled);
            let receiver_cancelled_after = cancellation_started.elapsed();
            drop(cancel_guard);
            let cancellation_enqueued_after = cancellation_started.elapsed();
            let queued_after = || {
                runtime.first_cancel_queued_at.get().map(|instant| {
                    instant.duration_since(cancellation_started)
                })
            };
            let submitted_after = || {
                runtime.first_cancel_submitted_at.get().map(|instant| {
                    instant.duration_since(cancellation_started)
                })
            };

            // The observer can be descheduled after the kernel has consumed
            // the cancellation. Bound observation separately, then apply the
            // unchanged latency limit to the recorded submission upper bound.
            let observation_deadline = cancellation_started + Duration::from_secs(2);
            while runtime.submitted_cancellations.load(Ordering::Acquire) == 0 {
                assert!(
                    Instant::now() < observation_deadline,
                    "IORING_OP_ASYNC_CANCEL submission was not observed within 2s: \
                     elapsed={:?} context_cancelled_after={context_cancelled_after:?} \
                     receiver_cancelled_after={receiver_cancelled_after:?} \
                     cancellation_enqueued_after={cancellation_enqueued_after:?} \
                     queue_recorded_after={:?} kernel_submission_recorded_after={:?}",
                    cancellation_started.elapsed(), queued_after(), submitted_after()
                );
                asupersync::runtime::yield_now().await;
            }
            let submission_elapsed = submitted_after()
                .expect("the submitted counter must publish its kernel-submission timestamp");
            assert!(
                submission_elapsed < Duration::from_millis(5),
                "IORING_OP_ASYNC_CANCEL submission exceeded 5ms: \
                 submitted_after={submission_elapsed:?} observed_after={:?} \
                 context_cancelled_after={context_cancelled_after:?} \
                 receiver_cancelled_after={receiver_cancelled_after:?} \
                 cancellation_enqueued_after={cancellation_enqueued_after:?} \
                 queue_recorded_after={:?} kernel_submission_recorded_after={:?}",
                cancellation_started.elapsed(), queued_after(), submitted_after()
            );
            eprintln!(
                "cancellation timing: context={context_cancelled_after:?} \
                 receiver={receiver_cancelled_after:?} guard_return={cancellation_enqueued_after:?} \
                 queued={:?} kernel_submitted={:?} observed_after={:?}",
                queued_after(), submitted_after(), cancellation_started.elapsed()
            );

            let completion_deadline = Instant::now() + Duration::from_secs(1);
            loop {
                let is_live = runtime
                    .queue
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .live
                    .contains(&request_id);
                if !is_live {
                    break;
                }
                assert!(
                    Instant::now() < completion_deadline,
                    "cancelled pipe read did not reach a terminal CQE"
                );
                asupersync::runtime::yield_now().await;
            }
        });
        test_runtime().block_on(proof);
    }

    #[cfg(feature = "linux-asupersync-uring")]
    #[test]
    fn test_cancellation_wakes_driver_before_long_poll_timeout() {
        let _guard = io_uring_test_guard();
        let proof = test_runtime().handle().spawn(async {
            let driver_cx = NativeCx::current().expect("runtime task should install Cx");
            let native_cx = NativeCx::for_testing();
            let cx = Cx::new();
            cx.set_native_cx(native_cx.clone());
            let mut runtime = IoUringRuntime::new();
            assert!(
                runtime.is_available(),
                "strict wakeup proof requires io_uring: {}",
                runtime.status()
            );
            // A one-second timeout makes an actual notification necessary to
            // meet the unchanged five-millisecond cancellation requirement.
            runtime.driver_wait = Duration::from_secs(1);
            let runtime = Arc::new(runtime);
            let (read_fd, _write_fd) = nix::unistd::pipe().expect("pipe should open");
            let (request_id, mut receiver) = runtime
                .enqueue_read(&cx, &native_cx, Arc::new(File::from(read_fd)), 1, 0)
                .expect("pipe read should enqueue");
            let cancel_guard = RequestCancellationGuard::new(Arc::clone(&runtime), request_id);
            runtime
                .ensure_driver(&driver_cx)
                .expect("driver should start");
            let wait_deadline = Instant::now() + Duration::from_secs(1);
            while !runtime.queue.lock().unwrap().waiting {
                assert!(
                    Instant::now() < wait_deadline,
                    "driver did not enter its long wait"
                );
                asupersync::runtime::yield_now().await;
            }
            assert_eq!(runtime.submitted_requests.load(Ordering::Acquire), 1);
            let started = Instant::now();
            cx.cancel();
            assert_eq!(
                receiver
                    .recv(&native_cx)
                    .await
                    .expect_err("caller cancellation must interrupt receive"),
                oneshot::RecvError::Cancelled
            );
            drop(cancel_guard);
            // Waiting for observation is distinct from the five-millisecond
            // submission requirement, including when notification is broken.
            let observation_deadline = started + Duration::from_secs(2);
            while runtime.submitted_cancellations.load(Ordering::Acquire) == 0 {
                assert!(
                    Instant::now() < observation_deadline,
                    "queue cancellation submission was not observed within 2s: {:?} \
                     queue_recorded_after={:?} kernel_submission_recorded_after={:?}",
                    started.elapsed(),
                    runtime
                        .first_cancel_queued_at
                        .get()
                        .map(|instant| instant.duration_since(started)),
                    runtime
                        .first_cancel_submitted_at
                        .get()
                        .map(|instant| instant.duration_since(started))
                );
                asupersync::runtime::yield_now().await;
            }
            let submission_elapsed = runtime
                .first_cancel_submitted_at
                .get()
                .expect("the submitted counter must publish its kernel-submission timestamp")
                .duration_since(started);
            assert!(
                submission_elapsed < Duration::from_millis(5),
                "queue notification did not wake the one-second driver wait within 5ms: \
                 submitted_after={submission_elapsed:?} observed_after={:?} \
                 queue_recorded_after={:?} driver_woken_after={:?} \
                 kernel_submission_recorded_after={:?}",
                started.elapsed(),
                runtime
                    .first_cancel_queued_at
                    .get()
                    .map(|instant| instant.duration_since(started)),
                runtime
                    .first_cancel_woken_at
                    .get()
                    .map(|instant| instant.duration_since(started)),
                runtime
                    .first_cancel_submitted_at
                    .get()
                    .map(|instant| instant.duration_since(started))
            );
            eprintln!(
                "long-poll cancellation timing: queue_recorded_after={:?} \
                 driver_woken_after={:?} kernel_submitted={submission_elapsed:?} \
                 observed_after={:?}",
                runtime
                    .first_cancel_queued_at
                    .get()
                    .map(|instant| instant.duration_since(started)),
                runtime
                    .first_cancel_woken_at
                    .get()
                    .map(|instant| instant.duration_since(started)),
                started.elapsed()
            );
            let completion_deadline = Instant::now() + Duration::from_secs(1);
            while runtime.queue.lock().unwrap().live.contains(&request_id) {
                assert!(
                    Instant::now() < completion_deadline,
                    "woken cancellation did not reach a terminal CQE"
                );
                asupersync::runtime::yield_now().await;
            }
            assert!(
                runtime.is_available(),
                "normal cancellation must not disable the backend"
            );
        });
        test_runtime().block_on(proof);
    }

    #[cfg(feature = "linux-asupersync-uring")]
    #[test]
    fn test_gh459_cancellation_wakeup_separates_queue_wake_submit_and_observe_stages() {
        let _guard = io_uring_test_guard();
        let proof = test_runtime().handle().spawn(async {
            let driver_cx = NativeCx::current().expect("runtime task should install Cx");
            let mut max_driver_to_submit = Duration::ZERO;
            let mut max_submit = Duration::ZERO;
            for iteration in 0..10_u32 {
                let native_cx = NativeCx::for_testing();
                let cx = Cx::new();
                cx.set_native_cx(native_cx.clone());
                let mut runtime = IoUringRuntime::new();
                assert!(
                    runtime.is_available(),
                    "iteration {iteration}: strict wakeup proof requires io_uring: {}",
                    runtime.status()
                );
                runtime.driver_wait = Duration::from_secs(1);
                let runtime = Arc::new(runtime);
                let (read_fd, _write_fd) = nix::unistd::pipe().expect("pipe should open");
                let (request_id, mut receiver) = runtime
                    .enqueue_read(&cx, &native_cx, Arc::new(File::from(read_fd)), 1, 0)
                    .expect("pipe read should enqueue");
                let cancel_guard = RequestCancellationGuard::new(Arc::clone(&runtime), request_id);
                runtime
                    .ensure_driver(&driver_cx)
                    .expect("driver should start");
                let wait_deadline = Instant::now() + Duration::from_secs(1);
                while !runtime.queue.lock().unwrap().waiting {
                    assert!(
                        Instant::now() < wait_deadline,
                        "iteration {iteration}: driver did not enter its long wait"
                    );
                    asupersync::runtime::yield_now().await;
                }
                let started = Instant::now();
                cx.cancel();
                assert_eq!(
                    receiver
                        .recv(&native_cx)
                        .await
                        .expect_err("caller cancellation must interrupt receive"),
                    oneshot::RecvError::Cancelled
                );
                drop(cancel_guard);
                let observation_deadline = started + Duration::from_secs(2);
                while runtime.submitted_cancellations.load(Ordering::Acquire) == 0 {
                    assert!(
                        Instant::now() < observation_deadline,
                        "iteration {iteration}: cancellation was not submitted within 2s"
                    );
                    asupersync::runtime::yield_now().await;
                }
                let observed = started.elapsed();
                let queued = *runtime
                    .first_cancel_queued_at
                    .get()
                    .expect("queue timestamp must be recorded");
                let woken = *runtime
                    .first_cancel_woken_at
                    .get()
                    .expect("poll wakeup timestamp must be recorded");
                let submitted = *runtime
                    .first_cancel_submitted_at
                    .get()
                    .expect("kernel submission timestamp must be recorded");
                assert!(
                    queued >= started && woken >= queued && submitted >= woken,
                    "iteration {iteration}: non-monotonic cancellation stage timestamps"
                );
                let submit_elapsed = submitted.duration_since(started);
                let driver_to_submit = submitted.duration_since(woken);
                assert!(
                    driver_to_submit < Duration::from_millis(5),
                    "iteration {iteration}: post-wakeup kernel submission exceeded 5ms: \
                     driver_to_submit={driver_to_submit:?} total_submit={submit_elapsed:?} \
                     observed={observed:?}"
                );
                assert!(
                    submit_elapsed < Duration::from_millis(500),
                    "iteration {iteration}: cancellation waited for the 1s long-poll timeout: \
                     submit={submit_elapsed:?}"
                );
                max_driver_to_submit = max_driver_to_submit.max(driver_to_submit);
                max_submit = max_submit.max(submit_elapsed);
                let completion_deadline = Instant::now() + Duration::from_secs(1);
                while runtime.queue.lock().unwrap().live.contains(&request_id) {
                    assert!(Instant::now() < completion_deadline);
                    asupersync::runtime::yield_now().await;
                }
                assert!(runtime.is_available());
            }
            eprintln!(
                "gh459 10-iteration cancellation wakeup summary: max_total_submit={max_submit:?} \
                 max_driver_to_submit={max_driver_to_submit:?}"
            );
        });
        test_runtime().block_on(proof);
    }

    #[test]
    fn test_disabled_runtime_records_unix_fallback_metrics() {
        let _guard = io_uring_test_guard();
        reset_io_uring_latency_metrics();

        let cx = Cx::new();
        let vfs = IoUringVfs::new();
        vfs.runtime.disable("test disable before io");
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("uring_disabled_runtime_metrics.db");

        let (file, _) = vfs
            .open(&cx, Some(&path), open_flags_create_unlocked())
            .expect("open should succeed via unix fallback");
        block_on_test(&cx, file.write(&cx, b"fallback-metrics", 0))
            .expect("write should succeed via unix path");
        let mut buf = [0_u8; 16];
        let _ = block_on_test(&cx, file.read(&cx, &mut buf, 0))
            .expect("read should succeed via unix path");

        let snapshot = io_uring_latency_snapshot();
        // bd-2sf0f: a write takes the Unix path by design, so only the read
        // is a fallback.
        assert_eq!(
            snapshot.unix_fallbacks_total, snapshot.read_unix_fallbacks_total,
            "every fallback a disabled runtime records is a read's"
        );
        assert_eq!(
            snapshot.write_unix_fallbacks_total, 0,
            "a write is never an io_uring fallback"
        );
        assert!(
            snapshot.read_unix_fallbacks_total >= 1,
            "disabled runtime should record read fallback"
        );
    }

    #[test]
    fn test_runtime_disable_is_sticky() {
        let _guard = io_uring_test_guard();
        let runtime = IoUringRuntime::new();
        assert!(!runtime.is_disabled());
        assert_eq!(runtime.disable_reason(), None);
        runtime.disable("test disable");
        assert!(runtime.is_disabled());
        assert_eq!(runtime.disable_reason(), Some("test disable"));
        assert_eq!(
            runtime.status(),
            "disabled:asupersync-shared-uring:test disable"
        );
        runtime.disable("test disable again");
        assert!(runtime.is_disabled());
        assert_eq!(runtime.disable_reason(), Some("test disable"));
    }

    #[test]
    fn test_invalid_input_errors_propagate_without_fallback_or_disable() {
        let err = FrankenError::Io(io::Error::new(
            io::ErrorKind::InvalidInput,
            "offset overflow during io_uring write",
        ));

        assert!(!should_fallback_to_unix_on_uring_error(&err));
        assert!(!should_disable_runtime_on_uring_fallback(&err));
    }

    #[test]
    fn test_conformal_breach_policy_disables_runtime() {
        let _guard = io_uring_test_guard();
        let runtime = IoUringRuntime::new();
        assert!(!runtime.is_disabled());

        enforce_conformal_breach_policy(
            &runtime,
            "read",
            Duration::from_micros(250),
            100,
            IO_URING_READ_CONFORMAL_BREACH_MSG,
        );

        assert!(runtime.is_disabled());
        assert_eq!(
            runtime.disable_reason(),
            Some(IO_URING_READ_CONFORMAL_BREACH_MSG)
        );
        assert_eq!(
            runtime.status(),
            format!("disabled:asupersync-shared-uring:{IO_URING_READ_CONFORMAL_BREACH_MSG}")
        );
    }

    #[test]
    fn test_vfs_status_snapshot_reflects_disable_reason() {
        let _guard = io_uring_test_guard();
        let vfs = IoUringVfs::new();
        let initial = vfs.status_snapshot();
        assert_eq!(initial.backend, "asupersync-shared-uring");
        assert_eq!(initial.status, initial.initial_status);
        assert_eq!(initial.disable_reason, None);

        vfs.runtime.disable("manual test disable");

        let disabled = vfs.status_snapshot();
        assert!(disabled.disabled);
        assert!(!disabled.available);
        assert_eq!(disabled.disable_reason, Some("manual test disable"));
        assert_eq!(
            disabled.status,
            "disabled:asupersync-shared-uring:manual test disable"
        );
    }

    #[cfg(feature = "linux-asupersync-uring")]
    #[test]
    fn test_temp_file_fallback_does_not_disable_runtime() {
        let _guard = io_uring_test_guard();
        reset_io_uring_latency_metrics();

        let cx = Cx::new();
        let vfs = IoUringVfs::new();
        if !vfs.is_available() {
            return;
        }

        let flags = VfsOpenFlags::TEMP_DB
            | VfsOpenFlags::CREATE
            | VfsOpenFlags::READWRITE
            | VfsOpenFlags::DELETEONCLOSE;
        let (file, _) = vfs.open(&cx, None, flags).expect("open temp file");

        block_on_test(&cx, file.write(&cx, b"temp data", 0))
            .expect("write should fall back without disabling runtime");
        let mut buf = [0_u8; 9];
        let n = block_on_test(&cx, file.read(&cx, &mut buf, 0))
            .expect("read should fall back without disabling runtime");

        assert_eq!(n, 9);
        assert_eq!(&buf, b"temp data");
        assert!(
            vfs.is_available(),
            "temp-file fallback should not disable io_uring"
        );
        assert!(!vfs.runtime.is_disabled());

        // Policy reconciliation. The assertion once read `unix_fallbacks_total >= 2`
        // because the old synchronous read/write always recorded a unix fallback for
        // temp files. Since a7e67f666 made read/write async and `block_on_test`
        // attaches a native `Cx`, a temp file with a retained canonical fd is
        // multiplexed through io_uring (3d1dc5c9d) rather than always falling back.
        // The invariant this test protects — temp-file I/O does not disable the
        // runtime — is asserted above via `vfs.is_available()` / `!runtime.is_disabled()`;
        // here we confirm the read was exercised end-to-end through the data
        // path, recording either an io_uring latency sample or a unix
        // fallback. Since bd-2sf0f a write takes the Unix path by design and
        // records neither, so the read above returning the written bytes is
        // the write's end-to-end proof.
        let snapshot = io_uring_latency_snapshot();
        assert!(
            (
                snapshot.write_samples_total,
                snapshot.write_unix_fallbacks_total
            ) == (0, 0)
                && (snapshot.read_samples_total >= 1 || snapshot.read_unix_fallbacks_total >= 1),
            "temp-file I/O should record no write sample or fallback, and a read sample or fallback"
        );
    }

    #[cfg(feature = "linux-asupersync-uring")]
    #[test]
    fn test_main_db_open_retains_canonical_fd_for_io_uring() {
        let _guard = io_uring_test_guard();
        reset_io_uring_latency_metrics();

        let cx = Cx::new();
        let vfs = IoUringVfs::new();
        if !vfs.is_available() {
            return;
        }

        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("main_db_direct_unix.db");
        let (file, _) = vfs
            .open(&cx, Some(&path), open_flags_create())
            .expect("open should succeed");

        let canonical = file
            .inner
            .canonical_file()
            .expect("main DB must retain canonical descriptor");
        let canonical_again = file
            .inner
            .canonical_file()
            .expect("canonical descriptor must remain available");
        assert!(Arc::ptr_eq(&canonical, &canonical_again));

        block_on_test(&cx, file.write(&cx, b"main-db", 0))
            .expect("write should succeed via unix path");
        let mut buf = [0_u8; 7];
        let n = block_on_test(&cx, file.read(&cx, &mut buf, 0)).expect("read should succeed");
        assert_eq!(n, 7);
        assert_eq!(&buf, b"main-db");
        assert!(
            vfs.is_available(),
            "main-db I/O should not disable runtime: {}",
            vfs.status()
        );

        // Policy reconciliation. This assertion once read `unix_fallbacks_total >= 2`
        // because the test drove the *synchronous* `VfsFile::read`/`write`, which
        // unconditionally recorded a unix fallback (see the pre-async path removed in
        // a7e67f666). When a7e67f666 made read/write async, the ops were wrapped in
        // `block_on_test`, which attaches a native `Cx`; with io_uring available and a
        // native `Cx` present, the retained canonical descriptor is multiplexed through
        // the shared io_uring ring (3d1dc5c9d) instead of falling back. Since
        // bd-2sf0f only reads ride the ring: the behavior this test proves is
        // that main-db reads ride io_uring on the canonical fd, recording io_uring
        // latency samples, not unix fallbacks, and that its writes take the Unix
        // path by design, recording neither.
        let snapshot = io_uring_latency_snapshot();
        assert!(
            snapshot.write_samples_total == 0 && snapshot.read_samples_total >= 1,
            "main-db reads should multiplex the canonical fd through io_uring and record latency \
             samples; its writes take the Unix path"
        );
    }

    #[cfg(feature = "linux-asupersync-uring")]
    #[test]
    fn test_wal_open_retains_canonical_fd_for_io_uring() {
        let _guard = io_uring_test_guard();
        reset_io_uring_latency_metrics();

        let cx = Cx::new();
        let vfs = IoUringVfs::new();
        if !vfs.is_available() {
            return;
        }

        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("main.db-wal");
        let wal_flags = VfsOpenFlags::WAL | VfsOpenFlags::CREATE | VfsOpenFlags::READWRITE;
        let (file, _) = vfs
            .open(&cx, Some(&path), wal_flags)
            .expect("open should succeed");

        let canonical = file
            .inner
            .canonical_file()
            .expect("WAL must retain canonical descriptor");
        let canonical_again = file
            .inner
            .canonical_file()
            .expect("canonical descriptor must remain available");
        assert!(Arc::ptr_eq(&canonical, &canonical_again));

        block_on_test(&cx, file.write(&cx, b"wal", 0)).expect("write should succeed via unix path");
        let mut buf = [0_u8; 3];
        let n = block_on_test(&cx, file.read(&cx, &mut buf, 0)).expect("read should succeed");
        assert_eq!(n, 3);
        assert_eq!(&buf, b"wal");
        assert!(
            vfs.is_available(),
            "skipping io_uring fd should not disable runtime"
        );

        // Policy reconciliation (see the main-db sibling test above): this assertion
        // once read `unix_fallbacks_total >= 2` back when the synchronous read/write
        // always recorded a unix fallback. Since a7e67f666 made read/write async and
        // `block_on_test` attaches a native `Cx`, the WAL's retained canonical fd is
        // multiplexed through io_uring (3d1dc5c9d) rather than falling back, so the
        // ops record io_uring latency samples.
        // bd-2sf0f: WAL-flagged files now write through the Unix pwrite path (the
        // coordinator-approved lever), so the write records no io_uring sample; the
        // read still goes through the ring on the retained canonical fd.
        let snapshot = io_uring_latency_snapshot();
        assert_eq!(
            snapshot.write_samples_total, 0,
            "a WAL write must take the pwrite path, not the ring"
        );
        assert!(
            snapshot.read_samples_total >= 1,
            "wal reads should multiplex the canonical fd through io_uring and record latency samples"
        );
    }

    #[cfg(feature = "linux-asupersync-uring")]
    #[test]
    fn test_write_abort_propagates_without_disabling_runtime_or_fallback() {
        let _guard = io_uring_test_guard();
        reset_io_uring_latency_metrics();

        let cx = Cx::new();
        let vfs = IoUringVfs::new();
        if !vfs.is_available() {
            return;
        }

        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("asupersync_abort_propagation.db");
        let (file, _) = vfs
            .open(&cx, Some(&path), open_flags_create_unlocked())
            .expect("open should succeed");

        // bd-2sf0f: writes take the Unix path, so the abort comes from the
        // caller's own cancellation, checked before any byte moves.
        cx.cancel();
        let err = block_on_test(&cx, file.write(&cx, b"abort", 0))
            .expect_err("write should propagate abort");

        assert!(matches!(err, FrankenError::Abort));
        assert_eq!(
            std::fs::metadata(&path).expect("stat").len(),
            0,
            "an aborted write moves no byte"
        );
        assert!(vfs.is_available(), "abort should not disable io_uring");
        assert!(!vfs.runtime.is_disabled());

        let snapshot = io_uring_latency_snapshot();
        assert_eq!(
            snapshot.unix_fallbacks_total, 0,
            "abort should not fall back to unix or record fallback metrics"
        );
    }

    #[cfg(feature = "linux-asupersync-uring")]
    #[test]
    fn test_read_abort_propagates_without_disabling_runtime_or_fallback() -> Result<()> {
        let _guard = io_uring_test_guard();
        reset_io_uring_latency_metrics();

        let cx = Cx::new();
        let vfs = IoUringVfs::new();
        if !vfs.is_available() {
            return Ok(());
        }

        let dir = tempfile::tempdir().map_err(FrankenError::Io)?;
        let path = dir.path().join("asupersync_read_abort_propagation.db");
        let (file, _) = vfs.open(&cx, Some(&path), open_flags_create_unlocked())?;
        reset_io_uring_latency_metrics();

        let _force_abort = ScopedAtomicFlag::enable(&FORCE_ASUPERSYNC_READ_ABORT);
        let mut buf = [0_u8; 4];
        let err = match block_on_test(&cx, file.read(&cx, &mut buf, 0)) {
            Ok(bytes) => {
                return Err(FrankenError::Io(io::Error::other(format!(
                    "read should propagate abort, read {bytes} bytes"
                ))));
            }
            Err(err) => err,
        };

        assert!(matches!(err, FrankenError::Abort));
        assert!(vfs.is_available(), "abort should not disable io_uring");
        assert!(!vfs.runtime.is_disabled());

        let snapshot = io_uring_latency_snapshot();
        assert_eq!(
            snapshot.unix_fallbacks_total, 0,
            "abort should not fall back to unix or record fallback metrics"
        );
        Ok(())
    }

    #[cfg(feature = "linux-asupersync-uring")]
    #[test]
    fn test_asupersync_init_failure_disables_backend_and_falls_back() {
        let _guard = io_uring_test_guard();
        let cx = Cx::new();
        let _force_init_fail = ScopedAtomicFlag::enable(&FORCE_ASUPERSYNC_INIT_FAIL);
        let vfs = IoUringVfs::new();
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("asupersync_forced_init_failure.db");

        let (file, _) = vfs
            .open(&cx, Some(&path), open_flags_create_unlocked())
            .expect("open should succeed via unix fallback");

        assert!(vfs.runtime.is_disabled());
        assert!(!vfs.is_available());
        let status = vfs.status_snapshot();
        assert_eq!(
            status.disable_reason,
            Some(IO_URING_ASUPERSYNC_INIT_FAILED_MSG)
        );
        assert_eq!(
            status.status,
            format!("disabled:asupersync-shared-uring:{IO_URING_ASUPERSYNC_INIT_FAILED_MSG}")
        );

        block_on_test(&cx, file.write(&cx, b"fallback", 0))
            .expect("write should succeed via unix fallback");
        let mut buf = [0_u8; 8];
        let n = block_on_test(&cx, file.read(&cx, &mut buf, 0))
            .expect("read should succeed via unix fallback");
        assert_eq!(n, 8);
        assert_eq!(&buf, b"fallback");
    }

    #[cfg(feature = "linux-asupersync-uring")]
    #[test]
    fn test_asupersync_read_error_disables_runtime_and_falls_back() {
        let _guard = io_uring_test_guard();
        let cx = Cx::new();
        let vfs = IoUringVfs::new();
        if !vfs.is_available() {
            return;
        }
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("asupersync_forced_read_failure.db");
        let (file, _) = vfs
            .open(&cx, Some(&path), open_flags_create_unlocked())
            .expect("open should succeed");

        block_on_test(&cx, file.write(&cx, b"fallback", 0)).expect("write should seed data");

        let _force_read_fail = ScopedAtomicFlag::enable(&FORCE_ASUPERSYNC_READ_FAIL);
        let mut buf = [0_u8; 8];
        let n = block_on_test(&cx, file.read(&cx, &mut buf, 0))
            .expect("read should succeed via unix fallback");

        assert_eq!(n, 8);
        assert_eq!(&buf, b"fallback");
        assert!(vfs.runtime.is_disabled());
        assert!(!vfs.is_available());
    }

    #[test]
    fn io_uring_runtime_status_clone_eq_debug() {
        let vfs = IoUringVfs::new();
        let snap = vfs.status_snapshot();
        let cloned = snap.clone();
        assert_eq!(cloned, snap);
        let dbg = format!("{snap:?}");
        assert!(dbg.contains("IoUringRuntimeStatus"));
        assert!(dbg.contains(snap.backend));
    }

    #[test]
    fn io_uring_vfs_default_equals_new() {
        let _guard = io_uring_test_guard();
        let from_new = IoUringVfs::new();
        let from_default = IoUringVfs::default();
        assert_eq!(from_new.name(), from_default.name());
        assert_eq!(from_new.status(), from_default.status());
    }

    #[test]
    fn io_uring_vfs_status_snapshot_fresh_fields() {
        let _guard = io_uring_test_guard();
        let vfs = IoUringVfs::new();
        let snap = vfs.status_snapshot();
        assert_ne!(snap.backend, "");
        assert!(!snap.disabled);
        assert!(snap.disable_reason.is_none());
        assert_ne!(snap.initial_status, "");
        assert_ne!(snap.status, "");
    }

    #[test]
    fn io_uring_vfs_status_contains_backend() {
        let vfs = IoUringVfs::new();
        let status = vfs.status();
        let snap = vfs.status_snapshot();
        assert!(status.contains(snap.backend));
    }

    /// The calling thread's kernel thread ID.
    fn current_tid() -> i32 {
        let link = std::fs::read_link("/proc/thread-self").expect("read /proc/thread-self");
        link.file_name()
            .and_then(|name| name.to_str())
            .and_then(|name| name.parse().ok())
            .expect("a numeric thread ID")
    }

    /// io-wq workers serving submissions from thread `tid` (the kernel names
    /// them `iou-wrk-<tid>`), so other tests' workers are not counted.
    fn iowq_workers_of(tid: i32) -> usize {
        let name = format!("iou-wrk-{tid}");
        std::fs::read_dir("/proc/self/task")
            .expect("list this process's threads")
            .filter_map(|entry| std::fs::read_to_string(entry.ok()?.path().join("comm")).ok())
            .filter(|comm| comm.trim_end() == name)
            .count()
    }

    /// Submit `n` opens of FIFOs that have no writer from this thread, forced
    /// to io-wq (`IOSQE_ASYNC`; inline, io_uring would open them non-blocking
    /// and succeed at once). Each open blocks its worker until a writer
    /// arrives, so the kernel starts a worker per open up to the limit.
    /// Returns the most workers this thread had while the opens were blocked;
    /// then releases and completes every open.
    fn peak_workers_behind_blocked_opens(runtime: &IoUringRuntime, n: usize) -> usize {
        use std::os::unix::ffi::OsStrExt;

        let dir = tempfile::tempdir().expect("tempdir");
        let fifos: Vec<PathBuf> = (0..n)
            .map(|i| dir.path().join(format!("fifo-{i}")))
            .collect();
        for fifo in &fifos {
            let made = std::process::Command::new("mkfifo")
                .arg(fifo)
                .status()
                .expect("run mkfifo");
            assert!(made.success(), "mkfifo {}", fifo.display());
        }
        let paths: Vec<std::ffi::CString> = fifos
            .iter()
            .map(|fifo| std::ffi::CString::new(fifo.as_os_str().as_bytes()).expect("path"))
            .collect();
        let tid = current_tid();
        let mut ring = runtime
            .backend()
            .ring
            .as_ref()
            .expect("ring")
            .lock()
            .expect("ring lock");
        for (index, path) in paths.iter().enumerate() {
            let entry = opcode::OpenAt::new(types::Fd(libc::AT_FDCWD), path.as_ptr())
                .flags(libc::O_RDONLY | libc::O_CLOEXEC)
                .build()
                .flags(io_uring::squeue::Flags::ASYNC)
                .user_data(index as u64);
            push_submission(&mut ring, &entry).expect("queue open");
        }
        assert_eq!(ring.submit().expect("submit opens"), n);
        let mut peak = 0;
        let observe_until = Instant::now() + Duration::from_millis(1500);
        while Instant::now() < observe_until {
            peak = peak.max(iowq_workers_of(tid));
            std::thread::sleep(Duration::from_millis(20));
        }
        // A non-blocking writer open succeeds once its reader is waiting
        // (ENXIO before that), so the writers retry up to a deadline instead
        // of blocking: a reader that never arrives fails the test, not hangs it.
        let writers: Vec<_> = fifos
            .into_iter()
            .map(|fifo| {
                std::thread::spawn(move || {
                    use std::os::unix::fs::OpenOptionsExt;
                    let deadline = Instant::now() + Duration::from_secs(30);
                    loop {
                        match std::fs::OpenOptions::new()
                            .write(true)
                            .custom_flags(libc::O_NONBLOCK)
                            .open(&fifo)
                        {
                            Ok(writer) => return writer,
                            Err(error) if error.raw_os_error() == Some(libc::ENXIO) => {
                                assert!(
                                    Instant::now() < deadline,
                                    "no reader for {}",
                                    fifo.display()
                                );
                                std::thread::sleep(Duration::from_millis(5));
                            }
                            Err(error) => panic!("open writer {}: {error}", fifo.display()),
                        }
                    }
                })
            })
            .collect();
        let mut completed = 0;
        let complete_by = Instant::now() + Duration::from_secs(30);
        while completed < n {
            assert!(
                Instant::now() < complete_by,
                "only {completed} of {n} opens completed"
            );
            let wait = types::Timespec::from(Duration::from_millis(100));
            match ring
                .submitter()
                .submit_with_args(1, &types::SubmitArgs::new().timespec(&wait))
            {
                Ok(_) => {}
                Err(error) if error.raw_os_error() == Some(libc::ETIME) => {}
                Err(error) => panic!("wait for an open: {error}"),
            }
            for cqe in ring.completion() {
                let fd = cqe.result();
                assert!(fd >= 0, "open {} failed: {fd}", cqe.user_data());
                // SAFETY: `fd` is the descriptor this test's own OpenAt just
                // returned; nothing else holds it.
                unsafe { libc::close(fd) };
                completed += 1;
            }
        }
        drop(ring);
        for writer in writers {
            drop(writer.join().expect("writer thread"));
        }
        // `paths` must outlive the completed opens that read them.
        drop(paths);
        peak
    }

    #[test]
    fn iowq_limits_cap_the_workers_behind_a_submitting_thread() {
        let _guard = io_uring_test_guard();
        // io-wq workers belong to the submitting thread and carry the limits
        // of the rings it used, so each measurement gets a fresh thread.
        let on_fresh_thread = |runtime: &IoUringRuntime| {
            std::thread::scope(|scope| {
                scope
                    .spawn(|| peak_workers_behind_blocked_opens(runtime, 6))
                    .join()
                    .expect("measurement thread")
            })
        };
        let capped = IoUringRuntime::with_iowq_max_workers(Some([1, 1]));
        assert!(capped.is_available(), "{}", capped.status());
        assert_eq!(capped.snapshot().iowq_max_workers, Some([1, 1]));
        let peak = on_fresh_thread(&capped);
        assert!(
            peak <= 1,
            "six blocked opens on a [1, 1] ring started {peak} workers"
        );
        // Honest counterpart: the same blocked opens on an uncapped ring
        // start several workers, so the probe does see workers.
        let uncapped = IoUringRuntime::with_iowq_max_workers(None);
        assert_eq!(uncapped.snapshot().iowq_max_workers, None);
        let peak = on_fresh_thread(&uncapped);
        assert!(
            peak > 1,
            "six blocked opens on an uncapped ring started {peak} worker(s)"
        );
    }

    #[test]
    fn set_iowq_max_workers_applies_to_rings_created_afterwards() {
        /// Stops capping even if an assertion fails, so later rings are uncapped.
        struct Uncap;
        impl Drop for Uncap {
            fn drop(&mut self) {
                set_iowq_max_workers(0, 0);
            }
        }
        let _guard = io_uring_test_guard();
        let _uncap = Uncap;
        let before = IoUringVfs::new();
        set_iowq_max_workers(2, 1);
        assert_eq!(iowq_max_workers(), Some([2, 1]));
        let capped = IoUringVfs::new();
        set_iowq_max_workers(0, 0);
        assert_eq!(iowq_max_workers(), None);
        let after = IoUringVfs::new();
        assert!(capped.is_available(), "{}", capped.status());
        assert_eq!(capped.status_snapshot().iowq_max_workers, Some([2, 1]));
        assert_eq!(
            before.status_snapshot().iowq_max_workers,
            None,
            "an earlier ring keeps its limits"
        );
        assert_eq!(after.status_snapshot().iowq_max_workers, None);
    }
}
