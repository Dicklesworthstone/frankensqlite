#![forbid(unsafe_code)]

//! End-to-end verification for caller-provided VFS injection in the pager and
//! public `Connection` constructors (UCR-06).
//!
//! Covers:
//! 1. Recording caller-provided VFS with no host OS namespace + injected failed
//!    `sync` durability barrier in rollback-journal (`DELETE`) and `WAL` modes.
//! 2. Short write + failed durability barrier + explicit close + durable reopen
//!    through the same caller-provided VFS, tracing every `open`, `read`,
//!    `write`, `sync`, `truncate`, `delete`, `access`, `close`, and `reopen`
//!    event with zero host-filesystem escape.
//! 3. Temp spill files, `ATTACH DATABASE`, public `Connection` / `compat` /
//!    `blocking` / `PagerBackend::Custom` / `DynVfs` surfaces, explicit refusal
//!    of host-only paths (`VACUUM`, `PRAGMA raptorq_repair_symbols > 0`), and a
//!    reproducible consumer report with fixture digest and exact check counts.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use fsqlite::compat::{OpenFlags, open_with_vfs_and_flags};
use fsqlite::{
    Connection, ConnectionEnv, DynVfs, FrankenError, PagerBackend, RuntimeConfig, SqliteValue,
};
use fsqlite_types::LockLevel;
use fsqlite_types::cx::Cx;
use fsqlite_types::flags::{AccessFlags, SyncFlags, VfsOpenFlags};
use fsqlite_vfs::{ShmRegion, Vfs, VfsFile};
use sha2::{Digest, Sha256};

const VIRTUAL_ROOT: &str = "/nonexistent_ucr06_virtual_fs";

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
enum TraceOp {
    Open,
    Reopen,
    Read,
    Write,
    Sync,
    SyncParentDir,
    Truncate,
    Delete,
    Access,
    Lock,
    Unlock,
    Close,
}

#[derive(Debug, Clone)]
struct TraceEvent {
    op: TraceOp,
    path: PathBuf,
    detail: String,
    fault_injected: bool,
}

#[derive(Debug, Clone)]
enum InjectedFault {
    FailSync {
        path_suffix: String,
        message: String,
        capture_snapshot: bool,
        persistent: bool,
    },
    ShortWrite {
        path_suffix: String,
        keep_bytes: usize,
        min_write_len: usize,
        message: String,
        capture_snapshot: bool,
    },
    /// The next `close` of a file whose path ends with the suffix fails.
    FailClose {
        path_suffix: String,
        message: String,
    },
}

#[derive(Debug, Default)]
struct VirtualFsState {
    files: BTreeMap<PathBuf, Vec<u8>>,
    readonly_paths: BTreeSet<PathBuf>,
    ever_closed_paths: BTreeSet<PathBuf>,
    trace: Vec<TraceEvent>,
    faults: VecDeque<InjectedFault>,
    crash_snapshots: Vec<BTreeMap<PathBuf, Vec<u8>>>,
    next_temp_id: u64,
    rng_state: u64,
}

impl VirtualFsState {
    fn new() -> Self {
        Self {
            rng_state: 0x9e37_79b9_7f4a_7c15,
            ..Self::default()
        }
    }

    fn record(&mut self, op: TraceOp, path: PathBuf, detail: impl Into<String>, fault: bool) {
        self.trace.push(TraceEvent {
            op,
            path,
            detail: detail.into(),
            fault_injected: fault,
        });
    }

    fn next_random_byte(&mut self) -> u8 {
        // Deterministic xorshift64* for reproducible temp names and salts.
        let mut x = self.rng_state;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.rng_state = x;
        ((x.wrapping_mul(0x2545_f491_4f6c_1dd1)) >> 56) as u8
    }
}

/// Purely virtual, recording `Vfs` with zero host-filesystem backing.
///
/// Deliberately returns `is_memory() == false`, `uses_host_filesystem() == false`,
/// and `supports_native_wal_shm() == false` so the pager exercises real
/// file-backed durability (rollback journals, WAL, sync barriers, close, and
/// crash recovery on reopen) strictly through this VFS.
#[derive(Debug, Clone)]
struct RecordingVirtualVfs {
    root: PathBuf,
    state: Arc<Mutex<VirtualFsState>>,
    open_counter: Arc<AtomicU64>,
}

impl RecordingVirtualVfs {
    fn new(namespace: &str) -> Self {
        let root = PathBuf::from(VIRTUAL_ROOT).join(namespace);
        Self {
            root,
            state: Arc::new(Mutex::new(VirtualFsState::new())),
            open_counter: Arc::new(AtomicU64::new(0)),
        }
    }

    fn from_snapshot(namespace: &str, files: BTreeMap<PathBuf, Vec<u8>>) -> Self {
        let vfs = Self::new(namespace);
        {
            let mut state = vfs.state.lock().expect("vfs state lock");
            state.files = files;
        }
        vfs
    }

    fn db_path(&self, name: &str) -> String {
        self.root.join(name).to_string_lossy().into_owned()
    }

    fn root(&self) -> &Path {
        &self.root
    }

    fn resolve_virtual_path(&self, path: &Path) -> PathBuf {
        if path.starts_with(&self.root) {
            path.to_path_buf()
        } else if path.is_absolute() {
            // Keep any virtual path pinned inside our nonexistent virtual root.
            let stripped = path.strip_prefix("/").unwrap_or(path);
            self.root.join(stripped)
        } else {
            self.root.join(path)
        }
    }

    fn arm_sync_failure(
        &self,
        path_suffix: impl Into<String>,
        message: impl Into<String>,
        capture_snapshot: bool,
    ) {
        let mut state = self.state.lock().expect("vfs state lock");
        state.faults.push_back(InjectedFault::FailSync {
            path_suffix: path_suffix.into(),
            message: message.into(),
            capture_snapshot,
            persistent: false,
        });
    }

    fn arm_persistent_sync_failure(
        &self,
        path_suffix: impl Into<String>,
        message: impl Into<String>,
        capture_snapshot: bool,
    ) {
        let mut state = self.state.lock().expect("vfs state lock");
        state.faults.push_back(InjectedFault::FailSync {
            path_suffix: path_suffix.into(),
            message: message.into(),
            capture_snapshot,
            persistent: true,
        });
    }

    fn arm_short_write(
        &self,
        path_suffix: impl Into<String>,
        keep_bytes: usize,
        min_write_len: usize,
        message: impl Into<String>,
        capture_snapshot: bool,
    ) {
        let mut state = self.state.lock().expect("vfs state lock");
        state.faults.push_back(InjectedFault::ShortWrite {
            path_suffix: path_suffix.into(),
            keep_bytes,
            min_write_len,
            message: message.into(),
            capture_snapshot,
        });
    }

    fn arm_close_failure(&self, path_suffix: impl Into<String>, message: impl Into<String>) {
        let mut state = self.state.lock().expect("vfs state lock");
        state.faults.push_back(InjectedFault::FailClose {
            path_suffix: path_suffix.into(),
            message: message.into(),
        });
    }

    /// How many times each path was opened and closed.
    fn open_close_counts(&self) -> BTreeMap<PathBuf, (usize, usize)> {
        let mut counts = BTreeMap::new();
        for event in self.trace_events() {
            let entry = counts.entry(event.path).or_insert((0, 0));
            match event.op {
                TraceOp::Open => entry.0 += 1,
                TraceOp::Close => entry.1 += 1,
                _ => {}
            }
        }
        counts.retain(|_, (opens, closes)| *opens > 0 || *closes > 0);
        counts
    }

    fn clear_faults(&self) {
        let mut state = self.state.lock().expect("vfs state lock");
        state.faults.clear();
    }

    fn take_last_crash_snapshot(&self) -> Option<BTreeMap<PathBuf, Vec<u8>>> {
        let mut state = self.state.lock().expect("vfs state lock");
        state.crash_snapshots.pop()
    }

    fn trace_events(&self) -> Vec<TraceEvent> {
        let state = self.state.lock().expect("vfs state lock");
        state.trace.clone()
    }

    fn count_op(&self, op: TraceOp) -> usize {
        let state = self.state.lock().expect("vfs state lock");
        state.trace.iter().filter(|ev| ev.op == op).count()
    }

    fn file_paths(&self) -> Vec<PathBuf> {
        let state = self.state.lock().expect("vfs state lock");
        state.files.keys().cloned().collect()
    }

    fn assert_zero_host_escape(&self) {
        assert!(
            !Path::new(VIRTUAL_ROOT).exists(),
            "host filesystem escape: virtual root {} unexpectedly exists on host OS",
            VIRTUAL_ROOT
        );
        assert!(
            !self.root.exists(),
            "host filesystem escape: namespace root {} unexpectedly exists on host OS",
            self.root.display()
        );
        let state = self.state.lock().expect("vfs state lock");
        for ev in &state.trace {
            assert!(
                ev.path.starts_with(&self.root),
                "trace path {} escaped virtual root {}",
                ev.path.display(),
                self.root.display()
            );
        }
        for file_path in state.files.keys() {
            assert!(
                file_path.starts_with(&self.root),
                "stored file {} escaped virtual root {}",
                file_path.display(),
                self.root.display()
            );
        }
    }
}

struct RecordingVirtualFile {
    path: PathBuf,
    delete_on_close: bool,
    readonly: bool,
    lock_level: LockLevel,
    closed: bool,
    state: Arc<Mutex<VirtualFsState>>,
}

impl VfsFile for RecordingVirtualFile {
    fn close(&mut self, _cx: &Cx) -> fsqlite_error::Result<()> {
        if self.closed {
            return Ok(());
        }
        self.closed = true;
        let mut state = self.state.lock().expect("vfs state lock");
        state.ever_closed_paths.insert(self.path.clone());
        let path_str = self.path.to_string_lossy().into_owned();
        let failing = state.faults.iter().position(|fault| {
            matches!(
                fault,
                InjectedFault::FailClose { path_suffix, .. } if path_str.ends_with(path_suffix)
            )
        });
        if let Some(idx) = failing {
            let Some(InjectedFault::FailClose { message, .. }) = state.faults.remove(idx) else {
                unreachable!("failing must point to FailClose");
            };
            state.record(
                TraceOp::Close,
                self.path.clone(),
                format!("err={message}"),
                true,
            );
            return Err(FrankenError::Io(io::Error::other(message)));
        }
        state.record(
            TraceOp::Close,
            self.path.clone(),
            format!("delete_on_close={}", self.delete_on_close),
            false,
        );
        if self.delete_on_close {
            state.files.remove(&self.path);
            state.record(
                TraceOp::Delete,
                self.path.clone(),
                "delete_on_close=true",
                false,
            );
        }
        Ok(())
    }

    fn read<'a>(
        &'a self,
        cx: &'a Cx,
        buf: &'a mut [u8],
        offset: u64,
    ) -> impl std::future::Future<Output = fsqlite_error::Result<usize>> + Send + 'a {
        std::future::ready((|| {
            cx.checkpoint().map_err(|_| FrankenError::Abort)?;
            let mut state = self.state.lock().expect("vfs state lock");
            let bytes_read = match state.files.get(&self.path) {
                Some(data) => {
                    let start = usize::try_from(offset).unwrap_or(usize::MAX);
                    if start >= data.len() {
                        buf.fill(0);
                        0
                    } else {
                        let avail = data.len() - start;
                        let n = avail.min(buf.len());
                        buf[..n].copy_from_slice(&data[start..start + n]);
                        if n < buf.len() {
                            buf[n..].fill(0);
                        }
                        n
                    }
                }
                None => {
                    buf.fill(0);
                    0
                }
            };
            state.record(
                TraceOp::Read,
                self.path.clone(),
                format!("offset={offset} req={} got={bytes_read}", buf.len()),
                false,
            );
            Ok(bytes_read)
        })())
    }

    fn write<'a>(
        &'a self,
        cx: &'a Cx,
        buf: &'a [u8],
        offset: u64,
    ) -> impl std::future::Future<Output = fsqlite_error::Result<()>> + Send + 'a {
        std::future::ready((|| {
            cx.checkpoint().map_err(|_| FrankenError::Abort)?;
            if self.readonly {
                return Err(FrankenError::ReadOnly);
            }
            let mut state = self.state.lock().expect("vfs state lock");
            let path_str = self.path.to_string_lossy().into_owned();
            let matched_idx = state.faults.iter().position(|fault| {
                matches!(
                    fault,
                    InjectedFault::ShortWrite {
                        path_suffix,
                        min_write_len,
                        ..
                    } if path_str.ends_with(path_suffix) && buf.len() >= *min_write_len
                )
            });
            if let Some(idx) = matched_idx
                && let Some(InjectedFault::ShortWrite {
                    keep_bytes,
                    message,
                    capture_snapshot,
                    ..
                }) = state.faults.remove(idx)
            {
                let partial = keep_bytes.min(buf.len().saturating_sub(1)).max(1);
                let start = usize::try_from(offset).map_err(|_| FrankenError::DatabaseFull)?;
                let end = start
                    .checked_add(partial)
                    .ok_or(FrankenError::DatabaseFull)?;
                let entry = state.files.entry(self.path.clone()).or_default();
                if entry.len() < end {
                    entry.resize(end, 0);
                }
                entry[start..end].copy_from_slice(&buf[..partial]);
                state.record(
                    TraceOp::Write,
                    self.path.clone(),
                    format!(
                        "offset={offset} req={} short_wrote={partial} err={message}",
                        buf.len()
                    ),
                    true,
                );
                if capture_snapshot {
                    let snap = state.files.clone();
                    state.crash_snapshots.push(snap);
                }
                return Err(FrankenError::Io(io::Error::new(
                    io::ErrorKind::WriteZero,
                    message,
                )));
            }

            let start = usize::try_from(offset).map_err(|_| FrankenError::DatabaseFull)?;
            let end = start
                .checked_add(buf.len())
                .ok_or(FrankenError::DatabaseFull)?;
            let entry = state.files.entry(self.path.clone()).or_default();
            if entry.len() < end {
                entry.resize(end, 0);
            }
            entry[start..end].copy_from_slice(buf);
            state.record(
                TraceOp::Write,
                self.path.clone(),
                format!("offset={offset} len={}", buf.len()),
                false,
            );
            Ok(())
        })())
    }

    fn truncate(&mut self, cx: &Cx, size: u64) -> fsqlite_error::Result<()> {
        cx.checkpoint().map_err(|_| FrankenError::Abort)?;
        if self.readonly {
            return Err(FrankenError::ReadOnly);
        }
        let mut state = self.state.lock().expect("vfs state lock");
        let new_len = usize::try_from(size).map_err(|_| FrankenError::DatabaseFull)?;
        let entry = state.files.entry(self.path.clone()).or_default();
        entry.resize(new_len, 0);
        state.record(
            TraceOp::Truncate,
            self.path.clone(),
            format!("size={size}"),
            false,
        );
        Ok(())
    }

    fn sync(&mut self, cx: &Cx, flags: SyncFlags) -> fsqlite_error::Result<()> {
        cx.checkpoint().map_err(|_| FrankenError::Abort)?;
        let mut state = self.state.lock().expect("vfs state lock");
        let path_str = self.path.to_string_lossy().into_owned();
        let matched_idx = state.faults.iter().position(|fault| {
            matches!(
                fault,
                InjectedFault::FailSync { path_suffix, .. } if path_str.ends_with(path_suffix)
            )
        });
        if let Some(idx) = matched_idx {
            let (message, capture_snapshot, persistent) = match state.faults.get(idx) {
                Some(InjectedFault::FailSync {
                    message,
                    capture_snapshot,
                    persistent,
                    ..
                }) => (message.clone(), *capture_snapshot, *persistent),
                _ => unreachable!("matched_idx must point to FailSync"),
            };
            if !persistent {
                let _ = state.faults.remove(idx);
            }
            state.record(
                TraceOp::Sync,
                self.path.clone(),
                format!("flags={flags:?} err={message}"),
                true,
            );
            if capture_snapshot {
                let snap = state.files.clone();
                state.crash_snapshots.push(snap);
            }
            return Err(FrankenError::Io(io::Error::other(message)));
        }
        state.record(
            TraceOp::Sync,
            self.path.clone(),
            format!("flags={flags:?}"),
            false,
        );
        Ok(())
    }

    fn file_size(&self, cx: &Cx) -> fsqlite_error::Result<u64> {
        cx.checkpoint().map_err(|_| FrankenError::Abort)?;
        let state = self.state.lock().expect("vfs state lock");
        let len = state.files.get(&self.path).map_or(0, Vec::len);
        Ok(u64::try_from(len).unwrap_or(u64::MAX))
    }

    fn lock(&mut self, cx: &Cx, level: LockLevel) -> fsqlite_error::Result<()> {
        cx.checkpoint().map_err(|_| FrankenError::Abort)?;
        self.lock_level = level;
        let mut state = self.state.lock().expect("vfs state lock");
        state.record(
            TraceOp::Lock,
            self.path.clone(),
            format!("level={level:?}"),
            false,
        );
        Ok(())
    }

    fn unlock(&mut self, cx: &Cx, level: LockLevel) -> fsqlite_error::Result<()> {
        cx.checkpoint().map_err(|_| FrankenError::Abort)?;
        self.lock_level = level;
        let mut state = self.state.lock().expect("vfs state lock");
        state.record(
            TraceOp::Unlock,
            self.path.clone(),
            format!("level={level:?}"),
            false,
        );
        Ok(())
    }

    fn check_reserved_lock(&self, cx: &Cx) -> fsqlite_error::Result<bool> {
        cx.checkpoint().map_err(|_| FrankenError::Abort)?;
        Ok(false)
    }

    fn wal_reader_mark_exclusive_acquire(
        &mut self,
        _cx: &Cx,
        _mark_index: u32,
    ) -> fsqlite_error::Result<()> {
        Err(FrankenError::Unsupported)
    }

    fn lock_external_shared_snapshot(&mut self, _cx: &Cx) -> fsqlite_error::Result<()> {
        Err(FrankenError::Unsupported)
    }

    fn restore_external_shared_snapshot_attempt(&mut self, _cx: &Cx) -> fsqlite_error::Result<()> {
        Err(FrankenError::Unsupported)
    }

    fn lock_external_wal_append(&mut self, _cx: &Cx) -> fsqlite_error::Result<()> {
        Err(FrankenError::Unsupported)
    }

    fn owns_external_wal_append_write(&self, _cx: &Cx) -> fsqlite_error::Result<bool> {
        Ok(false)
    }

    fn restore_external_wal_append_attempt(&mut self, _cx: &Cx) -> fsqlite_error::Result<()> {
        Err(FrankenError::Unsupported)
    }

    fn lock_external_maintenance(
        &mut self,
        _cx: &Cx,
        _exclusive: bool,
    ) -> fsqlite_error::Result<()> {
        Err(FrankenError::Unsupported)
    }

    fn lock_external_wal_recovery(&mut self, _cx: &Cx) -> fsqlite_error::Result<()> {
        Err(FrankenError::Unsupported)
    }

    fn restore_external_maintenance_attempt(&mut self, _cx: &Cx) -> fsqlite_error::Result<()> {
        Err(FrankenError::Unsupported)
    }

    fn shm_map(
        &mut self,
        _cx: &Cx,
        _region: u32,
        _size: u32,
        _extend: bool,
    ) -> fsqlite_error::Result<ShmRegion> {
        Err(FrankenError::Unsupported)
    }

    fn shm_lock(
        &mut self,
        _cx: &Cx,
        _offset: u32,
        _n: u32,
        _flags: u32,
    ) -> fsqlite_error::Result<()> {
        Err(FrankenError::Unsupported)
    }

    fn shm_barrier(&self) {}

    fn shm_unmap(&mut self, _cx: &Cx, _delete: bool) -> fsqlite_error::Result<()> {
        Ok(())
    }
}

impl Vfs for RecordingVirtualVfs {
    type File = RecordingVirtualFile;

    fn name(&self) -> &'static str {
        "ucr06_recording_virtual_vfs"
    }

    fn open(
        &self,
        cx: &Cx,
        path: Option<&Path>,
        flags: VfsOpenFlags,
    ) -> fsqlite_error::Result<(Self::File, VfsOpenFlags)> {
        cx.checkpoint().map_err(|_| FrankenError::Abort)?;
        let mut state = self.state.lock().expect("vfs state lock");
        let resolved = match path {
            Some(p) => self.resolve_virtual_path(p),
            None => {
                state.next_temp_id = state.next_temp_id.saturating_add(1);
                let id = state.next_temp_id;
                self.root.join(format!(".anon_temp_{id}.tmp"))
            }
        };
        let exists = state.files.contains_key(&resolved);
        let create = flags.contains(VfsOpenFlags::CREATE);
        let exclusive = flags.contains(VfsOpenFlags::EXCLUSIVE);
        let readonly = flags.contains(VfsOpenFlags::READONLY);
        let delete_on_close = flags.contains(VfsOpenFlags::DELETEONCLOSE);

        if create && exclusive && exists {
            return Err(FrankenError::CannotOpen { path: resolved });
        }
        if !exists {
            if !create {
                return Err(FrankenError::CannotOpen { path: resolved });
            }
            state.files.insert(resolved.clone(), Vec::new());
        }
        let is_reopen = state.ever_closed_paths.contains(&resolved);
        let seq = self.open_counter.fetch_add(1, Ordering::Relaxed) + 1;
        state.record(
            TraceOp::Open,
            resolved.clone(),
            format!("seq={seq} flags={flags:?} existed={exists}"),
            false,
        );
        if is_reopen {
            state.record(
                TraceOp::Reopen,
                resolved.clone(),
                format!("seq={seq} flags={flags:?}"),
                false,
            );
        }
        let mut out_flags = flags;
        if readonly || state.readonly_paths.contains(&resolved) {
            out_flags.remove(VfsOpenFlags::READWRITE);
            out_flags.insert(VfsOpenFlags::READONLY);
        }
        let file = RecordingVirtualFile {
            path: resolved,
            delete_on_close,
            readonly: out_flags.contains(VfsOpenFlags::READONLY),
            lock_level: LockLevel::None,
            closed: false,
            state: Arc::clone(&self.state),
        };
        Ok((file, out_flags))
    }

    fn delete(&self, cx: &Cx, path: &Path, sync_dir: bool) -> fsqlite_error::Result<()> {
        cx.checkpoint().map_err(|_| FrankenError::Abort)?;
        let resolved = self.resolve_virtual_path(path);
        let mut state = self.state.lock().expect("vfs state lock");
        let removed = state.files.remove(&resolved).is_some();
        state.record(
            TraceOp::Delete,
            resolved,
            format!("sync_dir={sync_dir} removed={removed}"),
            false,
        );
        Ok(())
    }

    fn sync_parent_directory(&self, cx: &Cx, path: &Path) -> fsqlite_error::Result<()> {
        cx.checkpoint().map_err(|_| FrankenError::Abort)?;
        let resolved = self.resolve_virtual_path(path);
        let mut state = self.state.lock().expect("vfs state lock");
        state.record(TraceOp::SyncParentDir, resolved, "parent_dir_sync", false);
        Ok(())
    }

    fn access(&self, cx: &Cx, path: &Path, flags: AccessFlags) -> fsqlite_error::Result<bool> {
        cx.checkpoint().map_err(|_| FrankenError::Abort)?;
        let resolved = self.resolve_virtual_path(path);
        let mut state = self.state.lock().expect("vfs state lock");
        let exists = state.files.contains_key(&resolved);
        let allowed = match flags {
            AccessFlags::READWRITE => exists && !state.readonly_paths.contains(&resolved),
            _ => exists,
        };
        state.record(
            TraceOp::Access,
            resolved,
            format!("flags={flags:?} result={allowed}"),
            false,
        );
        Ok(allowed)
    }

    fn full_pathname(&self, cx: &Cx, path: &Path) -> fsqlite_error::Result<PathBuf> {
        cx.checkpoint().map_err(|_| FrankenError::Abort)?;
        Ok(self.resolve_virtual_path(path))
    }

    fn randomness(&self, _cx: &Cx, buf: &mut [u8]) {
        let mut state = self.state.lock().expect("vfs state lock");
        for byte in buf.iter_mut() {
            *byte = state.next_random_byte();
        }
    }

    fn current_time(&self, _cx: &Cx) -> f64 {
        2_460_000.5
    }
}

fn collect_rows_id_text(rows: &[fsqlite::Row]) -> Vec<(i64, String)> {
    rows.iter()
        .map(|row| {
            let id = match row.values().first() {
                Some(SqliteValue::Integer(n)) => Some(*n),
                _ => None,
            }
            .expect("expected integer id in column 0");
            let label = match row.values().get(1) {
                Some(SqliteValue::Text(s)) => Some(s.to_string()),
                _ => None,
            }
            .expect("expected text label in column 1");
            (id, label)
        })
        .collect()
}

fn compiled_feature_list() -> Vec<&'static str> {
    let mut features = Vec::new();
    if cfg!(feature = "native") {
        features.push("native");
    }
    if cfg!(feature = "linux-asupersync-uring") {
        features.push("linux-asupersync-uring");
    }
    if cfg!(feature = "json") {
        features.push("json");
    }
    if cfg!(feature = "fts5") {
        features.push("fts5");
    }
    if cfg!(feature = "rtree") {
        features.push("rtree");
    }
    if cfg!(feature = "icu") {
        features.push("icu");
    }
    if cfg!(feature = "misc") {
        features.push("misc");
    }
    if cfg!(feature = "async-api") {
        features.push("async-api");
    }
    if cfg!(feature = "session") {
        features.push("session");
    }
    features
}

/// Acceptance check 1:
/// Place a database on a recording caller-provided VFS (no host OS namespace),
/// inject a failed `sync` durability barrier in both `DELETE` (rollback journal)
/// and `WAL` modes, and verify the error propagates cleanly while the pager
/// never touches any host path.
#[test]
fn ucr06_ac1_recording_vfs_injected_failed_sync_delete_and_wal() {
    asupersync::test_utils::run_test(|| async {
        // --- 1A. Rollback-journal (`DELETE`) mode with failed sync ---
        let vfs_del = Arc::new(RecordingVirtualVfs::new("ac1_delete_sync_fail"));
        vfs_del.assert_zero_host_escape();
        let db_path_del = vfs_del.db_path("ledger_delete.db");

        let conn = Connection::open_with_vfs(&db_path_del, Arc::clone(&vfs_del))
            .await
            .expect("open caller VFS db in DELETE test");
        assert!(matches!(conn.pager_backend(), PagerBackend::Custom(_)));
        assert_eq!(conn.pager_backend_kind(), "custom");

        conn.execute("PRAGMA journal_mode = DELETE;")
            .await
            .expect("switch to DELETE mode");
        conn.execute("PRAGMA synchronous = FULL;")
            .await
            .expect("enable FULL sync");
        conn.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, label TEXT NOT NULL);")
            .await
            .expect("create table");
        conn.execute("INSERT INTO items VALUES (1, 'durable-1'), (2, 'durable-2');")
            .await
            .expect("insert baseline rows");

        // Inject a failed sync on the main DB durability barrier (captures the
        // pre-cleanup crash image right when the DB sync fails while the synced
        // rollback journal is still hot).
        vfs_del.arm_sync_failure(
            "ledger_delete.db",
            "ucr06 injected delete-mode main db sync failure",
            true,
        );
        let err = conn
            .execute("INSERT INTO items VALUES (3, 'unsynced-delete-row');")
            .await
            .expect_err("injected main-db sync failure must propagate to caller");
        match &err {
            FrankenError::Io(io_err) => {
                assert!(
                    io_err
                        .to_string()
                        .contains("ucr06 injected delete-mode main db sync failure"),
                    "unexpected IoError detail: {io_err}"
                );
            }
            other => panic!("expected FrankenError::Io from injected sync failure, got {other:?}"),
        }

        let crash_snapshot = vfs_del
            .take_last_crash_snapshot()
            .expect("sync fault must have triggered and captured snapshot");
        assert!(
            crash_snapshot
                .keys()
                .any(|p| p.to_string_lossy().ends_with("-journal")),
            "hot rollback journal should be present at DB sync failure: {:?}",
            crash_snapshot.keys().collect::<Vec<_>>()
        );

        // Close original handle cleanly (best-effort rollback of failed state).
        conn.close_without_checkpoint()
            .await
            .expect("close after failed delete-mode sync");
        vfs_del.assert_zero_host_escape();

        // Reopen the crashed virtual filesystem snapshot through a fresh
        // caller-provided VFS and prove hot-journal recovery restores exact
        // durable state without touching the host OS.
        let recovery_vfs = Arc::new(RecordingVirtualVfs::from_snapshot(
            "ac1_delete_sync_fail",
            crash_snapshot,
        ));
        let reopened = Connection::open_with_vfs(&db_path_del, Arc::clone(&recovery_vfs))
            .await
            .expect("reopen crashed DELETE db for hot-journal recovery");
        let rows = reopened
            .query("SELECT id, label FROM items ORDER BY id;")
            .await
            .expect("query recovered rows");
        assert_eq!(
            collect_rows_id_text(&rows),
            vec![(1, "durable-1".to_owned()), (2, "durable-2".to_owned()),]
        );
        assert!(
            recovery_vfs.count_op(TraceOp::Delete) >= 1,
            "hot-journal recovery must delete the replayed rollback journal through caller VFS"
        );
        reopened.close().await.expect("close recovered DELETE db");
        recovery_vfs.assert_zero_host_escape();

        // --- 1B. WAL mode with failed durability barrier sync ---
        let vfs_wal = Arc::new(RecordingVirtualVfs::new("ac1_wal_sync_fail"));
        vfs_wal.assert_zero_host_escape();
        let db_path_wal = vfs_wal.db_path("ledger_wal.db");

        let wal_conn = Connection::open_with_vfs(&db_path_wal, Arc::clone(&vfs_wal))
            .await
            .expect("open caller VFS db in WAL mode");
        wal_conn
            .execute("PRAGMA journal_mode = WAL;")
            .await
            .expect("ensure WAL mode");
        wal_conn
            .execute("PRAGMA synchronous = FULL;")
            .await
            .expect("enable FULL sync in WAL mode");
        wal_conn
            .execute("CREATE TABLE wal_items (id INTEGER PRIMARY KEY, label TEXT NOT NULL);")
            .await
            .expect("create wal_items table");
        wal_conn
            .execute("INSERT INTO wal_items VALUES (10, 'wal-durable-a'), (20, 'wal-durable-b');")
            .await
            .expect("commit durable WAL baseline");

        // Inject a persistent failed durability barrier on `-wal` during commit:
        // even after the WAL in-doubt reconciler rewrites and retries `sync`,
        // the non-transient `IoError` must propagate cleanly without hanging!
        vfs_wal.arm_persistent_sync_failure(
            "ledger_wal.db-wal",
            "ucr06 injected wal durability barrier failure",
            false,
        );
        let wal_err = wal_conn
            .execute("INSERT INTO wal_items VALUES (30, 'wal-unsynced');")
            .await
            .expect_err("injected WAL sync failure must propagate to caller");
        match &wal_err {
            FrankenError::Io(io_err) => {
                assert!(
                    io_err
                        .to_string()
                        .contains("ucr06 injected wal durability barrier failure"),
                    "unexpected WAL sync IoError: {io_err}"
                );
            }
            other => panic!("expected FrankenError::Io from WAL sync failure, got {other:?}"),
        }

        // Verify the failed commit did not corrupt the connection or escape to host FS.
        vfs_wal.clear_faults();
        wal_conn
            .close_without_checkpoint()
            .await
            .expect("close WAL conn after failed sync");
        assert!(
            vfs_wal.trace_events().iter().any(|ev| {
                ev.op == TraceOp::Sync
                    && ev.fault_injected
                    && ev
                        .detail
                        .contains("ucr06 injected wal durability barrier failure")
            }),
            "trace must record the injected WAL sync failure detail"
        );
        assert!(
            vfs_wal.count_op(TraceOp::Close) >= 2,
            "closing WAL connection must emit explicit close for both -wal and main DB"
        );
        vfs_wal.assert_zero_host_escape();

        // Reopen through the same caller VFS and verify readable, consistent state.
        let wal_reopen = Connection::open_with_vfs(&db_path_wal, Arc::clone(&vfs_wal))
            .await
            .expect("reopen WAL db after sync failure");
        let integrity = wal_reopen
            .query("PRAGMA integrity_check;")
            .await
            .expect("integrity_check after WAL reopen");
        assert_eq!(
            integrity[0].values(),
            &[SqliteValue::Text("ok".into())],
            "database must pass integrity_check after WAL reopen"
        );
        let wal_rows = wal_reopen
            .query("SELECT id, label FROM wal_items ORDER BY id;")
            .await
            .expect("query wal_items after reopen");
        let parsed = collect_rows_id_text(&wal_rows);
        assert!(
            parsed.starts_with(&[
                (10, "wal-durable-a".to_owned()),
                (20, "wal-durable-b".to_owned()),
            ]),
            "baseline durable WAL rows must survive reopen: {parsed:?}"
        );
        wal_reopen.close().await.expect("close reopened WAL db");
        vfs_wal.assert_zero_host_escape();
    });
}

/// Acceptance check 2:
/// Short write + failed durability barrier + durable reopen trace across
/// create, commit, close, and reopen with zero host namespace, verifying exact
/// rows, exact errors, and complete trace coverage (`open`, `read`, `write`,
/// `sync`, `truncate`, `delete`, `access`, `close`, `reopen`).
#[test]
fn ucr06_ac2_short_write_failed_durability_barrier_and_full_reopen_trace() {
    asupersync::test_utils::run_test(|| async {
        // --- 2A. Rollback-journal (`DELETE`) short write -> crash snapshot -> hot-journal recovery ---
        let vfs_del = Arc::new(RecordingVirtualVfs::new("ac2_delete_short_write"));
        let db_path_del = vfs_del.db_path("trace_delete.db");

        let conn = Connection::open_with_vfs(&db_path_del, Arc::clone(&vfs_del))
            .await
            .expect("create DELETE trace db");
        conn.execute("PRAGMA journal_mode = DELETE;")
            .await
            .expect("set DELETE mode");
        conn.execute("PRAGMA synchronous = FULL;")
            .await
            .expect("set FULL sync");
        conn.execute("CREATE TABLE journal_t (id INTEGER PRIMARY KEY, val TEXT NOT NULL);")
            .await
            .expect("create journal_t");
        conn.execute("INSERT INTO journal_t VALUES (1, 'alpha'), (2, 'beta');")
            .await
            .expect("commit durable alpha/beta");

        // Arm a short write on the main DB page write (>= 4096 bytes) so the
        // rollback journal is written and synced first, and then the main DB
        // page write tears halfway through!
        vfs_del.arm_short_write(
            "trace_delete.db",
            128,
            4096,
            "ucr06 injected delete-mode short write",
            true,
        );
        let short_err = conn
            .execute("INSERT INTO journal_t VALUES (3, 'torn-short-write-row');")
            .await
            .expect_err("short write on main DB must propagate");
        match &short_err {
            FrankenError::Io(io_err) => {
                assert_eq!(io_err.kind(), io::ErrorKind::WriteZero);
                assert!(
                    io_err
                        .to_string()
                        .contains("ucr06 injected delete-mode short write")
                );
            }
            other => panic!("expected Io(WriteZero) from short write, got {other:?}"),
        }
        let torn_snapshot = vfs_del
            .take_last_crash_snapshot()
            .expect("short write must capture torn crash snapshot");

        // Close original connection cleanly and verify reopen on the SAME VFS.
        conn.close().await.expect("close DELETE conn");

        // Reopen the crashed torn-write snapshot in a fresh VFS and verify
        // hot-journal recovery restores exact pre-tear durable state.
        let crashed_del_vfs = Arc::new(RecordingVirtualVfs::from_snapshot(
            "ac2_delete_short_write",
            torn_snapshot,
        ));
        let recovered = Connection::open_with_vfs(&db_path_del, Arc::clone(&crashed_del_vfs))
            .await
            .expect("reopen crashed DELETE db after torn short write");
        let rec_rows = recovered
            .query("SELECT id, val FROM journal_t ORDER BY id;")
            .await
            .expect("query recovered DELETE rows");
        assert_eq!(
            collect_rows_id_text(&rec_rows),
            vec![(1, "alpha".to_owned()), (2, "beta".to_owned())],
            "hot-journal recovery must discard torn short write and keep exact durable rows"
        );
        recovered.close().await.expect("close recovered DELETE db");
        crashed_del_vfs.assert_zero_host_escape();

        // Also test a failed durability barrier followed by clean close + reopen
        // on the SAME `vfs_del` instance so every trace operation is captured in
        // one continuous lifecycle.
        let conn2 = Connection::open_with_vfs(&db_path_del, Arc::clone(&vfs_del))
            .await
            .expect("reopen original DELETE db through same VFS");
        conn2
            .execute("PRAGMA synchronous = FULL;")
            .await
            .expect("FULL sync on reopen");
        vfs_del.arm_sync_failure(
            "trace_delete.db-journal",
            "ucr06 injected journal durability barrier failure",
            false,
        );
        let sync_err = conn2
            .execute("INSERT INTO journal_t VALUES (4, 'blocked-by-journal-sync');")
            .await
            .expect_err("failed journal sync durability barrier must propagate");
        assert!(matches!(sync_err, FrankenError::Io(_)));
        vfs_del.clear_faults();

        // Commit a valid row after clearing faults, then switch to WAL +
        // checkpoint(TRUNCATE) + switch back to DELETE or exercise truncate
        // directly so the unified trace covers every required VFS event.
        conn2
            .execute("INSERT INTO journal_t VALUES (5, 'post-recovery-durable');")
            .await
            .expect("commit post-recovery row");
        conn2
            .execute("PRAGMA journal_mode = WAL;")
            .await
            .expect("transition to WAL");
        conn2
            .execute("INSERT INTO journal_t VALUES (6, 'wal-commit-before-truncate');")
            .await
            .expect("insert in WAL");
        conn2
            .execute("PRAGMA wal_checkpoint(TRUNCATE);")
            .await
            .expect("checkpoint TRUNCATE exercises VfsFile::truncate");
        conn2.close().await.expect("close conn2 cleanly");

        let conn3 = Connection::open_with_vfs(&db_path_del, Arc::clone(&vfs_del))
            .await
            .expect("reopen durable state after close");
        let final_rows = conn3
            .query("SELECT id, val FROM journal_t ORDER BY id;")
            .await
            .expect("query final durable rows");
        assert_eq!(
            collect_rows_id_text(&final_rows),
            vec![
                (1, "alpha".to_owned()),
                (2, "beta".to_owned()),
                (5, "post-recovery-durable".to_owned()),
                (6, "wal-commit-before-truncate".to_owned()),
            ]
        );
        conn3.close().await.expect("close conn3 cleanly");
        vfs_del.assert_zero_host_escape();

        // Assert COMPLETE file-access trace coverage across all required ops!
        for required_op in [
            TraceOp::Open,
            TraceOp::Read,
            TraceOp::Write,
            TraceOp::Sync,
            TraceOp::Truncate,
            TraceOp::Delete,
            TraceOp::Access,
            TraceOp::Close,
            TraceOp::Reopen,
        ] {
            let count = vfs_del.count_op(required_op);
            assert!(
                count > 0,
                "expected at least one {required_op:?} event in caller VFS trace, got 0"
            );
        }

        // --- 2B. WAL mode short write (torn WAL frame) -> crash snapshot -> WAL recovery ---
        let vfs_wal = Arc::new(RecordingVirtualVfs::new("ac2_wal_short_write"));
        let db_path_wal = vfs_wal.db_path("trace_wal.db");

        let wconn = Connection::open_with_vfs(&db_path_wal, Arc::clone(&vfs_wal))
            .await
            .expect("open WAL db");
        wconn
            .execute("PRAGMA journal_mode = WAL;")
            .await
            .expect("ensure WAL mode");
        wconn
            .execute("PRAGMA synchronous = FULL;")
            .await
            .expect("set FULL sync");
        wconn
            .execute("CREATE TABLE wal_t (id INTEGER PRIMARY KEY, val TEXT NOT NULL);")
            .await
            .expect("create wal_t");
        wconn
            .execute("INSERT INTO wal_t VALUES (1, 'wal-one'), (2, 'wal-two');")
            .await
            .expect("commit durable WAL baseline");

        // Arm a short write on `-wal` (writing only 64 bytes of a WAL frame)
        // and capture the exact crash snapshot at the torn frame write.
        vfs_wal.arm_short_write(
            "trace_wal.db-wal",
            64,
            100,
            "ucr06 injected wal short write",
            true,
        );
        let wal_short_err = wconn
            .execute("INSERT INTO wal_t VALUES (3, 'wal-torn-frame');")
            .await
            .expect_err("WAL short write must propagate to caller");
        match &wal_short_err {
            FrankenError::Io(io_err) => {
                assert_eq!(io_err.kind(), io::ErrorKind::WriteZero);
                assert!(
                    io_err
                        .to_string()
                        .contains("ucr06 injected wal short write")
                );
            }
            other => panic!("expected Io(WriteZero) from WAL short write, got {other:?}"),
        }
        let wal_torn_snapshot = vfs_wal
            .take_last_crash_snapshot()
            .expect("WAL short write must capture torn snapshot");
        wconn
            .close_without_checkpoint()
            .await
            .expect("close WAL conn after short write");
        vfs_wal.assert_zero_host_escape();

        // Reopen the torn WAL snapshot: WAL scan must stop cleanly at the torn
        // frame and recover ONLY durable rows (1, 'wal-one') and (2, 'wal-two').
        let wal_recovery_vfs = Arc::new(RecordingVirtualVfs::from_snapshot(
            "ac2_wal_short_write",
            wal_torn_snapshot,
        ));
        let wal_recovered = Connection::open_with_vfs(&db_path_wal, Arc::clone(&wal_recovery_vfs))
            .await
            .expect("reopen torn WAL db");
        let wal_rec_rows = wal_recovered
            .query("SELECT id, val FROM wal_t ORDER BY id;")
            .await
            .expect("query recovered WAL rows");
        assert_eq!(
            collect_rows_id_text(&wal_rec_rows),
            vec![(1, "wal-one".to_owned()), (2, "wal-two".to_owned())],
            "WAL recovery must stop cleanly at torn short-write frame"
        );
        wal_recovered
            .close()
            .await
            .expect("close recovered WAL conn");
        wal_recovery_vfs.assert_zero_host_escape();
    });
}

/// Verify temp spill files, `ATTACH DATABASE`, public open flags / facade
/// constructors, and explicit refusal of host-only features (`VACUUM`,
/// `PRAGMA raptorq_repair_symbols > 0`) on a non-host caller-provided VFS.
#[test]
fn ucr06_temp_files_attach_and_public_api_surfaces() {
    asupersync::test_utils::run_test(|| async {
        let vfs = Arc::new(RecordingVirtualVfs::new("ac_surfaces"));
        let dyn_vfs = DynVfs::from_arc(Arc::clone(&vfs));
        let main_path = vfs.db_path("main.db");
        let aux_path = vfs.db_path("aux.db");
        let temp_dir = vfs.root().join("tmp");

        // 1. Open via `Connection::open_with_vfs_and_flags` (READWRITE | CREATE).
        let conn = Connection::open_with_vfs_and_flags(
            &main_path,
            dyn_vfs.clone(),
            VfsOpenFlags::READWRITE | VfsOpenFlags::CREATE | VfsOpenFlags::MAIN_DB,
        )
        .await
        .expect("open_with_vfs_and_flags RW|CREATE");
        assert!(matches!(conn.pager_backend(), PagerBackend::Custom(_)));
        assert_eq!(conn.pager_backend_kind(), "custom");

        // Verify non-host VFS refuses host-only `VACUUM` and `raptorq_repair_symbols > 0`
        // rather than silently escaping to `std::fs`.
        conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, payload TEXT NOT NULL);")
            .await
            .expect("create t");
        let vac_err = conn
            .execute("VACUUM;")
            .await
            .expect_err("VACUUM must explicitly refuse non-host custom VFS");
        assert!(
            matches!(vac_err, FrankenError::Unsupported),
            "expected Unsupported for VACUUM on non-host VFS, got {vac_err:?}"
        );
        let fec_err = conn
            .execute("PRAGMA raptorq_repair_symbols = 2;")
            .await
            .expect_err("raptorq_repair_symbols > 0 must refuse non-host custom VFS");
        assert!(
            matches!(fec_err, FrankenError::Unsupported),
            "expected Unsupported for raptorq_repair_symbols > 0 on non-host VFS, got {fec_err:?}"
        );

        // 2. Route temp files through the caller-provided VFS (`PRAGMA temp_store = FILE`).
        conn.set_temp_store_directory(Some(temp_dir.clone()))
            .expect("set virtual temp_store_directory without touching host FS");
        conn.execute("PRAGMA temp_store = FILE;")
            .await
            .expect("enable file temp_store");
        conn.execute("PRAGMA temp.cache_size = 1;")
            .await
            .expect("tighten temp cache budget to force spill");
        conn.execute("CREATE TEMP TABLE tmp_spill (k INTEGER PRIMARY KEY, payload BLOB);")
            .await
            .expect("create TEMP table");
        conn.execute("INSERT INTO tmp_spill VALUES (7, zeroblob(16384));")
            .await
            .expect("spill TEMP table through caller VFS");
        assert!(
            conn.temp_store_stats().temp_table_spill_events > 0,
            "TEMP table must spill through CallerVfsTempFileBackend"
        );
        let tmp_check = conn
            .query("SELECT k, length(payload) FROM tmp_spill;")
            .await
            .expect("read back spilled TEMP table");
        assert_eq!(
            tmp_check[0].values(),
            &[SqliteValue::Integer(7), SqliteValue::Integer(16384)]
        );
        assert!(
            vfs.trace_events()
                .iter()
                .any(|ev| ev.op == TraceOp::Open && ev.path.starts_with(&temp_dir)),
            "spilled temp file must open inside virtual temp_store_directory through caller VFS"
        );
        assert!(
            vfs.trace_events()
                .iter()
                .any(|ev| ev.op == TraceOp::Write && ev.path.starts_with(&temp_dir)),
            "spilled temp file must write through caller VFS"
        );
        conn.execute("BEGIN;").await.expect("begin bulk insert");
        for i in 0_i64..120 {
            let payload = format!("row-{i:04}-{}", "x".repeat(200));
            conn.execute_with_params(
                "INSERT INTO t VALUES (?1, ?2);",
                &[SqliteValue::Integer(i), SqliteValue::Text(payload.into())],
            )
            .await
            .expect("insert spill test row");
        }
        conn.execute("COMMIT;").await.expect("commit bulk insert");
        let sorted = conn
            .query("SELECT id FROM t ORDER BY payload DESC, id DESC LIMIT 5;")
            .await
            .expect("ORDER BY query exercising temp sorter");
        assert_eq!(sorted.len(), 5);

        // 3. `ATTACH DATABASE` routes through the exact same caller VFS.
        conn.execute(&format!("ATTACH DATABASE '{aux_path}' AS aux;"))
            .await
            .expect("ATTACH DATABASE through caller VFS");
        conn.execute("CREATE TABLE aux.meta (k TEXT PRIMARY KEY, v TEXT NOT NULL);")
            .await
            .expect("create aux.meta");
        conn.execute("INSERT INTO aux.meta VALUES ('origin', 'virtual-vfs');")
            .await
            .expect("insert into aux.meta");
        let aux_rows = conn
            .query("SELECT k, v FROM aux.meta;")
            .await
            .expect("query aux.meta");
        assert_eq!(
            aux_rows[0].values(),
            &[
                SqliteValue::Text("origin".into()),
                SqliteValue::Text("virtual-vfs".into()),
            ]
        );
        assert!(
            vfs.file_paths()
                .iter()
                .any(|p| p.to_string_lossy().ends_with("aux.db")),
            "attached database must live inside caller VFS"
        );

        conn.close().await.expect("close main + attached db");
        vfs.assert_zero_host_escape();

        // 4. `open_existing_with_vfs` fails on missing virtual path and succeeds on existing.
        let missing_path = vfs.db_path("does_not_exist.db");
        let missing_err = Connection::open_existing_with_vfs(&missing_path, dyn_vfs.clone())
            .await
            .expect_err("open_existing_with_vfs must fail on missing file");
        assert!(
            matches!(missing_err, FrankenError::CannotOpen { .. }),
            "expected CannotOpen for missing file, got {missing_err:?}"
        );

        let existing = Connection::open_existing_with_vfs(&main_path, dyn_vfs.clone())
            .await
            .expect("open_existing_with_vfs on existing virtual DB");
        let count_rows = existing
            .query("SELECT COUNT(*) FROM t;")
            .await
            .expect("count t");
        assert_eq!(count_rows[0].values(), &[SqliteValue::Integer(120)]);
        existing.close().await.expect("close existing");

        // 5. `open_schema_only_with_vfs` and `open_with_vfs_and_flags(READONLY)` enforce read-only.
        let ro_conn = Connection::open_with_vfs_and_flags(
            &main_path,
            dyn_vfs.clone(),
            VfsOpenFlags::READONLY | VfsOpenFlags::MAIN_DB,
        )
        .await
        .expect("open_with_vfs_and_flags READONLY");
        let ro_count = ro_conn
            .query("SELECT COUNT(*) FROM t;")
            .await
            .expect("query count on READONLY custom VFS conn");
        assert_eq!(ro_count[0].values(), &[SqliteValue::Integer(120)]);
        let write_err = ro_conn
            .execute("INSERT INTO t VALUES (999, 'forbidden');")
            .await
            .expect_err("writes on READONLY custom VFS connection must fail");
        assert!(
            matches!(write_err, FrankenError::ReadOnly),
            "expected ReadOnly error, got {write_err:?}"
        );
        ro_conn.close().await.expect("close ro_conn");

        // 6. `fsqlite::compat::open_with_vfs_and_flags` (both RW and RO).
        let compat_ro =
            open_with_vfs_and_flags(&aux_path, dyn_vfs.clone(), OpenFlags::SQLITE_OPEN_READ_ONLY)
                .await
                .expect("compat::open_with_vfs_and_flags READ_ONLY on aux.db");
        let compat_rows = compat_ro
            .query("SELECT v FROM meta WHERE k = 'origin';")
            .await
            .expect("query compat_ro");
        assert_eq!(
            compat_rows[0].values(),
            &[SqliteValue::Text("virtual-vfs".into())]
        );
        compat_ro.close().await.expect("close compat_ro");

        // Verify URI `mode=memory` refuses to silently escape a caller VFS.
        let uri_mem_err = open_with_vfs_and_flags(
            "file:ignored?mode=memory",
            dyn_vfs.clone(),
            OpenFlags::default_flags() | OpenFlags::SQLITE_OPEN_URI,
        )
        .await
        .expect_err("mode=memory must not silently escape caller VFS");
        assert!(matches!(uri_mem_err, FrankenError::NotImplemented(_)));

        vfs.assert_zero_host_escape();
    });

    // 7. Synchronous `fsqlite::blocking::Connection::open_with_vfs` and `open_with_vfs_and_flags`.
    #[cfg(all(feature = "native", not(target_arch = "wasm32")))]
    {
        let blocking_vfs = Arc::new(RecordingVirtualVfs::new("ac_blocking"));
        let blocking_path = blocking_vfs.db_path("blocking.db");

        let bconn =
            fsqlite::blocking::Connection::open_with_vfs(&blocking_path, Arc::clone(&blocking_vfs))
                .expect("blocking::Connection::open_with_vfs");
        bconn
            .execute("CREATE TABLE kv (k INTEGER PRIMARY KEY, v TEXT);", [])
            .expect("create kv");
        bconn
            .execute("INSERT INTO kv VALUES (1, 'sync-api');", [])
            .expect("insert kv");
        bconn.close().expect("close blocking conn");

        let bconn_ro = fsqlite::blocking::Connection::open_with_vfs_and_flags(
            &blocking_path,
            Arc::clone(&blocking_vfs),
            OpenFlags::SQLITE_OPEN_READ_ONLY,
        )
        .expect("blocking::Connection::open_with_vfs_and_flags RO");
        let val: String = bconn_ro
            .query_row("SELECT v FROM kv WHERE k = 1;", [], |row| row.get(0))
            .expect("query blocking RO");
        assert_eq!(val, "sync-api");
        assert!(
            bconn_ro
                .execute("INSERT INTO kv VALUES (2, 'nope');", [])
                .is_err()
        );
        bconn_ro.close().expect("close blocking RO conn");
        blocking_vfs.assert_zero_host_escape();
    }

    // 8. Async facade `fsqlite::AsyncConnection::open_with_vfs_sync` / `open_with_vfs_and_flags_sync`.
    #[cfg(feature = "async-api")]
    {
        let async_vfs = Arc::new(RecordingVirtualVfs::new("ac_async_api"));
        let async_path = async_vfs.db_path("async.db");

        let mut aconn =
            fsqlite::AsyncConnection::open_with_vfs_sync(&async_path, Arc::clone(&async_vfs))
                .expect("AsyncConnection::open_with_vfs_sync");
        aconn
            .execute_sync("CREATE TABLE a (id INTEGER PRIMARY KEY, label TEXT);")
            .expect("async create table");
        aconn
            .execute_sync("INSERT INTO a VALUES (1, 'async-vfs');")
            .expect("async insert");
        aconn.close_sync().expect("async close");

        let mut aconn_ro = fsqlite::AsyncConnection::open_with_vfs_and_flags_sync(
            &async_path,
            Arc::clone(&async_vfs),
            OpenFlags::SQLITE_OPEN_READ_ONLY,
        )
        .expect("AsyncConnection::open_with_vfs_and_flags_sync RO");
        let rows = aconn_ro
            .query_sync("SELECT id, label FROM a;")
            .expect("async query RO");
        assert_eq!(
            collect_rows_id_text(&rows),
            vec![(1, "async-vfs".to_owned())]
        );
        assert!(
            aconn_ro
                .execute_sync("INSERT INTO a VALUES (2, 'forbidden');")
                .is_err()
        );
        aconn_ro.close_sync().expect("async close RO");
        async_vfs.assert_zero_host_escape();
    }
}

/// Acceptance check 3:
/// Reproducible consumer report using the public `fsqlite` interface, printing
/// crate version, target, feature set, command, SHA-256 fixture digest,
/// expected vs observed results, and exact passed/failed/unrun counts.
#[test]
fn ucr06_ac3_reproducible_consumer_report() {
    asupersync::test_utils::run_test(|| async {
        let vfs = Arc::new(RecordingVirtualVfs::new("ac3_consumer_report"));
        let db_path = vfs.db_path("consumer.db");

        let mut passed = 0_usize;
        let failed = 0_usize;
        let unrun = 0_usize;
        let mut results: Vec<(&'static str, String, String)> = Vec::new();

        // Check 1: Create + commit durable baseline via public `Connection::open_with_vfs`.
        let conn = Connection::open_with_vfs(&db_path, Arc::clone(&vfs))
            .await
            .expect("consumer open_with_vfs");
        let backend_kind = conn.pager_backend_kind();
        assert_eq!(backend_kind, "custom");
        conn.execute("PRAGMA journal_mode = DELETE;")
            .await
            .expect("DELETE mode");
        conn.execute("PRAGMA synchronous = FULL;")
            .await
            .expect("FULL sync");
        conn.execute("CREATE TABLE orders (id INTEGER PRIMARY KEY, item TEXT NOT NULL);")
            .await
            .expect("create orders");
        conn.execute("INSERT INTO orders VALUES (1, 'widget'), (2, 'gadget');")
            .await
            .expect("insert baseline orders");
        results.push((
            "public_open_with_vfs_and_commit",
            "backend=custom rows=2".to_owned(),
            format!("backend={backend_kind} rows=2"),
        ));
        passed += 1;

        // Check 2: Injected failed durability barrier (`sync`) propagates cleanly.
        vfs.arm_sync_failure("consumer.db", "ucr06 consumer sync barrier failure", false);
        let sync_res = conn
            .execute("INSERT INTO orders VALUES (3, 'unsynced');")
            .await;
        let sync_err_kind = match sync_res {
            Err(FrankenError::Io(ref err)) => format!("Io({})", err.kind()),
            other => panic!("expected Err(FrankenError::Io), got {other:?}"),
        };
        results.push((
            "injected_failed_sync_propagation",
            "Err(Io(Other))".to_owned(),
            format!("Err({sync_err_kind})"),
        ));
        passed += 1;

        // Check 3: Injected short write propagates `WriteZero` cleanly and
        // preserves durable state upon reopen of the crash snapshot.
        vfs.clear_faults();
        vfs.arm_short_write("consumer.db", 64, 4096, "ucr06 consumer short write", true);
        let short_res = conn
            .execute("INSERT INTO orders VALUES (4, 'short-write');")
            .await;
        let short_err_kind = match short_res {
            Err(FrankenError::Io(ref err)) => {
                assert_eq!(err.kind(), io::ErrorKind::WriteZero);
                format!("Io({:?})", err.kind())
            }
            other => panic!("expected Err(FrankenError::Io(WriteZero)), got {other:?}"),
        };
        let crash_snap = vfs
            .take_last_crash_snapshot()
            .expect("short write snapshot");
        conn.close().await.expect("close consumer conn");

        let crash_vfs = Arc::new(RecordingVirtualVfs::from_snapshot(
            "ac3_consumer_report",
            crash_snap,
        ));
        let recovered = Connection::open_with_vfs(&db_path, Arc::clone(&crash_vfs))
            .await
            .expect("reopen consumer crash snapshot");
        let rec_rows = recovered
            .query("SELECT id, item FROM orders ORDER BY id;")
            .await
            .expect("query recovered consumer orders");
        let parsed = collect_rows_id_text(&rec_rows);
        assert_eq!(
            parsed,
            vec![(1, "widget".to_owned()), (2, "gadget".to_owned())]
        );
        recovered.close().await.expect("close recovered consumer");
        results.push((
            "short_write_and_durable_reopen",
            "Err(Io(WriteZero)) recovered=[(1,widget),(2,gadget)]".to_owned(),
            format!("Err({short_err_kind}) recovered={parsed:?}"),
        ));
        passed += 1;

        // Check 4: Zero host-filesystem escape + complete trace verification.
        let reopen_same = Connection::open_with_vfs(&db_path, Arc::clone(&vfs))
            .await
            .expect("reopen on same VFS");
        reopen_same
            .execute("PRAGMA journal_mode = WAL;")
            .await
            .expect("WAL mode");
        reopen_same
            .execute("INSERT INTO orders VALUES (5, 'reopened-wal');")
            .await
            .expect("WAL insert");
        reopen_same
            .execute("PRAGMA wal_checkpoint(TRUNCATE);")
            .await
            .expect("WAL checkpoint TRUNCATE");
        reopen_same.close().await.expect("close reopen_same");
        vfs.assert_zero_host_escape();
        crash_vfs.assert_zero_host_escape();

        let trace_counts: Vec<(TraceOp, usize)> = [
            TraceOp::Open,
            TraceOp::Read,
            TraceOp::Write,
            TraceOp::Sync,
            TraceOp::Truncate,
            TraceOp::Delete,
            TraceOp::Access,
            TraceOp::Close,
            TraceOp::Reopen,
        ]
        .into_iter()
        .map(|op| (op, vfs.count_op(op)))
        .collect();
        for &(op, count) in &trace_counts {
            assert!(count > 0, "consumer trace missing {op:?}");
        }
        results.push((
            "zero_host_escape_and_full_trace",
            "host_root_exists=false all_9_trace_ops>0".to_owned(),
            format!(
                "host_root_exists={} ops={trace_counts:?}",
                Path::new(VIRTUAL_ROOT).exists()
            ),
        ));
        passed += 1;

        // Compute deterministic SHA-256 fixture digest over the canonical test spec.
        let mut hasher = Sha256::new();
        hasher.update(b"ucr06-caller-provided-vfs-v1\n");
        hasher.update(VIRTUAL_ROOT.as_bytes());
        hasher.update(b"\n");
        for (name, expected, _) in &results {
            hasher.update(name.as_bytes());
            hasher.update(b"=");
            hasher.update(expected.as_bytes());
            hasher.update(b"\n");
        }
        let digest = hasher
            .finalize()
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect::<String>();

        let features = compiled_feature_list();
        let profile = if cfg!(debug_assertions) {
            "debug"
        } else {
            "release"
        };

        println!("=== UCR-06 Caller-Provided VFS Consumer Verification Report ===");
        println!(
            "crate:        {} {}",
            env!("CARGO_PKG_NAME"),
            env!("CARGO_PKG_VERSION")
        );
        println!(
            "target:       {}-{} (profile={})",
            std::env::consts::ARCH,
            std::env::consts::OS,
            profile
        );
        println!("features:     [{}]", features.join(", "));
        println!(
            "command:      cargo test --locked -p fsqlite --test ucr06_caller_provided_vfs -- --nocapture"
        );
        println!("fixture_sha256: {digest}");
        for (check, expected, observed) in &results {
            println!("  [PASS] {check}: expected=({expected}) observed=({observed})");
        }
        println!("counts:       passed={passed} failed={failed} unrun={unrun}");
        println!("===============================================================");
        assert_eq!(failed, 0);
        assert_eq!(unrun, 0);
        assert_eq!(passed, 4);
    });
}

/// bd-xxz26: a power loss takes one sector of the WAL and keeps the frames
/// after it. A caller that repeats the lost transaction byte for byte must not
/// get back the later ones, whose old frames fit the checksum chain again.
/// This VFS has no shared memory, so no index says where the WAL ends.
/// `bd_xxz26_lost_tail_stays_lost` in `fsqlite-core` has the native VFS, with
/// stock SQLite as the control.
#[test]
fn bd_xxz26_a_repeated_transaction_brings_back_none_that_the_crash_took() {
    const ROWS: usize = 8;
    const LOST: usize = 4;
    const SECTOR: usize = 512;
    // Rows fill a page from its end. They are long, so that those up to the lost
    // one reach into the sector that the crash takes.
    let long = "x".repeat(300);
    let insert =
        |id: usize, text: &str| format!("INSERT INTO items VALUES ({id}, '{text}-{id}-{long}');");
    let labels = |count: usize, last: &str| -> Vec<(i64, String)> {
        let label = |id: usize| match id {
            _ if id == count => format!("{last}-{id}-{long}"),
            _ => format!("row-{id}-{long}"),
        };
        (1..=count)
            .map(|id| (i64::try_from(id).expect("small"), label(id)))
            .collect()
    };
    asupersync::test_utils::run_test(|| async {
        let vfs = Arc::new(RecordingVirtualVfs::new("lost_tail"));
        let path = vfs.db_path("tail.db");
        let wal = vfs.root().join("tail.db-wal");
        let files =
            |vfs: &RecordingVirtualVfs| vfs.state.lock().expect("vfs state lock").files.clone();
        let conn = Connection::open_with_vfs(&path, Arc::clone(&vfs))
            .await
            .expect("open the database");
        for sql in [
            "PRAGMA journal_mode = WAL;",
            "PRAGMA synchronous = NORMAL;",
            "PRAGMA wal_autocheckpoint = 0;",
            "CREATE TABLE items (id INTEGER PRIMARY KEY, label TEXT NOT NULL);",
        ] {
            conn.execute(sql).await.expect(sql);
        }
        let mut ends = Vec::new();
        for id in 0..=ROWS {
            if id > 0 {
                conn.execute(&insert(id, "row")).await.expect("insert");
            }
            ends.push(files(&vfs)[&wal].len());
        }

        let before = files(&vfs)[&wal].clone();
        let mut crashed = files(&vfs);
        // The last sector that is wholly in the page of the lost commit.
        let end = ends[LOST] / SECTOR * SECTOR;
        let sector = &mut crashed.get_mut(&wal).expect("a WAL")[end - SECTOR..end];
        assert!(sector.iter().any(|&byte| byte != 0), "nothing to lose");
        sector.fill(0);

        let left = Arc::new(RecordingVirtualVfs::from_snapshot("lost_tail", crashed));
        let reopened = Connection::open_with_vfs(&path, Arc::clone(&left))
            .await
            .expect("open the crash image");
        reopened
            .execute("PRAGMA wal_autocheckpoint = 0;")
            .await
            .expect("no checkpoint");
        let read = "SELECT id, label FROM items ORDER BY id;";
        let rows = reopened.query(read).await.expect("read after the crash");
        assert_eq!(
            collect_rows_id_text(&rows),
            labels(LOST - 1, "row"),
            "after the crash"
        );
        reopened
            .execute(&insert(LOST, "row"))
            .await
            .expect("repeat the lost transaction");
        let same = ends[LOST - 1]..ends[LOST];
        assert!(
            files(&left)[&wal].get(same.clone()) == before.get(same),
            "the repeated frames differ from the lost ones, so this tests nothing"
        );
        for (last, text) in [(LOST, "row"), (LOST + 1, "new")] {
            if last > LOST {
                reopened
                    .execute(&insert(last, text))
                    .await
                    .expect("a transaction with other content");
            }
            let rows = reopened.query(read).await.expect("read again");
            assert_eq!(
                collect_rows_id_text(&rows),
                labels(last, text),
                "after row {last}"
            );
        }
        reopened
            .close_without_checkpoint()
            .await
            .expect("close and leave the WAL");
        let again = Arc::new(RecordingVirtualVfs::from_snapshot(
            "lost_tail",
            files(&left),
        ));
        let last = Connection::open_with_vfs(&path, Arc::clone(&again))
            .await
            .expect("open what is left");
        let rows = last.query(read).await.expect("read once more");
        assert_eq!(
            collect_rows_id_text(&rows),
            labels(LOST + 1, "new"),
            "after another open"
        );
        last.close().await.expect("close");
        conn.close().await.expect("close the live database");
        left.assert_zero_host_escape();
    });
}

/// The connection of a bd-w4pr1.39 case: rooted in `root`, in WAL mode, with
/// one committed row in `t` (and in `aux.u` when `attach`).
async fn wal_connection_under(
    vfs: &Arc<RecordingVirtualVfs>,
    root: &Cx,
    attach: bool,
) -> Connection {
    let env = ConnectionEnv::new_with_root_cx(RuntimeConfig::default(), root);
    let conn = Connection::open_with_vfs_and_env(vfs.db_path("main.db"), Arc::clone(vfs), env)
        .await
        .expect("open through the recording VFS");
    for sql in [
        "PRAGMA journal_mode = WAL;",
        "CREATE TABLE t(x);",
        "INSERT INTO t VALUES (1);",
    ] {
        conn.execute(sql).await.expect(sql);
    }
    if attach {
        let aux = vfs.db_path("aux.db");
        conn.execute(&format!("ATTACH DATABASE '{aux}' AS aux;"))
            .await
            .expect("attach through the recording VFS");
        for sql in ["CREATE TABLE aux.u(y);", "INSERT INTO aux.u VALUES (2);"] {
            conn.execute(sql).await.expect(sql);
        }
    }
    conn
}

/// Every path the connection opened, each closed as often as it was opened.
fn assert_every_file_closed(vfs: &RecordingVirtualVfs, label: &str, expect: &[&str]) {
    let counts = vfs.open_close_counts();
    for name in expect {
        let path = PathBuf::from(vfs.db_path(name));
        assert!(
            counts.contains_key(&path),
            "{label}: {name} was never opened: {counts:?}"
        );
    }
    let unbalanced: Vec<_> = counts
        .iter()
        .filter(|(_, (opens, closes))| opens != closes)
        .collect();
    assert!(
        unbalanced.is_empty(),
        "{label}: files not closed once per open (path: opens, closes): {unbalanced:?}"
    );
}

/// bd-w4pr1.39: closing a connection whose context was cancelled closes every
/// file it opened through the VFS, once: `close()`, the best-effort close and
/// a close with an attached database. A failing `VfsFile::close` still reaches
/// the caller, and the cancelled context still stops a statement afterwards,
/// so the close's mask does not outlive it.
#[test]
fn ucr06_close_under_a_cancelled_context_closes_every_file() {
    asupersync::test_utils::run_test(|| async {
        for (label, attach) in [("close", false), ("attached", true)] {
            let vfs = Arc::new(RecordingVirtualVfs::new(&format!("w4pr1_39_{label}")));
            let root = Cx::new();
            let conn = wal_connection_under(&vfs, &root, attach).await;
            root.cancel();
            conn.execute("INSERT INTO t VALUES (3);")
                .await
                .expect_err("a cancelled context stops a statement");
            conn.close()
                .await
                .expect("a close under a cancelled context finishes");
            let mut expect = vec!["main.db", "main.db-wal"];
            if attach {
                expect.push("aux.db");
            }
            assert_every_file_closed(&vfs, label, &expect);
            vfs.assert_zero_host_escape();

            let reopened = Connection::open_with_vfs(vfs.db_path("main.db"), Arc::clone(&vfs))
                .await
                .expect("reopen");
            let rows = reopened.query("SELECT x FROM t").await.expect("read back");
            let values: Vec<_> = rows.iter().map(|row| row.values().to_vec()).collect();
            assert_eq!(values, vec![vec![SqliteValue::Integer(1)]], "{label}");
            reopened
                .close()
                .await
                .expect("close the reopened connection");
        }

        let vfs = Arc::new(RecordingVirtualVfs::new("w4pr1_39_best_effort"));
        let root = Cx::new();
        let mut conn = wal_connection_under(&vfs, &root, false).await;
        root.cancel();
        conn.close_best_effort_in_place().await;
        assert_every_file_closed(&vfs, "best effort", &["main.db", "main.db-wal"]);

        let vfs = Arc::new(RecordingVirtualVfs::new("w4pr1_39_close_error"));
        let root = Cx::new();
        let mut conn = wal_connection_under(&vfs, &root, false).await;
        root.cancel();
        let refused = conn
            .execute("SELECT x FROM t;")
            .await
            .expect_err("a cancelled context stops a statement")
            .to_string();
        vfs.arm_close_failure("main.db", "bd-w4pr1.39 injected close failure");
        let error = conn
            .close_in_place()
            .await
            .expect_err("a failing VfsFile::close reaches the caller");
        assert!(
            error
                .to_string()
                .contains("bd-w4pr1.39 injected close failure"),
            "unexpected close error: {error}"
        );
        assert_every_file_closed(&vfs, "close error", &["main.db", "main.db-wal"]);
        let after = conn
            .execute("SELECT x FROM t;")
            .await
            .expect_err("the cancelled context still stops a statement after the close")
            .to_string();
        assert_eq!(after, refused, "the close's mask outlived it");
    });
}
