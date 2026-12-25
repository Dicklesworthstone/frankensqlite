//! Type-erased [`Vfs`] and [`VfsFile`] wrappers for caller-provided storage backends.
//!
//! [`Vfs`] has an associated `File` type and [`VfsFile`] exposes `impl Future`
//! methods, so neither trait is directly dyn-compatible. [`DynVfs`] and
//! [`DynVfsFile`] bridge any `V: Vfs + 'static` (including `Arc<MyVfs>`) into a
//! single concrete, cheaply cloneable `Vfs` type that the pager and connection
//! layers can hold without making `Connection` generic.
//!
//! ## Lifetime and error ownership
//!
//! - [`DynVfs`] owns the caller's VFS via `Arc` and clones share the exact same
//!   underlying VFS instance across the main database file, rollback journal,
//!   WAL, temporary spill files, attached databases, and reopens.
//! - Each [`DynVfsFile`] owns its boxed underlying [`VfsFile`] handle and
//!   forwards every synchronous and asynchronous operation verbatim, returning
//!   all [`fsqlite_error::FrankenError`] values directly to the caller without
//!   swallowing errors or falling back to a host filesystem backend.

use std::any::Any;
use std::fmt;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Weak};

use fsqlite_error::{FrankenError, Result};
use fsqlite_types::LockLevel;
use fsqlite_types::cx::Cx;
use fsqlite_types::flags::{AccessFlags, SyncFlags, VfsOpenFlags};

use crate::memory::MemoryFileReader;
use crate::shm::ShmRegion;
use crate::traits::{
    FileIdentity, ForeignWalParticipation, ReadOnlyMmapView, SyncKind, Vfs, VfsFile, VfsMmapStatus,
    VfsWriteCompletion, WalHeaderLockGuard,
};

type BoxVfsFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

static NEXT_DYN_VFS_SCOPE_ID: AtomicU64 = AtomicU64::new(1);

fn next_dyn_vfs_scope_id() -> u64 {
    NEXT_DYN_VFS_SCOPE_ID.fetch_add(1, Ordering::Relaxed)
}

trait ErasedVfs: Send + Sync {
    fn name(&self) -> &'static str;

    fn open(
        &self,
        cx: &Cx,
        path: Option<&Path>,
        flags: VfsOpenFlags,
    ) -> Result<(DynVfsFile, VfsOpenFlags)>;

    fn open_with_expected_identity(
        &self,
        cx: &Cx,
        path: &Path,
        flags: VfsOpenFlags,
        expected_identity: FileIdentity,
    ) -> Result<(DynVfsFile, VfsOpenFlags)>;

    fn open_reserved_with_expected_identity(
        &self,
        cx: &Cx,
        path: &Path,
        flags: VfsOpenFlags,
        expected_identity: FileIdentity,
    ) -> Result<(DynVfsFile, VfsOpenFlags)>;

    fn delete(&self, cx: &Cx, path: &Path, sync_dir: bool) -> Result<()>;

    fn sync_parent_directory(&self, cx: &Cx, path: &Path) -> Result<()>;

    fn access(&self, cx: &Cx, path: &Path, flags: AccessFlags) -> Result<bool>;

    fn path_entry_exists(&self, cx: &Cx, path: &Path) -> Result<bool>;

    fn path_file_identity(&self, cx: &Cx, path: &Path) -> Result<Option<FileIdentity>>;

    fn path_file_identity_and_size(
        &self,
        cx: &Cx,
        path: &Path,
    ) -> Result<Option<(FileIdentity, Option<u64>)>>;

    fn probe_foreign_wal_participation(
        &self,
        cx: &Cx,
        path: &Path,
    ) -> Result<ForeignWalParticipation>;

    fn probe_foreign_shm_attachment(&self, cx: &Cx, path: &Path)
    -> Result<ForeignWalParticipation>;

    fn full_pathname(&self, cx: &Cx, path: &Path) -> Result<PathBuf>;

    fn randomness(&self, cx: &Cx, buf: &mut [u8]);

    fn current_time(&self, cx: &Cx) -> f64;

    fn is_memory(&self) -> bool;

    fn uses_host_filesystem(&self) -> bool;

    fn supports_native_wal_shm(&self) -> bool;
}

trait ErasedVfsFile: Send + Sync {
    fn close(&mut self, cx: &Cx) -> Result<()>;

    fn file_identity(&self) -> Result<Option<FileIdentity>>;

    fn refresh_file_identity(&self) -> Result<Option<FileIdentity>>;

    fn read<'a>(
        &'a self,
        cx: &'a Cx,
        buf: &'a mut [u8],
        offset: u64,
    ) -> BoxVfsFuture<'a, Result<usize>>;

    fn read_fully<'a>(
        &'a self,
        cx: &'a Cx,
        buf: &'a mut [u8],
        offset: u64,
    ) -> BoxVfsFuture<'a, Result<usize>>;

    fn read_once_regular<'a>(
        &'a self,
        cx: &'a Cx,
        buf: &'a mut [u8],
        offset: u64,
    ) -> BoxVfsFuture<'a, Result<usize>>;

    fn try_read_once_regular_sync(
        &self,
        cx: &Cx,
        buf: &mut [u8],
        offset: u64,
    ) -> Option<Result<usize>>;

    fn inline_sync_write_max_bytes(&self) -> usize;

    fn try_write_inline_sync(&self, cx: &Cx, buf: &[u8], offset: u64) -> Option<Result<()>>;

    fn positional_reader(&self) -> Option<Arc<std::fs::File>>;

    fn memory_reader(&self) -> Option<MemoryFileReader>;

    fn write<'a>(&'a self, cx: &'a Cx, buf: &'a [u8], offset: u64) -> BoxVfsFuture<'a, Result<()>>;

    fn write_tracked<'a>(
        &'a self,
        cx: &'a Cx,
        buf: &'a [u8],
        offset: u64,
        completion: VfsWriteCompletion,
    ) -> BoxVfsFuture<'a, Result<()>>;

    fn write_owned<'a>(
        &'a self,
        cx: &'a Cx,
        buf: Vec<u8>,
        offset: u64,
    ) -> BoxVfsFuture<'a, Result<()>>;

    fn write_owned_tracked<'a>(
        &'a self,
        cx: &'a Cx,
        buf: Vec<u8>,
        offset: u64,
        completion: VfsWriteCompletion,
    ) -> BoxVfsFuture<'a, Result<()>>;

    fn write_page_batch<'a>(
        &'a self,
        cx: &'a Cx,
        writes: &'a [(u64, &'a [u8])],
    ) -> BoxVfsFuture<'a, Result<()>>;

    fn truncate(&mut self, cx: &Cx, size: u64) -> Result<()>;

    fn sync(&mut self, cx: &Cx, flags: SyncFlags) -> Result<()>;

    fn durable_sync(&mut self, cx: &Cx, kind: SyncKind) -> Result<()>;

    fn file_size(&self, cx: &Cx) -> Result<u64>;

    fn lock(&mut self, cx: &Cx, level: LockLevel) -> Result<()>;

    fn unlock(&mut self, cx: &Cx, level: LockLevel) -> Result<()>;

    fn lock_external_wal_append(&mut self, cx: &Cx) -> Result<()>;

    fn external_wal_append_blocked_by_local_transaction(&self) -> bool;

    fn owns_external_wal_append_write(&self, cx: &Cx) -> Result<bool>;

    fn wal_write_lock_is_free(&self, cx: &Cx) -> Result<bool>;

    fn main_file_attached_elsewhere(&self, cx: &Cx) -> Result<bool>;

    fn restore_external_wal_append_attempt(&mut self, cx: &Cx) -> Result<()>;

    fn lock_external_shared_snapshot(&mut self, cx: &Cx) -> Result<()>;

    fn restore_external_shared_snapshot_attempt(&mut self, cx: &Cx) -> Result<()>;

    fn lock_external_maintenance(&mut self, cx: &Cx, wal_mode: bool) -> Result<()>;

    fn lock_external_rollback_recovery(&mut self, cx: &Cx, wal_mode: bool) -> Result<()>;

    fn live_writer_owns_rollback_journal(&self, cx: &Cx) -> Result<bool>;

    fn lock_external_wal_checkpoint(&mut self, cx: &Cx) -> Result<()>;

    fn lock_external_wal_passive_checkpoint(&mut self, cx: &Cx) -> Result<()>;

    fn lock_external_wal_recovery(&mut self, cx: &Cx) -> Result<()>;

    fn restore_external_maintenance_attempt(&mut self, cx: &Cx) -> Result<()>;

    fn check_reserved_lock(&self, cx: &Cx) -> Result<bool>;

    fn locking_downgraded_to_whole_file_flock(&self) -> bool;

    fn holds_main_wal_lifetime_read_lock(&self) -> bool;

    fn claim_wal_lifetime_before_join(&mut self, cx: &Cx) -> Result<bool>;

    fn promote_held_shared_to_wal_lifetime_claim(&mut self) -> Result<bool>;

    fn sector_size(&self) -> u32;

    fn device_characteristics(&self) -> u32;

    fn shm_map(&mut self, cx: &Cx, region: u32, size: u32, extend: bool) -> Result<ShmRegion>;

    fn shm_map_attached(&mut self, cx: &Cx, region: u32, size: u32) -> Result<ShmRegion>;

    fn mvcc_shm_map(&mut self, cx: &Cx, payload_bytes: u64, create: bool) -> Result<ShmRegion>;

    fn shm_lock(&mut self, cx: &Cx, offset: u32, n: u32, flags: u32) -> Result<()>;

    fn shm_barrier(&self);

    fn shm_unmap(&mut self, cx: &Cx, delete: bool) -> Result<()>;

    fn request_first_attach_exclusive(&mut self);

    fn holds_first_attach_exclusive(&self) -> bool;

    fn end_first_attach_exclusive(&mut self, cx: &Cx) -> Result<()>;

    fn take_first_attach_shm_was_empty(&mut self) -> bool;

    fn wal_reader_mark_exclusive_acquire(&mut self, cx: &Cx, reader_slot: u32) -> Result<()>;

    fn try_wal_reader_mark_downgrade_to_shared(
        &mut self,
        cx: &Cx,
        reader_slot: u32,
    ) -> Result<bool>;

    fn wal_reader_slot_acquire(&mut self, cx: &Cx, mx_frame: u32) -> Result<Option<u32>>;

    fn wal_reader_slot_release(&mut self, cx: &Cx, slot: u32) -> Result<()>;

    fn wal_private_reader_claim_acquire(&mut self, cx: &Cx) -> Result<()>;

    fn wal_private_reader_claim_release(&mut self, cx: &Cx) -> Result<()>;

    fn wal_checkpoint_backfill_gate_acquire(&mut self, cx: &Cx) -> Result<bool>;

    fn wal_checkpoint_backfill_gate_release(&mut self, cx: &Cx) -> Result<()>;

    fn wal_checkpoint_reader_horizon(&mut self, cx: &Cx, mx_frame: u32) -> Result<u32>;

    fn wal_checkpoint_reset_gate_acquire(&mut self, cx: &Cx) -> Result<bool>;

    fn wal_checkpoint_reset_gate_release(&mut self, cx: &Cx) -> Result<()>;

    fn set_busy_timeout_ms(&mut self, ms: u64);

    fn set_mmap_size(&self, cx: &Cx, limit_bytes: u64) -> Result<VfsMmapStatus>;

    fn mmap_status(&self) -> VfsMmapStatus;

    fn read_only_mmap_view(&self, snapshot_bytes: u64) -> Option<ReadOnlyMmapView>;

    fn inject_mmap_failure(&self, remaining_failures: u64) -> Result<()>;

    fn acquire_wal_header_lock<'a>(
        &'a self,
        cx: &'a Cx,
        exclusive: bool,
    ) -> BoxVfsFuture<'a, Result<WalHeaderLockGuard>>;
}

impl<V> ErasedVfs for V
where
    V: Vfs + 'static,
    V::File: 'static,
{
    fn name(&self) -> &'static str {
        Vfs::name(self)
    }

    fn open(
        &self,
        cx: &Cx,
        path: Option<&Path>,
        flags: VfsOpenFlags,
    ) -> Result<(DynVfsFile, VfsOpenFlags)> {
        let (file, actual_flags) = Vfs::open(self, cx, path, flags)?;
        Ok((DynVfsFile::new(file), actual_flags))
    }

    fn open_with_expected_identity(
        &self,
        cx: &Cx,
        path: &Path,
        flags: VfsOpenFlags,
        expected_identity: FileIdentity,
    ) -> Result<(DynVfsFile, VfsOpenFlags)> {
        let (file, actual_flags) =
            Vfs::open_with_expected_identity(self, cx, path, flags, expected_identity)?;
        Ok((DynVfsFile::new(file), actual_flags))
    }

    fn open_reserved_with_expected_identity(
        &self,
        cx: &Cx,
        path: &Path,
        flags: VfsOpenFlags,
        expected_identity: FileIdentity,
    ) -> Result<(DynVfsFile, VfsOpenFlags)> {
        let (file, actual_flags) =
            Vfs::open_reserved_with_expected_identity(self, cx, path, flags, expected_identity)?;
        Ok((DynVfsFile::new(file), actual_flags))
    }

    fn delete(&self, cx: &Cx, path: &Path, sync_dir: bool) -> Result<()> {
        Vfs::delete(self, cx, path, sync_dir)
    }

    fn sync_parent_directory(&self, cx: &Cx, path: &Path) -> Result<()> {
        Vfs::sync_parent_directory(self, cx, path)
    }

    fn access(&self, cx: &Cx, path: &Path, flags: AccessFlags) -> Result<bool> {
        Vfs::access(self, cx, path, flags)
    }

    fn path_entry_exists(&self, cx: &Cx, path: &Path) -> Result<bool> {
        Vfs::path_entry_exists(self, cx, path)
    }

    fn path_file_identity(&self, cx: &Cx, path: &Path) -> Result<Option<FileIdentity>> {
        Vfs::path_file_identity(self, cx, path)
    }

    fn path_file_identity_and_size(
        &self,
        cx: &Cx,
        path: &Path,
    ) -> Result<Option<(FileIdentity, Option<u64>)>> {
        Vfs::path_file_identity_and_size(self, cx, path)
    }

    fn probe_foreign_wal_participation(
        &self,
        cx: &Cx,
        path: &Path,
    ) -> Result<ForeignWalParticipation> {
        Vfs::probe_foreign_wal_participation(self, cx, path)
    }

    fn probe_foreign_shm_attachment(
        &self,
        cx: &Cx,
        path: &Path,
    ) -> Result<ForeignWalParticipation> {
        Vfs::probe_foreign_shm_attachment(self, cx, path)
    }

    fn full_pathname(&self, cx: &Cx, path: &Path) -> Result<PathBuf> {
        Vfs::full_pathname(self, cx, path)
    }

    fn randomness(&self, cx: &Cx, buf: &mut [u8]) {
        Vfs::randomness(self, cx, buf);
    }

    fn current_time(&self, cx: &Cx) -> f64 {
        Vfs::current_time(self, cx)
    }

    fn is_memory(&self) -> bool {
        Vfs::is_memory(self)
    }

    fn uses_host_filesystem(&self) -> bool {
        Vfs::uses_host_filesystem(self)
    }

    fn supports_native_wal_shm(&self) -> bool {
        Vfs::supports_native_wal_shm(self)
    }
}

impl<F> ErasedVfsFile for F
where
    F: VfsFile + 'static,
{
    fn close(&mut self, cx: &Cx) -> Result<()> {
        VfsFile::close(self, cx)
    }

    fn file_identity(&self) -> Result<Option<FileIdentity>> {
        VfsFile::file_identity(self)
    }

    fn refresh_file_identity(&self) -> Result<Option<FileIdentity>> {
        VfsFile::refresh_file_identity(self)
    }

    fn read<'a>(
        &'a self,
        cx: &'a Cx,
        buf: &'a mut [u8],
        offset: u64,
    ) -> BoxVfsFuture<'a, Result<usize>> {
        Box::pin(VfsFile::read(self, cx, buf, offset))
    }

    fn read_fully<'a>(
        &'a self,
        cx: &'a Cx,
        buf: &'a mut [u8],
        offset: u64,
    ) -> BoxVfsFuture<'a, Result<usize>> {
        Box::pin(VfsFile::read_fully(self, cx, buf, offset))
    }

    fn read_once_regular<'a>(
        &'a self,
        cx: &'a Cx,
        buf: &'a mut [u8],
        offset: u64,
    ) -> BoxVfsFuture<'a, Result<usize>> {
        Box::pin(VfsFile::read_once_regular(self, cx, buf, offset))
    }

    fn try_read_once_regular_sync(
        &self,
        cx: &Cx,
        buf: &mut [u8],
        offset: u64,
    ) -> Option<Result<usize>> {
        VfsFile::try_read_once_regular_sync(self, cx, buf, offset)
    }

    fn inline_sync_write_max_bytes(&self) -> usize {
        VfsFile::inline_sync_write_max_bytes(self)
    }

    fn try_write_inline_sync(&self, cx: &Cx, buf: &[u8], offset: u64) -> Option<Result<()>> {
        VfsFile::try_write_inline_sync(self, cx, buf, offset)
    }

    fn positional_reader(&self) -> Option<Arc<std::fs::File>> {
        VfsFile::positional_reader(self)
    }

    fn memory_reader(&self) -> Option<MemoryFileReader> {
        VfsFile::memory_reader(self)
    }

    fn write<'a>(&'a self, cx: &'a Cx, buf: &'a [u8], offset: u64) -> BoxVfsFuture<'a, Result<()>> {
        Box::pin(VfsFile::write(self, cx, buf, offset))
    }

    fn write_tracked<'a>(
        &'a self,
        cx: &'a Cx,
        buf: &'a [u8],
        offset: u64,
        completion: VfsWriteCompletion,
    ) -> BoxVfsFuture<'a, Result<()>> {
        Box::pin(VfsFile::write_tracked(self, cx, buf, offset, completion))
    }

    fn write_owned<'a>(
        &'a self,
        cx: &'a Cx,
        buf: Vec<u8>,
        offset: u64,
    ) -> BoxVfsFuture<'a, Result<()>> {
        Box::pin(VfsFile::write_owned(self, cx, buf, offset))
    }

    fn write_owned_tracked<'a>(
        &'a self,
        cx: &'a Cx,
        buf: Vec<u8>,
        offset: u64,
        completion: VfsWriteCompletion,
    ) -> BoxVfsFuture<'a, Result<()>> {
        Box::pin(VfsFile::write_owned_tracked(
            self, cx, buf, offset, completion,
        ))
    }

    fn write_page_batch<'a>(
        &'a self,
        cx: &'a Cx,
        writes: &'a [(u64, &'a [u8])],
    ) -> BoxVfsFuture<'a, Result<()>> {
        Box::pin(VfsFile::write_page_batch(self, cx, writes))
    }

    fn truncate(&mut self, cx: &Cx, size: u64) -> Result<()> {
        VfsFile::truncate(self, cx, size)
    }

    fn sync(&mut self, cx: &Cx, flags: SyncFlags) -> Result<()> {
        VfsFile::sync(self, cx, flags)
    }

    fn durable_sync(&mut self, cx: &Cx, kind: SyncKind) -> Result<()> {
        VfsFile::durable_sync(self, cx, kind)
    }

    fn file_size(&self, cx: &Cx) -> Result<u64> {
        VfsFile::file_size(self, cx)
    }

    fn lock(&mut self, cx: &Cx, level: LockLevel) -> Result<()> {
        VfsFile::lock(self, cx, level)
    }

    fn unlock(&mut self, cx: &Cx, level: LockLevel) -> Result<()> {
        VfsFile::unlock(self, cx, level)
    }

    fn lock_external_wal_append(&mut self, cx: &Cx) -> Result<()> {
        VfsFile::lock_external_wal_append(self, cx)
    }

    fn external_wal_append_blocked_by_local_transaction(&self) -> bool {
        VfsFile::external_wal_append_blocked_by_local_transaction(self)
    }

    fn owns_external_wal_append_write(&self, cx: &Cx) -> Result<bool> {
        VfsFile::owns_external_wal_append_write(self, cx)
    }

    fn wal_write_lock_is_free(&self, cx: &Cx) -> Result<bool> {
        VfsFile::wal_write_lock_is_free(self, cx)
    }

    fn main_file_attached_elsewhere(&self, cx: &Cx) -> Result<bool> {
        VfsFile::main_file_attached_elsewhere(self, cx)
    }

    fn restore_external_wal_append_attempt(&mut self, cx: &Cx) -> Result<()> {
        VfsFile::restore_external_wal_append_attempt(self, cx)
    }

    fn lock_external_shared_snapshot(&mut self, cx: &Cx) -> Result<()> {
        VfsFile::lock_external_shared_snapshot(self, cx)
    }

    fn restore_external_shared_snapshot_attempt(&mut self, cx: &Cx) -> Result<()> {
        VfsFile::restore_external_shared_snapshot_attempt(self, cx)
    }

    fn lock_external_maintenance(&mut self, cx: &Cx, wal_mode: bool) -> Result<()> {
        VfsFile::lock_external_maintenance(self, cx, wal_mode)
    }

    fn lock_external_rollback_recovery(&mut self, cx: &Cx, wal_mode: bool) -> Result<()> {
        VfsFile::lock_external_rollback_recovery(self, cx, wal_mode)
    }

    fn live_writer_owns_rollback_journal(&self, cx: &Cx) -> Result<bool> {
        VfsFile::live_writer_owns_rollback_journal(self, cx)
    }

    fn lock_external_wal_checkpoint(&mut self, cx: &Cx) -> Result<()> {
        VfsFile::lock_external_wal_checkpoint(self, cx)
    }

    fn lock_external_wal_passive_checkpoint(&mut self, cx: &Cx) -> Result<()> {
        VfsFile::lock_external_wal_passive_checkpoint(self, cx)
    }

    fn lock_external_wal_recovery(&mut self, cx: &Cx) -> Result<()> {
        VfsFile::lock_external_wal_recovery(self, cx)
    }

    fn restore_external_maintenance_attempt(&mut self, cx: &Cx) -> Result<()> {
        VfsFile::restore_external_maintenance_attempt(self, cx)
    }

    fn check_reserved_lock(&self, cx: &Cx) -> Result<bool> {
        VfsFile::check_reserved_lock(self, cx)
    }

    fn locking_downgraded_to_whole_file_flock(&self) -> bool {
        VfsFile::locking_downgraded_to_whole_file_flock(self)
    }

    fn holds_main_wal_lifetime_read_lock(&self) -> bool {
        VfsFile::holds_main_wal_lifetime_read_lock(self)
    }

    fn claim_wal_lifetime_before_join(&mut self, cx: &Cx) -> Result<bool> {
        VfsFile::claim_wal_lifetime_before_join(self, cx)
    }

    fn promote_held_shared_to_wal_lifetime_claim(&mut self) -> Result<bool> {
        VfsFile::promote_held_shared_to_wal_lifetime_claim(self)
    }

    fn sector_size(&self) -> u32 {
        VfsFile::sector_size(self)
    }

    fn device_characteristics(&self) -> u32 {
        VfsFile::device_characteristics(self)
    }

    fn shm_map(&mut self, cx: &Cx, region: u32, size: u32, extend: bool) -> Result<ShmRegion> {
        VfsFile::shm_map(self, cx, region, size, extend)
    }

    fn shm_map_attached(&mut self, cx: &Cx, region: u32, size: u32) -> Result<ShmRegion> {
        VfsFile::shm_map_attached(self, cx, region, size)
    }

    fn mvcc_shm_map(&mut self, cx: &Cx, payload_bytes: u64, create: bool) -> Result<ShmRegion> {
        VfsFile::mvcc_shm_map(self, cx, payload_bytes, create)
    }

    fn shm_lock(&mut self, cx: &Cx, offset: u32, n: u32, flags: u32) -> Result<()> {
        VfsFile::shm_lock(self, cx, offset, n, flags)
    }

    fn shm_barrier(&self) {
        VfsFile::shm_barrier(self);
    }

    fn shm_unmap(&mut self, cx: &Cx, delete: bool) -> Result<()> {
        VfsFile::shm_unmap(self, cx, delete)
    }

    fn request_first_attach_exclusive(&mut self) {
        VfsFile::request_first_attach_exclusive(self);
    }

    fn holds_first_attach_exclusive(&self) -> bool {
        VfsFile::holds_first_attach_exclusive(self)
    }

    fn end_first_attach_exclusive(&mut self, cx: &Cx) -> Result<()> {
        VfsFile::end_first_attach_exclusive(self, cx)
    }

    fn take_first_attach_shm_was_empty(&mut self) -> bool {
        VfsFile::take_first_attach_shm_was_empty(self)
    }

    fn wal_reader_mark_exclusive_acquire(&mut self, cx: &Cx, reader_slot: u32) -> Result<()> {
        VfsFile::wal_reader_mark_exclusive_acquire(self, cx, reader_slot)
    }

    fn try_wal_reader_mark_downgrade_to_shared(
        &mut self,
        cx: &Cx,
        reader_slot: u32,
    ) -> Result<bool> {
        VfsFile::try_wal_reader_mark_downgrade_to_shared(self, cx, reader_slot)
    }

    fn wal_reader_slot_acquire(&mut self, cx: &Cx, mx_frame: u32) -> Result<Option<u32>> {
        VfsFile::wal_reader_slot_acquire(self, cx, mx_frame)
    }

    fn wal_reader_slot_release(&mut self, cx: &Cx, slot: u32) -> Result<()> {
        VfsFile::wal_reader_slot_release(self, cx, slot)
    }

    fn wal_private_reader_claim_acquire(&mut self, cx: &Cx) -> Result<()> {
        VfsFile::wal_private_reader_claim_acquire(self, cx)
    }

    fn wal_private_reader_claim_release(&mut self, cx: &Cx) -> Result<()> {
        VfsFile::wal_private_reader_claim_release(self, cx)
    }

    fn wal_checkpoint_backfill_gate_acquire(&mut self, cx: &Cx) -> Result<bool> {
        VfsFile::wal_checkpoint_backfill_gate_acquire(self, cx)
    }

    fn wal_checkpoint_backfill_gate_release(&mut self, cx: &Cx) -> Result<()> {
        VfsFile::wal_checkpoint_backfill_gate_release(self, cx)
    }

    fn wal_checkpoint_reader_horizon(&mut self, cx: &Cx, mx_frame: u32) -> Result<u32> {
        VfsFile::wal_checkpoint_reader_horizon(self, cx, mx_frame)
    }

    fn wal_checkpoint_reset_gate_acquire(&mut self, cx: &Cx) -> Result<bool> {
        VfsFile::wal_checkpoint_reset_gate_acquire(self, cx)
    }

    fn wal_checkpoint_reset_gate_release(&mut self, cx: &Cx) -> Result<()> {
        VfsFile::wal_checkpoint_reset_gate_release(self, cx)
    }

    fn set_busy_timeout_ms(&mut self, ms: u64) {
        VfsFile::set_busy_timeout_ms(self, ms);
    }

    fn set_mmap_size(&self, cx: &Cx, limit_bytes: u64) -> Result<VfsMmapStatus> {
        VfsFile::set_mmap_size(self, cx, limit_bytes)
    }

    fn mmap_status(&self) -> VfsMmapStatus {
        VfsFile::mmap_status(self)
    }

    fn read_only_mmap_view(&self, snapshot_bytes: u64) -> Option<ReadOnlyMmapView> {
        VfsFile::read_only_mmap_view(self, snapshot_bytes)
    }

    fn inject_mmap_failure(&self, remaining_failures: u64) -> Result<()> {
        VfsFile::inject_mmap_failure(self, remaining_failures)
    }

    fn acquire_wal_header_lock<'a>(
        &'a self,
        cx: &'a Cx,
        exclusive: bool,
    ) -> BoxVfsFuture<'a, Result<WalHeaderLockGuard>> {
        Box::pin(VfsFile::acquire_wal_header_lock(self, cx, exclusive))
    }
}

/// Cloneable, type-erased wrapper around any caller-provided [`Vfs`].
///
/// Cloning a `DynVfs` increments an `Arc` reference count so main database
/// files, rollback journals, WALs, temporary spill files, and reopened
/// connections share the exact same underlying VFS instance and scope ID.
#[derive(Clone)]
pub struct DynVfs {
    inner: Arc<dyn ErasedVfs>,
    scope_id: u64,
}

impl DynVfs {
    /// Wrap any `V: Vfs + 'static` into a type-erased [`DynVfs`].
    ///
    /// If `vfs` is already a [`DynVfs`], returns it without double-boxing and
    /// preserves its existing [`scope_id`](Self::scope_id).
    pub fn new<V>(vfs: V) -> Self
    where
        V: Vfs + 'static,
        V::File: 'static,
    {
        if let Some(existing) = (&vfs as &dyn Any).downcast_ref::<Self>() {
            return existing.clone();
        }
        Self {
            inner: Arc::new(vfs),
            scope_id: next_dyn_vfs_scope_id(),
        }
    }

    /// Wrap an `Arc<V>` into a [`DynVfs`], allowing the caller to retain shared
    /// ownership of `V` for inspection, fault injection, or later reopens.
    pub fn from_arc<V>(vfs: Arc<V>) -> Self
    where
        V: Vfs + 'static,
        V::File: 'static,
    {
        if let Some(existing) = (vfs.as_ref() as &dyn Any).downcast_ref::<Self>() {
            return existing.clone();
        }
        Self {
            inner: vfs,
            scope_id: next_dyn_vfs_scope_id(),
        }
    }

    /// Monotonic process-local scope identifier unique to this `DynVfs` root
    /// and shared across all clones of it.
    pub fn scope_id(&self) -> u64 {
        self.scope_id
    }

    /// A handle on this VFS that does not keep it alive.
    #[must_use]
    pub fn downgrade(&self) -> WeakDynVfs {
        WeakDynVfs {
            inner: Arc::downgrade(&self.inner),
            scope_id: self.scope_id,
        }
    }
}

/// A [`DynVfs`] that is gone once every owning handle on it is.
#[derive(Clone)]
pub struct WeakDynVfs {
    inner: Weak<dyn ErasedVfs>,
    scope_id: u64,
}

impl WeakDynVfs {
    /// The VFS itself, scope ID included, while something still owns it.
    #[must_use]
    pub fn upgrade(&self) -> Option<DynVfs> {
        self.inner.upgrade().map(|inner| DynVfs {
            inner,
            scope_id: self.scope_id,
        })
    }
}

impl fmt::Debug for WeakDynVfs {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WeakDynVfs")
            .field("scope_id", &self.scope_id)
            .finish_non_exhaustive()
    }
}

impl fmt::Debug for DynVfs {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DynVfs")
            .field("name", &self.inner.name())
            .field("scope_id", &self.scope_id)
            .finish()
    }
}

impl Vfs for DynVfs {
    type File = DynVfsFile;

    fn name(&self) -> &'static str {
        self.inner.name()
    }

    fn open(
        &self,
        cx: &Cx,
        path: Option<&Path>,
        flags: VfsOpenFlags,
    ) -> Result<(Self::File, VfsOpenFlags)> {
        self.inner.open(cx, path, flags)
    }

    fn open_with_expected_identity(
        &self,
        cx: &Cx,
        path: &Path,
        flags: VfsOpenFlags,
        expected_identity: FileIdentity,
    ) -> Result<(Self::File, VfsOpenFlags)> {
        self.inner
            .open_with_expected_identity(cx, path, flags, expected_identity)
    }

    fn open_reserved_with_expected_identity(
        &self,
        cx: &Cx,
        path: &Path,
        flags: VfsOpenFlags,
        expected_identity: FileIdentity,
    ) -> Result<(Self::File, VfsOpenFlags)> {
        self.inner
            .open_reserved_with_expected_identity(cx, path, flags, expected_identity)
    }

    fn delete(&self, cx: &Cx, path: &Path, sync_dir: bool) -> Result<()> {
        self.inner.delete(cx, path, sync_dir)
    }

    fn sync_parent_directory(&self, cx: &Cx, path: &Path) -> Result<()> {
        self.inner.sync_parent_directory(cx, path)
    }

    fn access(&self, cx: &Cx, path: &Path, flags: AccessFlags) -> Result<bool> {
        self.inner.access(cx, path, flags)
    }

    fn path_entry_exists(&self, cx: &Cx, path: &Path) -> Result<bool> {
        self.inner.path_entry_exists(cx, path)
    }

    fn path_file_identity(&self, cx: &Cx, path: &Path) -> Result<Option<FileIdentity>> {
        self.inner.path_file_identity(cx, path)
    }

    fn path_file_identity_and_size(
        &self,
        cx: &Cx,
        path: &Path,
    ) -> Result<Option<(FileIdentity, Option<u64>)>> {
        self.inner.path_file_identity_and_size(cx, path)
    }

    fn probe_foreign_wal_participation(
        &self,
        cx: &Cx,
        path: &Path,
    ) -> Result<ForeignWalParticipation> {
        self.inner.probe_foreign_wal_participation(cx, path)
    }

    fn probe_foreign_shm_attachment(
        &self,
        cx: &Cx,
        path: &Path,
    ) -> Result<ForeignWalParticipation> {
        self.inner.probe_foreign_shm_attachment(cx, path)
    }

    fn full_pathname(&self, cx: &Cx, path: &Path) -> Result<PathBuf> {
        self.inner.full_pathname(cx, path)
    }

    fn randomness(&self, cx: &Cx, buf: &mut [u8]) {
        self.inner.randomness(cx, buf);
    }

    fn current_time(&self, cx: &Cx) -> f64 {
        self.inner.current_time(cx)
    }

    fn is_memory(&self) -> bool {
        self.inner.is_memory()
    }

    fn uses_host_filesystem(&self) -> bool {
        self.inner.uses_host_filesystem()
    }

    fn supports_native_wal_shm(&self) -> bool {
        self.inner.supports_native_wal_shm()
    }
}

/// Type-erased file handle returned by [`DynVfs`].
///
/// For caller-provided `VfsFile` implementations that implement standard SQLite
/// 5-level [`VfsFile::lock`]/[`VfsFile::unlock`] and return
/// [`FrankenError::Unsupported`] for cross-process external-lock hooks
/// (`lock_external_shared_snapshot`, `lock_external_wal_append`,
/// `lock_external_maintenance`), `DynVfsFile` automatically tracks lock-level
/// baselines and routes those fences through the file's `lock`/`unlock` methods.
pub struct DynVfsFile {
    inner: Box<dyn ErasedVfsFile>,
    lock_level: LockLevel,
    fallback_shared_snapshot_prior: Option<LockLevel>,
    fallback_wal_append_prior: Option<LockLevel>,
    fallback_maintenance_prior: Option<LockLevel>,
}

impl DynVfsFile {
    fn new<F>(file: F) -> Self
    where
        F: VfsFile + 'static,
    {
        Self {
            inner: Box::new(file),
            lock_level: LockLevel::None,
            fallback_shared_snapshot_prior: None,
            fallback_wal_append_prior: None,
            fallback_maintenance_prior: None,
        }
    }

    fn restore_fallback_lock_level(&mut self, cx: &Cx, target: LockLevel) -> Result<()> {
        match target.cmp(&self.lock_level) {
            std::cmp::Ordering::Less => <Self as VfsFile>::unlock(self, cx, target),
            std::cmp::Ordering::Greater => <Self as VfsFile>::lock(self, cx, target),
            std::cmp::Ordering::Equal => Ok(()),
        }
    }
}

impl fmt::Debug for DynVfsFile {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("DynVfsFile(..)")
    }
}

impl VfsFile for DynVfsFile {
    fn close(&mut self, cx: &Cx) -> Result<()> {
        self.inner.close(cx)
    }

    fn file_identity(&self) -> Result<Option<FileIdentity>> {
        self.inner.file_identity()
    }

    fn refresh_file_identity(&self) -> Result<Option<FileIdentity>> {
        self.inner.refresh_file_identity()
    }

    #[allow(clippy::manual_async_fn)]
    fn read<'a>(
        &'a self,
        cx: &'a Cx,
        buf: &'a mut [u8],
        offset: u64,
    ) -> impl Future<Output = Result<usize>> + Send + 'a {
        self.inner.read(cx, buf, offset)
    }

    #[allow(clippy::manual_async_fn)]
    fn read_fully<'a>(
        &'a self,
        cx: &'a Cx,
        buf: &'a mut [u8],
        offset: u64,
    ) -> impl Future<Output = Result<usize>> + Send + 'a {
        self.inner.read_fully(cx, buf, offset)
    }

    #[allow(clippy::manual_async_fn)]
    fn read_once_regular<'a>(
        &'a self,
        cx: &'a Cx,
        buf: &'a mut [u8],
        offset: u64,
    ) -> impl Future<Output = Result<usize>> + Send + 'a {
        self.inner.read_once_regular(cx, buf, offset)
    }

    fn try_read_once_regular_sync(
        &self,
        cx: &Cx,
        buf: &mut [u8],
        offset: u64,
    ) -> Option<Result<usize>> {
        self.inner.try_read_once_regular_sync(cx, buf, offset)
    }

    fn inline_sync_write_max_bytes(&self) -> usize {
        self.inner.inline_sync_write_max_bytes()
    }

    fn try_write_inline_sync(&self, cx: &Cx, buf: &[u8], offset: u64) -> Option<Result<()>> {
        self.inner.try_write_inline_sync(cx, buf, offset)
    }

    fn positional_reader(&self) -> Option<Arc<std::fs::File>> {
        self.inner.positional_reader()
    }

    fn memory_reader(&self) -> Option<MemoryFileReader> {
        self.inner.memory_reader()
    }

    #[allow(clippy::manual_async_fn)]
    fn write<'a>(
        &'a self,
        cx: &'a Cx,
        buf: &'a [u8],
        offset: u64,
    ) -> impl Future<Output = Result<()>> + Send + 'a {
        self.inner.write(cx, buf, offset)
    }

    #[allow(clippy::manual_async_fn)]
    fn write_tracked<'a>(
        &'a self,
        cx: &'a Cx,
        buf: &'a [u8],
        offset: u64,
        completion: VfsWriteCompletion,
    ) -> impl Future<Output = Result<()>> + Send + 'a {
        self.inner.write_tracked(cx, buf, offset, completion)
    }

    #[allow(clippy::manual_async_fn)]
    fn write_owned<'a>(
        &'a self,
        cx: &'a Cx,
        buf: Vec<u8>,
        offset: u64,
    ) -> impl Future<Output = Result<()>> + Send + 'a {
        self.inner.write_owned(cx, buf, offset)
    }

    #[allow(clippy::manual_async_fn)]
    fn write_owned_tracked<'a>(
        &'a self,
        cx: &'a Cx,
        buf: Vec<u8>,
        offset: u64,
        completion: VfsWriteCompletion,
    ) -> impl Future<Output = Result<()>> + Send + 'a {
        self.inner.write_owned_tracked(cx, buf, offset, completion)
    }

    #[allow(clippy::manual_async_fn)]
    fn write_page_batch<'a>(
        &'a self,
        cx: &'a Cx,
        writes: &'a [(u64, &'a [u8])],
    ) -> impl Future<Output = Result<()>> + Send + 'a {
        self.inner.write_page_batch(cx, writes)
    }

    fn truncate(&mut self, cx: &Cx, size: u64) -> Result<()> {
        self.inner.truncate(cx, size)
    }

    fn sync(&mut self, cx: &Cx, flags: SyncFlags) -> Result<()> {
        self.inner.sync(cx, flags)
    }

    fn durable_sync(&mut self, cx: &Cx, kind: SyncKind) -> Result<()> {
        self.inner.durable_sync(cx, kind)
    }

    fn file_size(&self, cx: &Cx) -> Result<u64> {
        self.inner.file_size(cx)
    }

    fn lock(&mut self, cx: &Cx, level: LockLevel) -> Result<()> {
        self.inner.lock(cx, level)?;
        self.lock_level = self.lock_level.max(level);
        Ok(())
    }

    fn unlock(&mut self, cx: &Cx, level: LockLevel) -> Result<()> {
        self.inner.unlock(cx, level)?;
        self.lock_level = self.lock_level.min(level);
        Ok(())
    }

    fn lock_external_wal_append(&mut self, cx: &Cx) -> Result<()> {
        match self.inner.lock_external_wal_append(cx) {
            Ok(()) => Ok(()),
            Err(FrankenError::Unsupported) => {
                cx.checkpoint().map_err(|_| FrankenError::Abort)?;
                if self.fallback_wal_append_prior.is_some() {
                    return Err(FrankenError::internal(
                        "DynVfsFile WAL append fallback attempt is already active",
                    ));
                }
                if self.fallback_maintenance_prior.is_some() {
                    return Err(FrankenError::internal(
                        "cannot acquire DynVfsFile WAL append fallback during maintenance",
                    ));
                }
                self.fallback_wal_append_prior = Some(self.lock_level);
                <Self as VfsFile>::lock(self, cx, LockLevel::Reserved)
            }
            Err(error) => Err(error),
        }
    }

    fn external_wal_append_blocked_by_local_transaction(&self) -> bool {
        self.inner
            .external_wal_append_blocked_by_local_transaction()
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

    fn restore_external_wal_append_attempt(&mut self, cx: &Cx) -> Result<()> {
        if let Some(prior) = self.fallback_wal_append_prior {
            self.restore_fallback_lock_level(cx, prior)?;
            self.fallback_wal_append_prior = None;
            return Ok(());
        }
        match self.inner.restore_external_wal_append_attempt(cx) {
            Err(FrankenError::Unsupported) => Ok(()),
            other => other,
        }
    }

    fn lock_external_shared_snapshot(&mut self, cx: &Cx) -> Result<()> {
        match self.inner.lock_external_shared_snapshot(cx) {
            Ok(()) => Ok(()),
            Err(FrankenError::Unsupported) => {
                if self.fallback_wal_append_prior.is_some() {
                    return Err(FrankenError::internal(
                        "cannot acquire DynVfsFile shared snapshot during WAL append",
                    ));
                }
                if self.fallback_shared_snapshot_prior.is_some() {
                    return Err(FrankenError::internal(
                        "DynVfsFile shared-snapshot fallback attempt is already active",
                    ));
                }
                if self.fallback_maintenance_prior.is_some() {
                    return Err(FrankenError::internal(
                        "cannot acquire DynVfsFile shared snapshot during maintenance",
                    ));
                }
                self.fallback_shared_snapshot_prior = Some(self.lock_level);
                <Self as VfsFile>::lock(self, cx, LockLevel::Shared)
            }
            Err(error) => Err(error),
        }
    }

    fn restore_external_shared_snapshot_attempt(&mut self, cx: &Cx) -> Result<()> {
        if self.fallback_wal_append_prior.is_some() {
            return Err(FrankenError::internal(
                "cannot restore DynVfsFile shared snapshot before WAL append attempt",
            ));
        }
        if let Some(prior) = self.fallback_shared_snapshot_prior {
            self.restore_fallback_lock_level(cx, prior)?;
            self.fallback_shared_snapshot_prior = None;
            return Ok(());
        }
        match self.inner.restore_external_shared_snapshot_attempt(cx) {
            Err(FrankenError::Unsupported) => Ok(()),
            other => other,
        }
    }

    fn lock_external_maintenance(&mut self, cx: &Cx, wal_mode: bool) -> Result<()> {
        match self.inner.lock_external_maintenance(cx, wal_mode) {
            Ok(()) => Ok(()),
            Err(FrankenError::Unsupported) => {
                cx.checkpoint().map_err(|_| FrankenError::Abort)?;
                if self.fallback_wal_append_prior.is_some() {
                    return Err(FrankenError::internal(
                        "cannot acquire DynVfsFile maintenance during WAL append",
                    ));
                }
                if self.fallback_shared_snapshot_prior.is_some() {
                    return Err(FrankenError::internal(
                        "cannot acquire DynVfsFile maintenance during shared snapshot",
                    ));
                }
                if self.fallback_maintenance_prior.is_some() {
                    return Err(FrankenError::internal(
                        "DynVfsFile maintenance fallback attempt is already active",
                    ));
                }
                self.fallback_maintenance_prior = Some(self.lock_level);
                <Self as VfsFile>::lock(self, cx, LockLevel::Exclusive)
            }
            Err(error) => Err(error),
        }
    }

    fn lock_external_rollback_recovery(&mut self, cx: &Cx, wal_mode: bool) -> Result<()> {
        match self.inner.lock_external_rollback_recovery(cx, wal_mode) {
            Err(FrankenError::Unsupported) => {
                <Self as VfsFile>::lock_external_maintenance(self, cx, wal_mode)
            }
            other => other,
        }
    }

    fn live_writer_owns_rollback_journal(&self, cx: &Cx) -> Result<bool> {
        self.inner.live_writer_owns_rollback_journal(cx)
    }

    fn lock_external_wal_checkpoint(&mut self, cx: &Cx) -> Result<()> {
        match self.inner.lock_external_wal_checkpoint(cx) {
            Ok(()) => Ok(()),
            Err(FrankenError::Unsupported) => {
                <Self as VfsFile>::lock_external_maintenance(self, cx, true)
            }
            Err(error) => Err(error),
        }
    }

    fn lock_external_wal_passive_checkpoint(&mut self, cx: &Cx) -> Result<()> {
        match self.inner.lock_external_wal_passive_checkpoint(cx) {
            Ok(()) => Ok(()),
            Err(FrankenError::Unsupported) => {
                <Self as VfsFile>::lock_external_wal_checkpoint(self, cx)
            }
            Err(error) => Err(error),
        }
    }

    fn lock_external_wal_recovery(&mut self, cx: &Cx) -> Result<()> {
        self.inner.lock_external_wal_recovery(cx)
    }

    fn restore_external_maintenance_attempt(&mut self, cx: &Cx) -> Result<()> {
        if let Some(prior) = self.fallback_maintenance_prior {
            self.restore_fallback_lock_level(cx, prior)?;
            self.fallback_maintenance_prior = None;
            return Ok(());
        }
        match self.inner.restore_external_maintenance_attempt(cx) {
            Err(FrankenError::Unsupported) => Ok(()),
            other => other,
        }
    }

    fn check_reserved_lock(&self, cx: &Cx) -> Result<bool> {
        self.inner.check_reserved_lock(cx)
    }

    fn locking_downgraded_to_whole_file_flock(&self) -> bool {
        self.inner.locking_downgraded_to_whole_file_flock()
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

    fn mvcc_shm_map(&mut self, cx: &Cx, payload_bytes: u64, create: bool) -> Result<ShmRegion> {
        self.inner.mvcc_shm_map(cx, payload_bytes, create)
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

    fn set_mmap_size(&self, cx: &Cx, limit_bytes: u64) -> Result<VfsMmapStatus> {
        self.inner.set_mmap_size(cx, limit_bytes)
    }

    fn mmap_status(&self) -> VfsMmapStatus {
        self.inner.mmap_status()
    }

    fn read_only_mmap_view(&self, snapshot_bytes: u64) -> Option<ReadOnlyMmapView> {
        self.inner.read_only_mmap_view(snapshot_bytes)
    }

    fn inject_mmap_failure(&self, remaining_failures: u64) -> Result<()> {
        self.inner.inject_mmap_failure(remaining_failures)
    }

    #[allow(clippy::manual_async_fn)]
    fn acquire_wal_header_lock<'a>(
        &'a self,
        cx: &'a Cx,
        exclusive: bool,
    ) -> impl Future<Output = Result<WalHeaderLockGuard>> + Send + 'a {
        self.inner.acquire_wal_header_lock(cx, exclusive)
    }
}

#[cfg(test)]
mod tests {
    use super::DynVfs;
    use crate::memory::{MemoryVfs, MemoryVfsConfig};
    use crate::traits::{Vfs, VfsFile};
    use fsqlite_types::cx::Cx;
    use fsqlite_types::flags::{AccessFlags, SyncFlags, VfsOpenFlags};
    use std::path::Path;
    use std::sync::Arc;

    #[test]
    fn dyn_vfs_avoids_double_boxing_and_preserves_scope_id() {
        let base = DynVfs::new(MemoryVfs::new());
        let nested = DynVfs::new(base.clone());
        assert_eq!(base.scope_id(), nested.scope_id());
        assert_eq!(base.name(), "memory");
        assert!(base.is_memory());
        assert!(!base.uses_host_filesystem());
        assert!(!base.supports_native_wal_shm());

        let via_arc = DynVfs::from_arc(Arc::new(base.clone()));
        assert_eq!(base.scope_id(), via_arc.scope_id());
    }

    #[test]
    fn a_weak_handle_neither_changes_nor_keeps_a_vfs() {
        let cx = Cx::new();
        let vfs = DynVfs::new(MemoryVfs::for_shared_database(MemoryVfsConfig::default()));
        let weak = vfs.downgrade();
        assert!(!vfs.is_memory());
        assert!(!vfs.uses_host_filesystem());

        let path = Path::new("a name, not a path");
        assert_eq!(vfs.full_pathname(&cx, path).unwrap(), path);
        let flags = VfsOpenFlags::MAIN_DB | VfsOpenFlags::READWRITE | VfsOpenFlags::CREATE;
        drop(vfs.open(&cx, Some(path), flags).unwrap());
        let again = weak.upgrade().expect("the VFS has an owner");
        assert_eq!(again.scope_id(), vfs.scope_id());
        assert!(again.access(&cx, path, AccessFlags::EXISTS).unwrap());

        drop(vfs);
        assert!(weak.upgrade().is_some());
        drop(again);
        assert!(weak.upgrade().is_none());
    }

    #[test]
    fn dyn_vfs_and_arc_vfs_roundtrip_file_io() {
        asupersync::test_utils::run_test(|| async {
            let cx = Cx::new();
            let raw = Arc::new(MemoryVfs::new());
            let erased = DynVfs::from_arc(Arc::clone(&raw));
            let path = Path::new("/virtual/dyn-roundtrip.db");
            let flags = VfsOpenFlags::CREATE | VfsOpenFlags::READWRITE | VfsOpenFlags::MAIN_DB;

            let (mut file, actual) = erased
                .open(&cx, Some(path), flags)
                .expect("open via DynVfs");
            assert!(actual.contains(VfsOpenFlags::READWRITE));
            file.write(&cx, b"hello-dyn-vfs", 0)
                .await
                .expect("write via DynVfsFile");
            file.sync(&cx, SyncFlags::FULL)
                .expect("sync via DynVfsFile");
            assert_eq!(file.file_size(&cx).expect("size"), 13);
            file.close(&cx).expect("close via DynVfsFile");

            assert!(
                raw.access(&cx, path, AccessFlags::EXISTS)
                    .expect("access via Arc<V>")
            );
            let (mut reopened, _) = raw
                .open(
                    &cx,
                    Some(path),
                    VfsOpenFlags::READONLY | VfsOpenFlags::MAIN_DB,
                )
                .expect("reopen via Arc<V>");
            let mut buf = [0_u8; 13];
            assert_eq!(reopened.read(&cx, &mut buf, 0).await.expect("read"), 13);
            assert_eq!(&buf, b"hello-dyn-vfs");
            reopened.close(&cx).expect("close reopened");
        });
    }
}
