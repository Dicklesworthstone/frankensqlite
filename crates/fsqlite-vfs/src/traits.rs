use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};

use fsqlite_error::{FrankenError, Result};
use fsqlite_types::LockLevel;
use fsqlite_types::cx::Cx;
use fsqlite_types::flags::{AccessFlags, SyncFlags, VfsOpenFlags};

use crate::shm::ShmRegion;

/// Durability boundary reached by abandoned private-database cleanup.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PrivateDatabaseCleanupDurability {
    /// The parent directory was synchronized after all removals.
    DirectorySynced,
    /// The platform has no portable parent-directory synchronization primitive.
    PlatformNoDirectorySync,
    /// The cleanup did not prove its required durability boundary.
    Unknown,
}

/// Observed final state of one fixed abandoned-database cleanup entry.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PrivateDatabaseCleanupEntryState {
    /// The entry did not exist during preflight and still does not exist.
    AbsentAtPreflight,
    /// The preflight identity was revalidated and pathname removal succeeded.
    ///
    /// This is evidence within the cooperative namespace contract; it does not
    /// claim an identity-bound unlink primitive on platforms that lack one. On
    /// a partial receipt it also does not claim the pathname remained absent
    /// after that successful removal.
    RemovedOwned,
    /// The preflight identity remains installed and was not removed.
    RetainedOwned,
    /// A preflight-present entry now names a different or unsafe object.
    ReplacementDetected,
    /// A path that was absent during preflight became present before completion.
    NewlyPresentUnowned,
    /// The operation or a later observation could not determine the final state.
    OperationUnknown,
}

/// Per-entry receipt for the fixed abandoned-database cleanup allowlist.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PrivateDatabaseCleanupEntryReceipt {
    /// Exact path for this fixed cleanup ordinal.
    pub path: PathBuf,
    /// Best final state the cleanup could establish for this path.
    pub state: PrivateDatabaseCleanupEntryState,
}

/// Stage at which an abandoned-database cleanup stopped making progress.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PrivateDatabaseCleanupFailureStage {
    /// A pathname no longer carried the ownership evidence captured at preflight.
    OwnershipRecheck,
    /// Testable interruption immediately before a removal ordinal.
    BeforeRemoval,
    /// The pathname-removal operation returned an error.
    Remove,
    /// Testable interruption immediately after a successful removal ordinal.
    AfterRemoval,
    /// The VFS helper could not establish its parent-directory durability boundary.
    DirectorySync,
    /// The owning caller's additional parent-directory sync failed after cleanup.
    CallerDirectorySync,
}

/// Typed cause attached to a partial abandoned-database cleanup receipt.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PrivateDatabaseCleanupFailure {
    /// Cleanup stage that failed or detected changed ownership.
    pub stage: PrivateDatabaseCleanupFailureStage,
    /// Exact path involved, when the failure is path-specific.
    pub path: Option<PathBuf>,
    /// Portable I/O category when an I/O operation returned the failure.
    pub error_kind: Option<std::io::ErrorKind>,
    /// Human-readable diagnostic detail; callers should branch on typed fields.
    pub detail: String,
}

/// Truthful outcome of cleaning an exact caller-owned private database namespace.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PrivateDatabaseCleanupOutcome {
    /// Ownership could not be proven before destructive entry; this call
    /// preserved every planned entry.
    NotOwned,
    /// Every preflight-owned entry was removed, no unowned entry appeared, and
    /// the reported durability boundary completed.
    Complete {
        /// Final full-set receipt in destructive-ordinal order.
        entries: Vec<PrivateDatabaseCleanupEntryReceipt>,
        /// Durability boundary reached after the final full-set observation.
        durability: PrivateDatabaseCleanupDurability,
    },
    /// Cleanup crossed the destructive boundary but did not complete. The
    /// receipt classifies every fixed ordinal; callers must not interpret this
    /// as "no mutation" and must not retry by pathname without a fresh proof.
    Partial {
        /// Typed reason cleanup stopped or refused to claim completion.
        cause: PrivateDatabaseCleanupFailure,
        /// Best final observation for every fixed destructive ordinal.
        entries: Vec<PrivateDatabaseCleanupEntryReceipt>,
        /// Durability reached by the incomplete operation.
        durability: PrivateDatabaseCleanupDurability,
    },
}

impl PrivateDatabaseCleanupOutcome {
    /// Whether every owned entry was removed and the durability boundary completed.
    #[must_use]
    pub const fn is_complete(&self) -> bool {
        matches!(self, Self::Complete { .. })
    }

    /// Whether cleanup preserved the namespace because ownership was unproven.
    #[must_use]
    pub const fn is_not_owned(&self) -> bool {
        matches!(self, Self::NotOwned)
    }
}

/// Opaque identity of an already-open filesystem object.
///
/// Identities are intended only as opaque comparison keys while the relevant
/// file handles remain open. Their ordering carries no filesystem meaning;
/// it exists only for ordered collections. They are not persistent database
/// identifiers and must not be serialized or compared across machines or
/// boots.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct FileIdentity {
    kind: FileIdentityKind,
    namespace: u64,
    object: [u8; 16],
}

/// Representation domain for an opaque [`FileIdentity`].
///
/// The discriminator is part of equality and ordering so a legacy Windows
/// 64-bit file index can never compare equal to a 128-bit `FILE_ID_INFO`
/// value that happens to contain the same bytes.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
enum FileIdentityKind {
    /// Stable identity for one file generation inside an in-process VFS.
    Memory,
    #[cfg(unix)]
    Unix,
    #[cfg(windows)]
    WindowsFileId128,
    #[cfg(windows)]
    WindowsFileIndex64,
}

impl FileIdentity {
    /// Construct an identity for a file owned by an in-process VFS.
    ///
    /// Both components are opaque process-local tokens. They only need to be
    /// stable while the corresponding VFS/file storage objects are alive; the
    /// identity is used to coalesce pager coordination gates, never persisted.
    #[must_use]
    pub(crate) fn from_memory_parts(namespace: u64, object: u64) -> Self {
        let mut object_bytes = [0_u8; 16];
        object_bytes[..8].copy_from_slice(&object.to_ne_bytes());
        Self {
            kind: FileIdentityKind::Memory,
            namespace,
            object: object_bytes,
        }
    }

    /// Read the identity of an independently opened filesystem descriptor.
    ///
    /// On Unix this uses descriptor metadata (`st_dev`, `st_ino`). On Windows
    /// it uses the volume serial number and full 128-bit file identifier
    /// associated with the open handle. A later rename or pathname replacement
    /// therefore does not change the result. Platforms without a stable
    /// descriptor identity exposed by this crate return `Ok(None)`.
    #[cfg(not(target_arch = "wasm32"))]
    pub fn from_file(file: &std::fs::File) -> std::io::Result<Option<Self>> {
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt as _;

            let metadata = file.metadata()?;
            Ok(Some(Self::from_unix_parts(metadata.dev(), metadata.ino())))
        }

        #[cfg(windows)]
        {
            use std::os::windows::io::AsRawHandle as _;

            let handle = file.as_raw_handle();
            let file_id_result = query_windows_file_id(handle);
            Self::from_windows_query_result(file_id_result, || {
                query_windows_legacy_file_index(handle)
            })
        }

        #[cfg(not(any(unix, windows)))]
        {
            let _ = file;
            Ok(None)
        }
    }

    #[cfg(unix)]
    pub(crate) fn from_unix_parts(device: u64, inode: u64) -> Self {
        let mut object = [0_u8; 16];
        object[..8].copy_from_slice(&inode.to_be_bytes());
        Self {
            kind: FileIdentityKind::Unix,
            namespace: device,
            object,
        }
    }

    #[cfg(windows)]
    fn from_windows_parts(volume_serial_number: u64, file_id: [u8; 16]) -> Option<Self> {
        // MS-FSCC 2.1.10 reserves all-zero for filesystems without a
        // 128-bit file ID and all-ones for files whose unique ID cannot be
        // established. Both values MUST be ignored, so neither can safely
        // participate in an expected-identity comparison.
        if file_id.iter().all(|byte| *byte == 0) || file_id.iter().all(|byte| *byte == u8::MAX) {
            return None;
        }
        Some(Self {
            kind: FileIdentityKind::WindowsFileId128,
            namespace: volume_serial_number,
            object: file_id,
        })
    }

    #[cfg(windows)]
    fn from_windows_legacy_parts(
        volume_serial_number: u32,
        file_index_high: u32,
        file_index_low: u32,
    ) -> Self {
        let file_index = (u64::from(file_index_high) << 32) | u64::from(file_index_low);
        let mut object = [0_u8; 16];
        object[..8].copy_from_slice(&file_index.to_be_bytes());
        Self {
            kind: FileIdentityKind::WindowsFileIndex64,
            namespace: u64::from(volume_serial_number),
            object,
        }
    }

    #[cfg(windows)]
    fn from_windows_query_result<F>(
        file_id_result: std::io::Result<(u64, [u8; 16])>,
        legacy_query: F,
    ) -> std::io::Result<Option<Self>>
    where
        F: FnOnce() -> std::io::Result<(u32, u32, u32)>,
    {
        match file_id_result {
            Ok((volume_serial_number, file_id)) => {
                Ok(Self::from_windows_parts(volume_serial_number, file_id))
            }
            Err(err) if is_windows_file_id_unsupported(&err) => {
                let (volume_serial_number, file_index_high, file_index_low) = legacy_query()?;
                Ok(Some(Self::from_windows_legacy_parts(
                    volume_serial_number,
                    file_index_high,
                    file_index_low,
                )))
            }
            Err(err) => Err(err),
        }
    }

    /// Encode this identity for a namespace record.
    ///
    /// Byte 0 is the representation tag, bytes 1..9 are the big-endian
    /// namespace, and bytes 9..25 are the exact object identifier.
    #[cfg(any(unix, windows))]
    pub(crate) fn to_namespace_bytes(self) -> [u8; 25] {
        let tag = match self.kind {
            // Memory identities are process-local. The tag round-trips for
            // in-process coordination/tests only; callers must never persist
            // it as a reusable cross-process namespace identity.
            FileIdentityKind::Memory => 4,
            #[cfg(unix)]
            FileIdentityKind::Unix => 1,
            #[cfg(windows)]
            FileIdentityKind::WindowsFileId128 => 2,
            #[cfg(windows)]
            FileIdentityKind::WindowsFileIndex64 => 3,
        };
        let mut encoded = [0_u8; 25];
        encoded[0] = tag;
        encoded[1..9].copy_from_slice(&self.namespace.to_be_bytes());
        encoded[9..].copy_from_slice(&self.object);
        encoded
    }

    /// Decode and validate a namespace-record identity.
    #[cfg(any(unix, windows))]
    pub(crate) fn from_namespace_bytes(encoded: [u8; 25]) -> Option<Self> {
        let mut namespace_bytes = [0_u8; 8];
        namespace_bytes.copy_from_slice(&encoded[1..9]);
        let namespace = u64::from_be_bytes(namespace_bytes);
        let mut object = [0_u8; 16];
        object.copy_from_slice(&encoded[9..]);

        match encoded[0] {
            4 if object[8..].iter().all(|byte| *byte == 0) => Some(Self {
                kind: FileIdentityKind::Memory,
                namespace,
                object,
            }),
            #[cfg(unix)]
            1 if object[8..].iter().all(|byte| *byte == 0) => Some(Self {
                kind: FileIdentityKind::Unix,
                namespace,
                object,
            }),
            #[cfg(windows)]
            2 => Self::from_windows_parts(namespace, object),
            #[cfg(windows)]
            3 if u32::try_from(namespace).is_ok() && object[8..].iter().all(|byte| *byte == 0) => {
                Some(Self {
                    kind: FileIdentityKind::WindowsFileIndex64,
                    namespace,
                    object,
                })
            }
            _ => None,
        }
    }
}

#[cfg(all(test, any(unix, windows)))]
mod memory_file_identity_codec_tests {
    use super::FileIdentity;

    #[test]
    fn memory_namespace_bytes_round_trip_with_distinct_tag() {
        let identity = FileIdentity::from_memory_parts(17, 29);
        let encoded = identity.to_namespace_bytes();

        assert_eq!(encoded[0], 4);
        assert_eq!(FileIdentity::from_namespace_bytes(encoded), Some(identity));
        assert_ne!(
            identity,
            FileIdentity::from_memory_parts(18, 29),
            "independent MemoryVfs instances must remain isolated"
        );
        assert_ne!(
            identity,
            FileIdentity::from_memory_parts(17, 30),
            "distinct named files in one MemoryVfs must remain isolated"
        );
    }
}

#[cfg(windows)]
fn query_windows_file_id(
    handle: std::os::windows::io::RawHandle,
) -> std::io::Result<(u64, [u8; 16])> {
    use std::mem::size_of;
    use windows_sys::Win32::Storage::FileSystem::{
        FILE_ID_INFO, FileIdInfo, GetFileInformationByHandleEx,
    };

    let mut identity = FILE_ID_INFO::default();
    let identity_size = u32::try_from(size_of::<FILE_ID_INFO>())
        .map_err(|_| std::io::Error::other("FILE_ID_INFO size does not fit in a Windows DWORD"))?;
    // SAFETY: the caller supplies a live Windows file handle, `identity` is a
    // correctly sized writable `FILE_ID_INFO` buffer, and both remain valid
    // for the duration of this synchronous system call.
    let succeeded = unsafe {
        GetFileInformationByHandleEx(
            handle,
            FileIdInfo,
            std::ptr::from_mut(&mut identity).cast(),
            identity_size,
        )
    };
    if succeeded == 0 {
        return Err(std::io::Error::last_os_error());
    }
    Ok((identity.VolumeSerialNumber, identity.FileId.Identifier))
}

#[cfg(windows)]
fn query_windows_legacy_file_index(
    handle: std::os::windows::io::RawHandle,
) -> std::io::Result<(u32, u32, u32)> {
    let information = query_windows_file_information(handle)?;
    Ok((
        information.dwVolumeSerialNumber,
        information.nFileIndexHigh,
        information.nFileIndexLow,
    ))
}

/// Read the link count from the same open object used for identity checks.
///
/// This keeps Windows namespace admission on stable Rust without reopening a
/// pathname or assuming an unavailable link count means a single-link file.
#[cfg(all(windows, feature = "native"))]
pub(crate) fn windows_file_link_count(file: &std::fs::File) -> std::io::Result<u32> {
    use std::os::windows::io::AsRawHandle as _;

    Ok(query_windows_file_information(file.as_raw_handle())?.nNumberOfLinks)
}

#[cfg(windows)]
fn query_windows_file_information(
    handle: std::os::windows::io::RawHandle,
) -> std::io::Result<windows_sys::Win32::Storage::FileSystem::BY_HANDLE_FILE_INFORMATION> {
    use windows_sys::Win32::Storage::FileSystem::{
        BY_HANDLE_FILE_INFORMATION, GetFileInformationByHandle,
    };

    let mut information = BY_HANDLE_FILE_INFORMATION::default();
    // SAFETY: `information` is a correctly sized writable output buffer that
    // remains valid for this synchronous call. Windows validates the input
    // handle; a rejected query is returned as an error, never default data.
    let succeeded = unsafe { GetFileInformationByHandle(handle, &raw mut information) };
    if succeeded == 0 {
        return Err(std::io::Error::last_os_error());
    }
    Ok(information)
}

#[cfg(windows)]
fn is_windows_file_id_unsupported(err: &std::io::Error) -> bool {
    use windows_sys::Win32::Foundation::{
        ERROR_CALL_NOT_IMPLEMENTED, ERROR_INVALID_FUNCTION, ERROR_INVALID_PARAMETER,
        ERROR_NOT_SUPPORTED,
    };

    err.raw_os_error().is_some_and(|raw_error| {
        raw_error == ERROR_INVALID_FUNCTION as i32
            || raw_error == ERROR_NOT_SUPPORTED as i32
            || raw_error == ERROR_INVALID_PARAMETER as i32
            || raw_error == ERROR_CALL_NOT_IMPLEMENTED as i32
    })
}

impl std::fmt::Debug for FileIdentity {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("FileIdentity(..)")
    }
}

#[cfg(all(test, unix))]
mod unix_file_identity_codec_tests {
    use super::FileIdentity;

    #[test]
    fn unix_namespace_bytes_round_trip_exactly() {
        let identity = FileIdentity::from_unix_parts(0x0102_0304_0506_0708, 0x1122_3344_5566_7788);
        let encoded = identity.to_namespace_bytes();

        assert_eq!(encoded[0], 1);
        assert_eq!(&encoded[1..9], &0x0102_0304_0506_0708_u64.to_be_bytes());
        assert_eq!(&encoded[9..17], &0x1122_3344_5566_7788_u64.to_be_bytes());
        assert_eq!(&encoded[17..], &[0_u8; 8]);
        assert_eq!(FileIdentity::from_namespace_bytes(encoded), Some(identity));
    }

    #[test]
    fn unix_namespace_bytes_reject_unknown_and_noncanonical_records() {
        let identity = FileIdentity::from_unix_parts(7, 11);
        let mut unknown_tag = identity.to_namespace_bytes();
        unknown_tag[0] = u8::MAX;
        assert_eq!(FileIdentity::from_namespace_bytes(unknown_tag), None);

        let mut nonzero_tail = identity.to_namespace_bytes();
        nonzero_tail[24] = 1;
        assert_eq!(FileIdentity::from_namespace_bytes(nonzero_tail), None);
    }
}

#[cfg(all(test, windows))]
mod file_identity_tests {
    use super::FileIdentity;
    use std::cell::Cell;
    use std::io;
    use windows_sys::Win32::Foundation::{
        ERROR_CALL_NOT_IMPLEMENTED, ERROR_INVALID_FUNCTION, ERROR_INVALID_PARAMETER,
        ERROR_NOT_SUPPORTED,
    };

    #[test]
    fn windows_file_information_rejects_invalid_handle() {
        use windows_sys::Win32::Foundation::{ERROR_INVALID_HANDLE, INVALID_HANDLE_VALUE};

        let error = super::query_windows_file_information(INVALID_HANDLE_VALUE)
            .err()
            .expect("a failed query must not return default single-link metadata");
        assert_eq!(error.raw_os_error(), Some(ERROR_INVALID_HANDLE as i32));
    }

    #[cfg(feature = "native")]
    #[test]
    fn windows_link_count_tracks_the_retained_file_after_path_replacement() {
        use std::fs::{self, File};

        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("original.db");
        let alias = dir.path().join("alias.db");
        let displaced = dir.path().join("displaced.db");
        fs::write(&path, b"original").expect("create original");
        let retained = File::open(&path).expect("retain original handle");
        assert_eq!(super::windows_file_link_count(&retained).unwrap(), 1);

        fs::hard_link(&path, &alias).expect("create alias");
        assert_eq!(super::windows_file_link_count(&retained).unwrap(), 2);

        fs::rename(&path, &displaced).expect("displace original pathname");
        fs::write(&path, b"replacement").expect("replace pathname");
        let replacement = File::open(&path).expect("open replacement");
        assert_eq!(super::windows_file_link_count(&retained).unwrap(), 2);
        assert_eq!(super::windows_file_link_count(&replacement).unwrap(), 1);
    }

    #[test]
    fn windows_identity_compares_all_file_id_bits() {
        let file_id = [0x5a_u8; 16];
        let mut different_high_byte = file_id;
        different_high_byte[15] ^= 0xff;

        assert_ne!(
            FileIdentity::from_windows_parts(7, file_id),
            FileIdentity::from_windows_parts(7, different_high_byte),
        );
    }

    #[test]
    fn windows_identity_rejects_reserved_sentinels() {
        assert_eq!(FileIdentity::from_windows_parts(7, [0_u8; 16]), None);
        assert_eq!(FileIdentity::from_windows_parts(7, [u8::MAX; 16]), None);
    }

    #[test]
    fn windows_identity_prefers_full_file_id_without_legacy_query() {
        let expected = [0x3c_u8; 16];
        let legacy_queried = Cell::new(false);

        let actual = FileIdentity::from_windows_query_result(Ok((19, expected)), || {
            legacy_queried.set(true);
            Ok((19, 0, 7))
        })
        .expect("full FileIdInfo result should succeed");

        assert_eq!(actual, FileIdentity::from_windows_parts(19, expected));
        assert!(!legacy_queried.get());
    }

    #[test]
    fn windows_identity_falls_back_for_unsupported_file_id_queries() {
        for code in [
            ERROR_INVALID_FUNCTION,
            ERROR_NOT_SUPPORTED,
            ERROR_INVALID_PARAMETER,
            ERROR_CALL_NOT_IMPLEMENTED,
        ] {
            let actual = FileIdentity::from_windows_query_result(
                Err(io::Error::from_raw_os_error(code as i32)),
                || Ok((23, 0x1122_3344, 0x5566_7788)),
            )
            .expect("unsupported FileIdInfo should use the legacy query")
            .expect("legacy file index should produce an identity");

            assert_eq!(
                actual,
                FileIdentity::from_windows_legacy_parts(23, 0x1122_3344, 0x5566_7788)
            );
        }
    }

    #[test]
    fn windows_identity_does_not_fallback_for_real_io_errors() {
        let legacy_queried = Cell::new(false);
        let err =
            FileIdentity::from_windows_query_result(Err(io::Error::from_raw_os_error(6)), || {
                legacy_queried.set(true);
                Ok((1, 2, 3))
            })
            .expect_err("invalid handles must remain hard errors");

        assert_eq!(err.raw_os_error(), Some(6));
        assert!(!legacy_queried.get());
    }

    #[test]
    fn windows_identity_separates_full_and_legacy_representation_domains() {
        let file_index = 0x1122_3344_5566_7788_u64;
        let mut full_file_id = [0_u8; 16];
        full_file_id[..8].copy_from_slice(&file_index.to_be_bytes());

        assert_ne!(
            FileIdentity::from_windows_parts(23, full_file_id).expect("non-sentinel full file ID"),
            FileIdentity::from_windows_legacy_parts(23, 0x1122_3344, 0x5566_7788),
        );
    }

    #[test]
    fn windows_namespace_bytes_round_trip_both_identity_domains() {
        let full_object = [0x5a_u8; 16];
        let full = FileIdentity::from_windows_parts(0x0102_0304_0506_0708, full_object)
            .expect("non-sentinel full file ID");
        let full_encoded = full.to_namespace_bytes();
        assert_eq!(full_encoded[0], 2);
        assert_eq!(
            &full_encoded[1..9],
            &0x0102_0304_0506_0708_u64.to_be_bytes()
        );
        assert_eq!(&full_encoded[9..], &full_object);
        assert_eq!(FileIdentity::from_namespace_bytes(full_encoded), Some(full));

        let legacy = FileIdentity::from_windows_legacy_parts(0x0102_0304, 0x1122_3344, 0x5566_7788);
        let legacy_encoded = legacy.to_namespace_bytes();
        assert_eq!(legacy_encoded[0], 3);
        assert_eq!(&legacy_encoded[1..9], &0x0102_0304_u64.to_be_bytes());
        assert_eq!(
            &legacy_encoded[9..17],
            &0x1122_3344_5566_7788_u64.to_be_bytes()
        );
        assert_eq!(&legacy_encoded[17..], &[0_u8; 8]);
        assert_eq!(
            FileIdentity::from_namespace_bytes(legacy_encoded),
            Some(legacy)
        );
    }

    #[test]
    fn windows_namespace_bytes_reject_noncanonical_records() {
        let mut unknown_tag = [0_u8; 25];
        unknown_tag[0] = u8::MAX;
        assert_eq!(FileIdentity::from_namespace_bytes(unknown_tag), None);

        let mut full_zero_sentinel = [0_u8; 25];
        full_zero_sentinel[0] = 2;
        assert_eq!(FileIdentity::from_namespace_bytes(full_zero_sentinel), None);

        let mut full_ones_sentinel = [u8::MAX; 25];
        full_ones_sentinel[0] = 2;
        assert_eq!(FileIdentity::from_namespace_bytes(full_ones_sentinel), None);

        let legacy = FileIdentity::from_windows_legacy_parts(7, 11, 13);
        let mut legacy_nonzero_tail = legacy.to_namespace_bytes();
        legacy_nonzero_tail[24] = 1;
        assert_eq!(
            FileIdentity::from_namespace_bytes(legacy_nonzero_tail),
            None
        );

        let mut legacy_wide_namespace = legacy.to_namespace_bytes();
        legacy_wide_namespace[1..9].copy_from_slice(&(u64::from(u32::MAX) + 1).to_be_bytes());
        assert_eq!(
            FileIdentity::from_namespace_bytes(legacy_wide_namespace),
            None
        );
    }
}

/// bd-sz9j5: what a lock-neutral probe can prove about other processes'
/// participation in a WAL-mode database
/// (see [`Vfs::probe_foreign_wal_participation`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ForeignWalParticipation {
    /// Another process holds the main-file WAL read lock or the `-shm` DMS
    /// byte, as every 0.4.x WAL connection does for its whole lifetime.
    Participant,
    /// The file is in WAL mode and no other process holds either lock.
    NoParticipant,
    /// Not provable: not WAL mode, this process already has the file or its
    /// `-shm` open (its own locks are invisible to the probe), the filesystem
    /// cannot report byte-range locks, or the VFS cannot probe.
    Unknown,
}

/// Durability level for `VfsFile::durable_sync`.
///
/// Centralizes per-platform sync policy so callers express intent
/// ("make WAL frames durable") and the VFS maps it to a syscall. The Unix
/// VFS on Linux issues `fdatasync` for every kind of file sync, as stock
/// SQLite's `unixSync` does there: `fdatasync` also writes the metadata a
/// later read needs (a size change, new blocks) and skips only timestamps.
/// macOS uses `F_FULLFSYNC` for [`Self::FullDurable`]; other Unix systems use
/// `fsync` for the two kinds that are not data-only.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SyncKind {
    /// Data-only sync (`fdatasync`).
    DataOnly,
    /// Data and the metadata needed to read it back, such as a file that
    /// grew (`fdatasync` on Linux, `fsync` on other Unix systems).
    DataAndMetadata,
    /// Full durable barrier: the strongest sync the platform offers.
    /// On APFS this maps to F_FULLFSYNC; elsewhere identical to
    /// `DataAndMetadata`. Required for WAL commit frames.
    FullDurable,
}

static DEFAULT_RANDOMNESS_CALL_SEQ: AtomicU64 = AtomicU64::new(0);

/// A virtual filesystem implementation.
///
/// This trait abstracts all file system operations, allowing different
/// backends: real files (Unix), in-memory (testing), or custom implementations.
///
/// Modeled after C SQLite's `sqlite3_vfs` struct from `os.h`.
pub trait Vfs: Send + Sync {
    /// The file handle type produced by this VFS.
    type File: VfsFile;

    /// The name of this VFS (e.g., "unix", "memory").
    fn name(&self) -> &'static str;

    /// Open a file.
    ///
    /// `path` is `None` for temporary files that should be auto-named.
    /// `flags` describes what kind of file (main DB, journal, WAL, etc.)
    /// and how to open it (create, read-write, exclusive, etc.).
    ///
    /// Returns the opened file and the flags that were actually used (the VFS
    /// may add flags like `READWRITE` when `CREATE` is specified).
    fn open(
        &self,
        cx: &Cx,
        path: Option<&Path>,
        flags: VfsOpenFlags,
    ) -> Result<(Self::File, VfsOpenFlags)>;

    /// Open an existing file only if its handle has `expected_identity`.
    ///
    /// The default implementation verifies the identity immediately after
    /// opening. Filesystem backends whose normal open path can mutate related
    /// artifacts should override this method and perform an earlier,
    /// side-effect-free identity preflight as well. Because an expected
    /// identity can only belong to an existing object, `CREATE` and
    /// `EXCLUSIVE` are stripped before the open.
    fn open_with_expected_identity(
        &self,
        cx: &Cx,
        path: &Path,
        flags: VfsOpenFlags,
        expected_identity: FileIdentity,
    ) -> Result<(Self::File, VfsOpenFlags)> {
        let mut existing_flags = flags;
        existing_flags.remove(VfsOpenFlags::CREATE | VfsOpenFlags::EXCLUSIVE);
        let (file, actual_flags) = self.open(cx, Some(path), existing_flags)?;
        if file.file_identity()? != Some(expected_identity) {
            return Err(fsqlite_error::FrankenError::CannotOpen {
                path: path.to_owned(),
            });
        }
        Ok((file, actual_flags))
    }

    /// Open a caller-reserved empty file without creating it or recovering
    /// any pre-existing database artifacts.
    ///
    /// Backends whose ordinary open path creates auxiliary files must
    /// override this method so the identity, zero-length, and recovery-
    /// artifact checks all occur before those side effects.
    fn open_reserved_with_expected_identity(
        &self,
        cx: &Cx,
        path: &Path,
        flags: VfsOpenFlags,
        expected_identity: FileIdentity,
    ) -> Result<(Self::File, VfsOpenFlags)> {
        let (file, actual_flags) =
            self.open_with_expected_identity(cx, path, flags, expected_identity)?;
        if file.file_size(cx)? != 0 {
            return Err(fsqlite_error::FrankenError::CannotOpen {
                path: path.to_owned(),
            });
        }

        for suffix in ["-journal", "-wal", "-wal-fec", "-shm"] {
            let mut artifact_path = path.as_os_str().to_owned();
            artifact_path.push(suffix);
            if self.path_entry_exists(cx, Path::new(&artifact_path))? {
                return Err(fsqlite_error::FrankenError::CannotOpen {
                    path: path.to_owned(),
                });
            }
        }
        Ok((file, actual_flags))
    }

    /// Delete a file.
    ///
    /// If `sync_dir` is true, the directory entry removal should be synced
    /// to ensure durability.
    fn delete(&self, cx: &Cx, path: &Path, sync_dir: bool) -> Result<()>;

    /// Synchronize the parent directory containing `path`.
    ///
    /// Durable create-before-mutate protocols (notably rollback journals)
    /// must make the newly-created directory entry stable before they modify
    /// the protected file.  Filesystems that do not require or support an
    /// explicit directory sync may keep the default no-op implementation.
    fn sync_parent_directory(&self, _cx: &Cx, _path: &Path) -> Result<()> {
        Ok(())
    }

    /// Check file access.
    ///
    /// Returns true if the file at `path` satisfies the access check
    /// described by `flags`.
    fn access(&self, cx: &Cx, path: &Path, flags: AccessFlags) -> Result<bool>;

    /// Return whether a directory entry exists without following its final
    /// symlink component.
    ///
    /// This is stricter than [`Path::exists`] and is required for gates that
    /// must refuse dangling recovery-artifact symlinks. Virtual filesystems
    /// without symlink semantics may delegate to [`Self::access`].
    fn path_entry_exists(&self, cx: &Cx, path: &Path) -> Result<bool> {
        self.access(cx, path, AccessFlags::EXISTS)
    }

    /// Identity of the file `path` names now, without opening it, in the
    /// domain of [`VfsFile::file_identity`]: equal identities mean the path
    /// and an open handle name the same file.
    ///
    /// `Ok(None)` means "not known cheaply" (no such entry, or a VFS without
    /// stable identities); callers must then take their open-and-inspect path.
    fn path_file_identity(&self, _cx: &Cx, _path: &Path) -> Result<Option<FileIdentity>> {
        Ok(None)
    }

    /// Identity and optional byte length of the file `path` names now, from the
    /// same `stat` probe as [`Self::path_file_identity`] (`bd-ih8ak`).
    ///
    /// VFSes that do not report size alongside identity return `(identity, None)`
    /// via the default delegation.
    fn path_file_identity_and_size(
        &self,
        cx: &Cx,
        path: &Path,
    ) -> Result<Option<(FileIdentity, Option<u64>)>> {
        Ok(self
            .path_file_identity(cx, path)?
            .map(|identity| (identity, None)))
    }

    /// bd-sz9j5: report whether another process visibly participates in the
    /// WAL-mode database at `path` the way every 0.4.x engine does, without
    /// taking, waiting for, or disturbing any lock.
    ///
    /// Only meaningful while the caller has joined a live fsqlite namespace:
    /// a live peer that shows no participation is a pre-0.4 engine (or a
    /// 0.4.x peer caught between admission and WAL attach, which a retry
    /// resolves). VFSes that cannot answer return
    /// [`ForeignWalParticipation::Unknown`], which callers treat as "proceed".
    fn probe_foreign_wal_participation(
        &self,
        _cx: &Cx,
        _path: &Path,
    ) -> Result<ForeignWalParticipation> {
        Ok(ForeignWalParticipation::Unknown)
    }

    /// bd-j2dtf: whether another connection holds the `-shm` dead-man-switch
    /// byte of the WAL-mode database at `path`, taking and waiting for no lock.
    ///
    /// Stock's read-only connection over a `-shm` it may not write asks exactly
    /// this (`unixLockSharedMemory`): with no holder it cannot initialize the
    /// index and reads the WAL through a private one instead. Unlike
    /// [`Self::probe_foreign_wal_participation`] it consults only the `-shm`,
    /// so a caller that already opened the main file still gets an answer.
    /// `Unknown` when this process maps the `-shm` itself or the VFS cannot
    /// probe.
    fn probe_foreign_shm_attachment(
        &self,
        _cx: &Cx,
        _path: &Path,
    ) -> Result<ForeignWalParticipation> {
        Ok(ForeignWalParticipation::Unknown)
    }

    /// Resolve a potentially relative path into an absolute path.
    fn full_pathname(&self, cx: &Cx, path: &Path) -> Result<PathBuf>;

    /// Generate a random byte sequence for temporary file naming.
    ///
    /// Fills `buf` with bytes suitable for temporary file naming.
    ///
    /// The default implementation is deterministic (xorshift seeded from a
    /// process-local counter) for reproducible tests; real VFS implementations
    /// should override this and use OS-provided randomness to avoid collisions.
    fn randomness(&self, cx: &Cx, buf: &mut [u8]) {
        // Default: fill with pseudo-random bytes using a simple xorshift.
        // Real VFS implementations should use OS-provided randomness.
        let _ = cx; // Usage to silence unused variable warning
        let seq = DEFAULT_RANDOMNESS_CALL_SEQ.fetch_add(1, Ordering::Relaxed);
        let mut state: u64 = 0x5DEE_CE66_D1A4_F681 ^ seq.wrapping_mul(0x9E37_79B9_7F4A_7C15);
        for chunk in buf.chunks_mut(8) {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            let bytes = state.to_le_bytes();
            for (dst, &src) in chunk.iter_mut().zip(bytes.iter()) {
                *dst = src;
            }
        }
    }

    /// Return the current time as a Julian day number (days since noon
    /// on November 24, 4714 B.C.).
    fn current_time(&self, cx: &Cx) -> f64 {
        // Default: derive from `Cx` time capability (no ambient authority).
        cx.current_time_julian_day()
    }

    /// Returns true if this VFS operates entirely in-process memory.
    /// In-memory VFS backends can skip file locking, journal recovery,
    /// and other I/O-oriented work in the pager hot path.
    fn is_memory(&self) -> bool {
        false
    }

    /// Returns `true` if paths opened through this VFS live directly on the
    /// host OS filesystem namespace (so host-level sidecars such as OS
    /// namespace admission locks, hole markers, or `std::fs` probes refer to
    /// the same storage namespace as VFS paths).
    ///
    /// Defaults to `false` (fail-closed) so caller-provided, virtual,
    /// sandboxed, or recording VFS implementations never silently touch or
    /// fall back to host OS filesystem paths. Only built-in host OS VFS
    /// backends (`UnixVfs`, `IoUringVfs`, `WindowsVfs`) return `true`.
    fn uses_host_filesystem(&self) -> bool {
        false
    }

    /// Returns `true` if this VFS supports the native cross-process `-shm`
    /// WAL-index protocol (including `wal_reader_mark_exclusive_acquire`,
    /// `owns_external_wal_append_write`, and `lock_external_wal_recovery`).
    ///
    /// Defaults to `false` so custom and virtual VFS implementations work in
    /// WAL mode using pure VFS file I/O without requiring Unix `fcntl`-style
    /// shared-memory reader marks.
    fn supports_native_wal_shm(&self) -> bool {
        false
    }
}

impl<V: Vfs + ?Sized> Vfs for Arc<V> {
    type File = V::File;

    fn name(&self) -> &'static str {
        (**self).name()
    }

    fn open(
        &self,
        cx: &Cx,
        path: Option<&Path>,
        flags: VfsOpenFlags,
    ) -> Result<(Self::File, VfsOpenFlags)> {
        (**self).open(cx, path, flags)
    }

    fn open_with_expected_identity(
        &self,
        cx: &Cx,
        path: &Path,
        flags: VfsOpenFlags,
        expected_identity: FileIdentity,
    ) -> Result<(Self::File, VfsOpenFlags)> {
        (**self).open_with_expected_identity(cx, path, flags, expected_identity)
    }

    fn open_reserved_with_expected_identity(
        &self,
        cx: &Cx,
        path: &Path,
        flags: VfsOpenFlags,
        expected_identity: FileIdentity,
    ) -> Result<(Self::File, VfsOpenFlags)> {
        (**self).open_reserved_with_expected_identity(cx, path, flags, expected_identity)
    }

    fn delete(&self, cx: &Cx, path: &Path, sync_dir: bool) -> Result<()> {
        (**self).delete(cx, path, sync_dir)
    }

    fn sync_parent_directory(&self, cx: &Cx, path: &Path) -> Result<()> {
        (**self).sync_parent_directory(cx, path)
    }

    fn access(&self, cx: &Cx, path: &Path, flags: AccessFlags) -> Result<bool> {
        (**self).access(cx, path, flags)
    }

    fn path_entry_exists(&self, cx: &Cx, path: &Path) -> Result<bool> {
        (**self).path_entry_exists(cx, path)
    }

    fn path_file_identity(&self, cx: &Cx, path: &Path) -> Result<Option<FileIdentity>> {
        (**self).path_file_identity(cx, path)
    }

    fn path_file_identity_and_size(
        &self,
        cx: &Cx,
        path: &Path,
    ) -> Result<Option<(FileIdentity, Option<u64>)>> {
        (**self).path_file_identity_and_size(cx, path)
    }

    fn probe_foreign_wal_participation(
        &self,
        cx: &Cx,
        path: &Path,
    ) -> Result<ForeignWalParticipation> {
        (**self).probe_foreign_wal_participation(cx, path)
    }

    fn probe_foreign_shm_attachment(
        &self,
        cx: &Cx,
        path: &Path,
    ) -> Result<ForeignWalParticipation> {
        (**self).probe_foreign_shm_attachment(cx, path)
    }

    fn full_pathname(&self, cx: &Cx, path: &Path) -> Result<PathBuf> {
        (**self).full_pathname(cx, path)
    }

    fn randomness(&self, cx: &Cx, buf: &mut [u8]) {
        (**self).randomness(cx, buf);
    }

    fn current_time(&self, cx: &Cx) -> f64 {
        (**self).current_time(cx)
    }

    fn is_memory(&self) -> bool {
        (**self).is_memory()
    }

    fn uses_host_filesystem(&self) -> bool {
        (**self).uses_host_filesystem()
    }

    fn supports_native_wal_shm(&self) -> bool {
        (**self).supports_native_wal_shm()
    }
}

/// Observable terminal state of one tracked VFS write.
///
/// `Pending` is deliberately fail-closed: it means only that the write's
/// actual completion source has not reported a terminal result. It must never
/// be interpreted as proof that no bytes reached the file.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum VfsWriteCompletionState {
    /// The write has not yet reached a terminal completion source.
    Pending,
    /// The complete requested byte range was written.
    Success,
    /// The write terminated with an error or cancellation.
    ///
    /// This does not prove that zero bytes were written; a caller reconciling
    /// an append must still validate the on-disk interval before aborting it.
    Error,
}

impl VfsWriteCompletionState {
    const PENDING_CODE: u8 = 0;
    const SUCCESS_CODE: u8 = 1;
    const ERROR_CODE: u8 = 2;

    #[inline]
    const fn to_code(self) -> u8 {
        match self {
            Self::Pending => Self::PENDING_CODE,
            Self::Success => Self::SUCCESS_CODE,
            Self::Error => Self::ERROR_CODE,
        }
    }

    #[inline]
    const fn from_code(code: u8) -> Self {
        match code {
            Self::SUCCESS_CODE => Self::Success,
            Self::ERROR_CODE => Self::Error,
            _ => Self::Pending,
        }
    }
}

#[derive(Debug)]
struct VfsWriteCompletionInner {
    state: VfsWriteCompletionState,
    next_waiter_id: u64,
    waiters: Vec<(u64, Waker)>,
    terminal_relay: Option<(VfsWriteCompletion, VfsWriteCompletionState)>,
}

#[derive(Debug)]
struct VfsWriteCompletionShared {
    /// Atomic mirror of `inner.state` (`Pending` -> `Success` | `Error`, at
    /// most once). Allows `state()` and listener-free `complete_*()` calls on
    /// the hot WAL/sidecar write path to finish without locking `inner`
    /// (`bd-ih8ak`).
    state: AtomicU8,
    /// Set `SeqCst` before reading `state` whenever a waiter or terminal relay
    /// is attached under `inner.lock()`. Paired with `SeqCst` CAS + load in
    /// `complete()` (Dekker store-load ordering) so no waiter or relay can be
    /// missed.
    has_listeners: AtomicBool,
    inner: Mutex<VfsWriteCompletionInner>,
}

#[derive(Clone, Debug)]
enum VfsWriteCompletionRepr {
    AlreadySucceeded,
    AlreadyErrored,
    Tracked(Arc<VfsWriteCompletionShared>),
}

/// Cloneable observation handle for one VFS write operation.
///
/// Production VFS backends complete this token at the source that owns the
/// side effect: the blocking I/O closure on Unix and Windows, the io_uring CQE
/// driver on Linux, or the immediate in-memory mutation path. Consequently a
/// clone remains useful even when the future returned by
/// [`VfsFile::write_tracked`] is dropped before it can observe completion.
///
/// A token is single-use. The first terminal transition wins.
#[derive(Clone, Debug)]
pub struct VfsWriteCompletion {
    repr: VfsWriteCompletionRepr,
}

impl VfsWriteCompletion {
    /// Create a pending completion token for one logical write.
    #[must_use]
    pub fn new() -> Self {
        Self {
            repr: VfsWriteCompletionRepr::Tracked(Arc::new(VfsWriteCompletionShared {
                state: AtomicU8::new(VfsWriteCompletionState::PENDING_CODE),
                has_listeners: AtomicBool::new(false),
                inner: Mutex::new(VfsWriteCompletionInner {
                    state: VfsWriteCompletionState::Pending,
                    next_waiter_id: 0,
                    waiters: Vec::new(),
                    terminal_relay: None,
                }),
            })),
        }
    }

    /// Create an already-succeeded completion token without heap allocation
    /// (`bd-ih8ak` Lever 4: synchronous inline writes).
    #[must_use]
    #[inline]
    pub const fn already_succeeded() -> Self {
        Self {
            repr: VfsWriteCompletionRepr::AlreadySucceeded,
        }
    }

    /// Create an already-errored completion token without heap allocation
    /// (`bd-ih8ak` Lever 4: synchronous inline writes).
    #[must_use]
    #[inline]
    pub const fn already_errored() -> Self {
        Self {
            repr: VfsWriteCompletionRepr::AlreadyErrored,
        }
    }

    #[cfg(test)]
    fn shared_ref(&self) -> &Arc<VfsWriteCompletionShared> {
        match &self.repr {
            VfsWriteCompletionRepr::Tracked(shared) => shared,
            VfsWriteCompletionRepr::AlreadySucceeded | VfsWriteCompletionRepr::AlreadyErrored => {
                panic!("test expected tracked VfsWriteCompletion")
            }
        }
    }

    /// Return the currently observable state.
    #[must_use]
    #[inline]
    pub fn state(&self) -> VfsWriteCompletionState {
        match &self.repr {
            VfsWriteCompletionRepr::AlreadySucceeded => VfsWriteCompletionState::Success,
            VfsWriteCompletionRepr::AlreadyErrored => VfsWriteCompletionState::Error,
            VfsWriteCompletionRepr::Tracked(shared) => {
                VfsWriteCompletionState::from_code(shared.state.load(Ordering::Acquire))
            }
        }
    }

    /// Wait until the write reaches `Success` or `Error`.
    ///
    /// Dropping the returned future only unregisters that waiter. It neither
    /// cancels the write nor consumes the terminal result.
    #[must_use]
    pub fn wait(&self) -> VfsWriteCompletionWait {
        VfsWriteCompletionWait {
            completion: self.clone(),
            waiter_id: None,
        }
    }

    /// Record successful completion at the source that owns the write.
    ///
    /// Returns `true` when this call performed the terminal transition.
    #[doc(hidden)]
    pub fn complete_success(&self) -> bool {
        self.complete(VfsWriteCompletionState::Success)
    }

    /// Record failed or cancelled completion at the source that owns the write.
    ///
    /// Returns `true` when this call performed the terminal transition.
    #[doc(hidden)]
    pub fn complete_error(&self) -> bool {
        self.complete(VfsWriteCompletionState::Error)
    }

    /// Create a child whose source completion terminates this token as Error.
    ///
    /// Fault wrappers use this for intentional partial writes: the lower
    /// backend still owns the completion instant, while the outer operation
    /// can never truthfully report full-write success.
    #[doc(hidden)]
    #[must_use]
    pub fn error_mapped_child(&self) -> Self {
        match &self.repr {
            VfsWriteCompletionRepr::AlreadySucceeded | VfsWriteCompletionRepr::AlreadyErrored => {
                Self::new()
            }
            VfsWriteCompletionRepr::Tracked(_) => Self {
                repr: VfsWriteCompletionRepr::Tracked(Arc::new(VfsWriteCompletionShared {
                    state: AtomicU8::new(VfsWriteCompletionState::PENDING_CODE),
                    has_listeners: AtomicBool::new(true),
                    inner: Mutex::new(VfsWriteCompletionInner {
                        state: VfsWriteCompletionState::Pending,
                        next_waiter_id: 0,
                        waiters: Vec::new(),
                        terminal_relay: Some((self.clone(), VfsWriteCompletionState::Error)),
                    }),
                })),
            },
        }
    }

    /// Track a prefix write without completing this logical write on success.
    ///
    /// Disarm the returned guard after the prefix finishes and the operation
    /// continues. If it is dropped instead, this token becomes `Error` only
    /// after the child's actual write source terminates. This keeps a cancelled
    /// multi-write operation in doubt while an accepted prefix can still write.
    #[doc(hidden)]
    #[must_use]
    pub fn deferred_error_child(&self) -> VfsWriteCompletionErrorRelay {
        VfsWriteCompletionErrorRelay {
            source: Self::new(),
            target: Some(self.clone()),
        }
    }

    fn complete(&self, terminal: VfsWriteCompletionState) -> bool {
        debug_assert_ne!(terminal, VfsWriteCompletionState::Pending);
        let VfsWriteCompletionRepr::Tracked(shared) = &self.repr else {
            return false;
        };
        // Fast path (`bd-ih8ak`): atomically claim the single `Pending -> terminal`
        // transition. When no waiter or terminal relay was ever registered
        // (`has_listeners == false` under `SeqCst` Dekker pairing), we avoid
        // locking `inner`, cloning `Arc`, and constructing a wake queue.
        if shared
            .state
            .compare_exchange(
                VfsWriteCompletionState::PENDING_CODE,
                terminal.to_code(),
                Ordering::SeqCst,
                Ordering::Acquire,
            )
            .is_err()
        {
            return false;
        }
        if !shared.has_listeners.load(Ordering::SeqCst) {
            return true;
        }
        self.complete_listeners_slow(terminal);
        true
    }

    #[cold]
    #[inline(never)]
    fn complete_listeners_slow(&self, terminal: VfsWriteCompletionState) {
        // Walk the relay chain iteratively and publish every mapped terminal
        // state before invoking any waker. Wakers are arbitrary user code: one
        // that re-enters an outer token must already observe its terminal
        // state, and one that panics must not strand an outer partial-write
        // token in `Pending`. Iteration also keeps deep relay chains off the
        // native stack.
        let mut completion = self.clone();
        let mut next_terminal = terminal;
        let mut already_claimed = true;
        let mut wake_queue = Vec::new();

        while let VfsWriteCompletionRepr::Tracked(shared) = &completion.repr {
            if !already_claimed
                && shared
                    .state
                    .compare_exchange(
                        VfsWriteCompletionState::PENDING_CODE,
                        next_terminal.to_code(),
                        Ordering::SeqCst,
                        Ordering::Acquire,
                    )
                    .is_err()
            {
                break;
            }
            already_claimed = false;
            let (waiters, terminal_relay) = {
                let mut inner = shared
                    .inner
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                inner.state = next_terminal;
                (
                    std::mem::take(&mut inner.waiters),
                    inner.terminal_relay.take(),
                )
            };
            // Reuse the first token's waiter list so the common unrelayed
            // completion allocates nothing beyond what it already owned.
            if wake_queue.is_empty() {
                wake_queue = waiters;
            } else {
                wake_queue.extend(waiters);
            }
            let Some((relay, mapped_terminal)) = terminal_relay else {
                break;
            };
            completion = relay;
            next_terminal = mapped_terminal;
        }

        for (_, waiter) in wake_queue {
            waiter.wake();
        }
    }
}

impl Default for VfsWriteCompletion {
    fn default() -> Self {
        Self::new()
    }
}

/// Defers an abandoned prefix's error until its physical write has terminated.
///
/// The source is created with this guard and cannot acquire another outgoing
/// relay. Linking only that fresh child to its parent prevents relay cycles and
/// preserves any error mappings installed by lower-level fault wrappers.
#[doc(hidden)]
#[derive(Debug)]
pub struct VfsWriteCompletionErrorRelay {
    source: VfsWriteCompletion,
    target: Option<VfsWriteCompletion>,
}

impl VfsWriteCompletionErrorRelay {
    /// Return the token passed to the prefix's actual write source.
    #[must_use]
    pub fn completion(&self) -> VfsWriteCompletion {
        self.source.clone()
    }

    /// Keep the parent pending after a successful prefix so later writes can run.
    pub fn disarm(mut self) {
        self.target = None;
    }
}

impl Drop for VfsWriteCompletionErrorRelay {
    fn drop(&mut self) {
        let Some(target) = self.target.take() else {
            return;
        };
        let VfsWriteCompletionRepr::Tracked(source_shared) = &self.source.repr else {
            target.complete_error();
            return;
        };
        let mut source = source_shared
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        // Dekker store-load pairing with `complete()`: publish `has_listeners`
        // (`SeqCst`) before reading `state` (`SeqCst`) while holding `inner`.
        source_shared.has_listeners.store(true, Ordering::SeqCst);
        let atomic_state =
            VfsWriteCompletionState::from_code(source_shared.state.load(Ordering::SeqCst));
        if atomic_state == VfsWriteCompletionState::Pending
            && source.state == VfsWriteCompletionState::Pending
        {
            // No API exposes an arbitrary relay assignment: only this guard
            // can link its fresh source. Existing mapped children point into
            // it, never out of it.
            debug_assert!(source.terminal_relay.is_none());
            source.terminal_relay = Some((target, VfsWriteCompletionState::Error));
        } else {
            // A terminal source can no longer write. Release its lock before
            // completing the parent, whose wakers may re-enter either token.
            drop(source);
            target.complete_error();
        }
    }
}

/// Source-owned guard that fails closed if an accepted write is abandoned.
///
/// Blocking-pool cancellation can discard a queued closure before executing
/// it, and driver teardown can discard an uncompleted request. Keeping this
/// guard with that source ensures those paths terminate as `Error` instead of
/// leaving a caller-retained token pending forever.
#[cfg(not(target_arch = "wasm32"))]
#[derive(Debug)]
pub(crate) struct VfsWriteCompletionSource {
    completion: VfsWriteCompletion,
    armed: bool,
}

#[cfg(not(target_arch = "wasm32"))]
impl VfsWriteCompletionSource {
    pub(crate) fn new(completion: VfsWriteCompletion) -> Self {
        Self {
            completion,
            armed: true,
        }
    }

    pub(crate) fn complete_success(&mut self) {
        self.completion.complete_success();
        self.armed = false;
    }

    pub(crate) fn complete_error(&mut self) {
        self.completion.complete_error();
        self.armed = false;
    }
}

#[cfg(not(target_arch = "wasm32"))]
impl Drop for VfsWriteCompletionSource {
    fn drop(&mut self) {
        if self.armed {
            self.completion.complete_error();
        }
    }
}

/// Cancel-safe future returned by [`VfsWriteCompletion::wait`].
#[derive(Debug)]
pub struct VfsWriteCompletionWait {
    completion: VfsWriteCompletion,
    waiter_id: Option<u64>,
}

impl std::future::Future for VfsWriteCompletionWait {
    type Output = VfsWriteCompletionState;

    fn poll(mut self: std::pin::Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.as_mut().get_mut();
        let completion_shared = match &this.completion.repr {
            VfsWriteCompletionRepr::AlreadySucceeded => {
                return Poll::Ready(VfsWriteCompletionState::Success);
            }
            VfsWriteCompletionRepr::AlreadyErrored => {
                return Poll::Ready(VfsWriteCompletionState::Error);
            }
            VfsWriteCompletionRepr::Tracked(shared) => {
                if this.waiter_id.is_none() {
                    let current =
                        VfsWriteCompletionState::from_code(shared.state.load(Ordering::Acquire));
                    if current != VfsWriteCompletionState::Pending {
                        return Poll::Ready(current);
                    }
                }
                Arc::clone(shared)
            }
        };
        // Cloning and dropping a user-provided RawWaker can execute arbitrary
        // code. Clone before taking the mutex, then carry every replaced or
        // removed waker out of the critical section before destroying it.
        let mut incoming_waker = Some(cx.waker().clone());
        let (poll, retired_waker) = {
            let mut inner = completion_shared
                .inner
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            completion_shared
                .has_listeners
                .store(true, Ordering::SeqCst);
            let atomic_state =
                VfsWriteCompletionState::from_code(completion_shared.state.load(Ordering::SeqCst));
            let effective_state = if atomic_state == VfsWriteCompletionState::Pending {
                inner.state
            } else {
                atomic_state
            };
            if effective_state != VfsWriteCompletionState::Pending {
                let retired_waker = this.waiter_id.take().and_then(|waiter_id| {
                    inner
                        .waiters
                        .iter()
                        .position(|(registered_id, _)| *registered_id == waiter_id)
                        .map(|index| inner.waiters.swap_remove(index).1)
                });
                (Poll::Ready(effective_state), retired_waker)
            } else if let Some(waiter_id) = this.waiter_id {
                let (_, registered_waker) = inner
                    .waiters
                    .iter_mut()
                    .find(|(registered_id, _)| *registered_id == waiter_id)
                    .expect("pending completion waiter must remain registered");
                let retired_waker = if registered_waker.will_wake(cx.waker()) {
                    None
                } else {
                    Some(std::mem::replace(
                        registered_waker,
                        incoming_waker
                            .take()
                            .expect("incoming completion waker must be available"),
                    ))
                };
                (Poll::Pending, retired_waker)
            } else {
                let waiter_id = loop {
                    let candidate = inner.next_waiter_id;
                    inner.next_waiter_id = inner.next_waiter_id.wrapping_add(1);
                    if inner
                        .waiters
                        .iter()
                        .all(|(registered_id, _)| *registered_id != candidate)
                    {
                        break candidate;
                    }
                };
                inner.waiters.push((
                    waiter_id,
                    incoming_waker
                        .take()
                        .expect("incoming completion waker must be available"),
                ));
                this.waiter_id = Some(waiter_id);
                (Poll::Pending, None)
            }
        };
        drop(retired_waker);
        drop(incoming_waker);
        poll
    }
}

impl Drop for VfsWriteCompletionWait {
    fn drop(&mut self) {
        let Some(waiter_id) = self.waiter_id.take() else {
            return;
        };
        let VfsWriteCompletionRepr::Tracked(shared) = &self.completion.repr else {
            return;
        };
        let retired_waker = {
            let mut inner = shared
                .inner
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            inner
                .waiters
                .iter()
                .position(|(registered_id, _)| *registered_id == waiter_id)
                .map(|index| inner.waiters.swap_remove(index).1)
        };
        drop(retired_waker);
    }
}

/// A file handle opened by a VFS.
///
/// Corresponds to C SQLite's `sqlite3_file` + `sqlite3_io_methods`.
pub trait VfsFile: Send + Sync {
    /// Close the file.
    ///
    /// After this call, the file handle should not be used.
    fn close(&mut self, cx: &Cx) -> Result<()>;

    /// Return the identity of the filesystem object held by this open handle.
    ///
    /// Implementations must derive this from the open descriptor (or from
    /// descriptor metadata captured at open time), never by resolving the
    /// current pathname. The default is `None` for custom backends that cannot
    /// provide a stable comparable identity.
    fn file_identity(&self) -> Result<Option<FileIdentity>> {
        Ok(None)
    }

    /// Re-derive this handle's identity from the live descriptor.
    ///
    /// GH#416: some filesystems number a file by its first data cluster
    /// (macOS `msdosfs`), so a zero-length file carries a placeholder
    /// `st_ino` that changes on its first write. A backend whose
    /// [`Self::file_identity`] is a snapshot taken at open time must re-read
    /// the descriptor here and, when the identity moved, re-key any
    /// process-wide state it coalesces by identity so later opens of the same
    /// file converge on the same lock domain. The default returns the cached
    /// identity unchanged, which is correct for every backend whose identity
    /// is stable for the life of an open descriptor.
    fn refresh_file_identity(&self) -> Result<Option<FileIdentity>> {
        self.file_identity()
    }

    /// Read `buf.len()` bytes starting at byte offset `offset`.
    ///
    /// Returns the number of bytes actually read. If fewer bytes are read
    /// than requested (short read), the remaining bytes in `buf` are zeroed.
    fn read<'a>(
        &'a self,
        cx: &'a Cx,
        buf: &'a mut [u8],
        offset: u64,
    ) -> impl std::future::Future<Output = Result<usize>> + Send + 'a;

    /// Fill a fixed-size record across positive short reads. Return the actual
    /// byte count at EOF so the caller can distinguish a torn record from a
    /// complete one. A later I/O error propagates even after partial progress.
    fn read_fully<'a>(
        &'a self,
        cx: &'a Cx,
        buf: &'a mut [u8],
        offset: u64,
    ) -> impl std::future::Future<Output = Result<usize>> + Send + 'a {
        async move {
            let mut total = self.read(cx, buf, offset).await?;
            while total != 0 && total < buf.len() {
                let next = offset
                    .checked_add(u64::try_from(total).map_err(|_| FrankenError::DatabaseFull)?)
                    .ok_or(FrankenError::DatabaseFull)?;
                let count = self.read(cx, &mut buf[total..], next).await?;
                if count == 0 {
                    break;
                }
                total += count;
            }
            Ok(total)
        }
    }

    /// Single-call positional read for regular files (`bd-ih8ak`).
    ///
    /// Unlike [`Self::read`], a Unix regular-file backend issues one blocking
    /// positional read (retrying only `EINTR`) rather than looping for a second
    /// `0`-byte EOF syscall after a short read. Callers that only take a fast
    /// path when a single read returns an exact expected tail length (and fall
    /// back to full scanning otherwise) avoid one redundant EOF syscall per
    /// probe. The default implementation delegates to [`Self::read`].
    fn read_once_regular<'a>(
        &'a self,
        cx: &'a Cx,
        buf: &'a mut [u8],
        offset: u64,
    ) -> impl std::future::Future<Output = Result<usize>> + Send + 'a {
        self.read(cx, buf, offset)
    }

    /// Synchronous single-syscall fast path for [`Self::read_once_regular`]
    /// (`bd-ih8ak` Lever 4).
    ///
    /// Returns `Some(result)` when the backend completed the bounded positional
    /// read synchronously on the calling thread, or `None` when the caller
    /// should fall back to `.read_once_regular(cx, buf, offset).await`.
    fn try_read_once_regular_sync(
        &self,
        _cx: &Cx,
        _buf: &mut [u8],
        _offset: u64,
    ) -> Option<Result<usize>> {
        None
    }

    /// Maximum payload byte length for which [`Self::try_write_inline_sync`]
    /// is guaranteed to execute synchronously (`Some(...)`) rather than
    /// deferring to the async `write` path (`0` = unsupported).
    fn inline_sync_write_max_bytes(&self) -> usize {
        0
    }

    /// Synchronous inline fast path for [`Self::write`] / [`Self::write_tracked`]
    /// (`bd-ih8ak` Lever 4).
    ///
    /// Returns `Some(result)` when the backend completed the bounded positional
    /// write synchronously at the syscall site with no lingering background
    /// side effect, or `None` when the caller must use the async write path.
    fn try_write_inline_sync(&self, _cx: &Cx, _buf: &[u8], _offset: u64) -> Option<Result<()>> {
        None
    }

    /// The descriptor this handle reads through, for positional reads by
    /// threads outside the connection while the handle stays open: readers
    /// of one committed snapshot of the file (bd-w4pr1.13.11).
    ///
    /// Such a reader gets the bytes a `pread` returns and nothing else: no
    /// locking, cancellation or metrics. `None`, the default, for a backend
    /// without such a descriptor or one whose [`Self::read`] returns other
    /// bytes than the descriptor holds.
    fn positional_reader(&self) -> Option<Arc<std::fs::File>> {
        None
    }

    /// For a file held in process memory, a reader of its bytes that threads
    /// outside the connection can share: what [`Self::positional_reader`] is
    /// for a file on disk, for readers of one committed snapshot of an
    /// in-memory database (bd-w4pr1.13.11.2).
    ///
    /// `None`, the default, for any other backend, and whenever another
    /// handle could change the bytes between the caller's snapshot and the
    /// reader. A reader fails every read once the file changes.
    fn memory_reader(&self) -> Option<crate::memory::MemoryFileReader> {
        None
    }

    /// Write `buf` starting at byte offset `offset`.
    fn write<'a>(
        &'a self,
        cx: &'a Cx,
        buf: &'a [u8],
        offset: u64,
    ) -> impl std::future::Future<Output = Result<()>> + Send + 'a;

    /// Write `buf` and report terminal side-effect completion through `completion`.
    ///
    /// The ordinary [`Self::write`] contract is unchanged. This additive path
    /// lets durability coordinators retain an observation handle when their
    /// caller future is externally dropped. Backends whose hidden side effect
    /// outlives their returned future must override this method and complete
    /// the token at that hidden source. The conservative default can remain
    /// `Pending` after such a drop; callers must treat that as in-doubt.
    fn write_tracked<'a>(
        &'a self,
        cx: &'a Cx,
        buf: &'a [u8],
        offset: u64,
        completion: VfsWriteCompletion,
    ) -> impl std::future::Future<Output = Result<()>> + Send + 'a {
        async move {
            let result = self.write(cx, buf, offset).await;
            if result.is_ok() {
                completion.complete_success();
            } else {
                completion.complete_error();
            }
            result
        }
    }

    /// Write an owned `buf` starting at byte offset `offset`.
    ///
    /// Backends that dispatch large writes onto a blocking thread pool or async
    /// submission ring can override this method to move `buf` directly into the
    /// worker without allocating and copying a second `Vec<u8>`.
    fn write_owned<'a>(
        &'a self,
        cx: &'a Cx,
        buf: Vec<u8>,
        offset: u64,
    ) -> impl std::future::Future<Output = Result<()>> + Send + 'a {
        async move { self.write(cx, &buf, offset).await }
    }

    /// Write an owned `buf` and report terminal side-effect completion through `completion`.
    ///
    /// Backends that dispatch large writes onto a blocking thread pool or async
    /// submission ring can override this method to move `buf` directly into the
    /// worker without allocating and copying a second `Vec<u8>`.
    fn write_owned_tracked<'a>(
        &'a self,
        cx: &'a Cx,
        buf: Vec<u8>,
        offset: u64,
        completion: VfsWriteCompletion,
    ) -> impl std::future::Future<Output = Result<()>> + Send + 'a {
        async move { self.write_tracked(cx, &buf, offset, completion).await }
    }

    /// Write multiple page-sized buffers in one logical operation.
    ///
    /// The default implementation preserves existing semantics by issuing the
    /// writes sequentially through [`Self::write`]. VFS backends may override
    /// this to amortize locking or syscall overhead for hot pager commit paths.
    fn write_page_batch<'a>(
        &'a self,
        cx: &'a Cx,
        writes: &'a [(u64, &'a [u8])],
    ) -> impl std::future::Future<Output = Result<()>> + Send + 'a {
        async move {
            for (offset, data) in writes {
                self.write(cx, data, *offset).await?;
            }
            Ok(())
        }
    }

    /// Truncate the file to `size` bytes.
    fn truncate(&mut self, cx: &Cx, size: u64) -> Result<()>;

    /// Sync the file contents to stable storage.
    ///
    /// `flags` indicates the type of sync (normal, full, data-only).
    fn sync(&mut self, cx: &Cx, flags: SyncFlags) -> Result<()>;

    /// Durability-intent sync with per-filesystem policy.
    ///
    /// Callers express *what* must be durable (`SyncKind`); the VFS maps
    /// it to the correct platform syscall. Default delegates to `sync()`
    /// with `DATAONLY` / `FULL` flags; platform VFS backends override for
    /// filesystem-specific behaviour (F_FULLFSYNC on APFS, etc.).
    fn durable_sync(&mut self, cx: &Cx, kind: SyncKind) -> Result<()> {
        let flags = match kind {
            SyncKind::DataOnly => SyncFlags::DATAONLY,
            SyncKind::DataAndMetadata | SyncKind::FullDurable => SyncFlags::FULL,
        };
        self.sync(cx, flags)
    }

    /// Return the current file size in bytes.
    fn file_size(&self, cx: &Cx) -> Result<u64>;

    /// Acquire a file lock at the given level.
    ///
    /// SQLite's five-level locking: None < Shared < Reserved < Pending < Exclusive.
    fn lock(&mut self, cx: &Cx, level: LockLevel) -> Result<()>;

    /// Release the file lock to the given level.
    fn unlock(&mut self, cx: &Cx, level: LockLevel) -> Result<()>;

    /// Acquire the external writer fence for one physical WAL append.
    ///
    /// This belongs inside the ordered flush interval, never transaction
    /// preparation. Native backends exclude stock WAL writers through WRITE
    /// and retain their existing native appender fence. Memory backends must
    /// preserve their non-serializing lock-state semantics.
    ///
    /// Acquire the main-file writer level before WRITE. WAL slot acquisition
    /// must be nonblocking: stock SQLite may acquire CKPT before WRITE.
    /// Borrowed WAL claims prohibit waiting on a main-file upgrade, including
    /// claims held by sibling handles that share process-wide POSIX ownership.
    /// Native backoff must release bookkeeping mutexes so those owners can
    /// finish or restore their own attempts.
    ///
    /// Arm the exact prior main-file level and newly acquired WRITE ownership
    /// before the first side effect. An existing shared-snapshot attempt may
    /// enclose this attempt; another append or maintenance attempt may not.
    /// Every outcome, including partial acquisition failure, must be restored
    /// through [`Self::restore_external_wal_append_attempt`].
    fn lock_external_wal_append(&mut self, cx: &Cx) -> Result<()>;

    /// Whether the last [`Self::lock_external_wal_append`] on this handle was
    /// refused because another handle of this process holds the write as a
    /// transaction-level reservation (`BEGIN IMMEDIATE`/`EXCLUSIVE`, an
    /// escalated or serialized writer: its RESERVED and, since bd-kw1zu, the
    /// WAL WRITE slot taken with it), which its owner keeps across statements.
    /// A sibling holding WRITE only for its own append or maintenance window
    /// is not one, and neither is another process.
    ///
    /// bd-mc5pp: the group-commit flush may run under a caller's commit
    /// registry guard, and a transaction-level holder can be waiting for that
    /// guard at its own COMMIT. Such a refusal must not be waited out inside
    /// the flush; the caller's retry, which releases the guard, does the
    /// waiting instead. Backends without in-process lock ownership report
    /// false.
    fn external_wal_append_blocked_by_local_transaction(&self) -> bool {
        false
    }

    /// Whether this handle owns a complete, fresh physical append WRITE claim.
    ///
    /// This query never acquires a lock, maps SHM, or creates a file. True
    /// requires the exact append attempt to have completed, with native WRITE
    /// newly acquired by it or held by this handle's own transaction-level
    /// write reservation since its begin (bd-kw1zu), and the live ownership
    /// ledger still naming this handle. Any other preowned WRITE, partial
    /// acquisition, restoration in progress, and cleanup-only descriptor
    /// transfer are not append authority.
    /// Unsupported backends must explicitly refuse this native capability.
    fn owns_external_wal_append_write(&self, cx: &Cx) -> Result<bool>;

    /// Whether no connection, in this process or any other, holds the WAL
    /// WRITE lock of this file's mapped `-shm` right now (GH#534).
    ///
    /// Takes WRITE without waiting and releases it before returning; it never
    /// leaves a claim behind. A writer holds WRITE from its first appended
    /// frame until it has published the shared index, so a committed WAL tail
    /// that the index does not list while WRITE is free was left by a writer
    /// that died between its WAL sync and its publication. Backends that
    /// cannot answer refuse with `Unsupported`; callers then treat WRITE as
    /// held and never start a recovery on its account.
    fn wal_write_lock_is_free(&self, _cx: &Cx) -> Result<bool> {
        Err(FrankenError::Unsupported)
    }

    /// Whether a lock owner other than this process's handles of the file
    /// (another process, or a stock SQLite library linked into this one)
    /// holds any lock on the main file's SQLite shared-lock range right now.
    ///
    /// Every WAL connection, stock or fsqlite, keeps a SHARED claim there for
    /// as long as it is attached, so `false` is what lets stock's
    /// `sqlite3WalClose` take EXCLUSIVE and fold the WAL in at close: no other
    /// connection of another owner is attached (bd-reality-check-1022-llk6g.5.7).
    /// Takes no lock and never waits. Backends that cannot answer refuse with
    /// `Unsupported`.
    fn main_file_attached_elsewhere(&self, _cx: &Cx) -> Result<bool> {
        Err(FrankenError::Unsupported)
    }

    /// Restore an append attempt without releasing its enclosing snapshot.
    ///
    /// This must be idempotent before acquisition and after success or failure.
    /// Retain the exact owner of every failed raw unlock for retry, and release
    /// only WRITE ownership newly acquired by this attempt. Close must restore
    /// this inner attempt before its enclosing shared-snapshot attempt.
    /// Release newly acquired WRITE before restoring the main-file baseline;
    /// attempt both releases independently and retain every failed obligation.
    fn restore_external_wal_append_attempt(&mut self, cx: &Cx) -> Result<()>;

    /// Acquire the cross-process SHARED fence used while capturing a coherent
    /// main-database snapshot.
    ///
    /// The backend must publish an exact attempt marker before its first raw
    /// lock side effect. A clean or partial acquisition error retains that
    /// marker until [`Self::restore_external_shared_snapshot_attempt`]
    /// succeeds.
    fn lock_external_shared_snapshot(&mut self, cx: &Cx) -> Result<()>;

    /// Restore the exact baseline of an external shared-snapshot attempt.
    ///
    /// This is an attempt obligation, not an ordinary unlock. It must be safe
    /// before any raw lock was acquired, after clean or partial acquisition
    /// failure, after success, and on repeated calls. An error must retain
    /// enough exact backend state for a later retry.
    fn restore_external_shared_snapshot_attempt(&mut self, cx: &Cx) -> Result<()>;

    /// Acquire the cross-process fence for an operation that replaces the
    /// complete main-database image in place.
    ///
    /// The backend must record the requested journal mode, exact prior main
    /// lock level, and only the WAL slots newly acquired by this attempt before
    /// returning control to the caller.
    /// Acquire the main-file level, then WRITE, then CKPT; acquire supplemental
    /// reader/recovery gates only after that prefix. All WAL probes are
    /// nonblocking. Restore supplemental gates before the outer fence, and
    /// restore the outer fence in reverse order without losing failed claims.
    fn lock_external_maintenance(&mut self, cx: &Cx, wal_mode: bool) -> Result<()>;

    /// Acquire the fence to roll a hot rollback journal back.
    ///
    /// The surfaces are those of [`Self::lock_external_maintenance`], and so is
    /// the restoration. As in SQLite, RESERVED is passed over on the way to
    /// EXCLUSIVE: a reader takes a journal beside a held RESERVED for that of a
    /// live writer, and would read the database before it is rolled back. A
    /// refusal is reported at once, because a holder of PENDING that waits
    /// would keep a writer from its commit.
    ///
    /// The default takes the ordinary fence; see
    /// [`Self::live_writer_owns_rollback_journal`].
    fn lock_external_rollback_recovery(&mut self, cx: &Cx, wal_mode: bool) -> Result<()> {
        self.lock_external_maintenance(cx, wal_mode)
    }

    /// Whether the rollback journal beside this file belongs to a live writer,
    /// so that the database is good to read under SHARED.
    ///
    /// RESERVED proves that only where a recovery never takes it
    /// ([`Self::lock_external_rollback_recovery`]). The default answers `false`,
    /// and the caller goes by the journal alone.
    fn live_writer_owns_rollback_journal(&self, _cx: &Cx) -> Result<bool> {
        Ok(false)
    }

    /// Acquire an appender-excluding fence for a WAL checkpoint.
    ///
    /// Unlike whole-image replacement, a checkpoint also observes the WAL
    /// reader horizon and acquires the backfill/reset gates before mutating
    /// protected pages. A backend may therefore admit idle WAL attachments
    /// while excluding both native and stock appenders. The conservative
    /// default retains the whole-image fence. Restore every attempt through
    /// [`Self::restore_external_maintenance_attempt`], including failures.
    fn lock_external_wal_checkpoint(&mut self, cx: &Cx) -> Result<()> {
        self.lock_external_maintenance(cx, true)
    }

    /// Acquire a checkpointer-only fence for a `PASSIVE` WAL checkpoint.
    ///
    /// Matches SQLite's `SQLITE_CHECKPOINT_PASSIVE`: acquires `WAL_CKPT_LOCK`
    /// (plus main-file `SHARED`) without `WAL_WRITE_LOCK` or main-file
    /// `RESERVED`, allowing concurrent writers in other processes to keep
    /// appending to the WAL while backfill and `fsync` run. Peer checkpointers,
    /// WAL reset, and recovery all take `WAL_CKPT_LOCK` and remain excluded.
    /// The conservative default delegates to [`Self::lock_external_wal_checkpoint`].
    /// Restore every attempt through [`Self::restore_external_maintenance_attempt`],
    /// including failures.
    fn lock_external_wal_passive_checkpoint(&mut self, cx: &Cx) -> Result<()> {
        self.lock_external_wal_checkpoint(cx)
    }

    /// Acquire the exclusive surfaces needed to rebuild a WAL index.
    ///
    /// Establish the checkpoint WRITE/CKPT and main-file appender fence,
    /// then RECOVER and every reader slot, including the database-only slot.
    /// Record an exact maintenance attempt before the first lock side effect.
    /// Preserve pre-existing main and SHM claims; only newly acquired claims
    /// belong to this attempt. Refuse overlapping maintenance, append, or
    /// shared-snapshot attempts instead of nesting another owner.
    ///
    /// Restore every outcome through
    /// [`Self::restore_external_maintenance_attempt`]. A backend unable to
    /// establish these surfaces must return an error without claiming success.
    /// This operation grants lock ownership only; it neither rebuilds nor
    /// publishes a WAL index. Callers must settle protected WAL-index mutations
    /// before restoring; this owner tracks locks, not publication completion.
    /// SHM must not be unmapped while the attempt is armed.
    fn lock_external_wal_recovery(&mut self, cx: &Cx) -> Result<()>;

    /// Restore the exact baseline of an external maintenance acquisition
    /// attempt.
    ///
    /// This is deliberately distinct from strict ordinary SHM unlocks. The
    /// backend-owned attempt marker is authoritative about whether WAL
    /// surfaces participated; callers cannot supply a second, possibly stale
    /// mode. Restoration must be idempotent before acquisition, after clean or
    /// partial failure, after success, and across retries. Every retained
    /// independent surface is attempted even if another restoration fails.
    /// WAL maintenance has an inner phase: record and restore newly acquired
    /// RECOVER, backfill, reset, and temporary reader-horizon claims before
    /// the outer checkpoint and main-file fences. Failure in
    /// that inner phase retains every outer fence for retry; once it drains,
    /// the outer surfaces again restore independently. Each successfully
    /// restored claim is forgotten only after its raw unlock or downgrade
    /// succeeds, preserving any pre-existing ownership.
    fn restore_external_maintenance_attempt(&mut self, cx: &Cx) -> Result<()>;

    /// Check if another process holds a reserved lock.
    ///
    /// Returns true if a RESERVED or higher lock is held by another connection.
    fn check_reserved_lock(&self, cx: &Cx) -> Result<bool>;

    /// Whether this handle's byte-range / OFD advisory locking silently
    /// degraded to a coarse whole-file `flock(2)` fallback.
    ///
    /// Some filesystems — network mounts (AFP/SMB/NFS on Darwin) and pre-10.12
    /// kernels — reject byte-range / OFD `fcntl` locks with `EINVAL`/`ENOTSUP`.
    /// The Unix backend then falls back to whole-file `flock(2)`, which is
    /// correct where `flock` is actually enforced but forfeits byte-range
    /// writer concurrency — and, on the network mounts where the fallback is
    /// *selected*, may not exclude across hosts at all. The downgrade is
    /// otherwise invisible: acquisition returns success identically in both
    /// modes.
    ///
    /// This accessor lets a caller that requires real cross-host exclusion
    /// detect the degraded handle and refuse it (or warn the user). The
    /// observation is only meaningful after at least one lock has been acquired
    /// on the handle; before that it conservatively reports `false`.
    ///
    /// Returns `false` for backends that never fall back: Linux keeps
    /// byte-range locks, and in-memory / other custom backends do not use
    /// `flock`. Only the Unix backend overrides this (GH #343 / bd-qll76).
    fn locking_downgraded_to_whole_file_flock(&self) -> bool {
        false
    }

    /// Whether this handle holds the main-file SHARED read lock it keeps for
    /// the whole life of its WAL shared-memory attachment. While held, no other
    /// process can take EXCLUSIVE: it cannot leave WAL mode, write in rollback
    /// mode, leave a hot journal, or unlink the WAL beneath this process —
    /// which is what lets a WAL reader trust an unchanged WAL-index header.
    /// Conservatively `false` for backends that do not track it.
    fn holds_main_wal_lifetime_read_lock(&self) -> bool {
        false
    }

    /// bd-sz9j5: take the main-file read claim that this handle's WAL
    /// shared-memory attachment holds for its lifetime (see
    /// [`Self::holds_main_wal_lifetime_read_lock`]) now, before the WAL is
    /// attached, when the file header says WAL mode. Returns whether the claim
    /// is held. A non-WAL file is left unclaimed.
    ///
    /// A joiner calls this before namespace admission releases its gate. In
    /// between, it would otherwise show other processes only its namespace
    /// `use` lock, the lock signature of a pre-0.4 engine, and a third opener
    /// could refuse with `IncompatiblePeerEngine` if the last established
    /// peer exited during that window. The later attachment reuses this claim;
    /// close and `shm_unmap` release it. Backends without the claim do nothing.
    fn claim_wal_lifetime_before_join(&mut self, _cx: &Cx) -> Result<bool> {
        Ok(false)
    }

    /// Promote an already-held `LockLevel::Shared` lock on the main database
    /// file into the WAL-lifetime read claim without releasing and reacquiring
    /// `SHARED` (`bd-w4pr1.13.10`). Returns `true` when the claim is held.
    fn promote_held_shared_to_wal_lifetime_claim(&mut self) -> Result<bool> {
        Ok(false)
    }

    /// Return the sector size for this file.
    ///
    /// The sector size is the minimum write granularity for the underlying
    /// storage. Defaults to 4096 bytes.
    fn sector_size(&self) -> u32 {
        4096
    }

    /// Return device characteristics flags.
    ///
    /// These flags describe capabilities of the underlying storage device,
    /// such as whether it supports atomic writes. Returns 0 for no special
    /// characteristics.
    fn device_characteristics(&self) -> u32 {
        0
    }

    // --- Shared-memory methods (required for WAL mode) ---

    /// Map a region of shared memory. `region` is a 0-based index of 32KB
    /// regions. If `extend` is true and the region does not exist, create it.
    /// Returns a safe [`ShmRegion`] handle with bounds-checked accessors.
    /// (Equivalent to sqlite3_io_methods.xShmMap)
    fn shm_map(&mut self, cx: &Cx, region: u32, size: u32, extend: bool) -> Result<ShmRegion>;

    /// `shm_map(cx, region, size, false)` for a caller that maps on every
    /// transaction, such as a reader observing the WAL-index header or a
    /// commit appending to the index's last segment.
    ///
    /// A handle may return an alias that it validated against the `-shm`
    /// file's length (as `shm_map` does) without a system call, while it has
    /// held its WAL-lifetime and DMS claims continuously since. Under the
    /// SQLite protocol nothing shrinks a `-shm` whose DMS byte any process
    /// holds SHARED: only a first attacher holding it EXCLUSIVE truncates.
    /// Stock maps a region once per connection and reads it through a cached
    /// pointer after that (bd-w5de1). The default always maps.
    fn shm_map_attached(&mut self, cx: &Cx, region: u32, size: u32) -> Result<ShmRegion> {
        self.shm_map(cx, region, size, false)
    }

    /// Map a dedicated MVCC payload bound to this admitted main-file identity.
    ///
    /// This is separate from SQLite's WAL-index `-shm` regions. The native
    /// transport preserves a fixed payload length and never resets, grows, or
    /// unlinks an existing backing. `create` permits creation only for a
    /// writable main file; a non-creating request never changes backing bytes.
    /// The returned aliases retain their own native and namespace lifetimes
    /// after this handle closes. All payload synchronization belongs to the
    /// caller's atomic protocol, not to a whole-transaction writer lock.
    ///
    /// Unix requires a materialized, single-link main file with completed
    /// namespace admission. Symlink spellings use its canonical namespace.
    /// Like that namespace, this is a cooperative trusted-parent protocol:
    /// callers must not unlink, rename, or mutate its companion externally
    /// while a mapping lives. Initial companion creation is serialized only
    /// by the short namespace admission gate, and allows existing main-file
    /// SHARED readers. Payload access retains no exclusive admission gate.
    /// The identity fence describes live open files, not a durable authority
    /// epoch or cross-boot transaction generation. Unsupported backends must
    /// refuse rather than return process-local heap storage as shared memory.
    fn mvcc_shm_map(&mut self, _cx: &Cx, _payload_bytes: u64, _create: bool) -> Result<ShmRegion> {
        Err(FrankenError::Unsupported)
    }

    /// Acquire or release a shared-memory lock.
    /// `offset` and `n` define a range of lock slots.
    /// `flags`: SHM_LOCK | (SHM_SHARED | SHM_EXCLUSIVE).
    /// (Equivalent to sqlite3_io_methods.xShmLock)
    fn shm_lock(&mut self, cx: &Cx, offset: u32, n: u32, flags: u32) -> Result<()>;

    /// Memory barrier for shared memory -- ensures all prior SHM writes are
    /// visible to other processes before subsequent reads.
    /// (Equivalent to sqlite3_io_methods.xShmBarrier)
    fn shm_barrier(&self);

    /// Unmap all shared-memory regions. If `delete` is true, also delete
    /// the underlying SHM file.
    /// (Equivalent to sqlite3_io_methods.xShmUnmap)
    fn shm_unmap(&mut self, cx: &Cx, delete: bool) -> Result<()>;

    // --- bd-ioq6x: stock's first-attach EXCLUSIVE dead-man-switch try ---
    //
    // Stock's `unixLockSharedMemory` tries the `-shm` dead-man-switch (DMS)
    // byte EXCLUSIVE when it attaches: success means no connection in any
    // process is attached, and the holder initializes shared state before it
    // downgrades to SHARED. Every other opener's SHARED claim is refused with
    // Busy until that downgrade (stock: SQLITE_BUSY to its busy handler), and
    // the opener's busy handling retries. These three
    // methods give the engine the same window for its open-time reclaim of
    // EOF holes. They change only the attach-time DMS claim: no transaction
    // lock, and nothing that serializes writers.

    /// Ask that this handle's FIRST `-shm` attachment try the DMS byte
    /// EXCLUSIVE instead of taking it SHARED. No effect once attached. A
    /// failed try falls back to the ordinary SHARED claim. Backends without a
    /// DMS byte ignore the request.
    fn request_first_attach_exclusive(&mut self) {}

    /// Whether this handle won the requested first-attach try and still
    /// holds the DMS byte EXCLUSIVE: no other connection, in this or any
    /// other process, is attached or can attach until
    /// [`Self::end_first_attach_exclusive`].
    fn holds_first_attach_exclusive(&self) -> bool {
        false
    }

    /// Downgrade a held first-attach EXCLUSIVE claim to the attachment's
    /// ordinary SHARED claim (stock's downgrade after initialization), or
    /// withdraw a request that never reached an attachment. Idempotent.
    fn end_first_attach_exclusive(&mut self, _cx: &Cx) -> Result<()> {
        Ok(())
    }

    /// bd-ot56g: whether the won first-attach claim found an empty `-shm`.
    ///
    /// `true` only while this handle still holds the won first-attach
    /// EXCLUSIVE claim (see [`Self::holds_first_attach_exclusive`]) and the
    /// `-shm` file had zero length when it won it. Then every byte of every
    /// WAL-index region still reads zero: no other connection has been
    /// attached since the file was empty, none can attach until the
    /// downgrade, and an index writer must first rebuild the invalid all-zero
    /// header. Answers `true` at most once per claim: the first WAL-index
    /// recovery consumes it, so a later recovery cannot rely on it.
    fn take_first_attach_shm_was_empty(&mut self) -> bool {
        false
    }

    // --- Cross-process WAL reader registration (GH#399) ---
    //
    // These mirror C SQLite's `aReadMark` / `WAL_READ_LOCK(i)` protocol so a
    // checkpointer in another process can see which WAL frames a live read
    // snapshot still depends on. The defaults are the single-process
    // behaviour: no registration, every frame is safe to backfill, and a
    // reset is never blocked. Only backends with a real shared `*-shm`
    // table (Unix) override them; the memory VFS has no peer processes and
    // the Windows `-shm` protocol is tracked separately (#395).

    /// Claim a reader-mark slot exclusively only when it has no existing owner.
    ///
    /// `reader_slot` is a logical reader index in `1..WAL_NREADER`, not a raw
    /// SHM lock byte. The caller must already retain the SHM attachment. Every
    /// shared holder, including this handle, and every exclusive owner makes
    /// the claim fail with `Busy`; this operation must never upgrade or reuse
    /// an existing claim. An error acquires no new claim and changes no mark.
    /// After success, the caller owns exactly one EXCLUSIVE reader claim and
    /// must retain its cleanup owner until the matching raw EXCLUSIVE unlock
    /// at `WAL_READ_LOCK_BASE + reader_slot` succeeds.
    fn wal_reader_mark_exclusive_acquire(&mut self, _cx: &Cx, _reader_slot: u32) -> Result<()> {
        Err(FrankenError::Unsupported)
    }

    /// Atomically downgrade this handle's exclusive claim on `reader_slot`
    /// (`1..WAL_NREADER`, acquired via [`Self::wal_reader_mark_exclusive_acquire`])
    /// directly to a SHARED reader claim (`bd-ih8ak`).
    ///
    /// Returns `Ok(true)` when the downgrade succeeded in place so this handle
    /// now owns one SHARED claim on `WAL_READ_LOCK_BASE + reader_slot` (and no
    /// longer owns the EXCLUSIVE claim). Returns `Ok(false)` when the backend
    /// does not support atomic downgrade and left the EXCLUSIVE claim intact
    /// for the caller to unlock and re-acquire SHARED. On `Err(_)`, the
    /// EXCLUSIVE claim remains intact for the caller's existing unwind path.
    fn try_wal_reader_mark_downgrade_to_shared(
        &mut self,
        _cx: &Cx,
        _reader_slot: u32,
    ) -> Result<bool> {
        Ok(false)
    }

    /// Register this handle as a WAL reader whose pinned snapshot ends at
    /// `mx_frame` (the number of WAL frames visible to it — SQLite
    /// `mxFrame`), holding the chosen `WAL_READ_LOCK(i)` slot SHARED until
    /// [`Self::wal_reader_slot_release`].
    ///
    /// Returns the held reader slot index (`0..WAL_NREADER`) or `None` when
    /// the backend has no cross-process reader table. Slot 0 protects a
    /// database-only snapshot that reads no WAL frames. Returns `Busy` when
    /// every slot is pinned by other readers at incompatible marks for the
    /// whole busy budget.
    fn wal_reader_slot_acquire(&mut self, _cx: &Cx, _mx_frame: u32) -> Result<Option<u32>> {
        Ok(None)
    }

    /// Release a reader slot returned by [`Self::wal_reader_slot_acquire`].
    fn wal_reader_slot_release(&mut self, _cx: &Cx, _slot: u32) -> Result<()> {
        Ok(())
    }

    /// bd-j2dtf item 2: the reader claim of a connection that reads the WAL
    /// through a private index because it may not write the `-shm` (stock's
    /// `walBeginShmUnreliable`). `WAL_READ_LOCK(0)` is taken SHARED on an
    /// `O_RDONLY` `-shm` descriptor, so a writer cannot checkpoint past this
    /// reader. Nothing is created, mapped, published or written, and no
    /// dead-man-switch claim is taken: a DMS claim would tell a later stock
    /// opener that a stale index is live. `Busy` when a checkpointer holds the
    /// lock exclusively for the whole busy budget.
    fn wal_private_reader_claim_acquire(&mut self, _cx: &Cx) -> Result<()> {
        Err(FrankenError::Unsupported)
    }

    /// Release the claim taken by [`Self::wal_private_reader_claim_acquire`].
    /// A no-op when none is held.
    fn wal_private_reader_claim_release(&mut self, _cx: &Cx) -> Result<()> {
        Ok(())
    }

    /// Checkpointer: take the exclusive `WAL_READ_LOCK(0)` that excludes
    /// readers serving pages straight from the database file while frames are
    /// copied into it. `Ok(false)` means such a reader is active and nothing
    /// may be backfilled right now.
    fn wal_checkpoint_backfill_gate_acquire(&mut self, _cx: &Cx) -> Result<bool> {
        Ok(true)
    }

    /// Release the gate taken by [`Self::wal_checkpoint_backfill_gate_acquire`].
    fn wal_checkpoint_backfill_gate_release(&mut self, _cx: &Cx) -> Result<()> {
        Ok(())
    }

    /// Checkpointer: compute the highest WAL frame count that can be copied
    /// into the database without overtaking a live reader (SQLite
    /// `walCheckpoint`'s `mxSafeFrame`). `mx_frame` is the current WAL frame
    /// count; the result is `<= mx_frame`, and equals it when no reader pins
    /// an older horizon. Slots that are not held are parked at
    /// `READMARK_NOT_USED` as a side effect.
    fn wal_checkpoint_reader_horizon(&mut self, _cx: &Cx, mx_frame: u32) -> Result<u32> {
        Ok(mx_frame)
    }

    /// Checkpointer: take every reader slot exclusively so the WAL generation
    /// can be replaced (RESTART/TRUNCATE). `Ok(false)` means a reader still
    /// pins the current generation and the reset must be deferred.
    fn wal_checkpoint_reset_gate_acquire(&mut self, _cx: &Cx) -> Result<bool> {
        Ok(true)
    }

    /// Release the gate taken by [`Self::wal_checkpoint_reset_gate_acquire`].
    fn wal_checkpoint_reset_gate_release(&mut self, _cx: &Cx) -> Result<()> {
        Ok(())
    }

    /// Set the busy-timeout for cross-process file-lock contention.
    ///
    /// When `ms > 0`, the VFS should retry `F_SETLK` with exponential
    /// backoff instead of returning `SQLITE_BUSY` immediately on
    /// `EAGAIN`/`EACCES`. A value of `0` disables retries (fail-fast).
    ///
    /// Default implementation is a no-op (memory and stub VFS backends
    /// have no OS-level lock contention).
    fn set_busy_timeout_ms(&mut self, _ms: u64) {}

    /// Configure the maximum byte prefix of this ordinary database file that
    /// may be read through an OS read-only `MAP_SHARED` mapping
    /// (`PRAGMA mmap_size`, `bd-dwjnq.3`).
    ///
    /// Passing `0` immediately unmaps any active database mapping. Backends
    /// without OS file-mapping support keep `supported = false`,
    /// `configured_limit_bytes = 0`, and `mapped_bytes = 0` so readback never
    /// implies an active mapping.
    fn set_mmap_size(&self, _cx: &Cx, _limit_bytes: u64) -> Result<VfsMmapStatus> {
        Ok(VfsMmapStatus::default())
    }

    /// Observe live ordinary database file-mapping admission, mapped byte
    /// length, hit/fallback counters, and unmap lifecycle (`bd-dwjnq.3`).
    ///
    /// Distinct from WAL `-shm` / shared WAL content mappings.
    fn mmap_status(&self) -> VfsMmapStatus {
        VfsMmapStatus::default()
    }

    /// Capture a bounded mapping for a snapshot reader. The logical size
    /// is a growth hint only. WAL frames can extend the snapshot beyond
    /// the physical file, so never map based on this hint alone.
    fn read_only_mmap_view(&self, _snapshot_bytes: u64) -> Option<ReadOnlyMmapView> {
        None
    }

    /// Inject deterministic `mmap` admission failures for testing fallback
    /// semantics (`remaining_failures` consecutive map attempts fail and fall
    /// back cleanly to `pread`).
    #[doc(hidden)]
    fn inject_mmap_failure(&self, _remaining_failures: u64) -> Result<()> {
        Err(FrankenError::Unsupported)
    }

    /// Acquire a short-lived leaf lock protecting the 32-byte WAL header
    /// against torn reads during concurrent `WalFile::create` / `WalFile::reset`
    /// rewrites (`bd-m4vw5`).
    ///
    /// - `exclusive = false`: shared reader lock held only across reading
    ///   bytes `0..32`. Concurrent readers never block one another.
    /// - `exclusive = true`: exclusive writer lock held only across writing
    ///   bytes `0..32` (and optional truncation to 32 bytes), released before
    ///   `sync()`.
    ///
    /// Normal WAL frame appends (`offset >= 32`) never acquire this lock, so
    /// concurrent MVCC writers are never serialized by it.
    ///
    /// The returned [`WalHeaderLockGuard`] owns its release handle (`'static`)
    /// so callers may perform `&mut self` truncation while still holding the
    /// guard. The default implementation returns a no-op guard for backends or
    /// mock test files that do not coordinate header access.
    fn acquire_wal_header_lock<'a>(
        &'a self,
        _cx: &'a Cx,
        _exclusive: bool,
    ) -> impl std::future::Future<Output = Result<WalHeaderLockGuard>> + Send + 'a {
        std::future::ready(Ok(WalHeaderLockGuard::noop()))
    }
}

/// RAII guard for a shared (reader) or exclusive (writer) WAL header lock
/// acquired via [`VfsFile::acquire_wal_header_lock`] (`bd-m4vw5`).
///
/// Strictly a leaf lock: held only across 32-byte WAL header reads or 32-byte
/// WAL header rewrites (+ optional truncation to 32 bytes), never across frame
/// scans, `sync()`, or normal frame appends.
pub struct WalHeaderLockGuard {
    release: Option<Box<dyn FnOnce() + Send>>,
}

impl std::fmt::Debug for WalHeaderLockGuard {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WalHeaderLockGuard")
            .field("active", &self.release.is_some())
            .finish()
    }
}

impl WalHeaderLockGuard {
    /// Construct a no-op guard for backends or stubs without header locking.
    #[must_use]
    pub const fn noop() -> Self {
        Self { release: None }
    }

    /// Construct a guard that executes `release` when dropped.
    #[must_use]
    pub fn with_release(release: impl FnOnce() + Send + 'static) -> Self {
        Self {
            release: Some(Box::new(release)),
        }
    }
}

impl Drop for WalHeaderLockGuard {
    fn drop(&mut self) {
        if let Some(release) = self.release.take() {
            release();
        }
    }
}

/// Cooperative async yield without requiring an executor-specific dependency.
///
/// Used when retrying a contended WAL header lock so single-threaded async
/// executors can always make progress on the task holding the guard.
pub(crate) async fn yield_once() {
    struct YieldOnce(bool);

    impl std::future::Future for YieldOnce {
        type Output = ();

        fn poll(
            mut self: std::pin::Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<()> {
            if self.0 {
                std::task::Poll::Ready(())
            } else {
                self.0 = true;
                cx.waker().wake_by_ref();
                std::task::Poll::Pending
            }
        }
    }

    YieldOnce(false).await;
}

/// Default upper bound for `PRAGMA mmap_size` (`0x7fff_0000` = `2 GiB - 64 KiB`),
/// matching stock SQLite 3.46.1's `SQLITE_MAX_MMAP_SIZE`.
pub const MAX_MMAP_SIZE: u64 = 0x7fff_0000;

static ACTIVE_DATABASE_MMAP_COUNT: AtomicU64 = AtomicU64::new(0);

/// Number of currently active OS read-only mappings of ordinary database files
/// across this process (explicitly distinct from WAL `-shm` mappings).
#[must_use]
pub fn active_database_mmap_count() -> u64 {
    ACTIVE_DATABASE_MMAP_COUNT.load(Ordering::Acquire)
}

/// Observable admission, byte coverage, and lifecycle status for ordinary
/// database file memory-mapping (`PRAGMA mmap_size`, `bd-dwjnq.3`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct VfsMmapStatus {
    /// Whether this VFS backend supports OS memory-mapped database reads.
    pub supported: bool,
    /// Accepted byte limit (`0` disables mapping; always `0` when `!supported`).
    pub configured_limit_bytes: u64,
    /// Currently mapped prefix length in bytes (`0` when inactive or unmapped).
    pub mapped_bytes: u64,
    /// Monotonic generation incremented on each active map/remap.
    pub mapping_generation: u64,
    /// Cumulative reads satisfied directly from the read-only mapping.
    pub mmap_read_hits: u64,
    /// Cumulative reads served via `pread`/`io_uring` fallback while mmap was
    /// requested (range past mapped prefix, empty file, or mapping failure).
    pub pread_fallbacks: u64,
    /// Cumulative OS `mmap` admission attempts.
    pub map_attempts: u64,
    /// Cumulative OS `mmap` failures that degraded cleanly to `pread`.
    pub map_failures: u64,
    /// Cumulative `munmap` teardowns proving bounded mapping lifetime.
    pub unmap_count: u64,
}

impl VfsMmapStatus {
    /// Whether an OS read-only mapping is currently active on this file.
    #[must_use]
    pub const fn is_active(&self) -> bool {
        self.supported && self.mapped_bytes > 0
    }
}

/// Shared atomic telemetry backing [`VfsMmapStatus`] and [`ReadOnlyMmapView`].
#[cfg(unix)]
#[derive(Debug, Default)]
pub(crate) struct VfsMmapCounters {
    pub(crate) mmap_read_hits: AtomicU64,
    pub(crate) pread_fallbacks: AtomicU64,
    pub(crate) map_attempts: AtomicU64,
    pub(crate) map_failures: AtomicU64,
    pub(crate) unmap_count: AtomicU64,
}

#[cfg(unix)]
struct UnixReadOnlyMmap {
    ptr: *const u8,
    len: usize,
    generation: u64,
    counters: Arc<VfsMmapCounters>,
    // Field drop runs AFTER Drop::drop, so the fd remains open through munmap.
    _file: Arc<std::fs::File>,
}

#[cfg(unix)]
impl std::fmt::Debug for UnixReadOnlyMmap {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("UnixReadOnlyMmap")
            .field("len", &self.len)
            .field("generation", &self.generation)
            .finish_non_exhaustive()
    }
}

#[cfg(unix)]
impl Drop for UnixReadOnlyMmap {
    fn drop(&mut self) {
        if !self.ptr.is_null() && self.len > 0 {
            // SAFETY: `self.ptr` and `self.len` were returned by a successful
            // `libc::mmap(..., PROT_READ, MAP_SHARED, fd, 0)` call, no other
            // `Arc<UnixReadOnlyMmap>` clones remain, and `_file` stays open
            // until after `Drop::drop` finishes.
            unsafe {
                let _ = libc::munmap(self.ptr.cast_mut().cast::<libc::c_void>(), self.len);
            }
            self.counters.unmap_count.fetch_add(1, Ordering::Relaxed);
            ACTIVE_DATABASE_MMAP_COUNT.fetch_sub(1, Ordering::AcqRel);
        }
    }
}

// SAFETY: `UnixReadOnlyMmap` only permits bounds-checked read-only copies from
// a `PROT_READ | MAP_SHARED` mapping whose lifetime is governed by `Arc` and
// whose backing file descriptor is retained until after `munmap`.
#[cfg(unix)]
unsafe impl Send for UnixReadOnlyMmap {}
#[cfg(unix)]
unsafe impl Sync for UnixReadOnlyMmap {}

/// Safe, bounds-checked, reference-counted handle to an OS read-only database
/// file mapping (`PROT_READ | MAP_SHARED`).
///
/// Cloning shares the same underlying OS mapping; the last clone invokes
/// `munmap` automatically so mapping lifetimes remain strictly bounded.
#[derive(Clone, Debug)]
pub struct ReadOnlyMmapView {
    #[cfg(unix)]
    inner: Arc<UnixReadOnlyMmap>,
    #[cfg(not(unix))]
    _unsupported: std::marker::PhantomData<()>,
}

impl ReadOnlyMmapView {
    /// Map the prefix `[0..len)` of `file` read-only with `MAP_SHARED`.
    #[cfg(unix)]
    pub(crate) fn map_unix_prefix(
        file: Arc<std::fs::File>,
        len: usize,
        generation: u64,
        counters: Arc<VfsMmapCounters>,
    ) -> std::io::Result<Self> {
        use std::os::fd::AsRawFd as _;

        if len == 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "cannot mmap zero-length database prefix",
            ));
        }
        // SAFETY: `file` is a valid open descriptor for the duration of `mmap`,
        // `len > 0`, offset is 0, and `PROT_READ | MAP_SHARED` creates a
        // read-only shared mapping.
        let raw = unsafe {
            libc::mmap(
                std::ptr::null_mut(),
                len,
                libc::PROT_READ,
                libc::MAP_SHARED,
                file.as_raw_fd(),
                0,
            )
        };
        if std::ptr::eq(raw, libc::MAP_FAILED) {
            return Err(std::io::Error::last_os_error());
        }
        ACTIVE_DATABASE_MMAP_COUNT.fetch_add(1, Ordering::AcqRel);
        Ok(Self {
            inner: Arc::new(UnixReadOnlyMmap {
                ptr: raw.cast::<u8>().cast_const(),
                len,
                generation,
                counters,
                _file: file,
            }),
        })
    }

    /// Mapped byte length of this prefix view.
    #[must_use]
    pub fn len(&self) -> usize {
        #[cfg(unix)]
        {
            self.inner.len
        }
        #[cfg(not(unix))]
        {
            0
        }
    }

    /// Whether the mapped prefix is empty.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Mapping generation identifier.
    #[must_use]
    pub fn generation(&self) -> u64 {
        #[cfg(unix)]
        {
            self.inner.generation
        }
        #[cfg(not(unix))]
        {
            0
        }
    }

    /// Copy `dst.len()` bytes starting at `offset` if `[offset..offset+dst.len())`
    /// lies completely within this mapped prefix.
    ///
    /// Returns `true` when satisfied from the mapping (recording an mmap read
    /// hit) and `false` when the requested range extends past the mapped
    /// prefix (caller must fall back to `pread`).
    #[must_use]
    pub fn read_exact_at(&self, offset: u64, dst: &mut [u8]) -> bool {
        #[cfg(unix)]
        {
            if dst.is_empty() {
                return true;
            }
            let Ok(start) = usize::try_from(offset) else {
                return false;
            };
            let Some(end) = start.checked_add(dst.len()) else {
                return false;
            };
            if end > self.inner.len {
                return false;
            }
            // SAFETY: `self.inner.ptr..self.inner.ptr + self.inner.len` is a
            // valid read-only mapping kept alive by `self.inner`, `end <= len`
            // was verified above, and `dst` is an exclusive caller buffer
            // disjoint from the file mapping.
            unsafe {
                std::ptr::copy_nonoverlapping(
                    self.inner.ptr.add(start),
                    dst.as_mut_ptr(),
                    dst.len(),
                );
            }
            self.inner
                .counters
                .mmap_read_hits
                .fetch_add(1, Ordering::Relaxed);
            true
        }
        #[cfg(not(unix))]
        {
            let _ = (offset, dst);
            false
        }
    }

    /// Record a `pread` fallback taken by a snapshot reader holding this view
    /// when a requested page lay outside the mapped prefix.
    pub fn record_pread_fallback(&self) {
        #[cfg(unix)]
        {
            self.inner
                .counters
                .pread_fallbacks
                .fetch_add(1, Ordering::Relaxed);
        }
    }
}

#[cfg(test)]
mod tests {
    // Test doubles implement the async `VfsFile` surface with synchronous
    // bodies; the futures must stay lazy to honor the trait contract, so the
    // `async` is deliberate even though no body awaits.
    #![allow(clippy::unused_async_trait_impl)]

    use super::*;

    fn poll_ready<F: std::future::Future>(future: F) -> F::Output {
        use std::task::{Context, Poll, Waker};

        let mut future = std::pin::pin!(future);
        let mut task_cx = Context::from_waker(Waker::noop());
        match future.as_mut().poll(&mut task_cx) {
            Poll::Ready(output) => output,
            Poll::Pending => panic!("test future unexpectedly yielded"),
        }
    }

    /// The async data path uses static dispatch so each backend can expose a
    /// concrete future without boxing page I/O.
    #[test]
    fn vfs_file_supports_static_dispatch_without_boxing() {
        fn accepts_static<T: VfsFile>(_file: &T) {}

        let cx = Cx::new();
        let vfs = crate::memory::MemoryVfs::new();
        let (file, _) = vfs
            .open(&cx, None, VfsOpenFlags::CREATE | VfsOpenFlags::READWRITE)
            .expect("open memory file");
        accepts_static(&file);
    }

    /// Verify default implementations exist and don't panic.
    #[test]
    fn vfs_file_defaults() {
        struct DummyFile;
        impl VfsFile for DummyFile {
            fn wal_reader_mark_exclusive_acquire(&mut self, _: &Cx, _: u32) -> Result<()> {
                Err(FrankenError::Unsupported)
            }

            fn close(&mut self, _cx: &Cx) -> Result<()> {
                Ok(())
            }
            async fn read(&self, _cx: &Cx, _buf: &mut [u8], _offset: u64) -> Result<usize> {
                Ok(0)
            }
            async fn write(&self, _cx: &Cx, _buf: &[u8], _offset: u64) -> Result<()> {
                Ok(())
            }
            fn truncate(&mut self, _cx: &Cx, _size: u64) -> Result<()> {
                Ok(())
            }
            fn sync(&mut self, _cx: &Cx, _flags: SyncFlags) -> Result<()> {
                Ok(())
            }
            fn file_size(&self, _cx: &Cx) -> Result<u64> {
                Ok(0)
            }
            fn lock(&mut self, _cx: &Cx, _level: LockLevel) -> Result<()> {
                Ok(())
            }
            fn unlock(&mut self, _cx: &Cx, _level: LockLevel) -> Result<()> {
                Ok(())
            }
            fn lock_external_shared_snapshot(&mut self, _: &Cx) -> Result<()> {
                Err(fsqlite_error::FrankenError::Unsupported)
            }
            fn restore_external_shared_snapshot_attempt(&mut self, _: &Cx) -> Result<()> {
                Ok(())
            }
            fn lock_external_wal_append(&mut self, _: &Cx) -> Result<()> {
                Err(fsqlite_error::FrankenError::Unsupported)
            }
            fn owns_external_wal_append_write(&self, _: &Cx) -> Result<bool> {
                Err(fsqlite_error::FrankenError::Unsupported)
            }
            fn lock_external_wal_recovery(&mut self, _: &Cx) -> Result<()> {
                Err(fsqlite_error::FrankenError::Unsupported)
            }
            fn restore_external_wal_append_attempt(&mut self, _: &Cx) -> Result<()> {
                Ok(())
            }
            fn lock_external_maintenance(&mut self, _: &Cx, _: bool) -> Result<()> {
                Err(fsqlite_error::FrankenError::Unsupported)
            }
            fn restore_external_maintenance_attempt(&mut self, _: &Cx) -> Result<()> {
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
                Err(fsqlite_error::FrankenError::Unsupported)
            }
            fn shm_lock(&mut self, _cx: &Cx, _offset: u32, _n: u32, _flags: u32) -> Result<()> {
                Err(fsqlite_error::FrankenError::Unsupported)
            }
            fn shm_barrier(&self) {}
            fn shm_unmap(&mut self, _cx: &Cx, _delete: bool) -> Result<()> {
                Ok(())
            }
        }

        let cx = Cx::new();
        let mut file = DummyFile;
        assert_eq!(file.sector_size(), 4096);
        assert_eq!(file.device_characteristics(), 0);
        assert!(matches!(
            file.lock_external_shared_snapshot(&cx),
            Err(fsqlite_error::FrankenError::Unsupported)
        ));
        file.restore_external_shared_snapshot_attempt(&cx)
            .expect("restoring an unsupported snapshot attempt is idempotent");
        assert!(matches!(
            file.lock_external_maintenance(&cx, true),
            Err(fsqlite_error::FrankenError::Unsupported)
        ));
        file.restore_external_maintenance_attempt(&cx)
            .expect("restoring an unsupported maintenance attempt is idempotent");
        assert!(matches!(
            file.lock_external_wal_recovery(&cx),
            Err(fsqlite_error::FrankenError::Unsupported)
        ));
        file.restore_external_maintenance_attempt(&cx)
            .expect("restoring unsupported recovery is idempotent");
    }

    /// Verify that VfsFile trait defaults are what we expect.
    #[test]
    fn vfs_file_sector_size_default_is_4096() {
        struct Stub;
        impl VfsFile for Stub {
            fn wal_reader_mark_exclusive_acquire(&mut self, _: &Cx, _: u32) -> Result<()> {
                Err(FrankenError::Unsupported)
            }

            fn close(&mut self, _: &Cx) -> Result<()> {
                Ok(())
            }
            async fn read(&self, _: &Cx, _: &mut [u8], _: u64) -> Result<usize> {
                Ok(0)
            }
            async fn write(&self, _: &Cx, _: &[u8], _: u64) -> Result<()> {
                Ok(())
            }
            fn truncate(&mut self, _: &Cx, _: u64) -> Result<()> {
                Ok(())
            }
            fn sync(&mut self, _: &Cx, _: SyncFlags) -> Result<()> {
                Ok(())
            }
            fn file_size(&self, _: &Cx) -> Result<u64> {
                Ok(0)
            }
            fn lock(&mut self, _: &Cx, _: LockLevel) -> Result<()> {
                Ok(())
            }
            fn unlock(&mut self, _: &Cx, _: LockLevel) -> Result<()> {
                Ok(())
            }
            fn lock_external_shared_snapshot(&mut self, _: &Cx) -> Result<()> {
                Err(fsqlite_error::FrankenError::Unsupported)
            }
            fn restore_external_shared_snapshot_attempt(&mut self, _: &Cx) -> Result<()> {
                Ok(())
            }
            fn lock_external_wal_append(&mut self, _: &Cx) -> Result<()> {
                Err(fsqlite_error::FrankenError::Unsupported)
            }
            fn owns_external_wal_append_write(&self, _: &Cx) -> Result<bool> {
                Err(fsqlite_error::FrankenError::Unsupported)
            }
            fn lock_external_wal_recovery(&mut self, _: &Cx) -> Result<()> {
                Err(fsqlite_error::FrankenError::Unsupported)
            }
            fn restore_external_wal_append_attempt(&mut self, _: &Cx) -> Result<()> {
                Ok(())
            }
            fn lock_external_maintenance(&mut self, _: &Cx, _: bool) -> Result<()> {
                Err(fsqlite_error::FrankenError::Unsupported)
            }
            fn restore_external_maintenance_attempt(&mut self, _: &Cx) -> Result<()> {
                Ok(())
            }
            fn check_reserved_lock(&self, _: &Cx) -> Result<bool> {
                Ok(false)
            }
            fn shm_map(&mut self, _: &Cx, _: u32, _: u32, _: bool) -> Result<ShmRegion> {
                Err(fsqlite_error::FrankenError::Unsupported)
            }
            fn shm_lock(&mut self, _: &Cx, _: u32, _: u32, _: u32) -> Result<()> {
                Err(fsqlite_error::FrankenError::Unsupported)
            }
            fn shm_barrier(&self) {}
            fn shm_unmap(&mut self, _: &Cx, _: bool) -> Result<()> {
                Ok(())
            }
        }

        let file = Stub;
        assert_eq!(file.sector_size(), 4096);
        assert_eq!(file.device_characteristics(), 0);
    }

    /// Verify that default Vfs::randomness produces different sequences.
    #[test]
    fn vfs_default_randomness_varies() {
        use crate::memory::MemoryVfs;
        use crate::traits::Vfs;

        let cx = Cx::new();
        let vfs = MemoryVfs::new();
        let mut buf1 = [0u8; 32];
        let mut buf2 = [0u8; 32];
        vfs.randomness(&cx, &mut buf1);
        vfs.randomness(&cx, &mut buf2);
        assert_ne!(buf1, buf2);
    }

    /// Verify that default Vfs::current_time reads from Cx.
    #[test]
    fn vfs_default_current_time_from_cx() {
        use crate::memory::MemoryVfs;
        use crate::traits::Vfs;

        let cx = Cx::new();
        cx.set_unix_millis_for_testing(0);
        let vfs = MemoryVfs::new();
        let t1 = vfs.current_time(&cx);
        // Unix epoch in Julian days is 2440587.5
        #[allow(clippy::approx_constant)]
        let expected = 2_440_587.5;
        assert!(
            (t1 - expected).abs() < 1e-6,
            "at unix epoch, julian day should be ~2440587.5, got {t1}"
        );
    }

    /// Verify randomness with a zero-length buffer doesn't panic.
    #[test]
    fn vfs_randomness_zero_length_buffer() {
        use crate::memory::MemoryVfs;
        use crate::traits::Vfs;

        let cx = Cx::new();
        let vfs = MemoryVfs::new();
        let mut buf = [];
        vfs.randomness(&cx, &mut buf);
    }

    /// Verify randomness with a 1-byte buffer.
    #[test]
    fn vfs_randomness_single_byte() {
        use crate::memory::MemoryVfs;
        use crate::traits::Vfs;

        let cx = Cx::new();
        let vfs = MemoryVfs::new();
        let mut buf = [0u8; 1];
        vfs.randomness(&cx, &mut buf);
        // Can't assert much about the value, just that it doesn't panic.
    }

    #[test]
    fn vfs_is_memory_default_is_false() {
        use crate::memory::MemoryVfs;
        use crate::traits::Vfs;

        let vfs = MemoryVfs::new();
        assert!(vfs.is_memory(), "MemoryVfs::is_memory must return true");
    }

    #[test]
    fn vfs_trait_is_object_safe() {
        use crate::memory::MemoryVfs;
        fn _accepts_dyn(_v: &dyn Vfs<File = crate::memory::MemoryFile>) {}
        let _vfs = MemoryVfs::new();
    }

    #[test]
    fn vfs_file_set_busy_timeout_is_noop() {
        struct Stub;
        impl VfsFile for Stub {
            fn wal_reader_mark_exclusive_acquire(&mut self, _: &Cx, _: u32) -> Result<()> {
                Err(FrankenError::Unsupported)
            }

            fn close(&mut self, _: &Cx) -> Result<()> {
                Ok(())
            }
            async fn read(&self, _: &Cx, _: &mut [u8], _: u64) -> Result<usize> {
                Ok(0)
            }
            async fn write(&self, _: &Cx, _: &[u8], _: u64) -> Result<()> {
                Ok(())
            }
            fn truncate(&mut self, _: &Cx, _: u64) -> Result<()> {
                Ok(())
            }
            fn sync(&mut self, _: &Cx, _: SyncFlags) -> Result<()> {
                Ok(())
            }
            fn file_size(&self, _: &Cx) -> Result<u64> {
                Ok(0)
            }
            fn lock(&mut self, _: &Cx, _: LockLevel) -> Result<()> {
                Ok(())
            }
            fn unlock(&mut self, _: &Cx, _: LockLevel) -> Result<()> {
                Ok(())
            }
            fn lock_external_shared_snapshot(&mut self, _: &Cx) -> Result<()> {
                Err(fsqlite_error::FrankenError::Unsupported)
            }
            fn restore_external_shared_snapshot_attempt(&mut self, _: &Cx) -> Result<()> {
                Ok(())
            }
            fn lock_external_wal_append(&mut self, _: &Cx) -> Result<()> {
                Err(fsqlite_error::FrankenError::Unsupported)
            }
            fn owns_external_wal_append_write(&self, _: &Cx) -> Result<bool> {
                Err(fsqlite_error::FrankenError::Unsupported)
            }
            fn lock_external_wal_recovery(&mut self, _: &Cx) -> Result<()> {
                Err(fsqlite_error::FrankenError::Unsupported)
            }
            fn restore_external_wal_append_attempt(&mut self, _: &Cx) -> Result<()> {
                Ok(())
            }
            fn lock_external_maintenance(&mut self, _: &Cx, _: bool) -> Result<()> {
                Err(fsqlite_error::FrankenError::Unsupported)
            }
            fn restore_external_maintenance_attempt(&mut self, _: &Cx) -> Result<()> {
                Ok(())
            }
            fn check_reserved_lock(&self, _: &Cx) -> Result<bool> {
                Ok(false)
            }
            fn shm_map(&mut self, _: &Cx, _: u32, _: u32, _: bool) -> Result<ShmRegion> {
                Err(fsqlite_error::FrankenError::Unsupported)
            }
            fn shm_lock(&mut self, _: &Cx, _: u32, _: u32, _: u32) -> Result<()> {
                Err(fsqlite_error::FrankenError::Unsupported)
            }
            fn shm_barrier(&self) {}
            fn shm_unmap(&mut self, _: &Cx, _: bool) -> Result<()> {
                Ok(())
            }
        }

        let mut file = Stub;
        file.set_busy_timeout_ms(5000);
        file.set_busy_timeout_ms(0);
    }

    #[test]
    fn vfs_file_write_page_batch_default_delegates_to_write() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        static WRITE_COUNT: AtomicUsize = AtomicUsize::new(0);

        struct CountingFile;
        impl VfsFile for CountingFile {
            fn wal_reader_mark_exclusive_acquire(&mut self, _: &Cx, _: u32) -> Result<()> {
                Err(FrankenError::Unsupported)
            }

            fn close(&mut self, _: &Cx) -> Result<()> {
                Ok(())
            }
            async fn read(&self, _: &Cx, _: &mut [u8], _: u64) -> Result<usize> {
                Ok(0)
            }
            async fn write(&self, _: &Cx, _: &[u8], _: u64) -> Result<()> {
                WRITE_COUNT.fetch_add(1, Ordering::Relaxed);
                Ok(())
            }
            fn truncate(&mut self, _: &Cx, _: u64) -> Result<()> {
                Ok(())
            }
            fn sync(&mut self, _: &Cx, _: SyncFlags) -> Result<()> {
                Ok(())
            }
            fn file_size(&self, _: &Cx) -> Result<u64> {
                Ok(0)
            }
            fn lock(&mut self, _: &Cx, _: LockLevel) -> Result<()> {
                Ok(())
            }
            fn unlock(&mut self, _: &Cx, _: LockLevel) -> Result<()> {
                Ok(())
            }
            fn lock_external_shared_snapshot(&mut self, _: &Cx) -> Result<()> {
                Err(fsqlite_error::FrankenError::Unsupported)
            }
            fn restore_external_shared_snapshot_attempt(&mut self, _: &Cx) -> Result<()> {
                Ok(())
            }
            fn lock_external_wal_append(&mut self, _: &Cx) -> Result<()> {
                Err(fsqlite_error::FrankenError::Unsupported)
            }
            fn owns_external_wal_append_write(&self, _: &Cx) -> Result<bool> {
                Err(fsqlite_error::FrankenError::Unsupported)
            }
            fn lock_external_wal_recovery(&mut self, _: &Cx) -> Result<()> {
                Err(fsqlite_error::FrankenError::Unsupported)
            }
            fn restore_external_wal_append_attempt(&mut self, _: &Cx) -> Result<()> {
                Ok(())
            }
            fn lock_external_maintenance(&mut self, _: &Cx, _: bool) -> Result<()> {
                Err(fsqlite_error::FrankenError::Unsupported)
            }
            fn restore_external_maintenance_attempt(&mut self, _: &Cx) -> Result<()> {
                Ok(())
            }
            fn check_reserved_lock(&self, _: &Cx) -> Result<bool> {
                Ok(false)
            }
            fn shm_map(&mut self, _: &Cx, _: u32, _: u32, _: bool) -> Result<ShmRegion> {
                Err(fsqlite_error::FrankenError::Unsupported)
            }
            fn shm_lock(&mut self, _: &Cx, _: u32, _: u32, _: u32) -> Result<()> {
                Err(fsqlite_error::FrankenError::Unsupported)
            }
            fn shm_barrier(&self) {}
            fn shm_unmap(&mut self, _: &Cx, _: bool) -> Result<()> {
                Ok(())
            }
        }

        WRITE_COUNT.store(0, Ordering::Relaxed);
        let cx = Cx::new();
        let file = CountingFile;
        let data = [0u8; 4096];
        let writes: Vec<(u64, &[u8])> = vec![(0, &data), (4096, &data), (8192, &data)];
        poll_ready(file.write_page_batch(&cx, &writes)).unwrap();
        assert_eq!(WRITE_COUNT.load(Ordering::Relaxed), 3);
    }

    #[test]
    fn vfs_randomness_fills_large_buffer() {
        use crate::memory::MemoryVfs;
        use crate::traits::Vfs;

        let cx = Cx::new();
        let vfs = MemoryVfs::new();
        let mut buf = [0u8; 256];
        vfs.randomness(&cx, &mut buf);
        let all_zero = buf.iter().all(|&b| b == 0);
        assert!(
            !all_zero,
            "256-byte randomness buffer should not be all zeros"
        );
    }

    #[test]
    fn vfs_randomness_non_aligned_buffer() {
        use crate::memory::MemoryVfs;
        use crate::traits::Vfs;

        let cx = Cx::new();
        let vfs = MemoryVfs::new();
        let mut buf = [0u8; 13];
        vfs.randomness(&cx, &mut buf);
        let all_zero = buf.iter().all(|&b| b == 0);
        assert!(!all_zero, "13-byte non-aligned buffer should be filled");
    }

    #[test]
    fn vfs_write_page_batch_empty_is_noop() {
        struct Stub;
        impl VfsFile for Stub {
            fn wal_reader_mark_exclusive_acquire(&mut self, _: &Cx, _: u32) -> Result<()> {
                Err(FrankenError::Unsupported)
            }

            fn close(&mut self, _: &Cx) -> Result<()> {
                Ok(())
            }
            async fn read(&self, _: &Cx, _: &mut [u8], _: u64) -> Result<usize> {
                Ok(0)
            }
            async fn write(&self, _: &Cx, _: &[u8], _: u64) -> Result<()> {
                panic!("write should not be called for empty batch");
            }
            fn truncate(&mut self, _: &Cx, _: u64) -> Result<()> {
                Ok(())
            }
            fn sync(&mut self, _: &Cx, _: SyncFlags) -> Result<()> {
                Ok(())
            }
            fn file_size(&self, _: &Cx) -> Result<u64> {
                Ok(0)
            }
            fn lock(&mut self, _: &Cx, _: LockLevel) -> Result<()> {
                Ok(())
            }
            fn unlock(&mut self, _: &Cx, _: LockLevel) -> Result<()> {
                Ok(())
            }
            fn lock_external_shared_snapshot(&mut self, _: &Cx) -> Result<()> {
                Err(fsqlite_error::FrankenError::Unsupported)
            }
            fn restore_external_shared_snapshot_attempt(&mut self, _: &Cx) -> Result<()> {
                Ok(())
            }
            fn lock_external_wal_append(&mut self, _: &Cx) -> Result<()> {
                Err(fsqlite_error::FrankenError::Unsupported)
            }
            fn owns_external_wal_append_write(&self, _: &Cx) -> Result<bool> {
                Err(fsqlite_error::FrankenError::Unsupported)
            }
            fn lock_external_wal_recovery(&mut self, _: &Cx) -> Result<()> {
                Err(fsqlite_error::FrankenError::Unsupported)
            }
            fn restore_external_wal_append_attempt(&mut self, _: &Cx) -> Result<()> {
                Ok(())
            }
            fn lock_external_maintenance(&mut self, _: &Cx, _: bool) -> Result<()> {
                Err(fsqlite_error::FrankenError::Unsupported)
            }
            fn restore_external_maintenance_attempt(&mut self, _: &Cx) -> Result<()> {
                Ok(())
            }
            fn check_reserved_lock(&self, _: &Cx) -> Result<bool> {
                Ok(false)
            }
            fn shm_map(&mut self, _: &Cx, _: u32, _: u32, _: bool) -> Result<ShmRegion> {
                Err(fsqlite_error::FrankenError::Unsupported)
            }
            fn shm_lock(&mut self, _: &Cx, _: u32, _: u32, _: u32) -> Result<()> {
                Err(fsqlite_error::FrankenError::Unsupported)
            }
            fn shm_barrier(&self) {}
            fn shm_unmap(&mut self, _: &Cx, _: bool) -> Result<()> {
                Ok(())
            }
        }

        let cx = Cx::new();
        let file = Stub;
        let writes: Vec<(u64, &[u8])> = vec![];
        poll_ready(file.write_page_batch(&cx, &writes)).unwrap();
    }

    #[test]
    fn memory_vfs_name_is_memory() {
        use crate::memory::MemoryVfs;
        use crate::traits::Vfs;

        let vfs = MemoryVfs::new();
        assert_eq!(vfs.name(), "memory");
    }

    #[test]
    fn vfs_current_time_advances_with_unix_millis() {
        use crate::memory::MemoryVfs;
        use crate::traits::Vfs;

        let cx = Cx::new();
        let vfs = MemoryVfs::new();
        cx.set_unix_millis_for_testing(0);
        let t0 = vfs.current_time(&cx);
        cx.set_unix_millis_for_testing(86_400_000);
        let t1 = vfs.current_time(&cx);
        let delta = t1 - t0;
        assert!(
            (delta - 1.0).abs() < 1e-6,
            "86400000ms = 1 Julian day, got delta {delta}"
        );
    }

    #[test]
    fn write_page_batch_short_circuits_on_error() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        static CALL_COUNT: AtomicUsize = AtomicUsize::new(0);

        struct FailOnSecond;
        impl VfsFile for FailOnSecond {
            fn wal_reader_mark_exclusive_acquire(&mut self, _: &Cx, _: u32) -> Result<()> {
                Err(FrankenError::Unsupported)
            }

            fn close(&mut self, _: &Cx) -> Result<()> {
                Ok(())
            }
            async fn read(&self, _: &Cx, _: &mut [u8], _: u64) -> Result<usize> {
                Ok(0)
            }
            async fn write(&self, _: &Cx, _: &[u8], _: u64) -> Result<()> {
                let n = CALL_COUNT.fetch_add(1, Ordering::Relaxed);
                if n >= 1 {
                    return Err(fsqlite_error::FrankenError::Io(std::io::Error::other(
                        "injected",
                    )));
                }
                Ok(())
            }
            fn truncate(&mut self, _: &Cx, _: u64) -> Result<()> {
                Ok(())
            }
            fn sync(&mut self, _: &Cx, _: SyncFlags) -> Result<()> {
                Ok(())
            }
            fn file_size(&self, _: &Cx) -> Result<u64> {
                Ok(0)
            }
            fn lock(&mut self, _: &Cx, _: LockLevel) -> Result<()> {
                Ok(())
            }
            fn unlock(&mut self, _: &Cx, _: LockLevel) -> Result<()> {
                Ok(())
            }
            fn lock_external_shared_snapshot(&mut self, _: &Cx) -> Result<()> {
                Err(fsqlite_error::FrankenError::Unsupported)
            }
            fn restore_external_shared_snapshot_attempt(&mut self, _: &Cx) -> Result<()> {
                Ok(())
            }
            fn lock_external_wal_append(&mut self, _: &Cx) -> Result<()> {
                Err(fsqlite_error::FrankenError::Unsupported)
            }
            fn owns_external_wal_append_write(&self, _: &Cx) -> Result<bool> {
                Err(fsqlite_error::FrankenError::Unsupported)
            }
            fn lock_external_wal_recovery(&mut self, _: &Cx) -> Result<()> {
                Err(fsqlite_error::FrankenError::Unsupported)
            }
            fn restore_external_wal_append_attempt(&mut self, _: &Cx) -> Result<()> {
                Ok(())
            }
            fn lock_external_maintenance(&mut self, _: &Cx, _: bool) -> Result<()> {
                Err(fsqlite_error::FrankenError::Unsupported)
            }
            fn restore_external_maintenance_attempt(&mut self, _: &Cx) -> Result<()> {
                Ok(())
            }
            fn check_reserved_lock(&self, _: &Cx) -> Result<bool> {
                Ok(false)
            }
            fn shm_map(&mut self, _: &Cx, _: u32, _: u32, _: bool) -> Result<ShmRegion> {
                Err(fsqlite_error::FrankenError::Unsupported)
            }
            fn shm_lock(&mut self, _: &Cx, _: u32, _: u32, _: u32) -> Result<()> {
                Err(fsqlite_error::FrankenError::Unsupported)
            }
            fn shm_barrier(&self) {}
            fn shm_unmap(&mut self, _: &Cx, _: bool) -> Result<()> {
                Ok(())
            }
        }

        CALL_COUNT.store(0, Ordering::Relaxed);
        let cx = Cx::new();
        let file = FailOnSecond;
        let data = [0u8; 64];
        let writes: Vec<(u64, &[u8])> = vec![(0, &data), (64, &data), (128, &data)];
        let result = poll_ready(file.write_page_batch(&cx, &writes));
        assert!(result.is_err());
        assert_eq!(
            CALL_COUNT.load(Ordering::Relaxed),
            2,
            "should stop after second write fails, not call third"
        );
    }

    #[test]
    fn vfs_file_defaults_can_be_overridden() {
        struct CustomFile;
        impl VfsFile for CustomFile {
            fn wal_reader_mark_exclusive_acquire(&mut self, _: &Cx, _: u32) -> Result<()> {
                Err(FrankenError::Unsupported)
            }

            fn close(&mut self, _: &Cx) -> Result<()> {
                Ok(())
            }
            async fn read(&self, _: &Cx, _: &mut [u8], _: u64) -> Result<usize> {
                Ok(0)
            }
            async fn write(&self, _: &Cx, _: &[u8], _: u64) -> Result<()> {
                Ok(())
            }
            fn truncate(&mut self, _: &Cx, _: u64) -> Result<()> {
                Ok(())
            }
            fn sync(&mut self, _: &Cx, _: SyncFlags) -> Result<()> {
                Ok(())
            }
            fn file_size(&self, _: &Cx) -> Result<u64> {
                Ok(0)
            }
            fn lock(&mut self, _: &Cx, _: LockLevel) -> Result<()> {
                Ok(())
            }
            fn unlock(&mut self, _: &Cx, _: LockLevel) -> Result<()> {
                Ok(())
            }
            fn lock_external_shared_snapshot(&mut self, _: &Cx) -> Result<()> {
                Err(fsqlite_error::FrankenError::Unsupported)
            }
            fn restore_external_shared_snapshot_attempt(&mut self, _: &Cx) -> Result<()> {
                Ok(())
            }
            fn lock_external_wal_append(&mut self, _: &Cx) -> Result<()> {
                Err(fsqlite_error::FrankenError::Unsupported)
            }
            fn owns_external_wal_append_write(&self, _: &Cx) -> Result<bool> {
                Err(fsqlite_error::FrankenError::Unsupported)
            }
            fn lock_external_wal_recovery(&mut self, _: &Cx) -> Result<()> {
                Err(fsqlite_error::FrankenError::Unsupported)
            }
            fn restore_external_wal_append_attempt(&mut self, _: &Cx) -> Result<()> {
                Ok(())
            }
            fn lock_external_maintenance(&mut self, _: &Cx, _: bool) -> Result<()> {
                Err(fsqlite_error::FrankenError::Unsupported)
            }
            fn restore_external_maintenance_attempt(&mut self, _: &Cx) -> Result<()> {
                Ok(())
            }
            fn check_reserved_lock(&self, _: &Cx) -> Result<bool> {
                Ok(false)
            }
            fn sector_size(&self) -> u32 {
                512
            }
            fn device_characteristics(&self) -> u32 {
                0x0010
            }
            fn shm_map(&mut self, _: &Cx, _: u32, _: u32, _: bool) -> Result<ShmRegion> {
                Err(fsqlite_error::FrankenError::Unsupported)
            }
            fn shm_lock(&mut self, _: &Cx, _: u32, _: u32, _: u32) -> Result<()> {
                Err(fsqlite_error::FrankenError::Unsupported)
            }
            fn shm_barrier(&self) {}
            fn shm_unmap(&mut self, _: &Cx, _: bool) -> Result<()> {
                Ok(())
            }
        }

        let file = CustomFile;
        assert_eq!(file.sector_size(), 512);
        assert_eq!(file.device_characteristics(), 0x0010);
    }

    #[test]
    fn vfs_randomness_has_byte_level_entropy() {
        use crate::memory::MemoryVfs;
        use crate::traits::Vfs;

        let cx = Cx::new();
        let vfs = MemoryVfs::new();
        let mut buf = [0u8; 64];
        vfs.randomness(&cx, &mut buf);
        let distinct: std::collections::HashSet<u8> = buf.iter().copied().collect();
        assert!(
            distinct.len() > 4,
            "64-byte buffer should have more than 4 distinct byte values, got {}",
            distinct.len()
        );
    }

    #[test]
    fn vfs_current_time_default_returns_reasonable_julian_day() {
        use crate::memory::MemoryVfs;
        use crate::traits::Vfs;

        let cx = Cx::new();
        let vfs = MemoryVfs::new();
        let jd = vfs.current_time(&cx);
        assert!(jd.is_finite(), "Julian day must be finite");
        assert!(
            jd > 2_440_000.0,
            "Julian day should be after ~1968, got {jd}"
        );
    }

    #[test]
    fn durable_sync_default_delegates_to_sync() {
        use std::sync::atomic::{AtomicU8, Ordering};
        static LAST_FLAGS: AtomicU8 = AtomicU8::new(0);

        struct RecordingFile;
        impl VfsFile for RecordingFile {
            fn wal_reader_mark_exclusive_acquire(&mut self, _: &Cx, _: u32) -> Result<()> {
                Err(FrankenError::Unsupported)
            }

            fn close(&mut self, _: &Cx) -> Result<()> {
                Ok(())
            }
            async fn read(&self, _: &Cx, _: &mut [u8], _: u64) -> Result<usize> {
                Ok(0)
            }
            async fn write(&self, _: &Cx, _: &[u8], _: u64) -> Result<()> {
                Ok(())
            }
            fn truncate(&mut self, _: &Cx, _: u64) -> Result<()> {
                Ok(())
            }
            fn sync(&mut self, _: &Cx, flags: SyncFlags) -> Result<()> {
                LAST_FLAGS.store(flags.bits(), Ordering::Relaxed);
                Ok(())
            }
            fn file_size(&self, _: &Cx) -> Result<u64> {
                Ok(0)
            }
            fn lock(&mut self, _: &Cx, _: LockLevel) -> Result<()> {
                Ok(())
            }
            fn unlock(&mut self, _: &Cx, _: LockLevel) -> Result<()> {
                Ok(())
            }
            fn lock_external_shared_snapshot(&mut self, _: &Cx) -> Result<()> {
                Err(fsqlite_error::FrankenError::Unsupported)
            }
            fn restore_external_shared_snapshot_attempt(&mut self, _: &Cx) -> Result<()> {
                Ok(())
            }
            fn lock_external_wal_append(&mut self, _: &Cx) -> Result<()> {
                Err(fsqlite_error::FrankenError::Unsupported)
            }
            fn owns_external_wal_append_write(&self, _: &Cx) -> Result<bool> {
                Err(fsqlite_error::FrankenError::Unsupported)
            }
            fn lock_external_wal_recovery(&mut self, _: &Cx) -> Result<()> {
                Err(fsqlite_error::FrankenError::Unsupported)
            }
            fn restore_external_wal_append_attempt(&mut self, _: &Cx) -> Result<()> {
                Ok(())
            }
            fn lock_external_maintenance(&mut self, _: &Cx, _: bool) -> Result<()> {
                Err(fsqlite_error::FrankenError::Unsupported)
            }
            fn restore_external_maintenance_attempt(&mut self, _: &Cx) -> Result<()> {
                Ok(())
            }
            fn check_reserved_lock(&self, _: &Cx) -> Result<bool> {
                Ok(false)
            }
            fn shm_map(&mut self, _: &Cx, _: u32, _: u32, _: bool) -> Result<ShmRegion> {
                Err(fsqlite_error::FrankenError::Unsupported)
            }
            fn shm_lock(&mut self, _: &Cx, _: u32, _: u32, _: u32) -> Result<()> {
                Err(fsqlite_error::FrankenError::Unsupported)
            }
            fn shm_barrier(&self) {}
            fn shm_unmap(&mut self, _: &Cx, _: bool) -> Result<()> {
                Ok(())
            }
        }

        let cx = Cx::new();
        let mut f = RecordingFile;

        f.durable_sync(&cx, SyncKind::DataOnly).unwrap();
        assert_eq!(
            LAST_FLAGS.load(Ordering::Relaxed),
            SyncFlags::DATAONLY.bits()
        );

        f.durable_sync(&cx, SyncKind::FullDurable).unwrap();
        assert_eq!(LAST_FLAGS.load(Ordering::Relaxed), SyncFlags::FULL.bits());

        f.durable_sync(&cx, SyncKind::DataAndMetadata).unwrap();
        assert_eq!(LAST_FLAGS.load(Ordering::Relaxed), SyncFlags::FULL.bits());
    }

    #[test]
    fn sync_kind_variants_are_distinct() {
        assert_ne!(SyncKind::DataOnly, SyncKind::DataAndMetadata);
        assert_ne!(SyncKind::DataAndMetadata, SyncKind::FullDurable);
        assert_ne!(SyncKind::DataOnly, SyncKind::FullDurable);
    }

    #[test]
    fn vfs_file_async_data_path_is_implementable() {
        use crate::memory::MemoryFile;

        fn assert_impl<T: VfsFile>() {}
        assert_impl::<MemoryFile>();
    }

    #[test]
    fn write_completion_wait_is_cancel_safe_and_terminal_state_is_sticky() {
        use std::future::Future as _;

        let completion = VfsWriteCompletion::new();
        let mut first_waiter = Box::pin(completion.wait());
        let mut task_cx = Context::from_waker(Waker::noop());
        assert!(matches!(
            first_waiter.as_mut().poll(&mut task_cx),
            Poll::Pending
        ));
        assert_eq!(
            completion
                .shared_ref()
                .inner
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .waiters
                .len(),
            1
        );
        drop(first_waiter);
        assert!(
            completion
                .shared_ref()
                .inner
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .waiters
                .is_empty(),
            "dropping a wait future must unregister it"
        );

        assert!(completion.complete_success());
        assert!(!completion.complete_error());
        assert_eq!(completion.state(), VfsWriteCompletionState::Success);
        assert_eq!(
            poll_ready(completion.wait()),
            VfsWriteCompletionState::Success
        );

        let faulted_write = VfsWriteCompletion::new();
        let partial_source = faulted_write.error_mapped_child();
        assert!(partial_source.complete_success());
        assert_eq!(
            faulted_write.state(),
            VfsWriteCompletionState::Error,
            "a completed partial-write source must map to outer Error"
        );
    }

    #[test]
    fn deferred_error_relay_waits_for_source_and_can_disarm_successful_prefix() {
        for terminal_first in [false, true] {
            for succeeded in [false, true] {
                let outer = VfsWriteCompletion::new();
                let prefix = outer.deferred_error_child();
                let source = prefix.completion();
                if terminal_first {
                    if succeeded {
                        source.complete_success();
                    } else {
                        source.complete_error();
                    }
                    assert_eq!(outer.state(), VfsWriteCompletionState::Pending);
                }
                drop(prefix);
                if !terminal_first {
                    assert_eq!(
                        outer.state(),
                        VfsWriteCompletionState::Pending,
                        "a dropped caller cannot prove that pending source I/O has stopped"
                    );
                    if succeeded {
                        source.complete_success();
                    } else {
                        source.complete_error();
                    }
                }
                assert_eq!(outer.state(), VfsWriteCompletionState::Error);
                assert!(!outer.complete_success());
            }
        }

        let outer = VfsWriteCompletion::new();
        let prefix = outer.deferred_error_child();
        let source = prefix.completion();
        source.complete_success();
        prefix.disarm();
        assert_eq!(outer.state(), VfsWriteCompletionState::Pending);
        assert!(
            outer.complete_success(),
            "the final chunk still owns success"
        );

        let outer = VfsWriteCompletion::new();
        let prefix = outer.deferred_error_child();
        let faulted_source = prefix.completion().error_mapped_child();
        drop(prefix);
        assert_eq!(outer.state(), VfsWriteCompletionState::Pending);
        faulted_source.complete_success();
        assert_eq!(outer.state(), VfsWriteCompletionState::Error);
    }

    #[test]
    fn deferred_error_relay_handles_racing_source_completion() {
        for _ in 0..64 {
            let outer = VfsWriteCompletion::new();
            let prefix = outer.deferred_error_child();
            let source = prefix.completion();
            let barrier = Arc::new(std::sync::Barrier::new(2));
            std::thread::scope(|scope| {
                scope.spawn(|| {
                    barrier.wait();
                    source.complete_success();
                });
                barrier.wait();
                drop(prefix);
            });
            assert_eq!(source.state(), VfsWriteCompletionState::Success);
            assert_eq!(outer.state(), VfsWriteCompletionState::Error);
        }
    }

    #[test]
    fn deferred_error_relay_publishes_before_panicking_reentrant_wake() {
        use std::future::Future as _;

        struct InspectThenPanic {
            source: VfsWriteCompletion,
            outer: VfsWriteCompletion,
            observed: Arc<std::sync::atomic::AtomicBool>,
        }

        impl std::task::Wake for InspectThenPanic {
            fn wake(self: Arc<Self>) {
                assert_eq!(self.source.state(), VfsWriteCompletionState::Success);
                assert_eq!(self.outer.state(), VfsWriteCompletionState::Error);
                assert!(!self.outer.complete_success());
                self.observed.store(true, Ordering::Release);
                panic!("deferred relay wake panic");
            }
        }

        for terminal_first in [false, true] {
            let outer = VfsWriteCompletion::new();
            let prefix = outer.deferred_error_child();
            let source = prefix.completion();
            if terminal_first {
                source.complete_success();
            }
            let observed = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let waker = Waker::from(Arc::new(InspectThenPanic {
                source: source.clone(),
                outer: outer.clone(),
                observed: Arc::clone(&observed),
            }));
            let watched = if terminal_first { &outer } else { &source };
            let mut waiter = Box::pin(watched.wait());
            assert!(matches!(
                waiter.as_mut().poll(&mut Context::from_waker(&waker)),
                Poll::Pending
            ));
            let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                drop(prefix);
                if !terminal_first {
                    source.complete_success();
                }
            }));
            assert!(outcome.is_err());
            assert!(observed.load(Ordering::Acquire));
            assert_eq!(outer.state(), VfsWriteCompletionState::Error);
        }
    }

    #[test]
    fn mapped_relay_terminalizes_before_panicking_reentrant_wake() {
        use std::future::Future as _;
        use std::task::Wake;

        struct ReenterOuterThenPanic {
            outer: VfsWriteCompletion,
            observation: Arc<Mutex<Option<(VfsWriteCompletionState, bool)>>>,
        }

        impl ReenterOuterThenPanic {
            fn reenter_then_panic(&self) -> ! {
                let observed_state = self.outer.state();
                let reentrant_transition_won = self.outer.complete_success();
                *self
                    .observation
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner) =
                    Some((observed_state, reentrant_transition_won));
                panic!("mapped relay wake panic");
            }
        }

        impl Wake for ReenterOuterThenPanic {
            fn wake(self: Arc<Self>) {
                self.reenter_then_panic();
            }

            fn wake_by_ref(self: &Arc<Self>) {
                self.reenter_then_panic();
            }
        }

        std::thread::Builder::new()
            .name("vfs-write-completion-panicking-relay".to_owned())
            .stack_size(1024 * 1024)
            .spawn(|| {
                let outer = VfsWriteCompletion::new();
                let mut source = outer.clone();
                for _ in 0..10_000 {
                    source = source.error_mapped_child();
                }

                let observation = Arc::new(Mutex::new(None));
                let waker = Waker::from(Arc::new(ReenterOuterThenPanic {
                    outer: outer.clone(),
                    observation: Arc::clone(&observation),
                }));
                let mut waiter = Box::pin(source.wait());
                assert!(matches!(
                    waiter.as_mut().poll(&mut Context::from_waker(&waker)),
                    Poll::Pending
                ));
                drop(waker);

                let completion_result =
                    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        source.complete_success();
                    }));
                assert!(completion_result.is_err());
                assert_eq!(source.state(), VfsWriteCompletionState::Success);
                assert_eq!(outer.state(), VfsWriteCompletionState::Error);
                assert_eq!(
                    *observation
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner),
                    Some((VfsWriteCompletionState::Error, false)),
                    "mapped outer state must be terminal before a source waiter can re-enter it"
                );
                drop(waiter);
            })
            .expect("spawn panicking mapped-relay stack canary")
            .join()
            .expect("panicking mapped-relay stack canary panicked");
    }

    #[test]
    fn write_completion_error_mapping_is_iterative_on_a_small_stack() {
        std::thread::Builder::new()
            .name("vfs-write-completion-relay-depth".to_owned())
            .stack_size(1024 * 1024)
            .spawn(|| {
                let outer = VfsWriteCompletion::new();
                let mut source = outer.clone();
                for _ in 0..10_000 {
                    source = source.error_mapped_child();
                }
                assert!(source.complete_success());
                assert_eq!(source.state(), VfsWriteCompletionState::Success);
                assert_eq!(outer.state(), VfsWriteCompletionState::Error);
            })
            .expect("spawn write-completion relay stack canary")
            .join()
            .expect("write-completion relay stack canary panicked");
    }

    struct CompletionLockProbeWake {
        completion: VfsWriteCompletion,
        dropped_while_completion_locked: Arc<std::sync::atomic::AtomicBool>,
    }

    impl CompletionLockProbeWake {
        fn record_if_completion_locked(&self) {
            let completion_was_locked = matches!(
                self.completion.shared_ref().inner.try_lock(),
                Err(std::sync::TryLockError::WouldBlock)
            );
            self.dropped_while_completion_locked
                .fetch_or(completion_was_locked, Ordering::AcqRel);
        }
    }

    impl std::task::Wake for CompletionLockProbeWake {
        fn wake(self: Arc<Self>) {
            self.record_if_completion_locked();
        }
    }

    impl Drop for CompletionLockProbeWake {
        fn drop(&mut self) {
            self.record_if_completion_locked();
        }
    }

    fn completion_lock_probe_waker(
        completion: &VfsWriteCompletion,
    ) -> (Waker, Arc<std::sync::atomic::AtomicBool>) {
        let dropped_while_completion_locked = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let waker = Waker::from(Arc::new(CompletionLockProbeWake {
            completion: completion.clone(),
            dropped_while_completion_locked: Arc::clone(&dropped_while_completion_locked),
        }));
        (waker, dropped_while_completion_locked)
    }

    #[test]
    fn write_completion_wait_never_drops_replaced_or_cancelled_wakers_under_lock() {
        use std::future::Future as _;

        // Re-polling with a different task waker replaces the registered one.
        let replacement_completion = VfsWriteCompletion::new();
        let mut replacement_waiter = Box::pin(replacement_completion.wait());
        let (first_waker, replacement_lock_probe) =
            completion_lock_probe_waker(&replacement_completion);
        {
            let mut first_cx = Context::from_waker(&first_waker);
            assert!(matches!(
                replacement_waiter.as_mut().poll(&mut first_cx),
                Poll::Pending
            ));
        }
        drop(first_waker);
        {
            let mut replacement_cx = Context::from_waker(Waker::noop());
            assert!(matches!(
                replacement_waiter.as_mut().poll(&mut replacement_cx),
                Poll::Pending
            ));
        }
        assert!(
            !replacement_lock_probe.load(Ordering::Acquire),
            "a replaced waker may re-enter the completion and must be dropped after unlock"
        );
        drop(replacement_waiter);

        // Cancelling the wait future removes and destroys its registered waker.
        let cancellation_completion = VfsWriteCompletion::new();
        let mut cancellation_waiter = Box::pin(cancellation_completion.wait());
        let (cancellation_waker, cancellation_lock_probe) =
            completion_lock_probe_waker(&cancellation_completion);
        {
            let mut cancellation_cx = Context::from_waker(&cancellation_waker);
            assert!(matches!(
                cancellation_waiter.as_mut().poll(&mut cancellation_cx),
                Poll::Pending
            ));
        }
        drop(cancellation_waker);
        drop(cancellation_waiter);
        assert!(
            !cancellation_lock_probe.load(Ordering::Acquire),
            "a cancelled waiter's waker must be dropped after unlock"
        );
    }

    #[test]
    fn write_completion_terminal_poll_drops_stale_registered_waker_after_unlock() {
        use std::future::Future as _;

        let completion = VfsWriteCompletion::new();
        let mut waiter = Box::pin(completion.wait());
        let (registered_waker, lock_probe) = completion_lock_probe_waker(&completion);
        {
            let mut registered_cx = Context::from_waker(&registered_waker);
            assert!(matches!(
                waiter.as_mut().poll(&mut registered_cx),
                Poll::Pending
            ));
        }
        drop(registered_waker);

        // Model a terminal publisher that won the state transition immediately
        // before extracting this waiter. The normal completion path performs
        // both under one lock, but terminal polling remains defensive against a
        // stale registration and must preserve the same waker-drop rule.
        completion
            .shared_ref()
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .state = VfsWriteCompletionState::Success;
        completion
            .shared_ref()
            .state
            .store(VfsWriteCompletionState::SUCCESS_CODE, Ordering::Release);
        let mut terminal_cx = Context::from_waker(Waker::noop());
        assert!(matches!(
            waiter.as_mut().poll(&mut terminal_cx),
            Poll::Ready(VfsWriteCompletionState::Success)
        ));
        assert!(
            !lock_probe.load(Ordering::Acquire),
            "terminal waiter removal must drop its waker after unlock"
        );
    }

    #[test]
    fn bd_ih8ak_vfs_write_completion_fast_path_and_listeners_preserve_semantics() {
        use std::future::Future as _;
        use std::sync::atomic::AtomicUsize;
        use std::task::{Context, Poll, Wake, Waker};

        struct CountWake(AtomicUsize);
        impl Wake for CountWake {
            fn wake(self: Arc<Self>) {
                self.0.fetch_add(1, Ordering::AcqRel);
            }
        }

        // Listener-free fast path: first terminal wins, later calls return false,
        // wait() resolves immediately on poll without registering a waiter.
        let fast = VfsWriteCompletion::new();
        assert_eq!(fast.state(), VfsWriteCompletionState::Pending);
        assert!(fast.complete_success());
        assert!(!fast.complete_error());
        assert!(!fast.complete_success());
        assert_eq!(fast.state(), VfsWriteCompletionState::Success);
        let mut wait_fast = std::pin::pin!(fast.wait());
        let mut noop_cx = Context::from_waker(Waker::noop());
        assert_eq!(
            wait_fast.as_mut().poll(&mut noop_cx),
            Poll::Ready(VfsWriteCompletionState::Success)
        );
        assert!(
            !fast.shared_ref().has_listeners.load(Ordering::Acquire),
            "already-terminal wait must resolve without arming listener slow path"
        );

        // Zero-allocation already-terminal tokens behave identically to
        // completed tracked tokens.
        let imm_ok = VfsWriteCompletion::already_succeeded();
        assert_eq!(imm_ok.state(), VfsWriteCompletionState::Success);
        assert!(!imm_ok.complete_error());
        assert!(!imm_ok.complete_success());
        let mut wait_imm_ok = std::pin::pin!(imm_ok.wait());
        assert_eq!(
            wait_imm_ok.as_mut().poll(&mut noop_cx),
            Poll::Ready(VfsWriteCompletionState::Success)
        );
        let imm_err = VfsWriteCompletion::already_errored();
        assert_eq!(imm_err.state(), VfsWriteCompletionState::Error);
        assert!(!imm_err.complete_success());
        let mut wait_imm_err = std::pin::pin!(imm_err.wait());
        assert_eq!(
            wait_imm_err.as_mut().poll(&mut noop_cx),
            Poll::Ready(VfsWriteCompletionState::Error)
        );

        // Registered waiter + deferred error relay wake and propagate cleanly.
        let parent = VfsWriteCompletion::new();
        let wake_counter = Arc::new(CountWake(AtomicUsize::new(0)));
        let waker = Waker::from(Arc::clone(&wake_counter));
        let mut wake_cx = Context::from_waker(&waker);
        let mut parent_wait = std::pin::pin!(parent.wait());
        assert_eq!(parent_wait.as_mut().poll(&mut wake_cx), Poll::Pending);

        let relay = parent.deferred_error_child();
        let child = relay.completion();
        drop(relay);
        assert_eq!(parent.state(), VfsWriteCompletionState::Pending);
        assert!(child.complete_success());
        assert_eq!(parent.state(), VfsWriteCompletionState::Error);
        assert_eq!(wake_counter.0.load(Ordering::Acquire), 1);
        assert_eq!(
            parent_wait.as_mut().poll(&mut wake_cx),
            Poll::Ready(VfsWriteCompletionState::Error)
        );

        // Dropping a deferred relay AFTER its source already completed on the
        // listener-free fast path must still terminate the parent as Error.
        let parent2 = VfsWriteCompletion::new();
        let relay2 = parent2.deferred_error_child();
        let child2 = relay2.completion();
        assert!(child2.complete_success());
        assert!(!child2.shared_ref().has_listeners.load(Ordering::Acquire));
        drop(relay2);
        assert_eq!(parent2.state(), VfsWriteCompletionState::Error);
    }

    #[test]
    fn async_memory_write_completion_is_immediate_and_bytes_are_real() {
        use std::future::Future as _;
        use std::task::{Context, Poll, Waker};

        use crate::memory::{MemoryFile, MemoryVfs};

        let cx = Cx::new();
        let vfs = MemoryVfs::new();
        let flags = fsqlite_types::flags::VfsOpenFlags::MAIN_DB
            | fsqlite_types::flags::VfsOpenFlags::CREATE
            | fsqlite_types::flags::VfsOpenFlags::READWRITE;
        let (file, _) = vfs.open(&cx, None, flags).unwrap();

        let payload = b"hello async vfs";
        let waker = Waker::noop();
        let mut task_cx = Context::from_waker(waker);
        {
            let completion = VfsWriteCompletion::new();
            let mut write = std::pin::pin!(<MemoryFile as VfsFile>::write_tracked(
                &file,
                &cx,
                payload,
                0,
                completion.clone(),
            ));
            assert!(matches!(
                write.as_mut().poll(&mut task_cx),
                Poll::Ready(Ok(()))
            ));
            assert_eq!(
                completion.state(),
                VfsWriteCompletionState::Success,
                "the immediate memory mutation source must complete the token before Ready"
            );
        }

        let mut buf = [0u8; 15];
        {
            let mut read = std::pin::pin!(<MemoryFile as VfsFile>::read(&file, &cx, &mut buf, 0));
            assert!(matches!(
                read.as_mut().poll(&mut task_cx),
                Poll::Ready(Ok(15))
            ));
        }
        assert_eq!(&buf, payload);

        let writes: &[(u64, &[u8])] = &[(0, b"real"), (8, b"batch")];
        {
            let mut batch = std::pin::pin!(<MemoryFile as VfsFile>::write_page_batch(
                &file, &cx, writes,
            ));
            assert!(matches!(
                batch.as_mut().poll(&mut task_cx),
                Poll::Ready(Ok(()))
            ));
        }

        let mut batch_buf = [0_u8; 13];
        {
            let mut verify =
                std::pin::pin!(<MemoryFile as VfsFile>::read(&file, &cx, &mut batch_buf, 0,));
            assert!(matches!(
                verify.as_mut().poll(&mut task_cx),
                Poll::Ready(Ok(13))
            ));
        }
        assert_eq!(&batch_buf, b"realo asbatch");
    }
}
