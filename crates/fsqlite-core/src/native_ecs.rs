//! Public native ECS (Erasure-Coded Stream) storage backend for [`Connection`](crate::connection::Connection).
//!
//! This module binds an explicit, versioned 256-byte binary manifest
//! (`FSQLITE_NECS_V1\0`) to the two-barrier native durability streams
//! (`<path>-ecs-symbols` and `<path>-ecs-markers`), RaptorQ erasure coding
//! (`RaptorQNativeCodec`), optional symbol authentication / XChaCha20-Poly1305
//! AEAD payload encryption, and sealed `NativePager` / `NativeSnapshotPager`
//! transaction dispatch (`TransactionKind::Native`).
//!
//! ## Supported Storage Combinations
//!
//! | Option | Supported on Native ECS? | Behavior |
//! |---|---|---|
//! | `NativeWalProtectionMode::NativeEcsTwoBarrier` | **Yes** | Native two-barrier RaptorQ symbol + commit-marker durability (`FSYNC_1` symbols, `FSYNC_2` markers). |
//! | `NativeWalProtectionMode::CompatibleSqliteWal` | **No** | Rejected before creating or mutating any file (`Unsupported`). Native ECS replaces SQLite WAL. |
//! | `NativeWalProtectionMode::CompatibleWalFecSidecar` | **No** | Rejected before creating or mutating any file (`Unsupported`). RaptorQ FEC is built into the symbol stream. |
//! | `NativeWalProtectionMode::RollbackJournal` | **No** | Rejected before creating or mutating any file (`Unsupported`). |
//! | `NativeEncryptionConfig::None` | **Yes** | Unencrypted RaptorQ source + repair symbols with BLAKE3/CRC32C envelope integrity. |
//! | `NativeEncryptionConfig::AuthenticatedRaptorQ` | **Yes** | Keyed BLAKE3 authentication tags on every stored `SymbolRecord`. |
//! | `NativeEncryptionConfig::EncryptedXChaCha20Poly1305` | **Yes** | XChaCha20-Poly1305 payload confidentiality (fresh CSPRNG 24-byte nonce + manifest `database_id` AAD) plus keyed BLAKE3 symbol authentication tags. |
//!
//! Ordinary SQLite compatibility files (`SQLite format 3\0`) are completely
//! distinct from native ECS manifests (`FSQLITE_NECS_V1\0`) and are never
//! modified or silently converted by native open paths.

#![forbid(unsafe_code)]

use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use fsqlite_error::{FrankenError, Result};
use fsqlite_pager::encrypt::{
    decrypt_native_ecs_payload, encrypt_native_ecs_payload, generate_fresh_page_nonce,
};
use fsqlite_pager::native::dispatch::NativeSnapshotPager;
use fsqlite_pager::native::{NativePager, NativePagerCounters};
use fsqlite_pager::{
    PagerPublishedSnapshot, TransactionHandle, TransactionKind, TransactionMode,
};
use fsqlite_types::cx::Cx;
use fsqlite_types::flags::{AccessFlags, SyncFlags, VfsOpenFlags};
use fsqlite_types::{
    BTreePageHeader, CommitSeq, DATABASE_HEADER_SIZE, DatabaseHeader, ObjectId, PageNumber,
    PageSize, SymbolRecord,
};
use fsqlite_vfs::{DynVfs, DynVfsFile, FileIdentity, SyncKind, Vfs, VfsFile};
use fsqlite_wal::native_commit::durable::NativeObjectCodec;
use fsqlite_wal::native_commit::durable::codec::RaptorQNativeCodec;
use fsqlite_wal::native_durability::{
    NativeDurabilityLimits, NativeDurabilityLog, NativeDurabilityRecovery,
};
use fsqlite_wal::native_pages::{NativePageLimits, NativePageStore};

/// Magic bytes for the v1 Native ECS manifest file (`16` bytes, disjoint from
/// `"SQLite format 3\0"`).
pub const NATIVE_ECS_MANIFEST_MAGIC: [u8; 16] = *b"FSQLITE_NECS_V1\0";

/// Current Native ECS on-disk manifest format version.
pub const NATIVE_ECS_FORMAT_VERSION: u32 = 1;

/// Fixed size of the serialized Native ECS manifest file in bytes.
pub const NATIVE_ECS_MANIFEST_SIZE: usize = 256;

/// Default RaptorQ symbol size (1 KiB, matching `RaptorQNativeCodec`).
pub const NATIVE_ECS_SYMBOL_SIZE: u32 = 1024;

/// Default RaptorQ source block size (64 KiB, matching `RaptorQNativeCodec`).
pub const NATIVE_ECS_MAX_BLOCK_SIZE: u32 = 65_536;

/// Default repair overhead in basis points (`20_000` = `2.0x` total symbols,
/// i.e. 100% repair redundancy).
pub const NATIVE_ECS_DEFAULT_REPAIR_OVERHEAD_BPS: u32 = 20_000;

/// Minimum repair overhead in basis points (`10_000` = `1.0x`, systematic only).
pub const NATIVE_ECS_MIN_REPAIR_OVERHEAD_BPS: u32 = 10_000;

/// Maximum repair overhead in basis points (`30_000` = `3.0x`).
pub const NATIVE_ECS_MAX_REPAIR_OVERHEAD_BPS: u32 = 30_000;

/// Capability bit: RaptorQ v1 symbol encoding (1 KiB symbols, 64 KiB blocks).
pub const NATIVE_ECS_CAP_RAPTORQ_V1: u64 = 1 << 0;

/// Capability bit: two-barrier symbol + commit-marker durability.
pub const NATIVE_ECS_CAP_TWO_BARRIER_DURABILITY: u64 = 1 << 1;

/// Capability bit: keyed BLAKE3 authentication tags required on every symbol.
pub const NATIVE_ECS_CAP_AUTHENTICATED_SYMBOLS: u64 = 1 << 2;

/// Capability bit: XChaCha20-Poly1305 AEAD payload encryption prior to RaptorQ.
pub const NATIVE_ECS_CAP_ENCRYPTED_XCHACHA20_POLY1305: u64 = 1 << 3;

const KNOWN_CAPABILITIES_MASK: u64 = NATIVE_ECS_CAP_RAPTORQ_V1
    | NATIVE_ECS_CAP_TWO_BARRIER_DURABILITY
    | NATIVE_ECS_CAP_AUTHENTICATED_SYMBOLS
    | NATIVE_ECS_CAP_ENCRYPTED_XCHACHA20_POLY1305;

const REPAIR_BIT: u32 = 1 << 31;
const BLOCK_SHIFT: u32 = 23;
const ESI_MASK: u32 = (1 << BLOCK_SHIFT) - 1;

/// WAL / journal durability mode selector for [`NativeOpenOptions`].
///
/// Only [`Self::NativeEcsTwoBarrier`] is compatible with Native ECS storage.
/// Compatibility SQLite WAL, WAL-FEC sidecars, and rollback journals are
/// explicitly represented so callers attempting to combine incompatible modes
/// fail closed before any file is created or modified.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum NativeWalProtectionMode {
    /// Supported: native two-barrier ECS symbol + commit-marker durability.
    #[default]
    NativeEcsTwoBarrier,
    /// Incompatible: SQLite compatibility `-wal`/`-shm` journaling.
    CompatibleSqliteWal,
    /// Incompatible: SQLite WAL-FEC `.wal-fec` sidecar protection.
    CompatibleWalFecSidecar,
    /// Incompatible: SQLite rollback journal (`DELETE`/`TRUNCATE`/`PERSIST`).
    RollbackJournal,
}

/// Cryptographic protection mode for Native ECS storage.
#[derive(Clone, Default, PartialEq, Eq)]
pub enum NativeEncryptionConfig {
    /// Unencrypted, unauthenticated symbols (BLAKE3/CRC32C integrity only).
    #[default]
    None,
    /// Unencrypted payloads with mandatory keyed BLAKE3 authentication tags on
    /// every stored `SymbolRecord`.
    AuthenticatedRaptorQ { key: [u8; 32] },
    /// Full XChaCha20-Poly1305 payload encryption (fresh CSPRNG nonce +
    /// manifest `database_id` AAD) plus keyed BLAKE3 symbol authentication tags.
    EncryptedXChaCha20Poly1305 { key: [u8; 32] },
}

impl fmt::Debug for NativeEncryptionConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::None => f.write_str("NativeEncryptionConfig::None"),
            Self::AuthenticatedRaptorQ { .. } => {
                f.write_str("NativeEncryptionConfig::AuthenticatedRaptorQ { key: <redacted> }")
            }
            Self::EncryptedXChaCha20Poly1305 { .. } => f.write_str(
                "NativeEncryptionConfig::EncryptedXChaCha20Poly1305 { key: <redacted> }",
            ),
        }
    }
}

/// Explicit configuration for opening or creating a Native ECS database via
/// [`Connection::open_native`](crate::connection::Connection::open_native).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NativeOpenOptions {
    /// Requested page size in bytes. `None` defaults to `4096` on creation and
    /// adopts the manifest's bound page size when opening an existing database.
    /// Supplying `Some(ps)` on an existing database whose manifest binds a
    /// different page size fails closed before modifying any bytes.
    pub page_size: Option<u32>,
    /// Requested RaptorQ repair overhead in basis points (`10_000` = `1.0x`,
    /// `20_000` = `2.0x`). `None` defaults to `20_000` on creation and adopts
    /// the manifest's bound overhead on reopen.
    pub repair_overhead_bps: Option<u32>,
    /// Durability / WAL protection mode. Only
    /// [`NativeWalProtectionMode::NativeEcsTwoBarrier`] is supported.
    pub wal_protection: NativeWalProtectionMode,
    /// Optional symbol authentication or full AEAD encryption configuration.
    pub encryption: NativeEncryptionConfig,
    /// Whether to create a new native database when the manifest path does not
    /// exist (`true` by default).
    pub create_if_missing: bool,
    /// Whether to open read-only (`false` by default). Read-only opens never
    /// create or modify files, even if a recovered stream contains an
    /// uncommitted torn tail.
    pub read_only: bool,
    /// Maximum payload bytes per encoded symbol record.
    pub max_symbol_bytes: usize,
    /// Maximum total bytes per object/batch read or write.
    pub max_batch_bytes: usize,
    /// Maximum size of each companion stream (`-ecs-symbols`, `-ecs-markers`).
    pub max_stream_bytes: u64,
    /// Maximum complete records per companion stream.
    pub max_records: usize,
}

impl Default for NativeOpenOptions {
    fn default() -> Self {
        let limits = NativeDurabilityLimits::default();
        Self {
            page_size: None,
            repair_overhead_bps: None,
            wal_protection: NativeWalProtectionMode::NativeEcsTwoBarrier,
            encryption: NativeEncryptionConfig::None,
            create_if_missing: true,
            read_only: false,
            max_symbol_bytes: limits.max_symbol_bytes,
            max_batch_bytes: limits.max_batch_bytes,
            max_stream_bytes: limits.max_stream_bytes,
            max_records: limits.max_records,
        }
    }
}

impl NativeOpenOptions {
    /// Set the explicit page size in bytes.
    #[must_use]
    pub const fn with_page_size(mut self, page_size: u32) -> Self {
        self.page_size = Some(page_size);
        self
    }

    /// Set the RaptorQ repair overhead in basis points (`10_000..=30_000`).
    #[must_use]
    pub const fn with_repair_overhead_bps(mut self, bps: u32) -> Self {
        self.repair_overhead_bps = Some(bps);
        self
    }

    /// Set the WAL protection mode (non-native modes fail closed preflight).
    #[must_use]
    pub const fn with_wal_protection(mut self, mode: NativeWalProtectionMode) -> Self {
        self.wal_protection = mode;
        self
    }

    /// Enable full XChaCha20-Poly1305 payload encryption plus keyed BLAKE3
    /// symbol authentication.
    #[must_use]
    pub const fn with_encryption_key(mut self, key: [u8; 32]) -> Self {
        self.encryption = NativeEncryptionConfig::EncryptedXChaCha20Poly1305 { key };
        self
    }

    /// Enable keyed BLAKE3 authentication tags on every symbol record without
    /// encrypting payload bytes.
    #[must_use]
    pub const fn with_auth_key(mut self, key: [u8; 32]) -> Self {
        self.encryption = NativeEncryptionConfig::AuthenticatedRaptorQ { key };
        self
    }

    /// Control whether missing native databases may be created.
    #[must_use]
    pub const fn with_create_if_missing(mut self, create: bool) -> Self {
        self.create_if_missing = create;
        self
    }

    /// Open the native database in read-only mode (filesystem-inert).
    #[must_use]
    pub const fn with_read_only(mut self, read_only: bool) -> Self {
        self.read_only = read_only;
        self
    }

    fn validate_preflight(&self) -> Result<()> {
        match self.wal_protection {
            NativeWalProtectionMode::NativeEcsTwoBarrier => {}
            NativeWalProtectionMode::CompatibleSqliteWal
            | NativeWalProtectionMode::CompatibleWalFecSidecar
            | NativeWalProtectionMode::RollbackJournal => {
                return Err(FrankenError::Unsupported);
            }
        }
        if let Some(ps) = self.page_size
            && PageSize::new(ps).is_none()
        {
            return Err(FrankenError::OutOfRange {
                what: "native ECS page_size".to_owned(),
                value: ps.to_string(),
            });
        }
        if let Some(bps) = self.repair_overhead_bps
            && !(NATIVE_ECS_MIN_REPAIR_OVERHEAD_BPS..=NATIVE_ECS_MAX_REPAIR_OVERHEAD_BPS)
                .contains(&bps)
        {
            return Err(FrankenError::OutOfRange {
                what: "native ECS repair_overhead_bps".to_owned(),
                value: bps.to_string(),
            });
        }
        if self.max_symbol_bytes < usize::try_from(NATIVE_ECS_SYMBOL_SIZE).unwrap_or(1024)
            || self.max_batch_bytes < 1024
            || self.max_stream_bytes == 0
            || self.max_records == 0
        {
            return Err(FrankenError::OutOfRange {
                what: "native ECS durability limits".to_owned(),
                value: format!(
                    "symbol={} batch={} stream={} records={}",
                    self.max_symbol_bytes,
                    self.max_batch_bytes,
                    self.max_stream_bytes,
                    self.max_records
                ),
            });
        }
        Ok(())
    }
}

/// Summary of startup recovery performed when opening a Native ECS database.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct NativeRecoverySummary {
    /// Number of verified commits replayed from the marker stream.
    pub recovered_commits: usize,
    /// Number of complete symbol envelopes scanned during recovery.
    pub recovered_symbol_records: usize,
    /// Number of complete symbol envelopes dropped as checksum erasures.
    pub erased_symbols: usize,
    /// Number of committed objects reconstructed via RaptorQ repair symbols.
    pub repaired_objects: u64,
    /// Trailing incomplete bytes observed at the end of `-ecs-symbols`.
    pub symbol_tail_bytes_found: u64,
    /// Trailing incomplete bytes observed at the end of `-ecs-markers`.
    pub marker_tail_bytes_found: u64,
    /// Whether an uncommitted torn tail was truncated after verifying the
    /// committed prefix (only on read-write opens; always `false` on read-only).
    pub torn_tail_reconciled: bool,
}

/// Live metadata and telemetry snapshot for an open Native ECS connection.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NativeStorageInfo {
    pub manifest_path: PathBuf,
    pub symbol_stream_path: PathBuf,
    pub marker_stream_path: PathBuf,
    pub format_version: u32,
    pub page_size: u32,
    pub symbol_size: u32,
    pub max_block_size: u32,
    pub repair_overhead_bps: u32,
    pub capabilities: u64,
    pub database_id: [u8; 16],
    pub encrypted: bool,
    pub authenticated_symbols: bool,
    pub read_only: bool,
    pub committed_tip: u64,
    pub page_reads: u64,
    pub page_writes: u64,
    pub page_allocations: u64,
    pub page_frees: u64,
    pub commits: u64,
    pub objects_encoded: u64,
    pub objects_decoded: u64,
    pub symbols_encoded: u64,
    pub symbols_decoded: u64,
    pub repair_symbols_encoded: u64,
    pub repair_reconstructions: u64,
    pub recovery: NativeRecoverySummary,
}

/// Durable 256-byte binary manifest bound to `<path>`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NativeEcsManifest {
    pub format_version: u32,
    pub page_size: u32,
    pub symbol_size: u32,
    pub max_block_size: u32,
    pub repair_overhead_bps: u32,
    pub capabilities: u64,
    pub database_id: [u8; 16],
    pub recovery_max_symbol_bytes: u64,
    pub recovery_max_batch_bytes: u64,
    pub recovery_max_stream_bytes: u64,
    pub recovery_max_records: u64,
    pub key_verifier: [u8; 32],
}

impl NativeEcsManifest {
    fn new(
        page_size: u32,
        repair_overhead_bps: u32,
        encryption: &NativeEncryptionConfig,
        database_id: [u8; 16],
        limits: NativeDurabilityLimits,
    ) -> Result<Self> {
        let mut capabilities = NATIVE_ECS_CAP_RAPTORQ_V1 | NATIVE_ECS_CAP_TWO_BARRIER_DURABILITY;
        let verifier_key = match encryption {
            NativeEncryptionConfig::None => None,
            NativeEncryptionConfig::AuthenticatedRaptorQ { key } => {
                capabilities |= NATIVE_ECS_CAP_AUTHENTICATED_SYMBOLS;
                Some(key)
            }
            NativeEncryptionConfig::EncryptedXChaCha20Poly1305 { key } => {
                capabilities |= NATIVE_ECS_CAP_AUTHENTICATED_SYMBOLS
                    | NATIVE_ECS_CAP_ENCRYPTED_XCHACHA20_POLY1305;
                Some(key)
            }
        };
        let mut manifest = Self {
            format_version: NATIVE_ECS_FORMAT_VERSION,
            page_size,
            symbol_size: NATIVE_ECS_SYMBOL_SIZE,
            max_block_size: NATIVE_ECS_MAX_BLOCK_SIZE,
            repair_overhead_bps,
            capabilities,
            database_id,
            recovery_max_symbol_bytes: u64::try_from(limits.max_symbol_bytes)
                .map_err(|_| FrankenError::TooBig)?,
            recovery_max_batch_bytes: u64::try_from(limits.max_batch_bytes)
                .map_err(|_| FrankenError::TooBig)?,
            recovery_max_stream_bytes: limits.max_stream_bytes,
            recovery_max_records: u64::try_from(limits.max_records)
                .map_err(|_| FrankenError::TooBig)?,
            key_verifier: [0u8; 32],
        };
        if let Some(key) = verifier_key {
            let prefix = manifest.header_prefix_bytes();
            manifest.key_verifier = compute_key_verifier(key, &prefix);
        }
        Ok(manifest)
    }

    fn header_prefix_bytes(&self) -> [u8; 96] {
        let mut buf = [0u8; 96];
        buf[0..16].copy_from_slice(&NATIVE_ECS_MANIFEST_MAGIC);
        buf[16..20].copy_from_slice(&self.format_version.to_le_bytes());
        buf[20..24].copy_from_slice(&self.page_size.to_le_bytes());
        buf[24..28].copy_from_slice(&self.symbol_size.to_le_bytes());
        buf[28..32].copy_from_slice(&self.max_block_size.to_le_bytes());
        buf[32..36].copy_from_slice(&self.repair_overhead_bps.to_le_bytes());
        buf[36..44].copy_from_slice(&self.capabilities.to_le_bytes());
        buf[44..60].copy_from_slice(&self.database_id);
        buf[60..68].copy_from_slice(&self.recovery_max_symbol_bytes.to_le_bytes());
        buf[68..76].copy_from_slice(&self.recovery_max_batch_bytes.to_le_bytes());
        buf[76..84].copy_from_slice(&self.recovery_max_stream_bytes.to_le_bytes());
        buf[84..92].copy_from_slice(&self.recovery_max_records.to_le_bytes());
        // bytes 92..96 reserved zero
        buf
    }

    /// Encode this manifest to its canonical 256-byte on-disk representation.
    #[must_use]
    pub fn to_bytes(&self) -> [u8; NATIVE_ECS_MANIFEST_SIZE] {
        let mut out = [0u8; NATIVE_ECS_MANIFEST_SIZE];
        let prefix = self.header_prefix_bytes();
        out[0..96].copy_from_slice(&prefix);
        out[96..128].copy_from_slice(&self.key_verifier);
        // bytes 128..224 remain zeroed
        let digest = blake3::hash(&out[0..224]);
        out[224..256].copy_from_slice(digest.as_bytes());
        out
    }

    /// Parse and strictly validate a 256-byte on-disk manifest without mutating
    /// any file.
    ///
    /// # Errors
    /// Returns [`FrankenError::NotADatabase`] when the file magic does not match
    /// `FSQLITE_NECS_V1\0` (for example, an ordinary SQLite compatibility file),
    /// [`FrankenError::NewerFormat`] for a newer format version,
    /// [`FrankenError::Unsupported`] for unknown capabilities, or
    /// [`FrankenError::DatabaseCorrupt`] for truncated/tampered manifests.
    pub fn from_bytes(path: &Path, bytes: &[u8]) -> Result<Self> {
        if bytes.len() < 16 || bytes[0..16] != NATIVE_ECS_MANIFEST_MAGIC {
            return Err(FrankenError::NotADatabase {
                path: path.to_path_buf(),
            });
        }
        if bytes.len() != NATIVE_ECS_MANIFEST_SIZE {
            return Err(FrankenError::DatabaseCorrupt {
                detail: format!(
                    "native ECS manifest length {} != expected {}",
                    bytes.len(),
                    NATIVE_ECS_MANIFEST_SIZE
                ),
            });
        }
        let expected_digest = blake3::hash(&bytes[0..224]);
        if bytes[224..256] != *expected_digest.as_bytes() {
            return Err(FrankenError::DatabaseCorrupt {
                detail: "native ECS manifest checksum mismatch".to_owned(),
            });
        }
        if bytes[92..96] != [0u8; 4] || bytes[128..224].iter().any(|&b| b != 0) {
            return Err(FrankenError::DatabaseCorrupt {
                detail: "native ECS manifest contains non-zero reserved bytes".to_owned(),
            });
        }
        let format_version = u32::from_le_bytes(read_arr4(&bytes[16..20]));
        if format_version > NATIVE_ECS_FORMAT_VERSION {
            return Err(FrankenError::NewerFormat {
                on_disk: format_version,
                supported: NATIVE_ECS_FORMAT_VERSION,
            });
        }
        if format_version == 0 {
            return Err(FrankenError::DatabaseCorrupt {
                detail: "native ECS manifest format_version cannot be 0".to_owned(),
            });
        }
        let page_size = u32::from_le_bytes(read_arr4(&bytes[20..24]));
        if PageSize::new(page_size).is_none() {
            return Err(FrankenError::DatabaseCorrupt {
                detail: format!("invalid native ECS manifest page_size {page_size}"),
            });
        }
        let symbol_size = u32::from_le_bytes(read_arr4(&bytes[24..28]));
        let max_block_size = u32::from_le_bytes(read_arr4(&bytes[28..32]));
        if symbol_size != NATIVE_ECS_SYMBOL_SIZE || max_block_size != NATIVE_ECS_MAX_BLOCK_SIZE {
            return Err(FrankenError::Unsupported);
        }
        let repair_overhead_bps = u32::from_le_bytes(read_arr4(&bytes[32..36]));
        if !(NATIVE_ECS_MIN_REPAIR_OVERHEAD_BPS..=NATIVE_ECS_MAX_REPAIR_OVERHEAD_BPS)
            .contains(&repair_overhead_bps)
        {
            return Err(FrankenError::DatabaseCorrupt {
                detail: format!(
                    "native ECS manifest repair_overhead_bps {repair_overhead_bps} out of bounds"
                ),
            });
        }
        let capabilities = u64::from_le_bytes(read_arr8(&bytes[36..44]));
        let required_base = NATIVE_ECS_CAP_RAPTORQ_V1 | NATIVE_ECS_CAP_TWO_BARRIER_DURABILITY;
        if (capabilities & required_base) != required_base
            || (capabilities & !KNOWN_CAPABILITIES_MASK) != 0
        {
            return Err(FrankenError::Unsupported);
        }
        let mut database_id = [0u8; 16];
        database_id.copy_from_slice(&bytes[44..60]);
        let recovery_max_symbol_bytes = u64::from_le_bytes(read_arr8(&bytes[60..68]));
        let recovery_max_batch_bytes = u64::from_le_bytes(read_arr8(&bytes[68..76]));
        let recovery_max_stream_bytes = u64::from_le_bytes(read_arr8(&bytes[76..84]));
        let recovery_max_records = u64::from_le_bytes(read_arr8(&bytes[84..92]));
        let mut key_verifier = [0u8; 32];
        key_verifier.copy_from_slice(&bytes[96..128]);
        let encrypted = (capabilities & NATIVE_ECS_CAP_ENCRYPTED_XCHACHA20_POLY1305) != 0;
        let authenticated = (capabilities & NATIVE_ECS_CAP_AUTHENTICATED_SYMBOLS) != 0;
        if encrypted && !authenticated {
            return Err(FrankenError::DatabaseCorrupt {
                detail: "encrypted native ECS manifest must also require authenticated symbols"
                    .to_owned(),
            });
        }
        if !authenticated && key_verifier != [0u8; 32] {
            return Err(FrankenError::DatabaseCorrupt {
                detail: "unauthenticated native ECS manifest carries unexpected key verifier"
                    .to_owned(),
            });
        }
        Ok(Self {
            format_version,
            page_size,
            symbol_size,
            max_block_size,
            repair_overhead_bps,
            capabilities,
            database_id,
            recovery_max_symbol_bytes,
            recovery_max_batch_bytes,
            recovery_max_stream_bytes,
            recovery_max_records,
            key_verifier,
        })
    }

    #[must_use]
    pub const fn is_encrypted(&self) -> bool {
        (self.capabilities & NATIVE_ECS_CAP_ENCRYPTED_XCHACHA20_POLY1305) != 0
    }

    #[must_use]
    pub const fn is_authenticated(&self) -> bool {
        (self.capabilities & NATIVE_ECS_CAP_AUTHENTICATED_SYMBOLS) != 0
    }

    fn durability_limits(&self) -> Result<NativeDurabilityLimits> {
        Ok(NativeDurabilityLimits {
            max_symbol_bytes: usize::try_from(self.recovery_max_symbol_bytes)
                .map_err(|_| FrankenError::TooBig)?,
            max_batch_bytes: usize::try_from(self.recovery_max_batch_bytes)
                .map_err(|_| FrankenError::TooBig)?,
            max_stream_bytes: self.recovery_max_stream_bytes,
            max_records: usize::try_from(self.recovery_max_records)
                .map_err(|_| FrankenError::TooBig)?,
        })
    }

    fn repair_overhead_f64(&self) -> f64 {
        f64::from(self.repair_overhead_bps) / 10_000.0
    }

    fn validate_options_match(&self, options: &NativeOpenOptions) -> Result<()> {
        if let Some(requested_ps) = options.page_size
            && requested_ps != self.page_size
        {
            return Err(FrankenError::TypeMismatch {
                expected: format!("native ECS page_size={}", self.page_size),
                actual: format!("page_size={requested_ps}"),
            });
        }
        if let Some(requested_bps) = options.repair_overhead_bps
            && requested_bps != self.repair_overhead_bps
        {
            return Err(FrankenError::TypeMismatch {
                expected: format!(
                    "native ECS repair_overhead_bps={}",
                    self.repair_overhead_bps
                ),
                actual: format!("repair_overhead_bps={requested_bps}"),
            });
        }
        let prefix = self.header_prefix_bytes();
        match (
            self.is_encrypted(),
            self.is_authenticated(),
            &options.encryption,
        ) {
            (false, false, NativeEncryptionConfig::None) => Ok(()),
            (false, false, _) => Err(FrankenError::Unsupported),
            (true, true, NativeEncryptionConfig::EncryptedXChaCha20Poly1305 { key })
            | (false, true, NativeEncryptionConfig::AuthenticatedRaptorQ { key }) => {
                let actual = compute_key_verifier(key, &prefix);
                if constant_time_eq_32(&actual, &self.key_verifier) {
                    Ok(())
                } else {
                    Err(FrankenError::AuthDenied)
                }
            }
            (_, true, NativeEncryptionConfig::None) => Err(FrankenError::AuthDenied),
            (true, true, NativeEncryptionConfig::AuthenticatedRaptorQ { .. })
            | (false, true, NativeEncryptionConfig::EncryptedXChaCha20Poly1305 { .. }) => {
                Err(FrankenError::Unsupported)
            }
            (true, false, _) => Err(FrankenError::DatabaseCorrupt {
                detail: "invalid native ECS manifest capability flags".to_owned(),
            }),
        }
    }
}

/// Live codec counters shared between [`NativeEcsCodec`] and
/// [`NativeEcsBackend`].
#[derive(Debug, Default)]
pub struct NativeCodecMetrics {
    pub objects_encoded: AtomicU64,
    pub objects_decoded: AtomicU64,
    pub symbols_encoded: AtomicU64,
    pub symbols_decoded: AtomicU64,
    pub repair_symbols_encoded: AtomicU64,
    pub repair_reconstructions: AtomicU64,
}

/// Instrumented production native ECS object codec wrapping
/// [`RaptorQNativeCodec`] with optional XChaCha20-Poly1305 payload encryption.
pub struct NativeEcsCodec {
    inner: RaptorQNativeCodec,
    encryption_key: Option<[u8; 32]>,
    aead_aad: [u8; 36],
    metrics: Arc<NativeCodecMetrics>,
}

impl NativeEcsCodec {
    fn new(
        manifest: &NativeEcsManifest,
        encryption: &NativeEncryptionConfig,
        metrics: Arc<NativeCodecMetrics>,
    ) -> Result<Self> {
        let (auth_key, encryption_key) = match encryption {
            NativeEncryptionConfig::None => (None, None),
            NativeEncryptionConfig::AuthenticatedRaptorQ { key } => {
                (Some(derive_subkey(key, b"fsqlite:necs:v1:auth")), None)
            }
            NativeEncryptionConfig::EncryptedXChaCha20Poly1305 { key } => (
                Some(derive_subkey(key, b"fsqlite:necs:v1:auth")),
                Some(derive_subkey(key, b"fsqlite:necs:v1:aead")),
            ),
        };
        let inner = RaptorQNativeCodec::with_repair_overhead(auth_key, manifest.repair_overhead_f64())?;
        let mut aead_aad = [0u8; 36];
        aead_aad[..20].copy_from_slice(b"fsqlite:necs:v1:aead");
        aead_aad[20..36].copy_from_slice(&manifest.database_id);
        Ok(Self {
            inner,
            encryption_key,
            aead_aad,
            metrics,
        })
    }
}

impl NativeObjectCodec for NativeEcsCodec {
    fn encode(&self, cx: &Cx, payload: &[u8]) -> Result<Vec<SymbolRecord>> {
        let wire_payload;
        let to_encode = if let Some(key) = &self.encryption_key {
            wire_payload = encrypt_native_ecs_payload(cx, key, &self.aead_aad, payload)?;
            wire_payload.as_slice()
        } else {
            payload
        };
        let records = self.inner.encode(cx, to_encode)?;
        let total = u64::try_from(records.len()).unwrap_or(u64::MAX);
        let repair = u64::try_from(
            records
                .iter()
                .filter(|record| (record.esi & REPAIR_BIT) != 0)
                .count(),
        )
        .unwrap_or(u64::MAX);
        self.metrics.objects_encoded.fetch_add(1, Ordering::Relaxed);
        self.metrics
            .symbols_encoded
            .fetch_add(total, Ordering::Relaxed);
        self.metrics
            .repair_symbols_encoded
            .fetch_add(repair, Ordering::Relaxed);
        Ok(records)
    }

    fn decode(&self, cx: &Cx, object_id: ObjectId, records: &[SymbolRecord]) -> Result<Vec<u8>> {
        let missing_source = missing_any_source_symbol(records);
        let wire_payload = self.inner.decode(cx, object_id, records)?;
        let plaintext = if let Some(key) = &self.encryption_key {
            decrypt_native_ecs_payload(cx, key, &self.aead_aad, &wire_payload)?
        } else {
            wire_payload
        };
        self.metrics.objects_decoded.fetch_add(1, Ordering::Relaxed);
        self.metrics.symbols_decoded.fetch_add(
            u64::try_from(records.len()).unwrap_or(u64::MAX),
            Ordering::Relaxed,
        );
        if missing_source {
            self.metrics
                .repair_reconstructions
                .fetch_add(1, Ordering::Relaxed);
        }
        Ok(plaintext)
    }
}

fn missing_any_source_symbol(records: &[SymbolRecord]) -> bool {
    let Some(first) = records.first() else {
        return false;
    };
    let oti = first.oti;
    if oti.t == 0 || oti.f == 0 {
        return false;
    }
    let mut source_esids = std::collections::BTreeSet::new();
    for record in records {
        if (record.esi & REPAIR_BIT) == 0 {
            let block = (record.esi >> BLOCK_SHIFT) & 0xFF;
            let esi = record.esi & ESI_MASK;
            source_esids.insert((block, esi));
        }
    }
    let mut total_k = 0usize;
    for block in 0..oti.z {
        let offset = u64::from(block) * u64::from(NATIVE_ECS_MAX_BLOCK_SIZE);
        let Some(rem) = oti.f.checked_sub(offset) else {
            return false;
        };
        let block_bytes = rem.min(u64::from(NATIVE_ECS_MAX_BLOCK_SIZE));
        let k = block_bytes.div_ceil(u64::from(oti.t));
        total_k = total_k.saturating_add(usize::try_from(k).unwrap_or(usize::MAX));
    }
    source_esids.len() < total_k
}

enum NativePagerHandle {
    Live(NativePager<DynVfsFile, DynVfsFile, NativeEcsCodec>),
    Snapshot(NativeSnapshotPager),
}

/// Live Native ECS pager backend wrapped inside [`PagerBackend::Native`](crate::connection::PagerBackend).
pub struct NativeEcsBackend {
    vfs: DynVfs,
    manifest_path: PathBuf,
    symbol_stream_path: PathBuf,
    marker_stream_path: PathBuf,
    manifest: NativeEcsManifest,
    page_size: PageSize,
    read_only: bool,
    bootstrapped_empty: bool,
    recovery: NativeRecoverySummary,
    codec_metrics: Arc<NativeCodecMetrics>,
    pager_counters: Arc<NativePagerCounters>,
    handle: NativePagerHandle,
    closed: AtomicBool,
}

impl fmt::Debug for NativeEcsBackend {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("NativeEcsBackend")
            .field("manifest_path", &self.manifest_path)
            .field("page_size", &self.page_size)
            .field("read_only", &self.read_only)
            .field("capabilities", &format_args!("0x{:x}", self.manifest.capabilities))
            .finish_non_exhaustive()
    }
}

/// Compute the deterministic companion symbol-stream path for `manifest_path`.
#[must_use]
pub fn native_symbol_stream_path(manifest_path: &Path) -> PathBuf {
    let mut os = manifest_path.as_os_str().to_os_string();
    os.push("-ecs-symbols");
    PathBuf::from(os)
}

/// Compute the deterministic companion commit-marker stream path for
/// `manifest_path`.
#[must_use]
pub fn native_marker_stream_path(manifest_path: &Path) -> PathBuf {
    let mut os = manifest_path.as_os_str().to_os_string();
    os.push("-ecs-markers");
    PathBuf::from(os)
}

impl NativeEcsBackend {
    /// Open or create a Native ECS database on the provided [`DynVfs`].
    ///
    /// All option, format, capability, and key validation executes BEFORE
    /// creating or mutating any file bytes.
    pub async fn open_with_vfs(
        cx: &Cx,
        vfs: DynVfs,
        manifest_path: PathBuf,
        options: &NativeOpenOptions,
    ) -> Result<Self> {
        cx.checkpoint().map_err(|_| FrankenError::Abort)?;
        options.validate_preflight()?;

        let symbol_stream_path = native_symbol_stream_path(&manifest_path);
        let marker_stream_path = native_marker_stream_path(&manifest_path);

        let manifest_exists = vfs.access(cx, &manifest_path, AccessFlags::EXISTS)?;
        if manifest_exists {
            Self::open_existing(
                cx,
                vfs,
                manifest_path,
                symbol_stream_path,
                marker_stream_path,
                options,
            )
            .await
        } else {
            Self::create_new(
                cx,
                vfs,
                manifest_path,
                symbol_stream_path,
                marker_stream_path,
                options,
            )
            .await
        }
    }

    async fn create_new(
        cx: &Cx,
        vfs: DynVfs,
        manifest_path: PathBuf,
        symbol_stream_path: PathBuf,
        marker_stream_path: PathBuf,
        options: &NativeOpenOptions,
    ) -> Result<Self> {
        if options.read_only || !options.create_if_missing {
            return Err(FrankenError::CannotOpen {
                path: manifest_path,
            });
        }
        // Refuse stray companion streams without a manifest so we never clobber
        // or adopt an orphaned/partial dataset.
        if vfs.access(cx, &symbol_stream_path, AccessFlags::EXISTS)?
            || vfs.access(cx, &marker_stream_path, AccessFlags::EXISTS)?
        {
            return Err(FrankenError::DatabaseCorrupt {
                detail: format!(
                    "native ECS companion stream already exists without manifest '{}'",
                    manifest_path.display()
                ),
            });
        }
        let page_size_u32 = options.page_size.unwrap_or(PageSize::DEFAULT.get());
        let page_size = PageSize::new(page_size_u32).ok_or_else(|| FrankenError::OutOfRange {
            what: "native ECS page_size".to_owned(),
            value: page_size_u32.to_string(),
        })?;
        let repair_overhead_bps = options
            .repair_overhead_bps
            .unwrap_or(NATIVE_ECS_DEFAULT_REPAIR_OVERHEAD_BPS);
        let limits = NativeDurabilityLimits {
            max_symbol_bytes: options.max_symbol_bytes,
            max_batch_bytes: options.max_batch_bytes,
            max_stream_bytes: options.max_stream_bytes,
            max_records: options.max_records,
        };
        let nonce = generate_fresh_page_nonce(cx)?;
        let mut database_id = [0u8; 16];
        database_id.copy_from_slice(&nonce[..16]);
        let manifest = NativeEcsManifest::new(
            page_size_u32,
            repair_overhead_bps,
            &options.encryption,
            database_id,
            limits,
        )?;
        let codec_metrics = Arc::new(NativeCodecMetrics::default());
        let codec = NativeEcsCodec::new(&manifest, &options.encryption, Arc::clone(&codec_metrics))?;

        let create_flags = VfsOpenFlags::READWRITE
            | VfsOpenFlags::CREATE
            | VfsOpenFlags::EXCLUSIVE
            | VfsOpenFlags::MAIN_DB;
        let (symbols, _) = vfs.open(cx, Some(&symbol_stream_path), create_flags)?;
        let (markers, _) = match vfs.open(cx, Some(&marker_stream_path), create_flags) {
            Ok(opened) => opened,
            Err(err) => {
                let mut symbols = symbols;
                let _ = symbols.close(cx);
                return Err(err);
            }
        };
        let log = NativeDurabilityLog::create(cx, symbols, markers, limits)?;
        let store = NativePageStore::new(log, codec, page_size_u32, NativePageLimits::default())?;
        let pager = NativePager::new(store)?;

        // Commit valid genesis Page 1 (SQLite header + empty sqlite_master leaf)
        // through the real NativePager two-barrier commit path.
        bootstrap_genesis_page_one(cx, &pager, page_size).await?;

        // Persist the bound 256-byte manifest durably after genesis commits.
        let manifest_bytes = manifest.to_bytes();
        let (mut manifest_file, _) = vfs.open(cx, Some(&manifest_path), create_flags)?;
        let write_res = async {
            manifest_file.write(cx, &manifest_bytes, 0).await?;
            manifest_file.sync(cx, SyncFlags::FULL)?;
            Ok::<(), FrankenError>(())
        }
        .await;
        let close_res = manifest_file.close(cx);
        if let Err(err) = write_res.and(close_res) {
            let _ = pager.close(cx);
            return Err(err);
        }

        let pager_counters = pager.counters_handle();
        Ok(Self {
            vfs,
            manifest_path,
            symbol_stream_path,
            marker_stream_path,
            manifest,
            page_size,
            read_only: false,
            bootstrapped_empty: true,
            recovery: NativeRecoverySummary::default(),
            codec_metrics,
            pager_counters,
            handle: NativePagerHandle::Live(pager),
            closed: AtomicBool::new(false),
        })
    }

    async fn open_existing(
        cx: &Cx,
        vfs: DynVfs,
        manifest_path: PathBuf,
        symbol_stream_path: PathBuf,
        marker_stream_path: PathBuf,
        options: &NativeOpenOptions,
    ) -> Result<Self> {
        // Step 1: Read and validate the manifest read-only BEFORE opening any
        // companion streams or writing a single byte.
        let manifest_bytes = read_entire_file_readonly(cx, &vfs, &manifest_path).await?;
        let manifest = NativeEcsManifest::from_bytes(&manifest_path, &manifest_bytes)?;
        manifest.validate_options_match(options)?;

        let page_size = PageSize::new(manifest.page_size).ok_or_else(|| {
            FrankenError::DatabaseCorrupt {
                detail: format!("invalid native ECS page size {}", manifest.page_size),
            }
        })?;
        let limits = manifest.durability_limits()?;

        // Step 2: Confirm both companion streams exist before opening.
        if !vfs.access(cx, &symbol_stream_path, AccessFlags::EXISTS)?
            || !vfs.access(cx, &marker_stream_path, AccessFlags::EXISTS)?
        {
            return Err(FrankenError::DatabaseCorrupt {
                detail: format!(
                    "native ECS companion streams missing for manifest '{}'",
                    manifest_path.display()
                ),
            });
        }

        let stream_flags = if options.read_only {
            VfsOpenFlags::READONLY | VfsOpenFlags::MAIN_DB
        } else {
            VfsOpenFlags::READWRITE | VfsOpenFlags::MAIN_DB
        };
        let (symbols, _) = vfs.open(cx, Some(&symbol_stream_path), stream_flags)?;
        let (markers, _) = match vfs.open(cx, Some(&marker_stream_path), stream_flags) {
            Ok(opened) => opened,
            Err(err) => {
                let mut symbols = symbols;
                let _ = symbols.close(cx);
                return Err(err);
            }
        };

        let codec_metrics = Arc::new(NativeCodecMetrics::default());
        let codec = NativeEcsCodec::new(&manifest, &options.encryption, Arc::clone(&codec_metrics))?;

        let (store, report): (_, NativeDurabilityRecovery) = NativePageStore::recover(
            cx,
            symbols,
            markers,
            codec,
            manifest.page_size,
            limits,
            NativePageLimits::default(),
        )
        .await?;

        let repaired_objects = codec_metrics.repair_reconstructions.load(Ordering::Relaxed);
        let mut recovery = NativeRecoverySummary {
            recovered_commits: report.markers.len(),
            recovered_symbol_records: report.symbol_records,
            erased_symbols: report.erased_symbols,
            repaired_objects,
            symbol_tail_bytes_found: report.symbol_tail_bytes,
            marker_tail_bytes_found: report.marker_tail_bytes,
            torn_tail_reconciled: false,
        };

        if options.read_only {
            let pager = NativePager::new(store)?;
            let snapshot_pager = if report.append_blocked() {
                pager.capture_recovered_snapshot(cx)?
            } else {
                pager.capture_snapshot(cx)?
            };
            let _ = pager.close(cx);
            let pager_counters = snapshot_pager.counters_handle();
            return Ok(Self {
                vfs,
                manifest_path,
                symbol_stream_path,
                marker_stream_path,
                manifest,
                page_size,
                read_only: true,
                bootstrapped_empty: false,
                recovery,
                codec_metrics,
                pager_counters,
                handle: NativePagerHandle::Snapshot(snapshot_pager),
                closed: AtomicBool::new(false),
            });
        }

        // Read-write open: if an uncommitted torn tail was verified past the
        // last complete committed prefix, reconcile ONLY those proven
        // uncommitted trailing bytes and reopen cleanly so future writes work.
        let pager = if report.append_blocked() {
            let mut store = store;
            store.close(cx)?;
            truncate_uncommitted_tail(
                cx,
                &vfs,
                &symbol_stream_path,
                report.symbol_tail_bytes,
            )?;
            truncate_uncommitted_tail(
                cx,
                &vfs,
                &marker_stream_path,
                report.marker_tail_bytes,
            )?;
            recovery.torn_tail_reconciled = true;
            let (symbols2, _) = vfs.open(cx, Some(&symbol_stream_path), stream_flags)?;
            let (markers2, _) = match vfs.open(cx, Some(&marker_stream_path), stream_flags) {
                Ok(opened) => opened,
                Err(err) => {
                    let mut symbols2 = symbols2;
                    let _ = symbols2.close(cx);
                    return Err(err);
                }
            };
            let codec2 =
                NativeEcsCodec::new(&manifest, &options.encryption, Arc::clone(&codec_metrics))?;
            let (store2, report2) = NativePageStore::recover(
                cx,
                symbols2,
                markers2,
                codec2,
                manifest.page_size,
                limits,
                NativePageLimits::default(),
            )
            .await?;
            if report2.append_blocked() {
                let mut store2 = store2;
                let _ = store2.close(cx);
                return Err(FrankenError::BusyRecovery);
            }
            NativePager::new(store2)?
        } else {
            NativePager::new(store)?
        };

        // If the manifest existed before the genesis page-1 commit finished
        // (committed_tip == 0), initialize Page 1 now.
        let mut bootstrapped_empty = false;
        if pager.committed_tip()? == CommitSeq::ZERO {
            bootstrap_genesis_page_one(cx, &pager, page_size).await?;
            bootstrapped_empty = true;
        }

        let pager_counters = pager.counters_handle();
        Ok(Self {
            vfs,
            manifest_path,
            symbol_stream_path,
            marker_stream_path,
            manifest,
            page_size,
            read_only: false,
            bootstrapped_empty,
            recovery,
            codec_metrics,
            pager_counters,
            handle: NativePagerHandle::Live(pager),
            closed: AtomicBool::new(false),
        })
    }

    /// Begin a native transaction dispatched directly into
    /// [`TransactionKind::Native`].
    pub fn begin(&self, cx: &Cx, mode: TransactionMode) -> Result<TransactionKind> {
        match &self.handle {
            NativePagerHandle::Live(pager) => {
                // `Connection` opens autocommit write transactions in
                // `TransactionMode::Immediate`. NativePager serializes commits
                // at publication with optimistic page-version validation, so
                // Immediate/Exclusive map to Concurrent while ReadOnly stays
                // strictly ReadOnly.
                let native_mode = match mode {
                    TransactionMode::ReadOnly => TransactionMode::ReadOnly,
                    TransactionMode::Deferred
                    | TransactionMode::Immediate
                    | TransactionMode::Exclusive
                    | TransactionMode::Concurrent => TransactionMode::Concurrent,
                };
                let txn = pager.begin(cx, native_mode)?;
                Ok(TransactionKind::from(txn))
            }
            NativePagerHandle::Snapshot(snapshot_pager) => {
                let txn = snapshot_pager.begin(cx, mode)?;
                Ok(TransactionKind::from(txn))
            }
        }
    }

    #[must_use]
    pub fn db_path(&self) -> &Path {
        &self.manifest_path
    }

    #[must_use]
    pub const fn page_size(&self) -> PageSize {
        self.page_size
    }

    #[must_use]
    pub const fn is_readonly(&self) -> bool {
        self.read_only
    }

    #[must_use]
    pub const fn was_bootstrapped_empty(&self) -> bool {
        self.bootstrapped_empty
    }

    #[must_use]
    pub fn committed_tip(&self) -> CommitSeq {
        match &self.handle {
            NativePagerHandle::Live(pager) => pager.committed_tip().unwrap_or(CommitSeq::ZERO),
            NativePagerHandle::Snapshot(pager) => pager.snapshot().commit_seq(),
        }
    }

    #[must_use]
    pub fn published_snapshot(&self) -> PagerPublishedSnapshot {
        let tip = self.committed_tip();
        PagerPublishedSnapshot {
            snapshot_gen: tip.get().saturating_mul(2),
            visible_commit_seq: tip,
            db_size: 0,
            journal_mode: fsqlite_pager::JournalMode::Delete,
            freelist_count: 0,
            checkpoint_active: false,
            page_set_size: 0,
        }
    }

    pub fn close(&self, cx: &Cx) -> Result<()> {
        if self.closed.swap(true, Ordering::AcqRel) {
            return Ok(());
        }
        match &self.handle {
            NativePagerHandle::Live(pager) => pager.close(cx),
            NativePagerHandle::Snapshot(_) => Ok(()),
        }
    }

    /// Return a point-in-time metadata and telemetry snapshot for this backend.
    #[must_use]
    pub fn storage_info(&self) -> NativeStorageInfo {
        let counters = self.pager_counters.snapshot();
        NativeStorageInfo {
            manifest_path: self.manifest_path.clone(),
            symbol_stream_path: self.symbol_stream_path.clone(),
            marker_stream_path: self.marker_stream_path.clone(),
            format_version: self.manifest.format_version,
            page_size: self.manifest.page_size,
            symbol_size: self.manifest.symbol_size,
            max_block_size: self.manifest.max_block_size,
            repair_overhead_bps: self.manifest.repair_overhead_bps,
            capabilities: self.manifest.capabilities,
            database_id: self.manifest.database_id,
            encrypted: self.manifest.is_encrypted(),
            authenticated_symbols: self.manifest.is_authenticated(),
            read_only: self.read_only,
            committed_tip: self.committed_tip().get(),
            page_reads: counters.page_reads,
            page_writes: counters.page_writes,
            page_allocations: counters.page_allocations,
            page_frees: counters.page_frees,
            commits: counters.commits,
            objects_encoded: self.codec_metrics.objects_encoded.load(Ordering::Relaxed),
            objects_decoded: self.codec_metrics.objects_decoded.load(Ordering::Relaxed),
            symbols_encoded: self.codec_metrics.symbols_encoded.load(Ordering::Relaxed),
            symbols_decoded: self.codec_metrics.symbols_decoded.load(Ordering::Relaxed),
            repair_symbols_encoded: self
                .codec_metrics
                .repair_symbols_encoded
                .load(Ordering::Relaxed),
            repair_reconstructions: self
                .codec_metrics
                .repair_reconstructions
                .load(Ordering::Relaxed),
            recovery: self.recovery,
        }
    }

    /// Return the stable [`FileIdentity`] of the manifest path when available.
    pub fn file_identity(&self, cx: &Cx) -> Result<Option<FileIdentity>> {
        let (mut file, _) = self.vfs.open(
            cx,
            Some(&self.manifest_path),
            VfsOpenFlags::READONLY | VfsOpenFlags::MAIN_DB,
        )?;
        let identity = file.file_identity();
        let _ = file.close(cx);
        identity
    }
}

async fn bootstrap_genesis_page_one(
    cx: &Cx,
    pager: &NativePager<DynVfsFile, DynVfsFile, NativeEcsCodec>,
    page_size: PageSize,
) -> Result<()> {
    let page_len = page_size.as_usize();
    let header = DatabaseHeader {
        page_size,
        page_count: 1,
        ..DatabaseHeader::default()
    };
    let header_bytes = header.to_bytes().map_err(|err| {
        FrankenError::Internal(format!("failed to encode native ECS genesis header: {err}"))
    })?;
    let mut page1 = vec![0u8; page_len];
    page1[..DATABASE_HEADER_SIZE].copy_from_slice(&header_bytes);
    let usable = page_size.usable(header.reserved_per_page);
    BTreePageHeader::write_empty_leaf_table(&mut page1, DATABASE_HEADER_SIZE, usable);

    let mut txn = pager.begin(cx, TransactionMode::Concurrent)?;
    txn.write_page(cx, PageNumber::ONE, &page1).await?;
    txn.commit(cx).await?;
    Ok(())
}

async fn read_entire_file_readonly(cx: &Cx, vfs: &DynVfs, path: &Path) -> Result<Vec<u8>> {
    let (mut file, _) = vfs.open(
        cx,
        Some(path),
        VfsOpenFlags::READONLY | VfsOpenFlags::MAIN_DB,
    )?;
    let size_res = file.file_size(cx);
    let bytes_res = match size_res {
        Ok(size) => {
            if size > 4096 {
                // Any valid native manifest is exactly 256 bytes; reading just
                // the first 16 bytes suffices to classify non-native files
                // (including large SQLite DBs) without allocating gigabytes.
                let mut prefix = vec![0u8; 16];
                file.read(cx, &mut prefix, 0).await.map(|_| prefix)
            } else {
                let len = usize::try_from(size).map_err(|_| FrankenError::TooBig)?;
                let mut buf = vec![0u8; len];
                if len > 0 {
                    file.read(cx, &mut buf, 0).await?;
                }
                Ok(buf)
            }
        }
        Err(err) => Err(err),
    };
    let _ = file.close(cx);
    bytes_res
}

fn truncate_uncommitted_tail(cx: &Cx, vfs: &DynVfs, path: &Path, tail_bytes: u64) -> Result<()> {
    if tail_bytes == 0 {
        return Ok(());
    }
    let (mut file, _) = vfs.open(
        cx,
        Some(path),
        VfsOpenFlags::READWRITE | VfsOpenFlags::MAIN_DB,
    )?;
    let op_res = (|| {
        let size = file.file_size(cx)?;
        let new_len = size
            .checked_sub(tail_bytes)
            .ok_or_else(|| FrankenError::DatabaseCorrupt {
                detail: format!(
                    "native ECS tail {tail_bytes} exceeds stream size {size} for '{}'",
                    path.display()
                ),
            })?;
        file.truncate(cx, new_len)?;
        file.durable_sync(cx, SyncKind::FullDurable)?;
        Ok(())
    })();
    let close_res = file.close(cx);
    op_res.and(close_res)
}

fn compute_key_verifier(key: &[u8; 32], prefix: &[u8; 96]) -> [u8; 32] {
    let verifier_key = derive_subkey(key, b"fsqlite:necs:v1:key-verifier");
    let mut hasher = blake3::Hasher::new_keyed(&verifier_key);
    hasher.update(b"fsqlite:necs:v1:manifest-prefix");
    hasher.update(prefix);
    *hasher.finalize().as_bytes()
}

fn derive_subkey(master_key: &[u8; 32], domain: &[u8]) -> [u8; 32] {
    let mut hasher = blake3::Hasher::new_keyed(master_key);
    hasher.update(domain);
    *hasher.finalize().as_bytes()
}

fn constant_time_eq_32(a: &[u8; 32], b: &[u8; 32]) -> bool {
    let mut diff = 0u8;
    for (&x, &y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

fn read_arr4(slice: &[u8]) -> [u8; 4] {
    let mut out = [0u8; 4];
    out.copy_from_slice(&slice[..4]);
    out
}

fn read_arr8(slice: &[u8]) -> [u8; 8] {
    let mut out = [0u8; 8];
    out.copy_from_slice(&slice[..8]);
    out
}
