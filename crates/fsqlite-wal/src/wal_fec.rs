//! WAL-FEC sidecar format (`.wal-fec`) for self-healing WAL durability (§3.4.1).
//!
//! The sidecar is append-only. Each group is encoded as:
//! 1. length-prefixed [`WalFecGroupMeta`]
//! 2. `R` length-prefixed ECS [`SymbolRecord`] repair symbols (`esi = K..K+R-1`)
//!
//! Source symbols remain in `.wal` frames and are never duplicated in sidecar.

#[path = "wal_fec_replay.rs"]
pub mod replay;

use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::fmt;
use std::fs;
use std::io::{Read, Seek, SeekFrom, Write};
use std::mem::size_of;
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, Weak};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use asupersync::channel::mpsc;
use asupersync::cx::Cx as NativeCx;
use asupersync::runtime::{
    JoinHandle as AsyncJoinHandle, RuntimeHandle, spawn_blocking, yield_now,
};
use fsqlite_error::{FrankenError, Result};
use fsqlite_types::{ObjectId, Oti, PageSize, SymbolRecord, SymbolRecordFlags, cx::Cx};
use tracing::{debug, error, info, trace, warn};
use xxhash_rust::xxh3::xxh3_64;

use crate::checksum::{
    SqliteWalChecksum, WalFrameHeader, WalHeader, WalSalts, Xxh3Checksum128,
    compute_wal_frame_checksum, validate_wal_header_checksum, verify_wal_fec_source_hash,
    wal_fec_source_hash_xxh3_128,
};

/// Magic bytes for [`WalFecGroupMeta`].
pub const WAL_FEC_GROUP_META_MAGIC: [u8; 8] = *b"FSQLWFEC";
/// Current [`WalFecGroupMeta`] wire version.
pub const WAL_FEC_GROUP_META_VERSION: u32 = 1;
/// Default `PRAGMA raptorq_repair_symbols` value: 0, no repair symbols.
///
/// It applies to a database whose `.wal-fec` holds no configuration header.
/// Generation is opt-in (`PRAGMA raptorq_repair_symbols = N`): bd-71vt5, owner
/// decision 2026-11-17, kept on 2026-11-21 after WAL recovery at open began
/// repairing from the symbols (bd-1hi.11), because generation costs every FULL
/// commit.
pub const DEFAULT_RAPTORQ_REPAIR_SYMBOLS: u8 = 0;
/// Maximum accepted `PRAGMA raptorq_repair_symbols` value (`u8` range).
pub const MAX_RAPTORQ_REPAIR_SYMBOLS: u8 = u8::MAX;
/// Magic bytes for the optional `.wal-fec` configuration header.
pub const WAL_FEC_PRAGMA_HEADER_MAGIC: [u8; 8] = *b"FSQLWFCP";
/// Current `.wal-fec` configuration header version.
pub const WAL_FEC_PRAGMA_HEADER_VERSION: u32 = 1;
/// Largest repair group, in frames (RFC 6330 K'max).
///
/// A WAL-FEC group is one commit, so a commit of more frames has no repair
/// group. New groups split into source blocks of at most
/// [`WAL_FEC_MAX_BLOCK_SOURCE_SYMBOLS`]; a one-block group of this size (as
/// earlier sidecars hold) is still read, and the RaptorQ encoder and decoder
/// panic beyond it.
pub const WAL_FEC_MAX_SOURCE_SYMBOLS: u32 = 56_403;

/// The most source frames one RaptorQ source block of a repair group holds.
///
/// bd-mcpbv item 2: a commit of K frames is one group (its commit frame is
/// still the group's only commit point) with Z = ceil(K / this) source blocks
/// (`Oti::z`), each encoded and decoded on its own. Encode cost grows about
/// 3.2x per doubling of a block's K, so a bounded block makes a commit's
/// encode cost linear in its frames. At most 256 blocks cover
/// [`WAL_FEC_MAX_SOURCE_SYMBOLS`].
pub const WAL_FEC_MAX_BLOCK_SOURCE_SYMBOLS: u32 = 256;

/// RFC 6330 numbers source blocks with 8 bits.
pub const WAL_FEC_MAX_SOURCE_BLOCKS: u32 = 256;

/// RFC 6330's FEC payload ID: the source block number above a 24-bit ESI.
const WAL_FEC_BLOCK_ESI_BITS: u32 = 24;

/// One RaptorQ source block of a repair group: `k` source frames starting at
/// group index `first`, with source block number `sbn`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WalFecSourceBlock {
    pub sbn: u32,
    pub first: u32,
    pub k: u32,
}

impl WalFecSourceBlock {
    /// A symbol's ESI as the sidecar carries it: the block number above the
    /// block-local ESI. For a one-block group this is the local ESI itself.
    #[must_use]
    pub const fn packed_esi(&self, local_esi: u32) -> u32 {
        (self.sbn << WAL_FEC_BLOCK_ESI_BITS) | local_esi
    }

    /// The `j`th repair symbol's packed ESI (local ESI `k + j`).
    #[must_use]
    pub const fn repair_esi(&self, j: u32) -> u32 {
        self.packed_esi(self.k + j)
    }
}

/// How many source blocks a new repair group of `k_source` frames gets.
#[must_use]
pub const fn wal_fec_source_block_count(k_source: u32) -> u32 {
    let blocks = k_source.div_ceil(WAL_FEC_MAX_BLOCK_SOURCE_SYMBOLS);
    if blocks == 0 { 1 } else { blocks }
}

/// Split a packed ESI into (source block number, block-local ESI).
#[must_use]
pub const fn wal_fec_unpack_esi(esi: u32) -> (u32, u32) {
    (
        esi >> WAL_FEC_BLOCK_ESI_BITS,
        esi & ((1 << WAL_FEC_BLOCK_ESI_BITS) - 1),
    )
}

const LENGTH_PREFIX_BYTES: usize = 4;
const META_FIXED_PREFIX_BYTES: usize = 8 + 4 + (8 * 4) + 22 + 16;
const META_CHECKSUM_BYTES: usize = 8;
const WAL_FEC_PRAGMA_HEADER_BYTES: usize = 8 + 4 + 1 + 3 + 8;
/// Maximum queued repair events. 512 is sufficient for databases with up to
/// ~500 concurrent corrupted frames. Exhaustion means repair events are dropped
/// (logged, not silently lost). Monitor `wal_fec_repair_events_dropped` counter.
const RAPTORQ_REPAIR_EVENT_CAPACITY: usize = 512;
/// Maximum queued repair evidence records. 2048 covers 4× the event capacity
/// to allow multiple evidence records per event (typical for multi-symbol repairs).
const RAPTORQ_REPAIR_EVIDENCE_CAPACITY: usize = 2048;

type RaptorqRepairEquation = (Vec<usize>, Vec<asupersync::raptorq::gf256::Gf256>);

trait IntoWalFecRepairEquation {
    fn into_wal_fec_result(self, esi: u32) -> Result<RaptorqRepairEquation>;
}

impl IntoWalFecRepairEquation for RaptorqRepairEquation {
    fn into_wal_fec_result(self, _esi: u32) -> Result<RaptorqRepairEquation> {
        Ok(self)
    }
}

impl IntoWalFecRepairEquation for Option<RaptorqRepairEquation> {
    fn into_wal_fec_result(self, esi: u32) -> Result<RaptorqRepairEquation> {
        self.ok_or_else(|| FrankenError::WalCorrupt {
            detail: format!("invalid RaptorQ repair ESI {esi}: unsupported domain"),
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct WalFecPragmaHeader {
    magic: [u8; 8],
    version: u32,
    raptorq_repair_symbols: u8,
    reserved: [u8; 3],
    checksum: u64,
}

impl WalFecPragmaHeader {
    #[must_use]
    fn new(raptorq_repair_symbols: u8) -> Self {
        let mut header = Self {
            magic: WAL_FEC_PRAGMA_HEADER_MAGIC,
            version: WAL_FEC_PRAGMA_HEADER_VERSION,
            raptorq_repair_symbols,
            reserved: [0; 3],
            checksum: 0,
        };
        header.checksum = header.compute_checksum();
        header
    }

    fn from_prefix(bytes: &[u8]) -> Result<Option<Self>> {
        if bytes.len() < WAL_FEC_PRAGMA_HEADER_MAGIC.len() {
            return Ok(None);
        }

        let mut magic = [0_u8; 8];
        magic.copy_from_slice(&bytes[..8]);
        if magic != WAL_FEC_PRAGMA_HEADER_MAGIC {
            return Ok(None);
        }
        if bytes.len() < WAL_FEC_PRAGMA_HEADER_BYTES {
            return Err(FrankenError::WalCorrupt {
                detail: "truncated wal-fec pragma header".to_owned(),
            });
        }

        let version = u32::from_le_bytes(bytes[8..12].try_into().expect("fixed-length slice"));
        if version != WAL_FEC_PRAGMA_HEADER_VERSION {
            return Err(FrankenError::WalCorrupt {
                detail: format!(
                    "unsupported wal-fec pragma header version {version}, expected {WAL_FEC_PRAGMA_HEADER_VERSION}"
                ),
            });
        }

        let raptorq_repair_symbols = bytes[12];
        let mut reserved = [0_u8; 3];
        reserved.copy_from_slice(&bytes[13..16]);
        let checksum = u64::from_le_bytes(bytes[16..24].try_into().expect("fixed-length slice"));

        let header = Self {
            magic,
            version,
            raptorq_repair_symbols,
            reserved,
            checksum,
        };

        let computed = header.compute_checksum();
        if computed != checksum {
            return Err(FrankenError::WalCorrupt {
                detail: format!(
                    "wal-fec pragma header checksum mismatch: stored {checksum:#018x}, computed {computed:#018x}"
                ),
            });
        }

        Ok(Some(header))
    }

    fn read_from(mut reader: impl Read) -> Result<Option<Self>> {
        let mut bytes = [0_u8; WAL_FEC_PRAGMA_HEADER_BYTES];
        let mut read_len = 0;
        while read_len < bytes.len() {
            match reader.read(&mut bytes[read_len..]) {
                Ok(0) => break,
                Ok(count) => read_len += count,
                Err(err) if err.kind() == std::io::ErrorKind::Interrupted => {}
                Err(err) => return Err(err.into()),
            }
        }
        Self::from_prefix(&bytes[..read_len])
    }

    #[must_use]
    fn to_bytes(self) -> [u8; WAL_FEC_PRAGMA_HEADER_BYTES] {
        let mut out = [0_u8; WAL_FEC_PRAGMA_HEADER_BYTES];
        out[..8].copy_from_slice(&self.magic);
        out[8..12].copy_from_slice(&self.version.to_le_bytes());
        out[12] = self.raptorq_repair_symbols;
        out[13..16].copy_from_slice(&self.reserved);
        out[16..24].copy_from_slice(&self.checksum.to_le_bytes());
        out
    }

    #[must_use]
    fn compute_checksum(&self) -> u64 {
        let mut payload = [0_u8; 16];
        payload[..8].copy_from_slice(&self.magic);
        payload[8..12].copy_from_slice(&self.version.to_le_bytes());
        payload[12] = self.raptorq_repair_symbols;
        payload[13..16].copy_from_slice(&self.reserved);
        xxh3_64(&payload)
    }
}

/// Unique commit-group identifier:
/// `group_id := (wal_salt1, wal_salt2, end_frame_no)`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct WalFecGroupId {
    pub wal_salt1: u32,
    pub wal_salt2: u32,
    pub end_frame_no: u32,
}

impl fmt::Display for WalFecGroupId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "({}, {}, {})",
            self.wal_salt1, self.wal_salt2, self.end_frame_no
        )
    }
}

/// Builder fields for [`WalFecGroupMeta`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WalFecGroupMetaInit {
    pub wal_salt1: u32,
    pub wal_salt2: u32,
    pub start_frame_no: u32,
    pub end_frame_no: u32,
    pub db_size_pages: u32,
    pub page_size: u32,
    pub k_source: u32,
    pub r_repair: u32,
    pub oti: Oti,
    pub object_id: ObjectId,
    pub page_numbers: Vec<u32>,
    pub source_page_xxh3_128: Vec<Xxh3Checksum128>,
}

/// Length-prefixed metadata record preceding repair symbols.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WalFecGroupMeta {
    pub magic: [u8; 8],
    pub version: u32,
    pub wal_salt1: u32,
    pub wal_salt2: u32,
    pub start_frame_no: u32,
    pub end_frame_no: u32,
    pub db_size_pages: u32,
    pub page_size: u32,
    pub k_source: u32,
    pub r_repair: u32,
    pub oti: Oti,
    pub object_id: ObjectId,
    pub page_numbers: Vec<u32>,
    pub source_page_xxh3_128: Vec<Xxh3Checksum128>,
    pub checksum: u64,
}

impl WalFecGroupMeta {
    /// Create and validate metadata, computing checksum automatically.
    pub fn from_init(init: WalFecGroupMetaInit) -> Result<Self> {
        let mut meta = Self {
            magic: WAL_FEC_GROUP_META_MAGIC,
            version: WAL_FEC_GROUP_META_VERSION,
            wal_salt1: init.wal_salt1,
            wal_salt2: init.wal_salt2,
            start_frame_no: init.start_frame_no,
            end_frame_no: init.end_frame_no,
            db_size_pages: init.db_size_pages,
            page_size: init.page_size,
            k_source: init.k_source,
            r_repair: init.r_repair,
            oti: init.oti,
            object_id: init.object_id,
            page_numbers: init.page_numbers,
            source_page_xxh3_128: init.source_page_xxh3_128,
            checksum: 0,
        };
        meta.validate_invariants()?;
        meta.checksum = meta.compute_checksum();
        Ok(meta)
    }

    /// The group's RaptorQ source blocks, by RFC 6330's Partition[K, Z]: the
    /// first `K mod Z` blocks hold ceil(K / Z) frames, the rest floor(K / Z).
    /// A one-block group (every group written before bd-mcpbv item 2, and
    /// every commit of at most [`WAL_FEC_MAX_BLOCK_SOURCE_SYMBOLS`] frames) is
    /// the single block (0, 0, K). Call on validated metadata.
    #[must_use]
    pub fn source_blocks(&self) -> Vec<WalFecSourceBlock> {
        (0..self.oti.z.max(1))
            .filter_map(|sbn| self.source_block(sbn))
            .collect()
    }

    /// Partition[K, Z]: (blocks of ceil(K/Z) frames, ceil(K/Z), floor(K/Z)).
    const fn source_partition(&self) -> (u32, u32, u32) {
        let z = if self.oti.z == 0 { 1 } else { self.oti.z };
        let long = self.k_source.div_ceil(z);
        let short = self.k_source / z;
        (self.k_source - short * z, long, short)
    }

    /// Source block `sbn`, if the group has it.
    #[must_use]
    pub const fn source_block(&self, sbn: u32) -> Option<WalFecSourceBlock> {
        let (long_blocks, long, short) = self.source_partition();
        let z = if self.oti.z == 0 { 1 } else { self.oti.z };
        if sbn >= z {
            return None;
        }
        let (first, k) = if sbn < long_blocks {
            (sbn * long, long)
        } else {
            (long_blocks * long + (sbn - long_blocks) * short, short)
        };
        Some(WalFecSourceBlock { sbn, first, k })
    }

    /// The source block holding group source index `index`, with the
    /// index's block-local ESI.
    #[must_use]
    pub const fn source_block_of(&self, index: u32) -> Option<(WalFecSourceBlock, u32)> {
        if index >= self.k_source {
            return None;
        }
        let (long_blocks, long, short) = self.source_partition();
        let long_span = long_blocks * long;
        let sbn = if index < long_span {
            index / long
        } else if short == 0 {
            return None;
        } else {
            long_blocks + (index - long_span) / short
        };
        match self.source_block(sbn) {
            Some(block) => Some((block, index - block.first)),
            None => None,
        }
    }

    /// Repair symbols the group carries: `r_repair` per source block. Call on
    /// validated metadata (the product is checked there).
    #[must_use]
    pub const fn repair_symbol_count(&self) -> u32 {
        let z = if self.oti.z == 0 { 1 } else { self.oti.z };
        self.r_repair.saturating_mul(z)
    }

    /// Return `(wal_salt1, wal_salt2, end_frame_no)`.
    #[must_use]
    pub const fn group_id(&self) -> WalFecGroupId {
        WalFecGroupId {
            wal_salt1: self.wal_salt1,
            wal_salt2: self.wal_salt2,
            end_frame_no: self.end_frame_no,
        }
    }

    /// Verify metadata is bound to the WAL salts.
    pub fn verify_salt_binding(&self, salts: WalSalts) -> Result<()> {
        if self.wal_salt1 != salts.salt1 || self.wal_salt2 != salts.salt2 {
            return Err(FrankenError::WalCorrupt {
                detail: format!(
                    "wal-fec salt mismatch for group {}: sidecar=({}, {}), wal=({}, {})",
                    self.group_id(),
                    self.wal_salt1,
                    self.wal_salt2,
                    salts.salt1,
                    salts.salt2
                ),
            });
        }
        Ok(())
    }

    /// Serialize as on-disk record payload (without outer length prefix).
    #[must_use]
    pub fn to_record_bytes(&self) -> Vec<u8> {
        let mut bytes = Vec::with_capacity(self.serialized_len_without_prefix());
        bytes.extend_from_slice(&self.magic);
        append_u32_le(&mut bytes, self.version);
        append_u32_le(&mut bytes, self.wal_salt1);
        append_u32_le(&mut bytes, self.wal_salt2);
        append_u32_le(&mut bytes, self.start_frame_no);
        append_u32_le(&mut bytes, self.end_frame_no);
        append_u32_le(&mut bytes, self.db_size_pages);
        append_u32_le(&mut bytes, self.page_size);
        append_u32_le(&mut bytes, self.k_source);
        append_u32_le(&mut bytes, self.r_repair);
        bytes.extend_from_slice(&self.oti.to_bytes());
        bytes.extend_from_slice(self.object_id.as_bytes());
        for &page_number in &self.page_numbers {
            append_u32_le(&mut bytes, page_number);
        }
        for &hash in &self.source_page_xxh3_128 {
            bytes.extend_from_slice(&hash.to_le_bytes());
        }
        append_u64_le(&mut bytes, self.checksum);
        bytes
    }

    /// Deserialize and validate metadata from an on-disk payload.
    pub fn from_record_bytes(bytes: &[u8]) -> Result<Self> {
        if bytes.len() < META_FIXED_PREFIX_BYTES + META_CHECKSUM_BYTES {
            return Err(FrankenError::WalCorrupt {
                detail: format!(
                    "wal-fec group meta too short: expected at least {}, got {}",
                    META_FIXED_PREFIX_BYTES + META_CHECKSUM_BYTES,
                    bytes.len()
                ),
            });
        }

        let mut cursor = 0usize;
        let magic = read_array::<8>(bytes, &mut cursor, "magic")?;
        if magic != WAL_FEC_GROUP_META_MAGIC {
            return Err(FrankenError::WalCorrupt {
                detail: format!("invalid wal-fec magic: {magic:02x?}"),
            });
        }

        let version = read_u32_le(bytes, &mut cursor, "version")?;
        if version != WAL_FEC_GROUP_META_VERSION {
            return Err(FrankenError::WalCorrupt {
                detail: format!(
                    "unsupported wal-fec version {version}, expected {WAL_FEC_GROUP_META_VERSION}"
                ),
            });
        }

        let wal_salt1 = read_u32_le(bytes, &mut cursor, "wal_salt1")?;
        let wal_salt2 = read_u32_le(bytes, &mut cursor, "wal_salt2")?;
        let start_frame_no = read_u32_le(bytes, &mut cursor, "start_frame_no")?;
        let end_frame_no = read_u32_le(bytes, &mut cursor, "end_frame_no")?;
        let db_size_pages = read_u32_le(bytes, &mut cursor, "db_size_pages")?;
        let page_size = read_u32_le(bytes, &mut cursor, "page_size")?;
        let k_source = read_u32_le(bytes, &mut cursor, "k_source")?;
        let r_repair = read_u32_le(bytes, &mut cursor, "r_repair")?;
        let oti_bytes = read_array::<22>(bytes, &mut cursor, "oti")?;
        let oti = Oti::from_bytes(&oti_bytes).ok_or_else(|| FrankenError::WalCorrupt {
            detail: "invalid wal-fec OTI encoding".to_owned(),
        })?;
        let object_id = ObjectId::from_bytes(read_array::<16>(bytes, &mut cursor, "object_id")?);

        let k_source_usize = usize::try_from(k_source).map_err(|_| FrankenError::WalCorrupt {
            detail: format!("k_source {k_source} does not fit in usize"),
        })?;

        // Prevent OOM panics from maliciously large k_source values by ensuring
        // the buffer actually contains enough bytes for the arrays (4 bytes for pgno, 16 for hash).
        let required_array_bytes = k_source_usize.saturating_mul(20);
        if bytes.len().saturating_sub(cursor) < required_array_bytes {
            return Err(FrankenError::WalCorrupt {
                detail: format!("k_source {} exceeds remaining buffer", k_source),
            });
        }

        let mut page_numbers = Vec::with_capacity(k_source_usize);
        for _ in 0..k_source_usize {
            page_numbers.push(read_u32_le(bytes, &mut cursor, "page_number")?);
        }
        let mut source_page_xxh3_128 = Vec::with_capacity(k_source_usize);
        for _ in 0..k_source_usize {
            let digest = read_array::<16>(bytes, &mut cursor, "source_page_hash")?;
            source_page_xxh3_128.push(Xxh3Checksum128 {
                low: u64::from_le_bytes(digest[..8].try_into().expect("8-byte low hash slice")),
                high: u64::from_le_bytes(digest[8..].try_into().expect("8-byte high hash slice")),
            });
        }
        let checksum = read_u64_le(bytes, &mut cursor, "checksum")?;
        if cursor != bytes.len() {
            return Err(FrankenError::WalCorrupt {
                detail: format!(
                    "wal-fec group meta trailing bytes: consumed {cursor}, total {}",
                    bytes.len()
                ),
            });
        }

        let meta = Self {
            magic,
            version,
            wal_salt1,
            wal_salt2,
            start_frame_no,
            end_frame_no,
            db_size_pages,
            page_size,
            k_source,
            r_repair,
            oti,
            object_id,
            page_numbers,
            source_page_xxh3_128,
            checksum,
        };
        meta.validate_invariants()?;
        let computed = meta.compute_checksum();
        if computed != meta.checksum {
            return Err(FrankenError::WalCorrupt {
                detail: format!(
                    "wal-fec group checksum mismatch: stored {:#018x}, computed {computed:#018x}",
                    meta.checksum
                ),
            });
        }
        Ok(meta)
    }

    fn serialized_len_without_prefix(&self) -> usize {
        META_FIXED_PREFIX_BYTES
            + self.page_numbers.len() * size_of::<u32>()
            + self.source_page_xxh3_128.len() * size_of::<[u8; 16]>()
            + META_CHECKSUM_BYTES
    }

    fn compute_checksum(&self) -> u64 {
        xxh3_64(&self.to_record_bytes_without_checksum())
    }

    fn to_record_bytes_without_checksum(&self) -> Vec<u8> {
        let mut bytes =
            Vec::with_capacity(self.serialized_len_without_prefix() - META_CHECKSUM_BYTES);
        bytes.extend_from_slice(&self.magic);
        append_u32_le(&mut bytes, self.version);
        append_u32_le(&mut bytes, self.wal_salt1);
        append_u32_le(&mut bytes, self.wal_salt2);
        append_u32_le(&mut bytes, self.start_frame_no);
        append_u32_le(&mut bytes, self.end_frame_no);
        append_u32_le(&mut bytes, self.db_size_pages);
        append_u32_le(&mut bytes, self.page_size);
        append_u32_le(&mut bytes, self.k_source);
        append_u32_le(&mut bytes, self.r_repair);
        bytes.extend_from_slice(&self.oti.to_bytes());
        bytes.extend_from_slice(self.object_id.as_bytes());
        for &page_number in &self.page_numbers {
            append_u32_le(&mut bytes, page_number);
        }
        for &hash in &self.source_page_xxh3_128 {
            bytes.extend_from_slice(&hash.to_le_bytes());
        }
        bytes
    }

    fn validate_invariants(&self) -> Result<()> {
        self.validate_meta_header()?;
        self.validate_frame_span()?;
        if self.r_repair == 0 {
            return Err(FrankenError::WalCorrupt {
                detail: "r_repair must be >= 1 for wal-fec groups".to_owned(),
            });
        }
        let k_source_usize =
            usize::try_from(self.k_source).map_err(|_| FrankenError::WalCorrupt {
                detail: format!("k_source {} does not fit in usize", self.k_source),
            })?;
        self.validate_array_lengths(k_source_usize)?;
        self.validate_page_size_and_oti()?;
        if self.db_size_pages == 0 {
            return Err(FrankenError::WalCorrupt {
                detail: "db_size_pages must be non-zero commit frame size".to_owned(),
            });
        }
        Ok(())
    }

    fn validate_meta_header(&self) -> Result<()> {
        if self.magic != WAL_FEC_GROUP_META_MAGIC {
            return Err(FrankenError::WalCorrupt {
                detail: "invalid wal-fec magic".to_owned(),
            });
        }
        if self.version != WAL_FEC_GROUP_META_VERSION {
            return Err(FrankenError::WalCorrupt {
                detail: format!(
                    "unsupported wal-fec meta version {} (expected {WAL_FEC_GROUP_META_VERSION})",
                    self.version
                ),
            });
        }
        Ok(())
    }

    fn validate_frame_span(&self) -> Result<()> {
        if self.start_frame_no == 0 {
            return Err(FrankenError::WalCorrupt {
                detail: "start_frame_no must be 1-based and nonzero".to_owned(),
            });
        }
        if self.end_frame_no < self.start_frame_no {
            return Err(FrankenError::WalCorrupt {
                detail: format!(
                    "end_frame_no {} must be >= start_frame_no {}",
                    self.end_frame_no, self.start_frame_no
                ),
            });
        }
        let expected_k = self
            .end_frame_no
            .checked_sub(self.start_frame_no)
            .and_then(|delta| delta.checked_add(1))
            .ok_or_else(|| FrankenError::WalCorrupt {
                detail: "frame-range overflow while validating k_source".to_owned(),
            })?;
        if self.k_source != expected_k {
            return Err(FrankenError::WalCorrupt {
                detail: format!(
                    "k_source {} must equal frame span {} ({}..={})",
                    self.k_source, expected_k, self.start_frame_no, self.end_frame_no
                ),
            });
        }
        if self.k_source > WAL_FEC_MAX_SOURCE_SYMBOLS {
            return Err(FrankenError::WalCorrupt {
                detail: format!(
                    "k_source {} exceeds the RaptorQ source block limit {WAL_FEC_MAX_SOURCE_SYMBOLS}",
                    self.k_source
                ),
            });
        }
        Ok(())
    }

    fn validate_array_lengths(&self, k_source_usize: usize) -> Result<()> {
        if self.page_numbers.len() != k_source_usize {
            return Err(FrankenError::WalCorrupt {
                detail: format!(
                    "page_numbers length {} must equal k_source {}",
                    self.page_numbers.len(),
                    self.k_source
                ),
            });
        }
        if self.source_page_xxh3_128.len() != k_source_usize {
            return Err(FrankenError::WalCorrupt {
                detail: format!(
                    "source_page_xxh3_128 length {} must equal k_source {}",
                    self.source_page_xxh3_128.len(),
                    self.k_source
                ),
            });
        }
        Ok(())
    }

    fn validate_page_size_and_oti(&self) -> Result<()> {
        if PageSize::new(self.page_size).is_none() {
            return Err(FrankenError::WalCorrupt {
                detail: format!("invalid SQLite page_size {}", self.page_size),
            });
        }
        if self.oti.t != self.page_size {
            return Err(FrankenError::WalCorrupt {
                detail: format!(
                    "OTI.t {} must equal page_size {} for WAL source pages",
                    self.oti.t, self.page_size
                ),
            });
        }
        let expected_f = u64::from(self.k_source)
            .checked_mul(u64::from(self.page_size))
            .ok_or_else(|| FrankenError::WalCorrupt {
                detail: "overflow computing expected OTI.f".to_owned(),
            })?;
        if self.oti.f != expected_f {
            return Err(FrankenError::WalCorrupt {
                detail: format!(
                    "OTI.f {} must equal k_source*page_size ({expected_f})",
                    self.oti.f
                ),
            });
        }
        // bd-mcpbv item 2: Z source blocks, each with at least one frame.
        if self.oti.z == 0 || self.oti.z > WAL_FEC_MAX_SOURCE_BLOCKS || self.oti.z > self.k_source {
            return Err(FrankenError::WalCorrupt {
                detail: format!(
                    "OTI.z {} must be 1..={} and at most k_source {}",
                    self.oti.z, WAL_FEC_MAX_SOURCE_BLOCKS, self.k_source
                ),
            });
        }
        if self.r_repair.checked_mul(self.oti.z).is_none() {
            return Err(FrankenError::WalCorrupt {
                detail: format!(
                    "r_repair {} times OTI.z {} overflows",
                    self.r_repair, self.oti.z
                ),
            });
        }
        // Every block-local ESI (largest block's k plus r_repair) fits the
        // 24 bits below the source block number.
        let largest_block = self.k_source.div_ceil(self.oti.z);
        if largest_block
            .checked_add(self.r_repair)
            .is_none_or(|end| end > 1 << WAL_FEC_BLOCK_ESI_BITS)
        {
            return Err(FrankenError::WalCorrupt {
                detail: format!(
                    "source block of {largest_block} frames with {} repair symbols exceeds the 24-bit ESI space",
                    self.r_repair
                ),
            });
        }
        Ok(())
    }
}

/// One complete append-only sidecar group.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WalFecGroupRecord {
    pub meta: WalFecGroupMeta,
    pub repair_symbols: Vec<SymbolRecord>,
}

impl WalFecGroupRecord {
    pub fn new(meta: WalFecGroupMeta, repair_symbols: Vec<SymbolRecord>) -> Result<Self> {
        let group = Self {
            meta,
            repair_symbols,
        };
        group.validate_layout()?;
        Ok(group)
    }

    fn validate_layout(&self) -> Result<()> {
        let expected_repair = usize::try_from(self.meta.repair_symbol_count()).map_err(|_| {
            FrankenError::WalCorrupt {
                detail: format!(
                    "repair symbol count {} does not fit in usize",
                    self.meta.repair_symbol_count()
                ),
            }
        })?;
        if self.repair_symbols.len() != expected_repair {
            return Err(FrankenError::WalCorrupt {
                detail: format!(
                    "repair symbol count {} must equal r_repair {} per source block, {} blocks",
                    self.repair_symbols.len(),
                    self.meta.r_repair,
                    self.meta.oti.z
                ),
            });
        }
        // Block by block, r_repair symbols each, in local-ESI order (one block:
        // ESIs k_source.. as before bd-mcpbv item 2).
        let expected_esis = self
            .meta
            .source_blocks()
            .into_iter()
            .flat_map(|block| (0..self.meta.r_repair).map(move |j| block.repair_esi(j)));
        for ((index, symbol), expected_esi) in
            self.repair_symbols.iter().enumerate().zip(expected_esis)
        {
            if symbol.object_id != self.meta.object_id {
                return Err(FrankenError::WalCorrupt {
                    detail: format!(
                        "repair symbol {index} object_id mismatch: {} != {}",
                        symbol.object_id, self.meta.object_id
                    ),
                });
            }
            if symbol.oti != self.meta.oti {
                return Err(FrankenError::WalCorrupt {
                    detail: format!("repair symbol {index} OTI mismatch"),
                });
            }
            if symbol.esi != expected_esi {
                return Err(FrankenError::WalCorrupt {
                    detail: format!(
                        "repair symbol {index} has ESI {}, expected {expected_esi}",
                        symbol.esi
                    ),
                });
            }
        }
        Ok(())
    }
}

/// Scan result for `.wal-fec` sidecar files.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct WalFecScanResult {
    pub groups: Vec<WalFecGroupRecord>,
    pub truncated_tail: bool,
}

/// Why WAL-FEC recovery fell back to SQLite-compatible truncation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WalFecRecoveryFallbackReason {
    MissingSidecarGroup,
    SidecarUnreadable,
    SaltMismatch,
    InsufficientSymbols,
    DecodeFailed,
    DecodedPayloadMismatch,
    /// Recovery was explicitly disabled via [`WalFecRecoveryConfig`].
    RecoveryDisabled,
}

impl WalFecRecoveryFallbackReason {
    #[must_use]
    pub const fn reason_code(self) -> &'static str {
        match self {
            Self::MissingSidecarGroup => "missing_sidecar_group",
            Self::SidecarUnreadable => "sidecar_unreadable",
            Self::SaltMismatch => "salt_mismatch",
            Self::InsufficientSymbols => "insufficient_symbols",
            Self::DecodeFailed => "decode_failed",
            Self::DecodedPayloadMismatch => "decoded_payload_mismatch",
            Self::RecoveryDisabled => "recovery_disabled",
        }
    }
}

/// Configuration for WAL-FEC recovery behaviour.
///
/// When `recovery_enabled` is `false`, the recovery path immediately returns
/// a [`WalFecRecoveryOutcome::TruncateBeforeGroup`] with
/// [`WalFecRecoveryFallbackReason::RecoveryDisabled`], emulating what C SQLite
/// does on WAL corruption (discard from the first checksum mismatch onward).
///
/// This allows the corruption demo harness to contrast:
/// - Recovery OFF → expect data loss / truncation (C SQLite behaviour).
/// - Recovery ON  → expect self-healing when repair symbols are sufficient.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WalFecRecoveryConfig {
    /// Whether WAL-FEC recovery is attempted.  Default: `true`.
    pub recovery_enabled: bool,
}

impl Default for WalFecRecoveryConfig {
    fn default() -> Self {
        Self {
            recovery_enabled: true,
        }
    }
}

/// Structured log entry for a single WAL-FEC recovery attempt (bd-1w6k.2.5).
///
/// Captures machine-readable statistics for the corruption demo harness.
/// The harness can validate expected outcomes and render human-readable
/// recovery reports from these entries.
#[derive(Debug, Clone, PartialEq, Eq)]
#[allow(clippy::struct_excessive_bools)]
pub struct WalFecRecoveryLog {
    /// Identity of the commit group targeted for recovery.
    pub group_id: WalFecGroupId,
    /// Whether recovery was enabled for this attempt.
    pub recovery_enabled: bool,
    /// The final outcome: `Recovered` or `TruncateBeforeGroup`.
    pub outcome_is_recovered: bool,
    /// Why recovery fell back, if it did.
    pub fallback_reason: Option<WalFecRecoveryFallbackReason>,
    /// Source symbols that passed xxh3 verification.
    pub validated_source_symbols: u32,
    /// Repair symbols that passed metadata binding.
    pub validated_repair_symbols: u32,
    /// Symbols required for decode (= K).
    pub required_symbols: u32,
    /// Total usable symbols (source + repair).
    pub available_symbols: u32,
    /// Frame numbers that were recovered from repair symbols.
    pub recovered_frame_nos: Vec<u32>,
    /// Count of corrupt observations during validation.
    pub corruption_observations: u32,
    /// Whether the RaptorQ decoder was invoked.
    pub decode_attempted: bool,
    /// Whether decode succeeded.
    pub decode_succeeded: bool,
}

/// Severity bucket for symbol-loss events in WAL-FEC recovery telemetry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WalFecRepairSeverityBucket {
    One,
    TwoToFive,
    SixToTen,
    ElevenPlus,
}

impl WalFecRepairSeverityBucket {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::One => "1",
            Self::TwoToFive => "2-5",
            Self::SixToTen => "6-10",
            Self::ElevenPlus => "11+",
        }
    }
}

impl FromStr for WalFecRepairSeverityBucket {
    type Err = &'static str;

    fn from_str(value: &str) -> std::result::Result<Self, Self::Err> {
        match value.trim().to_ascii_lowercase().as_str() {
            "1" | "one" => Ok(Self::One),
            "2-5" | "two-to-five" | "two_to_five" => Ok(Self::TwoToFive),
            "6-10" | "six-to-ten" | "six_to_ten" => Ok(Self::SixToTen),
            "11+" | "eleven-plus" | "eleven_plus" => Ok(Self::ElevenPlus),
            _ => Err("unrecognized RaptorQ repair severity bucket"),
        }
    }
}

/// Source class used to repair a WAL commit group.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WalFecRepairSource {
    WalRepairSymbols,
    SnapshotRepairSymbols,
    WalAndSnapshotRepairSymbols,
}

impl WalFecRepairSource {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::WalRepairSymbols => "wal_repair_symbols",
            Self::SnapshotRepairSymbols => "snapshot_repair_symbols",
            Self::WalAndSnapshotRepairSymbols => "wal_and_snapshot_repair_symbols",
        }
    }
}

/// Content witness triple for a WAL-FEC repair action.
///
/// Each hash is a BLAKE3 fingerprint over the **actual per-page xxh3-128 content
/// hashes** (see [`content_fingerprint`]), computed with an identical domain
/// prefix for all three roles. Because the domain is shared, equality is
/// meaningful data evidence, not a label artifact:
///
/// - `repaired_hash_blake3 == expected_hash_blake3` iff every recovered page's
///   content hash matches the encoder-time fingerprint stored in the sidecar
///   meta — i.e. the repair genuinely restored the expected bytes.
/// - `corrupted_hash_blake3 != expected_hash_blake3` iff the pre-repair WAL
///   frames observed on disk deviated from those fingerprints — i.e. corruption
///   or loss was actually witnessed.
///
/// A repaired hash of all-zero bytes marks "no recovered payload" (a fallback /
/// truncation outcome), distinct from any real content fingerprint.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct WalFecRepairWitnessTriple {
    pub corrupted_hash_blake3: [u8; 32],
    pub repaired_hash_blake3: [u8; 32],
    pub expected_hash_blake3: [u8; 32],
}

impl WalFecRepairWitnessTriple {
    /// All-zero witness: no content was observed or recovered (e.g. a bailout
    /// before any page bytes were available).
    #[must_use]
    pub const fn zeroed() -> Self {
        Self {
            corrupted_hash_blake3: [0_u8; 32],
            repaired_hash_blake3: [0_u8; 32],
            expected_hash_blake3: [0_u8; 32],
        }
    }
}

/// One append-only evidence card for a RaptorQ repair action.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WalFecRepairEvidenceCard {
    pub group_id: WalFecGroupId,
    pub frame_id: u32,
    pub wal_file_offset_bytes: Option<u64>,
    pub monotonic_timestamp_ns: u64,
    pub wall_clock_unix_ns: u64,
    pub corruption_signature_blake3: [u8; 32],
    pub bit_error_pattern: Option<String>,
    pub repair_source: WalFecRepairSource,
    pub symbols_used: u32,
    pub validated_source_symbols: u32,
    pub validated_repair_symbols: u32,
    pub required_symbols: u32,
    pub available_symbols: u32,
    pub witness: WalFecRepairWitnessTriple,
    pub repair_latency_ns: u64,
    pub confidence_per_mille: u32,
    pub severity_bucket: WalFecRepairSeverityBucket,
    pub ledger_epoch: u64,
    pub chain_hash: [u8; 32],
}

fn hex_encode_32(bytes: [u8; 32]) -> String {
    use std::fmt::Write as _;

    let mut encoded = String::with_capacity(64);
    for byte in bytes {
        let _ = write!(&mut encoded, "{byte:02x}");
    }
    encoded
}

impl WalFecRepairEvidenceCard {
    #[must_use]
    pub fn chain_hash_hex(&self) -> String {
        hex_encode_32(self.chain_hash)
    }

    #[must_use]
    pub fn corruption_signature_hex(&self) -> String {
        hex_encode_32(self.corruption_signature_blake3)
    }
}

/// Query filters for repair evidence cards.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct WalFecRepairEvidenceQuery {
    pub frame_id: Option<u32>,
    pub severity_bucket: Option<WalFecRepairSeverityBucket>,
    pub wall_clock_start_ns: Option<u64>,
    pub wall_clock_end_ns: Option<u64>,
    pub limit: Option<usize>,
}

/// Severity histogram used by [`WalFecRepairMetricsSnapshot`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct WalFecRepairSeverityHistogram {
    pub one: u64,
    pub two_to_five: u64,
    pub six_to_ten: u64,
    pub eleven_plus: u64,
}

impl WalFecRepairSeverityHistogram {
    fn bump(&mut self, bucket: WalFecRepairSeverityBucket) {
        match bucket {
            WalFecRepairSeverityBucket::One => {
                self.one = self.one.saturating_add(1);
            }
            WalFecRepairSeverityBucket::TwoToFive => {
                self.two_to_five = self.two_to_five.saturating_add(1);
            }
            WalFecRepairSeverityBucket::SixToTen => {
                self.six_to_ten = self.six_to_ten.saturating_add(1);
            }
            WalFecRepairSeverityBucket::ElevenPlus => {
                self.eleven_plus = self.eleven_plus.saturating_add(1);
            }
        }
    }
}

/// One structured RaptorQ repair event.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WalFecRepairEvent {
    /// Full WAL-FEC group identity.
    pub group_id: WalFecGroupId,
    /// Convenience key for dashboards (same as `group_id.end_frame_no`).
    pub frame_id: u32,
    /// Number of source symbols lost.
    pub symbols_lost: u32,
    /// Number of symbols considered during decode (bounded by `K`).
    pub symbols_used: u32,
    /// Whether the recovery attempt produced a repaired group.
    pub repair_success: bool,
    /// Recovery latency in nanoseconds.
    pub latency_ns: u64,
    /// Estimated budget utilization percentage (0-100).
    pub budget_utilization_pct: u32,
    /// Severity bucket derived from `symbols_lost`.
    pub severity_bucket: WalFecRepairSeverityBucket,
}

/// Snapshot of RaptorQ repair telemetry.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct WalFecRepairMetricsSnapshot {
    pub repairs_total: u64,
    pub repairs_failed: u64,
    pub symbols_reclaimed: u64,
    pub budget_utilization_pct: u32,
    pub wal_health_score: u32,
    pub severity_histogram: WalFecRepairSeverityHistogram,
}

#[derive(Debug, Default)]
struct WalFecRepairTelemetryState {
    repairs_total: u64,
    repairs_failed: u64,
    symbols_reclaimed: u64,
    budget_utilization_sum: u64,
    budget_utilization_count: u64,
    severity_histogram: WalFecRepairSeverityHistogram,
    events: VecDeque<WalFecRepairEvent>,
    evidence_cards: VecDeque<WalFecRepairEvidenceCard>,
    evidence_chain_tip: [u8; 32],
    next_evidence_epoch: u64,
}

static RAPTORQ_REPAIR_TELEMETRY: OnceLock<Mutex<WalFecRepairTelemetryState>> = OnceLock::new();

/// bd-9gg4f: the unit tests that reset and count the global repair telemetry
/// hold this lock for their whole body, and in this crate's unit-test build
/// every recording takes it too (unless its own thread holds it). A recovery
/// another test runs at the same moment then records before or after a
/// telemetry test, never inside the counts it asserts. Not compiled into any
/// other build.
#[cfg(test)]
mod telemetry_test_serial {
    use std::cell::Cell;
    use std::sync::{Mutex, MutexGuard, OnceLock};

    static LOCK: OnceLock<Mutex<()>> = OnceLock::new();

    thread_local! {
        static HELD_HERE: Cell<bool> = const { Cell::new(false) };
    }

    fn lock() -> MutexGuard<'static, ()> {
        match LOCK.get_or_init(|| Mutex::new(())).lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        }
    }

    /// Held by a telemetry test: recordings on other threads wait for it.
    pub(super) struct TestGuard {
        _guard: MutexGuard<'static, ()>,
    }

    impl Drop for TestGuard {
        fn drop(&mut self) {
            HELD_HERE.with(|held| held.set(false));
        }
    }

    pub(super) fn acquire_for_test() -> TestGuard {
        let guard = lock();
        HELD_HERE.with(|held| held.set(true));
        TestGuard { _guard: guard }
    }

    /// Held around one recording; `None` on the thread of the test that
    /// holds the lock, which records its own events.
    pub(super) fn for_recording() -> Option<MutexGuard<'static, ()>> {
        if HELD_HERE.with(Cell::get) {
            None
        } else {
            Some(lock())
        }
    }
}

fn raptorq_repair_telemetry() -> &'static Mutex<WalFecRepairTelemetryState> {
    RAPTORQ_REPAIR_TELEMETRY.get_or_init(|| Mutex::new(WalFecRepairTelemetryState::default()))
}

fn lock_raptorq_repair_telemetry() -> MutexGuard<'static, WalFecRepairTelemetryState> {
    match raptorq_repair_telemetry().lock() {
        Ok(guard) => guard,
        Err(poisoned) => {
            warn!("raptorq repair telemetry lock poisoned; recovering poisoned state");
            poisoned.into_inner()
        }
    }
}

fn severity_bucket_for_loss(symbols_lost: u32) -> WalFecRepairSeverityBucket {
    match symbols_lost {
        0 | 1 => WalFecRepairSeverityBucket::One,
        2..=5 => WalFecRepairSeverityBucket::TwoToFive,
        6..=10 => WalFecRepairSeverityBucket::SixToTen,
        _ => WalFecRepairSeverityBucket::ElevenPlus,
    }
}

fn compute_health_score(state: &WalFecRepairTelemetryState) -> u32 {
    if state.repairs_total == 0 {
        return 100;
    }

    let failure_penalty = state.repairs_failed.saturating_mul(20).min(70);
    let severity_penalty = state
        .severity_histogram
        .one
        .saturating_mul(1)
        .saturating_add(state.severity_histogram.two_to_five.saturating_mul(4))
        .saturating_add(state.severity_histogram.six_to_ten.saturating_mul(8))
        .saturating_add(state.severity_histogram.eleven_plus.saturating_mul(12))
        .min(30);
    let avg_budget_utilization = state
        .budget_utilization_sum
        .checked_div(state.budget_utilization_count)
        .unwrap_or(0);
    let utilization_penalty = if avg_budget_utilization >= 80 {
        15
    } else if avg_budget_utilization >= 60 {
        10
    } else if avg_budget_utilization >= 40 {
        5
    } else {
        0
    };

    let total_penalty = failure_penalty
        .saturating_add(severity_penalty)
        .saturating_add(utilization_penalty)
        .min(100);
    let score = 100_u64.saturating_sub(total_penalty);
    u32::try_from(score).unwrap_or(0)
}

fn build_repair_event(log: &WalFecRecoveryLog, latency: Duration) -> Option<WalFecRepairEvent> {
    if !repair_attempt_for_log(log) {
        return None;
    }
    let symbols_lost = log
        .required_symbols
        .saturating_sub(log.validated_source_symbols);

    let symbols_used = log.available_symbols.min(log.required_symbols);
    let repair_budget = log.validated_repair_symbols.max(1);
    let utilization_num = u64::from(symbols_lost)
        .saturating_mul(100)
        .saturating_add(u64::from(repair_budget).saturating_sub(1));
    let utilization = utilization_num / u64::from(repair_budget);
    let budget_utilization_pct = u32::try_from(utilization.min(100)).unwrap_or(100);
    let latency_ns = u64::try_from(latency.as_nanos()).unwrap_or(u64::MAX);
    let severity_bucket = severity_bucket_for_loss(symbols_lost);
    let repair_success =
        log.outcome_is_recovered && (log.decode_succeeded || !log.decode_attempted);

    Some(WalFecRepairEvent {
        group_id: log.group_id,
        frame_id: log.group_id.end_frame_no,
        symbols_lost,
        symbols_used,
        repair_success,
        latency_ns,
        budget_utilization_pct,
        severity_bucket,
    })
}

const fn recovery_outcome_code(log: &WalFecRecoveryLog) -> &'static str {
    if log.outcome_is_recovered {
        "recovered"
    } else {
        "truncate_before_group"
    }
}

const fn recovery_reason_code_for_log(log: &WalFecRecoveryLog) -> &'static str {
    if let Some(reason) = log.fallback_reason {
        return reason.reason_code();
    }
    if log.decode_attempted {
        return "decode_recovered";
    }
    "intact_fast_path"
}

const fn repair_attempt_for_log(log: &WalFecRecoveryLog) -> bool {
    log.recovery_enabled
        && (log.decode_attempted
            || log.fallback_reason.is_some()
            || log.corruption_observations > 0
            || log.validated_source_symbols < log.required_symbols)
}

fn symbol_state_for_log(log: &WalFecRecoveryLog) -> String {
    format!(
        "source_validated={}/{};repair_validated={};available={};required={};decode_attempted={};decode_succeeded={}",
        log.validated_source_symbols,
        log.required_symbols,
        log.validated_repair_symbols,
        log.available_symbols,
        log.required_symbols,
        log.decode_attempted,
        log.decode_succeeded
    )
}

fn monotonic_now_ns() -> u64 {
    static START: OnceLock<Instant> = OnceLock::new();
    let elapsed = START.get_or_init(Instant::now).elapsed().as_nanos();
    u64::try_from(elapsed).unwrap_or(u64::MAX)
}

fn wall_clock_unix_ns() -> u64 {
    let Ok(delta) = SystemTime::now().duration_since(UNIX_EPOCH) else {
        return 0;
    };
    u64::try_from(delta.as_nanos()).unwrap_or(u64::MAX)
}

const fn fallback_reason_tag(reason: Option<WalFecRecoveryFallbackReason>) -> u8 {
    match reason {
        None => 0,
        Some(WalFecRecoveryFallbackReason::MissingSidecarGroup) => 1,
        Some(WalFecRecoveryFallbackReason::SidecarUnreadable) => 2,
        Some(WalFecRecoveryFallbackReason::SaltMismatch) => 3,
        Some(WalFecRecoveryFallbackReason::InsufficientSymbols) => 4,
        Some(WalFecRecoveryFallbackReason::DecodeFailed) => 5,
        Some(WalFecRecoveryFallbackReason::DecodedPayloadMismatch) => 6,
        Some(WalFecRecoveryFallbackReason::RecoveryDisabled) => 7,
    }
}

fn repair_source_for_log(log: &WalFecRecoveryLog) -> WalFecRepairSource {
    if log.validated_repair_symbols > 0 && log.validated_source_symbols > 0 {
        return WalFecRepairSource::WalAndSnapshotRepairSymbols;
    }
    if log.validated_repair_symbols > 0 {
        return WalFecRepairSource::WalRepairSymbols;
    }
    WalFecRepairSource::SnapshotRepairSymbols
}

fn confidence_per_mille(required_symbols: u32, available_symbols: u32) -> u32 {
    if required_symbols == 0 {
        return 0;
    }
    let scaled = u64::from(available_symbols)
        .saturating_mul(1_000)
        .checked_div(u64::from(required_symbols))
        .unwrap_or(0);
    u32::try_from(scaled).unwrap_or(u32::MAX)
}

fn blake3_hash_to_array(hasher: &blake3::Hasher) -> [u8; 32] {
    let mut output = [0_u8; 32];
    output.copy_from_slice(hasher.finalize().as_bytes());
    output
}

fn compute_corruption_signature(log: &WalFecRecoveryLog, event: &WalFecRepairEvent) -> [u8; 32] {
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"fsqlite:wal_fec:repair_corruption_signature:v1");
    hasher.update(&log.group_id.wal_salt1.to_le_bytes());
    hasher.update(&log.group_id.wal_salt2.to_le_bytes());
    hasher.update(&log.group_id.end_frame_no.to_le_bytes());
    hasher.update(&event.frame_id.to_le_bytes());
    hasher.update(&event.symbols_lost.to_le_bytes());
    hasher.update(&log.validated_source_symbols.to_le_bytes());
    hasher.update(&log.validated_repair_symbols.to_le_bytes());
    hasher.update(&log.required_symbols.to_le_bytes());
    hasher.update(&log.available_symbols.to_le_bytes());
    hasher.update(&log.corruption_observations.to_le_bytes());
    hasher.update(&[fallback_reason_tag(log.fallback_reason)]);
    blake3_hash_to_array(&hasher)
}

fn compute_evidence_chain_hash(
    previous_tip: [u8; 32],
    card: &WalFecRepairEvidenceCard,
) -> [u8; 32] {
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"fsqlite:wal_fec:repair_evidence_chain:v1");
    hasher.update(&previous_tip);
    hasher.update(&card.group_id.wal_salt1.to_le_bytes());
    hasher.update(&card.group_id.wal_salt2.to_le_bytes());
    hasher.update(&card.group_id.end_frame_no.to_le_bytes());
    hasher.update(&card.frame_id.to_le_bytes());
    hasher.update(&card.wal_file_offset_bytes.unwrap_or(u64::MAX).to_le_bytes());
    hasher.update(&card.monotonic_timestamp_ns.to_le_bytes());
    hasher.update(&card.wall_clock_unix_ns.to_le_bytes());
    hasher.update(&card.corruption_signature_blake3);
    hasher.update(
        card.bit_error_pattern
            .as_deref()
            .unwrap_or_default()
            .as_bytes(),
    );
    hasher.update(card.repair_source.as_str().as_bytes());
    hasher.update(&card.symbols_used.to_le_bytes());
    hasher.update(&card.validated_source_symbols.to_le_bytes());
    hasher.update(&card.validated_repair_symbols.to_le_bytes());
    hasher.update(&card.required_symbols.to_le_bytes());
    hasher.update(&card.available_symbols.to_le_bytes());
    hasher.update(&card.witness.corrupted_hash_blake3);
    hasher.update(&card.witness.repaired_hash_blake3);
    hasher.update(&card.witness.expected_hash_blake3);
    hasher.update(&card.repair_latency_ns.to_le_bytes());
    hasher.update(&card.confidence_per_mille.to_le_bytes());
    hasher.update(card.severity_bucket.as_str().as_bytes());
    hasher.update(&card.ledger_epoch.to_le_bytes());
    blake3_hash_to_array(&hasher)
}

fn build_repair_evidence_card(
    log: &WalFecRecoveryLog,
    event: &WalFecRepairEvent,
    witness: WalFecRepairWitnessTriple,
    latency: Duration,
    previous_chain_tip: [u8; 32],
    ledger_epoch: u64,
) -> WalFecRepairEvidenceCard {
    let corruption_signature = compute_corruption_signature(log, event);
    // `witness` is the byte-derived content triple computed at recovery time
    // (see `build_content_witness`) and threaded in from the decode proof — NOT
    // a relabelled digest of these telemetry counters.
    let repair_latency_ns = u64::try_from(latency.as_nanos()).unwrap_or(u64::MAX);
    let bit_error_pattern = if log.corruption_observations > 0 {
        Some(format!(
            "corruption_observations={}",
            log.corruption_observations
        ))
    } else {
        None
    };

    let mut card = WalFecRepairEvidenceCard {
        group_id: log.group_id,
        frame_id: event.frame_id,
        wal_file_offset_bytes: None,
        monotonic_timestamp_ns: monotonic_now_ns(),
        wall_clock_unix_ns: wall_clock_unix_ns(),
        corruption_signature_blake3: corruption_signature,
        bit_error_pattern,
        repair_source: repair_source_for_log(log),
        symbols_used: event.symbols_used,
        validated_source_symbols: log.validated_source_symbols,
        validated_repair_symbols: log.validated_repair_symbols,
        required_symbols: log.required_symbols,
        available_symbols: log.available_symbols,
        witness,
        repair_latency_ns,
        confidence_per_mille: confidence_per_mille(log.required_symbols, log.available_symbols),
        severity_bucket: event.severity_bucket,
        ledger_epoch,
        chain_hash: [0_u8; 32],
    };
    card.chain_hash = compute_evidence_chain_hash(previous_chain_tip, &card);
    card
}

/// Record one recovery log into the global telemetry ledger.
///
/// This is non-blocking aside from a short in-process mutex critical section.
///
/// The evidence card's content witness is left all-zero — use
/// [`record_raptorq_recovery_log_with_witness`] to attach the byte-derived
/// witness from the decode proof. Synthetic / telemetry-only callers that hold
/// no page bytes correctly record "no content witnessed".
pub fn record_raptorq_recovery_log(log: &WalFecRecoveryLog, latency: Duration) {
    record_raptorq_recovery_log_with_witness(log, WalFecRepairWitnessTriple::zeroed(), latency);
}

/// Record one recovery log with its byte-derived content `witness` attached.
///
/// The `witness` (the content triple carried on the decode proof) is written
/// verbatim into the evidence card, so the audit ledger reflects real page
/// bytes. Non-blocking aside from a short in-process mutex critical section.
pub fn record_raptorq_recovery_log_with_witness(
    log: &WalFecRecoveryLog,
    witness: WalFecRepairWitnessTriple,
    latency: Duration,
) {
    #[cfg(test)]
    let _serial = telemetry_test_serial::for_recording();
    let Some(event) = build_repair_event(log, latency) else {
        return;
    };

    let mut state = lock_raptorq_repair_telemetry();
    state.repairs_total = state.repairs_total.saturating_add(1);
    if event.repair_success {
        state.symbols_reclaimed = state
            .symbols_reclaimed
            .saturating_add(u64::from(event.symbols_lost));
    } else {
        state.repairs_failed = state.repairs_failed.saturating_add(1);
    }
    state.budget_utilization_sum = state
        .budget_utilization_sum
        .saturating_add(u64::from(event.budget_utilization_pct));
    state.budget_utilization_count = state.budget_utilization_count.saturating_add(1);
    state.severity_histogram.bump(event.severity_bucket);

    if state.events.len() == RAPTORQ_REPAIR_EVENT_CAPACITY {
        let _ = state.events.pop_front();
    }
    state.events.push_back(event.clone());

    let ledger_epoch = state.next_evidence_epoch.max(1);
    let evidence_card = build_repair_evidence_card(
        log,
        &event,
        witness,
        latency,
        state.evidence_chain_tip,
        ledger_epoch,
    );
    state.next_evidence_epoch = ledger_epoch.saturating_add(1);
    state.evidence_chain_tip = evidence_card.chain_hash;
    if state.evidence_cards.len() == RAPTORQ_REPAIR_EVIDENCE_CAPACITY {
        let _ = state.evidence_cards.pop_front();
    }
    state.evidence_cards.push_back(evidence_card);
}

/// Snapshot aggregate RaptorQ repair telemetry for dashboard/PRAGMA surfaces.
#[must_use]
pub fn raptorq_repair_metrics_snapshot() -> WalFecRepairMetricsSnapshot {
    let state = lock_raptorq_repair_telemetry();
    let mean_budget_utilization = state
        .budget_utilization_sum
        .checked_div(state.budget_utilization_count)
        .unwrap_or(0);
    let budget_utilization_pct = u32::try_from(mean_budget_utilization).unwrap_or(u32::MAX);
    WalFecRepairMetricsSnapshot {
        repairs_total: state.repairs_total,
        repairs_failed: state.repairs_failed,
        symbols_reclaimed: state.symbols_reclaimed,
        budget_utilization_pct,
        wal_health_score: compute_health_score(&state),
        severity_histogram: state.severity_histogram,
    }
}

/// Snapshot recent RaptorQ repair events.
///
/// `limit = 0` returns the full retained ledger.
#[must_use]
pub fn raptorq_repair_events_snapshot(limit: usize) -> Vec<WalFecRepairEvent> {
    let mut events = {
        let state = lock_raptorq_repair_telemetry();
        let take = if limit == 0 {
            state.events.len()
        } else {
            limit.min(state.events.len())
        };
        state
            .events
            .iter()
            .rev()
            .take(take)
            .cloned()
            .collect::<Vec<_>>()
    };
    events.reverse();
    events
}

/// Snapshot recent RaptorQ repair evidence cards.
///
/// `limit = 0` returns all retained cards.
#[must_use]
pub fn raptorq_repair_evidence_snapshot(limit: usize) -> Vec<WalFecRepairEvidenceCard> {
    let mut cards = {
        let state = lock_raptorq_repair_telemetry();
        let take = if limit == 0 {
            state.evidence_cards.len()
        } else {
            limit.min(state.evidence_cards.len())
        };
        state
            .evidence_cards
            .iter()
            .rev()
            .take(take)
            .cloned()
            .collect::<Vec<_>>()
    };
    cards.reverse();
    cards
}

/// Query RaptorQ repair evidence cards by page/time/severity.
#[must_use]
pub fn query_raptorq_repair_evidence(
    query: &WalFecRepairEvidenceQuery,
) -> Vec<WalFecRepairEvidenceCard> {
    let mut cards = {
        let state = lock_raptorq_repair_telemetry();
        state
            .evidence_cards
            .iter()
            .filter(|card| {
                query
                    .frame_id
                    .is_none_or(|frame_id| card.frame_id == frame_id)
            })
            .filter(|card| {
                query
                    .severity_bucket
                    .is_none_or(|severity| card.severity_bucket == severity)
            })
            .filter(|card| {
                query
                    .wall_clock_start_ns
                    .is_none_or(|start| card.wall_clock_unix_ns >= start)
            })
            .filter(|card| {
                query
                    .wall_clock_end_ns
                    .is_none_or(|end| card.wall_clock_unix_ns <= end)
            })
            .cloned()
            .collect::<Vec<_>>()
    };

    if let Some(limit) = query.limit
        && limit > 0
        && cards.len() > limit
    {
        let keep_from = cards.len() - limit;
        cards.drain(..keep_from);
    }

    cards
}

/// Reset all global RaptorQ repair telemetry.
pub fn reset_raptorq_repair_telemetry() {
    let mut state = lock_raptorq_repair_telemetry();
    *state = WalFecRepairTelemetryState::default();
}

/// Recovery audit artifact for a single WAL-FEC group attempt (§3.4.1).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WalFecDecodeProof {
    pub group_id: WalFecGroupId,
    pub required_symbols: u32,
    pub available_symbols: u32,
    pub validated_source_symbols: u32,
    pub validated_repair_symbols: u32,
    /// Count of repair symbols rejected as corrupt/mismatched during verification.
    pub corruption_observations: u32,
    pub decode_attempted: bool,
    pub decode_succeeded: bool,
    pub recovered_frame_nos: Vec<u32>,
    pub fallback_reason: Option<WalFecRecoveryFallbackReason>,
    /// Byte-derived content witness (see [`WalFecRepairWitnessTriple`]): hashes
    /// the actual observed / recovered / expected page content, not telemetry
    /// counters. All-zero `repaired` marks a non-recovery outcome.
    pub content_witness: WalFecRepairWitnessTriple,
}

/// Successful recovery payload for one commit group.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WalFecRecoveredGroup {
    pub meta: WalFecGroupMeta,
    pub recovered_pages: Vec<Vec<u8>>,
    pub recovered_frame_nos: Vec<u32>,
    pub db_size_pages: u32,
    pub decode_proof: WalFecDecodeProof,
}

/// Final action for a WAL-FEC recovery attempt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WalFecRecoveryOutcome {
    Recovered(WalFecRecoveredGroup),
    TruncateBeforeGroup {
        truncate_before_frame_no: u32,
        decode_proof: WalFecDecodeProof,
    },
}

/// Candidate WAL source frame payload read from `.wal`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WalFrameCandidate {
    pub frame_no: u32,
    pub page_data: Vec<u8>,
}

/// Default repair pipeline queue capacity. Configurable via
/// `WalFecRepairPipelineConfig::queue_capacity` at construction time.
const DEFAULT_REPAIR_PIPELINE_QUEUE_CAPACITY: usize = 64;

/// Pipeline configuration for asynchronous WAL-FEC repair generation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WalFecRepairPipelineConfig {
    /// Maximum queued work items.
    ///
    /// This is the bounded async repair-latency window in commit-count units.
    ///
    /// # Admission contract (bd-jyeus)
    ///
    /// The queue is auxiliary to the primary WAL and never refuses a durable
    /// write. A backend that finds it full commits and publishes anyway and
    /// leaves the range unadmitted: the next admission covers it from the last
    /// admitted boundary, connection close admits the durable tail once the
    /// worker drains, and restart catch-up covers anything still left.
    pub queue_capacity: usize,
    /// Optional deterministic delay per generated repair symbol (test hook).
    pub per_symbol_delay: Duration,
}

impl Default for WalFecRepairPipelineConfig {
    fn default() -> Self {
        Self {
            queue_capacity: DEFAULT_REPAIR_PIPELINE_QUEUE_CAPACITY,
            per_symbol_delay: Duration::ZERO,
        }
    }
}

/// A single asynchronous WAL-FEC repair-generation work item.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WalFecRepairWorkItem {
    pub sidecar_path: PathBuf,
    pub meta: WalFecGroupMeta,
    pub source_pages: Vec<Vec<u8>>,
}

impl WalFecRepairWorkItem {
    pub fn new(
        sidecar_path: impl Into<PathBuf>,
        meta: WalFecGroupMeta,
        source_pages: Vec<Vec<u8>>,
    ) -> Result<Self> {
        validate_source_pages(&meta, &source_pages)?;
        Ok(Self {
            sidecar_path: sidecar_path.into(),
            meta,
            source_pages,
        })
    }
}

/// Snapshot of asynchronous WAL-FEC pipeline counters.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct WalFecRepairPipelineStats {
    pub pending_jobs: usize,
    pub completed_jobs: usize,
    pub failed_jobs: usize,
    pub canceled_jobs: usize,
    pub max_pending_jobs: usize,
}

// Sample by work count so burst logging is bounded without clocks or logging
// locks on successful durable admission. Summaries retain the full counters.
const WAL_FEC_LOG_SAMPLE_INTERVAL: usize = 64;
/// Committed ranges whose sidecar records may stay unsynced (bd-wqmil). This
/// bounds the groups a crash can cost to what catch-up regenerates at the next
/// open; see [`CommittedRangeSidecar::finish_range`].
const WAL_FEC_SIDECAR_SYNC_RANGES: u32 = 32;
static NEXT_WAL_FEC_PIPELINE_ID: AtomicUsize = AtomicUsize::new(1);

#[derive(Debug)]
struct WalFecRepairDiagnostics {
    // Process-local correlation only; never used for admission or durability.
    pipeline_id: usize,
    queue_capacity: usize,
    rejected_admissions: AtomicUsize,
    processed_groups: AtomicUsize,
}

impl WalFecRepairDiagnostics {
    fn record_full(&self, pending_jobs: usize) {
        let rejected_admissions = self.rejected_admissions.fetch_add(1, Ordering::Relaxed) + 1;
        // Repeated retries must not flood logs. The final summary includes
        // every rejection, including those after the last power-of-two sample.
        if rejected_admissions.is_power_of_two() {
            warn!(
                pipeline_id = self.pipeline_id,
                queue_capacity = self.queue_capacity,
                pending_jobs,
                rejected_admissions,
                "wal-fec repair admission capacity exhausted (including reserved slots)"
            );
        }
    }

    fn record_group(&self, sidecar_path: &Path, meta: &WalFecGroupMeta) {
        // Catch-up may encode an already-present group before deduplication;
        // this counts processing, not newly protected commits.
        let processed_groups = self.processed_groups.fetch_add(1, Ordering::Relaxed) + 1;
        if processed_groups == 1 || processed_groups.is_multiple_of(WAL_FEC_LOG_SAMPLE_INTERVAL) {
            debug!(
                pipeline_id = self.pipeline_id,
                sidecar_path = %sidecar_path.display(),
                group_id = %meta.group_id(),
                source_frames = meta.k_source,
                repair_symbols = meta.r_repair,
                processed_groups,
                sample_interval_groups = WAL_FEC_LOG_SAMPLE_INTERVAL,
                "wal-fec group repair generation completed"
            );
        }
    }
}

#[derive(Debug)]
enum WalFecPipelineMessage {
    Work(WalFecRepairWorkItem),
    Committed(OrderedWalFecRange),
    Shutdown,
}

/// Connections retain their own workers, but overlapping catch-up intervals
/// must run in admission order so a later producer cannot choose an earlier
/// commit's repair budget. This order covers producers in this process only.
#[derive(Debug, Default)]
struct WalFecRepairOrder {
    issued: AtomicUsize,
    ready: AtomicUsize,
    finished: Mutex<BTreeSet<usize>>,
    /// Bumped for every WAL frame a ready turn's range reads (bd-b1gy3), so a
    /// producer waiting behind that turn can tell a long encode from an owner
    /// that has stopped running its worker. Only compared for change.
    progress: AtomicU64,
}

impl WalFecRepairOrder {
    /// Changes whenever a turn retires or a ready turn's range reads a frame.
    fn progress_mark(&self) -> (usize, u64) {
        (
            self.ready.load(Ordering::Acquire),
            self.progress.load(Ordering::Relaxed),
        )
    }
}

fn repair_order_for_path(path: &Path) -> Arc<WalFecRepairOrder> {
    static ORDERS: OnceLock<Mutex<BTreeMap<PathBuf, Weak<WalFecRepairOrder>>>> = OnceLock::new();
    let mut orders = lock_unpoisoned(ORDERS.get_or_init(|| Mutex::new(BTreeMap::new())));
    if let Some(order) = orders.get(path).and_then(Weak::upgrade) {
        return order;
    }
    // Bind once per producer; discard dead path entries when a new binding is
    // needed instead of retaining every database ever opened by the process.
    orders.retain(|_, order| order.strong_count() != 0);
    let order = Arc::new(WalFecRepairOrder::default());
    orders.insert(path.to_owned(), Arc::downgrade(&order));
    order
}

#[derive(Default)]
struct WalFecProducerOrdering {
    binding: OnceLock<(PathBuf, Arc<WalFecRepairOrder>)>,
    // Clones of one producer must publish in ticket order; otherwise its
    // worker could wait for an earlier ticket queued behind the current one.
    // Separate connections have separate publication locks. No I/O or repair
    // computation occurs under this lock.
    publication: Mutex<()>,
}

impl WalFecProducerOrdering {
    fn for_path(&self, path: &Path) -> Arc<WalFecRepairOrder> {
        let (bound_path, order) = self
            .binding
            .get_or_init(|| (path.to_owned(), repair_order_for_path(path)));
        if bound_path == path {
            Arc::clone(order)
        } else {
            repair_order_for_path(path)
        }
    }
}

#[derive(Debug)]
struct WalFecRepairTurn {
    order: Arc<WalFecRepairOrder>,
    sequence: usize,
}

impl WalFecRepairTurn {
    fn new(order: Arc<WalFecRepairOrder>) -> Option<Self> {
        let sequence = order
            .issued
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |next| {
                next.checked_add(1)
            })
            .ok()?;
        Some(Self { order, sequence })
    }

    fn is_ready(&self) -> bool {
        self.order.ready.load(Ordering::Acquire) == self.sequence
    }
}

impl Drop for WalFecRepairTurn {
    fn drop(&mut self) {
        let mut finished = lock_unpoisoned(&self.order.finished);
        finished.insert(self.sequence);
        let mut ready = self.order.ready.load(Ordering::Relaxed);
        while finished.remove(&ready) {
            // Issuance refuses usize::MAX, so retiring the final issued turn
            // reaches that sentinel without wrapping back to an old ticket.
            ready += 1;
        }
        self.order.ready.store(ready, Ordering::Release);
    }
}

#[derive(Debug)]
struct OrderedWalFecRange {
    range: WalFecCommittedRange,
    // Retained inside the work Arc, including the blocking closure. Canceling
    // an async waiter cannot release this turn while its sidecar I/O continues.
    turn: WalFecRepairTurn,
}

/// A checksum-anchored interval covered by a successful primary WAL fsync.
///
/// Frame numbers are one-based and inclusive; `end_frame_no = 0` schedules
/// generation cleanup only. Construction does no page reads or encoding; the
/// worker splits nonempty intervals at actual commit markers.
#[derive(Debug, Clone)]
pub struct WalFecCommittedRange {
    pub wal_path: PathBuf,
    pub header: WalHeader,
    pub start_frame_no: u32,
    pub end_frame_no: u32,
    pub previous_checksum: SqliteWalChecksum,
    pub end_checksum: SqliteWalChecksum,
    pub repair_symbols: u8,
}

/// Cheap, clonable admission endpoint retained by a WAL backend.
#[derive(Clone)]
pub struct WalFecRepairProducer {
    sender: mpsc::Sender<WalFecPipelineMessage>,
    closing: Arc<AtomicBool>,
    cancel_flag: Arc<AtomicBool>,
    pending_jobs: Arc<AtomicUsize>,
    max_pending_jobs: Arc<AtomicUsize>,
    repair_symbols: Arc<AtomicU8>,
    ordering: Arc<WalFecProducerOrdering>,
    diagnostics: Arc<WalFecRepairDiagnostics>,
}

impl WalFecRepairProducer {
    /// Reserve bounded capacity BEFORE syncing the primary WAL. Dropping a
    /// permit after a failed fsync releases capacity without publishing work.
    /// `Err(Busy)` means the queue is full and `Err(BackgroundWorkerFailed)`
    /// that the worker has stopped; per the admission contract on
    /// [`WalFecRepairPipelineConfig::queue_capacity`], callers defer admission
    /// in both cases rather than refuse the write.
    pub fn try_reserve(&self) -> Result<WalFecRepairPermit<'_>> {
        if self.closing.load(Ordering::Acquire) || self.cancel_flag.load(Ordering::Acquire) {
            return Err(FrankenError::BackgroundWorkerFailed(
                "wal-fec repair worker is closing".to_owned(),
            ));
        }
        let permit = self.sender.try_reserve().map_err(|err| match err {
            mpsc::SendError::Full(()) => {
                self.diagnostics
                    .record_full(self.pending_jobs.load(Ordering::SeqCst));
                FrankenError::Busy
            }
            mpsc::SendError::Disconnected(()) | mpsc::SendError::Cancelled(()) => {
                FrankenError::BackgroundWorkerFailed(
                    "wal-fec repair worker disconnected".to_owned(),
                )
            }
        })?;
        Ok(WalFecRepairPermit {
            permit,
            producer: self,
        })
    }

    #[must_use]
    pub fn repair_symbols(&self) -> u8 {
        self.repair_symbols.load(Ordering::Acquire)
    }

    /// Applied by PRAGMA before the next interval is admitted.
    pub fn set_repair_symbols(&self, value: u8) {
        self.repair_symbols.store(value, Ordering::Release);
    }
}

/// A queue slot whose publication must follow successful primary WAL fsync.
pub struct WalFecRepairPermit<'a> {
    permit: mpsc::SendPermit<'a, WalFecPipelineMessage>,
    producer: &'a WalFecRepairProducer,
}

impl WalFecRepairPermit<'_> {
    /// Submit durable work. A worker that exits during fsync cannot revoke a
    /// durable COMMIT: return false for restart catch-up, never a commit error.
    #[must_use]
    pub fn submit(self, range: WalFecCommittedRange) -> bool {
        let publication = lock_unpoisoned(&self.producer.ordering.publication);
        let Some(turn) = WalFecRepairTurn::new(self.producer.ordering.for_path(&range.wal_path))
        else {
            drop(publication);
            warn!("wal-fec repair ordering exhausted; durable frames require restart catch-up");
            return false;
        };
        let pending = self.producer.pending_jobs.fetch_add(1, Ordering::SeqCst) + 1;
        update_max_pending(&self.producer.max_pending_jobs, pending);
        let submitted =
            self.permit
                .try_send(WalFecPipelineMessage::Committed(OrderedWalFecRange {
                    range,
                    turn,
                }));
        drop(publication);
        if submitted.is_err() {
            self.producer.pending_jobs.fetch_sub(1, Ordering::SeqCst);
            warn!("wal-fec worker exited after WAL fsync; durable frames require restart catch-up");
            return false;
        }
        true
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WalFecWorkOutcome {
    Completed,
    Canceled,
}

#[derive(Debug, Clone)]
struct WalFecRepairWorkerState {
    closing: Arc<AtomicBool>,
    cancel_flag: Arc<AtomicBool>,
    pending_jobs: Arc<AtomicUsize>,
    completed_jobs: Arc<AtomicUsize>,
    failed_jobs: Arc<AtomicUsize>,
    canceled_jobs: Arc<AtomicUsize>,
    worker_failure: Arc<Mutex<Option<String>>>,
    diagnostics: Arc<WalFecRepairDiagnostics>,
    /// Sidecar group map carried between committed ranges (bd-sid3o).
    sidecar_cache: Arc<Mutex<Option<CommittedRangeSidecarCache>>>,
    /// The order whose earlier turn the head range is waiting for, while it
    /// waits (bd-b1gy3).
    turn_wait: Arc<Mutex<Option<Arc<WalFecRepairOrder>>>>,
}

impl WalFecRepairWorkerState {
    #[allow(clippy::cast_precision_loss)] // Approximate diagnostic rate, never accounting.
    fn log_summary(&self, started: Instant, final_summary: bool) {
        let completed_jobs = self.completed_jobs.load(Ordering::SeqCst);
        let failed_jobs = self.failed_jobs.load(Ordering::SeqCst);
        let canceled_jobs = self.canceled_jobs.load(Ordering::SeqCst);
        let rejected_admissions = self.diagnostics.rejected_admissions.load(Ordering::Relaxed);
        if completed_jobs == 0 && failed_jobs == 0 && canceled_jobs == 0 && rejected_admissions == 0
        {
            return;
        }
        let elapsed_seconds = started.elapsed().as_secs_f64();
        info!(
            pipeline_id = self.diagnostics.pipeline_id,
            completed_jobs,
            failed_jobs,
            canceled_jobs,
            pending_jobs = self.pending_jobs.load(Ordering::SeqCst),
            processed_groups = self.diagnostics.processed_groups.load(Ordering::Relaxed),
            rejected_admissions,
            queue_capacity = self.diagnostics.queue_capacity,
            elapsed_seconds,
            completed_jobs_per_second = completed_jobs as f64 / elapsed_seconds.max(f64::EPSILON),
            final_summary,
            // A job can span several commits or revisit existing sidecar
            // groups. This is worker throughput, not SQL commit throughput.
            "wal-fec repair worker throughput summary"
        );
    }
}

/// Background worker that computes and appends WAL-FEC repair symbols.
pub struct WalFecRepairPipeline {
    closing: Arc<AtomicBool>,
    repair_symbols: Arc<AtomicU8>,
    ordering: Arc<WalFecProducerOrdering>,
    diagnostics: Arc<WalFecRepairDiagnostics>,
    sender: Option<mpsc::Sender<WalFecPipelineMessage>>,
    cancel_flag: Arc<AtomicBool>,
    pending_jobs: Arc<AtomicUsize>,
    completed_jobs: Arc<AtomicUsize>,
    failed_jobs: Arc<AtomicUsize>,
    canceled_jobs: Arc<AtomicUsize>,
    max_pending_jobs: Arc<AtomicUsize>,
    worker_failure: Arc<Mutex<Option<String>>>,
    /// See [`WalFecRepairWorkerState::turn_wait`].
    turn_wait: Arc<Mutex<Option<Arc<WalFecRepairOrder>>>>,
    worker: Option<AsyncJoinHandle<()>>,
    /// Retained clone of the worker's child cancellation scope.
    ///
    /// bd-gwoi0: the worker's `AsyncJoinHandle` is await-only and cannot be
    /// sync-joined in `Drop`, and the builder `JoinHandle` exposes no `abort()`
    /// (dropping it merely detaches). To request structured cancellation from
    /// the synchronous `Drop` path we keep a clone of the child `Cx` that was
    /// moved into the worker. Because `Cx` clones share their `Arc<CxInner>`,
    /// `cancel()` here propagates to the worker's copy (and, via the worker's
    /// attached native cx, wakes an idle `recv`), mirroring the retained
    /// `ticker_cx` cancellation pattern in `ParallelWalCoordinator`.
    worker_cx: Option<Cx>,
}

impl WalFecRepairPipeline {
    /// Start the pipeline worker on an existing asupersync runtime.
    ///
    /// # Quiescence contract (bd-gwoi0 / bd-1is5z)
    ///
    /// The worker is spawned here as an awaitable `AsyncJoinHandle` because the
    /// pipeline's own [`Self::shutdown`] must `await` it to drain the queue,
    /// return final stats, and surface a worker failure. Its quiescence model is
    /// therefore the awaited async `shutdown()` (analogous to `Connection::close`),
    /// while [`Drop`] is cancel-only.
    ///
    /// Standalone callers own the shutdown obligation. Connection-owned callers
    /// use [`Self::start_scoped`] with their region's registered task handle.
    pub fn start(
        runtime: &RuntimeHandle,
        parent_cx: &Cx,
        config: WalFecRepairPipelineConfig,
    ) -> Result<Self> {
        Self::start_scoped(runtime, parent_cx, config, ())
    }

    /// Start a worker that owns `region_task` until all encoding and sidecar
    /// I/O have finished. The caller registers that handle in its region tree;
    /// retaining it across the awaited blocking work makes close account for
    /// the entire worker lifetime, including cancellation and spawn failure.
    pub fn start_scoped<G: Send + Sync + 'static>(
        runtime: &RuntimeHandle,
        parent_cx: &Cx,
        config: WalFecRepairPipelineConfig,
        region_task: G,
    ) -> Result<Self> {
        if runtime.blocking_handle().is_none() {
            return Err(FrankenError::BackgroundWorkerFailed(
                "wal-fec repair requires a caller-owned runtime blocking pool".to_owned(),
            ));
        }
        if config.queue_capacity == 0 {
            return Err(FrankenError::WalCorrupt {
                detail: "wal-fec repair pipeline queue_capacity must be >= 1".to_owned(),
            });
        }

        let (tx, rx) = mpsc::channel(config.queue_capacity);
        let closing = Arc::new(AtomicBool::new(false));
        let repair_symbols = Arc::new(AtomicU8::new(DEFAULT_RAPTORQ_REPAIR_SYMBOLS));
        let cancel_flag = Arc::new(AtomicBool::new(false));
        let pending_jobs = Arc::new(AtomicUsize::new(0));
        let completed_jobs = Arc::new(AtomicUsize::new(0));
        let failed_jobs = Arc::new(AtomicUsize::new(0));
        let canceled_jobs = Arc::new(AtomicUsize::new(0));
        let max_pending_jobs = Arc::new(AtomicUsize::new(0));
        let worker_failure = Arc::new(Mutex::new(None));
        let turn_wait = Arc::new(Mutex::new(None));
        let diagnostics = Arc::new(WalFecRepairDiagnostics {
            pipeline_id: NEXT_WAL_FEC_PIPELINE_ID.fetch_add(1, Ordering::Relaxed),
            queue_capacity: config.queue_capacity,
            rejected_admissions: AtomicUsize::new(0),
            processed_groups: AtomicUsize::new(0),
        });
        let worker_state = WalFecRepairWorkerState {
            closing: Arc::clone(&closing),
            cancel_flag: Arc::clone(&cancel_flag),
            pending_jobs: Arc::clone(&pending_jobs),
            completed_jobs: Arc::clone(&completed_jobs),
            failed_jobs: Arc::clone(&failed_jobs),
            canceled_jobs: Arc::clone(&canceled_jobs),
            worker_failure: Arc::clone(&worker_failure),
            diagnostics: Arc::clone(&diagnostics),
            sidecar_cache: Arc::new(Mutex::new(None)),
            turn_wait: Arc::clone(&turn_wait),
        };

        // bd-gwoi0: `create_child_for_spawn` is the spawn-correct primitive for a
        // child `Cx` moved into a newly spawned task — it inherits the
        // cancellation lineage, budget, and tracing metadata but deliberately
        // omits the parent thread's native/inline-blocking affinity, since the
        // worker attaches its own native context after it starts (below, via
        // `set_native_cx(NativeCx::current())`). We retain a clone so the sync
        // `Drop` path can request structured cancellation of the worker.
        let worker_cx = parent_cx.create_child_for_spawn();
        let worker_loop_cx = worker_cx.clone();
        let region_task = Arc::new(region_task);
        let worker_handle = runtime
            .try_spawn(async move {
                run_repair_pipeline_worker(
                    rx,
                    worker_state,
                    worker_loop_cx,
                    config.per_symbol_delay,
                    region_task,
                )
                .await;
            })
            .map_err(|err| FrankenError::WalCorrupt {
                detail: format!("failed to spawn wal-fec repair worker task: {err}"),
            })?;

        Ok(Self {
            closing,
            repair_symbols,
            ordering: Arc::new(WalFecProducerOrdering::default()),
            diagnostics,
            sender: Some(tx),
            cancel_flag,
            pending_jobs,
            completed_jobs,
            failed_jobs,
            canceled_jobs,
            max_pending_jobs,
            worker_failure,
            turn_wait,
            worker: Some(worker_handle),
            worker_cx: Some(worker_cx),
        })
    }

    /// Obtain a backend endpoint. Shutdown closes admission even while a
    /// backend retains an endpoint, and explicitly wakes an idle receiver.
    pub fn producer(&self) -> Option<WalFecRepairProducer> {
        self.sender.as_ref().map(|sender| WalFecRepairProducer {
            sender: sender.clone(),
            closing: Arc::clone(&self.closing),
            cancel_flag: Arc::clone(&self.cancel_flag),
            pending_jobs: Arc::clone(&self.pending_jobs),
            max_pending_jobs: Arc::clone(&self.max_pending_jobs),
            repair_symbols: Arc::clone(&self.repair_symbols),
            ordering: Arc::clone(&self.ordering),
            diagnostics: Arc::clone(&self.diagnostics),
        })
    }

    /// Queue a new repair-generation work item without blocking commit path.
    pub fn enqueue(&self, work_item: WalFecRepairWorkItem) -> Result<()> {
        if self.cancel_flag.load(Ordering::SeqCst) || self.closing.load(Ordering::Acquire) {
            return Err(FrankenError::WalCorrupt {
                detail: "wal-fec repair pipeline is canceled".to_owned(),
            });
        }
        let sender = self
            .sender
            .as_ref()
            .ok_or_else(|| FrankenError::WalCorrupt {
                detail: "wal-fec repair pipeline is shut down".to_owned(),
            })?;

        let pending_after = self.pending_jobs.fetch_add(1, Ordering::SeqCst) + 1;
        update_max_pending(&self.max_pending_jobs, pending_after);

        match sender.try_send(WalFecPipelineMessage::Work(work_item)) {
            Ok(()) => Ok(()),
            Err(mpsc::SendError::Full(_)) => {
                self.pending_jobs.fetch_sub(1, Ordering::SeqCst);
                self.diagnostics
                    .record_full(self.pending_jobs.load(Ordering::SeqCst));
                Err(FrankenError::WalCorrupt {
                    detail: "wal-fec repair pipeline queue full".to_owned(),
                })
            }
            Err(mpsc::SendError::Disconnected(_) | mpsc::SendError::Cancelled(_)) => {
                self.pending_jobs.fetch_sub(1, Ordering::SeqCst);
                Err(FrankenError::WalCorrupt {
                    detail: "wal-fec repair pipeline worker is disconnected".to_owned(),
                })
            }
        }
    }

    /// Request cancellation for queued/in-flight work.
    pub fn cancel(&self) {
        self.cancel_flag.store(true, Ordering::SeqCst);
    }

    /// Wait until queue drains or timeout expires.
    #[must_use]
    pub async fn flush(&self, cx: &Cx, timeout: Duration) -> bool {
        self.drain(cx, timeout, None).await
    }

    /// [`Self::flush`], except that it also gives up once the queue's head
    /// range has waited `stall` for another producer's earlier repair turn
    /// while that turn made no progress: it neither retired nor read a frame
    /// (bd-b1gy3).
    ///
    /// Turns are ordered per database path across the process, and a turn
    /// retires only when its owner's worker task runs, on the owner's runtime.
    /// An owner whose thread stops polling that runtime (an application thread
    /// blocked after a commit, a connection parked between durability and
    /// publication) holds every later producer's ranges until it runs again.
    /// A close waiting out a plain flush behind it took its whole timeout. A
    /// range given up this way is canceled by the caller: it appends nothing,
    /// its turn retires in order once the earlier one does, and restart
    /// catch-up regenerates its groups from the WAL. A head range whose
    /// earlier turn keeps progressing, or that is not waiting for a turn at
    /// all, is waited for as by [`Self::flush`].
    #[must_use]
    pub async fn flush_unless_turn_stalls(
        &self,
        cx: &Cx,
        timeout: Duration,
        stall: Duration,
    ) -> bool {
        self.drain(cx, timeout, Some(stall)).await
    }

    async fn drain(&self, cx: &Cx, timeout: Duration, stall: Option<Duration>) -> bool {
        let deadline = Instant::now() + timeout;
        let mut stalled_since = None::<((usize, u64), Instant)>;
        loop {
            if lock_unpoisoned(&self.worker_failure).is_some() {
                return false;
            }
            if self.pending_jobs.load(Ordering::SeqCst) == 0 {
                return true;
            }
            let now = Instant::now();
            if now >= deadline {
                return false;
            }
            if let Some(stall) = stall {
                let mark = lock_unpoisoned(&self.turn_wait)
                    .as_ref()
                    .map(|order| order.progress_mark());
                match (mark, stalled_since) {
                    (Some(mark), Some((seen, since))) if mark == seen => {
                        if now.duration_since(since) >= stall {
                            debug!(
                                pipeline_id = self.diagnostics.pipeline_id,
                                pending_jobs = self.pending_jobs.load(Ordering::SeqCst),
                                stall_ms = stall.as_millis(),
                                "wal-fec flush gives up behind another producer's stalled repair turn"
                            );
                            return false;
                        }
                    }
                    (Some(mark), _) => stalled_since = Some((mark, now)),
                    (None, _) => stalled_since = None,
                }
            }
            if cx.checkpoint().is_err() {
                return false;
            }
            yield_now().await;
        }
    }

    /// Whether queued or in-flight repair work is waiting on the worker.
    #[must_use]
    pub fn has_pending_work(&self) -> bool {
        self.pending_jobs.load(Ordering::Acquire) != 0
    }

    /// Read current counters.
    #[must_use]
    pub fn stats(&self) -> WalFecRepairPipelineStats {
        WalFecRepairPipelineStats {
            pending_jobs: self.pending_jobs.load(Ordering::SeqCst),
            completed_jobs: self.completed_jobs.load(Ordering::SeqCst),
            failed_jobs: self.failed_jobs.load(Ordering::SeqCst),
            canceled_jobs: self.canceled_jobs.load(Ordering::SeqCst),
            max_pending_jobs: self.max_pending_jobs.load(Ordering::SeqCst),
        }
    }

    /// Stop the worker and await task completion.
    ///
    /// This is a graceful shutdown: queued work is drained before the worker
    /// exits. To force immediate cancellation, call [`Self::cancel`] first.
    pub async fn shutdown(&mut self, cx: &Cx) -> Result<WalFecRepairPipelineStats> {
        {
            let _mask = cx.masked();
            self.closing.store(true, Ordering::Release);
            if let Some(sender) = self.sender.take() {
                let _ = sender.try_send(WalFecPipelineMessage::Shutdown);
            }
        }
        if let Some(worker) = self.worker.take() {
            worker.await;
        }
        // Graceful shutdown drains on channel-disconnect; the worker has now
        // exited, so release the retained cancellation handle without firing it
        // (force-cancel is `Drop`/`cancel()` only, per the doc contract above).
        self.worker_cx.take();
        let worker_failure_detail = lock_unpoisoned(&self.worker_failure).clone();
        if let Some(detail) = worker_failure_detail {
            return Err(FrankenError::WalCorrupt { detail });
        }
        Ok(self.stats())
    }
}

impl Drop for WalFecRepairPipeline {
    fn drop(&mut self) {
        if let Some(worker) = self.worker.take() {
            // bd-gwoi0: request cancellation from the synchronous Drop path.
            //
            // The worker's `AsyncJoinHandle` is await-only, and the builder
            // `JoinHandle` exposes no `abort()` and no cancel-on-drop — dropping
            // it merely DETACHES (verified: asupersync 0.4.5
            // `runtime::builder::JoinHandle` has only `is_finished()` + `Future`;
            // see the `runtime_three_way_drop_vs_abort_distinction_audit` /
            // `runtime_join_handle_no_separable_abort_handle_audit` tests). So we
            // cannot join or abort via the handle here. Instead we cancel the
            // three application-level channels the worker observes:
            //   1. `cancel_flag` (polled inside `process_repair_work_item`),
            //   2. the queue sender drop (idle `recv` returns `Disconnected`),
            //   3. the retained child `Cx` (`cancel()` propagates over the shared
            //      `Arc<CxInner>` to the worker's clone and — via its attached
            //      native cx — wakes an idle `recv` with `Cancelled`; it also
            //      propagates to every per-work `work_cx` descendant).
            // This mirrors `ParallelWalCoordinator`, which retains `ticker_cx`
            // and calls `ticker_cx.cancel()`; that sibling can additionally
            // `handle.wait()` because it uses a blocking task, which we cannot.
            //
            // This is cancel-only: awaiting the worker's exit (quiescence) still
            // requires the graceful async `shutdown()` (or the parent region's
            // awaited close/drain) — exactly the Connection Drop contract, which
            // is cancel-only with quiescence via awaited `close()` (bd-2lwkg).
            self.cancel();
            self.sender.take();
            if let Some(worker_cx) = self.worker_cx.take() {
                worker_cx.cancel();
            }
            drop(worker);
            warn!(
                pending_jobs = self.pending_jobs.load(Ordering::SeqCst),
                "dropping wal-fec repair pipeline without awaiting shutdown; worker cancellation requested"
            );
        }
    }
}

async fn run_repair_pipeline_worker<G: Send + Sync + 'static>(
    mut receiver: mpsc::Receiver<WalFecPipelineMessage>,
    state: WalFecRepairWorkerState,
    worker_cx: Cx,
    per_symbol_delay: Duration,
    region_task: Arc<G>,
) {
    let started = Instant::now();
    let mut last_backlog_warning = None::<Instant>;
    let Some(native_worker_cx) = NativeCx::current() else {
        record_worker_failure(
            &state.worker_failure,
            "wal-fec repair worker task missing native runtime Cx".to_owned(),
        );
        drain_abandoned_work(
            &mut receiver,
            state.pending_jobs.as_ref(),
            state.canceled_jobs.as_ref(),
        );
        state.log_summary(started, true);
        return;
    };
    worker_cx.set_native_cx(native_worker_cx.clone());

    loop {
        let received = if state.closing.load(Ordering::Acquire) {
            match receiver.try_recv() {
                Err(mpsc::RecvError::Empty | mpsc::RecvError::Disconnected) => break,
                result => result,
            }
        } else {
            receiver.recv(&native_worker_cx).await
        };
        let message = match received {
            Ok(message) => message,
            Err(mpsc::RecvError::Empty) => {
                yield_now().await;
                continue;
            }
            Err(mpsc::RecvError::Disconnected) => break,
            Err(mpsc::RecvError::Cancelled) => {
                record_worker_failure(
                    &state.worker_failure,
                    "wal-fec repair worker task cancelled before the queue drained".to_owned(),
                );
                drain_abandoned_work(
                    &mut receiver,
                    state.pending_jobs.as_ref(),
                    state.canceled_jobs.as_ref(),
                );
                break;
            }
        };

        match message {
            work @ (WalFecPipelineMessage::Work(_) | WalFecPipelineMessage::Committed(_)) => {
                let pending_jobs = state.pending_jobs.load(Ordering::SeqCst);
                let queue_capacity = state.diagnostics.queue_capacity;
                if pending_jobs >= queue_capacity - queue_capacity / 4
                    && last_backlog_warning
                        .is_none_or(|last| last.elapsed() >= Duration::from_secs(1))
                {
                    last_backlog_warning = Some(Instant::now());
                    warn!(
                        pipeline_id = state.diagnostics.pipeline_id,
                        pending_jobs,
                        queue_capacity,
                        "wal-fec repair backlog near queue limit (pending includes in-flight work)"
                    );
                }
                let group_id = match &work {
                    WalFecPipelineMessage::Work(item) => item.meta.group_id(),
                    WalFecPipelineMessage::Committed(work) => WalFecGroupId {
                        wal_salt1: work.range.header.salts.salt1,
                        wal_salt2: work.range.header.salts.salt2,
                        end_frame_no: work.range.end_frame_no,
                    },
                    WalFecPipelineMessage::Shutdown => unreachable!(),
                };
                let work = Arc::new(work);
                let mut waiting_for_turn = false;
                let outcome = loop {
                    if state.cancel_flag.load(Ordering::Acquire) || worker_cx.checkpoint().is_err()
                    {
                        break Ok(Ok(WalFecWorkOutcome::Canceled));
                    }
                    if let WalFecPipelineMessage::Committed(ordered) = work.as_ref()
                        && !ordered.turn.is_ready()
                    {
                        if !waiting_for_turn {
                            // bd-b1gy3: lets a flush tell this wait from work.
                            *lock_unpoisoned(&state.turn_wait) =
                                Some(Arc::clone(&ordered.turn.order));
                            waiting_for_turn = true;
                        }
                        // Leave the caller's blocking pool available to the
                        // earlier producer and to primary database I/O.
                        asupersync::time::sleep(
                            asupersync::time::wall_now(),
                            Duration::from_millis(1),
                        )
                        .await;
                        continue;
                    }
                    if waiting_for_turn {
                        lock_unpoisoned(&state.turn_wait).take();
                        waiting_for_turn = false;
                    }
                    // bd-b1gy3 keeper: hold this ready turn before it reads a
                    // frame, as if its owner's runtime had stopped. Absent
                    // from a default build.
                    #[cfg(any(test, feature = "fault-injection"))]
                    if let WalFecPipelineMessage::Committed(ordered) = work.as_ref()
                        && crate::fault_hooks::wal_fec_repair_worker_parks(
                            state.diagnostics.pipeline_id,
                            &ordered.range.wal_path,
                        )
                    {
                        asupersync::time::sleep(
                            asupersync::time::wall_now(),
                            Duration::from_millis(1),
                        )
                        .await;
                        continue;
                    }
                    let cancel_flag_for_work = Arc::clone(&state.cancel_flag);
                    let work_cx = worker_cx.create_child();
                    let native_worker_cx_for_work = native_worker_cx.clone();
                    let work_region_task = Arc::clone(&region_task);
                    let work_for_attempt = Arc::clone(&work);
                    let diagnostics = Arc::clone(&state.diagnostics);
                    let sidecar_cache = Arc::clone(&state.sidecar_cache);
                    let outcome = spawn_blocking(move || {
                        // Retain region accounting even if cancellation drops
                        // the async waiter before this closure exits.
                        let _region_task = work_region_task;
                        work_cx.set_native_cx(native_worker_cx_for_work);
                        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                            match work_for_attempt.as_ref() {
                                WalFecPipelineMessage::Work(item) => process_repair_work_item(
                                    item,
                                    &work_cx,
                                    &cancel_flag_for_work,
                                    per_symbol_delay,
                                    &diagnostics,
                                ),
                                WalFecPipelineMessage::Committed(ordered) => {
                                    process_committed_wal_range(
                                        &ordered.range,
                                        &work_cx,
                                        &cancel_flag_for_work,
                                        per_symbol_delay,
                                        &diagnostics,
                                        &sidecar_cache,
                                        &ordered.turn.order.progress,
                                    )
                                }
                                WalFecPipelineMessage::Shutdown => unreachable!(),
                            }
                        }))
                    })
                    .await;
                    if matches!(outcome, Ok(Err(FrankenError::Busy))) {
                        // A caller may have only one blocking thread, shared
                        // with primary VFS I/O. Never occupy it while waiting
                        // for the sidecar owner to finish its SQL operation.
                        asupersync::time::sleep(
                            asupersync::time::wall_now(),
                            Duration::from_millis(1),
                        )
                        .await;
                        continue;
                    }
                    break outcome;
                };
                if waiting_for_turn {
                    lock_unpoisoned(&state.turn_wait).take();
                }

                drop(work);
                state.pending_jobs.fetch_sub(1, Ordering::SeqCst);
                match outcome {
                    Ok(Ok(WalFecWorkOutcome::Completed)) => {
                        let completed = state.completed_jobs.fetch_add(1, Ordering::SeqCst) + 1;
                        if completed.is_multiple_of(WAL_FEC_LOG_SAMPLE_INTERVAL) {
                            state.log_summary(started, false);
                        }
                    }
                    Ok(Ok(WalFecWorkOutcome::Canceled)) => {
                        state.canceled_jobs.fetch_add(1, Ordering::SeqCst);
                        warn!(
                            pipeline_id = state.diagnostics.pipeline_id,
                            group_id = %group_id,
                            "wal-fec repair work item canceled before append"
                        );
                    }
                    Ok(Err(err)) => {
                        state.failed_jobs.fetch_add(1, Ordering::SeqCst);
                        error!(
                            pipeline_id = state.diagnostics.pipeline_id,
                            group_id = %group_id,
                            error = %err,
                            "wal-fec repair work item failed"
                        );
                    }
                    Err(_) => {
                        state.failed_jobs.fetch_add(1, Ordering::SeqCst);
                        let detail = format!(
                            "wal-fec repair worker task panicked while processing group {group_id}"
                        );
                        record_worker_failure(&state.worker_failure, detail.clone());
                        error!(pipeline_id = state.diagnostics.pipeline_id, group_id = %group_id, "{detail}");
                        drain_abandoned_work(
                            &mut receiver,
                            state.pending_jobs.as_ref(),
                            state.canceled_jobs.as_ref(),
                        );
                        break;
                    }
                }

                if worker_cx.checkpoint().is_err() {
                    record_worker_failure(
                        &state.worker_failure,
                        "wal-fec repair worker task cancelled after processing work".to_owned(),
                    );
                    drain_abandoned_work(
                        &mut receiver,
                        state.pending_jobs.as_ref(),
                        state.canceled_jobs.as_ref(),
                    );
                    break;
                }
                yield_now().await;
            }
            WalFecPipelineMessage::Shutdown => {}
        }
    }
    if !state.cancel_flag.load(Ordering::Acquire) && worker_cx.checkpoint().is_ok() {
        sync_wal_fec_sidecar_at_exit(&state.sidecar_cache, &region_task).await;
    }
    state.log_summary(started, true);
}

/// Fsync the records that ranges since the last periodic sync appended (see
/// [`CommittedRangeSidecar::finish_range`]), so a graceful shutdown leaves the
/// sidecar durable. Best effort: after a crash, catch-up regenerates an
/// unsynced tail from the durable WAL. `fsync` covers the file's data whatever
/// descriptor wrote it.
async fn sync_wal_fec_sidecar_at_exit<G: Send + Sync + 'static>(
    sidecar_cache: &Mutex<Option<CommittedRangeSidecarCache>>,
    region_task: &Arc<G>,
) {
    let path = match lock_unpoisoned(sidecar_cache).as_mut() {
        Some(cache) if cache.unsynced_ranges != 0 => {
            cache.unsynced_ranges = 0;
            cache.path.clone()
        }
        _ => return,
    };
    let region_task = Arc::clone(region_task);
    let outcome = spawn_blocking(move || {
        // Retain region accounting until the sync finishes.
        let _region_task = region_task;
        fs::OpenOptions::new()
            .append(true)
            .open(&path)
            .and_then(|file| file.sync_data())
    })
    .await;
    match outcome {
        Ok(()) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => warn!(
            %error,
            "WAL-FEC sidecar sync at worker exit failed; catch-up regenerates an unsynced tail"
        ),
    }
}

fn record_worker_failure(worker_failure: &Mutex<Option<String>>, detail: String) {
    let mut slot = lock_unpoisoned(worker_failure);
    if slot.is_none() {
        *slot = Some(detail);
    }
}

fn lock_unpoisoned<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

trait ReceiverTryRecvCompat<T> {
    fn try_recv_compat(&mut self) -> std::result::Result<T, mpsc::RecvError>;
}

impl<T> ReceiverTryRecvCompat<T> for mpsc::Receiver<T> {
    fn try_recv_compat(&mut self) -> std::result::Result<T, mpsc::RecvError> {
        self.try_recv()
    }
}

fn drain_abandoned_work(
    receiver: &mut mpsc::Receiver<WalFecPipelineMessage>,
    pending_jobs: &AtomicUsize,
    canceled_jobs: &AtomicUsize,
) {
    while let Ok(message) = receiver.try_recv_compat() {
        if !matches!(message, WalFecPipelineMessage::Shutdown) {
            pending_jobs.fetch_sub(1, Ordering::SeqCst);
            canceled_jobs.fetch_add(1, Ordering::SeqCst);
        }
    }
}

/// Deterministically generate repair symbols from source pages.
pub fn generate_wal_fec_repair_symbols(
    meta: &WalFecGroupMeta,
    source_pages: &[Vec<u8>],
) -> Result<Vec<SymbolRecord>> {
    match generate_wal_fec_repair_symbols_inner(meta, source_pages, None, None, Duration::ZERO)? {
        Some(symbols) => {
            crate::metrics::GLOBAL_WAL_FEC_REPAIR_METRICS.record_encode();
            Ok(symbols)
        }
        None => Err(FrankenError::WalCorrupt {
            detail: "unexpected cancellation while generating wal-fec symbols".to_owned(),
        }),
    }
}

fn process_repair_work_item(
    work_item: &WalFecRepairWorkItem,
    cx: &Cx,
    cancel_flag: &AtomicBool,
    per_symbol_delay: Duration,
    diagnostics: &WalFecRepairDiagnostics,
) -> Result<WalFecWorkOutcome> {
    if cancel_flag.load(Ordering::SeqCst) || cx.checkpoint().is_err() {
        return Ok(WalFecWorkOutcome::Canceled);
    }
    let Some(repair_symbols) = generate_wal_fec_repair_symbols_inner(
        &work_item.meta,
        &work_item.source_pages,
        Some(cx),
        Some(cancel_flag),
        per_symbol_delay,
    )?
    else {
        return Ok(WalFecWorkOutcome::Canceled);
    };
    let group = WalFecGroupRecord::new(work_item.meta.clone(), repair_symbols)?;
    // bd-xv5cm M4: re-check cancellation IMMEDIATELY before the append. The
    // pipeline's Drop sets `cancel_flag`; without this final gate a work item that
    // passed the earlier checks could still append a group AFTER the pipeline was
    // dropped/cancelled — a post-Drop write to a sidecar that may be finalizing.
    if cancel_flag.load(Ordering::SeqCst) || cx.checkpoint().is_err() {
        return Ok(WalFecWorkOutcome::Canceled);
    }
    append_wal_fec_group(&work_item.sidecar_path, &group)?;
    diagnostics.record_group(&work_item.sidecar_path, &group.meta);
    Ok(WalFecWorkOutcome::Completed)
}

fn wal_fec_generation_matches(wal_path: &Path, expected: WalHeader) -> Result<bool> {
    let mut file = match fs::File::open(wal_path) {
        Ok(file) => file,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        Err(err) => return Err(err.into()),
    };
    let mut bytes = [0_u8; crate::WAL_HEADER_SIZE];
    match file.read_exact(&mut bytes) {
        Ok(()) => {}
        Err(err) if err.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(false),
        Err(err) => return Err(err.into()),
    }
    wal_fec_header_bytes_match(&bytes, expected)
}

fn wal_fec_header_bytes_match(
    bytes: &[u8; crate::WAL_HEADER_SIZE],
    expected: WalHeader,
) -> Result<bool> {
    Ok(
        WalHeader::from_bytes(bytes).is_ok_and(|header| header == expected)
            && validate_wal_header_checksum(bytes, expected.big_endian_checksum())?,
    )
}

/// The `-wal` as one committed range's job reads it: one descriptor for the
/// job's three generation checks and its frame read (bd-w4pr1.7 lever 4b).
///
/// Each check keeps the meaning of [`wal_fec_generation_matches`]: the PATH
/// still names a WAL whose header is this generation's. The descriptor is
/// opened by path once; a later check requires the path to name the
/// descriptor's (device, inode) and reads the header through it, which is the
/// header a fresh open would read. A missing path or another inode is a
/// mismatch. The frames are read through the same descriptor, so they come
/// from the inode whose header was just checked. Without a file identity
/// (non-Unix) every check reopens by path, as before.
struct WalFecSourceWal {
    file: fs::File,
    identity: Option<(u64, u64)>,
}

impl WalFecSourceWal {
    /// Open `wal_path` and check its header against `expected`. `None` is a
    /// generation mismatch (missing path, short file, other header).
    fn open_if_generation_matches(wal_path: &Path, expected: WalHeader) -> Result<Option<Self>> {
        let file = match fs::File::open(wal_path) {
            Ok(file) => file,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(err) => return Err(err.into()),
        };
        let identity = wal_fec_sidecar_identity(&file.metadata()?);
        let source = Self { file, identity };
        Ok(source.header_matches(expected)?.then_some(source))
    }

    /// Whether `wal_path` still names this generation's WAL.
    fn generation_matches(&self, wal_path: &Path, expected: WalHeader) -> Result<bool> {
        let Some(identity) = self.identity else {
            return wal_fec_generation_matches(wal_path, expected);
        };
        let metadata = match fs::metadata(wal_path) {
            Ok(metadata) => metadata,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(false),
            Err(err) => return Err(err.into()),
        };
        if wal_fec_sidecar_identity(&metadata) != Some(identity) {
            return Ok(false);
        }
        self.header_matches(expected)
    }

    fn header_matches(&self, expected: WalHeader) -> Result<bool> {
        let mut bytes = [0_u8; crate::WAL_HEADER_SIZE];
        match self.read_exact_at(&mut bytes, 0) {
            Ok(()) => {}
            Err(err) if err.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(false),
            Err(err) => return Err(err.into()),
        }
        wal_fec_header_bytes_match(&bytes, expected)
    }

    #[cfg(unix)]
    fn read_exact_at(&self, buf: &mut [u8], offset: u64) -> std::io::Result<()> {
        std::os::unix::fs::FileExt::read_exact_at(&self.file, buf, offset)
    }

    #[cfg(not(unix))]
    fn read_exact_at(&self, buf: &mut [u8], offset: u64) -> std::io::Result<()> {
        let mut file = &self.file;
        file.seek(SeekFrom::Start(offset))?;
        file.read_exact(buf)
    }
}

/// Read only the admitted interval, validating the rolling checksum against
/// both anchors captured by the WAL writer. A NORMAL sync may cover several
/// transactions; their commit markers, rather than queue messages, define K.
/// Every frame read bumps `progress`, the range's turn order's heartbeat
/// (bd-b1gy3).
fn process_committed_wal_range(
    range: &WalFecCommittedRange,
    cx: &Cx,
    cancel_flag: &AtomicBool,
    per_symbol_delay: Duration,
    diagnostics: &WalFecRepairDiagnostics,
    sidecar_cache: &Mutex<Option<CommittedRangeSidecarCache>>,
    progress: &AtomicU64,
) -> Result<WalFecWorkOutcome> {
    if range.end_frame_no == 0 {
        return reclaim_retired_fec_on_open(range, cx, cancel_flag);
    }
    if range.repair_symbols == 0 {
        return Ok(WalFecWorkOutcome::Completed);
    }
    if range.start_frame_no == 0 || range.start_frame_no > range.end_frame_no {
        return Err(FrankenError::WalCorrupt {
            detail: "invalid durable WAL-FEC interval".to_owned(),
        });
    }
    if cancel_flag.load(Ordering::Acquire) || cx.checkpoint().is_err() {
        return Ok(WalFecWorkOutcome::Canceled);
    }
    let Some(source) = WalFecSourceWal::open_if_generation_matches(&range.wal_path, range.header)?
    else {
        return Ok(WalFecWorkOutcome::Canceled);
    };
    // Admission is nonblocking and precedes encoding. Busy retries release the
    // caller's blocking-pool thread and wait in the async worker instead.
    let _sidecar_guard = try_lock_wal_fec_sidecar(&wal_fec_path_for_wal(&range.wal_path))?;
    // The guard MUST precede the generation check. A later reset cannot reclaim
    // while we hold it; its pending cleanup will retire this range's groups. If
    // cleanup already finished, this check refuses the late job before any
    // sidecar I/O.
    if !source.generation_matches(&range.wal_path, range.header)? {
        return Ok(WalFecWorkOutcome::Canceled);
    }
    // Taken, not borrowed: any early return (error, cancellation) leaves the
    // cache empty, so the next range reloads the whole file.
    let cached = lock_unpoisoned(sidecar_cache).take();
    let mut sidecar = CommittedRangeSidecar::load(range, cached)?;
    let page_size =
        usize::try_from(range.header.page_size).map_err(|_| FrankenError::DatabaseFull)?;
    let frame_size = crate::WAL_FRAME_HEADER_SIZE + page_size;
    let frame_bytes = u64::try_from(frame_size).map_err(|_| FrankenError::DatabaseFull)?;
    let mut offset = u64::from(range.start_frame_no - 1)
        .checked_mul(frame_bytes)
        .and_then(|bytes| bytes.checked_add(32))
        .ok_or(FrankenError::DatabaseFull)?;
    let mut frame = vec![0_u8; frame_size];
    let mut previous = range.previous_checksum;
    let mut pages = Vec::new();
    let mut page_numbers = Vec::new();
    let mut group_start = range.start_frame_no;
    for frame_no in range.start_frame_no..=range.end_frame_no {
        if cancel_flag.load(Ordering::Acquire) || cx.checkpoint().is_err() {
            return Ok(WalFecWorkOutcome::Canceled);
        }
        progress.fetch_add(1, Ordering::Relaxed);
        source.read_exact_at(&mut frame, offset)?;
        offset = offset
            .checked_add(frame_bytes)
            .ok_or(FrankenError::DatabaseFull)?;
        let header = WalFrameHeader::from_bytes(&frame)?;
        let checksum = compute_wal_frame_checksum(
            &frame,
            page_size,
            previous,
            range.header.big_endian_checksum(),
        )?;
        if header.salts != range.header.salts
            || header.page_number == 0
            || checksum != header.checksum
            || (frame_no == range.end_frame_no && checksum != range.end_checksum)
        {
            return Err(FrankenError::WalCorrupt {
                detail: format!(
                    "WAL-FEC source frame {frame_no} failed durable checksum validation"
                ),
            });
        }
        previous = checksum;
        // A commit larger than one RaptorQ source block gets no repair group
        // (the encoder panics beyond it); stop buffering its pages, but keep
        // validating its checksum chain.
        let oversized = frame_no - group_start >= WAL_FEC_MAX_SOURCE_SYMBOLS;
        if oversized {
            pages.clear();
            page_numbers.clear();
        } else {
            pages.push(frame[crate::WAL_FRAME_HEADER_SIZE..].to_vec());
            page_numbers.push(header.page_number);
        }
        if !header.is_commit() {
            continue;
        }
        if oversized {
            debug!(
                wal = %range.wal_path.display(),
                start_frame_no = group_start,
                end_frame_no = frame_no,
                max_source_symbols = WAL_FEC_MAX_SOURCE_SYMBOLS,
                "WAL-FEC skips a commit larger than one RaptorQ source block"
            );
            group_start = frame_no.saturating_add(1);
            continue;
        }
        let hashes = build_source_page_hashes(&pages);
        let mut identity = range.header.to_bytes()?.to_vec();
        identity.extend_from_slice(&group_start.to_le_bytes());
        identity.extend_from_slice(&frame_no.to_le_bytes());
        for hash in &hashes {
            identity.extend_from_slice(&hash.to_le_bytes());
        }
        let k_source = frame_no - group_start + 1;
        let meta = WalFecGroupMeta::from_init(WalFecGroupMetaInit {
            wal_salt1: header.salts.salt1,
            wal_salt2: header.salts.salt2,
            start_frame_no: group_start,
            end_frame_no: frame_no,
            db_size_pages: header.db_size,
            page_size: range.header.page_size,
            k_source,
            r_repair: u32::from(range.repair_symbols),
            oti: Oti {
                f: u64::from(k_source) * u64::from(range.header.page_size),
                al: 1,
                t: range.header.page_size,
                // bd-mcpbv item 2: bounded source blocks; one block for a
                // commit of at most WAL_FEC_MAX_BLOCK_SOURCE_SYMBOLS frames.
                z: wal_fec_source_block_count(k_source),
                n: 1,
            },
            object_id: ObjectId::derive_from_canonical_bytes(&identity),
            page_numbers: std::mem::take(&mut page_numbers),
            source_page_xxh3_128: hashes,
        })?;
        if sidecar.contains(&meta)? {
            // Restart catch-up over groups that are already durable.
            diagnostics.record_group(&sidecar.path, &meta);
        } else {
            let Some(symbols) = generate_wal_fec_repair_symbols_inner(
                &meta,
                &pages,
                Some(cx),
                Some(cancel_flag),
                per_symbol_delay,
            )?
            else {
                return Ok(WalFecWorkOutcome::Canceled);
            };
            let group = WalFecGroupRecord::new(meta, symbols)?;
            if !source.generation_matches(&range.wal_path, range.header)?
                || cancel_flag.load(Ordering::Acquire)
                || cx.checkpoint().is_err()
            {
                return Ok(WalFecWorkOutcome::Canceled);
            }
            sidecar.append(&group)?;
            crate::metrics::GLOBAL_WAL_FEC_REPAIR_METRICS.record_encode();
            diagnostics.record_group(&sidecar.path, &group.meta);
        }
        pages.clear();
        group_start = frame_no.saturating_add(1);
    }
    // Every frame must belong to a committed group, oversized ones included.
    if group_start <= range.end_frame_no {
        return Err(FrankenError::WalCorrupt {
            detail: "durable WAL-FEC interval ends before a commit marker".to_owned(),
        });
    }
    sidecar.finish_range()?;
    *lock_unpoisoned(sidecar_cache) = sidecar.into_cache()?;
    Ok(WalFecWorkOutcome::Completed)
}

fn reclaim_retired_fec_on_open(
    range: &WalFecCommittedRange,
    cx: &Cx,
    cancel_flag: &AtomicBool,
) -> Result<WalFecWorkOutcome> {
    let sidecar = wal_fec_path_for_wal(&range.wal_path);
    if !sidecar.try_exists()? {
        return Ok(WalFecWorkOutcome::Completed);
    }
    if cancel_flag.load(Ordering::Acquire) || cx.checkpoint().is_err() {
        return Ok(WalFecWorkOutcome::Canceled);
    }
    let _guard = try_lock_wal_fec_sidecar(&sidecar)?;
    if !wal_fec_generation_matches(&range.wal_path, range.header)? {
        return Ok(WalFecWorkOutcome::Canceled);
    }
    let bytes = fs::read(&sidecar)?;
    let mut scan = scan_wal_fec_bytes(&sidecar, &bytes)?;
    if scan.truncated_tail {
        return Err(FrankenError::WalCorrupt {
            detail:
                "WAL-FEC startup cleanup preserves an incomplete sidecar until source regeneration"
                    .to_owned(),
        });
    }
    let before = scan.groups.len();
    scan.groups.retain(|group| {
        (group.meta.wal_salt1, group.meta.wal_salt2)
            == (range.header.salts.salt1, range.header.salts.salt2)
    });
    if before != scan.groups.len() {
        let header_len = scan_offset_after_optional_pragma_header(&bytes)?;
        replace_wal_fec_sidecar(&sidecar, fs::metadata(&sidecar)?.permissions(), |output| {
            output.write_all(&bytes[..header_len])?;
            for group in &scan.groups {
                output.write_all(&encode_wal_fec_group(group)?)?;
            }
            Ok(())
        })?;
        debug!(
            retired_groups = before - scan.groups.len(),
            "reclaimed retired WAL-FEC generations at open"
        );
    }
    Ok(WalFecWorkOutcome::Completed)
}

/// The sidecar group map a worker keeps between committed ranges.
///
/// Loading used to read, parse and validate the whole sidecar for every range,
/// so a session of N commits did O(N^2) sidecar I/O (2000 `synchronous=FULL`
/// autocommits: a 17 MB sidecar re-read per commit, 28 s CPU, bd-sid3o). The
/// map is reused while the file keeps its identity and only grew: every other
/// mutation (retirement, tail repair, header migration) replaces the file
/// through a rename, and every mutation holds the sidecar guard, so the same
/// inode with a longer length means records were only appended. The appended
/// suffix is scanned; anything else reloads the whole file.
///
/// The append descriptor of the last range that appended is kept with the
/// map (bd-w4pr1.7 lever 4b) and reused only through
/// [`CommittedRangeSidecar::extend_cached`], whose identity check under the
/// guard proves the path still names its inode; a reload drops it.
#[derive(Debug)]
struct CommittedRangeSidecarCache {
    path: PathBuf,
    salts: WalSalts,
    identity: (u64, u64),
    len: u64,
    present: HashMap<WalFecGroupId, WalFecGroupMeta>,
    /// Ranges whose appended records are not yet fsynced.
    unsynced_ranges: u32,
    /// An append descriptor of the file `identity` names.
    output: Option<fs::File>,
}

/// `(device, inode)` of a file (the sidecar, or the `-wal` a job reads).
/// Without one (non-Unix) nothing is reused.
#[cfg_attr(unix, allow(clippy::unnecessary_wraps))] // `None` off Unix.
fn wal_fec_sidecar_identity(metadata: &fs::Metadata) -> Option<(u64, u64)> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        Some((metadata.dev(), metadata.ino()))
    }
    #[cfg(not(unix))]
    {
        let _ = metadata;
        None
    }
}

/// One committed range's view of the sidecar, taken under the sidecar guard.
///
/// The sidecar is read and validated once per range. Catch-up used to re-read,
/// re-parse and re-validate the whole sidecar for every commit group —
/// quadratic at open (a 1500-commit WAL took ~30 s to reopen) and on every
/// commit of a long session — and encoded repair symbols for groups it then
/// found already present. Across ranges the worker carries the group map in a
/// [`CommittedRangeSidecarCache`].
struct CommittedRangeSidecar {
    path: PathBuf,
    salts: WalSalts,
    /// Metadata of the durable groups of the current WAL generation.
    present: HashMap<WalFecGroupId, WalFecGroupMeta>,
    /// Whether the sidecar did not exist or was empty (the first sync also
    /// syncs the parent directory).
    created: bool,
    /// Append handle holding this range's records, carried from the cache or
    /// opened by the first append. An unsynced tail lost to a crash is a
    /// truncated suffix, which the next catch-up replaces.
    output: Option<fs::File>,
    /// Bytes this range appended.
    appended: u64,
    /// When the map came from the cache: the file's identity and length as
    /// read under the guard at load. With the guard held, the length after
    /// this range is that length plus `appended`.
    loaded: Option<((u64, u64), u64)>,
    /// Earlier ranges whose records are not yet fsynced.
    unsynced_ranges: u32,
}

impl CommittedRangeSidecar {
    /// Caller holds the sidecar guard and has checked the WAL generation. An
    /// unusable suffix or retired generations are replaced atomically now,
    /// preserving the configuration header and every complete validated group,
    /// so later groups only append.
    fn load(
        range: &WalFecCommittedRange,
        cached: Option<CommittedRangeSidecarCache>,
    ) -> Result<Self> {
        let path = wal_fec_path_for_wal(&range.wal_path);
        if let Some(cached) = cached
            && cached.path == path
            && cached.salts == range.header.salts
            && let Some(sidecar) = Self::extend_cached(cached)?
        {
            return Ok(sidecar);
        }
        Self::load_full(range, path)
    }

    /// Reuse a cached group map if the sidecar only grew since it was taken,
    /// scanning just the appended records. `None` means reload the whole file.
    fn extend_cached(cached: CommittedRangeSidecarCache) -> Result<Option<Self>> {
        let metadata = match fs::metadata(&cached.path) {
            Ok(metadata) => metadata,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(err) => return Err(err.into()),
        };
        let len = metadata.len();
        if wal_fec_sidecar_identity(&metadata) != Some(cached.identity) || len < cached.len {
            return Ok(None);
        }
        let mut present = cached.present;
        if len > cached.len {
            let mut file = fs::File::open(&cached.path)?;
            file.seek(SeekFrom::Start(cached.len))?;
            let mut suffix = Vec::new();
            file.read_to_end(&mut suffix)?;
            let scan = scan_wal_fec_groups_from(&cached.path, &suffix, 0)?;
            // A torn append or another generation's records need the full
            // load, which rewrites the file around them.
            if scan.truncated_tail
                || scan.groups.iter().any(|group| {
                    (group.meta.wal_salt1, group.meta.wal_salt2)
                        != (cached.salts.salt1, cached.salts.salt2)
                })
            {
                return Ok(None);
            }
            present.extend(
                scan.groups
                    .into_iter()
                    .map(|group| (group.meta.group_id(), group.meta)),
            );
        }
        Ok(Some(Self {
            path: cached.path,
            salts: cached.salts,
            present,
            created: len == 0,
            // Same inode as the path, checked above under the guard.
            output: cached.output,
            appended: 0,
            loaded: Some((cached.identity, len)),
            unsynced_ranges: cached.unsynced_ranges,
        }))
    }

    fn load_full(range: &WalFecCommittedRange, path: PathBuf) -> Result<Self> {
        #[cfg(test)]
        tests::FULL_SIDECAR_LOADS.with(|loads| loads.set(loads.get() + 1));
        let bytes = match fs::read(&path) {
            Ok(bytes) => bytes,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => Vec::new(),
            Err(err) => return Err(err.into()),
        };
        let mut scan = scan_wal_fec_bytes(&path, &bytes)?;
        let before = scan.groups.len();
        scan.groups.retain(|existing| {
            (existing.meta.wal_salt1, existing.meta.wal_salt2)
                == (range.header.salts.salt1, range.header.salts.salt2)
        });
        if scan.truncated_tail || scan.groups.len() != before {
            let header_len = scan_offset_after_optional_pragma_header(&bytes)?;
            let permissions = fs::metadata(&path)?.permissions();
            replace_wal_fec_sidecar(&path, permissions, |output| {
                output.write_all(&bytes[..header_len])?;
                for existing in &scan.groups {
                    output.write_all(&encode_wal_fec_group(existing)?)?;
                }
                Ok(())
            })?;
            debug!(sidecar = %path.display(), truncated_tail = scan.truncated_tail,
                retired_groups = before - scan.groups.len(),
                "replaced unusable or retired WAL-FEC records using validated durable frames");
        }
        Ok(Self {
            path,
            salts: range.header.salts,
            present: scan
                .groups
                .into_iter()
                .map(|group| (group.meta.group_id(), group.meta))
                .collect(),
            created: bytes.is_empty(),
            output: None,
            appended: 0,
            loaded: None,
            unsynced_ranges: 0,
        })
    }

    /// The group map to carry to the next range, taken after
    /// [`Self::finish_range`] while the caller still holds the sidecar guard,
    /// so the recorded length is exactly the records this map describes.
    ///
    /// A map that came from the cache keeps its append descriptor, and its
    /// length is the one read at load plus this range's appends: nothing else
    /// writes the file while the guard is held. After a full load (which may
    /// have replaced the file) the identity and length are read from the path,
    /// and the descriptor is kept only if it is that file's.
    fn into_cache(self) -> Result<Option<CommittedRangeSidecarCache>> {
        if let Some((identity, len)) = self.loaded {
            let len = len
                .checked_add(self.appended)
                .ok_or(FrankenError::DatabaseFull)?;
            return Ok(Some(CommittedRangeSidecarCache {
                path: self.path,
                salts: self.salts,
                identity,
                len,
                present: self.present,
                unsynced_ranges: self.unsynced_ranges,
                output: self.output,
            }));
        }
        let metadata = match fs::metadata(&self.path) {
            Ok(metadata) => metadata,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(err) => return Err(err.into()),
        };
        let Some(identity) = wal_fec_sidecar_identity(&metadata) else {
            return Ok(None);
        };
        let output = match self.output {
            Some(output) if wal_fec_sidecar_identity(&output.metadata()?) == Some(identity) => {
                Some(output)
            }
            _ => None,
        };
        Ok(Some(CommittedRangeSidecarCache {
            path: self.path,
            salts: self.salts,
            identity,
            len: metadata.len(),
            present: self.present,
            unsynced_ranges: self.unsynced_ranges,
            output,
        }))
    }

    /// Whether an identical group is already durable. A group with the same
    /// id but a different identity is corruption.
    fn contains(&self, meta: &WalFecGroupMeta) -> Result<bool> {
        let Some(existing) = self.present.get(&meta.group_id()) else {
            return Ok(false);
        };
        if existing.source_page_xxh3_128 != meta.source_page_xxh3_128
            || existing.page_numbers != meta.page_numbers
            || existing.start_frame_no != meta.start_frame_no
        {
            return Err(FrankenError::WalCorrupt {
                detail: "conflicting WAL-FEC commit group identity".to_owned(),
            });
        }
        Ok(true)
    }

    fn append(&mut self, group: &WalFecGroupRecord) -> Result<()> {
        let record = encode_wal_fec_group(group)?;
        let output = match &mut self.output {
            Some(output) => output,
            output @ None => {
                let mut options = fs::OpenOptions::new();
                options.create(true).append(true);
                #[cfg(unix)]
                {
                    use std::os::unix::fs::OpenOptionsExt;
                    options.mode(0o600);
                }
                #[cfg(test)]
                tests::SIDECAR_APPEND_OPENS.with(|opens| opens.set(opens.get() + 1));
                output.insert(options.open(&self.path)?)
            }
        };
        output.write_all(&record)?;
        self.appended = self
            .appended
            .checked_add(u64::try_from(record.len()).map_err(|_| FrankenError::DatabaseFull)?)
            .ok_or(FrankenError::DatabaseFull)?;
        self.present
            .insert(group.meta.group_id(), group.meta.clone());
        Ok(())
    }

    /// End this range's appends, fsyncing them only periodically. The append
    /// descriptor stays open for [`Self::into_cache`].
    ///
    /// The sidecar is auxiliary to the WAL, which the commit already made
    /// durable. A crash that loses unsynced records leaves a truncated suffix,
    /// or a damaged record that a scan treats the same way, and catch-up
    /// regenerates those groups from the durable WAL frames. So records are
    /// fsynced when the file is first created (with its directory entry),
    /// every [`WAL_FEC_SIDECAR_SYNC_RANGES`] ranges, and when the worker
    /// exits ([`sync_wal_fec_sidecar_at_exit`]), not once per commit: that
    /// doubled the fsyncs of every `synchronous=FULL` commit (bd-wqmil).
    fn finish_range(&mut self) -> Result<()> {
        if self.appended == 0 {
            return Ok(());
        }
        let Some(output) = self.output.as_ref() else {
            return Ok(());
        };
        self.unsynced_ranges = self.unsynced_ranges.saturating_add(1);
        if self.created || self.unsynced_ranges >= WAL_FEC_SIDECAR_SYNC_RANGES {
            output.sync_data()?;
            if self.created {
                sync_wal_fec_parent(&self.path)?;
                self.created = false;
            }
            self.unsynced_ranges = 0;
        }
        Ok(())
    }
}

fn generate_wal_fec_repair_symbols_inner(
    meta: &WalFecGroupMeta,
    source_pages: &[Vec<u8>],
    cx: Option<&Cx>,
    cancel_flag: Option<&AtomicBool>,
    per_symbol_delay: Duration,
) -> Result<Option<Vec<SymbolRecord>>> {
    // The encoder panics beyond RaptorQ's source block limit.
    if meta.k_source > WAL_FEC_MAX_SOURCE_SYMBOLS {
        return Err(FrankenError::WalCorrupt {
            detail: format!(
                "k_source {} exceeds the RaptorQ source block limit {WAL_FEC_MAX_SOURCE_SYMBOLS}",
                meta.k_source
            ),
        });
    }
    validate_source_pages(meta, source_pages)?;
    let symbol_len = usize::try_from(meta.oti.t).map_err(|_| FrankenError::WalCorrupt {
        detail: format!("OTI symbol size {} does not fit in usize", meta.oti.t),
    })?;
    let r_repair = usize::try_from(meta.r_repair).map_err(|_| FrankenError::WalCorrupt {
        detail: format!("r_repair {} does not fit in usize", meta.r_repair),
    })?;

    let singular = || FrankenError::WalCorrupt {
        detail: "RaptorQ constraint matrix singular during encoding".to_owned(),
    };
    let repair_count = u32::try_from(r_repair).map_err(|_| FrankenError::WalCorrupt {
        detail: format!("r_repair {r_repair} does not fit in u32"),
    })?;
    let blocks = meta.source_blocks();
    let mut symbols = Vec::with_capacity(r_repair.saturating_mul(blocks.len()));

    // bd-mcpbv item 2: each source block is its own RaptorQ block, with its
    // own seed and `r_repair` repair symbols (local ESIs k_b..k_b + r). A
    // one-block group is block 0: seed, ESIs and bytes as before.
    for block in blocks {
        if let Some(cx) = cx
            && cx.checkpoint().is_err()
        {
            return Ok(None);
        }
        if let Some(flag) = cancel_flag
            && flag.load(Ordering::SeqCst)
        {
            return Ok(None);
        }
        let first = usize::try_from(block.first).map_err(|_| FrankenError::WalCorrupt {
            detail: format!("source block start {} does not fit in usize", block.first),
        })?;
        let k = usize::try_from(block.k).map_err(|_| FrankenError::WalCorrupt {
            detail: format!("source block k {} does not fit in usize", block.k),
        })?;
        let block_pages =
            source_pages
                .get(first..first + k)
                .ok_or_else(|| FrankenError::WalCorrupt {
                    detail: format!(
                        "source block {} ({}..{}) exceeds the group's {} pages",
                        block.sbn,
                        first,
                        first + k,
                        source_pages.len()
                    ),
                })?;
        // A deterministic block-level seed for the encoder from the group
        // metadata (object_id, salts, frame range, k, r) and the block number.
        let encoder_seed = derive_repair_seed(meta, block.sbn);
        let encoder = if k.saturating_mul(4) <= symbol_len {
            let esis = block.k..block.k.checked_add(repair_count).ok_or_else(|| {
                FrankenError::WalCorrupt {
                    detail: "repair symbol ESI overflow".to_owned(),
                }
            })?;
            WalFecRepairEncoder::Coefficients(
                cached_wal_fec_repair_coefficients(k, encoder_seed, esis).ok_or_else(singular)?,
            )
        } else {
            WalFecRepairEncoder::Intermediate(Box::new(
                WalFecIntermediateSymbols::solve(block_pages, symbol_len, encoder_seed)
                    .ok_or_else(singular)?,
            ))
        };

        for repair_index in 0..repair_count {
            if let Some(cx) = cx
                && cx.checkpoint().is_err()
            {
                return Ok(None);
            }
            if let Some(flag) = cancel_flag
                && flag.load(Ordering::SeqCst)
            {
                return Ok(None);
            }
            let local_esi =
                block
                    .k
                    .checked_add(repair_index)
                    .ok_or_else(|| FrankenError::WalCorrupt {
                        detail: "repair symbol ESI overflow".to_owned(),
                    })?;
            let payload = match &encoder {
                WalFecRepairEncoder::Intermediate(intermediate) => intermediate
                    .repair_symbol(local_esi, symbol_len)
                    .ok_or_else(|| FrankenError::WalCorrupt {
                        detail: format!("no RFC 6330 repair equation for ESI {local_esi}"),
                    })?,
                WalFecRepairEncoder::Coefficients(rows) => {
                    let row =
                        usize::try_from(repair_index).map_err(|_| FrankenError::WalCorrupt {
                            detail: format!("repair index {repair_index} does not fit in usize"),
                        })?;
                    let mut payload = vec![0_u8; symbol_len];
                    for (page, &coefficient) in block_pages.iter().zip(&rows[row]) {
                        if coefficient != 0 {
                            asupersync::raptorq::gf256::gf256_addmul_slice(
                                &mut payload,
                                page,
                                asupersync::raptorq::gf256::Gf256::new(coefficient),
                            );
                        }
                    }
                    payload
                }
            };

            if per_symbol_delay > Duration::ZERO {
                thread::sleep(per_symbol_delay);
            }

            symbols.push(SymbolRecord::new(
                meta.object_id,
                meta.oti,
                block.repair_esi(repair_index),
                payload,
                SymbolRecordFlags::empty(),
            ));
        }
    }

    Ok(Some(symbols))
}

/// How a group's repair symbols are computed. Both produce the bytes
/// asupersync's page-width `SystematicEncoder` would.
enum WalFecRepairEncoder {
    /// Intermediate symbols from the inactivation solver, for groups with
    /// many source pages.
    Intermediate(Box<WalFecIntermediateSymbols>),
    /// One row of GF(256) source-page coefficients per repair symbol.
    Coefficients(Vec<Vec<u8>>),
}

/// A group's RaptorQ intermediate symbols, solved by asupersync's
/// `InactivationDecoder` from the K source pages (bd-mcpbv item 2).
///
/// `SystematicEncoder::new` solves the constraint matrix by dense
/// elimination whose pivot search rescans every row and column at each step,
/// cubic in K: a 4,300-frame commit took 54 s in a release build, and close
/// waited for it. A systematic block's intermediate symbols are the unique
/// solution of that system, so the inactivation solver WAL-FEC recovery
/// already uses (`wal_fec_raptorq_decode`) yields the same symbols in about
/// linear time. Each repair symbol is then the sum over its RFC 6330
/// equation, the equation recovery decodes with: the bytes are the page-width
/// encoder's, which `test_coefficient_repair_symbols_match_systematic_encoder`
/// pins.
struct WalFecIntermediateSymbols {
    decoder: asupersync::raptorq::decoder::InactivationDecoder,
    intermediate: Vec<Vec<u8>>,
}

impl WalFecIntermediateSymbols {
    /// `None` when K is unsupported or the system is singular.
    fn solve(source_pages: &[Vec<u8>], symbol_len: usize, seed: u64) -> Option<Self> {
        let decoder = asupersync::raptorq::decoder::InactivationDecoder::try_new(
            source_pages.len(),
            symbol_len,
            seed,
        )
        .ok()?;
        let mut received = decoder.constraint_symbols();
        received.reserve(source_pages.len());
        for (esi, page) in source_pages.iter().enumerate() {
            received.push(asupersync::raptorq::decoder::ReceivedSymbol::source(
                u32::try_from(esi).ok()?,
                page.clone(),
            ));
        }
        let intermediate = decoder.decode(&received).ok()?.intermediate;
        Some(Self {
            decoder,
            intermediate,
        })
    }

    /// Repair symbol `esi`, or `None` when it has no RFC 6330 equation.
    fn repair_symbol(&self, esi: u32, symbol_len: usize) -> Option<Vec<u8>> {
        let (columns, coefficients) = self.decoder.repair_equation_rfc6330(esi)?;
        let mut payload = vec![0_u8; symbol_len];
        for (column, coefficient) in columns.into_iter().zip(coefficients) {
            asupersync::raptorq::gf256::gf256_addmul_slice(
                &mut payload,
                self.intermediate.get(column)?,
                coefficient,
            );
        }
        Some(payload)
    }
}

/// The coefficient of every source page in each repair symbol of `esis`.
///
/// The systematic encoder is linear in its source symbols for a fixed K and
/// seed: elimination pivots on the constraint matrix alone, and a repair
/// symbol is a sum of intermediate symbols. Encoding the K unit vectors of
/// length K (source `j` has byte `j` set to 1) therefore yields, as repair
/// symbol `esi`, the coefficient of each source page in that symbol. The solve
/// works on K-byte rows instead of page-width rows, so a commit of a few pages
/// costs a few microseconds of elimination instead of ~570 us (bd-wqmil). The
/// combination is exact over GF(256): the symbols are byte-identical to the
/// page-width encoder's, which `test_coefficient_repair_symbols_match_systematic_encoder`
/// pins. Returns `None` when the constraint matrix is singular.
fn wal_fec_repair_coefficients(
    k: usize,
    seed: u64,
    esis: std::ops::Range<u32>,
) -> Option<Vec<Vec<u8>>> {
    let unit_sources: Vec<Vec<u8>> = (0..k)
        .map(|j| {
            let mut unit = vec![0_u8; k];
            unit[j] = 1;
            unit
        })
        .collect();
    let encoder = asupersync::raptorq::systematic::SystematicEncoder::new(&unit_sources, k, seed)?;
    Some(esis.map(|esi| encoder.repair_symbol(esi)).collect())
}

/// Groups larger than this solve their coefficients every time: their rows
/// are K bytes each, and such a group is one transaction's many pages.
const WAL_FEC_COEFFICIENT_CACHE_MAX_K: usize = 64;

/// The most entries the coefficient cache keeps (64 group sizes times a few
/// repair counts fit many times over).
const WAL_FEC_COEFFICIENT_CACHE_MAX_ENTRIES: usize = 512;

/// Repair coefficients already solved, by (K, first ESI, end ESI), for K up
/// to [`WAL_FEC_COEFFICIENT_CACHE_MAX_K`].
///
/// RFC 6330's constraint matrix and the tuple of each repair symbol depend on
/// K and the ESI only, so the coefficient rows of one (K, ESI range) are the
/// same for every group of that shape. asupersync's `SystematicEncoder::new`
/// takes a seed and does not use it (0.6.2: `build_ldpc_rows`,
/// `build_hdpc_rows` and `build_lt_rows` all take `_seed`);
/// `test_cached_repair_coefficients_serve_groups_with_other_seeds` fails if
/// that changes. Without the cache every one-page commit at synchronous=FULL
/// re-solved its K-row system on the repair worker: about 103k of the
/// worker's 121k instructions per commit (bd-w4pr1.7, round 3 item 4).
static WAL_FEC_REPAIR_COEFFICIENTS: Mutex<WalFecCoefficientCache> = Mutex::new(BTreeMap::new());

/// A group shape: (K, first ESI, end ESI).
type WalFecCoefficientShape = (usize, u32, u32);

/// One coefficient row per repair symbol, by group shape.
type WalFecCoefficientCache = BTreeMap<WalFecCoefficientShape, Vec<Vec<u8>>>;

/// [`wal_fec_repair_coefficients`], served from
/// [`WAL_FEC_REPAIR_COEFFICIENTS`] when this shape was solved before.
fn cached_wal_fec_repair_coefficients(
    k: usize,
    seed: u64,
    esis: std::ops::Range<u32>,
) -> Option<Vec<Vec<u8>>> {
    if k > WAL_FEC_COEFFICIENT_CACHE_MAX_K {
        return wal_fec_repair_coefficients(k, seed, esis);
    }
    let key = (k, esis.start, esis.end);
    let cached = lock_unpoisoned(&WAL_FEC_REPAIR_COEFFICIENTS)
        .get(&key)
        .cloned();
    if cached.is_some() {
        return cached;
    }
    let rows = wal_fec_repair_coefficients(k, seed, esis)?;
    {
        let mut cache = lock_unpoisoned(&WAL_FEC_REPAIR_COEFFICIENTS);
        if cache.len() < WAL_FEC_COEFFICIENT_CACHE_MAX_ENTRIES {
            cache.insert(key, rows.clone());
        }
    }
    Some(rows)
}

fn validate_source_pages(meta: &WalFecGroupMeta, source_pages: &[Vec<u8>]) -> Result<()> {
    let expected_pages = usize::try_from(meta.k_source).map_err(|_| FrankenError::WalCorrupt {
        detail: format!("k_source {} does not fit in usize", meta.k_source),
    })?;
    if source_pages.len() != expected_pages {
        return Err(FrankenError::WalCorrupt {
            detail: format!(
                "source page count {} must equal k_source {}",
                source_pages.len(),
                meta.k_source
            ),
        });
    }
    let expected_len = usize::try_from(meta.page_size).map_err(|_| FrankenError::WalCorrupt {
        detail: format!("page_size {} does not fit in usize", meta.page_size),
    })?;

    for (index, page) in source_pages.iter().enumerate() {
        if page.len() != expected_len {
            return Err(FrankenError::WalCorrupt {
                detail: format!(
                    "source page {index} has length {}, expected {expected_len}",
                    page.len()
                ),
            });
        }
        let actual_hash = wal_fec_source_hash_xxh3_128(page);
        let expected_hash = meta.source_page_xxh3_128[index];
        if actual_hash != expected_hash {
            return Err(FrankenError::WalCorrupt {
                detail: format!("source page hash mismatch at index {index}"),
            });
        }
    }
    Ok(())
}

fn derive_repair_seed(meta: &WalFecGroupMeta, repair_index: u32) -> u64 {
    let mut seed_material = Vec::with_capacity(16 + (7 * size_of::<u32>()));
    seed_material.extend_from_slice(meta.object_id.as_bytes());
    seed_material.extend_from_slice(&meta.wal_salt1.to_le_bytes());
    seed_material.extend_from_slice(&meta.wal_salt2.to_le_bytes());
    seed_material.extend_from_slice(&meta.start_frame_no.to_le_bytes());
    seed_material.extend_from_slice(&meta.end_frame_no.to_le_bytes());
    seed_material.extend_from_slice(&meta.k_source.to_le_bytes());
    seed_material.extend_from_slice(&meta.r_repair.to_le_bytes());
    seed_material.extend_from_slice(&repair_index.to_le_bytes());
    xxh3_64(&seed_material)
}

fn update_max_pending(max_pending: &AtomicUsize, candidate: usize) {
    let mut observed = max_pending.load(Ordering::SeqCst);
    while candidate > observed {
        match max_pending.compare_exchange(observed, candidate, Ordering::SeqCst, Ordering::SeqCst)
        {
            Ok(_) => break,
            Err(new_observed) => observed = new_observed,
        }
    }
}

/// Build source hashes for `K` WAL payload pages.
#[must_use]
pub fn build_source_page_hashes(page_payloads: &[Vec<u8>]) -> Vec<Xxh3Checksum128> {
    page_payloads
        .iter()
        .map(|page| wal_fec_source_hash_xxh3_128(page))
        .collect()
}

/// RFC 6330 RaptorQ decode function for WAL-FEC recovery.
///
/// Accepts the group metadata and a slice of `(esi, symbol_data)` pairs
/// (source symbols with ESI < K and repair symbols with ESI >= K).
/// Returns `K` recovered source pages on success.
///
/// This function is the companion decoder for the `SystematicEncoder`-based
/// encoding in `generate_wal_fec_repair_symbols_inner` and is intended as
/// the `decode` closure for [`recover_wal_fec_group_with_decoder`].
pub fn wal_fec_raptorq_decode(
    meta: &WalFecGroupMeta,
    symbols: &[(u32, Vec<u8>)],
) -> Result<Vec<Vec<u8>>> {
    let symbol_size = usize::try_from(meta.oti.t).map_err(|_| FrankenError::WalCorrupt {
        detail: format!("OTI symbol size {} does not fit in usize", meta.oti.t),
    })?;
    // bd-mcpbv item 2: each source block is its own RaptorQ block, decoded
    // with its own K and seed from the symbols whose packed ESI names it. A
    // one-block group is the whole group, with block-local ESIs equal to the
    // ESIs, as before.
    let mut pages = Vec::new();
    for block in meta.source_blocks() {
        let block_symbols: Vec<(u32, &[u8])> = symbols
            .iter()
            .filter_map(|(esi, data)| {
                let (sbn, local_esi) = wal_fec_unpack_esi(*esi);
                (sbn == block.sbn).then_some((local_esi, data.as_slice()))
            })
            .collect();
        pages.extend(wal_fec_raptorq_decode_block(
            usize::try_from(block.k).map_err(|_| FrankenError::WalCorrupt {
                detail: format!("source block k {} does not fit in usize", block.k),
            })?,
            symbol_size,
            // Must use the same seed as the encoder.
            derive_repair_seed(meta, block.sbn),
            &block_symbols,
        )?);
    }
    Ok(pages)
}

/// Decode one RaptorQ source block of `k` symbols from `(local ESI, data)`.
fn wal_fec_raptorq_decode_block(
    k: usize,
    symbol_size: usize,
    encoder_seed: u64,
    symbols: &[(u32, &[u8])],
) -> Result<Vec<Vec<u8>>> {
    // `new` panics on an unsupported K; sidecar metadata is untrusted input.
    let decoder =
        asupersync::raptorq::decoder::InactivationDecoder::try_new(k, symbol_size, encoder_seed)
            .map_err(|error| FrankenError::WalCorrupt {
                detail: format!("unsupported WAL-FEC source block: {error:?}"),
            })?;

    // Start with constraint symbols (LDPC + HDPC with zero data).
    let mut received = decoder.constraint_symbols();
    let repair_padding_delta = {
        let params = decoder.params();
        params
            .k_prime
            .checked_sub(params.k)
            .and_then(|delta| u32::try_from(delta).ok())
            .ok_or_else(|| FrankenError::WalCorrupt {
                detail: format!(
                    "invalid RaptorQ padding domain: K={} K'={}",
                    params.k, params.k_prime
                ),
            })?
    };

    // Convert caller-provided (esi, data) pairs into ReceivedSymbol entries.
    for &(esi, data) in symbols {
        let esi_usize = esi as usize;
        if esi_usize < k {
            received.push(asupersync::raptorq::decoder::ReceivedSymbol::source(
                esi,
                data.to_vec(),
            ));
        } else {
            esi.checked_add(repair_padding_delta)
                .ok_or_else(|| FrankenError::WalCorrupt {
                    detail: format!("invalid RaptorQ repair ESI {esi}: overflow"),
                })?;
            let (cols, coefs) = decoder
                .repair_equation_rfc6330(esi)
                .into_wal_fec_result(esi)?;
            received.push(asupersync::raptorq::decoder::ReceivedSymbol::repair(
                esi,
                cols,
                coefs,
                data.to_vec(),
            ));
        }
    }

    let result = decoder
        .decode(&received)
        .map_err(|err| FrankenError::WalCorrupt {
            detail: format!("RaptorQ decode failed: {err:?}"),
        })?;

    if result.source.len() != k {
        return Err(FrankenError::WalCorrupt {
            detail: format!(
                "RaptorQ decode returned {} source symbols, expected {k}",
                result.source.len()
            ),
        });
    }

    debug!(
        k_source = k,
        peeled = result.stats.peeled,
        inactivated = result.stats.inactivated,
        gauss_ops = result.stats.gauss_ops,
        "wal-fec RaptorQ decode succeeded"
    );

    Ok(result.source)
}

/// Resolve sidecar path from WAL path.
#[must_use]
pub fn wal_fec_path_for_wal(wal_path: &Path) -> PathBuf {
    let mut sidecar_name = wal_path.as_os_str().to_os_string();
    let wal_name = wal_path.as_os_str().as_encoded_bytes();
    if wal_name.ends_with(b"-wal") || wal_name.ends_with(b".wal") {
        sidecar_name.push("-fec");
    } else {
        sidecar_name.push(".wal-fec");
    }
    PathBuf::from(sidecar_name)
}

/// Read persistent `PRAGMA raptorq_repair_symbols` from `.wal-fec` header.
///
/// Returns [`DEFAULT_RAPTORQ_REPAIR_SYMBOLS`] when the sidecar is missing or
/// still in legacy format without a config header.
pub fn read_wal_fec_raptorq_repair_symbols(sidecar_path: &Path) -> Result<u8> {
    let file = match fs::File::open(sidecar_path) {
        Ok(file) => file,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            return Ok(DEFAULT_RAPTORQ_REPAIR_SYMBOLS);
        }
        Err(err) => return Err(err.into()),
    };
    let Some(header) = WalFecPragmaHeader::read_from(file)? else {
        return Ok(DEFAULT_RAPTORQ_REPAIR_SYMBOLS);
    };

    debug!(
        sidecar = %sidecar_path.display(),
        raptorq_repair_symbols = header.raptorq_repair_symbols,
        "loaded wal-fec repair symbol setting from sidecar header"
    );
    Ok(header.raptorq_repair_symbols)
}

/// Coordinate sidecar mutations across processes without waiting for a lock.
///
/// The companion inode stays stable while header migration replaces the
/// sidecar. Acquire this guard BEFORE opening that replaceable file, and never
/// unlink the companion during checkpoint/reset. The guard covers FEC metadata
/// and symbol persistence only; it must never guard primary WAL commits.
fn try_lock_wal_fec_sidecar(sidecar_path: &Path) -> Result<WalFecSidecarGuard> {
    let mut lock_path = sidecar_path.as_os_str().to_os_string();
    lock_path.push(".lock");
    let file = fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(Path::new(&lock_path))?;
    match file.try_lock() {
        Ok(()) => Ok(WalFecSidecarGuard(file)),
        Err(fs::TryLockError::WouldBlock) => Err(FrankenError::Busy),
        Err(fs::TryLockError::Error(err)) => Err(err.into()),
    }
}

/// The sidecar mutation lock, released when dropped.
struct WalFecSidecarGuard(fs::File);

impl Drop for WalFecSidecarGuard {
    fn drop(&mut self) {
        // Closing the descriptor releases the lock only once every copy of it
        // is closed. A child that another thread forks holds a copy until its
        // exec, so without this unlock the next mutation of the same sidecar,
        // microseconds later, could still find it locked and report Busy.
        let _ = self.0.unlock();
    }
}

fn create_wal_fec_temporary(sidecar_path: &Path) -> Result<(PathBuf, fs::File)> {
    static NEXT_TEMPORARY_ID: AtomicUsize = AtomicUsize::new(0);
    for _ in 0..16 {
        let mut temp_path = sidecar_path.as_os_str().to_os_string();
        temp_path.push(format!(
            ".tmp.{}.{}",
            std::process::id(),
            NEXT_TEMPORARY_ID.fetch_add(1, Ordering::Relaxed)
        ));
        let temp_path = PathBuf::from(temp_path);
        let mut options = fs::OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        match options.open(&temp_path) {
            Ok(file) => return Ok((temp_path, file)),
            Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => {}
            Err(err) => return Err(err.into()),
        }
    }
    Err(std::io::Error::new(
        std::io::ErrorKind::AlreadyExists,
        "could not create a unique wal-fec temporary file",
    )
    .into())
}

fn sync_wal_fec_parent(sidecar_path: &Path) -> Result<()> {
    #[cfg(feature = "native")]
    {
        fsqlite_vfs::host_fs::sync_parent_directory(sidecar_path)?;
    }
    #[cfg(all(not(feature = "native"), unix))]
    {
        let parent = sidecar_path
            .parent()
            .filter(|path| !path.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        fs::File::open(parent)?.sync_all()?;
    }
    #[cfg(all(not(feature = "native"), not(unix)))]
    let _ = sidecar_path;
    Ok(())
}

/// Caller must hold the stable sidecar mutation guard through replacement.
fn replace_wal_fec_sidecar(
    sidecar_path: &Path,
    permissions: fs::Permissions,
    write: impl FnOnce(&mut std::io::BufWriter<fs::File>) -> Result<()>,
) -> Result<()> {
    let (temp_path, temp_file) = create_wal_fec_temporary(sidecar_path)?;
    let result = (|| -> Result<()> {
        let mut temp_file = std::io::BufWriter::new(temp_file);
        write(&mut temp_file)?;
        let inner = temp_file.into_inner().map_err(|err| err.into_error())?;
        inner.set_permissions(permissions)?;
        inner.sync_all()?;
        drop(inner);
        fs::rename(&temp_path, sidecar_path)?;
        sync_wal_fec_parent(sidecar_path)
    })();
    if let Err(err) = &result {
        warn!(temporary = %temp_path.display(), error = %err,
            "wal-fec replacement failed; any temporary bytes are retained");
    }
    result
}

/// Persist `PRAGMA raptorq_repair_symbols` in a checksummed `.wal-fec` header.
///
/// Existing sidecar group data is preserved exactly after the header region.
/// Returns [`FrankenError::Busy`] if another sidecar mutation is in progress.
pub fn persist_wal_fec_raptorq_repair_symbols(sidecar_path: &Path, value: u8) -> Result<()> {
    use std::io::{Seek, SeekFrom};

    if let Some(parent) = sidecar_path.parent()
        && !parent.as_os_str().is_empty()
    {
        fs::create_dir_all(parent)?;
    }
    let _sidecar_guard = try_lock_wal_fec_sidecar(sidecar_path)?;
    if !sidecar_path.exists() {
        let header = WalFecPragmaHeader::new(value);
        // Use create_new (O_EXCL) to atomically create the file, avoiding a
        // TOCTOU race where another process could create the sidecar between
        // our exists() check and the write.
        match fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(sidecar_path)
        {
            Ok(mut file) => {
                file.write_all(&header.to_bytes())?;
                file.sync_all()?;
                sync_wal_fec_parent(sidecar_path)?;
                info!(
                    sidecar = %sidecar_path.display(),
                    raptorq_repair_symbols = value,
                    "persisted wal-fec repair symbol setting (new file)"
                );
                return Ok(());
            }
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
                // Another process created the sidecar first — fall through
                // to the read-modify-write path below.
            }
            Err(e) => return Err(e.into()),
        }
    }

    let mut file = fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(sidecar_path)?;

    let has_header = WalFecPragmaHeader::read_from(&mut file)?.is_some();
    let header = WalFecPragmaHeader::new(value);

    file.seek(SeekFrom::Start(0))?;
    if has_header {
        file.write_all(&header.to_bytes())?;
        file.sync_all()?;
    } else {
        let permissions = file.metadata()?.permissions();
        replace_wal_fec_sidecar(sidecar_path, permissions, move |output| {
            output.write_all(&header.to_bytes())?;
            std::io::copy(&mut file, output)?;
            Ok(())
        })?;
    }

    info!(
        sidecar = %sidecar_path.display(),
        raptorq_repair_symbols = value,
        "persisted wal-fec repair symbol setting"
    );
    Ok(())
}

/// Ensure WAL file and `.wal-fec` sidecar both exist.
pub fn ensure_wal_with_fec_sidecar(wal_path: &Path) -> Result<PathBuf> {
    fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(wal_path)?;
    let sidecar_path = wal_fec_path_for_wal(wal_path);
    fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(&sidecar_path)?;
    Ok(sidecar_path)
}

/// Append a complete group (meta + repair symbols) to a sidecar file.
///
/// Returns [`FrankenError::Busy`] if another sidecar mutation is in progress.
pub fn append_wal_fec_group(sidecar_path: &Path, group: &WalFecGroupRecord) -> Result<()> {
    let record = encode_wal_fec_group(group)?;
    let group_id = group.meta.group_id();
    trace!(
        group_id = %group_id,
        k_source = group.meta.k_source,
        r_repair = group.meta.r_repair,
        "appending wal-fec group"
    );

    // bd-xv5cm M4: frame the ENTIRE group (metadata + every repair symbol) into
    // one buffer, then append it with a SINGLE `write_all`, instead of N+1
    // separate framed writes. A crash or I/O error partway through the old
    // multi-write append left a half-written group in the sidecar; a later
    // successful append then framed AFTER it, so scan misread the partial group's
    // tail as the next group's metadata and poisoned every following group. A
    // single buffered append reduces partial-record boundaries. It is not an
    // atomic-write guarantee: an I/O failure can still leave a truncated tail.
    let _sidecar_guard = try_lock_wal_fec_sidecar(sidecar_path)?;
    let mut file = fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(sidecar_path)?;
    file.write_all(&record)?;
    file.sync_data()?;
    trace!(
        group_id = %group_id,
        sidecar = %sidecar_path.display(),
        repair_symbols = group.repair_symbols.len(),
        "wal-fec group appended"
    );
    Ok(())
}

/// Parse one sidecar repair symbol. WAL-FEC never authenticates its symbols
/// (they are written with an all-zero `auth_tag`), and `frame_xxh3` does not
/// cover the tag, so a nonzero tag is damage the hash cannot see: reject it
/// like any other corrupt record.
fn parse_wal_fec_repair_symbol(bytes: &[u8]) -> std::result::Result<SymbolRecord, String> {
    let symbol = SymbolRecord::from_bytes(bytes).map_err(|err| err.to_string())?;
    if symbol.auth_tag != [0; 16] {
        return Err("nonzero auth tag on an unauthenticated WAL-FEC repair symbol".to_owned());
    }
    Ok(symbol)
}

fn encode_wal_fec_group(group: &WalFecGroupRecord) -> Result<Vec<u8>> {
    group.validate_layout()?;
    let mut record = Vec::new();
    push_length_prefixed(&mut record, &group.meta.to_record_bytes(), "group metadata")?;
    for symbol in &group.repair_symbols {
        push_length_prefixed(&mut record, &symbol.to_bytes(), "repair symbol")?;
    }
    Ok(record)
}

/// Reclaim groups durably backfilled from the specified WAL generation.
///
/// Other generations and groups extending beyond `backfilled_through` are
/// preserved. A reset caller can pass `u32::MAX` for its retired generation.
/// Returns the number of reclaimed groups. A missing sidecar is a no-op;
/// contention or corruption refuses the rewrite without discarding any bytes.
/// The caller remains responsible for excluding late jobs for retired WALs.
pub fn reclaim_wal_fec_groups(
    sidecar_path: &Path,
    checkpoint_salts: WalSalts,
    backfilled_through: u32,
) -> Result<usize> {
    match fs::metadata(sidecar_path) {
        Ok(_) => {}
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(0),
        Err(err) => return Err(err.into()),
    }
    let _sidecar_guard = try_lock_wal_fec_sidecar(sidecar_path)?;
    let bytes = fs::read(sidecar_path)?;
    let header_len = scan_offset_after_optional_pragma_header(&bytes)?;
    let mut scan = scan_wal_fec_bytes(sidecar_path, &bytes)?;
    if scan.truncated_tail {
        return Err(FrankenError::WalCorrupt {
            detail: "refusing to reclaim a wal-fec sidecar with an unvalidated tail".to_owned(),
        });
    }
    let before = scan.groups.len();
    scan.groups.retain(|group| {
        group.meta.wal_salt1 != checkpoint_salts.salt1
            || group.meta.wal_salt2 != checkpoint_salts.salt2
            || group.meta.end_frame_no > backfilled_through
    });
    let reclaimed = before - scan.groups.len();
    if reclaimed == 0 {
        return Ok(0);
    }
    let permissions = fs::metadata(sidecar_path)?.permissions();
    replace_wal_fec_sidecar(sidecar_path, permissions, |output| {
        output.write_all(&bytes[..header_len])?;
        for group in &scan.groups {
            output.write_all(&encode_wal_fec_group(group)?)?;
        }
        Ok(())
    })?;
    Ok(reclaimed)
}

/// Scan a sidecar file and parse all fully-written groups.
///
/// On truncated tail (e.g. crash during append), returns `truncated_tail=true`
/// and only fully-validated preceding groups.
pub fn scan_wal_fec(sidecar_path: &Path) -> Result<WalFecScanResult> {
    if !sidecar_path.exists() {
        return Ok(WalFecScanResult::default());
    }
    let bytes = fs::read(sidecar_path)?;
    scan_wal_fec_bytes(sidecar_path, &bytes)
}

fn scan_wal_fec_bytes(sidecar_path: &Path, bytes: &[u8]) -> Result<WalFecScanResult> {
    let cursor = scan_offset_after_optional_pragma_header(bytes)?;
    scan_wal_fec_groups_from(sidecar_path, bytes, cursor)
}

/// Parse the group records in `bytes[cursor..]`. Group records carry no
/// header, so this also scans a suffix appended after an already-known prefix.
fn scan_wal_fec_groups_from(
    sidecar_path: &Path,
    bytes: &[u8],
    mut cursor: usize,
) -> Result<WalFecScanResult> {
    let mut groups = Vec::new();
    let mut truncated_tail = false;

    while cursor < bytes.len() {
        let Some(meta_bytes) = read_length_prefixed(bytes, &mut cursor)? else {
            truncated_tail = true;
            warn!(
                sidecar = %sidecar_path.display(),
                cursor,
                "truncated wal-fec metadata tail detected"
            );
            break;
        };
        let meta = match WalFecGroupMeta::from_record_bytes(meta_bytes) {
            Ok(meta) => meta,
            Err(err) => {
                // bd-xv5cm M4: a misframed / corrupt group-metadata record must
                // NOT poison the whole scan. Stop here and return the groups
                // parsed so far — the corrupt bytes and everything after them are
                // unusable, exactly like a truncated tail.
                truncated_tail = true;
                warn!(
                    sidecar = %sidecar_path.display(),
                    cursor,
                    error = %err,
                    "corrupt wal-fec group metadata — stopping scan, retaining preceding groups"
                );
                break;
            }
        };
        // r_repair per source block (bd-mcpbv item 2).
        let r_repair_usize =
            usize::try_from(meta.repair_symbol_count()).map_err(|_| FrankenError::WalCorrupt {
                detail: format!(
                    "repair symbol count {} does not fit in usize",
                    meta.repair_symbol_count()
                ),
            })?;

        // Guard against a corrupt (maliciously large) r_repair before allocating.
        // Each repair symbol needs at least 4 bytes for its length prefix; if the
        // remaining buffer cannot hold them the metadata is corrupt — treat it as
        // a corrupt tail (bd-xv5cm M4) rather than poisoning the whole scan.
        if bytes.len().saturating_sub(cursor) < r_repair_usize.saturating_mul(4) {
            truncated_tail = true;
            warn!(
                sidecar = %sidecar_path.display(),
                group_id = %meta.group_id(),
                r_repair = meta.r_repair,
                "wal-fec r_repair exceeds remaining buffer — stopping scan, retaining preceding groups"
            );
            break;
        }

        let mut repair_symbols = Vec::with_capacity(r_repair_usize);

        for _ in 0..meta.repair_symbol_count() {
            let Some(symbol_bytes) = read_length_prefixed(bytes, &mut cursor)? else {
                truncated_tail = true;
                warn!(
                    sidecar = %sidecar_path.display(),
                    group_id = %meta.group_id(),
                    cursor,
                    "truncated wal-fec repair-symbol tail detected"
                );
                break;
            };
            let symbol = match parse_wal_fec_repair_symbol(symbol_bytes) {
                Ok(symbol) => symbol,
                Err(err) => {
                    // bd-xv5cm M4: a corrupt repair symbol truncates the usable
                    // tail — retain the preceding groups instead of erroring the
                    // whole scan.
                    truncated_tail = true;
                    warn!(
                        sidecar = %sidecar_path.display(),
                        group_id = %meta.group_id(),
                        error = %err,
                        "corrupt wal-fec repair symbol — stopping scan, retaining preceding groups"
                    );
                    break;
                }
            };
            repair_symbols.push(symbol);
        }

        if truncated_tail {
            break;
        }
        match WalFecGroupRecord::new(meta, repair_symbols) {
            Ok(group) => groups.push(group),
            Err(err) => {
                truncated_tail = true;
                warn!(
                    sidecar = %sidecar_path.display(),
                    cursor,
                    error = %err,
                    "inconsistent wal-fec group layout — stopping scan, retaining preceding groups"
                );
                break;
            }
        }
    }

    Ok(WalFecScanResult {
        groups,
        truncated_tail,
    })
}

/// Find one group by `(wal_salt1, wal_salt2, end_frame_no)`.
pub fn find_wal_fec_group(
    sidecar_path: &Path,
    group_id: WalFecGroupId,
) -> Result<Option<WalFecGroupRecord>> {
    let scan = scan_wal_fec(sidecar_path)?;
    Ok(scan
        .groups
        .into_iter()
        .find(|group| group.meta.group_id() == group_id))
}

const BD_1HI_11_BEAD_ID: &str = "bd-1hi.11";

#[derive(Debug, Clone, PartialEq, Eq)]
struct WalFecRecoveryGroupRecord {
    meta: WalFecGroupMeta,
    repair_symbols: Vec<SymbolRecord>,
    corruption_observations: u32,
}

/// Locate the commit group containing the first checksum-mismatching frame.
#[must_use]
pub fn identify_damaged_commit_group(
    groups: &[WalFecGroupRecord],
    wal_salts: WalSalts,
    damaged_frame_no: u32,
) -> Option<WalFecGroupId> {
    groups
        .iter()
        .find(|group| {
            let meta = &group.meta;
            meta.wal_salt1 == wal_salts.salt1
                && meta.wal_salt2 == wal_salts.salt2
                && meta.start_frame_no <= damaged_frame_no
                && damaged_frame_no <= meta.end_frame_no
        })
        .map(|group| group.meta.group_id())
}

/// Recover one WAL-FEC commit group with caller-provided decode logic.
///
/// This implements the §3.4.1 compatibility-mode recovery flow:
/// 1. locate group metadata by `(wal_salt1, wal_salt2, end_frame_no)`;
/// 2. validate source payloads from `.wal` (independent xxh3 at/after chain break);
/// 3. collect valid repair symbols from `.wal-fec`;
/// 4. decode if at least `K` symbols are available;
/// 5. otherwise fall back to SQLite-compatible truncation.
pub fn recover_wal_fec_group_with_decoder<F>(
    sidecar_path: &Path,
    group_id: WalFecGroupId,
    wal_salts: WalSalts,
    first_checksum_mismatch_frame_no: u32,
    wal_frames: &[WalFrameCandidate],
    mut decode: F,
) -> Result<WalFecRecoveryOutcome>
where
    F: FnMut(&WalFecGroupMeta, &[(u32, Vec<u8>)]) -> Result<Vec<Vec<u8>>>,
{
    let groups = match scan_wal_fec_for_recovery(sidecar_path) {
        Ok(groups) => groups,
        Err(err) => {
            warn!(
                bead_id = BD_1HI_11_BEAD_ID,
                group_id = %group_id,
                sidecar = %sidecar_path.display(),
                error = %err,
                "wal-fec sidecar unreadable; falling back to sqlite-compatible truncation"
            );
            return Ok(truncate_outcome(
                group_id,
                first_checksum_mismatch_frame_no,
                WalFecRecoveryFallbackReason::SidecarUnreadable,
                RecoveryProofStats::new(0),
            ));
        }
    };

    let Some(group) = groups
        .into_iter()
        .find(|group| group.meta.group_id() == group_id)
    else {
        warn!(
            bead_id = BD_1HI_11_BEAD_ID,
            group_id = %group_id,
            sidecar = %sidecar_path.display(),
            "wal-fec group metadata missing; falling back to sqlite-compatible truncation"
        );
        return Ok(truncate_outcome(
            group_id,
            first_checksum_mismatch_frame_no,
            WalFecRecoveryFallbackReason::MissingSidecarGroup,
            RecoveryProofStats::new(0),
        ));
    };

    if group.meta.verify_salt_binding(wal_salts).is_err() {
        warn!(
            bead_id = BD_1HI_11_BEAD_ID,
            group_id = %group_id,
            "wal-fec group salt mismatch; rejecting sidecar group and truncating"
        );
        // W5 (bd-kyba9): the mismatching group is from a different WAL
        // generation, so its `start_frame_no` is meaningless for this WAL and
        // could sit AFTER the observed chain break — retaining corrupt frames.
        // Truncate at the earlier of the two so no post-break frame survives.
        return Ok(truncate_outcome(
            group_id,
            group
                .meta
                .start_frame_no
                .min(first_checksum_mismatch_frame_no),
            WalFecRecoveryFallbackReason::SaltMismatch,
            RecoveryProofStats::new(group.meta.k_source),
        ));
    }

    recover_wal_fec_group_record_with_decoder(
        &group,
        first_checksum_mismatch_frame_no,
        wal_frames,
        &mut decode,
    )
}

/// Config-aware WAL-FEC recovery that produces a [`WalFecRecoveryLog`].
///
/// When `config.recovery_enabled` is `false`, immediately returns
/// `TruncateBeforeGroup` (simulating C SQLite behaviour) and a log entry
/// recording the skip.
///
/// When enabled, delegates to [`recover_wal_fec_group_with_decoder`] and
/// converts the resulting [`WalFecDecodeProof`] into a structured log.
pub fn recover_wal_fec_group_with_config<F>(
    sidecar_path: &Path,
    group_id: WalFecGroupId,
    wal_salts: WalSalts,
    first_checksum_mismatch_frame_no: u32,
    wal_frames: &[WalFrameCandidate],
    config: &WalFecRecoveryConfig,
    decode: F,
) -> Result<(WalFecRecoveryOutcome, WalFecRecoveryLog)>
where
    F: FnMut(&WalFecGroupMeta, &[(u32, Vec<u8>)]) -> Result<Vec<Vec<u8>>>,
{
    let span = tracing::span!(
        tracing::Level::WARN,
        "wal_raptorq",
        segment_id = group_id.end_frame_no,
        corruption_detected = tracing::field::Empty,
        symbols_used_for_repair = tracing::field::Empty,
        repair_success = tracing::field::Empty,
        repair_duration_us = tracing::field::Empty,
    );
    let _guard = span.enter();

    if !config.recovery_enabled {
        info!(
            bead_id = BD_1W6K_25_BEAD_ID,
            group_id = %group_id,
            "wal-fec recovery disabled; falling back to sqlite-compatible truncation"
        );
        span.record("corruption_detected", false);
        span.record("symbols_used_for_repair", 0_u32);
        span.record("repair_success", false);
        span.record("repair_duration_us", 0_u64);
        let outcome = truncate_outcome(
            group_id,
            first_checksum_mismatch_frame_no,
            WalFecRecoveryFallbackReason::RecoveryDisabled,
            RecoveryProofStats::new(0),
        );
        let log = WalFecRecoveryLog {
            group_id,
            recovery_enabled: false,
            outcome_is_recovered: false,
            fallback_reason: Some(WalFecRecoveryFallbackReason::RecoveryDisabled),
            validated_source_symbols: 0,
            validated_repair_symbols: 0,
            required_symbols: 0,
            available_symbols: 0,
            recovered_frame_nos: Vec::new(),
            corruption_observations: 0,
            decode_attempted: false,
            decode_succeeded: false,
        };
        record_raptorq_recovery_log(&log, Duration::ZERO);
        return Ok((outcome, log));
    }

    let started = Instant::now();
    let outcome = recover_wal_fec_group_with_decoder(
        sidecar_path,
        group_id,
        wal_salts,
        first_checksum_mismatch_frame_no,
        wal_frames,
        decode,
    )?;

    let log = recovery_log_from_outcome(group_id, &outcome, true);
    let elapsed = started.elapsed();
    let duration_us = crate::metrics::duration_us_saturating(elapsed);
    let repair_attempt = repair_attempt_for_log(&log);
    let reason_code = recovery_reason_code_for_log(&log);
    let outcome_code = recovery_outcome_code(&log);
    let symbol_state = symbol_state_for_log(&log);

    span.record("corruption_detected", log.corruption_observations > 0);
    span.record(
        "symbols_used_for_repair",
        log.available_symbols.min(log.required_symbols),
    );
    span.record("repair_success", log.outcome_is_recovered);
    span.record("repair_duration_us", duration_us);
    info!(
        bead_id = BD_1W6K_25_BEAD_ID,
        group_id = %group_id,
        repair_attempt,
        symbol_state = %symbol_state,
        reason_code,
        outcome = outcome_code,
        "wal-fec recovery decision"
    );

    // Thread the byte-derived content witness from the decode proof into the
    // evidence ledger so the card reflects real page bytes (bd-kyba9 W3).
    let content_witness = match &outcome {
        WalFecRecoveryOutcome::Recovered(group) => group.decode_proof.content_witness,
        WalFecRecoveryOutcome::TruncateBeforeGroup { decode_proof, .. } => {
            decode_proof.content_witness
        }
    };
    record_raptorq_recovery_log_with_witness(&log, content_witness, elapsed);
    if repair_attempt {
        crate::metrics::GLOBAL_WAL_FEC_REPAIR_METRICS
            .record_repair(log.outcome_is_recovered, duration_us);
    }
    Ok((outcome, log))
}

/// Extract a [`WalFecRecoveryLog`] from a completed recovery outcome.
#[must_use]
pub fn recovery_log_from_outcome(
    group_id: WalFecGroupId,
    outcome: &WalFecRecoveryOutcome,
    recovery_enabled: bool,
) -> WalFecRecoveryLog {
    match outcome {
        WalFecRecoveryOutcome::Recovered(group) => WalFecRecoveryLog {
            group_id,
            recovery_enabled,
            outcome_is_recovered: true,
            fallback_reason: None,
            validated_source_symbols: group.decode_proof.validated_source_symbols,
            validated_repair_symbols: group.decode_proof.validated_repair_symbols,
            required_symbols: group.decode_proof.required_symbols,
            available_symbols: group.decode_proof.available_symbols,
            recovered_frame_nos: group.decode_proof.recovered_frame_nos.clone(),
            corruption_observations: group.decode_proof.corruption_observations,
            decode_attempted: group.decode_proof.decode_attempted,
            decode_succeeded: group.decode_proof.decode_succeeded,
        },
        WalFecRecoveryOutcome::TruncateBeforeGroup { decode_proof, .. } => WalFecRecoveryLog {
            group_id,
            recovery_enabled,
            outcome_is_recovered: false,
            fallback_reason: decode_proof.fallback_reason,
            validated_source_symbols: decode_proof.validated_source_symbols,
            validated_repair_symbols: decode_proof.validated_repair_symbols,
            required_symbols: decode_proof.required_symbols,
            available_symbols: decode_proof.available_symbols,
            recovered_frame_nos: decode_proof.recovered_frame_nos.clone(),
            corruption_observations: decode_proof.corruption_observations,
            decode_attempted: decode_proof.decode_attempted,
            decode_succeeded: decode_proof.decode_succeeded,
        },
    }
}

const BD_1W6K_25_BEAD_ID: &str = "bd-1w6k.2.5";

fn recover_wal_fec_group_record_with_decoder<F>(
    group: &WalFecRecoveryGroupRecord,
    first_checksum_mismatch_frame_no: u32,
    wal_frames: &[WalFrameCandidate],
    decode: &mut F,
) -> Result<WalFecRecoveryOutcome>
where
    F: FnMut(&WalFecGroupMeta, &[(u32, Vec<u8>)]) -> Result<Vec<Vec<u8>>>,
{
    let meta = &group.meta;
    let group_id = meta.group_id();
    let k_required = usize::try_from(meta.k_source).map_err(|_| FrankenError::WalCorrupt {
        detail: format!("k_source {} does not fit in usize", meta.k_source),
    })?;
    let page_len = usize::try_from(meta.page_size).map_err(|_| FrankenError::WalCorrupt {
        detail: format!("page_size {} does not fit in usize", meta.page_size),
    })?;

    let frame_payload_by_no = build_frame_payload_map(wal_frames);
    let mut source_collection = collect_valid_source_symbols(
        meta,
        group_id,
        first_checksum_mismatch_frame_no,
        page_len,
        &frame_payload_by_no,
        k_required,
    )?;
    let (repair_symbols, validated_repair_symbols, rejected_repair_symbols) =
        collect_valid_repair_symbols(meta, group_id, &group.repair_symbols);
    source_collection.available_symbols.extend(repair_symbols);
    source_collection
        .available_symbols
        .sort_unstable_by_key(|(esi, _)| *esi);

    let mut stats = build_recovery_proof_stats(
        meta.k_source,
        &source_collection,
        validated_repair_symbols,
        rejected_repair_symbols,
        group.corruption_observations,
    );

    if source_collection.available_symbols.len() < k_required {
        error!(
            bead_id = BD_1HI_11_BEAD_ID,
            group_id = %group_id,
            required_symbols = meta.k_source,
            available_symbols = stats.available_symbols,
            "insufficient symbols for wal-fec decode; truncating before group"
        );
        stats.content_witness = build_content_witness(meta, &frame_payload_by_no, None);
        return Ok(insufficient_symbols_outcome(meta, group_id, stats));
    }
    // bd-mcpbv item 2: each source block decodes on its own, so each needs its
    // own k symbols. A block past its repair budget refuses the group exactly
    // as an over-budget one-block group does.
    if let Some(short_block) = block_short_of_symbols(meta, &source_collection.available_symbols) {
        error!(
            bead_id = BD_1HI_11_BEAD_ID,
            group_id = %group_id,
            source_block = short_block.sbn,
            required_symbols = short_block.k,
            "insufficient symbols for a wal-fec source block; truncating before group"
        );
        stats.content_witness = build_content_witness(meta, &frame_payload_by_no, None);
        return Ok(insufficient_symbols_outcome(meta, group_id, stats));
    }

    if stats.validated_source_symbols == meta.k_source {
        stats.decode_succeeded = true;
        info!(
            bead_id = BD_1HI_11_BEAD_ID,
            group_id = %group_id,
            validated_source_symbols = stats.validated_source_symbols,
            "wal-fec recovery fast path: group fully intact"
        );
        // Fast path returns every source page unchanged; witness them against
        // their expected fingerprints so the ledger reflects the real bytes.
        let recovered: Vec<Vec<u8>> = source_collection
            .source_pages
            .iter()
            .flatten()
            .cloned()
            .collect();
        stats.content_witness = build_content_witness(meta, &frame_payload_by_no, Some(&recovered));
        return Ok(fast_path_outcome(
            meta,
            group_id,
            source_collection.source_pages,
            stats,
        ));
    }

    stats.decode_attempted = true;
    let decoded_pages = match decode(meta, &source_collection.available_symbols) {
        Ok(decoded) => decoded,
        Err(err) => {
            error!(
                bead_id = BD_1HI_11_BEAD_ID,
                group_id = %group_id,
                error = %err,
                "wal-fec decode failed; truncating before group"
            );
            stats.content_witness = build_content_witness(meta, &frame_payload_by_no, None);
            return Ok(decode_failed_outcome(meta, group_id, stats));
        }
    };

    if !decoded_pages_match_expected(meta, &decoded_pages, page_len) {
        error!(
            bead_id = BD_1HI_11_BEAD_ID,
            group_id = %group_id,
            "decoded payload failed structural/hash verification; truncating before group"
        );
        // Record the (mismatching) decoded bytes so `repaired != expected`
        // faithfully surfaces the failed repair.
        stats.content_witness =
            build_content_witness(meta, &frame_payload_by_no, Some(&decoded_pages));
        return Ok(decoded_mismatch_outcome(meta, group_id, stats));
    }

    stats.content_witness = build_content_witness(meta, &frame_payload_by_no, Some(&decoded_pages));
    Ok(finalize_decoded_success_outcome(
        meta,
        group_id,
        &source_collection.source_pages,
        decoded_pages,
        stats,
    ))
}

/// The first source block with fewer than its `k` symbols in `symbols`
/// (packed ESIs), if any.
fn block_short_of_symbols(
    meta: &WalFecGroupMeta,
    symbols: &[(u32, Vec<u8>)],
) -> Option<WalFecSourceBlock> {
    let blocks = meta.source_blocks();
    let mut counts = vec![0_u32; blocks.len()];
    for (esi, _) in symbols {
        let (sbn, _) = wal_fec_unpack_esi(*esi);
        if let Some(count) = usize::try_from(sbn)
            .ok()
            .and_then(|sbn| counts.get_mut(sbn))
        {
            *count = count.saturating_add(1);
        }
    }
    blocks
        .into_iter()
        .zip(counts)
        .find(|(block, count)| *count < block.k)
        .map(|(block, _)| block)
}

fn finalize_decoded_success_outcome(
    meta: &WalFecGroupMeta,
    group_id: WalFecGroupId,
    source_pages: &[Option<Vec<u8>>],
    decoded_pages: Vec<Vec<u8>>,
    mut stats: RecoveryProofStats,
) -> WalFecRecoveryOutcome {
    let recovered_frame_nos = recovered_frame_numbers(meta, source_pages);
    let recovered_count = usize_to_u32(recovered_frame_nos.len());
    if recovered_count >= meta.r_repair.saturating_sub(1) {
        warn!(
            bead_id = BD_1HI_11_BEAD_ID,
            group_id = %group_id,
            recovered_frames = recovered_count,
            repair_capacity = meta.r_repair,
            "wal-fec recovery near repair-capacity limit"
        );
    }
    info!(
        bead_id = BD_1HI_11_BEAD_ID,
        group_id = %group_id,
        recovered_frames = recovered_count,
        db_size_pages = meta.db_size_pages,
        "wal-fec recovery succeeded"
    );
    stats.decode_succeeded = true;
    stats.recovered_frame_nos.clone_from(&recovered_frame_nos);
    decoded_success_outcome(meta, group_id, decoded_pages, recovered_frame_nos, stats)
}

fn insufficient_symbols_outcome(
    meta: &WalFecGroupMeta,
    group_id: WalFecGroupId,
    stats: RecoveryProofStats,
) -> WalFecRecoveryOutcome {
    truncate_outcome(
        group_id,
        meta.start_frame_no,
        WalFecRecoveryFallbackReason::InsufficientSymbols,
        stats,
    )
}

fn fast_path_outcome(
    meta: &WalFecGroupMeta,
    group_id: WalFecGroupId,
    source_pages: Vec<Option<Vec<u8>>>,
    stats: RecoveryProofStats,
) -> WalFecRecoveryOutcome {
    let recovered_pages = source_pages
        .into_iter()
        .map(|page| page.expect("source_pages are complete when all sources validated"))
        .collect::<Vec<_>>();
    WalFecRecoveryOutcome::Recovered(WalFecRecoveredGroup {
        meta: meta.clone(),
        recovered_pages,
        recovered_frame_nos: Vec::new(),
        db_size_pages: meta.db_size_pages,
        decode_proof: build_decode_proof(group_id, stats, None),
    })
}

fn decode_failed_outcome(
    meta: &WalFecGroupMeta,
    group_id: WalFecGroupId,
    stats: RecoveryProofStats,
) -> WalFecRecoveryOutcome {
    truncate_outcome(
        group_id,
        meta.start_frame_no,
        WalFecRecoveryFallbackReason::DecodeFailed,
        stats,
    )
}

fn decoded_mismatch_outcome(
    meta: &WalFecGroupMeta,
    group_id: WalFecGroupId,
    stats: RecoveryProofStats,
) -> WalFecRecoveryOutcome {
    truncate_outcome(
        group_id,
        meta.start_frame_no,
        WalFecRecoveryFallbackReason::DecodedPayloadMismatch,
        stats,
    )
}

fn decoded_success_outcome(
    meta: &WalFecGroupMeta,
    group_id: WalFecGroupId,
    decoded_pages: Vec<Vec<u8>>,
    recovered_frame_nos: Vec<u32>,
    stats: RecoveryProofStats,
) -> WalFecRecoveryOutcome {
    WalFecRecoveryOutcome::Recovered(WalFecRecoveredGroup {
        meta: meta.clone(),
        recovered_pages: decoded_pages,
        recovered_frame_nos,
        db_size_pages: meta.db_size_pages,
        decode_proof: build_decode_proof(group_id, stats, None),
    })
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
struct RecoveryProofStats {
    required_symbols: u32,
    available_symbols: u32,
    validated_source_symbols: u32,
    validated_repair_symbols: u32,
    corruption_observations: u32,
    decode_attempted: bool,
    decode_succeeded: bool,
    recovered_frame_nos: Vec<u32>,
    content_witness: WalFecRepairWitnessTriple,
}

impl RecoveryProofStats {
    const fn new(required_symbols: u32) -> Self {
        Self {
            required_symbols,
            available_symbols: 0,
            validated_source_symbols: 0,
            validated_repair_symbols: 0,
            corruption_observations: 0,
            decode_attempted: false,
            decode_succeeded: false,
            recovered_frame_nos: Vec::new(),
            content_witness: WalFecRepairWitnessTriple::zeroed(),
        }
    }
}

fn build_recovery_proof_stats(
    required_symbols: u32,
    source_collection: &SourceSymbolCollection,
    validated_repair_symbols: u32,
    rejected_repair_symbols: u32,
    sidecar_corruption_observations: u32,
) -> RecoveryProofStats {
    let mut stats = RecoveryProofStats::new(required_symbols);
    stats.available_symbols = usize_to_u32(source_collection.available_symbols.len());
    stats.validated_source_symbols = source_collection.validated_source_symbols;
    stats.validated_repair_symbols = validated_repair_symbols;
    stats.corruption_observations =
        sidecar_corruption_observations.saturating_add(rejected_repair_symbols);
    stats
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct SourceSymbolCollection {
    available_symbols: Vec<(u32, Vec<u8>)>,
    source_pages: Vec<Option<Vec<u8>>>,
    validated_source_symbols: u32,
}

fn build_frame_payload_map(wal_frames: &[WalFrameCandidate]) -> BTreeMap<u32, &[u8]> {
    let mut frame_payload_by_no = BTreeMap::new();
    for frame in wal_frames {
        frame_payload_by_no
            .entry(frame.frame_no)
            .or_insert(frame.page_data.as_slice());
    }
    frame_payload_by_no
}

fn collect_valid_source_symbols(
    meta: &WalFecGroupMeta,
    group_id: WalFecGroupId,
    first_checksum_mismatch_frame_no: u32,
    page_len: usize,
    frame_payload_by_no: &BTreeMap<u32, &[u8]>,
    k_required: usize,
) -> Result<SourceSymbolCollection> {
    let mut available_symbols: Vec<(u32, Vec<u8>)> = Vec::new();
    let mut source_pages = vec![None; k_required];
    let mut validated_source_symbols = 0_u32;
    for source_esi in 0..meta.k_source {
        // bd-mcpbv item 2: a source symbol carries its block's packed ESI (the
        // group index itself for a one-block group).
        let packed_esi = meta
            .source_block_of(source_esi)
            .map_or(source_esi, |(block, local)| block.packed_esi(local));
        let index = usize::try_from(source_esi).map_err(|_| FrankenError::WalCorrupt {
            detail: format!("source ESI {source_esi} does not fit in usize"),
        })?;
        let frame_no = meta.start_frame_no.checked_add(source_esi).ok_or_else(|| {
            FrankenError::WalCorrupt {
                detail: "frame number overflow while collecting source symbols".to_owned(),
            }
        })?;
        let Some(payload) = frame_payload_by_no.get(&frame_no).copied() else {
            debug!(
                bead_id = BD_1HI_11_BEAD_ID,
                group_id = %group_id,
                frame_no,
                "source frame missing from wal candidates"
            );
            continue;
        };
        if payload.len() != page_len {
            warn!(
                bead_id = BD_1HI_11_BEAD_ID,
                group_id = %group_id,
                frame_no,
                payload_len = payload.len(),
                expected_len = page_len,
                "source frame payload length mismatch; excluding from decoder input"
            );
            continue;
        }
        // W2 (bd-kyba9): verify the independent per-page xxh3 for EVERY source
        // frame, not only those at/after the caller-reported chain break. The
        // expected hashes are already in `meta`, so the check is free, and doing
        // it unconditionally stops a caller that miscomputes the break frame
        // (reports it too high) from smuggling a corrupt pre-break page into a
        // "Recovered" fast-path result. `first_checksum_mismatch_frame_no` now
        // only annotates the diagnostic (WAL chain already flagged it vs. not).
        if !verify_wal_fec_source_hash(payload, meta.source_page_xxh3_128[index]) {
            warn!(
                bead_id = BD_1HI_11_BEAD_ID,
                group_id = %group_id,
                frame_no,
                esi = source_esi,
                after_chain_break = frame_no >= first_checksum_mismatch_frame_no,
                "source frame xxh3 mismatch; excluding from decoder input"
            );
            continue;
        }
        let payload_vec = payload.to_vec();
        source_pages[index] = Some(payload_vec.clone());
        available_symbols.push((packed_esi, payload_vec));
        validated_source_symbols = validated_source_symbols.saturating_add(1);
    }

    Ok(SourceSymbolCollection {
        available_symbols,
        source_pages,
        validated_source_symbols,
    })
}

fn collect_valid_repair_symbols(
    meta: &WalFecGroupMeta,
    group_id: WalFecGroupId,
    repair_symbols: &[SymbolRecord],
) -> (Vec<(u32, Vec<u8>)>, u32, u32) {
    let mut validated_symbols = Vec::new();
    let mut validated_repair_symbols = 0_u32;
    let mut rejected_repair_symbols = 0_u32;

    for symbol in repair_symbols {
        if !repair_symbol_matches_meta(meta, symbol) {
            warn!(
                bead_id = BD_1HI_11_BEAD_ID,
                group_id = %group_id,
                esi = symbol.esi,
                "repair symbol failed metadata binding checks; excluding from decoder input"
            );
            rejected_repair_symbols = rejected_repair_symbols.saturating_add(1);
            continue;
        }
        validated_repair_symbols = validated_repair_symbols.saturating_add(1);
        validated_symbols.push((symbol.esi, symbol.symbol_data.clone()));
    }

    (
        validated_symbols,
        validated_repair_symbols,
        rejected_repair_symbols,
    )
}

fn recovered_frame_numbers(meta: &WalFecGroupMeta, source_pages: &[Option<Vec<u8>>]) -> Vec<u32> {
    source_pages
        .iter()
        .enumerate()
        .filter_map(|(index, page)| {
            if page.is_some() {
                None
            } else {
                let idx = u32::try_from(index).ok()?;
                meta.start_frame_no.checked_add(idx)
            }
        })
        .collect()
}

fn decoded_pages_match_expected(
    meta: &WalFecGroupMeta,
    decoded_pages: &[Vec<u8>],
    page_len: usize,
) -> bool {
    let Ok(k_required) = usize::try_from(meta.k_source) else {
        return false;
    };
    if decoded_pages.len() != k_required {
        return false;
    }
    decoded_pages.iter().enumerate().all(|(index, payload)| {
        payload.len() == page_len
            && verify_wal_fec_source_hash(payload, meta.source_page_xxh3_128[index])
    })
}

/// BLAKE3 fingerprint over a sequence of per-page xxh3-128 content hashes.
///
/// The domain prefix is fixed and shared across every witness role, so two
/// fingerprints are equal iff their underlying per-page content hashes are
/// identical. This is what gives [`WalFecRepairWitnessTriple`] real forensic
/// weight (see its docs): equality reflects actual page bytes, not labels.
fn content_fingerprint(page_hashes: &[[u8; 16]]) -> [u8; 32] {
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"fsqlite:wal_fec:content_fingerprint:v1");
    for hash in page_hashes {
        hasher.update(hash);
    }
    blake3_hash_to_array(&hasher)
}

/// Build a byte-derived [`WalFecRepairWitnessTriple`] for a recovery attempt.
///
/// - `expected` hashes the encoder-time per-page content fingerprints held in
///   the sidecar meta.
/// - `corrupted` hashes the xxh3-128 of the WAL frame payloads actually
///   observed on disk at each source position (missing frames use a `0xFF`
///   sentinel), i.e. the pre-repair state.
/// - `repaired` hashes the xxh3-128 of the recovered pages when a payload
///   exists, otherwise all-zero to mark a non-recovery outcome.
fn build_content_witness(
    meta: &WalFecGroupMeta,
    frame_payload_by_no: &BTreeMap<u32, &[u8]>,
    recovered_pages: Option<&[Vec<u8>]>,
) -> WalFecRepairWitnessTriple {
    let expected: Vec<[u8; 16]> = meta
        .source_page_xxh3_128
        .iter()
        .map(|hash| hash.to_le_bytes())
        .collect();

    let mut corrupted = Vec::with_capacity(expected.len());
    for source_esi in 0..meta.k_source {
        let observed = meta
            .start_frame_no
            .checked_add(source_esi)
            .and_then(|frame_no| frame_payload_by_no.get(&frame_no).copied())
            .map_or([0xFF_u8; 16], |payload| {
                wal_fec_source_hash_xxh3_128(payload).to_le_bytes()
            });
        corrupted.push(observed);
    }

    let repaired_hash_blake3 = match recovered_pages {
        Some(pages) if pages.len() == expected.len() => {
            let hashes: Vec<[u8; 16]> = pages
                .iter()
                .map(|page| wal_fec_source_hash_xxh3_128(page).to_le_bytes())
                .collect();
            content_fingerprint(&hashes)
        }
        _ => [0_u8; 32],
    };

    WalFecRepairWitnessTriple {
        corrupted_hash_blake3: content_fingerprint(&corrupted),
        repaired_hash_blake3,
        expected_hash_blake3: content_fingerprint(&expected),
    }
}

fn repair_symbol_matches_meta(meta: &WalFecGroupMeta, symbol: &SymbolRecord) -> bool {
    if symbol.object_id != meta.object_id || symbol.oti != meta.oti {
        return false;
    }
    // bd-mcpbv item 2: a repair symbol of block `sbn` has local ESI
    // k_b..k_b + r_repair. One block: ESIs k_source..k_source + r_repair.
    let (sbn, local_esi) = wal_fec_unpack_esi(symbol.esi);
    let Some(block) = meta.source_block(sbn) else {
        return false;
    };
    let Some(repair_end) = block.k.checked_add(meta.r_repair) else {
        return false;
    };
    local_esi >= block.k && local_esi < repair_end
}

fn scan_wal_fec_for_recovery(sidecar_path: &Path) -> Result<Vec<WalFecRecoveryGroupRecord>> {
    if !sidecar_path.exists() {
        return Ok(Vec::new());
    }

    let bytes = fs::read(sidecar_path)?;
    let mut cursor = scan_offset_after_optional_pragma_header(&bytes)?;
    let mut groups = Vec::new();

    while cursor < bytes.len() {
        let Some(meta_bytes) = read_length_prefixed(&bytes, &mut cursor)? else {
            break;
        };
        // NOTE (bd-xv5cm M4): unlike `scan_wal_fec`, the RECOVERY scan intentionally
        // hard-errors on a corrupt group metadata so `recover_wal_fec_group_with_decoder`
        // reports `SidecarUnreadable` and falls back to SQLite-compatible truncation.
        // (Corrupt repair SYMBOLS are already tolerated below.) Making this lenient
        // would need a corruption signal threaded to the recovery outcome to keep the
        // `SidecarUnreadable` fallback reason — left as a follow-up.
        let meta = WalFecGroupMeta::from_record_bytes(meta_bytes)?;
        let mut repair_symbols = Vec::new();
        let mut corruption_observations = 0_u32;

        let mut truncated_tail = false;
        // r_repair per source block (bd-mcpbv item 2).
        for _ in 0..meta.repair_symbol_count() {
            let Some(symbol_bytes) = read_length_prefixed(&bytes, &mut cursor)? else {
                truncated_tail = true;
                break;
            };
            match parse_wal_fec_repair_symbol(symbol_bytes) {
                Ok(symbol) => repair_symbols.push(symbol),
                Err(err) => {
                    warn!(
                        bead_id = BD_1HI_11_BEAD_ID,
                        group_id = %meta.group_id(),
                        error = %err,
                        "invalid wal-fec repair SymbolRecord excluded from recovery set"
                    );
                    corruption_observations = corruption_observations.saturating_add(1);
                }
            }
        }
        if truncated_tail {
            break;
        }
        groups.push(WalFecRecoveryGroupRecord {
            meta,
            repair_symbols,
            corruption_observations,
        });
    }

    Ok(groups)
}

fn truncate_outcome(
    group_id: WalFecGroupId,
    truncate_before_frame_no: u32,
    fallback_reason: WalFecRecoveryFallbackReason,
    stats: RecoveryProofStats,
) -> WalFecRecoveryOutcome {
    WalFecRecoveryOutcome::TruncateBeforeGroup {
        truncate_before_frame_no,
        decode_proof: build_decode_proof(group_id, stats, Some(fallback_reason)),
    }
}

fn build_decode_proof(
    group_id: WalFecGroupId,
    stats: RecoveryProofStats,
    fallback_reason: Option<WalFecRecoveryFallbackReason>,
) -> WalFecDecodeProof {
    WalFecDecodeProof {
        group_id,
        required_symbols: stats.required_symbols,
        available_symbols: stats.available_symbols,
        validated_source_symbols: stats.validated_source_symbols,
        validated_repair_symbols: stats.validated_repair_symbols,
        corruption_observations: stats.corruption_observations,
        decode_attempted: stats.decode_attempted,
        decode_succeeded: stats.decode_succeeded,
        recovered_frame_nos: stats.recovered_frame_nos,
        fallback_reason,
        content_witness: stats.content_witness,
    }
}

fn usize_to_u32(value: usize) -> u32 {
    u32::try_from(value).unwrap_or(u32::MAX)
}

fn scan_offset_after_optional_pragma_header(bytes: &[u8]) -> Result<usize> {
    let Some(header) = WalFecPragmaHeader::from_prefix(bytes)? else {
        return Ok(0);
    };
    trace!(
        raptorq_repair_symbols = header.raptorq_repair_symbols,
        "detected wal-fec pragma header during scan"
    );
    Ok(WAL_FEC_PRAGMA_HEADER_BYTES)
}

/// Append a length-prefixed `payload` (u32 LE length, then bytes) to an in-memory
/// buffer. bd-xv5cm M4: a group is framed into one buffer and written with a
/// single `write_all`, so a group is never appended as several separate framed
/// writes (which could tear across a crash/error and misframe the sidecar).
fn push_length_prefixed(buf: &mut Vec<u8>, payload: &[u8], what: &str) -> Result<()> {
    let len_u32 = u32::try_from(payload.len()).map_err(|_| FrankenError::WalCorrupt {
        detail: format!(
            "{what} too large for wal-fec length prefix: {}",
            payload.len()
        ),
    })?;
    buf.extend_from_slice(&len_u32.to_le_bytes());
    buf.extend_from_slice(payload);
    Ok(())
}

fn read_length_prefixed<'a>(bytes: &'a [u8], cursor: &mut usize) -> Result<Option<&'a [u8]>> {
    if *cursor >= bytes.len() {
        return Ok(None);
    }
    if bytes.len() - *cursor < LENGTH_PREFIX_BYTES {
        return Ok(None);
    }
    let mut len_raw = [0u8; LENGTH_PREFIX_BYTES];
    len_raw.copy_from_slice(&bytes[*cursor..*cursor + LENGTH_PREFIX_BYTES]);
    *cursor += LENGTH_PREFIX_BYTES;
    let payload_len =
        usize::try_from(u32::from_le_bytes(len_raw)).map_err(|_| FrankenError::WalCorrupt {
            detail: "wal-fec length prefix does not fit in usize".to_owned(),
        })?;
    let end = cursor
        .checked_add(payload_len)
        .ok_or_else(|| FrankenError::WalCorrupt {
            detail: "wal-fec length prefix overflow".to_owned(),
        })?;
    if end > bytes.len() {
        return Ok(None);
    }
    let payload = &bytes[*cursor..end];
    *cursor = end;
    Ok(Some(payload))
}

fn append_u32_le(buf: &mut Vec<u8>, value: u32) {
    buf.extend_from_slice(&value.to_le_bytes());
}

fn append_u64_le(buf: &mut Vec<u8>, value: u64) {
    buf.extend_from_slice(&value.to_le_bytes());
}

fn read_u32_le(bytes: &[u8], cursor: &mut usize, field: &str) -> Result<u32> {
    let raw = read_array::<4>(bytes, cursor, field)?;
    Ok(u32::from_le_bytes(raw))
}

fn read_u64_le(bytes: &[u8], cursor: &mut usize, field: &str) -> Result<u64> {
    let raw = read_array::<8>(bytes, cursor, field)?;
    Ok(u64::from_le_bytes(raw))
}

fn read_array<const N: usize>(bytes: &[u8], cursor: &mut usize, field: &str) -> Result<[u8; N]> {
    let end = cursor
        .checked_add(N)
        .ok_or_else(|| FrankenError::WalCorrupt {
            detail: format!("overflow reading wal-fec field {field}"),
        })?;
    if end > bytes.len() {
        return Err(FrankenError::WalCorrupt {
            detail: format!(
                "wal-fec field {field} out of bounds: need {N} bytes at offset {}, total {}",
                *cursor,
                bytes.len()
            ),
        });
    }
    let mut out = [0u8; N];
    out.copy_from_slice(&bytes[*cursor..end]);
    *cursor = end;
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use std::sync::Mutex;

    use tempfile::tempdir;

    std::thread_local! {
        /// Whole-sidecar loads by committed-range processing on this thread.
        pub(super) static FULL_SIDECAR_LOADS: std::cell::Cell<usize> =
            const { std::cell::Cell::new(0) };
        /// Sidecar append descriptors opened by committed-range processing on
        /// this thread.
        pub(super) static SIDECAR_APPEND_OPENS: std::cell::Cell<usize> =
            const { std::cell::Cell::new(0) };
    }

    /// The serial lock of the global repair telemetry (bd-9gg4f): while a
    /// test holds it, recordings on every other thread wait.
    fn telemetry_test_lock() -> super::telemetry_test_serial::TestGuard {
        super::telemetry_test_serial::acquire_for_test()
    }

    #[test]
    fn test_sidecar_guard_drop_unlocks_while_a_copy_of_its_descriptor_is_open() {
        let dir = tempdir().expect("tempdir");
        let sidecar = dir.path().join("db.wal-fec");
        let guard = try_lock_wal_fec_sidecar(&sidecar).expect("first guard");
        // What a child forked by another thread holds until its exec (GH#453).
        let inherited_copy = guard.0.try_clone().expect("copy the lock descriptor");
        assert!(matches!(
            try_lock_wal_fec_sidecar(&sidecar),
            Err(FrankenError::Busy)
        ));
        drop(guard);
        let reacquired = try_lock_wal_fec_sidecar(&sidecar);
        drop(inherited_copy);
        assert!(
            reacquired.is_ok(),
            "a dropped guard must not leave the sidecar locked: {:?}",
            reacquired.err()
        );
    }

    #[test]
    fn test_wal_fec_repair_order_skips_canceled_turns_after_active_io_finishes() {
        let order = Arc::new(WalFecRepairOrder::default());
        let first = Arc::new(WalFecRepairTurn::new(Arc::clone(&order)).unwrap());
        let blocking_work = Arc::clone(&first);
        let canceled = WalFecRepairTurn::new(Arc::clone(&order)).unwrap();
        let survivor = WalFecRepairTurn::new(Arc::clone(&order)).unwrap();
        assert!(first.is_ready());
        assert!(!canceled.is_ready());
        assert!(!survivor.is_ready());

        drop(canceled);
        drop(first); // The canceled async waiter no longer owns the work.
        assert!(
            !survivor.is_ready(),
            "blocking I/O still owns the first turn"
        );
        drop(blocking_work);
        assert!(
            survivor.is_ready(),
            "canceled queued work must not strand its successor"
        );
        drop(survivor);
        assert!(WalFecRepairTurn::new(order).unwrap().is_ready());
    }

    #[test]
    fn test_wal_fec_repair_order_refuses_counter_wraparound() {
        let order = Arc::new(WalFecRepairOrder {
            issued: AtomicUsize::new(usize::MAX - 1),
            ready: AtomicUsize::new(usize::MAX - 1),
            finished: Mutex::new(BTreeSet::new()),
            progress: AtomicU64::new(0),
        });
        let final_turn = WalFecRepairTurn::new(Arc::clone(&order)).unwrap();
        assert!(final_turn.is_ready());
        assert!(WalFecRepairTurn::new(Arc::clone(&order)).is_none());
        drop(final_turn);
        assert_eq!(order.ready.load(Ordering::Acquire), usize::MAX);
        assert!(WalFecRepairTurn::new(order).is_none());
    }

    /// bd-b1gy3: a flush whose head range waits behind another producer's
    /// turn gives up after the stall bound only while that turn neither
    /// retires nor reads; behind a turn that keeps progressing it waits, as a
    /// plain flush does, and then drains.
    #[test]
    fn test_flush_unless_turn_stalls_gives_up_only_behind_a_stalled_foreign_turn() {
        const STALL: Duration = Duration::from_millis(200);
        let runtime = asupersync::runtime::RuntimeBuilder::current_thread()
            .blocking_threads(1, 1)
            .build()
            .expect("runtime");
        let handle = runtime.handle();
        runtime.block_on(async {
            let cx = Cx::default();
            let dir = tempdir().expect("tempdir");
            let wal_path = dir.path().join("b1gy3.db-wal");
            // Repair budget 0: once its turn is ready the range completes
            // without reading the (absent) WAL.
            let range = WalFecCommittedRange {
                wal_path: wal_path.clone(),
                header: WalHeader {
                    magic: 0,
                    format_version: 0,
                    page_size: 4096,
                    checkpoint_seq: 0,
                    salts: WalSalts { salt1: 1, salt2: 2 },
                    checksum: SqliteWalChecksum::default(),
                },
                start_frame_no: 1,
                end_frame_no: 1,
                previous_checksum: SqliteWalChecksum::default(),
                end_checksum: SqliteWalChecksum::default(),
                repair_symbols: 0,
            };
            let start = || {
                WalFecRepairPipeline::start(
                    &handle,
                    &cx,
                    WalFecRepairPipelineConfig {
                        queue_capacity: 4,
                        per_symbol_delay: Duration::ZERO,
                    },
                )
                .expect("start pipeline")
            };

            // An earlier producer's turn that never advances.
            let stalled = WalFecRepairTurn::new(repair_order_for_path(&wal_path)).unwrap();
            let mut pipeline = start();
            let producer = pipeline.producer().unwrap();
            assert!(producer.try_reserve().unwrap().submit(range.clone()));
            let began = Instant::now();
            assert!(
                !pipeline
                    .flush_unless_turn_stalls(&cx, Duration::from_secs(30), STALL)
                    .await,
                "a flush behind a stalled foreign turn must give up"
            );
            let waited = began.elapsed();
            assert!(
                waited >= STALL && waited < Duration::from_secs(10),
                "gave up after {waited:?}, not after the {STALL:?} stall bound"
            );
            assert_eq!(pipeline.stats().pending_jobs, 1, "the range was waiting");
            pipeline.cancel();
            let stats = pipeline.shutdown(&cx).await.expect("shutdown");
            assert_eq!((stats.canceled_jobs, stats.completed_jobs), (1, 0));
            drop(stalled);

            // An earlier turn that keeps reading frames, then retires.
            let busy = WalFecRepairTurn::new(repair_order_for_path(&wal_path)).unwrap();
            let mut pipeline = start();
            let producer = pipeline.producer().unwrap();
            assert!(producer.try_reserve().unwrap().submit(range.clone()));
            let worker = std::thread::spawn(move || {
                for _ in 0..30 {
                    busy.order.progress.fetch_add(1, Ordering::Relaxed);
                    std::thread::sleep(Duration::from_millis(20));
                }
                drop(busy);
            });
            assert!(
                pipeline
                    .flush_unless_turn_stalls(&cx, Duration::from_secs(30), STALL)
                    .await,
                "a flush behind a progressing turn must wait for it and drain"
            );
            worker.join().expect("progressing turn");
            let stats = pipeline.shutdown(&cx).await.expect("shutdown");
            assert_eq!((stats.canceled_jobs, stats.completed_jobs), (0, 1));
        });
    }

    #[test]
    fn test_wal_fec_pragma_header_short_reads_and_interruption() {
        struct ShortReads<'a> {
            bytes: &'a [u8],
            interrupt_next: bool,
        }

        impl Read for ShortReads<'_> {
            fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
                self.interrupt_next = !self.interrupt_next;
                if self.interrupt_next {
                    return Err(std::io::ErrorKind::Interrupted.into());
                }
                let len = buf.len().min(3);
                self.bytes.read(&mut buf[..len])
            }
        }

        let header = WalFecPragmaHeader::new(17);
        let bytes = header.to_bytes();
        assert_eq!(
            WalFecPragmaHeader::read_from(ShortReads {
                bytes: &bytes,
                interrupt_next: false,
            })
            .expect("short reads must be retried"),
            Some(header)
        );
        assert!(
            WalFecPragmaHeader::read_from(&bytes[..bytes.len() - 1])
                .expect_err("recognized but incomplete header is corrupt")
                .to_string()
                .contains("truncated wal-fec pragma header")
        );
    }

    #[test]
    fn test_wal_fec_pragma_rejects_truncated_header_without_rewriting() {
        let dir = tempdir().expect("tempdir");
        let sidecar = dir.path().join("db.wal-fec");
        let bytes = WalFecPragmaHeader::new(17).to_bytes();
        let truncated = &bytes[..bytes.len() - 1];
        fs::write(&sidecar, truncated).expect("write truncated header");

        assert!(read_wal_fec_raptorq_repair_symbols(&sidecar).is_err());
        assert!(persist_wal_fec_raptorq_repair_symbols(&sidecar, 9).is_err());
        assert_eq!(fs::read(&sidecar).expect("read sidecar"), truncated);
    }

    #[test]
    fn test_wal_fec_pragma_read_reports_io_errors() {
        let dir = tempdir().expect("tempdir");
        assert!(read_wal_fec_raptorq_repair_symbols(dir.path()).is_err());
        assert_eq!(
            read_wal_fec_raptorq_repair_symbols(&dir.path().join("missing.wal-fec"))
                .expect("missing sidecar uses default"),
            DEFAULT_RAPTORQ_REPAIR_SYMBOLS
        );
    }

    #[cfg(unix)]
    #[test]
    fn test_wal_fec_path_preserves_non_utf8_names() {
        use std::ffi::OsStr;
        use std::os::unix::ffi::OsStrExt;

        for (wal, expected) in [
            (b"db\xff-wal".as_slice(), b"db\xff-wal-fec".as_slice()),
            (b"db\xfe.wal".as_slice(), b"db\xfe.wal-fec".as_slice()),
            (b"db\xff".as_slice(), b"db\xff.wal-fec".as_slice()),
        ] {
            let actual = wal_fec_path_for_wal(Path::new(OsStr::from_bytes(wal)));
            assert_eq!(actual.as_os_str().as_bytes(), expected);
        }
    }

    #[test]
    fn test_wal_fec_pragma_header_default_without_header() {
        let dir = tempdir().expect("tempdir");
        let sidecar = dir.path().join("db.wal-fec");

        fs::write(&sidecar, b"legacy-groups-without-header").expect("write legacy bytes");

        let value = read_wal_fec_raptorq_repair_symbols(&sidecar).expect("read default");
        assert_eq!(value, DEFAULT_RAPTORQ_REPAIR_SYMBOLS);
    }

    #[test]
    fn test_wal_fec_pragma_persist_and_reload_across_reopen() {
        let dir = tempdir().expect("tempdir");
        let sidecar = dir.path().join("db.wal-fec");

        persist_wal_fec_raptorq_repair_symbols(&sidecar, 4).expect("persist setting");
        let first_read = read_wal_fec_raptorq_repair_symbols(&sidecar).expect("read setting");
        let second_read = read_wal_fec_raptorq_repair_symbols(&sidecar).expect("re-read setting");

        assert_eq!(first_read, 4);
        assert_eq!(second_read, 4);

        persist_wal_fec_raptorq_repair_symbols(&sidecar, 8).expect("update existing header");
        assert_eq!(
            read_wal_fec_raptorq_repair_symbols(&sidecar).expect("read updated setting"),
            8
        );
    }

    #[test]
    fn test_wal_fec_pragma_persist_preserves_payload_bytes() {
        let dir = tempdir().expect("tempdir");
        let sidecar = dir.path().join("db.wal-fec");
        let legacy_payload = vec![0xAA, 0xBB, 0xCC, 0xDD, 0xEE];
        fs::write(&sidecar, &legacy_payload).expect("write legacy payload");

        persist_wal_fec_raptorq_repair_symbols(&sidecar, 9).expect("persist setting");

        let rewritten = fs::read(&sidecar).expect("read rewritten sidecar");
        assert!(rewritten.len() >= WAL_FEC_PRAGMA_HEADER_BYTES);
        assert_eq!(
            &rewritten[WAL_FEC_PRAGMA_HEADER_BYTES..],
            legacy_payload.as_slice()
        );
    }

    #[test]
    fn test_wal_fec_migration_preserves_other_temporary_files() {
        let dir = tempdir().expect("tempdir");
        let collision = dir.path().join("db.wal-fec.tmp");
        fs::write(&collision, b"another operation owns these bytes")
            .expect("write unrelated temporary file");
        for (name, payload) in [
            ("db.one", b"first".as_slice()),
            ("db.two", b"second".as_slice()),
        ] {
            let sidecar = dir.path().join(name);
            fs::write(&sidecar, payload).expect("write legacy sidecar");
            persist_wal_fec_raptorq_repair_symbols(&sidecar, 7).expect("migrate header");
            let migrated = fs::read(&sidecar).expect("read migrated sidecar");
            assert_eq!(&migrated[WAL_FEC_PRAGMA_HEADER_BYTES..], payload);
            assert_eq!(
                fs::read(&collision).expect("unrelated temporary file must remain"),
                b"another operation owns these bytes"
            );
        }
    }

    #[cfg(unix)]
    #[test]
    fn test_wal_fec_migration_preserves_private_permissions() {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempdir().expect("tempdir");
        let sidecar = dir.path().join("private.wal-fec");
        fs::write(&sidecar, b"private legacy data").expect("write legacy sidecar");
        fs::set_permissions(&sidecar, fs::Permissions::from_mode(0o600))
            .expect("make sidecar private");
        persist_wal_fec_raptorq_repair_symbols(&sidecar, 7).expect("migrate header");
        assert_eq!(
            fs::metadata(&sidecar).unwrap().permissions().mode() & 0o777,
            0o600
        );
    }

    #[test]
    fn test_scan_wal_fec_accepts_header_only_file() {
        let dir = tempdir().expect("tempdir");
        let sidecar = dir.path().join("db.wal-fec");

        persist_wal_fec_raptorq_repair_symbols(&sidecar, 3).expect("persist setting");
        let scan = scan_wal_fec(&sidecar).expect("scan header-only sidecar");

        assert!(scan.groups.is_empty());
        assert!(!scan.truncated_tail);
    }

    // -- bd-2ha1: WalFecGroupMeta unit tests --

    const BEAD_ID_2HA1: &str = "bd-2ha1";

    fn make_test_init(k: u32) -> WalFecGroupMetaInit {
        let page_size = 4096_u32;
        WalFecGroupMetaInit {
            wal_salt1: 0x1234_5678,
            wal_salt2: 0xABCD_EF01,
            start_frame_no: 1,
            end_frame_no: k,
            db_size_pages: 100,
            page_size,
            k_source: k,
            r_repair: 2,
            oti: Oti {
                f: u64::from(k) * u64::from(page_size),
                al: 0,
                t: page_size,
                z: 1,
                n: 1,
            },
            object_id: ObjectId::from_bytes([0xAA; 16]),
            page_numbers: (1..=k).collect(),
            source_page_xxh3_128: (0..k)
                .map(|i| Xxh3Checksum128 {
                    low: u64::from(i),
                    high: u64::from(i).wrapping_add(1),
                })
                .collect(),
        }
    }

    /// bd-wqmil: the coefficient path must emit exactly the page-width
    /// encoder's repair symbols (the decoder and existing sidecars depend on
    /// them), on both sides of the path-selection threshold. bd-mcpbv item 2:
    /// above the threshold (k * 4 > symbol size: 129, 200, 300 and 513 here)
    /// the symbols come from the inactivation solver's intermediate symbols,
    /// and must still be the page-width encoder's.
    #[test]
    fn test_coefficient_repair_symbols_match_systematic_encoder() {
        let mut state = 0x9E37_79B9_7F4A_7C15_u64;
        let mut next_byte = || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state.to_le_bytes()[3]
        };
        for (k, page_size, r_repair) in [
            (1_u32, 4096_u32, 2_u32),
            (2, 4096, 1),
            (3, 4096, 4),
            (4, 4096, 2),
            (7, 4096, 3),
            (16, 4096, 2),
            (64, 1024, 2),
            (128, 512, 2),
            (129, 512, 2),
            (200, 512, 3),
            (300, 512, 2),
            (513, 1024, 3),
        ] {
            let mut init = make_test_init(k);
            init.page_size = page_size;
            init.r_repair = r_repair;
            init.oti.f = u64::from(k) * u64::from(page_size);
            init.oti.t = page_size;
            let pages: Vec<Vec<u8>> = (0..k)
                .map(|_| (0..page_size).map(|_| next_byte()).collect())
                .collect();
            // The seed does not cover the page hashes, so the changed-source
            // negative below keeps this group's seed.
            let mut changed_init = init.clone();
            init.source_page_xxh3_128 = build_source_page_hashes(&pages);
            let meta = WalFecGroupMeta::from_init(init).expect("meta");
            let encoder = asupersync::raptorq::systematic::SystematicEncoder::new(
                &pages,
                page_size as usize,
                derive_repair_seed(&meta, 0),
            )
            .expect("page-width encoder");
            let symbols = generate_wal_fec_repair_symbols(&meta, &pages).expect("repair symbols");
            assert_eq!(symbols.len(), r_repair as usize);
            for (index, symbol) in symbols.iter().enumerate() {
                let esi = k + u32::try_from(index).unwrap();
                assert_eq!(symbol.esi, esi);
                assert_eq!(
                    symbol.symbol_data,
                    encoder.repair_symbol(esi),
                    "k={k} page_size={page_size} esi={esi}"
                );
            }
            // The negative: a repair symbol depends on its sources, so one
            // changed source byte must change it (a path that ignored the
            // pages, or reused another group's symbols, fails here).
            let mut changed = pages.clone();
            changed[pages.len() / 2][0] ^= 0x5A;
            changed_init.source_page_xxh3_128 = build_source_page_hashes(&changed);
            let changed_meta = WalFecGroupMeta::from_init(changed_init).expect("changed meta");
            assert_eq!(
                derive_repair_seed(&changed_meta, 0),
                derive_repair_seed(&meta, 0),
                "the negative keeps the seed"
            );
            let changed_symbols = generate_wal_fec_repair_symbols(&changed_meta, &changed)
                .expect("changed repair symbols");
            assert!(
                symbols
                    .iter()
                    .zip(&changed_symbols)
                    .any(|(a, b)| a.symbol_data != b.symbol_data),
                "k={k} page_size={page_size}: changed sources must change the repair symbols"
            );
        }
    }

    /// bd-mcpbv item 2: a commit of more than WAL_FEC_MAX_BLOCK_SOURCE_SYMBOLS
    /// frames is split into RFC 6330 Partition[K, Z] source blocks, and each
    /// block is a standard RaptorQ block of its own (the page-width encoder
    /// over that block alone, with the block's seed and local ESIs).
    #[test]
    fn test_bounded_source_blocks_are_standard_raptorq_blocks() {
        for k in [1_u32, 255, 256, 257, 600, 4100, WAL_FEC_MAX_SOURCE_SYMBOLS] {
            let z = wal_fec_source_block_count(k);
            assert!(z <= WAL_FEC_MAX_SOURCE_BLOCKS, "k={k}");
            let mut init = make_test_init(k);
            init.oti.z = z;
            let meta = WalFecGroupMeta::from_init(init).expect("meta");
            let blocks = meta.source_blocks();
            assert_eq!(blocks.len(), usize::try_from(z).unwrap());
            let mut next = 0;
            for (sbn, block) in blocks.iter().enumerate() {
                assert_eq!(block.sbn, u32::try_from(sbn).unwrap());
                assert_eq!(block.first, next, "k={k}: blocks are contiguous");
                assert!((1..=WAL_FEC_MAX_BLOCK_SOURCE_SYMBOLS).contains(&block.k));
                assert!(
                    blocks[0].k - block.k <= 1,
                    "k={k}: sizes differ by at most one"
                );
                next += block.k;
            }
            assert_eq!(next, k, "k={k}: blocks cover the group");
            for index in 0..k {
                let (block, local) = meta.source_block_of(index).expect("index in a block");
                assert_eq!(blocks[usize::try_from(block.sbn).unwrap()], block);
                assert_eq!(block.first + local, index);
                assert!(local < block.k);
            }
            assert!(meta.source_block_of(k).is_none());
            assert!(meta.source_block(z).is_none());
            if z == 1 {
                assert_eq!(blocks[0].repair_esi(0), k, "one block keeps plain ESIs");
            }
        }
        // Metadata outside the representation is refused.
        for z in [0, 4, WAL_FEC_MAX_SOURCE_BLOCKS + 1] {
            let mut init = make_test_init(3);
            init.oti.z = z;
            assert!(WalFecGroupMeta::from_init(init).is_err(), "z={z} for k=3");
        }

        let (k, page_size) = (600_u32, 512_u32);
        let symbol_len = usize::try_from(page_size).unwrap();
        let mut init = make_test_init(k);
        init.page_size = page_size;
        init.oti.f = u64::from(k) * u64::from(page_size);
        init.oti.t = page_size;
        init.oti.z = wal_fec_source_block_count(k);
        let pages: Vec<Vec<u8>> = (0..k)
            .map(|i| {
                (0..page_size)
                    .map(|b| u8::try_from((i * 31 + b * 7) % 251).unwrap())
                    .collect()
            })
            .collect();
        init.source_page_xxh3_128 = build_source_page_hashes(&pages);
        let meta = WalFecGroupMeta::from_init(init).expect("meta");
        assert_eq!(meta.oti.z, 3);
        let symbols = generate_wal_fec_repair_symbols(&meta, &pages).expect("repair symbols");
        assert_eq!(symbols.len(), 3 * usize::try_from(meta.r_repair).unwrap());
        assert!(WalFecGroupRecord::new(meta.clone(), symbols.clone()).is_ok());
        for block in meta.source_blocks() {
            let first = usize::try_from(block.first).unwrap();
            let block_pages = &pages[first..first + usize::try_from(block.k).unwrap()];
            let encoder = asupersync::raptorq::systematic::SystematicEncoder::new(
                block_pages,
                symbol_len,
                derive_repair_seed(&meta, block.sbn),
            )
            .expect("page-width encoder");
            for j in 0..meta.r_repair {
                let symbol = symbols
                    .iter()
                    .find(|symbol| symbol.esi == block.repair_esi(j))
                    .expect("the block's repair symbol");
                assert_eq!(
                    symbol.symbol_data,
                    encoder.repair_symbol(block.k + j),
                    "block {} repair {j}",
                    block.sbn
                );
            }
        }
        // The layout binds each symbol to its block: reordering is refused.
        let mut swapped = symbols.clone();
        swapped.swap(0, 2);
        assert!(WalFecGroupRecord::new(meta.clone(), swapped).is_err());

        // Decode: each block loses r of its frames and is rebuilt from its own
        // repairs; one more loss in a single block is not decodable.
        let blocks = meta.source_blocks();
        let lost = |index: u32| {
            blocks
                .iter()
                .any(|block| index >= block.first && index - block.first < meta.r_repair)
        };
        let mut available: Vec<(u32, Vec<u8>)> = (0..k)
            .filter(|index| !lost(*index))
            .map(|index| {
                let (block, local) = meta.source_block_of(index).expect("block");
                (
                    block.packed_esi(local),
                    pages[usize::try_from(index).unwrap()].clone(),
                )
            })
            .collect();
        available.extend(
            symbols
                .iter()
                .map(|symbol| (symbol.esi, symbol.symbol_data.clone())),
        );
        assert_eq!(
            wal_fec_raptorq_decode(&meta, &available).expect("decode"),
            pages
        );
        let (block_one, _) = meta.source_block_of(blocks[1].first).expect("block 1");
        let one_more = available
            .iter()
            .position(|(esi, _)| *esi == block_one.packed_esi(meta.r_repair))
            .expect("a surviving block 1 source");
        available.remove(one_more);
        assert!(block_short_of_symbols(&meta, &available).is_some_and(|block| block.sbn == 1));
        assert!(wal_fec_raptorq_decode(&meta, &available).is_err());
    }

    /// bd-w4pr1.7 round 3: the coefficient cache serves groups whose seeds
    /// differ from the one that filled it, and every (K, r) shape gets its
    /// own rows. Each symbol is compared with a fresh page-width encoder
    /// built with that group's own seed, so a cache keyed without K or
    /// without r, or a RaptorQ encoder that starts using its seed, fails.
    #[test]
    fn test_cached_repair_coefficients_serve_groups_with_other_seeds() {
        for k in [1_usize, 2, 3, 7] {
            let k_esi = u32::try_from(k).unwrap();
            assert_eq!(
                wal_fec_repair_coefficients(k, 0x0123_4567_89AB_CDEF, k_esi..k_esi + 3),
                wal_fec_repair_coefficients(k, 0xFEDC_BA98_7654_3210, k_esi..k_esi + 3),
                "repair coefficients must not depend on the encoder seed (k={k})"
            );
        }

        let mut state = 0x2545_F491_4F6C_DD1D_u64;
        let mut next_byte = || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state.to_le_bytes()[5]
        };
        let page_size = 4096_u32;
        let mut seeds = BTreeMap::<(u32, u32), Vec<u64>>::new();
        for round in 0..2_u32 {
            for (k, r_repair) in [(1_u32, 2_u32), (2, 2), (1, 3), (3, 2), (2, 1), (1, 2)] {
                let mut init = make_test_init(k);
                init.r_repair = r_repair;
                // Another frame range and salt each round: another seed.
                init.start_frame_no = 1 + round * 100;
                init.end_frame_no = init.start_frame_no + k - 1;
                init.wal_salt1 ^= round + 1;
                let pages: Vec<Vec<u8>> = (0..k)
                    .map(|_| (0..page_size).map(|_| next_byte()).collect())
                    .collect();
                init.source_page_xxh3_128 = build_source_page_hashes(&pages);
                let meta = WalFecGroupMeta::from_init(init).expect("meta");
                let seed = derive_repair_seed(&meta, 0);
                seeds.entry((k, r_repair)).or_default().push(seed);
                let encoder = asupersync::raptorq::systematic::SystematicEncoder::new(
                    &pages,
                    page_size as usize,
                    seed,
                )
                .expect("page-width encoder");
                let symbols =
                    generate_wal_fec_repair_symbols(&meta, &pages).expect("repair symbols");
                assert_eq!(symbols.len(), r_repair as usize);
                for (index, symbol) in symbols.iter().enumerate() {
                    let esi = k + u32::try_from(index).unwrap();
                    assert_eq!(symbol.esi, esi);
                    assert_eq!(
                        symbol.symbol_data,
                        encoder.repair_symbol(esi),
                        "round={round} k={k} r={r_repair} esi={esi}"
                    );
                }
            }
        }
        // Rounds used different seeds for every shape, so the later groups
        // of each shape were served rows another seed had filled.
        assert!(
            seeds
                .values()
                .all(|shape_seeds| shape_seeds.len() >= 2
                    && shape_seeds.first() != shape_seeds.last()),
            "{seeds:?}"
        );
        assert!(
            lock_unpoisoned(&WAL_FEC_REPAIR_COEFFICIENTS).contains_key(&(1, 1, 3)),
            "a one-page, two-repair-symbol group is cached"
        );
    }

    #[test]
    fn test_meta_roundtrip() {
        let init = make_test_init(3);
        let meta = WalFecGroupMeta::from_init(init).expect("from_init");
        let serialized = meta.to_record_bytes();
        let deserialized =
            WalFecGroupMeta::from_record_bytes(&serialized).expect("from_record_bytes");

        assert_eq!(meta, deserialized, "bead_id={BEAD_ID_2HA1} case=roundtrip");
        eprintln!(
            "DEBUG bead_id={BEAD_ID_2HA1} case=meta_roundtrip serialized_len={}",
            serialized.len()
        );
    }

    #[test]
    fn test_meta_magic() {
        let init = make_test_init(2);
        let meta = WalFecGroupMeta::from_init(init).expect("from_init");

        assert_eq!(
            meta.magic, WAL_FEC_GROUP_META_MAGIC,
            "bead_id={BEAD_ID_2HA1} case=magic expected=FSQLWFEC"
        );
        assert_eq!(
            &meta.magic, b"FSQLWFEC",
            "bead_id={BEAD_ID_2HA1} case=magic_bytes"
        );

        // Serialized form also starts with magic.
        let bytes = meta.to_record_bytes();
        assert_eq!(
            &bytes[..8],
            b"FSQLWFEC",
            "bead_id={BEAD_ID_2HA1} case=serialized_magic"
        );
    }

    #[test]
    fn test_meta_invariant_k_source() {
        let mut init = make_test_init(3);
        // Break invariant: k_source != frame span.
        init.k_source = 99;
        let result = WalFecGroupMeta::from_init(init);
        assert!(
            result.is_err(),
            "bead_id={BEAD_ID_2HA1} case=k_source_mismatch expected=Err"
        );
        eprintln!(
            "INFO bead_id={BEAD_ID_2HA1} case=invariant_k_source error={}",
            result.unwrap_err()
        );
    }

    #[test]
    fn test_meta_invariant_page_numbers_len() {
        let mut init = make_test_init(3);
        // Break invariant: page_numbers.len != k_source.
        init.page_numbers.push(999);
        let result = WalFecGroupMeta::from_init(init);
        assert!(
            result.is_err(),
            "bead_id={BEAD_ID_2HA1} case=page_numbers_len_mismatch expected=Err"
        );
        eprintln!(
            "WARN bead_id={BEAD_ID_2HA1} case=invariant_page_numbers_len error={}",
            result.unwrap_err()
        );
    }

    #[test]
    fn test_meta_invariant_xxh3_len() {
        let mut init = make_test_init(3);
        // Break invariant: source_page_xxh3_128.len != k_source.
        init.source_page_xxh3_128.pop();
        let result = WalFecGroupMeta::from_init(init);
        assert!(
            result.is_err(),
            "bead_id={BEAD_ID_2HA1} case=xxh3_len_mismatch expected=Err"
        );
        eprintln!(
            "WARN bead_id={BEAD_ID_2HA1} case=invariant_xxh3_len error={}",
            result.unwrap_err()
        );
    }

    #[test]
    fn test_meta_checksum_valid() {
        let init = make_test_init(4);
        let meta = WalFecGroupMeta::from_init(init).expect("from_init");
        let serialized = meta.to_record_bytes();

        // Deserialization validates checksum internally.
        let result = WalFecGroupMeta::from_record_bytes(&serialized);
        assert!(result.is_ok(), "bead_id={BEAD_ID_2HA1} case=checksum_valid");
        eprintln!(
            "INFO bead_id={BEAD_ID_2HA1} case=checksum_valid checksum={:#018x}",
            meta.checksum
        );
    }

    #[test]
    fn test_meta_checksum_corrupt() {
        let init = make_test_init(4);
        let meta = WalFecGroupMeta::from_init(init).expect("from_init");
        let mut serialized = meta.to_record_bytes();

        // Flip one bit in wal_salt1 (bytes 12..16) — no invariant checks on salt
        // fields, so this corruption is detected only by checksum mismatch.
        serialized[12] ^= 0x01;

        let result = WalFecGroupMeta::from_record_bytes(&serialized);
        let err = result.expect_err("bead_id={BEAD_ID_2HA1} case=checksum_corrupt expected=Err");
        let msg = err.to_string();
        assert!(
            msg.contains("checksum mismatch"),
            "bead_id={BEAD_ID_2HA1} case=checksum_corrupt expected checksum error, got: {msg}"
        );
        eprintln!("ERROR bead_id={BEAD_ID_2HA1} case=checksum_corrupt error={err}");
    }

    #[test]
    fn test_recovery_reason_codes_are_stable() {
        let base = WalFecRecoveryLog {
            group_id: WalFecGroupId {
                wal_salt1: 1,
                wal_salt2: 2,
                end_frame_no: 3,
            },
            recovery_enabled: true,
            outcome_is_recovered: true,
            fallback_reason: None,
            validated_source_symbols: 5,
            validated_repair_symbols: 1,
            required_symbols: 6,
            available_symbols: 6,
            recovered_frame_nos: vec![2],
            corruption_observations: 1,
            decode_attempted: true,
            decode_succeeded: true,
        };

        assert_eq!(recovery_outcome_code(&base), "recovered");
        assert_eq!(recovery_reason_code_for_log(&base), "decode_recovered");
        assert!(repair_attempt_for_log(&base));

        let mut fast_path = base.clone();
        fast_path.decode_attempted = false;
        fast_path.corruption_observations = 0;
        assert_eq!(recovery_reason_code_for_log(&fast_path), "intact_fast_path");

        let mut truncated = base.clone();
        truncated.outcome_is_recovered = false;
        truncated.fallback_reason = Some(WalFecRecoveryFallbackReason::InsufficientSymbols);
        assert_eq!(recovery_outcome_code(&truncated), "truncate_before_group");
        assert_eq!(
            recovery_reason_code_for_log(&truncated),
            WalFecRecoveryFallbackReason::InsufficientSymbols.reason_code()
        );
    }

    #[test]
    fn test_symbol_state_serialization_includes_required_fields() {
        let log = WalFecRecoveryLog {
            group_id: WalFecGroupId {
                wal_salt1: 10,
                wal_salt2: 20,
                end_frame_no: 30,
            },
            recovery_enabled: true,
            outcome_is_recovered: false,
            fallback_reason: Some(WalFecRecoveryFallbackReason::DecodeFailed),
            validated_source_symbols: 2,
            validated_repair_symbols: 1,
            required_symbols: 6,
            available_symbols: 3,
            recovered_frame_nos: Vec::new(),
            corruption_observations: 2,
            decode_attempted: true,
            decode_succeeded: false,
        };

        let symbol_state = symbol_state_for_log(&log);
        assert!(symbol_state.contains("source_validated=2/6"));
        assert!(symbol_state.contains("repair_validated=1"));
        assert!(symbol_state.contains("available=3"));
        assert!(symbol_state.contains("required=6"));
        assert!(symbol_state.contains("decode_attempted=true"));
        assert!(symbol_state.contains("decode_succeeded=false"));
    }

    /// Build deterministic source pages of `page_size` bytes each.
    #[allow(clippy::cast_possible_truncation)]
    fn make_source_pages(k: u32, page_size: u32) -> Vec<Vec<u8>> {
        let ps = page_size as usize;
        (0..k)
            .map(|i| {
                (0..ps)
                    .map(|j| ((i as usize * 37 + j * 13 + 7) % 256) as u8)
                    .collect()
            })
            .collect()
    }

    #[allow(clippy::cast_possible_truncation)]
    fn make_test_init_with_hashes(k: u32, source_pages: &[Vec<u8>]) -> WalFecGroupMetaInit {
        let page_size = source_pages[0].len() as u32;
        WalFecGroupMetaInit {
            wal_salt1: 0x1234_5678,
            wal_salt2: 0xABCD_EF01,
            start_frame_no: 1,
            end_frame_no: k,
            db_size_pages: 100,
            page_size,
            k_source: k,
            r_repair: 2,
            oti: Oti {
                f: u64::from(k) * u64::from(page_size),
                al: 0,
                t: page_size,
                z: 1,
                n: 1,
            },
            object_id: ObjectId::from_bytes([0xAA; 16]),
            page_numbers: (1..=k).collect(),
            source_page_xxh3_128: build_source_page_hashes(source_pages),
        }
    }

    #[test]
    fn test_raptorq_encode_produces_valid_symbols() {
        let k = 4_u32;
        let page_size = 4096_u32;
        let source_pages = make_source_pages(k, page_size);
        let init = make_test_init_with_hashes(k, &source_pages);
        let meta = WalFecGroupMeta::from_init(init).expect("from_init");

        let symbols =
            generate_wal_fec_repair_symbols_inner(&meta, &source_pages, None, None, Duration::ZERO)
                .expect("encode should succeed")
                .expect("should not be cancelled");

        assert_eq!(symbols.len(), 2, "expected r_repair=2 repair symbols");
        for (i, sym) in symbols.iter().enumerate() {
            assert_eq!(
                sym.symbol_data.len(),
                page_size as usize,
                "repair symbol {i} size"
            );
            let expected_esi = k + u32::try_from(i).expect("i fits u32");
            assert_eq!(sym.esi, expected_esi, "repair symbol {i} ESI");
        }
    }

    #[test]
    fn test_raptorq_encode_decode_roundtrip_all_source() {
        // When all source symbols are available, decode should still succeed.
        // Use enough repair symbols to satisfy the decoder's internal constraint
        // matrix requirements (LDPC + HDPC parity checks).
        let k = 4_u32;
        let page_size = 512_u32;
        let source_pages = make_source_pages(k, page_size);
        let mut init = make_test_init_with_hashes(k, &source_pages);
        init.r_repair = 8;
        let meta = WalFecGroupMeta::from_init(init).expect("from_init");

        let repair_symbols =
            generate_wal_fec_repair_symbols_inner(&meta, &source_pages, None, None, Duration::ZERO)
                .expect("encode")
                .expect("not cancelled");

        // Build (esi, data) pairs: all source + all repair.
        let mut all_symbols: Vec<(u32, Vec<u8>)> = source_pages
            .iter()
            .enumerate()
            .map(|(i, page)| (u32::try_from(i).expect("i fits u32"), page.clone()))
            .collect();
        for sym in &repair_symbols {
            all_symbols.push((sym.esi, sym.symbol_data.clone()));
        }

        let decoded = wal_fec_raptorq_decode(&meta, &all_symbols)
            .expect("decode with all symbols should succeed");

        for (i, original) in source_pages.iter().enumerate() {
            assert_eq!(&decoded[i], original, "decoded source page {i} mismatch");
        }
    }

    #[test]
    fn test_raptorq_encode_decode_roundtrip_with_corruption() {
        // Lose one source page, recover from remaining source + repair symbols.
        // Use generous repair count to satisfy decoder constraint matrix.
        let k = 4_u32;
        let page_size = 512_u32;
        let r_repair = 8_u32; // Need enough repair symbols for recovery
        let source_pages = make_source_pages(k, page_size);
        let mut init = make_test_init_with_hashes(k, &source_pages);
        init.r_repair = r_repair;
        let meta = WalFecGroupMeta::from_init(init).expect("from_init");

        let repair_symbols =
            generate_wal_fec_repair_symbols_inner(&meta, &source_pages, None, None, Duration::ZERO)
                .expect("encode")
                .expect("not cancelled");

        // Simulate losing source page 1: only provide pages 0, 2, 3 + all repair.
        let mut available_symbols: Vec<(u32, Vec<u8>)> = Vec::new();
        for (i, page) in source_pages.iter().enumerate() {
            if i != 1 {
                available_symbols.push((u32::try_from(i).expect("i fits u32"), page.clone()));
            }
        }
        for sym in &repair_symbols {
            available_symbols.push((sym.esi, sym.symbol_data.clone()));
        }

        let decoded = wal_fec_raptorq_decode(&meta, &available_symbols)
            .expect("decode should recover missing page");

        for (i, original) in source_pages.iter().enumerate() {
            assert_eq!(
                &decoded[i], original,
                "decoded source page {i} mismatch (page 1 was lost)"
            );
        }
    }

    #[test]
    fn test_raptorq_encode_deterministic() {
        // Same inputs produce identical repair symbols.
        let k = 3_u32;
        let page_size = 512_u32;
        let source_pages = make_source_pages(k, page_size);
        let init = make_test_init_with_hashes(k, &source_pages);
        let meta = WalFecGroupMeta::from_init(init).expect("from_init");

        let symbols1 =
            generate_wal_fec_repair_symbols_inner(&meta, &source_pages, None, None, Duration::ZERO)
                .expect("encode 1")
                .expect("not cancelled");

        let symbols2 =
            generate_wal_fec_repair_symbols_inner(&meta, &source_pages, None, None, Duration::ZERO)
                .expect("encode 2")
                .expect("not cancelled");

        assert_eq!(symbols1.len(), symbols2.len());
        for (i, (s1, s2)) in symbols1.iter().zip(symbols2.iter()).enumerate() {
            assert_eq!(
                s1.symbol_data, s2.symbol_data,
                "repair symbol {i} not deterministic"
            );
        }
    }

    #[test]
    fn test_raptorq_telemetry_records_metrics_and_events() {
        let _guard = telemetry_test_lock();
        reset_raptorq_repair_telemetry();

        let group_id = WalFecGroupId {
            wal_salt1: 0xAA11_BB22,
            wal_salt2: 0xCC33_DD44,
            end_frame_no: 42,
        };
        let log = WalFecRecoveryLog {
            group_id,
            recovery_enabled: true,
            outcome_is_recovered: true,
            fallback_reason: None,
            validated_source_symbols: 4,
            validated_repair_symbols: 2,
            required_symbols: 6,
            available_symbols: 6,
            recovered_frame_nos: vec![40, 41],
            corruption_observations: 1,
            decode_attempted: true,
            decode_succeeded: true,
        };
        record_raptorq_recovery_log(&log, Duration::from_micros(75));

        let metrics = raptorq_repair_metrics_snapshot();
        assert_eq!(metrics.repairs_total, 1);
        assert_eq!(metrics.repairs_failed, 0);
        assert_eq!(metrics.symbols_reclaimed, 2);
        assert_eq!(metrics.budget_utilization_pct, 100);
        assert_eq!(metrics.severity_histogram.two_to_five, 1);
        assert_eq!(metrics.wal_health_score, 81);

        let events = raptorq_repair_events_snapshot(10);
        assert_eq!(events.len(), 1);
        let event = &events[0];
        assert_eq!(event.frame_id, 42);
        assert_eq!(event.symbols_lost, 2);
        assert_eq!(event.symbols_used, 6);
        assert!(event.repair_success);
        assert_eq!(event.severity_bucket, WalFecRepairSeverityBucket::TwoToFive);
        assert_eq!(event.budget_utilization_pct, 100);
    }

    #[test]
    fn test_raptorq_telemetry_health_penalizes_failures() {
        let _guard = telemetry_test_lock();
        reset_raptorq_repair_telemetry();

        let success_group = WalFecGroupId {
            wal_salt1: 1,
            wal_salt2: 2,
            end_frame_no: 10,
        };
        let success = WalFecRecoveryLog {
            group_id: success_group,
            recovery_enabled: true,
            outcome_is_recovered: true,
            fallback_reason: None,
            validated_source_symbols: 5,
            validated_repair_symbols: 1,
            required_symbols: 6,
            available_symbols: 6,
            recovered_frame_nos: vec![9],
            corruption_observations: 0,
            decode_attempted: true,
            decode_succeeded: true,
        };
        record_raptorq_recovery_log(&success, Duration::from_micros(50));

        let failed_group = WalFecGroupId {
            wal_salt1: 3,
            wal_salt2: 4,
            end_frame_no: 20,
        };
        let failed = WalFecRecoveryLog {
            group_id: failed_group,
            recovery_enabled: true,
            outcome_is_recovered: false,
            fallback_reason: Some(WalFecRecoveryFallbackReason::InsufficientSymbols),
            validated_source_symbols: 2,
            validated_repair_symbols: 2,
            required_symbols: 6,
            available_symbols: 4,
            recovered_frame_nos: Vec::new(),
            corruption_observations: 2,
            decode_attempted: true,
            decode_succeeded: false,
        };
        record_raptorq_recovery_log(&failed, Duration::from_micros(90));
        record_raptorq_recovery_log(&failed, Duration::from_micros(120));

        let metrics = raptorq_repair_metrics_snapshot();
        assert_eq!(metrics.repairs_total, 3);
        assert_eq!(metrics.repairs_failed, 2);
        assert!(metrics.wal_health_score < 100);
        assert_eq!(metrics.severity_histogram.one, 1);
        assert_eq!(metrics.severity_histogram.two_to_five, 2);
    }

    #[test]
    fn test_raptorq_telemetry_histogram_buckets() {
        let _guard = telemetry_test_lock();
        reset_raptorq_repair_telemetry();

        let samples = [
            (1_u32, WalFecRepairSeverityBucket::One),
            (3_u32, WalFecRepairSeverityBucket::TwoToFive),
            (8_u32, WalFecRepairSeverityBucket::SixToTen),
            (12_u32, WalFecRepairSeverityBucket::ElevenPlus),
        ];

        for (idx, (loss, expected_bucket)) in samples.iter().enumerate() {
            let group_id = WalFecGroupId {
                wal_salt1: 10 + u32::try_from(idx).expect("small index"),
                wal_salt2: 20 + u32::try_from(idx).expect("small index"),
                end_frame_no: 30 + u32::try_from(idx).expect("small index"),
            };
            let log = WalFecRecoveryLog {
                group_id,
                recovery_enabled: true,
                outcome_is_recovered: true,
                fallback_reason: None,
                validated_source_symbols: 20_u32.saturating_sub(*loss),
                validated_repair_symbols: *loss,
                required_symbols: 20,
                available_symbols: 20,
                recovered_frame_nos: vec![group_id.end_frame_no],
                corruption_observations: 0,
                decode_attempted: true,
                decode_succeeded: true,
            };
            record_raptorq_recovery_log(&log, Duration::from_micros(30));

            let events = raptorq_repair_events_snapshot(1);
            let event = events
                .last()
                .expect("latest event must be present after recording");
            assert_eq!(event.severity_bucket, *expected_bucket);
        }

        let metrics = raptorq_repair_metrics_snapshot();
        assert_eq!(metrics.severity_histogram.one, 1);
        assert_eq!(metrics.severity_histogram.two_to_five, 1);
        assert_eq!(metrics.severity_histogram.six_to_ten, 1);
        assert_eq!(metrics.severity_histogram.eleven_plus, 1);
    }

    #[test]
    fn test_telemetry_lock_holds_back_recordings_of_other_threads() {
        // bd-9gg4f: a recovery that another test records while a telemetry
        // test holds the lock lands only after the lock is released, so it
        // cannot change the counts that test asserts.
        let guard = telemetry_test_lock();
        reset_raptorq_repair_telemetry();
        let (about_to_record, recording) = std::sync::mpsc::channel();
        let other = std::thread::spawn(move || {
            let group_id = WalFecGroupId {
                wal_salt1: 77,
                wal_salt2: 78,
                end_frame_no: 79,
            };
            let log = WalFecRecoveryLog {
                group_id,
                recovery_enabled: true,
                outcome_is_recovered: true,
                fallback_reason: None,
                validated_source_symbols: 19,
                validated_repair_symbols: 1,
                required_symbols: 20,
                available_symbols: 20,
                recovered_frame_nos: vec![group_id.end_frame_no],
                corruption_observations: 0,
                decode_attempted: true,
                decode_succeeded: true,
            };
            about_to_record.send(()).expect("signal the test");
            record_raptorq_recovery_log(&log, Duration::from_micros(10));
        });
        recording
            .recv()
            .expect("the other thread reaches its recording");
        std::thread::sleep(Duration::from_millis(100));
        assert!(
            !other.is_finished(),
            "another thread recorded while a telemetry test held the lock"
        );
        assert_eq!(raptorq_repair_metrics_snapshot().repairs_total, 0);
        drop(guard);
        other
            .join()
            .expect("the other thread records once the lock is free");
    }

    #[test]
    fn test_raptorq_repair_evidence_chain_and_capacity() {
        let _guard = telemetry_test_lock();
        reset_raptorq_repair_telemetry();

        let first_group = WalFecGroupId {
            wal_salt1: 0x0A0A_0B0B,
            wal_salt2: 0x0C0C_0D0D,
            end_frame_no: 101,
        };
        let first_log = WalFecRecoveryLog {
            group_id: first_group,
            recovery_enabled: true,
            outcome_is_recovered: true,
            fallback_reason: None,
            validated_source_symbols: 5,
            validated_repair_symbols: 1,
            required_symbols: 6,
            available_symbols: 6,
            recovered_frame_nos: vec![100, 101],
            corruption_observations: 1,
            decode_attempted: true,
            decode_succeeded: true,
        };
        // The real byte-derived witness travels alongside the log via the
        // `_with_witness` entry point (production passes the decode proof's).
        let first_witness = WalFecRepairWitnessTriple {
            corrupted_hash_blake3: [0x11_u8; 32],
            repaired_hash_blake3: [0x22_u8; 32],
            expected_hash_blake3: [0x22_u8; 32],
        };
        record_raptorq_recovery_log_with_witness(
            &first_log,
            first_witness,
            Duration::from_micros(10),
        );

        let second_group = WalFecGroupId {
            wal_salt1: 0x1A1A_1B1B,
            wal_salt2: 0x1C1C_1D1D,
            end_frame_no: 202,
        };
        let second_log = WalFecRecoveryLog {
            group_id: second_group,
            recovery_enabled: true,
            outcome_is_recovered: false,
            fallback_reason: Some(WalFecRecoveryFallbackReason::InsufficientSymbols),
            validated_source_symbols: 2,
            validated_repair_symbols: 2,
            required_symbols: 6,
            available_symbols: 4,
            recovered_frame_nos: Vec::new(),
            corruption_observations: 2,
            decode_attempted: true,
            decode_succeeded: false,
        };
        record_raptorq_recovery_log(&second_log, Duration::from_micros(25));

        let cards = raptorq_repair_evidence_snapshot(0);
        assert_eq!(cards.len(), 2);
        assert_eq!(cards[0].ledger_epoch, 1);
        assert_eq!(cards[1].ledger_epoch, 2);
        assert_ne!(cards[0].chain_hash, cards[1].chain_hash);
        assert!(cards[0].monotonic_timestamp_ns > 0);
        assert!(cards[0].wall_clock_unix_ns > 0);
        assert_eq!(cards[0].frame_id, first_group.end_frame_no);
        assert_eq!(cards[1].frame_id, second_group.end_frame_no);
        assert_eq!(cards[0].confidence_per_mille, 1_000);
        assert_eq!(cards[1].confidence_per_mille, 666);
        // The evidence card carries the byte-derived content witness verbatim
        // (no relabelled telemetry digest): corrupted != expected proves
        // corruption was observed, repaired == expected proves the recovered
        // bytes matched their fingerprints.
        assert_eq!(cards[0].witness.corrupted_hash_blake3, [0x11_u8; 32]);
        assert_eq!(cards[0].witness.repaired_hash_blake3, [0x22_u8; 32]);
        assert_eq!(cards[0].witness.expected_hash_blake3, [0x22_u8; 32]);
        assert_ne!(
            cards[0].witness.corrupted_hash_blake3,
            cards[0].witness.expected_hash_blake3
        );
    }

    #[test]
    fn test_raptorq_repair_evidence_query_filters() {
        let _guard = telemetry_test_lock();
        reset_raptorq_repair_telemetry();

        let logs = [
            WalFecRecoveryLog {
                group_id: WalFecGroupId {
                    wal_salt1: 11,
                    wal_salt2: 12,
                    end_frame_no: 301,
                },
                recovery_enabled: true,
                outcome_is_recovered: true,
                fallback_reason: None,
                validated_source_symbols: 9,
                validated_repair_symbols: 1,
                required_symbols: 10,
                available_symbols: 10,
                recovered_frame_nos: vec![301],
                corruption_observations: 0,
                decode_attempted: true,
                decode_succeeded: true,
            },
            WalFecRecoveryLog {
                group_id: WalFecGroupId {
                    wal_salt1: 21,
                    wal_salt2: 22,
                    end_frame_no: 302,
                },
                recovery_enabled: true,
                outcome_is_recovered: true,
                fallback_reason: None,
                validated_source_symbols: 7,
                validated_repair_symbols: 3,
                required_symbols: 10,
                available_symbols: 10,
                recovered_frame_nos: vec![302],
                corruption_observations: 1,
                decode_attempted: true,
                decode_succeeded: true,
            },
            WalFecRecoveryLog {
                group_id: WalFecGroupId {
                    wal_salt1: 31,
                    wal_salt2: 32,
                    end_frame_no: 303,
                },
                recovery_enabled: true,
                outcome_is_recovered: true,
                fallback_reason: None,
                validated_source_symbols: 1,
                validated_repair_symbols: 9,
                required_symbols: 10,
                available_symbols: 10,
                recovered_frame_nos: vec![303],
                corruption_observations: 3,
                decode_attempted: true,
                decode_succeeded: true,
            },
        ];
        for log in &logs {
            record_raptorq_recovery_log(log, Duration::from_micros(15));
        }

        let cards = raptorq_repair_evidence_snapshot(0);
        assert_eq!(cards.len(), 3);

        let by_frame = query_raptorq_repair_evidence(&WalFecRepairEvidenceQuery {
            frame_id: Some(302),
            ..WalFecRepairEvidenceQuery::default()
        });
        assert_eq!(by_frame.len(), 1);
        assert_eq!(by_frame[0].frame_id, 302);

        let by_severity = query_raptorq_repair_evidence(&WalFecRepairEvidenceQuery {
            severity_bucket: Some(WalFecRepairSeverityBucket::SixToTen),
            ..WalFecRepairEvidenceQuery::default()
        });
        assert_eq!(by_severity.len(), 1);
        assert_eq!(by_severity[0].frame_id, 303);

        let min_time = cards
            .first()
            .map(|card| card.wall_clock_unix_ns)
            .expect("evidence cards should include timestamps");
        let max_time = cards
            .last()
            .map(|card| card.wall_clock_unix_ns)
            .expect("evidence cards should include timestamps");
        let by_time = query_raptorq_repair_evidence(&WalFecRepairEvidenceQuery {
            wall_clock_start_ns: Some(min_time),
            wall_clock_end_ns: Some(max_time),
            ..WalFecRepairEvidenceQuery::default()
        });
        assert_eq!(by_time.len(), 3);

        let limited = query_raptorq_repair_evidence(&WalFecRepairEvidenceQuery {
            limit: Some(2),
            ..WalFecRepairEvidenceQuery::default()
        });
        assert_eq!(limited.len(), 2);
        assert_eq!(limited[0].frame_id, 302);
        assert_eq!(limited[1].frame_id, 303);
    }

    // -- Pure-logic tests for untested public API surface --

    #[test]
    fn test_wal_fec_path_for_wal_dash_suffix() {
        let path = wal_fec_path_for_wal(Path::new("/tmp/test.db-wal"));
        assert_eq!(path, PathBuf::from("/tmp/test.db-wal-fec"));
    }

    #[test]
    fn test_wal_fec_path_for_wal_dot_suffix() {
        let path = wal_fec_path_for_wal(Path::new("/tmp/test.wal"));
        assert_eq!(path, PathBuf::from("/tmp/test.wal-fec"));
    }

    #[test]
    fn test_wal_fec_path_for_wal_no_wal_suffix() {
        let path = wal_fec_path_for_wal(Path::new("/tmp/test.db"));
        assert_eq!(path, PathBuf::from("/tmp/test.db.wal-fec"));
    }

    #[test]
    fn test_build_source_page_hashes_deterministic() {
        let pages = vec![vec![0xAA; 4096], vec![0xBB; 4096]];
        let hashes1 = build_source_page_hashes(&pages);
        let hashes2 = build_source_page_hashes(&pages);
        assert_eq!(hashes1, hashes2);
        assert_eq!(hashes1.len(), 2);
    }

    #[test]
    fn test_build_source_page_hashes_empty() {
        let hashes = build_source_page_hashes(&[]);
        assert!(hashes.is_empty());
    }

    #[test]
    fn test_build_source_page_hashes_distinct_pages_produce_distinct_hashes() {
        let pages = vec![vec![0x00; 4096], vec![0xFF; 4096]];
        let hashes = build_source_page_hashes(&pages);
        assert_ne!(hashes[0], hashes[1]);
    }

    #[test]
    fn test_verify_salt_binding_match() {
        let meta = WalFecGroupMeta::from_init(make_test_init(2)).expect("from_init");
        let salts = WalSalts {
            salt1: 0x1234_5678,
            salt2: 0xABCD_EF01,
        };
        assert!(meta.verify_salt_binding(salts).is_ok());
    }

    #[test]
    fn test_verify_salt_binding_mismatch_salt1() {
        let meta = WalFecGroupMeta::from_init(make_test_init(2)).expect("from_init");
        let salts = WalSalts {
            salt1: 0xDEAD_BEEF,
            salt2: 0xABCD_EF01,
        };
        let err = meta.verify_salt_binding(salts);
        assert!(err.is_err());
        assert!(err.unwrap_err().to_string().contains("salt mismatch"));
    }

    #[test]
    fn test_verify_salt_binding_mismatch_salt2() {
        let meta = WalFecGroupMeta::from_init(make_test_init(2)).expect("from_init");
        let salts = WalSalts {
            salt1: 0x1234_5678,
            salt2: 0x0000_0000,
        };
        assert!(meta.verify_salt_binding(salts).is_err());
    }

    #[test]
    fn test_group_record_new_wrong_repair_count() {
        let meta = WalFecGroupMeta::from_init(make_test_init(2)).expect("from_init");
        let result = WalFecGroupRecord::new(meta, vec![]);
        assert!(result.is_err());
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("repair symbol count")
        );
    }

    #[test]
    fn test_group_record_new_wrong_object_id() {
        let meta = WalFecGroupMeta::from_init(make_test_init(1)).expect("from_init");
        let bad_symbol = SymbolRecord {
            esi: meta.k_source,
            object_id: ObjectId::from_bytes([0xBB; 16]),
            oti: meta.oti,
            flags: SymbolRecordFlags::empty(),
            symbol_data: vec![0; meta.page_size as usize],
            frame_xxh3: 0,
            auth_tag: [0; 16],
        };
        let bad_symbol2 = SymbolRecord {
            esi: meta.k_source + 1,
            object_id: ObjectId::from_bytes([0xBB; 16]),
            oti: meta.oti,
            flags: SymbolRecordFlags::empty(),
            symbol_data: vec![0; meta.page_size as usize],
            frame_xxh3: 0,
            auth_tag: [0; 16],
        };
        let result = WalFecGroupRecord::new(meta, vec![bad_symbol, bad_symbol2]);
        assert!(result.is_err());
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("object_id mismatch")
        );
    }

    #[test]
    fn test_group_record_new_wrong_esi() {
        let meta = WalFecGroupMeta::from_init(make_test_init(1)).expect("from_init");
        let sym = SymbolRecord {
            esi: 999,
            object_id: meta.object_id,
            oti: meta.oti,
            flags: SymbolRecordFlags::empty(),
            symbol_data: vec![0; meta.page_size as usize],
            frame_xxh3: 0,
            auth_tag: [0; 16],
        };
        let sym2 = SymbolRecord {
            esi: 1000,
            object_id: meta.object_id,
            oti: meta.oti,
            flags: SymbolRecordFlags::empty(),
            symbol_data: vec![0; meta.page_size as usize],
            frame_xxh3: 0,
            auth_tag: [0; 16],
        };
        let result = WalFecGroupRecord::new(meta, vec![sym, sym2]);
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("ESI"));
    }

    #[test]
    fn test_group_id_display() {
        let id = WalFecGroupId {
            wal_salt1: 1,
            wal_salt2: 2,
            end_frame_no: 42,
        };
        assert_eq!(format!("{id}"), "(1, 2, 42)");
    }

    #[test]
    fn test_severity_bucket_as_str_roundtrip() {
        let buckets = [
            WalFecRepairSeverityBucket::One,
            WalFecRepairSeverityBucket::TwoToFive,
            WalFecRepairSeverityBucket::SixToTen,
            WalFecRepairSeverityBucket::ElevenPlus,
        ];
        for bucket in buckets {
            let s = bucket.as_str();
            let parsed: WalFecRepairSeverityBucket = s.parse().expect(s);
            assert_eq!(parsed, bucket);
        }
    }

    #[test]
    fn test_severity_bucket_from_str_aliases() {
        assert_eq!(
            "one".parse::<WalFecRepairSeverityBucket>().unwrap(),
            WalFecRepairSeverityBucket::One
        );
        assert_eq!(
            "two-to-five".parse::<WalFecRepairSeverityBucket>().unwrap(),
            WalFecRepairSeverityBucket::TwoToFive
        );
        assert_eq!(
            "six_to_ten".parse::<WalFecRepairSeverityBucket>().unwrap(),
            WalFecRepairSeverityBucket::SixToTen
        );
        assert_eq!(
            "eleven_plus".parse::<WalFecRepairSeverityBucket>().unwrap(),
            WalFecRepairSeverityBucket::ElevenPlus
        );
        assert!("unknown".parse::<WalFecRepairSeverityBucket>().is_err());
    }

    #[test]
    fn test_severity_histogram_bump_all_buckets() {
        let mut hist = WalFecRepairSeverityHistogram::default();
        assert_eq!(hist.one, 0);
        hist.bump(WalFecRepairSeverityBucket::One);
        hist.bump(WalFecRepairSeverityBucket::One);
        hist.bump(WalFecRepairSeverityBucket::TwoToFive);
        hist.bump(WalFecRepairSeverityBucket::SixToTen);
        hist.bump(WalFecRepairSeverityBucket::ElevenPlus);
        hist.bump(WalFecRepairSeverityBucket::ElevenPlus);
        assert_eq!(hist.one, 2);
        assert_eq!(hist.two_to_five, 1);
        assert_eq!(hist.six_to_ten, 1);
        assert_eq!(hist.eleven_plus, 2);
    }

    #[test]
    fn test_evidence_card_hex_methods() {
        let card = WalFecRepairEvidenceCard {
            group_id: WalFecGroupId {
                wal_salt1: 1,
                wal_salt2: 2,
                end_frame_no: 10,
            },
            frame_id: 10,
            wal_file_offset_bytes: None,
            monotonic_timestamp_ns: 0,
            wall_clock_unix_ns: 0,
            corruption_signature_blake3: [0xAB; 32],
            bit_error_pattern: None,
            repair_source: WalFecRepairSource::WalRepairSymbols,
            symbols_used: 2,
            validated_source_symbols: 1,
            validated_repair_symbols: 1,
            required_symbols: 2,
            available_symbols: 2,
            witness: WalFecRepairWitnessTriple {
                corrupted_hash_blake3: [0; 32],
                repaired_hash_blake3: [0; 32],
                expected_hash_blake3: [0; 32],
            },
            repair_latency_ns: 0,
            confidence_per_mille: 1000,
            severity_bucket: WalFecRepairSeverityBucket::One,
            ledger_epoch: 0,
            chain_hash: [0xFF; 32],
        };
        assert_eq!(card.chain_hash_hex().len(), 64);
        assert!(card.chain_hash_hex().chars().all(|c| c == 'f'));
        assert_eq!(card.corruption_signature_hex().len(), 64);
        assert!(
            card.corruption_signature_hex()
                .chars()
                .all(|c| c == 'a' || c == 'b')
        );
    }

    #[test]
    fn test_repair_source_as_str() {
        assert_eq!(
            WalFecRepairSource::WalRepairSymbols.as_str(),
            "wal_repair_symbols"
        );
        assert_eq!(
            WalFecRepairSource::SnapshotRepairSymbols.as_str(),
            "snapshot_repair_symbols"
        );
        assert_eq!(
            WalFecRepairSource::WalAndSnapshotRepairSymbols.as_str(),
            "wal_and_snapshot_repair_symbols"
        );
    }

    #[test]
    fn test_recovery_log_from_recovered_outcome() {
        let group_id = WalFecGroupId {
            wal_salt1: 10,
            wal_salt2: 20,
            end_frame_no: 5,
        };
        let proof = WalFecDecodeProof {
            group_id,
            required_symbols: 3,
            available_symbols: 4,
            validated_source_symbols: 2,
            validated_repair_symbols: 2,
            corruption_observations: 1,
            decode_attempted: true,
            decode_succeeded: true,
            recovered_frame_nos: vec![3, 4],
            fallback_reason: None,
            content_witness: WalFecRepairWitnessTriple::zeroed(),
        };
        let meta = WalFecGroupMeta::from_init(make_test_init(3)).expect("from_init");
        let outcome = WalFecRecoveryOutcome::Recovered(WalFecRecoveredGroup {
            meta,
            recovered_pages: vec![vec![0; 4096]; 3],
            recovered_frame_nos: vec![3, 4],
            db_size_pages: 100,
            decode_proof: proof,
        });
        let log = recovery_log_from_outcome(group_id, &outcome, true);
        assert!(log.outcome_is_recovered);
        assert!(log.recovery_enabled);
        assert!(log.fallback_reason.is_none());
        assert_eq!(log.validated_source_symbols, 2);
        assert_eq!(log.validated_repair_symbols, 2);
        assert_eq!(log.recovered_frame_nos, vec![3, 4]);
        assert!(log.decode_attempted);
        assert!(log.decode_succeeded);
    }

    #[test]
    fn test_recovery_log_from_truncate_outcome() {
        let group_id = WalFecGroupId {
            wal_salt1: 10,
            wal_salt2: 20,
            end_frame_no: 5,
        };
        let proof = WalFecDecodeProof {
            group_id,
            required_symbols: 3,
            available_symbols: 1,
            validated_source_symbols: 1,
            validated_repair_symbols: 0,
            corruption_observations: 2,
            decode_attempted: false,
            decode_succeeded: false,
            recovered_frame_nos: vec![],
            fallback_reason: Some(WalFecRecoveryFallbackReason::InsufficientSymbols),
            content_witness: WalFecRepairWitnessTriple::zeroed(),
        };
        let outcome = WalFecRecoveryOutcome::TruncateBeforeGroup {
            truncate_before_frame_no: 3,
            decode_proof: proof,
        };
        let log = recovery_log_from_outcome(group_id, &outcome, true);
        assert!(!log.outcome_is_recovered);
        assert_eq!(
            log.fallback_reason,
            Some(WalFecRecoveryFallbackReason::InsufficientSymbols)
        );
        assert_eq!(log.available_symbols, 1);
        assert!(!log.decode_attempted);
    }

    #[test]
    fn test_recovery_fallback_reason_codes_all_variants() {
        let variants = [
            (
                WalFecRecoveryFallbackReason::MissingSidecarGroup,
                "missing_sidecar_group",
            ),
            (
                WalFecRecoveryFallbackReason::SidecarUnreadable,
                "sidecar_unreadable",
            ),
            (WalFecRecoveryFallbackReason::SaltMismatch, "salt_mismatch"),
            (
                WalFecRecoveryFallbackReason::InsufficientSymbols,
                "insufficient_symbols",
            ),
            (WalFecRecoveryFallbackReason::DecodeFailed, "decode_failed"),
            (
                WalFecRecoveryFallbackReason::DecodedPayloadMismatch,
                "decoded_payload_mismatch",
            ),
            (
                WalFecRecoveryFallbackReason::RecoveryDisabled,
                "recovery_disabled",
            ),
        ];
        for (variant, expected_code) in variants {
            assert_eq!(variant.reason_code(), expected_code);
        }
    }

    #[test]
    fn test_meta_from_init_rejects_zero_start_frame() {
        let mut init = make_test_init(2);
        init.start_frame_no = 0;
        init.k_source = 0;
        assert!(WalFecGroupMeta::from_init(init).is_err());
    }

    #[test]
    fn test_meta_from_init_rejects_end_before_start() {
        let mut init = make_test_init(3);
        init.start_frame_no = 5;
        init.end_frame_no = 3;
        assert!(WalFecGroupMeta::from_init(init).is_err());
    }

    #[test]
    fn test_meta_from_init_rejects_zero_r_repair() {
        let mut init = make_test_init(2);
        init.r_repair = 0;
        assert!(WalFecGroupMeta::from_init(init).is_err());
    }

    #[test]
    fn test_meta_from_init_rejects_zero_db_size() {
        let mut init = make_test_init(2);
        init.db_size_pages = 0;
        assert!(WalFecGroupMeta::from_init(init).is_err());
    }

    #[test]
    fn test_recovery_config_default_enabled() {
        let config = WalFecRecoveryConfig::default();
        assert!(config.recovery_enabled);
    }

    #[test]
    fn test_repair_pipeline_config_default() {
        let config = WalFecRepairPipelineConfig::default();
        assert_eq!(config.queue_capacity, 64);
        assert_eq!(config.per_symbol_delay, Duration::ZERO);
    }

    #[test]
    fn wal_fec_group_id_display_hash_eq() {
        use std::collections::HashSet;
        let a = WalFecGroupId {
            wal_salt1: 1,
            wal_salt2: 2,
            end_frame_no: 10,
        };
        let b = WalFecGroupId {
            wal_salt1: 1,
            wal_salt2: 2,
            end_frame_no: 11,
        };
        assert_ne!(a, b);
        let copied = a;
        assert_eq!(copied, a);
        let display = format!("{a}");
        assert_eq!(display, "(1, 2, 10)");
        let mut set = HashSet::new();
        set.insert(a);
        set.insert(b);
        assert_eq!(set.len(), 2);
    }

    #[test]
    fn wal_fec_recovery_fallback_reason_all_variants() {
        let variants = [
            (
                WalFecRecoveryFallbackReason::MissingSidecarGroup,
                "missing_sidecar_group",
            ),
            (
                WalFecRecoveryFallbackReason::SidecarUnreadable,
                "sidecar_unreadable",
            ),
            (WalFecRecoveryFallbackReason::SaltMismatch, "salt_mismatch"),
            (
                WalFecRecoveryFallbackReason::InsufficientSymbols,
                "insufficient_symbols",
            ),
            (WalFecRecoveryFallbackReason::DecodeFailed, "decode_failed"),
            (
                WalFecRecoveryFallbackReason::DecodedPayloadMismatch,
                "decoded_payload_mismatch",
            ),
            (
                WalFecRecoveryFallbackReason::RecoveryDisabled,
                "recovery_disabled",
            ),
        ];
        for (v, code) in &variants {
            assert_eq!(v.reason_code(), *code);
            let copied = *v;
            assert_eq!(copied, *v);
        }
        let dbg = format!("{:?}", WalFecRecoveryFallbackReason::SaltMismatch);
        assert!(dbg.contains("SaltMismatch"));
    }

    #[test]
    fn wal_fec_repair_severity_bucket_as_str_and_from_str() {
        assert_eq!(WalFecRepairSeverityBucket::One.as_str(), "1");
        assert_eq!(WalFecRepairSeverityBucket::TwoToFive.as_str(), "2-5");
        assert_eq!(WalFecRepairSeverityBucket::SixToTen.as_str(), "6-10");
        assert_eq!(WalFecRepairSeverityBucket::ElevenPlus.as_str(), "11+");
        assert_eq!(
            "1".parse::<WalFecRepairSeverityBucket>().unwrap(),
            WalFecRepairSeverityBucket::One
        );
        assert_eq!(
            "two-to-five".parse::<WalFecRepairSeverityBucket>().unwrap(),
            WalFecRepairSeverityBucket::TwoToFive
        );
        assert!("invalid".parse::<WalFecRepairSeverityBucket>().is_err());
    }

    #[test]
    fn wal_fec_repair_source_all_variants_debug_copy_eq() {
        let variants = [
            WalFecRepairSource::WalRepairSymbols,
            WalFecRepairSource::SnapshotRepairSymbols,
            WalFecRepairSource::WalAndSnapshotRepairSymbols,
        ];
        for (i, v) in variants.iter().enumerate() {
            let copied = *v;
            assert_eq!(copied, *v);
            for (j, w) in variants.iter().enumerate() {
                assert_eq!(i == j, v == w);
            }
        }
        let dbg = format!("{:?}", WalFecRepairSource::SnapshotRepairSymbols);
        assert!(dbg.contains("SnapshotRepairSymbols"));
    }

    #[test]
    fn wal_fec_repair_pipeline_config_default_and_copy() {
        let cfg = WalFecRepairPipelineConfig::default();
        assert_eq!(cfg.queue_capacity, 64);
        assert_eq!(cfg.per_symbol_delay, Duration::ZERO);
        let copied = cfg;
        assert_eq!(copied, cfg);
        let dbg = format!("{cfg:?}");
        assert!(dbg.contains("WalFecRepairPipelineConfig"));
    }

    #[test]
    fn wal_fec_repair_pipeline_stats_default_all_zero() {
        let stats = WalFecRepairPipelineStats::default();
        assert_eq!(stats.pending_jobs, 0);
        assert_eq!(stats.completed_jobs, 0);
        assert_eq!(stats.failed_jobs, 0);
        assert_eq!(stats.canceled_jobs, 0);
        assert_eq!(stats.max_pending_jobs, 0);
        let copied = stats;
        assert_eq!(copied, stats);
    }

    #[test]
    fn wal_frame_candidate_clone_eq_debug() {
        let c = WalFrameCandidate {
            frame_no: 7,
            page_data: vec![0xAB; 16],
        };
        let cloned = c.clone();
        assert_eq!(cloned, c);
        assert_eq!(c.frame_no, 7);
        assert_eq!(c.page_data.len(), 16);
        let dbg = format!("{c:?}");
        assert!(dbg.contains("WalFrameCandidate"));
    }

    #[test]
    fn wal_fec_decode_proof_clone_eq_debug() {
        let proof = WalFecDecodeProof {
            group_id: WalFecGroupId {
                wal_salt1: 1,
                wal_salt2: 2,
                end_frame_no: 4,
            },
            required_symbols: 4,
            available_symbols: 6,
            validated_source_symbols: 4,
            validated_repair_symbols: 2,
            corruption_observations: 0,
            decode_attempted: true,
            decode_succeeded: true,
            recovered_frame_nos: vec![1, 2, 3, 4],
            fallback_reason: None,
            content_witness: WalFecRepairWitnessTriple::zeroed(),
        };
        let cloned = proof.clone();
        assert_eq!(cloned, proof);
        assert!(proof.decode_succeeded);
        assert_eq!(proof.recovered_frame_nos.len(), 4);
        let dbg = format!("{proof:?}");
        assert!(dbg.contains("WalFecDecodeProof"));
    }

    /// bd-sid3o: a session of N commits loaded and validated the whole sidecar
    /// once per commit (quadratic). The worker now carries the group map
    /// between ranges and reloads only when the file was replaced or its
    /// appended suffix is unusable.
    #[cfg(all(unix, feature = "native"))]
    #[test]
    fn test_committed_ranges_reuse_the_sidecar_group_map() {
        use crate::test_support::FutureResultTestExt as _;
        use crate::wal::WalFile;
        use fsqlite_types::flags::{SyncFlags, VfsOpenFlags};
        use fsqlite_vfs::traits::Vfs as _;

        let dir = tempdir().expect("tempdir");
        let wal_path = dir.path().join("reuse.db-wal");
        let sidecar_path = wal_fec_path_for_wal(&wal_path);
        let cx = Cx::default();
        let vfs = fsqlite_vfs::UnixVfs::new();
        let flags = VfsOpenFlags::READWRITE | VfsOpenFlags::CREATE | VfsOpenFlags::WAL;
        let (file, _) = vfs.open(&cx, Some(&wal_path), flags).expect("open WAL");
        let salts = WalSalts {
            salt1: 0x5151_D30D,
            salt2: 0x0BAD_F00D,
        };
        let mut wal = WalFile::create(&cx, file, 4096, 0, salts).expect("create WAL");
        let commit = |wal: &mut WalFile<_>, page: u32| {
            let previous_checksum = wal.running_checksum();
            let data = vec![u8::try_from(page % 251).unwrap(); 4096];
            wal.append_frame(&cx, page, &data, page)
                .expect("append commit frame");
            wal.sync(&cx, SyncFlags::NORMAL).expect("sync WAL");
            WalFecCommittedRange {
                wal_path: wal_path.clone(),
                header: *wal.header(),
                start_frame_no: page,
                end_frame_no: page,
                previous_checksum,
                end_checksum: wal.running_checksum(),
                repair_symbols: 2,
            }
        };
        let diagnostics = WalFecRepairDiagnostics {
            pipeline_id: 0,
            queue_capacity: 1,
            rejected_admissions: AtomicUsize::new(0),
            processed_groups: AtomicUsize::new(0),
        };
        let cancel = AtomicBool::new(false);
        let process = |range: &WalFecCommittedRange,
                       cache: &Mutex<Option<CommittedRangeSidecarCache>>| {
            let outcome = process_committed_wal_range(
                range,
                &cx,
                &cancel,
                Duration::ZERO,
                &diagnostics,
                cache,
                &AtomicU64::new(0),
            )
            .expect("process committed range");
            assert_eq!(outcome, WalFecWorkOutcome::Completed);
        };
        let loads = || FULL_SIDECAR_LOADS.with(std::cell::Cell::get);
        let groups = || {
            scan_wal_fec(&sidecar_path)
                .expect("scan sidecar")
                .groups
                .len()
        };

        // Twenty commits through one worker: one whole-file load in total.
        let cache = Mutex::new(None);
        let before = loads();
        for page in 1..=20 {
            let range = commit(&mut wal, page);
            process(&range, &cache);
        }
        assert_eq!(
            loads() - before,
            1,
            "the group map is carried between ranges"
        );
        assert_eq!(groups(), 20);

        // Another worker appends a group: this worker scans only the suffix,
        // and then knows that group (re-processing its range appends nothing).
        let peer_range = commit(&mut wal, 21);
        process(&peer_range, &Mutex::new(None));
        let before = loads();
        process(&peer_range, &cache);
        assert_eq!(
            loads() - before,
            0,
            "an appended suffix is scanned, not the file"
        );
        assert_eq!(groups(), 21, "the peer's group is recognised as durable");

        // Replacement (retirement, tail repair, header migration) renames a new
        // file in place: the cached map is discarded.
        let bytes = fs::read(&sidecar_path).unwrap();
        let permissions = fs::metadata(&sidecar_path).unwrap().permissions();
        replace_wal_fec_sidecar(&sidecar_path, permissions, |output| {
            output.write_all(&bytes)?;
            Ok(())
        })
        .unwrap();
        let before = loads();
        let range = commit(&mut wal, 22);
        process(&range, &cache);
        assert_eq!(loads() - before, 1, "a replaced sidecar is reloaded");
        assert_eq!(groups(), 22);

        // A torn append is repaired by the whole-file load, not trusted.
        fs::OpenOptions::new()
            .append(true)
            .open(&sidecar_path)
            .unwrap()
            .write_all(&[0xFF, 0x00, 0x00])
            .unwrap();
        let before = loads();
        let range = commit(&mut wal, 23);
        process(&range, &cache);
        assert_eq!(
            loads() - before,
            1,
            "a torn suffix forces the whole-file load"
        );
        let scan = scan_wal_fec(&sidecar_path).unwrap();
        assert!(
            !scan.truncated_tail,
            "the whole-file load replaced the torn tail"
        );
        assert_eq!(scan.groups.len(), 23);

        // A failed or canceled range leaves no cache behind.
        let range = commit(&mut wal, 24);
        cancel.store(true, Ordering::SeqCst);
        let outcome = process_committed_wal_range(
            &range,
            &cx,
            &cancel,
            Duration::ZERO,
            &diagnostics,
            &cache,
            &AtomicU64::new(0),
        )
        .unwrap();
        assert_eq!(outcome, WalFecWorkOutcome::Canceled);
        cancel.store(false, Ordering::SeqCst);
        let before = loads();
        process(&range, &cache);
        assert!(loads() - before <= 1);
        assert_eq!(groups(), 24);
    }

    /// bd-w4pr1.7 lever 4b: the worker keeps one sidecar append descriptor
    /// between ranges, and only while the path still names its inode. A
    /// sidecar replaced by rename gets a new descriptor; the replaced inode
    /// gets no record.
    #[cfg(all(unix, feature = "native"))]
    #[test]
    fn test_committed_ranges_keep_one_sidecar_append_descriptor() {
        use crate::test_support::FutureResultTestExt as _;
        use crate::wal::WalFile;
        use fsqlite_types::flags::{SyncFlags, VfsOpenFlags};
        use fsqlite_vfs::traits::Vfs as _;

        let dir = tempdir().expect("tempdir");
        let wal_path = dir.path().join("keep.db-wal");
        let sidecar_path = wal_fec_path_for_wal(&wal_path);
        let cx = Cx::default();
        let vfs = fsqlite_vfs::UnixVfs::new();
        let flags = VfsOpenFlags::READWRITE | VfsOpenFlags::CREATE | VfsOpenFlags::WAL;
        let (file, _) = vfs.open(&cx, Some(&wal_path), flags).expect("open WAL");
        let salts = WalSalts {
            salt1: 0x4B45_4550,
            salt2: 0x0D15_C0DE,
        };
        let mut wal = WalFile::create(&cx, file, 4096, 0, salts).expect("create WAL");
        let commit = |wal: &mut WalFile<_>, page: u32| {
            let previous_checksum = wal.running_checksum();
            let data = vec![u8::try_from(page % 251).unwrap(); 4096];
            wal.append_frame(&cx, page, &data, page)
                .expect("append commit frame");
            wal.sync(&cx, SyncFlags::NORMAL).expect("sync WAL");
            WalFecCommittedRange {
                wal_path: wal_path.clone(),
                header: *wal.header(),
                start_frame_no: page,
                end_frame_no: page,
                previous_checksum,
                end_checksum: wal.running_checksum(),
                repair_symbols: 2,
            }
        };
        let diagnostics = WalFecRepairDiagnostics {
            pipeline_id: 0,
            queue_capacity: 1,
            rejected_admissions: AtomicUsize::new(0),
            processed_groups: AtomicUsize::new(0),
        };
        let cancel = AtomicBool::new(false);
        let process = |range: &WalFecCommittedRange,
                       cache: &Mutex<Option<CommittedRangeSidecarCache>>| {
            let outcome = process_committed_wal_range(
                range,
                &cx,
                &cancel,
                Duration::ZERO,
                &diagnostics,
                cache,
                &AtomicU64::new(0),
            )
            .expect("process committed range");
            assert_eq!(outcome, WalFecWorkOutcome::Completed);
        };
        let opens = || SIDECAR_APPEND_OPENS.with(std::cell::Cell::get);
        let groups = || {
            scan_wal_fec(&sidecar_path)
                .expect("scan sidecar")
                .groups
                .len()
        };
        let cached_len = |cache: &Mutex<Option<CommittedRangeSidecarCache>>| {
            lock_unpoisoned(cache).as_ref().map(|cached| cached.len)
        };

        // Twelve ranges through one worker: one append descriptor, and the
        // cache's length is the file's.
        let cache = Mutex::new(None);
        let before = opens();
        for page in 1..=12 {
            let range = commit(&mut wal, page);
            process(&range, &cache);
        }
        assert_eq!(
            opens() - before,
            1,
            "one append descriptor for twelve ranges"
        );
        assert_eq!(groups(), 12);
        assert_eq!(
            cached_len(&cache),
            Some(fs::metadata(&sidecar_path).unwrap().len()),
            "the cached length is the file's"
        );

        // A range whose group is already durable appends nothing and keeps
        // the descriptor and the length.
        let range = commit(&mut wal, 13);
        process(&range, &Mutex::new(None));
        let before = opens();
        process(&range, &cache);
        assert_eq!(opens() - before, 0);
        assert_eq!(groups(), 13);
        assert_eq!(
            cached_len(&cache),
            Some(fs::metadata(&sidecar_path).unwrap().len())
        );

        // Replace the sidecar by rename, as retirement, tail repair and header
        // migration do. The next range must append to the new inode through a
        // new descriptor; the replaced inode keeps exactly its old bytes.
        let replaced = fs::File::open(&sidecar_path).expect("hold the replaced inode");
        let replaced_len = replaced.metadata().unwrap().len();
        let bytes = fs::read(&sidecar_path).unwrap();
        let permissions = fs::metadata(&sidecar_path).unwrap().permissions();
        replace_wal_fec_sidecar(&sidecar_path, permissions, |output| {
            output.write_all(&bytes)?;
            Ok(())
        })
        .unwrap();
        let before = opens();
        let range = commit(&mut wal, 14);
        process(&range, &cache);
        assert_eq!(
            opens() - before,
            1,
            "a replaced sidecar gets a new descriptor"
        );
        assert_eq!(groups(), 14, "the record is in the file the path names");
        assert_eq!(
            replaced.metadata().unwrap().len(),
            replaced_len,
            "the replaced inode got no record"
        );
        let before = opens();
        let range = commit(&mut wal, 15);
        process(&range, &cache);
        assert_eq!(opens() - before, 0, "the new descriptor is kept");
        assert_eq!(groups(), 15);
        assert_eq!(
            cached_len(&cache),
            Some(fs::metadata(&sidecar_path).unwrap().len())
        );
    }

    /// bd-w4pr1.7 lever 4b: one `-wal` descriptor per job, whose generation
    /// checks keep the open-by-path meaning: the path must still name the
    /// descriptor's inode, and that inode's header must be the generation's.
    #[cfg(all(unix, feature = "native"))]
    #[test]
    fn test_wal_fec_source_wal_checks_follow_the_path() {
        use crate::test_support::FutureResultTestExt as _;
        use crate::wal::WalFile;
        use fsqlite_types::flags::{SyncFlags, VfsOpenFlags};
        use fsqlite_vfs::traits::Vfs as _;

        let dir = tempdir().expect("tempdir");
        let wal_path = dir.path().join("source.db-wal");
        let cx = Cx::default();
        let vfs = fsqlite_vfs::UnixVfs::new();
        let flags = VfsOpenFlags::READWRITE | VfsOpenFlags::CREATE | VfsOpenFlags::WAL;
        let (file, _) = vfs.open(&cx, Some(&wal_path), flags).expect("open WAL");
        let salts = WalSalts {
            salt1: 0x5052_4345,
            salt2: 0x0000_0042,
        };
        let mut wal = WalFile::create(&cx, file, 4096, 0, salts).expect("create WAL");
        wal.append_frame(&cx, 1, &[7_u8; 4096], 1)
            .expect("append frame");
        wal.sync(&cx, SyncFlags::NORMAL).expect("sync WAL");
        let header = *wal.header();

        let source = WalFecSourceWal::open_if_generation_matches(&wal_path, header)
            .expect("open source")
            .expect("generation matches");
        assert!(source.generation_matches(&wal_path, header).unwrap());
        let mut frame = vec![0_u8; crate::WAL_FRAME_HEADER_SIZE + 4096];
        source.read_exact_at(&mut frame, 32).expect("read frame 1");
        assert_eq!(WalFrameHeader::from_bytes(&frame).unwrap().page_number, 1);
        assert!(
            frame[crate::WAL_FRAME_HEADER_SIZE..]
                .iter()
                .all(|&b| b == 7)
        );

        // Another generation's header is refused at open.
        let mut other = header;
        other.salts.salt2 ^= 1;
        assert!(
            WalFecSourceWal::open_if_generation_matches(&wal_path, other)
                .unwrap()
                .is_none()
        );

        // The path renamed to another inode with byte-identical contents: the
        // descriptor's own header still matches, but the path no longer names
        // it, so the check refuses as reopening by path would not.
        let copy = dir.path().join("source.db-wal.copy");
        fs::copy(&wal_path, &copy).unwrap();
        fs::rename(&copy, &wal_path).unwrap();
        assert!(
            wal_fec_generation_matches(&wal_path, header).unwrap(),
            "the new inode has the same header bytes"
        );
        assert!(
            !source.generation_matches(&wal_path, header).unwrap(),
            "another inode at the path is a mismatch"
        );
        let fresh = WalFecSourceWal::open_if_generation_matches(&wal_path, header)
            .unwrap()
            .expect("the new inode matches when opened by path");

        // An in-place header rewrite (a reset) is seen through the descriptor.
        let mut bytes = fs::read(&wal_path).unwrap();
        bytes[16] ^= 0xFF;
        fs::OpenOptions::new()
            .write(true)
            .open(&wal_path)
            .unwrap()
            .write_all(&bytes[..crate::WAL_HEADER_SIZE])
            .unwrap();
        assert!(!fresh.generation_matches(&wal_path, header).unwrap());

        // A missing path is a mismatch, not an error.
        fs::remove_file(&wal_path).unwrap();
        assert!(!fresh.generation_matches(&wal_path, header).unwrap());
    }

    /// A WAL-FEC group is one commit, and RaptorQ cannot encode a source
    /// block beyond `WAL_FEC_MAX_SOURCE_SYMBOLS`: asupersync's encoder panics
    /// ("unsupported source block size K=84641"), and with `panic = "abort"`
    /// every process that opened such a WAL aborted in restart catch-up.
    /// Oversized commits now get no repair group; later commits still do.
    #[cfg(all(unix, feature = "native"))]
    #[test]
    fn test_commit_beyond_raptorq_source_block_limit_is_skipped_not_fatal() {
        use crate::test_support::FutureResultTestExt as _;
        use crate::wal::WalFile;
        use fsqlite_types::flags::{SyncFlags, VfsOpenFlags};
        use fsqlite_vfs::traits::Vfs as _;

        let dir = tempdir().expect("tempdir");
        let wal_path = dir.path().join("huge.db-wal");
        let sidecar_path = wal_fec_path_for_wal(&wal_path);
        let cx = Cx::default();
        let vfs = fsqlite_vfs::UnixVfs::new();
        let flags = VfsOpenFlags::READWRITE | VfsOpenFlags::CREATE | VfsOpenFlags::WAL;
        let (file, _) = vfs.open(&cx, Some(&wal_path), flags).expect("open WAL");
        let salts = WalSalts {
            salt1: 0x0BAD_5EED,
            salt2: 0x5151_0001,
        };
        let page_size = 512_usize;
        let mut wal = WalFile::create(&cx, file, u32::try_from(page_size).unwrap(), 0, salts)
            .expect("create WAL");
        let previous_checksum = wal.running_checksum();
        let huge = WAL_FEC_MAX_SOURCE_SYMBOLS + 1;
        for page in 1..=huge {
            let data = vec![u8::try_from(page % 251).unwrap(); page_size];
            let db_size = if page == huge { huge } else { 0 };
            wal.append_frame(&cx, page, &data, db_size)
                .expect("append oversized-commit frame");
        }
        for page in 1..=2_u32 {
            let data = vec![0xA5_u8; page_size];
            let db_size = if page == 2 { huge } else { 0 };
            wal.append_frame(&cx, page, &data, db_size)
                .expect("append small-commit frame");
        }
        wal.sync(&cx, SyncFlags::NORMAL).expect("sync WAL");
        let range = WalFecCommittedRange {
            wal_path: wal_path.clone(),
            header: *wal.header(),
            start_frame_no: 1,
            end_frame_no: huge + 2,
            previous_checksum,
            end_checksum: wal.running_checksum(),
            repair_symbols: 2,
        };
        let diagnostics = WalFecRepairDiagnostics {
            pipeline_id: 0,
            queue_capacity: 1,
            rejected_admissions: AtomicUsize::new(0),
            processed_groups: AtomicUsize::new(0),
        };
        let outcome = process_committed_wal_range(
            &range,
            &cx,
            &AtomicBool::new(false),
            Duration::ZERO,
            &diagnostics,
            &Mutex::new(None),
            &AtomicU64::new(0),
        )
        .expect("an oversized commit is skipped, not fatal");
        assert_eq!(outcome, WalFecWorkOutcome::Completed);
        let groups = scan_wal_fec(&sidecar_path).expect("scan sidecar").groups;
        assert_eq!(groups.len(), 1, "only the small commit gets a repair group");
        assert_eq!(
            (groups[0].meta.start_frame_no, groups[0].meta.end_frame_no),
            (huge + 1, huge + 2)
        );

        // Metadata, the encoder and the decoder refuse such a block instead
        // of panicking (sidecar metadata is untrusted input).
        let mut meta = groups[0].meta.clone();
        meta.start_frame_no = 1;
        meta.end_frame_no = huge;
        meta.k_source = huge;
        meta.oti.f = u64::from(huge) * u64::from(meta.page_size);
        meta.page_numbers = (1..=huge).collect();
        meta.source_page_xxh3_128 = vec![meta.source_page_xxh3_128[0]; meta.page_numbers.len()];
        let limit = |result: Result<()>| {
            let error = result.expect_err("an oversized source block is refused");
            assert!(
                error.to_string().contains("source block") || error.to_string().contains("K="),
                "unexpected refusal: {error}"
            );
        };
        limit(WalFecGroupMeta::from_record_bytes(&meta.to_record_bytes()).map(|_| ()));
        limit(wal_fec_raptorq_decode(&meta, &[]).map(|_| ()));
        limit(generate_wal_fec_repair_symbols(&meta, &[]).map(|_| ()));
    }
}
