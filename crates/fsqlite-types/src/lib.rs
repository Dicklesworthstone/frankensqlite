#![cfg_attr(
    all(
        feature = "nightly-simd",
        target_arch = "x86_64",
        not(target_arch = "wasm32")
    ),
    feature(portable_simd)
)]

pub mod btree_layout;
pub mod cx;
pub mod ecs;
pub mod encoding;
pub mod eprocess;
pub mod flags;
pub mod glossary;
pub mod limits;
pub mod obligation;
pub mod opcode;
pub mod qsbr;
pub mod record;
pub mod record_coder_pacbayes;
pub mod serial_type;
pub mod sync_primitives;
pub mod value;

pub use cx::Cx;
pub use ecs::{
    ObjectId, PayloadHash, SYMBOL_RECORD_MAGIC, SYMBOL_RECORD_VERSION, SymbolReadPath,
    SymbolRecord, SymbolRecordError, SymbolRecordFlags, SystematicLayoutError,
    layout_systematic_run, reconstruct_systematic_happy_path, recover_object_with_fallback,
    source_symbol_count, validate_systematic_run,
};
pub use eprocess::{
    EProcessConfig, EProcessDecision, EProcessOracle, EProcessSignal, EProcessSnapshot,
    EProcessTelemetryBridge,
};
pub use glossary::{
    ArcCache, BtreeRef, Budget, COMMIT_MARKER_RECORD_V1_SIZE, ColumnIdx, CommitCapsule,
    CommitMarker, CommitProof, CommitSeq, DecodeProof, DependencyEdge, EpochId, IdempotencyKey,
    IndexId, IntentFootprint, IntentLog, IntentOp, IntentOpKind, OTI_WIRE_SIZE, OperatingMode, Oti,
    Outcome, PageHistory, PageVersion, RangeKey, ReadWitness, RebaseBinaryOp, RebaseExpr,
    RebaseUnaryOp, Region, RemoteCap, RootManifest, RowId, RowIdAllocator, RowIdExhausted,
    RowIdMode, Saga, SchemaEpoch, SemanticKeyKind, SemanticKeyRef, Snapshot, StructuralEffects,
    SymbolAuthMasterKeyCap, SymbolValidityWindow, TableId, TxnEpoch, TxnId, TxnSlot, TxnToken,
    VersionPointer, WitnessIndexSegment, WitnessKey, WriteWitness,
};
pub use value::{SmallText, SqliteValue};

use std::fmt;
use std::future::Future;
use std::num::NonZeroU32;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};

/// Box a future, building it in this function's stack frame.
///
/// In an unoptimized build every temporary gets its own stack slot, so
/// `Box::pin(self.execute_x(..)).await` written in a large `async fn` reserves
/// the full size of every future it boxes, summed over all of them: the
/// statement dispatcher reserved 2 MiB that way, more than the default thread
/// stack (bd-w4pr1.28). Built here, a future's temporary lives only while this
/// call runs. Optimized builds inline this to `Box::pin`.
pub fn boxed_future<F: Future>(make: impl FnOnce() -> F) -> Pin<Box<F>> {
    Box::pin(make())
}

/// [`boxed_future`] in builds with debug assertions; elsewhere `make()` as is.
///
/// With debug assertions it keeps an awaited future out of a large caller's
/// stack frame; elsewhere the future is awaited inline exactly as
/// `make().await`, with no allocation, so hot paths keep their release code.
/// For futures a hot path awaits directly: the VDBE interpreter's cursor
/// operations and the statement paths in fsqlite-core. Never inlined in debug
/// builds, so the future is built in this frame, not the caller's.
#[cfg(debug_assertions)]
#[inline(never)]
pub fn lean_future<F: Future>(make: impl FnOnce() -> F) -> Pin<Box<F>> {
    Box::pin(make())
}

/// Release form of [`lean_future`]: the future itself, awaited inline.
#[cfg(not(debug_assertions))]
#[inline]
pub fn lean_future<F: Future>(make: impl FnOnce() -> F) -> F {
    make()
}

/// How deleted content is scrubbed from the current database page image.
///
/// This is SQLite's `PRAGMA secure_delete` policy. Historical WAL frames,
/// snapshots and external backups are outside the policy's scope.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub enum SecureDeleteMode {
    /// Leave deleted content in unused page space.
    #[default]
    Off,
    /// Scrub deleted cells and pages returned to the freelist.
    On,
    /// Scrub cells in modified B-tree pages, without writing freelist leaves.
    Fast,
}

impl SecureDeleteMode {
    /// Whether a modified B-tree page must erase the removed cell bytes.
    #[must_use]
    pub const fn scrubs_cells(self) -> bool {
        !matches!(self, Self::Off)
    }

    /// Whether returning a page to the freelist must also erase its image.
    #[must_use]
    pub const fn scrubs_freed_pages(self) -> bool {
        matches!(self, Self::On)
    }
}

/// A page number in the database file.
///
/// Page numbers are 1-based (page 0 does not exist). Page 1 is the database
/// header page. The maximum page count is `u32::MAX - 1` (4,294,967,294).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[repr(transparent)]
pub struct PageNumber(NonZeroU32);

impl PageNumber {
    /// Page 1 is the database header page containing the file header and the
    /// schema table root.
    pub const ONE: Self = Self(NonZeroU32::MIN);

    /// Create a new page number from a raw u32.
    ///
    /// Returns `None` if `n` is 0 (page 0 does not exist in SQLite) or
    /// `u32::MAX` (outside SQLite's maximum page count).
    #[inline]
    pub const fn new(n: u32) -> Option<Self> {
        if n == u32::MAX {
            None
        } else {
            match NonZeroU32::new(n) {
                Some(v) => Some(Self(v)),
                None => None,
            }
        }
    }

    /// Get the raw u32 value.
    #[inline]
    pub const fn get(self) -> u32 {
        self.0.get()
    }
}

impl fmt::Display for PageNumber {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl serde::Serialize for PageNumber {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        serializer.serialize_u32(self.get())
    }
}

impl<'de> serde::Deserialize<'de> for PageNumber {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let raw = <u32 as serde::Deserialize>::deserialize(deserializer)?;
        Self::new(raw).ok_or_else(|| {
            serde::de::Error::invalid_value(
                serde::de::Unexpected::Unsigned(u64::from(raw)),
                &"a SQLite page number in 1..=4294967294",
            )
        })
    }
}

impl TryFrom<u32> for PageNumber {
    type Error = InvalidPageNumber;

    fn try_from(value: u32) -> Result<Self, Self::Error> {
        Self::new(value).ok_or(InvalidPageNumber)
    }
}

/// Fast identity hasher for `PageNumber` keys in lock/commit tables.
///
/// Page numbers are already well-distributed u32 values, so we skip
/// hashing entirely and use the raw value directly.
#[derive(Default)]
pub struct PageNumberHasher(u64);

impl std::hash::Hasher for PageNumberHasher {
    fn write(&mut self, _: &[u8]) {
        // PageNumber's Hash impl calls write_u32 (via NonZeroU32). If this
        // method is reached, the hasher is being misused with a non-u32 key.
        debug_assert!(false, "PageNumberHasher only supports write_u32");
    }

    fn write_u32(&mut self, n: u32) {
        self.0 = u64::from(n);
    }

    fn finish(&self) -> u64 {
        self.0
    }
}

/// BuildHasher for `PageNumberHasher`.
pub type PageNumberBuildHasher = std::hash::BuildHasherDefault<PageNumberHasher>;

/// Hasher for `PageNumber` keys of a transaction's read cache.
///
/// For a map that is asked for many pages it does not hold, next to a run of
/// pages it does: a transaction's read cache is asked for every page a scan
/// reads once it is full (bd-read-miss-path-cost-w8msq).
///
/// The hash is the page number itself in its low 57 bits, with a
/// multiplicative (Fibonacci) mix of the page number in its top 7 bits.
/// hashbrown, the table behind `std::collections::HashMap`, places a key by
/// the hash's low bits and tags its bucket with the top 7 bits; a lookup then
/// compares keys only in the probed buckets whose tag matches. The identity
/// hash of [`PageNumberHasher`] gives every page the tag 0, so a lookup there
/// compares the key of every full bucket it probes: a page missing from a
/// 500-page run of cached pages cost about 500 instructions. The low bits are
/// the identity hash's, so a map places, and iterates, its pages exactly as
/// it would with [`PageNumberHasher`]. The mix costs a multiply per hash,
/// which maps whose lookups mostly end at their first bucket (the write sets
/// of sequential inserts) do not repay; those keep [`PageNumberHasher`]. A
/// 32-bit target takes bucket and tag from the low 32 bits, where this is the
/// identity hash.
#[derive(Default)]
pub struct PageNumberTagHasher(u64);

/// The top 7 bits of a [`PageNumberTagHasher`] hash: hashbrown's tag.
const PAGE_NUMBER_HASH_TAG_BITS: u64 = !(u64::MAX >> 7);

impl std::hash::Hasher for PageNumberTagHasher {
    fn write(&mut self, _: &[u8]) {
        // As for PageNumberHasher: PageNumber hashes through write_u32.
        debug_assert!(false, "PageNumberTagHasher only supports write_u32");
    }

    fn write_u32(&mut self, n: u32) {
        let page = u64::from(n);
        self.0 = page | (page.wrapping_mul(0x9E37_79B9_7F4A_7C15) & PAGE_NUMBER_HASH_TAG_BITS);
    }

    fn finish(&self) -> u64 {
        self.0
    }
}

/// BuildHasher for [`PageNumberTagHasher`].
pub type PageNumberTagBuildHasher = std::hash::BuildHasherDefault<PageNumberTagHasher>;

/// GF(256) addition (`+`) for bytes (XOR).
#[must_use]
pub const fn gf256_add_byte(lhs: u8, rhs: u8) -> u8 {
    lhs ^ rhs
}

/// Scalar GF(256) multiply with irreducible polynomial `0x11d`.
///
/// This is the core algebraic primitive used for RaptorQ encoding and
/// XOR-delta compression (§3.2.1).
#[must_use]
pub fn gf256_mul_byte(mut a: u8, mut b: u8) -> u8 {
    let mut out = 0_u8;
    while b != 0 {
        if (b & 1) != 0 {
            out ^= a;
        }
        let carry = (a & 0x80) != 0;
        a <<= 1;
        if carry {
            a ^= 0x1D;
        }
        b >>= 1;
    }
    out
}

/// Multiplicative inverse in GF(256) (`None` for zero).
#[must_use]
pub fn gf256_inverse_byte(value: u8) -> Option<u8> {
    if value == 0 {
        return None;
    }
    for candidate in 1u16..=255 {
        let inv = u8::try_from(candidate).expect("candidate in 1..=255 always fits u8");
        if gf256_mul_byte(value, inv) == 1 {
            return Some(inv);
        }
    }
    None
}

/// SQLite page categories relevant to merge safety policy.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
pub enum MergePageKind {
    /// Interior table b-tree page (0x05).
    BtreeInteriorTable,
    /// Leaf table b-tree page (0x0D).
    BtreeLeafTable,
    /// Interior index b-tree page (0x02).
    BtreeInteriorIndex,
    /// Leaf index b-tree page (0x0A).
    BtreeLeafIndex,
    /// Overflow page.
    Overflow,
    /// Freelist trunk/leaf page.
    Freelist,
    /// Pointer-map page.
    PointerMap,
    /// Opaque/non-SQLite-structured page.
    Opaque,
}

impl MergePageKind {
    /// Whether this page has SQLite-internal pointer semantics.
    #[must_use]
    pub const fn is_sqlite_structured(self) -> bool {
        !matches!(self, Self::Opaque)
    }

    /// Classify a raw page image for merge-safety policy checks.
    #[must_use]
    pub fn classify(page: &[u8]) -> Self {
        let Some(first_byte) = page.first().copied() else {
            return Self::Opaque;
        };
        match BTreePageType::from_byte(first_byte) {
            Some(BTreePageType::LeafTable) => Self::BtreeLeafTable,
            Some(BTreePageType::InteriorTable) => Self::BtreeInteriorTable,
            Some(BTreePageType::LeafIndex) => Self::BtreeLeafIndex,
            Some(BTreePageType::InteriorIndex) => Self::BtreeInteriorIndex,
            None => Self::Opaque,
        }
    }
}

/// Error returned when attempting to create an out-of-range `PageNumber`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InvalidPageNumber;

impl fmt::Display for InvalidPageNumber {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("page number must be in 1..=4294967294")
    }
}

impl std::error::Error for InvalidPageNumber {}

/// Database page size in bytes.
///
/// Must be a power of two between 512 and 65536 (inclusive). The default is
/// 4096 bytes, matching SQLite's `SQLITE_DEFAULT_PAGE_SIZE`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct PageSize(u32);

impl PageSize {
    /// Minimum page size: 512 bytes.
    pub const MIN: Self = Self(512);

    /// Default page size: 4096 bytes.
    pub const DEFAULT: Self = Self(limits::DEFAULT_PAGE_SIZE);

    /// Maximum page size: 65536 bytes.
    pub const MAX: Self = Self(limits::MAX_PAGE_SIZE);

    /// Create a new page size, validating that it is a power of two in
    /// the range \[512, 65536\].
    pub const fn new(size: u32) -> Option<Self> {
        if size < 512 || size > 65536 || !size.is_power_of_two() {
            None
        } else {
            Some(Self(size))
        }
    }

    /// Get the raw page size in bytes.
    #[inline]
    pub const fn get(self) -> u32 {
        self.0
    }

    /// Get the page size as a `usize`.
    #[inline]
    pub const fn as_usize(self) -> usize {
        self.0 as usize
    }

    /// The usable size of a page (total size minus reserved bytes at the end).
    ///
    /// `reserved` is the number of bytes reserved at the end of each page
    /// for extensions (typically 0, stored at byte offset 20 of the header).
    #[inline]
    pub const fn usable(self, reserved: u8) -> u32 {
        self.0 - reserved as u32
    }
}

impl Default for PageSize {
    fn default() -> Self {
        Self::DEFAULT
    }
}

impl fmt::Display for PageSize {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

/// Raw page data as an owned byte buffer.
///
/// The length always matches the database page size.
/// Fresh pages stay owned until the first clone, then lazily promote to
/// `Arc<[u8]>` for shared copy-on-write snapshots.
pub struct PageData {
    repr: PageDataRepr,
    image_token: u64,
}

enum PageDataRepr {
    /// Single-owner page bytes before the first clone.
    ///
    /// The shared `Arc<[u8]>` snapshot is created lazily on the first clone so
    /// freshly written pages do not pay refcount costs until they are actually
    /// shared across snapshots or layers.
    Owned {
        bytes: Vec<u8>,
        shared: OnceLock<Arc<[u8]>>,
    },
    /// Shared immutable bytes after the page has been cloned.
    Shared(Arc<[u8]>),
}

impl Clone for PageData {
    fn clone(&self) -> Self {
        match &self.repr {
            PageDataRepr::Owned { bytes, shared } => {
                let shared = Arc::clone(shared.get_or_init(|| Arc::<[u8]>::from(bytes.as_slice())));
                Self {
                    repr: PageDataRepr::Shared(shared),
                    image_token: self.image_token,
                }
            }
            PageDataRepr::Shared(bytes) => Self {
                repr: PageDataRepr::Shared(Arc::clone(bytes)),
                image_token: self.image_token,
            },
        }
    }
}

impl PartialEq for PageData {
    fn eq(&self, other: &Self) -> bool {
        self.as_bytes() == other.as_bytes()
    }
}

impl Eq for PageData {}

impl PageDataRepr {
    #[inline]
    fn as_bytes(&self) -> &[u8] {
        match self {
            Self::Owned { bytes, .. } => bytes.as_slice(),
            Self::Shared(bytes) => bytes.as_ref(),
        }
    }
}

impl PageData {
    fn next_image_token() -> u64 {
        static NEXT_IMAGE_TOKEN: AtomicU64 = AtomicU64::new(1);
        NEXT_IMAGE_TOKEN.fetch_add(1, Ordering::Relaxed).max(1)
    }

    fn bump_image_token(&mut self) {
        self.image_token = Self::next_image_token();
    }

    fn invalidate_owned_snapshot_cache_if_needed(&mut self) {
        let reset_owned_snapshot_cache = matches!(
            &self.repr,
            PageDataRepr::Owned { shared, .. } if shared.get().is_some()
        );
        if reset_owned_snapshot_cache {
            let bytes = match std::mem::replace(
                &mut self.repr,
                PageDataRepr::Owned {
                    bytes: Vec::new(),
                    shared: OnceLock::new(),
                },
            ) {
                PageDataRepr::Owned { bytes, .. } => bytes,
                PageDataRepr::Shared(_) => {
                    unreachable!("owned snapshot cache reset should only run for owned pages")
                }
            };
            self.repr = PageDataRepr::Owned {
                bytes,
                shared: OnceLock::new(),
            };
        }
    }

    /// An empty image that stands in for a page while its bytes are lent
    /// out, as when a b-tree entry gives up its reference so a staged image
    /// can be rewritten in place (bd-fq4jm). It allocates nothing and takes
    /// no image token: token 0 is never given to an image
    /// (`next_image_token` starts at 1), so a placeholder never compares
    /// equal to one, and it skips the global counter's atomic increment
    /// that `from_vec` pays.
    #[must_use]
    pub const fn placeholder() -> Self {
        Self {
            repr: PageDataRepr::Owned {
                bytes: Vec::new(),
                shared: OnceLock::new(),
            },
            image_token: 0,
        }
    }

    /// Create a zero-filled page of the given size.
    pub fn zeroed(size: PageSize) -> Self {
        Self::from_vec(vec![0u8; size.as_usize()])
    }

    /// Create from existing bytes. The caller must ensure the length matches
    /// the page size.
    pub fn from_vec(data: Vec<u8>) -> Self {
        Self {
            repr: PageDataRepr::Owned {
                bytes: data,
                shared: OnceLock::new(),
            },
            image_token: Self::next_image_token(),
        }
    }

    /// Create from the buffer a page fetch copied its image into (bd-w37wf).
    ///
    /// Same as [`Self::from_vec`], except that the image is marked as a
    /// fetch copy: while it is single-owner and unmodified,
    /// [`Self::give_back_fetch_copy_buffer`] hands its buffer to this
    /// thread's page-buffer pool for the next [`copy_page_image`] instead of
    /// to the allocator. Use it only for a buffer the fetch allocated or
    /// copied for this image alone. Any mutable access drops the mark (the
    /// image gets a fresh token), so a page the caller goes on to change is
    /// freed as before.
    #[must_use]
    pub fn from_fetch_copy(data: Vec<u8>) -> Self {
        Self {
            repr: PageDataRepr::Owned {
                bytes: data,
                shared: OnceLock::new(),
            },
            image_token: Self::next_image_token() | FETCH_COPY_TOKEN_TAG,
        }
    }

    /// Create from an already shared immutable page snapshot.
    #[must_use]
    pub fn from_shared(bytes: Arc<[u8]>) -> Self {
        Self {
            repr: PageDataRepr::Shared(bytes),
            image_token: Self::next_image_token(),
        }
    }

    /// Get the page data as a byte slice.
    #[inline]
    pub fn as_bytes(&self) -> &[u8] {
        self.repr.as_bytes()
    }

    /// Alias for [`Self::as_bytes`] matching `Vec<u8>::as_slice`.
    #[inline]
    pub fn as_slice(&self) -> &[u8] {
        self.repr.as_bytes()
    }

    /// Cheap identity for this exact immutable page image.
    ///
    /// Clones preserve the token because they expose identical bytes. Any
    /// mutable access assigns a fresh token before returning the mutable slice,
    /// so caches can key on `(page_no, image_token)` instead of re-hashing the
    /// whole page to detect page-image changes.
    #[inline]
    #[must_use]
    pub fn image_token(&self) -> u64 {
        self.image_token
    }

    /// Get the page data as a mutable byte slice.
    ///
    /// This performs a clone if the data is shared (Copy-On-Write).
    #[inline]
    pub fn as_bytes_mut(&mut self) -> &mut [u8] {
        self.invalidate_owned_snapshot_cache_if_needed();
        self.bump_image_token();
        match &mut self.repr {
            PageDataRepr::Owned { bytes, .. } => bytes.as_mut_slice(),
            PageDataRepr::Shared(bytes) => Arc::make_mut(bytes),
        }
    }

    /// Alias for [`Self::as_bytes_mut`] matching `Vec<u8>::as_mut_slice`.
    #[inline]
    pub fn as_mut_slice(&mut self) -> &mut [u8] {
        self.as_bytes_mut()
    }

    /// Returns `true` when this page is backed by single-owner `Owned` bytes
    /// whose shared-snapshot cache has not yet been materialised.
    ///
    /// Callers can use this as a cheap probe before mutating via
    /// `as_bytes_mut`: a `true` result guarantees that the subsequent mutable
    /// borrow will NOT trigger a copy-on-write clone (`Arc::make_mut`) and
    /// thus stays allocation-free.
    #[inline]
    #[must_use]
    pub fn is_single_owner_owned(&self) -> bool {
        matches!(
            &self.repr,
            PageDataRepr::Owned { shared, .. } if shared.get().is_none()
        )
    }

    /// Returns `true` when this page is uniquely owned (`Owned` with no cached
    /// shared snapshot, or `Shared` with strong count 1) so `as_bytes_mut`
    /// mutates in place with zero allocation or byte copy.
    #[inline]
    #[must_use]
    pub fn is_uniquely_owned(&self) -> bool {
        match &self.repr {
            PageDataRepr::Owned { shared, .. } => shared.get().is_none(),
            PageDataRepr::Shared(bytes) => Arc::strong_count(bytes) == 1,
        }
    }

    /// Consume this page and return its backing `Arc<[u8]>` when it is already
    /// a uniquely owned `Shared` snapshot (`Arc::get_mut` would succeed), so
    /// callers can recycle the 4 KiB allocation without heap churn (`bd-ih8ak`
    /// Lever 5 v6).
    #[inline]
    #[must_use]
    pub fn into_unique_shared_arc(self) -> Option<Arc<[u8]>> {
        match self.repr {
            PageDataRepr::Shared(mut bytes) => Arc::get_mut(&mut bytes).is_some().then_some(bytes),
            PageDataRepr::Owned { .. } => None,
        }
    }

    /// Clone this page image, promoting an `Owned` buffer into
    /// `Shared(Arc<[u8]>)` in place so repeated mutate-then-clone cycles on a
    /// staged page reuse the single `Arc<[u8]>` in place via `Arc::make_mut`
    /// once the clone is dropped, instead of allocating and copying a fresh
    /// 4 KiB snapshot on every mutation (bd-fpr5g lever 8).
    #[inline]
    #[must_use]
    pub fn clone_shared(&mut self) -> Self {
        match &mut self.repr {
            PageDataRepr::Owned { bytes, shared } => {
                let arc = if let Some(existing) = shared.get() {
                    Arc::clone(existing)
                } else {
                    Arc::<[u8]>::from(std::mem::take(bytes))
                };
                self.repr = PageDataRepr::Shared(Arc::clone(&arc));
                Self {
                    repr: PageDataRepr::Shared(arc),
                    image_token: self.image_token,
                }
            }
            PageDataRepr::Shared(bytes) => Self {
                repr: PageDataRepr::Shared(Arc::clone(bytes)),
                image_token: self.image_token,
            },
        }
    }

    /// Extend an owned page buffer with zero bytes in place.
    ///
    /// Returns `true` when the underlying representation stayed owned and was
    /// extended without promoting/cloning through a shared snapshot.
    pub fn try_zero_extend_owned_to(&mut self, new_len: usize) -> bool {
        self.invalidate_owned_snapshot_cache_if_needed();
        match &mut self.repr {
            PageDataRepr::Owned { bytes, .. } => {
                if bytes.len() > new_len {
                    return false;
                }
                if bytes.len() < new_len {
                    self.image_token = Self::next_image_token();
                    bytes.resize(new_len, 0);
                }
                true
            }
            PageDataRepr::Shared(_) => false,
        }
    }

    /// Get the length in bytes.
    #[inline]
    pub fn len(&self) -> usize {
        self.as_bytes().len()
    }

    /// Returns true if the page data is empty (should never be true for valid pages).
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.as_bytes().is_empty()
    }

    /// Consume self and return the inner `Vec<u8>`.
    ///
    /// If the data is shared, this clones into a new Vec.
    pub fn into_vec(self) -> Vec<u8> {
        match self.repr {
            PageDataRepr::Owned { bytes, .. } => bytes,
            PageDataRepr::Shared(bytes) => bytes.as_ref().to_vec(),
        }
    }

    /// bd-w37wf: give this image's buffer to this thread's page-buffer pool
    /// when the image is a fetch copy ([`Self::from_fetch_copy`]) that is
    /// still unmodified and owns its bytes, leaving the image empty and
    /// unmarked; any other image is left as it is. Only the owner of an
    /// image that is being dropped calls it (the b-tree cursor's stack
    /// entries, from their `Drop`): `PageData` itself has no `Drop`, so every
    /// other drop of an image is exactly the plain free it was before.
    #[inline]
    pub fn give_back_fetch_copy_buffer(&mut self) {
        if self.image_token & FETCH_COPY_TOKEN_TAG != 0 {
            self.recycle_fetch_copy();
        }
    }

    /// The marked half of [`Self::give_back_fetch_copy_buffer`], out of line
    /// so the unmarked test stays one compare and branch in its callers.
    #[inline(never)]
    fn recycle_fetch_copy(&mut self) {
        self.image_token &= !FETCH_COPY_TOKEN_TAG;
        if let PageDataRepr::Owned { bytes, .. } = &mut self.repr {
            recycle_page_buffer(std::mem::take(bytes));
        }
    }
}

/// bd-w37wf: the [`PageData::image_token`] bit that marks an image built by
/// [`PageData::from_fetch_copy`]. Tokens count up from 1 and never reach
/// it, so tokens stay unique and non-zero with or without it; clones keep it
/// (with their token), and a mutable access assigns a fresh token without it.
const FETCH_COPY_TOKEN_TAG: u64 = 1 << 63;

// ---------------------------------------------------------------------------
// Recycled page-image buffers (bd-w37wf)
// ---------------------------------------------------------------------------
//
// Every page a transaction fetches from the shared page cache (a hit) or from
// the file (a miss) is copied into a fresh page-size `Vec<u8>`, which the
// b-tree drops when its cursor moves to another page. For a 4 KiB page each
// of those is a glibc small-bin malloc and free (about 450 instructions
// together, next to a 4 KiB copy of 260-410), on every page fetch a
// file-backed read larger than the cache makes.
//
// The pool keeps those buffers instead, per thread (cursors and the pager
// reads they drive run on the caller's thread), for one page size at a time
// (the size of the latest buffer it took), bounded by an entry count and a
// byte budget. Only fetch copies feed it (`PageData::from_fetch_copy`), and
// only where the b-tree cursor drops a stack entry
// (`PageData::give_back_fetch_copy_buffer`): `PageData` has no `Drop`, so
// every other image drop (temporary stores, write sets, staged pages) is the
// plain free it was, with the same generated drop code, and a stack entry
// that holds no fetch copy pays one bit test. (C3 v2 and v3 recycled from a
// `Drop for PageData`; the glue that added to every image drop moved
// inlining in the cursor's stack truncation and cost join_1M_to_pk_1000
// +0.15% and w_insert_batch_100k +0.73%.) A buffer handed out is always
// emptied and refilled by a full copy of the requested image before anyone
// sees it: the pool never serves bytes of its own.

/// Most buffers the pool keeps.
const PAGE_BUFFER_POOL_MAX_ENTRIES: usize = 32;
/// Most bytes the pool keeps (32 buffers of 4 KiB; two of 64 KiB).
const PAGE_BUFFER_POOL_MAX_BYTES: usize = 128 * 1024;
/// Fewest buffers the pool keeps, so large pages still recycle.
const PAGE_BUFFER_POOL_MIN_ENTRIES: usize = 2;

/// One thread's free page-size buffers, all of capacity `size`.
struct PageBufferPool {
    /// Capacity of every buffer in `bufs`; 0 before the first one.
    size: usize,
    /// Most buffers kept at `size`.
    limit: usize,
    bufs: Vec<Vec<u8>>,
}

impl PageBufferPool {
    /// Keep `buf` when it has the pool's size and the pool has room;
    /// otherwise see [`Self::adopt`].
    #[inline]
    fn give(&mut self, buf: Vec<u8>) {
        if buf.capacity() == self.size {
            if self.bufs.len() < self.limit {
                self.bufs.push(buf);
            }
        } else {
            self.adopt(buf);
        }
    }

    /// A buffer of another capacity: when it is a full buffer of a legal
    /// page size, the pool switches to that size (freeing the buffers it
    /// held) and keeps it; anything else is freed. The switch frees each
    /// kept buffer once, so alternating sizes never cost more frees than
    /// the allocator would have paid at the drops themselves.
    #[cold]
    #[inline(never)]
    fn adopt(&mut self, buf: Vec<u8>) {
        let size = buf.capacity();
        if buf.len() != size
            || !size.is_power_of_two()
            || !(PageSize::MIN.as_usize()..=PageSize::MAX.as_usize()).contains(&size)
        {
            return;
        }
        self.bufs.clear();
        self.size = size;
        self.limit = (PAGE_BUFFER_POOL_MAX_BYTES / size)
            .clamp(PAGE_BUFFER_POOL_MIN_ENTRIES, PAGE_BUFFER_POOL_MAX_ENTRIES);
        self.bufs.reserve_exact(self.limit);
        self.bufs.push(buf);
    }

    /// A kept buffer of capacity `len`, if any.
    #[inline]
    fn take(&mut self, len: usize) -> Option<Vec<u8>> {
        if len == self.size {
            self.bufs.pop()
        } else {
            None
        }
    }
}

thread_local! {
    static PAGE_BUFFER_POOL: std::cell::RefCell<PageBufferPool> = const {
        std::cell::RefCell::new(PageBufferPool {
            size: 0,
            limit: 0,
            bufs: Vec::new(),
        })
    };
}

/// Give `buf` to this thread's pool (see [`PageBufferPool::give`]); it is
/// freed when the pool does not keep it.
#[inline]
fn recycle_page_buffer(buf: Vec<u8>) {
    // `try_with`: a page dropped while this thread's locals are being torn
    // down is simply freed; `try_borrow_mut` cannot fail (the pool never
    // drops a page image while borrowed), but a failure would only free.
    let _ = PAGE_BUFFER_POOL.try_with(|pool| {
        if let Ok(mut pool) = pool.try_borrow_mut() {
            pool.give(buf);
        }
    });
}

/// Copy a page image into an owned buffer of exactly its length.
///
/// The buffer comes from this thread's pool of page-size buffers that
/// dropped fetch copies gave back (bd-w37wf), or from the allocator when the
/// pool has none of that size. Either way the result holds `src`'s bytes and
/// nothing else: a pooled buffer is emptied when taken and filled by one copy
/// of all of `src`.
#[must_use]
#[inline]
pub fn copy_page_image(src: &[u8]) -> Vec<u8> {
    if let Ok(Some(mut buf)) =
        PAGE_BUFFER_POOL.try_with(|pool| pool.try_borrow_mut().ok()?.take(src.len()))
    {
        buf.clear();
        buf.extend_from_slice(src);
        return buf;
    }
    src.to_vec()
}

/// Take a page-sized `Vec<u8>` from this thread's page-buffer pool (`bd-w37wf`,
/// GH #525) or allocate a fresh zeroed buffer when empty.
///
/// Intended for callers that immediately fill all `page_size` bytes from VFS
/// and wrap the result in [`PageData::from_fetch_copy`] so the buffer returns
/// to the pool on drop without per-page allocator churn.
#[must_use]
pub fn take_page_image_buf(page_size: usize) -> Vec<u8> {
    if let Ok(Some(mut buf)) =
        PAGE_BUFFER_POOL.try_with(|pool| pool.try_borrow_mut().ok()?.take(page_size))
    {
        buf.resize(page_size, 0);
        return buf;
    }
    vec![0_u8; page_size]
}

/// This thread's pool: (buffer size, buffers kept).
#[cfg(test)]
fn page_buffer_pool_state() -> (usize, usize) {
    PAGE_BUFFER_POOL
        .try_with(|pool| {
            let pool = pool.borrow();
            (pool.size, pool.bufs.len())
        })
        .unwrap_or((0, 0))
}

impl fmt::Debug for PageData {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PageData")
            .field("len", &self.len())
            .finish()
    }
}

impl From<Vec<u8>> for PageData {
    #[inline]
    fn from(data: Vec<u8>) -> Self {
        Self::from_vec(data)
    }
}

impl AsRef<[u8]> for PageData {
    fn as_ref(&self) -> &[u8] {
        self.as_bytes()
    }
}

impl AsMut<[u8]> for PageData {
    fn as_mut(&mut self) -> &mut [u8] {
        self.as_bytes_mut()
    }
}

/// SQLite type affinity, used for column type resolution.
///
/// See <https://www.sqlite.org/datatype3.html#type_affinity>.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum TypeAffinity {
    /// Column prefers integer storage. Includes INTEGER, INT, TINYINT, etc.
    Integer = b'D',
    /// Column prefers text storage. Includes TEXT, VARCHAR, CLOB.
    Text = b'B',
    /// Column has no preference. Includes BLOB or no type specified.
    Blob = b'A',
    /// Column prefers real (float) storage. Includes REAL, DOUBLE, FLOAT.
    Real = b'E',
    /// Column prefers numeric storage. Includes NUMERIC, DECIMAL, BOOLEAN,
    /// DATE, DATETIME.
    Numeric = b'C',
}

impl TypeAffinity {
    /// The affinity of a type name: SQLite's `sqlite3AffinityType`, the first
    /// of these rules its text matches, ASCII case-insensitively (§3.1 of
    /// datatype3.html):
    /// 1. Contains "INT" → INTEGER
    /// 2. Contains "CHAR", "CLOB", or "TEXT" → TEXT
    /// 3. Contains "BLOB" → BLOB
    /// 4. Contains "REAL", "FLOA", or "DOUB" → REAL
    /// 5. Otherwise → NUMERIC, the empty name included (`CAST(x AS "")`, a
    ///    column declared `""`)
    ///
    /// A column with no declared type at all has BLOB affinity; that is the
    /// caller's case, not an empty name (`sqlite3AddColumn`, bd-v41ro).
    pub fn from_type_name(type_name: &str) -> Self {
        let upper = type_name.to_ascii_uppercase();

        if upper.contains("INT") {
            Self::Integer
        } else if upper.contains("CHAR") || upper.contains("CLOB") || upper.contains("TEXT") {
            Self::Text
        } else if upper.contains("BLOB") {
            Self::Blob
        } else if upper.contains("REAL") || upper.contains("FLOA") || upper.contains("DOUB") {
            Self::Real
        } else {
            Self::Numeric
        }
    }

    /// Determine the affinity to apply for a comparison between two operands.
    ///
    /// Returns `Some(affinity)` if one side needs coercion, `None` if no
    /// coercion is needed. The returned affinity should be applied to the
    /// operand that needs conversion.
    ///
    /// Rules (§3.2 of datatype3.html):
    /// - If one operand is INTEGER/REAL/NUMERIC and the other is TEXT/BLOB,
    ///   apply numeric affinity to the TEXT/BLOB side.
    /// - If one operand is TEXT and the other is BLOB (no numeric involved),
    ///   apply TEXT affinity to the BLOB side.
    /// - Same affinity or both BLOB → no coercion.
    pub fn comparison_affinity(left: Self, right: Self) -> Option<Self> {
        if left == right {
            return None;
        }

        let is_numeric = |a: Self| matches!(a, Self::Integer | Self::Real | Self::Numeric);

        // Rule 1: numeric vs TEXT/BLOB → apply numeric affinity
        if is_numeric(left) && matches!(right, Self::Text | Self::Blob) {
            return Some(Self::Numeric);
        }
        if is_numeric(right) && matches!(left, Self::Text | Self::Blob) {
            return Some(Self::Numeric);
        }

        // Rule 2: TEXT vs BLOB → apply TEXT affinity to BLOB side
        if (left == Self::Text && right == Self::Blob)
            || (left == Self::Blob && right == Self::Text)
        {
            return Some(Self::Text);
        }

        // Rule 3: no coercion
        None
    }
}

/// SQLite affinity attached to an expression for comparison purposes.
///
/// This deliberately distinguishes an expression with no affinity (for
/// example, a literal or most computed expressions) from an expression with
/// genuine [`TypeAffinity::Blob`] affinity. Although both cases avoid storage
/// conversion in many comparisons, they combine differently with the other
/// operand's affinity under SQLite's comparison rules.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ExprAffinity {
    /// The expression has no affinity.
    None,
    /// The expression carries the specified SQLite type affinity.
    Affinity(TypeAffinity),
}

/// Affinity encoded on a SQLite comparison operation.
///
/// The discriminants match SQLite's comparison-affinity codes, including
/// `@` (`0x40`) for no affinity. Keeping `None` distinct from `Blob` is
/// essential: a no-affinity literal paired with a TEXT column selects TEXT,
/// while two declared TEXT/BLOB operands select BLOB (raw) comparison.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum ComparisonAffinity {
    /// No comparison affinity (`SQLITE_AFF_NONE`, `@`).
    None = b'@',
    /// Raw/BLOB comparison affinity (`SQLITE_AFF_BLOB`, `A`).
    Blob = b'A',
    /// TEXT comparison affinity (`SQLITE_AFF_TEXT`, `B`).
    Text = b'B',
    /// NUMERIC comparison affinity (`SQLITE_AFF_NUMERIC`, `C`).
    Numeric = b'C',
    /// INTEGER comparison affinity (`SQLITE_AFF_INTEGER`, `D`).
    Integer = b'D',
    /// REAL comparison affinity (`SQLITE_AFF_REAL`, `E`).
    Real = b'E',
}

impl ComparisonAffinity {
    /// Combine two expression affinities using SQLite's comparison rules.
    ///
    /// If neither operand has affinity, the comparison has no affinity. If
    /// exactly one operand has affinity, that exact affinity is preserved. If
    /// both operands have affinity, any numeric-class operand selects NUMERIC;
    /// otherwise the comparison uses BLOB affinity and keeps runtime storage
    /// classes unchanged.
    #[must_use]
    pub const fn from_operands(left: ExprAffinity, right: ExprAffinity) -> Self {
        match (left, right) {
            (ExprAffinity::None, ExprAffinity::None) => Self::None,
            (ExprAffinity::Affinity(affinity), ExprAffinity::None)
            | (ExprAffinity::None, ExprAffinity::Affinity(affinity)) => match affinity {
                TypeAffinity::Blob => Self::Blob,
                TypeAffinity::Text => Self::Text,
                TypeAffinity::Numeric => Self::Numeric,
                TypeAffinity::Integer => Self::Integer,
                TypeAffinity::Real => Self::Real,
            },
            (ExprAffinity::Affinity(left), ExprAffinity::Affinity(right)) => {
                if matches!(
                    left,
                    TypeAffinity::Numeric | TypeAffinity::Integer | TypeAffinity::Real
                ) || matches!(
                    right,
                    TypeAffinity::Numeric | TypeAffinity::Integer | TypeAffinity::Real
                ) {
                    Self::Numeric
                } else {
                    Self::Blob
                }
            }
        }
    }
}

/// The five fundamental SQLite storage classes.
///
/// Every value stored in SQLite belongs to exactly one of these classes.
/// See <https://www.sqlite.org/datatype3.html>.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum StorageClass {
    /// SQL NULL.
    Null = 1,
    /// A signed 64-bit integer.
    Integer = 2,
    /// An IEEE 754 64-bit float.
    Real = 3,
    /// A UTF-8 text string.
    Text = 4,
    /// A binary large object.
    Blob = 5,
}

impl fmt::Display for StorageClass {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Null => f.write_str("NULL"),
            Self::Integer => f.write_str("INTEGER"),
            Self::Real => f.write_str("REAL"),
            Self::Text => f.write_str("TEXT"),
            Self::Blob => f.write_str("BLOB"),
        }
    }
}

/// Column types valid in STRICT tables.
///
/// STRICT tables enforce that every non-NULL value stored in a column matches
/// the declared type. See <https://www.sqlite.org/stricttables.html>.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum StrictColumnType {
    /// Only INTEGER storage class (and NULL).
    Integer,
    /// REAL storage class; integers are implicitly converted to REAL (and NULL).
    Real,
    /// Only TEXT storage class (and NULL).
    Text,
    /// Only BLOB storage class (and NULL).
    Blob,
    /// Any storage class accepted without coercion.
    Any,
}

impl StrictColumnType {
    /// Parse a STRICT column type from a type name string.
    ///
    /// Returns `None` if the type name is not a valid STRICT type.
    /// Valid STRICT types: INT, INTEGER, REAL, TEXT, BLOB, ANY.
    pub fn from_type_name(name: &str) -> Option<Self> {
        match name.to_ascii_uppercase().as_str() {
            "INT" | "INTEGER" => Some(Self::Integer),
            "REAL" => Some(Self::Real),
            "TEXT" => Some(Self::Text),
            "BLOB" => Some(Self::Blob),
            "ANY" => Some(Self::Any),
            _ => None,
        }
    }

    /// The type name stock prints in a STRICT violation ("cannot store TEXT
    /// value in INT column t.a"): the standard type the column declared, so
    /// `INT` stays apart from `INTEGER`.
    #[must_use]
    pub fn declared_name(self, declared: Option<&str>) -> &'static str {
        match self {
            Self::Integer if declared.is_some_and(|name| name.eq_ignore_ascii_case("INT")) => "INT",
            Self::Integer => "INTEGER",
            Self::Real => "REAL",
            Self::Text => "TEXT",
            Self::Blob => "BLOB",
            Self::Any => "ANY",
        }
    }
}

/// Error returned when a value violates a STRICT table column type constraint.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StrictTypeError {
    /// The expected strict column type.
    pub expected: StrictColumnType,
    /// The actual storage class of the value.
    pub actual: StorageClass,
}

impl StrictTypeError {
    /// The value's type as stock names it in a STRICT violation
    /// (`vdbeMemTypeName`): an integer is "INT".
    #[must_use]
    pub const fn actual_name(&self) -> &'static str {
        match self.actual {
            StorageClass::Null => "NULL",
            StorageClass::Integer => "INT",
            StorageClass::Real => "REAL",
            StorageClass::Text => "TEXT",
            StorageClass::Blob => "BLOB",
        }
    }
}

impl fmt::Display for StrictTypeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "cannot store {} value in {:?} column",
            self.actual, self.expected
        )
    }
}

/// Encoding used for text in the database.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum TextEncoding {
    /// UTF-8 encoding (the most common).
    #[default]
    Utf8 = 1,
    /// UTF-16le (little-endian).
    Utf16le = 2,
    /// UTF-16be (big-endian).
    Utf16be = 3,
}

impl TextEncoding {
    /// Whether the v0.2 runtime can safely interpret and write this encoding.
    ///
    /// Header parsing remains format-complete for all three SQLite encoding
    /// values so callers can distinguish valid-but-unsupported databases from
    /// malformed headers. Runtime admission is deliberately narrower until the
    /// value and collation layers preserve UTF-16 text bytes end to end.
    #[must_use]
    pub const fn is_runtime_supported(self) -> bool {
        matches!(self, Self::Utf8)
    }

    /// Whether this encoding is supported for READ-ONLY access (bd-bld9w.3).
    ///
    /// UTF-8 plus UTF-16LE/BE: the record-decode layer decodes UTF-16 TEXT to
    /// canonical UTF-8 end to end, so reading a UTF-16 database is safe. Writing
    /// one is NOT yet supported (the record-encode path is not wired into
    /// `MakeRecord`), so callers must still reject mutations on a database whose
    /// encoding is not [`Self::is_runtime_supported`].
    #[must_use]
    pub const fn is_read_supported(self) -> bool {
        matches!(self, Self::Utf8 | Self::Utf16le | Self::Utf16be)
    }

    /// Whether this encoding is supported for READ-WRITE access (bd-bld9w.7).
    ///
    /// UTF-8 plus UTF-16LE/BE: every on-disk write-serialization path now encodes
    /// TEXT in the database's text encoding (the bd-bld9w.7 write-encode sweep), so
    /// writing a UTF-16 database is byte-correct end to end. Mutation admission is
    /// gated on this rather than the narrower [`Self::is_runtime_supported`], which
    /// remains for callers that specifically need the UTF-8-only predicate.
    #[must_use]
    pub const fn is_write_supported(self) -> bool {
        matches!(self, Self::Utf8 | Self::Utf16le | Self::Utf16be)
    }
}

/// Journal mode for the database connection.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Hash)]
pub enum JournalMode {
    /// Delete the rollback journal after each transaction.
    #[default]
    Delete,
    /// Truncate the rollback journal to zero length.
    Truncate,
    /// Persist the rollback journal (don't delete, just zero the header).
    Persist,
    /// Store rollback journal in memory only.
    Memory,
    /// Write-ahead logging.
    Wal,
    /// Completely disable the rollback journal.
    Off,
}

/// Synchronous mode for database writes.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum SynchronousMode {
    /// No syncs at all. Maximum speed, minimum safety.
    Off = 0,
    /// Sync at critical moments. Good balance.
    Normal = 1,
    /// Sync after each write. Maximum safety.
    #[default]
    Full = 2,
    /// Like Full, but also sync the directory after creating files.
    Extra = 3,
}

/// Lock level for database file locking (SQLite's five-state lock).
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[repr(u8)]
pub enum LockLevel {
    /// No lock held.
    #[default]
    None = 0,
    /// Shared lock (reading).
    Shared = 1,
    /// Reserved lock (intending to write).
    Reserved = 2,
    /// Pending lock (waiting for shared locks to clear).
    Pending = 3,
    /// Exclusive lock (writing).
    Exclusive = 4,
}

/// WAL checkpoint mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum CheckpointMode {
    /// Checkpoint as many frames as possible without waiting.
    Passive = 0,
    /// Block until all frames are checkpointed.
    Full = 1,
    /// Like Full, then truncate the WAL file.
    Restart = 2,
    /// Like Restart, then truncate WAL to zero bytes.
    Truncate = 3,
}

/// The 100-byte database file header layout.
///
/// This struct represents the parsed content of the first 100 bytes of a
/// SQLite database file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DatabaseHeader {
    /// Page size in bytes (stored as big-endian u16 at offset 16; value 1 means 65536).
    pub page_size: PageSize,
    /// File format write version (1 = legacy, 2 = WAL).
    pub write_version: u8,
    /// File format read version (1 = legacy, 2 = WAL).
    pub read_version: u8,
    /// Reserved bytes per page (at offset 20).
    pub reserved_per_page: u8,
    /// File change counter (at offset 24).
    pub change_counter: u32,
    /// Total number of pages in the database file.
    pub page_count: u32,
    /// Page number of the first freelist trunk page (0 if none).
    pub freelist_trunk: u32,
    /// Total number of freelist pages.
    pub freelist_count: u32,
    /// Schema cookie (incremented on schema changes).
    pub schema_cookie: u32,
    /// Schema format number: 4, or 0 while the schema is empty.
    ///
    /// Stock SQLite leaves this 0 until the first CREATE TABLE / VIEW /
    /// VIRTUAL TABLE, then stamps its default format 4 (bd-25au0). The legacy
    /// formats 1..=3 are not supported.
    pub schema_format: u32,
    /// Persistent suggested default page-cache size, from an explicit
    /// `PRAGMA default_cache_size` (header bytes 48..52, big-endian `i32`).
    ///
    /// This is the *persisted* field, not the runtime cache size. Stock SQLite
    /// leaves it `0` ("unset") unless the application explicitly sets the
    /// pragma; when it reads `0` the runtime default (`-2000`, i.e. ~2 MiB via
    /// [`crate::limits::DEFAULT_CACHE_SIZE`]) applies without being written
    /// back. A freshly created database must therefore carry `0` here, so it is
    /// byte-faithful to stock and does not look like a client requested a cache
    /// size it never asked for (GH#354).
    pub default_cache_size: i32,
    /// Largest root page number for auto-vacuum/incremental-vacuum (0 if not auto-vacuum).
    pub largest_root_page: u32,
    /// Database text encoding (1=UTF8, 2=UTF16le, 3=UTF16be).
    pub text_encoding: TextEncoding,
    /// The on-disk encoding field is 0 ("not yet chosen").
    ///
    /// Stock SQLite writes 0 until the first schema object is created, e.g.
    /// for a file that only ever saw `PRAGMA user_version`. Such a file reads
    /// as UTF-8 ([`Self::text_encoding`]) and re-encodes as 0, so the header
    /// round-trips byte-for-byte until the first DDL stamps an encoding
    /// (bd-25au0).
    pub text_encoding_unset: bool,
    /// User version (from `PRAGMA user_version`).
    pub user_version: u32,
    /// Non-zero for incremental vacuum mode.
    pub incremental_vacuum: u32,
    /// Application ID (from `PRAGMA application_id`).
    pub application_id: u32,
    /// FrankenSQLite on-disk format version, stored big-endian at header bytes
    /// 72..76 inside SQLite's "reserved for expansion" region (bytes 72..=91).
    ///
    /// Stock SQLite ignores that region, so stamping a non-zero value keeps the
    /// file readable by stock C SQLite — the rollback-safety handshake
    /// (bd-yaomh.6). A value of `0` means "never stamped" and is treated as the
    /// legacy/v1 format that every build can open. A build refuses to open a
    /// database whose `format_version` exceeds [`CURRENT_FSQLITE_FORMAT_VERSION`]
    /// so a downgraded binary cannot silently corrupt a database written by a
    /// newer release.
    pub format_version: u32,
    /// FrankenSQLite creation-stable database-file identity, stored as 16 raw
    /// bytes at header bytes 76..92 inside SQLite's "reserved for expansion"
    /// region (bytes 72..=91), immediately after [`Self::format_version`]
    /// (72..76).
    ///
    /// Stock SQLite ignores that region, so a non-zero identity keeps the file
    /// readable by stock C SQLite and never triggers any open-time refusal
    /// (unlike `format_version`, this field is read but never validated). It is
    /// generated once from OS randomness when a database is first created and is
    /// carried forward unchanged by every header round-trip and by VACUUM, so it
    /// stays stable for the physical life of the file. `[0u8; 16]` means "never
    /// stamped" and marks a legacy/pre-identity database.
    ///
    /// The durable parallel-WAL commit certificate (`-wal-cert` /
    /// `-wal-cert-head` sidecars) binds to this identity so a stale certificate
    /// left behind across a database-*file* replacement cannot re-extend a
    /// fresh, smaller database to the replaced file's committed page count
    /// (bd-85x9y / GH#364).
    pub db_file_id: [u8; 16],
    /// Version-valid-for number (the change counter value when the version
    /// number was stored).
    pub version_valid_for: u32,
    /// SQLite version number that created the database.
    pub sqlite_version: u32,
}

impl Default for DatabaseHeader {
    fn default() -> Self {
        Self {
            page_size: PageSize::DEFAULT,
            write_version: 1,
            read_version: 1,
            reserved_per_page: 0,
            change_counter: 0,
            page_count: 0,
            freelist_trunk: 0,
            freelist_count: 0,
            schema_cookie: 0,
            schema_format: 4,
            // GH#354: the persistent header field is "unset" (0) on a fresh
            // database — stock only writes a value here on an explicit
            // `PRAGMA default_cache_size`. The runtime default (-2000) is
            // applied at read time when this is 0; it must NOT be stamped into
            // the file, or every fsqlite-created database looks like the client
            // requested a cache size it never asked for.
            default_cache_size: 0,
            largest_root_page: 0,
            text_encoding: TextEncoding::Utf8,
            text_encoding_unset: false,
            user_version: 0,
            incremental_vacuum: 0,
            application_id: 0,
            // A fresh database is byte-faithful to stock C SQLite: the reserved
            // region (bytes 72..=91) stays zero, so `format_version` is 0 =
            // legacy/v1. It is only stamped non-zero when a build deliberately
            // writes a newer on-disk artifact (bd-yaomh.6).
            format_version: 0,
            // A fresh, never-stamped database carries an all-zero identity so it
            // stays byte-faithful to stock C SQLite. Callers that create a brand
            // new database stamp a random identity here (bd-85x9y / GH#364).
            db_file_id: [0u8; 16],
            version_valid_for: 0,
            sqlite_version: 0,
        }
    }
}

/// The magic string at the start of every SQLite database file.
pub const DATABASE_HEADER_MAGIC: &[u8; 16] = b"SQLite format 3\0";

/// Size of the database file header in bytes.
pub const DATABASE_HEADER_SIZE: usize = 100;

/// Maximum SQLite file format version supported by this codebase.
///
/// This corresponds to WAL support (`2`). If the database header's read version exceeds this
/// value, the database must be refused. If only the write version exceeds this value, the
/// database may be opened read-only.
pub const MAX_FILE_FORMAT_VERSION: u8 = 2;

/// Current FrankenSQLite on-disk format version understood by this build.
///
/// Stored big-endian at header bytes 72..76 as
/// [`DatabaseHeader::format_version`], inside SQLite's reserved-for-expansion
/// region (bytes 72..=91), which stock C SQLite ignores. A build refuses to
/// open a database whose stored `format_version` is greater than this value, so
/// a downgraded binary cannot silently corrupt a database written by a newer
/// release — the rollback-safety handshake (bd-yaomh.6). Legacy databases store
/// `0`, which is always openable and treated as v1.
///
/// This starts at `1`. Bump it only in lockstep with a real on-disk format
/// change (for example the first release that writes a `.fsqlite-history`
/// sidecar), and only in a build that can also read the new format back.
pub const CURRENT_FSQLITE_FORMAT_VERSION: u32 = 1;

/// SQLite version number written into the database header for FrankenSQLite-created databases.
///
/// This matches SQLite 3.52.0 (`3052000`), which is the conformance target for this project.
pub const FRANKENSQLITE_SQLITE_VERSION_NUMBER: u32 = 3_052_000;

/// SQLite version string for the conformance target.
///
/// **Single source of truth for the version string.** All runtime paths
/// (`sqlite_version()`, `PRAGMA sqlite_version`, harness configs) must use
/// this constant — never use a bare `"3.52.0"` literal.
pub const FRANKENSQLITE_SQLITE_VERSION: &str = "3.52.0";

/// Full source ID string returned by `sqlite_source_id()`.
pub const FRANKENSQLITE_SOURCE_ID: &str = "FrankenSQLite 0.1.0 (compatible with SQLite 3.52.0)";

/// Database file open mode derived from the header's read/write version bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum DatabaseOpenMode {
    /// The database can be opened read-write.
    ReadWrite,
    /// The database can only be opened read-only (write version too new).
    ReadOnly,
}

/// Errors that can occur while parsing or validating the 100-byte database header.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DatabaseHeaderError {
    /// Magic string mismatch at bytes 0..16.
    InvalidMagic,
    /// Page size encoding was invalid.
    InvalidPageSize { raw: u16 },
    /// Embedded payload fractions (bytes 21..24) are invalid.
    InvalidPayloadFractions { max: u8, min: u8, leaf: u8 },
    /// The effective usable page size would be below the minimum allowed by SQLite (480).
    UsableSizeTooSmall {
        page_size: u32,
        reserved_per_page: u8,
        usable_size: u32,
    },
    /// Read file format version is too new to be understood.
    UnsupportedReadVersion { read_version: u8, max_supported: u8 },
    /// The on-disk FrankenSQLite format version (header bytes 72..76) is newer
    /// than this build understands; opening would risk silent corruption. The
    /// rollback-safety handshake (bd-yaomh.6). `on_disk` is the version stored
    /// in the file; `supported` is [`CURRENT_FSQLITE_FORMAT_VERSION`].
    NewerFormat { on_disk: u32, supported: u32 },
    /// Text encoding field was not 1/2/3.
    InvalidTextEncoding { raw: u32 },
    /// Schema format number is unsupported.
    InvalidSchemaFormat { raw: u32 },
}

impl fmt::Display for DatabaseHeaderError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidMagic => f.write_str("invalid database header magic"),
            Self::InvalidPageSize { raw } => write!(f, "invalid page size encoding: {raw}"),
            Self::InvalidPayloadFractions { max, min, leaf } => write!(
                f,
                "invalid payload fractions: max={max} min={min} leaf={leaf}"
            ),
            Self::UsableSizeTooSmall {
                page_size,
                reserved_per_page,
                usable_size,
            } => write!(
                f,
                "usable page size too small: page_size={page_size} reserved={reserved_per_page} usable={usable_size}"
            ),
            Self::NewerFormat { on_disk, supported } => write!(
                f,
                "this database was written by a newer fsqlite ({supported} vs {on_disk}); refusing to open to prevent corruption. Either upgrade fsqlite or restore from a pre-upgrade backup"
            ),
            Self::UnsupportedReadVersion {
                read_version,
                max_supported,
            } => write!(
                f,
                "unsupported read format version: read_version={read_version} max_supported={max_supported}"
            ),
            Self::InvalidTextEncoding { raw } => write!(f, "invalid text encoding: {raw}"),
            Self::InvalidSchemaFormat { raw } => write!(f, "invalid schema format: {raw}"),
        }
    }
}

impl std::error::Error for DatabaseHeaderError {}

impl DatabaseHeaderError {
    /// The caller-facing error for a header that failed to parse.
    ///
    /// A newer FrankenSQLite format is [`fsqlite_error::FrankenError::NewerFormat`]
    /// (`SQLITE_OPEN_NEWER_FORMAT`, bd-3j2c5): the header parsed cleanly but a
    /// newer build wrote it. A legacy schema format (1..=3) is a valid stock
    /// file that this project deliberately does not open; the refusal names
    /// stock's one-step upgrade instead of calling the file malformed. A header
    /// that stock's `lockBtree` answers with `SQLITE_NOTADB` is not that of a
    /// database; the text encoding and an impossible schema format, which it
    /// reads later, are corruption. Both are reported with `context` for
    /// provenance.
    #[must_use]
    pub fn to_franken_error(&self, context: &str) -> fsqlite_error::FrankenError {
        match self {
            Self::NewerFormat { on_disk, supported } => fsqlite_error::FrankenError::NewerFormat {
                on_disk: *on_disk,
                supported: *supported,
            },
            Self::InvalidSchemaFormat { raw: raw @ 1..=3 } => {
                fsqlite_error::FrankenError::NotImplemented(format!(
                    "this database uses SQLite's legacy schema format {raw} (written by SQLite \
                     before 3.7.10, or with legacy_file_format on), which FrankenSQLite does not \
                     open; run VACUUM on it once with stock sqlite3 to upgrade it to schema \
                     format 4"
                ))
            }
            Self::InvalidMagic
            | Self::InvalidPageSize { .. }
            | Self::InvalidPayloadFractions { .. }
            | Self::UsableSizeTooSmall { .. }
            | Self::UnsupportedReadVersion { .. } => {
                fsqlite_error::FrankenError::InvalidDatabaseHeader {
                    detail: format!("{context}: {self}"),
                }
            }
            Self::InvalidTextEncoding { .. } | Self::InvalidSchemaFormat { .. } => {
                fsqlite_error::FrankenError::DatabaseCorrupt {
                    detail: format!("{context}: {self}"),
                }
            }
        }
    }
}

impl DatabaseHeader {
    /// Parse and validate a 100-byte database header.
    pub fn from_bytes(buf: &[u8; DATABASE_HEADER_SIZE]) -> Result<Self, DatabaseHeaderError> {
        if &buf[..DATABASE_HEADER_MAGIC.len()] != DATABASE_HEADER_MAGIC {
            return Err(DatabaseHeaderError::InvalidMagic);
        }

        let page_size_raw = encoding::read_u16_be(&buf[16..18]).expect("fixed u16 field");
        let page_size_u32 = match page_size_raw {
            1 => 65_536,
            0 => return Err(DatabaseHeaderError::InvalidPageSize { raw: page_size_raw }),
            n => u32::from(n),
        };
        let page_size = PageSize::new(page_size_u32)
            .ok_or(DatabaseHeaderError::InvalidPageSize { raw: page_size_raw })?;

        let write_version = buf[18];
        let read_version = buf[19];
        let reserved_per_page = buf[20];

        let max_payload = buf[21];
        let min_payload = buf[22];
        let leaf_payload = buf[23];
        if (max_payload, min_payload, leaf_payload) != (64, 32, 32) {
            return Err(DatabaseHeaderError::InvalidPayloadFractions {
                max: max_payload,
                min: min_payload,
                leaf: leaf_payload,
            });
        }

        let usable_size = page_size.usable(reserved_per_page);
        if usable_size < 480 {
            return Err(DatabaseHeaderError::UsableSizeTooSmall {
                page_size: page_size.get(),
                reserved_per_page,
                usable_size,
            });
        }

        // Read version governs forward compatibility: refuse if too new.
        if read_version > MAX_FILE_FORMAT_VERSION {
            return Err(DatabaseHeaderError::UnsupportedReadVersion {
                read_version,
                max_supported: MAX_FILE_FORMAT_VERSION,
            });
        }

        let change_counter = encoding::read_u32_be(&buf[24..28]).expect("fixed u32 field");
        let page_count = encoding::read_u32_be(&buf[28..32]).expect("fixed u32 field");
        let freelist_trunk = encoding::read_u32_be(&buf[32..36]).expect("fixed u32 field");
        let freelist_count = encoding::read_u32_be(&buf[36..40]).expect("fixed u32 field");
        let schema_cookie = encoding::read_u32_be(&buf[40..44]).expect("fixed u32 field");
        let schema_format = encoding::read_u32_be(&buf[44..48]).expect("fixed u32 field");

        // This project intentionally does not support the legacy schema formats
        // 1..=3 (see README: "What We Deliberately Exclude"). 0 is not legacy:
        // stock writes it while the schema is empty (bd-25au0).
        if schema_format != 4 && schema_format != 0 {
            return Err(DatabaseHeaderError::InvalidSchemaFormat { raw: schema_format });
        }

        let default_cache_size = encoding::read_i32_be(&buf[48..52]).expect("fixed i32 field");
        let largest_root_page = encoding::read_u32_be(&buf[52..56]).expect("fixed u32 field");

        let text_encoding_raw = encoding::read_u32_be(&buf[56..60]).expect("fixed u32 field");
        let text_encoding_unset = text_encoding_raw == 0;
        let text_encoding = match text_encoding_raw {
            // Stock leaves 0 until the first schema object exists; the file
            // holds no text yet, and SQLite's default encoding is UTF-8.
            0 | 1 => TextEncoding::Utf8,
            2 => TextEncoding::Utf16le,
            3 => TextEncoding::Utf16be,
            _ => {
                return Err(DatabaseHeaderError::InvalidTextEncoding {
                    raw: text_encoding_raw,
                });
            }
        };

        let user_version = encoding::read_u32_be(&buf[60..64]).expect("fixed u32 field");
        let incremental_vacuum = encoding::read_u32_be(&buf[64..68]).expect("fixed u32 field");
        let application_id = encoding::read_u32_be(&buf[68..72]).expect("fixed u32 field");

        // Rollback-safety handshake (bd-yaomh.6): the FrankenSQLite on-disk
        // format version lives big-endian at bytes 72..76 of SQLite's
        // reserved-for-expansion region. Refuse to open a database whose format
        // is newer than this build understands so a downgraded binary cannot
        // silently corrupt it. `0` is the legacy format and always opens. This
        // mirrors the `read_version > MAX_FILE_FORMAT_VERSION` refusal above.
        let format_version = encoding::read_u32_be(&buf[72..76]).expect("fixed u32 field");
        if format_version > CURRENT_FSQLITE_FORMAT_VERSION {
            return Err(DatabaseHeaderError::NewerFormat {
                on_disk: format_version,
                supported: CURRENT_FSQLITE_FORMAT_VERSION,
            });
        }

        // Creation-stable db-file identity (bd-85x9y / GH#364): 16 raw bytes at
        // 76..92, immediately after the format-version slot. Stock ignores this
        // region and this build never refuses a database based on it — an all-
        // zero value simply marks a legacy/pre-identity file.
        let mut db_file_id = [0u8; 16];
        db_file_id.copy_from_slice(&buf[76..92]);

        let version_valid_for = encoding::read_u32_be(&buf[92..96]).expect("fixed u32 field");
        let sqlite_version = encoding::read_u32_be(&buf[96..100]).expect("fixed u32 field");

        Ok(Self {
            page_size,
            write_version,
            read_version,
            reserved_per_page,
            change_counter,
            page_count,
            freelist_trunk,
            freelist_count,
            schema_cookie,
            schema_format,
            default_cache_size,
            largest_root_page,
            text_encoding,
            text_encoding_unset,
            user_version,
            incremental_vacuum,
            application_id,
            format_version,
            db_file_id,
            version_valid_for,
            sqlite_version,
        })
    }

    /// Compute the open mode implied by the header's read/write version bytes.
    pub const fn open_mode(
        &self,
        max_supported: u8,
    ) -> Result<DatabaseOpenMode, DatabaseHeaderError> {
        if self.read_version > max_supported {
            return Err(DatabaseHeaderError::UnsupportedReadVersion {
                read_version: self.read_version,
                max_supported,
            });
        }
        if self.write_version > max_supported {
            return Ok(DatabaseOpenMode::ReadOnly);
        }
        Ok(DatabaseOpenMode::ReadWrite)
    }

    /// Check whether the header-derived database size might be stale.
    ///
    /// When `version_valid_for != change_counter`, header-derived fields
    /// like `page_count` may be stale and should be recomputed from the
    /// actual file size. This protects against partial header writes or
    /// external modification.
    pub const fn is_page_count_stale(&self) -> bool {
        self.version_valid_for != self.change_counter
    }

    /// Compute the page count from the actual file size.
    ///
    /// This should be used when `is_page_count_stale()` returns true.
    /// Returns `None` if the file size is not a multiple of the page size
    /// or would exceed `u32::MAX` pages.
    #[allow(clippy::cast_possible_truncation)]
    pub const fn page_count_from_file_size(&self, file_size: u64) -> Option<u32> {
        let ps = self.page_size.get() as u64;
        if file_size == 0 || !file_size.is_multiple_of(ps) {
            return None;
        }
        let count = file_size / ps;
        if count > u32::MAX as u64 {
            return None;
        }
        Some(count as u32)
    }

    /// Serialize this header into a 100-byte buffer.
    pub fn write_to_bytes(
        &self,
        out: &mut [u8; DATABASE_HEADER_SIZE],
    ) -> Result<(), DatabaseHeaderError> {
        // Validate invariants we rely on for interoperability.
        if self.schema_format != 4 && self.schema_format != 0 {
            return Err(DatabaseHeaderError::InvalidSchemaFormat {
                raw: self.schema_format,
            });
        }

        let usable_size = self.page_size.usable(self.reserved_per_page);
        if usable_size < 480 {
            return Err(DatabaseHeaderError::UsableSizeTooSmall {
                page_size: self.page_size.get(),
                reserved_per_page: self.reserved_per_page,
                usable_size,
            });
        }

        out.fill(0);
        out[..DATABASE_HEADER_MAGIC.len()].copy_from_slice(DATABASE_HEADER_MAGIC);

        // Page size (big-endian u16) where 1 encodes 65536.
        let page_size_raw = if self.page_size.get() == 65_536 {
            1u16
        } else {
            #[allow(clippy::cast_possible_truncation)]
            {
                self.page_size.get() as u16
            }
        };
        encoding::write_u16_be(&mut out[16..18], page_size_raw).expect("fixed u16 field");

        out[18] = self.write_version;
        out[19] = self.read_version;
        out[20] = self.reserved_per_page;

        // Payload fractions must be 64/32/32.
        out[21] = 64;
        out[22] = 32;
        out[23] = 32;

        encoding::write_u32_be(&mut out[24..28], self.change_counter).expect("fixed u32 field");
        encoding::write_u32_be(&mut out[28..32], self.page_count).expect("fixed u32 field");
        encoding::write_u32_be(&mut out[32..36], self.freelist_trunk).expect("fixed u32 field");
        encoding::write_u32_be(&mut out[36..40], self.freelist_count).expect("fixed u32 field");
        encoding::write_u32_be(&mut out[40..44], self.schema_cookie).expect("fixed u32 field");
        encoding::write_u32_be(&mut out[44..48], self.schema_format).expect("fixed u32 field");
        encoding::write_i32_be(&mut out[48..52], self.default_cache_size).expect("fixed i32 field");
        encoding::write_u32_be(&mut out[52..56], self.largest_root_page).expect("fixed u32 field");

        let text_encoding_u32 = match self.text_encoding {
            // An unset field re-encodes as 0 only while the encoding is still
            // the UTF-8 default; a UTF-16 encoding is always written out.
            TextEncoding::Utf8 if self.text_encoding_unset => 0u32,
            TextEncoding::Utf8 => 1u32,
            TextEncoding::Utf16le => 2u32,
            TextEncoding::Utf16be => 3u32,
        };
        encoding::write_u32_be(&mut out[56..60], text_encoding_u32).expect("fixed u32 field");

        encoding::write_u32_be(&mut out[60..64], self.user_version).expect("fixed u32 field");
        encoding::write_u32_be(&mut out[64..68], self.incremental_vacuum).expect("fixed u32 field");
        encoding::write_u32_be(&mut out[68..72], self.application_id).expect("fixed u32 field");

        // Bytes 72..92 are SQLite's reserved-for-expansion region (stock C
        // SQLite ignores them). FrankenSQLite stamps its on-disk format version
        // big-endian at bytes 72..76 (rollback-safety handshake, bd-yaomh.6) and
        // its creation-stable db-file identity as 16 raw bytes at 76..92
        // (bd-85x9y / GH#364). A never-stamped header carries an all-zero
        // identity, so it stays byte-faithful to stock.
        encoding::write_u32_be(&mut out[72..76], self.format_version).expect("fixed u32 field");
        out[76..92].copy_from_slice(&self.db_file_id);
        encoding::write_u32_be(&mut out[92..96], self.version_valid_for).expect("fixed u32 field");
        encoding::write_u32_be(&mut out[96..100], self.sqlite_version).expect("fixed u32 field");

        Ok(())
    }

    /// Serialize this header to bytes.
    pub fn to_bytes(&self) -> Result<[u8; DATABASE_HEADER_SIZE], DatabaseHeaderError> {
        let mut out = [0u8; DATABASE_HEADER_SIZE];
        self.write_to_bytes(&mut out)?;
        Ok(out)
    }

    /// Stamp a specific FrankenSQLite on-disk format version into the header.
    ///
    /// This is the write-side of the rollback-safety handshake (bd-yaomh.6): a
    /// build that first creates a newer on-disk artifact (for example the first
    /// `.fsqlite-history` sidecar) stamps the matching version here, so a later
    /// downgraded binary refuses to open the database instead of silently
    /// corrupting it. Until such an artifact exists, headers keep
    /// `format_version == 0` (legacy) and stay byte-faithful to stock C SQLite.
    ///
    /// Callers must only stamp a version this build can itself read back — i.e.
    /// `version <= CURRENT_FSQLITE_FORMAT_VERSION` — otherwise this very build
    /// would refuse to reopen the database it just wrote. The PRAGMA surface
    /// that gates the bump (`fsqlite_enable_format_v2`) is wired separately.
    pub const fn set_format_version(&mut self, version: u32) {
        self.format_version = version;
    }

    /// Stamp a creation-stable db-file identity into the header (bd-85x9y /
    /// GH#364).
    ///
    /// Callers that create a brand new database stamp a value generated from OS
    /// randomness here. The identity is read but never validated on open (stock
    /// SQLite ignores the reserved region), so stamping is fully backward- and
    /// forward-compatible. An all-zero value keeps the header byte-faithful to a
    /// legacy/pre-identity database and is treated as "never stamped".
    pub const fn set_db_file_id(&mut self, id: [u8; 16]) {
        self.db_file_id = id;
    }

    /// Derive the effective [`AutoVacuumMode`] encoded in this header
    /// (bytes 52..56 `largest_root_page` and bytes 64..68 `incremental_vacuum`).
    #[must_use]
    pub const fn auto_vacuum_mode(&self) -> AutoVacuumMode {
        AutoVacuumMode::from_header_fields(self.largest_root_page, self.incremental_vacuum)
    }
}

/// SQLite `PRAGMA auto_vacuum` mode encoded in the database file header (§1.3.14).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[repr(u8)]
pub enum AutoVacuumMode {
    /// `0` / `NONE`: no pointer-map pages (`largest_root_page == 0`).
    #[default]
    None = 0,
    /// `1` / `FULL`: pointer-map pages maintained; commit automatically relocates
    /// and truncates free pages (`largest_root_page != 0 && incremental_vacuum == 0`).
    Full = 1,
    /// `2` / `INCREMENTAL`: pointer-map pages maintained; free pages stay on the
    /// freelist until reclaimed via `PRAGMA incremental_vacuum[(N)]`
    /// (`largest_root_page != 0 && incremental_vacuum != 0`).
    Incremental = 2,
}

impl AutoVacuumMode {
    /// Decode from database header fields `largest_root_page` (bytes 52..56)
    /// and `incremental_vacuum` (bytes 64..68).
    #[must_use]
    pub const fn from_header_fields(largest_root_page: u32, incremental_vacuum: u32) -> Self {
        if largest_root_page == 0 {
            Self::None
        } else if incremental_vacuum == 0 {
            Self::Full
        } else {
            Self::Incremental
        }
    }

    /// Decode from SQLite integer pragma code (`0`, `1`, `2`).
    #[must_use]
    pub const fn from_pragma_int(value: i64) -> Option<Self> {
        match value {
            0 => Some(Self::None),
            1 => Some(Self::Full),
            2 => Some(Self::Incremental),
            _ => None,
        }
    }

    /// Encode as SQLite integer pragma code (`0`, `1`, or `2`).
    #[must_use]
    pub const fn as_pragma_int(self) -> i64 {
        self as i64
    }

    /// Whether pointer-map pages are active (`Full` or `Incremental`).
    #[must_use]
    pub const fn uses_pointer_map(self) -> bool {
        !matches!(self, Self::None)
    }
}

/// Pointer-map entry size in bytes (§11.6).
pub const PTRMAP_ENTRY_SIZE_BYTES: u32 = 5;

/// Byte offset of SQLite's 1 GiB pending-byte lock region.
const PTRMAP_PENDING_BYTE_OFFSET: u32 = 0x4000_0000;

/// Pointer-map entry type code (§11.6).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum PtrMapType {
    /// Root b-tree page, parent must be 0.
    RootPage = 1,
    /// Freelist page, parent must be 0.
    FreePage = 2,
    /// First overflow page, parent is owning b-tree page.
    Overflow1 = 3,
    /// Subsequent overflow page, parent is previous overflow page.
    Overflow2 = 4,
    /// Non-root b-tree page, parent is b-tree parent page.
    Btree = 5,
}

impl PtrMapType {
    fn from_code(code: u8) -> std::result::Result<Self, fsqlite_error::FrankenError> {
        match code {
            1 => Ok(Self::RootPage),
            2 => Ok(Self::FreePage),
            3 => Ok(Self::Overflow1),
            4 => Ok(Self::Overflow2),
            5 => Ok(Self::Btree),
            _ => Err(fsqlite_error::FrankenError::DatabaseCorrupt {
                detail: format!("invalid pointer-map type code: {code}"),
            }),
        }
    }
}

/// Parsed 5-byte pointer-map entry (§11.6).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PtrMapEntry {
    pub kind: PtrMapType,
    pub parent: Option<PageNumber>,
}

impl PtrMapEntry {
    /// Decode one 5-byte pointer-map entry.
    pub fn decode(bytes: &[u8]) -> std::result::Result<Self, fsqlite_error::FrankenError> {
        if bytes.len() < PTRMAP_ENTRY_SIZE_BYTES as usize {
            return Err(fsqlite_error::FrankenError::DatabaseCorrupt {
                detail: "pointer-map entry too small".to_owned(),
            });
        }

        let kind = PtrMapType::from_code(bytes[0])?;
        let parent_raw = u32::from_be_bytes([bytes[1], bytes[2], bytes[3], bytes[4]]);
        let parent = PageNumber::new(parent_raw);

        match kind {
            PtrMapType::RootPage | PtrMapType::FreePage => {
                if parent_raw != 0 {
                    return Err(fsqlite_error::FrankenError::DatabaseCorrupt {
                        detail: format!(
                            "pointer-map type {:?} must have parent 0, got {}",
                            kind, parent_raw
                        ),
                    });
                }
            }
            PtrMapType::Overflow1 | PtrMapType::Overflow2 | PtrMapType::Btree => {
                if parent.is_none() {
                    return Err(fsqlite_error::FrankenError::DatabaseCorrupt {
                        detail: format!(
                            "pointer-map type {:?} requires non-zero parent page",
                            kind
                        ),
                    });
                }
            }
        }

        Ok(Self { kind, parent })
    }

    /// Encode one 5-byte pointer-map entry.
    #[must_use]
    pub fn encode(self) -> [u8; PTRMAP_ENTRY_SIZE_BYTES as usize] {
        let mut out = [0u8; PTRMAP_ENTRY_SIZE_BYTES as usize];
        out[0] = self.kind as u8;
        let parent = self.parent.map_or(0u32, PageNumber::get);
        out[1..5].copy_from_slice(&parent.to_be_bytes());
        out
    }
}

/// 1-based page number of SQLite's reserved pending-byte (lock-byte) page.
#[must_use]
pub const fn ptrmap_lock_byte_page(page_size: u32) -> u32 {
    (PTRMAP_PENDING_BYTE_OFFSET / page_size) + 1
}

/// Number of pointer-map entries per pointer-map page for a usable page size.
#[must_use]
pub const fn ptrmap_entries_per_page(usable_size: u32) -> u32 {
    usable_size / PTRMAP_ENTRY_SIZE_BYTES
}

/// Pointer-map group size = entries per page + the pointer-map page itself.
#[must_use]
pub const fn ptrmap_group_size(usable_size: u32) -> u32 {
    ptrmap_entries_per_page(usable_size) + 1
}

#[must_use]
const fn compute_ptrmap_page(pgno: u32, usable_size: u32, page_size: u32) -> u32 {
    if pgno < 2 {
        return 0;
    }
    let group = ptrmap_group_size(usable_size);
    if group == 0 {
        return 0;
    }
    let i_ptr_map = (pgno - 2) / group;
    let mut ret = (i_ptr_map * group) + 2;
    let pending_byte_page = ptrmap_lock_byte_page(page_size);
    if ret == pending_byte_page {
        ret += 1;
    }
    ret
}

/// Whether `pgno` is itself a pointer-map page.
#[must_use]
pub const fn is_ptrmap_page(pgno: PageNumber, usable_size: u32, page_size: u32) -> bool {
    let raw = pgno.get();
    if raw < 2 {
        return false;
    }
    compute_ptrmap_page(raw, usable_size, page_size) == raw
}

/// Pointer-map page that stores metadata for `pgno`.
///
/// Returns `None` when `pgno` is itself a pointer-map page or `< 3`.
#[must_use]
pub const fn ptrmap_page_for(
    pgno: PageNumber,
    usable_size: u32,
    page_size: u32,
) -> Option<PageNumber> {
    if is_ptrmap_page(pgno, usable_size, page_size) {
        return None;
    }
    let raw = pgno.get();
    if raw < 3 {
        return None;
    }
    let ptrmap = compute_ptrmap_page(raw, usable_size, page_size);
    if ptrmap == 0 {
        return None;
    }
    PageNumber::new(ptrmap)
}

/// Byte offset of `pgno`'s 5-byte pointer-map entry within its pointer-map page.
///
/// Returns `None` when `pgno` is itself a pointer-map page, `< 3`, or the
/// reserved pending-byte page.
#[must_use]
pub const fn ptrmap_entry_offset(
    pgno: PageNumber,
    usable_size: u32,
    page_size: u32,
) -> Option<u32> {
    let pending_byte_page = ptrmap_lock_byte_page(page_size);
    if pgno.get() == pending_byte_page {
        return None;
    }
    let Some(ptrmap_page) = ptrmap_page_for(pgno, usable_size, page_size) else {
        return None;
    };
    if pgno.get() <= ptrmap_page.get() {
        return None;
    }
    let index = pgno.get() - ptrmap_page.get() - 1;
    Some(index * PTRMAP_ENTRY_SIZE_BYTES)
}

/// Lowest non-pointer-map, non-lock-byte page number strictly greater than `after`.
#[must_use]
pub const fn ptrmap_next_data_page(
    after: u32,
    usable_size: u32,
    page_size: u32,
) -> Option<PageNumber> {
    let lock_byte = ptrmap_lock_byte_page(page_size);
    let mut candidate = after.saturating_add(1);
    while candidate > after {
        if let Some(pg) = PageNumber::new(candidate)
            && candidate != lock_byte
            && !is_ptrmap_page(pg, usable_size, page_size)
        {
            return Some(pg);
        }
        let next = candidate.saturating_add(1);
        if next == candidate {
            return None;
        }
        candidate = next;
    }
    None
}

/// Highest non-pointer-map, non-lock-byte page number strictly less than `below`
/// (returning at least `1` when `below > 1`).
#[must_use]
pub const fn ptrmap_prev_data_page(below: u32, usable_size: u32, page_size: u32) -> u32 {
    if below <= 1 {
        return 0;
    }
    let lock_byte = ptrmap_lock_byte_page(page_size);
    let mut candidate = below - 1;
    while candidate > 1 {
        if let Some(pg) = PageNumber::new(candidate)
            && candidate != lock_byte
            && !is_ptrmap_page(pg, usable_size, page_size)
        {
            return candidate;
        }
        candidate -= 1;
    }
    1
}

/// Count of pointer-map pages in `1..=n` when auto-vacuum is enabled.
#[must_use]
pub const fn ptrmap_page_count_up_to(n: u32, usable_size: u32, page_size: u32) -> u32 {
    if n < 2 {
        return 0;
    }
    let group = ptrmap_group_size(usable_size);
    if group == 0 {
        return 0;
    }
    let k_max = (n - 2) / group;
    let lock_byte = ptrmap_lock_byte_page(page_size);
    let mut count = k_max + 1;
    if 2 + k_max * group == lock_byte && n == lock_byte {
        count -= 1;
    }
    count
}

/// Count of non-pointer-map, non-lock-byte pages in `1..=n` (always includes page 1 for `n >= 1`).
#[must_use]
pub const fn ptrmap_data_page_count_up_to(n: u32, usable_size: u32, page_size: u32) -> u32 {
    if n == 0 {
        return 0;
    }
    let pm = ptrmap_page_count_up_to(n, usable_size, page_size);
    let lock_byte = ptrmap_lock_byte_page(page_size);
    let lb = if n >= lock_byte { 1 } else { 0 };
    n - pm - lb
}

/// Compute SQLite's exact post-truncation `final_db_size` for `auto_vacuum = FULL`.
///
/// Given `orig_db_size`, `free_count` free non-ptrmap pages in `1..=orig_db_size`,
/// and `largest_root_page` (minimum non-relocatable page), returns the smallest
/// valid database page count `n >= largest_root_page.max(1)` that can hold all
/// remaining live pages without leaving trailing pointer-map or lock-byte pages.
#[must_use]
pub const fn ptrmap_final_db_size(
    orig_db_size: u32,
    free_count: u32,
    largest_root_page: u32,
    usable_size: u32,
    page_size: u32,
) -> u32 {
    if orig_db_size <= 1 {
        return orig_db_size;
    }
    let total_data = ptrmap_data_page_count_up_to(orig_db_size, usable_size, page_size);
    let live_data = if total_data > free_count {
        let rem = total_data - free_count;
        if rem == 0 { 1 } else { rem }
    } else {
        1
    };
    let floor = if largest_root_page > 1 {
        largest_root_page
    } else {
        1
    };
    if floor >= orig_db_size {
        return orig_db_size;
    }
    let mut lo = floor;
    let mut hi = orig_db_size;
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        if ptrmap_data_page_count_up_to(mid, usable_size, page_size) >= live_data {
            hi = mid;
        } else {
            lo = mid + 1;
        }
    }
    let lock_byte = ptrmap_lock_byte_page(page_size);
    while lo > 1 {
        let is_special = lo == lock_byte
            || matches!(PageNumber::new(lo), Some(pg) if is_ptrmap_page(pg, usable_size, page_size));
        if !is_special {
            break;
        }
        // Only step down if doing so keeps all live data pages covered and stays >= floor.
        if lo > floor && ptrmap_data_page_count_up_to(lo - 1, usable_size, page_size) >= live_data {
            lo -= 1;
        } else {
            let next = lo.saturating_add(1);
            lo = if next < orig_db_size {
                next
            } else {
                orig_db_size
            };
            break;
        }
    }
    lo
}

/// Maximum number of fragmented free bytes allowed on a B-tree page header.
pub const BTREE_MAX_FRAGMENTED_FREE_BYTES: u8 = 60;

/// Errors that can occur while parsing B-tree page layout structures.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BTreePageError {
    /// Page buffer did not match the expected page size.
    PageSizeMismatch { expected: usize, actual: usize },
    /// Page did not have enough bytes to read the header.
    PageTooSmall { usable_size: usize, needed: usize },
    /// Unknown B-tree page type byte.
    InvalidPageType { raw: u8 },
    /// Fragmented free bytes exceeds the maximum allowed.
    InvalidFragmentedFreeBytes { raw: u8, max: u8 },
    /// Cell content area start offset was invalid for this page.
    InvalidCellContentAreaStart {
        raw: u16,
        decoded: u32,
        usable_size: usize,
    },
    /// Cell content area begins before the end of the cell pointer array.
    CellContentAreaOverlapsCellPointers {
        cell_content_start: u32,
        cell_pointer_array_end: usize,
    },
    /// Cell pointer array extends past the usable page area.
    CellPointerArrayOutOfBounds {
        start: usize,
        len: usize,
        usable_size: usize,
    },
    /// A cell pointer was invalid.
    InvalidCellPointer {
        index: usize,
        offset: u16,
        usable_size: usize,
    },
    /// Freeblock offset/size was invalid.
    InvalidFreeblock {
        offset: u16,
        size: u16,
        usable_size: usize,
    },
    /// Freeblock list contained a loop.
    FreeblockLoop { offset: u16 },
    /// Interior page right-most child pointer was invalid.
    InvalidRightMostChild { raw: u32 },
}

impl fmt::Display for BTreePageError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::PageSizeMismatch { expected, actual } => write!(
                f,
                "page size mismatch: expected {expected} bytes, got {actual} bytes"
            ),
            Self::PageTooSmall {
                usable_size,
                needed,
            } => write!(
                f,
                "page too small: usable_size={usable_size} needed={needed}"
            ),
            Self::InvalidPageType { raw } => write!(f, "invalid B-tree page type: {raw:#04x}"),
            Self::InvalidFragmentedFreeBytes { raw, max } => {
                write!(f, "invalid fragmented free bytes: {raw} (max {max})")
            }
            Self::InvalidCellContentAreaStart {
                raw,
                decoded,
                usable_size,
            } => write!(
                f,
                "invalid cell content area start: raw={raw} decoded={decoded} usable_size={usable_size}"
            ),
            Self::CellContentAreaOverlapsCellPointers {
                cell_content_start,
                cell_pointer_array_end,
            } => write!(
                f,
                "cell content area overlaps cell pointer array: cell_content_start={cell_content_start} cell_pointer_array_end={cell_pointer_array_end}"
            ),
            Self::CellPointerArrayOutOfBounds {
                start,
                len,
                usable_size,
            } => write!(
                f,
                "cell pointer array out of bounds: start={start} len={len} usable_size={usable_size}"
            ),
            Self::InvalidCellPointer {
                index,
                offset,
                usable_size,
            } => write!(
                f,
                "invalid cell pointer: index={index} offset={offset} usable_size={usable_size}"
            ),
            Self::InvalidFreeblock {
                offset,
                size,
                usable_size,
            } => write!(
                f,
                "invalid freeblock: offset={offset} size={size} usable_size={usable_size}"
            ),
            Self::FreeblockLoop { offset } => write!(f, "freeblock loop at offset {offset}"),
            Self::InvalidRightMostChild { raw } => {
                write!(f, "invalid right-most child pointer: {raw}")
            }
        }
    }
}

impl std::error::Error for BTreePageError {}

/// Parsed B-tree page header.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct BTreePageHeader {
    /// Offset within the page where the B-tree page header begins (0 normally, 100 for page 1).
    pub header_offset: usize,
    /// Page type.
    pub page_type: BTreePageType,
    /// Offset of the first freeblock in the freeblock list (0 if none).
    pub first_freeblock: u16,
    /// Number of cells on this page.
    pub cell_count: u16,
    /// Start of cell content area. A raw value of 0 decodes to 65536.
    pub cell_content_start: u32,
    /// Count of fragmented free bytes on this page.
    pub fragmented_free_bytes: u8,
    /// Right-most child page number for interior pages.
    pub right_most_child: Option<PageNumber>,
}

impl BTreePageHeader {
    /// Size of the B-tree page header in bytes (8 for leaf, 12 for interior).
    pub const fn header_size(self) -> usize {
        if self.page_type.is_leaf() { 8 } else { 12 }
    }

    /// Parse a B-tree page header from a page buffer.
    pub fn parse(
        page: &[u8],
        page_size: PageSize,
        reserved_per_page: u8,
        is_page1: bool,
    ) -> Result<Self, BTreePageError> {
        let expected = page_size.as_usize();
        if page.len() != expected {
            return Err(BTreePageError::PageSizeMismatch {
                expected,
                actual: page.len(),
            });
        }

        let usable_size = page_size.usable(reserved_per_page) as usize;
        let header_offset = if is_page1 { DATABASE_HEADER_SIZE } else { 0 };
        let min_needed = header_offset + 8;
        if usable_size < min_needed {
            return Err(BTreePageError::PageTooSmall {
                usable_size,
                needed: min_needed,
            });
        }

        let page_type_raw = page[header_offset];
        let page_type = BTreePageType::from_byte(page_type_raw)
            .ok_or(BTreePageError::InvalidPageType { raw: page_type_raw })?;

        let header_size = if page_type.is_leaf() { 8 } else { 12 };
        let needed = header_offset + header_size;
        if usable_size < needed {
            return Err(BTreePageError::PageTooSmall {
                usable_size,
                needed,
            });
        }

        let first_freeblock =
            u16::from_be_bytes([page[header_offset + 1], page[header_offset + 2]]);
        let cell_count = u16::from_be_bytes([page[header_offset + 3], page[header_offset + 4]]);
        let cell_content_raw =
            u16::from_be_bytes([page[header_offset + 5], page[header_offset + 6]]);
        let cell_content_start = if cell_content_raw == 0 {
            65_536
        } else {
            u32::from(cell_content_raw)
        };
        let usable_size_u32 = u32::try_from(usable_size).unwrap_or(u32::MAX);
        if cell_content_start > usable_size_u32 {
            return Err(BTreePageError::InvalidCellContentAreaStart {
                raw: cell_content_raw,
                decoded: cell_content_start,
                usable_size,
            });
        }

        let fragmented_free_bytes = page[header_offset + 7];
        if fragmented_free_bytes > BTREE_MAX_FRAGMENTED_FREE_BYTES {
            return Err(BTreePageError::InvalidFragmentedFreeBytes {
                raw: fragmented_free_bytes,
                max: BTREE_MAX_FRAGMENTED_FREE_BYTES,
            });
        }

        let right_most_child = if page_type.is_interior() {
            let raw = u32::from_be_bytes([
                page[header_offset + 8],
                page[header_offset + 9],
                page[header_offset + 10],
                page[header_offset + 11],
            ]);
            let pn = PageNumber::new(raw).ok_or(BTreePageError::InvalidRightMostChild { raw })?;
            Some(pn)
        } else {
            None
        };

        // Ensure the cell pointer array is within the usable page area.
        let ptr_array_start = header_offset + header_size;
        let ptr_array_len = usize::from(cell_count) * 2;
        if ptr_array_start + ptr_array_len > usable_size {
            return Err(BTreePageError::CellPointerArrayOutOfBounds {
                start: ptr_array_start,
                len: ptr_array_len,
                usable_size,
            });
        }
        let ptr_array_end = ptr_array_start + ptr_array_len;
        let ptr_array_end_u32 = u32::try_from(ptr_array_end).unwrap_or(u32::MAX);
        if cell_content_start < ptr_array_end_u32 {
            return Err(BTreePageError::CellContentAreaOverlapsCellPointers {
                cell_content_start,
                cell_pointer_array_end: ptr_array_end,
            });
        }

        Ok(Self {
            header_offset,
            page_type,
            first_freeblock,
            cell_count,
            cell_content_start,
            fragmented_free_bytes,
            right_most_child,
        })
    }

    /// Parse the cell pointer array for this page.
    pub fn parse_cell_pointers(
        self,
        page: &[u8],
        page_size: PageSize,
        reserved_per_page: u8,
    ) -> Result<Vec<u16>, BTreePageError> {
        let expected = page_size.as_usize();
        if page.len() != expected {
            return Err(BTreePageError::PageSizeMismatch {
                expected,
                actual: page.len(),
            });
        }

        let usable_size = page_size.usable(reserved_per_page) as usize;
        let ptr_array_start = self.header_offset + self.header_size();
        let ptr_array_len = usize::from(self.cell_count) * 2;
        if ptr_array_start + ptr_array_len > usable_size {
            return Err(BTreePageError::CellPointerArrayOutOfBounds {
                start: ptr_array_start,
                len: ptr_array_len,
                usable_size,
            });
        }

        let min_cell_offset = ptr_array_start + ptr_array_len;
        let mut out = Vec::with_capacity(self.cell_count as usize);
        for i in 0..self.cell_count as usize {
            let off = ptr_array_start + i * 2;
            let cell_off = u16::from_be_bytes([page[off], page[off + 1]]);
            let cell_off_usize = usize::from(cell_off);
            if cell_off_usize < min_cell_offset
                || cell_off_usize < self.cell_content_start as usize
                || cell_off_usize >= usable_size
            {
                return Err(BTreePageError::InvalidCellPointer {
                    index: i,
                    offset: cell_off,
                    usable_size,
                });
            }
            out.push(cell_off);
        }
        Ok(out)
    }

    /// Traverse and parse the freeblock list for this page.
    pub fn parse_freeblocks(
        self,
        page: &[u8],
        page_size: PageSize,
        reserved_per_page: u8,
    ) -> Result<Vec<Freeblock>, BTreePageError> {
        let expected = page_size.as_usize();
        if page.len() != expected {
            return Err(BTreePageError::PageSizeMismatch {
                expected,
                actual: page.len(),
            });
        }
        let usable_size = page_size.usable(reserved_per_page) as usize;

        let mut blocks = Vec::new();
        let mut seen = std::collections::BTreeSet::new();
        let mut offset = self.first_freeblock;
        while offset != 0 {
            if !seen.insert(offset) {
                return Err(BTreePageError::FreeblockLoop { offset });
            }

            let off = usize::from(offset);
            if off < self.cell_content_start as usize {
                return Err(BTreePageError::InvalidFreeblock {
                    offset,
                    size: 0,
                    usable_size,
                });
            }
            if off + 4 > usable_size {
                return Err(BTreePageError::InvalidFreeblock {
                    offset,
                    size: 0,
                    usable_size,
                });
            }

            let next = u16::from_be_bytes([page[off], page[off + 1]]);
            let size = u16::from_be_bytes([page[off + 2], page[off + 3]]);
            if size < 4 || off + usize::from(size) > usable_size {
                return Err(BTreePageError::InvalidFreeblock {
                    offset,
                    size,
                    usable_size,
                });
            }

            blocks.push(Freeblock { offset, next, size });
            offset = next;
        }

        Ok(blocks)
    }

    /// Write an empty leaf-table B-tree page header into a buffer.
    ///
    /// Sets up the 8-byte B-tree page header for an empty leaf table page
    /// (type `0x0D`) with zero cells, suitable for `sqlite_master` or any
    /// newly created table root page.
    ///
    /// `header_offset` is the byte offset of the B-tree header within the
    /// page buffer.  For page 1 this must be [`DATABASE_HEADER_SIZE`] (100);
    /// for every other page it should be 0.
    ///
    /// `usable_size` equals `page_size − reserved_per_page`.  The cell
    /// content area offset is set to this value so that all usable space is
    /// available for future cell insertions.
    #[allow(clippy::cast_possible_truncation)]
    pub fn write_empty_leaf_table(page: &mut [u8], header_offset: usize, usable_size: u32) {
        page[header_offset] = BTreePageType::LeafTable as u8; // 0x0D
        // first_freeblock = 0 (no freeblocks)
        page[header_offset + 1] = 0;
        page[header_offset + 2] = 0;
        // cell_count = 0
        page[header_offset + 3] = 0;
        page[header_offset + 4] = 0;
        // cell content area offset (0 encodes 65536)
        let content_raw = if usable_size >= 65_536 {
            0u16
        } else {
            usable_size as u16
        };
        page[header_offset + 5..header_offset + 7].copy_from_slice(&content_raw.to_be_bytes());
        // fragmented_free_bytes = 0
        page[header_offset + 7] = 0;
    }

    /// Initialize an empty leaf index page (type `0x0A`) with zero cells,
    /// suitable for a newly created index root page.
    ///
    /// `header_offset` is the byte offset of the B-tree header within the
    /// page buffer (0 for all non-page-1 pages).
    ///
    /// `usable_size` equals `page_size − reserved_per_page`.
    #[allow(clippy::cast_possible_truncation)]
    pub fn write_empty_leaf_index(page: &mut [u8], header_offset: usize, usable_size: u32) {
        page[header_offset] = BTreePageType::LeafIndex as u8; // 0x0A
        // first_freeblock = 0 (no freeblocks)
        page[header_offset + 1] = 0;
        page[header_offset + 2] = 0;
        // cell_count = 0
        page[header_offset + 3] = 0;
        page[header_offset + 4] = 0;
        // cell content area offset (0 encodes 65536)
        let content_raw = if usable_size >= 65_536 {
            0u16
        } else {
            usable_size as u16
        };
        page[header_offset + 5..header_offset + 7].copy_from_slice(&content_raw.to_be_bytes());
        // fragmented_free_bytes = 0
        page[header_offset + 7] = 0;
    }
}

/// A freeblock entry in a B-tree page freeblock list.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Freeblock {
    pub offset: u16,
    pub next: u16,
    pub size: u16,
}

/// Determine if adding `additional` fragmented bytes would exceed the maximum allowed.
pub const fn would_exceed_fragmented_free_bytes(current: u8, additional: u8) -> bool {
    current.saturating_add(additional) > BTREE_MAX_FRAGMENTED_FREE_BYTES
}

/// B-tree page types.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum BTreePageType {
    /// Interior index B-tree page.
    InteriorIndex = 2,
    /// Interior table B-tree page.
    InteriorTable = 5,
    /// Leaf index B-tree page.
    LeafIndex = 10,
    /// Leaf table B-tree page.
    LeafTable = 13,
}

impl BTreePageType {
    /// Parse from the raw byte value at the start of a B-tree page header.
    pub const fn from_byte(b: u8) -> Option<Self> {
        match b {
            2 => Some(Self::InteriorIndex),
            5 => Some(Self::InteriorTable),
            10 => Some(Self::LeafIndex),
            13 => Some(Self::LeafTable),
            _ => None,
        }
    }

    /// Whether this is a leaf page (no children).
    pub const fn is_leaf(self) -> bool {
        matches!(self, Self::LeafIndex | Self::LeafTable)
    }

    /// Whether this is an interior (non-leaf) page.
    pub const fn is_interior(self) -> bool {
        matches!(self, Self::InteriorIndex | Self::InteriorTable)
    }

    /// Whether this is a table B-tree (INTKEY) page.
    pub const fn is_table(self) -> bool {
        matches!(self, Self::InteriorTable | Self::LeafTable)
    }

    /// Whether this is an index B-tree (BLOBKEY) page.
    pub const fn is_index(self) -> bool {
        matches!(self, Self::InteriorIndex | Self::LeafIndex)
    }
}

/// Physical storage column order for a `WITHOUT ROWID` table record.
///
/// C SQLite lays out a `WITHOUT ROWID` row record as the PRIMARY KEY columns
/// (in PRIMARY KEY declaration order) followed by the remaining columns in
/// declared order — the leading `pk_indices.len()` physical fields are the
/// b-tree key. `pk_indices` gives the declared column positions of the PRIMARY
/// KEY columns in PK order; `n_cols` is the table's total column count.
///
/// Returns a permutation `perm` of length `n_cols` where physical slot `i`
/// holds the value of declared column `perm[i]`. When the PRIMARY KEY is
/// exactly the leading declared columns (the common case), `perm` is the
/// identity — so callers that reorder against this permutation are a no-op for
/// leading-PK tables.
///
/// Any `pk_indices` entry that is out of range (`>= n_cols`) or duplicated is
/// skipped, so the result is always a valid permutation of `0..n_cols`.
#[must_use]
pub fn without_rowid_storage_order(pk_indices: &[usize], n_cols: usize) -> Vec<usize> {
    let mut in_pk = vec![false; n_cols];
    let mut perm = Vec::with_capacity(n_cols);
    for &idx in pk_indices {
        if idx < n_cols && !in_pk[idx] {
            in_pk[idx] = true;
            perm.push(idx);
        }
    }
    for (idx, &is_pk) in in_pk.iter().enumerate() {
        if !is_pk {
            perm.push(idx);
        }
    }
    perm
}

/// Inverse of [`without_rowid_storage_order`]: `inv[d]` is the physical slot
/// that holds declared column `d`.
///
/// To read declared column `d` out of a physical (PK-leading) `WITHOUT ROWID`
/// record, read field `inv[d]`. Like the forward permutation, this is the
/// identity for a leading-PK table.
#[must_use]
pub fn without_rowid_declared_to_physical(pk_indices: &[usize], n_cols: usize) -> Vec<usize> {
    let perm = without_rowid_storage_order(pk_indices, n_cols);
    let mut inv = vec![0_usize; n_cols];
    for (physical, &declared) in perm.iter().enumerate() {
        inv[declared] = physical;
    }
    inv
}

/// Whether a `WITHOUT ROWID` table's PRIMARY KEY is exactly the leading
/// declared columns.
///
/// I.e. the storage permutation is the identity and no column reordering is
/// needed on the read/write paths — the currently fast, always-supported shape.
#[must_use]
pub fn without_rowid_pk_is_leading(pk_indices: &[usize], n_cols: usize) -> bool {
    pk_indices.len() <= n_cols
        && pk_indices
            .iter()
            .enumerate()
            .all(|(position, &idx)| position == idx)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::value::SmallText;

    #[test]
    fn page_number_zero_is_invalid() {
        assert!(PageNumber::new(0).is_none());
        assert!(PageNumber::try_from(0u32).is_err());
    }

    /// bd-read-miss-path-cost-w8msq: [`PageNumberTagHasher`] keeps hashbrown's
    /// bucket bits (the low bits) equal to [`PageNumberHasher`]'s identity hash
    /// and mixes the tag bits (the top 7).
    mod page_number_tag_hasher {
        use crate::{PageNumber, PageNumberBuildHasher, PageNumberTagBuildHasher};
        use std::cell::Cell;
        use std::collections::{HashMap, HashSet};
        use std::hash::{BuildHasher, Hash, Hasher};

        fn page(raw: u32) -> PageNumber {
            PageNumber::new(raw).expect("nonzero page number")
        }

        fn tag_hash(raw: u32) -> u64 {
            PageNumberTagBuildHasher::default().hash_one(page(raw))
        }

        fn tag(raw: u32) -> u64 {
            tag_hash(raw) >> 57
        }

        #[test]
        fn the_hash_is_the_identity_hash_below_its_top_seven_bits() {
            let pages = (1..=70_000)
                .chain((0..64).map(|shift| 1_u32 << (shift % 32)))
                .chain([0x8000_0001, 3_000_000_019, u32::MAX - 1]);
            for raw in pages {
                let identity = PageNumberBuildHasher::default().hash_one(page(raw));
                assert_eq!(identity, u64::from(raw), "identity hash of page {raw}");
                assert_eq!(tag_hash(raw) & (u64::MAX >> 7), identity, "page {raw}");
            }
        }

        #[test]
        fn consecutive_pages_take_distinct_tags() {
            // One hashbrown probe group is 16 buckets. The identity hash gives
            // every page below 2^57 the tag 0.
            for start in [1_u32, 4_097, 0x8000_0000, u32::MAX - 5_000] {
                let tags: Vec<u64> = (start..start + 4_096).map(tag).collect();
                let distinct: HashSet<u64> = tags.iter().copied().collect();
                assert_eq!(
                    distinct.len(),
                    128,
                    "pages from {start}: {} tags",
                    distinct.len()
                );
                for (offset, group) in tags.windows(16).enumerate() {
                    let distinct: HashSet<u64> = group.iter().copied().collect();
                    assert_eq!(
                        distinct.len(),
                        16,
                        "pages from {}",
                        u64::from(start) + offset as u64
                    );
                }
            }
        }

        /// A map's bucket layout follows the hash's low bits alone, so a map
        /// with the tag hasher must iterate its pages exactly as one with the
        /// identity hasher does through any history of inserts, removals and
        /// resizes.
        #[test]
        fn maps_iterate_their_pages_in_identity_hash_order() {
            let mut ours: HashMap<PageNumber, u32, PageNumberTagBuildHasher> = HashMap::default();
            let mut reference: HashMap<PageNumber, u32, PageNumberBuildHasher> = HashMap::default();
            let mut our_set: HashSet<PageNumber, PageNumberTagBuildHasher> = HashSet::default();
            let mut reference_set: HashSet<PageNumber, PageNumberBuildHasher> = HashSet::default();
            let mut state = 0x2545_F491_4F6C_DD1D_u64;
            let mut next = || {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                state
            };
            let mut run = 1_u32;
            let mut compared = 0;
            for step in 0..40_000_u32 {
                let draw = next();
                let raw = match draw % 8 {
                    0..=2 => {
                        run = run % 9_000 + 1;
                        run
                    }
                    3 | 4 => (draw >> 32) as u32 % 5_000 + 1,
                    5 => ((draw >> 32) as u32).clamp(1, u32::MAX - 1),
                    _ => 0,
                };
                if raw == 0 {
                    // Remove a page the maps hold, chosen by the reference.
                    let victim = reference
                        .keys()
                        .nth((draw >> 40) as usize % reference.len().max(1))
                        .copied();
                    if let Some(victim) = victim {
                        assert_eq!(ours.remove(&victim), reference.remove(&victim));
                        assert_eq!(our_set.remove(&victim), reference_set.remove(&victim));
                    }
                } else {
                    assert_eq!(
                        ours.insert(page(raw), step),
                        reference.insert(page(raw), step)
                    );
                    assert_eq!(our_set.insert(page(raw)), reference_set.insert(page(raw)));
                }
                if step % 4_000 == 3_999 {
                    ours.shrink_to_fit();
                    reference.shrink_to_fit();
                }
                if step % 401 == 0 || step == 39_999 {
                    let a: Vec<(PageNumber, u32)> = ours.iter().map(|(k, v)| (*k, *v)).collect();
                    let b: Vec<(PageNumber, u32)> =
                        reference.iter().map(|(k, v)| (*k, *v)).collect();
                    assert_eq!(a, b, "map order at step {step}");
                    let a: Vec<PageNumber> = our_set.iter().copied().collect();
                    let b: Vec<PageNumber> = reference_set.iter().copied().collect();
                    assert_eq!(a, b, "set order at step {step}");
                    compared += 1;
                }
            }
            assert!(
                compared > 90 && reference.len() > 1_000,
                "{compared} {}",
                reference.len()
            );
        }

        thread_local! {
            static KEY_COMPARISONS: Cell<u64> = const { Cell::new(0) };
        }

        /// A page key that hashes as `PageNumber` does and counts its equality
        /// comparisons.
        #[derive(Clone, Copy, Eq)]
        struct CountedPage(PageNumber);

        impl PartialEq for CountedPage {
            fn eq(&self, other: &Self) -> bool {
                KEY_COMPARISONS.with(|count| count.set(count.get() + 1));
                self.0 == other.0
            }
        }

        impl Hash for CountedPage {
            fn hash<H: Hasher>(&self, state: &mut H) {
                self.0.hash(state);
            }
        }

        /// The shape that cost a cold page read about 1,100 instructions: a
        /// transaction read cache holding pages 2..=501 (the default budget),
        /// asked for every later page of a scan. The identity hash compares
        /// about 128 keys for each page that maps into the cached run.
        #[test]
        fn misses_against_a_run_of_cached_pages_compare_few_keys() {
            let mut cache: HashSet<CountedPage, PageNumberTagBuildHasher> = HashSet::default();
            for raw in 2..=501 {
                cache.insert(CountedPage(page(raw)));
            }
            KEY_COMPARISONS.with(|count| count.set(0));
            let found = (502..=8_000)
                .filter(|&raw| cache.contains(&CountedPage(page(raw))))
                .count();
            let compared = KEY_COMPARISONS.with(Cell::get);
            assert_eq!(found, 0);
            assert!(
                compared < 15_000,
                "{compared} key comparisons for 7,499 misses"
            );
            KEY_COMPARISONS.with(|count| count.set(0));
            assert!((2..=501).all(|raw| cache.contains(&CountedPage(page(raw)))));
            let compared = KEY_COMPARISONS.with(Cell::get);
            assert!(
                (500..1_000).contains(&compared),
                "{compared} key comparisons for 500 hits"
            );
        }
    }

    #[test]
    fn wr_storage_order_leading_pk_is_identity() {
        // Leading single PK and leading composite PK both map to identity —
        // the currently-supported fast path.
        assert_eq!(without_rowid_storage_order(&[0], 3), vec![0, 1, 2]);
        assert_eq!(without_rowid_storage_order(&[0, 1], 3), vec![0, 1, 2]);
        assert_eq!(
            without_rowid_declared_to_physical(&[0, 1], 3),
            vec![0, 1, 2]
        );
        assert!(without_rowid_pk_is_leading(&[0], 3));
        assert!(without_rowid_pk_is_leading(&[0, 1], 3));
    }

    #[test]
    fn wr_storage_order_non_leading_single_pk() {
        // CREATE TABLE t(v, k PRIMARY KEY) WITHOUT ROWID -> declared [v,k],
        // physical record [k,v] (oracle-verified). perm slot0=col1(k), slot1=col0(v).
        assert_eq!(without_rowid_storage_order(&[1], 2), vec![1, 0]);
        // Read declared v(0) at physical slot 1, k(1) at physical slot 0.
        assert_eq!(without_rowid_declared_to_physical(&[1], 2), vec![1, 0]);
        assert!(!without_rowid_pk_is_leading(&[1], 2));
    }

    #[test]
    fn wr_storage_order_reordered_composite_pk() {
        // CREATE TABLE u(a,b,c, PRIMARY KEY(b,a)) WITHOUT ROWID -> physical
        // record [b,a,c] (oracle-verified): perm = [1,0,2].
        assert_eq!(without_rowid_storage_order(&[1, 0], 3), vec![1, 0, 2]);
        assert_eq!(
            without_rowid_declared_to_physical(&[1, 0], 3),
            vec![1, 0, 2]
        );
        assert!(!without_rowid_pk_is_leading(&[1, 0], 3));
    }

    #[test]
    fn wr_storage_order_single_trailing_pk() {
        // CREATE TABLE w(a,b,c, PRIMARY KEY(c)) WITHOUT ROWID -> physical
        // record [c,a,b]: perm = [2,0,1], inverse = [1,2,0].
        assert_eq!(without_rowid_storage_order(&[2], 3), vec![2, 0, 1]);
        assert_eq!(without_rowid_declared_to_physical(&[2], 3), vec![1, 2, 0]);
        assert!(!without_rowid_pk_is_leading(&[2], 3));
    }

    #[test]
    fn wr_storage_order_perm_and_inverse_round_trip() {
        // For any (pk_indices, n_cols), perm and inverse compose to identity,
        // and perm is a valid permutation of 0..n_cols.
        for (pk, n) in [
            (vec![0usize], 1usize),
            (vec![1], 2),
            (vec![2], 3),
            (vec![1, 0], 3),
            (vec![2, 0], 4),
            (vec![3, 1], 4),
            (vec![0, 1, 2], 3),
        ] {
            let perm = without_rowid_storage_order(&pk, n);
            let inv = without_rowid_declared_to_physical(&pk, n);
            assert_eq!(perm.len(), n);
            let mut sorted = perm.clone();
            sorted.sort_unstable();
            assert_eq!(
                sorted,
                (0..n).collect::<Vec<_>>(),
                "perm must be a permutation"
            );
            for declared in 0..n {
                assert_eq!(perm[inv[declared]], declared, "inverse must undo perm");
            }
            // PK columns occupy the leading slots, in PK order.
            for (slot, &pk_col) in pk.iter().enumerate() {
                assert_eq!(perm[slot], pk_col, "PK columns must lead in PK order");
            }
        }
    }

    #[test]
    fn wr_storage_order_ignores_out_of_range_and_duplicate_pk() {
        // Defensive: out-of-range or duplicated PK indices are skipped so the
        // result stays a valid permutation.
        assert_eq!(without_rowid_storage_order(&[5], 3), vec![0, 1, 2]);
        assert_eq!(without_rowid_storage_order(&[1, 1], 3), vec![1, 0, 2]);
    }

    #[test]
    fn test_page_number_zero_rejected() {
        assert!(PageNumber::new(0).is_none());
        assert!(PageNumber::try_from(0u32).is_err());
    }

    #[test]
    fn page_number_max_u32_is_invalid() {
        assert!(PageNumber::new(u32::MAX).is_none());
        assert!(PageNumber::try_from(u32::MAX).is_err());
        assert_eq!(
            PageNumber::new(u32::MAX - 1)
                .expect("SQLite maximum page number should be valid")
                .get(),
            u32::MAX - 1
        );
    }

    #[test]
    fn page_number_serde_preserves_constructor_invariant() {
        let max =
            PageNumber::new(u32::MAX - 1).expect("SQLite maximum page number should be valid");
        let encoded = serde_json::to_string(&max).expect("PageNumber should serialize as a u32");
        assert_eq!(encoded, (u32::MAX - 1).to_string());
        assert_eq!(
            serde_json::from_str::<PageNumber>(&encoded)
                .expect("valid serialized PageNumber should decode"),
            max
        );

        let err = serde_json::from_str::<PageNumber>(&u32::MAX.to_string())
            .expect_err("serde must reject page numbers outside SQLite's valid range");
        assert!(
            err.to_string().contains("SQLite page number"),
            "unexpected serde error: {err}"
        );
    }

    #[test]
    fn page_number_valid() {
        let pn = PageNumber::new(1).unwrap();
        assert_eq!(pn.get(), 1);
        assert_eq!(pn, PageNumber::ONE);

        let pn = PageNumber::new(42).unwrap();
        assert_eq!(pn.get(), 42);
        assert_eq!(pn.to_string(), "42");
    }

    #[test]
    fn page_number_ordering() {
        let a = PageNumber::new(1).unwrap();
        let b = PageNumber::new(100).unwrap();
        assert!(a < b);
    }

    #[test]
    fn page_size_validation() {
        assert!(PageSize::new(0).is_none());
        assert!(PageSize::new(256).is_none());
        assert!(PageSize::new(511).is_none());
        assert!(PageSize::new(513).is_none());
        assert!(PageSize::new(1000).is_none());
        assert!(PageSize::new(131_072).is_none());

        assert!(PageSize::new(512).is_some());
        assert!(PageSize::new(1024).is_some());
        assert!(PageSize::new(4096).is_some());
        assert!(PageSize::new(8192).is_some());
        assert!(PageSize::new(16384).is_some());
        assert!(PageSize::new(32768).is_some());
        assert!(PageSize::new(65536).is_some());
    }

    #[test]
    fn page_size_defaults() {
        assert_eq!(PageSize::DEFAULT.get(), 4096);
        assert_eq!(PageSize::MIN.get(), 512);
        assert_eq!(PageSize::MAX.get(), 65536);
        assert_eq!(PageSize::default(), PageSize::DEFAULT);
    }

    #[test]
    fn page_data_clone_promotes_owned_bytes_to_shared_snapshot() {
        let page = PageData::from_vec(vec![1, 2, 3, 4]);
        let PageDataRepr::Owned { shared, .. } = &page.repr else {
            panic!("fresh page data should start owned");
        };
        assert!(
            shared.get().is_none(),
            "fresh page should not allocate Arc eagerly"
        );

        let cloned = page.clone();

        let PageDataRepr::Owned { shared, .. } = &page.repr else {
            panic!("original page should remain in owned mode");
        };
        assert!(
            shared.get().is_some(),
            "first clone should materialize a shared snapshot lazily"
        );
        assert!(
            matches!(cloned.repr, PageDataRepr::Shared(_)),
            "clone should observe the shared snapshot"
        );
    }

    #[test]
    fn page_data_mutation_reuses_owned_bytes_after_snapshot_clone() {
        let mut page = PageData::from_vec(vec![9, 8, 7, 6]);
        let snapshot = page.clone();

        page.as_bytes_mut()[0] = 1;

        assert_eq!(snapshot.as_bytes(), &[9, 8, 7, 6]);
        assert_eq!(page.as_bytes(), &[1, 8, 7, 6]);
        assert!(
            matches!(page.repr, PageDataRepr::Owned { .. }),
            "mutating the original owner should stay on its owned bytes"
        );
        let PageDataRepr::Owned { shared, .. } = &page.repr else {
            panic!("mutated page should remain in owned mode");
        };
        assert!(
            shared.get().is_none(),
            "mutating the original owner must invalidate the stale shared snapshot cache so later clones observe the new bytes"
        );
    }

    #[test]
    fn page_data_clone_after_owner_mutation_observes_latest_bytes() {
        let mut page = PageData::from_vec(vec![9, 8, 7, 6]);
        let first_snapshot = page.clone();

        page.as_bytes_mut()[0] = 1;
        let second_snapshot = page.clone();

        assert_eq!(first_snapshot.as_bytes(), &[9, 8, 7, 6]);
        assert_eq!(second_snapshot.as_bytes(), &[1, 8, 7, 6]);
        assert_eq!(page.as_bytes(), &[1, 8, 7, 6]);
    }

    /// Empty this thread's page-buffer pool, so a test starts from a known
    /// state even when the harness reuses its thread.
    fn drain_page_buffer_pool() {
        PAGE_BUFFER_POOL.with(|pool| {
            let mut pool = pool.borrow_mut();
            pool.bufs.clear();
            pool.size = 0;
            pool.limit = 0;
        });
    }

    fn fetch_copy(size: usize, byte: u8) -> PageData {
        PageData::from_fetch_copy(vec![byte; size])
    }

    /// What a b-tree stack entry does with its image when it is dropped.
    fn drop_as_stack_entry(mut page: PageData) {
        page.give_back_fetch_copy_buffer();
        drop(page);
    }

    #[test]
    fn bd_w37wf_copy_reuses_a_dropped_fetch_copy_buffer_and_holds_only_the_new_image() {
        drain_page_buffer_pool();
        let mut old = fetch_copy(4096, 0xAA);
        let old_ptr = old.as_bytes().as_ptr();
        old.give_back_fetch_copy_buffer();
        assert!(old.is_empty(), "the image gave its bytes away");
        assert_eq!(
            page_buffer_pool_state(),
            (4096, 1),
            "a given-back fetch copy is kept"
        );
        // A second give-back of the emptied, unmarked image does nothing.
        old.give_back_fetch_copy_buffer();
        drop(old);
        assert_eq!(page_buffer_pool_state(), (4096, 1));

        // Every byte of the new image differs from the dropped one, so a
        // buffer handed back with any old byte left in it fails here.
        let src: Vec<u8> = (0..4096_u32).map(|i| (i % 251) as u8 ^ 0x55).collect();
        let copy = copy_page_image(&src);
        assert_eq!(copy.as_ptr(), old_ptr, "the copy reuses the dropped buffer");
        assert_eq!(copy.len(), 4096);
        assert_eq!(copy.capacity(), 4096);
        assert_eq!(copy, src, "the reused buffer holds exactly the new image");
        assert_eq!(page_buffer_pool_state(), (4096, 0));

        // With the pool empty the copy comes from the allocator, same bytes.
        let fresh = copy_page_image(&src);
        assert_ne!(fresh.as_ptr(), copy.as_ptr());
        assert_eq!(fresh, src);
    }

    #[test]
    fn bd_w37wf_page_after_page_through_the_pool_never_shows_an_earlier_image() {
        drain_page_buffer_pool();
        // A cursor's pattern: fetch a page, drop the previous one, repeat.
        let mut held = PageData::from_fetch_copy(copy_page_image(&[0_u8; 1024]));
        for round in 1..=200_u32 {
            let image: Vec<u8> = (0..1024_u32)
                .map(|i| (i.wrapping_mul(31).wrapping_add(round * 7) % 256) as u8)
                .collect();
            let next = PageData::from_fetch_copy(copy_page_image(&image));
            assert_eq!(next.as_bytes(), image.as_slice(), "round {round}");
            drop_as_stack_entry(std::mem::replace(&mut held, next));
        }
        assert_eq!(held.len(), 1024);
        // Each round took one buffer and gave the previous page's back.
        assert_eq!(page_buffer_pool_state(), (1024, 1));
        drop_as_stack_entry(held);
        assert_eq!(page_buffer_pool_state(), (1024, 2));
    }

    #[test]
    fn bd_w37wf_only_unmodified_single_owner_fetch_copies_feed_the_pool() {
        drain_page_buffer_pool();
        // Images that are no fetch copy never reach the pool: a page built
        // from a caller's buffer (temporary stores, write sets) and a zeroed
        // page keep their bytes through a give-back and are freed, so the
        // pool still has no size.
        let mut plain = PageData::from_vec(vec![1_u8; 4096]);
        plain.give_back_fetch_copy_buffer();
        assert_eq!(
            plain.as_bytes(),
            &[1_u8; 4096][..],
            "a plain image keeps its bytes"
        );
        drop(plain);
        drop_as_stack_entry(PageData::zeroed(PageSize::DEFAULT));
        assert_eq!(page_buffer_pool_state(), (0, 0), "plain images are freed");

        // A fetch copy the caller changed loses its mark.
        let mut changed = fetch_copy(4096, 2);
        let before = changed.image_token();
        changed.as_bytes_mut()[0] = 9;
        assert_ne!(changed.image_token(), before);
        drop_as_stack_entry(changed);
        assert_eq!(page_buffer_pool_state(), (0, 0), "a changed copy is freed");

        // A fetch copy dropped anywhere but a give-back is freed: `PageData`
        // has no `Drop` of its own.
        drop(fetch_copy(4096, 6));
        assert_eq!(page_buffer_pool_state(), (0, 0), "a plain drop frees");

        // A clone shares an immutable snapshot and has no buffer to give;
        // its owner still does, and the clone keeps its own bytes.
        let owner = fetch_copy(4096, 3);
        let token = owner.image_token();
        assert_ne!(token, 0);
        let snapshot = owner.clone();
        assert_eq!(snapshot.image_token(), token, "a clone keeps the token");
        drop_as_stack_entry(snapshot.clone());
        assert_eq!(page_buffer_pool_state(), (0, 0), "a shared clone is freed");
        drop_as_stack_entry(owner);
        assert_eq!(
            page_buffer_pool_state(),
            (4096, 1),
            "the owner's buffer is kept"
        );
        assert!(snapshot.as_bytes().iter().all(|&b| b == 3));
        drop_as_stack_entry(snapshot);
        assert_eq!(page_buffer_pool_state(), (4096, 1));

        // `into_vec` hands the buffer to its caller; nothing is kept.
        let taken = fetch_copy(4096, 4).into_vec();
        assert_eq!(taken, vec![4_u8; 4096]);
        assert_eq!(page_buffer_pool_state(), (4096, 1));

        // Marked and unmarked tokens never collide.
        let plain = PageData::from_vec(vec![5_u8; 16]);
        let marked = PageData::from_fetch_copy(vec![5_u8; 16]);
        assert_ne!(plain.image_token(), marked.image_token());
    }

    #[test]
    fn bd_w37wf_pool_keeps_one_page_size_within_its_bound() {
        drain_page_buffer_pool();
        // Bounded: 4 KiB keeps 32.
        for _ in 0..100 {
            drop_as_stack_entry(fetch_copy(4096, 1));
        }
        assert_eq!(page_buffer_pool_state(), (4096, 32), "4 KiB buffers kept");

        // A buffer whose capacity is no page size, or a legal capacity only
        // partly filled, is freed and leaves the pool as it was.
        drop_as_stack_entry(fetch_copy(4000, 3));
        let mut partial = Vec::with_capacity(8192);
        partial.extend_from_slice(&[3_u8; 100]);
        drop_as_stack_entry(PageData::from_fetch_copy(partial));
        assert_eq!(page_buffer_pool_state(), (4096, 32));

        // A copy takes only a buffer of the pool's size: a 2 KiB copy and a
        // 100-byte copy come from the allocator and leave the pool full.
        let copy = copy_page_image(&[6_u8; 2048]);
        assert_eq!(copy.capacity(), 2048);
        assert_eq!(copy, vec![6_u8; 2048]);
        let short = copy_page_image(&[7_u8; 100]);
        assert_eq!(short, vec![7_u8; 100]);
        assert_eq!(page_buffer_pool_state(), (4096, 32));

        // A full buffer of another page size switches the pool to it, and
        // that size keeps its own bound: 64 KiB keeps 2, 512 keeps 32.
        for (size, kept) in [(65536_usize, 2_usize), (512, 32)] {
            for _ in 0..100 {
                drop_as_stack_entry(fetch_copy(size, 8));
            }
            assert_eq!(
                page_buffer_pool_state(),
                (size, kept),
                "{size}-byte buffers kept"
            );
        }
        let copy = copy_page_image(&[9_u8; 4096]);
        assert_eq!(copy, vec![9_u8; 4096]);
        assert_eq!(page_buffer_pool_state(), (512, 32));
        let copy = copy_page_image(&[10_u8; 512]);
        assert_eq!(copy, vec![10_u8; 512]);
        assert_eq!(page_buffer_pool_state(), (512, 31));
    }

    #[test]
    fn page_data_image_token_tracks_clone_and_mutation_boundaries() {
        let mut page = PageData::from_vec(vec![9, 8, 7, 6]);
        let original_token = page.image_token();
        let snapshot = page.clone();

        assert_eq!(
            snapshot.image_token(),
            original_token,
            "immutable clones must share the same page-image token"
        );

        page.as_bytes_mut()[0] = 1;
        assert_ne!(
            page.image_token(),
            original_token,
            "mutable access must move the owner to a fresh page-image token"
        );
        assert_eq!(
            snapshot.image_token(),
            original_token,
            "old snapshots retain the old image token"
        );

        let second_snapshot = page.clone();
        assert_eq!(
            second_snapshot.image_token(),
            page.image_token(),
            "new snapshots observe the latest token"
        );
    }

    #[test]
    fn page_data_placeholder_is_empty_and_its_token_is_no_images() {
        // bd-fq4jm: a b-tree entry lends its image out by swapping in a
        // placeholder, then compares tokens to learn whether the staged image
        // is still the one it showed. Token 0 is the placeholder's alone.
        let placeholder = PageData::placeholder();
        assert_eq!(placeholder.image_token(), 0);
        assert!(placeholder.as_bytes().is_empty());

        let mut page = PageData::from_vec(vec![1, 2, 3]);
        assert_ne!(page.image_token(), placeholder.image_token());
        page.as_bytes_mut()[0] = 9;
        assert_ne!(page.image_token(), placeholder.image_token());
        let mut shared = page.clone_shared();
        assert_ne!(shared.image_token(), placeholder.image_token());
        shared.as_bytes_mut()[1] = 8;
        assert_ne!(shared.image_token(), placeholder.image_token());
    }

    #[test]
    fn page_data_try_zero_extend_owned_to_preserves_owned_bytes_and_invalidates_stale_snapshot() {
        let mut page = PageData::from_vec(vec![9, 8, 7, 6]);
        let snapshot = page.clone();
        let original_token = page.image_token();

        assert!(page.try_zero_extend_owned_to(8));
        assert_eq!(page.as_bytes(), &[9, 8, 7, 6, 0, 0, 0, 0]);
        assert_eq!(snapshot.as_bytes(), &[9, 8, 7, 6]);
        assert_ne!(
            page.image_token(),
            original_token,
            "zero extension mutates the page image and must bump the token"
        );
        assert!(
            matches!(page.repr, PageDataRepr::Owned { .. }),
            "zero-extending an owned page should stay on the owned representation"
        );
        let PageDataRepr::Owned { shared, .. } = &page.repr else {
            panic!("zero-extended page should remain owned");
        };
        assert!(
            shared.get().is_none(),
            "zero-extending must invalidate any stale shared snapshot cache"
        );
    }

    #[test]
    fn page_data_try_zero_extend_owned_to_returns_false_for_shared_pages() {
        let original = PageData::from_vec(vec![1, 2, 3, 4]);
        let mut shared = original.clone();

        assert!(!shared.try_zero_extend_owned_to(8));
        assert_eq!(shared.as_bytes(), &[1, 2, 3, 4]);
    }

    #[test]
    fn page_data_clone_shared_reuses_arc_in_place_and_preserves_cow_snapshots() {
        let mut staged = PageData::from_vec(vec![10, 20, 30, 40]);
        let initial_token = staged.image_token();
        assert!(staged.is_uniquely_owned());

        // First clone_shared promotes Owned -> Shared once.
        let cursor_view = staged.clone_shared();
        assert_eq!(cursor_view.image_token(), initial_token);
        assert_eq!(cursor_view.as_bytes(), &[10, 20, 30, 40]);
        assert!(!staged.is_uniquely_owned());
        let promoted_ptr = staged.as_bytes().as_ptr();
        assert_eq!(cursor_view.as_bytes().as_ptr(), promoted_ptr);

        // Dropping the cursor's view restores unique ownership: as_bytes_mut
        // mutates the same Arc allocation in place with zero copy.
        drop(cursor_view);
        assert!(staged.is_uniquely_owned());
        staged.as_bytes_mut()[0] = 99;
        let second_token = staged.image_token();
        assert_ne!(second_token, initial_token);
        assert_eq!(staged.as_bytes().as_ptr(), promoted_ptr);
        assert_eq!(staged.as_bytes(), &[99, 20, 30, 40]);

        // Holding an immutable snapshot (e.g., a SAVEPOINT before-image)
        // triggers CoW on mutation and leaves the snapshot untouched.
        let savepoint_before = staged.clone_shared();
        assert_eq!(savepoint_before.as_bytes().as_ptr(), promoted_ptr);
        assert!(!staged.is_uniquely_owned());
        staged.as_bytes_mut()[1] = 77;
        assert_ne!(staged.as_bytes().as_ptr(), promoted_ptr);
        assert_eq!(savepoint_before.as_bytes(), &[99, 20, 30, 40]);
        assert_eq!(staged.as_bytes(), &[99, 77, 30, 40]);
    }

    fn make_header_for_tests() -> DatabaseHeader {
        DatabaseHeader {
            page_size: PageSize::DEFAULT,
            write_version: 2,
            read_version: 2,
            reserved_per_page: 0,
            change_counter: 7,
            page_count: 123,
            freelist_trunk: 0,
            freelist_count: 0,
            schema_cookie: 1,
            schema_format: 4,
            default_cache_size: -2000,
            largest_root_page: 0,
            text_encoding: TextEncoding::Utf8,
            text_encoding_unset: false,
            user_version: 0,
            incremental_vacuum: 0,
            application_id: 0,
            format_version: 0,
            db_file_id: [0u8; 16],
            version_valid_for: 7,
            sqlite_version: FRANKENSQLITE_SQLITE_VERSION_NUMBER,
        }
    }

    #[test]
    fn test_header_magic_validation() {
        let hdr = make_header_for_tests();
        let mut buf = hdr.to_bytes().unwrap();
        let parsed = DatabaseHeader::from_bytes(&buf).unwrap();
        assert_eq!(parsed, hdr);

        buf[0] = b'X';
        let err = DatabaseHeader::from_bytes(&buf).unwrap_err();
        assert!(matches!(err, DatabaseHeaderError::InvalidMagic));
    }

    #[test]
    fn test_header_page_size_encoding() {
        // 65536 is encoded as 1.
        let mut hdr = make_header_for_tests();
        hdr.page_size = PageSize::new(65_536).unwrap();
        let buf = hdr.to_bytes().unwrap();
        assert_eq!(u16::from_be_bytes([buf[16], buf[17]]), 1);
        assert_eq!(
            DatabaseHeader::from_bytes(&buf).unwrap().page_size.get(),
            65_536
        );

        // Typical values are stored literally.
        for size in [512u32, 1024, 2048, 4096, 8192, 16_384, 32_768] {
            hdr.page_size = PageSize::new(size).unwrap();
            let buf = hdr.to_bytes().unwrap();
            let expected_u16 = u16::try_from(size).unwrap();
            assert_eq!(u16::from_be_bytes([buf[16], buf[17]]), expected_u16);
            assert_eq!(
                DatabaseHeader::from_bytes(&buf).unwrap().page_size.get(),
                size
            );
        }

        // Non power-of-two rejected.
        let mut buf = make_header_for_tests().to_bytes().unwrap();
        buf[16..18].copy_from_slice(&1000u16.to_be_bytes());
        let err = DatabaseHeader::from_bytes(&buf).unwrap_err();
        assert!(matches!(err, DatabaseHeaderError::InvalidPageSize { .. }));
    }

    #[test]
    fn test_header_page_size_range() {
        let mut buf = make_header_for_tests().to_bytes().unwrap();
        buf[16..18].copy_from_slice(&256u16.to_be_bytes());
        let err = DatabaseHeader::from_bytes(&buf).unwrap_err();
        assert!(matches!(err, DatabaseHeaderError::InvalidPageSize { .. }));
    }

    #[test]
    fn test_header_write_read_version() {
        let mut hdr = make_header_for_tests();

        hdr.write_version = 2;
        hdr.read_version = 2;
        assert_eq!(
            hdr.open_mode(MAX_FILE_FORMAT_VERSION).unwrap(),
            DatabaseOpenMode::ReadWrite
        );

        hdr.read_version = 3;
        let err = hdr.open_mode(MAX_FILE_FORMAT_VERSION).unwrap_err();
        assert!(matches!(
            err,
            DatabaseHeaderError::UnsupportedReadVersion { .. }
        ));

        hdr.read_version = 2;
        hdr.write_version = 3;
        assert_eq!(
            hdr.open_mode(MAX_FILE_FORMAT_VERSION).unwrap(),
            DatabaseOpenMode::ReadOnly
        );
    }

    #[test]
    fn test_header_payload_fractions() {
        let mut buf = make_header_for_tests().to_bytes().unwrap();
        buf[21] = 65;
        let err = DatabaseHeader::from_bytes(&buf).unwrap_err();
        assert!(matches!(
            err,
            DatabaseHeaderError::InvalidPayloadFractions { .. }
        ));
    }

    #[test]
    fn test_header_usable_size_minimum() {
        // For 512-byte pages, reserved_per_page must be <= 32 (512-32=480).
        let mut buf = make_header_for_tests().to_bytes().unwrap();
        buf[16..18].copy_from_slice(&512u16.to_be_bytes());
        buf[20] = 33;
        let err = DatabaseHeader::from_bytes(&buf).unwrap_err();
        assert!(matches!(
            err,
            DatabaseHeaderError::UsableSizeTooSmall { .. }
        ));

        buf[20] = 32;
        DatabaseHeader::from_bytes(&buf).unwrap();
    }

    #[test]
    fn test_header_round_trip() {
        let hdr = make_header_for_tests();
        let buf1 = hdr.to_bytes().unwrap();
        let parsed = DatabaseHeader::from_bytes(&buf1).unwrap();
        assert_eq!(parsed, hdr);

        let buf2 = parsed.to_bytes().unwrap();
        assert_eq!(buf1, buf2);
    }

    #[test]
    fn test_btree_page_header_leaf() {
        let page_size = PageSize::new(512).unwrap();
        let mut page = vec![0u8; page_size.as_usize()];

        // Leaf table page.
        page[0] = 0x0D;
        page[1..3].copy_from_slice(&0u16.to_be_bytes()); // first freeblock
        page[3..5].copy_from_slice(&1u16.to_be_bytes()); // 1 cell
        page[5..7].copy_from_slice(&400u16.to_be_bytes()); // cell content start
        page[7] = 0; // fragmented bytes

        let hdr = BTreePageHeader::parse(&page, page_size, 0, false).unwrap();
        assert!(hdr.page_type.is_leaf());
        assert_eq!(hdr.header_size(), 8);
    }

    #[test]
    fn test_btree_page_header_interior() {
        let page_size = PageSize::new(512).unwrap();
        let mut page = vec![0u8; page_size.as_usize()];

        // Interior table page.
        page[0] = 0x05;
        page[1..3].copy_from_slice(&0u16.to_be_bytes());
        page[3..5].copy_from_slice(&0u16.to_be_bytes());
        page[5..7].copy_from_slice(&500u16.to_be_bytes());
        page[7] = 0;
        page[8..12].copy_from_slice(&2u32.to_be_bytes()); // right-most child

        let hdr = BTreePageHeader::parse(&page, page_size, 0, false).unwrap();
        assert!(hdr.page_type.is_interior());
        assert_eq!(hdr.header_size(), 12);
        assert_eq!(hdr.right_most_child.unwrap().get(), 2);
    }

    #[test]
    fn test_page1_offset_adjustment() {
        let page_size = PageSize::new(512).unwrap();
        let mut page = vec![0u8; page_size.as_usize()];

        // Page 1: B-tree header starts after the 100-byte DB header prefix.
        let h = DATABASE_HEADER_SIZE;
        page[h] = 0x0D; // leaf table
        page[h + 1..h + 3].copy_from_slice(&0u16.to_be_bytes());
        page[h + 3..h + 5].copy_from_slice(&1u16.to_be_bytes()); // 1 cell
        page[h + 5..h + 7].copy_from_slice(&300u16.to_be_bytes()); // cell content start
        page[h + 7] = 0;

        // Cell pointer array begins at h+8.
        page[h + 8..h + 10].copy_from_slice(&300u16.to_be_bytes());

        let hdr = BTreePageHeader::parse(&page, page_size, 0, true).unwrap();
        let ptrs = hdr.parse_cell_pointers(&page, page_size, 0).unwrap();
        assert_eq!(ptrs, vec![300u16]);
    }

    #[test]
    fn test_cell_pointer_array() {
        let page_size = PageSize::new(512).unwrap();
        let mut page = vec![0u8; page_size.as_usize()];

        page[0] = 0x0D;
        page[1..3].copy_from_slice(&0u16.to_be_bytes());
        page[3..5].copy_from_slice(&3u16.to_be_bytes()); // 3 cells
        page[5..7].copy_from_slice(&300u16.to_be_bytes());
        page[7] = 0;
        page[8..10].copy_from_slice(&300u16.to_be_bytes());
        page[10..12].copy_from_slice(&320u16.to_be_bytes());
        page[12..14].copy_from_slice(&340u16.to_be_bytes());

        let hdr = BTreePageHeader::parse(&page, page_size, 0, false).unwrap();
        let ptrs = hdr.parse_cell_pointers(&page, page_size, 0).unwrap();
        assert_eq!(ptrs, vec![300u16, 320u16, 340u16]);
    }

    #[test]
    fn test_freeblock_list_traversal() {
        let page_size = PageSize::new(512).unwrap();
        let mut page = vec![0u8; page_size.as_usize()];

        page[0] = 0x0D;
        page[1..3].copy_from_slice(&400u16.to_be_bytes()); // first freeblock
        page[3..5].copy_from_slice(&0u16.to_be_bytes());
        page[5..7].copy_from_slice(&400u16.to_be_bytes());
        page[7] = 0;

        // freeblock at 400 -> next 420, size 20
        page[400..402].copy_from_slice(&420u16.to_be_bytes());
        page[402..404].copy_from_slice(&20u16.to_be_bytes());
        // freeblock at 420 -> next 0, size 30
        page[420..422].copy_from_slice(&0u16.to_be_bytes());
        page[422..424].copy_from_slice(&30u16.to_be_bytes());

        let hdr = BTreePageHeader::parse(&page, page_size, 0, false).unwrap();
        let blocks = hdr.parse_freeblocks(&page, page_size, 0).unwrap();
        assert_eq!(
            blocks,
            vec![
                Freeblock {
                    offset: 400,
                    next: 420,
                    size: 20
                },
                Freeblock {
                    offset: 420,
                    next: 0,
                    size: 30
                }
            ]
        );
    }

    #[test]
    fn test_freeblock_min_size() {
        let page_size = PageSize::new(512).unwrap();
        let mut page = vec![0u8; page_size.as_usize()];

        page[0] = 0x0D;
        page[1..3].copy_from_slice(&400u16.to_be_bytes());
        page[3..5].copy_from_slice(&0u16.to_be_bytes());
        page[5..7].copy_from_slice(&400u16.to_be_bytes());
        page[7] = 0;

        page[400..402].copy_from_slice(&0u16.to_be_bytes());
        page[402..404].copy_from_slice(&3u16.to_be_bytes()); // invalid

        let hdr = BTreePageHeader::parse(&page, page_size, 0, false).unwrap();
        let err = hdr.parse_freeblocks(&page, page_size, 0).unwrap_err();
        assert!(matches!(err, BTreePageError::InvalidFreeblock { .. }));
    }

    #[test]
    fn test_fragment_defrag_threshold() {
        assert!(!would_exceed_fragmented_free_bytes(60, 0));
        assert!(would_exceed_fragmented_free_bytes(60, 1));
        assert!(would_exceed_fragmented_free_bytes(59, 2));
    }

    #[test]
    fn test_e2e_bd_1a32() {
        use std::fs::File;
        use std::io::{Read, Seek};
        use std::process::Command;
        use std::sync::atomic::{AtomicUsize, Ordering};

        static COUNTER: AtomicUsize = AtomicUsize::new(0);

        // If sqlite3 isn't available in the environment, skip.
        if Command::new("sqlite3").arg("--version").output().is_err() {
            return;
        }

        let mut path = std::env::temp_dir();
        path.push(format!(
            "fsqlite_bd_1a32_{}_{}.sqlite",
            std::process::id(),
            COUNTER.fetch_add(1, Ordering::Relaxed)
        ));

        let status = Command::new("sqlite3")
            .arg(&path)
            .arg("CREATE TABLE t(x); INSERT INTO t VALUES(1);")
            .status()
            .expect("sqlite3 execution failed");
        assert!(status.success());

        let mut f = File::open(&path).expect("open temp db");
        let mut header_bytes = [0u8; DATABASE_HEADER_SIZE];
        f.read_exact(&mut header_bytes).expect("read db header");
        let header = DatabaseHeader::from_bytes(&header_bytes).expect("parse db header");
        assert_eq!(header.schema_format, 4);
        assert_eq!(
            header.open_mode(MAX_FILE_FORMAT_VERSION).unwrap(),
            DatabaseOpenMode::ReadWrite
        );

        // Re-serialize the parsed header and verify byte-for-byte equivalence.
        let hdr2 = header.to_bytes().expect("serialize header");
        assert_eq!(header_bytes, hdr2);

        // Parse page 1 B-tree header from the first page.
        let page_size = header.page_size;
        let mut page1 = vec![0u8; page_size.as_usize()];
        f.rewind().expect("rewind");
        f.read_exact(&mut page1).expect("read page 1");
        let btree_hdr = BTreePageHeader::parse(&page1, page_size, header.reserved_per_page, true)
            .expect("parse page1 btree header");
        assert_eq!(btree_hdr.header_offset, DATABASE_HEADER_SIZE);
    }

    #[test]
    fn test_varint_signed_cast() {
        use crate::serial_type::{read_varint, write_varint};

        // Varint-decoded u64 cast to i64 produces correct two's complement for rowids.
        let test_cases: &[(u64, i64)] = &[
            (0, 0),
            (1, 1),
            (0x7FFF_FFFF_FFFF_FFFF, i64::MAX),
            (u64::MAX, -1),
            (0x8000_0000_0000_0000, i64::MIN),
        ];
        let mut buf = [0u8; 9];
        for &(unsigned, expected_signed) in test_cases {
            let written = write_varint(&mut buf, unsigned);
            let (decoded, consumed) = read_varint(&buf[..written]).unwrap();
            assert_eq!(decoded, unsigned);
            assert_eq!(consumed, written);
            #[allow(clippy::cast_possible_wrap)]
            let signed = decoded as i64;
            assert_eq!(
                signed, expected_signed,
                "u64 {unsigned} should cast to i64 {expected_signed}, got {signed}"
            );
        }
    }

    #[test]
    fn test_reserved_bytes_72_91_zero_when_unstamped() {
        // Legacy/unstamped path: a header with a zero format_version and a zero
        // db_file_id ([0u8; 16] by default) leaves the entire reserved region
        // (72..92) zero, staying byte-faithful to stock C SQLite. bd-85x9y adds
        // the db-file identity at 76..92 but a never-stamped database keeps it
        // all-zero.
        let hdr = make_header_for_tests();
        assert_eq!(hdr.db_file_id, [0u8; 16]);
        let buf = hdr.to_bytes().unwrap();
        for (i, &byte) in buf.iter().enumerate().take(92).skip(72) {
            assert_eq!(byte, 0, "byte {i} should be zero (reserved region)");
        }

        let mut hdr2 = make_header_for_tests();
        hdr2.application_id = 0xDEAD_BEEF;
        hdr2.user_version = 42;
        let buf2 = hdr2.to_bytes().unwrap();
        for (i, &byte) in buf2.iter().enumerate().take(92).skip(72) {
            assert_eq!(byte, 0, "byte {i} should be zero even with custom app_id");
        }
    }

    #[test]
    fn test_db_file_id_roundtrip_stamped() {
        // bd-85x9y / GH#364: a stamped fresh database carries a non-zero
        // creation-stable identity at header bytes 76..92 that survives a
        // write/reopen round-trip unchanged, and never disturbs the neighbouring
        // format-version slot (72..76) or version-valid-for field (92..96).
        let sample_id: [u8; 16] = [
            0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99, 0xAA, 0xBB, 0xCC, 0xDD, 0xEE,
            0xF0, 0x0F,
        ];
        let mut hdr = make_header_for_tests();
        hdr.set_db_file_id(sample_id);
        let buf = hdr.to_bytes().unwrap();
        // The identity lands exactly at 76..92, as raw bytes.
        assert_eq!(&buf[76..92], &sample_id[..]);
        // The format-version slot stays byte-faithful to the (unstamped) value.
        assert_eq!(&buf[72..76], &[0, 0, 0, 0]);

        // Reopen: the identity reads back bit-for-bit and the whole header is
        // stable across the round-trip.
        let parsed = DatabaseHeader::from_bytes(&buf).unwrap();
        assert_eq!(parsed.db_file_id, sample_id);
        assert_eq!(parsed, hdr);
        // A second write reproduces the identical bytes (stable across rewrites).
        assert_eq!(parsed.to_bytes().unwrap(), buf);

        // A default (never-stamped) header still reads back all-zero.
        let legacy =
            DatabaseHeader::from_bytes(&make_header_for_tests().to_bytes().unwrap()).unwrap();
        assert_eq!(legacy.db_file_id, [0u8; 16]);
    }

    #[test]
    fn test_format_version_default_is_legacy_zero() {
        // bd-yaomh.6: a default header is byte-faithful to stock — the reserved
        // region (incl. the format-version slot at 72..76) stays zero.
        let hdr = make_header_for_tests();
        assert_eq!(hdr.format_version, 0);
        let buf = hdr.to_bytes().unwrap();
        assert_eq!(&buf[72..76], &[0, 0, 0, 0]);
        assert_eq!(DatabaseHeader::from_bytes(&buf).unwrap().format_version, 0);
    }

    #[test]
    fn test_format_version_roundtrip_stamped() {
        // bd-yaomh.6: stamping CURRENT round-trips and lands big-endian at 72.
        let mut hdr = make_header_for_tests();
        hdr.set_format_version(CURRENT_FSQLITE_FORMAT_VERSION);
        let buf = hdr.to_bytes().unwrap();
        assert_eq!(
            u32::from_be_bytes([buf[72], buf[73], buf[74], buf[75]]),
            CURRENT_FSQLITE_FORMAT_VERSION
        );
        // The rest of the reserved region stays zero.
        for (i, &byte) in buf.iter().enumerate().take(92).skip(76) {
            assert_eq!(byte, 0, "byte {i} beyond format_version must stay zero");
        }
        let parsed = DatabaseHeader::from_bytes(&buf).unwrap();
        assert_eq!(parsed, hdr);
        assert_eq!(parsed.format_version, CURRENT_FSQLITE_FORMAT_VERSION);
    }

    #[test]
    fn test_format_version_newer_is_refused() {
        // bd-yaomh.6: a build refuses a database whose format is newer than it
        // understands, mirroring the read_version refusal.
        let mut hdr = make_header_for_tests();
        hdr.set_format_version(CURRENT_FSQLITE_FORMAT_VERSION + 1);
        let buf = hdr.to_bytes().unwrap();
        let err = DatabaseHeader::from_bytes(&buf).unwrap_err();
        assert_eq!(
            err,
            DatabaseHeaderError::NewerFormat {
                on_disk: CURRENT_FSQLITE_FORMAT_VERSION + 1,
                supported: CURRENT_FSQLITE_FORMAT_VERSION,
            }
        );
        let msg = err.to_string();
        assert!(msg.contains("newer fsqlite"), "message was: {msg}");
        assert!(msg.contains("refusing to open"), "message was: {msg}");
    }

    #[test]
    fn test_format_version_equal_and_older_open() {
        // Equal to CURRENT and any older/legacy value must open cleanly.
        for version in [0, CURRENT_FSQLITE_FORMAT_VERSION] {
            let mut hdr = make_header_for_tests();
            hdr.set_format_version(version);
            let buf = hdr.to_bytes().unwrap();
            assert_eq!(
                DatabaseHeader::from_bytes(&buf).unwrap().format_version,
                version
            );
        }
    }

    #[test]
    fn test_format_version_forward_compat_ignores_reserved_tail() {
        // bd-yaomh.6 bidirectional compatibility: `from_bytes` reads only the
        // format-version slot (72..76) and MUST ignore the rest of SQLite's
        // reserved-for-expansion region (76..92). A future FrankenSQLite that
        // populates those bytes for a new field must still be openable by this
        // (older) reader whenever the on-disk `format_version` is compatible —
        // otherwise a forward-compatible field addition would break rollback.
        // This guards against `from_bytes` ever regressing into enforcing zero
        // on 76..92 (which the current implementation deliberately does not).
        for version in [0, CURRENT_FSQLITE_FORMAT_VERSION] {
            let mut hdr = make_header_for_tests();
            hdr.set_format_version(version);
            let mut buf = hdr.to_bytes().unwrap();
            // Simulate a future writer using the reserved tail (bytes 76..92).
            for byte in &mut buf[76..92] {
                *byte = 0x5A;
            }
            let parsed = DatabaseHeader::from_bytes(&buf)
                .expect("a compatible format_version must parse despite a populated reserved tail");
            assert_eq!(parsed.format_version, version);
            // The reserved tail is not surfaced through any header field; the
            // documented version fields past it still read correctly.
            assert_eq!(parsed.version_valid_for, hdr.version_valid_for);
            assert_eq!(parsed.sqlite_version, hdr.sqlite_version);
        }
    }

    #[test]
    fn test_format_version_u32_max_is_refused() {
        // Boundary: an absurdly-new on-disk format is still cleanly refused
        // (exact NewerFormat verdict, no wraparound), not accepted or panicked.
        let mut hdr = make_header_for_tests();
        hdr.set_format_version(u32::MAX);
        let buf = hdr.to_bytes().unwrap();
        assert_eq!(
            DatabaseHeader::from_bytes(&buf).unwrap_err(),
            DatabaseHeaderError::NewerFormat {
                on_disk: u32::MAX,
                supported: CURRENT_FSQLITE_FORMAT_VERSION,
            }
        );
    }

    #[test]
    fn test_version_valid_for_stale() {
        let mut hdr = make_header_for_tests();
        hdr.change_counter = 7;
        hdr.version_valid_for = 7;
        assert!(!hdr.is_page_count_stale());

        hdr.version_valid_for = 5;
        assert!(hdr.is_page_count_stale());

        hdr.page_size = PageSize::new(4096).unwrap();
        assert_eq!(hdr.page_count_from_file_size(4096 * 100), Some(100));
        assert_eq!(hdr.page_count_from_file_size(4096), Some(1));
        assert!(hdr.page_count_from_file_size(5000).is_none());
        assert!(hdr.page_count_from_file_size(0).is_none());
    }

    #[test]
    fn test_reserved_space_per_page() {
        let mut hdr = make_header_for_tests();
        hdr.page_size = PageSize::new(4096).unwrap();
        hdr.reserved_per_page = 40;
        let usable = hdr.page_size.usable(hdr.reserved_per_page);
        assert_eq!(usable, 4056);

        let buf = hdr.to_bytes().unwrap();
        let parsed = DatabaseHeader::from_bytes(&buf).unwrap();
        assert_eq!(parsed.reserved_per_page, 40);
        assert_eq!(parsed.page_size.usable(parsed.reserved_per_page), 4056);
    }

    #[test]
    fn test_header_text_encoding_invalid() {
        let mut buf = make_header_for_tests().to_bytes().unwrap();
        buf[56..60].copy_from_slice(&4u32.to_be_bytes());
        let err = DatabaseHeader::from_bytes(&buf).unwrap_err();
        assert!(matches!(
            err,
            DatabaseHeaderError::InvalidTextEncoding { raw: 4 }
        ));

        buf[56..60].copy_from_slice(&5u32.to_be_bytes());
        let err = DatabaseHeader::from_bytes(&buf).unwrap_err();
        assert!(matches!(
            err,
            DatabaseHeaderError::InvalidTextEncoding { raw: 5 }
        ));
    }

    /// bd-25au0: stock SQLite writes schema format 0 and text encoding 0 while
    /// the schema is empty (e.g. a file that only saw `PRAGMA user_version`).
    /// Both parse, read as UTF-8, and re-encode byte-for-byte. The legacy
    /// formats 1..=3 stay refused.
    #[test]
    fn test_header_empty_schema_format_and_encoding_zero_round_trip() {
        let mut buf = make_header_for_tests().to_bytes().unwrap();
        buf[44..48].copy_from_slice(&0u32.to_be_bytes());
        buf[56..60].copy_from_slice(&0u32.to_be_bytes());
        let parsed = DatabaseHeader::from_bytes(&buf).unwrap();
        assert_eq!(parsed.schema_format, 0);
        assert_eq!(parsed.text_encoding, TextEncoding::Utf8);
        assert!(parsed.text_encoding_unset);
        assert_eq!(parsed.to_bytes().unwrap(), buf);

        let mut stamped = parsed;
        stamped.schema_format = 4;
        stamped.text_encoding_unset = false;
        let stamped_bytes = stamped.to_bytes().unwrap();
        assert_eq!(&stamped_bytes[44..48], &4u32.to_be_bytes());
        assert_eq!(&stamped_bytes[56..60], &1u32.to_be_bytes());

        let mut utf16 = DatabaseHeader::from_bytes(&buf).unwrap();
        utf16.text_encoding = TextEncoding::Utf16le;
        assert_eq!(&utf16.to_bytes().unwrap()[56..60], &2u32.to_be_bytes());

        for legacy in 1u32..=3 {
            buf[44..48].copy_from_slice(&legacy.to_be_bytes());
            assert!(matches!(
                DatabaseHeader::from_bytes(&buf).unwrap_err(),
                DatabaseHeaderError::InvalidSchemaFormat { raw } if raw == legacy
            ));
        }
    }

    /// A legacy schema format is a valid stock file: refused with the upgrade
    /// path, never reported as malformed. An impossible format value is still
    /// corruption, and a newer FrankenSQLite format keeps its dedicated error.
    #[test]
    fn test_header_error_caller_mapping() {
        for legacy in 1u32..=3 {
            let error = DatabaseHeaderError::InvalidSchemaFormat { raw: legacy }
                .to_franken_error("database header invalid");
            let fsqlite_error::FrankenError::NotImplemented(message) = &error else {
                panic!("legacy format {legacy} must be a refusal, got {error:?}");
            };
            assert!(message.contains(&format!("legacy schema format {legacy}")));
            assert!(message.contains("VACUUM"), "{message}");
        }
        for impossible in [5u32, 7, u32::MAX] {
            let error = DatabaseHeaderError::InvalidSchemaFormat { raw: impossible }
                .to_franken_error("database header invalid");
            assert!(
                matches!(&error, fsqlite_error::FrankenError::DatabaseCorrupt { detail }
                    if detail == &format!("database header invalid: invalid schema format: {impossible}")),
                "{error:?}"
            );
        }
        for not_a_database in [
            DatabaseHeaderError::InvalidMagic,
            DatabaseHeaderError::InvalidPageSize { raw: 3 },
            DatabaseHeaderError::InvalidPayloadFractions {
                max: 0,
                min: 32,
                leaf: 32,
            },
            DatabaseHeaderError::UsableSizeTooSmall {
                page_size: 512,
                reserved_per_page: 40,
                usable_size: 472,
            },
            DatabaseHeaderError::UnsupportedReadVersion {
                read_version: 3,
                max_supported: 2,
            },
        ] {
            let error = not_a_database.to_franken_error("ctx");
            assert_eq!(error.error_code(), fsqlite_error::ErrorCode::NotADb);
            assert_eq!(
                error.to_string(),
                format!("file is not a database: ctx: {not_a_database}")
            );
        }
        assert!(matches!(
            DatabaseHeaderError::InvalidTextEncoding { raw: 9 }.to_franken_error("ctx"),
            fsqlite_error::FrankenError::DatabaseCorrupt { .. }
        ));
        assert!(matches!(
            DatabaseHeaderError::NewerFormat {
                on_disk: 9,
                supported: 2
            }
            .to_franken_error("ctx"),
            fsqlite_error::FrankenError::NewerFormat {
                on_disk: 9,
                supported: 2
            }
        ));
    }

    #[test]
    fn test_btree_page_type_classification() {
        assert_eq!(
            BTreePageType::from_byte(0x02),
            Some(BTreePageType::InteriorIndex)
        );
        assert_eq!(
            BTreePageType::from_byte(0x05),
            Some(BTreePageType::InteriorTable)
        );
        assert_eq!(
            BTreePageType::from_byte(0x0A),
            Some(BTreePageType::LeafIndex)
        );
        assert_eq!(
            BTreePageType::from_byte(0x0D),
            Some(BTreePageType::LeafTable)
        );

        assert!(BTreePageType::from_byte(0x00).is_none());
        assert!(BTreePageType::from_byte(0x01).is_none());
        assert!(BTreePageType::from_byte(0xFF).is_none());

        assert!(BTreePageType::InteriorTable.is_interior());
        assert!(BTreePageType::InteriorTable.is_table());
        assert!(!BTreePageType::InteriorTable.is_leaf());
        assert!(!BTreePageType::InteriorTable.is_index());

        assert!(BTreePageType::LeafIndex.is_leaf());
        assert!(BTreePageType::LeafIndex.is_index());
        assert!(!BTreePageType::LeafIndex.is_interior());
        assert!(!BTreePageType::LeafIndex.is_table());
    }

    #[test]
    fn test_invalid_page_type_rejected() {
        let page_size = PageSize::new(512).unwrap();
        let mut page = vec![0u8; page_size.as_usize()];
        page[0] = 0x01;
        let err = BTreePageHeader::parse(&page, page_size, 0, false).unwrap_err();
        assert!(matches!(err, BTreePageError::InvalidPageType { raw: 0x01 }));
    }

    #[test]
    fn test_freeblock_loop_detected() {
        let page_size = PageSize::new(512).unwrap();
        let mut page = vec![0u8; page_size.as_usize()];

        page[0] = 0x0D;
        page[1..3].copy_from_slice(&400u16.to_be_bytes()); // first freeblock
        page[3..5].copy_from_slice(&0u16.to_be_bytes()); // 0 cells
        // cell_content_start must be <= 400 so freeblocks are valid
        page[5..7].copy_from_slice(&300u16.to_be_bytes());
        page[7] = 0;

        // freeblock at 400 -> next 420, size 20
        page[400..402].copy_from_slice(&420u16.to_be_bytes());
        page[402..404].copy_from_slice(&20u16.to_be_bytes());
        // freeblock at 420 -> next 400 (LOOP), size 20
        page[420..422].copy_from_slice(&400u16.to_be_bytes());
        page[422..424].copy_from_slice(&20u16.to_be_bytes());

        let hdr = BTreePageHeader::parse(&page, page_size, 0, false).unwrap();
        let err = hdr.parse_freeblocks(&page, page_size, 0).unwrap_err();
        assert!(matches!(err, BTreePageError::FreeblockLoop { .. }));
    }

    #[test]
    fn test_fragmented_free_bytes_max() {
        let page_size = PageSize::new(512).unwrap();
        let mut page = vec![0u8; page_size.as_usize()];

        page[0] = 0x0D;
        page[5..7].copy_from_slice(&500u16.to_be_bytes()); // valid cell_content_start
        page[7] = 61; // exceeds max of 60
        let err = BTreePageHeader::parse(&page, page_size, 0, false).unwrap_err();
        assert!(matches!(
            err,
            BTreePageError::InvalidFragmentedFreeBytes { raw: 61, max: 60 }
        ));

        // 60 is exactly the limit -- should succeed
        page[7] = 60;
        BTreePageHeader::parse(&page, page_size, 0, false).unwrap();
    }

    #[test]
    fn test_error_variants_distinct_display() {
        let errors: Vec<DatabaseHeaderError> = vec![
            DatabaseHeaderError::InvalidMagic,
            DatabaseHeaderError::InvalidPageSize { raw: 100 },
            DatabaseHeaderError::InvalidPayloadFractions {
                max: 65,
                min: 32,
                leaf: 32,
            },
            DatabaseHeaderError::UsableSizeTooSmall {
                page_size: 512,
                reserved_per_page: 33,
                usable_size: 479,
            },
            DatabaseHeaderError::UnsupportedReadVersion {
                read_version: 3,
                max_supported: 2,
            },
            DatabaseHeaderError::InvalidTextEncoding { raw: 4 },
            DatabaseHeaderError::InvalidSchemaFormat { raw: 2 },
        ];

        let displays: Vec<String> = errors
            .iter()
            .map(std::string::ToString::to_string)
            .collect();
        for (i, d) in displays.iter().enumerate() {
            assert!(!d.is_empty(), "error variant {i} has empty display");
            for (j, d2) in displays.iter().enumerate() {
                if i != j {
                    assert_ne!(d, d2, "error variants {i} and {j} have identical display");
                }
            }
        }
    }

    // ── bd-94us §11.11-11.12 sqlite_master + encoding tests ────────────

    #[test]
    fn test_sqlite_master_page1_root() {
        // sqlite_master is always rooted at page 1.
        // On creation, page 1 is a table leaf (0x0D) with 0 cells.
        let page_size = PageSize::new(4096).unwrap();
        let mut page = [0u8; 4096];
        // Page 1 has 100-byte database header prefix.
        // B-tree header starts at offset 100 for page 1.
        page[..16].copy_from_slice(b"SQLite format 3\0");
        page[16..18].copy_from_slice(&4096u16.to_be_bytes()); // page size
        page[100] = 0x0D; // leaf table page type at header offset
        // cell count = 0 at offset 103
        page[103..105].copy_from_slice(&0u16.to_be_bytes());
        // cell content area start = page_size at offset 105
        page[105..107].copy_from_slice(&4096u16.to_be_bytes()); // cell content area at end of page

        let page_type = BTreePageType::from_byte(page[100]);
        assert_eq!(page_type, Some(BTreePageType::LeafTable));
        let hdr = BTreePageHeader::parse(&page, page_size, 0, true).expect("valid leaf header");
        assert_eq!(hdr.cell_count, 0, "fresh sqlite_master has 0 rows");
    }

    #[test]
    fn test_sqlite_master_schema_columns() {
        // sqlite_master has exactly 5 columns: type, name, tbl_name, rootpage, sql.
        let columns = ["type", "name", "tbl_name", "rootpage", "sql"];
        assert_eq!(columns.len(), 5);
        // Verify the valid type values.
        let valid_types = ["table", "index", "view", "trigger"];
        assert_eq!(valid_types.len(), 4);
    }

    #[test]
    fn test_encoding_utf8_default() {
        // New database defaults to text encoding 1 (UTF-8).
        let hdr = DatabaseHeader::default();
        assert_eq!(hdr.text_encoding, TextEncoding::Utf8);

        let bytes = hdr.to_bytes().expect("encode");
        // Header offset 56 stores encoding as big-endian u32.
        let enc_raw = u32::from_be_bytes([bytes[56], bytes[57], bytes[58], bytes[59]]);
        assert_eq!(enc_raw, 1, "UTF-8 encoding stored as 1 at offset 56");
    }

    #[test]
    fn test_encoding_utf16le() {
        let mut hdr = make_header_for_tests();
        hdr.text_encoding = TextEncoding::Utf16le;
        let bytes = hdr.to_bytes().expect("encode");
        let enc_raw = u32::from_be_bytes([bytes[56], bytes[57], bytes[58], bytes[59]]);
        assert_eq!(enc_raw, 2, "UTF-16LE encoding stored as 2");

        let parsed = DatabaseHeader::from_bytes(&bytes).expect("decode");
        assert_eq!(parsed.text_encoding, TextEncoding::Utf16le);
    }

    #[test]
    fn test_encoding_utf16be() {
        let mut hdr = make_header_for_tests();
        hdr.text_encoding = TextEncoding::Utf16be;
        let bytes = hdr.to_bytes().expect("encode");
        let enc_raw = u32::from_be_bytes([bytes[56], bytes[57], bytes[58], bytes[59]]);
        assert_eq!(enc_raw, 3, "UTF-16BE encoding stored as 3");

        let parsed = DatabaseHeader::from_bytes(&bytes).expect("decode");
        assert_eq!(parsed.text_encoding, TextEncoding::Utf16be);
    }

    #[test]
    fn test_text_encoding_runtime_support() {
        assert!(TextEncoding::Utf8.is_runtime_supported());
        assert!(!TextEncoding::Utf16le.is_runtime_supported());
        assert!(!TextEncoding::Utf16be.is_runtime_supported());
    }

    #[test]
    fn test_text_encoding_read_write_support() {
        // Read and write admission both allow UTF-8 and UTF-16LE/BE (bd-bld9w.7).
        for enc in [
            TextEncoding::Utf8,
            TextEncoding::Utf16le,
            TextEncoding::Utf16be,
        ] {
            assert!(enc.is_read_supported());
            assert!(enc.is_write_supported());
        }
    }

    #[test]
    fn test_encoding_immutable_after_creation() {
        // The generic header codec represents every valid SQLite encoding.
        // Runtime admission is a separate policy enforced through
        // TextEncoding::is_runtime_supported().
        let hdr1 = make_header_for_tests();
        assert_eq!(hdr1.text_encoding, TextEncoding::Utf8);
        let bytes1 = hdr1.to_bytes().expect("encode");

        let mut hdr2 = hdr1;
        hdr2.text_encoding = TextEncoding::Utf16le;
        let bytes2 = hdr2.to_bytes().expect("encode");

        // The encoding field differs in the serialized bytes.
        assert_ne!(
            bytes1[56..60],
            bytes2[56..60],
            "different encodings must serialize differently"
        );
    }

    #[test]
    fn test_binary_collation_memcmp_utf8() {
        // BINARY collation uses memcmp on raw bytes.
        // For UTF-8, memcmp produces correct Unicode code point ordering.
        let a = "abc";
        let b = "abd";
        assert!(
            a.as_bytes() < b.as_bytes(),
            "memcmp ordering for ASCII UTF-8"
        );

        // Multi-byte UTF-8: 'é' (U+00E9) = [0xC3, 0xA9], 'z' (U+007A) = [0x7A].
        // In code point order: 'z' (122) < 'é' (233).
        // In byte order: 0x7A < 0xC3, so 'z' < 'é' — same as code point order.
        let z = "z";
        let e_acute = "é";
        assert!(
            z.as_bytes() < e_acute.as_bytes(),
            "UTF-8 memcmp preserves code point order"
        );
    }

    // ── bd-16ov §12.15-12.16 Type Affinity tests ────────────────────────

    #[test]
    fn test_affinity_int_keyword() {
        assert_eq!(
            TypeAffinity::from_type_name("INTEGER"),
            TypeAffinity::Integer
        );
        assert_eq!(TypeAffinity::from_type_name("INT"), TypeAffinity::Integer);
        assert_eq!(
            TypeAffinity::from_type_name("TINYINT"),
            TypeAffinity::Integer
        );
        assert_eq!(
            TypeAffinity::from_type_name("SMALLINT"),
            TypeAffinity::Integer
        );
        assert_eq!(
            TypeAffinity::from_type_name("MEDIUMINT"),
            TypeAffinity::Integer
        );
        assert_eq!(
            TypeAffinity::from_type_name("BIGINT"),
            TypeAffinity::Integer
        );
        assert_eq!(
            TypeAffinity::from_type_name("UNSIGNED BIG INT"),
            TypeAffinity::Integer
        );
        assert_eq!(TypeAffinity::from_type_name("INT2"), TypeAffinity::Integer);
        assert_eq!(TypeAffinity::from_type_name("INT8"), TypeAffinity::Integer);
    }

    #[test]
    fn test_affinity_text_keyword() {
        assert_eq!(TypeAffinity::from_type_name("TEXT"), TypeAffinity::Text);
        assert_eq!(
            TypeAffinity::from_type_name("CHARACTER(20)"),
            TypeAffinity::Text
        );
        assert_eq!(
            TypeAffinity::from_type_name("VARCHAR(255)"),
            TypeAffinity::Text
        );
        assert_eq!(
            TypeAffinity::from_type_name("VARYING CHARACTER(255)"),
            TypeAffinity::Text
        );
        assert_eq!(
            TypeAffinity::from_type_name("NCHAR(55)"),
            TypeAffinity::Text
        );
        assert_eq!(
            TypeAffinity::from_type_name("NATIVE CHARACTER(70)"),
            TypeAffinity::Text
        );
        assert_eq!(
            TypeAffinity::from_type_name("NVARCHAR(100)"),
            TypeAffinity::Text
        );
        assert_eq!(TypeAffinity::from_type_name("CLOB"), TypeAffinity::Text);
    }

    #[test]
    fn test_affinity_blob_keyword() {
        assert_eq!(TypeAffinity::from_type_name("BLOB"), TypeAffinity::Blob);
        assert_eq!(TypeAffinity::from_type_name("blob"), TypeAffinity::Blob);
    }

    #[test]
    fn test_affinity_empty_type_name_is_numeric() {
        // sqlite3AffinityType("") keeps its NUMERIC default: SQLite 3.54.1
        // stores '12' as an integer in a column declared `""` and gives
        // CAST('12' AS "") the integer 12 (bd-v41ro). A column with no type
        // at all is BLOB, decided by the caller.
        assert_eq!(TypeAffinity::from_type_name(""), TypeAffinity::Numeric);
    }

    #[test]
    fn test_affinity_folds_ascii_case_only() {
        // `ı` (U+0131) upper-cases to `I` in Unicode, which would read
        // `ınteger` as INTEGER; SQLite folds ASCII only and finds no INT.
        assert_eq!(
            TypeAffinity::from_type_name("\u{131}nteger"),
            TypeAffinity::Numeric
        );
        assert_eq!(
            TypeAffinity::from_type_name("\u{131}nt"),
            TypeAffinity::Numeric
        );
        // Rule order, not position: INT wins over an earlier CHAR, TEXT over
        // a later BLOB, BLOB over an earlier REAL.
        assert_eq!(
            TypeAffinity::from_type_name("CHARINT"),
            TypeAffinity::Integer
        );
        assert_eq!(TypeAffinity::from_type_name("TEXTBLOB"), TypeAffinity::Text);
        assert_eq!(TypeAffinity::from_type_name("REALBLOB"), TypeAffinity::Blob);
        assert_eq!(TypeAffinity::from_type_name("x"), TypeAffinity::Numeric);
    }

    #[test]
    fn test_affinity_real_keyword() {
        assert_eq!(TypeAffinity::from_type_name("REAL"), TypeAffinity::Real);
        assert_eq!(TypeAffinity::from_type_name("DOUBLE"), TypeAffinity::Real);
        assert_eq!(
            TypeAffinity::from_type_name("DOUBLE PRECISION"),
            TypeAffinity::Real
        );
        assert_eq!(TypeAffinity::from_type_name("FLOAT"), TypeAffinity::Real);
    }

    #[test]
    fn test_affinity_numeric_keyword() {
        assert_eq!(
            TypeAffinity::from_type_name("NUMERIC"),
            TypeAffinity::Numeric
        );
        assert_eq!(
            TypeAffinity::from_type_name("DECIMAL(10,5)"),
            TypeAffinity::Numeric
        );
        assert_eq!(
            TypeAffinity::from_type_name("BOOLEAN"),
            TypeAffinity::Numeric
        );
        assert_eq!(TypeAffinity::from_type_name("DATE"), TypeAffinity::Numeric);
        assert_eq!(
            TypeAffinity::from_type_name("DATETIME"),
            TypeAffinity::Numeric
        );
    }

    #[test]
    fn test_affinity_case_insensitive() {
        assert_eq!(
            TypeAffinity::from_type_name("integer"),
            TypeAffinity::Integer
        );
        assert_eq!(TypeAffinity::from_type_name("text"), TypeAffinity::Text);
        assert_eq!(TypeAffinity::from_type_name("Real"), TypeAffinity::Real);
        assert_eq!(
            TypeAffinity::from_type_name("Numeric"),
            TypeAffinity::Numeric
        );
    }

    #[test]
    fn test_affinity_first_match_int_before_char() {
        // "CHARINT" contains both "CHAR" and "INT", but "INT" is checked first.
        assert_eq!(
            TypeAffinity::from_type_name("CHARINT"),
            TypeAffinity::Integer
        );
        // "POINTERFLOAT" contains "INT" so INTEGER wins over REAL.
        assert_eq!(
            TypeAffinity::from_type_name("POINTERFLOAT"),
            TypeAffinity::Integer
        );
    }

    #[test]
    fn comparison_affinity_codes_match_sqlite_p5() {
        assert_eq!(ComparisonAffinity::None as u8, b'@');
        assert_eq!(ComparisonAffinity::Blob as u8, b'A');
        assert_eq!(ComparisonAffinity::Text as u8, b'B');
        assert_eq!(ComparisonAffinity::Numeric as u8, b'C');
        assert_eq!(ComparisonAffinity::Integer as u8, b'D');
        assert_eq!(ComparisonAffinity::Real as u8, b'E');
    }

    #[test]
    fn expression_comparison_affinity_has_exhaustive_sqlite_truth_table() {
        let operands = [
            ExprAffinity::None,
            ExprAffinity::Affinity(TypeAffinity::Blob),
            ExprAffinity::Affinity(TypeAffinity::Text),
            ExprAffinity::Affinity(TypeAffinity::Numeric),
            ExprAffinity::Affinity(TypeAffinity::Integer),
            ExprAffinity::Affinity(TypeAffinity::Real),
        ];
        let expected = [
            [
                ComparisonAffinity::None,
                ComparisonAffinity::Blob,
                ComparisonAffinity::Text,
                ComparisonAffinity::Numeric,
                ComparisonAffinity::Integer,
                ComparisonAffinity::Real,
            ],
            [
                ComparisonAffinity::Blob,
                ComparisonAffinity::Blob,
                ComparisonAffinity::Blob,
                ComparisonAffinity::Numeric,
                ComparisonAffinity::Numeric,
                ComparisonAffinity::Numeric,
            ],
            [
                ComparisonAffinity::Text,
                ComparisonAffinity::Blob,
                ComparisonAffinity::Blob,
                ComparisonAffinity::Numeric,
                ComparisonAffinity::Numeric,
                ComparisonAffinity::Numeric,
            ],
            [
                ComparisonAffinity::Numeric,
                ComparisonAffinity::Numeric,
                ComparisonAffinity::Numeric,
                ComparisonAffinity::Numeric,
                ComparisonAffinity::Numeric,
                ComparisonAffinity::Numeric,
            ],
            [
                ComparisonAffinity::Integer,
                ComparisonAffinity::Numeric,
                ComparisonAffinity::Numeric,
                ComparisonAffinity::Numeric,
                ComparisonAffinity::Numeric,
                ComparisonAffinity::Numeric,
            ],
            [
                ComparisonAffinity::Real,
                ComparisonAffinity::Numeric,
                ComparisonAffinity::Numeric,
                ComparisonAffinity::Numeric,
                ComparisonAffinity::Numeric,
                ComparisonAffinity::Numeric,
            ],
        ];

        assert_eq!(operands.len() * operands.len(), 36);
        for (left_index, left) in operands.iter().copied().enumerate() {
            for (right_index, right) in operands.iter().copied().enumerate() {
                assert_eq!(
                    ComparisonAffinity::from_operands(left, right),
                    expected[left_index][right_index],
                    "unexpected comparison affinity for left={left:?}, right={right:?}",
                );
            }
        }
    }

    #[test]
    fn test_comparison_numeric_vs_text() {
        assert_eq!(
            TypeAffinity::comparison_affinity(TypeAffinity::Integer, TypeAffinity::Text),
            Some(TypeAffinity::Numeric)
        );
        assert_eq!(
            TypeAffinity::comparison_affinity(TypeAffinity::Text, TypeAffinity::Real),
            Some(TypeAffinity::Numeric)
        );
        assert_eq!(
            TypeAffinity::comparison_affinity(TypeAffinity::Numeric, TypeAffinity::Blob),
            Some(TypeAffinity::Numeric)
        );
    }

    #[test]
    fn test_comparison_text_vs_blob() {
        assert_eq!(
            TypeAffinity::comparison_affinity(TypeAffinity::Text, TypeAffinity::Blob),
            Some(TypeAffinity::Text)
        );
        assert_eq!(
            TypeAffinity::comparison_affinity(TypeAffinity::Blob, TypeAffinity::Text),
            Some(TypeAffinity::Text)
        );
    }

    #[test]
    fn test_comparison_same_affinity_no_coercion() {
        assert_eq!(
            TypeAffinity::comparison_affinity(TypeAffinity::Integer, TypeAffinity::Integer),
            None
        );
        assert_eq!(
            TypeAffinity::comparison_affinity(TypeAffinity::Text, TypeAffinity::Text),
            None
        );
        assert_eq!(
            TypeAffinity::comparison_affinity(TypeAffinity::Blob, TypeAffinity::Blob),
            None
        );
    }

    #[test]
    fn test_comparison_both_blob_no_coercion() {
        assert_eq!(
            TypeAffinity::comparison_affinity(TypeAffinity::Blob, TypeAffinity::Blob),
            None
        );
    }

    #[test]
    fn test_affinity_applied_to_needing_operand_only() {
        let left = SqliteValue::Integer(42);
        let right = SqliteValue::Text(SmallText::new("123"));
        let affinity = TypeAffinity::comparison_affinity(left.affinity(), right.affinity())
            .expect("numeric-vs-text comparison must request numeric coercion");

        // Numeric side should remain unchanged.
        let left_after = left.clone();
        // Text side is the side that needs conversion for numeric comparison.
        let right_after = right.apply_affinity(affinity);

        assert_eq!(left_after, left);
        assert_eq!(right_after, SqliteValue::Integer(123));
    }

    #[test]
    fn test_comparison_numeric_subtypes() {
        // INTEGER vs REAL: both numeric, different variants but no coercion needed
        // per SQLite rules (they share the numeric class).
        assert_eq!(
            TypeAffinity::comparison_affinity(TypeAffinity::Integer, TypeAffinity::Real),
            None
        );
        assert_eq!(
            TypeAffinity::comparison_affinity(TypeAffinity::Integer, TypeAffinity::Numeric),
            None
        );
        assert_eq!(
            TypeAffinity::comparison_affinity(TypeAffinity::Real, TypeAffinity::Numeric),
            None
        );
    }

    // ── 5A.1: BTreePageHeader::write_empty_leaf_table tests (bd-2yy6) ──

    #[test]
    fn test_write_empty_leaf_table_basic() {
        let ps = PageSize::DEFAULT;
        let mut buf = vec![0u8; ps.as_usize()];
        BTreePageHeader::write_empty_leaf_table(&mut buf, 0, ps.get());

        assert_eq!(buf[0], 0x0D, "page type LeafTable");
        assert_eq!(buf[1], 0, "first_freeblock hi");
        assert_eq!(buf[2], 0, "first_freeblock lo");
        assert_eq!(buf[3], 0, "cell_count hi");
        assert_eq!(buf[4], 0, "cell_count lo");
        // 4096 = 0x1000
        assert_eq!(buf[5], 0x10, "content_offset hi");
        assert_eq!(buf[6], 0x00, "content_offset lo");
        assert_eq!(buf[7], 0, "fragmented_free_bytes");
    }

    #[test]
    fn test_write_empty_leaf_table_page1_offset() {
        let ps = PageSize::DEFAULT;
        let mut buf = vec![0u8; ps.as_usize()];
        BTreePageHeader::write_empty_leaf_table(&mut buf, DATABASE_HEADER_SIZE, ps.get());

        assert_eq!(buf[DATABASE_HEADER_SIZE], 0x0D, "page type at offset 100");
        // Bytes before offset 100 should be untouched.
        assert!(buf[..DATABASE_HEADER_SIZE].iter().all(|&b| b == 0));
    }

    #[test]
    fn test_write_empty_leaf_table_65536_encoding() {
        let ps = PageSize::new(65536).unwrap();
        let mut buf = vec![0u8; ps.as_usize()];
        BTreePageHeader::write_empty_leaf_table(&mut buf, 0, ps.get());

        // 65536 is encoded as 0 in the B-tree header.
        assert_eq!(buf[5], 0x00, "65536 encoded as 0 hi");
        assert_eq!(buf[6], 0x00, "65536 encoded as 0 lo");
    }

    #[test]
    fn test_write_empty_leaf_table_512_page_size() {
        let ps = PageSize::new(512).unwrap();
        let mut buf = vec![0u8; ps.as_usize()];
        BTreePageHeader::write_empty_leaf_table(&mut buf, 0, ps.get());

        // 512 = 0x0200
        assert_eq!(buf[5], 0x02, "512 hi byte");
        assert_eq!(buf[6], 0x00, "512 lo byte");
    }

    #[test]
    fn test_page_data_clone_shares_single_arc_slice() {
        let mut raw = vec![0xA5_u8; PageSize::DEFAULT.as_usize()];
        raw[0] = 0x0D;
        raw[4095] = 0x5A;
        let owned = PageData::from_vec(raw);
        let c1 = owned.clone();
        let c2 = owned.clone();
        let c3 = c1.clone();
        assert_eq!(c1.as_bytes().as_ptr(), c2.as_bytes().as_ptr());
        assert_eq!(c1.as_bytes().as_ptr(), c3.as_bytes().as_ptr());
        assert_eq!(c1.image_token(), owned.image_token());
        assert_eq!(c1.as_bytes(), owned.as_bytes());
    }
}
