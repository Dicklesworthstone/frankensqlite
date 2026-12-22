// bd-h9o9r: this crate's engine futures are deliberately not `Send` — pager
// state is driven on a current-thread runtime and several futures hold
// std::sync mutex guards across awaits (each such site carries its own
// `#[allow(clippy::await_holding_lock)]` audit tag). Requiring `Send`
// futures contradicts that design, so the lint is noise here; every other
// workspace crate keeps it enabled.
#![allow(clippy::future_not_send)]
// bd-h9o9r: the `fn f<'a>(..) -> impl Future + 'a { async move { .. } }`
// trait-impl shape predates async-fn-in-trait and appears at 36 sites with
// large bodies. Converting them is pure whitespace churn in files under
// active Phase-C reconstruction; new code should still prefer `async fn`.
#![allow(clippy::manual_async_fn)]

// Shared with B-tree without relaxing the engine crates' unsafe-code ban.
#[doc(hidden)]
pub use fsqlite_vfs::cache_hint::prefetch_l1_read;

pub mod arc_cache;
mod cancellation;
#[cfg(feature = "encryption")]
pub mod encrypt;
#[cfg(feature = "evalue-eviction")]
pub mod evalue_eviction;
#[cfg(any(test, feature = "fault-injection"))]
pub mod fault_hooks;
pub mod journal;
pub mod memory_page_snapshots;
// Native private-page work is synchronous, but sealed futures must remain lazy:
// creating and dropping an unpolled operation must not mutate the transaction.
#[allow(clippy::unused_async_trait_impl)]
pub mod native;
#[cfg(all(feature = "native", not(target_arch = "wasm32")))]
pub mod native_service;
pub mod page_buf;
pub mod page_cache;
pub mod pager;
pub mod persistent_page_map;
pub mod s3_fifo;
pub mod snapshot_reader;
pub mod submodular_prefetch;
pub mod thompson_partitioner;
pub mod traits;

pub use arc_cache::{ArcCache, ArcCacheInner, ArcEvictionModel, CacheKey, CacheLookup, CachedPage};
#[cfg(feature = "encryption")]
pub use encrypt::{
    ActivePageCipher, Argon2Params, DATABASE_ID_SIZE, DatabaseId, ENCRYPTION_RESERVED_BYTES,
    EncryptError, KEY_ENVELOPE_MAGIC, KEY_ENVELOPE_SIZE, KEY_ENVELOPE_VERSION, KEY_SIZE,
    KeyEnvelope, KeyManager, NONCE_SIZE, PageCipherSlot, PageEncryptor, TAG_SIZE, WRAPPED_DEK_SIZE,
    decrypt_page_after_read, encrypt_page_for_write, generate_fresh_page_nonce,
    key_envelope_path_for_db, validate_reserved_bytes,
};
#[cfg(all(feature = "encryption", not(target_arch = "wasm32")))]
pub use encrypt::{read_key_envelope, remove_key_envelope_if_exists, write_key_envelope_atomic};
#[cfg(not(feature = "encryption"))]
mod encrypt_stub {
    use fsqlite_error::Result;
    use fsqlite_types::cx::Cx;

    /// Cipher stub when the `encryption` feature is disabled.
    #[derive(Debug, Clone, Default)]
    pub struct ActivePageCipher {
        /// Database page size in bytes (mirrors the `encryption` struct).
        pub page_size: usize,
    }

    /// Zero-sized cipher slot stub when the `encryption` feature is disabled.
    #[derive(Debug, Clone, Default)]
    pub struct PageCipherSlot;

    impl PageCipherSlot {
        #[must_use]
        pub fn is_enabled(&self) -> bool {
            false
        }

        #[must_use]
        pub fn get(&self) -> Option<ActivePageCipher> {
            None
        }

        pub fn set(&self, _active: Option<ActivePageCipher>) {}
    }

    pub fn encrypt_page_for_write(
        _active: &ActivePageCipher,
        _cx: &Cx,
        _page_no: u32,
        plaintext: &[u8],
    ) -> Result<Vec<u8>> {
        Ok(plaintext.to_vec())
    }

    pub fn decrypt_page_after_read(
        _active: &ActivePageCipher,
        _page_no: u32,
        _buf: &mut [u8],
    ) -> Result<()> {
        Ok(())
    }
}
#[cfg(not(feature = "encryption"))]
pub use encrypt_stub::{
    ActivePageCipher, PageCipherSlot, decrypt_page_after_read, encrypt_page_for_write,
};
#[cfg(feature = "evalue-eviction")]
pub use evalue_eviction::{
    DEFAULT_INITIAL_E, DEFAULT_R_HIT, DEFAULT_R_TICK, DEFAULT_TICK_INTERVAL, E_VALUE_CEIL,
    E_VALUE_FLOOR, EValueEvictor,
};
pub use journal::{
    CHECKSUM_STRIDE, JOURNAL_HEADER_SIZE, JOURNAL_MAGIC, JournalError, JournalHeader,
    JournalPageRecord, PENDING_BYTE_OFFSET, checksum_sample_count, journal_checksum,
    lock_byte_page,
};
pub use memory_page_snapshots::{
    MemoryPageImage, MemoryPageSnapshots, MemorySnapshotCommit, MemorySnapshotSettlement,
    MemorySnapshotTransaction, PageImageCaptureStats,
};
pub use page_buf::{
    PageBuf, PageBufPool, PageBufPoolMetricsSnapshot, page_buffer_pool_metrics_snapshot,
    reset_page_buffer_pool_metrics,
};
pub use page_cache::{
    ArcEvictionConfig, DEFAULT_PAGE_BUFFER_MAX, PageCache, PageCacheEvictionPolicy,
    PageCacheLightweightSnapshot, PageCacheMetricsSnapshot, PageCachePageSnapshot,
    PageCacheQueueKind, ShardedPageCache, resolve_page_buffer_max,
};
pub use pager::{
    CheckpointDrain, ConnectionPagerOpenMode, HOLE_MARKER_SUFFIX, PAGER_METADATA_PUBLICATION_CONTRACTS, PagerCommitProfileSnapshot,
    PagerMetadataPublicationClass, PagerMetadataPublicationContract, PagerPublishedSnapshot,
    ParallelWalPublicationIntent, ReconfigureEmptyPageSizeOutcome, RollbackCleanup, SimplePager,
    SimplePagerCheckpointWriter, SimpleTransaction, SyncBeginSnapshot, WalCommitSyncPolicy,
    WalIndexReaderLease, WalIndexShmSource, full_begin_refreshes_total, hole_marker_path,
    pager_commit_profile_enabled,
    pager_commit_profile_snapshot, pre_gate_db_size_reads_total,
    published_page_slot_exhaustion_fallbacks_total, relocated_growth_batches_total,
    remove_group_commit_queue, reset_pager_commit_profile,
    reset_published_page_slot_exhaustion_fallbacks_total,
    reset_staged_page_overwrite_steals_total, set_pager_commit_profile_enabled,
    staged_page_overwrite_steals_total,
};
pub use persistent_page_map::PersistentPageMap;
pub use s3_fifo::{
    QueueKind, QueueLocation, RolloutDecision, RolloutMetrics, RolloutPolicy, S3Fifo, S3FifoConfig,
    S3FifoEvent, S3FifoRolloutGate,
};
pub use snapshot_reader::{SnapshotPageBuf, SnapshotPageReader, WalPageIndex, WalSnapshotFrames};
pub use submodular_prefetch::{Candidate as PrefetchCandidate, expected_gain, greedy_select};
pub use thompson_partitioner::{BetaArm, RESAMPLE_INTERVAL, ThompsonPartitioner};
pub use traits::{
    CheckpointMode, CheckpointPageWriter, CheckpointResult, CommitPageRelocator, JournalMode,
    MemoryMockMvccPager, MemoryMockTransaction, MockCheckpointPageWriter, MockMvccPager,
    MockTransaction, MvccPager, PagerCommitState, ParallelWalCommitReconciliation,
    RelocationFrame, TransactionHandle, TransactionKind, TransactionMode, WalBackend, WalPageImage,
    WalPublicationSnapshot,
};
