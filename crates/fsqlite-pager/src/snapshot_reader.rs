//! Pages of one committed WAL snapshot, readable from any thread
//! (bd-w4pr1.13.11).
//!
//! A read transaction pins a WAL snapshot at BEGIN: the last commit frame it
//! sees and, for each page the WAL holds, the latest frame at or below that
//! commit. Every other page comes from the database file, which no checkpoint
//! may overwrite while the transaction's reader mark is published. A
//! [`SnapshotPageReader`] captures those facts once, as shared handles, so
//! threads outside the connection can read pages of exactly that snapshot with
//! positional reads into a buffer of their own, without mutable transaction
//! state or an allocation per page once the buffer is sized.
//!
//! A reader offered by a transaction expires when that transaction starts
//! committing, rolling back, or upgrading to a writer, or is dropped. Reads
//! that race expiry return `BusySnapshot`, never bytes from a replacement
//! snapshot. Low-level constructors instead require the caller to keep the
//! corresponding reader mark pinned for every read.

use std::collections::HashMap;
use std::fs::File;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock, RwLock, RwLockReadGuard};

use fsqlite_error::{FrankenError, Result};
use fsqlite_types::PageNumber;
use fsqlite_vfs::{MemoryFileReader, MemoryFileVersion, ReadOnlyMmapView};
use fsqlite_wal::checksum::{
    WAL_HEADER_SIZE, WalFrameHeader, WalHeader, compute_wal_frame_checksum, wal_header_checksum,
};

use crate::traits::WalPublicationSnapshot;
use crate::{PageCipherSlot, decrypt_page_after_read};

/// Bytes of the WAL file header that precede frame 0.
const WAL_HEADER_BYTES: u64 = 32;
/// Bytes of the header that precede a page image in a WAL frame.
const WAL_FRAME_HEADER_BYTES: usize = 24;

/// One logical transaction's permission to read its pinned snapshot.
///
/// Positional I/O is checked on both sides rather than blocking transaction
/// teardown on disk I/O. Only a mapped memory copy holds a read guard: teardown
/// must drain those copies before releasing the mark that prevents truncation.
#[derive(Debug)]
pub(crate) struct SnapshotReaderLifetime {
    active: AtomicBool,
    mapped_reads: RwLock<()>,
}

impl SnapshotReaderLifetime {
    pub(crate) fn new() -> Self {
        Self {
            active: AtomicBool::new(true),
            mapped_reads: RwLock::new(()),
        }
    }

    pub(crate) fn invalidate(&self) {
        // Publish expiry before draining mapped reads so new readers cannot
        // prolong the drain. The owner must call this before dropping its WAL
        // reader mark; the lock never covers pread or page decryption.
        self.active.store(false, Ordering::SeqCst);
        let _drain = self
            .mapped_reads
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
    }

    fn ensure_active(&self) -> Result<()> {
        if self.active.load(Ordering::SeqCst) {
            Ok(())
        } else {
            Err(FrankenError::BusySnapshot {
                conflicting_pages: "snapshot page reader is no longer active".to_owned(),
            })
        }
    }

    fn read<T>(&self, read: impl FnOnce() -> Result<T>) -> Result<T> {
        self.ensure_active()?;
        let result = read();
        // Even an I/O or frame-validation error can be caused by a concurrent
        // expiry followed by WAL reuse. Report the expired snapshot instead.
        self.ensure_active()?;
        result
    }

    fn mapped_read_guard(&self) -> Result<RwLockReadGuard<'_, ()>> {
        let guard = self
            .mapped_reads
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        self.ensure_active()?;
        Ok(guard)
    }
}

/// A WAL page index, keyed with foldhash (bd-w4pr1.13.18).
///
/// For each page, its latest frame (0-based) at or below a snapshot's last
/// commit frame. Every page-cache miss in WAL mode looks a page up in one,
/// hence foldhash, as the page cache's own maps use.
pub type WalPageIndex = HashMap<u32, usize, foldhash::fast::FixedState>;

/// The WAL frames one pinned read snapshot sees.
#[derive(Debug, Clone)]
pub struct WalSnapshotFrames {
    /// The snapshot these frames belong to.
    pub publication: WalPublicationSnapshot,
    /// The WAL file's descriptor.
    pub file: Arc<File>,
    /// For each page the snapshot finds in the WAL, its latest frame
    /// (0-based) at or below the snapshot's last commit frame.
    pub page_index: Arc<WalPageIndex>,
}

/// Pages of one committed snapshot of a WAL-mode database. Cloning shares it.
#[derive(Debug, Clone)]
pub struct SnapshotPageReader {
    inner: Arc<SnapshotPages>,
}

/// Where a snapshot reads the pages it does not find in the WAL.
#[derive(Debug)]
enum DbImage {
    /// A database file, through its descriptor and an optional bounded
    /// read-only OS mapping captured from `PRAGMA mmap_size`.
    File {
        file: Arc<File>,
        mmap: Option<ReadOnlyMmapView>,
    },
    /// An in-memory database's file (bd-w4pr1.13.11.2). It refuses every
    /// read once the file changes.
    Memory(MemoryFileReader),
}

#[derive(Debug)]
struct SnapshotPages {
    db: DbImage,
    /// `None` when the snapshot sees no committed WAL frame.
    wal: Option<WalSnapshotFrames>,
    /// Only successful admission is cached; a failed read can be retried after
    /// repair. Clones share this header, but never cache unverified page bytes.
    wal_header: OnceLock<WalHeader>,
    page_size: usize,
    db_size: u32,
    page_cipher: PageCipherSlot,
    lifetime: Option<Arc<SnapshotReaderLifetime>>,
    /// Pages, sorted, this reader refuses to read: those its transaction
    /// changed, whose snapshot image is not the one it sees
    /// (bd-w4pr1.13.11.4). Empty for a transaction that changed nothing.
    refused: Box<[u32]>,
}

impl SnapshotPages {
    fn validated_wal_header(&self, frames: &WalSnapshotFrames) -> Result<&WalHeader> {
        if let Some(header) = self.wal_header.get() {
            return Ok(header);
        }
        let mut bytes = [0_u8; WAL_HEADER_SIZE];
        let read = pread_full(&frames.file, &mut bytes, 0)?;
        if read != bytes.len() {
            return Err(FrankenError::WalCorrupt {
                detail: format!(
                    "short snapshot WAL header read: got {read}, need {}",
                    bytes.len()
                ),
            });
        }
        let header = WalHeader::from_bytes(&bytes)?;
        let expected = wal_header_checksum(&bytes, header.big_endian_checksum())?;
        if header.checksum != expected {
            return Err(FrankenError::WalCorrupt {
                detail: "snapshot WAL header checksum mismatch".to_owned(),
            });
        }
        if usize::try_from(header.page_size).ok() != Some(self.page_size) {
            return Err(FrankenError::WalCorrupt {
                detail: format!(
                    "snapshot WAL page size {} does not match reader page size {}",
                    header.page_size, self.page_size
                ),
            });
        }
        let generation = frames.publication.generation;
        if header.checkpoint_seq != generation.checkpoint_seq || header.salts != generation.salts {
            return Err(FrankenError::WalCorrupt {
                detail: "snapshot WAL header belongs to another generation".to_owned(),
            });
        }
        // Racing first readers may validate the same pinned header. Publish
        // only success, without holding a lock across positional I/O.
        let _ = self.wal_header.set(header);
        Ok(self
            .wal_header
            .get()
            .expect("successful validation initializes the snapshot WAL header"))
    }
}

/// One thread's buffer for [`SnapshotPageReader::read_page`]: room for one
/// WAL frame, reused for every page that thread reads.
#[derive(Debug)]
pub struct SnapshotPageBuf {
    bytes: Vec<u8>,
}

impl SnapshotPageReader {
    /// A reader of the snapshot whose WAL frames are `wal` (`None`: no
    /// committed frame is visible) and whose database holds `db_size` pages
    /// of `page_size` bytes in `db_file`.
    ///
    /// This low-level constructor does not own a reader mark. The caller must
    /// keep the database and WAL snapshot pinned until all readers finish.
    #[must_use]
    pub fn new(
        db_file: Arc<File>,
        wal: Option<WalSnapshotFrames>,
        page_size: usize,
        db_size: u32,
    ) -> Self {
        Self::new_with_cipher(db_file, wal, page_size, db_size, PageCipherSlot::default())
    }

    /// A reader of an optionally encrypted committed WAL snapshot.
    /// The caller must keep the snapshot pinned until all readers finish.
    #[must_use]
    pub fn new_with_cipher(
        db_file: Arc<File>,
        wal: Option<WalSnapshotFrames>,
        page_size: usize,
        db_size: u32,
        page_cipher: PageCipherSlot,
    ) -> Self {
        Self::new_with_cipher_and_mmap(db_file, wal, page_size, db_size, page_cipher, None)
    }

    /// A reader of an optionally encrypted committed WAL snapshot that serves
    /// database-file pages through `db_mmap` when covered and falls back
    /// cleanly to `pread` otherwise (`bd-dwjnq.3`).
    /// The caller must keep the snapshot pinned until all readers finish.
    #[must_use]
    pub fn new_with_cipher_and_mmap(
        db_file: Arc<File>,
        wal: Option<WalSnapshotFrames>,
        page_size: usize,
        db_size: u32,
        page_cipher: PageCipherSlot,
        db_mmap: Option<ReadOnlyMmapView>,
    ) -> Self {
        let wal = wal.filter(|frames| frames.publication.last_commit_frame.is_some());
        Self {
            inner: Arc::new(SnapshotPages {
                db: DbImage::File {
                    file: db_file,
                    mmap: db_mmap,
                },
                wal,
                wal_header: OnceLock::new(),
                page_size,
                db_size,
                page_cipher,
                lifetime: None,
                refused: Box::default(),
            }),
        }
    }

    /// A reader of the committed image of an in-memory database, whose file
    /// `db` holds `db_size` pages of `page_size` bytes (bd-w4pr1.13.11.2).
    /// Such a database has no WAL. `db` refuses bytes written after it was
    /// made; the caller still keeps the snapshot pinned until all readers
    /// finish.
    #[must_use]
    pub(crate) fn new_memory(
        db: MemoryFileReader,
        page_size: usize,
        db_size: u32,
        page_cipher: PageCipherSlot,
    ) -> Self {
        Self {
            inner: Arc::new(SnapshotPages {
                db: DbImage::Memory(db),
                wal: None,
                wal_header: OnceLock::new(),
                page_size,
                db_size,
                page_cipher,
                lifetime: None,
                refused: Box::default(),
            }),
        }
    }

    /// Attach the exact logical transaction's expiry token before sharing.
    pub(crate) fn with_lifetime(mut self, lifetime: Arc<SnapshotReaderLifetime>) -> Self {
        Arc::get_mut(&mut self.inner)
            .expect("snapshot reader has not been shared before attaching its lifetime")
            .lifetime = Some(lifetime);
        self
    }

    /// Refuse every page in `pages`, before sharing: the pages a writing
    /// transaction changed, whose committed image is not the one it reads
    /// (bd-w4pr1.13.11.4).
    pub(crate) fn with_refused_pages(mut self, mut pages: Vec<u32>) -> Self {
        pages.sort_unstable();
        pages.dedup();
        Arc::get_mut(&mut self.inner)
            .expect("snapshot reader has not been shared before refusing pages")
            .refused = pages.into_boxed_slice();
        self
    }

    /// Mapped byte prefix captured by this snapshot reader (`0` when unmapped).
    #[must_use]
    pub fn mapped_bytes(&self) -> usize {
        match &self.inner.db {
            DbImage::File { mmap, .. } => mmap.as_ref().map_or(0, ReadOnlyMmapView::len),
            DbImage::Memory(_) => 0,
        }
    }

    /// Whether the snapshot reads an in-memory database's file: every page is
    /// a copy taken under that file's one lock, and no read waits on I/O.
    #[must_use]
    pub fn reads_memory_image(&self) -> bool {
        matches!(self.inner.db, DbImage::Memory(_))
    }

    /// For an in-memory database: the version of its file this snapshot
    /// reads, which a later snapshot's reader can be asked about
    /// ([`Self::memory_pages_changed_since`]; bd-bx48n).
    #[must_use]
    pub fn memory_version(&self) -> Option<MemoryFileVersion> {
        match &self.inner.db {
            DbImage::Memory(db) => Some(db.version()),
            DbImage::File { .. } => None,
        }
    }

    /// For an in-memory database: the pages, numbered from 1, that differ
    /// between the file at `since` and this snapshot, as
    /// [`MemoryFileReader::pages_changed_since`] names them. `None` when it
    /// cannot tell; a caller then treats every page as changed.
    #[must_use]
    pub fn memory_pages_changed_since(&self, since: MemoryFileVersion) -> Option<Vec<u32>> {
        match &self.inner.db {
            DbImage::Memory(db) => db.pages_changed_since(since, self.inner.page_size),
            DbImage::File { .. } => None,
        }
    }

    /// Page size of the database in bytes.
    #[must_use]
    pub fn page_size(&self) -> usize {
        self.inner.page_size
    }

    /// Number of pages in the snapshot's database image.
    #[must_use]
    pub fn db_size(&self) -> u32 {
        self.inner.db_size
    }

    /// A buffer for [`Self::read_page`].
    #[must_use]
    pub fn new_buffer(&self) -> SnapshotPageBuf {
        SnapshotPageBuf {
            bytes: vec![0_u8; self.inner.page_size + WAL_FRAME_HEADER_BYTES],
        }
    }

    /// The image of `page_no` in this snapshot, read into `buf`.
    ///
    /// A page the snapshot finds in the WAL is read from its frame after
    /// validating the WAL header, snapshot generation, page number and frame
    /// checksum. Validation precedes decryption. Any other page is read from
    /// the database file, a short read past its end reading as zeros. A page
    /// beyond the snapshot's database size is an error.
    ///
    /// Transaction-provided readers return `BusySnapshot` after expiry,
    /// including reads racing transaction teardown. A buffer from another
    /// reader is resized as needed when the page sizes differ.
    pub fn read_page<'b>(&self, page_no: PageNumber, buf: &'b mut SnapshotPageBuf) -> Result<&'b [u8]> {
        if let Some(lifetime) = &self.inner.lifetime {
            lifetime.read(|| self.read_pinned_page(page_no, buf))
        } else {
            self.read_pinned_page(page_no, buf)
        }
    }

    fn read_pinned_page<'b>(
        &self,
        page_no: PageNumber,
        buf: &'b mut SnapshotPageBuf,
    ) -> Result<&'b [u8]> {
        let pages = &*self.inner;
        let page_size = pages.page_size;
        let frame_size = WAL_FRAME_HEADER_BYTES + page_size;
        if buf.bytes.len() < frame_size {
            buf.bytes.resize(frame_size, 0);
        }
        let pgno = page_no.get();
        if pgno > pages.db_size {
            return Err(FrankenError::DatabaseCorrupt {
                detail: format!(
                    "page {pgno} is beyond the snapshot's {} pages",
                    pages.db_size
                ),
            });
        }
        if pages.refused.binary_search(&pgno).is_ok() {
            return Err(FrankenError::BusySnapshot {
                conflicting_pages: format!("page {pgno} was changed by the reading transaction"),
            });
        }
        if let Some(frames) = &pages.wal
            && let Some(&frame) = frames.page_index.get(&pgno)
        {
            if frames
                .publication
                .last_commit_frame
                .is_none_or(|last| frame > last)
            {
                return Err(FrankenError::WalCorrupt {
                    detail: format!("page {pgno} indexed at uncommitted frame {frame}"),
                });
            }
            let wal_header = pages.validated_wal_header(frames)?;
            let offset = u64::try_from(frame)
                .ok()
                .and_then(|frame| frame.checked_mul(frame_size as u64))
                .and_then(|bytes| bytes.checked_add(WAL_HEADER_BYTES))
                .ok_or_else(|| FrankenError::WalCorrupt {
                    detail: format!("frame {frame} offset overflows"),
                })?;
            let frame_bytes = &mut buf.bytes[..frame_size];
            let read = pread_full(&frames.file, frame_bytes, offset)?;
            if read < frame_size {
                return Err(FrankenError::WalCorrupt {
                    detail: format!("short read at frame {frame}: got {read}, need {frame_size}"),
                });
            }
            let header = WalFrameHeader::from_bytes(frame_bytes)?;
            if header.page_number != pgno {
                return Err(FrankenError::WalCorrupt {
                    detail: format!(
                        "WAL page index integrity failure: expected page {pgno} at frame \
                         {frame}, found page {}",
                        header.page_number
                    ),
                });
            }
            if header.salts != wal_header.salts {
                return Err(FrankenError::WalCorrupt {
                    detail: format!("WAL frame {frame} belongs to another snapshot generation"),
                });
            }
            let previous_checksum = if frame == 0 {
                wal_header.checksum
            } else {
                // A frame checksum includes its predecessor's stored checksum.
                // Read that header alone; rescanning the entire prefix for each
                // page would make a parallel table scan quadratic.
                let mut previous_bytes = [0_u8; WAL_FRAME_HEADER_BYTES];
                let previous_offset = offset - frame_size as u64;
                let read = pread_full(&frames.file, &mut previous_bytes, previous_offset)?;
                if read != previous_bytes.len() {
                    return Err(FrankenError::WalCorrupt {
                        detail: format!("short predecessor header read for WAL frame {frame}"),
                    });
                }
                let previous = WalFrameHeader::from_bytes(&previous_bytes)?;
                if previous.salts != wal_header.salts {
                    return Err(FrankenError::WalCorrupt {
                        detail: format!(
                            "predecessor of WAL frame {frame} belongs to another snapshot generation"
                        ),
                    });
                }
                previous.checksum
            };
            let expected = compute_wal_frame_checksum(
                frame_bytes,
                page_size,
                previous_checksum,
                wal_header.big_endian_checksum(),
            )?;
            if header.checksum != expected {
                return Err(FrankenError::WalCorrupt {
                    detail: format!("snapshot WAL frame {frame} checksum mismatch"),
                });
            }
            if let Some(active) = pages.page_cipher.get() {
                decrypt_page_after_read(
                    &active,
                    pgno,
                    &mut buf.bytes[WAL_FRAME_HEADER_BYTES..frame_size],
                )?;
            }
            return Ok(&buf.bytes[WAL_FRAME_HEADER_BYTES..frame_size]);
        }
        let offset = u64::from(pgno - 1) * page_size as u64;
        let page = &mut buf.bytes[..page_size];
        let read = match &pages.db {
            DbImage::File {
                file,
                mmap: Some(mmap),
            } => {
                let copied = {
                    let _guard = pages
                        .lifetime
                        .as_ref()
                        .map(|lifetime| lifetime.mapped_read_guard())
                        .transpose()?;
                    mmap.read_exact_at(offset, page)
                };
                if copied {
                    page_size
                } else {
                    mmap.record_pread_fallback();
                    pread_full(file, page, offset)?
                }
            }
            DbImage::File { file, mmap: None } => pread_full(file, page, offset)?,
            DbImage::Memory(memory) => memory.read_at(page, offset)?,
        };
        if let Some(active) = pages.page_cipher.get() {
            if read < page_size {
                return Err(FrankenError::DatabaseCorrupt {
                    detail: format!(
                        "short read on encrypted snapshot page {pgno}: got {read} of {page_size}"
                    ),
                });
            }
            decrypt_page_after_read(&active, pgno, page)?;
        } else {
            page[read..].fill(0);
        }
        Ok(&buf.bytes[..page_size])
    }
}

/// Fill `buf` from `offset` until it is full or the file ends; returns the
/// bytes read. Interrupted reads are retried.
pub(crate) fn pread_full(file: &File, buf: &mut [u8], offset: u64) -> Result<usize> {
    let mut total = 0_usize;
    while total < buf.len() {
        let at = offset + total as u64;
        match pread(file, &mut buf[total..], at) {
            Ok(0) => break,
            Ok(n) => total += n,
            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => {}
            Err(error) => return Err(FrankenError::Io(error)),
        }
    }
    Ok(total)
}

#[cfg(unix)]
fn pread(file: &File, buf: &mut [u8], offset: u64) -> std::io::Result<usize> {
    std::os::unix::fs::FileExt::read_at(file, buf, offset)
}

#[cfg(windows)]
fn pread(file: &File, buf: &mut [u8], offset: u64) -> std::io::Result<usize> {
    std::os::windows::fs::FileExt::seek_read(file, buf, offset)
}

#[cfg(not(any(unix, windows)))]
fn pread(_file: &File, _buf: &mut [u8], _offset: u64) -> std::io::Result<usize> {
    Err(std::io::Error::from(std::io::ErrorKind::Unsupported))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Seek, SeekFrom, Write};

    use fsqlite_wal::WalGenerationIdentity;
    use fsqlite_wal::checksum::{
        SqliteWalChecksum, WAL_FORMAT_VERSION, WAL_MAGIC_BE, WAL_MAGIC_LE, WalSalts,
        write_wal_frame_checksum,
    };

    const WAL_PAGE_SIZE: usize = 512;

    fn temp_file(bytes: &[u8]) -> Arc<File> {
        let mut file = tempfile::tempfile().expect("tempfile");
        file.write_all(bytes).expect("write");
        Arc::new(file)
    }

    fn publication(last_commit_frame: Option<usize>) -> WalPublicationSnapshot {
        WalPublicationSnapshot {
            publication_seq: 1,
            generation: WalGenerationIdentity {
                checkpoint_seq: 0,
                salts: WalSalts::default(),
            },
            last_commit_frame,
            commit_count: 1,
            latest_frame_entries: 1,
            index_is_partial: false,
        }
    }

    fn test_wal_header(magic: u32) -> WalHeader {
        WalHeader {
            magic,
            format_version: WAL_FORMAT_VERSION,
            page_size: u32::try_from(WAL_PAGE_SIZE).unwrap(),
            checkpoint_seq: 0,
            salts: WalSalts::default(),
            checksum: SqliteWalChecksum::default(),
        }
    }

    /// A structurally valid WAL with a checksum chain and a commit at each
    /// frame. The fixtures may pin an earlier commit than the physical tail.
    fn wal_bytes(header: WalHeader, frames: &[(u32, u8)]) -> Vec<u8> {
        let mut bytes = header.to_bytes().expect("WAL header").to_vec();
        let mut previous = WalHeader::from_bytes(&bytes).unwrap().checksum;
        let page_size = usize::try_from(header.page_size).unwrap();
        let db_size = frames.iter().map(|&(pgno, _)| pgno).max().unwrap_or(0);
        for &(pgno, fill) in frames {
            let start = bytes.len();
            let frame_header = WalFrameHeader {
                page_number: pgno,
                db_size,
                salts: header.salts,
                checksum: SqliteWalChecksum::default(),
            };
            bytes.extend_from_slice(&frame_header.to_bytes());
            bytes.resize(start + WAL_FRAME_HEADER_BYTES + page_size, fill);
            previous = write_wal_frame_checksum(
                &mut bytes[start..],
                page_size,
                previous,
                header.big_endian_checksum(),
            )
            .expect("frame checksum");
        }
        bytes
    }

    fn wal_file(frames: &[(u32, u8)]) -> Arc<File> {
        temp_file(&wal_bytes(test_wal_header(WAL_MAGIC_LE), frames))
    }

    fn overwrite_at(file: &File, offset: usize, bytes: &[u8]) {
        let mut writer = file.try_clone().expect("clone writable fixture");
        writer
            .seek(SeekFrom::Start(u64::try_from(offset).unwrap()))
            .expect("seek fixture");
        writer.write_all(bytes).expect("overwrite fixture");
    }

    fn two_page_reader(wal: Arc<File>) -> SnapshotPageReader {
        let frames = WalSnapshotFrames {
            publication: publication(Some(1)),
            file: wal,
            page_index: Arc::new(
                [(1_u32, 0_usize), (2, 1)]
                    .into_iter()
                    .collect::<WalPageIndex>(),
            ),
        };
        SnapshotPageReader::new(temp_file(&[]), Some(frames), WAL_PAGE_SIZE, 2)
    }

    #[test]
    fn pages_resolve_through_the_snapshot_frames_then_the_database_file() {
        // Database: three SQLite-sized pages, filled 1, 2, 3.
        let db: Vec<u8> = (1_u8..=3).flat_map(|fill| [fill; WAL_PAGE_SIZE]).collect();
        // WAL: frame 0 = page 2 (fill 20), frame 1 = page 2 (fill 21),
        // frame 2 = page 3 (fill 30, after the snapshot's last commit).
        let wal = wal_file(&[(2, 20), (2, 21), (3, 30)]);
        let frames = WalSnapshotFrames {
            publication: publication(Some(1)),
            file: wal,
            page_index: Arc::new(std::iter::once((2_u32, 1_usize)).collect::<WalPageIndex>()),
        };
        let reader = SnapshotPageReader::new(temp_file(&db), Some(frames), WAL_PAGE_SIZE, 4);
        let mut buf = reader.new_buffer();
        let page = |n: u32, buf: &mut SnapshotPageBuf| {
            reader
                .read_page(PageNumber::new(n).unwrap(), buf)
                .map(<[u8]>::to_vec)
        };
        assert_eq!(page(1, &mut buf).unwrap(), vec![1; WAL_PAGE_SIZE]);
        // The snapshot's latest frame of page 2, not the database image.
        assert_eq!(page(2, &mut buf).unwrap(), vec![21; WAL_PAGE_SIZE]);
        // Page 3's frame is past the snapshot: the database image.
        assert_eq!(page(3, &mut buf).unwrap(), vec![3; WAL_PAGE_SIZE]);
        // Page 4 is inside the snapshot but past the file's end: zeros.
        assert_eq!(page(4, &mut buf).unwrap(), vec![0; WAL_PAGE_SIZE]);
        // Page 5 is past the snapshot.
        assert!(page(5, &mut buf).is_err());
    }

    /// bd-w4pr1.13.11.4: a refused page fails whether its committed image is
    /// a WAL frame or the database file, and its clones refuse it too; every
    /// other page reads as it would without the list.
    #[test]
    fn refused_pages_fail_in_the_wal_and_the_database_file() {
        let db: Vec<u8> = (1_u8..=3).flat_map(|fill| [fill; WAL_PAGE_SIZE]).collect();
        let wal = wal_file(&[(2, 20)]);
        let frames = WalSnapshotFrames {
            publication: publication(Some(0)),
            file: wal,
            page_index: Arc::new(std::iter::once((2_u32, 0_usize)).collect::<WalPageIndex>()),
        };
        let reader = SnapshotPageReader::new(temp_file(&db), Some(frames), WAL_PAGE_SIZE, 3)
            .with_refused_pages(vec![3, 2, 3]);
        let clone = reader.clone();
        let mut buf = reader.new_buffer();
        for reader in [&reader, &clone] {
            let page = |n: u32, buf: &mut SnapshotPageBuf| {
                reader
                    .read_page(PageNumber::new(n).unwrap(), buf)
                    .map(<[u8]>::to_vec)
            };
            assert_eq!(page(1, &mut buf).unwrap(), vec![1; WAL_PAGE_SIZE]);
            for refused in [2, 3] {
                assert!(
                    matches!(
                        page(refused, &mut buf),
                        Err(FrankenError::BusySnapshot { .. })
                    ),
                    "page {refused}"
                );
            }
        }
        // The control: without the list, both pages read.
        let frames = WalSnapshotFrames {
            publication: publication(Some(0)),
            file: wal_file(&[(2, 20)]),
            page_index: Arc::new(std::iter::once((2_u32, 0_usize)).collect::<WalPageIndex>()),
        };
        let reader = SnapshotPageReader::new(temp_file(&db), Some(frames), WAL_PAGE_SIZE, 3);
        let mut buf = reader.new_buffer();
        let two = reader
            .read_page(PageNumber::new(2).unwrap(), &mut buf)
            .unwrap();
        assert_eq!(two, vec![20; WAL_PAGE_SIZE]);
        let three = reader
            .read_page(PageNumber::new(3).unwrap(), &mut buf)
            .unwrap();
        assert_eq!(three, vec![3; WAL_PAGE_SIZE]);
    }

    #[test]
    fn a_frame_that_names_another_page_or_lies_past_the_commit_is_refused() {
        let db = vec![9_u8; 2 * WAL_PAGE_SIZE];
        let wal = wal_file(&[(1, 10), (2, 20)]);
        // The index claims page 2 lives in frame 0, which holds page 1.
        let wrong_page = WalSnapshotFrames {
            publication: publication(Some(1)),
            file: Arc::clone(&wal),
            page_index: Arc::new(std::iter::once((2_u32, 0_usize)).collect::<WalPageIndex>()),
        };
        let reader = SnapshotPageReader::new(temp_file(&db), Some(wrong_page), WAL_PAGE_SIZE, 2);
        let mut buf = reader.new_buffer();
        assert!(reader.read_page(PageNumber::new(2).unwrap(), &mut buf).is_err());
        // The index names a frame past the snapshot's last commit frame.
        let past_commit = WalSnapshotFrames {
            publication: publication(Some(0)),
            file: wal,
            page_index: Arc::new(std::iter::once((2_u32, 1_usize)).collect::<WalPageIndex>()),
        };
        let reader = SnapshotPageReader::new(temp_file(&db), Some(past_commit), WAL_PAGE_SIZE, 2);
        assert!(reader.read_page(PageNumber::new(2).unwrap(), &mut buf).is_err());
        // With no committed frame visible, every page is the database's.
        let empty = WalSnapshotFrames {
            publication: publication(None),
            file: wal_file(&[(2, 20)]),
            page_index: Arc::new(std::iter::once((2_u32, 0_usize)).collect::<WalPageIndex>()),
        };
        let reader = SnapshotPageReader::new(temp_file(&db), Some(empty), WAL_PAGE_SIZE, 2);
        assert_eq!(
            reader.read_page(PageNumber::new(2).unwrap(), &mut buf).unwrap(),
            &[9_u8; WAL_PAGE_SIZE]
        );
    }

    #[test]
    fn a_reused_wal_frame_with_the_same_page_number_is_refused() {
        let wal = wal_file(&[(2, 20)]);
        let mut snapshot = publication(Some(0));
        // The index and page number remain plausible after WAL reuse, but
        // either salt changing means these bytes are from another generation.
        for salts in [
            WalSalts { salt1: 1, salt2: 0 },
            WalSalts { salt1: 0, salt2: 1 },
        ] {
            snapshot.generation.salts = salts;
            let frames = WalSnapshotFrames {
                publication: snapshot,
                file: Arc::clone(&wal),
                page_index: Arc::new(std::iter::once((2, 0)).collect::<WalPageIndex>()),
            };
            let reader =
                SnapshotPageReader::new(temp_file(&[]), Some(frames), WAL_PAGE_SIZE, 2);
            assert!(matches!(
                reader.read_page(PageNumber::new(2).unwrap(), &mut reader.new_buffer()),
                Err(FrankenError::WalCorrupt { .. })
            ));
        }
    }

    #[test]
    fn scratch_buffers_can_be_reused_across_different_page_sizes() {
        let small = SnapshotPageReader::new(temp_file(&[3; 16]), None, 16, 1);
        let large = SnapshotPageReader::new(temp_file(&[7; 4096]), None, 4096, 1);
        let mut buf = small.new_buffer();
        assert_eq!(large.read_page(PageNumber::ONE, &mut buf).unwrap(), &[7; 4096]);
        assert_eq!(small.read_page(PageNumber::ONE, &mut buf).unwrap(), &[3; 16]);

        // Also exercise the larger frame-header-plus-page scratch requirement.
        let frames = WalSnapshotFrames {
            publication: publication(Some(0)),
            file: wal_file(&[(1, 9)]),
            page_index: Arc::new(std::iter::once((1, 0)).collect::<WalPageIndex>()),
        };
        let wal_reader =
            SnapshotPageReader::new(temp_file(&[]), Some(frames), WAL_PAGE_SIZE, 1);
        let tiny = SnapshotPageReader::new(temp_file(&[0; 1]), None, 1, 1);
        let mut tiny_buf = tiny.new_buffer();
        assert_eq!(
            wal_reader.read_page(PageNumber::ONE, &mut tiny_buf).unwrap(),
            &[9; WAL_PAGE_SIZE]
        );
    }

    #[test]
    fn frame_damage_is_refused_before_and_after_header_admission() {
        for magic in [WAL_MAGIC_LE, WAL_MAGIC_BE] {
            for frame in 0..2_usize {
                for warm_header in [false, true] {
                    for byte_in_frame in [4, 8, 12, 16, 20, WAL_FRAME_HEADER_BYTES + 42] {
                        let bytes = wal_bytes(test_wal_header(magic), &[(1, 10), (2, 20)]);
                        let wal = temp_file(&bytes);
                        let reader = two_page_reader(Arc::clone(&wal));
                        let page_no = PageNumber::new(u32::try_from(frame + 1).unwrap()).unwrap();
                        let expected = vec![if frame == 0 { 10 } else { 20 }; WAL_PAGE_SIZE];
                        let mut buf = reader.new_buffer();
                        if warm_header {
                            assert_eq!(
                                reader.read_page(page_no, &mut buf).unwrap(),
                                expected.as_slice()
                            );
                            assert!(reader.inner.wal_header.get().is_some());
                        }
                        let offset = WAL_HEADER_SIZE
                            + frame * (WAL_FRAME_HEADER_BYTES + WAL_PAGE_SIZE)
                            + byte_in_frame;
                        overwrite_at(&wal, offset, &[bytes[offset] ^ 0x80]);
                        assert!(
                            matches!(
                                reader.read_page(page_no, &mut buf),
                                Err(FrankenError::WalCorrupt { .. })
                            ),
                            "magic={magic:#x}, frame={frame}, warm={warm_header}, byte={byte_in_frame}"
                        );
                        // A failed frame check never publishes bad page bytes;
                        // restoring the same pinned frame makes it readable.
                        overwrite_at(&wal, offset, &bytes[offset..=offset]);
                        assert_eq!(
                            reader.read_page(page_no, &mut buf).unwrap(),
                            expected.as_slice()
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn predecessor_salts_and_checksum_are_checked() {
        for byte_in_header in [8, 12, 16, 20] {
            let bytes = wal_bytes(test_wal_header(WAL_MAGIC_LE), &[(1, 10), (2, 20)]);
            let wal = temp_file(&bytes);
            let reader = two_page_reader(Arc::clone(&wal));
            let page_two = PageNumber::new(2).unwrap();
            let mut buf = reader.new_buffer();
            assert_eq!(reader.read_page(page_two, &mut buf).unwrap(), &[20; WAL_PAGE_SIZE]);
            // The target frame stays untouched. A foreign predecessor salt
            // cannot be caught by the rolling checksum because salts are not
            // covered; a changed checksum cannot be used as a valid seed.
            let offset = WAL_HEADER_SIZE + byte_in_header;
            overwrite_at(&wal, offset, &[bytes[offset] ^ 0x80]);
            assert!(matches!(
                reader.read_page(page_two, &mut buf),
                Err(FrankenError::WalCorrupt { .. })
            ));
            overwrite_at(&wal, offset, &bytes[offset..=offset]);
            assert_eq!(reader.read_page(page_two, &mut buf).unwrap(), &[20; WAL_PAGE_SIZE]);
        }
    }

    #[test]
    fn invalid_or_short_headers_are_not_cached_and_can_be_retried() {
        let valid = wal_bytes(test_wal_header(WAL_MAGIC_LE), &[(1, 10), (2, 20)]);
        for damaged_byte in [None, Some(0), Some(4), Some(8), Some(12), Some(16), Some(24), Some(28)] {
            let wal = if let Some(offset) = damaged_byte {
                let mut damaged = valid.clone();
                damaged[offset] ^= 0x80;
                temp_file(&damaged)
            } else {
                temp_file(&valid[..WAL_HEADER_SIZE - 1])
            };
            let reader = two_page_reader(Arc::clone(&wal));
            let mut buf = reader.new_buffer();
            assert!(matches!(
                reader.read_page(PageNumber::ONE, &mut buf),
                Err(FrankenError::WalCorrupt { .. })
            ));
            assert!(reader.inner.wal_header.get().is_none());
            overwrite_at(&wal, 0, &valid);
            assert_eq!(
                reader.read_page(PageNumber::ONE, &mut buf).unwrap(),
                &[10; WAL_PAGE_SIZE]
            );
            assert!(reader.inner.wal_header.get().is_some());
        }
    }

    #[test]
    fn valid_header_must_match_snapshot_generation_and_page_size() {
        let header = test_wal_header(WAL_MAGIC_LE);
        for mismatched in [
            WalHeader {
                checkpoint_seq: 1,
                ..header
            },
            WalHeader {
                salts: WalSalts { salt1: 1, salt2: 0 },
                ..header
            },
            WalHeader {
                salts: WalSalts { salt1: 0, salt2: 1 },
                ..header
            },
            WalHeader {
                page_size: 4096,
                ..header
            },
        ] {
            // Reserialize both header and frames: these are fully checksummed
            // WALs, so a checksum failure cannot mask a missing identity check.
            let wal = temp_file(&wal_bytes(mismatched, &[(1, 10), (2, 20)]));
            let reader = two_page_reader(wal);
            assert!(matches!(
                reader.read_page(PageNumber::ONE, &mut reader.new_buffer()),
                Err(FrankenError::WalCorrupt { .. })
            ));
            assert!(reader.inner.wal_header.get().is_none());
        }
    }

    #[test]
    fn expiry_overrides_header_and_frame_validation_failures() {
        for damage_header in [false, true] {
            let bytes = wal_bytes(test_wal_header(WAL_MAGIC_LE), &[(1, 10), (2, 20)]);
            let wal = temp_file(&bytes);
            let lifetime = Arc::new(SnapshotReaderLifetime::new());
            let reader = two_page_reader(Arc::clone(&wal))
                .with_lifetime(Arc::clone(&lifetime));
            let mut buf = reader.new_buffer();
            if !damage_header {
                reader.read_page(PageNumber::ONE, &mut buf).unwrap();
            }
            let offset = if damage_header {
                24
            } else {
                WAL_HEADER_SIZE + WAL_FRAME_HEADER_BYTES + 42
            };
            overwrite_at(&wal, offset, &[bytes[offset] ^ 0x80]);
            // Exercise the production lifetime wrapper with teardown immediately
            // after admission and before the real positional read. Its second
            // activity check must override either kind of validation failure.
            let result = lifetime.read(|| {
                lifetime.invalidate();
                let result = reader.read_pinned_page(PageNumber::ONE, &mut buf);
                assert!(matches!(&result, Err(FrankenError::WalCorrupt { .. })));
                result
            });
            assert!(matches!(result, Err(FrankenError::BusySnapshot { .. })));
        }
    }

    #[test]
    fn expired_readers_and_clones_never_observe_a_replacement_snapshot() {
        let lifetime = Arc::new(SnapshotReaderLifetime::new());
        let reader = SnapshotPageReader::new(temp_file(&[4; 16]), None, 16, 1)
            .with_lifetime(Arc::clone(&lifetime));
        let clone = reader.clone();
        let mut buf = reader.new_buffer();
        assert_eq!(reader.read_page(PageNumber::ONE, &mut buf).unwrap(), &[4; 16]);

        lifetime.invalidate();
        for expired in [&reader, &clone] {
            assert!(matches!(
                expired.read_page(PageNumber::ONE, &mut buf),
                Err(FrankenError::BusySnapshot { .. })
            ));
        }
        let next = SnapshotPageReader::new(temp_file(&[8; 16]), None, 16, 1)
            .with_lifetime(Arc::new(SnapshotReaderLifetime::new()));
        assert_eq!(next.read_page(PageNumber::ONE, &mut buf).unwrap(), &[8; 16]);
        assert!(matches!(
            clone.read_page(PageNumber::ONE, &mut buf),
            Err(FrankenError::BusySnapshot { .. })
        ));
    }

    #[test]
    fn expiry_during_io_refuses_the_result_without_waiting_for_the_io() {
        let lifetime = Arc::new(SnapshotReaderLifetime::new());
        let worker_lifetime = Arc::clone(&lifetime);
        let (started_tx, started_rx) = std::sync::mpsc::channel();
        let (resume_tx, resume_rx) = std::sync::mpsc::channel();
        let worker = std::thread::spawn(move || {
            worker_lifetime.read(|| {
                started_tx.send(()).unwrap();
                resume_rx.recv().unwrap();
                Ok([7; 16])
            })
        });
        started_rx.recv().unwrap();
        // The exact production read wrapper is paused after admission. Expiry
        // must complete without waiting for this positional I/O, and the later
        // successful I/O result must still be refused by the second check.
        let (expired_tx, expired_rx) = std::sync::mpsc::channel();
        let invalidator = std::thread::spawn(move || {
            lifetime.invalidate();
            assert!(lifetime.mapped_read_guard().is_err());
            expired_tx.send(()).unwrap();
        });
        let expired_without_io = expired_rx.recv_timeout(std::time::Duration::from_secs(2));
        resume_tx.send(()).unwrap();
        let result = worker.join().unwrap();
        invalidator.join().unwrap();
        assert!(expired_without_io.is_ok(), "expiry must not wait for disk I/O");
        assert!(matches!(
            result,
            Err(FrankenError::BusySnapshot { .. })
        ));
    }

    #[test]
    fn expiry_drains_mapped_copies_before_returning_to_the_unpinning_owner() {
        let lifetime = Arc::new(SnapshotReaderLifetime::new());
        let copy = lifetime.mapped_read_guard().unwrap();
        let invalidated = Arc::clone(&lifetime);
        let (expired_tx, expired_rx) = std::sync::mpsc::channel();
        let invalidator = std::thread::spawn(move || {
            invalidated.invalidate();
            expired_tx.send(()).unwrap();
        });
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
        while lifetime.ensure_active().is_ok() && std::time::Instant::now() < deadline {
            std::thread::yield_now();
        }
        let admission_closed = lifetime.ensure_active().is_err();
        let returned_before_copy_finished = expired_rx.try_recv().is_ok();
        drop(copy);
        invalidator.join().unwrap();
        assert!(admission_closed, "expiry must close new read admission");
        assert!(!returned_before_copy_finished, "the mmap copy must finish before unpinning");
    }

    #[test]
    fn the_reader_is_send_and_sync() {
        fn shareable<T: Send + Sync>() {}
        shareable::<SnapshotPageReader>();
    }
}
