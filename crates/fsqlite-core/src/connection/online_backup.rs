//! Online backup (bd-aoopz): copy a live database into another connection's
//! database a few pages at a time, as `sqlite3_backup_init`, `_step` and
//! `_finish` do.
//!
//! The pages collect in a private image, a buffer for an in-memory destination
//! and a file beside it for any other. The step that copies the last page
//! publishes the image through the same paths as `VACUUM`: one WAL transaction,
//! one rollback-journal transaction, or a swap of the in-memory image. So the
//! destination keeps its old contents until the backup is complete, and a
//! backup that is dropped halfway leaves it untouched.
#[allow(clippy::wildcard_imports)]
use super::*;

use crate::vacuum::VacuumTargetReservation;

/// What an [`OnlineBackup::step`] did.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BackupStep {
    /// The destination now holds the whole source database.
    Done,
    /// Pages were copied and more remain.
    More,
    /// The source or the destination is in use. Nothing is lost: call `step`
    /// again.
    Busy,
}

/// How far a backup has come, as of its last [`OnlineBackup::step`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct BackupProgress {
    /// Source pages still to copy.
    pub remaining: u32,
    /// Source pages in all.
    pub page_count: u32,
}

/// An online backup of one database into another.
///
/// Each [`Self::step`] reads the source in one read transaction and leaves
/// other connections free to write to it. If the source has changed since the
/// step before, the copy starts again from its first page, so what is published
/// is always one committed state of the source.
///
/// Differences from stock SQLite: the destination is neither locked nor changed
/// before the last step; a commit by the source connection itself restarts the
/// copy too, where stock writes the changed pages through; and the destination
/// keeps its journal mode. The `temp` database and encrypted databases are
/// refused.
pub struct OnlineBackup<'src, 'dst> {
    source: &'src Connection,
    source_schema: String,
    destination: &'dst Connection,
    destination_schema: String,
    copy: PageCopy,
    done: bool,
}

/// The committed state of the source that the copied pages belong to.
#[derive(PartialEq, Eq)]
struct SourceState {
    visible_commit_seq: Option<CommitSeq>,
    peer_changes: Option<u64>,
    own_commits: u64,
    image_epoch: u64,
    page_count: u32,
    page_size: PageSize,
    page_one: Vec<u8>,
}

/// Where the copied pages wait for the last step.
enum Staging {
    Memory(Vec<u8>),
    File(VacuumTargetReservation),
}

#[derive(Default)]
struct PageCopy {
    staging: Option<Staging>,
    source: Option<SourceState>,
    /// First page not copied yet.
    next_page: u32,
}

impl std::fmt::Debug for OnlineBackup<'_, '_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OnlineBackup")
            .field("source_schema", &self.source_schema)
            .field("destination_schema", &self.destination_schema)
            .field("progress", &self.progress())
            .field("done", &self.done)
            .finish_non_exhaustive()
    }
}

impl<'src, 'dst> OnlineBackup<'src, 'dst> {
    /// Prepare to copy database `source_schema` of `source` (`"main"` or the
    /// name of an attached database) over database `destination_schema` of
    /// `destination`. Nothing is read or written yet.
    ///
    /// # Errors
    ///
    /// If either name is unknown or names the `temp` database, if both
    /// connections are the same one, or if the destination is in a transaction.
    pub fn new(
        source: &'src Connection,
        source_schema: &str,
        destination: &'dst Connection,
        destination_schema: &str,
    ) -> Result<Self> {
        if std::ptr::eq(source, destination) {
            return Err(FrankenError::function_error(
                "source and destination must be distinct",
            ));
        }
        source.check_backup_schema(source_schema)?;
        destination.check_backup_schema(destination_schema)?;
        let destination_in_use = if is_main(destination_schema) {
            destination.local_transaction_scope_is_active()
        } else {
            destination.with_attached_connection(destination_schema, |attached| {
                Ok(attached.local_transaction_scope_is_active())
            })?
        };
        if destination_in_use {
            return Err(FrankenError::function_error(
                "destination database is in use",
            ));
        }
        Ok(Self {
            source,
            source_schema: source_schema.to_owned(),
            destination,
            destination_schema: destination_schema.to_owned(),
            copy: PageCopy::default(),
            done: false,
        })
    }

    /// Copy up to `pages` pages, or all that remain if it is negative. The step
    /// that copies the last page also publishes the copy in the destination.
    ///
    /// # Errors
    ///
    /// Any failure other than a database in use, which is
    /// [`BackupStep::Busy`]. The backup can still be stepped after an error.
    pub async fn step(&mut self, pages: i32) -> Result<BackupStep> {
        if self.done {
            return Ok(BackupStep::Done);
        }
        match self.advance(u32::try_from(pages).ok()).await {
            Ok(done) => {
                self.done = done;
                Ok(if done {
                    BackupStep::Done
                } else {
                    BackupStep::More
                })
            }
            Err(
                FrankenError::Busy
                | FrankenError::BusyRecovery
                | FrankenError::BusySnapshot { .. }
                | FrankenError::DatabaseLocked { .. },
            ) => Ok(BackupStep::Busy),
            Err(error) => Err(error),
        }
    }

    /// Progress as of the last [`Self::step`]; all zero before the first.
    #[must_use]
    pub fn progress(&self) -> BackupProgress {
        self.copy
            .source
            .as_ref()
            .map_or_else(BackupProgress::default, |source| BackupProgress {
                remaining: (source.page_count + 1).saturating_sub(self.copy.next_page),
                page_count: source.page_count,
            })
    }

    async fn advance(&mut self, limit: Option<u32>) -> Result<bool> {
        let copy = &mut self.copy;
        let destination = self.destination;
        on_schema(destination, &self.destination_schema, async |destination| {
            destination.check_backup_destination()?;
            if copy.staging.is_none() {
                copy.staging = Some(destination.reserve_backup_staging()?);
            }
            Ok(())
        })
        .await?;
        on_schema(self.source, &self.source_schema, async |source| {
            source.copy_backup_pages(copy, limit).await
        })
        .await?;
        if !copy.is_complete() {
            return Ok(false);
        }
        on_schema(destination, &self.destination_schema, async |destination| {
            destination.publish_backup(copy).await
        })
        .await?;
        self.release_staging();
        Ok(true)
    }

    fn release_staging(&mut self) {
        if let Some(Staging::File(target)) = self.copy.staging.take() {
            // An abandoned backup's file was never opened by a pager; the
            // published one was, to check it.
            target.discard(
                &self.destination.detached_rebind_cx(),
                "online backup finished but its staging file was not fully removed",
            );
        }
    }
}

impl Drop for OnlineBackup<'_, '_> {
    fn drop(&mut self) {
        self.release_staging();
    }
}

fn is_main(schema: &str) -> bool {
    schema.eq_ignore_ascii_case("main")
}

/// Run `f` on the connection that serves database `schema` of `conn`.
async fn on_schema<T, F>(conn: &Connection, schema: &str, f: F) -> Result<T>
where
    F: std::ops::AsyncFnOnce(&Connection) -> Result<T>,
{
    if is_main(schema) {
        f(conn).await
    } else {
        conn.with_attached_connection_async(schema, f).await
    }
}

impl Staging {
    fn write(&mut self, offset: u64, bytes: &[u8]) -> Result<()> {
        match self {
            Self::File(target) => target.write_all_at(offset, bytes),
            Self::Memory(image) => {
                let start = staged_offset(offset)?;
                let end = start + bytes.len();
                if image.len() < end {
                    image.resize(end, 0);
                }
                image[start..end].copy_from_slice(bytes);
                Ok(())
            }
        }
    }

    /// Fix the image at `len` bytes: a copy that started again may have left it
    /// longer, and a lock-byte page is never written.
    fn set_len(&mut self, len: u64) -> Result<()> {
        match self {
            Self::File(target) => target.set_len(len),
            Self::Memory(image) => {
                image.resize(staged_offset(len)?, 0);
                Ok(())
            }
        }
    }
}

fn staged_offset(offset: u64) -> Result<usize> {
    usize::try_from(offset).map_err(|_| FrankenError::OutOfRange {
        what: "in-memory backup image size".to_owned(),
        value: offset.to_string(),
    })
}

impl PageCopy {
    fn is_complete(&self) -> bool {
        self.source
            .as_ref()
            .is_some_and(|source| self.next_page > source.page_count)
    }

    /// Copy up to `limit` pages of the state `txn` reads, starting again if it
    /// is not the state the earlier pages came from.
    async fn copy_from(
        &mut self,
        cx: &Cx,
        source: &Connection,
        txn: &TransactionKind,
        limit: Option<u32>,
    ) -> Result<()> {
        let page_one = txn.get_page(cx, PageNumber::ONE).await?.as_ref().to_vec();
        let header = parse_database_header_checked(&page_one)?;
        let state = SourceState {
            visible_commit_seq: txn.published_visible_commit_seq_hint(),
            peer_changes: source.pager.peer_change_epoch(),
            own_commits: source.data_version_own_commits.get(),
            image_epoch: source.pager.page_image_epoch(),
            page_count: match txn.snapshot_db_size() {
                0 => header.page_count.max(1),
                pages => pages,
            },
            page_size: header.page_size,
            page_one,
        };
        if self.source.as_ref() != Some(&state) {
            self.source = Some(state);
            self.next_page = 1;
        }
        let (Some(state), Some(staging)) = (self.source.as_ref(), self.staging.as_mut()) else {
            return Err(FrankenError::internal("online backup has no staging image"));
        };

        let lock_byte_page = fsqlite_pager::lock_byte_page(state.page_size);
        let last_page = limit.map_or(state.page_count, |limit| {
            state
                .page_count
                .min((self.next_page - 1).saturating_add(limit))
        });
        while self.next_page <= last_page {
            // Page 1 is written, with the destination's counters, at the end.
            if self.next_page > 1 && self.next_page != lock_byte_page {
                let page_no = PageNumber::new(self.next_page)
                    .ok_or_else(|| FrankenError::internal("online backup reached page 0"))?;
                let page = txn.get_page(cx, page_no).await?;
                staging.write(state.page_offset(self.next_page), page.as_ref())?;
            }
            self.next_page += 1;
        }
        Ok(())
    }

    /// Complete the staged image for a destination whose current header is
    /// `destination`: the source's page 1 with the change counter and schema
    /// cookie moved past the destination's, so every cache of the old contents
    /// goes stale, and the file-format version of the destination's journal
    /// mode.
    fn stamp(
        &mut self,
        change_counter: u32,
        destination: &DatabaseHeader,
        format_version: u8,
    ) -> Result<(DatabaseHeader, &Staging)> {
        let (Some(state), Some(staging)) = (self.source.as_ref(), self.staging.as_mut()) else {
            return Err(FrankenError::internal("online backup has no staging image"));
        };
        let schema_cookie = destination.schema_cookie.wrapping_add(1).max(1);
        let mut page_one = state.page_one.clone();
        page_one[18] = format_version;
        page_one[19] = format_version;
        page_one[24..28].copy_from_slice(&change_counter.to_be_bytes());
        page_one[28..32].copy_from_slice(&state.page_count.to_be_bytes());
        page_one[40..44].copy_from_slice(&schema_cookie.to_be_bytes());
        page_one[92..96].copy_from_slice(&change_counter.to_be_bytes());
        staging.write(0, &page_one)?;
        staging.set_len(state.page_offset(state.page_count + 1))?;
        Ok((parse_database_header_checked(&page_one)?, staging))
    }
}

impl SourceState {
    fn page_offset(&self, page: u32) -> u64 {
        u64::from(page - 1) * u64::from(self.page_size.get())
    }
}

const fn next_change_counter(current: u32) -> u32 {
    let next = current.wrapping_add(1);
    if next == 0 { 1 } else { next }
}

impl Connection {
    fn check_backup_schema(&self, schema: &str) -> Result<()> {
        if schema.eq_ignore_ascii_case("temp") {
            return Err(FrankenError::not_implemented(
                "online backup of the temp database",
            ));
        }
        if is_main(schema) || self.attached_schemas.borrow().find(schema).is_some() {
            Ok(())
        } else {
            Err(FrankenError::function_error(format!(
                "unknown database {schema}"
            )))
        }
    }

    /// Refuse `what`, which an encrypted database cannot do yet.
    pub(crate) fn refuse_if_encrypted(&self, what: &str) -> Result<()> {
        if self.pager.page_cipher_slot().is_enabled() {
            return Err(FrankenError::not_implemented(what));
        }
        Ok(())
    }

    /// A page copied out of an encrypted database would leave it in the clear,
    /// and one copied into it would never be encrypted.
    fn refuse_encrypted_backup(&self) -> Result<()> {
        self.refuse_if_encrypted("online backup from or into an encrypted database")
    }

    fn check_backup_destination(&self) -> Result<()> {
        if self.pager.is_readonly() {
            return Err(FrankenError::ReadOnly);
        }
        if !self.pager.uses_host_filesystem() && !self.pager.is_memory() {
            return Err(FrankenError::Unsupported);
        }
        self.refuse_encrypted_backup()?;
        if self.local_transaction_scope_is_active() {
            return Err(FrankenError::Busy);
        }
        Ok(())
    }

    fn reserve_backup_staging(&self) -> Result<Staging> {
        if self.pager.is_memory() {
            return Ok(Staging::Memory(Vec::new()));
        }
        crate::vacuum::reserve_backup_staging_target(&self.op_cx()?, Path::new(&self.path))
            .map(Staging::File)
    }

    /// Begin a read transaction of the committed image. A connection with a
    /// parked transaction of its own must have settled it first.
    async fn begin_backup_read(&self, cx: &Cx) -> Result<TransactionKind> {
        if self.pager.is_memory() {
            self.begin_reload_txn_repairing_empty_page_one(cx).await
        } else {
            self.begin_pager_txn_with_busy_timeout(
                &self.pager,
                cx,
                TransactionMode::ReadOnly,
                false,
            )
            .await
        }
    }

    async fn copy_backup_pages(&self, copy: &mut PageCopy, limit: Option<u32>) -> Result<()> {
        self.refuse_encrypted_backup()?;
        let cx = self.op_cx()?;
        if self.active_txn_is_open_or_borrowed() {
            // As in stock: an open read transaction is read through, and one
            // that has written keeps the backup waiting.
            let guard = self
                .active_txn
                .try_borrow()
                .map_err(|_| FrankenError::Busy)?;
            return match guard.as_ref() {
                Some(txn) if !txn.has_pending_writes() && !self.has_pending_direct_write_runs() => {
                    copy.copy_from(&cx, self, txn, limit).await
                }
                _ => Err(FrankenError::Busy),
            };
        }
        if !self.in_transaction.get() {
            self.quiesce_pager_export_state(&cx).await?;
        }
        let mut txn = self.begin_backup_read(&cx).await?;
        let copied = copy.copy_from(&cx, self, &txn, limit).await;
        let released = txn.rollback(&cx).await;
        copied.and(released)
    }

    /// Replace this database with the complete staged image.
    async fn publish_backup(&self, copy: &mut PageCopy) -> Result<()> {
        let cx = self.op_cx()?;
        self.quiesce_database_image_publication_state(&cx).await?;
        let page_one = {
            let mut txn = self.begin_backup_read(&cx).await?;
            let page_one = txn.get_page(&cx, PageNumber::ONE).await;
            let released = txn.rollback(&cx).await;
            let page_one = page_one?;
            released?;
            page_one
        };
        let current = parse_database_header_checked(page_one.as_ref())?;
        let staged_page_size = copy.source.as_ref().map(|source| source.page_size);

        if self.pager.is_memory() {
            let (header, staging) =
                copy.stamp(next_change_counter(current.change_counter), &current, 1)?;
            let Staging::Memory(image) = staging else {
                return Err(FrankenError::internal(
                    "in-memory backup destination was staged in a file",
                ));
            };
            self.pager
                .publish_in_memory_database_image(&cx, image, &header)
                .await?;
            return self.rebind_after_backup(&cx).await;
        }
        if self.pager.journal_mode() != JournalMode::Wal {
            self.publish_backup_file(&cx, copy, &current, false).await?;
            return self.rebind_after_backup(&cx).await;
        }
        if staged_page_size == Some(current.page_size) {
            self.publish_backup_file(&cx, copy, &current, true).await?;
            self.rebind_after_backup(&cx).await?;
            // As VACUUM does: put the new image in the database file now if no
            // reader needs the old one.
            let _ = self.pager.checkpoint(&cx, CheckpointMode::Passive).await;
            return Ok(());
        }

        // A WAL holds pages of one size. Stock refuses here; a database with
        // nothing in it, as every new file is, can leave WAL mode for the
        // publication and come back.
        let holds_nothing = current.page_count <= 1
            && page_one
                .as_ref()
                .get(DATABASE_HEADER_SIZE + 3..DATABASE_HEADER_SIZE + 5)
                == Some(&[0, 0]);
        if !holds_nothing {
            return Err(FrankenError::ReadOnly);
        }
        self.apply_journal_mode_to_pager("delete").await?;
        let published = match self.publish_backup_file(&cx, copy, &current, false).await {
            Ok(()) => self.rebind_after_backup(&cx).await,
            Err(error) => Err(error),
        };
        let restored = self.apply_journal_mode_to_pager("wal").await;
        published.and(restored)
    }

    async fn publish_backup_file(
        &self,
        cx: &Cx,
        copy: &mut PageCopy,
        current: &DatabaseHeader,
        through_wal: bool,
    ) -> Result<()> {
        let replaced = if through_wal {
            self.pager.capture_vacuum_into_source_image(cx).await?
        } else {
            self.pager.capture_vacuum_source_image(cx).await?
        };
        // In WAL mode the database file's own header may be behind the WAL's.
        let change_counter = next_change_counter(if through_wal {
            current.change_counter
        } else {
            replaced.header().change_counter
        });
        let (header, staging) =
            copy.stamp(change_counter, current, if through_wal { 2 } else { 1 })?;
        let Staging::File(target) = staging else {
            return Err(FrankenError::internal(
                "file backup destination was staged in memory",
            ));
        };
        let candidate = self
            .pager
            .inspect_database_image_with_page_size(cx, target.path(), Some(header.page_size))
            .await?;
        #[cfg(feature = "native")]
        if candidate.identity() != target.identity() {
            return Err(FrankenError::DatabaseCorrupt {
                detail: "online backup staging file no longer has its reserved identity".to_owned(),
            });
        }
        if through_wal {
            self.pager
                .publish_validated_database_image_through_wal(
                    cx,
                    target.path(),
                    &replaced,
                    change_counter,
                    &candidate,
                )
                .await
        } else {
            self.pager
                .publish_validated_database_image(cx, target.path(), &replaced, &candidate)
                .await
        }
    }

    async fn rebind_after_backup(&self, cx: &Cx) -> Result<()> {
        self.rebind_after_committed_image_publication(cx, self.memdb_rows_loaded.get())
            .await?;
        self.pragma_state.borrow_mut().page_size = self.pager.page_size().get();
        self.pending_page_size.set(None);
        self.pending_auto_vacuum.set(None);
        Ok(())
    }
}
