//! Checkpoint admission and source validation before database mutation.
//!
//! The checkpoint owner must hold its generation/append coordination gate
//! throughout validation, copying, and publication. These checks do not
//! replace that gate or certify already-backfilled database pages.

use fsqlite_error::{FrankenError, Result};
use fsqlite_types::cx::Cx;
use fsqlite_vfs::VfsFile;

use super::CheckpointState;
#[cfg(test)]
use crate::checksum::Xxh3Checksum128;
use crate::checksum::{
    SqliteWalChecksum, WAL_FRAME_HEADER_SIZE, WAL_HEADER_SIZE, WalFrameHeader,
    compute_wal_frame_checksum,
};
use crate::wal::WalFile;

pub(super) fn validate_checkpoint_state<F: VfsFile>(
    wal: &WalFile<F>,
    state: CheckpointState,
) -> Result<()> {
    // bd-km8qs: do not turn a stale plan into permission to discard a newer tail.
    let live_frame_count =
        u32::try_from(wal.frame_count()).map_err(|_| FrankenError::CheckpointFailed {
            detail: "WAL frame count exceeds the checkpoint counter domain".to_owned(),
        })?;
    if state.total_frames != live_frame_count {
        return Err(FrankenError::CheckpointFailed {
            detail: format!(
                "checkpoint state is stale: total_frames={} but the live WAL has \
                 {live_frame_count} frames — a coordination guard was violated between \
                 planning and execution",
                state.total_frames
            ),
        });
    }

    // A physically appended suffix is not a committed checkpoint image.
    // Refuse it rather than copying it into the database or discarding it on
    // reset. The caller must settle/refresh the append owner before retrying.
    let ends_at_commit = wal.frame_count() == 0
        || wal
            .last_commit_frame_header()
            .is_some_and(|(index, _)| index == wal.frame_count() - 1);
    if !ends_at_commit || state.backfilled_frames > state.total_frames {
        return Err(FrankenError::CheckpointFailed {
            detail: if ends_at_commit {
                "checkpoint backfill prefix exceeds the live WAL".to_owned()
            } else {
                "checkpoint refused an uncommitted WAL suffix".to_owned()
            },
        });
    }
    Ok(())
}

/// Verify the physical generation against the handle's accepted header.
/// Coordinates with concurrent header rewrites via the shared WAL header lock
/// and retains a one-retry torn-read guard for non-cooperating peers.
pub(super) async fn checkpoint_header_checksum<F: VfsFile>(
    wal: &WalFile<F>,
    cx: &Cx,
) -> Result<SqliteWalChecksum> {
    let Some((header, checksum)) =
        crate::wal::read_wal_header_torn_tolerant(wal.file(), cx, "checkpoint", wal.frame_count())
            .await?
    else {
        return Err(FrankenError::WalCorrupt {
            detail: format!("short checkpoint WAL header: need {WAL_HEADER_SIZE}"),
        });
    };
    if &header != wal.header() {
        return Err(FrankenError::WalCorrupt {
            detail: "WAL generation changed before checkpoint validation".to_owned(),
        });
    }
    Ok(checksum)
}

/// Keep each VFS WAL read at or below `INLINE_IO_MAX_BYTES` (64 KiB) so
/// `IoUringFile` serves hot page-cache frames inline via `preadv2` without
/// paying async io_uring submission/completion and driver-thread wakeups.
pub(super) const CHECKPOINT_INLINE_READ_BYTES: usize = 64 * 1024;

/// Fast 128-bit frame-binding digest (`low`, `high`) computed over 8 parallel
/// `u64` lanes (64 bytes per iteration) with second-order Fletcher-style
/// accumulation and SplitMix64 finalization (`bd-w4pr1.13.20`, `bd-ebcr6`).
///
/// Paired with the validated 64-bit SQLite WAL rolling checksum in
/// [`CheckpointFrameBinding`], every bit flip, word swap, or 64-byte block
/// swap in the frame changes the 192-bit binding while LLVM autovectorizes the
/// 8-lane loop into SSE2/AVX2 without triple XXH3-128 overhead.
#[inline]
pub(super) fn fast_frame_digest_128(bytes: &[u8]) -> (u64, u64) {
    const LANE_MULT: [u64; 8] = [
        0x9E37_79B9_7F4A_7C15,
        0xBF58_476D_1CE4_E5B9,
        0x94D0_49BB_1331_11EB,
        0xD6E8_FEB8_6659_FD93,
        0xA5A3_564E_27F8_862D,
        0x2545_F491_4F6C_DD1D,
        0x517C_C1B7_2722_0A95,
        0x85EB_CA77_C2B2_AE63,
    ];

    let mut s1 = [0_u64; 8];
    let mut s2 = [0_u64; 8];
    let (blocks, rem) = bytes.as_chunks::<64>();
    for block in blocks {
        for lane in 0..8 {
            let off = lane * 8;
            let word = u64::from_le_bytes([
                block[off],
                block[off + 1],
                block[off + 2],
                block[off + 3],
                block[off + 4],
                block[off + 5],
                block[off + 6],
                block[off + 7],
            ]);
            s1[lane] = s1[lane].wrapping_add(word);
            s2[lane] = s2[lane].wrapping_add(s1[lane]);
        }
    }

    let mut h1 = bytes.len() as u64;
    let mut h2 = 0x517C_C1B7_2722_0A95_u64;
    for lane in 0..8 {
        h1 = h1.wrapping_add(s1[lane].wrapping_mul(LANE_MULT[lane]));
        h2 = h2.wrapping_add(s2[lane].wrapping_mul(LANE_MULT[lane ^ 3]));
    }

    let (rem_words, tail) = rem.as_chunks::<8>();
    for word_bytes in rem_words {
        let word = u64::from_le_bytes(*word_bytes);
        h1 = h1.wrapping_add(word).wrapping_mul(0x9E37_79B9_7F4A_7C15);
        h2 = h2.wrapping_add(h1);
    }
    for &byte in tail {
        h1 = h1
            .wrapping_add(u64::from(byte))
            .wrapping_mul(0x9E37_79B9_7F4A_7C15);
        h2 = h2.wrapping_add(h1);
    }

    h1 ^= h1 >> 30;
    h1 = h1.wrapping_mul(0xBF58_476D_1CE4_E5B9);
    h1 ^= h1 >> 27;
    h1 = h1.wrapping_mul(0x94D0_49BB_1331_11EB);
    h1 ^= h1 >> 31;

    h2 ^= h2 >> 30;
    h2 = h2.wrapping_mul(0xBF58_476D_1CE4_E5B9);
    h2 ^= h2 >> 27;
    h2 = h2.wrapping_mul(0x94D0_49BB_1331_11EB);
    h2 ^= h2 >> 31;

    (h1, h2)
}

/// Compact 192-bit binding tying a post-validation WAL frame read back to the
/// exact bytes checked in pass 1 (`bd-w4pr1.13.20`, `bd-ebcr6`).
///
/// `wal_checksum` pins the validated 64-bit cumulative SQLite WAL rolling
/// checksum stored in the frame header, while `(digest_lo, digest_hi)` pins
/// every byte of the full frame (header plus page payload) via
/// [`fast_frame_digest_128`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct CheckpointFrameBinding {
    pub(super) wal_checksum: SqliteWalChecksum,
    pub(super) digest_lo: u64,
    pub(super) digest_hi: u64,
}

impl CheckpointFrameBinding {
    #[inline]
    pub(super) fn from_validated_frame(header: &WalFrameHeader, frame_bytes: &[u8]) -> Self {
        let (digest_lo, digest_hi) = fast_frame_digest_128(frame_bytes);
        Self {
            wal_checksum: header.checksum,
            digest_lo,
            digest_hi,
        }
    }

    #[inline]
    pub(super) fn matches(self, header: &WalFrameHeader, frame_bytes: &[u8]) -> bool {
        if header.checksum != self.wal_checksum {
            return false;
        }
        let (digest_lo, digest_hi) = fast_frame_digest_128(frame_bytes);
        digest_lo == self.digest_lo && digest_hi == self.digest_hi
    }
}

/// One validated frame of a chunked checkpoint window: its header, and its
/// binding unless a later frame of the window carries the same page.
pub(super) type CheckpointBoundFrame = (WalFrameHeader, Option<CheckpointFrameBinding>);

/// Validate every frame in `start..end` by streaming through the WAL handle's
/// reused `chunk_buf` (capped at [`WAL_APPEND_BUFFER_BYTES`], 1 MiB) and
/// retain a compact [`CheckpointFrameBinding`] for each page's last frame
/// (`bd-w4pr1.13.20`, `bd-ebcr6`).
///
/// Reusing `WalFile::frame_scratch` keeps the working buffer prefaulted and
/// L2/L3-hot across large checkpoints and repeated checkpoints on the same
/// handle without growing peak RSS or adding page faults.
pub(super) async fn validate_checkpoint_window_chunked<F: VfsFile>(
    wal: &WalFile<F>,
    cx: &Cx,
    start: usize,
    end: usize,
    chunk_buf: &mut Vec<u8>,
) -> Result<Vec<CheckpointBoundFrame>> {
    if start > end || end > wal.frame_count() {
        return Err(FrankenError::WalCorrupt {
            detail: format!("invalid checkpoint frame range {start}..{end}"),
        });
    }
    let header_checksum = checkpoint_header_checksum(wal, cx).await?;
    if start == end {
        return Ok(Vec::new());
    }
    if let Some(superseded) = recorded_superseded_frames(wal, start, end)
        && let Some(frames) = validate_checkpoint_frames_with_binding(
            wal,
            cx,
            start,
            end,
            header_checksum,
            Some(&superseded),
            chunk_buf,
        )
        .await?
    {
        return Ok(frames);
    }
    validate_checkpoint_frames_with_binding(wal, cx, start, end, header_checksum, None, chunk_buf)
        .await?
        .ok_or_else(|| {
            FrankenError::internal("a checkpoint pass that binds every frame stopped early")
        })
}

async fn validate_checkpoint_frames_with_binding<F: VfsFile>(
    wal: &WalFile<F>,
    cx: &Cx,
    start: usize,
    end: usize,
    header_checksum: SqliteWalChecksum,
    superseded: Option<&[bool]>,
    chunk_buf: &mut Vec<u8>,
) -> Result<Option<Vec<CheckpointBoundFrame>>> {
    let mut previous = if start == 0 {
        header_checksum
    } else {
        let predecessor = wal.read_frame_header_on_disk(cx, start - 1).await?;
        if predecessor.salts != wal.header().salts || predecessor.page_number == 0 {
            return Err(FrankenError::WalCorrupt {
                detail: "checkpoint checksum seed belongs to an invalid frame".to_owned(),
            });
        }
        predecessor.checksum
    };
    let frame_size = wal.frame_size();
    let frames_per_chunk = (CHECKPOINT_INLINE_READ_BYTES / frame_size).max(1);
    let max_chunk_bytes = frame_size * frames_per_chunk.min(end - start);
    if chunk_buf.len() < max_chunk_bytes {
        if chunk_buf.capacity() < max_chunk_bytes {
            chunk_buf.reserve_exact(max_chunk_bytes - chunk_buf.len());
        }
        chunk_buf.resize(max_chunk_bytes, 0);
    }
    let page_size = wal.page_size();
    let expected_salts = wal.header().salts;
    let big_endian = wal.header().big_endian_checksum();
    let mut headers = Vec::with_capacity(end - start);
    let mut frame = start;
    while frame < end {
        let count = frames_per_chunk.min(end - frame);
        let wanted = count * frame_size;
        let bytes = &mut chunk_buf[..wanted];
        let read = wal
            .file()
            .read_fully(cx, bytes, wal.frame_offset(frame))
            .await?;
        if read != wanted {
            return Err(FrankenError::WalCorrupt {
                detail: format!(
                    "short checkpoint read at frame {frame}: got {read}, need {wanted}"
                ),
            });
        }
        for (offset, frame_bytes) in bytes.chunks_exact(frame_size).enumerate() {
            let index = frame + offset;
            let header = WalFrameHeader::from_bytes(&frame_bytes[..WAL_FRAME_HEADER_SIZE])?;
            let checksum =
                compute_wal_frame_checksum(frame_bytes, page_size, previous, big_endian)?;
            if header.page_number == 0
                || header.salts != expected_salts
                || header.checksum != checksum
            {
                return Err(FrankenError::WalCorrupt {
                    detail: format!("invalid WAL source at checkpoint frame {index}"),
                });
            }
            previous = checksum;
            let binding = match superseded {
                None => Some(CheckpointFrameBinding::from_validated_frame(
                    &header,
                    frame_bytes,
                )),
                Some(superseded) => {
                    if wal.recorded_frame_page_number(index) != Some(header.page_number) {
                        return Ok(None);
                    }
                    (!superseded[index - start])
                        .then(|| CheckpointFrameBinding::from_validated_frame(&header, frame_bytes))
                }
            };
            headers.push((header, binding));
        }
        frame += count;
    }
    if end == wal.frame_count() && previous != wal.running_checksum() {
        return Err(FrankenError::WalCorrupt {
            detail: "checkpoint checksum tail differs from the accepted WAL tail".to_owned(),
        });
    }
    Ok(Some(headers))
}

/// One validated frame of a checkpoint window: its header, and the digest of
/// its bytes unless a later frame of the window carries the same page.
#[cfg(test)]
pub(super) type CheckpointSourceFrame = (WalFrameHeader, Option<Xxh3Checksum128>);

/// Validate every frame in the new backfill window before deduplication and
/// retain the digest the later copy pass checks. The predecessor of `start` is
/// an already-backfilled boundary supplied by the checkpoint owner; only its
/// header supplies the rolling seed, avoiding a repeated scan from frame zero.
///
/// bd-fuwx0 (3b-i): the copy pass writes only the last frame of each page in
/// the window, so only that frame's digest is ever read. A frame that a later
/// frame of the same page supersedes is validated as before but gets no
/// digest. Which frames are superseded is decided from the page numbers this
/// handle recorded for the window, and the pass checks each frame's on-disk
/// page number against its recorded one. If the handle holds no header for
/// some frame of the window, or any of them differs, the pass runs again with
/// a digest for every frame. Either way the digests handed to the copy pass
/// are those of the bytes this pass validated.
#[cfg(test)]
pub(super) async fn read_checkpoint_frame_headers<F: VfsFile>(
    wal: &WalFile<F>,
    cx: &Cx,
    start: usize,
    end: usize,
) -> Result<Vec<CheckpointSourceFrame>> {
    if start > end || end > wal.frame_count() {
        return Err(FrankenError::WalCorrupt {
            detail: format!("invalid checkpoint frame range {start}..{end}"),
        });
    }
    let header_checksum = checkpoint_header_checksum(wal, cx).await?;
    if start == end {
        return Ok(Vec::new());
    }
    if let Some(superseded) = recorded_superseded_frames(wal, start, end)
        && let Some(frames) =
            validate_checkpoint_frames(wal, cx, start, end, header_checksum, Some(&superseded))
                .await?
    {
        return Ok(frames);
    }
    validate_checkpoint_frames(wal, cx, start, end, header_checksum, None)
        .await?
        .ok_or_else(|| {
            FrankenError::internal("a checkpoint pass that digests every frame stopped early")
        })
}

/// bd-fuwx0 (3b-i): for each frame of `start..end`, whether a later frame of
/// the window carries the same page, by the page numbers this handle recorded;
/// `None` when it holds no header for some frame of the window.
fn recorded_superseded_frames<F: VfsFile>(
    wal: &WalFile<F>,
    start: usize,
    end: usize,
) -> Option<Vec<bool>> {
    let len = end - start;
    let mut later_pages = std::collections::HashSet::with_capacity(len.min(4096));
    let mut superseded = vec![false; len];
    for frame in (start..end).rev() {
        let page = wal.recorded_frame_page_number(frame)?;
        superseded[frame - start] = !later_pages.insert(page);
    }
    Some(superseded)
}

/// One validating pass over `start..end`, the body of
/// [`read_checkpoint_frame_headers`]. With `superseded`, a frame it marks gets
/// no digest, and the pass returns `Ok(None)` at the first valid frame whose
/// on-disk page number differs from the one this handle recorded for it.
#[cfg(test)]
async fn validate_checkpoint_frames<F: VfsFile>(
    wal: &WalFile<F>,
    cx: &Cx,
    start: usize,
    end: usize,
    header_checksum: SqliteWalChecksum,
    superseded: Option<&[bool]>,
) -> Result<Option<Vec<CheckpointSourceFrame>>> {
    const MAX_READ_BYTES: usize = 64 * 1024;
    let mut previous = if start == 0 {
        header_checksum
    } else {
        let predecessor = wal.read_frame_header_on_disk(cx, start - 1).await?;
        if predecessor.salts != wal.header().salts || predecessor.page_number == 0 {
            return Err(FrankenError::WalCorrupt {
                detail: "checkpoint checksum seed belongs to an invalid frame".to_owned(),
            });
        }
        predecessor.checksum
    };
    let frame_size = wal.frame_size();
    let frames_per_read = (MAX_READ_BYTES / frame_size).max(1);
    let mut buffer = vec![0_u8; frame_size * frames_per_read.min(end - start)];
    let mut headers = Vec::with_capacity(end - start);
    let mut frame = start;
    while frame < end {
        let count = frames_per_read.min(end - frame);
        // Include the last payload as well, unlike the header-only scan.
        let wanted = count * frame_size;
        let bytes = &mut buffer[..wanted];
        let read = wal.file().read(cx, bytes, wal.frame_offset(frame)).await?;
        if read != wanted {
            return Err(FrankenError::WalCorrupt {
                detail: format!(
                    "short checkpoint read at frame {frame}: got {read}, need {wanted}"
                ),
            });
        }
        for (offset, bytes) in bytes.chunks_exact(frame_size).enumerate() {
            let index = frame + offset;
            let header = WalFrameHeader::from_bytes(&bytes[..WAL_FRAME_HEADER_SIZE])?;
            let checksum = compute_wal_frame_checksum(
                bytes,
                wal.page_size(),
                previous,
                wal.header().big_endian_checksum(),
            )?;
            if header.page_number == 0
                || header.salts != wal.header().salts
                || header.checksum != checksum
            {
                return Err(FrankenError::WalCorrupt {
                    detail: format!("invalid WAL source at checkpoint frame {index}"),
                });
            }
            previous = checksum;
            let digest = match superseded {
                None => Some(Xxh3Checksum128::compute(bytes)),
                Some(superseded) => {
                    if wal.recorded_frame_page_number(index) != Some(header.page_number) {
                        return Ok(None);
                    }
                    (!superseded[index - start]).then(|| Xxh3Checksum128::compute(bytes))
                }
            };
            headers.push((header, digest));
        }
        frame += count;
    }
    if end == wal.frame_count() && previous != wal.running_checksum() {
        return Err(FrankenError::WalCorrupt {
            detail: "checkpoint checksum tail differs from the accepted WAL tail".to_owned(),
        });
    }
    Ok(Some(headers))
}
