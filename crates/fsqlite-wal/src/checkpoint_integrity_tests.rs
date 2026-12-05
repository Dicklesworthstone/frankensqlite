// Included by checkpoint_executor.rs::tests. Reuse the actual MemoryVfs and
// existing recording/readback targets rather than a parallel executor model.

use super::validation::read_checkpoint_frame_headers;

fn checkpoint_integrity_wal_bytes(wal: &WalFile<impl VfsFile>, cx: &Cx) -> Vec<u8> {
    let len = usize::try_from(wal.file().file_size(cx).expect("WAL size"))
        .expect("test WAL fits usize");
    let mut bytes = vec![0; len];
    assert_eq!(wal.file().read(cx, &mut bytes, 0).expect("read WAL"), len);
    bytes
}

fn checkpoint_integrity_flip(wal: &WalFile<impl VfsFile>, cx: &Cx, frame: usize, byte: usize) {
    let offset = u64::try_from(crate::checksum::WAL_HEADER_SIZE + frame * wal.frame_size() + byte)
        .expect("test offset fits u64");
    let mut value = [0];
    assert_eq!(wal.file().read(cx, &mut value, offset).expect("read byte"), 1);
    value[0] ^= 0x80;
    wal.file().write(cx, &value, offset).expect("corrupt byte");
}

fn checkpoint_integrity_assert_no_effects(target: &ReadbackTarget) {
    assert!(target.written_pages.is_empty());
    assert!(target.published_prefixes.is_empty());
    assert!(target.truncate_to.is_none());
    assert_eq!(target.sync_count, 0);
    assert_eq!(target.gate_acquired, 0);
    assert_eq!(target.gate_released, 0);
}

#[test]
fn checkpoint_integrity_rejects_corruption_before_any_database_write() {
    for mode in [
        CheckpointMode::Passive,
        CheckpointMode::Full,
        CheckpointMode::Restart,
        CheckpointMode::Truncate,
    ] {
        // Page number, commit size, salt, stored checksum, and page payload.
        for byte in [0, 4, 8, 16, crate::checksum::WAL_FRAME_HEADER_SIZE + 123] {
            let cx = test_cx();
            let vfs = MemoryVfs::new();
            let mut wal = WalFile::create(&cx, open_wal_file(&vfs, &cx), PAGE_SIZE, 0, test_salts())
                .expect("create WAL");
            populate_wal(&mut wal, &cx, 3);
            let good = checkpoint_integrity_wal_bytes(&wal, &cx);
            // Corrupt after append, while cached WalFile metadata stays valid.
            checkpoint_integrity_flip(&wal, &cx, 2, byte);
            let corrupt = checkpoint_integrity_wal_bytes(&wal, &cx);
            let header = *wal.header();
            let mut target = ReadbackTarget::new(&vfs, &cx);
            let state = CheckpointState {
                total_frames: 3,
                backfilled_frames: 0,
                oldest_reader_frame: None,
            };
            let error = execute_checkpoint(&cx, &mut wal, mode, state, &mut target)
                .expect_err("corrupt WAL must not become a checkpoint baseline");
            assert!(matches!(error, FrankenError::WalCorrupt { .. }), "{error:?}");
            checkpoint_integrity_assert_no_effects(&target);
            assert_eq!(wal.frame_count(), 3);
            assert_eq!(*wal.header(), header);
            assert_eq!(checkpoint_integrity_wal_bytes(&wal, &cx), corrupt);

            // Refusal must not poison the handle or consume the retry window.
            wal.file().write(&cx, &good, 0).expect("restore source");
            let result = execute_checkpoint(&cx, &mut wal, mode, state, &mut target)
                .expect("retry verified source");
            assert_eq!(result.frames_backfilled, 3);
            assert_eq!(target.written_pages.len(), 3);
            assert_eq!(target.published_prefixes, vec![3]);
        }
    }
}

#[test]
fn checkpoint_integrity_validates_superseded_frames_before_deduplication() {
    let cx = test_cx();
    let vfs = MemoryVfs::new();
    let mut wal = WalFile::create(&cx, open_wal_file(&vfs, &cx), PAGE_SIZE, 0, test_salts())
        .expect("create WAL");
    wal.append_frame(&cx, 1, &sample_page(1), 1)
        .expect("old page");
    wal.append_frame(&cx, 1, &sample_page(2), 1)
        .expect("new page");
    checkpoint_integrity_flip(&wal, &cx, 0, crate::checksum::WAL_FRAME_HEADER_SIZE + 17);
    let mut target = RecordingTarget::new(); // No optional database readback.
    let error = execute_checkpoint(
        &cx,
        &mut wal,
        CheckpointMode::Truncate,
        CheckpointState {
            total_frames: 2,
            backfilled_frames: 0,
            oldest_reader_frame: None,
        },
        &mut target,
    )
    .expect_err("deduplication must not hide a broken source checksum chain");
    assert!(matches!(error, FrankenError::WalCorrupt { .. }));
    assert!(target.pages.is_empty());
    assert_eq!(target.sync_count, 0);
    assert_eq!(wal.frame_count(), 2);
}

#[test]
fn checkpoint_integrity_rejects_short_final_payload_before_writing_earlier_pages() {
    let cx = test_cx();
    let vfs = MemoryVfs::new();
    let mut wal = WalFile::create(&cx, open_wal_file(&vfs, &cx), PAGE_SIZE, 0, test_salts())
        .expect("create WAL");
    populate_wal(&mut wal, &cx, 3);
    let len = wal.file().file_size(&cx).expect("WAL length");
    wal.file_mut()
        .truncate(&cx, len - 1)
        .expect("truncate one payload byte");
    let mut target = ReadbackTarget::new(&vfs, &cx);
    let error = execute_checkpoint(
        &cx,
        &mut wal,
        CheckpointMode::Full,
        CheckpointState {
            total_frames: 3,
            backfilled_frames: 0,
            oldest_reader_frame: None,
        },
        &mut target,
    )
    .expect_err("preflight must include the final payload");
    assert!(matches!(error, FrankenError::WalCorrupt { .. }));
    checkpoint_integrity_assert_no_effects(&target);
    assert_eq!(wal.file().file_size(&cx).expect("unchanged WAL length"), len - 1);
}

#[test]
fn checkpoint_integrity_verified_windows_cover_page_sizes_and_read_boundaries() {
    for page_size in [512_u32, 4096, 65_536] {
        let cx = test_cx();
        let vfs = MemoryVfs::new();
        let mut wal = WalFile::create(&cx, open_wal_file(&vfs, &cx), page_size, 0, test_salts())
            .expect("create WAL");
        let payload = vec![0x5a; usize::try_from(page_size).expect("page size")];
        let count = (64 * 1024 / wal.frame_size()).max(1) + 1;
        for frame in 0..count {
            let page_no = u32::try_from(frame + 1).expect("test page");
            wal.append_frame(&cx, page_no, &payload, page_no)
                .expect("append committed page");
        }
        for start in [0, 1, count - 1] {
            let headers = read_checkpoint_frame_headers(&wal, &cx, start, count)
                .expect("verified window");
            assert_eq!(headers.len(), count - start);
            assert_eq!(
                headers[0].0.page_number,
                u32::try_from(start + 1).expect("page")
            );
        }
        // The last payload byte in the first I/O chunk must be checked.
        let chunk_last = count - 2;
        checkpoint_integrity_flip(&wal, &cx, chunk_last, wal.frame_size() - 1);
        assert!(matches!(
            read_checkpoint_frame_headers(&wal, &cx, 0, count).wait(),
            Err(FrankenError::WalCorrupt { .. })
        ));
    }
}

#[test]
fn checkpoint_integrity_rejects_replaced_generation_and_bad_resume_seed() {
    let cx = test_cx();
    let vfs = MemoryVfs::new();
    let mut wal = WalFile::create(&cx, open_wal_file(&vfs, &cx), PAGE_SIZE, 0, test_salts())
        .expect("create WAL");
    populate_wal(&mut wal, &cx, 3);
    let good = checkpoint_integrity_wal_bytes(&wal, &cx);
    checkpoint_integrity_flip(&wal, &cx, 0, 16);
    assert!(matches!(
        read_checkpoint_frame_headers(&wal, &cx, 1, 3).wait(),
        Err(FrankenError::WalCorrupt { .. })
    ));
    wal.file()
        .write(&cx, &good, 0)
        .expect("restore checksum seed");
    let mut peer = WalFile::open(&cx, open_wal_file(&vfs, &cx)).expect("open peer");
    peer.reset(&cx, 1, test_salts(), false)
        .expect("replace generation with same salts");
    assert!(matches!(
        read_checkpoint_frame_headers(&wal, &cx, 0, 3).wait(),
        Err(FrankenError::WalCorrupt { .. })
    ));
}

/// Change the second source frame after the executor has written the first
/// page. A separate MemoryVfs handle avoids borrowing the executing WalFile.
struct CheckpointSourceMutationTarget {
    inner: ReadbackTarget,
    peer: <MemoryVfs as Vfs>::File,
    replacement: Option<(u64, Vec<u8>)>,
}

impl CheckpointTarget for CheckpointSourceMutationTarget {
    fn write_page<'a>(
        &'a mut self,
        cx: &'a Cx,
        page: PageNumber,
        data: &'a [u8],
    ) -> CheckpointTargetFuture<'a, ()> {
        Box::pin(async move {
            self.inner.write_page(cx, page, data).await?;
            if let Some((offset, bytes)) = self.replacement.take() {
                self.peer.write(cx, &bytes, offset).await?;
            }
            Ok(())
        })
    }

    fn truncate_db<'a>(&'a mut self, cx: &'a Cx, pages: u32) -> CheckpointTargetFuture<'a, ()> {
        self.inner.truncate_db(cx, pages)
    }

    fn sync_db<'a>(&'a mut self, cx: &'a Cx) -> CheckpointTargetFuture<'a, ()> {
        self.inner.sync_db(cx)
    }

    fn publish_backfill<'a>(
        &'a mut self,
        cx: &'a Cx,
        header: &'a WalHeader,
        frames: u32,
    ) -> CheckpointTargetFuture<'a, ()> {
        self.inner.publish_backfill(cx, header, frames)
    }
}

#[test]
fn checkpoint_integrity_copy_pass_is_bound_to_validated_source_bytes() {
    let cx = test_cx();
    let vfs = MemoryVfs::new();
    let mut wal = WalFile::create(&cx, open_wal_file(&vfs, &cx), PAGE_SIZE, 0, test_salts())
        .expect("create WAL");
    populate_wal(&mut wal, &cx, 2);
    let mut replacement = checkpoint_integrity_wal_bytes(&wal, &cx)
        [crate::checksum::WAL_HEADER_SIZE + wal.frame_size()..]
        .to_vec();
    replacement[crate::checksum::WAL_FRAME_HEADER_SIZE + 123] ^= 0x80;
    // Even a newly self-consistent frame must not replace the preflight receipt.
    let seed = wal.read_frame_header(&cx, 0).expect("predecessor").checksum;
    crate::checksum::write_wal_frame_checksum(
        &mut replacement,
        usize::try_from(PAGE_SIZE).expect("page size"),
        seed,
        wal.header().big_endian_checksum(),
    )
    .expect("recompute replacement checksum");
    let mut target = CheckpointSourceMutationTarget {
        inner: ReadbackTarget::new(&vfs, &cx),
        peer: open_wal_file(&vfs, &cx),
        replacement: Some((
            u64::try_from(crate::checksum::WAL_HEADER_SIZE + wal.frame_size()).expect("offset"),
            replacement,
        )),
    };
    let error = execute_checkpoint(
        &cx,
        &mut wal,
        CheckpointMode::Truncate,
        CheckpointState {
            total_frames: 2,
            backfilled_frames: 0,
            oldest_reader_frame: None,
        },
        &mut target,
    )
    .expect_err("copy pass must reject changed source before writing it");
    assert!(matches!(error, FrankenError::WalCorrupt { .. }));
    assert_eq!(target.inner.written_pages, vec![PageNumber::ONE]);
    assert!(target.inner.published_prefixes.is_empty());
    assert_eq!(target.inner.sync_count, 0);
    assert!(target.inner.truncate_to.is_none());
    assert_eq!(wal.frame_count(), 2);
}

#[test]
fn checkpoint_integrity_refuses_uncommitted_suffix_without_consuming_retry() {
    for mode in [
        CheckpointMode::Passive,
        CheckpointMode::Full,
        CheckpointMode::Restart,
        CheckpointMode::Truncate,
    ] {
        for first_committed in [false, true] {
            let cx = test_cx();
            let vfs = MemoryVfs::new();
            let mut wal = WalFile::create(&cx, open_wal_file(&vfs, &cx), PAGE_SIZE, 0, test_salts())
                .expect("create WAL");
            let first_size = if first_committed { 1 } else { 0 };
            wal.append_frame(&cx, 1, &sample_page(1), first_size)
                .expect("first frame");
            wal.append_frame(&cx, 2, &sample_page(2), 0)
                .expect("uncommitted tail");
            let before = checkpoint_integrity_wal_bytes(&wal, &cx);
            let header = *wal.header();
            let mut target = ReadbackTarget::new(&vfs, &cx);
            let error = execute_checkpoint(
                &cx,
                &mut wal,
                mode,
                CheckpointState {
                    total_frames: 2,
                    backfilled_frames: 0,
                    oldest_reader_frame: None,
                },
                &mut target,
            )
            .expect_err("physical frame count is not a committed checkpoint boundary");
            assert!(matches!(error, FrankenError::CheckpointFailed { .. }));
            checkpoint_integrity_assert_no_effects(&target);
            assert_eq!(*wal.header(), header);
            assert_eq!(wal.frame_count(), 2);
            assert_eq!(checkpoint_integrity_wal_bytes(&wal, &cx), before);

            // Settle the pending append with a real commit marker, then retry.
            wal.append_frame(&cx, 2, &sample_page(3), 2)
                .expect("settle tail");
            let result = execute_checkpoint(
                &cx,
                &mut wal,
                mode,
                CheckpointState {
                    total_frames: 3,
                    backfilled_frames: 0,
                    oldest_reader_frame: None,
                },
                &mut target,
            )
            .expect("committed retry");
            assert_eq!(result.frames_backfilled, 3);
            assert_eq!(target.written_pages.len(), 2);
            assert_eq!(target.published_prefixes, vec![3]);
        }
    }
}

#[test]
fn checkpoint_integrity_refuses_uncommitted_reset_even_with_no_pending_backfill() {
    let cx = test_cx();
    let vfs = MemoryVfs::new();
    let mut wal = WalFile::create(&cx, open_wal_file(&vfs, &cx), PAGE_SIZE, 0, test_salts())
        .expect("create WAL");
    wal.append_frame(&cx, 1, &sample_page(1), 0)
        .expect("uncommitted frame");
    let before = checkpoint_integrity_wal_bytes(&wal, &cx);
    let mut target = ReadbackTarget::new(&vfs, &cx);
    let error = execute_checkpoint(
        &cx,
        &mut wal,
        CheckpointMode::Truncate,
        CheckpointState {
            total_frames: 1,
            backfilled_frames: 1,
            oldest_reader_frame: None,
        },
        &mut target,
    )
    .expect_err("no-copy plan must not discard an uncommitted WAL");
    assert!(matches!(error, FrankenError::CheckpointFailed { .. }));
    checkpoint_integrity_assert_no_effects(&target);
    assert_eq!(checkpoint_integrity_wal_bytes(&wal, &cx), before);
}

#[test]
fn checkpoint_integrity_rejects_backfill_counter_beyond_live_wal() {
    let cx = test_cx();
    let vfs = MemoryVfs::new();
    let mut wal = WalFile::create(&cx, open_wal_file(&vfs, &cx), PAGE_SIZE, 0, test_salts())
        .expect("create WAL");
    populate_wal(&mut wal, &cx, 2);
    let before = checkpoint_integrity_wal_bytes(&wal, &cx);
    let mut target = ReadbackTarget::new(&vfs, &cx);
    let error = execute_checkpoint(
        &cx,
        &mut wal,
        CheckpointMode::Truncate,
        CheckpointState {
            total_frames: 2,
            backfilled_frames: 3,
            oldest_reader_frame: None,
        },
        &mut target,
    )
    .expect_err("normalization must not convert invalid backfill into reset authority");
    assert!(matches!(error, FrankenError::CheckpointFailed { .. }));
    checkpoint_integrity_assert_no_effects(&target);
    assert_eq!(checkpoint_integrity_wal_bytes(&wal, &cx), before);
}

#[test]
fn checkpoint_integrity_empty_wal_still_allows_checkpoint_modes() {
    for mode in [
        CheckpointMode::Passive,
        CheckpointMode::Full,
        CheckpointMode::Restart,
        CheckpointMode::Truncate,
    ] {
        let cx = test_cx();
        let vfs = MemoryVfs::new();
        let mut wal = WalFile::create(&cx, open_wal_file(&vfs, &cx), PAGE_SIZE, 0, test_salts())
            .expect("create WAL");
        let mut target = ReadbackTarget::new(&vfs, &cx);
        let result = execute_checkpoint(
            &cx,
            &mut wal,
            mode,
            CheckpointState {
                total_frames: 0,
                backfilled_frames: 0,
                oldest_reader_frame: None,
            },
            &mut target,
        )
        .expect("empty WAL is not an uncommitted suffix");
        assert_eq!(result.frames_backfilled, 0);
        assert!(target.written_pages.is_empty());
        assert_eq!(target.published_prefixes, vec![0]);
        assert_eq!(result.wal_was_reset, mode == CheckpointMode::Truncate);
    }
}

/// The bytes of frame `frame` as the file holds them.
fn checkpoint_integrity_frame_bytes(wal: &WalFile<impl VfsFile>, cx: &Cx, frame: usize) -> Vec<u8> {
    let start = crate::checksum::WAL_HEADER_SIZE + frame * wal.frame_size();
    checkpoint_integrity_wal_bytes(wal, cx)[start..start + wal.frame_size()].to_vec()
}

/// bd-fuwx0 (3b-i): validation digests exactly the frames the copy pass can
/// read, each page's last frame in the window, and every digest is that of
/// the frame's bytes in the file. Pages 1, 2, 1, 3, 2: frames 0 and 1 are
/// superseded within the full window; from frame 1 on only frame 1 is.
#[test]
fn checkpoint_integrity_validation_digests_each_pages_last_frame_only() {
    let cx = test_cx();
    let vfs = MemoryVfs::new();
    let mut wal = WalFile::create(&cx, open_wal_file(&vfs, &cx), PAGE_SIZE, 0, test_salts())
        .expect("create WAL");
    let pages = [1_u32, 2, 1, 3, 2];
    for (frame, page) in pages.iter().enumerate() {
        let db_size = if frame + 1 == pages.len() { 3 } else { 0 };
        let payload = sample_page(u8::try_from(frame).expect("frame") + 1);
        wal.append_frame(&cx, *page, &payload, db_size)
            .expect("append frame");
    }
    for (start, digested) in [
        (0, vec![false, false, true, true, true]),
        (1, vec![false, true, true, true]),
        (3, vec![true, true]),
    ] {
        let frames = read_checkpoint_frame_headers(&wal, &cx, start, pages.len())
            .wait()
            .expect("valid window");
        assert_eq!(frames.len(), pages.len() - start);
        for (offset, (header, digest)) in frames.iter().enumerate() {
            let frame = start + offset;
            assert_eq!(header.page_number, pages[frame]);
            assert_eq!(
                digest.is_some(),
                digested[offset],
                "bead_id=bd-fuwx0 case=digest_iff_last_frame_of_page start={start} frame={frame}"
            );
            if let Some(digest) = digest {
                assert!(
                    digest.verify(&checkpoint_integrity_frame_bytes(&wal, &cx, frame)),
                    "bead_id=bd-fuwx0 case=digest_of_file_bytes frame={frame}"
                );
            }
        }
    }
}

/// bd-fuwx0 (3b-i): the handle's recorded page numbers only pick the frames
/// to digest; the file decides. Frames 1 and 2 are rewritten on disk, with a
/// valid checksum chain, from pages 2, 3 to pages 3, 3, so the handle still
/// remembers 2, 2, 3 while the file's window holds 2, 3, 3. Frame 0 is then
/// page 2's last frame and must carry a digest, which only the pass that
/// digests every frame gives it.
#[test]
fn checkpoint_integrity_validation_falls_back_when_recorded_pages_differ() {
    let cx = test_cx();
    let vfs = MemoryVfs::new();
    let mut wal = WalFile::create(&cx, open_wal_file(&vfs, &cx), PAGE_SIZE, 0, test_salts())
        .expect("create WAL");
    for (frame, page) in [2_u32, 2, 3, 4].into_iter().enumerate() {
        let db_size = if frame == 3 { 4 } else { 0 };
        let payload = sample_page(u8::try_from(frame).expect("frame") + 1);
        wal.append_frame(&cx, page, &payload, db_size)
            .expect("append frame");
    }
    let page_size = usize::try_from(PAGE_SIZE).expect("page size");
    let big_endian = wal.header().big_endian_checksum();
    let mut seed = wal.read_frame_header(&cx, 0).expect("frame 0").checksum;
    for frame in [1_usize, 2] {
        let mut bytes = checkpoint_integrity_frame_bytes(&wal, &cx, frame);
        bytes[..4].copy_from_slice(&3_u32.to_be_bytes());
        seed = crate::checksum::write_wal_frame_checksum(&mut bytes, page_size, seed, big_endian)
            .expect("rewrite checksum");
        let offset = u64::try_from(crate::checksum::WAL_HEADER_SIZE + frame * wal.frame_size())
            .expect("offset");
        wal.file()
            .write(&cx, &bytes, offset)
            .expect("rewrite frame");
    }
    assert_eq!(
        wal.read_frame_header(&cx, 1).expect("recorded").page_number,
        2,
        "bead_id=bd-fuwx0 case=precondition_handle_remembers_the_old_page"
    );
    // The window stops before frame 3, whose chain the rewrite broke.
    let frames = read_checkpoint_frame_headers(&wal, &cx, 0, 3)
        .wait()
        .expect("valid window");
    let on_disk: Vec<u32> = frames
        .iter()
        .map(|(header, _)| header.page_number)
        .collect();
    assert_eq!(on_disk, vec![2, 3, 3]);
    for (frame, (_, digest)) in frames.iter().enumerate() {
        let digest = digest.unwrap_or_else(|| {
            panic!("bead_id=bd-fuwx0 case=fallback_digests_every_frame frame={frame}")
        });
        assert!(digest.verify(&checkpoint_integrity_frame_bytes(&wal, &cx, frame)));
    }
}

/// bd-fuwx0 (3b-i): with a page written twice in the window, the copy pass is
/// still bound to the bytes validation checked. Pages 1, 2, 2: after page 1
/// is written, page 2's LAST frame is replaced by a self-consistent frame, and
/// the checkpoint must refuse it before writing page 2.
#[test]
fn checkpoint_integrity_copy_pass_binds_a_rewritten_pages_last_frame() {
    let cx = test_cx();
    let vfs = MemoryVfs::new();
    let mut wal = WalFile::create(&cx, open_wal_file(&vfs, &cx), PAGE_SIZE, 0, test_salts())
        .expect("create WAL");
    for (frame, page) in [1_u32, 2, 2].into_iter().enumerate() {
        let db_size = if frame == 2 { 2 } else { 0 };
        let payload = sample_page(u8::try_from(frame).expect("frame") + 1);
        wal.append_frame(&cx, page, &payload, db_size)
            .expect("append frame");
    }
    let mut replacement = checkpoint_integrity_frame_bytes(&wal, &cx, 2);
    replacement[crate::checksum::WAL_FRAME_HEADER_SIZE + 123] ^= 0x80;
    let seed = wal.read_frame_header(&cx, 1).expect("predecessor").checksum;
    crate::checksum::write_wal_frame_checksum(
        &mut replacement,
        usize::try_from(PAGE_SIZE).expect("page size"),
        seed,
        wal.header().big_endian_checksum(),
    )
    .expect("recompute replacement checksum");
    let mut target = CheckpointSourceMutationTarget {
        inner: ReadbackTarget::new(&vfs, &cx),
        peer: open_wal_file(&vfs, &cx),
        replacement: Some((
            u64::try_from(crate::checksum::WAL_HEADER_SIZE + 2 * wal.frame_size()).expect("offset"),
            replacement,
        )),
    };
    let error = execute_checkpoint(
        &cx,
        &mut wal,
        CheckpointMode::Truncate,
        CheckpointState {
            total_frames: 3,
            backfilled_frames: 0,
            oldest_reader_frame: None,
        },
        &mut target,
    )
    .expect_err("copy pass must reject a changed last frame before writing it");
    assert!(
        matches!(error, FrankenError::WalCorrupt { .. }),
        "bead_id=bd-fuwx0 case=changed_last_frame_is_wal_corrupt error={error:?}"
    );
    assert_eq!(target.inner.written_pages, vec![PageNumber::ONE]);
    assert!(target.inner.published_prefixes.is_empty());
    assert_eq!(wal.frame_count(), 3);
}

/// bd-ebcr6 / bd-w4pr1.13.20 keeper 1:
/// A torn or corrupt frame in the middle of a multi-chunk window (spanning
/// both the 64 KiB inline read chunks and the 256 KiB read-back chunks) is
/// detected during validation, backfills nothing past it (in fact nothing at
/// all), preserves the WAL, and after restoring the source succeeds and reuses
/// the bounded `WalFile::frame_scratch` buffer across repeated checkpoints.
#[test]
fn bd_ebcr6_corrupt_or_torn_frame_mid_chunk_backfills_nothing_and_preserves_wal() {
    let cx = test_cx();
    let vfs = MemoryVfs::new();
    let mut wal = WalFile::create(&cx, open_wal_file(&vfs, &cx), PAGE_SIZE, 0, test_salts())
        .expect("create WAL");
    // 80 frames (~330 KiB): spans 6 inline 64 KiB chunks (15 frames each) and
    // crosses the 256 KiB read-back chunk boundary (62 frames).
    let frame_count: usize = 80;
    populate_wal(&mut wal, &cx, u32::try_from(frame_count).expect("fits u32"));
    let clean_wal = checkpoint_integrity_wal_bytes(&wal, &cx);
    let state = CheckpointState {
        total_frames: u32::try_from(frame_count).expect("fits u32"),
        backfilled_frames: 0,
        oldest_reader_frame: None,
    };

    // (a) Corrupt byte in the middle of chunk 2 (frame 22, payload byte 123).
    checkpoint_integrity_flip(&wal, &cx, 22, crate::checksum::WAL_FRAME_HEADER_SIZE + 123);
    let mut target = ReadbackTarget::new(&vfs, &cx);
    let err = execute_checkpoint(&cx, &mut wal, CheckpointMode::Truncate, state, &mut target)
        .expect_err("corrupt frame in the middle of a chunk must be rejected");
    assert!(
        matches!(err, FrankenError::WalCorrupt { .. }),
        "bead_id=bd-ebcr6 case=corrupt_mid_chunk error={err:?}"
    );
    checkpoint_integrity_assert_no_effects(&target);
    assert_eq!(wal.frame_count(), frame_count);

    // (b) Torn frame in the middle of chunk 3 (truncate inside frame 37).
    wal.file()
        .write(&cx, &clean_wal, 0)
        .expect("restore clean WAL");
    let torn_len = u64::try_from(crate::checksum::WAL_HEADER_SIZE + 37 * wal.frame_size() + 512)
        .expect("fits u64");
    wal.file_mut()
        .truncate(&cx, torn_len)
        .expect("truncate mid-chunk");
    let mut target = ReadbackTarget::new(&vfs, &cx);
    let err = execute_checkpoint(&cx, &mut wal, CheckpointMode::Truncate, state, &mut target)
        .expect_err("torn frame in the middle of a chunk must be rejected");
    assert!(
        matches!(err, FrankenError::WalCorrupt { .. }),
        "bead_id=bd-ebcr6 case=torn_mid_chunk error={err:?}"
    );
    checkpoint_integrity_assert_no_effects(&target);

    // (c) Restore clean WAL: checkpoint succeeds across all chunks and leaves
    // the reused scratch buffer bounded and ready for a second checkpoint.
    wal.file()
        .write(&cx, &clean_wal, 0)
        .expect("restore clean WAL");
    let mut target = ReadbackTarget::new(&vfs, &cx);
    let res1 = execute_checkpoint(&cx, &mut wal, CheckpointMode::Truncate, state, &mut target)
        .expect("clean multi-chunk checkpoint succeeds");
    assert_eq!(
        res1.frames_backfilled,
        u32::try_from(frame_count).expect("u32")
    );
    assert!(res1.wal_was_reset);
    assert_eq!(target.written_pages.len(), frame_count);
    assert_eq!(target.read_pages.len(), frame_count);
    assert_eq!(
        target.published_prefixes,
        vec![u32::try_from(frame_count).expect("u32")]
    );

    // Second multi-chunk checkpoint on the same WalFile handle reuses the
    // already-allocated scratch buffer cleanly.
    populate_wal(&mut wal, &cx, u32::try_from(frame_count).expect("fits u32"));
    let mut target2 = ReadbackTarget::new(&vfs, &cx);
    let res2 = execute_checkpoint(&cx, &mut wal, CheckpointMode::Truncate, state, &mut target2)
        .expect("second multi-chunk checkpoint succeeds");
    assert_eq!(
        res2.frames_backfilled,
        u32::try_from(frame_count).expect("u32")
    );
    assert!(res2.wal_was_reset);
    assert_eq!(target2.read_pages.len(), frame_count);
}

/// bd-ebcr6 / bd-w4pr1.13.20 keeper 2:
/// Frames spanning both the 64 KiB inline chunk boundary (frame 15 / page 16)
/// and the 256 KiB read-back chunk boundary (frame 62 / page 63) are verified
/// during validation, copy binding, and post-final-sync database read-back.
#[test]
fn bd_ebcr6_frames_spanning_chunk_boundaries_are_verified_in_validation_and_readback() {
    let cx = test_cx();
    let frame_count: u32 = 80;
    let state = CheckpointState {
        total_frames: frame_count,
        backfilled_frames: 0,
        oldest_reader_frame: None,
    };

    // (a) Corrupt database page right at the 64 KiB boundary (page 16 = frame 15)
    // and right at the 256 KiB boundary (page 63 = frame 62) during the final
    // sync fence: post-sync read-back must detect both and refuse reset.
    for boundary_page_no in [15_u32, 16, 62, 63] {
        let vfs = MemoryVfs::new();
        let mut wal = WalFile::create(&cx, open_wal_file(&vfs, &cx), PAGE_SIZE, 0, test_salts())
            .expect("create WAL");
        populate_wal(&mut wal, &cx, frame_count);
        let original_wal = checkpoint_integrity_wal_bytes(&wal, &cx);
        let mut target = ReadbackTarget::new(&vfs, &cx);
        let boundary_page = PageNumber::new(boundary_page_no).expect("valid page");
        target.corrupt_on_sync = Some((boundary_page, 77));
        target.corrupt_sync_call = 3;

        let err = execute_checkpoint(&cx, &mut wal, CheckpointMode::Truncate, state, &mut target)
            .expect_err("boundary page corruption must refuse publication and reset");
        assert!(
            matches!(err, FrankenError::DatabaseCorrupt { .. }),
            "bead_id=bd-ebcr6 boundary_page={boundary_page_no} error={err:?}"
        );
        assert!(target.published_prefixes.is_empty());
        assert_eq!(checkpoint_integrity_wal_bytes(&wal, &cx), original_wal);
    }

    // (b) Mutate the WAL source frame at the 256 KiB boundary (frame 62) after
    // page 1 is written: copy pass must detect the binding mismatch before
    // writing page 63.
    let vfs = MemoryVfs::new();
    let mut wal = WalFile::create(&cx, open_wal_file(&vfs, &cx), PAGE_SIZE, 0, test_salts())
        .expect("create WAL");
    populate_wal(&mut wal, &cx, frame_count);
    let mut replacement = checkpoint_integrity_frame_bytes(&wal, &cx, 62);
    replacement[crate::checksum::WAL_FRAME_HEADER_SIZE + 200] ^= 0x40;
    let seed = wal
        .read_frame_header(&cx, 61)
        .expect("predecessor")
        .checksum;
    crate::checksum::write_wal_frame_checksum(
        &mut replacement,
        usize::try_from(PAGE_SIZE).expect("page size"),
        seed,
        wal.header().big_endian_checksum(),
    )
    .expect("recompute checksum");
    let mut target = CheckpointSourceMutationTarget {
        inner: ReadbackTarget::new(&vfs, &cx),
        peer: open_wal_file(&vfs, &cx),
        replacement: Some((
            u64::try_from(crate::checksum::WAL_HEADER_SIZE + 62 * wal.frame_size())
                .expect("offset"),
            replacement,
        )),
    };
    let err = execute_checkpoint(&cx, &mut wal, CheckpointMode::Truncate, state, &mut target)
        .expect_err("mutated WAL frame across chunk boundary must be rejected before write");
    assert!(matches!(err, FrankenError::WalCorrupt { .. }));
    assert!(
        !target
            .inner
            .written_pages
            .contains(&PageNumber::new(63).expect("page 63")),
        "mutated page 63 must never be written"
    );
    assert!(target.inner.published_prefixes.is_empty());

    // (c) fast_frame_digest_128 detects single-bit flips, 8-byte lane swaps,
    // and 64-byte block swaps across a full 4,120-byte WAL frame.
    let mut frame = vec![0_u8; 4120];
    for (idx, b) in frame.iter_mut().enumerate() {
        *b = u8::try_from((idx * 37 + 13) & 0xFF).expect("u8");
    }
    let base = super::validation::fast_frame_digest_128(&frame);
    for pos in [0_usize, 7, 23, 24, 63, 64, 511, 2048, 4095, 4119] {
        let mut flipped = frame.clone();
        flipped[pos] ^= 1;
        assert_ne!(
            super::validation::fast_frame_digest_128(&flipped),
            base,
            "single-bit flip at offset {pos} must change digest"
        );
    }
    let mut lane_swapped = frame.clone();
    for i in 0..8 {
        lane_swapped.swap(64 + i, 72 + i);
    }
    assert_ne!(
        super::validation::fast_frame_digest_128(&lane_swapped),
        base,
        "lane swap inside 64-byte block must change digest"
    );
    let mut block_swapped = frame;
    for i in 0..64 {
        block_swapped.swap(64 + i, 128 + i);
    }
    assert_ne!(
        super::validation::fast_frame_digest_128(&block_swapped),
        base,
        "64-byte block swap must change digest"
    );
}
