//! WAL checkpoint admission and execution.
//!
//! Physical source admission is separate from the executor's backfill/reset
//! state machine so even a zero-backfill plan is checked before any target
//! callback. The caller still owns generation/append coordination throughout
//! this operation; these read-only checks do not replace that coordination.

#[path = "checkpoint_admission.rs"]
mod admission;
#[path = "checkpoint_executor_impl.rs"]
mod implementation;

pub use implementation::{CheckpointExecutionResult, CheckpointTarget, CheckpointTargetFuture};

use fsqlite_error::Result;
use fsqlite_types::cx::Cx;
use fsqlite_vfs::VfsFile;

use crate::checkpoint::{CheckpointMode, CheckpointPostAction, CheckpointState, plan_checkpoint};
use crate::wal::WalFile;

/// Validate the accepted WAL snapshot, then backfill and optionally reset it.
///
/// Unlike a cached frame-count comparison, admission detects a newer committed
/// suffix written through another handle and a replaced/truncated generation.
/// Rejection changes neither the WAL handle nor the target. An already empty,
/// headerless WAL is a no-op, not permission to write a synthetic generation.
///
/// # Errors
/// Returns source corruption, stale-plan, cancellation, or I/O errors before
/// mutation when admission fails. Execution errors retain the existing
/// backfill/reset ownership and recovery semantics.
pub async fn execute_checkpoint<F: VfsFile>(
    cx: &Cx,
    wal: &mut WalFile<F>,
    mode: CheckpointMode,
    state: CheckpointState,
    target: &mut impl CheckpointTarget,
) -> Result<CheckpointExecutionResult> {
    match admission::validate_source(cx, wal, mode, state, false).await? {
        admission::AdmissionOutcome::EmptyHeaderless => {
            // There is no physical generation to publish or reset. In particular,
            // TRUNCATE on an already zero-byte WAL must not create a new header.
            let mut plan = plan_checkpoint(mode, state);
            plan.post_action = CheckpointPostAction::None;
            Ok(CheckpointExecutionResult {
                plan,
                frames_backfilled: 0,
                db_size_pages: None,
                wal_was_reset: false,
            })
        }
        admission::AdmissionOutcome::Proceed { .. } => {
            implementation::execute_checkpoint_with_options(cx, wal, mode, state, target, false)
                .await
        }
    }
}

/// Execute a `PASSIVE` WAL checkpoint while concurrent writers may append.
///
/// Runs under `WAL_CKPT_LOCK` without `WAL_WRITE_LOCK` (`bd-s6kfi`). Validates
/// the WAL header, length, terminal frame, and planned commit boundaries
/// identically to [`execute_checkpoint`]. If a same-generation committed
/// suffix already exists beyond `wal.frame_count()`, backfills the validated
/// prefix, skips database truncation, and marks the plan partial instead of
/// aborting with `CheckpointFailed`.
///
/// # Errors
/// Returns source corruption, stale-plan, cancellation, or I/O errors when
/// header, length, terminal frame, frontier, or target verification fails.
pub async fn execute_passive_checkpoint_concurrent<F: VfsFile>(
    cx: &Cx,
    wal: &mut WalFile<F>,
    state: CheckpointState,
    target: &mut impl CheckpointTarget,
) -> Result<CheckpointExecutionResult> {
    match admission::validate_source(cx, wal, CheckpointMode::Passive, state, true).await? {
        admission::AdmissionOutcome::EmptyHeaderless => {
            let mut plan = plan_checkpoint(CheckpointMode::Passive, state);
            plan.post_action = CheckpointPostAction::None;
            Ok(CheckpointExecutionResult {
                plan,
                frames_backfilled: 0,
                db_size_pages: None,
                wal_was_reset: false,
            })
        }
        admission::AdmissionOutcome::Proceed {
            newer_committed_suffix,
        } => {
            implementation::execute_checkpoint_with_options(
                cx,
                wal,
                CheckpointMode::Passive,
                state,
                target,
                newer_committed_suffix,
            )
            .await
        }
    }
}
