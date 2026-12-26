//! Stopping a running statement (bd-aoopz): [`InterruptHandle`], as
//! `sqlite3_interrupt`, and progress handlers, as `sqlite3_progress_handler`.
//!
//! A synchronous caller brackets each statement with
//! [`Connection::begin_interruptible`] and [`InterruptibleStatement::finish`].
//! In between, the statement runs under a context of its own, so stopping it
//! leaves the connection usable. Until a handle or a handler exists there is
//! nothing to bracket, and a statement pays for one load.
#[allow(clippy::wildcard_imports)]
use super::*;

use fsqlite_types::cx::{LocalCancelRelay, WorkObserver};
use std::fmt;
use std::sync::{MutexGuard, PoisonError};

/// Stops the statement its connection is running, from any thread.
///
/// The statement fails with [`FrankenError::Interrupt`]. With no statement
/// running, an interrupt has no effect on the next one, and after the
/// connection has closed it has none at all.
#[derive(Clone, Debug)]
pub struct InterruptHandle {
    state: Arc<InterruptState>,
}

impl InterruptHandle {
    /// Stop the statement that is running now, at its next checkpoint.
    pub fn interrupt(&self) {
        let running = self.state.running();
        self.state.interrupted.store(true, AtomicOrdering::Release);
        cancel(running.as_ref());
    }
}

#[derive(Debug, Default)]
pub(super) struct InterruptState {
    /// Set by an interrupt and cleared by the next statement, as stock's
    /// `isInterrupted`.
    interrupted: AtomicBool,
    /// The authority to stop the statement that is running. A statement starts
    /// under this lock, so an interrupt belongs wholly to one side of it.
    running: Mutex<Option<LocalCancelRelay>>,
    progress: Mutex<Option<Arc<ProgressHandler>>>,
}

impl InterruptState {
    fn running(&self) -> MutexGuard<'_, Option<LocalCancelRelay>> {
        self.running.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn progress(&self) -> MutexGuard<'_, Option<Arc<ProgressHandler>>> {
        self.progress.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

fn cancel(running: Option<&LocalCancelRelay>) {
    if let Some(relay) = running {
        let _ = relay.cancel_local(CancelReason::UserInterrupt);
    }
}

type ProgressCallback = Box<dyn FnMut() -> bool + Send>;

struct ProgressHandler {
    /// Steps between two calls.
    every: u64,
    steps: AtomicU64,
    callback: Mutex<ProgressCallback>,
    state: Weak<InterruptState>,
}

impl fmt::Debug for ProgressHandler {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ProgressHandler")
            .field("every", &self.every)
            .field("steps", &self.steps)
            .finish_non_exhaustive()
    }
}

impl WorkObserver for ProgressHandler {
    fn work_done(&self, steps: u32) {
        let steps = u64::from(steps);
        let before = self.steps.fetch_add(steps, AtomicOrdering::Relaxed);
        if before / self.every == before.wrapping_add(steps) / self.every {
            return;
        }
        let stop = {
            let mut callback = self.callback.lock().unwrap_or_else(PoisonError::into_inner);
            (*callback)()
        };
        if stop && let Some(state) = self.state.upgrade() {
            cancel(state.running().as_ref());
        }
    }
}

/// One statement that an [`InterruptHandle`] or the progress handler can stop.
///
/// See [`Connection::begin_interruptible`].
#[must_use = "a statement stops being interruptible when this is dropped"]
pub struct InterruptibleStatement<'conn> {
    conn: &'conn Connection,
    state: &'conn InterruptState,
    operation: Cx,
    _binding: OperationCxGuard<'conn>,
}

impl fmt::Debug for InterruptibleStatement<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("InterruptibleStatement")
            .field("operation", &self.operation)
            .finish_non_exhaustive()
    }
}

impl InterruptibleStatement<'_> {
    /// End the statement `sql` with its `result`.
    ///
    /// A statement that was stopped reports [`FrankenError::Interrupt`]. If it
    /// writes and an explicit transaction is open, the whole transaction is
    /// rolled back, as in SQLite. Pass `None` for `sql` when the statement was
    /// only being prepared.
    pub async fn finish<T>(self, sql: Option<&str>, result: Result<T>) -> Result<T> {
        let stopped = matches!(result, Err(FrankenError::Abort | FrankenError::Interrupt))
            && self.operation.cancel_reason() == Some(CancelReason::UserInterrupt);
        let conn = self.conn;
        // The rollback must not run under the context that was stopped.
        drop(self);
        if !stopped {
            return result;
        }
        if conn.in_transaction()
            && sql.is_some_and(|sql| {
                fsqlite_parser::parse_first_statement_with_tail(sql)
                    .ok()
                    .flatten()
                    .is_some_and(|(statement, _)| statement_writes_under_query_only(&statement))
            })
        {
            // As in SQLite, the statement's own error is the one reported.
            let _unasked = conn.unasked();
            if let Err(error) = boxed_future(|| conn.execute("ROLLBACK")).await {
                tracing::warn!(%error, "rolling back an interrupted transaction failed");
            }
        }
        Err(FrankenError::Interrupt)
    }
}

impl Drop for InterruptibleStatement<'_> {
    fn drop(&mut self) {
        *self.state.running() = None;
    }
}

impl Connection {
    fn interrupt_state(&self) -> &Arc<InterruptState> {
        self.interrupts
            .get_or_init(|| Arc::new(InterruptState::default()))
    }

    /// A handle that stops whatever statement this connection is running.
    ///
    /// It reaches the statements that run between
    /// [`Self::begin_interruptible`] and [`InterruptibleStatement::finish`],
    /// which is every statement of the blocking API. A caller of this async
    /// API cancels an operation through its context instead.
    pub fn interrupt_handle(&self) -> InterruptHandle {
        InterruptHandle {
            state: Arc::clone(self.interrupt_state()),
        }
    }

    /// Whether an interrupt has been requested since the last statement began.
    pub fn is_interrupted(&self) -> bool {
        self.interrupts
            .get()
            .is_some_and(|state| state.interrupted.load(AtomicOrdering::Acquire))
    }

    /// Call `handler` about every `num_ops` steps of a running statement and
    /// stop the statement when it returns `true`.
    ///
    /// `None`, or a `num_ops` below one, removes the handler. A step is a
    /// virtual-machine instruction, or a row in the engine's bulk loops. They
    /// are counted from one statement to the next and reported a few thousand
    /// at a time, plus one for each statement that starts, so with a small
    /// `num_ops` the handler is called less often than in SQLite. It may be
    /// called from a worker thread of a parallel query.
    pub fn set_progress_handler(&self, num_ops: i32, handler: Option<ProgressCallback>) {
        let every = u64::try_from(num_ops).unwrap_or(0);
        let handler = handler.filter(|_| every > 0);
        if handler.is_none() && self.interrupts.get().is_none() {
            return;
        }
        let state = self.interrupt_state();
        let handler = handler.map(|callback| {
            Arc::new(ProgressHandler {
                every,
                steps: AtomicU64::new(0),
                callback: Mutex::new(callback),
                state: Arc::downgrade(state),
            })
        });
        let previous = std::mem::replace(&mut *state.progress(), handler);
        // The old handler's destructor is the caller's code: no lock is held.
        drop(previous);
    }

    /// Start a statement that an [`InterruptHandle`] or the progress handler
    /// can stop, until [`InterruptibleStatement::finish`].
    ///
    /// `None` while the connection has neither. The error is
    /// [`FrankenError::Interrupt`], when the progress handler refuses to let
    /// the statement start.
    #[inline]
    pub fn begin_interruptible(&self) -> Result<Option<InterruptibleStatement<'_>>> {
        match self.interrupts.get() {
            None => Ok(None),
            Some(state) => self.begin_interruptible_statement(state).map(Some),
        }
    }

    #[cold]
    fn begin_interruptible_statement<'conn>(
        &'conn self,
        state: &'conn Arc<InterruptState>,
    ) -> Result<InterruptibleStatement<'conn>> {
        let (operation, relay) = self.root_cx.create_child_with_local_cancel_relay();
        {
            let mut running = state.running();
            state.interrupted.store(false, AtomicOrdering::Release);
            *running = Some(relay);
        }
        let statement = InterruptibleStatement {
            conn: self,
            state,
            _binding: self.bind_operation_cx(&operation),
            operation,
        };
        let progress = state.progress().clone();
        if let Some(progress) = progress {
            progress.work_done(1);
            if statement.operation.is_cancel_requested() {
                return Err(FrankenError::Interrupt);
            }
            statement.operation.set_work_observer(progress);
        }
        Ok(statement)
    }
}
