//! Walking one b-tree of a committed snapshot on several threads
//! (bd-w4pr1.13.11).
//!
//! [`split_subtrees`] descends the interior pages of a b-tree until it has an
//! ordered list of disjoint subtrees that together hold every leaf;
//! [`ParallelWalk::run`] hands contiguous runs of those subtrees to threads,
//! each of which walks its subtrees depth-first through a
//! [`SnapshotPageReader`] into one page buffer of its own. Every run produces
//! its own state, and the states come back in key order, so a caller can fold
//! them exactly as a serial scan in key order would have.
//!
//! A walk uses about one thread per [`LEAF_PAGES_PER_THREAD`] leaf pages, up
//! to the workers asked for; a tree too small for two threads is left to the
//! serial path. The threads beyond each statement's own come from one budget
//! for the whole process ([`parallel_helper_budget`]), taken without waiting:
//! a walk gets what is left, and with nothing left the serial path runs.

use std::cell::{Cell, RefCell};
use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Mutex, OnceLock};
use std::thread::ThreadId;

use fsqlite_error::{FrankenError, Result};
use fsqlite_pager::{SnapshotPageBuf, SnapshotPageReader};
use fsqlite_types::limits::BTREE_MAX_DEPTH;
use fsqlite_types::{PageNumber, PageNumberBuildHasher};

use crate::cell::{self, BtreePageHeader};

/// Leaf pages that justify one more thread in a walk.
pub const LEAF_PAGES_PER_THREAD: u64 = 32;

/// Subtrees of one b-tree, in key order, that together hold every leaf once.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BtreeSplit {
    /// Roots of the subtrees, left to right.
    pub subtrees: Vec<PageNumber>,
    /// Cells of the interior pages above the subtrees. For an index b-tree
    /// each is an entry; a table b-tree's are only separators.
    pub cells_above: u64,
    /// Leaf pages of the tree: exact when the subtrees are leaves, otherwise
    /// the subtrees times the children of the first of them (a lower bound
    /// for trees more than one level deeper).
    pub leaf_pages: u64,
}

impl BtreeSplit {
    /// Threads a walk of this tree is worth, at most `workers`, at least 1.
    #[must_use]
    pub fn threads_for(&self, workers: usize) -> usize {
        let by_size =
            usize::try_from(self.leaf_pages / LEAF_PAGES_PER_THREAD).unwrap_or(usize::MAX);
        workers.min(by_size).max(1)
    }
}

/// A leaf page of the tree being walked.
#[derive(Debug, Clone, Copy)]
pub struct LeafPage<'a> {
    /// Its page number.
    pub page_no: PageNumber,
    /// Its bytes, up to the usable size.
    pub bytes: &'a [u8],
    /// Its parsed header.
    pub header: BtreePageHeader,
}

/// Split the b-tree rooted at `root` into at least `min_parts` subtrees when
/// it has that many pages on one level, descending one whole level at a time
/// and never past the leaves.
pub fn split_subtrees(
    reader: &SnapshotPageReader,
    root: PageNumber,
    usable_size: u32,
    min_parts: usize,
) -> Result<BtreeSplit> {
    let mut buf = reader.new_buffer();
    let mut frontier = vec![root];
    // Only the prefix expanded to choose the split is retained here, not the
    // pages subsequently scanned by workers. A repeated child makes these
    // proposed subtrees overlap or leads back to an already expanded page.
    let mut seen = HashSet::<PageNumber, PageNumberBuildHasher>::default();
    seen.insert(root);
    let mut depth = 0_usize;
    let mut cells_above = 0_u64;
    while frontier.len() < min_parts {
        check_walk_depth(depth)?;
        let mut next = Vec::with_capacity(frontier.len().saturating_mul(64));
        for &page_no in &frontier {
            let page = cell::usable_prefix(reader.read_page(page_no, &mut buf)?, usable_size);
            let header = cell::parse_page_header(page, page_no)?;
            if header.page_type.is_leaf() {
                // Every leaf of a b-tree is on the same level.
                let leaf_pages = frontier.len() as u64;
                return Ok(BtreeSplit {
                    subtrees: frontier,
                    cells_above,
                    leaf_pages,
                });
            }
            cells_above += u64::from(header.cell_count);
            push_children(
                page,
                page_no,
                &header,
                reader.db_size(),
                &mut next,
                &mut seen,
            )?;
        }
        frontier = next;
        depth += 1;
    }
    check_walk_depth(depth)?;
    // The frontier may itself be the leaves: its first page says which.
    let first = frontier[0];
    let page = cell::usable_prefix(reader.read_page(first, &mut buf)?, usable_size);
    let header = cell::parse_page_header(page, first)?;
    let per_subtree = if header.page_type.is_leaf() {
        1
    } else {
        u64::from(header.cell_count) + 1
    };
    let leaf_pages = (frontier.len() as u64).saturating_mul(per_subtree);
    Ok(BtreeSplit {
        subtrees: frontier,
        cells_above,
        leaf_pages,
    })
}

/// Bound each split or subtree path by the cursor's SQLite depth limit.
/// Upstream SQLite declares paths beyond `BTCURSOR_MAX_DEPTH` corrupt
/// (src/btreeInt.h); the shared `BTREE_MAX_DEPTH` uses that same limit.
/// Subtree depth starts at its assigned root: this is a traversal safety
/// bound, not a full-tree integrity check across independently assigned roots.
fn check_walk_depth(depth: usize) -> Result<()> {
    if depth >= usize::from(BTREE_MAX_DEPTH) {
        return Err(FrankenError::DatabaseCorrupt {
            detail: format!("snapshot B-tree walk exceeds maximum depth of {BTREE_MAX_DEPTH}"),
        });
    }
    Ok(())
}

/// Append the child pages of interior page `page_no`, left to right.
///
/// `seen` tracks the split prefix, or is cleared for each interior page by
/// the depth-first walker. Neither walk retains every scanned leaf.
fn push_children(
    page: &[u8],
    page_no: PageNumber,
    header: &BtreePageHeader,
    db_size: u32,
    out: &mut Vec<PageNumber>,
    seen: &mut HashSet<PageNumber, PageNumberBuildHasher>,
) -> Result<()> {
    let right = header
        .right_child
        .ok_or_else(|| FrankenError::DatabaseCorrupt {
            detail: format!("interior page {} has no right child", page_no.get()),
        })?;
    let mut push = |child: PageNumber| {
        if child == page_no || child == PageNumber::ONE || child.get() > db_size {
            return Err(FrankenError::DatabaseCorrupt {
                detail: format!(
                    "invalid child page {} of B-tree page {}",
                    child.get(),
                    page_no.get()
                ),
            });
        }
        if !seen.insert(child) {
            return Err(FrankenError::DatabaseCorrupt {
                detail: format!("repeated B-tree child page {}", child.get()),
            });
        }
        out.push(child);
        Ok(())
    };
    let pointers =
        cell::header_offset_for_page(page_no) + usize::from(header.page_type.header_size());
    for idx in 0..usize::from(header.cell_count) {
        let at = pointers + idx * 2;
        let ptr = page
            .get(at..at + 2)
            .map(|b| usize::from(u16::from_be_bytes([b[0], b[1]])))
            .ok_or_else(|| FrankenError::DatabaseCorrupt {
                detail: format!(
                    "cell pointer {idx} of page {} is past the page",
                    page_no.get()
                ),
            })?;
        push(cell::CellRef::read_interior_left_child(page, ptr)?)?;
    }
    push(right)?;
    Ok(())
}

/// Walk the subtree rooted at `root` depth-first, left to right, calling
/// `visit` on each leaf. Returns the number of interior cells passed, or
/// `None` when `visit` or `stop` ended the walk early.
fn walk_subtree(
    reader: &SnapshotPageReader,
    buf: &mut SnapshotPageBuf,
    stack: &mut Vec<(PageNumber, usize)>,
    root: PageNumber,
    usable_size: u32,
    stop: &(dyn Fn() -> bool + Sync),
    visit: &mut dyn FnMut(LeafPage<'_>) -> Result<bool>,
) -> Result<Option<u64>> {
    stack.clear();
    stack.push((root, 0));
    // Pending siblings need only a depth tag. Under depth-first traversal,
    // entries above that depth still describe their common ancestors after
    // returning from the previous sibling. This bounds cycle state by depth,
    // independently of the number of leaves in the database.
    let mut ancestors = [PageNumber::ONE; BTREE_MAX_DEPTH as usize];
    let mut interior_cells = 0_u64;
    let mut children = Vec::new();
    let mut seen_children = HashSet::<PageNumber, PageNumberBuildHasher>::default();
    while let Some((page_no, depth)) = stack.pop() {
        if stop() {
            return Ok(None);
        }
        check_walk_depth(depth)?;
        if ancestors[..depth].contains(&page_no) {
            return Err(FrankenError::DatabaseCorrupt {
                detail: format!("cycle in snapshot B-tree at page {}", page_no.get()),
            });
        }
        ancestors[depth] = page_no;
        let page = cell::usable_prefix(reader.read_page(page_no, buf)?, usable_size);
        let header = cell::parse_page_header(page, page_no)?;
        if header.page_type.is_leaf() {
            if !visit(LeafPage {
                page_no,
                bytes: page,
                header,
            })? {
                return Ok(None);
            }
            continue;
        }
        interior_cells += u64::from(header.cell_count);
        children.clear();
        seen_children.clear();
        push_children(
            page,
            page_no,
            &header,
            reader.db_size(),
            &mut children,
            &mut seen_children,
        )?;
        stack.extend(children.iter().rev().map(|&child| (child, depth + 1)));
    }
    Ok(Some(interior_cells))
}

/// How a [`ParallelWalk::run`] ended.
#[derive(Debug)]
pub enum WalkOutcome<S> {
    /// Every subtree was walked. One state per run of subtrees, in key order,
    /// each with the interior cells its subtrees held.
    Done(Vec<(S, u64)>),
    /// A visitor declined or `stop` asked to stop; the states are dropped.
    Stopped,
    /// The walk did not start: one thread is all it could have had. The
    /// caller runs its serial path.
    Serial(SerialReason),
}

/// Why a walk left its tree to the serial path.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SerialReason {
    /// Too few leaf pages for a second thread.
    SmallTree,
    /// The process's helper budget had no thread left.
    BudgetExhausted,
}

/// What the last [`ParallelWalk::run`] on a thread did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WalkRecord {
    /// It walked on `workers` threads (the caller's included) granted from
    /// the budget, of which `threads` walked at least one run.
    Ran { workers: usize, threads: usize },
    /// It left the tree to the serial path.
    Serial(SerialReason),
}

/// Detailed execution telemetry captured for the last [`ParallelWalk::run`]
/// that executed in parallel on the current thread (bd-dwjnq.7 / bd-dwjnq.8).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WalkTelemetry {
    /// Total workers granted (caller thread + auxiliary helpers).
    pub workers_granted: usize,
    /// Auxiliary helper threads granted beyond the caller thread.
    pub auxiliary_granted: usize,
    /// OS thread identity of the caller that initiated the walk.
    pub caller_thread_id: ThreadId,
    /// Distinct OS thread identities that processed at least one subtree run.
    pub worker_thread_ids: Vec<ThreadId>,
    /// Peak number of threads simultaneously walking subtrees during this walk.
    pub peak_simultaneous_workers: usize,
    /// Peak number of auxiliary (non-caller) threads simultaneously walking
    /// subtrees during this walk.
    pub peak_simultaneous_auxiliary: usize,
    /// Whether the walk observed `stop()` and exited early before completing
    /// every subtree run.
    pub cancelled: bool,
}

impl WalkTelemetry {
    /// Distinct OS thread identities of auxiliary (non-caller) workers that
    /// processed at least one subtree run during this walk.
    #[must_use]
    pub fn auxiliary_thread_ids(&self) -> Vec<ThreadId> {
        self.worker_thread_ids
            .iter()
            .copied()
            .filter(|&id| id != self.caller_thread_id)
            .collect()
    }
}

/// Threads walking one split b-tree.
pub struct ParallelWalk<'a> {
    /// Pages of the snapshot.
    pub reader: &'a SnapshotPageReader,
    /// Usable bytes of each page.
    pub usable_size: u32,
    /// Threads to use at most, the calling thread included.
    pub workers: usize,
    /// Polled before every page; `true` stops every thread.
    pub stop: &'a (dyn Fn() -> bool + Sync),
}

thread_local! {
    static LAST_WALK: Cell<Option<WalkRecord>> = const { Cell::new(None) };
    static LAST_WALK_TELEMETRY: RefCell<Option<WalkTelemetry>> = const { RefCell::new(None) };
}

/// What the last [`ParallelWalk::run`] on this thread did, taken (so a
/// second call is `None`). `None` when no walk was attempted.
#[must_use]
pub fn take_last_parallel_walk() -> Option<WalkRecord> {
    LAST_WALK.with(Cell::take)
}

/// Detailed telemetry from the last parallel [`ParallelWalk::run`] on this
/// thread, taken (so a second call is `None`). `None` when no walk ran in
/// parallel (including serial fallback).
#[must_use]
pub fn take_last_parallel_walk_telemetry() -> Option<WalkTelemetry> {
    LAST_WALK_TELEMETRY.with(|slot| slot.borrow_mut().take())
}

fn record_walk(record: WalkRecord) {
    LAST_WALK.with(|last| last.set(Some(record)));
    if matches!(record, WalkRecord::Serial(_)) {
        LAST_WALK_TELEMETRY.with(|slot| {
            *slot.borrow_mut() = None;
        });
    }
}

fn record_walk_telemetry(telemetry: WalkTelemetry) {
    LAST_WALK_TELEMETRY.with(|slot| {
        *slot.borrow_mut() = Some(telemetry);
    });
}

/// Helper threads (beyond each walking statement's own) the process runs for
/// walks at once: the machine's available parallelism.
#[must_use]
pub fn parallel_helper_budget() -> usize {
    static BUDGET: OnceLock<usize> = OnceLock::new();
    *BUDGET.get_or_init(|| std::thread::available_parallelism().map_or(1, usize::from))
}

static HELPERS_IN_USE: AtomicUsize = AtomicUsize::new(0);
static HELPERS_HIGH_WATER: AtomicUsize = AtomicUsize::new(0);

/// Helper threads currently granted across the process.
#[must_use]
pub fn parallel_helpers_in_use() -> usize {
    HELPERS_IN_USE.load(Ordering::Acquire)
}

/// The most helper threads granted at once since the process started.
#[must_use]
pub fn parallel_helpers_high_water() -> usize {
    HELPERS_HIGH_WATER.load(Ordering::Relaxed)
}

/// Helper threads taken from the budget; returned when dropped.
struct HelperGrant(usize);

impl HelperGrant {
    /// Up to `want` helpers, as many as the budget has left, without waiting.
    fn take(want: usize) -> Self {
        let budget = parallel_helper_budget();
        let mut in_use = HELPERS_IN_USE.load(Ordering::Relaxed);
        loop {
            let grant = want.min(budget.saturating_sub(in_use));
            if grant == 0 {
                return Self(0);
            }
            match HELPERS_IN_USE.compare_exchange_weak(
                in_use,
                in_use + grant,
                Ordering::AcqRel,
                Ordering::Relaxed,
            ) {
                Ok(_) => {
                    HELPERS_HIGH_WATER.fetch_max(in_use + grant, Ordering::Relaxed);
                    return Self(grant);
                }
                Err(now) => in_use = now,
            }
        }
    }
}

impl Drop for HelperGrant {
    fn drop(&mut self) {
        if self.0 > 0 {
            HELPERS_IN_USE.fetch_sub(self.0, Ordering::AcqRel);
        }
    }
}

impl ParallelWalk<'_> {
    /// Walk every subtree of `split` on the threads its size is worth (at
    /// most `workers`) that the process budget grants, or return
    /// [`WalkOutcome::Serial`] when that is one thread. Runs of consecutive
    /// subtrees are taken by threads in order of an atomic counter; each run
    /// starts a fresh state from `new_state`, and `visit` sees the run's
    /// leaves in key order with that state and the thread's own scratch from
    /// `new_scratch`. `visit` returns `Ok(false)` to decline the whole walk.
    pub fn run<W, S, NW, NS, V>(
        &self,
        split: &BtreeSplit,
        new_scratch: NW,
        new_state: NS,
        visit: V,
    ) -> Result<WalkOutcome<S>>
    where
        S: Send,
        NW: Fn() -> W + Sync,
        NS: Fn() -> S + Sync,
        V: Fn(&mut W, &mut S, LeafPage<'_>) -> Result<bool> + Sync,
    {
        self.run_finishing(split, new_scratch, new_state, visit, |_, _| Ok(()))
    }

    /// [`Self::run`], then `finish` on each run's state once its last leaf
    /// is visited, on the thread that walked it (a run's rows sorted there
    /// are sorted in parallel). An error from `finish` fails the walk as an
    /// error from `visit` does.
    pub fn run_finishing<W, S, NW, NS, V, F>(
        &self,
        split: &BtreeSplit,
        new_scratch: NW,
        new_state: NS,
        visit: V,
        finish: F,
    ) -> Result<WalkOutcome<S>>
    where
        S: Send,
        NW: Fn() -> W + Sync,
        NS: Fn() -> S + Sync,
        V: Fn(&mut W, &mut S, LeafPage<'_>) -> Result<bool> + Sync,
        F: Fn(&mut W, &mut S) -> Result<()> + Sync,
    {
        let wanted = split.threads_for(self.workers.max(1));
        if wanted <= 1 {
            record_walk(WalkRecord::Serial(SerialReason::SmallTree));
            return Ok(WalkOutcome::Serial(SerialReason::SmallTree));
        }
        let helpers = HelperGrant::take(wanted - 1);
        if helpers.0 == 0 {
            record_walk(WalkRecord::Serial(SerialReason::BudgetExhausted));
            return Ok(WalkOutcome::Serial(SerialReason::BudgetExhausted));
        }
        let workers = helpers.0 + 1;
        let auxiliary_granted = helpers.0;
        let caller_thread_id = std::thread::current().id();
        let subtrees = &split.subtrees;
        let runs = subtrees.len().min(workers.saturating_mul(8)).max(1);
        let next_run = AtomicUsize::new(0);
        let halt = AtomicBool::new(false);
        let stopped_by_cancel = AtomicBool::new(false);
        let finished: Mutex<Vec<(usize, S, u64)>> = Mutex::new(Vec::with_capacity(runs));
        let first_error: Mutex<Option<FrankenError>> = Mutex::new(None);
        let threads_used = AtomicUsize::new(0);
        let active_workers = AtomicUsize::new(0);
        let peak_workers = AtomicUsize::new(0);
        let active_aux = AtomicUsize::new(0);
        let peak_aux = AtomicUsize::new(0);
        let seen_ids: Mutex<Vec<ThreadId>> = Mutex::new(Vec::with_capacity(workers));
        let stop = || {
            if halt.load(Ordering::Relaxed) {
                return true;
            }
            if (self.stop)() {
                stopped_by_cancel.store(true, Ordering::Relaxed);
                halt.store(true, Ordering::Relaxed);
                return true;
            }
            false
        };

        struct ActiveGuard<'b> {
            workers: &'b AtomicUsize,
            aux: Option<&'b AtomicUsize>,
        }
        impl Drop for ActiveGuard<'_> {
            fn drop(&mut self) {
                self.workers.fetch_sub(1, Ordering::AcqRel);
                if let Some(aux) = self.aux {
                    aux.fetch_sub(1, Ordering::AcqRel);
                }
            }
        }

        let work = || {
            let this_id = std::thread::current().id();
            let is_aux = this_id != caller_thread_id;
            let mut scratch = new_scratch();
            let mut buf = self.reader.new_buffer();
            let mut stack = Vec::new();
            let mut used = false;
            loop {
                if stop() {
                    break;
                }
                let run = next_run.fetch_add(1, Ordering::Relaxed);
                if run >= runs {
                    break;
                }
                used = true;
                let now_workers = active_workers.fetch_add(1, Ordering::AcqRel) + 1;
                peak_workers.fetch_max(now_workers, Ordering::Relaxed);
                let aux_counter = if is_aux {
                    let now_aux = active_aux.fetch_add(1, Ordering::AcqRel) + 1;
                    peak_aux.fetch_max(now_aux, Ordering::Relaxed);
                    Some(&active_aux)
                } else {
                    None
                };
                let _guard = ActiveGuard {
                    workers: &active_workers,
                    aux: aux_counter,
                };
                let begin = run * subtrees.len() / runs;
                let end = (run + 1) * subtrees.len() / runs;
                let mut state = new_state();
                let mut interior = 0_u64;
                let mut completed = true;
                for &root in &subtrees[begin..end] {
                    let walked = walk_subtree(
                        self.reader,
                        &mut buf,
                        &mut stack,
                        root,
                        self.usable_size,
                        &stop,
                        &mut |leaf| visit(&mut scratch, &mut state, leaf),
                    );
                    match walked {
                        Ok(Some(cells)) => interior += cells,
                        Ok(None) => {
                            completed = false;
                            break;
                        }
                        Err(error) => {
                            first_error
                                .lock()
                                .unwrap_or_else(std::sync::PoisonError::into_inner)
                                .get_or_insert(error);
                            completed = false;
                            break;
                        }
                    }
                }
                if completed && let Err(error) = finish(&mut scratch, &mut state) {
                    first_error
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .get_or_insert(error);
                    completed = false;
                }
                if !completed {
                    halt.store(true, Ordering::Relaxed);
                    break;
                }
                finished
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .push((run, state, interior));
            }
            if used {
                threads_used.fetch_add(1, Ordering::Relaxed);
                seen_ids
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .push(this_id);
            }
        };

        std::thread::scope(|scope| {
            for _ in 1..workers.min(runs) {
                // A thread the system refuses leaves its share to the others.
                if std::thread::Builder::new()
                    .name("fsqlite-scan".to_owned())
                    .spawn_scoped(scope, work)
                    .is_err()
                {
                    break;
                }
            }
            work();
        });
        drop(helpers);

        let worker_thread_ids = seen_ids
            .into_inner()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        record_walk(WalkRecord::Ran {
            workers,
            threads: threads_used.load(Ordering::Relaxed),
        });
        record_walk_telemetry(WalkTelemetry {
            workers_granted: workers,
            auxiliary_granted,
            caller_thread_id,
            worker_thread_ids,
            peak_simultaneous_workers: peak_workers.load(Ordering::Relaxed),
            peak_simultaneous_auxiliary: peak_aux.load(Ordering::Relaxed),
            cancelled: stopped_by_cancel.load(Ordering::Relaxed),
        });
        if let Some(error) = first_error
            .into_inner()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
        {
            return Err(error);
        }
        if halt.load(Ordering::Relaxed) {
            return Ok(WalkOutcome::Stopped);
        }
        let mut finished = finished
            .into_inner()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if finished.len() != runs {
            return Ok(WalkOutcome::Stopped);
        }
        finished.sort_unstable_by_key(|(run, _, _)| *run);
        Ok(WalkOutcome::Done(
            finished
                .into_iter()
                .map(|(_, state, interior)| (state, interior))
                .collect(),
        ))
    }
}

/// Run `task` for every part `0..parts`; the results come back in part order.
///
/// The parts run on this thread and on as many helper threads (at most
/// `parts - 1`) as the process's helper budget has left, taken without
/// waiting; with none left, every part runs on this thread.
pub fn run_parts<T, F>(parts: usize, task: F) -> Vec<T>
where
    T: Send,
    F: Fn(usize) -> T + Sync,
{
    if parts <= 1 {
        return (0..parts).map(task).collect();
    }
    let helpers = HelperGrant::take(parts - 1);
    let next = AtomicUsize::new(0);
    let done: Mutex<Vec<(usize, T)>> = Mutex::new(Vec::with_capacity(parts));
    let work = || {
        loop {
            let part = next.fetch_add(1, Ordering::Relaxed);
            if part >= parts {
                break;
            }
            let result = task(part);
            done.lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .push((part, result));
        }
    };
    std::thread::scope(|scope| {
        for _ in 0..helpers.0 {
            // A thread the system refuses leaves its parts to the others.
            if std::thread::Builder::new()
                .name("fsqlite-parts".to_owned())
                .spawn_scoped(scope, work)
                .is_err()
            {
                break;
            }
        }
        work();
    });
    drop(helpers);
    let mut done = done
        .into_inner()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    done.sort_unstable_by_key(|(part, _)| *part);
    done.into_iter().map(|(_, result)| result).collect()
}

/// Entries of the b-tree rooted at `root`, counted on up to `workers` threads.
///
/// The rows of a table b-tree, the keys of an index b-tree (its interior
/// cells included). `Ok(None)` when `stop` stopped the count or the walk left
/// the tree to the serial path ([`WalkOutcome::Serial`]).
pub fn count_entries_parallel(
    reader: &SnapshotPageReader,
    root: PageNumber,
    usable_size: u32,
    workers: usize,
    stop: &(dyn Fn() -> bool + Sync),
) -> Result<Option<i64>> {
    let split = split_subtrees(reader, root, usable_size, workers.saturating_mul(4))?;
    let is_index = {
        let mut buf = reader.new_buffer();
        let page = cell::usable_prefix(reader.read_page(root, &mut buf)?, usable_size);
        cell::parse_page_header(page, root)?.page_type.is_index()
    };
    let walk = ParallelWalk {
        reader,
        usable_size,
        workers,
        stop,
    };
    let outcome = walk.run(
        &split,
        || (),
        || 0_u64,
        |(), count, leaf| {
            *count += u64::from(leaf.header.cell_count);
            Ok(true)
        },
    )?;
    let WalkOutcome::Done(runs) = outcome else {
        return Ok(None);
    };
    let mut total = runs.iter().map(|(leaves, _)| *leaves).sum::<u64>();
    if is_index {
        total += split.cells_above + runs.iter().map(|(_, interior)| *interior).sum::<u64>();
    }
    Ok(Some(i64::try_from(total).unwrap_or(i64::MAX)))
}

/// Leaf pages from which [`count_entries_on_this_thread`] walks a tree.
///
/// The size at which a walk is worth a second thread. A smaller tree stays on
/// the cursor path, whose pages the shared page cache keeps between
/// statements; a snapshot walk reads every page from the file again.
pub const SNAPSHOT_COUNT_MIN_LEAF_PAGES: u64 = 2 * LEAF_PAGES_PER_THREAD;

/// What the last [`count_entries_on_this_thread`] on a thread counted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SnapshotCountRecord {
    /// The split's estimate of the tree's leaf pages.
    pub leaf_pages: u64,
    /// Leaf pages the walk counted.
    pub leaves_walked: u64,
    /// Whether it gave a count (`false`: `stop` ended it).
    pub counted: bool,
}

thread_local! {
    static LAST_SNAPSHOT_COUNT: Cell<Option<SnapshotCountRecord>> = const { Cell::new(None) };
}

/// Take what the last [`count_entries_on_this_thread`] on this thread walked.
///
/// Leaves `None` (bd-read-miss-path-cost-w8msq). A tree it left to the cursor
/// path records nothing.
pub fn take_last_snapshot_count() -> Option<SnapshotCountRecord> {
    LAST_SNAPSHOT_COUNT.with(Cell::take)
}

/// Entries of the b-tree rooted at `root`, counted on the calling thread alone.
///
/// They are counted as [`count_entries_parallel`] counts them: the count of a
/// statement allowed one thread (bd-read-miss-path-cost-w8msq). It reads each
/// page into one reused buffer, where the cursor path takes it through the
/// transaction, the page cache and the VFS, at several times the cost.
///
/// `Ok(None)` when the tree has fewer than [`SNAPSHOT_COUNT_MIN_LEAF_PAGES`]
/// leaf pages, or when `stop` ended the walk; the caller then runs its cursor
/// count. It asks for no thread and records no [`ParallelWalk::run`].
pub fn count_entries_on_this_thread(
    reader: &SnapshotPageReader,
    root: PageNumber,
    usable_size: u32,
    stop: &(dyn Fn() -> bool + Sync),
) -> Result<Option<i64>> {
    // A database of fewer pages holds no such tree: leave it without a read.
    if u64::from(reader.db_size()) < SNAPSHOT_COUNT_MIN_LEAF_PAGES {
        return Ok(None);
    }
    let split = split_subtrees(reader, root, usable_size, 2)?;
    if split.leaf_pages < SNAPSHOT_COUNT_MIN_LEAF_PAGES {
        return Ok(None);
    }
    let mut buf = reader.new_buffer();
    let is_index = {
        let page = cell::usable_prefix(reader.read_page(root, &mut buf)?, usable_size);
        cell::parse_page_header(page, root)?.page_type.is_index()
    };
    let mut stack = Vec::new();
    let mut leaf_cells = 0_u64;
    let mut interior_cells = 0_u64;
    let mut leaves_walked = 0_u64;
    let mut counted = true;
    for &subtree in &split.subtrees {
        let walked = walk_subtree(
            reader,
            &mut buf,
            &mut stack,
            subtree,
            usable_size,
            stop,
            &mut |leaf| {
                leaf_cells += u64::from(leaf.header.cell_count);
                leaves_walked += 1;
                Ok(true)
            },
        )?;
        match walked {
            Some(cells) => interior_cells += cells,
            None => {
                counted = false;
                break;
            }
        }
    }
    LAST_SNAPSHOT_COUNT.with(|last| {
        last.set(Some(SnapshotCountRecord {
            leaf_pages: split.leaf_pages,
            leaves_walked,
            counted,
        }));
    });
    if !counted {
        return Ok(None);
    }
    let mut total = leaf_cells;
    if is_index {
        total += split.cells_above + interior_cells;
    }
    Ok(Some(i64::try_from(total).unwrap_or(i64::MAX)))
}

/// What the last [`walk_leaves_on_this_thread`] on a thread walked.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OrderedWalkRecord {
    /// Leaf pages `visit` was given.
    pub leaves_walked: u64,
    /// Whether every leaf was visited (`false`: `visit` or `stop` ended it).
    pub completed: bool,
}

thread_local! {
    static LAST_ORDERED_WALK: Cell<Option<OrderedWalkRecord>> = const { Cell::new(None) };
}

/// Take what the last [`walk_leaves_on_this_thread`] on this thread walked,
/// leaving `None` (bd-f5922).
pub fn take_last_ordered_walk() -> Option<OrderedWalkRecord> {
    LAST_ORDERED_WALK.with(Cell::take)
}

/// Visit every leaf of the b-tree rooted at `root` in key order on the
/// calling thread (bd-f5922).
///
/// For a fold whose result depends on the order of its rows, such as a float
/// sum, which a [`ParallelWalk`] would split into runs. Each page is read into
/// one reused buffer, as [`ParallelWalk`]'s threads read theirs. `Ok(false)`
/// when `visit` declined or `stop` ended the walk.
pub fn walk_leaves_on_this_thread(
    reader: &SnapshotPageReader,
    root: PageNumber,
    usable_size: u32,
    stop: &(dyn Fn() -> bool + Sync),
    visit: &mut dyn FnMut(LeafPage<'_>) -> Result<bool>,
) -> Result<bool> {
    let mut buf = reader.new_buffer();
    let mut stack = Vec::new();
    let mut leaves_walked = 0_u64;
    let walked = walk_subtree(
        reader,
        &mut buf,
        &mut stack,
        root,
        usable_size,
        stop,
        &mut |leaf| {
            leaves_walked += 1;
            visit(leaf)
        },
    );
    let completed = matches!(walked, Ok(Some(_)));
    LAST_ORDERED_WALK.with(|last| {
        last.set(Some(OrderedWalkRecord {
            leaves_walked,
            completed,
        }));
    });
    walked.map(|walked| walked.is_some())
}

#[cfg(test)]
mod tests {
    use super::*;

    const TEST_PAGE_SIZE: usize = 512;

    fn snapshot_fixture(pages: &[Vec<u8>]) -> SnapshotPageReader {
        use std::io::Write;
        use std::sync::Arc;

        let mut file = tempfile::tempfile().expect("snapshot fixture");
        // Fixtures start at page 2 so page 1's database header does not share
        // the B-tree header offset used by the pages under test.
        file.write_all(&[0; TEST_PAGE_SIZE]).expect("header page");
        for page in pages {
            assert_eq!(page.len(), TEST_PAGE_SIZE);
            file.write_all(page).expect("B-tree fixture page");
        }
        SnapshotPageReader::new(
            Arc::new(file),
            None,
            TEST_PAGE_SIZE,
            u32::try_from(pages.len() + 1).unwrap(),
        )
    }

    fn interior_fixture(children: &[u32], separators: &[u8]) -> Vec<u8> {
        use crate::cell::BtreePageType;

        assert_eq!(children.len(), separators.len() + 1);
        let mut page = vec![0; TEST_PAGE_SIZE];
        for (idx, (&child, &rowid)) in children.iter().zip(separators).enumerate() {
            let at = TEST_PAGE_SIZE - (idx + 1) * 5;
            page[at..at + 4].copy_from_slice(&child.to_be_bytes());
            page[at + 4] = rowid;
            let ptr = 12 + idx * 2;
            page[ptr..ptr + 2].copy_from_slice(&u16::try_from(at).unwrap().to_be_bytes());
        }
        BtreePageHeader {
            page_type: BtreePageType::InteriorTable,
            first_freeblock: 0,
            cell_count: u16::try_from(separators.len()).unwrap(),
            cell_content_offset: u32::try_from(TEST_PAGE_SIZE - separators.len() * 5).unwrap(),
            fragmented_free_bytes: 0,
            right_child: PageNumber::new(*children.last().unwrap()),
        }
        .write(&mut page, 0);
        page
    }

    fn leaf_fixture(rowid: u8) -> Vec<u8> {
        use crate::cell::BtreePageType;

        let mut page = vec![0; TEST_PAGE_SIZE];
        // A complete table-leaf cell: two-byte record, one-byte rowid, and
        // the record header for one NULL column.
        let at = TEST_PAGE_SIZE - 4;
        page[at..].copy_from_slice(&[2, rowid, 2, 0]);
        page[8..10].copy_from_slice(&u16::try_from(at).unwrap().to_be_bytes());
        BtreePageHeader {
            page_type: BtreePageType::LeafTable,
            first_freeblock: 0,
            cell_count: 1,
            cell_content_offset: u32::try_from(at).unwrap(),
            fragmented_free_bytes: 0,
            right_child: None,
        }
        .write(&mut page, 0);
        page
    }

    fn split_with_deadline(reader: SnapshotPageReader, min_parts: usize) -> Result<BtreeSplit> {
        let (tx, rx) = std::sync::mpsc::channel();
        let worker = std::thread::spawn(move || {
            let result = split_subtrees(
                &reader,
                PageNumber::new(2).unwrap(),
                u32::try_from(TEST_PAGE_SIZE).unwrap(),
                min_parts,
            );
            let _ = tx.send(result);
        });
        let result = rx
            .recv_timeout(std::time::Duration::from_secs(5))
            .expect("a corrupt snapshot split must terminate");
        worker.join().expect("split worker");
        result
    }

    fn assert_corrupt_walk(reader: &SnapshotPageReader) {
        let checks = AtomicUsize::new(0);
        let mut buf = reader.new_buffer();
        let mut stack = Vec::new();
        let result = walk_subtree(
            reader,
            &mut buf,
            &mut stack,
            PageNumber::new(2).unwrap(),
            u32::try_from(TEST_PAGE_SIZE).unwrap(),
            // A regressed implementation must fail the assertion, rather
            // than leave this corruption regression spinning indefinitely.
            &|| checks.fetch_add(1, Ordering::Relaxed) >= 64,
            &mut |_| Ok(true),
        );
        assert!(
            matches!(result, Err(FrankenError::DatabaseCorrupt { .. })),
            "corrupt topology must be refused before the cancellation budget: {result:?}"
        );
    }

    #[test]
    fn snapshot_split_and_walk_refuse_self_multi_page_and_branching_cycles() {
        let fixtures = [
            vec![interior_fixture(&[2], &[])],
            vec![interior_fixture(&[3], &[]), interior_fixture(&[2], &[])],
            vec![
                interior_fixture(&[3, 4], &[1]),
                interior_fixture(&[2, 5], &[1]),
                leaf_fixture(2),
                leaf_fixture(1),
            ],
        ];
        for pages in fixtures {
            let reader = snapshot_fixture(&pages);
            assert_corrupt_walk(&reader);
            assert!(matches!(
                split_with_deadline(reader, 4),
                Err(FrankenError::DatabaseCorrupt { .. })
            ));
        }
    }

    #[test]
    fn snapshot_child_edges_refuse_duplicates_header_page_and_out_of_range_pages() {
        for children in [[3, 3], [1, 3], [4, 3]] {
            let reader = snapshot_fixture(&[interior_fixture(&children, &[1]), leaf_fixture(2)]);
            assert_corrupt_walk(&reader);
            assert!(matches!(
                split_with_deadline(reader, 2),
                Err(FrankenError::DatabaseCorrupt { .. })
            ));
        }

        // Two different expanded parents may not hand the same subtree to
        // the workers, even though each parent has only one child.
        let reader = snapshot_fixture(&[
            interior_fixture(&[3, 4], &[1]),
            interior_fixture(&[5], &[]),
            interior_fixture(&[5], &[]),
            leaf_fixture(1),
        ]);
        assert!(matches!(
            split_with_deadline(reader, 3),
            Err(FrankenError::DatabaseCorrupt { .. })
        ));
    }

    #[test]
    fn snapshot_walk_preserves_order_and_sibling_ancestry_on_a_deeper_tree() {
        // An uneven fanout, with all leaves at the same depth.
        let reader = snapshot_fixture(&[
            interior_fixture(&[3, 4], &[3]),
            interior_fixture(&[5, 6, 7], &[1, 2]),
            interior_fixture(&[8, 9], &[4]),
            leaf_fixture(1),
            leaf_fixture(2),
            leaf_fixture(3),
            leaf_fixture(4),
            leaf_fixture(5),
        ]);
        let root = PageNumber::new(2).unwrap();
        let split = split_subtrees(&reader, root, 512, 3).unwrap();
        assert_eq!(
            split
                .subtrees
                .iter()
                .map(|page| page.get())
                .collect::<Vec<_>>(),
            vec![5, 6, 7, 8, 9]
        );
        assert_eq!(split.cells_above, 4);
        assert_eq!(split.leaf_pages, 5);

        let mut buf = reader.new_buffer();
        let mut stack = Vec::new();
        let mut leaves = Vec::new();
        let count = walk_subtree(
            &reader,
            &mut buf,
            &mut stack,
            root,
            512,
            &|| false,
            &mut |leaf| {
                leaves.push(leaf.page_no.get());
                Ok(true)
            },
        )
        .unwrap();
        assert_eq!(count, Some(4));
        assert_eq!(leaves, vec![5, 6, 7, 8, 9]);

        // Reuse the pending-page buffer across independently assigned roots.
        leaves.clear();
        for subtree in [3, 4] {
            assert!(
                walk_subtree(
                    &reader,
                    &mut buf,
                    &mut stack,
                    PageNumber::new(subtree).unwrap(),
                    512,
                    &|| false,
                    &mut |leaf| {
                        leaves.push(leaf.page_no.get());
                        Ok(true)
                    },
                )
                .unwrap()
                .is_some()
            );
        }
        assert_eq!(leaves, vec![5, 6, 7, 8, 9]);
    }

    #[test]
    fn snapshot_single_child_chains_progress_and_obey_the_cursor_depth_limit() {
        for levels in [
            1,
            usize::from(BTREE_MAX_DEPTH),
            usize::from(BTREE_MAX_DEPTH) + 1,
        ] {
            let mut pages = Vec::new();
            for level in 0..levels - 1 {
                pages.push(interior_fixture(&[u32::try_from(level + 3).unwrap()], &[]));
            }
            pages.push(leaf_fixture(1));
            let reader = snapshot_fixture(&pages);
            if levels > usize::from(BTREE_MAX_DEPTH) {
                assert_corrupt_walk(&reader);
                assert!(matches!(
                    split_with_deadline(reader, 2),
                    Err(FrankenError::DatabaseCorrupt { .. })
                ));
                continue;
            }
            let expected_leaf = u32::try_from(levels + 1).unwrap();
            let split = split_subtrees(&reader, PageNumber::new(2).unwrap(), 512, 2).unwrap();
            assert_eq!(
                split.subtrees,
                vec![PageNumber::new(expected_leaf).unwrap()]
            );
            let mut leaves = Vec::new();
            assert_eq!(
                walk_subtree(
                    &reader,
                    &mut reader.new_buffer(),
                    &mut Vec::new(),
                    PageNumber::new(2).unwrap(),
                    512,
                    &|| false,
                    &mut |leaf| {
                        leaves.push(leaf.page_no.get());
                        Ok(true)
                    },
                )
                .unwrap(),
                Some(0)
            );
            assert_eq!(leaves, vec![expected_leaf]);
        }
    }

    #[test]
    fn snapshot_split_checks_depth_when_the_last_expansion_reaches_the_target() {
        let mut pages = Vec::new();
        for level in 0..usize::from(BTREE_MAX_DEPTH) - 1 {
            pages.push(interior_fixture(&[u32::try_from(level + 3).unwrap()], &[]));
        }
        let left = u32::from(BTREE_MAX_DEPTH) + 2;
        pages.push(interior_fixture(&[left, left + 1], &[1]));
        pages.push(leaf_fixture(1));
        pages.push(leaf_fixture(2));
        assert!(matches!(
            split_with_deadline(snapshot_fixture(&pages), 2),
            Err(FrankenError::DatabaseCorrupt { .. })
        ));
    }

    #[test]
    fn snapshot_walk_still_honors_cancellation_and_visitor_stop() {
        let reader = snapshot_fixture(&[leaf_fixture(1)]);
        let root = PageNumber::new(2).unwrap();
        let mut buf = reader.new_buffer();
        let mut stack = Vec::new();
        assert_eq!(
            walk_subtree(
                &reader,
                &mut buf,
                &mut stack,
                root,
                512,
                &|| true,
                &mut |_| panic!("cancelled walk must not visit"),
            )
            .unwrap(),
            None
        );
        assert_eq!(
            walk_subtree(
                &reader,
                &mut buf,
                &mut stack,
                root,
                512,
                &|| false,
                &mut |_| Ok(false),
            )
            .unwrap(),
            None
        );
    }

    #[test]
    fn test_bd_dwjnq_7_walk_telemetry_filters_caller_and_drains_helper_grants() {
        let caller = std::thread::current().id();
        let aux = std::thread::spawn(|| std::thread::current().id())
            .join()
            .expect("spawn helper thread for id");
        assert_ne!(caller, aux);

        let telemetry = WalkTelemetry {
            workers_granted: 2,
            auxiliary_granted: 1,
            caller_thread_id: caller,
            worker_thread_ids: vec![caller, aux],
            peak_simultaneous_workers: 2,
            peak_simultaneous_auxiliary: 1,
            cancelled: false,
        };
        assert_eq!(telemetry.auxiliary_thread_ids(), vec![aux]);

        record_walk_telemetry(telemetry.clone());
        assert_eq!(take_last_parallel_walk_telemetry(), Some(telemetry));
        assert_eq!(take_last_parallel_walk_telemetry(), None);

        // Recording a Serial fallback must clear any previous parallel telemetry.
        record_walk_telemetry(WalkTelemetry {
            workers_granted: 2,
            auxiliary_granted: 1,
            caller_thread_id: caller,
            worker_thread_ids: vec![caller, aux],
            peak_simultaneous_workers: 2,
            peak_simultaneous_auxiliary: 1,
            cancelled: false,
        });
        record_walk(WalkRecord::Serial(SerialReason::SmallTree));
        assert_eq!(
            take_last_parallel_walk(),
            Some(WalkRecord::Serial(SerialReason::SmallTree))
        );
        assert_eq!(take_last_parallel_walk_telemetry(), None);

        // HelperGrant RAII acquisition and drain.
        let before = parallel_helpers_in_use();
        let grant = HelperGrant::take(1);
        assert_eq!(grant.0, 1.min(parallel_helper_budget()));
        assert_eq!(parallel_helpers_in_use(), before + grant.0);
        drop(grant);
        assert_eq!(parallel_helpers_in_use(), before);
    }

    /// bd-w4pr1.13.11.4: `run_parts` runs every part exactly once, returns
    /// the results in part order whichever thread ran each, and gives its
    /// helpers back.
    #[test]
    fn run_parts_runs_each_part_once_and_keeps_part_order() {
        // The order check bites only when helpers ran parts (later parts
        // finish first): sibling tests can hold the budget, so try until a
        // round had helpers.
        let mut saw_helpers = false;
        for _ in 0..50 {
            for parts in [0_usize, 1, 2, 7, 64] {
                let runs: Vec<AtomicUsize> = (0..parts).map(|_| AtomicUsize::new(0)).collect();
                let results = run_parts(parts, |part| {
                    runs[part].fetch_add(1, Ordering::Relaxed);
                    std::thread::sleep(std::time::Duration::from_micros(
                        u64::try_from((parts - part) * 50).unwrap(),
                    ));
                    (part, std::thread::current().id())
                });
                let order: Vec<usize> = results.iter().map(|(part, _)| *part).collect();
                assert_eq!(order, (0..parts).collect::<Vec<_>>(), "{parts} parts");
                assert!(runs.iter().all(|count| count.load(Ordering::Relaxed) == 1));
                let threads: std::collections::HashSet<_> =
                    results.iter().map(|(_, id)| *id).collect();
                saw_helpers |= threads.len() > 1;
            }
            if saw_helpers {
                break;
            }
        }
        assert!(
            saw_helpers || parallel_helper_budget() <= 1,
            "no part ran on a helper"
        );
    }
}
