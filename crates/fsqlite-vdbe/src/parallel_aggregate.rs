//! Ungrouped aggregates of one rowid-table scan on several threads
//! (bd-w4pr1.13.11).
//!
//! Codegen attaches a [`ParallelAggregatePlan`] to the program of
//! `SELECT agg, ... FROM t [WHERE ...]` when every result column is
//! `count(*)`, `count(col)`, `sum(col)`, `min(col)` or `max(col)` over a
//! column of the scanned rowid table, the WHERE is built from AND / OR of
//! column-versus-literal comparisons and `IS [NOT] NULL` tests, and the
//! program walks the table in rowid order. The bytecode is unchanged. At the
//! plan's `OpenRead` the engine may instead read the transaction's committed
//! snapshot on several threads ([`fsqlite_btree::snapshot_walk`]): each run of
//! subtrees folds its rows into its own accumulators, the runs are merged in
//! rowid order, and the engine jumps to the plan's `ResultRow` with the values
//! the serial loop would have produced there.
//!
//! What the threads cannot reproduce exactly declines the whole plan and the
//! serial loop runs as if there were none: a `sum` input that is not a stored
//! integer (REAL and coerced TEXT sums depend on addition order), a record the
//! threads cannot parse (the serial path then reports it), a database whose
//! text is not UTF-8.
//!
//! A plan whose result depends on the order of its additions anyway (`total`,
//! `avg`, a `sum` of a REAL column) is ordered (bd-f5922): it folds every row
//! of the snapshot in rowid order on the calling thread, through the serial
//! loop's own `SumState`, so its answer is the serial loop's while it skips
//! the bytecode interpreter's per-row work.
//!
//! The same walk runs `SELECT cols FROM t [WHERE ...] ORDER BY keys LIMIT n`
//! (bd-w4pr1.13.11.1) when codegen attaches a [`ParallelTopNPlan`]: each run
//! of subtrees keeps the `n` rows the program's bounded sorter would keep
//! from it (first by the keys, ties to the lower rowid), the runs' rows are
//! merged into the `n` that come first overall, and the engine builds and
//! inserts each one's record with the program's own `MakeRecord` and
//! `SorterInsert`, in rowid order, before continuing after the scan. The
//! sorter then holds exactly the rows the serial loop would have left in it.
//!
//! The walk also runs an ungrouped aggregate over a two-table join that
//! scans its outer table and finds each outer row's inner row by rowid
//! (`SELECT count(*), sum(t.a) FROM p JOIN t ON t.id = p.k`,
//! bd-w4pr1.13.11.3) when codegen attaches a [`ParallelJoinAggregatePlan`]:
//! the threads split the outer table, look each key up in the inner table of
//! the same snapshot, and fold the joined rows as the single-table plan folds
//! its rows. Inner pages come from a cache the threads share for the
//! statement, so a page is read once rather than once per lookup.

use std::cmp::Ordering;
use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};
use std::sync::{Arc, Mutex};

use hashbrown::HashMap;
use hashbrown::hash_map::Entry;

use fsqlite_btree::cell::{self, BtreePageType, CellRef};
use fsqlite_btree::snapshot_walk::{
    LeafPage, ParallelWalk, WalkOutcome, run_parts, split_subtrees, walk_leaves_on_this_thread,
};
use fsqlite_error::{FrankenError, Result};
use fsqlite_func::ScalarFunction;
use fsqlite_func::agg_builtins::SumState;
use fsqlite_func::builtins::LengthFunc;
use fsqlite_pager::{SnapshotPageBuf, SnapshotPageReader};
use fsqlite_types::limits::BTREE_MAX_DEPTH;
use fsqlite_types::record::{
    ColumnOffset, NumericColumnValue, decode_column_from_offset_with_encoding,
    decode_numeric_column_from_offset, decode_scalar_value, serialize_record_iter_into,
};
use fsqlite_types::serial_type::read_varint;
use fsqlite_types::value::{SmallText, SqliteValue};
use fsqlite_types::{PageNumber, TextEncoding};

use crate::engine::{
    RecordColumnTable, RecordColumns, SQLITE_AFF_MASK, SQLITE_AFF_TEXT, column_payload_end,
    compare_for_where, payload_rowid_alias_header_verdict, storage_payload_column_index,
};

/// A column a plan reads from each row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ScanColumn {
    /// The row's rowid.
    Rowid,
    /// Declared column `idx` of the table.
    Declared(usize),
}

/// One result column of the plan, reading the plan column at its index.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ParallelAggregate {
    CountStar,
    Count(usize),
    Sum(usize),
    Min(usize),
    Max(usize),
}

/// What an ordered plan's `sum` over a column gives
/// ([`ParallelAggregatePlan::ordered_sums`], bd-f5922).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OrderedSum {
    Sum,
    Total,
    Avg,
}

/// A comparison operator of the WHERE.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CompareOp {
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
}

impl CompareOp {
    fn holds(self, ord: Ordering) -> bool {
        match self {
            Self::Eq => ord == Ordering::Equal,
            Self::Ne => ord != Ordering::Equal,
            Self::Lt => ord == Ordering::Less,
            Self::Le => ord != Ordering::Greater,
            Self::Gt => ord == Ordering::Greater,
            Self::Ge => ord != Ordering::Less,
        }
    }
}

/// The WHERE of a plan, over plan columns.
#[derive(Debug, Clone, PartialEq)]
pub enum ScanPredicate {
    /// `column op literal`, or `literal op column` when `literal_left`,
    /// compared as the serial comparison opcode compares them (`p5` carries
    /// its affinity; the collation is BINARY).
    Compare {
        column: usize,
        op: CompareOp,
        literal: SqliteValue,
        literal_left: bool,
        p5: u16,
    },
    /// `column IS NULL`, or `IS NOT NULL` when `negated`.
    IsNull { column: usize, negated: bool },
    And(Box<Self>, Box<Self>),
    Or(Box<Self>, Box<Self>),
}

/// What codegen proved about one ungrouped aggregate statement.
#[derive(Debug, Clone, PartialEq)]
pub struct ParallelAggregatePlan {
    /// Cursor and root page of the program's `OpenRead` at `open_addr`.
    pub cursor: i32,
    pub root_page: i32,
    pub open_addr: usize,
    /// The `ResultRow` at `result_addr` emits `aggregates.len()` registers
    /// from `out_reg`.
    pub result_addr: usize,
    pub out_reg: i32,
    /// The columns the plan reads, each decoded at most once per row.
    pub columns: Vec<ScanColumn>,
    /// The result columns, in order.
    pub aggregates: Vec<ParallelAggregate>,
    pub filter: Option<ScanPredicate>,
    /// Empty, or one entry per aggregate when one of them depends on the
    /// order of its rows (a `sum` of a REAL column, `total`, `avg`: their
    /// float additions round). Such a plan is ordered (bd-f5922): it folds
    /// every row in rowid order on the calling thread instead of merging runs
    /// from threads, and the `ParallelAggregate::Sum(column)` at an entry
    /// that names an [`OrderedSum`] gives that result through the serial
    /// loop's own accumulator.
    pub ordered_sums: Vec<Option<OrderedSum>>,
}

impl ParallelAggregatePlan {
    /// Whether the plan is ordered ([`Self::ordered_sums`]).
    #[must_use]
    pub fn is_ordered(&self) -> bool {
        !self.ordered_sums.is_empty()
    }
}

/// What codegen proved about one `SELECT ... FROM t [WHERE ...] ORDER BY ...
/// LIMIT n` full scan into a bounded sorter (bd-w4pr1.13.11.1): every sort
/// key and result column a column (or the rowid) of this rowid table, read as
/// the serial `Column` opcode reads it, every key BINARY, and the WHERE one
/// [`ScanPredicate`]. The engine checks the program still has this shape.
#[derive(Debug, Clone, PartialEq)]
pub struct ParallelTopNPlan {
    /// Cursor and root page of the program's `OpenRead` at `open_addr`. The
    /// `Rewind` right after it leaves the loop for `scan_done_addr`, whose
    /// `Close` ends the scan.
    pub cursor: i32,
    pub root_page: i32,
    pub open_addr: usize,
    pub scan_done_addr: usize,
    /// The bounded sorter the loop fills. The `MakeRecord` at
    /// `make_record_addr` builds each row's record from `record.len()`
    /// registers starting at `record_reg`, and the `SorterInsert` right after
    /// it inserts the record.
    pub sorter_cursor: i32,
    pub make_record_addr: usize,
    pub record_reg: i32,
    /// The plan column each record register holds; the first `key_count`
    /// are the sort keys.
    pub record: Vec<usize>,
    pub key_count: usize,
    /// The columns the plan reads, each decoded at most once per row.
    pub columns: Vec<ScanColumn>,
    pub filter: Option<ScanPredicate>,
}

/// The largest LIMIT (plus OFFSET) a parallel top-N takes. Each run of
/// subtrees keeps up to that many rows, so a larger one stays serial.
pub const PARALLEL_TOP_N_MAX_LIMIT: usize = 1024;

/// A value a parallel join aggregate reads from each joined row
/// (bd-w4pr1.13.11.3): a plan column of the outer or the inner row, or
/// `length()` of one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct JoinInput {
    /// The inner (looked-up) row's plan column; otherwise the outer row's.
    pub inner: bool,
    /// The plan column, in `outer_columns` or `inner_columns`.
    pub column: usize,
    /// `length()` of the column's value, as the builtin computes it.
    pub length: bool,
}

/// What codegen proved about one ungrouped aggregate over a two-table inner
/// join (bd-w4pr1.13.11.3) that scans its outer rowid table in rowid order
/// and reaches each outer row's inner row with `IsNull`, `MustBeInt` and
/// `SeekRowid` on one outer column (or the outer rowid): no other WHERE or ON
/// term, every result column `count(*)` or `count`, `sum`, `min` or `max` of
/// a [`JoinInput`]. The engine checks the program still has this shape.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParallelJoinAggregatePlan {
    /// Cursor and root page of the outer table's `OpenRead`, the instruction
    /// before `open_addr`.
    pub outer_cursor: i32,
    pub outer_root_page: i32,
    /// Cursor and root page of the inner table's `OpenRead` at `open_addr`:
    /// once it has run, both tables are open.
    pub inner_cursor: i32,
    pub inner_root_page: i32,
    pub open_addr: usize,
    /// The `ResultRow` at `result_addr` emits `aggregates.len()` registers
    /// from `out_reg`.
    pub result_addr: usize,
    pub out_reg: i32,
    /// The columns the plan reads from each outer row and each inner row.
    pub outer_columns: Vec<ScanColumn>,
    pub inner_columns: Vec<ScanColumn>,
    /// The outer plan column holding the inner rowid to look up.
    pub key: usize,
    /// What the aggregates read: a [`ParallelAggregate`]'s column indexes
    /// these.
    pub inputs: Vec<JoinInput>,
    /// The result columns, in order.
    pub aggregates: Vec<ParallelAggregate>,
}

/// What codegen proved about the backfill of an index (bd-w4pr1.13.11.4).
///
/// The table has rowids and every key term of the index is a stored
/// column: no expression, no partial-index WHERE, no generated column. The
/// program scans the table in
/// rowid order, builds each row's record `(key columns..., rowid)` with
/// `MakeRecord` and inserts it into the sorter that the `SorterOpen` at
/// `sorter_open_addr` opens, and the `SorterSort` at `sort_addr` sorts them
/// on the key columns. The engine checks the program still has this shape.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParallelIndexBuildPlan {
    /// Cursor and root page of the table's `OpenRead`.
    pub table_cursor: i32,
    pub table_root_page: i32,
    pub sorter_cursor: i32,
    pub sorter_open_addr: usize,
    pub sort_addr: usize,
    /// The index's key columns, in index order.
    pub columns: Vec<ScanColumn>,
}

/// One record a parallel index build made: the sort-key values (the
/// record's key columns, as `SorterInsert` decodes them), the record
/// `(key columns..., rowid)` as `MakeRecord` serializes it, and the rowid.
#[derive(Default)]
pub struct IndexEntry {
    pub values: smallvec::SmallVec<[SqliteValue; 1]>,
    pub blob: smallvec::SmallVec<[u8; 23]>,
    pub rowid: i64,
}

/// How the scanned table stores its rows, as the storage cursor knows it.
#[derive(Debug, Clone)]
pub struct TableShape {
    pub ipk_col_idx: Option<usize>,
    pub table_column_count: Option<usize>,
    pub first_not_null_non_ipk_col: Option<usize>,
    pub record_slots: Option<Arc<[usize]>>,
    pub real_columns: Option<Arc<[bool]>>,
    /// Values of columns past a short record's end (ALTER TABLE ADD COLUMN).
    pub defaults: Vec<Option<SqliteValue>>,
}

/// Accumulator of one aggregate over one run of rows.
#[derive(Debug, Clone)]
enum AggState {
    Count(u64),
    /// Exact integer sum: whether any input was seen, the run's total and
    /// the highest and lowest of its running totals.
    Sum {
        seen: bool,
        total: i128,
        high: i128,
        low: i128,
    },
    Min(Option<SqliteValue>),
    Max(Option<SqliteValue>),
}

/// Accumulator of one aggregate of an ordered plan (bd-f5922): its `sum`,
/// `total` or `avg` in the serial loop's own accumulator, fed the same values
/// in the same order, with how many it counted (`avg`'s divisor); any other
/// aggregate as an unordered plan keeps it. A type of its own, so the
/// unordered plans' leaf loop keeps its code: with a variant in [`AggState`]
/// it cost them 6 to 23 instructions a row.
#[derive(Debug, Clone)]
enum OrderedState {
    Plain(AggState),
    Sum {
        kind: OrderedSum,
        sum: SumState,
        count: i64,
    },
}

impl OrderedState {
    fn new(agg: ParallelAggregate, ordered_sum: Option<OrderedSum>) -> Self {
        match ordered_sum {
            Some(kind) => Self::Sum {
                kind,
                sum: SumState::new(),
                count: 0,
            },
            None => Self::Plain(AggState::new(agg)),
        }
    }

    /// The value `AggFinal` would have produced for these rows.
    fn finish(self) -> Result<SqliteValue> {
        match self {
            Self::Plain(state) => state.finish(),
            Self::Sum { kind, sum, count } => Ok(match kind {
                OrderedSum::Sum => sum.sum_result()?,
                OrderedSum::Total => sum.total_result(),
                OrderedSum::Avg => sum.avg_result(count),
            }),
        }
    }
}

impl AggState {
    fn new(agg: ParallelAggregate) -> Self {
        match agg {
            ParallelAggregate::CountStar | ParallelAggregate::Count(_) => Self::Count(0),
            ParallelAggregate::Sum(_) => Self::Sum {
                seen: false,
                total: 0,
                high: i128::MIN,
                low: i128::MAX,
            },
            ParallelAggregate::Min(_) => Self::Min(None),
            ParallelAggregate::Max(_) => Self::Max(None),
        }
    }

    /// Fold `next`, the run right after this one, into this one.
    fn merge(&mut self, next: Self) {
        match (self, next) {
            (Self::Count(a), Self::Count(b)) => *a += b,
            (
                Self::Sum {
                    seen,
                    total,
                    high,
                    low,
                },
                Self::Sum {
                    seen: next_seen,
                    total: next_total,
                    high: next_high,
                    low: next_low,
                },
            ) => {
                if next_seen {
                    *high = (*high).max(*total + next_high);
                    *low = (*low).min(*total + next_low);
                    *total += next_total;
                    *seen = true;
                }
            }
            (Self::Min(best), Self::Min(next)) => {
                if let Some(next) = next
                    && best
                        .as_ref()
                        .is_none_or(|b| next.cmp_binary_in(b, TextEncoding::Utf8) == Ordering::Less)
                {
                    *best = Some(next);
                }
            }
            (Self::Max(best), Self::Max(next)) => {
                if let Some(next) = next
                    && best.as_ref().is_none_or(|b| {
                        next.cmp_binary_in(b, TextEncoding::Utf8) == Ordering::Greater
                    })
                {
                    *best = Some(next);
                }
            }
            _ => unreachable!("runs of one plan hold the same aggregates"),
        }
    }

    /// The value `AggFinal` would have produced for these rows.
    fn finish(self) -> Result<SqliteValue> {
        Ok(match self {
            Self::Count(n) => SqliteValue::Integer(i64::try_from(n).unwrap_or(i64::MAX)),
            Self::Sum {
                seen,
                total,
                high,
                low,
            } => {
                if !seen {
                    SqliteValue::Null
                } else if high > i128::from(i64::MAX) || low < i128::from(i64::MIN) {
                    // A running total left the integer range: the serial sum
                    // overflowed there and, every input being an integer,
                    // reports it at finalization.
                    return Err(FrankenError::IntegerOverflow);
                } else {
                    SqliteValue::Integer(i64::try_from(total).map_err(|_| FrankenError::IntegerOverflow)?)
                }
            }
            Self::Min(best) | Self::Max(best) => best.unwrap_or(SqliteValue::Null),
        })
    }
}

/// Where a plan column comes from, resolved once per walk: the rowid (or
/// the INTEGER PRIMARY KEY column, its alias), or a declared column with
/// whether the table declares it REAL.
#[derive(Debug, Clone, Copy)]
enum ColumnSource {
    Rowid,
    Declared { idx: usize, real: bool },
}

impl ColumnSource {
    fn resolve(column: ScanColumn, shape: &TableShape) -> Self {
        match column {
            ScanColumn::Declared(idx) if shape.ipk_col_idx != Some(idx) => Self::Declared {
                idx,
                real: shape
                    .real_columns
                    .as_deref()
                    .is_some_and(|real| real.get(idx).copied().unwrap_or(false)),
            },
            _ => Self::Rowid,
        }
    }
}

/// One plan column of the current row, as the serial `Column` opcode would
/// have decoded it. A NULL, INTEGER or REAL is held in the cell itself, so a
/// row's cells reset without running any destructor; a TEXT, BLOB or other
/// value sits in the row's wide slot for that column.
#[derive(Debug, Clone, Copy)]
enum ColumnCell {
    Null,
    Int(i64),
    Float(f64),
    /// The value is in the column's wide slot.
    Wide,
}

/// One thread's scratch: the current record's column table, where each plan
/// column comes from, its decoded plan columns (`cells`, with the TEXT and
/// BLOB values in `wide`), and room to reassemble a payload that spills onto
/// overflow pages.
struct RowScratch {
    layout: RecordColumnTable,
    sources: Vec<ColumnSource>,
    cells: Vec<Option<ColumnCell>>,
    wide: Vec<SqliteValue>,
    includes_rowid_alias: Option<bool>,
    payload: Vec<u8>,
    overflow: SnapshotPageBuf,
}

impl RowScratch {
    /// Scratch for rows read through `reader` whose plan columns come from
    /// `sources`.
    fn new(sources: &[ColumnSource], reader: &SnapshotPageReader) -> Self {
        Self {
            layout: RecordColumnTable::default(),
            sources: sources.to_vec(),
            cells: vec![None; sources.len()],
            wide: vec![SqliteValue::Null; sources.len()],
            includes_rowid_alias: None,
            payload: Vec::new(),
            overflow: reader.new_buffer(),
        }
    }
}

/// Run `plan` over the table b-tree rooted at `root` on `workers` threads, or,
/// for an ordered plan, on the calling thread in rowid order.
/// `Ok(None)`: the plan declined or `stop` stopped it; run the serial loop.
pub fn run_parallel_aggregate(
    plan: &ParallelAggregatePlan,
    shape: &TableShape,
    reader: &SnapshotPageReader,
    root: PageNumber,
    usable_size: u32,
    workers: usize,
    stop: &(dyn Fn() -> bool + Sync),
) -> Result<Option<Vec<SqliteValue>>> {
    if plan.is_ordered() {
        return run_ordered_aggregate(plan, shape, reader, root, usable_size, stop);
    }
    let split = split_subtrees(reader, root, usable_size, workers.saturating_mul(4))?;
    let walk = ParallelWalk {
        reader,
        usable_size,
        workers,
        stop,
    };
    let sources: Vec<ColumnSource> = plan
        .columns
        .iter()
        .map(|&column| ColumnSource::resolve(column, shape))
        .collect();
    let outcome = walk.run(
        &split,
        || RowScratch::new(&sources, reader),
        || plan.aggregates.iter().map(|&agg| AggState::new(agg)).collect::<Vec<_>>(),
        |scratch, states, leaf| scan_leaf(plan, shape, reader, usable_size, scratch, states, leaf),
    )?;
    let WalkOutcome::Done(runs) = outcome else {
        return Ok(None);
    };
    finish_runs(runs.into_iter().map(|(states, _)| states))
}

/// [`run_parallel_aggregate`] for an ordered plan (bd-f5922): every row of
/// the snapshot in rowid order on the calling thread, one accumulator each.
fn run_ordered_aggregate(
    plan: &ParallelAggregatePlan,
    shape: &TableShape,
    reader: &SnapshotPageReader,
    root: PageNumber,
    usable_size: u32,
    stop: &(dyn Fn() -> bool + Sync),
) -> Result<Option<Vec<SqliteValue>>> {
    let sources: Vec<ColumnSource> = plan
        .columns
        .iter()
        .map(|&column| ColumnSource::resolve(column, shape))
        .collect();
    let mut scratch = RowScratch::new(&sources, reader);
    let mut states: Vec<OrderedState> = plan
        .aggregates
        .iter()
        .zip(&plan.ordered_sums)
        .map(|(&agg, &ordered_sum)| OrderedState::new(agg, ordered_sum))
        .collect();
    let walked = walk_leaves_on_this_thread(reader, root, usable_size, stop, &mut |leaf| {
        scan_leaf_ordered(plan, shape, reader, usable_size, &mut scratch, &mut states, leaf)
    })?;
    if !walked {
        return Ok(None);
    }
    states
        .into_iter()
        .map(OrderedState::finish)
        .collect::<Result<Vec<_>>>()
        .map(Some)
}

/// The values `AggFinal` would have produced from the runs' accumulators,
/// the runs given in key order. `Ok(None)` when there was no run.
fn finish_runs(mut runs: impl Iterator<Item = Vec<AggState>>) -> Result<Option<Vec<SqliteValue>>> {
    let Some(mut total) = runs.next() else {
        return Ok(None);
    };
    for run in runs {
        for (state, next) in total.iter_mut().zip(run) {
            state.merge(next);
        }
    }
    total
        .into_iter()
        .map(AggState::finish)
        .collect::<Result<Vec<_>>>()
        .map(Some)
}

/// Run `plan`, a parallel join aggregate, over the outer table b-tree rooted
/// at `outer_root` on `workers` threads, looking each outer row's key up in
/// the inner table b-tree rooted at `inner_root` of the same snapshot. The
/// threads share up to `cache_pages` inner pages. `Ok(None)`: the plan
/// declined (a key that is not an integer or NULL, a sum it does not add
/// exactly) or `stop` stopped it; run the serial loop.
#[allow(clippy::too_many_arguments)]
pub fn run_parallel_join_aggregate(
    plan: &ParallelJoinAggregatePlan,
    outer_shape: &TableShape,
    inner_shape: &TableShape,
    reader: &SnapshotPageReader,
    outer_root: PageNumber,
    inner_root: PageNumber,
    usable_size: u32,
    workers: usize,
    cache_pages: usize,
    stop: &(dyn Fn() -> bool + Sync),
) -> Result<Option<Vec<SqliteValue>>> {
    let split = split_subtrees(reader, outer_root, usable_size, workers.saturating_mul(4))?;
    let walk = ParallelWalk {
        reader,
        usable_size,
        workers,
        stop,
    };
    let resolve = |columns: &[ScanColumn], shape: &TableShape| -> Vec<ColumnSource> {
        columns
            .iter()
            .map(|&column| ColumnSource::resolve(column, shape))
            .collect()
    };
    let outer_sources = resolve(&plan.outer_columns, outer_shape);
    let inner_sources = resolve(&plan.inner_columns, inner_shape);
    let inner = InnerTable {
        shape: inner_shape,
        root: inner_root,
        pages: SharedPages::new(cache_pages),
        reader,
        usable_size,
    };
    let outcome = walk.run(
        &split,
        || JoinScratch {
            outer: RowScratch::new(&outer_sources, reader),
            inner: RowScratch::new(&inner_sources, reader),
            pages: HashMap::new(),
            buf: reader.new_buffer(),
        },
        || plan.aggregates.iter().map(|&agg| AggState::new(agg)).collect::<Vec<_>>(),
        |scratch, states, leaf| {
            let JoinScratch {
                outer,
                inner: inner_scratch,
                pages,
                buf,
            } = scratch;
            for_each_leaf_row(None, outer_shape, reader, usable_size, outer, leaf, |outer_row| {
                let rowid = match outer_row.cell(plan.key)? {
                    // `IsNull`: no inner row.
                    ColumnCell::Null => return Ok(true),
                    ColumnCell::Int(rowid) => rowid,
                    // `MustBeInt` converts a REAL, TEXT or BLOB key or
                    // rejects it; the serial loop does that.
                    ColumnCell::Float(_) | ColumnCell::Wide => return Ok(false),
                };
                let folded = inner.seek(pages, buf, rowid, |page, offset| {
                    inner.fold_joined(plan, inner_scratch, page, offset, outer_row, states)
                })?;
                // No inner row: no match.
                Ok(folded.unwrap_or(true))
            })
        },
    )?;
    let WalkOutcome::Done(runs) = outcome else {
        return Ok(None);
    };
    finish_runs(runs.into_iter().map(|(states, _)| states))
}

/// One thread's scratch for a parallel join: its outer and inner rows, the
/// inner pages it has looked up, and a buffer for reading one.
struct JoinScratch {
    outer: RowScratch,
    inner: RowScratch,
    pages: PageMap,
    buf: SnapshotPageBuf,
}

/// Inner pages by page number.
type PageMap = HashMap<u32, Arc<[u8]>>;

/// Inner pages the threads of one parallel join share: each is read, and a
/// WAL frame validated, once, until the cache holds its budget of pages;
/// after that a page it does not hold is read for each use.
struct SharedPages {
    shards: Box<[Mutex<PageMap>]>,
    room: AtomicUsize,
}

impl SharedPages {
    const SHARDS: usize = 64;

    fn new(budget: usize) -> Self {
        Self {
            shards: (0..Self::SHARDS).map(|_| Mutex::new(HashMap::new())).collect(),
            room: AtomicUsize::new(budget),
        }
    }

    fn shard(&self, page_no: u32) -> &Mutex<PageMap> {
        &self.shards[page_no as usize % Self::SHARDS]
    }

    fn get(&self, page_no: u32) -> Option<Arc<[u8]>> {
        self.shard(page_no)
            .lock()
            .ok()
            .and_then(|shard| shard.get(&page_no).cloned())
    }

    /// A shared copy of `page`, kept in the cache, if its budget has room.
    fn keep(&self, page_no: u32, page: &[u8]) -> Option<Arc<[u8]>> {
        self.room
            .try_update(AtomicOrdering::AcqRel, AtomicOrdering::Acquire, |room| room.checked_sub(1))
            .ok()?;
        let page: Arc<[u8]> = Arc::from(page);
        let Ok(mut shard) = self.shard(page_no).lock() else {
            return Some(page);
        };
        if shard.insert(page_no, Arc::clone(&page)).is_some() {
            // Another thread kept it first: give the room back.
            self.room.fetch_add(1, AtomicOrdering::AcqRel);
        }
        Some(page)
    }
}

/// The inner table of a parallel join and the pages its lookups share.
struct InnerTable<'a> {
    shape: &'a TableShape,
    root: PageNumber,
    pages: SharedPages,
    reader: &'a SnapshotPageReader,
    usable_size: u32,
}

impl InnerTable<'_> {
    /// Page `page_no`: this thread's copy, else the shared cache's (which
    /// this thread then keeps), else read from the snapshot into `buf` and
    /// kept by the cache while its budget has room. A page this thread
    /// holds is lent without touching its reference count, which the
    /// threads would otherwise contend for on every lookup.
    fn page<'m>(
        &self,
        local: &'m mut PageMap,
        buf: &'m mut SnapshotPageBuf,
        page_no: PageNumber,
    ) -> Result<&'m [u8]> {
        let key = page_no.get();
        match local.entry(key) {
            Entry::Occupied(held) => Ok(&**held.into_mut()),
            Entry::Vacant(slot) => {
                if let Some(page) = self.pages.get(key) {
                    return Ok(&**slot.insert(page));
                }
                let page = cell::usable_prefix(self.reader.read_page(page_no, buf)?, self.usable_size);
                Ok(match self.pages.keep(key, page) {
                    Some(kept) => &**slot.insert(kept),
                    None => page,
                })
            }
        }
    }

    /// `found(leaf, offset)` of the leaf holding the inner row `rowid` and
    /// its cell's offset there, as `SeekRowid` finds it; `None` when the
    /// table has no such row.
    fn seek<R>(
        &self,
        local: &mut PageMap,
        buf: &mut SnapshotPageBuf,
        rowid: i64,
        found: impl FnOnce(&[u8], usize) -> Result<R>,
    ) -> Result<Option<R>> {
        let mut page_no = self.root;
        for _ in 0..usize::from(BTREE_MAX_DEPTH) {
            let page = self.page(local, buf, page_no)?;
            let header = cell::parse_page_header(page, page_no)?;
            let pointers =
                cell::header_offset_for_page(page_no) + usize::from(header.page_type.header_size());
            let count = usize::from(header.cell_count);
            let pointer = |idx: usize| -> Result<usize> {
                let at = pointers + idx * 2;
                page.get(at..at + 2)
                    .map(|b| usize::from(u16::from_be_bytes([b[0], b[1]])))
                    .ok_or_else(|| FrankenError::DatabaseCorrupt {
                        detail: format!(
                            "cell pointer {idx} of page {} is past the page",
                            page_no.get()
                        ),
                    })
            };
            match header.page_type {
                BtreePageType::InteriorTable => {
                    // The first cell whose key is at least `rowid` leads to
                    // the child holding it; past every key, the right child.
                    let (mut lo, mut hi) = (0, count);
                    while lo < hi {
                        let mid = lo + (hi - lo) / 2;
                        if interior_table_key(page, pointer(mid)?)? < rowid {
                            lo = mid + 1;
                        } else {
                            hi = mid;
                        }
                    }
                    page_no = if lo < count {
                        CellRef::read_interior_left_child(page, pointer(lo)?)?
                    } else {
                        header.right_child.ok_or_else(|| FrankenError::DatabaseCorrupt {
                            detail: format!("interior page {} has no right child", page_no.get()),
                        })?
                    };
                }
                BtreePageType::LeafTable => {
                    let (mut lo, mut hi) = (0, count);
                    while lo < hi {
                        let mid = lo + (hi - lo) / 2;
                        let offset = pointer(mid)?;
                        match CellRef::parse_leaf_table_rowid(page, offset)?.cmp(&rowid) {
                            Ordering::Less => lo = mid + 1,
                            Ordering::Greater => hi = mid,
                            Ordering::Equal => return found(page, offset).map(Some),
                        }
                    }
                    return Ok(None);
                }
                _ => {
                    return Err(FrankenError::DatabaseCorrupt {
                        detail: format!("page {} is not a table b-tree page", page_no.get()),
                    });
                }
            }
        }
        Err(FrankenError::DatabaseCorrupt {
            detail: format!("rowid lookup exceeds the maximum b-tree depth of {BTREE_MAX_DEPTH}"),
        })
    }

    /// Fold the outer row joined with the inner row whose cell is at
    /// `offset` of the leaf `page` into `states`. `Ok(false)` declines.
    fn fold_joined(
        &self,
        plan: &ParallelJoinAggregatePlan,
        scratch: &mut RowScratch,
        page: &[u8],
        offset: usize,
        outer: &mut Row<'_>,
        states: &mut [AggState],
    ) -> Result<bool> {
        let RowScratch {
            layout,
            sources,
            cells,
            wide,
            includes_rowid_alias,
            payload,
            overflow,
        } = scratch;
        let (rowid, record): (i64, &[u8]) =
            if let Some(local) = cell::table_leaf_local_record(page, offset, self.usable_size) {
                local
            } else {
                let cell = CellRef::parse(page, offset, BtreePageType::LeafTable, self.usable_size)?;
                let rowid = cell.rowid.ok_or_else(|| FrankenError::DatabaseCorrupt {
                    detail: "table leaf cell without a rowid".to_owned(),
                })?;
                match cell.overflow_page {
                    None => (rowid, cell.local_payload(page)),
                    Some(first) => {
                        reassemble_payload(self.reader, self.usable_size, &cell, page, first, payload, overflow)?;
                        (rowid, payload.as_slice())
                    }
                }
            };
        if !layout.parse(record) {
            return Err(FrankenError::DatabaseCorrupt {
                detail: format!("malformed record header in row {rowid}"),
            });
        }
        cells.fill(None);
        *includes_rowid_alias = None;
        let mut inner = Row {
            sources,
            shape: self.shape,
            rowid,
            record,
            layout,
            cells,
            wide,
            includes_rowid_alias,
        };
        let mut joined = JoinedRow {
            outer,
            inner: &mut inner,
            inputs: &plan.inputs,
        };
        fold_row(&plan.aggregates, states, &mut joined)
    }
}

/// The key of the interior table cell at `offset` of `page`: the varint after
/// its four-byte left child.
#[allow(clippy::cast_possible_wrap)]
fn interior_table_key(page: &[u8], offset: usize) -> Result<i64> {
    page.get(offset + 4..)
        .and_then(read_varint)
        .map(|(key, _)| key as i64)
        .ok_or_else(|| FrankenError::DatabaseCorrupt {
            detail: "truncated interior table cell".to_owned(),
        })
}

/// A row a top-N run keeps: its rowid and its record's values.
struct KeptRow {
    rowid: i64,
    values: Vec<SqliteValue>,
}

/// How `a` and `b` order in the bounded sorter: by the `key_count` sort keys,
/// `key_order(k, ..)` ordering key `k` as the sorter orders it, then by rowid,
/// which is the order the serial loop inserts them in (the sorter keeps the
/// earlier of two rows with equal keys).
fn kept_order(
    key_count: usize,
    key_order: &(dyn Fn(usize, &SqliteValue, &SqliteValue) -> Ordering + Sync),
    a: &KeptRow,
    b: &KeptRow,
) -> Ordering {
    (0..key_count)
        .map(|k| key_order(k, &a.values[k], &b.values[k]))
        .find(|ord| *ord != Ordering::Equal)
        .unwrap_or_else(|| a.rowid.cmp(&b.rowid))
}

/// Run `plan` over the table b-tree rooted at `root` on `workers` threads,
/// keeping the `limit` rows the bounded sorter would keep: the first by the
/// sort keys, ties going to the lower rowid. `Ok(Some(rows))` holds their
/// record values in rowid order, the order the serial loop would have
/// inserted them in. `Ok(None)`: the plan does not take this `limit`, or
/// the walk did not run or was stopped; run the serial loop.
#[allow(clippy::too_many_arguments)]
pub fn run_parallel_top_n(
    plan: &ParallelTopNPlan,
    shape: &TableShape,
    reader: &SnapshotPageReader,
    root: PageNumber,
    usable_size: u32,
    workers: usize,
    limit: usize,
    key_order: &(dyn Fn(usize, &SqliteValue, &SqliteValue) -> Ordering + Sync),
    stop: &(dyn Fn() -> bool + Sync),
) -> Result<Option<Vec<Vec<SqliteValue>>>> {
    if limit == 0 || limit > PARALLEL_TOP_N_MAX_LIMIT || plan.key_count > plan.record.len() {
        return Ok(None);
    }
    let split = split_subtrees(reader, root, usable_size, workers.saturating_mul(4))?;
    let walk = ParallelWalk {
        reader,
        usable_size,
        workers,
        stop,
    };
    let sources: Vec<ColumnSource> = plan
        .columns
        .iter()
        .map(|&column| ColumnSource::resolve(column, shape))
        .collect();
    let outcome = walk.run(
        &split,
        || RowScratch::new(&sources, reader),
        Vec::<KeptRow>::new,
        |scratch, heap, leaf| {
            for_each_leaf_row(plan.filter.as_ref(), shape, reader, usable_size, scratch, leaf, |row| {
                offer_row(plan, limit, key_order, heap, row)
            })
        },
    )?;
    let WalkOutcome::Done(runs) = outcome else {
        return Ok(None);
    };
    let mut kept: Vec<KeptRow> = runs.into_iter().flat_map(|(heap, _)| heap).collect();
    kept.sort_by(|a, b| kept_order(plan.key_count, key_order, a, b));
    kept.truncate(limit);
    kept.sort_by_key(|row| row.rowid);
    Ok(Some(kept.into_iter().map(|row| row.values).collect()))
}

/// Build the records of `plan`'s index from the table b-tree rooted at
/// `root` on `workers` threads, in the order the program's sorter gives the
/// records the serial scan inserts: by `key_order` on the sort-key values,
/// then by rowid (the scan inserts in rowid order, and the sorter keeps
/// equal keys in insertion order). `Ok(Some(parts))`: the records in that
/// order, each made into the caller's row by `into_row`, in parts that
/// concatenate to it. Each thread sorts the records of its runs of
/// subtrees, and the threads then merge one range of the order each
/// ([`merge_sorted_runs`]). `Ok(None)`: the walk did not run or was
/// stopped; run the serial scan.
#[allow(clippy::too_many_arguments)]
pub fn run_parallel_index_build<T: Send>(
    plan: &ParallelIndexBuildPlan,
    shape: &TableShape,
    reader: &SnapshotPageReader,
    root: PageNumber,
    usable_size: u32,
    workers: usize,
    key_order: &(dyn Fn(&[SqliteValue], &[SqliteValue]) -> Ordering + Sync),
    into_row: &(dyn Fn(IndexEntry) -> T + Sync),
    stop: &(dyn Fn() -> bool + Sync),
) -> Result<Option<Vec<Vec<T>>>> {
    let split = split_subtrees(reader, root, usable_size, workers.saturating_mul(4))?;
    let walk = ParallelWalk {
        reader,
        usable_size,
        workers,
        stop,
    };
    // A key reads its column as the record stores it, as the serial build's
    // `ColumnStored` does: stock's CREATE INDEX keys a REAL column's stored
    // integer as that integer (bd-wbefq).
    let sources: Vec<ColumnSource> = plan
        .columns
        .iter()
        .map(|&column| match ColumnSource::resolve(column, shape) {
            ColumnSource::Declared { idx, .. } => ColumnSource::Declared { idx, real: false },
            ColumnSource::Rowid => ColumnSource::Rowid,
        })
        .collect();
    let key_count = plan.columns.len();
    let outcome = walk.run_finishing(
        &split,
        || (RowScratch::new(&sources, reader), Vec::<u8>::new()),
        Vec::<IndexEntry>::new,
        |(scratch, record), entries, leaf| {
            for_each_leaf_row(None, shape, reader, usable_size, scratch, leaf, |row| {
                entries.push(index_entry(row, key_count, record)?);
                Ok(true)
            })
        },
        |_, entries| {
            entries.sort_unstable_by(|a, b| entry_order(key_order, a, b));
            Ok(())
        },
    )?;
    let WalkOutcome::Done(runs) = outcome else {
        return Ok(None);
    };
    let runs = runs.into_iter().map(|(entries, _)| entries).collect();
    Ok(Some(merge_sorted_runs(
        runs,
        workers,
        &|a, b| entry_order(key_order, a, b),
        into_row,
    )))
}

/// Drop `parts` on up to `threads` threads from the helper budget
/// ([`run_parts`]), each freeing a group of consecutive parts: freeing
/// hundreds of thousands of rows and their buffers is serial work on one
/// thread, and each helper is a thread spawned for the call.
pub fn drop_parts<T: Send>(parts: Vec<Vec<T>>, threads: usize) {
    if parts.is_empty() {
        return;
    }
    let per_group = parts.len().div_ceil(threads.clamp(1, parts.len()));
    let mut parts = parts.into_iter();
    let mut groups: Vec<Mutex<Vec<Vec<T>>>> = Vec::new();
    loop {
        let group: Vec<Vec<T>> = parts.by_ref().take(per_group).collect();
        if group.is_empty() {
            break;
        }
        groups.push(Mutex::new(group));
    }
    run_parts(groups.len(), |k| {
        drop(std::mem::take(
            &mut *groups[k]
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        ));
    });
}

/// The order of a parallel index build's records: by `key_order` on the
/// sort-key values, then by rowid. Rowids are unique, so no two records of
/// a table compare equal.
fn entry_order(
    key_order: &(dyn Fn(&[SqliteValue], &[SqliteValue]) -> Ordering + Sync),
    a: &IndexEntry,
    b: &IndexEntry,
) -> Ordering {
    key_order(&a.values, &b.values).then(a.rowid.cmp(&b.rowid))
}

/// The fewest records worth a part of their own in [`merge_sorted_runs`].
const MERGE_PART_MIN_ENTRIES: usize = 4096;

/// Merge `runs`, each sorted by `order` (no two entries of all the runs
/// equal under it), into parts that concatenate to one sorted sequence of
/// rows made by `into_row`, on up to `workers` threads from the helper
/// budget ([`run_parts`]). The splitters are evenly spaced among entries
/// sampled evenly from every run. Each run is cut at them by binary search,
/// and each part merges its slice of every run, moving the entries out. The
/// emptied runs are dropped on the threads too ([`drop_parts`]).
fn merge_sorted_runs<T: Send>(
    mut runs: Vec<Vec<IndexEntry>>,
    workers: usize,
    order: &(dyn Fn(&IndexEntry, &IndexEntry) -> Ordering + Sync),
    into_row: &(dyn Fn(IndexEntry) -> T + Sync),
) -> Vec<Vec<T>> {
    runs.retain(|run| !run.is_empty());
    if runs.is_empty() {
        return Vec::new();
    }
    let total: usize = runs.iter().map(Vec::len).sum();
    let parts = workers.min(total / MERGE_PART_MIN_ENTRIES).max(1);
    // cuts[r][k]..cuts[r][k + 1]: the slice of run r part k merges.
    let cuts: Vec<Vec<usize>> = {
        let per_run = parts * 8;
        let mut samples: Vec<&IndexEntry> = runs
            .iter()
            .flat_map(|run| (0..per_run).map(move |i| &run[i * run.len() / per_run]))
            .collect();
        samples.sort_unstable_by(|a, b| order(a, b));
        let splitters: Vec<&IndexEntry> = (1..parts)
            .map(|k| samples[k * samples.len() / parts])
            .collect();
        runs.iter()
            .map(|run| {
                std::iter::once(0)
                    .chain(
                        splitters
                            .iter()
                            .map(|&splitter| run.partition_point(|e| order(e, splitter).is_lt())),
                    )
                    .chain(std::iter::once(run.len()))
                    .collect()
            })
            .collect()
    };
    let mut inputs: Vec<Vec<&mut [IndexEntry]>> =
        (0..parts).map(|_| Vec::with_capacity(runs.len())).collect();
    for (run, cut) in runs.iter_mut().zip(&cuts) {
        let mut rest = run.as_mut_slice();
        for (k, input) in inputs.iter_mut().enumerate() {
            let (slice, tail) = std::mem::take(&mut rest).split_at_mut(cut[k + 1] - cut[k]);
            input.push(slice);
            rest = tail;
        }
    }
    let inputs: Vec<Mutex<Vec<&mut [IndexEntry]>>> = inputs.into_iter().map(Mutex::new).collect();
    let merged = run_parts(parts, |k| {
        let slices = std::mem::take(
            &mut *inputs[k]
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        );
        merge_slices(slices, order, into_row)
    });
    drop(inputs);
    drop_parts(runs, parts);
    merged
}

/// Merge sorted `slices` (no two entries equal under `order`) into one
/// sorted sequence of rows made by `into_row`, moving their entries out: a
/// binary min-heap holds the slices by their next entry.
fn merge_slices<T>(
    mut slices: Vec<&mut [IndexEntry]>,
    order: &(dyn Fn(&IndexEntry, &IndexEntry) -> Ordering + Sync),
    into_row: &(dyn Fn(IndexEntry) -> T + Sync),
) -> Vec<T> {
    slices.retain(|slice| !slice.is_empty());
    let mut out = Vec::with_capacity(slices.iter().map(|slice| slice.len()).sum());
    let mut next = vec![0_usize; slices.len()];
    let mut heap: Vec<usize> = (0..slices.len()).collect();
    let before = |slices: &[&mut [IndexEntry]], next: &[usize], a: usize, b: usize| {
        order(&slices[a][next[a]], &slices[b][next[b]]).is_lt()
    };
    for at in (0..heap.len() / 2).rev() {
        sift_down(&mut heap, at, &|a, b| before(&slices, &next, a, b));
    }
    while let Some(&top) = heap.first() {
        out.push(into_row(std::mem::take(&mut slices[top][next[top]])));
        next[top] += 1;
        if next[top] == slices[top].len() {
            let last = heap.pop().expect("the heap holds top");
            if heap.is_empty() {
                break;
            }
            heap[0] = last;
        }
        sift_down(&mut heap, 0, &|a, b| before(&slices, &next, a, b));
    }
    out
}

/// Restore the min-heap order of `heap` below `at`, `before(a, b)` meaning
/// `a` comes out first.
fn sift_down(heap: &mut [usize], mut at: usize, before: &dyn Fn(usize, usize) -> bool) {
    loop {
        let left = 2 * at + 1;
        if left >= heap.len() {
            return;
        }
        let right = left + 1;
        let child = if right < heap.len() && before(heap[right], heap[left]) {
            right
        } else {
            left
        };
        if !before(heap[child], heap[at]) {
            return;
        }
        heap.swap(at, child);
        at = child;
    }
}

/// The index record of `row`: its `key_count` plan columns as the serial
/// `Column` opcode reads them, then its rowid, serialized into `record`
/// (scratch) as `MakeRecord` serializes them on a UTF-8 database, the only
/// one the engine builds an index on several threads for.
#[allow(clippy::disallowed_methods)] // UTF-8 only (see above)
fn index_entry(row: &mut Row<'_>, key_count: usize, record: &mut Vec<u8>) -> Result<IndexEntry> {
    let mut values = smallvec::SmallVec::<[SqliteValue; 1]>::new();
    for column in 0..key_count {
        let value = match row.cell(column)? {
            ColumnCell::Null => SqliteValue::Null,
            ColumnCell::Int(v) => SqliteValue::Integer(v),
            ColumnCell::Float(v) => SqliteValue::Float(v),
            // Each plan column is read once per row; its slot is not read
            // again before the next row resets it.
            ColumnCell::Wide => std::mem::replace(&mut row.wide[column], SqliteValue::Null),
        };
        values.push(value);
    }
    let rowid = SqliteValue::Integer(row.rowid);
    record.clear();
    serialize_record_iter_into(values.iter().chain(std::iter::once(&rowid)), record);
    Ok(IndexEntry {
        values,
        blob: smallvec::SmallVec::from_slice(record),
        rowid: row.rowid,
    })
}

/// Offer `row` to one run's kept rows, a max-heap (by [`kept_order`]) of at
/// most `limit` rows whose root is the row a better one replaces. A full
/// heap compares the root with the row's keys alone, decoding no more of
/// them than it must, and builds the row's values only to keep it.
///
/// A row that replaces the root takes over the root's value buffer instead
/// of allocating its own. When the scan meets the rows in the sort order's
/// reverse (`ORDER BY created DESC LIMIT n` over rows inserted oldest
/// first), nearly every row replaces the root, and an allocation and a free
/// per row on each worker serialized the workers on the allocator's lock
/// where it has one global lock (musl's, in the static Linux release
/// binary: 23x the glibc build on the user-shape top-N row).
fn offer_row(
    plan: &ParallelTopNPlan,
    limit: usize,
    key_order: &(dyn Fn(usize, &SqliteValue, &SqliteValue) -> Ordering + Sync),
    heap: &mut Vec<KeptRow>,
    row: &mut Row<'_>,
) -> Result<bool> {
    if heap.len() == limit {
        let worst = &heap[0];
        let mut ord = Ordering::Equal;
        for (k, &column) in plan.record[..plan.key_count].iter().enumerate() {
            let cell = row.cell(column)?;
            ord = row.with_value(column, cell, |value| key_order(k, value, &worst.values[k]));
            if ord != Ordering::Equal {
                break;
            }
        }
        if ord.then(row.rowid.cmp(&worst.rowid)) != Ordering::Less {
            return Ok(true);
        }
    }
    let replace_root = heap.len() == limit;
    let mut values = if replace_root {
        let mut reused = std::mem::take(&mut heap[0].values);
        reused.clear();
        reused
    } else {
        Vec::with_capacity(plan.record.len())
    };
    // A decode error leaves the root without values; the error ends the
    // walk, which drops every run's heap.
    for &column in &plan.record {
        let cell = row.cell(column)?;
        values.push(row.with_value(column, cell, SqliteValue::clone));
    }
    let offered = KeptRow {
        rowid: row.rowid,
        values,
    };
    let greater = |a: &KeptRow, b: &KeptRow| kept_order(plan.key_count, key_order, a, b) == Ordering::Greater;
    if replace_root {
        // Replace the root and sift it down.
        heap[0] = offered;
        let mut at = 0;
        loop {
            let left = 2 * at + 1;
            if left >= heap.len() {
                break;
            }
            let right = left + 1;
            let child = if right < heap.len() && greater(&heap[right], &heap[left]) {
                right
            } else {
                left
            };
            if !greater(&heap[child], &heap[at]) {
                break;
            }
            heap.swap(at, child);
            at = child;
        }
    } else {
        // Append and sift up.
        heap.push(offered);
        let mut at = heap.len() - 1;
        while at > 0 {
            let parent = (at - 1) / 2;
            if !greater(&heap[at], &heap[parent]) {
                break;
            }
            heap.swap(at, parent);
            at = parent;
        }
    }
    Ok(true)
}

/// Fold the rows of one table leaf into `states`. `Ok(false)` declines.
fn scan_leaf(
    plan: &ParallelAggregatePlan,
    shape: &TableShape,
    reader: &SnapshotPageReader,
    usable_size: u32,
    scratch: &mut RowScratch,
    states: &mut [AggState],
    leaf: LeafPage<'_>,
) -> Result<bool> {
    for_each_leaf_row(plan.filter.as_ref(), shape, reader, usable_size, scratch, leaf, |row| {
        fold_row(&plan.aggregates, states, row)
    })
}

/// [`scan_leaf`] for an ordered plan (bd-f5922). A function of its own, so
/// [`scan_leaf`] stays small enough to inline into the threads' walk: with
/// both loops in it, it did not, which cost the unordered plans 6
/// instructions a row.
fn scan_leaf_ordered(
    plan: &ParallelAggregatePlan,
    shape: &TableShape,
    reader: &SnapshotPageReader,
    usable_size: u32,
    scratch: &mut RowScratch,
    states: &mut [OrderedState],
    leaf: LeafPage<'_>,
) -> Result<bool> {
    for_each_leaf_row(plan.filter.as_ref(), shape, reader, usable_size, scratch, leaf, |row| {
        fold_ordered_row(&plan.aggregates, states, row)
    })
}

/// Each row of the table leaf `leaf` that `filter` keeps, as a [`Row`] whose
/// columns decode on first use. `visit` returns `Ok(false)` to decline the
/// walk, and so does this.
#[inline]
fn for_each_leaf_row(
    filter: Option<&ScanPredicate>,
    shape: &TableShape,
    reader: &SnapshotPageReader,
    usable_size: u32,
    scratch: &mut RowScratch,
    leaf: LeafPage<'_>,
    mut visit: impl FnMut(&mut Row<'_>) -> Result<bool>,
) -> Result<bool> {
    if leaf.header.page_type != BtreePageType::LeafTable {
        return Err(FrankenError::DatabaseCorrupt {
            detail: format!("page {} is not a table leaf", leaf.page_no.get()),
        });
    }
    let page = leaf.bytes;
    let pointers = cell::header_offset_for_page(leaf.page_no)
        + usize::from(BtreePageType::LeafTable.header_size());
    for idx in 0..usize::from(leaf.header.cell_count) {
        let at = pointers + idx * 2;
        let offset = page
            .get(at..at + 2)
            .map(|b| usize::from(u16::from_be_bytes([b[0], b[1]])))
            .ok_or_else(|| FrankenError::DatabaseCorrupt {
                detail: format!("cell pointer {idx} of page {} is past the page", leaf.page_no.get()),
            })?;
        let RowScratch {
            layout,
            sources,
            cells,
            wide,
            includes_rowid_alias,
            payload,
            overflow,
        } = scratch;
        // A cell stored whole on its page needs only its two varints; one
        // that spills (or anything the fast read does not take) is parsed
        // in full.
        let (rowid, record): (i64, &[u8]) =
            if let Some(local) = cell::table_leaf_local_record(page, offset, usable_size) {
                local
            } else {
                let cell = CellRef::parse(page, offset, BtreePageType::LeafTable, usable_size)?;
                let rowid = cell.rowid.ok_or_else(|| FrankenError::DatabaseCorrupt {
                    detail: "table leaf cell without a rowid".to_owned(),
                })?;
                match cell.overflow_page {
                    None => (rowid, cell.local_payload(page)),
                    Some(first) => {
                        reassemble_payload(reader, usable_size, &cell, page, first, payload, overflow)?;
                        (rowid, payload.as_slice())
                    }
                }
            };
        if !layout.parse(record) {
            return Err(FrankenError::DatabaseCorrupt {
                detail: format!("malformed record header in row {rowid}"),
            });
        }
        cells.fill(None);
        *includes_rowid_alias = None;
        let mut row = Row {
            sources,
            shape,
            rowid,
            record,
            layout,
            cells,
            wide,
            includes_rowid_alias,
        };
        if let Some(filter) = filter
            && row.eval(filter)? != Some(true)
        {
            continue;
        }
        if !visit(&mut row)? {
            return Ok(false);
        }
    }
    Ok(true)
}

/// The plan columns of a row being folded, as [`fold_row`] reads them.
trait PlanCells {
    /// Plan column `column`, decoded as the serial program decodes it.
    fn cell(&mut self, column: usize) -> Result<ColumnCell>;

    /// `f` of plan column `column`'s value, `cell` being its cell.
    fn with_value<R>(&self, column: usize, cell: ColumnCell, f: impl FnOnce(&SqliteValue) -> R) -> R;

    /// Plan column `column`'s stored UTF-8 TEXT, when it is not decoded yet
    /// ([`Row::undecoded_text`]); `None` otherwise.
    fn undecoded_text(&mut self, column: usize) -> Result<Option<&[u8]>>;
}

impl PlanCells for Row<'_> {
    #[allow(clippy::inline_always)]
    #[inline(always)]
    fn cell(&mut self, column: usize) -> Result<ColumnCell> {
        Row::cell(self, column)
    }

    #[inline]
    fn undecoded_text(&mut self, column: usize) -> Result<Option<&[u8]>> {
        Row::undecoded_text(self, column)
    }

    #[allow(clippy::inline_always)]
    #[inline(always)]
    fn with_value<R>(&self, column: usize, cell: ColumnCell, f: impl FnOnce(&SqliteValue) -> R) -> R {
        Row::with_value(self, column, cell, f)
    }
}

/// An outer row joined with its inner row, read through the plan's
/// [`JoinInput`]s.
struct JoinedRow<'r, 'o, 'i> {
    outer: &'r mut Row<'o>,
    inner: &'r mut Row<'i>,
    inputs: &'r [JoinInput],
}

impl JoinedRow<'_, '_, '_> {
    /// `length()` of the value of `row`'s plan column `column`, as the
    /// builtin the serial `PureFunc` calls computes it.
    fn length(row: &mut Row<'_>, column: usize) -> Result<ColumnCell> {
        let cell = row.cell(column)?;
        if matches!(cell, ColumnCell::Null) {
            return Ok(ColumnCell::Null);
        }
        match row.with_value(column, cell, |value| LengthFunc.invoke(std::slice::from_ref(value)))? {
            SqliteValue::Integer(n) => Ok(ColumnCell::Int(n)),
            SqliteValue::Null => Ok(ColumnCell::Null),
            other => Err(FrankenError::Internal(format!("length() returned {other:?}"))),
        }
    }
}

impl PlanCells for JoinedRow<'_, '_, '_> {
    fn cell(&mut self, column: usize) -> Result<ColumnCell> {
        let input = self.inputs[column];
        match (input.inner, input.length) {
            (false, false) => self.outer.cell(input.column),
            (true, false) => self.inner.cell(input.column),
            (false, true) => Self::length(self.outer, input.column),
            (true, true) => Self::length(self.inner, input.column),
        }
    }

    fn with_value<R>(&self, column: usize, cell: ColumnCell, f: impl FnOnce(&SqliteValue) -> R) -> R {
        // A length's cell is an integer or NULL, which `Row::with_value`
        // builds from the cell alone.
        let input = self.inputs[column];
        if input.inner {
            self.inner.with_value(input.column, cell, f)
        } else {
            self.outer.with_value(input.column, cell, f)
        }
    }

    /// A joined row always decodes (the join's min / max are rare enough).
    fn undecoded_text(&mut self, _column: usize) -> Result<Option<&[u8]>> {
        Ok(None)
    }
}

/// Whether a row's stored TEXT `text` replaces `best` as the `wanted` extreme
/// (`Greater` for `max`, `Less` for `min`), as `cmp_binary_in` orders a UTF-8
/// database's values: numbers before text before blobs, two texts by their
/// bytes (bd-0z5f0). A tie keeps `best`, as the decoding path does.
#[inline]
fn text_replaces(best: Option<&SqliteValue>, text: &[u8], wanted: Ordering) -> bool {
    let order = match best {
        None => return true,
        Some(SqliteValue::Text(best)) => text.cmp(best.as_bytes_direct()),
        Some(SqliteValue::Blob(_)) => Ordering::Less,
        Some(_) => Ordering::Greater,
    };
    order == wanted
}

/// Fold a row's stored TEXT `text` into a `min` (`wanted` `Less`) or `max`
/// (`Greater`): when it replaces the best, it becomes a value as the decoder
/// makes one. Out of line, as [`Row::undecoded_text`] is, so [`fold_row`]
/// stays small for the aggregates that never reach it.
#[inline(never)]
fn fold_text_extreme(best: &mut Option<SqliteValue>, text: &[u8], wanted: Ordering) {
    if text_replaces(best.as_ref(), text, wanted) {
        *best = Some(SqliteValue::Text(SmallText::from_bytes(text)));
    }
}

/// Fold one row into `states`. `Ok(false)`: a sum met a value it does not
/// add exactly, which declines the plan. Forced inline into the leaf loop, as
/// it was before the loop became [`for_each_leaf_row`].
#[allow(clippy::inline_always)]
#[inline(always)]
fn fold_row(
    aggregates: &[ParallelAggregate],
    states: &mut [AggState],
    row: &mut impl PlanCells,
) -> Result<bool> {
        for (state, agg) in states.iter_mut().zip(aggregates) {
            match (state, *agg) {
                (AggState::Count(n), ParallelAggregate::CountStar) => *n += 1,
                (AggState::Count(n), ParallelAggregate::Count(column)) => {
                    if !matches!(row.cell(column)?, ColumnCell::Null) {
                        *n += 1;
                    }
                }
                (
                    AggState::Sum {
                        seen,
                        total,
                        high,
                        low,
                    },
                    ParallelAggregate::Sum(column),
                ) => match row.cell(column)? {
                    ColumnCell::Null => {}
                    ColumnCell::Int(v) => {
                        *seen = true;
                        *total += i128::from(v);
                        *high = (*high).max(*total);
                        *low = (*low).min(*total);
                    }
                    // A REAL, or a TEXT or BLOB that sum() coerces: the
                    // serial sum depends on the order of its additions.
                    ColumnCell::Float(_) | ColumnCell::Wide => return Ok(false),
                },
                (AggState::Min(best), ParallelAggregate::Min(column)) => {
                    // bd-0z5f0: stored text is compared where it lies and
                    // made a value, as the decoder makes it, only when it is
                    // the new minimum.
                    if let Some(text) = row.undecoded_text(column)? {
                        fold_text_extreme(best, text, Ordering::Less);
                        continue;
                    }
                    let cell = row.cell(column)?;
                    // Two integers order as cmp_binary_in orders them.
                    if let ColumnCell::Int(v) = cell
                        && let Some(SqliteValue::Integer(b)) = best
                    {
                        if v < *b {
                            *b = v;
                        }
                    } else if !matches!(cell, ColumnCell::Null) {
                        row.with_value(column, cell, |value| {
                            if best.as_ref().is_none_or(|b| {
                                value.cmp_binary_in(b, TextEncoding::Utf8) == Ordering::Less
                            }) {
                                *best = Some(value.clone());
                            }
                        });
                    }
                }
                (AggState::Max(best), ParallelAggregate::Max(column)) => {
                    if let Some(text) = row.undecoded_text(column)? {
                        fold_text_extreme(best, text, Ordering::Greater);
                        continue;
                    }
                    let cell = row.cell(column)?;
                    if let ColumnCell::Int(v) = cell
                        && let Some(SqliteValue::Integer(b)) = best
                    {
                        if v > *b {
                            *b = v;
                        }
                    } else if !matches!(cell, ColumnCell::Null) {
                        row.with_value(column, cell, |value| {
                            if best.as_ref().is_none_or(|b| {
                                value.cmp_binary_in(b, TextEncoding::Utf8) == Ordering::Greater
                            }) {
                                *best = Some(value.clone());
                            }
                        });
                    }
                }
                _ => unreachable!("states follow the plan's aggregates"),
            }
        }
    Ok(true)
}

/// [`fold_row`] for an ordered plan (bd-f5922): each `sum`, `total` and
/// `avg` adds the value the serial `Column` reads through the serial loop's
/// own accumulator, the rows arriving in rowid order; `count`, `min` and
/// `max` fold as [`fold_row`] folds them. A loop of its own, so the
/// unordered plans' leaf loop keeps its code (folded into it, the ordered
/// arm cost them 8 instructions a row).
#[inline]
fn fold_ordered_row(
    aggregates: &[ParallelAggregate],
    states: &mut [OrderedState],
    row: &mut impl PlanCells,
) -> Result<bool> {
    for (state, agg) in states.iter_mut().zip(aggregates) {
        match (state, *agg) {
            (OrderedState::Sum { sum, count, .. }, ParallelAggregate::Sum(column)) => {
                let counted = match row.cell(column)? {
                    ColumnCell::Null => false,
                    ColumnCell::Int(v) => sum.add_value(&SqliteValue::Integer(v)),
                    ColumnCell::Float(v) => sum.add_value(&SqliteValue::Float(v)),
                    cell @ ColumnCell::Wide => {
                        row.with_value(column, cell, |value| sum.add_value(value))
                    }
                };
                if counted {
                    *count += 1;
                }
            }
            (OrderedState::Plain(state), agg) => {
                if !fold_row(
                    std::slice::from_ref(&agg),
                    std::slice::from_mut(state),
                    row,
                )? {
                    return Ok(false);
                }
            }
            (OrderedState::Sum { .. }, _) => {
                unreachable!("an ordered sum's aggregate is a sum of its column")
            }
        }
    }
    Ok(true)
}

/// Copy a payload that continues on overflow pages into `payload`.
fn reassemble_payload(
    reader: &SnapshotPageReader,
    usable_size: u32,
    cell: &CellRef,
    page: &[u8],
    first: PageNumber,
    payload: &mut Vec<u8>,
    overflow: &mut SnapshotPageBuf,
) -> Result<()> {
    let total = usize::try_from(cell.payload_size).unwrap_or(usize::MAX);
    let per_page = usize::try_from(usable_size).unwrap_or(0).saturating_sub(4);
    if per_page == 0 {
        return Err(FrankenError::DatabaseCorrupt {
            detail: format!("usable size {usable_size} holds no overflow content"),
        });
    }
    payload.clear();
    payload.extend_from_slice(cell.local_payload(page));
    let mut next = Some(first);
    while payload.len() < total {
        let Some(page_no) = next else {
            return Err(FrankenError::DatabaseCorrupt {
                detail: "overflow chain ends before the payload".to_owned(),
            });
        };
        let bytes = cell::usable_prefix(reader.read_page(page_no, overflow)?, usable_size);
        if bytes.len() < 4 {
            return Err(FrankenError::DatabaseCorrupt {
                detail: format!("overflow page {} is too short", page_no.get()),
            });
        }
        next = PageNumber::new(u32::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]));
        let take = (total - payload.len()).min(per_page).min(bytes.len() - 4);
        if take == 0 {
            return Err(FrankenError::DatabaseCorrupt {
                detail: format!("overflow page {} holds no content", page_no.get()),
            });
        }
        payload.extend_from_slice(&bytes[4..4 + take]);
    }
    Ok(())
}

/// One row being folded: its record and the plan columns decoded so far.
struct Row<'a> {
    sources: &'a [ColumnSource],
    shape: &'a TableShape,
    rowid: i64,
    record: &'a [u8],
    layout: &'a RecordColumnTable,
    cells: &'a mut [Option<ColumnCell>],
    wide: &'a mut [SqliteValue],
    includes_rowid_alias: &'a mut Option<bool>,
}

impl<'a> Row<'a> {
    /// Plan column `column`, decoded as the serial `Column` opcode decodes it.
    /// Forced inline so that the cache check runs in each caller: LLVM kept
    /// it a call under `#[inline]`, which cost a call frame per row.
    #[allow(clippy::inline_always)]
    #[inline(always)]
    fn cell(&mut self, column: usize) -> Result<ColumnCell> {
        if let Some(cell) = self.cells[column] {
            return Ok(cell);
        }
        let cell = self.decode(column)?;
        self.cells[column] = Some(cell);
        Ok(cell)
    }

    /// `f` of plan column `column`'s value, `cell` being its cell: a scalar's
    /// value is built here, a wide one's is borrowed from its slot. Forced
    /// inline: once the ordered plans' fold (bd-f5922) instantiated it again,
    /// LLVM kept the min / max instantiation a call, which cost the unordered
    /// plans' leaf loop 6 to 23 instructions a row.
    #[allow(clippy::inline_always)]
    #[inline(always)]
    fn with_value<R>(&self, column: usize, cell: ColumnCell, f: impl FnOnce(&SqliteValue) -> R) -> R {
        match cell {
            ColumnCell::Null => f(&SqliteValue::Null),
            ColumnCell::Int(v) => f(&SqliteValue::Integer(v)),
            ColumnCell::Float(v) => f(&SqliteValue::Float(v)),
            ColumnCell::Wide => f(&self.wide[column]),
        }
    }

    /// The cell of `value` for plan column `column`; a TEXT or BLOB goes to
    /// the column's wide slot.
    fn hold(&mut self, column: usize, value: SqliteValue) -> ColumnCell {
        match value {
            SqliteValue::Null => ColumnCell::Null,
            SqliteValue::Integer(v) => ColumnCell::Int(v),
            SqliteValue::Float(v) => ColumnCell::Float(v),
            wide => {
                self.wide[column] = wide;
                ColumnCell::Wide
            }
        }
    }

    fn decode(&mut self, column: usize) -> Result<ColumnCell> {
        let (idx, real) = match self.sources[column] {
            ColumnSource::Rowid => return Ok(ColumnCell::Int(self.rowid)),
            ColumnSource::Declared { idx, real } => (idx, real),
        };
        let Some((payload_idx, col)) = self.stored_column(idx)? else {
            // Past the record's end: the value ALTER TABLE ADD COLUMN gave it.
            let value = self.shape.defaults.get(idx).cloned().flatten();
            return Ok(self.hold(column, value.unwrap_or(SqliteValue::Null)));
        };
        // NULL, the reserved serial types and a NaN REAL read as NULL here
        // as in the general decoder; TEXT and BLOB take the general decoder.
        Ok(match decode_numeric_column_from_offset(self.record, &col) {
            Some(NumericColumnValue::Integer(stored)) if real => ColumnCell::Float(stored as f64),
            Some(NumericColumnValue::Integer(stored)) => ColumnCell::Int(stored),
            Some(NumericColumnValue::Float(v)) => ColumnCell::Float(v),
            Some(NumericColumnValue::Null) => ColumnCell::Null,
            None => {
                return Err(FrankenError::DatabaseCorrupt {
                    detail: format!("record of row {} is shorter than its header", self.rowid),
                });
            }
            Some(NumericColumnValue::NonNumeric) => {
                let value = decode_column_from_offset_with_encoding(
                    self.record,
                    &col,
                    TextEncoding::Utf8,
                    false,
                )
                .ok_or_else(|| FrankenError::DatabaseCorrupt {
                    detail: format!("failed to decode column {payload_idx} of row {}", self.rowid),
                })?;
                self.hold(column, value)
            }
        })
    }

    /// The stored bytes of plan column `column` when the record stores it as
    /// TEXT and it is not decoded yet (bd-0z5f0): what a `min` or `max`
    /// compares in place. A UTF-8 database's TEXT orders by these bytes, and
    /// decodes to them (`SmallText::from_bytes` keeps invalid UTF-8 byte for
    /// byte). `None` for every other column, value or row. Kept out of line
    /// so [`fold_row`], which every plan's leaf loop inlines, stays as small
    /// as the aggregates that never reach it need.
    #[inline(never)]
    fn undecoded_text(&mut self, column: usize) -> Result<Option<&'a [u8]>> {
        let ColumnSource::Declared { idx, .. } = self.sources[column] else {
            return Ok(None);
        };
        if self.cells[column].is_some() {
            return Ok(None);
        }
        let Some((_, col)) = self.stored_column(idx)? else {
            return Ok(None);
        };
        if col.serial_type < 13 || col.serial_type % 2 == 0 {
            return Ok(None);
        }
        column_bytes(self.record, &col, self.rowid).map(Some)
    }

    /// Where declared column `idx` sits in this row's record: its payload
    /// slot and offsets, or `None` past the end of a record ALTER TABLE ADD
    /// COLUMN left short.
    #[allow(clippy::inline_always)]
    #[inline(always)]
    fn stored_column(&mut self, idx: usize) -> Result<Option<(usize, ColumnOffset)>> {
        let shape = self.shape;
        let includes_alias = match shape.ipk_col_idx {
            None => false,
            Some(ipk) => {
                if let Some(known) = *self.includes_rowid_alias {
                    known
                } else {
                    let (mut includes, slot) = payload_rowid_alias_header_verdict(
                        self.layout,
                        ipk,
                        shape.table_column_count,
                        shape.first_not_null_non_ipk_col,
                    );
                    if let Some(slot) = slot {
                        // A short record whose slot holds an integer stores
                        // the alias exactly when that integer is the rowid.
                        let bytes = column_bytes(self.record, &slot, self.rowid)?;
                        includes = matches!(
                            decode_scalar_value(slot.serial_type, bytes),
                            Some(SqliteValue::Integer(v)) if v == self.rowid
                        );
                    }
                    *self.includes_rowid_alias = Some(includes);
                    includes
                }
            }
        };
        let payload_idx = storage_payload_column_index(
            idx,
            shape.ipk_col_idx,
            includes_alias,
            shape.record_slots.as_deref(),
        );
        Ok(self
            .layout
            .column_offset(payload_idx)
            .copied()
            .map(|col| (payload_idx, col)))
    }

    /// The WHERE's truth value for this row: `None` is SQL's unknown.
    fn eval(&mut self, predicate: &ScanPredicate) -> Result<Option<bool>> {
        Ok(match predicate {
            ScanPredicate::Compare {
                column,
                op,
                literal,
                literal_left,
                p5,
            } => {
                let cell = self.cell(*column)?;
                match (cell, literal) {
                    (ColumnCell::Null, _) | (_, SqliteValue::Null) => None,
                    // Two integers, as compare_for_where orders them unless
                    // the comparison's affinity is TEXT.
                    (ColumnCell::Int(v), SqliteValue::Integer(l))
                        if *p5 & SQLITE_AFF_MASK != SQLITE_AFF_TEXT =>
                    {
                        Some(op.holds(if *literal_left { l.cmp(&v) } else { v.cmp(l) }))
                    }
                    _ => self.with_value(*column, cell, |value| {
                        let ord = if *literal_left {
                            compare_for_where(literal, value, *p5, TextEncoding::Utf8)
                        } else {
                            compare_for_where(value, literal, *p5, TextEncoding::Utf8)
                        };
                        ord.map(|ord| op.holds(ord))
                    }),
                }
            }
            ScanPredicate::IsNull { column, negated } => {
                Some(matches!(self.cell(*column)?, ColumnCell::Null) != *negated)
            }
            ScanPredicate::And(left, right) => match self.eval(left)? {
                Some(false) => Some(false),
                left => match (left, self.eval(right)?) {
                    (_, Some(false)) => Some(false),
                    (Some(true), Some(true)) => Some(true),
                    _ => None,
                },
            },
            ScanPredicate::Or(left, right) => match self.eval(left)? {
                Some(true) => Some(true),
                left => match (left, self.eval(right)?) {
                    (_, Some(true)) => Some(true),
                    (Some(false), Some(false)) => Some(false),
                    _ => None,
                },
            },
        })
    }
}

/// The bytes of column `col` of `record`, which must hold them.
fn column_bytes<'r>(record: &'r [u8], col: &ColumnOffset, rowid: i64) -> Result<&'r [u8]> {
    usize::try_from(col.body_offset)
        .ok()
        .zip(column_payload_end(col))
        .and_then(|(start, end)| record.get(start..end))
        .ok_or_else(|| FrankenError::DatabaseCorrupt {
            detail: format!("record of row {rowid} is shorter than its header"),
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key(entry: &IndexEntry) -> i64 {
        match entry.values[0] {
            SqliteValue::Integer(key) => key,
            _ => unreachable!("the tests' keys are integers"),
        }
    }

    fn by_key_then_rowid(a: &IndexEntry, b: &IndexEntry) -> Ordering {
        key(a).cmp(&key(b)).then(a.rowid.cmp(&b.rowid))
    }

    /// bd-w4pr1.13.11.4: the parts `merge_sorted_runs` returns concatenate
    /// to every entry of the runs, each once, in (key, rowid) order, with
    /// several parts once there are enough entries. The runs hold rowid
    /// ranges as a walk's runs of subtrees do, and keys repeat across them:
    /// a merge that cut a run twice at a splitter, dropped the rowid
    /// tie-break or kept the runs' order for equal keys gives another
    /// sequence.
    #[test]
    fn merged_parts_concatenate_to_key_then_rowid_order() {
        for (run_count, per_run, keys, workers) in [
            (1_i64, 10_i64, 3_i64, 8_usize),
            (3, 5, 2, 8),
            (5, 9000, 7, 8),
            (32, 1500, 50, 8),
            (64, 700, 1000, 4),
        ] {
            let runs: Vec<Vec<IndexEntry>> = (0..run_count)
                .map(|r| {
                    let mut run: Vec<IndexEntry> = (1..=per_run)
                        .map(|i| {
                            let rowid = r * per_run + i;
                            IndexEntry {
                                values: smallvec::smallvec![SqliteValue::Integer(
                                    (rowid * 7919) % keys
                                )],
                                blob: smallvec::SmallVec::new(),
                                rowid,
                            }
                        })
                        .collect();
                    run.sort_unstable_by(by_key_then_rowid);
                    run
                })
                .collect();
            let mut expected: Vec<(i64, i64)> = runs
                .iter()
                .flatten()
                .map(|entry| (key(entry), entry.rowid))
                .collect();
            expected.sort_unstable();
            let total = expected.len();
            let parts = merge_sorted_runs(runs, workers, &by_key_then_rowid, &|entry| entry);
            if run_count > 1 && total >= 2 * MERGE_PART_MIN_ENTRIES {
                assert!(parts.len() > 1, "{total} entries in one part");
            }
            let merged: Vec<(i64, i64)> = parts
                .iter()
                .flatten()
                .map(|entry| (key(entry), entry.rowid))
                .collect();
            assert_eq!(merged, expected, "{run_count} runs of {per_run}");
        }
    }

    /// bd-w4pr1.13.11.4: `drop_parts` frees every element of every part
    /// whatever the counts of parts and threads, including no parts, no
    /// threads and more threads than parts (grouping by
    /// `threads.clamp(1, parts)` panics on no parts without its guard).
    #[test]
    fn drop_parts_frees_every_part() {
        for (parts, threads) in [(0_usize, 4_usize), (1, 8), (5, 2), (7, 3), (64, 8), (3, 0)] {
            let token = Arc::new(());
            let held: Vec<Vec<Arc<()>>> = (0..parts)
                .map(|part| (0..=part % 4).map(|_| Arc::clone(&token)).collect())
                .collect();
            assert!(parts == 0 || Arc::strong_count(&token) > 1);
            drop_parts(held, threads);
            assert_eq!(
                Arc::strong_count(&token),
                1,
                "{parts} parts on {threads} threads"
            );
        }
    }
}
