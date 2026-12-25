//! The order a lookup join produces its rows in, held against its ORDER BY
//! (bd-w4pr1.38.9).
//!
//! A join is a nest of loops. When the outer loop walks its table in the
//! order of an index or of the rowids, the joined rows come in that order,
//! and the entries an inner lookup finds for one outer row come in the order
//! of the index's key terms after the ones the lookup pins. If the loops
//! deliver every ORDER BY term, nothing is sorted and a LIMIT ends the join
//! after its last row. If they deliver the first terms only, the rows come in
//! runs that tie on those terms: each run is sorted by the other terms, and a
//! LIMIT ends the join after the run it falls in.
//!
//! The walk decides which of several rows an ORDER BY ties comes first, so
//! the choice among walks follows the one stock's planner makes without
//! sqlite_stat1 data. Where that is a walk of a whole index that looks every
//! row of the table up, one by one, the table is read as it is stored and the
//! joined rows are sorted, with the index's other key terms for tie keys: the
//! rows come in the same order several times sooner.

use std::cmp::{Ordering, Reverse};

use fsqlite_ast::{
    BinaryOp, Expr, JoinConstraint, JoinKind, NullsOrder, OrderingTerm, ResultColumn, SelectCore,
    SelectStatement, SortDirection, TableOrSubquery,
};
use fsqlite_types::opcode::{Opcode, P4};

use super::{
    IndexSchema, JoinColumnResolution, JoinOutputLimit, JoinSorter, MultiJoinLookupPlan,
    MultiJoinStepAccess, OuterLoop, RegisterRow, STOCK_ROWID_TERM, SingleJoinLookupPlan,
    SingleJoinLookupTarget, SortKeySource, StockKeySeek, StockKeyTerm, TableSchema,
    collect_conjunctive_terms, count_anon_placeholders_in_select, emit_join_probe_source,
    emit_join_sorter_output, emit_ordered_index_walk_start, expr_contains_function_call,
    expr_max_join_table_index, expr_references_scan, extract_index_equality_prefix_exprs,
    index_column_position, index_partial_predicate_is_covered_by_query_conjuncts,
    index_stores_every_column, index_stores_expr_columns, join_order_output_slot,
    join_order_term_collation, join_outer_filter_terms, join_qualifier_matches,
    ordered_scan_key_bounds, outer_index_covering_columns, resolve_join_column_ref,
    resolve_join_output_count, resolve_outer_equality_seek_terms, resolve_single_join_lookup_plan,
    stock_index_scan_cost, stock_index_terms, stock_key_seek, stock_table_scan_cost,
    strip_collate_wrappers,
};
use crate::{Label, ProgramBuilder};

/// How the two-table lookup join `plan` delivers the ORDER BY of `stmt`, with
/// `tables` in loop order.
pub(super) fn order_lookup_join<'t>(
    stmt: &'t SelectStatement,
    columns: &'t [ResultColumn],
    where_clause: Option<&Expr>,
    tables: &[(&'t TableSchema, Option<&str>); 2],
    plan: &SingleJoinLookupPlan<'t>,
) -> OrderedJoin<'t> {
    if !can_order(stmt) {
        return OrderedJoin::unordered(StockKeySeek::Weak);
    }
    let [(driver, driver_alias), inner] = *tables;
    let row_terms = join_outer_filter_terms(where_clause, plan);
    let driver_filter = conjunction_without(&row_terms, inner);
    let inner_rows = match &plan.lookup_target {
        SingleJoinLookupTarget::Rowid => LevelRows::One,
        SingleJoinLookupTarget::Index(index) if !plan.numeric_text_walk => {
            LevelRows::of_index(index, inner.0, 1 + plan.extra_keys.len(), true)
        }
        SingleJoinLookupTarget::Index(_) | SingleJoinLookupTarget::Auto { .. } => {
            LevelRows::Unordered
        }
    };
    let driver_is_sought = resolve_outer_equality_seek_terms(
        row_terms.clone(),
        driver,
        driver_alias,
        Some(inner),
        None,
    )
    .is_some();
    let out_col_count = resolve_join_output_count(columns, tables);
    JoinLoops {
        tables,
        driver_filter: driver_filter.as_ref(),
        driver_is_sought,
        reads_index_alone: &|index| {
            outer_index_covering_columns(
                stmt,
                columns,
                out_col_count,
                where_clause,
                tables,
                plan,
                &[],
                index,
            )
            .is_some()
        },
        row_terms: &row_terms,
        inner: vec![inner_rows],
    }
    .deliver(stmt, columns)
}

/// How the chain of lookups `plan` delivers the ORDER BY of `stmt`, with
/// `tables` in loop order. `driver_terms` are the conjuncts that read no table
/// but the first, and `driver_is_sought` says whether an equality among them
/// seeks it.
pub(super) fn order_lookup_chain<'t>(
    stmt: &'t SelectStatement,
    columns: &'t [ResultColumn],
    tables: &[(&'t TableSchema, Option<&str>)],
    plan: &MultiJoinLookupPlan<'t>,
    driver_terms: &[&Expr],
    driver_is_sought: bool,
) -> OrderedJoin<'t> {
    if !can_order(stmt) {
        return OrderedJoin::unordered(StockKeySeek::Weak);
    }
    let inner = plan
        .steps
        .iter()
        .zip(&tables[1..])
        .map(|(step, (table, _))| match &step.access {
            MultiJoinStepAccess::Scan => LevelRows::of_rowids(table, false),
            MultiJoinStepAccess::Lookup(lookup) => match &lookup.lookup_target {
                SingleJoinLookupTarget::Rowid => LevelRows::One,
                SingleJoinLookupTarget::Index(index) => LevelRows::of_index(index, table, 1, false),
                SingleJoinLookupTarget::Auto { .. } => LevelRows::Unordered,
            },
        })
        .collect();
    let mut row_terms = plan.where_terms.clone();
    for step in &plan.steps {
        if step.join_kind == JoinKind::Inner {
            row_terms.extend(&step.on_residual);
        }
    }
    let driver_filter = conjunction(driver_terms.iter().copied());
    JoinLoops {
        tables,
        driver_filter: driver_filter.as_ref(),
        driver_is_sought,
        reads_index_alone: &|_| false,
        row_terms: &row_terms,
        inner,
    }
    .deliver(stmt, columns)
}

/// The plan that drives an inner join from its second table, where the
/// written order would sort every joined row and the other delivers at least
/// the first terms of the ORDER BY: `FROM cust c JOIN ord o ON c.id =
/// o.cust_id ORDER BY o.day DESC LIMIT 20` walks `ord` by an index on `day`
/// and looks the customer of each row up, as stock does. Without the LIMIT it
/// scans `ord` and sorts, which reads the tables no slower and leaves the rows
/// in stock's order.
///
/// Only where each row of the second table has at most one match, so the join
/// reads no more rows than in the written order, and where the WHERE does not
/// seek the first table better.
pub(super) fn swapped_lookup_plan_in_order<'t>(
    stmt: &'t SelectStatement,
    columns: &'t [ResultColumn],
    where_clause: Option<&Expr>,
    left: (&'t TableSchema, Option<&'t str>),
    right: (&'t TableSchema, Option<&'t str>),
    on_expr: &'t Expr,
    written: &SingleJoinLookupPlan<'t>,
) -> Option<SingleJoinLookupPlan<'t>> {
    if !can_order(stmt) || written.join_kind != JoinKind::Inner {
        return None;
    }
    let swapped = resolve_single_join_lookup_plan(
        right.0,
        right.1,
        left.0,
        left.1,
        JoinKind::Inner,
        Some(on_expr),
    )?;
    let one_match = match &swapped.lookup_target {
        SingleJoinLookupTarget::Rowid => true,
        SingleJoinLookupTarget::Index(index) => {
            index.is_unique
                && !swapped.numeric_text_walk
                && 1 + swapped.extra_keys.len() >= index.key_term_count()
        }
        SingleJoinLookupTarget::Auto { .. } => false,
    };
    if !one_match {
        return None;
    }
    let as_written = order_lookup_join(stmt, columns, where_clause, &[left, right], written);
    if as_written.delivered > 0 || as_written.driver.is_some() {
        return None;
    }
    let as_swapped = order_lookup_join(stmt, columns, where_clause, &[right, left], &swapped);
    (as_swapped.driver.is_some() && as_swapped.driver_seek >= as_written.driver_seek)
        .then_some(swapped)
}

/// Whether the loops of a join of `stmt` may be run for its ORDER BY. The
/// values that bound a walk are read before the loops, out of turn for
/// unnumbered parameters, and an index hint is not weighed here.
fn can_order(stmt: &SelectStatement) -> bool {
    let SelectCore::Select {
        from: Some(from), ..
    } = &stmt.body.select
    else {
        return false;
    };
    let hinted = |source: &TableOrSubquery| {
        matches!(
            source,
            TableOrSubquery::Table {
                index_hint: Some(_),
                ..
            }
        )
    };
    !stmt.order_by.is_empty()
        && !hinted(&from.source)
        && !from.joins.iter().any(|join| hinted(&join.table))
        && count_anon_placeholders_in_select(stmt) == 0
}

/// Whether stock counts `index` as storing every column of `table` that the
/// join `stmt` reads.
fn stock_index_covers_join(
    index: &IndexSchema,
    stmt: &SelectStatement,
    columns: &[ResultColumn],
    (table, alias): (&TableSchema, Option<&str>),
) -> bool {
    let SelectCore::Select {
        from: Some(from),
        where_clause,
        ..
    } = &stmt.body.select
    else {
        return false;
    };
    let stores = |expr: &Expr| index_stores_expr_columns(expr, table, alias, index);
    columns.iter().all(|column| match column {
        ResultColumn::Expr { expr, .. } => stores(expr),
        ResultColumn::Star => index_stores_every_column(index, table),
        ResultColumn::TableStar(name) => {
            !join_qualifier_matches(Some(&name.name), table, alias)
                || index_stores_every_column(index, table)
        }
    }) && where_clause.as_deref().is_none_or(stores)
        && from.joins.iter().all(|join| match &join.constraint {
            Some(JoinConstraint::On(on_expr)) => stores(on_expr),
            Some(JoinConstraint::Using(_)) | None => true,
        })
        && stmt.order_by.iter().all(|term| stores(&term.expr))
}

/// The conjunction of the `terms` that do not read the table `other`.
pub(super) fn conjunction_without(
    terms: &[&Expr],
    (other, other_alias): (&TableSchema, Option<&str>),
) -> Option<Expr> {
    conjunction(
        terms
            .iter()
            .copied()
            .filter(|term| !expr_references_scan(term, other, other_alias)),
    )
}

/// The AND of `terms`, if there are any.
pub(super) fn conjunction<'e>(terms: impl Iterator<Item = &'e Expr>) -> Option<Expr> {
    terms.cloned().reduce(|left, right| Expr::BinaryOp {
        span: left.span(),
        left: Box::new(left),
        op: BinaryOp::And,
        right: Box::new(right),
    })
}

/// The rows a loop of a join visits for one row of the loops outside it.
enum LevelRows<'t> {
    /// At most one.
    One,
    /// Any number, in no order an ORDER BY can use.
    Unordered,
    /// The rows of a walk, in its order.
    Walk(LevelWalk<'t>),
}

/// The order of a walk over an index or a table's rowids.
struct LevelWalk<'t> {
    terms: Vec<StockKeyTerm<'t>>,
    /// The leading terms that hold one value throughout the walk.
    pinned: usize,
    /// The number of leading terms that tell any two entries apart as long
    /// as none of them is NULL.
    unique: Option<usize>,
    /// Whether the loop can run the walk backwards.
    reversible: bool,
}

impl<'t> LevelRows<'t> {
    /// The entries of `index` whose first `pinned` key terms equal the values
    /// they are looked up by.
    fn of_index(
        index: &'t IndexSchema,
        table: &'t TableSchema,
        pinned: usize,
        reversible: bool,
    ) -> Self {
        if index.is_unique && pinned >= index.key_term_count() {
            return Self::One;
        }
        stock_index_terms(index, table).map_or(Self::Unordered, |terms| {
            Self::Walk(LevelWalk {
                terms,
                pinned,
                unique: index.is_unique.then(|| index.key_term_count()),
                reversible,
            })
        })
    }

    /// All rows of `table`, by rowid.
    fn of_rowids(table: &TableSchema, reversible: bool) -> Self {
        if table.without_rowid {
            return Self::Unordered;
        }
        Self::Walk(LevelWalk {
            terms: vec![STOCK_ROWID_TERM],
            pinned: 0,
            unique: Some(1),
            reversible,
        })
    }
}

/// An ORDER BY term, read against the tables of the join in loop order.
struct OrderTerm<'t> {
    /// The last table it reads.
    level: usize,
    /// The column of that table it is, if it is nothing more than one.
    key: Option<SortKeySource>,
    collation: &'t str,
    descending: bool,
    /// NULLs are where an index has them: first ascending, last descending.
    nulls_as_indexed: bool,
    changes: TermChange,
}

/// When the value of an ORDER BY term may change from one joined row to the
/// next.
#[derive(Clone, Copy, PartialEq, Eq)]
enum TermChange {
    /// Never: the WHERE pins it.
    Never,
    /// With a row of the tables it reads.
    WithItsRows,
    /// Whenever it is evaluated, as a function's may.
    Anytime,
}

/// What a result column of a join is computed from.
enum OutputSource<'a> {
    /// A column a `*` or `table.*` lists, by table and position.
    Listed(usize, usize),
    Written(&'a Expr),
}

fn output_source<'a>(
    slot: usize,
    columns: &'a [ResultColumn],
    tables: &[(&TableSchema, Option<&str>)],
) -> Option<OutputSource<'a>> {
    let mut start = 0;
    for column in columns {
        match column {
            ResultColumn::Expr { expr, .. } => {
                if start == slot {
                    return Some(OutputSource::Written(expr));
                }
                start += 1;
            }
            ResultColumn::Star | ResultColumn::TableStar(_) => {
                for (level, (table, alias)) in tables.iter().enumerate() {
                    if let ResultColumn::TableStar(name) = column
                        && !join_qualifier_matches(Some(&name.name), table, *alias)
                    {
                        continue;
                    }
                    let position = slot.checked_sub(start)?;
                    if position < table.columns.len() {
                        return Some(OutputSource::Listed(level, position));
                    }
                    start += table.columns.len();
                }
            }
        }
    }
    None
}

fn column_key(table: &TableSchema, position: usize) -> SortKeySource {
    if table.columns[position].is_ipk {
        SortKeySource::Rowid
    } else {
        SortKeySource::Column(position)
    }
}

fn same_column(left: &SortKeySource, right: &SortKeySource) -> bool {
    match (left, right) {
        (SortKeySource::Column(left), SortKeySource::Column(right)) => left == right,
        (SortKeySource::Rowid, SortKeySource::Rowid) => true,
        _ => false,
    }
}

impl<'t> OrderTerm<'t> {
    fn new(
        term: &'t OrderingTerm,
        columns: &'t [ResultColumn],
        tables: &[(&'t TableSchema, Option<&str>)],
        row_terms: &[&Expr],
    ) -> Self {
        let last = tables.len() - 1;
        let out_col_count = resolve_join_output_count(columns, tables);
        let source = join_order_output_slot(&term.expr, columns, out_col_count, tables)
            .and_then(|slot| output_source(slot, columns, tables))
            .unwrap_or(OutputSource::Written(&term.expr));
        let (level, key, changes) = match source {
            OutputSource::Listed(level, position) => (
                level,
                Some(column_key(tables[level].0, position)),
                TermChange::WithItsRows,
            ),
            OutputSource::Written(expr) => match strip_collate_wrappers(expr) {
                Expr::Column(column, _) => {
                    match resolve_join_column_ref(column.table.as_deref(), &column.column, tables) {
                        Ok(JoinColumnResolution::HiddenRowid(level)) => (
                            level as usize,
                            Some(SortKeySource::Rowid),
                            TermChange::WithItsRows,
                        ),
                        Ok(JoinColumnResolution::Column(level, position)) => {
                            let level = level as usize;
                            let key = column_key(tables[level].0, position);
                            (level, Some(key), TermChange::WithItsRows)
                        }
                        // The emitter reports the unknown or ambiguous name.
                        Err(_) => (last, None, TermChange::Anytime),
                    }
                }
                expr => {
                    let changes = if expr_contains_function_call(expr) {
                        TermChange::Anytime
                    } else {
                        TermChange::WithItsRows
                    };
                    (expr_max_join_table_index(expr, tables), None, changes)
                }
            },
        };
        let collation = join_order_term_collation(term, columns, out_col_count, tables);
        let (table, alias) = tables[level];
        let is_pinned = key.as_ref().is_some_and(|key| {
            let term = StockKeyTerm {
                key: key.clone(),
                collation,
                descending: false,
                nullable: false,
            };
            stock_key_seek(row_terms, &term, table, alias) >= StockKeySeek::Is
        });
        let descending = term.direction == Some(SortDirection::Desc);
        Self {
            level,
            key,
            collation,
            descending,
            nulls_as_indexed: match term.nulls {
                None => true,
                Some(NullsOrder::First) => !descending,
                Some(NullsOrder::Last) => descending,
            },
            changes: if is_pinned {
                TermChange::Never
            } else {
                changes
            },
        }
    }

    /// Whether every joined row holds the same value of it.
    fn is_constant(&self) -> bool {
        self.changes == TermChange::Never
    }

    fn is_key(&self, key: &StockKeyTerm<'_>) -> bool {
        self.key
            .as_ref()
            .is_some_and(|column| same_column(column, &key.key))
            && self.collation.eq_ignore_ascii_case(key.collation)
    }
}

/// How far the loops of a join deliver its ORDER BY.
struct Delivery {
    /// The leading ORDER BY terms the rows come in the order of.
    terms: usize,
    /// How many of them the driving table's rows deliver where the loops inside
    /// it add none; 0 where these go on.
    settled: usize,
    /// The terms among them, by position, that the walk of the driving table
    /// orders: rows that agree on these are one run.
    run_terms: Vec<usize>,
    /// The loops that walk backwards for it.
    backwards: Vec<bool>,
}

impl Delivery {
    fn new<'r, 't: 'r>(
        order: &[OrderTerm<'_>],
        levels: impl Iterator<Item = &'r LevelRows<'t>>,
    ) -> Self {
        let mut delivery = Self {
            terms: 0,
            settled: 0,
            run_terms: Vec::new(),
            backwards: Vec::new(),
        };
        let mut every_row_told_apart = true;
        for (level, rows) in levels.enumerate() {
            delivery.backwards.push(false);
            if !every_row_told_apart {
                continue;
            }
            every_row_told_apart = delivery.extend(order, level, rows);
            if level == 0 && (!every_row_told_apart || delivery.terms == order.len()) {
                delivery.settled = delivery.terms;
            }
        }
        if every_row_told_apart {
            // No two rows tie on the terms so far, so the rest cannot
            // reorder them.
            delivery.terms = order.len();
        }
        delivery
    }

    /// Add the terms the loop at `level` delivers, given that the terms so
    /// far tell the rows of the loops outside it apart. Returns whether they
    /// now tell the rows of this loop apart too.
    fn extend(&mut self, order: &[OrderTerm<'_>], level: usize, rows: &LevelRows<'_>) -> bool {
        let walk = match rows {
            LevelRows::One => return true,
            LevelRows::Unordered => None,
            LevelRows::Walk(walk) => Some(walk),
        };
        let holds_one_value = |term: &OrderTerm<'_>| {
            term.is_constant()
                || (term.changes == TermChange::WithItsRows && term.level < level)
                || (term.level == level
                    && walk.is_some_and(|walk| {
                        walk.terms[..walk.pinned].iter().any(|key| term.is_key(key))
                    }))
        };
        let next_term = |from: usize| {
            from + order[from..]
                .iter()
                .take_while(|term| holds_one_value(term))
                .count()
        };
        self.terms = next_term(self.terms);
        let Some(walk) = walk else {
            return false;
        };
        let mut backwards = None;
        let mut may_be_null = false;
        for (position, key) in walk.terms.iter().enumerate().skip(walk.pinned) {
            if walk.unique == Some(position) && !may_be_null {
                return true;
            }
            let Some(term) = order.get(self.terms) else {
                return false;
            };
            let against_key = term.descending != key.descending;
            if term.level != level
                || !term.is_key(key)
                || !term.nulls_as_indexed
                || backwards.is_some_and(|backwards| backwards != against_key)
                || (against_key && !walk.reversible)
            {
                return false;
            }
            backwards = Some(against_key);
            self.backwards[level] = against_key;
            may_be_null |= key.nullable;
            if level == 0 {
                self.run_terms.push(self.terms);
            }
            self.terms = next_term(self.terms + 1);
        }
        // Past its last term, the rowid, no two entries are equal.
        true
    }
}

/// What decides between two ways to read the driving table of a join.
struct WalkRank {
    /// What the WHERE seeks the walk's leading term with.
    leading: StockKeySeek,
    /// The leading terms it holds to one value each.
    sought: usize,
    /// Whether it gives the term after these a range, so that the walk reads
    /// fewer rows than one with the same terms sought.
    narrowed: bool,
    /// [`Delivery::settled`].
    settled: usize,
    /// [`Delivery::terms`].
    terms: usize,
    /// What the walk costs, as stock counts it.
    cost: i16,
}

impl WalkRank {
    /// Whether stock takes this walk rather than `other`.
    ///
    /// A range past the sought terms counts for more than an order the inner
    /// loops have to complete, since the join then looks up fewer rows, and
    /// for less than one the driving table's rows settle by themselves.
    fn beats(&self, other: &Self) -> bool {
        let sought = |rank: &Self| (rank.leading.rank(), rank.sought);
        sought(self)
            .cmp(&sought(other))
            .then_with(|| match (self.narrowed, other.narrowed) {
                (true, false) if other.settled <= self.settled => Ordering::Greater,
                (false, true) if self.settled <= other.settled => Ordering::Less,
                _ => (self.terms, Reverse(self.cost)).cmp(&(other.terms, Reverse(other.cost))),
            })
            .is_gt()
    }
}

/// How the driving table of a join is walked.
pub(super) struct DriverWalk<'t> {
    /// The index walked, with the number of its leading key terms the WHERE
    /// pins; without one, the rowids are.
    pub(super) index: Option<(&'t IndexSchema, usize)>,
    pub(super) backwards: bool,
}

/// What a join's loops deliver of its ORDER BY, and how.
pub(super) struct OrderedJoin<'t> {
    /// The walk that delivers it, or that leaves the rows a sorter ties in the
    /// order stock has them in; without one, the driving table is read as it
    /// is for a join with no ORDER BY.
    pub(super) driver: Option<DriverWalk<'t>>,
    /// The leading ORDER BY terms the rows come in the order of. A sorter
    /// orders them by the rest.
    pub(super) delivered: usize,
    /// The driving table's columns that tell the runs apart that a sorter
    /// orders one by one, each with the P4 it is compared under.
    pub(super) run_keys: Vec<(SortKeySource, P4)>,
    /// The driving table's columns that a sorter orders the rows by which the
    /// ORDER BY ties, in the directions given here.
    pub(super) tie_keys: Vec<StockKeyTerm<'t>>,
    /// Whether the innermost loop of a two-table join walks backwards.
    pub(super) inner_backwards: bool,
    /// The strongest seek the WHERE offers into the driving table.
    pub(super) driver_seek: StockKeySeek,
}

impl OrderedJoin<'_> {
    /// Loops that deliver none of the ORDER BY.
    const fn unordered(driver_seek: StockKeySeek) -> Self {
        Self {
            driver: None,
            delivered: 0,
            run_keys: Vec::new(),
            tie_keys: Vec::new(),
            inner_backwards: false,
            driver_seek,
        }
    }

    /// The loops of a join whose aggregates make one row of all it joins,
    /// which leaves nothing for an ORDER BY of `terms` terms to order.
    pub(super) const fn of_one_row(terms: usize) -> Self {
        let mut one_row = Self::unordered(StockKeySeek::Weak);
        one_row.delivered = terms;
        one_row
    }
}

/// The loops of a join, as far as they decide the order of its rows.
struct JoinLoops<'a, 't> {
    /// The tables in loop order. The first one drives.
    tables: &'a [(&'t TableSchema, Option<&'a str>)],
    /// The conjunction of the terms that read no table but the driving one.
    driver_filter: Option<&'a Expr>,
    /// Whether an equality among them seeks the driving table where no walk is
    /// taken. If none does, its rows are scanned.
    driver_is_sought: bool,
    /// Whether a walk of an index takes the driving rows from its entries and
    /// does not read the table.
    reads_index_alone: &'a dyn Fn(&IndexSchema) -> bool,
    /// Conjuncts that hold for every joined row.
    row_terms: &'a [&'a Expr],
    /// What the loops over the other tables visit.
    inner: Vec<LevelRows<'t>>,
}

impl<'t> JoinLoops<'_, 't> {
    /// How the loops best deliver the ORDER BY of `stmt`, whose result columns
    /// are `columns`.
    ///
    /// The terms the WHERE offers to seek with decide which index is read
    /// before what it delivers does, as in stock: an equality, then an IN
    /// list or a range with both ends. With none of these, any walk that
    /// delivers more of the ORDER BY beats one that delivers less, and among
    /// equals the cheapest, which one end of a range helps an index to be, and
    /// then the newest index is taken. [`WalkRank::beats`] says what a range
    /// past the equalities counts for.
    fn deliver(&self, stmt: &'t SelectStatement, columns: &'t [ResultColumn]) -> OrderedJoin<'t> {
        let (table, alias) = self.tables[0];
        if table.without_rowid {
            return OrderedJoin::unordered(StockKeySeek::Weak);
        }
        let row_terms: Vec<&Expr> = self
            .row_terms
            .iter()
            .copied()
            .filter(|term| !compares_outer_value(term))
            .collect();
        let order: Vec<OrderTerm<'t>> = stmt
            .order_by
            .iter()
            .map(|term| OrderTerm::new(term, columns, self.tables, &row_terms))
            .collect();
        let mut conjuncts = Vec::new();
        if let Some(filter) = self.driver_filter {
            collect_conjunctive_terms(filter, &mut conjuncts);
        }
        let seek = |term: &StockKeyTerm<'_>| stock_key_seek(&conjuncts, term, table, alias);
        let delivery = |driver: &LevelRows<'t>| {
            Delivery::new(&order, std::iter::once(driver).chain(&self.inner))
        };

        let rowid_seek = seek(&STOCK_ROWID_TERM);
        if rowid_seek >= StockKeySeek::Is {
            return self.taken(None, &delivery(&LevelRows::One), &order, rowid_seek);
        }
        let by_rowid = delivery(&LevelRows::of_rowids(table, true));
        // Under a LIMIT a walk in order may end long before it has read the
        // rows one end of a range would spare it.
        let narrows = |seek: StockKeySeek| match seek {
            StockKeySeek::Range => true,
            StockKeySeek::HalfRange => stmt.limit.is_none(),
            _ => false,
        };
        let mut best_rank = WalkRank {
            leading: rowid_seek,
            sought: 0,
            narrowed: false,
            settled: by_rowid.settled,
            terms: by_rowid.terms,
            cost: stock_table_scan_cost(rowid_seek.rows_read()),
        };
        // `None` for an index this join cannot walk as stock would.
        let mut best: Option<(&'t IndexSchema, usize, Option<Delivery>)> = None;
        for index in table.indexes.iter().rev() {
            if !index_partial_predicate_is_covered_by_query_conjuncts(
                index, &conjuncts, table, alias,
            ) {
                continue;
            }
            let Some(terms) = stock_index_terms(index, table) else {
                continue;
            };
            let leading = terms.first().map_or(StockKeySeek::Weak, &seek);
            let sought = terms
                .iter()
                .take_while(|term| seek(term) >= StockKeySeek::Is)
                .count();
            let pinned =
                extract_index_equality_prefix_exprs(index, table, alias, self.driver_filter).len();
            let rows = LevelRows::of_index(index, table, pinned, true);
            let delivery = delivery(&rows);
            let covering = stock_index_covers_join(index, stmt, columns, (table, alias));
            let rank = WalkRank {
                leading,
                sought,
                narrowed: sought > 0 && terms.get(sought).is_some_and(|term| narrows(seek(term))),
                settled: delivery.settled,
                terms: delivery.terms,
                cost: stock_index_scan_cost(table, index, covering, leading.rows_read()),
            };
            if rank.beats(&best_rank) {
                best_rank = rank;
                let walkable = index.has_plain_column_key()
                    && pinned >= sought
                    && leading != StockKeySeek::Members;
                best = Some((index, pinned, walkable.then_some(delivery)));
            }
        }

        let driver_seek = best_rank.leading.rank();
        if let Some((index, pinned, Some(delivery))) = &best
            && delivery.run_terms.is_empty()
            && delivery.terms < order.len()
            && best_rank.narrowed
        {
            // Nothing is delivered, but the range spares the join its rows.
            return OrderedJoin {
                driver: Some(DriverWalk {
                    index: Some((index, *pinned)),
                    backwards: false,
                }),
                ..OrderedJoin::unordered(driver_seek)
            };
        }
        if let Some((index, pinned, Some(delivery))) = &best
            && (!delivery.run_terms.is_empty() || delivery.terms == order.len())
        {
            // Looking up a whole table's rows in an index's order costs
            // several times what a scan and a sort do.
            let looks_every_row_up = stmt.limit.is_none()
                && *pinned == 0
                && index.where_clause.is_none()
                && ordered_scan_key_bounds(self.driver_filter, table, alias, index, 0).is_none()
                && !(self.reads_index_alone)(index);
            if looks_every_row_up && !self.driver_is_sought {
                return self.sorted(index, delivery, driver_seek);
            }
            let walk = DriverWalk {
                index: Some((index, *pinned)),
                backwards: delivery.backwards[0],
            };
            return self.taken(Some(walk), delivery, &order, driver_seek);
        }
        // Either stock walks the rowids too, or what it reads instead is not
        // walked here or delivers nothing. The rowids are the order a scan
        // reads the table in, so walking them costs no more and saves a sort;
        // only an equality seek reads fewer rows.
        if !self.driver_is_sought && !by_rowid.run_terms.is_empty() {
            let walk = DriverWalk {
                index: None,
                backwards: by_rowid.backwards[0],
            };
            return self.taken(Some(walk), &by_rowid, &order, driver_seek);
        }
        self.taken(None, &delivery(&LevelRows::Unordered), &order, driver_seek)
    }

    /// The plan that takes `delivery` from `driver`.
    fn taken(
        &self,
        driver: Option<DriverWalk<'t>>,
        delivery: &Delivery,
        order: &[OrderTerm<'_>],
        driver_seek: StockKeySeek,
    ) -> OrderedJoin<'t> {
        let complete = delivery.terms == order.len();
        if !complete && delivery.run_terms.is_empty() {
            return OrderedJoin::unordered(driver_seek);
        }
        // Between two rows of one driving row the run stays the same, so a
        // sorter takes over from the first term another table decides.
        let delivered = if complete {
            order.len()
        } else {
            order[..delivery.terms]
                .iter()
                .take_while(|term| term.level == 0 || term.is_constant())
                .count()
        };
        let run_keys = if complete {
            Vec::new()
        } else {
            delivery
                .run_terms
                .iter()
                .filter_map(|&position| {
                    let term = &order[position];
                    Some((term.key.clone()?, collation_p4(term.collation)))
                })
                .collect()
        };
        OrderedJoin {
            driver,
            delivered,
            run_keys,
            tie_keys: Vec::new(),
            inner_backwards: self.walks_inner_backwards(delivery),
            driver_seek,
        }
    }

    /// The plan that scans the driving table and sorts every joined row, to
    /// the order of a walk of all of `index`, whose `delivery` it is.
    ///
    /// The rows of one run of that walk come by the index's other key terms
    /// and then by rowid. A sorter keeps the rows its keys tie as they came,
    /// so the direction of the scan settles the rowids, and the rows of one
    /// driving row stay in the order of the loops inside it.
    fn sorted(
        &self,
        index: &'t IndexSchema,
        delivery: &Delivery,
        driver_seek: StockKeySeek,
    ) -> OrderedJoin<'t> {
        let (table, _) = self.tables[0];
        let mut tie_keys = Vec::new();
        let mut scans_backwards = false;
        let terms = stock_index_terms(index, table).unwrap_or_default();
        for term in terms.into_iter().skip(delivery.run_terms.len()) {
            let descending = term.descending != delivery.backwards[0];
            if matches!(term.key, SortKeySource::Rowid) {
                scans_backwards = descending;
                break;
            }
            tie_keys.push(StockKeyTerm { descending, ..term });
        }
        OrderedJoin {
            driver: Some(DriverWalk {
                index: None,
                backwards: scans_backwards,
            }),
            delivered: 0,
            run_keys: Vec::new(),
            tie_keys,
            inner_backwards: self.walks_inner_backwards(delivery),
            driver_seek,
        }
    }

    /// Whether `delivery` has the innermost loop of a two-table join walk
    /// backwards.
    fn walks_inner_backwards(&self, delivery: &Delivery) -> bool {
        self.inner.len() == 1 && delivery.backwards[1]
    }
}

/// Whether `term` compares with the value of an enclosing statement's column,
/// whose affinity can make unequal stored values match it.
fn compares_outer_value(term: &Expr) -> bool {
    matches!(
        term,
        Expr::BinaryOp { left, right, .. }
            if [left, right]
                .iter()
                .any(|side| matches!(side.as_ref(), Expr::BoundOuterValue { .. }))
    )
}

fn collation_p4(collation: &str) -> P4 {
    if collation.eq_ignore_ascii_case("BINARY") {
        P4::None
    } else {
        P4::Collation(collation.to_owned())
    }
}

/// Start the outer loop of a join on a walk of `index`, at the first entry
/// `filter` can accept, and leave the entry's row in `table_cursor`. With
/// `covering`, the columns it lists come from the entry instead, in a register
/// row image, and the table is not read.
#[allow(clippy::too_many_arguments)]
pub(super) fn emit_ordered_driver_start(
    b: &mut ProgramBuilder,
    (index, pinned): (&IndexSchema, usize),
    backwards: bool,
    (table, alias): (&TableSchema, Option<&str>),
    filter: Option<&Expr>,
    table_cursor: i32,
    covering: Option<&[usize]>,
    done: Label,
) -> OuterLoop {
    let cursor = b.alloc_aux_cursor_range(1);
    b.emit_op(
        Opcode::OpenRead,
        cursor,
        index.root_page,
        0,
        P4::Index(index.name.clone()),
        0,
    );
    let mut prefix = extract_index_equality_prefix_exprs(index, table, alias, filter);
    prefix.truncate(pinned);
    let (body, _) = emit_ordered_index_walk_start(
        b,
        cursor,
        index,
        &prefix,
        backwards,
        table,
        alias,
        std::slice::from_ref(table),
        filter,
        done,
    );
    let advance = b.emit_label();
    let covering_row = covering.map(|columns| {
        let image = b.alloc_regs(table.columns.len() as i32);
        for &column in columns {
            if let Some(position) = index_column_position(index, &table.columns[column].name) {
                b.emit_op(
                    Opcode::Column,
                    cursor,
                    position as i32,
                    image + column as i32,
                    P4::None,
                    0,
                );
            }
        }
        image
    });
    let rowid_reg = b.alloc_reg();
    b.emit_op(Opcode::IdxRowid, cursor, rowid_reg, 0, P4::None, 0);
    if covering_row.is_none() {
        b.emit_jump_to_label(
            Opcode::SeekRowid,
            table_cursor,
            rowid_reg,
            advance,
            P4::None,
            0,
        );
    }
    OuterLoop::IndexWalk {
        cursor,
        body,
        advance,
        backwards,
        covering_row: covering_row.map(|image| RegisterRow::with_rowid(image, rowid_reg)),
    }
}

/// The registers and the subroutine that sort a join's rows run by run.
pub(super) struct JoinRuns {
    keys: Vec<(SortKeySource, P4)>,
    /// The keys of the driving row the loop is on.
    current: i32,
    /// The keys of the run in the sorter.
    run: i32,
    /// Whether there is one.
    started: i32,
    /// The subroutine that puts out the sorter's rows, and its return address.
    put_out: Label,
    return_reg: i32,
}

impl JoinRuns {
    /// Set up for the runs `keys` tell apart. Call it before the outer loop.
    pub(super) fn new(b: &mut ProgramBuilder, keys: &[(SortKeySource, P4)]) -> Self {
        let runs = Self {
            keys: keys.to_vec(),
            current: b.alloc_regs(keys.len() as i32),
            run: b.alloc_regs(keys.len() as i32),
            started: b.alloc_reg(),
            put_out: b.emit_label(),
            return_reg: b.alloc_reg(),
        };
        b.emit_op(Opcode::Integer, 0, runs.started, 0, P4::None, 0);
        runs
    }

    /// At a new driving row: if it starts another run, put out the rows of
    /// the one in `sorter` and empty it.
    pub(super) fn emit_driver_row(
        &self,
        b: &mut ProgramBuilder,
        sorter: &JoinSorter<'_>,
        cursor: i32,
        (table, alias): (&TableSchema, Option<&str>),
        outer_row: Option<RegisterRow>,
    ) {
        let another_run = b.emit_label();
        let first_run = b.emit_label();
        let same_run = b.emit_label();
        for (at, (key, _)) in self.keys.iter().enumerate() {
            let target = self.current + at as i32;
            emit_join_probe_source(b, cursor, table, alias, key, target, outer_row);
        }
        b.emit_jump_to_label(Opcode::IfNot, self.started, 1, first_run, P4::None, 0);
        for (at, (_, collation)) in self.keys.iter().enumerate() {
            // NULLs tie, as they do in the ORDER BY.
            b.emit_jump_to_label(
                Opcode::Ne,
                self.run + at as i32,
                self.current + at as i32,
                another_run,
                collation.clone(),
                0x80,
            );
        }
        b.emit_jump_to_label(Opcode::Goto, 0, 0, same_run, P4::None, 0);
        b.resolve_label(another_run);
        b.emit_jump_to_label(Opcode::Gosub, self.return_reg, 0, self.put_out, P4::None, 0);
        b.emit_op(Opcode::ResetSorter, sorter.cursor, 0, 0, P4::None, 0);
        b.resolve_label(first_run);
        for at in 0..self.keys.len() as i32 {
            b.emit_op(
                Opcode::Copy,
                self.current + at,
                self.run + at,
                0,
                P4::None,
                0,
            );
        }
        b.emit_op(Opcode::Integer, 1, self.started, 0, P4::None, 0);
        b.resolve_label(same_run);
    }

    /// After the outer loop: put out the last run and go to `finish`, then
    /// the subroutine itself.
    pub(super) fn emit_last_run(
        &self,
        b: &mut ProgramBuilder,
        sorter: &JoinSorter<'_>,
        out_regs: i32,
        out_col_count: usize,
        limit: Option<JoinOutputLimit>,
        finish: Label,
    ) {
        b.emit_jump_to_label(Opcode::Gosub, self.return_reg, 0, self.put_out, P4::None, 0);
        b.emit_jump_to_label(Opcode::Goto, 0, 0, finish, P4::None, 0);
        b.resolve_label(self.put_out);
        emit_join_sorter_output(b, sorter, out_regs, out_col_count, limit);
        b.emit_op(Opcode::Return, self.return_reg, 0, 0, P4::None, 0);
    }
}
