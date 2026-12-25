//! The index stock reads a single table through (bd-8uxe0).
//!
//! Without sqlite_stat1 data stock's planner takes every index to have the
//! same default row counts. It lists a loop for each run of an index's key
//! terms that the WHERE limits, holds its cost against the loops listed
//! before it, and reads the table through the cheapest
//! (`whereLoopAddBtreeIndex` and `whereLoopInsert` of 3.54.1). A condition no
//! index serves takes no part in that: `a = 1 AND c = 5 AND e <> 2` is read
//! through an index on `(a, c)`, not through an older one on `(a, b)`.
//!
//! The order of the conditions, of the indexes and of the loops decides which
//! of two equally cheap loops stays, so all three are stock's here: the
//! newest index first, and the conditions stock derives from others (the ends
//! of a BETWEEN, the members of an OR) behind the written ones.
//!
//! The loops over the whole table, over a whole index and over the rowids are
//! left out: an index that an equality seeks is cheaper than any of them but
//! the lookup of one rowid, which callers try first.

use fsqlite_ast::{BinaryOp, Expr, InSet, Literal, ResultColumn};
use smallvec::{SmallVec, smallvec};

use super::{
    IndexSchema, SortKeySource, TableSchema, collation_names_equivalent, collect_conjunctive_terms,
    collect_or_const_eq_leaves, column_collation, composite_equality_scan_extra_prefix,
    composite_index_prefix_range_target, extract_collation,
    extract_index_equality_prefix_with_consumed, extract_leading_eq_conjunct_target,
    extract_rowid_range_residual_target, index_eq_term_probe_plan,
    index_supports_direct_lookup_for_conjuncts, is_index_range_constant, is_simple_constant,
    partial_index_constant_pinned_columns, resolve_column_ref, stock_index_covers_select,
    stock_index_entry_cost, stock_index_search_cost, stock_log_est, stock_log_est_add,
    stock_pattern_collation, stock_pinned_rows, stock_table_scan_cost, strip_collate_wrappers,
};

/// How many loops stock costs before it settles for the ones it has
/// (`SQLITE_QUERY_PLANNER_LIMIT`).
const LOOP_LIMIT: u32 = 20_000;

/// The members stock takes the result of `IN (SELECT ...)` to have: 25.
const SUBQUERY_MEMBERS: i16 = 46;

/// What stock would read a table through, if one of our programs can.
pub(super) struct IndexChoice<'t, 'e> {
    pub(super) index: &'t IndexSchema,
    /// The value an equality seeks the index's first key term with.
    pub(super) target: &'e Expr,
    /// Whether stock itself takes this index. Otherwise stock takes one whose
    /// first key term descends or is sought by a range, a list or IS, and this
    /// is the best of those that an equality of ours can seek.
    pub(super) is_stocks: bool,
    /// How many key terms stock seeks one value or one list of values of, by
    /// an equality, a list or IS.
    pub(super) pinned: usize,
    /// Whether stock seeks a range of the key term behind those.
    pub(super) has_range: bool,
}

impl IndexChoice<'_, '_> {
    /// Whether a program of ours seeks all of the index that stock seeks. Ours
    /// know no IS and no list behind an equality, and a range there only if
    /// the WHERE holds nothing else and the whole key is ascending.
    pub(super) fn is_sought_whole(
        &self,
        where_clause: Option<&Expr>,
        table: &TableSchema,
        table_alias: Option<&str>,
        schema: &[TableSchema],
    ) -> bool {
        let index = self.index;
        if self.has_range && self.pinned < index.key_term_count() {
            return composite_index_prefix_range_target(
                where_clause,
                table,
                table_alias,
                schema,
                Some(&index.name),
                None,
            )
            .is_some();
        }
        // A range behind the whole key is one of the rowids there, which we
        // seek behind a key of one term only.
        equality_seek_width(index, where_clause, table, table_alias, schema) >= self.pinned
            && (!self.has_range
                || (self.pinned == 1
                    && extract_rowid_range_residual_target(where_clause, table, table_alias)
                        .is_some()))
    }

    /// Whether our seek of the index by equalities finds no more rows than
    /// that of `other`, because it holds the same columns to a value, and does
    /// not look up rows that `other` stores.
    pub(super) fn seeks_no_less_than(
        &self,
        other: &IndexSchema,
        columns: &[ResultColumn],
        where_clause: Option<&Expr>,
        table: &TableSchema,
        table_alias: Option<&str>,
        schema: &[TableSchema],
    ) -> bool {
        let width = |index: &IndexSchema| {
            equality_seek_width(index, where_clause, table, table_alias, schema)
        };
        let covers = |index: &IndexSchema| {
            covers_statement(index, columns, where_clause, table, table_alias)
        };
        let held = self.index.columns.iter().take(width(self.index));
        other
            .columns
            .iter()
            .take(width(other))
            .all(|column| held.clone().any(|name| name.eq_ignore_ascii_case(column)))
            && (covers(self.index) || !covers(other))
    }
}

/// How many key terms of `index` a program that seeks it by equalities holds
/// to a value: none if it cannot rely on the first one to find every row.
pub(super) fn equality_seek_width(
    index: &IndexSchema,
    where_clause: Option<&Expr>,
    table: &TableSchema,
    table_alias: Option<&str>,
    schema: &[TableSchema],
) -> usize {
    let is_first_exact = index
        .columns
        .first()
        .and_then(|column| {
            extract_leading_eq_conjunct_target(where_clause, table, table_alias, column, index)
        })
        .is_some_and(|value| {
            index_eq_term_probe_plan(table, table_alias, schema, index, 0, value, where_clause)
                .exact_after_coercion
        });
    if !is_first_exact {
        return 0;
    }
    1 + composite_equality_scan_extra_prefix(index, table, table_alias, schema, where_clause).len()
}

/// The index stock's planner reads `table` through for this WHERE, without
/// sqlite_stat1 data or an index hint, among the indexes whose first key term
/// is ascending and has an equality in the WHERE. `None` if there is none.
///
/// Conditions the index does not serve are allowed: whoever seeks it must
/// apply the whole WHERE to the rows it finds.
pub(super) fn stock_index_choice<'t, 'e>(
    columns: &[ResultColumn],
    where_clause: Option<&'e Expr>,
    table: &'t TableSchema,
    table_alias: Option<&str>,
) -> Option<IndexChoice<'t, 'e>> {
    if table.without_rowid {
        return None;
    }
    let mut conjuncts = Vec::new();
    collect_conjunctive_terms(where_clause?, &mut conjuncts);
    // A term that stock has replaced by 1 proves no partial index usable, not
    // even one with that very WHERE.
    conjuncts.retain(|term| !is_always_true(term, table, table_alias));
    // Stock keeps a table's indexes newest first.
    let usable: Vec<&IndexSchema> = table
        .indexes
        .iter()
        .rev()
        .filter(|index| {
            index_supports_direct_lookup_for_conjuncts(index, &conjuncts, table, table_alias)
        })
        .collect();
    let target = |index: &IndexSchema| leading_equality(index, &conjuncts, table, table_alias);
    let seekable: Vec<&IndexSchema> = usable
        .iter()
        .copied()
        .filter(|index| target(index).is_some())
        .collect();
    if seekable.is_empty() {
        return None;
    }

    let planner = Planner {
        table,
        conditions: conditions(&conjuncts, table, table_alias),
        covers: |index: &IndexSchema| {
            covers_statement(index, columns, where_clause, table, table_alias)
        },
    };
    let stocks = planner
        .choose(&usable)
        .filter(|sought| target(sought.index).is_some());
    let is_stocks = stocks.is_some();
    let Sought {
        index,
        pinned,
        has_range,
    } = stocks.or_else(|| planner.choose(&seekable))?;
    Some(IndexChoice {
        index,
        target: target(index)?,
        is_stocks,
        pinned,
        has_range,
    })
}

/// The value an equality of the WHERE seeks the first key term of `index`
/// with, if neither [`stock_index_choice`] nor [`equality_index_choice`] could
/// name another index of the table.
///
/// Most tables have one index that starts with a given column, and costing
/// its loops would then take longer than the rest of the plan of a small
/// statement.
pub(super) fn only_leading_equality<'e>(
    index: &IndexSchema,
    where_clause: Option<&'e Expr>,
    table: &TableSchema,
    table_alias: Option<&str>,
) -> Option<&'e Expr> {
    if table.without_rowid {
        return None;
    }
    let mut conjuncts = Vec::new();
    collect_conjunctive_terms(where_clause?, &mut conjuncts);
    let target = |index: &IndexSchema, conjuncts: &[&'e Expr]| {
        leading_equality(index, conjuncts, table, table_alias).filter(|_| {
            index_supports_direct_lookup_for_conjuncts(index, conjuncts, table, table_alias)
        })
    };
    // A term that is always true proves a partial index usable to us, not to
    // stock.
    if table
        .indexes
        .iter()
        .any(|other| !std::ptr::eq(other, index) && target(other, &conjuncts).is_some())
    {
        return None;
    }
    conjuncts.retain(|term| !is_always_true(term, table, table_alias));
    target(index, &conjuncts)
}

/// Whether `term` is `x IS NOT NULL` for a column declared NOT NULL or the
/// rowid.
fn is_always_true(term: &Expr, table: &TableSchema, table_alias: Option<&str>) -> bool {
    let Expr::IsNull {
        expr, not: true, ..
    } = term
    else {
        return false;
    };
    match resolve_column_ref(expr, table, table_alias) {
        Some(SortKeySource::Column(column)) => table.columns[column].notnull,
        Some(SortKeySource::Rowid) => true,
        Some(SortKeySource::Expression(_)) | None => false,
    }
}

/// The index stock would take, among those an equality of ours finds every row
/// in, if the WHERE held nothing but its equalities: the best use of what a
/// program can seek beside conditions it must test on each row.
pub(super) fn equality_index_choice<'t, 'e>(
    columns: &[ResultColumn],
    where_clause: Option<&'e Expr>,
    table: &'t TableSchema,
    table_alias: Option<&str>,
    schema: &[TableSchema],
) -> Option<IndexChoice<'t, 'e>> {
    let mut conjuncts = Vec::new();
    collect_conjunctive_terms(where_clause?, &mut conjuncts);
    let target = |index: &IndexSchema| leading_equality(index, &conjuncts, table, table_alias);
    let candidates: Vec<&IndexSchema> = table
        .indexes
        .iter()
        .rev()
        .filter(|index| {
            index_supports_direct_lookup_for_conjuncts(index, &conjuncts, table, table_alias)
                && target(index).is_some()
                && equality_seek_width(index, where_clause, table, table_alias, schema) > 0
        })
        .collect();
    let equalities: Vec<&Expr> = conjuncts
        .iter()
        .copied()
        .filter(|term| {
            matches!(
                term,
                Expr::BinaryOp {
                    op: BinaryOp::Eq,
                    ..
                }
            )
        })
        .collect();
    let planner = Planner {
        table,
        conditions: conditions(&equalities, table, table_alias),
        covers: |index: &IndexSchema| {
            covers_statement(index, columns, where_clause, table, table_alias)
        },
    };
    let Sought {
        index,
        pinned,
        has_range,
    } = planner.choose(&candidates)?;
    Some(IndexChoice {
        index,
        target: target(index)?,
        is_stocks: false,
        pinned,
        has_range,
    })
}

/// The value that one of `conjuncts` holds the first key term of `index` equal
/// to, if that term is ascending and compares as the conjunct does.
pub(super) fn leading_equality<'e>(
    index: &IndexSchema,
    conjuncts: &[&'e Expr],
    table: &TableSchema,
    table_alias: Option<&str>,
) -> Option<&'e Expr> {
    if index.key_term_descending(0) {
        return None;
    }
    extract_index_equality_prefix_with_consumed(index, table, table_alias, conjuncts)
        .0
        .first()
        .copied()
}

/// Whether stock counts `index` as storing every column the statement reads.
/// A partial index stores one its WHERE holds equal to a constant as well.
pub(super) fn covers_statement(
    index: &IndexSchema,
    columns: &[ResultColumn],
    where_clause: Option<&Expr>,
    table: &TableSchema,
    table_alias: Option<&str>,
) -> bool {
    let covers = |index: &IndexSchema| {
        stock_index_covers_select(
            index,
            columns,
            where_clause,
            &[],
            None,
            &[],
            table,
            table_alias,
        )
    };
    if index.where_clause.is_none() {
        return covers(index);
    }
    let mut widened = index.clone();
    widened.columns.extend(
        partial_index_constant_pinned_columns(index, table)
            .into_iter()
            .map(|(column, ..)| table.columns[column].name.clone()),
    );
    covers(&widened)
}

/// What a condition of the WHERE limits.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Limited {
    Column(usize),
    Rowid,
}

/// How a condition limits it.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Limit {
    Equal,
    /// IS with a value: it finds NULLs too, so even in a UNIQUE index it may
    /// find several rows.
    Is,
    Null,
    NotNull,
    /// To this many values, on stock's logarithmic scale.
    Members(i16),
    Lower,
    Upper,
    /// To the texts with one beginning, which has a lower and an upper end.
    Beginning,
}

impl Limit {
    const fn is_range(self) -> bool {
        matches!(
            self,
            Self::NotNull | Self::Lower | Self::Upper | Self::Beginning
        )
    }
}

/// A condition that a key term of an index may serve.
struct Condition<'e> {
    limited: Limited,
    limit: Limit,
    /// The collation it compares under, BINARY if `None`.
    collation: Option<&'e str>,
}

/// The conditions of the WHERE an index can serve, in the order stock has
/// them in: the ones it derives come last, those of the last conjunct first.
fn conditions<'e>(
    conjuncts: &[&'e Expr],
    table: &'e TableSchema,
    table_alias: Option<&str>,
) -> Vec<Condition<'e>> {
    let limited =
        |expr: &Expr| match resolve_column_ref(strip_collate_wrappers(expr), table, table_alias)? {
            SortKeySource::Column(column) => Some(Limited::Column(column)),
            SortKeySource::Rowid => Some(Limited::Rowid),
            SortKeySource::Expression(_) => None,
        };
    let is_value = |expr: &Expr| {
        let expr = strip_collate_wrappers(expr);
        is_simple_constant(expr)
            || is_index_range_constant(expr)
            || matches!(expr, Expr::BoundOuterValue { .. })
    };
    let declared = |expr: &'e Expr| column_collation(expr, table, table_alias);
    let comparison = |left: &'e Expr, op: BinaryOp, right: &'e Expr| {
        let (limited, value, is_flipped) = match (limited(left), limited(right)) {
            (Some(limited), None) => (limited, right, false),
            (None, Some(limited)) => (limited, left, true),
            _ => return None,
        };
        let limit = match op {
            BinaryOp::Eq => Limit::Equal,
            // `IS TRUE` tests a truth value, which no index has.
            BinaryOp::Is => match value {
                Expr::Literal(Literal::True | Literal::False, _) => return None,
                Expr::Literal(Literal::Null, _) if !is_flipped => Limit::Null,
                _ => Limit::Is,
            },
            BinaryOp::Lt | BinaryOp::Le if is_flipped => Limit::Lower,
            BinaryOp::Gt | BinaryOp::Ge if is_flipped => Limit::Upper,
            BinaryOp::Lt | BinaryOp::Le => Limit::Upper,
            BinaryOp::Gt | BinaryOp::Ge => Limit::Lower,
            _ => return None,
        };
        is_value(value).then(|| Condition {
            limited,
            limit,
            collation: extract_collation(left)
                .or_else(|| extract_collation(right))
                .or_else(|| declared(left))
                .or_else(|| declared(right)),
        })
    };

    let mut written = Vec::with_capacity(conjuncts.len());
    let mut derived: Vec<SmallVec<[Condition<'e>; 2]>> = Vec::new();
    for &conjunct in conjuncts {
        match conjunct {
            Expr::BinaryOp {
                op: BinaryOp::Or, ..
            } => {
                derived.extend(or_members(conjunct, &comparison).map(|members| smallvec![members]));
            }
            Expr::BinaryOp {
                left, op, right, ..
            } => written.extend(comparison(left, *op, right)),
            Expr::In {
                expr,
                set,
                not: false,
                ..
            } => {
                let limit = match set {
                    InSet::List(values) if !values.iter().all(is_value) => continue,
                    InSet::List(values) if values.len() == 1 => Limit::Equal,
                    InSet::List(values) => Limit::Members(members(values.len())),
                    InSet::Subquery(_) | InSet::Table(_) => Limit::Members(SUBQUERY_MEMBERS),
                };
                written.extend(limited(expr).map(|limited| Condition {
                    limited,
                    limit,
                    collation: extract_collation(expr).or_else(|| declared(expr)),
                }));
            }
            Expr::Between {
                expr,
                low,
                high,
                not: false,
                ..
            } => derived.push(
                [(BinaryOp::Ge, low), (BinaryOp::Le, high)]
                    .into_iter()
                    .filter_map(|(op, end)| comparison(expr, op, end))
                    .collect(),
            ),
            Expr::IsNull { expr, not, .. } => {
                let condition = limited(expr).map(|limited| Condition {
                    limited,
                    limit: if *not { Limit::NotNull } else { Limit::Null },
                    collation: declared(expr),
                });
                if *not {
                    derived.push(condition.into_iter().collect());
                } else {
                    written.extend(condition);
                }
            }
            Expr::Like {
                expr,
                pattern,
                escape: None,
                op,
                not: false,
                ..
            } => {
                let Some(Limited::Column(column)) = limited(expr) else {
                    continue;
                };
                if let Some(collation) = stock_pattern_collation(pattern, *op, column, table) {
                    derived.push(smallvec![Condition {
                        limited: Limited::Column(column),
                        limit: Limit::Beginning,
                        collation: Some(collation),
                    }]);
                }
            }
            _ => {}
        }
    }
    written.extend(derived.into_iter().rev().flatten());
    written
}

/// The number of members of an IN list on stock's logarithmic scale.
fn members(count: usize) -> i16 {
    stock_log_est(u64::try_from(count).unwrap_or(u64::MAX))
}

/// `c = 1 OR c = 2` as the IN list stock makes of it.
fn or_members<'e>(
    conjunct: &'e Expr,
    comparison: &impl Fn(&'e Expr, BinaryOp, &'e Expr) -> Option<Condition<'e>>,
) -> Option<Condition<'e>> {
    let mut leaves = Vec::new();
    if !collect_or_const_eq_leaves(conjunct, &mut leaves) {
        return None;
    }
    let mut equalities = leaves
        .iter()
        .map(|&(key, value)| comparison(key, BinaryOp::Eq, value));
    let first = equalities.next()??;
    equalities
        .all(|equality| {
            equality.is_some_and(|equality| {
                equality.limited == first.limited
                    && collation_names_equivalent(equality.collation, first.collation)
            })
        })
        .then(|| Condition {
            limit: Limit::Members(members(leaves.len())),
            ..first
        })
}

/// One way to read the table: through the entries of `index` that agree in
/// the first `pinned` key terms, and perhaps in a range of the next one.
struct Loop<'t> {
    index: &'t IndexSchema,
    covers: bool,
    pinned: usize,
    /// The conditions it seeks with.
    uses: SmallVec<[usize; 6]>,
    /// What it costs, and the rows it leaves (`rRun`, `nOut`).
    run: i16,
    rows: i16,
}

impl Loop<'_> {
    /// `whereLoopCheaperProperSubset`: whether this loop does less than
    /// `other` with some of its conditions and is not worse in both estimates.
    fn is_cheaper_part_of(&self, other: &Self) -> bool {
        if self.run > other.run && self.rows > other.rows {
            return false;
        }
        if std::ptr::eq(self.index, other.index) && self.pinned < other.pinned {
            return true;
        }
        self.uses.len() < other.uses.len()
            && self.uses.iter().all(|used| other.uses.contains(used))
            && (other.covers || !self.covers)
    }
}

/// The loops kept so far, in the order stock keeps them in.
struct Loops<'t> {
    kept: Vec<Loop<'t>>,
    left: u32,
}

impl<'t> Loops<'t> {
    /// `whereLoopInsert`: correct the estimates of `new` by the loops that do
    /// a part of its work or the whole of it (`whereLoopAdjustCost`), and keep
    /// it unless one of them is as good. It takes the place of the first loop
    /// it is as good as.
    fn insert(&mut self, mut new: Loop<'t>) {
        for old in &self.kept {
            if old.is_cheaper_part_of(&new) {
                new.run = new.run.min(old.run);
                new.rows = new.rows.min(old.rows - 1);
            } else if new.is_cheaper_part_of(old) {
                new.run = new.run.max(old.run);
                new.rows = new.rows.max(old.rows + 1);
            }
        }
        let is_as_good =
            |one: &Loop<'_>, other: &Loop<'_>| one.run <= other.run && one.rows <= other.rows;
        let place = self
            .kept
            .iter()
            .position(|old| is_as_good(old, &new) || is_as_good(&new, old));
        match place {
            None => self.kept.push(new),
            Some(place) if is_as_good(&self.kept[place], &new) => {}
            Some(place) => {
                let later = self.kept.split_off(place + 1);
                self.kept
                    .extend(later.into_iter().filter(|old| !is_as_good(&new, old)));
                self.kept[place] = new;
            }
        }
    }
}

/// What stock seeks: as in [`IndexChoice`].
struct Sought<'t> {
    index: &'t IndexSchema,
    pinned: usize,
    has_range: bool,
}

/// An index as the loops through it are costed.
struct Walk<'t> {
    index: &'t IndexSchema,
    covers: bool,
    /// What each key term holds, and then the rowid.
    key: SmallVec<[Limited; 6]>,
    /// The cost of finding the first entry, and of an entry beside a row.
    search: i16,
    entry: i16,
}

/// Where a walk's loops have come to.
struct Step {
    pinned: usize,
    rows: i16,
    /// How often the index is sought: once for each member of an IN list.
    seeks: i16,
    /// The lower end of the range on the next key term.
    lower: Option<Limit>,
    uses: SmallVec<[usize; 6]>,
}

struct Planner<'t, 'e, F> {
    table: &'t TableSchema,
    conditions: Vec<Condition<'e>>,
    covers: F,
}

impl<'t, F: Fn(&IndexSchema) -> bool> Planner<'t, '_, F> {
    /// What stock seeks among `indexes`, the newest first, to read the table.
    fn choose(&self, indexes: &[&'t IndexSchema]) -> Option<Sought<'t>> {
        if let Some(&index) = indexes.iter().find(|index| self.finds_one_row(index)) {
            return Some(Sought {
                index,
                pinned: index.columns.len(),
                has_range: false,
            });
        }
        let mut loops = Loops {
            kept: Vec::new(),
            left: LOOP_LIMIT,
        };
        for index in indexes {
            let walk = self.walk(index);
            let start = Step {
                pinned: 0,
                rows: stock_pinned_rows(index, 0),
                seeks: 0,
                lower: None,
                uses: SmallVec::new(),
            };
            self.add_loops(&mut loops, &walk, &start);
        }
        loops
            .kept
            .into_iter()
            .min_by_key(|best| (best.run, best.rows))
            .map(|best| Sought {
                index: best.index,
                pinned: best.pinned,
                has_range: best.uses.len() > best.pinned,
            })
    }

    /// `whereShortCut`: a UNIQUE index of at most three key terms is taken
    /// without a look at any other when equalities pin all of them.
    fn finds_one_row(&self, index: &IndexSchema) -> bool {
        let key_terms = index.columns.len();
        if !index.is_unique || index.where_clause.is_some() || key_terms > 3 {
            return false;
        }
        let key = self.key(index);
        let key = &key[..key_terms];
        let has_nulls = key.iter().any(|limited| self.is_nullable(*limited));
        key.iter().enumerate().all(|(slot, limited)| {
            self.conditions.iter().any(|condition| {
                let is_equality = match condition.limit {
                    Limit::Equal => true,
                    Limit::Is => !has_nulls,
                    _ => false,
                };
                is_equality && self.serves(index, slot, *limited, condition)
            })
        })
    }

    fn key(&self, index: &IndexSchema) -> SmallVec<[Limited; 6]> {
        index
            .columns
            .iter()
            .map(|name| match self.table.column_index(name) {
                Some(column) if !self.table.columns[column].is_ipk => Limited::Column(column),
                _ => Limited::Rowid,
            })
            .chain([Limited::Rowid])
            .collect()
    }

    fn is_nullable(&self, limited: Limited) -> bool {
        match limited {
            Limited::Column(column) => !self.table.columns[column].notnull,
            Limited::Rowid => false,
        }
    }

    fn walk(&self, index: &'t IndexSchema) -> Walk<'t> {
        Walk {
            index,
            covers: (self.covers)(index),
            key: self.key(index),
            search: stock_index_search_cost(index),
            entry: stock_index_entry_cost(index, self.table),
        }
    }

    /// Whether the key term in `slot` of `index`, which holds `key`, serves
    /// `condition`.
    fn serves(
        &self,
        index: &IndexSchema,
        slot: usize,
        key: Limited,
        condition: &Condition<'_>,
    ) -> bool {
        if condition.limited != key {
            return false;
        }
        let compares_alike = || {
            key == Limited::Rowid
                || collation_names_equivalent(condition.collation, index.key_term_collation(slot))
        };
        match condition.limit {
            // Stock knows the answer for what is never NULL.
            Limit::Null => self.is_nullable(key),
            Limit::NotNull => self.is_nullable(key) && compares_alike(),
            _ => compares_alike(),
        }
    }

    /// `whereLoopAddBtreeIndex`: add a loop for each condition the next key
    /// term serves, and then the loops that go on from it.
    fn add_loops(&self, loops: &mut Loops<'t>, walk: &Walk<'t>, step: &Step) {
        let Some(key) = walk.key.get(step.pinned) else {
            return;
        };
        for (position, condition) in self.conditions.iter().enumerate() {
            let limit = condition.limit;
            // Behind the lower end of a range only its upper end is left.
            if step.lower.is_some() && limit != Limit::Upper {
                continue;
            }
            if !self.serves(walk.index, step.pinned, *key, condition) {
                continue;
            }
            if loops.left == 0 {
                return;
            }
            loops.left -= 1;

            let mut uses = step.uses.clone();
            uses.push(position);
            if limit == Limit::Beginning {
                // Its two ends are two conditions to stock.
                uses.push(self.conditions.len() + position);
            }
            let rows = Self::rows_left(walk.index, step, limit);
            let pinned = step.pinned + usize::from(!limit.is_range());
            let members = match limit {
                Limit::Members(members) => members,
                _ => 0,
            };
            let seeks = step.seeks + members;
            let entries = stock_log_est_add(walk.search, rows + 1 + walk.entry);
            let run = if walk.covers {
                entries
            } else {
                stock_log_est_add(entries, stock_table_scan_cost(rows))
            };
            loops.insert(Loop {
                index: walk.index,
                covers: walk.covers,
                pinned,
                uses: uses.clone(),
                run: run + seeks,
                rows: rows + seeks,
            });
            if !matches!(limit, Limit::Upper | Limit::Beginning) {
                self.add_loops(
                    loops,
                    walk,
                    &Step {
                        pinned,
                        rows: if limit.is_range() { step.rows } else { rows },
                        seeks,
                        lower: limit.is_range().then_some(limit),
                        uses,
                    },
                );
            }
        }
    }

    /// The rows stock expects one seek to find when `limit` is added to
    /// `step`.
    fn rows_left(index: &IndexSchema, step: &Step, limit: Limit) -> i16 {
        if !limit.is_range() {
            let narrowed =
                stock_pinned_rows(index, step.pinned + 1) - stock_pinned_rows(index, step.pinned);
            return step.rows + narrowed + if limit == Limit::Null { 10 } else { 0 };
        }
        // `whereRangeScanEst`: an end leaves a quarter of the rows, both ends
        // together a further quarter of that. NOT NULL is an end that leaves
        // all rows but one.
        let ends: SmallVec<[Limit; 2]> = match (limit, step.lower) {
            (Limit::Beginning, _) => smallvec![Limit::Lower, Limit::Upper],
            (upper, Some(lower)) => smallvec![lower, upper],
            (end, None) => smallvec![end],
        };
        let narrowed = ends.iter().fold(step.rows, |rows, end| {
            if *end == Limit::NotNull {
                rows
            } else {
                rows - 20
            }
        });
        let (narrowed, all_but) = if ends.len() == 2 {
            (narrowed - 20, 2)
        } else {
            (narrowed, 1)
        };
        narrowed.max(10).min(step.rows - all_but)
    }
}
