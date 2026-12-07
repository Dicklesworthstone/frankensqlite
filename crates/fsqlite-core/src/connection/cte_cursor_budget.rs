//! bd-u01ku (item 1): stock SQLite's cursor budget at a CTE expansion.
//!
//! Stock (select.c `resolveFromTermToCte`, 3.54.1) checks, each time it
//! expands a reference to a CTE, whether the statement has already assigned
//! `SQLITE_LIMIT_EXPR_DEPTH` (1000) cursors. If so its nesting count jumps to
//! the cursor count and the expansion fails with "VIEWs and/or subqueries
//! nested too deep" (the guard against CTEs that multiply cursors
//! exponentially). Cursors are assigned as the expander walks the statement:
//!
//! - `selectExpander` gives one cursor to every FROM item of a SELECT,
//!   recursing into the FROM list of a subquery item's last arm
//!   (`sqlite3SrcListAssignCursors`), then expands the items in order: a
//!   subquery is walked at once, a CTE reference is checked against the
//!   budget and its body is walked as a fresh copy, so each reference to a
//!   CTE assigns the body's cursors again;
//! - then the SELECT's expressions are walked (their subqueries), and a
//!   compound's arms from the last to the first.
//!
//! So `WITH c0 AS (SELECT 1 AS x), ..., c998 AS (SELECT x FROM c997)
//! SELECT x FROM (SELECT x FROM c998)` (999 CTEs) is refused, as is a chain
//! of 500 CTEs whose bodies read through a derived table, or nine levels of
//! a CTE joined to itself; fsqlite answered all of them. This pass counts
//! cursors in that order, stops at the budget, and runs before the
//! statement's relations are resolved. A view is counted as one item and not
//! expanded (stock expands it too, so this can only under-count).
//!
//! bd-pn6az: the query flattener's limit ("too many FROM clause terms, max:
//! 200") and the join planner's ("at most 64 tables in a join") are checked
//! after the relations resolve (`Connection::validate_join_term_limits`).
//!
//! GH#547: both `CursorBudget` and `JoinTermLimits` run over explicit heap
//! stacks with O(1) native stack usage rather than Rust call-stack recursion.

#[allow(clippy::wildcard_imports)]
use super::*;

/// `SQLITE_LIMIT_EXPR_DEPTH`'s default, the budget stock checks.
const CTE_EXPANSION_CURSOR_BUDGET: usize = 1000;

impl Connection {
    /// bd-u01ku: refuse `select` as stock does once its CTE expansions reach
    /// the cursor budget. A statement without a WITH clause expands no CTE.
    #[cfg(test)]
    pub(super) fn validate_cte_cursor_budget(select: &SelectStatement) -> Result<()> {
        if select.with.is_none() {
            return Ok(());
        }
        CursorBudget::default().run(select, None)
    }

    /// Cooperative-cancellation-aware variant of [`Self::validate_cte_cursor_budget`].
    pub(super) fn validate_cte_cursor_budget_with_cx(
        &self,
        select: &SelectStatement,
    ) -> Result<()> {
        if select.with.is_none() {
            return Ok(());
        }
        CursorBudget::default().run(select, Some(self))
    }
}

#[derive(Default)]
struct CursorBudget<'a> {
    /// Cursors assigned so far (stock's `pParse->nTab`).
    cursors: usize,
    /// The WITH clauses in scope, outermost first.
    scopes: Vec<&'a [fsqlite_ast::Cte]>,
    /// The CTEs being expanded, as (scope, index in it): a reference to one
    /// of them is a recursive self-reference, which stock does not expand.
    active: Vec<(usize, usize)>,
    /// FROM lists whose cursors an enclosing SELECT already assigned (a
    /// subquery item's), within the current expansion.
    preassigned: HashSet<*const FromClause>,
}

enum CursorTask<'a> {
    Select(&'a SelectStatement),
    LeaveScope,
    Core(&'a SelectCore),
    ExpandFrom(&'a FromClause),
    ExpandSource(&'a TableOrSubquery),
    LeaveCte {
        hidden: Vec<&'a [fsqlite_ast::Cte]>,
        preassigned: HashSet<*const FromClause>,
    },
    Expr(&'a Expr),
}

/// Push child expressions / subqueries of `expr` in reverse order onto `stack`
/// using `make_expr` and `make_subquery`, matching `expr_contains_subquery_match`.
pub(super) fn push_expr_children_for_subquery_walk<'a, T>(
    expr: &'a Expr,
    stack: &mut Vec<T>,
    mut make_expr: impl FnMut(&'a Expr) -> T,
    mut make_subquery: impl FnMut(&'a SelectStatement) -> T,
) {
    match expr {
        Expr::Raise { message, .. } => {
            if let Some(msg) = message.as_deref() {
                stack.push(make_expr(msg));
            }
        }
        Expr::BoundOuterValue { .. }
        | Expr::Literal(_, _)
        | Expr::Column(_, _)
        | Expr::Placeholder(_, _) => {}
        Expr::BinaryOp { left, right, .. } => {
            stack.push(make_expr(right));
            stack.push(make_expr(left));
        }
        Expr::UnaryOp { expr: inner, .. }
        | Expr::IsNull { expr: inner, .. }
        | Expr::Cast { expr: inner, .. }
        | Expr::Collate { expr: inner, .. } => {
            stack.push(make_expr(inner));
        }
        Expr::Between {
            expr: inner,
            low,
            high,
            ..
        } => {
            stack.push(make_expr(high));
            stack.push(make_expr(low));
            stack.push(make_expr(inner));
        }
        Expr::In {
            expr: inner, set, ..
        } => {
            if matches!(set, InSet::List(values) if values.is_empty()) {
                return;
            }
            match set {
                InSet::List(exprs) => {
                    for item in exprs.iter().rev() {
                        stack.push(make_expr(item));
                    }
                }
                InSet::Subquery(subquery) => {
                    stack.push(make_subquery(subquery));
                }
                InSet::Table(_) => {}
            }
            stack.push(make_expr(inner));
        }
        Expr::Like {
            expr: inner,
            pattern,
            escape,
            ..
        } => {
            if let Some(esc) = escape.as_deref() {
                stack.push(make_expr(esc));
            }
            stack.push(make_expr(pattern));
            stack.push(make_expr(inner));
        }
        Expr::Case {
            operand,
            whens,
            else_expr,
            ..
        } => {
            if let Some(el) = else_expr.as_deref() {
                stack.push(make_expr(el));
            }
            for (when_expr, then_expr) in whens.iter().rev() {
                stack.push(make_expr(then_expr));
                stack.push(make_expr(when_expr));
            }
            if let Some(op) = operand.as_deref() {
                stack.push(make_expr(op));
            }
        }
        Expr::Subquery(subquery, _) | Expr::Exists { subquery, .. } => {
            stack.push(make_subquery(subquery));
        }
        Expr::FunctionCall {
            args,
            order_by,
            filter,
            over,
            ..
        } => {
            if let Some(window) = over {
                if let Some(frame) = &window.frame {
                    if let Some(
                        FrameBound::Preceding(bound_expr) | FrameBound::Following(bound_expr),
                    ) = &frame.end
                    {
                        stack.push(make_expr(bound_expr));
                    }
                    if let FrameBound::Preceding(bound_expr) | FrameBound::Following(bound_expr) =
                        &frame.start
                    {
                        stack.push(make_expr(bound_expr));
                    }
                }
                for term in window.order_by.iter().rev() {
                    stack.push(make_expr(&term.expr));
                }
                for part in window.partition_by.iter().rev() {
                    stack.push(make_expr(part));
                }
            }
            if let Some(flt) = filter.as_deref() {
                stack.push(make_expr(flt));
            }
            for term in order_by.iter().rev() {
                stack.push(make_expr(&term.expr));
            }
            if let FunctionArgs::List(list) = args {
                for arg in list.iter().rev() {
                    stack.push(make_expr(arg));
                }
            }
        }
        Expr::JsonAccess {
            expr: inner, path, ..
        } => {
            stack.push(make_expr(path));
            stack.push(make_expr(inner));
        }
        Expr::RowValue(values, _) => {
            for value in values.iter().rev() {
                stack.push(make_expr(value));
            }
        }
    }
}

impl<'a> CursorBudget<'a> {
    fn run(&mut self, root: &'a SelectStatement, conn: Option<&Connection>) -> Result<()> {
        let mut stack: Vec<CursorTask<'a>> = vec![CursorTask::Select(root)];
        let mut steps = 0_usize;
        while let Some(task) = stack.pop() {
            if let Some(connection) = conn {
                connection.checkpoint_bounded_work(&mut steps)?;
            }
            match task {
                CursorTask::Select(select) => {
                    if let Some(with) = &select.with {
                        self.scopes.push(&with.ctes);
                        stack.push(CursorTask::LeaveScope);
                    }
                    // Arms are processed from last to first; ORDER BY and LIMIT
                    // run right after the last arm.
                    let arm_count = 1 + select.body.compounds.len();
                    for index in 0..arm_count {
                        let core = if index == 0 {
                            &select.body.select
                        } else {
                            &select.body.compounds[index - 1].1
                        };
                        if index + 1 == arm_count {
                            if let Some(limit) = &select.limit {
                                if let Some(offset) = &limit.offset {
                                    stack.push(CursorTask::Expr(offset));
                                }
                                stack.push(CursorTask::Expr(&limit.limit));
                            }
                            for term in select.order_by.iter().rev() {
                                stack.push(CursorTask::Expr(&term.expr));
                            }
                        }
                        stack.push(CursorTask::Core(core));
                    }
                }
                CursorTask::LeaveScope => {
                    self.scopes.pop();
                }
                CursorTask::Core(core) => match core {
                    SelectCore::Values(rows) => {
                        for row in rows.iter().rev() {
                            for expr in row.iter().rev() {
                                stack.push(CursorTask::Expr(expr));
                            }
                        }
                    }
                    SelectCore::Select {
                        columns,
                        from,
                        where_clause,
                        group_by,
                        having,
                        ..
                    } => {
                        if let Some(having_expr) = having.as_deref() {
                            stack.push(CursorTask::Expr(having_expr));
                        }
                        for expr in group_by.iter().rev() {
                            stack.push(CursorTask::Expr(expr));
                        }
                        if let Some(where_expr) = where_clause.as_deref() {
                            stack.push(CursorTask::Expr(where_expr));
                        }
                        for column in columns.iter().rev() {
                            if let ResultColumn::Expr { expr, .. } = column {
                                stack.push(CursorTask::Expr(expr));
                            }
                        }
                        if let Some(from) = from {
                            self.assign_cursors(from);
                            stack.push(CursorTask::ExpandFrom(from));
                        }
                    }
                },
                CursorTask::ExpandFrom(from) => {
                    for join in from.joins.iter().rev() {
                        stack.push(CursorTask::ExpandSource(&join.table));
                    }
                    stack.push(CursorTask::ExpandSource(&from.source));
                }
                CursorTask::ExpandSource(source) => match source {
                    TableOrSubquery::ParenJoin(inner) => {
                        stack.push(CursorTask::ExpandFrom(inner));
                    }
                    TableOrSubquery::Subquery { query, .. } => {
                        stack.push(CursorTask::Select(query));
                    }
                    TableOrSubquery::Table { name, .. } if name.schema.is_none() => {
                        if let Some(found) = self.visible_cte(&name.name) {
                            if self.active.contains(&found) {
                                continue;
                            }
                            if self.cursors >= CTE_EXPANSION_CURSOR_BUDGET {
                                return Err(FrankenError::ViewNestingTooDeep {
                                    max: MAX_VIEW_NESTING_DEPTH,
                                });
                            }
                            let (scope, index) = found;
                            let query = &self.scopes[scope][index].query;
                            let hidden = self.scopes.split_off(scope + 1);
                            let preassigned = std::mem::take(&mut self.preassigned);
                            self.active.push(found);
                            stack.push(CursorTask::LeaveCte {
                                hidden,
                                preassigned,
                            });
                            stack.push(CursorTask::Select(query));
                        }
                    }
                    TableOrSubquery::TableFunction { args, .. } => {
                        for arg in args.iter().rev() {
                            stack.push(CursorTask::Expr(arg));
                        }
                    }
                    TableOrSubquery::Table { .. } => {}
                },
                CursorTask::LeaveCte {
                    hidden,
                    preassigned,
                } => {
                    self.active.pop();
                    self.preassigned = preassigned;
                    self.scopes.extend(hidden);
                }
                CursorTask::Expr(expr) => {
                    push_expr_children_for_subquery_walk(
                        expr,
                        &mut stack,
                        CursorTask::Expr,
                        CursorTask::Select,
                    );
                }
            }
        }
        Ok(())
    }

    /// `sqlite3SrcListAssignCursors`: one cursor per FROM item, walking
    /// iteratively into a subquery item's FROM list (its last arm's, the one
    /// stock links the subquery to). A leading parenthesized join or redundant
    /// parens around a single item splice into the enclosing FROM list (0 extra
    /// cursors); a non-leading multi-item parenthesized join becomes an
    /// `SF_NestedFrom` subquery and takes one cursor of its own before its
    /// inner items (`sqlite3.c`: case 115 + `sqlite3SrcListAssignCursors`).
    fn assign_cursors(&mut self, root: &FromClause) {
        enum AssignItem<'b> {
            From(&'b FromClause),
            Source(&'b TableOrSubquery, bool),
        }
        let mut pending: SmallVec<[AssignItem<'_>; 16]> = SmallVec::new();
        pending.push(AssignItem::From(root));
        while let Some(item) = pending.pop() {
            match item {
                AssignItem::From(from) => {
                    if !self.preassigned.insert(std::ptr::from_ref(from)) {
                        continue;
                    }
                    for join in from.joins.iter().rev() {
                        pending.push(AssignItem::Source(&join.table, false));
                    }
                    pending.push(AssignItem::Source(&from.source, true));
                }
                AssignItem::Source(source, is_leading) => match source {
                    TableOrSubquery::ParenJoin(inner) => {
                        let unwrapped = super::unwrap_single_item_paren_join(inner);
                        if !is_leading && !unwrapped.joins.is_empty() {
                            self.cursors += 1;
                        }
                        pending.push(AssignItem::From(unwrapped));
                    }
                    TableOrSubquery::Subquery { query, .. } => {
                        self.cursors += 1;
                        let last_arm = query
                            .body
                            .compounds
                            .last()
                            .map_or(&query.body.select, |(_, core)| core);
                        if let SelectCore::Select {
                            from: Some(inner), ..
                        } = last_arm
                        {
                            pending.push(AssignItem::From(inner));
                        }
                    }
                    TableOrSubquery::Table { .. } | TableOrSubquery::TableFunction { .. } => {
                        self.cursors += 1;
                    }
                },
            }
        }
    }

    /// The innermost CTE of `name` in scope, as (scope, index in it).
    fn visible_cte(&self, name: &str) -> Option<(usize, usize)> {
        self.scopes
            .iter()
            .enumerate()
            .rev()
            .find_map(|(scope, ctes)| {
                ctes.iter()
                    .position(|cte| cte.name.eq_ignore_ascii_case(name))
                    .map(|index| (scope, index))
            })
    }
}

/// bd-pn6az: `SQLITE_MAX_SRCLIST`, the most terms the flattener lets one
/// FROM list grow to.
const MAX_FLATTENED_FROM_TERMS: usize = 200;
/// bd-pn6az: `BMS`, the most tables the where-planner joins in one SELECT.
const MAX_JOIN_TABLES: usize = 64;

impl Connection {
    /// bd-pn6az / bd-b8cfq: stock's two limits on the tables one SELECT joins.
    /// Its flattener splices each subquery, view, and non-materialized CTE
    /// reference it can flatten into the enclosing FROM list (a copy per
    /// reference), and refuses a list that grows past 200 terms ("too many
    /// FROM clause terms, max: 200"); the where-planner then refuses a SELECT
    /// of more than 64 terms ("at most 64 tables in a join").
    ///
    /// Runs after [`Self::validate_cte_cursor_budget`] and
    /// `SelectRelationResolver`, so relation names are already valid and
    /// circular views have already been rejected.
    pub(super) fn validate_join_term_limits(&self, select: &SelectStatement) -> Result<()> {
        // The common statement, with no views in scope, no WITH, no subquery,
        // and at most 64 named tables or functions in each FROM, flattens
        // nothing into them.
        if !self.has_any_views_in_catalog()
            && select.with.is_none()
            && std::iter::once(&select.body.select)
                .chain(select.body.compounds.iter().map(|(_, core)| core))
                .all(core_joins_named_sources_within_limit)
            && select
                .order_by
                .iter()
                .all(|term| !expr_contains_subquery_match(&term.expr, &mut |_subquery| true))
        {
            return Ok(());
        }
        let most = self.with_fallback_function_registry(|| -> Result<usize> {
            let mut view_cache = HashMap::new();
            let mut most = 0_usize;
            warm_join_limit_views_for_select(
                self,
                select,
                None,
                &mut view_cache,
                &mut most,
            )?;
            if most <= MAX_FLATTENED_FROM_TERMS {
                let mut limits = JoinTermLimits::new(self, None, &view_cache, most);
                limits.eval_select(select, false)?;
                most = limits.most;
            }
            Ok(most)
        })?;
        if most > MAX_FLATTENED_FROM_TERMS {
            return Err(FrankenError::FunctionError(format!(
                "too many FROM clause terms, max: {MAX_FLATTENED_FROM_TERMS}"
            )));
        }
        if most > MAX_JOIN_TABLES {
            return Err(FrankenError::FunctionError(format!(
                "at most {MAX_JOIN_TABLES} tables in a join"
            )));
        }
        Ok(())
    }

    fn has_any_views_in_catalog(&self) -> bool {
        if !self.views.borrow().is_empty() {
            return true;
        }
        self.attached_schemas
            .borrow()
            .all_schemas()
            .into_iter()
            .skip(2)
            .any(|schema| {
                self.with_attached_connection(schema, |attached| {
                    Ok(!attached.views.borrow().is_empty())
                })
                .unwrap_or(false)
            })
    }
}

/// A subquery, view, or CTE body stock's flattener certainly splices into its
/// parent: one SELECT with a FROM and no outer join, with no DISTINCT,
/// GROUP BY, HAVING, window, LIMIT, or aggregate/window function in its result
/// columns or ORDER BY. Scalar function calls (such as `abs(a.x)`) and an
/// inner `WITH` clause do not prevent flattening in SQLite 3.54.1. An ORDER BY
/// does not stop it either: stock drops a subquery's ORDER BY first when
/// flattening into a join.
fn flattenable(query: &SelectStatement) -> bool {
    let SelectCore::Select {
        distinct: fsqlite_ast::Distinctness::All,
        columns,
        from: Some(from),
        group_by,
        having: None,
        windows,
        ..
    } = &query.body.select
    else {
        return false;
    };
    query.body.compounds.is_empty()
        && query.limit.is_none()
        && group_by.is_empty()
        && windows.is_empty()
        && !from_has_outer_join(from)
        && columns.iter().all(|column| match column {
            ResultColumn::Expr { expr, .. } => !expr_blocks_flattening(expr),
            ResultColumn::Star | ResultColumn::TableStar(_) => true,
        })
        && query
            .order_by
            .iter()
            .all(|term| !expr_blocks_flattening(&term.expr))
}

/// Whether `expr` contains an aggregate or window function at the current
/// SELECT level (without crossing subquery boundaries), which forces
/// `SF_Aggregate` or `pWin != NULL` and stops stock's flattener.
fn expr_blocks_flattening(expr: &Expr) -> bool {
    expr_has_aggregate(expr)
        || expr_contains_registered_agg(expr)
        || expr_has_direct_window_call(expr)
}

fn expr_has_direct_window_call(root: &Expr) -> bool {
    let mut stack: SmallVec<[&Expr; 16]> = SmallVec::new();
    stack.push(root);
    while let Some(expr) = stack.pop() {
        match expr {
            Expr::FunctionCall { over: Some(_), .. } => return true,
            Expr::FunctionCall {
                args,
                order_by,
                filter,
                ..
            } => {
                if let FunctionArgs::List(exprs) = args {
                    stack.extend(exprs.iter());
                }
                for term in order_by {
                    stack.push(&term.expr);
                }
                if let Some(flt) = filter.as_deref() {
                    stack.push(flt);
                }
            }
            Expr::BinaryOp { left, right, .. } => {
                stack.push(left);
                stack.push(right);
            }
            Expr::UnaryOp { expr: inner, .. }
            | Expr::IsNull { expr: inner, .. }
            | Expr::Cast { expr: inner, .. }
            | Expr::Collate { expr: inner, .. } => stack.push(inner),
            Expr::Between {
                expr: inner,
                low,
                high,
                ..
            } => {
                stack.push(inner);
                stack.push(low);
                stack.push(high);
            }
            Expr::In {
                expr: inner, set, ..
            } => {
                stack.push(inner);
                if let fsqlite_ast::InSet::List(items) = set {
                    stack.extend(items.iter());
                }
            }
            Expr::Like {
                expr: inner,
                pattern,
                escape,
                ..
            } => {
                stack.push(inner);
                stack.push(pattern);
                if let Some(esc) = escape.as_deref() {
                    stack.push(esc);
                }
            }
            Expr::Case {
                operand,
                whens,
                else_expr,
                ..
            } => {
                if let Some(op) = operand.as_deref() {
                    stack.push(op);
                }
                for (when_expr, then_expr) in whens {
                    stack.push(when_expr);
                    stack.push(then_expr);
                }
                if let Some(el) = else_expr.as_deref() {
                    stack.push(el);
                }
            }
            Expr::JsonAccess {
                expr: inner, path, ..
            } => {
                stack.push(inner);
                stack.push(path);
            }
            Expr::RowValue(values, _) => stack.extend(values.iter()),
            Expr::Raise { message, .. } => {
                if let Some(msg) = message.as_deref() {
                    stack.push(msg);
                }
            }
            Expr::BoundOuterValue { .. }
            | Expr::Literal(_, _)
            | Expr::Column(_, _)
            | Expr::Placeholder(_, _)
            | Expr::Subquery(_, _)
            | Expr::Exists { .. } => {}
        }
    }
    false
}

/// Whether `core` joins at most 64 named tables or table-valued functions and
/// reads no subquery, so nothing can flatten into it or plan a larger join.
fn core_joins_named_sources_within_limit(core: &SelectCore) -> bool {
    let no_subquery = |expr: &Expr| !expr_contains_subquery_match(expr, &mut |_subquery| true);
    match core {
        SelectCore::Values(rows) => rows.iter().flatten().all(no_subquery),
        SelectCore::Select {
            columns,
            from,
            where_clause,
            group_by,
            having,
            ..
        } => {
            from.as_ref().is_none_or(|from| {
                from.joins.len() < MAX_JOIN_TABLES
                    && std::iter::once(&from.source)
                        .chain(from.joins.iter().map(|join| &join.table))
                        .all(|item| match item {
                            TableOrSubquery::Table { .. } => true,
                            TableOrSubquery::TableFunction { args, .. } => {
                                args.iter().all(no_subquery)
                            }
                            TableOrSubquery::Subquery { .. } | TableOrSubquery::ParenJoin(_) => {
                                false
                            }
                        })
                    && from.joins.iter().all(|join| match &join.constraint {
                        Some(fsqlite_ast::JoinConstraint::On(expr)) => no_subquery(expr),
                        _ => true,
                    })
            }) && columns.iter().all(|column| match column {
                ResultColumn::Expr { expr, .. } => no_subquery(expr),
                ResultColumn::Star | ResultColumn::TableStar(_) => true,
            }) && where_clause
                .as_deref()
                .into_iter()
                .chain(group_by)
                .chain(having.as_deref())
                .all(no_subquery)
        }
    }
}

fn from_has_outer_join(from: &FromClause) -> bool {
    from.joins.iter().any(|join| {
        matches!(
            join.join_type.kind,
            JoinKind::Left | JoinKind::Right | JoinKind::Full
        )
    })
}

fn view_limit_cache_key(
    target_conn: &Connection,
    resolved_scope: PragmaSchemaScope,
    view_name: &str,
) -> String {
    format!(
        "{:p}:{resolved_scope:?}:{}",
        target_conn,
        view_name.to_ascii_lowercase()
    )
}

/// Collect every catalog `QualifiedName` referenced by `select` (across CTEs,
/// FROM/JOINs, ParenJoins, derived tables, and expression subqueries) that is
/// not shadowed by an enclosing CTE. Uses an explicit heap stack.
fn collect_unshadowed_catalog_refs(select: &SelectStatement) -> Vec<QualifiedName> {
    enum RefTask<'a> {
        Select(&'a SelectStatement),
        LeaveScope,
        Core(&'a SelectCore),
        From(&'a FromClause),
        Source(&'a TableOrSubquery),
        Expr(&'a Expr),
    }

    let mut refs = Vec::new();
    let mut scopes: Vec<&[fsqlite_ast::Cte]> = Vec::new();
    let mut stack = vec![RefTask::Select(select)];
    while let Some(task) = stack.pop() {
        match task {
            RefTask::Select(sel) => {
                if let Some(with) = &sel.with {
                    scopes.push(&with.ctes);
                    stack.push(RefTask::LeaveScope);
                    for cte in with.ctes.iter().rev() {
                        stack.push(RefTask::Select(&cte.query));
                    }
                }
                if let Some(limit) = &sel.limit {
                    if let Some(offset) = &limit.offset {
                        stack.push(RefTask::Expr(offset));
                    }
                    stack.push(RefTask::Expr(&limit.limit));
                }
                for term in sel.order_by.iter().rev() {
                    stack.push(RefTask::Expr(&term.expr));
                }
                for (_, core) in sel.body.compounds.iter().rev() {
                    stack.push(RefTask::Core(core));
                }
                stack.push(RefTask::Core(&sel.body.select));
            }
            RefTask::LeaveScope => {
                scopes.pop();
            }
            RefTask::Core(core) => match core {
                SelectCore::Values(rows) => {
                    for expr in rows.iter().flatten().rev() {
                        stack.push(RefTask::Expr(expr));
                    }
                }
                SelectCore::Select {
                    columns,
                    from,
                    where_clause,
                    group_by,
                    having,
                    ..
                } => {
                    if let Some(h) = having.as_deref() {
                        stack.push(RefTask::Expr(h));
                    }
                    for expr in group_by.iter().rev() {
                        stack.push(RefTask::Expr(expr));
                    }
                    if let Some(w) = where_clause.as_deref() {
                        stack.push(RefTask::Expr(w));
                    }
                    for column in columns.iter().rev() {
                        if let ResultColumn::Expr { expr, .. } = column {
                            stack.push(RefTask::Expr(expr));
                        }
                    }
                    if let Some(from) = from {
                        stack.push(RefTask::From(from));
                    }
                }
            },
            RefTask::From(from) => {
                for join in from.joins.iter().rev() {
                    if let Some(JoinConstraint::On(expr)) = &join.constraint {
                        stack.push(RefTask::Expr(expr));
                    }
                    stack.push(RefTask::Source(&join.table));
                }
                stack.push(RefTask::Source(&from.source));
            }
            RefTask::Source(source) => match source {
                TableOrSubquery::Table { name, .. } => {
                    let shadowed = name.schema.is_none()
                        && scopes.iter().any(|ctes| {
                            ctes.iter()
                                .any(|cte| cte.name.eq_ignore_ascii_case(&name.name))
                        });
                    if !shadowed {
                        refs.push(name.clone());
                    }
                }
                TableOrSubquery::Subquery { query, .. } => stack.push(RefTask::Select(query)),
                TableOrSubquery::ParenJoin(inner) => stack.push(RefTask::From(inner)),
                TableOrSubquery::TableFunction { args, .. } => {
                    for arg in args.iter().rev() {
                        stack.push(RefTask::Expr(arg));
                    }
                }
            },
            RefTask::Expr(expr) => {
                push_expr_children_for_subquery_walk(
                    expr,
                    &mut stack,
                    RefTask::Expr,
                    RefTask::Select,
                );
            }
        }
    }
    refs
}

/// Resolve a catalog reference on `conn` to either a local view `(view_key, view, next_owner)`
/// or an attached schema name whose local views need warming.
// One value per lookup, matched at once; never stored in bulk.
#[allow(clippy::large_enum_variant)]
enum ResolvedCatalogView {
    Local {
        view_key: String,
        view: ViewDef,
        next_owner: Option<String>,
    },
    Attached {
        schema: String,
        name: String,
    },
}

fn resolve_local_view_for_join_limits(
    conn: &Connection,
    relation_name: &str,
    scope: PragmaSchemaScope,
    main_label: &str,
    persistent_owner_label: Option<&str>,
) -> Option<(String, ViewDef, Option<String>)> {
    if is_schema_relation_in_scope(relation_name, scope) {
        return None;
    }
    let resolved_scope = if scope == PragmaSchemaScope::Unqualified
        && (conn.table_exists_for_scope(relation_name, PragmaSchemaScope::Temp)
            || conn
                .view_index_for_scope(relation_name, PragmaSchemaScope::Temp)
                .is_some())
    {
        PragmaSchemaScope::Temp
    } else if scope == PragmaSchemaScope::Unqualified {
        PragmaSchemaScope::Main
    } else {
        scope
    };
    if conn.table_exists_for_scope(relation_name, resolved_scope)
        || (resolved_scope == PragmaSchemaScope::Main && conn.has_live_vtab_instance(relation_name))
    {
        return None;
    }
    let view = conn
        .view_index_for_scope(relation_name, resolved_scope)
        .and_then(|index| conn.views.borrow().get(index).cloned())?;
    let view_key = view_limit_cache_key(conn, resolved_scope, &view.name);
    let next_owner = if view.temporary {
        None
    } else {
        Some(
            persistent_owner_label
                .map(str::to_owned)
                .unwrap_or_else(|| main_label.to_owned()),
        )
    };
    Some((view_key, view, next_owner))
}

fn resolve_catalog_view_for_join_limits(
    conn: &Connection,
    name: &QualifiedName,
    persistent_owner_label: Option<&str>,
) -> Option<ResolvedCatalogView> {
    if let Some(owner_label) = persistent_owner_label {
        if let Some(schema) = name.schema.as_deref()
            && !schema.eq_ignore_ascii_case(owner_label)
        {
            return None;
        }
        return resolve_local_view_for_join_limits(
            conn,
            &name.name,
            PragmaSchemaScope::Main,
            owner_label,
            Some(owner_label),
        )
        .map(|(view_key, view, next_owner)| ResolvedCatalogView::Local {
            view_key,
            view,
            next_owner,
        });
    }

    let Some(schema_name) = name.schema.as_deref() else {
        // Check TEMP and MAIN first: if a local table or vtab shadows an
        // attached view, stop here.
        if is_schema_relation_in_scope(&name.name, PragmaSchemaScope::Unqualified) {
            return None;
        }
        let local_scope = if conn.table_exists_for_scope(&name.name, PragmaSchemaScope::Temp)
            || conn
                .view_index_for_scope(&name.name, PragmaSchemaScope::Temp)
                .is_some()
        {
            Some(PragmaSchemaScope::Temp)
        } else if conn.table_exists_for_scope(&name.name, PragmaSchemaScope::Main)
            || conn.has_live_vtab_instance(&name.name)
            || conn
                .view_index_for_scope(&name.name, PragmaSchemaScope::Main)
                .is_some()
        {
            Some(PragmaSchemaScope::Main)
        } else {
            None
        };
        if let Some(scope) = local_scope {
            return resolve_local_view_for_join_limits(conn, &name.name, scope, "main", None).map(
                |(view_key, view, next_owner)| ResolvedCatalogView::Local {
                    view_key,
                    view,
                    next_owner,
                },
            );
        }
        let attached_names: Vec<String> = conn
            .attached_schemas
            .borrow()
            .all_schemas()
            .into_iter()
            .skip(2)
            .map(str::to_owned)
            .collect();
        for attached_schema in attached_names {
            let mut matched = false;
            let _ = conn.with_attached_connection(&attached_schema, |attached| {
                if is_schema_relation_in_scope(&name.name, PragmaSchemaScope::Main)
                    || attached.table_exists_for_scope(&name.name, PragmaSchemaScope::Main)
                    || attached.has_live_vtab_instance(&name.name)
                    || attached
                        .view_index_for_scope(&name.name, PragmaSchemaScope::Main)
                        .is_some()
                {
                    matched = true;
                }
                Ok(())
            });
            if matched {
                return Some(ResolvedCatalogView::Attached {
                    schema: attached_schema,
                    name: name.name.clone(),
                });
            }
        }
        return None;
    };

    if schema_name.eq_ignore_ascii_case("main") {
        return resolve_local_view_for_join_limits(
            conn,
            &name.name,
            PragmaSchemaScope::Main,
            "main",
            None,
        )
        .map(|(view_key, view, next_owner)| ResolvedCatalogView::Local {
            view_key,
            view,
            next_owner,
        });
    }
    if schema_name.eq_ignore_ascii_case("temp") {
        return resolve_local_view_for_join_limits(
            conn,
            &name.name,
            PragmaSchemaScope::Temp,
            "main",
            None,
        )
        .map(|(view_key, view, next_owner)| ResolvedCatalogView::Local {
            view_key,
            view,
            next_owner,
        });
    }
    if conn.attached_schemas.borrow().find(schema_name).is_some() {
        return Some(ResolvedCatalogView::Attached {
            schema: schema_name.to_owned(),
            name: name.name.clone(),
        });
    }
    None
}

/// Iteratively discover and evaluate all views reachable from `root_select` on
/// `conn` in topological post-order, populating `view_cache` and updating `most`
/// with O(1) native stack usage regardless of view-chain depth.
fn warm_join_limit_views_for_select(
    conn: &Connection,
    root_select: &SelectStatement,
    persistent_owner_label: Option<&str>,
    view_cache: &mut HashMap<String, Option<usize>>,
    most: &mut usize,
) -> Result<()> {
    let initial_refs = collect_unshadowed_catalog_refs(root_select);
    warm_join_limit_views_from_refs(
        conn,
        initial_refs,
        persistent_owner_label,
        view_cache,
        most,
    )
}

fn warm_join_limit_views_from_refs(
    conn: &Connection,
    initial_refs: Vec<QualifiedName>,
    root_owner_label: Option<&str>,
    view_cache: &mut HashMap<String, Option<usize>>,
    most: &mut usize,
) -> Result<()> {
    enum WarmFrame {
        Enter {
            view_key: String,
            view: ViewDef,
            owner_label: Option<String>,
        },
        Exit {
            view_key: String,
            view: ViewDef,
            owner_label: Option<String>,
        },
    }

    let mut stack: Vec<WarmFrame> = Vec::new();
    let mut active_views: HashSet<String> = HashSet::new();
    let mut attached_pending: Vec<(String, String)> = Vec::new();
    let mut steps = 0_usize;

    for name in initial_refs.into_iter().rev() {
        match resolve_catalog_view_for_join_limits(conn, &name, root_owner_label) {
            Some(ResolvedCatalogView::Local {
                view_key,
                view,
                next_owner,
            }) => {
                if !view_cache.contains_key(&view_key) {
                    stack.push(WarmFrame::Enter {
                        view_key,
                        view,
                        owner_label: next_owner,
                    });
                }
            }
            Some(ResolvedCatalogView::Attached { schema, name }) => {
                attached_pending.push((schema, name));
            }
            None => {}
        }
    }

    while let Some(frame) = stack.pop() {
        conn.checkpoint_bounded_work(&mut steps)?;
        if *most > MAX_FLATTENED_FROM_TERMS {
            return Ok(());
        }
        match frame {
            WarmFrame::Enter {
                view_key,
                view,
                owner_label,
            } => {
                if view_cache.contains_key(&view_key) || !active_views.insert(view_key.clone()) {
                    continue;
                }
                let child_refs = collect_unshadowed_catalog_refs(&view.query);
                let child_owner = owner_label.clone();
                stack.push(WarmFrame::Exit {
                    view_key,
                    view,
                    owner_label,
                });
                for child_name in child_refs.into_iter().rev() {
                    match resolve_catalog_view_for_join_limits(
                        conn,
                        &child_name,
                        child_owner.as_deref(),
                    ) {
                        Some(ResolvedCatalogView::Local {
                            view_key: dep_key,
                            view: dep_view,
                            next_owner,
                        }) => {
                            if !view_cache.contains_key(&dep_key) && !active_views.contains(&dep_key)
                            {
                                stack.push(WarmFrame::Enter {
                                    view_key: dep_key,
                                    view: dep_view,
                                    owner_label: next_owner,
                                });
                            }
                        }
                        Some(ResolvedCatalogView::Attached { schema, name }) => {
                            attached_pending.push((schema, name));
                        }
                        None => {}
                    }
                }
            }
            WarmFrame::Exit {
                view_key,
                view,
                owner_label,
            } => {
                // Any attached views referenced by a TEMP view must be warmed
                // before evaluating the TEMP view itself. Persistent views stay
                // pinned to their own schema, so attached hops never nest.
                if !attached_pending.is_empty() {
                    for (schema, rel_name) in std::mem::take(&mut attached_pending) {
                        let _ = conn.with_attached_connection(&schema, |attached| {
                            if let Some((att_key, att_view, att_owner)) =
                                resolve_local_view_for_join_limits(
                                    attached,
                                    &rel_name,
                                    PragmaSchemaScope::Main,
                                    &schema,
                                    Some(&schema),
                                )
                                && !view_cache.contains_key(&att_key)
                            {
                                warm_join_limit_attached_local_view(
                                    attached,
                                    att_key,
                                    att_view,
                                    att_owner,
                                    view_cache,
                                    most,
                                )?;
                            }
                            Ok(())
                        });
                    }
                }
                let is_flattenable = flattenable(&view.query);
                let mut limits = JoinTermLimits::new(conn, owner_label, view_cache, *most);
                let cached = limits.eval_select(&view.query, is_flattenable)?;
                *most = (*most).max(limits.most);
                active_views.remove(&view_key);
                view_cache.insert(view_key, cached);
            }
        }
    }

    for (schema, rel_name) in attached_pending {
        if *most > MAX_FLATTENED_FROM_TERMS {
            return Ok(());
        }
        conn.with_attached_connection(&schema, |attached| {
            if let Some((att_key, att_view, att_owner)) = resolve_local_view_for_join_limits(
                attached,
                &rel_name,
                PragmaSchemaScope::Main,
                &schema,
                Some(&schema),
            ) && !view_cache.contains_key(&att_key)
            {
                warm_join_limit_attached_local_view(
                    attached, att_key, att_view, att_owner, view_cache, most,
                )?;
            }
            Ok(())
        })?;
    }

    Ok(())
}

/// Warm a single attached database's local view DAG iteratively (no further
/// attached hops exist because persistent views stay pinned to their schema).
fn warm_join_limit_attached_local_view(
    attached: &Connection,
    root_key: String,
    root_view: ViewDef,
    root_owner: Option<String>,
    view_cache: &mut HashMap<String, Option<usize>>,
    most: &mut usize,
) -> Result<()> {
    enum AttFrame {
        Enter {
            view_key: String,
            view: ViewDef,
            owner_label: Option<String>,
        },
        Exit {
            view_key: String,
            view: ViewDef,
            owner_label: Option<String>,
        },
    }

    let mut stack = vec![AttFrame::Enter {
        view_key: root_key,
        view: root_view,
        owner_label: root_owner,
    }];
    let mut active: HashSet<String> = HashSet::new();
    let mut steps = 0_usize;

    while let Some(frame) = stack.pop() {
        attached.checkpoint_bounded_work(&mut steps)?;
        if *most > MAX_FLATTENED_FROM_TERMS {
            return Ok(());
        }
        match frame {
            AttFrame::Enter {
                view_key,
                view,
                owner_label,
            } => {
                if view_cache.contains_key(&view_key) || !active.insert(view_key.clone()) {
                    continue;
                }
                let child_refs = collect_unshadowed_catalog_refs(&view.query);
                let child_owner = owner_label.clone();
                stack.push(AttFrame::Exit {
                    view_key,
                    view,
                    owner_label,
                });
                let owner_str = child_owner.as_deref().unwrap_or("main");
                for child_name in child_refs.into_iter().rev() {
                    if let Some(schema) = child_name.schema.as_deref()
                        && !schema.eq_ignore_ascii_case(owner_str)
                    {
                        continue;
                    }
                    if let Some((dep_key, dep_view, next_owner)) =
                        resolve_local_view_for_join_limits(
                            attached,
                            &child_name.name,
                            PragmaSchemaScope::Main,
                            owner_str,
                            child_owner.as_deref(),
                        )
                        && !view_cache.contains_key(&dep_key)
                        && !active.contains(&dep_key)
                    {
                        stack.push(AttFrame::Enter {
                            view_key: dep_key,
                            view: dep_view,
                            owner_label: next_owner,
                        });
                    }
                }
            }
            AttFrame::Exit {
                view_key,
                view,
                owner_label,
            } => {
                let is_flattenable = flattenable(&view.query);
                let mut limits = JoinTermLimits::new(attached, owner_label, view_cache, *most);
                let cached = limits.eval_select(&view.query, is_flattenable)?;
                *most = (*most).max(limits.most);
                active.remove(&view_key);
                view_cache.insert(view_key, cached);
            }
        }
    }
    Ok(())
}

struct JoinTermLimits<'conn, 'cache, 'ast> {
    /// Connection whose catalog is currently searched for views/tables.
    conn: &'conn Connection,
    /// Persistent view owner schema label (`main` or an attached alias).
    /// `None` outside persistent views (and inside TEMP views), where the
    /// normal TEMP -> MAIN -> attached search order applies.
    persistent_owner_label: Option<String>,
    /// The most terms one SELECT joins, saturated just past the larger limit.
    most: usize,
    /// The WITH clauses in scope, outermost first.
    scopes: Vec<&'ast [fsqlite_ast::Cte]>,
    /// The CTEs being expanded: a reference to one is a recursive
    /// self-reference, which is not expanded.
    active: Vec<(usize, usize)>,
    /// Memoized CTE term counts keyed by `(scope_index, cte_index)` within the
    /// active `WITH` stack: `Some(n)` if the CTE is flattenable with `n`
    /// flattened terms, `None` if non-flattenable (its own SELECT was already
    /// folded into `most`). Cleared when leaving a scope.
    cte_cache: HashMap<(usize, usize), Option<usize>>,
    /// Pre-warmed memoized view term counts keyed by view identity.
    view_cache: &'cache HashMap<String, Option<usize>>,
}

enum JoinTask<'ast> {
    Select(&'ast SelectStatement),
    FlattenedSelect(&'ast SelectStatement),
    LeaveScope(usize),
    Core(&'ast SelectCore),
    ListTerms(&'ast FromClause),
    Item(&'ast TableOrSubquery, bool),
    Expr(&'ast Expr),
    UpdateMost,
    AddTerm,
    FoldToMostAndPushOne,
    PushConst(usize),
    FinishCte {
        found: (usize, usize),
        outer: bool,
        can_flatten: bool,
        hidden_scopes: Vec<&'ast [fsqlite_ast::Cte]>,
        hidden_cache: HashMap<(usize, usize), Option<usize>>,
    },
}

impl<'conn, 'cache, 'ast> JoinTermLimits<'conn, 'cache, 'ast> {
    fn new(
        conn: &'conn Connection,
        persistent_owner_label: Option<String>,
        view_cache: &'cache HashMap<String, Option<usize>>,
        most: usize,
    ) -> Self {
        Self {
            conn,
            persistent_owner_label,
            most,
            scopes: Vec::new(),
            active: Vec::new(),
            cte_cache: HashMap::new(),
            view_cache,
        }
    }

    fn eval_select(
        &mut self,
        root: &'ast SelectStatement,
        flattened: bool,
    ) -> Result<Option<usize>> {
        if self.most > MAX_FLATTENED_FROM_TERMS {
            return Ok(flattened.then_some(MAX_FLATTENED_FROM_TERMS + 1));
        }
        let mut stack: Vec<JoinTask<'ast>> = Vec::new();
        let mut vals: Vec<usize> = Vec::new();
        let mut steps = 0_usize;
        if flattened {
            stack.push(JoinTask::FlattenedSelect(root));
        } else {
            stack.push(JoinTask::Select(root));
        }

        while let Some(task) = stack.pop() {
            self.conn.checkpoint_bounded_work(&mut steps)?;
            if self.most > MAX_FLATTENED_FROM_TERMS {
                break;
            }
            match task {
                JoinTask::Select(select) => {
                    if let Some(with) = &select.with {
                        let scope_idx = self.scopes.len();
                        self.scopes.push(&with.ctes);
                        stack.push(JoinTask::LeaveScope(scope_idx));
                    }
                    if let Some(limit) = &select.limit {
                        if let Some(offset) = &limit.offset {
                            stack.push(JoinTask::Expr(offset));
                        }
                        stack.push(JoinTask::Expr(&limit.limit));
                    }
                    for term in select.order_by.iter().rev() {
                        stack.push(JoinTask::Expr(&term.expr));
                    }
                    for (_, core) in select.body.compounds.iter().rev() {
                        stack.push(JoinTask::UpdateMost);
                        stack.push(JoinTask::Core(core));
                    }
                    stack.push(JoinTask::UpdateMost);
                    stack.push(JoinTask::Core(&select.body.select));
                }
                JoinTask::FlattenedSelect(select) => {
                    if let Some(with) = &select.with {
                        let scope_idx = self.scopes.len();
                        self.scopes.push(&with.ctes);
                        stack.push(JoinTask::LeaveScope(scope_idx));
                    }
                    for term in select.order_by.iter().rev() {
                        stack.push(JoinTask::Expr(&term.expr));
                    }
                    stack.push(JoinTask::Core(&select.body.select));
                }
                JoinTask::LeaveScope(scope_idx) => {
                    self.scopes.pop();
                    self.cte_cache.retain(|&(s, _), _| s < scope_idx);
                }
                JoinTask::Core(core) => match core {
                    SelectCore::Values(rows) => {
                        for expr in rows.iter().flatten().rev() {
                            stack.push(JoinTask::Expr(expr));
                        }
                        vals.push(0);
                    }
                    SelectCore::Select {
                        columns,
                        from,
                        where_clause,
                        group_by,
                        having,
                        ..
                    } => {
                        if let Some(h) = having.as_deref() {
                            stack.push(JoinTask::Expr(h));
                        }
                        for expr in group_by.iter().rev() {
                            stack.push(JoinTask::Expr(expr));
                        }
                        if let Some(w) = where_clause.as_deref() {
                            stack.push(JoinTask::Expr(w));
                        }
                        for column in columns.iter().rev() {
                            if let ResultColumn::Expr { expr, .. } = column {
                                stack.push(JoinTask::Expr(expr));
                            }
                        }
                        if let Some(from) = from {
                            stack.push(JoinTask::ListTerms(from));
                        } else {
                            vals.push(0);
                        }
                    }
                },
                JoinTask::ListTerms(from) => {
                    vals.push(0);
                    for join in from.joins.iter().rev() {
                        let outer = matches!(
                            join.join_type.kind,
                            JoinKind::Left | JoinKind::Right | JoinKind::Full
                        );
                        if let Some(fsqlite_ast::JoinConstraint::On(expr)) = &join.constraint {
                            stack.push(JoinTask::Expr(expr));
                        }
                        stack.push(JoinTask::AddTerm);
                        stack.push(JoinTask::Item(&join.table, outer));
                    }
                    stack.push(JoinTask::AddTerm);
                    stack.push(JoinTask::Item(&from.source, false));
                }
                JoinTask::Item(item, outer) => match item {
                    TableOrSubquery::Table { name, .. } => {
                        if name.schema.is_none()
                            && let Some(found) = self.visible_cte(&name.name)
                        {
                            if self.active.contains(&found) {
                                vals.push(1);
                                continue;
                            }
                            if let Some(&cached) = self.cte_cache.get(&found) {
                                vals.push(self.apply_cached_terms(cached, outer));
                                continue;
                            }
                            let (scope, index) = found;
                            let cte = &self.scopes[scope][index];
                            let can_flatten =
                                cte.materialized != Some(fsqlite_ast::CteMaterialized::Materialized)
                                    && flattenable(&cte.query);
                            let hidden_scopes = self.scopes.split_off(scope + 1);
                            let saved_cte_cache = std::mem::take(&mut self.cte_cache);
                            let mut inner_cache = HashMap::new();
                            let mut hidden_cache = HashMap::new();
                            for (key, value) in saved_cte_cache {
                                if key.0 <= scope {
                                    inner_cache.insert(key, value);
                                } else {
                                    hidden_cache.insert(key, value);
                                }
                            }
                            self.cte_cache = inner_cache;
                            self.active.push(found);
                            stack.push(JoinTask::FinishCte {
                                found,
                                outer,
                                can_flatten,
                                hidden_scopes,
                                hidden_cache,
                            });
                            if can_flatten {
                                stack.push(JoinTask::FlattenedSelect(&cte.query));
                            } else {
                                stack.push(JoinTask::Select(&cte.query));
                            }
                            continue;
                        }
                        let terms = self.catalog_relation_terms(name, outer);
                        vals.push(terms);
                    }
                    TableOrSubquery::Subquery { query, .. } => {
                        if !outer && flattenable(query) {
                            stack.push(JoinTask::FlattenedSelect(query));
                        } else {
                            stack.push(JoinTask::PushConst(1));
                            stack.push(JoinTask::Select(query));
                        }
                    }
                    TableOrSubquery::ParenJoin(inner)
                        if !outer && !from_has_outer_join(inner) =>
                    {
                        stack.push(JoinTask::ListTerms(inner));
                    }
                    TableOrSubquery::ParenJoin(inner) => {
                        stack.push(JoinTask::FoldToMostAndPushOne);
                        stack.push(JoinTask::ListTerms(inner));
                    }
                    TableOrSubquery::TableFunction { args, .. } => {
                        for arg in args.iter().rev() {
                            stack.push(JoinTask::Expr(arg));
                        }
                        vals.push(1);
                    }
                },
                JoinTask::Expr(expr) => {
                    push_expr_children_for_subquery_walk(
                        expr,
                        &mut stack,
                        JoinTask::Expr,
                        JoinTask::Select,
                    );
                }
                JoinTask::UpdateMost => {
                    let terms = vals.pop().unwrap_or(0);
                    self.most = self.most.max(terms);
                }
                JoinTask::AddTerm => {
                    let item_terms = vals.pop().unwrap_or(0);
                    let acc = vals.last_mut().expect("ListTerms accumulator");
                    *acc = acc
                        .saturating_add(item_terms)
                        .min(MAX_FLATTENED_FROM_TERMS + 1);
                    if *acc > MAX_FLATTENED_FROM_TERMS {
                        self.most = self.most.max(*acc);
                    }
                }
                JoinTask::FoldToMostAndPushOne => {
                    let terms = vals.pop().unwrap_or(0);
                    self.most = self.most.max(terms);
                    vals.push(1);
                }
                JoinTask::PushConst(value) => {
                    vals.push(value);
                }
                JoinTask::FinishCte {
                    found,
                    outer,
                    can_flatten,
                    hidden_scopes,
                    hidden_cache,
                } => {
                    let cached = if can_flatten {
                        Some(vals.pop().unwrap_or(1))
                    } else {
                        None
                    };
                    self.active.pop();
                    self.scopes.extend(hidden_scopes);
                    self.cte_cache.extend(hidden_cache);
                    self.cte_cache.insert(found, cached);
                    vals.push(self.apply_cached_terms(cached, outer));
                }
            }
        }

        if flattened {
            if self.most > MAX_FLATTENED_FROM_TERMS {
                Ok(Some(MAX_FLATTENED_FROM_TERMS + 1))
            } else {
                Ok(Some(vals.pop().unwrap_or(0)))
            }
        } else {
            Ok(None)
        }
    }

    fn apply_cached_terms(&mut self, cached: Option<usize>, outer: bool) -> usize {
        match cached {
            Some(terms) if !outer => terms,
            Some(terms) => {
                self.most = self.most.max(terms);
                1
            }
            None => 1,
        }
    }

    fn catalog_relation_terms(&mut self, name: &QualifiedName, outer: bool) -> usize {
        match resolve_catalog_view_for_join_limits(
            self.conn,
            name,
            self.persistent_owner_label.as_deref(),
        ) {
            Some(ResolvedCatalogView::Local { view_key, .. }) => self
                .view_cache
                .get(&view_key)
                .copied()
                .map_or(1, |cached| self.apply_cached_terms(cached, outer)),
            Some(ResolvedCatalogView::Attached { schema, name: rel }) => {
                let mut cached_found = None;
                let _ = self.conn.with_attached_connection(&schema, |attached| {
                    if let Some((att_key, _, _)) = resolve_local_view_for_join_limits(
                        attached,
                        &rel,
                        PragmaSchemaScope::Main,
                        &schema,
                        Some(&schema),
                    ) {
                        cached_found = self.view_cache.get(&att_key).copied();
                    }
                    Ok(())
                });
                cached_found.map_or(1, |cached| self.apply_cached_terms(cached, outer))
            }
            None => 1,
        }
    }

    /// The innermost CTE of `name` in scope, as (scope, index in it).
    fn visible_cte(&self, name: &str) -> Option<(usize, usize)> {
        self.scopes
            .iter()
            .enumerate()
            .rev()
            .find_map(|(scope, ctes)| {
                ctes.iter()
                    .position(|cte| cte.name.eq_ignore_ascii_case(name))
                    .map(|index| (scope, index))
            })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn budget(sql: &str) -> Result<()> {
        let Statement::Select(select) = parse_single_statement(sql).expect("parses") else {
            panic!("not a SELECT: {sql}");
        };
        Connection::validate_cte_cursor_budget(&select)
    }

    fn chain(n: usize, derived: bool) -> String {
        let mut ctes = vec!["c0 AS (SELECT 1 AS x)".to_owned()];
        for i in 1..n {
            let source = if derived {
                format!("(SELECT x FROM c{})", i - 1)
            } else {
                format!("c{}", i - 1)
            };
            ctes.push(format!("c{i} AS (SELECT x FROM {source})"));
        }
        format!(
            "WITH {} SELECT x FROM (SELECT x FROM c{})",
            ctes.join(", "),
            n - 1
        )
    }

    fn doubling(k: usize) -> String {
        let mut ctes = vec!["c0 AS (SELECT 1 AS x)".to_owned()];
        for i in 1..=k {
            ctes.push(format!(
                "c{i} AS (SELECT a.x FROM c{0} AS a, c{0} AS b)",
                i - 1
            ));
        }
        format!("WITH {} SELECT x FROM c{k}", ctes.join(", "))
    }

    #[test]
    fn stock_boundaries_of_the_cursor_budget() {
        // Stock 3.54.1: the plain chain answers at 998 CTEs and is refused at
        // 999; the derived-table chain at 499 and 500; the doubling chain is
        // refused at c9.
        assert!(budget(&chain(998, false)).is_ok());
        assert!(matches!(
            budget(&chain(999, false)),
            Err(FrankenError::ViewNestingTooDeep { .. })
        ));
        assert!(budget(&chain(499, true)).is_ok());
        assert!(matches!(
            budget(&chain(500, true)),
            Err(FrankenError::ViewNestingTooDeep { .. })
        ));
        assert!(budget(&doubling(8)).is_ok());
        assert!(matches!(
            budget(&doubling(9)),
            Err(FrankenError::ViewNestingTooDeep { .. })
        ));
    }

    fn limits(sql: &str) -> Result<()> {
        let Statement::Select(select) = parse_single_statement(sql).expect("parses") else {
            panic!("not a SELECT: {sql}");
        };
        // `run_test` takes a body whose future yields `()`: carry the result
        // out (bd-7wn08).
        let mut result = None;
        asupersync::test_utils::run_test(|| async {
            let conn = Connection::open(":memory:").await.expect("open memory db");
            result = Some(conn.validate_join_term_limits(&select));
        });
        result.expect("the test body ran")
    }

    fn refused_with(result: &Result<()>, message: &str) -> bool {
        matches!(result, Err(FrankenError::FunctionError(text)) if text == message)
    }

    #[test]
    fn stock_join_term_limits_of_a_doubling_chain_and_a_plain_join() {
        // Stock 3.54.1: the doubling chain joins 2^k flattened terms, so 6
        // levels answer, 7 exceed the 64-table join and 8 the 200 terms.
        assert!(limits(&doubling(6)).is_ok());
        assert!(refused_with(
            &limits(&doubling(7)),
            "at most 64 tables in a join"
        ));
        assert!(refused_with(
            &limits(&doubling(8)),
            "too many FROM clause terms, max: 200"
        ));
        let join = |n: usize| {
            let items: Vec<String> = (1..=n).map(|i| format!("o AS o{i}")).collect();
            format!("SELECT count(*) FROM {}", items.join(", "))
        };
        assert!(limits(&join(64)).is_ok());
        assert!(refused_with(
            &limits(&join(65)),
            "at most 64 tables in a join"
        ));
        assert!(refused_with(
            &limits(&format!("SELECT ({})", join(65))),
            "at most 64 tables in a join"
        ));
        // Bodies stock does not flatten (DISTINCT, an outer join, LIMIT) are
        // one term each, so the chain stays small.
        let chain = |body: &dyn Fn(usize) -> String| {
            let mut ctes = vec!["c0 AS (SELECT 1 AS x)".to_owned()];
            ctes.extend((1..=8).map(|i| format!("c{i} AS ({})", body(i - 1))));
            format!("WITH {} SELECT x FROM c8", ctes.join(", "))
        };
        for sql in [
            chain(&|p| format!("SELECT DISTINCT a.x FROM c{p} AS a, c{p} AS b")),
            chain(&|p| format!("SELECT a.x FROM c{p} AS a LEFT JOIN c{p} AS b ON 1")),
            chain(&|p| format!("SELECT a.x FROM c{p} AS a, c{p} AS b LIMIT 5")),
        ] {
            assert!(limits(&sql).is_ok(), "{sql}");
        }
    }

    #[test]
    fn a_recursive_self_reference_and_a_qualified_name_are_not_expanded() {
        // A recursive CTE's own reference is the recursive table, and
        // `main.c` never names a CTE, so neither multiplies cursors.
        assert!(
            budget(
                "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c WHERE x < 5) \
             SELECT x FROM c, c AS d"
            )
            .is_ok()
        );
        assert!(budget("WITH c(x) AS (SELECT 1) SELECT x FROM main.c").is_ok());
        assert!(budget("SELECT 1").is_ok());
    }

    #[test]
    fn non_first_paren_join_cursor_budget_boundaries() {
        let with_outer = |n: usize, outer: &str| {
            let mut ctes = vec!["c0 AS (SELECT 1 AS x)".to_owned()];
            for i in 1..n {
                ctes.push(format!("c{i} AS (SELECT x FROM c{})", i - 1));
            }
            format!(
                "WITH {} {}",
                ctes.join(", "),
                outer.replace("{last}", &format!("c{}", n - 1))
            )
        };
        let non_first = "SELECT x FROM base JOIN ({last} JOIN base AS b2)";
        let double_wrapped = "SELECT x FROM base JOIN (({last} JOIN base AS b2))";
        let two_nested = "SELECT x FROM base JOIN (base AS b2 JOIN ({last} JOIN base AS b3))";
        let leading = "SELECT x FROM ({last} JOIN base AS b2) JOIN base";
        let single_item = "SELECT x FROM base JOIN ({last})";

        assert!(budget(&with_outer(996, non_first)).is_ok());
        assert!(matches!(
            budget(&with_outer(997, non_first)),
            Err(FrankenError::ViewNestingTooDeep { .. })
        ));
        assert!(budget(&with_outer(996, double_wrapped)).is_ok());
        assert!(matches!(
            budget(&with_outer(997, double_wrapped)),
            Err(FrankenError::ViewNestingTooDeep { .. })
        ));
        assert!(budget(&with_outer(994, two_nested)).is_ok());
        assert!(matches!(
            budget(&with_outer(995, two_nested)),
            Err(FrankenError::ViewNestingTooDeep { .. })
        ));
        assert!(budget(&with_outer(997, leading)).is_ok());
        assert!(matches!(
            budget(&with_outer(998, leading)),
            Err(FrankenError::ViewNestingTooDeep { .. })
        ));
        assert!(budget(&with_outer(998, single_item)).is_ok());
        assert!(matches!(
            budget(&with_outer(999, single_item)),
            Err(FrankenError::ViewNestingTooDeep { .. })
        ));
    }
}
