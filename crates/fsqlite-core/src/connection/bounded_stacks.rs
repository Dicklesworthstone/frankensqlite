//! Bounded explicit-stack AST walkers, bottom-up subquery folding, and
//! iterative derived-table / view-source materialization (GH#547).
//!
//! Replaces call-stack recursion that previously relied on `stacker`/`psm`
//! stack growth with heap-allocated worklists running in O(1) native stack
//! space with cooperative cancellation checkpoints at bounded intervals.

#[allow(clippy::wildcard_imports)]
use super::*;

// ---------------------------------------------------------------------------
// 1. Iterative read-only AST walkers
// ---------------------------------------------------------------------------

/// Iterative replacement for `expr_contains_subquery_match`. Visits every
/// direct subquery in `root` in left-to-right source order without descending
/// into nested `SelectStatement`s (the caller's `matcher` decides whether to
/// stop).
pub(super) fn expr_contains_subquery_match_iter<'a>(
    root: &'a Expr,
    matcher: &mut impl FnMut(SubqueryExprRef<'a>) -> bool,
) -> bool {
    enum SubMatchItem<'a> {
        Expr(&'a Expr),
        TestIn(&'a SelectStatement),
    }

    let mut stack: SmallVec<[SubMatchItem<'_>; 32]> = SmallVec::new();
    stack.push(SubMatchItem::Expr(root));
    while let Some(item) = stack.pop() {
        let expr = match item {
            SubMatchItem::TestIn(subquery) => {
                if matcher(SubqueryExprRef::In(subquery)) {
                    return true;
                }
                continue;
            }
            SubMatchItem::Expr(expr) => expr,
        };
        match expr {
            Expr::Raise { message, .. } => {
                if let Some(msg) = message.as_deref() {
                    stack.push(SubMatchItem::Expr(msg));
                }
            }
            Expr::BoundOuterValue { .. }
            | Expr::Literal(_, _)
            | Expr::Column(_, _)
            | Expr::Placeholder(_, _) => {}
            Expr::BinaryOp { left, right, .. } => {
                stack.push(SubMatchItem::Expr(right));
                stack.push(SubMatchItem::Expr(left));
            }
            Expr::UnaryOp { expr: inner, .. }
            | Expr::IsNull { expr: inner, .. }
            | Expr::Cast { expr: inner, .. }
            | Expr::Collate { expr: inner, .. } => {
                stack.push(SubMatchItem::Expr(inner));
            }
            Expr::Between {
                expr: inner,
                low,
                high,
                ..
            } => {
                stack.push(SubMatchItem::Expr(high));
                stack.push(SubMatchItem::Expr(low));
                stack.push(SubMatchItem::Expr(inner));
            }
            Expr::In {
                expr: inner, set, ..
            } => {
                if matches!(set, InSet::List(values) if values.is_empty()) {
                    continue;
                }
                // Check `inner` before `set`, matching original left-to-right short-circuit.
                match set {
                    InSet::List(exprs) => {
                        for item in exprs.iter().rev() {
                            stack.push(SubMatchItem::Expr(item));
                        }
                        stack.push(SubMatchItem::Expr(inner));
                    }
                    InSet::Subquery(subquery) => {
                        stack.push(SubMatchItem::TestIn(subquery));
                        stack.push(SubMatchItem::Expr(inner));
                    }
                    InSet::Table(_) => {
                        stack.push(SubMatchItem::Expr(inner));
                    }
                }
            }
            Expr::Like {
                expr: inner,
                pattern,
                escape,
                ..
            } => {
                if let Some(esc) = escape.as_deref() {
                    stack.push(SubMatchItem::Expr(esc));
                }
                stack.push(SubMatchItem::Expr(pattern));
                stack.push(SubMatchItem::Expr(inner));
            }
            Expr::Case {
                operand,
                whens,
                else_expr,
                ..
            } => {
                if let Some(el) = else_expr.as_deref() {
                    stack.push(SubMatchItem::Expr(el));
                }
                for (when_expr, then_expr) in whens.iter().rev() {
                    stack.push(SubMatchItem::Expr(then_expr));
                    stack.push(SubMatchItem::Expr(when_expr));
                }
                if let Some(op) = operand.as_deref() {
                    stack.push(SubMatchItem::Expr(op));
                }
            }
            Expr::Subquery(subquery, _) => {
                if matcher(SubqueryExprRef::Scalar(subquery)) {
                    return true;
                }
            }
            Expr::Exists { subquery, .. } => {
                if matcher(SubqueryExprRef::Exists(subquery)) {
                    return true;
                }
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
                            stack.push(SubMatchItem::Expr(bound_expr));
                        }
                        if let FrameBound::Preceding(bound_expr)
                        | FrameBound::Following(bound_expr) = &frame.start
                        {
                            stack.push(SubMatchItem::Expr(bound_expr));
                        }
                    }
                    for term in window.order_by.iter().rev() {
                        stack.push(SubMatchItem::Expr(&term.expr));
                    }
                    for part in window.partition_by.iter().rev() {
                        stack.push(SubMatchItem::Expr(part));
                    }
                }
                if let Some(flt) = filter.as_deref() {
                    stack.push(SubMatchItem::Expr(flt));
                }
                for term in order_by.iter().rev() {
                    stack.push(SubMatchItem::Expr(&term.expr));
                }
                if let FunctionArgs::List(list) = args {
                    for arg in list.iter().rev() {
                        stack.push(SubMatchItem::Expr(arg));
                    }
                }
            }
            Expr::JsonAccess {
                expr: inner, path, ..
            } => {
                stack.push(SubMatchItem::Expr(path));
                stack.push(SubMatchItem::Expr(inner));
            }
            Expr::RowValue(values, _) => {
                for value in values.iter().rev() {
                    stack.push(SubMatchItem::Expr(value));
                }
            }
        }
    }
    false
}

/// Iterative deep subquery matcher across nested `SelectStatement`s and `Expr`s.
pub(super) fn expr_contains_subquery_matching_deep_iter(
    root: &Expr,
    conn: &Connection,
    predicate: &dyn Fn(SubqueryExprRef<'_>, &Connection) -> bool,
) -> bool {
    subquery_matching_deep_walk(DeepSubqueryItem::Expr(root), conn, predicate, &|_| false)
}

/// Whether `matches` accepts `root` or an expression in it, those of its
/// subqueries included.
pub(super) fn expr_contains_deep_iter(
    root: &Expr,
    conn: &Connection,
    matches: &dyn Fn(&Expr) -> bool,
) -> bool {
    subquery_matching_deep_walk(DeepSubqueryItem::Expr(root), conn, &|_, _| false, matches)
}

/// Whether, in `root` or one of its subqueries, `predicate` accepts a
/// subquery or `matches` an expression.
pub(super) fn expr_contains_deep_match_iter(
    root: &Expr,
    conn: &Connection,
    predicate: &dyn Fn(SubqueryExprRef<'_>, &Connection) -> bool,
    matches: &dyn Fn(&Expr) -> bool,
) -> bool {
    subquery_matching_deep_walk(DeepSubqueryItem::Expr(root), conn, predicate, matches)
}

/// [`expr_contains_deep_match_iter`] for a whole SELECT.
pub(super) fn select_contains_deep_match_iter(
    root: &SelectStatement,
    conn: &Connection,
    predicate: &dyn Fn(SubqueryExprRef<'_>, &Connection) -> bool,
    matches: &dyn Fn(&Expr) -> bool,
) -> bool {
    subquery_matching_deep_walk(DeepSubqueryItem::Select(root), conn, predicate, matches)
}

pub(super) fn select_contains_subquery_matching_iter(
    root: &SelectStatement,
    conn: &Connection,
    predicate: &dyn Fn(SubqueryExprRef<'_>, &Connection) -> bool,
) -> bool {
    subquery_matching_deep_walk(
        DeepSubqueryItem::Select(root),
        conn,
        predicate,
        &|_| false,
    )
}

enum DeepSubqueryItem<'a> {
    Select(&'a SelectStatement),
    Core(&'a SelectCore),
    From(&'a FromClause),
    Source(&'a TableOrSubquery),
    Window(&'a WindowSpec),
    Expr(&'a Expr),
}

fn push_window_spec_exprs<'a, T>(
    window: &'a WindowSpec,
    stack: &mut Vec<T>,
    mut make_expr: impl FnMut(&'a Expr) -> T,
) {
    if let Some(frame) = &window.frame {
        if let Some(FrameBound::Preceding(expr) | FrameBound::Following(expr)) = &frame.end {
            stack.push(make_expr(expr));
        }
        if let FrameBound::Preceding(expr) | FrameBound::Following(expr) = &frame.start {
            stack.push(make_expr(expr));
        }
    }
    for term in window.order_by.iter().rev() {
        stack.push(make_expr(&term.expr));
    }
    for expr in window.partition_by.iter().rev() {
        stack.push(make_expr(expr));
    }
}

fn subquery_matching_deep_walk(
    root: DeepSubqueryItem<'_>,
    conn: &Connection,
    predicate: &dyn Fn(SubqueryExprRef<'_>, &Connection) -> bool,
    matches: &dyn Fn(&Expr) -> bool,
) -> bool {
    let mut stack = vec![root];
    while let Some(item) = stack.pop() {
        if let DeepSubqueryItem::Expr(expr) = &item
            && matches(expr)
        {
            return true;
        }
        match item {
            DeepSubqueryItem::Select(select) => {
                if let Some(limit) = &select.limit {
                    if let Some(offset) = &limit.offset {
                        stack.push(DeepSubqueryItem::Expr(offset));
                    }
                    stack.push(DeepSubqueryItem::Expr(&limit.limit));
                }
                for term in select.order_by.iter().rev() {
                    stack.push(DeepSubqueryItem::Expr(&term.expr));
                }
                for (_, core) in select.body.compounds.iter().rev() {
                    stack.push(DeepSubqueryItem::Core(core));
                }
                stack.push(DeepSubqueryItem::Core(&select.body.select));
                if let Some(with) = &select.with {
                    for cte in with.ctes.iter().rev() {
                        stack.push(DeepSubqueryItem::Select(&cte.query));
                    }
                }
            }
            DeepSubqueryItem::Core(core) => match core {
                SelectCore::Values(rows) => {
                    for expr in rows.iter().flatten().rev() {
                        stack.push(DeepSubqueryItem::Expr(expr));
                    }
                }
                SelectCore::Select {
                    columns,
                    from,
                    where_clause,
                    group_by,
                    having,
                    windows,
                    ..
                } => {
                    for window in windows.iter().rev() {
                        stack.push(DeepSubqueryItem::Window(&window.spec));
                    }
                    if let Some(h) = having.as_deref() {
                        stack.push(DeepSubqueryItem::Expr(h));
                    }
                    for expr in group_by.iter().rev() {
                        stack.push(DeepSubqueryItem::Expr(expr));
                    }
                    if let Some(w) = where_clause.as_deref() {
                        stack.push(DeepSubqueryItem::Expr(w));
                    }
                    if let Some(from) = from {
                        stack.push(DeepSubqueryItem::From(from));
                    }
                    for column in columns.iter().rev() {
                        if let ResultColumn::Expr { expr, .. } = column {
                            stack.push(DeepSubqueryItem::Expr(expr));
                        }
                    }
                }
            },
            DeepSubqueryItem::From(from) => {
                for join in from.joins.iter().rev() {
                    if let Some(JoinConstraint::On(expr)) = &join.constraint {
                        stack.push(DeepSubqueryItem::Expr(expr));
                    }
                    stack.push(DeepSubqueryItem::Source(&join.table));
                }
                stack.push(DeepSubqueryItem::Source(&from.source));
            }
            DeepSubqueryItem::Source(source) => match source {
                TableOrSubquery::Table { .. } => {}
                TableOrSubquery::Subquery { query, .. } => {
                    stack.push(DeepSubqueryItem::Select(query));
                }
                TableOrSubquery::TableFunction { args, .. } => {
                    for arg in args.iter().rev() {
                        stack.push(DeepSubqueryItem::Expr(arg));
                    }
                }
                TableOrSubquery::ParenJoin(inner) => stack.push(DeepSubqueryItem::From(inner)),
            },
            DeepSubqueryItem::Window(window) => {
                push_window_spec_exprs(window, &mut stack, DeepSubqueryItem::Expr);
            }
            DeepSubqueryItem::Expr(expr) => match expr {
                Expr::Subquery(sub, _) => {
                    if predicate(SubqueryExprRef::Scalar(sub), conn) {
                        return true;
                    }
                    stack.push(DeepSubqueryItem::Select(sub));
                }
                Expr::Exists { subquery, .. } => {
                    if predicate(SubqueryExprRef::Exists(subquery), conn) {
                        return true;
                    }
                    stack.push(DeepSubqueryItem::Select(subquery));
                }
                Expr::In {
                    expr: inner, set, ..
                } => {
                    if matches!(set, InSet::List(values) if values.is_empty()) {
                        continue;
                    }
                    match set {
                        InSet::List(items) => {
                            for item in items.iter().rev() {
                                stack.push(DeepSubqueryItem::Expr(item));
                            }
                            stack.push(DeepSubqueryItem::Expr(inner));
                        }
                        InSet::Subquery(sub) => {
                            if predicate(SubqueryExprRef::In(sub), conn) {
                                return true;
                            }
                            stack.push(DeepSubqueryItem::Select(sub));
                            stack.push(DeepSubqueryItem::Expr(inner));
                        }
                        InSet::Table(_) => stack.push(DeepSubqueryItem::Expr(inner)),
                    }
                }
                Expr::Raise { message, .. } => {
                    if let Some(msg) = message.as_deref() {
                        stack.push(DeepSubqueryItem::Expr(msg));
                    }
                }
                Expr::BinaryOp { left, right, .. }
                | Expr::JsonAccess {
                    expr: left,
                    path: right,
                    ..
                } => {
                    stack.push(DeepSubqueryItem::Expr(right));
                    stack.push(DeepSubqueryItem::Expr(left));
                }
                Expr::UnaryOp { expr: inner, .. }
                | Expr::IsNull { expr: inner, .. }
                | Expr::Cast { expr: inner, .. }
                | Expr::Collate { expr: inner, .. } => {
                    stack.push(DeepSubqueryItem::Expr(inner));
                }
                Expr::Between {
                    expr: inner,
                    low,
                    high,
                    ..
                } => {
                    stack.push(DeepSubqueryItem::Expr(high));
                    stack.push(DeepSubqueryItem::Expr(low));
                    stack.push(DeepSubqueryItem::Expr(inner));
                }
                Expr::Like {
                    expr: inner,
                    pattern,
                    escape,
                    ..
                } => {
                    if let Some(esc) = escape.as_deref() {
                        stack.push(DeepSubqueryItem::Expr(esc));
                    }
                    stack.push(DeepSubqueryItem::Expr(pattern));
                    stack.push(DeepSubqueryItem::Expr(inner));
                }
                Expr::Case {
                    operand,
                    whens,
                    else_expr,
                    ..
                } => {
                    if let Some(el) = else_expr.as_deref() {
                        stack.push(DeepSubqueryItem::Expr(el));
                    }
                    for (w, t) in whens.iter().rev() {
                        stack.push(DeepSubqueryItem::Expr(t));
                        stack.push(DeepSubqueryItem::Expr(w));
                    }
                    if let Some(op) = operand.as_deref() {
                        stack.push(DeepSubqueryItem::Expr(op));
                    }
                }
                Expr::FunctionCall {
                    args,
                    order_by,
                    filter,
                    over,
                    ..
                } => {
                    if let Some(window) = over {
                        stack.push(DeepSubqueryItem::Window(window));
                    }
                    if let Some(flt) = filter.as_deref() {
                        stack.push(DeepSubqueryItem::Expr(flt));
                    }
                    for term in order_by.iter().rev() {
                        stack.push(DeepSubqueryItem::Expr(&term.expr));
                    }
                    if let FunctionArgs::List(list) = args {
                        for arg in list.iter().rev() {
                            stack.push(DeepSubqueryItem::Expr(arg));
                        }
                    }
                }
                Expr::RowValue(values, _) => {
                    for value in values.iter().rev() {
                        stack.push(DeepSubqueryItem::Expr(value));
                    }
                }
                Expr::BoundOuterValue { .. }
                | Expr::Literal(_, _)
                | Expr::Column(_, _)
                | Expr::Placeholder(_, _) => {}
            },
        }
    }
    false
}

/// Iterative replacement for `select_contains_expr_leaf`.
pub(super) fn select_contains_expr_leaf_iter(select: &SelectStatement, leaf: ExprLeaf) -> bool {
    contains_expr_leaf_walk(vec![DeepSubqueryItem::Select(select)], leaf)
}

/// [`select_contains_expr_leaf_iter`] over every expression of a SELECT,
/// INSERT, UPDATE or DELETE, or of the one an EXPLAIN shows; `false` for any
/// other statement (bd-1bque).
pub(super) fn statement_contains_expr_leaf(mut statement: &Statement, leaf: ExprLeaf) -> bool {
    while let Statement::Explain { stmt, .. } = statement {
        statement = stmt;
    }
    let mut stack: Vec<DeepSubqueryItem<'_>> = Vec::new();
    let (with, returning) = match statement {
        Statement::Select(select) => return select_contains_expr_leaf_iter(select, leaf),
        Statement::Insert(insert) => {
            match &insert.source {
                InsertSource::Values(rows) => {
                    stack.extend(rows.iter().flatten().map(DeepSubqueryItem::Expr));
                }
                InsertSource::Select(select) => stack.push(DeepSubqueryItem::Select(select)),
                InsertSource::DefaultValues => {}
            }
            for upsert in &insert.upsert {
                if let Some(target) = &upsert.target {
                    stack.extend(target.where_clause.as_ref().map(DeepSubqueryItem::Expr));
                }
                if let fsqlite_ast::UpsertAction::Update {
                    assignments,
                    where_clause,
                } = &upsert.action
                {
                    stack.extend(
                        assignments
                            .iter()
                            .map(|assignment| DeepSubqueryItem::Expr(&assignment.value)),
                    );
                    stack.extend(where_clause.as_deref().map(DeepSubqueryItem::Expr));
                }
            }
            (&insert.with, &insert.returning)
        }
        Statement::Update(update) => {
            stack.extend(
                update
                    .assignments
                    .iter()
                    .map(|assignment| DeepSubqueryItem::Expr(&assignment.value)),
            );
            stack.extend(update.from.as_ref().map(DeepSubqueryItem::From));
            stack.extend(update.where_clause.as_ref().map(DeepSubqueryItem::Expr));
            push_order_and_limit_exprs(&update.order_by, update.limit.as_ref(), &mut stack);
            (&update.with, &update.returning)
        }
        Statement::Delete(delete) => {
            stack.extend(delete.where_clause.as_ref().map(DeepSubqueryItem::Expr));
            push_order_and_limit_exprs(&delete.order_by, delete.limit.as_ref(), &mut stack);
            (&delete.with, &delete.returning)
        }
        _ => return false,
    };
    if let Some(with) = with {
        stack.extend(with.ctes.iter().map(|cte| DeepSubqueryItem::Select(&cte.query)));
    }
    for column in returning {
        if let ResultColumn::Expr { expr, .. } = column {
            stack.push(DeepSubqueryItem::Expr(expr));
        }
    }
    contains_expr_leaf_walk(stack, leaf)
}

fn push_order_and_limit_exprs<'a>(
    order_by: &'a [OrderingTerm],
    limit: Option<&'a LimitClause>,
    stack: &mut Vec<DeepSubqueryItem<'a>>,
) {
    stack.extend(
        order_by
            .iter()
            .map(|term| DeepSubqueryItem::Expr(&term.expr)),
    );
    if let Some(limit) = limit {
        stack.push(DeepSubqueryItem::Expr(&limit.limit));
        stack.extend(limit.offset.as_ref().map(DeepSubqueryItem::Expr));
    }
}

fn contains_expr_leaf_walk(mut stack: Vec<DeepSubqueryItem<'_>>, leaf: ExprLeaf) -> bool {
    while let Some(item) = stack.pop() {
        match item {
            DeepSubqueryItem::Select(sel) => {
                if let Some(limit) = &sel.limit {
                    if let Some(offset) = &limit.offset {
                        stack.push(DeepSubqueryItem::Expr(offset));
                    }
                    stack.push(DeepSubqueryItem::Expr(&limit.limit));
                }
                for term in sel.order_by.iter().rev() {
                    stack.push(DeepSubqueryItem::Expr(&term.expr));
                }
                for (_, core) in sel.body.compounds.iter().rev() {
                    stack.push(DeepSubqueryItem::Core(core));
                }
                stack.push(DeepSubqueryItem::Core(&sel.body.select));
                if let Some(with) = &sel.with {
                    for cte in with.ctes.iter().rev() {
                        stack.push(DeepSubqueryItem::Select(&cte.query));
                    }
                }
            }
            DeepSubqueryItem::Core(core) => match core {
                SelectCore::Values(rows) => {
                    for expr in rows.iter().flatten().rev() {
                        stack.push(DeepSubqueryItem::Expr(expr));
                    }
                }
                SelectCore::Select {
                    columns,
                    from,
                    where_clause,
                    group_by,
                    having,
                    windows,
                    ..
                } => {
                    for window in windows.iter().rev() {
                        stack.push(DeepSubqueryItem::Window(&window.spec));
                    }
                    if let Some(h) = having.as_deref() {
                        stack.push(DeepSubqueryItem::Expr(h));
                    }
                    for expr in group_by.iter().rev() {
                        stack.push(DeepSubqueryItem::Expr(expr));
                    }
                    if let Some(w) = where_clause.as_deref() {
                        stack.push(DeepSubqueryItem::Expr(w));
                    }
                    if let Some(from) = from {
                        stack.push(DeepSubqueryItem::From(from));
                    }
                    for column in columns.iter().rev() {
                        if let ResultColumn::Expr { expr, .. } = column {
                            stack.push(DeepSubqueryItem::Expr(expr));
                        }
                    }
                }
            },
            DeepSubqueryItem::From(from) => {
                for join in from.joins.iter().rev() {
                    if let Some(JoinConstraint::On(expr)) = &join.constraint {
                        stack.push(DeepSubqueryItem::Expr(expr));
                    }
                    stack.push(DeepSubqueryItem::Source(&join.table));
                }
                stack.push(DeepSubqueryItem::Source(&from.source));
            }
            DeepSubqueryItem::Source(source) => match source {
                TableOrSubquery::Table { .. } => {}
                TableOrSubquery::Subquery { query, .. } => {
                    stack.push(DeepSubqueryItem::Select(query));
                }
                TableOrSubquery::TableFunction { args, .. } => {
                    for arg in args.iter().rev() {
                        stack.push(DeepSubqueryItem::Expr(arg));
                    }
                }
                TableOrSubquery::ParenJoin(inner) => stack.push(DeepSubqueryItem::From(inner)),
            },
            DeepSubqueryItem::Window(window) => {
                push_window_spec_exprs(window, &mut stack, DeepSubqueryItem::Expr);
            }
            DeepSubqueryItem::Expr(expr) => match expr {
                _ if leaf == ExprLeaf::RowValueSubquery
                    && may_compare_subquery_as_row_value(expr) =>
                {
                    return true;
                }
                Expr::Placeholder(kind, _)
                    if leaf == ExprLeaf::Placeholder
                        || (leaf == ExprLeaf::UnnumberedPlaceholder
                            && !matches!(kind, PlaceholderType::Numbered(_))) =>
                {
                    return true;
                }
                Expr::BoundOuterValue { .. } if leaf == ExprLeaf::BoundOuterValue => return true,
                Expr::BinaryOp {
                    left,
                    op: BinaryOp::And | BinaryOp::Or,
                    right,
                    ..
                } if leaf == ExprLeaf::ConstantAndOrOperand
                    && (try_fold_constant_value(left).is_some()
                        || try_fold_constant_value(right).is_some()) =>
                {
                    return true;
                }
                Expr::FunctionCall {
                    name,
                    args,
                    order_by,
                    filter,
                    over,
                    ..
                } => {
                    if leaf == ExprLeaf::DmlStateFunction
                        && matches!(args, FunctionArgs::List(list) if list.is_empty())
                        && (name.eq_ignore_ascii_case("last_insert_rowid")
                            || name.eq_ignore_ascii_case("total_changes")
                            || name.eq_ignore_ascii_case("changes"))
                    {
                        return true;
                    }
                    if let Some(window) = over {
                        stack.push(DeepSubqueryItem::Window(window));
                    }
                    if let Some(flt) = filter.as_deref() {
                        stack.push(DeepSubqueryItem::Expr(flt));
                    }
                    for term in order_by.iter().rev() {
                        stack.push(DeepSubqueryItem::Expr(&term.expr));
                    }
                    if let FunctionArgs::List(list) = args {
                        for arg in list.iter().rev() {
                            stack.push(DeepSubqueryItem::Expr(arg));
                        }
                    }
                }
                Expr::Subquery(sub, _) | Expr::Exists { subquery: sub, .. } => {
                    stack.push(DeepSubqueryItem::Select(sub));
                }
                Expr::In {
                    expr: inner, set, ..
                } => {
                    match set {
                        InSet::List(items) => {
                            for item in items.iter().rev() {
                                stack.push(DeepSubqueryItem::Expr(item));
                            }
                        }
                        InSet::Subquery(sub) => stack.push(DeepSubqueryItem::Select(sub)),
                        InSet::Table(_) => {}
                    }
                    stack.push(DeepSubqueryItem::Expr(inner));
                }
                Expr::Raise { message, .. } => {
                    if let Some(msg) = message.as_deref() {
                        stack.push(DeepSubqueryItem::Expr(msg));
                    }
                }
                Expr::BinaryOp { left, right, .. }
                | Expr::JsonAccess {
                    expr: left,
                    path: right,
                    ..
                } => {
                    stack.push(DeepSubqueryItem::Expr(right));
                    stack.push(DeepSubqueryItem::Expr(left));
                }
                Expr::UnaryOp { expr: inner, .. }
                | Expr::IsNull { expr: inner, .. }
                | Expr::Cast { expr: inner, .. }
                | Expr::Collate { expr: inner, .. } => {
                    stack.push(DeepSubqueryItem::Expr(inner));
                }
                Expr::Between {
                    expr: inner,
                    low,
                    high,
                    ..
                } => {
                    stack.push(DeepSubqueryItem::Expr(high));
                    stack.push(DeepSubqueryItem::Expr(low));
                    stack.push(DeepSubqueryItem::Expr(inner));
                }
                Expr::Like {
                    expr: inner,
                    pattern,
                    escape,
                    ..
                } => {
                    if let Some(esc) = escape.as_deref() {
                        stack.push(DeepSubqueryItem::Expr(esc));
                    }
                    stack.push(DeepSubqueryItem::Expr(pattern));
                    stack.push(DeepSubqueryItem::Expr(inner));
                }
                Expr::Case {
                    operand,
                    whens,
                    else_expr,
                    ..
                } => {
                    if let Some(el) = else_expr.as_deref() {
                        stack.push(DeepSubqueryItem::Expr(el));
                    }
                    for (w, t) in whens.iter().rev() {
                        stack.push(DeepSubqueryItem::Expr(t));
                        stack.push(DeepSubqueryItem::Expr(w));
                    }
                    if let Some(op) = operand.as_deref() {
                        stack.push(DeepSubqueryItem::Expr(op));
                    }
                }
                Expr::RowValue(values, _) => {
                    for value in values.iter().rev() {
                        stack.push(DeepSubqueryItem::Expr(value));
                    }
                }
                Expr::BoundOuterValue { .. }
                | Expr::Literal(_, _)
                | Expr::Column(_, _)
                | Expr::Placeholder(_, _) => {}
            },
        }
    }
    false
}

/// Fast O(N) iterative check for whether `select` contains any `Expr::Column`
/// reference anywhere inside it. A `SelectStatement` with zero column
/// references can never be correlated.
pub(super) fn select_contains_any_column_ref_iter(select: &SelectStatement) -> bool {
    let mut stack = vec![DeepSubqueryItem::Select(select)];
    while let Some(item) = stack.pop() {
        match item {
            DeepSubqueryItem::Select(sel) => {
                if let Some(limit) = &sel.limit {
                    if let Some(offset) = &limit.offset {
                        stack.push(DeepSubqueryItem::Expr(offset));
                    }
                    stack.push(DeepSubqueryItem::Expr(&limit.limit));
                }
                for term in sel.order_by.iter().rev() {
                    stack.push(DeepSubqueryItem::Expr(&term.expr));
                }
                for (_, core) in sel.body.compounds.iter().rev() {
                    stack.push(DeepSubqueryItem::Core(core));
                }
                stack.push(DeepSubqueryItem::Core(&sel.body.select));
                if let Some(with) = &sel.with {
                    for cte in with.ctes.iter().rev() {
                        stack.push(DeepSubqueryItem::Select(&cte.query));
                    }
                }
            }
            DeepSubqueryItem::Core(core) => match core {
                SelectCore::Values(rows) => {
                    for expr in rows.iter().flatten().rev() {
                        stack.push(DeepSubqueryItem::Expr(expr));
                    }
                }
                SelectCore::Select {
                    columns,
                    from,
                    where_clause,
                    group_by,
                    having,
                    windows,
                    ..
                } => {
                    for window in windows.iter().rev() {
                        stack.push(DeepSubqueryItem::Window(&window.spec));
                    }
                    if let Some(h) = having.as_deref() {
                        stack.push(DeepSubqueryItem::Expr(h));
                    }
                    for expr in group_by.iter().rev() {
                        stack.push(DeepSubqueryItem::Expr(expr));
                    }
                    if let Some(w) = where_clause.as_deref() {
                        stack.push(DeepSubqueryItem::Expr(w));
                    }
                    if let Some(from) = from {
                        stack.push(DeepSubqueryItem::From(from));
                    }
                    for column in columns.iter().rev() {
                        if let ResultColumn::Expr { expr, .. } = column {
                            stack.push(DeepSubqueryItem::Expr(expr));
                        }
                    }
                }
            },
            DeepSubqueryItem::From(from) => {
                for join in from.joins.iter().rev() {
                    if let Some(JoinConstraint::On(expr)) = &join.constraint {
                        stack.push(DeepSubqueryItem::Expr(expr));
                    }
                    stack.push(DeepSubqueryItem::Source(&join.table));
                }
                stack.push(DeepSubqueryItem::Source(&from.source));
            }
            DeepSubqueryItem::Source(source) => match source {
                TableOrSubquery::Table { .. } => {}
                TableOrSubquery::Subquery { query, .. } => {
                    stack.push(DeepSubqueryItem::Select(query));
                }
                TableOrSubquery::TableFunction { args, .. } => {
                    for arg in args.iter().rev() {
                        stack.push(DeepSubqueryItem::Expr(arg));
                    }
                }
                TableOrSubquery::ParenJoin(inner) => stack.push(DeepSubqueryItem::From(inner)),
            },
            DeepSubqueryItem::Window(window) => {
                push_window_spec_exprs(window, &mut stack, DeepSubqueryItem::Expr);
            }
            DeepSubqueryItem::Expr(expr) => match expr {
                Expr::Column(_, _) => return true,
                Expr::Subquery(sub, _) | Expr::Exists { subquery: sub, .. } => {
                    stack.push(DeepSubqueryItem::Select(sub));
                }
                Expr::In {
                    expr: inner, set, ..
                } => {
                    match set {
                        InSet::List(items) => {
                            for item in items.iter().rev() {
                                stack.push(DeepSubqueryItem::Expr(item));
                            }
                        }
                        InSet::Subquery(sub) => stack.push(DeepSubqueryItem::Select(sub)),
                        InSet::Table(_) => {}
                    }
                    stack.push(DeepSubqueryItem::Expr(inner));
                }
                Expr::Raise { message, .. } => {
                    if let Some(msg) = message.as_deref() {
                        stack.push(DeepSubqueryItem::Expr(msg));
                    }
                }
                Expr::BinaryOp { left, right, .. }
                | Expr::JsonAccess {
                    expr: left,
                    path: right,
                    ..
                } => {
                    stack.push(DeepSubqueryItem::Expr(right));
                    stack.push(DeepSubqueryItem::Expr(left));
                }
                Expr::UnaryOp { expr: inner, .. }
                | Expr::IsNull { expr: inner, .. }
                | Expr::Cast { expr: inner, .. }
                | Expr::Collate { expr: inner, .. } => {
                    stack.push(DeepSubqueryItem::Expr(inner));
                }
                Expr::Between {
                    expr: inner,
                    low,
                    high,
                    ..
                } => {
                    stack.push(DeepSubqueryItem::Expr(high));
                    stack.push(DeepSubqueryItem::Expr(low));
                    stack.push(DeepSubqueryItem::Expr(inner));
                }
                Expr::Like {
                    expr: inner,
                    pattern,
                    escape,
                    ..
                } => {
                    if let Some(esc) = escape.as_deref() {
                        stack.push(DeepSubqueryItem::Expr(esc));
                    }
                    stack.push(DeepSubqueryItem::Expr(pattern));
                    stack.push(DeepSubqueryItem::Expr(inner));
                }
                Expr::Case {
                    operand,
                    whens,
                    else_expr,
                    ..
                } => {
                    if let Some(el) = else_expr.as_deref() {
                        stack.push(DeepSubqueryItem::Expr(el));
                    }
                    for (w, t) in whens.iter().rev() {
                        stack.push(DeepSubqueryItem::Expr(t));
                        stack.push(DeepSubqueryItem::Expr(w));
                    }
                    if let Some(op) = operand.as_deref() {
                        stack.push(DeepSubqueryItem::Expr(op));
                    }
                }
                Expr::FunctionCall {
                    args,
                    order_by,
                    filter,
                    over,
                    ..
                } => {
                    if let Some(window) = over {
                        stack.push(DeepSubqueryItem::Window(window));
                    }
                    if let Some(flt) = filter.as_deref() {
                        stack.push(DeepSubqueryItem::Expr(flt));
                    }
                    for term in order_by.iter().rev() {
                        stack.push(DeepSubqueryItem::Expr(&term.expr));
                    }
                    if let FunctionArgs::List(list) = args {
                        for arg in list.iter().rev() {
                            stack.push(DeepSubqueryItem::Expr(arg));
                        }
                    }
                }
                Expr::RowValue(values, _) => {
                    for value in values.iter().rev() {
                        stack.push(DeepSubqueryItem::Expr(value));
                    }
                }
                Expr::BoundOuterValue { .. }
                | Expr::Literal(_, _)
                | Expr::Placeholder(_, _) => {}
            },
        }
    }
    false
}

/// Iterative replacement for `select_contains_relation_reference`.
pub(super) fn select_contains_relation_reference_iter(
    select: &SelectStatement,
    predicate: &mut impl RelationReferencePredicate,
) -> bool {
    let mut stack = vec![DeepSubqueryItem::Select(select)];
    while let Some(item) = stack.pop() {
        match item {
            DeepSubqueryItem::Select(sel) => {
                if !predicate.enter_select(sel) {
                    continue;
                }
                if let Some(limit) = &sel.limit {
                    if let Some(offset) = &limit.offset {
                        stack.push(DeepSubqueryItem::Expr(offset));
                    }
                    stack.push(DeepSubqueryItem::Expr(&limit.limit));
                }
                for term in sel.order_by.iter().rev() {
                    stack.push(DeepSubqueryItem::Expr(&term.expr));
                }
                for (_, core) in sel.body.compounds.iter().rev() {
                    stack.push(DeepSubqueryItem::Core(core));
                }
                stack.push(DeepSubqueryItem::Core(&sel.body.select));
                if let Some(with) = &sel.with {
                    for cte in with.ctes.iter().rev() {
                        if predicate.visit_cte(sel, cte) {
                            stack.push(DeepSubqueryItem::Select(&cte.query));
                        }
                    }
                }
            }
            DeepSubqueryItem::Core(core) => match core {
                SelectCore::Values(rows) => {
                    for expr in rows.iter().flatten().rev() {
                        stack.push(DeepSubqueryItem::Expr(expr));
                    }
                }
                SelectCore::Select {
                    columns,
                    from,
                    where_clause,
                    group_by,
                    having,
                    windows,
                    ..
                } => {
                    for window in windows.iter().rev() {
                        stack.push(DeepSubqueryItem::Window(&window.spec));
                    }
                    if let Some(h) = having.as_deref() {
                        stack.push(DeepSubqueryItem::Expr(h));
                    }
                    for expr in group_by.iter().rev() {
                        stack.push(DeepSubqueryItem::Expr(expr));
                    }
                    if let Some(w) = where_clause.as_deref() {
                        stack.push(DeepSubqueryItem::Expr(w));
                    }
                    if let Some(from) = from {
                        stack.push(DeepSubqueryItem::From(from));
                    }
                    for column in columns.iter().rev() {
                        if let ResultColumn::Expr { expr, .. } = column {
                            stack.push(DeepSubqueryItem::Expr(expr));
                        }
                    }
                }
            },
            DeepSubqueryItem::From(from) => {
                for join in from.joins.iter().rev() {
                    if let Some(JoinConstraint::On(expr)) = &join.constraint {
                        stack.push(DeepSubqueryItem::Expr(expr));
                    }
                    stack.push(DeepSubqueryItem::Source(&join.table));
                }
                stack.push(DeepSubqueryItem::Source(&from.source));
            }
            DeepSubqueryItem::Source(source) => match source {
                TableOrSubquery::Table { name, .. } => {
                    if predicate.matches(name) {
                        return true;
                    }
                }
                TableOrSubquery::Subquery { query, .. } => {
                    stack.push(DeepSubqueryItem::Select(query));
                }
                TableOrSubquery::TableFunction { args, .. } => {
                    for arg in args.iter().rev() {
                        stack.push(DeepSubqueryItem::Expr(arg));
                    }
                }
                TableOrSubquery::ParenJoin(inner) => stack.push(DeepSubqueryItem::From(inner)),
            },
            DeepSubqueryItem::Window(window) => {
                push_window_spec_exprs(window, &mut stack, DeepSubqueryItem::Expr);
            }
            DeepSubqueryItem::Expr(expr) => match expr {
                Expr::Subquery(sub, _) | Expr::Exists { subquery: sub, .. } => {
                    stack.push(DeepSubqueryItem::Select(sub));
                }
                Expr::In {
                    expr: inner, set, ..
                } => {
                    match set {
                        InSet::List(items) => {
                            for item in items.iter().rev() {
                                stack.push(DeepSubqueryItem::Expr(item));
                            }
                        }
                        InSet::Subquery(sub) => stack.push(DeepSubqueryItem::Select(sub)),
                        InSet::Table(name) => {
                            if predicate.matches(name) {
                                return true;
                            }
                        }
                    }
                    stack.push(DeepSubqueryItem::Expr(inner));
                }
                Expr::Raise { message, .. } => {
                    if let Some(msg) = message.as_deref() {
                        stack.push(DeepSubqueryItem::Expr(msg));
                    }
                }
                Expr::BinaryOp { left, right, .. }
                | Expr::JsonAccess {
                    expr: left,
                    path: right,
                    ..
                } => {
                    stack.push(DeepSubqueryItem::Expr(right));
                    stack.push(DeepSubqueryItem::Expr(left));
                }
                Expr::UnaryOp { expr: inner, .. }
                | Expr::IsNull { expr: inner, .. }
                | Expr::Cast { expr: inner, .. }
                | Expr::Collate { expr: inner, .. } => {
                    stack.push(DeepSubqueryItem::Expr(inner));
                }
                Expr::Between {
                    expr: inner,
                    low,
                    high,
                    ..
                } => {
                    stack.push(DeepSubqueryItem::Expr(high));
                    stack.push(DeepSubqueryItem::Expr(low));
                    stack.push(DeepSubqueryItem::Expr(inner));
                }
                Expr::Like {
                    expr: inner,
                    pattern,
                    escape,
                    ..
                } => {
                    if let Some(esc) = escape.as_deref() {
                        stack.push(DeepSubqueryItem::Expr(esc));
                    }
                    stack.push(DeepSubqueryItem::Expr(pattern));
                    stack.push(DeepSubqueryItem::Expr(inner));
                }
                Expr::Case {
                    operand,
                    whens,
                    else_expr,
                    ..
                } => {
                    if let Some(el) = else_expr.as_deref() {
                        stack.push(DeepSubqueryItem::Expr(el));
                    }
                    for (w, t) in whens.iter().rev() {
                        stack.push(DeepSubqueryItem::Expr(t));
                        stack.push(DeepSubqueryItem::Expr(w));
                    }
                    if let Some(op) = operand.as_deref() {
                        stack.push(DeepSubqueryItem::Expr(op));
                    }
                }
                Expr::FunctionCall {
                    args,
                    order_by,
                    filter,
                    over,
                    ..
                } => {
                    if let Some(window) = over {
                        stack.push(DeepSubqueryItem::Window(window));
                    }
                    if let Some(flt) = filter.as_deref() {
                        stack.push(DeepSubqueryItem::Expr(flt));
                    }
                    for term in order_by.iter().rev() {
                        stack.push(DeepSubqueryItem::Expr(&term.expr));
                    }
                    if let FunctionArgs::List(list) = args {
                        for arg in list.iter().rev() {
                            stack.push(DeepSubqueryItem::Expr(arg));
                        }
                    }
                }
                Expr::RowValue(values, _) => {
                    for value in values.iter().rev() {
                        stack.push(DeepSubqueryItem::Expr(value));
                    }
                }
                Expr::BoundOuterValue { .. }
                | Expr::Literal(_, _)
                | Expr::Column(_, _)
                | Expr::Placeholder(_, _) => {}
            },
        }
    }
    false
}

/// Iterative replacement for `has_guarded_subquery` (stops at nested SELECT boundaries).
pub(super) fn has_guarded_subquery_iter(root: &Expr) -> bool {
    let mut stack: SmallVec<[&Expr; 32]> = SmallVec::new();
    stack.push(root);
    while let Some(expr) = stack.pop() {
        match expr {
            Expr::BinaryOp {
                op: BinaryOp::And | BinaryOp::Or,
                ..
            } => {
                if expr.contains_subquery() {
                    return true;
                }
            }
            Expr::BinaryOp { left, right, .. }
            | Expr::JsonAccess {
                expr: left,
                path: right,
                ..
            } => {
                stack.push(right);
                stack.push(left);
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
                stack.push(high);
                stack.push(low);
                stack.push(inner);
            }
            Expr::In {
                expr: inner, set, ..
            } => {
                if let InSet::List(items) = set {
                    stack.extend(items.iter().rev());
                }
                stack.push(inner);
            }
            Expr::Like {
                expr: inner,
                pattern,
                escape,
                ..
            } => {
                if let Some(esc) = escape.as_deref() {
                    stack.push(esc);
                }
                stack.push(pattern);
                stack.push(inner);
            }
            Expr::Case {
                operand,
                whens,
                else_expr,
                ..
            } => {
                if let Some(el) = else_expr.as_deref() {
                    stack.push(el);
                }
                for (w, t) in whens.iter().rev() {
                    stack.push(t);
                    stack.push(w);
                }
                if let Some(op) = operand.as_deref() {
                    stack.push(op);
                }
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
                            FrameBound::Preceding(expr) | FrameBound::Following(expr),
                        ) = &frame.end
                        {
                            stack.push(expr);
                        }
                        if let FrameBound::Preceding(expr) | FrameBound::Following(expr) =
                            &frame.start
                        {
                            stack.push(expr);
                        }
                    }
                    for term in window.order_by.iter().rev() {
                        stack.push(&term.expr);
                    }
                    stack.extend(window.partition_by.iter().rev());
                }
                if let Some(flt) = filter.as_deref() {
                    stack.push(flt);
                }
                for term in order_by.iter().rev() {
                    stack.push(&term.expr);
                }
                if let FunctionArgs::List(list) = args {
                    stack.extend(list.iter().rev());
                }
            }
            Expr::RowValue(values, _) => stack.extend(values.iter().rev()),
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

// ---------------------------------------------------------------------------
// 2. Iterative mutable AST rewriters (placeholders, view qualification)
// ---------------------------------------------------------------------------

enum MutAstTask<'a> {
    Select(&'a mut SelectStatement),
    Core(&'a mut SelectCore),
    From(&'a mut FromClause),
    Source(&'a mut TableOrSubquery),
    Window(&'a mut WindowSpec),
    Expr(&'a mut Expr),
    PopScope,
}

fn push_mut_window_exprs<'a>(window: &'a mut WindowSpec, stack: &mut Vec<MutAstTask<'a>>) {
    if let Some(frame) = &mut window.frame {
        if let Some(FrameBound::Preceding(expr) | FrameBound::Following(expr)) = &mut frame.end {
            stack.push(MutAstTask::Expr(expr));
        }
        if let FrameBound::Preceding(expr) | FrameBound::Following(expr) = &mut frame.start {
            stack.push(MutAstTask::Expr(expr));
        }
    }
    for term in window.order_by.iter_mut().rev() {
        stack.push(MutAstTask::Expr(&mut term.expr));
    }
    for expr in window.partition_by.iter_mut().rev() {
        stack.push(MutAstTask::Expr(expr));
    }
}

fn push_mut_select_core_children<'a>(core: &'a mut SelectCore, stack: &mut Vec<MutAstTask<'a>>) {
    match core {
        SelectCore::Select {
            columns,
            from,
            where_clause,
            group_by,
            having,
            windows,
            ..
        } => {
            for window in windows.iter_mut().rev() {
                stack.push(MutAstTask::Window(&mut window.spec));
            }
            if let Some(predicate) = having {
                stack.push(MutAstTask::Expr(predicate));
            }
            for expr in group_by.iter_mut().rev() {
                stack.push(MutAstTask::Expr(expr));
            }
            if let Some(predicate) = where_clause {
                stack.push(MutAstTask::Expr(predicate));
            }
            if let Some(from_clause) = from {
                stack.push(MutAstTask::From(from_clause));
            }
            for column in columns.iter_mut().rev() {
                if let ResultColumn::Expr { expr, .. } = column {
                    stack.push(MutAstTask::Expr(expr));
                }
            }
        }
        SelectCore::Values(rows) => {
            for row in rows.iter_mut().rev() {
                for expr in row.iter_mut().rev() {
                    stack.push(MutAstTask::Expr(expr));
                }
            }
        }
    }
}

fn push_mut_from_children<'a>(from: &'a mut FromClause, stack: &mut Vec<MutAstTask<'a>>) {
    for join in from.joins.iter_mut().rev() {
        if let Some(JoinConstraint::On(expr)) = &mut join.constraint {
            stack.push(MutAstTask::Expr(expr));
        }
        stack.push(MutAstTask::Source(&mut join.table));
    }
    stack.push(MutAstTask::Source(&mut from.source));
}

fn push_mut_expr_children<'a>(expr: &'a mut Expr, stack: &mut Vec<MutAstTask<'a>>) {
    match expr {
        Expr::BinaryOp { left, right, .. }
        | Expr::JsonAccess {
            expr: left,
            path: right,
            ..
        } => {
            stack.push(MutAstTask::Expr(right));
            stack.push(MutAstTask::Expr(left));
        }
        Expr::UnaryOp { expr: inner, .. }
        | Expr::IsNull { expr: inner, .. }
        | Expr::Cast { expr: inner, .. }
        | Expr::Collate { expr: inner, .. } => {
            stack.push(MutAstTask::Expr(inner));
        }
        Expr::Between {
            expr: inner,
            low,
            high,
            ..
        } => {
            stack.push(MutAstTask::Expr(high));
            stack.push(MutAstTask::Expr(low));
            stack.push(MutAstTask::Expr(inner));
        }
        Expr::In {
            expr: inner, set, ..
        } => {
            match set {
                InSet::List(values) => {
                    for value in values.iter_mut().rev() {
                        stack.push(MutAstTask::Expr(value));
                    }
                }
                InSet::Subquery(query) => stack.push(MutAstTask::Select(query)),
                InSet::Table(_) => {}
            }
            stack.push(MutAstTask::Expr(inner));
        }
        Expr::Like {
            expr: inner,
            pattern,
            escape,
            ..
        } => {
            if let Some(esc) = escape {
                stack.push(MutAstTask::Expr(esc));
            }
            stack.push(MutAstTask::Expr(pattern));
            stack.push(MutAstTask::Expr(inner));
        }
        Expr::Case {
            operand,
            whens,
            else_expr,
            ..
        } => {
            if let Some(el) = else_expr {
                stack.push(MutAstTask::Expr(el));
            }
            for (when_expr, then_expr) in whens.iter_mut().rev() {
                stack.push(MutAstTask::Expr(then_expr));
                stack.push(MutAstTask::Expr(when_expr));
            }
            if let Some(op) = operand {
                stack.push(MutAstTask::Expr(op));
            }
        }
        Expr::Subquery(subquery, _) | Expr::Exists { subquery, .. } => {
            stack.push(MutAstTask::Select(subquery));
        }
        Expr::FunctionCall {
            args,
            order_by,
            filter,
            over,
            ..
        } => {
            if let Some(window) = over {
                stack.push(MutAstTask::Window(window));
            }
            if let Some(flt) = filter {
                stack.push(MutAstTask::Expr(flt));
            }
            for ordering in order_by.iter_mut().rev() {
                stack.push(MutAstTask::Expr(&mut ordering.expr));
            }
            if let FunctionArgs::List(list) = args {
                for arg in list.iter_mut().rev() {
                    stack.push(MutAstTask::Expr(arg));
                }
            }
        }
        Expr::RowValue(values, _) => {
            for value in values.iter_mut().rev() {
                stack.push(MutAstTask::Expr(value));
            }
        }
        Expr::Raise { message, .. } => {
            if let Some(msg) = message {
                stack.push(MutAstTask::Expr(msg));
            }
        }
        Expr::BoundOuterValue { .. }
        | Expr::Literal(_, _)
        | Expr::Column(_, _)
        | Expr::Placeholder(_, _) => {}
    }
}

/// Iterative replacement for `canonicalize_select_placeholders_in_statement`.
pub(super) fn canonicalize_select_placeholders_iter(
    select: &mut SelectStatement,
    bind_state: &mut BindParamState,
) -> Result<()> {
    canonicalize_placeholders_walk(MutAstTask::Select(select), bind_state)
}

/// Iterative replacement for `canonicalize_expr_placeholders`.
pub(super) fn canonicalize_expr_placeholders_iter(
    expr: &mut Expr,
    bind_state: &mut BindParamState,
) -> Result<()> {
    canonicalize_placeholders_walk(MutAstTask::Expr(expr), bind_state)
}

/// Iterative replacement for `canonicalize_placeholders_in_from_clause`.
pub(super) fn canonicalize_placeholders_in_from_iter(
    from: &mut FromClause,
    bind_state: &mut BindParamState,
) -> Result<()> {
    canonicalize_placeholders_walk(MutAstTask::From(from), bind_state)
}

fn canonicalize_placeholders_walk(
    root: MutAstTask<'_>,
    bind_state: &mut BindParamState,
) -> Result<()> {
    let mut stack = vec![root];
    while let Some(task) = stack.pop() {
        match task {
            MutAstTask::Select(sel) => {
                if let Some(limit_clause) = &mut sel.limit {
                    let mut exprs: SmallVec<[&mut Expr; 2]> =
                        limit_clause.expressions_in_sql_order_mut().collect();
                    while let Some(expr) = exprs.pop() {
                        stack.push(MutAstTask::Expr(expr));
                    }
                }
                for ordering in sel.order_by.iter_mut().rev() {
                    stack.push(MutAstTask::Expr(&mut ordering.expr));
                }
                for (_, core) in sel.body.compounds.iter_mut().rev() {
                    stack.push(MutAstTask::Core(core));
                }
                stack.push(MutAstTask::Core(&mut sel.body.select));
                if let Some(with_clause) = &mut sel.with {
                    for cte in with_clause.ctes.iter_mut().rev() {
                        stack.push(MutAstTask::Select(&mut cte.query));
                    }
                }
            }
            MutAstTask::Core(core) => push_mut_select_core_children(core, &mut stack),
            MutAstTask::From(from) => push_mut_from_children(from, &mut stack),
            MutAstTask::Source(source) => match source {
                TableOrSubquery::Table { .. } => {}
                TableOrSubquery::Subquery { query, .. } => stack.push(MutAstTask::Select(query)),
                TableOrSubquery::TableFunction { args, .. } => {
                    for arg in args.iter_mut().rev() {
                        stack.push(MutAstTask::Expr(arg));
                    }
                }
                TableOrSubquery::ParenJoin(from) => stack.push(MutAstTask::From(from)),
            },
            MutAstTask::Window(window) => push_mut_window_exprs(window, &mut stack),
            MutAstTask::Expr(expr) => {
                if let Expr::Placeholder(placeholder, span) = expr {
                    let index = placeholder_to_index(placeholder, bind_state)?;
                    let numbered = u32::try_from(index).map_err(|_| FrankenError::OutOfRange {
                        what: "placeholder index".to_owned(),
                        value: index.to_string(),
                    })?;
                    *expr = Expr::Placeholder(PlaceholderType::Numbered(numbered), *span);
                } else {
                    push_mut_expr_children(expr, &mut stack);
                }
            }
            MutAstTask::PopScope => {}
        }
    }
    Ok(())
}

/// Iterative replacement for `bind_placeholders_in_select_statement`.
pub(super) fn bind_placeholders_in_select_iter(
    select: &mut SelectStatement,
    bind_state: &mut BindParamState,
    params: &[SqliteValue],
) -> Result<()> {
    let was_ordinal = collect_ordinal_term_flags(DeepSubqueryItem::Select(select));
    bind_placeholders_walk(MutAstTask::Select(select), bind_state, params)?;
    keep_substituted_terms_constant(MutAstTask::Select(select), &was_ordinal);
    Ok(())
}

/// Iterative replacement for `bind_placeholders_in_expr`.
pub(super) fn bind_placeholders_in_expr_iter(
    expr: &mut Expr,
    bind_state: &mut BindParamState,
    params: &[SqliteValue],
) -> Result<()> {
    let was_ordinal = collect_ordinal_term_flags(DeepSubqueryItem::Expr(expr));
    bind_placeholders_walk(MutAstTask::Expr(expr), bind_state, params)?;
    keep_substituted_terms_constant(MutAstTask::Expr(expr), &was_ordinal);
    Ok(())
}

/// Iterative replacement for `bind_placeholders_in_from_clause`.
pub(super) fn bind_placeholders_in_from_iter(
    from: &mut FromClause,
    bind_state: &mut BindParamState,
    params: &[SqliteValue],
) -> Result<()> {
    let was_ordinal = collect_ordinal_term_flags(DeepSubqueryItem::From(from));
    bind_placeholders_walk(MutAstTask::From(from), bind_state, params)?;
    keep_substituted_terms_constant(MutAstTask::From(from), &was_ordinal);
    Ok(())
}

/// Whether each ORDER BY and GROUP BY term under `root` is an ordinal as
/// written, in the order [`keep_substituted_terms_constant`] visits them.
fn collect_ordinal_term_flags(root: DeepSubqueryItem<'_>) -> Vec<bool> {
    let mut flags = Vec::new();
    let mut stack = vec![root];
    while let Some(item) = stack.pop() {
        match item {
            DeepSubqueryItem::Select(sel) => {
                if let Some(limit) = &sel.limit {
                    if let Some(offset) = &limit.offset {
                        stack.push(DeepSubqueryItem::Expr(offset));
                    }
                    stack.push(DeepSubqueryItem::Expr(&limit.limit));
                }
                for term in &sel.order_by {
                    flags.push(connection_order_by_integer_ordinal(&term.expr).is_some());
                }
                for term in sel.order_by.iter().rev() {
                    stack.push(DeepSubqueryItem::Expr(&term.expr));
                }
                for (_, core) in sel.body.compounds.iter().rev() {
                    stack.push(DeepSubqueryItem::Core(core));
                }
                stack.push(DeepSubqueryItem::Core(&sel.body.select));
                if let Some(with) = &sel.with {
                    for cte in with.ctes.iter().rev() {
                        stack.push(DeepSubqueryItem::Select(&cte.query));
                    }
                }
            }
            DeepSubqueryItem::Core(core) => match core {
                SelectCore::Values(rows) => {
                    for expr in rows.iter().flatten().rev() {
                        stack.push(DeepSubqueryItem::Expr(expr));
                    }
                }
                SelectCore::Select {
                    columns,
                    from,
                    where_clause,
                    group_by,
                    having,
                    windows,
                    ..
                } => {
                    for window in windows.iter().rev() {
                        stack.push(DeepSubqueryItem::Window(&window.spec));
                    }
                    if let Some(h) = having.as_deref() {
                        stack.push(DeepSubqueryItem::Expr(h));
                    }
                    for expr in group_by {
                        flags.push(connection_order_by_integer_ordinal(expr).is_some());
                    }
                    for expr in group_by.iter().rev() {
                        stack.push(DeepSubqueryItem::Expr(expr));
                    }
                    if let Some(w) = where_clause.as_deref() {
                        stack.push(DeepSubqueryItem::Expr(w));
                    }
                    if let Some(from) = from {
                        stack.push(DeepSubqueryItem::From(from));
                    }
                    for column in columns.iter().rev() {
                        if let ResultColumn::Expr { expr, .. } = column {
                            stack.push(DeepSubqueryItem::Expr(expr));
                        }
                    }
                }
            },
            DeepSubqueryItem::From(from) => {
                for join in from.joins.iter().rev() {
                    if let Some(JoinConstraint::On(expr)) = &join.constraint {
                        stack.push(DeepSubqueryItem::Expr(expr));
                    }
                    stack.push(DeepSubqueryItem::Source(&join.table));
                }
                stack.push(DeepSubqueryItem::Source(&from.source));
            }
            DeepSubqueryItem::Source(source) => match source {
                TableOrSubquery::Table { .. } => {}
                TableOrSubquery::Subquery { query, .. } => {
                    stack.push(DeepSubqueryItem::Select(query));
                }
                TableOrSubquery::TableFunction { args, .. } => {
                    for arg in args.iter().rev() {
                        stack.push(DeepSubqueryItem::Expr(arg));
                    }
                }
                TableOrSubquery::ParenJoin(inner) => stack.push(DeepSubqueryItem::From(inner)),
            },
            DeepSubqueryItem::Window(window) => {
                push_window_spec_exprs(window, &mut stack, DeepSubqueryItem::Expr);
            }
            DeepSubqueryItem::Expr(expr) => match expr {
                Expr::Subquery(sub, _) | Expr::Exists { subquery: sub, .. } => {
                    stack.push(DeepSubqueryItem::Select(sub));
                }
                Expr::In {
                    expr: inner, set, ..
                } => {
                    match set {
                        InSet::List(items) => {
                            for item in items.iter().rev() {
                                stack.push(DeepSubqueryItem::Expr(item));
                            }
                        }
                        InSet::Subquery(sub) => stack.push(DeepSubqueryItem::Select(sub)),
                        InSet::Table(_) => {}
                    }
                    stack.push(DeepSubqueryItem::Expr(inner));
                }
                Expr::Raise { message, .. } => {
                    if let Some(msg) = message.as_deref() {
                        stack.push(DeepSubqueryItem::Expr(msg));
                    }
                }
                Expr::BinaryOp { left, right, .. }
                | Expr::JsonAccess {
                    expr: left,
                    path: right,
                    ..
                } => {
                    stack.push(DeepSubqueryItem::Expr(right));
                    stack.push(DeepSubqueryItem::Expr(left));
                }
                Expr::UnaryOp { expr: inner, .. }
                | Expr::IsNull { expr: inner, .. }
                | Expr::Cast { expr: inner, .. }
                | Expr::Collate { expr: inner, .. } => {
                    stack.push(DeepSubqueryItem::Expr(inner));
                }
                Expr::Between {
                    expr: inner,
                    low,
                    high,
                    ..
                } => {
                    stack.push(DeepSubqueryItem::Expr(high));
                    stack.push(DeepSubqueryItem::Expr(low));
                    stack.push(DeepSubqueryItem::Expr(inner));
                }
                Expr::Like {
                    expr: inner,
                    pattern,
                    escape,
                    ..
                } => {
                    if let Some(esc) = escape.as_deref() {
                        stack.push(DeepSubqueryItem::Expr(esc));
                    }
                    stack.push(DeepSubqueryItem::Expr(pattern));
                    stack.push(DeepSubqueryItem::Expr(inner));
                }
                Expr::Case {
                    operand,
                    whens,
                    else_expr,
                    ..
                } => {
                    if let Some(el) = else_expr.as_deref() {
                        stack.push(DeepSubqueryItem::Expr(el));
                    }
                    for (w, t) in whens.iter().rev() {
                        stack.push(DeepSubqueryItem::Expr(t));
                        stack.push(DeepSubqueryItem::Expr(w));
                    }
                    if let Some(op) = operand.as_deref() {
                        stack.push(DeepSubqueryItem::Expr(op));
                    }
                }
                Expr::FunctionCall {
                    args,
                    order_by,
                    filter,
                    over,
                    ..
                } => {
                    if let Some(window) = over {
                        stack.push(DeepSubqueryItem::Window(window));
                    }
                    if let Some(flt) = filter.as_deref() {
                        stack.push(DeepSubqueryItem::Expr(flt));
                    }
                    for term in order_by.iter().rev() {
                        stack.push(DeepSubqueryItem::Expr(&term.expr));
                    }
                    if let FunctionArgs::List(list) = args {
                        for arg in list.iter().rev() {
                            stack.push(DeepSubqueryItem::Expr(arg));
                        }
                    }
                }
                Expr::RowValue(values, _) => {
                    for value in values.iter().rev() {
                        stack.push(DeepSubqueryItem::Expr(value));
                    }
                }
                Expr::BoundOuterValue { .. }
                | Expr::Literal(_, _)
                | Expr::Column(_, _)
                | Expr::Placeholder(_, _) => {}
            },
        }
    }
    flags
}

/// Apply [`keep_substituted_term_constant`] to every ORDER BY and GROUP BY
/// term under `root` after a substitution; `was_ordinal` holds
/// [`collect_ordinal_term_flags`] of the same tree before it (bd-y7vua).
fn keep_substituted_terms_constant(root: MutAstTask<'_>, was_ordinal: &[bool]) {
    if was_ordinal.iter().all(|was_ordinal| *was_ordinal) {
        return;
    }
    let mut was_ordinal = was_ordinal.iter().copied();
    let mut stack = vec![root];
    while let Some(task) = stack.pop() {
        match task {
            MutAstTask::Select(sel) => {
                if let Some(limit) = &mut sel.limit {
                    if let Some(offset) = &mut limit.offset {
                        stack.push(MutAstTask::Expr(offset));
                    }
                    stack.push(MutAstTask::Expr(&mut limit.limit));
                }
                for ordering in &mut sel.order_by {
                    keep_substituted_term_constant(
                        &mut ordering.expr,
                        was_ordinal.next().unwrap_or(true),
                    );
                }
                for ordering in sel.order_by.iter_mut().rev() {
                    stack.push(MutAstTask::Expr(&mut ordering.expr));
                }
                for (_, core) in sel.body.compounds.iter_mut().rev() {
                    stack.push(MutAstTask::Core(core));
                }
                stack.push(MutAstTask::Core(&mut sel.body.select));
                if let Some(with) = &mut sel.with {
                    for cte in with.ctes.iter_mut().rev() {
                        stack.push(MutAstTask::Select(&mut cte.query));
                    }
                }
            }
            MutAstTask::Core(core) => {
                if let SelectCore::Select { group_by, .. } = &mut *core {
                    for expr in group_by {
                        keep_substituted_term_constant(expr, was_ordinal.next().unwrap_or(true));
                    }
                }
                push_mut_select_core_children(core, &mut stack);
            }
            MutAstTask::From(from) => push_mut_from_children(from, &mut stack),
            MutAstTask::Source(source) => match source {
                TableOrSubquery::Table { .. } => {}
                TableOrSubquery::Subquery { query, .. } => stack.push(MutAstTask::Select(query)),
                TableOrSubquery::TableFunction { args, .. } => {
                    for arg in args.iter_mut().rev() {
                        stack.push(MutAstTask::Expr(arg));
                    }
                }
                TableOrSubquery::ParenJoin(from) => stack.push(MutAstTask::From(from)),
            },
            MutAstTask::Window(window) => push_mut_window_exprs(window, &mut stack),
            MutAstTask::Expr(expr) => push_mut_expr_children(expr, &mut stack),
            MutAstTask::PopScope => {}
        }
    }
}

fn bind_placeholders_walk(
    root: MutAstTask<'_>,
    bind_state: &mut BindParamState,
    params: &[SqliteValue],
) -> Result<()> {
    let mut stack = vec![root];
    while let Some(task) = stack.pop() {
        match task {
            MutAstTask::Select(sel) => {
                if let Some(limit_clause) = &mut sel.limit {
                    let mut exprs: SmallVec<[&mut Expr; 2]> =
                        limit_clause.expressions_in_sql_order_mut().collect();
                    while let Some(expr) = exprs.pop() {
                        stack.push(MutAstTask::Expr(expr));
                    }
                }
                for ordering in sel.order_by.iter_mut().rev() {
                    stack.push(MutAstTask::Expr(&mut ordering.expr));
                }
                for (_, core) in sel.body.compounds.iter_mut().rev() {
                    stack.push(MutAstTask::Core(core));
                }
                stack.push(MutAstTask::Core(&mut sel.body.select));
                if let Some(with_clause) = &mut sel.with {
                    for cte in with_clause.ctes.iter_mut().rev() {
                        stack.push(MutAstTask::Select(&mut cte.query));
                    }
                }
            }
            MutAstTask::PopScope => {}
            MutAstTask::Core(core) => push_mut_select_core_children(core, &mut stack),
            MutAstTask::From(from) => push_mut_from_children(from, &mut stack),
            MutAstTask::Source(source) => match source {
                TableOrSubquery::Table { .. } => {}
                TableOrSubquery::Subquery { query, .. } => stack.push(MutAstTask::Select(query)),
                TableOrSubquery::TableFunction { args, .. } => {
                    for arg in args.iter_mut().rev() {
                        stack.push(MutAstTask::Expr(arg));
                    }
                }
                TableOrSubquery::ParenJoin(from) => stack.push(MutAstTask::From(from)),
            },
            MutAstTask::Window(window) => push_mut_window_exprs(window, &mut stack),
            MutAstTask::Expr(expr) => match expr {
                Expr::UnaryOp {
                    op: UnaryOp::Negate,
                    ..
                } => {
                    let placeholder_info = if let Expr::UnaryOp {
                        expr: inner, span, ..
                    } = &*expr
                    {
                        let mut operand = inner.as_ref();
                        while let Expr::UnaryOp {
                            op: UnaryOp::Plus,
                            expr: next,
                            ..
                        } = operand
                        {
                            operand = next;
                        }
                        if let Expr::Placeholder(param, param_span) = operand {
                            Some((param.clone(), *param_span, *span))
                        } else {
                            None
                        }
                    } else {
                        None
                    };
                    if let Some((param, param_span, span)) = placeholder_info {
                        let value =
                            bind_placeholder_to_literal(&param, param_span, bind_state, params)?;
                        *expr = Expr::BinaryOp {
                            left: Box::new(Expr::Literal(Literal::Integer(0), span)),
                            op: BinaryOp::Subtract,
                            right: Box::new(value),
                            span,
                        };
                    } else if let Expr::UnaryOp { expr: inner, .. } = expr {
                        stack.push(MutAstTask::Expr(inner));
                    }
                }
                Expr::Placeholder(placeholder, span) => {
                    *expr = bind_placeholder_to_literal(placeholder, *span, bind_state, params)?;
                }
                _ => push_mut_expr_children(expr, &mut stack),
            },
        }
    }
    Ok(())
}

/// Iterative replacement for `qualify_persistent_view_select`.
pub(super) fn qualify_persistent_view_select_iter(
    select: &mut SelectStatement,
    scopes: &mut Vec<HashSet<String>>,
) {
    qualify_persistent_view_walk(MutAstTask::Select(select), scopes);
}

/// Iterative replacement for `qualify_persistent_view_expr`.
pub(super) fn qualify_persistent_view_expr_iter(
    expr: &mut Expr,
    scopes: &mut Vec<HashSet<String>>,
) {
    qualify_persistent_view_walk(MutAstTask::Expr(expr), scopes);
}

/// Iterative replacement for `qualify_persistent_view_from`.
pub(super) fn qualify_persistent_view_from_iter(
    from: &mut FromClause,
    scopes: &mut Vec<HashSet<String>>,
) {
    qualify_persistent_view_walk(MutAstTask::From(from), scopes);
}

/// Iterative replacement for `connection_order_by_integer_ordinal`: the
/// COLLATE wrappers, then unary `+` / `-` over an integer literal in
/// `0..=i32::MAX`, or over an expression stock's parser folds to integer zero
/// (`0 AND x`).
pub(super) fn connection_order_by_integer_ordinal_iter(mut expr: &Expr) -> Option<i64> {
    while let Expr::Collate { expr: inner, .. } = expr {
        expr = inner;
    }
    let mut negative = false;
    loop {
        if expr_folds_to_integer_zero_via_and(expr) {
            return Some(0);
        }
        match expr {
            Expr::Literal(Literal::Integer(value), _) => {
                return (0..=i64::from(i32::MAX))
                    .contains(value)
                    .then_some(if negative { -*value } else { *value });
            }
            Expr::UnaryOp {
                op: UnaryOp::Plus,
                expr: inner,
                ..
            } => expr = inner,
            Expr::UnaryOp {
                op: UnaryOp::Negate,
                expr: inner,
                ..
            } => {
                negative = !negative;
                expr = inner;
            }
            _ => return None,
        }
    }
}

fn qualify_persistent_view_walk(root: MutAstTask<'_>, scopes: &mut Vec<HashSet<String>>) {
    let mut stack = vec![root];
    while let Some(task) = stack.pop() {
        match task {
            MutAstTask::Select(sel) => {
                if let Some(with) = &mut sel.with {
                    scopes.push(
                        with.ctes
                            .iter()
                            .map(|cte| cte.name.to_ascii_lowercase())
                            .collect(),
                    );
                    stack.push(MutAstTask::PopScope);
                }
                if let Some(limit) = &mut sel.limit {
                    if let Some(offset) = &mut limit.offset {
                        stack.push(MutAstTask::Expr(offset));
                    }
                    stack.push(MutAstTask::Expr(&mut limit.limit));
                }
                for term in sel.order_by.iter_mut().rev() {
                    stack.push(MutAstTask::Expr(&mut term.expr));
                }
                for (_, core) in sel.body.compounds.iter_mut().rev() {
                    stack.push(MutAstTask::Core(core));
                }
                stack.push(MutAstTask::Core(&mut sel.body.select));
                if let Some(with) = &mut sel.with {
                    for cte in with.ctes.iter_mut().rev() {
                        stack.push(MutAstTask::Select(&mut cte.query));
                    }
                }
            }
            MutAstTask::PopScope => {
                scopes.pop();
            }
            MutAstTask::Core(core) => push_mut_select_core_children(core, &mut stack),
            MutAstTask::From(from) => push_mut_from_children(from, &mut stack),
            MutAstTask::Source(source) => match source {
                TableOrSubquery::Table { name, .. } => qualify_persistent_view_name(name, scopes),
                TableOrSubquery::Subquery { query, .. } => stack.push(MutAstTask::Select(query)),
                TableOrSubquery::TableFunction { args, .. } => {
                    for arg in args.iter_mut().rev() {
                        stack.push(MutAstTask::Expr(arg));
                    }
                }
                TableOrSubquery::ParenJoin(from) => stack.push(MutAstTask::From(from)),
            },
            MutAstTask::Window(window) => push_mut_window_exprs(window, &mut stack),
            MutAstTask::Expr(expr) => {
                if let Expr::In {
                    expr: inner, set, ..
                } = expr
                {
                    match set {
                        InSet::Table(name) => qualify_persistent_view_name(name, scopes),
                        InSet::Subquery(query) => stack.push(MutAstTask::Select(query)),
                        InSet::List(items) => {
                            for item in items.iter_mut().rev() {
                                stack.push(MutAstTask::Expr(item));
                            }
                        }
                    }
                    stack.push(MutAstTask::Expr(inner));
                } else {
                    push_mut_expr_children(expr, &mut stack);
                }
            }
        }
    }
}

/// Iterative replacement for `Connection::validate_select_table_function_forward_refs`.
pub(super) fn validate_select_table_function_forward_refs_iter<'a>(
    conn: &Connection,
    root: &'a SelectStatement,
    outer_ctes: &[fsqlite_ast::Cte],
) -> Result<()> {
    enum TvfRefTask<'a> {
        Select(&'a SelectStatement),
        RestoreCtes(usize),
        Core(&'a SelectCore),
        From(&'a FromClause),
        Expr(&'a Expr),
    }

    let mut visible_ctes: Vec<fsqlite_ast::Cte> = outer_ctes.to_vec();
    let mut stack = vec![TvfRefTask::Select(root)];
    let mut steps = 0_usize;

    while let Some(task) = stack.pop() {
        conn.checkpoint_bounded_work(&mut steps)?;
        match task {
            TvfRefTask::Select(select) => {
                let saved_len = visible_ctes.len();
                if let Some(with) = &select.with {
                    for cte in &with.ctes {
                        visible_ctes.push(cte.clone());
                    }
                    stack.push(TvfRefTask::RestoreCtes(saved_len));
                }
                if let Some(limit) = &select.limit {
                    if let Some(offset) = &limit.offset {
                        stack.push(TvfRefTask::Expr(offset));
                    }
                    stack.push(TvfRefTask::Expr(&limit.limit));
                }
                for term in select.order_by.iter().rev() {
                    stack.push(TvfRefTask::Expr(&term.expr));
                }
                for (_, core) in select.body.compounds.iter().rev() {
                    stack.push(TvfRefTask::Core(core));
                }
                stack.push(TvfRefTask::Core(&select.body.select));
                if let Some(with) = &select.with {
                    for cte in with.ctes.iter().rev() {
                        stack.push(TvfRefTask::Select(&cte.query));
                    }
                }
            }
            TvfRefTask::RestoreCtes(len) => {
                visible_ctes.truncate(len);
            }
            TvfRefTask::Core(core) => match core {
                SelectCore::Select {
                    columns,
                    from,
                    where_clause,
                    group_by,
                    having,
                    windows,
                    ..
                } => {
                    for window in windows.iter().rev() {
                        for term in window.spec.order_by.iter().rev() {
                            stack.push(TvfRefTask::Expr(&term.expr));
                        }
                        for expr in window.spec.partition_by.iter().rev() {
                            stack.push(TvfRefTask::Expr(expr));
                        }
                    }
                    if let Some(expr) = having {
                        stack.push(TvfRefTask::Expr(expr));
                    }
                    for expr in group_by.iter().rev() {
                        stack.push(TvfRefTask::Expr(expr));
                    }
                    if let Some(expr) = where_clause {
                        stack.push(TvfRefTask::Expr(expr));
                    }
                    for column in columns.iter().rev() {
                        if let ResultColumn::Expr { expr, .. } = column {
                            stack.push(TvfRefTask::Expr(expr));
                        }
                    }
                    if let Some(from) = from {
                        stack.push(TvfRefTask::From(from));
                    }
                }
                SelectCore::Values(rows) => {
                    for expr in rows.iter().flatten().rev() {
                        stack.push(TvfRefTask::Expr(expr));
                    }
                }
            },
            TvfRefTask::From(from) => {
                // Validate the immediate FROM clause's TVF forward-ref rules,
                // then push nested subqueries / ParenJoins / TVF args / ON
                // expressions onto our iterative stack instead of recursing.
                conn.validate_from_clause_tvf_forward_refs_shallow(from, &visible_ctes)?;
                let mut leading: SmallVec<[&FromClause; 4]> = SmallVec::new();
                let mut cur = from;
                while let TableOrSubquery::ParenJoin(inner) = &cur.source {
                    leading.push(cur);
                    cur = inner;
                }
                let push_join = |join: &'a JoinClause, stack: &mut Vec<TvfRefTask<'a>>| {
                    if let Some(JoinConstraint::On(expr)) = &join.constraint {
                        stack.push(TvfRefTask::Expr(expr));
                    }
                    match &join.table {
                        TableOrSubquery::Subquery { query, .. } => {
                            stack.push(TvfRefTask::Select(query));
                        }
                        TableOrSubquery::ParenJoin(inner) => {
                            stack.push(TvfRefTask::From(inner));
                        }
                        TableOrSubquery::TableFunction { args, .. } => {
                            for arg in args.iter().rev() {
                                stack.push(TvfRefTask::Expr(arg));
                            }
                        }
                        TableOrSubquery::Table { .. } => {}
                    }
                };
                for parent in &leading {
                    for join in parent.joins.iter().rev() {
                        push_join(join, &mut stack);
                    }
                }
                for join in cur.joins.iter().rev() {
                    push_join(join, &mut stack);
                }
                match &cur.source {
                    TableOrSubquery::Subquery { query, .. } => {
                        stack.push(TvfRefTask::Select(query));
                    }
                    TableOrSubquery::ParenJoin(inner) => {
                        stack.push(TvfRefTask::From(inner));
                    }
                    TableOrSubquery::TableFunction { args, .. } => {
                        for arg in args.iter().rev() {
                            stack.push(TvfRefTask::Expr(arg));
                        }
                    }
                    TableOrSubquery::Table { .. } => {}
                }
            }
            TvfRefTask::Expr(expr) => {
                let mut subqueries: SmallVec<[&SelectStatement; 4]> = SmallVec::new();
                expr_contains_subquery_match_iter(expr, &mut |subquery| {
                    let (SubqueryExprRef::Scalar(select)
                    | SubqueryExprRef::Exists(select)
                    | SubqueryExprRef::In(select)) = subquery;
                    subqueries.push(select);
                    false
                });
                for select in subqueries.into_iter().rev() {
                    stack.push(TvfRefTask::Select(select));
                }
            }
        }
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// 3. Extended iterative view-source rewriting (FROM, WITH, derived, subqueries)
// ---------------------------------------------------------------------------

impl Connection {
    /// Iteratively rewrite local view references throughout `select` — across
    /// top-level FROM/JOIN sources, `WITH` CTE bodies (respecting CTE name
    /// shadowing), derived tables, and unguarded scalar/`IN`/`EXISTS`
    /// subqueries — pointing each view at its statement-wide materialized temp
    /// table. Returns the distinct view indices referenced, in source order.
    pub(super) fn rewrite_materialized_view_sources_iter(
        &self,
        select: &mut SelectStatement,
        materialized_by_view: &mut HashMap<usize, String>,
        next_name: &mut usize,
    ) -> Vec<usize> {
        enum ViewRewriteTask<'a> {
            Select(&'a mut SelectStatement),
            PopCteScope,
            Core(&'a mut SelectCore),
            From(&'a mut FromClause),
            Source(&'a mut TableOrSubquery),
            Expr(&'a mut Expr),
        }

        let mut referenced = Vec::new();
        let mut cte_scopes: Vec<Vec<String>> = Vec::new();
        let mut stack = vec![ViewRewriteTask::Select(select)];

        while let Some(task) = stack.pop() {
            match task {
                ViewRewriteTask::Select(sel) => {
                    if extract_temporal_clause(sel).is_some() {
                        continue;
                    }
                    if let Some(with) = &sel.with {
                        let names = with.ctes.iter().map(|cte| cte.name.clone()).collect();
                        cte_scopes.push(names);
                        stack.push(ViewRewriteTask::PopCteScope);
                    }
                    if let Some(limit) = &mut sel.limit {
                        if let Some(offset) = &mut limit.offset {
                            stack.push(ViewRewriteTask::Expr(offset));
                        }
                        stack.push(ViewRewriteTask::Expr(&mut limit.limit));
                    }
                    for term in sel.order_by.iter_mut().rev() {
                        stack.push(ViewRewriteTask::Expr(&mut term.expr));
                    }
                    for (_, core) in sel.body.compounds.iter_mut().rev() {
                        stack.push(ViewRewriteTask::Core(core));
                    }
                    stack.push(ViewRewriteTask::Core(&mut sel.body.select));
                    if let Some(with) = &mut sel.with {
                        for cte in with.ctes.iter_mut().rev() {
                            stack.push(ViewRewriteTask::Select(&mut cte.query));
                        }
                    }
                }
                ViewRewriteTask::PopCteScope => {
                    cte_scopes.pop();
                }
                ViewRewriteTask::Core(core) => match core {
                    SelectCore::Select {
                        columns,
                        from,
                        where_clause,
                        group_by,
                        having,
                        ..
                    } => {
                        if let Some(h) = having
                            && !has_guarded_subquery_iter(h)
                        {
                            stack.push(ViewRewriteTask::Expr(h));
                        }
                        for expr in group_by.iter_mut().rev() {
                            if !has_guarded_subquery_iter(expr) {
                                stack.push(ViewRewriteTask::Expr(expr));
                            }
                        }
                        if let Some(w) = where_clause
                            && !has_guarded_subquery_iter(w)
                        {
                            stack.push(ViewRewriteTask::Expr(w));
                        }
                        for column in columns.iter_mut().rev() {
                            if let ResultColumn::Expr { expr, .. } = column
                                && !has_guarded_subquery_iter(expr)
                            {
                                stack.push(ViewRewriteTask::Expr(expr));
                            }
                        }
                        if let Some(from) = from {
                            stack.push(ViewRewriteTask::From(from));
                        }
                    }
                    SelectCore::Values(rows) => {
                        for expr in rows.iter_mut().flatten().rev() {
                            if !has_guarded_subquery_iter(expr) {
                                stack.push(ViewRewriteTask::Expr(expr));
                            }
                        }
                    }
                },
                ViewRewriteTask::From(from) => {
                    for join in from.joins.iter_mut().rev() {
                        if let Some(JoinConstraint::On(expr)) = &mut join.constraint
                            && !has_guarded_subquery_iter(expr)
                        {
                            stack.push(ViewRewriteTask::Expr(expr));
                        }
                        stack.push(ViewRewriteTask::Source(&mut join.table));
                    }
                    stack.push(ViewRewriteTask::Source(&mut from.source));
                }
                ViewRewriteTask::Source(source) => match source {
                    TableOrSubquery::Table { name, alias, .. } => {
                        let shadowed_by_cte = name.schema.is_none()
                            && cte_scopes.iter().any(|scope| {
                                scope
                                    .iter()
                                    .any(|cte_name| cte_name.eq_ignore_ascii_case(&name.name))
                            });
                        if shadowed_by_cte {
                            continue;
                        }
                        let Some(view_index) = self.local_view_index_for_relation(name) else {
                            continue;
                        };
                        let materialized_name = materialized_by_view
                            .entry(view_index)
                            .or_insert_with(|| self.unused_materialized_view_name(next_name))
                            .clone();
                        if !referenced.contains(&view_index) {
                            referenced.push(view_index);
                        }
                        if alias.is_none() {
                            *alias = Some(name.name.clone());
                        }
                        *name = QualifiedName::bare(materialized_name);
                    }
                    TableOrSubquery::ParenJoin(inner) => {
                        stack.push(ViewRewriteTask::From(inner));
                    }
                    TableOrSubquery::Subquery { query, .. } => {
                        stack.push(ViewRewriteTask::Select(query));
                    }
                    TableOrSubquery::TableFunction { args, .. } => {
                        for arg in args.iter_mut().rev() {
                            if !has_guarded_subquery_iter(arg) {
                                stack.push(ViewRewriteTask::Expr(arg));
                            }
                        }
                    }
                },
                ViewRewriteTask::Expr(expr) => match expr {
                    // Leave short-circuited / guarded CASE or boolean branches
                    // untouched so a dead branch's views are not eagerly materialized.
                    Expr::Case { .. } => {}
                    Expr::BinaryOp {
                        op: BinaryOp::And | BinaryOp::Or,
                        ..
                    } => {}
                    Expr::Subquery(sub, _) | Expr::Exists { subquery: sub, .. } => {
                        stack.push(ViewRewriteTask::Select(sub));
                    }
                    Expr::In {
                        expr: inner, set, ..
                    } => {
                        match set {
                            InSet::Subquery(sub) => stack.push(ViewRewriteTask::Select(sub)),
                            InSet::List(items) => {
                                for item in items.iter_mut().rev() {
                                    stack.push(ViewRewriteTask::Expr(item));
                                }
                            }
                            InSet::Table(name) => {
                                let shadowed_by_cte = name.schema.is_none()
                                    && cte_scopes.iter().any(|scope| {
                                        scope.iter().any(|cte_name| {
                                            cte_name.eq_ignore_ascii_case(&name.name)
                                        })
                                    });
                                if !shadowed_by_cte
                                    && let Some(view_index) =
                                        self.local_view_index_for_relation(name)
                                {
                                    let materialized_name = materialized_by_view
                                        .entry(view_index)
                                        .or_insert_with(|| {
                                            self.unused_materialized_view_name(next_name)
                                        })
                                        .clone();
                                    if !referenced.contains(&view_index) {
                                        referenced.push(view_index);
                                    }
                                    *name = QualifiedName::bare(materialized_name);
                                }
                            }
                        }
                        stack.push(ViewRewriteTask::Expr(inner));
                    }
                    Expr::BinaryOp { left, right, .. }
                    | Expr::JsonAccess {
                        expr: left,
                        path: right,
                        ..
                    } => {
                        stack.push(ViewRewriteTask::Expr(right));
                        stack.push(ViewRewriteTask::Expr(left));
                    }
                    Expr::UnaryOp { expr: inner, .. }
                    | Expr::IsNull { expr: inner, .. }
                    | Expr::Cast { expr: inner, .. }
                    | Expr::Collate { expr: inner, .. } => {
                        stack.push(ViewRewriteTask::Expr(inner));
                    }
                    Expr::Between {
                        expr: inner,
                        low,
                        high,
                        ..
                    } => {
                        stack.push(ViewRewriteTask::Expr(high));
                        stack.push(ViewRewriteTask::Expr(low));
                        stack.push(ViewRewriteTask::Expr(inner));
                    }
                    Expr::Like {
                        expr: inner,
                        pattern,
                        escape,
                        ..
                    } => {
                        if let Some(esc) = escape {
                            stack.push(ViewRewriteTask::Expr(esc));
                        }
                        stack.push(ViewRewriteTask::Expr(pattern));
                        stack.push(ViewRewriteTask::Expr(inner));
                    }
                    Expr::FunctionCall {
                        args,
                        order_by,
                        filter,
                        ..
                    } => {
                        if let Some(flt) = filter {
                            stack.push(ViewRewriteTask::Expr(flt));
                        }
                        for term in order_by.iter_mut().rev() {
                            stack.push(ViewRewriteTask::Expr(&mut term.expr));
                        }
                        if let FunctionArgs::List(list) = args {
                            for arg in list.iter_mut().rev() {
                                stack.push(ViewRewriteTask::Expr(arg));
                            }
                        }
                    }
                    Expr::RowValue(values, _) => {
                        for value in values.iter_mut().rev() {
                            stack.push(ViewRewriteTask::Expr(value));
                        }
                    }
                    Expr::Raise { message, .. } => {
                        if let Some(msg) = message {
                            stack.push(ViewRewriteTask::Expr(msg));
                        }
                    }
                    Expr::BoundOuterValue { .. }
                    | Expr::Literal(_, _)
                    | Expr::Column(_, _)
                    | Expr::Placeholder(_, _) => {}
                },
            }
        }
        referenced
    }
}

// ---------------------------------------------------------------------------
// 4. Iterative bottom-up nested FROM-subquery materialization
// ---------------------------------------------------------------------------

/// Whether `select` has a `TableOrSubquery::Subquery` nested inside another
/// `TableOrSubquery::Subquery` (depth >= 2 derived tables). Flat 1-level
/// derived tables return `false` so they remain on their existing fast paths.
pub(super) fn select_has_nested_from_subquery(select: &SelectStatement) -> bool {
    if select.with.is_some() {
        return false;
    }
    enum Probe<'a> {
        Select(&'a SelectStatement, usize),
        From(&'a FromClause, usize),
        Source(&'a TableOrSubquery, usize),
    }
    let mut stack = vec![Probe::Select(select, 0)];
    while let Some(item) = stack.pop() {
        match item {
            Probe::Select(sel, depth) => {
                for core in std::iter::once(&sel.body.select)
                    .chain(sel.body.compounds.iter().map(|(_, core)| core))
                {
                    if let SelectCore::Select {
                        from: Some(from), ..
                    } = core
                    {
                        stack.push(Probe::From(from, depth));
                    }
                }
            }
            Probe::From(from, depth) => {
                stack.push(Probe::Source(&from.source, depth));
                for join in &from.joins {
                    stack.push(Probe::Source(&join.table, depth));
                }
            }
            Probe::Source(source, depth) => match source {
                TableOrSubquery::Subquery { query, .. } => {
                    if depth >= 1 {
                        return true;
                    }
                    stack.push(Probe::Select(query, depth + 1));
                }
                TableOrSubquery::ParenJoin(inner) => stack.push(Probe::From(inner, depth)),
                TableOrSubquery::Table { .. } | TableOrSubquery::TableFunction { .. } => {}
            },
        }
    }
    false
}

struct PlannedDerivedMaterialization {
    materialized_name: String,
    query: SelectStatement,
}

/// bd-ndlim: the most rows `select` reads of its FROM subquery, when it passes
/// them on as they come: one subquery source and no WHERE, DISTINCT, ORDER BY,
/// grouping, aggregate or window, with an integer LIMIT (and OFFSET) or a
/// `budget`, the most rows its own reader takes. `None` where it may read them
/// all. Materializing the subquery to that many rows leaves what the reader
/// sees unchanged and keeps rows stock never reaches from being evaluated
/// (bd-ct8zm), as `execute_bound_join_select`'s row budget does for one level.
fn derived_source_row_budget(select: &SelectStatement, budget: Option<u64>) -> Option<u64> {
    if select.with.is_some()
        || !select.body.compounds.is_empty()
        || !select.order_by.is_empty()
        || select_core_is_aggregate(&select.body.select)
        || has_window_functions(select)
    {
        return None;
    }
    let SelectCore::Select {
        distinct: Distinctness::All,
        from: Some(from),
        where_clause: None,
        windows,
        ..
    } = &select.body.select
    else {
        return None;
    };
    if !from.joins.is_empty()
        || !windows.is_empty()
        || !matches!(from.source, TableOrSubquery::Subquery { .. })
    {
        return None;
    }
    let (limit, offset) = match &select.limit {
        None => (None, 0),
        Some(LimitClause { limit, offset }) => {
            let Expr::Literal(Literal::Integer(limit), _) = limit else {
                return None;
            };
            let offset = match offset {
                None => 0,
                Some(Expr::Literal(Literal::Integer(offset), _)) => {
                    u64::try_from(*offset).unwrap_or(0)
                }
                Some(_) => return None,
            };
            // A negative LIMIT is none.
            (u64::try_from(*limit).ok(), offset)
        }
    };
    let rows = match (limit, budget) {
        (Some(limit), Some(budget)) => limit.min(budget),
        (Some(rows), None) | (None, Some(rows)) => rows,
        (None, None) => return None,
    };
    Some(offset.saturating_add(rows))
}

/// bd-ndlim: make `query` materialize at most `budget` rows (see
/// `derived_source_row_budget`): an integer LIMIT above it comes down to it
/// and a missing one is added, to a compound only after a UNION ALL, as
/// `execute_bound_join_select` bounds one level.
fn bound_materialized_rows(query: &mut SelectStatement, budget: u64) {
    if query
        .body
        .compounds
        .last()
        .is_some_and(|(op, _)| !matches!(op, CompoundOp::UnionAll))
    {
        return;
    }
    let Ok(budget) = i64::try_from(budget) else {
        return;
    };
    match query.limit.as_mut() {
        None => {
            query.limit = Some(LimitClause {
                limit: Expr::Literal(Literal::Integer(budget), Span::ZERO),
                offset: None,
            });
        }
        Some(clause) => {
            if let Expr::Literal(Literal::Integer(limit), _) = clause.limit
                && (limit < 0 || limit > budget)
            {
                clause.limit = Expr::Literal(Literal::Integer(budget), Span::ZERO);
            }
        }
    }
}

impl Connection {
    fn unused_materialized_derived_name(&self, next_name: &mut usize) -> String {
        loop {
            let candidate = format!("__fsqlite_materialized_derived_{}", *next_name);
            *next_name = (*next_name).saturating_add(1);
            if !self.table_exists_for_scope(&candidate, PragmaSchemaScope::Unqualified)
                && self.view_index_of(&candidate).is_none()
            {
                return candidate;
            }
        }
    }

    /// Iteratively extract nested `FROM (SELECT ...)` derived tables in
    /// post-order (innermost first), replacing each with a temp-table name so
    /// every derived level executes flat at depth 1, and only as many of its
    /// rows as its reader takes (bd-ndlim).
    fn plan_nested_derived_materialization(
        &self,
        select: &mut SelectStatement,
    ) -> Result<Vec<PlannedDerivedMaterialization>> {
        let mut steps_vec = Vec::new();
        let mut next_name = 0_usize;
        let mut work_steps = 0_usize;

        // Replace one level of FROM-subqueries in `target` with freshly allocated
        // temp table names, pushing the extracted queries onto `pending` for
        // post-order planning.
        enum PlanFrame {
            Expand {
                materialized_name: String,
                query: Box<SelectStatement>,
                budget: Option<u64>,
            },
            Emit {
                materialized_name: String,
                query: Box<SelectStatement>,
            },
        }

        let extract_direct_from_subqueries =
            |conn: &Self, target: &mut SelectStatement, next_name: &mut usize| -> Vec<(String, Box<SelectStatement>)> {
                let mut extracted = Vec::new();
                let mut from_stack: SmallVec<[&mut FromClause; 8]> = SmallVec::new();
                if let SelectCore::Select {
                    from: Some(from), ..
                } = &mut target.body.select
                {
                    from_stack.push(from);
                }
                for (_, core) in &mut target.body.compounds {
                    if let SelectCore::Select {
                        from: Some(from), ..
                    } = core
                    {
                        from_stack.push(from);
                    }
                }
                while let Some(from) = from_stack.pop() {
                    let mut sources: SmallVec<[&mut TableOrSubquery; 8]> = SmallVec::new();
                    for join in from.joins.iter_mut().rev() {
                        sources.push(&mut join.table);
                    }
                    sources.push(&mut from.source);
                    while let Some(source) = sources.pop() {
                        match source {
                            TableOrSubquery::ParenJoin(inner) => from_stack.push(inner),
                            TableOrSubquery::Subquery { .. } => {
                                let materialized_name =
                                    conn.unused_materialized_derived_name(next_name);
                                let old = std::mem::replace(
                                    source,
                                    TableOrSubquery::Table {
                                        name: QualifiedName::bare(materialized_name.clone()),
                                        alias: None,
                                        index_hint: None,
                                        time_travel: None,
                                    },
                                );
                                if let TableOrSubquery::Subquery { query, alias } = old {
                                    if let TableOrSubquery::Table {
                                        alias: dst_alias, ..
                                    } = source
                                    {
                                        *dst_alias = alias;
                                    }
                                    extracted.push((materialized_name, query));
                                }
                            }
                            TableOrSubquery::Table { .. }
                            | TableOrSubquery::TableFunction { .. } => {}
                        }
                    }
                }
                extracted
            };

        let mut stack: Vec<PlanFrame> = Vec::new();
        let budget = derived_source_row_budget(select, None);
        for (materialized_name, query) in
            extract_direct_from_subqueries(self, select, &mut next_name)
                .into_iter()
                .rev()
        {
            stack.push(PlanFrame::Expand {
                materialized_name,
                query,
                budget,
            });
        }

        while let Some(frame) = stack.pop() {
            self.checkpoint_bounded_work(&mut work_steps)?;
            match frame {
                PlanFrame::Expand {
                    materialized_name,
                    mut query,
                    budget,
                } => {
                    let child_budget = derived_source_row_budget(&query, budget);
                    if let Some(budget) = budget {
                        bound_materialized_rows(&mut query, budget);
                    }
                    let children = if query.with.is_none() && extract_temporal_clause(&query).is_none()
                    {
                        extract_direct_from_subqueries(self, &mut query, &mut next_name)
                    } else {
                        Vec::new()
                    };
                    stack.push(PlanFrame::Emit {
                        materialized_name,
                        query,
                    });
                    for (child_name, child_query) in children.into_iter().rev() {
                        stack.push(PlanFrame::Expand {
                            materialized_name: child_name,
                            query: child_query,
                            budget: child_budget,
                        });
                    }
                }
                PlanFrame::Emit {
                    materialized_name,
                    query,
                } => {
                    steps_vec.push(PlannedDerivedMaterialization {
                        materialized_name,
                        query: *query,
                    });
                }
            }
        }
        Ok(steps_vec)
    }

    /// Execute a `SELECT` containing deeply nested `FROM (SELECT ...)` derived
    /// tables by materializing each nested derived level bottom-up in a flat
    /// loop at O(1) native stack depth.
    pub(super) async fn execute_with_materialized_derived_tables(
        &self,
        select: &SelectStatement,
        params: Option<&[SqliteValue]>,
    ) -> Result<Vec<Row>> {
        self.validate_select_column_references(select)?;
        let _mem_fallback_guard = self.disable_mem_fallback_rejection_for_internal_scope(
            "select",
            "derived_table_materialization",
        )?;
        let mut materialized = MaterializedTablesCleanupGuard::new(self);
        let mut executable_select = select.clone();
        let plan = self.plan_nested_derived_materialization(&mut executable_select)?;

        for (
            step,
            PlannedDerivedMaterialization {
                materialized_name,
                query,
            },
        ) in plan.into_iter().enumerate()
        {
            self.checkpoint_now()?;
            if step > 0 {
                self.clear_compilation_reuse_caches();
            }
            let col_names = Self::deduplicate_relation_column_names(
                self.select_result_column_names(&query, &[], &mut Vec::new()),
            );
            // Shared no longer than this: the table registered below would copy
            // the schema.
            let result_metadata = {
                let schema = self.schema.share();
                CteResultMetadataResolver::new(self, &schema).resolve_select(&query, None)
            };
            let rows = self
                .execute_statement(&Statement::Select(query), params)
                .await?;
            let width = if col_names.is_empty() {
                rows.first().map_or(1, |r| r.values().len())
            } else {
                col_names.len()
            };
            let col_infos: Vec<ColumnInfo> = if col_names.is_empty() {
                (0..width)
                    .map(|i| {
                        materialized_result_column_info(
                            format!("_c{i}"),
                            result_metadata.columns.get(i),
                        )
                    })
                    .collect()
            } else {
                col_names
                    .iter()
                    .enumerate()
                    .map(|(i, name)| {
                        materialized_result_column_info(
                            name.clone(),
                            result_metadata.columns.get(i),
                        )
                    })
                    .collect()
            };
            let root_page = self
                .allocate_schema_table_root(true, col_infos.len(), false)
                .await?;
            self.materialized_temp_root_pages
                .borrow_mut()
                .insert(root_page);
            self.schema.borrow_mut().push(TableSchema {
                name: materialized_name.clone(),
                root_page,
                columns: col_infos,
                indexes: Vec::new(),
                strict: false,
                without_rowid: false,
                without_rowid_pk_conflict: None,
                without_rowid_pk_terms: Vec::new(),
                primary_key_constraints: Vec::new(),
                foreign_keys: Vec::new(),
                check_constraints: Vec::new(),
            });
            materialized.record_owned_temp_marker(&materialized_name);
            self.rebuild_schema_indices();
            materialized.tables.push((materialized_name, root_page));
            for (i, row) in rows.iter().enumerate() {
                let vals = row.values().to_vec();
                #[allow(clippy::cast_possible_wrap)]
                let rowid = (i + 1) as i64;
                if let Some(table) = self.db.borrow_mut().get_table_mut(root_page) {
                    table.insert_row(rowid, vals);
                }
            }
        }
        if !materialized.tables.is_empty() {
            self.clear_compilation_reuse_caches();
        }
        self.execute_statement(&Statement::Select(executable_select), params)
            .await
    }
}

// ---------------------------------------------------------------------------
// 5. Iterative bottom-up subquery expression rewriter (replaces rewrite_in_expr)
// ---------------------------------------------------------------------------

#[derive(Clone, Copy)]
struct SubqueryRewriteHints {
    rewrite_in_subqueries: bool,
    /// Number of nested `EvalSelectCoreForProbe` levels above this expression.
    nested_subquery_depth: u16,
    /// Ancestor already proved this subtree has no external column refs and
    /// no enclosing FROM clause inside that uncorrelated subtree.
    proven_uncorrelated_fromless: bool,
    /// Ancestor already proved this subtree contains no DML state functions
    /// (`changes()`, `total_changes()`, `last_insert_rowid()`).
    proven_no_dml_state_fn: bool,
}

fn dummy_null_expr() -> Expr {
    Expr::Literal(Literal::Null, Span::new(0, 0))
}

/// Check whether `select` can have its inner uncorrelated subqueries folded
/// bottom-up before executing `select` at depth 1.
fn can_fold_inner_select_bottom_up(select: &SelectStatement) -> bool {
    select.with.is_none()
        && select.body.compounds.is_empty()
        && select.order_by.is_empty()
        && matches!(&select.body.select, SelectCore::Select { .. })
}

/// Run a subquery the rewrite folds. It executes now, so the rewrite of its own
/// statement is an execution's, not a prepare's (`prepare_subquery_rewrite`).
async fn run_folded_subquery(
    conn: &Connection,
    select: SelectStatement,
    params: Option<&[SqliteValue]>,
) -> Result<Vec<Row>> {
    conn.checkpoint_now()?;
    let _executing = BoolCellRestoreGuard::new(&conn.prepare_subquery_rewrite, false);
    conn.execute_statement(&Statement::Select(select), params)
        .await
}

/// Whether SQLite keeps only one operand of the `AND` / `OR` `expr`
/// (`sqlite3ExprSimplifiedAndOr`), and then whether it is the left one.
fn kept_and_or_operand_is_left(expr: &Expr) -> Option<bool> {
    let Expr::BinaryOp {
        left,
        op: BinaryOp::And | BinaryOp::Or,
        ..
    } = expr
    else {
        return None;
    };
    let kept = expr.simplified_and_or();
    (!std::ptr::eq(kept, expr)).then(|| std::ptr::eq(kept, left.simplified_and_or()))
}

const fn compares_operands(op: BinaryOp) -> bool {
    matches!(
        op,
        BinaryOp::Eq
            | BinaryOp::Ne
            | BinaryOp::Lt
            | BinaryOp::Le
            | BinaryOp::Gt
            | BinaryOp::Ge
            | BinaryOp::Is
            | BinaryOp::IsNot
    )
}

/// Whether the text of `expr`, a comparison, BETWEEN or simple CASE, may
/// compare a subquery as a row value. [`take_row_value_operands`] decides with
/// the schema at hand.
fn may_compare_subquery_as_row_value(expr: &Expr) -> bool {
    let is_subquery = |operand: &Expr| matches!(operand, Expr::Subquery(..));
    let may_be_row_value = |operand: &Expr| match operand {
        Expr::RowValue(values, _) => values.len() > 1,
        Expr::Subquery(select, _) => {
            !select.body.compounds.is_empty()
                || !matches!(
                    &select.body.select,
                    SelectCore::Select { columns, .. }
                        if matches!(columns.as_slice(), [ResultColumn::Expr { .. }])
                )
        }
        _ => false,
    };
    match expr {
        Expr::BinaryOp {
            left, op, right, ..
        } if compares_operands(*op) => {
            (is_subquery(left) || is_subquery(right))
                && (may_be_row_value(left) || may_be_row_value(right))
        }
        Expr::Between {
            expr, low, high, ..
        } => {
            let operands = [&**expr, &**low, &**high];
            operands.into_iter().any(is_subquery) && operands.into_iter().any(may_be_row_value)
        }
        Expr::Case {
            operand: Some(operand),
            whens,
            ..
        } => {
            let mut operands = std::iter::once(&**operand).chain(whens.iter().map(|(when, _)| when));
            operands.clone().any(is_subquery) && operands.any(may_be_row_value)
        }
        _ => false,
    }
}

/// Whether a comparison, BETWEEN or simple CASE operand may be a row value:
/// an explicit one, or a subquery of more than one column. This rewrite
/// carries no CTE scope, so `select_result_column_count` under-counts a
/// `SELECT *` subquery over an out-of-scope CTE to 1. Fail OPEN: a
/// wildcard-projecting subquery's true width may be >1, so it counts as
/// row-value-capable rather than forcing the scalar rule (and a false arity
/// error) on the other operand (bd-wpiq6 M8). Explicit-column widths stay
/// authoritative.
fn operand_may_be_row_value(conn: &Connection, expr: &Expr) -> bool {
    match expr {
        Expr::RowValue(values, _) => values.len() > 1,
        Expr::Subquery(sub, _) => {
            select_projects_wildcard(sub)
                || conn.select_result_column_count(sub, &[], &mut Vec::new()) > 1
        }
        _ => false,
    }
}

/// The operands of a comparison, BETWEEN or simple CASE, in text order; none
/// for any other expression.
fn comparison_operands_mut(expr: &mut Expr) -> SmallVec<[&mut Expr; 3]> {
    let mut operands = SmallVec::new();
    match expr {
        Expr::BinaryOp {
            left, op, right, ..
        } if compares_operands(*op) => {
            operands.push(&mut **left);
            operands.push(&mut **right);
        }
        Expr::Between {
            expr, low, high, ..
        } => {
            operands.push(&mut **expr);
            operands.push(&mut **low);
            operands.push(&mut **high);
        }
        Expr::Case {
            operand: Some(operand),
            whens,
            ..
        } => {
            operands.push(&mut **operand);
            operands.extend(whens.iter_mut().map(|(when, _)| when));
        }
        _ => {}
    }
    operands
}

/// A subquery operand [`take_row_value_operands`] took out of its comparison.
type RowValueOperand = (Box<SelectStatement>, Span);

/// bd-sxsf7 / bd-liseu: take each subquery operand of `expr`, a comparison,
/// BETWEEN or simple CASE, that it compares as a row value and that stock runs
/// once: an uncorrelated one `runs_now` accepts, beside another operand that
/// may be a row value. Only an operand that IS the subquery faces a row value;
/// one deeper down (a CASE arm, a function argument) stands where one value is
/// expected. An empty row value, which the parser never produces, holds each
/// place for [`put_row_value_operands`].
///
/// Stock runs such a subquery once and compares its columns
/// (`TK_SELECT_COLUMN`). The row-value lowering would split it into one copy
/// per column, each run on its own, and those could read different rows: a
/// bare column beside an aggregate, DISTINCT, a volatile ORDER BY.
fn take_row_value_operands(
    expr: &mut Expr,
    conn: &Connection,
    runs_now: impl Fn(&SelectStatement) -> bool,
    taken: &mut Vec<RowValueOperand>,
) {
    if !may_compare_subquery_as_row_value(expr) {
        return;
    }
    // A comparison's operand faces the other one; in a BETWEEN or a CASE one
    // row value makes every operand a row value.
    let faces_other_operand = matches!(expr, Expr::BinaryOp { .. });
    let mut operands = comparison_operands_mut(expr);
    let row_values: SmallVec<[bool; 3]> = operands
        .iter()
        .map(|operand| operand_may_be_row_value(conn, operand))
        .collect();
    for (index, operand) in operands.iter_mut().enumerate() {
        let faces_row_value = if faces_other_operand {
            row_values[1 - index]
        } else {
            row_values.contains(&true)
        };
        let Expr::Subquery(select, span) = &mut **operand else {
            continue;
        };
        if !faces_row_value || !runs_now(select) {
            continue;
        }
        let span = *span;
        let Expr::Subquery(select, _) =
            std::mem::replace(&mut **operand, Expr::RowValue(Vec::new(), span))
        else {
            unreachable!("the operand was just matched as a subquery");
        };
        taken.push((select, span));
    }
}

/// Put `values` into the places [`take_row_value_operands`] left in `expr`.
fn put_row_value_operands(expr: &mut Expr, values: &mut impl Iterator<Item = Expr>) {
    for operand in comparison_operands_mut(expr) {
        if matches!(operand, Expr::RowValue(items, _) if items.is_empty()) {
            *operand = values.next().expect("one value per taken operand");
        }
    }
}

/// Whether stock runs `select`, a row-value operand, once for the statement.
fn row_value_operand_is_uncorrelated(conn: &Connection, select: &SelectStatement) -> bool {
    !conn.returning_fold_spares(select)
        && (!select_contains_any_column_ref_iter(select)
            || !rewrite_probe_is_correlated(conn, select))
}

fn push_mut_order_and_limit<'a>(
    order_by: &'a mut [OrderingTerm],
    limit: Option<&'a mut LimitClause>,
    stack: &mut Vec<MutAstTask<'a>>,
) {
    if let Some(limit) = limit {
        stack.extend(limit.offset.as_mut().map(MutAstTask::Expr));
        stack.push(MutAstTask::Expr(&mut limit.limit));
    }
    stack.extend(
        order_by
            .iter_mut()
            .rev()
            .map(|term| MutAstTask::Expr(&mut term.expr)),
    );
}

/// Visit every expression of a SELECT, INSERT, UPDATE or DELETE whose row-value
/// operands [`fold_kept_row_value_operands`] folds, an enclosing expression
/// first. Left out: an operand of an `AND` / `OR` stock never codes, a DML
/// statement's RETURNING list (its fold waits for the first row, bd-j9tg3),
/// and everything under a WITH clause: a subquery there may name one of its
/// CTEs, which a statement run on its own cannot see.
fn walk_kept_expressions(statement: &mut Statement, mut visit: impl FnMut(&mut Expr)) {
    let mut stack: Vec<MutAstTask<'_>> = Vec::new();
    match statement {
        Statement::Select(select) => stack.push(MutAstTask::Select(select)),
        Statement::Insert(insert) if insert.with.is_none() => {
            match &mut insert.source {
                InsertSource::Values(rows) => {
                    stack.extend(rows.iter_mut().flatten().map(MutAstTask::Expr));
                }
                InsertSource::Select(select) => stack.push(MutAstTask::Select(select)),
                InsertSource::DefaultValues => {}
            }
            for upsert in &mut insert.upsert {
                if let Some(target) = &mut upsert.target {
                    stack.extend(target.where_clause.as_mut().map(MutAstTask::Expr));
                }
                if let fsqlite_ast::UpsertAction::Update {
                    assignments,
                    where_clause,
                } = &mut upsert.action
                {
                    stack.extend(
                        assignments
                            .iter_mut()
                            .map(|assignment| MutAstTask::Expr(&mut assignment.value)),
                    );
                    stack.extend(where_clause.as_deref_mut().map(MutAstTask::Expr));
                }
            }
        }
        Statement::Update(update) if update.with.is_none() => {
            stack.extend(
                update
                    .assignments
                    .iter_mut()
                    .map(|assignment| MutAstTask::Expr(&mut assignment.value)),
            );
            stack.extend(update.from.as_mut().map(MutAstTask::From));
            stack.extend(update.where_clause.as_mut().map(MutAstTask::Expr));
            push_mut_order_and_limit(&mut update.order_by, update.limit.as_mut(), &mut stack);
        }
        Statement::Delete(delete) if delete.with.is_none() => {
            stack.extend(delete.where_clause.as_mut().map(MutAstTask::Expr));
            push_mut_order_and_limit(&mut delete.order_by, delete.limit.as_mut(), &mut stack);
        }
        _ => {}
    }
    while let Some(task) = stack.pop() {
        match task {
            MutAstTask::Select(select) => {
                if select.with.is_some() {
                    continue;
                }
                push_mut_order_and_limit(&mut select.order_by, select.limit.as_mut(), &mut stack);
                for (_, core) in select.body.compounds.iter_mut().rev() {
                    stack.push(MutAstTask::Core(core));
                }
                stack.push(MutAstTask::Core(&mut select.body.select));
            }
            MutAstTask::Core(core) => push_mut_select_core_children(core, &mut stack),
            MutAstTask::From(from) => push_mut_from_children(from, &mut stack),
            MutAstTask::Source(source) => match source {
                TableOrSubquery::Table { .. } => {}
                TableOrSubquery::Subquery { query, .. } => stack.push(MutAstTask::Select(query)),
                TableOrSubquery::TableFunction { args, .. } => {
                    stack.extend(args.iter_mut().rev().map(MutAstTask::Expr));
                }
                TableOrSubquery::ParenJoin(from) => stack.push(MutAstTask::From(from)),
            },
            MutAstTask::Window(window) => push_mut_window_exprs(window, &mut stack),
            MutAstTask::Expr(expr) => {
                if expr.and_folds_to_zero() {
                    continue;
                }
                visit(expr);
                match (kept_and_or_operand_is_left(expr), expr) {
                    (Some(true), Expr::BinaryOp { left: kept, .. })
                    | (Some(false), Expr::BinaryOp { right: kept, .. }) => {
                        stack.push(MutAstTask::Expr(kept));
                    }
                    (_, expr) => push_mut_expr_children(expr, &mut stack),
                }
            }
            MutAstTask::PopScope => {}
        }
    }
}

/// Take every row-value operand [`walk_kept_expressions`] reaches in
/// `statement` that stock runs once.
fn take_kept_row_value_operands(
    statement: &mut Statement,
    conn: &Connection,
) -> Vec<RowValueOperand> {
    let mut taken = Vec::new();
    if statement_contains_expr_leaf(statement, ExprLeaf::RowValueSubquery) {
        let runs_once = |select: &SelectStatement| row_value_operand_is_uncorrelated(conn, select);
        walk_kept_expressions(statement, |expr| {
            take_row_value_operands(expr, conn, runs_once, &mut taken);
        });
    }
    taken
}

/// Whether `statement`, a SELECT rewritten by a prepare, compares a subquery as
/// a row value that each execution must run once (bd-liseu). The widths are
/// checked here all the same: stock refuses a misused row value at prepare.
pub(super) fn keeps_row_value_operand(statement: &Statement, conn: &Connection) -> Result<bool> {
    if !matches!(statement, Statement::Select(_))
        || !statement_contains_expr_leaf(statement, ExprLeaf::RowValueSubquery)
    {
        return Ok(false);
    }
    let mut sized = statement.clone();
    let taken = take_kept_row_value_operands(&mut sized, conn);
    if taken.is_empty() {
        return Ok(false);
    }
    let mut stand_ins = taken.into_iter().map(|(select, span)| {
        match conn.select_result_column_count(&select, &[], &mut Vec::new()) {
            0 => Expr::Subquery(select, span),
            1 => dummy_null_expr(),
            width => Expr::RowValue(vec![dummy_null_expr(); width], span),
        }
    });
    walk_kept_expressions(&mut sized, |expr| {
        put_row_value_operands(expr, &mut stand_ins);
    });
    fsqlite_ast::row_value::check_statement_row_values(&sized)
        .map_err(|misused| FrankenError::FunctionError(misused.to_string()))?;
    Ok(true)
}

/// bd-sxsf7 / bd-liseu: run each row-value operand the subquery rewrite left in
/// `statement` once and put the row value of its first row in its place.
///
/// These operands stand where a row may never reach them: under an `AND` /
/// `OR`, in a grouped HAVING, inside a correlated subquery. Stock then never
/// runs them, so one whose evaluation fails stays as it is written: the
/// lowering splits it, and it fails when a row does reach it.
pub(super) async fn fold_kept_row_value_operands(
    statement: &mut Statement,
    conn: &Connection,
    params: Option<&[SqliteValue]>,
) -> Result<()> {
    let taken = take_kept_row_value_operands(statement, conn);
    if taken.is_empty() {
        return Ok(());
    }
    let mut values = Vec::with_capacity(taken.len());
    for (select, span) in taken {
        let root = RewriteRoot::RowValueOperand((select.clone(), span));
        match Box::pin(rewrite_bottom_up(root, conn, false, params)).await {
            Ok(value) => values.push(value),
            Err(error)
                if matches!(
                    error.error_code(),
                    ErrorCode::Error | ErrorCode::TooBig | ErrorCode::Mismatch | ErrorCode::Range
                ) =>
            {
                values.push(Expr::Subquery(select, span));
            }
            Err(error) => return Err(error),
        }
    }
    let mut values = values.into_iter();
    walk_kept_expressions(statement, |expr| put_row_value_operands(expr, &mut values));
    Ok(())
}

/// Iterative, bottom-up replacement for `rewrite_in_expr`.
///
/// Walks arbitrarily deep expressions and nested uncorrelated scalar / `EXISTS`
/// / `IN` subqueries on an explicit heap stack without Rust call-stack
/// recursion, folding innermost uncorrelated subqueries first so every
/// `Connection::execute_statement` call runs flat at depth 1.
pub(super) async fn rewrite_expr_bottom_up(
    root: &mut Expr,
    conn: &Connection,
    rewrite_in_subqueries: bool,
    params: Option<&[SqliteValue]>,
) -> Result<()> {
    let owned_root = RewriteRoot::Expr(std::mem::replace(root, dummy_null_expr()));
    *root = rewrite_bottom_up(owned_root, conn, rewrite_in_subqueries, params).await?;
    Ok(())
}

/// What [`rewrite_bottom_up`] rewrites into one expression.
enum RewriteRoot {
    Expr(Expr),
    /// A subquery compared as a row value, run once (bd-liseu).
    RowValueOperand(RowValueOperand),
}

#[allow(clippy::too_many_lines)]
async fn rewrite_bottom_up(
    root: RewriteRoot,
    conn: &Connection,
    rewrite_in_subqueries: bool,
    params: Option<&[SqliteValue]>,
) -> Result<Expr> {
    enum Task {
        EvalExpr(Expr, SubqueryRewriteHints),
        EvalSelectCoreForProbe(SelectStatement, SubqueryRewriteHints),
        /// Runs a subquery compared as a row value once (bd-liseu).
        EvalRowValueOperand(RowValueOperand, SubqueryRewriteHints),
        FinishRowValueOperand(RowValueOperand),
        /// Puts the row values of its operands back into a comparison, BETWEEN
        /// or simple CASE, and rewrites the rest of it.
        ResumeRowValueNode {
            expr: Expr,
            operand_count: usize,
            hints: SubqueryRewriteHints,
        },
        /// Puts the operands a prepare leaves to its executions back as they
        /// are written.
        KeepRowValueOperands(Vec<RowValueOperand>),
        /// Checks and lowers such a node: the width of its operands is known
        /// now, and codegen compares single values (bd-sxsf7).
        LowerRowValueNode,
        SetRowValueCtx(bool),
        FinishBinary {
            op: BinaryOp,
            span: Span,
        },
        /// Puts the rewritten kept operand of an `AND` / `OR` back beside the
        /// operand that is never evaluated (bd-5pdwm).
        FinishKeptOperand {
            op: BinaryOp,
            span: Span,
            kept_left: bool,
            dropped: Box<Expr>,
        },
        FinishUnary {
            op: UnaryOp,
            span: Span,
        },
        FinishIsNull {
            not: bool,
            span: Span,
        },
        FinishCast {
            type_name: fsqlite_ast::TypeName,
            span: Span,
        },
        FinishCollate {
            collation: String,
            span: Span,
        },
        FinishBetween {
            not: bool,
            span: Span,
        },
        FinishLike {
            op: fsqlite_ast::LikeOp,
            not: bool,
            has_escape: bool,
            span: Span,
        },
        FinishCase {
            has_operand: bool,
            when_count: usize,
            has_else: bool,
            span: Span,
        },
        FinishJsonAccess {
            arrow: fsqlite_ast::JsonArrow,
            span: Span,
        },
        FinishRowValue {
            count: usize,
            span: Span,
        },
        FinishFunctionCall {
            name: String,
            distinct: bool,
            arg_count: Option<usize>,
            order_by_shells: Vec<OrderingTerm>,
            has_filter: bool,
            window_shell: Option<WindowShell>,
            span: Span,
        },
        FinishInList {
            not: bool,
            item_count: usize,
            span: Span,
        },
        FinishInKeptSubquery {
            not: bool,
            span: Span,
            preserve_lhs: bool,
            kept_lhs: Option<Box<Expr>>,
            hints: SubqueryRewriteHints,
        },
        FinishInEagerSubquery {
            lhs: Box<Expr>,
            not: bool,
            span: Span,
            hints: SubqueryRewriteHints,
        },
        FinishInEmpty {
            not: bool,
            span: Span,
        },
        FinishExists {
            not: bool,
            span: Span,
        },
        FinishScalarSubquery {
            span: Span,
        },
        RebuildProbeSelect {
            shell: SelectStatement,
            col_slots: Vec<usize>,
            has_where: bool,
            /// Whether each GROUP BY term was an ordinal before its rewrite.
            group_by_ordinals: Vec<bool>,
            has_having: bool,
            window_shells: Vec<WindowShell>,
            join_on_slots: Vec<usize>,
            has_limit: bool,
            has_offset: bool,
        },
    }

    struct WindowShell {
        spec: WindowSpec,
        part_count: usize,
        order_count: usize,
    }

    let push_window_eval = |spec: &mut WindowSpec,
                            hints: SubqueryRewriteHints,
                            tasks: &mut Vec<Task>|
     -> WindowShell {
        // bd-u89y4: the frame stays as written. Stock's parser turns an offset
        // that is not a constant (a subquery among them) into NULL, so the
        // window fails at its first row; folding a subquery into a literal
        // here accepted what stock rejects. `resolve_window_frame_offsets`
        // rejects it instead.
        let order_count = spec.order_by.len();
        for term in spec.order_by.iter_mut().rev() {
            tasks.push(Task::EvalExpr(
                std::mem::replace(&mut term.expr, dummy_null_expr()),
                hints,
            ));
        }
        let part_count = spec.partition_by.len();
        for expr in spec.partition_by.iter_mut().rev() {
            tasks.push(Task::EvalExpr(
                std::mem::replace(expr, dummy_null_expr()),
                hints,
            ));
        }
        let taken_spec = std::mem::replace(
            spec,
            WindowSpec {
                window_ref: None,
                partition_by: Vec::new(),
                order_by: Vec::new(),
                frame: None,
            },
        );
        WindowShell {
            spec: taken_spec,
            part_count,
            order_count,
        }
    };

    let rebuild_window = |mut shell: WindowShell, out_exprs: &mut Vec<Expr>| -> WindowSpec {
        // Values were pushed in forward order (part_by, order_by), so pop in
        // reverse order.
        for i in (0..shell.order_count).rev() {
            shell.spec.order_by[i].expr = out_exprs.pop().expect("window order expr");
        }
        for i in (0..shell.part_count).rev() {
            shell.spec.partition_by[i] = out_exprs.pop().expect("window partition expr");
        }
        shell.spec
    };

    let _restore_row_ctx = BoolCellRestoreGuard::new(
        &conn.scalar_subquery_row_value_context,
        conn.scalar_subquery_row_value_context.get(),
    );

    let initial_hints = SubqueryRewriteHints {
        rewrite_in_subqueries,
        nested_subquery_depth: 0,
        proven_uncorrelated_fromless: false,
        proven_no_dml_state_fn: false,
    };
    let mut tasks: Vec<Task> = vec![match root {
        RewriteRoot::Expr(expr) => Task::EvalExpr(expr, initial_hints),
        RewriteRoot::RowValueOperand(operand) => {
            Task::EvalRowValueOperand(operand, initial_hints)
        }
    }];
    let mut out_exprs: Vec<Expr> = Vec::new();
    let mut out_selects: Vec<SelectStatement> = Vec::new();
    let mut steps = 0_usize;

    while let Some(task) = tasks.pop() {
        conn.checkpoint_bounded_work(&mut steps)?;
        match task {
            Task::SetRowValueCtx(val) => {
                conn.scalar_subquery_row_value_context.set(val);
            }
            Task::EvalRowValueOperand((select, span), hints) => {
                let mut probe = (*select).clone();
                conn.limit_probe_to_its_first_row(&mut probe);
                let sub_fromless =
                    matches!(&probe.body.select, SelectCore::Select { from: None, .. });
                let inner_hints = SubqueryRewriteHints {
                    rewrite_in_subqueries: false,
                    nested_subquery_depth: hints.nested_subquery_depth.saturating_add(1),
                    proven_uncorrelated_fromless: sub_fromless,
                    proven_no_dml_state_fn: true,
                };
                let prev_ctx = conn.scalar_subquery_row_value_context.get();
                tasks.push(Task::SetRowValueCtx(prev_ctx));
                tasks.push(Task::FinishRowValueOperand((select, span)));
                if can_fold_inner_select_bottom_up(&probe) {
                    tasks.push(Task::EvalSelectCoreForProbe(probe, inner_hints));
                } else {
                    out_selects.push(probe);
                }
                tasks.push(Task::SetRowValueCtx(false));
            }
            Task::FinishRowValueOperand((select, span)) => {
                let probe = out_selects.pop().expect("row-value operand probe");
                let rows = run_folded_subquery(conn, probe, params).await?;
                // Each field keeps its comparison affinity and no collation, as
                // the per-row evaluator reads the operand (bd-9sp6f).
                out_exprs.push(conn.materialize_scalar_subquery_in_operand(&select, rows, span)?);
            }
            Task::ResumeRowValueNode {
                mut expr,
                operand_count,
                hints,
            } => {
                let values = out_exprs.split_off(out_exprs.len() - operand_count);
                put_row_value_operands(&mut expr, &mut values.into_iter());
                tasks.push(Task::LowerRowValueNode);
                tasks.push(Task::EvalExpr(expr, hints));
            }
            Task::KeepRowValueOperands(operands) => {
                let expr = out_exprs.last_mut().expect("row-value comparison");
                let mut as_written = operands
                    .into_iter()
                    .map(|(select, span)| Expr::Subquery(select, span));
                put_row_value_operands(expr, &mut as_written);
            }
            Task::LowerRowValueNode => {
                let expr = out_exprs.last_mut().expect("row-value comparison");
                fsqlite_ast::row_value::check_and_lower_row_values_in_expr(expr)
                    .map_err(|misused| FrankenError::FunctionError(misused.to_string()))?;
            }
            Task::EvalExpr(mut expr, hints) => {
                let mut operands = Vec::new();
                take_row_value_operands(
                    &mut expr,
                    conn,
                    |select| {
                        hints.proven_uncorrelated_fromless
                            || row_value_operand_is_uncorrelated(conn, select)
                    },
                    &mut operands,
                );
                if !operands.is_empty() && conn.prepare_subquery_rewrite.get() {
                    // A prepare leaves them to each execution, with that
                    // execution's parameters and data.
                    tasks.push(Task::KeepRowValueOperands(operands));
                    tasks.push(Task::EvalExpr(expr, hints));
                    continue;
                }
                if !operands.is_empty() {
                    tasks.push(Task::ResumeRowValueNode {
                        expr,
                        operand_count: operands.len(),
                        hints,
                    });
                    for operand in operands.into_iter().rev() {
                        tasks.push(Task::EvalRowValueOperand(operand, hints));
                    }
                    continue;
                }
                // Only the integer literal 0 triggers this parse-time fold
                // (sqlite3ExprAnd, also through nested ANDs and only with no
                // function call outside a subquery: `(a = 1 AND 0) AND (SELECT
                // ...)` is 0), before any subquery is hoisted.
                if let Expr::BinaryOp {
                    op: BinaryOp::And,
                    span,
                    ..
                } = &expr
                    && expr.and_folds_to_zero()
                {
                    out_exprs.push(Expr::Literal(Literal::Integer(0), *span));
                    continue;
                }
                // bd-5pdwm: stock codes only what sqlite3ExprSimplifiedAndOr
                // keeps of an AND / OR, so a subquery in a dropped operand never
                // runs (`1 OR (SELECT ...)`, `(SELECT ...) AND FALSE`). Hoist
                // only the kept operand; every evaluator drops the rest the same
                // way. Names in the dropped operand are still resolved, as stock
                // resolves them.
                let kept_left = kept_and_or_operand_is_left(&expr);

                match expr {
                    Expr::BinaryOp {
                        left,
                        op,
                        right,
                        span,
                    } if kept_left.is_some() => {
                        let kept_left = kept_left == Some(true);
                        let (kept, dropped) = if kept_left {
                            (left, right)
                        } else {
                            (right, left)
                        };
                        // The kept operand is a truth value, never a row value.
                        let prev_ctx = conn.scalar_subquery_row_value_context.get();
                        tasks.push(Task::FinishKeptOperand {
                            op,
                            span,
                            kept_left,
                            dropped,
                        });
                        tasks.push(Task::SetRowValueCtx(prev_ctx));
                        tasks.push(Task::EvalExpr(*kept, hints));
                        tasks.push(Task::SetRowValueCtx(false));
                    }
                    Expr::In {
                        expr: inner,
                        mut set,
                        not,
                        span,
                    } => {
                        if let Cow::Owned(normalized) = normalize_bare_singleton_in_subquery(&set) {
                            set = normalized;
                        }
                        if matches!(&set, InSet::List(values) if values.is_empty()) {
                            out_exprs.push(Expr::In {
                                expr: inner,
                                set,
                                not,
                                span,
                            });
                            continue;
                        }
                        if let InSet::Table(name) = set {
                            set = InSet::Subquery(Box::new(in_table_name_to_select_statement(&name)));
                        }
                        match set {
                            InSet::Subquery(sub) => {
                                let vdbe_supported = in_subquery_supported_by_vdbe(&sub, conn);
                                let is_correlated = !hints.proven_uncorrelated_fromless
                                    && select_contains_any_column_ref_iter(&sub)
                                    && rewrite_probe_is_correlated(conn, &sub);
                                let lhs_is_vector_subquery =
                                    matches!(inner.as_ref(), Expr::Subquery(_, _))
                                        && conn.in_lhs_column_count(&inner) > 1;
                                let grouped_ordered_distinct_safe =
                                    grouped_in_subquery_preserves_ordered_distinct_projection(
                                        &sub, conn,
                                    );
                                let defer_grouped_ordered_distinct = conn
                                    .defer_grouped_ordered_distinct_in_rewrite
                                    .get()
                                    && grouped_ordered_distinct_safe;
                                let spares = !hints.proven_no_dml_state_fn
                                    && conn.returning_fold_spares(&sub);
                                let waits = conn.subquery_waits_for_execution(&sub, params);
                                let has_ordered_distinct_hazard =
                                    in_subquery_has_ordered_distinct_function_fallback_hazard(&sub);
                                let force_deep_eager = hints.nested_subquery_depth >= 4
                                    && (!has_ordered_distinct_hazard
                                        || grouped_ordered_distinct_safe);
                                let should_eager_rewrite = !is_correlated
                                    && !lhs_is_vector_subquery
                                    && !spares
                                    && (!vdbe_supported
                                        || force_deep_eager
                                        || (hints.rewrite_in_subqueries
                                            && !conn.skip_statement_memdb_refresh.get()))
                                    && !waits
                                    && !defer_grouped_ordered_distinct;
                                let preserve_native_scalar_operand = vdbe_supported
                                    && !should_eager_rewrite
                                    && scalar_in_operand_supported_by_complex_vdbe(
                                        &inner, &sub, conn,
                                    );
                                if has_ordered_distinct_hazard
                                    && (!vdbe_supported || should_eager_rewrite)
                                    && !grouped_ordered_distinct_safe
                                {
                                    return Err(FrankenError::NotImplemented(
                                        "ordered DISTINCT function projection in an IN subquery requires \
                                         deferred projection semantics"
                                            .to_owned(),
                                    ));
                                }

                                let sub_fromless = matches!(
                                    &sub.body.select,
                                    SelectCore::Select { from: None, .. }
                                );
                                let inner_hints = SubqueryRewriteHints {
                                    rewrite_in_subqueries: false,
                                    nested_subquery_depth: hints
                                        .nested_subquery_depth
                                        .saturating_add(1),
                                    proven_uncorrelated_fromless: !is_correlated && sub_fromless,
                                    proven_no_dml_state_fn: hints.proven_no_dml_state_fn || !spares,
                                };

                                if should_eager_rewrite {
                                    conn.validate_select_column_references(&sub)?;
                                    conn.validate_in_subquery_column_count(&inner, &sub)?;
                                    tasks.push(Task::FinishInEagerSubquery {
                                        lhs: inner,
                                        not,
                                        span,
                                        hints,
                                    });
                                    if can_fold_inner_select_bottom_up(&sub) {
                                        tasks.push(Task::EvalSelectCoreForProbe(*sub, inner_hints));
                                    } else {
                                        out_selects.push(*sub);
                                    }
                                } else {
                                    // A subquery that waits for execution may
                                    // hold one that reads only sqlite_schema,
                                    // which is folded now.
                                    let can_prefold_kept = !is_correlated
                                        && !lhs_is_vector_subquery
                                        && !spares
                                        && (!waits || subquery_references_sqlite_schema(&sub, conn))
                                        && !defer_grouped_ordered_distinct
                                        && can_fold_inner_select_bottom_up(&sub);
                                    if can_prefold_kept {
                                        tasks.push(Task::FinishInKeptSubquery {
                                            not,
                                            span,
                                            preserve_lhs: preserve_native_scalar_operand,
                                            kept_lhs: Some(inner),
                                            hints,
                                        });
                                        tasks.push(Task::EvalSelectCoreForProbe(*sub, inner_hints));
                                    } else {
                                        out_selects.push(*sub);
                                        tasks.push(Task::FinishInKeptSubquery {
                                            not,
                                            span,
                                            preserve_lhs: preserve_native_scalar_operand,
                                            kept_lhs: Some(inner),
                                            hints,
                                        });
                                    }
                                }
                            }
                            InSet::List(items) => {
                                let prev_ctx = conn.scalar_subquery_row_value_context.get();
                                let inner_row_ctx =
                                    matches!(inner.as_ref(), Expr::Subquery(_, _) | Expr::RowValue(..));
                                let item_count = items.len();
                                tasks.push(Task::FinishInList {
                                    not,
                                    item_count,
                                    span,
                                });
                                tasks.push(Task::SetRowValueCtx(prev_ctx));
                                tasks.push(Task::EvalExpr(*inner, hints));
                                tasks.push(Task::SetRowValueCtx(inner_row_ctx));
                                for item in items.into_iter().rev() {
                                    tasks.push(Task::EvalExpr(item, hints));
                                }
                            }
                            InSet::Table(_) => unreachable!("InSet::Table normalized above"),
                        }
                    }
                    Expr::Exists {
                        subquery,
                        not,
                        span,
                    } => {
                        let is_correlated = !hints.proven_uncorrelated_fromless
                            && select_contains_any_column_ref_iter(&subquery)
                            && rewrite_probe_is_correlated(conn, &subquery);
                        let spares = !hints.proven_no_dml_state_fn
                            && conn.returning_fold_spares(&subquery);
                        if is_correlated
                            || spares
                            || conn.subquery_waits_for_execution(&subquery, params)
                        {
                            out_exprs.push(Expr::Exists {
                                subquery,
                                not,
                                span,
                            });
                            continue;
                        }
                        let mut probe = *subquery;
                        if !conn.has_implicit_aggregation_with_registry(&probe) {
                            strip_exists_subquery_projection(&mut probe);
                        }
                        conn.limit_probe_to_its_first_row(&mut probe);
                        let sub_fromless = matches!(
                            &probe.body.select,
                            SelectCore::Select { from: None, .. }
                        );
                        let inner_hints = SubqueryRewriteHints {
                            rewrite_in_subqueries: false,
                            nested_subquery_depth: hints.nested_subquery_depth.saturating_add(1),
                            proven_uncorrelated_fromless: sub_fromless,
                            proven_no_dml_state_fn: true,
                        };
                        tasks.push(Task::FinishExists { not, span });
                        if can_fold_inner_select_bottom_up(&probe) {
                            tasks.push(Task::EvalSelectCoreForProbe(probe, inner_hints));
                        } else {
                            out_selects.push(probe);
                        }
                    }
                    Expr::Subquery(sub, span) => {
                        let is_correlated = !hints.proven_uncorrelated_fromless
                            && select_contains_any_column_ref_iter(&sub)
                            && rewrite_probe_is_correlated(conn, &sub);
                        let spares =
                            !hints.proven_no_dml_state_fn && conn.returning_fold_spares(&sub);
                        if is_correlated || spares {
                            out_exprs.push(Expr::Subquery(sub, span));
                            continue;
                        }
                        let column_count =
                            conn.select_result_column_count(&sub, &[], &mut Vec::new());
                        if column_count != 1 {
                            if conn.scalar_subquery_row_value_context.get() {
                                out_exprs.push(Expr::Subquery(sub, span));
                                continue;
                            }
                            return Err(FrankenError::FunctionError(format!(
                                "sub-select returns {column_count} columns - expected 1"
                            )));
                        }
                        if conn.subquery_waits_for_execution(&sub, params) {
                            out_exprs.push(Expr::Subquery(sub, span));
                            continue;
                        }
                        let mut probe = *sub;
                        conn.limit_probe_to_its_first_row(&mut probe);
                        let sub_fromless = matches!(
                            &probe.body.select,
                            SelectCore::Select { from: None, .. }
                        );
                        let inner_hints = SubqueryRewriteHints {
                            rewrite_in_subqueries: false,
                            nested_subquery_depth: hints.nested_subquery_depth.saturating_add(1),
                            proven_uncorrelated_fromless: sub_fromless,
                            proven_no_dml_state_fn: true,
                        };
                        let prev_ctx = conn.scalar_subquery_row_value_context.get();
                        tasks.push(Task::SetRowValueCtx(prev_ctx));
                        tasks.push(Task::FinishScalarSubquery { span });
                        if can_fold_inner_select_bottom_up(&probe) {
                            tasks.push(Task::EvalSelectCoreForProbe(probe, inner_hints));
                        } else {
                            out_selects.push(probe);
                        }
                        tasks.push(Task::SetRowValueCtx(false));
                    }
                    Expr::BinaryOp {
                        left,
                        op,
                        right,
                        span,
                    } => {
                        let left_faces_row_value = matches!(left.as_ref(), Expr::Subquery(_, _))
                            && operand_may_be_row_value(conn, &right);
                        let right_faces_row_value = matches!(right.as_ref(), Expr::Subquery(_, _))
                            && operand_may_be_row_value(conn, &left);
                        let prev_ctx = conn.scalar_subquery_row_value_context.get();
                        tasks.push(Task::FinishBinary { op, span });
                        tasks.push(Task::SetRowValueCtx(prev_ctx));
                        tasks.push(Task::EvalExpr(*right, hints));
                        tasks.push(Task::SetRowValueCtx(right_faces_row_value));
                        tasks.push(Task::EvalExpr(*left, hints));
                        tasks.push(Task::SetRowValueCtx(left_faces_row_value));
                    }
                    Expr::UnaryOp { op, expr: inner, span } => {
                        tasks.push(Task::FinishUnary { op, span });
                        tasks.push(Task::EvalExpr(*inner, hints));
                    }
                    Expr::IsNull {
                        expr: inner,
                        not,
                        span,
                    } => {
                        tasks.push(Task::FinishIsNull { not, span });
                        tasks.push(Task::EvalExpr(*inner, hints));
                    }
                    Expr::Cast {
                        expr: inner,
                        type_name,
                        span,
                    } => {
                        tasks.push(Task::FinishCast { type_name, span });
                        tasks.push(Task::EvalExpr(*inner, hints));
                    }
                    Expr::Collate {
                        expr: inner,
                        collation,
                        span,
                    } => {
                        tasks.push(Task::FinishCollate { collation, span });
                        tasks.push(Task::EvalExpr(*inner, hints));
                    }
                    Expr::Between {
                        expr: inner,
                        low,
                        high,
                        not,
                        span,
                    } => {
                        tasks.push(Task::FinishBetween { not, span });
                        tasks.push(Task::EvalExpr(*high, hints));
                        tasks.push(Task::EvalExpr(*low, hints));
                        tasks.push(Task::EvalExpr(*inner, hints));
                    }
                    Expr::Like {
                        expr: inner,
                        pattern,
                        escape,
                        op,
                        not,
                        span,
                    } => {
                        let has_escape = escape.is_some();
                        tasks.push(Task::FinishLike {
                            op,
                            not,
                            has_escape,
                            span,
                        });
                        if let Some(esc) = escape {
                            tasks.push(Task::EvalExpr(*esc, hints));
                        }
                        tasks.push(Task::EvalExpr(*pattern, hints));
                        tasks.push(Task::EvalExpr(*inner, hints));
                    }
                    Expr::Case {
                        operand,
                        whens,
                        else_expr,
                        span,
                    } => {
                        let has_operand = operand.is_some();
                        let when_count = whens.len();
                        let has_else = else_expr.is_some();
                        tasks.push(Task::FinishCase {
                            has_operand,
                            when_count,
                            has_else,
                            span,
                        });
                        if let Some(el) = else_expr {
                            tasks.push(Task::EvalExpr(*el, hints));
                        }
                        for (cond, then) in whens.into_iter().rev() {
                            tasks.push(Task::EvalExpr(then, hints));
                            tasks.push(Task::EvalExpr(cond, hints));
                        }
                        if let Some(op) = operand {
                            tasks.push(Task::EvalExpr(*op, hints));
                        }
                    }
                    Expr::FunctionCall {
                        name,
                        args,
                        distinct,
                        mut order_by,
                        filter,
                        mut over,
                        span,
                    } => {
                        let (arg_count, arg_list) = match args {
                            FunctionArgs::List(list) => (Some(list.len()), list),
                            FunctionArgs::Star => (None, Vec::new()),
                        };
                        let has_filter = filter.is_some();
                        // We need `FinishFunctionCall` at the bottom, and
                        // children pushed in reverse execution order:
                        // args -> order_by -> filter -> over.
                        let mut window_tasks = Vec::new();
                        let window_shell = over
                            .as_mut()
                            .map(|w| push_window_eval(w, hints, &mut window_tasks));
                        let mut order_exprs = Vec::with_capacity(order_by.len());
                        for term in &mut order_by {
                            order_exprs
                                .push(std::mem::replace(&mut term.expr, dummy_null_expr()));
                        }
                        tasks.push(Task::FinishFunctionCall {
                            name,
                            distinct,
                            arg_count,
                            order_by_shells: order_by,
                            has_filter,
                            window_shell,
                            span,
                        });
                        tasks.extend(window_tasks);
                        if let Some(flt) = filter {
                            tasks.push(Task::EvalExpr(*flt, hints));
                        }
                        for oe in order_exprs.into_iter().rev() {
                            tasks.push(Task::EvalExpr(oe, hints));
                        }
                        for arg in arg_list.into_iter().rev() {
                            tasks.push(Task::EvalExpr(arg, hints));
                        }
                    }
                    Expr::JsonAccess {
                        expr: inner,
                        path,
                        arrow,
                        span,
                    } => {
                        tasks.push(Task::FinishJsonAccess { arrow, span });
                        tasks.push(Task::EvalExpr(*path, hints));
                        tasks.push(Task::EvalExpr(*inner, hints));
                    }
                    Expr::RowValue(values, span) => {
                        let count = values.len();
                        tasks.push(Task::FinishRowValue { count, span });
                        for v in values.into_iter().rev() {
                            tasks.push(Task::EvalExpr(v, hints));
                        }
                    }
                    other => {
                        out_exprs.push(other);
                    }
                }
            }
            Task::EvalSelectCoreForProbe(mut probe, inner_hints) => {
                // Mirror `rewrite_in_select_core` + `rewrite_in_limit_clause`
                // iteratively so inner uncorrelated subqueries inside `probe`
                // fold bottom-up before `probe` executes at depth 1.
                let mut col_slots = Vec::new();
                let mut has_where = false;
                let mut group_by_ordinals = Vec::new();
                let mut has_having = false;
                let mut window_shells = Vec::new();
                let mut join_on_slots = Vec::new();
                let mut has_limit = false;
                let mut has_offset = false;

                let mut child_tasks: Vec<Task> = Vec::new();

                if let Some(limit) = probe.limit.as_mut() {
                    if let Some(offset) = limit.offset.as_mut() {
                        has_offset = true;
                        child_tasks.push(Task::EvalExpr(
                            std::mem::replace(offset, dummy_null_expr()),
                            inner_hints,
                        ));
                    }
                    has_limit = true;
                    child_tasks.push(Task::EvalExpr(
                        std::mem::replace(&mut limit.limit, dummy_null_expr()),
                        inner_hints,
                    ));
                }

                if let SelectCore::Select {
                    columns,
                    from,
                    where_clause,
                    group_by,
                    having,
                    windows,
                    ..
                } = &mut probe.body.select
                {
                    let has_from = from.is_some();
                    let group_by_empty = group_by.is_empty();

                    // Push in reverse of `rewrite_in_select_core` order:
                    // columns -> where -> group_by -> having -> windows -> join ON -> limit/offset.
                    if let Some(from_clause) = from.as_mut() {
                        for (idx, join) in from_clause.joins.iter_mut().enumerate().rev() {
                            if let Some(JoinConstraint::On(on_expr)) = join.constraint.as_mut() {
                                let inner_join = matches!(
                                    join.join_type.kind,
                                    JoinKind::Inner | JoinKind::Cross
                                );
                                fold_never_true_and_in_filter(on_expr, inner_join);
                                if !inner_join {
                                    fold_outer_join_on_unreachable_subqueries(on_expr, conn);
                                }
                                if !has_guarded_subquery_iter(on_expr) {
                                    join_on_slots.push(idx);
                                    child_tasks.push(Task::EvalExpr(
                                        std::mem::replace(on_expr, dummy_null_expr()),
                                        inner_hints,
                                    ));
                                }
                            }
                        }
                        join_on_slots.reverse();
                    }
                    for window in windows.iter_mut().rev() {
                        let shell = push_window_eval(&mut window.spec, inner_hints, &mut child_tasks);
                        window_shells.push(shell);
                    }
                    window_shells.reverse();
                    if let Some(hv) = having.as_mut() {
                        fold_never_true_and_in_filter(hv, has_from);
                        if group_by_empty {
                            has_having = true;
                            child_tasks.push(Task::EvalExpr(
                                std::mem::replace(hv, dummy_null_expr()),
                                inner_hints,
                            ));
                        }
                    }
                    group_by_ordinals.extend(
                        group_by
                            .iter()
                            .map(|expr| connection_order_by_integer_ordinal(expr).is_some()),
                    );
                    for expr in group_by.iter_mut().rev() {
                        child_tasks.push(Task::EvalExpr(
                            std::mem::replace(expr, dummy_null_expr()),
                            inner_hints,
                        ));
                    }
                    if let Some(wh) = where_clause.as_mut() {
                        fold_never_true_and_in_filter(wh, has_from);
                        if !has_guarded_subquery_iter(wh) {
                            has_where = true;
                            child_tasks.push(Task::EvalExpr(
                                std::mem::replace(wh, dummy_null_expr()),
                                inner_hints,
                            ));
                        }
                    }
                    for (idx, col) in columns.iter_mut().enumerate().rev() {
                        if let ResultColumn::Expr { expr, .. } = col
                            && !has_guarded_subquery_iter(expr)
                        {
                            col_slots.push(idx);
                            child_tasks.push(Task::EvalExpr(
                                std::mem::replace(expr, dummy_null_expr()),
                                inner_hints,
                            ));
                        }
                    }
                    col_slots.reverse();
                }

                tasks.push(Task::RebuildProbeSelect {
                    shell: probe,
                    col_slots,
                    has_where,
                    group_by_ordinals,
                    has_having,
                    window_shells,
                    join_on_slots,
                    has_limit,
                    has_offset,
                });
                tasks.extend(child_tasks);
            }
            Task::RebuildProbeSelect {
                mut shell,
                col_slots,
                has_where,
                group_by_ordinals,
                has_having,
                window_shells,
                join_on_slots,
                has_limit,
                has_offset,
            } => {
                // Pop in reverse of forward execution order:
                // offset -> limit -> join_on -> windows -> having -> group_by -> where -> columns.
                if let Some(limit) = shell.limit.as_mut() {
                    if has_offset {
                        limit.offset = Some(out_exprs.pop().expect("probe offset"));
                    }
                    if has_limit {
                        limit.limit = out_exprs.pop().expect("probe limit");
                    }
                }
                if let SelectCore::Select {
                    columns,
                    from,
                    where_clause,
                    group_by,
                    having,
                    windows,
                    ..
                } = &mut shell.body.select
                {
                    if let Some(from_clause) = from.as_mut() {
                        for idx in join_on_slots.into_iter().rev() {
                            if let Some(JoinConstraint::On(on_expr)) =
                                from_clause.joins[idx].constraint.as_mut()
                            {
                                *on_expr = out_exprs.pop().expect("probe join on");
                            }
                        }
                    }
                    for (i, wshell) in window_shells.into_iter().enumerate().rev() {
                        windows[i].spec = rebuild_window(wshell, &mut out_exprs);
                    }
                    if has_having {
                        *having = Some(Box::new(out_exprs.pop().expect("probe having")));
                    }
                    for (expr, was_ordinal) in group_by.iter_mut().zip(group_by_ordinals).rev() {
                        *expr = out_exprs.pop().expect("probe group_by");
                        keep_substituted_term_constant(expr, was_ordinal);
                    }
                    if has_where {
                        *where_clause = Some(Box::new(out_exprs.pop().expect("probe where")));
                    }
                    for idx in col_slots.into_iter().rev() {
                        if let ResultColumn::Expr { expr, .. } = &mut columns[idx] {
                            *expr = out_exprs.pop().expect("probe column expr");
                        }
                    }
                }
                drop_true_literal_conjuncts(&mut shell.body.select);
                out_selects.push(shell);
            }
            Task::FinishBinary { op, span } => {
                let right = Box::new(out_exprs.pop().expect("binary right"));
                let left = Box::new(out_exprs.pop().expect("binary left"));
                out_exprs.push(Expr::BinaryOp {
                    left,
                    op,
                    right,
                    span,
                });
            }
            Task::FinishKeptOperand {
                op,
                span,
                kept_left,
                dropped,
            } => {
                let kept = Box::new(out_exprs.pop().expect("kept AND / OR operand"));
                let (left, right) = if kept_left {
                    (kept, dropped)
                } else {
                    (dropped, kept)
                };
                out_exprs.push(Expr::BinaryOp {
                    left,
                    op,
                    right,
                    span,
                });
            }
            Task::FinishUnary { op, span } => {
                let inner = Box::new(out_exprs.pop().expect("unary inner"));
                out_exprs.push(Expr::UnaryOp {
                    op,
                    expr: inner,
                    span,
                });
            }
            Task::FinishIsNull { not, span } => {
                let inner = Box::new(out_exprs.pop().expect("isnull inner"));
                out_exprs.push(Expr::IsNull {
                    expr: inner,
                    not,
                    span,
                });
            }
            Task::FinishCast { type_name, span } => {
                let inner = Box::new(out_exprs.pop().expect("cast inner"));
                out_exprs.push(Expr::Cast {
                    expr: inner,
                    type_name,
                    span,
                });
            }
            Task::FinishCollate { collation, span } => {
                let inner = Box::new(out_exprs.pop().expect("collate inner"));
                out_exprs.push(Expr::Collate {
                    expr: inner,
                    collation,
                    span,
                });
            }
            Task::FinishBetween { not, span } => {
                let high = Box::new(out_exprs.pop().expect("between high"));
                let low = Box::new(out_exprs.pop().expect("between low"));
                let inner = Box::new(out_exprs.pop().expect("between inner"));
                out_exprs.push(Expr::Between {
                    expr: inner,
                    low,
                    high,
                    not,
                    span,
                });
            }
            Task::FinishLike {
                op,
                not,
                has_escape,
                span,
            } => {
                let escape = has_escape.then(|| Box::new(out_exprs.pop().expect("like escape")));
                let pattern = Box::new(out_exprs.pop().expect("like pattern"));
                let inner = Box::new(out_exprs.pop().expect("like inner"));
                out_exprs.push(Expr::Like {
                    expr: inner,
                    pattern,
                    escape,
                    op,
                    not,
                    span,
                });
            }
            Task::FinishCase {
                has_operand,
                when_count,
                has_else,
                span,
            } => {
                let else_expr = has_else.then(|| Box::new(out_exprs.pop().expect("case else")));
                let mut whens = Vec::with_capacity(when_count);
                for _ in 0..when_count {
                    let then = out_exprs.pop().expect("case then");
                    let cond = out_exprs.pop().expect("case cond");
                    whens.push((cond, then));
                }
                whens.reverse();
                let operand = has_operand.then(|| Box::new(out_exprs.pop().expect("case op")));
                out_exprs.push(Expr::Case {
                    operand,
                    whens,
                    else_expr,
                    span,
                });
            }
            Task::FinishJsonAccess { arrow, span } => {
                let path = Box::new(out_exprs.pop().expect("json path"));
                let inner = Box::new(out_exprs.pop().expect("json inner"));
                out_exprs.push(Expr::JsonAccess {
                    expr: inner,
                    path,
                    arrow,
                    span,
                });
            }
            Task::FinishRowValue { count, span } => {
                let start = out_exprs.len().saturating_sub(count);
                let values = out_exprs.split_off(start);
                out_exprs.push(Expr::RowValue(values, span));
            }
            Task::FinishFunctionCall {
                name,
                distinct,
                arg_count,
                mut order_by_shells,
                has_filter,
                window_shell,
                span,
            } => {
                let over = window_shell.map(|ws| rebuild_window(ws, &mut out_exprs));
                let filter = has_filter.then(|| Box::new(out_exprs.pop().expect("fn filter")));
                for term in order_by_shells.iter_mut().rev() {
                    term.expr = out_exprs.pop().expect("fn order expr");
                }
                let args = match arg_count {
                    Some(n) => {
                        let start = out_exprs.len().saturating_sub(n);
                        FunctionArgs::List(out_exprs.split_off(start))
                    }
                    None => FunctionArgs::Star,
                };
                out_exprs.push(Expr::FunctionCall {
                    name,
                    args,
                    distinct,
                    order_by: order_by_shells,
                    filter,
                    over,
                    span,
                });
            }
            Task::FinishInList {
                not,
                item_count,
                span,
            } => {
                let inner = Box::new(out_exprs.pop().expect("in list lhs"));
                let start = out_exprs.len().saturating_sub(item_count);
                let items = out_exprs.split_off(start);
                out_exprs.push(Expr::In {
                    expr: inner,
                    set: InSet::List(items),
                    not,
                    span,
                });
            }
            Task::FinishInKeptSubquery {
                not,
                span,
                preserve_lhs,
                kept_lhs,
                hints,
            } => {
                if let Some(lhs) = kept_lhs {
                    if preserve_lhs {
                        let sub = out_selects.pop().expect("kept IN subquery");
                        out_exprs.push(Expr::In {
                            expr: lhs,
                            set: InSet::Subquery(Box::new(sub)),
                            not,
                            span,
                        });
                    } else {
                        let prev_ctx = conn.scalar_subquery_row_value_context.get();
                        let inner_row_ctx =
                            matches!(lhs.as_ref(), Expr::Subquery(_, _) | Expr::RowValue(..));
                        tasks.push(Task::FinishInKeptSubquery {
                            not,
                            span,
                            preserve_lhs: true,
                            kept_lhs: None,
                            hints,
                        });
                        tasks.push(Task::SetRowValueCtx(prev_ctx));
                        tasks.push(Task::EvalExpr(*lhs, hints));
                        tasks.push(Task::SetRowValueCtx(inner_row_ctx));
                    }
                } else {
                    let lhs = Box::new(out_exprs.pop().expect("rewritten IN lhs"));
                    let sub = out_selects.pop().expect("kept IN subquery");
                    out_exprs.push(Expr::In {
                        expr: lhs,
                        set: InSet::Subquery(Box::new(sub)),
                        not,
                        span,
                    });
                }
            }
            Task::FinishInEagerSubquery {
                lhs,
                not,
                span,
                hints,
            } => {
                let sub = out_selects.pop().expect("eager IN subquery");
                let rows = run_folded_subquery(conn, sub.clone(), params).await?;
                if rows.is_empty() {
                    tasks.push(Task::FinishInEmpty { not, span });
                    tasks.push(Task::EvalExpr(*lhs, hints));
                } else {
                    let literals = conn.materialize_in_subquery_rows(&lhs, &sub, rows)?;
                    let item_count = literals.len();
                    let span = if item_count > IN_LIST_SET_MIN_VALUES {
                        in_list_set_span()
                    } else {
                        span
                    };
                    let prev_ctx = conn.scalar_subquery_row_value_context.get();
                    let inner_row_ctx =
                        matches!(lhs.as_ref(), Expr::Subquery(_, _) | Expr::RowValue(..));
                    tasks.push(Task::FinishInList {
                        not,
                        item_count,
                        span,
                    });
                    tasks.push(Task::SetRowValueCtx(prev_ctx));
                    tasks.push(Task::EvalExpr(*lhs, hints));
                    tasks.push(Task::SetRowValueCtx(inner_row_ctx));
                    for lit in literals.into_iter().rev() {
                        tasks.push(Task::EvalExpr(lit, hints));
                    }
                }
            }
            Task::FinishInEmpty { not, span } => {
                let evaluated_lhs = out_exprs.pop().expect("empty IN lhs");
                out_exprs.push(empty_in_result_after_evaluating_lhs(
                    evaluated_lhs,
                    not,
                    span,
                ));
            }
            Task::FinishExists { not, span } => {
                let probe = out_selects.pop().expect("exists probe");
                let rows = run_folded_subquery(conn, probe, params).await?;
                let exists = !rows.is_empty();
                let result = if not { !exists } else { exists };
                out_exprs.push(Expr::Literal(Literal::Integer(i64::from(result)), span));
            }
            Task::FinishScalarSubquery { span } => {
                let probe = out_selects.pop().expect("scalar subquery probe");
                let folded_affinity = conn
                    .scalar_subquery_result_affinity_for_connection(&probe, &conn.schema.share());
                let rows = run_folded_subquery(conn, probe, params).await?;
                let val = rows
                    .into_iter()
                    .next()
                    .and_then(|row| row.values.into_iter().next())
                    .unwrap_or(SqliteValue::Null);
                let folded = if let Some(affinity) = folded_affinity {
                    Expr::BoundOuterValue {
                        value: val,
                        collation: BoundCollation::Unspecified,
                        affinity: Some(affinity),
                        span,
                    }
                } else {
                    materialized_expr(&val, span)
                };
                out_exprs.push(folded);
            }
        }
    }

    Ok(out_exprs.pop().unwrap_or_else(dummy_null_expr))
}

// ---------------------------------------------------------------------------
// 6. Additional iterative AST walkers (pragma TVF check, main-qualified names,
//    external column refs, outer-ref substitution, trigger column binding,
//    and function-call modifier validation)
// ---------------------------------------------------------------------------

/// Whether `root` names a table-valued function without its call, or uses one
/// of the virtual tables `vtabs` as a function or as the operand of an
/// equality.
pub(super) fn select_may_need_pragma_tvf_rewrite(root: &SelectStatement, vtabs: &[String]) -> bool {
    items_may_need_pragma_tvf_rewrite(vec![DeepSubqueryItem::Select(root)], vtabs)
}

/// `select_may_need_pragma_tvf_rewrite` for one expression.
pub(super) fn expr_may_need_pragma_tvf_rewrite(root: &Expr, vtabs: &[String]) -> bool {
    items_may_need_pragma_tvf_rewrite(vec![DeepSubqueryItem::Expr(root)], vtabs)
}

/// `select_may_need_pragma_tvf_rewrite` for one FROM clause.
pub(super) fn from_may_need_pragma_tvf_rewrite(root: &FromClause, vtabs: &[String]) -> bool {
    items_may_need_pragma_tvf_rewrite(vec![DeepSubqueryItem::From(root)], vtabs)
}

fn items_may_need_pragma_tvf_rewrite(
    mut stack: Vec<DeepSubqueryItem<'_>>,
    vtabs: &[String],
) -> bool {
    let is_vtab = |name: &str| vtabs.iter().any(|vtab| vtab.eq_ignore_ascii_case(name));
    let names_vtab =
        |expr: &Expr| matches!(expr, Expr::Column(column, _) if is_vtab(&column.column));
    while let Some(item) = stack.pop() {
        match item {
            DeepSubqueryItem::Select(sel) => {
                if let Some(limit) = &sel.limit {
                    if let Some(offset) = &limit.offset {
                        stack.push(DeepSubqueryItem::Expr(offset));
                    }
                    stack.push(DeepSubqueryItem::Expr(&limit.limit));
                }
                for term in sel.order_by.iter().rev() {
                    stack.push(DeepSubqueryItem::Expr(&term.expr));
                }
                for (_, core) in sel.body.compounds.iter().rev() {
                    stack.push(DeepSubqueryItem::Core(core));
                }
                stack.push(DeepSubqueryItem::Core(&sel.body.select));
                if let Some(with) = &sel.with {
                    for cte in with.ctes.iter().rev() {
                        stack.push(DeepSubqueryItem::Select(&cte.query));
                    }
                }
            }
            DeepSubqueryItem::Core(core) => match core {
                SelectCore::Values(rows) => {
                    for expr in rows.iter().flatten().rev() {
                        stack.push(DeepSubqueryItem::Expr(expr));
                    }
                }
                SelectCore::Select {
                    columns,
                    from,
                    where_clause,
                    group_by,
                    having,
                    windows,
                    ..
                } => {
                    for w in windows.iter().rev() {
                        stack.push(DeepSubqueryItem::Window(&w.spec));
                    }
                    if let Some(h) = having.as_deref() {
                        stack.push(DeepSubqueryItem::Expr(h));
                    }
                    for expr in group_by.iter().rev() {
                        stack.push(DeepSubqueryItem::Expr(expr));
                    }
                    if let Some(w) = where_clause.as_deref() {
                        stack.push(DeepSubqueryItem::Expr(w));
                    }
                    for col in columns.iter().rev() {
                        if let ResultColumn::Expr { expr, .. } = col {
                            stack.push(DeepSubqueryItem::Expr(expr));
                        }
                    }
                    if let Some(from) = from {
                        stack.push(DeepSubqueryItem::From(from));
                    }
                }
            },
            DeepSubqueryItem::From(from) => {
                for join in from.joins.iter().rev() {
                    if let Some(JoinConstraint::On(expr)) = &join.constraint {
                        stack.push(DeepSubqueryItem::Expr(expr));
                    }
                    stack.push(DeepSubqueryItem::Source(&join.table));
                }
                stack.push(DeepSubqueryItem::Source(&from.source));
            }
            DeepSubqueryItem::Source(source) => match source {
                TableOrSubquery::Table { name, .. } => {
                    if is_eponymous_builtin_table_function(&name.name) {
                        return true;
                    }
                }
                TableOrSubquery::TableFunction { name, args, .. } => {
                    if args.len() < table_function_hidden_columns(name).len() || is_vtab(name) {
                        return true;
                    }
                    for arg in args.iter().rev() {
                        stack.push(DeepSubqueryItem::Expr(arg));
                    }
                }
                TableOrSubquery::Subquery { query, .. } => {
                    stack.push(DeepSubqueryItem::Select(query));
                }
                TableOrSubquery::ParenJoin(from) => stack.push(DeepSubqueryItem::From(from)),
            },
            DeepSubqueryItem::Window(window) => {
                push_window_spec_exprs(window, &mut stack, DeepSubqueryItem::Expr);
            }
            DeepSubqueryItem::Expr(expr) => match expr {
                Expr::BinaryOp {
                    left,
                    op: BinaryOp::Eq,
                    right,
                    ..
                } if names_vtab(left) || names_vtab(right) => return true,
                Expr::Subquery(sub, _) | Expr::Exists { subquery: sub, .. } => {
                    stack.push(DeepSubqueryItem::Select(sub));
                }
                Expr::In {
                    expr: inner, set, ..
                } => {
                    match set {
                        InSet::List(values) => {
                            for v in values.iter().rev() {
                                stack.push(DeepSubqueryItem::Expr(v));
                            }
                        }
                        InSet::Subquery(query) => stack.push(DeepSubqueryItem::Select(query)),
                        // `x IN nm` binds nm as FROM does (bd-rdqok).
                        InSet::Table(name) => {
                            if is_eponymous_builtin_table_function(&name.name) {
                                return true;
                            }
                        }
                    }
                    stack.push(DeepSubqueryItem::Expr(inner));
                }
                Expr::Raise { message, .. } => {
                    if let Some(m) = message.as_deref() {
                        stack.push(DeepSubqueryItem::Expr(m));
                    }
                }
                Expr::BinaryOp { left, right, .. }
                | Expr::JsonAccess {
                    expr: left,
                    path: right,
                    ..
                } => {
                    stack.push(DeepSubqueryItem::Expr(right));
                    stack.push(DeepSubqueryItem::Expr(left));
                }
                Expr::UnaryOp { expr: inner, .. }
                | Expr::IsNull { expr: inner, .. }
                | Expr::Cast { expr: inner, .. }
                | Expr::Collate { expr: inner, .. } => {
                    stack.push(DeepSubqueryItem::Expr(inner));
                }
                Expr::Between {
                    expr: inner,
                    low,
                    high,
                    ..
                } => {
                    stack.push(DeepSubqueryItem::Expr(high));
                    stack.push(DeepSubqueryItem::Expr(low));
                    stack.push(DeepSubqueryItem::Expr(inner));
                }
                Expr::Like {
                    expr: inner,
                    pattern,
                    escape,
                    ..
                } => {
                    if let Some(esc) = escape.as_deref() {
                        stack.push(DeepSubqueryItem::Expr(esc));
                    }
                    stack.push(DeepSubqueryItem::Expr(pattern));
                    stack.push(DeepSubqueryItem::Expr(inner));
                }
                Expr::Case {
                    operand,
                    whens,
                    else_expr,
                    ..
                } => {
                    if let Some(el) = else_expr.as_deref() {
                        stack.push(DeepSubqueryItem::Expr(el));
                    }
                    for (w, t) in whens.iter().rev() {
                        stack.push(DeepSubqueryItem::Expr(t));
                        stack.push(DeepSubqueryItem::Expr(w));
                    }
                    if let Some(op) = operand.as_deref() {
                        stack.push(DeepSubqueryItem::Expr(op));
                    }
                }
                Expr::FunctionCall {
                    args,
                    order_by,
                    filter,
                    over,
                    ..
                } => {
                    if let Some(window) = over {
                        stack.push(DeepSubqueryItem::Window(window));
                    }
                    if let Some(flt) = filter.as_deref() {
                        stack.push(DeepSubqueryItem::Expr(flt));
                    }
                    for term in order_by.iter().rev() {
                        stack.push(DeepSubqueryItem::Expr(&term.expr));
                    }
                    if let FunctionArgs::List(list) = args {
                        for arg in list.iter().rev() {
                            stack.push(DeepSubqueryItem::Expr(arg));
                        }
                    }
                }
                Expr::RowValue(values, _) => {
                    for v in values.iter().rev() {
                        stack.push(DeepSubqueryItem::Expr(v));
                    }
                }
                Expr::BoundOuterValue { .. }
                | Expr::Literal(_, _)
                | Expr::Column(_, _)
                | Expr::Placeholder(_, _) => {}
            },
        }
    }
    false
}

/// Iterative replacement for `collect_main_qualified_table_names`.
pub(super) fn collect_main_qualified_table_names_iter(
    root: &SelectStatement,
    out: &mut HashSet<String>,
) {
    let mut stack = vec![DeepSubqueryItem::Select(root)];
    while let Some(item) = stack.pop() {
        match item {
            DeepSubqueryItem::Select(sel) => {
                if let Some(limit) = &sel.limit {
                    if let Some(offset) = &limit.offset {
                        stack.push(DeepSubqueryItem::Expr(offset));
                    }
                    stack.push(DeepSubqueryItem::Expr(&limit.limit));
                }
                for term in sel.order_by.iter().rev() {
                    stack.push(DeepSubqueryItem::Expr(&term.expr));
                }
                for (_, core) in sel.body.compounds.iter().rev() {
                    stack.push(DeepSubqueryItem::Core(core));
                }
                stack.push(DeepSubqueryItem::Core(&sel.body.select));
                if let Some(with) = &sel.with {
                    for cte in with.ctes.iter().rev() {
                        stack.push(DeepSubqueryItem::Select(&cte.query));
                    }
                }
            }
            DeepSubqueryItem::Core(core) => match core {
                SelectCore::Values(rows) => {
                    for expr in rows.iter().flatten().rev() {
                        stack.push(DeepSubqueryItem::Expr(expr));
                    }
                }
                SelectCore::Select {
                    columns,
                    from,
                    where_clause,
                    group_by,
                    having,
                    windows,
                    ..
                } => {
                    for w in windows.iter().rev() {
                        stack.push(DeepSubqueryItem::Window(&w.spec));
                    }
                    if let Some(h) = having.as_deref() {
                        stack.push(DeepSubqueryItem::Expr(h));
                    }
                    for expr in group_by.iter().rev() {
                        stack.push(DeepSubqueryItem::Expr(expr));
                    }
                    if let Some(w) = where_clause.as_deref() {
                        stack.push(DeepSubqueryItem::Expr(w));
                    }
                    if let Some(from) = from {
                        stack.push(DeepSubqueryItem::From(from));
                    }
                    for col in columns.iter().rev() {
                        match col {
                            ResultColumn::Expr { expr, .. } => {
                                stack.push(DeepSubqueryItem::Expr(expr));
                            }
                            ResultColumn::TableStar(name) => collect_main_qualified_name(name, out),
                            ResultColumn::Star => {}
                        }
                    }
                }
            },
            DeepSubqueryItem::From(from) => {
                for join in from.joins.iter().rev() {
                    if let Some(JoinConstraint::On(expr)) = &join.constraint {
                        stack.push(DeepSubqueryItem::Expr(expr));
                    }
                    stack.push(DeepSubqueryItem::Source(&join.table));
                }
                stack.push(DeepSubqueryItem::Source(&from.source));
            }
            DeepSubqueryItem::Source(source) => match source {
                TableOrSubquery::Table { name, .. } => collect_main_qualified_name(name, out),
                TableOrSubquery::Subquery { query, .. } => {
                    stack.push(DeepSubqueryItem::Select(query));
                }
                TableOrSubquery::TableFunction { args, .. } => {
                    for arg in args.iter().rev() {
                        stack.push(DeepSubqueryItem::Expr(arg));
                    }
                }
                TableOrSubquery::ParenJoin(from) => stack.push(DeepSubqueryItem::From(from)),
            },
            DeepSubqueryItem::Window(window) => {
                push_window_spec_exprs(window, &mut stack, DeepSubqueryItem::Expr);
            }
            DeepSubqueryItem::Expr(expr) => match expr {
                Expr::Subquery(sub, _) | Expr::Exists { subquery: sub, .. } => {
                    stack.push(DeepSubqueryItem::Select(sub));
                }
                Expr::In {
                    expr: inner, set, ..
                } => {
                    match set {
                        InSet::List(values) => {
                            for v in values.iter().rev() {
                                stack.push(DeepSubqueryItem::Expr(v));
                            }
                        }
                        InSet::Subquery(query) => stack.push(DeepSubqueryItem::Select(query)),
                        InSet::Table(name) => collect_main_qualified_name(name, out),
                    }
                    stack.push(DeepSubqueryItem::Expr(inner));
                }
                Expr::Raise { message, .. } => {
                    if let Some(m) = message.as_deref() {
                        stack.push(DeepSubqueryItem::Expr(m));
                    }
                }
                Expr::BinaryOp { left, right, .. }
                | Expr::JsonAccess {
                    expr: left,
                    path: right,
                    ..
                } => {
                    stack.push(DeepSubqueryItem::Expr(right));
                    stack.push(DeepSubqueryItem::Expr(left));
                }
                Expr::UnaryOp { expr: inner, .. }
                | Expr::IsNull { expr: inner, .. }
                | Expr::Cast { expr: inner, .. }
                | Expr::Collate { expr: inner, .. } => {
                    stack.push(DeepSubqueryItem::Expr(inner));
                }
                Expr::Between {
                    expr: inner,
                    low,
                    high,
                    ..
                } => {
                    stack.push(DeepSubqueryItem::Expr(high));
                    stack.push(DeepSubqueryItem::Expr(low));
                    stack.push(DeepSubqueryItem::Expr(inner));
                }
                Expr::Like {
                    expr: inner,
                    pattern,
                    escape,
                    ..
                } => {
                    if let Some(esc) = escape.as_deref() {
                        stack.push(DeepSubqueryItem::Expr(esc));
                    }
                    stack.push(DeepSubqueryItem::Expr(pattern));
                    stack.push(DeepSubqueryItem::Expr(inner));
                }
                Expr::Case {
                    operand,
                    whens,
                    else_expr,
                    ..
                } => {
                    if let Some(el) = else_expr.as_deref() {
                        stack.push(DeepSubqueryItem::Expr(el));
                    }
                    for (w, t) in whens.iter().rev() {
                        stack.push(DeepSubqueryItem::Expr(t));
                        stack.push(DeepSubqueryItem::Expr(w));
                    }
                    if let Some(op) = operand.as_deref() {
                        stack.push(DeepSubqueryItem::Expr(op));
                    }
                }
                Expr::FunctionCall {
                    args,
                    order_by,
                    filter,
                    over,
                    ..
                } => {
                    if let Some(window) = over {
                        stack.push(DeepSubqueryItem::Window(window));
                    }
                    if let Some(flt) = filter.as_deref() {
                        stack.push(DeepSubqueryItem::Expr(flt));
                    }
                    for term in order_by.iter().rev() {
                        stack.push(DeepSubqueryItem::Expr(&term.expr));
                    }
                    if let FunctionArgs::List(list) = args {
                        for arg in list.iter().rev() {
                            stack.push(DeepSubqueryItem::Expr(arg));
                        }
                    }
                }
                Expr::RowValue(values, _) => {
                    for v in values.iter().rev() {
                        stack.push(DeepSubqueryItem::Expr(v));
                    }
                }
                Expr::BoundOuterValue { .. }
                | Expr::Literal(_, _)
                | Expr::Column(_, _)
                | Expr::Placeholder(_, _) => {}
            },
        }
    }
}

/// Iterative replacement for `select_statement_first_external_column_ref_with_outer_locals`
/// and `first_external_column_ref_with_locals`.
pub(super) fn select_statement_first_external_column_ref_with_outer_locals_iter<'a>(
    select: &'a SelectStatement,
    ancestor_tables: &[String],
    outer_locals: &HashSet<String>,
) -> Option<&'a ColumnRef> {
    first_external_column_ref_walk(
        ExtColTask::Select(select),
        Rc::new(ancestor_tables.to_vec()),
        Rc::new(outer_locals.clone()),
    )
}

pub(super) fn first_external_column_ref_with_locals_iter<'a>(
    expr: &'a Expr,
    inner_tables: &[String],
    local_output_names: &HashSet<String>,
) -> Option<&'a ColumnRef> {
    first_external_column_ref_walk(
        ExtColTask::Expr(expr),
        Rc::new(inner_tables.to_vec()),
        Rc::new(local_output_names.clone()),
    )
}

enum ExtColTask<'a> {
    Select(&'a SelectStatement),
    Core(&'a SelectCore),
    From(&'a FromClause),
    Source(&'a TableOrSubquery),
    Window(&'a WindowSpec),
    Expr(&'a Expr),
    PushCtx(Rc<Vec<String>>, Rc<HashSet<String>>),
    PopCtx,
}

/// Tables in scope, and output names that count as local.
type ExtColCtx = (Rc<Vec<String>>, Rc<HashSet<String>>);

fn first_external_column_ref_walk<'a>(
    root: ExtColTask<'a>,
    initial_tables: Rc<Vec<String>>,
    initial_locals: Rc<HashSet<String>>,
) -> Option<&'a ColumnRef> {
    let empty_locals: Rc<HashSet<String>> = Rc::new(HashSet::new());
    let mut ctx_stack: Vec<ExtColCtx> = vec![(initial_tables, initial_locals)];
    let mut stack: Vec<ExtColTask<'a>> = vec![root];

    while let Some(task) = stack.pop() {
        match task {
            ExtColTask::PushCtx(tables, locals) => {
                ctx_stack.push((tables, locals));
            }
            ExtColTask::PopCtx => {
                ctx_stack.pop();
            }
            ExtColTask::Select(sel) => {
                let (tables, locals) = ctx_stack.last().expect("ext col ctx").clone();
                if !sel.order_by.is_empty() || sel.limit.is_some() {
                    let inner_tables =
                        Rc::new(protected_tables_for_core(&sel.body.select, &tables));
                    let mut output_aliases = collect_select_core_result_aliases(&sel.body.select);
                    output_aliases.extend(locals.iter().cloned());
                    stack.push(ExtColTask::PopCtx);
                    if let Some(limit) = &sel.limit {
                        if let Some(offset) = &limit.offset {
                            stack.push(ExtColTask::Expr(offset));
                        }
                        stack.push(ExtColTask::Expr(&limit.limit));
                    }
                    for term in sel.order_by.iter().rev() {
                        stack.push(ExtColTask::Expr(&term.expr));
                    }
                    stack.push(ExtColTask::PushCtx(inner_tables, Rc::new(output_aliases)));
                }
                for (_, core) in sel.body.compounds.iter().rev() {
                    stack.push(ExtColTask::Core(core));
                }
                stack.push(ExtColTask::Core(&sel.body.select));
                if let Some(with) = &sel.with {
                    for cte in with.ctes.iter().rev() {
                        stack.push(ExtColTask::Select(&cte.query));
                    }
                }
            }
            ExtColTask::Core(core) => {
                let (ancestor_tables, outer_locals) = ctx_stack.last().expect("ext col ctx").clone();
                let inner_tables = Rc::new(protected_tables_for_core(core, &ancestor_tables));
                match core {
                    SelectCore::Values(rows) => {
                        stack.push(ExtColTask::PopCtx);
                        for expr in rows.iter().flatten().rev() {
                            stack.push(ExtColTask::Expr(expr));
                        }
                        stack.push(ExtColTask::PushCtx(inner_tables, outer_locals));
                    }
                    SelectCore::Select {
                        columns,
                        from,
                        where_clause,
                        group_by,
                        having,
                        windows,
                        ..
                    } => {
                        let mut output_aliases = if from.is_none() {
                            collect_select_core_result_aliases(core)
                        } else {
                            HashSet::new()
                        };
                        output_aliases.extend(outer_locals.iter().cloned());
                        let output_aliases = Rc::new(output_aliases);

                        let mut group_by_locals = collect_select_core_result_aliases(core);
                        group_by_locals.extend(outer_locals.iter().cloned());
                        let group_by_locals = Rc::new(group_by_locals);

                        // Reverse of original order:
                        // columns -> group_by -> from -> where -> having -> windows.
                        if !windows.is_empty() {
                            stack.push(ExtColTask::PopCtx);
                            for w in windows.iter().rev() {
                                stack.push(ExtColTask::Window(&w.spec));
                            }
                            stack.push(ExtColTask::PushCtx(
                                Rc::clone(&inner_tables),
                                Rc::clone(&empty_locals),
                            ));
                        }
                        if where_clause.is_some() || having.is_some() {
                            stack.push(ExtColTask::PopCtx);
                            if let Some(h) = having.as_deref() {
                                stack.push(ExtColTask::Expr(h));
                            }
                            if let Some(w) = where_clause.as_deref() {
                                stack.push(ExtColTask::Expr(w));
                            }
                            stack.push(ExtColTask::PushCtx(
                                Rc::clone(&inner_tables),
                                output_aliases,
                            ));
                        }
                        if let Some(from) = from {
                            stack.push(ExtColTask::PopCtx);
                            stack.push(ExtColTask::From(from));
                            stack.push(ExtColTask::PushCtx(
                                Rc::clone(&inner_tables),
                                Rc::clone(&outer_locals),
                            ));
                        }
                        if !group_by.is_empty() {
                            stack.push(ExtColTask::PopCtx);
                            for expr in group_by.iter().rev() {
                                stack.push(ExtColTask::Expr(expr));
                            }
                            stack.push(ExtColTask::PushCtx(
                                Rc::clone(&inner_tables),
                                group_by_locals,
                            ));
                        }
                        stack.push(ExtColTask::PopCtx);
                        for column in columns.iter().rev() {
                            if let ResultColumn::Expr { expr, .. } = column {
                                stack.push(ExtColTask::Expr(expr));
                            }
                        }
                        stack.push(ExtColTask::PushCtx(inner_tables, outer_locals));
                    }
                }
            }
            ExtColTask::From(from) => {
                for join in from.joins.iter().rev() {
                    if let Some(JoinConstraint::On(expr)) = &join.constraint {
                        stack.push(ExtColTask::Expr(expr));
                    }
                    stack.push(ExtColTask::Source(&join.table));
                }
                stack.push(ExtColTask::Source(&from.source));
            }
            ExtColTask::Source(source) => match source {
                TableOrSubquery::Table { .. } => {}
                TableOrSubquery::Subquery { query, .. } => {
                    stack.push(ExtColTask::Select(query));
                }
                TableOrSubquery::TableFunction { args, .. } => {
                    for arg in args.iter().rev() {
                        stack.push(ExtColTask::Expr(arg));
                    }
                }
                TableOrSubquery::ParenJoin(inner) => stack.push(ExtColTask::From(inner)),
            },
            ExtColTask::Window(window) => {
                push_window_spec_exprs(window, &mut stack, ExtColTask::Expr);
            }
            ExtColTask::Expr(expr) => match expr {
                Expr::Column(col_ref, _) => {
                    let (inner_tables, local_output_names) = ctx_stack.last().expect("ext col ctx");
                    if let Some(qualifier) = &col_ref.table {
                        if inner_tables.is_empty()
                            || !inner_tables
                                .iter()
                                .any(|name| name.eq_ignore_ascii_case(qualifier))
                        {
                            return Some(col_ref);
                        }
                    } else if inner_tables.is_empty()
                        && !local_output_names.contains(&col_ref.column.to_ascii_lowercase())
                    {
                        return Some(col_ref);
                    }
                }
                Expr::Subquery(sub, _) | Expr::Exists { subquery: sub, .. } => {
                    stack.push(ExtColTask::Select(sub));
                }
                Expr::In {
                    expr: inner, set, ..
                } => {
                    if matches!(set, InSet::List(values) if values.is_empty()) {
                        continue;
                    }
                    match set {
                        InSet::List(items) => {
                            for item in items.iter().rev() {
                                stack.push(ExtColTask::Expr(item));
                            }
                        }
                        InSet::Subquery(sub) => stack.push(ExtColTask::Select(sub)),
                        InSet::Table(_) => {}
                    }
                    stack.push(ExtColTask::Expr(inner));
                }
                Expr::BinaryOp { left, right, .. }
                | Expr::JsonAccess {
                    expr: left,
                    path: right,
                    ..
                } => {
                    stack.push(ExtColTask::Expr(right));
                    stack.push(ExtColTask::Expr(left));
                }
                Expr::UnaryOp { expr: inner, .. }
                | Expr::IsNull { expr: inner, .. }
                | Expr::Cast { expr: inner, .. }
                | Expr::Collate { expr: inner, .. } => {
                    stack.push(ExtColTask::Expr(inner));
                }
                Expr::Between {
                    expr: inner,
                    low,
                    high,
                    ..
                } => {
                    stack.push(ExtColTask::Expr(high));
                    stack.push(ExtColTask::Expr(low));
                    stack.push(ExtColTask::Expr(inner));
                }
                Expr::Like {
                    expr: inner,
                    pattern,
                    escape,
                    ..
                } => {
                    if let Some(esc) = escape.as_deref() {
                        stack.push(ExtColTask::Expr(esc));
                    }
                    stack.push(ExtColTask::Expr(pattern));
                    stack.push(ExtColTask::Expr(inner));
                }
                Expr::Case {
                    operand,
                    whens,
                    else_expr,
                    ..
                } => {
                    if let Some(el) = else_expr.as_deref() {
                        stack.push(ExtColTask::Expr(el));
                    }
                    for (c, t) in whens.iter().rev() {
                        stack.push(ExtColTask::Expr(t));
                        stack.push(ExtColTask::Expr(c));
                    }
                    if let Some(op) = operand.as_deref() {
                        stack.push(ExtColTask::Expr(op));
                    }
                }
                Expr::FunctionCall {
                    args,
                    order_by,
                    filter,
                    over,
                    ..
                } => {
                    if let Some(window) = over {
                        let (inner_tables, _) = ctx_stack.last().expect("ext col ctx").clone();
                        stack.push(ExtColTask::PopCtx);
                        stack.push(ExtColTask::Window(window));
                        stack.push(ExtColTask::PushCtx(inner_tables, Rc::clone(&empty_locals)));
                    }
                    if let Some(flt) = filter.as_deref() {
                        stack.push(ExtColTask::Expr(flt));
                    }
                    for term in order_by.iter().rev() {
                        stack.push(ExtColTask::Expr(&term.expr));
                    }
                    if let FunctionArgs::List(items) = args {
                        for item in items.iter().rev() {
                            stack.push(ExtColTask::Expr(item));
                        }
                    }
                }
                Expr::RowValue(values, _) => {
                    for v in values.iter().rev() {
                        stack.push(ExtColTask::Expr(v));
                    }
                }
                Expr::Raise { message, .. } => {
                    if let Some(m) = message.as_deref() {
                        stack.push(ExtColTask::Expr(m));
                    }
                }
                Expr::BoundOuterValue { .. }
                | Expr::Literal(_, _)
                | Expr::Placeholder(_, _) => {}
            },
        }
    }
    None
}

/// Iterative replacement for `substitute_outer_refs_in_select_scoped` and
/// `substitute_outer_refs_in_expr_mut`.
pub(super) fn substitute_outer_refs_in_select_scoped_iter(
    select: &mut SelectStatement,
    lookup: &OuterReferenceLookup<'_>,
    ancestor_tables: &[String],
    ancestor_unqualified_columns: Option<&HashSet<String>>,
    outer_cte_scopes: &CteScopes,
) {
    let ctx = Rc::new(SubOuterCtx {
        protected_tables: ancestor_tables.to_vec(),
        protected_unqualified_columns: ancestor_unqualified_columns.cloned(),
        local_output_names: HashSet::new(),
        cte_scopes: outer_cte_scopes.clone(),
    });
    substitute_outer_refs_walk(SubOuterTask::Select(select), lookup, ctx);
}

pub(super) fn substitute_outer_refs_in_expr_mut_iter(
    expr: &mut Expr,
    lookup: &OuterReferenceLookup<'_>,
    protected_tables: &[String],
    protected_unqualified_columns: Option<&HashSet<String>>,
    local_output_names: &HashSet<String>,
    cte_scopes: &CteScopes,
) {
    let ctx = Rc::new(SubOuterCtx {
        protected_tables: protected_tables.to_vec(),
        protected_unqualified_columns: protected_unqualified_columns.cloned(),
        local_output_names: local_output_names.clone(),
        cte_scopes: cte_scopes.clone(),
    });
    substitute_outer_refs_walk(SubOuterTask::Expr(expr), lookup, ctx);
}

struct SubOuterCtx {
    protected_tables: Vec<String>,
    protected_unqualified_columns: Option<HashSet<String>>,
    local_output_names: HashSet<String>,
    cte_scopes: CteScopes,
}

enum SubOuterTask<'a> {
    Select(&'a mut SelectStatement),
    Core(&'a mut SelectCore),
    From(&'a mut FromClause),
    Source(&'a mut TableOrSubquery),
    Window(&'a mut WindowSpec),
    Expr(&'a mut Expr),
    PushCtx(Rc<SubOuterCtx>),
    PopCtx,
}

fn substitute_outer_refs_walk(
    root: SubOuterTask<'_>,
    lookup: &OuterReferenceLookup<'_>,
    initial_ctx: Rc<SubOuterCtx>,
) {
    let mut ctx_stack = vec![initial_ctx];
    let mut stack = vec![root];

    while let Some(task) = stack.pop() {
        match task {
            SubOuterTask::PushCtx(ctx) => ctx_stack.push(ctx),
            SubOuterTask::PopCtx => {
                ctx_stack.pop();
            }
            SubOuterTask::Select(sel) => {
                let parent = Rc::clone(ctx_stack.last().expect("sub outer ctx"));
                let visible_ctes = match &sel.with {
                    Some(with) => cte_scopes_with(with, lookup, &parent.cte_scopes),
                    None => parent.cte_scopes.clone(),
                };
                if !sel.order_by.is_empty() || sel.limit.is_some() {
                    let core = &sel.body.select;
                    let tail_ctx = Rc::new(SubOuterCtx {
                        protected_tables: protected_tables_for_core(core, &parent.protected_tables),
                        protected_unqualified_columns: protected_unqualified_columns_for_core(
                            core,
                            lookup,
                            &visible_ctes,
                            parent.protected_unqualified_columns.as_ref(),
                        ),
                        local_output_names: collect_select_core_result_aliases(core),
                        cte_scopes: visible_ctes.clone(),
                    });
                    stack.push(SubOuterTask::PopCtx);
                    if let Some(limit) = &mut sel.limit {
                        if let Some(offset) = &mut limit.offset {
                            stack.push(SubOuterTask::Expr(offset));
                        }
                        stack.push(SubOuterTask::Expr(&mut limit.limit));
                    }
                    for term in sel.order_by.iter_mut().rev() {
                        stack.push(SubOuterTask::Expr(&mut term.expr));
                    }
                    stack.push(SubOuterTask::PushCtx(tail_ctx));
                }

                let body_ctx = Rc::new(SubOuterCtx {
                    protected_tables: parent.protected_tables.clone(),
                    protected_unqualified_columns: parent.protected_unqualified_columns.clone(),
                    local_output_names: HashSet::new(),
                    cte_scopes: visible_ctes,
                });
                stack.push(SubOuterTask::PopCtx);
                for (_, core) in sel.body.compounds.iter_mut().rev() {
                    stack.push(SubOuterTask::Core(core));
                }
                stack.push(SubOuterTask::Core(&mut sel.body.select));
                if let Some(with) = &mut sel.with {
                    for cte in with.ctes.iter_mut().rev() {
                        stack.push(SubOuterTask::Select(&mut cte.query));
                    }
                }
                stack.push(SubOuterTask::PushCtx(body_ctx));
            }
            SubOuterTask::Core(core) => {
                let parent = Rc::clone(ctx_stack.last().expect("sub outer ctx"));
                let protected_tables = protected_tables_for_core(core, &parent.protected_tables);
                let protected_unqualified_columns = protected_unqualified_columns_for_core(
                    core,
                    lookup,
                    &parent.cte_scopes,
                    parent.protected_unqualified_columns.as_ref(),
                );
                let local_output_names = collect_select_core_result_aliases(core);

                let no_local_ctx = Rc::new(SubOuterCtx {
                    protected_tables: protected_tables.clone(),
                    protected_unqualified_columns: protected_unqualified_columns.clone(),
                    local_output_names: HashSet::new(),
                    cte_scopes: parent.cte_scopes.clone(),
                });
                let with_local_ctx = Rc::new(SubOuterCtx {
                    protected_tables,
                    protected_unqualified_columns,
                    local_output_names,
                    cte_scopes: parent.cte_scopes.clone(),
                });

                match core {
                    SelectCore::Values(rows) => {
                        stack.push(SubOuterTask::PopCtx);
                        for expr in rows.iter_mut().flatten().rev() {
                            stack.push(SubOuterTask::Expr(expr));
                        }
                        stack.push(SubOuterTask::PushCtx(no_local_ctx));
                    }
                    SelectCore::Select {
                        columns,
                        from,
                        where_clause,
                        group_by,
                        having,
                        windows,
                        ..
                    } => {
                        // Reverse of original: columns -> group_by -> where -> from -> having -> windows.
                        if !windows.is_empty() {
                            stack.push(SubOuterTask::PopCtx);
                            for w in windows.iter_mut().rev() {
                                stack.push(SubOuterTask::Window(&mut w.spec));
                            }
                            stack.push(SubOuterTask::PushCtx(Rc::clone(&no_local_ctx)));
                        }
                        if let Some(hv) = having {
                            stack.push(SubOuterTask::PopCtx);
                            stack.push(SubOuterTask::Expr(hv));
                            stack.push(SubOuterTask::PushCtx(Rc::clone(&with_local_ctx)));
                        }
                        if let Some(from) = from {
                            stack.push(SubOuterTask::PopCtx);
                            stack.push(SubOuterTask::From(from));
                            stack.push(SubOuterTask::PushCtx(Rc::clone(&no_local_ctx)));
                        }
                        if where_clause.is_some() || !group_by.is_empty() {
                            stack.push(SubOuterTask::PopCtx);
                            if let Some(wh) = where_clause {
                                stack.push(SubOuterTask::Expr(wh));
                            }
                            for expr in group_by.iter_mut().rev() {
                                stack.push(SubOuterTask::Expr(expr));
                            }
                            stack.push(SubOuterTask::PushCtx(with_local_ctx));
                        }
                        stack.push(SubOuterTask::PopCtx);
                        for col in columns.iter_mut().rev() {
                            if let ResultColumn::Expr { expr, .. } = col {
                                stack.push(SubOuterTask::Expr(expr));
                            }
                        }
                        stack.push(SubOuterTask::PushCtx(no_local_ctx));
                    }
                }
            }
            SubOuterTask::From(from) => {
                for join in from.joins.iter_mut().rev() {
                    if let Some(JoinConstraint::On(on_expr)) = &mut join.constraint {
                        stack.push(SubOuterTask::Expr(on_expr));
                    }
                    stack.push(SubOuterTask::Source(&mut join.table));
                }
                stack.push(SubOuterTask::Source(&mut from.source));
            }
            SubOuterTask::Source(source) => match source {
                TableOrSubquery::Table { .. } => {}
                TableOrSubquery::Subquery { query, .. } => {
                    stack.push(SubOuterTask::Select(query));
                }
                TableOrSubquery::TableFunction { args, .. } => {
                    let parent = Rc::clone(ctx_stack.last().expect("sub outer ctx"));
                    let tvf_ctx = if parent.protected_unqualified_columns.is_some() {
                        parent
                    } else {
                        Rc::new(SubOuterCtx {
                            protected_tables: parent.protected_tables.clone(),
                            protected_unqualified_columns: Some(HashSet::new()),
                            local_output_names: HashSet::new(),
                            cte_scopes: parent.cte_scopes.clone(),
                        })
                    };
                    stack.push(SubOuterTask::PopCtx);
                    for arg in args.iter_mut().rev() {
                        stack.push(SubOuterTask::Expr(arg));
                    }
                    stack.push(SubOuterTask::PushCtx(tvf_ctx));
                }
                TableOrSubquery::ParenJoin(from) => stack.push(SubOuterTask::From(from)),
            },
            SubOuterTask::Window(window) => {
                if let Some(frame) = &mut window.frame {
                    if let Some(FrameBound::Preceding(e) | FrameBound::Following(e)) =
                        &mut frame.end
                    {
                        stack.push(SubOuterTask::Expr(e));
                    }
                    if let FrameBound::Preceding(e) | FrameBound::Following(e) = &mut frame.start {
                        stack.push(SubOuterTask::Expr(e));
                    }
                }
                for term in window.order_by.iter_mut().rev() {
                    stack.push(SubOuterTask::Expr(&mut term.expr));
                }
                for expr in window.partition_by.iter_mut().rev() {
                    stack.push(SubOuterTask::Expr(expr));
                }
            }
            SubOuterTask::Expr(expr) => match expr {
                Expr::Column(column, span) => {
                    let ctx = ctx_stack.last().expect("sub outer ctx");
                    let is_protected = column.table.as_ref().is_some_and(|qualifier| {
                        ctx.protected_tables
                            .iter()
                            .any(|table| table.eq_ignore_ascii_case(qualifier))
                    });
                    let is_local_output = column.table.is_none()
                        && ctx
                            .local_output_names
                            .contains(&column.column.to_ascii_lowercase())
                        && ctx.protected_unqualified_columns.as_ref().is_some_and(|cols| {
                            !cols.contains(&column.column.to_ascii_lowercase())
                        });
                    let may_resolve_unqualified = column.table.is_some()
                        || ctx.protected_unqualified_columns.as_ref().is_some_and(|cols| {
                            !cols.contains(&column.column.to_ascii_lowercase())
                        })
                        || (ctx.protected_unqualified_columns.is_none()
                            && lookup.probe_unqualified_external_ref);
                    if !is_protected
                        && !is_local_output
                        && may_resolve_unqualified
                        && let Some(replacement) = resolve_outer_column_expr(column, *span, lookup)
                    {
                        *expr = replacement;
                    }
                }
                Expr::Subquery(sub, _) | Expr::Exists { subquery: sub, .. } => {
                    stack.push(SubOuterTask::Select(sub));
                }
                Expr::In {
                    expr: inner, set, ..
                } => {
                    if matches!(set, InSet::List(values) if values.is_empty()) {
                        continue;
                    }
                    match set {
                        InSet::List(items) => {
                            for item in items.iter_mut().rev() {
                                stack.push(SubOuterTask::Expr(item));
                            }
                        }
                        InSet::Subquery(sub) => stack.push(SubOuterTask::Select(sub)),
                        InSet::Table(_) => {}
                    }
                    stack.push(SubOuterTask::Expr(inner));
                }
                Expr::BinaryOp { left, right, .. }
                | Expr::JsonAccess {
                    expr: left,
                    path: right,
                    ..
                } => {
                    stack.push(SubOuterTask::Expr(right));
                    stack.push(SubOuterTask::Expr(left));
                }
                Expr::UnaryOp { expr: inner, .. }
                | Expr::IsNull { expr: inner, .. }
                | Expr::Cast { expr: inner, .. }
                | Expr::Collate { expr: inner, .. } => {
                    stack.push(SubOuterTask::Expr(inner));
                }
                Expr::Between {
                    expr: inner,
                    low,
                    high,
                    ..
                } => {
                    stack.push(SubOuterTask::Expr(high));
                    stack.push(SubOuterTask::Expr(low));
                    stack.push(SubOuterTask::Expr(inner));
                }
                Expr::Like {
                    expr: inner,
                    pattern,
                    escape,
                    ..
                } => {
                    if let Some(esc) = escape {
                        stack.push(SubOuterTask::Expr(esc));
                    }
                    stack.push(SubOuterTask::Expr(pattern));
                    stack.push(SubOuterTask::Expr(inner));
                }
                Expr::Case {
                    operand,
                    whens,
                    else_expr,
                    ..
                } => {
                    if let Some(el) = else_expr {
                        stack.push(SubOuterTask::Expr(el));
                    }
                    for (c, t) in whens.iter_mut().rev() {
                        stack.push(SubOuterTask::Expr(t));
                        stack.push(SubOuterTask::Expr(c));
                    }
                    if let Some(op) = operand {
                        stack.push(SubOuterTask::Expr(op));
                    }
                }
                Expr::FunctionCall {
                    args,
                    order_by,
                    filter,
                    over,
                    ..
                } => {
                    if let Some(window) = over {
                        let parent = Rc::clone(ctx_stack.last().expect("sub outer ctx"));
                        let win_ctx = Rc::new(SubOuterCtx {
                            protected_tables: parent.protected_tables.clone(),
                            protected_unqualified_columns: parent
                                .protected_unqualified_columns
                                .clone(),
                            local_output_names: HashSet::new(),
                            cte_scopes: parent.cte_scopes.clone(),
                        });
                        stack.push(SubOuterTask::PopCtx);
                        stack.push(SubOuterTask::Window(window));
                        stack.push(SubOuterTask::PushCtx(win_ctx));
                    }
                    if let Some(flt) = filter {
                        stack.push(SubOuterTask::Expr(flt));
                    }
                    for term in order_by.iter_mut().rev() {
                        stack.push(SubOuterTask::Expr(&mut term.expr));
                    }
                    if let FunctionArgs::List(items) = args {
                        for item in items.iter_mut().rev() {
                            stack.push(SubOuterTask::Expr(item));
                        }
                    }
                }
                Expr::RowValue(values, _) => {
                    for v in values.iter_mut().rev() {
                        stack.push(SubOuterTask::Expr(v));
                    }
                }
                Expr::Raise { message, .. } => {
                    if let Some(m) = message {
                        stack.push(SubOuterTask::Expr(m));
                    }
                }
                Expr::BoundOuterValue { .. }
                | Expr::Literal(_, _)
                | Expr::Placeholder(_, _) => {}
            },
        }
    }
}

/// Iterative replacement for `bind_trigger_columns_in_select_statement` and
/// `bind_trigger_columns_in_expr_inner`.
pub(super) fn bind_trigger_columns_in_select_iter(
    select: &mut SelectStatement,
    frame: &TriggerFrame<'_>,
) {
    // bd-y7vua: `ORDER BY new.a` and `GROUP BY new.a` stay constants whatever
    // new.a holds.
    let was_ordinal = collect_ordinal_term_flags(DeepSubqueryItem::Select(select));
    bind_trigger_columns_walk(TrigBindTask::Select(select), frame);
    keep_substituted_terms_constant(MutAstTask::Select(select), &was_ordinal);
}

pub(super) fn bind_trigger_columns_in_expr_inner_iter(
    expr: &mut Expr,
    frame: &TriggerFrame<'_>,
    prefix_only: bool,
    trigger_table_name_shadowed: bool,
) {
    let was_ordinal = collect_ordinal_term_flags(DeepSubqueryItem::Expr(expr));
    bind_trigger_columns_walk(
        TrigBindTask::Expr {
            expr,
            prefix_only,
            shadowed: trigger_table_name_shadowed,
        },
        frame,
    );
    keep_substituted_terms_constant(MutAstTask::Expr(expr), &was_ordinal);
}

pub(super) fn bind_trigger_columns_in_from_iter(
    from: &mut FromClause,
    frame: &TriggerFrame<'_>,
    trigger_table_name_shadowed: bool,
) {
    let was_ordinal = collect_ordinal_term_flags(DeepSubqueryItem::From(from));
    bind_trigger_columns_walk(
        TrigBindTask::From {
            from,
            prefix_only: false,
            shadowed: trigger_table_name_shadowed,
        },
        frame,
    );
    keep_substituted_terms_constant(MutAstTask::From(from), &was_ordinal);
}

enum TrigBindTask<'a> {
    Select(&'a mut SelectStatement),
    Core(&'a mut SelectCore),
    From {
        from: &'a mut FromClause,
        prefix_only: bool,
        shadowed: bool,
    },
    Source {
        source: &'a mut TableOrSubquery,
        prefix_only: bool,
        shadowed: bool,
    },
    Window {
        window: &'a mut WindowSpec,
        prefix_only: bool,
        shadowed: bool,
    },
    Expr {
        expr: &'a mut Expr,
        prefix_only: bool,
        shadowed: bool,
    },
}

fn bind_trigger_columns_walk(root: TrigBindTask<'_>, frame: &TriggerFrame<'_>) {
    let mut stack = vec![root];
    while let Some(task) = stack.pop() {
        match task {
            TrigBindTask::Select(sel) => {
                let shadowed =
                    select_statement_has_visible_source_named(sel, frame.table_name());
                let prefix_only = std::iter::once(&sel.body.select)
                    .chain(sel.body.compounds.iter().map(|(_, core)| core))
                    .any(|core| matches!(core, SelectCore::Select { from: Some(_), .. }));
                if !sel.body.compounds.is_empty() {
                    wrap_trigger_result_column_collations(&mut sel.body.select, frame);
                    for (_, core) in &mut sel.body.compounds {
                        wrap_trigger_result_column_collations(core, frame);
                    }
                }
                if let Some(limit) = &mut sel.limit {
                    if let Some(offset) = &mut limit.offset {
                        stack.push(TrigBindTask::Expr {
                            expr: offset,
                            prefix_only,
                            shadowed,
                        });
                    }
                    stack.push(TrigBindTask::Expr {
                        expr: &mut limit.limit,
                        prefix_only,
                        shadowed,
                    });
                }
                for term in sel.order_by.iter_mut().rev() {
                    stack.push(TrigBindTask::Expr {
                        expr: &mut term.expr,
                        prefix_only,
                        shadowed,
                    });
                }
                for (_, core) in sel.body.compounds.iter_mut().rev() {
                    stack.push(TrigBindTask::Core(core));
                }
                stack.push(TrigBindTask::Core(&mut sel.body.select));
                if let Some(with) = &mut sel.with {
                    for cte in with.ctes.iter_mut().rev() {
                        stack.push(TrigBindTask::Select(&mut cte.query));
                    }
                }
            }
            TrigBindTask::Core(core) => match core {
                SelectCore::Select {
                    columns,
                    from,
                    where_clause,
                    group_by,
                    having,
                    windows,
                    ..
                } => {
                    let shadowed = from.as_ref().is_some_and(|fc| {
                        from_clause_has_visible_source_named(fc, frame.table_name())
                    });
                    let prefix_only = from.is_some();
                    for w in windows.iter_mut().rev() {
                        stack.push(TrigBindTask::Window {
                            window: &mut w.spec,
                            prefix_only: false,
                            shadowed,
                        });
                    }
                    if let Some(hv) = having {
                        stack.push(TrigBindTask::Expr {
                            expr: hv,
                            prefix_only,
                            shadowed,
                        });
                    }
                    for expr in group_by.iter_mut().rev() {
                        stack.push(TrigBindTask::Expr {
                            expr,
                            prefix_only,
                            shadowed,
                        });
                    }
                    if let Some(wh) = where_clause {
                        stack.push(TrigBindTask::Expr {
                            expr: wh,
                            prefix_only,
                            shadowed,
                        });
                    }
                    if let Some(from) = from {
                        stack.push(TrigBindTask::From {
                            from,
                            prefix_only: false,
                            shadowed,
                        });
                    }
                    name_and_expand_trigger_result_columns(columns, frame, prefix_only, shadowed);
                    for col in columns.iter_mut().rev() {
                        if let ResultColumn::Expr { expr, .. } = col {
                            stack.push(TrigBindTask::Expr {
                                expr,
                                prefix_only,
                                shadowed,
                            });
                        }
                    }
                }
                SelectCore::Values(rows) => {
                    for expr in rows.iter_mut().flatten().rev() {
                        stack.push(TrigBindTask::Expr {
                            expr,
                            prefix_only: false,
                            shadowed: false,
                        });
                    }
                }
            },
            TrigBindTask::From {
                from,
                prefix_only,
                shadowed,
            } => {
                for join in from.joins.iter_mut().rev() {
                    if let Some(JoinConstraint::On(expr)) = &mut join.constraint {
                        stack.push(TrigBindTask::Expr {
                            expr,
                            prefix_only,
                            shadowed,
                        });
                    }
                    stack.push(TrigBindTask::Source {
                        source: &mut join.table,
                        prefix_only,
                        shadowed,
                    });
                }
                stack.push(TrigBindTask::Source {
                    source: &mut from.source,
                    prefix_only,
                    shadowed,
                });
            }
            TrigBindTask::Source {
                source,
                prefix_only,
                shadowed,
            } => match source {
                TableOrSubquery::Table { .. } => {}
                TableOrSubquery::Subquery { query, .. } => {
                    stack.push(TrigBindTask::Select(query));
                }
                TableOrSubquery::TableFunction { args, .. } => {
                    for arg in args.iter_mut().rev() {
                        stack.push(TrigBindTask::Expr {
                            expr: arg,
                            prefix_only,
                            shadowed,
                        });
                    }
                }
                TableOrSubquery::ParenJoin(from) => stack.push(TrigBindTask::From {
                    from,
                    prefix_only,
                    shadowed,
                }),
            },
            TrigBindTask::Window {
                window,
                prefix_only,
                shadowed,
            } => {
                if let Some(frame_spec) = &mut window.frame {
                    if let Some(FrameBound::Preceding(e) | FrameBound::Following(e)) =
                        &mut frame_spec.end
                    {
                        stack.push(TrigBindTask::Expr {
                            expr: e,
                            prefix_only,
                            shadowed,
                        });
                    }
                    if let FrameBound::Preceding(e) | FrameBound::Following(e) =
                        &mut frame_spec.start
                    {
                        stack.push(TrigBindTask::Expr {
                            expr: e,
                            prefix_only,
                            shadowed,
                        });
                    }
                }
                for term in window.order_by.iter_mut().rev() {
                    stack.push(TrigBindTask::Expr {
                        expr: &mut term.expr,
                        prefix_only,
                        shadowed,
                    });
                }
                for expr in window.partition_by.iter_mut().rev() {
                    stack.push(TrigBindTask::Expr {
                        expr,
                        prefix_only,
                        shadowed,
                    });
                }
            }
            TrigBindTask::Expr {
                expr,
                prefix_only,
                shadowed,
            } => {
                wrap_trigger_operand_collations(expr, frame, prefix_only, shadowed);
                match expr {
                    Expr::Raise { message, .. } => {
                        if let Some(msg) = message {
                            stack.push(TrigBindTask::Expr {
                                expr: msg,
                                prefix_only: true,
                                shadowed,
                            });
                        }
                    }
                    Expr::BoundOuterValue { .. }
                    | Expr::Literal(_, _)
                    | Expr::Placeholder(_, _) => {}
                    Expr::Column(col_ref, span) => {
                        let table_prefix = col_ref.table.as_deref();
                        if !trigger_binder_may_bind_prefix(
                            table_prefix,
                            frame,
                            prefix_only,
                            shadowed,
                        ) {
                            continue;
                        }
                        let column_name = col_ref.column.clone();
                        if frame.references_pseudo_column(table_prefix, &column_name)
                            && let Some(value) = frame.lookup_value(table_prefix, &column_name)
                        {
                            let bound = trigger_bound_param(table_prefix, &column_name, &value)
                                .unwrap_or_else(|| materialized_expr(&value, *span));
                            *expr = if frame.names_rowid(&column_name) {
                                let span = bound.span();
                                Expr::Cast {
                                    expr: Box::new(bound),
                                    type_name: fsqlite_ast::TypeName {
                                        name: "INTEGER".to_owned(),
                                        arg1: None,
                                        arg2: None,
                                        source: None,
                                    },
                                    span,
                                }
                            } else {
                                bound
                            };
                        }
                    }
                    Expr::BinaryOp { left, right, .. }
                    | Expr::JsonAccess {
                        expr: left,
                        path: right,
                        ..
                    } => {
                        stack.push(TrigBindTask::Expr {
                            expr: right,
                            prefix_only,
                            shadowed,
                        });
                        stack.push(TrigBindTask::Expr {
                            expr: left,
                            prefix_only,
                            shadowed,
                        });
                    }
                    Expr::UnaryOp { expr: inner, .. }
                    | Expr::Cast { expr: inner, .. }
                    | Expr::Collate { expr: inner, .. }
                    | Expr::IsNull { expr: inner, .. } => {
                        stack.push(TrigBindTask::Expr {
                            expr: inner,
                            prefix_only,
                            shadowed,
                        });
                    }
                    Expr::Between {
                        expr: inner,
                        low,
                        high,
                        ..
                    } => {
                        stack.push(TrigBindTask::Expr {
                            expr: high,
                            prefix_only,
                            shadowed,
                        });
                        stack.push(TrigBindTask::Expr {
                            expr: low,
                            prefix_only,
                            shadowed,
                        });
                        stack.push(TrigBindTask::Expr {
                            expr: inner,
                            prefix_only,
                            shadowed,
                        });
                    }
                    Expr::In {
                        expr: inner, set, ..
                    } => {
                        match set {
                            InSet::List(values) => {
                                for v in values.iter_mut().rev() {
                                    stack.push(TrigBindTask::Expr {
                                        expr: v,
                                        prefix_only,
                                        shadowed,
                                    });
                                }
                            }
                            InSet::Subquery(query) => stack.push(TrigBindTask::Select(query)),
                            InSet::Table(_) => {}
                        }
                        stack.push(TrigBindTask::Expr {
                            expr: inner,
                            prefix_only,
                            shadowed,
                        });
                    }
                    Expr::Like {
                        expr: inner,
                        pattern,
                        escape,
                        ..
                    } => {
                        if let Some(esc) = escape {
                            stack.push(TrigBindTask::Expr {
                                expr: esc,
                                prefix_only,
                                shadowed,
                            });
                        }
                        stack.push(TrigBindTask::Expr {
                            expr: pattern,
                            prefix_only,
                            shadowed,
                        });
                        stack.push(TrigBindTask::Expr {
                            expr: inner,
                            prefix_only,
                            shadowed,
                        });
                    }
                    Expr::Case {
                        operand,
                        whens,
                        else_expr,
                        ..
                    } => {
                        if let Some(el) = else_expr {
                            stack.push(TrigBindTask::Expr {
                                expr: el,
                                prefix_only,
                                shadowed,
                            });
                        }
                        for (c, t) in whens.iter_mut().rev() {
                            stack.push(TrigBindTask::Expr {
                                expr: t,
                                prefix_only,
                                shadowed,
                            });
                            stack.push(TrigBindTask::Expr {
                                expr: c,
                                prefix_only,
                                shadowed,
                            });
                        }
                        if let Some(op) = operand {
                            stack.push(TrigBindTask::Expr {
                                expr: op,
                                prefix_only,
                                shadowed,
                            });
                        }
                    }
                    Expr::Subquery(query, _) | Expr::Exists { subquery: query, .. } => {
                        stack.push(TrigBindTask::Select(query));
                    }
                    Expr::FunctionCall {
                        args,
                        order_by,
                        filter,
                        over,
                        ..
                    } => {
                        if let Some(window) = over {
                            stack.push(TrigBindTask::Window {
                                window,
                                prefix_only: false,
                                shadowed,
                            });
                        }
                        if let Some(flt) = filter {
                            stack.push(TrigBindTask::Expr {
                                expr: flt,
                                prefix_only,
                                shadowed,
                            });
                        }
                        for term in order_by.iter_mut().rev() {
                            stack.push(TrigBindTask::Expr {
                                expr: &mut term.expr,
                                prefix_only,
                                shadowed,
                            });
                        }
                        if let FunctionArgs::List(arguments) = args {
                            for arg in arguments.iter_mut().rev() {
                                stack.push(TrigBindTask::Expr {
                                    expr: arg,
                                    prefix_only,
                                    shadowed,
                                });
                            }
                        }
                    }
                    Expr::RowValue(values, _) => {
                        for v in values.iter_mut().rev() {
                            stack.push(TrigBindTask::Expr {
                                expr: v,
                                prefix_only,
                                shadowed,
                            });
                        }
                    }
                }
            }
        }
    }
}

/// Iterative replacement for `validate_function_call_modifiers_in_select` and
/// `validate_function_call_modifiers_in_expr`.
pub(super) fn validate_function_call_modifiers_in_select_iter(
    select: &SelectStatement,
) -> Result<()> {
    validate_fn_modifiers_walk(FnModTask::Select(select))
}

pub(super) fn validate_function_call_modifiers_in_expr_iter(expr: &Expr) -> Result<()> {
    validate_fn_modifiers_walk(FnModTask::Expr(expr))
}

enum FnModTask<'a> {
    Select(&'a SelectStatement),
    Core(&'a SelectCore),
    CoreUsedWindows(&'a SelectCore),
    OrderUsedWindows(&'a Expr, &'a SelectCore),
    From(&'a FromClause),
    Source(&'a TableOrSubquery),
    Window(&'a WindowSpec),
    Expr(&'a Expr),
    CheckFnHeader {
        name: &'a str,
        args: &'a FunctionArgs,
        distinct: bool,
        order_by: &'a [OrderingTerm],
        filter: Option<&'a Expr>,
        over: Option<&'a WindowSpec>,
        span: Span,
    },
    Refuse(FrankenError),
}

fn validate_fn_modifiers_walk(root: FnModTask<'_>) -> Result<()> {
    let mut stack = vec![root];
    while let Some(task) = stack.pop() {
        match task {
            FnModTask::Select(sel) => {
                if let Some(limit) = &sel.limit {
                    if let Some(offset) = &limit.offset {
                        stack.push(FnModTask::Expr(offset));
                    }
                    stack.push(FnModTask::Expr(&limit.limit));
                }
                for term in sel.order_by.iter().rev() {
                    stack.push(FnModTask::OrderUsedWindows(&term.expr, &sel.body.select));
                    stack.push(FnModTask::Expr(&term.expr));
                }
                for (_, core) in sel.body.compounds.iter().rev() {
                    stack.push(FnModTask::CoreUsedWindows(core));
                    stack.push(FnModTask::Core(core));
                }
                stack.push(FnModTask::CoreUsedWindows(&sel.body.select));
                stack.push(FnModTask::Core(&sel.body.select));
                if let Some(with) = &sel.with {
                    for cte in with.ctes.iter().rev() {
                        stack.push(FnModTask::Select(&cte.query));
                    }
                }
            }
            FnModTask::CoreUsedWindows(core) => {
                validate_used_window_specs_in_core(core)?;
            }
            FnModTask::OrderUsedWindows(expr, core) => {
                validate_used_window_specs_in_expr_for_core(expr, core)?;
            }
            FnModTask::Core(core) => match core {
                SelectCore::Values(rows) => {
                    for expr in rows.iter().flatten().rev() {
                        stack.push(FnModTask::Expr(expr));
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
                        stack.push(FnModTask::Expr(h));
                    }
                    for expr in group_by.iter().rev() {
                        stack.push(FnModTask::Expr(expr));
                    }
                    if let Some(w) = where_clause.as_deref() {
                        stack.push(FnModTask::Expr(w));
                    }
                    if let Some(from) = from {
                        stack.push(FnModTask::From(from));
                    }
                    for col in columns.iter().rev() {
                        if let ResultColumn::Expr { expr, .. } = col {
                            stack.push(FnModTask::Expr(expr));
                        }
                    }
                }
            },
            FnModTask::From(from) => {
                for join in from.joins.iter().rev() {
                    if let Some(JoinConstraint::On(expr)) = &join.constraint {
                        stack.push(FnModTask::Expr(expr));
                    }
                    stack.push(FnModTask::Source(&join.table));
                }
                stack.push(FnModTask::Source(&from.source));
            }
            FnModTask::Source(source) => match source {
                TableOrSubquery::Table { .. } => {}
                TableOrSubquery::Subquery { query, .. } => stack.push(FnModTask::Select(query)),
                TableOrSubquery::TableFunction { args, .. } => {
                    for arg in args.iter().rev() {
                        stack.push(FnModTask::Expr(arg));
                    }
                }
                TableOrSubquery::ParenJoin(from) => stack.push(FnModTask::From(from)),
            },
            FnModTask::Window(window) => {
                push_window_spec_exprs(window, &mut stack, FnModTask::Expr);
            }
            FnModTask::CheckFnHeader {
                name,
                args,
                distinct,
                order_by,
                filter,
                over,
                span,
            } => {
                validate_function_call_header(name, args, distinct, order_by, filter, over, span)?;
            }
            FnModTask::Refuse(error) => return Err(error),
            FnModTask::Expr(expr) => match expr {
                Expr::BoundOuterValue { .. }
                | Expr::Literal(_, _)
                | Expr::Column(_, _)
                | Expr::Placeholder(_, _) => {}
                Expr::Raise { message, .. } => {
                    if let Some(m) = message.as_deref() {
                        stack.push(FnModTask::Expr(m));
                    }
                }
                Expr::BinaryOp { left, right, .. }
                | Expr::JsonAccess {
                    expr: left,
                    path: right,
                    ..
                } => {
                    stack.push(FnModTask::Expr(right));
                    stack.push(FnModTask::Expr(left));
                }
                Expr::UnaryOp { expr: inner, .. }
                | Expr::IsNull { expr: inner, .. }
                | Expr::Cast { expr: inner, .. }
                | Expr::Collate { expr: inner, .. } => {
                    stack.push(FnModTask::Expr(inner));
                }
                Expr::Between {
                    expr: inner,
                    low,
                    high,
                    ..
                } => {
                    stack.push(FnModTask::Expr(high));
                    stack.push(FnModTask::Expr(low));
                    stack.push(FnModTask::Expr(inner));
                }
                Expr::In {
                    expr: inner, set, ..
                } => {
                    if matches!(set, InSet::List(values) if values.is_empty()) {
                        validate_dead_empty_in_window_modifiers(inner)?;
                        continue;
                    }
                    match set {
                        InSet::List(exprs) => {
                            for e in exprs.iter().rev() {
                                stack.push(FnModTask::Expr(e));
                            }
                        }
                        InSet::Subquery(sub) => stack.push(FnModTask::Select(sub)),
                        InSet::Table(_) => {}
                    }
                    stack.push(FnModTask::Expr(inner));
                }
                Expr::Like {
                    expr: inner,
                    pattern,
                    escape,
                    op,
                    ..
                } => {
                    // SQLite resolves a call like(pattern, value, escape). A
                    // refused operator reads its pattern and stops; otherwise
                    // the last operand with an error gives the message.
                    if let Err(error) = validate_pattern_operator(*op, escape.is_some()) {
                        stack.push(FnModTask::Refuse(error));
                        stack.push(FnModTask::Expr(pattern));
                    } else {
                        stack.push(FnModTask::Expr(pattern));
                        stack.push(FnModTask::Expr(inner));
                        if let Some(esc) = escape.as_deref() {
                            stack.push(FnModTask::Expr(esc));
                        }
                    }
                }
                Expr::Case {
                    operand,
                    whens,
                    else_expr,
                    ..
                } => {
                    if let Some(el) = else_expr.as_deref() {
                        stack.push(FnModTask::Expr(el));
                    }
                    for (w, t) in whens.iter().rev() {
                        stack.push(FnModTask::Expr(t));
                        stack.push(FnModTask::Expr(w));
                    }
                    if let Some(op) = operand.as_deref() {
                        stack.push(FnModTask::Expr(op));
                    }
                }
                Expr::Subquery(sub, _) | Expr::Exists { subquery: sub, .. } => {
                    stack.push(FnModTask::Select(sub));
                }
                Expr::FunctionCall {
                    name,
                    args,
                    distinct,
                    order_by,
                    filter,
                    over,
                    span,
                } => {
                    // Preserve exact arg[0] -> header -> args[1..] -> order_by -> filter -> over order.
                    if let Some(window) = over {
                        stack.push(FnModTask::Window(window));
                    }
                    if let Some(flt) = filter.as_deref() {
                        stack.push(FnModTask::Expr(flt));
                    }
                    for term in order_by.iter().rev() {
                        stack.push(FnModTask::Expr(&term.expr));
                    }
                    if let FunctionArgs::List(list) = args {
                        for arg in list.iter().skip(1).rev() {
                            stack.push(FnModTask::Expr(arg));
                        }
                    }
                    stack.push(FnModTask::CheckFnHeader {
                        name,
                        args,
                        distinct: *distinct,
                        order_by,
                        filter: filter.as_deref(),
                        over: over.as_ref(),
                        span: *span,
                    });
                    if let FunctionArgs::List(list) = args
                        && let Some(first) = list.first()
                    {
                        stack.push(FnModTask::Expr(first));
                    }
                }
                Expr::RowValue(values, _) => {
                    for v in values.iter().rev() {
                        stack.push(FnModTask::Expr(v));
                    }
                }
            },
        }
    }
    Ok(())
}

