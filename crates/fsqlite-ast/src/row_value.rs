//! Row-value (vector) comparisons, lowered to scalar ones (bd-s7gqh).
//!
//! SQLite compares row values element by element (`codeVectorCompare` in
//! expr.c). The code generator compares single values only, so every
//! comparison whose operands are row values is rewritten first:
//!
//! - `(a, b) = (c, d)` to `a = c AND b = d`;
//! - `(a, b) <> (c, d)` to `a <> c OR b <> d`;
//! - `IS` and `IS NOT` the same way, with `IS` / `IS NOT` per element;
//! - `<`, `<=`, `>` and `>=` lexicographically: `a < c OR (a = c AND b <= d)`;
//! - `BETWEEN` to two such comparisons;
//! - a simple `CASE v WHEN w THEN ...` whose operand and WHENs are row values
//!   of one size to `CASE WHEN v = w THEN ...`, each WHEN compared element by
//!   element as stock's `codeVectorCompare` compares it (bd-65jog).
//!
//! A row-value subquery `(SELECT x, y ...)` becomes one scalar subquery per
//! column, each reading the same first row. The rewrite reaches every
//! expression of a statement, nested subqueries included.
//!
//! [`check_statement_row_values`] applies SQLite's two rules for misuse, which
//! both report `row value misused`:
//! - the operands of a comparison, `BETWEEN` or simple `CASE` must have the
//!   same size (`sqlite3ExprVectorSize`: a row value's length, a subquery's
//!   column count, else 1). Name resolution checks this before it resolves
//!   any column (resolve.c);
//! - a row value may not stand where one value is expected: an arithmetic or
//!   logical operand, a function argument, a result column, `ORDER BY`, a
//!   `SET` value for one column, a `VALUES` item, an element of another row
//!   value, and so on.
//!
//! An UPDATE, a DELETE, a one-row INSERT, a RETURNING list and an upsert
//! resolve their own expressions before the `*` of a subquery among them is
//! expanded, so the first rule sizes such a subquery by its text there, a `*`
//! counting as one column (bd-sxsf7).
//!
//! One position takes more: stock's WHERE analysis (`exprAnalyze` in where.c)
//! splits a top-level AND conjunct `X = Y` or `X IS Y` of a WHERE or ON clause,
//! whose operands are row values of one size and not both subqueries, into
//! one term per element, splits those terms again, and never codes the
//! original. An element of such a comparison may itself be a row value:
//! `((a, b), c) = ((1, 2), 3)` is accepted there and misuse everywhere else.
//!
//! Some row values are left as they are, for the paths that handle them: the
//! left side of `IN` and the list rows beside it, `SET (a, b) = (...)`, and a
//! comparison or simple `CASE` with a subquery whose width is not known from
//! its text (`SELECT *`, a compound, `VALUES`). The connection's subquery
//! rewrite runs an uncorrelated subquery operand once first and compares the
//! row value of its first row (bd-sxsf7, bd-liseu).

use std::fmt;

use crate::{
    Assignment, AssignmentTarget, BinaryOp, DeleteStatement, Expr, FrameBound, FromClause,
    FunctionArgs, InSet, InsertSource, InsertStatement, JoinConstraint, LimitClause, Literal,
    OrderingTerm, ResultColumn, SelectCore, SelectStatement, Span, Statement, TableOrSubquery,
    UnaryOp, UpdateStatement, UpsertAction, UpsertClause, WindowSpec, WithClause,
};

/// SQLite's `row value misused`: a row value of the wrong size, or in a place
/// that takes one value.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RowValueMisused;

impl fmt::Display for RowValueMisused {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("row value misused")
    }
}

impl std::error::Error for RowValueMisused {}

/// Whether `statement` needs the rewrite, checked against SQLite's misuse rules.
///
/// Only SELECT, INSERT, UPDATE, DELETE and EXPLAIN of one of them are looked
/// at; any other statement is `Ok(false)`.
///
/// # Errors
///
/// [`RowValueMisused`] for a row value of the wrong size or in a place that
/// takes one value.
pub fn check_statement_row_values(statement: &Statement) -> Result<bool, RowValueMisused> {
    match statement {
        Statement::Select(select) => check_select(select),
        Statement::Insert(insert) => check_insert(insert),
        Statement::Update(update) => check_update(update),
        Statement::Delete(delete) => check_delete(delete),
        Statement::Explain { stmt, .. } => check_statement_row_values(stmt),
        _ => Ok(false),
    }
}

/// Rewrite every row-value comparison of `statement` in place, for a
/// statement [`check_statement_row_values`] accepted.
///
/// An order comparison and `BETWEEN` repeat operands (`a < c OR (a = c AND
/// ...)`), so a caller numbers anonymous and named placeholders first: a
/// repeated `?` would otherwise take a new number.
pub fn lower_row_values_in_statement(statement: &mut Statement) {
    lower_statement(statement, Lowering::Comparisons);
}

/// Split each WHERE and ON term of `statement` that compares nested row values
/// into its element terms, as stock's WHERE analysis does.
///
/// `statement` is one [`check_statement_row_values`] accepted. Every other
/// comparison stays.
///
/// In `((SELECT x, y FROM s), 1) = ((a, n), 1)` the subquery is a row value
/// only once the term is split: `(SELECT x, y FROM s) = (a, n) AND 1 = 1`. The
/// connection runs a row-value subquery operand before it lowers the
/// comparisons, and would size this one as a single value.
pub fn split_nested_row_value_terms(statement: &mut Statement) {
    lower_statement(statement, Lowering::NestedTerms);
}

/// Check `expr`, which stands where one value is expected, and rewrite its
/// row-value comparisons.
///
/// # Errors
///
/// [`RowValueMisused`], as [`check_statement_row_values`] reports it. `expr`
/// is left unchanged then.
pub fn check_and_lower_row_values_in_expr(expr: &mut Expr) -> Result<(), RowValueMisused> {
    if check_scalar(expr)? {
        lower_expr(expr, Lowering::Comparisons);
    }
    Ok(())
}

/// [`check_and_lower_row_values_in_expr`] for an expression that stock
/// resolves before it expands the `*` of a subquery in it, a trigger's WHEN
/// (bd-sxsf7).
///
/// A comparison or `BETWEEN` there sizes such a subquery operand by its text,
/// a `*` counting as one column.
///
/// # Errors
///
/// [`RowValueMisused`], as [`check_and_lower_row_values_in_expr`] reports
/// it, and for a subquery operand whose written size differs from the other
/// operand's. `expr` is left unchanged then.
pub fn check_and_lower_unexpanded_row_values_in_expr(
    expr: &mut Expr,
) -> Result<(), RowValueMisused> {
    check_written_sizes(expr)?;
    check_and_lower_row_values_in_expr(expr)
}

/// Rewrite every row-value comparison of `expr` without checking for misuse:
/// a comparison of operands whose sizes differ is left as it is.
pub fn lower_row_values_in_expr(expr: &mut Expr) {
    lower_expr(expr, Lowering::Comparisons);
}

/// [`lower_row_values_in_expr`] over every expression of `select`.
pub fn lower_row_values_in_select(select: &mut SelectStatement) {
    lower_select(select, Lowering::Comparisons);
}

const fn is_comparison(op: BinaryOp) -> bool {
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

/// The column count of a subquery used as a row value, when its text gives
/// it: one SELECT core whose result columns are all expressions. `None` for a
/// compound, `VALUES` or a `*` result column.
fn subquery_width(select: &SelectStatement) -> Option<usize> {
    if !select.body.compounds.is_empty() {
        return None;
    }
    let SelectCore::Select { columns, .. } = &select.body.select else {
        return None;
    };
    columns
        .iter()
        .all(|column| matches!(column, ResultColumn::Expr { .. }))
        .then_some(columns.len())
}

/// `sqlite3ExprVectorSize`: a row value's length, a subquery's column count
/// (`None` when its text does not give it), else 1.
fn vector_size(expr: &Expr) -> Option<usize> {
    match expr {
        Expr::RowValue(items, _) => Some(items.len()),
        Expr::Subquery(select, _) => subquery_width(select),
        _ => Some(1),
    }
}

/// Whether the sizes of these operands, all known, are one equal size above
/// 1, so they compare as row values.
fn equal_vector_sizes(sizes: &[Option<usize>]) -> Option<bool> {
    let first = sizes.first().copied().flatten()?;
    for size in sizes {
        if (*size)? != first {
            return None;
        }
    }
    Some(first > 1)
}

/// Whether a simple CASE with this operand and these WHENs compares row
/// values: the operand's size is known and above 1, and every WHEN has it.
fn case_operand_lowers(operand: &Expr, whens: &[(Expr, Expr)]) -> bool {
    let Some(size) = vector_size(operand) else {
        return false;
    };
    size > 1
        && whens
            .iter()
            .all(|(when, _)| vector_size(when) == Some(size))
}

/// Whether stock's WHERE analysis splits `left OP right`, for OP `=` or `IS`,
/// into one term per element: both sizes known, equal and above 1, and not
/// both subqueries (`exprAnalyze`, where.c).
fn splits_into_terms(left: &Expr, right: &Expr) -> bool {
    equal_vector_sizes(&[vector_size(left), vector_size(right)]) == Some(true)
        && !(matches!(left, Expr::Subquery(..)) && matches!(right, Expr::Subquery(..)))
}

/// A subquery's column count before its `*` is expanded: the result list of
/// its last SELECT as written (`x.pSelect->pEList->nExpr`; a compound's
/// `x.pSelect` is its rightmost SELECT), a `*` or `table.*` counting as one.
fn written_subquery_width(select: &SelectStatement) -> usize {
    let last = select
        .body
        .compounds
        .last()
        .map_or(&select.body.select, |(_, core)| core);
    match last {
        SelectCore::Select { columns, .. } => columns.len(),
        SelectCore::Values(values) => values.rows().last().map_or(0, Vec::len),
    }
}

/// `sqlite3ExprVectorSize` before any `*` is expanded: the size stock tests an
/// operand by in the positions [`check_written_sizes`] names.
#[must_use]
pub fn written_vector_size(expr: &Expr) -> usize {
    match expr {
        Expr::RowValue(items, _) => items.len(),
        Expr::Subquery(select, _) => written_subquery_width(select),
        _ => 1,
    }
}

// ---------------------------------------------------------------------------
// Check: SQLite's misuse rules, and whether anything needs the rewrite.
// ---------------------------------------------------------------------------

type Check = Result<bool, RowValueMisused>;

/// Sizes that are both known must agree.
fn sizes_agree(left: Option<usize>, right: Option<usize>) -> Result<(), RowValueMisused> {
    match (left, right) {
        (Some(left), Some(right)) if left != right => Err(RowValueMisused),
        _ => Ok(()),
    }
}

/// `expr` stands where one value is expected.
fn check_scalar(expr: &Expr) -> Check {
    match expr {
        Expr::RowValue(..) => Err(RowValueMisused),
        Expr::BinaryOp {
            left, op, right, ..
        } if is_comparison(*op) => {
            sizes_agree(vector_size(left), vector_size(right))?;
            let row_values = equal_vector_sizes(&[vector_size(left), vector_size(right)]);
            let operands = if row_values == Some(false) {
                check_scalar(left)? | check_scalar(right)?
            } else {
                check_vector(left)? | check_vector(right)?
            };
            Ok(operands || row_values == Some(true))
        }
        Expr::BinaryOp { left, right, .. } => Ok(check_scalar(left)? | check_scalar(right)?),
        Expr::Between {
            expr, low, high, ..
        } => {
            let sizes = [vector_size(expr), vector_size(low), vector_size(high)];
            sizes_agree(sizes[0], sizes[1])?;
            sizes_agree(sizes[0], sizes[2])?;
            let row_values = equal_vector_sizes(&sizes);
            let operands = if row_values == Some(false) {
                check_scalar(expr)? | check_scalar(low)? | check_scalar(high)?
            } else {
                check_vector(expr)? | check_vector(low)? | check_vector(high)?
            };
            Ok(operands || row_values == Some(true))
        }
        Expr::In { expr, set, .. } => {
            let vector_operand = matches!(expr.as_ref(), Expr::RowValue(..) | Expr::Subquery(..));
            let mut changed = check_vector(expr)?;
            match set {
                InSet::List(items) => {
                    for item in items {
                        changed |= if vector_operand {
                            check_vector(item)?
                        } else {
                            check_scalar(item)?
                        };
                    }
                }
                InSet::Subquery(select) => changed |= check_select(select)?,
                InSet::Table(_) => {}
            }
            Ok(changed)
        }
        Expr::Case {
            operand,
            whens,
            else_expr,
            ..
        } => {
            let mut changed = false;
            if let Some(operand) = operand {
                let operand_size = vector_size(operand);
                for (when, _) in whens {
                    sizes_agree(operand_size, vector_size(when))?;
                }
                // A row-value operand whose WHENs all have its size is
                // rewritten to a searched CASE (bd-65jog).
                changed |= case_operand_lowers(operand, whens);
                let scalar_operand = operand_size == Some(1);
                changed |= if scalar_operand {
                    check_scalar(operand)?
                } else {
                    check_vector(operand)?
                };
                for (when, _) in whens {
                    changed |= if scalar_operand {
                        check_scalar(when)?
                    } else {
                        check_vector(when)?
                    };
                }
            } else {
                for (when, _) in whens {
                    changed |= check_scalar(when)?;
                }
            }
            for (_, then) in whens {
                changed |= check_scalar(then)?;
            }
            if let Some(else_expr) = else_expr {
                changed |= check_scalar(else_expr)?;
            }
            Ok(changed)
        }
        Expr::UnaryOp { expr, .. }
        | Expr::IsNull { expr, .. }
        | Expr::Cast { expr, .. }
        | Expr::Collate { expr, .. } => check_scalar(expr),
        Expr::Like {
            expr,
            pattern,
            escape,
            ..
        } => {
            let mut changed = check_scalar(expr)? | check_scalar(pattern)?;
            if let Some(escape) = escape {
                changed |= check_scalar(escape)?;
            }
            Ok(changed)
        }
        Expr::JsonAccess { expr, path, .. } => Ok(check_scalar(expr)? | check_scalar(path)?),
        Expr::FunctionCall {
            args,
            order_by,
            filter,
            over,
            ..
        } => {
            let mut changed = false;
            if let FunctionArgs::List(args) = args {
                for arg in args {
                    changed |= check_scalar(arg)?;
                }
            }
            changed |= check_ordering(order_by)?;
            if let Some(filter) = filter {
                changed |= check_scalar(filter)?;
            }
            if let Some(window) = over {
                changed |= check_window(window)?;
            }
            Ok(changed)
        }
        Expr::Exists { subquery, .. } | Expr::Subquery(subquery, _) => check_select(subquery),
        Expr::Raise { message, .. } => message.as_deref().map_or(Ok(false), check_scalar),
        Expr::Literal(..)
        | Expr::BoundOuterValue { .. }
        | Expr::Column(..)
        | Expr::Placeholder(..) => Ok(false),
    }
}

/// bd-sxsf7: `expr` is one stock resolves before it expands the `*` of a
/// subquery in it.
///
/// Stock's resolver tests the operand sizes of a comparison
/// or `BETWEEN` when it reaches the node, before it reaches the subquery
/// below (resolveExprStep). A SELECT statement expands every `*` first,
/// nested ones included (sqlite3SelectPrep), and so does a subquery the
/// resolver reaches (resolveSelectStep). An UPDATE, a DELETE, a one-row
/// INSERT, a RETURNING list, an upsert and a trigger's WHEN resolve their
/// own expressions directly, so a subquery operand there has the size its
/// text gives ([`written_vector_size`]): `(a, b) = (SELECT * FROM t)` is
/// misuse whatever `t`'s width. A simple `CASE` and `IN` are not tested
/// there, and nothing below a subquery is.
///
/// # Errors
///
/// [`RowValueMisused`] for operands whose written sizes differ.
pub fn check_written_sizes(expr: &Expr) -> Result<(), RowValueMisused> {
    match expr {
        Expr::BinaryOp {
            left, op, right, ..
        } => {
            if is_comparison(*op) && written_vector_size(left) != written_vector_size(right) {
                return Err(RowValueMisused);
            }
            check_written_sizes(left)?;
            check_written_sizes(right)
        }
        Expr::Between {
            expr, low, high, ..
        } => {
            let size = written_vector_size(expr);
            if written_vector_size(low) != size || written_vector_size(high) != size {
                return Err(RowValueMisused);
            }
            check_written_sizes(expr)?;
            check_written_sizes(low)?;
            check_written_sizes(high)
        }
        Expr::In { expr, set, .. } => {
            check_written_sizes(expr)?;
            if let InSet::List(items) = set {
                items.iter().try_for_each(check_written_sizes)?;
            }
            Ok(())
        }
        Expr::Case {
            operand,
            whens,
            else_expr,
            ..
        } => {
            if let Some(operand) = operand {
                check_written_sizes(operand)?;
            }
            for (when, then) in whens {
                check_written_sizes(when)?;
                check_written_sizes(then)?;
            }
            else_expr.as_deref().map_or(Ok(()), check_written_sizes)
        }
        Expr::UnaryOp { expr, .. }
        | Expr::IsNull { expr, .. }
        | Expr::Cast { expr, .. }
        | Expr::Collate { expr, .. } => check_written_sizes(expr),
        Expr::Like {
            expr,
            pattern,
            escape,
            ..
        } => {
            check_written_sizes(expr)?;
            check_written_sizes(pattern)?;
            escape.as_deref().map_or(Ok(()), check_written_sizes)
        }
        Expr::JsonAccess { expr, path, .. } => {
            check_written_sizes(expr)?;
            check_written_sizes(path)
        }
        Expr::FunctionCall {
            args,
            order_by,
            filter,
            ..
        } => {
            if let FunctionArgs::List(args) = args {
                args.iter().try_for_each(check_written_sizes)?;
            }
            for term in order_by {
                check_written_sizes(&term.expr)?;
            }
            filter.as_deref().map_or(Ok(()), check_written_sizes)
        }
        Expr::RowValue(items, _) => items.iter().try_for_each(check_written_sizes),
        Expr::Raise { message, .. } => message.as_deref().map_or(Ok(()), check_written_sizes),
        Expr::Exists { .. }
        | Expr::Subquery(..)
        | Expr::Literal(..)
        | Expr::BoundOuterValue { .. }
        | Expr::Column(..)
        | Expr::Placeholder(..) => Ok(()),
    }
}

/// [`check_written_sizes`] over a RETURNING list.
fn check_written_result_columns(columns: &[ResultColumn]) -> Result<(), RowValueMisused> {
    for column in columns {
        if let ResultColumn::Expr { expr, .. } = column {
            check_written_sizes(expr)?;
        }
    }
    Ok(())
}

/// `expr` is a WHERE or ON clause. Each top-level AND conjunct that stock's
/// WHERE analysis splits (see [`splits_into_terms`]) is checked as its element
/// terms, each one again as a conjunct, so an element may be a row value; any
/// other conjunct stands where one value is expected.
fn check_where(expr: &Expr) -> Check {
    match expr {
        Expr::BinaryOp {
            left,
            op: BinaryOp::And,
            right,
            ..
        } => Ok(check_where(left)? | check_where(right)?),
        Expr::BinaryOp {
            left,
            op: op @ (BinaryOp::Eq | BinaryOp::Is),
            right,
            span,
        } if splits_into_terms(left, right) => {
            let (Some(lefts), Some(rights)) = (vector_elements(left), vector_elements(right))
            else {
                return check_scalar(expr);
            };
            for (left, right) in lefts.into_iter().zip(rights) {
                check_where(&binary(left, *op, right, *span))?;
            }
            // The comparison itself is rewritten.
            Ok(true)
        }
        other => check_scalar(other),
    }
}

/// `expr` is a HAVING clause over the GROUP BY terms `group_by` (bd-gjor8).
/// Stock's havingToWhere moves each top-level AND conjunct that reads only
/// GROUP BY terms (no aggregate, no other column) into WHERE, where its
/// row-value comparisons split as a WHERE term's do (see [`check_where`]);
/// every other conjunct stands where one value is expected.
fn check_having(expr: &Expr, group_by: &[Expr]) -> Check {
    match expr {
        Expr::BinaryOp {
            left,
            op: BinaryOp::And,
            right,
            ..
        } => Ok(check_having(left, group_by)? | check_having(right, group_by)?),
        conjunct if reads_only_group_by_terms(conjunct, group_by) => check_where(conjunct),
        other => check_scalar(other),
    }
}

/// Whether `expr` is built from GROUP BY terms and constants only, as stock's
/// sqlite3ExprIsConstantOrGroupBy reads it; an aggregate, a subquery and any
/// other column are not. This crate has no function registry, so an
/// aggregate is a call with aggregate syntax (`*`, DISTINCT, ORDER BY,
/// FILTER, OVER) or one of the built-in aggregates.
fn reads_only_group_by_terms(expr: &Expr, group_by: &[Expr]) -> bool {
    if group_by.iter().any(|term| term == expr) {
        return true;
    }
    match expr {
        Expr::Literal(..) | Expr::Placeholder(..) => true,
        Expr::FunctionCall {
            name,
            args: FunctionArgs::List(args),
            distinct: false,
            order_by,
            filter: None,
            over: None,
            ..
        } if order_by.is_empty() && !is_builtin_aggregate(name, args.len()) => args
            .iter()
            .all(|arg| reads_only_group_by_terms(arg, group_by)),
        Expr::BinaryOp { left, right, .. } => {
            reads_only_group_by_terms(left, group_by) && reads_only_group_by_terms(right, group_by)
        }
        Expr::UnaryOp { expr, .. }
        | Expr::Cast { expr, .. }
        | Expr::Collate { expr, .. }
        | Expr::IsNull { expr, .. } => reads_only_group_by_terms(expr, group_by),
        Expr::Between {
            expr, low, high, ..
        } => [expr, low, high]
            .into_iter()
            .all(|operand| reads_only_group_by_terms(operand, group_by)),
        Expr::RowValue(items, _) => items
            .iter()
            .all(|item| reads_only_group_by_terms(item, group_by)),
        _ => false,
    }
}

/// SQLite's built-in aggregate functions; `min` and `max` are aggregates
/// with one argument and scalars with more.
fn is_builtin_aggregate(name: &str, arg_count: usize) -> bool {
    const AGGREGATES: &[&str] = &[
        "avg",
        "count",
        "decimal_sum",
        "group_concat",
        "json_group_array",
        "json_group_object",
        "jsonb_group_array",
        "jsonb_group_object",
        "median",
        "percentile",
        "percentile_cont",
        "percentile_disc",
        "string_agg",
        "sum",
        "total",
    ];
    AGGREGATES
        .iter()
        .any(|aggregate| name.eq_ignore_ascii_case(aggregate))
        || (arg_count == 1
            && (name.eq_ignore_ascii_case("min") || name.eq_ignore_ascii_case("max")))
}

/// `expr` may be a row value: each element of one takes one value.
fn check_vector(expr: &Expr) -> Check {
    match expr {
        Expr::RowValue(items, _) => {
            let mut changed = false;
            for item in items {
                changed |= check_scalar(item)?;
            }
            Ok(changed)
        }
        Expr::Subquery(select, _) => check_select(select),
        other => check_scalar(other),
    }
}

fn check_ordering(terms: &[OrderingTerm]) -> Check {
    let mut changed = false;
    for term in terms {
        changed |= check_scalar(&term.expr)?;
    }
    Ok(changed)
}

fn check_limit(limit: Option<&LimitClause>) -> Check {
    let Some(limit) = limit else {
        return Ok(false);
    };
    let mut changed = check_scalar(&limit.limit)?;
    if let Some(offset) = &limit.offset {
        changed |= check_scalar(offset)?;
    }
    Ok(changed)
}

fn check_window(window: &WindowSpec) -> Check {
    let mut changed = false;
    for expr in &window.partition_by {
        changed |= check_scalar(expr)?;
    }
    changed |= check_ordering(&window.order_by)?;
    if let Some(frame) = &window.frame {
        for bound in std::iter::once(&frame.start).chain(frame.end.as_ref()) {
            if let FrameBound::Preceding(expr) | FrameBound::Following(expr) = bound {
                changed |= check_scalar(expr)?;
            }
        }
    }
    Ok(changed)
}

fn check_with(with: Option<&WithClause>) -> Check {
    let mut changed = false;
    for cte in with.into_iter().flat_map(|with| &with.ctes) {
        changed |= check_select(&cte.query)?;
    }
    Ok(changed)
}

fn check_result_columns(columns: &[ResultColumn]) -> Check {
    let mut changed = false;
    for column in columns {
        if let ResultColumn::Expr { expr, .. } = column {
            changed |= check_scalar(expr)?;
        }
    }
    Ok(changed)
}

fn check_source(source: &TableOrSubquery) -> Check {
    match source {
        TableOrSubquery::Table { .. } => Ok(false),
        TableOrSubquery::Subquery { query, .. } => check_select(query),
        TableOrSubquery::TableFunction { args, .. } => {
            let mut changed = false;
            for arg in args {
                changed |= check_scalar(arg)?;
            }
            Ok(changed)
        }
        TableOrSubquery::ParenJoin(from) => check_from(from),
    }
}

fn check_from(from: &FromClause) -> Check {
    let mut changed = check_source(&from.source)?;
    for join in &from.joins {
        changed |= check_source(&join.table)?;
        if let Some(JoinConstraint::On(expr)) = &join.constraint {
            changed |= check_where(expr)?;
        }
    }
    Ok(changed)
}

fn check_core(core: &SelectCore) -> Check {
    let mut changed = false;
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
            changed |= check_result_columns(columns)?;
            if let Some(from) = from {
                changed |= check_from(from)?;
            }
            if let Some(expr) = where_clause {
                changed |= check_where(expr)?;
            }
            for expr in group_by {
                changed |= check_scalar(expr)?;
            }
            if let Some(expr) = having {
                changed |= check_having(expr, group_by)?;
            }
            for window in windows {
                changed |= check_window(&window.spec)?;
            }
        }
        SelectCore::Values(values) => {
            for expr in values.rows().iter().flatten() {
                changed |= check_scalar(expr)?;
            }
        }
    }
    Ok(changed)
}

fn check_select(select: &SelectStatement) -> Check {
    let mut changed = check_with(select.with.as_ref())?;
    changed |= check_core(&select.body.select)?;
    for (_, core) in &select.body.compounds {
        changed |= check_core(core)?;
    }
    changed |= check_ordering(&select.order_by)?;
    Ok(changed | check_limit(select.limit.as_ref())?)
}

fn check_assignments(assignments: &[Assignment]) -> Check {
    let mut changed = false;
    for assignment in assignments {
        changed |= match &assignment.target {
            AssignmentTarget::Column(_) => check_scalar(&assignment.value)?,
            // `SET (a, b) = (x, y)` takes a row value; a size mismatch is
            // the assignment's own error.
            AssignmentTarget::ColumnList(_) => check_vector(&assignment.value)?,
        };
    }
    Ok(changed)
}

fn check_upsert(upsert: &UpsertClause) -> Check {
    let mut changed = false;
    if let Some(target) = &upsert.target {
        for column in &target.columns {
            check_written_sizes(&column.expr)?;
            changed |= check_scalar(&column.expr)?;
        }
        if let Some(expr) = &target.where_clause {
            check_written_sizes(expr)?;
            changed |= check_scalar(expr)?;
        }
    }
    if let UpsertAction::Update {
        assignments,
        where_clause,
    } = &upsert.action
    {
        for assignment in assignments {
            check_written_sizes(&assignment.value)?;
        }
        changed |= check_assignments(assignments)?;
        if let Some(expr) = where_clause {
            check_written_sizes(expr)?;
            changed |= check_scalar(expr)?;
        }
    }
    Ok(changed)
}

fn check_insert(insert: &InsertStatement) -> Check {
    let mut changed = check_with(insert.with.as_ref())?;
    match &insert.source {
        InsertSource::Values(rows) => {
            // Rows after the first make the VALUES a SELECT, which expands
            // its `*` first (bd-sxsf7).
            if let [row] = rows.as_slice() {
                row.iter().try_for_each(check_written_sizes)?;
            }
            for expr in rows.iter().flatten() {
                changed |= check_scalar(expr)?;
            }
        }
        InsertSource::Select(select) => changed |= check_select(select)?,
        InsertSource::DefaultValues => {}
    }
    for upsert in &insert.upsert {
        changed |= check_upsert(upsert)?;
    }
    check_written_result_columns(&insert.returning)?;
    Ok(changed | check_result_columns(&insert.returning)?)
}

fn check_update(update: &UpdateStatement) -> Check {
    let mut changed = check_with(update.with.as_ref())?;
    // bd-sxsf7: an UPDATE ... FROM codes its SET values and WHERE in a SELECT
    // (sqlite3Update's nChangeFrom), and an ORDER BY or LIMIT moves the WHERE
    // into one (sqlite3LimitWhere); a SELECT expands its `*` first.
    if update.from.is_none() {
        for assignment in &update.assignments {
            check_written_sizes(&assignment.value)?;
        }
        if update.order_by.is_empty()
            && update.limit.is_none()
            && let Some(expr) = &update.where_clause
        {
            check_written_sizes(expr)?;
        }
    }
    check_written_result_columns(&update.returning)?;
    changed |= check_assignments(&update.assignments)?;
    if let Some(from) = &update.from {
        changed |= check_from(from)?;
    }
    if let Some(expr) = &update.where_clause {
        changed |= check_where(expr)?;
    }
    changed |= check_result_columns(&update.returning)?;
    changed |= check_ordering(&update.order_by)?;
    Ok(changed | check_limit(update.limit.as_ref())?)
}

fn check_delete(delete: &DeleteStatement) -> Check {
    let mut changed = check_with(delete.with.as_ref())?;
    // bd-sxsf7: as in an UPDATE without FROM.
    if delete.order_by.is_empty()
        && delete.limit.is_none()
        && let Some(expr) = &delete.where_clause
    {
        check_written_sizes(expr)?;
    }
    check_written_result_columns(&delete.returning)?;
    if let Some(expr) = &delete.where_clause {
        changed |= check_where(expr)?;
    }
    changed |= check_result_columns(&delete.returning)?;
    changed |= check_ordering(&delete.order_by)?;
    Ok(changed | check_limit(delete.limit.as_ref())?)
}

// ---------------------------------------------------------------------------
// Lower: rewrite each row-value comparison whose operand sizes agree.
// ---------------------------------------------------------------------------

/// `select` cut down to its `index`-th result column. FROM, WHERE, ORDER BY
/// and LIMIT stay, so every column is read from the same first row and an
/// outer reference still correlates.
///
/// An ORDER BY or GROUP BY term that names a result column is replaced
/// first, while the whole list is still there (bd-gqh0s): the cut list holds
/// one column, so `ORDER BY 2` would be out of range and `ORDER BY alias`
/// would name a column the projection no longer has, or read as a table
/// column. See [`result_reference_copy`].
fn project_subquery_column(select: &SelectStatement, index: usize) -> SelectStatement {
    let mut projected = select.clone();
    let SelectStatement { body, order_by, .. } = &mut projected;
    if let SelectCore::Select {
        columns, group_by, ..
    } = &mut body.select
    {
        for term in order_by.iter_mut() {
            if let Some(copy) = result_reference_copy(columns, &term.expr, true) {
                term.expr = copy;
            }
        }
        for term in group_by.iter_mut() {
            if let Some(copy) = result_reference_copy(columns, term, false) {
                *term = copy;
            }
        }
        let mut column = columns.swap_remove(index);
        // Every ORDER BY term that named an alias is a copy now. A copy that
        // is a bare name equal to this column's alias was a source column
        // where stock resolved it, and would read as the alias here; the
        // projection's own alias is never needed for a top-level ORDER BY
        // term after the rewrite, and elsewhere a source column comes first.
        if let ResultColumn::Expr { alias, .. } = &mut column
            && alias.as_deref().is_some_and(|name| {
                order_by
                    .iter()
                    .any(|term| bare_name_is(strip_collate(&term.expr), name))
            })
        {
            *alias = None;
        }
        *columns = vec![column];
    }
    projected
}

/// `expr` below its COLLATE wrappers (`sqlite3ExprSkipCollate`).
fn strip_collate(mut expr: &Expr) -> &Expr {
    while let Expr::Collate { expr: inner, .. } = expr {
        expr = inner;
    }
    expr
}

/// Whether `expr` is an unqualified column name equal to `name`, ASCII case
/// ignored (`sqlite3_stricmp`).
fn bare_name_is(expr: &Expr, name: &str) -> bool {
    matches!(
        expr,
        Expr::Column(column, _)
            if column.schema.is_none()
                && column.table.is_none()
                && column.column.eq_ignore_ascii_case(name)
    )
}

/// `sqlite3ExprIsInteger` as stock's `resolveOrderGroupBy` calls it on a
/// term below its COLLATE wrappers: unary `+` / `-` over an integer literal
/// that fits a 32-bit int.
fn ordinal_value(expr: &Expr) -> Option<i64> {
    match expr {
        Expr::Literal(Literal::Integer(value), _) => {
            (0..=i64::from(i32::MAX)).contains(value).then_some(*value)
        }
        Expr::UnaryOp {
            op: UnaryOp::Plus,
            expr,
            ..
        } => ordinal_value(expr),
        Expr::UnaryOp {
            op: UnaryOp::Negate,
            expr,
            ..
        } => ordinal_value(expr).map(|value| -value),
        _ => None,
    }
}

/// Whether `expr`, standing as an ORDER BY or GROUP BY term, could read as
/// an ordinal: below its COLLATE wrappers, unary `+` / `-` over any integer
/// literal, or an `AND` with such a zero operand, which stock's parser folds
/// to `0`. Wider than [`ordinal_value`] on purpose: every such expression is
/// a constant, and the answer only decides where a constant stands in for
/// one.
fn reads_as_ordinal(expr: &Expr) -> bool {
    match expr {
        Expr::Collate { expr, .. }
        | Expr::UnaryOp {
            op: UnaryOp::Plus | UnaryOp::Negate,
            expr,
            ..
        } => reads_as_ordinal(expr),
        Expr::Literal(Literal::Integer(_), _) => true,
        Expr::BinaryOp {
            left,
            op: BinaryOp::And,
            right,
            ..
        } => folds_to_zero(left) || folds_to_zero(right),
        _ => false,
    }
}

/// Whether stock's parser folds `expr` to the integer `0`: the literal, or an
/// `AND` with such an operand (`sqlite3ExprAnd`).
fn folds_to_zero(expr: &Expr) -> bool {
    match expr {
        Expr::Literal(Literal::Integer(0), _) => true,
        Expr::BinaryOp {
            left,
            op: BinaryOp::And,
            right,
            ..
        } => folds_to_zero(left) || folds_to_zero(right),
        _ => false,
    }
}

/// bd-gqh0s: what an ORDER BY (`in_order_by`) or GROUP BY term of a
/// subquery becomes when it names one of the subquery's result `columns`
/// (all expressions), as stock's `resolveOrderGroupBy` finds that column:
/// below the term's COLLATE wrappers, an ordinal in `1..=columns.len()`, or,
/// in ORDER BY only, a bare name equal to a result alias (`resolveAsName`,
/// the first such column; it comes before any source column). Stock's
/// `resolveAlias` then puts a copy of the column's expression in the term's
/// place, under the term's outermost COLLATE.
///
/// A copy that would itself read as an ordinal where it stands is a
/// constant, and a constant key neither orders rows nor splits groups, so a
/// NULL stands for it.
///
/// `None` for a term that names no result column. Stock resolves such a
/// term as an expression, as the projection does, and an out-of-range
/// ordinal stays an error. A result alias inside a larger term, or as a
/// GROUP BY, WHERE or HAVING name, comes after the source columns in stock,
/// which the AST cannot see. It stays as written: a source column of that
/// name answers as in stock, any other name is an error in the projection.
fn result_reference_copy(columns: &[ResultColumn], term: &Expr, in_order_by: bool) -> Option<Expr> {
    let inner = strip_collate(term);
    let alias_position = || {
        columns.iter().position(|column| {
            matches!(
                column,
                ResultColumn::Expr { alias: Some(alias), .. } if bare_name_is(inner, alias)
            )
        })
    };
    let named = in_order_by.then(alias_position).flatten().or_else(|| {
        usize::try_from(ordinal_value(inner)?)
            .ok()?
            .checked_sub(1)
            .filter(|&position| position < columns.len())
    })?;
    let ResultColumn::Expr { expr, .. } = &columns[named] else {
        return None;
    };
    let copy = if reads_as_ordinal(expr) {
        Expr::Literal(Literal::Null, expr.span())
    } else {
        expr.clone()
    };
    Some(match term {
        Expr::Collate {
            collation, span, ..
        } => Expr::Collate {
            expr: Box::new(copy),
            collation: collation.clone(),
            span: *span,
        },
        _ => copy,
    })
}

/// The elements of a row-value operand of known size: a row value's items,
/// or one scalar subquery per column of a subquery.
fn vector_elements(expr: &Expr) -> Option<Vec<Expr>> {
    match expr {
        Expr::RowValue(items, _) => Some(items.clone()),
        Expr::Subquery(select, span) => {
            let width = subquery_width(select)?;
            Some(
                (0..width)
                    .map(|index| {
                        Expr::Subquery(Box::new(project_subquery_column(select, index)), *span)
                    })
                    .collect(),
            )
        }
        _ => None,
    }
}

fn binary(left: Expr, op: BinaryOp, right: Expr, span: Span) -> Expr {
    Expr::BinaryOp {
        left: Box::new(left),
        op,
        right: Box::new(right),
        span,
    }
}

/// `a OP b` over equal-length element lists.
fn expand_comparison(left: &[Expr], op: BinaryOp, right: &[Expr], span: Span) -> Option<Expr> {
    let pairs = left.iter().cloned().zip(right.iter().cloned());
    match op {
        // (a, b) = (c, d) is a = c AND b = d; IS is the same, per element.
        BinaryOp::Eq | BinaryOp::Is => pairs
            .map(|(l, r)| binary(l, op, r, span))
            .reduce(|acc, cmp| binary(acc, BinaryOp::And, cmp, span)),
        // (a, b) <> (c, d) is a <> c OR b <> d; IS NOT the same, per element.
        BinaryOp::Ne | BinaryOp::IsNot => pairs
            .map(|(l, r)| binary(l, op, r, span))
            .reduce(|acc, cmp| binary(acc, BinaryOp::Or, cmp, span)),
        BinaryOp::Lt | BinaryOp::Le | BinaryOp::Gt | BinaryOp::Ge => {
            let strict = if matches!(op, BinaryOp::Lt | BinaryOp::Le) {
                BinaryOp::Lt
            } else {
                BinaryOp::Gt
            };
            Some(expand_order(left, right, strict, op, span))
        }
        _ => None,
    }
}

/// Lexicographic order: `a0 STRICT b0 OR (a0 = b0 AND <rest>)`, the last
/// element compared with the operator as written. The first unequal element
/// decides; a NULL there makes the result NULL.
fn expand_order(
    left: &[Expr],
    right: &[Expr],
    strict: BinaryOp,
    last: BinaryOp,
    span: Span,
) -> Expr {
    if left.len() == 1 {
        return binary(left[0].clone(), last, right[0].clone(), span);
    }
    let head_strict = binary(left[0].clone(), strict, right[0].clone(), span);
    let head_equal = binary(left[0].clone(), BinaryOp::Eq, right[0].clone(), span);
    let rest = expand_order(&left[1..], &right[1..], strict, last, span);
    binary(
        head_strict,
        BinaryOp::Or,
        binary(head_equal, BinaryOp::And, rest, span),
        span,
    )
}

/// The rewrite of one node, when it is a row-value comparison, BETWEEN or
/// simple CASE whose operand sizes are known and agree.
fn lowered_node(expr: &Expr) -> Option<Expr> {
    match expr {
        Expr::BinaryOp {
            left,
            op,
            right,
            span,
        } if is_comparison(*op)
            && equal_vector_sizes(&[vector_size(left), vector_size(right)]) == Some(true) =>
        {
            expand_comparison(
                &vector_elements(left)?,
                *op,
                &vector_elements(right)?,
                *span,
            )
        }
        Expr::Between {
            expr,
            low,
            high,
            not,
            span,
        } if equal_vector_sizes(&[vector_size(expr), vector_size(low), vector_size(high)])
            == Some(true) =>
        {
            // x BETWEEN l AND h is x >= l AND x <= h; NOT BETWEEN is
            // x < l OR x > h.
            let (low_op, high_op, combine) = if *not {
                (BinaryOp::Lt, BinaryOp::Gt, BinaryOp::Or)
            } else {
                (BinaryOp::Ge, BinaryOp::Le, BinaryOp::And)
            };
            let operand = vector_elements(expr)?;
            let low = expand_comparison(&operand, low_op, &vector_elements(low)?, *span)?;
            let high = expand_comparison(&operand, high_op, &vector_elements(high)?, *span)?;
            Some(binary(low, combine, high, *span))
        }
        // CASE v WHEN w THEN r ... END is CASE WHEN v = w THEN r ... END; the
        // `=` is then lowered element by element below. The operand is
        // evaluated once per WHEN, not once, which only a non-deterministic
        // operand can tell apart (the order comparisons above repeat their
        // operands the same way).
        Expr::Case {
            operand: Some(operand),
            whens,
            else_expr,
            span,
        } if case_operand_lowers(operand, whens) => Some(Expr::Case {
            operand: None,
            whens: whens
                .iter()
                .map(|(when, then)| {
                    (
                        binary((**operand).clone(), BinaryOp::Eq, when.clone(), *span),
                        then.clone(),
                    )
                })
                .collect(),
            else_expr: else_expr.clone(),
            span: *span,
        }),
        _ => None,
    }
}

/// What a walk over a statement rewrites.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Lowering {
    /// Every row-value comparison.
    Comparisons,
    /// Only the WHERE and ON terms [`split_nested_terms`] splits.
    NestedTerms,
}

/// Split each top-level AND conjunct of `expr`, a WHERE or ON clause, that
/// compares two row values holding a row value or a subquery of several
/// columns, and again each element term that does (see [`check_where`]).
fn split_nested_terms(expr: &mut Expr) {
    match expr {
        Expr::BinaryOp {
            left,
            op: BinaryOp::And,
            right,
            ..
        } => {
            split_nested_terms(left);
            split_nested_terms(right);
        }
        Expr::BinaryOp {
            left,
            op: op @ (BinaryOp::Eq | BinaryOp::Is),
            right,
            span,
        } => {
            if let (Expr::RowValue(lefts, _), Expr::RowValue(rights, _)) = (&**left, &**right)
                && lefts.len() == rights.len()
                && lefts
                    .iter()
                    .chain(rights)
                    .any(|item| vector_size(item) != Some(1))
                && let Some(mut terms) = expand_comparison(lefts, *op, rights, *span)
            {
                split_nested_terms(&mut terms);
                *expr = terms;
            }
        }
        _ => {}
    }
}

/// Rewrite a WHERE or ON clause in place.
fn lower_where(expr: &mut Expr, how: Lowering) {
    if how == Lowering::NestedTerms {
        split_nested_terms(expr);
    }
    lower_expr(expr, how);
}

/// Rewrite `expr` in place: the node first, then everything below it,
/// nested subqueries included.
fn lower_expr(expr: &mut Expr, how: Lowering) {
    if how == Lowering::Comparisons
        && let Some(lowered) = lowered_node(expr)
    {
        *expr = lowered;
    }
    match expr {
        Expr::BinaryOp { left, right, .. } => {
            lower_expr(left, how);
            lower_expr(right, how);
        }
        Expr::Between {
            expr, low, high, ..
        } => {
            lower_expr(expr, how);
            lower_expr(low, how);
            lower_expr(high, how);
        }
        Expr::In { expr, set, .. } => {
            lower_expr(expr, how);
            match set {
                InSet::List(items) => lower_exprs(items, how),
                InSet::Subquery(select) => lower_select(select, how),
                InSet::Table(_) => {}
            }
        }
        Expr::Case {
            operand,
            whens,
            else_expr,
            ..
        } => {
            if let Some(operand) = operand {
                lower_expr(operand, how);
            }
            for (when, then) in whens {
                lower_expr(when, how);
                lower_expr(then, how);
            }
            if let Some(else_expr) = else_expr {
                lower_expr(else_expr, how);
            }
        }
        Expr::UnaryOp { expr, .. }
        | Expr::IsNull { expr, .. }
        | Expr::Cast { expr, .. }
        | Expr::Collate { expr, .. } => lower_expr(expr, how),
        Expr::Like {
            expr,
            pattern,
            escape,
            ..
        } => {
            lower_expr(expr, how);
            lower_expr(pattern, how);
            if let Some(escape) = escape {
                lower_expr(escape, how);
            }
        }
        Expr::JsonAccess { expr, path, .. } => {
            lower_expr(expr, how);
            lower_expr(path, how);
        }
        Expr::FunctionCall {
            args,
            order_by,
            filter,
            over,
            ..
        } => {
            if let FunctionArgs::List(args) = args {
                lower_exprs(args, how);
            }
            lower_ordering(order_by, how);
            if let Some(filter) = filter {
                lower_expr(filter, how);
            }
            if let Some(window) = over {
                lower_window(window, how);
            }
        }
        Expr::RowValue(items, _) => lower_exprs(items, how),
        Expr::Exists { subquery, .. } | Expr::Subquery(subquery, _) => lower_select(subquery, how),
        Expr::Raise { message, .. } => {
            if let Some(message) = message {
                lower_expr(message, how);
            }
        }
        Expr::Literal(..)
        | Expr::BoundOuterValue { .. }
        | Expr::Column(..)
        | Expr::Placeholder(..) => {}
    }
}

fn lower_exprs(exprs: &mut [Expr], how: Lowering) {
    for expr in exprs {
        lower_expr(expr, how);
    }
}

fn lower_ordering(terms: &mut [OrderingTerm], how: Lowering) {
    for term in terms {
        lower_expr(&mut term.expr, how);
    }
}

fn lower_limit(limit: Option<&mut LimitClause>, how: Lowering) {
    if let Some(limit) = limit {
        lower_expr(&mut limit.limit, how);
        if let Some(offset) = &mut limit.offset {
            lower_expr(offset, how);
        }
    }
}

fn lower_window(window: &mut WindowSpec, how: Lowering) {
    lower_exprs(&mut window.partition_by, how);
    lower_ordering(&mut window.order_by, how);
    if let Some(frame) = &mut window.frame {
        for bound in std::iter::once(&mut frame.start).chain(frame.end.as_mut()) {
            if let FrameBound::Preceding(expr) | FrameBound::Following(expr) = bound {
                lower_expr(expr, how);
            }
        }
    }
}

fn lower_with(with: Option<&mut WithClause>, how: Lowering) {
    for cte in with.into_iter().flat_map(|with| &mut with.ctes) {
        lower_select(&mut cte.query, how);
    }
}

fn lower_result_columns(columns: &mut [ResultColumn], how: Lowering) {
    for column in columns {
        if let ResultColumn::Expr { expr, .. } = column {
            lower_expr(expr, how);
        }
    }
}

fn lower_source(source: &mut TableOrSubquery, how: Lowering) {
    match source {
        TableOrSubquery::Table { .. } => {}
        TableOrSubquery::Subquery { query, .. } => lower_select(query, how),
        TableOrSubquery::TableFunction { args, .. } => lower_exprs(args, how),
        TableOrSubquery::ParenJoin(from) => lower_from(from, how),
    }
}

fn lower_from(from: &mut FromClause, how: Lowering) {
    lower_source(&mut from.source, how);
    for join in &mut from.joins {
        lower_source(&mut join.table, how);
        if let Some(JoinConstraint::On(expr)) = &mut join.constraint {
            lower_where(expr, how);
        }
    }
}

fn lower_core(core: &mut SelectCore, how: Lowering) {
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
            lower_result_columns(columns, how);
            if let Some(from) = from {
                lower_from(from, how);
            }
            if let Some(expr) = where_clause {
                lower_where(expr, how);
            }
            lower_exprs(group_by, how);
            if let Some(expr) = having {
                lower_expr(expr, how);
            }
            for window in windows {
                lower_window(&mut window.spec, how);
            }
        }
        SelectCore::Values(values) => {
            for row in values.iter_mut() {
                lower_exprs(row, how);
            }
        }
    }
}

fn lower_select(select: &mut SelectStatement, how: Lowering) {
    lower_with(select.with.as_mut(), how);
    lower_core(&mut select.body.select, how);
    for (_, core) in &mut select.body.compounds {
        lower_core(core, how);
    }
    lower_ordering(&mut select.order_by, how);
    lower_limit(select.limit.as_mut(), how);
}

fn lower_assignments(assignments: &mut [Assignment], how: Lowering) {
    for assignment in assignments {
        lower_expr(&mut assignment.value, how);
    }
}

fn lower_statement(statement: &mut Statement, how: Lowering) {
    match statement {
        Statement::Select(select) => lower_select(select, how),
        Statement::Insert(insert) => {
            lower_with(insert.with.as_mut(), how);
            match &mut insert.source {
                InsertSource::Values(rows) => {
                    for row in rows {
                        lower_exprs(row, how);
                    }
                }
                InsertSource::Select(select) => lower_select(select, how),
                InsertSource::DefaultValues => {}
            }
            for upsert in &mut insert.upsert {
                if let Some(target) = &mut upsert.target {
                    for column in &mut target.columns {
                        lower_expr(&mut column.expr, how);
                    }
                    if let Some(expr) = &mut target.where_clause {
                        lower_expr(expr, how);
                    }
                }
                if let UpsertAction::Update {
                    assignments,
                    where_clause,
                } = &mut upsert.action
                {
                    lower_assignments(assignments, how);
                    if let Some(expr) = where_clause {
                        lower_expr(expr, how);
                    }
                }
            }
            lower_result_columns(&mut insert.returning, how);
        }
        Statement::Update(update) => {
            lower_with(update.with.as_mut(), how);
            lower_assignments(&mut update.assignments, how);
            if let Some(from) = &mut update.from {
                lower_from(from, how);
            }
            if let Some(expr) = &mut update.where_clause {
                lower_where(expr, how);
            }
            lower_result_columns(&mut update.returning, how);
            lower_ordering(&mut update.order_by, how);
            lower_limit(update.limit.as_mut(), how);
        }
        Statement::Delete(delete) => {
            lower_with(delete.with.as_mut(), how);
            if let Some(expr) = &mut delete.where_clause {
                lower_where(expr, how);
            }
            lower_result_columns(&mut delete.returning, how);
            lower_ordering(&mut delete.order_by, how);
            lower_limit(delete.limit.as_mut(), how);
        }
        Statement::Explain { stmt, .. } => lower_statement(stmt, how),
        _ => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{ColumnRef, CompoundOp, SelectBody};

    fn int(value: i64) -> Expr {
        Expr::Literal(Literal::Integer(value), Span::ZERO)
    }

    fn col(name: &str) -> Expr {
        Expr::Column(ColumnRef::bare(name), Span::ZERO)
    }

    fn row(items: Vec<Expr>) -> Expr {
        Expr::RowValue(items, Span::ZERO)
    }

    fn cmp(left: Expr, op: BinaryOp, right: Expr) -> Expr {
        binary(left, op, right, Span::ZERO)
    }

    fn select_of(columns: Vec<Expr>) -> SelectStatement {
        SelectStatement {
            with: None,
            body: SelectBody {
                select: SelectCore::Select {
                    distinct: crate::Distinctness::All,
                    columns: columns
                        .into_iter()
                        .map(|expr| ResultColumn::Expr { expr, alias: None })
                        .collect(),
                    from: None,
                    where_clause: None,
                    group_by: Vec::new(),
                    having: None,
                    windows: Vec::new(),
                },
                compounds: Vec::new(),
            },
            order_by: Vec::new(),
            limit: None,
        }
    }

    fn subquery(columns: Vec<Expr>) -> Expr {
        Expr::Subquery(Box::new(select_of(columns)), Span::ZERO)
    }

    fn lowered(mut expr: Expr) -> Result<Expr, RowValueMisused> {
        check_and_lower_row_values_in_expr(&mut expr)?;
        Ok(expr)
    }

    #[test]
    fn equality_is_a_conjunction_and_inequality_a_disjunction() {
        let pair = || row(vec![col("a"), col("n")]);
        let consts = || row(vec![int(1), int(2)]);
        assert_eq!(
            lowered(cmp(pair(), BinaryOp::Eq, consts())),
            Ok(cmp(
                cmp(col("a"), BinaryOp::Eq, int(1)),
                BinaryOp::And,
                cmp(col("n"), BinaryOp::Eq, int(2)),
            ))
        );
        assert_eq!(
            lowered(cmp(pair(), BinaryOp::IsNot, consts())),
            Ok(cmp(
                cmp(col("a"), BinaryOp::IsNot, int(1)),
                BinaryOp::Or,
                cmp(col("n"), BinaryOp::IsNot, int(2)),
            ))
        );
    }

    #[test]
    fn order_is_lexicographic_not_member_wise() {
        // (a, n) < (1, 2) is a < 1 OR (a = 1 AND n < 2); a member-wise AND of
        // a < 1 and n < 2 would be wrong.
        let expected = cmp(
            cmp(col("a"), BinaryOp::Lt, int(1)),
            BinaryOp::Or,
            cmp(
                cmp(col("a"), BinaryOp::Eq, int(1)),
                BinaryOp::And,
                cmp(col("n"), BinaryOp::Lt, int(2)),
            ),
        );
        assert_eq!(
            lowered(cmp(
                row(vec![col("a"), col("n")]),
                BinaryOp::Lt,
                row(vec![int(1), int(2)])
            )),
            Ok(expected)
        );
        // <= keeps <= only on the last element.
        let le = lowered(cmp(
            row(vec![col("a"), col("n")]),
            BinaryOp::Le,
            row(vec![int(1), int(2)]),
        ))
        .expect("lowers");
        let Expr::BinaryOp { left, right, .. } = le else {
            panic!("not a binary op: {le:?}");
        };
        assert_eq!(*left, cmp(col("a"), BinaryOp::Lt, int(1)));
        assert_eq!(
            *right,
            cmp(
                cmp(col("a"), BinaryOp::Eq, int(1)),
                BinaryOp::And,
                cmp(col("n"), BinaryOp::Le, int(2)),
            )
        );
    }

    #[test]
    fn a_row_value_subquery_becomes_one_scalar_subquery_per_column() {
        let expr = cmp(
            row(vec![col("a"), col("n")]),
            BinaryOp::Eq,
            subquery(vec![col("x"), col("y")]),
        );
        assert_eq!(
            lowered(expr),
            Ok(cmp(
                cmp(col("a"), BinaryOp::Eq, subquery(vec![col("x")])),
                BinaryOp::And,
                cmp(col("n"), BinaryOp::Eq, subquery(vec![col("y")])),
            ))
        );
    }

    #[test]
    fn sizes_that_differ_are_misuse() {
        let two = || row(vec![int(1), int(2)]);
        let three = row(vec![int(1), int(2), int(3)]);
        assert_eq!(
            lowered(cmp(two(), BinaryOp::Eq, three)),
            Err(RowValueMisused)
        );
        assert_eq!(
            lowered(cmp(two(), BinaryOp::Lt, int(1))),
            Err(RowValueMisused)
        );
        // A one-column subquery against a pair, and a scalar against a
        // two-column subquery.
        assert_eq!(
            lowered(cmp(two(), BinaryOp::Eq, subquery(vec![col("a")]))),
            Err(RowValueMisused)
        );
        assert_eq!(
            lowered(cmp(
                col("n"),
                BinaryOp::Eq,
                subquery(vec![col("a"), col("n")])
            )),
            Err(RowValueMisused)
        );
        let between = Expr::Between {
            expr: Box::new(two()),
            low: Box::new(row(vec![int(0), int(0)])),
            high: Box::new(int(5)),
            not: false,
            span: Span::ZERO,
        };
        assert_eq!(lowered(between), Err(RowValueMisused));
    }

    #[test]
    fn a_row_value_where_one_value_is_expected_is_misuse() {
        let two = || row(vec![int(1), int(2)]);
        assert_eq!(lowered(two()), Err(RowValueMisused));
        assert_eq!(
            lowered(cmp(two(), BinaryOp::Add, int(1))),
            Err(RowValueMisused)
        );
        assert_eq!(
            lowered(Expr::IsNull {
                expr: Box::new(two()),
                not: false,
                span: Span::ZERO,
            }),
            Err(RowValueMisused)
        );
        // A row value inside a row value.
        assert_eq!(
            lowered(cmp(
                row(vec![two(), int(3)]),
                BinaryOp::Eq,
                row(vec![two(), int(3)])
            )),
            Err(RowValueMisused)
        );
        // `1 IN (1, (1, 2))`: a row in the list of a single value.
        assert_eq!(
            lowered(Expr::In {
                expr: Box::new(int(1)),
                set: InSet::List(vec![int(1), two()]),
                not: false,
                span: Span::ZERO,
            }),
            Err(RowValueMisused)
        );
    }

    #[test]
    fn vector_in_and_unknown_widths_are_left_alone() {
        let vector_in = Expr::In {
            expr: Box::new(row(vec![col("a"), col("n")])),
            set: InSet::List(vec![row(vec![int(1), int(2)]), row(vec![int(3), int(4)])]),
            not: false,
            span: Span::ZERO,
        };
        assert_eq!(lowered(vector_in.clone()), Ok(vector_in));
        let mut star = select_of(Vec::new());
        if let SelectCore::Select { columns, .. } = &mut star.body.select {
            columns.push(ResultColumn::Star);
        }
        let unknown = cmp(
            row(vec![col("a"), col("n")]),
            BinaryOp::Eq,
            Expr::Subquery(Box::new(star), Span::ZERO),
        );
        assert_eq!(lowered(unknown.clone()), Ok(unknown));
    }

    #[test]
    fn unexpanded_positions_size_a_star_subquery_by_its_text() {
        // bd-sxsf7: `(SELECT *, ...)` before its `*` is expanded.
        let star_select = |rest: Vec<Expr>| {
            let mut select = select_of(rest);
            if let SelectCore::Select { columns, .. } = &mut select.body.select {
                columns.insert(0, ResultColumn::Star);
            }
            select
        };
        let star = |rest: Vec<Expr>| Expr::Subquery(Box::new(star_select(rest)), Span::ZERO);
        let pair = || row(vec![col("a"), col("n")]);
        let eq = cmp(pair(), BinaryOp::Eq, star(Vec::new()));
        // One written column against two; a SELECT statement's check leaves
        // the width to the expansion instead.
        assert_eq!(check_written_sizes(&eq), Err(RowValueMisused));
        assert_eq!(check_scalar(&eq), Ok(false));
        // `*, 1` is two written columns, and two `*` subqueries one each.
        assert_eq!(
            check_written_sizes(&cmp(pair(), BinaryOp::Eq, star(vec![int(1)]))),
            Ok(())
        );
        assert_eq!(
            check_written_sizes(&cmp(star(Vec::new()), BinaryOp::Eq, star(Vec::new()))),
            Ok(())
        );
        // Below NOT, and as a BETWEEN bound.
        let not_eq = Expr::UnaryOp {
            op: UnaryOp::Not,
            expr: Box::new(eq.clone()),
            span: Span::ZERO,
        };
        assert_eq!(check_written_sizes(&not_eq), Err(RowValueMisused));
        let between = |low: Expr| Expr::Between {
            expr: Box::new(pair()),
            low: Box::new(low),
            high: Box::new(row(vec![int(9), int(9)])),
            not: false,
            span: Span::ZERO,
        };
        assert_eq!(
            check_written_sizes(&between(star(Vec::new()))),
            Err(RowValueMisused)
        );
        assert_eq!(
            check_written_sizes(&between(row(vec![int(1), int(1)]))),
            Ok(())
        );
        // A compound has the written width of its last SELECT.
        let compound_eq = |mut first: SelectStatement, last: &SelectStatement| {
            first
                .body
                .compounds
                .push((CompoundOp::Union, last.body.select.clone()));
            cmp(
                pair(),
                BinaryOp::Eq,
                Expr::Subquery(Box::new(first), Span::ZERO),
            )
        };
        assert_eq!(
            check_written_sizes(&compound_eq(
                select_of(vec![int(2), int(3)]),
                &star_select(Vec::new())
            )),
            Err(RowValueMisused)
        );
        assert_eq!(
            check_written_sizes(&compound_eq(
                star_select(Vec::new()),
                &select_of(vec![int(2), int(3)])
            )),
            Ok(())
        );
        // Not tested there: a vector IN, and a comparison inside a subquery,
        // which is expanded before its own expressions are resolved.
        let vector_in = Expr::In {
            expr: Box::new(pair()),
            set: InSet::Subquery(Box::new(star_select(Vec::new()))),
            not: false,
            span: Span::ZERO,
        };
        assert_eq!(check_written_sizes(&vector_in), Ok(()));
        let nested = Expr::Exists {
            subquery: Box::new(select_of(vec![eq])),
            not: false,
            span: Span::ZERO,
        };
        assert_eq!(check_written_sizes(&nested), Ok(()));
    }

    #[test]
    fn scalar_comparisons_and_lowered_trees_need_no_rewrite() {
        let scalar = cmp(col("a"), BinaryOp::Eq, int(1));
        assert_eq!(check_scalar(&scalar), Ok(false));
        let mut expr = cmp(
            row(vec![col("a"), col("n")]),
            BinaryOp::Ge,
            row(vec![int(1), int(2)]),
        );
        assert_eq!(check_scalar(&expr), Ok(true));
        lower_row_values_in_expr(&mut expr);
        assert_eq!(check_scalar(&expr), Ok(false));
    }

    #[test]
    fn a_simple_case_over_row_values_is_a_searched_case() {
        let case = |operand: Expr, when: Expr| Expr::Case {
            operand: Some(Box::new(operand)),
            whens: vec![(when, int(1))],
            else_expr: Some(Box::new(int(0))),
            span: Span::ZERO,
        };
        let pair = || row(vec![col("a"), col("n")]);
        assert_eq!(
            lowered(case(pair(), row(vec![int(1), int(2)]))),
            Ok(Expr::Case {
                operand: None,
                whens: vec![(
                    cmp(
                        cmp(col("a"), BinaryOp::Eq, int(1)),
                        BinaryOp::And,
                        cmp(col("n"), BinaryOp::Eq, int(2)),
                    ),
                    int(1),
                )],
                else_expr: Some(Box::new(int(0))),
                span: Span::ZERO,
            })
        );
        // The sizes must still agree, and a scalar CASE is no rewrite.
        assert_eq!(lowered(case(pair(), int(1))), Err(RowValueMisused));
        assert_eq!(lowered(case(int(1), pair())), Err(RowValueMisused));
        assert_eq!(check_scalar(&case(col("a"), int(1))), Ok(false));
    }

    #[test]
    fn where_conjuncts_may_compare_nested_row_values() {
        let nested = |first: Expr| row(vec![row(vec![first, col("n")]), int(1)]);
        let eq = || cmp(nested(col("a")), BinaryOp::Eq, nested(int(5)));
        // A WHERE conjunct, alone or under AND, splits into element terms.
        assert_eq!(check_where(&eq()), Ok(true));
        let conjunction = cmp(cmp(col("n"), BinaryOp::Gt, int(0)), BinaryOp::And, eq());
        assert_eq!(check_where(&conjunction), Ok(true));
        let mut lowered_where = conjunction;
        lower_row_values_in_expr(&mut lowered_where);
        assert_eq!(check_scalar(&lowered_where), Ok(false));
        // Anywhere else a nested row value is misuse: as one value, under OR,
        // and with an order comparison.
        assert_eq!(check_scalar(&eq()), Err(RowValueMisused));
        assert_eq!(
            check_where(&cmp(eq(), BinaryOp::Or, int(1))),
            Err(RowValueMisused)
        );
        assert_eq!(
            check_where(&cmp(nested(col("a")), BinaryOp::Lt, nested(int(5)))),
            Err(RowValueMisused)
        );
        // An element pair whose sizes differ is misuse even in a conjunct.
        let uneven = cmp(nested(col("a")), BinaryOp::Eq, row(vec![col("a"), int(1)]));
        assert_eq!(check_where(&uneven), Err(RowValueMisused));
    }

    #[test]
    fn splitting_nested_terms_leaves_every_other_comparison() {
        let pair = || row(vec![col("a"), col("n")]);
        let wide = || subquery(vec![int(1), int(2)]);
        // ((SELECT 1, 2), 1) = ((a, n), 1) holds the subquery as a row value
        // of its own term.
        let nested = || {
            cmp(
                row(vec![wide(), int(1)]),
                BinaryOp::Eq,
                row(vec![pair(), int(1)]),
            )
        };
        let split = || {
            cmp(
                cmp(wide(), BinaryOp::Eq, pair()),
                BinaryOp::And,
                cmp(int(1), BinaryOp::Eq, int(1)),
            )
        };
        let flat = || cmp(pair(), BinaryOp::Eq, row(vec![int(5), int(6)]));
        let select_where = |list: Vec<Expr>, filter: Expr| {
            let mut select = select_of(list);
            if let SelectCore::Select { where_clause, .. } = &mut select.body.select {
                *where_clause = Some(Box::new(filter));
            }
            Statement::Select(select)
        };
        // A term under AND splits; one of flat row values stays whole.
        let mut statement = select_where(vec![col("a")], cmp(nested(), BinaryOp::And, flat()));
        split_nested_row_value_terms(&mut statement);
        assert_eq!(
            statement,
            select_where(vec![col("a")], cmp(split(), BinaryOp::And, flat()))
        );
        // Under OR and in the result list no term is split.
        let mut statement = select_where(vec![nested()], cmp(nested(), BinaryOp::Or, int(1)));
        let as_written = statement.clone();
        split_nested_row_value_terms(&mut statement);
        assert_eq!(statement, as_written);
    }

    fn collate(expr: Expr, collation: &str) -> Expr {
        Expr::Collate {
            expr: Box::new(expr),
            collation: collation.to_owned(),
            span: Span::ZERO,
        }
    }

    fn unary(op: UnaryOp, expr: Expr) -> Expr {
        Expr::UnaryOp {
            op,
            expr: Box::new(expr),
            span: Span::ZERO,
        }
    }

    fn qualified(table: &str, column: &str) -> Expr {
        Expr::Column(
            ColumnRef {
                schema: None,
                table: Some(table.into()),
                column: column.into(),
            },
            Span::ZERO,
        )
    }

    /// A subquery whose result columns are `columns` (expression, alias),
    /// with these ORDER BY and GROUP BY terms.
    fn ordered_select(
        columns: &[(Expr, Option<&str>)],
        order_by: &[Expr],
        group_by: &[Expr],
    ) -> SelectStatement {
        let mut select = select_of(Vec::new());
        if let SelectCore::Select {
            columns: list,
            group_by: groups,
            ..
        } = &mut select.body.select
        {
            *list = columns
                .iter()
                .map(|(expr, alias)| ResultColumn::Expr {
                    expr: expr.clone(),
                    alias: alias.map(str::to_owned),
                })
                .collect();
            *groups = group_by.to_vec();
        }
        select.order_by = order_by
            .iter()
            .map(|expr| OrderingTerm {
                expr: expr.clone(),
                direction: None,
                nulls: None,
            })
            .collect();
        select
    }

    /// The ORDER BY and GROUP BY terms and the result column of projection
    /// `index` of `select`.
    fn projection_parts(
        select: &SelectStatement,
        index: usize,
    ) -> (Vec<Expr>, Vec<Expr>, ResultColumn) {
        let projected = project_subquery_column(select, index);
        let SelectCore::Select {
            columns, group_by, ..
        } = &projected.body.select
        else {
            unreachable!("a projection keeps its SELECT core");
        };
        assert_eq!(columns.len(), 1);
        (
            projected
                .order_by
                .iter()
                .map(|term| term.expr.clone())
                .collect(),
            group_by.clone(),
            columns[0].clone(),
        )
    }

    fn result(expr: Expr, alias: Option<&str>) -> ResultColumn {
        ResultColumn::Expr {
            expr,
            alias: alias.map(str::to_owned),
        }
    }

    #[test]
    fn projection_reads_ordinals_against_the_whole_result_list() {
        // (SELECT x, y ... ORDER BY 2 GROUP BY 1): both projections order by
        // y and group by x, which a one-column list could not name.
        let columns = [(col("x"), None), (col("y"), None)];
        let select = ordered_select(&columns, &[int(2)], &[int(1)]);
        for index in 0..2 {
            let (order_by, group_by, _) = projection_parts(&select, index);
            assert_eq!(order_by, vec![col("y")]);
            assert_eq!(group_by, vec![col("x")]);
        }
        // Unary signs fold as in sqlite3ExprIsInteger (-(-2) is 2), and the
        // term's outermost COLLATE wraps the copy; an inner one is dropped.
        let signed = [
            unary(UnaryOp::Plus, unary(UnaryOp::Plus, int(2))),
            unary(UnaryOp::Negate, unary(UnaryOp::Negate, int(2))),
            collate(collate(int(2), "rtrim"), "nocase"),
        ];
        let select = ordered_select(&columns, &signed, &[collate(int(1), "nocase")]);
        let (order_by, group_by, _) = projection_parts(&select, 0);
        assert_eq!(
            order_by,
            vec![col("y"), col("y"), collate(col("y"), "nocase")]
        );
        assert_eq!(group_by, vec![collate(col("x"), "nocase")]);
    }

    #[test]
    fn projection_leaves_terms_that_name_no_result_column() {
        // Out of range (0, 3, -2), past a 32-bit int (a constant in stock),
        // a sign over a COLLATE (a constant too) and a plain expression stay
        // as written: the projection reports the range error or orders by
        // the constant, as stock does.
        let columns = [(col("x"), Some("p")), (col("y"), Some("q"))];
        let kept = [
            int(0),
            int(3),
            unary(UnaryOp::Negate, int(2)),
            int(2_147_483_648),
            unary(UnaryOp::Plus, collate(int(2), "nocase")),
            cmp(col("x"), BinaryOp::Add, int(1)),
        ];
        let select = ordered_select(&columns, &kept, &kept);
        let (order_by, group_by, column) = projection_parts(&select, 1);
        assert_eq!(order_by, kept.to_vec());
        assert_eq!(group_by, kept.to_vec());
        assert_eq!(column, result(col("y"), Some("q")));
        // An alias in a larger term, a qualified name, and a GROUP BY name
        // resolve after the source columns in stock: not rewritten.
        let nested = cmp(
            col("q"),
            BinaryOp::Concat,
            Expr::Literal(Literal::String(String::new()), Span::ZERO),
        );
        let names = [nested, qualified("t", "q")];
        let select = ordered_select(&columns, &names, &[col("q")]);
        let (order_by, group_by, _) = projection_parts(&select, 0);
        assert_eq!(order_by, names.to_vec());
        assert_eq!(group_by, vec![col("q")]);
    }

    #[test]
    fn projection_reads_order_by_aliases_before_source_columns() {
        // (SELECT x AS y, y AS x ... ORDER BY x): the alias x names result 2,
        // whose expression is the source column y.
        let columns = [(col("x"), Some("y")), (col("y"), Some("x"))];
        let select = ordered_select(&columns, &[collate(col("X"), "nocase")], &[]);
        let (order_by, _, first) = projection_parts(&select, 0);
        assert_eq!(order_by, vec![collate(col("y"), "nocase")]);
        // The copy names the source column y, which the first projection's
        // own alias y would capture: that alias goes.
        assert_eq!(first, result(col("x"), None));
        let (order_by, _, second) = projection_parts(&select, 1);
        assert_eq!(order_by, vec![collate(col("y"), "nocase")]);
        assert_eq!(second, result(col("y"), Some("x")));
        // The first column with the alias wins.
        let twice = [(col("a"), Some("k")), (col("b"), Some("k"))];
        let select = ordered_select(&twice, &[col("k")], &[]);
        assert_eq!(projection_parts(&select, 1).0, vec![col("a")]);
    }

    #[test]
    fn projection_keeps_a_constant_copy_from_reading_as_an_ordinal() {
        // (SELECT 1, y ... ORDER BY 1, 2 GROUP BY 1): the copy of the
        // constant 1 would name the projection's own column; it orders and
        // groups as a constant, which NULL does too. A string constant is no
        // ordinal and is copied as it is.
        let text = Expr::Literal(Literal::String("k".to_owned()), Span::ZERO);
        let columns = [
            (int(1), None),
            (col("y"), None),
            (unary(UnaryOp::Negate, int(7)), None),
            (cmp(int(0), BinaryOp::And, col("y")), None),
            (text.clone(), None),
        ];
        let select = ordered_select(
            &columns,
            &[int(1), int(2), int(3), int(4), int(5)],
            &[int(1)],
        );
        let null = Expr::Literal(Literal::Null, Span::ZERO);
        let (order_by, group_by, _) = projection_parts(&select, 1);
        assert_eq!(
            order_by,
            vec![null.clone(), col("y"), null.clone(), null.clone(), text]
        );
        assert_eq!(group_by, vec![null]);
    }

    #[test]
    fn lowered_subquery_comparison_uses_the_rewritten_projections() {
        // (a, b) = (SELECT x, y ... ORDER BY 2): each element's subquery
        // orders by y.
        let columns = [(col("x"), None), (col("y"), None)];
        let select = ordered_select(&columns, &[int(2)], &[]);
        let lowered_expr = lowered(cmp(
            row(vec![col("a"), col("b")]),
            BinaryOp::Eq,
            Expr::Subquery(Box::new(select.clone()), Span::ZERO),
        ))
        .unwrap();
        let element = |index| {
            Expr::Subquery(
                Box::new(project_subquery_column(&select, index)),
                Span::ZERO,
            )
        };
        assert_eq!(
            lowered_expr,
            cmp(
                cmp(col("a"), BinaryOp::Eq, element(0)),
                BinaryOp::And,
                cmp(col("b"), BinaryOp::Eq, element(1)),
            )
        );
        let Expr::Subquery(first, _) = element(0) else {
            unreachable!();
        };
        assert_eq!(first.order_by[0].expr, col("y"));
    }
}
