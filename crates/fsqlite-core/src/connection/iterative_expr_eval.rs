//! Bounded explicit-stack evaluator for expression-only `SELECT` statements
//! and subquery-bearing expressions (GH#547 / `bd-fos-ucr-42-lwg`).
//!
//! Replaces mutual async recursion between:
//! - `Connection::execute_expression_only_with_subqueries`
//! - `Connection::eval_expr_with_subqueries`
//! - `Connection::eval_expr_truthiness`
//! - `Connection::inline_in_comparison_operand` (subquery operands)
//! - `Connection::execute_statement` (for inlineable expression-only subqueries
//!   and simple flattened views)
//!
//! Deep scalar subquery chains (`SELECT (SELECT (... (SELECT 7) ...))`),
//! counting chains (`SELECT 1 + (SELECT 1 + ...)`), nested `EXISTS`/`IN`/`CASE`
//! subqueries, and nested view-wrapping-subquery chains (`bd-5iud6`) run in O(1)
//! native stack frames on an explicit heap worklist, checking cooperative
//! cancellation at bounded intervals and releasing all temporary heap frames
//! cleanly on any error.

#[allow(clippy::wildcard_imports)]
use super::*;

use std::collections::VecDeque;

use fsqlite_ast::{RaiseAction, TypeName};

/// Either a borrowed AST node (at outer depth 0, preserving exact pointer keys
/// for `in_subquery_memo` and `precomputed_in_sets`) or an owned AST node moved
/// out of a nested expression-only `SelectStatement` with zero cloning.
/// Boxing `Owned` would add an allocation per evaluated node.
#[allow(clippy::large_enum_variant)]
enum ExprNode<'a> {
    Borrowed(&'a Expr),
    Owned(Expr),
}

impl ExprNode<'_> {
    fn as_expr(&self) -> &Expr {
        match self {
            Self::Borrowed(expr) => expr,
            Self::Owned(expr) => expr,
        }
    }

    /// Pointer key for `in_subquery_memo` / `precomputed_in_sets` (only valid
    /// for borrowed outer AST nodes; owned transient ASTs return `None`).
    fn stable_ptr(&self) -> Option<usize> {
        match self {
            Self::Borrowed(expr) => Some(std::ptr::from_ref(*expr) as usize),
            Self::Owned(_) => None,
        }
    }

    /// What `sqlite3ExprSimplifiedAndOr` keeps of this `AND` / `OR`, or `None`
    /// when it drops nothing (bd-5pdwm).
    fn simplified_and_or(&self) -> Option<Self> {
        match self {
            Self::Borrowed(expr) => {
                let expr = *expr;
                let kept = expr.simplified_and_or();
                (!std::ptr::eq(kept, expr)).then_some(Self::Borrowed(kept))
            }
            Self::Owned(expr) => {
                let kept = expr.simplified_and_or();
                (!std::ptr::eq(kept, expr)).then(|| Self::Owned(kept.clone()))
            }
        }
    }
}

/// Captures only the shallow metadata-carrying wrapper (`Collate`, `Cast`,
/// `UnaryOp::Plus`, `Column`, `BoundOuterValue`) of an expression so comparison
/// affinity/collation helpers work identically after moving the expression's
/// children into the heap evaluation stack — without ever cloning deep subtrees.
/// Any other operand keeps the explicit collation SQLite finds inside it, such
/// as a `COLLATE` in a CASE branch or a function argument (bd-k5isc).
fn shallow_expr_meta(expr: &Expr) -> Expr {
    enum Wrapper {
        Collate(String, Span),
        Cast(TypeName, Span),
        UnaryPlus(Span),
    }

    let mut wrappers = SmallVec::<[Wrapper; 4]>::new();
    let mut cur = expr;
    let leaf = loop {
        match cur {
            Expr::Collate {
                expr: inner,
                collation,
                span,
            } => {
                wrappers.push(Wrapper::Collate(collation.clone(), *span));
                cur = inner;
            }
            Expr::Cast {
                expr: inner,
                type_name,
                span,
            } => {
                wrappers.push(Wrapper::Cast(type_name.clone(), *span));
                cur = inner;
            }
            Expr::UnaryOp {
                op: UnaryOp::Plus,
                expr: inner,
                span,
            } => {
                wrappers.push(Wrapper::UnaryPlus(*span));
                cur = inner;
            }
            Expr::Column(col, span) => break Expr::Column(col.clone(), *span),
            Expr::BoundOuterValue {
                value,
                collation,
                affinity,
                span,
            } => {
                break Expr::BoundOuterValue {
                    value: value.clone(),
                    collation: collation.clone(),
                    affinity: *affinity,
                    span: *span,
                };
            }
            other => {
                let value = Expr::Literal(Literal::Null, Span::ZERO);
                break match first_explicit_collation_name(other) {
                    Some(collation) => Expr::Collate {
                        expr: Box::new(value),
                        collation: collation.to_owned(),
                        span: Span::ZERO,
                    },
                    None => value,
                };
            }
        }
    };

    let mut rebuilt = leaf;
    while let Some(wrapper) = wrappers.pop() {
        rebuilt = match wrapper {
            Wrapper::Collate(collation, span) => Expr::Collate {
                expr: Box::new(rebuilt),
                collation,
                span,
            },
            Wrapper::Cast(type_name, span) => Expr::Cast {
                expr: Box::new(rebuilt),
                type_name,
                span,
            },
            Wrapper::UnaryPlus(span) => Expr::UnaryOp {
                op: UnaryOp::Plus,
                expr: Box::new(rebuilt),
                span,
            },
        };
    }
    rebuilt
}

/// Captures the shallow AST facts `evaluated_arg_json_subtype` inspects without
/// retaining child expression subtrees.
enum ArgSubtypeHint {
    Fixed(u32),
    VaryingTls,
    Function { name: String, arity: i32 },
}

impl ArgSubtypeHint {
    fn from_expr(expr: &Expr) -> Self {
        let expr = json_subtype_source(expr);
        #[cfg(feature = "ext-json")]
        if matches!(
            expr,
            Expr::Literal(Literal::String(_), span) if *span == JSON_SUBTYPE_LITERAL_SPAN
        ) {
            return Self::Fixed(fsqlite_func::JSON_SUBTYPE);
        }
        match expr {
            // A column carries what its read recorded, a CASE what its chosen
            // branch carried (bd-2d3lm).
            Expr::Column(..) | Expr::Case { .. } => Self::VaryingTls,
            Expr::FunctionCall {
                name,
                args: FunctionArgs::List(list),
                ..
            } if is_inline_coalesce_call(name, list.len())
                && current_application_function_kind(
                    name,
                    i32::try_from(list.len()).unwrap_or(-1),
                )
                .is_none() =>
            {
                Self::VaryingTls
            }
            Expr::FunctionCall { name, args, .. } => {
                let arity = match args {
                    FunctionArgs::List(list) => i32::try_from(list.len()).unwrap_or(-1),
                    FunctionArgs::Star => -1,
                };
                if is_builtin_json_aggregate(name)
                    && !name.to_ascii_lowercase().starts_with("jsonb_")
                    && current_application_function_kind(name, arity).is_none()
                {
                    return Self::Fixed(fsqlite_func::JSON_SUBTYPE);
                }
                Self::Function {
                    name: name.clone(),
                    arity,
                }
            }
            Expr::JsonAccess { arrow, .. } => Self::Function {
                name: json_access_function_name(*arrow).to_owned(),
                arity: 2,
            },
            _ => Self::Fixed(0),
        }
    }

    fn resolve(&self) -> u32 {
        match self {
            Self::Fixed(subtype) => *subtype,
            Self::VaryingTls => LAST_VARYING_RESULT_SUBTYPE.with(Cell::get),
            Self::Function { name, arity } => {
                let PreparedJoinScalar::Resolved(resolved) =
                    resolve_current_registered_scalar(name, *arity)
                else {
                    return 0;
                };
                let function = resolved.function();
                if function.result_subtype_varies() {
                    LAST_VARYING_RESULT_SUBTYPE.with(Cell::get)
                } else if function.result_subtype() == Some(fsqlite_func::JSON_SUBTYPE) {
                    fsqlite_func::JSON_SUBTYPE
                } else {
                    0
                }
            }
        }
    }
}

/// Precomputed donor metadata for `materialize_scalar_subquery_in_operand`,
/// extracted before moving the subquery `SelectStatement` into the trampoline.
struct PrecomputedScalarOperandDonor {
    expected: usize,
    affinities: Vec<Option<TypeAffinity>>,
    span: Span,
}

impl PrecomputedScalarOperandDonor {
    fn materialize(self, rows: Vec<Row>) -> Result<Expr> {
        let values = rows
            .into_iter()
            .next()
            .map_or_else(|| vec![SqliteValue::Null; self.expected], |row| row.values);
        if values.len() != self.expected {
            return Err(FrankenError::FunctionError(format!(
                "sub-select returns {} columns - expected {}",
                values.len(),
                self.expected
            )));
        }
        let mut fields = Vec::with_capacity(self.expected);
        for (index, value) in values.into_iter().enumerate() {
            fields.push(Expr::BoundOuterValue {
                value,
                collation: BoundCollation::Unspecified,
                affinity: self.affinities.get(index).copied().flatten(),
                span: self.span,
            });
        }
        if self.expected > 1 {
            Ok(Expr::RowValue(fields, self.span))
        } else {
            Ok(fields
                .into_iter()
                .next()
                .expect("a scalar subquery operand has one materialized field"))
        }
    }
}

/// Postprocessing state carried only when an expression-only SELECT needs
/// `ORDER BY` or `LIMIT`/`OFFSET` applied after rows are produced.
struct SelectPostprocessMeta {
    order_select: Option<Box<SelectStatement>>,
    original_order_by: Vec<OrderingTerm>,
    resolved_limit: Option<ResolvedExpressionLimit>,
}

/// Action currently driven by the explicit-stack evaluator.
enum EvalWork<'a> {
    EnterSelect {
        select: Box<SelectStatement>,
        original_order_by: Vec<OrderingTerm>,
        bind_outer_params: bool,
    },
    EvalExpr(ExprNode<'a>),
    EvalTruth {
        expr: ExprNode<'a>,
        seeking_true: bool,
    },
    InlineOperand {
        expr: ExprNode<'a>,
        allow_vector: bool,
    },
    DeliverValue(SqliteValue),
    DeliverTruth(Option<bool>),
    DeliverRows(Vec<Row>),
    DeliverExpr(Expr),
}

/// Continuation waiting for the active `EvalWork` to deliver its result.
enum EvalCont<'a> {
    // --- Select frames ---
    SelectAfterWhere {
        columns: Vec<ResultColumn>,
        postprocess: SelectPostprocessMeta,
    },
    SelectNextCol {
        remaining_cols: VecDeque<ResultColumn>,
        values: Vec<SqliteValue>,
        postprocess: SelectPostprocessMeta,
    },
    SelectValuesNext {
        remaining_rows: VecDeque<Vec<Expr>>,
        current_row_exprs: VecDeque<Expr>,
        current_values: Vec<SqliteValue>,
        completed_rows: Vec<Row>,
        output_width: usize,
        postprocess: SelectPostprocessMeta,
    },

    // --- Subquery consumers ---
    FinishScalarSubquery {
        memo_key: Option<usize>,
        view_steps: usize,
    },
    FinishExists {
        not: bool,
        memo_key: Option<usize>,
        view_steps: usize,
    },
    MaterializeInlinedSubquery {
        donor: PrecomputedScalarOperandDonor,
        view_steps: usize,
    },

    // --- InlineOperand wrappers ---
    WrapCollate {
        collation: String,
        span: Span,
    },
    WrapRowValue {
        remaining: VecDeque<ExprNode<'a>>,
        done: Vec<Expr>,
        span: Span,
    },

    // --- BinaryOp & boolean continuations ---
    TruthTest {
        expected: bool,
        op: BinaryOp,
    },
    /// Reduces the operand kept of an `AND` / `OR` to its truth value, as
    /// `OP_And r, r, r` does.
    AndOrTruthValue,
    BoolChain {
        op: BinaryOp,
        has_subqueries: bool,
        pending: Vec<(ExprNode<'a>, Option<SqliteValue>)>,
    },
    BinaryOpAfterInlineLeft {
        op: BinaryOp,
        right: ExprNode<'a>,
        right_needs_inline: bool,
        allow_vector_right: bool,
    },
    BinaryOpAfterInlineRight {
        op: BinaryOp,
        left_inlined: ExprNode<'a>,
    },
    BinaryOpAfterLeft {
        op: BinaryOp,
        right: ExprNode<'a>,
        left_meta: Option<Expr>,
        right_meta: Option<Expr>,
    },
    BinaryOpApply {
        op: BinaryOp,
        left_val: SqliteValue,
        left_meta: Option<Expr>,
        right_meta: Option<Expr>,
    },

    // --- Unary / Cast / IsNull / Raise ---
    UnaryOp(UnaryOp),
    IsNull {
        not: bool,
    },
    Cast(TypeAffinity),
    Raise(RaiseAction),

    // --- Between ---
    // `truth_sought` is the truth a condition seeks, or `None` for a value.
    BetweenAfterVal {
        e_meta: Expr,
        low: ExprNode<'a>,
        low_meta: Expr,
        high: ExprNode<'a>,
        high_meta: Expr,
        not: bool,
        truth_sought: Option<bool>,
    },
    BetweenAfterLow {
        e_meta: Expr,
        val: SqliteValue,
        low_meta: Expr,
        high: ExprNode<'a>,
        high_meta: Expr,
        not: bool,
        truth_sought: Option<bool>,
    },
    BetweenApply {
        e_meta: Expr,
        val: SqliteValue,
        low_meta: Expr,
        lo: SqliteValue,
        high_meta: Expr,
        not: bool,
        truth_sought: Option<bool>,
    },

    // --- Case ---
    CaseAfterInlineBase {
        whens: VecDeque<(ExprNode<'a>, ExprNode<'a>)>,
        else_expr: Option<ExprNode<'a>>,
    },
    CaseAfterBaseVal {
        operand_meta: Expr,
        whens: VecDeque<(ExprNode<'a>, ExprNode<'a>)>,
        else_expr: Option<ExprNode<'a>>,
    },
    CaseSimpleAfterInlineWhen {
        operand_meta: Expr,
        base_val: SqliteValue,
        then_expr: ExprNode<'a>,
        remaining_whens: VecDeque<(ExprNode<'a>, ExprNode<'a>)>,
        else_expr: Option<ExprNode<'a>>,
    },
    CaseSimpleAfterWhenVal {
        operand_meta: Expr,
        base_val: SqliteValue,
        when_meta: Expr,
        then_expr: ExprNode<'a>,
        remaining_whens: VecDeque<(ExprNode<'a>, ExprNode<'a>)>,
        else_expr: Option<ExprNode<'a>>,
    },
    CaseSearchedAfterCond {
        then_expr: ExprNode<'a>,
        remaining_whens: VecDeque<(ExprNode<'a>, ExprNode<'a>)>,
        else_expr: Option<ExprNode<'a>>,
    },
    /// The CASE's last step: record its chosen branch's JSON subtype.
    CaseBranch(ArgSubtypeHint),

    // --- FunctionCall ---
    CoalesceNext {
        current_hint: ArgSubtypeHint,
        remaining: VecDeque<ExprNode<'a>>,
    },
    FuncArgs {
        name: String,
        arg_collation_name: Option<String>,
        current_hint: ArgSubtypeHint,
        remaining: VecDeque<(ExprNode<'a>, ArgSubtypeHint)>,
        vals: Vec<SqliteValue>,
        subtypes: SmallVec<[u32; 4]>,
    },

    // --- Like ---
    LikeAfterVal {
        inner_meta: Expr,
        pattern: ExprNode<'a>,
        escape: Option<ExprNode<'a>>,
        op: LikeOp,
        not: bool,
        pattern_collation: Option<String>,
    },
    LikeAfterPat {
        inner_meta: Expr,
        val: SqliteValue,
        escape: Option<ExprNode<'a>>,
        op: LikeOp,
        not: bool,
        pattern_collation: Option<String>,
    },
    LikeApply {
        inner_meta: Expr,
        val: SqliteValue,
        pat: SqliteValue,
        op: LikeOp,
        not: bool,
        pattern_collation: Option<String>,
    },

    // --- JsonAccess ---
    JsonAccessAfterInput {
        path: ExprNode<'a>,
        arrow: JsonArrow,
        collation_name: Option<String>,
    },
    JsonAccessApply {
        input: SqliteValue,
        arrow: JsonArrow,
        collation_name: Option<String>,
    },

    // --- Truthiness continuations ---
    TruthChain {
        is_and: bool,
        seeking_true: bool,
        remaining: VecDeque<ExprNode<'a>>,
        saw_null: bool,
    },
    TruthNot,
    /// The truth of `e IS [NOT] TRUE / FALSE` from the truth of `e`.
    TruthOfTruthTest {
        is_true: bool,
        is_not: bool,
    },
    TruthFromValue,

    // --- Scalar IN continuations ---
    InScalarAfterSubqueryRows {
        lhs_expr: ExprNode<'a>,
        memo_key: Option<usize>,
        not: bool,
        subquery_collation: Option<String>,
        in_comparison_affinity: Option<TypeAffinity>,
        view_steps: usize,
    },
    InScalarAfterLhsWithSubquery {
        rows: Arc<Vec<Row>>,
        memo_key: Option<usize>,
        not: bool,
        subquery_collation: Option<String>,
        in_comparison_affinity: Option<TypeAffinity>,
        is_subquery_set: bool,
    },
    InScalarAfterLhsWithList {
        list: Vec<ExprNode<'a>>,
        list_ptr: Option<usize>,
        not: bool,
        left_affinity: ExprAffinity,
        left_explicit_collation: Option<String>,
        left_effective_collation: Option<String>,
        has_non_binary_collation: bool,
        singleton_comparison: bool,
    },
    InScalarListNext {
        lhs_val: SqliteValue,
        lhs_is_null: bool,
        not: bool,
        left_affinity: ExprAffinity,
        left_explicit_collation: Option<String>,
        left_effective_collation: Option<String>,
        singleton_comparison: bool,
        collation_snapshot: CollationRegistry,
        current_item_collation: Option<String>,
        current_item_affinity: ExprAffinity,
        remaining: VecDeque<ExprNode<'a>>,
        saw_null: bool,
    },
}

/// The continuation and the first operand to evaluate of a BETWEEN node, as a
/// value or, with `truth_sought`, as a condition that seeks that truth.
fn enter_between(node: ExprNode<'_>, truth_sought: Option<bool>) -> (EvalCont<'_>, EvalWork<'_>) {
    let (x, low, high, not) = match node {
        ExprNode::Borrowed(Expr::Between {
            expr,
            low,
            high,
            not,
            ..
        }) => (
            ExprNode::Borrowed(expr),
            ExprNode::Borrowed(low),
            ExprNode::Borrowed(high),
            *not,
        ),
        ExprNode::Owned(Expr::Between {
            expr,
            low,
            high,
            not,
            ..
        }) => (
            ExprNode::Owned(*expr),
            ExprNode::Owned(*low),
            ExprNode::Owned(*high),
            not,
        ),
        _ => unreachable!("only a BETWEEN node is entered as one"),
    };
    let cont = EvalCont::BetweenAfterVal {
        e_meta: shallow_expr_meta(x.as_expr()),
        low_meta: shallow_expr_meta(low.as_expr()),
        high_meta: shallow_expr_meta(high.as_expr()),
        low,
        high,
        not,
        truth_sought,
    };
    (cont, enter_between_operand(x))
}

/// Evaluate an operand of a BETWEEN. A scalar subquery gives the affinity of
/// its result column to the comparison, so it becomes a bound value first,
/// from which `DeliverExpr` completes the continuation (bd-h4bns).
fn enter_between_operand(operand: ExprNode<'_>) -> EvalWork<'_> {
    if node_is_collated_subquery(&operand) {
        EvalWork::InlineOperand {
            expr: operand,
            allow_vector: false,
        }
    } else {
        EvalWork::EvalExpr(operand)
    }
}

/// Collects a same-operator `AND`/`OR` binary chain without cloning owned nodes.
///
/// Top-level AND conjuncts are separate filter terms. OR is one jump
/// expression, so an operand without a subquery runs before one that has it,
/// as in `collect_same_binary_op_operands_small` (bd-wok1f).
fn collect_same_binary_op_nodes(
    node: ExprNode<'_>,
    target_op: BinaryOp,
) -> VecDeque<ExprNode<'_>> {
    let reorder_or =
        target_op == BinaryOp::Or && expr_has_subquery_or_in_table(node.as_expr());
    let mut work = vec![node];
    let mut out = VecDeque::new();
    while let Some(current) = work.pop() {
        match split_same_binary_op(current, target_op) {
            Ok((left, right)) => {
                if reorder_or
                    && !right.as_expr().contains_subquery()
                    && left.as_expr().contains_subquery()
                {
                    work.push(left);
                    work.push(right);
                } else {
                    work.push(right);
                    work.push(left);
                }
            }
            Err(leaf) => out.push_back(leaf),
        }
    }
    out
}

/// Splits a same-op `BinaryOp` node into its `(left, right)` children without
/// cloning when owned. `Err` hands any other node back unchanged.
#[allow(clippy::result_large_err)]
fn split_same_binary_op(
    node: ExprNode<'_>,
    target_op: BinaryOp,
) -> std::result::Result<(ExprNode<'_>, ExprNode<'_>), ExprNode<'_>> {
    match node {
        ExprNode::Borrowed(Expr::BinaryOp {
            left, op, right, ..
        }) if *op == target_op => Ok((ExprNode::Borrowed(left), ExprNode::Borrowed(right))),
        ExprNode::Owned(Expr::BinaryOp {
            left, op, right, ..
        }) if op == target_op => Ok((ExprNode::Owned(*left), ExprNode::Owned(*right))),
        other => Err(other),
    }
}

/// Unwraps outer `Expr::Collate` nodes to check whether the core is a subquery.
fn node_is_collated_subquery(node: &ExprNode<'_>) -> bool {
    matches!(strip_collate_wrappers(node.as_expr()), Expr::Subquery(..))
}

impl Connection {
    /// Entry point replacing recursive `execute_expression_only_with_subqueries`.
    pub(super) async fn execute_expression_only_with_subqueries_iter(
        &self,
        select: &SelectStatement,
        params: Option<&[SqliteValue]>,
    ) -> Result<Vec<Row>> {
        // Preserve per-row reuse within this statement without allowing an
        // allocator-reused list address to alias a prior statement's cache.
        self.precomputed_in_sets.borrow_mut().clear();
        let original_order_by = if select.order_by.is_empty() {
            Vec::new()
        } else {
            select.order_by.clone()
        };
        let bound = bind_placeholders_in_select_for_fallback(select, params)?;
        let empty_row: Vec<SqliteValue> = Vec::new();
        let empty_col_map: Vec<(String, String, bool)> = Vec::new();
        match self
            .run_expr_eval_trampoline(
                EvalWork::EnterSelect {
                    select: Box::new(bound),
                    original_order_by,
                    bind_outer_params: false,
                },
                &empty_row,
                &empty_col_map,
                None,
                0,
            )
            .await?
        {
            TrampolineResult::Rows(rows) => Ok(rows),
            _ => Err(FrankenError::Internal(
                "expression-only trampoline returned unexpected variant".to_owned(),
            )),
        }
    }

    /// Entry point replacing recursive `eval_expr_with_subqueries`.
    pub(super) async fn eval_expr_with_subqueries_iter(
        &self,
        expr: &Expr,
        row: &[SqliteValue],
        col_map: &[(String, String, bool)],
        params: Option<&[SqliteValue]>,
    ) -> Result<SqliteValue> {
        match self
            .run_expr_eval_trampoline(
                EvalWork::EvalExpr(ExprNode::Borrowed(expr)),
                row,
                col_map,
                params,
                0,
            )
            .await?
        {
            TrampolineResult::Value(val) => Ok(val),
            _ => Err(FrankenError::Internal(
                "expression trampoline returned unexpected variant".to_owned(),
            )),
        }
    }

    /// Entry point replacing recursive `eval_expr_truthiness`.
    pub(super) async fn eval_expr_truthiness_iter(
        &self,
        expr: &Expr,
        seeking_true: bool,
        row: &[SqliteValue],
        col_map: &[(String, String, bool)],
        params: Option<&[SqliteValue]>,
    ) -> Result<Option<bool>> {
        match self
            .run_expr_eval_trampoline(
                EvalWork::EvalTruth {
                    expr: ExprNode::Borrowed(expr),
                    seeking_true,
                },
                row,
                col_map,
                params,
                0,
            )
            .await?
        {
            TrampolineResult::Truth(truth) => Ok(truth),
            _ => Err(FrankenError::Internal(
                "truthiness trampoline returned unexpected variant".to_owned(),
            )),
        }
    }

    /// Precomputes the column count and donor affinities that
    /// `materialize_scalar_subquery_in_operand` needs, before consuming the
    /// subquery `SelectStatement`.
    fn precompute_scalar_subquery_operand_donor(
        &self,
        subquery: &SelectStatement,
        span: Span,
    ) -> PrecomputedScalarOperandDonor {
        let mut expected = self.select_result_column_count(subquery, &[], &mut Vec::new());
        let donor_metadata = self.resolve_in_rhs_donor_metadata(subquery);
        if expected == 0 {
            expected = donor_metadata.columns.len().max(1);
        }
        let scalar_fallback_affinity = (expected == 1)
            .then(|| {
                let schemas = self.schema.borrow().clone();
                self.scalar_subquery_result_affinity_for_connection(subquery, &schemas)
            })
            .flatten();
        let affinities = (0..expected)
            .map(|index| {
                donor_metadata
                    .columns
                    .get(index)
                    .and_then(|column| column.affinity)
                    .or(scalar_fallback_affinity)
            })
            .collect();
        PrecomputedScalarOperandDonor {
            expected,
            affinities,
            span,
        }
    }

    /// Checks whether `select` (after flattening any simple view wrappers) can
    /// be evaluated directly on the expression-only heap trampoline without
    /// re-entering `execute_statement`.
    ///
    /// Returns `Ok(Ok((inline_select, view_steps)))` when inlineable, or
    /// `Ok(Err(original_select))` (with zero cloning on the non-view path) when
    /// the subquery requires full statement dispatch (tables, CTEs, compounds,
    /// windows, aggregates, attached schemas, etc.).
    fn try_prepare_inline_expression_only_select(
        &self,
        mut select: SelectStatement,
        current_view_depth: usize,
        steps: &mut usize,
    ) -> Result<std::result::Result<(SelectStatement, usize), SelectStatement>> {
        if select.with.is_some() || !select.body.compounds.is_empty() {
            return Ok(Err(select));
        }

        let mut view_steps = 0_usize;
        let mut original_before_views: Option<SelectStatement> = None;
        while select.with.is_none()
            && select.body.compounds.is_empty()
            && self.has_view_references(&select)
        {
            self.checkpoint_bounded_work(steps)?;
            if current_view_depth.saturating_add(view_steps) >= MAX_VIEW_NESTING_DEPTH {
                return Err(FrankenError::ViewNestingTooDeep {
                    max: MAX_VIEW_NESTING_DEPTH,
                });
            }
            if original_before_views.is_none() {
                original_before_views = Some(select.clone());
            }
            let Some(flattened) = self.flatten_simple_view_select(&select) else {
                return Ok(Err(original_before_views.unwrap_or(select)));
            };
            select = flattened;
            view_steps = view_steps.saturating_add(1);
        }

        if select.with.is_some()
            || !select.body.compounds.is_empty()
            || self.has_view_references(&select)
            || !is_expression_only_select(&select)
            || expression_only_has_window_functions(&select)
            || has_group_by(&select)
            || self.has_implicit_aggregation_with_registry(&select)
            || self.has_custom_implicit_aggregation_with_registry(&select)
        {
            return Ok(Err(original_before_views.unwrap_or(select)));
        }
        // VALUES with DISTINCT requires deduplication; defer to full dispatch.
        if matches!(&select.body.select, SelectCore::Values(_)) && is_distinct_select(&select) {
            return Ok(Err(original_before_views.unwrap_or(select)));
        }

        let has_where = matches!(
            &select.body.select,
            SelectCore::Select {
                where_clause: Some(_),
                ..
            }
        );
        if has_where
            && (select_has_foldable_filter_never_true_and(&select)
                || select_has_foldable_filter_absorbing_true_or(&select))
        {
            fold_select_filters_never_true(&mut select);
            fold_select_filters_absorbing_true_or(&mut select);
        }
        if !select.order_by.is_empty() {
            if let Some(rewritten) = self.substitute_order_by_result_aliases(&select) {
                select = rewritten;
            }
            self.validate_select_ordinals_and_hints(&select)?;
        }
        if view_steps > 0 {
            self.validate_select_aggregate_window_misuse(&select)?;
        }
        validate_limit_offset_lossless(&select)?;
        if let SelectCore::Select {
            from: None,
            having: Some(_),
            ..
        } = &select.body.select
        {
            return Err(FrankenError::FunctionError(
                "HAVING clause on a non-aggregate query".to_owned(),
            ));
        }
        Ok(Ok((select, view_steps)))
    }

    async fn execute_nested_subquery_select(
        &self,
        select: SelectStatement,
        params: Option<&[SqliteValue]>,
        bypass_compiled_cache: bool,
    ) -> Result<Vec<Row>> {
        let _cache_guard =
            BoolCellRestoreGuard::new(&self.bypass_compiled_cache, bypass_compiled_cache);
        if self.skip_statement_memdb_refresh.get()
            && matches!(
                &select.body.select,
                SelectCore::Select { from: Some(_), .. }
            )
        {
            Box::pin(self.execute_select_via_memdb_fallback(&select, params)).await
        } else {
            self.execute_statement(&Statement::Select(select), params)
                .await
        }
    }

    fn remember_in_subquery_memo(&self, memo_key: Option<usize>, value: &SqliteValue) {
        if let Some(key) = memo_key
            && let Some(slot) = self
                .in_subquery_memo
                .borrow_mut()
                .last_mut()
                .and_then(|scope| scope.values.get_mut(&key))
        {
            *slot = Some(value.clone());
        }
    }

    fn resolve_single_collation(
        &self,
        collation_name: Option<&str>,
    ) -> Result<Option<Arc<dyn CollationFunction>>> {
        collation_name
            .map(|name| {
                self.collation_registry
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .find(name)
                    .ok_or_else(|| {
                        FrankenError::function_error(format!("no such collation sequence: {name}"))
                    })
            })
            .transpose()
    }

    fn resolve_in_list_item_collation(
        &self,
        list_expr: &Expr,
        col_map: &[(String, String, bool)],
        left_explicit_collation: Option<&str>,
        left_effective_collation: Option<&str>,
        singleton_comparison: bool,
    ) -> Option<String> {
        left_explicit_collation
            .map(str::to_owned)
            .or_else(|| {
                singleton_comparison
                    .then(|| operand_explicit_collation(list_expr).map(str::to_owned))
                    .flatten()
            })
            .or_else(|| left_effective_collation.map(str::to_owned))
            .or_else(|| {
                singleton_comparison
                    .then(|| {
                        if current_join_eval_collation_context_ptr() != 0 {
                            join_expr_defining_collation(list_expr, col_map)
                        } else {
                            let schema = self.schema.borrow();
                            resolve_operand_collation(list_expr, &schema)
                        }
                    })
                    .flatten()
            })
    }

    #[allow(clippy::too_many_lines)]
    async fn run_expr_eval_trampoline<'a>(
        &self,
        initial: EvalWork<'a>,
        outer_row: &[SqliteValue],
        outer_col_map: &[(String, String, bool)],
        outer_params: Option<&[SqliteValue]>,
        initial_view_depth: usize,
    ) -> Result<TrampolineResult> {
        const EMPTY_ROW: &[SqliteValue] = &[];
        const EMPTY_COL_MAP: &[(String, String, bool)] = &[];

        let mut conts: Vec<EvalCont<'a>> = Vec::new();
        let mut work = initial;
        let mut select_depth = 0_usize;
        let mut view_depth = initial_view_depth;
        let mut steps = 0_usize;

        loop {
            self.checkpoint_bounded_work(&mut steps)?;
            let active_row = if select_depth == 0 {
                outer_row
            } else {
                EMPTY_ROW
            };
            let active_col_map = if select_depth == 0 {
                outer_col_map
            } else {
                EMPTY_COL_MAP
            };
            let active_params = if select_depth == 0 {
                outer_params
            } else {
                None
            };

            match work {
                EvalWork::EnterSelect {
                    select,
                    original_order_by,
                    bind_outer_params,
                } => {
                    let mut bound = if bind_outer_params && active_params.is_some() {
                        bind_placeholders_in_select_for_fallback(&select, active_params)?
                    } else {
                        *select
                    };
                    validate_fromless_projection_shape(&bound)?;
                    let resolved_where_clause = match &bound.body.select {
                        SelectCore::Select {
                            columns,
                            where_clause: Some(predicate),
                            ..
                        } => Some(self.resolve_fromless_aliases(
                            predicate, columns, false, "WHERE",
                        )?),
                        SelectCore::Select {
                            where_clause: None, ..
                        }
                        | SelectCore::Values(_) => None,
                    };
                    if !self.in_trigger_program()
                        && resolved_where_clause
                            .as_ref()
                            .is_some_and(where_expr_codes_raise)
                    {
                        return Err(FrankenError::FunctionError(
                            fsqlite_vdbe::RAISE_OUTSIDE_TRIGGER_PROGRAM.to_owned(),
                        ));
                    }
                    let resolved_limit = match bound.limit.as_ref() {
                        None => None,
                        Some(limit_clause) => {
                            if let Some(lim) = eval_constant_limit_integer(&limit_clause.limit) {
                                if lim == 0 {
                                    Some(ResolvedExpressionLimit {
                                        limit: 0,
                                        offset: 0,
                                    })
                                } else {
                                    match limit_clause.offset.as_ref() {
                                        None => Some(ResolvedExpressionLimit {
                                            limit: lim,
                                            offset: 0,
                                        }),
                                        Some(off_expr) => {
                                            if let Some(off) =
                                                eval_constant_limit_integer(off_expr)
                                            {
                                                Some(ResolvedExpressionLimit {
                                                    limit: lim,
                                                    offset: off,
                                                })
                                            } else {
                                                self.resolve_expression_only_limit(&bound, None)
                                                    .await?
                                            }
                                        }
                                    }
                                }
                            } else {
                                self.resolve_expression_only_limit(&bound, None).await?
                            }
                        }
                    };
                    if !original_order_by.is_empty() {
                        self.validate_expression_only_order_shape(
                            &bound,
                            &original_order_by,
                            resolved_limit.is_some_and(|limit| limit.limit == 0),
                        )
                        .await?;
                    }
                    if resolved_limit.is_some_and(|limit| limit.limit == 0) {
                        work = EvalWork::DeliverRows(Vec::new());
                        continue;
                    }

                    let order_select = if original_order_by.is_empty() {
                        None
                    } else {
                        Some(Box::new(bound.clone()))
                    };
                    let postprocess = SelectPostprocessMeta {
                        order_select,
                        original_order_by,
                        resolved_limit,
                    };

                    select_depth = select_depth.saturating_add(1);
                    let select_core = std::mem::replace(
                        &mut bound.body.select,
                        SelectCore::Values(fsqlite_ast::ValuesClause::new(Vec::new())),
                    );
                    match select_core {
                        SelectCore::Values(value_rows) => {
                            let rows_vec = value_rows.into_rows();
                            let Some(first_row) = rows_vec.first() else {
                                return Err(FrankenError::ParseError {
                                    offset: 0,
                                    detail: "VALUES must include at least one row".to_owned(),
                                });
                            };
                            if first_row.is_empty() {
                                return Err(FrankenError::ParseError {
                                    offset: 0,
                                    detail: "VALUES row must include at least one expression"
                                        .to_owned(),
                                });
                            }
                            let output_width = first_row.len();
                            for row in &rows_vec {
                                if row.len() != output_width {
                                    return Err(FrankenError::ParseError {
                                        offset: 0,
                                        detail: "VALUES rows must have matching column counts"
                                            .to_owned(),
                                    });
                                }
                            }
                            let total_rows = rows_vec.len();
                            let mut remaining_rows = VecDeque::from(rows_vec);
                            let mut current_row_exprs = VecDeque::from(
                                remaining_rows.pop_front().expect("first VALUES row exists"),
                            );
                            let first_expr = current_row_exprs
                                .pop_front()
                                .expect("VALUES row is non-empty");
                            conts.push(EvalCont::SelectValuesNext {
                                remaining_rows,
                                current_row_exprs,
                                current_values: Vec::with_capacity(output_width),
                                completed_rows: Vec::with_capacity(total_rows),
                                output_width,
                                postprocess,
                            });
                            work = EvalWork::EvalExpr(ExprNode::Owned(first_expr));
                        }
                        SelectCore::Select { columns, .. } => {
                            if let Some(predicate) = resolved_where_clause {
                                conts.push(EvalCont::SelectAfterWhere {
                                    columns,
                                    postprocess,
                                });
                                work = EvalWork::EvalTruth {
                                    expr: ExprNode::Owned(predicate),
                                    seeking_true: true,
                                };
                            } else {
                                work = start_select_columns(
                                    columns,
                                    postprocess,
                                    &mut conts,
                                    &mut select_depth,
                                    self,
                                )
                                .await?;
                            }
                        }
                    }
                }

                EvalWork::EvalExpr(node) => {
                    let memo_key = if select_depth == 0 {
                        node.stable_ptr()
                    } else {
                        None
                    };
                    if let Some(key) = memo_key
                        && matches!(node.as_expr(), Expr::Subquery(..) | Expr::Exists { .. })
                        && let Some(Some(value)) = self
                            .in_subquery_memo
                            .borrow()
                            .last()
                            .and_then(|scope| scope.values.get(&key))
                    {
                        work = EvalWork::DeliverValue(value.clone());
                        continue;
                    }

                    match node {
                        ExprNode::Borrowed(Expr::Subquery(sub, _)) => {
                            let mut sub_clone = sub.as_ref().clone();
                            let need_outer_sub = !active_row.is_empty() || !active_col_map.is_empty();
                            if need_outer_sub {
                                self.substitute_outer_refs_for_current_schema(
                                    &mut sub_clone,
                                    active_row,
                                    active_col_map,
                                    None,
                                );
                            }
                            self.validate_select_column_references(&sub_clone)?;
                            self.validate_scalar_subquery_column_count(&sub_clone)?;
                            self.flatten_correlated_probe_source(&mut sub_clone);
                            self.relax_correlated_exists_equalities_for_seek(&mut sub_clone);
                            self.limit_probe_to_its_first_row(&mut sub_clone);
                            let order_by = if sub_clone.order_by.is_empty() {
                                Vec::new()
                            } else {
                                sub_clone.order_by.clone()
                            };
                            match self.try_prepare_inline_expression_only_select(
                                sub_clone,
                                view_depth,
                                &mut steps,
                            )? {
                                Ok((inline_sel, vsteps)) => {
                                    view_depth = view_depth.saturating_add(vsteps);
                                    conts.push(EvalCont::FinishScalarSubquery {
                                        memo_key,
                                        view_steps: vsteps,
                                    });
                                    work = EvalWork::EnterSelect {
                                        select: Box::new(inline_sel),
                                        original_order_by: order_by,
                                        bind_outer_params: true,
                                    };
                                }
                                Err(sub_clone) => {
                                    let bypass =
                                        !nested_exists_reuses_compiled_program(&sub_clone);
                                    let rows = self
                                        .execute_nested_subquery_select(
                                            sub_clone,
                                            active_params,
                                            bypass,
                                        )
                                        .await?;
                                    let value = rows
                                        .into_iter()
                                        .next()
                                        .and_then(|r| r.values.into_iter().next())
                                        .unwrap_or(SqliteValue::Null);
                                    self.remember_in_subquery_memo(memo_key, &value);
                                    work = EvalWork::DeliverValue(value);
                                }
                            }
                        }
                        ExprNode::Owned(Expr::Subquery(sub, _)) => {
                            let mut sub_owned = *sub;
                            self.validate_scalar_subquery_column_count(&sub_owned)?;
                            self.flatten_correlated_probe_source(&mut sub_owned);
                            self.relax_correlated_exists_equalities_for_seek(&mut sub_owned);
                            self.limit_probe_to_its_first_row(&mut sub_owned);
                            let order_by = if sub_owned.order_by.is_empty() {
                                Vec::new()
                            } else {
                                sub_owned.order_by.clone()
                            };
                            match self.try_prepare_inline_expression_only_select(
                                sub_owned,
                                view_depth,
                                &mut steps,
                            )? {
                                Ok((inline_sel, vsteps)) => {
                                    view_depth = view_depth.saturating_add(vsteps);
                                    conts.push(EvalCont::FinishScalarSubquery {
                                        memo_key: None,
                                        view_steps: vsteps,
                                    });
                                    work = EvalWork::EnterSelect {
                                        select: Box::new(inline_sel),
                                        original_order_by: order_by,
                                        bind_outer_params: false,
                                    };
                                }
                                Err(sub_owned) => {
                                    let bypass =
                                        !nested_exists_reuses_compiled_program(&sub_owned);
                                    let rows = self
                                        .execute_nested_subquery_select(sub_owned, None, bypass)
                                        .await?;
                                    let value = rows
                                        .into_iter()
                                        .next()
                                        .and_then(|r| r.values.into_iter().next())
                                        .unwrap_or(SqliteValue::Null);
                                    work = EvalWork::DeliverValue(value);
                                }
                            }
                        }
                        ExprNode::Borrowed(Expr::Exists { subquery, not, .. }) => {
                            if let Some(probe_result) = self.try_direct_exists_probe(
                                subquery,
                                *not,
                                active_row,
                                active_col_map,
                            ) {
                                work = EvalWork::DeliverValue(probe_result?);
                                continue;
                            }
                            if let Some(scanned) = self.try_templated_scan_exists_probe(
                                subquery,
                                active_row,
                                active_col_map,
                            ) {
                                let exists = scanned?;
                                let truth = if *not { !exists } else { exists };
                                work = EvalWork::DeliverValue(SqliteValue::Integer(i64::from(
                                    truth,
                                )));
                                continue;
                            }
                            let mut sub_clone = subquery.as_ref().clone();
                            if !active_row.is_empty() || !active_col_map.is_empty() {
                                self.substitute_outer_refs_for_current_schema(
                                    &mut sub_clone,
                                    active_row,
                                    active_col_map,
                                    None,
                                );
                            }
                            strip_exists_subquery_projection(&mut sub_clone);
                            if let Some(scanned) = self.try_scan_correlated_exists_probe(&sub_clone)
                            {
                                let exists = scanned?;
                                let truth = if *not { !exists } else { exists };
                                work = EvalWork::DeliverValue(SqliteValue::Integer(i64::from(
                                    truth,
                                )));
                                continue;
                            }
                            self.flatten_correlated_probe_source(&mut sub_clone);
                            self.relax_correlated_exists_equalities_for_seek(&mut sub_clone);
                            self.limit_probe_to_its_first_row(&mut sub_clone);
                            let order_by = if sub_clone.order_by.is_empty() {
                                Vec::new()
                            } else {
                                sub_clone.order_by.clone()
                            };
                            match self.try_prepare_inline_expression_only_select(
                                sub_clone,
                                view_depth,
                                &mut steps,
                            )? {
                                Ok((inline_sel, vsteps)) => {
                                    view_depth = view_depth.saturating_add(vsteps);
                                    conts.push(EvalCont::FinishExists {
                                        not: *not,
                                        memo_key,
                                        view_steps: vsteps,
                                    });
                                    work = EvalWork::EnterSelect {
                                        select: Box::new(inline_sel),
                                        original_order_by: order_by,
                                        bind_outer_params: true,
                                    };
                                }
                                Err(sub_clone) => {
                                    let bypass =
                                        !nested_exists_reuses_compiled_program(&sub_clone);
                                    let rows = self
                                        .execute_nested_subquery_select(
                                            sub_clone,
                                            active_params,
                                            bypass,
                                        )
                                        .await?;
                                    let exists = !rows.is_empty();
                                    let truth = if *not { !exists } else { exists };
                                    let val = SqliteValue::Integer(i64::from(truth));
                                    self.remember_in_subquery_memo(memo_key, &val);
                                    work = EvalWork::DeliverValue(val);
                                }
                            }
                        }
                        ExprNode::Owned(Expr::Exists { subquery, not, .. }) => {
                            let mut sub_owned = *subquery;
                            strip_exists_subquery_projection(&mut sub_owned);
                            if let Some(scanned) = self.try_scan_correlated_exists_probe(&sub_owned)
                            {
                                let exists = scanned?;
                                let truth = if not { !exists } else { exists };
                                work = EvalWork::DeliverValue(SqliteValue::Integer(i64::from(
                                    truth,
                                )));
                                continue;
                            }
                            self.flatten_correlated_probe_source(&mut sub_owned);
                            self.relax_correlated_exists_equalities_for_seek(&mut sub_owned);
                            self.limit_probe_to_its_first_row(&mut sub_owned);
                            let order_by = if sub_owned.order_by.is_empty() {
                                Vec::new()
                            } else {
                                sub_owned.order_by.clone()
                            };
                            match self.try_prepare_inline_expression_only_select(
                                sub_owned,
                                view_depth,
                                &mut steps,
                            )? {
                                Ok((inline_sel, vsteps)) => {
                                    view_depth = view_depth.saturating_add(vsteps);
                                    conts.push(EvalCont::FinishExists {
                                        not,
                                        memo_key: None,
                                        view_steps: vsteps,
                                    });
                                    work = EvalWork::EnterSelect {
                                        select: Box::new(inline_sel),
                                        original_order_by: order_by,
                                        bind_outer_params: false,
                                    };
                                }
                                Err(sub_owned) => {
                                    let bypass =
                                        !nested_exists_reuses_compiled_program(&sub_owned);
                                    let rows = self
                                        .execute_nested_subquery_select(sub_owned, None, bypass)
                                        .await?;
                                    let exists = !rows.is_empty();
                                    let truth = if not { !exists } else { exists };
                                    work = EvalWork::DeliverValue(SqliteValue::Integer(i64::from(
                                        truth,
                                    )));
                                }
                            }
                        }
                        node if matches!(node.as_expr(), Expr::Placeholder(_, _)) => {
                            let Expr::Placeholder(placeholder, _) = node.as_expr() else {
                                unreachable!()
                            };
                            let val = eval_numbered_placeholder_param(placeholder, active_params)?;
                            work = EvalWork::DeliverValue(val);
                        }
                        node if matches!(node.as_expr(), Expr::BinaryOp { .. }) => {
                            let op = match node.as_expr() {
                                Expr::BinaryOp { op, .. } => *op,
                                _ => unreachable!(),
                            };
                            // IS TRUE / IS FALSE / IS NOT TRUE / IS NOT FALSE
                            let truth_expected = match node.as_expr() {
                                Expr::BinaryOp { right, .. } => op.truth_test(right),
                                _ => None,
                            };
                            if let Some(expected) = truth_expected {
                                let (left_node, _) = split_same_binary_op(node, op)
                                    .unwrap_or_else(|_| unreachable!());
                                conts.push(EvalCont::TruthTest { expected, op });
                                work = EvalWork::EvalExpr(left_node);
                                continue;
                            }
                            if matches!(op, BinaryOp::And | BinaryOp::Or) {
                                if expr_folds_to_integer_zero_via_and(node.as_expr()) {
                                    work = EvalWork::DeliverValue(SqliteValue::Integer(0));
                                    continue;
                                }
                                // Stock codes only what sqlite3ExprSimplifiedAndOr keeps,
                                // then `OP_And r, r, r` for its truth value: a dropped
                                // operand never runs (`json_extract('bare', '$.a') OR 1`
                                // is 1, `FALSE AND E` is 0).
                                if let Some(kept) = node.simplified_and_or() {
                                    conts.push(EvalCont::AndOrTruthValue);
                                    work = EvalWork::EvalExpr(kept);
                                    continue;
                                }
                                let has_subqueries = expr_has_subquery_or_in_table(node.as_expr());
                                let mut pending = Vec::new();
                                let mut next = node;
                                loop {
                                    match split_same_binary_op(next, op) {
                                        Ok((left_n, right_n)) => {
                                            let swap = has_subqueries
                                                && !right_n.as_expr().contains_subquery()
                                                && left_n.as_expr().contains_subquery();
                                            let (first, second) = if swap {
                                                (right_n, left_n)
                                            } else {
                                                (left_n, right_n)
                                            };
                                            pending.push((second, None));
                                            next = first;
                                        }
                                        Err(leaf) => {
                                            next = leaf;
                                            break;
                                        }
                                    }
                                }
                                conts.push(EvalCont::BoolChain {
                                    op,
                                    has_subqueries,
                                    pending,
                                });
                                work = EvalWork::EvalExpr(next);
                                continue;
                            }
                            let (left_sub, right_sub, left_row_sub, right_row_sub, left_is_rv, right_is_rv) = {
                                let Expr::BinaryOp { left, right, .. } = node.as_expr() else {
                                    unreachable!()
                                };
                                (
                                    matches!(left.as_ref(), Expr::Subquery(..)),
                                    matches!(right.as_ref(), Expr::Subquery(..)),
                                    expr_is_row_value_with_subquery_element(left),
                                    expr_is_row_value_with_subquery_element(right),
                                    matches!(left.as_ref(), Expr::RowValue(..)),
                                    matches!(right.as_ref(), Expr::RowValue(..)),
                                )
                            };
                            if left_sub || right_sub || left_row_sub || right_row_sub {
                                let allow_vector_left = right_is_rv || right_sub;
                                let allow_vector_right = left_is_rv || left_sub;
                                let (left_node, right_node) = split_same_binary_op(node, op)
                                    .unwrap_or_else(|_| unreachable!());
                                let left_needs_inline = left_sub || left_row_sub;
                                let right_needs_inline = right_sub || right_row_sub;
                                if left_needs_inline {
                                    conts.push(EvalCont::BinaryOpAfterInlineLeft {
                                        op,
                                        right: right_node,
                                        right_needs_inline,
                                        allow_vector_right,
                                    });
                                    work = EvalWork::InlineOperand {
                                        expr: left_node,
                                        allow_vector: allow_vector_left,
                                    };
                                } else {
                                    conts.push(EvalCont::BinaryOpAfterInlineRight {
                                        op,
                                        left_inlined: left_node,
                                    });
                                    work = EvalWork::InlineOperand {
                                        expr: right_node,
                                        allow_vector: allow_vector_right,
                                    };
                                }
                                continue;
                            }
                            if (left_is_rv || right_is_rv)
                                && matches!(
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
                            {
                                let Expr::BinaryOp { left, right, .. } = node.as_expr() else {
                                    unreachable!()
                                };
                                let val = eval_join_row_value_comparison(
                                    left,
                                    op,
                                    right,
                                    active_row,
                                    active_col_map,
                                )?;
                                work = EvalWork::DeliverValue(val);
                                continue;
                            }
                            let is_cmp = matches!(
                                op,
                                BinaryOp::Eq
                                    | BinaryOp::Ne
                                    | BinaryOp::Lt
                                    | BinaryOp::Le
                                    | BinaryOp::Gt
                                    | BinaryOp::Ge
                                    | BinaryOp::Is
                                    | BinaryOp::IsNot
                            );
                            let (left_node, right_node) = split_same_binary_op(node, op)
                                .unwrap_or_else(|_| unreachable!());
                            let left_meta =
                                is_cmp.then(|| shallow_expr_meta(left_node.as_expr()));
                            let right_meta =
                                is_cmp.then(|| shallow_expr_meta(right_node.as_expr()));
                            conts.push(EvalCont::BinaryOpAfterLeft {
                                op,
                                right: right_node,
                                left_meta,
                                right_meta,
                            });
                            work = EvalWork::EvalExpr(left_node);
                        }
                        ExprNode::Borrowed(Expr::UnaryOp { op, expr: inner, .. }) => {
                            if let Some(value) = op.fold_literal_negation(inner) {
                                work = EvalWork::DeliverValue(value);
                                continue;
                            }
                            conts.push(EvalCont::UnaryOp(*op));
                            work = EvalWork::EvalExpr(ExprNode::Borrowed(inner));
                        }
                        ExprNode::Owned(Expr::UnaryOp { op, expr: inner, .. }) => {
                            if let Some(value) = op.fold_literal_negation(&inner) {
                                work = EvalWork::DeliverValue(value);
                                continue;
                            }
                            conts.push(EvalCont::UnaryOp(op));
                            work = EvalWork::EvalExpr(ExprNode::Owned(*inner));
                        }
                        ExprNode::Borrowed(Expr::IsNull {
                            expr: inner, not, ..
                        }) => {
                            conts.push(EvalCont::IsNull { not: *not });
                            work = EvalWork::EvalExpr(ExprNode::Borrowed(inner));
                        }
                        ExprNode::Owned(Expr::IsNull {
                            expr: inner, not, ..
                        }) => {
                            conts.push(EvalCont::IsNull { not });
                            work = EvalWork::EvalExpr(ExprNode::Owned(*inner));
                        }
                        ExprNode::Borrowed(Expr::Cast {
                            expr: inner,
                            type_name,
                            ..
                        }) => {
                            conts.push(EvalCont::Cast(type_name.cast_affinity()));
                            work = EvalWork::EvalExpr(ExprNode::Borrowed(inner));
                        }
                        ExprNode::Owned(Expr::Cast {
                            expr: inner,
                            type_name,
                            ..
                        }) => {
                            conts.push(EvalCont::Cast(type_name.cast_affinity()));
                            work = EvalWork::EvalExpr(ExprNode::Owned(*inner));
                        }
                        ExprNode::Borrowed(Expr::Collate { expr: inner, .. }) => {
                            work = EvalWork::EvalExpr(ExprNode::Borrowed(inner));
                        }
                        ExprNode::Owned(Expr::Collate { expr: inner, .. }) => {
                            work = EvalWork::EvalExpr(ExprNode::Owned(*inner));
                        }
                        ExprNode::Borrowed(Expr::Raise {
                            action, message, ..
                        }) => match message.as_deref() {
                            Some(msg_expr) => {
                                conts.push(EvalCont::Raise(*action));
                                work = EvalWork::EvalExpr(ExprNode::Borrowed(msg_expr));
                            }
                            None => return Err(fsqlite_vdbe::raise_error(*action, String::new())),
                        },
                        ExprNode::Owned(Expr::Raise {
                            action, message, ..
                        }) => match message {
                            Some(msg_expr) => {
                                conts.push(EvalCont::Raise(action));
                                work = EvalWork::EvalExpr(ExprNode::Owned(*msg_expr));
                            }
                            None => return Err(fsqlite_vdbe::raise_error(action, String::new())),
                        },
                        node if matches!(node.as_expr(), Expr::Between { .. }) => {
                            let (cont, first) = enter_between(node, None);
                            conts.push(cont);
                            work = first;
                        }
                        node if matches!(node.as_expr(), Expr::Case { .. }) => {
                            let (operand_opt, whens, else_opt) = match node {
                                ExprNode::Borrowed(Expr::Case {
                                    operand,
                                    whens,
                                    else_expr,
                                    ..
                                }) => (
                                    operand.as_deref().map(ExprNode::Borrowed),
                                    whens
                                        .iter()
                                        .map(|(w, t)| {
                                            (ExprNode::Borrowed(w), ExprNode::Borrowed(t))
                                        })
                                        .collect::<VecDeque<_>>(),
                                    else_expr.as_deref().map(ExprNode::Borrowed),
                                ),
                                ExprNode::Owned(Expr::Case {
                                    operand,
                                    whens,
                                    else_expr,
                                    ..
                                }) => (
                                    operand.map(|e| ExprNode::Owned(*e)),
                                    whens
                                        .into_iter()
                                        .map(|(w, t)| (ExprNode::Owned(w), ExprNode::Owned(t)))
                                        .collect::<VecDeque<_>>(),
                                    else_expr.map(|e| ExprNode::Owned(*e)),
                                ),
                                _ => unreachable!(),
                            };
                            if let Some(operand_node) = operand_opt {
                                if node_is_collated_subquery(&operand_node) {
                                    conts.push(EvalCont::CaseAfterInlineBase {
                                        whens,
                                        else_expr: else_opt,
                                    });
                                    work = EvalWork::InlineOperand {
                                        expr: operand_node,
                                        allow_vector: false,
                                    };
                                } else {
                                    let operand_meta = shallow_expr_meta(operand_node.as_expr());
                                    conts.push(EvalCont::CaseAfterBaseVal {
                                        operand_meta,
                                        whens,
                                        else_expr: else_opt,
                                    });
                                    work = EvalWork::EvalExpr(operand_node);
                                }
                            } else {
                                work = advance_case_searched(whens, else_opt, &mut conts);
                            }
                        }
                        node if matches!(node.as_expr(), Expr::FunctionCall { .. }) => {
                            let (name_str, args_ref) = match node.as_expr() {
                                Expr::FunctionCall { name, args, .. } => (name.as_str(), args),
                                _ => unreachable!(),
                            };
                            let application_kind = self.application_function_kind(
                                name_str,
                                aggregate_args_len_for_lookup(args_ref),
                            );
                            let is_coalesce = application_kind.is_none()
                                && matches!(args_ref, FunctionArgs::List(exprs) if is_inline_coalesce_call(name_str, exprs.len()));
                            if !is_coalesce && application_kind.is_none() {
                                if let Some(result) = try_eval_fts5_aux_function(
                                    name_str,
                                    args_ref,
                                    active_row,
                                    active_col_map,
                                ) {
                                    work = EvalWork::DeliverValue(result?);
                                    continue;
                                }
                                if fts5_aux_function_requires_context(
                                    name_str,
                                    args_ref,
                                    active_row,
                                    active_col_map,
                                ) {
                                    return Err(FrankenError::function_error(format!(
                                        "unable to use function {name_str} in the requested context",
                                    )));
                                }
                            }
                            let arg_collation_name = if is_coalesce {
                                None
                            } else {
                                function_argument_collation(args_ref, active_col_map)
                            };
                            let (fn_name, arg_nodes) = match node {
                                ExprNode::Borrowed(Expr::FunctionCall { name, args, .. }) => {
                                    let items = match args {
                                        FunctionArgs::Star => VecDeque::new(),
                                        FunctionArgs::List(list) => list
                                            .iter()
                                            .map(|e| {
                                                (
                                                    ExprNode::Borrowed(e),
                                                    ArgSubtypeHint::from_expr(e),
                                                )
                                            })
                                            .collect(),
                                    };
                                    (name.clone(), items)
                                }
                                ExprNode::Owned(Expr::FunctionCall { name, args, .. }) => {
                                    let items = match args {
                                        FunctionArgs::Star => VecDeque::new(),
                                        FunctionArgs::List(list) => list
                                            .into_iter()
                                            .map(|e| {
                                                let hint = ArgSubtypeHint::from_expr(&e);
                                                (ExprNode::Owned(e), hint)
                                            })
                                            .collect(),
                                    };
                                    (name, items)
                                }
                                _ => unreachable!(),
                            };

                            if is_coalesce {
                                let mut exprs: VecDeque<(ExprNode<'a>, ArgSubtypeHint)> = arg_nodes;
                                if let Some((first_arg, first_hint)) = exprs.pop_front() {
                                    LAST_VARYING_RESULT_SUBTYPE.with(|cell| cell.set(0));
                                    let remaining =
                                        exprs.into_iter().map(|(e, _)| e).collect::<VecDeque<_>>();
                                    conts.push(EvalCont::CoalesceNext {
                                        current_hint: first_hint,
                                        remaining,
                                    });
                                    work = EvalWork::EvalExpr(first_arg);
                                } else {
                                    record_inline_coalesce_subtype(0);
                                    work = EvalWork::DeliverValue(SqliteValue::Null);
                                }
                            } else {
                                let mut remaining = arg_nodes;
                                if let Some((first_arg, first_hint)) = remaining.pop_front() {
                                    let total = remaining.len() + 1;
                                    LAST_VARYING_RESULT_SUBTYPE.with(|cell| cell.set(0));
                                    conts.push(EvalCont::FuncArgs {
                                        name: fn_name,
                                        arg_collation_name,
                                        current_hint: first_hint,
                                        remaining,
                                        vals: Vec::with_capacity(total),
                                        subtypes: SmallVec::new(),
                                    });
                                    work = EvalWork::EvalExpr(first_arg);
                                } else {
                                    let val = self.invoke_scalar_call_by_name(
                                        &fn_name,
                                        arg_collation_name.as_deref(),
                                        &[],
                                        &[],
                                    )?;
                                    work = EvalWork::DeliverValue(val);
                                }
                            }
                        }
                        node if matches!(node.as_expr(), Expr::Like { .. }) => {
                            let pattern_collation = {
                                let Expr::Like {
                                    expr: inner,
                                    pattern,
                                    escape,
                                    ..
                                } = node.as_expr()
                                else {
                                    unreachable!()
                                };
                                pattern_operator_argument_collation(
                                    pattern,
                                    inner,
                                    escape.as_deref(),
                                    active_col_map,
                                )
                            };
                            let (inner_node, pattern_node, escape_node, op, not) = match node {
                                ExprNode::Borrowed(Expr::Like {
                                    expr,
                                    pattern,
                                    op,
                                    not,
                                    escape,
                                    ..
                                }) => (
                                    ExprNode::Borrowed(expr),
                                    ExprNode::Borrowed(pattern),
                                    escape.as_deref().map(ExprNode::Borrowed),
                                    *op,
                                    *not,
                                ),
                                ExprNode::Owned(Expr::Like {
                                    expr,
                                    pattern,
                                    op,
                                    not,
                                    escape,
                                    ..
                                }) => (
                                    ExprNode::Owned(*expr),
                                    ExprNode::Owned(*pattern),
                                    escape.map(|e| ExprNode::Owned(*e)),
                                    op,
                                    not,
                                ),
                                _ => unreachable!(),
                            };
                            let inner_meta = shallow_expr_meta(inner_node.as_expr());
                            conts.push(EvalCont::LikeAfterVal {
                                inner_meta,
                                pattern: pattern_node,
                                escape: escape_node,
                                op,
                                not,
                                pattern_collation,
                            });
                            work = EvalWork::EvalExpr(inner_node);
                        }
                        node if matches!(node.as_expr(), Expr::JsonAccess { .. }) => {
                            let collation_name = {
                                let Expr::JsonAccess {
                                    expr: inner, path, ..
                                } = node.as_expr()
                                else {
                                    unreachable!()
                                };
                                join_expr_defining_collation(inner, active_col_map)
                                    .or_else(|| join_expr_defining_collation(path, active_col_map))
                            };
                            let (inner_node, path_node, arrow) = match node {
                                ExprNode::Borrowed(Expr::JsonAccess {
                                    expr, path, arrow, ..
                                }) => (ExprNode::Borrowed(expr), ExprNode::Borrowed(path), *arrow),
                                ExprNode::Owned(Expr::JsonAccess {
                                    expr, path, arrow, ..
                                }) => (ExprNode::Owned(*expr), ExprNode::Owned(*path), arrow),
                                _ => unreachable!(),
                            };
                            conts.push(EvalCont::JsonAccessAfterInput {
                                path: path_node,
                                arrow,
                                collation_name,
                            });
                            work = EvalWork::EvalExpr(inner_node);
                        }
                        node if matches!(node.as_expr(), Expr::In { .. }) => {
                            let (not, lhs_width, is_empty_list, normalized_is_list_values) = {
                                let Expr::In {
                                    expr: e, set, not, ..
                                } = node.as_expr()
                                else {
                                    unreachable!()
                                };
                                let normalized_set = normalize_bare_singleton_in_subquery(set);
                                let empty = matches!(
                                    normalized_set.as_ref(),
                                    InSet::List(values) if values.is_empty()
                                );
                                if let InSet::List(values) = normalized_set.as_ref() {
                                    self.validate_in_list_early_row_misuse(e, values)?;
                                }
                                let width = self.in_lhs_column_count(e);
                                (
                                    *not,
                                    width,
                                    empty,
                                    matches!(normalized_set.as_ref(), InSet::List(_)),
                                )
                            };
                            if is_empty_list {
                                work = EvalWork::DeliverValue(SqliteValue::Integer(i64::from(not)));
                                continue;
                            }
                            if lhs_width > 1 {
                                // Multi-column vector IN: delegate to the exact
                                // vector evaluator (rare, bounded width; nested
                                // scalar subqueries inside vector items still
                                // re-enter this trampoline).
                                let val = self
                                    .eval_vector_in_expr_fallback(
                                        node.as_expr(),
                                        node.stable_ptr().filter(|_| select_depth == 0),
                                        lhs_width,
                                        active_row,
                                        active_col_map,
                                        active_params,
                                    )
                                    .await?;
                                work = EvalWork::DeliverValue(val);
                                continue;
                            }

                            // Scalar IN (`lhs_width == 1`):
                            let in_memo_key = if select_depth == 0 {
                                node.stable_ptr()
                            } else {
                                None
                            };
                            let (
                                left_explicit_collation,
                                left_effective_collation,
                                left_affinity_opt,
                            ) = {
                                let Expr::In { expr: e, .. } = node.as_expr() else {
                                    unreachable!()
                                };
                                let explicit = operand_explicit_collation(e).map(str::to_owned);
                                let defining = if current_join_eval_collation_context_ptr() != 0 {
                                    join_expr_defining_collation(e, active_col_map)
                                } else {
                                    let schema = self.schema.borrow();
                                    resolve_operand_defining_collation(e, &schema)
                                };
                                let left_aff = self.operand_affinity_for_current_row(
                                    e,
                                    active_row,
                                    active_col_map,
                                );
                                (explicit, defining, left_aff)
                            };
                            let left_affinity =
                                left_affinity_opt.map_or(ExprAffinity::None, ExprAffinity::Affinity);

                            if normalized_is_list_values {
                                let (lhs_node, list_nodes, list_ptr, singleton_comparison) =
                                    match node {
                                        ExprNode::Borrowed(Expr::In { expr, set, .. }) => {
                                            let InSet::List(list) = set else {
                                                unreachable!()
                                            };
                                            let singleton = list.len() == 1 && {
                                                let reg = self.func_registry.borrow();
                                                list.first().is_some_and(|le| {
                                                    singleton_in_compares_as_equality(le, &reg)
                                                })
                                            };
                                            (
                                                ExprNode::Borrowed(expr),
                                                list.iter()
                                                    .map(ExprNode::Borrowed)
                                                    .collect::<Vec<_>>(),
                                                if select_depth == 0 {
                                                    Some(list.as_ptr() as usize)
                                                } else {
                                                    None
                                                },
                                                singleton,
                                            )
                                        }
                                        ExprNode::Owned(Expr::In { expr, set, .. }) => {
                                            let InSet::List(list) = set else {
                                                unreachable!()
                                            };
                                            let singleton = list.len() == 1 && {
                                                let reg = self.func_registry.borrow();
                                                list.first().is_some_and(|le| {
                                                    singleton_in_compares_as_equality(le, &reg)
                                                })
                                            };
                                            (
                                                ExprNode::Owned(*expr),
                                                list.into_iter()
                                                    .map(ExprNode::Owned)
                                                    .collect::<Vec<_>>(),
                                                None,
                                                singleton,
                                            )
                                        }
                                        _ => unreachable!(),
                                    };
                                let has_non_binary_collation = left_explicit_collation
                                    .as_deref()
                                    .or(left_effective_collation.as_deref())
                                    .is_some_and(|c| !c.eq_ignore_ascii_case("BINARY"));
                                conts.push(EvalCont::InScalarAfterLhsWithList {
                                    list: list_nodes,
                                    list_ptr,
                                    not,
                                    left_affinity,
                                    left_explicit_collation,
                                    left_effective_collation,
                                    has_non_binary_collation,
                                    singleton_comparison,
                                });
                                work = EvalWork::EvalExpr(lhs_node);
                                continue;
                            }

                            // Normalized IN set is either Subquery or Table (possibly a
                            // singleton `(SELECT ...)` unwrapped by `normalize_bare_singleton_in_subquery`).
                            enum ScalarInSet {
                                Subquery(SelectStatement),
                                Table(SelectStatement),
                            }
                            let (lhs_node, in_set) = match node {
                                ExprNode::Borrowed(Expr::In { expr, set, .. }) => {
                                    let normalized = normalize_bare_singleton_in_subquery(set);
                                    let parsed_set = match normalized.as_ref() {
                                        InSet::Subquery(sub) => {
                                            let mut bound = sub.as_ref().clone();
                                            if !active_row.is_empty() || !active_col_map.is_empty()
                                            {
                                                self.substitute_outer_refs_for_current_schema(
                                                    &mut bound,
                                                    active_row,
                                                    active_col_map,
                                                    None,
                                                );
                                            }
                                            ScalarInSet::Subquery(bound)
                                        }
                                        InSet::Table(name) => {
                                            ScalarInSet::Table(in_table_name_to_select_statement(name))
                                        }
                                        InSet::List(_) => unreachable!(),
                                    };
                                    (ExprNode::Borrowed(expr), parsed_set)
                                }
                                ExprNode::Owned(Expr::In { expr, set, .. }) => {
                                    let parsed_set = match set {
                                        InSet::Subquery(sub) => ScalarInSet::Subquery(*sub),
                                        InSet::Table(name) => {
                                            ScalarInSet::Table(in_table_name_to_select_statement(&name))
                                        }
                                        InSet::List(mut list) => {
                                            // Normalized bare singleton subquery inside list.
                                            let only = list.pop().expect("singleton list");
                                            let Expr::Subquery(sub, _) = only else {
                                                unreachable!()
                                            };
                                            ScalarInSet::Subquery(*sub)
                                        }
                                    };
                                    (ExprNode::Owned(*expr), parsed_set)
                                }
                                _ => unreachable!(),
                            };

                            let (subquery, is_subquery_set) = match in_set {
                                ScalarInSet::Subquery(s) => (s, true),
                                ScalarInSet::Table(s) => (s, false),
                            };
                            let in_set_donor_metadata = self.resolve_in_rhs_donor_metadata(&subquery);
                            let subquery_collation = {
                                let right_explicit = if is_subquery_set {
                                    let schema = self.schema.borrow().clone();
                                    self.in_rhs_donor_explicit_collations_for_connection(
                                        &subquery, &schema,
                                    )
                                    .into_iter()
                                    .next()
                                    .flatten()
                                } else {
                                    None
                                };
                                let right_effective = in_set_donor_metadata
                                    .columns
                                    .first()
                                    .and_then(|column| column.collation.clone());
                                left_explicit_collation
                                    .or(right_explicit)
                                    .or(left_effective_collation)
                                    .or(right_effective)
                            };
                            let subquery_affinity = in_set_donor_metadata
                                .columns
                                .first()
                                .and_then(|column| column.affinity);
                            let comparison = ComparisonAffinity::from_operands(
                                left_affinity,
                                subquery_affinity
                                    .map_or(ExprAffinity::None, ExprAffinity::Affinity),
                            );
                            let in_comparison_affinity = match comparison {
                                ComparisonAffinity::None | ComparisonAffinity::Blob => None,
                                ComparisonAffinity::Text => Some(TypeAffinity::Text),
                                ComparisonAffinity::Numeric
                                | ComparisonAffinity::Integer
                                | ComparisonAffinity::Real => Some(TypeAffinity::Numeric),
                            };

                            if is_subquery_set
                                && let Some(key) = in_memo_key
                                && let Some(cached_rows) = self
                                    .in_subquery_memo
                                    .borrow()
                                    .last()
                                    .and_then(|scope| scope.sets.get(&key))
                                    .and_then(Option::as_ref)
                                    .map(|cached| Arc::clone(&cached.rows))
                            {
                                conts.push(EvalCont::InScalarAfterLhsWithSubquery {
                                    rows: cached_rows,
                                    memo_key: in_memo_key,
                                    not,
                                    subquery_collation,
                                    in_comparison_affinity,
                                    is_subquery_set: true,
                                });
                                work = EvalWork::EvalExpr(lhs_node);
                                continue;
                            }

                            if select_depth == 0 || !is_subquery_set {
                                self.validate_select_column_references(&subquery)?;
                            }
                            self.validate_in_subquery_column_count(lhs_node.as_expr(), &subquery)?;

                            let subquery = if is_subquery_set {
                                let order_by = if subquery.order_by.is_empty() {
                                    Vec::new()
                                } else {
                                    subquery.order_by.clone()
                                };
                                match self.try_prepare_inline_expression_only_select(
                                    subquery,
                                    view_depth,
                                    &mut steps,
                                )? {
                                    Ok((inline_sel, vsteps)) => {
                                        view_depth = view_depth.saturating_add(vsteps);
                                        conts.push(EvalCont::InScalarAfterSubqueryRows {
                                            lhs_expr: lhs_node,
                                            memo_key: in_memo_key,
                                            not,
                                            subquery_collation,
                                            in_comparison_affinity,
                                            view_steps: vsteps,
                                        });
                                        work = EvalWork::EnterSelect {
                                            select: Box::new(inline_sel),
                                            original_order_by: order_by,
                                            bind_outer_params: select_depth == 0,
                                        };
                                        continue;
                                    }
                                    Err(orig) => orig,
                                }
                            } else {
                                subquery
                            };

                            let rows = Arc::new(
                                self.execute_nested_subquery_select(
                                    subquery,
                                    active_params,
                                    is_subquery_set,
                                )
                                .await?,
                            );
                            if is_subquery_set
                                && let Some(key) = in_memo_key
                                && let Some(slot) = self
                                    .in_subquery_memo
                                    .borrow_mut()
                                    .last_mut()
                                    .and_then(|scope| scope.sets.get_mut(&key))
                            {
                                *slot = Some(MaterializedInSubquery::new(Arc::clone(&rows)));
                            }
                            conts.push(EvalCont::InScalarAfterLhsWithSubquery {
                                rows,
                                memo_key: in_memo_key,
                                not,
                                subquery_collation,
                                in_comparison_affinity,
                                is_subquery_set,
                            });
                            work = EvalWork::EvalExpr(lhs_node);
                        }
                        other => {
                            let val =
                                eval_join_expr(other.as_expr(), active_row, active_col_map)?;
                            work = EvalWork::DeliverValue(val);
                        }
                    }
                }

                EvalWork::EvalTruth { expr, seeking_true } => match expr.as_expr() {
                    Expr::BinaryOp { op, .. } if matches!(op, BinaryOp::And | BinaryOp::Or) => {
                        let target_op = *op;
                        // bd-0ivvf: like sqlite3ExprIfTrue / IfFalse, first drop what
                        // sqlite3ExprSimplifiedAndOr drops, so a TRUE / FALSE literal
                        // decides the chain wherever it sits and the operands it
                        // discards never run, even ahead of it (`E OR 1`,
                        // `E AND FALSE`).
                        if let Some(kept) = expr.simplified_and_or() {
                            work = EvalWork::EvalTruth {
                                expr: kept,
                                seeking_true,
                            };
                            continue;
                        }
                        let is_and = matches!(target_op, BinaryOp::And);
                        let mut chain = collect_same_binary_op_nodes(expr, target_op);
                        debug_assert!(
                            chain.len() >= 2,
                            "And/Or BinaryOp must have at least two operands"
                        );
                        let first = chain.pop_front().expect("chain has >= 2 elements");
                        conts.push(EvalCont::TruthChain {
                            is_and,
                            seeking_true,
                            remaining: chain,
                            saw_null: false,
                        });
                        work = EvalWork::EvalTruth {
                            expr: first,
                            seeking_true,
                        };
                    }
                    Expr::UnaryOp {
                        op: UnaryOp::Not, ..
                    } => {
                        let inner = match expr {
                            ExprNode::Borrowed(Expr::UnaryOp { expr: inner, .. }) => {
                                ExprNode::Borrowed(inner)
                            }
                            ExprNode::Owned(Expr::UnaryOp { expr: inner, .. }) => {
                                ExprNode::Owned(*inner)
                            }
                            _ => unreachable!(),
                        };
                        conts.push(EvalCont::TruthNot);
                        work = EvalWork::EvalTruth {
                            expr: inner,
                            seeking_true: !seeking_true,
                        };
                    }
                    // bd-lexzp: `e IS [NOT] TRUE / FALSE` passes a test to `e`
                    // (TK_TRUTH): `IS [NOT] TRUE` seeks true and `IS [NOT] FALSE`
                    // seeks false, whatever the outer test, so an AND / OR in `e`
                    // stops where stock's jump does. The result is never NULL.
                    Expr::BinaryOp {
                        op: op @ (BinaryOp::Is | BinaryOp::IsNot),
                        right,
                        ..
                    } if op.truth_test(right).is_some() => {
                        let is_true = op.truth_test(right) == Some(true);
                        let is_not = *op == BinaryOp::IsNot;
                        let left = match expr {
                            ExprNode::Borrowed(Expr::BinaryOp { left, .. }) => {
                                ExprNode::Borrowed(left)
                            }
                            ExprNode::Owned(Expr::BinaryOp { left, .. }) => ExprNode::Owned(*left),
                            _ => unreachable!(),
                        };
                        conts.push(EvalCont::TruthOfTruthTest { is_true, is_not });
                        work = EvalWork::EvalTruth {
                            expr: left,
                            seeking_true: is_true,
                        };
                    }
                    // bd-lexzp: `x BETWEEN lo AND hi` is `x >= lo AND x <= hi`
                    // over one `x`; `hi` runs only when `x >= lo` does not decide.
                    Expr::Between { .. } => {
                        let (cont, first) = enter_between(expr, Some(seeking_true));
                        conts.push(cont);
                        work = first;
                    }
                    _ => {
                        conts.push(EvalCont::TruthFromValue);
                        work = EvalWork::EvalExpr(expr);
                    }
                },

                EvalWork::InlineOperand { expr, allow_vector } => match expr {
                    ExprNode::Borrowed(Expr::Subquery(subquery, span)) => {
                        let mut bound_subquery = subquery.as_ref().clone();
                        if !active_row.is_empty() || !active_col_map.is_empty() {
                            self.substitute_outer_refs_for_current_schema(
                                &mut bound_subquery,
                                active_row,
                                active_col_map,
                                None,
                            );
                        }
                        self.validate_select_column_references(&bound_subquery)?;
                        if !allow_vector {
                            self.validate_scalar_subquery_column_count(&bound_subquery)?;
                        }
                        let donor =
                            self.precompute_scalar_subquery_operand_donor(&bound_subquery, *span);
                        self.flatten_correlated_probe_source(&mut bound_subquery);
                        self.relax_correlated_exists_equalities_for_seek(&mut bound_subquery);
                        self.limit_probe_to_its_first_row(&mut bound_subquery);
                        let order_by = if bound_subquery.order_by.is_empty() {
                            Vec::new()
                        } else {
                            bound_subquery.order_by.clone()
                        };
                        match self.try_prepare_inline_expression_only_select(
                            bound_subquery,
                            view_depth,
                            &mut steps,
                        )? {
                            Ok((inline_sel, vsteps)) => {
                                view_depth = view_depth.saturating_add(vsteps);
                                conts.push(EvalCont::MaterializeInlinedSubquery {
                                    donor,
                                    view_steps: vsteps,
                                });
                                work = EvalWork::EnterSelect {
                                    select: Box::new(inline_sel),
                                    original_order_by: order_by,
                                    bind_outer_params: true,
                                };
                            }
                            Err(bound_subquery) => {
                                let bypass =
                                    !nested_exists_reuses_compiled_program(&bound_subquery);
                                let rows = self
                                    .execute_nested_subquery_select(
                                        bound_subquery,
                                        active_params,
                                        bypass,
                                    )
                                    .await?;
                                work = EvalWork::DeliverExpr(donor.materialize(rows)?);
                            }
                        }
                    }
                    ExprNode::Owned(Expr::Subquery(subquery, span)) => {
                        let mut bound_subquery = *subquery;
                        if !allow_vector {
                            self.validate_scalar_subquery_column_count(&bound_subquery)?;
                        }
                        let donor =
                            self.precompute_scalar_subquery_operand_donor(&bound_subquery, span);
                        self.flatten_correlated_probe_source(&mut bound_subquery);
                        self.relax_correlated_exists_equalities_for_seek(&mut bound_subquery);
                        self.limit_probe_to_its_first_row(&mut bound_subquery);
                        let order_by = if bound_subquery.order_by.is_empty() {
                            Vec::new()
                        } else {
                            bound_subquery.order_by.clone()
                        };
                        match self.try_prepare_inline_expression_only_select(
                            bound_subquery,
                            view_depth,
                            &mut steps,
                        )? {
                            Ok((inline_sel, vsteps)) => {
                                view_depth = view_depth.saturating_add(vsteps);
                                conts.push(EvalCont::MaterializeInlinedSubquery {
                                    donor,
                                    view_steps: vsteps,
                                });
                                work = EvalWork::EnterSelect {
                                    select: Box::new(inline_sel),
                                    original_order_by: order_by,
                                    bind_outer_params: false,
                                };
                            }
                            Err(bound_subquery) => {
                                let bypass =
                                    !nested_exists_reuses_compiled_program(&bound_subquery);
                                let rows = self
                                    .execute_nested_subquery_select(bound_subquery, None, bypass)
                                    .await?;
                                work = EvalWork::DeliverExpr(donor.materialize(rows)?);
                            }
                        }
                    }
                    ExprNode::Borrowed(Expr::Collate {
                        expr: inner,
                        collation,
                        span,
                    }) => {
                        conts.push(EvalCont::WrapCollate {
                            collation: collation.clone(),
                            span: *span,
                        });
                        work = EvalWork::InlineOperand {
                            expr: ExprNode::Borrowed(inner),
                            allow_vector: false,
                        };
                    }
                    ExprNode::Owned(Expr::Collate {
                        expr: inner,
                        collation,
                        span,
                    }) => {
                        conts.push(EvalCont::WrapCollate { collation, span });
                        work = EvalWork::InlineOperand {
                            expr: ExprNode::Owned(*inner),
                            allow_vector: false,
                        };
                    }
                    ExprNode::Borrowed(Expr::RowValue(fields, span)) => {
                        let mut remaining: VecDeque<ExprNode<'a>> =
                            fields.iter().map(ExprNode::Borrowed).collect();
                        if let Some(first) = remaining.pop_front() {
                            let total = remaining.len() + 1;
                            conts.push(EvalCont::WrapRowValue {
                                remaining,
                                done: Vec::with_capacity(total),
                                span: *span,
                            });
                            work = EvalWork::InlineOperand {
                                expr: first,
                                allow_vector: false,
                            };
                        } else {
                            work = EvalWork::DeliverExpr(Expr::RowValue(Vec::new(), *span));
                        }
                    }
                    ExprNode::Owned(Expr::RowValue(fields, span)) => {
                        let mut remaining: VecDeque<ExprNode<'a>> =
                            fields.into_iter().map(ExprNode::Owned).collect();
                        if let Some(first) = remaining.pop_front() {
                            let total = remaining.len() + 1;
                            conts.push(EvalCont::WrapRowValue {
                                remaining,
                                done: Vec::with_capacity(total),
                                span,
                            });
                            work = EvalWork::InlineOperand {
                                expr: first,
                                allow_vector: false,
                            };
                        } else {
                            work = EvalWork::DeliverExpr(Expr::RowValue(Vec::new(), span));
                        }
                    }
                    other => {
                        if !other.as_expr().contains_subquery() {
                            let owned = match other {
                                ExprNode::Owned(e) => e,
                                ExprNode::Borrowed(e) => e.clone(),
                            };
                            work = EvalWork::DeliverExpr(owned);
                        } else {
                            let inlined = self
                                .inline_subqueries_in_expr_with_using(
                                    other.as_expr(),
                                    active_row,
                                    active_col_map,
                                    None,
                                )
                                .await?;
                            work = EvalWork::DeliverExpr(inlined);
                        }
                    }
                },

                EvalWork::DeliverValue(val) => {
                    let Some(cont) = conts.pop() else {
                        return Ok(TrampolineResult::Value(val));
                    };
                    match cont {
                        EvalCont::SelectNextCol {
                            mut remaining_cols,
                            mut values,
                            postprocess,
                        } => {
                            values.push(val);
                            if let Some(next_col) = remaining_cols.pop_front() {
                                match next_col {
                                    ResultColumn::Expr { expr, .. } => {
                                        conts.push(EvalCont::SelectNextCol {
                                            remaining_cols,
                                            values,
                                            postprocess,
                                        });
                                        work = EvalWork::EvalExpr(ExprNode::Owned(expr));
                                    }
                                    ResultColumn::Star | ResultColumn::TableStar(_) => {
                                        remaining_cols.push_front(next_col);
                                        return Err(fromless_star_error(
                                            remaining_cols.make_contiguous(),
                                        )
                                        .unwrap_or_else(no_tables_specified_error));
                                    }
                                }
                            } else {
                                let mut rows = vec![Row { values }];
                                self.finish_select_postprocess(&mut rows, postprocess)
                                    .await?;
                                select_depth = select_depth.saturating_sub(1);
                                work = EvalWork::DeliverRows(rows);
                            }
                        }
                        EvalCont::SelectValuesNext {
                            mut remaining_rows,
                            mut current_row_exprs,
                            mut current_values,
                            mut completed_rows,
                            output_width,
                            postprocess,
                        } => {
                            current_values.push(val);
                            if let Some(next_expr) = current_row_exprs.pop_front() {
                                conts.push(EvalCont::SelectValuesNext {
                                    remaining_rows,
                                    current_row_exprs,
                                    current_values,
                                    completed_rows,
                                    output_width,
                                    postprocess,
                                });
                                work = EvalWork::EvalExpr(ExprNode::Owned(next_expr));
                            } else {
                                completed_rows.push(Row {
                                    values: current_values,
                                });
                                if let Some(next_row) = remaining_rows.pop_front() {
                                    let mut next_exprs = VecDeque::from(next_row);
                                    let first_expr = next_exprs
                                        .pop_front()
                                        .expect("VALUES row width verified non-empty");
                                    conts.push(EvalCont::SelectValuesNext {
                                        remaining_rows,
                                        current_row_exprs: next_exprs,
                                        current_values: Vec::with_capacity(output_width),
                                        completed_rows,
                                        output_width,
                                        postprocess,
                                    });
                                    work = EvalWork::EvalExpr(ExprNode::Owned(first_expr));
                                } else {
                                    self.finish_select_postprocess(
                                        &mut completed_rows,
                                        postprocess,
                                    )
                                    .await?;
                                    select_depth = select_depth.saturating_sub(1);
                                    work = EvalWork::DeliverRows(completed_rows);
                                }
                            }
                        }
                        EvalCont::TruthTest { expected, op } => {
                            work = EvalWork::DeliverValue(sqlite_truth_test_result(
                                &val, expected, op,
                            ));
                        }
                        EvalCont::AndOrTruthValue => {
                            work = EvalWork::DeliverValue(eval_binary_op(
                                &val,
                                BinaryOp::And,
                                &val,
                            )?);
                        }
                        EvalCont::BoolChain {
                            op,
                            has_subqueries,
                            mut pending,
                        } => {
                            let mut value = Some(val);
                            let mut descend_to: Option<ExprNode<'a>> = None;
                            while let Some((second, first)) = pending.pop() {
                                if let Some(first_val) = first {
                                    let current = value.take().expect("boolean chain value");
                                    value = Some(eval_binary_op(&first_val, op, &current)?);
                                } else if has_subqueries
                                    && let Some(decided) = decided_boolean_value(
                                        op,
                                        value.as_ref().expect("boolean chain value"),
                                        second.as_expr(),
                                    )
                                {
                                    value = Some(decided);
                                } else {
                                    // Preserve binary tree descent into `second`.
                                    let mut next = second;
                                    pending.push((
                                        ExprNode::Owned(Expr::Literal(Literal::Null, Span::ZERO)),
                                        value.take(),
                                    ));
                                    loop {
                                        match split_same_binary_op(next, op) {
                                            Ok((left_n, right_n)) => {
                                                let swap = has_subqueries
                                                    && !right_n.as_expr().contains_subquery()
                                                    && left_n.as_expr().contains_subquery();
                                                let (f, s) = if swap {
                                                    (right_n, left_n)
                                                } else {
                                                    (left_n, right_n)
                                                };
                                                pending.push((s, None));
                                                next = f;
                                            }
                                            Err(leaf) => {
                                                descend_to = Some(leaf);
                                                break;
                                            }
                                        }
                                    }
                                    break;
                                }
                            }
                            if let Some(leaf) = descend_to {
                                conts.push(EvalCont::BoolChain {
                                    op,
                                    has_subqueries,
                                    pending,
                                });
                                work = EvalWork::EvalExpr(leaf);
                            } else {
                                work = EvalWork::DeliverValue(
                                    value.expect("boolean chain final value"),
                                );
                            }
                        }
                        EvalCont::BinaryOpAfterLeft {
                            op,
                            right,
                            left_meta,
                            right_meta,
                        } => {
                            conts.push(EvalCont::BinaryOpApply {
                                op,
                                left_val: val,
                                left_meta,
                                right_meta,
                            });
                            work = EvalWork::EvalExpr(right);
                        }
                        EvalCont::BinaryOpApply {
                            op,
                            left_val,
                            left_meta,
                            right_meta,
                        } => {
                            let res = match (left_meta.as_ref(), right_meta.as_ref()) {
                                (Some(lm), Some(rm)) => eval_join_binary_op(
                                    lm,
                                    &left_val,
                                    op,
                                    rm,
                                    &val,
                                    active_col_map,
                                )?,
                                _ => eval_binary_op(&left_val, op, &val)?,
                            };
                            work = EvalWork::DeliverValue(res);
                        }
                        EvalCont::UnaryOp(op) => {
                            let res = match op {
                                UnaryOp::Negate => val.sql_negate(),
                                UnaryOp::Plus => val,
                                UnaryOp::Not => {
                                    if val.is_null() {
                                        SqliteValue::Null
                                    } else {
                                        SqliteValue::Integer(i64::from(!is_sqlite_truthy(&val)))
                                    }
                                }
                                UnaryOp::BitNot => {
                                    if val.is_null() {
                                        SqliteValue::Null
                                    } else {
                                        SqliteValue::Integer(!val.to_integer())
                                    }
                                }
                            };
                            work = EvalWork::DeliverValue(res);
                        }
                        EvalCont::IsNull { not } => {
                            let result = if not { !val.is_null() } else { val.is_null() };
                            work = EvalWork::DeliverValue(SqliteValue::Integer(i64::from(result)));
                        }
                        EvalCont::Cast(affinity) => {
                            work = EvalWork::DeliverValue(apply_cast(val, affinity));
                        }
                        EvalCont::Raise(action) => {
                            let msg = fsqlite_vdbe::raise_message_from_value(&val);
                            return Err(fsqlite_vdbe::raise_error(action, msg));
                        }
                        EvalCont::BetweenAfterVal {
                            e_meta,
                            low,
                            low_meta,
                            high,
                            high_meta,
                            not,
                            truth_sought,
                        } => {
                            conts.push(EvalCont::BetweenAfterLow {
                                e_meta,
                                val,
                                low_meta,
                                high,
                                high_meta,
                                not,
                                truth_sought,
                            });
                            work = enter_between_operand(low);
                        }
                        EvalCont::BetweenAfterLow {
                            e_meta,
                            val: target_val,
                            low_meta,
                            high,
                            high_meta,
                            not,
                            truth_sought,
                        } => {
                            if let Some(seeking_true) = truth_sought {
                                let low_truth = between_bound_truth(
                                    (&e_meta, &target_val),
                                    (&low_meta, &val),
                                    std::cmp::Ordering::Less,
                                    active_col_map,
                                );
                                if between_low_decides(low_truth, seeking_true != not) {
                                    work = EvalWork::DeliverTruth(
                                        low_truth.map(|holds| holds != not),
                                    );
                                    continue;
                                }
                            }
                            conts.push(EvalCont::BetweenApply {
                                e_meta,
                                val: target_val,
                                low_meta,
                                lo: val,
                                high_meta,
                                not,
                                truth_sought,
                            });
                            work = enter_between_operand(high);
                        }
                        EvalCont::BetweenApply {
                            e_meta,
                            val: target_val,
                            low_meta,
                            lo,
                            high_meta,
                            not,
                            truth_sought,
                        } => {
                            let ge_low = between_bound_truth(
                                (&e_meta, &target_val),
                                (&low_meta, &lo),
                                std::cmp::Ordering::Less,
                                active_col_map,
                            );
                            let le_high = between_bound_truth(
                                (&e_meta, &target_val),
                                (&high_meta, &val),
                                std::cmp::Ordering::Greater,
                                active_col_map,
                            );
                            if truth_sought.is_some() {
                                work = EvalWork::DeliverTruth(
                                    between_and(ge_low, le_high).map(|holds| holds != not),
                                );
                                continue;
                            }
                            let out = match (ge_low, le_high) {
                                (Some(false), _) | (_, Some(false)) => {
                                    SqliteValue::Integer(i64::from(not))
                                }
                                (Some(true), Some(true)) => SqliteValue::Integer(i64::from(!not)),
                                _ => SqliteValue::Null,
                            };
                            work = EvalWork::DeliverValue(out);
                        }
                        EvalCont::CaseAfterBaseVal {
                            operand_meta,
                            whens,
                            else_expr,
                        } => {
                            work = advance_case_simple(
                                operand_meta,
                                val,
                                whens,
                                else_expr,
                                &mut conts,
                            );
                        }
                        EvalCont::CaseSimpleAfterWhenVal {
                            operand_meta,
                            base_val,
                            when_meta,
                            then_expr,
                            remaining_whens,
                            else_expr,
                        } => {
                            let matched = !base_val.is_null()
                                && !val.is_null()
                                && compare_join_expr_values(
                                    &operand_meta,
                                    &base_val,
                                    &when_meta,
                                    &val,
                                    active_col_map,
                                ) == std::cmp::Ordering::Equal;
                            if matched {
                                work = enter_case_branch(then_expr, &mut conts);
                            } else {
                                work = advance_case_simple(
                                    operand_meta,
                                    base_val,
                                    remaining_whens,
                                    else_expr,
                                    &mut conts,
                                );
                            }
                        }
                        EvalCont::CaseBranch(hint) => {
                            record_inline_coalesce_subtype(hint.resolve());
                            work = EvalWork::DeliverValue(val);
                        }
                        EvalCont::CoalesceNext {
                            current_hint,
                            mut remaining,
                        } => {
                            if !val.is_null() {
                                record_inline_coalesce_subtype(current_hint.resolve());
                                work = EvalWork::DeliverValue(val);
                            } else if let Some(next_expr) = remaining.pop_front() {
                                let next_hint = ArgSubtypeHint::from_expr(next_expr.as_expr());
                                LAST_VARYING_RESULT_SUBTYPE.with(|cell| cell.set(0));
                                conts.push(EvalCont::CoalesceNext {
                                    current_hint: next_hint,
                                    remaining,
                                });
                                work = EvalWork::EvalExpr(next_expr);
                            } else {
                                record_inline_coalesce_subtype(0);
                                work = EvalWork::DeliverValue(SqliteValue::Null);
                            }
                        }
                        EvalCont::FuncArgs {
                            name,
                            arg_collation_name,
                            current_hint,
                            mut remaining,
                            mut vals,
                            mut subtypes,
                        } => {
                            vals.push(val);
                            subtypes.push(current_hint.resolve());
                            if let Some((next_arg, next_hint)) = remaining.pop_front() {
                                LAST_VARYING_RESULT_SUBTYPE.with(|cell| cell.set(0));
                                conts.push(EvalCont::FuncArgs {
                                    name,
                                    arg_collation_name,
                                    current_hint: next_hint,
                                    remaining,
                                    vals,
                                    subtypes,
                                });
                                work = EvalWork::EvalExpr(next_arg);
                            } else {
                                let out = self.invoke_scalar_call_by_name(
                                    &name,
                                    arg_collation_name.as_deref(),
                                    &vals,
                                    &subtypes,
                                )?;
                                work = EvalWork::DeliverValue(out);
                            }
                        }
                        EvalCont::LikeAfterVal {
                            inner_meta,
                            pattern,
                            escape,
                            op,
                            not,
                            pattern_collation,
                        } => {
                            conts.push(EvalCont::LikeAfterPat {
                                inner_meta,
                                val,
                                escape,
                                op,
                                not,
                                pattern_collation,
                            });
                            work = EvalWork::EvalExpr(pattern);
                        }
                        EvalCont::LikeAfterPat {
                            inner_meta,
                            val: target_val,
                            escape,
                            op,
                            not,
                            pattern_collation,
                        } => {
                            if let Some(esc_expr) = escape {
                                conts.push(EvalCont::LikeApply {
                                    inner_meta,
                                    val: target_val,
                                    pat: val,
                                    op,
                                    not,
                                    pattern_collation,
                                });
                                work = EvalWork::EvalExpr(esc_expr);
                            } else {
                                let out = self.finish_like_eval(
                                    &inner_meta,
                                    &target_val,
                                    &val,
                                    None,
                                    op,
                                    not,
                                    pattern_collation.as_deref(),
                                    active_row,
                                    active_col_map,
                                )?;
                                work = EvalWork::DeliverValue(out);
                            }
                        }
                        EvalCont::LikeApply {
                            inner_meta,
                            val: target_val,
                            pat,
                            op,
                            not,
                            pattern_collation,
                        } => {
                            let out = self.finish_like_eval(
                                &inner_meta,
                                &target_val,
                                &pat,
                                Some(&val),
                                op,
                                not,
                                pattern_collation.as_deref(),
                                active_row,
                                active_col_map,
                            )?;
                            work = EvalWork::DeliverValue(out);
                        }
                        EvalCont::JsonAccessAfterInput {
                            path,
                            arrow,
                            collation_name,
                        } => {
                            conts.push(EvalCont::JsonAccessApply {
                                input: val,
                                arrow,
                                collation_name,
                            });
                            work = EvalWork::EvalExpr(path);
                        }
                        EvalCont::JsonAccessApply {
                            input,
                            arrow,
                            collation_name,
                        } => {
                            let out = self.finish_json_access_eval(
                                input,
                                val,
                                arrow,
                                collation_name.as_deref(),
                            )?;
                            work = EvalWork::DeliverValue(out);
                        }
                        EvalCont::TruthFromValue => {
                            let truth = if val.is_null() {
                                None
                            } else {
                                Some(is_sqlite_truthy(&val))
                            };
                            work = EvalWork::DeliverTruth(truth);
                        }
                        EvalCont::InScalarAfterLhsWithSubquery {
                            rows,
                            memo_key,
                            not,
                            subquery_collation,
                            in_comparison_affinity,
                            is_subquery_set,
                        } => {
                            let coll_ref = subquery_collation.as_deref();
                            let has_non_binary_collation =
                                coll_ref.is_some_and(|c| !c.eq_ignore_ascii_case("BINARY"));
                            let collation_snapshot =
                                lock_unpoisoned(&self.collation_registry).clone();
                            if is_subquery_set
                                && !has_non_binary_collation
                                && collation_snapshot.uses_builtin_implementation("BINARY")
                                && let Some(key) = memo_key
                                && let Some(cached) = self
                                    .in_subquery_memo
                                    .borrow_mut()
                                    .last_mut()
                                    .and_then(|scope| scope.sets.get_mut(&key))
                                    .and_then(Option::as_mut)
                            {
                                let out = cached.probe(
                                    &val,
                                    match in_comparison_affinity {
                                        Some(TypeAffinity::Text) => ExistsProbeMode::Text,
                                        Some(_) => ExistsProbeMode::Numeric,
                                        None => ExistsProbeMode::Raw,
                                    },
                                    not,
                                );
                                work = EvalWork::DeliverValue(out);
                                continue;
                            }
                            let lhs_is_null = val.is_null();
                            let mut found = false;
                            let mut saw_null = false;
                            for row in rows.iter() {
                                let candidate = row.values.first().unwrap_or(&SqliteValue::Null);
                                if candidate.is_null() {
                                    saw_null = true;
                                    continue;
                                }
                                if lhs_is_null {
                                    saw_null = true;
                                    continue;
                                }
                                let eq = cmp_values_with_affinity(
                                    &val,
                                    candidate,
                                    in_comparison_affinity,
                                    coll_ref,
                                    &collation_snapshot,
                                ) == std::cmp::Ordering::Equal;
                                if eq {
                                    found = true;
                                    break;
                                }
                            }
                            let out = if found {
                                SqliteValue::Integer(i64::from(!not))
                            } else if saw_null {
                                SqliteValue::Null
                            } else {
                                SqliteValue::Integer(i64::from(not))
                            };
                            work = EvalWork::DeliverValue(out);
                        }
                        EvalCont::InScalarAfterLhsWithList {
                            list,
                            list_ptr,
                            not,
                            left_affinity,
                            left_explicit_collation,
                            left_effective_collation,
                            has_non_binary_collation,
                            singleton_comparison,
                        } => {
                            let lhs_is_null = val.is_null();
                            if !has_non_binary_collation
                                && matches!(
                                    left_affinity,
                                    ExprAffinity::None | ExprAffinity::Affinity(TypeAffinity::Blob)
                                )
                                && list.len() > 16
                                && let Some(cache_key) = list_ptr
                                && list
                                    .iter()
                                    .all(|e| matches!(e.as_expr(), Expr::Literal(..)))
                            {
                                let cache = self.precomputed_in_sets.borrow();
                                if let Some(cached) = cache.get(&cache_key) {
                                    let rhs_nonempty = cached.has_null || !cached.set.is_empty();
                                    let out = if lhs_is_null && rhs_nonempty {
                                        SqliteValue::Null
                                    } else if cached.set.contains(&SqliteValueHashable(val)) {
                                        SqliteValue::Integer(i64::from(!not))
                                    } else if cached.has_null {
                                        SqliteValue::Null
                                    } else {
                                        SqliteValue::Integer(i64::from(not))
                                    };
                                    work = EvalWork::DeliverValue(out);
                                    continue;
                                }
                                drop(cache);
                                let mut set_vals = HashSet::with_capacity(list.len());
                                let mut rhs_has_null = false;
                                let mut saw_null = false;
                                for le in &list {
                                    let lv = eval_join_expr(
                                        le.as_expr(),
                                        active_row,
                                        active_col_map,
                                    )?;
                                    if lv.is_null() {
                                        rhs_has_null = true;
                                        saw_null = true;
                                    } else {
                                        if lhs_is_null {
                                            saw_null = true;
                                        }
                                        set_vals.insert(SqliteValueHashable(lv));
                                    }
                                }
                                let found = !lhs_is_null
                                    && set_vals.contains(&SqliteValueHashable(val));
                                self.precomputed_in_sets.borrow_mut().insert(
                                    cache_key,
                                    PrecomputedInSetCache {
                                        set: set_vals,
                                        has_null: rhs_has_null,
                                    },
                                );
                                let out = if found {
                                    SqliteValue::Integer(i64::from(!not))
                                } else if saw_null {
                                    SqliteValue::Null
                                } else {
                                    SqliteValue::Integer(i64::from(not))
                                };
                                work = EvalWork::DeliverValue(out);
                                continue;
                            }

                            let collation_snapshot =
                                lock_unpoisoned(&self.collation_registry).clone();
                            let mut remaining = VecDeque::from(list);
                            if let Some(first_item) = remaining.pop_front() {
                                let item_coll = self.resolve_in_list_item_collation(
                                    first_item.as_expr(),
                                    active_col_map,
                                    left_explicit_collation.as_deref(),
                                    left_effective_collation.as_deref(),
                                    singleton_comparison,
                                );
                                conts.push(EvalCont::InScalarListNext {
                                    lhs_val: val,
                                    lhs_is_null,
                                    not,
                                    left_affinity,
                                    left_explicit_collation,
                                    left_effective_collation,
                                    singleton_comparison,
                                    collation_snapshot,
                                    current_item_collation: item_coll,
                                    current_item_affinity: in_list_item_affinity(
                                        first_item.as_expr(),
                                    ),
                                    remaining,
                                    saw_null: false,
                                });
                                work = EvalWork::EvalExpr(first_item);
                            } else {
                                work = EvalWork::DeliverValue(SqliteValue::Integer(i64::from(not)));
                            }
                        }
                        EvalCont::InScalarListNext {
                            lhs_val,
                            lhs_is_null,
                            not,
                            left_affinity,
                            left_explicit_collation,
                            left_effective_collation,
                            singleton_comparison,
                            collation_snapshot,
                            current_item_collation,
                            current_item_affinity,
                            mut remaining,
                            mut saw_null,
                        } => {
                            let matched = if val.is_null() || lhs_is_null {
                                saw_null = true;
                                false
                            } else {
                                cmp_values_with_affinity(
                                    &lhs_val,
                                    &val,
                                    comparison_affinity_coercion(ComparisonAffinity::from_operands(
                                        left_affinity,
                                        current_item_affinity,
                                    )),
                                    current_item_collation.as_deref(),
                                    &collation_snapshot,
                                ) == std::cmp::Ordering::Equal
                            };
                            if matched {
                                work = EvalWork::DeliverValue(SqliteValue::Integer(i64::from(
                                    !not,
                                )));
                            } else if let Some(next_item) = remaining.pop_front() {
                                let item_coll = self.resolve_in_list_item_collation(
                                    next_item.as_expr(),
                                    active_col_map,
                                    left_explicit_collation.as_deref(),
                                    left_effective_collation.as_deref(),
                                    singleton_comparison,
                                );
                                conts.push(EvalCont::InScalarListNext {
                                    lhs_val,
                                    lhs_is_null,
                                    not,
                                    left_affinity,
                                    left_explicit_collation,
                                    left_effective_collation,
                                    singleton_comparison,
                                    collation_snapshot,
                                    current_item_collation: item_coll,
                                    current_item_affinity: in_list_item_affinity(
                                        next_item.as_expr(),
                                    ),
                                    remaining,
                                    saw_null,
                                });
                                work = EvalWork::EvalExpr(next_item);
                            } else if saw_null {
                                work = EvalWork::DeliverValue(SqliteValue::Null);
                            } else {
                                work = EvalWork::DeliverValue(SqliteValue::Integer(i64::from(not)));
                            }
                        }
                        _ => {
                            return Err(FrankenError::Internal(
                                "unexpected continuation for DeliverValue".to_owned(),
                            ));
                        }
                    }
                }

                EvalWork::DeliverTruth(truth) => {
                    let Some(cont) = conts.pop() else {
                        return Ok(TrampolineResult::Truth(truth));
                    };
                    match cont {
                        EvalCont::TruthNot => {
                            work = EvalWork::DeliverTruth(truth.map(|b| !b));
                        }
                        EvalCont::TruthOfTruthTest { is_true, is_not } => {
                            work = EvalWork::DeliverTruth(Some(
                                (truth == Some(is_true)) != is_not,
                            ));
                        }
                        EvalCont::TruthChain {
                            is_and,
                            seeking_true,
                            mut remaining,
                            mut saw_null,
                        } => {
                            let decided = match truth {
                                None => {
                                    if is_and == seeking_true {
                                        Some(None)
                                    } else {
                                        saw_null = true;
                                        None
                                    }
                                }
                                Some(truthy) => {
                                    if !truthy && is_and {
                                        Some(Some(false))
                                    } else if truthy && !is_and {
                                        Some(Some(true))
                                    } else {
                                        None
                                    }
                                }
                            };
                            if let Some(final_truth) = decided {
                                work = EvalWork::DeliverTruth(final_truth);
                            } else if let Some(next_operand) = remaining.pop_front() {
                                conts.push(EvalCont::TruthChain {
                                    is_and,
                                    seeking_true,
                                    remaining,
                                    saw_null,
                                });
                                work = EvalWork::EvalTruth {
                                    expr: next_operand,
                                    seeking_true,
                                };
                            } else {
                                work = EvalWork::DeliverTruth(if saw_null {
                                    None
                                } else {
                                    Some(is_and)
                                });
                            }
                        }
                        EvalCont::SelectAfterWhere {
                            columns,
                            postprocess,
                        } => {
                            if matches!(truth, Some(true)) {
                                work = start_select_columns(
                                    columns,
                                    postprocess,
                                    &mut conts,
                                    &mut select_depth,
                                    self,
                                )
                                .await?;
                            } else {
                                let mut rows = Vec::new();
                                self.finish_select_postprocess(&mut rows, postprocess)
                                    .await?;
                                select_depth = select_depth.saturating_sub(1);
                                work = EvalWork::DeliverRows(rows);
                            }
                        }
                        EvalCont::CaseSearchedAfterCond {
                            then_expr,
                            remaining_whens,
                            else_expr,
                        } => {
                            if truth == Some(true) {
                                work = enter_case_branch(then_expr, &mut conts);
                            } else {
                                work = advance_case_searched(remaining_whens, else_expr, &mut conts);
                            }
                        }
                        _ => {
                            return Err(FrankenError::Internal(
                                "unexpected continuation for DeliverTruth".to_owned(),
                            ));
                        }
                    }
                }

                EvalWork::DeliverRows(rows) => {
                    let Some(cont) = conts.pop() else {
                        return Ok(TrampolineResult::Rows(rows));
                    };
                    match cont {
                        EvalCont::FinishScalarSubquery {
                            memo_key,
                            view_steps,
                        } => {
                            view_depth = view_depth.saturating_sub(view_steps);
                            let value = rows
                                .into_iter()
                                .next()
                                .and_then(|r| r.values.into_iter().next())
                                .unwrap_or(SqliteValue::Null);
                            self.remember_in_subquery_memo(memo_key, &value);
                            work = EvalWork::DeliverValue(value);
                        }
                        EvalCont::FinishExists {
                            not,
                            memo_key,
                            view_steps,
                        } => {
                            view_depth = view_depth.saturating_sub(view_steps);
                            let exists = !rows.is_empty();
                            let truth = if not { !exists } else { exists };
                            let value = SqliteValue::Integer(i64::from(truth));
                            self.remember_in_subquery_memo(memo_key, &value);
                            work = EvalWork::DeliverValue(value);
                        }
                        EvalCont::MaterializeInlinedSubquery { donor, view_steps } => {
                            view_depth = view_depth.saturating_sub(view_steps);
                            let expr = donor.materialize(rows)?;
                            work = EvalWork::DeliverExpr(expr);
                        }
                        EvalCont::InScalarAfterSubqueryRows {
                            lhs_expr,
                            memo_key,
                            not,
                            subquery_collation,
                            in_comparison_affinity,
                            view_steps,
                        } => {
                            view_depth = view_depth.saturating_sub(view_steps);
                            let rows = Arc::new(rows);
                            if let Some(key) = memo_key
                                && let Some(slot) = self
                                    .in_subquery_memo
                                    .borrow_mut()
                                    .last_mut()
                                    .and_then(|scope| scope.sets.get_mut(&key))
                            {
                                *slot = Some(MaterializedInSubquery::new(Arc::clone(&rows)));
                            }
                            conts.push(EvalCont::InScalarAfterLhsWithSubquery {
                                rows,
                                memo_key,
                                not,
                                subquery_collation,
                                in_comparison_affinity,
                                is_subquery_set: true,
                            });
                            work = EvalWork::EvalExpr(lhs_expr);
                        }
                        _ => {
                            return Err(FrankenError::Internal(
                                "unexpected continuation for DeliverRows".to_owned(),
                            ));
                        }
                    }
                }

                EvalWork::DeliverExpr(expr) => {
                    let Some(cont) = conts.pop() else {
                        return Err(FrankenError::Internal(
                            "unexpected empty continuation for DeliverExpr".to_owned(),
                        ));
                    };
                    match cont {
                        EvalCont::WrapCollate { collation, span } => {
                            work = EvalWork::DeliverExpr(Expr::Collate {
                                expr: Box::new(expr),
                                collation,
                                span,
                            });
                        }
                        EvalCont::WrapRowValue {
                            mut remaining,
                            mut done,
                            span,
                        } => {
                            done.push(expr);
                            if let Some(next) = remaining.pop_front() {
                                conts.push(EvalCont::WrapRowValue {
                                    remaining,
                                    done,
                                    span,
                                });
                                work = EvalWork::InlineOperand {
                                    expr: next,
                                    allow_vector: false,
                                };
                            } else {
                                work = EvalWork::DeliverExpr(Expr::RowValue(done, span));
                            }
                        }
                        EvalCont::BinaryOpAfterInlineLeft {
                            op,
                            right,
                            right_needs_inline,
                            allow_vector_right,
                        } => {
                            let left_inlined = ExprNode::Owned(expr);
                            if right_needs_inline {
                                conts.push(EvalCont::BinaryOpAfterInlineRight { op, left_inlined });
                                work = EvalWork::InlineOperand {
                                    expr: right,
                                    allow_vector: allow_vector_right,
                                };
                            } else {
                                work = finish_binary_op_after_inline(
                                    op,
                                    left_inlined,
                                    right,
                                    active_row,
                                    active_col_map,
                                    &mut conts,
                                )?;
                            }
                        }
                        EvalCont::BinaryOpAfterInlineRight { op, left_inlined } => {
                            work = finish_binary_op_after_inline(
                                op,
                                left_inlined,
                                ExprNode::Owned(expr),
                                active_row,
                                active_col_map,
                                &mut conts,
                            )?;
                        }
                        mut between @ (EvalCont::BetweenAfterVal { .. }
                        | EvalCont::BetweenAfterLow { .. }
                        | EvalCont::BetweenApply { .. }) => {
                            if let EvalCont::BetweenAfterVal { e_meta: meta, .. }
                            | EvalCont::BetweenAfterLow { low_meta: meta, .. }
                            | EvalCont::BetweenApply {
                                high_meta: meta, ..
                            } = &mut between
                            {
                                *meta = shallow_expr_meta(&expr);
                            }
                            conts.push(between);
                            work = EvalWork::EvalExpr(ExprNode::Owned(expr));
                        }
                        EvalCont::CaseAfterInlineBase { whens, else_expr } => {
                            let operand_meta = shallow_expr_meta(&expr);
                            conts.push(EvalCont::CaseAfterBaseVal {
                                operand_meta,
                                whens,
                                else_expr,
                            });
                            work = EvalWork::EvalExpr(ExprNode::Owned(expr));
                        }
                        EvalCont::CaseSimpleAfterInlineWhen {
                            operand_meta,
                            base_val,
                            then_expr,
                            remaining_whens,
                            else_expr,
                        } => {
                            let when_meta = shallow_expr_meta(&expr);
                            conts.push(EvalCont::CaseSimpleAfterWhenVal {
                                operand_meta,
                                base_val,
                                when_meta,
                                then_expr,
                                remaining_whens,
                                else_expr,
                            });
                            work = EvalWork::EvalExpr(ExprNode::Owned(expr));
                        }
                        _ => {
                            return Err(FrankenError::Internal(
                                "unexpected continuation for DeliverExpr".to_owned(),
                            ));
                        }
                    }
                }
            }
        }
    }

    async fn finish_select_postprocess(
        &self,
        rows: &mut Vec<Row>,
        postprocess: SelectPostprocessMeta,
    ) -> Result<()> {
        if let Some(order_select) = postprocess.order_select {
            self.apply_expression_only_postprocess(
                rows,
                &order_select,
                &postprocess.original_order_by,
                postprocess.resolved_limit,
            )
            .await
        } else {
            apply_resolved_expression_limit(rows, postprocess.resolved_limit);
            Ok(())
        }
    }

    fn invoke_scalar_call_by_name(
        &self,
        name: &str,
        arg_collation_name: Option<&str>,
        arg_vals: &[SqliteValue],
        arg_subtypes: &[u32],
    ) -> Result<SqliteValue> {
        let resolved = {
            let registry = self.func_registry.borrow();
            let num_args = i32::try_from(arg_vals.len()).map_err(|_| {
                FrankenError::TooManyArguments {
                    name: name.to_owned(),
                }
            })?;
            registry.resolve_scalar(name, num_args)
        };
        if let Some(resolved) = resolved {
            let collation = if resolved.consumes_argument_collation() {
                self.resolve_single_collation(arg_collation_name)?
            } else {
                None
            };
            invoke_resolved_scalar(name, &resolved, arg_vals, arg_subtypes, collation.as_deref())
        } else {
            Ok(eval_scalar_fn(name, arg_vals))
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn finish_like_eval(
        &self,
        inner_meta: &Expr,
        val: &SqliteValue,
        pat: &SqliteValue,
        escape_value: Option<&SqliteValue>,
        op: LikeOp,
        not: bool,
        pattern_collation: Option<&str>,
        row: &[SqliteValue],
        col_map: &[(String, String, bool)],
    ) -> Result<SqliteValue> {
        let function_registry = Arc::clone(&self.func_registry.borrow());
        if let Some(resolved) = resolve_registered_pattern_operator(
            function_registry.as_ref(),
            op,
            if escape_value.is_some() { 3 } else { 2 },
        ) {
            let resolved = resolved?;
            let collation = if resolved.scalar.consumes_argument_collation() {
                self.resolve_single_collation(pattern_collation)?
            } else {
                None
            };
            return invoke_resolved_pattern_operator(
                &resolved,
                pat,
                val,
                escape_value,
                not,
                collation.as_deref(),
            );
        }
        if let Some(result) = builtin_like_or_glob(op, pat, val, escape_value, not) {
            return result;
        }
        if val.is_null() || pat.is_null() || escape_value.is_some_and(SqliteValue::is_null) {
            return Ok(SqliteValue::Null);
        }
        let source = val.to_text();
        let pattern_text = pat.to_text();
        let matched = match op {
            LikeOp::Like | LikeOp::Glob => {
                unreachable!("builtin_like_or_glob answers LIKE and GLOB")
            }
            LikeOp::Match => {
                match_query_with_table_columns(inner_meta, &pattern_text, &source, row, col_map)
            }
            LikeOp::Regexp => {
                return Err(FrankenError::Internal(
                    "no such function: regexp".to_owned(),
                ));
            }
        };
        Ok(SqliteValue::Integer(i64::from(not != matched)))
    }

    fn finish_json_access_eval(
        &self,
        input: SqliteValue,
        json_path: SqliteValue,
        arrow: JsonArrow,
        collation_name: Option<&str>,
    ) -> Result<SqliteValue> {
        let function_name = match arrow {
            JsonArrow::Arrow => "->",
            JsonArrow::DoubleArrow => "->>",
        };
        let resolved = {
            let registry = self.func_registry.borrow();
            registry.resolve_scalar(function_name, 2).ok_or_else(|| {
                registry
                    .resolve_application_function(function_name, 2)
                    .filter(|resolution| resolution.kind() != ApplicationFunctionKind::Scalar)
                    .map_or_else(
                        || FrankenError::Internal(format!("no such function: {function_name}/2")),
                        |resolution| {
                            FrankenError::function_error(format!(
                                "misuse of {} function {function_name}()",
                                resolution.kind().label(),
                            ))
                        },
                    )
            })?
        };
        let collation = if resolved.consumes_argument_collation() {
            self.resolve_single_collation(collation_name)?
        } else {
            None
        };
        invoke_resolved_scalar(
            function_name,
            &resolved,
            &[input, json_path],
            &[],
            collation.as_deref(),
        )
    }

    async fn eval_vector_in_list(
        &self,
        list: &[Expr],
        row: &[SqliteValue],
        col_map: &[(String, String, bool)],
        params: Option<&[SqliteValue]>,
    ) -> Result<Vec<Vec<SqliteValue>>> {
        let mut rows = Vec::with_capacity(list.len());
        for item in list {
            let fields = in_list_row_fields(item);
            let mut values = Vec::with_capacity(fields.len());
            for field in fields {
                values.push(
                    self.eval_expr_with_subqueries(field, row, col_map, params)
                        .await?,
                );
            }
            rows.push(values);
        }
        Ok(rows)
    }

    /// Vector `IN` (`lhs_width > 1`) helper preserved identically from
    /// `eval_expr_with_subqueries`; each sub-expression evaluation re-enters
    /// the iterative trampoline.
    #[allow(clippy::too_many_lines)]
    async fn eval_vector_in_expr_fallback(
        &self,
        expr: &Expr,
        memo_key: Option<usize>,
        lhs_width: usize,
        row: &[SqliteValue],
        col_map: &[(String, String, bool)],
        params: Option<&[SqliteValue]>,
    ) -> Result<SqliteValue> {
        let Expr::In {
            expr: e,
            set,
            not,
            span,
        } = expr
        else {
            unreachable!()
        };
        let normalized_set = normalize_bare_singleton_in_subquery(set);
        let set = normalized_set.as_ref();
        let bound_lhs_subquery = if let Expr::Subquery(select, _) = e.as_ref() {
            let mut bound = select.as_ref().clone();
            self.substitute_outer_refs_for_current_schema(&mut bound, row, col_map, None);
            self.validate_select_column_references(&bound)?;
            Some(bound)
        } else {
            None
        };
        if let InSet::List(values) = set {
            validate_vector_in_list_arity(lhs_width, values)?;
        }
        let remembered_list = memo_key.and_then(|key| {
            let memo = self.in_subquery_memo.borrow();
            memo.last()?.row_lists.get(&key)?.clone()
        });
        let materialized_list;
        let (list_span, list_exprs) = if let InSet::List(list) = set {
            (*span, list.as_slice())
        } else if let Some(list) = &remembered_list {
            (list.span, list.rows.as_slice())
        } else {
            let (subquery, rows) = match set {
                InSet::Subquery(subquery) => {
                    let mut sub_clone = subquery.as_ref().clone();
                    self.substitute_outer_refs_for_current_schema(
                        &mut sub_clone,
                        row,
                        col_map,
                        None,
                    );
                    let donor_subquery = sub_clone.clone();
                    self.validate_select_column_references(&donor_subquery)?;
                    self.validate_in_subquery_column_count(e, &donor_subquery)?;
                    let rows = self
                        .execute_nested_subquery_select(sub_clone, params, true)
                        .await?;
                    (donor_subquery, rows)
                }
                InSet::Table(name) => {
                    let subquery = in_table_name_to_select_statement(name);
                    self.validate_select_column_references(&subquery)?;
                    self.validate_in_subquery_column_count(e, &subquery)?;
                    let rows = self
                        .execute_nested_subquery_select(subquery.clone(), params, false)
                        .await?;
                    (subquery, rows)
                }
                InSet::List(_) => unreachable!(),
            };
            materialized_list = Arc::new(MaterializedRowList {
                span: in_list_set_span(),
                rows: self.materialize_in_subquery_rows(e, &subquery, rows)?,
            });
            if let Some(key) = memo_key
                && let Some(memo) = self.in_subquery_memo.borrow_mut().last_mut()
                && let Some(slot) = memo.row_lists.get_mut(&key)
            {
                *slot = Some(Arc::clone(&materialized_list));
            }
            (materialized_list.span, materialized_list.rows.as_slice())
        };
        // A written list is evaluated before the operand; the rows of a
        // subquery are values already.
        let written_rows = if is_in_list_set_span(list_span) {
            None
        } else {
            Some(
                self.eval_vector_in_list(list_exprs, row, col_map, params)
                    .await?,
            )
        };

        let (lhs_exprs, lhs) = match e.as_ref() {
            Expr::RowValue(lhs_exprs, _) => {
                let mut lhs = Vec::with_capacity(lhs_exprs.len());
                for lhs_expr in lhs_exprs {
                    lhs.push(
                        self.eval_expr_with_subqueries(lhs_expr, row, col_map, params)
                            .await?,
                    );
                }
                (lhs_exprs.clone(), lhs)
            }
            Expr::Subquery(select, _) => {
                let bound_select = bound_lhs_subquery
                    .clone()
                    .unwrap_or_else(|| select.as_ref().clone());
                let donor_select = bound_select.clone();
                let rows = self
                    .execute_nested_subquery_select(bound_select, params, true)
                    .await?;
                let lhs = rows.into_iter().next().map_or_else(
                    || vec![SqliteValue::Null; lhs_width],
                    |row| row.values,
                );
                if lhs.len() != lhs_width {
                    return Err(FrankenError::FunctionError(format!(
                        "sub-select returns {} columns - expected {lhs_width}",
                        lhs.len()
                    )));
                }
                let donor_metadata = self.resolve_in_rhs_donor_metadata(&donor_select);
                let schemas = self.schema.borrow().clone();
                let explicit_collations =
                    self.in_rhs_donor_explicit_collations_for_connection(&donor_select, &schemas);
                let lhs_exprs = lhs
                    .iter()
                    .enumerate()
                    .map(|(index, value)| {
                        let mut expr = Expr::BoundOuterValue {
                            value: value.clone(),
                            collation: donor_metadata
                                .columns
                                .get(index)
                                .and_then(|column| column.collation.clone())
                                .map_or(BoundCollation::Unspecified, BoundCollation::Named),
                            affinity: donor_metadata
                                .columns
                                .get(index)
                                .and_then(|column| column.affinity),
                            span: Span::ZERO,
                        };
                        if let Some(collation) =
                            explicit_collations.get(index).and_then(Clone::clone)
                        {
                            expr = Expr::Collate {
                                expr: Box::new(expr),
                                collation,
                                span: Span::ZERO,
                            };
                        }
                        expr
                    })
                    .collect();
                (lhs_exprs, lhs)
            }
            _ => unreachable!("multi-column IN LHS shape checked above"),
        };
        let rhs_rows = if let Some(rows) = written_rows {
            rows
        } else {
            let comparison = |index: usize, donor: &Expr| {
                self.vector_in_field_comparison(lhs_exprs.get(index)?, donor, row, col_map)
            };
            if let Some(answer) =
                search_in_row_list_set(list_span, &lhs, list_exprs, *not, comparison)
            {
                return Ok(answer);
            }
            self.eval_vector_in_list(list_exprs, row, col_map, params)
                .await?
        };
        let donor_exprs = list_exprs.last().map(|list_item| match list_item {
            Expr::RowValue(values, _) => values.as_slice(),
            other => std::slice::from_ref(other),
        });
        let mut saw_null = false;
        for (list_item, rhs) in list_exprs.iter().zip(&rhs_rows) {
            let rhs_exprs = match list_item {
                Expr::RowValue(values, _) => values.as_slice(),
                other => std::slice::from_ref(other),
            };
            debug_assert_eq!(rhs_exprs.len(), lhs.len());
            let mut tuple_has_null = false;
            let mut tuple_all_equal = true;
            for (field_index, (lhs_expr, lhs_value)) in
                lhs_exprs.iter().zip(lhs.iter()).enumerate()
            {
                let rhs_value = &rhs[field_index];
                if lhs_value.is_null() || rhs_value.is_null() {
                    tuple_has_null = true;
                } else if donor_exprs
                    .and_then(|donors| donors.get(field_index))
                    .is_none_or(|donor_expr| {
                        self.compare_vector_in_field_for_current_row(
                            lhs_expr, lhs_value, donor_expr, rhs_value, row, col_map,
                        ) != std::cmp::Ordering::Equal
                    })
                {
                    tuple_all_equal = false;
                    break;
                }
            }
            if tuple_all_equal && !tuple_has_null {
                return Ok(SqliteValue::Integer(i64::from(!*not)));
            }
            if tuple_all_equal {
                saw_null = true;
            }
        }
        if saw_null {
            Ok(SqliteValue::Null)
        } else {
            Ok(SqliteValue::Integer(i64::from(*not)))
        }
    }
}

enum TrampolineResult {
    Value(SqliteValue),
    Truth(Option<bool>),
    Rows(Vec<Row>),
}

async fn start_select_columns<'a>(
    columns: Vec<ResultColumn>,
    postprocess: SelectPostprocessMeta,
    conts: &mut Vec<EvalCont<'a>>,
    select_depth: &mut usize,
    connection: &Connection,
) -> Result<EvalWork<'a>> {
    let mut remaining_cols = VecDeque::from(columns);
    if let Some(first_col) = remaining_cols.pop_front() {
        let total = remaining_cols.len() + 1;
        match first_col {
            ResultColumn::Expr { expr, .. } => {
                conts.push(EvalCont::SelectNextCol {
                    remaining_cols,
                    values: Vec::with_capacity(total),
                    postprocess,
                });
                Ok(EvalWork::EvalExpr(ExprNode::Owned(expr)))
            }
            ResultColumn::Star | ResultColumn::TableStar(_) => {
                remaining_cols.push_front(first_col);
                Err(fromless_star_error(remaining_cols.make_contiguous())
                    .unwrap_or_else(no_tables_specified_error))
            }
        }
    } else {
        let mut rows = vec![Row { values: Vec::new() }];
        connection
            .finish_select_postprocess(&mut rows, postprocess)
            .await?;
        *select_depth = select_depth.saturating_sub(1);
        Ok(EvalWork::DeliverRows(rows))
    }
}

fn finish_binary_op_after_inline<'a>(
    op: BinaryOp,
    left: ExprNode<'a>,
    right: ExprNode<'a>,
    row: &[SqliteValue],
    col_map: &[(String, String, bool)],
    conts: &mut Vec<EvalCont<'a>>,
) -> Result<EvalWork<'a>> {
    let is_cmp = matches!(
        op,
        BinaryOp::Eq
            | BinaryOp::Ne
            | BinaryOp::Lt
            | BinaryOp::Le
            | BinaryOp::Gt
            | BinaryOp::Ge
            | BinaryOp::Is
            | BinaryOp::IsNot
    );
    if is_cmp
        && (matches!(left.as_expr(), Expr::RowValue(..))
            || matches!(right.as_expr(), Expr::RowValue(..)))
    {
        let val = eval_join_row_value_comparison(left.as_expr(), op, right.as_expr(), row, col_map)?;
        return Ok(EvalWork::DeliverValue(val));
    }
    let left_meta = is_cmp.then(|| shallow_expr_meta(left.as_expr()));
    let right_meta = is_cmp.then(|| shallow_expr_meta(right.as_expr()));
    conts.push(EvalCont::BinaryOpAfterLeft {
        op,
        right,
        left_meta,
        right_meta,
    });
    Ok(EvalWork::EvalExpr(left))
}

fn advance_case_simple<'a>(
    operand_meta: Expr,
    base_val: SqliteValue,
    mut whens: VecDeque<(ExprNode<'a>, ExprNode<'a>)>,
    else_expr: Option<ExprNode<'a>>,
    conts: &mut Vec<EvalCont<'a>>,
) -> EvalWork<'a> {
    if let Some((when_expr, then_expr)) = whens.pop_front() {
        if node_is_collated_subquery(&when_expr) {
            conts.push(EvalCont::CaseSimpleAfterInlineWhen {
                operand_meta,
                base_val,
                then_expr,
                remaining_whens: whens,
                else_expr,
            });
            EvalWork::InlineOperand {
                expr: when_expr,
                allow_vector: false,
            }
        } else {
            let when_meta = shallow_expr_meta(when_expr.as_expr());
            conts.push(EvalCont::CaseSimpleAfterWhenVal {
                operand_meta,
                base_val,
                when_meta,
                then_expr,
                remaining_whens: whens,
                else_expr,
            });
            EvalWork::EvalExpr(when_expr)
        }
    } else {
        enter_case_else(else_expr, conts)
    }
}

/// Evaluate the branch a CASE chose. As in `eval_case_branch`, the value keeps
/// that branch's JSON subtype and nothing a WHEN condition left behind
/// (bd-2d3lm).
fn enter_case_branch<'a>(branch: ExprNode<'a>, conts: &mut Vec<EvalCont<'a>>) -> EvalWork<'a> {
    LAST_VARYING_RESULT_SUBTYPE.with(|cell| cell.set(0));
    conts.push(EvalCont::CaseBranch(ArgSubtypeHint::from_expr(
        branch.as_expr(),
    )));
    EvalWork::EvalExpr(branch)
}

fn enter_case_else<'a>(
    else_expr: Option<ExprNode<'a>>,
    conts: &mut Vec<EvalCont<'a>>,
) -> EvalWork<'a> {
    if let Some(branch) = else_expr {
        enter_case_branch(branch, conts)
    } else {
        record_inline_coalesce_subtype(0);
        EvalWork::DeliverValue(SqliteValue::Null)
    }
}

fn advance_case_searched<'a>(
    mut whens: VecDeque<(ExprNode<'a>, ExprNode<'a>)>,
    else_expr: Option<ExprNode<'a>>,
    conts: &mut Vec<EvalCont<'a>>,
) -> EvalWork<'a> {
    if let Some((when_expr, then_expr)) = whens.pop_front() {
        conts.push(EvalCont::CaseSearchedAfterCond {
            then_expr,
            remaining_whens: whens,
            else_expr,
        });
        EvalWork::EvalTruth {
            expr: when_expr,
            seeking_true: true,
        }
    } else {
        enter_case_else(else_expr, conts)
    }
}
