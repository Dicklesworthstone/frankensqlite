//! Iterative (O(1) native stack) `Clone`, `PartialEq`, `Drop`, and expression
//! predicates for recursive SQL AST types.
//!
//! Deeply nested expressions and subqueries (up to `SQLITE_MAX_EXPR_DEPTH` =
//! 1000, or deeper synthetic ASTs in tests) previously relied on compiler-derived
//! recursion for `Clone`, `PartialEq`, and `Drop`, consuming megabytes of native
//! stack per clone. Every traversal here runs over an explicit heap-spillable
//! `SmallVec` stack so shallow ASTs stay inline without heap allocation while
//! deep ASTs use constant native stack.

use smallvec::SmallVec;

#[allow(clippy::wildcard_imports)]
use crate::*;

// ---------------------------------------------------------------------------
// Iterative Clone
// ---------------------------------------------------------------------------

enum CloneTask<'a> {
    Expr(&'a Expr),
    Select(&'a SelectStatement),
    Core(&'a SelectCore),
    From(&'a FromClause),
    Source(&'a TableOrSubquery),
    Window(&'a WindowSpec),

    FinishBinaryOp(BinaryOp, Span),
    FinishUnaryOp(UnaryOp, Span),
    FinishBetween(bool, Span),
    FinishInList(usize, bool, Span),
    FinishInSubquery(bool, Span),
    FinishInTable(&'a QualifiedName, bool, Span),
    FinishLike(bool, LikeOp, bool, Span),
    FinishCase {
        has_operand: bool,
        when_count: usize,
        has_else: bool,
        span: Span,
    },
    FinishCast(&'a TypeName, Span),
    FinishExists(bool, Span),
    FinishSubquery(Span),
    FinishFunctionCall {
        name: &'a str,
        arg_count: Option<usize>,
        distinct: bool,
        order_by: &'a [OrderingTerm],
        has_filter: bool,
        has_over: bool,
        span: Span,
    },
    FinishCollate(&'a str, Span),
    FinishIsNull(bool, Span),
    FinishRaise(RaiseAction, bool, Span),
    FinishJsonAccess(JsonArrow, Span),
    FinishRowValue(usize, Span),

    FinishSelect {
        with: Option<&'a WithClause>,
        compounds: &'a [(CompoundOp, SelectCore)],
        order_by: &'a [OrderingTerm],
        has_limit: bool,
        has_offset: bool,
    },
    FinishSelectCore {
        distinct: Distinctness,
        columns: &'a [ResultColumn],
        has_from: bool,
        has_where: bool,
        group_by_len: usize,
        has_having: bool,
        windows: &'a [WindowDef],
    },
    FinishValuesCore {
        rows: &'a [Vec<Expr>],
        representation: ValuesRepresentation,
    },
    FinishFrom(&'a [JoinClause]),
    FinishSourceSubquery(&'a Option<String>),
    FinishSourceTableFunction {
        schema: &'a Option<String>,
        name: &'a str,
        arg_count: usize,
        alias: &'a Option<String>,
    },
    FinishSourceParenJoin,
    FinishWindow {
        window_ref: &'a Option<WindowReference>,
        partition_by_len: usize,
        order_by: &'a [OrderingTerm],
        frame: Option<&'a FrameSpec>,
    },
}

struct AstCloner<'a> {
    tasks: SmallVec<[CloneTask<'a>; 32]>,
    exprs: SmallVec<[Expr; 32]>,
    selects: SmallVec<[SelectStatement; 8]>,
    cores: SmallVec<[SelectCore; 8]>,
    froms: SmallVec<[FromClause; 8]>,
    sources: SmallVec<[TableOrSubquery; 8]>,
    windows: SmallVec<[WindowSpec; 4]>,
}

impl<'a> AstCloner<'a> {
    fn new() -> Self {
        Self {
            tasks: SmallVec::new(),
            exprs: SmallVec::new(),
            selects: SmallVec::new(),
            cores: SmallVec::new(),
            froms: SmallVec::new(),
            sources: SmallVec::new(),
            windows: SmallVec::new(),
        }
    }

    fn pop_expr(&mut self) -> Expr {
        self.exprs.pop().expect("AstCloner expr stack underflow")
    }

    fn pop_exprs(&mut self, count: usize) -> Vec<Expr> {
        let start = self.exprs.len() - count;
        self.exprs.drain(start..).collect()
    }

    fn pop_select(&mut self) -> SelectStatement {
        self.selects
            .pop()
            .expect("AstCloner select stack underflow")
    }

    fn pop_selects(&mut self, count: usize) -> Vec<SelectStatement> {
        let start = self.selects.len() - count;
        self.selects.drain(start..).collect()
    }

    fn pop_core(&mut self) -> SelectCore {
        self.cores.pop().expect("AstCloner core stack underflow")
    }

    fn pop_cores(&mut self, count: usize) -> Vec<SelectCore> {
        let start = self.cores.len() - count;
        self.cores.drain(start..).collect()
    }

    fn pop_from(&mut self) -> FromClause {
        self.froms.pop().expect("AstCloner from stack underflow")
    }

    fn pop_source(&mut self) -> TableOrSubquery {
        self.sources
            .pop()
            .expect("AstCloner source stack underflow")
    }

    fn pop_sources(&mut self, count: usize) -> Vec<TableOrSubquery> {
        let start = self.sources.len() - count;
        self.sources.drain(start..).collect()
    }

    fn pop_window(&mut self) -> WindowSpec {
        self.windows
            .pop()
            .expect("AstCloner window stack underflow")
    }

    fn pop_windows(&mut self, count: usize) -> Vec<WindowSpec> {
        let start = self.windows.len() - count;
        self.windows.drain(start..).collect()
    }

    fn push_ordering_exprs_rev(&mut self, terms: &'a [OrderingTerm]) {
        for term in terms.iter().rev() {
            self.tasks.push(CloneTask::Expr(&term.expr));
        }
    }

    fn push_frame_bound_expr(&mut self, bound: &'a FrameBound) {
        if let FrameBound::Preceding(expr) | FrameBound::Following(expr) = bound {
            self.tasks.push(CloneTask::Expr(expr));
        }
    }

    fn finish_frame_bound(&mut self, bound: &FrameBound) -> FrameBound {
        match bound {
            FrameBound::UnboundedPreceding => FrameBound::UnboundedPreceding,
            FrameBound::Preceding(_) => FrameBound::Preceding(Box::new(self.pop_expr())),
            FrameBound::CurrentRow => FrameBound::CurrentRow,
            FrameBound::Following(_) => FrameBound::Following(Box::new(self.pop_expr())),
            FrameBound::UnboundedFollowing => FrameBound::UnboundedFollowing,
        }
    }

    #[allow(clippy::too_many_lines)]
    fn run(&mut self) {
        while let Some(task) = self.tasks.pop() {
            match task {
                CloneTask::Expr(expr) => self.visit_expr(expr),
                CloneTask::Select(select) => self.visit_select(select),
                CloneTask::Core(core) => self.visit_core(core),
                CloneTask::From(from) => self.visit_from(from),
                CloneTask::Source(source) => self.visit_source(source),
                CloneTask::Window(window) => self.visit_window(window),

                CloneTask::FinishBinaryOp(op, span) => {
                    let right = self.pop_expr();
                    let left = self.pop_expr();
                    self.exprs.push(Expr::BinaryOp {
                        left: Box::new(left),
                        op,
                        right: Box::new(right),
                        span,
                    });
                }
                CloneTask::FinishUnaryOp(op, span) => {
                    let expr = self.pop_expr();
                    self.exprs.push(Expr::UnaryOp {
                        op,
                        expr: Box::new(expr),
                        span,
                    });
                }
                CloneTask::FinishBetween(not, span) => {
                    let high = self.pop_expr();
                    let low = self.pop_expr();
                    let expr = self.pop_expr();
                    self.exprs.push(Expr::Between {
                        expr: Box::new(expr),
                        low: Box::new(low),
                        high: Box::new(high),
                        not,
                        span,
                    });
                }
                CloneTask::FinishInList(count, not, span) => {
                    let items = self.pop_exprs(count);
                    let expr = self.pop_expr();
                    self.exprs.push(Expr::In {
                        expr: Box::new(expr),
                        set: InSet::List(items),
                        not,
                        span,
                    });
                }
                CloneTask::FinishInSubquery(not, span) => {
                    let subquery = self.pop_select();
                    let expr = self.pop_expr();
                    self.exprs.push(Expr::In {
                        expr: Box::new(expr),
                        set: InSet::Subquery(Box::new(subquery)),
                        not,
                        span,
                    });
                }
                CloneTask::FinishInTable(name, not, span) => {
                    let expr = self.pop_expr();
                    self.exprs.push(Expr::In {
                        expr: Box::new(expr),
                        set: InSet::Table(name.clone()),
                        not,
                        span,
                    });
                }
                CloneTask::FinishLike(has_escape, op, not, span) => {
                    let escape = has_escape.then(|| Box::new(self.pop_expr()));
                    let pattern = self.pop_expr();
                    let expr = self.pop_expr();
                    self.exprs.push(Expr::Like {
                        expr: Box::new(expr),
                        pattern: Box::new(pattern),
                        escape,
                        op,
                        not,
                        span,
                    });
                }
                CloneTask::FinishCase {
                    has_operand,
                    when_count,
                    has_else,
                    span,
                } => {
                    let else_expr = has_else.then(|| Box::new(self.pop_expr()));
                    let mut raw_whens = self.pop_exprs(when_count * 2).into_iter();
                    let mut whens = Vec::with_capacity(when_count);
                    while let (Some(when), Some(then)) = (raw_whens.next(), raw_whens.next()) {
                        whens.push((when, then));
                    }
                    let operand = has_operand.then(|| Box::new(self.pop_expr()));
                    self.exprs.push(Expr::Case {
                        operand,
                        whens,
                        else_expr,
                        span,
                    });
                }
                CloneTask::FinishCast(type_name, span) => {
                    let expr = self.pop_expr();
                    self.exprs.push(Expr::Cast {
                        expr: Box::new(expr),
                        type_name: type_name.clone(),
                        span,
                    });
                }
                CloneTask::FinishExists(not, span) => {
                    let subquery = self.pop_select();
                    self.exprs.push(Expr::Exists {
                        subquery: Box::new(subquery),
                        not,
                        span,
                    });
                }
                CloneTask::FinishSubquery(span) => {
                    let subquery = self.pop_select();
                    self.exprs.push(Expr::Subquery(Box::new(subquery), span));
                }
                CloneTask::FinishFunctionCall {
                    name,
                    arg_count,
                    distinct,
                    order_by,
                    has_filter,
                    has_over,
                    span,
                } => {
                    let over = has_over.then(|| self.pop_window());
                    let filter = has_filter.then(|| Box::new(self.pop_expr()));
                    let order_exprs = self.pop_exprs(order_by.len());
                    let cloned_order_by = order_by
                        .iter()
                        .zip(order_exprs)
                        .map(|(term, expr)| OrderingTerm {
                            expr,
                            direction: term.direction,
                            nulls: term.nulls,
                        })
                        .collect();
                    let args = match arg_count {
                        None => FunctionArgs::Star,
                        Some(count) => FunctionArgs::List(self.pop_exprs(count)),
                    };
                    self.exprs.push(Expr::FunctionCall {
                        name: name.to_owned(),
                        args,
                        distinct,
                        order_by: cloned_order_by,
                        filter,
                        over,
                        span,
                    });
                }
                CloneTask::FinishCollate(collation, span) => {
                    let expr = self.pop_expr();
                    self.exprs.push(Expr::Collate {
                        expr: Box::new(expr),
                        collation: collation.to_owned(),
                        span,
                    });
                }
                CloneTask::FinishIsNull(not, span) => {
                    let expr = self.pop_expr();
                    self.exprs.push(Expr::IsNull {
                        expr: Box::new(expr),
                        not,
                        span,
                    });
                }
                CloneTask::FinishRaise(action, has_message, span) => {
                    let message = has_message.then(|| Box::new(self.pop_expr()));
                    self.exprs.push(Expr::Raise {
                        action,
                        message,
                        span,
                    });
                }
                CloneTask::FinishJsonAccess(arrow, span) => {
                    let path = self.pop_expr();
                    let expr = self.pop_expr();
                    self.exprs.push(Expr::JsonAccess {
                        expr: Box::new(expr),
                        path: Box::new(path),
                        arrow,
                        span,
                    });
                }
                CloneTask::FinishRowValue(count, span) => {
                    let items = self.pop_exprs(count);
                    self.exprs.push(Expr::RowValue(items, span));
                }

                CloneTask::FinishSelect {
                    with,
                    compounds,
                    order_by,
                    has_limit,
                    has_offset,
                } => {
                    let limit = if has_limit {
                        let offset = has_offset.then(|| self.pop_expr());
                        let limit_expr = self.pop_expr();
                        Some(LimitClause {
                            limit: limit_expr,
                            offset,
                        })
                    } else {
                        None
                    };
                    let order_exprs = self.pop_exprs(order_by.len());
                    let cloned_order_by = order_by
                        .iter()
                        .zip(order_exprs)
                        .map(|(term, expr)| OrderingTerm {
                            expr,
                            direction: term.direction,
                            nulls: term.nulls,
                        })
                        .collect();
                    let compound_cores = self.pop_cores(compounds.len());
                    let cloned_compounds = compounds
                        .iter()
                        .zip(compound_cores)
                        .map(|((op, _), core)| (*op, core))
                        .collect();
                    let primary_core = self.pop_core();
                    let cloned_with = with.map(|with_clause| {
                        let queries = self.pop_selects(with_clause.ctes.len());
                        let ctes = with_clause
                            .ctes
                            .iter()
                            .zip(queries)
                            .map(|(cte, query)| Cte {
                                name: cte.name.clone(),
                                columns: cte.columns.clone(),
                                materialized: cte.materialized,
                                query,
                            })
                            .collect();
                        WithClause {
                            recursive: with_clause.recursive,
                            ctes,
                        }
                    });
                    self.selects.push(SelectStatement {
                        with: cloned_with,
                        body: SelectBody {
                            select: primary_core,
                            compounds: cloned_compounds,
                        },
                        order_by: cloned_order_by,
                        limit,
                    });
                }
                CloneTask::FinishSelectCore {
                    distinct,
                    columns,
                    has_from,
                    has_where,
                    group_by_len,
                    has_having,
                    windows,
                } => {
                    let window_specs = self.pop_windows(windows.len());
                    let cloned_windows = windows
                        .iter()
                        .zip(window_specs)
                        .map(|(def, spec)| WindowDef {
                            name: def.name.clone(),
                            spec,
                        })
                        .collect();
                    let having = has_having.then(|| Box::new(self.pop_expr()));
                    let group_by = self.pop_exprs(group_by_len);
                    let where_clause = has_where.then(|| Box::new(self.pop_expr()));
                    let from = has_from.then(|| self.pop_from());
                    let expr_col_count = columns
                        .iter()
                        .filter(|col| matches!(col, ResultColumn::Expr { .. }))
                        .count();
                    let mut col_exprs = self.pop_exprs(expr_col_count).into_iter();
                    let cloned_columns = columns
                        .iter()
                        .map(|col| match col {
                            ResultColumn::Star => ResultColumn::Star,
                            ResultColumn::TableStar(name) => ResultColumn::TableStar(name.clone()),
                            ResultColumn::Expr { alias, .. } => ResultColumn::Expr {
                                expr: col_exprs
                                    .next()
                                    .expect("AstCloner result column expr count mismatch"),
                                alias: alias.clone(),
                            },
                        })
                        .collect();
                    self.cores.push(SelectCore::Select {
                        distinct,
                        columns: cloned_columns,
                        from,
                        where_clause,
                        group_by,
                        having,
                        windows: cloned_windows,
                    });
                }
                CloneTask::FinishValuesCore {
                    rows,
                    representation,
                } => {
                    let total_exprs: usize = rows.iter().map(Vec::len).sum();
                    let mut all_exprs = self.pop_exprs(total_exprs).into_iter();
                    let cloned_rows = rows
                        .iter()
                        .map(|row| all_exprs.by_ref().take(row.len()).collect())
                        .collect();
                    self.cores.push(SelectCore::Values(ValuesClause {
                        rows: cloned_rows,
                        representation,
                    }));
                }
                CloneTask::FinishFrom(joins) => {
                    let on_count = joins
                        .iter()
                        .filter(|join| matches!(join.constraint, Some(JoinConstraint::On(_))))
                        .count();
                    let mut on_exprs = self.pop_exprs(on_count).into_iter();
                    let join_sources = self.pop_sources(joins.len());
                    let cloned_joins = joins
                        .iter()
                        .zip(join_sources)
                        .map(|(join, table)| {
                            let constraint = match &join.constraint {
                                None => None,
                                Some(JoinConstraint::On(_)) => Some(JoinConstraint::On(
                                    on_exprs
                                        .next()
                                        .expect("AstCloner join ON expr count mismatch"),
                                )),
                                Some(JoinConstraint::Using(cols)) => {
                                    Some(JoinConstraint::Using(cols.clone()))
                                }
                            };
                            JoinClause {
                                join_type: join.join_type,
                                table,
                                constraint,
                                omitted_using: join.omitted_using.clone(),
                            }
                        })
                        .collect();
                    let source = self.pop_source();
                    self.froms.push(FromClause {
                        source,
                        joins: cloned_joins,
                    });
                }
                CloneTask::FinishSourceSubquery(alias) => {
                    let query = self.pop_select();
                    self.sources.push(TableOrSubquery::Subquery {
                        query: Box::new(query),
                        alias: alias.clone(),
                    });
                }
                CloneTask::FinishSourceTableFunction {
                    schema,
                    name,
                    arg_count,
                    alias,
                } => {
                    let args = self.pop_exprs(arg_count);
                    self.sources.push(TableOrSubquery::TableFunction {
                        schema: schema.clone(),
                        name: name.to_owned(),
                        args,
                        alias: alias.clone(),
                    });
                }
                CloneTask::FinishSourceParenJoin => {
                    let from = self.pop_from();
                    self.sources
                        .push(TableOrSubquery::ParenJoin(Box::new(from)));
                }
                CloneTask::FinishWindow {
                    window_ref,
                    partition_by_len,
                    order_by,
                    frame,
                } => {
                    let cloned_frame = frame.map(|frame_spec| {
                        let end = frame_spec
                            .end
                            .as_ref()
                            .map(|bound| self.finish_frame_bound(bound));
                        let start = self.finish_frame_bound(&frame_spec.start);
                        FrameSpec {
                            frame_type: frame_spec.frame_type,
                            start,
                            end,
                            exclude: frame_spec.exclude,
                        }
                    });
                    let order_exprs = self.pop_exprs(order_by.len());
                    let cloned_order_by = order_by
                        .iter()
                        .zip(order_exprs)
                        .map(|(term, expr)| OrderingTerm {
                            expr,
                            direction: term.direction,
                            nulls: term.nulls,
                        })
                        .collect();
                    let partition_by = self.pop_exprs(partition_by_len);
                    self.windows.push(WindowSpec {
                        window_ref: window_ref.clone(),
                        partition_by,
                        order_by: cloned_order_by,
                        frame: cloned_frame,
                    });
                }
            }
        }
    }

    fn visit_expr(&mut self, expr: &'a Expr) {
        match expr {
            Expr::Literal(lit, span) => {
                self.exprs.push(Expr::Literal(lit.clone(), *span));
            }
            Expr::BoundOuterValue {
                value,
                collation,
                affinity,
                span,
            } => {
                self.exprs.push(Expr::BoundOuterValue {
                    value: value.clone(),
                    collation: collation.clone(),
                    affinity: *affinity,
                    span: *span,
                });
            }
            Expr::Column(col, span) => {
                self.exprs.push(Expr::Column(col.clone(), *span));
            }
            Expr::Placeholder(placeholder, span) => {
                self.exprs
                    .push(Expr::Placeholder(placeholder.clone(), *span));
            }
            Expr::BinaryOp {
                left,
                op,
                right,
                span,
            } => {
                self.tasks.push(CloneTask::FinishBinaryOp(*op, *span));
                self.tasks.push(CloneTask::Expr(right));
                self.tasks.push(CloneTask::Expr(left));
            }
            Expr::UnaryOp { op, expr, span } => {
                self.tasks.push(CloneTask::FinishUnaryOp(*op, *span));
                self.tasks.push(CloneTask::Expr(expr));
            }
            Expr::Between {
                expr,
                low,
                high,
                not,
                span,
            } => {
                self.tasks.push(CloneTask::FinishBetween(*not, *span));
                self.tasks.push(CloneTask::Expr(high));
                self.tasks.push(CloneTask::Expr(low));
                self.tasks.push(CloneTask::Expr(expr));
            }
            Expr::In {
                expr,
                set,
                not,
                span,
            } => match set {
                InSet::List(items) => {
                    self.tasks
                        .push(CloneTask::FinishInList(items.len(), *not, *span));
                    for item in items.iter().rev() {
                        self.tasks.push(CloneTask::Expr(item));
                    }
                    self.tasks.push(CloneTask::Expr(expr));
                }
                InSet::Subquery(subquery) => {
                    self.tasks.push(CloneTask::FinishInSubquery(*not, *span));
                    self.tasks.push(CloneTask::Select(subquery));
                    self.tasks.push(CloneTask::Expr(expr));
                }
                InSet::Table(name) => {
                    self.tasks.push(CloneTask::FinishInTable(name, *not, *span));
                    self.tasks.push(CloneTask::Expr(expr));
                }
            },
            Expr::Like {
                expr,
                pattern,
                escape,
                op,
                not,
                span,
            } => {
                self.tasks
                    .push(CloneTask::FinishLike(escape.is_some(), *op, *not, *span));
                if let Some(esc) = escape {
                    self.tasks.push(CloneTask::Expr(esc));
                }
                self.tasks.push(CloneTask::Expr(pattern));
                self.tasks.push(CloneTask::Expr(expr));
            }
            Expr::Case {
                operand,
                whens,
                else_expr,
                span,
            } => {
                self.tasks.push(CloneTask::FinishCase {
                    has_operand: operand.is_some(),
                    when_count: whens.len(),
                    has_else: else_expr.is_some(),
                    span: *span,
                });
                if let Some(else_e) = else_expr {
                    self.tasks.push(CloneTask::Expr(else_e));
                }
                for (when, then) in whens.iter().rev() {
                    self.tasks.push(CloneTask::Expr(then));
                    self.tasks.push(CloneTask::Expr(when));
                }
                if let Some(op) = operand {
                    self.tasks.push(CloneTask::Expr(op));
                }
            }
            Expr::Cast {
                expr,
                type_name,
                span,
            } => {
                self.tasks.push(CloneTask::FinishCast(type_name, *span));
                self.tasks.push(CloneTask::Expr(expr));
            }
            Expr::Exists {
                subquery,
                not,
                span,
            } => {
                self.tasks.push(CloneTask::FinishExists(*not, *span));
                self.tasks.push(CloneTask::Select(subquery));
            }
            Expr::Subquery(subquery, span) => {
                self.tasks.push(CloneTask::FinishSubquery(*span));
                self.tasks.push(CloneTask::Select(subquery));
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
                let arg_count = match args {
                    FunctionArgs::Star => None,
                    FunctionArgs::List(list) => Some(list.len()),
                };
                self.tasks.push(CloneTask::FinishFunctionCall {
                    name,
                    arg_count,
                    distinct: *distinct,
                    order_by,
                    has_filter: filter.is_some(),
                    has_over: over.is_some(),
                    span: *span,
                });
                if let Some(window) = over {
                    self.tasks.push(CloneTask::Window(window));
                }
                if let Some(filter_expr) = filter {
                    self.tasks.push(CloneTask::Expr(filter_expr));
                }
                self.push_ordering_exprs_rev(order_by);
                if let FunctionArgs::List(list) = args {
                    for arg in list.iter().rev() {
                        self.tasks.push(CloneTask::Expr(arg));
                    }
                }
            }
            Expr::Collate {
                expr,
                collation,
                span,
            } => {
                self.tasks.push(CloneTask::FinishCollate(collation, *span));
                self.tasks.push(CloneTask::Expr(expr));
            }
            Expr::IsNull { expr, not, span } => {
                self.tasks.push(CloneTask::FinishIsNull(*not, *span));
                self.tasks.push(CloneTask::Expr(expr));
            }
            Expr::Raise {
                action,
                message,
                span,
            } => {
                self.tasks
                    .push(CloneTask::FinishRaise(*action, message.is_some(), *span));
                if let Some(msg) = message {
                    self.tasks.push(CloneTask::Expr(msg));
                }
            }
            Expr::JsonAccess {
                expr,
                path,
                arrow,
                span,
            } => {
                self.tasks.push(CloneTask::FinishJsonAccess(*arrow, *span));
                self.tasks.push(CloneTask::Expr(path));
                self.tasks.push(CloneTask::Expr(expr));
            }
            Expr::RowValue(items, span) => {
                self.tasks
                    .push(CloneTask::FinishRowValue(items.len(), *span));
                for item in items.iter().rev() {
                    self.tasks.push(CloneTask::Expr(item));
                }
            }
        }
    }

    fn visit_select(&mut self, select: &'a SelectStatement) {
        self.tasks.push(CloneTask::FinishSelect {
            with: select.with.as_ref(),
            compounds: &select.body.compounds,
            order_by: &select.order_by,
            has_limit: select.limit.is_some(),
            has_offset: select
                .limit
                .as_ref()
                .is_some_and(|limit| limit.offset.is_some()),
        });
        if let Some(limit) = &select.limit {
            if let Some(offset) = &limit.offset {
                self.tasks.push(CloneTask::Expr(offset));
            }
            self.tasks.push(CloneTask::Expr(&limit.limit));
        }
        self.push_ordering_exprs_rev(&select.order_by);
        for (_, core) in select.body.compounds.iter().rev() {
            self.tasks.push(CloneTask::Core(core));
        }
        self.tasks.push(CloneTask::Core(&select.body.select));
        if let Some(with) = &select.with {
            for cte in with.ctes.iter().rev() {
                self.tasks.push(CloneTask::Select(&cte.query));
            }
        }
    }

    fn visit_core(&mut self, core: &'a SelectCore) {
        match core {
            SelectCore::Values(values) => {
                self.tasks.push(CloneTask::FinishValuesCore {
                    rows: &values.rows,
                    representation: values.representation,
                });
                for row in values.rows.iter().rev() {
                    for expr in row.iter().rev() {
                        self.tasks.push(CloneTask::Expr(expr));
                    }
                }
            }
            SelectCore::Select {
                distinct,
                columns,
                from,
                where_clause,
                group_by,
                having,
                windows,
            } => {
                self.tasks.push(CloneTask::FinishSelectCore {
                    distinct: *distinct,
                    columns,
                    has_from: from.is_some(),
                    has_where: where_clause.is_some(),
                    group_by_len: group_by.len(),
                    has_having: having.is_some(),
                    windows,
                });
                for window in windows.iter().rev() {
                    self.tasks.push(CloneTask::Window(&window.spec));
                }
                if let Some(hv) = having {
                    self.tasks.push(CloneTask::Expr(hv));
                }
                for expr in group_by.iter().rev() {
                    self.tasks.push(CloneTask::Expr(expr));
                }
                if let Some(wh) = where_clause {
                    self.tasks.push(CloneTask::Expr(wh));
                }
                if let Some(from_clause) = from {
                    self.tasks.push(CloneTask::From(from_clause));
                }
                for column in columns.iter().rev() {
                    if let ResultColumn::Expr { expr, .. } = column {
                        self.tasks.push(CloneTask::Expr(expr));
                    }
                }
            }
        }
    }

    fn visit_from(&mut self, from: &'a FromClause) {
        self.tasks.push(CloneTask::FinishFrom(&from.joins));
        for join in from.joins.iter().rev() {
            if let Some(JoinConstraint::On(expr)) = &join.constraint {
                self.tasks.push(CloneTask::Expr(expr));
            }
        }
        for join in from.joins.iter().rev() {
            self.tasks.push(CloneTask::Source(&join.table));
        }
        self.tasks.push(CloneTask::Source(&from.source));
    }

    fn visit_source(&mut self, source: &'a TableOrSubquery) {
        match source {
            TableOrSubquery::Table {
                name,
                alias,
                index_hint,
                time_travel,
            } => {
                self.sources.push(TableOrSubquery::Table {
                    name: name.clone(),
                    alias: alias.clone(),
                    index_hint: index_hint.clone(),
                    time_travel: time_travel.clone(),
                });
            }
            TableOrSubquery::Subquery { query, alias } => {
                self.tasks.push(CloneTask::FinishSourceSubquery(alias));
                self.tasks.push(CloneTask::Select(query));
            }
            TableOrSubquery::TableFunction {
                schema,
                name,
                args,
                alias,
            } => {
                self.tasks.push(CloneTask::FinishSourceTableFunction {
                    schema,
                    name,
                    arg_count: args.len(),
                    alias,
                });
                for arg in args.iter().rev() {
                    self.tasks.push(CloneTask::Expr(arg));
                }
            }
            TableOrSubquery::ParenJoin(from) => {
                self.tasks.push(CloneTask::FinishSourceParenJoin);
                self.tasks.push(CloneTask::From(from));
            }
        }
    }

    fn visit_window(&mut self, window: &'a WindowSpec) {
        self.tasks.push(CloneTask::FinishWindow {
            window_ref: &window.window_ref,
            partition_by_len: window.partition_by.len(),
            order_by: &window.order_by,
            frame: window.frame.as_ref(),
        });
        if let Some(frame) = &window.frame {
            if let Some(end) = &frame.end {
                self.push_frame_bound_expr(end);
            }
            self.push_frame_bound_expr(&frame.start);
        }
        self.push_ordering_exprs_rev(&window.order_by);
        for expr in window.partition_by.iter().rev() {
            self.tasks.push(CloneTask::Expr(expr));
        }
    }
}

pub(crate) fn clone_expr(expr: &Expr) -> Expr {
    match expr {
        Expr::Literal(lit, span) => Expr::Literal(lit.clone(), *span),
        Expr::BoundOuterValue {
            value,
            collation,
            affinity,
            span,
        } => Expr::BoundOuterValue {
            value: value.clone(),
            collation: collation.clone(),
            affinity: *affinity,
            span: *span,
        },
        Expr::Column(col, span) => Expr::Column(col.clone(), *span),
        Expr::Placeholder(placeholder, span) => Expr::Placeholder(placeholder.clone(), *span),
        _ => {
            let mut cloner = AstCloner::new();
            cloner.tasks.push(CloneTask::Expr(expr));
            cloner.run();
            cloner.pop_expr()
        }
    }
}

pub(crate) fn clone_select(select: &SelectStatement) -> SelectStatement {
    let mut cloner = AstCloner::new();
    cloner.tasks.push(CloneTask::Select(select));
    cloner.run();
    cloner.pop_select()
}

pub(crate) fn clone_from(from: &FromClause) -> FromClause {
    let mut cloner = AstCloner::new();
    cloner.tasks.push(CloneTask::From(from));
    cloner.run();
    cloner.pop_from()
}

pub(crate) fn clone_select_body(body: &SelectBody) -> SelectBody {
    let mut cloner = AstCloner::new();
    for (_, core) in body.compounds.iter().rev() {
        cloner.tasks.push(CloneTask::Core(core));
    }
    cloner.tasks.push(CloneTask::Core(&body.select));
    cloner.run();
    let compound_cores = cloner.pop_cores(body.compounds.len());
    let select = cloner.pop_core();
    let compounds = body
        .compounds
        .iter()
        .zip(compound_cores)
        .map(|((op, _), core)| (*op, core))
        .collect();
    SelectBody { select, compounds }
}

// ---------------------------------------------------------------------------
// Iterative PartialEq
// ---------------------------------------------------------------------------

enum EqPair<'a> {
    Expr(&'a Expr, &'a Expr),
    Select(&'a SelectStatement, &'a SelectStatement),
    Core(&'a SelectCore, &'a SelectCore),
    From(&'a FromClause, &'a FromClause),
    Source(&'a TableOrSubquery, &'a TableOrSubquery),
    Window(&'a WindowSpec, &'a WindowSpec),
}

fn push_ordering_eq<'a>(
    a: &'a [OrderingTerm],
    b: &'a [OrderingTerm],
    stack: &mut SmallVec<[EqPair<'a>; 32]>,
) -> bool {
    if a.len() != b.len() {
        return false;
    }
    for (left, right) in a.iter().zip(b) {
        if left.direction != right.direction || left.nulls != right.nulls {
            return false;
        }
        stack.push(EqPair::Expr(&left.expr, &right.expr));
    }
    true
}

fn push_frame_bound_eq<'a>(
    a: &'a FrameBound,
    b: &'a FrameBound,
    stack: &mut SmallVec<[EqPair<'a>; 32]>,
) -> bool {
    match (a, b) {
        (FrameBound::UnboundedPreceding, FrameBound::UnboundedPreceding)
        | (FrameBound::CurrentRow, FrameBound::CurrentRow)
        | (FrameBound::UnboundedFollowing, FrameBound::UnboundedFollowing) => true,
        (FrameBound::Preceding(e1), FrameBound::Preceding(e2))
        | (FrameBound::Following(e1), FrameBound::Following(e2)) => {
            stack.push(EqPair::Expr(e1, e2));
            true
        }
        _ => false,
    }
}

#[allow(clippy::too_many_lines)]
fn run_eq_pairs(mut stack: SmallVec<[EqPair<'_>; 32]>) -> bool {
    while let Some(pair) = stack.pop() {
        match pair {
            EqPair::Expr(a, b) => match (a, b) {
                (Expr::Literal(l1, _), Expr::Literal(l2, _)) => {
                    if l1 != l2 {
                        return false;
                    }
                }
                (
                    Expr::BoundOuterValue {
                        value: v1,
                        collation: c1,
                        affinity: a1,
                        ..
                    },
                    Expr::BoundOuterValue {
                        value: v2,
                        collation: c2,
                        affinity: a2,
                        ..
                    },
                ) => {
                    if v1.storage_class() != v2.storage_class() || v1 != v2 || c1 != c2 || a1 != a2
                    {
                        return false;
                    }
                }
                (Expr::Column(c1, _), Expr::Column(c2, _)) => {
                    if c1 != c2 {
                        return false;
                    }
                }
                (
                    Expr::BinaryOp {
                        left: l1,
                        op: o1,
                        right: r1,
                        ..
                    },
                    Expr::BinaryOp {
                        left: l2,
                        op: o2,
                        right: r2,
                        ..
                    },
                ) => {
                    if o1 != o2 {
                        return false;
                    }
                    stack.push(EqPair::Expr(r1, r2));
                    stack.push(EqPair::Expr(l1, l2));
                }
                (
                    Expr::UnaryOp {
                        op: o1, expr: e1, ..
                    },
                    Expr::UnaryOp {
                        op: o2, expr: e2, ..
                    },
                ) => {
                    if o1 != o2 {
                        return false;
                    }
                    stack.push(EqPair::Expr(e1, e2));
                }
                (
                    Expr::Between {
                        expr: e1,
                        low: l1,
                        high: h1,
                        not: n1,
                        ..
                    },
                    Expr::Between {
                        expr: e2,
                        low: l2,
                        high: h2,
                        not: n2,
                        ..
                    },
                ) => {
                    if n1 != n2 {
                        return false;
                    }
                    stack.push(EqPair::Expr(h1, h2));
                    stack.push(EqPair::Expr(l1, l2));
                    stack.push(EqPair::Expr(e1, e2));
                }
                (
                    Expr::In {
                        expr: e1,
                        set: s1,
                        not: n1,
                        ..
                    },
                    Expr::In {
                        expr: e2,
                        set: s2,
                        not: n2,
                        ..
                    },
                ) => {
                    if n1 != n2 {
                        return false;
                    }
                    match (s1, s2) {
                        (InSet::List(v1), InSet::List(v2)) => {
                            if v1.len() != v2.len() {
                                return false;
                            }
                            for (x, y) in v1.iter().zip(v2) {
                                stack.push(EqPair::Expr(x, y));
                            }
                        }
                        (InSet::Subquery(q1), InSet::Subquery(q2)) => {
                            stack.push(EqPair::Select(q1, q2));
                        }
                        (InSet::Table(t1), InSet::Table(t2)) => {
                            if t1 != t2 {
                                return false;
                            }
                        }
                        _ => return false,
                    }
                    stack.push(EqPair::Expr(e1, e2));
                }
                (
                    Expr::Like {
                        expr: e1,
                        pattern: p1,
                        escape: esc1,
                        op: o1,
                        not: n1,
                        ..
                    },
                    Expr::Like {
                        expr: e2,
                        pattern: p2,
                        escape: esc2,
                        op: o2,
                        not: n2,
                        ..
                    },
                ) => {
                    if o1 != o2 || n1 != n2 {
                        return false;
                    }
                    match (esc1, esc2) {
                        (None, None) => {}
                        (Some(x), Some(y)) => stack.push(EqPair::Expr(x, y)),
                        _ => return false,
                    }
                    stack.push(EqPair::Expr(p1, p2));
                    stack.push(EqPair::Expr(e1, e2));
                }
                (
                    Expr::Case {
                        operand: o1,
                        whens: w1,
                        else_expr: e1,
                        ..
                    },
                    Expr::Case {
                        operand: o2,
                        whens: w2,
                        else_expr: e2,
                        ..
                    },
                ) => {
                    if w1.len() != w2.len() {
                        return false;
                    }
                    match (o1, o2) {
                        (None, None) => {}
                        (Some(x), Some(y)) => stack.push(EqPair::Expr(x, y)),
                        _ => return false,
                    }
                    match (e1, e2) {
                        (None, None) => {}
                        (Some(x), Some(y)) => stack.push(EqPair::Expr(x, y)),
                        _ => return false,
                    }
                    for ((aw, at), (bw, bt)) in w1.iter().zip(w2) {
                        stack.push(EqPair::Expr(at, bt));
                        stack.push(EqPair::Expr(aw, bw));
                    }
                }
                (
                    Expr::Cast {
                        expr: e1,
                        type_name: t1,
                        ..
                    },
                    Expr::Cast {
                        expr: e2,
                        type_name: t2,
                        ..
                    },
                ) => {
                    if t1 != t2 {
                        return false;
                    }
                    stack.push(EqPair::Expr(e1, e2));
                }
                (
                    Expr::Exists {
                        subquery: s1,
                        not: n1,
                        ..
                    },
                    Expr::Exists {
                        subquery: s2,
                        not: n2,
                        ..
                    },
                ) => {
                    if n1 != n2 {
                        return false;
                    }
                    stack.push(EqPair::Select(s1, s2));
                }
                (Expr::Subquery(s1, _), Expr::Subquery(s2, _)) => {
                    stack.push(EqPair::Select(s1, s2));
                }
                (
                    Expr::FunctionCall {
                        name: n1,
                        args: a1,
                        distinct: d1,
                        order_by: ob1,
                        filter: f1,
                        over: ov1,
                        ..
                    },
                    Expr::FunctionCall {
                        name: n2,
                        args: a2,
                        distinct: d2,
                        order_by: ob2,
                        filter: f2,
                        over: ov2,
                        ..
                    },
                ) => {
                    if !n1.eq_ignore_ascii_case(n2) || d1 != d2 {
                        return false;
                    }
                    match (a1, a2) {
                        (FunctionArgs::Star, FunctionArgs::Star) => {}
                        (FunctionArgs::List(l1), FunctionArgs::List(l2)) => {
                            if l1.len() != l2.len() {
                                return false;
                            }
                            for (x, y) in l1.iter().zip(l2) {
                                stack.push(EqPair::Expr(x, y));
                            }
                        }
                        _ => return false,
                    }
                    if !push_ordering_eq(ob1, ob2, &mut stack) {
                        return false;
                    }
                    match (f1, f2) {
                        (None, None) => {}
                        (Some(x), Some(y)) => stack.push(EqPair::Expr(x, y)),
                        _ => return false,
                    }
                    match (ov1, ov2) {
                        (None, None) => {}
                        (Some(x), Some(y)) => stack.push(EqPair::Window(x, y)),
                        _ => return false,
                    }
                }
                (
                    Expr::Collate {
                        expr: e1,
                        collation: c1,
                        ..
                    },
                    Expr::Collate {
                        expr: e2,
                        collation: c2,
                        ..
                    },
                ) => {
                    if !c1.eq_ignore_ascii_case(c2) {
                        return false;
                    }
                    stack.push(EqPair::Expr(e1, e2));
                }
                (
                    Expr::IsNull {
                        expr: e1, not: n1, ..
                    },
                    Expr::IsNull {
                        expr: e2, not: n2, ..
                    },
                ) => {
                    if n1 != n2 {
                        return false;
                    }
                    stack.push(EqPair::Expr(e1, e2));
                }
                (
                    Expr::Raise {
                        action: a1,
                        message: m1,
                        ..
                    },
                    Expr::Raise {
                        action: a2,
                        message: m2,
                        ..
                    },
                ) => {
                    if a1 != a2 {
                        return false;
                    }
                    match (m1, m2) {
                        (None, None) => {}
                        (Some(x), Some(y)) => stack.push(EqPair::Expr(x, y)),
                        _ => return false,
                    }
                }
                (
                    Expr::JsonAccess {
                        expr: e1,
                        path: p1,
                        arrow: a1,
                        ..
                    },
                    Expr::JsonAccess {
                        expr: e2,
                        path: p2,
                        arrow: a2,
                        ..
                    },
                ) => {
                    if a1 != a2 {
                        return false;
                    }
                    stack.push(EqPair::Expr(p1, p2));
                    stack.push(EqPair::Expr(e1, e2));
                }
                (Expr::RowValue(v1, _), Expr::RowValue(v2, _)) => {
                    if v1.len() != v2.len() {
                        return false;
                    }
                    for (x, y) in v1.iter().zip(v2) {
                        stack.push(EqPair::Expr(x, y));
                    }
                }
                (Expr::Placeholder(p1, _), Expr::Placeholder(p2, _)) => {
                    if p1 != p2 {
                        return false;
                    }
                }
                _ => return false,
            },
            EqPair::Select(a, b) => {
                match (&a.with, &b.with) {
                    (None, None) => {}
                    (Some(w1), Some(w2)) => {
                        if w1.recursive != w2.recursive || w1.ctes.len() != w2.ctes.len() {
                            return false;
                        }
                        for (c1, c2) in w1.ctes.iter().zip(&w2.ctes) {
                            if c1.name != c2.name
                                || c1.columns != c2.columns
                                || c1.materialized != c2.materialized
                            {
                                return false;
                            }
                            stack.push(EqPair::Select(&c1.query, &c2.query));
                        }
                    }
                    _ => return false,
                }
                if a.body.compounds.len() != b.body.compounds.len() {
                    return false;
                }
                stack.push(EqPair::Core(&a.body.select, &b.body.select));
                for ((op1, c1), (op2, c2)) in a.body.compounds.iter().zip(&b.body.compounds) {
                    if op1 != op2 {
                        return false;
                    }
                    stack.push(EqPair::Core(c1, c2));
                }
                if !push_ordering_eq(&a.order_by, &b.order_by, &mut stack) {
                    return false;
                }
                match (&a.limit, &b.limit) {
                    (None, None) => {}
                    (Some(l1), Some(l2)) => {
                        stack.push(EqPair::Expr(&l1.limit, &l2.limit));
                        match (&l1.offset, &l2.offset) {
                            (None, None) => {}
                            (Some(o1), Some(o2)) => stack.push(EqPair::Expr(o1, o2)),
                            _ => return false,
                        }
                    }
                    _ => return false,
                }
            }
            EqPair::Core(a, b) => match (a, b) {
                (SelectCore::Values(v1), SelectCore::Values(v2)) => {
                    if v1.representation != v2.representation || v1.rows.len() != v2.rows.len() {
                        return false;
                    }
                    for (r1, r2) in v1.rows.iter().zip(&v2.rows) {
                        if r1.len() != r2.len() {
                            return false;
                        }
                        for (e1, e2) in r1.iter().zip(r2) {
                            stack.push(EqPair::Expr(e1, e2));
                        }
                    }
                }
                (
                    SelectCore::Select {
                        distinct: d1,
                        columns: c1,
                        from: f1,
                        where_clause: w1,
                        group_by: g1,
                        having: h1,
                        windows: win1,
                    },
                    SelectCore::Select {
                        distinct: d2,
                        columns: c2,
                        from: f2,
                        where_clause: w2,
                        group_by: g2,
                        having: h2,
                        windows: win2,
                    },
                ) => {
                    if d1 != d2
                        || c1.len() != c2.len()
                        || g1.len() != g2.len()
                        || win1.len() != win2.len()
                    {
                        return false;
                    }
                    for (rc1, rc2) in c1.iter().zip(c2) {
                        match (rc1, rc2) {
                            (ResultColumn::Star, ResultColumn::Star) => {}
                            (ResultColumn::TableStar(n1), ResultColumn::TableStar(n2)) => {
                                if n1 != n2 {
                                    return false;
                                }
                            }
                            (
                                ResultColumn::Expr {
                                    expr: e1,
                                    alias: a1,
                                },
                                ResultColumn::Expr {
                                    expr: e2,
                                    alias: a2,
                                },
                            ) => {
                                if a1 != a2 {
                                    return false;
                                }
                                stack.push(EqPair::Expr(e1, e2));
                            }
                            _ => return false,
                        }
                    }
                    match (f1, f2) {
                        (None, None) => {}
                        (Some(x), Some(y)) => stack.push(EqPair::From(x, y)),
                        _ => return false,
                    }
                    match (w1, w2) {
                        (None, None) => {}
                        (Some(x), Some(y)) => stack.push(EqPair::Expr(x, y)),
                        _ => return false,
                    }
                    for (e1, e2) in g1.iter().zip(g2) {
                        stack.push(EqPair::Expr(e1, e2));
                    }
                    match (h1, h2) {
                        (None, None) => {}
                        (Some(x), Some(y)) => stack.push(EqPair::Expr(x, y)),
                        _ => return false,
                    }
                    for (wd1, wd2) in win1.iter().zip(win2) {
                        if wd1.name != wd2.name {
                            return false;
                        }
                        stack.push(EqPair::Window(&wd1.spec, &wd2.spec));
                    }
                }
                _ => return false,
            },
            EqPair::From(a, b) => {
                if a.joins.len() != b.joins.len() {
                    return false;
                }
                stack.push(EqPair::Source(&a.source, &b.source));
                for (j1, j2) in a.joins.iter().zip(&b.joins) {
                    if j1.join_type != j2.join_type || j1.omitted_using != j2.omitted_using {
                        return false;
                    }
                    stack.push(EqPair::Source(&j1.table, &j2.table));
                    match (&j1.constraint, &j2.constraint) {
                        (None, None) => {}
                        (Some(JoinConstraint::On(e1)), Some(JoinConstraint::On(e2))) => {
                            stack.push(EqPair::Expr(e1, e2));
                        }
                        (Some(JoinConstraint::Using(u1)), Some(JoinConstraint::Using(u2))) => {
                            if u1 != u2 {
                                return false;
                            }
                        }
                        _ => return false,
                    }
                }
            }
            EqPair::Source(a, b) => match (a, b) {
                (
                    TableOrSubquery::Table {
                        name: n1,
                        alias: a1,
                        index_hint: ih1,
                        time_travel: tt1,
                    },
                    TableOrSubquery::Table {
                        name: n2,
                        alias: a2,
                        index_hint: ih2,
                        time_travel: tt2,
                    },
                ) => {
                    if n1 != n2 || a1 != a2 || ih1 != ih2 || tt1 != tt2 {
                        return false;
                    }
                }
                (
                    TableOrSubquery::Subquery {
                        query: q1,
                        alias: a1,
                    },
                    TableOrSubquery::Subquery {
                        query: q2,
                        alias: a2,
                    },
                ) => {
                    if a1 != a2 {
                        return false;
                    }
                    stack.push(EqPair::Select(q1, q2));
                }
                (
                    TableOrSubquery::TableFunction {
                        schema: s1,
                        name: n1,
                        args: args1,
                        alias: a1,
                    },
                    TableOrSubquery::TableFunction {
                        schema: s2,
                        name: n2,
                        args: args2,
                        alias: a2,
                    },
                ) => {
                    if s1 != s2 || n1 != n2 || a1 != a2 || args1.len() != args2.len() {
                        return false;
                    }
                    for (e1, e2) in args1.iter().zip(args2) {
                        stack.push(EqPair::Expr(e1, e2));
                    }
                }
                (TableOrSubquery::ParenJoin(f1), TableOrSubquery::ParenJoin(f2)) => {
                    stack.push(EqPair::From(f1, f2));
                }
                _ => return false,
            },
            EqPair::Window(a, b) => {
                if a.window_ref != b.window_ref || a.partition_by.len() != b.partition_by.len() {
                    return false;
                }
                for (e1, e2) in a.partition_by.iter().zip(&b.partition_by) {
                    stack.push(EqPair::Expr(e1, e2));
                }
                if !push_ordering_eq(&a.order_by, &b.order_by, &mut stack) {
                    return false;
                }
                match (&a.frame, &b.frame) {
                    (None, None) => {}
                    (Some(f1), Some(f2)) => {
                        if f1.frame_type != f2.frame_type || f1.exclude != f2.exclude {
                            return false;
                        }
                        if !push_frame_bound_eq(&f1.start, &f2.start, &mut stack) {
                            return false;
                        }
                        match (&f1.end, &f2.end) {
                            (None, None) => {}
                            (Some(e1), Some(e2)) => {
                                if !push_frame_bound_eq(e1, e2, &mut stack) {
                                    return false;
                                }
                            }
                            _ => return false,
                        }
                    }
                    _ => return false,
                }
            }
        }
    }
    true
}

pub(crate) fn eq_expr(a: &Expr, b: &Expr) -> bool {
    let mut stack = SmallVec::new();
    stack.push(EqPair::Expr(a, b));
    run_eq_pairs(stack)
}

pub(crate) fn eq_select(a: &SelectStatement, b: &SelectStatement) -> bool {
    let mut stack = SmallVec::new();
    stack.push(EqPair::Select(a, b));
    run_eq_pairs(stack)
}

pub(crate) fn eq_select_body(a: &SelectBody, b: &SelectBody) -> bool {
    if a.compounds.len() != b.compounds.len() {
        return false;
    }
    let mut stack = SmallVec::new();
    stack.push(EqPair::Core(&a.select, &b.select));
    for ((op1, c1), (op2, c2)) in a.compounds.iter().zip(&b.compounds) {
        if op1 != op2 {
            return false;
        }
        stack.push(EqPair::Core(c1, c2));
    }
    run_eq_pairs(stack)
}

pub(crate) fn eq_from(a: &FromClause, b: &FromClause) -> bool {
    let mut stack = SmallVec::new();
    stack.push(EqPair::From(a, b));
    run_eq_pairs(stack)
}

// ---------------------------------------------------------------------------
// Iterative Drop for SelectBody (breaks every SelectStatement <-> Expr/From cycle)
// ---------------------------------------------------------------------------

enum DropNode {
    Expr(Expr),
    Select(SelectStatement),
    Core(SelectCore),
    From(FromClause),
    Source(TableOrSubquery),
    Window(WindowSpec),
}

fn push_drop_window(stack: &mut Vec<DropNode>, window: WindowSpec) {
    stack.push(DropNode::Window(window));
}

fn push_drop_ordering_terms(stack: &mut Vec<DropNode>, terms: Vec<OrderingTerm>) {
    for term in terms {
        stack.push(DropNode::Expr(term.expr));
    }
}

fn push_drop_frame_bound(stack: &mut Vec<DropNode>, bound: FrameBound) {
    if let FrameBound::Preceding(expr) | FrameBound::Following(expr) = bound {
        stack.push(DropNode::Expr(*expr));
    }
}

fn drain_drop_stack(mut stack: Vec<DropNode>) {
    while let Some(node) = stack.pop() {
        match node {
            DropNode::Expr(expr) => match expr {
                Expr::Literal(..)
                | Expr::BoundOuterValue { .. }
                | Expr::Column(..)
                | Expr::Placeholder(..) => {}
                Expr::BinaryOp { left, right, .. } => {
                    stack.push(DropNode::Expr(*left));
                    stack.push(DropNode::Expr(*right));
                }
                Expr::UnaryOp { expr, .. }
                | Expr::Cast { expr, .. }
                | Expr::Collate { expr, .. }
                | Expr::IsNull { expr, .. } => {
                    stack.push(DropNode::Expr(*expr));
                }
                Expr::Between {
                    expr, low, high, ..
                } => {
                    stack.push(DropNode::Expr(*expr));
                    stack.push(DropNode::Expr(*low));
                    stack.push(DropNode::Expr(*high));
                }
                Expr::In { expr, set, .. } => {
                    stack.push(DropNode::Expr(*expr));
                    match set {
                        InSet::List(items) => {
                            for item in items {
                                stack.push(DropNode::Expr(item));
                            }
                        }
                        InSet::Subquery(sub) => stack.push(DropNode::Select(*sub)),
                        InSet::Table(_) => {}
                    }
                }
                Expr::Like {
                    expr,
                    pattern,
                    escape,
                    ..
                } => {
                    stack.push(DropNode::Expr(*expr));
                    stack.push(DropNode::Expr(*pattern));
                    if let Some(esc) = escape {
                        stack.push(DropNode::Expr(*esc));
                    }
                }
                Expr::Case {
                    operand,
                    whens,
                    else_expr,
                    ..
                } => {
                    if let Some(op) = operand {
                        stack.push(DropNode::Expr(*op));
                    }
                    for (when, then) in whens {
                        stack.push(DropNode::Expr(when));
                        stack.push(DropNode::Expr(then));
                    }
                    if let Some(else_e) = else_expr {
                        stack.push(DropNode::Expr(*else_e));
                    }
                }
                Expr::Exists { subquery, .. } | Expr::Subquery(subquery, _) => {
                    stack.push(DropNode::Select(*subquery));
                }
                Expr::FunctionCall {
                    args,
                    order_by,
                    filter,
                    over,
                    ..
                } => {
                    if let FunctionArgs::List(items) = args {
                        for item in items {
                            stack.push(DropNode::Expr(item));
                        }
                    }
                    push_drop_ordering_terms(&mut stack, order_by);
                    if let Some(f) = filter {
                        stack.push(DropNode::Expr(*f));
                    }
                    if let Some(window) = over {
                        push_drop_window(&mut stack, window);
                    }
                }
                Expr::Raise { message, .. } => {
                    if let Some(msg) = message {
                        stack.push(DropNode::Expr(*msg));
                    }
                }
                Expr::JsonAccess { expr, path, .. } => {
                    stack.push(DropNode::Expr(*expr));
                    stack.push(DropNode::Expr(*path));
                }
                Expr::RowValue(items, _) => {
                    for item in items {
                        stack.push(DropNode::Expr(item));
                    }
                }
            },
            DropNode::Select(mut select) => {
                if let Some(with) = select.with.take() {
                    for cte in with.ctes {
                        stack.push(DropNode::Select(cte.query));
                    }
                }
                let primary = std::mem::replace(
                    &mut select.body.select,
                    SelectCore::Values(ValuesClause::default()),
                );
                let compounds = std::mem::take(&mut select.body.compounds);
                stack.push(DropNode::Core(primary));
                for (_, core) in compounds {
                    stack.push(DropNode::Core(core));
                }
                push_drop_ordering_terms(&mut stack, std::mem::take(&mut select.order_by));
                if let Some(limit) = select.limit.take() {
                    stack.push(DropNode::Expr(limit.limit));
                    if let Some(offset) = limit.offset {
                        stack.push(DropNode::Expr(offset));
                    }
                }
                // `select.body` is now empty, so its `Drop` takes the O(1) fast path.
            }
            DropNode::Core(core) => match core {
                SelectCore::Values(values) => {
                    for row in values.rows {
                        for expr in row {
                            stack.push(DropNode::Expr(expr));
                        }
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
                    for column in columns {
                        if let ResultColumn::Expr { expr, .. } = column {
                            stack.push(DropNode::Expr(expr));
                        }
                    }
                    if let Some(from_clause) = from {
                        stack.push(DropNode::From(from_clause));
                    }
                    if let Some(wh) = where_clause {
                        stack.push(DropNode::Expr(*wh));
                    }
                    for expr in group_by {
                        stack.push(DropNode::Expr(expr));
                    }
                    if let Some(hv) = having {
                        stack.push(DropNode::Expr(*hv));
                    }
                    for window in windows {
                        push_drop_window(&mut stack, window.spec);
                    }
                }
            },
            DropNode::From(from) => {
                stack.push(DropNode::Source(from.source));
                for join in from.joins {
                    stack.push(DropNode::Source(join.table));
                    if let Some(JoinConstraint::On(expr)) = join.constraint {
                        stack.push(DropNode::Expr(expr));
                    }
                }
            }
            DropNode::Source(source) => match source {
                TableOrSubquery::Table { .. } => {}
                TableOrSubquery::Subquery { query, .. } => {
                    stack.push(DropNode::Select(*query));
                }
                TableOrSubquery::TableFunction { args, .. } => {
                    for arg in args {
                        stack.push(DropNode::Expr(arg));
                    }
                }
                TableOrSubquery::ParenJoin(from) => {
                    stack.push(DropNode::From(*from));
                }
            },
            DropNode::Window(window) => {
                for expr in window.partition_by {
                    stack.push(DropNode::Expr(expr));
                }
                push_drop_ordering_terms(&mut stack, window.order_by);
                if let Some(frame) = window.frame {
                    push_drop_frame_bound(&mut stack, frame.start);
                    if let Some(end) = frame.end {
                        push_drop_frame_bound(&mut stack, end);
                    }
                }
            }
        }
    }
}

pub(crate) fn drop_select_body(body: &mut SelectBody) {
    if body.compounds.is_empty()
        && matches!(&body.select, SelectCore::Values(v) if v.rows.is_empty())
    {
        return;
    }
    let primary = std::mem::replace(
        &mut body.select,
        SelectCore::Values(ValuesClause::default()),
    );
    let compounds = std::mem::take(&mut body.compounds);
    let mut stack = Vec::with_capacity(1 + compounds.len());
    stack.push(DropNode::Core(primary));
    for (_, core) in compounds {
        stack.push(DropNode::Core(core));
    }
    drain_drop_stack(stack);
}

/// Drop an expression tree using an explicit heap worklist (O(1) native stack).
pub fn drop_expr_iteratively(expr: Expr) {
    drain_drop_stack(vec![DropNode::Expr(expr)]);
}

// ---------------------------------------------------------------------------
// Iterative Expr predicates (O(1) native stack)
// ---------------------------------------------------------------------------

fn push_direct_operands<'a>(expr: &'a Expr, stack: &mut SmallVec<[&'a Expr; 32]>) {
    match expr {
        Expr::BinaryOp { left, right, .. } => {
            stack.push(right);
            stack.push(left);
        }
        Expr::UnaryOp { expr, .. }
        | Expr::Cast { expr, .. }
        | Expr::Collate { expr, .. }
        | Expr::IsNull { expr, .. } => stack.push(expr),
        Expr::Between {
            expr, low, high, ..
        } => {
            stack.push(high);
            stack.push(low);
            stack.push(expr);
        }
        Expr::In { expr, set, .. } => {
            if let InSet::List(values) = set {
                for value in values.iter().rev() {
                    stack.push(value);
                }
            }
            stack.push(expr);
        }
        Expr::Like {
            expr,
            pattern,
            escape,
            ..
        } => {
            if let Some(esc) = escape {
                stack.push(esc);
            }
            stack.push(pattern);
            stack.push(expr);
        }
        Expr::Case {
            operand,
            whens,
            else_expr,
            ..
        } => {
            if let Some(else_e) = else_expr {
                stack.push(else_e);
            }
            for (when, then) in whens.iter().rev() {
                stack.push(then);
                stack.push(when);
            }
            if let Some(op) = operand {
                stack.push(op);
            }
        }
        Expr::FunctionCall {
            args,
            order_by,
            filter,
            ..
        } => {
            if let Some(f) = filter {
                stack.push(f);
            }
            for term in order_by.iter().rev() {
                stack.push(&term.expr);
            }
            if let FunctionArgs::List(exprs) = args {
                for arg in exprs.iter().rev() {
                    stack.push(arg);
                }
            }
        }
        Expr::JsonAccess { expr, path, .. } => {
            stack.push(path);
            stack.push(expr);
        }
        Expr::RowValue(values, _) => {
            for value in values.iter().rev() {
                stack.push(value);
            }
        }
        Expr::Raise { message, .. } => {
            if let Some(msg) = message {
                stack.push(msg);
            }
        }
        Expr::Exists { .. }
        | Expr::Subquery(..)
        | Expr::BoundOuterValue { .. }
        | Expr::Literal(..)
        | Expr::Column(..)
        | Expr::Placeholder(..) => {}
    }
}

pub(crate) fn expr_contains_raise(root: &Expr) -> bool {
    let mut stack: SmallVec<[&Expr; 32]> = SmallVec::new();
    stack.push(root);
    while let Some(expr) = stack.pop() {
        if matches!(expr, Expr::Raise { .. }) {
            return true;
        }
        push_direct_operands(expr, &mut stack);
    }
    false
}

pub(crate) fn expr_calls_function(root: &Expr) -> bool {
    let mut stack: SmallVec<[&Expr; 32]> = SmallVec::new();
    stack.push(root);
    while let Some(expr) = stack.pop() {
        if matches!(
            expr,
            Expr::FunctionCall { .. }
                | Expr::Like { .. }
                | Expr::JsonAccess { .. }
                | Expr::Literal(
                    Literal::CurrentTime | Literal::CurrentDate | Literal::CurrentTimestamp,
                    _,
                )
        ) {
            return true;
        }
        push_direct_operands(expr, &mut stack);
    }
    false
}

pub(crate) fn expr_and_folds_to_zero(root: &Expr) -> bool {
    enum Step<'a> {
        Visit(&'a Expr),
        Combine(&'a Expr),
    }
    let Expr::BinaryOp {
        op: BinaryOp::And, ..
    } = root
    else {
        return false;
    };
    let mut steps: SmallVec<[Step<'_>; 32]> = SmallVec::new();
    let mut results: SmallVec<[bool; 32]> = SmallVec::new();
    steps.push(Step::Visit(root));
    while let Some(step) = steps.pop() {
        match step {
            Step::Visit(expr) => match expr {
                Expr::BinaryOp {
                    left,
                    op: BinaryOp::And,
                    right,
                    ..
                } => {
                    steps.push(Step::Combine(expr));
                    steps.push(Step::Visit(right));
                    steps.push(Step::Visit(left));
                }
                _ => results.push(false),
            },
            Step::Combine(expr) => {
                let right_folds = results.pop().unwrap_or(false);
                let left_folds = results.pop().unwrap_or(false);
                let Expr::BinaryOp { left, right, .. } = expr else {
                    results.push(false);
                    continue;
                };
                let left_zero =
                    matches!(left.as_ref(), Expr::Literal(Literal::Integer(0), _)) || left_folds;
                let right_zero =
                    matches!(right.as_ref(), Expr::Literal(Literal::Integer(0), _)) || right_folds;
                let folds = (left_zero || right_zero)
                    && !expr_calls_function(left)
                    && !expr_calls_function(right);
                results.push(folds);
            }
        }
    }
    results.pop().unwrap_or(false)
}

pub(crate) fn expr_contains_subquery(root: &Expr) -> bool {
    let mut stack: SmallVec<[&Expr; 32]> = SmallVec::new();
    stack.push(root);
    while let Some(expr) = stack.pop() {
        if expr_and_folds_to_zero(expr) {
            continue;
        }
        match expr {
            Expr::Subquery(..) | Expr::Exists { .. } => return true,
            Expr::In { set, .. } => match set {
                InSet::Subquery(_) | InSet::Table(_) => return true,
                InSet::List(values) => {
                    if !values.is_empty() {
                        push_direct_operands(expr, &mut stack);
                    }
                }
            },
            Expr::FunctionCall { over, .. } => {
                if let Some(window) = over {
                    if let Some(frame) = &window.frame {
                        if let Some(FrameBound::Preceding(e) | FrameBound::Following(e)) =
                            &frame.end
                        {
                            stack.push(e);
                        }
                        if let FrameBound::Preceding(e) | FrameBound::Following(e) = &frame.start {
                            stack.push(e);
                        }
                    }
                    for term in window.order_by.iter().rev() {
                        stack.push(&term.expr);
                    }
                    for part in window.partition_by.iter().rev() {
                        stack.push(part);
                    }
                }
                push_direct_operands(expr, &mut stack);
            }
            _ => push_direct_operands(expr, &mut stack),
        }
    }
    false
}

pub(crate) fn expr_simplified_and_or(root: &Expr) -> &Expr {
    enum Step<'a> {
        Visit(&'a Expr),
        Combine(&'a Expr),
    }
    let Expr::BinaryOp {
        op: BinaryOp::And | BinaryOp::Or,
        ..
    } = root
    else {
        return root;
    };
    let mut steps: SmallVec<[Step<'_>; 32]> = SmallVec::new();
    let mut results: SmallVec<[&Expr; 32]> = SmallVec::new();
    steps.push(Step::Visit(root));
    while let Some(step) = steps.pop() {
        match step {
            Step::Visit(expr) => match expr {
                Expr::BinaryOp {
                    left,
                    op: BinaryOp::And | BinaryOp::Or,
                    right,
                    ..
                } => {
                    steps.push(Step::Combine(expr));
                    steps.push(Step::Visit(right));
                    steps.push(Step::Visit(left));
                }
                _ => results.push(expr),
            },
            Step::Combine(expr) => {
                let right = results.pop().unwrap_or(expr);
                let left = results.pop().unwrap_or(expr);
                let Expr::BinaryOp { op, .. } = expr else {
                    results.push(expr);
                    continue;
                };
                let is_and = matches!(op, BinaryOp::And);
                let simplified = if left.is_true_literal() || right.is_false_literal() {
                    if is_and { right } else { left }
                } else if right.is_true_literal() || left.is_false_literal() {
                    if is_and { left } else { right }
                } else {
                    expr
                };
                results.push(simplified);
            }
        }
    }
    results.pop().unwrap_or(root)
}

pub(crate) fn expr_codes_raise(root: &Expr) -> bool {
    if !expr_contains_raise(root) {
        return false;
    }
    let mut stack: SmallVec<[&Expr; 32]> = SmallVec::new();
    stack.push(root);
    while let Some(expr) = stack.pop() {
        match expr {
            Expr::Raise { .. } => return true,
            Expr::BinaryOp {
                op: BinaryOp::And | BinaryOp::Or,
                ..
            } => {
                let kept = expr_simplified_and_or(expr);
                if std::ptr::eq(kept, expr) {
                    push_direct_operands(expr, &mut stack);
                } else {
                    stack.push(kept);
                }
            }
            _ => push_direct_operands(expr, &mut stack),
        }
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;

    fn nested_scalar_select(depth: usize) -> SelectStatement {
        let mut expr = Expr::Literal(Literal::Integer(7), Span::ZERO);
        for _ in 0..depth {
            let inner = SelectStatement {
                with: None,
                body: SelectBody {
                    select: SelectCore::Select {
                        distinct: Distinctness::All,
                        columns: vec![ResultColumn::Expr { expr, alias: None }],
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
            };
            expr = Expr::Subquery(Box::new(inner), Span::ZERO);
        }
        SelectStatement {
            with: None,
            body: SelectBody {
                select: SelectCore::Select {
                    distinct: Distinctness::All,
                    columns: vec![ResultColumn::Expr { expr, alias: None }],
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

    #[test]
    fn deep_select_clone_eq_and_drop_fit_on_256kib_stack() {
        std::thread::Builder::new()
            .name("ast-iterative-256kib".to_owned())
            .stack_size(256 * 1024)
            .spawn(|| {
                let original = nested_scalar_select(2_000);
                let cloned = original.clone();
                assert_eq!(original, cloned);
                drop(cloned);
                drop(original);
            })
            .expect("spawn 256 KiB thread")
            .join()
            .expect("deep AST clone/eq/drop must not overflow a 256 KiB stack");
    }

    #[test]
    fn deep_expr_predicates_fit_on_256kib_stack() {
        std::thread::Builder::new()
            .name("ast-expr-predicates-256kib".to_owned())
            .stack_size(256 * 1024)
            .spawn(|| {
                let mut expr = Expr::Literal(Literal::Integer(1), Span::ZERO);
                for _ in 0..2_000 {
                    expr = Expr::BinaryOp {
                        left: Box::new(expr),
                        op: BinaryOp::And,
                        right: Box::new(Expr::Literal(Literal::Integer(1), Span::ZERO)),
                        span: Span::ZERO,
                    };
                }
                let cloned = expr.clone();
                assert_eq!(expr, cloned);
                assert!(!expr.contains_subquery());
                assert!(!expr.contains_raise());
                assert!(!expr.calls_function());
                assert!(!expr.and_folds_to_zero());
                assert_eq!(
                    expr.simplified_and_or(),
                    &Expr::Literal(Literal::Integer(1), Span::ZERO)
                );
                drop_expr_iteratively(cloned);
                drop_expr_iteratively(expr);
            })
            .expect("spawn 256 KiB thread")
            .join()
            .expect("deep expr predicates must not overflow a 256 KiB stack");
    }
}
