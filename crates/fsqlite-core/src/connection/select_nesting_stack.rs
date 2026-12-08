//! Native stack for statements that nest SELECTs deeply.
//!
//! Every SELECT execution, and every prepare, polls with a red zone of
//! native stack (`VIEW_BODY_EXECUTION_STACK_RED_ZONE_BYTES`, 1 MiB) and moves
//! to a fresh heap-allocated stack segment once less than that is left. The
//! red zone has to cover everything one statement level does on the running
//! stack before the next level's checkpoint. For most statements that is a
//! fixed amount, but part of it grows with how deeply the statement nests
//! SELECTs: a level clones its statement
//! (`bind_placeholders_in_select_for_fallback`) and its subqueries, and
//! validates and rewrites them, and each of those recurses through every
//! SELECT nested below it. One nested SELECT level of a clone alone measured
//! 2.9 KiB of stack in this workspace's `[profile.dev]`.
//!
//! So `SELECT (SELECT (... (SELECT 7) ...))` nested 400 deep aborted the
//! process on any 8 MiB stack: 45 levels in, a level passed its checkpoint
//! with just over 1 MiB left and then cloned the 355 levels below it. The
//! parser admits 999 such levels.
//!
//! A statement that nests more than [`SHALLOW_SELECT_NESTING`] SELECTs
//! therefore polls with a red zone that grows with its nesting depth, and on
//! a segment large enough for that red zone. Shallower statements keep the
//! plain red zone and segment, exactly as before.
//!
//! The depth is measured by [`select_nesting_depth`], which walks the
//! statement with an explicit work list rather than recursion, so measuring
//! a deep statement cannot itself overflow.

use fsqlite_ast::{
    Expr, FrameBound, FromClause, FunctionArgs, InSet, JoinConstraint, ResultColumn, SelectCore,
    SelectStatement, Statement, TableOrSubquery, WindowSpec,
};
use smallvec::SmallVec;

/// Statements that nest at most this many SELECTs (counting the statement
/// itself) keep the plain statement red zone. 16 levels of nested-SELECT
/// recursion cost well under the slack the plain red zone already has: the
/// unchanged engine ran 300 nested levels on a 2 MiB thread.
pub(super) const SHALLOW_SELECT_NESTING: usize = 16;

/// Native stack reserved for each nested SELECT level of a deeper statement.
/// About 2.75 times the 2.9 KiB one nested level of a statement clone
/// measured in this workspace's test build (`opt-level = 1`): the headroom is
/// for the validators and rewriters that walk the same levels, and for builds
/// whose frames are larger.
pub(super) const STACK_PER_NESTED_SELECT_BYTES: usize = 8 * 1024;

/// The red zone and segment size to poll `select` with: `(base_red_zone,
/// base_segment)` unless it nests more than [`SHALLOW_SELECT_NESTING`]
/// SELECTs. Then the red zone grows by [`STACK_PER_NESTED_SELECT_BYTES`] per
/// level, and the segment holds that red zone plus `base_segment`, so a
/// level that moves to a new segment always finds its red zone there.
pub(super) fn select_stack_reserve(
    select: &SelectStatement,
    base_red_zone: usize,
    base_segment: usize,
) -> (usize, usize) {
    reserve_for_depth(select_nesting_depth(select), base_red_zone, base_segment)
}

/// [`select_stack_reserve`] for a statement: its SELECT, or the SELECT a
/// `CREATE VIEW` stores. Other statements keep the base reserve.
pub(super) fn statement_stack_reserve(
    statement: &Statement,
    base_red_zone: usize,
    base_segment: usize,
) -> (usize, usize) {
    match statement {
        Statement::Select(select) => select_stack_reserve(select, base_red_zone, base_segment),
        Statement::CreateView(view) => {
            select_stack_reserve(&view.query, base_red_zone, base_segment)
        }
        _ => (base_red_zone, base_segment),
    }
}

fn reserve_for_depth(depth: usize, base_red_zone: usize, base_segment: usize) -> (usize, usize) {
    if depth <= SHALLOW_SELECT_NESTING {
        return (base_red_zone, base_segment);
    }
    let red_zone =
        base_red_zone.saturating_add(depth.saturating_mul(STACK_PER_NESTED_SELECT_BYTES));
    (red_zone, red_zone.saturating_add(base_segment))
}

/// One pending piece of the statement in [`select_nesting_depth`].
enum Pending<'a> {
    Select(&'a SelectStatement),
    Core(&'a SelectCore),
    Expr(&'a Expr),
    From(&'a FromClause),
    Source(&'a TableOrSubquery),
    Window(&'a WindowSpec),
}

/// The most SELECT statements on any path down from `select`, counting
/// `select` itself: 1 for a statement without subqueries.
///
/// Every place a SELECT can nest counts: scalar, `EXISTS` and `IN`
/// subqueries anywhere in an expression, derived tables, the bodies of
/// common table expressions, and subqueries in join constraints, table
/// function arguments, window definitions, `ORDER BY` and `LIMIT`. A view
/// is a name here and is not expanded; view chains have their own
/// checkpoint per level.
pub(super) fn select_nesting_depth(select: &SelectStatement) -> usize {
    let mut pending: SmallVec<[(Pending<'_>, usize); 32]> = SmallVec::new();
    pending.push((Pending::Select(select), 0));
    let mut deepest = 0;
    while let Some((item, depth)) = pending.pop() {
        match item {
            Pending::Select(select) => {
                let depth = depth + 1;
                deepest = deepest.max(depth);
                if let Some(with) = &select.with {
                    for cte in &with.ctes {
                        pending.push((Pending::Select(&cte.query), depth));
                    }
                }
                pending.push((Pending::Core(&select.body.select), depth));
                for (_, core) in &select.body.compounds {
                    pending.push((Pending::Core(core), depth));
                }
                for term in &select.order_by {
                    pending.push((Pending::Expr(&term.expr), depth));
                }
                if let Some(limit) = &select.limit {
                    pending.push((Pending::Expr(&limit.limit), depth));
                    if let Some(offset) = &limit.offset {
                        pending.push((Pending::Expr(offset), depth));
                    }
                }
            }
            Pending::Core(SelectCore::Select {
                columns,
                from,
                where_clause,
                group_by,
                having,
                windows,
                ..
            }) => {
                for column in columns {
                    if let ResultColumn::Expr { expr, .. } = column {
                        pending.push((Pending::Expr(expr), depth));
                    }
                }
                if let Some(from) = from {
                    pending.push((Pending::From(from), depth));
                }
                for expr in where_clause.iter().chain(having) {
                    pending.push((Pending::Expr(expr), depth));
                }
                for expr in group_by {
                    pending.push((Pending::Expr(expr), depth));
                }
                for window in windows {
                    pending.push((Pending::Window(&window.spec), depth));
                }
            }
            Pending::Core(SelectCore::Values(values)) => {
                for expr in values.rows().iter().flatten() {
                    pending.push((Pending::Expr(expr), depth));
                }
            }
            Pending::From(from) => {
                pending.push((Pending::Source(&from.source), depth));
                for join in &from.joins {
                    pending.push((Pending::Source(&join.table), depth));
                    if let Some(JoinConstraint::On(on)) = &join.constraint {
                        pending.push((Pending::Expr(on), depth));
                    }
                }
            }
            Pending::Source(source) => match source {
                TableOrSubquery::Table { .. } => {}
                TableOrSubquery::Subquery { query, .. } => {
                    pending.push((Pending::Select(query), depth));
                }
                TableOrSubquery::TableFunction { args, .. } => {
                    for arg in args {
                        pending.push((Pending::Expr(arg), depth));
                    }
                }
                TableOrSubquery::ParenJoin(from) => pending.push((Pending::From(from), depth)),
            },
            Pending::Window(spec) => {
                for expr in &spec.partition_by {
                    pending.push((Pending::Expr(expr), depth));
                }
                for term in &spec.order_by {
                    pending.push((Pending::Expr(&term.expr), depth));
                }
                if let Some(frame) = &spec.frame {
                    for bound in std::iter::once(&frame.start).chain(&frame.end) {
                        if let FrameBound::Preceding(expr) | FrameBound::Following(expr) = bound {
                            pending.push((Pending::Expr(expr), depth));
                        }
                    }
                }
            }
            Pending::Expr(expr) => push_expr_children(expr, depth, &mut pending),
        }
    }
    deepest
}

fn push_expr_children<'a>(
    expr: &'a Expr,
    depth: usize,
    pending: &mut SmallVec<[(Pending<'a>, usize); 32]>,
) {
    let mut push = |expr: &'a Expr| pending.push((Pending::Expr(expr), depth));
    match expr {
        Expr::Literal(..)
        | Expr::BoundOuterValue { .. }
        | Expr::Column(..)
        | Expr::Placeholder(..) => {}
        Expr::BinaryOp { left, right, .. } => {
            push(left);
            push(right);
        }
        Expr::UnaryOp { expr, .. }
        | Expr::Cast { expr, .. }
        | Expr::Collate { expr, .. }
        | Expr::IsNull { expr, .. } => push(expr),
        Expr::Between {
            expr, low, high, ..
        } => {
            push(expr);
            push(low);
            push(high);
        }
        Expr::In { expr, set, .. } => {
            push(expr);
            match set {
                InSet::List(items) => items.iter().for_each(&mut push),
                InSet::Subquery(select) => pending.push((Pending::Select(select), depth)),
                InSet::Table(_) => {}
            }
        }
        Expr::Like {
            expr,
            pattern,
            escape,
            ..
        } => {
            push(expr);
            push(pattern);
            if let Some(escape) = escape {
                push(escape);
            }
        }
        Expr::Case {
            operand,
            whens,
            else_expr,
            ..
        } => {
            for (when, then) in whens {
                push(when);
                push(then);
            }
            for expr in operand.iter().chain(else_expr) {
                push(expr);
            }
        }
        Expr::Exists { subquery, .. } | Expr::Subquery(subquery, _) => {
            pending.push((Pending::Select(subquery), depth));
        }
        Expr::FunctionCall {
            args,
            order_by,
            filter,
            over,
            ..
        } => {
            if let FunctionArgs::List(args) = args {
                args.iter().for_each(&mut push);
            }
            for term in order_by {
                push(&term.expr);
            }
            if let Some(filter) = filter {
                push(filter);
            }
            if let Some(over) = over {
                pending.push((Pending::Window(over), depth));
            }
        }
        Expr::Raise { message, .. } => {
            if let Some(message) = message {
                push(message);
            }
        }
        Expr::JsonAccess { expr, path, .. } => {
            push(expr);
            push(path);
        }
        Expr::RowValue(items, _) => items.iter().for_each(&mut push),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn select(sql: &str) -> SelectStatement {
        let (mut statements, errors) = fsqlite_parser::Parser::from_sql(sql).parse_all();
        assert!(errors.is_empty(), "`{sql}` does not parse: {errors:?}");
        match statements.pop() {
            Some(Statement::Select(select)) => select,
            other => panic!("`{sql}` is not a SELECT: {other:?}"),
        }
    }

    fn depth(sql: &str) -> usize {
        select_nesting_depth(&select(sql))
    }

    fn nested(depth: usize, open: &str, leaf: &str) -> String {
        format!("{}{leaf}{}", open.repeat(depth), ")".repeat(depth))
    }

    #[test]
    fn a_plain_select_is_one_level() {
        assert_eq!(depth("SELECT 1;"), 1);
        assert_eq!(depth("SELECT a, b + 1 FROM t WHERE a = ?1 ORDER BY b LIMIT 3;"), 1);
        assert_eq!(depth("VALUES (1), (2);"), 1);
    }

    #[test]
    fn every_nesting_position_counts() {
        for sql in [
            "SELECT (SELECT 1);",
            "SELECT EXISTS (SELECT 1);",
            "SELECT 1 IN (SELECT 1);",
            "SELECT * FROM (SELECT 1);",
            "WITH c AS (SELECT 1) SELECT * FROM c;",
            "SELECT 1 FROM t WHERE a = (SELECT 1);",
            "SELECT 1 FROM t GROUP BY (SELECT 1);",
            "SELECT 1 FROM t GROUP BY a HAVING count(*) > (SELECT 1);",
            "SELECT 1 FROM t ORDER BY (SELECT 1);",
            "SELECT 1 LIMIT (SELECT 1) OFFSET 0;",
            "SELECT 1 LIMIT 1 OFFSET (SELECT 0);",
            "SELECT 1 FROM t JOIN u ON t.a = (SELECT 1);",
            "SELECT 1 FROM t JOIN (SELECT 1 AS a) AS s ON 1;",
            "SELECT 1 FROM (t JOIN (SELECT 1 AS a) AS s ON 1);",
            "SELECT * FROM json_each((SELECT '[1]'));",
            "SELECT 1 UNION ALL SELECT (SELECT 2);",
            "VALUES ((SELECT 1));",
            "SELECT -(SELECT 1);",
            "SELECT CAST((SELECT 1) AS TEXT);",
            "SELECT (SELECT 'a') COLLATE nocase;",
            "SELECT (SELECT 1) IS NULL;",
            "SELECT 1 BETWEEN (SELECT 0) AND 2;",
            "SELECT 1 BETWEEN 0 AND (SELECT 2);",
            "SELECT 1 IN (0, (SELECT 1));",
            "SELECT 'a' LIKE (SELECT 'a');",
            "SELECT 'a' LIKE 'a' ESCAPE (SELECT '!');",
            "SELECT CASE (SELECT 1) WHEN 1 THEN 2 END;",
            "SELECT CASE WHEN (SELECT 1) THEN 2 END;",
            "SELECT CASE WHEN 1 THEN (SELECT 2) END;",
            "SELECT CASE WHEN 0 THEN 1 ELSE (SELECT 2) END;",
            "SELECT abs((SELECT -1));",
            "SELECT count(*) FILTER (WHERE (SELECT 1)) FROM t;",
            "SELECT group_concat(a ORDER BY (SELECT 1)) FROM t;",
            "SELECT sum(a) OVER (PARTITION BY (SELECT 1)) FROM t;",
            "SELECT sum(a) OVER (ORDER BY (SELECT 1)) FROM t;",
            "SELECT sum(a) OVER (ROWS (SELECT 1) PRECEDING) FROM t;",
            "SELECT sum(a) OVER (ROWS BETWEEN 1 PRECEDING AND (SELECT 1) FOLLOWING) FROM t;",
            "SELECT sum(a) OVER w FROM t WINDOW w AS (PARTITION BY (SELECT 1));",
            "SELECT '{}' -> (SELECT '$');",
            "SELECT (1, (SELECT 2)) = (1, 2);",
        ] {
            assert_eq!(depth(sql), 2, "`{sql}` nests one SELECT");
        }
    }

    #[test]
    fn depth_is_the_deepest_path_not_the_count() {
        assert_eq!(depth("SELECT (SELECT 1), (SELECT 2), (SELECT (SELECT 3));"), 3);
        assert_eq!(
            depth("SELECT * FROM (SELECT (SELECT 1)) WHERE EXISTS (SELECT 1 IN (SELECT 2));"),
            3
        );
    }

    #[test]
    fn deep_chains_measure_without_recursion() {
        for (open, leaf) in [
            ("(SELECT ", "7"),
            ("(SELECT 1 + ", "0"),
            ("EXISTS (SELECT ", "1"),
        ] {
            let sql = format!("SELECT {};", nested(400, open, leaf));
            assert_eq!(depth(&sql), 401, "{open}");
        }
        let derived = format!("SELECT * FROM {};", nested(300, "(SELECT * FROM ", "t"));
        assert_eq!(depth(&derived), 301);
        // Measured on a small thread: the walk itself uses a work list.
        let sql = format!("SELECT {};", nested(999, "(SELECT ", "7"));
        let measured = std::thread::Builder::new()
            .stack_size(256 * 1024)
            .spawn(move || {
                let parsed = std::thread::scope(|scope| {
                    scope.spawn(|| select(&sql)).join().expect("parse thread")
                });
                select_nesting_depth(&parsed)
            })
            .expect("spawn")
            .join()
            .expect("measure thread");
        assert_eq!(measured, 1000);
    }

    #[test]
    fn only_deep_statements_get_a_larger_reserve() {
        let base = (1 << 20, 8 << 20);
        assert_eq!(reserve_for_depth(1, base.0, base.1), base);
        assert_eq!(reserve_for_depth(SHALLOW_SELECT_NESTING, base.0, base.1), base);
        let deep = SHALLOW_SELECT_NESTING + 1;
        let red_zone = base.0 + deep * STACK_PER_NESTED_SELECT_BYTES;
        assert_eq!(
            reserve_for_depth(deep, base.0, base.1),
            (red_zone, red_zone + base.1)
        );
        let deepest = reserve_for_depth(1000, base.0, base.1);
        assert_eq!(deepest.0, base.0 + 1000 * STACK_PER_NESTED_SELECT_BYTES);
        assert!(deepest.1 > deepest.0, "a segment always holds its red zone");
        assert_eq!(
            statement_stack_reserve(
                &Statement::Select(select(&format!("SELECT {};", nested(40, "(SELECT ", "1")))),
                base.0,
                base.1
            ),
            reserve_for_depth(41, base.0, base.1)
        );
    }
}
