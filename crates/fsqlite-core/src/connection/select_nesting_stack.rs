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
//! Every statement kind is measured, not only SELECT: an INSERT, UPDATE or
//! DELETE (with its VALUES, SELECT source, upsert, RETURNING and WITH), a
//! CREATE TABLE ... AS, a CREATE VIEW, a CREATE TRIGGER body and an EXPLAIN
//! clone and walk the SELECTs they nest just as a SELECT does. So does
//! reading a stored view, whose body the statement's text does not show:
//! the measurement looks each table name up and counts the view's body as
//! one more nested SELECT. A deep statement of any kind gets the sized
//! reserve; a shallow one keeps whatever reserve its caller gives it.
//!
//! The depth is measured by [`select_nesting_depth`] and
//! [`statement_nesting_depth`], which walk the statement with an explicit
//! work list rather than recursion, so measuring a deep statement cannot
//! itself overflow.

use fsqlite_ast::{
    CreateTableBody, Expr, FrameBound, FromClause, FunctionArgs, InSet, InsertSource,
    JoinConstraint, LimitClause, OrderingTerm, PragmaValue, QualifiedName, ResultColumn,
    SelectCore, SelectStatement, Statement, TableOrSubquery, UpsertAction, WindowSpec, WithClause,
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

/// The sized reserve for `statement`, of any kind, when it nests more than
/// [`SHALLOW_SELECT_NESTING`] SELECTs, counting the bodies of the stored
/// views it reads (`views`, see [`statement_nesting_depth`]). `None` for a
/// shallower statement, which keeps whatever reserve its caller gives it.
pub(super) fn deep_statement_stack_reserve<'a>(
    statement: &'a Statement,
    views: impl Fn(&QualifiedName) -> Option<(usize, &'a SelectStatement)>,
    base_red_zone: usize,
    base_segment: usize,
) -> Option<(usize, usize)> {
    let depth = statement_nesting_depth(statement, views);
    (depth > SHALLOW_SELECT_NESTING).then(|| reserve_for_depth(depth, base_red_zone, base_segment))
}

/// The sized reserve for binding and running a trigger's body statements
/// when one of them nests more than [`SHALLOW_SELECT_NESTING`] SELECTs;
/// `None` otherwise. Binding copies a statement's own nesting, not the
/// bodies of the views it reads, which its execution measures in turn.
pub(super) fn deep_trigger_body_stack_reserve(
    body: &[Statement],
    base_red_zone: usize,
    base_segment: usize,
) -> Option<(usize, usize)> {
    let depth = body
        .iter()
        .map(|statement| statement_nesting_depth(statement, |_| None))
        .max()
        .unwrap_or(0);
    (depth > SHALLOW_SELECT_NESTING).then(|| reserve_for_depth(depth, base_red_zone, base_segment))
}

fn reserve_for_depth(depth: usize, base_red_zone: usize, base_segment: usize) -> (usize, usize) {
    if depth <= SHALLOW_SELECT_NESTING {
        return (base_red_zone, base_segment);
    }
    let red_zone =
        base_red_zone.saturating_add(depth.saturating_mul(STACK_PER_NESTED_SELECT_BYTES));
    (red_zone, red_zone.saturating_add(base_segment))
}

/// One pending piece of the statement in [`nesting_depth`].
enum Pending<'a> {
    Statement(&'a Statement),
    Select(&'a SelectStatement),
    Core(&'a SelectCore),
    Expr(&'a Expr),
    From(&'a FromClause),
    Source(&'a TableOrSubquery),
    /// A table name, which may name a stored view.
    Relation(&'a QualifiedName),
    Window(&'a WindowSpec),
}

/// The most stored-view bodies one measurement expands. Each expansion
/// walks a whole view body, so this bounds the measurement's cost, and it
/// ends the walk of views whose definitions refer to each other (SQLite
/// refuses such a view only when it is used). A deep statement reaches its
/// depth through one view body, not through dozens of views.
const MAX_VIEW_EXPANSIONS: usize = 64;

/// The most SELECT statements on any path down from `statement`, counting
/// every SELECT it nests and, through `views`, the body of each stored view
/// it reads; 0 for a statement that nests no SELECT.
///
/// `views` maps a table name to `(view id, view body)` when the name is a
/// stored view's. A view body counts as one more nested SELECT where the
/// view is read, like a derived table. Every statement kind is walked: see
/// the module documentation.
pub(super) fn statement_nesting_depth<'a>(
    statement: &'a Statement,
    views: impl Fn(&QualifiedName) -> Option<(usize, &'a SelectStatement)>,
) -> usize {
    nesting_depth(Pending::Statement(statement), views)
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
    nesting_depth(Pending::Select(select), |_| None)
}

/// The walk behind [`select_nesting_depth`] and [`statement_nesting_depth`].
/// Each pending piece carries the number of SELECTs above it.
fn nesting_depth<'a>(
    root: Pending<'a>,
    views: impl Fn(&QualifiedName) -> Option<(usize, &'a SelectStatement)>,
) -> usize {
    let mut pending = PendingList::new();
    pending.push((root, 0));
    let mut deepest = 0;
    // `(view id, the most SELECTs above any expansion of it so far)`: a view
    // is walked again only when it is read deeper than before.
    let mut expanded: SmallVec<[(usize, usize); 4]> = SmallVec::new();
    let mut expansions = 0;
    while let Some((item, depth)) = pending.pop() {
        match item {
            Pending::Statement(statement) => {
                push_statement_children(statement, depth, &mut pending)
            }
            Pending::Relation(name) => {
                if expansions == MAX_VIEW_EXPANSIONS {
                    continue;
                }
                let Some((view, body)) = views(name) else {
                    continue;
                };
                let seen = expanded.iter().position(|&(id, _)| id == view);
                match seen {
                    Some(index) if expanded[index].1 >= depth => continue,
                    Some(index) => expanded[index].1 = depth,
                    None => expanded.push((view, depth)),
                }
                expansions += 1;
                pending.push((Pending::Select(body), depth));
            }
            Pending::Select(select) => {
                let depth = depth + 1;
                deepest = deepest.max(depth);
                push_with(select.with.as_ref(), depth, &mut pending);
                pending.push((Pending::Core(&select.body.select), depth));
                for (_, core) in &select.body.compounds {
                    pending.push((Pending::Core(core), depth));
                }
                push_order_and_limit(&select.order_by, select.limit.as_ref(), depth, &mut pending);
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
                push_result_columns(columns, depth, &mut pending);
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
                TableOrSubquery::Table { name, .. } => {
                    pending.push((Pending::Relation(name), depth));
                }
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

type PendingList<'a> = SmallVec<[(Pending<'a>, usize); 32]>;

/// The SELECTs and expressions `statement` holds, `depth` SELECTs down.
fn push_statement_children<'a>(
    statement: &'a Statement,
    depth: usize,
    pending: &mut PendingList<'a>,
) {
    let mut push = |expr: &'a Expr| pending.push((Pending::Expr(expr), depth));
    match statement {
        Statement::Select(select) => pending.push((Pending::Select(select), depth)),
        Statement::Insert(insert) => {
            if let InsertSource::Values(rows) = &insert.source {
                rows.iter().flatten().for_each(&mut push);
            }
            for clause in &insert.upsert {
                if let Some(target) = &clause.target {
                    target.where_clause.iter().for_each(&mut push);
                }
                if let UpsertAction::Update {
                    assignments,
                    where_clause,
                } = &clause.action
                {
                    for assignment in assignments {
                        push(&assignment.value);
                    }
                    if let Some(where_clause) = where_clause {
                        push(where_clause);
                    }
                }
            }
            if let InsertSource::Select(select) = &insert.source {
                pending.push((Pending::Select(select), depth));
            }
            push_with(insert.with.as_ref(), depth, pending);
            push_result_columns(&insert.returning, depth, pending);
        }
        Statement::Update(update) => {
            for assignment in &update.assignments {
                push(&assignment.value);
            }
            update.where_clause.iter().for_each(&mut push);
            if let Some(from) = &update.from {
                pending.push((Pending::From(from), depth));
            }
            push_with(update.with.as_ref(), depth, pending);
            push_result_columns(&update.returning, depth, pending);
            push_order_and_limit(&update.order_by, update.limit.as_ref(), depth, pending);
        }
        Statement::Delete(delete) => {
            delete.where_clause.iter().for_each(&mut push);
            push_with(delete.with.as_ref(), depth, pending);
            push_result_columns(&delete.returning, depth, pending);
            push_order_and_limit(&delete.order_by, delete.limit.as_ref(), depth, pending);
        }
        Statement::CreateTable(create) => match &create.body {
            CreateTableBody::AsSelect(select) => pending.push((Pending::Select(select), depth)),
            // Defaults, CHECK constraints and generated columns may not hold
            // subqueries.
            CreateTableBody::Columns { .. } => {}
        },
        Statement::CreateView(view) => pending.push((Pending::Select(&view.query), depth)),
        Statement::CreateTrigger(trigger) => {
            trigger.when.iter().for_each(&mut push);
            for body in &trigger.body {
                pending.push((Pending::Statement(body), depth));
            }
        }
        Statement::Explain { stmt, .. } => pending.push((Pending::Statement(stmt), depth)),
        Statement::Attach(attach) => push(&attach.expr),
        Statement::Vacuum(vacuum) => vacuum.into.iter().for_each(&mut push),
        Statement::Pragma(pragma) => {
            if let Some(PragmaValue::Assign(expr) | PragmaValue::Call(expr)) = &pragma.value {
                push(expr);
            }
        }
        // A partial index's WHERE and ALTER TABLE's column definitions may
        // not hold subqueries; the rest hold no expression at all.
        Statement::CreateIndex(_)
        | Statement::CreateVirtualTable(_)
        | Statement::Drop(_)
        | Statement::AlterTable(_)
        | Statement::Begin(_)
        | Statement::Commit
        | Statement::Rollback(_)
        | Statement::Savepoint(_)
        | Statement::Release(_)
        | Statement::Detach(_)
        | Statement::Reindex(_)
        | Statement::Analyze(_) => {}
    }
}

fn push_with<'a>(with: Option<&'a WithClause>, depth: usize, pending: &mut PendingList<'a>) {
    for cte in with.into_iter().flat_map(|with| &with.ctes) {
        pending.push((Pending::Select(&cte.query), depth));
    }
}

fn push_result_columns<'a>(
    columns: &'a [ResultColumn],
    depth: usize,
    pending: &mut PendingList<'a>,
) {
    for column in columns {
        if let ResultColumn::Expr { expr, .. } = column {
            pending.push((Pending::Expr(expr), depth));
        }
    }
}

fn push_order_and_limit<'a>(
    order_by: &'a [OrderingTerm],
    limit: Option<&'a LimitClause>,
    depth: usize,
    pending: &mut PendingList<'a>,
) {
    for term in order_by {
        pending.push((Pending::Expr(&term.expr), depth));
    }
    if let Some(limit) = limit {
        pending.push((Pending::Expr(&limit.limit), depth));
        if let Some(offset) = &limit.offset {
            pending.push((Pending::Expr(offset), depth));
        }
    }
}

fn push_expr_children<'a>(expr: &'a Expr, depth: usize, pending: &mut PendingList<'a>) {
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
                InSet::Table(name) => pending.push((Pending::Relation(name), depth)),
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

    fn statement(sql: &str) -> Statement {
        let (mut statements, errors) = fsqlite_parser::Parser::from_sql(sql).parse_all();
        assert!(errors.is_empty(), "`{sql}` does not parse: {errors:?}");
        assert_eq!(statements.len(), 1, "`{sql}` is one statement");
        statements.pop().expect("one statement")
    }

    fn select(sql: &str) -> SelectStatement {
        match statement(sql) {
            Statement::Select(select) => select,
            other => panic!("`{sql}` is not a SELECT: {other:?}"),
        }
    }

    /// Stored views for a measurement: `(name, body)`, looked up by name
    /// the way the connection does, ignoring any schema.
    fn views(definitions: &[(&str, &str)]) -> Vec<(String, SelectStatement)> {
        definitions
            .iter()
            .map(|(name, body)| ((*name).to_owned(), select(body)))
            .collect()
    }

    fn depth_with_views(sql: &str, views: &[(String, SelectStatement)]) -> usize {
        let statement = statement(sql);
        statement_nesting_depth(&statement, |name| {
            views
                .iter()
                .position(|(view, _)| view.eq_ignore_ascii_case(&name.name))
                .map(|index| (index, &views[index].1))
        })
    }

    fn statement_depth(sql: &str) -> usize {
        depth_with_views(sql, &[])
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
        assert_eq!(
            depth("SELECT a, b + 1 FROM t WHERE a = ?1 ORDER BY b LIMIT 3;"),
            1
        );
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
        assert_eq!(
            depth("SELECT (SELECT 1), (SELECT 2), (SELECT (SELECT 3));"),
            3
        );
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
        // Keep both parsing and recursive AST destruction on the caller's
        // stack. Only the depth walk is supposed to fit in 256 KiB.
        let parsed = select(&sql);
        let measured = std::thread::scope(|scope| {
            std::thread::Builder::new()
                .stack_size(256 * 1024)
                .spawn_scoped(scope, || select_nesting_depth(&parsed))
                .expect("spawn")
                .join()
                .expect("measure thread")
        });
        assert_eq!(measured, 1000);
    }

    #[test]
    fn only_deep_statements_get_a_larger_reserve() {
        let base = (1 << 20, 8 << 20);
        assert_eq!(reserve_for_depth(1, base.0, base.1), base);
        assert_eq!(
            reserve_for_depth(SHALLOW_SELECT_NESTING, base.0, base.1),
            base
        );
        let deep = SHALLOW_SELECT_NESTING + 1;
        let red_zone = base.0 + deep * STACK_PER_NESTED_SELECT_BYTES;
        assert_eq!(
            reserve_for_depth(deep, base.0, base.1),
            (red_zone, red_zone + base.1)
        );
        let deepest = reserve_for_depth(1000, base.0, base.1);
        assert_eq!(deepest.0, base.0 + 1000 * STACK_PER_NESTED_SELECT_BYTES);
        assert!(deepest.1 > deepest.0, "a segment always holds its red zone");
        let deep_reserve =
            |sql: &str| deep_statement_stack_reserve(&statement(sql), |_| None, base.0, base.1);
        let chain = nested(40, "(SELECT ", "1");
        assert_eq!(
            deep_reserve(&format!("SELECT {chain};")),
            Some(reserve_for_depth(41, base.0, base.1))
        );
        assert_eq!(
            deep_reserve(&format!("INSERT INTO t VALUES (1, {chain});")),
            Some(reserve_for_depth(40, base.0, base.1))
        );
        // Shallow statements of every kind keep their caller's reserve.
        for sql in [
            "SELECT (SELECT 1);",
            "INSERT INTO t VALUES (1, 2);",
            "INSERT INTO t SELECT * FROM u;",
            "UPDATE t SET a = (SELECT 1) WHERE b = 2;",
            "DELETE FROM t WHERE a IN (SELECT a FROM u);",
            "CREATE TABLE u AS SELECT 1;",
            "CREATE TRIGGER tr AFTER INSERT ON t BEGIN DELETE FROM u; END;",
            "EXPLAIN SELECT 1;",
            "BEGIN;",
        ] {
            assert_eq!(deep_reserve(sql), None, "`{sql}`");
        }
        // A trigger's body is sized by its deepest statement.
        let trigger_body = |sql: &str| match statement(sql) {
            Statement::CreateTrigger(trigger) => trigger.body,
            other => panic!("not a trigger: {other:?}"),
        };
        let deep_body = trigger_body(&format!(
            "CREATE TRIGGER tr AFTER INSERT ON t BEGIN DELETE FROM u; \
             UPDATE t SET a = {chain} WHERE b = new.b; END;"
        ));
        assert_eq!(
            deep_trigger_body_stack_reserve(&deep_body, base.0, base.1),
            Some(reserve_for_depth(40, base.0, base.1))
        );
        let shallow_body = trigger_body(
            "CREATE TRIGGER tr AFTER INSERT ON t BEGIN UPDATE t SET a = (SELECT 1); END;",
        );
        assert_eq!(
            deep_trigger_body_stack_reserve(&shallow_body, base.0, base.1),
            None
        );
    }

    #[test]
    fn every_statement_kind_counts_the_selects_it_nests() {
        for (sql, expected) in [
            ("INSERT INTO t VALUES (1, 2);", 0),
            ("DELETE FROM t;", 0),
            ("BEGIN;", 0),
            (
                "CREATE TABLE t(a INTEGER PRIMARY KEY, b TEXT DEFAULT 'x');",
                0,
            ),
            ("INSERT INTO t VALUES (1, (SELECT 1));", 1),
            ("INSERT INTO t SELECT (SELECT 1);", 2),
            (
                "INSERT INTO t VALUES (1, 2) RETURNING (SELECT (SELECT 1));",
                2,
            ),
            (
                "INSERT INTO t VALUES (1, 2) ON CONFLICT(a) DO UPDATE SET b = (SELECT 1);",
                1,
            ),
            (
                "INSERT INTO t VALUES (1, 2) ON CONFLICT(a) DO UPDATE SET b = 1 WHERE (SELECT 1);",
                1,
            ),
            (
                "WITH c AS (SELECT (SELECT 1)) INSERT INTO t SELECT * FROM c;",
                2,
            ),
            ("UPDATE t SET a = (SELECT 1);", 1),
            ("UPDATE t SET a = 1 WHERE b IN (SELECT (SELECT 1));", 2),
            ("UPDATE t SET a = s.x FROM (SELECT 1 AS x) AS s;", 1),
            ("UPDATE t SET a = 1 RETURNING (SELECT 1);", 1),
            ("WITH c AS (SELECT 1) UPDATE t SET a = 1;", 1),
            ("DELETE FROM t WHERE (SELECT 1);", 1),
            ("DELETE FROM t RETURNING (SELECT 1);", 1),
            ("WITH c AS (SELECT 1) DELETE FROM t;", 1),
            ("CREATE TABLE u AS SELECT (SELECT 1);", 2),
            ("CREATE VIEW v AS SELECT (SELECT 1);", 2),
            (
                "CREATE TRIGGER tr AFTER INSERT ON t BEGIN UPDATE t SET a = (SELECT 1); END;",
                1,
            ),
            (
                "CREATE TRIGGER tr AFTER INSERT ON t BEGIN SELECT 1; SELECT (SELECT (SELECT 1)); END;",
                3,
            ),
            (
                "CREATE TRIGGER tr AFTER INSERT ON t WHEN (SELECT 1) BEGIN DELETE FROM u; END;",
                1,
            ),
            ("EXPLAIN SELECT (SELECT 1);", 2),
            ("EXPLAIN QUERY PLAN SELECT (SELECT 1);", 2),
            ("EXPLAIN INSERT INTO t VALUES ((SELECT 1));", 1),
        ] {
            assert_eq!(statement_depth(sql), expected, "`{sql}`");
        }
        // Deep chains in each position measure in full.
        let chain = nested(500, "(SELECT ", "7");
        for sql in [
            format!("INSERT INTO t(k, v) VALUES (10, {chain});"),
            format!("INSERT INTO t(k, v) VALUES (1, 0) RETURNING {chain};"),
            format!("INSERT INTO t(k, v) VALUES (1, 0) ON CONFLICT(k) DO UPDATE SET v = {chain};"),
            format!("UPDATE t SET v = {chain};"),
            format!("DELETE FROM t WHERE {chain};"),
            format!(
                "CREATE TRIGGER tr AFTER INSERT ON t BEGIN UPDATE t SET v = {chain} WHERE k = new.k; END;"
            ),
            format!("EXPLAIN INSERT INTO t(k, v) VALUES (10, {chain});"),
        ] {
            assert_eq!(statement_depth(&sql), 500, "`{}...`", &sql[..30]);
        }
        for sql in [
            format!("INSERT INTO t(k, v) SELECT 11, {chain};"),
            format!("CREATE TABLE u AS SELECT {chain} AS x;"),
            format!("CREATE VIEW dv AS SELECT {chain} AS x;"),
            format!("EXPLAIN SELECT {chain};"),
            format!("EXPLAIN QUERY PLAN SELECT {chain};"),
        ] {
            assert_eq!(statement_depth(&sql), 501, "`{}...`", &sql[..30]);
        }
    }

    #[test]
    fn a_stored_view_counts_as_one_more_nested_select() {
        let dv = format!("SELECT {} AS x;", nested(40, "(SELECT ", "7"));
        let views = views(&[
            ("dv", dv.as_str()),
            ("chain", "SELECT x FROM dv;"),
            ("plain", "SELECT 1 AS x;"),
        ]);
        let depth = |sql: &str| depth_with_views(sql, &views);
        assert_eq!(depth("SELECT x FROM t;"), 1, "a table is not a view");
        assert_eq!(depth("SELECT x FROM plain;"), 2);
        assert_eq!(depth("SELECT x FROM dv;"), 42);
        assert_eq!(depth("SELECT x FROM main.dv;"), 42);
        assert_eq!(depth("SELECT x FROM chain;"), 43, "a view read by a view");
        assert_eq!(
            depth("SELECT (SELECT x FROM dv);"),
            43,
            "read one level down"
        );
        assert_eq!(depth("SELECT 7 IN dv;"), 42, "`IN view`");
        assert_eq!(depth("SELECT * FROM t JOIN dv ON 1;"), 42);
        assert_eq!(depth("INSERT INTO t SELECT x FROM dv;"), 42);
        assert_eq!(depth("DELETE FROM t WHERE k IN (SELECT x FROM chain);"), 43);
        assert_eq!(
            depth("SELECT x FROM dv WHERE EXISTS (SELECT 1 FROM dv);"),
            43,
            "a view read twice counts at its deeper read"
        );
    }

    #[test]
    fn views_that_read_each_other_end_the_walk() {
        let views = views(&[
            ("a", "SELECT * FROM b;"),
            ("b", "SELECT * FROM a;"),
            ("me", "SELECT * FROM me;"),
        ]);
        for sql in ["SELECT * FROM a;", "SELECT * FROM me;"] {
            let depth = depth_with_views(sql, &views);
            assert!(
                (2..=1 + MAX_VIEW_EXPANSIONS).contains(&depth),
                "`{sql}`: {depth}"
            );
        }
    }
}
