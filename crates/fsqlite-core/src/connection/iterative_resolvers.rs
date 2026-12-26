//! Bounded explicit-stack resolvers replacing recursive view, CTE, subquery,
//! and expression traversal that previously relied on `stacker`/`psm` stack
//! growth (GH#547 / `bd-fos-ucr-42-lwg`).
//!
//! Covers:
//! 1. [`SelectRelationResolver`] (intra-statement worklist + post-order view trampoline)
//! 2. [`SelectColumnReferenceResolver`] (post-order metadata warmer + validation worklist + view trampoline)
//! 3. [`SelectStructureResolver`] (single-statement worklist including `ORDER BY` & CTEs)
//! 4. Unified collation validation (`CteCollationResolver` + body/expression consumers + boundaries)
//! 5. Iterative metadata & column-name warmers (`CteResultMetadataResolver`, `select_result_column_names`)

#[allow(clippy::wildcard_imports)]
use super::*;

/// Restores `SelectViewValidationState::relation_cte_depth` on drop so early
/// exits (`Err` or `NeedView`) can never leak CTE depth across view frames.
struct RelationCteDepthGuard {
    state: Rc<RefCell<SelectViewValidationState>>,
    saved_depth: usize,
}

impl Drop for RelationCteDepthGuard {
    fn drop(&mut self) {
        self.state.borrow_mut().relation_cte_depth = self.saved_depth;
    }
}

/// Restores `SelectViewValidationState::cte_depth` on drop.
struct ColumnCteDepthGuard {
    state: Rc<RefCell<SelectViewValidationState>>,
    saved_depth: usize,
}

impl Drop for ColumnCteDepthGuard {
    fn drop(&mut self) {
        self.state.borrow_mut().cte_depth = self.saved_depth;
    }
}

/// Restores `SelectViewValidationState::metadata_cte_depth` on drop.
struct MetadataCteDepthGuard {
    state: Rc<RefCell<SelectViewValidationState>>,
    saved_depth: usize,
}

impl Drop for MetadataCteDepthGuard {
    fn drop(&mut self) {
        self.state.borrow_mut().metadata_cte_depth = self.saved_depth;
    }
}

/// Restores `Connection::scalar_subquery_row_value_context` on drop.
struct RowValueContextGuard<'a> {
    cell: &'a std::cell::Cell<bool>,
    saved: bool,
}

impl Drop for RowValueContextGuard<'_> {
    fn drop(&mut self) {
        self.cell.set(self.saved);
    }
}

// ===========================================================================
// 1. SelectRelationResolver (iterative intra-select + post-order view trampoline)
// ===========================================================================

enum RelTask<'s> {
    Select(&'s SelectStatement),
    RestoreScope(usize),
    CoreGroup {
        select: &'s SelectStatement,
        core: &'s SelectCore,
        is_rightmost: bool,
    },
    RestoreNamedWindows(usize),
    CoreLate(&'s SelectCore),
    FromSources(&'s FromClause),
    Source(&'s TableOrSubquery),
    CheckNaturalJoin(&'s JoinClause),
    JoinOn(&'s FromClause),
    TableFuncArgs(&'s FromClause),
    SourceTableFuncArgs(&'s TableOrSubquery),
    Expr(&'s Expr),
    WindowClauses(&'s WindowSpec),
    WindowDefLate(&'s WindowSpec),
    Relation(&'s QualifiedName),
    CatalogRelation(&'s QualifiedName),
    FinishCte {
        cte_key: *const fsqlite_ast::Cte,
        hidden_scopes: Vec<&'s [fsqlite_ast::Cte]>,
    },
}

struct PendingRelView {
    view: ViewDef,
    view_key: String,
    cache_key: String,
    owner_label: Option<String>,
    entry_cte_depth: usize,
}

// One value per pass, moved out at once; never stored in bulk.
#[allow(clippy::large_enum_variant)]
enum RelPassOutcome {
    Done,
    NeedView(PendingRelView),
}

struct RelViewFrame {
    view: ViewDef,
    rewritten_query: SelectStatement,
    view_key: String,
    cache_key: String,
    owner_label: Option<String>,
    entry_cte_depth: usize,
    max_descendant_depth: usize,
}

impl<'select> SelectRelationResolver<'_, 'select> {
    pub(super) fn validate_select_iter(&mut self, select: &'select SelectStatement) -> Result<()> {
        self.run_rel_with_view_trampoline(|_| vec![RelTask::Select(select)])
    }

    pub(super) fn validate_expr_iter(&mut self, expr: &'select Expr) -> Result<()> {
        self.run_rel_with_view_trampoline(|_| vec![RelTask::Expr(expr)])
    }

    pub(super) fn validate_catalog_relation_iter(&mut self, name: &QualifiedName) -> Result<()> {
        let mut dummy_desc = 0_usize;
        match self.resolve_catalog_relation_step(name, 0, &mut dummy_desc)? {
            RelPassOutcome::Done => Ok(()),
            RelPassOutcome::NeedView(pending) => self.drain_pending_rel_view(pending),
        }
    }

    pub(super) fn validate_trigger_body_statement_iter(
        &mut self,
        statement: &'select Statement,
    ) -> Result<()> {
        match statement {
            Statement::Select(select) => self.validate_select_iter(select),
            Statement::Insert(insert) => {
                self.validate_catalog_relation_iter(&insert.table)?;
                self.run_rel_with_view_trampoline(|scopes| {
                    let mut tasks = Vec::new();
                    if let Some(with) = &insert.with {
                        tasks.push(RelTask::RestoreScope(scopes.len()));
                        scopes.push(&with.ctes);
                    }
                    for clause in insert.upsert.iter().rev() {
                        if let fsqlite_ast::UpsertAction::Update {
                            assignments,
                            where_clause,
                        } = &clause.action
                        {
                            if let Some(where_clause) = where_clause {
                                tasks.push(RelTask::Expr(where_clause));
                            }
                            for assignment in assignments.iter().rev() {
                                tasks.push(RelTask::Expr(&assignment.value));
                            }
                        }
                    }
                    match &insert.source {
                        InsertSource::Values(rows) => {
                            for expr in rows.iter().flatten().rev() {
                                tasks.push(RelTask::Expr(expr));
                            }
                        }
                        InsertSource::Select(select) => {
                            tasks.push(RelTask::Select(select));
                        }
                        InsertSource::DefaultValues => {}
                    }
                    tasks
                })
            }
            Statement::Update(update) => {
                self.validate_catalog_relation_iter(&update.table.name)?;
                self.run_rel_with_view_trampoline(|scopes| {
                    let mut tasks = Vec::new();
                    if let Some(with) = &update.with {
                        tasks.push(RelTask::RestoreScope(scopes.len()));
                        scopes.push(&with.ctes);
                    }
                    if let Some(limit) = &update.limit {
                        if let Some(offset) = &limit.offset {
                            tasks.push(RelTask::Expr(offset));
                        }
                        tasks.push(RelTask::Expr(&limit.limit));
                    }
                    for term in update.order_by.iter().rev() {
                        tasks.push(RelTask::Expr(&term.expr));
                    }
                    if let Some(where_clause) = &update.where_clause {
                        tasks.push(RelTask::Expr(where_clause));
                    }
                    for assignment in update.assignments.iter().rev() {
                        tasks.push(RelTask::Expr(&assignment.value));
                    }
                    if let Some(from) = &update.from {
                        tasks.push(RelTask::FromSources(from));
                    }
                    tasks
                })
            }
            Statement::Delete(delete) => {
                self.validate_catalog_relation_iter(&delete.table.name)?;
                self.run_rel_with_view_trampoline(|scopes| {
                    let mut tasks = Vec::new();
                    if let Some(with) = &delete.with {
                        tasks.push(RelTask::RestoreScope(scopes.len()));
                        scopes.push(&with.ctes);
                    }
                    if let Some(limit) = &delete.limit {
                        if let Some(offset) = &limit.offset {
                            tasks.push(RelTask::Expr(offset));
                        }
                        tasks.push(RelTask::Expr(&limit.limit));
                    }
                    for term in delete.order_by.iter().rev() {
                        tasks.push(RelTask::Expr(&term.expr));
                    }
                    if let Some(where_clause) = &delete.where_clause {
                        tasks.push(RelTask::Expr(where_clause));
                    }
                    tasks
                })
            }
            _ => Ok(()),
        }
    }

    pub(super) fn validate_dml_insert_relations_iter(
        &mut self,
        insert: &'select fsqlite_ast::InsertStatement,
    ) -> Result<()> {
        self.validate_catalog_relation_iter(&insert.table)?;
        self.run_rel_with_view_trampoline(|scopes| {
            let mut tasks = Vec::new();
            if let Some(with) = &insert.with {
                tasks.push(RelTask::RestoreScope(scopes.len()));
                scopes.push(&with.ctes);
            }
            let returning_exprs: Vec<_> = result_column_exprs(&insert.returning).collect();
            for expr in returning_exprs.into_iter().rev() {
                tasks.push(RelTask::Expr(expr));
            }
            for clause in insert.upsert.iter().rev() {
                if let fsqlite_ast::UpsertAction::Update {
                    assignments,
                    where_clause,
                } = &clause.action
                {
                    if let Some(predicate) = where_clause.as_deref() {
                        tasks.push(RelTask::Expr(predicate));
                    }
                    for assignment in assignments.iter().rev() {
                        tasks.push(RelTask::Expr(&assignment.value));
                    }
                }
                if let Some(target_where) = clause
                    .target
                    .as_ref()
                    .and_then(|target| target.where_clause.as_ref())
                {
                    tasks.push(RelTask::Expr(target_where));
                }
            }
            if let InsertSource::Values(rows) = &insert.source {
                for expr in rows.iter().flatten().rev() {
                    tasks.push(RelTask::Expr(expr));
                }
            }
            tasks
        })
    }

    pub(super) fn validate_dml_update_relations_iter(
        &mut self,
        update: &'select fsqlite_ast::UpdateStatement,
    ) -> Result<()> {
        self.validate_catalog_relation_iter(&update.table.name)?;
        self.run_rel_with_view_trampoline(|scopes| {
            let mut tasks = Vec::new();
            if let Some(with) = &update.with {
                tasks.push(RelTask::RestoreScope(scopes.len()));
                scopes.push(&with.ctes);
            }
            let returning_exprs: Vec<_> = result_column_exprs(&update.returning).collect();
            for expr in returning_exprs.into_iter().rev() {
                tasks.push(RelTask::Expr(expr));
            }
            if let Some(limit) = &update.limit {
                if let Some(offset) = &limit.offset {
                    tasks.push(RelTask::Expr(offset));
                }
                tasks.push(RelTask::Expr(&limit.limit));
            }
            for term in update.order_by.iter().rev() {
                tasks.push(RelTask::Expr(&term.expr));
            }
            if let Some(predicate) = &update.where_clause {
                tasks.push(RelTask::Expr(predicate));
            }
            for assignment in update.assignments.iter().rev() {
                tasks.push(RelTask::Expr(&assignment.value));
            }
            if let Some(from) = &update.from {
                tasks.push(RelTask::FromSources(from));
            }
            tasks
        })
    }

    pub(super) fn validate_dml_delete_relations_iter(
        &mut self,
        delete: &'select fsqlite_ast::DeleteStatement,
    ) -> Result<()> {
        self.validate_catalog_relation_iter(&delete.table.name)?;
        self.run_rel_with_view_trampoline(|scopes| {
            let mut tasks = Vec::new();
            if let Some(with) = &delete.with {
                tasks.push(RelTask::RestoreScope(scopes.len()));
                scopes.push(&with.ctes);
            }
            let returning_exprs: Vec<_> = result_column_exprs(&delete.returning).collect();
            for expr in returning_exprs.into_iter().rev() {
                tasks.push(RelTask::Expr(expr));
            }
            if let Some(limit) = &delete.limit {
                if let Some(offset) = &limit.offset {
                    tasks.push(RelTask::Expr(offset));
                }
                tasks.push(RelTask::Expr(&limit.limit));
            }
            for term in delete.order_by.iter().rev() {
                tasks.push(RelTask::Expr(&term.expr));
            }
            if let Some(predicate) = &delete.where_clause {
                tasks.push(RelTask::Expr(predicate));
            }
            tasks
        })
    }

    pub(super) fn validate_local_catalog_relation_iter(
        &mut self,
        relation_name: &str,
        scope: PragmaSchemaScope,
        main_label: &str,
        relation_error_name: impl FnOnce() -> String,
    ) -> Result<()> {
        let mut dummy_desc = 0_usize;
        match self.resolve_local_catalog_relation_step(
            relation_name,
            scope,
            main_label,
            relation_error_name,
            0,
            &mut dummy_desc,
        )? {
            RelPassOutcome::Done => Ok(()),
            RelPassOutcome::NeedView(pending) => self.drain_pending_rel_view(pending),
        }
    }

    fn run_rel_with_view_trampoline(
        &mut self,
        mut build_root_tasks: impl FnMut(&mut Vec<&'select [fsqlite_ast::Cte]>) -> Vec<RelTask<'select>>,
    ) -> Result<()> {
        let initial_scope_len = self.scopes.len();
        let initial_window_len = self.named_window_scopes.len();
        loop {
            self.scopes.truncate(initial_scope_len);
            self.named_window_scopes.truncate(initial_window_len);
            self.visits.clear();
            self.suppressed_window_relations.clear();
            let tasks = build_root_tasks(&mut self.scopes);
            let mut dummy_desc = 0_usize;
            let outcome = self.run_rel_tasks_single_pass(tasks, &mut dummy_desc);
            self.scopes.truncate(initial_scope_len);
            self.named_window_scopes.truncate(initial_window_len);
            match outcome? {
                RelPassOutcome::Done => return Ok(()),
                RelPassOutcome::NeedView(pending) => {
                    self.drain_pending_rel_view(pending)?;
                }
            }
        }
    }

    fn drain_pending_rel_view(&mut self, initial: PendingRelView) -> Result<()> {
        let connection = self.connection;
        let saved_entry_cte_depth = self.column_view_state.borrow().relation_cte_depth;
        let _cte_guard = RelationCteDepthGuard {
            state: Rc::clone(&self.column_view_state),
            saved_depth: saved_entry_cte_depth,
        };

        let make_frame = |pending: PendingRelView| -> RelViewFrame {
            let rewritten_query = connection
                .rewrite_bare_pragma_table_functions(&pending.view.query)
                .into_owned();
            RelViewFrame {
                view: pending.view,
                rewritten_query,
                view_key: pending.view_key,
                cache_key: pending.cache_key,
                owner_label: pending.owner_label,
                entry_cte_depth: pending.entry_cte_depth,
                max_descendant_depth: 0,
            }
        };

        let mut frames: Vec<RelViewFrame> = Vec::new();
        self.active_views.insert(initial.view_key.clone());
        frames.push(make_frame(initial));

        let result: Result<()> = (|| {
            let mut steps = 0_usize;
            while let Some(top) = frames.last_mut() {
                connection.checkpoint_bounded_work(&mut steps)?;
                self.column_view_state.borrow_mut().relation_cte_depth = top.entry_cte_depth;
                let active_views = std::mem::take(&mut self.active_views);
                let mut child_resolver = match &top.owner_label {
                    Some(owner) => SelectRelationResolver::for_persistent_owner(
                        connection,
                        owner.clone(),
                        active_views,
                        Rc::clone(&self.column_view_state),
                    ),
                    None => SelectRelationResolver::with_active_views(
                        connection,
                        active_views,
                        Rc::clone(&self.column_view_state),
                    ),
                };
                top.max_descendant_depth = 0;
                let outcome = child_resolver.run_rel_tasks_single_pass(
                    vec![RelTask::Select(&top.rewritten_query)],
                    &mut top.max_descendant_depth,
                );
                self.active_views = child_resolver.active_views;
                match outcome? {
                    RelPassOutcome::NeedView(next) => {
                        self.active_views.insert(next.view_key.clone());
                        frames.push(make_frame(next));
                    }
                    RelPassOutcome::Done => {
                        let finished = frames.pop().expect("frame present");
                        self.active_views.remove(&finished.view_key);
                        // Validate the expanded view's lexical columns before
                        // returning to the enclosing SELECT, matching SQLite's
                        // relation/name-resolution precedence. All child views
                        // have already finished and cached their column
                        // metadata/validation in `self.column_view_state`.
                        let mut query = finished.rewritten_query;
                        if !finished.view.temporary {
                            qualify_persistent_view_relations(&mut query);
                        }
                        connection.resolve_view_query_dqs(
                            &finished.view.dqs_quoted_spans,
                            &finished.view.create_sql,
                            &mut query,
                            Some(Rc::clone(&self.column_view_state)),
                        );
                        {
                            let _view_sql =
                                connection.enter_source_sql(Arc::clone(&finished.view.create_sql));
                            connection.with_fallback_function_registry(|| {
                                SelectColumnReferenceResolver::with_view_state(
                                    connection,
                                    Rc::clone(&self.column_view_state),
                                )
                                .schema_sql(!finished.view.temporary)
                                .validate_select(&query)
                            })?;
                        }
                        let subtree_depth = 1_usize.saturating_add(finished.max_descendant_depth);
                        self.column_view_state
                            .borrow_mut()
                            .relation_validated_max_depth
                            .insert(finished.cache_key, subtree_depth);
                    }
                }
            }
            Ok(())
        })();

        for leftover in frames {
            self.active_views.remove(&leftover.view_key);
        }
        result
    }

    #[allow(clippy::too_many_lines)]
    fn run_rel_tasks_single_pass(
        &mut self,
        mut stack: Vec<RelTask<'select>>,
        max_descendant_depth: &mut usize,
    ) -> Result<RelPassOutcome> {
        let entry_cte_depth = self.column_view_state.borrow().relation_cte_depth;
        let _cte_guard = RelationCteDepthGuard {
            state: Rc::clone(&self.column_view_state),
            saved_depth: entry_cte_depth,
        };
        let mut local_cte_depth = 0_usize;
        let mut steps = 0_usize;

        while let Some(task) = stack.pop() {
            self.connection.checkpoint_bounded_work(&mut steps)?;
            match task {
                RelTask::RestoreScope(depth) => {
                    self.scopes.truncate(depth);
                }
                RelTask::RestoreNamedWindows(depth) => {
                    self.named_window_scopes.truncate(depth);
                }
                RelTask::FinishCte {
                    cte_key,
                    hidden_scopes,
                } => {
                    self.scopes.extend(hidden_scopes);
                    local_cte_depth = local_cte_depth.saturating_sub(1);
                    let mut state = self.column_view_state.borrow_mut();
                    state.relation_cte_depth = state.relation_cte_depth.saturating_sub(1);
                    drop(state);
                    self.visits.insert(cte_key, CteCollationVisit::Done);
                }
                RelTask::Select(select) => {
                    let scope_depth = self.scopes.len();
                    if let Some(with) = &select.with {
                        stack.push(RelTask::RestoreScope(scope_depth));
                        self.scopes.push(&with.ctes);
                    }
                    let rightmost_index = select.body.compounds.len();
                    // Original iterates `for index in (0..=rightmost_index).rev()`
                    // -> LIFO push in forward order `0..=rightmost_index`.
                    for index in 0..=rightmost_index {
                        let core = if index == 0 {
                            &select.body.select
                        } else {
                            &select.body.compounds[index - 1].1
                        };
                        stack.push(RelTask::CoreGroup {
                            select,
                            core,
                            is_rightmost: index == rightmost_index,
                        });
                    }
                }
                RelTask::CoreGroup {
                    select,
                    core,
                    is_rightmost,
                } => {
                    self.validate_named_window_definition_legality(core)?;
                    // Order: core_early, (if rightmost: order_by + limit with named_windows), core_late.
                    stack.push(RelTask::CoreLate(core));
                    if is_rightmost {
                        let window_scope_depth = self.named_window_scopes.len();
                        let has_top_exprs = !select.order_by.is_empty() || select.limit.is_some();
                        if has_top_exprs {
                            stack.push(RelTask::RestoreNamedWindows(window_scope_depth));
                            if let Some(limit) = &select.limit {
                                if let Some(offset) = &limit.offset {
                                    stack.push(RelTask::Expr(offset));
                                }
                                stack.push(RelTask::Expr(&limit.limit));
                            }
                            for term in select.order_by.iter().rev() {
                                stack.push(RelTask::Expr(&term.expr));
                            }
                            // Push named windows right before running top exprs — we'll push
                            // the scope after core_early finishes? Wait: core_early pushes its own
                            // named_window_scopes and restores them BEFORE top exprs run!
                            // So pushing `RestoreNamedWindows` here requires pushing the scope
                            // ONLY AFTER core_early completes. Better: set up a tiny scope push
                            // or note that `core_early` restores `named_window_scopes` to
                            // `window_scope_depth` before top exprs run!
                            // Let's push named_window_scopes BEFORE core_early? No, core_early
                            // pushes the SAME `select_core_named_windows(core)` for `core`!
                            // Wait: `core_early` pushes `windows` (or `&[]` for Values), which IS
                            // `select_core_named_windows(core)`! So keeping ONE scope around BOTH
                            // `core_early` and top-level order_by/limit gives the EXACT same top
                            // of `named_window_scopes`!
                            self.named_window_scopes
                                .push(select_core_named_windows(core));
                        }
                    }
                    // Now push core_early items (with its own named_window_scopes guard).
                    let early_window_depth = self.named_window_scopes.len();
                    stack.push(RelTask::RestoreNamedWindows(early_window_depth));
                    match core {
                        SelectCore::Values(rows) => {
                            self.named_window_scopes.push(&[]);
                            // Original: `for row in rows.iter().rev() { for expr in row { ... } }`
                            for row in rows {
                                for expr in row.iter().rev() {
                                    stack.push(RelTask::Expr(expr));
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
                            self.named_window_scopes.push(windows);
                            // Original order: from_sources, columns, where, join_on, group_by, having.
                            if let Some(predicate) = having {
                                stack.push(RelTask::Expr(predicate));
                            }
                            for expr in group_by.iter().rev() {
                                stack.push(RelTask::Expr(expr));
                            }
                            if let Some(from) = from {
                                stack.push(RelTask::JoinOn(from));
                            }
                            if let Some(predicate) = where_clause {
                                stack.push(RelTask::Expr(predicate));
                            }
                            for column in columns.iter().rev() {
                                if let ResultColumn::Expr { expr, .. } = column {
                                    stack.push(RelTask::Expr(expr));
                                }
                            }
                            if let Some(from) = from {
                                stack.push(RelTask::FromSources(from));
                            }
                        }
                    }
                }
                RelTask::CoreLate(core) => {
                    if let SelectCore::Select { from, windows, .. } = core {
                        if let Some(from) = from {
                            stack.push(RelTask::TableFuncArgs(from));
                        }
                        // Original: `for definition in windows.iter().rev()` -> LIFO push forward.
                        for definition in windows {
                            stack.push(RelTask::WindowDefLate(&definition.spec));
                        }
                    }
                }
                RelTask::WindowDefLate(spec) => {
                    let key = std::ptr::from_ref(spec);
                    if !self.suppressed_window_relations.contains(&key) {
                        stack.push(RelTask::WindowClauses(spec));
                    }
                }
                RelTask::WindowClauses(window) => {
                    // Original: order_by then partition_by.
                    for expr in window.partition_by.iter().rev() {
                        stack.push(RelTask::Expr(expr));
                    }
                    for term in window.order_by.iter().rev() {
                        stack.push(RelTask::Expr(&term.expr));
                    }
                }
                RelTask::FromSources(from) => {
                    for join in from.joins.iter().rev() {
                        stack.push(RelTask::CheckNaturalJoin(join));
                        stack.push(RelTask::Source(&join.table));
                    }
                    stack.push(RelTask::Source(&from.source));
                }
                RelTask::CheckNaturalJoin(join) => {
                    if join.join_type.natural && join.constraint.is_some() {
                        return Err(FrankenError::FunctionError(
                            "a NATURAL join may not have an ON or USING clause".to_owned(),
                        ));
                    }
                }
                RelTask::Source(source) => match source {
                    TableOrSubquery::Table { name, .. } => {
                        stack.push(RelTask::Relation(name));
                    }
                    TableOrSubquery::Subquery { query, .. } => {
                        stack.push(RelTask::Select(query));
                    }
                    TableOrSubquery::TableFunction {
                        schema, name, args, ..
                    } => {
                        self.validate_table_function_source(schema.as_deref(), name, args.len())?;
                    }
                    TableOrSubquery::ParenJoin(from) => {
                        stack.push(RelTask::FromSources(from));
                    }
                },
                RelTask::JoinOn(from) => {
                    for join in from.joins.iter().rev() {
                        if let Some(JoinConstraint::On(expr)) = &join.constraint {
                            stack.push(RelTask::Expr(expr));
                        }
                        if let TableOrSubquery::ParenJoin(nested) = &join.table {
                            stack.push(RelTask::JoinOn(nested));
                        }
                    }
                    if let TableOrSubquery::ParenJoin(nested) = &from.source {
                        stack.push(RelTask::JoinOn(nested));
                    }
                }
                RelTask::TableFuncArgs(from) => {
                    for join in from.joins.iter().rev() {
                        stack.push(RelTask::SourceTableFuncArgs(&join.table));
                    }
                    stack.push(RelTask::SourceTableFuncArgs(&from.source));
                }
                RelTask::SourceTableFuncArgs(source) => match source {
                    TableOrSubquery::TableFunction { args, .. } => {
                        for arg in args.iter().rev() {
                            stack.push(RelTask::Expr(arg));
                        }
                    }
                    TableOrSubquery::ParenJoin(from) => {
                        stack.push(RelTask::TableFuncArgs(from));
                    }
                    TableOrSubquery::Table { .. } | TableOrSubquery::Subquery { .. } => {}
                },
                RelTask::Expr(expr) => {
                    if expr_folds_to_integer_zero_via_and(expr) {
                        continue;
                    }
                    match expr {
                        Expr::Raise { message, .. } => {
                            if let Some(message) = message {
                                stack.push(RelTask::Expr(message));
                            }
                        }
                        Expr::BoundOuterValue { .. }
                        | Expr::Literal(_, _)
                        | Expr::Column(_, _)
                        | Expr::Placeholder(_, _) => {}
                        Expr::BinaryOp { left, right, .. }
                        | Expr::JsonAccess {
                            expr: left,
                            path: right,
                            ..
                        } => {
                            stack.push(RelTask::Expr(right));
                            stack.push(RelTask::Expr(left));
                        }
                        Expr::UnaryOp { expr, .. }
                        | Expr::IsNull { expr, .. }
                        | Expr::Cast { expr, .. }
                        | Expr::Collate { expr, .. } => {
                            stack.push(RelTask::Expr(expr));
                        }
                        Expr::Between {
                            expr, low, high, ..
                        } => {
                            stack.push(RelTask::Expr(high));
                            stack.push(RelTask::Expr(low));
                            stack.push(RelTask::Expr(expr));
                        }
                        Expr::In { expr, set, .. } => {
                            if matches!(set, InSet::List(values) if values.is_empty()) {
                                continue;
                            }
                            match set {
                                InSet::List(values) => {
                                    for value in values.iter().rev() {
                                        stack.push(RelTask::Expr(value));
                                    }
                                }
                                InSet::Subquery(query) => {
                                    stack.push(RelTask::Select(query));
                                }
                                InSet::Table(name) => {
                                    stack.push(RelTask::Relation(name));
                                }
                            }
                            stack.push(RelTask::Expr(expr));
                        }
                        Expr::Like {
                            expr,
                            pattern,
                            escape,
                            ..
                        } => {
                            if let Some(escape) = escape {
                                stack.push(RelTask::Expr(escape));
                            }
                            stack.push(RelTask::Expr(expr));
                            stack.push(RelTask::Expr(pattern));
                        }
                        Expr::Case {
                            operand,
                            whens,
                            else_expr,
                            ..
                        } => {
                            if let Some(else_expr) = else_expr {
                                stack.push(RelTask::Expr(else_expr));
                            }
                            for (condition, value) in whens.iter().rev() {
                                stack.push(RelTask::Expr(value));
                                stack.push(RelTask::Expr(condition));
                            }
                            if let Some(operand) = operand {
                                stack.push(RelTask::Expr(operand));
                            }
                        }
                        Expr::Subquery(query, _) => {
                            stack.push(RelTask::Select(query));
                        }
                        Expr::Exists { subquery, .. } => {
                            stack.push(RelTask::Select(subquery));
                        }
                        Expr::FunctionCall {
                            args,
                            order_by,
                            filter,
                            over,
                            ..
                        } => {
                            if let Some(filter) = filter {
                                stack.push(RelTask::Expr(filter));
                            }
                            if let Some(window) = over {
                                let named_windows =
                                    self.current_named_windows().unwrap_or_default();
                                let suppress = match resolved_window_spec_chain(
                                    window,
                                    named_windows,
                                ) {
                                    Err(FrankenError::FunctionError(message))
                                        if message.starts_with("cannot override ")
                                            && matches!(
                                                window.window_ref.as_ref(),
                                                Some(WindowReference::Direct(_))
                                            ) =>
                                    {
                                        self.suppress_used_window_chain(window, named_windows);
                                        true
                                    }
                                    _ => false,
                                };
                                if !suppress {
                                    stack.push(RelTask::WindowClauses(window));
                                }
                            }
                            if let FunctionArgs::List(values) = args {
                                for value in values.iter().rev() {
                                    stack.push(RelTask::Expr(value));
                                }
                            }
                            for term in order_by.iter().rev() {
                                stack.push(RelTask::Expr(&term.expr));
                            }
                        }
                        Expr::RowValue(values, _) => {
                            for value in values.iter().rev() {
                                stack.push(RelTask::Expr(value));
                            }
                        }
                    }
                }
                RelTask::Relation(name) => {
                    if let Some((scope_index, cte)) = self.visible_cte(name) {
                        let cte_key = std::ptr::from_ref(cte);
                        if matches!(
                            self.visits.get(&cte_key),
                            Some(CteCollationVisit::Active | CteCollationVisit::Done)
                        ) {
                            continue;
                        }
                        if let Some(refusal) = cte_self_reference_error(cte) {
                            return Err(FrankenError::FunctionError(refusal));
                        }
                        {
                            let mut state = self.column_view_state.borrow_mut();
                            state.relation_cte_depth += 1;
                            if self.active_views.len() + state.relation_cte_depth
                                > MAX_VIEW_NESTING_DEPTH
                            {
                                state.relation_cte_depth -= 1;
                                return Err(FrankenError::ViewNestingTooDeep {
                                    max: MAX_VIEW_NESTING_DEPTH,
                                });
                            }
                        }
                        local_cte_depth += 1;
                        *max_descendant_depth = (*max_descendant_depth).max(local_cte_depth);
                        self.visits.insert(cte_key, CteCollationVisit::Active);
                        let hidden_scopes = self.scopes.split_off(scope_index + 1);
                        stack.push(RelTask::FinishCte {
                            cte_key,
                            hidden_scopes,
                        });
                        stack.push(RelTask::Select(&cte.query));
                    } else {
                        stack.push(RelTask::CatalogRelation(name));
                    }
                }
                RelTask::CatalogRelation(name) => {
                    if let RelPassOutcome::NeedView(pending) =
                        self.resolve_catalog_relation_step(name, local_cte_depth, max_descendant_depth)?
                    {
                        return Ok(RelPassOutcome::NeedView(pending));
                    }
                }
            }
        }
        Ok(RelPassOutcome::Done)
    }

    fn resolve_catalog_relation_step(
        &self,
        name: &QualifiedName,
        local_cte_depth: usize,
        max_descendant_depth: &mut usize,
    ) -> Result<RelPassOutcome> {
        let relation_error_name = match name.schema.as_deref() {
            Some(schema) => format!("{schema}.{}", name.name),
            None => name.name.clone(),
        };
        if let Some(owner_label) = self.persistent_owner_label.clone() {
            if let Some(schema) = name.schema.as_deref()
                && !schema.eq_ignore_ascii_case(&owner_label)
                && !(schema.eq_ignore_ascii_case("main")
                    && self.connection.attach_env.attached_as.is_some())
            {
                return Err(FrankenError::NoSuchTable {
                    name: relation_error_name,
                });
            }
            let owner_error_name = name.schema.as_ref().map_or_else(
                || format!("{owner_label}.{}", name.name),
                |_| relation_error_name,
            );
            return self.resolve_local_catalog_relation_step(
                &name.name,
                PragmaSchemaScope::Main,
                &owner_label,
                || owner_error_name,
                local_cte_depth,
                max_descendant_depth,
            );
        }
        let Some(schema_name) = name.schema.as_deref() else {
            let local_result = self.resolve_local_catalog_relation_step(
                &name.name,
                PragmaSchemaScope::Unqualified,
                "main",
                || relation_error_name.clone(),
                local_cte_depth,
                max_descendant_depth,
            );
            match local_result {
                Ok(outcome) => return Ok(outcome),
                Err(FrankenError::NoSuchTable { name: missing })
                    if missing == relation_error_name => {}
                Err(error) => return Err(error),
            }
            for attached_schema in self.attached_schema_names() {
                let active_views = self.active_views.clone();
                let column_view_state = Rc::clone(&self.column_view_state);
                let attached_result =
                    self.connection
                        .with_attached_connection(&attached_schema, |attached| {
                            let mut resolver = SelectRelationResolver::with_active_views(
                                attached,
                                active_views,
                                column_view_state,
                            );
                            resolver.validate_local_catalog_relation_iter(
                                &name.name,
                                PragmaSchemaScope::Main,
                                &attached_schema,
                                || relation_error_name.clone(),
                            )
                        });
                match attached_result {
                    Ok(()) => return Ok(RelPassOutcome::Done),
                    Err(FrankenError::NoSuchTable { name: missing })
                        if missing == relation_error_name => {}
                    Err(error) => return Err(error),
                }
            }
            return Err(FrankenError::NoSuchTable {
                name: relation_error_name,
            });
        };
        if schema_name.eq_ignore_ascii_case("main") {
            return self.resolve_local_catalog_relation_step(
                &name.name,
                PragmaSchemaScope::Main,
                "main",
                || relation_error_name,
                local_cte_depth,
                max_descendant_depth,
            );
        }
        if schema_name.eq_ignore_ascii_case("temp") {
            return self.resolve_local_catalog_relation_step(
                &name.name,
                PragmaSchemaScope::Temp,
                "main",
                || relation_error_name,
                local_cte_depth,
                max_descendant_depth,
            );
        }
        if self
            .connection
            .attached_schemas
            .borrow()
            .find(schema_name)
            .is_none()
        {
            return Err(FrankenError::NoSuchTable {
                name: relation_error_name,
            });
        }
        let active_views = self.active_views.clone();
        let column_view_state = Rc::clone(&self.column_view_state);
        self.connection
            .with_attached_connection(schema_name, |attached| {
                let mut resolver = SelectRelationResolver::with_active_views(
                    attached,
                    active_views,
                    column_view_state,
                );
                resolver.validate_local_catalog_relation_iter(
                    &name.name,
                    PragmaSchemaScope::Main,
                    schema_name,
                    || relation_error_name,
                )
            })?;
        Ok(RelPassOutcome::Done)
    }

    fn resolve_local_catalog_relation_step(
        &self,
        relation_name: &str,
        scope: PragmaSchemaScope,
        main_label: &str,
        relation_error_name: impl FnOnce() -> String,
        local_cte_depth: usize,
        max_descendant_depth: &mut usize,
    ) -> Result<RelPassOutcome> {
        if self.builtin_schema_relation_exists(relation_name, scope) {
            return Ok(RelPassOutcome::Done);
        }
        let resolved_scope = if scope == PragmaSchemaScope::Unqualified
            && (self.local_table_exists(relation_name, PragmaSchemaScope::Temp)
                || self
                    .connection
                    .view_index_for_scope(relation_name, PragmaSchemaScope::Temp)
                    .is_some())
        {
            PragmaSchemaScope::Temp
        } else if scope == PragmaSchemaScope::Unqualified {
            PragmaSchemaScope::Main
        } else {
            scope
        };
        let live_vtab = resolved_scope == PragmaSchemaScope::Main
            && self.connection.has_live_vtab_instance(relation_name);
        if live_vtab {
            self.refuse_unsafe_schema_vtab_instance(relation_name)?;
            return Ok(RelPassOutcome::Done);
        }
        if self.local_table_exists(relation_name, resolved_scope) {
            return Ok(RelPassOutcome::Done);
        }
        let view = self
            .connection
            .view_index_for_scope(relation_name, resolved_scope)
            .and_then(|index| self.connection.views.borrow().get(index).cloned());
        let Some(view) = view else {
            return Err(FrankenError::NoSuchTable {
                name: relation_error_name(),
            });
        };

        let view_key = format!(
            "{:p}:{resolved_scope:?}:{}",
            self.connection,
            relation_name.to_ascii_lowercase()
        );
        if self.active_views.contains(&view_key) {
            return Err(FrankenError::FunctionError(format!(
                "view {relation_name} is circularly defined"
            )));
        }

        let owner_label = if view.temporary {
            None
        } else {
            Some(
                self.persistent_owner_label
                    .clone()
                    .unwrap_or_else(|| main_label.to_owned()),
            )
        };
        let cache_key = format!("{view_key}:{}", owner_label.as_deref().unwrap_or(""));
        let current_cte_depth = self.column_view_state.borrow().relation_cte_depth;
        if let Some(&cached_subtree_depth) = self
            .column_view_state
            .borrow()
            .relation_validated_max_depth
            .get(&cache_key)
        {
            if self
                .active_views
                .len()
                .saturating_add(current_cte_depth)
                .saturating_add(cached_subtree_depth)
                > MAX_VIEW_NESTING_DEPTH
            {
                return Err(FrankenError::ViewNestingTooDeep {
                    max: MAX_VIEW_NESTING_DEPTH,
                });
            }
            *max_descendant_depth =
                (*max_descendant_depth).max(local_cte_depth.saturating_add(cached_subtree_depth));
            return Ok(RelPassOutcome::Done);
        }

        if self
            .active_views
            .len()
            .saturating_add(1)
            .saturating_add(current_cte_depth)
            > MAX_VIEW_NESTING_DEPTH
        {
            return Err(FrankenError::ViewNestingTooDeep {
                max: MAX_VIEW_NESTING_DEPTH,
            });
        }

        Ok(RelPassOutcome::NeedView(PendingRelView {
            view,
            view_key,
            cache_key,
            owner_label,
            entry_cte_depth: current_cte_depth,
        }))
    }
}

// ===========================================================================
// 2. SelectColumnReferenceResolver (iterative metadata warmer + validation)
// ===========================================================================

enum MetaTask<'s> {
    EnterSelect(&'s SelectStatement),
    RestoreCteScopes(usize),
    ComputeSelect(&'s SelectStatement),
    InspectCore(&'s SelectCore),
    InspectFrom(&'s FromClause),
    InspectSource(&'s TableOrSubquery),
    EnterCte {
        cte: &'s fsqlite_ast::Cte,
        scope_index: usize,
    },
    FinishCte {
        cte: &'s fsqlite_ast::Cte,
        hidden_scopes: Vec<&'s [fsqlite_ast::Cte]>,
    },
}

struct PendingMetaView {
    metadata_key: String,
    view: ViewDef,
    entry_cte_depth: usize,
}

// One value per pass, moved out at once; never stored in bulk.
#[allow(clippy::large_enum_variant)]
enum MetaPassOutcome {
    Done,
    NeedView(PendingMetaView),
}

struct MetaViewFrame {
    metadata_key: String,
    view_create_sql: Arc<str>,
    query: SelectStatement,
    entry_cte_depth: usize,
    max_descendant_depth: usize,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ColSelectMode {
    Full,
    LayoutOnly,
    BeforeOrder,
}

enum ColValTask<'s> {
    Select {
        select: &'s SelectStatement,
        mode: ColSelectMode,
    },
    LayoutCore(&'s SelectCore),
    RestoreCteScopes(usize),
    PopNamedWindows,
    PopOuterScope,
    RestoreSavedOuterScopes(Vec<SelectColumnReferenceScope>),
    SimpleAfterLimit {
        select: &'s SelectStatement,
        scope: Rc<SelectColumnReferenceScope>,
        before_order_only: bool,
    },
    SimpleOrderAndAfter {
        select: &'s SelectStatement,
        scope: Rc<SelectColumnReferenceScope>,
    },
    SimpleAfterOrder {
        select: &'s SelectStatement,
        scope: Rc<SelectColumnReferenceScope>,
    },
    CompoundAfterLimit {
        prepared_cores: Vec<(&'s SelectCore, Rc<SelectColumnReferenceScope>)>,
    },
    CoreBeforeOrder {
        core: &'s SelectCore,
        scope: Rc<SelectColumnReferenceScope>,
    },
    CoreAfterOrder {
        core: &'s SelectCore,
        scope: Rc<SelectColumnReferenceScope>,
    },
    FromSources(&'s FromClause),
    /// bd-9v41v: a parenthesized join after the first item of its FROM list.
    /// One of several items is an SF_NestedFrom subquery in stock's parser (a
    /// leading one is flattened into the list, and one of a single item is
    /// that item). Like any FROM subquery it is resolved before the enclosing
    /// query's own terms: its sources, then its ON terms and table-function
    /// arguments against its own items only. A column an enclosing sibling
    /// also has is not ambiguous there, and one only a sibling has is missing.
    NestedFrom(&'s FromClause),
    NestedFromTerms(&'s FromClause),
    SourceRelation(&'s TableOrSubquery),
    JoinOn {
        from: &'s FromClause,
        scope: Rc<SelectColumnReferenceScope>,
    },
    TableFuncArgs {
        from: &'s FromClause,
        scope: Rc<SelectColumnReferenceScope>,
    },
    SourceTableFuncArgs {
        source: &'s TableOrSubquery,
        scope: Rc<SelectColumnReferenceScope>,
    },
    FinishCte {
        cte_key: *const fsqlite_ast::Cte,
        validation_key: SelectCteValidationKey,
        hidden_scopes: Vec<&'s [fsqlite_ast::Cte]>,
    },
    ValidateExprTop {
        expr: &'s Expr,
        scope: Rc<SelectColumnReferenceScope>,
        alias_use: SelectOutputAliasUse,
    },
    FlushDeferredFnErr,
    RestoreDeferredFnErr {
        saved: Option<(FrankenError, Option<u32>)>,
        saved_seq: u64,
    },
    ValidateExprWalk {
        expr: &'s Expr,
        scope: Rc<SelectColumnReferenceScope>,
        alias_use: SelectOutputAliasUse,
    },
    CheckNotRowValue(&'s Expr),
    CheckHavingAllowed {
        columns: &'s [ResultColumn],
        group_by: &'s [Expr],
    },
    CheckInLhsDeferred {
        seq_before: u64,
        set: &'s InSet,
        scope: Rc<SelectColumnReferenceScope>,
        alias_use: SelectOutputAliasUse,
    },
    PushNestedSelect {
        select: &'s SelectStatement,
        scope: Rc<SelectColumnReferenceScope>,
        alias_use: SelectOutputAliasUse,
    },
    FunctionCallAfterFirstArg {
        name: &'s str,
        args: &'s FunctionArgs,
        distinct: bool,
        order_by: &'s [OrderingTerm],
        filter: Option<&'s Expr>,
        over: Option<&'s WindowSpec>,
        span: Span,
        scope: Rc<SelectColumnReferenceScope>,
        alias_use: SelectOutputAliasUse,
        seq_before: u64,
        first_arg_validated: bool,
        resolved_aggregate_or_window: bool,
    },
    /// The rest of LIKE, GLOB, MATCH or REGEXP, which SQLite resolves as a
    /// call whose first argument is the pattern.
    PatternOperatorAfterPattern {
        op: LikeOp,
        expr: &'s Expr,
        escape: Option<&'s Expr>,
        scope: Rc<SelectColumnReferenceScope>,
        alias_use: SelectOutputAliasUse,
        seq_before: u64,
    },
    ValidateOverWindow {
        window: &'s WindowSpec,
        scope: Rc<SelectColumnReferenceScope>,
    },
    DmlExprSubqueries(&'s Expr),
}

struct PendingColValView {
    view_key: String,
    view: ViewDef,
    entry_cte_depth: usize,
}

// One value per pass, moved out at once; never stored in bulk.
#[allow(clippy::large_enum_variant)]
enum ColValPassOutcome {
    Done,
    NeedView(PendingColValView),
}

struct ColValViewFrame {
    view_key: String,
    /// The view is persistent, so its body is schema SQL (bd-4xgk8).
    schema_sql: bool,
    view_create_sql: Arc<str>,
    query: SelectStatement,
    entry_cte_depth: usize,
    max_descendant_depth: usize,
}

impl<'select> SelectColumnReferenceResolver<'_, 'select> {
    pub(super) fn validate_select_iter(&mut self, select: &'select SelectStatement) -> Result<()> {
        self.run_col_val_with_view_trampoline(|| {
            vec![ColValTask::Select {
                select,
                mode: ColSelectMode::Full,
            }]
        })
    }

    pub(super) fn validate_select_layout_iter(
        &mut self,
        select: &'select SelectStatement,
    ) -> Result<()> {
        self.run_col_val_with_view_trampoline(|| {
            vec![ColValTask::Select {
                select,
                mode: ColSelectMode::LayoutOnly,
            }]
        })
    }

    pub(super) fn validate_select_before_order_iter(
        &mut self,
        select: &'select SelectStatement,
    ) -> Result<()> {
        if !select.body.compounds.is_empty() {
            return Ok(());
        }
        self.run_col_val_with_view_trampoline(|| {
            vec![ColValTask::Select {
                select,
                mode: ColSelectMode::BeforeOrder,
            }]
        })
    }

    pub(super) fn validate_dml_expr_subqueries_iter(&mut self, expr: &'select Expr) -> Result<()> {
        self.run_col_val_with_view_trampoline(|| vec![ColValTask::DmlExprSubqueries(expr)])
    }

    pub(super) fn validate_from_sources_iter(&mut self, from: &'select FromClause) -> Result<()> {
        self.run_col_val_with_view_trampoline(|| vec![ColValTask::FromSources(from)])
    }

    pub(super) fn validate_expr_iter(
        &mut self,
        expr: &'select Expr,
        scope: &SelectColumnReferenceScope,
        alias_use: SelectOutputAliasUse,
    ) -> Result<()> {
        let rc_scope = Rc::new(scope.clone());
        self.run_col_val_with_view_trampoline(|| {
            vec![ColValTask::ValidateExprTop {
                expr,
                scope: Rc::clone(&rc_scope),
                alias_use,
            }]
        })
    }

    pub(super) fn metadata_source_column_names_iter(
        &mut self,
        source: &'select TableOrSubquery,
    ) -> Result<SelectSourceColumnMetadata> {
        self.warm_meta_with_view_trampoline(|| vec![MetaTask::InspectSource(source)])?;
        self.metadata_source_column_names_cached(source)
    }

    pub(super) fn metadata_stored_view_column_names_iter(
        &self,
        index: usize,
    ) -> Result<SelectResultColumnMetadata> {
        let view = self
            .connection
            .views
            .borrow()
            .get(index)
            .cloned()
            .ok_or_else(|| FrankenError::Internal("view metadata index is stale".to_owned()))?;
        if !view.columns.is_empty() {
            let names = Connection::deduplicate_relation_column_names(view.columns);
            return Ok(SelectResultColumnMetadata {
                approximate_names: vec![false; names.len()],
                generated_suffix_upper_bounds: vec![None; names.len()],
                names,
                width_is_exact: true,
            });
        }
        let metadata_key = format!("{:p}:{index}", self.connection);
        {
            let state = self.view_state.borrow();
            if let Some(metadata) = state.view_column_metadata.get(&metadata_key) {
                if let Some(&cached_depth) = state.metadata_view_max_depth.get(&metadata_key)
                    && state.metadata_nesting().saturating_add(cached_depth)
                        > MAX_VIEW_NESTING_DEPTH
                {
                    return Err(FrankenError::ViewNestingTooDeep {
                        max: MAX_VIEW_NESTING_DEPTH,
                    });
                }
                return Ok(metadata.clone());
            }
            if state.metadata_active.contains(&metadata_key) {
                return Err(FrankenError::FunctionError(format!(
                    "view {} is circularly defined",
                    view.name
                )));
            }
            if state.metadata_nesting().saturating_add(1) > MAX_VIEW_NESTING_DEPTH {
                return Err(FrankenError::ViewNestingTooDeep {
                    max: MAX_VIEW_NESTING_DEPTH,
                });
            }
        }
        let entry_cte_depth = self.view_state.borrow().metadata_cte_depth;
        self.drain_pending_meta_view(PendingMetaView {
            metadata_key: metadata_key.clone(),
            view,
            entry_cte_depth,
        })?;
        self.view_state
            .borrow()
            .view_column_metadata
            .get(&metadata_key)
            .cloned()
            .ok_or_else(|| FrankenError::Internal("view metadata failed to populate".to_owned()))
    }

    pub(super) fn warm_meta_for_core_iter(&mut self, core: &'select SelectCore) -> Result<()> {
        if let SelectCore::Select {
            from: Some(from), ..
        } = core
        {
            self.warm_meta_with_view_trampoline(|| vec![MetaTask::InspectFrom(from)])?;
        }
        Ok(())
    }

    fn warm_meta_with_view_trampoline(
        &mut self,
        mut build_root_tasks: impl FnMut() -> Vec<MetaTask<'select>>,
    ) -> Result<()> {
        let saved_cte_scopes = self.cte_scopes.clone();
        let saved_active_ctes = self.metadata_active_ctes.clone();
        loop {
            self.cte_scopes.clone_from(&saved_cte_scopes);
            self.metadata_active_ctes.clone_from(&saved_active_ctes);
            let tasks = build_root_tasks();
            let mut dummy_desc = 0_usize;
            let outcome = self.run_meta_tasks_single_pass(tasks, &mut dummy_desc);
            self.cte_scopes.clone_from(&saved_cte_scopes);
            self.metadata_active_ctes.clone_from(&saved_active_ctes);
            match outcome? {
                MetaPassOutcome::Done => return Ok(()),
                MetaPassOutcome::NeedView(pending) => {
                    self.drain_pending_meta_view(pending)?;
                }
            }
        }
    }

    fn drain_pending_meta_view(&self, initial: PendingMetaView) -> Result<()> {
        let connection = self.connection;
        let saved_cte_depth = self.view_state.borrow().metadata_cte_depth;
        let _cte_guard = MetadataCteDepthGuard {
            state: Rc::clone(&self.view_state),
            saved_depth: saved_cte_depth,
        };

        let make_frame = |pending: PendingMetaView| -> MetaViewFrame {
            let mut query = pending.view.query;
            if !pending.view.temporary {
                qualify_persistent_view_relations(&mut query);
            }
            connection.resolve_view_query_dqs(
                &pending.view.dqs_quoted_spans,
                &pending.view.create_sql,
                &mut query,
                Some(Rc::clone(&self.view_state)),
            );
            MetaViewFrame {
                metadata_key: pending.metadata_key,
                view_create_sql: Arc::clone(&pending.view.create_sql),
                query,
                entry_cte_depth: pending.entry_cte_depth,
                max_descendant_depth: 0,
            }
        };

        let mut resolved_view_names = WarmedResultColumnNames::new(connection);
        let mut frames: Vec<MetaViewFrame> = Vec::new();
        self.view_state
            .borrow_mut()
            .metadata_active
            .insert(initial.metadata_key.clone());
        frames.push(make_frame(initial));

        let result: Result<()> = (|| {
            let mut steps = 0_usize;
            while let Some(top) = frames.last_mut() {
                connection.checkpoint_bounded_work(&mut steps)?;
                self.view_state.borrow_mut().metadata_cte_depth = top.entry_cte_depth;
                let outcome = {
                    let _view_sql = connection.enter_source_sql(Arc::clone(&top.view_create_sql));
                    let mut child = SelectColumnReferenceResolver::with_view_state(
                        connection,
                        Rc::clone(&self.view_state),
                    );
                    top.max_descendant_depth = 0;
                    child.run_meta_tasks_single_pass(
                        vec![MetaTask::EnterSelect(&top.query)],
                        &mut top.max_descendant_depth,
                    )
                };
                match outcome? {
                    MetaPassOutcome::NeedView(next) => {
                        self.view_state
                            .borrow_mut()
                            .metadata_active
                            .insert(next.metadata_key.clone());
                        frames.push(make_frame(next));
                    }
                    MetaPassOutcome::Done => {
                        let finished = frames.pop().expect("meta frame present");
                        let metadata = {
                            let _view_sql =
                                connection.enter_source_sql(Arc::clone(&finished.view_create_sql));
                            let mut child = SelectColumnReferenceResolver::with_view_state(
                                connection,
                                Rc::clone(&self.view_state),
                            );
                            // Re-populate child's local select/cte caches quickly (all views are cached).
                            let mut ignored = 0_usize;
                            match child.run_meta_tasks_single_pass(
                                vec![MetaTask::EnterSelect(&finished.query)],
                                &mut ignored,
                            )? {
                                MetaPassOutcome::Done => {}
                                MetaPassOutcome::NeedView(_) => {
                                    return Err(FrankenError::Internal(
                                        "unexpected uncached view during metadata commit"
                                            .to_owned(),
                                    ));
                                }
                            }
                            let mut metadata =
                                child.compute_select_column_names_cached(&finished.query)?;
                            // A view names its columns after resolving its
                            // body, so a bare column binds by its declared
                            // name and a rowid alias by the table's INTEGER
                            // PRIMARY KEY column: `CREATE VIEW w AS SELECT
                            // rowid FROM t(id INTEGER PRIMARY KEY)` has a
                            // column `id` and no `rowid` (bd-g2cjb). The names
                            // above keep the written spelling, as a FROM
                            // subquery's do.
                            connection.resolve_view_body_result_names(
                                &finished.query,
                                &mut metadata.names,
                                &mut resolved_view_names,
                            );
                            metadata
                        };
                        let mut state = self.view_state.borrow_mut();
                        state.metadata_active.remove(&finished.metadata_key);
                        let subtree_depth = 1_usize.saturating_add(finished.max_descendant_depth);
                        state
                            .metadata_view_max_depth
                            .insert(finished.metadata_key.clone(), subtree_depth);
                        state
                            .view_column_metadata
                            .insert(finished.metadata_key, metadata);
                    }
                }
            }
            Ok(())
        })();

        let mut state = self.view_state.borrow_mut();
        for leftover in frames {
            state.metadata_active.remove(&leftover.metadata_key);
        }
        result
    }

    #[allow(clippy::too_many_lines)]
    fn run_meta_tasks_single_pass(
        &mut self,
        mut stack: Vec<MetaTask<'select>>,
        max_descendant_depth: &mut usize,
    ) -> Result<MetaPassOutcome> {
        let entry_cte_depth = self.view_state.borrow().metadata_cte_depth;
        let _cte_guard = MetadataCteDepthGuard {
            state: Rc::clone(&self.view_state),
            saved_depth: entry_cte_depth,
        };
        let mut local_cte_depth = 0_usize;
        let mut steps = 0_usize;

        while let Some(task) = stack.pop() {
            self.connection.checkpoint_bounded_work(&mut steps)?;
            match task {
                MetaTask::RestoreCteScopes(depth) => {
                    self.cte_scopes.truncate(depth);
                }
                MetaTask::EnterSelect(select) => {
                    let key = std::ptr::from_ref(select);
                    if self.metadata_select_columns.contains_key(&key) {
                        continue;
                    }
                    let cte_depth = self.cte_scopes.len();
                    if let Some(with) = &select.with {
                        stack.push(MetaTask::RestoreCteScopes(cte_depth));
                        self.cte_scopes.push(&with.ctes);
                    }
                    stack.push(MetaTask::ComputeSelect(select));
                    // Original walks `compounds.iter().rev()` then `select.body.select`.
                    // LIFO push `select.body.select` first, then `compounds` in forward order.
                    stack.push(MetaTask::InspectCore(&select.body.select));
                    for (_, core) in &select.body.compounds {
                        stack.push(MetaTask::InspectCore(core));
                    }
                }
                MetaTask::ComputeSelect(select) => {
                    let key = std::ptr::from_ref(select);
                    if self.metadata_select_columns.contains_key(&key) {
                        continue;
                    }
                    let metadata = self.compute_select_column_names_cached(select)?;
                    self.metadata_select_columns.insert(key, metadata);
                }
                MetaTask::InspectCore(core) => {
                    if let SelectCore::Select {
                        from: Some(from), ..
                    } = core
                    {
                        stack.push(MetaTask::InspectFrom(from));
                    }
                }
                MetaTask::InspectFrom(from) => {
                    for join in from.joins.iter().rev() {
                        stack.push(MetaTask::InspectSource(&join.table));
                    }
                    stack.push(MetaTask::InspectSource(&from.source));
                }
                MetaTask::InspectSource(source) => match source {
                    TableOrSubquery::Table { name, .. } => {
                        if let Some((scope_index, cte)) = self.visible_cte(name) {
                            stack.push(MetaTask::EnterCte { cte, scope_index });
                        } else if let MetaPassOutcome::NeedView(pending) =
                            self.inspect_meta_view_name(name, local_cte_depth, max_descendant_depth)?
                        {
                            return Ok(MetaPassOutcome::NeedView(pending));
                        }
                    }
                    TableOrSubquery::Subquery { query, .. } => {
                        stack.push(MetaTask::EnterSelect(query));
                    }
                    TableOrSubquery::ParenJoin(from) => {
                        stack.push(MetaTask::InspectFrom(from));
                    }
                    TableOrSubquery::TableFunction { .. } => {}
                },
                MetaTask::EnterCte { cte, scope_index } => {
                    let key = std::ptr::from_ref(cte);
                    if self.metadata_cte_columns.contains_key(&key)
                        || self.metadata_active_ctes.contains(&key)
                    {
                        continue;
                    }
                    {
                        let mut state = self.view_state.borrow_mut();
                        state.metadata_cte_depth += 1;
                        if state.metadata_nesting() > MAX_VIEW_NESTING_DEPTH {
                            state.metadata_cte_depth -= 1;
                            return Err(FrankenError::ViewNestingTooDeep {
                                max: MAX_VIEW_NESTING_DEPTH,
                            });
                        }
                    }
                    local_cte_depth += 1;
                    *max_descendant_depth = (*max_descendant_depth).max(local_cte_depth);
                    self.metadata_active_ctes.insert(key);
                    let hidden_scopes = self.cte_scopes.split_off(scope_index + 1);
                    stack.push(MetaTask::FinishCte { cte, hidden_scopes });
                    stack.push(MetaTask::EnterSelect(&cte.query));
                }
                MetaTask::FinishCte { cte, hidden_scopes } => {
                    let key = std::ptr::from_ref(cte);
                    let query_key = std::ptr::from_ref(&cte.query);
                    let mut metadata = self
                        .metadata_select_columns
                        .get(&query_key)
                        .cloned()
                        .map_or_else(|| self.compute_select_column_names_cached(&cte.query), Ok)?;
                    self.cte_scopes.extend(hidden_scopes);
                    self.metadata_active_ctes.remove(&key);
                    local_cte_depth = local_cte_depth.saturating_sub(1);
                    let mut state = self.view_state.borrow_mut();
                    state.metadata_cte_depth = state.metadata_cte_depth.saturating_sub(1);
                    drop(state);

                    let mut names = metadata.names;
                    if !cte.columns.is_empty()
                        && metadata.width_is_exact
                        && names.len() != cte.columns.len()
                    {
                        return Err(FrankenError::FunctionError(format!(
                            "table {} has {} values for {} columns",
                            cte.name,
                            names.len(),
                            cte.columns.len()
                        )));
                    }
                    if !cte.columns.is_empty() {
                        names = Connection::deduplicate_relation_column_names(cte.columns.clone());
                        metadata.approximate_names = vec![false; names.len()];
                        metadata.generated_suffix_upper_bounds = vec![None; names.len()];
                        metadata.width_is_exact = true;
                    }
                    if names.is_empty() {
                        names.push("_c0".to_owned());
                        metadata.approximate_names = vec![true];
                        metadata.generated_suffix_upper_bounds = vec![None];
                        metadata.width_is_exact = false;
                    }
                    metadata.approximate_names.resize(names.len(), true);
                    metadata.approximate_names.truncate(names.len());
                    if !metadata.width_is_exact {
                        metadata.approximate_names.fill(true);
                    }
                    normalize_uncertain_sqlite_result_column_names(
                        &mut names,
                        &mut metadata.approximate_names,
                        &mut metadata.generated_suffix_upper_bounds,
                    );
                    metadata.names = names;
                    self.metadata_cte_columns.insert(key, metadata);
                }
            }
        }
        Ok(MetaPassOutcome::Done)
    }

    fn inspect_meta_view_name(
        &self,
        name: &QualifiedName,
        local_cte_depth: usize,
        max_descendant_depth: &mut usize,
    ) -> Result<MetaPassOutcome> {
        let local_view_index = match name.schema.as_deref() {
            None => {
                if self
                    .connection
                    .table_exists_for_scope(&name.name, PragmaSchemaScope::Temp)
                {
                    None
                } else if let Some(idx) = self
                    .connection
                    .view_index_for_scope(&name.name, PragmaSchemaScope::Temp)
                {
                    Some(idx)
                } else if self
                    .connection
                    .table_exists_for_scope(&name.name, PragmaSchemaScope::Main)
                    || self.connection.has_live_vtab_instance(&name.name)
                {
                    None
                } else {
                    self.connection
                        .view_index_for_scope(&name.name, PragmaSchemaScope::Main)
                }
            }
            Some(schema) if schema.eq_ignore_ascii_case("main") => self
                .connection
                .view_index_for_scope(&name.name, PragmaSchemaScope::Main),
            Some(schema) if schema.eq_ignore_ascii_case("temp") => self
                .connection
                .view_index_for_scope(&name.name, PragmaSchemaScope::Temp),
            Some(schema) if is_builtin_schema(schema) => None,
            Some(schema) => {
                let view_state = Rc::clone(&self.view_state);
                self.connection
                    .with_attached_connection(schema, |attached| {
                        let Some(index) =
                            attached.view_index_for_scope(&name.name, PragmaSchemaScope::Main)
                        else {
                            return Ok(());
                        };
                        let _ = SelectColumnReferenceResolver::with_view_state(attached, view_state)
                            .metadata_stored_view_column_names_iter(index)?;
                        Ok(())
                    })?;
                return Ok(MetaPassOutcome::Done);
            }
        };

        let Some(index) = local_view_index else {
            return Ok(MetaPassOutcome::Done);
        };
        let Some(view) = self.connection.views.borrow().get(index).cloned() else {
            return Err(FrankenError::Internal(
                "view metadata index is stale".to_owned(),
            ));
        };
        if !view.columns.is_empty() {
            return Ok(MetaPassOutcome::Done);
        }
        let metadata_key = format!("{:p}:{index}", self.connection);
        let state = self.view_state.borrow();
        if state.view_column_metadata.contains_key(&metadata_key) {
            if let Some(&cached_depth) = state.metadata_view_max_depth.get(&metadata_key) {
                if state.metadata_nesting().saturating_add(cached_depth) > MAX_VIEW_NESTING_DEPTH {
                    return Err(FrankenError::ViewNestingTooDeep {
                        max: MAX_VIEW_NESTING_DEPTH,
                    });
                }
                *max_descendant_depth =
                    (*max_descendant_depth).max(local_cte_depth.saturating_add(cached_depth));
            }
            return Ok(MetaPassOutcome::Done);
        }
        if state.metadata_active.contains(&metadata_key) {
            return Err(FrankenError::FunctionError(format!(
                "view {} is circularly defined",
                view.name
            )));
        }
        if state.metadata_nesting().saturating_add(1) > MAX_VIEW_NESTING_DEPTH {
            return Err(FrankenError::ViewNestingTooDeep {
                max: MAX_VIEW_NESTING_DEPTH,
            });
        }
        let entry_cte_depth = state.metadata_cte_depth;
        drop(state);
        Ok(MetaPassOutcome::NeedView(PendingMetaView {
            metadata_key,
            view,
            entry_cte_depth,
        }))
    }

    fn compute_select_column_names_cached(
        &mut self,
        select: &'select SelectStatement,
    ) -> Result<SelectResultColumnMetadata> {
        let key = std::ptr::from_ref(select);
        if let Some(metadata) = self.metadata_select_columns.get(&key) {
            return Ok(metadata.clone());
        }
        let cte_scope_depth = self.cte_scopes.len();
        if let Some(with) = &select.with {
            self.cte_scopes.push(&with.ctes);
        }
        let metadata_result: Result<SelectResultColumnMetadata> = (|| {
            for (_, core) in select.body.compounds.iter().rev() {
                self.metadata_select_core_column_names(core)?;
            }
            let mut metadata = self.metadata_select_core_column_names(&select.body.select)?;
            for (index, name) in metadata.names.iter_mut().enumerate() {
                if is_sqlite_true_or_false_name(name) {
                    *name = format!("column{}", index + 1);
                }
            }
            Ok(metadata)
        })();
        self.cte_scopes.truncate(cte_scope_depth);
        if let Ok(metadata) = &metadata_result {
            self.metadata_select_columns.insert(key, metadata.clone());
        }
        metadata_result
    }

    fn metadata_source_column_names_cached(
        &mut self,
        source: &'select TableOrSubquery,
    ) -> Result<SelectSourceColumnMetadata> {
        match source {
            TableOrSubquery::Table { name, .. } => {
                if let Some((scope_index, cte)) = self.visible_cte(name) {
                    let key = std::ptr::from_ref(cte);
                    let metadata = if let Some(cached) = self.metadata_cte_columns.get(&key) {
                        cached.clone()
                    } else if !cte.columns.is_empty() {
                        let names = Connection::deduplicate_relation_column_names(cte.columns.clone());
                        SelectResultColumnMetadata {
                            approximate_names: vec![false; names.len()],
                            generated_suffix_upper_bounds: vec![None; names.len()],
                            names,
                            width_is_exact: true,
                        }
                    } else if self.metadata_active_ctes.contains(&key) {
                        let inferred = infer_select_column_names(&cte.query);
                        let width = inferred.len().max(1);
                        SelectResultColumnMetadata {
                            names: if inferred.is_empty() {
                                vec!["_c0".to_owned()]
                            } else {
                                inferred
                            },
                            approximate_names: vec![true; width],
                            generated_suffix_upper_bounds: vec![None; width],
                            width_is_exact: false,
                        }
                    } else {
                        self.warm_meta_with_view_trampoline(|| {
                            vec![MetaTask::EnterCte { cte, scope_index }]
                        })?;
                        self.metadata_cte_columns
                            .get(&key)
                            .cloned()
                            .unwrap_or_else(|| SelectResultColumnMetadata {
                                names: vec!["_c0".to_owned()],
                                approximate_names: vec![true],
                                generated_suffix_upper_bounds: vec![None],
                                width_is_exact: false,
                            })
                    };
                    return Ok(SelectSourceColumnMetadata {
                        names: metadata.names,
                        hidden_columns: HashSet::new(),
                        hidden_rowid: None,
                        is_live_fts5: false,
                        approximate_names: metadata.approximate_names,
                        generated_suffix_upper_bounds: metadata.generated_suffix_upper_bounds,
                        width_is_exact: metadata.width_is_exact,
                    });
                }
                if name.schema.is_none()
                    && !self.local_unqualified_relation_exists_for_metadata(&name.name)
                    && let Some(metadata) =
                        self.metadata_unqualified_attached_table_source(source, &name.name)?
                {
                    return Ok(metadata);
                }
                if let Some(metadata) = self.metadata_table_view_column_names(name)? {
                    return Ok(SelectSourceColumnMetadata {
                        names: metadata.names,
                        hidden_columns: HashSet::new(),
                        hidden_rowid: None,
                        is_live_fts5: false,
                        approximate_names: metadata.approximate_names,
                        generated_suffix_upper_bounds: metadata.generated_suffix_upper_bounds,
                        width_is_exact: metadata.width_is_exact,
                    });
                }
                let names = self.connection.table_or_subquery_result_column_names(
                    source,
                    &[],
                    &mut Vec::new(),
                );
                Ok(SelectSourceColumnMetadata {
                    hidden_columns: HashSet::new(),
                    hidden_rowid: self
                        .connection
                        .hidden_rowid_projection_for_source(source, &names),
                    is_live_fts5: self.table_source_is_live_fts5(name)?,
                    approximate_names: vec![false; names.len()],
                    generated_suffix_upper_bounds: vec![None; names.len()],
                    width_is_exact: true,
                    names,
                })
            }
            TableOrSubquery::Subquery { query, .. } => {
                let metadata = self.compute_select_column_names_cached(query)?;
                Ok(SelectSourceColumnMetadata {
                    names: metadata.names,
                    hidden_columns: HashSet::new(),
                    hidden_rowid: None,
                    is_live_fts5: false,
                    approximate_names: metadata.approximate_names,
                    generated_suffix_upper_bounds: metadata.generated_suffix_upper_bounds,
                    width_is_exact: metadata.width_is_exact,
                })
            }
            TableOrSubquery::TableFunction { .. } => {
                let (names, hidden_columns) = self
                    .connection
                    .source_column_names_and_hidden_for_join_layout(source, &[]);
                Ok(SelectSourceColumnMetadata {
                    hidden_columns,
                    hidden_rowid: self
                        .connection
                        .hidden_rowid_projection_for_source(source, &names),
                    is_live_fts5: false,
                    approximate_names: vec![false; names.len()],
                    generated_suffix_upper_bounds: vec![None; names.len()],
                    width_is_exact: true,
                    names,
                })
            }
            TableOrSubquery::ParenJoin(from) => {
                let metadata = self.metadata_from_column_names(from)?;
                Ok(SelectSourceColumnMetadata {
                    names: metadata.names,
                    hidden_columns: HashSet::new(),
                    hidden_rowid: None,
                    is_live_fts5: false,
                    approximate_names: metadata.approximate_names,
                    generated_suffix_upper_bounds: metadata.generated_suffix_upper_bounds,
                    width_is_exact: metadata.width_is_exact,
                })
            }
        }
    }

    fn run_col_val_with_view_trampoline(
        &mut self,
        mut build_root_tasks: impl FnMut() -> Vec<ColValTask<'select>>,
    ) -> Result<()> {
        let initial_outer_len = self.outer_scopes.len();
        let saved_cte_scopes = self.cte_scopes.clone();
        let initial_win_len = self.named_window_scopes.len();
        let saved_active_ctes = self.active_ctes.clone();
        loop {
            self.outer_scopes.truncate(initial_outer_len);
            self.cte_scopes.clone_from(&saved_cte_scopes);
            self.named_window_scopes.truncate(initial_win_len);
            self.active_ctes.clone_from(&saved_active_ctes);
            self.deferred_function_error = None;
            let tasks = build_root_tasks();
            let mut dummy_desc = 0_usize;
            let outcome = self.run_col_val_tasks_single_pass(tasks, &mut dummy_desc);
            self.outer_scopes.truncate(initial_outer_len);
            self.cte_scopes.clone_from(&saved_cte_scopes);
            self.named_window_scopes.truncate(initial_win_len);
            self.active_ctes.clone_from(&saved_active_ctes);
            match outcome {
                Ok(ColValPassOutcome::Done) => return Ok(()),
                Ok(ColValPassOutcome::NeedView(pending)) => {
                    self.drain_pending_col_val_view(pending)?;
                }
                Err(err) => {
                    self.deferred_function_error = None;
                    return Err(err);
                }
            }
        }
    }

    fn drain_pending_col_val_view(&self, initial: PendingColValView) -> Result<()> {
        let connection = self.connection;
        let saved_cte_depth = self.view_state.borrow().cte_depth;
        let _cte_guard = ColumnCteDepthGuard {
            state: Rc::clone(&self.view_state),
            saved_depth: saved_cte_depth,
        };

        let make_frame = |pending: PendingColValView| -> ColValViewFrame {
            let mut query = pending.view.query;
            if !pending.view.temporary {
                qualify_persistent_view_relations(&mut query);
            }
            connection.resolve_view_query_dqs(
                &pending.view.dqs_quoted_spans,
                &pending.view.create_sql,
                &mut query,
                Some(Rc::clone(&self.view_state)),
            );
            ColValViewFrame {
                view_key: pending.view_key,
                schema_sql: !pending.view.temporary,
                view_create_sql: Arc::clone(&pending.view.create_sql),
                query,
                entry_cte_depth: pending.entry_cte_depth,
                max_descendant_depth: 0,
            }
        };

        let mut frames: Vec<ColValViewFrame> = Vec::new();
        self.view_state
            .borrow_mut()
            .active
            .insert(initial.view_key.clone());
        frames.push(make_frame(initial));

        let result: Result<()> = (|| {
            let mut steps = 0_usize;
            while let Some(top) = frames.last_mut() {
                connection.checkpoint_bounded_work(&mut steps)?;
                self.view_state.borrow_mut().cte_depth = top.entry_cte_depth;
                let outcome = {
                    let _view_sql = connection.enter_source_sql(Arc::clone(&top.view_create_sql));
                    connection.with_fallback_function_registry(|| {
                        let mut child = SelectColumnReferenceResolver::with_view_state(
                            connection,
                            Rc::clone(&self.view_state),
                        )
                        .schema_sql(top.schema_sql);
                        top.max_descendant_depth = 0;
                        child.run_col_val_tasks_single_pass(
                            vec![ColValTask::Select {
                                select: &top.query,
                                mode: ColSelectMode::Full,
                            }],
                            &mut top.max_descendant_depth,
                        )
                    })
                };
                match outcome? {
                    ColValPassOutcome::NeedView(next) => {
                        self.view_state
                            .borrow_mut()
                            .active
                            .insert(next.view_key.clone());
                        frames.push(make_frame(next));
                    }
                    ColValPassOutcome::Done => {
                        let finished = frames.pop().expect("col val frame present");
                        let mut state = self.view_state.borrow_mut();
                        state.active.remove(&finished.view_key);
                        let subtree_depth = 1_usize.saturating_add(finished.max_descendant_depth);
                        state
                            .validated_max_depth
                            .insert(finished.view_key.clone(), subtree_depth);
                        state.validated.insert(finished.view_key);
                    }
                }
            }
            Ok(())
        })();

        let mut state = self.view_state.borrow_mut();
        for leftover in frames {
            state.active.remove(&leftover.view_key);
        }
        result
    }

    #[allow(clippy::too_many_lines)]
    fn run_col_val_tasks_single_pass(
        &mut self,
        mut stack: Vec<ColValTask<'select>>,
        max_descendant_depth: &mut usize,
    ) -> Result<ColValPassOutcome> {
        let entry_cte_depth = self.view_state.borrow().cte_depth;
        let _cte_guard = ColumnCteDepthGuard {
            state: Rc::clone(&self.view_state),
            saved_depth: entry_cte_depth,
        };
        let mut local_cte_depth = 0_usize;
        let mut steps = 0_usize;

        while let Some(task) = stack.pop() {
            self.connection.checkpoint_bounded_work(&mut steps)?;
            match task {
                ColValTask::RestoreCteScopes(depth) => {
                    self.cte_scopes.truncate(depth);
                }
                ColValTask::PopNamedWindows => {
                    self.named_window_scopes.pop();
                }
                ColValTask::PopOuterScope => {
                    self.outer_scopes.pop();
                }
                ColValTask::RestoreSavedOuterScopes(saved) => {
                    self.outer_scopes = saved;
                }
                ColValTask::FlushDeferredFnErr => {
                    self.flush_deferred_function_error()?;
                }
                ColValTask::RestoreDeferredFnErr { saved, saved_seq } => {
                    self.deferred_function_error = saved;
                    self.deferred_function_error_seq = saved_seq;
                }
                ColValTask::CheckNotRowValue(expr) => {
                    if matches!(expr, Expr::RowValue(_, _)) {
                        return Err(FrankenError::FunctionError(
                            "row value misused".to_owned(),
                        ));
                    }
                }
                ColValTask::CheckHavingAllowed { columns, group_by } => {
                    if group_by.is_empty()
                        && !columns.iter().any(|column| {
                            matches!(column, ResultColumn::Expr { expr, .. }
                                if self.connection.expr_contains_aggregate_with_registry(expr))
                        })
                    {
                        return Err(FrankenError::FunctionError(
                            "HAVING clause on a non-aggregate query".to_owned(),
                        ));
                    }
                }
                ColValTask::FinishCte {
                    cte_key,
                    validation_key,
                    hidden_scopes,
                } => {
                    self.cte_scopes.extend(hidden_scopes);
                    self.active_ctes.remove(&cte_key);
                    local_cte_depth = local_cte_depth.saturating_sub(1);
                    let mut state = self.view_state.borrow_mut();
                    state.cte_depth = state.cte_depth.saturating_sub(1);
                    drop(state);
                    self.validated_ctes.insert(validation_key);
                }
                ColValTask::Select { select, mode } => {
                    let cte_scope_depth = self.cte_scopes.len();
                    if let Some(with) = &select.with {
                        stack.push(ColValTask::RestoreCteScopes(cte_scope_depth));
                        self.cte_scopes.push(&with.ctes);
                    }
                    match mode {
                        ColSelectMode::LayoutOnly => {
                            // Original iterates `(0..=compounds.len()).rev()`, interleaving
                            // `prepare_core_scope` and `validate_from_sources` per core.
                            for index in 0..=select.body.compounds.len() {
                                let core = if index == 0 {
                                    &select.body.select
                                } else {
                                    &select.body.compounds[index - 1].1
                                };
                                stack.push(ColValTask::LayoutCore(core));
                            }
                        }
                        ColSelectMode::Full | ColSelectMode::BeforeOrder => {
                            if select.body.compounds.is_empty() {
                                self.warm_meta_for_core_iter(&select.body.select)?;
                                let scope = Rc::new(self.prepare_core_scope(&select.body.select)?);
                                stack.push(ColValTask::SimpleAfterLimit {
                                    select,
                                    scope,
                                    before_order_only: mode == ColSelectMode::BeforeOrder,
                                });
                                if let Some(limit) = &select.limit {
                                    let saved_outer_scopes = std::mem::take(&mut self.outer_scopes);
                                    let empty_scope = Rc::new(SelectColumnReferenceScope::default());
                                    stack.push(ColValTask::RestoreSavedOuterScopes(
                                        saved_outer_scopes,
                                    ));
                                    stack.push(ColValTask::PopNamedWindows);
                                    self.named_window_scopes.push(&[]);
                                    if let Some(offset) = &limit.offset {
                                        stack.push(ColValTask::ValidateExprTop {
                                            expr: offset,
                                            scope: Rc::clone(&empty_scope),
                                            alias_use: SelectOutputAliasUse::None,
                                        });
                                    }
                                    stack.push(ColValTask::ValidateExprTop {
                                        expr: &limit.limit,
                                        scope: empty_scope,
                                        alias_use: SelectOutputAliasUse::None,
                                    });
                                }
                            } else {
                                let mut prepared_cores =
                                    Vec::with_capacity(select.body.compounds.len() + 1);
                                for index in (0..=select.body.compounds.len()).rev() {
                                    let core = if index == 0 {
                                        &select.body.select
                                    } else {
                                        &select.body.compounds[index - 1].1
                                    };
                                    self.warm_meta_for_core_iter(core)?;
                                    let scope = Rc::new(self.prepare_core_scope(core)?);
                                    prepared_cores.push((core, scope));
                                }
                                stack.push(ColValTask::CompoundAfterLimit { prepared_cores });
                                if let Some(limit) = &select.limit {
                                    let saved_outer_scopes = std::mem::take(&mut self.outer_scopes);
                                    let empty_scope = Rc::new(SelectColumnReferenceScope::default());
                                    stack.push(ColValTask::RestoreSavedOuterScopes(
                                        saved_outer_scopes,
                                    ));
                                    stack.push(ColValTask::PopNamedWindows);
                                    self.named_window_scopes.push(&[]);
                                    if let Some(offset) = &limit.offset {
                                        stack.push(ColValTask::ValidateExprTop {
                                            expr: offset,
                                            scope: Rc::clone(&empty_scope),
                                            alias_use: SelectOutputAliasUse::None,
                                        });
                                    }
                                    stack.push(ColValTask::ValidateExprTop {
                                        expr: &limit.limit,
                                        scope: empty_scope,
                                        alias_use: SelectOutputAliasUse::None,
                                    });
                                }
                            }
                        }
                    }
                }
                ColValTask::LayoutCore(core) => {
                    self.warm_meta_for_core_iter(core)?;
                    let _ = self.prepare_core_scope(core)?;
                    if let SelectCore::Select {
                        from: Some(from), ..
                    } = core
                    {
                        stack.push(ColValTask::FromSources(from));
                    }
                }
                ColValTask::SimpleAfterLimit {
                    select,
                    scope,
                    before_order_only,
                } => {
                    if !before_order_only {
                        stack.push(ColValTask::SimpleOrderAndAfter {
                            select,
                            scope: Rc::clone(&scope),
                        });
                    }
                    stack.push(ColValTask::CoreBeforeOrder {
                        core: &select.body.select,
                        scope,
                    });
                }
                ColValTask::SimpleOrderAndAfter { select, scope } => {
                    stack.push(ColValTask::SimpleAfterOrder {
                        select,
                        scope: Rc::clone(&scope),
                    });
                    if !select.order_by.is_empty() {
                        stack.push(ColValTask::PopNamedWindows);
                        self.named_window_scopes
                            .push(select_core_named_windows(&select.body.select));
                        for term in select.order_by.iter().rev() {
                            if let Expr::Column(column, _) = strip_collate_wrappers(&term.expr)
                                && column.table.is_none()
                                && scope.output_alias(&column.column).is_some()
                            {
                                continue;
                            }
                            if expr_contains_subquery_matching_deep(
                                &term.expr,
                                self.connection,
                                &|_, _| true,
                            ) {
                                continue;
                            }
                            stack.push(ColValTask::ValidateExprTop {
                                expr: &term.expr,
                                scope: Rc::clone(&scope),
                                alias_use: SelectOutputAliasUse::OrderBy,
                            });
                        }
                    }
                }
                ColValTask::SimpleAfterOrder { select, scope } => {
                    stack.push(ColValTask::CoreAfterOrder {
                        core: &select.body.select,
                        scope,
                    });
                }
                ColValTask::CompoundAfterLimit { prepared_cores } => {
                    for (core, scope) in prepared_cores.into_iter().rev() {
                        stack.push(ColValTask::CoreAfterOrder {
                            core,
                            scope: Rc::clone(&scope),
                        });
                        stack.push(ColValTask::CoreBeforeOrder { core, scope });
                    }
                }
                ColValTask::CoreBeforeOrder { core, scope } => match core {
                    SelectCore::Values(rows) => {
                        stack.push(ColValTask::PopNamedWindows);
                        self.named_window_scopes.push(&[]);
                        for row in rows {
                            for expression in row.iter().rev() {
                                stack.push(ColValTask::ValidateExprTop {
                                    expr: expression,
                                    scope: Rc::clone(&scope),
                                    alias_use: SelectOutputAliasUse::None,
                                });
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
                        stack.push(ColValTask::PopNamedWindows);
                        self.named_window_scopes.push(windows);
                        if let Some(from) = from {
                            stack.push(ColValTask::TableFuncArgs {
                                from,
                                scope: Rc::clone(&scope),
                            });
                            stack.push(ColValTask::JoinOn {
                                from,
                                scope: Rc::clone(&scope),
                            });
                        }
                        if let Some(predicate) = where_clause {
                            stack.push(ColValTask::ValidateExprTop {
                                expr: predicate,
                                scope: Rc::clone(&scope),
                                alias_use: SelectOutputAliasUse::Where,
                            });
                        }
                        if let Some(predicate) = having {
                            stack.push(ColValTask::ValidateExprTop {
                                expr: predicate,
                                scope: Rc::clone(&scope),
                                alias_use: SelectOutputAliasUse::Having,
                            });
                            stack.push(ColValTask::CheckHavingAllowed { columns, group_by });
                        }
                        for column in columns.iter().rev() {
                            if let ResultColumn::Expr { expr, .. } = column {
                                stack.push(ColValTask::CheckNotRowValue(expr));
                                stack.push(ColValTask::ValidateExprTop {
                                    expr,
                                    scope: Rc::clone(&scope),
                                    alias_use: SelectOutputAliasUse::None,
                                });
                            }
                        }
                        if let Some(from) = from {
                            stack.push(ColValTask::FromSources(from));
                        }
                    }
                },
                ColValTask::CoreAfterOrder { core, scope } => {
                    if let SelectCore::Select {
                        group_by, windows, ..
                    } = core
                        && !group_by.is_empty()
                    {
                        stack.push(ColValTask::PopNamedWindows);
                        self.named_window_scopes.push(windows);
                        for expression in group_by.iter().rev() {
                            stack.push(ColValTask::ValidateExprTop {
                                expr: expression,
                                scope: Rc::clone(&scope),
                                alias_use: SelectOutputAliasUse::GroupBy,
                            });
                        }
                    }
                }
                ColValTask::FromSources(from) => {
                    for join in from.joins.iter().rev() {
                        stack.push(match &join.table {
                            TableOrSubquery::ParenJoin(nested) => ColValTask::NestedFrom(nested),
                            source => ColValTask::SourceRelation(source),
                        });
                    }
                    stack.push(ColValTask::SourceRelation(&from.source));
                }
                ColValTask::NestedFrom(nested) => {
                    let from = unwrap_single_item_paren_join(nested);
                    if !from.joins.is_empty() {
                        stack.push(ColValTask::NestedFromTerms(from));
                    }
                    stack.push(ColValTask::FromSources(from));
                }
                ColValTask::NestedFromTerms(from) => {
                    let connection = self.connection;
                    let mut scope = SelectColumnReferenceScope::new_dml_scope(
                        std::ptr::from_ref(from).addr(),
                    );
                    scope.extend_with_from(connection, from, &mut |source| {
                        self.metadata_source_column_names(source)
                    })?;
                    let scope = Rc::new(scope);
                    stack.push(ColValTask::TableFuncArgs {
                        from,
                        scope: Rc::clone(&scope),
                    });
                    stack.push(ColValTask::JoinOn { from, scope });
                }
                ColValTask::SourceRelation(source) => match source {
                    TableOrSubquery::Table { name, .. } => {
                        if name.schema.is_none()
                            && let Some((scope_index, cte)) = self.visible_cte(name)
                        {
                            let cte_key = std::ptr::from_ref(cte);
                            if self.active_ctes.contains(&cte_key) {
                                continue;
                            }
                            let validation_key = SelectCteValidationKey {
                                cte: cte_key,
                                outer_scope_ids: self
                                    .outer_scopes
                                    .iter()
                                    .map(|s| s.identity)
                                    .collect(),
                            };
                            if self.validated_ctes.contains(&validation_key) {
                                continue;
                            }
                            {
                                let mut state = self.view_state.borrow_mut();
                                state.cte_depth += 1;
                                if state.nesting() > MAX_VIEW_NESTING_DEPTH {
                                    state.cte_depth -= 1;
                                    return Err(FrankenError::ViewNestingTooDeep {
                                        max: MAX_VIEW_NESTING_DEPTH,
                                    });
                                }
                            }
                            local_cte_depth += 1;
                            *max_descendant_depth = (*max_descendant_depth).max(local_cte_depth);
                            self.active_ctes.insert(cte_key);
                            let hidden_scopes = self.cte_scopes.split_off(scope_index + 1);
                            stack.push(ColValTask::FinishCte {
                                cte_key,
                                validation_key,
                                hidden_scopes,
                            });
                            stack.push(ColValTask::Select {
                                select: &cte.query,
                                mode: ColSelectMode::Full,
                            });
                        } else if let ColValPassOutcome::NeedView(pending) =
                            self.check_referenced_view_step(
                                name,
                                local_cte_depth,
                                max_descendant_depth,
                            )?
                        {
                            return Ok(ColValPassOutcome::NeedView(pending));
                        }
                    }
                    TableOrSubquery::Subquery { query, .. } => {
                        stack.push(ColValTask::Select {
                            select: query,
                            mode: ColSelectMode::Full,
                        });
                    }
                    TableOrSubquery::TableFunction { .. } => {}
                    TableOrSubquery::ParenJoin(from) => {
                        stack.push(ColValTask::FromSources(from));
                    }
                },
                // A leading parenthesized join is part of this list; a later
                // one was resolved as its own subquery (`NestedFrom`).
                ColValTask::JoinOn { from, scope } => {
                    for join in from.joins.iter().rev() {
                        if let Some(JoinConstraint::On(predicate)) = &join.constraint {
                            stack.push(ColValTask::ValidateExprTop {
                                expr: predicate,
                                scope: Rc::clone(&scope),
                                alias_use: SelectOutputAliasUse::JoinOn,
                            });
                        }
                    }
                    if let TableOrSubquery::ParenJoin(nested) = &from.source {
                        stack.push(ColValTask::JoinOn {
                            from: nested,
                            scope,
                        });
                    }
                }
                ColValTask::TableFuncArgs { from, scope } => {
                    for join in from.joins.iter().rev() {
                        // As for the ON terms, a later parenthesized join of
                        // several items has its own arguments.
                        if let TableOrSubquery::ParenJoin(nested) = &join.table
                            && !unwrap_single_item_paren_join(nested).joins.is_empty()
                        {
                            continue;
                        }
                        stack.push(ColValTask::SourceTableFuncArgs {
                            source: &join.table,
                            scope: Rc::clone(&scope),
                        });
                    }
                    stack.push(ColValTask::SourceTableFuncArgs {
                        source: &from.source,
                        scope,
                    });
                }
                ColValTask::SourceTableFuncArgs { source, scope } => match source {
                    TableOrSubquery::TableFunction { args, .. } => {
                        for argument in args.iter().rev() {
                            stack.push(ColValTask::ValidateExprTop {
                                expr: argument,
                                scope: Rc::clone(&scope),
                                alias_use: SelectOutputAliasUse::None,
                            });
                        }
                    }
                    TableOrSubquery::ParenJoin(from) => {
                        stack.push(ColValTask::TableFuncArgs { from, scope });
                    }
                    TableOrSubquery::Table { .. } | TableOrSubquery::Subquery { .. } => {}
                },
                ColValTask::PushNestedSelect {
                    select,
                    scope,
                    alias_use,
                } => {
                    let mut outer_scope = (*scope).clone();
                    outer_scope.nested_alias_use = alias_use;
                    self.outer_scopes.push(outer_scope);
                    stack.push(ColValTask::PopOuterScope);
                    stack.push(ColValTask::Select {
                        select,
                        mode: ColSelectMode::Full,
                    });
                }
                ColValTask::ValidateExprTop {
                    expr,
                    scope,
                    alias_use,
                } => {
                    self.deferred_function_error = None;
                    stack.push(ColValTask::FlushDeferredFnErr);
                    stack.push(ColValTask::ValidateExprWalk {
                        expr,
                        scope,
                        alias_use,
                    });
                }
                ColValTask::CheckInLhsDeferred {
                    seq_before,
                    set,
                    scope,
                    alias_use,
                } => {
                    if self.deferred_function_error_seq != seq_before {
                        self.flush_deferred_function_error()?;
                    }
                    if let InSet::List(values) = set {
                        for value in values.iter().rev() {
                            stack.push(ColValTask::ValidateExprWalk {
                                expr: value,
                                scope: Rc::clone(&scope),
                                alias_use,
                            });
                        }
                    }
                }
                ColValTask::FunctionCallAfterFirstArg {
                    name,
                    args,
                    distinct,
                    order_by,
                    filter,
                    over,
                    span,
                    scope,
                    alias_use,
                    seq_before,
                    first_arg_validated,
                    resolved_aggregate_or_window,
                } => {
                    if self.deferred_function_error_seq == seq_before {
                        if let Err(err) = validate_function_call_header(
                            name,
                            args,
                            distinct,
                            order_by,
                            filter,
                            over,
                            span,
                        ) {
                            self.record_deferred_function_error(err);
                            continue;
                        }
                        // bd-4xgk8: stock checks a resolved call's usability
                        // before the call's own header errors (which overwrite
                        // it, so a failed header above wins) and before its
                        // arguments, whose errors overwrite it too: record it,
                        // walk on.
                        if let Some(err) = self.unsafe_schema_function_use(name, args) {
                            self.record_deferred_function_error(err);
                        }
                    }
                    let alias_use = if resolved_aggregate_or_window
                        && over.is_none()
                        && matches!(
                            alias_use,
                            SelectOutputAliasUse::Having | SelectOutputAliasUse::OrderBy
                        ) {
                        SelectOutputAliasUse::InAggregate
                    } else {
                        alias_use
                    };
                    if resolved_aggregate_or_window && let FunctionArgs::List(arguments) = args {
                        for (index, argument) in arguments.iter().enumerate().rev() {
                            if index == 0
                                && is_fts5_aux_function_name(name)
                                && scope.is_match_table_operand(argument)
                            {
                                continue;
                            }
                            stack.push(ColValTask::ValidateExprWalk {
                                expr: argument,
                                scope: Rc::clone(&scope),
                                alias_use,
                            });
                        }
                    }
                    for term in order_by.iter().rev() {
                        stack.push(ColValTask::ValidateExprWalk {
                            expr: &term.expr,
                            scope: Rc::clone(&scope),
                            alias_use,
                        });
                    }
                    if let Some(window) = over {
                        stack.push(ColValTask::ValidateOverWindow {
                            window,
                            scope: Rc::clone(&scope),
                        });
                    }
                    if let Some(filter) = filter {
                        stack.push(ColValTask::ValidateExprWalk {
                            expr: filter,
                            scope: Rc::clone(&scope),
                            alias_use,
                        });
                    }
                    if !resolved_aggregate_or_window
                        && let FunctionArgs::List(arguments) = args
                    {
                        let start_index = usize::from(first_arg_validated);
                        for (index, argument) in arguments.iter().enumerate().skip(start_index).rev() {
                            if index == 0
                                && is_fts5_aux_function_name(name)
                                && scope.is_match_table_operand(argument)
                            {
                                continue;
                            }
                            stack.push(ColValTask::ValidateExprWalk {
                                expr: argument,
                                scope: Rc::clone(&scope),
                                alias_use,
                            });
                        }
                    }
                }
                ColValTask::PatternOperatorAfterPattern {
                    op,
                    expr,
                    escape,
                    scope,
                    alias_use,
                    seq_before,
                } => {
                    if self.deferred_function_error_seq == seq_before
                        && let Err(err) = validate_pattern_operator(op, escape.is_some())
                    {
                        self.record_deferred_function_error(err);
                        continue;
                    }
                    if let Some(escape) = escape {
                        stack.push(ColValTask::ValidateExprWalk {
                            expr: escape,
                            scope: Rc::clone(&scope),
                            alias_use,
                        });
                    }
                    if !matches!(op, LikeOp::Match) || !scope.is_match_table_operand(expr) {
                        stack.push(ColValTask::ValidateExprWalk {
                            expr,
                            scope,
                            alias_use,
                        });
                    }
                }
                ColValTask::ValidateOverWindow { window, scope } => {
                    let saved = self.deferred_function_error.take();
                    let saved_seq = self.deferred_function_error_seq;
                    let named_windows =
                        self.named_window_scopes.last().copied().unwrap_or_default();
                    let chain = resolved_window_spec_chain(window, named_windows)?;
                    stack.push(ColValTask::RestoreDeferredFnErr { saved, saved_seq });
                    // Original validates chain definitions in order, then `window`, each: order_by then partition_by.
                    let mut push_win_clauses = |w: &'select WindowSpec| {
                        for expression in w.partition_by.iter().rev() {
                            stack.push(ColValTask::ValidateExprTop {
                                expr: expression,
                                scope: Rc::clone(&scope),
                                alias_use: SelectOutputAliasUse::None,
                            });
                        }
                        for term in w.order_by.iter().rev() {
                            stack.push(ColValTask::ValidateExprTop {
                                expr: &term.expr,
                                scope: Rc::clone(&scope),
                                alias_use: SelectOutputAliasUse::None,
                            });
                        }
                    };
                    push_win_clauses(window);
                    for definition in chain.into_iter().rev() {
                        push_win_clauses(definition);
                    }
                }
                ColValTask::ValidateExprWalk {
                    expr,
                    scope,
                    alias_use,
                } => {
                    if expr_folds_to_integer_zero_via_and(expr) {
                        continue;
                    }
                    match expr {
                        Expr::Raise { message, .. } => {
                            if let Some(message) = message {
                                stack.push(ColValTask::ValidateExprWalk {
                                    expr: message,
                                    scope,
                                    alias_use,
                                });
                            }
                        }
                        Expr::BoundOuterValue { .. }
                        | Expr::Literal(_, _)
                        | Expr::Placeholder(_, _) => {}
                        Expr::Column(column, span) => {
                            let result = self.validate_column(column, &scope, alias_use);
                            if matches!(result, Err(FrankenError::NoSuchColumn { .. })) {
                                self.missing_bare_column_span =
                                    column.table.is_none().then_some(*span);
                            }
                            result?;
                        }
                        Expr::BinaryOp { left, right, .. }
                        | Expr::JsonAccess {
                            expr: left,
                            path: right,
                            ..
                        } => {
                            stack.push(ColValTask::ValidateExprWalk {
                                expr: right,
                                scope: Rc::clone(&scope),
                                alias_use,
                            });
                            stack.push(ColValTask::ValidateExprWalk {
                                expr: left,
                                scope,
                                alias_use,
                            });
                        }
                        Expr::UnaryOp { expr, .. }
                        | Expr::IsNull { expr, .. }
                        | Expr::Cast { expr, .. }
                        | Expr::Collate { expr, .. } => {
                            stack.push(ColValTask::ValidateExprWalk {
                                expr,
                                scope,
                                alias_use,
                            });
                        }
                        Expr::Between {
                            expr, low, high, ..
                        } => {
                            stack.push(ColValTask::ValidateExprWalk {
                                expr: high,
                                scope: Rc::clone(&scope),
                                alias_use,
                            });
                            stack.push(ColValTask::ValidateExprWalk {
                                expr: low,
                                scope: Rc::clone(&scope),
                                alias_use,
                            });
                            stack.push(ColValTask::ValidateExprWalk {
                                expr,
                                scope,
                                alias_use,
                            });
                        }
                        Expr::In { expr, set, .. } => {
                            if matches!(set, InSet::List(values) if values.is_empty()) {
                                continue;
                            }
                            if let InSet::List(values) = set {
                                self.connection
                                    .validate_in_list_early_row_misuse(expr, values)?;
                            }
                            let singleton_subquery = match set {
                                InSet::Subquery(select) => Some(select.as_ref()),
                                InSet::List(values) => match values.as_slice() {
                                    [Expr::Subquery(select, _)] => Some(select.as_ref()),
                                    _ => None,
                                },
                                InSet::Table(_) => None,
                            };
                            if let Some(select) = singleton_subquery {
                                let saved = self.deferred_function_error.take();
                                let saved_seq = self.deferred_function_error_seq;
                                stack.push(ColValTask::ValidateExprWalk {
                                    expr,
                                    scope: Rc::clone(&scope),
                                    alias_use,
                                });
                                stack.push(ColValTask::RestoreDeferredFnErr { saved, saved_seq });
                                stack.push(ColValTask::PushNestedSelect {
                                    select,
                                    scope,
                                    alias_use,
                                });
                                continue;
                            }
                            if let (Expr::RowValue(lhs_values, _), InSet::List(values)) =
                                (expr.as_ref(), set)
                                && values.len() > 1
                            {
                                validate_vector_in_list_arity(lhs_values.len(), values)?;
                                stack.push(ColValTask::ValidateExprWalk {
                                    expr,
                                    scope: Rc::clone(&scope),
                                    alias_use,
                                });
                                // Original iterates `values.iter().rev()`, so LIFO push forward.
                                for value in values {
                                    stack.push(ColValTask::ValidateExprWalk {
                                        expr: value,
                                        scope: Rc::clone(&scope),
                                        alias_use,
                                    });
                                }
                                continue;
                            }
                            let seq_before = self.deferred_function_error_seq;
                            stack.push(ColValTask::CheckInLhsDeferred {
                                seq_before,
                                set,
                                scope: Rc::clone(&scope),
                                alias_use,
                            });
                            stack.push(ColValTask::ValidateExprWalk {
                                expr,
                                scope,
                                alias_use,
                            });
                        }
                        Expr::Like {
                            expr,
                            pattern,
                            op,
                            escape,
                            ..
                        } => {
                            stack.push(ColValTask::PatternOperatorAfterPattern {
                                op: *op,
                                expr,
                                escape: escape.as_deref(),
                                scope: Rc::clone(&scope),
                                alias_use,
                                seq_before: self.deferred_function_error_seq,
                            });
                            stack.push(ColValTask::ValidateExprWalk {
                                expr: pattern,
                                scope,
                                alias_use,
                            });
                        }
                        Expr::Case {
                            operand,
                            whens,
                            else_expr,
                            ..
                        } => {
                            if let Some(else_expr) = else_expr {
                                stack.push(ColValTask::ValidateExprWalk {
                                    expr: else_expr,
                                    scope: Rc::clone(&scope),
                                    alias_use,
                                });
                            }
                            for (condition, value) in whens.iter().rev() {
                                stack.push(ColValTask::ValidateExprWalk {
                                    expr: value,
                                    scope: Rc::clone(&scope),
                                    alias_use,
                                });
                                stack.push(ColValTask::ValidateExprWalk {
                                    expr: condition,
                                    scope: Rc::clone(&scope),
                                    alias_use,
                                });
                            }
                            if let Some(operand) = operand {
                                stack.push(ColValTask::ValidateExprWalk {
                                    expr: operand,
                                    scope,
                                    alias_use,
                                });
                            }
                        }
                        Expr::Subquery(select, _)
                        | Expr::Exists {
                            subquery: select, ..
                        } => {
                            let saved = self.deferred_function_error.take();
                            let saved_seq = self.deferred_function_error_seq;
                            stack.push(ColValTask::RestoreDeferredFnErr { saved, saved_seq });
                            stack.push(ColValTask::PushNestedSelect {
                                select,
                                scope,
                                alias_use,
                            });
                        }
                        Expr::FunctionCall {
                            name,
                            args,
                            distinct,
                            order_by,
                            filter,
                            over,
                            span,
                            ..
                        } => {
                            let resolved_aggregate_or_window = validate_function_call_resolution(
                                name,
                                args,
                                over.as_ref(),
                                Span::ZERO,
                            )
                            .is_ok()
                                && ((is_current_aggregate_or_json_fn(name, args)
                                    && !is_scalar_max_min(name, args))
                                    || over.is_some());
                            let seq_before = self.deferred_function_error_seq;
                            let first_arg_opt = if !resolved_aggregate_or_window
                                && let FunctionArgs::List(arguments) = args
                            {
                                arguments.first()
                            } else {
                                None
                            };
                            stack.push(ColValTask::FunctionCallAfterFirstArg {
                                name,
                                args,
                                distinct: *distinct,
                                order_by,
                                filter: filter.as_deref(),
                                over: over.as_ref(),
                                span: *span,
                                scope: Rc::clone(&scope),
                                alias_use,
                                seq_before,
                                first_arg_validated: first_arg_opt.is_some(),
                                resolved_aggregate_or_window,
                            });
                            if let Some(first_arg) = first_arg_opt
                                && !(is_fts5_aux_function_name(name)
                                    && scope.is_match_table_operand(first_arg))
                            {
                                stack.push(ColValTask::ValidateExprWalk {
                                    expr: first_arg,
                                    scope,
                                    alias_use,
                                });
                            }
                        }
                        Expr::RowValue(values, _) => {
                            for value in values.iter().rev() {
                                stack.push(ColValTask::ValidateExprWalk {
                                    expr: value,
                                    scope: Rc::clone(&scope),
                                    alias_use,
                                });
                            }
                        }
                    }
                }
                ColValTask::DmlExprSubqueries(expr) => {
                    if expr_folds_to_integer_zero_via_and(expr) {
                        continue;
                    }
                    match expr {
                        Expr::Raise { message, .. } => {
                            if let Some(message) = message {
                                stack.push(ColValTask::DmlExprSubqueries(message));
                            }
                        }
                        Expr::BoundOuterValue { .. }
                        | Expr::Literal(_, _)
                        | Expr::Column(_, _)
                        | Expr::Placeholder(_, _) => {}
                        Expr::Subquery(select, _)
                        | Expr::Exists {
                            subquery: select, ..
                        } => {
                            stack.push(ColValTask::Select {
                                select,
                                mode: ColSelectMode::Full,
                            });
                        }
                        Expr::In { expr, set, .. } => {
                            if matches!(set, InSet::List(values) if values.is_empty()) {
                                continue;
                            }
                            let singleton_subquery = match set {
                                InSet::Subquery(select) => Some(select.as_ref()),
                                InSet::List(values) => match values.as_slice() {
                                    [Expr::Subquery(select, _)] => Some(select.as_ref()),
                                    _ => None,
                                },
                                InSet::Table(_) => None,
                            };
                            if let Some(select) = singleton_subquery {
                                stack.push(ColValTask::DmlExprSubqueries(expr));
                                stack.push(ColValTask::Select {
                                    select,
                                    mode: ColSelectMode::Full,
                                });
                                continue;
                            }
                            if let InSet::List(values) = set {
                                for value in values.iter().rev() {
                                    stack.push(ColValTask::DmlExprSubqueries(value));
                                }
                            }
                            stack.push(ColValTask::DmlExprSubqueries(expr));
                        }
                        Expr::BinaryOp { left, right, .. }
                        | Expr::JsonAccess {
                            expr: left,
                            path: right,
                            ..
                        } => {
                            stack.push(ColValTask::DmlExprSubqueries(right));
                            stack.push(ColValTask::DmlExprSubqueries(left));
                        }
                        Expr::UnaryOp { expr, .. }
                        | Expr::IsNull { expr, .. }
                        | Expr::Cast { expr, .. }
                        | Expr::Collate { expr, .. } => {
                            stack.push(ColValTask::DmlExprSubqueries(expr));
                        }
                        Expr::Between {
                            expr, low, high, ..
                        } => {
                            stack.push(ColValTask::DmlExprSubqueries(high));
                            stack.push(ColValTask::DmlExprSubqueries(low));
                            stack.push(ColValTask::DmlExprSubqueries(expr));
                        }
                        Expr::Like {
                            expr,
                            pattern,
                            escape,
                            ..
                        } => {
                            if let Some(escape) = escape {
                                stack.push(ColValTask::DmlExprSubqueries(escape));
                            }
                            stack.push(ColValTask::DmlExprSubqueries(expr));
                            stack.push(ColValTask::DmlExprSubqueries(pattern));
                        }
                        Expr::Case {
                            operand,
                            whens,
                            else_expr,
                            ..
                        } => {
                            if let Some(else_expr) = else_expr {
                                stack.push(ColValTask::DmlExprSubqueries(else_expr));
                            }
                            for (condition, value) in whens.iter().rev() {
                                stack.push(ColValTask::DmlExprSubqueries(value));
                                stack.push(ColValTask::DmlExprSubqueries(condition));
                            }
                            if let Some(operand) = operand {
                                stack.push(ColValTask::DmlExprSubqueries(operand));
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
                                        FrameBound::Preceding(e) | FrameBound::Following(e),
                                    ) = &frame.end
                                    {
                                        stack.push(ColValTask::DmlExprSubqueries(e));
                                    }
                                    if let FrameBound::Preceding(e) | FrameBound::Following(e) =
                                        &frame.start
                                    {
                                        stack.push(ColValTask::DmlExprSubqueries(e));
                                    }
                                }
                                for term in window.order_by.iter().rev() {
                                    stack.push(ColValTask::DmlExprSubqueries(&term.expr));
                                }
                                for expr in window.partition_by.iter().rev() {
                                    stack.push(ColValTask::DmlExprSubqueries(expr));
                                }
                            }
                            if let Some(filter) = filter {
                                stack.push(ColValTask::DmlExprSubqueries(filter));
                            }
                            for term in order_by.iter().rev() {
                                stack.push(ColValTask::DmlExprSubqueries(&term.expr));
                            }
                            if let FunctionArgs::List(values) = args {
                                for value in values.iter().rev() {
                                    stack.push(ColValTask::DmlExprSubqueries(value));
                                }
                            }
                        }
                        Expr::RowValue(values, _) => {
                            for value in values.iter().rev() {
                                stack.push(ColValTask::DmlExprSubqueries(value));
                            }
                        }
                    }
                }
            }
        }
        Ok(ColValPassOutcome::Done)
    }

    fn check_referenced_view_step(
        &self,
        name: &QualifiedName,
        local_cte_depth: usize,
        max_descendant_depth: &mut usize,
    ) -> Result<ColValPassOutcome> {
        match name.schema.as_deref() {
            None => {
                match self.check_local_referenced_relation_step(
                    &name.name,
                    PragmaSchemaScope::Unqualified,
                    local_cte_depth,
                    max_descendant_depth,
                )? {
                    Some(outcome) => Ok(outcome),
                    None => {
                        let attached_schemas = self
                            .connection
                            .attached_schemas
                            .borrow()
                            .all_schemas()
                            .into_iter()
                            .skip(2)
                            .map(str::to_owned)
                            .collect::<Vec<_>>();
                        for schema_name in attached_schemas {
                            let view_state = Rc::clone(&self.view_state);
                            let found =
                                self.connection
                                    .with_attached_connection(&schema_name, |attached| {
                                        SelectColumnReferenceResolver::with_view_state(
                                            attached, view_state,
                                        )
                                        .validate_local_referenced_relation_iter(
                                            &name.name,
                                            PragmaSchemaScope::Main,
                                        )
                                    })?;
                            if found {
                                return Ok(ColValPassOutcome::Done);
                            }
                        }
                        Ok(ColValPassOutcome::Done)
                    }
                }
            }
            Some(schema) if schema.eq_ignore_ascii_case("main") => Ok(self
                .check_local_referenced_relation_step(
                    &name.name,
                    PragmaSchemaScope::Main,
                    local_cte_depth,
                    max_descendant_depth,
                )?
                .unwrap_or(ColValPassOutcome::Done)),
            Some(schema) if schema.eq_ignore_ascii_case("temp") => Ok(self
                .check_local_referenced_relation_step(
                    &name.name,
                    PragmaSchemaScope::Temp,
                    local_cte_depth,
                    max_descendant_depth,
                )?
                .unwrap_or(ColValPassOutcome::Done)),
            Some(schema) if is_builtin_schema(schema) => Ok(ColValPassOutcome::Done),
            Some(schema) => {
                let view_state = Rc::clone(&self.view_state);
                self.connection
                    .with_attached_connection(schema, |attached| {
                        let _ = SelectColumnReferenceResolver::with_view_state(attached, view_state)
                            .validate_local_referenced_relation_iter(
                                &name.name,
                                PragmaSchemaScope::Main,
                            )?;
                        Ok(())
                    })?;
                Ok(ColValPassOutcome::Done)
            }
        }
    }

    pub(super) fn validate_local_referenced_relation_iter(
        &self,
        relation_name: &str,
        requested_scope: PragmaSchemaScope,
    ) -> Result<bool> {
        let mut dummy_desc = 0_usize;
        match self.check_local_referenced_relation_step(
            relation_name,
            requested_scope,
            0,
            &mut dummy_desc,
        )? {
            None => Ok(false),
            Some(ColValPassOutcome::Done) => Ok(true),
            Some(ColValPassOutcome::NeedView(pending)) => {
                self.drain_pending_col_val_view(pending)?;
                Ok(true)
            }
        }
    }

    fn check_local_referenced_relation_step(
        &self,
        relation_name: &str,
        requested_scope: PragmaSchemaScope,
        local_cte_depth: usize,
        max_descendant_depth: &mut usize,
    ) -> Result<Option<ColValPassOutcome>> {
        let resolved_scope = if requested_scope == PragmaSchemaScope::Unqualified
            && (self
                .connection
                .table_exists_for_scope(relation_name, PragmaSchemaScope::Temp)
                || self
                    .connection
                    .view_index_for_scope(relation_name, PragmaSchemaScope::Temp)
                    .is_some())
        {
            PragmaSchemaScope::Temp
        } else if requested_scope == PragmaSchemaScope::Unqualified {
            PragmaSchemaScope::Main
        } else {
            requested_scope
        };
        if self
            .connection
            .table_exists_for_scope(relation_name, resolved_scope)
            || (resolved_scope == PragmaSchemaScope::Main
                && self.connection.has_live_vtab_instance(relation_name))
        {
            return Ok(Some(ColValPassOutcome::Done));
        }
        let view = self
            .connection
            .view_index_for_scope(relation_name, resolved_scope)
            .and_then(|index| self.connection.views.borrow().get(index).cloned());
        let Some(view) = view else {
            return Ok(None);
        };
        let view_key = format!(
            "{:p}:{resolved_scope:?}:{}",
            self.connection,
            relation_name.to_ascii_lowercase()
        );
        let state = self.view_state.borrow();
        if state.validated.contains(&view_key) {
            if let Some(&cached_depth) = state.validated_max_depth.get(&view_key) {
                if state.nesting().saturating_add(cached_depth) > MAX_VIEW_NESTING_DEPTH {
                    return Err(FrankenError::ViewNestingTooDeep {
                        max: MAX_VIEW_NESTING_DEPTH,
                    });
                }
                *max_descendant_depth =
                    (*max_descendant_depth).max(local_cte_depth.saturating_add(cached_depth));
            }
            return Ok(Some(ColValPassOutcome::Done));
        }
        if state.active.contains(&view_key) {
            return Err(FrankenError::FunctionError(format!(
                "view {relation_name} is circularly defined"
            )));
        }
        if state.nesting().saturating_add(1) > MAX_VIEW_NESTING_DEPTH {
            return Err(FrankenError::ViewNestingTooDeep {
                max: MAX_VIEW_NESTING_DEPTH,
            });
        }
        let entry_cte_depth = state.cte_depth;
        drop(state);
        Ok(Some(ColValPassOutcome::NeedView(PendingColValView {
            view_key,
            view,
            entry_cte_depth,
        })))
    }
}

// ===========================================================================
// 3. SelectStructureResolver (iterative single-statement worklist)
// ===========================================================================

struct OrderExprContext<'a> {
    named_windows: &'a [fsqlite_ast::WindowDef],
    col_map: Vec<(String, String, bool)>,
    using_skip: Option<HashSet<usize>>,
    output_aliases: HashSet<String>,
    /// The FTS5 tables the SELECT reads: a MATCH or an auxiliary function
    /// names them by a hidden column, and each label qualifies a `rank`.
    fts5_tables: Vec<MatchTableName>,
    fts5_labels: Vec<&'a str>,
}

enum StructTask<'a> {
    Select(&'a SelectStatement),
    SelectSemantics(&'a SelectStatement),
    IndexHints(&'a SelectStatement),
    RestoreSelectFrame {
        scope_depth: usize,
        enclosing_depth: usize,
        semantic_depth: usize,
    },
    RestoreRowValueCtx(bool),
    /// A pattern operator without a function, once its pattern was looked at:
    /// SQLite resolves the call's first argument and then refuses the call.
    Refuse(FrankenError),
    ClearOrderErrorFallback,
    SimpleAfterLimit {
        select: &'a SelectStatement,
        top_windows: &'a [fsqlite_ast::WindowDef],
        outer_ctes: Option<Vec<fsqlite_ast::Cte>>,
        resolve_names_in_stock_order: bool,
    },
    SimpleOrderAndAfter {
        select: &'a SelectStatement,
        top_windows: &'a [fsqlite_ast::WindowDef],
        outer_ctes: Option<Vec<fsqlite_ast::Cte>>,
        resolve_names_in_stock_order: bool,
    },
    SimpleOrderFinishOrdinals {
        select: &'a SelectStatement,
        output_width: usize,
        output_width_i64: i64,
    },
    CompoundStep {
        select: &'a SelectStatement,
        next_index: usize,
        right_width: Option<usize>,
        outer_ctes: Vec<fsqlite_ast::Cte>,
    },
    CompoundCheckWidth {
        select: &'a SelectStatement,
        index: usize,
        core: &'a SelectCore,
        right_width: Option<usize>,
        outer_ctes: Vec<fsqlite_ast::Cte>,
    },
    CompoundFinishOrder {
        select: &'a SelectStatement,
        top_windows: &'a [fsqlite_ast::WindowDef],
        outer_ctes: Vec<fsqlite_ast::Cte>,
    },
    CoreBeforeOrder {
        core: &'a SelectCore,
        named_windows: &'a [fsqlite_ast::WindowDef],
    },
    CoreAfterOrder {
        core: &'a SelectCore,
        named_windows: &'a [fsqlite_ast::WindowDef],
    },
    CheckHavingAllowed {
        columns: &'a [ResultColumn],
        group_by: &'a [Expr],
    },
    ValidateNamedWindows(&'a [fsqlite_ast::WindowDef]),
    FromSources(&'a FromClause),
    Source(&'a TableOrSubquery),
    JoinOn {
        from: &'a FromClause,
        named_windows: &'a [fsqlite_ast::WindowDef],
    },
    TableFuncArgs {
        from: &'a FromClause,
        named_windows: &'a [fsqlite_ast::WindowDef],
    },
    SourceTableFuncArgs {
        source: &'a TableOrSubquery,
        named_windows: &'a [fsqlite_ast::WindowDef],
    },
    Expr {
        expr: &'a Expr,
        named_windows: &'a [fsqlite_ast::WindowDef],
    },
    ExprWithRowValueCtx {
        expr: &'a Expr,
        named_windows: &'a [fsqlite_ast::WindowDef],
        row_value_ctx: bool,
    },
    RowValuePairs {
        left: &'a [Expr],
        right: &'a [Expr],
        named_windows: &'a [fsqlite_ast::WindowDef],
    },
    AfterScalarSubquery(&'a SelectStatement),
    AfterInSubquery {
        expr: &'a Expr,
        query: &'a SelectStatement,
    },
    AfterInList {
        expr: &'a Expr,
        values: &'a [Expr],
    },
    OrderExpr {
        expr: &'a Expr,
        ctx: Rc<OrderExprContext<'a>>,
    },
    OrderTermCheck {
        term: &'a OrderingTerm,
        index: usize,
        output_width: usize,
        columns: Option<&'a [ResultColumn]>,
        ctx: Option<Rc<OrderExprContext<'a>>>,
        named_windows: &'a [fsqlite_ast::WindowDef],
    },
    Relation(&'a QualifiedName),
    FinishCte {
        cte: &'a fsqlite_ast::Cte,
        key: *const fsqlite_ast::Cte,
        hidden_scopes: Vec<&'a [fsqlite_ast::Cte]>,
        saved_enclosing: Vec<&'a SelectStatement>,
    },
}

impl<'a> SelectStructureResolver<'a> {
    pub(super) fn validate_select_semantics_iter(&mut self, root: &'a SelectStatement) -> Result<()> {
        self.run_struct_tasks_iter(vec![StructTask::SelectSemantics(root)])
    }

    pub(super) fn validate_expr_iter(
        &mut self,
        expr: &'a Expr,
        named_windows: &'a [fsqlite_ast::WindowDef],
    ) -> Result<()> {
        self.run_struct_tasks_iter(vec![StructTask::Expr {
            expr,
            named_windows,
        }])
    }

    /// The WINDOW definitions an OVER clause builds on. Stock looks its base
    /// window up when it resolves the call, which a view body waits for until
    /// it is used; the WINDOW clause's own chain is checked when it is parsed
    /// (`validate_named_window_definitions`, bd-ink35).
    fn over_clause_definitions(
        &self,
        window: &'a WindowSpec,
        named_windows: &'a [fsqlite_ast::WindowDef],
    ) -> Result<Vec<&'a WindowSpec>> {
        if self.view_definition_mode {
            return Ok(Vec::new());
        }
        resolved_window_spec_chain(window, named_windows)
    }

    #[allow(clippy::too_many_lines)]
    fn run_struct_tasks_iter(&mut self, mut stack: Vec<StructTask<'a>>) -> Result<()> {
        let initial_row_value_ctx = self.connection.scalar_subquery_row_value_context.get();
        let _row_ctx_guard = RowValueContextGuard {
            cell: &self.connection.scalar_subquery_row_value_context,
            saved: initial_row_value_ctx,
        };
        let initial_scope_len = self.scopes.len();
        let initial_enclosing_len = self.enclosing_selects.len();
        let initial_semantic_depth = self.semantic_depth;

        let mut active_order_error_fallback: Option<&'a SelectStatement> = None;
        let mut steps = 0_usize;

        let result: Result<()> = (|| {
            while let Some(task) = stack.pop() {
                self.connection.checkpoint_bounded_work(&mut steps)?;
                match task {
                    StructTask::RestoreSelectFrame {
                        scope_depth,
                        enclosing_depth,
                        semantic_depth,
                    } => {
                        self.scopes.truncate(scope_depth);
                        self.enclosing_selects.truncate(enclosing_depth);
                        self.semantic_depth = semantic_depth;
                    }
                    StructTask::RestoreRowValueCtx(saved) => {
                        self.connection.scalar_subquery_row_value_context.set(saved);
                    }
                    StructTask::Refuse(err) => return Err(self.name_error_before(err)),
                    StructTask::ClearOrderErrorFallback => {
                        active_order_error_fallback = None;
                    }
                    StructTask::Select(select) => {
                        if self.semantic_depth == 0 {
                            SelectRelationResolver::new(self.connection)
                                .validate_select(select)?;
                        }
                        // A stored view's hints are looked up when it is used.
                        if !self.view_definition_mode {
                            stack.push(StructTask::IndexHints(select));
                        }
                        stack.push(StructTask::SelectSemantics(select));
                    }
                    StructTask::IndexHints(select) => {
                        // A correlated subquery may never run as a SELECT of
                        // its own, so nothing later would refuse its hints.
                        // Folded operands and unused CTEs never reach here.
                        for core in std::iter::once(&select.body.select)
                            .chain(select.body.compounds.iter().map(|(_, core)| core))
                        {
                            self.connection.validate_core_index_hints(
                                core,
                                select,
                                self.row_value_spelling,
                                Some(&*self),
                            )?;
                        }
                    }
                    StructTask::SelectSemantics(select) => {
                        let semantic_depth = self.semantic_depth;
                        self.semantic_depth = self.semantic_depth.saturating_add(1);
                        let scope_depth = self.scopes.len();
                        let enclosing_depth = self.enclosing_selects.len();
                        self.enclosing_selects.push(select);
                        let outer_ctes =
                            (!select.body.compounds.is_empty() || !select.order_by.is_empty())
                                .then(|| self.visible_ctes());
                        if let Some(with) = &select.with {
                            self.scopes.push(&with.ctes);
                        }
                        stack.push(StructTask::RestoreSelectFrame {
                            scope_depth,
                            enclosing_depth,
                            semantic_depth,
                        });

                        if !self.view_definition_mode
                            && !self.column_reference_preflight_completed
                            && select.limit.is_some()
                            && (select_requires_layout_preflight_before_limit(select)
                                || select_references_view_for_layout(select, self.connection)?)
                        {
                            SelectColumnReferenceResolver::new(self.connection)
                                .schema_sql(self.schema_sql)
                                .validate_select_layout(select)?;
                        }
                        for index in (0..=select.body.compounds.len()).rev() {
                            let core = if index == 0 {
                                &select.body.select
                            } else {
                                &select.body.compounds[index - 1].1
                            };
                            Self::validate_core_shape_before_limit(core)?;
                        }
                        let top_windows = select_core_named_windows(&select.body.select);
                        let resolve_names_in_stock_order = semantic_depth == 0
                            && !self.view_definition_mode
                            && !self.column_reference_preflight_completed
                            && select.body.compounds.is_empty();

                        if select.body.compounds.is_empty() {
                            stack.push(StructTask::SimpleAfterLimit {
                                select,
                                top_windows,
                                outer_ctes,
                                resolve_names_in_stock_order,
                            });
                        } else {
                            let rightmost = select.body.compounds.len();
                            stack.push(StructTask::CompoundStep {
                                select,
                                next_index: rightmost,
                                right_width: None,
                                outer_ctes: outer_ctes.unwrap_or_default(),
                            });
                        }

                        if let Some(limit) = &select.limit {
                            if resolve_names_in_stock_order && limit_clause_names_a_column(limit) {
                                self.connection.validate_simple_select_names_before_order(
                                    select,
                                    self.schema_sql,
                                )?;
                            }
                            if let Some(offset) = &limit.offset {
                                stack.push(StructTask::Expr {
                                    expr: offset,
                                    named_windows: top_windows,
                                });
                            }
                            stack.push(StructTask::Expr {
                                expr: &limit.limit,
                                named_windows: top_windows,
                            });
                        }
                    }
                    StructTask::SimpleAfterLimit {
                        select,
                        top_windows,
                        outer_ctes,
                        resolve_names_in_stock_order,
                    } => {
                        stack.push(StructTask::SimpleOrderAndAfter {
                            select,
                            top_windows,
                            outer_ctes,
                            resolve_names_in_stock_order,
                        });
                        stack.push(StructTask::CoreBeforeOrder {
                            core: &select.body.select,
                            named_windows: top_windows,
                        });
                    }
                    StructTask::SimpleOrderAndAfter {
                        select,
                        top_windows,
                        outer_ctes,
                        resolve_names_in_stock_order,
                    } => {
                        stack.push(StructTask::CoreAfterOrder {
                            core: &select.body.select,
                            named_windows: top_windows,
                        });
                        if self.view_definition_mode {
                            for term in select.order_by.iter().rev() {
                                stack.push(StructTask::Expr {
                                    expr: &term.expr,
                                    named_windows: top_windows,
                                });
                            }
                        } else if !select.order_by.is_empty() {
                            if resolve_names_in_stock_order {
                                active_order_error_fallback = Some(select);
                                stack.push(StructTask::ClearOrderErrorFallback);
                            }
                            self.push_noncompound_order_tasks(
                                select,
                                top_windows,
                                outer_ctes.as_deref().unwrap_or_default(),
                                &mut stack,
                            )?;
                        }
                    }
                    StructTask::SimpleOrderFinishOrdinals {
                        select,
                        output_width,
                        output_width_i64,
                    } => {
                        self.validate_order_ordinal_ranges(select, output_width, output_width_i64)?;
                    }
                    StructTask::CompoundStep {
                        select,
                        next_index,
                        right_width,
                        outer_ctes,
                    } => {
                        let core = if next_index == 0 {
                            &select.body.select
                        } else {
                            &select.body.compounds[next_index - 1].1
                        };
                        let windows = select_core_named_windows(core);
                        stack.push(StructTask::CompoundCheckWidth {
                            select,
                            index: next_index,
                            core,
                            right_width,
                            outer_ctes,
                        });
                        stack.push(StructTask::CoreAfterOrder {
                            core,
                            named_windows: windows,
                        });
                        stack.push(StructTask::CoreBeforeOrder {
                            core,
                            named_windows: windows,
                        });
                    }
                    StructTask::CompoundCheckWidth {
                        select,
                        index,
                        core,
                        right_width,
                        outer_ctes,
                    } => {
                        let width = self
                            .connection
                            .compound_select_core_column_count_with_outer_ctes(
                                select,
                                core,
                                &outer_ctes,
                            );
                        if !self.view_definition_mode
                            && let Some(right_width) = right_width
                            && width != right_width
                        {
                            let (op, right_core) = &select.body.compounds[index];
                            if matches!(right_core, SelectCore::Values(rows) if rows.len() == 1) {
                                return Err(FrankenError::FunctionError(
                                    "all VALUES must have the same number of terms".to_owned(),
                                ));
                            }
                            return Err(FrankenError::FunctionError(format!(
                                "SELECTs to the left and right of {} do not have the same number of result columns",
                                compound_op_error_name(*op)
                            )));
                        }
                        if index > 0 {
                            stack.push(StructTask::CompoundStep {
                                select,
                                next_index: index - 1,
                                right_width: Some(width),
                                outer_ctes,
                            });
                        } else {
                            let top_windows = select_core_named_windows(&select.body.select);
                            stack.push(StructTask::CompoundFinishOrder {
                                select,
                                top_windows,
                                outer_ctes,
                            });
                        }
                    }
                    StructTask::CompoundFinishOrder {
                        select,
                        top_windows,
                        outer_ctes,
                    } => {
                        if self.view_definition_mode {
                            for term in select.order_by.iter().rev() {
                                stack.push(StructTask::Expr {
                                    expr: &term.expr,
                                    named_windows: top_windows,
                                });
                            }
                        } else {
                            resolve_compound_order_output_indices(
                                self.connection,
                                select,
                                &outer_ctes,
                            )?;
                        }
                    }
                    StructTask::CoreBeforeOrder {
                        core,
                        named_windows,
                    } => match core {
                        SelectCore::Values(rows) => {
                            if let Some(width) = rows.first().map(Vec::len)
                                && rows.iter().any(|row| row.len() != width)
                            {
                                return Err(FrankenError::FunctionError(
                                    "all VALUES must have the same number of terms".to_owned(),
                                ));
                            }
                            for row in rows {
                                for expr in row.iter().rev() {
                                    stack.push(StructTask::Expr {
                                        expr,
                                        named_windows,
                                    });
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
                            if let Some(from) = from {
                                stack.push(StructTask::TableFuncArgs {
                                    from,
                                    named_windows,
                                });
                                stack.push(StructTask::JoinOn {
                                    from,
                                    named_windows,
                                });
                            }
                            if let Some(predicate) = where_clause {
                                stack.push(StructTask::Expr {
                                    expr: predicate,
                                    named_windows,
                                });
                            }
                            if let Some(predicate) = having {
                                stack.push(StructTask::Expr {
                                    expr: predicate,
                                    named_windows,
                                });
                                if !self.view_definition_mode {
                                    stack.push(StructTask::CheckHavingAllowed {
                                        columns,
                                        group_by,
                                    });
                                }
                            }
                            for column in columns.iter().rev() {
                                if let ResultColumn::Expr { expr, .. } = column {
                                    stack.push(StructTask::Expr {
                                        expr,
                                        named_windows,
                                    });
                                }
                            }
                            if let Some(from) = from {
                                stack.push(StructTask::FromSources(from));
                            }
                        }
                    },
                    StructTask::CheckHavingAllowed { columns, group_by } => {
                        if group_by.is_empty()
                            && !columns.iter().any(|column| {
                                matches!(column, ResultColumn::Expr { expr, .. }
                                    if self.connection.expr_contains_aggregate_with_registry(expr))
                            })
                        {
                            return Err(FrankenError::FunctionError(
                                "HAVING clause on a non-aggregate query".to_owned(),
                            ));
                        }
                    }
                    StructTask::CoreAfterOrder {
                        core,
                        named_windows,
                    } => {
                        if let SelectCore::Select { group_by, .. } = core {
                            stack.push(StructTask::ValidateNamedWindows(named_windows));
                            for expr in group_by.iter().rev() {
                                stack.push(StructTask::Expr {
                                    expr,
                                    named_windows,
                                });
                            }
                        }
                    }
                    StructTask::ValidateNamedWindows(named_windows) => {
                        let named_specs = named_windows
                            .iter()
                            .map(|definition| {
                                (definition.name.to_ascii_uppercase(), &definition.spec)
                            })
                            .collect::<Vec<_>>();
                        validate_named_window_definitions(&named_specs)?;
                        // bd-ink35: a view body's OVER clauses do not reach
                        // the definitions they name, so give each definition's
                        // expressions the parse-time checks here.
                        if self.view_definition_mode {
                            for definition in named_windows.iter().rev() {
                                for term in definition.spec.order_by.iter().rev() {
                                    stack.push(StructTask::Expr {
                                        expr: &term.expr,
                                        named_windows,
                                    });
                                }
                                for expr in definition.spec.partition_by.iter().rev() {
                                    stack.push(StructTask::Expr {
                                        expr,
                                        named_windows,
                                    });
                                }
                            }
                        }
                    }
                    StructTask::FromSources(from) => {
                        for join in from.joins.iter().rev() {
                            stack.push(StructTask::Source(&join.table));
                        }
                        stack.push(StructTask::Source(&from.source));
                    }
                    StructTask::Source(source) => match source {
                        TableOrSubquery::Table { name, .. } => {
                            stack.push(StructTask::Relation(name));
                        }
                        TableOrSubquery::Subquery { query, .. } => {
                            stack.push(StructTask::Select(query));
                        }
                        TableOrSubquery::TableFunction { .. } => {}
                        TableOrSubquery::ParenJoin(from) => {
                            stack.push(StructTask::FromSources(from));
                        }
                    },
                    StructTask::JoinOn {
                        from,
                        named_windows,
                    } => {
                        for join in from.joins.iter().rev() {
                            if let Some(JoinConstraint::On(expr)) = &join.constraint {
                                stack.push(StructTask::Expr {
                                    expr,
                                    named_windows,
                                });
                            }
                            if let TableOrSubquery::ParenJoin(nested) = &join.table {
                                stack.push(StructTask::JoinOn {
                                    from: nested,
                                    named_windows,
                                });
                            }
                        }
                        if let TableOrSubquery::ParenJoin(nested) = &from.source {
                            stack.push(StructTask::JoinOn {
                                from: nested,
                                named_windows,
                            });
                        }
                    }
                    StructTask::TableFuncArgs {
                        from,
                        named_windows,
                    } => {
                        for join in from.joins.iter().rev() {
                            stack.push(StructTask::SourceTableFuncArgs {
                                source: &join.table,
                                named_windows,
                            });
                        }
                        stack.push(StructTask::SourceTableFuncArgs {
                            source: &from.source,
                            named_windows,
                        });
                    }
                    StructTask::SourceTableFuncArgs {
                        source,
                        named_windows,
                    } => match source {
                        TableOrSubquery::TableFunction { args, .. } => {
                            for arg in args.iter().rev() {
                                stack.push(StructTask::Expr {
                                    expr: arg,
                                    named_windows,
                                });
                            }
                        }
                        TableOrSubquery::ParenJoin(from) => {
                            stack.push(StructTask::TableFuncArgs {
                                from,
                                named_windows,
                            });
                        }
                        TableOrSubquery::Table { .. } | TableOrSubquery::Subquery { .. } => {}
                    },
                    StructTask::ExprWithRowValueCtx {
                        expr,
                        named_windows,
                        row_value_ctx,
                    } => {
                        let prev = self
                            .connection
                            .scalar_subquery_row_value_context
                            .replace(row_value_ctx);
                        stack.push(StructTask::RestoreRowValueCtx(prev));
                        stack.push(StructTask::Expr {
                            expr,
                            named_windows,
                        });
                    }
                    StructTask::RowValuePairs {
                        left,
                        right,
                        named_windows,
                    } => {
                        for (l, r) in left.iter().zip(right).rev() {
                            if let (Expr::RowValue(ls, _), Expr::RowValue(rs, _)) = (l, r)
                                && ls.len() == rs.len()
                            {
                                stack.push(StructTask::RowValuePairs {
                                    left: ls,
                                    right: rs,
                                    named_windows,
                                });
                                continue;
                            }
                            let left_faces_row_value =
                                matches!(l, Expr::Subquery(..)) && self.operand_vector_width(r) > 1;
                            let right_faces_row_value =
                                matches!(r, Expr::Subquery(..)) && self.operand_vector_width(l) > 1;
                            stack.push(StructTask::ExprWithRowValueCtx {
                                expr: r,
                                named_windows,
                                row_value_ctx: right_faces_row_value,
                            });
                            stack.push(StructTask::ExprWithRowValueCtx {
                                expr: l,
                                named_windows,
                                row_value_ctx: left_faces_row_value,
                            });
                        }
                    }
                    // A view body's row values and widths are checked when it
                    // is used (bd-ink35).
                    StructTask::AfterScalarSubquery(query) => {
                        if !self.view_definition_mode
                            && !self.connection.scalar_subquery_row_value_context.get()
                        {
                            self.connection
                                .validate_scalar_subquery_column_count(query)?;
                        }
                    }
                    StructTask::AfterInSubquery { expr, query } => {
                        if !self.view_definition_mode
                            && !is_correlated_subquery_with_schema(
                                query,
                                &self.connection.schema.borrow(),
                            )
                        {
                            self.connection
                                .validate_in_subquery_column_count(expr, query)?;
                        }
                    }
                    StructTask::AfterInList { expr, values } => {
                        if !self.view_definition_mode {
                            self.connection.validate_in_list_lhs_shape(expr, values)?;
                        }
                    }
                    StructTask::Expr {
                        expr,
                        named_windows,
                    } => {
                        if expr_folds_to_integer_zero_via_and(expr) {
                            continue;
                        }
                        match expr {
                            Expr::Raise { message, .. } => {
                                if let Some(message) = message {
                                    stack.push(StructTask::Expr {
                                        expr: message,
                                        named_windows,
                                    });
                                }
                            }
                            Expr::BoundOuterValue { .. }
                            | Expr::Literal(_, _)
                            | Expr::Column(_, _)
                            | Expr::Placeholder(_, _) => {}
                            Expr::BinaryOp {
                                op, left, right, ..
                            } => {
                                let operand_width =
                                    |operand: &Expr| self.operand_vector_width(operand);
                                let compares_written_sizes = self.compares_written_sizes();
                                let is_comparison = matches!(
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
                                if !self.view_definition_mode && is_comparison {
                                    let left_multicol_sub =
                                        matches!(left.as_ref(), Expr::Subquery(_, _))
                                            && operand_width(left) > 1;
                                    let right_multicol_sub =
                                        matches!(right.as_ref(), Expr::Subquery(_, _))
                                            && operand_width(right) > 1;
                                    let misused = if compares_written_sizes {
                                        self.expanded_sizes_are_misused(left, &[right])
                                    } else {
                                        (left_multicol_sub && operand_width(right) == 1)
                                            || (right_multicol_sub && operand_width(left) == 1)
                                    };
                                    if misused {
                                        return Err(FrankenError::FunctionError(
                                            "row value misused".to_owned(),
                                        ));
                                    }
                                    if let (Expr::RowValue(lefts, _), Expr::RowValue(rights, _)) =
                                        (left.as_ref(), right.as_ref())
                                        && lefts.len() == rights.len()
                                    {
                                        stack.push(StructTask::RowValuePairs {
                                            left: lefts,
                                            right: rights,
                                            named_windows,
                                        });
                                        continue;
                                    }
                                }
                                // A `*` hides its width from the written sizes, so
                                // arithmetic over one still reads a scalar.
                                let reads_row_values = !compares_written_sizes || is_comparison;
                                let left_faces_row_value = reads_row_values
                                    && matches!(left.as_ref(), Expr::Subquery(_, _))
                                    && operand_width(right) > 1;
                                let right_faces_row_value = reads_row_values
                                    && matches!(right.as_ref(), Expr::Subquery(_, _))
                                    && operand_width(left) > 1;
                                stack.push(StructTask::ExprWithRowValueCtx {
                                    expr: right,
                                    named_windows,
                                    row_value_ctx: right_faces_row_value,
                                });
                                stack.push(StructTask::ExprWithRowValueCtx {
                                    expr: left,
                                    named_windows,
                                    row_value_ctx: left_faces_row_value,
                                });
                            }
                            Expr::JsonAccess {
                                expr: left,
                                path: right,
                                ..
                            } => {
                                stack.push(StructTask::Expr {
                                    expr: right,
                                    named_windows,
                                });
                                stack.push(StructTask::Expr {
                                    expr: left,
                                    named_windows,
                                });
                            }
                            Expr::UnaryOp { expr, .. }
                            | Expr::IsNull { expr, .. }
                            | Expr::Cast { expr, .. }
                            | Expr::Collate { expr, .. } => {
                                stack.push(StructTask::Expr {
                                    expr,
                                    named_windows,
                                });
                            }
                            Expr::Between {
                                expr, low, high, ..
                            } => {
                                // bd-sxsf7: BETWEEN compares its operands two
                                // by two, so sizes that differ are misuse, and
                                // a subquery beside row values keeps its width.
                                let operands: [&Expr; 3] = [expr, low, high];
                                let widths =
                                    operands.map(|operand| self.operand_vector_width(operand));
                                let is_subquery =
                                    |operand: &Expr| matches!(operand, Expr::Subquery(..));
                                let compares_written_sizes = self.compares_written_sizes();
                                let misused = if compares_written_sizes {
                                    self.expanded_sizes_are_misused(expr, &[low, high])
                                } else {
                                    operands.into_iter().any(is_subquery)
                                        && !widths.contains(&0)
                                        && widths.iter().any(|width| *width != widths[0])
                                };
                                if !self.view_definition_mode && misused {
                                    return Err(FrankenError::FunctionError(
                                        "row value misused".to_owned(),
                                    ));
                                }
                                let compares_row_values = if compares_written_sizes {
                                    widths[0] > 1
                                } else {
                                    widths.iter().any(|width| *width > 1)
                                };
                                for operand in operands.into_iter().rev() {
                                    stack.push(StructTask::ExprWithRowValueCtx {
                                        expr: operand,
                                        named_windows,
                                        row_value_ctx: compares_row_values && is_subquery(operand),
                                    });
                                }
                            }
                            Expr::In { expr, set, .. } => {
                                if matches!(set, InSet::List(values) if values.is_empty()) {
                                    continue;
                                }
                                if !self.view_definition_mode
                                    && let InSet::List(values) = set
                                {
                                    self.connection
                                        .validate_in_list_early_row_misuse(expr, values)?;
                                }
                                let singleton_subquery = match set {
                                    InSet::List(values) => match values.as_slice() {
                                        [Expr::Subquery(query, _)] => Some(query.as_ref()),
                                        _ => None,
                                    },
                                    InSet::Subquery(query) => Some(query.as_ref()),
                                    InSet::Table(_) => None,
                                };
                                if let Some(query) = singleton_subquery {
                                    stack.push(StructTask::AfterInSubquery { expr, query });
                                    stack.push(StructTask::Select(query));
                                } else {
                                    match set {
                                        InSet::List(values) => {
                                            stack.push(StructTask::AfterInList { expr, values });
                                            for value in values.iter().rev() {
                                                stack.push(StructTask::Expr {
                                                    expr: value,
                                                    named_windows,
                                                });
                                            }
                                        }
                                        InSet::Subquery(_) => {
                                            unreachable!("subquery IN sets are handled above")
                                        }
                                        InSet::Table(name) => {
                                            stack.push(StructTask::Relation(name));
                                        }
                                    }
                                }
                                stack.push(StructTask::ExprWithRowValueCtx {
                                    expr,
                                    named_windows,
                                    row_value_ctx: matches!(expr.as_ref(), Expr::Subquery(_, _)),
                                });
                            }
                            Expr::Like {
                                expr,
                                pattern,
                                op,
                                escape,
                                ..
                            } => {
                                let push = |stack: &mut Vec<StructTask<'a>>, expr: &'a Expr| {
                                    stack.push(StructTask::Expr {
                                        expr,
                                        named_windows,
                                    });
                                };
                                if let Err(err) = self.pattern_operator(*op, escape.is_some()) {
                                    stack.push(StructTask::Refuse(err));
                                    push(&mut stack, pattern);
                                    continue;
                                }
                                push(&mut stack, pattern);
                                push(&mut stack, expr);
                                if let Some(escape) = escape {
                                    push(&mut stack, escape);
                                }
                            }
                            Expr::Case {
                                operand,
                                whens,
                                else_expr,
                                ..
                            } => {
                                let row_value_case = operand.as_deref().is_some_and(|op_expr| {
                                    let width = self.operand_vector_width(op_expr);
                                    width > 1
                                        && whens.iter().all(|(condition, _)| {
                                            self.operand_vector_width(condition) == width
                                        })
                                });
                                if let Some(else_expr) = else_expr {
                                    stack.push(StructTask::Expr {
                                        expr: else_expr,
                                        named_windows,
                                    });
                                }
                                for (condition, value) in whens.iter().rev() {
                                    stack.push(StructTask::Expr {
                                        expr: value,
                                        named_windows,
                                    });
                                    stack.push(StructTask::ExprWithRowValueCtx {
                                        expr: condition,
                                        named_windows,
                                        row_value_ctx: row_value_case
                                            && matches!(condition, Expr::Subquery(..)),
                                    });
                                }
                                if let Some(operand) = operand {
                                    stack.push(StructTask::ExprWithRowValueCtx {
                                        expr: operand,
                                        named_windows,
                                        row_value_ctx: row_value_case
                                            && matches!(operand.as_ref(), Expr::Subquery(..)),
                                    });
                                }
                            }
                            Expr::Subquery(query, _) => {
                                stack.push(StructTask::AfterScalarSubquery(query));
                                stack.push(StructTask::Select(query));
                            }
                            Expr::Exists { subquery, .. } => {
                                stack.push(StructTask::Select(subquery));
                            }
                            Expr::FunctionCall {
                                name,
                                args,
                                distinct,
                                order_by,
                                filter,
                                over,
                                span,
                                ..
                            } => {
                                self.validate_function_call_header_with_name_precedence(
                                    name,
                                    args,
                                    *distinct,
                                    order_by,
                                    filter.as_deref(),
                                    over.as_ref(),
                                    *span,
                                )?;
                                if let Some(window) = over {
                                    let chain = self.over_clause_definitions(window, named_windows)?;
                                    let mut push_win = |w: &'a WindowSpec| {
                                        for term in w.order_by.iter().rev() {
                                            stack.push(StructTask::Expr {
                                                expr: &term.expr,
                                                named_windows,
                                            });
                                        }
                                        for e in w.partition_by.iter().rev() {
                                            stack.push(StructTask::Expr {
                                                expr: e,
                                                named_windows,
                                            });
                                        }
                                    };
                                    push_win(window);
                                    for definition in chain.into_iter().rev() {
                                        push_win(definition);
                                    }
                                }
                                if let Some(filter) = filter {
                                    stack.push(StructTask::Expr {
                                        expr: filter,
                                        named_windows,
                                    });
                                }
                                for term in order_by.iter().rev() {
                                    stack.push(StructTask::Expr {
                                        expr: &term.expr,
                                        named_windows,
                                    });
                                }
                                if let FunctionArgs::List(values) = args {
                                    for value in values.iter().rev() {
                                        stack.push(StructTask::Expr {
                                            expr: value,
                                            named_windows,
                                        });
                                    }
                                }
                            }
                            Expr::RowValue(values, _) => {
                                for value in values.iter().rev() {
                                    stack.push(StructTask::Expr {
                                        expr: value,
                                        named_windows,
                                    });
                                }
                            }
                        }
                    }
                    StructTask::OrderTermCheck {
                        term,
                        index,
                        output_width,
                        columns,
                        ctx,
                        named_windows,
                    } => {
                        if self.order_term_records_ordinal(term, index, output_width)? {
                            continue;
                        }
                        if let Some(cols) = columns
                            && resolve_order_term_idx(&term.expr, cols).is_some()
                        {
                            continue;
                        }
                        if let Some(ctx) = ctx {
                            stack.push(StructTask::OrderExpr {
                                expr: &term.expr,
                                ctx,
                            });
                        } else {
                            stack.push(StructTask::Expr {
                                expr: &term.expr,
                                named_windows,
                            });
                        }
                    }
                    StructTask::OrderExpr { expr, ctx } => {
                        if expr_folds_to_integer_zero_via_and(expr) {
                            continue;
                        }
                        match expr {
                            Expr::Raise { message, .. } => {
                                if let Some(message) = message {
                                    stack.push(StructTask::OrderExpr { expr: message, ctx });
                                }
                            }
                            Expr::BoundOuterValue { .. }
                            | Expr::Literal(_, _)
                            | Expr::Placeholder(_, _) => {}
                            Expr::Column(column, _) => {
                                match validate_join_column_references(
                                    expr,
                                    &ctx.col_map,
                                    ctx.using_skip.as_ref(),
                                    &[],
                                    &ctx.fts5_labels,
                                ) {
                                    Ok(()) => {}
                                    Err(error @ FrankenError::AmbiguousColumn { .. }) => {
                                        return Err(error);
                                    }
                                    Err(FrankenError::NoSuchColumn { .. })
                                        if column.table.is_none()
                                            && ctx.output_aliases.contains(
                                                &column.column.to_ascii_lowercase(),
                                            ) => {}
                                    Err(FrankenError::NoSuchColumn { .. })
                                        if self.order_column_resolves_in_enclosing_select(expr) => {
                                    }
                                    Err(error) => return Err(nested_order_column_error(error)),
                                }
                            }
                            Expr::BinaryOp { left, right, .. }
                            | Expr::JsonAccess {
                                expr: left,
                                path: right,
                                ..
                            } => {
                                stack.push(StructTask::OrderExpr {
                                    expr: right,
                                    ctx: Rc::clone(&ctx),
                                });
                                stack.push(StructTask::OrderExpr { expr: left, ctx });
                            }
                            Expr::UnaryOp { expr, .. }
                            | Expr::IsNull { expr, .. }
                            | Expr::Cast { expr, .. }
                            | Expr::Collate { expr, .. } => {
                                stack.push(StructTask::OrderExpr { expr, ctx });
                            }
                            Expr::Between {
                                expr, low, high, ..
                            } => {
                                stack.push(StructTask::OrderExpr {
                                    expr: high,
                                    ctx: Rc::clone(&ctx),
                                });
                                stack.push(StructTask::OrderExpr {
                                    expr: low,
                                    ctx: Rc::clone(&ctx),
                                });
                                stack.push(StructTask::OrderExpr { expr, ctx });
                            }
                            Expr::In { expr, set, .. } => {
                                if matches!(set, InSet::List(values) if values.is_empty()) {
                                    continue;
                                }
                                match set {
                                    InSet::List(values) => {
                                        for value in values.iter().rev() {
                                            stack.push(StructTask::OrderExpr {
                                                expr: value,
                                                ctx: Rc::clone(&ctx),
                                            });
                                        }
                                    }
                                    InSet::Subquery(query) => {
                                        stack.push(StructTask::Select(query));
                                    }
                                    InSet::Table(name) => {
                                        stack.push(StructTask::Relation(name));
                                    }
                                }
                                stack.push(StructTask::OrderExpr { expr, ctx });
                            }
                            Expr::Like {
                                expr,
                                pattern,
                                op,
                                escape,
                                ..
                            } => {
                                let push = |stack: &mut Vec<StructTask<'a>>, expr: &'a Expr| {
                                    stack.push(StructTask::OrderExpr {
                                        expr,
                                        ctx: Rc::clone(&ctx),
                                    });
                                };
                                if let Err(err) = self.pattern_operator(*op, escape.is_some()) {
                                    stack.push(StructTask::Refuse(err));
                                    push(&mut stack, pattern);
                                    continue;
                                }
                                push(&mut stack, pattern);
                                if *op != LikeOp::Match
                                    || !names_match_table(expr, &ctx.fts5_tables)?
                                {
                                    push(&mut stack, expr);
                                }
                                if let Some(escape) = escape {
                                    push(&mut stack, escape);
                                }
                            }
                            Expr::Case {
                                operand,
                                whens,
                                else_expr,
                                ..
                            } => {
                                if let Some(else_expr) = else_expr {
                                    stack.push(StructTask::OrderExpr {
                                        expr: else_expr,
                                        ctx: Rc::clone(&ctx),
                                    });
                                }
                                for (condition, value) in whens.iter().rev() {
                                    stack.push(StructTask::OrderExpr {
                                        expr: value,
                                        ctx: Rc::clone(&ctx),
                                    });
                                    stack.push(StructTask::OrderExpr {
                                        expr: condition,
                                        ctx: Rc::clone(&ctx),
                                    });
                                }
                                if let Some(operand) = operand {
                                    stack.push(StructTask::OrderExpr { expr: operand, ctx });
                                }
                            }
                            Expr::Subquery(query, _) => {
                                stack.push(StructTask::Select(query));
                            }
                            Expr::Exists { subquery, .. } => {
                                stack.push(StructTask::Select(subquery));
                            }
                            Expr::FunctionCall {
                                name,
                                args,
                                distinct,
                                order_by,
                                filter,
                                over,
                                span,
                                ..
                            } => {
                                self.validate_function_call_header_with_name_precedence(
                                    name,
                                    args,
                                    *distinct,
                                    order_by,
                                    filter.as_deref(),
                                    over.as_ref(),
                                    *span,
                                )?;
                                if let Some(window) = over {
                                    let chain =
                                        self.over_clause_definitions(window, ctx.named_windows)?;
                                    let mut push_win = |w: &'a WindowSpec| {
                                        for term in w.order_by.iter().rev() {
                                            stack.push(StructTask::OrderExpr {
                                                expr: &term.expr,
                                                ctx: Rc::clone(&ctx),
                                            });
                                        }
                                        for e in w.partition_by.iter().rev() {
                                            stack.push(StructTask::OrderExpr {
                                                expr: e,
                                                ctx: Rc::clone(&ctx),
                                            });
                                        }
                                    };
                                    push_win(window);
                                    for definition in chain.into_iter().rev() {
                                        push_win(definition);
                                    }
                                }
                                if let Some(filter) = filter {
                                    stack.push(StructTask::OrderExpr {
                                        expr: filter,
                                        ctx: Rc::clone(&ctx),
                                    });
                                }
                                for term in order_by.iter().rev() {
                                    stack.push(StructTask::OrderExpr {
                                        expr: &term.expr,
                                        ctx: Rc::clone(&ctx),
                                    });
                                }
                                if let FunctionArgs::List(values) = args {
                                    let names_table = is_fts5_aux_function_name(name)
                                        && match values.first() {
                                            Some(first) => {
                                                names_match_table(first, &ctx.fts5_tables)?
                                            }
                                            None => false,
                                        };
                                    for value in
                                        values.iter().skip(usize::from(names_table)).rev()
                                    {
                                        stack.push(StructTask::OrderExpr {
                                            expr: value,
                                            ctx: Rc::clone(&ctx),
                                        });
                                    }
                                }
                            }
                            Expr::RowValue(values, _) => {
                                for value in values.iter().rev() {
                                    stack.push(StructTask::OrderExpr {
                                        expr: value,
                                        ctx: Rc::clone(&ctx),
                                    });
                                }
                            }
                        }
                    }
                    StructTask::Relation(name) => {
                        let Some((scope_index, cte)) = self.visible_cte(name) else {
                            continue;
                        };
                        let key = std::ptr::from_ref(cte);
                        if matches!(
                            self.visits.get(&key),
                            Some(CteCollationVisit::Active | CteCollationVisit::Done)
                        ) {
                            continue;
                        }
                        self.visits.insert(key, CteCollationVisit::Active);
                        let hidden_scopes = self.scopes.split_off(scope_index + 1);
                        let saved_enclosing = std::mem::take(&mut self.enclosing_selects);
                        stack.push(StructTask::FinishCte {
                            cte,
                            key,
                            hidden_scopes,
                            saved_enclosing,
                        });
                        stack.push(StructTask::Select(&cte.query));
                    }
                    StructTask::FinishCte {
                        cte,
                        key,
                        hidden_scopes,
                        saved_enclosing,
                    } => {
                        self.enclosing_selects = saved_enclosing;
                        if !self.view_definition_mode && !cte.columns.is_empty() {
                            let value_count = self.connection.select_result_column_count(
                                &cte.query,
                                &self.visible_ctes(),
                                &mut Vec::new(),
                            );
                            if value_count != cte.columns.len() {
                                self.scopes.extend(hidden_scopes);
                                return Err(FrankenError::FunctionError(format!(
                                    "table {} has {value_count} values for {} columns",
                                    cte.name,
                                    cte.columns.len()
                                )));
                            }
                        }
                        self.scopes.extend(hidden_scopes);
                        self.visits.insert(key, CteCollationVisit::Done);
                    }
                }
            }
            Ok(())
        })();

        self.scopes.truncate(initial_scope_len);
        self.enclosing_selects.truncate(initial_enclosing_len);
        self.semantic_depth = initial_semantic_depth;

        if let Err(order_error) = result {
            if let Some(root_select) = active_order_error_fallback {
                self.connection
                    .validate_simple_select_names_before_order(root_select, self.schema_sql)?;
            }
            return Err(order_error);
        }
        Ok(())
    }

    fn push_noncompound_order_tasks(
        &self,
        select: &'a SelectStatement,
        named_windows: &'a [fsqlite_ast::WindowDef],
        outer_ctes: &[fsqlite_ast::Cte],
        stack: &mut Vec<StructTask<'a>>,
    ) -> Result<()> {
        if select.order_by.is_empty() {
            return Ok(());
        }
        let output_width =
            self.connection
                .select_result_column_count(select, outer_ctes, &mut Vec::new());
        let output_width_i64 = i64::try_from(output_width).unwrap_or(i64::MAX);

        let SelectCore::Select { columns, from, .. } = &select.body.select else {
            stack.push(StructTask::SimpleOrderFinishOrdinals {
                select,
                output_width,
                output_width_i64,
            });
            for (index, term) in select.order_by.iter().enumerate().rev() {
                stack.push(StructTask::OrderTermCheck {
                    term,
                    index,
                    output_width,
                    columns: None,
                    ctx: None,
                    named_windows,
                });
            }
            return Ok(());
        };

        let col_map = from.as_ref().map_or_else(Vec::new, |_| {
            self.connection
                .build_join_col_map_with_outer_ctes(select, outer_ctes)
        });
        let using_skip = from
            .as_ref()
            .map(|_| {
                self.connection
                    .build_join_using_skip_indices_with_outer_ctes(select, outer_ctes)
            })
            .filter(|indices| !indices.is_empty());
        let output_aliases = collect_select_core_result_aliases(&select.body.select);

        let is_aggregate_query = match &select.body.select {
            SelectCore::Select {
                columns,
                from,
                group_by,
                having,
                ..
            } => {
                !group_by.is_empty()
                    || having.is_some()
                    || columns.iter().any(|column| match column {
                        ResultColumn::Expr { expr, .. } => {
                            self.connection.expr_contains_aggregate_with_registry(expr)
                        }
                        ResultColumn::Star | ResultColumn::TableStar(_) => false,
                    })
                    || (from.is_none()
                        && select.order_by.iter().any(|term| {
                            self.connection
                                .expr_contains_aggregate_with_registry(&term.expr)
                        }))
            }
            SelectCore::Values(_) => false,
        };
        if !is_aggregate_query {
            for term in &select.order_by {
                if self
                    .connection
                    .expr_contains_aggregate_with_registry(&term.expr)
                    && (self.enclosing_selects.len() < 2
                        || self.connection.order_term_holds_core_aggregate(
                            &term.expr,
                            &col_map,
                            using_skip.as_ref(),
                            &output_aliases,
                        ))
                {
                    let named = rightmost_bare_aggregate_name(&term.expr)
                        .map_or_else(String::new, |name| format!("{name}()"));
                    return Err(FrankenError::FunctionError(format!(
                        "misuse of aggregate: {named}"
                    )));
                }
            }
        }

        let fts5_sources = from
            .as_ref()
            .map_or_else(Vec::new, |from| self.connection.fts5_sources(from));

        stack.push(StructTask::SimpleOrderFinishOrdinals {
            select,
            output_width,
            output_width_i64,
        });
        let ctx = Rc::new(OrderExprContext {
            named_windows,
            col_map,
            using_skip,
            output_aliases,
            fts5_labels: fts5_sources.iter().map(|(_, label)| *label).collect(),
            fts5_tables: fts5_sources
                .into_iter()
                .map(|(table, label)| MatchTableName {
                    table: table.to_owned(),
                    label: label.to_owned(),
                })
                .collect(),
        });
        for (index, term) in select.order_by.iter().enumerate().rev() {
            stack.push(StructTask::OrderTermCheck {
                term,
                index,
                output_width,
                columns: Some(columns),
                ctx: Some(Rc::clone(&ctx)),
                named_windows,
            });
        }
        Ok(())
    }
}

// ===========================================================================
// 4. Unified iterative collation validation (CteCollationResolver + body + expr)
// ===========================================================================

enum CollationTask<'a> {
    CachedSelect {
        select: &'a SelectStatement,
        use_kind: SubqueryCollationUse,
    },
    CteSelect(&'a SelectStatement),
    CteRestoreScope(usize),
    CteCore(&'a SelectCore),
    CteFrom(&'a FromClause),
    CteSource(&'a TableOrSubquery),
    CteExpr(&'a Expr),
    CteWindow(&'a WindowSpec),
    CteFinish {
        key: *const fsqlite_ast::Cte,
        hidden_scopes: Vec<&'a [fsqlite_ast::Cte]>,
    },
    CteResetRoot {
        saved_scopes: Vec<&'a [fsqlite_ast::Cte]>,
        saved_visits: HashMap<*const fsqlite_ast::Cte, CteCollationVisit>,
    },
    BodySelect {
        select: &'a SelectStatement,
        use_kind: SubqueryCollationUse,
    },
    BodySelectPostBoundaries {
        select: &'a SelectStatement,
        use_kind: SubqueryCollationUse,
    },
    BodyCoreBoundaries {
        core: &'a SelectCore,
        use_kind: SubqueryCollationUse,
    },
    BodyCoreBoundariesPostFrom {
        core: &'a SelectCore,
        use_kind: SubqueryCollationUse,
    },
    BodyValuesFirstRowWinners(&'a [Expr]),
    BodyCoreConsumers {
        core: &'a SelectCore,
        use_kind: SubqueryCollationUse,
    },
    BodyFrom(&'a FromClause),
    BodySource(&'a TableOrSubquery),
    BodyExpr(&'a Expr),
    BodyExprBoundary(&'a Expr),
    BodyDirectSubquery(&'a Expr),
    BodyCheckBinaryComparison(&'a Expr, &'a Expr),
    BodyCheckInSubqueryComparison(&'a Expr, &'a SelectStatement),
    ExistsProjAgg(&'a Expr),
    ResultCollationMetadata(&'a SelectStatement),
}

pub(super) fn validate_select_collation_consumers_cached_iter(
    connection: &Connection,
    select: &SelectStatement,
    use_kind: SubqueryCollationUse,
    registry: &CollationRegistry,
    cache: &mut CollationConsumerVisitCache,
) -> Result<()> {
    run_collation_tasks_iter(
        connection,
        registry,
        cache,
        vec![CollationTask::CachedSelect { select, use_kind }],
    )
}

pub(super) fn validate_expr_collation_consumers_cached_iter(
    connection: &Connection,
    expr: &Expr,
    registry: &CollationRegistry,
    cache: &mut CollationConsumerVisitCache,
) -> Result<()> {
    run_collation_tasks_iter(
        connection,
        registry,
        cache,
        vec![CollationTask::BodyExpr(expr)],
    )
}

pub(super) fn validate_expr_collation_boundary_cached_iter(
    connection: &Connection,
    expr: &Expr,
    registry: &CollationRegistry,
    cache: &mut CollationConsumerVisitCache,
) -> Result<()> {
    run_collation_tasks_iter(
        connection,
        registry,
        cache,
        vec![CollationTask::BodyExprBoundary(expr)],
    )
}

#[allow(clippy::too_many_lines)]
fn run_collation_tasks_iter<'a>(
    connection: &Connection,
    registry: &CollationRegistry,
    cache: &mut CollationConsumerVisitCache,
    mut stack: Vec<CollationTask<'a>>,
) -> Result<()> {
    let mut scopes: Vec<&'a [fsqlite_ast::Cte]> = Vec::new();
    let mut visits: HashMap<*const fsqlite_ast::Cte, CteCollationVisit> = HashMap::new();
    let mut steps = 0_usize;

    while let Some(task) = stack.pop() {
        connection.checkpoint_bounded_work(&mut steps)?;
        match task {
            CollationTask::CteRestoreScope(depth) => {
                scopes.truncate(depth);
            }
            CollationTask::CteResetRoot {
                saved_scopes,
                saved_visits,
            } => {
                scopes = saved_scopes;
                visits = saved_visits;
            }
            CollationTask::CteFinish { key, hidden_scopes } => {
                scopes.extend(hidden_scopes);
                visits.insert(key, CteCollationVisit::Done);
            }
            CollationTask::ResultCollationMetadata(select) => {
                validate_select_result_collation_metadata(connection, select, registry)?;
            }
            CollationTask::BodyCheckBinaryComparison(left, right) => {
                validate_binary_comparison_collation(left, right, registry)?;
            }
            CollationTask::BodyCheckInSubqueryComparison(expr, subquery) => {
                validate_in_subquery_comparison_collations(expr, subquery, registry)?;
            }
            CollationTask::CachedSelect { select, use_kind } => {
                stack.push(CollationTask::BodySelect { select, use_kind });
                if !cache.cte_validated.contains(&std::ptr::from_ref(select)) {
                    let saved_scopes = std::mem::take(&mut scopes);
                    let saved_visits = std::mem::take(&mut visits);
                    stack.push(CollationTask::CteResetRoot {
                        saved_scopes,
                        saved_visits,
                    });
                    stack.push(CollationTask::CteSelect(select));
                }
            }
            CollationTask::CteSelect(select) => {
                if !cache.cte_validated.insert(std::ptr::from_ref(select)) {
                    continue;
                }
                let scope_depth = scopes.len();
                if let Some(with) = &select.with {
                    stack.push(CollationTask::CteRestoreScope(scope_depth));
                    scopes.push(&with.ctes);
                }
                if let Some(limit) = &select.limit {
                    if let Some(offset) = &limit.offset {
                        stack.push(CollationTask::CteExpr(offset));
                    }
                    stack.push(CollationTask::CteExpr(&limit.limit));
                }
                for term in select.order_by.iter().rev() {
                    stack.push(CollationTask::CteExpr(&term.expr));
                }
                for (_, core) in select.body.compounds.iter().rev() {
                    stack.push(CollationTask::CteCore(core));
                }
                stack.push(CollationTask::CteCore(&select.body.select));
            }
            CollationTask::CteCore(core) => match core {
                SelectCore::Values(rows) => {
                    for expr in rows.iter().flatten().rev() {
                        stack.push(CollationTask::CteExpr(expr));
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
                        stack.push(CollationTask::CteWindow(&window.spec));
                    }
                    if let Some(predicate) = having {
                        stack.push(CollationTask::CteExpr(predicate));
                    }
                    for expr in group_by.iter().rev() {
                        stack.push(CollationTask::CteExpr(expr));
                    }
                    if let Some(predicate) = where_clause {
                        stack.push(CollationTask::CteExpr(predicate));
                    }
                    for column in columns.iter().rev() {
                        if let ResultColumn::Expr { expr, .. } = column {
                            stack.push(CollationTask::CteExpr(expr));
                        }
                    }
                    if let Some(from) = from {
                        stack.push(CollationTask::CteFrom(from));
                    }
                }
            },
            CollationTask::CteFrom(from) => {
                // Original: joins in rev, then source, then join ONs in forward order.
                for join in from.joins.iter().rev() {
                    if let Some(JoinConstraint::On(expr)) = &join.constraint {
                        stack.push(CollationTask::CteExpr(expr));
                    }
                }
                stack.push(CollationTask::CteSource(&from.source));
                for join in &from.joins {
                    stack.push(CollationTask::CteSource(&join.table));
                }
            }
            CollationTask::CteSource(source) => match source {
                TableOrSubquery::Table { name, .. } => {
                    if name.schema.is_none()
                        && let Some((scope_index, cte)) = scopes
                            .iter()
                            .enumerate()
                            .rev()
                            .find_map(|(idx, scope)| {
                                scope
                                    .iter()
                                    .find(|c| c.name.eq_ignore_ascii_case(&name.name))
                                    .map(|c| (idx, c))
                            })
                    {
                        let key = std::ptr::from_ref(cte);
                        if !matches!(
                            visits.get(&key),
                            Some(CteCollationVisit::Active | CteCollationVisit::Done)
                        ) {
                            visits.insert(key, CteCollationVisit::Active);
                            let hidden_scopes = scopes.split_off(scope_index + 1);
                            stack.push(CollationTask::CteFinish { key, hidden_scopes });
                            stack.push(CollationTask::BodySelect {
                                select: &cte.query,
                                use_kind: SubqueryCollationUse::Scalar,
                            });
                            stack.push(CollationTask::CteSelect(&cte.query));
                            stack.push(CollationTask::ResultCollationMetadata(&cte.query));
                        }
                    }
                }
                TableOrSubquery::Subquery { query, .. } => {
                    stack.push(CollationTask::BodySelect {
                        select: query,
                        use_kind: SubqueryCollationUse::Scalar,
                    });
                    stack.push(CollationTask::CteSelect(query));
                    stack.push(CollationTask::ResultCollationMetadata(query));
                }
                TableOrSubquery::TableFunction { args, .. } => {
                    for arg in args.iter().rev() {
                        stack.push(CollationTask::CteExpr(arg));
                    }
                }
                TableOrSubquery::ParenJoin(from) => {
                    stack.push(CollationTask::CteFrom(from));
                }
            },
            CollationTask::CteWindow(window) => {
                if let Some(frame) = &window.frame {
                    if let Some(FrameBound::Preceding(e) | FrameBound::Following(e)) = &frame.end {
                        stack.push(CollationTask::CteExpr(e));
                    }
                    if let FrameBound::Preceding(e) | FrameBound::Following(e) = &frame.start {
                        stack.push(CollationTask::CteExpr(e));
                    }
                }
                for term in window.order_by.iter().rev() {
                    stack.push(CollationTask::CteExpr(&term.expr));
                }
                for expr in window.partition_by.iter().rev() {
                    stack.push(CollationTask::CteExpr(expr));
                }
            }
            CollationTask::CteExpr(expr) => {
                if expr_folds_to_integer_zero_via_and(expr) {
                    continue;
                }
                match expr {
                    Expr::Raise { message, .. } => {
                        if let Some(message) = message {
                            stack.push(CollationTask::CteExpr(message));
                        }
                    }
                    Expr::BoundOuterValue { .. }
                    | Expr::Literal(_, _)
                    | Expr::Column(_, _)
                    | Expr::Placeholder(_, _) => {}
                    Expr::BinaryOp { left, right, .. }
                    | Expr::JsonAccess {
                        expr: left,
                        path: right,
                        ..
                    } => {
                        stack.push(CollationTask::CteExpr(right));
                        stack.push(CollationTask::CteExpr(left));
                    }
                    Expr::UnaryOp { expr, .. }
                    | Expr::IsNull { expr, .. }
                    | Expr::Cast { expr, .. }
                    | Expr::Collate { expr, .. } => {
                        stack.push(CollationTask::CteExpr(expr));
                    }
                    Expr::Between {
                        expr, low, high, ..
                    } => {
                        stack.push(CollationTask::CteExpr(high));
                        stack.push(CollationTask::CteExpr(low));
                        stack.push(CollationTask::CteExpr(expr));
                    }
                    Expr::In { expr, set, .. } => {
                        if matches!(set, InSet::List(values) if values.is_empty()) {
                            continue;
                        }
                        match set {
                            InSet::List(values) => {
                                for value in values.iter().rev() {
                                    stack.push(CollationTask::CteExpr(value));
                                }
                            }
                            InSet::Subquery(query) => {
                                stack.push(CollationTask::BodySelect {
                                    select: query,
                                    use_kind: SubqueryCollationUse::InRhs,
                                });
                                stack.push(CollationTask::CteSelect(query));
                            }
                            InSet::Table(name) => {
                                if name.schema.is_none()
                                    && let Some((scope_index, cte)) = scopes
                                        .iter()
                                        .enumerate()
                                        .rev()
                                        .find_map(|(idx, scope)| {
                                            scope
                                                .iter()
                                                .find(|c| c.name.eq_ignore_ascii_case(&name.name))
                                                .map(|c| (idx, c))
                                        })
                                {
                                    let key = std::ptr::from_ref(cte);
                                    if !matches!(
                                        visits.get(&key),
                                        Some(CteCollationVisit::Active | CteCollationVisit::Done)
                                    ) {
                                        visits.insert(key, CteCollationVisit::Active);
                                        let hidden_scopes = scopes.split_off(scope_index + 1);
                                        stack.push(CollationTask::CteFinish { key, hidden_scopes });
                                        stack.push(CollationTask::BodySelect {
                                            select: &cte.query,
                                            use_kind: SubqueryCollationUse::Scalar,
                                        });
                                        stack.push(CollationTask::CteSelect(&cte.query));
                                        stack.push(CollationTask::ResultCollationMetadata(
                                            &cte.query,
                                        ));
                                    }
                                }
                            }
                        }
                        stack.push(CollationTask::CteExpr(expr));
                    }
                    Expr::Like {
                        expr,
                        pattern,
                        escape,
                        ..
                    } => {
                        if let Some(escape) = escape {
                            stack.push(CollationTask::CteExpr(escape));
                        }
                        stack.push(CollationTask::CteExpr(pattern));
                        stack.push(CollationTask::CteExpr(expr));
                    }
                    Expr::Case {
                        operand,
                        whens,
                        else_expr,
                        ..
                    } => {
                        if let Some(else_expr) = else_expr {
                            stack.push(CollationTask::CteExpr(else_expr));
                        }
                        for (condition, value) in whens.iter().rev() {
                            stack.push(CollationTask::CteExpr(value));
                            stack.push(CollationTask::CteExpr(condition));
                        }
                        if let Some(operand) = operand {
                            stack.push(CollationTask::CteExpr(operand));
                        }
                    }
                    Expr::Subquery(query, _) => {
                        stack.push(CollationTask::BodySelect {
                            select: query,
                            use_kind: SubqueryCollationUse::Scalar,
                        });
                        stack.push(CollationTask::CteSelect(query));
                    }
                    Expr::Exists { subquery, .. } => {
                        stack.push(CollationTask::BodySelect {
                            select: subquery,
                            use_kind: SubqueryCollationUse::Exists,
                        });
                        stack.push(CollationTask::CteSelect(subquery));
                    }
                    Expr::FunctionCall {
                        args,
                        order_by,
                        filter,
                        over,
                        ..
                    } => {
                        if let Some(window) = over {
                            stack.push(CollationTask::CteWindow(window));
                        }
                        if let Some(filter) = filter {
                            stack.push(CollationTask::CteExpr(filter));
                        }
                        for term in order_by.iter().rev() {
                            stack.push(CollationTask::CteExpr(&term.expr));
                        }
                        if let FunctionArgs::List(values) = args {
                            for value in values.iter().rev() {
                                stack.push(CollationTask::CteExpr(value));
                            }
                        }
                    }
                    Expr::RowValue(values, _) => {
                        for value in values.iter().rev() {
                            stack.push(CollationTask::CteExpr(value));
                        }
                    }
                }
            }
            CollationTask::BodySelect { select, use_kind } => {
                if !cache
                    .body_validated
                    .insert((std::ptr::from_ref(select), use_kind))
                {
                    continue;
                }
                stack.push(CollationTask::BodySelectPostBoundaries { select, use_kind });
                for (_, core) in select.body.compounds.iter().rev() {
                    stack.push(CollationTask::BodyCoreBoundaries { core, use_kind });
                }
                stack.push(CollationTask::BodyCoreBoundaries {
                    core: &select.body.select,
                    use_kind,
                });
            }
            CollationTask::BodySelectPostBoundaries { select, use_kind } => {
                validate_compound_set_collations(connection, select, registry)?;
                let compound_order_validated = !select.body.compounds.is_empty()
                    && matches!(
                        use_kind,
                        SubqueryCollationUse::Scalar | SubqueryCollationUse::InRhs
                    );
                if compound_order_validated {
                    validate_compound_order_collations(connection, select, registry, cache)?;
                }

                // Push consumers + limit first (LIFO: they run AFTER order_by boundaries below).
                if let Some(limit) = &select.limit {
                    if let Some(offset) = &limit.offset {
                        stack.push(CollationTask::BodyExpr(offset));
                    }
                    stack.push(CollationTask::BodyExpr(&limit.limit));
                }
                for (_, core) in select.body.compounds.iter().rev() {
                    stack.push(CollationTask::BodyCoreConsumers { core, use_kind });
                }
                stack.push(CollationTask::BodyCoreConsumers {
                    core: &select.body.select,
                    use_kind,
                });

                match (&select.body.select, use_kind) {
                    (
                        SelectCore::Select {
                            columns,
                            from,
                            windows,
                            ..
                        },
                        SubqueryCollationUse::Scalar | SubqueryCollationUse::InRhs,
                    ) if !compound_order_validated => {
                        let named_windows = windows
                            .iter()
                            .map(|window| (window.name.to_ascii_uppercase(), &window.spec))
                            .collect::<Vec<_>>();
                        for term in select.order_by.iter().rev() {
                            if from.is_none() {
                                let resolved = connection.resolve_fromless_aliases(
                                    &term.expr, columns, false, "ORDER BY",
                                )?;
                                validate_expr_collation_boundary_cached_iter(
                                    connection, &resolved, registry, cache,
                                )?;
                                validate_used_window_collation_boundaries(
                                    connection,
                                    &resolved,
                                    &named_windows,
                                    registry,
                                    cache,
                                )?;
                            } else {
                                let expr = select_order_collation_expr(&term.expr, columns);
                                validate_expr_collation_boundary_cached_iter(
                                    connection, expr, registry, cache,
                                )?;
                                validate_used_window_collation_boundaries(
                                    connection,
                                    expr,
                                    &named_windows,
                                    registry,
                                    cache,
                                )?;
                            }
                        }
                    }
                    (
                        SelectCore::Values(_),
                        SubqueryCollationUse::Scalar | SubqueryCollationUse::InRhs,
                    ) if !compound_order_validated => {
                        for term in select.order_by.iter().rev() {
                            validate_expr_collation_boundary_cached_iter(
                                connection, &term.expr, registry, cache,
                            )?;
                            validate_used_window_collation_boundaries(
                                connection, &term.expr, &[], registry, cache,
                            )?;
                        }
                    }
                    (SelectCore::Select { windows, .. }, SubqueryCollationUse::Exists) => {
                        let named_windows = windows
                            .iter()
                            .map(|window| (window.name.to_ascii_uppercase(), &window.spec))
                            .collect::<Vec<_>>();
                        for term in &select.order_by {
                            validate_used_window_collation_boundaries(
                                connection,
                                &term.expr,
                                &named_windows,
                                registry,
                                cache,
                            )?;
                        }
                    }
                    (SelectCore::Values(_), SubqueryCollationUse::Exists) => {
                        for term in &select.order_by {
                            validate_used_window_collation_boundaries(
                                connection, &term.expr, &[], registry, cache,
                            )?;
                        }
                    }
                    (
                        SelectCore::Select { .. } | SelectCore::Values(_),
                        SubqueryCollationUse::Scalar | SubqueryCollationUse::InRhs,
                    ) => {}
                }
            }
            CollationTask::BodyCoreBoundaries { core, use_kind } => match core {
                SelectCore::Values(rows) => {
                    if use_kind == SubqueryCollationUse::Exists {
                        for expr in rows.iter().flatten().rev() {
                            stack.push(CollationTask::ExistsProjAgg(expr));
                            // Window boundaries in Values have no named windows; check inline if needed.
                            if expr_has_window_function(expr) {
                                validate_used_window_collation_boundaries(
                                    connection, expr, &[], registry, cache,
                                )?;
                            }
                        }
                    }
                }
                SelectCore::Select { from, .. } => {
                    stack.push(CollationTask::BodyCoreBoundariesPostFrom { core, use_kind });
                    if let Some(from_clause) = from {
                        stack.push(CollationTask::BodyFrom(from_clause));
                    }
                }
            },
            CollationTask::BodyCoreBoundariesPostFrom { core, use_kind } => {
                if let SelectCore::Select {
                    distinct,
                    columns,
                    from,
                    where_clause,
                    group_by,
                    having,
                    windows,
                } = core
                {
                    let has_any_windows = !windows.is_empty()
                        || group_by.iter().any(expr_has_window_function)
                        || where_clause.as_deref().is_some_and(expr_has_window_function)
                        || having.as_deref().is_some_and(expr_has_window_function)
                        || columns.iter().any(|c| {
                            matches!(c, ResultColumn::Expr { expr, .. } if expr_has_window_function(expr))
                        });
                    let named_windows = if has_any_windows {
                        windows
                            .iter()
                            .map(|w| (w.name.to_ascii_uppercase(), &w.spec))
                            .collect::<Vec<_>>()
                    } else {
                        Vec::new()
                    };
                    for expr in group_by.iter().rev() {
                        if from.is_none() {
                            let resolved =
                                connection.resolve_fromless_group_expr_with_aliases(expr, columns)?;
                            if has_any_windows {
                                validate_used_window_collation_boundaries(
                                    connection,
                                    &resolved,
                                    &named_windows,
                                    registry,
                                    cache,
                                )?;
                            }
                            validate_expr_collation_boundary_cached_iter(
                                connection, &resolved, registry, cache,
                            )?;
                        } else {
                            if has_any_windows {
                                validate_used_window_collation_boundaries(
                                    connection,
                                    expr,
                                    &named_windows,
                                    registry,
                                    cache,
                                )?;
                            }
                            validate_expr_collation_boundary_cached_iter(
                                connection, expr, registry, cache,
                            )?;
                        }
                    }
                    if let Some(predicate) = where_clause
                        && has_any_windows
                    {
                        validate_used_window_collation_boundaries(
                            connection,
                            predicate,
                            &named_windows,
                            registry,
                            cache,
                        )?;
                    }
                    if use_kind == SubqueryCollationUse::Exists {
                        for column in columns {
                            if let ResultColumn::Expr { expr, .. } = column {
                                if has_any_windows {
                                    validate_used_window_collation_boundaries(
                                        connection,
                                        expr,
                                        &named_windows,
                                        registry,
                                        cache,
                                    )?;
                                }
                                validate_exists_projection_agg_iter(
                                    connection, expr, registry, cache,
                                )?;
                            }
                        }
                    } else if *distinct == Distinctness::Distinct {
                        for column in columns.iter().rev() {
                            if let ResultColumn::Expr { expr, .. } = column {
                                validate_expr_collation_winner(expr, registry)?;
                                if has_any_windows {
                                    validate_used_window_collation_boundaries(
                                        connection,
                                        expr,
                                        &named_windows,
                                        registry,
                                        cache,
                                    )?;
                                }
                            }
                        }
                    }
                    if let Some(predicate) = having
                        && has_any_windows
                    {
                        validate_used_window_collation_boundaries(
                            connection,
                            predicate,
                            &named_windows,
                            registry,
                            cache,
                        )?;
                    }
                }
            }
            CollationTask::BodyValuesFirstRowWinners(first_row) => {
                for expr in first_row.iter().rev() {
                    validate_expr_collation_winner(expr, registry)?;
                }
            }
            CollationTask::BodyCoreConsumers { core, use_kind } => match core {
                SelectCore::Values(rows) => {
                    if use_kind != SubqueryCollationUse::Exists {
                        if rows.len() > 1
                            && let Some(first_row) = rows.first()
                        {
                            stack.push(CollationTask::BodyValuesFirstRowWinners(first_row));
                        }
                        for expr in rows.iter().flatten().rev() {
                            if expr_has_window_function(expr) {
                                validate_used_window_collation_boundaries(
                                    connection, expr, &[], registry, cache,
                                )?;
                            }
                            stack.push(CollationTask::BodyExpr(expr));
                        }
                    }
                }
                SelectCore::Select {
                    distinct,
                    columns,
                    where_clause,
                    having,
                    windows,
                    ..
                } => {
                    if use_kind != SubqueryCollationUse::Exists
                        && *distinct != Distinctness::Distinct
                        && columns.iter().any(|c| {
                            matches!(c, ResultColumn::Expr { expr, .. } if expr_has_window_function(expr))
                        })
                    {
                        let named_windows = windows
                            .iter()
                            .map(|w| (w.name.to_ascii_uppercase(), &w.spec))
                            .collect::<Vec<_>>();
                        for column in columns {
                            if let ResultColumn::Expr { expr, .. } = column {
                                validate_used_window_collation_boundaries(
                                    connection,
                                    expr,
                                    &named_windows,
                                    registry,
                                    cache,
                                )?;
                            }
                        }
                    }
                    if let Some(predicate) = having {
                        stack.push(CollationTask::BodyExpr(predicate));
                    }
                    if use_kind != SubqueryCollationUse::Exists {
                        for column in columns.iter().rev() {
                            if let ResultColumn::Expr { expr, .. } = column {
                                stack.push(CollationTask::BodyExpr(expr));
                            }
                        }
                    }
                    if let Some(predicate) = where_clause {
                        stack.push(CollationTask::BodyExpr(predicate));
                    }
                }
            },
            CollationTask::BodyFrom(from) => {
                for join in from.joins.iter().rev() {
                    if let Some(JoinConstraint::On(expr)) = &join.constraint {
                        stack.push(CollationTask::BodyExpr(expr));
                    }
                }
                stack.push(CollationTask::BodySource(&from.source));
                for join in &from.joins {
                    stack.push(CollationTask::BodySource(&join.table));
                }
            }
            CollationTask::BodySource(source) => match source {
                TableOrSubquery::Table { .. } => {}
                TableOrSubquery::Subquery { query, .. } => {
                    stack.push(CollationTask::CachedSelect {
                        select: query,
                        use_kind: SubqueryCollationUse::Scalar,
                    });
                    stack.push(CollationTask::ResultCollationMetadata(query));
                }
                TableOrSubquery::TableFunction { args, .. } => {
                    for arg in args.iter().rev() {
                        stack.push(CollationTask::BodyExpr(arg));
                    }
                }
                TableOrSubquery::ParenJoin(from) => {
                    stack.push(CollationTask::BodyFrom(from));
                }
            },
            CollationTask::BodyDirectSubquery(expr) => match expr {
                Expr::Subquery(select, _) => {
                    stack.push(CollationTask::CachedSelect {
                        select,
                        use_kind: SubqueryCollationUse::Scalar,
                    });
                }
                Expr::Exists { subquery, .. } => {
                    stack.push(CollationTask::CachedSelect {
                        select: subquery,
                        use_kind: SubqueryCollationUse::Exists,
                    });
                }
                _ => {}
            },
            CollationTask::BodyExprBoundary(expr) => {
                validate_expr_collation_winner(expr, registry)?;
                stack.push(CollationTask::BodyExpr(expr));
            }
            CollationTask::BodyExpr(expr) => {
                if expr_folds_to_integer_zero_via_and(expr) {
                    continue;
                }
                match expr {
                    Expr::BoundOuterValue { .. }
                    | Expr::Literal(_, _)
                    | Expr::Column(_, _)
                    | Expr::Placeholder(_, _) => {}
                    Expr::Raise { message, .. } => {
                        if let Some(m) = message.as_deref() {
                            stack.push(CollationTask::BodyExpr(m));
                        }
                    }
                    Expr::BinaryOp {
                        left, op, right, ..
                    } => {
                        stack.push(CollationTask::BodyExpr(right));
                        stack.push(CollationTask::BodyExpr(left));
                        if binary_op_consumes_collation(*op) && op.truth_test(right).is_none() {
                            stack.push(CollationTask::BodyCheckBinaryComparison(left, right));
                            stack.push(CollationTask::BodyDirectSubquery(right));
                            stack.push(CollationTask::BodyDirectSubquery(left));
                        }
                    }
                    Expr::UnaryOp { expr, .. }
                    | Expr::IsNull { expr, .. }
                    | Expr::Cast { expr, .. }
                    | Expr::Collate { expr, .. } => {
                        stack.push(CollationTask::BodyExpr(expr));
                    }
                    Expr::Between {
                        expr, low, high, ..
                    } => {
                        stack.push(CollationTask::BodyExpr(high));
                        stack.push(CollationTask::BodyCheckBinaryComparison(expr, high));
                        stack.push(CollationTask::BodyDirectSubquery(high));
                        stack.push(CollationTask::BodyExpr(low));
                        stack.push(CollationTask::BodyExpr(expr));
                        stack.push(CollationTask::BodyCheckBinaryComparison(expr, low));
                        stack.push(CollationTask::BodyDirectSubquery(low));
                        stack.push(CollationTask::BodyDirectSubquery(expr));
                    }
                    Expr::In { expr, set, .. } => {
                        let singleton_subquery = match set {
                            InSet::Subquery(sub) => Some(sub.as_ref()),
                            InSet::List(values) => match values.as_slice() {
                                [Expr::Subquery(sub, _)] => Some(sub.as_ref()),
                                _ => None,
                            },
                            InSet::Table(_) => None,
                        };
                        if let Some(subquery) = singleton_subquery {
                            let multirow_values = matches!(
                                &subquery.body.select,
                                SelectCore::Values(rows) if rows.len() > 1
                            );
                            stack.push(CollationTask::BodyCheckInSubqueryComparison(
                                expr, subquery,
                            ));
                            if !multirow_values {
                                stack.push(CollationTask::CachedSelect {
                                    select: subquery,
                                    use_kind: SubqueryCollationUse::InRhs,
                                });
                            }
                            stack.push(CollationTask::BodyExpr(expr));
                            if multirow_values {
                                stack.push(CollationTask::CachedSelect {
                                    select: subquery,
                                    use_kind: SubqueryCollationUse::InRhs,
                                });
                            }
                            continue;
                        }
                        if matches!(set, InSet::List(values) if values.is_empty()) {
                            continue;
                        }
                        match set {
                            InSet::List(values) => {
                                validate_in_list_membership_collations(
                                    connection, expr, values, registry,
                                )?;
                                for value in values.iter().rev() {
                                    stack.push(CollationTask::BodyExpr(value));
                                }
                                stack.push(CollationTask::BodyExpr(expr));
                            }
                            InSet::Subquery(_) => {
                                unreachable!("subquery IN handled above")
                            }
                            InSet::Table(_) => {
                                stack.push(CollationTask::BodyExpr(expr));
                            }
                        }
                    }
                    Expr::Like {
                        expr,
                        pattern,
                        escape,
                        ..
                    } => {
                        if let Some(escape) = escape {
                            stack.push(CollationTask::BodyExpr(escape));
                        }
                        stack.push(CollationTask::BodyExpr(expr));
                        stack.push(CollationTask::BodyExpr(pattern));
                    }
                    Expr::Case {
                        operand,
                        whens,
                        else_expr,
                        ..
                    } => {
                        if let Some(else_expr) = else_expr {
                            stack.push(CollationTask::BodyExpr(else_expr));
                        }
                        if let Some(operand) = operand {
                            for (index, (condition, value)) in whens.iter().enumerate().rev() {
                                stack.push(CollationTask::BodyExpr(value));
                                stack.push(CollationTask::BodyExpr(condition));
                                if index != 0 {
                                    stack.push(CollationTask::BodyCheckBinaryComparison(
                                        operand, condition,
                                    ));
                                    stack.push(CollationTask::BodyDirectSubquery(condition));
                                }
                            }
                            stack.push(CollationTask::BodyExpr(operand));
                            if let Some((first_condition, _)) = whens.first() {
                                stack.push(CollationTask::BodyCheckBinaryComparison(
                                    operand,
                                    first_condition,
                                ));
                                stack.push(CollationTask::BodyDirectSubquery(first_condition));
                                stack.push(CollationTask::BodyDirectSubquery(operand));
                            }
                        } else {
                            for (condition, value) in whens.iter().rev() {
                                stack.push(CollationTask::BodyExpr(value));
                                stack.push(CollationTask::BodyExpr(condition));
                            }
                        }
                    }
                    Expr::FunctionCall {
                        name,
                        args,
                        distinct,
                        order_by,
                        filter,
                        over,
                        ..
                    } => {
                        let unary_min_or_max = matches!(args, FunctionArgs::List(values) if values.len() == 1)
                            && (name.eq_ignore_ascii_case("min")
                                || name.eq_ignore_ascii_case("max"))
                            && selected_function_is_builtin(connection, name, args, over.as_ref());
                        // Original order:
                        // 1. if !unary_min_or_max: order_by.iter().rev() -> BodyExprBoundary
                        // 2. if args is List: if *distinct -> BodyExprBoundary each; if consumes -> validate_function_argument_collation
                        // 3. filter -> BodyExpr
                        // 4. args -> BodyExpr
                        // Note: validate_function_argument_collation runs AFTER order_by and distinct boundaries!
                        // Wait: if we push args/filter first, then run steps 1-2? If order_by has a subquery,
                        // running step 1 via stack requires checking step 2 after step 1. Let's push step 4, step 3,
                        // then check step 2 after step 1 via an inline check when order_by/distinct are empty (99.9% case)
                        // or handle via stack:
                        if let FunctionArgs::List(values) = args {
                            for value in values.iter().rev() {
                                stack.push(CollationTask::BodyExpr(value));
                            }
                        }
                        if let Some(filter) = filter {
                            stack.push(CollationTask::BodyExpr(filter));
                        }
                        if let FunctionArgs::List(values) = args {
                            // Stock's min() and max() aggregates compare under
                            // their argument's collation (SQLITE_FUNC_NEEDCOLL),
                            // so coding one looks it up; a window call is
                            // checked with its window (bd-0v5x2).
                            if (unary_min_or_max && over.is_none())
                                || function_consumes_argument_collation(
                                    connection,
                                    name,
                                    args,
                                    over.as_ref(),
                                )
                            {
                                // Validate after distinct/order_by boundaries if any; when neither
                                // is present (almost always), validate immediately.
                                if !*distinct && (unary_min_or_max || order_by.is_empty()) {
                                    validate_function_argument_collation(
                                        connection, values, registry,
                                    )?;
                                } else {
                                    // Order_by and distinct boundaries are pushed on top; validate
                                    // argument collations right before filter/args by running them
                                    // synchronously if they have no subqueries, else via stack.
                                    if !unary_min_or_max {
                                        for term in order_by.iter().rev() {
                                            validate_expr_collation_boundary_cached_iter(
                                                connection,
                                                &term.expr,
                                                registry,
                                                cache,
                                            )?;
                                        }
                                    }
                                    if *distinct {
                                        for value in values {
                                            validate_expr_collation_boundary_cached_iter(
                                                connection, value, registry, cache,
                                            )?;
                                        }
                                    }
                                    validate_function_argument_collation(
                                        connection, values, registry,
                                    )?;
                                    continue;
                                }
                            }
                            if *distinct {
                                for value in values.iter().rev() {
                                    stack.push(CollationTask::BodyExprBoundary(value));
                                }
                            }
                        }
                        if !unary_min_or_max {
                            // Original `order_by.iter().rev()` -> LIFO push forward!
                            for term in order_by {
                                stack.push(CollationTask::BodyExprBoundary(&term.expr));
                            }
                        }
                    }
                    Expr::Subquery(subquery, _) => {
                        stack.push(CollationTask::CachedSelect {
                            select: subquery,
                            use_kind: SubqueryCollationUse::Scalar,
                        });
                    }
                    Expr::Exists { subquery, .. } => {
                        stack.push(CollationTask::CachedSelect {
                            select: subquery,
                            use_kind: SubqueryCollationUse::Exists,
                        });
                    }
                    Expr::JsonAccess {
                        expr, path, arrow, ..
                    } => {
                        if connection
                            .func_registry
                            .borrow()
                            .scalar_consumes_argument_collation(
                                json_access_function_name(*arrow),
                                2,
                            )
                            .unwrap_or(false)
                        {
                            validate_function_argument_collation(
                                connection,
                                [expr.as_ref(), path.as_ref()],
                                registry,
                            )?;
                        }
                        stack.push(CollationTask::BodyExpr(path));
                        stack.push(CollationTask::BodyExpr(expr));
                    }
                    Expr::RowValue(values, _) => {
                        for value in values.iter().rev() {
                            stack.push(CollationTask::BodyExpr(value));
                        }
                    }
                }
            }
            CollationTask::ExistsProjAgg(expr) => {
                if expr_folds_to_integer_zero_via_and(expr) {
                    continue;
                }
                match expr {
                    Expr::FunctionCall {
                        name,
                        args,
                        order_by,
                        filter,
                        over,
                        ..
                    } => {
                        let is_aggregate = over.is_none()
                            && is_current_aggregate_or_json_fn(name, args)
                            && !is_scalar_max_min(name, args);
                        if is_aggregate {
                            stack.push(CollationTask::BodyExpr(expr));
                            continue;
                        }
                        if let Some(filter) = filter {
                            stack.push(CollationTask::ExistsProjAgg(filter));
                        }
                        for term in order_by.iter().rev() {
                            stack.push(CollationTask::ExistsProjAgg(&term.expr));
                        }
                        if let FunctionArgs::List(values) = args {
                            for value in values.iter().rev() {
                                stack.push(CollationTask::ExistsProjAgg(value));
                            }
                        }
                    }
                    Expr::BinaryOp { left, right, .. }
                    | Expr::JsonAccess {
                        expr: left,
                        path: right,
                        ..
                    } => {
                        stack.push(CollationTask::ExistsProjAgg(right));
                        stack.push(CollationTask::ExistsProjAgg(left));
                    }
                    Expr::UnaryOp { expr, .. }
                    | Expr::IsNull { expr, .. }
                    | Expr::Cast { expr, .. }
                    | Expr::Collate { expr, .. } => {
                        stack.push(CollationTask::ExistsProjAgg(expr));
                    }
                    Expr::Between {
                        expr, low, high, ..
                    } => {
                        stack.push(CollationTask::ExistsProjAgg(high));
                        stack.push(CollationTask::ExistsProjAgg(low));
                        stack.push(CollationTask::ExistsProjAgg(expr));
                    }
                    Expr::In { expr, set, .. } => {
                        if matches!(set, InSet::List(values) if values.is_empty()) {
                            continue;
                        }
                        if let InSet::List(values) = set {
                            for value in values.iter().rev() {
                                stack.push(CollationTask::ExistsProjAgg(value));
                            }
                        }
                        stack.push(CollationTask::ExistsProjAgg(expr));
                    }
                    Expr::Like {
                        expr,
                        pattern,
                        escape,
                        ..
                    } => {
                        if let Some(escape) = escape {
                            stack.push(CollationTask::ExistsProjAgg(escape));
                        }
                        stack.push(CollationTask::ExistsProjAgg(expr));
                        stack.push(CollationTask::ExistsProjAgg(pattern));
                    }
                    Expr::Case {
                        operand,
                        whens,
                        else_expr,
                        ..
                    } => {
                        if let Some(else_expr) = else_expr {
                            stack.push(CollationTask::ExistsProjAgg(else_expr));
                        }
                        for (condition, value) in whens.iter().rev() {
                            stack.push(CollationTask::ExistsProjAgg(value));
                            stack.push(CollationTask::ExistsProjAgg(condition));
                        }
                        if let Some(operand) = operand {
                            stack.push(CollationTask::ExistsProjAgg(operand));
                        }
                    }
                    Expr::RowValue(values, _) => {
                        for value in values.iter().rev() {
                            stack.push(CollationTask::ExistsProjAgg(value));
                        }
                    }
                    Expr::BoundOuterValue { .. }
                    | Expr::Literal(_, _)
                    | Expr::Column(_, _)
                    | Expr::Raise { .. }
                    | Expr::Placeholder(_, _)
                    | Expr::Subquery(_, _)
                    | Expr::Exists { .. } => {}
                }
            }
        }
    }
    Ok(())
}

fn validate_exists_projection_agg_iter(
    connection: &Connection,
    expr: &Expr,
    registry: &CollationRegistry,
    cache: &mut CollationConsumerVisitCache,
) -> Result<()> {
    run_collation_tasks_iter(
        connection,
        registry,
        cache,
        vec![CollationTask::ExistsProjAgg(expr)],
    )
}

/// Iterative replacement for `first_explicit_collation_name`.
pub(super) fn first_explicit_collation_name_iter(root: &Expr) -> Option<&str> {
    let mut stack: SmallVec<[&Expr; 32]> = SmallVec::new();
    stack.push(root);
    while let Some(expr) = stack.pop() {
        if expr_folds_to_integer_zero_via_and(expr) {
            continue;
        }
        match expr {
            Expr::Literal(_, _)
            | Expr::BoundOuterValue { .. }
            | Expr::Column(_, _)
            | Expr::Raise { .. }
            | Expr::Placeholder(_, _)
            | Expr::Subquery(_, _)
            | Expr::Exists { .. } => {}
            Expr::Collate { collation, .. } => return Some(collation),
            Expr::BinaryOp { left, right, .. }
            | Expr::JsonAccess {
                expr: left,
                path: right,
                ..
            } => {
                stack.push(right);
                stack.push(left);
            }
            Expr::UnaryOp { expr, .. } | Expr::IsNull { expr, .. } | Expr::Cast { expr, .. } => {
                stack.push(expr);
            }
            Expr::Between {
                expr, low, high, ..
            } => {
                stack.push(high);
                stack.push(low);
                stack.push(expr);
            }
            Expr::In { expr, set, .. } => match set {
                InSet::List(values) if values.is_empty() => {}
                InSet::List(values) => {
                    for value in values.iter().rev() {
                        stack.push(value);
                    }
                    stack.push(expr);
                }
                InSet::Subquery(_) | InSet::Table(_) => {
                    stack.push(expr);
                }
            },
            Expr::Like {
                expr,
                pattern,
                escape,
                ..
            } => {
                if let Some(escape) = escape.as_deref() {
                    stack.push(escape);
                }
                stack.push(expr);
                stack.push(pattern);
            }
            Expr::Case {
                operand,
                whens,
                else_expr,
                ..
            } => {
                if let Some(else_expr) = else_expr.as_deref() {
                    stack.push(else_expr);
                }
                for (condition, value) in whens.iter().rev() {
                    stack.push(value);
                    stack.push(condition);
                }
                if let Some(operand) = operand.as_deref() {
                    stack.push(operand);
                }
            }
            Expr::FunctionCall { args, .. } => {
                if let FunctionArgs::List(values) = args {
                    for value in values.iter().rev() {
                        stack.push(value);
                    }
                }
            }
            Expr::RowValue(values, _) => {
                if let Some(first) = values.first() {
                    stack.push(first);
                }
            }
        }
    }
    None
}

// ===========================================================================
// 5. Iterative CteResultMetadataResolver & select_result_column_names warmers
// ===========================================================================

enum CteMetaWarmTask<'a> {
    EnterSelect(&'a SelectStatement),
    RestoreScopes(usize),
    FinishSelect(&'a SelectStatement),
    InspectCore(&'a SelectCore),
    InspectFrom(&'a FromClause),
    InspectSource(&'a TableOrSubquery),
    EnterCte {
        cte: &'a fsqlite_ast::Cte,
        scope_index: usize,
    },
    FinishCte {
        cte: &'a fsqlite_ast::Cte,
        hidden_scopes: Vec<&'a [fsqlite_ast::Cte]>,
    },
}

enum CteMetaWarmOutcome {
    Done,
    NeedView(usize),
}

struct CteMetaViewFrame {
    view_index: usize,
    view_columns: Vec<String>,
    create_sql: Arc<str>,
    query: SelectStatement,
}

enum AffinityStep<'a> {
    Expr(&'a Expr),
    Subquery(&'a SelectStatement),
}

impl<'a> CteResultMetadataResolver<'a> {
    pub(super) fn resolve_view_iter(&self, view_index: usize) -> MaterializedCteResultMetadata {
        if let Some(metadata) = self.view_cache.borrow().get(&view_index) {
            return metadata.clone();
        }
        if self.active_views.borrow().contains(&view_index) {
            return self.cyclic_view_fallback_metadata(view_index);
        }
        self.drain_pending_cte_meta_view(view_index);
        self.view_cache
            .borrow()
            .get(&view_index)
            .cloned()
            .unwrap_or_default()
    }

    pub(super) fn resolve_select_iter(
        &mut self,
        select: &'a SelectStatement,
        outer_lookup: Option<&CteFromMetadataLookup>,
    ) -> MaterializedCteResultMetadata {
        if outer_lookup.is_none() {
            let key = std::ptr::from_ref(select);
            if let Some(cached) = self.select_cache.get(&key) {
                return cached.clone();
            }
            self.warm_cte_meta_with_trampoline(select);
            if let Some(cached) = self.select_cache.get(&key) {
                return cached.clone();
            }
        }
        self.resolve_select_cached(select, outer_lookup)
    }

    pub(super) fn resolve_cte_iter(
        &mut self,
        cte: &'a fsqlite_ast::Cte,
        outer_lookup: Option<&CteFromMetadataLookup>,
    ) -> MaterializedCteResultMetadata {
        let key = std::ptr::from_ref(cte);
        if outer_lookup.is_none()
            && let Some(metadata) = self.cache.get(&key)
        {
            return metadata.clone();
        }
        if let Some(state) = self.recursive_self_state.get(&key) {
            // A recursive arm reading its own CTE while it is typed (bd-m284w).
            return state.clone();
        }
        if !self.active.insert(key) {
            // Any other cycle (CTEs reaching each other) is refused before it
            // runs. Preserve shape/name information but expose neither affinity
            // nor a non-BINARY collation for the cyclic edge.
            return cte_conservative_result_metadata(cte);
        }
        if outer_lookup.is_none() {
            self.warm_cte_meta_with_trampoline(&cte.query);
        }
        let mut metadata = if self.recursive_ctes.contains(&key) {
            self.resolve_recursive_cte(cte, outer_lookup)
        } else {
            self.resolve_select_cached(&cte.query, outer_lookup)
        };
        self.active.remove(&key);
        if !cte.columns.is_empty() {
            metadata.names = Connection::deduplicate_relation_column_names(cte.columns.clone());
        } else {
            metadata.names = Connection::deduplicate_relation_column_names(metadata.names);
        }
        metadata.columns.resize(
            metadata.names.len(),
            MaterializedResultColumnMetadata::default(),
        );
        metadata.columns.truncate(metadata.names.len());
        // Nor while a recursive CTE is part way typed: what read it saw a
        // partial state (bd-m284w).
        if outer_lookup.is_none() && self.recursive_self_state.is_empty() {
            self.cache.insert(key, metadata.clone());
        }
        metadata
    }

    pub(super) fn resolve_in_rhs_donor_iter(
        &mut self,
        select: &'a SelectStatement,
    ) -> MaterializedCteResultMetadata {
        self.warm_cte_meta_with_trampoline(select);
        self.resolve_in_rhs_donor_cached(select)
    }

    fn cyclic_view_fallback_metadata(&self, view_index: usize) -> MaterializedCteResultMetadata {
        let Some(view) = self.connection.views.borrow().get(view_index).cloned() else {
            return MaterializedCteResultMetadata::default();
        };
        let names = if view.columns.is_empty() {
            Connection::deduplicate_relation_column_names(infer_select_column_names(&view.query))
        } else {
            Connection::deduplicate_relation_column_names(view.columns)
        };
        MaterializedCteResultMetadata {
            columns: vec![MaterializedResultColumnMetadata::default(); names.len()],
            names,
        }
    }

    fn make_cte_meta_view_frame(&self, view_index: usize) -> Option<CteMetaViewFrame> {
        let view = self.connection.views.borrow().get(view_index).cloned()?;
        let mut query = view.query;
        if !view.temporary {
            qualify_persistent_view_relations(&mut query);
        }
        self.connection.resolve_view_query_dqs(
            &view.dqs_quoted_spans,
            &view.create_sql,
            &mut query,
            None,
        );
        Some(CteMetaViewFrame {
            view_index,
            view_columns: view.columns,
            create_sql: Arc::clone(&view.create_sql),
            query,
        })
    }

    fn drain_pending_cte_meta_view(&self, initial_view_index: usize) {
        let Some(initial_frame) = self.make_cte_meta_view_frame(initial_view_index) else {
            return;
        };
        if !self.active_views.borrow_mut().insert(initial_view_index) {
            return;
        }
        let mut frames = vec![initial_frame];
        while let Some(top) = frames.last() {
            let outcome = {
                let _view_sql = self.connection.enter_source_sql(Arc::clone(&top.create_sql));
                let mut child = CteResultMetadataResolver::with_view_state(
                    self.connection,
                    self.schemas,
                    Rc::clone(&self.view_cache),
                    Rc::clone(&self.active_views),
                );
                child.run_cte_meta_warm_pass(&top.query)
            };
            match outcome {
                CteMetaWarmOutcome::NeedView(next_index) => {
                    if self.active_views.borrow_mut().insert(next_index) {
                        if let Some(next_frame) = self.make_cte_meta_view_frame(next_index) {
                            frames.push(next_frame);
                        } else {
                            self.active_views.borrow_mut().remove(&next_index);
                            self.view_cache
                                .borrow_mut()
                                .insert(next_index, MaterializedCteResultMetadata::default());
                        }
                    }
                }
                CteMetaWarmOutcome::Done => {
                    let finished = frames.pop().expect("cte meta frame present");
                    let mut metadata = {
                        let _view_sql = self
                            .connection
                            .enter_source_sql(Arc::clone(&finished.create_sql));
                        let mut child = CteResultMetadataResolver::with_view_state(
                            self.connection,
                            self.schemas,
                            Rc::clone(&self.view_cache),
                            Rc::clone(&self.active_views),
                        );
                        let _ = child.run_cte_meta_warm_pass(&finished.query);
                        child.resolve_select_cached(&finished.query, None)
                    };
                    if !finished.view_columns.is_empty() {
                        metadata.names =
                            Connection::deduplicate_relation_column_names(finished.view_columns);
                    } else {
                        metadata.names =
                            Connection::deduplicate_relation_column_names(metadata.names);
                    }
                    metadata.columns.resize(
                        metadata.names.len(),
                        MaterializedResultColumnMetadata::default(),
                    );
                    metadata.columns.truncate(metadata.names.len());
                    self.active_views.borrow_mut().remove(&finished.view_index);
                    self.view_cache
                        .borrow_mut()
                        .insert(finished.view_index, metadata);
                }
            }
        }
    }

    fn warm_cte_meta_with_trampoline(&mut self, root: &'a SelectStatement) {
        let initial_scope_len = self.scopes.len();
        loop {
            self.scopes.truncate(initial_scope_len);
            let outcome = self.run_cte_meta_warm_pass(root);
            self.scopes.truncate(initial_scope_len);
            match outcome {
                CteMetaWarmOutcome::Done => return,
                CteMetaWarmOutcome::NeedView(view_index) => {
                    self.drain_pending_cte_meta_view(view_index);
                }
            }
        }
    }

    fn run_cte_meta_warm_pass(&mut self, root: &'a SelectStatement) -> CteMetaWarmOutcome {
        let mut stack = vec![CteMetaWarmTask::EnterSelect(root)];
        let mut local_active_ctes: Vec<*const fsqlite_ast::Cte> = Vec::new();
        while let Some(task) = stack.pop() {
            match task {
                CteMetaWarmTask::RestoreScopes(depth) => {
                    self.scopes.truncate(depth);
                }
                CteMetaWarmTask::EnterSelect(select) => {
                    let key = std::ptr::from_ref(select);
                    if self.select_cache.contains_key(&key) {
                        continue;
                    }
                    let scope_depth = self.scopes.len();
                    if let Some(with) = &select.with {
                        stack.push(CteMetaWarmTask::RestoreScopes(scope_depth));
                        self.push_with_scope(with);
                    }
                    stack.push(CteMetaWarmTask::FinishSelect(select));
                    for (_, core) in select.body.compounds.iter().rev() {
                        stack.push(CteMetaWarmTask::InspectCore(core));
                    }
                    stack.push(CteMetaWarmTask::InspectCore(&select.body.select));
                }
                CteMetaWarmTask::FinishSelect(select) => {
                    let key = std::ptr::from_ref(select);
                    if !self.select_cache.contains_key(&key) {
                        let metadata = self.resolve_select_cached(select, None);
                        self.select_cache.insert(key, metadata);
                    }
                }
                CteMetaWarmTask::InspectCore(core) => {
                    if let SelectCore::Select { from: Some(from), .. } = core {
                        stack.push(CteMetaWarmTask::InspectFrom(from));
                    }
                }
                CteMetaWarmTask::InspectFrom(from) => {
                    for join in from.joins.iter().rev() {
                        stack.push(CteMetaWarmTask::InspectSource(&join.table));
                    }
                    stack.push(CteMetaWarmTask::InspectSource(&from.source));
                }
                CteMetaWarmTask::InspectSource(source) => match source {
                    TableOrSubquery::Table { name, .. } => {
                        if name.schema.is_none()
                            && let Some((scope_index, cte)) = self.visible_cte(name)
                        {
                            stack.push(CteMetaWarmTask::EnterCte { cte, scope_index });
                        } else if let Some(view_index) =
                            self.connection.local_view_index_for_relation(name)
                            && !self.view_cache.borrow().contains_key(&view_index)
                            && !self.active_views.borrow().contains(&view_index)
                        {
                            for k in local_active_ctes {
                                self.active.remove(&k);
                            }
                            return CteMetaWarmOutcome::NeedView(view_index);
                        }
                    }
                    TableOrSubquery::Subquery { query, .. } => {
                        stack.push(CteMetaWarmTask::EnterSelect(query));
                    }
                    TableOrSubquery::ParenJoin(from) => {
                        stack.push(CteMetaWarmTask::InspectFrom(from));
                    }
                    TableOrSubquery::TableFunction { .. } => {}
                },
                CteMetaWarmTask::EnterCte { cte, scope_index } => {
                    let key = std::ptr::from_ref(cte);
                    // A recursive arm's own CTE is active, so it is not entered
                    // again; what the arm reads beside it is warmed here.
                    if self.cache.contains_key(&key) || self.active.contains(&key) {
                        continue;
                    }
                    self.active.insert(key);
                    local_active_ctes.push(key);
                    let hidden_scopes = self.scopes.split_off(scope_index + 1);
                    stack.push(CteMetaWarmTask::FinishCte { cte, hidden_scopes });
                    stack.push(CteMetaWarmTask::EnterSelect(&cte.query));
                }
                CteMetaWarmTask::FinishCte { cte, hidden_scopes } => {
                    let key = std::ptr::from_ref(cte);
                    let mut metadata = if self.recursive_ctes.contains(&key) {
                        // The body's cached metadata read the CTE untyped; type
                        // it with every CTE its arms read already cached
                        // (bd-m284w).
                        self.resolve_recursive_cte(cte, None)
                    } else {
                        self.select_cache
                            .get(&std::ptr::from_ref(&cte.query))
                            .cloned()
                            .unwrap_or_else(|| self.resolve_select_cached(&cte.query, None))
                    };
                    self.active.remove(&key);
                    if let Some(pos) = local_active_ctes.iter().rposition(|&k| k == key) {
                        local_active_ctes.swap_remove(pos);
                    }
                    self.scopes.extend(hidden_scopes);
                    if !cte.columns.is_empty() {
                        metadata.names =
                            Connection::deduplicate_relation_column_names(cte.columns.clone());
                    } else {
                        metadata.names =
                            Connection::deduplicate_relation_column_names(metadata.names);
                    }
                    metadata.columns.resize(
                        metadata.names.len(),
                        MaterializedResultColumnMetadata::default(),
                    );
                    metadata.columns.truncate(metadata.names.len());
                    self.cache.insert(key, metadata);
                }
            }
        }
        CteMetaWarmOutcome::Done
    }

    /// Iterative replacement for `resolve_expr_collation`.
    pub(super) fn resolve_expr_collation_iter(
        mut expr: &'a Expr,
        from_lookup: Option<&CteFromMetadataLookup>,
        outer_lookup: Option<&CteFromMetadataLookup>,
    ) -> CollationCandidate {
        loop {
            if let Some(collation) = first_explicit_collation_name_iter(expr) {
                return CollationCandidate::Named(collation.to_owned());
            }
            match expr {
                Expr::BoundOuterValue { collation, .. } => {
                    return match collation {
                        BoundCollation::Unspecified => CollationCandidate::Absent,
                        BoundCollation::Binary => CollationCandidate::Named("BINARY".to_owned()),
                        BoundCollation::Named(name) => CollationCandidate::Named(name.clone()),
                    };
                }
                Expr::Column(column, _) => {
                    return cte_lookup_column_metadata(from_lookup, column)
                        .or_else(|| cte_lookup_column_metadata(outer_lookup, column))
                        .map_or(CollationCandidate::Absent, |metadata| {
                            CollationCandidate::Named(
                                metadata.collation.unwrap_or_else(|| "BINARY".to_owned()),
                            )
                        });
                }
                Expr::Cast { expr: inner, .. }
                | Expr::UnaryOp {
                    op: UnaryOp::Plus,
                    expr: inner,
                    ..
                } => {
                    expr = inner;
                }
                Expr::RowValue(values, _) => {
                    let Some(first) = values.first() else {
                        return CollationCandidate::Absent;
                    };
                    expr = first;
                }
                _ => return CollationCandidate::Absent,
            }
        }
    }

    /// Iterative replacement for `resolve_expr_affinity_term` (eliminates
    /// deep recursion through nested `Expr::Subquery`, `Collate`, `RowValue`,
    /// `UnaryOp::Plus`, and `Case` chains).
    pub(super) fn resolve_expr_affinity_term_iter(
        &mut self,
        root_expr: &'a Expr,
        from_lookup: Option<&CteFromMetadataLookup>,
        outer_lookup: Option<&CteFromMetadataLookup>,
    ) -> CteAffinityTerm {
        let affinity = self.resolve_expr_affinity_only_iter(root_expr, from_lookup, outer_lookup);
        let possible_types =
            self.resolve_expr_possible_types_iter(root_expr, affinity, from_lookup, outer_lookup);
        let full_join_using = match root_expr {
            Expr::Column(column, _) => cte_lookup_column_metadata(from_lookup, column)
                .or_else(|| cte_lookup_column_metadata(outer_lookup, column))
                .map_or(FullJoinUsing::No, |metadata| metadata.full_join_using),
            _ => FullJoinUsing::No,
        };
        CteAffinityTerm {
            affinity,
            possible_types,
            full_join_using,
        }
    }

    pub(super) fn resolve_direct_scalar_affinity_iter(
        &mut self,
        select: &'a SelectStatement,
        outer_lookup: Option<&CteFromMetadataLookup>,
    ) -> Option<TypeAffinity> {
        self.resolve_affinity_loop(AffinityStep::Subquery(select), None, outer_lookup)
    }

    fn resolve_expr_affinity_only_iter(
        &mut self,
        expr: &'a Expr,
        from_lookup: Option<&CteFromMetadataLookup>,
        outer_lookup: Option<&CteFromMetadataLookup>,
    ) -> Option<TypeAffinity> {
        self.resolve_affinity_loop(AffinityStep::Expr(expr), from_lookup, outer_lookup)
    }

    fn resolve_affinity_loop(
        &mut self,
        mut step: AffinityStep<'a>,
        from_lookup: Option<&CteFromMetadataLookup>,
        outer_lookup: Option<&CteFromMetadataLookup>,
    ) -> Option<TypeAffinity> {
        let mut owned_lookups: Vec<CteFromMetadataLookup> = Vec::new();
        let mut cur_from_idx: Option<usize> = None;
        let mut cur_outer_idx: Option<usize> = None;
        let initial_scope_len = self.scopes.len();

        let result = loop {
            let active_from = cur_from_idx.map_or(from_lookup, |idx| owned_lookups.get(idx));
            let active_outer = cur_outer_idx.map_or(outer_lookup, |idx| owned_lookups.get(idx));
            let select_to_step = match step {
                AffinityStep::Expr(expr) => match expr {
                    Expr::BoundOuterValue { affinity, .. } => break *affinity,
                    Expr::Column(column, _) => {
                        break match cte_lookup_column_metadata(active_from, column)
                            .or_else(|| cte_lookup_column_metadata(active_outer, column))
                        {
                            Some(metadata) => metadata.affinity,
                            // A rowid no source column claims is the integer
                            // key (stock's sqlite3ExprAffinity: INTEGER for
                            // iColumn < 0), so `CREATE TABLE c AS SELECT
                            // rowid FROM t` declares it INT (bd-g2cjb).
                            None if is_rowid_alias(&column.column) => Some(TypeAffinity::Integer),
                            None => None,
                        };
                    }
                    Expr::Cast { type_name, .. } => break Some(type_name.cast_affinity()),
                    Expr::Collate { expr: inner, .. } => {
                        step = AffinityStep::Expr(inner);
                        continue;
                    }
                    Expr::RowValue(values, _) => {
                        let Some(first) = values.first() else {
                            break None;
                        };
                        step = AffinityStep::Expr(first);
                        continue;
                    }
                    Expr::Subquery(select, _) => select.as_ref(),
                    _ => break None,
                },
                AffinityStep::Subquery(select) => select,
            };
            if let Some(with) = &select_to_step.with {
                self.push_with_scope(with);
            }
            let donor_core = select_to_step
                .body
                .compounds
                .last()
                .map_or(&select_to_step.body.select, |(_, core)| core);
            // Next outer lookup is `active_from.or(active_outer)`.
            let next_outer_idx = cur_from_idx.or(cur_outer_idx);
            match donor_core {
                SelectCore::Values(values) => {
                    let row_idx = values
                        .donor_row_index()
                        .or_else(|| values.rows().len().checked_sub(1));
                    let Some(first_expr) =
                        row_idx.and_then(|i| values.get(i)).and_then(|r| r.first())
                    else {
                        break None;
                    };
                    cur_from_idx = None;
                    cur_outer_idx = next_outer_idx;
                    step = AffinityStep::Expr(first_expr);
                }
                SelectCore::Select { columns, from, .. } => {
                    // If `from` is present, resolve `from_lookup` (warming views/CTEs first).
                    let next_from_idx = if let Some(from_clause) = from {
                        let effective_outer = next_outer_idx.map_or_else(
                            || from_lookup.or(outer_lookup),
                            |idx| owned_lookups.get(idx),
                        );
                        // Only warm if no outer_lookup dependency.
                        if effective_outer.is_none() {
                            self.warm_cte_meta_with_trampoline(select_to_step);
                        }
                        let lookup = self.resolve_from_clause(from_clause, effective_outer);
                        let idx = owned_lookups.len();
                        owned_lookups.push(lookup);
                        Some(idx)
                    } else {
                        None
                    };
                    match columns.first() {
                        Some(ResultColumn::Expr { expr: col_expr, .. }) => {
                            cur_from_idx = next_from_idx;
                            cur_outer_idx = next_outer_idx;
                            step = AffinityStep::Expr(col_expr);
                        }
                        Some(ResultColumn::Star) => {
                            let expanded = next_from_idx
                                .and_then(|idx| owned_lookups.get(idx))
                                .map(cte_visible_projection_metadata)
                                .unwrap_or_default();
                            break expanded.columns.first().and_then(|c| c.affinity);
                        }
                        Some(ResultColumn::TableStar(table_name)) => {
                            let effective_outer = next_outer_idx.map_or_else(
                                || from_lookup.or(outer_lookup),
                                |idx| owned_lookups.get(idx),
                            );
                            let expanded = from
                                .as_ref()
                                .and_then(|fc| find_named_source(fc, table_name))
                                .map(|src| self.resolve_source_metadata(src, effective_outer))
                                .unwrap_or_default();
                            break expanded.columns.first().and_then(|c| c.affinity);
                        }
                        None => break None,
                    }
                }
            }
        };
        self.scopes.truncate(initial_scope_len);
        result
    }

    fn resolve_expr_possible_types_iter(
        &mut self,
        root_expr: &'a Expr,
        root_affinity: Option<TypeAffinity>,
        from_lookup: Option<&CteFromMetadataLookup>,
        outer_lookup: Option<&CteFromMetadataLookup>,
    ) -> u8 {
        // An expression, and its affinity when the caller already resolved it.
        type PendingExpr<'e> = (&'e Expr, Option<Option<TypeAffinity>>);
        let mut stack: SmallVec<[PendingExpr<'a>; 16]> = SmallVec::new();
        stack.push((root_expr, Some(root_affinity)));
        let mut acc: u8 = 0;

        while let Some((expr, known_affinity)) = stack.pop() {
            match expr {
                Expr::Collate { expr: inner, .. }
                | Expr::UnaryOp {
                    op: UnaryOp::Plus,
                    expr: inner,
                    ..
                } => {
                    stack.push((inner, None));
                }
                Expr::Literal(Literal::Null, _) => {}
                Expr::Literal(Literal::String(_), _) => acc |= CTE_TYPE_TEXT,
                Expr::Literal(Literal::Blob(_), _) => acc |= CTE_TYPE_BLOB,
                Expr::Literal(
                    Literal::Integer(_) | Literal::Float(_) | Literal::True | Literal::False,
                    _,
                ) => acc |= CTE_TYPE_NUMERIC,
                Expr::Literal(
                    Literal::CurrentTime | Literal::CurrentDate | Literal::CurrentTimestamp,
                    _,
                )
                | Expr::Placeholder(_, _)
                | Expr::FunctionCall { .. } => acc |= CTE_TYPE_ANY,
                Expr::BinaryOp {
                    op: BinaryOp::Concat,
                    ..
                } => acc |= CTE_TYPE_TEXT | CTE_TYPE_BLOB,
                Expr::Column(column, _)
                    if cte_lookup_column_metadata(from_lookup, column)
                        .or_else(|| cte_lookup_column_metadata(outer_lookup, column))
                        .is_some_and(|metadata| {
                            metadata.full_join_using == FullJoinUsing::Merged
                        }) =>
                {
                    acc |= CTE_TYPE_ANY;
                }
                Expr::Case {
                    whens, else_expr, ..
                } => {
                    if let Some(value) = else_expr {
                        stack.push((value, None));
                    }
                    for (_, value) in whens.iter().rev() {
                        stack.push((value, None));
                    }
                }
                Expr::BoundOuterValue { .. }
                | Expr::Column(_, _)
                | Expr::Cast { .. }
                | Expr::Subquery(_, _)
                | Expr::RowValue(_, _) => {
                    let aff = known_affinity.unwrap_or_else(|| {
                        self.resolve_expr_affinity_only_iter(expr, from_lookup, outer_lookup)
                    });
                    acc |= cte_affinity_possible_types(aff);
                }
                _ => acc |= CTE_TYPE_NUMERIC,
            }
        }
        acc
    }
}

// ---------------------------------------------------------------------------
// Iterative warmer for `Connection::select_result_column_names*`
// ---------------------------------------------------------------------------

#[derive(Default)]
pub(super) struct WarmedResultColumnNames {
    /// Address of the connection whose views `views` names. An attached
    /// database's connection walks its own views into its own cache.
    connection: usize,
    pub(super) views: HashMap<String, Vec<String>>,
    pub(super) ctes: HashMap<usize, Vec<String>>,
    pub(super) selects: HashMap<usize, Vec<String>>,
    /// The view bodies whose CTEs and subqueries `ctes` and `selects` name by
    /// address, kept so that no later body can take one of those addresses
    /// and with it another view's column names.
    #[allow(clippy::vec_box)] // the box is what keeps each body's address
    view_queries: Vec<Box<SelectStatement>>,
}

impl WarmedResultColumnNames {
    fn new(connection: &Connection) -> Self {
        Self {
            connection: std::ptr::from_ref(connection).addr(),
            ..Self::default()
        }
    }

    /// Forget everything but the views' names, which no statement's address
    /// keys, once the statement the cache was filled for is done with.
    fn keep_only_views(&mut self) {
        self.ctes.clear();
        self.selects.clear();
        self.view_queries.clear();
    }

    /// `read` with this cache answering the name lookups. The cache another
    /// connection had installed answers again afterwards.
    fn installed<T>(&mut self, read: impl FnOnce() -> T) -> T {
        struct Restore<'c> {
            cache: &'c mut WarmedResultColumnNames,
            outer: Option<WarmedResultColumnNames>,
        }
        impl Drop for Restore<'_> {
            fn drop(&mut self) {
                let installed =
                    WARMED_RESULT_COL_NAMES.with(|cell| cell.replace(self.outer.take()));
                if let Some(installed) = installed {
                    *self.cache = installed;
                }
            }
        }
        let taken = std::mem::take(self);
        let _restore = Restore {
            outer: WARMED_RESULT_COL_NAMES.with(|cell| cell.replace(Some(taken))),
            cache: self,
        };
        read()
    }
}

thread_local! {
    static WARMED_RESULT_COL_NAMES: RefCell<Option<WarmedResultColumnNames>> =
        const { RefCell::new(None) };
}

pub(super) fn lookup_warmed_view_column_names(
    conn: &Connection,
    index: usize,
) -> Option<Vec<String>> {
    let key = format!("{conn:p}:{index}");
    WARMED_RESULT_COL_NAMES.with(|cell| {
        cell.borrow()
            .as_ref()
            .and_then(|cache| cache.views.get(&key).cloned())
    })
}

pub(super) fn lookup_warmed_cte_column_names(cte: &fsqlite_ast::Cte) -> Option<Vec<String>> {
    let key = std::ptr::from_ref(cte).addr();
    WARMED_RESULT_COL_NAMES.with(|cell| {
        cell.borrow()
            .as_ref()
            .and_then(|cache| cache.ctes.get(&key).cloned())
    })
}

pub(super) fn lookup_warmed_select_column_names(select: &SelectStatement) -> Option<Vec<String>> {
    let key = std::ptr::from_ref(select).addr();
    WARMED_RESULT_COL_NAMES.with(|cell| {
        cell.borrow()
            .as_ref()
            .and_then(|cache| cache.selects.get(&key).cloned())
    })
}

enum NameWarmTask<'a> {
    /// `resolved`: the statement's own columns are named after resolution
    /// ([`Connection::resolved_select_result_column_names`]).
    EnterSelect {
        select: &'a SelectStatement,
        resolved: bool,
    },
    RestoreCtes(usize),
    FinishSelect(&'a SelectStatement),
    InspectFrom(&'a FromClause),
    InspectSource(&'a TableOrSubquery),
    EnterCte {
        cte: &'a fsqlite_ast::Cte,
        owner: usize,
    },
    FinishCte {
        cte: &'a fsqlite_ast::Cte,
        hidden_ctes: Vec<&'a [fsqlite_ast::Cte]>,
    },
}

enum NameWarmOutcome {
    Done,
    NeedView(usize),
}

struct NameViewFrame {
    index: usize,
    view_key: String,
    create_sql: Arc<str>,
    /// Boxed so that the address its names are kept by survives the frame.
    query: Box<SelectStatement>,
}

impl Connection {
    pub(super) fn select_result_column_names_with_widths_iter(
        &self,
        select: &SelectStatement,
        outer_ctes: &[&[fsqlite_ast::Cte]],
        active_ctes: &mut Vec<usize>,
    ) -> (Vec<String>, Vec<usize>) {
        self.with_warmed_source_names(select, false, outer_ctes, active_ctes, |active_ctes| {
            self.select_result_column_names_with_widths_direct(select, outer_ctes, active_ctes)
        })
    }

    /// `name`, which names `select`'s columns, with the names of the views,
    /// CTEs and subqueries its FROM reads computed beforehand, so that a
    /// chain of them is not walked on the native stack. `resolved` as in
    /// [`NameWarmTask::EnterSelect`].
    pub(super) fn with_warmed_source_names<T>(
        &self,
        select: &SelectStatement,
        resolved: bool,
        outer_ctes: &[&[fsqlite_ast::Cte]],
        active_ctes: &mut Vec<usize>,
        name: impl FnOnce(&mut Vec<usize>) -> T,
    ) -> T {
        let this_connection = std::ptr::from_ref(self).addr();
        let already_warm = WARMED_RESULT_COL_NAMES.with(|cell| {
            cell.borrow()
                .as_ref()
                .is_some_and(|cache| cache.connection == this_connection)
        });
        if already_warm
            || !self.naming_reads_from_sources(select, resolved)
            || self.reads_only_local_tables(select, outer_ctes)
        {
            return name(active_ctes);
        }
        let mut cache = WarmedResultColumnNames::new(self);
        self.warm_result_column_names_cache(select, resolved, outer_ctes, active_ctes, &mut cache);
        cache.installed(|| name(active_ctes))
    }

    /// [`Self::resolve_bare_column_result_names`] of a view body, for a caller
    /// that names a chain of views innermost first: `cache` keeps the names
    /// of the views already met, so each is walked once.
    fn resolve_view_body_result_names(
        &self,
        body: &SelectStatement,
        names: &mut [String],
        cache: &mut WarmedResultColumnNames,
    ) {
        if !self.naming_reads_from_sources(body, true) {
            return;
        }
        self.warm_result_column_names_cache(body, true, &[], &[], cache);
        cache.installed(|| {
            let (_, widths) =
                self.select_result_column_names_with_widths_direct(body, &[], &mut Vec::new());
            self.resolve_bare_column_result_names(body, names, &widths, &[], &mut Vec::new());
        });
        cache.keep_only_views();
    }

    /// Whether naming `select`'s columns takes the names of its FROM sources:
    /// for a `*`, and for a bare column when the statement is named after
    /// resolution (bd-g2cjb).
    fn naming_reads_from_sources(&self, select: &SelectStatement, resolved: bool) -> bool {
        let SelectCore::Select {
            columns,
            from: Some(_),
            ..
        } = &select.body.select
        else {
            return false;
        };
        columns.iter().any(|column| match column {
            ResultColumn::Star | ResultColumn::TableStar(_) => true,
            ResultColumn::Expr { expr, alias: None } => {
                resolved && matches!(self.skip_collate_and_likely(expr), Expr::Column(_, _))
            }
            ResultColumn::Expr { alias: Some(_), .. } => false,
        })
    }

    /// Whether `select`'s FROM is a plain list of tables on a connection
    /// without views: nothing in it has names to compute beforehand.
    fn reads_only_local_tables(
        &self,
        select: &SelectStatement,
        outer_ctes: &[&[fsqlite_ast::Cte]],
    ) -> bool {
        let SelectCore::Select {
            from: Some(from), ..
        } = &select.body.select
        else {
            return true;
        };
        select.with.is_none()
            && outer_ctes.is_empty()
            && self.views.borrow().is_empty()
            && std::iter::once(&from.source)
                .chain(from.joins.iter().map(|join| &join.table))
                .all(|source| matches!(source, TableOrSubquery::Table { .. }))
    }

    fn warm_result_column_names_cache(
        &self,
        root: &SelectStatement,
        resolved: bool,
        outer_ctes: &[&[fsqlite_ast::Cte]],
        initial_active_ctes: &[usize],
        cache: &mut WarmedResultColumnNames,
    ) {
        let mut active_view_keys: HashSet<String> = HashSet::new();
        while let NameWarmOutcome::NeedView(view_index) = self.run_name_warm_pass(
            root,
            resolved,
            outer_ctes,
            initial_active_ctes,
            cache,
            &active_view_keys,
        ) {
            self.drain_pending_name_view(view_index, cache, &mut active_view_keys);
        }
    }

    fn make_name_view_frame(&self, index: usize) -> Option<NameViewFrame> {
        let views = self.views.borrow();
        let view = views.get(index)?;
        let mut query = view.query.clone();
        let temporary = view.temporary;
        let create_sql = Arc::clone(&view.create_sql);
        let dqs_quoted_spans = view.dqs_quoted_spans.clone();
        drop(views);
        if !temporary {
            qualify_persistent_view_relations(&mut query);
        }
        self.resolve_view_query_dqs(&dqs_quoted_spans, &create_sql, &mut query, None);
        Some(NameViewFrame {
            index,
            view_key: format!("{self:p}:{index}"),
            create_sql,
            query: Box::new(query),
        })
    }

    fn drain_pending_name_view(
        &self,
        initial_index: usize,
        cache: &mut WarmedResultColumnNames,
        active_view_keys: &mut HashSet<String>,
    ) {
        let initial_key = format!("{self:p}:{initial_index}");
        if cache.views.contains_key(&initial_key) || !active_view_keys.insert(initial_key) {
            return;
        }
        let Some(initial_frame) = self.make_name_view_frame(initial_index) else {
            active_view_keys.remove(&format!("{self:p}:{initial_index}"));
            return;
        };
        let mut frames = vec![initial_frame];
        while let Some(top) = frames.last() {
            let outcome = {
                let _view_sql = self.enter_source_sql(Arc::clone(&top.create_sql));
                self.run_name_warm_pass(&top.query, true, &[], &[], cache, active_view_keys)
            };
            match outcome {
                NameWarmOutcome::NeedView(next_index) => {
                    let next_key = format!("{self:p}:{next_index}");
                    if active_view_keys.insert(next_key.clone()) {
                        if let Some(next_frame) = self.make_name_view_frame(next_index) {
                            frames.push(next_frame);
                        } else {
                            active_view_keys.remove(&next_key);
                            cache.views.insert(next_key, Vec::new());
                        }
                    }
                }
                NameWarmOutcome::Done => {
                    let finished = frames.pop().expect("name view frame present");
                    let names = {
                        let _view_sql = self.enter_source_sql(Arc::clone(&finished.create_sql));
                        // A view names its columns after resolving its body
                        // (bd-g2cjb). The pass above filled the cache with
                        // every name that takes.
                        cache.installed(|| {
                            let _inf = ViewColumnNameInference::enter(self, finished.index);
                            Self::deduplicate_relation_column_names(
                                self.resolved_select_result_column_names(
                                    &finished.query,
                                    &[],
                                    &mut Vec::new(),
                                )
                                .0,
                            )
                        })
                    };
                    active_view_keys.remove(&finished.view_key);
                    cache.views.insert(finished.view_key, names);
                    cache.view_queries.push(finished.query);
                }
            }
        }
    }

    fn run_name_warm_pass<'a>(
        &self,
        root: &'a SelectStatement,
        root_resolved: bool,
        outer_ctes: &[&'a [fsqlite_ast::Cte]],
        initial_active_ctes: &[usize],
        cache: &mut WarmedResultColumnNames,
        active_view_keys: &HashSet<String>,
    ) -> NameWarmOutcome {
        let mut visible_ctes: Vec<&'a [fsqlite_ast::Cte]> = outer_ctes.to_vec();
        let mut active_ctes: Vec<usize> = initial_active_ctes.to_vec();
        let mut stack = vec![NameWarmTask::EnterSelect {
            select: root,
            resolved: root_resolved,
        }];

        while let Some(task) = stack.pop() {
            match task {
                NameWarmTask::RestoreCtes(depth) => {
                    visible_ctes.truncate(depth);
                }
                NameWarmTask::EnterSelect { select, resolved } => {
                    let key = std::ptr::from_ref(select).addr();
                    if cache.selects.contains_key(&key) {
                        continue;
                    }
                    let depth = visible_ctes.len();
                    if let Some(with) = &select.with {
                        stack.push(NameWarmTask::RestoreCtes(depth));
                        visible_ctes.push(&with.ctes);
                    }
                    stack.push(NameWarmTask::FinishSelect(select));
                    if let SelectCore::Select {
                        from: Some(from), ..
                    } = &select.body.select
                        && self.naming_reads_from_sources(select, resolved)
                    {
                        stack.push(NameWarmTask::InspectFrom(from));
                    }
                }
                NameWarmTask::FinishSelect(select) => {
                    let key = std::ptr::from_ref(select).addr();
                    if cache.selects.contains_key(&key) {
                        continue;
                    }
                    let (names, _) = cache.installed(|| {
                        self.select_result_column_names_with_widths_direct(
                            select,
                            &visible_ctes,
                            &mut active_ctes,
                        )
                    });
                    cache.selects.insert(key, names);
                }
                NameWarmTask::InspectFrom(from) => {
                    for join in from.joins.iter().rev() {
                        stack.push(NameWarmTask::InspectSource(&join.table));
                    }
                    stack.push(NameWarmTask::InspectSource(&from.source));
                }
                NameWarmTask::InspectSource(source) => match source {
                    TableOrSubquery::Table { name, .. } => {
                        let requested_scope = match name.schema.as_deref() {
                            None => PragmaSchemaScope::Unqualified,
                            Some(s) if s.eq_ignore_ascii_case("main") => PragmaSchemaScope::Main,
                            Some(s) if s.eq_ignore_ascii_case("temp") => PragmaSchemaScope::Temp,
                            Some(s) if is_builtin_schema(s) => PragmaSchemaScope::Unqualified,
                            Some(_) => continue,
                        };
                        if requested_scope == PragmaSchemaScope::Unqualified
                            && let Some((owner, cte)) =
                                find_cte_definition(&visible_ctes, &name.name)
                        {
                            stack.push(NameWarmTask::EnterCte { cte, owner });
                            continue;
                        }
                        if is_schema_relation_in_scope(&name.name, requested_scope) {
                            continue;
                        }
                        let scope = if requested_scope == PragmaSchemaScope::Unqualified
                            && (self.table_exists_for_scope(&name.name, PragmaSchemaScope::Temp)
                                || self
                                    .view_index_for_scope(&name.name, PragmaSchemaScope::Temp)
                                    .is_some())
                        {
                            PragmaSchemaScope::Temp
                        } else if requested_scope == PragmaSchemaScope::Unqualified {
                            PragmaSchemaScope::Main
                        } else {
                            requested_scope
                        };
                        if self.table_column_names_for_scope(&name.name, scope).is_some() {
                            continue;
                        }
                        if let Some(index) = self.view_index_for_scope(&name.name, scope) {
                            let view_key = format!("{self:p}:{index}");
                            let is_explicit_or_cached = cache.views.contains_key(&view_key)
                                || active_view_keys.contains(&view_key)
                                || VIEWS_IN_COLUMN_NAME_INFERENCE
                                    .with(|cell| cell.borrow().contains(&view_key))
                                || self
                                    .views
                                    .borrow()
                                    .get(index)
                                    .is_none_or(|v| !v.columns.is_empty());
                            if !is_explicit_or_cached {
                                return NameWarmOutcome::NeedView(index);
                            }
                        }
                    }
                    TableOrSubquery::Subquery { query, .. } => {
                        stack.push(NameWarmTask::EnterSelect {
                            select: query,
                            resolved: false,
                        });
                    }
                    TableOrSubquery::ParenJoin(from) => {
                        stack.push(NameWarmTask::InspectFrom(from));
                    }
                    TableOrSubquery::TableFunction { .. } => {}
                },
                NameWarmTask::EnterCte { cte, owner } => {
                    if !cte.columns.is_empty() {
                        continue;
                    }
                    let definition = std::ptr::from_ref(cte).addr();
                    if cache.ctes.contains_key(&definition) || active_ctes.contains(&definition) {
                        continue;
                    }
                    active_ctes.push(definition);
                    let hidden_ctes = visible_ctes.split_off(owner + 1);
                    stack.push(NameWarmTask::FinishCte { cte, hidden_ctes });
                    stack.push(NameWarmTask::EnterSelect {
                        select: &cte.query,
                        resolved: false,
                    });
                }
                NameWarmTask::FinishCte { cte, hidden_ctes } => {
                    let definition = std::ptr::from_ref(cte).addr();
                    let query_key = std::ptr::from_ref(&cte.query).addr();
                    let raw = cache
                        .selects
                        .get(&query_key)
                        .cloned()
                        .unwrap_or_default();
                    let mut column_names = Self::deduplicate_relation_column_names(raw);
                    if column_names.is_empty() {
                        column_names.push("_c0".to_owned());
                    }
                    active_ctes.pop();
                    visible_ctes.extend(hidden_ctes);
                    cache.ctes.insert(definition, column_names);
                }
            }
        }
        NameWarmOutcome::Done
    }
}
