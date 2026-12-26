//! GH#516: one compiled row program, one enclosing SQL statement.
//!
//! The ordinary INSERT dispatcher below is extracted, not copied: both public
//! single-row dispatch and batch replay use exactly the same trigger/FK kernel.
//! A batch changes only entry/compilation ownership, never trigger evaluation.
#[allow(clippy::wildcard_imports)]
use super::*;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) struct InsertReplayIdentity {
    schema_cookie: u32,
    schema_generation: u64,
    function_generation: u64,
    concurrent: bool,
    text_encoding: TextEncoding,
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct SyncAfterTriggersCacheKey {
    identity: InsertReplayIdentity,
    triggers_version: u64,
    dqs_enabled: bool,
    dml_conflict_clause: Option<fsqlite_ast::ConflictAction>,
    compiled_cache_mutation_epoch: u64,
    reverse_unordered_selects: bool,
    ignore_check_constraints: bool,
    is_concurrent_transaction: bool,
    write_commit_epoch: std::num::NonZeroU32,
}

struct SyncAfterTriggerBodyEntry {
    template: Arc<TriggerBodyTemplate>,
    kernel: Arc<TriggerBodyKernel>,
    is_insert: bool,
    or_conflict: Option<fsqlite_ast::ConflictAction>,
}

struct SyncAfterTriggerEntry {
    when_template: Option<Arc<TriggerWhenTemplate>>,
    bodies: SmallVec<[SyncAfterTriggerBodyEntry; 4]>,
}

struct SyncAfterTriggersCache {
    key: SyncAfterTriggersCacheKey,
    entries: SmallVec<[SyncAfterTriggerEntry; 2]>,
}

/// Captured continuation state when [`Connection::try_execute_compiled_insert_replay_row_sync`]
/// yields mid-row (e.g., B-tree leaf split, overflow write, REPLACE victim pass,
/// or a constraint rollback action that needs async execution; bd-fpr5g lever 8).
pub(super) enum SyncInsertReplayYield {
    OuterInsert {
        engine: Box<VdbeEngine>,
        resume_state: Option<SyncResumeState>,
        previous_changes: usize,
        previous_total: usize,
        previous_trigger_steps: usize,
        previous_rowid: i64,
    },
    OuterReplaceVictims {
        affected: usize,
        last_insert_rowid: Option<i64>,
        previous_changes: usize,
        previous_total: usize,
        previous_trigger_steps: usize,
        previous_rowid: i64,
    },
    TriggerBody {
        engine: Box<VdbeEngine>,
        resume_state: Option<SyncResumeState>,
        outer_affected: usize,
        outer_last_insert_rowid: Option<i64>,
        after_insert_rowid: i64,
        patched_values: Option<Vec<SqliteValue>>,
        trigger_idx: usize,
        body_idx: usize,
        body_template: Arc<TriggerBodyTemplate>,
        body_kernel: Arc<TriggerBodyKernel>,
        body_is_insert: bool,
        body_or_conflict: Option<fsqlite_ast::ConflictAction>,
        bound_params: Vec<SqliteValue>,
        trigger_saved_changes: usize,
        trigger_saved_last_insert_rowid: i64,
        body_prev_total_changes: usize,
        body_prev_trigger_step_changes: usize,
        previous_changes: usize,
        previous_total: usize,
        previous_trigger_steps: usize,
        previous_rowid: i64,
    },
    TriggerFromIndex {
        outer_affected: usize,
        outer_last_insert_rowid: Option<i64>,
        after_insert_rowid: i64,
        patched_values: Option<Vec<SqliteValue>>,
        trigger_idx: usize,
        body_idx: usize,
        trigger_saved_state: Option<(usize, i64)>,
        previous_changes: usize,
        previous_total: usize,
        previous_trigger_steps: usize,
        previous_rowid: i64,
    },
    RollbackConstraintError {
        error: FrankenError,
    },
}

/// Outcome of attempting to replay one `INSERT ... SELECT` row and all of its
/// admitted `AFTER INSERT` trigger bodies purely synchronously on a single
/// attached `(VdbeEngine, active_txn)` session (bd-fpr5g lever 8).
pub(super) enum SyncInsertReplayAttempt {
    Finished(Result<CompiledInsertReplayOutcome>),
    RunAsyncFull,
    ResumeAsync(Box<SyncInsertReplayYield>),
}

/// bd-fpr5g lever 6 v2: pre-resolved runtime metadata and cached LIFO AFTER
/// INSERT triggers for a `CompiledInsertReplay` targeting an AFTER-INSERT-only,
/// non-RETURNING, non-FK, non-AUTOINCREMENT, non-generated-column main table
/// with 1:1 column order. Valid while `identity`, `!fk_enforcement_enabled()`,
/// `triggers_version`, and `trigger_frame_schema_epoch` stay unchanged.
struct CompiledInsertReplayDirectPlan {
    runtime_requirements: TableExecutionRuntimeRequirements,
    table_column_count: usize,
    rowid_alias_col_idx: Option<usize>,
    triggers_version: u64,
    trigger_frame_schema_epoch: (u64, u64, u64, u64),
    trigger_frame_schema: Arc<TriggerFrameSchema>,
    after_triggers: SmallVec<[Arc<TriggerDef>; 2]>,
    /// The columns whose NULL the program stores as their DEFAULT
    /// ([`Connection::not_null_defaults_stored`]).
    default_columns: Vec<usize>,
    sync_trigger_cache: RefCell<Option<Arc<SyncAfterTriggersCache>>>,
}

impl CompiledInsertReplayDirectPlan {
    /// Whether `values` is the row the program stores (but for its rowid), so
    /// that the AFTER INSERT triggers can be given it (bd-nndef).
    fn stores_values(&self, values: &[SqliteValue]) -> bool {
        values.len() == self.table_column_count
            && !self
                .default_columns
                .iter()
                .any(|&column| values[column].is_null())
    }
}

pub(super) struct CompiledInsertReplay {
    statement: Statement,
    program: VdbeProgram,
    identity: InsertReplayIdentity,
    cx: Cx,
    direct_after_insert: Option<CompiledInsertReplayDirectPlan>,
}

/// A row's projected result belongs to the outer INSERT, not a synthetic
/// nested statement. Keep it beside the affected count so a successful IGNORE
/// cannot be confused with a returned row, and errors cannot expose a partial
/// successful batch result.
pub(super) struct CompiledInsertReplayOutcome {
    pub(super) changes: usize,
    pub(super) returning_rows: Vec<Row>,
}

/// bd-fpr5g lever 3b: the compiled program of one trigger body statement
/// (a `TriggerBodyTemplate`'s), run without the dispatcher's per-statement
/// validation and rewriting.
///
/// The program is the compiled cache's own entry for the text the ordinary
/// dispatcher compiles for this statement, taken after that dispatcher ran
/// the statement and it succeeded. It stays usable while the replay identity
/// is unchanged and the cache still holds that same entry, which is exactly
/// when the ordinary dispatcher would run it too.
#[derive(Clone, Copy)]
struct TriggerBodyDirectInsert {
    runtime_requirements: TableExecutionRuntimeRequirements,
    is_autoincrement_target: bool,
}

pub(super) struct TriggerBodyKernel {
    program: Arc<VdbeProgram>,
    sql_key: u64,
    sql_text: Arc<str>,
    identity: InsertReplayIdentity,
    /// bd-fpr5g lever 5: `compiled_cache_mutation_epoch` at which `program` was
    /// last verified live in `compiled_cache`, plus the entry's runtime guards
    /// so `trigger_body_kernel_is_current` skips the `RefCell` + LRU probe +
    /// SQL comparison while `compiled_cache` is unchanged. A relaxed atomic
    /// (a plain load and store) so the kernel can be shared by `Arc` and the
    /// connection holding it stays `Send` (bd-a85uz).
    compiled_cache_epoch: AtomicU64,
    reverse_unordered_selects: bool,
    ignore_check_constraints: bool,
    concurrent_mode: Option<bool>,
    plan_statistics_epoch: Option<std::num::NonZeroU32>,
    /// bd-fpr5g lever 2: cached runtime metadata for an admitted one-row
    /// `INSERT ... VALUES` body statement whose program runs directly through
    /// `execute_table_program_with_cx` without re-running `execute_insert_dispatch`'s
    /// per-row trigger/FK/vtab/upsert/returning checks.
    direct_insert: Option<TriggerBodyDirectInsert>,
}

#[cfg(test)]
thread_local! {
    /// Trigger body statements this thread ran through a kernel, for the lib
    /// tests that prove the kernel path is the one taken.
    static TRIGGER_BODY_KERNEL_RUNS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    /// Trigger body INSERTs that took the direct VDBE kernel path (bd-fpr5g lever 2).
    static TRIGGER_BODY_KERNEL_DIRECT_INSERT_RUNS: std::cell::Cell<u64> =
        const { std::cell::Cell::new(0) };
    /// Trigger body UPDATE/DELETE kernel runs that skipped the redundant
    /// active-txn MemDatabase reload because storage cursors read the active txn
    /// directly (bd-fpr5g lever 2).
    static TRIGGER_BODY_KERNEL_SKIPPED_MEMDB_RELOADS: std::cell::Cell<u64> =
        const { std::cell::Cell::new(0) };
    /// Rows this thread replayed through a compiled INSERT row program
    /// (`execute_compiled_insert_replay_row` with its identity unchanged), for
    /// the lib tests of which streams take it (bd-fpr5g lever 5).
    static COMPILED_INSERT_REPLAY_ROWS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    /// Rows that additionally bypassed `execute_insert_dispatch` via
    /// `CompiledInsertReplayDirectPlan` (bd-fpr5g lever 6 v2).
    static COMPILED_INSERT_REPLAY_DIRECT_ROWS: std::cell::Cell<u64> =
        const { std::cell::Cell::new(0) };
}

/// Whether a trigger body template's statement runs through a kernel.
pub(super) enum TriggerBodyKernelSlot {
    /// None yet: the next ordinary run that succeeds captures one.
    Pending,
    Ready(Arc<TriggerBodyKernel>),
    /// The statement's shape is not admitted; it always runs the ordinary way.
    Refused,
}

/// The row image returned by the write program is the source of FK values.
/// Candidate INSERT values and interpreted SET expressions can differ from
/// the row actually written by the DO UPDATE arm.
struct UpsertForeignKeySnapshot {
    columns: Vec<ResultColumn>,
    updated_keys: Vec<usize>,
}

/// Admission only: expressions are still evaluated by the ordinary INSERT
/// program for each written row. In particular, do not evaluate RETURNING
/// against stored rows after AFTER triggers have changed them.
///
/// Function calls (including overridable LIKE/JSON operators), table reads,
/// subqueries, and unknown expression forms retain the existing replay path.
/// Some of those paths materialize at compilation time, so sharing their
/// bytecode could freeze the first row's result. Whitelist rather than guess
/// purity from a function name. Use a worklist rather than recursive Rust
/// calls: SQL expression depth must not become native-stack depth here.
fn reusable_insert_returning(columns: &[fsqlite_ast::ResultColumn]) -> bool {
    use fsqlite_ast::{Expr, Literal, ResultColumn};

    let mut pending = Vec::new();
    for column in columns {
        match column {
            ResultColumn::Star => {}
            ResultColumn::Expr { expr, .. } => pending.push(expr),
            ResultColumn::TableStar(_) => return false,
        }
    }
    while let Some(expr) = pending.pop() {
        match expr {
            Expr::Literal(
                Literal::CurrentTime | Literal::CurrentDate | Literal::CurrentTimestamp,
                _,
            ) => return false,
            Expr::Literal(..) | Expr::Column(..) | Expr::Placeholder(..) => {}
            Expr::BinaryOp { left, right, .. } => {
                pending.push(left.as_ref());
                pending.push(right.as_ref());
            }
            Expr::UnaryOp { expr, .. }
            | Expr::Cast { expr, .. }
            | Expr::Collate { expr, .. }
            | Expr::IsNull { expr, .. } => pending.push(expr.as_ref()),
            Expr::Between { expr, low, high, .. } => {
                pending.push(expr.as_ref());
                pending.push(low.as_ref());
                pending.push(high.as_ref());
            }
            Expr::Case {
                operand,
                whens,
                else_expr,
                ..
            } => {
                if let Some(operand) = operand {
                    pending.push(operand.as_ref());
                }
                for (condition, value) in whens {
                    pending.push(condition);
                    pending.push(value);
                }
                if let Some(value) = else_expr {
                    pending.push(value.as_ref());
                }
            }
            _ => return false,
        }
    }
    true
}

/// bd-newim: `params` with a slot for every parameter the canonicalized
/// statement of `bind_state` reads, so that frozen values bind after them. A
/// caller that bound nothing reads NULLs. `None` when it bound too few.
fn frozen_statement_params(
    bind_state: &BindParamState,
    params: Option<&[SqliteValue]>,
) -> Option<Vec<SqliteValue>> {
    let slots = usize::try_from(bind_state.next_index.saturating_sub(1)).unwrap_or(0);
    match params {
        Some(params) => (params.len() >= slots).then(|| params.to_vec()),
        None => Some(vec![SqliteValue::Null; slots]),
    }
}

/// bd-newim: an expression that reads `value`: a parameter added to `params`,
/// so that every execution runs one SQL text, or a literal past the variable
/// limit.
pub(super) fn freeze_value(value: SqliteValue, params: &mut Vec<SqliteValue>) -> Expr {
    match u32::try_from(params.len() + 1) {
        Ok(slot) if slot <= MAX_VARIABLE_NUMBER => {
            params.push(value);
            Expr::Placeholder(PlaceholderType::Numbered(slot), Span::ZERO)
        }
        _ => value_to_literal_expr(value),
    }
}

impl Connection {
    /// Capture actual child FK values for a rowid UPSERT with one update arm.
    ///
    /// A rowid program reports whether this execution inserted a row through
    /// its last-insert receipt; UPDATE deliberately leaves that receipt empty.
    ///
    /// With one DO UPDATE arm, that also identifies exactly which child keys
    /// the update assigns without evaluating its SET expressions a second time.
    ///
    /// WITHOUT ROWID and multiple DO UPDATE arms need a richer program receipt
    /// to identify the action and taken arm. Keep their existing enforcement
    /// path until that information is available.
    fn upsert_foreign_key_snapshot(
        &self,
        insert: &fsqlite_ast::InsertStatement,
    ) -> Option<UpsertForeignKeySnapshot> {
        if !self.fk_enforcement_enabled()
            || !self.temp_storage_roots().is_empty()
            || self.targets_shadowed_main(&insert.table)
            || insert
                .table
                .schema
                .as_deref()
                .is_some_and(|schema| !schema.eq_ignore_ascii_case("main"))
        {
            return None;
        }
        let mut updates = insert.upsert.iter().filter_map(|clause| match &clause.action {
            fsqlite_ast::UpsertAction::Update { assignments, .. } => Some(assignments.as_slice()),
            fsqlite_ast::UpsertAction::Nothing => None,
        });
        let assignments = updates.next()?;
        if updates.next().is_some() {
            return None;
        }
        let columns = {
            let schema = self.schema.borrow();
            let table = schema
                .iter()
                .find(|table| table.name.eq_ignore_ascii_case(&insert.table.name))?;
            if table.without_rowid || table.foreign_keys.is_empty() {
                return None;
            }
            table
                .columns
                .iter()
                .map(|column| ResultColumn::Expr {
                    expr: Expr::Column(ColumnRef::bare(column.name.clone()), Span::ZERO),
                    alias: None,
                })
                .collect()
        };
        Some(UpsertForeignKeySnapshot {
            columns,
            updated_keys: self.fk_keys_modified_by_update(&insert.table.name, assignments),
        })
    }

    pub(super) fn insert_replay_identity(&self) -> InsertReplayIdentity {
        InsertReplayIdentity {
            schema_cookie: self.schema_cookie(),
            schema_generation: self.schema_generation(),
            function_generation: self.function_registry_generation(),
            concurrent: self.is_concurrent_transaction(),
            text_encoding: self.db_text_encoding.get(),
        }
    }

    pub(super) async fn prepare_compiled_insert_replay(
        &self,
        original: &fsqlite_ast::InsertStatement,
        row_sql: &str,
        source_rows_materialized: bool,
    ) -> Result<Option<CompiledInsertReplay>> {
        // Keep SELECT streaming, UPSERT OLD/NEW routing, non-row-local
        // RETURNING, virtual tables, and attached/TEMP ownership on their established
        // paths. FAIL/ROLLBACK also retain their historical replay entry until
        // their independently nested failure boundaries have a fast-path proof.
        // This is a positive admission rule, not a global fallback bypass.
        //
        // bd-fpr5g lever 5: a SELECT source is admitted when the stream's rows
        // were all evaluated before it started (a materialized chunk): such a
        // row is the same input as an evaluated VALUES row, and nothing is read
        // between rows. A stream whose producer reads its source while rows are
        // inserted keeps the prepared replay.
        let source_admitted = match &original.source {
            InsertSource::Values(rows) => rows.len() > 1,
            InsertSource::Select(_) => source_rows_materialized,
            InsertSource::DefaultValues => false,
        };
        if !source_admitted
            || original.with.is_some()
            || !reusable_insert_returning(&original.returning)
            || !original.upsert.is_empty()
            || matches!(
                original.or_conflict,
                Some(fsqlite_ast::ConflictAction::Fail | fsqlite_ast::ConflictAction::Rollback)
            )
            || original
                .table
                .schema
                .as_deref()
                .is_some_and(|s| !s.eq_ignore_ascii_case("main"))
            || is_sqlite_schema_name(&original.table.name)
            || original.table.name.eq_ignore_ascii_case("sqlite_sequence")
            || self.has_live_vtab_instance(&original.table.name)
            || self.view_index_of(&original.table.name).is_some()
            || self.targets_shadowed_main(&original.table)
            || self
                .temp_table_names
                .borrow()
                .contains(&original.table.name.to_ascii_lowercase())
            || !self.active_txn_is_open_or_borrowed()
            || self.internal_statement_savepoint_depth.get() == 0
            || self.rows_are_watched()
        {
            return Ok(None);
        }
        let event = fsqlite_ast::TriggerEvent::Insert;
        let has_before_insert = self.has_matching_triggers(
            &original.table.name,
            fsqlite_ast::TriggerTiming::Before,
            &event,
        );
        let has_after_insert = self.has_matching_triggers(
            &original.table.name,
            fsqlite_ast::TriggerTiming::After,
            &event,
        );
        if !has_before_insert && !has_after_insert {
            return Ok(None);
        }
        // VALUES have already been materialized by the enclosing dispatcher.
        // Only the parameter-only row template is compiled; source expressions
        // and WHEN expressions must never be folded against a batch snapshot.
        let statement = parse_single_statement(row_sql)?;
        let Statement::Insert(insert) = &statement else {
            return Err(FrankenError::internal(
                "INSERT row template is not an INSERT",
            ));
        };
        // The enclosing replay SQL builder owns original parameter numbering.
        // Reuse its exact row template and value slice, including RETURNING
        // bindings; do not allocate a second parameter namespace here.
        if !reusable_insert_returning(&insert.returning) {
            return Ok(None);
        }
        let identity = self.insert_replay_identity();
        let program = self.compile_table_insert(insert, None, false).await?;
        if self.insert_replay_identity() != identity {
            return Ok(None);
        }
        // bd-fpr5g lever 5: TEMP tables and materialized WITH / view bindings
        // are MemDatabase roots from the connection's TEMP namespace, which no
        // main root shares, and the routing and index suppression a compile
        // applies under them touch only those roots. A main target's template
        // (whose CHECK, DEFAULT and generated expressions read no table) opens
        // none of them, so their presence leaves its program as it is. Checked
        // here rather than assumed: a template that would open one stays on the
        // prepared replay.
        let temp_roots = self.temp_storage_roots();
        if !temp_roots.is_empty()
            && program
                .storage_root_usages()
                .any(|usage| temp_roots.contains(&usage.root_page))
        {
            return Ok(None);
        }
        let direct_after_insert = self.prepare_compiled_insert_replay_direct_plan(
            insert,
            &program,
            has_before_insert,
            has_after_insert,
        )?;
        Ok(Some(CompiledInsertReplay {
            statement,
            program,
            identity,
            cx: self.op_cx_after_background_status(),
            direct_after_insert,
        }))
    }

    fn prepare_compiled_insert_replay_direct_plan(
        &self,
        insert: &fsqlite_ast::InsertStatement,
        program: &VdbeProgram,
        has_before_insert: bool,
        has_after_insert: bool,
    ) -> Result<Option<CompiledInsertReplayDirectPlan>> {
        if has_before_insert
            || !has_after_insert
            || !insert.returning.is_empty()
            || self.fk_enforcement_enabled()
            || fts5_insert_uses_command_column(insert)
            || self.table_has_replace_victim_callbacks(&insert.table.name)
            || self.is_autoincrement_target(&insert.table.name, insert.table.schema.as_deref())
            || !self.insert_program_vtab_instances(insert, program)?.is_empty()
        {
            return Ok(None);
        }
        let layout = self.resolve_insert_target_layout(insert)?;
        let identity_targets = layout.targets.len() == layout.table_column_count
            && layout.explicit_rowid_source == layout.rowid_alias_col_idx
            && layout
                .targets
                .iter()
                .enumerate()
                .all(|(idx, target)| matches!(target, InsertTarget::Column(col_idx) if *col_idx == idx));
        if !identity_targets {
            return Ok(None);
        }
        let trigger_frame_schema = self.cached_trigger_frame_schema(&insert.table)?;
        if trigger_frame_schema.has_generated_columns {
            return Ok(None);
        }
        let target_schema = insert
            .table
            .schema
            .as_deref()
            .unwrap_or_else(|| self.visible_trigger_target_schema(&insert.table.name));
        let event = fsqlite_ast::TriggerEvent::Insert;
        let triggers = self.triggers.borrow();
        let after_triggers: SmallVec<[Arc<TriggerDef>; 2]> = triggers
            .iter()
            .rev()
            .filter(|t| {
                t.table_name.eq_ignore_ascii_case(&insert.table.name)
                    && t.bound_table_schema.eq_ignore_ascii_case(target_schema)
                    && t.timing == fsqlite_ast::TriggerTiming::After
                    && trigger_event_matches(&t.event, &event)
            })
            .cloned()
            .collect();
        drop(triggers);
        if after_triggers.is_empty() {
            return Ok(None);
        }
        let runtime_requirements = self.insert_runtime_requirements(insert)?;
        let default_columns = self
            .not_null_defaults_stored(
                &insert.table.name,
                insert.table.schema.as_deref(),
                insert.or_conflict,
            )
            .into_iter()
            .map(|(column, _)| column)
            .collect();
        Ok(Some(CompiledInsertReplayDirectPlan {
            default_columns,
            runtime_requirements,
            table_column_count: layout.table_column_count,
            rowid_alias_col_idx: layout.rowid_alias_col_idx,
            triggers_version: self.triggers.version(),
            trigger_frame_schema_epoch: self.trigger_frame_schema_epoch(),
            trigger_frame_schema,
            after_triggers,
            sync_trigger_cache: RefCell::new(None),
        }))
    }

    fn resolve_sync_after_triggers_cache(
        &self,
        plan: &CompiledInsertReplay,
        insert: &fsqlite_ast::InsertStatement,
        direct: &CompiledInsertReplayDirectPlan,
    ) -> Option<Arc<SyncAfterTriggersCache>> {
        if direct.after_triggers.is_empty() {
            return None;
        }
        let (reverse_unordered_selects, ignore_check_constraints) = {
            let state = self.pragma_state.borrow();
            (
                state.reverse_unordered_selects,
                state.ignore_check_constraints,
            )
        };
        let key = SyncAfterTriggersCacheKey {
            identity: plan.identity,
            triggers_version: direct.triggers_version,
            dqs_enabled: self.dqs_enabled.get(),
            dml_conflict_clause: insert.or_conflict,
            compiled_cache_mutation_epoch: self.compiled_cache_mutation_epoch.get(),
            reverse_unordered_selects,
            ignore_check_constraints,
            is_concurrent_transaction: self.is_concurrent_transaction(),
            write_commit_epoch: self.compiled_cache_write_commit_epoch.get(),
        };
        if let Some(cached) = direct.sync_trigger_cache.borrow().as_ref()
            && cached.key == key
        {
            return Some(Arc::clone(cached));
        }

        let expected_rows = [false, true, false, true];
        let mut entries = SmallVec::<[SyncAfterTriggerEntry; 2]>::with_capacity(
            direct.after_triggers.len(),
        );
        for trigger in &direct.after_triggers {
            let pin_main_relations = self.trigger_pins_main_relations(trigger);
            let when_template = if trigger.when_clause.is_some() {
                let templates = self.trigger_when_templates.borrow();
                let found = templates.iter().find(|template| {
                    Arc::ptr_eq(&template.shape.trigger, trigger)
                        && template.shape.pin_main_relations == pin_main_relations
                        && template.shape.dqs_enabled == key.dqs_enabled
                        && template.shape.schema_generation == key.identity.schema_generation
                        && template.shape.rows == expected_rows
                        && Arc::ptr_eq(&template.shape.frame_schema, &direct.trigger_frame_schema)
                        && template.guard.is_some()
                })?;
                Some(Arc::clone(found))
            } else {
                None
            };
            let mut bodies =
                SmallVec::<[SyncAfterTriggerBodyEntry; 4]>::with_capacity(trigger.body.len());
            for (index, stmt) in trigger.body.iter().enumerate() {
                if !matches!(
                    stmt,
                    Statement::Insert(_) | Statement::Update(_) | Statement::Delete(_)
                ) {
                    return None;
                }
                let template = {
                    let templates = self.trigger_body_templates.borrow();
                    let found = templates.iter().find(|template| {
                        template.index == index
                            && template.conflict == insert.or_conflict
                            && Arc::ptr_eq(&template.shape.trigger, trigger)
                            && template.shape.pin_main_relations == pin_main_relations
                            && template.shape.dqs_enabled == key.dqs_enabled
                            && template.shape.schema_generation == key.identity.schema_generation
                            && template.shape.rows == expected_rows
                            && Arc::ptr_eq(
                                &template.shape.frame_schema,
                                &direct.trigger_frame_schema,
                            )
                    })?;
                    Arc::clone(found)
                };
                if trigger_statement_raise_directive(&template.statement).is_some()
                    || statement_is_raise_select(&template.statement)
                {
                    return None;
                }
                let kernel = match &*template.kernel.borrow() {
                    TriggerBodyKernelSlot::Ready(kernel) => Arc::clone(kernel),
                    TriggerBodyKernelSlot::Pending | TriggerBodyKernelSlot::Refused => {
                        return None;
                    }
                };
                if !self.trigger_body_kernel_is_current(&kernel)
                    || kernel.program.requires_attached_memdb()
                {
                    return None;
                }
                let is_insert = matches!(&template.statement, Statement::Insert(_));
                if is_insert {
                    let direct_ins = kernel.direct_insert?;
                    if direct_ins.is_autoincrement_target {
                        return None;
                    }
                } else if !matches!(
                    &template.statement,
                    Statement::Update(_) | Statement::Delete(_)
                ) {
                    return None;
                }
                let or_conflict = statement_dml_conflict_clause(&template.statement);
                bodies.push(SyncAfterTriggerBodyEntry {
                    template,
                    kernel,
                    is_insert,
                    or_conflict,
                });
            }
            entries.push(SyncAfterTriggerEntry {
                when_template,
                bodies,
            });
        }
        let cache = Arc::new(SyncAfterTriggersCache { key, entries });
        *direct.sync_trigger_cache.borrow_mut() = Some(Arc::clone(&cache));
        Some(cache)
    }

    /// Execute one compiled `INSERT ... SELECT` row and all of its admitted
    /// `AFTER INSERT` trigger bodies purely synchronously on a single attached
    /// `(VdbeEngine, active_txn)` session without `Box::pin`, async futures,
    /// or per-body `attach_transaction` / `drain_transaction` churn
    /// (bd-fpr5g lever 8).
    #[allow(clippy::too_many_lines)]
    pub(super) fn try_execute_compiled_insert_replay_row_sync(
        &self,
        plan: &CompiledInsertReplay,
        values: &[SqliteValue],
    ) -> SyncInsertReplayAttempt {
        if self.insert_replay_identity() != plan.identity {
            return SyncInsertReplayAttempt::RunAsyncFull;
        }
        let Statement::Insert(insert) = &plan.statement else {
            return SyncInsertReplayAttempt::RunAsyncFull;
        };
        let Some(direct) = plan.direct_after_insert.as_ref() else {
            return SyncInsertReplayAttempt::RunAsyncFull;
        };
        if !direct.stores_values(values)
            || self.fk_enforcement_enabled()
            || self.triggers.version() != direct.triggers_version
            || self.trigger_frame_schema_epoch() != direct.trigger_frame_schema_epoch
            || !*self.reject_mem_fallback.borrow()
            || plan.program.requires_attached_memdb()
            || self.active_txn.borrow().is_none()
            || self.retained_autocommit_txn.borrow().is_some()
            || self.memdb_rows_owed.get()
            || !self.pending_memdb_direct_upserts.borrow().is_empty()
            || self.has_pending_direct_write_runs()
            || hot_path_profile_enabled()
            || self.internal_statement_savepoint_depth.get() == 0
            || tracing::enabled!(target: "fsqlite.execution", tracing::Level::DEBUG)
            || tracing::enabled!(target: "fsqlite.trace_export", tracing::Level::DEBUG)
            || self.pragma_state.borrow().query_only
            || self.pager.is_readonly()
            || self.guard_mutation_encoding_supported(&plan.statement).is_err()
            || self.background_status().is_err()
        {
            return SyncInsertReplayAttempt::RunAsyncFull;
        }
        let Ok(page_size) = page_size_from_pragma_state(self.pragma_state.borrow().page_size)
        else {
            return SyncInsertReplayAttempt::RunAsyncFull;
        };
        let Ok(concurrent_session_id) = self.ensure_cached_concurrent_session_id() else {
            return SyncInsertReplayAttempt::RunAsyncFull;
        };
        if validate_bound_parameters(&plan.program, values).is_err() {
            return SyncInsertReplayAttempt::RunAsyncFull;
        }
        let cached_triggers = if direct.after_triggers.is_empty() {
            None
        } else {
            if !self.trigger_body_kernel_allowed() {
                return SyncInsertReplayAttempt::RunAsyncFull;
            }
            let Some(cache) = self.resolve_sync_after_triggers_cache(plan, insert, direct) else {
                return SyncInsertReplayAttempt::RunAsyncFull;
            };
            Some(cache)
        };

        #[cfg(test)]
        {
            COMPILED_INSERT_REPLAY_ROWS.with(|rows| rows.set(rows.get() + 1));
            COMPILED_INSERT_REPLAY_DIRECT_ROWS.with(|rows| rows.set(rows.get() + 1));
        }
        self.note_live_vtab_shadow_write(&plan.statement);
        self.clear_table_program_error_state();
        self.reset_top_level_statement_tracking();
        self.sync_change_tracking_context();
        let _depth = self.enter_statement_exec();
        let _conflict = DmlConflictClauseGuard::new(&self.dml_conflict_clause, insert.or_conflict);
        if self.statement_may_invalidate_fk_parent_cache(&plan.statement) {
            self.clear_fk_parent_validation_cache();
        }
        self.clear_prepared_direct_insert_append_hint();
        let previous_changes = self.last_changes.get();
        let previous_total = self.total_changes.get();
        let previous_trigger_steps = self.trigger_step_changes.get();
        let previous_rowid = self.current_last_insert_rowid();

        self.last_replace_victims.borrow_mut().clear();
        *self.pending_staged_replace_write.borrow_mut() = None;
        let txn = self.active_txn.borrow_mut().take();
        let cookie = *self.schema_cookie.borrow();
        let prepared = self.prepare_table_program_engine(
            &plan.program,
            Some(values),
            None,
            &plan.cx,
            txn,
            cookie,
            concurrent_session_id,
            direct.runtime_requirements,
            None,
            true,
            page_size,
            false,
            None,
            true,
            false,
            Vec::new(),
            Some(self.statement_parallel_workers_for_program(&plan.program)),
            false,
        );
        let mut engine = match prepared {
            PreparedTableProgramEngine::Ready { engine, .. } => engine,
            PreparedTableProgramEngine::ValidationFailed { error, txn, engine } => {
                let err = self
                    .apply_table_program_cx_outcome(Err(error), txn, Some(engine), true, true)
                    .expect_err("validation failed must produce error");
                self.restore_failed_statement_tracking(
                    statement_preserves_prior_changes_on_constraint(&plan.statement),
                    &err,
                    previous_changes,
                    previous_total,
                    previous_trigger_steps,
                    previous_rowid,
                );
                return SyncInsertReplayAttempt::ResumeAsync(Box::new(
                    SyncInsertReplayYield::RollbackConstraintError { error: err },
                ));
            }
        };

        let elide_stmt_journal = self.statement_elides_stmt_journal.get();
        let outer_exec =
            engine.try_execute_with_borrowed_bindings_sync(&plan.program, Some(values), None);
        let (outer_affected, outer_last_insert_rowid) = match outer_exec {
            Ok(SyncExecuteAttempt::Finished(ExecOutcome::Done)) => {
                if engine.has_replace_victims_or_staged_write() {
                    let ((result, txn_back), engine_back) = finish_table_program_outcome(
                        engine,
                        &plan.program,
                        &self.db,
                        false,
                        false,
                        elide_stmt_journal,
                        Ok(ExecOutcome::Done),
                    );
                    match self.apply_table_program_cx_outcome(
                        result,
                        txn_back,
                        engine_back,
                        true,
                        true,
                    ) {
                        Ok((_, affected, last_insert_rowid)) => {
                            return SyncInsertReplayAttempt::ResumeAsync(Box::new(
                                SyncInsertReplayYield::OuterReplaceVictims {
                                    affected,
                                    last_insert_rowid,
                                    previous_changes,
                                    previous_total,
                                    previous_trigger_steps,
                                    previous_rowid,
                                },
                            ));
                        }
                        Err(err) => {
                            self.restore_failed_statement_tracking(
                                statement_preserves_prior_changes_on_constraint(&plan.statement),
                                &err,
                                previous_changes,
                                previous_total,
                                previous_trigger_steps,
                                previous_rowid,
                            );
                            return SyncInsertReplayAttempt::ResumeAsync(Box::new(
                                SyncInsertReplayYield::RollbackConstraintError { error: err },
                            ));
                        }
                    }
                }
                let affected = engine.changes();
                let last_insert_rowid = engine.last_insert_rowid();
                let memdb_safe = engine.storage_cursor_memdb_count_shortcuts_safe();
                self.clear_table_program_error_state();
                if let Some(rid) = last_insert_rowid {
                    self.set_last_insert_rowid_without_sync(rid);
                }
                self.memdb_storage_count_shortcuts_safe.set(memdb_safe);
                if !memdb_safe {
                    self.memdb_rows_loaded.set(false);
                    self.memdb_requires_active_txn_reload.set(true);
                }
                (affected, last_insert_rowid)
            }
            Ok(SyncExecuteAttempt::YieldToAsync(resume_state)) => {
                return SyncInsertReplayAttempt::ResumeAsync(Box::new(
                    SyncInsertReplayYield::OuterInsert {
                        engine,
                        resume_state,
                        previous_changes,
                        previous_total,
                        previous_trigger_steps,
                        previous_rowid,
                    },
                ));
            }
            Ok(SyncExecuteAttempt::Finished(outcome)) => {
                let ((result, txn_back), engine_back) = finish_table_program_outcome(
                    engine,
                    &plan.program,
                    &self.db,
                    false,
                    false,
                    elide_stmt_journal,
                    Ok(outcome),
                );
                let err = self
                    .apply_table_program_cx_outcome(result, txn_back, engine_back, true, true)
                    .expect_err("non-Done outcome must be error");
                self.restore_failed_statement_tracking(
                    statement_preserves_prior_changes_on_constraint(&plan.statement),
                    &err,
                    previous_changes,
                    previous_total,
                    previous_trigger_steps,
                    previous_rowid,
                );
                return SyncInsertReplayAttempt::ResumeAsync(Box::new(
                    SyncInsertReplayYield::RollbackConstraintError { error: err },
                ));
            }
            Err(err) => {
                let ((result, txn_back), engine_back) = finish_table_program_outcome(
                    engine,
                    &plan.program,
                    &self.db,
                    false,
                    false,
                    elide_stmt_journal,
                    Err(err),
                );
                let err = self
                    .apply_table_program_cx_outcome(result, txn_back, engine_back, true, true)
                    .expect_err("Err outcome must produce error");
                self.restore_failed_statement_tracking(
                    statement_preserves_prior_changes_on_constraint(&plan.statement),
                    &err,
                    previous_changes,
                    previous_total,
                    previous_trigger_steps,
                    previous_rowid,
                );
                return SyncInsertReplayAttempt::ResumeAsync(Box::new(
                    SyncInsertReplayYield::RollbackConstraintError { error: err },
                ));
            }
        };

        let park_engine_and_txn = |mut engine: Box<VdbeEngine>| -> Result<()> {
            let memdb_safe = engine.storage_cursor_memdb_count_shortcuts_safe();
            let has_retained_cursors = !engine.storage_cursors_empty() && engine.has_txn_page_io();
            let txn_back = if has_retained_cursors {
                engine.drain_transaction()
            } else {
                engine.take_transaction()?
            };
            *self.cached_vdbe_engine.borrow_mut() = Some(engine);
            if let Some(txn) = txn_back {
                *self.active_txn.borrow_mut() = Some(txn);
            }
            self.memdb_storage_count_shortcuts_safe.set(memdb_safe);
            if !memdb_safe {
                self.memdb_rows_loaded.set(false);
                self.memdb_requires_active_txn_reload.set(true);
            }
            Ok(())
        };

        if outer_affected > 0
            && let Some(cached_triggers) = cached_triggers
        {
            #[cfg(test)]
            record_trigger_stack_probe(trigger_probe_site::FIRE_TRIGGERS);
            let after_insert_rowid = self.current_last_insert_rowid();
            let patched_values = if let Some(ipk_idx) = direct.rowid_alias_col_idx
                && !matches!(values.get(ipk_idx), Some(SqliteValue::Integer(id)) if *id == after_insert_rowid)
            {
                let mut patched = SmallVec::<[SqliteValue; 8]>::with_capacity(values.len());
                patched.extend(values.iter().cloned());
                if ipk_idx < patched.len() {
                    patched[ipk_idx] = SqliteValue::Integer(after_insert_rowid);
                }
                Some(patched)
            } else {
                None
            };
            let new_values_slice = patched_values.as_deref().unwrap_or(values);
            let _materialized_scope = MaterializedBindingsVisibilityGuard::for_trigger_scope(self);
            let base_frame = match self.make_trigger_frame_with_schema(
                &insert.table,
                Arc::clone(&direct.trigger_frame_schema),
                None,
                Some(new_values_slice),
                None,
                Some(after_insert_rowid),
                None,
            ) {
                Ok(frame) => frame,
                Err(err) => {
                    let _ = park_engine_and_txn(engine);
                    self.record_after_trigger_error_state(outer_affected, outer_last_insert_rowid);
                    self.restore_failed_statement_tracking(
                        statement_preserves_prior_changes_on_constraint(&plan.statement),
                        &err,
                        previous_changes,
                        previous_total,
                        previous_trigger_steps,
                        previous_rowid,
                    );
                    return SyncInsertReplayAttempt::ResumeAsync(Box::new(
                        SyncInsertReplayYield::RollbackConstraintError { error: err },
                    ));
                }
            };
            let mut bound_params = SmallVec::<[SqliteValue; 4]>::new();

            for (trigger_idx, cached_trig) in cached_triggers.entries.iter().enumerate() {
                let trigger = &direct.after_triggers[trigger_idx];
                if self.trigger_recursion_suppressed(trigger) {
                    continue;
                }
                if let Err(err) = self.ensure_trigger_admission_available() {
                    let _ = park_engine_and_txn(engine);
                    self.record_after_trigger_error_state(outer_affected, outer_last_insert_rowid);
                    self.restore_failed_statement_tracking(
                        statement_preserves_prior_changes_on_constraint(&plan.statement),
                        &err,
                        previous_changes,
                        previous_total,
                        previous_trigger_steps,
                        previous_rowid,
                    );
                    return SyncInsertReplayAttempt::ResumeAsync(Box::new(
                        SyncInsertReplayYield::RollbackConstraintError { error: err },
                    ));
                }
                let _frame_guard = self.push_trigger_frame(&trigger.name, trigger.temporary);
                if let Some(when_template) = cached_trig.when_template.as_ref() {
                    let Some(guard) = when_template.guard.as_ref() else {
                        let _ = park_engine_and_txn(engine);
                        return SyncInsertReplayAttempt::ResumeAsync(Box::new(
                            SyncInsertReplayYield::TriggerFromIndex {
                                outer_affected,
                                outer_last_insert_rowid,
                                after_insert_rowid,
                                patched_values: patched_values.map(SmallVec::into_vec),
                                trigger_idx,
                                body_idx: 0,
                                trigger_saved_state: None,
                                previous_changes,
                                previous_total,
                                previous_trigger_steps,
                                previous_rowid,
                            },
                        ));
                    };
                    #[cfg(test)]
                    TRIGGER_WHEN_DIRECT_PARAM_EVALS.with(|count| count.set(count.get() + 1));
                    match guard.compiled.eval_truthiness(Some(&base_frame), &[], true) {
                        Some(CompiledTruth::True) => {}
                        Some(CompiledTruth::False | CompiledTruth::Null) => continue,
                        None => {
                            let _ = park_engine_and_txn(engine);
                            return SyncInsertReplayAttempt::ResumeAsync(Box::new(
                                SyncInsertReplayYield::TriggerFromIndex {
                                    outer_affected,
                                    outer_last_insert_rowid,
                                    after_insert_rowid,
                                    patched_values: patched_values.map(SmallVec::into_vec),
                                    trigger_idx,
                                    body_idx: 0,
                                    trigger_saved_state: None,
                                    previous_changes,
                                    previous_total,
                                    previous_trigger_steps,
                                    previous_rowid,
                                },
                            ));
                        }
                    }
                }

                let change_tracking_guard = TriggerChangeTrackingRestoreGuard::new(self);
                for (body_idx, cached_body) in cached_trig.bodies.iter().enumerate() {
                    if !cached_body
                        .template
                        .params_into(&base_frame, &mut bound_params)
                    {
                        let saved = change_tracking_guard.disarm();
                        let _ = park_engine_and_txn(engine);
                        return SyncInsertReplayAttempt::ResumeAsync(Box::new(
                            SyncInsertReplayYield::TriggerFromIndex {
                                outer_affected,
                                outer_last_insert_rowid,
                                after_insert_rowid,
                                patched_values: patched_values.map(SmallVec::into_vec),
                                trigger_idx,
                                body_idx,
                                trigger_saved_state: Some(saved),
                                previous_changes,
                                previous_total,
                                previous_trigger_steps,
                                previous_rowid,
                            },
                        ));
                    }
                    if cached_body
                        .template
                        .where_guards_armed
                        .load(AtomicOrdering::Relaxed)
                        && cached_body
                            .template
                            .where_rules_out_every_row(&bound_params)
                    {
                        self.set_statement_change_count(0);
                        continue;
                    }
                    #[cfg(test)]
                    {
                        record_trigger_stack_probe(trigger_probe_site::TRIGGER_REENTRY);
                        TRIGGER_BODY_KERNEL_RUNS.with(|runs| runs.set(runs.get() + 1));
                        if cached_body.is_insert {
                            TRIGGER_BODY_KERNEL_DIRECT_INSERT_RUNS
                                .with(|runs| runs.set(runs.get() + 1));
                        } else if !self.skip_statement_memdb_refresh.get()
                            && self.memdb_requires_active_txn_reload.get()
                        {
                            TRIGGER_BODY_KERNEL_SKIPPED_MEMDB_RELOADS
                                .with(|runs| runs.set(runs.get() + 1));
                        }
                    }
                    let body_prev_total_changes = self.total_changes.get();
                    let body_prev_trigger_step_changes = self.trigger_step_changes.get();
                    self.txn_replay_note_statement(&cached_body.template.statement);
                    self.retained_flush_dropped_pending_writes.set(false);
                    self.txn_metrics_note_write();
                    let body_params = (!bound_params.is_empty()).then_some(bound_params.as_slice());
                    if let Some(params_slice) = body_params
                        && validate_bound_parameters(&cached_body.kernel.program, params_slice)
                            .is_err()
                    {
                        let saved = change_tracking_guard.disarm();
                        let _ = park_engine_and_txn(engine);
                        return SyncInsertReplayAttempt::ResumeAsync(Box::new(
                            SyncInsertReplayYield::TriggerFromIndex {
                                outer_affected,
                                outer_last_insert_rowid,
                                after_insert_rowid,
                                patched_values: patched_values.map(SmallVec::into_vec),
                                trigger_idx,
                                body_idx,
                                trigger_saved_state: Some(saved),
                                previous_changes,
                                previous_total,
                                previous_trigger_steps,
                                previous_rowid,
                            },
                        ));
                    }
                    engine.reset_for_reuse_same_txn_sync(
                        cached_body.kernel.program.register_count(),
                    );
                    match engine.try_execute_with_borrowed_bindings_sync(
                        &cached_body.kernel.program,
                        body_params,
                        None,
                    ) {
                        Ok(SyncExecuteAttempt::Finished(ExecOutcome::Done))
                            if !engine.has_replace_victims_or_staged_write() =>
                        {
                            let body_changes = engine.changes();
                            if cached_body.is_insert
                                && let Some(rid) = engine.last_insert_rowid()
                            {
                                self.set_last_insert_rowid_without_sync(rid);
                            }
                            self.record_statement_changes(body_changes);
                            let step_total_delta = self
                                .total_changes
                                .get()
                                .saturating_sub(body_prev_total_changes);
                            self.trigger_step_changes.set(
                                body_prev_trigger_step_changes.saturating_add(step_total_delta),
                            );
                            cached_body
                                .template
                                .where_guards_armed
                                .store(true, AtomicOrdering::Relaxed);
                        }
                        Ok(SyncExecuteAttempt::YieldToAsync(resume_state)) => {
                            let (trigger_saved_changes, trigger_saved_last_insert_rowid) =
                                change_tracking_guard.disarm();
                            return SyncInsertReplayAttempt::ResumeAsync(Box::new(
                                SyncInsertReplayYield::TriggerBody {
                                    engine,
                                    resume_state,
                                    outer_affected,
                                    outer_last_insert_rowid,
                                    after_insert_rowid,
                                    patched_values: patched_values.map(SmallVec::into_vec),
                                    trigger_idx,
                                    body_idx,
                                    body_template: Arc::clone(&cached_body.template),
                                    body_kernel: Arc::clone(&cached_body.kernel),
                                    body_is_insert: cached_body.is_insert,
                                    body_or_conflict: cached_body.or_conflict,
                                    bound_params: bound_params.into_vec(),
                                    trigger_saved_changes,
                                    trigger_saved_last_insert_rowid,
                                    body_prev_total_changes,
                                    body_prev_trigger_step_changes,
                                    previous_changes,
                                    previous_total,
                                    previous_trigger_steps,
                                    previous_rowid,
                                },
                            ));
                        }
                        Ok(SyncExecuteAttempt::Finished(ExecOutcome::Done)) => {
                            // Rare: REPLACE victims recorded by a trigger body.
                            let (trigger_saved_changes, trigger_saved_last_insert_rowid) =
                                change_tracking_guard.disarm();
                            let ((result, txn_back), engine_back) = finish_table_program_outcome(
                                engine,
                                &cached_body.kernel.program,
                                &self.db,
                                false,
                                false,
                                elide_stmt_journal,
                                Ok(ExecOutcome::Done),
                            );
                            let _ = self.apply_table_program_cx_outcome(
                                result,
                                txn_back,
                                engine_back,
                                cached_body.is_insert,
                                true,
                            );
                            return SyncInsertReplayAttempt::ResumeAsync(Box::new(
                                SyncInsertReplayYield::TriggerFromIndex {
                                    outer_affected,
                                    outer_last_insert_rowid,
                                    after_insert_rowid,
                                    patched_values: patched_values.map(SmallVec::into_vec),
                                    trigger_idx,
                                    body_idx,
                                    trigger_saved_state: Some((
                                        trigger_saved_changes,
                                        trigger_saved_last_insert_rowid,
                                    )),
                                    previous_changes,
                                    previous_total,
                                    previous_trigger_steps,
                                    previous_rowid,
                                },
                            ));
                        }
                        Ok(SyncExecuteAttempt::Finished(outcome)) => {
                            let ((result, txn_back), engine_back) = finish_table_program_outcome(
                                engine,
                                &cached_body.kernel.program,
                                &self.db,
                                false,
                                false,
                                elide_stmt_journal,
                                Ok(outcome),
                            );
                            let err = self
                                .apply_table_program_cx_outcome(
                                    result,
                                    txn_back,
                                    engine_back,
                                    cached_body.is_insert,
                                    true,
                                )
                                .expect_err("non-Done outcome must produce error");
                            let err = Self::qualify_missing_target_table(
                                err,
                                &cached_body.template.statement,
                            );
                            let err = trigger_body_missing_table_error(
                                err,
                                trigger,
                                &trigger.body[body_idx],
                            );
                            drop(change_tracking_guard);
                            self.record_after_trigger_error_state(
                                outer_affected,
                                outer_last_insert_rowid,
                            );
                            self.restore_failed_statement_tracking(
                                statement_preserves_prior_changes_on_constraint(&plan.statement),
                                &err,
                                previous_changes,
                                previous_total,
                                previous_trigger_steps,
                                previous_rowid,
                            );
                            return SyncInsertReplayAttempt::ResumeAsync(Box::new(
                                SyncInsertReplayYield::RollbackConstraintError { error: err },
                            ));
                        }
                        Err(err) => {
                            let ((result, txn_back), engine_back) = finish_table_program_outcome(
                                engine,
                                &cached_body.kernel.program,
                                &self.db,
                                false,
                                false,
                                elide_stmt_journal,
                                Err(err),
                            );
                            let err = self
                                .apply_table_program_cx_outcome(
                                    result,
                                    txn_back,
                                    engine_back,
                                    cached_body.is_insert,
                                    true,
                                )
                                .expect_err("Err outcome must produce error");
                            let err = Self::qualify_missing_target_table(
                                err,
                                &cached_body.template.statement,
                            );
                            let err = trigger_body_missing_table_error(
                                err,
                                trigger,
                                &trigger.body[body_idx],
                            );
                            drop(change_tracking_guard);
                            self.record_after_trigger_error_state(
                                outer_affected,
                                outer_last_insert_rowid,
                            );
                            self.restore_failed_statement_tracking(
                                statement_preserves_prior_changes_on_constraint(&plan.statement),
                                &err,
                                previous_changes,
                                previous_total,
                                previous_trigger_steps,
                                previous_rowid,
                            );
                            return SyncInsertReplayAttempt::ResumeAsync(Box::new(
                                SyncInsertReplayYield::RollbackConstraintError { error: err },
                            ));
                        }
                    }
                }
                drop(change_tracking_guard);
            }
        }

        if let Err(err) = park_engine_and_txn(engine) {
            self.restore_failed_statement_tracking(
                statement_preserves_prior_changes_on_constraint(&plan.statement),
                &err,
                previous_changes,
                previous_total,
                previous_trigger_steps,
                previous_rowid,
            );
            return SyncInsertReplayAttempt::Finished(Err(err));
        }
        self.record_statement_changes(outer_affected);
        SyncInsertReplayAttempt::Finished(Ok(CompiledInsertReplayOutcome {
            changes: self.last_changes.get(),
            returning_rows: Vec::new(),
        }))
    }

    /// Cold async continuation when [`Self::try_execute_compiled_insert_replay_row_sync`]
    /// yields mid-row (e.g., B-tree leaf split, overflow page, or constraint
    /// rollback; bd-fpr5g lever 8).
    #[cold]
    #[allow(clippy::too_many_lines)]
    pub(super) async fn finish_compiled_insert_replay_row_from_yield(
        &self,
        plan: &CompiledInsertReplay,
        values: &[SqliteValue],
        yielded: SyncInsertReplayYield,
    ) -> Result<CompiledInsertReplayOutcome> {
        let Statement::Insert(insert) = &plan.statement else {
            return Err(FrankenError::internal(
                "compiled INSERT row lost its statement",
            ));
        };
        let Some(direct) = plan.direct_after_insert.as_ref() else {
            return Err(FrankenError::internal(
                "compiled INSERT row yield lost its direct plan",
            ));
        };
        let _depth = self.enter_statement_exec();
        let _conflict = DmlConflictClauseGuard::new(&self.dml_conflict_clause, insert.or_conflict);
        let elide_stmt_journal = self.statement_elides_stmt_journal.get();

        match yielded {
            SyncInsertReplayYield::RollbackConstraintError { error } => {
                self.maybe_rollback_transaction_for_conflict_action(
                    statement_rolls_back_transaction_on_constraint(&plan.statement),
                    false,
                    &error,
                )
                .await?;
                Err(error)
            }
            SyncInsertReplayYield::OuterInsert {
                engine,
                resume_state,
                previous_changes,
                previous_total,
                previous_trigger_steps,
                previous_rowid,
            } => {
                let ((result, txn_back), engine_back) = Box::pin(finish_table_program_with_db_async(
                    engine,
                    false,
                    &plan.program,
                    Some(values),
                    &self.db,
                    false,
                    None,
                    false,
                    elide_stmt_journal,
                    resume_state,
                ))
                .await;
                let res = self.apply_table_program_cx_outcome(
                    result,
                    txn_back,
                    engine_back,
                    true,
                    true,
                );
                let (_, mut affected, mut last_insert_rowid) = match res {
                    Ok(ok) => ok,
                    Err(error) => {
                        self.restore_failed_statement_tracking(
                            statement_preserves_prior_changes_on_constraint(&plan.statement),
                            &error,
                            previous_changes,
                            previous_total,
                            previous_trigger_steps,
                            previous_rowid,
                        );
                        self.maybe_rollback_transaction_for_conflict_action(
                            statement_rolls_back_transaction_on_constraint(&plan.statement),
                            false,
                            &error,
                        )
                        .await?;
                        return Err(error);
                    }
                };
                if !self.last_replace_victims.borrow().is_empty()
                    || self.pending_staged_replace_write.borrow().is_some()
                {
                    let (staged_changes, staged_rowid) =
                        Box::pin(self.enforce_fk_on_replace_victims(&insert.table)).await?;
                    affected += staged_changes;
                    if let Some(rid) = staged_rowid {
                        last_insert_rowid = Some(rid);
                    }
                }
                if affected > 0 {
                    let after_insert_rowid = self.current_last_insert_rowid();
                    let trigger_result = if let Some(ipk_idx) = direct.rowid_alias_col_idx
                        && !matches!(values.get(ipk_idx), Some(SqliteValue::Integer(id)) if *id == after_insert_rowid)
                    {
                        let mut patched = SmallVec::<[SqliteValue; 8]>::with_capacity(values.len());
                        patched.extend(values.iter().cloned());
                        if ipk_idx < patched.len() {
                            patched[ipk_idx] = SqliteValue::Integer(after_insert_rowid);
                        }
                        Box::pin(self.fire_after_triggers_with_cached_plan(
                            &insert.table,
                            &direct.trigger_frame_schema,
                            &direct.after_triggers,
                            &patched,
                            after_insert_rowid,
                        ))
                        .await
                    } else {
                        Box::pin(self.fire_after_triggers_with_cached_plan(
                            &insert.table,
                            &direct.trigger_frame_schema,
                            &direct.after_triggers,
                            values,
                            after_insert_rowid,
                        ))
                        .await
                    };
                    if let Err(error) = trigger_result {
                        self.record_after_trigger_error_state(affected, last_insert_rowid);
                        self.restore_failed_statement_tracking(
                            statement_preserves_prior_changes_on_constraint(&plan.statement),
                            &error,
                            previous_changes,
                            previous_total,
                            previous_trigger_steps,
                            previous_rowid,
                        );
                        self.maybe_rollback_transaction_for_conflict_action(
                            statement_rolls_back_transaction_on_constraint(&plan.statement),
                            false,
                            &error,
                        )
                        .await?;
                        return Err(error);
                    }
                }
                self.record_statement_changes(affected);
                Ok(CompiledInsertReplayOutcome {
                    changes: self.last_changes.get(),
                    returning_rows: Vec::new(),
                })
            }
            SyncInsertReplayYield::OuterReplaceVictims {
                mut affected,
                mut last_insert_rowid,
                previous_changes,
                previous_total,
                previous_trigger_steps,
                previous_rowid,
            } => {
                let (staged_changes, staged_rowid) =
                    Box::pin(self.enforce_fk_on_replace_victims(&insert.table)).await?;
                affected += staged_changes;
                if let Some(rid) = staged_rowid {
                    last_insert_rowid = Some(rid);
                }
                if affected > 0 {
                    let after_insert_rowid = self.current_last_insert_rowid();
                    let trigger_result = if let Some(ipk_idx) = direct.rowid_alias_col_idx
                        && !matches!(values.get(ipk_idx), Some(SqliteValue::Integer(id)) if *id == after_insert_rowid)
                    {
                        let mut patched = SmallVec::<[SqliteValue; 8]>::with_capacity(values.len());
                        patched.extend(values.iter().cloned());
                        if ipk_idx < patched.len() {
                            patched[ipk_idx] = SqliteValue::Integer(after_insert_rowid);
                        }
                        Box::pin(self.fire_after_triggers_with_cached_plan(
                            &insert.table,
                            &direct.trigger_frame_schema,
                            &direct.after_triggers,
                            &patched,
                            after_insert_rowid,
                        ))
                        .await
                    } else {
                        Box::pin(self.fire_after_triggers_with_cached_plan(
                            &insert.table,
                            &direct.trigger_frame_schema,
                            &direct.after_triggers,
                            values,
                            after_insert_rowid,
                        ))
                        .await
                    };
                    if let Err(error) = trigger_result {
                        self.record_after_trigger_error_state(affected, last_insert_rowid);
                        self.restore_failed_statement_tracking(
                            statement_preserves_prior_changes_on_constraint(&plan.statement),
                            &error,
                            previous_changes,
                            previous_total,
                            previous_trigger_steps,
                            previous_rowid,
                        );
                        self.maybe_rollback_transaction_for_conflict_action(
                            statement_rolls_back_transaction_on_constraint(&plan.statement),
                            false,
                            &error,
                        )
                        .await?;
                        return Err(error);
                    }
                }
                self.record_statement_changes(affected);
                Ok(CompiledInsertReplayOutcome {
                    changes: self.last_changes.get(),
                    returning_rows: Vec::new(),
                })
            }
            SyncInsertReplayYield::TriggerBody {
                engine,
                resume_state,
                outer_affected,
                outer_last_insert_rowid,
                after_insert_rowid,
                patched_values,
                trigger_idx,
                body_idx,
                body_template,
                body_kernel,
                body_is_insert,
                body_or_conflict,
                bound_params,
                trigger_saved_changes,
                trigger_saved_last_insert_rowid,
                body_prev_total_changes,
                body_prev_trigger_step_changes,
                previous_changes,
                previous_total,
                previous_trigger_steps,
                previous_rowid,
            } => {
                let trigger_result: Result<()> = async {
                    let new_values_slice = patched_values.as_deref().unwrap_or(values);
                    let _materialized_scope =
                        MaterializedBindingsVisibilityGuard::for_trigger_scope(self);
                    let base_frame = self.make_trigger_frame_with_schema(
                        &insert.table,
                        Arc::clone(&direct.trigger_frame_schema),
                        None,
                        Some(new_values_slice),
                        None,
                        Some(after_insert_rowid),
                        None,
                    )?;
                    let trigger = &direct.after_triggers[trigger_idx];
                    {
                        let _frame_guard =
                            self.push_trigger_frame(&trigger.name, trigger.temporary);
                        let _change_tracking_guard = TriggerChangeTrackingRestoreGuard::from_saved(
                            self,
                            trigger_saved_changes,
                            trigger_saved_last_insert_rowid,
                        );
                        {
                            let _body_depth = self.enter_statement_exec();
                            let _body_conflict = DmlConflictClauseGuard::new(
                                &self.dml_conflict_clause,
                                body_or_conflict,
                            );
                            let body_params =
                                (!bound_params.is_empty()).then_some(bound_params.as_slice());
                            let ((result, txn_back), engine_back) =
                                Box::pin(finish_table_program_with_db_async(
                                    engine,
                                    false,
                                    &body_kernel.program,
                                    body_params,
                                    &self.db,
                                    false,
                                    None,
                                    false,
                                    elide_stmt_journal,
                                    resume_state,
                                ))
                                .await;
                            let res = self.apply_table_program_cx_outcome(
                                result,
                                txn_back,
                                engine_back,
                                body_is_insert,
                                true,
                            );
                            let (_, mut body_affected, _) = match res {
                                Ok(ok) => ok,
                                Err(err) => {
                                    let err = Self::qualify_missing_target_table(
                                        err,
                                        &body_template.statement,
                                    );
                                    return Err(trigger_body_missing_table_error(
                                        err,
                                        trigger,
                                        &trigger.body[body_idx],
                                    ));
                                }
                            };
                            if !self.last_replace_victims.borrow().is_empty()
                                || self.pending_staged_replace_write.borrow().is_some()
                            {
                                let victim_table = match &body_template.statement {
                                    Statement::Insert(ins) => Some(&ins.table),
                                    Statement::Update(upd) => Some(&upd.table.name),
                                    _ => None,
                                };
                                if let Some(table_name) = victim_table {
                                    let (staged_changes, _) =
                                        Box::pin(self.enforce_fk_on_replace_victims(table_name))
                                            .await?;
                                    body_affected += staged_changes;
                                }
                            }
                            self.record_statement_changes(body_affected);
                            let step_total_delta = self
                                .total_changes
                                .get()
                                .saturating_sub(body_prev_total_changes);
                            self.trigger_step_changes.set(
                                body_prev_trigger_step_changes.saturating_add(step_total_delta),
                            );
                            body_template
                                .where_guards_armed
                                .store(true, AtomicOrdering::Relaxed);
                        }
                        let pin_main_relations = self.trigger_pins_main_relations(trigger);
                        let mut rest_params = SmallVec::<[SqliteValue; 4]>::new();
                        for (idx, stmt) in trigger.body.iter().enumerate().skip(body_idx + 1) {
                            let bound_stmt = self.bound_trigger_body_statement(
                                trigger,
                                idx,
                                stmt,
                                &base_frame,
                                pin_main_relations,
                                &mut rest_params,
                            );
                            match Box::pin(self.execute_bound_trigger_statement(
                                bound_stmt.statement(),
                                bound_stmt.template(),
                                &rest_params,
                            ))
                            .await
                            .map_err(|error| trigger_body_missing_table_error(error, trigger, stmt))?
                            {
                                TriggerStatementOutcome::Continue => {}
                                TriggerStatementOutcome::SkipDml => return Ok(()),
                            }
                        }
                    }
                    if trigger_idx + 1 < direct.after_triggers.len() {
                        Box::pin(self.run_after_trigger_list(
                            &direct.after_triggers[trigger_idx + 1..],
                            &base_frame,
                        ))
                        .await?;
                    }
                    Ok(())
                }
                .await;
                if let Err(error) = trigger_result {
                    self.record_after_trigger_error_state(outer_affected, outer_last_insert_rowid);
                    self.restore_failed_statement_tracking(
                        statement_preserves_prior_changes_on_constraint(&plan.statement),
                        &error,
                        previous_changes,
                        previous_total,
                        previous_trigger_steps,
                        previous_rowid,
                    );
                    self.maybe_rollback_transaction_for_conflict_action(
                        statement_rolls_back_transaction_on_constraint(&plan.statement),
                        false,
                        &error,
                    )
                    .await?;
                    return Err(error);
                }
                self.record_statement_changes(outer_affected);
                Ok(CompiledInsertReplayOutcome {
                    changes: self.last_changes.get(),
                    returning_rows: Vec::new(),
                })
            }
            SyncInsertReplayYield::TriggerFromIndex {
                outer_affected,
                outer_last_insert_rowid,
                after_insert_rowid,
                patched_values,
                trigger_idx,
                body_idx,
                trigger_saved_state,
                previous_changes,
                previous_total,
                previous_trigger_steps,
                previous_rowid,
            } => {
                let trigger_result: Result<()> = async {
                    let new_values_slice = patched_values.as_deref().unwrap_or(values);
                    let _materialized_scope =
                        MaterializedBindingsVisibilityGuard::for_trigger_scope(self);
                    let base_frame = self.make_trigger_frame_with_schema(
                        &insert.table,
                        Arc::clone(&direct.trigger_frame_schema),
                        None,
                        Some(new_values_slice),
                        None,
                        Some(after_insert_rowid),
                        None,
                    )?;
                    if let Some((saved_changes, saved_rowid)) = trigger_saved_state {
                        let trigger = &direct.after_triggers[trigger_idx];
                        {
                            let _frame_guard =
                                self.push_trigger_frame(&trigger.name, trigger.temporary);
                            let _change_tracking_guard =
                                TriggerChangeTrackingRestoreGuard::from_saved(
                                    self,
                                    saved_changes,
                                    saved_rowid,
                                );
                            let pin_main_relations = self.trigger_pins_main_relations(trigger);
                            let mut rest_params = SmallVec::<[SqliteValue; 4]>::new();
                            for (idx, stmt) in trigger.body.iter().enumerate().skip(body_idx) {
                                let bound_stmt = self.bound_trigger_body_statement(
                                    trigger,
                                    idx,
                                    stmt,
                                    &base_frame,
                                    pin_main_relations,
                                    &mut rest_params,
                                );
                                match Box::pin(self.execute_bound_trigger_statement(
                                    bound_stmt.statement(),
                                    bound_stmt.template(),
                                    &rest_params,
                                ))
                                .await
                                .map_err(|error| {
                                    trigger_body_missing_table_error(error, trigger, stmt)
                                })? {
                                    TriggerStatementOutcome::Continue => {}
                                    TriggerStatementOutcome::SkipDml => return Ok(()),
                                }
                            }
                        }
                        if trigger_idx + 1 < direct.after_triggers.len() {
                            Box::pin(self.run_after_trigger_list(
                                &direct.after_triggers[trigger_idx + 1..],
                                &base_frame,
                            ))
                            .await?;
                        }
                    } else {
                        Box::pin(self.run_after_trigger_list(
                            &direct.after_triggers[trigger_idx..],
                            &base_frame,
                        ))
                        .await?;
                    }
                    Ok(())
                }
                .await;
                if let Err(error) = trigger_result {
                    self.record_after_trigger_error_state(outer_affected, outer_last_insert_rowid);
                    self.restore_failed_statement_tracking(
                        statement_preserves_prior_changes_on_constraint(&plan.statement),
                        &error,
                        previous_changes,
                        previous_total,
                        previous_trigger_steps,
                        previous_rowid,
                    );
                    self.maybe_rollback_transaction_for_conflict_action(
                        statement_rolls_back_transaction_on_constraint(&plan.statement),
                        false,
                        &error,
                    )
                    .await?;
                    return Err(error);
                }
                self.record_statement_changes(outer_affected);
                Ok(CompiledInsertReplayOutcome {
                    changes: self.last_changes.get(),
                    returning_rows: Vec::new(),
                })
            }
        }
    }

    pub(super) fn execute_compiled_insert_replay_row<'a>(
        &'a self,
        plan: &'a CompiledInsertReplay,
        values: &'a [SqliteValue],
    ) -> FallbackStatementFuture<'a, Result<CompiledInsertReplayOutcome>> {
        // Keep the existing recursion/cancellation admission wrapper. Only
        // public SQL entry work is elided: no parse, rewrite, schema validation,
        // cache lookup, autocommit acquisition, or synthetic statement trace.
        self.with_fallback_statement(Box::pin(
            self.execute_compiled_insert_replay_row_inline(plan, values),
        ))
    }

    pub(super) async fn execute_compiled_insert_replay_row_inline(
        &self,
        plan: &CompiledInsertReplay,
        values: &[SqliteValue],
    ) -> Result<CompiledInsertReplayOutcome> {
        if self.insert_replay_identity() != plan.identity {
            // Reentrant application functions may change schema/functions.
            // Never run bytecode whose binding proof has expired.
            let returning_rows = self
                .execute_statement_impl_after_background_status(
                    &plan.statement,
                    Some(values),
                    None,
                    false,
                )
                .await?;
            return Ok(CompiledInsertReplayOutcome {
                changes: self.last_changes.get(),
                returning_rows,
            });
        }
        let Statement::Insert(insert) = &plan.statement else {
            return Err(FrankenError::internal(
                "compiled INSERT row lost its statement",
            ));
        };
        #[cfg(test)]
        COMPILED_INSERT_REPLAY_ROWS.with(|rows| rows.set(rows.get() + 1));
        self.clear_table_program_error_state();
        self.reset_top_level_statement_tracking();
        self.sync_change_tracking_context();
        let _depth = self.enter_statement_exec();
        let _conflict =
            DmlConflictClauseGuard::new(&self.dml_conflict_clause, insert.or_conflict);
        if self.pragma_state.borrow().query_only
            || (self.pager.is_readonly() && !self.statement_writes_only_temp(&plan.statement))
        {
            return Err(FrankenError::ReadOnly);
        }
        self.guard_mutation_encoding_supported(&plan.statement)?;
        self.note_live_vtab_shadow_write(&plan.statement);
        if self.statement_may_invalidate_fk_parent_cache(&plan.statement) {
            self.clear_fk_parent_validation_cache();
        }
        // A previous row's trigger may leave direct writes buffered. The
        // parameter-only template is read-free, exactly the case admitted
        // by plan_statement_execution's flush (rather than reload) branch.
        if !self.skip_statement_memdb_refresh.get()
            && (self.memdb_requires_active_txn_reload.get()
                || !self.pending_memdb_direct_upserts.borrow().is_empty())
        {
            self.flush_pending_direct_write_runs(&plan.cx).await?;
        }
        self.clear_prepared_direct_insert_append_hint();
        let previous_changes = self.last_changes.get();
        let previous_total = self.total_changes.get();
        let previous_trigger_steps = self.trigger_step_changes.get();
        let previous_rowid = self.current_last_insert_rowid();
        // The stream owns the statement savepoint and final-image FK scope.
        // When `direct_after_insert` is current, run the compiled row program
        // and cached LIFO AFTER INSERT triggers directly without re-running
        // `execute_insert_dispatch` and `collect_insert_trigger_rows` per row.
        let result = if let Some(direct) = plan.direct_after_insert.as_ref()
            && direct.stores_values(values)
            && !self.fk_enforcement_enabled()
            && self.triggers.version() == direct.triggers_version
            && self.trigger_frame_schema_epoch() == direct.trigger_frame_schema_epoch
        {
            self.execute_compiled_insert_replay_direct_after_insert(plan, insert, direct, values)
                .await
        } else {
            lean_future(|| {
                self.execute_insert_dispatch(
                    &plan.cx,
                    &plan.statement,
                    insert,
                    Some(values),
                    Some(&plan.program),
                    Some(plan.identity),
                )
            })
            .await
        };
        match result {
            Ok(returning_rows) => Ok(CompiledInsertReplayOutcome {
                changes: self.last_changes.get(),
                returning_rows,
            }),
            Err(error) => {
                self.restore_failed_statement_tracking(
                    statement_preserves_prior_changes_on_constraint(&plan.statement),
                    &error,
                    previous_changes,
                    previous_total,
                    previous_trigger_steps,
                    previous_rowid,
                );
                // RAISE(ROLLBACK) inside an admitted trigger still rolls
                // back the transaction even though OR ROLLBACK uses replay.
                self.maybe_rollback_transaction_for_conflict_action(
                    statement_rolls_back_transaction_on_constraint(&plan.statement),
                    false,
                    &error,
                )
                .await?;
                Err(error)
            }
        }
    }

    async fn execute_compiled_insert_replay_direct_after_insert(
        &self,
        plan: &CompiledInsertReplay,
        insert: &fsqlite_ast::InsertStatement,
        direct: &CompiledInsertReplayDirectPlan,
        values: &[SqliteValue],
    ) -> Result<Vec<Row>> {
        #[cfg(test)]
        COMPILED_INSERT_REPLAY_DIRECT_ROWS.with(|rows| rows.set(rows.get() + 1));
        let (mut affected, mut last_insert_rowid) = self
            .execute_table_program_dml_sync_or_async(
                &plan.program,
                Some(values),
                true,
                direct.runtime_requirements,
                &plan.cx,
                true,
            )
            .await?;
        if !self.last_replace_victims.borrow().is_empty()
            || self.pending_staged_replace_write.borrow().is_some()
        {
            let (staged_changes, staged_rowid) =
                Box::pin(self.enforce_fk_on_replace_victims(&insert.table)).await?;
            affected += staged_changes;
            if let Some(rid) = staged_rowid {
                last_insert_rowid = Some(rid);
            }
        }
        if affected > 0 {
            let after_insert_rowid = self.current_last_insert_rowid();
            let trigger_result = if let Some(ipk_idx) = direct.rowid_alias_col_idx
                && !matches!(values.get(ipk_idx), Some(SqliteValue::Integer(id)) if *id == after_insert_rowid)
            {
                let mut patched = SmallVec::<[SqliteValue; 8]>::with_capacity(values.len());
                patched.extend(values.iter().cloned());
                if ipk_idx < patched.len() {
                    patched[ipk_idx] = SqliteValue::Integer(after_insert_rowid);
                }
                lean_future(|| {
                    self.fire_after_triggers_with_cached_plan(
                        &insert.table,
                        &direct.trigger_frame_schema,
                        &direct.after_triggers,
                        &patched,
                        after_insert_rowid,
                    )
                })
                .await
            } else {
                lean_future(|| {
                    self.fire_after_triggers_with_cached_plan(
                        &insert.table,
                        &direct.trigger_frame_schema,
                        &direct.after_triggers,
                        values,
                        after_insert_rowid,
                    )
                })
                .await
            };
            if let Err(error) = trigger_result {
                self.record_after_trigger_error_state(affected, last_insert_rowid);
                return Err(error);
            }
        }
        self.record_statement_changes(affected);
        Ok(Vec::new())
    }

    /// bd-fpr5g lever 3b: whether a trigger body statement's shape runs
    /// through a [`TriggerBodyKernel`]. Checked once per template, after the
    /// ordinary dispatcher ran the statement and it succeeded.
    ///
    /// Admitted: a one-row INSERT ... VALUES, an UPDATE or a DELETE with no
    /// WITH, FROM, RETURNING, ORDER BY, LIMIT, upsert, subquery or row value,
    /// already in canonical placeholder form, that no outer-layer rewrite
    /// changes, on a MAIN table that is not a view, a virtual table, a sqlite_
    /// table or a TEMP name, and that has no triggers of its own. For such a
    /// statement every validation and rewrite the dispatcher runs before the
    /// program is a function of the statement and the schema, which the
    /// kernel's identity pins; what it does with the program is the arm's
    /// tail the kernel runs. Everything else (nested triggers among it) keeps
    /// the ordinary path.
    fn trigger_body_kernel_admits(&self, statement: &Statement) -> bool {
        let no_subquery = |expr: &Expr| !expr_contains_subquery_match(expr, &mut |_| true);
        let (target, canonical) = match statement {
            Statement::Insert(insert) => {
                let InsertSource::Values(rows) = &insert.source else {
                    return false;
                };
                if insert.with.is_some()
                    || !insert.upsert.is_empty()
                    || !insert.returning.is_empty()
                    || rows.len() != 1
                    || !rows.iter().flatten().all(no_subquery)
                    || insert_values_have_subquery(insert)
                {
                    return false;
                }
                let canonical = insert_is_plain(insert)
                    || canonicalize_insert_placeholders(insert).is_ok_and(|c| c == *insert);
                (&insert.table, canonical)
            }
            Statement::Update(update) => {
                if update.with.is_some()
                    || update.from.is_some()
                    || !update.returning.is_empty()
                    || !update.order_by.is_empty()
                    || update.limit.is_some()
                    || update.table.time_travel.is_some()
                    || !update
                        .assignments
                        .iter()
                        .all(|assignment| no_subquery(&assignment.value))
                    || !update.where_clause.as_ref().is_none_or(no_subquery)
                {
                    return false;
                }
                let canonical = update_is_plain(update)
                    || canonicalize_update_placeholders(update).is_ok_and(|c| c == *update);
                (&update.table.name, canonical)
            }
            Statement::Delete(delete) => {
                if delete.with.is_some()
                    || !delete.returning.is_empty()
                    || !delete.order_by.is_empty()
                    || delete.limit.is_some()
                    || delete.table.time_travel.is_some()
                    || !delete.where_clause.as_ref().is_none_or(no_subquery)
                {
                    return false;
                }
                let canonical = delete_is_plain(delete)
                    || canonicalize_delete_placeholders(delete).is_ok_and(|c| c == *delete);
                (&delete.table.name, canonical)
            }
            _ => return false,
        };
        let name = target.name.as_str();
        canonical
            && target
                .schema
                .as_deref()
                .is_none_or(|schema| schema.eq_ignore_ascii_case("main"))
            && !is_sqlite_schema_name(name)
            && !name.eq_ignore_ascii_case("sqlite_sequence")
            && !self
                .temp_table_names
                .borrow()
                .contains(&name.to_ascii_lowercase())
            && self.view_index_of(name).is_none()
            && !self.has_live_vtab_instance(name)
            && !self.table_name_is_virtual(name)
            && self
                .schema
                .borrow()
                .iter()
                .any(|table| table.name.eq_ignore_ascii_case(name))
            && !self
                .triggers
                .borrow()
                .iter()
                .any(|trigger| trigger.table_name.eq_ignore_ascii_case(name))
            // The dispatcher delegates to an attached connection only when
            // this names one (statement_may_target_attached_schema is a
            // coarser gate: it holds for every UPDATE and DELETE).
            && matches!(self.attached_target_schema(target), Ok(None))
            && matches!(
                fsqlite_ast::row_value::check_statement_row_values(statement),
                Ok(false)
            )
            && !statement_contains_rewritable_subquery(statement)
            && !statement_requires_in_table_name_rewrite(statement)
            && !statement_contains_deferred_values(statement)
            && matches!(
                self.rewrite_statement_bare_pragma_table_functions(statement),
                Cow::Borrowed(_)
            )
            && matches!(self.bind_schema_qualified_columns(statement), Ok(None))
    }

    /// The kernel for a template's `statement`, after the ordinary dispatcher
    /// ran it with `params` and it succeeded: the compiled cache's entry for
    /// the text that dispatcher compiled. `Pending` when the cache no longer
    /// holds it (the next successful run tries again).
    pub(super) fn capture_trigger_body_kernel(
        &self,
        statement: &Statement,
        params: Option<&[SqliteValue]>,
    ) -> TriggerBodyKernelSlot {
        if !self.trigger_body_kernel_admits(statement) {
            return TriggerBodyKernelSlot::Refused;
        }
        // The same tree and text list each arm passes when it compiles.
        let (sql_text, sql_key) = match statement {
            Statement::Insert(_) => {
                self.dispatch_statement_text(params, statement, |seen| &mut seen.inserts)
            }
            Statement::Update(update) => {
                self.dispatch_statement_text(params, update, |seen| &mut seen.updates)
            }
            Statement::Delete(delete) => {
                self.dispatch_statement_text(params, delete, |seen| &mut seen.deletes)
            }
            _ => return TriggerBodyKernelSlot::Refused,
        };
        let Some(entry) = self.lookup_compiled_cache(sql_key, &sql_text) else {
            return TriggerBodyKernelSlot::Pending;
        };
        let direct_insert = match statement {
            Statement::Insert(insert) => {
                let single_plain_row = matches!(
                    &insert.source,
                    InsertSource::Values(rows)
                        if rows.len() == 1
                            && !rows[0].iter().any(expr_holds_dml_agg_or_window)
                );
                if single_plain_row
                    && !fts5_insert_uses_command_column(insert)
                    && self
                        .insert_program_vtab_instances(insert, &entry.program)
                        .is_ok_and(|instances| instances.is_empty())
                    && let Ok(runtime_requirements) = self.insert_runtime_requirements(insert)
                {
                    let is_autoincrement_target = self.is_autoincrement_target(
                        &insert.table.name,
                        insert.table.schema.as_deref(),
                    );
                    Some(TriggerBodyDirectInsert {
                        runtime_requirements,
                        is_autoincrement_target,
                    })
                } else {
                    None
                }
            }
            _ => None,
        };
        TriggerBodyKernelSlot::Ready(Arc::new(TriggerBodyKernel {
            program: Arc::clone(&entry.program),
            sql_key,
            sql_text: Arc::from(&*sql_text),
            identity: self.insert_replay_identity(),
            compiled_cache_epoch: AtomicU64::new(self.compiled_cache_mutation_epoch.get()),
            reverse_unordered_selects: entry.reverse_unordered_selects,
            ignore_check_constraints: entry.ignore_check_constraints,
            concurrent_mode: entry.concurrent_mode,
            plan_statistics_epoch: entry.plan_statistics_epoch,
            direct_insert,
        }))
    }

    /// Whether `kernel`'s program is still the one the ordinary dispatcher
    /// would run: the replay identity is unchanged and the compiled cache
    /// still holds that entry.
    pub(super) fn trigger_body_kernel_is_current(&self, kernel: &TriggerBodyKernel) -> bool {
        if self.insert_replay_identity() != kernel.identity {
            return false;
        }
        let current_epoch = self.compiled_cache_mutation_epoch.get();
        if current_epoch == kernel.compiled_cache_epoch.load(AtomicOrdering::Relaxed) {
            let (reverse_unordered_selects, ignore_check_constraints) = {
                let state = self.pragma_state.borrow();
                (
                    state.reverse_unordered_selects,
                    state.ignore_check_constraints,
                )
            };
            return kernel.reverse_unordered_selects == reverse_unordered_selects
                && kernel.ignore_check_constraints == ignore_check_constraints
                && kernel
                    .concurrent_mode
                    .is_none_or(|mode| mode == self.is_concurrent_transaction())
                && kernel
                    .plan_statistics_epoch
                    .is_none_or(|epoch| epoch == self.compiled_cache_write_commit_epoch.get());
        }
        let still_cached = self
            .lookup_compiled_cache(kernel.sql_key, &kernel.sql_text)
            .is_some_and(|entry| Arc::ptr_eq(&entry.program, &kernel.program));
        if still_cached {
            kernel
                .compiled_cache_epoch
                .store(current_epoch, AtomicOrdering::Relaxed);
        }
        still_cached
    }

    /// Whether a kernel may run in the connection's current state. Each of
    /// these makes the ordinary dispatcher do something for a body statement
    /// that the kernel does not: compile without the cache, enforce foreign
    /// keys through its validation scope, retry at an autocommit boundary,
    /// refresh committed pager state, refuse an encryption-locked database,
    /// emit per-statement trace events, or report the rows it changes.
    pub(super) fn trigger_body_kernel_allowed(&self) -> bool {
        !self.pragma_state.borrow().foreign_keys
            && !self.rows_are_watched()
            && !self.bypass_compiled_cache.get()
            && !self.autocommit_conflict_retry_boundary()
            && !self.committed_pager_refresh_allowed()
            && !self.is_encryption_locked()
            && self.trace_registration.borrow().is_none()
            && !tracing::enabled!(target: "fsqlite.statement", tracing::Level::DEBUG)
            && !tracing::enabled!(target: "fsqlite.parse", tracing::Level::TRACE)
            && !tracing::enabled!(target: "fsqlite.statement_reuse", tracing::Level::INFO)
    }

    /// Run a trigger body statement through `kernel`. The caller checked
    /// [`Self::trigger_body_kernel_allowed`] and
    /// [`Self::trigger_body_kernel_is_current`].
    ///
    /// The steps with effects are the ordinary dispatcher's, in its order:
    /// `execute_statement`'s entry, `execute_statement_impl_body`'s
    /// bookkeeping and `plan_statement_execution`, its statement savepoint,
    /// failure restore, conflict rollback and autocommit resolve, and the
    /// dispatch gates (encoding, read-only). What is skipped is fixed for an
    /// admitted statement under an unchanged identity: the rewrites (none
    /// applies), the relation and semantic validation (it passed), and the
    /// arm's compile (this is its program). An INSERT then runs the shared
    /// INSERT kernel with the program; an UPDATE or DELETE runs its arm's
    /// tail for a target without triggers.
    pub(super) fn execute_trigger_body_kernel<'a>(
        &'a self,
        kernel: &'a TriggerBodyKernel,
        statement: &'a Statement,
        params: Option<&'a [SqliteValue]>,
    ) -> FallbackStatementFuture<'a, Result<()>> {
        self.with_fallback_statement(Box::pin(
            self.execute_trigger_body_kernel_inline(kernel, statement, params),
        ))
    }

    async fn plan_trigger_body_kernel_execution(
        &self,
        kernel: &TriggerBodyKernel,
        statement: &Statement,
    ) -> Result<(Cx, bool, bool, bool)> {
        // bd-fpr5g lever 2: an admitted trigger body kernel executes purely
        // against storage cursors on the active transaction (no TEMP tables,
        // views, subqueries, or vtabs). When MemDatabase fallback is rejected
        // and the program does not require an attached MemDatabase, flushing
        // pending direct write runs suffices and avoids a redundant per-firing
        // `reload_memdb_from_txn_with_mode` on body UPDATE/DELETE statements.
        let skip_active_txn_memdb_reload = *self.reject_mem_fallback.borrow()
            && self.active_txn.borrow().is_some()
            && self.pending_memdb_direct_upserts.borrow().is_empty()
            && !kernel.program.requires_attached_memdb();
        #[cfg(test)]
        if skip_active_txn_memdb_reload
            && !self.skip_statement_memdb_refresh.get()
            && self.memdb_requires_active_txn_reload.get()
            && matches!(statement, Statement::Update(_) | Statement::Delete(_))
        {
            TRIGGER_BODY_KERNEL_SKIPPED_MEMDB_RELOADS.with(|runs| runs.set(runs.get() + 1));
        }
        if skip_active_txn_memdb_reload
            && self.retained_autocommit_txn.borrow().is_none()
            && !self.memdb_rows_owed.get()
        {
            if self.statement_may_invalidate_fk_parent_cache(statement) {
                self.clear_fk_parent_validation_cache();
            }
            if self.pragma_state.borrow().query_only {
                return Err(FrankenError::ReadOnly);
            }
            let op_cx = self.op_cx_after_background_status();
            if !self.skip_statement_memdb_refresh.get()
                && self.memdb_requires_active_txn_reload.get()
                && (self.has_pending_direct_write_runs() || hot_path_profile_enabled())
            {
                Box::pin(self.flush_pending_direct_write_runs(&op_cx)).await?;
            }
            return Ok((op_cx, false, false, false));
        }
        let StatementExecutionPlan {
            op_cx,
            capture_time_travel_snapshot,
            schema_change_boundary,
            was_auto,
            ..
        } = Box::pin(self.plan_statement_execution_inner(statement, skip_active_txn_memdb_reload))
            .await?;
        Ok((
            op_cx,
            capture_time_travel_snapshot,
            schema_change_boundary,
            was_auto,
        ))
    }

    pub(super) async fn execute_trigger_body_kernel_inline(
        &self,
        kernel: &TriggerBodyKernel,
        statement: &Statement,
        params: Option<&[SqliteValue]>,
    ) -> Result<()> {
        #[cfg(test)]
        TRIGGER_BODY_KERNEL_RUNS.with(|runs| runs.set(runs.get() + 1));
        self.background_status()?;
        self.txn_replay_note_statement(statement);
        self.retained_flush_dropped_pending_writes.set(false);
        let _record_profile_scope =
            enter_record_profile_scope(RecordProfileScope::CoreConnection);
        self.clear_table_program_error_state();
        self.reset_top_level_statement_tracking();
        self.sync_change_tracking_context();
        let _statement_exec_depth_guard = self.enter_statement_exec();
        let _dml_conflict_clause_guard = DmlConflictClauseGuard::new(
            &self.dml_conflict_clause,
            statement_dml_conflict_clause(statement),
        );
        let (op_cx, capture_time_travel_snapshot, schema_change_boundary, was_auto) =
            self.plan_trigger_body_kernel_execution(kernel, statement).await?;
        let previous_changes = self.last_changes.get();
        let previous_total_changes = self.total_changes.get();
        let previous_trigger_step_changes = self.trigger_step_changes.get();
        let previous_last_insert_rowid = self.current_last_insert_rowid();
        self.txn_metrics_note_write();
        let preserve_prior_changes =
            statement_preserves_prior_changes_on_constraint(statement);
        let rollback_on_constraint_violation =
            statement_rolls_back_transaction_on_constraint(statement);
        let result = if self.should_use_statement_savepoint(was_auto) {
            let purpose = match statement {
                Statement::Insert(_) => "insert",
                Statement::Update(_) => "update",
                _ => "delete",
            };
            Box::pin(self.with_internal_statement_savepoint_and_cx(
                &op_cx,
                purpose,
                preserve_prior_changes,
                false,
                async || {
                    self.run_trigger_body_kernel_program(&op_cx, kernel, statement, params)
                        .await
                        .map_err(|error| Self::qualify_missing_target_table(error, statement))
                },
            ))
            .await
        } else {
            self.run_trigger_body_kernel_program(&op_cx, kernel, statement, params)
                .await
                .map_err(|error| Self::qualify_missing_target_table(error, statement))
        };
        let mut preserved_constraint_failure_rows = false;
        let result = match result {
            Ok(()) => Ok(()),
            Err(error) => {
                preserved_constraint_failure_rows = self.restore_failed_statement_tracking(
                    preserve_prior_changes,
                    &error,
                    previous_changes,
                    previous_total_changes,
                    previous_trigger_step_changes,
                    previous_last_insert_rowid,
                );
                match Box::pin(self.maybe_rollback_transaction_for_conflict_action(
                    rollback_on_constraint_violation,
                    was_auto,
                    &error,
                ))
                .await
                {
                    Ok(()) => Err(error),
                    Err(rollback_error) => Err(rollback_error),
                }
            }
        };
        if was_auto {
            let commit_autocommit_on_error = preserved_constraint_failure_rows
                || result.as_ref().is_err_and(raise_keeps_statement_rows);
            let ok = result.is_ok() || commit_autocommit_on_error;
            Box::pin(
                self.resolve_autocommit_txn_with_dirty_table_and_capture_and_cx(
                    was_auto,
                    ok,
                    Self::extract_written_table_name(statement),
                    capture_time_travel_snapshot,
                    schema_change_boundary,
                    &op_cx,
                ),
            )
            .await?;
        }
        result
    }

    /// The dispatch of a kernel's statement: the gates
    /// `execute_statement_dispatch_with_fk_scope` and `_impl` apply to it, then
    /// its program. The caller qualifies a missing-table error as that
    /// dispatcher does.
    async fn run_trigger_body_kernel_program(
        &self,
        cx: &Cx,
        kernel: &TriggerBodyKernel,
        statement: &Statement,
        params: Option<&[SqliteValue]>,
    ) -> Result<()> {
        self.guard_mutation_encoding_supported(statement)?;
        self.note_live_vtab_shadow_write(statement);
        if self.pager.is_readonly() && !self.statement_writes_only_temp(statement) {
            return Err(FrankenError::ReadOnly);
        }
        self.clear_prepared_direct_insert_append_hint();
        match statement {
            Statement::Insert(insert) => {
                if let Some(direct) = kernel.direct_insert {
                    #[cfg(test)]
                    TRIGGER_BODY_KERNEL_DIRECT_INSERT_RUNS.with(|runs| runs.set(runs.get() + 1));
                    // Admitted kernels require `!foreign_keys` (in
                    // `trigger_body_kernel_allowed`) and zero triggers on the
                    // target table (pinned by `kernel.identity`), so replace
                    // victim callbacks cannot exist.
                    debug_assert!(!self.table_has_replace_victim_callbacks(&insert.table.name));
                    let (mut affected, mut last_insert_rowid) = self
                        .execute_table_program_dml_sync_or_async(
                            &kernel.program,
                            params,
                            true,
                            direct.runtime_requirements,
                            cx,
                            true,
                        )
                        .await?;
                    if !self.last_replace_victims.borrow().is_empty()
                        || self.pending_staged_replace_write.borrow().is_some()
                    {
                        let (staged_changes, staged_rowid) =
                            Box::pin(self.enforce_fk_on_replace_victims(&insert.table)).await?;
                        affected += staged_changes;
                        if let Some(rid) = staged_rowid {
                            last_insert_rowid = Some(rid);
                        }
                    }
                    if direct.is_autoincrement_target {
                        Box::pin(self.refresh_autoincrement_sequence_after_insert(
                            &insert.table.name,
                            insert.table.schema.as_deref(),
                            affected,
                            last_insert_rowid,
                            self.allocated_autoincrement_rowid(
                                &insert.table.name,
                                insert.table.schema.as_deref(),
                            ),
                        ))
                        .await?;
                    }
                    self.record_statement_changes(affected);
                } else {
                    Box::pin(self.execute_insert_dispatch(
                        cx,
                        statement,
                        insert,
                        params,
                        Some(&kernel.program),
                        Some(kernel.identity),
                    ))
                    .await?;
                }
            }
            Statement::Update(_) | Statement::Delete(_) => {
                if let Statement::Update(update) = statement {
                    debug_assert!(!self.table_has_replace_victim_callbacks(&update.table.name.name));
                }
                let (mut affected, _) = self
                    .execute_table_program_dml_sync_or_async(
                        &kernel.program,
                        params,
                        false,
                        TableExecutionRuntimeRequirements::read_path(),
                        cx,
                        true,
                    )
                    .await?;
                if let Statement::Update(update) = statement
                    && (!self.last_replace_victims.borrow().is_empty()
                        || self.pending_staged_replace_write.borrow().is_some())
                {
                    // UPDATE OR REPLACE may delete another row: run the victim
                    // pass only when the program actually left victims or a
                    // staged write.
                    let (staged_changes, _) =
                        boxed_future(|| self.enforce_fk_on_replace_victims(&update.table.name))
                            .await?;
                    affected += staged_changes;
                }
                self.record_statement_changes(affected);
            }
            _ => {
                return Err(FrankenError::internal(
                    "trigger body kernel holds a statement that is not INSERT, UPDATE or DELETE",
                ));
            }
        }
        Ok(())
    }

    /// bd-i3csr.1 (GH#491): whether `INSERT INTO t [(cols)] SELECT ... FROM s
    /// [WHERE ...]` runs as the one program `codegen_insert_select` emits
    /// (scan `s`, insert each row as it is read) instead of materializing the
    /// source and replaying it as INSERT ... VALUES. The caller has already
    /// declined a WITH clause, INSERT triggers, an UPSERT that needs conflict
    /// routing, foreign-key enforcement and a live virtual-table target.
    ///
    /// That program reads one base table in rowid order with an optional
    /// WHERE and does nothing else, so every shape it would get wrong
    /// declines here:
    /// - the source: `insert_select_keyset_rowid` admits one local rowid table
    ///   scanned in rowid order (no join, compound, DISTINCT, grouping,
    ///   aggregate, window, ORDER BY, LIMIT or WITH, and no WHERE on a column
    ///   an index leads with). Stock scans a covering index in index order,
    ///   which fsqlite does not do yet (bd-1bs3h), so a source with an index
    ///   holding every column the SELECT reads declines too, as does any
    ///   expression or partial index and any index hint.
    /// - reads during the inserts: the source is not the target (stock copies
    ///   a self-read to an ephemeral table first), the SELECT has no subquery
    ///   and no MATCH, and reads no change counter (each row would see the
    ///   rows inserted before it).
    /// - the target: an unqualified rowid table, no TEMP table in the
    ///   connection, no DELETE trigger (an OR REPLACE victim), and no UPSERT
    ///   or RETURNING.
    ///
    /// A generate_series source (bd-i3csr.2) is scanned through a
    /// virtual-table cursor instead; `insert_select_series_source_admitted`
    /// says which.
    fn insert_select_runs_as_one_program(
        &self,
        insert: &fsqlite_ast::InsertStatement,
        select_stmt: &SelectStatement,
    ) -> bool {
        if !insert.upsert.is_empty()
            || !insert.returning.is_empty()
            || insert.table.schema.is_some()
            || is_sqlite_schema_name(&insert.table.name)
            || insert.table.name.eq_ignore_ascii_case("sqlite_sequence")
            || !self.temp_storage_roots().is_empty()
            || select_may_observe_change_tracking(select_stmt)
            || select_contains_subquery_matching(select_stmt, self, &|_, _| true)
            || select_contains_match_operator(select_stmt)
        {
            return false;
        }
        let SelectCore::Select {
            columns,
            from: Some(from),
            where_clause,
            ..
        } = &select_stmt.body.select
        else {
            return false;
        };
        let target = insert.table.name.as_str();
        let target_is_rowid_table = self
            .schema
            .borrow()
            .iter()
            .find(|table| table.name.eq_ignore_ascii_case(target))
            .is_some_and(|table| !table.without_rowid);
        let delete_event = fsqlite_ast::TriggerEvent::Delete;
        if !target_is_rowid_table
            || self.has_matching_triggers(target, fsqlite_ast::TriggerTiming::Before, &delete_event)
            || self.has_matching_triggers(target, fsqlite_ast::TriggerTiming::After, &delete_event)
        {
            return false;
        }
        let name = match &from.source {
            TableOrSubquery::TableFunction { name, args, .. } => {
                return self.insert_select_series_source_admitted(
                    select_stmt,
                    name,
                    args,
                    columns,
                    where_clause.as_deref(),
                );
            }
            TableOrSubquery::Table {
                name,
                index_hint: None,
                time_travel: None,
                ..
            } => name,
            _ => return false,
        };
        if self.insert_select_keyset_rowid(select_stmt).is_none()
            || name.schema.is_some()
            || name.name.eq_ignore_ascii_case(target)
            || name.name.to_ascii_lowercase().starts_with("sqlite_")
        {
            return false;
        }
        let Some((source, _)) = self.local_join_binding_table(name) else {
            return false;
        };
        // The source columns the SELECT reads, besides the rowid that every
        // index entry carries.
        let mut reads_every_column = false;
        let mut read_columns: Vec<Arc<str>> = Vec::new();
        let mut note_column = |column_ref: &ColumnRef| {
            read_columns.push(Arc::clone(&column_ref.column));
        };
        for column in columns {
            match column {
                ResultColumn::Star | ResultColumn::TableStar(_) => reads_every_column = true,
                ResultColumn::Expr { expr, .. } => {
                    for_each_column_ref_in_expr(expr, &mut note_column);
                }
            }
        }
        if let Some(where_clause) = where_clause {
            for_each_column_ref_in_expr(where_clause, &mut note_column);
        }
        let needed: Vec<&str> = source
            .columns
            .iter()
            .filter(|column| !column.is_ipk)
            .map(|column| column.name.as_str())
            .filter(|column| {
                reads_every_column
                    || read_columns
                        .iter()
                        .any(|read| read.eq_ignore_ascii_case(column))
            })
            .collect();
        !source.indexes.iter().any(|index| {
            index.columns.is_empty()
                || index.where_clause.is_some()
                || needed.iter().all(|column| {
                    index
                        .columns
                        .iter()
                        .any(|indexed| indexed.eq_ignore_ascii_case(column))
                })
        })
    }

    /// bd-i3csr.2: whether `INSERT ... SELECT ... FROM generate_series(...)`
    /// runs as one program scanning the series through a virtual-table cursor.
    /// The program calls the module's xFilter once with the call's arguments,
    /// as the interpreted scan does, and reads each row as it is produced, so
    /// it admits only a scan nothing has to see whole: one call to the
    /// builtin module (an application that registered its own
    /// generate_series keeps the interpreted scan) with 1 to 3 arguments that
    /// read no column, no join, compound, DISTINCT, grouping, aggregate,
    /// window, ORDER BY, LIMIT or WITH, and only `value` read: `*`, the hidden
    /// start, stop and step columns and the rowid decline.
    fn insert_select_series_source_admitted(
        &self,
        select_stmt: &SelectStatement,
        name: &str,
        args: &[Expr],
        columns: &[ResultColumn],
        where_clause: Option<&Expr>,
    ) -> bool {
        if !name.eq_ignore_ascii_case("generate_series")
            || !(1..=3).contains(&args.len())
            || self.builtin_generate_series_module().is_none()
            || select_stmt.with.is_some()
            || !select_stmt.body.compounds.is_empty()
            || !select_stmt.order_by.is_empty()
            || select_stmt.limit.is_some()
            || has_window_functions(select_stmt)
            || self.has_implicit_aggregation_with_registry(select_stmt)
        {
            return false;
        }
        let SelectCore::Select {
            distinct,
            from: Some(from),
            group_by,
            having,
            windows,
            ..
        } = &select_stmt.body.select
        else {
            return false;
        };
        if *distinct != Distinctness::All
            || !from.joins.is_empty()
            || !group_by.is_empty()
            || having.is_some()
            || !windows.is_empty()
            || columns.is_empty()
        {
            return false;
        }
        // A name the function does not declare is left to the code generator,
        // which reports it as stock does ("no such column").
        let mut reads_no_hidden_column = true;
        let mut note_column = |column_ref: &ColumnRef| {
            reads_no_hidden_column &= !["start", "stop", "step", "rowid", "_rowid_", "oid"]
                .iter()
                .any(|hidden| column_ref.column.eq_ignore_ascii_case(hidden));
        };
        for column in columns {
            match column {
                ResultColumn::Expr { expr, .. } => {
                    for_each_column_ref_in_expr(expr, &mut note_column);
                }
                ResultColumn::Star | ResultColumn::TableStar(_) => return false,
            }
        }
        if let Some(where_clause) = where_clause {
            for_each_column_ref_in_expr(where_clause, &mut note_column);
        }
        let mut arguments_read_columns = false;
        for argument in args {
            for_each_column_ref_in_expr(argument, &mut |_| arguments_read_columns = true);
        }
        reads_no_hidden_column && !arguments_read_columns
    }

    /// bd-i3csr.2: the builtin generate_series module, unless the application
    /// registered its own under that name.
    pub(super) fn builtin_generate_series_module(&self) -> Option<Arc<dyn VtabModuleFactory>> {
        let modules = self.vtab_modules.borrow();
        let registered = modules.get("GENERATE_SERIES")?;
        let builtin = shared_default_vtab_module_registry().get("GENERATE_SERIES")?;
        Arc::ptr_eq(registered, builtin).then(|| Arc::clone(registered))
    }

    /// bd-i3csr.2: the columns `codegen_insert_select` resolves a
    /// generate_series source against, when the INSERT ... SELECT reads the
    /// builtin module.
    pub(super) fn insert_select_function_columns(
        &self,
        insert: &fsqlite_ast::InsertStatement,
    ) -> Option<Vec<String>> {
        let InsertSource::Select(select_stmt) = &insert.source else {
            return None;
        };
        let SelectCore::Select {
            from: Some(from), ..
        } = &select_stmt.body.select
        else {
            return None;
        };
        let TableOrSubquery::TableFunction { name, .. } = &from.source else {
            return None;
        };
        (name.eq_ignore_ascii_case("generate_series")
            && self.builtin_generate_series_module().is_some())
        .then(|| {
            GENERATE_SERIES_TABLE_COLUMN_NAMES
                .iter()
                .map(|column| (*column).to_owned())
                .collect()
        })
    }

    /// bd-i3csr.2: the instances an INSERT ... SELECT program scans, one per
    /// `VOpen` cursor, connected from the module its P4 names: the builtin
    /// generate_series, the only one `insert_select_function_columns` hands
    /// to the code generator.
    fn insert_program_vtab_instances(
        &self,
        insert: &fsqlite_ast::InsertStatement,
        program: &VdbeProgram,
    ) -> Result<Vec<(i32, Box<dyn ErasedVtabInstance>)>> {
        let reads_function = matches!(
            &insert.source,
            InsertSource::Select(select_stmt) if matches!(
                &select_stmt.body.select,
                SelectCore::Select { from: Some(from), .. }
                    if matches!(from.source, TableOrSubquery::TableFunction { .. })
            )
        );
        if !reads_function {
            return Ok(Vec::new());
        }
        let mut instances = Vec::new();
        for op in program.ops() {
            if op.opcode != Opcode::VOpen {
                continue;
            }
            let P4::Str(name) = &op.p4 else {
                continue;
            };
            let factory = name
                .eq_ignore_ascii_case("generate_series")
                .then(|| self.builtin_generate_series_module())
                .flatten()
                .ok_or_else(|| {
                    FrankenError::internal(format!(
                        "INSERT ... SELECT program scans table-valued function {name} \
                         without its module"
                    ))
                })?;
            let cx = self.op_cx()?;
            let factory_args = [name.as_str(), "main", name.as_str()];
            instances.push((op.p1, factory.connect(&cx, &factory_args)?));
        }
        Ok(instances)
    }

    /// A RETURNING subquery left for execution must retain its own lexical
    /// scope even when it is not correlated. The scalar/EXISTS emitters do
    /// not handle WITH, derived tables or every LIMIT/aggregate shape; those
    /// expressions are projected through SELECT at the changed-row boundary.
    fn returning_has_uncompiled_subquery(&self, returning: &[ResultColumn]) -> bool {
        returning.iter().any(|column| {
            let ResultColumn::Expr { expr, .. } = column else {
                return false;
            };
            expr_contains_subquery_matching_deep(expr, self, &|subquery, conn| match subquery {
                SubqueryExprRef::Scalar(inner) => {
                    !scalar_subquery_answered_by_table_scan(inner, conn)
                }
                SubqueryExprRef::Exists(inner) => {
                    !exists_subquery_answered_by_table_scan(inner, conn)
                }
                SubqueryExprRef::In(inner) => {
                    !in_subquery_supported_by_vdbe(inner, conn)
                        || is_correlated_subquery_with_schema(inner, &conn.schema.borrow())
                }
            })
        })
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) async fn execute_insert_dispatch(
        &self,
        cx: &Cx,
        statement: &Statement,
        insert: &fsqlite_ast::InsertStatement,
        params: Option<&[SqliteValue]>,
        precompiled: Option<&VdbeProgram>,
        replay_identity: Option<InsertReplayIdentity>,
    ) -> Result<Vec<Row>> {
        if self.pragma_state.borrow().writable_schema && is_sqlite_schema_name(&insert.table.name) {
            let affected = Box::pin(self.execute_writable_schema_insert(insert, params)).await?;
            self.record_statement_changes(affected);
            return Ok(Vec::new());
        }
        // Reached only with writable_schema OFF: direct DML on the schema
        // table is rejected with SQLITE_ERROR, not the generic
        // "no such table" the interpreted path would otherwise raise.
        // (GH #284)
        if is_sqlite_schema_name(&insert.table.name) {
            return Err(FrankenError::FunctionError(format!(
                "table {} may not be modified",
                insert.table.name
            )));
        }
        // FTS5 takes its commands in the column named like the table
        // (`INSERT INTO ft(ft, ...)`). No other INSERT allocates the future
        // (bd-w4pr1.13.35).
        #[cfg(feature = "ext-fts5")]
        if self.insert_targets_live_fts5_command_column(insert) {
            let affected = Box::pin(self.execute_fts5_command_insert(insert, params)).await?;
            self.record_statement_changes(affected);
            return Ok(Vec::new());
        }
        // bd-mqsc4: an accepted multi-row `INSERT ... VALUES` holding an
        // aggregate or window call is evaluated as `SELECT row_0 UNION ALL
        // SELECT row_1 ...` (SQLite's compound fallback) so each row runs
        // aggregate/window evaluation instead of scalar VALUES codegen.
        if let fsqlite_ast::InsertSource::Values(rows) = &insert.source
            && rows.len() > 1
            && rows
                .iter()
                .any(|row| row.iter().any(expr_holds_dml_agg_or_window))
        {
            let mut lowered = insert.clone();
            lowered.source = fsqlite_ast::InsertSource::Select(Box::new(
                lower_multi_row_values_to_union_all_select(rows),
            ));
            let lowered_stmt = Statement::Insert(lowered.clone());
            return Box::pin(self.execute_insert_dispatch(
                cx,
                &lowered_stmt,
                &lowered,
                params,
                None,
                replay_identity,
            ))
            .await;
        }
        if insert.with.is_some() {
            self.log_mem_execution_fallback("insert", "with_clause_materialization")?;
            return Box::pin(self.execute_insert_with_ctes(insert, params)).await;
        }

        let table_name = &insert.table.name;
        let insert_event = fsqlite_ast::TriggerEvent::Insert;
        // bd-temp-hides-vtab-wv3xs: `temp.<name>` never reaches main's
        // virtual table, nor does a name a TEMP table hides.
        let is_live_vtab = self.reaches_live_vtab(&insert.table);
        let has_before_insert = self.has_matching_triggers(
            table_name,
            fsqlite_ast::TriggerTiming::Before,
            &insert_event,
        );
        let has_after_insert = self.has_matching_triggers(
            table_name,
            fsqlite_ast::TriggerTiming::After,
            &insert_event,
        );
        let insert_has_outbound_fk = self.insert_has_outbound_fk(insert);
        let is_do_update_upsert = insert
            .upsert
            .iter()
            .any(|clause| matches!(clause.action, fsqlite_ast::UpsertAction::Update { .. }));
        // bd-y2qch: a conflicting row of a DO UPDATE is an UPDATE of the row
        // it met. The INSERT program applies it itself when nothing but that
        // row is concerned; otherwise the program reports the conflict and
        // the DO UPDATE runs as an UPDATE statement, one attempted row at a
        // time.
        let upsert_reports_conflict = is_do_update_upsert
            && !is_live_vtab
            && (has_after_insert
                || self.upsert_update_needs_a_statement(insert, insert_has_outbound_fk));
        if is_live_vtab {
            if !insert.returning.is_empty() {
                return Err(FrankenError::NotImplemented(
                    "RETURNING is not supported for live virtual-table INSERT".to_owned(),
                ));
            }
            // Stock has no UPSERT for virtual tables either. The `OR` clauses
            // it does honor, which a trigger body takes over from the
            // statement that fires it (bd-z1lmj, GH #214).
            if !insert.upsert.is_empty() {
                return Err(FrankenError::FunctionError(format!(
                    "UPSERT not implemented for virtual table \"{table_name}\""
                )));
            }
        }
        // bd-d8fxs: INSERT needs the same changed-row projection boundary as
        // UPDATE/DELETE. In particular, a nested WITH or derived table must
        // not reach emit_scalar_subquery, which cannot preserve that scope.
        // bd-ow713, bd-j9tg3: nor may a subquery the fold left in place: one
        // that re-reads the target, which stock evaluates again after each
        // row is inserted, or one that may read what the first row changes,
        // which stock evaluates once at that row.
        let returning_projection = if !is_live_vtab
            && (self.returning_has_uncompiled_subquery(&insert.returning)
                || self.returning_defers_fold(&insert.returning, table_name))
        {
            self.log_mem_execution_fallback("insert", "insert_row_by_row_returning_fallback")?;
            Some(self.prepare_dml_returning_projection(
                &fsqlite_ast::QualifiedTableRef {
                    name: insert.table.clone(),
                    alias: None,
                    index_hint: None,
                    time_travel: None,
                },
                &insert.returning,
            )?)
        } else {
            None
        };
        let insert_may_delete_fk_parent = self.insert_may_delete_fk_parent_victim(insert);
        let insert_supports_batched_fk =
            insert_has_outbound_fk && self.insert_supports_batched_fk_replay(insert);
        let insert_needs_row_by_row_fk =
            (insert_has_outbound_fk && !insert_supports_batched_fk) || insert_may_delete_fk_parent;
        if !is_live_vtab
            && let fsqlite_ast::InsertSource::Select(select_stmt) = &insert.source
        {
            // Detect simple VALUES clause (no compounds).
            // We must use the VDBE path for simple VALUES to avoid infinite recursion
            // in the fallback (which implements inserts by generating simple VALUES inserts).
            let is_simple_values = matches!(select_stmt.body.select, SelectCore::Values(_))
                && select_stmt.body.compounds.is_empty();

            // A real INSERT ... SELECT bypasses the VDBE VALUES-path
            // column-count check (codegen.rs), so a SELECT (with `*`
            // expanded) whose width does not match the INSERT target would
            // silently mis-insert. Validate it here, matching the VDBE
            // path's counts and messages exactly: no target list -> "table
            // T has N columns but M values were supplied"; an explicit list
            // -> "M values for N columns". (Simple VALUES keep flowing to the
            // VDBE path, which checks them.) bd-errmsg-parity-batch3-3brmm.
            if !is_simple_values {
                let source_cols =
                    self.select_result_column_count(select_stmt, &[], &mut Vec::new());
                let target_cols = {
                    let schemas = self.schema.borrow();
                    schemas
                        .iter()
                        .find(|t| t.name.eq_ignore_ascii_case(table_name))
                        .map(|t| {
                            if insert.columns.is_empty() {
                                t.columns
                                    .iter()
                                    .filter(|col| col.generated_expr.is_none())
                                    .count()
                            } else {
                                insert.columns.len()
                            }
                        })
                };
                if let Some(target_cols) = target_cols
                    && source_cols != target_cols
                {
                    return Err(FrankenError::FunctionError(
                        if insert.columns.is_empty() {
                            format!(
                                "table {table_name} has {target_cols} columns but {source_cols} values were supplied"
                            )
                        } else {
                            format!("{source_cols} values for {target_cols} columns")
                        },
                    ));
                }
            }

            // Complex INSERT ... SELECT statements are replayed as
            // per-row INSERT ... VALUES operations. Those inner
            // statements already handle trigger firing and change
            // tracking, so route around the outer trigger path here.
            // bd-5ofes: only tables with actual outbound or parent-victim FK
            // work need FK row replay; plain tables keep the one-program lane
            // even under PRAGMA foreign_keys = ON.
            let needs_row_by_row_replay = has_before_insert
                || has_after_insert
                || upsert_reports_conflict
                || returning_projection.is_some()
                || insert_has_outbound_fk
                || insert_may_delete_fk_parent;
            // bd-i3csr.1: a source the INSERT program can scan itself runs
            // as that one program (the VDBE path below), not materialized
            // and replayed.
            let one_program = !is_simple_values
                && !needs_row_by_row_replay
                && self.insert_select_runs_as_one_program(insert, select_stmt);
            if (!is_simple_values || needs_row_by_row_replay) && !one_program {
                self.log_mem_execution_fallback(
                    "insert_select",
                    "insert_select_row_by_row_fallback",
                )?;
                if insert.returning.is_empty() {
                    let _ = Box::pin(self.execute_insert_select_fallback(
                        insert,
                        select_stmt,
                        params,
                    ))
                    .await?;
                    return Ok(Vec::new());
                }
                return Box::pin(self.execute_insert_select_fallback_returning(
                    insert,
                    select_stmt,
                    params,
                ))
                .await;
            }
        }
        // bd-5ofes (GH#496): multi-row INSERT VALUES only needs row-by-row
        // replay for triggers, reported UPSERT conflicts, deferred RETURNING,
        // non-batched FK shapes (OR IGNORE/REPLACE/FAIL/ROLLBACK, parent
        // replace victims, generated/IPK/volatile-default FK columns), or
        // small (<64) outbound-FK VALUES containing volatile/subquery
        // expressions (which must be materialized once before VDBE + FK check).
        // Plain tables and admitted outbound-FK tables keep single-program
        // execution (<64 rows) and morsel/batched dispatch (>=64 rows).
        if !is_live_vtab
            && let fsqlite_ast::InsertSource::Values(rows) = &insert.source
            && rows.len() > 1
            && (has_before_insert
                || has_after_insert
                || upsert_reports_conflict
                || returning_projection.is_some()
                || insert_needs_row_by_row_fk
                || (insert_supports_batched_fk
                    && (!insert.returning.is_empty() || rows.len() < MORSEL_INSERT_THRESHOLD)
                    && !Self::values_exprs_are_pure_for_post_fk(rows)))
        {
            self.log_mem_execution_fallback(
                "insert_values",
                "insert_values_row_by_row_trigger_or_fk_fallback",
            )?;
            let source_rows = self
                .materialize_insert_values_source_rows(rows, params)
                .await?;
            // Source VALUES have already been materialized against the
            // caller's bindings. The replay's ?1..?N are now ROW
            // bindings, so trailing UPSERT and RETURNING placeholders
            // must first be resolved against the ORIGINAL statement's
            // globally numbered/named slots (as INSERT SELECT does).
            let resolved_insert;
            let replay_insert = if !insert.upsert.is_empty() || !insert.returning.is_empty() {
                // These are caller bindings, before replay assigns ?1..?N to
                // source values. Omitted bindings mean NULL, whereas an
                // explicitly supplied short slice must still be rejected.
                let mut bind_state = BindParamState::default();
                let mut cloned =
                    canonicalize_insert_placeholders_with_state(insert, &mut bind_state)?;
                let unbound_params;
                let original_params = if let Some(params) = params {
                    params
                } else {
                    let parameter_slots =
                        usize::try_from(bind_state.next_index.saturating_sub(1)).unwrap_or(0);
                    unbound_params = vec![SqliteValue::Null; parameter_slots];
                    &unbound_params
                };
                bind_placeholders_in_insert_statement(
                    &mut cloned,
                    &mut BindParamState::default(),
                    original_params,
                )?;
                resolved_insert = cloned;
                &resolved_insert
            } else {
                insert
            };
            let outcome = self
                .execute_insert_select_materialized_rows_outcome(replay_insert, &source_rows)
                .await?;
            return Ok(outcome.returning_rows);
        }
        // bd-xb07w + bd-5ofes (GH#496): morsel-driven INSERT for large
        // multi-row VALUES without triggers, RETURNING, UPSERT, or
        // row-by-row-only FK work. Admitted outbound-FK tables keep the morsel
        // path and validate child-side FKs once per distinct parent key.
        if !is_live_vtab
            && !self.suppress_morsel_insert_dispatch.get()
            && insert.returning.is_empty()
            && !has_before_insert
            && !has_after_insert
            && !insert_needs_row_by_row_fk
            && insert.upsert.is_empty()
            && let fsqlite_ast::InsertSource::Values(rows) = &insert.source
            && rows.len() >= MORSEL_INSERT_THRESHOLD
        {
            self.log_mem_execution_fallback("insert_values", "morsel_insert_dispatch")?;
            let source_rows = self
                .materialize_insert_values_source_rows(rows, params)
                .await?;
            let _ = self.execute_morsel_insert(insert, source_rows).await?;
            return Ok(Vec::new());
        }
        // bd-newim: the triggers' NEW row and the foreign key check are
        // computed apart from the row the program writes. A value that differs
        // between two evaluations (`hex(randomblob(16))`) is evaluated here,
        // once, and bound.
        let frozen_insert;
        let (statement, insert, params, precompiled) = if !is_live_vtab
            && (has_before_insert || has_after_insert || insert_has_outbound_fk)
            && let Some(volatile_defaults) = self.volatile_insert_row(insert)
        {
            match Box::pin(self.freeze_volatile_insert_row(insert, params, volatile_defaults))
                .await?
            {
                Some((frozen, frozen_params)) => {
                    frozen_insert = (Statement::Insert(frozen.clone()), frozen, frozen_params);
                    let (statement, insert, params) = &frozen_insert;
                    (statement, insert, Some(params.as_slice()), None)
                }
                None => (statement, insert, params, precompiled),
            }
        } else {
            (statement, insert, params, precompiled)
        };
        let mut live_insert_rows = if is_live_vtab
            && !has_before_insert
            && !has_after_insert
            && matches!(insert.source, InsertSource::Select(_))
        {
            if let Some(affected) =
                Box::pin(self.try_execute_streaming_live_vtab_insert_select(insert, params)).await?
            {
                self.record_statement_changes(affected);
                return Ok(Vec::new());
            }
            Some(self.collect_live_vtab_insert_rows(insert, params).await?)
        } else if is_live_vtab {
            Some(self.collect_live_vtab_insert_rows(insert, params).await?)
        } else {
            None
        };
        // NEW row images plus the explicit rowid each row supplies (None
        // when the rowid is auto-assigned). The explicit rowid resolves
        // `NEW.rowid` in BEFORE INSERT triggers on tables without an
        // INTEGER PRIMARY KEY column (GH #205).
        let (mut trigger_new_rows, trigger_new_explicit_rowids): (
            Vec<Vec<SqliteValue>>,
            Vec<Option<i64>>,
        ) = if has_before_insert || has_after_insert {
            if let Some(rows) = live_insert_rows.as_ref() {
                // Live virtual-table rows are inserted through the module's
                // xUpdate; the rowid is chosen there, not known pre-insert.
                let values = rows.iter().map(|row| row.values.clone()).collect();
                let rowids = vec![None; rows.len()];
                (values, rowids)
            } else {
                self.collect_insert_trigger_rows(insert, params)
                    .await?
                    .into_iter()
                    .unzip()
            }
        } else {
            (Vec::new(), Vec::new())
        };

        // Phase 5G.2 (bd-iqam): Fire BEFORE INSERT triggers.
        let skip_dml = if has_before_insert {
            let mut skip = false;
            for (new_values, &explicit_rowid) in
                trigger_new_rows.iter().zip(&trigger_new_explicit_rowids)
            {
                // SQLite exposes `NEW.rowid` in BEFORE INSERT triggers as
                // the explicit rowid when the statement supplies one, and
                // as -1 when the rowid will be auto-assigned (it is not yet
                // known). Match that. (GH #205)
                if lean_future(|| {
                    self.fire_before_triggers(
                        &insert.table,
                        &insert_event,
                        None,
                        Some(new_values),
                        None,
                        Some(explicit_rowid.unwrap_or(-1)),
                    )
                })
                .await?
                {
                    skip = true;
                    break;
                }
            }
            skip
        } else {
            false
        };
        if skip_dml {
            // RAISE(IGNORE) was called - skip the INSERT.
            self.reset_statement_change_count();
            return Ok(Vec::new());
        }

        if is_live_vtab {
            let mut live_insert_rows = live_insert_rows.take().unwrap_or_else(Vec::new);
            let patch_first_column_with_rowid = {
                let key = table_name.to_ascii_uppercase();
                self.vtab_instances
                    .borrow()
                    .get(&key)
                    .is_some_and(|instance| is_rtree_instance(instance.as_ref()))
            };
            let (inserted_rowids, failed) = Box::pin(self.execute_live_vtab_insert_rows(
                table_name,
                &live_insert_rows,
                insert.or_conflict,
            ))
            .await?;

            if has_after_insert {
                if patch_first_column_with_rowid {
                    for (row, rowid) in live_insert_rows.iter_mut().zip(inserted_rowids.iter()) {
                        if row.values.first().is_some_and(|value| value.is_null()) {
                            row.values[0] = SqliteValue::Integer(*rowid);
                        }
                    }
                }
                for (row, rowid) in live_insert_rows.iter().zip(inserted_rowids.iter()) {
                    if let Err(error) = lean_future(|| {
                        self.fire_after_triggers(
                            &insert.table,
                            &insert_event,
                            None,
                            Some(&row.values),
                            None,
                            Some(*rowid),
                        )
                    })
                    .await
                    {
                        self.record_after_trigger_error_state(
                            live_insert_rows.len(),
                            inserted_rowids.last().copied(),
                        );
                        return Err(error);
                    }
                }
            }

            self.record_statement_changes(inserted_rowids.len());
            return match failed {
                None => Ok(Vec::new()),
                Some(error) => Err(self.fail_after_vtab_rows(error, inserted_rowids.len())),
            };
        }

        // bd-nndef: only the BEFORE triggers see a NULL that a NOT NULL
        // constraint replaces with the column's DEFAULT.
        let stored_defaults = if trigger_new_rows.is_empty() {
            Vec::new()
        } else {
            self.not_null_defaults_stored(
                table_name,
                insert.table.schema.as_deref(),
                insert.or_conflict,
            )
        };
        let mut stored_volatile_default = false;
        if !stored_defaults.is_empty() {
            for new_values in &mut trigger_new_rows {
                stored_volatile_default |=
                    Box::pin(self.store_not_null_defaults(&stored_defaults, new_values)).await?;
            }
        }
        let frozen_defaults;
        let (statement, insert, params, precompiled) = if stored_volatile_default
            && let [new_values] = trigger_new_rows.as_slice()
            && let Some((frozen, frozen_params)) =
                self.freeze_stored_defaults(insert, params, &stored_defaults, new_values)?
        {
            frozen_defaults = (Statement::Insert(frozen.clone()), frozen, frozen_params);
            let (statement, insert, params) = &frozen_defaults;
            (statement, insert, Some(params.as_slice()), None)
        } else {
            (statement, insert, params, precompiled)
        };

        // Phase 5B.2 (bd-1yi8): INSERT OR REPLACE / INSERT OR IGNORE
        // routes through VDBE which has UPSERT semantics in the
        // Insert opcode (table_move_to + delete + insert). The
        // previous execute_insert_or_conflict fast path read from
        // MemDatabase directly, which doesn't work now that
        // write-through stopped syncing inserts to MemDatabase.
        //
        // Performance note (bead bd-bldc5.4.3): re-enabling the fast
        // path requires updating execute_insert_or_conflict to read
        // from the pager via StorageCursor instead of MemDatabase.
        // The VDBE path is correct; this is an optimization only.

        // Capture the actual inserted/updated row in the VDBE. Projecting it
        // later must not re-read a key that an UPSERT changed, nor use the
        // candidate values when defaults, affinity or generated columns have
        // changed them. Multi-row inputs were replayed above so this snapshot
        // is evaluated before the next row and before AFTER triggers. A program
        // that reports its conflict writes only rows it inserts, whose child
        // keys are checked as any INSERT's.
        let fk_snapshot = if upsert_reports_conflict {
            None
        } else {
            self.upsert_foreign_key_snapshot(insert)
        };
        let snapshot_statement = if returning_projection.is_some() || fk_snapshot.is_some() {
            // A snapshot recompiles the statement instead of reusing its
            // prepared program. Number every original placeholder before
            // replacing or extending RETURNING, so explicit slots, anonymous
            // slots and repeated names retain their statement-wide identity.
            let mut snapshot_insert = canonicalize_insert_placeholders_with_state(
                insert,
                &mut BindParamState::default(),
            )?;
            if let Some(projection) = &returning_projection {
                snapshot_insert
                    .returning
                    .clone_from(&projection.snapshot_columns);
            } else if let Some(snapshot) = &fk_snapshot {
                // Keep the caller's RETURNING prefix and evaluation point.
                // The trailing FK image must not evaluate SET expressions again.
                snapshot_insert
                    .returning
                    .extend(snapshot.columns.iter().cloned());
            }
            Some(Statement::Insert(snapshot_insert))
        } else {
            None
        };
        let compiled_statement = snapshot_statement.as_ref().unwrap_or(statement);
        let compiled_insert = match compiled_statement {
            Statement::Insert(compiled_insert) => compiled_insert,
            _ => insert,
        };
        let arc_prog;
        // A BEFORE trigger can invalidate code compiled at batch entry.
        // Check again here, after BEFORE and immediately before the write. The
        // caller's program applies its DO UPDATE itself.
        let program: &VdbeProgram = if let Some(p) = precompiled.filter(|_| {
            snapshot_statement.is_none()
                && !upsert_reports_conflict
                && replay_identity.is_none_or(|identity| self.insert_replay_identity() == identity)
        }) {
            p
        } else {
            let plan_span = tracing::span!(
                target: "fsqlite.plan",
                tracing::Level::TRACE,
                "plan",
                stage = "compile_table_insert"
            );
            record_trace_span_created();
            let _plan_guard = plan_span.enter();
            let (mut sql_text, mut sql_key) =
                self.dispatch_statement_text(params, compiled_statement, |seen| &mut seen.inserts);
            if upsert_reports_conflict {
                // Not the program this text names anywhere else.
                let reporting = format!("{} -- reports its conflict", &*sql_text);
                sql_key = Self::sql_hash(&reporting);
                sql_text = DispatchStatementText::Rendered(reporting);
            }
            // Resolved VALUES subqueries hold this execution's values.
            // A RETURNING snapshot also changes the compiled shape independently
            // of any original SQL text retained by the dispatcher.
            let _insert_cache_bypass = (insert_values_have_subquery(insert)
                || snapshot_statement.is_some())
            .then(|| BoolCellRestoreGuard::new(&self.bypass_compiled_cache, true));
            arc_prog = self
                .compile_with_cache(sql_key, &sql_text, async |conn| {
                    if upsert_reports_conflict && conn.upsert_update_has_compiled_subquery(insert) {
                        // The reporting program leaves the DO UPDATE out, but
                        // stock refuses a name its subqueries cannot resolve
                        // whether or not a row conflicts.
                        conn.compile_table_insert(insert, params, false).await?;
                    }
                    conn.compile_table_insert(compiled_insert, params, upsert_reports_conflict)
                        .await
                })
                .await?;
            &arc_prog
        };
        let runtime_requirements = self.insert_runtime_requirements(insert)?;
        let vtab_instances = self.insert_program_vtab_instances(insert, program)?;
        let stage_replace_write = self.table_has_replace_victim_callbacks(table_name);
        let (mut rows, mut affected, mut last_insert_rowid) = match self
            .execute_table_program_with_cx(
                program,
                params,
                true,
                runtime_requirements,
                cx,
                true,
                vtab_instances,
                None,
                stage_replace_write,
            )
            .await
        {
            Ok(outcome) => outcome,
            Err(error) => {
                if self.statement_failure_keeps_rows_via_elided_stmt_journal(&error)
                    && !self.suppress_inner_batched_insert_fk_check.get()
                    && self.fk_enforcement_enabled()
                    && self.table_has_outbound_foreign_keys(table_name)
                {
                    self.queue_statement_fk_validation_table(table_name);
                }
                return Err(error);
            }
        };

        // bd-y2qch: read before the program's engine is reset by whatever runs
        // next, the DO UPDATE below, a trigger or a foreign key action.
        let is_autoincrement = !table_name.eq_ignore_ascii_case("sqlite_sequence")
            && self.is_autoincrement_target(table_name, insert.table.schema.as_deref());
        let allocated_rowid = if is_autoincrement {
            self.allocated_autoincrement_rowid(table_name, insert.table.schema.as_deref())
        } else {
            None
        };
        if upsert_reports_conflict {
            if affected == 0
                && let Some(reported) = rows.pop()
            {
                let width = self
                    .local_dml_target_table(table_name, insert.table.schema.as_deref())
                    .map_or(0, |table| table.columns.len());
                let Some(conflict) = UpsertConflict::from_row(reported.values, width) else {
                    return Err(FrankenError::internal("an upsert's conflict is damaged"));
                };
                let returned =
                    Box::pin(self.execute_upsert_update(insert, params, conflict)).await?;
                if is_autoincrement {
                    // The row the clause handled used up its rowid all the same.
                    Box::pin(self.refresh_autoincrement_sequence_after_insert(
                        table_name,
                        insert.table.schema.as_deref(),
                        0,
                        None,
                        allocated_rowid,
                    ))
                    .await?;
                }
                return Ok(returned);
            }
        } else if is_do_update_upsert {
            self.note_parked_upsert_updates();
        }

        // Implicit REPLACE deletes are parent-row deletions for inbound
        // FK purposes. Enforce their exact OLD rows before the staged new row
        // lands, before child-side validation, and before AFTER INSERT
        // processing (bd-ygcuj). Only a program that deleted rows left victims;
        // without any the boxed pass is skipped.
        if !self.last_replace_victims.borrow().is_empty()
            || self.pending_staged_replace_write.borrow().is_some()
        {
            let (staged_changes, staged_rowid) =
                Box::pin(self.enforce_fk_on_replace_victims(&insert.table)).await?;
            affected += staged_changes;
            if let Some(rid) = staged_rowid {
                last_insert_rowid = Some(rid);
            }
        }

        // bd-d8s37: an UPSERT checks the row the write program produced.
        // A real insert checks every child key; DO UPDATE checks only keys
        // assigned by its single update arm. No-op arms produce no snapshot.
        if let Some(snapshot) = &fk_snapshot {
            if rows.len() != affected {
                return Err(FrankenError::internal(
                    "UPSERT foreign-key snapshot count does not match changed rows",
                ));
            }
            for row in &mut rows {
                let width = snapshot.columns.len();
                let start = if returning_projection.is_some() {
                    0
                } else {
                    row.values.len().checked_sub(width).ok_or_else(|| {
                        FrankenError::internal("UPSERT foreign-key snapshot is incomplete")
                    })?
                };
                let written = row.values.get(start..start + width).ok_or_else(|| {
                    FrankenError::internal("UPSERT foreign-key snapshot is incomplete")
                })?;
                let keys = last_insert_rowid
                    .is_none()
                    .then_some(snapshot.updated_keys.as_slice());
                Box::pin(self.check_fk_parent_exists_for_keys(table_name, written, keys)).await?;
                if returning_projection.is_none() {
                    row.values.truncate(start);
                }
            }
        } else if affected > 0
            && !self.suppress_inner_batched_insert_fk_check.get()
            && self.fk_enforcement_enabled()
        {
            // Ordinary INSERT and UPSERT shapes without a precise receipt keep
            // their established enforcement. Never check a skipped row.
            Box::pin(self.enforce_fk_on_insert(insert, table_name, params, last_insert_rowid))
                .await?;
        }

        let rows = if let Some(projection) = &returning_projection {
            Box::pin(self.project_dml_returning(projection, rows, params)).await?
        } else {
            rows
        };

        // Patch trigger NEW rows: fill in auto-assigned INTEGER
        // PRIMARY KEY rowids that were NULL at pre-computation time.
        if has_after_insert && !trigger_new_rows.is_empty() {
            if affected == 0 {
                trigger_new_rows.clear();
            } else {
                let ipk_idx = self
                    .local_dml_target_table(table_name, insert.table.schema.as_deref())
                    .and_then(|table| table.rowid_alias_column());
                if let Some(ipk_idx) = ipk_idx {
                    let last_rowid = self.current_last_insert_rowid();
                    let count = trigger_new_rows.len();
                    for (i, new_row) in trigger_new_rows.iter_mut().enumerate() {
                        if ipk_idx < new_row.len() && new_row[ipk_idx] == SqliteValue::Null {
                            #[allow(clippy::cast_possible_wrap)]
                            let rowid = last_rowid - (count as i64 - 1) + i as i64;
                            new_row[ipk_idx] = SqliteValue::Integer(rowid);
                        }
                    }
                }
            }
        }

        // Phase 5G.3: Fire AFTER INSERT triggers.
        // The direct VDBE INSERT path only reaches here single-row when
        // triggers are present (multi-row VALUES and INSERT...SELECT are
        // replayed row-by-row above), so the just-assigned
        // `last_insert_rowid` is the NEW.rowid for this row. Tables with an
        // INTEGER PRIMARY KEY carry the rowid in a snapshotted column and
        // resolve the alias there; passing it additionally is harmless and
        // makes `NEW.rowid` resolve on tables without an IPK column. (GH #205)
        if has_after_insert {
            let after_insert_rowid = self.current_last_insert_rowid();
            for new_values in &trigger_new_rows {
                if let Err(error) = lean_future(|| {
                    self.fire_after_triggers(
                        &insert.table,
                        &insert_event,
                        None,
                        Some(new_values),
                        None,
                        Some(after_insert_rowid),
                    )
                })
                .await
                {
                    self.record_after_trigger_error_state(affected, last_insert_rowid);
                    return Err(error);
                }
            }
        }

        if table_name.eq_ignore_ascii_case("sqlite_sequence") {
            if !self.targets_temp_table(&insert.table) {
                Box::pin(self.refresh_sqlite_sequence_cache()).await?;
            }
        } else if is_autoincrement {
            // Only an AUTOINCREMENT table has a high-water to refresh; other
            // tables do not allocate the refresh future.
            Box::pin(self.refresh_autoincrement_sequence_after_insert(
                table_name,
                insert.table.schema.as_deref(),
                affected,
                last_insert_rowid,
                allocated_rowid,
            ))
            .await?;
        }

        // 5D.4: Persistence now handled by pager WAL, not compat_persist.
        self.record_statement_changes(affected);
        if insert.returning.is_empty() {
            Ok(Vec::new())
        } else {
            Ok(rows)
        }
    }

    /// bd-newim: the columns `insert` omits whose DEFAULT is volatile
    /// ([`Self::expr_is_volatile`]), with that DEFAULT.
    fn volatile_omitted_defaults(
        &self,
        insert: &fsqlite_ast::InsertStatement,
    ) -> Vec<(String, String)> {
        let all_omitted = matches!(insert.source, InsertSource::DefaultValues);
        let Some(table) =
            self.local_dml_target_table(&insert.table.name, insert.table.schema.as_deref())
        else {
            return Vec::new();
        };
        table
            .columns
            .iter()
            .filter(|column| {
                // An omitted rowid alias allocates a key; its DEFAULT is unused.
                !column.is_ipk
                    && column.generated_expr.is_none()
                    && (all_omitted
                        || (!insert.columns.is_empty()
                            && !insert
                                .columns
                                .iter()
                                .any(|name| name.eq_ignore_ascii_case(&column.name))))
            })
            .filter_map(|column| {
                let default = column.default_value.as_deref()?;
                self.default_is_volatile(default)
                    .then(|| (column.name.clone(), default.to_owned()))
            })
            .collect()
    }

    /// bd-newim: [`Self::volatile_omitted_defaults`] when `insert` is one row
    /// of values and one of them, or an omitted column's DEFAULT, is volatile.
    fn volatile_insert_row(
        &self,
        insert: &fsqlite_ast::InsertStatement,
    ) -> Option<Vec<(String, String)>> {
        let row: &[Expr] = match &insert.source {
            InsertSource::Values(rows) => match rows.as_slice() {
                [row] => row,
                _ => return None,
            },
            InsertSource::DefaultValues => &[],
            InsertSource::Select(_) => return None,
        };
        let defaults = self.volatile_omitted_defaults(insert);
        (!defaults.is_empty() || row.iter().any(|value| self.expr_is_volatile(value)))
            .then_some(defaults)
    }

    /// bd-newim: whether an `INSERT ... VALUES` writes a volatile value, an
    /// omitted column's DEFAULT included.
    pub(super) fn insert_values_are_volatile(
        &self,
        insert: &fsqlite_ast::InsertStatement,
        rows: &[Vec<Expr>],
    ) -> bool {
        rows.iter().flatten().any(|value| self.expr_is_volatile(value))
            || !self.volatile_omitted_defaults(insert).is_empty()
    }

    /// bd-newim: `insert`, one row of values, with each volatile value
    /// replaced by a parameter that holds its one evaluation, and the
    /// parameters to run it with. An omitted column of `volatile_defaults` is
    /// named and bound likewise. `None` when the caller bound too few
    /// parameters, which the ordinary path reports.
    async fn freeze_volatile_insert_row(
        &self,
        insert: &fsqlite_ast::InsertStatement,
        params: Option<&[SqliteValue]>,
        volatile_defaults: Vec<(String, String)>,
    ) -> Result<Option<(fsqlite_ast::InsertStatement, Vec<SqliteValue>)>> {
        let mut bind_state = BindParamState::default();
        let mut frozen = canonicalize_insert_placeholders_with_state(insert, &mut bind_state)?;
        let Some(mut frozen_params) = frozen_statement_params(&bind_state, params) else {
            return Ok(None);
        };
        let mut values = match &mut frozen.source {
            InsertSource::Values(rows) => rows.pop().unwrap_or_default(),
            InsertSource::DefaultValues | InsertSource::Select(_) => Vec::new(),
        };
        for value in &mut values {
            if self.expr_is_volatile(value) {
                let evaluated = self
                    .evaluate_insert_source_row(std::slice::from_ref(value), params)
                    .await?
                    .pop()
                    .unwrap_or(SqliteValue::Null);
                *value = freeze_value(evaluated, &mut frozen_params);
            }
        }
        for (column, default) in volatile_defaults {
            let evaluated = self.evaluate_column_default_value(Some(&default)).await?;
            frozen.columns.push(column);
            values.push(freeze_value(evaluated, &mut frozen_params));
        }
        frozen.source = InsertSource::Values(vec![values]);
        Ok(Some((frozen, frozen_params)))
    }

    /// bd-nndef: `insert`, one row of values, given the values that `row` holds
    /// in the columns of `defaults`, and the parameters to run it with. `None`
    /// as in [`Self::freeze_volatile_insert_row`], which binds omitted columns.
    fn freeze_stored_defaults(
        &self,
        insert: &fsqlite_ast::InsertStatement,
        params: Option<&[SqliteValue]>,
        defaults: &[(usize, String)],
        row: &[SqliteValue],
    ) -> Result<Option<(fsqlite_ast::InsertStatement, Vec<SqliteValue>)>> {
        let layout = self.resolve_insert_target_layout(insert)?;
        let mut bind_state = BindParamState::default();
        let mut frozen = canonicalize_insert_placeholders_with_state(insert, &mut bind_state)?;
        let Some(mut frozen_params) = frozen_statement_params(&bind_state, params) else {
            return Ok(None);
        };
        let InsertSource::Values(rows) = &mut frozen.source else {
            return Ok(None);
        };
        let [values] = rows.as_mut_slice() else {
            return Ok(None);
        };
        for (target, value) in layout.targets.iter().zip(values) {
            if let InsertTarget::Column(column) = target
                && defaults.iter().any(|(index, _)| index == column)
                && let Some(stored) = row.get(*column)
            {
                *value = freeze_value(stored.clone(), &mut frozen_params);
            }
        }
        Ok(Some((frozen, frozen_params)))
    }

    /// bd-y2qch: whether a DO UPDATE of `insert` concerns more than the row it
    /// changes, so that it has to run as an UPDATE statement: an UPDATE trigger
    /// can fire, a foreign key refers to the table, the row's own foreign keys
    /// need checks the INSERT program gives no receipt for, it holds a subquery
    /// that program cannot answer (bd-jxurb), or the table is a TEMP one, whose
    /// UNIQUE keys the program has no index to rewrite.
    fn upsert_update_needs_a_statement(
        &self,
        insert: &fsqlite_ast::InsertStatement,
        has_outbound_fk: bool,
    ) -> bool {
        if self.targets_temp_table(&insert.table) {
            return true;
        }
        let table_name = &insert.table.name;
        // `UPDATE OF <column>` triggers: the columns any of the clauses sets.
        let set_columns = insert
            .upsert
            .iter()
            .filter_map(|clause| match &clause.action {
                fsqlite_ast::UpsertAction::Update { assignments, .. } => {
                    Some(Self::assignment_target_column_names(assignments))
                }
                fsqlite_ast::UpsertAction::Nothing => None,
            })
            .flatten()
            .collect();
        let event = fsqlite_ast::TriggerEvent::Update(set_columns);
        self.has_matching_triggers(table_name, fsqlite_ast::TriggerTiming::Before, &event)
            || self.has_matching_triggers(table_name, fsqlite_ast::TriggerTiming::After, &event)
            || (self.fk_cascade_propagation_enabled()
                && self.table_is_foreign_key_parent(table_name))
            || (has_outbound_fk && self.upsert_foreign_key_snapshot(insert).is_none())
            || self.upsert_has_uncompiled_correlated_subquery(insert)
    }

    /// bd-jxurb: whether a DO UPDATE clause of `insert` holds, in its SET
    /// values or its WHERE, a correlated subquery its compiled program
    /// cannot answer: a scalar or EXISTS subquery over anything but one base
    /// table (a derived table, a compound, a join, a CTE, GROUP BY, a view),
    /// or a correlated IN subquery. The compiled DO UPDATE reads such a
    /// subquery's first table, or NULL, so it runs as an UPDATE statement
    /// instead ([`Self::execute_upsert_update`]).
    pub(super) fn upsert_has_uncompiled_correlated_subquery(
        &self,
        insert: &fsqlite_ast::InsertStatement,
    ) -> bool {
        upsert_updates_have(insert, |expr| {
            dml_expr_has_uncompiled_correlated_subquery(expr, self)
        })
    }

    /// bd-y2qch: whether the DO UPDATE clauses of `insert` hold subqueries, all
    /// of which its own program can answer.
    fn upsert_update_has_compiled_subquery(&self, insert: &fsqlite_ast::InsertStatement) -> bool {
        upsert_updates_have(insert, expr_has_any_subquery)
            && !self.upsert_has_uncompiled_correlated_subquery(insert)
    }

    /// bd-y2qch: apply the DO UPDATE clause that `conflict` names, as the
    /// UPDATE of one row that it is, with its triggers and foreign key work,
    /// and return its RETURNING rows. Its change count is the statement's.
    ///
    /// Stock reads `excluded` from the registers that hold the attempted row,
    /// so its values take part in a comparison without affinity or collation,
    /// as parameters do. The update runs under ABORT whatever the INSERT's OR
    /// clause is (bd-nn29x), and an UPDATE's RETURNING knows the same names as
    /// an INSERT's.
    async fn execute_upsert_update(
        &self,
        insert: &fsqlite_ast::InsertStatement,
        params: Option<&[SqliteValue]>,
        conflict: UpsertConflict,
    ) -> Result<Vec<Row>> {
        let UpsertConflict {
            clause,
            attempted_rowid,
            attempted,
            key,
        } = conflict;
        let table = fsqlite_ast::QualifiedTableRef {
            name: insert.table.clone(),
            alias: insert.alias.clone(),
            index_hint: None,
            time_travel: None,
        };
        let column_names: Vec<String> = self.with_dml_target_table(&table, |table| {
            let columns = table.columns.iter();
            columns.map(|column| column.name.clone()).collect()
        })?;

        let mut bind_state = BindParamState::default();
        let mut numbered = canonicalize_insert_placeholders_with_state(insert, &mut bind_state)?;
        let mut params = params.map_or_else(Vec::new, <[SqliteValue]>::to_vec);
        // A parameter nobody bound reads NULL.
        let slots = usize::try_from(bind_state.next_index.saturating_sub(1)).unwrap_or(0);
        if params.len() < slots {
            params.resize(slots, SqliteValue::Null);
        }
        let Some(fsqlite_ast::UpsertAction::Update {
            assignments,
            where_clause,
        }) = (clause < numbered.upsert.len()).then(|| numbered.upsert.swap_remove(clause).action)
        else {
            return Err(FrankenError::internal(
                "an upsert reported a conflict for a clause without DO UPDATE",
            ));
        };
        let mut update = fsqlite_ast::UpdateStatement {
            with: None,
            or_conflict: Some(fsqlite_ast::ConflictAction::Abort),
            table,
            assignments,
            from: None,
            where_clause: where_clause.map(|predicate| *predicate),
            returning: numbered.returning,
            order_by: Vec::new(),
            limit: None,
        };

        // Some subquery paths run a subquery without the statement's parameters
        // or bake its result into the program (see
        // `bind_trigger_body_statement`), so there the values are literals.
        let literals = update_contains_rewritable_subquery(&update);
        // A target called `excluded` keeps its own columns under that name.
        let target_is_excluded = insert
            .alias
            .as_deref()
            .unwrap_or(&insert.table.name)
            .eq_ignore_ascii_case("excluded");
        {
            let mut attempted_value = |column: &ColumnRef, span: Span| {
                let value = match find_column_index_case_insensitive(&column_names, &column.column)
                {
                    Some(_) if target_is_excluded => return None,
                    Some(index) => attempted.get(index)?.clone(),
                    None if is_rowid_alias(&column.column) => {
                        SqliteValue::Integer(attempted_rowid?)
                    }
                    None => return None,
                };
                Some(if literals {
                    materialized_expr(sqlite_value_to_literal(&value), span)
                } else {
                    freeze_value(value, &mut params)
                })
            };
            for assignment in &mut update.assignments {
                substitute_excluded_columns_in_expr(&mut assignment.value, &mut attempted_value);
            }
            if let Some(predicate) = &mut update.where_clause {
                substitute_excluded_columns_in_expr(predicate, &mut attempted_value);
            }
        }
        let this_row = self.upsert_conflict_row_filter(
            &update.table,
            key,
            (!literals).then_some(&mut params),
        )?;
        update.where_clause = Some(match update.where_clause.take() {
            Some(predicate) => Expr::BinaryOp {
                left: Box::new(this_row),
                op: BinaryOp::And,
                right: Box::new(predicate),
                span: Span::ZERO,
            },
            None => this_row,
        });

        let update = Statement::Update(update);
        let rows = self
            .execute_statement_impl_after_background_status(&update, Some(&params), None, false)
            .await?;
        self.note_upsert_updates(self.last_changes.get());
        Ok(rows)
    }

    /// bd-y2qch: the WHERE that finds the row an upsert conflicts with by
    /// `key` ([`UpsertConflict::key`]). The values become parameters added to
    /// `params`, or literals without `params`.
    fn upsert_conflict_row_filter(
        &self,
        table_ref: &fsqlite_ast::QualifiedTableRef,
        key: Vec<SqliteValue>,
        mut params: Option<&mut Vec<SqliteValue>>,
    ) -> Result<Expr> {
        if let Some(columns) = self.dml_replay_locator_columns(table_ref)? {
            let key = DmlRowKey {
                columns,
                values: key,
            };
            return self.dml_row_key_filter(table_ref, key, params);
        }
        // Columns take all the names of this table's rowid. The row's key in the
        // violated index is not NULL, so no other row holds the same values.
        let columns: Vec<String> = self.with_dml_target_table(table_ref, |table| {
            row_key_columns(table)
                .unwrap_or_default()
                .into_iter()
                .map(|column| table.columns[column].name.clone())
                .collect()
        })?;
        columns
            .iter()
            .zip(key)
            .map(|(name, value)| Expr::BinaryOp {
                left: Box::new(Expr::Collate {
                    expr: Box::new(Self::build_limit_scope_projection_expr(table_ref, name)),
                    collation: "BINARY".to_owned(),
                    span: Span::ZERO,
                }),
                op: BinaryOp::Is,
                right: Box::new(match params.as_deref_mut() {
                    Some(params) => freeze_value(value, params),
                    None => value_to_literal_expr(value),
                }),
                span: Span::ZERO,
            })
            .reduce(|left, right| Expr::BinaryOp {
                left: Box::new(left),
                op: BinaryOp::And,
                right: Box::new(right),
                span: Span::ZERO,
            })
            .ok_or_else(|| FrankenError::internal("an upsert conflict names no row"))
    }
}

/// Whether a SET value or the WHERE of a DO UPDATE clause of `insert` passes
/// `test`.
fn upsert_updates_have(
    insert: &fsqlite_ast::InsertStatement,
    test: impl Fn(&Expr) -> bool,
) -> bool {
    insert.upsert.iter().any(|clause| match &clause.action {
        fsqlite_ast::UpsertAction::Update {
            assignments,
            where_clause,
        } => {
            assignments.iter().any(|assignment| test(&assignment.value))
                || where_clause.as_deref().is_some_and(&test)
        }
        fsqlite_ast::UpsertAction::Nothing => false,
    })
}

#[cfg(test)]
mod gh516_returning_admission {
    #[allow(clippy::wildcard_imports)]
use super::*;

    fn admits(projection: &str) -> bool {
        let sql = format!("INSERT INTO t VALUES(?1,?2) RETURNING {projection}");
        let Statement::Insert(insert) = parse_single_statement(&sql).unwrap() else {
            panic!("INSERT fixture");
        };
        reusable_insert_returning(&insert.returning)
    }

    #[test]
    fn row_local_projections_are_reusable_without_evaluation() {
        for projection in [
            "*",
            "id,v,?7",
            "id + 1, -id, CAST(id AS TEXT), v COLLATE NOCASE",
            "CASE id WHEN 1 THEN v ELSE NULL END",
            "CASE WHEN id BETWEEN 1 AND 3 THEN v ELSE 'other' END",
            "v IS NULL, v IS NOT NULL",
        ] {
            assert!(admits(projection), "{projection}");
        }
    }

    #[test]
    fn nested_reads_and_calls_never_enter_the_shared_program() {
        for projection in [
            "upper(v)",
            "(SELECT 1)",
            "id + (SELECT 1)",
            "CASE WHEN id=1 THEN upper(v) ELSE v END",
            "CASE WHEN EXISTS(SELECT 1) THEN id ELSE 0 END",
            "id BETWEEN 1 AND (SELECT 3)",
            "v LIKE 'a%'",
            "id IN (1,2)",
            "CURRENT_TIMESTAMP",
        ] {
            assert!(!admits(projection), "{projection}");
        }
    }
}

/// bd-fpr5g lever 3b: the trigger body kernel is the path a body statement
/// takes after its first firing, and it is given up whenever the ordinary
/// dispatcher would do something it does not. The answers are pinned against
/// stock SQLite by `kernel_run_trigger_bodies_follow_targets_pragmas_failures_and_rollback`
/// in crates/fsqlite-core/tests/bd_fpr5g_trigger_body_cache_under_cte.rs;
/// these tests count kernel runs (a thread-local, so tests do not share it),
/// which an implementation that never takes the kernel, or takes it when it
/// must not, gets wrong.
#[cfg(test)]
mod trigger_body_kernel_runs {
    use super::*;

    fn kernel_runs() -> u64 {
        TRIGGER_BODY_KERNEL_RUNS.with(std::cell::Cell::get)
    }

    async fn ints(conn: &Connection, sql: &str) -> Vec<i64> {
        conn.query(sql)
            .await
            .unwrap_or_else(|error| panic!("{sql}: {error}"))
            .iter()
            .flat_map(|row| row.values().to_vec())
            .map(|value| match value {
                SqliteValue::Integer(n) => n,
                other => panic!("{sql}: {other:?}"),
            })
            .collect()
    }

    const SETUP: &[&str] = &[
        "CREATE TABLE t(id INTEGER PRIMARY KEY, n INTEGER)",
        "CREATE TABLE lg(k, m)",
        "CREATE TABLE u(k TEXT PRIMARY KEY, c INTEGER)",
        "INSERT INTO u VALUES ('even', 0), ('odd', 0)",
        "CREATE TRIGGER ti AFTER INSERT ON t WHEN NEW.n % 7 <> 3 BEGIN \
           INSERT INTO lg VALUES (NEW.id, NEW.n > 10); \
           UPDATE u SET c = c + 1 WHERE k = CASE WHEN NEW.n % 2 = 0 THEN 'even' ELSE 'odd' END; \
         END",
    ];

    /// Insert `first..=last` into t from a recursive CTE; the firing rows.
    async fn insert_range(conn: &Connection, first: i64, last: i64) -> Vec<i64> {
        conn.execute(&format!(
            "WITH RECURSIVE s(i) AS (SELECT {first} UNION ALL SELECT i + 1 FROM s WHERE i < {last}) \
             INSERT INTO t SELECT i, i FROM s"
        ))
        .await
        .unwrap();
        (first..=last).filter(|n| n % 7 != 3).collect()
    }

    async fn assert_answers(conn: &Connection, fired: &[i64]) {
        let count = |keep: &dyn Fn(i64) -> bool| {
            i64::try_from(fired.iter().filter(|&&n| keep(n)).count()).unwrap()
        };
        assert_eq!(
            ints(conn, "SELECT count(*), sum(m) FROM lg").await,
            vec![count(&|_| true), count(&|n| n > 10)]
        );
        assert_eq!(
            ints(conn, "SELECT c FROM u ORDER BY k").await,
            vec![count(&|n| n % 2 == 0), count(&|n| n % 2 == 1)]
        );
    }

    #[test]
    fn body_statements_run_through_the_kernel_after_their_first_firing() {
        asupersync::test_utils::run_test(|| async {
            let dir = tempfile::tempdir().unwrap();
            let file = dir.path().join("kernel.db");
            for path in [":memory:".to_owned(), file.to_string_lossy().into_owned()] {
                let conn = Connection::open(&path).await.unwrap();
                for sql in SETUP {
                    conn.execute(sql).await.unwrap();
                }
                let before = kernel_runs();
                let fired = insert_range(&conn, 1, 100).await;
                // Each body statement's first firing takes the ordinary
                // dispatcher and captures; every later firing takes the kernel.
                let fired_count = u64::try_from(fired.len()).unwrap();
                assert_eq!(kernel_runs() - before, 2 * fired_count - 2, "{path}");
                assert_answers(&conn, &fired).await;
            }
        });
    }

    #[test]
    fn the_kernel_is_given_up_when_the_dispatcher_would_differ() {
        asupersync::test_utils::run_test(|| async {
            let conn = Connection::open(":memory:").await.unwrap();
            for sql in SETUP {
                conn.execute(sql).await.unwrap();
            }
            let mut fired = insert_range(&conn, 1, 100).await;

            // Foreign keys on: the dispatcher runs its FK validation scope, so
            // no body statement takes the kernel.
            conn.execute("PRAGMA foreign_keys = ON").await.unwrap();
            let before = kernel_runs();
            fired.extend(insert_range(&conn, 101, 120).await);
            assert_eq!(kernel_runs() - before, 0, "foreign_keys = ON");
            conn.execute("PRAGMA foreign_keys = OFF").await.unwrap();
            assert_answers(&conn, &fired).await;

            // A schema change (an index on the INSERT's target): the next
            // statement's templates take the ordinary path once, and the
            // index holds every row afterwards.
            conn.execute("CREATE INDEX lg_k ON lg(k)").await.unwrap();
            let before = kernel_runs();
            let range = insert_range(&conn, 121, 140).await;
            assert_eq!(
                kernel_runs() - before,
                2 * u64::try_from(range.len()).unwrap() - 2,
                "after CREATE INDEX"
            );
            fired.extend(range);
            assert_answers(&conn, &fired).await;
            assert_eq!(
                ints(&conn, "SELECT count(*) FROM lg WHERE k > 120").await,
                vec![i64::try_from(fired.iter().filter(|&&n| n > 120).count()).unwrap()]
            );
            let integrity = conn.query("PRAGMA integrity_check").await.unwrap();
            assert_eq!(
                integrity[0].values(),
                &[SqliteValue::Text("ok".into())],
                "integrity after kernel-run inserts into an indexed table"
            );

            // A trigger on the INSERT's target: that statement is refused (it
            // must fire the new trigger), the UPDATE and the new trigger's own
            // body statement take the kernel after their first firings.
            conn.execute(
                "CREATE TRIGGER tl AFTER INSERT ON lg BEGIN \
                   UPDATE u SET c = c + 1000 WHERE k = 'even'; END",
            )
            .await
            .unwrap();
            let before = kernel_runs();
            let range = insert_range(&conn, 141, 160).await;
            let range_count = u64::try_from(range.len()).unwrap();
            assert_eq!(
                kernel_runs() - before,
                2 * (range_count - 1),
                "a trigger on the body's target"
            );
            assert_eq!(
                ints(&conn, "SELECT c FROM u WHERE k = 'even'").await,
                vec![
                    i64::try_from(fired.iter().chain(&range).filter(|&&n| n % 2 == 0).count())
                        .unwrap()
                        + 1000 * i64::try_from(range.len()).unwrap()
                ]
            );
        });
    }

    #[test]
    fn bd_fpr5g_lever2_direct_body_insert_and_skipped_memdb_reload_preserve_semantics() {
        asupersync::test_utils::run_test(|| async {
            let dir = tempfile::tempdir().unwrap();
            let file = dir.path().join("lever2.db");
            for path in [":memory:".to_owned(), file.to_string_lossy().into_owned()] {
                let conn = Connection::open(&path).await.unwrap();
                for sql in [
                    "CREATE TABLE src(id INTEGER PRIMARY KEY, n INTEGER)",
                    "CREATE TABLE lg(id INTEGER PRIMARY KEY AUTOINCREMENT, k INTEGER UNIQUE, tag TEXT)",
                    "CREATE TABLE u(k TEXT PRIMARY KEY, c INTEGER)",
                    "INSERT INTO u VALUES ('even', 0), ('odd', 0)",
                    "CREATE TRIGGER ti AFTER INSERT ON src WHEN NEW.n % 7 <> 3 BEGIN \
                       INSERT OR IGNORE INTO lg(k, tag) VALUES (NEW.id % 11, CASE WHEN NEW.n > 10 THEN 'hi' ELSE 'lo' END); \
                       UPDATE u SET c = c + 1 WHERE k = CASE WHEN NEW.n % 2 = 0 THEN 'even' ELSE 'odd' END; \
                     END",
                ] {
                    conn.execute(sql).await.unwrap();
                }

                let before_direct =
                    TRIGGER_BODY_KERNEL_DIRECT_INSERT_RUNS.with(std::cell::Cell::get);
                let before_skipped =
                    TRIGGER_BODY_KERNEL_SKIPPED_MEMDB_RELOADS.with(std::cell::Cell::get);

                conn.execute(
                    "WITH RECURSIVE s(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM s WHERE i < 40) \
                     INSERT INTO src SELECT i, i FROM s",
                )
                .await
                .unwrap();

                let direct_delta =
                    TRIGGER_BODY_KERNEL_DIRECT_INSERT_RUNS.with(std::cell::Cell::get)
                        - before_direct;
                let skipped_delta =
                    TRIGGER_BODY_KERNEL_SKIPPED_MEMDB_RELOADS.with(std::cell::Cell::get)
                        - before_skipped;
                let fired: Vec<i64> = (1..=40).filter(|n| n % 7 != 3).collect();
                let fired_count = u64::try_from(fired.len()).unwrap();
                assert_eq!(
                    direct_delta,
                    fired_count - 1,
                    "{path}: every body INSERT after capture must take the direct kernel path"
                );
                assert_eq!(
                    skipped_delta,
                    fired_count - 1,
                    "{path}: every body UPDATE after capture must skip redundant active-txn memdb reload"
                );

                // Post-trigger SELECTs (including count(*) and LIKE which consult
                // MemDatabase fast paths when hydrated) must see all rows written
                // while active-txn memdb reloads were skipped.
                let distinct_keys = {
                    let mut seen = std::collections::BTreeSet::new();
                    for &n in &fired {
                        seen.insert(n % 11);
                    }
                    i64::try_from(seen.len()).unwrap()
                };
                assert_eq!(ints(&conn, "SELECT count(*) FROM lg").await, vec![distinct_keys]);
                assert_eq!(
                    ints(&conn, "SELECT count(*) FROM lg WHERE tag LIKE 'h%'").await,
                    vec![
                        i64::try_from(
                            (1..=40)
                                .filter(|n| n % 7 != 3)
                                .fold(std::collections::BTreeMap::new(), |mut m, n| {
                                    m.entry(n % 11).or_insert(n > 10);
                                    m
                                })
                                .values()
                                .filter(|&&hi| hi)
                                .count()
                        )
                        .unwrap()
                    ]
                );
                // AUTOINCREMENT sqlite_sequence advances on every attempted
                // INSERT OR IGNORE firing (34 fired rows -> seq=34, max(id)=18),
                // matching live stock SQLite 3.54.1.
                assert_eq!(
                    ints(&conn, "SELECT seq FROM sqlite_sequence WHERE name = 'lg'").await,
                    vec![i64::try_from(fired.len()).unwrap()],
                    "{path}: AUTOINCREMENT sqlite_sequence must match stock on direct body INSERT OR IGNORE"
                );
                assert_eq!(
                    ints(&conn, "SELECT max(id) FROM lg").await,
                    vec![18],
                    "{path}: AUTOINCREMENT max(id) must match stock"
                );
                assert_eq!(
                    ints(&conn, "SELECT c FROM u ORDER BY k").await,
                    vec![
                        i64::try_from(fired.iter().filter(|&&n| n % 2 == 0).count()).unwrap(),
                        i64::try_from(fired.iter().filter(|&&n| n % 2 == 1).count()).unwrap(),
                    ]
                );
                let integrity = conn.query("PRAGMA integrity_check").await.unwrap();
                assert_eq!(
                    integrity[0].values(),
                    &[SqliteValue::Text("ok".into())],
                    "{path}: integrity_check"
                );
            }
        });
    }
}

/// bd-fpr5g lever 5: which INSERT ... SELECT streams into a table with
/// triggers replay their rows through the compiled row program.
#[cfg(test)]
mod compiled_insert_replay_rows {
    use super::*;

    fn replayed_rows() -> u64 {
        COMPILED_INSERT_REPLAY_ROWS.with(std::cell::Cell::get)
    }

    fn direct_replayed_rows() -> u64 {
        COMPILED_INSERT_REPLAY_DIRECT_ROWS.with(std::cell::Cell::get)
    }

    async fn ints(conn: &Connection, sql: &str) -> Vec<i64> {
        conn.query(sql)
            .await
            .unwrap_or_else(|error| panic!("{sql}: {error}"))
            .iter()
            .flat_map(|row| row.values().to_vec())
            .map(|value| match value {
                SqliteValue::Integer(n) => n,
                other => panic!("{sql}: {other:?}"),
            })
            .collect()
    }

    const SETUP: &[&str] = &[
        "CREATE TABLE t(id INTEGER PRIMARY KEY, n INTEGER)",
        "CREATE TABLE lg(k, m)",
        "CREATE TRIGGER ti AFTER INSERT ON t WHEN NEW.n % 7 <> 3 BEGIN \
           INSERT INTO lg VALUES (NEW.id, NEW.n * 2); END",
        "CREATE TABLE src(i INTEGER PRIMARY KEY, n INTEGER)",
        "WITH RECURSIVE s(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM s WHERE i < 300) \
         INSERT INTO src SELECT i, i FROM s",
    ];

    /// Rows and log entries `t` and `lg` hold, as (count, sum) pairs.
    async fn totals(conn: &Connection) -> Vec<i64> {
        let mut out = ints(conn, "SELECT count(*), sum(n) FROM t").await;
        out.extend(ints(conn, "SELECT count(*), sum(m) FROM lg").await);
        out
    }

    /// The totals after `range` went into t (and fired the trigger).
    fn expected(range: impl Iterator<Item = i64> + Clone) -> Vec<i64> {
        let fired = range.clone().filter(|n| n % 7 != 3);
        let count = |it: &mut dyn Iterator<Item = i64>| i64::try_from(it.count()).unwrap();
        vec![
            count(&mut range.clone()),
            range.sum(),
            count(&mut fired.clone()),
            fired.map(|n| n * 2).sum(),
        ]
    }

    #[test]
    fn a_materialized_select_source_replays_through_the_compiled_row() {
        asupersync::test_utils::run_test(|| async {
            let dir = tempfile::tempdir().unwrap();
            let file = dir.path().join("replay.db");
            for path in [":memory:".to_owned(), file.to_string_lossy().into_owned()] {
                let conn = Connection::open(&path).await.unwrap();
                for sql in SETUP {
                    conn.execute(sql).await.unwrap();
                }
                // A projected expression keeps the streaming producer out: the
                // SELECT is materialized, then replayed.
                let before = replayed_rows();
                let direct_before = direct_replayed_rows();
                conn.execute("INSERT INTO t SELECT i, n + 0 FROM src WHERE i <= 200")
                    .await
                    .unwrap();
                assert_eq!(replayed_rows() - before, 200, "{path}: materialized SELECT");
                assert_eq!(
                    direct_replayed_rows() - direct_before,
                    200,
                    "{path}: direct after-insert materialized SELECT"
                );
                assert_eq!(totals(&conn).await, expected(1..=200), "{path}");

                // bd-fpr5g lever 6: bare columns of one table (or an equi-join)
                // into a triggered target pre-materialize all source tables in
                // `prepare_simple_join_select_rows` before emitting row 1, so
                // every row replays through the compiled row program.
                conn.execute("CREATE TABLE src2(i INTEGER PRIMARY KEY, n INTEGER)")
                    .await
                    .unwrap();
                conn.execute("INSERT INTO src2 SELECT i + 200, n + 200 FROM src WHERE i <= 50")
                    .await
                    .unwrap();
                let before = replayed_rows();
                let direct_before = direct_replayed_rows();
                conn.execute("INSERT INTO t SELECT i, n FROM src2").await.unwrap();
                assert_eq!(
                    replayed_rows() - before,
                    50,
                    "{path}: bare-column triggered SELECT"
                );
                assert_eq!(
                    direct_replayed_rows() - direct_before,
                    50,
                    "{path}: direct after-insert bare-column SELECT"
                );
                assert_eq!(totals(&conn).await, expected(1..=250), "{path}");

                // Equi-join bare-column SELECT into a triggered target also
                // materializes all source tables before row 1 and takes the
                // compiled row program.
                conn.execute("CREATE TABLE src3(i INTEGER PRIMARY KEY, n INTEGER)")
                    .await
                    .unwrap();
                conn.execute("INSERT INTO src3 SELECT i + 250, n + 250 FROM src WHERE i <= 25")
                    .await
                    .unwrap();
                let before = replayed_rows();
                let direct_before = direct_replayed_rows();
                conn.execute(
                    "INSERT INTO t SELECT a.i, b.n FROM src3 a JOIN src3 b ON a.i = b.i",
                )
                .await
                .unwrap();
                assert_eq!(
                    replayed_rows() - before,
                    25,
                    "{path}: equi-join triggered SELECT"
                );
                assert_eq!(
                    direct_replayed_rows() - direct_before,
                    25,
                    "{path}: direct after-insert equi-join SELECT"
                );
                assert_eq!(totals(&conn).await, expected(1..=275), "{path}");

                // NULL IPK auto-rowid and TEXT/REAL IPK coercion still pass
                // exact assigned rowids to AFTER INSERT triggers via the direct path.
                let direct_before = direct_replayed_rows();
                conn.execute(
                    "INSERT INTO t(id, n) VALUES (NULL, 301), ('400', 302), (401.0, 303)",
                )
                .await
                .unwrap();
                assert_eq!(
                    direct_replayed_rows() - direct_before,
                    3,
                    "{path}: direct after-insert NULL/TEXT/REAL IPK"
                );
                assert_eq!(
                    ints(&conn, "SELECT k, m FROM lg WHERE k >= 276 ORDER BY k").await,
                    vec![276, 602, 400, 604, 401, 606],
                    "{path}: auto-rowid and coerced IPK trigger log"
                );

                // Negative admission still holds: OR FAIL keeps prepared replay,
                // and a BEFORE trigger declines direct_after_insert (while still
                // taking CompiledInsertReplay).
                conn.execute("CREATE TABLE src4(i INTEGER PRIMARY KEY, n INTEGER)")
                    .await
                    .unwrap();
                conn.execute("INSERT INTO src4 SELECT i + 500, n + 500 FROM src WHERE i <= 10")
                    .await
                    .unwrap();
                let before = replayed_rows();
                let direct_before = direct_replayed_rows();
                conn.execute("INSERT OR FAIL INTO t SELECT i, n FROM src4")
                    .await
                    .unwrap();
                assert_eq!(replayed_rows() - before, 0, "{path}: OR FAIL stays off compiled replay");
                assert_eq!(
                    direct_replayed_rows() - direct_before,
                    0,
                    "{path}: OR FAIL stays off direct plan"
                );

                conn.execute("CREATE TRIGGER tb BEFORE INSERT ON t BEGIN SELECT 1; END")
                    .await
                    .unwrap();
                let before = replayed_rows();
                let direct_before = direct_replayed_rows();
                conn.execute("INSERT INTO t SELECT i + 600, n + 600 FROM src WHERE i <= 5")
                    .await
                    .unwrap();
                assert_eq!(replayed_rows() - before, 5, "{path}: BEFORE trigger keeps compiled replay");
                assert_eq!(
                    direct_replayed_rows() - direct_before,
                    0,
                    "{path}: BEFORE trigger declines direct_after_insert"
                );
            }
        });
    }

    #[test]
    fn cte_insert_select_releases_consumed_ctes_before_trigger_replay() {
        asupersync::test_utils::run_test(|| async {
            let dir = tempfile::tempdir().unwrap();
            let file = dir.path().join("cte_release.db");
            for path in [":memory:".to_owned(), file.to_string_lossy().into_owned()] {
                let conn = Connection::open(&path).await.unwrap();
                for sql in SETUP {
                    conn.execute(sql).await.unwrap();
                }
                let hides_before = super::super::MATERIALIZED_VISIBILITY_HIDE_CALLS.with(Cell::get);
                let replay_before = replayed_rows();
                conn.execute(
                    "WITH RECURSIVE s(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM s WHERE i < 120) \
                     INSERT INTO t SELECT i, i FROM s",
                )
                .await
                .unwrap();
                let hides_delta =
                    super::super::MATERIALIZED_VISIBILITY_HIDE_CALLS.with(Cell::get) - hides_before;
                assert_eq!(
                    hides_delta, 0,
                    "{path}: consumed CTEs must be released before trigger replay (zero hide/rebuild churn)"
                );
                assert_eq!(replayed_rows() - replay_before, 120, "{path}: CTE replay rows");
                assert_eq!(totals(&conn).await, expected(1..=120), "{path}");

                // UPSERT and RETURNING still keep CTE bindings alive during replay.
                conn.execute(
                    "WITH c(v) AS (SELECT 999) \
                     INSERT INTO t SELECT 1, 1 FROM c WHERE true \
                     ON CONFLICT(id) DO UPDATE SET n = (SELECT v FROM c)",
                )
                .await
                .unwrap();
                assert_eq!(
                    ints(&conn, "SELECT n FROM t WHERE id = 1").await,
                    vec![999],
                    "{path}: UPSERT subquery still reads CTE"
                );
                let ret = conn
                    .query(
                        "WITH c(v) AS (SELECT 777) \
                         INSERT INTO t SELECT 500, 500 FROM c \
                         RETURNING id, (SELECT v FROM c)",
                    )
                    .await
                    .unwrap();
                assert_eq!(
                    ret.iter().map(|r| r.values().to_vec()).collect::<Vec<_>>(),
                    vec![vec![SqliteValue::Integer(500), SqliteValue::Integer(777)]],
                    "{path}: RETURNING subquery still reads CTE"
                );
            }
        });
    }

    #[test]
    fn temp_roots_keep_the_compiled_row_unless_the_target_is_temp() {
        asupersync::test_utils::run_test(|| async {
            let conn = Connection::open(":memory:").await.unwrap();
            for sql in SETUP {
                conn.execute(sql).await.unwrap();
            }
            // A TEMP table elsewhere and a CTE source (a materialized binding
            // while the statement runs): both are temp roots, and the
            // template's program opens neither.
            conn.execute("CREATE TEMP TABLE scratch(x)").await.unwrap();
            let before = replayed_rows();
            conn.execute(
                "WITH RECURSIVE s(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM s WHERE i < 120) \
                 INSERT INTO t SELECT i, i FROM s",
            )
            .await
            .unwrap();
            assert_eq!(replayed_rows() - before, 120, "CTE source with a TEMP table present");
            assert_eq!(totals(&conn).await, expected(1..=120));

            // A TEMP target keeps the prepared replay.
            conn.execute("CREATE TEMP TABLE tt(id INTEGER PRIMARY KEY, n INTEGER)")
                .await
                .unwrap();
            conn.execute(
                "CREATE TEMP TRIGGER tti AFTER INSERT ON tt BEGIN \
                   INSERT INTO lg VALUES (NEW.id, 0); END",
            )
            .await
            .unwrap();
            let before = replayed_rows();
            conn.execute("INSERT INTO tt SELECT i, n + 0 FROM src WHERE i <= 30")
                .await
                .unwrap();
            assert_eq!(replayed_rows() - before, 0, "TEMP target");
            assert_eq!(ints(&conn, "SELECT count(*), sum(n) FROM tt").await, vec![30, 465]);
            let mut want = expected(1..=120);
            want[2] += 30;
            assert_eq!(totals(&conn).await, want);
        });
    }
}
