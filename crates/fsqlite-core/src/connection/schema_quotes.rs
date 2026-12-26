//! Strings that schema text writes in double quotes (`CHECK (x <> "bad")`).
//!
//! SQLite reads a bare `"name"` that names no column as the string `'name'`
//! and stores the statement as written. The statement keeps that text here
//! too: executing it binds the strings in its syntax tree ([`DoubleQuotedNames`]),
//! and so does loading the schema.
//!
//! RENAME COLUMN and DROP COLUMN end the double meaning, as stock's
//! `renameFixQuotes` does: before the edit, every such string in the altered
//! database (and in TEMP) is stored in single quotes, so that no later column
//! can take its place.
#[allow(clippy::wildcard_imports)]
use super::*;

use fsqlite_ast::IndexedColumn;
use fsqlite_parser::{double_quoted_strings, with_single_quoted_strings};

/// The stored texts [`Connection::schema_quote_fix`] changes, by the object
/// that has them.
#[derive(Debug, Default)]
pub(super) struct SchemaQuoteFix {
    /// Tables of MAIN, by name.
    main_tables: Vec<(String, String)>,
    /// Indexes of MAIN, by name.
    main_indexes: Vec<(String, String)>,
    /// Tables and indexes of TEMP, by root page.
    temp: Vec<(i32, String)>,
    /// Views, by their place in the catalog.
    views: Vec<(usize, String)>,
    /// Triggers, by their place in the catalog.
    triggers: Vec<(usize, String)>,
}

/// `sql` with `strings`, which it writes in double quotes, in single quotes.
/// `None` when there are none.
fn requoted(sql: &str, strings: &[(Span, String)]) -> Option<String> {
    if strings.is_empty() {
        return None;
    }
    with_single_quoted_strings(sql, 0, sql.len(), strings)
}

/// A stored CREATE TABLE with the strings of its CHECK constraints and
/// generated columns in single quotes; `None` when it has them so already.
fn requoted_table_sql(sql: &str) -> Option<String> {
    if !sql.contains('"') {
        return None;
    }
    let Ok(Statement::CreateTable(create)) = Parser::parse_stored_schema_statement(sql) else {
        return None;
    };
    let CreateTableBody::Columns {
        columns,
        constraints,
    } = &create.body
    else {
        return None;
    };
    requoted(
        sql,
        &double_quoted_strings(sql, table_exprs(columns, constraints)),
    )
}

/// The CHECK constraints and generated-column expressions of a table.
fn table_exprs<'a>(
    columns: &'a [fsqlite_ast::ColumnDef],
    constraints: &'a [fsqlite_ast::TableConstraint],
) -> impl Iterator<Item = &'a Expr> {
    let of_columns = columns
        .iter()
        .flat_map(|column| &column.constraints)
        .filter_map(|constraint| match &constraint.kind {
            ColumnConstraintKind::Check(expr) | ColumnConstraintKind::Generated { expr, .. } => {
                Some(expr)
            }
            _ => None,
        });
    let of_table = constraints
        .iter()
        .filter_map(|constraint| match &constraint.kind {
            TableConstraintKind::Check(expr) => Some(expr),
            _ => None,
        });
    of_columns.chain(of_table)
}

/// Visits the expressions of `statement`, a schema statement or one that reads
/// or writes rows.
pub(super) fn walk_written_exprs(statement: &Statement, visit: &mut ExprWalkVisit<'_>) {
    let schema_exprs: Vec<Expr> = match statement {
        Statement::Explain { stmt, .. } => return walk_written_exprs(stmt, visit),
        Statement::CreateTable(create) => match &create.body {
            CreateTableBody::Columns {
                columns,
                constraints,
            } => table_exprs(columns, constraints).cloned().collect(),
            CreateTableBody::AsSelect(query) => {
                return walk_select_exprs_mut(&mut query.clone(), visit);
            }
        },
        Statement::CreateIndex(create) => create
            .columns
            .iter()
            .map(|indexed| &indexed.expr)
            .chain(&create.where_clause)
            .cloned()
            .collect(),
        Statement::AlterTable(alter) => match &alter.action {
            AlterTableAction::AddColumn(column) => table_exprs(std::slice::from_ref(column), &[])
                .cloned()
                .collect(),
            _ => return,
        },
        _ => return walk_statement_exprs_mut(&mut statement.clone(), visit),
    };
    for mut expr in schema_exprs {
        walk_expr_mut(&mut expr, UNPLACED_AGGREGATE_WALK_SITE, true, visit);
    }
}

/// The string a bound index key is, if it is nothing else (`ON t("nocol")`).
fn constant_key(indexed: &IndexedColumn) -> Option<&str> {
    let mut term = &indexed.expr;
    while let Expr::Collate { expr, .. } = term {
        term = expr;
    }
    match term {
        Expr::Literal(Literal::String(value), _) => Some(value),
        _ => None,
    }
}

/// The strings that name resolution has put in place of the names at `spans`.
fn note_string_at(expr: &Expr, spans: &[(u32, u32)], strings: &mut Vec<(Span, String)>) {
    if let Expr::Literal(Literal::String(value), span) = expr
        && spans.contains(&(span.start, span.end))
    {
        strings.push((*span, value.clone()));
    }
}

impl Connection {
    /// Whether the definition of a new table or index may have strings in
    /// double quotes. While `PRAGMA writable_schema` is on, the setting for
    /// other statements is enough, as in SQLite.
    pub(super) fn dqs_for_definitions(&self) -> bool {
        self.dqs_in_definitions.get()
            || (self.dqs_enabled.get() && self.pragma_state.borrow().writable_schema)
    }

    /// The double-quoted names that a new table or index with the text `sql`
    /// may use as strings.
    pub(super) fn double_quoted_names<'a>(&self, sql: &'a str) -> DoubleQuotedNames<'a> {
        if self.dqs_for_definitions() {
            DoubleQuotedNames::of_text(sql)
        } else {
            DoubleQuotedNames::default()
        }
    }

    /// Whether a view or a trigger has `name` as a bare name in double quotes.
    fn stored_body_quotes(&self, name: &str) -> bool {
        let has_name = |sql: &str, spans: &[(u32, u32)]| {
            spans.iter().any(|&(start, end)| {
                sql.get(start as usize..end as usize)
                    .and_then(|quoted| quoted.strip_prefix('"')?.strip_suffix('"'))
                    .is_some_and(|quoted| quoted.replace("\"\"", "\"") == name)
            })
        };
        self.views
            .borrow()
            .iter()
            .any(|view| has_name(&view.create_sql, &view.dqs_quoted_spans))
            || self.triggers.borrow().iter().any(|trigger| {
                has_name(&trigger.create_sql, &trigger.dqs_quoted_when_spans)
                    || trigger
                        .dqs_quoted_body_spans
                        .iter()
                        .any(|spans| has_name(&trigger.create_sql, spans))
            })
    }

    /// `error` as SQLite words it when double-quoted strings are switched off
    /// and `sql`, or the view or trigger it uses, has the missing column as a
    /// bare name in double quotes.
    pub(super) fn suggest_single_quotes(&self, sql: &str, error: FrankenError) -> FrankenError {
        if self.dqs_enabled.get() && self.dqs_in_definitions.get() {
            return error;
        }
        let (Some(name), Ok(statements)) = (
            Self::dqs_missing_column_name(&error),
            self.cached_parse_multi(sql),
        ) else {
            return error;
        };
        let mut written = false;
        let mut double_quoted = false;
        for statement in &statements {
            walk_written_exprs(statement, &mut |expr, _| {
                if let Expr::Column(column, span) = expr
                    && *column.column == *name
                {
                    written = true;
                    double_quoted |= column.table.is_none()
                        && sql.as_bytes().get(span.start as usize) == Some(&b'"');
                }
                !double_quoted
            });
        }
        if !written && !self.dqs_enabled.get() {
            double_quoted = self.stored_body_quotes(&name);
        }
        if double_quoted {
            FrankenError::function_error(format!(
                "no such column: \"{name}\" - should this be a string literal in single-quotes?"
            ))
        } else {
            error
        }
    }

    /// `statement` with its strings bound, if it is a CREATE TABLE whose text
    /// `sql` has double-quoted names. (A CREATE INDEX is bound against its
    /// table, a view or trigger each time it is used.)
    pub(super) fn bind_create_table_strings(
        &self,
        statement: &Statement,
        sql: &str,
    ) -> Option<Box<Statement>> {
        let Statement::CreateTable(create) = statement else {
            return None;
        };
        if !self.dqs_for_definitions() || !sql.contains('"') {
            return None;
        }
        let mut create = create.clone();
        self.double_quoted_names(sql).bind_table_strings(&mut create);
        Some(Box::new(Statement::CreateTable(create)))
    }

    /// The column ALTER TABLE ADD COLUMN adds, with its strings bound. `sql` is
    /// the ALTER's text, or empty. No setting forbids them here: SQLite only
    /// looks at the names when it loads the changed schema.
    pub(super) fn bind_added_column_strings(
        &self,
        column: &fsqlite_ast::ColumnDef,
        sql: &str,
        table_name: &str,
    ) -> fsqlite_ast::ColumnDef {
        let mut bound = column.clone();
        let schema = self.schema.borrow();
        if let Some(table) = schema
            .iter()
            .find(|table| table.name.eq_ignore_ascii_case(table_name))
        {
            DoubleQuotedNames::of_text(sql).bind_column_strings(
                &mut bound,
                |name| {
                    name.eq_ignore_ascii_case(&column.name) || table.column_index(name).is_some()
                },
                !table.without_rowid,
            );
        }
        bound
    }

    /// The stored CREATE INDEX of `index`, `None` for a table's own index.
    fn stored_index_sql(&self, index: &IndexSchema, in_temp: bool) -> Option<String> {
        if in_temp {
            self.temp_table_sql.borrow().get(&index.root_page).cloned()
        } else {
            self.original_ddl_sql
                .borrow()
                .get(&index.name.to_ascii_lowercase())
                .cloned()
        }
    }

    /// Reads the generated columns and indexes of the table at `root_page`
    /// again after ADD COLUMN `added`: a string of that name in their text
    /// (`y AS (x || "added")`) means the new column from now on, as it does
    /// once the schema is loaded again. `create_sql` is the table's new text.
    pub(super) fn reread_names_of_added_column(
        &self,
        root_page: i32,
        in_temp: bool,
        create_sql: &str,
        added: &str,
    ) -> Result<()> {
        let mut schema = self.schema.borrow_mut();
        let Some(table) = schema.iter_mut().find(|table| table.root_page == root_page) else {
            return Ok(());
        };
        let names_added = |sql: &str| {
            sql.contains('"')
                && Self::double_quoted_identifier_tokens(sql)
                    .iter()
                    .any(|(_, _, name)| name.eq_ignore_ascii_case(added))
        };
        if names_added(create_sql)
            && let Ok(Statement::CreateTable(create)) =
                Parser::parse_stored_schema_statement(create_sql)
            && let CreateTableBody::Columns { columns, .. } = &create.body
        {
            for (column, definition) in table.columns.iter_mut().zip(columns) {
                for constraint in &definition.constraints {
                    if let ColumnConstraintKind::Generated { expr, .. } = &constraint.kind {
                        column.generated_expr = Some(expr.to_string());
                    }
                }
            }
        }
        for position in 0..table.indexes.len() {
            let index = &table.indexes[position];
            let Some(sql) = self
                .stored_index_sql(index, in_temp)
                .filter(|sql| names_added(sql))
            else {
                continue;
            };
            let Ok(Statement::CreateIndex(mut create)) = parse_single_statement(&sql) else {
                continue;
            };
            let (name, root_page) = (index.name.clone(), index.root_page);
            let bound = bind_index_names(&mut create, DoubleQuotedNames::of_text(&sql), table)
                .and_then(|()| bind_explicit_index(&create, &name, &table.name, table))
                .map_err(create_index_bind_error_to_franken)?;
            table.indexes[position] = bound.into_index_schema(root_page);
        }
        Ok(())
    }

    /// What stock's `renameFixQuotes` changes before `action` (RENAME COLUMN or
    /// DROP COLUMN) edits the table `altered`: the stored text of every object
    /// in its database, and in TEMP, that has a string in double quotes.
    ///
    /// An index with a constant key (`ON t("nocol")`) has no such spelling: a
    /// key `'nocol'` is a column. It fails the ALTER, whichever table it is on.
    pub(super) fn schema_quote_fix(
        &self,
        altered: &str,
        alters_temp_table: bool,
        action: &AlterTableAction,
    ) -> Result<SchemaQuoteFix> {
        let mut fix = SchemaQuoteFix::default();
        let mut refused = None;
        {
            let schema = self.schema.borrow();
            let shadowed = self.shadowed_main_tables.borrow();
            let temp_names = self.temp_table_names.borrow();
            let visible = schema.iter().map(|table| {
                let in_temp = temp_names.contains(&table.name.to_ascii_lowercase());
                (table, in_temp)
            });
            for (table, in_temp) in visible.chain(shadowed.values().map(|table| (table, false))) {
                if alters_temp_table && !in_temp {
                    continue;
                }
                let is_altered =
                    in_temp == alters_temp_table && table.name.eq_ignore_ascii_case(altered);
                self.requote_table(table, in_temp, &mut fix);
                self.requote_indexes(table, in_temp, &mut fix, |index, key| {
                    // The rename edits its own table's indexes, and stumbles
                    // over the key there; the others only fail the check of
                    // the edited schema.
                    let context = match action {
                        AlterTableAction::DropColumn(_) => " after drop column",
                        _ if is_altered => "",
                        _ => " after rename",
                    };
                    if refused.is_none() || context.is_empty() {
                        refused = Some(FrankenError::FunctionError(format!(
                            "error in index {index}{context}: no such column: {key}"
                        )));
                    }
                });
            }
        }
        if let Some(error) = refused {
            return Err(error);
        }
        self.requote_views(alters_temp_table, &mut fix);
        self.requote_triggers(alters_temp_table, &mut fix);
        Ok(fix)
    }

    fn requote_table(&self, table: &TableSchema, in_temp: bool, fix: &mut SchemaQuoteFix) {
        if in_temp {
            let texts = self.temp_table_sql.borrow();
            if let Some(sql) = texts
                .get(&table.root_page)
                .and_then(|sql| requoted_table_sql(sql))
            {
                fix.temp.push((table.root_page, sql));
            }
        } else {
            let texts = self.original_ddl_sql.borrow();
            if let Some(sql) = texts
                .get(&table.name.to_ascii_lowercase())
                .and_then(|sql| requoted_table_sql(sql))
            {
                fix.main_tables.push((table.name.clone(), sql));
            }
        }
    }

    /// `refuse` hears of each index with a constant key, and of the key.
    fn requote_indexes(
        &self,
        table: &TableSchema,
        in_temp: bool,
        fix: &mut SchemaQuoteFix,
        mut refuse: impl FnMut(&str, &str),
    ) {
        for index in &table.indexes {
            let Some(sql) = self
                .stored_index_sql(index, in_temp)
                .filter(|sql| sql.contains('"'))
            else {
                continue;
            };
            let Ok(Statement::CreateIndex(mut create)) = parse_single_statement(&sql) else {
                continue;
            };
            if bind_index_names(&mut create, DoubleQuotedNames::of_text(&sql), table).is_err() {
                continue;
            }
            if let Some(key) = create.columns.iter().find_map(constant_key) {
                refuse(&index.name, key);
                continue;
            }
            let exprs = create
                .columns
                .iter()
                .map(|indexed| &indexed.expr)
                .chain(&create.where_clause);
            if let Some(sql) = requoted(&sql, &double_quoted_strings(&sql, exprs)) {
                if in_temp {
                    fix.temp.push((index.root_page, sql));
                } else {
                    fix.main_indexes.push((index.name.clone(), sql));
                }
            }
        }
    }

    fn requote_views(&self, temp_only: bool, fix: &mut SchemaQuoteFix) {
        let views = self.views.borrow().clone();
        for (position, view) in views.iter().enumerate() {
            if view.dqs_quoted_spans.is_empty() || (temp_only && !view.temporary) {
                continue;
            }
            let mut query = self
                .rewrite_bare_pragma_table_functions(&view.query)
                .into_owned();
            if !view.temporary {
                qualify_persistent_view_relations(&mut query);
            }
            self.resolve_view_query_dqs(&view.dqs_quoted_spans, &view.create_sql, &mut query, None);
            let mut strings = Vec::new();
            walk_select_exprs_mut(&mut query, &mut |expr, _| {
                note_string_at(expr, &view.dqs_quoted_spans, &mut strings);
                true
            });
            strings.sort_unstable_by_key(|(span, _)| span.start);
            if let Some(sql) = requoted(&view.create_sql, &strings) {
                fix.views.push((position, sql));
            }
        }
    }

    fn requote_triggers(&self, temp_only: bool, fix: &mut SchemaQuoteFix) {
        let triggers = self.triggers.borrow().clone();
        for (position, trigger) in triggers.iter().enumerate() {
            let quoted_nowhere = trigger.dqs_quoted_when_spans.is_empty()
                && trigger.dqs_quoted_body_spans.iter().all(Vec::is_empty);
            if quoted_nowhere || (temp_only && !trigger.temporary) {
                continue;
            }
            // The stored text need not be the statement's, whose spans the
            // trigger has until the schema is loaded again.
            let Some(stored) = self.trigger_with_stored_sql(trigger, trigger.create_sql.clone())
            else {
                continue;
            };
            let strings = self.with_fallback_function_registry(|| self.trigger_strings(&stored));
            if let Some(sql) = requoted(&trigger.create_sql, &strings) {
                fix.triggers.push((position, sql));
            }
        }
    }

    /// The strings `trigger` writes in double quotes, in text order: the
    /// recorded names that its WHEN and body do not resolve.
    fn trigger_strings(&self, trigger: &TriggerDef) -> Vec<(Span, String)> {
        let trigger = self.trigger_with_table_function_calls(trigger);
        let trigger = trigger.as_ref();
        let mut strings = Vec::new();
        let Some(frame) = self.trigger_compile_frame(trigger) else {
            return strings;
        };
        // Binding the frame puts NULLs and rowids in place of names, never a
        // string.
        if let Some(when) = &trigger.when_clause {
            let mut bound = when.clone();
            bind_trigger_columns_in_expr(&mut bound, &frame);
            self.resolve_trigger_when_dqs(trigger, &mut bound);
            walk_expr_mut(
                &mut bound,
                UNPLACED_AGGREGATE_WALK_SITE,
                true,
                &mut |expr, _| {
                    note_string_at(expr, &trigger.dqs_quoted_when_spans, &mut strings);
                    true
                },
            );
        }
        for (index, statement) in trigger.body.iter().enumerate() {
            let Some(spans) = trigger.dqs_quoted_body_spans.get(index) else {
                break;
            };
            let (mut bound, _) = bind_trigger_body_statement(statement, &frame, !trigger.temporary);
            self.resolve_trigger_statement_dqs_mode(trigger, index, &mut bound, false);
            walk_statement_exprs_mut(&mut bound, &mut |expr, _| {
                note_string_at(expr, spans, &mut strings);
                true
            });
        }
        strings.sort_unstable_by_key(|(span, _)| span.start);
        strings
    }

    /// `trigger` as a schema load reads it from the text `sql`.
    fn trigger_with_stored_sql(&self, trigger: &TriggerDef, sql: String) -> Option<TriggerDef> {
        let mut parsed = parse_single_statement(&sql).ok()?;
        self.freeze_stored_schema_values(&mut parsed);
        let Statement::CreateTrigger(stmt) = parsed else {
            return None;
        };
        let mut stored = TriggerDef::from_create_statement(&stmt, sql);
        stored.temporary = trigger.temporary;
        stored
            .bound_table_schema
            .clone_from(&trigger.bound_table_schema);
        if !trigger.temporary
            && let Some(owner) = self.attach_env.attached_as.as_deref()
        {
            stored.bind_attached_owner(owner).ok()?;
        }
        Some(stored)
    }

    /// Takes the texts of `fix` into the catalog. The rows of MAIN still have
    /// to be written ([`Self::store_schema_quote_fix`]).
    pub(super) fn apply_schema_quote_fix(&self, fix: &SchemaQuoteFix) {
        // A CHECK's text is what is stored now, in the user's eyes too.
        let show_stored_checks = |table: &mut TableSchema| {
            for check in &mut table.check_constraints {
                check.source = None;
            }
        };
        if !fix.main_tables.is_empty() || !fix.main_indexes.is_empty() {
            let mut texts = self.original_ddl_sql.borrow_mut();
            for (name, sql) in fix.main_tables.iter().chain(&fix.main_indexes) {
                texts.insert(name.to_ascii_lowercase(), sql.clone());
            }
        }
        if !fix.temp.is_empty() {
            let mut texts = self.temp_table_sql.borrow_mut();
            for (root_page, sql) in &fix.temp {
                texts.insert(*root_page, sql.clone());
            }
        }
        if !fix.main_tables.is_empty() || !fix.temp.is_empty() {
            let is_fixed = |table: &TableSchema, in_temp: bool| {
                if in_temp {
                    fix.temp.iter().any(|(root, _)| *root == table.root_page)
                } else {
                    fix.main_tables.iter().any(|(name, _)| *name == table.name)
                }
            };
            let temp_names = self.temp_table_names.borrow();
            for table in self.schema.borrow_mut().iter_mut() {
                if is_fixed(table, temp_names.contains(&table.name.to_ascii_lowercase())) {
                    show_stored_checks(table);
                }
            }
            if self
                .shadowed_main_tables
                .borrow()
                .values()
                .any(|table| is_fixed(table, false))
            {
                for table in self.shadowed_main_tables.borrow_mut().values_mut() {
                    if is_fixed(table, false) {
                        show_stored_checks(table);
                    }
                }
            }
        }
        if !fix.views.is_empty() {
            let mut views = self.views.borrow_mut();
            for (position, sql) in &fix.views {
                let view = &mut views[*position];
                view.query = self.parse_canonical_view_query(sql, &view.query);
                view.dqs_quoted_spans = collect_view_dqs_quoted_spans(&mut view.query, sql);
                view.create_sql = Arc::from(sql.as_str());
                if !view.temporary {
                    self.original_ddl_sql
                        .borrow_mut()
                        .insert(view.name.to_ascii_lowercase(), sql.clone());
                }
            }
        }
        if !fix.triggers.is_empty() {
            let mut triggers = self.triggers.borrow_mut();
            for (position, sql) in &fix.triggers {
                let trigger = &mut triggers[*position];
                if let Some(stored) = self.trigger_with_stored_sql(trigger, sql.clone()) {
                    *trigger = Arc::new(stored);
                }
            }
        }
    }

    /// Writes the MAIN rows of `fix` to `sqlite_master`. The ALTER writes the
    /// rows it edits itself after this, from the texts already in the catalog.
    pub(super) async fn store_schema_quote_fix(&self, fix: &SchemaQuoteFix) -> Result<()> {
        for (name, sql) in &fix.main_tables {
            self.update_sqlite_master_typed_sql("table", name, sql)
                .await?;
        }
        for (name, sql) in &fix.main_indexes {
            self.update_sqlite_master_typed_sql("index", name, sql)
                .await?;
        }
        for (position, sql) in &fix.views {
            let name = {
                let views = self.views.borrow();
                let view = &views[*position];
                (!view.temporary).then(|| view.name.clone())
            };
            if let Some(name) = name {
                self.update_sqlite_master_typed_sql("view", &name, sql)
                    .await?;
            }
        }
        for (position, sql) in &fix.triggers {
            let name = {
                let triggers = self.triggers.borrow();
                let trigger = &triggers[*position];
                (!trigger.temporary).then(|| trigger.name.clone())
            };
            if let Some(name) = name {
                self.update_sqlite_master_typed_sql("trigger", &name, sql)
                    .await?;
            }
        }
        Ok(())
    }
}
