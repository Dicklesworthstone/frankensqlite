//! bd-at0bx: bind `schema.table.column` references the way SQLite's
//! `lookupName` (resolve.c) does when the reference carries a database name.
//!
//! SQLite matches such a reference only against a FROM item (or DML target)
//! whose relation lives in that database and whose alias, or table name when
//! it has no alias, is `table`; it searches the innermost query first and
//! moves outward. A reference nothing matches is "no such column:
//! schema.table.column", and one that two items of a single query match is
//! "ambiguous column name". The resolvers downstream of this pass match a
//! qualifier by table name or alias alone, so same-named tables in `main`,
//! `temp` and attached databases could not be told apart: a
//! `temp.users.name` read `main.users`, and a qualifier naming the wrong
//! database was accepted.
//!
//! [`Connection::bind_schema_qualified_columns`] does SQLite's lookup before
//! any of them run. It rewrites each three-part reference to the two-part
//! form naming the item it matched; when another item visible at the
//! reference answers to the same name, the matched item gets a synthetic
//! alias (and every reference to it is rewritten to that alias) so the
//! two-part form cannot bind elsewhere. It also reports the unmatched and
//! ambiguous cases with stock's messages, including a two-part
//! `table.column` that matches same-named items from different databases.
//!
//! bd-4j8b4: the ON terms of an UPDATE's nested FROM (more than one item)
//! resolve without the UPDATE target, which the resolvers downstream let
//! answer. The binder refuses a reference only the target would answer and
//! qualifies an unqualified one with the FROM item that has it.

#[allow(clippy::wildcard_imports)]
use super::*;

mod schema_only_cte;

/// What a FROM item's relation is, as far as column binding needs it.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct QualifiedColumnRelation {
    /// Owning database, lowercased: `main`, `temp`, or an attached name.
    /// `None` for a subquery or a CTE, which no database qualifier names.
    database: Option<String>,
    /// The declared name of a table or view (`pTab->zName`), which a star
    /// expansion spells for an item without an alias (bd-r35it).
    name: Option<String>,
    /// Column names, or `None` when they are not known here (a virtual
    /// table's hidden columns, a view whose projection is not plain); every
    /// column is then taken to exist.
    columns: Option<Vec<String>>,
    /// Which of `rowid`, `_rowid_` and `oid` name the hidden rowid.
    rowid_names: Vec<&'static str>,
    /// Whether this relation exposes an explicit `true` or `false` column (bd-pud7p).
    ///
    /// Derived relations (subqueries, CTEs, views) never expose `true`/`false`
    /// because SQLite's `sqlite3ColumnsFromExprList` renames them to `columnN`.
    exposes_true: bool,
    exposes_false: bool,
}

impl QualifiedColumnRelation {
    fn table(database: &str, table: &TableSchema) -> Self {
        Self {
            database: Some(database.to_owned()),
            name: Some(table.name.clone()),
            columns: Some(table.columns.iter().map(|c| c.name.clone()).collect()),
            rowid_names: ["rowid", "_rowid_", "oid"]
                .into_iter()
                .filter(|name| !table.without_rowid && table.column_index(name).is_none())
                .collect(),
            exposes_true: table.column_index("true").is_some(),
            exposes_false: table.column_index("false").is_some(),
        }
    }

    fn vtab(database: &str, table: Option<&TableSchema>) -> Self {
        Self {
            database: Some(database.to_owned()),
            name: table.map(|table| table.name.clone()),
            columns: None,
            rowid_names: Vec::new(),
            exposes_true: table.is_some_and(|t| t.column_index("true").is_some()),
            exposes_false: table.is_some_and(|t| t.column_index("false").is_some()),
        }
    }

    fn opaque(database: &str, columns: Option<Vec<String>>) -> Self {
        Self {
            database: Some(database.to_owned()),
            name: None,
            columns,
            rowid_names: Vec::new(),
            exposes_true: false,
            exposes_false: false,
        }
    }

    /// `Some(found)` when the columns are known, `None` otherwise.
    fn has_column(&self, column: &str) -> Option<bool> {
        self.columns
            .as_ref()
            .map(|columns| columns.iter().any(|c| c.eq_ignore_ascii_case(column)))
    }

    fn has_rowid_name(&self, column: &str) -> bool {
        self.rowid_names
            .iter()
            .any(|name| name.eq_ignore_ascii_case(column))
    }

    fn exposes_true_or_false(&self, is_true: bool) -> bool {
        if is_true {
            self.exposes_true
        } else {
            self.exposes_false
        }
    }
}

/// Catalog facts the binder looks up.
trait QualifiedColumnCatalog {
    /// Lowercased name of the open database a qualifier names, if any.
    fn database_named(&self, schema: &str) -> Option<String>;

    /// The relation `[schema.]name` names. An unqualified name is searched
    /// in TEMP, then MAIN, then each attached database in attach order, as
    /// SQLite does. `None` when there is no such relation.
    fn relation(&self, schema: Option<&str>, name: &str) -> Option<QualifiedColumnRelation>;

    /// Column metadata for a table-valued function (eponymous virtual table in
    /// MAIN). Defaults to opaque when the catalog has no TVF registry.
    fn table_function_relation(&self, _name: &str) -> QualifiedColumnRelation {
        QualifiedColumnRelation::opaque("main", None)
    }

    /// Validate a function call's existence / arity so walk-order error
    /// precedence reports an earlier `no such function` ahead of a later
    /// three-part column error (bd-av6zk).
    fn validate_function_call(
        &self,
        _name: &str,
        _args: &FunctionArgs,
        _over: Option<&WindowSpec>,
    ) -> Result<()> {
        Ok(())
    }
}

fn builtin_schema_column_relation(database: &str) -> QualifiedColumnRelation {
    QualifiedColumnRelation {
        database: Some(database.to_owned()),
        name: None,
        columns: Some(
            sqlite_master_column_infos()
                .into_iter()
                .map(|column| column.name)
                .collect(),
        ),
        rowid_names: vec!["rowid", "_rowid_", "oid"],
        exposes_true: false,
        exposes_false: false,
    }
}

impl QualifiedColumnCatalog for Connection {
    fn database_named(&self, schema: &str) -> Option<String> {
        self.attached_schemas
            .borrow()
            .is_valid_schema(schema)
            .then(|| schema.to_ascii_lowercase())
    }

    fn relation(&self, schema: Option<&str>, name: &str) -> Option<QualifiedColumnRelation> {
        let Some(schema) = schema else {
            if canonical_sqlite_temp_schema_name(name).is_some() {
                return Some(builtin_schema_column_relation("temp"));
            }
            if canonical_sqlite_schema_name(name).is_some() {
                return Some(builtin_schema_column_relation("main"));
            }
            return self
                .local_column_relation(name, PragmaSchemaScope::Temp)
                .or_else(|| self.local_column_relation(name, PragmaSchemaScope::Main))
                .or_else(|| {
                    let attached: Vec<String> = self
                        .attached_schemas
                        .borrow()
                        .all_schemas()
                        .into_iter()
                        .filter(|schema| !is_builtin_schema(schema))
                        .map(str::to_owned)
                        .collect();
                    attached
                        .iter()
                        .find_map(|schema| self.attached_column_relation(schema, name))
                });
        };
        if schema.eq_ignore_ascii_case("main") {
            if canonical_sqlite_schema_name(name).is_some() {
                return Some(builtin_schema_column_relation("main"));
            }
            self.local_column_relation(name, PragmaSchemaScope::Main)
        } else if schema.eq_ignore_ascii_case("temp") {
            if canonical_sqlite_schema_name(name).is_some()
                || canonical_sqlite_temp_schema_name(name).is_some()
            {
                return Some(builtin_schema_column_relation("temp"));
            }
            self.local_column_relation(name, PragmaSchemaScope::Temp)
        } else {
            if self.database_named(schema).is_some()
                && canonical_sqlite_schema_name(name).is_some()
            {
                return Some(builtin_schema_column_relation(&schema.to_ascii_lowercase()));
            }
            self.attached_column_relation(schema, name)
        }
    }

    fn table_function_relation(&self, name: &str) -> QualifiedColumnRelation {
        let columns = self.table_function_result_column_names(name).map(|mut cols| {
            if name.len() >= 7 && name[..7].eq_ignore_ascii_case("pragma_") {
                for hidden in table_function_hidden_columns(name) {
                    if !cols.iter().any(|col| col.eq_ignore_ascii_case(hidden)) {
                        cols.push((*hidden).to_owned());
                    }
                }
            }
            cols
        });
        QualifiedColumnRelation {
            database: Some("main".to_owned()),
            name: None,
            columns,
            rowid_names: vec!["rowid", "_rowid_", "oid"],
            exposes_true: false,
            exposes_false: false,
        }
    }

    fn validate_function_call(
        &self,
        name: &str,
        args: &FunctionArgs,
        over: Option<&WindowSpec>,
    ) -> Result<()> {
        self.with_fallback_function_registry(|| {
            validate_function_call_resolution(name, args, over, Span::ZERO)
        })
    }
}

impl Connection {
    /// bd-at0bx: bind the statement's `schema.table.column` references as
    /// SQLite does (see the module docs). Returns the rewritten statement,
    /// `None` when there is nothing to rewrite, or stock's "no such column" /
    /// "ambiguous column name" error, unless a check stock makes before any
    /// name resolves fails first (`Connection::checks_before_name_resolution`).
    ///
    /// This is the shared pre-execution entry point for direct and prepared
    /// statements. After binding, schema-only SELECTs may also lower a
    /// transparent, single-use CTE to an ordinary derived-table read.
    pub(super) fn bind_schema_qualified_columns(
        &self,
        statement: &Statement,
    ) -> Result<Option<Statement>> {
        let bound = if statement_needs_binding(statement)
            || statement_shares_a_name_across_queries(statement)
        {
            match bind_schema_qualified_columns_with(self, statement) {
                Ok(bound) => bound,
                // bd-cdcli: what stock checks before it resolves any name
                // (a CREATE TABLE's name, an INSERT's column list, the
                // stars) comes ahead of the binder's own error.
                Err(error) => {
                    if self.checks_before_name_resolution(statement)? {
                        return Ok(None);
                    }
                    return Err(error);
                }
            }
        } else {
            None
        };
        // Bind the original WITH scope first: a CTE has no owning database,
        // and lowering must not make an invalid main.cte.column reference
        // resolve to a real table with that name.
        let lowered = self.lower_schema_only_projection_cte(bound.as_ref().unwrap_or(statement));
        Ok(lowered.or(bound))
    }

    /// A table or view of this connection's own MAIN or TEMP database.
    fn local_column_relation(
        &self,
        name: &str,
        scope: PragmaSchemaScope,
    ) -> Option<QualifiedColumnRelation> {
        let database = if matches!(scope, PragmaSchemaScope::Temp) {
            "temp"
        } else {
            "main"
        };
        if self.table_exists_for_scope(name, scope) {
            if self
                .vtab_instances
                .borrow()
                .keys()
                .any(|key| key.eq_ignore_ascii_case(name))
            {
                if matches!(scope, PragmaSchemaScope::Main)
                    && let Some(table) = self
                        .shadowed_main_tables
                        .borrow()
                        .get(&name.to_ascii_lowercase())
                {
                    return Some(QualifiedColumnRelation::vtab(database, Some(table)));
                }
                let schema = self.schema.borrow();
                let table = self.schema_index_of(name).and_then(|idx| schema.get(idx));
                return Some(QualifiedColumnRelation::vtab(database, table));
            }
            if matches!(scope, PragmaSchemaScope::Main)
                && let Some(table) = self
                    .shadowed_main_tables
                    .borrow()
                    .get(&name.to_ascii_lowercase())
            {
                return Some(QualifiedColumnRelation::table(database, table));
            }
            let index = self.schema_index_of(name)?;
            return self.schema.borrow().get(index).map(|table| {
                let mut relation = QualifiedColumnRelation::table(database, table);
                // bd-r35it: a CTE or subquery already materialized as a table
                // still belongs to no database and has no rowid, so that a
                // table sharing its alias is not taken for the same item.
                if self
                    .materialized_temp_root_pages
                    .borrow()
                    .contains(&table.root_page)
                {
                    relation.database = None;
                    relation.rowid_names.clear();
                }
                relation
            });
        }
        let index = self.view_index_for_scope(name, scope)?;
        let view = self.views.borrow().get(index)?.clone();
        // A view without a column list names its columns after resolving its
        // body: `main.w.id` reads `CREATE VIEW w AS SELECT rowid FROM t(id
        // INTEGER PRIMARY KEY)` (bd-g2cjb).
        let columns = if view.columns.is_empty() {
            let mut query = view.query.clone();
            if !view.temporary {
                qualify_persistent_view_relations(&mut query);
            }
            self.resolve_view_query_dqs(
                &view.dqs_quoted_spans,
                &view.create_sql,
                &mut query,
                None,
            );
            let _view_sql = self.enter_source_sql(Arc::clone(&view.create_sql));
            let resolved = Self::deduplicate_relation_column_names(
                self.resolved_select_result_column_names(&query, &[], &mut Vec::new())
                    .0,
            );
            (!resolved.is_empty()).then_some(resolved)
        } else {
            Some(view.columns.clone())
        };
        Some(QualifiedColumnRelation {
            name: Some(view.name.clone()),
            ..QualifiedColumnRelation::opaque(database, columns)
        })
    }

    /// A table or view of the attached database `schema`.
    fn attached_column_relation(
        &self,
        schema: &str,
        name: &str,
    ) -> Option<QualifiedColumnRelation> {
        let relation = self
            .with_attached_connection(schema, |conn| {
                Ok(conn.local_column_relation(name, PragmaSchemaScope::Main))
            })
            .ok()??;
        Some(QualifiedColumnRelation {
            database: Some(schema.to_ascii_lowercase()),
            ..relation
        })
    }
}

/// Bind against `catalog`; see [`Connection::bind_schema_qualified_columns`].
fn bind_schema_qualified_columns_with(
    catalog: &dyn QualifiedColumnCatalog,
    statement: &Statement,
) -> Result<Option<Statement>> {
    let mut bound = statement.clone();
    let mut binder = QualifiedColumnBinder::new(catalog);
    binder.statement(&mut bound);
    // SQLite resolves every table before any column, so a missing relation
    // is reported ("no such table") ahead of any column error: leave the
    // statement to the ordinary path, which reports it.
    if binder.unresolved_relation {
        return Ok(None);
    }
    if let Some(error) = binder.error.take() {
        return Err(error);
    }
    if binder.saw_later_binder_error
        && let Some(error) = binder.earlier_non_three_part_error.take()
    {
        return Err(error);
    }
    // bd-x4g7x: a `name.*` over several same-named items is rewritten one
    // star per item even when no three-part reference forces the aliases.
    let splits_table_star = binder
        .table_star_groups
        .iter()
        .any(|group| group.len() > 1);
    if binder.three_part_refs == 0
        && !splits_table_star
        && binder.true_false_rewrites == 0
        && binder.qualified_bare_refs == 0
        && binder.needs_alias.is_empty()
    {
        return Ok(None);
    }
    binder.assign_aliases();
    binder.begin_pass(BindPass::Rewrite);
    binder.statement(&mut bound);
    Ok(Some(bound))
}

/// One FROM item (or DML target) as `lookupName` sees it.
#[derive(Debug)]
struct BindingSource {
    /// Position in the statement's walk order; stable across passes.
    id: usize,
    /// The relation's own name (`pTab->zName`); `None` for a subquery.
    table: Option<String>,
    /// The alias written on the item.
    alias: Option<String>,
    relation: QualifiedColumnRelation,
    /// Columns the join that brought this item in coalesces with the items
    /// before it (`USING`, or a NATURAL join's common columns).
    coalesced: Vec<String>,
    /// The INSERT/UPDATE/DELETE target. The DML executors key the target by
    /// its table name, so it is never given a synthetic alias; the items that
    /// share its name are aliased instead.
    is_target: bool,
    /// Whether `relation.columns` are the columns a `*` expands. Not for a
    /// table-valued function, whose hidden argument columns it skips.
    star_columns: bool,
}

impl BindingSource {
    /// The name a qualifier must spell to address this item.
    fn addressed_as(&self) -> Option<&str> {
        self.alias.as_deref().or(self.table.as_deref())
    }

    /// `(name, database)` that seeds this item's synthetic alias.
    fn alias_seed(&self) -> (String, String) {
        (
            self.addressed_as().unwrap_or_default().to_owned(),
            self.relation.database.clone().unwrap_or_default(),
        )
    }

    fn coalesces(&self, column: &str) -> bool {
        self.coalesced
            .iter()
            .any(|name| name.eq_ignore_ascii_case(column))
    }
}

enum Lookup {
    Bound { scope: usize, id: usize },
    Ambiguous,
    Missing,
}

/// Where an unqualified column resolves when the walk reaches a scope whose
/// DML target is hidden (bd-4j8b4).
enum HiddenTargetLookup {
    /// Resolved before that scope, or the target would not answer anyway:
    /// the resolvers downstream agree with SQLite.
    Elsewhere,
    /// Only the hidden target would answer.
    OnlyTheTarget,
    /// One visible item answers, beside a target the resolvers downstream
    /// would also count.
    BesideTheTarget { scope: usize, id: usize },
}

enum TrueFalseLookup {
    /// Resolved to an unambiguous FROM/DML table column named `true` or `false`.
    Column,
    /// Resolved to an explicit `AS "true"` / `AS "false"` result-set alias.
    Alias {
        alias_expr: Box<Expr>,
        from_outer: bool,
    },
    /// Two or more uncoalesced sources in the same scope expose `true` / `false`.
    Ambiguous,
    /// No visible column or alias matched — keep as boolean literal `TRUE`/`FALSE`.
    Literal,
}

/// One lexical query scope: its FROM/DML sources plus optional `SELECT`
/// result-set aliases (SQLite's `NC_UEList`).
#[derive(Debug, Default)]
struct BindingScope {
    sources: Vec<BindingSource>,
    result_aliases: Vec<String>,
    true_alias: Option<Expr>,
    false_alias: Option<Expr>,
    aliases_visible: bool,
    /// A SELECT whose `*` / `name.*` this pass expands as selectExpander
    /// does (see [`star_expansion_ambiguity`]).
    expands_stars: bool,
    /// bd-4j8b4: the DML target answers no lookup. SQLite's parser wraps an
    /// UPDATE's FROM of more than one item (or a parenthesized join) in an
    /// SF_NestedFrom subquery, whose ON terms and table-function arguments
    /// resolve without the target.
    hides_target: bool,
}

impl BindingScope {
    fn from_sources(sources: Vec<BindingSource>) -> Self {
        Self {
            sources,
            result_aliases: Vec::new(),
            true_alias: None,
            false_alias: None,
            aliases_visible: false,
            expands_stars: false,
            hides_target: false,
        }
    }

    /// The items a lookup in this scope sees.
    fn visible_sources(&self) -> impl Iterator<Item = &BindingSource> {
        self.sources
            .iter()
            .filter(move |source| !(self.hides_target && source.is_target))
    }

    /// The DML target, while it is hidden.
    fn hidden_target(&self) -> Option<&BindingSource> {
        if self.hides_target {
            self.sources.iter().find(|source| source.is_target)
        } else {
            None
        }
    }

    /// Whether an unqualified `column` resolves in this scope: an item has
    /// it (or might: its columns are unknown), it names an item's rowid, or
    /// it is a visible result alias.
    fn answers_bare(&self, column: &str) -> bool {
        self.visible_sources().any(|source| {
            source.relation.has_column(column) != Some(false)
                || source.relation.has_rowid_name(column)
        }) || (self.aliases_visible && self.has_result_alias(column))
    }

    fn has_result_alias(&self, name: &str) -> bool {
        self.result_aliases
            .iter()
            .any(|alias| alias.eq_ignore_ascii_case(name))
    }

    fn alias_for(&self, is_true: bool) -> Option<&Expr> {
        if is_true {
            self.true_alias.as_ref()
        } else {
            self.false_alias.as_ref()
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum BindPass {
    /// Resolve every qualified reference and unquoted `TRUE`/`FALSE`, record
    /// errors, and find the items that need a synthetic alias. Does not modify
    /// the statement.
    Bind,
    /// Apply the synthetic aliases and rewrite the references.
    Rewrite,
}

struct QualifiedColumnBinder<'a> {
    catalog: &'a dyn QualifiedColumnCatalog,
    pass: BindPass,
    /// Enclosing query scopes, outermost first.
    scopes: Vec<BindingScope>,
    /// The CTEs in scope, per WITH clause: name as declared and the columns
    /// it exposes when they are known (see [`cte_known_columns`]).
    ctes: Vec<Vec<(String, Option<Vec<String>>)>>,
    next_id: usize,
    three_part_refs: usize,
    true_false_rewrites: usize,
    /// Unqualified references the rewrite qualifies with the one visible
    /// item that has them, beside a hidden DML target (bd-4j8b4).
    qualified_bare_refs: usize,
    unresolved_relation: bool,
    error: Option<FrankenError>,
    /// First bare-column, two-part-missing, function, or unknown SET column
    /// error seen before any binder error (bd-av6zk). Surfaced only when a
    /// later binder error (a three-part reference, an ambiguous qualifier or
    /// star expansion) would otherwise preempt it out of walk order.
    earlier_non_three_part_error: Option<FrankenError>,
    saw_later_binder_error: bool,
    /// Items that get a synthetic alias: id -> (name, database).
    needs_alias: BTreeMap<usize, (String, String)>,
    /// For each `name.*`, the non-target items of its query addressed as
    /// `name`: id -> (name, database).
    table_star_groups: Vec<Vec<(usize, (String, String))>>,
    aliases: HashMap<usize, String>,
    /// Lowercased names the statement already uses as a table name, alias,
    /// CTE name or column qualifier.
    taken_names: HashSet<String>,
    /// The DML scope while its RETURNING clause is walked.
    returning_scope: Option<usize>,
    /// True while walking a `WHERE` clause (so aliased aggregate/window
    /// expressions stay spelled as bare aliases for exact error reporting).
    in_where_clause: bool,
    /// True while walking an `ON CONFLICT DO UPDATE` clause where `excluded.*`
    /// is visible.
    in_upsert_update: bool,
}

impl<'a> QualifiedColumnBinder<'a> {
    fn new(catalog: &'a dyn QualifiedColumnCatalog) -> Self {
        Self {
            catalog,
            pass: BindPass::Bind,
            scopes: Vec::new(),
            ctes: Vec::new(),
            next_id: 0,
            three_part_refs: 0,
            true_false_rewrites: 0,
            qualified_bare_refs: 0,
            unresolved_relation: false,
            error: None,
            earlier_non_three_part_error: None,
            saw_later_binder_error: false,
            needs_alias: BTreeMap::new(),
            table_star_groups: Vec::new(),
            aliases: HashMap::new(),
            taken_names: HashSet::new(),
            returning_scope: None,
            in_where_clause: false,
            in_upsert_update: false,
        }
    }

    fn begin_pass(&mut self, pass: BindPass) {
        self.pass = pass;
        self.scopes.clear();
        self.ctes.clear();
        self.next_id = 0;
        self.returning_scope = None;
        self.in_where_clause = false;
        self.in_upsert_update = false;
    }

    fn fail(&mut self, error: FrankenError) {
        if self.error.is_none() {
            self.error = Some(error);
        }
    }

    /// A binder error at this point of the walk, which follows SQLite's
    /// resolution order: an error noted earlier in the walk is the one
    /// stock reports.
    fn fail_in_walk_order(&mut self, error: FrankenError) {
        if self.earlier_non_three_part_error.is_some() {
            self.saw_later_binder_error = true;
            return;
        }
        self.fail(error);
    }

    fn note_non_three_part_error(&mut self, error: FrankenError) {
        if self.error.is_none() && self.earlier_non_three_part_error.is_none() {
            self.earlier_non_three_part_error = Some(error);
        }
    }

    fn take_name(&mut self, name: &str) {
        if self.pass == BindPass::Bind {
            self.taken_names.insert(name.to_ascii_lowercase());
        }
    }

    /// Give each item in `needs_alias` a name nothing in the statement uses.
    /// A `name.*` covering an aliased item, or more than one item (bd-x4g7x:
    /// `users.*` over `main.users JOIN temp.users` expands both, as SQLite's
    /// `selectExpander` does), is spelled one star per item, so every item it
    /// covers is aliased and each star addresses its own.
    fn assign_aliases(&mut self) {
        for group in std::mem::take(&mut self.table_star_groups) {
            if group.len() > 1
                || group
                    .iter()
                    .any(|(id, _)| self.needs_alias.contains_key(id))
            {
                for (id, seed) in group {
                    self.needs_alias.entry(id).or_insert(seed);
                }
            }
        }
        for (id, (name, database)) in std::mem::take(&mut self.needs_alias) {
            let base = format!("{name}@{database}");
            let mut alias = base.clone();
            let mut suffix = 1_usize;
            while !self.taken_names.insert(alias.to_ascii_lowercase()) {
                suffix += 1;
                alias = format!("{base}#{suffix}");
            }
            self.aliases.insert(id, alias);
        }
    }

    fn statement(&mut self, statement: &mut Statement) {
        match statement {
            Statement::Select(select) => self.select(select),
            Statement::Insert(insert) => self.insert(insert),
            Statement::Update(update) => self.update(update),
            Statement::Delete(delete) => self.delete(delete),
            Statement::CreateTable(create) => {
                if let CreateTableBody::AsSelect(select) = &mut create.body {
                    self.select(select);
                }
            }
            Statement::Explain { stmt, .. } => self.statement(stmt),
            _ => {}
        }
    }

    fn with_clause(&mut self, with: Option<&mut fsqlite_ast::WithClause>) -> bool {
        let Some(with) = with else {
            return false;
        };
        let ctes: Vec<(String, Option<Vec<String>>)> = with
            .ctes
            .iter()
            .map(|cte| (cte.name.clone(), cte_known_columns(cte)))
            .collect();
        for (name, _) in &ctes {
            self.take_name(name);
        }
        self.ctes.push(ctes);
        for cte in &mut with.ctes {
            self.select(&mut cte.query);
        }
        true
    }

    /// The relation a CTE in scope named `name` binds as, the innermost WITH
    /// first; `None` when no CTE has the name. A CTE belongs to no database.
    fn cte_relation(&self, name: &str) -> Option<QualifiedColumnRelation> {
        self.ctes
            .iter()
            .rev()
            .flatten()
            .find(|(cte, _)| cte.eq_ignore_ascii_case(name))
            .map(|(cte, columns)| QualifiedColumnRelation {
                // The WITH clause's spelling, which a star expansion uses.
                name: Some(cte.clone()),
                columns: columns.clone(),
                ..QualifiedColumnRelation::default()
            })
    }

    fn select(&mut self, select: &mut SelectStatement) {
        let pushed_ctes = self.with_clause(select.with.as_mut());
        if select.body.compounds.is_empty() {
            self.core(
                &mut select.body.select,
                Some(&mut select.order_by),
                select.limit.as_mut(),
                None,
            );
        } else {
            // A compound's ORDER BY terms are matched against result columns
            // (see `compound_order_terms`); `settled` marks the terms that
            // need no binding or are already matched.
            let mut settled: Vec<bool> = select
                .order_by
                .iter_mut()
                .map(|term| {
                    compound_order_column(&mut term.expr).is_none()
                        && bare_true_false_under_collate(&mut term.expr).is_none()
                })
                .collect();
            // SQLite's `resolveCompoundOrderBy` matches bare ORDER BY names
            // against the leftmost SELECT's explicit AS aliases before probing
            // individual arms (`resolveAsName`).
            if let SelectCore::Select { columns, .. } = &select.body.select {
                for (term, is_settled) in select.order_by.iter_mut().zip(settled.iter_mut()) {
                    if *is_settled {
                        continue;
                    }
                    let Some((leaf, is_true, span)) =
                        bare_true_false_under_collate(&mut term.expr)
                    else {
                        continue;
                    };
                    let col_name = if is_true { "true" } else { "false" };
                    let matches_leftmost_alias = columns.iter().any(|col| {
                        matches!(
                            col,
                            ResultColumn::Expr { alias: Some(alias), .. }
                                if alias.eq_ignore_ascii_case(col_name)
                        )
                    });
                    if matches_leftmost_alias {
                        *is_settled = true;
                        match self.pass {
                            BindPass::Bind => self.true_false_rewrites += 1,
                            BindPass::Rewrite => {
                                *leaf = Expr::Column(ColumnRef::bare(col_name), span);
                            }
                        }
                    }
                }
            }
            self.core(
                &mut select.body.select,
                None,
                None,
                Some((select.order_by.as_mut_slice(), settled.as_mut_slice())),
            );
            for (_, core) in &mut select.body.compounds {
                self.core(
                    core,
                    None,
                    None,
                    Some((select.order_by.as_mut_slice(), settled.as_mut_slice())),
                );
            }
            if let Some(limit) = select.limit.as_mut() {
                self.limit(limit);
            }
        }
        if pushed_ctes {
            self.ctes.pop();
        }
    }

    fn core(
        &mut self,
        core: &mut SelectCore,
        order_by: Option<&mut Vec<OrderingTerm>>,
        limit: Option<&mut LimitClause>,
        compound_order_by: Option<(&mut [OrderingTerm], &mut [bool])>,
    ) {
        let mut scope = BindingScope::default();
        let mut group_by_terms: &mut [Expr] = &mut [];
        match core {
            SelectCore::Values(rows) => {
                self.scopes.push(scope);
                for row in rows.iter_mut() {
                    for expr in row {
                        self.expr(expr);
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
                // FROM subqueries see only the enclosing queries, so they are
                // walked while this query's items are still being collected.
                if let Some(from) = from.as_mut() {
                    scope.expands_stars = from_star_expansion_is_modelled(from);
                    self.register_from(from, &mut scope.sources);
                }
                self.scopes.push(scope);
                // Before the result columns are rewritten, so both passes
                // compare the terms with the columns as written.
                if let Some((terms, settled)) = compound_order_by {
                    self.compound_order_terms(terms, settled, columns);
                }
                // Walk the SELECT projection list FIRST with `aliases_visible = false`
                // (mirroring SQLite's `resolveSelectStep`: result columns cannot
                // reference sibling `AS` aliases, and their resolved expressions
                // then seed `NC_UEList` for WHERE / GROUP BY / HAVING / ORDER BY).
                self.result_columns(columns);
                let result_aliases = collect_result_aliases(columns);
                let (true_alias, false_alias) = collect_true_false_result_aliases(columns);
                if let Some(current) = self.scopes.last_mut() {
                    current.result_aliases = result_aliases;
                    current.true_alias = true_alias;
                    current.false_alias = false_alias;
                }
                for window in windows {
                    self.window_spec(&mut window.spec);
                }
                if let Some(current) = self.scopes.last_mut() {
                    current.aliases_visible = true;
                }
                // bd-r35it: resolveSelectStep resolves HAVING, then WHERE (at
                // whose end sqlite3ProcessJoin put every ON term), then ORDER
                // BY, then GROUP BY. The walk keeps that order, so the first
                // error it meets is the one stock reports.
                if let Some(expr) = having {
                    self.expr(expr);
                }
                if let Some(expr) = where_clause {
                    let prev_where = self.in_where_clause;
                    self.in_where_clause = true;
                    self.expr(expr);
                    self.in_where_clause = prev_where;
                }
                if let Some(from) = from.as_mut() {
                    self.join_exprs(from);
                }
                group_by_terms = group_by.as_mut_slice();
            }
        }
        for term in order_by.into_iter().flatten() {
            // SQLite's `resolveOrderGroupBy` (`zType[0] != 'G'`) resolves a
            // bare (or COLLATE-wrapped) ORDER BY identifier against `AS`
            // aliases before FROM columns (`resolveAsName`).
            if let Some((leaf, is_true, span)) = bare_true_false_under_collate(&mut term.expr)
                && self
                    .scopes
                    .last()
                    .and_then(|current| current.alias_for(is_true))
                    .is_some()
            {
                let col_name = if is_true { "true" } else { "false" };
                match self.pass {
                    BindPass::Bind => self.true_false_rewrites += 1,
                    BindPass::Rewrite => {
                        *leaf = Expr::Column(ColumnRef::bare(col_name), span);
                    }
                }
                continue;
            }
            self.expr(&mut term.expr);
        }
        for expr in group_by_terms {
            self.expr(expr);
        }
        if let Some(limit) = limit {
            self.limit(limit);
        }
        self.scopes.pop();
    }

    fn insert(&mut self, insert: &mut InsertStatement) {
        let pushed_ctes = self.with_clause(insert.with.as_mut());
        match &mut insert.source {
            InsertSource::Select(select) => self.select(select),
            InsertSource::Values(rows) => {
                self.scopes.push(BindingScope::default());
                for expr in rows.iter_mut().flatten() {
                    self.expr(expr);
                }
                self.scopes.pop();
            }
            InsertSource::DefaultValues => {}
        }
        let mut sources = Vec::new();
        self.register_named(&insert.table, &mut insert.alias, true, &mut sources);
        self.scopes.push(BindingScope::from_sources(sources));
        for upsert in &mut insert.upsert {
            if let Some(expr) = upsert
                .target
                .as_mut()
                .and_then(|target| target.where_clause.as_mut())
            {
                self.expr(expr);
            }
            if let UpsertAction::Update {
                assignments,
                where_clause,
            } = &mut upsert.action
            {
                let prev_upsert = self.in_upsert_update;
                self.in_upsert_update = true;
                for assignment in assignments {
                    self.expr(&mut assignment.value);
                }
                if let Some(expr) = where_clause {
                    self.expr(expr);
                }
                self.in_upsert_update = prev_upsert;
            }
        }
        self.returning(&mut insert.returning);
        self.scopes.pop();
        if pushed_ctes {
            self.ctes.pop();
        }
    }

    fn update(&mut self, update: &mut UpdateStatement) {
        let pushed_ctes = self.with_clause(update.with.as_mut());
        let mut sources = Vec::new();
        self.register_named(
            &update.table.name,
            &mut update.table.alias,
            true,
            &mut sources,
        );
        // bd-r35it: sqlite3Update looks up every SET column of an UPDATE ...
        // FROM before it resolves anything, and otherwise each one right
        // after resolving its value.
        let mut unknown_set_columns: Vec<Option<String>> = match (self.pass, sources.first()) {
            (BindPass::Bind, Some(target)) => update
                .assignments
                .iter()
                .map(|assignment| unknown_set_column(&target.relation, &assignment.target))
                .collect(),
            _ => Vec::new(),
        };
        let has_from = update.from.is_some();
        if has_from && let Some(name) = unknown_set_columns.iter_mut().find_map(Option::take) {
            self.note_non_three_part_error(FrankenError::NoSuchColumn { name });
        }
        if let Some(from) = update.from.as_mut() {
            self.register_from(from, &mut sources);
        }
        // bd-r35it: stock's parser wraps a FROM of more than one item as an
        // SF_NestedFrom `SELECT *`, which resolves before anything else in
        // the statement; its star expansion names each rowid table's rowid.
        let nested_star_error = update
            .from
            .as_ref()
            .filter(|from| !from.joins.is_empty() && from_star_expansion_is_modelled(from))
            .and_then(|_| {
                star_expansion_ambiguity(sources.get(1..).unwrap_or_default(), None, true)
            });
        self.scopes.push(BindingScope::from_sources(sources));
        if self.pass == BindPass::Bind
            && let Some(name) = nested_star_error
        {
            self.fail_in_walk_order(FrankenError::AmbiguousColumn { name });
        }
        if let Some(from) = update.from.as_mut() {
            // bd-4j8b4: that nested select's ON terms (and table-function
            // arguments) cannot see the target.
            let nested = update_from_is_nested(from);
            if let Some(scope) = self.scopes.last_mut() {
                scope.hides_target = nested;
            }
            self.join_exprs(from);
            if let Some(scope) = self.scopes.last_mut() {
                scope.hides_target = false;
            }
        }
        for (index, assignment) in update.assignments.iter_mut().enumerate() {
            self.expr(&mut assignment.value);
            if !has_from
                && let Some(name) = unknown_set_columns.get_mut(index).and_then(Option::take)
            {
                self.note_non_three_part_error(FrankenError::NoSuchColumn { name });
            }
        }
        if let Some(expr) = &mut update.where_clause {
            self.expr(expr);
        }
        self.returning(&mut update.returning);
        for term in &mut update.order_by {
            self.expr(&mut term.expr);
        }
        if let Some(limit) = &mut update.limit {
            self.limit(limit);
        }
        self.scopes.pop();
        if pushed_ctes {
            self.ctes.pop();
        }
    }

    fn delete(&mut self, delete: &mut DeleteStatement) {
        let pushed_ctes = self.with_clause(delete.with.as_mut());
        let mut sources = Vec::new();
        self.register_named(
            &delete.table.name,
            &mut delete.table.alias,
            true,
            &mut sources,
        );
        self.scopes.push(BindingScope::from_sources(sources));
        if let Some(expr) = &mut delete.where_clause {
            self.expr(expr);
        }
        self.returning(&mut delete.returning);
        for term in &mut delete.order_by {
            self.expr(&mut term.expr);
        }
        if let Some(limit) = &mut delete.limit {
            self.limit(limit);
        }
        self.scopes.pop();
        if pushed_ctes {
            self.ctes.pop();
        }
    }

    /// SQLite resolves a RETURNING clause through the trigger-table path of
    /// `lookupName`, which a database-qualified reference never takes: a
    /// three-part reference to the DML target (or its FROM items) is "no such
    /// column", even from a subquery of the clause.
    fn returning(&mut self, columns: &mut Vec<ResultColumn>) {
        self.returning_scope = self.scopes.len().checked_sub(1);
        self.result_columns(columns);
        self.returning_scope = None;
    }

    fn register_from(&mut self, from: &mut FromClause, scope: &mut Vec<BindingSource>) {
        self.register_source(&mut from.source, None, false, scope);
        for join in &mut from.joins {
            let JoinClause {
                join_type,
                table,
                constraint,
                ..
            } = join;
            self.register_source(table, constraint.as_ref(), join_type.natural, scope);
        }
    }

    fn register_source(
        &mut self,
        source: &mut TableOrSubquery,
        constraint: Option<&JoinConstraint>,
        natural: bool,
        scope: &mut Vec<BindingSource>,
    ) {
        let first_new = scope.len();
        match source {
            TableOrSubquery::Table { name, alias, .. } => {
                self.register_named(name, alias, false, scope);
            }
            TableOrSubquery::Subquery { query, alias } => {
                let id = self.next_id;
                self.next_id += 1;
                // bd-r35it: a FROM subquery exposes its column names, as a
                // CTE does; taken as written, before the walk rewrites it.
                let columns = select_output_names(query);
                self.select(query);
                let written_alias = self.apply_alias(id, alias);
                scope.push(BindingSource {
                    id,
                    table: None,
                    alias: written_alias,
                    relation: QualifiedColumnRelation {
                        columns,
                        ..QualifiedColumnRelation::default()
                    },
                    coalesced: Vec::new(),
                    is_target: false,
                    star_columns: true,
                });
            }
            TableOrSubquery::TableFunction { name, alias, .. } => {
                let id = self.next_id;
                self.next_id += 1;
                self.take_name(name);
                let written_alias = self.apply_alias(id, alias);
                // Table-valued functions are eponymous virtual tables of MAIN.
                let relation = self.catalog.table_function_relation(name);
                scope.push(BindingSource {
                    id,
                    table: Some(name.clone()),
                    alias: written_alias,
                    relation,
                    coalesced: Vec::new(),
                    is_target: false,
                    star_columns: false,
                });
            }
            TableOrSubquery::ParenJoin(inner) => self.register_from(inner, scope),
        }
        let coalesced: Vec<String> = match constraint {
            Some(JoinConstraint::Using(columns)) => columns.clone(),
            _ if natural => {
                let (before, new) = scope.split_at(first_new);
                new.iter()
                    .filter_map(|source| source.relation.columns.as_ref())
                    .flatten()
                    .filter(|column| {
                        before
                            .iter()
                            .any(|source| source.relation.has_column(column) == Some(true))
                    })
                    .cloned()
                    .collect()
            }
            _ => Vec::new(),
        };
        if !coalesced.is_empty() {
            for source in &mut scope[first_new..] {
                source.coalesced.clone_from(&coalesced);
            }
        }
    }

    /// Register a named relation: a FROM table, or the DML target.
    fn register_named(
        &mut self,
        name: &QualifiedName,
        alias: &mut Option<String>,
        is_target: bool,
        scope: &mut Vec<BindingSource>,
    ) {
        let id = self.next_id;
        self.next_id += 1;
        let cte = (!is_target && name.schema.is_none())
            .then(|| self.cte_relation(&name.name))
            .flatten();
        let relation = if let Some(cte) = cte {
            cte
        } else if let Some(relation) = self.catalog.relation(name.schema.as_deref(), &name.name) {
            relation
        } else {
            self.unresolved_relation = true;
            QualifiedColumnRelation::default()
        };
        self.take_name(&name.name);
        let written_alias = self.apply_alias(id, alias);
        scope.push(BindingSource {
            id,
            table: Some(name.name.clone()),
            alias: written_alias,
            relation,
            coalesced: Vec::new(),
            is_target,
            star_columns: true,
        });
    }

    /// Note the alias written on item `id` and, in the rewrite pass, replace
    /// it with the item's synthetic alias. Returns the written alias, which
    /// lookups keep using so both passes bind identically.
    fn apply_alias(&mut self, id: usize, alias: &mut Option<String>) -> Option<String> {
        let written = alias.clone();
        if let Some(name) = written.as_deref() {
            self.take_name(name);
        }
        if self.pass == BindPass::Rewrite
            && let Some(synthetic) = self.aliases.get(&id)
        {
            *alias = Some(synthetic.clone());
        }
        written
    }

    /// Walk a FROM clause's ON constraints and table-function arguments.
    ///
    /// In SQLite, non-outer (INNER/CROSS) JOIN ON predicates and table-function
    /// arguments see `NC_UEList` result aliases, whereas outer (LEFT/RIGHT/FULL)
    /// JOIN ON predicates do not.
    fn join_exprs(&mut self, from: &mut FromClause) {
        self.source_exprs(&mut from.source);
        for join in &mut from.joins {
            self.source_exprs(&mut join.table);
            if let Some(JoinConstraint::On(expr)) = &mut join.constraint {
                let is_outer = matches!(
                    join.join_type.kind,
                    JoinKind::Left | JoinKind::Right | JoinKind::Full
                );
                let prev = self.scopes.last().is_some_and(|s| s.aliases_visible);
                if let Some(current) = self.scopes.last_mut() {
                    current.aliases_visible = !is_outer;
                }
                self.expr(expr);
                if let Some(current) = self.scopes.last_mut() {
                    current.aliases_visible = prev;
                }
            }
        }
    }

    fn source_exprs(&mut self, source: &mut TableOrSubquery) {
        match source {
            TableOrSubquery::TableFunction { args, .. } => {
                let prev = self.scopes.last().is_some_and(|s| s.aliases_visible);
                if let Some(current) = self.scopes.last_mut() {
                    current.aliases_visible = true;
                }
                for expr in args {
                    self.expr(expr);
                }
                if let Some(current) = self.scopes.last_mut() {
                    current.aliases_visible = prev;
                }
            }
            TableOrSubquery::ParenJoin(inner) => self.join_exprs(inner),
            TableOrSubquery::Table { .. } | TableOrSubquery::Subquery { .. } => {}
        }
    }

    fn result_columns(&mut self, columns: &mut Vec<ResultColumn>) {
        for column in columns.iter_mut() {
            match column {
                ResultColumn::Expr { expr, .. } => self.expr(expr),
                ResultColumn::TableStar(name) => {
                    if self.pass == BindPass::Bind && name.schema.is_none() {
                        self.check_star_expansion(Some(&name.name));
                        self.take_name(&name.name);
                        let group = self
                            .scopes
                            .last()
                            .into_iter()
                            .flat_map(|scope| scope.sources.iter())
                            .filter(|source| {
                                !source.is_target
                                    && source.addressed_as().is_some_and(|addressed| {
                                        addressed.eq_ignore_ascii_case(&name.name)
                                    })
                            })
                            .map(|source| (source.id, source.alias_seed()))
                            .collect();
                        self.table_star_groups.push(group);
                    }
                }
                ResultColumn::Star => {
                    if self.pass == BindPass::Bind {
                        self.check_star_expansion(None);
                    }
                }
            }
        }
        if self.pass == BindPass::Rewrite && !self.aliases.is_empty() {
            self.retarget_table_stars(columns);
        }
    }

    /// bd-r35it: a `*` (or `name.*`, for `table`) of this SELECT, checked as
    /// selectExpander expands it (see [`star_expansion_ambiguity`]). The
    /// resolvers downstream expand a star item by item and never see the
    /// ambiguity.
    fn check_star_expansion(&mut self, table: Option<&str>) {
        let Some(scope) = self.scopes.last() else {
            return;
        };
        if !scope.expands_stars {
            return;
        }
        if let Some(name) = star_expansion_ambiguity(&scope.sources, table, false) {
            self.fail_in_walk_order(FrankenError::AmbiguousColumn { name });
        }
    }

    /// `name.*` expands every item of the query addressed as `name`; when
    /// one of them now carries a synthetic alias, spell one star per item.
    fn retarget_table_stars(&self, columns: &mut Vec<ResultColumn>) {
        let Some(scope) = self.scopes.last() else {
            return;
        };
        let matching = |name: &str| -> Vec<&BindingSource> {
            scope
                .sources
                .iter()
                .filter(|source| {
                    source
                        .addressed_as()
                        .is_some_and(|addressed| addressed.eq_ignore_ascii_case(name))
                })
                .collect()
        };
        let retargets = |column: &ResultColumn| {
            matches!(column, ResultColumn::TableStar(name)
                if name.schema.is_none()
                    && matching(&name.name)
                        .iter()
                        .any(|source| self.aliases.contains_key(&source.id)))
        };
        if !columns.iter().any(retargets) {
            return;
        }
        let mut rewritten = Vec::with_capacity(columns.len() + 1);
        for column in std::mem::take(columns) {
            if retargets(&column)
                && let ResultColumn::TableStar(name) = &column
            {
                rewritten.extend(matching(&name.name).into_iter().map(|source| {
                    ResultColumn::TableStar(QualifiedName::bare(self.final_name(source)))
                }));
            } else {
                rewritten.push(column);
            }
        }
        *columns = rewritten;
    }

    /// SQLite's `resolveCompoundOrderBy` for three-part terms: each arm of a
    /// compound, left to right, resolves a term against its own FROM items
    /// alone (no enclosing query) and compares it with its result columns.
    /// The first arm where the term binds to the item and column of one of
    /// its result columns (or that has a `*` / `name.*` column) settles it,
    /// and the term is rewritten as a reference in that arm would be, so it
    /// still matches the result column after that column's rewrite. A term
    /// no arm settles keeps its spelling and fails or matches downstream as
    /// before. Called with this arm's scope innermost and `columns` not yet
    /// rewritten.
    fn compound_order_terms(
        &mut self,
        terms: &mut [OrderingTerm],
        settled: &mut [bool],
        columns: &[ResultColumn],
    ) {
        let arm = self.scopes.len() - 1;
        for (term, settled) in terms.iter_mut().zip(settled.iter_mut()) {
            if *settled {
                continue;
            }
            if let Some((leaf, is_true, span)) = bare_true_false_under_collate(&mut term.expr) {
                let col_name = if is_true { "true" } else { "false" };
                let has_col_in_arm = matches!(
                    self.lookup_unqualified_true_false_in_scope(arm, is_true),
                    TrueFalseLookup::Column
                );
                let matches_result = has_col_in_arm
                    && columns.iter().any(|result| match result {
                        ResultColumn::Star | ResultColumn::TableStar(_) => true,
                        ResultColumn::Expr { expr, .. } => match strip_collate_ref(expr) {
                            Expr::Column(col, _) => col.column.eq_ignore_ascii_case(col_name),
                            Expr::Literal(Literal::True, _) if is_true => true,
                            Expr::Literal(Literal::False, _) if !is_true => true,
                            _ => false,
                        },
                    });
                if matches_result {
                    *settled = true;
                    match self.pass {
                        BindPass::Bind => self.true_false_rewrites += 1,
                        BindPass::Rewrite => {
                            *leaf = Expr::Column(ColumnRef::bare(col_name), span);
                        }
                    }
                }
                continue;
            }
            let Some(column) = compound_order_column(&mut term.expr) else {
                continue;
            };
            let (Some(database), Some(table)) = (column.schema.clone(), column.table.clone())
            else {
                continue;
            };
            let Lookup::Bound { id, .. } =
                self.lookup_from(arm, Some(&database), &table, &column.column)
            else {
                continue;
            };
            let matches_a_result_column = columns.iter().any(|result| match result {
                ResultColumn::Star | ResultColumn::TableStar(_) => true,
                ResultColumn::Expr { expr, .. } => {
                    let expr = match expr {
                        Expr::Collate { expr, .. } => expr.as_ref(),
                        other => other,
                    };
                    let Expr::Column(result, _) = expr else {
                        return false;
                    };
                    let Some(result_table) = result.table.as_deref() else {
                        return false;
                    };
                    if !result.column.eq_ignore_ascii_case(&column.column) {
                        return false;
                    }
                    let lookup = self.lookup_from(
                        arm,
                        result.schema.as_deref(),
                        result_table,
                        &result.column,
                    );
                    matches!(lookup, Lookup::Bound { id: result_id, .. } if result_id == id)
                }
            });
            if !matches_a_result_column {
                continue;
            }
            *settled = true;
            if self.pass == BindPass::Rewrite {
                let qualifier = self.final_name(self.source(arm, id));
                column.schema = None;
                column.table = Some(Arc::from(qualifier));
            }
        }
    }

    fn limit(&mut self, limit: &mut LimitClause) {
        // SQLite evaluates LIMIT/OFFSET with no table/outer columns in scope,
        // while subqueries nested inside LIMIT push their own fresh scopes.
        let saved_scopes = std::mem::take(&mut self.scopes);
        let saved_returning = self.returning_scope.take();
        self.expr(&mut limit.limit);
        if let Some(offset) = &mut limit.offset {
            self.expr(offset);
        }
        self.scopes = saved_scopes;
        self.returning_scope = saved_returning;
    }

    fn window_spec(&mut self, spec: &mut WindowSpec) {
        for expr in &mut spec.partition_by {
            self.expr(expr);
        }
        for term in &mut spec.order_by {
            self.expr(&mut term.expr);
        }
        if let Some(frame) = &mut spec.frame {
            for bound in std::iter::once(&mut frame.start).chain(frame.end.as_mut()) {
                if let FrameBound::Preceding(expr) | FrameBound::Following(expr) = bound {
                    self.expr(expr);
                }
            }
        }
    }

    #[allow(clippy::too_many_lines)]
    fn expr(&mut self, expr: &mut Expr) {
        match expr {
            Expr::Column(column, _) => self.column(column),
            Expr::BinaryOp { left, right, .. } => {
                self.expr(left);
                self.expr(right);
            }
            Expr::UnaryOp { expr, .. }
            | Expr::Cast { expr, .. }
            | Expr::Collate { expr, .. }
            | Expr::IsNull { expr, .. } => self.expr(expr),
            Expr::Between {
                expr, low, high, ..
            } => {
                self.expr(expr);
                self.expr(low);
                self.expr(high);
            }
            Expr::In { expr, set, .. } => {
                self.expr(expr);
                match set {
                    InSet::List(items) => {
                        for item in items {
                            self.expr(item);
                        }
                    }
                    InSet::Subquery(select) => self.select(select),
                    InSet::Table(_) => {}
                }
            }
            Expr::Like {
                expr,
                pattern,
                escape,
                ..
            } => {
                self.expr(expr);
                self.expr(pattern);
                if let Some(escape) = escape {
                    self.expr(escape);
                }
            }
            Expr::Case {
                operand,
                whens,
                else_expr,
                ..
            } => {
                if let Some(operand) = operand {
                    self.expr(operand);
                }
                for (when, then) in whens {
                    self.expr(when);
                    self.expr(then);
                }
                if let Some(else_expr) = else_expr {
                    self.expr(else_expr);
                }
            }
            Expr::Exists { subquery, .. } | Expr::Subquery(subquery, _) => self.select(subquery),
            Expr::FunctionCall {
                name,
                args,
                order_by,
                filter,
                over,
                ..
            } => {
                if let FunctionArgs::List(args) = args {
                    for arg in args {
                        self.expr(arg);
                    }
                }
                for term in order_by {
                    self.expr(&mut term.expr);
                }
                if let Some(filter) = filter {
                    self.expr(filter);
                }
                if let Some(over) = over {
                    self.window_spec(over);
                }
                if self.pass == BindPass::Bind
                    && let Err(error) =
                        self.catalog.validate_function_call(name, args, over.as_ref())
                {
                    self.note_non_three_part_error(error);
                }
            }
            Expr::JsonAccess { expr, path, .. } => {
                self.expr(expr);
                self.expr(path);
            }
            Expr::RowValue(items, _) => {
                for item in items {
                    self.expr(item);
                }
            }
            Expr::Literal(lit @ (Literal::True | Literal::False), span) => {
                let is_true = matches!(lit, Literal::True);
                let col_name = if is_true { "true" } else { "false" };
                let span = *span;
                match self.lookup_unqualified_true_false(is_true) {
                    TrueFalseLookup::Column => match self.pass {
                        BindPass::Bind => self.true_false_rewrites += 1,
                        BindPass::Rewrite => {
                            *expr = Expr::Column(ColumnRef::bare(col_name), span);
                        }
                    },
                    TrueFalseLookup::Alias {
                        alias_expr,
                        from_outer,
                    } => {
                        let replacement = if !from_outer
                            && self.in_where_clause
                            && expr_contains_function_call(&alias_expr)
                        {
                            // Preserve alias spelling in WHERE when the aliased
                            // expression could be an aggregate/window function so
                            // downstream diagnostics report "misuse of aliased ...".
                            Expr::Column(ColumnRef::bare(col_name), span)
                        } else {
                            *alias_expr
                        };
                        match self.pass {
                            BindPass::Bind => {
                                if replacement != *expr {
                                    self.true_false_rewrites += 1;
                                }
                            }
                            BindPass::Rewrite => {
                                *expr = replacement;
                            }
                        }
                    }
                    TrueFalseLookup::Ambiguous => {
                        if self.pass == BindPass::Bind {
                            self.fail(FrankenError::AmbiguousColumn {
                                name: col_name.to_owned(),
                            });
                        }
                    }
                    TrueFalseLookup::Literal => {}
                }
            }
            Expr::Raise { message, .. } => {
                if let Some(message) = message {
                    self.expr(message);
                }
            }
            Expr::Literal(..)
            | Expr::BoundOuterValue { .. }
            | Expr::Placeholder(..) => {}
        }
    }

    fn column(&mut self, column: &mut ColumnRef) {
        let Some(table) = column.table.clone() else {
            self.bare_column(column);
            return;
        };
        let Some(database) = column.schema.clone() else {
            self.two_part(column, &table);
            return;
        };
        let lookup = self.lookup(Some(&*database), &table, &column.column);
        match self.pass {
            BindPass::Bind => {
                self.three_part_refs += 1;
                let name = || format!("{database}.{table}.{}", column.column);
                match lookup {
                    Lookup::Bound { scope, id } => self.note_shared_name(scope, id),
                    Lookup::Ambiguous => {
                        self.fail_in_walk_order(FrankenError::AmbiguousColumn { name: name() });
                    }
                    Lookup::Missing => {
                        self.fail_in_walk_order(FrankenError::NoSuchColumn { name: name() });
                    }
                }
            }
            BindPass::Rewrite => {
                if let Lookup::Bound { scope, id } = lookup {
                    let qualifier = self.final_name(self.source(scope, id));
                    column.schema = None;
                    column.table = Some(Arc::from(qualifier));
                }
            }
        }
    }

    /// An unqualified column. bd-4j8b4: when the walk reaches a scope whose
    /// DML target is hidden, the resolvers downstream still let the target
    /// answer. A column only the target has is an error here, and a column
    /// one visible item has is qualified with that item, which the target
    /// would otherwise make ambiguous (or capture, from a subquery).
    fn bare_column(&mut self, column: &mut ColumnRef) {
        match self.lookup_past_hidden_target(&column.column) {
            HiddenTargetLookup::Elsewhere => {
                if self.pass == BindPass::Bind && !self.bare_column_is_known(&column.column) {
                    self.note_non_three_part_error(FrankenError::NoSuchColumn {
                        name: column.column.to_string(),
                    });
                }
            }
            HiddenTargetLookup::OnlyTheTarget => {
                if self.pass == BindPass::Bind {
                    self.fail_in_walk_order(FrankenError::NoSuchColumn {
                        name: column.column.to_string(),
                    });
                }
            }
            HiddenTargetLookup::BesideTheTarget { scope, id } => match self.pass {
                BindPass::Bind => {
                    self.qualified_bare_refs += 1;
                    if self.source(scope, id).addressed_as().is_some() {
                        self.note_shared_name(scope, id);
                    } else {
                        // An unaliased subquery: give it a name to qualify by.
                        self.needs_alias
                            .entry(id)
                            .or_insert_with(|| ("subquery".to_owned(), String::new()));
                    }
                }
                BindPass::Rewrite => {
                    let qualifier = self.final_name(self.source(scope, id));
                    column.table = Some(Arc::from(qualifier));
                }
            },
        }
    }

    fn bare_column_is_known(&self, column: &str) -> bool {
        self.scopes.iter().any(|scope| scope.answers_bare(column))
    }

    /// Where an unqualified `column` resolves, searching each query from the
    /// innermost outward, when the search reaches a scope whose DML target
    /// is hidden. Only the target being hidden makes this differ from what
    /// the resolvers downstream find.
    fn lookup_past_hidden_target(&self, column: &str) -> HiddenTargetLookup {
        if !self.scopes.iter().any(|scope| scope.hides_target) {
            return HiddenTargetLookup::Elsewhere;
        }
        for (scope_index, scope) in self.scopes.iter().enumerate().rev() {
            let Some(target) = scope.hidden_target() else {
                if scope.answers_bare(column) {
                    return HiddenTargetLookup::Elsewhere;
                }
                continue;
            };
            if target.relation.has_column(column) == Some(false)
                && !target.relation.has_rowid_name(column)
            {
                return HiddenTargetLookup::Elsewhere;
            }
            let mut definite = 0_usize;
            let mut found = None;
            for source in scope.visible_sources() {
                match source.relation.has_column(column) {
                    Some(true) => {
                        if definite > 0 && source.coalesces(column) {
                            continue;
                        }
                        definite += 1;
                        found.get_or_insert(source.id);
                    }
                    Some(false) => {}
                    // Columns unknown: whether it answers cannot be told.
                    None => return HiddenTargetLookup::Elsewhere,
                }
            }
            if definite == 0 {
                let mut rowids = scope
                    .visible_sources()
                    .filter(|source| source.relation.has_rowid_name(column));
                found = match (rowids.next(), rowids.next()) {
                    (None, _) => return HiddenTargetLookup::OnlyTheTarget,
                    (Some(only), None) => Some(only.id),
                    (Some(_), Some(_)) => None,
                };
            }
            return match found {
                Some(id) if definite <= 1 => HiddenTargetLookup::BesideTheTarget {
                    scope: scope_index,
                    id,
                },
                // Ambiguous among the visible items, as downstream says too.
                _ => HiddenTargetLookup::Elsewhere,
            };
        }
        HiddenTargetLookup::Elsewhere
    }

    /// Whether `table` addresses a DML target that is hidden (bd-4j8b4).
    fn qualifier_addresses_hidden_target(&self, table: &str) -> bool {
        self.scopes
            .iter()
            .filter_map(BindingScope::hidden_target)
            .any(|target| {
                target
                    .addressed_as()
                    .is_some_and(|name| name.eq_ignore_ascii_case(table))
            })
    }

    fn two_part(&mut self, column: &mut ColumnRef, table: &str) {
        let lookup = self.lookup(None, table, &column.column);
        match self.pass {
            BindPass::Bind => {
                self.take_name(table);
                match lookup {
                    // bd-r35it: an earlier error in the walk is stock's.
                    Lookup::Ambiguous => self.fail_in_walk_order(FrankenError::AmbiguousColumn {
                        name: format!("{table}.{}", column.column),
                    }),
                    // bd-cxe6r: the item lookupName chose may share its name
                    // with another item the reference sees: an inner item
                    // without the column (the reference moved outward), or a
                    // DML target beside a FROM item that has it. The other
                    // resolvers take the nearest item of the name, so the
                    // chosen one (or the capturing target's sharers) gets a
                    // synthetic alias and the reference follows it.
                    Lookup::Bound { scope, id } if self.nearest_item_misleads(scope, id, table) => {
                        self.note_shared_name(scope, id);
                    }
                    // bd-r35it: a rowid that only a later item of the name
                    // has (beside a view, a subquery or a WITHOUT ROWID
                    // table): the resolvers take the first item's.
                    Lookup::Bound { scope, id }
                        if is_rowid_alias(&column.column)
                            && self.an_earlier_item_answers_to(scope, id, table) =>
                    {
                        self.note_shared_name(scope, id);
                    }
                    Lookup::Bound { .. } => {}
                    Lookup::Missing => {
                        let name = format!("{table}.{}", column.column);
                        if self.qualifier_addresses_hidden_target(table) {
                            // bd-4j8b4: the resolvers downstream would bind
                            // the target.
                            self.fail_in_walk_order(FrankenError::NoSuchColumn { name });
                        } else if !(self.in_upsert_update && table.eq_ignore_ascii_case("excluded"))
                        {
                            self.note_non_three_part_error(FrankenError::NoSuchColumn { name });
                        }
                    }
                }
            }
            BindPass::Rewrite => {
                if let Lookup::Bound { id, .. } = lookup
                    && let Some(alias) = self.aliases.get(&id)
                {
                    column.table = Some(Arc::from(alias.as_str()));
                }
            }
        }
    }

    /// SQLite's `lookupName` for a qualified column: search each query from
    /// the innermost outward; in a query, count the items in `database` (when
    /// given) addressed as `table` that have `column`. An item joined with
    /// USING / NATURAL on `column` does not count again. When none has it, a
    /// rowid name binds the one item addressed as `table` with a visible
    /// rowid, and two such items are ambiguous.
    fn lookup(&self, database: Option<&str>, table: &str, column: &str) -> Lookup {
        self.lookup_from(0, database, table, column)
    }

    /// [`Self::lookup`] over the queries from `outermost` inward only.
    fn lookup_from(
        &self,
        outermost: usize,
        database: Option<&str>,
        table: &str,
        column: &str,
    ) -> Lookup {
        let database = match database {
            Some(qualifier) => match self.catalog.database_named(qualifier) {
                Some(database) => Some(database),
                None => return Lookup::Missing,
            },
            None => None,
        };
        for (scope_index, scope) in self.scopes.iter().enumerate().skip(outermost).rev() {
            if database.is_some() && self.returning_scope == Some(scope_index) {
                continue;
            }
            let mut definite = 0_usize;
            let mut found = None;
            let mut unknown = None;
            let mut addressed = Vec::new();
            for source in scope.visible_sources() {
                if let Some(database) = database.as_deref()
                    && source.relation.database.as_deref() != Some(database)
                {
                    continue;
                }
                if !source
                    .addressed_as()
                    .is_some_and(|name| name.eq_ignore_ascii_case(table))
                {
                    continue;
                }
                addressed.push(source);
                match source.relation.has_column(column) {
                    Some(true) => {
                        if definite > 0 && source.coalesces(column) {
                            continue;
                        }
                        definite += 1;
                        found.get_or_insert(source.id);
                    }
                    Some(false) => {}
                    None => {
                        unknown.get_or_insert(source.id);
                    }
                }
            }
            if definite > 1 {
                return Lookup::Ambiguous;
            }
            if let Some(id) = found.or(unknown) {
                return Lookup::Bound {
                    scope: scope_index,
                    id,
                };
            }
            // No item has the column: each one with a visible rowid is a
            // rowid candidate, and 3.54.1 calls two of them ambiguous where
            // older releases (cntTab == 1) found no column (bd-r35it).
            let mut rowids = addressed
                .iter()
                .filter(|source| source.relation.has_rowid_name(column));
            if let Some(first) = rowids.next() {
                if rowids.next().is_some() {
                    return Lookup::Ambiguous;
                }
                return Lookup::Bound {
                    scope: scope_index,
                    id: first.id,
                };
            }
        }
        Lookup::Missing
    }

    fn lookup_unqualified_true_false_in_scope(
        &self,
        scope_index: usize,
        is_true: bool,
    ) -> TrueFalseLookup {
        let Some(scope) = self.scopes.get(scope_index) else {
            return TrueFalseLookup::Literal;
        };
        let col_name = if is_true { "true" } else { "false" };
        let mut definite = 0_usize;
        for source in scope.visible_sources() {
            if source.relation.exposes_true_or_false(is_true) {
                if definite > 0 && source.coalesces(col_name) {
                    continue;
                }
                definite += 1;
            }
        }
        if definite > 1 {
            return TrueFalseLookup::Ambiguous;
        }
        if definite == 1 {
            return TrueFalseLookup::Column;
        }
        if scope.aliases_visible
            && let Some(alias_expr) = scope.alias_for(is_true)
        {
            let from_outer = scope_index + 1 < self.scopes.len();
            return TrueFalseLookup::Alias {
                alias_expr: Box::new(alias_expr.clone()),
                from_outer,
            };
        }
        TrueFalseLookup::Literal
    }

    fn lookup_unqualified_true_false(&self, is_true: bool) -> TrueFalseLookup {
        for scope_index in (0..self.scopes.len()).rev() {
            match self.lookup_unqualified_true_false_in_scope(scope_index, is_true) {
                TrueFalseLookup::Literal => {}
                found => return found,
            }
        }
        TrueFalseLookup::Literal
    }

    fn source(&self, scope: usize, id: usize) -> &BindingSource {
        self.scopes[scope]
            .sources
            .iter()
            .find(|source| source.id == id)
            .expect("a bound source belongs to the scope it was found in")
    }

    /// The qualifier that addresses `source` after the rewrite.
    fn final_name(&self, source: &BindingSource) -> String {
        self.aliases
            .get(&source.id)
            .cloned()
            .or_else(|| source.addressed_as().map(str::to_owned))
            .unwrap_or_default()
    }

    /// A three-part reference bound to `id` in scope `scope`. Its two-part
    /// form is only unambiguous when no other item visible at the reference
    /// (in that scope or any query nested between) answers to the same name;
    /// otherwise the item needs a synthetic alias.
    /// bd-cxe6r: whether a resolver that takes the nearest item addressed as
    /// `table` would miss the item `table.column` bound to (`scope`, `id`):
    /// an inner query has an item of the name (without the column), or the
    /// bound item is a FROM item beside a DML target of the name.
    fn nearest_item_misleads(&self, scope: usize, id: usize, table: &str) -> bool {
        let addressed = |source: &BindingSource| {
            source
                .addressed_as()
                .is_some_and(|name| name.eq_ignore_ascii_case(table))
        };
        let nearest = self
            .scopes
            .iter()
            .rposition(|s| s.sources.iter().any(addressed));
        if nearest != Some(scope) {
            return true;
        }
        let bound_is_target = self.source(scope, id).is_target;
        !bound_is_target
            && self.scopes[scope]
                .sources
                .iter()
                .any(|source| source.is_target && addressed(source))
    }

    /// Whether an item before item `id` of query `scope` answers to `table`.
    fn an_earlier_item_answers_to(&self, scope: usize, id: usize, table: &str) -> bool {
        self.scopes[scope]
            .sources
            .iter()
            .take_while(|source| source.id != id)
            .any(|source| {
                source
                    .addressed_as()
                    .is_some_and(|name| name.eq_ignore_ascii_case(table))
            })
    }

    fn note_shared_name(&mut self, scope: usize, id: usize) {
        let source = self.source(scope, id);
        let Some(name) = source.addressed_as() else {
            return;
        };
        let sharers: Vec<(usize, (String, String))> = self.scopes[scope..]
            .iter()
            .flat_map(|s| s.sources.iter())
            .filter(|other| {
                other.id != id
                    && other
                        .addressed_as()
                        .is_some_and(|other_name| other_name.eq_ignore_ascii_case(name))
            })
            .map(|other| (other.id, other.alias_seed()))
            .collect();
        if sharers.is_empty() {
            return;
        }
        if source.is_target {
            // Rename the items that would capture the reference instead.
            for (other, seed) in sharers {
                self.needs_alias.entry(other).or_insert(seed);
            }
        } else {
            let seed = source.alias_seed();
            self.needs_alias.entry(id).or_insert(seed);
        }
    }
}

/// The three-part column reference a compound's ORDER BY term is, under any
/// COLLATE (SQLite skips those before matching a term to a result column).
fn compound_order_column(expr: &mut Expr) -> Option<&mut ColumnRef> {
    match expr {
        Expr::Column(column, _) if column.schema.is_some() => Some(column),
        Expr::Collate { expr, .. } => compound_order_column(expr),
        _ => None,
    }
}

fn strip_collate_ref(mut expr: &Expr) -> &Expr {
    while let Expr::Collate { expr: inner, .. } = expr {
        expr = inner.as_ref();
    }
    expr
}

fn bare_true_false_under_collate(expr: &mut Expr) -> Option<(&mut Expr, bool, Span)> {
    match expr {
        Expr::Collate { expr: inner, .. } => bare_true_false_under_collate(inner),
        Expr::Literal(Literal::True, span) => {
            let span = *span;
            Some((expr, true, span))
        }
        Expr::Literal(Literal::False, span) => {
            let span = *span;
            Some((expr, false, span))
        }
        _ => None,
    }
}

fn collect_result_aliases(columns: &[ResultColumn]) -> Vec<String> {
    columns
        .iter()
        .filter_map(|column| match column {
            ResultColumn::Expr {
                alias: Some(alias), ..
            } => Some(alias.clone()),
            _ => None,
        })
        .collect()
}

fn collect_true_false_result_aliases(columns: &[ResultColumn]) -> (Option<Expr>, Option<Expr>) {
    let mut true_alias = None;
    let mut false_alias = None;
    for column in columns {
        let ResultColumn::Expr {
            expr,
            alias: Some(alias),
        } = column
        else {
            continue;
        };
        if true_alias.is_none() && alias.eq_ignore_ascii_case("true") {
            true_alias = Some(expr.clone());
        } else if false_alias.is_none() && alias.eq_ignore_ascii_case("false") {
            false_alias = Some(expr.clone());
        }
    }
    (true_alias, false_alias)
}

// ---------------------------------------------------------------------------
// Cheap syntactic gate. Binding can change a statement only when it has a
// three-part column reference (to rewrite or reject), or when one query's
// FROM items share a name and at least one of them is database-qualified (a
// two-part reference to that name is then ambiguous across databases). Every
// other statement skips the clone and the catalog lookups.
// ---------------------------------------------------------------------------

/// Whether `statement` has a three-part column reference, or a query whose
/// FROM items (with an UPDATE's target) share a name one of them qualifies.
/// bd-x5eqm: the columns a CTE exposes, when the binder can name them: its
/// column list, or else its first core's result names where each result is a
/// plain column or carries an alias. `None` (every column taken to exist)
/// otherwise. With the columns known, `c.x` over a CTE `c` and a table also
/// addressed as `c` that both have `x` is ambiguous, as in stock's
/// `lookupName`; a recursive arm's `FROM c, main.c` reached no other check.
fn cte_known_columns(cte: &fsqlite_ast::Cte) -> Option<Vec<String>> {
    if !cte.columns.is_empty() {
        return Some(cte.columns.clone());
    }
    select_output_names(&cte.query)
}

/// The column names a FROM subquery or a CTE without a column list exposes,
/// as sqlite3ColumnsFromExprList derives them from its first arm when the
/// star expansion reaches it, before its references resolve: an `AS` name;
/// a column reference's name as spelled, a rowid one included (under any
/// COLLATE); `columnN` for VALUES; duplicates renamed `name:N`. `None` when
/// this pass cannot know them: a `*` / `name.*` column, or an unnamed
/// expression (stock names it by its text).
fn select_output_names(select: &SelectStatement) -> Option<Vec<String>> {
    let names = match &select.body.select {
        SelectCore::Values(rows) => (1..=rows.first()?.len())
            .map(|index| format!("column{index}"))
            .collect(),
        SelectCore::Select { columns, .. } => columns
            .iter()
            .map(|column| match column {
                ResultColumn::Expr {
                    alias: Some(alias), ..
                } => Some(alias.clone()),
                ResultColumn::Expr { expr, alias: None } => match strip_collate_ref(expr) {
                    Expr::Column(column, _) => Some(column.column.to_string()),
                    _ => None,
                },
                ResultColumn::Star | ResultColumn::TableStar(_) => None,
            })
            .collect::<Option<Vec<_>>>()?,
    };
    Some(Connection::deduplicate_relation_column_names(names))
}

/// bd-r35it: the first column a SET `target` names that the UPDATE target
/// `relation` lacks, which sqlite3Update reports as "no such column: name".
/// A rowid name is left to the executors (a view or WITHOUT ROWID target
/// treats it differently), and so is every name when the target's columns
/// are not known here.
fn unknown_set_column(
    relation: &QualifiedColumnRelation,
    target: &fsqlite_ast::AssignmentTarget,
) -> Option<String> {
    let names = match target {
        fsqlite_ast::AssignmentTarget::Column(name) => std::slice::from_ref(name),
        fsqlite_ast::AssignmentTarget::ColumnList(names) => names.as_slice(),
    };
    names
        .iter()
        .find(|name| relation.has_column(name) == Some(false) && !is_rowid_alias(name))
        .cloned()
}

/// Whether [`star_expansion_ambiguity`] models selectExpander over `from`:
/// not across a parenthesized join, nor a RIGHT or FULL join (which keeps the
/// right-hand USING columns).
fn from_star_expansion_is_modelled(from: &FromClause) -> bool {
    !matches!(from.source, TableOrSubquery::ParenJoin(_))
        && from.joins.iter().all(|join| {
            !matches!(join.table, TableOrSubquery::ParenJoin(_))
                && !matches!(join.join_type.kind, JoinKind::Right | JoinKind::Full)
        })
}

/// bd-r35it: selectExpander spells each column a `*` expands, when the
/// query has more than one FROM item, as `db.table.column` (`*` for the
/// database of a subquery or CTE; `table` is the item's alias, else its
/// declared name), skipping the right-hand USING / NATURAL columns of a
/// plain `*`, and resolves it like any reference. A column that two items of
/// the same database and name have, not coalesced, is "ambiguous column
/// name: db.table.column". Returns the first such name in expansion order
/// over `sources` (FROM items only); `table` restricts the star to the items
/// addressed by that name (`name.*`), and `nested_from` adds each rowid
/// table's rowid alias after its columns, as the select-star stock wraps an
/// UPDATE's multi-item FROM in does. `None` when nothing is ambiguous, or
/// when an item that shares its database and name has columns this pass does
/// not know (a view or subquery it cannot name, a virtual table, a
/// table-valued function).
fn star_expansion_ambiguity(
    sources: &[BindingSource],
    table: Option<&str>,
    nested_from: bool,
) -> Option<String> {
    let same_item_name = |one: &BindingSource, other: &BindingSource| {
        one.relation.database == other.relation.database
            && one
                .addressed_as()
                .zip(other.addressed_as())
                .is_some_and(|(name, other_name)| name.eq_ignore_ascii_case(other_name))
    };
    let shares_its_name = |source: &BindingSource| {
        sources
            .iter()
            .any(|other| other.id != source.id && same_item_name(source, other))
    };
    if sources.iter().any(|source| {
        shares_its_name(source) && !(source.star_columns && source.relation.columns.is_some())
    }) {
        return None;
    }
    // lookupName for the expanded `db.table.column`: the items of that
    // database and name with the column (a later USING / NATURAL one does
    // not count again); with none, those with a visible rowid.
    let ambiguous = |source: &BindingSource, column: &str| {
        let mut definite = 0_usize;
        let mut rowids = 0_usize;
        for other in sources.iter().filter(|other| same_item_name(source, other)) {
            if other.relation.has_column(column) == Some(true) {
                if definite > 0 && other.coalesces(column) {
                    continue;
                }
                definite += 1;
            } else if other.relation.has_rowid_name(column) {
                rowids += 1;
            }
        }
        definite > 1 || (definite == 0 && rowids > 1)
    };
    for source in sources {
        let Some(addressed) = source.addressed_as() else {
            continue;
        };
        if table.is_some_and(|table| !addressed.eq_ignore_ascii_case(table))
            || !shares_its_name(source)
        {
            continue;
        }
        let spelled = |column: &str| {
            format!(
                "{}.{}.{column}",
                source.relation.database.as_deref().unwrap_or("*"),
                source
                    .alias
                    .as_deref()
                    .or(source.relation.name.as_deref())
                    .unwrap_or(addressed),
            )
        };
        // Only a plain `*` outside a nested FROM skips the USING columns.
        let skips_using = table.is_none() && !nested_from;
        let columns = source.relation.columns.as_deref().unwrap_or_default();
        if let Some(column) = columns
            .iter()
            .filter(|column| !(skips_using && source.coalesces(column)))
            .find(|column| ambiguous(source, column))
        {
            return Some(spelled(column));
        }
        if nested_from
            && !source.relation.rowid_names.is_empty()
            && let Some(rowid) = ["_ROWID_", "ROWID", "OID"]
                .into_iter()
                .find(|name| source.relation.has_column(name) != Some(true))
            && ambiguous(source, rowid)
        {
            return Some(spelled(rowid));
        }
    }
    None
}

/// bd-cxe6r: whether a query nested in `statement` has a FROM item addressed
/// by a name an item of an enclosing query also has. A qualified reference
/// there can bind to the enclosing item (lookupName moves outward when the
/// inner item lacks the column), which only the binder tells apart.
fn statement_shares_a_name_across_queries(statement: &Statement) -> bool {
    let mut enclosing = Vec::new();
    match statement {
        Statement::Select(select) => select_shares_a_name(select, &mut enclosing),
        Statement::Update(update) => {
            enclosing.push(
                update
                    .table
                    .alias
                    .as_deref()
                    .unwrap_or(&update.table.name.name)
                    .to_ascii_lowercase(),
            );
            if let Some(from) = &update.from {
                let mut names = Vec::new();
                collect_from_names(from, &mut names);
                enclosing.extend(names.iter().map(|name| name.to_ascii_lowercase()));
            }
            update
                .assignments
                .iter()
                .map(|assignment| &assignment.value)
                .chain(update.where_clause.iter())
                .any(|expr| expr_shares_a_name(expr, &mut enclosing))
        }
        Statement::Delete(delete) => {
            enclosing.push(
                delete
                    .table
                    .alias
                    .as_deref()
                    .unwrap_or(&delete.table.name.name)
                    .to_ascii_lowercase(),
            );
            delete
                .where_clause
                .as_ref()
                .is_some_and(|expr| expr_shares_a_name(expr, &mut enclosing))
        }
        _ => false,
    }
}

fn select_shares_a_name(select: &SelectStatement, enclosing: &mut Vec<String>) -> bool {
    enum ShareTask<'a> {
        Select(&'a SelectStatement, bool),
        Core(&'a SelectCore),
        FromSubqueries(&'a FromClause),
        Expr(&'a Expr),
        RestoreEnclosing(Vec<String>),
        TruncateEnclosing(usize),
    }

    let mut has_qualified_col = false;
    {
        // Fast iterative scan: `bd-cxe6r` only applies when some expression
        // actually carries a table-qualified column reference (`t.col`).
        enum QualItem<'a> {
            Select(&'a SelectStatement),
            Core(&'a SelectCore),
            From(&'a FromClause),
            Source(&'a TableOrSubquery),
            Window(&'a WindowSpec),
            Expr(&'a Expr),
        }
        let mut qstack = vec![QualItem::Select(select)];
        while let Some(item) = qstack.pop() {
            match item {
                QualItem::Select(sel) => {
                    if let Some(limit) = &sel.limit {
                        if let Some(offset) = &limit.offset {
                            qstack.push(QualItem::Expr(offset));
                        }
                        qstack.push(QualItem::Expr(&limit.limit));
                    }
                    for term in &sel.order_by {
                        qstack.push(QualItem::Expr(&term.expr));
                    }
                    for (_, core) in &sel.body.compounds {
                        qstack.push(QualItem::Core(core));
                    }
                    qstack.push(QualItem::Core(&sel.body.select));
                    if let Some(with) = &sel.with {
                        for cte in &with.ctes {
                            qstack.push(QualItem::Select(&cte.query));
                        }
                    }
                }
                QualItem::Core(core) => match core {
                    SelectCore::Values(rows) => {
                        for expr in rows.iter().flatten() {
                            qstack.push(QualItem::Expr(expr));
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
                        for col in columns {
                            if let ResultColumn::Expr { expr, .. } = col {
                                qstack.push(QualItem::Expr(expr));
                            }
                        }
                        if let Some(from) = from {
                            qstack.push(QualItem::From(from));
                        }
                        if let Some(w) = where_clause.as_deref() {
                            qstack.push(QualItem::Expr(w));
                        }
                        for expr in group_by {
                            qstack.push(QualItem::Expr(expr));
                        }
                        if let Some(h) = having.as_deref() {
                            qstack.push(QualItem::Expr(h));
                        }
                        for w in windows {
                            qstack.push(QualItem::Window(&w.spec));
                        }
                    }
                },
                QualItem::From(from) => {
                    qstack.push(QualItem::Source(&from.source));
                    for join in &from.joins {
                        qstack.push(QualItem::Source(&join.table));
                        if let Some(JoinConstraint::On(expr)) = &join.constraint {
                            qstack.push(QualItem::Expr(expr));
                        }
                    }
                }
                QualItem::Source(source) => match source {
                    TableOrSubquery::Table { .. } => {}
                    TableOrSubquery::Subquery { query, .. } => qstack.push(QualItem::Select(query)),
                    TableOrSubquery::TableFunction { args, .. } => {
                        for arg in args {
                            qstack.push(QualItem::Expr(arg));
                        }
                    }
                    TableOrSubquery::ParenJoin(inner) => qstack.push(QualItem::From(inner)),
                },
                QualItem::Window(window) => {
                    for expr in &window.partition_by {
                        qstack.push(QualItem::Expr(expr));
                    }
                    for term in &window.order_by {
                        qstack.push(QualItem::Expr(&term.expr));
                    }
                    if let Some(frame) = &window.frame {
                        if let FrameBound::Preceding(e) | FrameBound::Following(e) = &frame.start {
                            qstack.push(QualItem::Expr(e));
                        }
                        if let Some(FrameBound::Preceding(e) | FrameBound::Following(e)) =
                            &frame.end
                        {
                            qstack.push(QualItem::Expr(e));
                        }
                    }
                }
                QualItem::Expr(expr) => match expr {
                    Expr::Column(col, _) if col.table.is_some() => {
                        has_qualified_col = true;
                        break;
                    }
                    Expr::Subquery(sub, _) | Expr::Exists { subquery: sub, .. } => {
                        qstack.push(QualItem::Select(sub));
                    }
                    Expr::In {
                        expr: inner, set, ..
                    } => {
                        qstack.push(QualItem::Expr(inner));
                        match set {
                            InSet::List(items) => {
                                for it in items {
                                    qstack.push(QualItem::Expr(it));
                                }
                            }
                            InSet::Subquery(sub) => qstack.push(QualItem::Select(sub)),
                            InSet::Table(_) => {}
                        }
                    }
                    Expr::BinaryOp { left, right, .. }
                    | Expr::JsonAccess {
                        expr: left,
                        path: right,
                        ..
                    } => {
                        qstack.push(QualItem::Expr(left));
                        qstack.push(QualItem::Expr(right));
                    }
                    Expr::UnaryOp { expr: inner, .. }
                    | Expr::IsNull { expr: inner, .. }
                    | Expr::Cast { expr: inner, .. }
                    | Expr::Collate { expr: inner, .. } => qstack.push(QualItem::Expr(inner)),
                    Expr::Between {
                        expr: inner,
                        low,
                        high,
                        ..
                    } => {
                        qstack.push(QualItem::Expr(inner));
                        qstack.push(QualItem::Expr(low));
                        qstack.push(QualItem::Expr(high));
                    }
                    Expr::Like {
                        expr: inner,
                        pattern,
                        escape,
                        ..
                    } => {
                        qstack.push(QualItem::Expr(inner));
                        qstack.push(QualItem::Expr(pattern));
                        if let Some(esc) = escape.as_deref() {
                            qstack.push(QualItem::Expr(esc));
                        }
                    }
                    Expr::Case {
                        operand,
                        whens,
                        else_expr,
                        ..
                    } => {
                        if let Some(op) = operand.as_deref() {
                            qstack.push(QualItem::Expr(op));
                        }
                        for (w, t) in whens {
                            qstack.push(QualItem::Expr(w));
                            qstack.push(QualItem::Expr(t));
                        }
                        if let Some(el) = else_expr.as_deref() {
                            qstack.push(QualItem::Expr(el));
                        }
                    }
                    Expr::FunctionCall {
                        args,
                        order_by,
                        filter,
                        over,
                        ..
                    } => {
                        if let FunctionArgs::List(list) = args {
                            for arg in list {
                                qstack.push(QualItem::Expr(arg));
                            }
                        }
                        for term in order_by {
                            qstack.push(QualItem::Expr(&term.expr));
                        }
                        if let Some(flt) = filter.as_deref() {
                            qstack.push(QualItem::Expr(flt));
                        }
                        if let Some(win) = over {
                            qstack.push(QualItem::Window(win));
                        }
                    }
                    Expr::RowValue(values, _) => {
                        for v in values {
                            qstack.push(QualItem::Expr(v));
                        }
                    }
                    Expr::Raise { message, .. } => {
                        if let Some(m) = message.as_deref() {
                            qstack.push(QualItem::Expr(m));
                        }
                    }
                    Expr::Column(_, _)
                    | Expr::Literal(_, _)
                    | Expr::BoundOuterValue { .. }
                    | Expr::Placeholder(_, _) => {}
                },
            }
        }
    }
    if !has_qualified_col {
        return false;
    }

    let mut stack = vec![ShareTask::Select(select, false)];
    while let Some(task) = stack.pop() {
        match task {
            ShareTask::RestoreEnclosing(saved) => *enclosing = saved,
            ShareTask::TruncateEnclosing(depth) => enclosing.truncate(depth),
            ShareTask::Select(sel, reset_enclosing) => {
                if reset_enclosing {
                    let saved = std::mem::take(enclosing);
                    stack.push(ShareTask::RestoreEnclosing(saved));
                }
                for (_, core) in sel.body.compounds.iter().rev() {
                    stack.push(ShareTask::Core(core));
                }
                stack.push(ShareTask::Core(&sel.body.select));
                if let Some(with) = &sel.with {
                    for cte in with.ctes.iter().rev() {
                        stack.push(ShareTask::Select(&cte.query, true));
                    }
                }
            }
            ShareTask::Core(core) => {
                let SelectCore::Select {
                    columns,
                    from,
                    where_clause,
                    having,
                    ..
                } = core
                else {
                    continue;
                };
                let mut names = Vec::new();
                if let Some(from) = from {
                    collect_from_names(from, &mut names);
                    if names
                        .iter()
                        .any(|name| enclosing.iter().any(|outer| outer.eq_ignore_ascii_case(name)))
                    {
                        return true;
                    }
                }
                let depth = enclosing.len();
                stack.push(ShareTask::TruncateEnclosing(depth));
                if let Some(h) = having.as_deref() {
                    stack.push(ShareTask::Expr(h));
                }
                if let Some(w) = where_clause.as_deref() {
                    stack.push(ShareTask::Expr(w));
                }
                for column in columns.iter().rev() {
                    if let ResultColumn::Expr { expr, .. } = column {
                        stack.push(ShareTask::Expr(expr));
                    }
                }
                // FROM subqueries see the enclosing queries, not sibling names.
                if let Some(from) = from {
                    let saved_after_from = names
                        .into_iter()
                        .map(str::to_ascii_lowercase)
                        .collect::<Vec<_>>();
                    // Push FROM subqueries BEFORE extending `enclosing`.
                    // Because stack is LIFO, install extended `enclosing` AFTER
                    // FromSubqueries completes.
                    let mut extended = enclosing.clone();
                    extended.extend(saved_after_from);
                    stack.push(ShareTask::RestoreEnclosing(extended));
                    stack.push(ShareTask::FromSubqueries(from));
                }
            }
            ShareTask::FromSubqueries(from) => {
                for join in from.joins.iter().rev() {
                    match &join.table {
                        TableOrSubquery::Subquery { query, .. } => {
                            stack.push(ShareTask::Select(query, false));
                        }
                        TableOrSubquery::ParenJoin(inner) => {
                            stack.push(ShareTask::FromSubqueries(inner));
                        }
                        TableOrSubquery::Table { .. } | TableOrSubquery::TableFunction { .. } => {}
                    }
                }
                match &from.source {
                    TableOrSubquery::Subquery { query, .. } => {
                        stack.push(ShareTask::Select(query, false));
                    }
                    TableOrSubquery::ParenJoin(inner) => {
                        stack.push(ShareTask::FromSubqueries(inner));
                    }
                    TableOrSubquery::Table { .. } | TableOrSubquery::TableFunction { .. } => {}
                }
            }
            ShareTask::Expr(expr) => {
                let mut subqueries = Vec::new();
                expr_contains_subquery_match(expr, &mut |subquery| {
                    let select = match subquery {
                        SubqueryExprRef::Scalar(select)
                        | SubqueryExprRef::Exists(select)
                        | SubqueryExprRef::In(select) => select,
                    };
                    subqueries.push(select);
                    false
                });
                for sub in subqueries.into_iter().rev() {
                    stack.push(ShareTask::Select(sub, false));
                }
            }
        }
    }
    false
}

/// Whether a subquery of `expr` shares a name with `enclosing` (the queries
/// around it, innermost last).
fn expr_shares_a_name(expr: &Expr, enclosing: &mut Vec<String>) -> bool {
    expr_contains_subquery_match(expr, &mut |subquery| {
        let select = match subquery {
            SubqueryExprRef::Scalar(select)
            | SubqueryExprRef::Exists(select)
            | SubqueryExprRef::In(select) => select,
        };
        select_shares_a_name(select, enclosing)
    })
}

fn statement_needs_binding(statement: &Statement) -> bool {
    match statement {
        Statement::Select(select) => select_needs_binding(select),
        Statement::Insert(insert) => {
            with_needs_binding(insert.with.as_ref())
                || match &insert.source {
                    InsertSource::Select(select) => select_needs_binding(select),
                    InsertSource::Values(rows) => rows.iter().flatten().any(expr_needs_binding),
                    InsertSource::DefaultValues => false,
                }
                || insert.upsert.iter().any(|upsert| {
                    upsert
                        .target
                        .as_ref()
                        .and_then(|target| target.where_clause.as_ref())
                        .is_some_and(expr_needs_binding)
                        || matches!(&upsert.action, UpsertAction::Update {
                            assignments,
                            where_clause,
                        } if assignments.iter().any(|a| expr_needs_binding(&a.value))
                            || where_clause.as_deref().is_some_and(expr_needs_binding))
                })
                || result_columns_need_binding(&insert.returning)
        }
        Statement::Update(update) => {
            let target = update
                .table
                .alias
                .as_deref()
                .unwrap_or(&update.table.name.name);
            with_needs_binding(update.with.as_ref())
                || update.from.as_ref().is_some_and(|from| {
                    from_needs_binding(from, Some(target))
                        || (update_from_is_nested(from) && from_has_join_terms(from))
                })
                || update
                    .assignments
                    .iter()
                    .any(|assignment| expr_needs_binding(&assignment.value))
                || update.where_clause.as_ref().is_some_and(expr_needs_binding)
                || result_columns_need_binding(&update.returning)
                || update
                    .order_by
                    .iter()
                    .any(|term| expr_needs_binding(&term.expr))
                || update.limit.as_ref().is_some_and(limit_needs_binding)
        }
        Statement::Delete(delete) => {
            with_needs_binding(delete.with.as_ref())
                || delete.where_clause.as_ref().is_some_and(expr_needs_binding)
                || result_columns_need_binding(&delete.returning)
                || delete
                    .order_by
                    .iter()
                    .any(|term| expr_needs_binding(&term.expr))
                || delete.limit.as_ref().is_some_and(limit_needs_binding)
        }
        Statement::CreateTable(create) => {
            matches!(&create.body, CreateTableBody::AsSelect(select) if select_needs_binding(select))
        }
        Statement::Explain { stmt, .. } => statement_needs_binding(stmt),
        _ => false,
    }
}

fn with_needs_binding(with: Option<&fsqlite_ast::WithClause>) -> bool {
    with.is_some_and(|with| with.ctes.iter().any(|cte| select_needs_binding(&cte.query)))
}

fn select_needs_binding(select: &SelectStatement) -> bool {
    needs_binding_walk(NeedsBindingItem::Select(select))
}

fn limit_needs_binding(limit: &LimitClause) -> bool {
    expr_needs_binding(&limit.limit) || limit.offset.as_ref().is_some_and(expr_needs_binding)
}

fn result_columns_need_binding(columns: &[ResultColumn]) -> bool {
    columns.iter().any(|column| match column {
        ResultColumn::Expr { expr, .. } => expr_needs_binding(expr),
        ResultColumn::Star | ResultColumn::TableStar(_) => false,
    })
}

/// One query's FROM clause, plus the name an UPDATE's target answers to.
fn from_needs_binding(from: &FromClause, target: Option<&str>) -> bool {
    from_shares_a_name(from, target) || needs_binding_walk(NeedsBindingItem::FromParts(from))
}

/// Whether two items of one query (an UPDATE's target among them) answer to
/// the same name, qualified or not. lookupName counts every item a qualifier
/// addresses and a star expands each item as `db.name.column`; only the
/// binder does either, the resolvers downstream take the first item of the
/// name (bd-r35it).
fn from_shares_a_name(from: &FromClause, target: Option<&str>) -> bool {
    // One item cannot share its name: skip collecting (no allocation).
    if target.is_none()
        && from.joins.is_empty()
        && !matches!(from.source, TableOrSubquery::ParenJoin(_))
    {
        return false;
    }
    let mut names: Vec<&str> = target.into_iter().collect();
    collect_from_names(from, &mut names);
    names.iter().enumerate().any(|(index, name)| {
        names[index + 1..]
            .iter()
            .any(|other| name.eq_ignore_ascii_case(other))
    })
}

/// The name each item of a FROM clause answers to; an unaliased subquery
/// answers to none.
fn collect_from_names<'a>(from: &'a FromClause, names: &mut Vec<&'a str>) {
    let mut sources = Vec::with_capacity(from.joins.len() + 1);
    for join in from.joins.iter().rev() {
        sources.push(&join.table);
    }
    sources.push(&from.source);
    while let Some(source) = sources.pop() {
        match source {
            TableOrSubquery::Table { name, alias, .. } => {
                names.push(alias.as_deref().unwrap_or(&name.name));
            }
            TableOrSubquery::Subquery { alias, .. } => {
                if let Some(alias) = alias.as_deref() {
                    names.push(alias);
                }
            }
            TableOrSubquery::TableFunction { name, alias, .. } => {
                names.push(alias.as_deref().unwrap_or(name));
            }
            TableOrSubquery::ParenJoin(inner) => {
                for join in inner.joins.iter().rev() {
                    sources.push(&join.table);
                }
                sources.push(&inner.source);
            }
        }
    }
}

/// bd-4j8b4: whether SQLite's parser wraps an UPDATE's FROM in an
/// SF_NestedFrom subquery: more than one item, or a parenthesized join
/// (which is that subquery even alone). Its ON terms and table-function
/// arguments then resolve without the UPDATE target; the resolvers
/// downstream join the target to the FROM's items and let it answer them.
fn update_from_is_nested(from: &FromClause) -> bool {
    !from.joins.is_empty() || matches!(from.source, TableOrSubquery::ParenJoin(_))
}

/// Whether a FROM clause has an ON constraint or a table-function argument,
/// at any depth of parenthesized joins.
fn from_has_join_terms(from: &FromClause) -> bool {
    let mut stack = vec![from];
    while let Some(cur) = stack.pop() {
        if cur
            .joins
            .iter()
            .any(|join| matches!(join.constraint, Some(JoinConstraint::On(_))))
        {
            return true;
        }
        for source in std::iter::once(&cur.source).chain(cur.joins.iter().map(|join| &join.table)) {
            match source {
                TableOrSubquery::TableFunction { args, .. } if !args.is_empty() => return true,
                TableOrSubquery::ParenJoin(inner) => stack.push(inner),
                TableOrSubquery::TableFunction { .. }
                | TableOrSubquery::Table { .. }
                | TableOrSubquery::Subquery { .. } => {}
            }
        }
    }
    false
}

enum NeedsBindingItem<'a> {
    Select(&'a SelectStatement),
    Core(&'a SelectCore),
    FromParts(&'a FromClause),
    SourceParts(&'a TableOrSubquery),
    Window(&'a WindowSpec),
    Expr(&'a Expr),
}

fn expr_needs_binding(expr: &Expr) -> bool {
    needs_binding_walk(NeedsBindingItem::Expr(expr))
}

fn needs_binding_walk(root: NeedsBindingItem<'_>) -> bool {
    let mut stack = vec![root];
    while let Some(item) = stack.pop() {
        match item {
            NeedsBindingItem::Select(select) => {
                if let Some(limit) = &select.limit {
                    if let Some(offset) = &limit.offset {
                        stack.push(NeedsBindingItem::Expr(offset));
                    }
                    stack.push(NeedsBindingItem::Expr(&limit.limit));
                }
                for term in select.order_by.iter().rev() {
                    stack.push(NeedsBindingItem::Expr(&term.expr));
                }
                for (_, core) in select.body.compounds.iter().rev() {
                    stack.push(NeedsBindingItem::Core(core));
                }
                stack.push(NeedsBindingItem::Core(&select.body.select));
                if let Some(with) = &select.with {
                    for cte in with.ctes.iter().rev() {
                        stack.push(NeedsBindingItem::Select(&cte.query));
                    }
                }
            }
            NeedsBindingItem::Core(core) => match core {
                SelectCore::Values(rows) => {
                    for expr in rows.iter().flatten().rev() {
                        stack.push(NeedsBindingItem::Expr(expr));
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
                    if let Some(from) = from
                        && from_shares_a_name(from, None)
                    {
                        return true;
                    }
                    for w in windows.iter().rev() {
                        stack.push(NeedsBindingItem::Window(&w.spec));
                    }
                    if let Some(h) = having.as_deref() {
                        stack.push(NeedsBindingItem::Expr(h));
                    }
                    for expr in group_by.iter().rev() {
                        stack.push(NeedsBindingItem::Expr(expr));
                    }
                    if let Some(w) = where_clause.as_deref() {
                        stack.push(NeedsBindingItem::Expr(w));
                    }
                    if let Some(from) = from {
                        stack.push(NeedsBindingItem::FromParts(from));
                    }
                    for col in columns.iter().rev() {
                        if let ResultColumn::Expr { expr, .. } = col {
                            stack.push(NeedsBindingItem::Expr(expr));
                        }
                    }
                }
            },
            NeedsBindingItem::FromParts(from) => {
                for join in from.joins.iter().rev() {
                    if let Some(JoinConstraint::On(expr)) = &join.constraint {
                        stack.push(NeedsBindingItem::Expr(expr));
                    }
                    stack.push(NeedsBindingItem::SourceParts(&join.table));
                }
                stack.push(NeedsBindingItem::SourceParts(&from.source));
            }
            NeedsBindingItem::SourceParts(source) => match source {
                TableOrSubquery::Table { .. } => {}
                TableOrSubquery::Subquery { query, .. } => {
                    stack.push(NeedsBindingItem::Select(query));
                }
                TableOrSubquery::TableFunction { args, .. } => {
                    for arg in args.iter().rev() {
                        stack.push(NeedsBindingItem::Expr(arg));
                    }
                }
                TableOrSubquery::ParenJoin(inner) => stack.push(NeedsBindingItem::FromParts(inner)),
            },
            NeedsBindingItem::Window(spec) => {
                if let Some(frame) = &spec.frame {
                    if let Some(FrameBound::Preceding(e) | FrameBound::Following(e)) = &frame.end {
                        stack.push(NeedsBindingItem::Expr(e));
                    }
                    if let FrameBound::Preceding(e) | FrameBound::Following(e) = &frame.start {
                        stack.push(NeedsBindingItem::Expr(e));
                    }
                }
                for term in spec.order_by.iter().rev() {
                    stack.push(NeedsBindingItem::Expr(&term.expr));
                }
                for expr in spec.partition_by.iter().rev() {
                    stack.push(NeedsBindingItem::Expr(expr));
                }
            }
            NeedsBindingItem::Expr(expr) => match expr {
                Expr::Column(column, _) if column.schema.is_some() => return true,
                Expr::Literal(Literal::True | Literal::False, _) => return true,
                Expr::Subquery(sub, _) | Expr::Exists { subquery: sub, .. } => {
                    stack.push(NeedsBindingItem::Select(sub));
                }
                Expr::In {
                    expr: inner, set, ..
                } => {
                    match set {
                        InSet::List(items) => {
                            for item in items.iter().rev() {
                                stack.push(NeedsBindingItem::Expr(item));
                            }
                        }
                        InSet::Subquery(sub) => stack.push(NeedsBindingItem::Select(sub)),
                        InSet::Table(_) => {}
                    }
                    stack.push(NeedsBindingItem::Expr(inner));
                }
                Expr::BinaryOp { left, right, .. }
                | Expr::JsonAccess {
                    expr: left,
                    path: right,
                    ..
                } => {
                    stack.push(NeedsBindingItem::Expr(right));
                    stack.push(NeedsBindingItem::Expr(left));
                }
                Expr::UnaryOp { expr: inner, .. }
                | Expr::Cast { expr: inner, .. }
                | Expr::Collate { expr: inner, .. }
                | Expr::IsNull { expr: inner, .. } => stack.push(NeedsBindingItem::Expr(inner)),
                Expr::Between {
                    expr: inner,
                    low,
                    high,
                    ..
                } => {
                    stack.push(NeedsBindingItem::Expr(high));
                    stack.push(NeedsBindingItem::Expr(low));
                    stack.push(NeedsBindingItem::Expr(inner));
                }
                Expr::Like {
                    expr: inner,
                    pattern,
                    escape,
                    ..
                } => {
                    if let Some(esc) = escape.as_deref() {
                        stack.push(NeedsBindingItem::Expr(esc));
                    }
                    stack.push(NeedsBindingItem::Expr(pattern));
                    stack.push(NeedsBindingItem::Expr(inner));
                }
                Expr::Case {
                    operand,
                    whens,
                    else_expr,
                    ..
                } => {
                    if let Some(el) = else_expr.as_deref() {
                        stack.push(NeedsBindingItem::Expr(el));
                    }
                    for (w, t) in whens.iter().rev() {
                        stack.push(NeedsBindingItem::Expr(t));
                        stack.push(NeedsBindingItem::Expr(w));
                    }
                    if let Some(op) = operand.as_deref() {
                        stack.push(NeedsBindingItem::Expr(op));
                    }
                }
                Expr::FunctionCall {
                    args,
                    order_by,
                    filter,
                    over,
                    ..
                } => {
                    if let Some(win) = over {
                        stack.push(NeedsBindingItem::Window(win));
                    }
                    if let Some(flt) = filter.as_deref() {
                        stack.push(NeedsBindingItem::Expr(flt));
                    }
                    for term in order_by.iter().rev() {
                        stack.push(NeedsBindingItem::Expr(&term.expr));
                    }
                    if let FunctionArgs::List(list) = args {
                        for arg in list.iter().rev() {
                            stack.push(NeedsBindingItem::Expr(arg));
                        }
                    }
                }
                Expr::RowValue(items, _) => {
                    for item in items.iter().rev() {
                        stack.push(NeedsBindingItem::Expr(item));
                    }
                }
                Expr::Raise { message, .. } => {
                    if let Some(m) = message.as_deref() {
                        stack.push(NeedsBindingItem::Expr(m));
                    }
                }
                Expr::Column(_, _)
                | Expr::Literal(_, _)
                | Expr::BoundOuterValue { .. }
                | Expr::Placeholder(_, _) => {}
            },
        }
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;

    /// MAIN `users(name)`, `t(x)`, `a(id, v)`, `b(w)`, `ab(w, id)`,
    /// `tf("true", w)` and the WITHOUT ROWID `wr(k)`, TEMP `users(name)` and
    /// `tonly(x)`, attached `aux.users(name)`.
    struct Catalog;

    impl QualifiedColumnCatalog for Catalog {
        fn database_named(&self, schema: &str) -> Option<String> {
            let lower = schema.to_ascii_lowercase();
            ["main", "temp", "aux"]
                .contains(&lower.as_str())
                .then_some(lower)
        }

        fn relation(&self, schema: Option<&str>, name: &str) -> Option<QualifiedColumnRelation> {
            // (database, table, columns, has a rowid)
            let tables: &[(&str, &str, &[&str], bool)] = &[
                ("temp", "users", &["name"], true),
                ("temp", "tonly", &["x"], true),
                ("main", "users", &["name"], true),
                ("main", "t", &["x"], true),
                ("main", "a", &["id", "v"], true),
                ("main", "b", &["w"], true),
                ("main", "ab", &["w", "id"], true),
                ("main", "tf", &["true", "w"], true),
                ("main", "wr", &["k"], false),
                ("aux", "users", &["name"], true),
            ];
            tables
                .iter()
                .find(|(database, table, _, _)| {
                    table.eq_ignore_ascii_case(name)
                        && schema.is_none_or(|schema| schema.eq_ignore_ascii_case(database))
                })
                .map(|&(database, table, columns, has_rowid)| {
                    let has = |name: &str| columns.iter().any(|c| c.eq_ignore_ascii_case(name));
                    QualifiedColumnRelation {
                        database: Some(database.to_owned()),
                        name: Some(table.to_owned()),
                        columns: Some(columns.iter().map(ToString::to_string).collect()),
                        rowid_names: if has_rowid {
                            vec!["rowid", "_rowid_", "oid"]
                        } else {
                            Vec::new()
                        },
                        exposes_true: has("true"),
                        exposes_false: has("false"),
                    }
                })
        }
    }

    fn bind(sql: &str) -> Result<Option<String>> {
        let statement = parse_single_statement(sql)?;
        if !statement_needs_binding(&statement)
            && !statement_shares_a_name_across_queries(&statement)
        {
            return Ok(None);
        }
        bind_schema_qualified_columns_with(&Catalog, &statement)
            .map(|bound| bound.map(|statement| statement.to_string()))
    }

    fn bind_error(sql: &str) -> String {
        bind(sql).expect_err("binding should fail").to_string()
    }

    #[test]
    fn same_name_items_of_two_databases_get_distinct_aliases() {
        let bound = bind("SELECT main.users.name, temp.users.name FROM main.users JOIN temp.users")
            .expect("binds")
            .expect("rewritten");
        let reparsed = parse_single_statement(&bound).expect("rewritten SQL reparses");
        assert_eq!(reparsed.to_string(), bound);
        // Display quotes the keyword `temp`.
        assert_eq!(
            bound,
            r#"SELECT "users@main".name, "users@temp".name FROM main.users AS "users@main" INNER JOIN "temp".users AS "users@temp""#
        );
    }

    #[test]
    fn unshared_name_only_drops_the_database() {
        assert_eq!(
            bind("SELECT main.t.x FROM t").expect("binds").as_deref(),
            Some("SELECT t.x FROM t")
        );
        assert_eq!(
            bind("SELECT main.m.name FROM main.users AS m")
                .expect("binds")
                .as_deref(),
            Some("SELECT m.name FROM main.users AS m")
        );
    }

    #[test]
    fn correlated_reference_aliases_the_outer_item_it_binds() {
        let bound = bind("SELECT (SELECT main.users.name FROM temp.users) FROM main.users")
            .expect("binds")
            .expect("rewritten");
        assert_eq!(
            bound,
            r#"SELECT (SELECT "users@main".name FROM "temp".users) FROM main.users AS "users@main""#
        );
    }

    #[test]
    fn a_two_part_reference_to_an_aliased_item_follows_the_alias() {
        let bound = bind(
            "SELECT users.name FROM temp.users WHERE EXISTS \
             (SELECT 1 FROM main.users WHERE temp.users.name = 't')",
        )
        .expect("binds")
        .expect("rewritten");
        assert_eq!(
            bound,
            r#"SELECT "users@temp".name FROM "temp".users AS "users@temp" WHERE EXISTS (SELECT 1 FROM main.users WHERE "users@temp".name = 't')"#
        );
    }

    #[test]
    fn a_dml_target_keeps_its_name_and_the_capturing_item_is_aliased() {
        let bound = bind(
            "UPDATE main.users SET name = \
             (SELECT main.users.name || temp.users.name FROM temp.users)",
        )
        .expect("binds")
        .expect("rewritten");
        assert_eq!(
            bound,
            r#"UPDATE main.users SET name = (SELECT users.name || "users@temp".name FROM "temp".users AS "users@temp")"#
        );
    }

    #[test]
    fn a_table_star_over_an_aliased_item_is_spelled_per_item() {
        let bound = bind("SELECT users.*, main.users.name FROM main.users JOIN temp.users")
            .expect("binds")
            .expect("rewritten");
        assert_eq!(
            bound,
            r#"SELECT "users@main".*, "users@temp".*, "users@main".name FROM main.users AS "users@main" INNER JOIN "temp".users AS "users@temp""#
        );
    }

    /// bd-x4g7x: `name.*` over several same-named items expands each of
    /// them, with no three-part reference needed to force the aliases.
    #[test]
    fn a_table_star_over_same_named_items_is_spelled_per_item() {
        let bound = bind("SELECT users.* FROM main.users JOIN temp.users")
            .expect("binds")
            .expect("rewritten");
        assert_eq!(
            bound,
            r#"SELECT "users@main".*, "users@temp".* FROM main.users AS "users@main" INNER JOIN "temp".users AS "users@temp""#
        );
    }

    #[test]
    fn a_compound_order_by_term_follows_the_result_column_it_matches() {
        // The first arm's result column is rewritten to the synthetic alias;
        // the term naming the same item and column follows it.
        let bound = bind(
            "SELECT main.users.name FROM main.users JOIN temp.users \
             UNION ALL SELECT 'z' ORDER BY main.users.name",
        )
        .expect("binds")
        .expect("rewritten");
        assert!(bound.ends_with(r#"ORDER BY "users@main".name"#), "{bound}");
        // A term the first arm binds but none of its result columns names is
        // matched against the next arm, as resolveCompoundOrderBy does.
        let bound = bind(
            "SELECT main.users.name FROM main.users JOIN temp.users \
             UNION SELECT temp.users.name FROM temp.users ORDER BY temp.users.name",
        )
        .expect("binds")
        .expect("rewritten");
        assert!(bound.ends_with("ORDER BY users.name"), "{bound}");
        // A term no arm binds keeps its spelling.
        let bound = bind(
            "SELECT main.users.name FROM main.users JOIN temp.users \
             UNION SELECT 'z' ORDER BY aux.users.name",
        )
        .expect("binds")
        .expect("rewritten");
        assert!(bound.ends_with("ORDER BY aux.users.name"), "{bound}");
    }

    #[test]
    fn returning_never_matches_a_database_qualified_reference() {
        assert_eq!(
            bind_error("UPDATE main.users SET name = 'x' RETURNING main.users.name"),
            "no such column: main.users.name"
        );
        assert_eq!(
            bind_error("DELETE FROM temp.users RETURNING temp.users.name"),
            "no such column: temp.users.name"
        );
        assert_eq!(
            bind_error("INSERT INTO main.t VALUES (1) RETURNING main.t.x"),
            "no such column: main.t.x"
        );
        // Table-qualified references are not affected.
        assert_eq!(
            bind("UPDATE main.users SET name = 'x' RETURNING users.name").expect("binds"),
            None
        );
    }

    #[test]
    fn database_mismatch_and_unknown_database_are_no_such_column() {
        assert_eq!(
            bind_error("SELECT temp.t.x FROM t"),
            "no such column: temp.t.x"
        );
        assert_eq!(
            bind_error("SELECT main.users.name FROM users"),
            "no such column: main.users.name"
        );
        assert_eq!(
            bind_error("SELECT main.tonly.x FROM tonly"),
            "no such column: main.tonly.x"
        );
        assert_eq!(
            bind_error("SELECT nosuch.users.name FROM users"),
            "no such column: nosuch.users.name"
        );
        assert_eq!(
            bind_error("SELECT main.users.name FROM main.users AS m"),
            "no such column: main.users.name"
        );
        assert_eq!(
            bind_error("UPDATE temp.users SET name = main.users.name"),
            "no such column: main.users.name"
        );
    }

    #[test]
    fn same_name_items_make_a_table_qualifier_ambiguous() {
        assert_eq!(
            bind_error("SELECT users.name FROM main.users JOIN temp.users"),
            "ambiguous column name: users.name"
        );
        assert_eq!(
            bind_error("SELECT users.name FROM main.users, aux.users"),
            "ambiguous column name: users.name"
        );
        assert_eq!(
            bind("SELECT users.name FROM main.users JOIN temp.users USING (name)")
                .expect("USING coalesces the column"),
            None
        );
    }

    #[test]
    fn a_cte_with_known_columns_shares_a_table_qualifier() {
        // bd-x5eqm: a recursive arm's `FROM t, main.t`, a column list or an
        // alias naming the CTE's columns.
        assert_eq!(
            bind_error(
                "WITH RECURSIVE t(x) AS (SELECT 1 UNION ALL \
                 SELECT t.x + 1 FROM t, main.t WHERE t.x < 3) SELECT x FROM t"
            ),
            "ambiguous column name: t.x"
        );
        assert_eq!(
            bind_error("WITH t AS (SELECT 1 AS x) SELECT t.x FROM main.t, t"),
            "ambiguous column name: t.x"
        );
        // A CTE without the column leaves the qualifier to the table; one
        // whose column names are not known here is taken to have every
        // column, so the table's still binds.
        assert_eq!(
            bind("WITH t(y) AS (SELECT 1) SELECT t.x FROM t, main.t").expect("binds"),
            None
        );
        assert_eq!(
            bind("WITH t AS (SELECT 1 + 1) SELECT t.x FROM t, main.t").expect("binds"),
            None
        );
    }

    #[test]
    fn a_qualifier_whose_inner_item_lacks_the_column_binds_the_enclosing_item() {
        // bd-cxe6r: the inner `users AS t` has no x, so lookupName moves out
        // to the enclosing `t`, which gets a synthetic alias.
        assert_eq!(
            bind("SELECT (SELECT t.x FROM users AS t) FROM t")
                .expect("binds")
                .as_deref(),
            Some(r#"SELECT (SELECT "t@main".x FROM users AS t) FROM t AS "t@main""#)
        );
        // The inner item has the column: it binds there, and nothing moves.
        assert_eq!(
            bind("SELECT (SELECT t.x FROM t) FROM t").expect("binds"),
            None
        );
        assert_eq!(
            bind("SELECT (SELECT u.name FROM users AS u) FROM t AS u").expect("binds"),
            None
        );
    }

    #[test]
    fn statements_without_a_database_name_or_with_a_missing_table_are_left_alone() {
        assert_eq!(bind("SELECT users.name FROM users").expect("binds"), None);
        assert_eq!(
            bind("SELECT temp.t.x FROM t JOIN nosuch").expect("binds"),
            None
        );
    }

    /// bd-r35it: items sharing a name with no database qualifier reach the
    /// binder, which counts every item the qualifier addresses.
    #[test]
    fn unqualified_items_of_one_name_make_a_qualifier_ambiguous() {
        assert_eq!(
            bind_error("SELECT a.id FROM a, a"),
            "ambiguous column name: a.id"
        );
        assert_eq!(
            bind_error("SELECT a.v FROM a JOIN a USING (id)"),
            "ambiguous column name: a.v"
        );
        assert_eq!(
            bind_error("SELECT 1 FROM a, a ORDER BY a.v"),
            "ambiguous column name: a.v"
        );
        assert_eq!(
            bind_error("SELECT count(*) FROM a, a GROUP BY a.v"),
            "ambiguous column name: a.v"
        );
        assert_eq!(
            bind_error("SELECT (SELECT a.v) FROM a, a"),
            "ambiguous column name: a.v"
        );
        assert_eq!(
            bind_error("WITH c(k) AS (SELECT 1) SELECT c.k FROM c, c"),
            "ambiguous column name: c.k"
        );
        assert_eq!(
            bind_error("UPDATE a SET v = 1 FROM a WHERE a.id = 1"),
            "ambiguous column name: a.id"
        );
        // Coalesced columns count once; one item of the name having the
        // column binds it; distinct names never reach the binder.
        assert_eq!(
            bind("SELECT a.id FROM a JOIN a USING (id)").expect("binds"),
            None
        );
        assert_eq!(
            bind("SELECT a.v FROM a NATURAL JOIN a").expect("binds"),
            None
        );
        assert_eq!(bind("SELECT x.w FROM a AS x, b AS x").expect("binds"), None);
        assert_eq!(bind("SELECT a.id FROM a, b").expect("binds"), None);
        assert!(!statement_needs_binding(
            &parse_single_statement("SELECT a.id FROM a, b").expect("parses")
        ));
        assert!(statement_needs_binding(
            &parse_single_statement("SELECT a.id FROM a, A").expect("parses")
        ));
    }

    /// bd-r35it: the error stock reports is the first one its resolution
    /// order meets: result columns, HAVING, WHERE, ON, ORDER BY, GROUP BY.
    #[test]
    fn an_ambiguous_qualifier_yields_to_an_earlier_error_in_resolution_order() {
        assert_eq!(
            bind_error("SELECT zz, a.id FROM a, a"),
            "no such column: zz"
        );
        assert_eq!(
            bind_error("SELECT a.id, zz FROM a, a"),
            "ambiguous column name: a.id"
        );
        assert_eq!(
            bind_error("SELECT a.id FROM a, a WHERE zz"),
            "ambiguous column name: a.id"
        );
        assert_eq!(
            bind_error("SELECT count(*) FROM a, a WHERE a.id HAVING zz"),
            "no such column: zz"
        );
        assert_eq!(
            bind_error("SELECT count(*) FROM a, a WHERE zz HAVING a.id"),
            "ambiguous column name: a.id"
        );
        assert_eq!(
            bind_error("SELECT 1 FROM a JOIN a ON a.id = 1 WHERE zz"),
            "no such column: zz"
        );
        assert_eq!(
            bind_error("SELECT 1 FROM a JOIN a ON yy WHERE a.v"),
            "ambiguous column name: a.v"
        );
        assert_eq!(
            bind_error("SELECT count(*) FROM a, a GROUP BY zz ORDER BY a.v"),
            "ambiguous column name: a.v"
        );
        assert_eq!(
            bind_error("SELECT count(*) FROM a, a GROUP BY a.v ORDER BY zz"),
            "no such column: zz"
        );
        // An UPDATE ... FROM looks its SET columns up first; without FROM,
        // each right after its value.
        assert_eq!(
            bind_error("UPDATE a SET zz = 1 FROM a WHERE a.id = 1"),
            "no such column: zz"
        );
        assert_eq!(
            bind_error("UPDATE a SET zz = (SELECT a.v FROM a, a)"),
            "ambiguous column name: a.v"
        );
        assert_eq!(
            bind_error("UPDATE a SET zz = 1, v = (SELECT a.v FROM a, a)"),
            "no such column: zz"
        );
        assert_eq!(
            bind_error("UPDATE a SET rowid = 1 FROM a WHERE a.id = 1"),
            "ambiguous column name: a.id"
        );
    }

    /// bd-r35it: with no item having the column, each item with a visible
    /// rowid is a rowid candidate, and 3.54.1 calls two ambiguous.
    #[test]
    fn two_rowid_candidates_make_a_rowid_qualifier_ambiguous() {
        assert_eq!(
            bind_error("SELECT x.rowid FROM a AS x, a AS x"),
            "ambiguous column name: x.rowid"
        );
        assert_eq!(
            bind_error("SELECT x.oid FROM a AS x, b AS x"),
            "ambiguous column name: x.oid"
        );
        assert_eq!(
            bind_error("UPDATE a SET v = 1 FROM b AS a WHERE a.rowid = 1"),
            "ambiguous column name: a.rowid"
        );
        // A WITHOUT ROWID table or a subquery has no visible rowid.
        assert_eq!(
            bind("SELECT x.rowid FROM a AS x, wr AS x").expect("binds"),
            None
        );
        assert_eq!(
            bind("SELECT x.rowid FROM a AS x, (SELECT 1 AS q) AS x").expect("binds"),
            None
        );
        // The rowid of a later item of the name: that item is aliased, so
        // the resolvers do not take the first item's.
        let bound = bind("SELECT x.rowid FROM wr AS x, a AS x")
            .expect("binds")
            .expect("rewritten");
        assert!(
            bound.starts_with(r#"SELECT "x@main".rowid FROM wr AS x"#),
            "{bound}"
        );
        assert!(bound.ends_with(r#"a AS "x@main""#), "{bound}");
    }

    /// bd-r35it: a FROM subquery exposes its column names as
    /// sqlite3ColumnsFromExprList spells them.
    #[test]
    fn a_from_subquery_exposes_its_column_names() {
        assert_eq!(
            bind_error("SELECT s.k FROM (SELECT 1 AS k) AS s, (SELECT 2 AS k) AS s"),
            "ambiguous column name: s.k"
        );
        assert_eq!(
            bind_error("SELECT x.v FROM a AS x, (SELECT 5 AS v) AS x"),
            "ambiguous column name: x.v"
        );
        assert_eq!(
            bind_error("SELECT s.column1 FROM (VALUES (1)) AS s, (SELECT 2 AS column1) AS s"),
            "ambiguous column name: s.column1"
        );
        assert_eq!(
            bind_error(
                r#"SELECT s."k:1" FROM (SELECT 1 AS k, 2 AS k) AS s, (SELECT 3 AS "k:1") AS s"#
            ),
            "ambiguous column name: s.k:1"
        );
        assert_eq!(
            bind_error(
                "SELECT s.v FROM (SELECT v COLLATE nocase FROM a) AS s, (SELECT 2 AS v) AS s"
            ),
            "ambiguous column name: s.v"
        );
        assert_eq!(
            bind_error("SELECT s.rowid FROM (SELECT rowid FROM a) AS s, (SELECT 1 AS rowid) AS s"),
            "ambiguous column name: s.rowid"
        );
        // Different names, a rowid column that is not `id`, and columns
        // this pass cannot name.
        assert_eq!(
            bind("SELECT s.k FROM (SELECT 1 AS k) AS s, (SELECT 2 AS j) AS s").expect("binds"),
            None
        );
        assert_eq!(
            bind("SELECT s.id FROM (SELECT rowid FROM a) AS s, (SELECT 1 AS id) AS s")
                .expect("binds"),
            None
        );
        assert_eq!(
            bind("SELECT s.k FROM (SELECT * FROM b) AS s, (SELECT 2 AS k) AS s").expect("binds"),
            None
        );
        assert_eq!(
            bind("SELECT s.k FROM (SELECT 1 + 1) AS s, (SELECT 2 AS k) AS s").expect("binds"),
            None
        );
    }

    /// bd-r35it: `*` and `name.*` over items of one name expand to
    /// `db.name.column` references, as selectExpander spells them.
    #[test]
    fn a_star_over_items_of_one_name_is_checked_as_stock_expands_it() {
        assert_eq!(
            bind_error("SELECT * FROM a, a"),
            "ambiguous column name: main.a.id"
        );
        assert_eq!(
            bind_error("SELECT a.* FROM a, a"),
            "ambiguous column name: main.a.id"
        );
        assert_eq!(
            bind_error("SELECT * FROM A, a"),
            "ambiguous column name: main.a.id"
        );
        assert_eq!(
            bind_error("SELECT * FROM a AS T, a AS t"),
            "ambiguous column name: main.T.id"
        );
        assert_eq!(
            bind_error("SELECT * FROM a JOIN a USING (id)"),
            "ambiguous column name: main.a.v"
        );
        assert_eq!(
            bind_error("SELECT a.* FROM a, b, a USING (id)"),
            "ambiguous column name: main.a.v"
        );
        assert_eq!(
            bind_error("SELECT * FROM ab AS x, a AS x"),
            "ambiguous column name: main.x.id"
        );
        assert_eq!(
            bind_error("WITH c AS (SELECT 1 AS k) SELECT * FROM c, c"),
            "ambiguous column name: *.c.k"
        );
        assert_eq!(
            bind_error("WITH Cc AS (SELECT 1 AS k) SELECT * FROM cc, cC"),
            "ambiguous column name: *.Cc.k"
        );
        assert_eq!(
            bind_error("SELECT * FROM (SELECT ID FROM a) AS s, (SELECT 1 AS id) AS s"),
            "ambiguous column name: *.s.ID"
        );
        assert_eq!(bind_error("SELECT zz, * FROM a, a"), "no such column: zz");
        assert_eq!(
            bind_error("SELECT *, zz FROM a, a"),
            "ambiguous column name: main.a.id"
        );
        // Fully coalesced, no shared column, a different database, or a
        // star over the other items only.
        assert_eq!(bind("SELECT * FROM a NATURAL JOIN a").expect("binds"), None);
        assert_eq!(bind("SELECT * FROM a AS x, b AS x").expect("binds"), None);
        assert_eq!(
            bind("SELECT * FROM a, (SELECT 1 AS id) AS a").expect("binds"),
            None
        );
        assert_eq!(bind("SELECT b.* FROM b, a, a").expect("binds"), None);
        assert_eq!(bind("SELECT * FROM a, b").expect("binds"), None);
    }

    /// bd-r35it: an UPDATE's FROM of more than one item is a nested
    /// select-star, which also names each rowid table's rowid, checked
    /// before the rest of the statement.
    #[test]
    fn an_update_from_of_several_items_is_checked_as_a_nested_select_star() {
        assert_eq!(
            bind_error("UPDATE a SET v = 1 FROM b, b"),
            "ambiguous column name: main.b.w"
        );
        assert_eq!(
            bind_error("UPDATE a SET v = yy FROM b, b"),
            "ambiguous column name: main.b.w"
        );
        assert_eq!(
            bind_error("UPDATE a SET v = 1 FROM b, b AS c, b"),
            "ambiguous column name: main.b.w"
        );
        assert_eq!(
            bind_error("UPDATE ab SET w = 1 FROM a AS x, b AS x"),
            "ambiguous column name: main.x._ROWID_"
        );
        assert_eq!(
            bind_error("WITH c AS (SELECT 1 AS w) UPDATE a SET v = 1 FROM c, c"),
            "ambiguous column name: *.c.w"
        );
        assert_eq!(
            bind_error("UPDATE a SET zz = 1 FROM b, b"),
            "no such column: zz"
        );
        // A subquery sharer, a WITHOUT ROWID sharer, a single FROM item.
        assert_eq!(
            bind("UPDATE a SET v = 1 FROM b, (SELECT 1 AS w) AS b").expect("binds"),
            None
        );
        assert_eq!(
            bind("UPDATE ab SET w = 1 FROM b AS x, wr AS x").expect("binds"),
            None
        );
        assert_eq!(bind("UPDATE a SET v = 1 FROM b").expect("binds"), None);
        // The FROM item that has the column the target lacks is aliased, so
        // the resolvers find it rather than the target.
        let bound = bind("UPDATE a SET v = a.w FROM b AS a")
            .expect("binds")
            .expect("rewritten");
        assert!(bound.contains(r#"SET v = "a@main".w"#), "{bound}");
        assert!(bound.contains(r#"FROM b AS "a@main""#), "{bound}");
        assert_eq!(
            parse_single_statement(&bound)
                .expect("reparses")
                .to_string(),
            bound
        );
    }

    fn needs_binding(sql: &str) -> bool {
        statement_needs_binding(&parse_single_statement(sql).expect("parses"))
    }

    /// bd-4j8b4: the ON terms of an UPDATE's FROM of several items belong to
    /// the nested select stock's parser wraps that FROM in, where the UPDATE
    /// target is out of sight; the resolvers downstream let it answer.
    #[test]
    fn a_reference_only_the_hidden_update_target_answers_is_refused() {
        for (sql, error) in [
            ("UPDATE ab SET id = 9 FROM b JOIN t ON ab.w = 3", "ab.w"),
            ("UPDATE ab SET id = 9 FROM b JOIN t ON id = 1", "id"),
            ("UPDATE ab AS z SET id = 9 FROM b JOIN t ON z.w = 3", "z.w"),
            (
                "UPDATE ab SET id = 9 FROM b JOIN t ON main.ab.w = 3",
                "main.ab.w",
            ),
            (
                "UPDATE ab SET id = 9 FROM b JOIN t ON ab.rowid = 1",
                "ab.rowid",
            ),
            (
                "UPDATE ab SET id = 9 FROM b JOIN t ON EXISTS (SELECT 1 WHERE ab.w = 3)",
                "ab.w",
            ),
            (
                "UPDATE ab SET id = 9 FROM b JOIN t ON id IN (SELECT 1)",
                "id",
            ),
            (
                "UPDATE ab SET id = 9 FROM b JOIN t ON t.x = 1 JOIN a ON ab.w = a.v",
                "ab.w",
            ),
            (
                "UPDATE ab SET id = 9 FROM (SELECT 1 AS q) AS s JOIN (SELECT 2 AS r) AS s2 ON rowid = 1",
                "rowid",
            ),
            // The ON terms resolve after the SET column names, before the
            // SET values and the WHERE.
            ("UPDATE ab SET zz = 9 FROM b JOIN t ON ab.w = 3", "zz"),
            ("UPDATE ab SET id = yy FROM b JOIN t ON ab.w = 3", "ab.w"),
            (
                "UPDATE ab SET id = 9 FROM b JOIN t ON ab.w = 3 WHERE zz = 1",
                "ab.w",
            ),
        ] {
            assert_eq!(bind_error(sql), format!("no such column: {error}"), "{sql}");
        }
        // The target answers the UPDATE's own terms; a reference to no item,
        // or to a trigger's NEW, is the resolvers' to report; an inner item
        // of the target's name answers.
        for sql in [
            "UPDATE ab SET id = 9 FROM b JOIN t ON t.x = 1 WHERE ab.w = 3",
            "UPDATE ab SET id = ab.w FROM b JOIN t ON t.x = 1",
            "UPDATE ab SET id = 9 FROM b JOIN t ON zz = 1",
            "UPDATE ab SET id = 9 FROM b JOIN t ON new.x = 1",
            "UPDATE ab SET id = 9 FROM b JOIN t ON EXISTS (SELECT 1 FROM ab AS z WHERE z.w = 3)",
        ] {
            assert!(needs_binding(sql), "{sql}");
            assert_eq!(bind(sql).expect("binds"), None, "{sql}");
        }
        // A single FROM item is not wrapped, and terms without an ON or a
        // table-function argument have nothing to hide the target from.
        assert!(!needs_binding(
            "UPDATE ab SET id = 9 FROM b WHERE ab.w = b.w"
        ));
        assert!(!needs_binding(
            "UPDATE ab SET id = 9 FROM b, t WHERE ab.w = 3"
        ));
    }

    /// bd-4j8b4: an unqualified column in those ON terms that one FROM item
    /// has binds that item. The target, which has it too, must neither make
    /// it ambiguous downstream nor capture it from a subquery: the rewrite
    /// qualifies it with the item.
    #[test]
    fn a_column_the_hidden_update_target_shares_is_qualified_with_the_from_item() {
        let bound = |sql: &str| {
            let bound = bind(sql).expect("binds").expect("rewritten");
            assert_eq!(
                parse_single_statement(&bound)
                    .expect("reparses")
                    .to_string(),
                bound
            );
            bound
        };
        for (sql, expected) in [
            ("UPDATE ab SET id = 9 FROM b JOIN t ON w = 7", "ON b.w = 7"),
            (
                "UPDATE ab SET id = 9 FROM b JOIN (SELECT 1 AS q) AS s ON rowid = 1",
                "ON b.rowid = 1",
            ),
            (
                "UPDATE ab SET id = 9 FROM t JOIN b AS z ON w = 7 AND z.w = 7",
                "ON z.w = 7 AND z.w = 7",
            ),
            (
                "UPDATE ab SET id = 9 FROM b JOIN t ON EXISTS (SELECT 1 FROM (SELECT 2 AS q2) WHERE q2 = 2 AND w = 7)",
                "WHERE q2 = 2 AND b.w = 7",
            ),
        ] {
            let rewritten = bound(sql);
            assert!(rewritten.contains(expected), "{sql} -> {rewritten}");
        }
        // An unaliased subquery is given a name; an item named as the target
        // is given a synthetic alias.
        let rewritten = bound("UPDATE ab SET id = 9 FROM t JOIN (SELECT 3 AS w) ON w = 3");
        assert!(
            rewritten.contains(r#"(SELECT 3 AS w) AS "subquery@""#),
            "{rewritten}"
        );
        assert!(rewritten.contains(r#"ON "subquery@".w = 3"#), "{rewritten}");
        let rewritten = bound("UPDATE ab SET id = 9 FROM b AS ab JOIN t ON w = 7");
        assert!(rewritten.contains(r#"FROM b AS "ab@main""#), "{rewritten}");
        assert!(rewritten.contains(r#"ON "ab@main".w = 7"#), "{rewritten}");
        // Left alone: ambiguous among the FROM items (downstream says so too),
        // a column the target lacks, the UPDATE's own terms, and the rowid of
        // a WITHOUT ROWID target.
        for sql in [
            "UPDATE ab SET id = 9 FROM b JOIN b AS b2 ON w = 7",
            "UPDATE ab SET id = 9 FROM b JOIN t ON x = 1",
            "UPDATE ab SET id = 9 FROM b JOIN t ON t.x = 1 WHERE w = 7",
            "UPDATE wr SET k = 9 FROM b JOIN t ON rowid = 1",
        ] {
            assert_eq!(bind(sql).expect("binds"), None, "{sql}");
        }
        // TRUE stays the literal: the target's `true` column is out of sight,
        // though the WHERE sees it.
        assert_eq!(
            bind("UPDATE tf SET w = 9 FROM b JOIN t ON true").expect("binds"),
            None
        );
        let rewritten = bound("UPDATE tf SET w = 9 FROM b JOIN t ON t.x = 1 WHERE true");
        assert!(rewritten.ends_with(r#"WHERE "true""#), "{rewritten}");
    }
}
