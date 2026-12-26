//! What SQLite asks about statements that define, change or maintain the
//! schema, and about PRAGMA, ATTACH and transactions.
//!
//! SQLite carries out a definition by statements of its own on the schema
//! table, and asks about those too: an authorizer that keeps `sqlite_master`
//! from being written keeps every definition out. The questions that belong to
//! each kind of definition are asked here. Those of the many statements SQLite
//! runs to rewrite schema text for ALTER TABLE, to copy a database for VACUUM,
//! or to keep a virtual table's own tables are not, since nothing here runs
//! such statements.

#[allow(clippy::wildcard_imports)]
use super::*;

use fsqlite_ast::{
    AlterTableAction, AlterTableStatement, AttachStatement, ColumnConstraintKind, ColumnDef,
    CreateIndexStatement, CreateTableBody, CreateTableStatement, CreateTriggerStatement,
    CreateViewStatement, CreateVirtualTableStatement, DefaultValue, DropObjectType, DropStatement,
    PragmaStatement, PragmaValue, SortDirection, TableConstraint, TableConstraintKind,
    VacuumStatement,
};

const STATISTICS: &str = "sqlite_stat1";
const SEQUENCE: &str = "sqlite_sequence";

/// What the authorizer is told the schema table is called.
pub(super) const fn catalog_table(in_temp: bool) -> &'static str {
    if in_temp {
        "sqlite_temp_master"
    } else {
        "sqlite_master"
    }
}

/// The columns of a PRIMARY KEY or UNIQUE constraint with their collations.
type Key = Vec<(String, String)>;

impl Walk<'_> {
    pub(super) fn statement(&mut self, statement: &mut Statement) -> Walked {
        match statement {
            Statement::Select(select) => self.select(select, Role::Statement).map(|_| ()),
            Statement::Insert(insert) => self.insert(insert),
            Statement::Update(update) => self.update(update),
            Statement::Delete(delete) => self.delete(delete),
            Statement::CreateTable(create) => self.create_table(create),
            Statement::CreateIndex(create) => self.create_index(create),
            Statement::CreateView(create) => self.create_view(create),
            Statement::CreateTrigger(create) => self.create_trigger(create),
            Statement::CreateVirtualTable(create) => self.create_virtual_table(create),
            Statement::Drop(drop) => match drop.object_type {
                DropObjectType::Table | DropObjectType::View => self.drop_relation(drop),
                DropObjectType::Index => self.drop_index(drop),
                DropObjectType::Trigger => self.drop_trigger(drop),
            },
            Statement::AlterTable(alter) => self.alter_table(alter),
            Statement::Begin(_) => self.transaction("BEGIN"),
            Statement::Commit => self.transaction("COMMIT"),
            Statement::Rollback(rollback) => match &rollback.to_savepoint {
                Some(name) => self.savepoint("ROLLBACK", name),
                None => self.transaction("ROLLBACK"),
            },
            Statement::Savepoint(name) => self.savepoint("BEGIN", name),
            Statement::Release(name) => self.savepoint("RELEASE", name),
            Statement::Attach(attach) => self.attach(attach),
            Statement::Detach(schema) => {
                let name = string_literal(schema);
                self.operand(schema)?;
                self.whole(AuthAction::Detach, name.as_deref(), None, None)
            }
            Statement::Pragma(pragma) => self.pragma(pragma),
            Statement::Vacuum(vacuum) => self.vacuum(vacuum),
            Statement::Reindex(target) => self.reindex(target.as_ref()),
            Statement::Analyze(target) => self.analyze(target.as_ref()),
            Statement::Explain { stmt, .. } => self.statement(stmt),
        }
    }

    // ── Asking about the schema table ───────────────────────────────────

    /// Ask about reading what a statement of SQLite's own needs.
    fn needs(&self, table: &str, columns: &[&str], database: &str) -> Walked {
        for column in columns {
            if !self.may_read(table, column, database)? {
                return Err(not_authorized());
            }
        }
        Ok(())
    }

    /// Ask about the statement with which SQLite fills in the schema row of
    /// a new object.
    fn fills_in_entry(&self, place: &Place) -> Walked {
        let table = catalog_table(*place == Place::Temp);
        let database = self.database(place);
        for column in ["type", "name", "tbl_name", "rootpage", "sql"] {
            self.requires(
                AuthAction::Update,
                Some(table),
                Some(column),
                Some(&database),
            )?;
        }
        self.needs(table, &["ROWID"], &database)
    }

    /// Ask about the statement that deletes the schema rows it finds by
    /// `columns`.
    fn deletes_entries(&self, place: &Place, columns: &[&str]) -> Walked {
        let table = catalog_table(*place == Place::Temp);
        let database = self.database(place);
        self.requires(AuthAction::Delete, Some(table), None, Some(&database))?;
        self.needs(table, columns, &database)
    }

    /// Ask about giving a root page back, which may move another one there.
    fn frees_root_page(&self, place: &Place) -> Walked {
        let table = catalog_table(*place == Place::Temp);
        let database = self.database(place);
        self.requires(
            AuthAction::Update,
            Some(table),
            Some("rootpage"),
            Some(&database),
        )?;
        self.needs(table, &["rootpage"], &database)
    }

    /// Ask about deleting the statistics of a table (`tbl`) or index (`idx`),
    /// if there are any.
    fn forgets_statistics(&self, place: &Place, column: &str) -> Walked {
        if self.relation_in(place.clone(), STATISTICS).is_none() {
            return Ok(());
        }
        let database = self.database(place);
        self.requires(AuthAction::Delete, Some(STATISTICS), None, Some(&database))?;
        self.needs(STATISTICS, &[column], &database)
    }

    /// Ask about creating a table that SQLite keeps for itself.
    fn creates_own_table(&self, place: &Place, name: &str) -> Walked {
        let database = self.database(place);
        self.requires(
            AuthAction::Insert,
            Some(catalog_table(false)),
            None,
            Some(&database),
        )?;
        self.requires(AuthAction::CreateTable, Some(name), None, Some(&database))?;
        self.fills_in_entry(place)
    }

    /// Ask about `action` on each of `objects`, a name and its database.
    /// SQLite leaves out those that are ignored. Here the statement does all
    /// or nothing, and is refused if it would have to do a part.
    fn each(&self, action: AuthAction, objects: &[(String, String)]) -> Walked {
        let mut permitted = 0;
        for (name, database) in objects {
            permitted += usize::from(self.permits(action, Some(name), None, Some(database))?);
        }
        if permitted == objects.len() {
            Ok(())
        } else if permitted == 0 && !self.fixed {
            Err(Stop::Nothing)
        } else {
            Err(not_authorized())
        }
    }

    // ── Finding objects ─────────────────────────────────────────────────

    /// The databases in the order SQLite searches them for a bare name.
    fn places(&self) -> Vec<Place> {
        let attached = self.conn.attached_database_names();
        [Place::Temp, Place::Main]
            .into_iter()
            .chain(attached.into_iter().map(Place::Attached))
            .collect()
    }

    /// What `find` finds in the database `schema`, or in the first that has it.
    fn find_in<T>(
        &self,
        schema: Option<&str>,
        find: impl Fn(&Place) -> Option<T>,
    ) -> Option<(Place, T)> {
        let places = match schema {
            Some(schema) => vec![self.place_named(schema)?],
            None => self.places(),
        };
        places.into_iter().find_map(|place| {
            let found = find(&place)?;
            Some((place, found))
        })
    }

    /// The name of the index `name` in `place`, and its table's.
    fn index_in(&self, place: &Place, name: &str) -> Option<(String, String)> {
        self.on(place, |conn| {
            conn.pragma_table_schemas_for_scope(place.scope())
                .iter()
                .find_map(|table| {
                    let index = table
                        .indexes
                        .iter()
                        .find(|index| index.name.eq_ignore_ascii_case(name))
                        .map(|index| index.name.clone());
                    // The key of a WITHOUT ROWID table is that table.
                    let is_key = without_rowid_pk_ordinal(table).is_some_and(|ordinal| {
                        parse_autoindex_ordinal(name, &table.name) == Some(ordinal)
                    });
                    let index = index.or_else(|| is_key.then(|| name.to_owned()))?;
                    Some((index, table.name.clone()))
                })
        })?
    }

    /// The name of the trigger `name` in `place`, and its table's.
    fn trigger_in(&self, place: &Place, name: &str) -> Option<(String, String)> {
        self.on(place, |conn| {
            let index = conn.trigger_index_for_scope(name, place.scope())?;
            let triggers = conn.triggers.borrow();
            let trigger = triggers.get(index)?;
            Some((trigger.name.clone(), trigger.table_name.clone()))
        })?
    }

    /// The triggers on a table or view, and whether each is a TEMP one.
    fn triggers_on(&self, relation: &Relation) -> Vec<(String, bool)> {
        let of = |conn: &Connection, schema: &str, only_temporary: bool| {
            conn.triggers
                .borrow()
                .iter()
                .filter(|trigger| {
                    (trigger.temporary || !only_temporary)
                        && conn.trigger_matches_target(trigger, &relation.name, Some(schema))
                })
                .map(|trigger| (trigger.name.clone(), trigger.temporary))
                .collect::<Vec<_>>()
        };
        match &relation.place {
            Place::Main => of(self.conn, "main", false),
            Place::Temp => of(self.conn, "temp", false),
            // The attached database's own, and the TEMP ones of this
            // connection.
            Place::Attached(schema) => {
                let mut triggers = of(self.conn, schema, true);
                triggers.extend(
                    self.on(&relation.place, |conn| of(conn, "main", false))
                        .unwrap_or_default(),
                );
                triggers
            }
        }
    }

    /// The module of a virtual table.
    fn module_of(&self, relation: &Relation) -> Option<String> {
        if !relation.is_virtual {
            return None;
        }
        let sql = self.on(&relation.place, |conn| {
            conn.original_ddl_sql
                .borrow()
                .get(&relation.name.to_ascii_lowercase())
                .cloned()
        })??;
        match parse_single_statement(&sql).ok()? {
            Statement::CreateVirtualTable(create) => Some(create.module),
            _ => None,
        }
    }

    // ── CREATE ──────────────────────────────────────────────────────────

    /// The database a new table or view goes into.
    fn place_for(&mut self, name: &QualifiedName, temporary: bool) -> Option<Place> {
        let place = if temporary {
            Some(Place::Temp)
        } else {
            name.schema
                .as_deref()
                .map_or(Some(Place::Main), |schema| self.place_named(schema))
        };
        if place.is_none() {
            self.shared.miss(no_database(name.schema.as_deref()));
        }
        place
    }

    /// Walk an expression of a definition. It is only stored, so what is
    /// ignored in it stays as it is written. It sees the columns of its own
    /// table alone: a name that is none of them reads nothing.
    fn definition(&mut self, expr: &Expr) -> Walked {
        let (changed, unclear) = (self.shared.changed, self.shared.unclear);
        let missing = self.shared.missing.take();
        let walked = self.expr(&mut expr.clone());
        self.shared.changed = changed;
        self.shared.unclear = unclear;
        self.shared.missing = missing;
        walked.map(drop)
    }

    /// The functions a DEFAULT calls. It sees no columns.
    fn defaults(&mut self, column: &ColumnDef) -> Walked {
        for constraint in &column.constraints {
            if let ColumnConstraintKind::Default(
                DefaultValue::Expr(expr) | DefaultValue::ParenExpr(expr),
            ) = &constraint.kind
            {
                self.definition(expr)?;
            }
        }
        Ok(())
    }

    fn create_table(&mut self, create: &mut CreateTableStatement) -> Walked {
        let Some(place) = self.place_for(&create.name, create.temporary) else {
            return Ok(());
        };
        let database = self.database(&place);
        let name = create.name.name.as_str();
        // By the keyword TEMP alone, as SQLite does: `temp.name` is not one.
        self.whole(
            AuthAction::Insert,
            Some(catalog_table(create.temporary)),
            None,
            Some(&database),
        )?;
        let action = if create.temporary {
            AuthAction::CreateTempTable
        } else {
            AuthAction::CreateTable
        };
        self.whole(action, Some(name), None, Some(&database))?;
        if create.if_not_exists && self.relation_in(place.clone(), name).is_some() {
            return Ok(());
        }
        let mut counts = false;
        match &mut create.body {
            CreateTableBody::AsSelect(select) => {
                self.select(select, Role::Nested)?;
            }
            CreateTableBody::Columns {
                columns,
                constraints,
            } => {
                counts = is_autoincrement(columns, constraints);
                let keys = DeclaredKeys::of(columns, constraints, create.without_rowid);
                let table = Relation {
                    name: name.to_owned(),
                    database,
                    place: place.clone(),
                    columns: columns
                        .iter()
                        .map(|column| Column::visible(column.name.as_str()))
                        .collect(),
                    rowid: (!create.without_rowid).then(|| keys.rowid.clone()),
                    view: None,
                    is_virtual: false,
                };
                self.columns_and_constraints(&table, columns, constraints, keys.indexes)?;
            }
        }
        self.fills_in_entry(&place)?;
        if counts && self.relation_in(place.clone(), SEQUENCE).is_none() {
            self.creates_own_table(&place, SEQUENCE)?;
        }
        Ok(())
    }

    fn columns_and_constraints(
        &mut self,
        table: &Relation,
        columns: &[ColumnDef],
        constraints: &[TableConstraint],
        keys: Vec<Key>,
    ) -> Walked {
        for column in columns {
            self.defaults(column)?;
        }
        let in_temp = table.place == Place::Temp;
        let catalog = Some(catalog_table(in_temp));
        let database = Some(table.database.as_str());
        let mut made: Vec<Key> = Vec::new();
        for key in keys {
            self.requires(AuthAction::Insert, catalog, None, database)?;
            // One that is there already is asked about under the next name,
            // which it does not get.
            let index = format!("sqlite_autoindex_{}_{}", table.name, made.len() + 1);
            let action = if in_temp {
                AuthAction::CreateTempIndex
            } else {
                AuthAction::CreateIndex
            };
            self.requires(action, Some(&index), Some(&table.name), database)?;
            for (column, _) in &key {
                let column = table.reported_column(column).unwrap_or(column);
                self.needs(&table.name, &[column], &table.database)?;
            }
            if !made.contains(&key) {
                self.requires(AuthAction::Insert, catalog, None, database)?;
                made.push(key);
            }
        }
        let own = QualifiedName::bare(table.name.clone());
        let source = self.table(table, table.name.clone(), &own);
        self.scopes.push(Scope::of(vec![source]));
        for constraint in columns.iter().flat_map(|column| &column.constraints) {
            if let ColumnConstraintKind::Check(expr)
            | ColumnConstraintKind::Generated { expr, .. } = &constraint.kind
            {
                self.definition(expr)?;
            }
        }
        for constraint in constraints {
            if let TableConstraintKind::Check(expr) = &constraint.kind {
                self.definition(expr)?;
            }
        }
        self.scopes.pop();
        Ok(())
    }

    fn create_index(&mut self, create: &CreateIndexStatement) -> Walked {
        // An index follows its table to TEMP.
        let in_temp =
            create.name.schema.is_none() && self.relation_in(Place::Temp, &create.table).is_some();
        let Some(place) = self.place_for(&create.name, in_temp) else {
            return Ok(());
        };
        let database = self.database(&place);
        let Some(table) = self.relation_in(place, &create.table) else {
            let table = QualifiedName::qualified(database, create.table.clone());
            self.shared.miss(no_such("table", &table));
            return Ok(());
        };
        let name = create.name.name.as_str();
        if create.if_not_exists && self.index_in(&table.place, name).is_some() {
            return Ok(());
        }
        let in_temp = table.place == Place::Temp;
        let catalog = Some(catalog_table(in_temp));
        let database = Some(table.database.as_str());
        self.whole(AuthAction::Insert, catalog, None, database)?;
        let action = if in_temp {
            AuthAction::CreateTempIndex
        } else {
            AuthAction::CreateIndex
        };
        self.whole(action, Some(name), Some(&table.name), database)?;
        let own = QualifiedName::bare(table.name.clone());
        let source = self.table(&table, table.name.clone(), &own);
        self.scopes.push(Scope::of(vec![source]));
        // The index is filled with what these read. With a value hidden it
        // would not fit its table.
        let fixed = std::mem::replace(&mut self.fixed, true);
        let terms = create.columns.iter().map(|column| &column.expr);
        for expr in create.where_clause.iter().chain(terms) {
            self.definition(expr)?;
        }
        self.fixed = fixed;
        self.scopes.pop();
        self.requires(AuthAction::Insert, catalog, None, database)?;
        self.requires(AuthAction::Reindex, Some(name), None, database)
    }

    /// The body of a view is asked about where the view is read.
    fn create_view(&mut self, create: &CreateViewStatement) -> Walked {
        let Some(place) = self.place_for(&create.name, create.temporary) else {
            return Ok(());
        };
        let database = self.database(&place);
        let name = create.name.name.as_str();
        self.whole(
            AuthAction::Insert,
            Some(catalog_table(create.temporary)),
            None,
            Some(&database),
        )?;
        let action = if create.temporary {
            AuthAction::CreateTempView
        } else {
            AuthAction::CreateView
        };
        self.whole(action, Some(name), None, Some(&database))?;
        if create.if_not_exists && self.relation_in(place.clone(), name).is_some() {
            return Ok(());
        }
        self.fills_in_entry(&place)
    }

    /// The body of a trigger is asked about where the trigger can fire.
    fn create_trigger(&mut self, create: &CreateTriggerStatement) -> Walked {
        if self.place_for(&create.name, create.temporary).is_none() {
            return Ok(());
        }
        let own_schema = create.name.schema.as_deref();
        let in_temp_schema = own_schema.is_some_and(|schema| schema.eq_ignore_ascii_case("temp"));
        let table = QualifiedName {
            schema: create.table_schema.clone().or_else(|| {
                own_schema
                    .filter(|_| !create.temporary && !in_temp_schema)
                    .map(str::to_owned)
            }),
            name: create.table.clone(),
        };
        let Some(table) = self.target(&table) else {
            return Ok(());
        };
        let on_temp = table.place == Place::Temp;
        let place = if create.temporary || in_temp_schema {
            Place::Temp
        } else {
            table.place.clone()
        };
        let name = create.name.name.as_str();
        if create.if_not_exists && self.trigger_in(&place, name).is_some() {
            return Ok(());
        }
        let database = self.database(&place);
        let action = if place == Place::Temp {
            AuthAction::CreateTempTrigger
        } else {
            AuthAction::CreateTrigger
        };
        self.whole(action, Some(name), Some(&table.name), Some(&database))?;
        self.whole(
            AuthAction::Insert,
            Some(catalog_table(on_temp)),
            None,
            Some(&table.database),
        )?;
        self.requires(
            AuthAction::Insert,
            Some(catalog_table(place == Place::Temp)),
            None,
            Some(&database),
        )
    }

    fn create_virtual_table(&mut self, create: &CreateVirtualTableStatement) -> Walked {
        let Some(place) = self.place_for(&create.name, false) else {
            return Ok(());
        };
        let database = self.database(&place);
        let name = create.name.name.as_str();
        self.whole(
            AuthAction::Insert,
            Some(catalog_table(false)),
            None,
            Some(&database),
        )?;
        if create.if_not_exists && self.relation_in(place.clone(), name).is_some() {
            return Ok(());
        }
        self.whole(
            AuthAction::CreateVtable,
            Some(name),
            Some(&create.module),
            Some(&database),
        )?;
        self.fills_in_entry(&place)
    }

    // ── DROP and ALTER ──────────────────────────────────────────────────

    fn drop_relation(&mut self, drop: &DropStatement) -> Walked {
        let as_view = matches!(drop.object_type, DropObjectType::View);
        let Some(relation) = self.relation(&drop.name) else {
            self.not_there(drop, if as_view { "view" } else { "table" });
            return Ok(());
        };
        let in_temp = relation.place == Place::Temp;
        let module = self.module_of(&relation).filter(|_| !as_view);
        let action = match (as_view, in_temp) {
            _ if module.is_some() => AuthAction::DropVtable,
            (true, true) => AuthAction::DropTempView,
            (true, false) => AuthAction::DropView,
            (false, true) => AuthAction::DropTempTable,
            (false, false) => AuthAction::DropTable,
        };
        let database = Some(relation.database.as_str());
        let name = Some(relation.name.as_str());
        let catalog = Some(catalog_table(in_temp));
        self.whole(AuthAction::Delete, catalog, None, database)?;
        self.whole(action, name, module.as_deref(), database)?;
        self.whole(AuthAction::Delete, name, None, database)?;
        if as_view != relation.view.is_some() {
            // Refused: "use DROP VIEW to delete view v", or the other way.
            return Ok(());
        }
        self.forgets_statistics(&relation.place, "tbl")?;
        if !as_view && module.is_none() {
            self.rows_leave(&relation)?;
        }
        for (trigger, temporary) in self.triggers_on(&relation) {
            let place = if temporary {
                Place::Temp
            } else {
                relation.place.clone()
            };
            self.drops_trigger(&place, &trigger, &relation.name, false)?;
        }
        let counts = self.on(&relation.place, |conn| {
            let key = relation.name.to_ascii_lowercase();
            if in_temp {
                conn.temp_autoincrement_tables.borrow().contains(&key)
            } else {
                conn.autoincrement_tables.borrow().contains(&key)
            }
        });
        if counts == Some(true) {
            self.requires(AuthAction::Delete, Some(SEQUENCE), None, database)?;
            self.needs(SEQUENCE, &["name"], &relation.database)?;
        }
        self.deletes_entries(&relation.place, &["tbl_name", "type"])?;
        if as_view || module.is_some() {
            return Ok(());
        }
        self.frees_root_page(&relation.place)
    }

    /// Dropping a table deletes its rows, for the foreign keys on it.
    fn rows_leave(&mut self, table: &Relation) -> Walked {
        let statement = self.context.clone();
        let in_temp = table.place == Place::Temp;
        let change = RowChange {
            event: TriggerEvent::Delete,
            upsert_updates: Vec::new(),
            replaces: false,
            many: true,
        };
        self.at(&table.place, Context::default(), true, |walk| {
            if walk.conn.fk_cascade_propagation_enabled() {
                walk.foreign_keys(&table.name, in_temp, &change, &statement)?;
            }
            Ok(())
        })
    }

    fn drop_index(&mut self, drop: &DropStatement) -> Walked {
        let found = self.find_in(drop.name.schema.as_deref(), |place| {
            self.index_in(place, &drop.name.name)
        });
        let Some((place, (index, table))) = found else {
            self.not_there(drop, "index");
            return Ok(());
        };
        if self.on(&place, |conn| {
            conn.index_is_implicit_autoindex(&index, &table)
        }) == Some(true)
        {
            self.shared.miss(FrankenError::FunctionError(
                "index associated with UNIQUE or PRIMARY KEY constraint cannot be dropped"
                    .to_owned(),
            ));
            return Ok(());
        }
        let in_temp = place == Place::Temp;
        let database = self.database(&place);
        self.whole(
            AuthAction::Delete,
            Some(catalog_table(in_temp)),
            None,
            Some(&database),
        )?;
        let action = if in_temp {
            AuthAction::DropTempIndex
        } else {
            AuthAction::DropIndex
        };
        self.whole(action, Some(&index), Some(&table), Some(&database))?;
        self.deletes_entries(&place, &["name", "type"])?;
        self.forgets_statistics(&place, "idx")?;
        self.frees_root_page(&place)
    }

    fn drop_trigger(&mut self, drop: &DropStatement) -> Walked {
        let found = self.find_in(drop.name.schema.as_deref(), |place| {
            self.trigger_in(place, &drop.name.name)
        });
        let Some((place, (trigger, table))) = found else {
            self.not_there(drop, "trigger");
            return Ok(());
        };
        self.drops_trigger(&place, &trigger, &table, true)
    }

    fn not_there(&mut self, drop: &DropStatement, kind: &str) {
        if !drop.if_exists {
            self.shared.miss(no_such(kind, &drop.name));
        }
    }

    /// `alone`: the statement drops nothing else.
    fn drops_trigger(&self, place: &Place, trigger: &str, table: &str, alone: bool) -> Walked {
        let in_temp = *place == Place::Temp;
        let database = self.database(place);
        let ask = |action, first: &str, second: Option<&str>| {
            if alone {
                self.whole(action, Some(first), second, Some(&database))
            } else {
                self.requires(action, Some(first), second, Some(&database))
            }
        };
        let action = if in_temp {
            AuthAction::DropTempTrigger
        } else {
            AuthAction::DropTrigger
        };
        ask(action, trigger, Some(table))?;
        ask(AuthAction::Delete, catalog_table(in_temp), None)?;
        self.deletes_entries(place, &["name", "type"])
    }

    fn alter_table(&mut self, alter: &AlterTableStatement) -> Walked {
        let Some(table) = self.target(&alter.table) else {
            return Ok(());
        };
        if table.view.is_some() {
            self.shared
                .miss(alter_view_error(&table.name, &alter.action));
            return Ok(());
        }
        let mut dropped = None;
        match &alter.action {
            AlterTableAction::AddColumn(column) => self.defaults(column)?,
            AlterTableAction::DropColumn(column) => dropped = Some(column.as_str()),
            AlterTableAction::RenameTo(_) | AlterTableAction::RenameColumn { .. } => {}
        }
        // The database comes first here, and the column in its place.
        self.whole(
            AuthAction::AlterTable,
            Some(&table.database),
            Some(&table.name),
            dropped,
        )
    }

    // ── Transactions, databases and maintenance ─────────────────────────

    pub(super) fn transaction(&self, operation: &str) -> Walked {
        self.whole(AuthAction::Transaction, Some(operation), None, None)
    }

    fn savepoint(&self, operation: &str, name: &str) -> Walked {
        self.whole(AuthAction::Savepoint, Some(operation), Some(name), None)
    }

    /// The file is told where the statement spells it, and not where it has
    /// to be computed.
    fn attach(&mut self, attach: &mut AttachStatement) -> Walked {
        let file = string_literal(&attach.expr);
        self.operand(&mut attach.expr)?;
        self.operand(&mut attach.schema)?;
        self.whole(AuthAction::Attach, file.as_deref(), None, None)
    }

    /// Walk an operand of a statement that runs from its text, in which
    /// nothing can be hidden.
    fn operand(&mut self, expr: &mut Expr) -> Walked {
        let fixed = std::mem::replace(&mut self.fixed, true);
        self.expr(expr)?;
        self.fixed = fixed;
        Ok(())
    }

    fn pragma(&self, pragma: &PragmaStatement) -> Walked {
        let argument = pragma
            .value
            .as_ref()
            .and_then(|value| self.pragma_argument(value));
        let schema = pragma.name.schema.as_deref();
        let database = schema
            .and_then(|schema| self.place_named(schema))
            .map(|place| self.database(&place));
        self.whole(
            AuthAction::Pragma,
            Some(&pragma.name.name),
            argument.as_deref(),
            database.as_deref().or(schema),
        )
    }

    /// A PRAGMA's argument as it is written, without quotes or a plus sign.
    fn pragma_argument(&self, value: &PragmaValue) -> Option<String> {
        if let Some(text) = pragma_identifier_text(value) {
            return Some(text.to_owned());
        }
        let (PragmaValue::Assign(expr) | PragmaValue::Call(expr)) = value;
        let span = expr.span();
        let written = self
            .conn
            .source_sql_stack
            .borrow()
            .last()
            .and_then(|sql| sql.get(span.start as usize..span.end as usize))
            .map(str::trim)
            .filter(|text| !text.is_empty())
            .map(str::to_owned);
        let text = written.or_else(|| pragma_numeric_value_text(expr))?;
        Some(if let Some(number) = text.strip_prefix('-') {
            format!("-{}", number.trim_start())
        } else {
            text.trim_start_matches('+').trim_start().to_owned()
        })
    }

    /// SQLite attaches a database to write the copy to.
    fn vacuum(&mut self, vacuum: &mut VacuumStatement) -> Walked {
        if let Some(schema) = &vacuum.schema
            && self.place_named(schema).is_none()
        {
            self.shared.miss(no_database(Some(schema)));
            return Ok(());
        }
        let file = match &mut vacuum.into {
            None => Some(String::new()),
            Some(into) => {
                let file = string_literal(into);
                self.operand(into)?;
                file
            }
        };
        self.requires(AuthAction::Attach, file.as_deref(), None, None)?;
        self.requires(AuthAction::Transaction, Some("BEGIN"), None, None)
    }

    fn reindex(&self, target: Option<&QualifiedName>) -> Walked {
        let collation = target.is_some_and(|target| {
            target.schema.is_none()
                && lock_unpoisoned(self.conn.collation_registry.as_ref()).contains(&target.name)
        });
        let mut indexes = Vec::new();
        if collation || target.is_none() {
            for place in self.places() {
                indexes.extend(self.reindexed(&place, target));
            }
        } else if let Some(target) = target {
            let name = target.name.as_str();
            let schema = target.schema.as_deref();
            let found = self
                .find_in(schema, |place| {
                    self.relation_in(place.clone(), name).map(|_| ())
                })
                .or_else(|| self.find_in(schema, |place| self.index_in(place, name).map(|_| ())));
            if let Some((place, ())) = found {
                let own = QualifiedName {
                    schema: Some(if place == Place::Temp { "temp" } else { "main" }.to_owned()),
                    name: name.to_owned(),
                };
                indexes = self.reindexed(&place, Some(&own));
            }
        }
        self.each(AuthAction::Reindex, &indexes)
    }

    /// The indexes REINDEX rebuilds in `place`: as many as the engine finds
    /// when it runs the statement, by the same function.
    fn reindexed(&self, place: &Place, target: Option<&QualifiedName>) -> Vec<(String, String)> {
        let database = self.database(place);
        self.on(place, |conn| {
            conn.resolve_reindex_targets(*place == Place::Temp, target)
                .unwrap_or_default()
        })
        .unwrap_or_default()
        .into_iter()
        .rev()
        .map(|target| (target.index.name, database.clone()))
        .collect()
    }

    fn analyze(&self, target: Option<&QualifiedName>) -> Walked {
        let mut tables = Vec::new();
        let Some(target) = target else {
            for place in self.places() {
                if place != Place::Temp {
                    tables.extend(self.analyzed(&place, None)?);
                }
            }
            return self.each(AuthAction::Analyze, &tables);
        };
        let database = target
            .schema
            .is_none()
            .then(|| self.place_named(&target.name))
            .flatten();
        if let Some(place) = database {
            tables = self.analyzed(&place, None)?;
        } else {
            let place = self
                .find_in(target.schema.as_deref(), |place| {
                    self.index_in(place, &target.name).map(|_| ())
                })
                .map(|(place, ())| place)
                .or_else(|| self.place_of(target));
            // Without one, the engine refuses the name.
            if let Some(place) = place {
                tables = self.analyzed(&place, Some(&target.name))?;
            }
        }
        self.each(AuthAction::Analyze, &tables)
    }

    /// Ask about the statistics table of `place`, and list the tables whose
    /// statistics are taken: all, or that of the given name or index.
    fn analyzed(&self, place: &Place, name: Option<&str>) -> Walked<Vec<(String, String)>> {
        let database = self.database(place);
        if self.relation_in(place.clone(), STATISTICS).is_none() {
            self.creates_own_table(place, STATISTICS)?;
        } else if let Some(name) = name {
            let by_index = self.index_in(place, name).is_some();
            self.forgets_statistics(place, if by_index { "idx" } else { "tbl" })?;
        }
        // The new ones are read back. Ignored, the planner goes without.
        self.permits(AuthAction::Select, None, None, None)?;
        for column in ["tbl", "idx", "stat"] {
            self.may_read(STATISTICS, column, &database)?;
        }
        let tables = self.on(place, |conn| {
            conn.pragma_table_schemas_for_scope(place.scope())
                .into_iter()
                .filter(|table| {
                    let wanted = name.is_none_or(|name| {
                        table.name.eq_ignore_ascii_case(name)
                            || table
                                .indexes
                                .iter()
                                .any(|index| index.name.eq_ignore_ascii_case(name))
                    });
                    wanted
                        && !has_sqlite_prefix(&table.name)
                        && table.root_page > 0
                        && !conn.table_name_is_virtual(&table.name)
                })
                .map(|table| (table.name.clone(), database.clone()))
                .collect()
        });
        Ok(tables.unwrap_or_default())
    }
}

fn no_database(schema: Option<&str>) -> FrankenError {
    FrankenError::FunctionError(format!("unknown database {}", schema.unwrap_or_default()))
}

fn string_literal(expr: &Expr) -> Option<String> {
    match expr {
        Expr::Literal(Literal::String(text), _) => Some(text.clone()),
        _ => None,
    }
}

fn is_autoincrement(columns: &[ColumnDef], constraints: &[TableConstraint]) -> bool {
    columns
        .iter()
        .flat_map(|column| &column.constraints)
        .any(|constraint| {
            matches!(
                constraint.kind,
                ColumnConstraintKind::PrimaryKey {
                    autoincrement: true,
                    ..
                }
            )
        })
        || constraints.iter().any(|constraint| {
            matches!(
                constraint.kind,
                TableConstraintKind::PrimaryKey {
                    autoincrement: true,
                    ..
                }
            )
        })
}

/// What a table's PRIMARY KEY and UNIQUE constraints come to.
struct DeclaredKeys {
    /// The key of each index SQLite makes for one, repeated ones included.
    indexes: Vec<Key>,
    /// What a read of the rowid is called.
    rowid: String,
}

impl DeclaredKeys {
    fn of(columns: &[ColumnDef], constraints: &[TableConstraint], without_rowid: bool) -> Self {
        let declared = |name: &str| {
            columns
                .iter()
                .find(|column| column.name.eq_ignore_ascii_case(name))
        };
        let collation =
            |name: &str| {
                declared(name)
                    .and_then(|column| {
                        column.constraints.iter().rev().find_map(|constraint| {
                            match &constraint.kind {
                                ColumnConstraintKind::Collate(collation) => {
                                    Some(collation.to_ascii_lowercase())
                                }
                                _ => None,
                            }
                        })
                    })
                    .unwrap_or_else(|| "binary".to_owned())
            };
        let key_of = |name: &str| (name.to_ascii_lowercase(), collation(name));
        let is_integer = |name: &str| {
            declared(name)
                .and_then(|column| column.type_name.as_ref())
                .is_some_and(|declared| {
                    declared.name.eq_ignore_ascii_case("INTEGER") && declared.arg1.is_none()
                })
        };
        // Each key, and whether it is a PRIMARY KEY that can be the rowid.
        let mut keys: Vec<(Key, bool)> = Vec::new();
        for column in columns {
            for constraint in &column.constraints {
                match &constraint.kind {
                    ColumnConstraintKind::PrimaryKey { direction, .. } => {
                        let ascending = *direction != Some(SortDirection::Desc);
                        keys.push((vec![key_of(&column.name)], ascending));
                    }
                    ColumnConstraintKind::Unique { .. } => {
                        keys.push((vec![key_of(&column.name)], false));
                    }
                    _ => {}
                }
            }
        }
        for constraint in constraints {
            let (terms, primary) = match &constraint.kind {
                TableConstraintKind::PrimaryKey { columns, .. } => (columns, true),
                TableConstraintKind::Unique { columns, .. } => (columns, false),
                TableConstraintKind::Check(_) | TableConstraintKind::ForeignKey { .. } => continue,
            };
            let key = terms
                .iter()
                .filter_map(|term| {
                    let name = bare_column(&term.expr)?;
                    let own = match &term.expr {
                        Expr::Collate { collation, .. } => Some(collation),
                        _ => term.collation.as_ref(),
                    };
                    Some((
                        name.to_ascii_lowercase(),
                        own.map_or_else(|| collation(name), |own| own.to_ascii_lowercase()),
                    ))
                })
                .collect();
            keys.push((key, primary));
        }
        let mut indexes = Vec::new();
        let mut integer_key = None;
        for (key, may_be_rowid) in keys {
            match key.as_slice() {
                [(only, _)] if may_be_rowid && is_integer(only) => integer_key = Some(key),
                _ => indexes.push(key),
            }
        }
        let rowid = integer_key
            .as_ref()
            .and_then(|key| declared(&key[0].0))
            .map_or_else(|| "ROWID".to_owned(), |column| column.name.clone());
        if without_rowid {
            indexes.extend(integer_key);
        }
        Self { indexes, rowid }
    }
}
