//! The rowids of the `sqlite_schema` rows.
//!
//! SQLite lists the rows of a schema table as they are stored: in the order
//! of creation, each under the rowid it got then, one above the highest rowid
//! of the moment. A connection answers a query of `sqlite_schema` from the
//! catalog it holds in memory, which is grouped by kind of object, so it keeps
//! the rowid of every row beside the catalog.
#[allow(clippy::wildcard_imports)]
use super::*;

/// The rowids of one schema table's rows.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(super) struct SchemaRowIds {
    /// Of tables, indexes and views, which share their names; by lowercase name.
    relations: HashMap<String, i64>,
    /// Of triggers, which may be called like a table; by lowercase name.
    triggers: HashMap<String, i64>,
}

impl SchemaRowIds {
    fn of_type(&mut self, type_: &str) -> &mut HashMap<String, i64> {
        if type_.eq_ignore_ascii_case("trigger") {
            &mut self.triggers
        } else {
            &mut self.relations
        }
    }

    fn get(&self, type_: &str, name: &str) -> Option<i64> {
        let rowids = if type_.eq_ignore_ascii_case("trigger") {
            &self.triggers
        } else {
            &self.relations
        };
        rowids.get(&name.to_ascii_lowercase()).copied()
    }

    pub(super) fn insert(&mut self, type_: &str, name: &str, rowid: i64) {
        self.of_type(type_).insert(name.to_ascii_lowercase(), rowid);
    }

    pub(super) fn remove(&mut self, type_: &str, name: &str) -> Option<i64> {
        self.of_type(type_).remove(&name.to_ascii_lowercase())
    }

    /// A renamed object keeps its row.
    pub(super) fn rename(&mut self, type_: &str, old_name: &str, new_name: &str) {
        if let Some(rowid) = self.remove(type_, old_name) {
            self.insert(type_, new_name, rowid);
        }
    }

    /// Take the rowid of a stored row, which names the object in its first
    /// two columns.
    pub(super) fn insert_row(&mut self, rowid: i64, row: &[SqliteValue]) {
        if let [SqliteValue::Text(type_), SqliteValue::Text(name), ..] = row {
            self.insert(type_.as_str(), name.as_str(), rowid);
        }
    }

    /// Forget a stored row.
    pub(super) fn remove_row(&mut self, row: &[SqliteValue]) {
        if let [SqliteValue::Text(type_), SqliteValue::Text(name), ..] = row {
            self.remove(type_.as_str(), name.as_str());
        }
    }

    pub(super) fn highest(&self) -> i64 {
        self.relations
            .values()
            .chain(self.triggers.values())
            .copied()
            .max()
            .unwrap_or(0)
    }

    /// Follow a schema table that is stored nowhere (TEMP's) to its present
    /// `objects`: those that are gone lose their rows, and those that are new
    /// get the next rowids, in the order given.
    pub(super) fn follow(&mut self, objects: &[(&str, String)]) {
        let mut present = Self::default();
        let mut new = Vec::new();
        for (type_, name) in objects {
            match self.get(type_, name) {
                Some(rowid) => present.insert(type_, name, rowid),
                None => new.push((*type_, name)),
            }
        }
        let mut next = present.highest();
        for (type_, name) in new {
            next += 1;
            present.insert(type_, name, next);
        }
        *self = present;
    }

    /// `rows` in the order of their rowids, with these. A row that has none
    /// follows the others, so that no object is ever left out.
    pub(super) fn in_order(&self, rows: Vec<Vec<SqliteValue>>) -> Vec<(i64, Vec<SqliteValue>)> {
        let mut next = self.highest();
        let mut numbered: Vec<(i64, Vec<SqliteValue>)> = rows
            .into_iter()
            .map(|row| {
                let known = match row.as_slice() {
                    [SqliteValue::Text(type_), SqliteValue::Text(name), ..] => {
                        self.get(type_.as_str(), name.as_str())
                    }
                    _ => None,
                };
                let rowid = known.unwrap_or_else(|| {
                    next += 1;
                    next
                });
                (rowid, row)
            })
            .collect();
        numbered.sort_by_key(|(rowid, _)| *rowid);
        numbered
    }
}

impl Connection {
    /// The rows of `main.sqlite_schema` as they are stored, with their rowids.
    pub(super) fn sqlite_master_rows(&self) -> Vec<(i64, Vec<SqliteValue>)> {
        self.master_rowids
            .borrow()
            .in_order(self.build_sqlite_master_rows())
    }

    /// The rows of `temp.sqlite_schema` in the order of creation, with their
    /// rowids.
    pub(super) fn sqlite_temp_master_rows(&self) -> Vec<(i64, Vec<SqliteValue>)> {
        self.temp_master_rowids
            .borrow()
            .in_order(self.build_sqlite_temp_master_rows())
    }

    /// Give the TEMP objects of the statement that just ran their rowids. One
    /// statement creates a table before the indexes of its constraints, and
    /// those before `sqlite_sequence`.
    pub(super) fn follow_temp_schema_rows(&self) {
        let objects = {
            let temp_table_names = self.temp_table_names.borrow();
            let mut objects = Vec::new();
            let mut sequence = None;
            for table in self.schema.borrow().iter() {
                if is_sqlite_schema_name(&table.name)
                    || !temp_table_names.contains(&table.name.to_ascii_lowercase())
                {
                    continue;
                }
                if table.name.eq_ignore_ascii_case("sqlite_sequence") {
                    sequence = Some(("table", table.name.clone()));
                    continue;
                }
                objects.push(("table", table.name.clone()));
                for index in &table.indexes {
                    // The primary key of a WITHOUT ROWID table has no row.
                    if !(table.declared_without_rowid() && table.index_is_primary_key(index)) {
                        objects.push(("index", index.name.clone()));
                    }
                }
            }
            objects.extend(sequence);
            for view in self.views.borrow().iter().filter(|view| view.temporary) {
                objects.push(("view", view.name.clone()));
            }
            for trigger in self.triggers.borrow().iter().filter(|t| t.temporary) {
                objects.push(("trigger", trigger.name.clone()));
            }
            objects
        };
        self.temp_master_rowids.borrow_mut().follow(&objects);
    }

    /// The tables of MAIN that a VACUUM rebuilds: all but a `sqlite_sequence`
    /// that no AUTOINCREMENT table is left to need.
    pub(super) fn tables_for_vacuum(&self) -> Vec<TableSchema> {
        let mut tables = self.main_table_schema();
        if self.autoincrement_tables.borrow().is_empty() {
            tables.retain(|table| !table.name.eq_ignore_ascii_case("sqlite_sequence"));
        }
        tables
    }

    /// The schema rows of MAIN in the order in which a VACUUM creates their
    /// objects. SQLite's makes `sqlite_sequence` with the first AUTOINCREMENT
    /// table, wherever the row is stored.
    pub(super) fn sqlite_master_entries_for_rebuild(
        &self,
    ) -> Vec<crate::compat_persist::SqliteMasterEntry> {
        let mut entries: Vec<_> = self
            .sqlite_master_rows()
            .into_iter()
            .filter_map(|(_, row)| match row.as_slice() {
                [
                    SqliteValue::Text(type_),
                    SqliteValue::Text(name),
                    SqliteValue::Text(tbl_name),
                    SqliteValue::Integer(root_page),
                    sql,
                ] => {
                    let sql = match sql {
                        SqliteValue::Text(text) => Some(text.to_string()),
                        SqliteValue::Null => None,
                        _ => return None,
                    };
                    Some((
                        type_.to_string(),
                        name.to_string(),
                        tbl_name.to_string(),
                        u32::try_from(*root_page).ok()?,
                        sql,
                    ))
                }
                _ => None,
            })
            .collect();
        let is_table = |entry: &crate::compat_persist::SqliteMasterEntry| entry.0 == "table";
        if let Some(sequence) = entries
            .iter()
            .position(|entry| is_table(entry) && entry.1.eq_ignore_ascii_case("sqlite_sequence"))
        {
            let sequence = entries.remove(sequence);
            let autoincrement = self.autoincrement_tables.borrow();
            let place = entries
                .iter()
                .position(|entry| {
                    is_table(entry) && autoincrement.contains(&entry.1.to_ascii_lowercase())
                })
                .map_or(entries.len(), |first| first + 1);
            entries.insert(place, sequence);
        }
        entries
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row(type_: &str, name: &str) -> Vec<SqliteValue> {
        vec![
            SqliteValue::Text(type_.into()),
            SqliteValue::Text(name.into()),
        ]
    }

    #[test]
    fn rows_come_in_the_order_of_their_rowids() {
        let mut rowids = SchemaRowIds::default();
        rowids.insert("table", "T", 4);
        rowids.insert("trigger", "t", 2);
        rowids.insert("index", "i", 7);
        let ordered = rowids.in_order(vec![
            row("table", "t"),
            row("view", "unknown"),
            row("index", "I"),
            row("trigger", "T"),
        ]);
        assert_eq!(
            ordered,
            vec![
                (2, row("trigger", "T")),
                (4, row("table", "t")),
                (7, row("index", "I")),
                (8, row("view", "unknown")),
            ]
        );
    }

    #[test]
    fn a_table_without_storage_numbers_new_objects_above_the_present_ones() {
        let object = |type_: &'static str, name: &str| (type_, name.to_owned());
        let mut rowids = SchemaRowIds::default();
        rowids.follow(&[object("table", "a"), object("table", "b")]);
        rowids.follow(&[
            object("table", "a"),
            object("table", "b"),
            object("trigger", "a"),
        ]);
        assert_eq!(rowids.get("trigger", "a"), Some(3));

        // The highest row goes: the next object takes its rowid. A lower one
        // leaves a hole.
        rowids.follow(&[object("table", "b")]);
        rowids.follow(&[object("table", "b"), object("view", "c")]);
        assert_eq!(rowids.get("table", "a"), None);
        assert_eq!(rowids.get("table", "b"), Some(2));
        assert_eq!(rowids.get("view", "c"), Some(3));

        rowids.rename("table", "b", "b2");
        rowids.follow(&[object("table", "b2"), object("view", "c")]);
        assert_eq!(rowids.get("table", "b2"), Some(2));
    }
}
