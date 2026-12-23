#![recursion_limit = "512"]

//! SQL-engine regression for truth-tested JSON membership; no financial data.
use std::sync::{Arc, atomic::{AtomicUsize, Ordering}};
use fsqlite_core::connection::Connection;
use fsqlite_error::Result;
use fsqlite_func::ScalarFunction;
use fsqlite_func::vtab::{ColumnContext, IndexInfo, VirtualTable, VirtualTableCursor, module_factory_from};
use fsqlite_types::cx::Cx;
use fsqlite_types::value::SqliteValue;

struct CountJson(Arc<AtomicUsize>);
impl ScalarFunction for CountJson {
    fn name(&self) -> &str { "count_json" }
    fn num_args(&self) -> i32 { 1 }
    fn invoke(&self, args: &[SqliteValue]) -> Result<SqliteValue> {
        self.0.fetch_add(1, Ordering::Relaxed);
        Ok(args[0].clone())
    }
}

#[test]
fn truth_tested_json_membership_materializes_once_and_preserves_nulls() {
    asupersync::test_utils::run_test(|| async {
        let conn = Connection::open(":memory:").await.unwrap();
        let stock = rusqlite::Connection::open_in_memory().unwrap();
        let setup = "CREATE TABLE probes(value); INSERT INTO probes VALUES(0),(1),(3),(NULL)";
        conn.execute(setup).await.unwrap();
        stock.execute_batch(setup).unwrap();
        let calls = Arc::new(AtomicUsize::new(0));
        conn.register_nondeterministic_scalar_function(CountJson(Arc::clone(&calls)));
        for wrapper in ["IS TRUE", "IS NOT TRUE", "IS FALSE", "IS NOT FALSE"] {
            for json in ["[0,1]", "[3,null]", "[]"] {
                let sql = format!("SELECT rowid FROM probes WHERE (value IN (SELECT value FROM json_each(count_json(?1)))) {wrapper} ORDER BY rowid");
                let oracle_sql = sql.replace("count_json(?1)", "?1");
                let expected = stock.prepare(&oracle_sql).unwrap().query_map([json], |r| r.get::<_,i64>(0)).unwrap().collect::<std::result::Result<Vec<_>,_>>().unwrap();
                calls.store(0, Ordering::Relaxed);
                let actual = conn.query_with_params(&sql, &[SqliteValue::Text(json.into())]).await.unwrap();
                let actual = actual.iter().map(|r| r.values()[0].clone()).collect::<Vec<_>>();
                assert_eq!(actual, expected.into_iter().map(SqliteValue::Integer).collect::<Vec<_>>(), "{wrapper} {json}");
                let count = calls.load(Ordering::Relaxed);
                eprintln!("membership wrapper={wrapper:?} json={json:?} materializations={count}");
                assert_eq!(count, 1, "uncorrelated RHS must be reused within this WHERE loop");
            }
        }
        // Correlated input must stay per-row, including through truth tests.
        calls.store(0, Ordering::Relaxed);
        let sql = "SELECT rowid FROM probes AS p WHERE (p.value IN (SELECT value FROM json_each(count_json(json_array(p.value))))) IS TRUE ORDER BY rowid";
        let rows = conn.query(sql).await.unwrap();
        assert_eq!(rows.iter().map(|r| r.values()[0].clone()).collect::<Vec<_>>(), vec![SqliteValue::Integer(1),SqliteValue::Integer(2),SqliteValue::Integer(3)]);
        assert_eq!(calls.load(Ordering::Relaxed), 4, "correlated RHS cannot reuse another row's array");
        // A skipped malformed RHS stays skipped; a reached one must error.
        calls.store(0, Ordering::Relaxed);
        assert_eq!(conn.query("SELECT rowid FROM probes WHERE 1 OR (value IN (SELECT value FROM json_each(count_json('[')))) IS NOT TRUE").await.unwrap().len(), 4);
        assert_eq!(calls.load(Ordering::Relaxed), 0);
        assert!(conn.query("SELECT rowid FROM probes WHERE (value IN (SELECT value FROM json_each(count_json('[')))) IS NOT TRUE").await.is_err());
        // Error cleanup must leave the next execution with a fresh memo.
        calls.store(0, Ordering::Relaxed);
        assert_eq!(conn.query("SELECT rowid FROM probes WHERE (value IN (SELECT value FROM json_each(count_json('[3]')))) IS TRUE").await.unwrap().len(), 1);
        assert_eq!(calls.load(Ordering::Relaxed), 1);
        // A replaced module that declares `value` leaves the subquery
        // uncorrelated, so stock 3.54.1 reads it once too (bd-ys76f).
        conn.register_module("JSON_EACH", Box::new(module_factory_from::<fsqlite_ext_json::JsonTreeVtab>()));
        calls.store(0, Ordering::Relaxed);
        let rows = conn.query("SELECT rowid FROM probes WHERE (value IN (SELECT value FROM json_each(count_json('[0,1]')))) IS TRUE ORDER BY rowid").await.unwrap();
        assert_eq!(rows.iter().map(|r| r.values()[0].clone()).collect::<Vec<_>>(), vec![SqliteValue::Integer(1), SqliteValue::Integer(2)]);
        assert_eq!(calls.load(Ordering::Relaxed), 1, "a replaced module's uncorrelated RHS is read once");
        conn.close().await.unwrap();
    });
}

/// Two rows, (0, 100) and (1, 101), whatever its argument is.
struct ItemExtra;

struct ItemExtraCursor(i64);

impl VirtualTable for ItemExtra {
    type Cursor = ItemExtraCursor;

    fn column_info(_args: &[&str]) -> Vec<(String, char)> {
        ["item", "extra", "arg"].map(|name| (name.to_owned(), 'A')).to_vec()
    }

    fn hidden_column_names(_args: &[&str]) -> Vec<String> {
        vec!["arg".to_owned()]
    }

    fn connect(_cx: &Cx, _args: &[&str]) -> Result<Self> {
        Ok(Self)
    }

    fn best_index(&self, info: &mut IndexInfo) -> Result<()> {
        info.estimated_cost = 1.0;
        Ok(())
    }

    fn open(&self) -> Result<Self::Cursor> {
        Ok(ItemExtraCursor(0))
    }
}

impl VirtualTableCursor for ItemExtraCursor {
    fn filter(&mut self, _cx: &Cx, _idx_num: i32, _idx_str: Option<&str>, _args: &[SqliteValue]) -> Result<()> {
        self.0 = 0;
        Ok(())
    }

    fn next(&mut self, _cx: &Cx) -> Result<()> {
        self.0 += 1;
        Ok(())
    }

    fn eof(&self) -> bool {
        self.0 > 1
    }

    fn column(&self, ctx: &mut ColumnContext, col: i32) -> Result<()> {
        ctx.set_value(match col {
            0 => SqliteValue::Integer(self.0),
            1 => SqliteValue::Integer(100 + self.0),
            _ => SqliteValue::Null,
        });
        Ok(())
    }

    fn rowid(&self) -> Result<i64> {
        Ok(self.0)
    }
}

/// bd-ys76f: a module registered over json_each decides which names are in
/// scope. `value` is not a column of this one, so it is the outer row's, and
/// `item` is. The answers are SQLite 3.54.1's with the same module written in
/// C; implementing one through rusqlite takes unsafe code.
#[test]
fn a_replaced_module_brings_its_own_columns_into_scope() {
    asupersync::test_utils::run_test(|| async {
        let conn = Connection::open(":memory:").await.unwrap();
        conn.execute("CREATE TABLE probes(value); INSERT INTO probes VALUES(0),(1),(3),(NULL)").await.unwrap();
        conn.register_module("JSON_EACH", Box::new(module_factory_from::<ItemExtra>()));
        for (sql, expected) in [
            ("SELECT rowid FROM probes WHERE value IN (SELECT value FROM json_each('x'))", "1;2;3"),
            ("SELECT rowid FROM probes WHERE value IN (SELECT item FROM json_each('x'))", "1;2"),
            ("SELECT rowid, (SELECT max(extra) FROM json_each('x') WHERE item = value) FROM probes", "1|100;2|101;3|NULL;4|NULL"),
            ("SELECT rowid, (SELECT sum(item + extra) FROM json_each('x')) FROM probes", "1|202;2|202;3|202;4|202"),
        ] {
            let rows = conn.query(sql).await.unwrap_or_else(|error| panic!("{sql}: {error}"));
            let actual = rows
                .iter()
                .map(|row| {
                    row.values()
                        .iter()
                        .map(|value| match value {
                            SqliteValue::Integer(n) => n.to_string(),
                            SqliteValue::Null => "NULL".to_owned(),
                            other => format!("{other:?}"),
                        })
                        .collect::<Vec<_>>()
                        .join("|")
                })
                .collect::<Vec<_>>()
                .join(";");
            assert_eq!(actual, expected, "{sql}");
        }
        assert!(conn.query("SELECT rowid, (SELECT key FROM json_each('x')) FROM probes").await.is_err(), "key is no column of the module");
        conn.close().await.unwrap();
    });
}
