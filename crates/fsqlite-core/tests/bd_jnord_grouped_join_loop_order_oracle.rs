//! bd-jnord: a grouped two-table join hands order-sensitive aggregates its
//! rows in stock's loop order.
//!
//! `SELECT cust, group_concat(qty) FROM ord JOIN item ON item.ord = ord.id
//! GROUP BY cust`: stock scans item and finds each ord row by its INTEGER
//! PRIMARY KEY, so group_concat sees item in rowid order (ann: 10,1,7,5). The
//! automatic index on item that the written order would build gives 1,5,10,7,
//! which is what fsqlite produced for every join of a plain right table. The
//! group's bare columns (its first row) differ the same way.
//!
//! Stock oracle: each statement runs on a stock (bundled SQLite) and a
//! FrankenSQLite database with the same tables, rows and indexes, and must
//! return the same rows in the same order. Besides the joins stock reads right
//! table first (the flip), the cases keep the written order (LEFT and CROSS
//! JOIN, a left column no index leads, a collation, an expression on the left
//! side), where the automatic-index order must stay.

use fsqlite_core::connection::Connection;
use fsqlite_types::value::SqliteValue;
use rusqlite::types::ValueRef;

const TABLES: &[&str] = &[
    "CREATE TABLE ord(id INTEGER PRIMARY KEY, cust TEXT, code INT)",
    "CREATE TABLE item(id INTEGER PRIMARY KEY, ord INTEGER, prod INTEGER, qty INTEGER)",
    "INSERT INTO ord VALUES (1, 'ann', 1), (2, 'bob', 2), (3, 'ann', 3)",
    "INSERT INTO item VALUES (1, 1, 1, 10), (2, 1, 3, 1), (3, 2, 1, 2), (4, 2, 2, 4), \
     (5, 2, 4, 3), (6, 2, 9, 1), (7, 3, 5, 7), (8, 1, 6, 5)",
];

const TEXT_ORD: &[&str] = &[
    "CREATE TABLE ord(id INTEGER PRIMARY KEY, cust TEXT, code INT)",
    "CREATE TABLE item(id INTEGER PRIMARY KEY, ord TEXT, prod INTEGER, qty INTEGER)",
    "INSERT INTO ord VALUES (1, 'ann', 1), (2, 'bob', 2), (3, 'ann', 3)",
    "INSERT INTO item VALUES (1, 1, 1, 10), (2, 1, 3, 1), (3, 2, 1, 2), (4, 2, 2, 4), \
     (5, 2, 4, 3), (6, 2, 9, 1), (7, 3, 5, 7), (8, 1, 6, 5)",
];

const UNTYPED_ORD: &[&str] = &[
    "CREATE TABLE ord(id INTEGER PRIMARY KEY, cust TEXT, code INT)",
    "CREATE TABLE item(id INTEGER PRIMARY KEY, ord, prod INTEGER, qty INTEGER)",
    "INSERT INTO ord VALUES (1, 'ann', 1), (2, 'bob', 2), (3, 'ann', 3)",
    "INSERT INTO item VALUES (1, 1, 1, 10), (2, 1, 3, 1), (3, 2, 1, 2), (4, 2, 2, 4), \
     (5, 2, 4, 3), (6, 2, 9, 1), (7, 3, 5, 7), (8, 1, 6, 5)",
];

struct Case {
    /// What the case is: "flip" (stock reads item first), "written" (stock
    /// keeps the written order) or "other" (stock's choice turns on more).
    kind: &'static str,
    tables: &'static [&'static str],
    indexes: &'static [&'static str],
    sql: &'static str,
}

const fn case(kind: &'static str, indexes: &'static [&'static str], sql: &'static str) -> Case {
    Case {
        kind,
        tables: TABLES,
        indexes,
        sql,
    }
}

const CASES: &[Case] = &[
    // Stock scans item and seeks ord.
    case(
        "flip",
        &[],
        "SELECT cust, group_concat(qty) FROM ord JOIN item ON item.ord = ord.id GROUP BY cust",
    ),
    case(
        "flip",
        &[],
        "SELECT cust, group_concat(qty) FROM ord JOIN item ON ord.id = item.ord GROUP BY cust",
    ),
    case(
        "flip",
        &[],
        "SELECT cust, group_concat(qty) FROM ord, item WHERE item.ord = ord.id GROUP BY cust",
    ),
    case(
        "flip",
        &[],
        "SELECT cust, group_concat(qty) FROM ord INNER JOIN item ON item.ord = ord.id GROUP BY cust",
    ),
    case(
        "flip",
        &["CREATE INDEX io ON item(ord)"],
        "SELECT cust, group_concat(qty) FROM ord JOIN item ON item.ord = ord.id GROUP BY cust",
    ),
    case(
        "flip",
        &[],
        "SELECT cust, json_group_array(qty) FROM ord JOIN item ON item.ord = ord.id GROUP BY cust",
    ),
    case(
        "flip",
        &["CREATE INDEX io ON item(ord)"],
        "SELECT cust, json_group_array(qty) FROM ord JOIN item ON item.ord = ord.id GROUP BY cust",
    ),
    case(
        "flip",
        &["CREATE INDEX oc ON ord(code)"],
        "SELECT cust, group_concat(qty) FROM ord JOIN item ON item.ord = ord.code GROUP BY cust",
    ),
    case(
        "flip",
        &["CREATE UNIQUE INDEX oc ON ord(code)"],
        "SELECT cust, group_concat(qty) FROM ord JOIN item ON item.ord = ord.code GROUP BY cust",
    ),
    case(
        "flip",
        &[
            "CREATE INDEX io ON item(ord)",
            "CREATE INDEX oc ON ord(code)",
        ],
        "SELECT cust, group_concat(qty) FROM ord JOIN item ON item.ord = ord.code GROUP BY cust",
    ),
    case(
        "flip",
        &[],
        "SELECT cust, group_concat(qty) FROM ord JOIN item ON item.ord = ord.id WHERE ord.cust <> 'x' GROUP BY cust",
    ),
    case(
        "flip",
        &[],
        "SELECT cust, group_concat(qty) FROM ord JOIN item ON item.ord = ord.id WHERE item.qty > 0 GROUP BY cust",
    ),
    case(
        "flip",
        &[],
        "SELECT cust, group_concat(qty) FROM ord JOIN item ON item.ord = ord.id WHERE ord.cust = 'ann' GROUP BY cust",
    ),
    case(
        "flip",
        &[],
        "SELECT cust, group_concat(qty) FROM ord JOIN item ON item.ord = ord.id AND item.qty > 1 GROUP BY cust",
    ),
    case(
        "flip",
        &[],
        "SELECT cust, group_concat(qty) FROM ord JOIN item ON item.ord + 0 = ord.id GROUP BY cust",
    ),
    case(
        "flip",
        &[],
        "SELECT o.cust, group_concat(i.qty) FROM ord o JOIN item i ON i.ord = o.id GROUP BY o.cust",
    ),
    case(
        "flip",
        &[],
        "SELECT cust, prod FROM ord JOIN item ON item.ord = ord.id GROUP BY cust",
    ),
    case(
        "flip",
        &[],
        "SELECT cust, prod, count(*) FROM ord JOIN item ON item.ord = ord.id GROUP BY cust",
    ),
    case(
        "flip",
        &[],
        "SELECT cust, group_concat(qty, '/'), sum(qty) FROM ord JOIN item ON item.ord = ord.id GROUP BY cust HAVING count(*) > 1",
    ),
    case(
        "flip",
        &[],
        "SELECT ord.id, group_concat(qty) FROM ord JOIN item ON item.ord = ord.id GROUP BY ord.id",
    ),
    case(
        "flip",
        &[],
        "SELECT item.ord, group_concat(qty) FROM ord JOIN item ON item.ord = ord.id GROUP BY item.ord",
    ),
    case(
        "flip",
        &["CREATE INDEX ocu ON ord(cust)"],
        "SELECT ord.cust, group_concat(qty) FROM ord JOIN item ON item.ord = ord.id GROUP BY ord.cust",
    ),
    case(
        "flip",
        &[],
        "SELECT cust, group_concat(qty) FROM ord JOIN item ON item.ord = ord.id GROUP BY cust ORDER BY cust DESC",
    ),
    case(
        "flip",
        &[],
        "SELECT cust, (SELECT item.qty * 2), count(*) FROM ord JOIN item ON item.ord = ord.id GROUP BY cust",
    ),
    Case {
        kind: "flip",
        tables: TEXT_ORD,
        indexes: &[],
        sql: "SELECT cust, group_concat(qty) FROM ord JOIN item ON item.ord = ord.id GROUP BY cust",
    },
    Case {
        kind: "flip",
        tables: UNTYPED_ORD,
        indexes: &[],
        sql: "SELECT cust, group_concat(qty) FROM ord JOIN item ON item.ord = ord.id GROUP BY cust",
    },
    Case {
        kind: "flip",
        tables: TEXT_ORD,
        indexes: &["CREATE INDEX oc ON ord(code)"],
        sql: "SELECT cust, group_concat(qty) FROM ord JOIN item ON item.ord = ord.code GROUP BY cust",
    },
    // Stock keeps the written order and builds an automatic index on item.
    case(
        "written",
        &[],
        "SELECT cust, group_concat(qty) FROM ord LEFT JOIN item ON item.ord = ord.id GROUP BY cust",
    ),
    case(
        "written",
        &[],
        "SELECT cust, group_concat(qty) FROM ord CROSS JOIN item ON item.ord = ord.id GROUP BY cust",
    ),
    case(
        "written",
        &[],
        "SELECT cust, group_concat(qty) FROM ord JOIN item ON item.ord = ord.code GROUP BY cust",
    ),
    case(
        "written",
        &[],
        "SELECT cust, group_concat(qty) FROM ord JOIN item ON item.ord = ord.id + 0 GROUP BY cust",
    ),
    case(
        "written",
        &["CREATE INDEX oc ON ord(code)"],
        "SELECT cust, group_concat(qty) FROM ord JOIN item ON item.ord = ord.code COLLATE NOCASE GROUP BY cust",
    ),
    case(
        "written",
        &[],
        "SELECT cust, group_concat(qty) FROM ord JOIN item ON item.id = ord.code GROUP BY cust",
    ),
    case(
        "written",
        &[],
        "SELECT cust, group_concat(qty) FROM item JOIN ord ON item.ord = ord.id GROUP BY cust",
    ),
    // Shapes the flip does not model, where fsqlite already matches stock.
    // Those that still differ (a WHERE on either table, an index on
    // item(ord) grouped by it, an OR join) are bd-jnwhr.
    case(
        "other",
        &["CREATE INDEX ip ON item(prod)"],
        "SELECT cust, group_concat(qty) FROM ord JOIN item ON item.ord = ord.id WHERE item.prod = 1 GROUP BY cust",
    ),
    case(
        "other",
        &["CREATE INDEX ioq ON item(ord, qty)"],
        "SELECT cust, group_concat(qty) FROM ord JOIN item ON item.ord = ord.id GROUP BY cust",
    ),
    case(
        "other",
        &[],
        "SELECT cust, group_concat(qty) FROM ord JOIN item ON item.ord = ord.rowid GROUP BY cust",
    ),
];

fn value_text(value: &SqliteValue) -> String {
    format!("{value:?}")
}

fn stock_value_text(value: ValueRef<'_>) -> String {
    let value = match value {
        ValueRef::Null => SqliteValue::Null,
        ValueRef::Integer(value) => SqliteValue::Integer(value),
        ValueRef::Real(value) => SqliteValue::Float(value),
        ValueRef::Text(value) => {
            SqliteValue::Text(std::str::from_utf8(value).expect("UTF-8").into())
        }
        ValueRef::Blob(value) => SqliteValue::Blob(value.to_vec().into()),
    };
    value_text(&value)
}

fn stock_rows(db: &rusqlite::Connection, sql: &str) -> Result<Vec<Vec<String>>, String> {
    let mut statement = db.prepare(sql).map_err(|error| error.to_string())?;
    let width = statement.column_count();
    statement
        .query_map([], |row| {
            (0..width)
                .map(|i| row.get_ref(i).map(stock_value_text))
                .collect()
        })
        .map_err(|error| error.to_string())?
        .collect::<Result<Vec<_>, _>>()
        .map_err(|error| error.to_string())
}

async fn fsqlite_rows(conn: &Connection, sql: &str) -> Result<Vec<Vec<String>>, String> {
    conn.query(sql)
        .await
        .map(|rows| {
            rows.iter()
                .map(|row| row.values().iter().map(value_text).collect())
                .collect()
        })
        .map_err(|error| error.to_string())
}

#[test]
fn a_grouped_join_visits_rows_in_stocks_loop_order() {
    asupersync::test_utils::run_test(|| async {
        let mut differ = Vec::new();
        for case in CASES {
            let stock = rusqlite::Connection::open_in_memory().expect("stock open");
            let conn = Connection::open(":memory:").await.expect("fsqlite open");
            for &setup in case.tables.iter().chain(case.indexes) {
                stock.execute_batch(setup).expect("stock setup");
                conn.execute(setup).await.expect("fsqlite setup");
            }
            let theirs = stock_rows(&stock, case.sql);
            let ours = fsqlite_rows(&conn, case.sql).await;
            if theirs != ours {
                differ.push(format!(
                    "[{}] {} {:?}\n    stock   {theirs:?}\n    fsqlite {ours:?}",
                    case.kind, case.sql, case.indexes
                ));
            }
        }
        assert!(
            differ.is_empty(),
            "{} of {} statements differ from stock {}:\n{}",
            differ.len(),
            CASES.len(),
            rusqlite::version(),
            differ.join("\n")
        );
    });
}
