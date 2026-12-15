//! bd-lfprw: VACUUM writes each rowid-table record as stock stores it.
//!
//! Stock's VACUUM copies record bytes. FrankenSQLite rebuilds the file from
//! the rows it holds, so it must write what stock's records hold: NULL for an
//! INTEGER PRIMARY KEY column (the rowid is the cell's key) and, where
//! bd-wbefq's insert rule stores one, an integer for an integral real of a
//! REAL column. Writing the key's value or an 8-byte real grew a stock-written
//! 1M-row file 20% (34.05 MB against 28.39).
//!
//! Stock writes one file; stock VACUUMs one copy and FrankenSQLite another.
//! For the tables the rule covers, the record payload bytes of each table
//! (stock's `dbstat`) and the page count must equal stock's; every table must
//! read back the same values from both files; stock must find FrankenSQLite's
//! file sound. Tables the rule does not cover (indexed, CHECK, WITHOUT ROWID)
//! keep their reals, which only the values comparison holds them to.

use std::path::Path;

use fsqlite_core::connection::Connection;

const SETUP: &str = "
    CREATE TABLE ipk(id INTEGER PRIMARY KEY, a INTEGER, b TEXT, c REAL);
    CREATE TABLE plain(a INTEGER, c REAL, d);
    CREATE TABLE strict_t(id INTEGER PRIMARY KEY, c REAL, n INTEGER) STRICT;
    CREATE TABLE indexed(id INTEGER PRIMARY KEY, c REAL, t TEXT);
    CREATE INDEX indexed_c ON indexed(c);
    CREATE TABLE checked(id INTEGER PRIMARY KEY, c REAL CHECK (c >= -1e18));
    CREATE TABLE wr(k INTEGER PRIMARY KEY, c REAL) WITHOUT ROWID;
    WITH RECURSIVE s(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM s WHERE x < 3000)
    INSERT INTO ipk SELECT x, x % 97, 'row-' || x, x * 1.5 FROM s;
    WITH RECURSIVE s(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM s WHERE x < 3000)
    INSERT INTO plain SELECT x, CASE x % 4 WHEN 0 THEN NULL WHEN 1 THEN -0.0 ELSE x * 0.5 END, x * 2.0 FROM s;
    WITH RECURSIVE s(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM s WHERE x < 3000)
    INSERT INTO strict_t SELECT x, x * 2.0, x FROM s;
    WITH RECURSIVE s(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM s WHERE x < 3000)
    INSERT INTO indexed SELECT x, x * 2.0, 'i' || x FROM s;
    WITH RECURSIVE s(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM s WHERE x < 3000)
    INSERT INTO checked SELECT x, x * 3.0 FROM s;
    WITH RECURSIVE s(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM s WHERE x < 3000)
    INSERT INTO wr SELECT x, x * 4.0 FROM s;
";

/// The tables bd-wbefq's insert rule covers: their records must be stock's.
const RULE_TABLES: [&str; 3] = ["ipk", "plain", "strict_t"];
const ALL_TABLES: [&str; 6] = ["ipk", "plain", "strict_t", "indexed", "checked", "wr"];

fn stock_rows(path: &Path, sql: &str) -> Vec<String> {
    let conn = rusqlite::Connection::open(path).expect("stock open");
    let mut statement = conn.prepare(sql).expect("stock prepare");
    let width = statement.column_count();
    statement
        .query_map([], |row| {
            Ok((0..width)
                .map(|i| format!("{:?}", row.get_unwrap::<_, rusqlite::types::Value>(i)))
                .collect::<Vec<_>>()
                .join("|"))
        })
        .expect("stock query")
        .collect::<Result<Vec<_>, _>>()
        .expect("stock rows")
}

fn table_payload(path: &Path, table: &str) -> i64 {
    rusqlite::Connection::open(path)
        .expect("stock open")
        .query_row(
            "SELECT coalesce(sum(payload), 0) FROM dbstat WHERE name = ?1",
            [table],
            |row| row.get(0),
        )
        .expect("stock dbstat")
}

fn stock_scalar(path: &Path, sql: &str) -> String {
    rusqlite::Connection::open(path)
        .expect("stock open")
        .query_row(sql, [], |row| row.get::<_, rusqlite::types::Value>(0))
        .map(|value| format!("{value:?}"))
        .expect("stock scalar")
}

#[test]
fn vacuum_writes_rowid_records_as_stock_stores_them() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("tempdir");
        let template = dir.path().join("template.db");
        rusqlite::Connection::open(&template)
            .expect("stock open")
            .execute_batch(SETUP)
            .expect("stock setup");
        let stock_file = dir.path().join("stock.db");
        let fsqlite_file = dir.path().join("fsqlite.db");
        std::fs::copy(&template, &stock_file).expect("copy for stock");
        std::fs::copy(&template, &fsqlite_file).expect("copy for fsqlite");

        rusqlite::Connection::open(&stock_file)
            .expect("stock open")
            .execute_batch("VACUUM;")
            .expect("stock VACUUM");
        let conn = Connection::open(fsqlite_file.to_string_lossy().as_ref())
            .await
            .expect("fsqlite open");
        conn.execute("VACUUM;").await.expect("fsqlite VACUUM");
        conn.close().await.expect("fsqlite close");

        assert_eq!(stock_scalar(&fsqlite_file, "PRAGMA integrity_check;"), "Text(\"ok\")");
        for table in ALL_TABLES {
            let sql = format!("SELECT rowid, * FROM {table} ORDER BY 1");
            let sql = if table == "wr" {
                "SELECT *, typeof(c) FROM wr ORDER BY 1".to_owned()
            } else {
                sql.replace("SELECT rowid, *", "SELECT rowid, *, typeof(c)")
            };
            assert_eq!(
                stock_rows(&fsqlite_file, &sql),
                stock_rows(&stock_file, &sql),
                "{table}: values differ from stock's after VACUUM"
            );
        }
        for table in RULE_TABLES {
            assert_eq!(
                table_payload(&fsqlite_file, table),
                table_payload(&stock_file, table),
                "{table}: record bytes differ from stock's after VACUUM"
            );
        }
        // Every b-tree holds stock's bytes, and every rowid table fills
        // stock's pages. An index or WITHOUT ROWID b-tree, rebuilt by keyed
        // inserts, may leave its pages emptier than stock's copy
        // (bd-lfprw follow-up), so only its payload is compared.
        let layout = |path: &Path, name: &str| {
            stock_rows(
                path,
                &format!("SELECT count(*), sum(payload) FROM dbstat WHERE name = '{name}'"),
            )
        };
        for name in ALL_TABLES.iter().copied().chain(["indexed_c", "sqlite_schema"]) {
            let (fsqlite, stock) = (layout(&fsqlite_file, name), layout(&stock_file, name));
            if name == "wr" || name == "indexed_c" {
                let payload = |rows: &[String]| rows[0].split('|').nth(1).map(str::to_owned);
                assert_eq!(payload(&fsqlite), payload(&stock), "{name}: payload after VACUUM");
            } else {
                assert_eq!(fsqlite, stock, "{name}: pages and payload after VACUUM");
            }
        }
    });
}
