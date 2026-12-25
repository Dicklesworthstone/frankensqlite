#![recursion_limit = "512"]

//! bd-6lijo: with several min()/max() aggregates SQLite reads the bare columns
//! from the row the LAST one (in the order it collects aggregates: result
//! columns, then ORDER BY, then HAVING) last chose, because each min()/max()
//! step resets the shared skip register. `SELECT c, max(a), b ... GROUP BY c
//! HAVING min(a) > 0` reads b from the min() row. fsqlite gave up tracking
//! with a second min()/max() and read the group's first row (or, on the join
//! path, another row), which is neither extremum. Separately, the detector
//! resolved a HAVING name to a result alias even when a FROM column shares the
//! name, while the evaluator (GH#174) resolves the column first, so
//! `SELECT c, max(a) AS b ... HAVING b >= 'y'` lost the tracking.
//!
//! Each query is compared with rusqlite, ad hoc and prepared, in memory and
//! file-backed.

use fsqlite_core::connection::Connection;
use fsqlite_types::value::SqliteValue;

fn tag_f(v: &SqliteValue) -> String {
    match v {
        SqliteValue::Null => "NULL".to_owned(),
        SqliteValue::Integer(n) => n.to_string(),
        SqliteValue::Float(f) => format!("{f}"),
        SqliteValue::Text(s) => format!("'{s}'"),
        SqliteValue::Blob(b) => format!("blob{b:?}"),
    }
}

fn tag_r(v: &rusqlite::types::Value) -> String {
    match v {
        rusqlite::types::Value::Null => "NULL".to_owned(),
        rusqlite::types::Value::Integer(n) => n.to_string(),
        rusqlite::types::Value::Real(f) => format!("{f}"),
        rusqlite::types::Value::Text(s) => format!("'{s}'"),
        rusqlite::types::Value::Blob(b) => format!("blob{b:?}"),
    }
}

const SETUP: &[&str] = &[
    "CREATE TABLE t(c, a, b)",
    "INSERT INTO t VALUES (1,1,'x1'),(1,5,'y1'),(1,3,'z1'),(2,7,'x2'),(2,9,'y2'),(2,2,'z2'),\
     (3,4,'x3'),(3,4,'y3'),(3,NULL,'z3'),(4,6,'p4'),(4,1,'q4'),(4,6,'r4')",
    "CREATE TABLE u(id INTEGER PRIMARY KEY, c)",
    "INSERT INTO u VALUES (1,1),(2,2),(3,3),(4,4)",
];

const QUERIES: &[&str] = &[
    // The last min()/max() decides, grouped.
    "SELECT c, max(a), b FROM t GROUP BY c HAVING min(a) > 0 ORDER BY c",
    "SELECT c, min(a), max(a), b FROM t GROUP BY c ORDER BY c",
    "SELECT c, max(a), min(a), b FROM t GROUP BY c ORDER BY c",
    "SELECT c, max(a), b FROM t GROUP BY c HAVING max(a) > min(a) ORDER BY c",
    "SELECT c, max(a), b FROM t GROUP BY c ORDER BY min(a), c",
    "SELECT c, max(a) - min(a), b FROM t GROUP BY c ORDER BY c",
    "SELECT c, max(a), b, min(a), max(a) + 0 FROM t GROUP BY c ORDER BY c",
    // Join and non-flattened subquery paths.
    "SELECT t.c, max(t.a), t.b FROM t JOIN u ON u.c = t.c GROUP BY t.c HAVING min(t.a) > 0 \
     ORDER BY t.c",
    "SELECT t.c, min(t.a), max(t.a), t.b FROM t JOIN u ON u.c = t.c GROUP BY t.c ORDER BY t.c",
    "SELECT c, max(a), b FROM (SELECT * FROM t ORDER BY b) GROUP BY c HAVING min(a) > 0 \
     ORDER BY c",
    // Whole table. A prepared statement the bytecode cannot track (an ORDER
    // BY aggregate, a wrapper reading a bare column, DISTINCT) takes the
    // interpreter, as ad hoc execution does.
    "SELECT max(a), b FROM t HAVING min(a) > 0",
    "SELECT max(a), min(a), b FROM t",
    "SELECT min(a), max(a), b FROM t",
    "SELECT max(a) - min(a), b FROM t",
    "SELECT max(a), b FROM t ORDER BY min(a)",
    "SELECT max(a) || ':' || b FROM t",
    "SELECT max(DISTINCT a), b FROM t",
    // A HAVING name that is both a FROM column and a result alias is the column.
    "SELECT c, max(a) AS b FROM t GROUP BY c HAVING b >= 'y' ORDER BY c",
    "SELECT c, min(a) AS b FROM t GROUP BY c HAVING b < 'y' ORDER BY c",
    "SELECT max(a) AS b FROM t HAVING b >= 'y'",
    // Aliases that name no column still stand for the result expression.
    "SELECT c, max(a) AS m, b FROM t GROUP BY c HAVING m > 4 AND b > 'x' ORDER BY c",
    "SELECT c, max(a) AS a, b FROM t GROUP BY c HAVING a > 4 ORDER BY c",
];

/// `s` has no index on its key `k`, `ks` has one, `w` has no rowid.
const STAR_SETUP: &[&str] = &[
    "CREATE TABLE s(id INTEGER PRIMARY KEY, a, b, k)",
    "INSERT INTO s VALUES (1,'r1',5,1),(2,'r2',9,1),(3,'r3',7,1),(4,'r4',2,2),(5,'r5',8,2),\
     (6,'r6',1,2),(7,'r7',NULL,3)",
    "CREATE TABLE ks(id INTEGER PRIMARY KEY, a, b, k)",
    "INSERT INTO ks SELECT * FROM s",
    "CREATE INDEX ks_k ON ks(k)",
    "CREATE TABLE w(p TEXT PRIMARY KEY, b, k) WITHOUT ROWID",
    "INSERT INTO w VALUES ('a',1,1),('b',3,1),('c',2,1),('d',4,2),('e',0,2)",
    "CREATE TABLE n(sid, note)",
    "INSERT INTO n VALUES (1,'n1'),(2,'n2'),(3,'n3'),(5,'n5'),(6,'n6')",
    "CREATE VIEW latest AS SELECT s.*, max(b) AS mb FROM s GROUP BY k",
    "CREATE VIRTUAL TABLE f USING fts5(title, body)",
    "INSERT INTO f(rowid, title, body) VALUES (1,'Hello, world','one running'),\
     (2,'open','two walks'),(3,'one twofold','Hello'),(4,'state','run')",
];

/// The latest row of each group is written with a star as often as with the
/// columns' names, and is the same row.
const STAR_QUERIES: &[&str] = &[
    "SELECT s.*, max(b) FROM s GROUP BY k",
    "SELECT *, max(b) FROM s GROUP BY k",
    "SELECT s.*, min(b) FROM s GROUP BY k ORDER BY k DESC",
    "SELECT id, a, b, k, max(b) FROM s GROUP BY k",
    "SELECT s.*, max(b) FROM s",
    "SELECT s.*, max(b) FROM s WHERE k = 2",
    "SELECT s.*, max(b) FROM s WHERE k < 3 GROUP BY k",
    "SELECT ks.*, max(b) FROM ks GROUP BY k",
    "SELECT ks.*, max(b) FROM ks GROUP BY k LIMIT 1",
    "SELECT ks.*, min(b) FROM ks WHERE id <> 6 GROUP BY k",
    "SELECT w.*, max(b) FROM w GROUP BY k",
    "SELECT w.*, max(b) FROM w",
    // The last min()/max() decides here too, wherever it stands.
    "SELECT s.*, max(b), min(b) FROM s GROUP BY k",
    "SELECT s.* FROM s GROUP BY k ORDER BY max(b)",
    "SELECT s.* FROM s GROUP BY k HAVING max(b) > 0",
    "SELECT s.*, max(b) AS m FROM s GROUP BY k HAVING m > 8",
    "SELECT s.*, count(*), max(b) FROM s GROUP BY k",
    "SELECT s.*, max(b) FILTER (WHERE b < 9) FROM s GROUP BY k",
    "SELECT s.*, max(DISTINCT b) FROM s GROUP BY k",
    "SELECT s.*, max(b) FROM s GROUP BY a > 'r2'",
    // Without one the star stays with the group's row as before.
    "SELECT s.*, count(*) FROM s WHERE id IN (1, 4) GROUP BY k",
    "SELECT s.*, n.*, max(b) FROM s JOIN n ON n.sid = s.id",
    "SELECT s.*, max(b) FROM s JOIN n ON n.sid = s.id GROUP BY k",
    "SELECT *, min(b) FROM s JOIN n ON n.sid = s.id GROUP BY k",
    "SELECT s.*, max(s.b) FROM s LEFT JOIN n ON n.sid = s.id GROUP BY s.k ORDER BY s.k",
    "SELECT x.* FROM (SELECT s.*, max(b) AS mb FROM s GROUP BY k) x JOIN n ON n.sid = x.id",
    "SELECT * FROM latest",
    "SELECT a FROM latest WHERE k = 2",
    "SELECT (SELECT x.a FROM (SELECT s.*, max(b) FROM s) x)",
    "SELECT DISTINCT s.*, max(b) FROM s GROUP BY k",
    "SELECT s.*, max(b) FROM s GROUP BY k UNION ALL SELECT s.*, min(b) FROM s GROUP BY k",
    "SELECT f.*, max(rowid) FROM f",
    "SELECT f.*, max(rowid) FROM f GROUP BY rowid > 2",
    "SELECT title FROM (SELECT f.*, min(rank) FROM f WHERE f MATCH 'hello')",
    "SELECT title FROM (SELECT f.*, min(rank) FROM f WHERE f MATCH 'hello OR run' \
     GROUP BY rowid > 2)",
];

async fn rows_f(conn: &Connection, sql: &str) -> Vec<Vec<String>> {
    conn.query(sql)
        .await
        .unwrap_or_else(|e| panic!("franken `{sql}`: {e:?}"))
        .iter()
        .map(|row| row.values().iter().map(tag_f).collect())
        .collect()
}

async fn rows_prepared(conn: &Connection, sql: &str) -> Vec<Vec<String>> {
    conn.prepare(sql)
        .await
        .unwrap_or_else(|e| panic!("franken prepare `{sql}`: {e:?}"))
        .query()
        .await
        .unwrap_or_else(|e| panic!("franken prepared query `{sql}`: {e:?}"))
        .iter()
        .map(|row| row.values().iter().map(tag_f).collect())
        .collect()
}

fn rows_r(conn: &rusqlite::Connection, sql: &str) -> Vec<Vec<String>> {
    let mut stmt = conn.prepare(sql).expect("rusqlite prepare");
    let ncol = stmt.column_count();
    stmt.query_map([], |row| {
        Ok((0..ncol)
            .map(|i| tag_r(&row.get::<_, rusqlite::types::Value>(i).unwrap()))
            .collect())
    })
    .expect("rusqlite query")
    .map(|r| r.unwrap())
    .collect()
}

#[test]
fn last_minmax_decides_the_bare_column_row() {
    agrees_with_sqlite(SETUP, QUERIES);
}

#[test]
fn a_star_beside_minmax_is_that_row_too() {
    agrees_with_sqlite(STAR_SETUP, STAR_QUERIES);
}

fn agrees_with_sqlite(setup: &'static [&str], queries: &'static [&str]) {
    for file_backed in [false, true] {
        asupersync::test_utils::run_test(|| async move {
            let dir = tempfile::tempdir().unwrap();
            let target = if file_backed {
                dir.path()
                    .join("bd_6lijo.db")
                    .to_string_lossy()
                    .into_owned()
            } else {
                ":memory:".to_owned()
            };
            let f = Connection::open(&target).await.unwrap();
            let r = rusqlite::Connection::open_in_memory().unwrap();
            for sql in setup {
                f.execute(sql).await.unwrap();
                r.execute(sql, []).unwrap();
            }
            for sql in queries {
                let stock = rows_r(&r, sql);
                assert_eq!(rows_f(&f, sql).await, stock, "query `{sql}`");
                assert_eq!(rows_prepared(&f, sql).await, stock, "prepared `{sql}`");
            }
        });
    }
}
