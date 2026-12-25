#![recursion_limit = "512"]

//! GH #227 (bd-gh-virtual-generated-columns): in a FILE-BACKED database, a join
//! whose key is a VIRTUAL generated column must compute that column on read.
//! The file-backed join-scan fast path reconstructed only the physically stored
//! columns, leaving the VIRTUAL column uncomputed so the join matched nothing.
//! rusqlite is the oracle. Both engines use their own temp file (they cannot
//! share one), same DDL/DML, compared query results.

use fsqlite_core::connection::Connection;
use fsqlite_types::value::SqliteValue;

fn tag_f(v: &SqliteValue) -> String {
    match v {
        SqliteValue::Null => "NULL".to_owned(),
        SqliteValue::Integer(n) => n.to_string(),
        SqliteValue::Float(f) => format!("{f}"),
        SqliteValue::Text(s) => format!("'{s}'"),
        SqliteValue::Blob(b) => format!(
            "X'{}'",
            b.iter().map(|x| format!("{x:02X}")).collect::<String>()
        ),
    }
}
fn tag_r(v: &rusqlite::types::Value) -> String {
    match v {
        rusqlite::types::Value::Null => "NULL".to_owned(),
        rusqlite::types::Value::Integer(n) => n.to_string(),
        rusqlite::types::Value::Real(f) => format!("{f}"),
        rusqlite::types::Value::Text(s) => format!("'{s}'"),
        rusqlite::types::Value::Blob(b) => format!(
            "X'{}'",
            b.iter().map(|x| format!("{x:02X}")).collect::<String>()
        ),
    }
}

async fn rows_f(conn: &Connection, sql: &str) -> Result<Vec<Vec<String>>, String> {
    let rows = conn.query(sql).await.map_err(|e| e.to_string())?;
    Ok(rows
        .iter()
        .map(|r| r.values().iter().map(tag_f).collect())
        .collect())
}

fn rows_r(conn: &rusqlite::Connection, sql: &str) -> rusqlite::Result<Vec<Vec<String>>> {
    let mut st = conn.prepare(sql)?;
    let n = st.column_count();
    st.query_map([], |row| {
        Ok((0..n)
            .map(|i| tag_r(&row.get_unwrap::<_, rusqlite::types::Value>(i)))
            .collect())
    })?
    .collect()
}

async fn assert_agree(fconn: &Connection, rconn: &rusqlite::Connection, sql: &str) {
    let fr = rows_f(fconn, sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    assert_eq!(
        fr,
        rows_r(rconn, sql).unwrap(),
        "VGC join mismatch on `{sql}`"
    );
}

// GH #227 fixed: the plain SELECT join path is VDBE-codegen'd, and its
// join-column reader (`emit_join_expr`) emitted a raw `Opcode::Column` for the
// VIRTUAL generated column — the NULL placeholder slot — so the join key
// matched nothing. Fixed by routing VIRTUAL generated columns through the
// canonical `emit_table_column_read` (which computes the generating expression
// on read). The file-backed inflate/memdb streaming scan paths were fixed in
// parallel for the INSERT..SELECT join shapes. (STORED generated columns are
// physically present and already joined correctly — see the control test.)
#[test]
fn virtual_generated_column_join_file_backed_gh227() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().unwrap();
        let f_path = dir.path().join("frank.db").to_string_lossy().to_string();
        let r_path = dir.path().join("csql.db").to_string_lossy().to_string();
        let f = Connection::open(&f_path).await.unwrap();
        let r = rusqlite::Connection::open(&r_path).unwrap();
        for s in [
            "CREATE TABLE t (a INTEGER, b INTEGER AS (a * 2) VIRTUAL)",
            "CREATE TABLE u (x INTEGER)",
            "INSERT INTO t(a) VALUES (1),(2),(3)",
            "INSERT INTO u VALUES (2),(4),(6)",
        ] {
            f.execute(s).await.unwrap();
            r.execute_batch(s).unwrap();
        }
        // Join key is the VIRTUAL generated column t.b.
        assert_agree(
            &f,
            &r,
            "SELECT t.a, t.b, u.x FROM t JOIN u ON t.b = u.x ORDER BY t.a",
        )
        .await;
        // Direct read of the VIRTUAL column.
        assert_agree(&f, &r, "SELECT a, b FROM t ORDER BY a").await;
        // Reverse join direction.
        assert_agree(&f, &r, "SELECT u.x FROM u JOIN t ON u.x = t.b ORDER BY u.x").await;
    });
}

/// `@` is nothing or TEMP. A row without a match keeps `b.w` NULL, although its
/// expression is not NULL when `a_id` is.
const SCHEMA: &[&str] = &[
    "CREATE @ TABLE a(id INTEGER PRIMARY KEY, k INTEGER, g INTEGER AS (k * 2) VIRTUAL, \
     h TEXT AS (coalesce(n, 'none') || '-' || k) VIRTUAL, n TEXT, s INTEGER AS (k + 100) STORED)",
    "CREATE @ TABLE b(id INTEGER PRIMARY KEY, a_id INTEGER, w INTEGER AS (coalesce(a_id, 99) + 1) VIRTUAL)",
    "CREATE @ TABLE c(name TEXT PRIMARY KEY, a_id INTEGER, u TEXT AS (upper(name)) VIRTUAL) WITHOUT ROWID",
    "INSERT INTO a(id, k, n) VALUES (1, 5, 'x'), (2, 3, NULL), (3, NULL, 'z'), (4, 5, 'y')",
    "INSERT INTO b(id, a_id) VALUES (1, 1), (2, 1), (3, 3), (4, 9), (5, NULL)",
    "INSERT INTO c(name, a_id) VALUES ('one', 1), ('two', 2), ('ten', 1)",
];

const READS: &[&str] = &[
    "SELECT * FROM a JOIN b ON b.a_id = a.id ORDER BY b.id",
    "SELECT b.*, a.* FROM a JOIN b ON b.a_id = a.id ORDER BY b.id DESC LIMIT 2",
    "SELECT * FROM a LEFT JOIN b ON b.a_id = a.id ORDER BY a.id, b.id",
    "SELECT * FROM b LEFT JOIN a ON a.id = b.a_id ORDER BY b.id",
    "SELECT b.*, a.g FROM a LEFT JOIN b ON b.a_id = a.id WHERE b.w IS NULL ORDER BY a.id",
    "SELECT * FROM a, b WHERE b.a_id = a.id ORDER BY b.id LIMIT 3 OFFSET 1",
    "SELECT * FROM a CROSS JOIN b WHERE b.a_id = a.id AND a.g > 2 ORDER BY b.id",
    "SELECT x.*, y.* FROM a x JOIN a y ON y.g = x.g ORDER BY x.id, y.id",
    "SELECT * FROM a JOIN b ON b.a_id = a.id JOIN c ON c.a_id = a.id ORDER BY b.id, c.name",
    "SELECT * FROM a JOIN c ON c.a_id = a.id ORDER BY 3 DESC, 7",
    "SELECT DISTINCT a.* FROM a JOIN b ON b.a_id = a.id ORDER BY a.id",
    "SELECT * FROM a JOIN b ON b.a_id = a.id WHERE b.w = 2 AND a.h LIKE 'x%' ORDER BY b.id",
    "SELECT * FROM (SELECT * FROM a JOIN b ON b.a_id = a.id) WHERE g = 10 ORDER BY 7",
    "SELECT count(*), sum(g), max(w) FROM (SELECT * FROM a LEFT JOIN b ON b.a_id = a.id)",
    "SELECT substr(h, 1, 1), substring(h, 1, 3), substr(g, 1, 1), substr(s, 1, 2), substr(id, 1, 1) \
     FROM a ORDER BY substr(h, 1, 1), id",
    "SELECT id FROM a WHERE substr(h, 1, 1) = 'y' OR substr(g, 1, 1) = '6' ORDER BY id",
    "SELECT substr(h, 1, 1), count(*), max(g) FROM a GROUP BY substr(h, 1, 1)",
    "SELECT octet_length(h), octet_length(g), octet_length(n), octet_length(id) FROM a ORDER BY id",
];

const INDEXES: &[&str] = &[
    "CREATE INDEX a_g ON a(g)",
    "CREATE INDEX a_h ON a(h, g)",
    "CREATE INDEX b_a ON b(a_id, w)",
];

/// Each statement that writes comes before one that shows what it wrote.
const WRITES: &[&str] = &[
    "CREATE @ TABLE made AS SELECT * FROM a JOIN b ON b.a_id = a.id",
    "SELECT * FROM made ORDER BY 7",
    "CREATE @ TABLE kept(id, k, g, h, n, s, b_id, a_id, w)",
    "INSERT INTO kept SELECT * FROM a LEFT JOIN b ON b.a_id = a.id",
    "SELECT * FROM kept ORDER BY id, b_id",
    "UPDATE b SET a_id = a.g FROM a WHERE a.id = b.a_id",
    "SELECT * FROM b ORDER BY id",
    "UPDATE a SET n = b.w || '/' || c.u FROM b, c WHERE c.a_id = a.id AND c.u = 'TWO' AND b.w = 10",
    "UPDATE a SET n = (SELECT max(id) FROM b WHERE w = o.w) FROM b AS o WHERE o.w = 10 AND a.id = 3",
    "SELECT * FROM a ORDER BY id",
    "UPDATE c SET a_id = a.s FROM a WHERE a.g = c.a_id * 10 AND a.id = 1 AND c.name = 'ten' \
     RETURNING name, a_id, u",
    "UPDATE b SET a_id = substr(a.h, 3, 1) FROM a WHERE a.h = 'x-5' AND b.id = 4 RETURNING *",
    "INSERT INTO a(id, k, n) VALUES (1, 8, 'up') ON CONFLICT(id) DO UPDATE SET k = excluded.g, \
     n = (SELECT count(*) FROM b WHERE w < excluded.g) || excluded.h || (SELECT excluded.rowid) \
     WHERE excluded.g > a.g",
    "SELECT * FROM a ORDER BY id",
    "INSERT INTO c(name, a_id) VALUES ('one', 3) ON CONFLICT(name) \
     DO UPDATE SET a_id = (SELECT max(w) FROM b WHERE excluded.u = 'ONE') RETURNING *",
    "DELETE FROM a WHERE substr(h, 1, 1) = 'y'",
    "SELECT * FROM a ORDER BY id",
];

/// bd-fi7ch: a star over a join, an UPDATE's FROM table, `excluded` inside a
/// subquery and `substr()` read a VIRTUAL column's empty place in the record.
#[test]
fn a_virtual_column_has_its_value_wherever_a_statement_reads_it() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().unwrap();
        let mut wrong = Vec::new();
        for (place, database, temp) in [
            ("file", "main.db", ""),
            ("memory", ":memory:", ""),
            ("temp in a file database", "temp.db", "TEMP"),
            ("temp in a memory database", ":memory:", "TEMP"),
        ] {
            let path = |engine: &str| match database {
                ":memory:" => database.to_owned(),
                file => dir
                    .path()
                    .join(format!("{engine}_{file}"))
                    .display()
                    .to_string(),
            };
            let f = Connection::open(path("ours")).await.unwrap();
            let r = rusqlite::Connection::open(path("stock")).unwrap();
            for sql in [SCHEMA, READS, INDEXES, READS, WRITES]
                .into_iter()
                .flatten()
            {
                let sql = sql.replace('@', temp);
                let theirs = rows_r(&r, &sql).unwrap_or_else(|e| panic!("stock: {sql}: {e}"));
                match rows_f(&f, &sql).await {
                    Ok(ours) if ours == theirs => {}
                    ours => wrong.push(format!(
                        "{place}: {sql}\n  ours  {ours:?}\n  stock {theirs:?}"
                    )),
                }
            }
            for length in [0, 1, 3] {
                let sql = "SELECT substr(h, 1, ?1), substr(g, 1, ?1) FROM a ORDER BY id";
                let ours = f
                    .query_with_params(sql, &[SqliteValue::Integer(length)])
                    .await
                    .unwrap();
                let ours: Vec<Vec<String>> = ours
                    .iter()
                    .map(|row| row.values().iter().map(tag_f).collect())
                    .collect();
                let theirs = rows_r(&r, &sql.replace("?1", &length.to_string())).unwrap();
                if ours != theirs {
                    wrong.push(format!(
                        "{place}: {sql} with {length}: {ours:?}, stock {theirs:?}"
                    ));
                }
            }
        }
        assert!(
            wrong.is_empty(),
            "{} differ:\n{}",
            wrong.len(),
            wrong.join("\n")
        );
    });
}

#[test]
fn stored_generated_column_join_file_backed_gh227() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().unwrap();
        let f_path = dir.path().join("frank.db").to_string_lossy().to_string();
        let r_path = dir.path().join("csql.db").to_string_lossy().to_string();
        let f = Connection::open(&f_path).await.unwrap();
        let r = rusqlite::Connection::open(&r_path).unwrap();
        // Control: a STORED generated column (physically present) must also join.
        for s in [
            "CREATE TABLE t (a INTEGER, b INTEGER AS (a + 100) STORED)",
            "CREATE TABLE u (x INTEGER)",
            "INSERT INTO t(a) VALUES (1),(2)",
            "INSERT INTO u VALUES (101),(102)",
        ] {
            f.execute(s).await.unwrap();
            r.execute_batch(s).unwrap();
        }
        assert_agree(
            &f,
            &r,
            "SELECT t.a, t.b, u.x FROM t JOIN u ON t.b = u.x ORDER BY t.a",
        )
        .await;
    });
}
