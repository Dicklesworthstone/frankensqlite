#![recursion_limit = "512"]

//! bd-h7hox: UPDATE and DELETE compiled every correlated subquery in SET and
//! WHERE with `emit_scalar_subquery` / `emit_exists_subquery`, which scan one
//! base table. Any other shape (a join, a view, a derived table, a CTE, a
//! compound, a table-valued function, GROUP BY, HAVING, LIMIT 0, an OFFSET, a
//! no-FROM subquery with a WHERE, a correlated IN in SET) changed the wrong
//! rows or wrote wrong values, silently. Such a WHERE is now resolved to row
//! locators through the SELECT path, and such a SET is evaluated per row
//! through it, each row read just before it changes. With UPDATE triggers or
//! foreign keys on, any correlated SET subquery failed ("eval_join_expr:
//! unsupported expression type"); those take the per-row evaluation too.
//!
//! Every statement runs alone on a fresh target and is compared with
//! rusqlite's bundled SQLite: the change count, the target's rows, the rows
//! its triggers logged and its child table. Targets: a rowid table, a WITHOUT
//! ROWID table, a table with a hidden rowid, a rowid table with UPDATE /
//! DELETE triggers, and a parent with a cascading child under foreign keys.
//! In memory and in a file, ad hoc and prepared.

use fsqlite_core::connection::Connection;
use fsqlite_types::value::SqliteValue;

fn tag_f(v: &SqliteValue) -> String {
    match v {
        SqliteValue::Null => "NULL".to_owned(),
        SqliteValue::Integer(n) => format!("int:{n}"),
        SqliteValue::Float(f) => format!("real:{f}"),
        SqliteValue::Text(s) => format!("text:{s}"),
        SqliteValue::Blob(b) => format!("blob:{b:?}"),
    }
}

fn tag_r(v: &rusqlite::types::Value) -> String {
    match v {
        rusqlite::types::Value::Null => "NULL".to_owned(),
        rusqlite::types::Value::Integer(n) => format!("int:{n}"),
        rusqlite::types::Value::Real(f) => format!("real:{f}"),
        rusqlite::types::Value::Text(s) => format!("text:{s}"),
        rusqlite::types::Value::Blob(b) => format!("blob:{b:?}"),
    }
}

fn rq(conn: &rusqlite::Connection, sql: &str) -> Vec<Vec<String>> {
    let mut st = conn.prepare(sql).unwrap();
    let n = st.column_count();
    st.query_map([], |row| {
        Ok((0..n)
            .map(|i| tag_r(&row.get_unwrap::<_, rusqlite::types::Value>(i)))
            .collect())
    })
    .unwrap()
    .collect::<Result<Vec<_>, _>>()
    .unwrap()
}

async fn fq(conn: &Connection, sql: &str) -> Vec<Vec<String>> {
    conn.query(sql)
        .await
        .unwrap()
        .iter()
        .map(|r| r.values().iter().map(tag_f).collect())
        .collect()
}

const SCHEMA: &str = "\
CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT, g INTEGER, n INTEGER);\
CREATE TABLE k(g INTEGER PRIMARY KEY, label TEXT);\
CREATE INDEX t_g ON t(g);\
INSERT INTO t WITH RECURSIVE s(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM s WHERE i < 60) \
  SELECT i, 'v' || (i % 7), i % 9, i % 5 FROM s;\
INSERT INTO k WITH RECURSIVE s(i) AS (SELECT 0 UNION ALL SELECT i + 1 FROM s WHERE i < 6) \
  SELECT i, 'k' || i FROM s;\
CREATE VIEW vt AS SELECT id, g FROM t WHERE n > 1;\
CREATE TABLE a(id INTEGER PRIMARY KEY, g INTEGER, d INTEGER, s TEXT, e AS (d * 2) VIRTUAL);\
CREATE INDEX a_g ON a(g);\
INSERT INTO a(id, g, d, s) VALUES \
  (1, 0, 5, 'b'), (2, 0, 9, 'a'), (3, 0, 7, 'c'), (4, 0, 9, 'D'), (5, 0, NULL, 'e'), \
  (6, 1, 3, 'z'), (7, 1, 8, 'Y'), (8, 1, 3, 'x'), (9, 1, 8, 'y'), \
  (10, 2, 1, 'q'), (11, 2, NULL, NULL), (12, 3, 4, 'k'), \
  (13, 4, 6, 'm'), (14, 4, 2, 'M'), (15, 4, 12, 'l'), \
  (16, 5, 10, 'p'), (17, 5, 10, 'P'), (18, 5, 1, NULL), \
  (19, 6, NULL, 'n'), (20, NULL, 4, 'o');\
CREATE TABLE one(v INTEGER);\
INSERT INTO one VALUES (1), (3);\
CREATE TABLE log(id, old_n, new_n);";

/// Each target is rebuilt, holding a copy of `t`, before every statement:
/// its table, then what follows the copy (a child table `uc`, and for the
/// foreign-key target the pragma).
const TARGETS: &[(&str, &str, &str)] = &[
    (
        "rowid",
        "CREATE TABLE u(id INTEGER PRIMARY KEY, v TEXT, g INTEGER, n INTEGER);",
        PLAIN_CHILD,
    ),
    (
        "without rowid",
        "CREATE TABLE u(id INTEGER NOT NULL PRIMARY KEY, v TEXT, g INTEGER, n INTEGER) \
         WITHOUT ROWID;",
        PLAIN_CHILD,
    ),
    (
        "hidden rowid",
        "CREATE TABLE u(id INTEGER, v TEXT, g INTEGER, n INTEGER);",
        PLAIN_CHILD,
    ),
    (
        "triggers",
        "CREATE TABLE u(id INTEGER PRIMARY KEY, v TEXT, g INTEGER, n INTEGER);\
         CREATE TRIGGER u_au AFTER UPDATE ON u BEGIN \
           INSERT INTO log VALUES (old.id, old.n, new.n); END;\
         CREATE TRIGGER u_bd BEFORE DELETE ON u BEGIN \
           INSERT INTO log VALUES (old.id, old.n, NULL); END;",
        PLAIN_CHILD,
    ),
    (
        "foreign keys",
        "CREATE TABLE u(id INTEGER PRIMARY KEY, v TEXT, g INTEGER, n INTEGER);",
        "CREATE TABLE uc(uid INTEGER REFERENCES u(id) ON DELETE CASCADE ON UPDATE CASCADE, \
           note TEXT);\
         INSERT INTO uc SELECT id, 'c' || id FROM t WHERE id % 4 = 0 ORDER BY id;\
         PRAGMA foreign_keys = ON;",
    ),
];

const PLAIN_CHILD: &str = "CREATE TABLE uc(uid INTEGER, note TEXT);\
     INSERT INTO uc SELECT id, 'c' || id FROM t WHERE id % 4 = 0 ORDER BY id;";

const STATEMENTS: &[(&str, &[i64])] = &[
    // SET subqueries the compiled scan cannot answer.
    (
        "UPDATE u SET n = EXISTS (SELECT 1 FROM t AS x JOIN k ON x.g = k.g \
         WHERE k.label <> 'k3' AND x.id = u.id)",
        &[],
    ),
    (
        "UPDATE u SET n = EXISTS (SELECT 1 FROM vt WHERE vt.id = u.id)",
        &[],
    ),
    (
        "UPDATE u SET n = EXISTS (SELECT 1 FROM t AS x WHERE x.id <= u.id LIMIT 1 OFFSET 10)",
        &[],
    ),
    (
        "UPDATE u SET n = (SELECT count(*) FROM t AS x JOIN k ON x.g = k.g \
         WHERE k.label <> 'k3' AND x.id = u.id)",
        &[],
    ),
    (
        "UPDATE u SET n = (SELECT count(*) FROM vt WHERE vt.id = u.id)",
        &[],
    ),
    (
        "UPDATE u SET n = (SELECT count(*) FROM t AS x WHERE x.n = u.n GROUP BY x.g)",
        &[],
    ),
    (
        "UPDATE u SET n = (SELECT count(*) FROM t AS x WHERE x.g = u.g HAVING count(*) > 6)",
        &[],
    ),
    (
        "UPDATE u SET n = (SELECT x.id FROM t AS x WHERE x.g = u.g LIMIT 0)",
        &[],
    ),
    (
        "UPDATE u SET n = (SELECT count(*) FROM t AS x WHERE x.g = u.g LIMIT 0)",
        &[],
    ),
    (
        "UPDATE u SET n = (SELECT x.id FROM t AS x WHERE x.g = u.g LIMIT 1 OFFSET 2)",
        &[],
    ),
    ("UPDATE u SET n = (SELECT 5 WHERE u.n > 2)", &[]),
    ("UPDATE u SET n = EXISTS (SELECT 1 WHERE u.n > 2)", &[]),
    (
        "UPDATE u SET n = (SELECT count(*) FROM (SELECT * FROM t WHERE n > 1) AS x \
         WHERE x.g = u.g)",
        &[],
    ),
    (
        "UPDATE u SET n = (WITH c AS (SELECT * FROM t WHERE n > 1) \
         SELECT count(*) FROM c WHERE c.g = u.g)",
        &[],
    ),
    (
        "UPDATE u SET n = (SELECT x.id FROM t AS x WHERE x.id = u.id + 100 \
         UNION ALL SELECT -u.id)",
        &[],
    ),
    (
        "UPDATE u SET n = (SELECT count(*) FROM json_each('[1,2,3,4]') AS j \
         WHERE j.value < u.n)",
        &[],
    ),
    (
        "UPDATE u SET n = (SELECT count(*) FROM t AS x WHERE x.g = u.g \
         AND EXISTS (SELECT 1 FROM vt WHERE vt.id = x.id))",
        &[],
    ),
    (
        "UPDATE u SET n = u.id IN (SELECT x.id FROM t AS x JOIN k ON x.g = k.g \
         WHERE k.label = 'k4' AND x.n = u.n)",
        &[],
    ),
    (
        "UPDATE u SET n = (SELECT count(*) FROM vt WHERE vt.g = u.g), \
         v = (SELECT k.label FROM k JOIN t AS x ON x.g = k.g WHERE x.id = u.id)",
        &[],
    ),
    (
        "UPDATE u SET n = (SELECT count(*) FROM vt WHERE vt.g = u.g) \
         WHERE EXISTS (SELECT 1 FROM vt WHERE vt.id = u.id)",
        &[],
    ),
    // The subquery reads the target: each row sees the rows changed before it.
    (
        "UPDATE u SET n = (SELECT count(*) FROM u AS x JOIN k ON x.g = k.g \
         WHERE x.n >= 2 AND x.id < u.id)",
        &[],
    ),
    (
        "UPDATE u SET n = (SELECT count(*) FROM u AS x JOIN k ON x.g = k.g WHERE x.n = u.n)",
        &[],
    ),
    // UPDATE ... FROM evaluates its SET once, before any row changes.
    (
        "UPDATE u SET n = (SELECT count(*) FROM vt WHERE vt.g = k.g) + k.g \
         FROM k WHERE k.g = u.g AND k.label <> 'k2'",
        &[],
    ),
    // SET subqueries the compiled scan answers.
    (
        "UPDATE u SET n = (SELECT count(*) FROM t AS x WHERE x.g = u.g)",
        &[],
    ),
    (
        "UPDATE u SET n = EXISTS (SELECT 1 FROM t AS x WHERE x.g = u.g AND x.id > u.id + 40)",
        &[],
    ),
    (
        "UPDATE u SET n = (SELECT x.n FROM t AS x WHERE x.id = u.id + 3)",
        &[],
    ),
    (
        "UPDATE u SET n = (SELECT x.id FROM t AS x WHERE x.g = u.g \
         ORDER BY x.id DESC LIMIT 1 OFFSET 1)",
        &[],
    ),
    (
        "UPDATE u SET n = (SELECT count(DISTINCT x.g) FROM t AS x WHERE x.n = u.n)",
        &[],
    ),
    // WHERE subqueries the compiled scan cannot answer.
    (
        "UPDATE u SET n = -1 WHERE EXISTS (SELECT 1 FROM t AS x JOIN k ON x.g = k.g \
         WHERE k.label = 'k2' AND x.id = u.id)",
        &[],
    ),
    (
        "UPDATE u SET n = -1 WHERE EXISTS (SELECT 1 FROM vt WHERE vt.id = u.id AND vt.g = 3)",
        &[],
    ),
    (
        "UPDATE u SET n = -1 WHERE EXISTS (SELECT 1 FROM t AS x WHERE x.id <= u.id \
         LIMIT 1 OFFSET 50)",
        &[],
    ),
    (
        "UPDATE u SET n = -1 WHERE (SELECT count(*) FROM t AS x JOIN k ON x.g = k.g \
         WHERE k.label = 'k2' AND x.id = u.id) > 0",
        &[],
    ),
    (
        "DELETE FROM u WHERE EXISTS (SELECT 1 FROM t AS x JOIN k ON x.g = k.g \
         WHERE k.label = 'k2' AND x.id = u.id)",
        &[],
    ),
    (
        "DELETE FROM u WHERE EXISTS (SELECT 1 FROM vt WHERE vt.id = u.id AND vt.g = 3)",
        &[],
    ),
    (
        "DELETE FROM u WHERE EXISTS (SELECT 1 FROM t AS x WHERE x.id <= u.id LIMIT 1 OFFSET 50)",
        &[],
    ),
    (
        "DELETE FROM u WHERE NOT EXISTS (SELECT 1 FROM t AS x JOIN k ON x.g = k.g \
         WHERE x.id = u.id)",
        &[],
    ),
    (
        "DELETE FROM u WHERE (SELECT count(*) FROM t AS x JOIN k ON x.g = k.g \
         WHERE k.label = 'k2' AND x.id = u.id) > 0",
        &[],
    ),
    (
        "DELETE FROM u WHERE (SELECT count(*) FROM vt WHERE vt.id = u.id) = 0",
        &[],
    ),
    (
        "DELETE FROM u WHERE (SELECT count(*) FROM t AS x WHERE x.g = u.g \
         HAVING count(*) > 6) IS NOT NULL",
        &[],
    ),
    (
        "DELETE FROM u WHERE EXISTS (SELECT 1 FROM t AS x WHERE x.id = u.id \
         AND EXISTS (SELECT 1 FROM vt WHERE vt.id = x.id))",
        &[],
    ),
    (
        "DELETE FROM u WHERE EXISTS (SELECT 1 FROM (SELECT id FROM t WHERE n > 2) AS x \
         WHERE x.id = u.id)",
        &[],
    ),
    (
        "DELETE FROM u WHERE u.id < 5 OR EXISTS (SELECT 1 FROM vt WHERE vt.id = u.id \
         AND vt.g = 3)",
        &[],
    ),
    ("DELETE FROM u WHERE EXISTS (SELECT 1 WHERE u.n > 2)", &[]),
    // DELETE decides every row before removing any.
    (
        "DELETE FROM u WHERE EXISTS (SELECT 1 FROM u AS x JOIN k ON x.g = k.g \
         WHERE x.id = u.id - 1)",
        &[],
    ),
    // WHERE subqueries that already compiled or were already routed.
    (
        "DELETE FROM u WHERE EXISTS (SELECT 1 FROM t AS x WHERE x.g = u.g \
         AND x.id > u.id + 40)",
        &[],
    ),
    (
        "UPDATE u SET n = -1 WHERE u.id IN (SELECT x.id FROM t AS x JOIN k ON x.g = k.g \
         WHERE k.label = 'k4' AND x.n = u.n)",
        &[],
    ),
    // One row, and a parent key a child row cascades from.
    (
        "UPDATE u SET n = (SELECT count(*) FROM t AS x WHERE x.g = u.g) WHERE id = 8",
        &[],
    ),
    (
        "UPDATE u SET n = (SELECT count(*) FROM vt WHERE vt.g = u.g) WHERE id = 8",
        &[],
    ),
    (
        "UPDATE u SET n = (SELECT count(*) FROM vt) WHERE id < 9",
        &[],
    ),
    (
        "UPDATE u SET id = id + 1000 WHERE EXISTS (SELECT 1 FROM vt WHERE vt.id = u.id \
         AND vt.g = 3)",
        &[],
    ),
    (
        "UPDATE u SET id = id + (SELECT count(*) FROM t AS x JOIN k ON x.g = k.g \
         WHERE x.id = u.id) * 1000",
        &[],
    ),
    // bd-dml-agg-subq-se0lb: aggregates over the NULLs, ties and empty groups
    // of `a`. An aggregate's FILTER, over the inner row and the outer one.
    (
        "UPDATE u SET n = (SELECT count(*) FILTER (WHERE a.d > 100) FROM a WHERE a.g = u.g)",
        &[],
    ),
    (
        "UPDATE u SET n = (SELECT sum(a.d) FILTER (WHERE a.d > u.n + 3 OR a.s = 'k') \
         FROM a WHERE a.g = u.g)",
        &[],
    ),
    (
        "UPDATE u SET n = (SELECT count(DISTINCT a.d) FILTER (WHERE a.d IN (3, 9, u.g + 5)) \
         FROM a WHERE a.g = u.g)",
        &[],
    ),
    (
        "DELETE FROM u WHERE (SELECT count(*) FILTER (WHERE a.d > 100) FROM a \
         WHERE a.g = u.g) > 0",
        &[],
    ),
    (
        "UPDATE u SET n = -1 WHERE (SELECT max(a.d) FILTER (WHERE a.d < 9) FROM a \
         WHERE a.g = u.g) = 7",
        &[],
    ),
    // An expression over the aggregates that also reads the outer row.
    (
        "UPDATE u SET n = (SELECT count(*) + u.id FROM a WHERE a.g = u.g)",
        &[],
    ),
    (
        "UPDATE u SET n = (SELECT coalesce(sum(a.d), u.id) FROM a WHERE a.g = u.g)",
        &[],
    ),
    (
        "UPDATE u SET n = (SELECT max(a.d) - min(a.d) + u.id * count(*) FROM a WHERE a.g = u.g)",
        &[],
    ),
    (
        "UPDATE u SET n = (SELECT CASE WHEN count(*) > u.n THEN 'many' ELSE u.v END FROM a \
         WHERE a.g = u.g)",
        &[],
    ),
    (
        "UPDATE u SET n = (SELECT max(max(a.d), u.id) FROM a WHERE a.g = u.g)",
        &[],
    ),
    (
        "DELETE FROM u WHERE (SELECT coalesce(sum(a.d), u.id) FROM a WHERE a.g = u.g) > 20",
        &[],
    ),
    // A column beside min()/max() comes from the row they pick, and beside
    // other aggregates from the first row.
    (
        "UPDATE u SET n = (SELECT max(a.d) || a.s FROM a WHERE a.g = u.g)",
        &[],
    ),
    (
        "UPDATE u SET n = (SELECT min(a.d) || a.s || u.v FROM a WHERE a.g = u.g)",
        &[],
    ),
    (
        "UPDATE u SET n = (SELECT max(a.d) FILTER (WHERE a.d < 9) || a.s FROM a WHERE a.g = u.g)",
        &[],
    ),
    (
        "UPDATE u SET n = (SELECT count(*) || a.s FROM a WHERE a.g = u.g)",
        &[],
    ),
    (
        "UPDATE u SET n = (SELECT max(a.d) || a.s FROM a WHERE a.g = u.g ORDER BY min(a.d))",
        &[],
    ),
    (
        "DELETE FROM u WHERE (SELECT max(a.d) || a.s FROM a WHERE a.g = u.g) = '7c'",
        &[],
    ),
    // One min()/max(), the last, picks the row for every column of a row value.
    (
        "UPDATE u SET (n, v) = (SELECT max(a.d) || a.s, min(a.d) || a.s FROM a WHERE a.g = u.g)",
        &[],
    ),
    (
        "UPDATE u SET (n, v) = (SELECT count(*) FILTER (WHERE a.d > 3), sum(a.d) || u.v FROM a \
         WHERE a.g = u.g)",
        &[],
    ),
    // An ORDER BY inside the aggregate.
    (
        "UPDATE u SET n = (SELECT group_concat(a.s, ',' ORDER BY a.d DESC, a.id) FROM a \
         WHERE a.g = u.g)",
        &[],
    ),
    (
        "UPDATE u SET n = (SELECT group_concat(a.s, u.v ORDER BY a.s) FILTER (WHERE a.d > 3) \
         || u.id FROM a WHERE a.g = u.g)",
        &[],
    ),
    (
        "DELETE FROM u WHERE (SELECT group_concat(a.s, '' ORDER BY a.d, a.id) FROM a \
         WHERE a.g = u.g) = 'zxYy'",
        &[],
    ),
    // A VIRTUAL generated column, which no record holds.
    (
        "UPDATE u SET n = (SELECT sum(a.e) FROM a WHERE a.g = u.g)",
        &[],
    ),
    (
        "UPDATE u SET n = (SELECT max(a.e) || ':' || a.e FROM a WHERE a.g = u.g)",
        &[],
    ),
    (
        "DELETE FROM u WHERE (SELECT count(a.e) FILTER (WHERE a.e > 8) FROM a \
         WHERE a.g = u.g) = 3",
        &[],
    ),
    // The extremum of a DISTINCT min()/max() picks the row too.
    (
        "UPDATE u SET n = (SELECT max(DISTINCT a.d) || a.s FROM a WHERE a.g = u.g)",
        &[],
    ),
    (
        "DELETE FROM u WHERE (SELECT min(DISTINCT a.d) FILTER (WHERE a.d > 3) || a.s FROM a \
         WHERE a.g = u.g) = '8Y'",
        &[],
    ),
    // Window functions.
    (
        "UPDATE u SET n = (SELECT sum(a.d) OVER (ORDER BY a.id) FROM a WHERE a.g = u.g LIMIT 1)",
        &[],
    ),
    (
        "UPDATE u SET n = (SELECT a.d FROM a WHERE a.g = u.g \
         ORDER BY row_number() OVER (ORDER BY a.id DESC) LIMIT 1)",
        &[],
    ),
    (
        "DELETE FROM u WHERE (SELECT count(*) OVER (ORDER BY a.id DESC) FROM a WHERE a.g = u.g \
         ORDER BY a.id LIMIT 1) = 4",
        &[],
    ),
    // An IN over a subquery or a table whose left side is the outer row's.
    (
        "UPDATE u SET n = (SELECT count(*) FROM a WHERE a.g = u.g \
         AND u.n IN (SELECT v FROM one))",
        &[],
    ),
    (
        "UPDATE u SET n = (SELECT count(*) FILTER (WHERE u.n IN one) FROM a WHERE a.g = u.g)",
        &[],
    ),
    (
        "UPDATE u SET n = EXISTS (SELECT 1 FROM a WHERE a.g = u.g AND a.d + u.n IN one)",
        &[],
    ),
    (
        "DELETE FROM u WHERE NOT EXISTS (SELECT 1 FROM a WHERE a.g = u.g \
         AND u.n NOT IN (SELECT v FROM one))",
        &[],
    ),
    (
        "DELETE FROM u WHERE (SELECT u.n IN one FROM a WHERE a.g = u.g LIMIT 1)",
        &[],
    ),
    (
        "UPDATE u SET n = -1 WHERE EXISTS (SELECT 1 FROM a WHERE a.g = u.g AND EXISTS \
         (SELECT 1 FROM k WHERE k.g = a.id - 1 AND a.d IN (SELECT v + 4 FROM one)))",
        &[],
    ),
    // A row value in an IN.
    (
        "UPDATE u SET n = (SELECT count(*) FROM a WHERE a.g = u.g \
         AND (a.d, u.n) IN ((9, 1), (8, 3), (1, 0)))",
        &[],
    ),
    (
        "DELETE FROM u WHERE EXISTS (SELECT 1 FROM a WHERE a.g = u.g \
         AND (a.d, a.id) IN ((5, 1), (8, 9)))",
        &[],
    ),
    (
        "DELETE FROM u WHERE EXISTS (SELECT 1 FROM a WHERE a.g = u.g \
         AND (a.d, u.n) IN (SELECT 9, v FROM one))",
        &[],
    ),
    // A pattern operator and a JSON access over the aggregates.
    (
        "UPDATE u SET (n, v) = (SELECT max(a.s) LIKE 'z%', min(a.d) || a.s FROM a \
         WHERE a.g = u.g)",
        &[],
    ),
    (
        "UPDATE u SET (n, v) = (SELECT json_array(max(a.d)) ->> 0, min(a.d) || a.s FROM a \
         WHERE a.g = u.g)",
        &[],
    ),
    // The same in UPDATE ... FROM and in an upsert.
    (
        "INSERT INTO u SELECT id, v, g, n FROM t WHERE true ON CONFLICT(id) DO UPDATE \
         SET n = (SELECT count(*) FROM a WHERE a.g = u.g AND excluded.n IN (SELECT v FROM one))",
        &[],
    ),
    (
        "UPDATE u SET n = EXISTS (SELECT 1 FROM a WHERE a.g = u.g AND k.g IN one) \
         FROM k WHERE k.g = u.g",
        &[],
    ),
    (
        "UPDATE u SET n = (SELECT count(*) FILTER (WHERE a.d > k.g) + u.id FROM a \
         WHERE a.g = u.g) FROM k WHERE k.g = u.g",
        &[],
    ),
    (
        "INSERT INTO u SELECT id, v, g, n FROM t WHERE true ON CONFLICT(id) DO UPDATE \
         SET n = (SELECT count(*) FILTER (WHERE a.d > 5) + excluded.id FROM a WHERE a.g = u.g)",
        &[],
    ),
    (
        "UPDATE u SET n = (SELECT count(*) FILTER (WHERE a.d > ?1) + u.id * ?2 FROM a \
         WHERE a.g = u.g)",
        &[3, 10],
    ),
    // Bound parameters, numbered and anonymous.
    (
        "UPDATE u SET n = (SELECT count(*) FROM vt WHERE vt.g = u.g AND vt.id > ?1) \
         WHERE u.id > ?2",
        &[10, 20],
    ),
    (
        "UPDATE u SET n = (SELECT count(*) FROM vt WHERE vt.g = u.g AND vt.id > ?) \
         WHERE u.id > ?",
        &[10, 20],
    ),
    (
        "DELETE FROM u WHERE EXISTS (SELECT 1 FROM t AS x JOIN k ON x.g = k.g \
         WHERE k.g = ?1 AND x.id = u.id) AND u.id < ?2",
        &[2, 40],
    ),
    (
        "UPDATE u SET n = ?2 + EXISTS (SELECT 1 FROM t AS x WHERE x.id <= u.id \
         LIMIT 1 OFFSET ?1)",
        &[10, 100],
    ),
];

// rusqlite's bundled SQLite enforces foreign keys by default; fsqlite does not.
const RESET: &str = "PRAGMA foreign_keys = OFF; DROP TABLE IF EXISTS uc; DROP TABLE IF EXISTS u; \
                     DELETE FROM log;";
const FILL: &str = "INSERT INTO u SELECT id, v, g, n FROM t ORDER BY id;";
const CHECKS: &[&str] = &[
    "SELECT * FROM u ORDER BY id",
    "SELECT * FROM log ORDER BY rowid",
    "SELECT * FROM uc ORDER BY rowid",
];

async fn open_pair(
    file_backed: bool,
    dir: &tempfile::TempDir,
) -> (Connection, rusqlite::Connection) {
    let (f, r) = if file_backed {
        (
            Connection::open(dir.path().join("f.db").to_str().unwrap())
                .await
                .unwrap(),
            rusqlite::Connection::open(dir.path().join("r.db")).unwrap(),
        )
    } else {
        (
            Connection::open(":memory:").await.unwrap(),
            rusqlite::Connection::open_in_memory().unwrap(),
        )
    };
    // Thousands of small transactions follow and none of them has to survive a
    // power loss: waiting for the disk took most of the run on files.
    for setup in ["PRAGMA synchronous = OFF;", SCHEMA] {
        f.execute_batch(setup).await.unwrap();
        r.execute_batch(setup).unwrap();
    }
    (f, r)
}

/// Runs every fourth statement of `STATEMENTS`, from `quarter` on, against
/// every target table.
async fn compare(file_backed: bool, quarter: usize) -> (Vec<String>, usize) {
    let dir = tempfile::tempdir().unwrap();
    let (f, r) = open_pair(file_backed, &dir).await;
    let db = if file_backed { "file" } else { "memory" };
    let mut diffs = Vec::new();
    let mut runs = 0usize;
    for (target, ddl, after_fill) in TARGETS {
        for (sql, params) in STATEMENTS.iter().skip(quarter).step_by(4) {
            let values: Vec<SqliteValue> =
                params.iter().copied().map(SqliteValue::Integer).collect();
            for prepared in [false, true] {
                runs += 1;
                for setup in [RESET, *ddl, FILL, *after_fill] {
                    f.execute_batch(setup).await.unwrap();
                    r.execute_batch(setup).unwrap();
                }
                let stock = r
                    .execute(sql, rusqlite::params_from_iter(params.iter()))
                    .map_err(|e| e.to_string());
                let frank = match (prepared, values.is_empty()) {
                    (false, true) => f.execute(sql).await,
                    (false, false) => f.execute_with_params(sql, &values).await,
                    (true, _) => match f.prepare(sql).await {
                        Ok(stmt) if values.is_empty() => stmt.execute().await,
                        Ok(stmt) => stmt.execute_with_params(&values).await,
                        Err(e) => Err(e),
                    },
                }
                .map_err(|e| e.to_string());
                let path = format!("[{db}, {target}, prepared={prepared}] `{sql}` {params:?}");
                let changes_match = match (&frank, &stock) {
                    (Ok(frank), Ok(stock)) => frank == stock,
                    (Err(_), Err(_)) => true,
                    _ => false,
                };
                if !changes_match {
                    diffs.push(format!(
                        "  {path}\n     changes: frank= {frank:?} stock= {stock:?}"
                    ));
                }
                for check in CHECKS {
                    let (fr, rr) = (fq(&f, check).await, rq(&r, check));
                    if fr != rr {
                        diffs.push(format!(
                            "  {path}\n     `{check}`:\n     frank= {fr:?}\n     stock= {rr:?}"
                        ));
                    }
                }
            }
        }
    }
    f.close().await.unwrap();
    (diffs, runs)
}

/// One test per quarter and storage, so that they run side by side: in one
/// test they took over five minutes in a debug build.
macro_rules! dml_correlated_subqueries_match_stock {
    ($($name:ident: $file_backed:literal, $quarter:literal;)*) => {
        $(#[test]
        fn $name() {
            assert_dml_matches_stock($file_backed, $quarter);
        })*
    };
}

dml_correlated_subqueries_match_stock! {
    dml_correlated_subqueries_match_stock_in_memory_1: false, 0;
    dml_correlated_subqueries_match_stock_in_memory_2: false, 1;
    dml_correlated_subqueries_match_stock_in_memory_3: false, 2;
    dml_correlated_subqueries_match_stock_in_memory_4: false, 3;
    dml_correlated_subqueries_match_stock_on_file_1: true, 0;
    dml_correlated_subqueries_match_stock_on_file_2: true, 1;
    dml_correlated_subqueries_match_stock_on_file_3: true, 2;
    dml_correlated_subqueries_match_stock_on_file_4: true, 3;
}

fn assert_dml_matches_stock(file_backed: bool, quarter: usize) {
    asupersync::test_utils::run_test(move || async move {
        let (diffs, runs) = compare(file_backed, quarter).await;
        assert!(
            diffs.is_empty(),
            "{} divergence(s) over {runs} statement run(s) from rusqlite:\n{}",
            diffs.len(),
            diffs.join("\n")
        );
    });
}

/// A SET subquery the compiled scan answers keeps the compiled UPDATE; only
/// one it cannot answer is evaluated row by row.
#[test]
fn only_uncompiled_set_subqueries_run_row_by_row() {
    const ROW_BY_ROW: &str = "update_row_by_row_correlated_set_fallback";
    let compiled = [
        "UPDATE u SET n = (SELECT count(*) FROM t AS x WHERE x.g = u.g)",
        "UPDATE u SET n = EXISTS (SELECT 1 FROM t AS x WHERE x.g = u.g AND x.id > u.id + 40)",
        "UPDATE u SET n = (SELECT x.n FROM t AS x WHERE x.id = u.id + 3)",
        "UPDATE u SET n = (SELECT 5)",
        "UPDATE u SET n = -1 WHERE EXISTS (SELECT 1 FROM vt WHERE vt.id = u.id)",
        "UPDATE u SET n = (SELECT count(*) FILTER (WHERE a.d > u.n) FROM a WHERE a.g = u.g)",
        "UPDATE u SET n = (SELECT max(a.d) - min(a.d) + u.id FROM a WHERE a.g = u.g)",
        "UPDATE u SET n = (SELECT max(a.d) || a.s FROM a WHERE a.g = u.g)",
        "UPDATE u SET n = (SELECT sum(a.e) FROM a WHERE a.g = u.g)",
        "UPDATE u SET n = (SELECT max(DISTINCT a.d) FROM a WHERE a.g = u.g)",
        "UPDATE u SET n = (SELECT count(*) FROM a WHERE a.g = u.g AND a.d IN (SELECT v FROM one))",
        "UPDATE u SET n = (SELECT count(*) FROM a WHERE a.g = u.g AND u.n IN (1, 3))",
        "UPDATE u SET n = (SELECT count(*) FROM a WHERE (a.d, a.id) IN ((5, 1), (8, 9)))",
    ];
    let row_by_row = [
        "UPDATE u SET n = (SELECT max(DISTINCT a.d) || a.s FROM a WHERE a.g = u.g)",
        "UPDATE u SET n = (SELECT sum(a.d) OVER () FROM a WHERE a.g = u.g LIMIT 1)",
        "UPDATE u SET n = (SELECT count(*) FROM a WHERE a.g = u.g AND u.n IN (SELECT v FROM one))",
        "UPDATE u SET n = EXISTS (SELECT 1 FROM a WHERE a.g = u.g AND u.n IN one)",
        "UPDATE u SET n = EXISTS (SELECT 1 FROM a WHERE a.g = u.g AND (a.d, a.id) IN ((5, 1)))",
        "UPDATE u SET n = (SELECT group_concat(a.s ORDER BY a.d) FROM a WHERE a.g = u.g)",
        "UPDATE u SET (n, v) = (SELECT max(a.d) || a.s, min(a.d) || a.s FROM a WHERE a.g = u.g)",
        "UPDATE u SET n = (SELECT count(*) FROM vt WHERE vt.id = u.id)",
        "UPDATE u SET n = EXISTS (SELECT 1 FROM t AS x JOIN k ON x.g = k.g WHERE x.id = u.id)",
        "UPDATE u SET n = (SELECT 5 WHERE u.n > 2)",
    ];
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().unwrap();
        let (f, _r) = open_pair(false, &dir).await;
        f.set_fallback_capture_enabled(true);
        let mut wrong = Vec::new();
        for (sql, expect_row_by_row) in compiled
            .iter()
            .map(|sql| (sql, false))
            .chain(row_by_row.iter().map(|sql| (sql, true)))
        {
            for setup in [RESET, TARGETS[0].1, FILL, TARGETS[0].2] {
                f.execute_batch(setup).await.unwrap();
            }
            f.reset_fallback_decision_evidence();
            f.execute(sql).await.unwrap();
            let went_row_by_row = f
                .fallback_decision_snapshot()
                .decisions
                .iter()
                .any(|decision| decision.decision_reason == ROW_BY_ROW);
            if went_row_by_row != expect_row_by_row {
                wrong.push(format!(
                    "  `{sql}`: row by row = {went_row_by_row}, expected {expect_row_by_row}"
                ));
            }
        }
        f.close().await.unwrap();
        assert!(wrong.is_empty(), "routing:\n{}", wrong.join("\n"));
    });
}

/// bd-dml-agg-subq-se0lb: the subqueries of `STATEMENTS` over `a`, in the body
/// of a trigger, in RETURNING and in a SELECT's columns, WHERE and ORDER BY.
#[test]
fn subqueries_in_triggers_returning_and_select_match_stock() {
    const SUBQUERIES: &[&str] = &[
        "SELECT count(*) FILTER (WHERE a.d > 100) FROM a WHERE a.g = u.g",
        "SELECT sum(a.d) FILTER (WHERE a.d > u.id) FROM a WHERE a.g = u.g",
        "SELECT count(*) + u.id FROM a WHERE a.g = u.g",
        "SELECT coalesce(sum(a.d), u.v) FROM a WHERE a.g = u.g",
        "SELECT max(a.d) || a.s FROM a WHERE a.g = u.g",
        "SELECT min(a.d) || a.s || u.v FROM a WHERE a.g = u.g",
        "SELECT group_concat(a.s, ',' ORDER BY a.d DESC, a.id) FROM a WHERE a.g = u.g",
        "SELECT sum(a.e) FROM a WHERE a.g = u.g",
        "SELECT max(DISTINCT a.d) || a.s FROM a WHERE a.g = u.g",
        "SELECT sum(a.d) OVER (ORDER BY a.id) FROM a WHERE a.g = u.g LIMIT 1",
        "SELECT count(*) FROM a WHERE a.g = u.g AND u.n IN (SELECT v FROM one)",
        "SELECT count(*) FROM a WHERE a.g = u.g AND (a.d, a.id) IN ((5, 1), (8, 9))",
        "EXISTS (SELECT 1 FROM a WHERE a.g = u.g AND u.n IN (SELECT v FROM one))",
        "NOT EXISTS (SELECT 1 FROM a WHERE a.g = u.g AND u.n NOT IN one)",
        "EXISTS (SELECT 1 FROM a WHERE a.g = u.g AND (a.d, u.n) IN (SELECT 9, v FROM one))",
    ];
    asupersync::test_utils::run_test(|| async {
        let mut diffs = Vec::new();
        for file_backed in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let (f, r) = open_pair(file_backed, &dir).await;
            for sub in SUBQUERIES {
                let trigger = format!(
                    "CREATE TRIGGER u_v AFTER UPDATE OF v ON u BEGIN \
                       UPDATE u SET n = ({sub}) WHERE id = new.id; END; \
                     UPDATE u SET v = v; DROP TRIGGER u_v;"
                );
                for setup in [RESET, TARGETS[0].1, FILL, TARGETS[0].2, &trigger] {
                    f.execute_batch(setup).await.unwrap();
                    r.execute_batch(setup).unwrap();
                }
                for query in [
                    "SELECT id, v, g, n FROM u ORDER BY id".to_owned(),
                    format!("UPDATE u SET v = v RETURNING id, ({sub})"),
                    format!("SELECT id, ({sub}) FROM u ORDER BY id"),
                    format!("SELECT id FROM u WHERE ({sub}) IS NOT NULL ORDER BY id"),
                    format!("SELECT id FROM u WHERE ({sub}) ORDER BY id"),
                    format!("SELECT id FROM u ORDER BY ({sub}), id"),
                ] {
                    let (actual, expected) = (fq(&f, &query).await, rq(&r, &query));
                    if actual != expected {
                        diffs.push(format!(
                            "  [file={file_backed}] `{sub}` then `{query}`\n     \
                             frank= {actual:?}\n     stock= {expected:?}"
                        ));
                    }
                }
            }
            f.close().await.unwrap();
        }
        assert!(
            diffs.is_empty(),
            "{} divergence(s):\n{}",
            diffs.len(),
            diffs.join("\n")
        );
    });
}

/// bd-ew10g: a SET probe must observe earlier writes by the UPDATE's other
/// cursor, including when the probe lands on the same physical row again.
#[test]
fn update_self_read_probes_see_preceding_writes() {
    const SETUP: &str = "DROP TABLE IF EXISTS c; \
        CREATE TABLE c(id INTEGER PRIMARY KEY, k INTEGER, x); \
        CREATE INDEX c_k ON c(k); \
        INSERT INTO c VALUES (1, 1, 1), (2, 2, 2), (3, 3, 3), (4, 4, 4);";
    const UPDATES: &[&str] = &[
        "UPDATE c SET x = 10 + EXISTS (SELECT 1 FROM c AS c2 \
         WHERE c2.id = c.id - 1 AND c2.x >= 10)",
        "UPDATE c SET x = 10 + (SELECT c2.x FROM c AS c2 WHERE c2.id = c.id - 1)",
        "UPDATE c SET x = 10 + EXISTS (SELECT 1 FROM c AS c2 \
         WHERE c2.id < c.id AND c2.x >= 10)",
        "UPDATE c SET x = 10 + EXISTS (SELECT 1 FROM c AS c2 \
         WHERE c2.k = c.k - 1 AND c2.x >= 10)",
        "UPDATE c SET x = 10 + (SELECT c2.x FROM c AS c2 WHERE c2.k = c.k - 1)",
        "UPDATE c SET x = 10 + EXISTS (SELECT 1 FROM c AS c2 \
         WHERE c2.id = c.id - 1 AND c2.x >= 10) WHERE id > 1",
        "UPDATE c SET x = 10 + (SELECT c2.x FROM c AS c2 \
         WHERE c2.id = c.id - c.id + 1)",
    ];
    asupersync::test_utils::run_test(|| async {
        let mut diffs = Vec::new();
        for file_backed in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let (f, r) = open_pair(file_backed, &dir).await;
            f.set_fallback_capture_enabled(true);
            for explicit_transaction in [false, true] {
                for prepared in [false, true] {
                    for sql in UPDATES {
                        f.execute_batch(SETUP).await.unwrap();
                        r.execute_batch(SETUP).unwrap();
                        if explicit_transaction {
                            f.execute("BEGIN IMMEDIATE").await.unwrap();
                            r.execute("BEGIN IMMEDIATE", []).unwrap();
                        }
                        f.reset_fallback_decision_evidence();
                        let frank = if prepared {
                            f.prepare(sql).await.unwrap().execute().await.unwrap()
                        } else {
                            f.execute(sql).await.unwrap()
                        };
                        let stock = r.execute(sql, []).unwrap();
                        let query = "SELECT id, k, x FROM c ORDER BY id";
                        let actual = fq(&f, query).await;
                        let expected = rq(&r, query);
                        if frank != stock || actual != expected {
                            diffs.push(format!(
                                "[file={file_backed}, transaction={explicit_transaction}, \
                                 prepared={prepared}] `{sql}`: changes {frank}/{stock}, \
                                 fsqlite={actual:?}, stock={expected:?}"
                            ));
                        }
                        assert!(
                            !f.fallback_decision_snapshot()
                                .decisions
                                .iter()
                                .any(|decision| {
                                    decision.decision_reason
                                        == "update_row_by_row_correlated_set_fallback"
                                }),
                            "supported self-read must retain its compiled UPDATE: {sql}"
                        );
                        if explicit_transaction {
                            f.execute("COMMIT").await.unwrap();
                            r.execute("COMMIT", []).unwrap();
                        }
                    }
                }
            }
            f.close().await.unwrap();
        }
        assert!(
            diffs.is_empty(),
            "self-read divergence(s):\n{}",
            diffs.join("\n")
        );
    });
}

#[test]
fn update_trigger_probe_sees_preceding_writes() {
    const SETUP: &str = "CREATE TABLE c(id INTEGER PRIMARY KEY, x); \
        INSERT INTO c VALUES (1, 1), (2, 2), (3, 3), (4, 4); \
        CREATE TABLE seen(id, preceding_x); \
        CREATE TRIGGER c_au AFTER UPDATE ON c BEGIN \
          INSERT INTO seen VALUES (new.id, \
            (SELECT c2.x FROM c AS c2 WHERE c2.id = new.id - 1)); \
        END;";
    asupersync::test_utils::run_test(|| async {
        for file_backed in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let (f, r) = open_pair(file_backed, &dir).await;
            f.execute_batch(SETUP).await.unwrap();
            r.execute_batch(SETUP).unwrap();
            let sql = "UPDATE c SET x = x + 10";
            assert_eq!(f.execute(sql).await.unwrap(), r.execute(sql, []).unwrap());
            let query = "SELECT id, preceding_x FROM seen ORDER BY id";
            assert_eq!(fq(&f, query).await, rq(&r, query), "file={file_backed}");
            f.close().await.unwrap();
        }
    });
}

/// A declared rowid, _rowid_ and oid may all hold the same ordinary value.
/// Freezing qualifying rows must use the INTEGER PRIMARY KEY in that case.
#[test]
fn correlated_dml_uses_ipk_when_all_hidden_rowid_aliases_are_shadowed() {
    const RESET: &str = "DROP TABLE IF EXISTS shadowed;
        CREATE TABLE shadowed(rowid INT, id INTEGER PRIMARY KEY, _rowid_ INT, oid INT, v INT);
        INSERT INTO shadowed VALUES (99,1,99,99,10),(99,2,99,99,20),(99,3,99,99,30);";
    const ROWS: &str = "SELECT id,rowid,_rowid_,oid,v FROM shadowed ORDER BY id";
    const QUERIES: &[(&str, bool)] = &[
        ("DELETE FROM shadowed WHERE EXISTS (SELECT 1 FROM matching WHERE matching.x=shadowed.id)", false),
        ("DELETE FROM shadowed AS d WHERE EXISTS (SELECT 1 FROM probe AS a JOIN probe AS b ON a.x=b.x WHERE a.x=d.id)", false),
        ("DELETE FROM shadowed AS d WHERE NOT EXISTS (SELECT 1 FROM matching WHERE matching.x=d.id)", false),
        ("DELETE FROM shadowed AS d WHERE EXISTS (SELECT 1 FROM probe WHERE probe.x<=d.id LIMIT 1 OFFSET 1)", false),
        ("UPDATE shadowed SET v=100 WHERE EXISTS (SELECT 1 FROM matching WHERE matching.x=shadowed.id)", false),
        ("UPDATE shadowed AS d SET v=v+1 WHERE d.id IN (SELECT a.x FROM probe AS a JOIN probe AS b ON a.x=b.x WHERE a.x=d.id)", false),
        ("DELETE FROM shadowed AS d WHERE EXISTS (SELECT 1 FROM matching WHERE matching.x=d.id+100)", false),
        ("DELETE FROM shadowed WHERE EXISTS (SELECT 1 FROM matching WHERE matching.x=shadowed.id) RETURNING id,v", true),
        ("UPDATE shadowed SET v=100 WHERE EXISTS (SELECT 1 FROM matching WHERE matching.x=shadowed.id) RETURNING id,v", true),
        // A supported single-table correlated probe retains its normal path.
        ("DELETE FROM shadowed WHERE EXISTS (SELECT 1 FROM probe WHERE probe.x=shadowed.id)", false),
    ];
    asupersync::test_utils::run_test(|| async {
        for file_backed in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("locators.db");
            let conn = Connection::open(if file_backed {
                path.to_str().unwrap()
            } else {
                ":memory:"
            }).await.unwrap();
            let stock = rusqlite::Connection::open_in_memory().unwrap();
            let setup = "CREATE TABLE probe(x INTEGER); INSERT INTO probe VALUES (0),(2);
                CREATE VIEW matching AS SELECT x FROM probe;";
            conn.execute_batch(setup).await.unwrap();
            stock.execute_batch(setup).unwrap();
            for prepared in [false, true] {
                for &(sql, returning) in QUERIES {
                    conn.execute_batch(RESET).await.unwrap();
                    stock.execute_batch(RESET).unwrap();
                    if returning {
                        let expected = rq(&stock, sql);
                        let rows = if prepared {
                            conn.prepare(sql).await.unwrap().query().await.unwrap()
                        } else {
                            conn.query(sql).await.unwrap()
                        };
                        let actual = rows.iter()
                            .map(|row| row.values().iter().map(tag_f).collect::<Vec<_>>())
                            .collect::<Vec<_>>();
                        assert_eq!(actual, expected, "file={file_backed} prepared={prepared}: {sql}");
                    } else {
                        let expected = stock.execute(sql, []).unwrap();
                        let actual = if prepared {
                            conn.prepare(sql).await.unwrap().execute().await.unwrap()
                        } else {
                            conn.execute(sql).await.unwrap()
                        };
                        assert_eq!(actual, expected, "file={file_backed} prepared={prepared}: {sql}");
                    }
                    assert_eq!(fq(&conn, ROWS).await, rq(&stock, ROWS), "{sql}");
                }
            }
            conn.close().await.unwrap();
        }
    });
}

/// With all aliases shadowed and no IPK, selecting the user rowid as a
/// locator can delete unrelated rows. Reject the unsupported replay before
/// it mutates anything.
#[test]
fn correlated_dml_without_an_accessible_row_key_preserves_rows() {
    asupersync::test_utils::run_test(|| async {
        let conn = Connection::open(":memory:").await.unwrap();
        conn.execute_batch(
            "CREATE TABLE shadowed(rowid INT, _rowid_ INT, oid INT, x INT);
             INSERT INTO shadowed VALUES(99,99,99,1),(99,99,99,2);
             CREATE TABLE s(x); INSERT INTO s VALUES(2);
             CREATE VIEW v AS SELECT x FROM s;"
        ).await.unwrap();
        let query = "SELECT rowid,_rowid_,oid,x FROM shadowed ORDER BY x";
        let before = fq(&conn, query).await;
        for sql in [
            "DELETE FROM shadowed WHERE EXISTS(SELECT 1 FROM v WHERE v.x=shadowed.x)",
            "UPDATE shadowed SET x=3 WHERE EXISTS(SELECT 1 FROM v WHERE v.x=shadowed.x)",
        ] {
            let error = conn.execute(sql).await.expect_err("an inaccessible locator must be rejected");
            assert!(matches!(error, fsqlite_error::FrankenError::NotImplemented(_)), "{error}");
            assert_eq!(fq(&conn, query).await, before, "{sql}");
        }
    });
}
