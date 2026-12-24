#![recursion_limit = "512"]

//! Join keys compare under SQLite's comparison affinity on every join lane
//! (bd-kr6hf, bd-y5mc8, bd-noaff, bd-inlst).
//!
//! - A numeric column against a typeless one compares under NUMERIC affinity,
//!   so the integer 2 equals the TEXT '2', ' 2' and '2.0' stored in a typeless
//!   column. The index lookup lane used to seek only the raw number and missed
//!   that text.
//! - A TEXT column against a typeless one compares without conversion
//!   (GH#428), so the integer 2 in a typeless column does not equal '2'. The
//!   hash join used to convert the typeless side to TEXT.
//! - A computed column of a view, CTE or subquery has no affinity at all, so
//!   TEXT does convert it: a count of 2 equals '2'. It used to pass for a
//!   typeless column.
//!
//! Every column of one table is joined to every column of another, across
//! INTEGER, TEXT, REAL, NUMERIC, BLOB and typeless affinities, with stored
//! values that conversion changes. Each query runs as an inner and a LEFT
//! join, as row output with and without ORDER BY, `SELECT *`, an aggregate, a
//! grouped aggregate, a comma join (the hash join) and a projection only the
//! interpreted join evaluates, with and without single-column indexes, in
//! memory and file-backed. Three-table chains go through UNIQUE indexes and
//! the rowid. Results are compared with rusqlite.
//!
//! The ordered queries also cover ORDER BY ordinals, DESC and NULLS FIRST/LAST.
//! The VDBE join lanes emitted ordinals as constant sort keys (`ORDER BY 2`
//! kept scan order) and opened their sorter in a form that dropped DESC.

use fsqlite_core::connection::Connection;
use fsqlite_types::value::SqliteValue;

fn tag_f(v: &SqliteValue) -> String {
    match v {
        SqliteValue::Null => "NULL".to_owned(),
        SqliteValue::Integer(n) => format!("i{n}"),
        SqliteValue::Float(f) => format!("r{f}"),
        SqliteValue::Text(s) => format!("'{s}'"),
        SqliteValue::Blob(b) => format!("x{b:?}"),
    }
}

fn tag_r(v: &rusqlite::types::Value) -> String {
    match v {
        rusqlite::types::Value::Null => "NULL".to_owned(),
        rusqlite::types::Value::Integer(n) => format!("i{n}"),
        rusqlite::types::Value::Real(f) => format!("r{f}"),
        rusqlite::types::Value::Text(s) => format!("'{s}'"),
        rusqlite::types::Value::Blob(b) => format!("x{b:?}"),
    }
}

/// Column name and declared type, shared by `p` and `c`.
const COLUMNS: &[(&str, &str)] = &[
    ("i", "INTEGER"),
    ("t", "TEXT"),
    ("r", "REAL"),
    ("n", "NUMERIC"),
    ("b", "BLOB"),
    ("x", ""),
];

/// Stored values. Each row puts the same literal in every column, so each
/// column's affinity decides what is stored.
const VALUES: &[&str] = &[
    "1",
    "2",
    "2.0",
    "2.5",
    "'2'",
    "' 2'",
    "'2.0'",
    "'02'",
    "'2abc'",
    "'abc'",
    "'+2'",
    "'2e0'",
    "x'32'",
    "NULL",
    "-3",
    "'-3'",
    "9223372036854775807",
    "'9223372036854775807'",
];

fn setup() -> Vec<String> {
    let cols = COLUMNS
        .iter()
        .map(|(name, ty)| format!("{name} {ty}"))
        .collect::<Vec<_>>()
        .join(", ");
    let mut sql = vec![
        format!("CREATE TABLE p(id INTEGER PRIMARY KEY, {cols})"),
        format!("CREATE TABLE c(id INTEGER PRIMARY KEY, {cols})"),
        // Chain target: distinct keys behind UNIQUE indexes.
        "CREATE TABLE q(id INTEGER PRIMARY KEY, k TEXT UNIQUE, m INTEGER UNIQUE, x UNIQUE)"
            .to_owned(),
        "INSERT INTO q VALUES (1,'1',1,'1'),(2,'2',2,2),(3,'abc',3,' 2'),(4,'2.0',4,2.5),\
         (5,' 2',5,'abc')"
            .to_owned(),
    ];
    for (table, offset) in [("p", 0), ("c", 100)] {
        for (i, value) in VALUES.iter().enumerate() {
            let values = std::iter::repeat_n(*value, COLUMNS.len())
                .collect::<Vec<_>>()
                .join(", ");
            sql.push(format!(
                "INSERT INTO {table} VALUES ({}, {values})",
                offset + i + 1
            ));
        }
    }
    sql
}

fn indexes() -> Vec<String> {
    let mut sql = Vec::new();
    for table in ["p", "c"] {
        for (name, _) in COLUMNS {
            sql.push(format!("CREATE INDEX {table}_{name} ON {table}({name})"));
        }
    }
    sql
}

/// `(sql, ordered)`: unordered results are compared as sorted multisets.
fn queries() -> Vec<(String, bool)> {
    let keys = COLUMNS
        .iter()
        .map(|(name, _)| *name)
        .chain(std::iter::once("id"))
        .collect::<Vec<_>>();
    let mut queries = Vec::new();
    for pc in &keys {
        for cc in &keys {
            let on = format!("c.{cc} = p.{pc}");
            for join in ["JOIN", "LEFT JOIN"] {
                queries.push((
                    format!("SELECT p.id, c.id FROM p {join} c ON {on} ORDER BY 1, 2"),
                    true,
                ));
                queries.push((format!("SELECT p.id, c.id FROM p {join} c ON {on}"), false));
                queries.push((format!("SELECT * FROM p {join} c ON {on}"), false));
                // Ordinals name result columns, counting those `*` expands.
                queries.push((
                    format!("SELECT p.id, c.id FROM p {join} c ON {on} ORDER BY 2 DESC, 1"),
                    true,
                ));
                queries.push((
                    format!("SELECT * FROM p {join} c ON {on} ORDER BY 8 DESC, 1"),
                    true,
                ));
                queries.push((
                    format!(
                        "SELECT p.id, c.id, c.{cc} FROM p {join} c ON {on} \
                         ORDER BY c.{cc} DESC NULLS FIRST, 2 NULLS LAST, p.id DESC"
                    ),
                    true,
                ));
                queries.push((
                    format!("SELECT count(*), sum(c.id), max(p.id) FROM p {join} c ON {on}"),
                    true,
                ));
            }
            queries.push((
                format!(
                    "SELECT p.id, count(*), sum(c.id) FROM p JOIN c ON {on} GROUP BY p.id \
                     ORDER BY 1"
                ),
                true,
            ));
            queries.push((
                format!("SELECT p.id, count(*), sum(c.id) FROM p JOIN c ON {on} GROUP BY p.id"),
                false,
            ));
            queries.push((
                format!("SELECT p.id, c.id FROM p, c WHERE {on} ORDER BY 1, 2"),
                true,
            ));
            queries.push((
                format!(
                    "SELECT p.id, typeof(p.{pc}), c.id, typeof(c.{cc}) FROM p JOIN c ON {on} \
                     ORDER BY 1, 3"
                ),
                true,
            ));
        }
    }
    // Chains: p -> q through each UNIQUE key, then back to c by rowid.
    for pc in &keys {
        for qk in ["k", "m", "x", "id"] {
            queries.push((
                format!(
                    "SELECT p.id, q.id, c.id FROM p JOIN q ON q.{qk} = p.{pc} \
                     JOIN c ON c.id = q.id + 100 ORDER BY 1, 2, 3"
                ),
                true,
            ));
            queries.push((
                format!(
                    "SELECT p.id, q.id, c.id FROM p JOIN q ON q.{qk} = p.{pc} \
                     JOIN c ON c.x = q.m ORDER BY 1, 2, 3"
                ),
                true,
            ));
        }
    }
    queries
}

async fn franken_rows(conn: &Connection, sql: &str) -> Result<Vec<Vec<String>>, String> {
    conn.query(sql)
        .await
        .map(|rows| {
            rows.iter()
                .map(|row| row.values().iter().map(tag_f).collect())
                .collect()
        })
        .map_err(|error| format!("{error:?}"))
}

fn stock_rows(conn: &rusqlite::Connection, sql: &str) -> Result<Vec<Vec<String>>, String> {
    let mut stmt = conn.prepare(sql).map_err(|error| error.to_string())?;
    let ncol = stmt.column_count();
    stmt.query_map([], |row| {
        Ok((0..ncol)
            .map(|i| tag_r(&row.get::<_, rusqlite::types::Value>(i).unwrap()))
            .collect())
    })
    .map_err(|error| error.to_string())?
    .collect::<Result<_, _>>()
    .map_err(|error| error.to_string())
}

async fn mismatches(f: &Connection, r: &rusqlite::Connection, label: &str) -> Vec<String> {
    let mut found = Vec::new();
    for (sql, ordered) in queries() {
        let mut ff = franken_rows(f, &sql).await;
        let mut rr = stock_rows(r, &sql);
        if !ordered {
            if let Ok(rows) = &mut ff {
                rows.sort();
            }
            if let Ok(rows) = &mut rr {
                rows.sort();
            }
        }
        if ff != rr {
            found.push(format!(
                "[{label}] `{sql}`\n  fsqlite: {ff:?}\n  sqlite:  {rr:?}"
            ));
        }
    }
    found
}

#[test]
fn join_keys_compare_under_sqlite_comparison_affinity() {
    for file_backed in [false, true] {
        for indexed in [false, true] {
            asupersync::test_utils::run_test(|| async move {
                let dir = tempfile::tempdir().unwrap();
                let path = dir.path().join("join_typeless_affinity.db");
                let f = if file_backed {
                    Connection::open(path.to_str().unwrap()).await.unwrap()
                } else {
                    Connection::open(":memory:").await.unwrap()
                };
                let r = rusqlite::Connection::open_in_memory().unwrap();
                let mut sql = setup();
                if indexed {
                    sql.extend(indexes());
                }
                for statement in &sql {
                    f.execute(statement).await.unwrap();
                    r.execute(statement, []).unwrap();
                }
                let label = format!(
                    "{} {}",
                    if file_backed { "file" } else { "memory" },
                    if indexed { "indexed" } else { "unindexed" }
                );
                let found = mismatches(&f, &r, &label).await;
                assert!(
                    found.is_empty(),
                    "{} queries differ from SQLite; first ones:\n{}",
                    found.len(),
                    found.iter().take(25).cloned().collect::<Vec<_>>().join("\n")
                );
            });
        }
    }
}

/// Every computed column of a view, a grouped view, a grouped subquery and a
/// CTE against every declared column, in each construct that compares two values.
fn computed_queries() -> Vec<String> {
    let maxima = COLUMNS
        .iter()
        .map(|(name, _)| format!("max({name}) AS {name}"))
        .collect::<Vec<_>>()
        .join(", ");
    let grouped = format!("(SELECT id, {maxima} FROM p GROUP BY id)");
    let mut queries = Vec::new();
    for src in ["vf", "vg", grouped.as_str()] {
        for (a, _) in COLUMNS {
            for (b, _) in COLUMNS {
                let on = format!("v.{a} = c.{b}");
                queries.extend([
                    format!("SELECT v.id, c.id FROM {src} v JOIN c ON {on}"),
                    format!("SELECT v.id, c.id FROM c JOIN {src} v ON c.{b} = v.{a}"),
                    format!("SELECT v.id, c.id FROM {src} v LEFT JOIN c ON {on}"),
                    format!("SELECT v.id, c.id FROM c LEFT JOIN {src} v ON {on}"),
                    format!("SELECT v.id, c.id FROM {src} v, c WHERE {on}"),
                    format!("SELECT v.id, c.id FROM {src} v JOIN c ON v.{a} < c.{b}"),
                    format!(
                        "SELECT x.id, c.id FROM (SELECT id, {a} AS {b} FROM {src} v) x \
                         JOIN c USING ({b})"
                    ),
                    format!("SELECT v.id FROM {src} v WHERE EXISTS (SELECT 1 FROM c WHERE {on})"),
                    format!("SELECT c.id FROM c WHERE EXISTS (SELECT 1 FROM {src} v WHERE {on})"),
                    format!("SELECT v.id FROM {src} v WHERE v.{a} IN (SELECT {b} FROM c)"),
                    format!(
                        "SELECT v.id FROM {src} v \
                         WHERE v.{a} NOT IN (SELECT {b} FROM c WHERE id < 103)"
                    ),
                    format!("SELECT c.id FROM c WHERE c.{b} IN (SELECT {a} FROM {src} v)"),
                    format!(
                        "SELECT v.id, v.{a} IN (SELECT {b} FROM c) FROM {src} v \
                         LEFT JOIN c z ON z.id = 101"
                    ),
                    format!(
                        "SELECT v.id, (v.{a}, 1) IN (SELECT {b}, 1 FROM c) FROM {src} v \
                         LEFT JOIN c z ON z.id = 101"
                    ),
                    format!("SELECT c.id, (SELECT count(*) FROM {src} v WHERE {on}) FROM c"),
                    format!(
                        "SELECT v.id, c.id FROM {src} v, c \
                         WHERE CASE v.{a} WHEN c.{b} THEN 1 ELSE 0 END"
                    ),
                    format!(
                        "SELECT v.id, c.id FROM {src} v, c WHERE c.{b} BETWEEN v.{a} AND v.{a}"
                    ),
                    format!(
                        "SELECT v.id, c.id, v.{a} IS c.{b}, v.{a} > c.{b} FROM {src} v, c \
                         WHERE v.id = 5"
                    ),
                ]);
            }
        }
    }
    // The outer value reaches a CTE's own statement as a constant.
    for (a, _) in COLUMNS {
        for (b, _) in COLUMNS {
            for on in [
                format!("v.a = c.{b}"),
                format!("c.{b} >= v.a"),
                format!("v.a BETWEEN c.{b} AND c.{b}"),
            ] {
                queries.push(format!(
                    "WITH v(a) AS (SELECT coalesce({a}, NULL) FROM p) \
                     SELECT c.id, (SELECT count(*) FROM v WHERE {on}) FROM c"
                ));
            }
        }
    }
    queries
}

/// The queries SQLite answers differently, comparing rows in any order.
async fn sorted_mismatches(
    f: &Connection,
    r: &rusqlite::Connection,
    queries: &[String],
) -> Vec<String> {
    let mut found = Vec::new();
    for sql in queries {
        let mut ff = franken_rows(f, sql).await;
        let mut rr = stock_rows(r, sql);
        assert!(rr.is_ok(), "SQLite refuses `{sql}`: {rr:?}");
        for rows in [&mut ff, &mut rr].into_iter().flatten() {
            rows.sort();
        }
        if ff != rr {
            found.push(format!("`{sql}`\n  fsqlite: {ff:?}\n  sqlite:  {rr:?}"));
        }
    }
    found
}

fn assert_no_mismatch(found: &[String]) {
    assert!(
        found.is_empty(),
        "{} queries differ from SQLite; first ones:\n{}",
        found.len(),
        found[..found.len().min(25)].join("\n")
    );
}

#[test]
fn computed_columns_compare_without_an_affinity() {
    for indexed in [false, true] {
        asupersync::test_utils::run_test(|| async move {
            let f = Connection::open(":memory:").await.unwrap();
            let r = rusqlite::Connection::open_in_memory().unwrap();
            let project = |call: &str| {
                COLUMNS
                    .iter()
                    .map(|(name, _)| format!("{} AS {name}", call.replace('?', name)))
                    .collect::<Vec<_>>()
                    .join(", ")
            };
            let mut sql = setup();
            sql.push(format!(
                "CREATE VIEW vf AS SELECT id, {} FROM p",
                project("coalesce(?, NULL)")
            ));
            sql.push(format!(
                "CREATE VIEW vg AS SELECT id, {} FROM p GROUP BY id",
                project("max(?)")
            ));
            if indexed {
                sql.extend(indexes());
            }
            for statement in &sql {
                f.execute(statement).await.unwrap();
                r.execute(statement, []).unwrap();
            }
            // bd-inrea: `real_column IN (SELECT computed)` rounds integers
            // beyond 2^53 to REAL in SQLite, unlike `=`; fsqlite compares
            // them exactly in both. Those queries run without such a row.
            let (rounding, queries): (Vec<_>, Vec<_>) = computed_queries()
                .into_iter()
                .partition(|sql| sql.contains("IN (SELECT r") || sql.contains("c.r IN"));
            let mut found = sorted_mismatches(&f, &r, &queries).await;
            for statement in [
                "DELETE FROM p WHERE id > 16",
                "DELETE FROM c WHERE id > 116",
            ] {
                f.execute(statement).await.unwrap();
                r.execute(statement, []).unwrap();
            }
            found.extend(sorted_mismatches(&f, &r, &rounding).await);
            assert_no_mismatch(&found);
        });
    }
}

/// `USING` and `NATURAL` compare under the left column's collation, and TEXT
/// converts a computed key there too. The merged key used to compare under
/// either side's collation.
#[test]
fn using_keys_compare_like_the_same_on_clause() {
    asupersync::test_utils::run_test(|| async {
        let f = Connection::open(":memory:").await.unwrap();
        let r = rusqlite::Connection::open_in_memory().unwrap();
        for statement in [
            "CREATE TABLE a(k, x)",
            "CREATE TABLE b(k TEXT COLLATE NOCASE, y)",
            "CREATE TABLE c(k TEXT, y)",
            "CREATE TABLE d(k TEXT COLLATE RTRIM, y)",
            "INSERT INTO a VALUES (5, 'int'), ('6', 'txt'), ('Q', 'up')",
            "INSERT INTO b VALUES ('5', 1), ('6', 2), ('q', 3)",
            "INSERT INTO c VALUES ('5', 1), ('6', 2), ('q', 3)",
            "INSERT INTO d VALUES ('5', 1), ('6', 2), ('Q  ', 3)",
            "CREATE VIEW va AS SELECT coalesce(k, 0) AS k, x FROM a",
        ] {
            f.execute(statement).await.unwrap();
            r.execute(statement, []).unwrap();
        }
        let mut queries = Vec::new();
        for (left, right) in [
            ("a", "b"),
            ("a", "c"),
            ("a", "d"),
            ("b", "c"),
            ("b", "d"),
            ("va", "b"),
            ("va", "c"),
            ("va", "d"),
        ] {
            for (one, two) in [(left, right), (right, left)] {
                for join in ["JOIN", "LEFT JOIN", "RIGHT JOIN", "FULL JOIN"] {
                    queries.extend([
                        format!("SELECT * FROM {one} {join} {two} USING (k)"),
                        format!("SELECT * FROM {one} {join} {two} ON {one}.k = {two}.k"),
                        format!("SELECT k FROM {one} NATURAL {join} {two}"),
                        format!("SELECT count(k), count(*) FROM {one} {join} {two} USING (k)"),
                    ]);
                }
            }
        }
        let mut found = sorted_mismatches(&f, &r, &queries).await;
        for statement in ["CREATE INDEX bk ON b(k)", "CREATE INDEX ak ON a(k)"] {
            f.execute(statement).await.unwrap();
            r.execute(statement, []).unwrap();
            found.extend(sorted_mismatches(&f, &r, &queries).await);
        }
        assert_no_mismatch(&found);
    });
}

/// `x IN (SELECT y ...)` compares under the affinities of both x and y. As the
/// whole WHERE over a subquery, a VALUES list or a table function it used to
/// drop y's, unlike the same term beside another one.
#[test]
fn lone_in_filter_keeps_the_subquery_columns_affinity() {
    asupersync::test_utils::run_test(|| async {
        let f = Connection::open(":memory:").await.unwrap();
        let r = rusqlite::Connection::open_in_memory().unwrap();
        for statement in [
            "CREATE TABLE p(id INTEGER PRIMARY KEY, i INTEGER, t TEXT, x)",
            "INSERT INTO p VALUES (1, 1, '1', 1), (2, 2, '2', '2'), (3, 3, '3', 3), \
             (4, 4, '4', NULL)",
            "CREATE TABLE c(id INTEGER PRIMARY KEY, i INTEGER, t TEXT, x)",
            "INSERT INTO c VALUES (101, 1, '1', 1), (102, 2, '2', '2')",
            "CREATE VIEW ci AS SELECT i FROM c",
            "CREATE VIEW g AS SELECT x FROM p GROUP BY id",
        ] {
            f.execute(statement).await.unwrap();
            r.execute(statement, []).unwrap();
        }
        let sources = [
            "p",
            "g",
            "(SELECT x FROM p)",
            "(SELECT x FROM p LIMIT 9)",
            "(SELECT DISTINCT x FROM p)",
            "(SELECT max(x) AS x FROM p GROUP BY id)",
            "(SELECT x FROM p UNION SELECT '1')",
            "(SELECT t AS x FROM p)",
            "(SELECT i AS x FROM p)",
            "(SELECT column1 AS x FROM (VALUES (1), ('2'), (NULL)))",
            "(SELECT value AS x FROM json_each('[1,\"2\",3,null]'))",
        ];
        let sets = [
            "SELECT i FROM c",
            "SELECT t FROM c",
            "SELECT x FROM c",
            "SELECT i FROM c WHERE id = 102",
            "SELECT i FROM c WHERE 0",
            "SELECT i + 0 FROM c",
            "SELECT CAST(x AS INTEGER) FROM c",
            "SELECT DISTINCT i FROM c",
            "SELECT i FROM c ORDER BY i DESC LIMIT 1",
            "SELECT i FROM c UNION SELECT 7",
            "SELECT i FROM c UNION SELECT NULL",
            "SELECT max(i) FROM c",
            "SELECT i FROM ci",
            "SELECT i FROM (SELECT i FROM c)",
            "WITH w AS (SELECT i FROM c) SELECT i FROM w",
            "SELECT c.i FROM c WHERE c.i = src.x",
            "SELECT id FROM p",
        ];
        let mut queries = Vec::new();
        for source in sources {
            for set in sets {
                for filter in [
                    format!("x IN ({set})"),
                    format!("x NOT IN ({set})"),
                    format!("NOT x IN ({set})"),
                    format!("x IN ({set}) IS NOT TRUE"),
                    format!("(x IN ({set})) = 1"),
                    format!("x IN ({set}) AND x IS NOT NULL"),
                    format!("x IN ({set}) OR x = 3"),
                    format!("+x IN ({set})"),
                ] {
                    queries.push(format!("SELECT x FROM {source} AS src WHERE {filter}"));
                }
                queries.extend([
                    format!(
                        "SELECT x, count(*) FROM {source} AS src WHERE x IN ({set}) GROUP BY x"
                    ),
                    format!("SELECT count(*) FROM {source} AS src WHERE x IN ({set})"),
                    format!("SELECT x, x IN ({set}) FROM {source} AS src"),
                ]);
            }
            queries.push(format!("SELECT x FROM {source} AS src WHERE x IN ci"));
            queries.push(format!("SELECT x FROM {source} AS src WHERE x IN ('1', 2)"));
        }
        queries.extend(
            [
                "SELECT value FROM json_each('[1,\"2\"]') WHERE value IN (SELECT i FROM c)",
                "SELECT value FROM json_each('[1,\"2\"]') WHERE value IN (SELECT t FROM c)",
                "SELECT column1 FROM (VALUES (1), ('2')) WHERE column1 IN (SELECT i FROM c)",
                "SELECT id FROM p WHERE EXISTS (SELECT 1 FROM json_each('[1,\"2\"]') \
                 WHERE value IN (SELECT i FROM c))",
            ]
            .map(str::to_owned),
        );
        assert_no_mismatch(&sorted_mismatches(&f, &r, &queries).await);
    });
}

async fn opcodes(conn: &Connection, sql: &str) -> Vec<String> {
    conn.query(&format!("EXPLAIN {sql}"))
        .await
        .unwrap()
        .iter()
        .filter_map(|row| match row.values().get(1) {
            Some(SqliteValue::Text(op)) => Some(op.to_string()),
            _ => None,
        })
        .collect()
}

/// The exact shapes stay lookups, not nested loops: an inner untyped foreign
/// key drives from the child and seeks the parent by rowid, and a LEFT join
/// (which cannot be reordered) seeks the typeless index and then its TEXT
/// keys.
#[test]
fn typeless_join_keys_keep_lookup_plans() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("join_typeless_affinity_plans.db");
        let f = Connection::open(path.to_str().unwrap()).await.unwrap();
        let r = rusqlite::Connection::open_in_memory().unwrap();
        for sql in [
            "CREATE TABLE parent(id INTEGER PRIMARY KEY, x)",
            "CREATE TABLE child(id INTEGER PRIMARY KEY, parent_id, y)",
            "CREATE INDEX child_p ON child(parent_id)",
            "INSERT INTO parent VALUES (1,7),(2,14),(3,21)",
            "INSERT INTO child VALUES (10,1,0),(20,'2',0),(30,' 3',0),(31,'3.0',0),(32,3.0,0),\
             (33,'3abc',0),(34,x'33',0),(35,NULL,0),(36,'abc',0)",
        ] {
            f.execute(sql).await.unwrap();
            r.execute(sql, []).unwrap();
        }
        let inner = "SELECT parent.id, child.id FROM parent JOIN child \
                     ON child.parent_id = parent.id ORDER BY 1, 2";
        let left = "SELECT parent.id, child.id FROM parent LEFT JOIN child \
                    ON child.parent_id = parent.id ORDER BY 1, 2";
        let star = "SELECT * FROM parent JOIN child ON child.parent_id = parent.id ORDER BY 1, 4";
        for sql in [inner, left, star] {
            assert_eq!(
                franken_rows(&f, sql).await,
                stock_rows(&r, sql),
                "mismatch on `{sql}`"
            );
        }
        let ops = opcodes(&f, inner).await;
        assert!(
            ops.iter().any(|op| op == "SeekRowid")
                && !ops.iter().any(|op| op == "SeekGE")
                && ops.iter().filter(|op| *op == "Rewind").count() == 1,
            "the inner join must scan child once and seek parent by rowid: {ops:?}"
        );
        // Once before the loop into child_p's TEXT keys, indexing the numeric
        // ones by number in an ephemeral map (bd-673gw, bd-k8ebx), then per
        // probe for the number, for its entries in the map, and to position
        // child_p on each of them.
        for sql in [left, star] {
            let ops = opcodes(&f, sql).await;
            assert!(
                ops.iter().filter(|op| *op == "SeekGE").count() == 4
                    && ops.iter().filter(|op| *op == "OpenAutoindex").count() == 1
                    && ops.iter().filter(|op| *op == "Rewind").count() == 1,
                "`{sql}` must seek child_p for the number and the map for its TEXT keys: {ops:?}"
            );
        }
    });
}

/// bd-inset: `x IN (SELECT y ...)` with many y values, and `(x, id) IN
/// (SELECT y, z ...)`, are answered from a set after the first row. It must
/// find what comparing them one by one finds, under every pair of types and
/// collations, with and without a NULL.
#[test]
fn long_in_subqueries_find_what_a_comparison_finds() {
    asupersync::test_utils::run_test(|| async {
        let f = Connection::open(":memory:").await.unwrap();
        let r = rusqlite::Connection::open_in_memory().unwrap();
        let mut sql = setup();
        // Integers beyond 2^53 are bd-inrea's.
        sql.push("DELETE FROM p WHERE id > 16".to_owned());
        sql.push("DELETE FROM c WHERE id > 116".to_owned());
        for (table, first) in [("p", 20), ("c", 120)] {
            for (i, value) in [
                "'ABC'", "'abc '", "10", "'10'", "'x'", "0", "-0.0", "3.5", "''", "x''",
            ]
            .iter()
            .enumerate()
            {
                let values = [*value; 6].join(", ");
                sql.push(format!(
                    "INSERT INTO {table} VALUES ({}, {values})",
                    first + i
                ));
            }
        }
        for statement in &sql {
            f.execute(statement).await.unwrap();
            r.execute(statement, []).unwrap();
        }
        let mut queries = Vec::new();
        for (x, _) in COLUMNS {
            for (y, _) in COLUMNS {
                for collate in ["", " COLLATE NOCASE", " COLLATE RTRIM"] {
                    for rows in ["", " WHERE y IS NOT NULL"] {
                        let set = format!(
                            "(SELECT y{collate} FROM (SELECT {y} AS y FROM c LIMIT 99){rows})"
                        );
                        queries.extend([
                            format!(
                                "SELECT s.id FROM (SELECT id, {x} AS x FROM p LIMIT 99) s \
                                 JOIN c ON c.id = s.id + 100 WHERE s.x IN {set}"
                            ),
                            format!(
                                "SELECT s.id, s.x NOT IN {set} \
                                 FROM (SELECT id, {x} AS x FROM p LIMIT 99) s \
                                 LEFT JOIN c ON c.id = s.id"
                            ),
                            format!("SELECT {x}, count(*) FROM p GROUP BY {x} HAVING {x} IN {set}"),
                        ]);
                        let rows = format!(
                            "(SELECT y{collate}, k FROM (SELECT {y} AS y, id - 100 AS k \
                             FROM c LIMIT 99){rows})"
                        );
                        queries.extend([
                            format!("SELECT id FROM p WHERE ({x}, id) IN {rows}"),
                            format!("SELECT id FROM p WHERE id > 2 AND ({x}, id) NOT IN {rows}"),
                            format!(
                                "SELECT s.id, (s.x, s.id) IN {rows} \
                                 FROM (SELECT id, {x} AS x FROM p LIMIT 99) s \
                                 LEFT JOIN c ON c.id = s.id"
                            ),
                            format!(
                                "SELECT {x}, min(id) FROM p GROUP BY {x} \
                                 HAVING ({x}, min(id)) IN {rows}"
                            ),
                        ]);
                    }
                }
            }
        }
        // A subquery that depends on the row makes a new list for each.
        queries.push(
            "SELECT s.id, s.x IN (SELECT x FROM c WHERE c.id <> s.id + 100) \
             FROM (SELECT id, x FROM p LIMIT 99) s LEFT JOIN c ON c.id = s.id"
                .to_owned(),
        );
        // A NULL on either side leaves the answer open unless another field
        // differs, and a match beside it settles it.
        for row in ["1, NULL", "NULL, 1", "1, 1", "1, 2", "2, 1", "NULL, NULL"] {
            for keep in ["", "WHERE a IS NOT NULL AND b IS NOT NULL"] {
                queries.push(format!(
                    "SELECT id, ({row}) IN (SELECT a, b FROM (SELECT 1 AS a, 1 AS b UNION ALL \
                     SELECT 1, NULL UNION ALL SELECT NULL, 3 UNION ALL SELECT 4, 4) {keep}) \
                     FROM p WHERE id < 5"
                ));
            }
        }
        assert_no_mismatch(&sorted_mismatches(&f, &r, &queries).await);
    });
}
