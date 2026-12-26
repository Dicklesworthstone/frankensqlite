#![recursion_limit = "512"]

//! bd-7s1zz: an unqualified USING/NATURAL column inside a correlated subquery
//! in the join's WHERE names the join's coalesced column, as in the outer
//! query. In a self-join both sides contribute a column with that name, so
//! the outer-reference lookup found it ambiguous and left it unsubstituted,
//! and the nested statement failed with "no such column". Pinned
//! differentially against rusqlite.
//!
//! bd-fjcol: the column a FULL JOIN's USING merges is the coalesce() of both
//! sides everywhere: as the key of a later join, which read one side's slot
//! and lost the other side's rows, and with the first side's collation and
//! affinity in comparisons, views, CTEs, compound SELECTs and subqueries.

use fsqlite_core::connection::Connection;
use fsqlite_types::value::SqliteValue;

fn tag_f(v: &SqliteValue) -> String {
    match v {
        SqliteValue::Null => "NULL".to_owned(),
        SqliteValue::Integer(n) => n.to_string(),
        SqliteValue::Float(f) => format!("{f:?}"),
        SqliteValue::Text(s) => format!("'{s}'"),
        SqliteValue::Blob(b) => format!("blob{}", b.len()),
    }
}

fn tag_r(v: &rusqlite::types::Value) -> String {
    match v {
        rusqlite::types::Value::Null => "NULL".to_owned(),
        rusqlite::types::Value::Integer(n) => n.to_string(),
        rusqlite::types::Value::Real(f) => format!("{f:?}"),
        rusqlite::types::Value::Text(s) => format!("'{s}'"),
        rusqlite::types::Value::Blob(b) => format!("blob{}", b.len()),
    }
}

async fn assert_agree(fconn: &Connection, rconn: &rusqlite::Connection, sql: &str) {
    let frows = fconn
        .query(sql)
        .await
        .unwrap_or_else(|e| panic!("franken `{sql}`: {e:?}"));
    let ff: Vec<Vec<String>> = frows
        .iter()
        .map(|row| row.values().iter().map(tag_f).collect())
        .collect();

    let mut stmt = rconn.prepare(sql).expect("rusqlite prepare");
    let ncol = stmt.column_count();
    let rr: Vec<Vec<String>> = stmt
        .query_map([], |row| {
            Ok((0..ncol)
                .map(|i| tag_r(&row.get::<_, rusqlite::types::Value>(i).unwrap()))
                .collect())
        })
        .expect("rusqlite query")
        .map(|r| r.unwrap())
        .collect();

    assert_eq!(ff, rr, "bd-7s1zz mismatch on `{sql}`");
}

#[test]
fn unqualified_using_column_resolves_inside_correlated_subqueries() {
    asupersync::test_utils::run_test(|| async {
        let f = Connection::open(":memory:").await.unwrap();
        let r = rusqlite::Connection::open_in_memory().unwrap();
        for ddl in [
            "CREATE TABLE a(z INTEGER, x TEXT)",
            "INSERT INTO a VALUES (1,'a1'),(2,'a2'),(NULL,'an'),(4,'a4')",
            "CREATE TABLE b(z INTEGER, y TEXT)",
            "INSERT INTO b VALUES (1,'b1'),(3,'b3'),(NULL,'bn'),(4,'b4')",
            "CREATE TABLE k(i INTEGER, t TEXT, z INTEGER)",
            "INSERT INTO k VALUES (1,'a1',10),(3,'30',30),(4,'40',40),(NULL,'50',50)",
        ] {
            f.execute(ddl).await.unwrap();
            r.execute(ddl, []).unwrap();
        }
        for sql in [
            // Self-joins: both sides contribute `z`.
            "SELECT a.x, p.x FROM a JOIN a AS p USING (z) WHERE EXISTS (SELECT 1 FROM k WHERE k.i = z) ORDER BY 1, 2",
            "SELECT a.x, p.x FROM a LEFT JOIN a AS p USING (z) WHERE NOT EXISTS (SELECT 1 FROM k WHERE k.i = z) ORDER BY 1, 2",
            "SELECT a.x, p.x FROM a FULL JOIN a AS p USING (z) WHERE EXISTS (SELECT 1 FROM k WHERE k.i = z) ORDER BY 1, 2",
            "SELECT a.x, p.x FROM a JOIN a AS p USING (z) WHERE EXISTS (SELECT 1 FROM k WHERE k.i = z OR k.t = p.x) ORDER BY 1, 2",
            "SELECT q.x, p.x FROM a AS q JOIN a AS p USING (z) WHERE EXISTS (SELECT 1 FROM k WHERE k.i = z) ORDER BY 1, 2",
            "SELECT a.x FROM a NATURAL JOIN a AS p WHERE EXISTS (SELECT 1 FROM k WHERE k.i = z) ORDER BY 1",
            "SELECT a.x, p.x FROM a JOIN a AS p USING (z) WHERE (SELECT k.t FROM k WHERE k.i = z) IS NOT NULL ORDER BY 1, 2",
            "SELECT a.x, p.x FROM a JOIN a AS p USING (z) WHERE z IN (SELECT i FROM k WHERE k.i = z) ORDER BY 1, 2",
            // The subquery's own `z` still shadows the join's column.
            "SELECT a.x, p.x FROM a JOIN a AS p USING (z) WHERE EXISTS (SELECT 1 FROM k WHERE z = 40) ORDER BY 1, 2",
            // Distinct tables, including outer joins that coalesce NULLs.
            "SELECT x, y FROM a JOIN b USING (z) WHERE EXISTS (SELECT 1 FROM k WHERE k.i = z) ORDER BY 1, 2",
            "SELECT x, y FROM a RIGHT JOIN b USING (z) WHERE EXISTS (SELECT 1 FROM k WHERE k.i = z) ORDER BY 1, 2",
            "SELECT x, y FROM a FULL JOIN b USING (z) WHERE NOT EXISTS (SELECT 1 FROM k WHERE k.i = z) ORDER BY 1, 2",
        ] {
            assert_agree(&f, &r, sql).await;
        }
    });
}

const MERGED_SETUP: &[&str] = &[
    "CREATE TABLE a (k TEXT COLLATE NOCASE, x)",
    "CREATE TABLE b (k TEXT COLLATE NOCASE, y)",
    "CREATE TABLE p (k TEXT, y)",
    "CREATE TABLE i (k INTEGER, x)",
    "CREATE TABLE i2 (k INTEGER, z)",
    "CREATE TABLE t (k TEXT, y)",
    "CREATE TABLE r (k REAL, z)",
    "CREATE TABLE n (k, w)",
    "CREATE TABLE l (k INTEGER, x)",
    "CREATE TABLE m (k INTEGER, y)",
    "CREATE TABLE c (c INTEGER, z)",
    "CREATE TABLE d (c INTEGER PRIMARY KEY, z)",
    "CREATE TABLE e (c TEXT, z)",
    "CREATE TABLE g (k INTEGER, w)",
    "INSERT INTO a VALUES ('Ab', 1), ('Cd', 2)",
    "INSERT INTO b VALUES ('ab', 10), ('ef', 20)",
    "INSERT INTO p VALUES ('ab', 10), ('Ab', 15), ('ef', 20)",
    "INSERT INTO i VALUES (1, 1), (2, 2)",
    "INSERT INTO i2 VALUES (1, 100), (3, 300)",
    "INSERT INTO t VALUES ('1', 10), ('3', 30)",
    "INSERT INTO r VALUES (1, 100), (4, 400)",
    "INSERT INTO n VALUES (1, 'int'), ('3', 'text'), ('7', 'seven')",
    "INSERT INTO l VALUES (1, 'l1'), (2, 'l2')",
    "INSERT INTO m VALUES (1, 'm1'), (3, 'm3')",
    "INSERT INTO c VALUES (1, 'c1'), (2, 'c2'), (3, 'c3')",
    "INSERT INTO d VALUES (1, 'd1'), (2, 'd2'), (3, 'd3')",
    "INSERT INTO e VALUES ('1', 'e1'), ('2', 'e2'), ('3', 'e3')",
    "INSERT INTO g VALUES (1, 'g1'), (3, 'g3'), (4, 'g4')",
    "CREATE VIEW va AS SELECT k, x, y FROM a FULL JOIN b USING (k)",
    "CREATE VIEW vi AS SELECT k, x, y FROM i FULL JOIN t USING (k)",
    "CREATE VIEW vt AS SELECT k, x, y FROM t FULL JOIN i USING (k)",
    "CREATE VIEW vn AS SELECT k, w, y FROM n FULL JOIN t USING (k)",
    "CREATE VIEW vr AS SELECT k FROM r FULL JOIN i USING (k)",
    "CREATE VIEW vrs AS SELECT * FROM r FULL JOIN i USING (k)",
    "CREATE VIEW vrr AS SELECT k FROM vr",
    "CREATE VIEW vru AS SELECT k FROM r FULL JOIN i USING (k) UNION ALL SELECT 7",
    "CREATE VIEW v5i AS SELECT CAST(5 AS INT) AS v UNION ALL SELECT k FROM i FULL JOIN i2 USING (k)",
    "CREATE VIEW vi5 AS SELECT k AS v FROM i FULL JOIN i2 USING (k) UNION ALL SELECT CAST(5 AS INT)",
    "CREATE TABLE t_i AS SELECT k FROM i FULL JOIN t USING (k)",
    "CREATE TABLE t_t AS SELECT * FROM t FULL JOIN i USING (k)",
    "CREATE TABLE t_a AS SELECT * FROM a FULL JOIN b USING (k)",
    "CREATE TABLE t_r AS SELECT k FROM r FULL JOIN i USING (k)",
    "CREATE TABLE t_5 AS SELECT CAST(5 AS INT) AS v UNION ALL SELECT k FROM i FULL JOIN i2 USING (k)",
    "CREATE VIEW vn1 AS SELECT k FROM t FULL JOIN (i FULL JOIN i2 USING (k)) USING (k)",
    "CREATE TABLE t_n AS SELECT k FROM c JOIN (r FULL JOIN i USING (k)) ON c.c = 1",
    "CREATE TABLE t_n2 AS SELECT * FROM t JOIN (i JOIN i2 USING (k)) ON 1",
];

const LATER_JOINS: &[&str] = &[
    "SELECT k, x, y, z FROM l FULL JOIN m USING (k) JOIN c ON c = k ORDER BY 1",
    "SELECT k, x, y, z FROM l FULL JOIN m USING (k) JOIN c ON k = c ORDER BY 1",
    "SELECT k, x, y, z FROM l FULL JOIN m USING (k) JOIN c ON c.c = k ORDER BY 1",
    "SELECT k, x, y, z FROM l FULL JOIN m USING (k) JOIN d ON d.c = k ORDER BY 1",
    "SELECT k, x, y, z FROM l FULL JOIN m USING (k) JOIN e ON e.c = k ORDER BY 1",
    "SELECT k, x, y, z FROM l FULL JOIN m USING (k) LEFT JOIN c ON c.c = k ORDER BY 1",
    "SELECT k, x, y, z FROM l FULL JOIN m USING (k) FULL JOIN c ON c.c = k ORDER BY 1, z",
    "SELECT k, x, y, z FROM l FULL JOIN m USING (k) RIGHT JOIN c ON c.c = k ORDER BY 1, z",
    "SELECT k, x, y, z FROM l FULL JOIN m USING (k), c WHERE c.c = k ORDER BY 1",
    "SELECT k, x, y, z FROM l RIGHT JOIN m USING (k) JOIN c ON c.c = k ORDER BY 1",
    "SELECT k, x, y, z FROM l RIGHT JOIN m USING (k) LEFT JOIN c ON c.c = k ORDER BY 1",
    "SELECT k, x, y, z FROM l RIGHT JOIN m USING (k), c WHERE c.c = k ORDER BY 1",
    "SELECT k, x, y, z FROM l FULL JOIN m USING (k) JOIN (SELECT * FROM c) AS s ON s.c = k ORDER BY 1",
    "SELECT j, z FROM (SELECT 1 AS j) FULL JOIN (SELECT 3 AS j) USING (j) JOIN c ON c.c = j ORDER BY 1",
    "SELECT j, z FROM (SELECT 1 AS j) FULL JOIN (SELECT 3 AS j) USING (j) JOIN e ON e.c = j ORDER BY 1",
    "SELECT j, z FROM (SELECT 1 AS j) FULL JOIN (SELECT 3 AS j) USING (j), e WHERE e.c = j ORDER BY 1",
    "SELECT j, z FROM (SELECT 1 AS j) RIGHT JOIN (SELECT 3 AS j) USING (j) JOIN e ON e.c = j ORDER BY 1",
    "SELECT k, x, y, z FROM l FULL JOIN m USING (k) JOIN c ON c.c = k AND z <> 'c1' ORDER BY 1",
    "SELECT k, x, y, z FROM l FULL JOIN m USING (k) JOIN c ON k = c.c AND k = c.c ORDER BY 1",
    "SELECT k, x, y, z FROM l FULL JOIN m USING (k) JOIN c ON c.c = k + 0 ORDER BY 1",
    "SELECT k, x, y, z FROM l FULL JOIN m USING (k) JOIN c ON c.c = k WHERE z <> 'c1' LIMIT 1",
    "SELECT k, x, y, z FROM l FULL JOIN m USING (k) JOIN c WHERE c.c = k AND k > 1 ORDER BY 1",
    "SELECT k, x, y, z FROM l FULL JOIN m USING (k) JOIN c ON (c.c, 1) = (k, 1) ORDER BY 1",
    "SELECT k, x, y, z FROM l FULL JOIN m USING (k) JOIN c ON c.c IN (k) ORDER BY 1",
    "SELECT k, x, y, c.z, d.z FROM l FULL JOIN m USING (k) JOIN c ON c.c = k JOIN d ON d.c = k ORDER BY 1",
    "SELECT k, x, y, w, z FROM l FULL JOIN m USING (k) FULL JOIN g USING (k) JOIN c ON c.c = k ORDER BY 1",
    "SELECT k, x, y, z FROM l NATURAL FULL JOIN m JOIN c ON c.c = k ORDER BY 1",
    "SELECT k, x, y, w FROM l FULL JOIN m USING (k) JOIN g USING (k) ORDER BY 1",
    "SELECT count(*), sum(k) FROM l FULL JOIN m USING (k) JOIN c ON c.c = k",
    "SELECT z, count(*) FROM l FULL JOIN m USING (k) JOIN c ON c.c = k GROUP BY z ORDER BY 1",
    "SELECT k, x, y, z FROM c JOIN l ON 1 FULL JOIN m USING (k) WHERE c.c = k ORDER BY 1",
    "SELECT k, x, y, z FROM c JOIN (l FULL JOIN m USING (k)) ON c.c = k ORDER BY 1",
    "SELECT k, x, y, z FROM c LEFT JOIN (l FULL JOIN m USING (k)) ON c.c = k ORDER BY 1, z",
    // One side named: only that side's rows find a partner.
    "SELECT l.k, x, y, w FROM l FULL JOIN m USING (k) JOIN g ON g.k = m.k ORDER BY 4",
    "SELECT x, y, w FROM l FULL JOIN m USING (k) JOIN g ON g.k = l.k ORDER BY 1",
    // No RIGHT or FULL JOIN: the merged column is the left table's.
    "SELECT k, x, z, y FROM l JOIN c ON c.c = k LEFT JOIN m USING (k) ORDER BY 1",
    "SELECT k, x, z, y FROM l JOIN c ON c.c = k JOIN m USING (k) ORDER BY 1",
    "WITH q AS (SELECT * FROM l FULL JOIN m USING (k)) SELECT q.*, w FROM q JOIN g ON g.k = q.k ORDER BY 1",
    // The first side's collation and affinity decide the join's comparison.
    "SELECT k, x, y, v FROM a FULL JOIN b USING (k) JOIN (SELECT k AS s, y AS v FROM p) ON k = s ORDER BY 1, 4",
    "SELECT k, x, y, v FROM a FULL JOIN b USING (k) JOIN (SELECT k AS s, y AS v FROM p) ON s = k ORDER BY 1, 4",
    "SELECT j, t.k FROM (SELECT 0 AS o) JOIN ((SELECT 1 AS j) FULL JOIN (SELECT 3 AS j) USING (j)) JOIN t ON t.k = j ORDER BY 1, 2",
    "SELECT q, t.k FROM (SELECT 0 AS o) JOIN ((SELECT k AS q FROM n) FULL JOIN (SELECT k AS q FROM i) USING (q)) JOIN t ON t.k = q ORDER BY 1, 2",
    "SELECT q, t.k FROM (SELECT k AS q FROM n) FULL JOIN (SELECT k AS q FROM i) USING (q) JOIN t ON t.k = q ORDER BY 1, 2",
];

const COMPARES_AS_ITS_FIRST_SIDE: &[&str] = &[
    "SELECT k, x, y FROM a FULL JOIN b USING (k) WHERE k = 'AB'",
    "SELECT k, x, y FROM a FULL JOIN b USING (k) WHERE k = 'CD'",
    "SELECT k, x, y FROM a FULL JOIN b USING (k) WHERE k = 'EF'",
    "SELECT k, x, y FROM a LEFT JOIN b USING (k) WHERE k = 'AB'",
    "SELECT k, x, y FROM a RIGHT JOIN b USING (k) WHERE k = 'AB'",
    "SELECT k, x, y FROM a NATURAL FULL JOIN b WHERE k = 'AB' AND x = 1",
    "SELECT k, x, y FROM a FULL JOIN b USING (k) ORDER BY k, x, y",
    "SELECT k, count(*) FROM a FULL JOIN b USING (k) GROUP BY k ORDER BY 2, 1",
    "SELECT k = 'AB', k IN ('AB'), k BETWEEN 'AB' AND 'AB', k LIKE 'ab', CASE k WHEN 'AB' THEN 1 ELSE 0 END, x FROM a FULL JOIN b USING (k) ORDER BY x, y",
    "SELECT k, x, y FROM a FULL JOIN p USING (k) WHERE k = 'AB' ORDER BY y",
    "SELECT DISTINCT k FROM a FULL JOIN p USING (k) ORDER BY 1",
    "SELECT min(k), max(k), count(DISTINCT k) FROM a FULL JOIN b USING (k)",
    "SELECT k FROM a FULL JOIN b USING (k) WHERE k IN (SELECT 'AB')",
    "SELECT k FROM (SELECT k FROM a FULL JOIN b USING (k)) WHERE k = 'AB'",
    "SELECT k, x, y FROM a FULL JOIN b USING (k) WHERE k IS NOT 'AB' ORDER BY k",
    "SELECT k, a.x, b.y, q.y FROM a FULL JOIN b USING (k) FULL JOIN p AS q USING (k) WHERE k = 'AB' ORDER BY 4",
    "SELECT k, x, b.y, p.y FROM a RIGHT JOIN b USING (k) FULL JOIN p USING (k) WHERE k = 'AB' ORDER BY 4",
    "SELECT k, x, b.y, p.y FROM (a FULL JOIN b USING (k)) LEFT JOIN p USING (k) WHERE k = 'AB' ORDER BY 4",
    "SELECT k, x, b.y, p.y FROM p LEFT JOIN (a FULL JOIN b USING (k)) USING (k) ORDER BY 1, 4",
    // Not the first side's: nothing equals 'AB'.
    "SELECT k, x, y FROM p FULL JOIN a USING (k) WHERE k = 'AB' ORDER BY y",
    "SELECT k, x, y FROM a RIGHT JOIN p USING (k) WHERE k = 'AB' ORDER BY y",
    "SELECT k, x, y FROM a FULL JOIN b USING (k) WHERE coalesce(k, '') = 'AB'",
    "SELECT k, x, y FROM a LEFT JOIN b USING (k) WHERE coalesce(a.k, b.k) = 'AB'",
    "SELECT k, x, b.y, p.y FROM p JOIN (a FULL JOIN b USING (k)) USING (k) WHERE k = 'AB' ORDER BY 4",
    // Compound SELECTs, windows, groups, rows, subqueries.
    "SELECT k FROM a FULL JOIN b USING (k) UNION SELECT 'AB' UNION SELECT 'EF' ORDER BY 1",
    "SELECT k FROM a FULL JOIN b USING (k) INTERSECT SELECT 'AB'",
    "SELECT 'AB' EXCEPT SELECT k FROM a FULL JOIN b USING (k)",
    "SELECT k FROM a FULL JOIN b USING (k) EXCEPT SELECT 'AB' ORDER BY 1",
    "SELECT k, row_number() OVER (PARTITION BY k = 'AB' ORDER BY k), rank() OVER (ORDER BY k) FROM a FULL JOIN b USING (k) ORDER BY 1",
    "SELECT k, count(*) FROM a FULL JOIN b USING (k) GROUP BY k HAVING k = 'AB' OR k = 'CD' ORDER BY 1",
    "SELECT max(k = 'AB'), sum(k = 'CD'), count(*) FILTER (WHERE k = 'EF') FROM a FULL JOIN b USING (k)",
    "SELECT k FROM a FULL JOIN b USING (k) WHERE (k, 1) = ('AB', 1)",
    "SELECT k FROM a FULL JOIN b USING (k) WHERE (k, 1) IN (SELECT 'AB', 1)",
    "SELECT k COLLATE BINARY = 'AB', k = 'AB' COLLATE BINARY, k || '' = 'AB', +k = 'AB', CAST(k AS TEXT) = 'AB' FROM a FULL JOIN b USING (k) ORDER BY k",
    "SELECT min(k, 'AB'), max('AB', k), nullif(k, 'AB'), nullif('AB', k), CASE 'AB' WHEN k THEN 'yes' ELSE 'no' END FROM a FULL JOIN b USING (k) ORDER BY k",
    "SELECT k, (SELECT count(*) FROM p WHERE k = b.k), (SELECT count(*) FROM (SELECT 'AB' AS s UNION ALL SELECT 'EF') WHERE s = k) FROM a FULL JOIN b USING (k) ORDER BY 1",
    "SELECT k, EXISTS (SELECT 1 FROM (SELECT 'AB' AS s) WHERE k = s), 'AB' IN (k), k IN ('AB', 'CD'), 'EF' BETWEEN k AND k FROM a FULL JOIN b USING (k) ORDER BY 1",
    // Views and CTEs.
    "SELECT k, x, y FROM va WHERE k = 'AB' OR k = 'EF' ORDER BY k",
    "SELECT DISTINCT k FROM (SELECT k FROM va UNION ALL SELECT 'AB' UNION ALL SELECT 'cD') ORDER BY 1",
    "SELECT k, count(*) FROM (SELECT k FROM va UNION ALL SELECT 'AB' UNION ALL SELECT 'cD') GROUP BY k ORDER BY 1",
    "SELECT k, x, y FROM vi WHERE k = '1' OR k = '3' ORDER BY y",
    "SELECT k, x, y FROM vt WHERE k = 1 OR k = 2 ORDER BY y",
    "SELECT k, w, y FROM vn WHERE k = 1 ORDER BY 1, 2",
    "SELECT k, w, y FROM vn WHERE k = '3' ORDER BY 1, 2",
    "SELECT p.k, va.k FROM p JOIN va ON va.k = p.k ORDER BY 1, 2",
    "SELECT p.k, va.k FROM p JOIN va ON p.k = va.k ORDER BY 1, 2",
    "SELECT vi.k, vn.k FROM vi JOIN vn ON vi.k = vn.k ORDER BY 1, 2",
    "SELECT vt.k, n.k FROM vt JOIN n ON vt.k = n.k ORDER BY 1, 2",
    "SELECT vn.k, t.k FROM vn JOIN t ON vn.k = t.k ORDER BY 1, 2",
    "WITH q AS MATERIALIZED (SELECT * FROM a FULL JOIN b USING (k)) SELECT * FROM q WHERE k = 'AB'",
    "WITH q AS MATERIALIZED (SELECT * FROM i FULL JOIN t USING (k)) SELECT * FROM q WHERE k = '1' OR k = '3' ORDER BY 3",
    "WITH q (s, x, y) AS (SELECT k, x, y FROM a NATURAL FULL JOIN (SELECT k, y FROM b)) SELECT s FROM q WHERE s = 'AB'",
    "SELECT * FROM (SELECT * FROM a FULL JOIN b USING (k)) WHERE k = 'AB'",
    "SELECT name, type FROM pragma_table_info('vi') ORDER BY cid",
    // Affinities.
    "SELECT k, typeof(k), x, y FROM i FULL JOIN t USING (k) WHERE k = '1'",
    "SELECT k, typeof(k), x, y FROM i FULL JOIN t USING (k) WHERE k = 3",
    "SELECT k, typeof(k), x, y FROM t FULL JOIN i USING (k) WHERE k = 2",
    "SELECT k, x, y, z FROM i FULL JOIN t USING (k) FULL JOIN r USING (k) WHERE k = '1' OR k = '4' ORDER BY z",
    "SELECT count(*) FROM i FULL JOIN t USING (k) WHERE k IN ('1', '3')",
    "SELECT count(*) FROM t FULL JOIN i USING (k) WHERE k IN (1, 2)",
    "SELECT count(*) FROM i FULL JOIN t USING (k) WHERE (k, 0) IN (SELECT '1', 0 UNION ALL SELECT '3', 0)",
    "SELECT count(*) FROM t FULL JOIN i USING (k) WHERE (k, 0) IN (SELECT 1, 0 UNION ALL SELECT 2, 0 UNION ALL SELECT 3, 0)",
    // The column a subquery compares: none of its own when it is computed.
    "SELECT j, (SELECT count(*) FROM t WHERE k = j) FROM (SELECT 1 AS j) AS s FULL JOIN (SELECT 3 AS j) AS u USING (j) ORDER BY 1",
    "SELECT j, (SELECT count(*) FROM t WHERE k = j) FROM (SELECT 1 AS j) AS s LEFT JOIN (SELECT 3 AS j) AS u USING (j) ORDER BY 1",
    "SELECT j, (SELECT count(*) FROM t WHERE k = j) FROM (SELECT 1 AS j) AS s JOIN (SELECT 1 AS j) AS u USING (j) ORDER BY 1",
    "SELECT q, (SELECT count(*) FROM t WHERE k = q) FROM (SELECT k AS q FROM n) FULL JOIN (SELECT k AS q FROM i) USING (q) ORDER BY 1",
    "SELECT q, (SELECT count(*) FROM i WHERE k = q) FROM (SELECT k AS q FROM t) FULL JOIN (SELECT k AS q FROM i) USING (q) ORDER BY 1",
    "SELECT q, (SELECT count(*) FROM t WHERE k = q) FROM (SELECT k AS q FROM i) FULL JOIN (SELECT k AS q FROM t) USING (q) ORDER BY 1",
];

const HOLDS_ANY_TYPE: &[&str] = &[
    "SELECT v, typeof(v) FROM (SELECT CAST(5 AS INT) AS v UNION ALL SELECT k FROM i FULL JOIN t USING (k)) WHERE v = '1'",
    "SELECT v, typeof(v) FROM (SELECT CAST(5 AS INT) AS v UNION ALL SELECT k FROM i FULL JOIN i2 USING (k)) WHERE v = '1'",
    "SELECT v, typeof(v) FROM (SELECT CAST(5 AS INT) AS v UNION ALL SELECT k FROM i LEFT JOIN i2 USING (k)) WHERE v = '1'",
    "SELECT v, typeof(v) FROM (SELECT k AS v FROM i FULL JOIN i2 USING (k) UNION ALL SELECT CAST(5 AS INT)) WHERE v = '1'",
    "SELECT v, typeof(v) FROM (SELECT CAST('a' AS TEXT) AS v UNION ALL SELECT k FROM t FULL JOIN i USING (k)) WHERE v = 3",
    "SELECT v, typeof(v) FROM (SELECT CAST('a' AS TEXT) AS v UNION ALL SELECT k FROM t LEFT JOIN i USING (k)) WHERE v = 3",
    "SELECT v, typeof(v) FROM (SELECT CAST(5 AS INT) AS v UNION ALL SELECT * FROM (SELECT k FROM i FULL JOIN i2 USING (k))) WHERE v = '1'",
    "SELECT v, w FROM (SELECT CAST(5 AS INT) AS v, 0 AS w, 0 AS u UNION ALL SELECT * FROM i FULL JOIN i2 USING (k)) WHERE v = '1'",
    "WITH q (v) AS MATERIALIZED (SELECT CAST(5 AS INT) UNION ALL SELECT k FROM i FULL JOIN i2 USING (k)) SELECT v FROM q WHERE v = '1'",
    "WITH q (v) AS MATERIALIZED (SELECT CAST(5 AS INT) UNION ALL SELECT k FROM i LEFT JOIN i2 USING (k)) SELECT v FROM q WHERE v = '1'",
    "SELECT v FROM v5i WHERE v = '1'",
    "SELECT v FROM vi5 WHERE v = '1'",
    "SELECT v FROM (SELECT NULL AS v UNION ALL SELECT k FROM i FULL JOIN i2 USING (k)) WHERE v = '1'",
    "SELECT v FROM (SELECT NULL AS v UNION ALL SELECT k FROM t FULL JOIN i USING (k)) WHERE v = 3",
    "SELECT v FROM (SELECT 'x' AS v UNION ALL SELECT k FROM i FULL JOIN i2 USING (k)) WHERE v = '1'",
    "SELECT v FROM (SELECT k AS v FROM i FULL JOIN i2 USING (k) UNION ALL SELECT 'x') WHERE v = '1'",
    "SELECT v FROM (SELECT CAST(5 AS INT) AS v UNION ALL SELECT k FROM n AS o LEFT JOIN (i FULL JOIN i2 USING (k)) USING (k)) WHERE v = '1'",
    "SELECT v FROM (SELECT CAST(5 AS INT) AS v UNION ALL SELECT k FROM (i FULL JOIN i2 USING (k)) JOIN (SELECT 0 AS o)) WHERE v = '1'",
    "SELECT name, sql FROM sqlite_master WHERE name GLOB 't_*' ORDER BY 1",
    "SELECT k, typeof(k) FROM t_i ORDER BY 1",
    "SELECT k, typeof(k) FROM t_t ORDER BY 1",
    "SELECT k, typeof(k) FROM t_r ORDER BY 1",
    // A REAL first side: a plain SELECT hands on the other side's integers, a
    // compound one reads them as floats.
    "SELECT k, typeof(k) FROM r FULL JOIN i USING (k) ORDER BY 1",
    "SELECT k, typeof(k) FROM (SELECT k FROM r FULL JOIN i USING (k)) ORDER BY 1",
    "SELECT k, typeof(k) FROM (SELECT k FROM r FULL JOIN i USING (k) UNION ALL SELECT 7) ORDER BY 1",
    "SELECT k, typeof(k) FROM (SELECT k FROM i FULL JOIN r USING (k) UNION ALL SELECT 7) ORDER BY 1",
    "SELECT k, typeof(k) FROM vr ORDER BY 1",
    "SELECT k, typeof(k) FROM vrs ORDER BY 1",
    "SELECT k, typeof(k) FROM vrr ORDER BY 1",
    "SELECT k, typeof(k) FROM vru ORDER BY 1",
    "WITH q AS (SELECT k FROM r FULL JOIN i USING (k)) SELECT k, typeof(k) FROM q ORDER BY 1",
    "SELECT q.k, typeof(q.k), i.x FROM vr AS q JOIN i ON i.k = q.k ORDER BY 1",
    "SELECT k, typeof(k), count(*) FROM vr GROUP BY k ORDER BY 1",
    "SELECT typeof(max(k)), typeof(min(k)), typeof(sum(k)) FROM vr WHERE k < 3",
    "SELECT (SELECT typeof(k) FROM vr WHERE k = 2), (SELECT k FROM vr WHERE k = 2)",
    "SELECT x FROM i WHERE EXISTS (SELECT 1 FROM vr WHERE vr.k = i.k AND typeof(vr.k) = 'integer') ORDER BY 1",
];

/// Stock makes a join in parentheses behind another source a subquery of its
/// own. Around it, its merged column is an ordinary one, whose type and
/// collation must not be taken for those of a column with the same name there.
const NESTED: &[&str] = &[
    "SELECT k FROM (SELECT k FROM p FULL JOIN (a FULL JOIN t USING (k)) USING (k)) WHERE k = 'AB' ORDER BY 1",
    "SELECT k FROM (SELECT k FROM a FULL JOIN (p FULL JOIN t USING (k)) USING (k)) WHERE k = 'AB' ORDER BY 1",
    "SELECT k FROM (SELECT k FROM p LEFT JOIN (a FULL JOIN b USING (k)) USING (k)) WHERE k = 'AB' ORDER BY 1",
    "SELECT k FROM (SELECT k FROM p RIGHT JOIN (a FULL JOIN b USING (k)) USING (k)) WHERE k = 'AB' ORDER BY 1",
    "SELECT k FROM (SELECT k FROM p JOIN (a JOIN b USING (k)) USING (k)) WHERE k = 'AB' ORDER BY 1",
    "SELECT k FROM (SELECT k FROM c JOIN (p RIGHT JOIN a USING (k)) ON 1) WHERE k = 'AB' ORDER BY 1",
    "SELECT k FROM (SELECT k FROM c JOIN (a RIGHT JOIN p USING (k)) ON 1) WHERE k = 'AB' ORDER BY 1",
    "SELECT k FROM (SELECT k FROM t FULL JOIN (i FULL JOIN i2 USING (k)) USING (k)) WHERE k = '02' ORDER BY 1",
    "SELECT k FROM (SELECT k FROM t FULL JOIN (i FULL JOIN i2 USING (k)) USING (k)) WHERE k = 1 ORDER BY 1",
    "SELECT k FROM (SELECT k FROM i JOIN (t JOIN t AS t2 USING (k)) USING (k)) WHERE k = '01' ORDER BY 1",
    "SELECT k FROM (SELECT k FROM (i JOIN (t JOIN t AS t2 USING (k)) USING (k))) WHERE k = '01' ORDER BY 1",
    "SELECT * FROM (SELECT * FROM t JOIN (i JOIN i2 USING (k)) ON 1) WHERE k = 1 ORDER BY 1, 2",
    "SELECT * FROM (SELECT * FROM p JOIN (a JOIN b USING (k)) ON 1) WHERE k = 'AB' ORDER BY 1, 2",
    "SELECT k FROM vn1 WHERE k = 1",
    "SELECT k FROM vn1 WHERE k = '02'",
    // As an arm of a compound SELECT it has its affinity's type, not any.
    "SELECT v, typeof(v) FROM (SELECT CAST(5 AS INT) AS v UNION ALL SELECT k FROM c JOIN (i FULL JOIN i2 USING (k)) ON 1) WHERE v = '1'",
    "SELECT v, typeof(v) FROM (SELECT CAST(5 AS INT) AS v UNION ALL SELECT k FROM c LEFT JOIN (i FULL JOIN i2 USING (k)) ON c.c = i.k) WHERE v = '1'",
    "SELECT v, typeof(v) FROM (SELECT k AS v FROM c JOIN (i FULL JOIN i2 USING (k)) ON 1 UNION ALL SELECT CAST(5 AS INT)) WHERE v = '1'",
    "SELECT v, typeof(v) FROM (SELECT CAST('a' AS TEXT) AS v UNION ALL SELECT k FROM c JOIN (t FULL JOIN p USING (k)) ON 1) WHERE v = 3",
    "SELECT v, typeof(v) FROM (SELECT CAST('a' AS TEXT) AS v UNION ALL SELECT k FROM c JOIN (t FULL JOIN i USING (k)) ON 1) WHERE v = 3",
    "SELECT v, typeof(v) FROM (SELECT CAST(5 AS INT) AS v UNION ALL SELECT k FROM i FULL JOIN (i2 FULL JOIN i AS i3 USING (k)) USING (k)) WHERE v = '1'",
    "SELECT v, typeof(v) FROM (SELECT CAST(5 AS INT) AS v UNION ALL SELECT k FROM i LEFT JOIN (i2 FULL JOIN i AS i3 USING (k)) USING (k)) WHERE v = '1'",
    // A REAL first side reads the other side's integers as floats.
    "SELECT k, typeof(k) FROM (SELECT k FROM c JOIN (r FULL JOIN i USING (k)) ON c.c = 1) ORDER BY 1",
    "SELECT k, typeof(k) FROM c JOIN (r FULL JOIN i USING (k)) ON c.c = 1 ORDER BY 1",
    "SELECT *, typeof(k) FROM c JOIN (r FULL JOIN i USING (k)) ON c.c = 1 ORDER BY k",
    "SELECT k, typeof(k) FROM c JOIN (i FULL JOIN r USING (k)) ON c.c = 1 ORDER BY 1",
    "SELECT i.k, typeof(i.k), r.k, typeof(r.k) FROM c JOIN (r FULL JOIN i USING (k)) ON c.c = 1 ORDER BY 1, 3",
    "SELECT c.c, k, typeof(k) FROM c JOIN (r FULL JOIN i USING (k)) ON c.c = k ORDER BY 1",
    "SELECT k, typeof(k), count(*) FROM c JOIN (r FULL JOIN i USING (k)) ON 1 GROUP BY k ORDER BY 1",
    "SELECT k, typeof(k) FROM i2 FULL JOIN (r FULL JOIN i USING (k)) USING (k) ORDER BY 1",
    "SELECT k, typeof(k) FROM r FULL JOIN (i2 FULL JOIN i USING (k)) USING (k) ORDER BY 1",
    "SELECT k, typeof(k) FROM c JOIN (r NATURAL FULL JOIN i) ON c.c = 1 ORDER BY 1",
    "SELECT k, typeof(k) FROM t_n ORDER BY 1",
    "SELECT sql FROM sqlite_master WHERE name IN ('t_n', 't_n2') ORDER BY name",
];

/// The merged column of `t` and `i` has `t`'s TEXT affinity and holds `i`'s
/// number 2. That affinity turns a number into a text only beside a text: as
/// texts 2 and 2.0 would differ, and 2 would come after 10.
const TWO_NUMBERS: &[&str] = &[
    "SELECT k, x, y FROM t FULL JOIN i USING (k) WHERE k = 2.0",
    "SELECT k, x, y FROM t FULL JOIN i USING (k) WHERE k < 10 ORDER BY k",
    "SELECT k, k = 2.0, 2.0 = k, k <> 2.0, k IS 2.0, k < 10, 10 > k, k >= 10, k BETWEEN 1 AND 10 FROM t FULL JOIN i USING (k) ORDER BY k",
    "SELECT k, CASE k WHEN 2.0 THEN 'two' ELSE 'other' END, CASE WHEN k < 10 THEN 'low' ELSE 'high' END, nullif(k, 2.0) FROM t FULL JOIN i USING (k) ORDER BY k",
    "SELECT k, (k, 1) = (2.0, 1), (k, 1) < (10, 0), (k, 1) BETWEEN (1, 0) AND (10, 0) FROM t FULL JOIN i USING (k) ORDER BY k",
    "SELECT k, count(*) FROM t FULL JOIN i USING (k) WHERE k > 1 GROUP BY k HAVING k < 10 ORDER BY k",
    "SELECT k FROM t FULL JOIN i USING (k) ORDER BY k < 10, k",
    "SELECT k, max(k) OVER (ORDER BY k) FROM t FULL JOIN i USING (k) WHERE k < 10 ORDER BY k",
    "SELECT sum(k < 10), count(*) FILTER (WHERE k = 2.0) FROM t FULL JOIN i USING (k)",
    "SELECT DISTINCT k < 10, k = 2.0 FROM t FULL JOIN i USING (k) ORDER BY 1, 2",
    "SELECT k, k < 10, k = 2.0 FROM vt ORDER BY k",
    "WITH q AS MATERIALIZED (SELECT k FROM t FULL JOIN i USING (k)) SELECT k, k < 10, k = 2.0 FROM q ORDER BY k",
    "SELECT k, k < x + 8, k < y, k = x * 1.0 FROM t FULL JOIN i USING (k) ORDER BY k",
    "SELECT k, k < 10, k = 2.0, r.z FROM t FULL JOIN i USING (k) FULL JOIN r USING (k) ORDER BY 1, 4",
    // As an outer row's value, and in a later join.
    "SELECT k, (SELECT k < 10), (SELECT k = 2.0 UNION ALL SELECT 7 LIMIT 1) FROM t FULL JOIN i USING (k) ORDER BY k",
    "SELECT k, (SELECT count(*) FROM c WHERE c.c * 1.0 = k), (SELECT count(*) FROM c WHERE c.c + 8 > k) FROM t FULL JOIN i USING (k) ORDER BY k",
    "SELECT k FROM t FULL JOIN i USING (k) WHERE EXISTS (SELECT 1 FROM c WHERE c.c * 1.0 = k) ORDER BY k",
    "SELECT k, (SELECT count(*) FROM c WHERE c.c * 1.0 = vt.k) FROM vt ORDER BY k",
    "SELECT k, c.z FROM t FULL JOIN i USING (k) JOIN c ON k = c.c * 1.0 ORDER BY 1, 2",
    "SELECT k, c.z FROM t FULL JOIN i USING (k) JOIN c ON k < c.c + 7 ORDER BY 1, 2",
    "SELECT k, c.z FROM t FULL JOIN i USING (k) JOIN c ON (k, 1) = (c.c * 1.0, 1) ORDER BY 1, 2",
    // Beside a text the number does become one.
    "SELECT k, k = '2', k = '2.0', k < '10', k BETWEEN '1' AND '10', CASE k WHEN '2' THEN 'two' WHEN '2.0' THEN 'point' ELSE 'other' END, (k, 1) = ('2', 1) FROM t FULL JOIN i USING (k) ORDER BY k",
    "SELECT k, c.z FROM t FULL JOIN i USING (k) JOIN c ON k = c.c || '' ORDER BY 1, 2",
    // So do the members of a set that is looked up: 2.0 is '2.0' there.
    "SELECT k, k IN (2.0, 5, 7), k IN (SELECT 2.0), k IN (SELECT 2.0 UNION ALL SELECT 5) FROM t FULL JOIN i USING (k) ORDER BY k",
];

const WRITES: &[&str] = &[
    "UPDATE p SET y = 0 FROM a FULL JOIN b USING (k) WHERE a.k = p.k AND b.k = 'AB'",
    "DELETE FROM p WHERE 'AB' IN (SELECT k FROM a FULL JOIN b USING (k) WHERE k = 'AB') AND y = 20",
    "UPDATE g SET w = (SELECT z FROM l FULL JOIN m USING (k) JOIN c ON c.c = k WHERE k = g.k)",
    "DELETE FROM d WHERE c IN (SELECT k FROM l FULL JOIN m USING (k) JOIN c ON c.c = k)",
];

async fn answer(fconn: &Connection, sql: &str) -> Vec<Vec<String>> {
    match fconn.query(sql).await {
        Ok(rows) => rows
            .iter()
            .map(|row| row.values().iter().map(tag_f).collect())
            .collect(),
        Err(error) => vec![vec![format!("error: {error}")]],
    }
}

fn stock_answer(rconn: &rusqlite::Connection, sql: &str) -> Vec<Vec<String>> {
    let mut stmt = rconn.prepare(sql).expect("rusqlite prepare");
    let ncol = stmt.column_count();
    stmt.query_map([], |row| {
        (0..ncol)
            .map(|i| row.get::<_, rusqlite::types::Value>(i).map(|v| tag_r(&v)))
            .collect()
    })
    .expect("rusqlite query")
    .collect::<Result<Vec<Vec<String>>, _>>()
    .expect("rusqlite rows")
}

/// Runs every statement in both engines and names all differences at once.
async fn assert_statements_agree(path: &str, statements: &[&str], writes: &[&str]) {
    let f = Connection::open(path).await.unwrap();
    let r = rusqlite::Connection::open_in_memory().unwrap();
    for sql in MERGED_SETUP {
        f.execute(sql)
            .await
            .unwrap_or_else(|e| panic!("franken `{sql}`: {e:?}"));
        r.execute_batch(sql).unwrap();
    }
    for sql in writes {
        f.execute(sql)
            .await
            .unwrap_or_else(|e| panic!("franken `{sql}`: {e:?}"));
        r.execute_batch(sql).unwrap();
    }
    let mut differences = Vec::new();
    for sql in statements {
        let (ours, stock) = (answer(&f, sql).await, stock_answer(&r, sql));
        if ours != stock {
            differences.push(format!("`{sql}`\n   ours: {ours:?}\n  stock: {stock:?}"));
        }
    }
    assert!(
        differences.is_empty(),
        "{} of {} statements differ on {path}:\n{}",
        differences.len(),
        statements.len(),
        differences.join("\n")
    );
    f.close().await.unwrap();
}

async fn assert_agree_in_memory_and_on_disk(statements: &[&str], writes: &[&str]) {
    assert_statements_agree(":memory:", statements, writes).await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("merged.db");
    assert_statements_agree(path.to_str().unwrap(), statements, writes).await;
}

#[test]
fn a_later_join_reads_both_sides_of_a_merged_column() {
    asupersync::test_utils::run_test(|| async {
        assert_agree_in_memory_and_on_disk(LATER_JOINS, &[]).await;
    });
}

#[test]
fn a_merged_column_compares_as_its_first_side() {
    asupersync::test_utils::run_test(|| async {
        assert_agree_in_memory_and_on_disk(COMPARES_AS_ITS_FIRST_SIDE, &[]).await;
    });
}

/// A difference to SQLite 3.54.1 on purpose. It looks a single value up in a
/// subquery, or in a list of three or more, without giving it the column's
/// affinity: a column's values have it already. This column's may have the
/// other side's, and so `k IN (1, 2, 3)` misses there the row that `k = 2`,
/// `k IN (1, 2)` and `(k, 0) IN (SELECT 2, 0)` find. Here every form finds what
/// the equalities do.
#[test]
fn an_in_of_any_length_finds_what_equalities_of_a_merged_column_find() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().unwrap();
        let on_disk = dir.path().join("merged.db");
        let r = rusqlite::Connection::open_in_memory().unwrap();
        for sql in MERGED_SETUP {
            r.execute_batch(sql).unwrap();
        }
        for path in [":memory:", on_disk.to_str().unwrap()] {
            let f = Connection::open(path).await.unwrap();
            for sql in MERGED_SETUP {
                f.execute(sql).await.unwrap();
            }
            for (join, equalities, rows, sets) in [
                (
                    "t FULL JOIN i",
                    "k = 1 OR k = 2 OR k = 3",
                    3,
                    [
                        "1, 2, 3",
                        "3, 2, 2, 1, 7",
                        "SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 3",
                    ],
                ),
                (
                    "i FULL JOIN t",
                    "k = '1' OR k = '3'",
                    2,
                    [
                        "'1', '3', '7'",
                        "'3', '1', '1', 'x'",
                        "SELECT '1' UNION ALL SELECT '3'",
                    ],
                ),
            ] {
                let select = format!("SELECT k, x, y FROM {join} USING (k)");
                let order = "ORDER BY x, y";
                let expected = stock_answer(&r, &format!("{select} WHERE {equalities} {order}"));
                assert_eq!(expected.len(), rows, "{join}");
                for set in sets {
                    let sql = format!("{select} WHERE k IN ({set}) {order}");
                    assert_eq!(answer(&f, &sql).await, expected, "{path}: {sql}");
                    let sql = format!("{select} WHERE k NOT IN ({set}) {order}");
                    let others =
                        stock_answer(&r, &format!("{select} WHERE NOT ({equalities}) {order}"));
                    assert_eq!(answer(&f, &sql).await, others, "{path}: {sql}");
                }
            }
            f.close().await.unwrap();
        }
    });
}

#[test]
fn a_merged_column_may_hold_a_value_of_any_type() {
    asupersync::test_utils::run_test(|| async {
        assert_agree_in_memory_and_on_disk(HOLDS_ANY_TYPE, &[]).await;
    });
}

#[test]
fn two_numbers_of_a_merged_column_compare_as_numbers() {
    asupersync::test_utils::run_test(|| async {
        assert_agree_in_memory_and_on_disk(TWO_NUMBERS, &[]).await;
    });
}

#[test]
fn a_join_in_parentheses_hands_on_ordinary_columns() {
    asupersync::test_utils::run_test(|| async {
        assert_agree_in_memory_and_on_disk(NESTED, &[]).await;
    });
}

#[test]
fn writes_read_a_merged_column_as_queries_do() {
    asupersync::test_utils::run_test(|| async {
        assert_agree_in_memory_and_on_disk(
            &[
                "SELECT * FROM p ORDER BY 1, 2",
                "SELECT * FROM g ORDER BY 1",
                "SELECT * FROM d ORDER BY 1",
            ],
            WRITES,
        )
        .await;
    });
}
