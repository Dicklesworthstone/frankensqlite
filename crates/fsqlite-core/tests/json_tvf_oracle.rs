#![recursion_limit = "512"]

//! Differential oracle: JSON1 table-valued functions (json_each / json_tree)
//! and deep-path scalars vs rusqlite (bundled SQLite 3.53). A probe sweep found
//! the standalone/literal forms stock-correct across 12 cases (asserted here).
//!
//! LATERAL form (bd-tfwym, FIXED): `FROM t, json_each(t.col)` — a TVF whose
//! argument references a sibling FROM table — is evaluated per-row of the
//! referenced table inside the join loop. The two lateral tests below assert the
//! stock cross-product result.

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

async fn fq(f: &Connection, sql: &str) -> Vec<Vec<String>> {
    match f.query_with_params(sql, &[]).await {
        Ok(rows) => rows
            .iter()
            .map(|r| r.values().iter().map(tag_f).collect())
            .collect(),
        Err(e) => vec![vec![format!("<ERR {e:?}>")]],
    }
}
fn rq(r: &rusqlite::Connection, sql: &str) -> Vec<Vec<String>> {
    let mut st = match r.prepare(sql) {
        Ok(st) => st,
        Err(e) => return vec![vec![format!("<ERR {e}>")]],
    };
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

async fn agree(setup: &[&str], sql: &str, msg: &str) {
    let f = Connection::open(":memory:").await.unwrap();
    let r = rusqlite::Connection::open_in_memory().unwrap();
    for s in setup {
        let _ = f.execute(s).await;
        let _ = r.execute_batch(s);
    }
    let fr = fq(&f, sql).await;
    let rr = rq(&r, sql);
    assert_eq!(
        fr, rr,
        "{msg}\n  sql   ={sql}\n  frank ={fr:?}\n  sqlite={rr:?}"
    );
}

#[test]
fn json_each_standalone() {
    asupersync::test_utils::run_test(|| async {
        agree(
            &[],
            "SELECT key, value, type FROM json_each('[10,20,30]') ORDER BY key",
            "json_each over array",
        )
        .await;
        agree(
            &[],
            "SELECT key, value FROM json_each('{\"a\":1,\"b\":2,\"c\":3}') ORDER BY key",
            "json_each over object",
        )
        .await;
        agree(
            &[],
            "SELECT value FROM json_each('{\"arr\":[7,8,9]}', '$.arr') ORDER BY value",
            "json_each with path",
        )
        .await;
        agree(
            &[],
            "SELECT value, type FROM json_each('[1,\"s\",null,true,2.5]') ORDER BY id",
            "json_each value types",
        )
        .await;
    });
}

#[test]
fn json_tree_walk() {
    asupersync::test_utils::run_test(|| async {
        agree(&[], "SELECT type, count(*) FROM json_tree('{\"a\":[1,2],\"b\":{\"c\":3}}') GROUP BY type ORDER BY type", "json_tree node types").await;
        agree(&[], "SELECT fullkey, value FROM json_tree('{\"a\":[1,2],\"b\":3}') WHERE type='integer' ORDER BY fullkey", "json_tree fullkey leaves").await;
    });
}

#[test]
fn deep_paths_and_types() {
    asupersync::test_utils::run_test(|| async {
        agree(
            &[],
            "SELECT json_extract('{\"x\":1,\"y\":2,\"z\":3}', '$.x', '$.z')",
            "json_extract multi-path -> array",
        )
        .await;
        agree(&[], "SELECT json_type('{\"a\":[1,2]}','$.a'), json_type('{\"a\":[1,2]}','$.a[0]'), json_type('{\"o\":{}}','$.o')", "json_type at paths").await;
        agree(
            &[],
            "SELECT json_array_length('{\"a\":{\"b\":[1,2,3,4]}}', '$.a.b')",
            "json_array_length at path",
        )
        .await;
        agree(
            &[],
            "SELECT json_extract('{\"a\":{\"b\":{\"c\":[0,{\"d\":42}]}}}', '$.a.b.c[1].d')",
            "deep json_extract path",
        )
        .await;
        agree(
            &[],
            "SELECT '{\"a\":{\"b\":[10,20]}}' -> '$.a' ->> '$.b[1]'",
            "chained ->/->>",
        )
        .await;
        agree(
            &[],
            "SELECT json_group_array(value) FROM json_each('[3,1,2]')",
            "json_group_array over json_each (integrates bd-json-group-aggregates-pdvx5)",
        )
        .await;
    });
}

// ── Lateral TVF: KNOWN GAP bd-tfwym. Un-ignore when the lateral join lands. ──

#[test]
fn lateral_json_each_join() {
    asupersync::test_utils::run_test(|| async {
        agree(
            &[
                "CREATE TABLE t(id INT, tags TEXT)",
                "INSERT INTO t VALUES (1,'[\"x\",\"y\"]'),(2,'[\"y\",\"z\"]')",
            ],
            "SELECT t.id, je.value FROM t, json_each(t.tags) je ORDER BY t.id, je.value",
            "lateral json_each over a column",
        )
        .await;
    });
}

#[test]
fn lateral_json_each_aggregate() {
    asupersync::test_utils::run_test(|| async {
        agree(
            &[
                "CREATE TABLE t(id INT, arr TEXT)",
                "INSERT INTO t VALUES (1,'[1,2,3]'),(2,'[9]')",
            ],
            "SELECT t.id, count(*) FROM t, json_each(t.arr) GROUP BY t.id ORDER BY t.id",
            "lateral json_each feeding a per-row count",
        )
        .await;
    });
}

/// Row 2 holds no JSON: json_each fails when it runs for that row.
const DOCS: &[&str] = &[
    "CREATE TABLE docs (id INTEGER PRIMARY KEY, body TEXT, n INT)",
    "INSERT INTO docs VALUES (1, '[1,[2,3],\"x\"]', 1), (2, 'not json', 0), (3, '{\"a\":[5],\"b\":5}', 1), (4, NULL, 1)",
    "CREATE TABLE tags (tid INTEGER PRIMARY KEY, doc INT, w TEXT)",
    "INSERT INTO tags VALUES (1, 1, 'x'), (2, 2, 'y'), (3, 3, 'z'), (4, 9, 'x')",
    "CREATE TABLE notes (id INTEGER PRIMARY KEY, txt TEXT)",
    "INSERT INTO notes VALUES (1, 'one'), (2, 'two'), (3, 'three')",
    "CREATE TABLE clean (id INTEGER PRIMARY KEY, body TEXT, n INT)",
    "INSERT INTO clean VALUES (1, '[1,2]', 1), (2, '[3]', 0), (3, '[]', 0)",
];

/// Statements SQLite answers because it tests what reads only the columns left
/// of the function before it runs the function.
const TESTED_BEFORE_THE_FUNCTION: &[&str] = &[
    // The condition alone, with a condition on the function's rows, and in ON.
    "SELECT d.id, j.value FROM docs AS d, json_each(d.body) AS j WHERE json_valid(d.body)",
    "SELECT d.id, j.value FROM docs AS d, json_each(d.body) AS j WHERE json_valid(d.body) AND j.value = 5",
    "SELECT d.id, j.value FROM docs AS d, json_each(d.body) AS j WHERE j.value = 5 AND json_valid(d.body)",
    "SELECT d.id, j.value FROM docs AS d JOIN json_each(d.body) AS j ON json_valid(d.body)",
    "SELECT d.id, j.value FROM docs AS d JOIN json_each(d.body) AS j ON j.type = 'array' AND d.n = 1",
    "SELECT d.id, j.value FROM docs AS d CROSS JOIN json_each(d.body) AS j WHERE d.id <> 2 AND j.key IS NOT 0",
    "SELECT d.id, j.fullkey FROM docs AS d, json_tree(d.body) AS j WHERE d.n AND j.atom IS NOT NULL",
    // A function that reads another function's rows.
    "SELECT d.id, b.value FROM docs AS d, json_each(d.body) AS a, json_each(a.value) AS b \
     WHERE json_valid(d.body) AND a.type = 'array'",
    "SELECT b.value FROM json_each('[1,[2,3],\"x\"]') AS a JOIN json_each(a.value) AS b ON a.type = 'array'",
    // A LEFT JOIN tests the WHERE, not its ON, before the function.
    "SELECT d.id, j.value FROM docs AS d LEFT JOIN json_each(d.body) AS j WHERE d.n = 1 AND j.value IS NOT 1",
    "SELECT d.id, j.value, t.w FROM docs AS d JOIN json_each(d.body) AS j LEFT JOIN tags AS t \
     ON t.doc = j.value WHERE d.n = 1 AND t.w IS NULL",
    // Subqueries: over the left columns, over the function's as well, without either.
    "SELECT d.id, j.value FROM docs AS d, json_each(d.body) AS j \
     WHERE EXISTS (SELECT 1 FROM tags AS t WHERE t.doc = d.id AND t.w <> 'y')",
    "SELECT d.id, j.value FROM docs AS d JOIN json_each(d.body) AS j \
     ON EXISTS (SELECT 1 FROM tags WHERE doc = d.id AND w <> 'y') AND j.key = 1",
    "SELECT d.id, j.value FROM docs AS d, json_each(d.body) AS j \
     WHERE d.id IN (SELECT doc FROM tags WHERE w <> 'y') AND j.value > 0",
    "SELECT d.id, j.key FROM docs AS d, json_each(d.body) AS j \
     WHERE d.n = 1 AND (SELECT count(*) FROM tags AS t WHERE t.doc = d.id AND t.tid > j.key) = 1",
    // Other sources, USING, a constant, a parenthesized join.
    "SELECT d.id, j.value, t.w FROM docs AS d JOIN tags AS t ON t.doc = d.id, json_each(d.body) AS j \
     WHERE t.w <> 'y' AND j.value IS NOT 1",
    "SELECT docs.id, j.value, txt FROM docs JOIN notes USING (id) JOIN json_each(docs.body) AS j ON n = 1",
    "SELECT docs.id, j.value FROM docs NATURAL JOIN notes, json_each(body) AS j WHERE txt <> 'two' AND j.key = 1",
    "SELECT d.id, j.value FROM docs AS d, json_each(d.body) AS j WHERE 0 AND j.value = 1",
    "SELECT x.id, j.value FROM notes AS x JOIN (docs AS d JOIN json_each(d.body) AS j ON d.n = 1) ON x.id = d.id",
    // Above the join: groups, windows, DISTINCT, a compound, a CTE.
    "SELECT d.id, count(*), max(j.key) FROM docs AS d, json_each(d.body) AS j \
     WHERE d.n = 1 AND j.value IS NOT NULL GROUP BY d.id",
    "SELECT d.id, j.key, row_number() OVER (ORDER BY d.id, j.key) FROM docs AS d, json_each(d.body) AS j \
     WHERE d.n = 1 AND j.type <> 'array'",
    "SELECT DISTINCT d.id FROM docs AS d, json_each(d.body) AS j WHERE d.n = 1 AND j.value IN (1, 5)",
    "SELECT j.value FROM docs AS d, json_each(d.body) AS j WHERE d.n = 1 AND j.key = 'b' UNION ALL SELECT 7",
    "WITH c AS (SELECT d.id, j.value FROM docs AS d, json_each(d.body) AS j WHERE d.n = 1 AND j.key = 1) \
     SELECT * FROM c",
    "SELECT id FROM docs WHERE id IN (SELECT d.id FROM docs AS d, json_each(d.body) AS j \
     WHERE json_valid(d.body) AND j.value = 5)",
    // The rows a LIMIT asks for come before the row that fails, be it in the function, in a
    // condition on the left columns, or in both.
    "SELECT d.id, j.value FROM docs AS d, json_each(d.body) AS j LIMIT 2",
    "SELECT d.id, j.value FROM docs AS d, json_each(d.body) AS j WHERE d.n >= 0 LIMIT 1 OFFSET 1",
    "SELECT d.id, j.value FROM docs AS d, json_each(d.body) AS j WHERE j.key > 0 LIMIT 2",
    "SELECT d.id, j.value FROM docs AS d, json_each(d.body) AS j WHERE json_type(d.body) = 'array' LIMIT 3",
    "SELECT d.id, j.value FROM docs AS d, json_each(d.body) AS j \
     WHERE json_type(d.body) = 'array' AND j.key > 0 LIMIT 2",
    "SELECT d.id, j.value FROM docs AS d JOIN json_each(d.body) AS j ON json_type(d.body) = 'array' LIMIT 1",
    "SELECT d.id, j.value FROM docs AS d LEFT JOIN json_each(d.body) AS j \
     WHERE json_type(d.body) = 'array' AND j.key > 0 LIMIT 1 OFFSET 1",
    "SELECT d.id, j.value FROM clean AS d, json_each(d.body) AS j \
     WHERE abs(CASE d.id WHEN 2 THEN -9223372036854775808 ELSE d.id END) > 0 LIMIT 2",
    "SELECT b.value FROM docs AS d, json_each(d.body) AS a, json_each(a.value) AS b LIMIT 3",
    "SELECT b.value FROM docs AS d, json_each(d.body) AS a, json_each(a.value) AS b \
     WHERE a.type = 'array' AND b.key = 1 LIMIT 1",
    "SELECT d.id, j.value, t.w FROM docs AS d, json_each(d.body) AS j JOIN tags AS t ON t.doc = d.id \
     WHERE json_type(d.body) = 'array' AND j.key = 1 LIMIT 1",
    "SELECT d.id, j.value FROM docs AS d, json_each(d.body) AS j WHERE json_type(d.body) = 'array' LIMIT 0",
    // A scalar subquery and EXISTS stop at their first row.
    "SELECT (SELECT j.value FROM docs AS d, json_each(d.body) AS j WHERE json_type(d.body) = 'array' AND j.key = 2)",
    "SELECT EXISTS (SELECT 1 FROM docs AS d, json_each(d.body) AS j WHERE json_type(d.body) = 'array')",
    "SELECT id FROM notes WHERE id = 1 AND EXISTS \
     (SELECT 1 FROM docs AS d, json_each(d.body) AS j WHERE j.value = notes.id)",
    // A RIGHT or FULL JOIN after the function: its WHERE has to wait, or `clean` row 1, refused
    // early, would leave its partner in `tags` unmatched and bring back a row of NULLs.
    "SELECT d.id, j.value, t.w FROM clean AS d JOIN json_each(d.body) AS j RIGHT JOIN tags AS t \
     ON t.doc = d.id WHERE d.n IS NOT 1",
    "SELECT d.id, j.value, t.w FROM clean AS d JOIN json_each(d.body) AS j FULL JOIN tags AS t \
     ON t.doc = d.id WHERE d.n IS NOT 1",
    "SELECT t.w, d.id, j.value FROM tags AS t RIGHT JOIN docs AS d ON t.doc = d.id \
     JOIN json_each(d.body) AS j WHERE d.n = 1 AND t.w IS NOT 'z'",
];

/// Statements in which nothing keeps row 2 from the function: both fail.
const REACHES_THE_BAD_ROW: &[&str] = &[
    "SELECT d.id, j.value FROM docs AS d, json_each(d.body) AS j",
    "SELECT d.id, j.value FROM docs AS d, json_each(d.body) AS j WHERE j.value = 5",
    "SELECT d.id, j.value FROM docs AS d, json_each(d.body) AS j WHERE d.n = 1 OR j.value = 5",
    "SELECT d.id, j.value FROM docs AS d LEFT JOIN json_each(d.body) AS j ON d.n = 1",
    "SELECT d.id, j.value FROM docs AS d, json_each(d.body) AS j LIMIT 4",
    "SELECT d.id, j.value FROM docs AS d, json_each(d.body) AS j WHERE json_type(d.body) = 'array' AND j.key > 0 LIMIT 3",
    "SELECT b.value FROM docs AS d, json_each(d.body) AS a, json_each(a.value) AS b LIMIT 4",
    // Notes 2 and 3 have no match in row 1.
    "SELECT id FROM notes WHERE EXISTS (SELECT 1 FROM docs AS d, json_each(d.body) AS j WHERE j.value = notes.id)",
    // An aggregate, a window and IN read every row whatever the LIMIT.
    "SELECT count(*) FROM docs AS d, json_each(d.body) AS j WHERE json_type(d.body) = 'array' LIMIT 1",
    "SELECT max(j.key) OVER () FROM docs AS d, json_each(d.body) AS j WHERE j.key = 1 LIMIT 1",
    "SELECT 7 IN (SELECT j.value FROM docs AS d, json_each(d.body) AS j WHERE json_type(d.body) = 'array')",
];

/// bd-tvfwh: the usual way to read a column in which not every value is JSON,
/// `WHERE json_valid(d.body) AND j.value = ?`, failed with "malformed JSON":
/// json_each ran for every row of `docs` before the WHERE was looked at.
#[test]
fn what_reads_only_the_left_side_is_tested_before_the_function_runs() {
    fn stock_rows(stock: &rusqlite::Connection, sql: &str) -> Option<Vec<Vec<String>>> {
        let mut statement = stock.prepare(sql).unwrap();
        let width = statement.column_count();
        statement
            .query_map([], |row| {
                Ok((0..width)
                    .map(|i| tag_r(&row.get_unwrap::<_, rusqlite::types::Value>(i)))
                    .collect())
            })
            .unwrap()
            .collect::<Result<_, _>>()
            .ok()
    }
    async fn rows(
        connection: &Connection,
        sql: &str,
        params: &[SqliteValue],
    ) -> Result<Vec<Vec<String>>, String> {
        let rows = if params.is_empty() {
            connection.query(sql).await
        } else {
            connection.query_with_params(sql, params).await
        };
        rows.map(|rows| {
            rows.iter()
                .map(|row| row.values().iter().map(tag_f).collect())
                .collect()
        })
        .map_err(|error| error.to_string())
    }

    asupersync::test_utils::run_test(|| async {
        let ours = Connection::open(":memory:").await.unwrap();
        let stock = rusqlite::Connection::open_in_memory().unwrap();
        for sql in DOCS {
            ours.execute(sql).await.unwrap();
            stock.execute_batch(sql).unwrap();
        }

        let mut differences = Vec::new();
        for sql in TESTED_BEFORE_THE_FUNCTION {
            let mut expected = stock_rows(&stock, sql).expect(sql);
            let mut answered = rows(&ours, sql, &[]).await;
            expected.sort();
            if let Ok(rows) = &mut answered {
                rows.sort();
            }
            if answered.as_ref() != Ok(&expected) {
                differences.push(format!("{sql}\n  ours  {answered:?}\n  stock {expected:?}"));
            }
        }
        for sql in REACHES_THE_BAD_ROW {
            assert_eq!(stock_rows(&stock, sql), None, "stock: {sql}");
            if let Ok(rows) = rows(&ours, sql, &[]).await {
                differences.push(format!("{sql}\n  ours  {rows:?}\n  stock fails"));
            }
        }
        assert!(differences.is_empty(), "{}", differences.join("\n"));

        // Bound values, and the join inside statements that write.
        let bound = "SELECT d.id, j.key FROM docs AS d, json_each(d.body) AS j \
                     WHERE d.n = ?1 AND j.value = ?2";
        let params = [SqliteValue::Integer(1), SqliteValue::Integer(5)];
        assert_eq!(
            rows(&ours, bound, &params).await,
            Ok(vec![vec!["3".to_owned(), "'b'".to_owned()]])
        );
        for sql in [
            "UPDATE docs SET n = n + 10 WHERE id IN (SELECT d.id FROM docs AS d, json_each(d.body) AS j \
             WHERE json_valid(d.body) AND j.value = 5)",
            "UPDATE docs SET n = j.key FROM json_each(docs.body) AS j \
             WHERE json_valid(docs.body) AND j.value = 'x'",
            "DELETE FROM docs WHERE id IN (SELECT d.id FROM docs AS d JOIN json_each(d.body) AS j \
             ON d.n = 2 AND j.value = 1)",
        ] {
            ours.execute(sql).await.expect(sql);
            stock.execute(sql, []).expect(sql);
            let table = "SELECT * FROM docs";
            assert_eq!(
                rows(&ours, table, &[]).await.ok(),
                stock_rows(&stock, table),
                "after {sql}"
            );
        }
    });
}
