//! bd-4gv8m — Oracle-parity e2e: json_each / json_tree TVFs vs rusqlite.
//!
//! `json_each(json[, path])` is a table-valued function that yields one row per
//! immediate child of a JSON array/object, exposing `key`, `value`, `type`,
//! etc.; `json_tree` walks the whole document recursively. These verify the
//! row shapes (array index keys, object field keys, value storage class, the
//! `type` label), the path argument, aggregation over the produced rows, and a
//! json_tree recursive walk. Compared against rusqlite (bundled SQLite ~3.46).
#![recursion_limit = "512"]

use fsqlite::Connection;
use fsqlite_types::SqliteValue;

fn render_frank(v: &SqliteValue) -> String {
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

async fn frank_rows(conn: &Connection, sql: &str) -> Result<Vec<Vec<String>>, String> {
    let rows = conn.query(sql).await.map_err(|e| e.to_string())?;
    Ok(rows
        .iter()
        .map(|row| row.values().iter().map(render_frank).collect())
        .collect())
}

fn sqlite_rows(conn: &rusqlite::Connection, sql: &str) -> Result<Vec<Vec<String>>, String> {
    let mut stmt = conn.prepare(sql).map_err(|e| e.to_string())?;
    let n = stmt.column_count();
    stmt.query_map([], |row| {
        let mut out = Vec::with_capacity(n);
        for i in 0..n {
            let v: rusqlite::types::Value = row.get_unwrap(i);
            out.push(match v {
                rusqlite::types::Value::Null => "NULL".to_owned(),
                rusqlite::types::Value::Integer(x) => x.to_string(),
                rusqlite::types::Value::Real(f) => format!("{f}"),
                rusqlite::types::Value::Text(s) => format!("'{s}'"),
                rusqlite::types::Value::Blob(b) => format!(
                    "X'{}'",
                    b.iter().map(|x| format!("{x:02X}")).collect::<String>()
                ),
            });
        }
        Ok(out)
    })
    .map_err(|e| e.to_string())?
    .collect::<Result<Vec<_>, _>>()
    .map_err(|e| e.to_string())
}

async fn assert_scalar(queries: &[&str], label: &str) {
    let f = Connection::open(":memory:").await.expect("open frank");
    let r = rusqlite::Connection::open_in_memory().expect("open rusqlite");
    let mut mismatches = Vec::new();
    for q in queries {
        match (frank_rows(&f, q).await, sqlite_rows(&r, q)) {
            (Ok(a), Ok(b)) if a == b => {}
            (Ok(a), Ok(b)) => {
                mismatches.push(format!("MISMATCH: {q}\n  frank: {a:?}\n  csql:  {b:?}"))
            }
            (Err(e), Ok(b)) => mismatches.push(format!(
                "FRANK_ERR: {q}\n  frank: ERROR({e})\n  csql:  {b:?}"
            )),
            (Ok(a), Err(e)) => {
                mismatches.push(format!("CSQL_ERR: {q}\n  frank: {a:?}\n  csql: ERROR({e})"))
            }
            (Err(_), Err(_)) => {}
        }
    }
    assert!(
        mismatches.is_empty(),
        "{label}: {} mismatch(es)\n{}",
        mismatches.len(),
        mismatches.join("\n")
    );
}

#[test]
fn json_each_over_array() {
    asupersync::test_utils::run_test(|| async {
        assert_scalar(
            &[
                "SELECT key, value, type FROM json_each('[10,20,30]') ORDER BY key",
                "SELECT count(*) FROM json_each('[1,2,3,4,5]')", // 5
                "SELECT sum(value) FROM json_each('[1,2,3,4]')", // 10
            ],
            "json_each_over_array",
        )
        .await;
    });
}

#[test]
fn json_each_over_object() {
    asupersync::test_utils::run_test(|| async {
        assert_scalar(
            &[
                "SELECT key, value, type FROM json_each('{\"a\":1,\"b\":\"x\",\"c\":2.5}') ORDER BY key",
                "SELECT key FROM json_each('{\"z\":1,\"a\":2,\"m\":3}') ORDER BY key", // a,m,z
            ],
            "json_each_over_object",
        )
        .await;
    });
}

#[test]
fn json_each_with_path() {
    asupersync::test_utils::run_test(|| async {
        assert_scalar(
            &[
                "SELECT value FROM json_each('{\"items\":[5,6,7]}', '$.items') ORDER BY value", // 5,6,7
                "SELECT sum(value) FROM json_each('{\"nums\":[10,20,30]}', '$.nums')", // 60
            ],
            "json_each_with_path",
        )
        .await;
    });
}

#[test]
fn json_each_value_types() {
    asupersync::test_utils::run_test(|| async {
        assert_scalar(
            &[
                // Mixed element types -> the `type` label per element.
                "SELECT type FROM json_each('[1, 2.5, \"s\", true, false, null]') ORDER BY key",
                "SELECT value FROM json_each('[1, 2.5, \"s\", null]') ORDER BY key",
            ],
            "json_each_value_types",
        )
        .await;
    });
}

#[test]
fn json_tree_recursive_walk() {
    asupersync::test_utils::run_test(|| async {
        assert_scalar(
            &[
                // json_tree walks nested structure; count all nodes.
                "SELECT count(*) FROM json_tree('{\"a\":1,\"b\":[2,3]}')",
                // Sum of the integer leaves via json_tree.
                "SELECT sum(value) FROM json_tree('{\"a\":1,\"b\":[2,3]}') WHERE type = 'integer'", // 6
            ],
            "json_tree_recursive_walk",
        )
        .await;
    });
}

const BD_2D3LM_SETUP: &[&str] = &[
    // A user table whose columns are merely NAMED value and type.
    "CREATE TABLE plain(value, type)",
    r#"INSERT INTO plain VALUES ('[1]', 'array'), ('{"a":1}', 'object'), ('[2]', 'text')"#,
    "CREATE TABLE ins(v)",
    r#"INSERT INTO ins SELECT json_array(value) FROM json_each('[[1],{"a":2},"[3]",4]')"#,
];

/// Stock EMBEDS a json_each / json_tree ARRAY or OBJECT `value` in these: the
/// cell carries the JSON subtype, through CASE / iif / coalesce / COLLATE /
/// unary + / CAST AS TEXT, a flattened subquery or CTE, WHERE, joins, and the
/// aggregates of a query without GROUP BY.
const BD_2D3LM_EMBEDS: &[&str] = &[
    r#"SELECT json_group_array(value) FROM json_each('[1,[2],{"a":3},"[4]","s",null,true]')"#,
    r#"SELECT json_group_object(key, value)
       FROM json_each('{"x":1,"y":[2],"z":{"q":3},"w":"[5]"}') WHERE key <> 'x'"#,
    r#"SELECT json_array(value), json_object('k', value), json_insert('[]', '$[#]', value),
              json_set('{}', '$.v', value), json_quote(value)
       FROM json_each('[[1],{"b":2},"t",3]') ORDER BY key"#,
    r#"SELECT json_group_array(j.value) FROM json_tree('{"a":[1,{"b":2}]}') AS j
       WHERE j.type IN ('array', 'object')"#,
    r#"SELECT json_group_array(value ORDER BY key DESC), json_group_array(DISTINCT value)
       FROM json_each('[[1],[1],{"a":2}]')"#,
    "SELECT json_group_array(v) FROM (SELECT value AS v FROM json_each('[[1],2]'))",
    "SELECT json_array(coalesce(value, 0)) FROM json_each('[[1],null]') ORDER BY key",
    r#"SELECT json_array(CASE WHEN type = 'array' THEN value END),
              json_array(iif(type = 'object', value, 'no'))
       FROM json_each('[[1],{"a":1}]') ORDER BY key"#,
    "SELECT json_array(+value), json_array(value COLLATE nocase), \
     json_array(CAST(value AS TEXT)) FROM json_each('[[1]]')",
    "SELECT v FROM ins ORDER BY rowid",
    "SELECT count(*) FROM json_each('[[1],2]') WHERE json_array(value) = '[[1]]'",
    "SELECT type, count(*) FROM json_each('[[1],2]') WHERE json_array(value) = '[[1]]' \
     GROUP BY type",
    "SELECT max(json_array(value)), min(json_array(value)) FROM json_each('[[1],2]')",
    "SELECT z.id, json_array(j.value) \
     FROM (SELECT 1 AS id UNION ALL SELECT 2) AS z, json_each('[[7]]') AS j ORDER BY z.id",
    r#"SELECT json_array(a.value, b.value) FROM json_each('[[1]]') AS a, json_each('["[2]"]') AS b"#,
    "SELECT json_array(value) FROM json_each('[[1],2]') ORDER BY key DESC LIMIT 1",
    r#"SELECT json_array(value) FROM json_each('{"a":{"b":[1]}}', '$.a')"#,
    "SELECT json_group_array(value) FROM json_each('[[1],2]') HAVING count(*) > 0",
    "SELECT json_array(value), (SELECT 1) FROM json_each('[[1]]')",
    // A CTE read once is planned as the subquery it names, and flattens.
    "WITH c AS (SELECT value AS v FROM json_each('[[1]]')) SELECT json_array(v) FROM c",
    "WITH c AS NOT MATERIALIZED (SELECT value AS v FROM json_each('[[1]]')) \
     SELECT json_array(v) FROM c",
    "WITH c AS (SELECT value AS v FROM json_each('[[1],2]') WHERE type = 'array') \
     SELECT json_array(v) FROM c",
    // An ordered subquery under a plain outer projection flattens too.
    "SELECT v FROM (SELECT json_array(value) AS v FROM json_each('[[1],2]') ORDER BY key DESC)",
    "SELECT DISTINCT json_array(value) FROM json_each('[[1],[1],2]')",
    "SELECT json_array(coalesce(NULL, value)), json_array(ifnull(NULL, 'z')) \
     FROM json_each('[[1]]')",
    "SELECT json_array(json('[1]') COLLATE nocase), \
     json_array(CASE WHEN 1 THEN json('[1]') END) FROM json_each('[0]')",
];

/// Stock QUOTES the same text in these, and fsqlite must keep doing so: a user
/// table's columns, string elements that look like JSON, an expression over
/// the value, and rows stock reads back from a GROUP BY sorter or a window's
/// ephemeral table. The CASE rows check that a WHEN condition's subtype does
/// not leak into the chosen branch.
const BD_2D3LM_QUOTES: &[&str] = &[
    "SELECT json_array(p.value), json_array(j.value) \
     FROM plain AS p, json_each('[[9]]') AS j ORDER BY p.rowid",
    "SELECT json_group_array(p.value) FROM plain AS p, json_each('[0]') AS j",
    "SELECT json_group_array(value) OVER (ORDER BY key) FROM json_each('[[1],2]') ORDER BY key",
    "SELECT json_array(value), row_number() OVER () FROM json_each('[[1]]')",
    r#"SELECT t.id, json_group_array(je.value)
       FROM (SELECT 1 AS id, '[[1],{"a":2}]' AS doc UNION ALL SELECT 2, '[[3]]') AS t,
            json_each(t.doc) AS je
       GROUP BY t.id ORDER BY t.id"#,
    "SELECT key, json_group_array(value) FROM json_each('[[1],[2]]') GROUP BY key ORDER BY key",
    "SELECT type, max(json_array(value)) FROM json_each('[[1],2,[3]]') GROUP BY type ORDER BY type",
    "SELECT type, sum(length(json_array(value))) FROM json_each('[[1],2,[3]]') \
     GROUP BY type ORDER BY type",
    "SELECT json_array(value || ''), json_array(atom), json_array(json_type(value)) \
     FROM json_each('[[1]]')",
    r#"SELECT json_array(value), json_group_array(value) FROM json_each('["[4]","{}"]')"#,
    "SELECT json_array(CASE WHEN value IS NOT NULL THEN 'x' END), \
     json_array(CASE WHEN json_array(value) <> '' THEN 'y' END) FROM json_each('[[1]]')",
    r#"SELECT json_array(key), json_array(path) FROM json_each('{"[x]":1}')"#,
    // A MATERIALIZED CTE is read back from an ephemeral table, and an ordered
    // or DISTINCT subquery or CTE under a function call does not flatten.
    "WITH c AS MATERIALIZED (SELECT value AS v FROM json_each('[[1]]')) \
     SELECT json_array(v) FROM c",
    "WITH c AS (SELECT value AS v FROM json_each('[[1],2]') ORDER BY key DESC) \
     SELECT json_array(v) FROM c",
    "SELECT json_array(v) FROM (SELECT value AS v FROM json_each('[[1],2]') ORDER BY key DESC)",
    "SELECT json_array(v) FROM (SELECT DISTINCT value AS v FROM json_each('[[1],[1]]'))",
    r#"WITH c AS (SELECT key AS k FROM json_each('{"[x]":1}')) SELECT json_array(k) FROM c"#,
];

#[test]
fn json_each_container_value_keeps_its_json_subtype_bd_2d3lm() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("tempdir");
        let mut mismatches = Vec::new();
        for file_backed in [false, true] {
            let (frank, stock) = if file_backed {
                let frank_path = dir.path().join("frank.db");
                (
                    Connection::open(frank_path.to_str().expect("utf-8 path"))
                        .await
                        .expect("open frank"),
                    rusqlite::Connection::open(dir.path().join("stock.db")).expect("open stock"),
                )
            } else {
                (
                    Connection::open(":memory:").await.expect("open frank"),
                    rusqlite::Connection::open_in_memory().expect("open stock"),
                )
            };
            let mode = if file_backed { "file" } else { "memory" };
            for sql in BD_2D3LM_SETUP {
                frank.execute(sql).await.expect("frank setup");
                stock.execute_batch(sql).expect("stock setup");
            }
            // Stock embeds the containers and quotes the user table's text;
            // without these the comparison below could agree vacuously.
            assert_eq!(
                sqlite_rows(&stock, BD_2D3LM_EMBEDS[0]).expect("stock embeds"),
                vec![vec![r#"'[1,[2],{"a":3},"[4]","s",null,1]'"#.to_owned()]],
                "{mode}: stock json_group_array over json_each"
            );
            assert_eq!(
                sqlite_rows(&stock, BD_2D3LM_QUOTES[0]).expect("stock quotes"),
                vec![
                    vec![r#"'["[1]"]'"#.to_owned(), "'[[9]]'".to_owned()],
                    vec![r#"'["{\"a\":1}"]'"#.to_owned(), "'[[9]]'".to_owned()],
                    vec![r#"'["[2]"]'"#.to_owned(), "'[[9]]'".to_owned()],
                ],
                "{mode}: stock user-table control"
            );
            for sql in BD_2D3LM_EMBEDS.iter().chain(BD_2D3LM_QUOTES) {
                // Either side failing is a mismatch: no query here is
                // expected to error.
                let expected = sqlite_rows(&stock, sql);
                let actual = frank_rows(&frank, sql).await;
                if actual != expected {
                    mismatches.push(format!(
                        "{mode}: {sql}\n  frank: {actual:?}\n  stock: {expected:?}"
                    ));
                }
            }
        }
        assert!(
            mismatches.is_empty(),
            "bd-2d3lm: {} mismatch(es)\n{}",
            mismatches.len(),
            mismatches.join("\n")
        );
    });
}
