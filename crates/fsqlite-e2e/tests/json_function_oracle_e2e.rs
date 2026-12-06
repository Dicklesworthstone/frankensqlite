//! bd-140mh — Oracle-parity e2e: JSON1 scalar functions vs rusqlite.
//!
//! SQLite's JSON1 functions have precise, easy-to-miss semantics: `json()`
//! minifies and validates, `json_valid`/`json_type` classify, `json_extract`
//! returns the extracted value with its SQL storage class (and NULL for missing
//! paths), the `->` operator returns a JSON representation while `->>` returns
//! the SQL text/value, and the array/object builders quote per the input type.
//! Each scenario compares results against rusqlite's bundled JSON1; operators
//! and mutators (set/insert/replace/remove) live in their own functions so any
//! divergence isolates cleanly.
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

async fn scenario(stmts: &[&str], queries: &[&str], label: &str) {
    let f = Connection::open(":memory:").await.expect("open frank");
    let r = rusqlite::Connection::open_in_memory().expect("open rusqlite");
    for s in stmts {
        let fe = f.execute(s).await;
        let re = r.execute_batch(s);
        match (&fe, &re) {
            (Ok(_), Ok(())) | (Err(_), Err(_)) => {}
            (Ok(_), Err(e)) => panic!("{label}: `{s}`\n  frank: OK\n  csql:  ERROR({e})"),
            (Err(e), Ok(())) => panic!("{label}: `{s}`\n  frank: ERROR({e})\n  csql:  OK"),
        }
    }
    let mut mismatches = Vec::new();
    for q in queries {
        match (frank_rows(&f, q).await, sqlite_rows(&r, q)) {
            (Ok(a), Ok(b)) if a == b => {}
            (Ok(a), Ok(b)) => {
                mismatches.push(format!("MISMATCH: {q}\n  frank: {a:?}\n  csql:  {b:?}"));
            }
            (Err(e), Ok(b)) => mismatches.push(format!(
                "FRANK_ERR: {q}\n  frank: ERROR({e})\n  csql:  {b:?}"
            )),
            (Ok(a), Err(e)) => {
                mismatches.push(format!("CSQL_ERR: {q}\n  frank: {a:?}\n  csql: ERROR({e})"));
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
fn json_minify_and_validate() {
    asupersync::test_utils::run_test(|| async {
        scenario(
            &[],
            &[
                // json() validates and minifies (strips insignificant whitespace).
                "SELECT json(' { \"a\" : 1 , \"b\" : [ 2 , 3 ] } ')",
                "SELECT json('[1,2,3]')",
                "SELECT json('\"hello\"')",
            ],
            "json_minify_and_validate",
        )
        .await;
    });
}

#[test]
fn json_valid_classification() {
    asupersync::test_utils::run_test(|| async {
        scenario(
            &[],
            &[
                "SELECT json_valid('{\"a\":1}')", // 1
                "SELECT json_valid('[1,2,3]')",   // 1
                "SELECT json_valid('not json')",  // 0
                "SELECT json_valid('{\"a\":}')",  // 0
                "SELECT json_valid('123')",       // 1 (a bare number is valid JSON)
                "SELECT json_valid('null')",      // 1
            ],
            "json_valid_classification",
        )
        .await;
    });
}

#[test]
fn json_type_classification() {
    asupersync::test_utils::run_test(|| async {
        scenario(
            &[],
            &[
                "SELECT json_type('{\"a\":1}')",            // object
                "SELECT json_type('[1,2]')",                // array
                "SELECT json_type('123')",                  // integer
                "SELECT json_type('1.5')",                  // real
                "SELECT json_type('\"hi\"')",               // text
                "SELECT json_type('true')",                 // true
                "SELECT json_type('false')",                // false
                "SELECT json_type('null')",                 // null
                "SELECT json_type('{\"a\":[1,2]}', '$.a')", // array (path form)
            ],
            "json_type_classification",
        )
        .await;
    });
}

#[test]
fn json_extract_paths_and_storage_class() {
    asupersync::test_utils::run_test(|| async {
        scenario(
            &[],
            &[
                "SELECT json_extract('{\"a\":1,\"b\":\"x\"}', '$.a')", // 1 (integer)
                "SELECT json_extract('{\"a\":1,\"b\":\"x\"}', '$.b')", // x (text)
                "SELECT json_extract('[10,20,30]', '$[1]')",           // 20
                "SELECT json_extract('{\"a\":{\"b\":2}}', '$.a.b')",   // 2
                "SELECT json_extract('{\"a\":1}', '$.missing')",       // NULL
                "SELECT typeof(json_extract('{\"a\":1}', '$.a'))",     // integer
                "SELECT typeof(json_extract('{\"a\":\"x\"}', '$.a'))", // text
                "SELECT typeof(json_extract('{\"a\":1.5}', '$.a'))",   // real
            ],
            "json_extract_paths_and_storage_class",
        )
        .await;
    });
}

#[test]
fn json_array_and_object_builders() {
    asupersync::test_utils::run_test(|| async {
        scenario(
            &[],
            &[
                "SELECT json_array(1, 2, 'x', NULL)",    // [1,2,"x",null]
                "SELECT json_array(1.5, -3, 'a b')",     // [1.5,-3,"a b"]
                "SELECT json_object('a', 1, 'b', 'x')",  // {"a":1,"b":"x"}
                "SELECT json_object('n', NULL, 'k', 2)", // {"n":null,"k":2}
                "SELECT json_array_length('[1,2,3,4]')", // 4
                "SELECT json_array_length('[]')",        // 0
                "SELECT json_array_length('{\"a\":[1,2,3]}', '$.a')", // 3
            ],
            "json_array_and_object_builders",
        )
        .await;
    });
}

#[test]
fn json_quote_function() {
    asupersync::test_utils::run_test(|| async {
        scenario(
            &[],
            &[
                "SELECT json_quote('hello')", // "hello"
                "SELECT json_quote(3.14)",    // 3.14
                "SELECT json_quote(42)",      // 42
            ],
            "json_quote_function",
        )
        .await;
    });
}

/// `->` yields a JSON value (quoted text stays quoted); `->>` yields the SQL
/// text/value (quotes stripped). SQLite 3.38+. These operators parse into a
/// distinct `Expr::JsonAccess` node which the full VDBE codegen path lowers
/// (see the in-table-context test below), but the connection.rs `emit_expr`
/// path used for table-less constant SELECTs has no `JsonAccess` arm and errors.
/// Tracked in bd-m87j8.
#[test]
fn json_arrow_operators() {
    asupersync::test_utils::run_test(|| async {
        scenario(
            &[],
            &[
                "SELECT '{\"a\":1}' -> '$.a'",      // JSON 1
                "SELECT '{\"a\":1}' ->> '$.a'",     // SQL 1
                "SELECT '{\"a\":\"x\"}' -> '$.a'",  // JSON "x" (quoted)
                "SELECT '{\"a\":\"x\"}' ->> '$.a'", // SQL x (unquoted)
                "SELECT '[10,20]' -> 1",            // JSON 20 (bare int = array index)
                "SELECT '[10,20]' ->> 1",           // SQL 20
            ],
            "json_arrow_operators",
        )
        .await;
    });
}

#[test]
fn json_mutators_set_insert_replace_remove() {
    // Mutators differ in whether they create vs. only-overwrite vs. only-update.
    // Isolated so a divergence here doesn't taint the readers above.
    asupersync::test_utils::run_test(|| async {
        scenario(
            &[],
            &[
                // set: create or overwrite.
                "SELECT json_set('{\"a\":1}', '$.a', 99)", // {"a":99}
                "SELECT json_set('{\"a\":1}', '$.b', 2)",  // {"a":1,"b":2}
                // insert: only create (no overwrite of existing).
                "SELECT json_insert('{\"a\":1}', '$.a', 99)", // unchanged {"a":1}
                "SELECT json_insert('{\"a\":1}', '$.b', 2)",  // {"a":1,"b":2}
                // replace: only overwrite (no create).
                "SELECT json_replace('{\"a\":1}', '$.a', 99)", // {"a":99}
                "SELECT json_replace('{\"a\":1}', '$.b', 2)",  // unchanged {"a":1}
                // remove: delete a path.
                "SELECT json_remove('{\"a\":1,\"b\":2}', '$.a')", // {"b":2}
                "SELECT json_remove('[1,2,3]', '$[0]')",          // [2,3]
            ],
            "json_mutators_set_insert_replace_remove",
        )
        .await;
    });
}

#[test]
fn json_in_table_context() {
    asupersync::test_utils::run_test(|| async {
        scenario(
            &[
                "CREATE TABLE docs (id INTEGER PRIMARY KEY, body TEXT)",
                "INSERT INTO docs VALUES (1,'{\"name\":\"ann\",\"age\":30}'), \
                 (2,'{\"name\":\"bob\",\"age\":25}'), (3,'{\"name\":\"cy\",\"age\":40}')",
            ],
            &[
                "SELECT id, json_extract(body, '$.name') FROM docs ORDER BY id",
                "SELECT json_extract(body, '$.name') FROM docs \
                 WHERE json_extract(body, '$.age') > 28 ORDER BY id",
                "SELECT id FROM docs ORDER BY json_extract(body, '$.age')",
            ],
            "json_in_table_context",
        )
        .await;
    });
}

/// Companion to `json_arrow_operators`: the `->` / `->>` operators DO work when
/// the expression flows through the full VDBE codegen path (a query with a FROM
/// clause), confirming the gap is specific to connection.rs `emit_expr`
/// (bd-m87j8), not the operators themselves.
#[test]
fn json_arrow_operators_in_table_context() {
    asupersync::test_utils::run_test(|| async {
        scenario(
            &[
                "CREATE TABLE d (id INTEGER PRIMARY KEY, body TEXT)",
                "INSERT INTO d VALUES (1,'{\"a\":1,\"s\":\"x\"}'),(2,'[10,20]')",
            ],
            &[
                "SELECT body -> '$.a' FROM d WHERE id = 1",  // JSON 1
                "SELECT body ->> '$.a' FROM d WHERE id = 1", // SQL 1
                "SELECT body -> '$.s' FROM d WHERE id = 1",  // JSON "x"
                "SELECT body ->> '$.s' FROM d WHERE id = 1", // SQL x
                "SELECT body -> 1 FROM d WHERE id = 2",      // JSON 20
                "SELECT body ->> 1 FROM d WHERE id = 2",     // SQL 20
            ],
            "json_arrow_operators_in_table_context",
        )
        .await;
    });
}

/// bd-uqev8: JSON5 lexemes the json5 crate read differently from stock, and
/// SQL REAL infinities read as the document or inserted by an edit function.
/// Stock keeps a raw control character inside a string (all but NUL) and
/// re-escapes it on output, reads inf / infinity / nan in any letter case,
/// refuses a signed NaN, and spells an infinite REAL argument `9e999`, while
/// the SQL-value appender (json_array, json_object, json_quote, json_group_*)
/// keeps `9.0e+999`. A query that fails on both engines passes, so the
/// refusals are asserted through json_valid(X, 2), which answers 0 instead.
#[test]
// The JSON5 object literals ('{inf:1}', '{a:INF}') look like format args to clippy.
#[allow(clippy::literal_string_with_formatting_args)]
fn json5_lexemes_and_real_infinity_arguments() {
    asupersync::test_utils::run_test(|| async {
        scenario(
            &[
                "CREATE TABLE r (id INTEGER PRIMARY KEY, x REAL)",
                "INSERT INTO r VALUES (1, 1e400), (2, -1e400), (3, 1.5)",
            ],
            &[
                // Raw control characters inside strings.
                r#"SELECT json('"a' || char(9) || 'b"'), json('["a' || char(10) || 'b", ''c' || char(13) || 'd'']')"#,
                r#"SELECT json('{"k' || char(9) || '":1, "x":"' || char(1) || char(31) || char(27) || char(11) || char(8) || char(12) || '"}')"#,
                r#"SELECT json('[1, // c''x' || char(10) || ' "y' || char(10) || 'z"]'), json('[1, /* "q' || char(10) || ' */ ''r' || char(9) || 's'']')"#,
                r#"SELECT json('"a\' || char(13, 10) || 'b"'), json('''a\' || char(10) || 'b''')"#,
                r#"SELECT json('[''\v'', "\x01", "\0"]')"#,
                r#"SELECT json_extract('["a' || char(9) || 'b", 1]', '$'), ('["a' || char(9) || 'b"]') -> '$[0]', (('{"x":"' || char(10) || '"}') ->> '$.x') = char(10)"#,
                r#"SELECT json_array_length('[inf, nan, "a' || char(10) || 'b"]'), json_set('["a' || char(13) || '"]', '$[1]', 1)"#,
                // inf / infinity / nan in any letter case.
                "SELECT json('[inf, -inf, +inf, INF, Inf, iNf, infinity, -INFINITY, nan, NAN, nAn, Infinity, NaN]')",
                "SELECT json('[1,/*x' || char(10) || '*/inf]'), json(' INF '), json('-inf'), json('{a:nan, b:[Infinity, -Infinity]}')",
                "SELECT json_type('[nan]', '$[0]'), json_type('[-inf]', '$[0]'), json_extract('{a:INF}', '$.a'), json_extract('[-Infinity]', '$[0]')",
                "SELECT json_set('[inf]', '$[1]', 1), json_remove('[nan, 1]', '$[1]'), json_insert('{a:-INF}', '$.b', 2)",
                // Valid under the JSON5 flag only.
                r#"SELECT json_valid('[inf]', 2), json_valid('[inf]', 1), json_valid('"a' || char(9) || 'b"', 2), json_valid('"a' || char(9) || 'b"', 1)"#,
                // Refused by stock: a signed NaN, a split sign, an identifier that
                // only starts like a keyword, a keyword as a bare key, a raw NUL.
                "SELECT json_valid('[-NaN]', 2), json_valid('[+nan]', 2), json_valid('-nan', 2), json_valid('[- inf]', 2), json_valid('[infinityx]', 2)",
                r#"SELECT json_valid('{inf:1}', 2), json_valid('{Infinity:1}', 2), json_valid('{nan:1}', 2), json_valid('["a' || char(0) || 'b"]', 2)"#,
                "SELECT json_error_position('[-NaN]'), json_error_position('[inf]'), json_error_position('{inf:1}')",
                // An infinite REAL as the document or as an inserted value: 9e999.
                "SELECT json(1e400), json(-1e400), jsonb(1e400) = jsonb('9e999'), json_type(-1e400), json_extract(1e400, '$')",
                "SELECT 1e400 -> '$', 1e400 ->> '$', json_remove(1e400), json_pretty(-1e400), json_patch('{}', 1e400)",
                r#"SELECT json_set('[]', '$[0]', 1e400), json_insert('{}', '$.a', -1e400), json_replace('{"a":0}', '$.a', 1e400), json_array_insert('[1]', '$[0]', 1e400)"#,
                "SELECT json(jsonb_set('[]', '$[0]', -1e400)), json_valid(1e400, 2), json_valid(-1e400, 6), json_valid(1e400)",
                "SELECT json(x), json_set('[]', '$[0]', x), x -> '$' FROM r ORDER BY id",
                // The SQL-value appender keeps 9.0e+999.
                "SELECT json_array(1e400, -1e400), json_object('k', 1e400), json_quote(-1e400)",
                "SELECT json_group_array(x) FROM r",
                "SELECT json_group_object('k' || id, x) FROM r",
            ],
            "json5_lexemes_and_real_infinity_arguments",
        )
        .await;
    });
}

/// bd-9vz1e: json_valid checks JSONB only for a BLOB. A TEXT or numeric
/// argument is read as JSON text, so under the JSONB flags alone (4, 8, 12) it
/// is never valid, even when its bytes are JSONB: char(1) is the one-byte
/// JSONB `true`. A BLOB keeps every flag.
#[test]
fn json_valid_jsonb_flags_apply_to_blobs_only() {
    asupersync::test_utils::run_test(|| async {
        scenario(
            &[],
            &[
                "SELECT json_valid(char(1), 8), json_valid(char(1), 4), json_valid(char(2), 12), json_valid(char(1), 9)",
                "SELECT json_valid(x'01', 8), json_valid(x'01', 4), json_valid(x'01', 1), json_valid(CAST(char(1) AS BLOB), 8)",
                "SELECT json_valid('[1]', 9), json_valid('[1]', 4), json_valid(1, 12), json_valid(1.5, 6)",
            ],
            "json_valid_jsonb_flags_apply_to_blobs_only",
        )
        .await;
    });
}

/// bd-vnxnx: a string value or object label whose source wrote escapes keeps
/// that spelling in every output, as stock copies TEXTJ / TEXT5 nodes: extract,
/// ->, the editors, json_patch, json_pretty, json() of JSONB and the JSONB
/// bytes themselves. SQL values and path lookups use the decoded text. The
/// documents are built with `~` for each backslash. The last row is a crafted
/// TEXT5 payload (a backslash before a two-byte character) that json() renders.
#[test]
fn json_escape_spellings_survive_every_output() {
    asupersync::test_utils::run_test(|| async {
        scenario(
            &[
                "CREATE TABLE d(k, v)",
                r#"INSERT INTO d VALUES ('1strict', replace('["~u0041", "a~/b", "~u000a", "x~ty", {"~u0042": "~"q~""}, 1E+2]', '~', char(92)))"#,
                r#"INSERT INTO d VALUES ('2json5', replace('[''~x41'', ''it~''s'', {''~x43'': ''a~' || char(10) || 'b'', "e": ''~u0044~v''}]', '~', char(92)))"#,
                r#"INSERT INTO d VALUES ('3object', replace('{"~u0041": {"~u0042": 1}, "c": "~u0063"}', '~', char(92)))"#,
                r#"INSERT INTO d VALUES ('4plain', '["A", "' || char(233) || '", {"B": "q"}]')"#,
                "CREATE TABLE p(pv)",
                r#"INSERT INTO p VALUES (replace('{"~u0041": {"z": 2}, "~u0064": "~u0065"}', '~', char(92)))"#,
            ],
            &[
                "SELECT k, json_extract(v, '$'), v -> '$', json_set(v, '$[#]', 1), json_insert(v, '$.zz', 1) FROM d ORDER BY k",
                "SELECT k, json_replace(v, '$[1]', 2), json_remove(v, '$[1]'), json_array_insert(v, '$[0]', 0), json_pretty(v) FROM d ORDER BY k",
                "SELECT k, json_patch(v, (SELECT pv FROM p)), hex(jsonb_patch(v, (SELECT pv FROM p))) FROM d ORDER BY k",
                "SELECT k, json(jsonb(v)), hex(jsonb(v)), hex(jsonb_extract(v, '$')), hex(jsonb_set(v, '$[#]', 1)) FROM d ORDER BY k",
                "SELECT k, key, value, type FROM d, json_each(d.v) ORDER BY k, key",
                "SELECT json_extract(v, '$[0]'), v ->> '$[2]', json_extract(v, '$[4].B') FROM d WHERE k = '1strict'",
                "SELECT json_extract(v, '$[2].C') FROM d WHERE k = '2json5'",
                "SELECT json_extract(v, '$.A.B'), json_set(v, '$.A.B', 7) FROM d WHERE k = '3object'",
                "SELECT json(x'4B395CC3A9')",
            ],
            "json_escape_spellings_survive_every_output",
        )
        .await;
    });
}
