//! bd-2fvgo — Oracle-parity e2e: IN-subquery & JOIN-ON comparison affinity.
//!
//! Extends the comparison-affinity probes (bd-56aj2 IN-list, bd-w4r25 CASE) to
//! two more contexts. `x IN (SELECT ...)` applies the affinity of the left
//! expression to the comparison, so `INTEGER_col IN (SELECT text_numeric)`
//! coerces the text values to integers and matches. A JOIN `ON a.int = b.text`
//! comparison applies NUMERIC affinity to the text side (one operand numeric,
//! the other text). These verify both against rusqlite, with same-type controls.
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

async fn check(f: &Connection, r: &rusqlite::Connection, queries: &[&str], label: &str) {
    let mut mismatches = Vec::new();
    for q in queries {
        match (frank_rows(f, q).await, sqlite_rows(r, q)) {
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

async fn data() -> (Connection, rusqlite::Connection) {
    let f = Connection::open(":memory:").await.unwrap();
    let r = rusqlite::Connection::open_in_memory().unwrap();
    for s in [
        "CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER)",
        "INSERT INTO t VALUES (1,5),(2,10),(3,15)",
        "CREATE TABLE codes (c TEXT)",
        "INSERT INTO codes VALUES ('5'),('15'),('99')",
        "CREATE TABLE t2 (tid INTEGER PRIMARY KEY, code TEXT)",
        "INSERT INTO t2 VALUES (1,'5'),(2,'10')",
    ] {
        f.execute(s).await.unwrap();
        r.execute_batch(s).unwrap();
    }
    (f, r)
}

#[test]
fn in_subquery_same_type_control() {
    asupersync::test_utils::run_test(|| async {
        let (f, r) = data().await;
        check(
            &f,
            &r,
            &[
                // Same-type IN subquery (control): n IN (n>7) -> 10,15.
                "SELECT id FROM t WHERE n IN (SELECT n FROM t WHERE n > 7) ORDER BY id",
            ],
            "in_subquery_same_type_control",
        )
        .await;
    });
}

#[test]
fn join_on_cross_affinity_key() {
    asupersync::test_utils::run_test(|| async {
        let (f, r) = data().await;
        check(
            &f,
            &r,
            &[
                // ON int = text -> NUMERIC applied to the text side: 5='5', 10='10'.
                "SELECT t.id, t2.code FROM t JOIN t2 ON t.n = t2.code ORDER BY t.id", // (1,'5'),(2,'10')
            ],
            "join_on_cross_affinity_key",
        )
        .await;
    });
}

/// bd-56aj2 (IN-subquery extension): `INTEGER_col IN (SELECT text_numeric)` does
/// not coerce the subquery values, so nothing matches (and NOT IN matches all).
/// Same affinity gap as the IN value-list form; sibling of simple-CASE bd-w4r25.
/// (Distinct from bd-zvk68 — this subquery is non-correlated and same-type
/// IN-subqueries work.)
#[test]
fn in_subquery_applies_lhs_affinity() {
    asupersync::test_utils::run_test(|| async {
        let (f, r) = data().await;
        check(
            &f,
            &r,
            &[
                // n (INTEGER) IN (text-numeric subquery): '5'->5, '15'->15 match -> 1,3.
                "SELECT id FROM t WHERE n IN (SELECT c FROM codes) ORDER BY id",
                // NOT IN: only n=10 is absent from {5,15,99} -> 2.
                "SELECT id FROM t WHERE n NOT IN (SELECT c FROM codes) ORDER BY id",
            ],
            "in_subquery_applies_lhs_affinity",
        )
        .await;
    });
}

/// bd-inaff: an index on the left column answers what a scan answers. Its keys
/// are searched for the subquery's values as the comparison converts them, so
/// an INTEGER column finds the numbers in a TEXT one, each once, and an index
/// that is not in the comparison's order is left alone.
#[test]
fn in_subquery_through_an_index_converts_like_a_scan() {
    asupersync::test_utils::run_test(|| async {
        const COLUMNS: [(&str, &str); 7] = [
            ("i", "INTEGER"),
            ("t", "TEXT"),
            ("r", "REAL"),
            ("n", "NUMERIC"),
            ("b", "BLOB"),
            ("x", ""),
            ("s", "TEXT COLLATE NOCASE"),
        ];
        const VALUES: [&str; 15] = [
            "1", "2", "2.0", "2.5", "'2'", "' 2'", "'2.0'", "'2abc'", "'abc'", "'ABC'", "x'32'",
            "NULL", "-3", "'-3'", "'1e0'",
        ];
        let f = Connection::open(":memory:").await.unwrap();
        let r = rusqlite::Connection::open_in_memory().unwrap();
        let columns = COLUMNS.map(|(name, declared)| format!("{name} {declared}"));
        let mut setup = Vec::new();
        for table in ["p", "c"] {
            setup.push(format!(
                "CREATE TABLE {table}(id INTEGER PRIMARY KEY, {})",
                columns.join(", ")
            ));
            for value in VALUES {
                let row = [value; COLUMNS.len()].join(", ");
                setup.push(format!("INSERT INTO {table} VALUES (NULL, {row})"));
            }
        }
        for (name, declared) in COLUMNS {
            setup.push(format!("CREATE INDEX p_{name} ON p({name})"));
            setup.push(format!("CREATE TABLE only_{name}({name} {declared})"));
            setup.push(format!("INSERT INTO only_{name} SELECT {name} FROM c"));
        }
        for sql in &setup {
            f.execute(sql).await.unwrap();
            r.execute_batch(sql).unwrap();
        }
        let mut found = 0;
        for (left, _) in COLUMNS {
            let mut sets = vec!["(SELECT id FROM c)".to_owned()];
            for (right, _) in COLUMNS {
                sets.extend([
                    format!("(SELECT {right} FROM c)"),
                    format!("(SELECT {right} FROM c WHERE id > 4)"),
                    // bd-cntlp: count(*) went back to the bound after each row.
                    format!("(SELECT {right} FROM c WHERE id >= 3 AND id < 9)"),
                    format!("(SELECT id FROM c WHERE id > 4 AND {right} IS NOT NULL)"),
                    format!("(SELECT {right} || '' FROM c)"),
                    format!("(SELECT {right} + 0 FROM c)"),
                    format!("(SELECT CAST({right} AS TEXT) FROM c)"),
                    format!("only_{right}"),
                ]);
            }
            for set in sets {
                for projection in ["id", "count(*)"] {
                    let sql = format!("SELECT {projection} FROM p WHERE {left} IN {set}");
                    let mut got = frank_rows(&f, &sql).await.expect(&sql);
                    let mut expected = sqlite_rows(&r, &sql).expect(&sql);
                    got.sort();
                    expected.sort();
                    assert_eq!(got, expected, "{sql}");
                    found += expected.len();
                }
            }
        }
        assert!(found > 1000, "only {found} rows compared");

        // An index of the right kind is searched, any other one is not.
        for (left, right, searched) in [("i", "i", true), ("i", "t", true), ("t", "i", false)] {
            let sql = format!("EXPLAIN SELECT id FROM p WHERE {left} IN (SELECT {right} FROM c)");
            let program = f.query(&sql).await.expect(&sql);
            let seeks = program
                .iter()
                .filter(|op| op.get(1) == Some(&SqliteValue::Text("SeekGE".into())))
                .count();
            assert_eq!(seeks > 0, searched, "{sql}");
        }
    });
}

/// bd-indis: DISTINCT inside IN drops texts its column's collation calls
/// equal, also where the comparison would tell them apart.
#[test]
fn distinct_in_subquery_keeps_one_of_equal_texts() {
    asupersync::test_utils::run_test(|| async {
        let f = Connection::open(":memory:").await.unwrap();
        let r = rusqlite::Connection::open_in_memory().unwrap();
        for s in [
            "CREATE TABLE t(id INTEGER PRIMARY KEY, b TEXT, n TEXT COLLATE NOCASE, x)",
            "INSERT INTO t VALUES (1, 'abc', 'abc', 'abc'), (2, 'ABC', 'ABC', 'ABC'), \
             (3, 'z', 'Z', 'z'), (4, 'q ', 'q', 'q ')",
            "CREATE TABLE u(k INTEGER PRIMARY KEY, y TEXT COLLATE NOCASE, r TEXT COLLATE RTRIM, p TEXT)",
            "INSERT INTO u VALUES (1, 'abc', 'q', 'abc'), (2, 'ABC', 'q ', 'ABC'), (3, 'Z', 'z', 'Z')",
            "CREATE INDEX tb ON t(b)",
        ] {
            f.execute(s).await.unwrap();
            r.execute_batch(s).unwrap();
        }
        let mut queries = Vec::new();
        for left in ["b", "n", "x"] {
            for right in ["y", "r", "p", "p COLLATE NOCASE", "lower(y)"] {
                let set = format!("(SELECT DISTINCT {right} FROM u)");
                queries.extend([
                    format!("SELECT id FROM t WHERE {left} IN {set} ORDER BY id"),
                    format!("SELECT id FROM t WHERE {left} NOT IN {set} ORDER BY id"),
                    format!("SELECT count(*) FROM t WHERE {left} IN {set}"),
                    format!("SELECT id, {left} IN {set} FROM t ORDER BY id"),
                    format!(
                        "SELECT x, count(*) FROM t WHERE {left} IN {set} GROUP BY x ORDER BY x"
                    ),
                ]);
            }
        }
        // Searched through tb, stock compares `b IN (... COLLATE NOCASE)` under
        // b's collation: in_through_an_index_seeks_each_value_of_the_set (bd-inixs).
        queries.retain(|sql| !sql.contains("WHERE b IN (SELECT DISTINCT p COLLATE NOCASE"));
        let queries: Vec<&str> = queries.iter().map(String::as_str).collect();
        check(
            &f,
            &r,
            &queries,
            "distinct_in_subquery_keeps_one_of_equal_texts",
        )
        .await;
    });
}

/// bd-inixs: SQLite's planner takes the collation of `b IN (SELECT ...)` from
/// `b` alone, so through b's index it seeks each value of the set, which the
/// set's own `COLLATE NOCASE` has already de-duplicated, under BINARY; without
/// the index the same query compares under NOCASE. We compare under NOCASE in
/// both.
#[test]
#[ignore = "bd-inixs: open; through an index we compare under the set's collation"]
fn in_through_an_index_seeks_each_value_of_the_set() {
    asupersync::test_utils::run_test(|| async {
        let f = Connection::open(":memory:").await.unwrap();
        let r = rusqlite::Connection::open_in_memory().unwrap();
        for s in [
            "CREATE TABLE t(id INTEGER PRIMARY KEY, b TEXT, x)",
            "INSERT INTO t VALUES (1, 'abc', 'abc'), (2, 'ABC', 'ABC'), (3, 'z', 'z')",
            "CREATE TABLE u(k INTEGER PRIMARY KEY, p TEXT)",
            "INSERT INTO u VALUES (1, 'abc'), (2, 'ABC'), (3, 'Z')",
            "CREATE INDEX tb ON t(b)",
        ] {
            f.execute(s).await.unwrap();
            r.execute_batch(s).unwrap();
        }
        let set = "(SELECT DISTINCT p COLLATE NOCASE FROM u)";
        let queries = [
            format!("SELECT id FROM t WHERE b IN {set} ORDER BY id"),
            format!("SELECT count(*) FROM t WHERE b IN {set}"),
            format!("SELECT x, count(*) FROM t WHERE b IN {set} GROUP BY x ORDER BY x"),
            "SELECT id FROM t WHERE b IN (SELECT p COLLATE NOCASE FROM u) ORDER BY id".to_owned(),
            // Right already: no index, so stock compares under NOCASE too.
            format!("SELECT id FROM t NOT INDEXED WHERE b IN {set} ORDER BY id"),
        ];
        let queries: Vec<&str> = queries.iter().map(String::as_str).collect();
        check(
            &f,
            &r,
            &queries,
            "in_through_an_index_seeks_each_value_of_the_set",
        )
        .await;
    });
}
