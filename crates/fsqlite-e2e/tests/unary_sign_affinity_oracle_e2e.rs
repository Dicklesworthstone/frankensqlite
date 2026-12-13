//! bd-kx2yp — Oracle-parity e2e: unary +/- type semantics vs rusqlite.
//!
//! A famous SQLite subtlety: the unary `+` operator is a pure no-op that returns
//! its operand UNCHANGED, preserving the original storage class — `+'5'` is still
//! the text `'5'`, `+X'41'` is still that blob. The unary `-` operator, by
//! contrast, applies numeric affinity: `-'5'` is the integer -5, `-'5.5'` is the
//! real -5.5, and `-'abc'` is the integer 0. NULL passes through both. typeof_
//! result_oracle only checks `typeof(+7)`; this pins the text/blob/NULL cases for
//! both operators, against rusqlite.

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
fn unary_plus_is_type_preserving_noop() {
    asupersync::test_utils::run_test(|| async {
        assert_scalar(
            &[
                "SELECT +'5'",            // '5' (still TEXT, not coerced)
                "SELECT typeof(+'5')",    // text
                "SELECT +'abc'",          // 'abc'
                "SELECT typeof(+'abc')",  // text
                "SELECT +X'41'",          // X'41' (blob unchanged)
                "SELECT typeof(+X'41')",  // blob
                "SELECT +NULL",           // NULL
                "SELECT typeof(+NULL)",   // null
                "SELECT +5",              // 5
                "SELECT typeof(+5.0)",    // real
                "SELECT typeof(+(+'5'))", // text (still no-op when nested)
            ],
            "unary_plus_is_type_preserving_noop",
        )
        .await;
    });
}

#[test]
fn unary_minus_applies_numeric_affinity() {
    asupersync::test_utils::run_test(|| async {
        assert_scalar(
            &[
                "SELECT -'5'",            // -5
                "SELECT typeof(-'5')",    // integer
                "SELECT -'5.5'",          // -5.5
                "SELECT typeof(-'5.5')",  // real
                "SELECT -'abc'",          // 0 (non-numeric text -> 0)
                "SELECT typeof(-'abc')",  // integer
                "SELECT -NULL",           // NULL
                "SELECT typeof(-NULL)",   // null
                "SELECT typeof(-(-'5'))", // integer (coercion sticks)
            ],
            "unary_minus_applies_numeric_affinity",
        )
        .await;
    });
}

/// bd-inebh: the literal cases above run in the VDBE, which numerifies. Every
/// evaluator outside it (grouped and HAVING evaluation, trigger WHEN and
/// trigger-body WHERE guards, recursive CTEs, window and table-valued-function
/// queries, FROM-less subqueries) returned NULL for `-x` over TEXT or BLOB,
/// where stock computes `0 - x`: `-'12abc'` is -12, `-'[1]'` is 0.
const BD_INEBH_SETUP: &[&str] = &[
    "CREATE TABLE z(g, x REAL, t TEXT, b BLOB)",
    "CREATE TABLE log(tag, g)",
    "CREATE TRIGGER tw AFTER INSERT ON z WHEN -NEW.t < 0 \
     BEGIN INSERT INTO log VALUES ('when', NEW.g); END",
    "CREATE TRIGGER tg AFTER INSERT ON z \
     BEGIN UPDATE log SET tag = tag || '+' WHERE -NEW.b > 0 AND g = NEW.g; END",
    "INSERT INTO z VALUES (1, 0.5, '12abc', x'31'), (1, 2.0, '[1]', x'2D35'), \
     (2, -1.5, ' 7 ', x''), (3, NULL, NULL, NULL), (4, 1.0, '-3', x'2D35')",
];

const BD_INEBH_QUERIES: &[&str] = &[
    "SELECT tag, g FROM log ORDER BY rowid",
    "SELECT g FROM z GROUP BY g HAVING -max(t) < 0 ORDER BY g",
    "SELECT g, sum(-t), -max(t), total(-b), -min(b) FROM z GROUP BY g ORDER BY g",
    "SELECT g FROM z GROUP BY g HAVING sum(-b) > 0 ORDER BY g",
    "SELECT (SELECT -t FROM z WHERE g = 2), -(SELECT t FROM z WHERE g = 2), \
     -(SELECT b FROM z WHERE t = '[1]')",
    "SELECT o.g, (SELECT count(*) FROM z AS i WHERE -i.t < -o.g) FROM z AS o ORDER BY o.rowid",
    "WITH RECURSIVE c(n, v) AS (SELECT 1, '12abc' UNION ALL SELECT n + 1, -v FROM c WHERE n < 3) \
     SELECT n, v, typeof(v) FROM c ORDER BY n",
    "SELECT -t, typeof(-t) FROM z, json_each('[1]') ORDER BY z.rowid",
    "SELECT g, -t, sum(-t) OVER (ORDER BY rowid) FROM z ORDER BY rowid",
    "SELECT key, -value, typeof(-value) \
     FROM json_each('[[1],\"abc\",\"12x\",{\"a\":1},\"1e3x\",null]') ORDER BY key",
    "SELECT fullkey, -value FROM json_tree('{\"a\":[\"7z\",[1]]}') ORDER BY fullkey",
    // Numeric operands: unchanged by the fix, and must stay that way.
    "SELECT g, -sum(x), -count(*), -max(g) FROM z GROUP BY g ORDER BY g",
    "SELECT -value, typeof(-value) FROM json_each('[5,-2.5,null,9223372036854775807]') \
     ORDER BY key",
    "SELECT -(SELECT -9223372036854775807 - 1), typeof(-(SELECT -9223372036854775807 - 1))",
];

#[test]
fn unary_minus_numerifies_text_outside_the_vdbe_bd_inebh() {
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
            for sql in BD_INEBH_SETUP {
                frank.execute(sql).await.expect("frank setup");
                stock.execute_batch(sql).expect("stock setup");
            }
            // Stock fires both triggers and keeps exactly one HAVING group;
            // without these the comparison below could agree vacuously.
            assert_eq!(
                sqlite_rows(&stock, BD_INEBH_QUERIES[0]).expect("stock log"),
                vec![
                    vec!["'when+'".to_owned(), "1".to_owned()],
                    vec!["'when'".to_owned(), "2".to_owned()],
                ],
                "{mode}: stock trigger log"
            );
            assert_eq!(
                sqlite_rows(&stock, BD_INEBH_QUERIES[1]).expect("stock having"),
                vec![vec!["2".to_owned()]],
                "{mode}: stock HAVING"
            );
            for sql in BD_INEBH_QUERIES {
                // Either side failing is a mismatch: no query here is
                // expected to error.
                let expected = sqlite_rows(&stock, sql);
                let actual = frank_rows(&frank, sql).await;
                if actual != expected {
                    mismatches.push(format!(
                        "[{mode}] {sql}\n  frank: {actual:?}\n  stock: {expected:?}"
                    ));
                }
            }
        }
        assert!(
            mismatches.is_empty(),
            "{} mismatch(es)\n{}",
            mismatches.len(),
            mismatches.join("\n")
        );
    });
}
