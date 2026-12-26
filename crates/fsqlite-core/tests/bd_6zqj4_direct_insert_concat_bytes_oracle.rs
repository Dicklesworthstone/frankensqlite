//! bd-6zqj4: the prepared direct-INSERT fast path built an `a || b` chain in a
//! `String`, so a BLOB segment went through `String::from_utf8_lossy` and TEXT
//! held as raw bytes through SmallText's lossy `as_str`: x'ff' was stored as
//! EF BF BD where stock stores the byte FF. The owned record value of a
//! non-chain expression (`CAST(?1 AS TEXT)` over a BLOB) wrote TEXT the same
//! lossy way. A segment that is not UTF-8 now sends the row to the value path,
//! which builds that chain from exact values.
//!
//! Each INSERT runs on stock (rusqlite's bundled SQLite 3.54.1) and on fsqlite,
//! in memory and file-backed, ad hoc and prepared, into an untyped and a TEXT
//! column; the stored rows (exact bytes and type) must match. Non-vacuity:
//! stock stores the byte FF, which U+FFFD (EF BF BD) would replace. Controls:
//! UTF-8 BLOBs and TEXT, which keep the fast path, and a NULL segment after an
//! FF one.
//!
//! bd-rawtx: a row's value also travels as a constant, into a correlated
//! subquery, a trigger's body, a list or the statement that changes the row,
//! and a string literal held the same lossy text. And `||` joined UTF-8 bytes
//! in a UTF-16 database too, where stock joins the text's own: a lone
//! surrogate swallowed the next character, and a BLOB was read as UTF-8.

use std::fmt::Write as _;
use std::sync::Arc;

use fsqlite_core::connection::Connection;
use fsqlite_types::SmallText;
use fsqlite_types::value::SqliteValue;
use rusqlite::types::ValueRef;

fn tag_bytes(kind: &str, bytes: &[u8]) -> String {
    let hex: String = bytes.iter().map(|byte| format!("{byte:02x}")).collect();
    format!("{kind}:{hex}")
}

fn tag_f(value: &SqliteValue) -> String {
    match value {
        SqliteValue::Null => "NULL".to_owned(),
        SqliteValue::Integer(n) => format!("int:{n}"),
        SqliteValue::Float(f) => format!("real:{f}"),
        SqliteValue::Text(text) => tag_bytes("text", text.as_bytes_direct()),
        SqliteValue::Blob(bytes) => tag_bytes("blob", bytes),
    }
}

fn tag_r(value: ValueRef<'_>) -> String {
    match value {
        ValueRef::Null => "NULL".to_owned(),
        ValueRef::Integer(n) => format!("int:{n}"),
        ValueRef::Real(f) => format!("real:{f}"),
        ValueRef::Text(bytes) => tag_bytes("text", bytes),
        ValueRef::Blob(bytes) => tag_bytes("blob", bytes),
    }
}

fn r_param(value: &SqliteValue) -> rusqlite::types::Value {
    match value {
        SqliteValue::Null => rusqlite::types::Value::Null,
        SqliteValue::Integer(n) => rusqlite::types::Value::Integer(*n),
        SqliteValue::Float(f) => rusqlite::types::Value::Real(*f),
        SqliteValue::Text(text) => rusqlite::types::Value::Text(text.to_string()),
        SqliteValue::Blob(bytes) => rusqlite::types::Value::Blob(bytes.to_vec()),
    }
}

/// Rows of tagged values, or an error's text.
type Outcome = Result<Vec<Vec<String>>, String>;

fn stock(conn: &rusqlite::Connection, sql: &str, params: &[SqliteValue]) -> Outcome {
    let run = || -> rusqlite::Result<Vec<Vec<String>>> {
        let mut statement = conn.prepare(sql)?;
        let width = statement.column_count();
        let mut rows = statement.query(rusqlite::params_from_iter(params.iter().map(r_param)))?;
        let mut out = Vec::new();
        while let Some(row) = rows.next()? {
            out.push((0..width).map(|i| tag_r(row.get_ref_unwrap(i))).collect());
        }
        Ok(out)
    };
    run().map_err(|error| error.to_string())
}

/// fsqlite's rows, ad hoc (`false`) or through a prepared statement (`true`).
/// Anything but a query yields no rows.
async fn fsqlite(conn: &Connection, sql: &str, params: &[SqliteValue], prepared: bool) -> Outcome {
    let is_dml = !sql.starts_with("SELECT") && !sql.starts_with("WITH");
    let rows = match (prepared, is_dml) {
        (false, false) => conn.query_with_params(sql, params).await,
        (false, true) => conn
            .execute_with_params(sql, params)
            .await
            .map(|_| Vec::new()),
        (true, dml) => match conn.prepare(sql).await {
            Ok(statement) if dml => statement
                .execute_with_params(params)
                .await
                .map(|_| Vec::new()),
            Ok(statement) => statement.query_with_params(params).await,
            Err(error) => Err(error),
        },
    };
    Ok(rows
        .map_err(|error| error.to_string())?
        .iter()
        .map(|row| row.values().iter().map(tag_f).collect())
        .collect())
}

fn blob(bytes: &[u8]) -> SqliteValue {
    SqliteValue::Blob(Arc::from(bytes))
}

#[test]
fn direct_insert_concat_keeps_exact_bytes_like_stock() {
    asupersync::test_utils::run_test(|| async {
        // (value expression, parameters); `{}` is replaced by the column's table.
        let cases: Vec<(&str, Vec<SqliteValue>)> = vec![
            ("?1 || 'x'", vec![blob(&[0xff])]),
            ("'x' || ?1 || ?2", vec![blob(&[0xff, 0x41]), blob(&[0xfe])]),
            ("x'ff41' || ?1", vec![SqliteValue::Text("ok".into())]),
            ("?1 || ?2", vec![SqliteValue::Integer(5), blob(&[0xff])]),
            (
                "?1 || 2.5 || ?2",
                vec![blob(&[0xfd]), SqliteValue::Integer(-1)],
            ),
            ("CAST(?1 AS TEXT)", vec![blob(&[0xff, 0x00, 0x41])]),
            (
                "CAST(?1 AS TEXT) || ?2",
                vec![blob(&[0xff]), SqliteValue::Integer(7)],
            ),
            // Controls: a NULL after an FF segment, and UTF-8 segments.
            ("?1 || ?2", vec![blob(&[0xff]), SqliteValue::Null]),
            ("?1 || 'x'", vec![blob(b"AB")]),
            ("?1 || 'x'", vec![SqliteValue::Text("ok".into())]),
            (
                "?1 || ?2",
                vec![SqliteValue::Integer(5), SqliteValue::Float(0.5)],
            ),
            // In UTF-16 a BLOB is text in that encoding, a lone surrogate does
            // not take the next character with it, and each `||` drops an odd
            // last byte, so that parentheses matter.
            ("?1 || 'x'", vec![blob(&[0x61, 0x00])]),
            ("CAST(?1 AS TEXT) || 'x'", vec![blob(&[0x00, 0xd8])]),
            ("'x' || CAST(?1 AS TEXT) || 7", vec![blob(&[0x00, 0xdc])]),
            ("'q' || (?1 || 'c')", vec![blob(b"a")]),
            ("?1 || (?2 || 'c')", vec![blob(b"a"), blob(b"b")]),
            ("?1 || ?2 || 'c'", vec![blob(b"a"), blob(b"b")]),
            ("?1 || ?2", vec![blob(b"a"), blob(b"")]),
        ];
        let mut diffs = Vec::new();
        // Each encoding with stock's first value, `x'ff' || 'x'`.
        for (encoding, first) in [
            ("UTF-8", "FF78"),
            ("UTF-16le", "FF78"),
            ("UTF-16be", "FF00"),
        ] {
            for (file_backed, prepared) in
                [(false, false), (false, true), (true, false), (true, true)]
            {
                let dir = tempfile::tempdir().unwrap();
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
                let schema = format!(
                    "PRAGMA encoding = '{encoding}'; \
                     CREATE TABLE t(k INTEGER PRIMARY KEY, a); \
                     CREATE TABLE tt(k INTEGER PRIMARY KEY, a TEXT);"
                );
                f.execute_batch(&schema).await.unwrap();
                r.execute_batch(&schema).unwrap();
                for table in ["t", "tt"] {
                    for (expr, params) in &cases {
                        let insert = format!("INSERT INTO {table}(a) VALUES ({expr})");
                        let expected = stock(&r, &insert, params);
                        let actual = fsqlite(&f, &insert, params, prepared).await;
                        if actual != expected {
                            diffs.push(format!(
                                "{encoding} file={file_backed} prepared={prepared} {insert} \
                                 {params:?}: fsqlite={actual:?}, stock={expected:?}"
                            ));
                        }
                    }
                    // The value itself is handed out as UTF-8.
                    let value = if encoding == "UTF-8" { "a" } else { "NULL" };
                    let check =
                        format!("SELECT k, {value}, hex(a), typeof(a) FROM {table} ORDER BY k");
                    let expected = stock(&r, &check, &[]);
                    // Non-vacuity: stock keeps the byte FF in a TEXT value.
                    assert_eq!(
                        expected.as_ref().unwrap()[0][2..],
                        [
                            tag_bytes("text", first.as_bytes()),
                            tag_bytes("text", b"text")
                        ],
                        "stock {encoding} {table}: {expected:?}"
                    );
                    let actual = fsqlite(&f, &check, &[], false).await;
                    if actual != expected {
                        diffs.push(format!(
                            "{encoding} file={file_backed} prepared={prepared} {check}: \
                             fsqlite={actual:?}, stock={expected:?}"
                        ));
                    }
                }
                f.close().await.unwrap();
            }
        }
        assert!(
            diffs.is_empty(),
            "{} divergence(s):\n{}",
            diffs.len(),
            diffs.join("\n")
        );
    });
}

/// Statements that hand a row's text on as a constant. `src` holds a valid
/// text, two that are not (`{a}` and `{b}`, which one lossy view cannot tell
/// apart) and `{c}`, a valid text that contains U+FFFD itself. `?32766` leaves
/// no number for another parameter, so the row's values are written out.
const HANDED_ON: &[&str] = &[
    "CREATE TABLE src (id INTEGER PRIMARY KEY, t TEXT)",
    "CREATE TABLE u (id INTEGER PRIMARY KEY, t TEXT, n TEXT, m TEXT)",
    "CREATE TABLE lg (id INTEGER, o TEXT, h TEXT)",
    "CREATE TABLE x (id INTEGER, a TEXT)",
    "CREATE TABLE w (k TEXT PRIMARY KEY, c INTEGER) WITHOUT ROWID",
    "INSERT INTO src (id, t) VALUES (1, 'plain'), (2, CAST({a} AS TEXT)), \
     (3, CAST({b} AS TEXT)), (4, CAST({c} AS TEXT))",
    "INSERT INTO u (id, t) SELECT id, t FROM src",
    // Correlated subqueries.
    "INSERT INTO x SELECT u.id, (SELECT u.t || s.t FROM src AS s WHERE s.id = u.id) FROM u",
    "SELECT id, hex(a) FROM x ORDER BY 1",
    "UPDATE u SET n = (SELECT max(u.t || s.t) FROM src AS s WHERE s.t = u.t) WHERE id > 0",
    "SELECT id, hex(n) FROM u ORDER BY 1",
    "UPDATE u SET (n, m) = (SELECT s.t, u.t || 'c' FROM src AS s WHERE s.id = u.id) WHERE id > 0",
    "SELECT id, hex(n), hex(m) FROM u ORDER BY 1",
    "SELECT id FROM src WHERE t IN (SELECT t FROM u WHERE u.t = src.t) ORDER BY 1",
    "SELECT id, (SELECT count(*) FROM u AS a WHERE a.t || 'x' = src.t || 'x') FROM src ORDER BY 1",
    "SELECT id, hex((SELECT first_value(src.t) OVER (ORDER BY u.id) FROM u LIMIT 1)) \
     FROM src ORDER BY 1",
    "SELECT id, hex(t || (SELECT max(t) FROM src AS s WHERE s.id = src.id)) FROM src ORDER BY 1",
    "SELECT a.id, b.id FROM src AS a JOIN u AS b ON b.t = a.t \
     WHERE a.t = (SELECT c.t FROM src AS c WHERE c.t = b.t) ORDER BY 1",
    // Subqueries answered once.
    "UPDATE u SET (n, m) = (SELECT t, t || 'z' FROM src WHERE id = 2) WHERE id > 0",
    "SELECT id, hex(n), hex(m) FROM u ORDER BY 1",
    "SELECT id FROM src WHERE t = (SELECT t FROM src WHERE id = 2)",
    "SELECT id FROM src WHERE t > (SELECT t FROM src WHERE id = 3) ORDER BY 1",
    "SELECT id FROM src \
     WHERE t IN ((SELECT t FROM src WHERE id = 2), (SELECT t FROM src WHERE id = 3)) ORDER BY 1",
    "SELECT CASE (SELECT t FROM src WHERE id = 2) WHEN (SELECT t FROM src WHERE id = 3) \
     THEN 'same' ELSE 'other' END, typeof((SELECT t FROM src WHERE id = 2))",
    // Triggers.
    "CREATE TRIGGER ui AFTER INSERT ON u BEGIN INSERT INTO lg VALUES \
     (new.id, new.t, (SELECT hex(new.t) || count(*) FROM src WHERE t = new.t)); END",
    "INSERT INTO u (id, t) SELECT id + 10, t FROM src",
    "SELECT id, hex(o), h FROM lg ORDER BY 1",
    "CREATE TRIGGER uu AFTER UPDATE ON u WHEN old.n IS NOT new.n \
     BEGIN INSERT INTO lg VALUES (new.id + 100, new.n, old.t); END",
    "UPDATE u SET n = (SELECT u.t || s.t FROM src AS s WHERE s.id = u.id) WHERE id < 5",
    "UPDATE u SET n = u.t || ?32766 || (SELECT s.t FROM src AS s WHERE s.t = u.t) WHERE id < 5",
    "SELECT id, hex(n) FROM u WHERE id < 5 ORDER BY 1",
    "SELECT id, hex(o), hex(h) FROM lg WHERE id > 100 ORDER BY 1, 2",
    "CREATE TRIGGER ud BEFORE DELETE ON u BEGIN INSERT INTO lg VALUES \
     (old.id + 1000, old.t, (SELECT group_concat(id) FROM src WHERE t = old.t)); END",
    "DELETE FROM u WHERE id > 10",
    "SELECT id, hex(o), h FROM lg WHERE id > 1000 ORDER BY 1",
    "CREATE VIEW v AS SELECT id, t, n FROM u",
    "CREATE TRIGGER vu INSTEAD OF UPDATE ON v BEGIN UPDATE u SET m = \
     (SELECT new.t || s.t FROM src AS s WHERE s.t = old.t) WHERE id = old.id; END",
    "UPDATE v SET t = t || 'v' WHERE id < 5",
    "SELECT id, hex(m) FROM u WHERE id < 5 ORDER BY 1",
    "UPDATE v SET t = t || ?32766 WHERE id < 5",
    "SELECT id, hex(m) FROM u WHERE id < 5 ORDER BY 1",
    // Rows found again by such a key.
    "INSERT INTO w (k, c) SELECT t, id FROM src",
    "CREATE TRIGGER wu AFTER UPDATE ON w \
     BEGIN INSERT INTO lg VALUES (new.c + 2000, old.k, new.k); END",
    "UPDATE w SET k = k || (SELECT s.t FROM src AS s WHERE s.t = w.k), c = c + 10 WHERE c > 0",
    "SELECT hex(k), c FROM w ORDER BY 2",
    "UPDATE w SET k = k || ?32766 || (SELECT max(s.t) FROM src AS s WHERE s.id = w.c - 10), \
     c = c + 10 WHERE c > 0",
    "SELECT hex(k), c FROM w ORDER BY 2",
    "SELECT id, hex(o), hex(h) FROM lg WHERE id > 2000 ORDER BY 1",
    "INSERT INTO w (k, c) SELECT t, 50 FROM src",
    "INSERT INTO w (k, c) SELECT t, 50 FROM src WHERE true ON CONFLICT (k) \
     DO UPDATE SET c = c + (SELECT s.id FROM src AS s WHERE s.t = excluded.k)",
    "SELECT hex(k), c FROM w ORDER BY 2",
    "DELETE FROM w WHERE k IN (SELECT s.t FROM src AS s WHERE s.id = 2)",
    "DELETE FROM w WHERE EXISTS (SELECT 1 FROM src AS s WHERE s.t = w.k AND s.id = 3)",
    "SELECT hex(k), c FROM w ORDER BY 2",
];

/// Queries whose parameter `?1` is such a text. SQLite is given the bytes as a
/// BLOB in a CAST, because its binding here takes valid strings only.
const PARAMETER: &[&str] = &[
    "SELECT id FROM src WHERE t = ?1",
    "SELECT id, (SELECT count(*) FROM u AS a WHERE a.id = src.id AND a.t = ?1) FROM src ORDER BY 1",
    "SELECT src.id, hex(?1 || u.t) FROM src JOIN u ON u.id = src.id WHERE u.t >= ?1 ORDER BY 1",
    "SELECT a.id, hex(a.v) FROM (SELECT id, t || ?1 AS v FROM src) AS a \
     JOIN u ON u.id = a.id WHERE a.v <> ?1 ORDER BY 1",
    "SELECT hex(?1), typeof(?1), (SELECT count(*) FROM src WHERE t IN (?1, 'plain'))",
];

#[test]
fn a_text_of_any_bytes_is_handed_on_like_stock() {
    asupersync::test_utils::run_test(|| async {
        // The bytes of `{a}`, `{b}`, `{c}`, and what stock's answers contain.
        let encodings = [
            (
                "UTF-8",
                ["x'61ff62'", "x'61fe62'", "x'61efbfbd62'"],
                "61FF6261FF62",
            ),
            (
                "UTF-16le",
                ["x'610000d86200'", "x'610000dc6200'", "x'6100fdff6200'"],
                "610000D86200610000D86200",
            ),
            (
                "UTF-16be",
                ["x'0061d8000062'", "x'0061dc000062'", "x'0061fffd0062'"],
                "0061D80000620061D8000062",
            ),
        ];
        let mut last_number = vec![SqliteValue::Null; 32_766];
        last_number[32_765] = SqliteValue::Text("p".into());
        let raw = SmallText::from_bytes(&[0x61, 0xff, 0x62]);
        let mut diffs = String::new();
        for (encoding, [first, second, third], kept) in encodings {
            let set_encoding = format!("PRAGMA encoding = '{encoding}';");
            let statements: Vec<String> = HANDED_ON
                .iter()
                .map(|sql| {
                    sql.replace("{a}", first)
                        .replace("{b}", second)
                        .replace("{c}", third)
                })
                .collect();
            let params_of = |sql: &str| {
                if sql.contains("?32766") {
                    last_number.as_slice()
                } else {
                    &[]
                }
            };
            let r = rusqlite::Connection::open_in_memory().unwrap();
            r.execute_batch(&set_encoding).unwrap();
            let expected: Vec<Outcome> = statements
                .iter()
                .map(|sql| stock(&r, sql, params_of(sql)))
                .collect();
            assert!(
                expected.iter().all(Result::is_ok),
                "stock, {encoding}: {expected:?}"
            );
            // Non-vacuity: stock hands the invalid bytes on.
            assert!(
                format!("{expected:?}").contains(&tag_bytes("text", kept.as_bytes())),
                "stock, {encoding}: {expected:?}"
            );
            let parameter_expected: Vec<Outcome> = PARAMETER
                .iter()
                .map(|sql| {
                    let sql = sql.replace("?1", "CAST(?1 AS TEXT)");
                    stock(&r, &sql, &[blob(raw.as_bytes_direct())])
                })
                .collect();
            for (file_backed, prepared) in
                [(false, false), (false, true), (true, false), (true, true)]
            {
                let dir = tempfile::tempdir().unwrap();
                let path = dir.path().join("f.db");
                let path = if file_backed {
                    path.to_str().unwrap()
                } else {
                    ":memory:"
                };
                let f = Connection::open(path).await.unwrap();
                f.execute_batch(&set_encoding).await.unwrap();
                let mut compare = |sql: &str, actual: &Outcome, expected: &Outcome| {
                    if actual != expected {
                        writeln!(
                            diffs,
                            "{encoding} file={file_backed} prepared={prepared} {sql}:\n  \
                             fsqlite={actual:?}\n  stock={expected:?}"
                        )
                        .unwrap();
                    }
                };
                for (sql, expected) in statements.iter().zip(&expected) {
                    let actual = fsqlite(&f, sql, params_of(sql), prepared).await;
                    compare(sql, &actual, expected);
                }
                // The BLOB's bytes are UTF-8, so only there is it the same text.
                if encoding == "UTF-8" {
                    for (sql, expected) in PARAMETER.iter().zip(&parameter_expected) {
                        let param = [SqliteValue::Text(raw.clone())];
                        let actual = fsqlite(&f, sql, &param, prepared).await;
                        compare(sql, &actual, expected);
                    }
                }
                f.close().await.unwrap();
            }
        }
        assert!(diffs.is_empty(), "{diffs}");
    });
}

/// `||` in every place that computes one, over BLOBs, texts and numbers. In a
/// UTF-16 database a BLOB's bytes are text in that encoding.
const JOINED: &[&str] = &[
    "CREATE TABLE b (id INTEGER PRIMARY KEY, v BLOB)",
    "INSERT INTO b VALUES (1, x'6100'), (2, x'61'), (3, x'610062'), (4, x'00d8'), (5, 'txt'), \
     (6, 7), (7, 2.5), (8, x''), (9, CAST(x'00dc' AS TEXT)), (10, x'0061')",
    "SELECT id, hex(v || 'c'), typeof(v || 'c'), hex('c' || v), hex(v || v) FROM b ORDER BY id",
    "SELECT hex(x'6100' || 'c'), hex(x'0061' || 5), hex(5 || x'6100'), hex(x'61' || x'62'), \
     x'6100' || 'c' = 'ac', x'0061' || 'c' = 'ac', length(x'6100' || 'c')",
    "SELECT hex('q' || (x'61' || 'c')), hex(x'61' || (x'62' || 'c')), hex(x'61' || x'62' || 'c')",
    "CREATE TABLE o (id INTEGER, t TEXT)",
    "INSERT INTO o SELECT id, v || 'c' FROM b",
    "INSERT INTO o VALUES (20, x'6100' || 'z'), (21, 'q' || (x'61' || 'z'))",
    "UPDATE o SET t = t || x'6400' || id WHERE id < 4",
    "SELECT id, hex(t) FROM o ORDER BY id",
    // Joins, subqueries, groups and windows.
    "SELECT id, hex(a.v || 'c' || c.v) FROM b AS a FULL JOIN b AS c USING (id) ORDER BY 1",
    "SELECT b.id, o.id FROM b JOIN o ON o.t = b.v || 'c' ORDER BY 1, 2",
    "SELECT b.id, o.id FROM b LEFT JOIN o ON o.t || 'x' = b.v || 'cx' ORDER BY 1, 2",
    "SELECT id, hex((SELECT b.v || x.v FROM b AS x WHERE x.id = b.id)) FROM b ORDER BY id",
    "SELECT id FROM b WHERE EXISTS (SELECT 1 FROM o WHERE o.t = b.v || 'c') ORDER BY id",
    "SELECT hex(v || 'c'), count(*) FROM b GROUP BY v || 'c' ORDER BY 1",
    "SELECT v IS NULL, count(*) FROM b GROUP BY 1 HAVING max(v) || x'6100' > 'a'",
    "SELECT hex(max(v || 'c')), hex(min('c' || v)), count(DISTINCT v || 'c') FROM b",
    "SELECT id, hex(first_value(v || 'c') OVER (ORDER BY id DESC)) FROM b ORDER BY id",
    "WITH RECURSIVE r (n, t) AS (SELECT 1, x'6100' UNION ALL SELECT n + 1, t || x'0061' || n \
     FROM r WHERE n < 4) SELECT n, hex(t) FROM r ORDER BY n",
    // Computed columns, CHECK, defaults, triggers and views.
    "CREATE TABLE g (id INTEGER PRIMARY KEY, v, d DEFAULT (x'6100' || 'd'), \
     j TEXT AS (v || 'c') STORED, k AS ('c' || v), CHECK (v || x'0061' <> 'a'))",
    "INSERT INTO g (id, v) SELECT id, v FROM b WHERE id NOT IN (2, 8)",
    "INSERT INTO g (id, v) VALUES (30, x'62'), (31, x'6200')",
    // The CHECK refuses one of these in UTF-16le, the other in UTF-16be.
    "INSERT OR IGNORE INTO g (id, v) VALUES (32, x'61'), (33, x'')",
    "CREATE TRIGGER gu AFTER UPDATE ON g BEGIN INSERT INTO o VALUES \
     (new.id + 100, old.v || new.v), (new.id + 200, new.k || x'6500'); END",
    "UPDATE g SET v = v || x'6300' WHERE id > 0",
    "SELECT id, hex(v), hex(d), hex(j), hex(k) FROM g ORDER BY id",
    "SELECT id, hex(t) FROM o WHERE id > 100 ORDER BY id",
    "CREATE VIEW w AS SELECT id, v || x'6600' AS f FROM b",
    "SELECT w.id, hex(w.f || o.t) FROM w JOIN o ON o.id = w.id ORDER BY 1",
];

#[test]
fn a_blob_is_joined_as_text_of_the_database_like_stock() {
    asupersync::test_utils::run_test(|| async {
        let mut diffs = String::new();
        // Stock's `x'6100' || 'c'` is `ac` in one encoding only.
        for (encoding, joined, is_ac) in [
            ("UTF-8", "610063", 0),
            ("UTF-16le", "61006300", 1),
            ("UTF-16be", "61000063", 0),
        ] {
            let set_encoding = format!("PRAGMA encoding = '{encoding}'");
            let r = rusqlite::Connection::open_in_memory().unwrap();
            r.execute_batch(&set_encoding).unwrap();
            let expected: Vec<Outcome> = JOINED.iter().map(|sql| stock(&r, sql, &[])).collect();
            assert!(
                expected.iter().all(Result::is_ok),
                "stock, {encoding}: {expected:?}"
            );
            let constants = &expected[3].as_ref().unwrap()[0];
            assert_eq!(
                (&constants[0], &constants[4]),
                (
                    &tag_bytes("text", joined.as_bytes()),
                    &format!("int:{is_ac}")
                ),
                "stock, {encoding}"
            );
            for (file_backed, prepared) in
                [(false, false), (false, true), (true, false), (true, true)]
            {
                let dir = tempfile::tempdir().unwrap();
                let path = dir.path().join("f.db");
                let path = if file_backed {
                    path.to_str().unwrap()
                } else {
                    ":memory:"
                };
                let f = Connection::open(path).await.unwrap();
                f.execute(&set_encoding).await.unwrap();
                for (sql, expected) in JOINED.iter().zip(&expected) {
                    let actual = fsqlite(&f, sql, &[], prepared).await;
                    if actual != *expected {
                        writeln!(
                            diffs,
                            "{encoding} file={file_backed} prepared={prepared} {sql}:\n  \
                             fsqlite={actual:?}\n  stock={expected:?}"
                        )
                        .unwrap();
                    }
                }
                f.close().await.unwrap();
            }
        }
        assert!(diffs.is_empty(), "{diffs}");
    });
}
