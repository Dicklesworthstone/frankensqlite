//! bd-uk30d — rtree / rtree_i32 / geopoly_regular against the pinned 3.54.1.
//!
//! Stock's `rtreeInit` names each rtree column by the first SQL token of its
//! argument (a declared type is ignored, quotes are removed), refuses more
//! than 100 arguments before anything else, reports a repeated name the way
//! `sqlite3_declare_vtab` does, and only then checks the coordinate count
//! (too few, too many, odd). 3.54 also caps an `rtree_i32` coordinate to the
//! `i32` range and reads `geopoly_regular`'s side count as a 64-bit integer.
//! The rtree cases compare with rusqlite (bundled 3.54.1, built with rtree but
//! not geopoly); the geopoly answers are pinned from the stock 3.54.1 shell.

use fsqlite::Connection;
use fsqlite_types::SqliteValue;

type Outcome = Result<Vec<Vec<String>>, String>;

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

/// Rows of a SELECT, or an empty result for any other statement.
async fn frank_outcome(conn: &Connection, sql: &str) -> Outcome {
    if !sql.starts_with("SELECT") {
        return conn
            .execute(sql)
            .await
            .map(|_| Vec::new())
            .map_err(|e| e.to_string());
    }
    let rows = conn.query(sql).await.map_err(|e| e.to_string())?;
    Ok(rows
        .iter()
        .map(|row| row.values().iter().map(render_frank).collect())
        .collect())
}

fn stock_error_message(error: rusqlite::Error) -> String {
    match error {
        // rusqlite's Display appends "in <sql> at offset N" to a message
        // stock reports with an error offset.
        rusqlite::Error::SqliteFailure(_, Some(msg))
        | rusqlite::Error::SqlInputError { msg, .. } => msg,
        other => other.to_string(),
    }
}

fn stock_outcome(conn: &rusqlite::Connection, sql: &str) -> Outcome {
    if !sql.starts_with("SELECT") {
        return conn
            .execute_batch(sql)
            .map(|()| Vec::new())
            .map_err(stock_error_message);
    }
    let mut stmt = conn.prepare(sql).map_err(stock_error_message)?;
    let n = stmt.column_count();
    let rows = stmt
        .query_map([], |row| {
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
        .map_err(stock_error_message)?;
    rows.collect::<Result<Vec<_>, _>>()
        .map_err(stock_error_message)
}

fn report(mismatches: &[String]) {
    assert!(
        mismatches.is_empty(),
        "{} mismatch(es)\n{}",
        mismatches.len(),
        mismatches.join("\n")
    );
}

/// The declared table's column names, in order.
const COLUMNS: &str = "SELECT cid, name FROM pragma_table_info('z')";

/// bd-uk30d — each CREATE runs on fresh connections in both engines; the
/// outcome (and message) must match, and when the table exists so must its
/// column names and statements that address those columns.
#[test]
fn rtree_create_arguments_follow_stock_bd_uk30d() {
    asupersync::test_utils::run_test(|| async {
        let aux = |count: usize| {
            (0..count)
                .map(|i| format!("+c{i}"))
                .collect::<Vec<_>>()
                .join(", ")
        };
        let create = |args: &str| format!("CREATE VIRTUAL TABLE z USING {args}");
        let cases: Vec<(String, Vec<&str>)> = vec![
            // A declared type is not part of the name (stock: first token).
            (
                create("rtree(id INTEGER, a0 REAL, a1 REAL)"),
                vec![
                    COLUMNS,
                    "INSERT INTO z(id, a0, a1) VALUES (7, 1, 2)",
                    "SELECT id, a0, a1 FROM z WHERE a0 < 5",
                ],
            ),
            (
                create("rtree_i32(id INTEGER PRIMARY KEY, lo INTEGER, hi INTEGER)"),
                vec![
                    COLUMNS,
                    "INSERT INTO z VALUES (1, 2, 3)",
                    "SELECT id, lo, hi FROM z WHERE lo >= 2",
                ],
            ),
            (create("rtree(id, a0 REAL NOT NULL, a1)"), vec![COLUMNS]),
            (create("rtree(id, a(1), b)"), vec![COLUMNS]),
            (create("rtree(id, a.b, c)"), vec![COLUMNS]),
            (create("rtree(id, a = 1, b)"), vec![COLUMNS]),
            // Quoted names are dequoted; a doubled quote stands for one.
            (create("rtree(id, \"a\"\"b\", c)"), vec![COLUMNS]),
            (
                create("rtree(id, [x y] REAL, c)"),
                vec![
                    COLUMNS,
                    "INSERT INTO z VALUES (1, 2, 3)",
                    "SELECT [x y] FROM z",
                ],
            ),
            (create("rtree(id, `b``c` INT, c)"), vec![COLUMNS]),
            (
                create("rtree(id, a, b, +\"x y\" TEXT, +[p q])"),
                vec![
                    COLUMNS,
                    "INSERT INTO z VALUES (1, 2, 3, 4, 5)",
                    "SELECT \"x y\", [p q] FROM z",
                ],
            ),
            (
                create("rtree(\"i d\" INTEGER, a, b)"),
                vec![
                    COLUMNS,
                    "INSERT INTO z VALUES (1, 2, 3)",
                    "SELECT \"i d\" FROM z",
                ],
            ),
            (create("rtree(id, \"\", b)"), vec![COLUMNS]),
            // A repeated name, reported before the coordinate count.
            (create("rtree(id, a, a)"), vec![]),
            (create("rtree(id, a, b, +A)"), vec![]),
            (create("rtree(id, ID, a)"), vec![]),
            (create("rtree(id, a, a, b)"), vec![]),
            (create("rtree(id, a, +a)"), vec![]),
            (
                create("rtree(id, a, b, c, d, e, f, g, h, i, j, k, a)"),
                vec![],
            ),
            // More than 10 coordinates: too many, before the odd count.
            (create("rtree(id, a, b, c, d, e, f, g, h, i, j, k)"), vec![]),
            (
                create("rtree(id, a, b, c, d, e, f, g, h, i, j, k, l, m)"),
                vec![],
            ),
            (
                create("rtree(id, a, b, c, d, e, f, g, h, i, j, k, +x)"),
                vec![],
            ),
            // More than 100 arguments.
            (create(&format!("rtree(id, a, b, {})", aux(98))), vec![]),
            // Already stock's answers before the fix.
            (
                create(&format!("rtree(id, a, b, {})", aux(97))),
                vec!["SELECT count(*) FROM pragma_table_info('z')"],
            ),
            (
                create("rtree(id, a0, a1, b0, b1, c0, c1, d0, d1, e0, e1)"),
                vec![COLUMNS],
            ),
            (create("rtree(id)"), vec![]),
            (create("rtree(id, a)"), vec![]),
            (create("rtree(id, a, b, c)"), vec![]),
            (create("rtree(id, +a, +b)"), vec![]),
            (create("rtree(id, a, b, +c, d)"), vec![]),
            (
                create("rtree(\"i d\", \"a 0\", [a 1])"),
                vec![
                    COLUMNS,
                    "INSERT INTO z VALUES (1, 2, 3)",
                    "SELECT \"a 0\", [a 1] FROM z",
                ],
            ),
            (
                create("rtree(id, a0, a1, +x TEXT, +y INT)"),
                vec![
                    COLUMNS,
                    "INSERT INTO z VALUES (1, 2, 3, 45, '67')",
                    "SELECT x, typeof(x), y, typeof(y) FROM z",
                ],
            ),
            (create("rtree_i32(id, lo, hi)"), vec![COLUMNS]),
        ];
        let mut mismatches = Vec::new();
        for (sql, follow_ups) in &cases {
            let f = Connection::open(":memory:").await.expect("open frank");
            let r = rusqlite::Connection::open_in_memory().expect("open rusqlite");
            let frank = frank_outcome(&f, sql).await;
            let csql = stock_outcome(&r, sql);
            if frank != csql {
                mismatches.push(format!("`{sql}`\n  frank: {frank:?}\n  csql:  {csql:?}"));
                continue;
            }
            if csql.is_err() {
                continue;
            }
            for step in follow_ups {
                let frank = frank_outcome(&f, step).await;
                let csql = stock_outcome(&r, step);
                if frank != csql {
                    mismatches.push(format!(
                        "`{sql}` then `{step}`\n  frank: {frank:?}\n  csql:  {csql:?}"
                    ));
                }
            }
        }
        report(&mismatches);
    });
}

/// bd-uk30d — an `rtree_i32` coordinate outside the `i32` range is stored
/// capped (fsqlite wrapped it: a box ending past 2^31 was refused as
/// reversed, UPDATE stored 705032704 for 5000000000). Checked live, after an
/// fsqlite reopen, and with stock reading fsqlite's file, whose own
/// rtreecheck must accept the tree.
#[test]
fn rtree_i32_coordinates_are_capped_like_stock_bd_uk30d() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::TempDir::new().expect("tempdir");
        let path = dir.path().join("rtree_i32_caps.db");
        let path_str = path.to_string_lossy().into_owned();
        let rows = "SELECT * FROM ri ORDER BY id";
        let steps = [
            "CREATE VIRTUAL TABLE ri USING rtree_i32(id, a0, a1)",
            "INSERT INTO ri VALUES (1, 1, 3000000000)",
            "INSERT INTO ri VALUES (2, -3000000000, 5)",
            "INSERT INTO ri VALUES (3, -9223372036854775808, 9223372036854775807)",
            "INSERT INTO ri VALUES (4, 2147483647, 2147483648)",
            "INSERT INTO ri VALUES (5, -2147483649, -2147483648)",
            "INSERT INTO ri VALUES (6, 3e9, 1e300)",
            "INSERT INTO ri VALUES (7, -1e300, '4294967297')",
            "INSERT INTO ri VALUES (8, '-5000000000', '5000000000')",
            "INSERT INTO ri VALUES (9, 1e19, 1e19)",
            "INSERT INTO ri VALUES (10, '-99999999999999999999', '99999999999999999999')",
            "INSERT INTO ri VALUES (11, 4294967296, 4294967297)",
            "INSERT INTO ri VALUES (12, 1, 2)",
            "UPDATE ri SET a1 = 5000000000 WHERE id = 12",
            "INSERT INTO ri VALUES (13, 1, 2)",
            "UPDATE ri SET a0 = -5000000000 WHERE id = 13",
            // In range, and a reversed pair: unchanged by the fix.
            "INSERT INTO ri VALUES (20, '1e3', ' 12 ')",
            "INSERT INTO ri VALUES (21, x'3132', x'3939')",
            "INSERT INTO ri VALUES (22, -2.9, -2.1)",
            "INSERT INTO ri VALUES (23, NULL, NULL)",
            "INSERT INTO ri VALUES (24, 5, 3)",
            rows,
            "SELECT id FROM ri WHERE a1 > 2000000000 ORDER BY id",
            "SELECT id FROM ri WHERE a0 < -2147483647 ORDER BY id",
        ];
        let f = Connection::open(path_str.clone())
            .await
            .expect("open frank");
        let r = rusqlite::Connection::open_in_memory().expect("open rusqlite");
        let mut mismatches = Vec::new();
        for step in steps {
            let frank = frank_outcome(&f, step).await;
            let csql = stock_outcome(&r, step);
            if frank != csql {
                mismatches.push(format!(
                    "live `{step}`\n  frank: {frank:?}\n  csql:  {csql:?}"
                ));
            }
        }
        f.close().await.expect("close frank");
        let want = stock_outcome(&r, rows);

        let f = Connection::open(path_str.clone())
            .await
            .expect("reopen frank");
        let frank = frank_outcome(&f, rows).await;
        if frank != want {
            mismatches.push(format!(
                "reopened `{rows}`\n  frank: {frank:?}\n  want:  {want:?}"
            ));
        }
        f.close().await.expect("close reopened frank");

        let stock = rusqlite::Connection::open(&path).expect("stock opens the file");
        let on_file = stock_outcome(&stock, rows);
        if on_file != want {
            mismatches.push(format!(
                "stock on the file `{rows}`\n  csql: {on_file:?}\n  want: {want:?}"
            ));
        }
        for check in [
            "SELECT rtreecheck('ri')",
            "SELECT * FROM pragma_integrity_check",
        ] {
            let got = stock_outcome(&stock, check);
            if got != Ok(vec![vec!["'ok'".to_owned()]]) {
                mismatches.push(format!("stock on the file `{check}`: {got:?}"));
            }
        }
        report(&mismatches);
    });
}

/// bd-uk30d — `geopoly_regular(X, Y, R, N)` reads N as a 64-bit integer
/// (capped at 1000 sides) and gives NULL for R >= 1e300. fsqlite truncated N
/// to 32 bits (4294967299 drew a triangle, 2147483648 gave NULL). rusqlite is
/// built without geopoly, so the answers are the stock 3.54.1 shell's
/// (sqlite_compileoption_used('ENABLE_GEOPOLY') = 1).
#[test]
fn geopoly_regular_reads_a_64_bit_side_count_bd_uk30d() {
    asupersync::test_utils::run_test(|| async {
        let pins = [
            ("length(geopoly_regular(0, 0, 1, 4294967299))", "8004"),
            ("length(geopoly_regular(0, 0, 1, 2147483648))", "8004"),
            (
                "length(geopoly_regular(0, 0, 1, 9223372036854775807))",
                "8004",
            ),
            ("length(geopoly_regular(0, 0, 1, '4294967299'))", "8004"),
            ("geopoly_regular(0, 0, 1, -4294967293) IS NULL", "1"),
            (
                "geopoly_area(geopoly_regular(0, 0, 1, 4294967299)) > 3.14",
                "1",
            ),
            ("geopoly_regular(0, 0, 1e300, 4) IS NULL", "1"),
            ("geopoly_regular(0, 0, 1e301, 3) IS NULL", "1"),
            ("geopoly_regular(0, 0, 1e309, 3) IS NULL", "1"),
            // Already stock's answers before the fix.
            ("geopoly_regular(0, 0, 9.9e299, 3) IS NULL", "0"),
            ("geopoly_regular(0, 0, -1e309, 3) IS NULL", "1"),
            ("geopoly_regular(0, 0, 1, 2) IS NULL", "1"),
            ("length(geopoly_regular(0, 0, 1, 1001))", "8004"),
            ("length(geopoly_regular(0, 0, 1, 3.9))", "28"),
        ];
        let f = Connection::open(":memory:").await.expect("open frank");
        let mut mismatches = Vec::new();
        for (expr, want) in pins {
            let sql = format!("SELECT {expr}");
            let want = Ok(vec![vec![want.to_owned()]]);
            let frank = frank_outcome(&f, &sql).await;
            if frank != want {
                mismatches.push(format!("`{sql}`\n  frank: {frank:?}\n  want:  {want:?}"));
            }
        }
        report(&mismatches);
    });
}
