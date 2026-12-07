//! bd-3frbk — Oracle-parity e2e: window functions vs rusqlite (real SQLite).
//!
//! Focuses on window-function *semantics*: the ranking family (ROW_NUMBER,
//! RANK, DENSE_RANK, NTILE), the value family (LAG/LEAD with offset+default,
//! FIRST_VALUE, LAST_VALUE, NTH_VALUE), running aggregates over explicit ROWS
//! vs RANGE frames (RANGE forms peer groups on equal ORDER BY keys), the
//! default-frame LAST_VALUE gotcha (defaults to CURRENT ROW, not partition
//! end), PARTITION BY, and named WINDOW definitions. Only integer-valued
//! results are compared so the string rendering is unambiguous. Deterministic
//! data with unique tiebreakers in every window/outer ORDER BY.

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

async fn setup() -> (Connection, rusqlite::Connection) {
    let ddl = [
        "CREATE TABLE s (id INTEGER PRIMARY KEY, grp TEXT, score INTEGER)",
        // Note repeated scores within a group to exercise RANK ties / RANGE peers.
        "INSERT INTO s VALUES \
         (1,'a',10),(2,'a',20),(3,'a',20),(4,'a',30),\
         (5,'b',5),(6,'b',15),(7,'b',15),(8,'b',25),(9,'b',25)",
    ];
    let f = Connection::open(":memory:").await.expect("open frank");
    let r = rusqlite::Connection::open_in_memory().expect("open rusqlite");
    for stmt in ddl {
        f.execute(stmt)
            .await
            .unwrap_or_else(|e| panic!("frank `{stmt}`: {e}"));
        r.execute_batch(stmt)
            .unwrap_or_else(|e| panic!("rusqlite `{stmt}`: {e}"));
    }
    (f, r)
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

#[test]
fn window_ranking_functions() {
    asupersync::test_utils::run_test(|| async {
        let (f, r) = setup().await;
        check(
        &f,
        &r,
        &[
            "SELECT id, ROW_NUMBER() OVER (ORDER BY score, id) FROM s ORDER BY id",
            "SELECT id, RANK() OVER (ORDER BY score) FROM s ORDER BY id",
            "SELECT id, DENSE_RANK() OVER (ORDER BY score) FROM s ORDER BY id",
            // Partitioned ranking.
            "SELECT id, grp, RANK() OVER (PARTITION BY grp ORDER BY score) FROM s ORDER BY id",
            "SELECT id, grp, ROW_NUMBER() OVER (PARTITION BY grp ORDER BY score, id) FROM s ORDER BY id",
        ],
        "window_ranking_functions",
    )
    .await;
    });
}

#[test]
fn window_ntile() {
    asupersync::test_utils::run_test(|| async {
        let (f, r) = setup().await;
        check(
        &f,
        &r,
        &[
            "SELECT id, NTILE(3) OVER (ORDER BY score, id) FROM s ORDER BY id",
            "SELECT id, grp, NTILE(2) OVER (PARTITION BY grp ORDER BY score, id) FROM s ORDER BY id",
            "SELECT id, NTILE(100) OVER (ORDER BY id) FROM s ORDER BY id",
        ],
        "window_ntile",
    )
    .await;
    });
}

#[test]
fn window_lag_lead() {
    asupersync::test_utils::run_test(|| async {
        let (f, r) = setup().await;
        check(
        &f,
        &r,
        &[
            "SELECT id, LAG(score) OVER (ORDER BY id) FROM s ORDER BY id",
            "SELECT id, LEAD(score) OVER (ORDER BY id) FROM s ORDER BY id",
            // Offset + default.
            "SELECT id, LAG(score, 2, -1) OVER (ORDER BY id) FROM s ORDER BY id",
            "SELECT id, LEAD(score, 1, 0) OVER (ORDER BY id) FROM s ORDER BY id",
            // Partitioned LAG.
            "SELECT id, grp, LAG(score, 1, -99) OVER (PARTITION BY grp ORDER BY id) FROM s ORDER BY id",
        ],
        "window_lag_lead",
    )
    .await;
    });
}

#[test]
fn window_first_last_nth_value() {
    asupersync::test_utils::run_test(|| async {
        let (f, r) = setup().await;
        check(
        &f,
        &r,
        &[
            "SELECT id, FIRST_VALUE(score) OVER (PARTITION BY grp ORDER BY id) FROM s ORDER BY id",
            // Default-frame LAST_VALUE = CURRENT ROW (the classic gotcha).
            "SELECT id, LAST_VALUE(score) OVER (PARTITION BY grp ORDER BY id) FROM s ORDER BY id",
            // Full-frame LAST_VALUE = partition's last row.
            "SELECT id, LAST_VALUE(score) OVER (PARTITION BY grp ORDER BY id \
               ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) FROM s ORDER BY id",
            "SELECT id, NTH_VALUE(score, 2) OVER (PARTITION BY grp ORDER BY id \
               ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) FROM s ORDER BY id",
        ],
        "window_first_last_nth_value",
    )
    .await;
    });
}

#[test]
fn window_running_aggregates_rows_frame() {
    asupersync::test_utils::run_test(|| async {
        let (f, r) = setup().await;
        check(
        &f,
        &r,
        &[
            // Running sum/count/min/max over an explicit ROWS frame.
            "SELECT id, SUM(score) OVER (ORDER BY id ROWS UNBOUNDED PRECEDING) FROM s ORDER BY id",
            "SELECT id, COUNT(*) OVER (ORDER BY id ROWS UNBOUNDED PRECEDING) FROM s ORDER BY id",
            "SELECT id, MAX(score) OVER (ORDER BY id ROWS UNBOUNDED PRECEDING) FROM s ORDER BY id",
            // Sliding 3-row window.
            "SELECT id, SUM(score) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) FROM s ORDER BY id",
            // Partitioned running total.
            "SELECT id, grp, SUM(score) OVER (PARTITION BY grp ORDER BY id ROWS UNBOUNDED PRECEDING) FROM s ORDER BY id",
        ],
        "window_running_aggregates_rows_frame",
    )
    .await;
    });
}

#[test]
fn window_range_frame_peer_groups() {
    asupersync::test_utils::run_test(|| async {
        let (f, r) = setup().await;
        check(
        &f,
        &r,
        &[
            // RANGE frame: rows with equal ORDER BY key are peers and share the
            // same frame end, so equal scores get the same running sum.
            "SELECT id, score, SUM(score) OVER (ORDER BY score RANGE UNBOUNDED PRECEDING) FROM s ORDER BY id",
            "SELECT id, score, COUNT(*) OVER (ORDER BY score RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM s ORDER BY id",
            // Contrast: ROWS frame distinguishes equal-score rows by position.
            "SELECT id, score, SUM(score) OVER (ORDER BY score, id ROWS UNBOUNDED PRECEDING) FROM s ORDER BY id",
        ],
        "window_range_frame_peer_groups",
    )
    .await;
    });
}

#[test]
fn window_count_star_counts_null_order_peers() {
    asupersync::test_utils::run_test(|| async {
        let (f, r) = setup().await;
        check(
            &f,
            &r,
            &[
                "SELECT id, COUNT(*) OVER (
                 ORDER BY CASE WHEN id <= 2 THEN NULL ELSE id END
                 RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
             ) FROM s ORDER BY id",
                "SELECT id, COUNT() OVER (
                 ORDER BY CASE WHEN id <= 2 THEN NULL ELSE id END
                 RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
             ) FROM s ORDER BY id",
            ],
            "window_count_star_counts_null_order_peers",
        )
        .await;
    });
}

#[test]
fn group_by_window_materializes_args_and_filter() {
    asupersync::test_utils::run_test(|| async {
        let (f, r) = setup().await;
        check(
            &f,
            &r,
            &[
                "SELECT grp,
                    SUM(SUM(score)) FILTER (WHERE grp = 'b') OVER ()
             FROM s
             GROUP BY grp
             ORDER BY grp",
                "SELECT grp,
                    COUNT() OVER (
                        ORDER BY CASE WHEN grp = 'a' THEN NULL ELSE grp END
                        RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
                    )
             FROM s
             GROUP BY grp
             ORDER BY grp",
            ],
            "group_by_window_materializes_args_and_filter",
        )
        .await;
    });
}

#[test]
fn window_named_window_clause() {
    asupersync::test_utils::run_test(|| async {
        let (f, r) = setup().await;
        check(
            &f,
            &r,
            &[
                "SELECT id, RANK() OVER w, ROW_NUMBER() OVER w FROM s \
             WINDOW w AS (PARTITION BY grp ORDER BY score, id) ORDER BY id",
                "SELECT id, SUM(score) OVER w FROM s \
             WINDOW w AS (PARTITION BY grp ORDER BY id ROWS UNBOUNDED PRECEDING) ORDER BY id",
            ],
            "window_named_window_clause",
        )
        .await;
    });
}

/// bd-fqo6y: a window call in ORDER BY that is not a result column is one of
/// the SELECT's windows, and stock sorts by it. fsqlite reported "no such
/// function: ROW_NUMBER/0", or sorted by a result column whose call differed
/// only in its OVER or FILTER clause, or (GROUP BY, join) sorted wrongly.
/// Every `k` case pins stock's answer, which the old build failed. The `c`
/// cases already matched and must stay so. The compound case must keep
/// stock's error, since a compound's ORDER BY names output columns only. Runs
/// in memory and file-backed against live rusqlite.
#[test]
fn window_in_order_by_sorts_like_stock_bd_fqo6y() {
    asupersync::test_utils::run_test(|| async {
        let setup_sql = [
            "CREATE TABLE w(g, v)",
            "CREATE TABLE z(g, n)",
            "CREATE TABLE f(g, v)",
            "INSERT INTO w VALUES (1,10),(1,20),(2,5),(2,NULL),(2,7)",
            "INSERT INTO z VALUES (1,'one'),(2,'two')",
            "INSERT INTO f VALUES (1,1),(1,100),(2,40)",
            "CREATE TABLE o(g, v)",
            "INSERT INTO o SELECT g, v FROM w ORDER BY row_number() OVER (ORDER BY v DESC)",
        ];
        let by_v_desc: &[&[&str]] = &[
            &["1", "20"],
            &["1", "10"],
            &["2", "7"],
            &["2", "5"],
            &["2", "NULL"],
        ];
        let by_v_asc: &[&[&str]] = &[
            &["2", "NULL"],
            &["2", "5"],
            &["2", "7"],
            &["1", "10"],
            &["1", "20"],
        ];
        let cases: [(&str, &[&[&str]]); 25] = [
            (
                "SELECT g, v FROM w ORDER BY row_number() OVER (ORDER BY v DESC)",
                by_v_desc,
            ),
            (
                "SELECT g, v FROM w ORDER BY rank() OVER (ORDER BY g DESC), v",
                by_v_asc,
            ),
            (
                "SELECT g, v FROM w ORDER BY -row_number() OVER (ORDER BY v)",
                by_v_desc,
            ),
            (
                "SELECT g, v FROM w ORDER BY lag(v) OVER (ORDER BY v), v",
                by_v_asc,
            ),
            (
                "SELECT g, v FROM w ORDER BY row_number() OVER (ORDER BY v DESC) LIMIT 2",
                &[&["1", "20"], &["1", "10"]],
            ),
            (
                "SELECT * FROM (SELECT g, v FROM w \
                 ORDER BY row_number() OVER (ORDER BY v DESC) LIMIT 3)",
                &[&["1", "20"], &["1", "10"], &["2", "7"]],
            ),
            (
                "SELECT g, v, row_number() OVER (ORDER BY v DESC) FROM w \
                 ORDER BY row_number() OVER (ORDER BY v ASC)",
                &[
                    &["2", "NULL", "5"],
                    &["2", "5", "4"],
                    &["2", "7", "3"],
                    &["1", "10", "2"],
                    &["1", "20", "1"],
                ],
            ),
            (
                "SELECT g FROM w GROUP BY g ORDER BY rank() OVER (ORDER BY sum(v))",
                &[&["2"], &["1"]],
            ),
            (
                "SELECT n, v FROM w JOIN z USING (g) ORDER BY row_number() OVER (ORDER BY v DESC)",
                &[
                    &["'one'", "20"],
                    &["'one'", "10"],
                    &["'two'", "7"],
                    &["'two'", "5"],
                    &["'two'", "NULL"],
                ],
            ),
            (
                "SELECT g, v, sum(v) OVER (PARTITION BY g) FROM f ORDER BY sum(v) OVER (), v",
                &[&["1", "1", "101"], &["2", "40", "40"], &["1", "100", "101"]],
            ),
            (
                "SELECT g, sum(v) FILTER (WHERE v < 50) FROM f GROUP BY g ORDER BY sum(v)",
                &[&["2", "40"], &["1", "1"]],
            ),
            (
                "SELECT g, sum(v) FROM f GROUP BY g ORDER BY sum(v) FILTER (WHERE v < 50)",
                &[&["1", "101"], &["2", "40"]],
            ),
            (
                "SELECT n, sum(v) FILTER (WHERE v < 50) FROM f JOIN z USING (g) \
                 GROUP BY n ORDER BY sum(v)",
                &[&["'two'", "40"], &["'one'", "1"]],
            ),
            (
                "SELECT rowid, g, v FROM o ORDER BY rowid",
                &[
                    &["1", "1", "20"],
                    &["2", "1", "10"],
                    &["3", "2", "7"],
                    &["4", "2", "5"],
                    &["5", "2", "NULL"],
                ],
            ),
            (
                "SELECT g, v FROM w ORDER BY row_number() OVER (ORDER BY v DESC) COLLATE NOCASE",
                by_v_desc,
            ),
            (
                "SELECT g, v FROM w WINDOW win AS (ORDER BY v) \
                 ORDER BY row_number() OVER win DESC",
                by_v_desc,
            ),
            (
                "SELECT g, v, row_number() OVER win FROM w WINDOW win AS (ORDER BY v) \
                 ORDER BY row_number() OVER (ORDER BY v DESC)",
                &[
                    &["1", "20", "5"],
                    &["1", "10", "4"],
                    &["2", "7", "3"],
                    &["2", "5", "2"],
                    &["2", "NULL", "1"],
                ],
            ),
            (
                "SELECT g, v FROM w ORDER BY sum(v) OVER (PARTITION BY g), v",
                by_v_asc,
            ),
            (
                "SELECT g, v, row_number() OVER (ORDER BY v DESC) AS rn FROM w ORDER BY rn",
                &[
                    &["1", "20", "1"],
                    &["1", "10", "2"],
                    &["2", "7", "3"],
                    &["2", "5", "4"],
                    &["2", "NULL", "5"],
                ],
            ),
            (
                "SELECT g, v, row_number() OVER (ORDER BY v DESC) FROM w \
                 ORDER BY row_number() OVER (ORDER BY v DESC)",
                &[
                    &["1", "20", "1"],
                    &["1", "10", "2"],
                    &["2", "7", "3"],
                    &["2", "5", "4"],
                    &["2", "NULL", "5"],
                ],
            ),
            (
                "SELECT g FROM (SELECT DISTINCT g FROM w \
                 ORDER BY max(v) OVER (PARTITION BY g) DESC)",
                &[&["1"], &["2"]],
            ),
            (
                "SELECT g, v FROM w WHERE v > 6 ORDER BY count(*) OVER (), v",
                &[&["2", "7"], &["1", "10"], &["1", "20"]],
            ),
            (
                "SELECT sum(v) FROM w ORDER BY row_number() OVER ()",
                &[&["42"]],
            ),
            (
                "SELECT g, sum(v) FILTER (WHERE v < 50) AS s FROM f GROUP BY g ORDER BY s",
                &[&["1", "1"], &["2", "40"]],
            ),
            (
                "SELECT g, sum(v) FROM f GROUP BY g ORDER BY sum(v)",
                &[&["2", "40"], &["1", "101"]],
            ),
        ];
        let compound = "SELECT g FROM w UNION SELECT 3 ORDER BY row_number() OVER ()";
        for file_backed in [false, true] {
            let dir = tempfile::tempdir().expect("tempdir");
            let (fconn, rconn) = if file_backed {
                let frank_path = dir.path().join("f.db").to_string_lossy().into_owned();
                (
                    Connection::open(&frank_path).await.expect("open frank"),
                    rusqlite::Connection::open(dir.path().join("r.db")).expect("open rusqlite"),
                )
            } else {
                (
                    Connection::open(":memory:").await.expect("open frank"),
                    rusqlite::Connection::open_in_memory().expect("open rusqlite"),
                )
            };
            for s in setup_sql {
                fconn
                    .execute(s)
                    .await
                    .unwrap_or_else(|e| panic!("frank `{s}`: {e}"));
                rconn
                    .execute_batch(s)
                    .unwrap_or_else(|e| panic!("rusqlite `{s}`: {e}"));
            }
            for (q, stock) in cases {
                let pinned: Vec<Vec<String>> = stock
                    .iter()
                    .map(|row| row.iter().map(|v| (*v).to_owned()).collect())
                    .collect();
                let expected =
                    sqlite_rows(&rconn, q).unwrap_or_else(|e| panic!("stock `{q}`: {e}"));
                assert_eq!(expected, pinned, "stock answer: {q}");
                let frank = frank_rows(&fconn, q)
                    .await
                    .unwrap_or_else(|e| panic!("frank `{q}`: {e}"));
                assert_eq!(frank, expected, "bd-fqo6y (file_backed={file_backed}): {q}");
            }
            let stock_err = sqlite_rows(&rconn, compound).expect_err("stock compound error");
            let frank_err = frank_rows(&fconn, compound)
                .await
                .expect_err("frank compound error");
            for err in [&stock_err, &frank_err] {
                assert!(
                    err.contains("1st ORDER BY term does not match any column in the result set"),
                    "compound ORDER BY window (file_backed={file_backed}): {err}"
                );
            }
        }
    });
}

/// `[id, 'value']` rows for consecutive ids, as `frank_rows` renders an
/// integer id beside a text `printf()` / `quote()` result.
fn id_rows(first_id: i64, values: &[&str]) -> Vec<Vec<String>> {
    (first_id..)
        .zip(values)
        .map(|(id, value)| vec![id.to_string(), format!("'{value}'")])
        .collect()
}

/// bd-f9nrj — `median`, `percentile`, `percentile_cont` and
/// `percentile_disc` take an `OVER` clause, as stock registers each with
/// `xValue` and `xInverse`, and they interpolate to stock's bits
/// (`v1 + (v2 - v1) * frac`, which overflows to +Inf for -1e308 and 1e308).
/// The bundled rusqlite is built without SQLITE_ENABLE_PERCENTILE, so every
/// answer is pinned from the 3.54.1 amalgamation built with it; should a
/// later rusqlite have the functions, each answer is also checked live. The
/// g = 'b' frame drops one of its two 5s at id 9 (3.0, where dropping both
/// would give 1.0). Runs in memory and file-backed.
#[test]
fn percentile_family_windows_match_stock_bd_f9nrj() {
    asupersync::test_utils::run_test(|| async {
        let setup_sql = [
            "CREATE TABLE t(id INTEGER PRIMARY KEY, g TEXT, x)",
            "INSERT INTO t VALUES (1,'a',1), (2,'a',2), (3,'a',3), (4,'a',4), (5,'a',NULL), \
             (6,'a',10), (7,'b',5), (8,'b',5), (9,'b',1), (10,'b',8)",
        ];
        let cases: Vec<(&str, Vec<Vec<String>>)> = vec![
            (
                "SELECT id, printf('%!.17g', median(x) OVER (ORDER BY id \
                 ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING)) FROM t WHERE g = 'a' ORDER BY id",
                id_rows(1, &["1.5", "2.0", "3.0", "3.5", "7.0", "10.0"]),
            ),
            (
                "SELECT id, printf('%!.17g', percentile_disc(x, 0.5) OVER (ORDER BY id \
                 ROWS BETWEEN 2 PRECEDING AND CURRENT ROW)) FROM t WHERE g = 'a' ORDER BY id",
                id_rows(1, &["1.0", "1.0", "2.0", "3.0", "3.0", "4.0"]),
            ),
            (
                "SELECT id, quote(median(x) OVER (ORDER BY id \
                 ROWS BETWEEN 1 FOLLOWING AND 1 FOLLOWING)) FROM t WHERE g = 'a' ORDER BY id",
                id_rows(1, &["2.0", "3.0", "4.0", "NULL", "10.0", "NULL"]),
            ),
            (
                "SELECT id, printf('%!.17g', percentile(x, 25) OVER (PARTITION BY g ORDER BY x \
                 RANGE BETWEEN 2 PRECEDING AND CURRENT ROW)) FROM t ORDER BY id",
                id_rows(
                    1,
                    &[
                        "1.0", "1.25", "1.5", "2.5", "0.0", "10.0", "5.0", "5.0", "1.0", "8.0",
                    ],
                ),
            ),
            (
                "SELECT id, printf('%!.17g', percentile_cont(x, 0.75) OVER (PARTITION BY g \
                 ORDER BY x GROUPS BETWEEN 1 PRECEDING AND 1 FOLLOWING)) FROM t ORDER BY id",
                id_rows(
                    1,
                    &[
                        "1.75", "2.5", "3.5", "7.0", "1.0", "8.5", "5.75", "5.75", "5.0", "6.5",
                    ],
                ),
            ),
            (
                "SELECT id, printf('%!.17g', median(x) OVER (PARTITION BY g ORDER BY id \
                 ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING EXCLUDE CURRENT ROW)) \
                 FROM t ORDER BY id",
                id_rows(
                    1,
                    &[
                        "3.5", "3.5", "3.0", "2.5", "3.0", "2.5", "5.0", "5.0", "5.0", "5.0",
                    ],
                ),
            ),
            (
                "SELECT id, printf('%!.17g', median(x) OVER (ORDER BY id \
                 ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)) FROM t WHERE g = 'b' ORDER BY id",
                id_rows(7, &["5.0", "5.0", "3.0", "4.5"]),
            ),
            (
                "SELECT id, printf('%!.17g', median(x) OVER w), \
                 printf('%!.17g', percentile_disc(x, 0.9) OVER w) \
                 FROM t WHERE g = 'b' WINDOW w AS (ORDER BY id) ORDER BY id",
                (7..=10)
                    .map(|id| vec![id.to_string(), "'5.0'".to_owned(), "'5.0'".to_owned()])
                    .collect(),
            ),
            (
                "SELECT printf('%!.17g', median(x)), printf('%!.17g', percentile(x, 40)) FROM t",
                vec![vec!["'4.0'".to_owned(), "'3.2'".to_owned()]],
            ),
            (
                "SELECT printf('%!.17g', percentile_cont(v, 0.3)), printf('%!.17g', median(w)), \
                 quote(median(z)) FROM (SELECT 1.1 AS v, 1e-300 AS w, -1e308 AS z \
                 UNION ALL SELECT 2.2, 3e-300, 1e308 UNION ALL SELECT 3.3, NULL, NULL \
                 UNION ALL SELECT 4.4, NULL, NULL)",
                vec![vec![
                    "'2.09'".to_owned(),
                    "'2.0000000000000004e-300'".to_owned(),
                    "'9.0e+999'".to_owned(),
                ]],
            ),
            (
                "SELECT printf('%!.17g', median(v)), printf('%!.17g', percentile(v, 66.6)) \
                 FROM (SELECT 0.3 AS v UNION ALL SELECT 0.6 UNION ALL SELECT 0.9)",
                vec![vec!["'0.6'".to_owned(), "'0.6996'".to_owned()]],
            ),
        ];
        let errors = [
            (
                "SELECT id, percentile(x, id) OVER (ORDER BY id) FROM t",
                "the fraction argument to percentile() is not the same for all input rows",
            ),
            (
                "SELECT id, percentile_cont(x, 2) OVER () FROM t",
                "the fraction argument to percentile_cont() is not between 0.0 and 1.0",
            ),
            (
                "SELECT id, median(g) OVER () FROM t",
                "input to median() is not numeric",
            ),
            (
                "SELECT median(x, 1) OVER () FROM t",
                "wrong number of arguments to function median()",
            ),
        ];
        for file_backed in [false, true] {
            let dir = tempfile::tempdir().expect("tempdir");
            let (fconn, rconn) = if file_backed {
                let frank_path = dir.path().join("f.db").to_string_lossy().into_owned();
                (
                    Connection::open(&frank_path).await.expect("open frank"),
                    rusqlite::Connection::open(dir.path().join("r.db")).expect("open rusqlite"),
                )
            } else {
                (
                    Connection::open(":memory:").await.expect("open frank"),
                    rusqlite::Connection::open_in_memory().expect("open rusqlite"),
                )
            };
            for s in setup_sql {
                fconn
                    .execute(s)
                    .await
                    .unwrap_or_else(|e| panic!("frank `{s}`: {e}"));
                rconn
                    .execute_batch(s)
                    .unwrap_or_else(|e| panic!("rusqlite `{s}`: {e}"));
            }
            for (q, pinned) in &cases {
                match sqlite_rows(&rconn, q) {
                    Ok(stock) => assert_eq!(&stock, pinned, "stock answer: {q}"),
                    Err(e) => assert!(
                        e.contains("no such function"),
                        "the bundled stock can only lack the function: {q}: {e}"
                    ),
                }
                let frank = frank_rows(&fconn, q)
                    .await
                    .unwrap_or_else(|e| panic!("frank `{q}`: {e}"));
                assert_eq!(&frank, pinned, "bd-f9nrj (file_backed={file_backed}): {q}");
            }
            for (q, message) in errors {
                let stock_err = sqlite_rows(&rconn, q).expect_err("stock error");
                assert!(
                    stock_err.contains(message) || stock_err.contains("no such function"),
                    "stock error: {q}: {stock_err}"
                );
                let frank_err = frank_rows(&fconn, q).await.expect_err("frank error");
                assert!(
                    frank_err.contains(message),
                    "bd-f9nrj (file_backed={file_backed}): {q}: {frank_err}"
                );
            }
        }
    });
}
