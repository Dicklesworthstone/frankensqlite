#![recursion_limit = "512"]

//! RANGE/GROUPS window-frame leaf-hunt (pane af49, 2026-08-21): frank vs
//! rusqlite over value-offset frames — RANGE BETWEEN N PRECEDING AND M
//! FOLLOWING (value-distance peer framing, distinct from ROWS row-count
//! framing), RANGE with CURRENT ROW peers and duplicate order keys, GROUPS
//! frames, and combinations with PARTITION BY. Full ordered result sets
//! compared. Pass = coverage keeper; a mismatch is a leaf divergence.

use fsqlite_core::connection::Connection;
use fsqlite_error::Result as FsqliteResult;
use fsqlite_func::WindowFunction;
use fsqlite_types::value::SqliteValue;

fn tag_f(v: &SqliteValue) -> String {
    match v {
        SqliteValue::Null => "NULL".to_owned(),
        SqliteValue::Integer(n) => format!("int:{n}"),
        SqliteValue::Float(f) => format!("real:{f}"),
        SqliteValue::Text(s) => format!("text:{s}"),
        SqliteValue::Blob(b) => format!("blob:{b:?}"),
    }
}
fn tag_r(v: &rusqlite::types::Value) -> String {
    match v {
        rusqlite::types::Value::Null => "NULL".to_owned(),
        rusqlite::types::Value::Integer(n) => format!("int:{n}"),
        rusqlite::types::Value::Real(f) => format!("real:{f}"),
        rusqlite::types::Value::Text(s) => format!("text:{s}"),
        rusqlite::types::Value::Blob(b) => format!("blob:{b:?}"),
    }
}

async fn fq(conn: &Connection, sql: &str) -> Vec<Vec<String>> {
    match conn.query(sql).await {
        Ok(rows) => rows
            .iter()
            .map(|r| r.values().iter().map(tag_f).collect())
            .collect(),
        Err(_) => vec![vec!["ERR".to_owned()]],
    }
}
fn rq(conn: &rusqlite::Connection, sql: &str) -> Vec<Vec<String>> {
    let Ok(mut st) = conn.prepare(sql) else {
        return vec![vec!["ERR".to_owned()]];
    };
    let n = st.column_count();
    match st.query_map([], |row| {
        Ok((0..n)
            .map(|i| tag_r(&row.get_unwrap::<_, rusqlite::types::Value>(i)))
            .collect::<Vec<_>>())
    }) {
        Ok(rows) => rows
            .collect::<Result<Vec<_>, _>>()
            .unwrap_or_else(|_| vec![vec!["ERR".to_owned()]]),
        Err(_) => vec![vec!["ERR".to_owned()]],
    }
}

#[test]
fn window_range_frames_match_rusqlite_oracle() {
    asupersync::test_utils::run_test(|| async {
        let f = Connection::open(":memory:").await.unwrap();
        let r = rusqlite::Connection::open_in_memory().unwrap();
        for s in [
            "CREATE TABLE w(id INTEGER PRIMARY KEY, k INTEGER, g TEXT, v INTEGER)",
            // duplicate k values create RANGE peers
            "INSERT INTO w VALUES (1,1,'a',10),(2,1,'a',20),(3,3,'a',30),(4,4,'a',40),\
             (5,4,'b',50),(6,7,'b',60),(7,8,'b',70),(8,10,'b',80)",
        ] {
            f.execute(s).await.unwrap();
            r.execute(s, []).unwrap();
        }

        let queries = [
            // value-offset RANGE frames
            "SELECT id, sum(v) OVER (ORDER BY k RANGE BETWEEN 2 PRECEDING AND 2 FOLLOWING) FROM w ORDER BY id",
            "SELECT id, count(*) OVER (ORDER BY k RANGE BETWEEN 1 PRECEDING AND CURRENT ROW) FROM w ORDER BY id",
            "SELECT id, avg(v) OVER (ORDER BY k RANGE BETWEEN CURRENT ROW AND 3 FOLLOWING) FROM w ORDER BY id",
            // RANGE CURRENT ROW = peer group (all rows with equal k)
            "SELECT id, k, sum(v) OVER (ORDER BY k RANGE CURRENT ROW) FROM w ORDER BY id",
            "SELECT id, k, count(*) OVER (ORDER BY k RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM w ORDER BY id",
            // RANGE with PARTITION
            "SELECT id, g, sum(v) OVER (PARTITION BY g ORDER BY k RANGE BETWEEN 1 PRECEDING AND 1 FOLLOWING) FROM w ORDER BY id",
            // GROUPS frames (peer-group offsets)
            "SELECT id, sum(v) OVER (ORDER BY k GROUPS BETWEEN 1 PRECEDING AND 1 FOLLOWING) FROM w ORDER BY id",
            "SELECT id, count(*) OVER (ORDER BY k GROUPS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) FROM w ORDER BY id",
            // RANGE with descending order
            "SELECT id, sum(v) OVER (ORDER BY k DESC RANGE BETWEEN 2 PRECEDING AND 2 FOLLOWING) FROM w ORDER BY id",
            // first/last value under a RANGE frame
            "SELECT id, first_value(v) OVER (ORDER BY k RANGE BETWEEN 2 PRECEDING AND 2 FOLLOWING), last_value(v) OVER (ORDER BY k RANGE BETWEEN 2 PRECEDING AND 2 FOLLOWING) FROM w ORDER BY id",
        ];

        let mut diffs = Vec::new();
        for q in queries {
            let fr = fq(&f, q).await;
            let rr = rq(&r, q);
            if fr != rr {
                diffs.push(format!("  `{q}`\n     frank= {fr:?}\n     stock= {rr:?}"));
            }
        }
        assert!(
            diffs.is_empty(),
            "{} RANGE/GROUPS window-frame divergence(s) vs rusqlite:\n{}",
            diffs.len(),
            diffs.join("\n")
        );
    });
}

#[derive(Debug, PartialEq, Eq)]
enum ExactOutcome {
    Rows(Vec<Vec<String>>),
    Err(String),
}

async fn fq_exact(conn: &Connection, sql: &str) -> ExactOutcome {
    match conn.query(sql).await {
        Ok(rows) => ExactOutcome::Rows(
            rows.iter()
                .map(|r| r.values().iter().map(tag_f).collect())
                .collect(),
        ),
        Err(err) => ExactOutcome::Err(err.to_string()),
    }
}

fn rq_exact(conn: &rusqlite::Connection, sql: &str) -> ExactOutcome {
    let mut st = match conn.prepare(sql) {
        Ok(st) => st,
        Err(err) => return ExactOutcome::Err(extract_rusqlite_message(&err)),
    };
    let n = st.column_count();
    let mapped = match st.query_map([], |row| {
        Ok((0..n)
            .map(|i| tag_r(&row.get_unwrap::<_, rusqlite::types::Value>(i)))
            .collect::<Vec<_>>())
    }) {
        Ok(rows) => rows,
        Err(err) => return ExactOutcome::Err(extract_rusqlite_message(&err)),
    };
    match mapped.collect::<Result<Vec<_>, _>>() {
        Ok(rows) => ExactOutcome::Rows(rows),
        Err(err) => ExactOutcome::Err(extract_rusqlite_message(&err)),
    }
}

fn extract_rusqlite_message(err: &rusqlite::Error) -> String {
    match err {
        rusqlite::Error::SqliteFailure(_, Some(msg))
        | rusqlite::Error::SqlInputError { msg, .. } => msg.clone(),
        other => other.to_string(),
    }
}

fn normalize_error_for_oracle(msg: &str) -> &str {
    msg.strip_prefix("function error: ").unwrap_or(msg)
}

async fn assert_exact_matches_rusqlite(
    f: &Connection,
    r: &rusqlite::Connection,
    mode: &str,
    queries: &[&str],
) {
    let mut diffs = Vec::new();
    for &q in queries {
        let fo = fq_exact(f, q).await;
        let ro = rq_exact(r, q);
        let matched = match (&fo, &ro) {
            (ExactOutcome::Rows(fr), ExactOutcome::Rows(rr)) => fr == rr,
            (ExactOutcome::Err(fe), ExactOutcome::Err(re)) => {
                normalize_error_for_oracle(fe) == normalize_error_for_oracle(re)
            }
            _ => false,
        };
        if !matched {
            diffs.push(format!("  [{mode}] `{q}`\n     frank= {fo:?}\n     stock= {ro:?}"));
        }
    }
    assert!(
        diffs.is_empty(),
        "{} window-frame offset divergence(s) vs rusqlite ({mode}):\n{}",
        diffs.len(),
        diffs.join("\n")
    );
}

struct CustomRankWindow;

impl WindowFunction for CustomRankWindow {
    type State = i64;

    fn initial_state(&self) -> Self::State {
        0
    }

    fn step(&self, state: &mut Self::State, _args: &[SqliteValue]) -> FsqliteResult<()> {
        *state += 1;
        Ok(())
    }

    fn inverse(&self, state: &mut Self::State, _args: &[SqliteValue]) -> FsqliteResult<()> {
        *state -= 1;
        Ok(())
    }

    fn value(&self, state: &Self::State) -> FsqliteResult<SqliteValue> {
        Ok(SqliteValue::Integer(*state))
    }

    fn finalize(&self, state: Self::State) -> FsqliteResult<SqliteValue> {
        Ok(SqliteValue::Integer(state))
    }

    fn num_args(&self) -> i32 {
        0
    }

    fn name(&self) -> &'static str {
        "rank"
    }
}

async fn setup_frame_offset_fixture(f: &Connection, r: &rusqlite::Connection) {
    for sql in [
        "CREATE TABLE n(id INTEGER PRIMARY KEY, g INTEGER, k INTEGER, v INTEGER)",
        "INSERT INTO n VALUES \
         (1,1,1,10),(2,1,1,20),(3,1,2,30),(4,1,3,40),(5,2,1,50),\
         (6,2,2,60),(7,2,2,70),(8,2,4,80),(9,3,1,90),(10,3,2,100),(11,3,2,110)",
        "CREATE TABLE empty_t(id INTEGER PRIMARY KEY, g INTEGER, v INTEGER)",
    ] {
        f.execute(sql).await.unwrap();
        r.execute(sql, []).unwrap();
    }
}

#[test]
fn ranking_window_functions_discard_frame_offsets_bd_mlzvi() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().unwrap();
        let f_path = dir.path().join("frank_mlzvi.db");
        let r_path = dir.path().join("stock_mlzvi.db");

        let modes = [
            (":memory:", ":memory:".to_owned(), ":memory:".to_owned()),
            (
                "file-backed",
                f_path.to_string_lossy().into_owned(),
                r_path.to_string_lossy().into_owned(),
            ),
        ];

        let ranking_calls = [
            "row_number()",
            "rank()",
            "dense_rank()",
            "percent_rank()",
            "cume_dist()",
            "ntile(2)",
            "lead(v)",
            "lag(v)",
        ];
        let invalid_frames = [
            "ROWS -1 PRECEDING",
            "ROWS 'x' PRECEDING",
            "ROWS abs(1) PRECEDING",
            "ROWS (SELECT 1) PRECEDING",
            "ROWS v PRECEDING",
            "ROWS BETWEEN CURRENT ROW AND -1 FOLLOWING",
            "RANGE BETWEEN -1 PRECEDING AND 'bad' FOLLOWING",
            "GROUPS BETWEEN -1 PRECEDING AND 'bad' FOLLOWING",
            "ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING",
            "ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING EXCLUDE CURRENT ROW",
        ];

        for (mode, fp, rp) in modes {
            let f = Connection::open(&fp).await.unwrap();
            let r = if rp == ":memory:" {
                rusqlite::Connection::open_in_memory().unwrap()
            } else {
                rusqlite::Connection::open(&rp).unwrap()
            };
            setup_frame_offset_fixture(&f, &r).await;

            let mut queries = Vec::new();
            // Every builtin ranking/navigation function across all invalid and
            // valid-sliding frames on the table path, wrapped expression path,
            // GROUP BY path, and FROM-less path.
            for call in ranking_calls {
                for frame in invalid_frames {
                    // Use a single ORDER BY term for RANGE so the compile-time
                    // "one ORDER BY expression" rule does not mask offset discard;
                    // use a composite key for ROWS/GROUPS to cover peer ties too.
                    let order_clause = if frame.starts_with("RANGE") {
                        "ORDER BY id"
                    } else {
                        "ORDER BY k, id"
                    };
                    queries.push(format!(
                        "SELECT id, {call} OVER ({order_clause} {frame}) FROM n ORDER BY id"
                    ));
                    queries.push(format!(
                        "SELECT id, coalesce({call} OVER ({order_clause} {frame}), -99) FROM n ORDER BY id"
                    ));
                }
                let gb_call = call.replace("(v)", "(sum(v))");
                for frame in [
                    "ROWS -1 PRECEDING",
                    "ROWS 'x' PRECEDING",
                    "ROWS abs(1) PRECEDING",
                    "ROWS (SELECT 1) PRECEDING",
                    "ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING",
                ] {
                    queries.push(format!(
                        "SELECT g, {gb_call} OVER (ORDER BY g {frame}) FROM n GROUP BY g ORDER BY g"
                    ));
                    queries.push(format!(
                        "SELECT g, coalesce({gb_call} OVER (ORDER BY g {frame}), -99) FROM n GROUP BY g ORDER BY g"
                    ));
                }
                let fromless_call = call.replace("(v)", "(42)");
                for frame in [
                    "ROWS -1 PRECEDING",
                    "ROWS 'x' PRECEDING",
                    "ROWS abs(1) PRECEDING",
                    "ROWS (SELECT 1) PRECEDING",
                    "ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING EXCLUDE CURRENT ROW",
                ] {
                    queries.push(format!("SELECT {fromless_call} OVER (ORDER BY 1 {frame})"));
                }
            }

            // ORDER BY window using a ranking builtin with invalid/non-constant offsets.
            queries.push(
                "SELECT id FROM n ORDER BY rank() OVER (ORDER BY k, id ROWS -1 PRECEDING), id"
                    .to_owned(),
            );
            queries.push(
                "SELECT id FROM n ORDER BY row_number() OVER (ORDER BY id ROWS nonexistent PRECEDING), id"
                    .to_owned(),
            );

            // Named window used only by ranking builtins succeeds; shared with
            // sum() must still fail with stock's exact offset error.
            for frame in [
                "ROWS -1 PRECEDING",
                "ROWS 'x' PRECEDING",
                "ROWS abs(1) PRECEDING",
                "ROWS v PRECEDING",
            ] {
                queries.push(format!(
                    "SELECT id, rank() OVER w, row_number() OVER w FROM n WINDOW w AS (ORDER BY k, id {frame}) ORDER BY id"
                ));
                queries.push(format!(
                    "SELECT id, rank() OVER w, sum(v) OVER w FROM n WINDOW w AS (ORDER BY k, id {frame}) ORDER BY id"
                ));
                queries.push(format!(
                    "SELECT g, rank() OVER w, sum(sum(v)) OVER w FROM n GROUP BY g WINDOW w AS (ORDER BY g {frame}) ORDER BY g"
                ));
            }

            // Frame-sensitive controls: first_value, last_value, nth_value, sum
            // must continue rejecting invalid/non-constant offsets with stock's
            // exact error message on both table and GROUP BY paths.
            for call in [
                "first_value(v)",
                "last_value(v)",
                "nth_value(v, 1)",
                "sum(v)",
            ] {
                for frame in [
                    "ROWS -1 PRECEDING",
                    "ROWS 'x' PRECEDING",
                    "ROWS abs(1) PRECEDING",
                    "ROWS v PRECEDING",
                    "ROWS 1.5 PRECEDING",
                    "ROWS BETWEEN CURRENT ROW AND -1 FOLLOWING",
                    "RANGE -1 PRECEDING",
                ] {
                    queries.push(format!(
                        "SELECT id, {call} OVER (ORDER BY id {frame}) FROM n ORDER BY id"
                    ));
                }
            }

            // Compile-time structural error: RANGE with offset requires exactly
            // one ORDER BY expression even for ranking builtins (sqlite3WindowUpdate).
            queries.push("SELECT rank() OVER (RANGE -1 PRECEDING) FROM n".to_owned());
            queries.push(
                "SELECT rank() OVER (ORDER BY k, id RANGE -1 PRECEDING) FROM n".to_owned(),
            );
            queries.push("SELECT rank() OVER (RANGE -1 PRECEDING)".to_owned());

            let refs: Vec<&str> = queries.iter().map(String::as_str).collect();
            assert_exact_matches_rusqlite(&f, &r, mode, &refs).await;

            // Application window function registered under the builtin name
            // `"rank"` (`!is_builtin`) MUST keep its frame and reject invalid
            // offsets, matching SQLite's pointer-identity match in
            // `sqlite3WindowUpdate`.
            f.register_window_function(CustomRankWindow);
            let custom_err = f
                .query("SELECT rank() OVER (ORDER BY id ROWS -1 PRECEDING) FROM n ORDER BY id")
                .await
                .expect_err("custom window function named 'rank' must validate its frame offset");
            assert_eq!(
                normalize_error_for_oracle(&custom_err.to_string()),
                "frame starting offset must be a non-negative integer",
                "unexpected error for custom 'rank' window function ({mode})"
            );
            let custom_rows = f
                .query(
                    "SELECT id, rank() OVER (ORDER BY id ROWS BETWEEN CURRENT ROW AND CURRENT ROW) FROM n WHERE id <= 3 ORDER BY id",
                )
                .await
                .unwrap();
            let custom_vals: Vec<(i64, i64)> = custom_rows
                .iter()
                .map(|row| {
                    (
                        row.values()[0].to_integer(),
                        row.values()[1].to_integer(),
                    )
                })
                .collect();
            assert_eq!(
                custom_vals,
                vec![(1, 1), (2, 1), (3, 1)],
                "custom 'rank' window function must honor explicit CURRENT ROW frame ({mode})"
            );
            let custom_empty = f
                .query("SELECT rank() OVER (ORDER BY id ROWS -1 PRECEDING) FROM n WHERE 0")
                .await
                .unwrap();
            assert!(
                custom_empty.is_empty(),
                "custom 'rank' window function with WHERE 0 must defer offset error ({mode})"
            );
        }
    });
}

#[test]
fn window_frame_offset_errors_deferred_until_first_row_bd_30fvr() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().unwrap();
        let f_path = dir.path().join("frank_30fvr.db");
        let r_path = dir.path().join("stock_30fvr.db");

        let modes = [
            (":memory:", ":memory:".to_owned(), ":memory:".to_owned()),
            (
                "file-backed",
                f_path.to_string_lossy().into_owned(),
                r_path.to_string_lossy().into_owned(),
            ),
        ];

        let queries = [
            // Table path: WHERE 0 and empty table defer invalid offsets.
            "SELECT sum(v) OVER (ORDER BY id ROWS BETWEEN -1 PRECEDING AND CURRENT ROW) FROM n WHERE 0",
            "SELECT sum(v) OVER (ORDER BY id ROWS BETWEEN 'a' PRECEDING AND CURRENT ROW) FROM n WHERE 0",
            "SELECT sum(v) OVER (ORDER BY id ROWS BETWEEN abs(-1) PRECEDING AND CURRENT ROW) FROM n WHERE 0",
            "SELECT sum(v) OVER (ORDER BY id ROWS BETWEEN 1.5 PRECEDING AND CURRENT ROW) FROM n WHERE 0",
            "SELECT sum(v) OVER (ORDER BY id ROWS BETWEEN v PRECEDING AND CURRENT ROW) FROM n WHERE 0",
            "SELECT sum(v) OVER (ORDER BY id ROWS BETWEEN nonexistent PRECEDING AND CURRENT ROW) FROM n WHERE 0",
            "SELECT sum(v) OVER (ORDER BY id ROWS BETWEEN CURRENT ROW AND -1 FOLLOWING) FROM n WHERE 0",
            "SELECT sum(v) OVER (ORDER BY id RANGE BETWEEN -1 PRECEDING AND CURRENT ROW) FROM n WHERE 0",
            "SELECT sum(v) OVER (ORDER BY id GROUPS BETWEEN 'a' PRECEDING AND CURRENT ROW) FROM n WHERE 0",
            "SELECT first_value(v) OVER (ORDER BY id ROWS -1 PRECEDING) FROM n WHERE 0",
            "SELECT last_value(v) OVER (ORDER BY id ROWS -1 PRECEDING) FROM n WHERE 0",
            "SELECT nth_value(v, 1) OVER (ORDER BY id ROWS -1 PRECEDING) FROM n WHERE 0",
            "SELECT rank() OVER w, sum(v) OVER w FROM n WHERE 0 WINDOW w AS (ORDER BY id ROWS -1 PRECEDING)",
            "SELECT sum(v) OVER (ORDER BY id ROWS -1 PRECEDING) FROM empty_t",
            "SELECT 1 + sum(v) OVER (ORDER BY id ROWS -1 PRECEDING) FROM empty_t",
            // ORDER BY window with 0 input rows.
            "SELECT id FROM n WHERE 0 ORDER BY sum(v) OVER (ORDER BY id ROWS -1 PRECEDING)",
            "SELECT id FROM n WHERE 0 ORDER BY sum(v) OVER (ORDER BY id ROWS nonexistent PRECEDING)",
            // LIMIT 0 short-circuit on non-empty input (plain & grouped).
            "SELECT sum(v) OVER (ORDER BY id ROWS -1 PRECEDING) FROM n LIMIT 0",
            "SELECT sum(sum(v)) OVER (ORDER BY g ROWS -1 PRECEDING) FROM n GROUP BY g LIMIT 0",
            // Grouped window with 0 groups (WHERE 0, HAVING 0, empty table).
            "SELECT g, sum(sum(v)) OVER (ORDER BY g ROWS -1 PRECEDING) FROM n WHERE 0 GROUP BY g",
            "SELECT g, sum(sum(v)) OVER (ORDER BY g ROWS 'a' PRECEDING) FROM n GROUP BY g HAVING 0",
            "SELECT g, sum(sum(v)) OVER (ORDER BY g ROWS abs(-1) PRECEDING) FROM empty_t GROUP BY g",
            "SELECT g, rank() OVER w, sum(sum(v)) OVER w FROM n GROUP BY g HAVING 0 WINDOW w AS (ORDER BY g ROWS -1 PRECEDING)",
            // FROM-less window with 0 rows (WHERE 0, LIMIT 0, HAVING 0).
            "SELECT sum(1) OVER (ORDER BY 1 ROWS -1 PRECEDING) WHERE 0",
            "SELECT sum(1) OVER (ORDER BY 1 ROWS 'a' PRECEDING) WHERE 0",
            "SELECT sum(1) OVER (ORDER BY 1 ROWS abs(-1) PRECEDING) WHERE 0",
            "SELECT sum(1) OVER (ORDER BY 1 ROWS -1 PRECEDING) LIMIT 0",
            "SELECT sum(1) OVER (ORDER BY 1 ROWS -1 PRECEDING) GROUP BY 1 HAVING 0",
            // Positive control: FROM-less aggregate + WHERE 0 STILL produces 1 row,
            // so the window sees a row and MUST fail with stock's exact error.
            "SELECT sum(count(*)) OVER (ORDER BY 1 ROWS -1 PRECEDING) WHERE 0",
            // Structural compile-time check: RANGE with offset requires 1 ORDER BY
            // expression even when 0 rows reach the window.
            "SELECT sum(v) OVER (RANGE -1 PRECEDING) FROM n WHERE 0",
            "SELECT sum(v) OVER (RANGE -1 PRECEDING) FROM empty_t",
            "SELECT sum(v) OVER (RANGE -1 PRECEDING) FROM n LIMIT 0",
            "SELECT sum(sum(v)) OVER (RANGE -1 PRECEDING) FROM n WHERE 0 GROUP BY g",
            "SELECT sum(sum(v)) OVER (RANGE -1 PRECEDING) FROM n GROUP BY g HAVING 0",
            "SELECT sum(1) OVER (RANGE -1 PRECEDING) WHERE 0",
            "SELECT sum(1) OVER (RANGE -1 PRECEDING) LIMIT 0",
        ];

        for (mode, fp, rp) in modes {
            let f = Connection::open(&fp).await.unwrap();
            let r = if rp == ":memory:" {
                rusqlite::Connection::open_in_memory().unwrap()
            } else {
                rusqlite::Connection::open(&rp).unwrap()
            };
            setup_frame_offset_fixture(&f, &r).await;
            assert_exact_matches_rusqlite(&f, &r, mode, &queries).await;
        }
    });
}
