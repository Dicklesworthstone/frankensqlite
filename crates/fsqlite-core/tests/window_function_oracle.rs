#![recursion_limit = "512"]

//! Differential oracle: window functions vs rusqlite (bundled SQLite 3.53). A
//! probe sweep found this surface stock-correct across 20 cases; this keeper
//! locks it in. Deterministic ORDER BY keys avoid tie-ordering ambiguity.
//!
//! Covers ranking (ROW_NUMBER/RANK/DENSE_RANK/NTILE), running aggregates over
//! ROWS and RANGE frames (including RANGE ties and UNBOUNDED FOLLOWING),
//! navigation (LAG/LEAD with offset+default, FIRST_VALUE/LAST_VALUE), PARTITION
//! BY, named WINDOW clauses, and a window function over a grouped aggregate.
//! The bd-row-number-join-kmqdn cases also cover unordered numbering and frame
//! clauses through the join and grouped-window fallbacks, in memory and on
//! disk, through both direct and prepared queries.
//! bd-3oyv2 covers subqueries over attached tables in window query filters,
//! projections, wrapped window expressions, and the final ordering.
//! bd-wincm: over a single table, every comparison in a window query ignored
//! the columns' types and collations.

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

async fn agree(sql: &str, msg: &str) {
    let f = Connection::open(":memory:").await.unwrap();
    let r = rusqlite::Connection::open_in_memory().unwrap();
    for s in SETUP {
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

const SETUP: &[&str] = &[
    "CREATE TABLE s(g TEXT, id INT, v INT)",
    "INSERT INTO s VALUES ('a',1,10),('a',2,20),('a',3,20),('a',4,40),('b',5,5),('b',6,15),('b',7,25)",
];

#[test]
fn ranking_functions() {
    asupersync::test_utils::run_test(|| async {
        agree(
            "SELECT id, row_number() OVER (ORDER BY id) FROM s ORDER BY id",
            "ROW_NUMBER",
        )
        .await;
        agree(
            "SELECT id, v, rank() OVER (ORDER BY v) FROM s ORDER BY id",
            "RANK with ties",
        )
        .await;
        agree(
            "SELECT id, v, dense_rank() OVER (ORDER BY v) FROM s ORDER BY id",
            "DENSE_RANK with ties",
        )
        .await;
        agree(
            "SELECT id, ntile(3) OVER (ORDER BY id) FROM s ORDER BY id",
            "NTILE(3)",
        )
        .await;
        agree(
            "SELECT g, id, v, rank() OVER (PARTITION BY g ORDER BY v DESC) FROM s ORDER BY g, id",
            "RANK partitioned",
        )
        .await;
    });
}

async fn row_number_queries_match_stock(queries: &[&str]) {
    queries_match_stock(SETUP, queries).await;
}

/// Each query gives stock's rows on `setup`'s tables, in memory and in a
/// file, run directly and prepared.
async fn queries_match_stock(setup: &[&str], queries: &[&str]) {
    let mut differences = Vec::new();
    for file_backed in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let (f, r) = if file_backed {
            (
                Connection::open(dir.path().join("frank.db").to_str().unwrap())
                    .await
                    .unwrap(),
                rusqlite::Connection::open(dir.path().join("stock.db")).unwrap(),
            )
        } else {
            (
                Connection::open(":memory:").await.unwrap(),
                rusqlite::Connection::open_in_memory().unwrap(),
            )
        };
        for sql in setup {
            f.execute(sql).await.unwrap();
            r.execute_batch(sql).unwrap();
        }
        for sql in queries {
            let expected = rq(&r, sql);
            for prepared in [false, true] {
                let rows = if prepared {
                    f.prepare(sql).await.unwrap().query().await
                } else {
                    f.query(sql).await
                }
                .unwrap_or_else(|error| panic!("{sql}: {error}"));
                let actual = rows
                    .iter()
                    .map(|row| row.values().iter().map(tag_f).collect::<Vec<_>>())
                    .collect::<Vec<_>>();
                if actual != expected {
                    differences.push(format!(
                        "file_backed={file_backed} prepared={prepared}: {sql}\n\
                         frank={actual:?}\nstock={expected:?}"
                    ));
                }
            }
        }
        f.close().await.unwrap();
    }
    assert!(differences.is_empty(), "{}", differences.join("\n"));
}

const NUMERIC_KEY_SETUP: &[&str] = &[
    "CREATE TABLE w(id INTEGER PRIMARY KEY, g INT, x REAL, n INT, m, t TEXT)",
    "INSERT INTO w VALUES \
     (1, 1, 2.5, 10, 1, 'b'), \
     (2, NULL, -0.0, 9007199254740993, 1.0, 'a'), \
     (3, 1, NULL, 9007199254740992, 2, NULL), \
     (4, -5, 0.0, -3, 1, 'c'), \
     (5, NULL, NULL, 10, 2.5, 'a'), \
     (6, 1, -2.5, NULL, 1.0, 'b'), \
     (7, 9007199254740993, 2.5, 7, 3, 'd'), \
     (8, 9007199254740992, 9e999, 7, 1, 'a'), \
     (9, -5, -9e999, -3, NULL, 'e'), \
     (10, 1, 2.5, 10, 2, 'b'), \
     (11, NULL, 0.0, 0, 1, NULL), \
     (12, -5, -0.0, 9007199254740993, 1.0, 'c'), \
     (13, 9007199254740992, -2.5, NULL, 2, 'a')",
];

/// bd-w4pr1.12 lever W1: window keys that are INTEGER, REAL or NULL sort as
/// packed numeric cells. Each query's result is fixed by its keys (ties are
/// broken by `id` or the function treats peers alike), so it must equal
/// stock's whatever the tie order. Negative cases a naive packing fails:
/// -0.0 and 0.0 are one partition and peers; 2^53 and 2^53 + 1 are two
/// partitions; NULL partition keys form one partition that sorts first;
/// NULLS FIRST / LAST hold under DESC; +-inf order at the ends. Controls:
/// a column holding 1 and 1.0 and a TEXT key take the general comparator.
#[test]
fn numeric_window_keys_match_stock() {
    asupersync::test_utils::run_test(|| async {
        queries_match_stock(
            NUMERIC_KEY_SETUP,
            &[
                "SELECT id, row_number() OVER (PARTITION BY g ORDER BY x, id) FROM w ORDER BY id",
                "SELECT id, rank() OVER (PARTITION BY g ORDER BY x DESC NULLS FIRST) FROM w ORDER BY id",
                "SELECT id, rank() OVER (PARTITION BY g ORDER BY x DESC) FROM w ORDER BY id",
                "SELECT id, dense_rank() OVER (ORDER BY x NULLS LAST) FROM w ORDER BY id",
                "SELECT id, dense_rank() OVER (ORDER BY x ASC NULLS LAST, n DESC NULLS FIRST) FROM w ORDER BY id",
                "SELECT id, rank() OVER (ORDER BY g DESC, x) FROM w ORDER BY id",
                "SELECT id, count(*) OVER (PARTITION BY x) FROM w ORDER BY id",
                "SELECT id, count(*) OVER (PARTITION BY n), count(*) OVER (PARTITION BY g) FROM w ORDER BY id",
                "SELECT id, sum(id) OVER (PARTITION BY g) FROM w ORDER BY id",
                "SELECT id, sum(id) OVER (PARTITION BY g, n ORDER BY x, id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM w ORDER BY id",
                "SELECT id, sum(id) OVER (ORDER BY x RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM w ORDER BY id",
                "SELECT id, lag(id) OVER (PARTITION BY g ORDER BY x DESC, id), lead(id) OVER (PARTITION BY g ORDER BY x DESC, id) FROM w ORDER BY id",
                "SELECT id, row_number() OVER (PARTITION BY g % 3 ORDER BY x * 2, n, id) FROM w ORDER BY id",
                "SELECT id, row_number() OVER (PARTITION BY g, n ORDER BY x DESC NULLS LAST, id DESC) FROM w ORDER BY id",
                "SELECT id, rank() OVER (ORDER BY m) FROM w ORDER BY id",
                "SELECT id, rank() OVER (PARTITION BY m ORDER BY x) FROM w ORDER BY id",
                "SELECT id, rank() OVER (PARTITION BY g ORDER BY t) FROM w ORDER BY id",
                "SELECT sum(rn) FROM (SELECT row_number() OVER (PARTITION BY g ORDER BY x, id) rn FROM w)",
            ],
        )
        .await;
    });
}

/// `sum(n = '3') OVER ()` counted no row, and a FILTER on a NOCASE column
/// missed the rows in the other case; a join of the same table was right.
#[test]
fn comparisons_in_window_queries_use_column_types_and_collations() {
    asupersync::test_utils::run_test(|| async {
        let setup = [
            "CREATE TABLE t(id INTEGER PRIMARY KEY, n INT, r REAL, c TEXT, d TEXT COLLATE NOCASE, \
             x, v TEXT GENERATED ALWAYS AS (n) VIRTUAL)",
            "INSERT INTO t VALUES (1, 3, 3.0, '3', 'A', '3'), (2, 3, 1.5, 'B', 'b', 3), \
             (3, 6, 2.0, 'x', 'B', x'33'), (4, 6, NULL, '06', 'a', NULL), \
             (5, NULL, 0.0, 'a', 'b', 6)",
        ];
        let mut queries = Vec::new();
        for test in [
            "n = '3'",
            "'3' = n",
            "r = '3'",
            "c = 3",
            "c > 10",
            "x = 3",
            "x = '3'",
            "v = 3",
            "id < '3'",
            "rowid = '2'",
            "n = c",
            "x = c",
            "x = n",
            "n IN ('3', '6')",
            "n BETWEEN '2' AND '5'",
            "d = 'B'",
            "d < 'B'",
            "d IN ('B', 'q')",
            "c = d",
            "d = c",
            "d COLLATE BINARY = 'B'",
            "+n = '3'",
            "CAST(n AS TEXT) = 3",
            "CASE n WHEN '3' THEN 1 ELSE 0 END",
            "CASE d WHEN 'B' THEN 1 ELSE 0 END",
            "n IS NOT DISTINCT FROM '3'",
            "nullif(d, 'B') IS NULL",
            "max(d, 'b') = 'B'",
        ] {
            queries.extend([
                format!("SELECT id, count(*) FILTER (WHERE {test}) OVER () FROM t ORDER BY id"),
                format!("SELECT id, sum({test}) OVER (ORDER BY id) FROM t ORDER BY id"),
                format!("SELECT id, count(*) OVER (PARTITION BY {test}) FROM t ORDER BY id"),
                format!("SELECT id, rank() OVER (ORDER BY {test}) FROM t ORDER BY id"),
                format!("SELECT id, {test}, row_number() OVER (ORDER BY id) FROM t ORDER BY id"),
                format!("SELECT id, ({test}) + count(*) OVER () FROM t ORDER BY {test}, id"),
            ]);
        }
        let queries: Vec<&str> = queries.iter().map(String::as_str).collect();
        queries_match_stock(&setup, &queries).await;
    });
}

#[test]
fn row_number_without_order_matches_stock() {
    asupersync::test_utils::run_test(|| async {
        // Numbering within an unordered partition may follow any input order.
        // Sort by the assigned number so these comparisons do not prescribe a
        // join plan or a tie order; the numbers must still be 1 through N.
        row_number_queries_match_stock(&[
            "SELECT row_number() OVER () AS n FROM s ORDER BY n",
            "SELECT row_number() OVER () AS n FROM s a JOIN s b ON a.id = b.id ORDER BY n",
            "SELECT row_number() OVER () AS n FROM json_each('[10,20]') a JOIN s b ON a.key + 1 = b.id ORDER BY n",
            "SELECT 100 + row_number() OVER () AS n FROM s a JOIN s b ON a.id = b.id ORDER BY n",
            "SELECT a.g, row_number() OVER (PARTITION BY a.g) AS n FROM s a JOIN s b ON a.id = b.id ORDER BY a.g, n",
            "SELECT row_number() OVER () AS n FROM s a JOIN s b ON a.id = b.id GROUP BY a.g ORDER BY n",
            "SELECT 100 + row_number() OVER () AS n FROM s GROUP BY g ORDER BY n",
            "SELECT a.g, row_number() OVER (PARTITION BY a.g) AS n FROM s a JOIN s b ON a.id = b.id GROUP BY a.g, a.v ORDER BY a.g, n",
            "SELECT a.g, row_number() OVER w AS n FROM s a JOIN s b ON a.id = b.id WINDOW w AS (PARTITION BY a.g) ORDER BY a.g, n",
            "SELECT row_number() OVER () AS n FROM s a JOIN s b ON a.id = b.id WHERE a.id < 0 ORDER BY n",
            "SELECT row_number() OVER () AS n, count(*) OVER () AS total FROM s a JOIN s b ON a.id = b.id ORDER BY n",
        ])
        .await;
    });
}

#[test]
fn row_number_ignores_frame_matches_stock() {
    asupersync::test_utils::run_test(|| async {
        row_number_queries_match_stock(&[
            "SELECT row_number() OVER (ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) AS n FROM s a JOIN s b ON a.id = b.id ORDER BY n",
            "SELECT row_number() OVER (ROWS CURRENT ROW) AS n FROM s a JOIN s b ON a.id = b.id ORDER BY n",
            "SELECT row_number() OVER (ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS n FROM s a JOIN s b ON a.id = b.id ORDER BY n",
            "SELECT a.id, row_number() OVER (ORDER BY a.id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS n FROM s a JOIN s b ON a.id = b.id ORDER BY a.id",
            "SELECT a.id, row_number() OVER (ORDER BY a.id ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) AS n FROM s a JOIN s b ON a.id = b.id ORDER BY a.id",
            "SELECT a.id, row_number() OVER (ORDER BY a.id DESC ROWS CURRENT ROW) AS n FROM s a JOIN s b ON a.id = b.id ORDER BY a.id",
            "SELECT a.id, row_number() OVER (ORDER BY a.id RANGE CURRENT ROW EXCLUDE CURRENT ROW) AS n FROM s a JOIN s b ON a.id = b.id ORDER BY a.id",
            "SELECT row_number() OVER (ORDER BY a.v GROUPS BETWEEN 1 PRECEDING AND 1 FOLLOWING EXCLUDE GROUP) AS n FROM s a JOIN s b ON a.id = b.id ORDER BY n",
            "SELECT a.g, row_number() OVER (PARTITION BY a.g ROWS CURRENT ROW) AS n FROM s a JOIN s b ON a.id = b.id GROUP BY a.g, a.v ORDER BY a.g, n",
            "SELECT a.g, 100 + row_number() OVER (PARTITION BY a.g ORDER BY a.v ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING EXCLUDE TIES) AS n FROM s a JOIN s b ON a.id = b.id GROUP BY a.g, a.v ORDER BY a.g, n",
            "SELECT g, row_number() OVER (ORDER BY g ROWS CURRENT ROW) AS n FROM s GROUP BY g ORDER BY g",
        ])
        .await;
    });
}

struct RowNumberOverride {
    num_args: i32,
}

impl fsqlite_func::WindowFunction for RowNumberOverride {
    type State = i64;

    fn initial_state(&self) -> Self::State {
        0
    }

    fn step(&self, state: &mut Self::State, _args: &[SqliteValue]) -> fsqlite_error::Result<()> {
        *state += 1;
        Ok(())
    }

    fn inverse(&self, state: &mut Self::State, _args: &[SqliteValue]) -> fsqlite_error::Result<()> {
        *state -= 1;
        Ok(())
    }

    fn value(&self, state: &Self::State) -> fsqlite_error::Result<SqliteValue> {
        Ok(SqliteValue::Integer(100 + *state))
    }

    fn finalize(&self, state: Self::State) -> fsqlite_error::Result<SqliteValue> {
        Ok(SqliteValue::Integer(100 + state))
    }

    fn num_args(&self) -> i32 {
        self.num_args
    }

    fn name(&self) -> &'static str {
        "row_number"
    }
}

#[test]
fn row_number_custom_override_preserved() {
    asupersync::test_utils::run_test(|| async {
        for num_args in [0, -1] {
            let f = Connection::open(":memory:").await.unwrap();
            for sql in SETUP {
                f.execute(sql).await.unwrap();
            }
            f.register_window_function(RowNumberOverride { num_args });
            // An application function named row_number still uses its own
            // step/inverse/value callbacks and the SQL window frame.
            for (sql, value, count) in [
                (
                    "SELECT row_number() OVER () FROM s a JOIN s b ON a.id = b.id",
                    107,
                    7,
                ),
                (
                    "SELECT 1000 + row_number() OVER () FROM s a JOIN s b ON a.id = b.id",
                    1107,
                    7,
                ),
                (
                    "SELECT row_number() OVER (ORDER BY a.id ROWS CURRENT ROW) FROM s a JOIN s b ON a.id = b.id",
                    101,
                    7,
                ),
                (
                    "SELECT row_number() OVER () FROM s a JOIN s b ON a.id = b.id GROUP BY a.g",
                    102,
                    2,
                ),
                (
                    "SELECT 1000 + row_number() OVER (ORDER BY a.g ROWS CURRENT ROW) FROM s a JOIN s b ON a.id = b.id GROUP BY a.g",
                    1101,
                    2,
                ),
                (
                    "SELECT row_number() FILTER (WHERE a.v > 20) OVER () FROM s a JOIN s b ON a.id = b.id",
                    102,
                    7,
                ),
            ] {
                for prepared in [false, true] {
                    let rows = if prepared {
                        f.prepare(sql).await.unwrap().query().await
                    } else {
                        f.query(sql).await
                    }
                    .unwrap_or_else(|error| panic!("{sql}: {error}"));
                    let actual = rows
                        .iter()
                        .map(|row| row.values().to_vec())
                        .collect::<Vec<_>>();
                    assert_eq!(
                        actual,
                        vec![vec![SqliteValue::Integer(value)]; count],
                        "num_args={num_args} prepared={prepared}: {sql}"
                    );
                }
            }
            f.close().await.unwrap();
        }
    });
}

#[test]
fn running_frames() {
    asupersync::test_utils::run_test(|| async {
        agree(
            "SELECT id, sum(v) OVER (ORDER BY id) FROM s ORDER BY id",
            "default running sum",
        )
        .await;
        agree("SELECT id, sum(v) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM s ORDER BY id", "ROWS 1 preceding").await;
        agree("SELECT id, v, sum(v) OVER (ORDER BY v RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM s ORDER BY id", "RANGE with ties").await;
        agree("SELECT id, sum(v) OVER (ORDER BY id ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) FROM s ORDER BY id", "ROWS unbounded following").await;
    });
}

#[test]
fn navigation_functions() {
    asupersync::test_utils::run_test(|| async {
        agree(
            "SELECT id, lag(v) OVER (ORDER BY id) FROM s ORDER BY id",
            "LAG",
        )
        .await;
        agree(
            "SELECT id, lag(v, 1, -1) OVER (ORDER BY id) FROM s ORDER BY id",
            "LAG with offset+default",
        )
        .await;
        agree(
            "SELECT id, lead(v) OVER (ORDER BY id) FROM s ORDER BY id",
            "LEAD",
        )
        .await;
        agree(
            "SELECT id, lead(v, 2) OVER (ORDER BY id) FROM s ORDER BY id",
            "LEAD offset 2",
        )
        .await;
        agree(
            "SELECT id, first_value(v) OVER (PARTITION BY g ORDER BY id) FROM s ORDER BY id",
            "FIRST_VALUE",
        )
        .await;
        agree("SELECT id, last_value(v) OVER (PARTITION BY g ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) FROM s ORDER BY id", "LAST_VALUE full frame").await;
    });
}

/// bd-w4pr1.12: partitions are the runs of rows whose PARTITION BY keys
/// compare equal after the sort. The rows arrive with their partitions
/// interleaved; the keys mix storage classes (1 and 1.0 are one partition,
/// '1' and x'31' are two more, NULLs are one), a NOCASE column folds case,
/// and an explicit COLLATE BINARY splits what NOCASE joined. A partition
/// builder that only looked at neighbouring input rows, or that compared keys
/// byte for byte, would number these differently from stock.
const PARTITION_KEY_SETUP: &[&str] = &[
    "CREATE TABLE p(id INTEGER PRIMARY KEY, k, n TEXT COLLATE NOCASE, o INT, v INT)",
    "INSERT INTO p VALUES \
     (1, 1, 'Alice', 5, 10), (2, 'a', 'bob', 4, 20), (3, 1.0, 'alice', 3, 30), \
     (4, NULL, NULL, 2, 40), (5, '1', 'ALICE', 1, 50), (6, x'31', 'Bob', 9, 60), \
     (7, 2, 'carol', 8, 70), (8, 'A', NULL, 7, 80), (9, 2.5, 'alice', 6, 90), \
     (10, NULL, 'BOB', 5, 100), (11, 1, 'Carol', 4, 110), (12, 2.0, 'alice ', 3, 120), \
     (13, 'a', 'bob', 2, 130), (14, 1.0, 'dave', 1, 140), (15, x'31', 'Dave', 0, 150)",
    "CREATE TABLE q(id INTEGER PRIMARY KEY, a INT, b INT)",
    "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c WHERE x < 3000) \
     INSERT INTO q SELECT x, (x * 7919) % 1000, x % 7 FROM c",
];

const PARTITION_KEY_QUERIES: &[&str] = &[
    "SELECT id, row_number() OVER (PARTITION BY k ORDER BY o, id), count(*) OVER (PARTITION BY k) \
     FROM p ORDER BY id",
    "SELECT id, row_number() OVER (PARTITION BY n ORDER BY o, id), sum(v) OVER (PARTITION BY n) \
     FROM p ORDER BY id",
    "SELECT id, rank() OVER (PARTITION BY n COLLATE BINARY ORDER BY o), \
     dense_rank() OVER (PARTITION BY k, n ORDER BY o DESC) FROM p ORDER BY id",
    "SELECT id, sum(v) OVER (PARTITION BY k ORDER BY o, id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW), \
     first_value(id) OVER (PARTITION BY n ORDER BY o, id), \
     last_value(id) OVER (PARTITION BY k ORDER BY o, id \
       ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) FROM p ORDER BY id",
    "SELECT id, lag(id) OVER (PARTITION BY k ORDER BY o, id), \
     lead(v, 1, -1) OVER (PARTITION BY n ORDER BY o, id), \
     ntile(2) OVER (PARTITION BY k ORDER BY id) FROM p ORDER BY id",
    "SELECT id, row_number() OVER (PARTITION BY o % 3, k IS NULL ORDER BY id), \
     count(*) OVER (PARTITION BY typeof(k)) FROM p ORDER BY id",
    "SELECT id, row_number() OVER (PARTITION BY k ORDER BY id) FROM p WHERE k IS NOT NULL ORDER BY id",
    "SELECT id, count(*) OVER (PARTITION BY k) FROM p WHERE id > 100 ORDER BY id",
    // 1,000 partitions of three rows each.
    "SELECT count(*), sum(rn), max(rn), sum(rn * a) FROM \
     (SELECT a, row_number() OVER (PARTITION BY a ORDER BY b, id) rn FROM q)",
    "SELECT a, id, rank() OVER (PARTITION BY a ORDER BY b), sum(b) OVER (PARTITION BY a) \
     FROM q WHERE a IN (0, 1, 499, 998, 999) ORDER BY id",
    // Every row its own partition, and one partition for all.
    "SELECT sum(rn), sum(c) FROM \
     (SELECT row_number() OVER (PARTITION BY id ORDER BY a) rn, count(*) OVER (PARTITION BY 1) c FROM q)",
    // No outer ORDER BY: the rows come out in the window's own partition and
    // order (bd-w4pr1.12 takes that order from the window's sort). The keys
    // are unique within a partition, so the order has no ties to decide.
    "SELECT id, row_number() OVER (PARTITION BY o % 3 ORDER BY v DESC) FROM p",
    "SELECT a, id, rank() OVER (PARTITION BY a ORDER BY id DESC) FROM q WHERE a < 20",
    "SELECT id, n, row_number() OVER (PARTITION BY n ORDER BY id) FROM p",
    // Windows over grouped rows: 1,000 groups in 10 partitions, and the
    // mixed-class and NOCASE keys again, now as keys of groups.
    "SELECT a, count(*), row_number() OVER (PARTITION BY a % 10 ORDER BY sum(b) DESC, a), \
     sum(count(*)) OVER (PARTITION BY a % 10) FROM q GROUP BY a ORDER BY a LIMIT 40",
    "SELECT min(id), count(*), rank() OVER (PARTITION BY k IS NULL ORDER BY count(*) DESC), \
     sum(count(*)) OVER (PARTITION BY count(*)) FROM p GROUP BY k ORDER BY count(*), min(id)",
    "SELECT min(id), sum(v), row_number() OVER (PARTITION BY count(*) ORDER BY sum(v), min(id)) \
     FROM p GROUP BY n ORDER BY sum(v), min(id)",
];

#[test]
fn partitions_follow_key_comparison_not_input_order() {
    asupersync::test_utils::run_test(|| async {
        let f = Connection::open(":memory:").await.unwrap();
        let r = rusqlite::Connection::open_in_memory().unwrap();
        for sql in PARTITION_KEY_SETUP {
            f.execute(sql).await.unwrap();
            r.execute_batch(sql).unwrap();
        }
        for sql in PARTITION_KEY_QUERIES {
            let fr = fq(&f, sql).await;
            let rr = rq(&r, sql);
            assert!(!rr.is_empty() || sql.contains("id > 100"), "stock returned no rows: {sql}");
            assert_eq!(fr, rr, "sql   ={sql}\n  frank ={fr:?}\n  sqlite={rr:?}");
        }
    });
}

#[test]
fn partition_named_and_over_group() {
    asupersync::test_utils::run_test(|| async {
        agree(
            "SELECT g, id, row_number() OVER (PARTITION BY g ORDER BY id) FROM s ORDER BY g, id",
            "ROW_NUMBER partitioned",
        )
        .await;
        agree(
            "SELECT g, id, avg(v) OVER (PARTITION BY g ORDER BY id) FROM s ORDER BY g, id",
            "partitioned running avg",
        )
        .await;
        agree(
            "SELECT id, count(*) OVER (PARTITION BY g) FROM s ORDER BY id",
            "count(*) over partition",
        )
        .await;
        agree(
            "SELECT id, sum(v) OVER w, avg(v) OVER w FROM s WINDOW w AS (ORDER BY id) ORDER BY id",
            "named window",
        )
        .await;
        agree(
            "SELECT g, sum(v) tot, rank() OVER (ORDER BY sum(v) DESC) FROM s GROUP BY g ORDER BY g",
            "window over grouped aggregate",
        )
        .await;
    });
}

#[test]
fn attached_subqueries_with_windows_match_stock() {
    asupersync::test_utils::run_test(|| async {
        let mut differences = Vec::new();
        for file_backed in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let (f, r) = if file_backed {
                (
                    Connection::open(dir.path().join("frank.db").to_str().unwrap())
                        .await
                        .unwrap(),
                    rusqlite::Connection::open(dir.path().join("stock.db")).unwrap(),
                )
            } else {
                (
                    Connection::open(":memory:").await.unwrap(),
                    rusqlite::Connection::open_in_memory().unwrap(),
                )
            };
            let frank_aux = if file_backed {
                dir.path().join("frank_aux.db").to_str().unwrap().to_owned()
            } else {
                ":memory:".to_owned()
            };
            let stock_aux = if file_backed {
                dir.path().join("stock_aux.db").to_str().unwrap().to_owned()
            } else {
                ":memory:".to_owned()
            };
            f.execute_with_params("ATTACH ?1 AS aux", &[SqliteValue::Text(frank_aux.into())])
                .await
                .unwrap();
            r.execute("ATTACH ?1 AS aux", [stock_aux]).unwrap();
            for sql in SETUP.iter().copied().chain([
                "CREATE TABLE aux.u(z INTEGER)",
                "INSERT INTO aux.u VALUES (10),(20),(NULL)",
                "CREATE TABLE main.u(z INTEGER)",
                "INSERT INTO main.u VALUES (999)",
            ]) {
                f.execute(sql).await.unwrap();
                r.execute_batch(sql).unwrap();
            }
            for sql in [
                "SELECT id, row_number() OVER (ORDER BY id) FROM s WHERE v IN (SELECT z FROM aux.u) ORDER BY id",
                "SELECT id, row_number() OVER (ORDER BY id) FROM s WHERE v IN (SELECT z FROM aux.u WHERE z = s.v) ORDER BY id",
                "SELECT id, (SELECT max(z) FROM aux.u), row_number() OVER (ORDER BY id) FROM s ORDER BY id",
                "SELECT id, (SELECT max(z) FROM aux.u WHERE z <= s.v), row_number() OVER (ORDER BY id) FROM s ORDER BY id",
                "SELECT id, EXISTS (SELECT 1 FROM aux.u WHERE z = s.v), row_number() OVER (ORDER BY id) FROM s ORDER BY id",
                "SELECT id, v NOT IN (SELECT z FROM aux.u), row_number() OVER (ORDER BY id) FROM s ORDER BY id",
                "SELECT id, row_number() OVER (ORDER BY id) + (SELECT max(z) FROM aux.u WHERE z <= s.v) FROM s ORDER BY id",
                "SELECT id, row_number() OVER (ORDER BY id) FROM s ORDER BY (SELECT max(z) FROM aux.u WHERE z <= s.v), id",
                "SELECT id, row_number() OVER (ORDER BY id) FROM s WHERE EXISTS (SELECT 1 FROM aux.u WHERE z = s.v) ORDER BY id",
                "SELECT id, (SELECT max(z) FROM aux.u WHERE z > 1000), row_number() OVER (ORDER BY id) FROM s ORDER BY id",
                "SELECT u.z, (SELECT count(*) FROM main.s WHERE s.v = u.z), row_number() OVER (ORDER BY u.z) FROM aux.u AS u ORDER BY u.z",
                "SELECT u.z, row_number() OVER (ORDER BY u.z) FROM aux.u AS u WHERE EXISTS (SELECT 1 FROM main.s WHERE s.v = u.z) ORDER BY u.z",
            ] {
                let expected = rq(&r, sql);
                for prepared in [false, true] {
                    let result = if prepared {
                        match f.prepare(sql).await {
                            Ok(statement) => statement.query().await,
                            Err(error) => Err(error),
                        }
                    } else {
                        f.query(sql).await
                    };
                    match result {
                        Ok(rows) => {
                            let actual = rows
                                .iter()
                                .map(|row| row.values().iter().map(tag_f).collect::<Vec<_>>())
                                .collect::<Vec<_>>();
                            if actual != expected {
                                differences.push(format!(
                                    "file_backed={file_backed} prepared={prepared}: {sql}\nfrank={actual:?}\nstock={expected:?}"
                                ));
                            }
                        }
                        Err(error) => differences.push(format!(
                            "file_backed={file_backed} prepared={prepared}: {sql}\n{error}"
                        )),
                    }
                }
            }
            f.close().await.unwrap();
        }
        assert!(differences.is_empty(), "{}", differences.join("\n"));
    });
}

#[test]
fn attached_window_collations_use_the_source_schema() {
    asupersync::test_utils::run_test(|| async {
        let frank = Connection::open(":memory:").await.unwrap();
        let stock = rusqlite::Connection::open_in_memory().unwrap();
        for sql in [
            "ATTACH ':memory:' AS aux;",
            "CREATE TABLE main.u(z TEXT COLLATE BINARY);",
            "INSERT INTO main.u VALUES('unrelated');",
            "CREATE TABLE aux.u(z TEXT COLLATE NOCASE);",
            "INSERT INTO aux.u VALUES('b'),('a'),('A'),('c');",
        ] {
            frank.execute(sql).await.unwrap();
            stock.execute_batch(sql).unwrap();
        }
        // The scalar probe keeps execution on the mixed-schema path. The
        // attached column's NOCASE must win over same-named main.u metadata
        // for window peers, partitions, and the final ORDER BY.
        for sql in [
            "SELECT u.z,dense_rank() OVER(ORDER BY u.z),(SELECT count(*) FROM main.u) FROM aux.u AS u ORDER BY u.z COLLATE BINARY;",
            "SELECT u.z,count(*) OVER(PARTITION BY u.z),(SELECT count(*) FROM main.u) FROM aux.u AS u ORDER BY u.z COLLATE BINARY;",
            "SELECT u.z,rank() OVER(),(SELECT count(*) FROM main.u) FROM aux.u AS u ORDER BY u.z,u.rowid;",
        ] {
            let expected = rq(&stock, sql);
            assert_eq!(fq(&frank, sql).await, expected, "direct: {sql}");
            let prepared = frank.prepare(sql).await.unwrap();
            let actual = prepared
                .query()
                .await
                .unwrap()
                .iter()
                .map(|row| row.values().iter().map(tag_f).collect::<Vec<_>>())
                .collect::<Vec<_>>();
            assert_eq!(actual, expected, "prepared: {sql}");
        }
    });
}
