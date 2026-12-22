//! Seeded random comparison of joins, `GROUP BY` and `ORDER BY` against the
//! bundled SQLite, over columns that mix declared types and storage classes.
//! Every query runs with the vectorized route on and off, directly and as a
//! prepared statement (which has fast paths of its own), so a mismatch names
//! the routes that cause it.

use std::fmt::Write as _;

use asupersync::runtime::RuntimeBuilder;
use fsqlite::{Connection, SqliteValue};

const COLUMNS: [&str; 6] = ["i", "r", "t", "n", "b", "c"];
const TABLE_BODY: &str =
    "(id INTEGER PRIMARY KEY, i INTEGER, r REAL, t TEXT, n, b BLOB, c TEXT COLLATE NOCASE)";

/// Values whose equality, order or sum depends on affinity, storage class,
/// collation or the 2^53 boundary.
const POOL: [&str; 34] = [
    "NULL",
    "NULL",
    "0",
    "1",
    "1",
    "2",
    "-1",
    "1.0",
    "1.5",
    "2.0",
    "-0.0",
    "0.0",
    "'1'",
    "'01'",
    "'1.0'",
    "' 1'",
    "'1 '",
    "'a'",
    "'A'",
    "'b'",
    "''",
    "'1e0'",
    "x'31'",
    "x'61'",
    "x''",
    "9007199254740993",
    "9007199254740992.0",
    "9007199254740992",
    "9223372036854775807",
    "-9223372036854775808",
    "9.3e18",
    "'9007199254740993'",
    "'abc'",
    "'ABC'",
];
const SMALL_NUMBERS: [&str; 7] = ["0", "1", "2", "3", "NULL", "1.5", "-2"];

struct Rng(u64);

impl Rng {
    fn below(&mut self, n: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        usize::try_from((self.0 >> 11) % n as u64).unwrap()
    }

    fn pick<'a>(&mut self, items: &[&'a str]) -> &'a str {
        items[self.below(items.len())]
    }
}

fn real(value: f64) -> String {
    // -0.0 and 0.0 are the same SQL value; sums may differ in the last bits.
    if value == 0.0 {
        "r:0".to_owned()
    } else {
        format!("r:{value:.11e}")
    }
}

fn blob(bytes: &[u8]) -> String {
    bytes.iter().fold("b:".to_owned(), |mut out, byte| {
        let _ = write!(out, "{byte:02x}");
        out
    })
}

fn stock(conn: &rusqlite::Connection, sql: &str) -> Result<Vec<Vec<String>>, String> {
    use rusqlite::types::ValueRef;
    let mut stmt = conn.prepare(sql).map_err(|error| error.to_string())?;
    let width = stmt.column_count();
    let mut rows = stmt.query([]).map_err(|error| error.to_string())?;
    let mut out = Vec::new();
    while let Some(row) = rows.next().map_err(|error| error.to_string())? {
        out.push(
            (0..width)
                .map(|i| match row.get_ref(i).unwrap() {
                    ValueRef::Null => "null".to_owned(),
                    ValueRef::Integer(v) => format!("i:{v}"),
                    ValueRef::Real(v) => real(v),
                    ValueRef::Text(v) => format!("t:{}", String::from_utf8_lossy(v)),
                    ValueRef::Blob(v) => blob(v),
                })
                .collect(),
        );
    }
    Ok(out)
}

async fn ours(conn: &Connection, sql: &str, prepared: bool) -> Result<Vec<Vec<String>>, String> {
    let rows = if prepared {
        match conn.prepare(sql).await {
            Ok(statement) => statement.query().await,
            Err(error) => Err(error),
        }
    } else {
        conn.query(sql).await
    }
    .map_err(|error| error.to_string())?;
    Ok(rows
        .iter()
        .map(|row| {
            row.values()
                .iter()
                .map(|value| match value {
                    SqliteValue::Null => "null".to_owned(),
                    SqliteValue::Integer(v) => format!("i:{v}"),
                    SqliteValue::Float(v) => real(*v),
                    SqliteValue::Text(v) => format!("t:{}", String::from_utf8_lossy(v.as_bytes())),
                    SqliteValue::Blob(v) => blob(v.as_ref()),
                })
                .collect()
        })
        .collect())
}

/// The first column of this shape is the group key. Any member of the group may
/// supply it (`1` or `1.0`), so only the other columns are compared.
const KEYED_JOIN_GROUP: &str = "join_group_keyed";

/// `(shape, sql, whether the row order is fully determined)`.
fn query(rng: &mut Rng) -> (&'static str, String, bool) {
    let (x, y, z) = (rng.pick(&COLUMNS), rng.pick(&COLUMNS), rng.pick(&COLUMNS));
    let kind = if rng.below(2) == 0 {
        "JOIN"
    } else {
        "LEFT JOIN"
    };
    let agg = rng.pick(&[
        "count(*)",
        "count(v.r)",
        "sum(v.i)",
        "total(v.r)",
        "avg(v.i)",
        "min(v.n)",
        "max(v.n)",
        "min(v.t)",
        "max(v.c)",
    ]);
    let agg2 = rng.pick(&[
        "count(v.n)",
        "sum(v.q)",
        "avg(v.q)",
        "total(v.q)",
        "min(v.q)",
        "max(v.r)",
        "max(v.b)",
    ]);
    let desc = rng.pick(&["", " DESC"]);
    let left = if rng.below(4) == 0 { "id" } else { x };
    match rng.below(12) {
        0 => (
            "join_count",
            format!("SELECT count(*) FROM u JOIN v ON u.{x} = v.{y}"),
            true,
        ),
        1 => (
            "join_rows",
            format!(
                "SELECT u.id, v.id, u.{x}, v.{y} FROM u {kind} v ON u.{x} = v.{y} ORDER BY u.id, v.id"
            ),
            true,
        ),
        2 => (
            "join_two_keys",
            format!(
                "SELECT u.id, v.id FROM u {kind} v ON u.{x} = v.{y} AND u.{z} = v.{z} ORDER BY 1, 2"
            ),
            true,
        ),
        3 => (
            "join_residual",
            format!(
                "SELECT u.id, v.id FROM u {kind} v ON u.{x} = v.{y} AND u.id < v.id WHERE u.id > 1 ORDER BY 1, 2"
            ),
            true,
        ),
        4 => (
            "join_using",
            format!("SELECT u.id, v.id, {x} FROM u {kind} v USING ({x}) ORDER BY 1, 2"),
            true,
        ),
        5 => (
            "group",
            format!(
                "SELECT count(*), {agg}, {agg2}, min(v.id) AS m FROM v GROUP BY v.{x} ORDER BY m"
            ),
            true,
        ),
        6 => (
            "group_two",
            format!("SELECT {agg}, {agg2}, min(v.id) AS m FROM v GROUP BY v.{x}, v.{y} ORDER BY m"),
            true,
        ),
        7 => (
            "join_group",
            format!(
                "SELECT count(*), {agg}, min(v.id) AS m, min(u.id) AS k FROM u JOIN v ON u.{x} = v.{y} GROUP BY u.{z} ORDER BY k, m"
            ),
            false,
        ),
        8 => (
            "order",
            format!("SELECT id, {x}, {y} FROM v ORDER BY {x}{desc}, {y}, id"),
            true,
        ),
        9 => (
            "group_order_agg",
            format!(
                "SELECT {agg2} AS a, min(v.id) AS m FROM v GROUP BY v.{x} ORDER BY a{desc}, m LIMIT 4"
            ),
            true,
        ),
        10 => (
            "join_plain",
            format!("SELECT u.id, v.id, v.{z} FROM u {kind} v ON u.{left} = v.{y}"),
            false,
        ),
        _ => (
            KEYED_JOIN_GROUP,
            format!(
                "SELECT u.{z}, count(*){} FROM u JOIN v ON u.{left} = v.{y} GROUP BY u.{z}",
                rng.pick(&["", ", sum(v.q)"])
            ),
            false,
        ),
    }
}

/// Error texts may differ; whether the statement fails may not.
fn same(got: &Result<Vec<Vec<String>>, String>, want: &Result<Vec<Vec<String>>, String>) -> bool {
    match (got, want) {
        (Ok(got), Ok(want)) => got == want,
        (Err(_), Err(_)) => true,
        _ => false,
    }
}

async fn run(seeds: std::ops::Range<u64>, queries: usize) -> Vec<String> {
    let dir = tempfile::tempdir().unwrap();
    let mut failures = Vec::new();
    for seed in seeds {
        let mut rng = Rng(0x9E37_79B9_7F4A_7C15 ^ (seed + 1).wrapping_mul(0xD6E8_FEB8_6659_FD93));
        let mut setup = vec![
            "BEGIN".to_owned(),
            format!("CREATE TABLE u{TABLE_BODY}"),
            format!(
                "CREATE TABLE v{}",
                TABLE_BODY.replace("n, b", "n, q INTEGER, b")
            ),
        ];
        // Half the seeds draw each column from few values, so whole columns
        // keep one storage class and stay on the vectorized route.
        let narrow = seed % 2 == 0;
        let class = [rng.below(4), rng.below(4), rng.below(4)];
        let draw = |rng: &mut Rng, column: usize| -> &'static str {
            if !narrow {
                return rng.pick(&POOL);
            }
            match class[column % 3] {
                0 => rng.pick(&[
                    "1",
                    "2",
                    "3",
                    "NULL",
                    "9007199254740993",
                    "9007199254740992",
                ]),
                1 => rng.pick(&["'1'", "'01'", "'a'", "'A'", "'1.0'", "NULL"]),
                2 => rng.pick(&["1.0", "2.0", "1.5", "NULL", "9007199254740992.0"]),
                _ => rng.pick(&["x'31'", "x'61'", "x''", "NULL"]),
            }
        };
        for id in 1..=(4 + rng.below(9)) {
            let vals: Vec<_> = (0..6).map(|c| draw(&mut rng, c)).collect();
            setup.push(format!("INSERT INTO u VALUES({id}, {})", vals.join(", ")));
        }
        for id in 1..=(4 + rng.below(9)) {
            let mut vals: Vec<_> = (0..6).map(|c| draw(&mut rng, c + 1)).collect();
            vals.insert(4, rng.pick(&SMALL_NUMBERS));
            setup.push(format!("INSERT INTO v VALUES({id}, {})", vals.join(", ")));
        }
        setup.push("COMMIT".to_owned());
        if seed % 3 == 0 {
            for column in ["i", "r", "t", "n"] {
                setup.push(format!("CREATE INDEX v_{column} ON v({column})"));
            }
        }
        let oracle = rusqlite::Connection::open_in_memory().unwrap();
        // Memory and file databases choose between different routes.
        let path = if seed % 4 < 2 {
            ":memory:".to_owned()
        } else {
            dir.path()
                .join(format!("{seed}.db"))
                .to_string_lossy()
                .into_owned()
        };
        let conn = Connection::open(&path).await.unwrap();
        for sql in &setup {
            oracle.execute_batch(sql).unwrap();
            conn.execute(sql).await.unwrap();
        }
        for _ in 0..queries {
            let (shape, sql, ordered) = query(&mut rng);
            let mut want = stock(&oracle, &sql);
            let mut got = Vec::new();
            for vectorized in [true, false] {
                conn.set_vectorized_execution(vectorized);
                for prepared in [false, true] {
                    got.push(ours(&conn, &sql, prepared).await);
                }
            }
            for rows in std::iter::once(&mut want).chain(&mut got).flatten() {
                if shape == KEYED_JOIN_GROUP {
                    for row in rows.iter_mut() {
                        row.remove(0);
                    }
                }
                if !ordered {
                    rows.sort();
                }
            }
            let wrong: Vec<_> = [
                "vectorized",
                "vectorized+prepared",
                "scalar",
                "scalar+prepared",
            ]
            .into_iter()
            .zip(&got)
            .filter(|(_, rows)| !same(rows, &want))
            .collect();
            if !wrong.is_empty() {
                let routes = wrong.iter().map(|(route, _)| *route).collect::<Vec<_>>();
                failures.push(format!(
                    "{} {shape} seed={seed}: {sql}\n   stock: {want:?}\n   ours:  {:?}",
                    routes.join(","),
                    wrong[0].1
                ));
            }
        }
        conn.close().await.unwrap();
    }
    failures
}

#[test]
fn joins_groups_and_sorts_match_sqlite_on_both_routes() {
    let seeds = std::env::var("FSQLITE_ROUTE_DIFF_SEEDS")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(60);
    let failures = RuntimeBuilder::current_thread()
        .build()
        .unwrap()
        .block_on(run(0..seeds, 40));
    let mut kinds = std::collections::BTreeMap::<String, (usize, &String)>::new();
    for failure in &failures {
        let kind = failure.split(' ').take(2).collect::<Vec<_>>().join(" ");
        kinds.entry(kind).or_insert((0, failure)).0 += 1;
    }
    for (kind, (count, first)) in &kinds {
        println!("{kind}: {count}\n  first: {first}");
    }
    assert!(
        failures.is_empty(),
        "{} queries differ from SQLite",
        failures.len()
    );
}

/// A batch indexes its rows with `u16`, and one key's rows always land in one
/// batch, so neither a frequent key nor a long result may depend on fitting.
#[test]
fn more_rows_than_one_batch_match_sqlite() {
    const SETUP: [&str; 4] = [
        "CREATE TABLE f(id INTEGER PRIMARY KEY, k INTEGER, price INTEGER)",
        "CREATE TABLE d(id INTEGER PRIMARY KEY, label TEXT)",
        "INSERT INTO d VALUES (1, 'one'), (2, 'two')",
        "INSERT INTO f VALUES (1, 1, 3)",
    ];
    const QUERIES: [&str; 6] = [
        "SELECT k, count(*), sum(price) FROM f GROUP BY k",
        "SELECT count(*), sum(price) FROM f",
        "SELECT price, count(*) FROM f GROUP BY price",
        "SELECT f.id, d.label FROM f JOIN d ON f.k = d.id ORDER BY f.id DESC",
        "SELECT f.id, d.label FROM d JOIN f ON f.k = d.id ORDER BY f.id DESC",
        "SELECT d.label, count(*) FROM f JOIN d ON f.k = d.id GROUP BY d.label",
    ];
    RuntimeBuilder::current_thread()
        .build()
        .unwrap()
        .block_on(async {
            let oracle = rusqlite::Connection::open_in_memory().unwrap();
            let conn = Connection::open(":memory:").await.unwrap();
            let mut setup = SETUP.map(String::from).to_vec();
            for doubling in 0..17 {
                let rows = 1 << doubling;
                setup.push(format!(
                    "INSERT INTO f SELECT id + {rows}, 1, (id * 7919) % 40009 FROM f"
                ));
            }
            for sql in &setup {
                oracle.execute_batch(sql).unwrap();
                conn.execute(sql).await.unwrap();
            }
            let mut failures = Vec::new();
            for sql in QUERIES {
                let want = stock(&oracle, sql);
                assert!(want.as_ref().is_ok_and(|rows| !rows.is_empty()), "{sql}");
                for (vectorized, memory_limit) in [(true, 0), (true, 1 << 20), (false, 0)] {
                    conn.set_vectorized_execution(vectorized);
                    conn.set_operator_memory_limit_bytes(memory_limit);
                    let got = ours(&conn, sql, false).await;
                    if !same(&got, &want) {
                        failures.push(format!(
                            "vectorized={vectorized}, memory_limit={memory_limit}: {sql}: {:?}",
                            got.map(|rows| rows.into_iter().take(3).collect::<Vec<_>>())
                        ));
                    }
                }
            }
            conn.close().await.unwrap();
            assert!(failures.is_empty(), "{}", failures.join("\n"));
        });
}

/// What the vectorized route must have done with a statement, so that the
/// comparison is about that route and not about the scalar one behind it.
enum Route {
    /// This vectorized operator ran.
    Ran(&'static str),
    /// It handed the statement to the scalar route for this reason.
    Declined(&'static str),
}

/// Groups that tie in the ORDER BY stay in key order, an index with a DESC
/// column gives the groups its own order (bd-gazf2), and a SUM that overflows
/// in a group past the LIMIT does not fail the statement (bd-7td98).
#[test]
fn group_order_and_late_overflows_match_sqlite() {
    const SETUP: [&str; 7] = [
        // 60 groups of two rows, first seen in another order than by key.
        "CREATE TABLE ties(id INTEGER PRIMARY KEY, g INTEGER, v INTEGER)",
        "WITH RECURSIVE c(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM c WHERE i < 120) \
         INSERT INTO ties SELECT i, (i * 37) % 60, i % 7 FROM c",
        "CREATE TABLE ix(k INTEGER, suffix TEXT)",
        "CREATE INDEX ix_desc ON ix(k, suffix DESC)",
        "INSERT INTO ix VALUES (1, 'a'), (1, 'z'), (1, NULL), (2, 'b'), (2, 'c')",
        "CREATE TABLE big(k INTEGER, n INTEGER)",
        "INSERT INTO big VALUES (3, 4611686018427387904), (1, 10), (3, 4611686018427387904), \
         (2, 20), (1, 11)",
    ];
    const AGGREGATE: Route = Route::Ran("vectorized_hash_aggregate");
    const OVERFLOW: Route = Route::Declined("sum_overflow");
    // (query, its route, whether SQLite refuses it)
    const QUERIES: [(&str, Route, bool); 9] = [
        (
            "SELECT g, count(*) FROM ties GROUP BY g ORDER BY count(*)",
            AGGREGATE,
            false,
        ),
        (
            "SELECT g, count(*) FROM ties GROUP BY g ORDER BY count(*) LIMIT 5",
            AGGREGATE,
            false,
        ),
        (
            "SELECT g, sum(v) FROM ties GROUP BY g ORDER BY sum(v)",
            AGGREGATE,
            false,
        ),
        (
            "SELECT a.g, count(*) FROM ties a JOIN ties b ON a.id = b.id GROUP BY a.g \
             ORDER BY count(*)",
            AGGREGATE,
            false,
        ),
        (
            "SELECT a.v, a.id FROM ties a JOIN ties b ON a.id = b.id ORDER BY a.v",
            Route::Ran("vectorized_sort"),
            false,
        ),
        (
            "SELECT k, suffix, count(*) FROM ix GROUP BY k, suffix",
            Route::Declined("index_group_order"),
            false,
        ),
        (
            "SELECT k, sum(n) FROM big GROUP BY k LIMIT 2",
            OVERFLOW,
            false,
        ),
        (
            "SELECT k, sum(n) FROM big GROUP BY k LIMIT 3",
            OVERFLOW,
            true,
        ),
        ("SELECT k, sum(n) FROM big GROUP BY k", OVERFLOW, true),
    ];
    RuntimeBuilder::current_thread()
        .build()
        .unwrap()
        .block_on(async {
            let oracle = rusqlite::Connection::open_in_memory().unwrap();
            let conn = Connection::open(":memory:").await.unwrap();
            for sql in SETUP {
                oracle.execute_batch(sql).unwrap();
                conn.execute(sql).await.unwrap();
            }
            let mut failures = Vec::new();
            for (sql, route, refused) in QUERIES {
                let want = stock(&oracle, sql);
                assert_eq!(want.is_err(), refused, "{sql}: {want:?}");
                for vectorized in [true, false] {
                    conn.set_vectorized_execution(vectorized);
                    let got = ours(&conn, sql, false).await;
                    if !same(&got, &want) {
                        failures.push(format!(
                            "vectorized={vectorized}: {sql}\n   stock: {want:?}\n   ours:  {got:?}"
                        ));
                    }
                    if !vectorized {
                        continue;
                    }
                    let report = conn.last_execution_route().expect("route report");
                    let taken = match route {
                        Route::Ran(operator) => report
                            .vectorized_operators
                            .iter()
                            .any(|ran| ran == operator),
                        Route::Declined(reason) => {
                            report.fallback_reason.as_deref() == Some(reason)
                        }
                    };
                    if !taken {
                        failures.push(format!("{sql}: another route ran: {report:?}"));
                    }
                }
            }
            conn.close().await.unwrap();
            assert!(failures.is_empty(), "{}", failures.join("\n"));
        });
}
