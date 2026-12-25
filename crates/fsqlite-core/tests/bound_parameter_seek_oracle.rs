#![recursion_limit = "512"]

//! A bound parameter reaches the same seek as the literal it stands for.
//!
//! Several access paths took integer literals only: `id > 100 AND n <> 3` sought its first row,
//! while `id > ?1 AND n <> 3`, the form every driver sends, read the whole table. So did the
//! keyset page (`id < ?1 AND .. ORDER BY id DESC LIMIT 20`), aggregates, a lone `max(id)`,
//! `id IN (?1, ?2)` under an aggregate, a join driven by a rowid range, and a scalar subquery.
//!
//! Each statement here runs with every storage class bound to its bounds and must answer as stock
//! SQLite does, with parameters and with the same values written as literals. Its program must
//! position its cursors as listed, in both forms, and a narrow range must cost a small fixed number
//! of opcodes in a large table. The profile counters are process-global, so the tests take turns.

use fsqlite_core::connection::{
    Connection, hot_path_profile_snapshot, reset_hot_path_profile, set_hot_path_profile_enabled,
};
use fsqlite_types::value::SqliteValue;

static SERIAL: std::sync::Mutex<()> = std::sync::Mutex::new(());

fn serial() -> std::sync::MutexGuard<'static, ()> {
    SERIAL
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

struct Case {
    /// `?1` .. `?N` are the bounds.
    sql: &'static str,
    /// The opcodes that position a cursor, in program order, then `+stop` for each comparison that
    /// directly follows a rowid read and leaves the walk.
    plan: &'static str,
    /// Integer bounds that admit only a few rows of a large table. Their number is N.
    narrow: &'static [i64],
    /// Whether stock may visit the rows in another order.
    any_order: bool,
}

const fn case(sql: &'static str, plan: &'static str, narrow: &'static [i64]) -> Case {
    Case {
        sql,
        plan,
        narrow,
        any_order: false,
    }
}

const fn join(sql: &'static str, plan: &'static str, narrow: &'static [i64]) -> Case {
    Case {
        sql,
        plan,
        narrow,
        any_order: true,
    }
}

/// Rows of the table the opcodes are counted on. Reading them all takes several opcodes each.
const LARGE: i64 = 4_000;
/// The most opcodes a narrow statement may run on it.
const MAX_OPCODES: u64 = 2_000;

const CASES: &[Case] = &[
    // The rowid range beside a term no index serves.
    case(
        "SELECT id, s FROM t WHERE id > ?1 AND n <> 3",
        "SeekGT",
        &[3_980],
    ),
    case(
        "SELECT id, s FROM t WHERE id >= ?1 AND id < ?2 AND n <> 3",
        "SeekGE +stop",
        &[100, 120],
    ),
    case(
        "SELECT id, s FROM t WHERE id BETWEEN ?1 AND ?2 AND n <> 3",
        "SeekGE +stop",
        &[100, 120],
    ),
    case(
        "SELECT id, s FROM t WHERE ?1 < id AND n <> 3 AND ?2 >= id",
        "SeekGT +stop",
        &[100, 120],
    ),
    case(
        "SELECT id, s FROM t WHERE id > ?1 + 1 AND n <> 3",
        "SeekGT",
        &[3_980],
    ),
    // Keyset pages.
    case(
        "SELECT id, s FROM t WHERE id > ?1 AND n <> 3 ORDER BY id LIMIT 7",
        "SeekGT",
        &[2_000],
    ),
    case(
        "SELECT id, s FROM t WHERE id < ?1 AND n <> 3 ORDER BY id DESC LIMIT 7",
        "SeekLT",
        &[2_000],
    ),
    case(
        "SELECT id, s FROM t WHERE id > ?1 AND id <= ?2 AND n <> 3 ORDER BY id DESC",
        "SeekLE +stop",
        &[2_000, 2_020],
    ),
    // Aggregates over the range.
    case(
        "SELECT count(*), sum(n), group_concat(id) FROM t WHERE id > ?1 AND n <> 3",
        "SeekGT",
        &[3_980],
    ),
    case(
        "SELECT count(*), sum(n) FROM t WHERE id BETWEEN ?1 AND ?2 AND n <> 3",
        "SeekGE +stop",
        &[100, 120],
    ),
    case(
        "SELECT max(id) FROM t WHERE id < ?1 AND n = 2",
        "SeekLT",
        &[2_000],
    ),
    case(
        "SELECT min(id) FROM t WHERE id > ?1 AND n = 2",
        "SeekGT",
        &[2_000],
    ),
    case(
        "SELECT max(id) FROM t WHERE id > ?1 AND id < ?2 AND n = 2",
        "SeekLT +stop",
        &[2_000, 2_020],
    ),
    // An index equality whose entries the rowid bounds cut short. The row at the bound itself is
    // left to the filter.
    case(
        "SELECT id, s FROM t WHERE a = 5 AND id > ?1",
        "SeekGE SeekRowid",
        &[3_900],
    ),
    case(
        "SELECT id, s FROM t WHERE a = 5 AND id > ?1 AND id <= ?2 AND n <> 3",
        "SeekGE SeekRowid +stop",
        &[2_000, 2_400],
    ),
    case(
        "SELECT id FROM t WHERE a = 5 AND id < ?1 ORDER BY id DESC LIMIT 4",
        "SeekLE",
        &[2_000],
    ),
    case(
        "SELECT count(*) FROM t WHERE a = 5 AND id > ?1",
        "SeekGT",
        &[3_900],
    ),
    case(
        "SELECT count(*) FROM t WHERE a = 5 AND id >= ?1 AND id < ?2",
        "SeekGE",
        &[2_000, 2_400],
    ),
    case(
        "SELECT count(*), sum(n), group_concat(id) FROM t WHERE a = 5 AND id >= ?1 AND id < ?2",
        "SeekGE SeekRowid +stop",
        &[2_000, 2_400],
    ),
    case(
        "SELECT count(*), sum(n) FROM t WHERE a IN (3, 5) AND id > ?1 AND id <= ?2",
        "SeekGE SeekRowid SeekGE SeekRowid +stop +stop",
        &[2_000, 2_400],
    ),
    // Joins that the range drives.
    join(
        "SELECT t.id, i.w FROM t JOIN items i ON i.owner = t.id WHERE t.id > ?1",
        "SeekGT SeekGE SeekRowid",
        &[3_980],
    ),
    join(
        "SELECT t.id, i.w FROM t JOIN items i ON i.owner = t.id \
         WHERE t.id >= ?1 AND t.id < ?2 AND t.n <> 3",
        "SeekGE SeekGE SeekRowid",
        &[100, 120],
    ),
    join(
        "SELECT t.id, i.w FROM t JOIN items i ON i.owner = t.id WHERE t.id = ?1",
        "SeekRowid SeekGE SeekRowid",
        &[100],
    ),
    join(
        "SELECT count(*) FROM t JOIN items i ON i.owner = t.id WHERE t.id BETWEEN ?1 AND ?2",
        "SeekGE SeekGE",
        &[100, 120],
    ),
    join(
        "SELECT t.id, i.w FROM t LEFT JOIN items i ON i.owner = t.id WHERE t.id > ?1 AND t.n <> 3",
        "SeekGT SeekGE SeekRowid",
        &[3_980],
    ),
    // A scalar subquery, once per outer row.
    case(
        "SELECT k, (SELECT count(*) FROM t WHERE id > ?1 AND id < ?2 AND n = g.k) FROM g",
        "Rewind SeekGT +stop",
        &[100, 110],
    ),
    case(
        "SELECT k, (SELECT s FROM t WHERE id >= ?1 AND n = g.k LIMIT 1) FROM g WHERE k < 5",
        "Rewind SeekGE",
        &[2_000],
    ),
];

/// Lists of rowids under an aggregate. A literal list is unrolled and a bound one goes through a
/// probe set, so the two programs differ; neither may read the table from its start.
const ROWID_LISTS: &[Case] = &[
    case(
        "SELECT count(*), sum(n), group_concat(id) FROM t WHERE id IN (?1, ?2, 8)",
        "Rewind SeekRowid",
        &[100, 120],
    ),
    case(
        "SELECT count(*), sum(n) FROM t WHERE n <> 3 AND id IN (?1, ?2)",
        "Rewind SeekRowid",
        &[100, 120],
    ),
    case(
        "SELECT max(id), min(id) FROM t WHERE id = ?1 OR id = ?2",
        "Rewind SeekRowid",
        &[100, 120],
    ),
    case(
        "SELECT max(id) FROM t WHERE id IN (?1, ?2)",
        "Rewind SeekRowid",
        &[100, 120],
    ),
];

/// Every storage class, both ends of the rowids, numbers between two rowids and beyond all of them,
/// text that reads as a number and text that does not.
fn bound_values() -> Vec<SqliteValue> {
    let text = |s: &str| SqliteValue::Text(s.into());
    vec![
        SqliteValue::Null,
        SqliteValue::Integer(-3),
        SqliteValue::Integer(0),
        SqliteValue::Integer(100),
        SqliteValue::Integer(101),
        SqliteValue::Integer(i64::MIN),
        SqliteValue::Integer(i64::MAX),
        SqliteValue::Float(100.0),
        SqliteValue::Float(100.5),
        SqliteValue::Float(-0.5),
        SqliteValue::Float(1e300),
        SqliteValue::Float(-1e300),
        text("100"),
        text(" 7.5 "),
        text("x"),
        text(""),
        SqliteValue::Blob(vec![0x31, 0x30].into()),
    ]
}

fn literal(value: &SqliteValue) -> String {
    match value {
        SqliteValue::Null => "NULL".to_owned(),
        SqliteValue::Integer(n) => n.to_string(),
        SqliteValue::Float(f) => format!("{f:?}"),
        SqliteValue::Text(s) => format!("'{s}'"),
        SqliteValue::Blob(b) => format!(
            "X'{}'",
            b.iter().map(|x| format!("{x:02X}")).collect::<String>()
        ),
    }
}

fn with_literals(sql: &str, params: &[SqliteValue]) -> String {
    let mut sql = sql.to_owned();
    for (at, value) in params.iter().enumerate().rev() {
        sql = sql.replace(&format!("?{}", at + 1), &literal(value));
    }
    sql
}

fn to_rusqlite(value: &SqliteValue) -> rusqlite::types::Value {
    match value {
        SqliteValue::Null => rusqlite::types::Value::Null,
        SqliteValue::Integer(n) => rusqlite::types::Value::Integer(*n),
        SqliteValue::Float(f) => rusqlite::types::Value::Real(*f),
        SqliteValue::Text(s) => rusqlite::types::Value::Text(s.to_string()),
        SqliteValue::Blob(b) => rusqlite::types::Value::Blob(b.to_vec()),
    }
}

/// `t` has `rows` rows with gaps in their rowids, rowids below zero and both extremes; a third of
/// the rows of `items` name one of them.
fn schema(rows: i64) -> String {
    format!(
        "CREATE TABLE t(id INTEGER PRIMARY KEY, a INTEGER, n INTEGER, s TEXT);\
         WITH RECURSIVE c(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM c WHERE i < {rows}) \
         INSERT INTO t SELECT i, i % 20, CASE WHEN i % 11 = 0 THEN NULL ELSE i % 6 END, \
         'v' || (i % 9) FROM c WHERE i % 7 <> 0;\
         INSERT INTO t VALUES (-5, 5, 2, 'low'), (-1, 3, 4, 'low'), (0, 5, 0, 'zero');\
         INSERT INTO t VALUES (-9223372036854775807 - 1, 5, 2, 'first'), \
         (9223372036854775807, 5, 2, 'last');\
         CREATE INDEX t_a ON t(a);\
         CREATE TABLE u(id INTEGER PRIMARY KEY, a INTEGER, n INTEGER, s TEXT);\
         INSERT INTO u SELECT id, a, n, s FROM t;\
         CREATE INDEX u_an ON u(a, n);\
         CREATE TABLE items(id INTEGER PRIMARY KEY, owner INTEGER, w INTEGER);\
         WITH RECURSIVE c(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM c WHERE i < {rows}) \
         INSERT INTO items SELECT i, CASE i % 3 WHEN 0 THEN i WHEN 1 THEN i / 2 ELSE -i END, i % 13 \
         FROM c;\
         CREATE INDEX items_owner ON items(owner);\
         CREATE TABLE g(k INTEGER);\
         INSERT INTO g VALUES (0), (1), (2), (3), (4), (5), (NULL);"
    )
}

/// Ours is a file database: a join in memory runs outside the program.
async fn open_both(rows: i64) -> (Connection, rusqlite::Connection, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("seek.db");
    let ours = Connection::open(path.to_str().expect("utf-8 path"))
        .await
        .expect("open");
    let stock = rusqlite::Connection::open_in_memory().expect("stock open");
    let schema = schema(rows);
    ours.execute("PRAGMA synchronous = OFF")
        .await
        .expect("synchronous");
    ours.execute_batch(&schema).await.expect("schema");
    stock.execute_batch(&schema).expect("stock schema");
    (ours, stock, dir)
}

/// The rows as literals, or the error.
async fn our_rows(conn: &Connection, sql: &str, params: &[SqliteValue]) -> Vec<String> {
    match conn.query_with_params(sql, params).await {
        Ok(rows) => rows
            .iter()
            .map(|row| {
                row.values()
                    .iter()
                    .map(literal)
                    .collect::<Vec<_>>()
                    .join("|")
            })
            .collect(),
        Err(error) => vec![format!("error: {error}")],
    }
}

fn stock_rows(conn: &rusqlite::Connection, sql: &str, params: &[SqliteValue]) -> Vec<String> {
    let mut stmt = conn
        .prepare(sql)
        .unwrap_or_else(|error| panic!("stock `{sql}`: {error}"));
    let columns = stmt.column_count();
    stmt.query_map(
        rusqlite::params_from_iter(params.iter().map(to_rusqlite)),
        |row| {
            Ok((0..columns)
                .map(|i| match row.get_unwrap::<_, rusqlite::types::Value>(i) {
                    rusqlite::types::Value::Null => literal(&SqliteValue::Null),
                    rusqlite::types::Value::Integer(n) => literal(&SqliteValue::Integer(n)),
                    rusqlite::types::Value::Real(f) => literal(&SqliteValue::Float(f)),
                    rusqlite::types::Value::Text(s) => {
                        literal(&SqliteValue::Text(s.as_str().into()))
                    }
                    rusqlite::types::Value::Blob(b) => literal(&SqliteValue::Blob(b.into())),
                })
                .collect::<Vec<_>>()
                .join("|"))
        },
    )
    .unwrap_or_else(|error| panic!("stock `{sql}`: {error}"))
    .map(|row| row.unwrap_or_else(|error| panic!("stock `{sql}`: {error}")))
    .collect()
}

fn sorted_if(any_order: bool, mut rows: Vec<String>) -> Vec<String> {
    if any_order {
        rows.sort();
    }
    rows
}

/// The positioning opcodes of `sql`'s program and its rowid stops; see [`Case::plan`].
async fn plan_of(conn: &Connection, sql: &str) -> String {
    let program = conn
        .query(&format!("EXPLAIN {sql}"))
        .await
        .unwrap_or_else(|error| panic!("EXPLAIN `{sql}`: {error}"));
    let ops: Vec<String> = program
        .iter()
        .map(|row| match row.values().get(1) {
            Some(SqliteValue::Text(opcode)) => opcode.to_string(),
            other => panic!("EXPLAIN opcode column was not text: {other:?}"),
        })
        .collect();
    let positions = ops.iter().map(String::as_str).filter(|op| {
        matches!(
            *op,
            "Rewind"
                | "Last"
                | "SeekGE"
                | "SeekGT"
                | "SeekLE"
                | "SeekLT"
                | "SeekRowid"
                | "SorterSort"
        )
    });
    let stops = ops
        .windows(2)
        .filter(|pair| {
            matches!(pair[0].as_str(), "Rowid" | "IdxRowid")
                && matches!(pair[1].as_str(), "Gt" | "Ge" | "Lt" | "Le")
        })
        .map(|_| "+stop");
    positions.chain(stops).collect::<Vec<_>>().join(" ")
}

/// Every combination of `count` bound values.
fn combinations(count: usize) -> Vec<Vec<SqliteValue>> {
    let values = bound_values();
    let mut all = vec![Vec::new()];
    for _ in 0..count {
        all = all
            .iter()
            .flat_map(|chosen: &Vec<SqliteValue>| {
                values.iter().map(|value| {
                    let mut chosen = chosen.clone();
                    chosen.push(value.clone());
                    chosen
                })
            })
            .collect();
    }
    all
}

/// Whichever row stock's walk meets first is the scalar subquery's or the
/// list's; the rows themselves are compared one by one.
async fn assert_answers(cases: &[Case]) {
    let (ours, stock, _dir) = open_both(260).await;
    let mut wrong = Vec::new();
    let mut non_empty = 0_usize;
    for case in cases {
        for params in combinations(case.narrow.len()) {
            let expected = sorted_if(case.any_order, stock_rows(&stock, case.sql, &params));
            non_empty += usize::from(!expected.is_empty());
            let bound = sorted_if(case.any_order, our_rows(&ours, case.sql, &params).await);
            if bound != expected {
                wrong.push(format!(
                    "`{}` with {params:?}: {bound:?}, stock {expected:?}",
                    case.sql
                ));
            }
            let written = with_literals(case.sql, &params);
            let expected = sorted_if(case.any_order, stock_rows(&stock, &written, &[]));
            let ours = sorted_if(case.any_order, our_rows(&ours, &written, &[]).await);
            if ours != expected {
                wrong.push(format!("`{written}`: {ours:?}, stock {expected:?}"));
            }
        }
    }
    assert!(
        non_empty > cases.len() * 5,
        "too few statements found rows: {non_empty}"
    );
    assert!(
        wrong.is_empty(),
        "{} answers differ:\n{}",
        wrong.len(),
        wrong[..wrong.len().min(12)].join("\n")
    );
}

#[test]
fn every_bound_value_answers_as_stock() {
    let _serial = serial();
    asupersync::test_utils::run_test(|| async { assert_answers(CASES).await });
}

#[test]
fn every_rowid_list_member_answers_as_stock() {
    let _serial = serial();
    asupersync::test_utils::run_test(|| async { assert_answers(ROWID_LISTS).await });
}

/// The programs, and the opcodes they run on a large table.
#[test]
fn a_parameter_seeks_where_its_literal_seeks() {
    let _serial = serial();
    asupersync::test_utils::run_test(|| async {
        let (ours, stock, _dir) = open_both(LARGE).await;
        let mut wrong = Vec::new();
        for (case, same_program) in CASES
            .iter()
            .map(|case| (case, true))
            .chain(ROWID_LISTS.iter().map(|case| (case, false)))
        {
            let params: Vec<SqliteValue> = case
                .narrow
                .iter()
                .map(|&n| SqliteValue::Integer(n))
                .collect();
            let written = with_literals(case.sql, &params);
            let plan = plan_of(&ours, case.sql).await;
            if plan != case.plan {
                wrong.push(format!("`{}`: `{plan}`, not `{}`", case.sql, case.plan));
            }
            if same_program {
                let literal_plan = plan_of(&ours, &written).await;
                if literal_plan != case.plan {
                    wrong.push(format!(
                        "`{written}`: `{literal_plan}`, not `{}`",
                        case.plan
                    ));
                }
            }
            let expected = sorted_if(case.any_order, stock_rows(&stock, case.sql, &params));
            for (sql, params) in [(case.sql, params.as_slice()), (written.as_str(), &[])] {
                set_hot_path_profile_enabled(true);
                reset_hot_path_profile();
                let rows = our_rows(&ours, sql, params).await;
                let opcodes = hot_path_profile_snapshot().vdbe.opcodes_executed_total;
                set_hot_path_profile_enabled(false);
                if sorted_if(case.any_order, rows) != expected {
                    wrong.push(format!("`{sql}` {params:?} differs from stock"));
                }
                if opcodes == 0 || opcodes > MAX_OPCODES {
                    wrong.push(format!("`{sql}` {params:?} ran {opcodes} opcodes"));
                }
            }
        }
        assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    });
}

/// A literal that is not an integer seeks too.
#[test]
fn a_literal_of_another_type_seeks() {
    let _serial = serial();
    asupersync::test_utils::run_test(|| async {
        let (ours, stock, _dir) = open_both(260).await;
        for (sql, plan) in [
            ("SELECT id, s FROM t WHERE id > 100.5", "SeekGT"),
            ("SELECT id, s FROM t WHERE id > 100.5 AND n <> 3", "SeekGT"),
            ("SELECT id, s FROM t WHERE id >= '100' AND n <> 3", "SeekGE"),
            ("SELECT count(*) FROM t WHERE id > 'x'", "SeekGT"),
            (
                "SELECT max(id) FROM t WHERE id < 1e3 AND id < 100.5 AND n = 2",
                "SeekLT",
            ),
        ] {
            assert_eq!(plan_of(&ours, sql).await, plan, "`{sql}`");
            assert_eq!(
                our_rows(&ours, sql, &[]).await,
                stock_rows(&stock, sql, &[]),
                "`{sql}`"
            );
        }
    });
}

/// The bounds and the LIMIT are computed before the filter reads the WHERE, so no spelling of a
/// parameter may change which value it takes.
#[test]
fn each_spelling_of_a_parameter_keeps_its_value() {
    let _serial = serial();
    asupersync::test_utils::run_test(|| async {
        let (ours, stock, _dir) = open_both(260).await;
        let three = [3_i64, 100, 7].map(SqliteValue::Integer);
        let two = [3_i64, 100].map(SqliteValue::Integer);
        for (sql, plan, params) in [
            (
                "SELECT id, s FROM t WHERE n <> ? AND id > ? ORDER BY id LIMIT ?",
                "SeekGT",
                three.as_slice(),
            ),
            (
                "SELECT id, s FROM t WHERE n <> :n AND id > :after ORDER BY id LIMIT :size",
                "SeekGT",
                &three,
            ),
            (
                "SELECT id, s FROM t WHERE id < ?2 AND n <> ?1 ORDER BY id DESC LIMIT ?3 OFFSET ?1",
                "SeekLT",
                &three,
            ),
            (
                "SELECT id, s FROM t WHERE n <> $n AND id > @low AND id <= @low + 20",
                "SeekGT +stop",
                &two,
            ),
            (
                "SELECT sum(n + ?1), count(*) FROM t WHERE id > ?2 AND n <> ?1 AND id < ?2 + 50",
                "SeekGT +stop",
                &two,
            ),
            (
                "SELECT count(*), sum(n) FROM t WHERE n <> ? AND id IN (?, 8)",
                "Rewind SeekRowid",
                &two,
            ),
            (
                "SELECT t.id, i.w FROM t JOIN items i ON i.owner = t.id AND i.w <> ? \
                 WHERE t.id > ? AND t.id < 130 ORDER BY t.id, i.w",
                "SeekGT SeekGE SeekRowid SorterSort",
                &two,
            ),
        ] {
            assert_eq!(plan_of(&ours, sql).await, plan, "`{sql}`");
            let expected = stock_rows(&stock, sql, params);
            assert!(!expected.is_empty(), "`{sql}` must find rows");
            assert_eq!(our_rows(&ours, sql, params).await, expected, "`{sql}`");
        }
        let page = "SELECT id FROM t WHERE id > ?1 AND n <> 3 ORDER BY id LIMIT ?2 OFFSET ?3";
        for limit in [-1_i64, 0, 1, 7] {
            for offset in [-1_i64, 0, 2, 1_000] {
                let params = [100, limit, offset].map(SqliteValue::Integer);
                assert_eq!(
                    our_rows(&ours, page, &params).await,
                    stock_rows(&stock, page, &params),
                    "`{page}` {params:?}"
                );
            }
        }
    });
}

/// Where a better path than the rowid range exists, the parameter form must not lose it: the index
/// on `(a, n)` finds the rows of one `a`, which are then sorted, and an IN list on `a` is probed.
/// Both forms choose alike.
#[test]
fn a_range_does_not_displace_a_better_index() {
    let _serial = serial();
    asupersync::test_utils::run_test(|| async {
        let (ours, stock, _dir) = open_both(LARGE).await;
        for (sql, params) in [
            (
                "SELECT id FROM u WHERE a = ?2 AND id > ?1 ORDER BY id LIMIT 7",
                [2_000_i64, 5],
            ),
            (
                "SELECT id FROM u WHERE a = 5 AND id > ?1 AND n <> ?2 ORDER BY id DESC LIMIT 7",
                [2_000, 1],
            ),
            (
                "SELECT id FROM t WHERE a IN (3, ?2) AND id > ?1 ORDER BY id LIMIT 7",
                [2_000, 5],
            ),
        ] {
            let params = params.map(SqliteValue::Integer);
            let written = with_literals(sql, &params);
            let plan = plan_of(&ours, sql).await;
            assert_eq!(plan, plan_of(&ours, &written).await, "`{sql}`");
            if sql.contains("FROM u") {
                assert_eq!(plan, "SeekGE SeekRowid SorterSort", "`{sql}`");
            }
            let expected = stock_rows(&stock, sql, &params);
            assert_eq!(expected.len(), 7, "`{sql}` must fill its page");
            assert_eq!(our_rows(&ours, sql, &params).await, expected, "`{sql}`");
            assert_eq!(
                our_rows(&ours, &written, &[]).await,
                expected,
                "`{written}`"
            );
        }
    });
}
