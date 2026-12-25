//! bd-9nh8k: a comma join of three or more tables (`FROM a, b, c WHERE ...`)
//! ran in its written order on every lane. When the first tables share no
//! equality that order is a cross product before any WHERE term prunes it:
//! select5.test of the sqllogictest corpus joins 15 ten-row tables that way,
//! which stock answers in 4.8 MB and fsqlite grew past 6 GiB. Stock reorders
//! comma and INNER joins freely (only a CROSS JOIN keeps its place). The VDBE
//! join codegen now runs such a join, when its written order has no chain of
//! rowid or index lookups, in an order that has one, and keeps its result
//! columns in the written order. A join with no such order (select4.test: one
//! equality, the other tables pinned by `=` and IN terms) stays with the
//! materializing executor, which now tests each WHERE term that reads one
//! table's columns on that table's rows before joining.
//!
//! The keepers compare with rusqlite's bundled SQLite, file-backed and
//! `:memory:`: rows as sets for unordered joins (stock picks its own order),
//! in order under ORDER BY, and columns always in order (`*`, `t.*`, aliases,
//! ordinals, INTEGER PRIMARY KEY columns). The plan keeper pins the lookup
//! chain through EXPLAIN QUERY PLAN: one SCAN and a SEARCH for every other
//! table. A CROSS JOIN must keep its written order (the negative case: a
//! reordering that ignores CROSS fails it), and a LEFT JOIN is left alone.
//!
//! bd-gixsh: a comma join whose tables are not all linked by lookups
//! (select5.test's `SELECT count(*) FROM t17, t56, ... WHERE a56=b5 AND a2=5`,
//! a 10^6-row product) materialized its product on the executor: 1.6 GB and
//! seconds where stock streams nested loops in 7 MB. The VDBE join now scans
//! such a table in a nested loop, testing its WHERE terms at its level, as
//! long as it shares no equality with the tables before it (that equality is
//! a hash join on the executor, which stays). The added shapes compare
//! products, theta terms, a table joined to itself, an empty table and
//! aggregates with stock; the plan keeper pins the scan levels and their
//! order, and the negative case that an unindexed equality keeps the
//! executor.
//!
//! bd-w4pr1.38.4: a chain of lookups that exists in the written order ran in
//! the executor all the same, because only a reordered one was admitted (40
//! times stock's instructions for three tables). `WRITTEN_CHAINS` covers it,
//! with a driving table sought by an indexed equality; the route keeper runs
//! them in strict parity-cert mode, which refuses the executor. bd-w4pr1.38.5:
//! `CROSS JOIN ... ON` likewise (262 times), in its written order.

use fsqlite_core::connection::Connection;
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

type Rows = Result<Vec<Vec<String>>, String>;

fn stock_err(e: rusqlite::Error) -> String {
    match e {
        rusqlite::Error::SqlInputError { msg, .. }
        | rusqlite::Error::SqliteFailure(_, Some(msg)) => msg,
        other => other.to_string(),
    }
}

fn rq(conn: &rusqlite::Connection, sql: &str) -> Rows {
    let mut st = conn.prepare(sql).map_err(stock_err)?;
    let n = st.column_count();
    st.query_map([], |row| {
        Ok((0..n)
            .map(|i| tag_r(&row.get_unwrap::<_, rusqlite::types::Value>(i)))
            .collect())
    })
    .map_err(stock_err)?
    .collect::<Result<Vec<_>, _>>()
    .map_err(stock_err)
}

async fn fq(conn: &Connection, sql: &str) -> Rows {
    conn.query(sql)
        .await
        .map(|rows| tag_rows(&rows))
        .map_err(|e| e.to_string())
}

/// Eight tables shaped like select5.test's (`aN INTEGER PRIMARY KEY, bN
/// INTEGER, xN TEXT`, ten rows, each `bN` a permutation of 1..=10), plus a
/// parent/child pair with a UNIQUE text column, a non-unique index and NULL
/// keys.
fn schema() -> String {
    use std::fmt::Write as _;
    let mut sql = String::new();
    for n in 1..=8 {
        write!(
            sql,
            "CREATE TABLE t{n}(a{n} INTEGER PRIMARY KEY, b{n} INTEGER, x{n} TEXT);"
        )
        .unwrap();
        for i in 1..=10 {
            let b = (i * 7 + n) % 10 + 1;
            write!(sql, "INSERT INTO t{n} VALUES ({i}, {b}, 'table t{n} row {i}');").unwrap();
        }
    }
    sql.push_str(
        "CREATE TABLE p(id INTEGER PRIMARY KEY, code TEXT UNIQUE, n INTEGER);\
         CREATE TABLE c(id INTEGER PRIMARY KEY, pid INTEGER, w TEXT);\
         CREATE INDEX c_pid ON c(pid);\
         INSERT INTO p VALUES (1, 'table t1 row 3', 4), (2, 'table t1 row 9', NULL),\
           (3, 'nope', 7), (4, 'table t1 row 1', 2), (5, NULL, 5);\
         INSERT INTO c VALUES (1, 1, 'c1'), (2, 1, 'c2'), (3, 4, 'c3'), (4, NULL, 'c4'),\
           (5, 3, 'c5'), (6, 4, 'c6'), (7, 9, 'c7'), (8, 5, 'c8');",
    );
    // Sources with NOCASE and TEXT columns behind an INTEGER/REAL source, for
    // the WHERE terms tested on one source's rows before the joins.
    sql.push_str(
        "CREATE TABLE f0(id INTEGER PRIMARY KEY, w INTEGER, z REAL);\
         CREATE TABLE f1(id INTEGER PRIMARY KEY, name TEXT COLLATE NOCASE, code TEXT);\
         CREATE TABLE f2(id INTEGER PRIMARY KEY, tag TEXT COLLATE NOCASE);\
         INSERT INTO f0 VALUES (1, 1, 0.5), (2, 2, 1.5), (3, 3, 2.5), (4, 4, 3.5), (5, 5, 4.5),\
           (6, 6, 5.5);\
         INSERT INTO f1 VALUES (1, 'abc', '7'), (2, 'ABC', '7'), (3, 'Abd', '7'), (4, 'abc', '8'),\
           (5, NULL, '7');\
         INSERT INTO f2 VALUES (1, 'x'), (2, 'Y'), (3, 'z'), (4, NULL);",
    );
    // An empty table, for a scan level with no rows.
    sql.push_str("CREATE TABLE e(id INTEGER PRIMARY KEY, v INTEGER);");
    // Index lookups whose keys collate, repeat, are NULL, or mix storage
    // classes in a column without a type.
    sql.push_str(
        "CREATE TABLE g(id INTEGER PRIMARY KEY, nick TEXT COLLATE NOCASE, k INTEGER);\
         CREATE INDEX g_nick_k ON g(nick, k);\
         CREATE TABLE m(k, v INTEGER);\
         CREATE INDEX m_k ON m(k);\
         INSERT INTO g VALUES (1, 'C1', 3), (2, 'c1', 1), (3, 'C3', 2), (4, NULL, 1),\
           (5, 'c8', NULL), (6, 'c1', 2);\
         INSERT INTO m VALUES (1, 10), ('1', 11), (1.0, 12), (3, 13), ('c1', 14), (NULL, 15),\
           (x'31', 16), (3, 17), ('C1', 18), (2.5, 19);",
    );
    sql
}

/// Joins whose every table after the first has a lookup from the tables
/// before it: `c` 1:1 to `p` (NULL and dangling keys), `p` to its `c` rows (an
/// index with duplicates), and a UNIQUE, a composite NOCASE and a typeless
/// index.
const WRITTEN_CHAINS: &[&str] = &[
    "SELECT x6, x2, x8 FROM t6 JOIN t2 ON a2=b6 JOIN t8 ON a8=b2",
    "SELECT * FROM t6 JOIN t2 ON a2=b6 JOIN t8 ON a8=b2 JOIN t1 ON a1=b8 JOIN t4 ON a4=b1 \
     JOIN t7 ON a7=b4",
    "SELECT t1.x1, p.code, c.w FROM t1 JOIN p ON p.code = t1.x1 JOIN c ON c.pid = p.id",
    "SELECT d.w, p.id, c.w, c.id FROM c AS d JOIN p ON p.id = d.pid JOIN c ON c.pid = p.id",
    "SELECT c.w, p.n, g.id, g.nick FROM c JOIN p ON p.id = c.pid JOIN g ON g.nick = c.w",
    // Conditions that read earlier tables only, this table, and several.
    "SELECT c.w, p.n, g.id FROM c JOIN p ON p.id = c.pid AND c.id < 7 AND p.n > 2 \
     JOIN g ON g.nick = c.w AND c.id <> 3 AND g.k + p.n > 5 WHERE g.id <> c.id + 1",
    // A LEFT JOIN last: matched, unmatched and rejected by its ON or by WHERE.
    "SELECT c.id, p.code, g.id FROM c JOIN p ON p.id = c.pid LEFT JOIN g ON g.nick = c.w",
    "SELECT c.id, p.code, g.id FROM c JOIN p ON p.id = c.pid \
     LEFT JOIN g ON g.nick = c.w AND g.k > 1 AND p.n > 3 WHERE g.id IS NULL OR g.id > 2",
    "SELECT * FROM c JOIN p ON p.id = c.pid LEFT JOIN e ON e.id = c.id",
    // Written with commas, or CROSS JOIN with ON, WHERE or both.
    "SELECT c.w, p.n, g.id FROM c, p, g WHERE p.id = c.pid AND g.nick = c.w AND g.k < 3",
    "SELECT c.w, p.n, g.id FROM c CROSS JOIN p ON p.id = c.pid CROSS JOIN g ON g.nick = c.w",
    "SELECT * FROM c CROSS JOIN p JOIN g ON g.nick = c.w WHERE p.id = c.pid AND p.n <> 7",
    "SELECT c.w, p.n, g.id FROM c CROSS JOIN p ON p.id = c.pid LEFT JOIN g ON g.nick = c.w",
    // The driving table sought: by an index (an integer, text and a real that
    // convert to its key), by a UNIQUE one, by rowid, and from an ON clause.
    "SELECT c.w, p.code, t1.x1 FROM c JOIN p ON p.id = c.pid JOIN t1 ON a1 = p.n WHERE c.pid = 1",
    "SELECT c.w, p.code, t1.x1 FROM c JOIN p ON p.id = c.pid JOIN t1 ON a1 = p.n WHERE '4' = c.pid",
    "SELECT c.w, p.code FROM c JOIN p ON p.id = c.pid JOIN t1 ON a1 = p.n AND c.pid = 4.0",
    "SELECT p.id, c.w, t1.x1 FROM p JOIN c ON c.pid = p.id JOIN t1 ON a1 = p.n \
     WHERE p.code = 'table t1 row 3' AND c.id > 1",
    "SELECT p.id, c.w, t1.x1 FROM p JOIN c ON c.pid = p.id JOIN t1 ON a1 = p.n WHERE p.id = 4",
    "SELECT g.id, c.w, p.n FROM g JOIN c ON c.id = g.k JOIN p ON p.id = c.pid WHERE g.nick = 'C1'",
];

/// Two-table joins the VDBE runs in their written order because it is a CROSS
/// JOIN, also when the WHERE pins the other table.
const CROSS_ON: &[&str] = &[
    "SELECT c.w, p.code FROM c CROSS JOIN p ON p.id = c.pid",
    "SELECT * FROM c CROSS JOIN p ON p.id = c.pid WHERE p.code = 'table t1 row 3'",
    "SELECT count(*), sum(p.n), max(c.w) FROM c CROSS JOIN p ON p.id = c.pid",
    "SELECT count(*) FROM c CROSS JOIN p ON p.id = c.pid WHERE p.code = 'table t1 row 3'",
    "SELECT count(*), min(c.id) FROM c CROSS JOIN p ON p.id = c.pid CROSS JOIN g ON g.nick = c.w",
    // No index on the key: an automatic one.
    "SELECT t1.x1, t2.x2 FROM t1 CROSS JOIN t2 ON b2 = b1",
    // A numeric key into a typeless index: stock scans `c` first.
    "SELECT c.id, m.v FROM c CROSS JOIN m ON m.k = c.pid",
];

/// Joins of these tables that keep the executor: a step without a lookup.
const NOT_CHAINS: &[&str] = &[
    "SELECT c.w, p.n, g.id FROM c JOIN p ON p.id = c.pid LEFT JOIN g ON g.k = p.n",
    "SELECT c.w, p.n, m.v FROM c JOIN p ON p.id = c.pid LEFT JOIN m ON m.v = c.id + 9",
];

/// bd-gixsh: a product of select5 tables with a lookup chain inside it and a
/// rowid pin. 1 x 10 x 1 x 10 x 10 x 10 = 10^4 rows.
const PRODUCT_FROM: &str = "t1, t6, t3, t5, t2, t7";
const PRODUCT_WHERE: &str = "a6=b5 AND a2=5";

/// The chain t6 -> t2 -> t8 -> t1 -> t4 -> t7 -> t3 -> t5 of rowid lookups
/// (`aX = bY` looks `tX` up from `tY`), written so that no prefix of the FROM
/// order has one: t5 cannot be reached from anything before it.
const CHAIN_WHERE: &str = "a2=b6 AND b2=a8 AND a1=b8 AND b1=a4 AND a7=b4 AND b7=a3 AND a5=b3";
const CHAIN_FROM: &str = "t5,t3,t8,t1,t6,t2,t7,t4";

// bd-3jyou: the same graph, with two filters and no WHERE. The first
// three tables are only connected once t4 is bound at the very end.
const CHAIN_ON: &str = "t5 INNER JOIN t3 ON a5=b3 \
    INNER JOIN t8 ON b8>3 INNER JOIN t1 ON a1=b8 \
    INNER JOIN t6 ON b6<>4 INNER JOIN t2 ON a2=b6 AND b2=a8 \
    INNER JOIN t7 ON b7=a3 INNER JOIN t4 ON b1=a4 AND a7=b4";

/// Unordered joins: rows compared as sets, columns in order.
fn unordered_shapes() -> Vec<String> {
    vec![
        format!("SELECT t8.*, x5, *, t1.* FROM {CHAIN_ON}"),
        format!("SELECT a6,x3 FROM {CHAIN_ON} WHERE b5<9 OR a3=2"),
        // An ON key combined with a WHERE key. Duplicate child rows and a
        // NULL probe must have the same multiplicities as in SQLite.
        "SELECT c.w,p.id,x1 FROM t1 JOIN c ON c.pid>0 JOIN p ON p.n=a1 \
         WHERE c.pid=p.id AND p.id=1"
            .to_owned(),
        "SELECT x5,x3,x6 FROM t5 JOIN t3 ON a5=b3 LEFT JOIN t6 ON a3=b6 AND a6<5".to_owned(),
        format!("SELECT x3,x7,x1,x5,a6 FROM {CHAIN_FROM} WHERE {CHAIN_WHERE}"),
        format!("SELECT * FROM {CHAIN_FROM} WHERE {CHAIN_WHERE}"),
        format!("SELECT t8.*, x5, *, t1.* FROM {CHAIN_FROM} WHERE {CHAIN_WHERE}"),
        // A constant pin on a rowid, and a residual filter.
        format!("SELECT a5, x6 FROM {CHAIN_FROM} WHERE {CHAIN_WHERE} AND a2=3"),
        format!("SELECT a5, x6, b3 FROM {CHAIN_FROM} WHERE b3 > 4 AND {CHAIN_WHERE}"),
        // Aliases, qualified and bare references, and expressions.
        "SELECT e.x5, c3.a3 + e.a5, f.b8 FROM t5 AS e, t3 AS c3, t8 AS f, t1, t6 AS s, t2 \
         WHERE t2.a2 = s.b6 AND t2.b2 = f.a8 AND t1.a1 = f.b8 AND e.a5 = c3.b3 \
         AND c3.a3 = s.b6"
            .to_owned(),
        // The same table twice.
        "SELECT x.x1, y.x1, t2.x2 FROM t1 AS x, t2, t1 AS y, t6 \
         WHERE y.a1 = t2.b2 AND t2.a2 = t6.b6 AND x.a1 = t6.a6"
            .to_owned(),
        // A driver other than the first table, NULL keys, and with a rowid
        // pin a non-unique index lookup (p, then t1, then c by c_pid).
        "SELECT t1.x1, p.code, c.w FROM t1, c, p WHERE c.pid = p.id AND p.n = t1.a1".to_owned(),
        "SELECT * FROM c, t1, p WHERE c.pid = p.id AND p.n = t1.a1".to_owned(),
        "SELECT t1.x1, p.code, c.w FROM t1, c, p WHERE c.pid = p.id AND p.n = t1.a1 AND p.id = 4"
            .to_owned(),
        // A UNIQUE text index lookup.
        "SELECT c.w, p.id, t1.a1 FROM c, t1, p WHERE p.code = t1.x1 AND c.pid = p.id".to_owned(),
        // Written orders that already have a plan, and no rows.
        "SELECT x6, x2, x8 FROM t6, t2, t8 WHERE a2=b6 AND a8=b2".to_owned(),
        format!("SELECT x6 FROM {CHAIN_FROM} WHERE {CHAIN_WHERE} AND a6 > 10"),
        // Unconnected tables stay a cross product (no lookup order exists).
        "SELECT x1, x2, x3 FROM t1, t2, t3 WHERE a1 = 2 AND b2 = b3".to_owned(),
        // select4.test's shape: one join equality, every other table pinned by
        // `=` or IN terms that filter its rows before the joins.
        "SELECT a3, a2, x1, b4 FROM t3, t1, t2, t8, t4 \
         WHERE b2 IN (3,5) AND a3=b1 AND b4 in (1,2,9) AND b8 = 4 AND a1 IN (2,4,6,8)"
            .to_owned(),
        // Those terms compare with their column's collation and affinity:
        // NOCASE, and a TEXT column against an integer.
        "SELECT f0.id, f1.id, f2.id FROM f0, f1, f2 \
         WHERE f1.name = 'ABC' AND f1.code = 7 AND f2.tag IN ('X', 'y') AND f0.w > 3"
            .to_owned(),
        "SELECT f2.id, f1.id, f0.z FROM f2, f1, f0 \
         WHERE f1.name BETWEEN 'ABC' AND 'abc' AND f0.z * 2 >= 5 AND -f0.w < -4"
            .to_owned(),
        // bd-9nh8k negative controls: a CROSS JOIN and a LEFT JOIN keep the
        // old route.
        "SELECT x5, x3, x6 FROM t5 CROSS JOIN t3 CROSS JOIN t6 WHERE a5=b3 AND a3=b6".to_owned(),
        "SELECT x5, x3, x6 FROM t5, t3 LEFT JOIN t6 ON a3 = b6 WHERE a5 = b3".to_owned(),
        // bd-gixsh: scan levels. A product around a lookup chain, its rows
        // and `*` in written order.
        "SELECT x2, x5, x6, a1, a3 FROM t1, t6, t3, t5, t2 WHERE a6=b5 AND a2=5".to_owned(),
        "SELECT * FROM t3, t6, t5 WHERE a6=b5".to_owned(),
        // Theta and single-table terms tested at the scanned table's level.
        "SELECT a1, a3, a4, x4 FROM t1, t3, t4 \
         WHERE a3 = b1 AND b4 < a1 AND x4 > 'table t4 row 5'"
            .to_owned(),
        "SELECT a1, a4, a8 FROM t1, t4, t8 WHERE b4 < a1 AND a8 > b4 AND b1 <> 3".to_owned(),
        // A table joined to itself, one copy scanned and filtered.
        "SELECT x.a1, y.a1, t2.x2 FROM t1 AS x, t2, t1 AS y WHERE t2.a2 = x.b1 AND y.b1 > 7"
            .to_owned(),
        // NULL keys and a NULL operand of a theta term.
        "SELECT p.id, c.w, t1.a1 FROM p, c, t1 WHERE c.pid = p.id AND t1.a1 < p.n".to_owned(),
    ]
}

/// Ordered joins: rows compared in order.
fn ordered_shapes() -> Vec<String> {
    vec![
        format!("SELECT * FROM {CHAIN_ON} ORDER BY a6"),
        format!("SELECT count(*), min(a3), max(a7) FROM {CHAIN_ON}"),
        format!("SELECT count(*), min(a3), max(a7) FROM {CHAIN_ON} WHERE a3<0"),
        format!("SELECT x3, a6, x5 FROM {CHAIN_FROM} WHERE {CHAIN_WHERE} ORDER BY a6"),
        format!("SELECT * FROM {CHAIN_FROM} WHERE {CHAIN_WHERE} ORDER BY x4 DESC"),
        format!("SELECT a6 AS k, x1 FROM {CHAIN_FROM} WHERE {CHAIN_WHERE} ORDER BY 2 LIMIT 4"),
        format!("SELECT * FROM {CHAIN_FROM} WHERE {CHAIN_WHERE} ORDER BY 3 LIMIT 3 OFFSET 2"),
        format!("SELECT a5, a6 AS k FROM {CHAIN_FROM} WHERE {CHAIN_WHERE} ORDER BY k LIMIT 2"),
        format!("SELECT count(*) FROM (SELECT a1 FROM {CHAIN_FROM} WHERE {CHAIN_WHERE} LIMIT 4)"),
        "SELECT t1.x1, p.code, c.w FROM t1, c, p WHERE c.pid = p.id AND p.n = t1.a1 \
         ORDER BY c.id"
            .to_owned(),
        // Aggregates over the join feed each match to AggStep.
        format!(
            "SELECT count(*), sum(a5), total(b8), avg(a1), min(x3), max(b2) \
             FROM {CHAIN_FROM} WHERE {CHAIN_WHERE}"
        ),
        format!("SELECT count(*) FROM {CHAIN_FROM} WHERE {CHAIN_WHERE} AND b4 < 6"),
        "SELECT count(*), max(c.w) FROM t1, c, p WHERE c.pid = p.id AND p.n = t1.a1 AND p.id = 4"
            .to_owned(),
        "SELECT count(*), sum(a6) FROM t5 CROSS JOIN t3 CROSS JOIN t6 WHERE a5=b3 AND a3=b6"
            .to_owned(),
        // bd-gixsh: aggregates and ordered output over scan levels, and a
        // scan level with no rows.
        format!(
            "SELECT count(*), sum(a3), max(x7), min(b1), total(a6) \
             FROM {PRODUCT_FROM} WHERE {PRODUCT_WHERE}"
        ),
        "SELECT count(*), sum(a4) FROM t1, t3, t4 WHERE a3 = b1 AND b4 < a1".to_owned(),
        "SELECT count(*) FROM t1, e, t6, t5 WHERE a6=b5".to_owned(),
        // bd-w4pr1.38.4: an empty table inside a chain, and rows of one key in
        // a stated order.
        "SELECT count(*) FROM (SELECT x6 FROM t6 JOIN e ON e.id=b6 JOIN t2 ON a2=b6 LIMIT 9)"
            .to_owned(),
        "SELECT DISTINCT p.code FROM c JOIN p ON p.id = c.pid JOIN g ON g.nick <> c.w \
         ORDER BY p.code"
            .to_owned(),
        "SELECT d.id, p.id, c.id FROM c AS d JOIN p ON p.id = d.pid JOIN c ON c.pid = p.id \
         ORDER BY p.n DESC, c.id, d.id LIMIT 5 OFFSET 1"
            .to_owned(),
        "SELECT a5, a1, x6 FROM t1, t6, t5, t2 WHERE a6=b5 AND a2=5 \
         ORDER BY a1 DESC, a5 LIMIT 7 OFFSET 3"
            .to_owned(),
    ]
}

fn sorted(rows: Rows) -> Rows {
    rows.map(|mut rows| {
        rows.sort();
        rows
    })
}

async fn compare(file_backed: bool) -> (Vec<String>, usize) {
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
    let schema = schema();
    f.execute_batch(&schema).await.unwrap();
    r.execute_batch(&schema).unwrap();
    let label = if file_backed { "file" } else { "memory" };
    let mut diffs = Vec::new();
    let mut statements = 0;
    let shapes = unordered_shapes()
        .into_iter()
        .chain(
            [WRITTEN_CHAINS, CROSS_ON, NOT_CHAINS]
                .concat()
                .into_iter()
                .map(str::to_owned),
        )
        .map(|sql| (sql, false))
        .chain(ordered_shapes().into_iter().map(|sql| (sql, true)));
    for (sql, ordered) in shapes {
        statements += 1;
        let (fr, rr) = (fq(&f, &sql).await, rq(&r, &sql));
        let (fr, rr) = if ordered {
            (fr, rr)
        } else {
            (sorted(fr), sorted(rr))
        };
        if rr.as_ref().is_ok_and(Vec::is_empty) && !sql.contains("a6 > 10") {
            diffs.push(format!("  [{label}] stock returned no rows: `{sql}`"));
        }
        if fr != rr {
            diffs.push(format!(
                "  [{label}] `{sql}`\n     frank= {fr:?}\n     stock= {rr:?}"
            ));
        }
    }
    f.close().await.unwrap();
    (diffs, statements)
}

#[test]
fn comma_joins_match_stock_in_any_written_order() {
    asupersync::test_utils::run_test(|| async {
        let (mut diffs, mut statements) = compare(false).await;
        let (file_diffs, file_statements) = compare(true).await;
        diffs.extend(file_diffs);
        statements += file_statements;
        assert!(
            diffs.is_empty(),
            "{} of {statements} statement(s) diverge from rusqlite:\n{}",
            diffs.len(),
            diffs.join("\n")
        );
    });
}

fn rq_params(conn: &rusqlite::Connection, sql: &str, params: &[i64]) -> Rows {
    let mut st = conn.prepare(sql).map_err(stock_err)?;
    let n = st.column_count();
    st.query_map(rusqlite::params_from_iter(params.iter()), |row| {
        Ok((0..n)
            .map(|i| tag_r(&row.get_unwrap::<_, rusqlite::types::Value>(i)))
            .collect())
    })
    .map_err(stock_err)?
    .collect::<Result<Vec<_>, _>>()
    .map_err(stock_err)
}

fn tag_rows(rows: &[fsqlite_core::connection::Row]) -> Vec<Vec<String>> {
    rows.iter()
        .map(|r| r.values().iter().map(tag_f).collect())
        .collect()
}

/// Parameters in the WHERE of a reordered join, ad hoc and prepared.
/// Anonymous `?` are numbered in the order codegen emits them, which a
/// reordered join changes: such a join keeps its written order.
#[test]
fn comma_join_parameters_match_stock() {
    let cases: Vec<(String, Vec<i64>)> = vec![
        (
            format!("SELECT a6, x5 FROM {CHAIN_FROM} WHERE {CHAIN_WHERE} AND b5 > ? AND a2 < ?"),
            vec![3, 8],
        ),
        (
            format!(
                "SELECT a6, x5 FROM {CHAIN_FROM} WHERE {CHAIN_WHERE} AND b5 > ?2 AND a2 < ?1"
            ),
            vec![8, 3],
        ),
        (
            format!("SELECT x3, a2 FROM {CHAIN_FROM} WHERE a2 = ?1 AND {CHAIN_WHERE}"),
            vec![4],
        ),
        (
            "SELECT a6,x5 FROM t5 JOIN t3 ON a5=b3 AND b5>?2 \
             JOIN t6 ON a3=b6 WHERE a6<?1"
                .to_owned(),
            vec![9, 2],
        ),
        (
            "SELECT t1.x1, c.w FROM t1, c, p WHERE c.pid = p.id AND p.n = t1.a1 AND c.id > ?"
                .to_owned(),
            vec![2],
        ),
        // bd-w4pr1.38.4: a parameter that seeks the driving table, from the
        // WHERE and from an ON clause, and one per table of a chain.
        (
            "SELECT c.w, x1 FROM c JOIN p ON p.id = c.pid JOIN t1 ON a1 = p.n WHERE c.pid = ?"
                .to_owned(),
            vec![1],
        ),
        (
            "SELECT c.w, x1 FROM c JOIN p ON p.id = c.pid AND p.n < ? \
             LEFT JOIN t1 ON a1 = p.n AND a1 <> ? WHERE c.pid = ? AND c.id > ?"
                .to_owned(),
            vec![6, 4, 1, 1],
        ),
        (
            "SELECT p.id, c.w, x1 FROM p JOIN c ON c.pid = p.id JOIN t1 ON a1 = p.n AND p.id = ?2 \
             WHERE c.id > ?1"
                .to_owned(),
            vec![1, 4],
        ),
        (
            "SELECT c.w, p.n FROM c CROSS JOIN p ON p.id = c.pid WHERE p.n > ? AND c.id < ?"
                .to_owned(),
            vec![3, 6],
        ),
        // bd-gixsh: numbered parameters in the terms of scan levels.
        (
            "SELECT a5, a1 FROM t1, t6, t5, t2 WHERE a6=b5 AND a2=?1 AND b1 > ?2".to_owned(),
            vec![5, 6],
        ),
    ];
    asupersync::test_utils::run_test(|| async {
        let f = Connection::open(":memory:").await.unwrap();
        let r = rusqlite::Connection::open_in_memory().unwrap();
        let schema = schema();
        f.execute_batch(&schema).await.unwrap();
        r.execute_batch(&schema).unwrap();
        let mut diffs = Vec::new();
        for (sql, params) in &cases {
            let values: Vec<SqliteValue> = params.iter().copied().map(SqliteValue::Integer).collect();
            let expected = sorted(rq_params(&r, sql, params));
            if expected.as_ref().is_ok_and(Vec::is_empty) {
                diffs.push(format!("stock returned no rows: `{sql}`"));
            }
            let ad_hoc = sorted(
                f.query_with_params(sql, &values)
                    .await
                    .map(|rows| tag_rows(&rows))
                    .map_err(|e| e.to_string()),
            );
            let statement = f.prepare(sql).await.unwrap();
            let prepared = sorted(
                statement
                    .query_with_params(&values)
                    .await
                    .map(|rows| tag_rows(&rows))
                    .map_err(|e| e.to_string()),
            );
            for (how, got) in [("ad hoc", ad_hoc), ("prepared", prepared)] {
                if got != expected {
                    diffs.push(format!(
                        "{how} `{sql}` {params:?}\n  frank= {got:?}\n  stock= {expected:?}"
                    ));
                }
            }
        }
        f.close().await.unwrap();
        assert!(diffs.is_empty(), "{}", diffs.join("\n"));
    });
}

async fn eqp(conn: &Connection, sql: &str) -> Vec<String> {
    let rows = conn
        .query(&format!("EXPLAIN QUERY PLAN {sql}"))
        .await
        .unwrap();
    rows.iter()
        .map(|row| {
            row.values()
                .last()
                .and_then(SqliteValue::as_text)
                .expect("EXPLAIN QUERY PLAN detail must be text")
                .to_owned()
        })
        .collect()
}

/// bd-w4pr1.38.4, .5: the chains and the CROSS JOINs run in the VDBE. Strict
/// parity-cert mode refuses the executor, and the joins with a step that has
/// no lookup are the control that it does. In memory, because a file database
/// may run the executor's join on the real backend without asking strict mode.
#[test]
fn written_chains_and_cross_joins_run_in_the_vdbe() {
    asupersync::test_utils::run_test(|| async {
        let f = Connection::open(":memory:").await.unwrap();
        f.execute_batch(&schema()).await.unwrap();
        f.execute("PRAGMA fsqlite.parity_cert_strict = ON;")
            .await
            .unwrap();
        let mut wrong = Vec::new();
        for sql in WRITTEN_CHAINS.iter().chain(CROSS_ON) {
            if let Err(err) = fq(&f, sql).await {
                wrong.push(format!("left the VDBE: `{sql}`: {err}"));
            }
        }
        for sql in NOT_CHAINS {
            if fq(&f, sql).await.is_ok() {
                wrong.push(format!("strict mode took a join without a lookup: `{sql}`"));
            }
        }
        f.close().await.unwrap();
        assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    });
}

/// bd-w4pr1.38.4, .5: the plans. A chain scans its written first table, or
/// seeks it when an equality pins an indexed column of it. A CROSS JOIN scans
/// its first table even when the WHERE pins the second by a UNIQUE key.
#[test]
fn a_written_chain_seeks_its_first_table_and_a_cross_join_never_swaps() {
    asupersync::test_utils::run_test(|| async {
        let f = Connection::open(":memory:").await.unwrap();
        f.execute_batch(&schema()).await.unwrap();
        let rowid = |table: &str| format!("SEARCH {table} USING INTEGER PRIMARY KEY (rowid=?)");
        for (sql, expected) in [
            (
                "SELECT x6, x2, x8 FROM t6 JOIN t2 ON a2=b6 JOIN t8 ON a8=b2",
                vec!["SCAN t6".to_owned(), rowid("t2"), rowid("t8")],
            ),
            (
                "SELECT c.w, x1 FROM c JOIN p ON p.id = c.pid JOIN t1 ON a1 = p.n WHERE c.pid = 1",
                vec![
                    "SEARCH c USING INDEX c_pid (pid=?)".to_owned(),
                    rowid("p"),
                    rowid("t1"),
                ],
            ),
            (
                "SELECT c.w, x1 FROM c JOIN p ON p.id = c.pid JOIN t1 ON a1 = p.n AND c.pid = 1",
                vec![
                    "SEARCH c USING INDEX c_pid (pid=?)".to_owned(),
                    rowid("p"),
                    rowid("t1"),
                ],
            ),
            (
                "SELECT c.w, p.n FROM c CROSS JOIN p ON p.id = c.pid \
                 WHERE p.code = 'table t1 row 3'",
                vec!["SCAN c".to_owned(), rowid("p")],
            ),
            (
                "SELECT count(*) FROM c CROSS JOIN p ON p.id = c.pid \
                 WHERE p.code = 'table t1 row 3'",
                vec!["SCAN c".to_owned(), rowid("p")],
            ),
        ] {
            assert_eq!(eqp(&f, sql).await, expected, "`{sql}`");
        }
        f.close().await.unwrap();
    });
}

/// The chain runs as one scan and seven rowid lookups, in the reordered
/// order (t6 first); a CROSS JOIN keeps its written order.
#[test]
fn comma_join_plan_is_a_lookup_chain_and_cross_join_keeps_its_order() {
    asupersync::test_utils::run_test(|| async {
        for file_backed in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let f = if file_backed {
                Connection::open(dir.path().join("f.db").to_str().unwrap())
                    .await
                    .unwrap()
            } else {
                Connection::open(":memory:").await.unwrap()
            };
            f.execute_batch(&schema()).await.unwrap();

            let chain = eqp(
                &f,
                &format!("SELECT * FROM {CHAIN_FROM} WHERE {CHAIN_WHERE}"),
            )
            .await;
            assert_eq!(
                chain,
                [
                    "SCAN t6",
                    "SEARCH t2 USING INTEGER PRIMARY KEY (rowid=?)",
                    "SEARCH t8 USING INTEGER PRIMARY KEY (rowid=?)",
                    "SEARCH t1 USING INTEGER PRIMARY KEY (rowid=?)",
                    "SEARCH t4 USING INTEGER PRIMARY KEY (rowid=?)",
                    "SEARCH t7 USING INTEGER PRIMARY KEY (rowid=?)",
                    "SEARCH t3 USING INTEGER PRIMARY KEY (rowid=?)",
                    "SEARCH t5 USING INTEGER PRIMARY KEY (rowid=?)",
                ],
                "file_backed={file_backed}"
            );

            for projection in ["*", "count(*), min(a3), max(a7)"] {
                let on = eqp(&f, &format!("SELECT {projection} FROM {CHAIN_ON}")).await;
                assert_eq!(on, chain, "file_backed={file_backed}, {projection}");
            }
            for sql in [
                "SELECT x5,x3,x6 FROM t5 JOIN t3 ON a5=b3 LEFT JOIN t6 ON a3=b6",
                "SELECT x5,x3,x6 FROM t5 CROSS JOIN t3 JOIN t6 ON a3=b6 WHERE a5=b3",
                "SELECT count(*) FROM t5 CROSS JOIN t3 JOIN t6 ON a3=b6 WHERE a5=b3",
                "SELECT x5,x3,x6 FROM t5 JOIN t3 ON a5=b3 JOIN t6 ON a3=b6 LIMIT 2",
            ] {
                let fenced = eqp(&f, sql).await;
                assert_eq!(
                    fenced.first().map(String::as_str),
                    Some("SCAN t5"),
                    "file_backed={file_backed}, {sql}: {fenced:?}"
                );
            }

            let aggregate = eqp(
                &f,
                &format!("SELECT count(*), min(x3) FROM {CHAIN_FROM} WHERE {CHAIN_WHERE}"),
            )
            .await;
            assert_eq!(
                aggregate.first().map(String::as_str),
                Some("SCAN t6"),
                "file_backed={file_backed}: {aggregate:?}"
            );
            assert_eq!(
                aggregate
                    .iter()
                    .filter(|detail| detail.starts_with("SCAN "))
                    .count(),
                1,
                "file_backed={file_backed}: {aggregate:?}"
            );

            // A rowid pin picks the driver.
            let pinned = eqp(
                &f,
                "SELECT t1.x1, p.code, c.w FROM t1, c, p \
                 WHERE c.pid = p.id AND p.n = t1.a1 AND p.id = 4",
            )
            .await;
            assert_eq!(
                pinned.first().map(String::as_str),
                Some("SEARCH p USING INTEGER PRIMARY KEY (rowid=?)"),
                "file_backed={file_backed}: {pinned:?}"
            );
            assert_eq!(pinned.len(), 3, "file_backed={file_backed}: {pinned:?}");

            let cross = eqp(
                &f,
                "SELECT x5, x3, x6 FROM t5 CROSS JOIN t3 CROSS JOIN t6 WHERE a5=b3 AND a3=b6",
            )
            .await;
            assert_eq!(
                cross.first().map(String::as_str),
                Some("SCAN t5"),
                "file_backed={file_backed}: a CROSS JOIN must keep its written order: {cross:?}"
            );

            // bd-gixsh: the rowid pin drives, t5 is scanned before t6 (its
            // rows key t6's lookup), the rest are scanned in written order.
            let product = eqp(
                &f,
                &format!("SELECT count(*) FROM {PRODUCT_FROM} WHERE {PRODUCT_WHERE}"),
            )
            .await;
            assert_eq!(
                product,
                [
                    "SEARCH t2 USING INTEGER PRIMARY KEY (rowid=?)",
                    "SCAN t5",
                    "SEARCH t6 USING INTEGER PRIMARY KEY (rowid=?)",
                    "SCAN t1",
                    "SCAN t3",
                    "SCAN t7",
                ],
                "file_backed={file_backed}"
            );
            // A table a WHERE term on it alone filters drives the loops.
            let theta = eqp(
                &f,
                "SELECT a1, a3, a4 FROM t1, t3, t4 \
                 WHERE a3 = b1 AND b4 < a1 AND x4 > 'table t4 row 5'",
            )
            .await;
            assert_eq!(
                theta,
                [
                    "SCAN t4",
                    "SCAN t1",
                    "SEARCH t3 USING INTEGER PRIMARY KEY (rowid=?)",
                ],
                "file_backed={file_backed}"
            );
            // Negative case: an equality no index serves (b2 = b3) is the
            // executor's hash join, not a scan level comparing every pair;
            // the VDBE would start from the rowid pin on t1.
            let hashed = eqp(&f, "SELECT x1, x2, x3 FROM t1, t2, t3 WHERE a1 = 2 AND b2 = b3").await;
            assert_eq!(
                hashed.first().map(String::as_str),
                Some("SCAN t1"),
                "file_backed={file_backed}: an unindexed equality must stay a hash join: {hashed:?}"
            );
            f.close().await.unwrap();
        }
    });
}
