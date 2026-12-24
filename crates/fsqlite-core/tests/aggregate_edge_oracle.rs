#![recursion_limit = "512"]

//! Differential oracle: aggregate-function edge cases vs rusqlite (bundled
//! SQLite 3.53). A probe sweep found this surface stock-correct across 18 cases;
//! this keeper locks it in.
//!
//! Covers count(*) vs count(col) vs count(DISTINCT), sum/total/avg NULL-skipping
//! and empty-set behaviour (sum/avg/min/max -> NULL, total -> 0.0), min/max
//! NULL-skipping and mixed storage-class ordering, group_concat (default and
//! custom separator, in-aggregate ORDER BY, DISTINCT, empty -> NULL), the FILTER
//! clause, grouped aggregates, the result affinities (sum of mixed -> real, avg
//! always real), and subqueries in the expression around an aggregate.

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

async fn agree(setup: &[&str], sql: &str, msg: &str) {
    let f = Connection::open(":memory:").await.unwrap();
    let r = rusqlite::Connection::open_in_memory().unwrap();
    for s in setup {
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

/// x with NULLs + duplicates across two groups.
const V: &[&str] = &[
    "CREATE TABLE v(x INT, g TEXT)",
    "INSERT INTO v VALUES (3,'a'),(1,'a'),(NULL,'a'),(2,'b'),(2,'b'),(NULL,'b')",
];

#[test]
fn count_sum_avg_null_semantics() {
    asupersync::test_utils::run_test(|| async {
        agree(
            V,
            "SELECT count(*), count(x), count(DISTINCT x) FROM v",
            "count variants",
        )
        .await;
        agree(V, "SELECT sum(x), total(x) FROM v", "sum/total skip NULL").await;
        agree(
            &["CREATE TABLE v(x INT)"],
            "SELECT sum(x), total(x), count(x) FROM v",
            "empty: sum NULL, total 0.0",
        )
        .await;
        agree(
            &[
                "CREATE TABLE v(x INT)",
                "INSERT INTO v VALUES (NULL),(NULL)",
            ],
            "SELECT sum(x), total(x) FROM v",
            "all-NULL: sum NULL, total 0.0",
        )
        .await;
        agree(V, "SELECT avg(x) FROM v", "avg skips NULL").await;
        agree(
            &["CREATE TABLE v(x INT)", "INSERT INTO v VALUES (2),(4)"],
            "SELECT avg(x), typeof(avg(x)) FROM v",
            "avg is always real",
        )
        .await;
    });
}

#[test]
fn min_max() {
    asupersync::test_utils::run_test(|| async {
        agree(V, "SELECT min(x), max(x) FROM v", "min/max skip NULL").await;
        agree(
            &["CREATE TABLE v(x INT)"],
            "SELECT min(x), max(x) FROM v",
            "min/max over empty are NULL",
        )
        .await;
        agree(
            &[
                "CREATE TABLE v(x)",
                "INSERT INTO v VALUES (5),('abc'),(2.5),(X'ff')",
            ],
            "SELECT quote(max(x)), quote(min(x)) FROM v",
            "min/max across storage classes",
        )
        .await;
    });
}

#[test]
fn group_concat_variants() {
    asupersync::test_utils::run_test(|| async {
        agree(
            V,
            "SELECT group_concat(x) FROM (SELECT x FROM v ORDER BY x)",
            "default separator, skips NULL",
        )
        .await;
        agree(
            V,
            "SELECT group_concat(x, '|') FROM (SELECT x FROM v ORDER BY x)",
            "custom separator",
        )
        .await;
        agree(
            V,
            "SELECT group_concat(x ORDER BY x DESC) FROM v",
            "in-aggregate ORDER BY",
        )
        .await;
        agree(
            V,
            "SELECT group_concat(DISTINCT x) FROM (SELECT x FROM v WHERE x IS NOT NULL ORDER BY x)",
            "DISTINCT",
        )
        .await;
        agree(
            &["CREATE TABLE v(x INT)"],
            "SELECT group_concat(x) FROM v",
            "empty -> NULL",
        )
        .await;
    });
}

#[test]
fn grouped_and_filter_and_affinity() {
    asupersync::test_utils::run_test(|| async {
        agree(
            V,
            "SELECT g, sum(x), count(x), count(*) FROM v GROUP BY g ORDER BY g",
            "grouped sum/count",
        )
        .await;
        agree(
            V,
            "SELECT g, count(DISTINCT x) FROM v GROUP BY g ORDER BY g",
            "grouped count(DISTINCT)",
        )
        .await;
        agree(
            V,
            "SELECT sum(x) FILTER (WHERE x > 1), count(*) FILTER (WHERE x IS NOT NULL) FROM v",
            "FILTER clause",
        )
        .await;
        agree(
            &["CREATE TABLE v(x)", "INSERT INTO v VALUES (1),(2.5),(3)"],
            "SELECT sum(x), typeof(sum(x)) FROM v",
            "sum of mixed -> real",
        )
        .await;
    });
}

/// Five groups over x: NULLs, a real, a text value and a group that sums to
/// NULL, so the derived tables below carry NULL, integer, real and text rows.
const W: &[&str] = &[
    "CREATE TABLE w(id INTEGER PRIMARY KEY, g INT, x)",
    "INSERT INTO w VALUES (1,1,3),(2,1,NULL),(3,1,3),(4,2,NULL),(5,3,2.5),(6,3,7),\
     (7,4,'x'),(8,5,-4),(9,5,NULL)",
];

/// bd-w4pr1.12 (lever GB1): built-in aggregates of a derived table's plain
/// column read the group's values in place. NULL rows stay out of count, sum,
/// total, avg, min, max and group_concat; FILTER keeps only its rows; DISTINCT,
/// in-aggregate ORDER BY and expression arguments keep the collecting path.
#[test]
fn derived_table_column_aggregates() {
    asupersync::test_utils::run_test(|| async {
        agree(
            W,
            "SELECT count(*), count(n), sum(n), total(n), avg(n), min(n), max(n) \
             FROM (SELECT g, sum(x) n FROM w GROUP BY g)",
            "aggregates of a derived column with a NULL row",
        )
        .await;
        agree(
            W,
            "SELECT group_concat(m), group_concat(m, '-'), min(m), max(m), count(m) \
             FROM (SELECT g, max(x) m FROM w GROUP BY g ORDER BY g)",
            "mixed storage classes and separators",
        )
        .await;
        agree(
            W,
            "SELECT sum(n) FILTER (WHERE g > 1), count(n) FILTER (WHERE n < 7), \
             avg(n) FILTER (WHERE g <> 3) FROM (SELECT g, sum(x) n FROM w GROUP BY g)",
            "FILTER keeps only its rows",
        )
        .await;
        agree(
            W,
            "SELECT sum(DISTINCT c), count(DISTINCT c), sum(c + 1), max(c * 2) \
             FROM (SELECT g, count(x) c FROM w GROUP BY g)",
            "DISTINCT and expression arguments",
        )
        .await;
        agree(
            W,
            "SELECT group_concat(m ORDER BY g DESC), group_concat(m, ';' ORDER BY m) \
             FROM (SELECT g, max(x) m FROM w GROUP BY g)",
            "in-aggregate ORDER BY",
        )
        .await;
        agree(
            W,
            "SELECT g % 2 k, count(n), sum(n), avg(n), min(n) \
             FROM (SELECT g, sum(x) n FROM w GROUP BY g) GROUP BY k ORDER BY k",
            "grouped aggregates over a derived table",
        )
        .await;
        agree(
            W,
            "SELECT count(*), sum(n) FROM (SELECT id g, count(*) n FROM w GROUP BY id)",
            "the GROUP BY id row's shape",
        )
        .await;
    });
}

const ITEMS: &[&str] = &[
    "CREATE TABLE item(id INTEGER PRIMARY KEY, prod INT, qty INT, code TEXT, nick TEXT COLLATE NOCASE)",
    "INSERT INTO item VALUES (1,1,10,'6','AB'),(2,3,1,'2','b'),(3,1,2,'3','c'),(4,2,4,'4','d'),\
     (5,4,3,'5','e'),(6,9,1,'6','f')",
    "CREATE TABLE tag(prod INT, word TEXT)",
    "INSERT INTO tag VALUES (1,'ab'),(1,'x'),(2,'y')",
];

/// bd-aggbs: an expression over finished aggregates also reads the row that
/// SQLite takes bare columns from. It used to read NULL there.
#[test]
fn values_of_the_row_beside_an_aggregate() {
    let has_tag = "EXISTS (SELECT 1 FROM tag WHERE tag.prod = item.prod)";
    let outputs = [
        "qty + count(*)".to_owned(),
        "count(*) || rowid".to_owned(),
        "item.qty * 2 + count(*) + id".to_owned(),
        "json_array(qty, count(*), max(prod, 2))".to_owned(),
        "typeof(qty) || count(*)".to_owned(),
        "CASE WHEN count(*) > 3 THEN prod ELSE -prod END".to_owned(),
        "count(*) BETWEEN qty AND 9".to_owned(),
        "count(*) IN (6, qty)".to_owned(),
        "min(qty, count(*))".to_owned(),
        "count(*) FILTER (WHERE qty > 2) + qty".to_owned(),
        "group_concat(qty) || prod".to_owned(),
        "sum(qty) + qty * (SELECT max(prod) FROM tag)".to_owned(),
        // The column brings its affinity and collation to a comparison.
        "code = count(*)".to_owned(),
        "count(*) = code".to_owned(),
        "group_concat(DISTINCT lower(nick)) = nick || ',b,c,d,e,f'".to_owned(),
        "(SELECT max(word) FROM tag WHERE prod = 1) = nick OR count(*) = 0".to_owned(),
        "substr(group_concat(lower(nick)), 1, 2) = nick".to_owned(),
        // Subqueries over the row, and over nothing but their own table.
        format!("json_array({has_tag}, count(*))"),
        format!("iif({has_tag}, count(*), 0) + 1"),
        "json_object('n', count(*), 't', (SELECT count(*) FROM tag WHERE tag.prod = item.prod))"
            .to_owned(),
        "count(*) + (qty IN (SELECT 10 FROM tag WHERE tag.prod = item.prod))".to_owned(),
        "iif(count(*) > 1, (SELECT max(word) FROM tag), (SELECT min(word) FROM tag))".to_owned(),
        "count(*) IN (SELECT 6 FROM tag)".to_owned(),
    ];
    let mut queries = Vec::new();
    for output in &outputs {
        queries.push(format!("SELECT {output} FROM item"));
        queries.push(format!("SELECT {output}, prod FROM item WHERE id > 1"));
        queries.push(format!("SELECT {output} FROM item WHERE id > 99"));
        queries.push(format!("SELECT x FROM (SELECT {output} AS x FROM item)"));
        queries.push(format!(
            "SELECT word, CASE WHEN word > 'a' THEN (SELECT {output} FROM item) END FROM tag"
        ));
    }
    for having in [
        has_tag.to_owned(),
        format!("NOT {has_tag}"),
        format!("{has_tag} AND count(*) > 1"),
        format!("json_array({has_tag}, count(*)) = '[1,6]'"),
        "qty + count(*) > 15".to_owned(),
        "(SELECT count(*) FROM tag WHERE tag.prod = item.prod) = 2".to_owned(),
        "count(*) > 1 AND qty IN (SELECT 10 FROM tag)".to_owned(),
    ] {
        queries.push(format!("SELECT count(*) FROM item HAVING {having}"));
        queries.push(format!("SELECT count(*), prod FROM item WHERE id > 1 HAVING {having}"));
        queries.push(format!("SELECT count(*) FROM item WHERE id > 99 HAVING {having}"));
    }
    asupersync::test_utils::run_test(|| async {
        let f = Connection::open(":memory:").await.unwrap();
        let r = rusqlite::Connection::open_in_memory().unwrap();
        for s in ITEMS {
            f.execute(s).await.unwrap();
            r.execute_batch(s).unwrap();
        }
        let mut wrong = Vec::new();
        for sql in &queries {
            let stock = rq(&r, sql);
            let prepared = match f.prepare(sql).await {
                Ok(statement) => statement.query().await.map_or_else(
                    |e| vec![vec![format!("<ERR {e:?}>")]],
                    |rows| {
                        rows.iter()
                            .map(|row| row.values().iter().map(tag_f).collect())
                            .collect()
                    },
                ),
                Err(e) => vec![vec![format!("<ERR {e:?}>")]],
            };
            for (how, ours) in [("query", fq(&f, sql).await), ("prepared", prepared)] {
                if ours != stock {
                    wrong.push(format!("{how} `{sql}`\n    ours  {ours:?}\n    stock {stock:?}"));
                }
            }
        }
        assert!(
            wrong.is_empty(),
            "{} of {} differ:\n{}",
            wrong.len(),
            queries.len() * 2,
            wrong.join("\n")
        );
    });
}

/// bd-aggin: a subquery with ORDER BY, LIMIT, OFFSET or `*` reads only its own
/// table, so an IN over it beside an aggregate waits for the aggregate. It was
/// taken for a value of the scanned row and read count(*) before there was one,
/// giving NULL, where main stopped with an internal error. A correlated one
/// still runs for its row.
#[test]
fn subqueries_with_order_by_limit_or_star_beside_an_aggregate() {
    const SETUP: &[&str] = &[
        "CREATE TABLE p(id INTEGER PRIMARY KEY, v INTEGER, w TEXT, k INT)",
        "INSERT INTO p VALUES (1,10,'10',1),(2,20,'20',1),(3,30,'30',2)",
        "CREATE TABLE c(id INTEGER PRIMARY KEY, p INTEGER, t INTEGER)",
        "INSERT INTO c VALUES (100,1,1),(101,1,1),(102,2,3)",
        "CREATE TABLE one(a)",
        "INSERT INTO one VALUES (3)",
    ];
    asupersync::test_utils::run_test(|| async {
        for sql in [
            "SELECT count(*) IN (SELECT t FROM c ORDER BY t DESC LIMIT 1) FROM p",
            "SELECT count(*) IN (SELECT t FROM c ORDER BY t) FROM p",
            "SELECT count(*) + 0 IN (SELECT t FROM c LIMIT 1 OFFSET 2) FROM p",
            "SELECT sum(v) IN (SELECT 60 FROM c LIMIT 1), count(*) FROM p",
            "SELECT count(*) IN one, count(*) IN (SELECT * FROM one), \
             max(v) IN (SELECT one.* FROM one) FROM p",
            "SELECT count(*) NOT IN (SELECT t FROM c ORDER BY 1 LIMIT 2) FROM p",
            "SELECT count(*) IN (SELECT p FROM c ORDER BY p LIMIT 1) FROM p",
            // Grouped, in HAVING, and a scalar subquery beside the aggregate.
            "SELECT k, count(*) IN (SELECT t FROM c ORDER BY t DESC LIMIT 1) FROM p GROUP BY k",
            "SELECT k FROM p GROUP BY k \
             HAVING count(*) IN (SELECT t FROM c ORDER BY t LIMIT 1)",
            "SELECT (SELECT t FROM c ORDER BY t DESC LIMIT 1) + count(*) FROM p",
            // A correlated one reads its row each time.
            "SELECT id, (SELECT t FROM c WHERE c.p = p.id ORDER BY t DESC LIMIT 1) FROM p",
            "SELECT max(v), (SELECT t FROM c WHERE c.p = p.id ORDER BY t LIMIT 1) FROM p",
            "SELECT count(*), (SELECT t FROM c WHERE c.p = p.id ORDER BY t DESC LIMIT 1) FROM p",
            "SELECT count(*) IN (SELECT t FROM c WHERE c.p = p.id ORDER BY t LIMIT 1) FROM p",
        ] {
            agree(SETUP, sql, "a subquery with ORDER BY, LIMIT or * beside an aggregate").await;
        }
    });
}

/// `count(*) IN (SELECT ...)` and `EXISTS (...)` beside an aggregate, without
/// GROUP BY, used to stop with an internal error (bd-aggin). The five one-row
/// MIN/MAX plans evaluate that expression too.
#[test]
fn subqueries_around_an_aggregate() {
    const SETUP: &[&str] = &[
        "CREATE TABLE p(id INTEGER PRIMARY KEY, v INTEGER, w TEXT, n TEXT COLLATE NOCASE, k INT)",
        "CREATE INDEX pv ON p(v)",
        "CREATE INDEX pkv ON p(k, v)",
        "INSERT INTO p VALUES (1,10,'10','a',1),(2,20,'20','B',1),(3,30,'30','c',2)",
        "CREATE TABLE c(id INTEGER PRIMARY KEY, p INTEGER, t INTEGER, x TEXT, y)",
        "INSERT INTO c VALUES (100,1,1,'3','3'),(101,1,1,'30',3),(102,2,3,'C',30)",
    ];
    asupersync::test_utils::run_test(|| async {
        for sql in [
            "SELECT count(*) IN (SELECT t FROM c) FROM p",
            "SELECT count(*) NOT IN (SELECT t FROM c), count(*) FROM p",
            "SELECT count(*) IN (SELECT t FROM c WHERE id = 101) + 1, count(*) FROM p WHERE id = 1",
            "SELECT count(*) + (count(*) IN (SELECT t FROM c)) FROM p",
            "SELECT count(*) IN (SELECT t FROM c WHERE 0) FROM p",
            "SELECT count(*) IN (SELECT t FROM c ORDER BY t DESC LIMIT 1) FROM p",
            "SELECT count(*) IN (SELECT t FROM c WHERE t IN (SELECT id FROM p)) FROM p",
            // One subquery behind an OR, the other not.
            "SELECT min(w) FILTER (WHERE v IS NULL OR v IN (SELECT y FROM c)) \
             > (count(*) IN (SELECT max(t) FROM c)) FROM p",
            "SELECT count(*) IN (SELECT t FROM c), id FROM p",
            "SELECT count(*) IN (SELECT t FROM c) FROM p HAVING count(*) > 5",
            "SELECT DISTINCT count(*) IN (SELECT t FROM c) FROM p",
            "SELECT abs(count(*) IN (SELECT t FROM c)), sum(v) IN (SELECT 60) FROM p",
            "SELECT CASE WHEN count(*) IN (SELECT t FROM c) THEN 'yes' ELSE 'no' END FROM p",
            "SELECT EXISTS (SELECT 1 FROM c WHERE t = 3) AND count(*) > 1 FROM p",
            "SELECT NOT EXISTS (SELECT 1 FROM c WHERE t = 4) + sum(v) FROM p",
            "SELECT count(*) BETWEEN 1 AND 2 + EXISTS (SELECT 1 FROM c) FROM p",
            "WITH k(a) AS (SELECT 3) SELECT count(*) IN (SELECT a FROM k), count(*) IN k FROM p",
            // An aggregate brings no affinity and no collation.
            "SELECT count(*) IN (SELECT x FROM c), count(*) IN (SELECT y FROM c) FROM p",
            "SELECT max(v) IN (SELECT x FROM c), max(w) IN (SELECT y FROM c) FROM p",
            "SELECT max(v) = CAST('30' AS TEXT), max(w) = 30, max(w) IN (30) FROM p",
            "SELECT max(n) IN (SELECT x FROM c), max(n) COLLATE NOCASE IN (SELECT x FROM c) FROM p",
            // One-row plans: rowid end, index end, range, rowid range, prefix.
            "SELECT max(id) IN (SELECT t FROM c) FROM p",
            "SELECT max(v) IN (SELECT y FROM c) FROM p",
            "SELECT min(v) IN (SELECT 20 FROM c) FROM p WHERE v > 15",
            "SELECT min(id) IN (SELECT p FROM c) FROM p WHERE id > 1",
            "SELECT max(v) IN (SELECT 20 FROM c) FROM p WHERE k = 1",
            "SELECT coalesce(max(v), 0) IN (SELECT v FROM p) FROM p",
            "SELECT coalesce(min(v), 3) IN (SELECT t FROM c) FROM p WHERE v > 150",
            // Nested, and naming the outer row.
            "SELECT id, (SELECT count(*) IN (SELECT t FROM c AS c2) FROM c WHERE c.p = p.id) FROM p",
            "SELECT id, (SELECT count(*) IN (SELECT t FROM c AS c2 WHERE c2.p = p.id) \
             FROM c WHERE c.p = p.id) FROM p",
            "SELECT id, (SELECT max(t) + count(*) IN (SELECT t FROM c AS c2) \
             FROM c WHERE c.p = p.id AND c.t IN (SELECT id FROM p)) FROM p",
            "SELECT id FROM p WHERE (SELECT count(*) IN (SELECT t FROM c AS c2) \
             FROM c WHERE c.p = p.id)",
            "SELECT count(*) IN (SELECT t FROM c WHERE c.p = p.id) FROM p WHERE id = 2",
            // Beside max() and min() the outer row is the one that holds the
            // extremum, here the last or the first.
            "SELECT max(v), 3 IN (SELECT p + t FROM c WHERE c.p < p.id) FROM p",
            "SELECT max(v) IN (SELECT 30 FROM c WHERE c.p = p.id - 1) FROM p",
            "SELECT min(v) IN (SELECT 10 FROM c WHERE c.p = p.id), min(v) FROM p",
            "SELECT min(-v) NOT IN (SELECT -30 FROM c WHERE c.t = p.id), count(*) FROM p",
            "SELECT max(v), coalesce(max(v) IN (SELECT 30 FROM c WHERE c.t = p.id), 9) FROM p",
            "SELECT max(v) FROM p HAVING max(v) IN (SELECT 30 FROM c WHERE c.t = p.id)",
            "SELECT k, max(v), 2 IN (SELECT c.p FROM c WHERE c.p <= p.id) FROM p GROUP BY k",
            "SELECT max(v), count(*) IN (SELECT t FROM c) FROM p",
        ] {
            agree(SETUP, sql, "subquery around an aggregate").await;
        }
    });
}

/// `LIKE`, `GLOB`, `->` and `->>` over an aggregate read NULL when a join or a
/// derived table fed it (bd-aggop).
#[test]
fn patterns_and_arrows_around_an_aggregate() {
    const SETUP: &[&str] = &[
        "CREATE TABLE g(id INTEGER PRIMARY KEY, a INTEGER, b TEXT)",
        "CREATE TABLE h(k INTEGER PRIMARY KEY, x INTEGER)",
        "INSERT INTO g VALUES (1,1,'1'),(2,2,'2'),(3,2,'x_y')",
        "INSERT INTO h VALUES (2,7),(3,NULL)",
    ];
    asupersync::test_utils::run_test(|| async {
        for from in [
            "g JOIN h ON h.k = g.id",
            "g JOIN h ON h.k = g.id WHERE 0",
            "g LEFT JOIN h ON h.k = g.id",
            "(SELECT * FROM g)",
            "(SELECT * FROM g LIMIT 0)",
            "g",
        ] {
            for expr in [
                "count(*) LIKE 2, count(*) NOT LIKE 2, 'X' LIKE 'x'",
                "count(*) GLOB 2, count(*) NOT GLOB '[0-9]'",
                "group_concat(b) LIKE '%x!_y' ESCAPE '!'",
                "'a' || count(*) LIKE 'A%', count(*) LIKE NULL, NULL LIKE count(*)",
                "CASE WHEN max(b) LIKE 'x%' THEN 'x' ELSE count(*) END",
                "json_array(count(*)) -> 0, json_array(count(*)) ->> 0",
                "json_group_array(b) -> 1, json_group_array(b) ->> '$[1]'",
                "json_object('c', json_array(count(*)) -> '$')",
                "json_array('p', 'q', 'r', 's') ->> count(*)",
            ] {
                let sql = format!("SELECT {expr} FROM {from}");
                agree(SETUP, &sql, "an operator over an aggregate").await;
            }
        }
        for sql in [
            "SELECT count(*) FROM g JOIN h ON h.k = g.id HAVING count(*) LIKE 2",
            "SELECT count(*) FROM g JOIN h ON h.k = g.id HAVING count(*) LIKE 3",
            "SELECT a, count(*) LIKE 2 FROM g JOIN h ON h.k = g.id GROUP BY a",
            "SELECT a FROM (SELECT * FROM g) GROUP BY a ORDER BY count(*) LIKE 2 DESC",
        ] {
            agree(SETUP, sql, "an operator over an aggregate").await;
        }
    });
}

/// A subquery inside an aggregate reads the aggregate's own row. When the
/// aggregate stood in a larger expression or in HAVING, the subquery ran once
/// for the group, so `round(sum(qty * (SELECT price ...)))` used one price for
/// every line; behind an AND it stopped the statement (bd-aggsq).
#[test]
fn aggregates_over_correlated_subqueries() {
    const SETUP: &[&str] = &[
        "CREATE TABLE prod(id INTEGER PRIMARY KEY, price REAL, name TEXT COLLATE NOCASE)",
        "CREATE TABLE item(id INTEGER PRIMARY KEY, ord INTEGER, prod INTEGER, qty INTEGER)",
        "CREATE TABLE ord(id INTEGER PRIMARY KEY, cust TEXT)",
        "CREATE TABLE tag(prod INTEGER, t TEXT)",
        "INSERT INTO prod VALUES (1,1.5,'nut'),(2,2.5,'bolt'),(3,10.0,'NUT'),(4,4.0,'saw')",
        "INSERT INTO ord VALUES (1,'ann'),(2,'bob'),(3,'cy')",
        // By id and by prod in the same order, so an aggregate without ORDER BY
        // reads a group the same way under any join order.
        "INSERT INTO item VALUES (1,1,1,10),(2,1,3,1),(3,2,1,2),(4,2,2,4),(5,2,4,3),(6,2,9,1)",
        "INSERT INTO tag VALUES (1,'a'),(1,'b'),(2,'c')",
    ];
    const PRICE: &str = "(SELECT p.price FROM prod p WHERE p.id = item.prod)";
    const NAME: &str = "(SELECT p.name FROM prod p WHERE p.id = item.prod)";
    const TAGS: &str = "(SELECT json_group_array(t) FROM tag WHERE tag.prod = item.prod)";
    const TAGGED: &str = "EXISTS (SELECT 1 FROM tag WHERE tag.prod = item.prod)";
    asupersync::test_utils::run_test(|| async {
        for expr in [
            format!("round(sum(qty * {PRICE}), 2), sum(qty * {PRICE})"),
            format!("sum(qty * {PRICE}) / count(*), sum(qty) - sum(qty * {PRICE})"),
            format!("sum(qty * {PRICE}) - sum(qty) * (SELECT avg(price) FROM prod)"),
            format!("sum(qty * {PRICE}) / (SELECT count(*) FROM item j WHERE j.ord = item.ord)"),
            format!("max({NAME}) || '!', count(DISTINCT {NAME}) + 0"),
            format!("max({PRICE}) + 0, qty, max({PRICE}) + qty"),
            format!("max({PRICE}), qty, {TAGGED}"),
            format!("count(*) - sum({TAGGED}), total(iif({TAGGED}, qty, 0)) + 0"),
            format!("sum({TAGGED} AND qty > 2) + 1, sum({TAGGED} OR qty = 1) + 1"),
            "sum(prod IN (SELECT prod FROM tag) AND qty > 2) + 1".to_owned(),
            "100.0 * sum(prod IN (SELECT t.prod FROM tag t WHERE t.prod = item.prod))".to_owned(),
            // FILTER, ORDER BY, the second argument.
            format!("sum(qty) FILTER (WHERE {PRICE} > 2) * 2"),
            "count(*) FILTER (WHERE prod IN (SELECT prod FROM tag) AND qty > 2) + 1".to_owned(),
            format!("group_concat(qty ORDER BY {PRICE} DESC) || ''"),
            format!("group_concat(qty ORDER BY {NAME}, qty) || ''"),
            format!("group_concat(qty, coalesce({NAME}, '-') ORDER BY qty, prod) || ''"),
            // JSON stays JSON, text stays text.
            format!("json_group_array({NAME}) || '', json_group_array({TAGS}) || ''"),
            format!(
                "json_group_array(json({TAGS})), json_object('t', json_group_array(json({TAGS})))"
            ),
            format!("json_object('n', json_group_object(item.id, {NAME}))"),
            format!("json_group_array(json_object('p', prod, 'n', {NAME})) || ''"),
            format!("json_group_array(iif({TAGGED}, json({TAGS}), {NAME})) || ''"),
            format!("json_group_array(iif({TAGGED}, '[1]', 0) ORDER BY {PRICE}) || ''"),
            format!("json_object('t', iif({TAGGED}, json_group_array(qty), 0))"),
        ] {
            for sql in [
                format!("SELECT {expr} FROM item"),
                format!("SELECT ord, {expr} FROM item GROUP BY ord"),
                format!("SELECT {expr} FROM item JOIN ord ON ord.id = item.ord"),
                format!(
                    "SELECT cust, {expr} FROM ord JOIN item ON item.ord = ord.id GROUP BY cust"
                ),
                format!("SELECT {expr} FROM item WHERE 0"),
                format!("SELECT ord, {expr} FROM (SELECT * FROM item) AS item GROUP BY ord"),
            ] {
                agree(SETUP, &sql, "a subquery inside an aggregate").await;
            }
        }
        for sql in [
            format!("SELECT ord FROM item GROUP BY ord HAVING sum(qty * {PRICE}) > 25"),
            format!("SELECT ord FROM item GROUP BY ord HAVING sum(qty * {PRICE}) >= 25"),
            format!("SELECT ord, count(*) FROM item GROUP BY ord HAVING sum({TAGGED}) = 1"),
            format!("SELECT ord FROM item GROUP BY ord HAVING max({PRICE}) > qty"),
            format!("SELECT ord FROM item GROUP BY ord ORDER BY round(avg({PRICE}), 1)"),
            format!(
                "SELECT ord FROM item GROUP BY ord ORDER BY abs(sum({TAGGED} AND qty > 2)) DESC"
            ),
            format!("SELECT ord, abs(sum(qty * {PRICE})) FROM item GROUP BY ord LIMIT 1 OFFSET 1"),
            format!(
                "SELECT ord FROM item GROUP BY ord \
                 HAVING count(*) FILTER (WHERE prod IN (SELECT prod FROM tag) AND qty > 2) > 1"
            ),
            format!(
                "SELECT cust, total(qty * {PRICE}) + 0 FROM ord LEFT JOIN item ON item.ord = ord.id \
                 GROUP BY cust HAVING count(item.id) = 0 OR sum({PRICE}) > 12"
            ),
            // A branch no row takes must not run its subquery.
            "SELECT sum(CASE WHEN qty > 99 THEN (SELECT abs(-9223372036854775808) \
             FROM tag WHERE tag.prod = item.prod) ELSE qty END) + 0 FROM item"
                .to_owned(),
        ] {
            agree(SETUP, &sql, "a subquery inside an aggregate").await;
        }
    });
}

/// bd-lgrcp: a correlated scalar subquery that reads two outer columns, inside
/// an aggregate that is itself an operand (`COALESCE(SUM(...))`, `1 + SUM(...)`),
/// reused the first row's value for every row: 3 for a sum of 1 + 4 + 9. A bare
/// aggregate, grouped or not, was right.
#[test]
fn correlated_subqueries_on_two_outer_columns_inside_an_aggregate() {
    const SETUP: &[&str] = &[
        "CREATE TABLE p(id INTEGER PRIMARY KEY, g, name)",
        "INSERT INTO p VALUES (1,1,'a'),(2,1,'bbbb'),(3,1,'ccccccccc')",
        "CREATE TABLE c(id INTEGER PRIMARY KEY, g, pid)",
        "INSERT INTO c VALUES (1,1,1),(2,1,2),(3,1,3)",
    ];
    let both = "(SELECT length(p.name) FROM p WHERE p.id = c.pid AND p.g = c.g)";
    asupersync::test_utils::run_test(|| async move {
        for sql in [
            format!("SELECT COALESCE(SUM({both}), 0) FROM c"),
            format!("SELECT COALESCE(SUM({both}), 0) FROM c GROUP BY g"),
            format!("SELECT COALESCE(SUM({both}), 0), count(*) FROM c GROUP BY g"),
            format!("SELECT 1 + SUM({both}) FROM c"),
            format!("SELECT total({both}) + 0 FROM c"),
            format!("SELECT COALESCE(MAX({both}), 0) FROM c"),
            format!("SELECT group_concat({both}) || '' FROM c"),
            "SELECT COALESCE(SUM((SELECT length(p.name) FROM p \
             WHERE p.g = c.g AND p.id = c.pid)), 0) FROM c"
                .to_owned(),
            "SELECT COALESCE(SUM((SELECT length(p.name) FROM p \
             WHERE p.id = c.pid AND c.g = 1)), 0) FROM c"
                .to_owned(),
            // Right before the fix as well.
            format!("SELECT SUM({both}), MAX({both}), MIN({both}) FROM c"),
            format!("SELECT SUM({both}) FROM c GROUP BY g"),
            "SELECT COALESCE(SUM((SELECT length(p.name) FROM p WHERE p.id = c.pid)), 0) FROM c"
                .to_owned(),
        ] {
            agree(SETUP, &sql, "a correlated subquery inside an aggregate").await;
        }
    });
}
