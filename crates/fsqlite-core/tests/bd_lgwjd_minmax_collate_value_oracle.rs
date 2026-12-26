#![recursion_limit = "512"]

//! bd-lgwjd (REVIEW3-P2): `min()/max()` must compute the extremum VALUE under a
//! column's DECLARED collation (`name TEXT COLLATE NOCASE`), not BINARY, in the
//! multi-aggregate and explicit-GROUP BY lanes — and `max` must break
//! collation-equal ties FIRST-wins like stock `minmaxStep`, not last-wins.
//!
//! (a) The collated-extremum VALUE path only fired when a `JoinEvalCollationContext`
//!     was installed; multi-aggregate expressions (`max(name)||min(name)`) and the
//!     explicit-GROUP BY lane did not install it, so they fell back to BINARY.
//! (b) `compute_aggregate_ext_collated` used `Iterator::max_by` (last-wins on ties);
//!     stock is first-wins.
//!
//! Differential against rusqlite (bundled C SQLite) — the oracle.

use fsqlite_core::connection::Connection;
use fsqlite_types::value::SqliteValue;

/// Flatten a one-row / one-or-two-column result to a `|`-joined text form so
/// frank and stock can be compared without per-type plumbing.
fn frank_row_text(rows: &[fsqlite_core::connection::Row]) -> String {
    rows.iter()
        .map(|row| {
            row.values()
                .iter()
                .map(|v| match v {
                    SqliteValue::Null => "NULL".to_owned(),
                    SqliteValue::Integer(n) => n.to_string(),
                    SqliteValue::Float(f) => format!("{f}"),
                    SqliteValue::Text(s) => s.to_string(),
                    SqliteValue::Blob(b) => format!("blob:{}", b.len()),
                })
                .collect::<Vec<_>>()
                .join("|")
        })
        .collect::<Vec<_>>()
        .join("\n")
}

fn stock_row_text(conn: &rusqlite::Connection, sql: &str) -> String {
    let mut stmt = conn.prepare(sql).unwrap();
    let ncols = stmt.column_count();
    let rows: Vec<String> = stmt
        .query_map([], |r| {
            let cells: Vec<String> = (0..ncols)
                .map(|i| match r.get_ref(i).unwrap() {
                    rusqlite::types::ValueRef::Null => "NULL".to_owned(),
                    rusqlite::types::ValueRef::Integer(n) => n.to_string(),
                    rusqlite::types::ValueRef::Real(f) => format!("{f}"),
                    rusqlite::types::ValueRef::Text(t) => String::from_utf8_lossy(t).into_owned(),
                    rusqlite::types::ValueRef::Blob(b) => format!("blob:{}", b.len()),
                })
                .collect();
            Ok(cells.join("|"))
        })
        .unwrap()
        .map(std::result::Result::unwrap)
        .collect();
    rows.join("\n")
}

/// Build the same schema/rows in stock and frank, then assert every query agrees.
async fn assert_frank_matches_stock(schema: &[&str], rows: &[&str], queries: &[&str]) {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("bd_lgwjd.db");

    // Stock builds the fixture (so the on-disk collation metadata is stock's).
    {
        let stock = rusqlite::Connection::open(&db_path).unwrap();
        for stmt in schema {
            stock.execute_batch(stmt).unwrap();
        }
        for stmt in rows {
            stock.execute_batch(stmt).unwrap();
        }
    }
    let stock = rusqlite::Connection::open(&db_path).unwrap();

    let conn = Connection::open(db_path.to_str().unwrap()).await.unwrap();
    for q in queries {
        let frank = frank_row_text(&conn.query(q).await.unwrap());
        let want = stock_row_text(&stock, q);
        assert_eq!(
            frank, want,
            "bd-lgwjd: frank diverged from stock on `{q}` (frank={frank:?} stock={want:?})"
        );
    }
}

/// (a) declared-collation VALUE in multi-aggregate + GROUP BY lanes.
/// NOCASE order: 'a3' < 'q1' < 'Z1'; BINARY order: 'Z1' < 'a3' < 'q1'. So the
/// NOCASE extremum VALUE differs from BINARY, exposing the fallback.
#[test]
fn bd_lgwjd_declared_collation_minmax_value_multi_agg_and_group_by() {
    asupersync::test_utils::run_test(|| async {
        assert_frank_matches_stock(
            &["CREATE TABLE prod(name TEXT COLLATE NOCASE);"],
            &["INSERT INTO prod(name) VALUES ('q1'), ('Z1'), ('a3');"],
            &[
                // single bare aggregate — already correct, guards against regression
                "SELECT max(name) FROM prod;",
                "SELECT min(name) FROM prod;",
                // multi-aggregate expression (no GROUP BY)
                "SELECT max(name)||min(name) FROM prod;",
                // single aggregate wrapped in an expression (single-agg wrapper lane)
                "SELECT max(name)||'' FROM prod;",
                // count + aggregate expression
                "SELECT count(*), max(name)||'' FROM prod;",
                // direct aggregate under explicit GROUP BY (substrate path)
                "SELECT max(name) FROM prod GROUP BY 1=1;",
                "SELECT min(name) FROM prod GROUP BY 1=1;",
                // aggregate expression under explicit GROUP BY (interpreter path)
                "SELECT max(name)||min(name) FROM prod GROUP BY 1=1;",
            ],
        )
        .await;
    });
}

/// (b) `max` tie-break on collation-equal values must be FIRST-wins (stock
/// minmaxStep), not last-wins (`Iterator::max_by`). Under NOCASE, 'z' and 'Z' are
/// equal; inserted 'z' first, so stock keeps 'z'. `min` is coincidentally
/// first-wins already — included as a control. The `max(v), ord` shape exercises
/// the minmax-cache VALUE lane (`compute_aggregate_ext_collated`, the reported
/// site); the bare/`||` shapes exercise the VDBE step (already first-wins).
#[test]
fn bd_lgwjd_max_collation_tie_break_is_first_wins() {
    asupersync::test_utils::run_test(|| async {
        assert_frank_matches_stock(
            &["CREATE TABLE t(v TEXT COLLATE NOCASE, ord INTEGER);"],
            &["INSERT INTO t(v, ord) VALUES ('z', 1), ('Z', 2);"],
            &[
                "SELECT max(v) FROM t;",
                "SELECT min(v) FROM t;",
                "SELECT max(v)||'' FROM t;",
                // single min/max + bare column -> minmax-cache lane
                "SELECT max(v), ord FROM t;",
                "SELECT min(v), ord FROM t;",
            ],
        )
        .await;
    });
}

/// bd-aggcl: like a comparison, `min`, `max` and a DISTINCT aggregate take a
/// COLLATE from anywhere in their argument, and a column's declared collation
/// from behind a CAST or a unary plus. Under NOCASE and under BINARY each
/// column of `t` has other extremes and another number of distinct values.
const INNER_COLLATIONS: &[&str] = &[
    "SELECT max(substr(x COLLATE NOCASE, 1)), min(substr(x COLLATE NOCASE, 1)) FROM t",
    "SELECT max(+n), min(+n), count(DISTINCT +n) FROM t",
    "SELECT max(CAST(n AS TEXT)), min(CAST(n AS TEXT)), count(DISTINCT CAST(n AS TEXT)) FROM t",
    "SELECT max(+u.n), min(CAST(u.n AS TEXT)) FROM t AS u",
    "SELECT max(x || a COLLATE NOCASE), min(x || a COLLATE NOCASE) FROM t",
    "SELECT max(coalesce(x COLLATE NOCASE, a)) FROM t",
    "SELECT max(CASE WHEN id THEN x COLLATE NOCASE END) FROM t",
    "SELECT max(max(x COLLATE NOCASE, a)), min(nullif(x, a COLLATE NOCASE)) FROM t",
    "SELECT max(substr(a, 1, length('x' COLLATE NOCASE))) FROM t",
    "SELECT max(substr(x COLLATE NOCASE, 1)) || min(+n) FROM t",
    "SELECT max(substr(x COLLATE NOCASE, 1)) FILTER (WHERE id < 4) FROM t",
    "SELECT count(DISTINCT substr(a COLLATE NOCASE, 1)), count(DISTINCT a || x COLLATE NOCASE) \
     FROM t",
    "SELECT group_concat(DISTINCT substr(a COLLATE NOCASE, 1)) FROM t",
    // The row beside the extreme goes with it.
    "SELECT id, max(substr(x COLLATE NOCASE, 1)) FROM t",
    "SELECT id, min(+n) FROM t WHERE id > 1",
    "SELECT k, max(substr(x COLLATE NOCASE, 1)), count(DISTINCT substr(a COLLATE NOCASE, 1)) \
     FROM t GROUP BY k ORDER BY k",
    "SELECT k, max(+n) FROM t GROUP BY k HAVING max(+n) = 'B' COLLATE BINARY ORDER BY k",
    "SELECT k, count(DISTINCT +n) FROM t GROUP BY k ORDER BY max(substr(x COLLATE NOCASE, 1)), k",
    "SELECT (SELECT max(substr(u.x COLLATE NOCASE, 1)) FROM t AS u WHERE u.k = t.k) FROM t \
     ORDER BY id",
    "SELECT max(substr(t.x COLLATE NOCASE, 1)), count(DISTINCT +t.n) FROM t \
     JOIN t AS u ON u.id = t.id",
    // Here nothing of a collation is left, or BINARY is the one written.
    "SELECT max(n || ''), count(DISTINCT n || ''), max(substr(n, 1)) FROM t",
    "SELECT max(+n COLLATE BINARY), count(DISTINCT substr(n COLLATE BINARY, 1)) FROM t",
    "SELECT max((SELECT n)), max((SELECT x COLLATE NOCASE)) FROM t",
    "SELECT max(y), count(DISTINCT y) FROM (SELECT substr(x COLLATE NOCASE, 1) AS y FROM t)",
];

#[test]
fn an_aggregate_compares_under_a_collation_inside_its_argument() {
    compare_in_memory_and_on_disk(
        &[
            "CREATE TABLE t (id INTEGER PRIMARY KEY, x TEXT, a TEXT, n TEXT COLLATE NOCASE, k INT)",
            "INSERT INTO t VALUES (1, 'B', 'a', 'a', 1), (2, 'a', 'B', 'B', 1), \
             (3, 'a', 'b', 'a', 2), (4, 'A', 'b', 'b', 2), (5, 'b', 'A', 'A', 2), \
             (6, 'B', 'B', 'B', 2)",
        ],
        "CREATE INDEX t_n ON t (n)",
        INNER_COLLATIONS,
    );
}

/// Ask our engine and stock every query, in memory and in a file, before and
/// after `index` is made.
fn compare_in_memory_and_on_disk(setup: &[&str], index: &str, queries: &[&str]) {
    asupersync::test_utils::run_test(|| async {
        let folder = tempfile::tempdir().unwrap();
        let file = folder.path().join("ours.db");
        let mut wrong = Vec::new();
        for path in [":memory:", file.to_str().unwrap()] {
            let stock = rusqlite::Connection::open_in_memory().unwrap();
            let ours = Connection::open(path).await.unwrap();
            for sql in setup {
                stock.execute_batch(sql).unwrap();
                ours.execute(sql).await.unwrap();
            }
            for indexed in [false, true] {
                if indexed {
                    stock.execute_batch(index).unwrap();
                    ours.execute(index).await.unwrap();
                }
                for sql in queries {
                    let answer = frank_row_text(&ours.query(sql).await.unwrap());
                    let expected = stock_row_text(&stock, sql);
                    if answer != expected {
                        wrong.push(format!(
                            "{path}, indexed: {indexed}: {sql}\n  ours  {answer:?}\n  \
                             stock {expected:?}"
                        ));
                    }
                }
            }
            ours.close().await.unwrap();
        }
        assert!(
            wrong.is_empty(),
            "{} differ:\n{}",
            wrong.len(),
            wrong.join("\n")
        );
    });
}

/// bd-aggcl: outside, a column of a view or subquery has the collation written
/// inside as one with a declared collation has its own. An expression over the
/// column has none, and `w = y` compares under the one of `w`.
const COLLATIONS_OF_A_VIEW: &[&str] = &[
    "SELECT id FROM v WHERE w = y ORDER BY id",
    "SELECT * FROM v WHERE w = y ORDER BY id",
    "SELECT count(*) FROM v WHERE w = y",
    "SELECT id FROM v WHERE NOT (w = y) ORDER BY id",
    "SELECT id FROM v WHERE y || '' = w ORDER BY id",
    "SELECT id FROM v WHERE y || '' = 'a' ORDER BY id",
    "SELECT id FROM v WHERE y || '' IN ('a', 'zz', 'q') ORDER BY id",
    "SELECT id FROM v WHERE y || '' BETWEEN 'a' AND 'b' ORDER BY id",
    "SELECT id FROM v WHERE w BETWEEN y AND 'z' ORDER BY id",
    "SELECT id FROM v WHERE w IN (y) ORDER BY id",
    "SELECT id FROM v ORDER BY y || '', id",
    "SELECT DISTINCT y || '' FROM v ORDER BY id",
    "SELECT y || '' AS z, id FROM v WHERE z = 'a' ORDER BY id",
    "SELECT y || '' AS z, id FROM v ORDER BY z, id",
    "SELECT y AS z FROM v WHERE w = z ORDER BY id",
    "SELECT id, y IS w, w IS y FROM v ORDER BY id",
    "SELECT id, y = w COLLATE BINARY, y COLLATE BINARY = w, 'A' = y FROM v ORDER BY id",
    "SELECT id, CASE y || '' WHEN 'a' THEN 1 ELSE 0 END, CASE w WHEN y THEN 1 ELSE 0 END, \
     CASE y WHEN w THEN 1 ELSE 0 END FROM v ORDER BY id",
    "SELECT id, nullif(y, 'A'), nullif(y || '', 'A'), nullif(w, y) FROM v ORDER BY id",
    "SELECT id, max(w, y), min(y || '', w) FROM v ORDER BY id",
    "SELECT max(y || ''), count(DISTINCT y || ''), count(DISTINCT substr(y, 1)) FROM v",
    "SELECT max(y || '') FROM v GROUP BY w COLLATE NOCASE ORDER BY 1",
    "SELECT y || '', count(*) FROM v GROUP BY y || '' ORDER BY 2, 1",
    "SELECT id FROM (SELECT id, y, w FROM v) WHERE w = y ORDER BY id",
    "SELECT id FROM (SELECT id, x COLLATE NOCASE || '' AS y, w FROM t) WHERE w = y ORDER BY id",
    "SELECT id, x FROM t WHERE EXISTS (SELECT 1 FROM v WHERE v.w = t.x AND v.y || '' = 'b') \
     ORDER BY id",
    "SELECT id, (SELECT count(*) FROM t AS u WHERE u.w = y) FROM v ORDER BY id",
    "SELECT v.id, t.id FROM v JOIN t ON v.y || '' = t.x ORDER BY 1, 2",
    "WITH c AS (SELECT id, x COLLATE NOCASE AS y FROM t) \
     SELECT group_concat(DISTINCT y || '') FROM c",
    // The column by itself keeps its collation.
    "SELECT max(y), count(DISTINCT y), max(+y), count(DISTINCT CAST(y AS TEXT)) FROM v",
    "SELECT DISTINCT y FROM v ORDER BY id",
    "SELECT id, y FROM v WHERE y = 'A' ORDER BY y DESC, id LIMIT 2",
    "SELECT id FROM v WHERE y = w ORDER BY id",
    "SELECT id FROM v WHERE y IN ('a') ORDER BY id",
    "SELECT id FROM v ORDER BY y, id",
    "SELECT y, count(*) FROM v GROUP BY y ORDER BY 2, 1",
    "SELECT v.id, t.id FROM v JOIN t ON t.x = v.y ORDER BY 1, 2",
];

#[test]
fn a_collation_written_in_a_view_is_not_one_of_the_outer_query() {
    compare_in_memory_and_on_disk(
        &[
            "CREATE TABLE t (id INTEGER PRIMARY KEY, x TEXT, w TEXT)",
            "INSERT INTO t VALUES (1, 'B', 'b'), (2, 'a', 'A'), (3, 'a', 'a'), (4, 'A', 'b'), \
             (5, 'b', 'B'), (6, 'B', 'a')",
            "CREATE VIEW v AS SELECT id, x COLLATE NOCASE AS y, w FROM t",
        ],
        "CREATE INDEX t_x ON t (x COLLATE NOCASE)",
        COLLATIONS_OF_A_VIEW,
    );
}

/// bd-aggcl: a computed column of a view or subquery compares under BINARY, as
/// a declared one does, and not under the collation of the other operand.
const COMPUTED_COLUMNS: &[&str] = &[
    "SELECT id FROM (SELECT id, x || '' AS y, n FROM t) WHERE y = n ORDER BY id",
    "SELECT id FROM (SELECT id, x || '' AS y, n FROM t) WHERE NOT (y <> n) OR y > n ORDER BY id",
    "SELECT id, y IS n, y IS NOT n FROM (SELECT id, x || '' AS y, n FROM t) ORDER BY id",
    "SELECT id, y BETWEEN n AND n FROM (SELECT id, x || '' AS y, n FROM t) ORDER BY id",
    "SELECT id, CASE y WHEN 'zz' THEN 2 WHEN n THEN 1 ELSE 0 END \
     FROM (SELECT id, x || '' AS y, n FROM t) ORDER BY id",
    "SELECT id, nullif(y, n), max(y, n), min('Z', y, n) \
     FROM (SELECT id, x || '' AS y, n FROM t) ORDER BY id",
    "SELECT id, nullif(y, 'A' COLLATE NOCASE) FROM (SELECT id, x || '' AS y FROM t) ORDER BY id",
    "SELECT id, CAST(y AS TEXT) = n, +y = n, y = +n, y = CAST(n AS TEXT) \
     FROM (SELECT id, x || '' AS y, n FROM t) ORDER BY id",
    "SELECT id, (y, 1) = (n, 1), (y, id) < (n, 9), (1, y) IS (1, n) \
     FROM (SELECT id, x || '' AS y, n FROM t) ORDER BY id",
    "SELECT id, (y, 1) BETWEEN (n, 0) AND (n, 2), CASE (y, 1) WHEN (n, 1) THEN 1 ELSE 0 END \
     FROM (SELECT id, x || '' AS y, n FROM t) ORDER BY id",
    "SELECT id, y AS z FROM (SELECT id, x || '' AS y, n FROM t) WHERE z = n ORDER BY id",
    "SELECT id, n AS m FROM (SELECT id, x || '' AS y, n FROM t) WHERE y = m ORDER BY id",
    "SELECT id, y = r, y = b FROM (SELECT id, x || '' AS y, r, b FROM t) ORDER BY id",
    "SELECT id, y = m FROM (SELECT id, CASE WHEN id > 0 THEN x END AS y, +n AS m FROM t) \
     ORDER BY id",
    "SELECT id, y = n FROM (SELECT id, 'a' AS y, n FROM t) ORDER BY id",
    "SELECT id FROM (SELECT id, x || '' AS y, n FROM t) ORDER BY y = n, id",
    "SELECT count(*), sum(y = n), count(*) FILTER (WHERE y = n) \
     FROM (SELECT x || '' AS y, n FROM t)",
    "SELECT id, nullif(y, n) = n FROM (SELECT id, x || '' AS y, n FROM t) ORDER BY id",
    "SELECT id FROM v WHERE y = n ORDER BY id",
    "WITH c AS (SELECT id, x || '' AS y, n FROM t) SELECT id FROM c WHERE y = n ORDER BY id",
    "SELECT id FROM t WHERE EXISTS (SELECT 1 FROM v WHERE v.y = t.n) ORDER BY id",
    "SELECT id, (SELECT count(*) FROM (SELECT x || '' AS y FROM t) WHERE y = u.n) FROM t AS u \
     ORDER BY id",
    // Here the other operand decides, or none has a collation.
    "SELECT id FROM (SELECT id, x || '' AS y, n FROM t) WHERE n = y ORDER BY id",
    "SELECT id FROM (SELECT id, x || '' AS y, n FROM t) WHERE y = n COLLATE NOCASE ORDER BY id",
    "SELECT id, y || '' = n, n IN (y), y IN (n), y IN (n, 'zz') \
     FROM (SELECT id, x || '' AS y, n FROM t) ORDER BY id",
    "SELECT id, nullif(n, y), max(n, y), nullif('A' COLLATE NOCASE, y), coalesce(y, n) \
     FROM (SELECT id, x || '' AS y, n FROM t) ORDER BY id",
    "SELECT id, y = z, y = 'a', y < 'b' FROM (SELECT id, x || '' AS y, n || '' AS z FROM t) \
     ORDER BY id",
];

#[test]
fn a_computed_column_of_a_subquery_compares_under_binary() {
    compare_in_memory_and_on_disk(
        &[
            "CREATE TABLE t (id INTEGER PRIMARY KEY, x TEXT, n TEXT COLLATE NOCASE, b TEXT, \
             r TEXT COLLATE RTRIM)",
            "INSERT INTO t VALUES (1, 'a', 'A', 'A', 'a '), (2, 'B', 'b', 'b', 'B'), \
             (3, 'c', 'c', 'c', 'c  '), (4, 'd', 'E', 'D', 'x')",
            "CREATE VIEW v AS SELECT id, x || '' AS y, n FROM t",
        ],
        "CREATE INDEX t_n ON t (n)",
        COMPUTED_COLUMNS,
    );
}

#[test]
fn gh512_tied_minmax_integer_vs_real_preserves_first_seen_storage_class() {
    asupersync::test_utils::run_test(|| async {
        assert_frank_matches_stock(
            &[
                "CREATE TABLE int_first(id INTEGER PRIMARY KEY, v ANY);",
                "CREATE TABLE real_first(id INTEGER PRIMARY KEY, v ANY);",
            ],
            &[
                "INSERT INTO int_first VALUES (1, 1), (2, 1.0);",
                "INSERT INTO real_first VALUES (1, 1.0), (2, 1);",
            ],
            &[
                "SELECT typeof(max(v)), typeof(min(v)) FROM int_first;",
                "SELECT typeof(max(v)), typeof(min(v)) FROM real_first;",
                "SELECT typeof(max(v)), id FROM int_first;",
                "SELECT typeof(min(v)), id FROM int_first;",
                "SELECT typeof(max(v)), id FROM real_first;",
                "SELECT typeof(min(v)), id FROM real_first;",
                "SELECT typeof(max(v)), typeof(min(v)) FROM int_first GROUP BY 1=1;",
                "SELECT typeof(max(v)), typeof(min(v)) FROM real_first GROUP BY 1=1;",
                "SELECT typeof(max(1, 1.0)), typeof(max(1.0, 1)), typeof(min(1, 1.0)), typeof(min(1.0, 1));",
            ],
        )
        .await;
    });
}

