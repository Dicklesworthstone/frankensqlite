//! bd-z3a05: `SELECT ... FROM t WHERE <indexed col> = <literal> AND <rowid range>` — keyset
//! pagination (`a = 5 AND id > 100 ORDER BY id LIMIT 10`) — seeks the `a = 5` block of a
//! single-column index bounded by the rowid range, as stock's
//! `SEARCH t USING INDEX t_a (a=? AND rowid>?)` does, instead of walking the rowid slice (usually
//! most of the table) and filtering on `a`. The block is in rowid order, so the seek also serves
//! `ORDER BY <rowid>` ASC and DESC. Every case compares rows in the order each engine returns them
//! against C SQLite; the plan check proves the index is opened for the bounded shapes, and a
//! composite-only table proves the lane declines when its entries are not in rowid order.
use fsqlite::Connection;
use fsqlite_types::SqliteValue;

fn render(v: &SqliteValue) -> String {
    match v {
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

async fn frank_rows(c: &Connection, sql: &str) -> Vec<Vec<String>> {
    c.query(sql)
        .await
        .unwrap_or_else(|e| panic!("frank `{sql}`: {e}"))
        .iter()
        .map(|row| row.values().iter().map(render).collect())
        .collect()
}

fn sqlite_rows(c: &rusqlite::Connection, sql: &str) -> Vec<Vec<String>> {
    let mut stmt = c.prepare(sql).unwrap();
    let n = stmt.column_count();
    stmt.query_map([], |row| {
        Ok((0..n)
            .map(|i| match row.get_unwrap::<_, rusqlite::types::Value>(i) {
                rusqlite::types::Value::Null => "NULL".to_owned(),
                rusqlite::types::Value::Integer(x) => x.to_string(),
                rusqlite::types::Value::Real(f) => format!("{f:?}"),
                rusqlite::types::Value::Text(s) => format!("'{s}'"),
                rusqlite::types::Value::Blob(b) => format!(
                    "X'{}'",
                    b.iter().map(|x| format!("{x:02X}")).collect::<String>()
                ),
            })
            .collect())
    })
    .unwrap()
    .map(Result::unwrap)
    .collect()
}

/// Whether stock's `EXPLAIN QUERY PLAN` answers `sql` from a covering index
/// alone (no table row read).
fn stock_plan_is_covering(c: &rusqlite::Connection, sql: &str) -> bool {
    let mut stmt = c.prepare(&format!("EXPLAIN QUERY PLAN {sql}")).unwrap();
    stmt.query_map([], |row| row.get::<_, String>(3))
        .unwrap()
        .map(Result::unwrap)
        .any(|detail| detail.contains("COVERING INDEX"))
}

/// Whether the program opens the index `index` (a read cursor on it).
async fn opens_index(c: &Connection, sql: &str, index: &str) -> bool {
    c.query(&format!("EXPLAIN {sql}"))
        .await
        .unwrap()
        .iter()
        .any(|row| {
            let values = row.values();
            matches!(values.get(1), Some(SqliteValue::Text(op)) if op.to_string() == "OpenRead")
                && values.iter().any(|value| {
                    matches!(value, SqliteValue::Text(text)
                        if text.to_string().eq_ignore_ascii_case(index))
                })
        })
}

async fn setup() -> (Connection, rusqlite::Connection) {
    setup_at(":memory:").await
}

async fn setup_at(path: &str) -> (Connection, rusqlite::Connection) {
    let f = Connection::open(path).await.unwrap();
    let r = rusqlite::Connection::open_in_memory().unwrap();
    let mut ddl = vec![
        "CREATE TABLE t (id INTEGER PRIMARY KEY, a INTEGER, c INTEGER, x TEXT);".to_owned(),
        "CREATE INDEX t_a ON t(a);".to_owned(),
        "CREATE INDEX t_x ON t(x);".to_owned(),
        // Only a composite index on (a, c): its `a = 5` entries are ordered by c, not rowid.
        "CREATE TABLE u (id INTEGER PRIMARY KEY, a INTEGER, c INTEGER);".to_owned(),
        "CREATE INDEX u_ac ON u(a, c);".to_owned(),
    ];
    for i in 1..=1500_i64 {
        let a = if i % 37 == 0 {
            "NULL".to_owned()
        } else {
            format!("{}", i % 20)
        };
        ddl.push(format!(
            "INSERT INTO t VALUES ({i}, {a}, {}, 'v{}');",
            i % 12,
            i % 7
        ));
        ddl.push(format!(
            "INSERT INTO u VALUES ({i}, {a}, {});",
            (1500 - i) % 9
        ));
    }
    for statement in &ddl {
        f.execute(statement).await.unwrap();
        r.execute_batch(statement).unwrap();
    }
    (f, r)
}

#[test]
fn eq_rowid_bounded_seek_matches_sqlite_in_order() {
    asupersync::test_utils::run_test(|| async {
        let (f, r) = setup().await;
        // Bounded shapes on a single-column index: the lane must take the index.
        let bounded = [
            "SELECT id, c FROM t WHERE a = 5 AND id > 100 ORDER BY id LIMIT 10",
            "SELECT id, c FROM t WHERE a = 5 AND id > 100 ORDER BY id DESC LIMIT 10",
            "SELECT id FROM t WHERE a = 5 AND id >= 100 AND id < 400 ORDER BY id",
            "SELECT id FROM t WHERE a = 5 AND id > 100 AND id <= 400 ORDER BY id DESC",
            "SELECT id FROM t WHERE a = 5 AND id BETWEEN 50 AND 300 ORDER BY id DESC",
            "SELECT id FROM t WHERE a = 5 AND id BETWEEN 300 AND 50 ORDER BY id",
            "SELECT id, c FROM t WHERE a = 5 AND id > 100 ORDER BY id LIMIT 5 OFFSET 3",
            "SELECT id, c FROM t WHERE a = 5 AND id < 900 ORDER BY id DESC LIMIT 4 OFFSET 2",
            "SELECT id, x FROM t WHERE x = 'v3' AND id < 200 ORDER BY id DESC LIMIT 7",
            "SELECT id, x FROM t WHERE x = 'v3' AND id >= 1400 ORDER BY id",
            "SELECT id FROM t WHERE a = 5 AND id > 100 AND c = 3 ORDER BY id",
            "SELECT id FROM t WHERE a = 99 AND id > 0 ORDER BY id",
            "SELECT id FROM t WHERE a = 5 AND id > 100000 ORDER BY id",
            "SELECT id FROM t WHERE a = 5 AND id < 0 ORDER BY id DESC",
            "SELECT id FROM t WHERE a = 5 AND rowid > 700 ORDER BY rowid LIMIT 3",
            "SELECT id FROM t WHERE id > 1000 AND a = 7 ORDER BY id",
            "SELECT * FROM t WHERE a = 0 AND id > 1460 ORDER BY id",
        ];
        for sql in bounded {
            assert_eq!(frank_rows(&f, sql).await, sqlite_rows(&r, sql), "`{sql}`");
            assert!(
                opens_index(&f, sql, "t_a").await || opens_index(&f, sql, "t_x").await,
                "bd-z3a05: `{sql}` must seek the equality index, not walk the rowid slice"
            );
        }
        // Shapes outside the lane must stay correct: a composite index (entries not in rowid
        // order within `a`), a bound that is not an integer literal, no rowid bound at all.
        let other = [
            "SELECT id, c FROM u WHERE a = 5 AND id > 100 ORDER BY id LIMIT 10",
            "SELECT id, c FROM u WHERE a = 5 AND id > 100 ORDER BY id DESC LIMIT 10",
            "SELECT id FROM t WHERE a = 5 AND id > -5 ORDER BY id LIMIT 6",
            "SELECT id FROM t WHERE a = 5 AND id > 10.5 ORDER BY id LIMIT 6",
            "SELECT id FROM t WHERE a = 5 ORDER BY id LIMIT 6",
            "SELECT id FROM t WHERE a = '5' AND id > 100 ORDER BY id LIMIT 6",
            "SELECT id FROM t WHERE a IS NULL AND id > 100 ORDER BY id LIMIT 6",
        ];
        for sql in other {
            assert_eq!(frank_rows(&f, sql).await, sqlite_rows(&r, sql), "`{sql}`");
        }
    });
}

async fn frank_rows_with(c: &Connection, sql: &str, params: &[SqliteValue]) -> Vec<Vec<String>> {
    c.query_with_params(sql, params)
        .await
        .unwrap_or_else(|e| panic!("frank `{sql}` {params:?}: {e}"))
        .iter()
        .map(|row| row.values().iter().map(render).collect())
        .collect()
}

fn sqlite_rows_with(
    c: &rusqlite::Connection,
    sql: &str,
    params: &[SqliteValue],
) -> Vec<Vec<String>> {
    let values: Vec<rusqlite::types::Value> = params
        .iter()
        .map(|value| match value {
            SqliteValue::Null => rusqlite::types::Value::Null,
            SqliteValue::Integer(n) => rusqlite::types::Value::Integer(*n),
            SqliteValue::Float(f) => rusqlite::types::Value::Real(*f),
            SqliteValue::Text(s) => rusqlite::types::Value::Text(s.to_string()),
            SqliteValue::Blob(b) => rusqlite::types::Value::Blob(b.to_vec()),
        })
        .collect();
    let mut stmt = c.prepare(sql).unwrap();
    let n = stmt.column_count();
    stmt.query_map(rusqlite::params_from_iter(values), |row| {
        Ok((0..n)
            .map(|i| match row.get_unwrap::<_, rusqlite::types::Value>(i) {
                rusqlite::types::Value::Null => "NULL".to_owned(),
                rusqlite::types::Value::Integer(x) => x.to_string(),
                rusqlite::types::Value::Real(f) => format!("{f:?}"),
                rusqlite::types::Value::Text(s) => format!("'{s}'"),
                rusqlite::types::Value::Blob(b) => format!(
                    "X'{}'",
                    b.iter().map(|x| format!("{x:02X}")).collect::<String>()
                ),
            })
            .collect())
    })
    .unwrap()
    .map(Result::unwrap)
    .collect()
}

/// The program's `(opcode, p2)` pairs in address order.
async fn explain_ops(c: &Connection, sql: &str) -> Vec<(String, i64)> {
    c.query(&format!("EXPLAIN {sql}"))
        .await
        .unwrap()
        .iter()
        .map(|row| {
            let values = row.values();
            let opcode = match values.get(1) {
                Some(SqliteValue::Text(op)) => op.to_string(),
                _ => String::new(),
            };
            let p2 = match values.get(3) {
                Some(SqliteValue::Integer(n)) => *n,
                _ => -1,
            };
            (opcode, p2)
        })
        .collect()
}

/// The field count of the index seek's probe record: the last `MakeRecord`
/// before the first range seek.
fn seek_probe_fields(ops: &[(String, i64)]) -> Option<i64> {
    let seek = ops
        .iter()
        .position(|(op, _)| matches!(op.as_str(), "SeekGE" | "SeekGT" | "SeekLE" | "SeekLT"))?;
    ops[..seek]
        .iter()
        .rev()
        .find(|(op, _)| op == "MakeRecord")
        .map(|(_, fields)| *fields)
}

/// Whether the walk leaves the key's block once the rowid passes a ceiling:
/// an `IdxRowid` immediately followed by a `Gt` or `Ge` jump.
fn has_rowid_ceiling(ops: &[(String, i64)]) -> bool {
    ops.windows(2)
        .any(|pair| pair[0].0 == "IdxRowid" && matches!(pair[1].0.as_str(), "Gt" | "Ge"))
}

/// Whether the index seek's probe record carries a second field (the rowid
/// bound) after a one-column key.
async fn seek_probe_has_rowid_field(c: &Connection, sql: &str) -> bool {
    seek_probe_fields(&explain_ops(c, sql).await) == Some(2)
}

/// bd-z3a05, bound parameters: keyset pagination as applications write it.
/// The ordered index scan seeks `(key, bound)` instead of the start of the
/// key's block; the bound takes the rowid's INTEGER affinity, and values that
/// stay non-numeric sort as SQLite orders them.
#[test]
fn eq_rowid_bound_parameters_start_the_seek_and_match_sqlite() {
    asupersync::test_utils::run_test(|| async {
        let (f, r) = setup().await;
        let text = |s: &str| SqliteValue::Text(s.into());
        let cases: Vec<(&str, Vec<SqliteValue>)> = vec![
            (
                "SELECT id, c FROM t WHERE a = ?1 AND id > ?2 ORDER BY id LIMIT 10",
                vec![SqliteValue::Integer(5), SqliteValue::Integer(100)],
            ),
            (
                "SELECT id, c FROM t WHERE a = ?1 AND id >= ?2 ORDER BY id LIMIT 10",
                vec![SqliteValue::Integer(5), SqliteValue::Integer(105)],
            ),
            (
                "SELECT id, c FROM t WHERE a = ?1 AND id < ?2 ORDER BY id DESC LIMIT 10",
                vec![SqliteValue::Integer(5), SqliteValue::Integer(900)],
            ),
            (
                "SELECT id FROM t WHERE a = ?1 AND id > ?2 ORDER BY id LIMIT 5",
                vec![SqliteValue::Integer(5), text("100")],
            ),
            (
                "SELECT id FROM t WHERE a = ?1 AND id > ?2 ORDER BY id LIMIT 5",
                vec![SqliteValue::Integer(5), SqliteValue::Float(100.5)],
            ),
            (
                "SELECT id FROM t WHERE a = ?1 AND id > ?2 ORDER BY id LIMIT 5",
                vec![SqliteValue::Integer(5), SqliteValue::Null],
            ),
            (
                "SELECT id FROM t WHERE a = ?1 AND id > ?2 ORDER BY id LIMIT 5",
                vec![SqliteValue::Integer(5), text("abc")],
            ),
            (
                "SELECT id FROM t WHERE a = ?1 AND id < ?2 ORDER BY id DESC LIMIT 5",
                vec![SqliteValue::Integer(5), text("abc")],
            ),
            (
                "SELECT id FROM t WHERE a = ?1 AND id < ?2 ORDER BY id DESC LIMIT 5",
                vec![SqliteValue::Integer(5), SqliteValue::Null],
            ),
            (
                "SELECT id, x FROM t WHERE x = ?1 AND id > ?2 ORDER BY id LIMIT 7",
                vec![text("v3"), SqliteValue::Integer(700)],
            ),
            (
                "SELECT id FROM t WHERE a = :a AND id > :after ORDER BY id LIMIT 4",
                vec![SqliteValue::Integer(9), SqliteValue::Integer(1200)],
            ),
            (
                "SELECT id FROM t WHERE a = ?1 AND id > ?2 ORDER BY id LIMIT 4 OFFSET 2",
                vec![SqliteValue::Integer(9), SqliteValue::Integer(10)],
            ),
        ];
        for (sql, params) in &cases {
            assert_eq!(
                frank_rows_with(&f, sql, params).await,
                sqlite_rows_with(&r, sql, params),
                "`{sql}` {params:?}"
            );
            assert!(
                seek_probe_has_rowid_field(&f, sql).await,
                "bd-z3a05: `{sql}` must seek (key, rowid bound), not the start of the key's block"
            );
        }
        // A composite index's entries are not in rowid order within `a`:
        // no rowid field is added there, and the rows still match stock.
        let composite = "SELECT id, c FROM u WHERE a = ?1 AND id > ?2 ORDER BY id LIMIT 10";
        let params = [SqliteValue::Integer(5), SqliteValue::Integer(100)];
        assert_eq!(
            frank_rows_with(&f, composite, &params).await,
            sqlite_rows_with(&r, composite, &params),
            "`{composite}`"
        );
        assert!(!seek_probe_has_rowid_field(&f, composite).await);
    });
}

/// bd-z3a05, aggregates: `SUM(c) WHERE a = 5 AND id < 900` walked the rowid
/// slice and filtered on `a`. When literal equalities pin every key column of
/// an index, the aggregate seeks `(key, floor)` and leaves the block past the
/// ceiling, as stock's `SEARCH t USING INDEX t_a (a=? AND rowid<?)` does.
/// `group_concat` pins the visiting order (rowid order, as stock's).
#[test]
fn eq_rowid_bounded_aggregates_seek_the_index_and_match_sqlite() {
    asupersync::test_utils::run_test(|| async {
        let (f, r) = setup().await;
        // (query, index, probe fields when the rowid floor is in the probe, ceiling check)
        let bounded: [(&str, &str, i64, bool); 12] = [
            (
                "SELECT sum(c) FROM t WHERE a = 5 AND id < 900",
                "t_a",
                1,
                true,
            ),
            (
                "SELECT count(*) FROM t WHERE a = 5 AND id > 100",
                "t_a",
                2,
                false,
            ),
            (
                "SELECT sum(c), count(*), min(id), max(id), avg(c) FROM t \
                 WHERE a = 5 AND id BETWEEN 100 AND 900",
                "t_a",
                2,
                true,
            ),
            (
                "SELECT group_concat(id) FROM t WHERE a = 5 AND id > 1300",
                "t_a",
                2,
                false,
            ),
            (
                "SELECT group_concat(id) FROM t WHERE a = 5 AND id <= 300",
                "t_a",
                1,
                true,
            ),
            (
                "SELECT total(c), count(x) FROM t WHERE x = 'v3' AND id >= 1400",
                "t_x",
                2,
                false,
            ),
            (
                "SELECT sum(c) FROM t WHERE a = 5 AND id > 100 AND id < 700 AND c = 3",
                "t_a",
                2,
                true,
            ),
            (
                "SELECT count(*), sum(c) FROM t WHERE a = 99 AND id > 0",
                "t_a",
                2,
                false,
            ),
            (
                "SELECT count(*), sum(c) FROM t WHERE a = 5 AND id > 100000",
                "t_a",
                2,
                false,
            ),
            (
                "SELECT count(*), sum(c) FROM t WHERE a = 5 AND id BETWEEN 300 AND 50",
                "t_a",
                2,
                true,
            ),
            (
                "SELECT max(c) FROM t WHERE id > 1000 AND a = 7",
                "t_a",
                2,
                false,
            ),
            // Both key columns pinned: the next field is the rowid here too.
            (
                "SELECT sum(id) FROM u WHERE a = 5 AND c = 3 AND id > 100",
                "u_ac",
                3,
                false,
            ),
        ];
        for (sql, index, probe_fields, ceiling) in bounded {
            assert_eq!(frank_rows(&f, sql).await, sqlite_rows(&r, sql), "`{sql}`");
            let ops = explain_ops(&f, sql).await;
            assert!(
                opens_index(&f, sql, index).await,
                "bd-z3a05: `{sql}` must seek {index}, not walk the rowid slice"
            );
            assert_eq!(
                seek_probe_fields(&ops),
                Some(probe_fields),
                "bd-z3a05: `{sql}` probe record"
            );
            assert_eq!(
                has_rowid_ceiling(&ops),
                ceiling,
                "bd-z3a05: `{sql}` rowid ceiling check"
            );
        }
        // A composite index listed first, which `a = 5` does not fully pin, must
        // not hide the one-column index that qualifies.
        for statement in [
            "CREATE TABLE w (id INTEGER PRIMARY KEY, a INTEGER, c INTEGER)",
            "CREATE INDEX w_ac ON w(a, c)",
            "CREATE INDEX w_a ON w(a)",
            "INSERT INTO w SELECT id, a, c FROM t",
        ] {
            f.execute(statement).await.unwrap();
            r.execute_batch(statement).unwrap();
        }
        let shadowed = "SELECT sum(c), group_concat(id) FROM w WHERE a = 5 AND id < 900";
        assert_eq!(
            frank_rows(&f, shadowed).await,
            sqlite_rows(&r, shadowed),
            "`{shadowed}`"
        );
        assert!(
            opens_index(&f, shadowed, "w_a").await,
            "`{shadowed}` must seek w_a"
        );
        assert!(has_rowid_ceiling(&explain_ops(&f, shadowed).await));

        // Outside the lane, answers must still match. `u`'s `a = 5` entries are
        // ordered by c, so leaving at the first rowid past 900 would drop rows:
        // the lane must not claim it. (No group_concat here: this plan visits
        // in rowid order while stock walks u_ac, so its order differs, on main
        // as well.)
        let composite = "SELECT count(*), sum(c), sum(id) FROM u WHERE a = 5 AND id < 900";
        assert_eq!(
            frank_rows(&f, composite).await,
            sqlite_rows(&r, composite),
            "`{composite}`"
        );
        assert!(!has_rowid_ceiling(&explain_ops(&f, composite).await));
        let other = [
            "SELECT sum(c) FROM t WHERE a = 5 AND id > 10.5",
            "SELECT sum(c) FROM t WHERE a = 5 AND id > -5",
            "SELECT sum(c) FROM t WHERE a = '5' AND id > 100",
            "SELECT sum(c) FROM t WHERE a IS NULL AND id > 100",
            "SELECT sum(c) FROM t WHERE (a = 5 OR a = 6) AND id < 900",
            "SELECT c, sum(id) FROM t WHERE a = 5 AND id < 900 GROUP BY c",
            "SELECT sum(c) FROM t WHERE a = 5 AND id < 900 HAVING count(*) > 3",
            "SELECT count(*) FROM t WHERE a = 5 AND id < 900 AND id > 950",
        ];
        for sql in other {
            assert_eq!(frank_rows(&f, sql).await, sqlite_rows(&r, sql), "`{sql}`");
        }
        let param = "SELECT sum(c), count(*) FROM t WHERE a = 5 AND id < ?1";
        let params = [SqliteValue::Integer(900)];
        assert_eq!(
            frank_rows_with(&f, param, &params).await,
            sqlite_rows_with(&r, param, &params),
            "`{param}`"
        );
    });
}

/// bd-qrn03: when the equality prefix and exact rowid bounds enforce the
/// entire WHERE, aggregates over the key columns or rowid need no table read.
/// Bounds deliberately land on matching entries, so strict/inclusive mistakes
/// change the oracle answer rather than only the generated plan.
#[test]
fn eq_rowid_bounded_covering_aggregates_avoid_table_reads() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("covering-rowid-bounds.db");
        for path in [":memory:", path.to_str().unwrap()] {
            assert_eq_rowid_bounded_covering_aggregates(path).await;
        }
    });
}

async fn assert_eq_rowid_bounded_covering_aggregates(path: &str) {
    let (f, r) = setup_at(path).await;
    let covering = [
        ("SELECT count(*) FROM t WHERE a = 5 AND id > 105", "t_a"),
        ("SELECT count(*) FROM t WHERE a = 5 AND id >= 105", "t_a"),
        ("SELECT count(*) FROM t WHERE a = 5 AND id < 305", "t_a"),
        ("SELECT count(*) FROM t WHERE a = 5 AND id <= 305", "t_a"),
        (
            "SELECT count(*), sum(id), min(id), max(id) FROM t \
             WHERE a = 5 AND id > 105 AND id <= 305",
            "t_a",
        ),
        (
            "SELECT count(a), sum(a), count(DISTINCT a), sum(id) FROM t \
             WHERE a = 5 AND id BETWEEN 105 AND 305",
            "t_a",
        ),
        (
            "SELECT count(*), sum(id) FROM t WHERE a = 5 AND id BETWEEN 305 AND 105",
            "t_a",
        ),
        (
            "SELECT count(*), sum(id) FROM t WHERE a = 99 AND id > 105",
            "t_a",
        ),
        (
            "SELECT count(*), sum(q.rowid) FROM t AS q \
             WHERE 5 = q.a AND 105 < q.rowid AND 305 >= q.rowid",
            "t_a",
        ),
        (
            "SELECT count(q.a), sum(q.a), coalesce(sum(q.rowid), 0) FROM t AS q \
             WHERE 5 = q.a AND 105 < q.rowid AND 305 >= q.rowid",
            "t_a",
        ),
        (
            "SELECT max(q.rowid) - min(q.rowid) FROM t AS q \
             WHERE 5 = q.a AND 105 < q.rowid AND 305 >= q.rowid",
            "t_a",
        ),
        (
            "SELECT count(x), min(x), max(x), sum(id) FROM t \
             WHERE x = 'v3' AND id > 101 AND id < 304",
            "t_x",
        ),
        (
            "SELECT count(*), sum(a), sum(c), sum(id) FROM u \
             WHERE a = 5 AND c = 3 AND id > 165 AND id <= 345",
            "u_ac",
        ),
    ];
    for (sql, index) in covering {
        assert_eq!(frank_rows(&f, sql).await, sqlite_rows(&r, sql), "`{sql}`");
        let stmt = f.prepare(sql).await.unwrap();
        let prepared_rows: Vec<Vec<String>> = stmt
            .query()
            .await
            .unwrap()
            .iter()
            .map(|row| row.values().iter().map(render).collect())
            .collect();
        assert_eq!(prepared_rows, sqlite_rows(&r, sql), "prepared `{sql}`");
        let ops = explain_ops(&f, sql).await;
        assert!(
            opens_index(&f, sql, index).await,
            "`{sql}` must seek {index}"
        );
        assert!(
            !ops.iter().any(|(op, _)| op == "SeekRowid"),
            "bd-qrn03: `{sql}` must accumulate from the index without a table lookup"
        );
        assert_eq!(
            ops.iter().filter(|(op, _)| op == "OpenRead").count(),
            1,
            "bd-qrn03: `{sql}` must open only the covering index"
        );
    }

    // A predicate or an aggregate (FILTER included) that reads a non-key
    // column keeps the table read, as stock's non-covering
    // `SEARCH t USING INDEX t_a` plan does.
    for sql in [
        "SELECT count(*) FROM t WHERE a = 5 AND id > 105 AND c = 3",
        "SELECT sum(c), count(*) FROM t WHERE a = 5 AND id > 105",
        "SELECT sum(q.c), count(*) FROM t AS q WHERE 5 = q.a AND 105 < q.rowid",
        "SELECT sum(id) FILTER (WHERE c = 3) FROM t WHERE a = 5 AND id > 105",
        "SELECT sum(id) FILTER (WHERE c = 1) FROM t WHERE a = 5 AND id > 105",
    ] {
        assert_eq!(frank_rows(&f, sql).await, sqlite_rows(&r, sql), "`{sql}`");
        assert!(
            !stock_plan_is_covering(&r, sql),
            "stock 3.54.1 reads the table row for `{sql}`"
        );
        assert!(
            explain_ops(&f, sql)
                .await
                .iter()
                .any(|(op, _)| op == "SeekRowid"),
            "bd-qrn03: `{sql}` still needs the table row"
        );
    }

    // Repeated same-side bounds and contradictory equalities are not all
    // enforced by the seek, but every conjunct reads only t_a's key and the
    // rowid, so the whole WHERE is evaluated from the index entry (bd-aj9v4,
    // 72128f6e9) and no table row is read, as stock's
    // `SEARCH t USING COVERING INDEX t_a` does. Each case's answer differs
    // from the same query without its extra conjunct, so a dropped residual
    // fails the row comparison.
    for (sql, without_extra_conjunct) in [
        (
            "SELECT count(*) FROM t WHERE a = 5 AND id > 105 AND id >= 305",
            "SELECT count(*) FROM t WHERE a = 5 AND id > 105",
        ),
        (
            "SELECT count(*) FROM t WHERE a = 5 AND id < 305 AND id <= 105",
            "SELECT count(*) FROM t WHERE a = 5 AND id < 305",
        ),
        (
            "SELECT count(*) FROM t WHERE a = 5 AND a = 6 AND id > 105",
            "SELECT count(*) FROM t WHERE a = 5 AND id > 105",
        ),
        (
            "SELECT count(*), sum(id) FROM t WHERE a = 5 AND id >= 305 AND id > 105 AND id < 1000 AND id <= 900",
            "SELECT count(*), sum(id) FROM t WHERE a = 5 AND id >= 305",
        ),
    ] {
        assert_eq!(frank_rows(&f, sql).await, sqlite_rows(&r, sql), "`{sql}`");
        assert_ne!(
            sqlite_rows(&r, sql),
            sqlite_rows(&r, without_extra_conjunct),
            "non-vacuity: `{sql}` must count fewer rows than `{without_extra_conjunct}`"
        );
        assert!(
            stock_plan_is_covering(&r, sql),
            "stock 3.54.1 reads `{sql}` from the covering index"
        );
        let ops = explain_ops(&f, sql).await;
        assert!(opens_index(&f, sql, "t_a").await, "`{sql}` must seek t_a");
        assert!(
            !ops.iter().any(|(op, _)| op == "SeekRowid"),
            "bd-qrn03: `{sql}` must evaluate its WHERE from the covering index, as stock does"
        );
        assert_eq!(
            ops.iter().filter(|(op, _)| op == "OpenRead").count(),
            1,
            "bd-qrn03: `{sql}` must open only the covering index"
        );
    }

    // Without equality on c, u_ac is ordered by c before rowid and
    // cannot enforce the rowid bounds as a covering prefix walk.
    let partial_prefix = "SELECT count(*), sum(id) FROM u WHERE a = 5 AND id > 105 AND id <= 305";
    assert_eq!(
        frank_rows(&f, partial_prefix).await,
        sqlite_rows(&r, partial_prefix),
        "`{partial_prefix}`"
    );
    assert!(!has_rowid_ceiling(&explain_ops(&f, partial_prefix).await));

    // A partial index can supply the equality run. Its own `c = 3` pins c in
    // every entry, so a query term `c = 3` is answered from the index, as
    // stock 3.54.1 plans it (`SEARCH p USING COVERING INDEX p_a`, bd-4hs1g,
    // 47a1c06e1). A term on a column the index neither stores nor pins (x)
    // still reads the table row, and so does `c = 3` through an index whose
    // predicate (`c > 2`) does not pin c. `a = 7 AND c = 3` holds for
    // i = 27 (mod 60), so every answer below counts real rows.
    for statement in [
        "CREATE TABLE p (id INTEGER PRIMARY KEY, a INTEGER, c INTEGER, x TEXT)",
        "CREATE INDEX p_a ON p(a) WHERE c = 3",
        "INSERT INTO p SELECT id, a, c, x FROM t",
        "CREATE TABLE q (id INTEGER PRIMARY KEY, a INTEGER, c INTEGER)",
        "CREATE INDEX q_a ON q(a) WHERE c > 2",
        "INSERT INTO q SELECT id, a, c FROM t",
    ] {
        f.execute(statement).await.unwrap();
        r.execute_batch(statement).unwrap();
    }
    for (sql, without_extra_conjunct, index, stock_covering) in [
        (
            "SELECT count(*), sum(id) FROM p WHERE a = 7 AND id > 105 AND c = 3",
            "SELECT count(*), sum(id) FROM t WHERE a = 7 AND id > 105",
            "p_a",
            true,
        ),
        (
            "SELECT count(*), sum(id) FROM p WHERE a = 7 AND id > 105 AND c = 3 AND x <> 'v6'",
            "SELECT count(*), sum(id) FROM p WHERE a = 7 AND id > 105 AND c = 3",
            "p_a",
            false,
        ),
        (
            "SELECT count(*), sum(id) FROM q WHERE a = 7 AND id > 105 AND c = 3",
            "SELECT count(*), sum(id) FROM q WHERE a = 7 AND id > 105 AND c > 2",
            "q_a",
            false,
        ),
    ] {
        assert_eq!(frank_rows(&f, sql).await, sqlite_rows(&r, sql), "`{sql}`");
        assert_ne!(
            sqlite_rows(&r, sql),
            sqlite_rows(&r, without_extra_conjunct),
            "non-vacuity: `{sql}` must differ from `{without_extra_conjunct}`"
        );
        assert_eq!(
            stock_plan_is_covering(&r, sql),
            stock_covering,
            "stock 3.54.1's plan for `{sql}`"
        );
        let reads_table = explain_ops(&f, sql)
            .await
            .iter()
            .any(|(op, _)| op == "SeekRowid");
        if stock_covering {
            assert!(
                opens_index(&f, sql, index).await,
                "`{sql}` must seek {index}"
            );
            assert!(
                !reads_table,
                "bd-4hs1g: `{sql}` must be answered from the covering partial index, as stock does"
            );
        } else if opens_index(&f, sql, index).await {
            assert!(
                reads_table,
                "bd-qrn03: `{sql}` through {index} must retain the residual table filter"
            );
        }
    }
    // A WHERE that does not imply c = 3 cannot use p_a: its rows are not all
    // in the index. Stock searches the table by rowid, and so must fsqlite.
    for not_implied in [
        "SELECT count(*) FROM p WHERE a = 7 AND id > 105 AND c = 7",
        "SELECT count(*) FROM p WHERE a = 7 AND id > 105 AND (c = 3 OR c = 7)",
    ] {
        assert_eq!(
            frank_rows(&f, not_implied).await,
            sqlite_rows(&r, not_implied),
            "`{not_implied}`"
        );
        assert!(
            !stock_plan_is_covering(&r, not_implied),
            "stock 3.54.1 cannot read `{not_implied}` from p_a"
        );
        assert!(
            !opens_index(&f, not_implied, "p_a").await,
            "`{not_implied}` does not imply p_a's predicate, so it must not read p_a"
        );
    }

    // An exclusive maximum bound cannot be implemented by incrementing
    // the integer: it must reject the last representable rowid as well.
    for statement in [
        "CREATE TABLE edge (id INTEGER PRIMARY KEY, a INTEGER)",
        "CREATE INDEX edge_a ON edge(a)",
        "INSERT INTO edge VALUES (9223372036854775806, 5), (9223372036854775807, 5)",
    ] {
        f.execute(statement).await.unwrap();
        r.execute_batch(statement).unwrap();
    }
    for sql in [
        "SELECT count(*) FROM edge WHERE a = 5 AND id > 9223372036854775807",
        "SELECT count(*) FROM edge WHERE a = 5 AND id >= 9223372036854775807",
        "SELECT count(*) FROM edge WHERE a = 5 AND id < 9223372036854775807",
        "SELECT count(*) FROM edge WHERE a = 5 AND id <= 9223372036854775807",
    ] {
        assert_eq!(frank_rows(&f, sql).await, sqlite_rows(&r, sql), "`{sql}`");
        assert!(
            !explain_ops(&f, sql)
                .await
                .iter()
                .any(|(op, _)| op == "SeekRowid"),
            "bd-qrn03: `{sql}` must remain covering at the integer boundary"
        );
    }
    f.close().await.unwrap();
}

/// The P4 operands of the program's `Int64` instructions.
async fn int64_operands(c: &Connection, sql: &str) -> Vec<i64> {
    c.query(&format!("EXPLAIN {sql}"))
        .await
        .unwrap()
        .iter()
        .filter_map(|row| {
            let values = row.values();
            if !matches!(values.get(1), Some(SqliteValue::Text(op)) if op.to_string() == "Int64") {
                return None;
            }
            match values.get(5)? {
                SqliteValue::Integer(n) => Some(*n),
                SqliteValue::Text(text) => {
                    text.to_string().trim_start_matches("(i64)").parse().ok()
                }
                _ => None,
            }
        })
        .collect()
}

/// bd-z3a05, the IN-list form: `SUM(c) WHERE a IN (5, 7) AND id < 900` walked
/// the rowid slice. Each listed value's run of a one-column index is in rowid
/// order, so each seek starts at `(value, floor)` and leaves past the ceiling.
/// The values are sorted, so group_concat visits 5's rows, then 7's, as stock
/// does.
#[test]
fn eq_rowid_bounded_in_list_aggregates_seek_each_value_and_match_sqlite() {
    asupersync::test_utils::run_test(|| async {
        let (f, r) = setup().await;
        // (query, floor in the probe, ceiling check)
        let bounded = [
            (
                "SELECT sum(c) FROM t WHERE a IN (5, 7) AND id < 900",
                false,
                true,
            ),
            (
                "SELECT count(*), sum(c) FROM t WHERE a IN (7, 5, 5) AND id BETWEEN 100 AND 900",
                true,
                true,
            ),
            (
                "SELECT group_concat(id) FROM t WHERE a IN (7, 5) AND id > 1300",
                true,
                false,
            ),
            (
                "SELECT group_concat(id) FROM t WHERE a IN (5, 7) AND id <= 300",
                false,
                true,
            ),
            (
                "SELECT count(*), sum(c) FROM t WHERE a IN (98, 99) AND id > 0",
                true,
                false,
            ),
            (
                "SELECT count(*), sum(c) FROM t WHERE a IN (5, 7) AND id > 100000",
                true,
                false,
            ),
            (
                "SELECT max(c), min(id) FROM t WHERE a IN (5, 7) AND id > 100 AND id < 700 AND c = 3",
                true,
                true,
            ),
        ];
        for (sql, floor, ceiling) in bounded {
            assert_eq!(frank_rows(&f, sql).await, sqlite_rows(&r, sql), "`{sql}`");
            assert!(opens_index(&f, sql, "t_a").await, "`{sql}` must seek t_a");
            assert_eq!(
                !int64_operands(&f, sql).await.contains(&i64::MIN),
                floor,
                "bd-z3a05: `{sql}` per-value rowid floor"
            );
            assert_eq!(
                has_rowid_ceiling(&explain_ops(&f, sql).await),
                ceiling,
                "bd-z3a05: `{sql}` rowid ceiling check"
            );
        }
        // Outside the lane: a composite index's runs are ordered by c, so it
        // keeps its unbounded prefix probe; non-integer members decline; and
        // `a = 5 OR (a = 7 AND id < 900)` has no rowid range over the whole WHERE.
        for sql in [
            "SELECT count(*), sum(c), sum(id) FROM u WHERE a IN (5, 7) AND id < 900",
            "SELECT total(c) FROM t WHERE a = 5 OR a = 7 AND id < 900",
            "SELECT sum(c) FROM t WHERE a IN ('5', 7) AND id < 900",
            "SELECT sum(c) FROM t WHERE a IN (5, NULL) AND id < 900",
            "SELECT sum(c) FROM t WHERE a NOT IN (5, 7) AND id < 900",
        ] {
            assert_eq!(frank_rows(&f, sql).await, sqlite_rows(&r, sql), "`{sql}`");
            assert!(!has_rowid_ceiling(&explain_ops(&f, sql).await), "`{sql}`");
        }
    });
}

/// bd-qrn03 live A/B probe: 200k rows, 200 rows per key, stock SQLite live in
/// the same invocation. Run under `--profile release-perf -- --ignored --nocapture`.
#[test]
#[ignore = "bd-qrn03 live A/B probe vs bundled rusqlite; run under --profile release-perf"]
#[allow(clippy::cast_precision_loss)]
fn eq_rowid_bounded_covering_count_ab_live() {
    use std::hint::black_box;
    use std::time::Instant;

    fn median(values: &mut [f64]) -> f64 {
        values.sort_by(f64::total_cmp);
        values[values.len() / 2]
    }

    asupersync::test_utils::run_test(|| async {
        let f = Connection::open(":memory:").await.unwrap();
        let r = rusqlite::Connection::open_in_memory().unwrap();
        for ddl in [
            "CREATE TABLE s (id INTEGER PRIMARY KEY, i INTEGER, c INTEGER)",
            "CREATE INDEX s_i ON s(i)",
        ] {
            f.execute(ddl).await.unwrap();
            r.execute_batch(ddl).unwrap();
        }
        f.execute("BEGIN").await.unwrap();
        let f_ins = f
            .prepare("INSERT INTO s(id, i, c) VALUES (?1, ?2, ?3)")
            .await
            .unwrap();
        let r_tx = r.unchecked_transaction().unwrap();
        {
            let mut r_ins = r_tx
                .prepare("INSERT INTO s(id, i, c) VALUES (?1, ?2, ?3)")
                .unwrap();
            for id in 1..=200_000_i64 {
                let i = id % 1000;
                let c = (id * 7) % 97;
                f_ins
                    .execute_with_params(&[
                        SqliteValue::Integer(id),
                        SqliteValue::Integer(i),
                        SqliteValue::Integer(c),
                    ])
                    .await
                    .unwrap();
                r_ins.execute(rusqlite::params![id, i, c]).unwrap();
            }
        }
        drop(f_ins);
        f.execute("COMMIT").await.unwrap();
        r_tx.commit().unwrap();

        let count_sql = "SELECT count(*) FROM s WHERE i = 5 AND id > 100000";
        let sum_sql = "SELECT sum(c) FROM s WHERE i = 5 AND id > 100000";
        assert_eq!(frank_rows(&f, count_sql).await, sqlite_rows(&r, count_sql));
        assert_eq!(frank_rows(&f, sum_sql).await, sqlite_rows(&r, sum_sql));
        let count_ops = explain_ops(&f, count_sql).await;
        assert!(
            opens_index(&f, count_sql, "s_i").await
                && !count_ops.iter().any(|(op, _)| op == "SeekRowid")
                && count_ops.iter().filter(|(op, _)| op == "OpenRead").count() == 1,
            "bd-qrn03 A/B: count(*) must use covering index s_i without SeekRowid"
        );
        let sum_ops = explain_ops(&f, sum_sql).await;
        assert!(
            sum_ops.iter().any(|(op, _)| op == "SeekRowid"),
            "bd-qrn03 A/B: sum(c) must read table rows via SeekRowid"
        );

        let rounds = 11usize;
        let iters = 200u64;
        for (label, sql) in [
            ("count(*) covering [200k rows, 200/key]", count_sql),
            ("sum(c) table-read [200k rows, 200/key]", sum_sql),
        ] {
            let f_stmt = f.prepare(sql).await.unwrap();
            let mut r_stmt = r.prepare(sql).unwrap();

            // Warmup both engines.
            for _ in 0..20 {
                let _ = black_box(f_stmt.query().await.unwrap());
                let _: i64 = black_box(r_stmt.query_row([], |row| row.get(0)).unwrap());
            }

            let mut f_prep = Vec::with_capacity(rounds);
            let mut r_prep = Vec::with_capacity(rounds);
            let mut f_direct = Vec::with_capacity(rounds);
            let mut r_direct = Vec::with_capacity(rounds);

            for round in 0..rounds {
                if round % 2 == 0 {
                    let t0 = Instant::now();
                    for _ in 0..iters {
                        let _ = black_box(f_stmt.query().await.unwrap());
                    }
                    f_prep.push(t0.elapsed().as_nanos() as f64 / iters as f64);

                    let t1 = Instant::now();
                    for _ in 0..iters {
                        let _: i64 = black_box(r_stmt.query_row([], |row| row.get(0)).unwrap());
                    }
                    r_prep.push(t1.elapsed().as_nanos() as f64 / iters as f64);

                    let t2 = Instant::now();
                    for _ in 0..iters {
                        let _ = black_box(f.query(sql).await.unwrap());
                    }
                    f_direct.push(t2.elapsed().as_nanos() as f64 / iters as f64);

                    let t3 = Instant::now();
                    for _ in 0..iters {
                        let _: i64 = black_box(r.query_row(sql, [], |row| row.get(0)).unwrap());
                    }
                    r_direct.push(t3.elapsed().as_nanos() as f64 / iters as f64);
                } else {
                    let t1 = Instant::now();
                    for _ in 0..iters {
                        let _: i64 = black_box(r_stmt.query_row([], |row| row.get(0)).unwrap());
                    }
                    r_prep.push(t1.elapsed().as_nanos() as f64 / iters as f64);

                    let t0 = Instant::now();
                    for _ in 0..iters {
                        let _ = black_box(f_stmt.query().await.unwrap());
                    }
                    f_prep.push(t0.elapsed().as_nanos() as f64 / iters as f64);

                    let t3 = Instant::now();
                    for _ in 0..iters {
                        let _: i64 = black_box(r.query_row(sql, [], |row| row.get(0)).unwrap());
                    }
                    r_direct.push(t3.elapsed().as_nanos() as f64 / iters as f64);

                    let t2 = Instant::now();
                    for _ in 0..iters {
                        let _ = black_box(f.query(sql).await.unwrap());
                    }
                    f_direct.push(t2.elapsed().as_nanos() as f64 / iters as f64);
                }
            }

            let fp = median(&mut f_prep);
            let rp = median(&mut r_prep);
            let fd = median(&mut f_direct);
            let rd = median(&mut r_direct);
            eprintln!(
                "bd-qrn03 A/B [{label}] sqlite={} | prepared: frank={fp:.1}ns stock={rp:.1}ns ratio={:.2}x | direct: frank={fd:.1}ns stock={rd:.1}ns ratio={:.2}x",
                rusqlite::version(),
                fp / rp,
                fd / rd,
            );
        }
        f.close().await.unwrap();
    });
}
