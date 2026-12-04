//! bd-eb4on keeper: inserts below a table's max key through the VDBE `Insert`
//! opcode (`INSERT ... SELECT` and SQL-text `INSERT ... VALUES`) land where
//! stock SQLite 3.54.1 puts them, preserve `last_insert_rowid()` and later
//! implicit rowids across max deletions / triggers / savepoints / updates, and
//! keep `PRAGMA integrity_check = ok` under both engines.
//!
//! Specifically kills:
//! 1. Any naive retained-leaf fast path that inserts without proving the key
//!    belongs inside the current leaf's bounds (alternating two gap regions
//!    after splits and interleaved permutations put keys out of order, failing
//!    both stock's `integrity_check` and the rowid-seek digest).
//! 2. Any stale cached visible-max rowid that survives `DELETE` of the max,
//!    `UPDATE` changing a rowid, `ROLLBACK`, `ROLLBACK TO`, or a re-entrant
//!    `AFTER INSERT` trigger writing into the same table.
//! 3. Any skipped shared-floor bump that lets a concurrent implicit-rowid
//!    appender collide with an existing or newly inserted explicit rowid.

use fsqlite_core::connection::Connection;
use fsqlite_types::value::SqliteValue;

const PAD: &str = "abcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyz";

#[derive(Clone, Copy)]
enum Conflict {
    Abort,
    Ignore,
    Replace,
}

fn row_val(tag: &str, id: i64) -> String {
    format!("{tag}-{id}-{PAD}")
}

fn sql_insert_literal(conflict: Conflict, id: i64, v: &str) -> String {
    let verb = match conflict {
        Conflict::Abort => "INSERT",
        Conflict::Ignore => "INSERT OR IGNORE",
        Conflict::Replace => "INSERT OR REPLACE",
    };
    format!("{verb} INTO t(id, v) VALUES ({id}, '{v}')")
}

fn range_cte_insert(verb: &str, prefix: &str, lo: i64, hi: i64) -> String {
    format!(
        "{verb} INTO t(id, v) \
         WITH RECURSIVE g(value) AS (SELECT {lo} UNION ALL SELECT value + 1 FROM g WHERE value < {hi}) \
         SELECT value, '{prefix}-' || value || '-{PAD}' FROM g"
    )
}

/// Script of raw SQL statements executed through `execute()` (the SQL-text
/// VDBE `Insert` lane, NOT prepared `?1, ?2` parameter binding) and
/// `INSERT ... SELECT`.
fn vdbe_gap_script(begin: &str) -> Vec<String> {
    let mut ops = Vec::new();
    ops.push("BEGIN".to_owned());
    ops.push(range_cte_insert("INSERT", "b", 1, 1000));
    ops.push(range_cte_insert("INSERT", "b", 3001, 4000));
    ops.push(range_cte_insert("INSERT", "b", 6001, 7000));
    ops.push("COMMIT".to_owned());

    // 1. In-order SQL-text gap inserts below max (fills & splits leaves many times).
    ops.push(begin.to_owned());
    for id in 1001..=1600 {
        ops.push(sql_insert_literal(Conflict::Abort, id, &row_val("a", id)));
    }
    ops.push("COMMIT".to_owned());

    // 2. Alternating two regions of one gap via SQL-text INSERT: once the gap
    //    splits, every consecutive key belongs on a DIFFERENT leaf (above its
    //    last key or below its first). Kills naive no-bounds-check mutants.
    ops.push(begin.to_owned());
    for i in 0..700 {
        let lo = 1601 + i;
        let hi = 2301 + i;
        ops.push(sql_insert_literal(Conflict::Abort, lo, &row_val("x", lo)));
        ops.push(sql_insert_literal(Conflict::Abort, hi, &row_val("y", hi)));
    }
    ops.push("COMMIT".to_owned());

    // 3. Single-statement INSERT ... SELECT in-order gap fill + alternating
    //    two-region INSERT ... SELECT + duplicate conflict modes + overflow.
    ops.push(begin.to_owned());
    ops.push(range_cte_insert("INSERT", "is", 4001, 4300));
    ops.push(format!(
        "INSERT INTO t(id, v) \
         WITH RECURSIVE g(value) AS (SELECT 0 UNION ALL SELECT value + 1 FROM g WHERE value < 599) \
         SELECT CASE WHEN value % 2 = 0 THEN 4301 + (value / 2) ELSE 4701 + (value / 2) END, \
                'isalt-' || value || '-{PAD}' \
         FROM g"
    ));
    // Duplicate on a DIFFERENT leaf (below and above the currently retained
    // gap leaf) BEFORE any failing ABORT clears the retained leaf cache:
    // kills any no-bounds-check retained-leaf seek mutant even when the
    // lower-level insert layer re-validates on write.
    ops.push(sql_insert_literal(Conflict::Abort, 4610, &row_val("pin", 4610)));
    ops.push(sql_insert_literal(Conflict::Ignore, 10, &row_val("ign_lo", 10)));
    ops.push(sql_insert_literal(Conflict::Abort, 4611, &row_val("pin", 4611)));
    ops.push(sql_insert_literal(Conflict::Replace, 6500, &row_val("rep_hi", 6500)));
    ops.push(sql_insert_literal(Conflict::Abort, 4612, &row_val("pin", 4612)));
    ops.push(sql_insert_literal(Conflict::Abort, 20, &row_val("dup_lo", 20)));
    // Duplicate inside the gap leaf under ABORT, IGNORE, REPLACE.
    ops.push(sql_insert_literal(Conflict::Abort, 4050, &row_val("dup", 4050)));
    ops.push(sql_insert_literal(Conflict::Ignore, 4060, &row_val("ign", 4060)));
    ops.push(sql_insert_literal(Conflict::Replace, 4070, &row_val("rep", 4070)));
    ops.push(range_cte_insert("INSERT OR IGNORE", "isign", 4055, 4065));
    ops.push(range_cte_insert("INSERT OR REPLACE", "isrep", 4075, 4085));
    // Single-statement INSERT ... SELECT touching an existing key below/above
    // the retained leaf mid-stream under IGNORE and REPLACE.
    ops.push(format!(
        "INSERT OR IGNORE INTO t(id, v) \
         VALUES (4613, 'is_pin1-{PAD}'), (30, 'is_ign_lo-{PAD}'), (4614, 'is_pin2-{PAD}')"
    ));
    ops.push(format!(
        "INSERT OR REPLACE INTO t(id, v) \
         VALUES (4615, 'is_pin3-{PAD}'), (6501, 'rep_is_hi-{PAD}'), (4616, 'is_pin4-{PAD}')"
    ));
    // Overflow payload inside the gap.
    ops.push(sql_insert_literal(Conflict::Abort, 4650, &"z".repeat(6000)));
    ops.push(sql_insert_literal(Conflict::Abort, 4651, &row_val("afterovf", 4651)));
    ops.push("COMMIT".to_owned());

    // 4. Retained cursor / cached leaf / cached max must not outlive ROLLBACK
    //    or SAVEPOINT / ROLLBACK TO.
    ops.push(begin.to_owned());
    ops.push(range_cte_insert("INSERT", "rb", 5001, 5100));
    ops.push("ROLLBACK".to_owned());

    ops.push(begin.to_owned());
    for id in 5001..=5050 {
        ops.push(sql_insert_literal(Conflict::Abort, id, &row_val("e", id)));
    }
    ops.push("COMMIT".to_owned());

    ops.push(begin.to_owned());
    for id in 5101..=5150 {
        ops.push(sql_insert_literal(Conflict::Abort, id, &row_val("f", id)));
    }
    ops.push("SAVEPOINT s".to_owned());
    ops.push(range_cte_insert("INSERT", "sp", 5151, 5200));
    ops.push("ROLLBACK TO s".to_owned());
    for id in 5151..=5170 {
        ops.push(sql_insert_literal(Conflict::Abort, id, &row_val("h", id)));
    }
    ops.push("RELEASE s".to_owned());
    ops.push("COMMIT".to_owned());

    // 5. Interleaved blocks of eight + permutation via SQL-text INSERT.
    ops.push(begin.to_owned());
    for block in 0..30 {
        let base = 5201 + (block * 7 % 30) * 8;
        for j in [7, 0, 6, 1, 5, 2, 4, 3] {
            let id = base + j;
            ops.push(sql_insert_literal(Conflict::Abort, id, &row_val("k", id)));
        }
    }
    ops.push("COMMIT".to_owned());

    ops.push(begin.to_owned());
    for i in 0..250 {
        let id = 5501 + (i * 113 % 250);
        ops.push(sql_insert_literal(Conflict::Abort, id, &row_val("p", id)));
    }
    ops.push("COMMIT".to_owned());

    ops
}

const DIGESTS: [&str; 3] = [
    "SELECT count(*), sum(id), sum(length(v)), \
     sum(CASE WHEN v LIKE 'rep-%' OR v LIKE 'isrep-%' THEN 1 ELSE 0 END) FROM t",
    "SELECT count(*), sum(length(t.v)) \
     FROM (WITH RECURSIVE n(k) AS (SELECT 1 UNION ALL SELECT k + 1 FROM n WHERE k < 7000) \
     SELECT k FROM n) AS g CROSS JOIN t WHERE t.id = g.k",
    "SELECT id FROM t",
];

fn tag(value: &SqliteValue) -> String {
    match value {
        SqliteValue::Integer(n) => n.to_string(),
        SqliteValue::Text(text) => text.to_string(),
        SqliteValue::Null => "NULL".to_owned(),
        other => format!("{other:?}"),
    }
}

async fn ours_rows(conn: &Connection, sql: &str) -> String {
    let rows = conn
        .query(sql)
        .await
        .unwrap_or_else(|e| panic!("fsqlite {sql}: {e}"));
    rows.iter()
        .map(|row| row.values().iter().map(tag).collect::<Vec<_>>().join("|"))
        .collect::<Vec<_>>()
        .join(";")
}

fn stock_rows(conn: &rusqlite::Connection, sql: &str) -> String {
    let mut statement = conn
        .prepare(sql)
        .unwrap_or_else(|e| panic!("stock {sql}: {e}"));
    let columns = statement.column_count();
    statement
        .query_map([], |row| {
            (0..columns)
                .map(|i| {
                    Ok(match row.get_ref(i)? {
                        rusqlite::types::ValueRef::Integer(n) => n.to_string(),
                        rusqlite::types::ValueRef::Text(text) => {
                            String::from_utf8_lossy(text).into_owned()
                        }
                        rusqlite::types::ValueRef::Null => "NULL".to_owned(),
                        other => format!("{other:?}"),
                    })
                })
                .collect::<rusqlite::Result<Vec<_>>>()
                .map(|values| values.join("|"))
        })
        .unwrap_or_else(|e| panic!("stock {sql}: {e}"))
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap_or_else(|e| panic!("stock {sql}: {e}"))
        .join(";")
}

fn stock_digests(conn: &rusqlite::Connection) -> Vec<String> {
    let mut out: Vec<String> = DIGESTS
        .iter()
        .map(|digest| stock_rows(conn, digest))
        .collect();
    out.push(stock_rows(conn, "PRAGMA integrity_check"));
    out
}

async fn run_ours_main_script(path: &str, begin: &str, with_secondary_index: bool) -> Vec<String> {
    let conn = Connection::open(path).await.expect("open");
    conn.execute("PRAGMA journal_mode=WAL").await.expect("wal");
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")
        .await
        .expect("create");
    if with_secondary_index {
        conn.execute("CREATE INDEX idx_t_v ON t(v)")
            .await
            .expect("create index");
    }
    let mut outcomes = String::new();
    for stmt in vdbe_gap_script(begin) {
        match conn.execute(&stmt).await {
            Ok(_) => outcomes.push('o'),
            Err(err) => {
                let msg = err.to_string();
                assert!(
                    msg.contains("UNIQUE") || msg.contains("PRIMARY KEY"),
                    "unexpected non-constraint error on `{stmt}`: {msg}"
                );
                outcomes.push('e');
            }
        }
    }
    let mut out = vec![outcomes];
    for digest in DIGESTS {
        out.push(ours_rows(&conn, digest).await);
    }
    out.push(ours_rows(&conn, "PRAGMA integrity_check").await);
    conn.close().await.expect("close");
    out
}

fn run_stock_main_script(path: &str, begin: &str, with_secondary_index: bool) -> Vec<String> {
    let conn = rusqlite::Connection::open(path).expect("open");
    stock_rows(&conn, "PRAGMA journal_mode=WAL");
    conn.execute_batch("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")
        .expect("create");
    if with_secondary_index {
        conn.execute_batch("CREATE INDEX idx_t_v ON t(v)")
            .expect("create index");
    }
    let mut outcomes = String::new();
    for stmt in vdbe_gap_script(begin) {
        let ok = conn.execute_batch(&stmt).is_ok();
        outcomes.push(if ok { 'o' } else { 'e' });
    }
    let mut out = vec![outcomes];
    out.extend(stock_digests(&conn));
    out
}

#[test]
fn bd_eb4on_vdbe_gap_inserts_match_stock_and_integrity_check() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("tempdir");
        let mut diffs = Vec::new();
        for (variant, begin, with_index) in [
            ("concurrent_plain", "BEGIN", false),
            ("immediate_plain", "BEGIN IMMEDIATE", false),
            ("concurrent_indexed", "BEGIN", true),
        ] {
            let ours_path = dir.path().join(format!("ours_{variant}.db"));
            let stock_path = dir.path().join(format!("stock_{variant}.db"));
            let ours_path_str = ours_path.to_str().expect("utf-8 path");
            let ours = run_ours_main_script(ours_path_str, begin, with_index).await;
            let stock =
                run_stock_main_script(stock_path.to_str().expect("utf-8 path"), begin, with_index);

            assert_eq!(
                stock[0].matches('e').count(),
                2,
                "{variant}: stock refuses only the two ABORT duplicates (cross-leaf + in-leaf)"
            );
            if ours != stock {
                let first = ours
                    .iter()
                    .zip(&stock)
                    .position(|(a, b)| a != b)
                    .unwrap_or(0);
                diffs.push(format!(
                    "{variant}: line {first} differs\n  frank={}\n  stock={}",
                    ours[first].chars().take(400).collect::<String>(),
                    stock[first].chars().take(400).collect::<String>()
                ));
            }

            let reader = rusqlite::Connection::open(ours_path_str).expect("stock opens ours");
            let stock_on_ours = stock_digests(&reader);
            if stock_on_ours[..] != stock[1..] {
                let first = stock_on_ours
                    .iter()
                    .zip(&stock[1..])
                    .position(|(a, b)| a != b)
                    .unwrap_or(0);
                diffs.push(format!(
                    "{variant}: stock reading our file, digest {first} differs\n  ours_file={}\n  stock={}",
                    stock_on_ours[first].chars().take(400).collect::<String>(),
                    stock[first + 1].chars().take(400).collect::<String>()
                ));
            }
        }
        assert!(diffs.is_empty(), "{}", diffs.join("\n"));
    });
}

/// Floor/max observability keeper: verifies `last_insert_rowid()` and every
/// implicit rowid after gap inserts + max deletions + rowid-changing UPDATEs +
/// negative rowids + re-entrant AFTER INSERT triggers match stock 3.54.1.
fn floor_and_trigger_steps() -> Vec<(&'static str, bool)> {
    // (sql, record_last_insert_rowid)
    vec![
        ("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)", false),
        (
            "CREATE TABLE neg(id INTEGER PRIMARY KEY, v TEXT)",
            false,
        ),
        ("BEGIN", false),
        (
            "INSERT INTO t(id, v) \
             WITH RECURSIVE g(value) AS (SELECT 1 UNION ALL SELECT value + 1 FROM g WHERE value < 200) \
             SELECT value, 's-' || value FROM g",
            false,
        ),
        (
            "INSERT INTO t(id, v) \
             WITH RECURSIVE g(value) AS (SELECT 501 UNION ALL SELECT value + 1 FROM g WHERE value < 700) \
             SELECT value, 's-' || value FROM g",
            false,
        ),
        ("COMMIT", false),
        // Create trigger after seed so initial max(id) is exactly 700.
        (
            "CREATE TRIGGER tr_hi AFTER INSERT ON t WHEN NEW.id BETWEEN 100 AND 105 \
             BEGIN INSERT INTO t(id, v) VALUES (NEW.id + 9000, 'trig-' || NEW.id); END",
            false,
        ),
        // Txn A1: gap inserts populate any visible-max cache with 700.
        ("BEGIN", false),
        ("INSERT INTO t(id, v) VALUES (201, 'g-201')", true),
        ("INSERT INTO t(id, v) VALUES (202, 'g-202')", true),
        ("COMMIT", false),
        // Txn A2: delete max (700), allocate implicit rowid (must reclaim 700
        // like stock), then explicit gap insert (203), then next implicit rowid
        // (must be 701). A stale max=700 cache surviving COMMIT or DELETE would
        // bump the floor wrong.
        ("BEGIN", false),
        ("DELETE FROM t WHERE id = 700", false),
        ("INSERT INTO t(v) VALUES ('imp-after-del-1')", true),
        ("INSERT INTO t(id, v) VALUES (203, 'g-203')", true),
        ("INSERT INTO t(v) VALUES ('imp-after-del-2')", true),
        ("COMMIT", false),
        // Txn B: delete max in its own txn, then fresh txn with implicit + gap.
        ("BEGIN", false),
        ("DELETE FROM t WHERE id >= 700", false),
        ("COMMIT", false),
        ("BEGIN", false),
        ("INSERT INTO t(v) VALUES ('imp-after-del-fresh')", true),
        ("INSERT INTO t(id, v) VALUES (204, 'g-204')", true),
        ("COMMIT", false),
        // Txn C: gap insert, UPDATE raises max rowid to 2000, another gap insert, then implicit.
        ("BEGIN", false),
        ("INSERT INTO t(id, v) VALUES (205, 'g-205')", true),
        ("UPDATE t SET id = 2000 WHERE id = 205", false),
        ("INSERT INTO t(id, v) VALUES (206, 'g-206')", true),
        ("INSERT INTO t(v) VALUES ('imp-after-upd')", true),
        ("COMMIT", false),
        // Txn D: re-entrant AFTER INSERT trigger raises max to 9105 mid-INSERT..SELECT.
        ("BEGIN", false),
        ("DELETE FROM t WHERE id BETWEEN 100 AND 105", false),
        (
            "INSERT INTO t(id, v) \
             WITH RECURSIVE g(value) AS (SELECT 100 UNION ALL SELECT value + 1 FROM g WHERE value < 105) \
             SELECT value, 're-' || value FROM g",
            true,
        ),
        ("INSERT INTO t(id, v) VALUES (207, 'g-207')", true),
        ("INSERT INTO t(v) VALUES ('imp-after-trig')", true),
        ("COMMIT", false),
        // Txn E: SAVEPOINT inserts high rowid 15000, ROLLBACK TO removes it, then gap + implicit.
        ("BEGIN", false),
        ("INSERT INTO t(id, v) VALUES (208, 'g-208')", true),
        ("SAVEPOINT sp_max", false),
        ("INSERT INTO t(id, v) VALUES (15000, 'hi-rolled-back')", true),
        ("INSERT INTO t(id, v) VALUES (209, 'g-209-rb')", true),
        ("ROLLBACK TO sp_max", false),
        ("RELEASE sp_max", false),
        ("INSERT INTO t(id, v) VALUES (210, 'g-210')", true),
        ("INSERT INTO t(v) VALUES ('imp-after-sp-rb')", true),
        ("COMMIT", false),
        // Txn F: Negative rowids + gap between negatives + implicit rowid.
        ("BEGIN", false),
        ("INSERT INTO neg(id, v) VALUES (-50, 'n50')", true),
        ("INSERT INTO neg(id, v) VALUES (-10, 'n10')", true),
        ("INSERT INTO neg(id, v) VALUES (-30, 'n30')", true),
        ("INSERT INTO neg(id, v) VALUES (-29, 'n29')", true),
        ("INSERT INTO neg(v) VALUES ('imp-neg-1')", true),
        ("INSERT INTO neg(v) VALUES ('imp-neg-2')", true),
        ("COMMIT", false),
    ]
}

#[test]
fn bd_eb4on_floor_and_last_insert_rowid_match_stock_across_mutations() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("tempdir");
        let ours_path = dir.path().join("ours_floor.db");
        let stock_path = dir.path().join("stock_floor.db");
        let ours_str = ours_path.to_str().expect("utf-8");
        let stock_str = stock_path.to_str().expect("utf-8");

        let ours_conn = Connection::open(ours_str).await.expect("open ours");
        ours_conn
            .execute("PRAGMA journal_mode=WAL")
            .await
            .expect("wal");
        let stock_conn = rusqlite::Connection::open(stock_str).expect("open stock");
        stock_rows(&stock_conn, "PRAGMA journal_mode=WAL");

        let mut ours_trace = Vec::new();
        let mut stock_trace = Vec::new();
        for (sql, check_lir) in floor_and_trigger_steps() {
            ours_conn
                .execute(sql)
                .await
                .unwrap_or_else(|e| panic!("fsqlite {sql}: {e}"));
            stock_conn
                .execute_batch(sql)
                .unwrap_or_else(|e| panic!("stock {sql}: {e}"));
            if check_lir {
                ours_trace.push(format!(
                    "{sql} => {}",
                    ours_rows(&ours_conn, "SELECT last_insert_rowid()").await
                ));
                stock_trace.push(format!(
                    "{sql} => {}",
                    stock_rows(&stock_conn, "SELECT last_insert_rowid()")
                ));
            }
        }
        assert_eq!(ours_trace, stock_trace, "last_insert_rowid trace diverged");

        for q in [
            "SELECT id, v FROM t ORDER BY id",
            "SELECT id, v FROM neg ORDER BY id",
            "PRAGMA integrity_check",
        ] {
            let o = ours_rows(&ours_conn, q).await;
            let s = stock_rows(&stock_conn, q);
            assert_eq!(o, s, "query diverged: {q}");
        }
        ours_conn.close().await.expect("close");

        let reader = rusqlite::Connection::open(ours_str).expect("stock opens ours");
        assert_eq!(stock_rows(&reader, "PRAGMA integrity_check"), "ok");
        assert_eq!(
            stock_rows(&reader, "SELECT id, v FROM t ORDER BY id"),
            stock_rows(&stock_conn, "SELECT id, v FROM t ORDER BY id")
        );
        assert_eq!(
            stock_rows(&reader, "SELECT id, v FROM neg ORDER BY id"),
            stock_rows(&stock_conn, "SELECT id, v FROM neg ORDER BY id")
        );
    });
}

/// Concurrent writer floor safety: writer A fills a gap while writer B appends
/// implicit rowids on a fresh concurrent transaction; both commit without
/// rowid collision and stock reads `PRAGMA integrity_check = ok`.
#[test]
fn bd_eb4on_concurrent_gap_writer_preserves_shared_rowid_floor() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("concurrent_floor.db");
        let path_str = path.to_str().expect("utf-8");

        let conn_a = Connection::open(path_str).await.expect("open A");
        conn_a.execute("PRAGMA journal_mode=WAL").await.expect("wal");
        conn_a
            .execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")
            .await
            .expect("create");
        conn_a.execute("BEGIN").await.expect("begin seed");
        conn_a
            .execute(&range_cte_insert("INSERT", "seed", 1, 500))
            .await
            .expect("seed 1");
        conn_a
            .execute(&range_cte_insert("INSERT", "seed", 1001, 1500))
            .await
            .expect("seed 2");
        conn_a.execute("COMMIT").await.expect("commit seed");

        let conn_b = Connection::open(path_str).await.expect("open B");
        // Phase 1: Writer A inserts gap rows on leaves strictly disjoint from
        // the rightmost leaf while Writer B concurrently allocates implicit
        // rowids on the rightmost leaf; both must commit cleanly without
        // rowid collision (and A's cached visible max must not perturb B's
        // floor or cause false SSI pivot aborts).
        conn_a.execute("BEGIN").await.expect("begin A");
        for id in 501..=520 {
            conn_a
                .execute(&sql_insert_literal(Conflict::Abort, id, &row_val("ga", id)))
                .await
                .expect("gap A");
        }
        conn_b.execute("BEGIN").await.expect("begin B");
        conn_b
            .execute("INSERT INTO t(v) VALUES ('b-imp-1')")
            .await
            .expect("imp B1");
        let b_id1: i64 = ours_rows(&conn_b, "SELECT last_insert_rowid()")
            .await
            .parse()
            .expect("i64");
        assert!(
            b_id1 > 1500,
            "shared allocator floor must stay > 1500 during concurrent gap insert; got {b_id1}"
        );
        conn_b
            .execute("INSERT INTO t(v) VALUES ('b-imp-2')")
            .await
            .expect("imp B2");
        let b_id2: i64 = ours_rows(&conn_b, "SELECT last_insert_rowid()")
            .await
            .parse()
            .expect("i64");
        assert_eq!(b_id2, b_id1 + 1);
        conn_a.execute("COMMIT").await.expect("commit A");
        conn_b.execute("COMMIT").await.expect("commit B");

        // Phase 2: Writer A fills gap rows, then inserts an explicit rowid
        // ABOVE max (2000), then fills more gap rows below it; after A commits,
        // Writer B's implicit rowid must land strictly above 2000.
        conn_a.execute("BEGIN").await.expect("begin A2");
        for id in 521..=540 {
            conn_a
                .execute(&sql_insert_literal(Conflict::Abort, id, &row_val("ga2", id)))
                .await
                .expect("gap A2");
        }
        conn_a
            .execute(&sql_insert_literal(Conflict::Abort, 2000, &row_val("hi", 2000)))
            .await
            .expect("hi A");
        for id in 541..=560 {
            conn_a
                .execute(&sql_insert_literal(Conflict::Abort, id, &row_val("ga3", id)))
                .await
                .expect("gap A3");
        }
        conn_a.execute("COMMIT").await.expect("commit A2");

        conn_b.execute("BEGIN").await.expect("begin B2");
        conn_b
            .execute("INSERT INTO t(v) VALUES ('b-imp-3')")
            .await
            .expect("imp B3");
        let b_id3: i64 = ours_rows(&conn_b, "SELECT last_insert_rowid()")
            .await
            .parse()
            .expect("i64");
        assert_eq!(
            b_id3, 2001,
            "after explicit 2000 + trailing gap inserts, next implicit rowid must be 2001"
        );
        conn_b.execute("COMMIT").await.expect("commit B2");
        conn_a.close().await.expect("close A");
        conn_b.close().await.expect("close B");

        let reader = rusqlite::Connection::open(path_str).expect("stock opens ours");
        assert_eq!(stock_rows(&reader, "PRAGMA integrity_check"), "ok");
        assert_eq!(
            stock_rows(&reader, "SELECT count(*) FROM t"),
            (1000 + 60 + 1 + 3).to_string()
        );
    });
}
