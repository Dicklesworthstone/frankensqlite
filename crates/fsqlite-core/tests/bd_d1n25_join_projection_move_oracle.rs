//! bd-d1n25 / bd-w4pr1.12 (lever DS) stock-compared oracle keeper:
//! verifies join and derived-table projections against live stock SQLite
//! (`rusqlite` 3.54.1) across both move-eligible projections (outer aggregates
//! over derived tables / windows, identity projections, NULL-filled raw
//! projections, `SELECT *`, `SELECT s1.*, s2.*`) and reuse/non-move shapes
//! (the same column referenced twice, permutations, narrower prefixes,
//! correlated subqueries over the joined row, window frames over derived
//! tables, `USING` coalescing, extra `ORDER BY` terms, `DISTINCT`, `LIMIT`),
//! in both `:memory:` and file-backed WAL databases.

use fsqlite_core::connection::Connection;
use fsqlite_types::value::SqliteValue;
use tempfile::tempdir;

async fn fsql_rows(conn: &Connection, sql: &str) -> Vec<Vec<String>> {
    let rows = conn
        .query(sql)
        .await
        .unwrap_or_else(|e| panic!("fsqlite query failed for `{sql}`: {e}"));
    rows.into_iter()
        .map(|r| {
            r.values()
                .iter()
                .map(|v| match v {
                    SqliteValue::Null => "NULL".to_owned(),
                    SqliteValue::Integer(i) => format!("I:{i}"),
                    SqliteValue::Float(f) => format!("R:{:#018x}:{f}", f.to_bits()),
                    SqliteValue::Text(s) => format!("T:{s}"),
                    SqliteValue::Blob(b) => format!("B:{b:02x?}"),
                })
                .collect()
        })
        .collect()
}

fn stock_rows(conn: &rusqlite::Connection, sql: &str) -> Vec<Vec<String>> {
    let mut stmt = conn
        .prepare(sql)
        .unwrap_or_else(|e| panic!("stock prepare failed for `{sql}`: {e}"));
    let ncols = stmt.column_count();
    stmt.query_map([], |row| {
        let mut out = Vec::with_capacity(ncols);
        for i in 0..ncols {
            let s = match row.get_ref(i)? {
                rusqlite::types::ValueRef::Null => "NULL".to_owned(),
                rusqlite::types::ValueRef::Integer(n) => format!("I:{n}"),
                rusqlite::types::ValueRef::Real(f) => format!("R:{:#018x}:{f}", f.to_bits()),
                rusqlite::types::ValueRef::Text(b) => {
                    format!("T:{}", String::from_utf8_lossy(b))
                }
                rusqlite::types::ValueRef::Blob(b) => format!("B:{b:02x?}"),
            };
            out.push(s);
        }
        Ok(out)
    })
    .unwrap_or_else(|e| panic!("stock query failed for `{sql}`: {e}"))
    .map(|r| r.expect("stock row decode"))
    .collect()
}

async fn run_oracle_suite(label: &str, fsql: &Connection, stock: &rusqlite::Connection) {
    let setup = [
        "CREATE TABLE t (id INTEGER PRIMARY KEY, a INTEGER, b TEXT, c REAL, raw BLOB);",
        "INSERT INTO t VALUES \
            (1, 10, 'alpha', 1.5, X'0102'), \
            (2, 10, 'beta', 2.5, X'0304'), \
            (3, 20, 'gamma', 3.5, NULL), \
            (4, 20, 'delta', 4.5, X'ff00'), \
            (5, 30, 'eps', NULL, X''), \
            (6, 30, NULL, 6.5, X'beef'), \
            (7, 10, 'zeta', 7.5, X'11'), \
            (8, 20, 'eta', 8.5, X'22');",
        "CREATE TABLE u (k INTEGER PRIMARY KEY, tag TEXT, weight REAL);",
        "INSERT INTO u VALUES (10, 'ten', 10.25), (20, 'twenty', 20.75), (40, 'forty', 40.0);",
        "CREATE TABLE l (k INTEGER, lv TEXT);",
        "CREATE TABLE r (k INTEGER, rv TEXT);",
        "INSERT INTO l VALUES (1, 'L1'), (2, 'L2'), (3, 'L3'), (NULL, 'LN');",
        "INSERT INTO r VALUES (2, 'R2'), (3, 'R3'), (4, 'R4'), (NULL, 'RN');",
    ];
    for sql in setup {
        fsql.execute(sql)
            .await
            .unwrap_or_else(|e| panic!("[{label}] fsql setup `{sql}`: {e}"));
        stock
            .execute(sql, [])
            .unwrap_or_else(|e| panic!("[{label}] stock setup `{sql}`: {e}"));
    }

    let queries = [
        // 1. Move-eligible outer aggregates over derived tables & windows (DS primary target).
        "SELECT count(*), sum(n) FROM (SELECT id g, count(*) n FROM t GROUP BY id);",
        "SELECT count(*), sum(n) FROM (SELECT id % 3 k, count(*) n FROM t GROUP BY id % 3);",
        "SELECT sum(s) FROM (SELECT sum(c) OVER (PARTITION BY a) s FROM t);",
        "SELECT sum(rn) FROM (SELECT row_number() OVER (PARTITION BY a ORDER BY c, id) rn FROM t);",
        // 2. Identity & NULL-filled direct projections on derived tables and joins.
        "SELECT g, n FROM (SELECT id g, count(*) n FROM t GROUP BY id) ORDER BY g;",
        "SELECT * FROM (SELECT id, a, b, c, raw FROM t) ORDER BY id;",
        "SELECT NULL, b, NULL, raw FROM (SELECT a, b, c, raw FROM t) ORDER BY coalesce(b, '');",
        "SELECT s1.*, s2.* FROM (SELECT id, a, b FROM t WHERE id <= 4) s1 \
         JOIN (SELECT k, tag FROM u) s2 ON s1.a = s2.k ORDER BY s1.id;",
        // 3. Joined/derived row reused: same column read multiple times (non-flattenable GROUP BY + JOIN).
        "SELECT g, g FROM (SELECT id g, count(*) n FROM t GROUP BY id) ORDER BY g;",
        "SELECT b, b, a, b FROM (SELECT id, a, b FROM t GROUP BY id) ORDER BY a, coalesce(b, '');",
        "SELECT s1.b, s1.b, s2.tag, s2.tag \
         FROM (SELECT id, a, b FROM t GROUP BY id) s1 JOIN (SELECT k, tag FROM u GROUP BY k) s2 ON s1.a = s2.k \
         ORDER BY s1.id;",
        // 4. Joined/derived row reused by correlated scalar and EXISTS subqueries.
        "SELECT s.g, s.b, (SELECT count(*) FROM t t2 WHERE t2.a = s.a AND t2.id <= s.g) \
         FROM (SELECT id g, a, b FROM t GROUP BY id) s ORDER BY s.g;",
        "SELECT s.a, s.b, EXISTS(SELECT 1 FROM u WHERE u.k = s.a AND u.weight > 15.0) \
         FROM (SELECT id, a, b FROM t GROUP BY id) s ORDER BY s.id;",
        "SELECT s1.id, s1.b, (SELECT sum(t2.c) FROM t t2 WHERE t2.a = s1.a AND t2.id >= s1.id) \
         FROM (SELECT id, a, b FROM t GROUP BY id) s1 LEFT JOIN (SELECT k, tag FROM u GROUP BY k) s2 ON s1.a = s2.k \
         ORDER BY s1.id;",
        // 5. Window frames over derived tables (reads derived row repeatedly across frames).
        "SELECT g, grp, \
                sum(v) OVER (PARTITION BY grp ORDER BY g ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING), \
                count(b) OVER (PARTITION BY grp ORDER BY g ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), \
                lag(b, 1, 'none') OVER (PARTITION BY grp ORDER BY g) \
         FROM (SELECT id g, a grp, b, c v FROM t GROUP BY id) ORDER BY g;",
        "SELECT a, sum(c) OVER (PARTITION BY a ORDER BY c RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) \
         FROM (SELECT id, a, c FROM t GROUP BY id) ORDER BY a, c, id;",
        // 6. Permutations, narrower prefixes, extra ORDER BY terms, DISTINCT, LIMIT/OFFSET.
        "SELECT n, g FROM (SELECT id g, count(*) n FROM t GROUP BY id) ORDER BY g;",
        "SELECT b, a FROM (SELECT a, b, c FROM t) ORDER BY a, coalesce(b, '');",
        "SELECT g FROM (SELECT id g, count(*) n FROM t GROUP BY id) ORDER BY g;",
        "SELECT a, b FROM (SELECT a, b, c FROM t) ORDER BY coalesce(c, -1.0) DESC, a;",
        "SELECT DISTINCT a, b FROM (SELECT a, b FROM t) ORDER BY a, coalesce(b, '');",
        "SELECT DISTINCT a, b FROM (SELECT a, b FROM t) ORDER BY a, coalesce(b, '') LIMIT 4 OFFSET 2;",
        // 7. USING / NATURAL JOIN coalescing (must never bypass coalesced projection).
        "SELECT * FROM l LEFT JOIN r USING (k) ORDER BY k, lv;",
        "SELECT k, lv, rv FROM l LEFT JOIN r USING (k) ORDER BY k, lv;",
        "SELECT l.*, r.* FROM l LEFT JOIN r USING (k) ORDER BY l.k, l.lv;",
    ];

    for sql in queries {
        let got = fsql_rows(fsql, sql).await;
        let exp = stock_rows(stock, sql);
        assert_eq!(got, exp, "[{label}] stock parity mismatch for `{sql}`");
    }
}

#[test]
fn test_bd_d1n25_join_projection_move_matches_stock_sqlite() {
    asupersync::test_utils::run_test(|| async {
        // 1. In-memory database.
        let fsql_mem = Connection::open(":memory:").await.expect("open fsql mem");
        let stock_mem = rusqlite::Connection::open_in_memory().expect("open stock mem");
        run_oracle_suite("memory", &fsql_mem, &stock_mem).await;

        // 2. File-backed WAL database.
        let dir = tempdir().expect("tempdir");
        let fsql_path = dir.path().join("fsql_d1n25.db");
        let stock_path = dir.path().join("stock_d1n25.db");
        let fsql_file = Connection::open(fsql_path.to_string_lossy().into_owned())
            .await
            .expect("open fsql file");
        let stock_file = rusqlite::Connection::open(&stock_path).expect("open stock file");
        fsql_file
            .execute("PRAGMA journal_mode=WAL;")
            .await
            .expect("fsql wal");
        stock_file
            .execute_batch("PRAGMA journal_mode=WAL;")
            .expect("stock wal");
        run_oracle_suite("file-wal", &fsql_file, &stock_file).await;
    });
}
