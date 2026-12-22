//! Differential oracle tests for GH#491: synchronous rightmost append on
//! secondary-autoindex `PRIMARY KEY` / `UNIQUE` bulk inserts (`INT PRIMARY KEY`
//! vs `INTEGER PRIMARY KEY`).

use fsqlite_core::connection::Connection;
use fsqlite_types::value::SqliteValue;
use rusqlite::types::Value as RusqliteValue;
use tempfile::tempdir;

async fn fsqlite_rows(conn: &Connection, sql: &str) -> Vec<Vec<String>> {
    conn.query(sql)
        .await
        .unwrap_or_else(|e| panic!("fsqlite query failed for `{sql}`: {e}"))
        .into_iter()
        .map(|row| {
            row.values()
                .iter()
                .map(|val| match val {
                    SqliteValue::Null => "NULL".to_owned(),
                    SqliteValue::Integer(i) => format!("I:{i}"),
                    SqliteValue::Float(f) => format!("F:{f:.12}"),
                    SqliteValue::Text(s) => format!("T:{s}"),
                    SqliteValue::Blob(b) => format!("B:{b:?}"),
                })
                .collect()
        })
        .collect()
}

fn sqlite_rows(conn: &rusqlite::Connection, sql: &str) -> Vec<Vec<String>> {
    let mut stmt = conn
        .prepare(sql)
        .unwrap_or_else(|e| panic!("rusqlite prepare failed for `{sql}`: {e}"));
    let col_count = stmt.column_count();
    stmt.query_map([], |row| {
        let mut out = Vec::with_capacity(col_count);
        for idx in 0..col_count {
            let val: RusqliteValue = row.get(idx)?;
            let fmt = match val {
                RusqliteValue::Null => "NULL".to_owned(),
                RusqliteValue::Integer(i) => format!("I:{i}"),
                RusqliteValue::Real(f) => format!("F:{f:.12}"),
                RusqliteValue::Text(s) => format!("T:{s}"),
                RusqliteValue::Blob(b) => format!("B:{b:?}"),
            };
            out.push(fmt);
        }
        Ok(out)
    })
    .unwrap_or_else(|e| panic!("rusqlite query failed for `{sql}`: {e}"))
    .map(|r| r.expect("row"))
    .collect()
}

async fn assert_parity(fconn: &Connection, rconn: &rusqlite::Connection, sql: &str) {
    let got = fsqlite_rows(fconn, sql).await;
    let want = sqlite_rows(rconn, sql);
    assert_eq!(got, want, "result mismatch for `{sql}`");
}

async fn exec_both(fconn: &Connection, rconn: &rusqlite::Connection, stmts: &[&str]) {
    for sql in stmts {
        fconn
            .execute(sql)
            .await
            .unwrap_or_else(|e| panic!("fsqlite execute failed for `{sql}`: {e}"));
        rconn
            .execute(sql, [])
            .unwrap_or_else(|e| panic!("rusqlite execute failed for `{sql}`: {e}"));
    }
}

async fn run_bulk_and_edge_suite(fconn: &Connection, rconn: &rusqlite::Connection) {
    // 1. GH#491 repro shape (non-INTEGER INT PRIMARY KEY autoindex) large enough
    //    to drive >100 leaf splits and multi-level interior splits.
    exec_both(
        fconn,
        rconn,
        &[
            "CREATE TABLE t(a INT PRIMARY KEY, b VARCHAR);",
            "WITH RECURSIVE cnt(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM cnt WHERE x < 25000) \
             INSERT INTO t SELECT x, 'name'||x FROM cnt;",
        ],
    )
    .await;

    assert_parity(fconn, rconn, "PRAGMA integrity_check;").await;
    assert_parity(fconn, rconn, "SELECT count(*), min(a), max(a), sum(a) FROM t;").await;
    assert_parity(
        fconn,
        rconn,
        "SELECT a, b FROM t WHERE a IN (1, 2, 255, 256, 12345, 24999, 25000) ORDER BY a;",
    )
    .await;
    assert_parity(fconn, rconn, "SELECT a, b FROM t ORDER BY a DESC LIMIT 5;").await;
    assert_parity(fconn, rconn, "SELECT a, b FROM t ORDER BY a ASC LIMIT 5;").await;

    // 2. Duplicate rejection (ABORT, IGNORE, REPLACE) and float-equal-to-int collision.
    assert!(
        fconn
            .execute("INSERT INTO t VALUES (25000, 'dup');")
            .await
            .is_err(),
        "duplicate rightmost PK must fail"
    );
    assert!(
        rconn
            .execute("INSERT INTO t VALUES (25000, 'dup');", [])
            .is_err(),
        "rusqlite duplicate rightmost PK must fail"
    );
    assert!(
        fconn
            .execute("INSERT INTO t VALUES (12345, 'dup_mid');")
            .await
            .is_err(),
        "duplicate middle PK must fail"
    );
    assert!(
        fconn
            .execute("INSERT INTO t VALUES (25000.0, 'dup_float');")
            .await
            .is_err(),
        "float equal to rightmost integer PK must fail"
    );
    assert!(
        rconn
            .execute("INSERT INTO t VALUES (25000.0, 'dup_float');", [])
            .is_err(),
        "rusqlite float equal to rightmost integer PK must fail"
    );

    exec_both(
        fconn,
        rconn,
        &[
            "INSERT OR IGNORE INTO t VALUES (25000, 'ignored'), (25001, 'added_after_ignore'), (25001, 'ignored_2'), (25002, 'added_2');",
            "INSERT OR REPLACE INTO t VALUES (1, 'replaced_1'), (25002, 'replaced_last'), (25003, 'after_replace');",
            "INSERT INTO t VALUES (NULL, 'null_pk_1'), (NULL, 'null_pk_2'), (-10, 'neg_10'), (-1, 'neg_1');",
        ],
    )
    .await;

    assert_parity(fconn, rconn, "PRAGMA integrity_check;").await;
    assert_parity(fconn, rconn, "SELECT count(*), min(a), max(a), sum(a) FROM t;").await;
    assert_parity(
        fconn,
        rconn,
        "SELECT a, b FROM t WHERE a IS NULL OR a IN (-10, -1, 1, 25000, 25001, 25002, 25003) ORDER BY a, b;",
    )
    .await;

    // 3. All SQLite integer serial-type width boundaries (i8/i16/i24/i32/i48/i64, 0, 1, negatives).
    exec_both(
        fconn,
        rconn,
        &[
            "CREATE TABLE bounds(k INT PRIMARY KEY, tag TEXT);",
            "INSERT INTO bounds VALUES \
                (-9223372036854775808, 'i64_min'), \
                (-140737488355329, 'neg_over_i48'), \
                (-140737488355328, 'i48_min'), \
                (-2147483649, 'neg_over_i32'), \
                (-2147483648, 'i32_min'), \
                (-8388609, 'neg_over_i24'), \
                (-8388608, 'i24_min'), \
                (-32769, 'neg_over_i16'), \
                (-32768, 'i16_min'), \
                (-129, 'neg_over_i8'), \
                (-128, 'i8_min'), \
                (-1, 'neg_1'), \
                (0, 'zero'), \
                (1, 'one'), \
                (2, 'two'), \
                (127, 'i8_max'), \
                (128, 'over_i8'), \
                (32767, 'i16_max'), \
                (32768, 'over_i16'), \
                (8388607, 'i24_max'), \
                (8388608, 'over_i24'), \
                (2147483647, 'i32_max'), \
                (2147483648, 'over_i32'), \
                (140737488355327, 'i48_max'), \
                (140737488355328, 'over_i48'), \
                (9223372036854775807, 'i64_max');",
        ],
    )
    .await;
    assert_parity(fconn, rconn, "PRAGMA integrity_check;").await;
    assert_parity(fconn, rconn, "SELECT k, tag FROM bounds ORDER BY k;").await;
    assert!(
        fconn
            .execute("INSERT INTO bounds VALUES (9223372036854775807, 'dup_max');")
            .await
            .is_err(),
        "duplicate i64::MAX must fail"
    );

    // 4. DESC primary key and COLLATE NOCASE unique index must NOT misuse ASC BINARY fast path.
    exec_both(
        fconn,
        rconn,
        &[
            "CREATE TABLE desc_pk(a INT PRIMARY KEY DESC, b TEXT);",
            "INSERT INTO desc_pk VALUES (1, 'a'), (2, 'b'), (3, 'c'), (4, 'd'), (5, 'e');",
            "CREATE TABLE nocase_u(a TEXT UNIQUE COLLATE NOCASE, b INT);",
            "INSERT INTO nocase_u VALUES ('alpha', 1), ('beta', 2);",
        ],
    )
    .await;
    assert!(
        fconn
            .execute("INSERT INTO desc_pk VALUES (3, 'dup');")
            .await
            .is_err(),
        "DESC PK duplicate must fail"
    );
    assert!(
        fconn
            .execute("INSERT INTO nocase_u VALUES ('BETA', 3);")
            .await
            .is_err(),
        "COLLATE NOCASE duplicate must fail"
    );
    assert_parity(fconn, rconn, "PRAGMA integrity_check;").await;
    assert_parity(fconn, rconn, "SELECT a, b FROM desc_pk ORDER BY a DESC;").await;
    assert_parity(fconn, rconn, "SELECT a, b FROM nocase_u ORDER BY b;").await;

    // 5. GH#491 Round 3: non-UNIQUE secondary CREATE INDEX rightmost append,
    //    duplicate-key monotonic rowid tie-breaks, out-of-order/NULL/REAL
    //    interleaving, DESC index, and COLLATE NOCASE non-UNIQUE index.
    exec_both(
        fconn,
        rconn,
        &[
            "CREATE TABLE nu(a INT, b VARCHAR);",
            "CREATE INDEX idx_nu_a ON nu(a);",
            "WITH RECURSIVE cnt(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM cnt WHERE x < 25000) \
             INSERT INTO nu SELECT x, 'nu'||x FROM cnt;",
            // Duplicate-key monotonic inserts (same `a`, strictly increasing rowid)
            // plus interleaved out-of-order, negative, NULL, and REAL values.
            "INSERT INTO nu VALUES \
                (25000, 'dup_1'), (25000, 'dup_2'), (25000, 'dup_3'), \
                (25001, 'after_dup'), (25001, 'after_dup_2'), \
                (12345, 'mid_dup'), (NULL, 'null_1'), (NULL, 'null_2'), \
                (-5, 'neg_5'), (25001.5, 'float_mid'), (25002, 'after_float'), \
                (25002, 'after_float_dup'), (25003, 'final');",
            "CREATE TABLE nu_desc(a INT, b TEXT);",
            "CREATE INDEX idx_nu_desc ON nu_desc(a DESC);",
            "WITH RECURSIVE cnt(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM cnt WHERE x < 1000) \
             INSERT INTO nu_desc SELECT x, 'd'||x FROM cnt;",
            "CREATE TABLE nu_nocase(a TEXT, b INT);",
            "CREATE INDEX idx_nu_nocase ON nu_nocase(a COLLATE NOCASE);",
            "INSERT INTO nu_nocase VALUES ('alpha', 1), ('BETA', 2), ('beta', 3), ('Gamma', 4), ('Alpha', 5);",
        ],
    )
    .await;
    assert_parity(fconn, rconn, "PRAGMA integrity_check;").await;
    assert_parity(fconn, rconn, "SELECT count(*), min(a), max(a) FROM nu;").await;
    assert_parity(
        fconn,
        rconn,
        "SELECT rowid, a, b FROM nu WHERE a IS NULL OR a IN (-5, 1, 12345, 25000, 25001, 25001.5, 25002, 25003) ORDER BY a, rowid;",
    )
    .await;
    assert_parity(
        fconn,
        rconn,
        "SELECT rowid, a, b FROM nu ORDER BY a DESC, rowid DESC LIMIT 10;",
    )
    .await;
    assert_parity(
        fconn,
        rconn,
        "SELECT count(*), min(a), max(a) FROM nu_desc;",
    )
    .await;
    assert_parity(
        fconn,
        rconn,
        "SELECT a, b FROM nu_desc ORDER BY a DESC LIMIT 5;",
    )
    .await;
    assert_parity(
        fconn,
        rconn,
        "SELECT a, b FROM nu_nocase WHERE a = 'beta' COLLATE NOCASE ORDER BY b;",
    )
    .await;

    // 6. GH#491 Round 4: streaming UNION ALL recursive CTE -> INSERT shapes
    //    (outer WHERE, multi-column recursion, CTE LIMIT/OFFSET, LIMIT 0,
    //    OR IGNORE / OR REPLACE, empty anchor, anchor reading target table,
    //    and error parity for column-count mismatch & unknown column).
    exec_both(
        fconn,
        rconn,
        &[
            "CREATE TABLE fib(n INT PRIMARY KEY, val INT, tag TEXT);",
            "WITH RECURSIVE f(n, a, b) AS (\
                SELECT 0, 0, 1 \
                UNION ALL \
                SELECT n + 1, b, a + b FROM f WHERE n < 25\
             ) INSERT INTO fib SELECT n, a, 'f_' || n FROM f WHERE n % 2 = 0;",
            "CREATE TABLE lim(x INT PRIMARY KEY, s TEXT);",
            "WITH RECURSIVE c(x) AS (\
                SELECT 1 UNION ALL SELECT x + 1 FROM c LIMIT 50 OFFSET 10\
             ) INSERT INTO lim SELECT x, 'l' || x FROM c WHERE x % 3 != 0;",
            "CREATE TABLE lim0(x INT);",
            "WITH RECURSIVE c(x) AS (\
                SELECT 1 UNION ALL SELECT x + 1 FROM c LIMIT 0\
             ) INSERT INTO lim0 SELECT x FROM c;",
            "CREATE TABLE empty_cte(x INT);",
            "WITH RECURSIVE c(x) AS (\
                SELECT 1 WHERE 0 UNION ALL SELECT x + 1 FROM c WHERE x < 10\
             ) INSERT INTO empty_cte SELECT x FROM c;",
            "CREATE TABLE conflict_cte(k INT PRIMARY KEY, v TEXT);",
            "INSERT INTO conflict_cte VALUES (2, 'orig_2'), (4, 'orig_4');",
            "WITH RECURSIVE c(x) AS (\
                SELECT 1 UNION ALL SELECT x + 1 FROM c WHERE x < 6\
             ) INSERT OR IGNORE INTO conflict_cte SELECT x, 'ign_' || x FROM c;",
            "WITH RECURSIVE c(x) AS (\
                SELECT 3 UNION ALL SELECT x + 1 FROM c WHERE x < 5\
             ) INSERT OR REPLACE INTO conflict_cte SELECT x, 'rep_' || x FROM c;",
            "CREATE TABLE self_seed(id INT PRIMARY KEY);",
            "INSERT INTO self_seed VALUES (1), (2);",
            "WITH RECURSIVE c(x) AS (\
                SELECT id + 10 FROM self_seed UNION ALL SELECT x + 100 FROM c WHERE x < 200\
             ) INSERT INTO self_seed SELECT x FROM c;",
        ],
    )
    .await;
    assert_parity(fconn, rconn, "PRAGMA integrity_check;").await;
    assert_parity(fconn, rconn, "SELECT n, val, tag FROM fib ORDER BY n;").await;
    assert_parity(fconn, rconn, "SELECT count(*), min(x), max(x) FROM lim;").await;
    assert_parity(fconn, rconn, "SELECT x, s FROM lim ORDER BY x LIMIT 10;").await;
    assert_parity(fconn, rconn, "SELECT count(*) FROM lim0;").await;
    assert_parity(fconn, rconn, "SELECT count(*) FROM empty_cte;").await;
    assert_parity(fconn, rconn, "SELECT k, v FROM conflict_cte ORDER BY k;").await;
    assert_parity(fconn, rconn, "SELECT id FROM self_seed ORDER BY id;").await;

    // Error parity on empty-anchor column-count mismatch and unknown column.
    let col_mismatch_sql =
        "WITH RECURSIVE c(x) AS (SELECT 1 WHERE 0 UNION ALL SELECT x + 1 FROM c WHERE x < 5) \
         INSERT INTO fib SELECT x FROM c;";
    assert!(
        fconn.execute(col_mismatch_sql).await.is_err(),
        "empty-anchor column count mismatch must fail"
    );
    assert!(
        rconn.execute(col_mismatch_sql, []).is_err(),
        "rusqlite empty-anchor column count mismatch must fail"
    );
    let unknown_col_sql =
        "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c WHERE x < 5) \
         INSERT INTO empty_cte SELECT bogus FROM c;";
    assert!(
        fconn.execute(unknown_col_sql).await.is_err(),
        "unknown column in outer SELECT must fail"
    );
    assert!(
        rconn.execute(unknown_col_sql, []).is_err(),
        "rusqlite unknown column in outer SELECT must fail"
    );
}

#[test]
fn gh491_int_primary_key_autoindex_oracle_memory() {
    asupersync::test_utils::run_test(|| async {
        let fconn = Connection::open(":memory:")
            .await
            .expect("open fsqlite :memory:");
        let rconn = rusqlite::Connection::open_in_memory().expect("open rusqlite :memory:");
        run_bulk_and_edge_suite(&fconn, &rconn).await;
    });
}

#[test]
fn gh491_int_primary_key_autoindex_oracle_file_wal() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempdir().expect("tempdir");
        let fpath = dir.path().join("fsqlite_gh491.db");
        let rpath = dir.path().join("sqlite_gh491.db");
        let fpath_str = fpath.to_str().expect("utf8 temp path");
        let fconn = Connection::open(fpath_str)
            .await
            .expect("open fsqlite file");
        let rconn = rusqlite::Connection::open(&rpath).expect("open rusqlite file");
        fconn
            .execute("PRAGMA journal_mode=WAL;")
            .await
            .expect("fsqlite wal");
        rconn
            .execute_batch("PRAGMA journal_mode=WAL;")
            .expect("rusqlite wal");
        run_bulk_and_edge_suite(&fconn, &rconn).await;
        drop(fconn);
        // Reopen from disk to prove persisted B-tree integrity across WAL reload.
        let reopened = Connection::open(fpath_str)
            .await
            .expect("reopen fsqlite file");
        assert_parity(&reopened, &rconn, "PRAGMA integrity_check;").await;
        assert_parity(
            &reopened,
            &rconn,
            "SELECT count(*), min(a), max(a), sum(a) FROM t;",
        )
        .await;
    });
}
