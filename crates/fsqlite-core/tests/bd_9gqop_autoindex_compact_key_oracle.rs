//! bd-9gqop / bd-w4pr1.13.15 stock-compared oracle keeper:
//! verifies unindexed equi-joins that build a staged automatic index with
//! compact pre-decoded leading keys (`IndexRecordSortKey`) against live stock
//! SQLite (`rusqlite` 3.54.1) across `BINARY`, `NOCASE`, and `RTRIM`
//! collations, TEXT keys equal in their first 16 bytes (the prefix-tie path),
//! mixed `INTEGER`/`REAL` keys, `NULL`s, `BLOB`s, file-backed WAL databases,
//! `STRICT` tables, and multi-run external spills (`PRAGMA cache_size = -16`).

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

async fn assert_parity(label: &str, fsql: &Connection, stock: &rusqlite::Connection, sql: &str) {
    let got = fsql_rows(fsql, sql).await;
    let exp = stock_rows(stock, sql);
    assert_eq!(got, exp, "[{label}] stock parity mismatch for `{sql}`");
}

async fn exec_both(label: &str, fsql: &Connection, stock: &rusqlite::Connection, sql: &str) {
    fsql.execute(sql)
        .await
        .unwrap_or_else(|e| panic!("[{label}] fsql exec `{sql}`: {e}"));
    stock
        .execute(sql, [])
        .unwrap_or_else(|e| panic!("[{label}] stock exec `{sql}`: {e}"));
}

async fn run_suite(label: &str, fsql: &Connection, stock: &rusqlite::Connection) {
    // 1. Unindexed BINARY, NOCASE, and RTRIM TEXT tables with heavy 16-byte
    //    prefix ties (exact 15, 16, 17, 24-byte strings sharing the first 16
    //    bytes, trailing spaces, mixed ASCII case, UTF-8, and NULLs).
    for ddl in [
        "CREATE TABLE tb_l (id INTEGER, k TEXT, payload INTEGER);",
        "CREATE TABLE tb_r (id INTEGER, k TEXT, payload INTEGER);",
        "CREATE TABLE tnc_l (id INTEGER, k TEXT COLLATE NOCASE, payload INTEGER);",
        "CREATE TABLE tnc_r (id INTEGER, k TEXT COLLATE NOCASE, payload INTEGER);",
        "CREATE TABLE trt_l (id INTEGER, k TEXT COLLATE RTRIM, payload INTEGER);",
        "CREATE TABLE trt_r (id INTEGER, k TEXT COLLATE RTRIM, payload INTEGER);",
        "CREATE TABLE tmix_l (id INTEGER, k, payload INTEGER);",
        "CREATE TABLE tmix_r (id INTEGER, k, payload INTEGER);",
        "CREATE TABLE tstrict_l (id INT, k TEXT, payload INT) STRICT;",
        "CREATE TABLE tstrict_r (id INT, k TEXT, payload INT) STRICT;",
    ] {
        exec_both(label, fsql, stock, ddl).await;
    }

    // Populate >120 rows per table so the planner builds automatic indexes
    // (including 16-byte prefix ties that differ only at bytes 16..24, which
    // immediately expose a prefix-only mutant that skips tie-break decode!).
    exec_both(label, fsql, stock, "BEGIN;").await;
    for i in 0_i64..160 {
        let base_prefix = format!("prefix16-tie-{:03}", i % 8); // exact 16 bytes!
        let key_bin = match i % 10 {
            0 => format!("'{base_prefix}'"),                      // exact 16 bytes
            1 => format!("'{base_prefix}a'"),                     // 17 bytes, suffix 'a'
            2 => format!("'{base_prefix}b'"),                     // 17 bytes, suffix 'b'
            3 => format!("'{base_prefix}A'"),                     // 17 bytes, suffix 'A'
            4 => format!("'{base_prefix}   '"),                   // 19 bytes, trailing spaces
            5 => format!("'{base_prefix}   x'"),                  // 20 bytes, non-space tail
            6 => format!("'{}'", &base_prefix[..15]),             // 15 bytes
            7 => format!("'{base_prefix}-tail-{:02}'", i % 17),   // 24 bytes
            8 => "NULL".to_owned(),
            _ => format!("'utf8-é-{base_prefix}-{}'", i % 5),
        };
        let key_nc = if i % 2 == 0 {
            key_bin.to_ascii_uppercase()
        } else {
            key_bin.clone()
        };
        let sql_bin_l = format!("INSERT INTO tb_l VALUES ({i}, {key_bin}, {});", i * 3);
        let sql_bin_r = format!("INSERT INTO tb_r VALUES ({i}, {key_bin}, {});", i * 7);
        let sql_nc_l = format!("INSERT INTO tnc_l VALUES ({i}, {key_nc}, {});", i * 5);
        let sql_nc_r = format!("INSERT INTO tnc_r VALUES ({i}, {key_bin}, {});", i * 11);
        let sql_rt_l = format!("INSERT INTO trt_l VALUES ({i}, {key_bin}, {});", i * 13);
        let sql_rt_r = format!("INSERT INTO trt_r VALUES ({i}, {key_bin}, {});", i * 17);
        for s in [
            sql_bin_l, sql_bin_r, sql_nc_l, sql_nc_r, sql_rt_l, sql_rt_r,
        ] {
            exec_both(label, fsql, stock, &s).await;
        }
        if key_bin != "NULL" {
            let sl = format!("INSERT INTO tstrict_l VALUES ({i}, {key_bin}, {});", i * 2);
            let sr = format!("INSERT INTO tstrict_r VALUES ({i}, {key_bin}, {});", i * 9);
            exec_both(label, fsql, stock, &sl).await;
            exec_both(label, fsql, stock, &sr).await;
        }

        // Mixed storage classes: INTEGER, REAL (exact integer-valued & boundary
        // floats, -0.0, 9007199254740993 vs 9007199254740992.0, 3-byte & 6-byte
        // integers), TEXT (with 16-byte prefix ties), BLOB (with 16-byte prefix
        // ties), and NULL.
        let (ml, mr) = match i % 12 {
            0 => ("0".to_owned(), "-0.0".to_owned()),
            1 => ("42".to_owned(), "42.0".to_owned()),
            2 => ("9007199254740993".to_owned(), "9007199254740992.0".to_owned()),
            3 => ("-9223372036854775808".to_owned(), "-9223372036854775808.0".to_owned()),
            4 => ("1000000000000".to_owned(), "1000000000000.0".to_owned()),
            5 => ("-70000".to_owned(), "-70000.0".to_owned()),
            6 => (format!("{}.25", i % 19), format!("{}.25", i % 19)),
            7 => (
                format!("'{base_prefix}-mix-a'"),
                format!("'{base_prefix}-mix-b'"),
            ),
            8 => (
                format!("'{base_prefix}-mix-a'"),
                format!("'{base_prefix}-mix-a'"),
            ),
            9 => (
                "X'3031323334353637383961626364656600'".to_owned(),
                "X'3031323334353637383961626364656601'".to_owned(),
            ),
            10 => (
                "X'3031323334353637383961626364656600'".to_owned(),
                "X'3031323334353637383961626364656600'".to_owned(),
            ),
            _ => ("NULL".to_owned(), "NULL".to_owned()),
        };
        let sm_l = format!("INSERT INTO tmix_l VALUES ({i}, {ml}, {});", i * 3);
        let sm_r = format!("INSERT INTO tmix_r VALUES ({i}, {mr}, {});", i * 5);
        exec_both(label, fsql, stock, &sm_l).await;
        exec_both(label, fsql, stock, &sm_r).await;
    }
    exec_both(label, fsql, stock, "COMMIT;").await;

    // Verify exact join matches and ordering on every table and collation.
    for q in [
        "SELECT l.id, r.id, l.k, l.payload + r.payload FROM tb_l l JOIN tb_r r ON r.k = l.k ORDER BY l.id, r.id;",
        "SELECT count(*), sum(l.payload), sum(r.payload) FROM tb_l l JOIN tb_r r ON r.k = l.k;",
        "SELECT l.id, r.id, l.k, r.k FROM tnc_l l JOIN tnc_r r ON r.k = l.k ORDER BY l.id, r.id;",
        "SELECT count(*), sum(l.payload), sum(r.payload) FROM tnc_l l JOIN tnc_r r ON r.k = l.k;",
        "SELECT l.id, r.id, l.k, r.k FROM trt_l l JOIN trt_r r ON r.k = l.k ORDER BY l.id, r.id;",
        "SELECT count(*), sum(l.payload), sum(r.payload) FROM trt_l l JOIN trt_r r ON r.k = l.k;",
        "SELECT l.id, r.id, typeof(l.k), typeof(r.k), l.payload + r.payload FROM tmix_l l JOIN tmix_r r ON r.k = l.k ORDER BY l.id, r.id;",
        "SELECT count(*), sum(l.payload), sum(r.payload) FROM tmix_l l JOIN tmix_r r ON r.k = l.k;",
        "SELECT l.id, r.id, l.k FROM tstrict_l l JOIN tstrict_r r ON r.k = l.k ORDER BY l.id, r.id;",
        "SELECT count(*), sum(l.payload), sum(r.payload) FROM tstrict_l l JOIN tstrict_r r ON r.k = l.k;",
        // Ensure ORDER BY k also matches stock across prefix ties & collations.
        "SELECT id, k FROM tb_r ORDER BY k, id;",
        "SELECT id, k FROM tnc_r ORDER BY k, id;",
        "SELECT id, k FROM trt_r ORDER BY k, id;",
        "SELECT id, typeof(k), quote(k) FROM tmix_r ORDER BY k, id;",
    ] {
        assert_parity(label, fsql, stock, q).await;
    }

    // 2. Multi-run external spill test (cache_size = -16 => 16 KiB temp budget,
    //    forcing StagedIndexBuild::spill_run + StagedRunMerge over 600 TEXT
    //    records with 16-byte prefix ties).
    exec_both(label, fsql, stock, "PRAGMA cache_size = -16;").await;
    exec_both(
        label,
        fsql,
        stock,
        "CREATE TABLE tspill_l (id INTEGER, k TEXT);",
    )
    .await;
    exec_both(
        label,
        fsql,
        stock,
        "CREATE TABLE tspill_r (id INTEGER, k TEXT);",
    )
    .await;
    exec_both(label, fsql, stock, "BEGIN;").await;
    for i in 0_i64..600 {
        let p = format!("spill-prefix-16-{:02}", i % 10); // > 16 bytes shared!
        let k = format!("'{p}-{:04}'", (i * 73) % 120);
        let sl = format!("INSERT INTO tspill_l VALUES ({i}, {k});");
        let sr = format!("INSERT INTO tspill_r VALUES ({i}, {k});");
        exec_both(label, fsql, stock, &sl).await;
        exec_both(label, fsql, stock, &sr).await;
    }
    exec_both(label, fsql, stock, "COMMIT;").await;
    assert_parity(
        label,
        fsql,
        stock,
        "SELECT count(*), sum(l.id), sum(r.id) FROM tspill_l l JOIN tspill_r r ON r.k = l.k;",
    )
    .await;
    assert_parity(
        label,
        fsql,
        stock,
        "SELECT l.id, r.id, l.k FROM tspill_l l JOIN tspill_r r ON r.k = l.k WHERE l.id < 25 ORDER BY l.id, r.id;",
    )
    .await;
}

#[test]
fn test_bd_9gqop_autoindex_compact_leading_key_matches_stock_sqlite() {
    asupersync::test_utils::run_test(|| async {
        // 1. In-memory database.
        let fsql_mem = Connection::open(":memory:").await.expect("open fsql mem");
        let stock_mem = rusqlite::Connection::open_in_memory().expect("open stock mem");
        run_suite("memory", &fsql_mem, &stock_mem).await;

        // 2. File-backed WAL database.
        let dir = tempdir().expect("tempdir");
        let fsql_path = dir.path().join("fsql_9gqop.db");
        let stock_path = dir.path().join("stock_9gqop.db");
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
        run_suite("file-wal", &fsql_file, &stock_file).await;
    });
}
