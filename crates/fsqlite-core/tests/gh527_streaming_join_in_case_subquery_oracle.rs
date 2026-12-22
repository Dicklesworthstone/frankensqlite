//! GH#527: Streaming VDBE join aggregates with `[NOT] IN (list)`, simple and
//! searched `CASE`, and non-correlated derived-table subquery sources on either
//! side of a join (file-backed WAL and `:memory:` parity against stock SQLite).

use fsqlite_core::connection::Connection;
use fsqlite_types::value::SqliteValue;
use rusqlite::types::ValueRef;

fn stock_value(value: ValueRef<'_>) -> SqliteValue {
    match value {
        ValueRef::Null => SqliteValue::Null,
        ValueRef::Integer(value) => SqliteValue::Integer(value),
        ValueRef::Real(value) => SqliteValue::Float(value),
        ValueRef::Text(value) => {
            SqliteValue::Text(std::str::from_utf8(value).expect("UTF-8 fixture").into())
        }
        ValueRef::Blob(value) => SqliteValue::Blob(value.to_vec().into()),
    }
}

fn stock_rows(db: &rusqlite::Connection, sql: &str) -> Vec<Vec<SqliteValue>> {
    let mut stmt = db
        .prepare(sql)
        .unwrap_or_else(|err| panic!("rusqlite prepare failed on `{sql}`: {err}"));
    let width = stmt.column_count();
    stmt.query_map([], |row| {
        (0..width).map(|i| row.get_ref(i).map(stock_value)).collect()
    })
    .unwrap_or_else(|err| panic!("rusqlite query failed on `{sql}`: {err}"))
    .collect::<std::result::Result<Vec<_>, _>>()
    .unwrap_or_else(|err| panic!("rusqlite decode failed on `{sql}`: {err}"))
}

async fn fsq_rows(conn: &Connection, sql: &str) -> Vec<Vec<SqliteValue>> {
    conn.query(sql)
        .await
        .unwrap_or_else(|err| panic!("fsqlite failed on `{sql}`: {err}"))
        .into_iter()
        .map(|row| row.values().to_vec())
        .collect()
}

fn assert_same_rows_and_types(
    actual: &[Vec<SqliteValue>],
    expected: &[Vec<SqliteValue>],
    label: &str,
) {
    let types = |rows: &[Vec<SqliteValue>]| {
        rows.iter()
            .map(|r| r.iter().map(SqliteValue::typeof_str).collect::<Vec<_>>())
            .collect::<Vec<_>>()
    };
    assert_eq!(types(actual), types(expected), "types mismatch for {label}");
    assert_eq!(actual, expected, "values mismatch for {label}");
}

async fn run_parity_suite(wal: bool) {
    let dir = tempfile::tempdir().expect("tempdir");
    let fsq_path = if wal {
        dir.path().join("fsq.db").to_str().unwrap().to_owned()
    } else {
        ":memory:".to_owned()
    };
    let conn = Connection::open(&fsq_path).await.expect("open fsq");
    let stock = if wal {
        rusqlite::Connection::open(dir.path().join("stock.db")).expect("open stock")
    } else {
        rusqlite::Connection::open_in_memory().expect("open stock mem")
    };

    let setup = [
        if wal {
            "PRAGMA journal_mode=WAL;"
        } else {
            "SELECT 1;"
        },
        "CREATE TABLE tiny(id INTEGER PRIMARY KEY, name TEXT COLLATE NOCASE);",
        "CREATE TABLE small(id INTEGER PRIMARY KEY, tid INTEGER, tag TEXT);",
        "CREATE TABLE big(id INTEGER PRIMARY KEY, sid INTEGER NOT NULL, body TEXT);",
        "CREATE INDEX big_sid ON big(sid);",
        "INSERT INTO tiny VALUES (1,'Alpha'),(2,'beta'),(3,'Gamma'),(4,NULL),(5,'delta'),(6,'EPSILON');",
        "INSERT INTO small VALUES (1,1,'a'),(2,2,'b'),(3,3,'c'),(4,NULL,'d'),(5,5,'e'),(6,3,'f'),(7,99,'g');",
        "INSERT INTO big VALUES \
            (1,1,'body1'),(2,2,'body2'),(3,3,'body3'),(4,4,'body4'),\
            (5,5,'body5'),(6,6,'body6'),(7,7,'body7'),(8,3,'body8'),\
            (9,5,'body9'),(10,100,'body10'),(11,1,'body11'),(12,4,'body12');",
    ];
    for sql in setup {
        conn.execute(sql).await.expect("fsq setup");
        stock.execute_batch(sql).expect("stock setup");
    }

    let queries = [
        // Core #527 WHERE IN / NOT IN / NULL IN / empty IN shapes
        "SELECT COUNT(*) FROM big b JOIN small s ON s.id = b.sid WHERE s.tid IN (3, 5);",
        "SELECT COUNT(*) FROM big b JOIN small s ON s.id = b.sid WHERE s.tid NOT IN (3, 5);",
        "SELECT COUNT(*) FROM big b JOIN small s ON s.id = b.sid WHERE s.tid IN (3, NULL);",
        "SELECT COUNT(*) FROM big b JOIN small s ON s.id = b.sid WHERE s.tid NOT IN (3, NULL);",
        "SELECT COUNT(*) FROM big b JOIN small s ON s.id = b.sid WHERE s.tid IN ();",
        "SELECT COUNT(*) FROM big b JOIN small s ON s.id = b.sid WHERE s.tid NOT IN ();",
        "SELECT COUNT(*) FROM big b LEFT JOIN small s ON s.id = b.sid WHERE s.tid IN (3, 5);",
        "SELECT COUNT(*) FROM big b LEFT JOIN small s ON s.id = b.sid WHERE s.tid NOT IN (3, 5);",
        // Affinity in IN list (INTEGER column vs TEXT literals)
        "SELECT COUNT(*) FROM big b JOIN small s ON s.id = b.sid WHERE s.tid IN ('3', '5');",
        // Core #527 SUM(CASE ...) + simple CASE + NULL / ELSE omitted + short-circuit
        "SELECT SUM(CASE WHEN s.tid IN (3, 5) THEN 1 ELSE 0 END) FROM big b JOIN small s ON s.id = b.sid;",
        "SELECT SUM(CASE WHEN s.tid IN (3, 5) THEN 1 END), COUNT(CASE WHEN s.tid = 3 THEN 1 END) FROM big b LEFT JOIN small s ON s.id = b.sid;",
        "SELECT SUM(CASE s.tid WHEN 1 THEN 10 WHEN 3 THEN 30 WHEN NULL THEN 999 ELSE 1 END) FROM big b LEFT JOIN small s ON s.id = b.sid;",
        "SELECT SUM(CASE s.tid WHEN '3' THEN 7 ELSE 0 END) FROM big b JOIN small s ON s.id = b.sid;",
        "SELECT SUM(CASE WHEN s.tid IS NOT NULL AND s.tid > 2 THEN b.id ELSE 0 END) FROM big b LEFT JOIN small s ON s.id = b.sid;",
        "SELECT MIN(CASE WHEN s.tid = 3 THEN b.id END), MAX(CASE WHEN s.tid IN (1, 5) THEN b.id END) FROM big b JOIN small s ON s.id = b.sid;",
        // Core #527 derived-table subquery join shapes on both sides
        "SELECT COUNT(*) FROM big b LEFT JOIN (SELECT id, MAX(name) AS name FROM tiny GROUP BY id) t ON t.id = b.id;",
        "SELECT COUNT(*), COUNT(t.name) FROM big b LEFT JOIN (SELECT id, MAX(name) AS name FROM tiny GROUP BY id) t ON t.id = b.id;",
        "SELECT COUNT(*) FROM (SELECT id FROM tiny GROUP BY id) t JOIN big b ON b.id = t.id;",
        "SELECT COUNT(*), SUM(b.sid) FROM (SELECT id FROM tiny WHERE id IN (1, 3, 5) GROUP BY id) t JOIN big b ON b.id = t.id;",
        // Combined subquery + WHERE IN + SUM(CASE ...)
        "SELECT COUNT(*), SUM(CASE WHEN t.id IN (1, 3) THEN 1 ELSE 0 END) \
         FROM big b LEFT JOIN (SELECT id, MAX(name) AS name FROM tiny GROUP BY id) t ON t.id = b.id \
         WHERE b.sid IN (1, 2, 3, 4, 5);",
        // Empty subquery result on both sides
        "SELECT COUNT(*) FROM big b LEFT JOIN (SELECT id FROM tiny WHERE id > 999 GROUP BY id) t ON t.id = b.id;",
        "SELECT COUNT(*) FROM (SELECT id FROM tiny WHERE id > 999 GROUP BY id) t JOIN big b ON b.id = t.id;",
        // 3-table join with WHERE IN and SUM(CASE ...)
        "SELECT COUNT(*), SUM(CASE WHEN t.id IN (1, 3) THEN 2 ELSE 1 END) \
         FROM big b JOIN small s ON s.id = b.sid LEFT JOIN tiny t ON t.id = s.tid \
         WHERE s.tid IN (1, 3, 5) OR t.id IS NULL;",
        // NOCASE collation in MIN/MAX over CASE must match stock SQLite
        "SELECT MIN(CASE WHEN t.id IS NOT NULL THEN t.name END), MAX(CASE WHEN t.id IS NOT NULL THEN t.name END) \
         FROM big b JOIN small s ON s.id = b.sid JOIN tiny t ON t.id = s.tid;",
    ];

    for sql in queries {
        let actual = fsq_rows(&conn, sql).await;
        let expected = stock_rows(&stock, sql);
        assert_same_rows_and_types(&actual, &expected, &format!("wal={wal}: {sql}"));
    }

    // Negative cases: errors in subquery or outer CASE/IN must fail cleanly and
    // leave no leaked temp tables behind.
    assert!(
        conn.query(
            "SELECT COUNT(*) FROM big b JOIN (SELECT no_such_col FROM tiny GROUP BY 1) t ON t.no_such_col = b.id;"
        )
        .await
        .is_err()
    );
    assert!(
        conn.query("SELECT COUNT(*) FROM big b JOIN small s ON s.id = b.sid WHERE s.no_such_col IN (1, 2);")
            .await
            .is_err()
    );
    // Confirm connection remains clean and sees uncommitted writes in both subquery and base table.
    conn.execute("BEGIN; INSERT INTO tiny VALUES (7, 'zeta'); INSERT INTO big VALUES (13, 7, 'body13');")
        .await
        .expect("begin insert");
    stock
        .execute_batch("BEGIN; INSERT INTO tiny VALUES (7, 'zeta'); INSERT INTO big VALUES (13, 7, 'body13');")
        .expect("stock begin insert");
    let uncommitted_sql =
        "SELECT COUNT(*) FROM (SELECT id FROM tiny GROUP BY id) t JOIN big b ON b.id = t.id;";
    assert_same_rows_and_types(
        &fsq_rows(&conn, uncommitted_sql).await,
        &stock_rows(&stock, uncommitted_sql),
        "uncommitted subquery join",
    );
    conn.execute("ROLLBACK;").await.expect("rollback");
    stock.execute_batch("ROLLBACK;").expect("stock rollback");
    assert_same_rows_and_types(
        &fsq_rows(&conn, uncommitted_sql).await,
        &stock_rows(&stock, uncommitted_sql),
        "post-rollback subquery join",
    );

    conn.close().await.expect("close fsq");
}

#[test]
fn gh527_streaming_join_in_case_subquery_memory_oracle() {
    asupersync::test_utils::run_test(|| async {
        run_parity_suite(false).await;
    });
}

#[test]
fn gh527_streaming_join_in_case_subquery_wal_oracle() {
    asupersync::test_utils::run_test(|| async {
        run_parity_suite(true).await;
    });
}
