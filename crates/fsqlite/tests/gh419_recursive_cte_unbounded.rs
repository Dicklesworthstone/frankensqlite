//! GH #419: recursive CTE evaluation must not stop at a hidden round cap.
//!
//! The deep cases used to truncate silently (1001 rows, no error). GH #546
//! adds bounded graph traversal, cancellation and a consumer that requires
//! its initialization PRAGMAs to take effect before it runs these queries.
#![cfg(all(feature = "native", not(target_arch = "wasm32")))]
#![recursion_limit = "512"]

use fsqlite::{Connection, FrankenError, SqliteValue};
use fsqlite_types::cx::{CancelReason, LocalCancelRelay};

fn oracle_rows(oracle: &rusqlite::Connection, sql: &str) -> Vec<Vec<SqliteValue>> {
    let mut statement = oracle.prepare(sql).expect("oracle prepare");
    let column_count = statement.column_count();
    let rows = statement
        .query_map([], |row| {
            (0..column_count)
                .map(|index| {
                    Ok(match row.get_ref(index)? {
                        rusqlite::types::ValueRef::Null => SqliteValue::Null,
                        rusqlite::types::ValueRef::Integer(value) => SqliteValue::Integer(value),
                        rusqlite::types::ValueRef::Real(value) => SqliteValue::Float(value),
                        rusqlite::types::ValueRef::Text(bytes) => {
                            SqliteValue::Text(String::from_utf8_lossy(bytes).into_owned().into())
                        }
                        rusqlite::types::ValueRef::Blob(bytes) => SqliteValue::Blob(bytes.into()),
                    })
                })
                .collect::<rusqlite::Result<Vec<_>>>()
        })
        .expect("oracle query");
    rows.collect::<rusqlite::Result<Vec<_>>>()
        .expect("oracle rows")
}

async fn assert_matches_oracle(connection: &Connection, sql: &str) {
    let oracle = rusqlite::Connection::open_in_memory().expect("stock in-memory oracle");
    let expected = oracle_rows(&oracle, sql);
    let actual: Vec<Vec<SqliteValue>> = connection
        .query(sql)
        .await
        .unwrap_or_else(|error| panic!("{sql}: {error}"))
        .iter()
        .map(|row| row.values().to_vec())
        .collect();
    assert_eq!(actual, expected, "{sql}");
}

#[test]
fn recursion_deeper_than_a_thousand_rounds_is_complete() {
    asupersync::test_utils::run_test(|| async {
        let connection = Connection::open(":memory:").await.expect("open");
        let cases = [
            // General materialization path (mixed aggregates on the CTE).
            "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM c WHERE x<5000) \
             SELECT count(*), sum(x), max(x) FROM c",
            // Direct integer-series sum fast path.
            "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM c WHERE x<1000000) \
             SELECT sum(x) FROM c",
            // Direct sum consumer over a two-column recursion.
            "WITH RECURSIVE c(x, y) AS (SELECT 1, 1 UNION ALL SELECT x+1, y*1 FROM c WHERE x<2500) \
             SELECT sum(y) FROM c",
            // UNION (deduplicating) recursion.
            "WITH RECURSIVE c(x) AS (SELECT 1 UNION SELECT x+1 FROM c WHERE x<3000) \
             SELECT count(*), max(x) FROM c",
            // Plain scan with ORDER BY: no consumer budget applies, full table.
            "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM c WHERE x<4000) \
             SELECT x FROM c ORDER BY x DESC LIMIT 3",
            // Consumer WHERE must not shrink the recursion.
            "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM c WHERE x<4000) \
             SELECT x FROM c WHERE x > 3996 LIMIT 3",
            // Recursive arm that joins another CTE and filters with NOT EXISTS
            // (the reporter's Sudoku solver, GH #419).
            "WITH RECURSIVE \
               input(sud) AS (VALUES('53..7....6..195....98....6.8...6...34..8.3..17...2...6.6....28....419..5....8..79')), \
               digits(z, lp) AS (VALUES('1', 1) UNION ALL SELECT CAST(lp+1 AS TEXT), lp+1 FROM digits WHERE lp<9), \
               x(s, ind) AS ( \
                 SELECT sud, instr(sud, '.') FROM input \
                 UNION ALL \
                 SELECT substr(s, 1, ind-1) || z || substr(s, ind+1), \
                        instr(substr(s, 1, ind-1) || z || substr(s, ind+1), '.') \
                   FROM x, digits AS z \
                  WHERE ind>0 \
                    AND NOT EXISTS ( \
                          SELECT 1 FROM digits AS lp \
                           WHERE z.z = substr(s, ((ind-1)/9)*9 + lp, 1) \
                              OR z.z = substr(s, ((ind-1)%9) + (lp-1)*9 + 1, 1) \
                              OR z.z = substr(s, (((ind-1)/3) % 3) * 3 + ((ind-1)/27) * 27 + lp + ((lp-1) / 3) * 6, 1))) \
             SELECT s FROM x WHERE ind=0",
        ];
        for sql in cases {
            assert_matches_oracle(&connection, sql).await;
        }
    });
}

#[test]
fn unbounded_recursion_stops_at_the_consumer_limit() {
    asupersync::test_utils::run_test(|| async {
        let connection = Connection::open(":memory:").await.expect("open");
        // No terminating WHERE: only the consumer's LIMIT ends the recursion,
        // as it does in stock sqlite3's streaming evaluation.
        let cases = [
            "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM c) \
             SELECT x FROM c LIMIT 5 OFFSET 2995",
            "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM c) \
             SELECT x * 2 AS doubled, x FROM c LIMIT 3",
            "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM c) \
             SELECT * FROM c LIMIT 0",
            // GH #152: a LIMIT inside the CTE still caps it, past 1000 rows.
            "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM c LIMIT 2500) \
             SELECT count(*), max(x) FROM c",
            // Both limits present: the smaller stopping point wins and the
            // consumer still sees exactly its own window.
            "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM c LIMIT 1500) \
             SELECT x FROM c LIMIT 2 OFFSET 1498",
        ];
        for sql in cases {
            assert_matches_oracle(&connection, sql).await;
        }
    });
}

#[test]
fn strict_pragmas_protect_initialization_and_reset_on_reopen() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("atlas.db");
        let db = Connection::open(path.to_str().unwrap()).await.unwrap();
        let typo = db.prepare("PRAGMA main.Usre_Version = 42").await.unwrap();
        typo.execute().await.expect("default SQLite compatibility");
        db.execute("PRAGMA fsqlite.strict_pragmas = ON")
            .await
            .unwrap();
        db.execute("PRAGMA main.user_version = 31").await.unwrap();
        assert!(matches!(
            typo.execute().await,
            Err(FrankenError::UnknownPragma { name }) if name == "main.usre_version"
        ));
        let error = db
            .execute("PRAGMA jounral_mode = WAL; PRAGMA user_version = 99")
            .await
            .expect_err("a rejected setting must stop the batch");
        assert!(matches!(error, FrankenError::UnknownPragma { name } if name == "jounral_mode"));
        let read = db.prepare("PRAGMA main.user_version").await.unwrap();
        assert_eq!(
            read.query_row().await.unwrap().values(),
            &[SqliteValue::Integer(31)]
        );
        drop(read);
        drop(typo);
        db.close().await.unwrap();

        let stock = rusqlite::Connection::open(&path).unwrap();
        assert_eq!(
            oracle_rows(&stock, "PRAGMA user_version"),
            vec![vec![SqliteValue::Integer(31)]]
        );
        drop(stock);
        let reopened = Connection::open(path.to_str().unwrap()).await.unwrap();
        reopened
            .execute("PRAGMA main.usre_version = 42")
            .await
            .unwrap();
        assert_eq!(
            reopened
                .query_row("PRAGMA user_version")
                .await
                .unwrap()
                .values(),
            &[SqliteValue::Integer(31)]
        );
    });
}

#[cfg(feature = "fts5")]
#[test]
fn strict_connection_filters_virtual_table_and_walks_duplicate_edges() {
    const SETUP: &str = "CREATE VIRTUAL TABLE docs USING fts5(body);
        INSERT INTO docs(rowid, body) VALUES (1,'blue'),(2,'red'),(3,'blue'),(4,'bluebird');
        CREATE TABLE edges(src, dst);
        INSERT INTO edges VALUES (1,2),(1,2),(2,3),(3,1);";
    const FILTER: &str = "SELECT rowid FROM docs WHERE docs MATCH 'blue' ORDER BY rowid";
    const VISITED: &str = "WITH RECURSIVE walk(n) AS (
        VALUES(1) UNION SELECT dst FROM edges JOIN walk ON src=n
    ) SELECT n FROM walk ORDER BY n";
    const BOUNDED: &str = "WITH RECURSIVE walk(n) AS (
        VALUES(1) UNION ALL SELECT dst FROM edges JOIN walk ON src=n LIMIT 4
    ) SELECT n FROM walk ORDER BY n";
    const INVALID: &str = "SELECT rowid FROM docs WHERE docs MATCH 'blue AND'";

    asupersync::test_utils::run_test(|| async {
        let db = Connection::open(":memory:").await.unwrap();
        db.set_strict_pragmas(true);
        assert_eq!(
            db.query_row("PRAGMA fsqlite.strict_pragmas")
                .await
                .unwrap()
                .values(),
            &[SqliteValue::Integer(1)]
        );
        db.execute(SETUP).await.unwrap();
        let stock = rusqlite::Connection::open_in_memory().unwrap();
        stock.execute_batch(SETUP).unwrap();
        for (sql, ids) in [
            (FILTER, &[1, 3][..]),
            (VISITED, &[1, 2, 3]),
            (BOUNDED, &[1, 2, 2, 3]),
        ] {
            let expected: Vec<_> = ids
                .iter()
                .map(|&id| vec![SqliteValue::Integer(id)])
                .collect();
            assert_eq!(oracle_rows(&stock, sql), expected, "stock: {sql}");
            let actual: Vec<_> = db
                .query(sql)
                .await
                .unwrap()
                .iter()
                .map(|r| r.values().to_vec())
                .collect();
            assert_eq!(actual, expected, "{sql}");
        }
        assert!(stock.prepare(INVALID).unwrap().exists([]).is_err());
        assert!(
            db.query(INVALID)
                .await
                .unwrap_err()
                .to_string()
                .contains("fts5")
        );
    });
}

// Request cancellation *from* the third recursive step. No timer or scheduler
// race can turn this into a test of pre-cancelled statement admission.
struct CancelAtThree(LocalCancelRelay);

impl fsqlite_func::ScalarFunction for CancelAtThree {
    fn invoke(&self, args: &[SqliteValue]) -> fsqlite_error::Result<SqliteValue> {
        let [value] = args else {
            return Err(FrankenError::function_error("expected one argument"));
        };
        if value == &SqliteValue::Integer(3) {
            assert!(self.0.cancel_local(CancelReason::UserInterrupt));
        }
        Ok(value.clone())
    }

    fn num_args(&self) -> i32 {
        1
    }

    fn name(&self) -> &str {
        "cancel_at_three"
    }

    fn is_deterministic(&self) -> bool {
        false
    }
}

#[test]
fn recursive_step_cancellation_and_errors_never_return_partial_rows() {
    const WALK: &str = "WITH RECURSIVE c(x) AS (
        VALUES(0) UNION ALL SELECT cancel_at_three(x+1) FROM c WHERE x<20
    ) SELECT x FROM c";
    const OVERFLOW: &str = "WITH RECURSIVE c(x) AS (
        VALUES(0) UNION ALL SELECT abs(-9223372036854775808) FROM c WHERE x=0
    ) SELECT x FROM c";
    asupersync::test_utils::run_test(|| async {
        let db = Connection::open(":memory:").await.unwrap();
        let (operation, relay) = db.root_cx().create_child_with_local_cancel_relay();
        db.register_nondeterministic_scalar_function(CancelAtThree(relay));
        let result = {
            let _binding = db.bind_operation_cx(&operation);
            db.query(WALK).await
        };
        assert!(operation.is_cancel_requested(), "{result:?}");
        assert!(matches!(result, Err(FrankenError::Abort)), "{result:?}");
        assert!(matches!(
            db.query(OVERFLOW).await,
            Err(FrankenError::IntegerOverflow)
        ));
        assert_matches_oracle(
            &db,
            "WITH RECURSIVE c(x) AS (VALUES(0) UNION ALL SELECT x+1 FROM c WHERE x<3)
             SELECT x FROM c ORDER BY x",
        )
        .await;
    });
}
