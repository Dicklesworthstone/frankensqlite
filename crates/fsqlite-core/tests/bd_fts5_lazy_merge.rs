#![recursion_limit = "512"]

//! bd-fts5-lazy-shadow-reads-itcc4.3 merge policy — e2e keeper.
//!
//! FrankenSQLite inserts past `automerge` into a lazy `contentless_delete` FTS5
//! table (with a prefix index): the on-disk segments MERGE — the `_data` leaf
//! count drops well below one-per-insert — without losing any row or corrupting
//! the prefix-index doclists, a DELETE after the merge still tombstones, and
//! bundled stock C SQLite reads the merged (and post-delete) image identically.
//!
//! bd-0lh6x keepers: segids are reused, so thousands of single-row INSERTs keep
//! every live segid in stock's allocation range `1..=2000`, and `'optimize'`
//! renumbers a lone segment an older build left at a high segid.

use fsqlite_core::connection::Connection;
use fsqlite_ext_fts5::Fts5StructureRecord;
use fsqlite_types::value::SqliteValue;

fn rowids(rows: &[fsqlite_core::connection::Row]) -> Vec<i64> {
    rows.iter()
        .map(|row| match row.values()[0] {
            SqliteValue::Integer(n) => n,
            ref other => panic!("expected rowid integer, got {other:?}"),
        })
        .collect()
}

#[test]
fn bd_fts5_lazy_merge_bounds_segments_and_stays_stock_readable() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("fts5_lazy_merge.db");
        let db_str = db_path.to_string_lossy().into_owned();

        let conn = Connection::open(&db_str).await.unwrap();
        // The prefix index ('2 3') makes the merge carry prefix-index doclists,
        // exercising the raw-empty-key term enumerator.
        conn.execute(
            "CREATE VIRTUAL TABLE t USING fts5(body, content='', contentless_delete=1, prefix='2 3');",
        )
        .await
        .unwrap();

        // Five single-row INSERT statements => five level-0 segments; automerge=4
        // fires after the fourth append and merges the oldest run.
        for id in 1..=5 {
            conn.execute(&format!(
                "INSERT INTO t(rowid, body) VALUES ({id}, 'common rust term{id}');"
            ))
            .await
            .unwrap();
        }

        // Without a merge, `_data` would hold >= 5 segment leaves (+ structure +
        // averages) = >= 7 rows; the merge collapses them below the insert count.
        let count_rows = conn.query("SELECT count(*) FROM t_data;").await.unwrap();
        let data_count = match count_rows[0].values()[0] {
            SqliteValue::Integer(n) => n,
            ref other => panic!("count(*) not an integer: {other:?}"),
        };
        assert!(
            data_count < 5,
            "merge must collapse the segment leaves: {data_count} _data rows for 5 single-row inserts"
        );

        // No row lost by the merge: all five match 'common'.
        let common = conn
            .query("SELECT rowid FROM t WHERE t MATCH 'common' ORDER BY rowid;")
            .await
            .unwrap();
        assert_eq!(
            rowids(&common),
            vec![1, 2, 3, 4, 5],
            "every row survives the merge"
        );

        // DELETE after the merge must still tombstone (validates the merged
        // segment's [min, max] origin span).
        conn.execute("DELETE FROM t WHERE rowid = 3;")
            .await
            .unwrap();
        let after_delete = conn
            .query("SELECT rowid FROM t WHERE t MATCH 'common' ORDER BY rowid;")
            .await
            .unwrap();
        assert_eq!(
            rowids(&after_delete),
            vec![1, 2, 4, 5],
            "delete-after-merge tombstones the merged row"
        );
        conn.close().await.unwrap();

        // Stock C SQLite reads the merged, post-delete image.
        let stock = rusqlite::Connection::open(&db_path).unwrap();
        let integrity: String = stock
            .query_row("PRAGMA integrity_check;", [], |r| r.get(0))
            .unwrap();
        assert_eq!(integrity, "ok", "stock integrity_check on the merged image");

        let matched: Vec<i64> = stock
            .prepare("SELECT rowid FROM t WHERE t MATCH 'common' ORDER BY rowid")
            .unwrap()
            .query_map([], |r| r.get(0))
            .unwrap()
            .collect::<std::result::Result<Vec<_>, _>>()
            .unwrap();
        assert_eq!(
            matched,
            vec![1, 2, 4, 5],
            "stock reads the merged corpus minus the deleted row"
        );

        // The prefix-index doclists survived the merge: a stock prefix MATCH
        // ('ter*' -> 'term1'..'term5') still finds every live row.
        let prefixed: Vec<i64> = stock
            .prepare("SELECT rowid FROM t WHERE t MATCH 'ter*' ORDER BY rowid")
            .unwrap()
            .query_map([], |r| r.get(0))
            .unwrap()
            .collect::<std::result::Result<Vec<_>, _>>()
            .unwrap();
        assert_eq!(
            prefixed,
            vec![1, 2, 4, 5],
            "prefix-index doclists survive the merge"
        );
    });
}

async fn scalar_i64(conn: &Connection, sql: &str) -> i64 {
    match conn.query(sql).await.unwrap()[0].values()[0] {
        SqliteValue::Integer(n) => n,
        ref other => panic!("expected an integer from `{sql}`, got {other:?}"),
    }
}

fn stock_rowids(stock: &rusqlite::Connection, sql: &str) -> Vec<i64> {
    stock
        .prepare(sql)
        .unwrap()
        .query_map([], |r| r.get(0))
        .unwrap()
        .collect::<std::result::Result<Vec<_>, _>>()
        .unwrap()
}

/// Every segid that owns a segment-leaf row of `t_data` (`id >> 37`, leaving
/// out the structure/averages rows and the tombstone range).
const LIVE_SEGIDS: &str =
    "SELECT DISTINCT id >> 37 FROM t_data WHERE (id >> 37) BETWEEN 1 AND 65535 ORDER BY 1;";

/// bd-0lh6x: a new segment takes the smallest segid no live segment uses, as
/// in stock, so ids freed by the merges come back. Allocating `max + 1`
/// climbed about 4/3 per single-row INSERT, past the 2000-segment allocation
/// range by this loop's end (~3,300) and past the 16-bit segid every `_data`
/// rowid carries after ~49k inserts, where every read failed.
#[test]
fn bd_0lh6x_single_row_inserts_reuse_segids_and_stay_stock_readable() {
    const INSERTS: i64 = 2_500;
    for (label, create) in [
        ("content", "CREATE VIRTUAL TABLE t USING fts5(body);"),
        (
            "contentless_delete",
            "CREATE VIRTUAL TABLE t USING fts5(body, content='', contentless_delete=1);",
        ),
    ] {
        asupersync::test_utils::run_test(|| async move {
            let dir = tempfile::tempdir().unwrap();
            let db_path = dir.path().join(format!("segid_{label}.db"));
            let db_str = db_path.to_string_lossy().into_owned();

            let conn = Connection::open(&db_str).await.unwrap();
            conn.execute(create).await.unwrap();
            conn.execute("BEGIN;").await.unwrap();
            for id in 1..=INSERTS {
                let word = if id % 3 == 0 { "fizz" } else { "buzz" };
                conn.execute(&format!(
                    "INSERT INTO t(rowid, body) VALUES ({id}, '{word} term{id}');"
                ))
                .await
                .unwrap();
            }
            conn.execute("COMMIT;").await.unwrap();

            let segids = rowids(&conn.query(LIVE_SEGIDS).await.unwrap());
            let max_segid = segids.last().copied().unwrap_or(0);
            assert!(
                (1..=2_000).contains(&max_segid),
                "{label}: live segids stay in the allocation range after {INSERTS} \
                 single-row inserts: {segids:?}"
            );
            let fizz = rowids(
                &conn
                    .query("SELECT rowid FROM t WHERE t MATCH 'fizz' ORDER BY rowid;")
                    .await
                    .unwrap(),
            );
            let expected: Vec<i64> = (1..=INSERTS).filter(|id| id % 3 == 0).collect();
            assert_eq!(fizz, expected, "{label}: every fizz row matches");
            assert_eq!(
                scalar_i64(&conn, "SELECT count(*) FROM t WHERE t MATCH 'buzz';").await,
                INSERTS - INSERTS / 3,
                "{label}: every buzz row matches"
            );
            conn.close().await.unwrap();

            let stock = rusqlite::Connection::open(&db_path).unwrap();
            stock
                .execute("INSERT INTO t(t) VALUES('integrity-check');", [])
                .unwrap_or_else(|err| panic!("{label}: stock fts5 integrity-check: {err}"));
            let integrity: String = stock
                .query_row("PRAGMA integrity_check;", [], |r| r.get(0))
                .unwrap();
            assert_eq!(integrity, "ok", "{label}: stock integrity_check");
            assert_eq!(
                stock_rowids(&stock, "SELECT rowid FROM t WHERE t MATCH 'fizz' ORDER BY rowid"),
                expected,
                "{label}: stock reads the same fizz rows"
            );
        });
    }
}

/// bd-0lh6x: `'optimize'` rewrites a lone segment whose segid lies past the
/// allocation range (as a build before the fix left it after ~30k
/// single-row inserts), so the rewrite takes a low segid. Before the fix a
/// lone tombstone-free segment counted as optimized and kept its id.
#[test]
fn bd_0lh6x_optimize_renumbers_a_lone_high_segid_segment() {
    const HIGH: i64 = 40_000;
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("high_segid.db");
        let db_str = db_path.to_string_lossy().into_owned();

        let conn = Connection::open(&db_str).await.unwrap();
        conn.execute("CREATE VIRTUAL TABLE t USING fts5(body);")
            .await
            .unwrap();
        for id in 1..=6 {
            conn.execute(&format!(
                "INSERT INTO t(rowid, body) VALUES ({id}, 'alpha term{id}');"
            ))
            .await
            .unwrap();
        }
        conn.execute("INSERT INTO t(t) VALUES('optimize');")
            .await
            .unwrap();
        conn.close().await.unwrap();

        // Renumber the lone segment to segid HIGH with stock: its leaf rows,
        // its structure entry and its `%_idx` seek rows.
        {
            let stock = rusqlite::Connection::open(&db_path).unwrap();
            let block: Vec<u8> = stock
                .query_row("SELECT block FROM t_data WHERE id = 10;", [], |r| r.get(0))
                .unwrap();
            let mut structure = Fts5StructureRecord::decode(&block).unwrap();
            assert_eq!(
                structure.segment_count(),
                1,
                "precondition: optimize left one segment"
            );
            let segment = structure
                .levels
                .iter_mut()
                .flat_map(|level| level.segments.iter_mut())
                .next()
                .unwrap();
            let low = i64::from(segment.segid);
            segment.segid = u32::try_from(HIGH).unwrap();
            stock
                .execute(
                    "UPDATE t_data SET id = id + ((?1 - ?2) << 37) WHERE id >> 37 = ?2;",
                    rusqlite::params![HIGH, low],
                )
                .unwrap();
            stock
                .execute(
                    "UPDATE t_data SET block = ?1 WHERE id = 10;",
                    rusqlite::params![structure.encode()],
                )
                .unwrap();
            stock
                .execute(
                    "UPDATE t_idx SET segid = ?1 WHERE segid = ?2;",
                    rusqlite::params![HIGH, low],
                )
                .unwrap();
            stock
                .execute("INSERT INTO t(t) VALUES('integrity-check');", [])
                .expect("precondition: stock accepts the renumbered image");
            assert_eq!(
                stock_rowids(&stock, LIVE_SEGIDS),
                vec![HIGH],
                "precondition: the lone segment sits at segid {HIGH}"
            );
        }

        let conn = Connection::open(&db_str).await.unwrap();
        conn.execute("INSERT INTO t(t) VALUES('optimize');")
            .await
            .unwrap();
        let segids = rowids(&conn.query(LIVE_SEGIDS).await.unwrap());
        assert_eq!(segids.len(), 1, "optimize leaves one segment: {segids:?}");
        assert!(
            (1..=2_000).contains(&segids[0]),
            "optimize renumbers the lone segment into the allocation range: {segids:?}"
        );
        assert_eq!(
            scalar_i64(
                &conn,
                &format!("SELECT count(*) FROM t_idx WHERE segid = {HIGH};")
            )
            .await,
            0,
            "no %_idx seek row of the old segid survives"
        );
        assert_eq!(
            rowids(
                &conn
                    .query("SELECT rowid FROM t WHERE t MATCH 'alpha' ORDER BY rowid;")
                    .await
                    .unwrap()
            ),
            vec![1, 2, 3, 4, 5, 6],
            "every row survives the renumbering"
        );
        conn.close().await.unwrap();

        let stock = rusqlite::Connection::open(&db_path).unwrap();
        stock
            .execute("INSERT INTO t(t) VALUES('integrity-check');", [])
            .expect("stock fts5 integrity-check after the renumbering optimize");
        assert_eq!(
            stock_rowids(&stock, "SELECT rowid FROM t WHERE t MATCH 'alpha' ORDER BY rowid"),
            vec![1, 2, 3, 4, 5, 6],
            "stock reads every row"
        );
    });
}
