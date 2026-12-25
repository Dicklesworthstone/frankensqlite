#![recursion_limit = "512"]

//! GH#404 / bd-jdq9v — FTS5 `%_data` stock-compatibility keeper.
//!
//! An fsqlite-written multi-leaf-page FTS5 index must be readable and
//! verifiable by bundled stock C SQLite:
//!
//! - `PRAGMA integrity_check` = "ok" (previously: "malformed inverted index
//!   for FTS5 table main.t" because every leaf header carried a nonzero
//!   first-rowid offset pointing AFTER the first term, so stock misparsed
//!   every page >= 2 as a doclist continuation);
//! - stock `MATCH` finds terms whose postings live on leaf pages > 1
//!   (previously: silently 0 rows, because fsqlite never wrote `%_idx` rows,
//!   so stock's term seek never left page 1);
//! - an `fts5vocab` scan enumerates the vocabulary without error.
//!
//! The corpus is deliberately sized to force `pgno_last > 1` (the bug is
//! invisible on a single-leaf segment: stock never consults the first-rowid
//! offset or `%_idx` below one leaf page), and the test asserts that
//! precondition so a future corpus shrink cannot silently stop covering the
//! bug. fsqlite reopen parity guards the other direction: the added `%_idx`
//! rows must not break fsqlite's own lazy reader.

use fsqlite_core::connection::Connection;

/// `id & ((1<<37)-1)` — the pgno half of stock's `%_data` segment-leaf rowid
/// encoding `(segid << 37) | pgno`.
const FTS5_DATA_PGNO_MASK: i64 = (1_i64 << 37) - 1;

// A second row is a mismatch even if its predecessor had the expected
// value. In particular, the direct rowid probes must detect extra hits.
async fn franken_count(conn: &Connection, sql: &str) -> i64 {
    let rows = conn.query(sql).await.expect(sql);
    assert_eq!(rows.len(), 1, "FrankenSQLite row count for {sql}");
    let values = rows[0].values();
    assert_eq!(values.len(), 1, "FrankenSQLite column count for {sql}");
    values[0].as_integer().expect(sql)
}

fn stock_count(stock: &rusqlite::Connection, sql: &str) -> i64 {
    let mut stmt = stock.prepare(sql).expect(sql);
    assert_eq!(stmt.column_count(), 1, "SQLite column count for {sql}");
    let mut rows = stmt.query([]).expect(sql);
    let value = rows.next().expect(sql).expect(sql).get(0).expect(sql);
    assert!(rows.next().expect(sql).is_none(), "extra SQLite row for {sql}");
    value
}

#[test]
fn fts5_create_shadow_layout_uses_final_options() {
    asupersync::test_utils::run_test(|| async {
        let cases = [
            ("columnsize=0, columnsize=1", 2, 1),
            ("columnsize=1, columnsize=0, detail=none, prefix='2 3'", 0, 1),
            ("content='', contentless_delete=0, contentless_delete=1", 3, 0),
            ("content='', contentless_delete=1, contentless_delete=0", 2, 0),
            (
                "content='', contentless_unindexed=0, contentless_unindexed=1",
                2,
                1,
            ),
            (
                "content='', contentless_unindexed=1, contentless_unindexed=0",
                2,
                0,
            ),
        ];
        let dir = tempfile::tempdir().expect("temp dir");
        for (i, (options, docsize_cols, content_tables)) in cases.into_iter().enumerate() {
            let path = dir.path().join(format!("layout-{i}.db"));
            let path = path.to_str().expect("UTF-8 path");
            let create = format!(
                "CREATE VIRTUAL TABLE IF NOT EXISTS docs USING fts5(body, label UNINDEXED, {options})"
            );
            let stock = rusqlite::Connection::open_in_memory().expect("open stock");
            let conn = Connection::open(path).await.expect("open franken");
            for _ in 0..2 {
                stock.execute_batch(&create).expect("stock create");
                conn.execute(&create).await.expect("franken create");
            }

            for (sql, expected) in [
                ("SELECT count(*) FROM sqlite_schema WHERE name='docs' AND rootpage=0", 1),
                ("SELECT count(*) FROM pragma_table_info('docs_docsize')", docsize_cols),
                ("SELECT count(*) FROM sqlite_schema WHERE name='docs_content'", content_tables),
                ("SELECT count(*) FROM docs_config WHERE k='version' AND v=4", 1),
                ("SELECT count(*) FROM docs_data WHERE id IN (1, 10)", 2),
            ] {
                assert_eq!(stock_count(&stock, sql), expected, "stock {options}: {sql}");
                assert_eq!(franken_count(&conn, sql).await, expected, "{options}: {sql}");
            }

            let insert = "INSERT INTO docs(rowid, body, label) VALUES (7, 'anchor', 'unindexed')";
            conn.execute(insert).await.expect("franken insert");
            drop(conn);
            let sql = "SELECT rowid FROM docs WHERE docs MATCH 'anchor'";
            let reopened = Connection::open(path).await.expect("franken reopen");
            assert_eq!(franken_count(&reopened, sql).await, 7, "{options}");
            drop(reopened);
            let reopened = rusqlite::Connection::open(path).expect("stock reopen");
            assert_eq!(stock_count(&reopened, sql), 7, "{options}");
        }
    });
}

#[test]
fn rowid_only_postings_survive_two_way_edits_and_automatic_merge() {
    asupersync::test_utils::run_test(|| async {
        for creator_is_stock in [true, false] {
            for option in ["", ",prefix='2 3'"] {
                let dir = tempfile::tempdir().unwrap();
                let path = dir.path().join("membership.db");
                let path = path.to_str().unwrap();
                let create = format!("CREATE VIRTUAL TABLE d USING fts5(a,b,detail=none{option})");
                let seed = "INSERT INTO d(rowid,a,b) VALUES
                    (7,'anchor anchor','old'),(10,'anchor','side'),
                    (140,'anchor','side'),(141,'side','anchor')";
                if creator_is_stock {
                    let conn = rusqlite::Connection::open(path).unwrap();
                    conn.execute_batch(&create).unwrap();
                    conn.execute_batch(seed).unwrap();
                } else {
                    let conn = Connection::open(path).await.unwrap();
                    conn.execute(&create).await.unwrap();
                    conn.execute(seed).await.unwrap();
                    conn.close().await.unwrap();
                }
                let segments = "SELECT count(DISTINCT segid) FROM d_idx";
                let stock = rusqlite::Connection::open(path).unwrap();
                stock
                    .execute_batch(
                        "INSERT INTO d(d) VALUES('integrity-check');
                         UPDATE d SET a='side',b='anchor' WHERE rowid=7;
                         DELETE FROM d WHERE rowid=10;",
                    )
                    .unwrap();
                assert_eq!(stock_count(&stock, segments), 3);
                drop(stock);
                let conn = Connection::open(path).await.unwrap();
                conn.execute("INSERT INTO d(rowid,a,b) VALUES(400,'anchor','side')")
                    .await
                    .unwrap();
                conn.close().await.unwrap();
                let stock = rusqlite::Connection::open(path).unwrap();
                assert_eq!(stock_count(&stock, segments), 1);
                stock
                    .execute_batch("INSERT INTO d(d) VALUES('integrity-check')")
                    .unwrap();
                let conn = Connection::open(path).await.unwrap();
                for term in ["anchor", "an*", "anc*", "side", "old"] {
                    let sql = format!("SELECT rowid FROM d WHERE d MATCH '{term}' ORDER BY rowid DESC");
                    let expected: &[i64] = if term == "old" { &[] } else { &[400, 141, 140, 7] };
                    let rows = conn.query(&sql).await.unwrap();
                    let actual = rows
                        .iter()
                        .map(|row| row.values()[0].as_integer().unwrap())
                        .collect::<Vec<_>>();
                    assert_eq!(actual, expected, "FrankenSQLite {sql}");
                    let mut stmt = stock.prepare(&sql).unwrap();
                    let actual = stmt
                        .query_map([], |row| row.get::<_, i64>(0))
                        .unwrap()
                        .collect::<rusqlite::Result<Vec<_>>>()
                        .unwrap();
                    assert_eq!(actual, expected, "SQLite {sql}");
                }
                conn.close().await.unwrap();
            }
        }
    });
}

/// SQLite numbers the prefix indexes of a file in the order in which the
/// `prefix` options name the lengths, repeated ones included. With another
/// numbering one engine finds no rows for a prefix the other one indexed, and
/// takes the file for corrupt.
#[test]
fn prefix_indexes_are_numbered_in_the_order_of_the_options() {
    const CHECK: &str = "INSERT INTO d(d) VALUES('integrity-check')";
    // The rows a prefix finds, as a sum of 1 << rowid.
    type Rows<'a> = [(&'a str, i64); 5];
    let steps: [(&str, Rows<'_>); 2] = [
        (
            "INSERT INTO d(rowid,body) VALUES(1,'abcdef hello'),(2,'abxyz'),(3,'zzz');
             INSERT INTO d(rowid,body) VALUES(4,'abc')",
            [("a*", 22), ("ab*", 22), ("abc*", 18), ("abcd*", 2), ("z*", 8)],
        ),
        (
            "UPDATE d SET body='abcd' WHERE rowid=3;
             DELETE FROM d WHERE rowid=2",
            [("a*", 26), ("ab*", 26), ("abc*", 26), ("abcd*", 10), ("z*", 0)],
        ),
    ];
    asupersync::test_utils::run_test(|| async {
        for option in ["prefix='3 2'", "prefix='2', prefix='2 3'", "prefix='4 1 4 2'"] {
            for stock_writes_first in [true, false] {
                let dir = tempfile::tempdir().unwrap();
                let path = dir.path().join("prefix.db");
                let path = path.to_str().unwrap();
                let create = format!("CREATE VIRTUAL TABLE d USING fts5(body, {option});");
                let mut before = create.as_str();
                let mut stock_writes = stock_writes_first;
                for (writes, expected) in &steps {
                    let context = format!("{option}, SQLite wrote last: {stock_writes}");
                    let script = format!("{before}{writes}");
                    if stock_writes {
                        let stock = rusqlite::Connection::open(path).unwrap();
                        stock.execute_batch(&script).expect(&context);
                    } else {
                        let conn = Connection::open(path).await.unwrap();
                        for sql in script.split(';') {
                            conn.execute(sql).await.expect(&context);
                        }
                        conn.close().await.unwrap();
                    }
                    let conn = Connection::open(path).await.unwrap();
                    conn.execute(CHECK).await.expect(&context);
                    let stock = rusqlite::Connection::open(path).unwrap();
                    stock.execute_batch(CHECK).expect(&context);
                    for (query, rows) in expected {
                        let sql = format!(
                            "SELECT coalesce(sum(1 << rowid), 0) FROM d WHERE d MATCH '{query}'"
                        );
                        assert_eq!(stock_count(&stock, &sql), *rows, "SQLite, {context}: {sql}");
                        assert_eq!(franken_count(&conn, &sql).await, *rows, "{context}: {sql}");
                    }
                    conn.close().await.unwrap();
                    before = "";
                    stock_writes = !stock_writes;
                }
            }
        }
    });
}

#[test]
fn fts5_signed_rowids_survive_stock_reopen_and_compaction() {
    asupersync::test_utils::run_test(|| async {
        for detail in ["full", "none"] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("signed.db");
            let path = path.to_str().unwrap();
            let stock = rusqlite::Connection::open(path).unwrap();
            stock.execute_batch(&format!(
                "CREATE VIRTUAL TABLE d USING fts5(body, detail={detail}, prefix=2);
                 INSERT INTO d(rowid,body) VALUES(-5,'anchor'),(-1,'anchor'),(0,'anchor'),(10,'anchor');"
            )).unwrap();
            drop(stock);
            let conn = Connection::open(path).await.unwrap();
            let query = "SELECT rowid FROM d WHERE d MATCH 'anchor' ORDER BY rowid";
            let ids = conn.query(query).await.unwrap();
            assert_eq!(ids.iter().map(|row| row.values()[0].as_integer().unwrap()).collect::<Vec<_>>(),
                       [-5, -1, 0, 10]);
            conn.execute("INSERT INTO d(rowid,body) VALUES(-12,'anchor'),(3,'anchor')")
                .await.unwrap();
            conn.execute("INSERT INTO d(d) VALUES('optimize')").await.unwrap();
            conn.close().await.unwrap();
            let stock = rusqlite::Connection::open(path).unwrap();
            stock.execute_batch("INSERT INTO d(d) VALUES('integrity-check')").unwrap();
            for sql in [query, "SELECT rowid FROM d WHERE d MATCH 'an*' ORDER BY rowid"] {
                let actual = stock.prepare(sql).unwrap()
                    .query_map([], |row| row.get::<_, i64>(0)).unwrap()
                    .collect::<rusqlite::Result<Vec<_>>>().unwrap();
                assert_eq!(actual, [-12, -5, -1, 0, 3, 10], "{detail} {sql}");
            }
        }
    });
}

#[test]
fn column_membership_survives_stock_updates_and_franken_compaction() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("column.db");
        let path = path.to_str().unwrap();
        let stock = rusqlite::Connection::open(path).unwrap();
        stock.execute_batch(
            "CREATE VIRTUAL TABLE d USING fts5(a,b,c UNINDEXED,e,detail=column,prefix=2);
             INSERT INTO d(rowid,a,b,e) VALUES(-4,'anchor anchor','anchor','ant'),(0,'other','anchor','anchor'),(5,'ant','end','anchor');"
        ).unwrap();
        drop(stock);
        let conn = Connection::open(path).await.unwrap();
        for (term, expected) in [("a:anchor",vec![-4]), ("b:an*",vec![-4,0]), ("e:anchor",vec![0,5])] {
            let sql = format!("SELECT rowid FROM d WHERE d MATCH '{term}' ORDER BY rowid");
            let ids = conn.query(&sql).await.unwrap();
            assert_eq!(ids.iter().map(|row| row.values()[0].as_integer().unwrap()).collect::<Vec<_>>(),expected,"{term}");
        }
        conn.execute("UPDATE d SET a='other', e='anchor anchor' WHERE rowid=-4").await.unwrap();
        conn.execute("DELETE FROM d WHERE rowid=0").await.unwrap();
        conn.execute("INSERT INTO d(d) VALUES('optimize')").await.unwrap();
        conn.close().await.unwrap();
        let stock = rusqlite::Connection::open(path).unwrap();
        stock.execute_batch("INSERT INTO d(d) VALUES('integrity-check');
            CREATE VIRTUAL TABLE v USING fts5vocab(d,'instance');").unwrap();
        let hits = stock.prepare("SELECT doc,col,offset FROM v WHERE term='anchor' ORDER BY doc,col").unwrap()
            .query_map([],|r| Ok((r.get::<_,i64>(0)?,r.get::<_,String>(1)?,r.get::<_,Option<i64>>(2)?)))
            .unwrap().collect::<rusqlite::Result<Vec<_>>>().unwrap();
        assert_eq!(hits, [(-4, "b".to_owned(), None),(-4, "e".to_owned(), None),(5,"e".to_owned(),None)]);
    });
}

#[test]
fn column_match_preserves_text_instances_and_bm25_across_reopen() {
    asupersync::test_utils::run_test(|| async {
        const CREATE: &str = "CREATE VIRTUAL TABLE d USING fts5(a,b)";
        const SEED: &str = "INSERT INTO d(rowid,a,b) VALUES
            (17,'opal','red'),(23,'red','opal'),(29,'opal','opal'),
            (31,'blue opal blue opal','opal opal opal'),(32,'blue','blue opal'),
            (34,'blue opal green green opal','opal'),
            (35,'opal',NULL),(36,'opal',''),(37,'opalescent','opal'),
            (38,'stone','rock'),(39,'elm','oak'),(40,'rock','stone'),
            (41,'sun','moon'),(42,'moon','sun'),(43,'clay','sand'),
            (44,'wood','ash'),(45,'snow','ice'),(46,'peat','bog')";
        let dir = tempfile::tempdir().unwrap();
        let reference = dir.path().join("stock.db");
        let candidate = dir.path().join("candidate.db");
        let stock = rusqlite::Connection::open(&reference).unwrap();
        stock.execute_batch(&format!("{CREATE};{SEED}")).unwrap();
        let predicates = [
            "a MATCH 'opal'",
            "d MATCH 'a:opal'",
            "d MATCH 'opal'",
            "b MATCH 'opal'",
            "d MATCH 'a:opa*'",
            "d MATCH 'a:\"blue opal\"'",
            "d MATCH '-b:opal'",
            "d MATCH '{a b}:(a:opal NOT a:blue)'",
            "d MATCH 'a:opal OR b:opal'",
            "d MATCH 'a:^opal'",
            "d MATCH 'a:opal OR a:opal'",
            "d MATCH '(a:opal AND a:missing) OR b:opal'",
            "d MATCH '(a:opal NOT a:blue) OR b:opal'",
            "d MATCH 'a:NEAR(blue opal, 0)'",
            "d MATCH 'a:opal' AND d MATCH 'b:opal'",
            "d MATCH 'a:absent'",
        ];
        for stage in ["pending", "stock reopen", "candidate reopen"] {
            let path = if stage == "stock reopen" { &reference } else { &candidate };
            let conn = Connection::open(path.to_str().unwrap()).await.unwrap();
            if stage == "pending" {
                conn.execute(CREATE).await.unwrap();
                conn.execute("BEGIN").await.unwrap();
                conn.execute(SEED).await.unwrap();
            }
            for predicate in predicates {
                let sql = format!(
                    "SELECT rowid,highlight(d,0,'[',']'),highlight(d,1,'[',']'),
                     snippet(d,-1,'[',']','...',6),snippet(d,1,'[',']','...',6),
                     bm25(d),bm25(d,0,3),rank FROM d WHERE {predicate} ORDER BY rank,rowid"
                );
                let expected = stock.prepare(&sql).unwrap().query_map([], |row| {
                    let text = (1..5).map(|i| row.get::<_, Option<String>>(i))
                        .collect::<rusqlite::Result<Vec<_>>>()?;
                    Ok((row.get::<_, i64>(0)?, text, [row.get::<_, f64>(5)?,
                        row.get::<_, f64>(6)?, row.get::<_, f64>(7)?]))
                }).unwrap().collect::<rusqlite::Result<Vec<_>>>().unwrap();
                let actual = conn.query(&sql).await.unwrap_or_else(|e| panic!("{stage} {sql}: {e}"));
                assert_eq!(actual.len(), expected.len(), "{stage} {sql}");
                for (row, (id, text, scores)) in actual.iter().zip(expected) {
                    let values = row.values();
                    assert_eq!(values.len(), 8, "{stage} {sql}");
                    assert_eq!(values[0].as_integer(), Some(id), "{stage} {sql}");
                    for (value, want) in values[1..5].iter().zip(&text) {
                        assert_eq!(value.is_null(), want.is_none(), "{stage} {sql} row {id}");
                        assert_eq!(value.as_text(), want.as_deref(), "{stage} {sql} row {id}");
                    }
                    for (value, want) in values[5..].iter().zip(scores) {
                        let got = value.as_float().unwrap();
                        assert!((got - want).abs() < 1e-14, "{stage} {sql} row {id}: {got} vs {want}");
                    }
                }
            }
            if stage == "pending" {
                conn.execute("COMMIT").await.unwrap();
            }
            conn.close().await.unwrap();
        }
    });
}

#[test]
fn plain_match_scans_by_rowid_and_explicit_rank_still_orders_by_score() {
    asupersync::test_utils::run_test(|| async {
        const CREATE: &str = "CREATE VIRTUAL TABLE d USING fts5(a,b)";
        const INSERT: &str = "INSERT INTO d(rowid,a,b) VALUES
            (1,'opal blue green','s'),(3,'opal opal',''),(2,'opal','opal'),(4,'yellow','a')";
        let stock = rusqlite::Connection::open_in_memory().unwrap();
        stock.execute_batch(&format!("{CREATE};{INSERT}")).unwrap();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("order.db");
        for stage in ["pending", "reopen"] {
            let conn = Connection::open(path.to_str().unwrap()).await.unwrap();
            if stage == "pending" {
                conn.execute(CREATE).await.unwrap();
                conn.execute("BEGIN").await.unwrap();
                conn.execute(INSERT).await.unwrap();
            }
            for (order, ids) in [("", [1, 2]), ("ORDER BY rank,rowid", [3, 2])] {
                let sql = format!("SELECT rowid FROM d WHERE a MATCH 'opal' {order} LIMIT 2");
                let expected = stock.prepare(&sql).unwrap().query_map([], |row| row.get::<_, i64>(0))
                    .unwrap().collect::<rusqlite::Result<Vec<_>>>().unwrap();
                assert_eq!(expected, ids, "control must distinguish the two scans");
                let actual = conn.query(&sql).await.unwrap().iter()
                    .map(|row| row.values()[0].as_integer().unwrap()).collect::<Vec<_>>();
                assert_eq!(actual, expected, "{stage} {sql}");
            }
            if stage == "pending" {
                conn.execute("COMMIT").await.unwrap();
            }
            conn.close().await.unwrap();
        }
    });
}

#[test]
fn stored_fts5_rowid_moves_preserve_cells_and_postings() {
    asupersync::test_utils::run_test(|| async {
        const SEED: &str = "CREATE VIRTUAL TABLE d USING fts5(a,b);
            INSERT INTO d(rowid,a,b) VALUES(1,'opal',NULL),(2,'blue',x'4178'),(4,'red',11)";
        const CELLS: &str = "SELECT rowid,quote(a),typeof(b),quote(b) FROM d ORDER BY rowid";
        const CONTENT: &str = "SELECT id,quote(c0),typeof(c1),quote(c1) FROM d_content ORDER BY id";
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("moves.db");
        let name = path.to_str().unwrap();
        let stock = rusqlite::Connection::open_in_memory().unwrap();
        stock.execute_batch(SEED).unwrap();
        let seed = rusqlite::Connection::open(&path).unwrap();
        seed.execute_batch(SEED).unwrap();
        drop(seed);
        let conn = Connection::open(name).await.unwrap();
        for sql in [
            "UPDATE d SET rowid=3 WHERE rowid=2",
            "UPDATE d SET rowid=9 WHERE rowid IN (1,4)",
            "UPDATE OR IGNORE d SET rowid=4 WHERE rowid=3",
            "SAVEPOINT s",
            "UPDATE OR REPLACE d SET rowid=4 WHERE rowid=1",
            "ROLLBACK TO s",
            "RELEASE s",
            "UPDATE OR REPLACE d SET _rowid_=4,a='green' WHERE rowid=1",
        ] {
            let expected = stock.execute_batch(sql);
            let actual = conn.execute(sql).await;
            assert_eq!(actual.is_ok(), expected.is_ok(), "{sql} {actual:?} {expected:?}");
            for read in [CELLS, CONTENT] {
                let rows = conn.query(read).await.unwrap();
                let expected = stock.prepare(read).unwrap().query_map([], |r| {
                    Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?, r.get::<_, String>(2)?, r.get::<_, String>(3)?))
                }).unwrap().collect::<rusqlite::Result<Vec<_>>>().unwrap();
                assert_eq!(rows.len(), expected.len(), "{sql} {read}");
                for (row, (id, a, ty, b)) in rows.iter().zip(expected) {
                    let values = row.values();
                    assert_eq!(values[0].as_integer(), Some(id), "{sql} {read}");
                    for (value, want) in values[1..].iter().zip([a, ty, b]) {
                        assert_eq!(value.as_text(), Some(want.as_str()), "{sql} {read}");
                    }
                }
            }
        }
        conn.close().await.unwrap();
        let observer = rusqlite::Connection::open(&path).unwrap();
        let reopened = Connection::open(name).await.unwrap();
        for term in ["opal", "blue", "red", "green"] {
            let q = format!("SELECT rowid FROM d WHERE d MATCH '{term}' ORDER BY rowid");
            let stock_ids = |db: &rusqlite::Connection| {
                db.prepare(&q).unwrap().query_map([], |r| r.get::<_, i64>(0))
                    .unwrap().collect::<rusqlite::Result<Vec<_>>>().unwrap()
            };
            let ids = reopened.query(&q).await.unwrap().iter()
                .map(|row| row.values()[0].as_integer().unwrap()).collect::<Vec<_>>();
            assert_eq!(stock_ids(&observer), stock_ids(&stock), "{term}");
            assert_eq!(ids, stock_ids(&stock), "{term}");
        }
        let integrity: String = observer.query_row("PRAGMA integrity_check", [], |r| r.get(0)).unwrap();
        assert_eq!(integrity, "ok");
        reopened.close().await.unwrap();
    });
}

#[test]
fn reduced_detail_bm25_uses_indexed_columns_and_real_frequencies_after_reopen() {
    asupersync::test_utils::run_test(|| async {
        for options in ["detail=none", "detail=column", "detail=none,columnsize=0", "columnsize=0"] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("scores.db");
            let path = path.to_str().unwrap();
            let fixture = format!(
                "CREATE VIRTUAL TABLE d USING fts5(a,b,c UNINDEXED,{options});
                 INSERT INTO d(rowid,a,b,c) VALUES
                  (-4,'one','opal','opal opal'),(7,'opal opal opal','none','opal'),
                  (10,'other','opal opal','opal'),(12,'other','other','opal');"
            );
            let stock = rusqlite::Connection::open(path).unwrap();
            stock.execute_batch(&fixture).unwrap();
            let fresh = Connection::open(":memory:").await.unwrap();
            fresh.execute_batch(&fixture).await.unwrap();
            let reopened = Connection::open(path).await.unwrap();
            for term in ["opal", "opa*"] {
                let sql = format!(
                    "SELECT rowid, bm25(d,1,3), rank, bm25(d,0,0,1) FROM d WHERE d MATCH '{term}' ORDER BY rank, rowid"
                );
                let expected = stock.prepare(&sql).unwrap()
                    .query_map([], |row| Ok((row.get::<_, i64>(0)?, row.get::<_, f64>(1)?, row.get::<_, f64>(2)?, row.get::<_, f64>(3)?)))
                    .unwrap().collect::<rusqlite::Result<Vec<_>>>().unwrap();
                assert_eq!(expected.len(), 3);
                for (source, conn) in [("fresh", &fresh), ("reopened", &reopened)] {
                    let actual = conn.query(&sql).await.unwrap();
                    assert_eq!(actual.len(), expected.len());
                    for (row, &(id, score, rank, unindexed)) in actual.iter().zip(&expected) {
                        assert_eq!(row.values()[0].as_integer(), Some(id), "{options} {source} {sql}");
                        for (idx, value) in [(1, score), (2, rank), (3, unindexed)] {
                            let got = row.values()[idx].as_float().unwrap();
                            assert!((got-value).abs() < 1e-14, "{options} {source} {sql} row {id} column {idx} got {got} expected {value}");
                        }
                    }
                }
            }
            fresh.close().await.unwrap();
            reopened.close().await.unwrap();
        }
    });
}

#[test]
fn fts5_shadow_collision_uses_final_columnsize() {
    asupersync::test_utils::run_test(|| async {
        let stock = rusqlite::Connection::open_in_memory().expect("open stock");
        let conn = Connection::open(":memory:").await.expect("open franken");
        for sql in [
            "CREATE TABLE docs_docsize(note TEXT)",
            "INSERT INTO docs_docsize VALUES ('user data')",
        ] {
            stock.execute_batch(sql).expect("stock user table");
            conn.execute(sql).await.expect("franken user table");
        }

        let collision = "CREATE VIRTUAL TABLE docs USING fts5(body, columnsize=0, columnsize=1)";
        assert!(stock.execute_batch(collision).is_err());
        assert!(conn.execute(collision).await.is_err());

        for sql in [
            "CREATE VIRTUAL TABLE docs USING fts5(body, columnsize=1, columnsize=0)",
            "ALTER TABLE docs RENAME TO renamed",
        ] {
            stock.execute_batch(sql).expect("stock virtual table");
            conn.execute(sql).await.expect("franken virtual table");
        }
        for (sql, expected) in [
            ("SELECT count(*) FROM docs_docsize WHERE note='user data'", 1),
            ("SELECT count(*) FROM sqlite_schema WHERE name='renamed_docsize'", 0),
            ("SELECT count(*) FROM sqlite_schema WHERE name='renamed' AND rootpage=0", 1),
        ] {
            assert_eq!(stock_count(&stock, sql), expected, "stock: {sql}");
            assert_eq!(franken_count(&conn, sql).await, expected, "{sql}");
        }
    });
}

#[test]
fn fts5_legacy_missing_docsize_shadow_preserves_user_table() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("temp dir");
        let path = dir.path().join("legacy-layout.db");
        {
            let stock = rusqlite::Connection::open(&path).expect("open fixture");
            // Recreate the old catalog layout: the declaration enables
            // docsize but the first option prevented allocation of its shadow.
            stock.execute_batch(
                "CREATE VIRTUAL TABLE docs USING fts5(body, columnsize=0);
                 CREATE TABLE docs_docsize(note TEXT);
                 INSERT INTO docs_docsize VALUES ('user data');
                 PRAGMA writable_schema=ON;
                 UPDATE sqlite_schema
                    SET sql='CREATE VIRTUAL TABLE docs USING fts5(body, columnsize=0, columnsize=1)'
                  WHERE name='docs';",
            )
            .expect("write legacy catalog");
        }
        let conn = Connection::open(path.to_str().expect("UTF-8 path"))
            .await
            .expect("open legacy layout");
        assert!(conn.execute("INSERT INTO docs VALUES ('anchor')").await.is_err());
        assert!(conn.execute("ALTER TABLE docs RENAME TO renamed").await.is_err());
        conn.execute("DROP TABLE docs").await.expect("drop virtual table");
        let sql = "SELECT count(*) FROM docs_docsize WHERE note='user data'";
        assert_eq!(franken_count(&conn, sql).await, 1);
    });
}

/// A porter-stable unique token: digit suffixes are never stemmed.
fn tok(n: usize) -> String {
    format!("tok{n:06}")
}

/// Build the GH#404-shaped table and load `rows` documents in multi-row
/// INSERT batches of `batch`, deleting a stripe of earlier rowids every few
/// batches (tombstone coverage). Returns the probe terms recorded while the
/// writer connection is still open, as (term, franken_match_count).
async fn build_corpus(conn: &Connection, rows: usize, batch: usize) -> Vec<(String, i64)> {
    conn.execute(
        "CREATE VIRTUAL TABLE t USING fts5(content, title, created_at UNINDEXED, \
         content='', contentless_delete=1, tokenize='porter');",
    )
    .await
    .expect("create fts5 table");

    let mut rowid = 0_usize;
    let mut batch_index = 0_usize;
    while rowid < rows {
        let mut stmt = String::from("INSERT INTO t(rowid, content, title, created_at) VALUES ");
        let mut first = true;
        for _ in 0..batch.min(rows - rowid) {
            rowid += 1;
            if !first {
                stmt.push(',');
            }
            first = false;
            // Every doc: one globally unique token + two shared words. The
            // unique tokens sort as tok000001..tokNNNNNN, spreading across the
            // whole term space so later ones land on leaf pages > 1.
            stmt.push_str(&format!(
                "({rowid}, 'shared corpus {unique}', 'title {unique}', '2026-09-01')",
                unique = tok(rowid),
            ));
        }
        stmt.push(';');
        conn.execute("BEGIN").await.expect("begin batch");
        conn.execute(&stmt).await.expect("insert batch");
        conn.execute("COMMIT").await.expect("commit batch");
        batch_index += 1;
        // Every 4th batch: delete a small stripe of older rows so the image
        // carries tombstones (the contentless_delete lazy-delete path).
        if batch_index.is_multiple_of(4) {
            let lo = (batch_index - 1) * 3;
            conn.execute(&format!(
                "DELETE FROM t WHERE rowid IN ({}, {}, {});",
                lo + 1,
                lo + 2,
                lo + 3
            ))
            .await
            .expect("delete stripe");
        }
    }

    // Probe terms: first / middle / last unique token plus a shared word with
    // a long doclist. Record fsqlite's own live answer for later parity.
    let mut probes = Vec::new();
    for term in [tok(1), tok(rows / 2), tok(rows), "shared".to_owned()] {
        let count = franken_count(
            conn,
            &format!("SELECT count(*) FROM t WHERE t MATCH '{term}';"),
        )
        .await;
        probes.push((term, count));
    }
    // The last unique token must still be live (never deleted): the deleted
    // stripes only touch low rowids.
    assert_eq!(
        probes[2].1, 1,
        "probe precondition: the last unique token matches exactly its row"
    );
    probes
}

#[test]
fn optimize_finishes_stock_partial_merge_before_reusing_segments() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("paused.db");
        let stock = rusqlite::Connection::open(&db).unwrap();
        stock
            .execute_batch(
                "CREATE VIRTUAL TABLE d USING fts5(a,b,content='',contentless_delete=1);
                 INSERT INTO d(d,rank) VALUES('pgsz',256);
                 WITH RECURSIVE t(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM t WHERE i<100)
                 INSERT INTO d(rowid,a,b) SELECT i,'plain','body' FROM t;
                 INSERT INTO d(rowid,a,b) VALUES(7000,'zulu','second');
                 INSERT INTO d(d,rank) VALUES('merge',-1);",
            )
            .unwrap();
        let structure: Vec<u8> = stock
            .query_row("SELECT block FROM d_data WHERE id=10", [], |r| r.get(0))
            .unwrap();
        let record = fsqlite_ext_fts5::Fts5StructureRecord::decode(&structure).unwrap();
        assert_eq!(record.levels[0].merge_inputs, 2);
        assert_eq!(record.segment_count(), 3);
        let cases = [
            ("SELECT count(*) FROM d WHERE d MATCH 'plain'", 100),
            ("SELECT sum(rowid) FROM d WHERE d MATCH 'body'", 5050),
            ("SELECT rowid FROM d WHERE d MATCH 'zulu'", 7000),
        ];
        for (sql, expected) in cases {
            assert_eq!(stock_count(&stock, sql), expected);
        }
        drop(stock);
        let conn = Connection::open(db.to_str().unwrap()).await.unwrap();
        conn.execute("INSERT INTO d(d) VALUES('optimize')")
            .await
            .unwrap();
        conn.close().await.unwrap();
        let stock = rusqlite::Connection::open(&db).unwrap();
        assert_eq!(stock_count(&stock, "SELECT count(DISTINCT segid) FROM d_idx"), 1);
        for (sql, expected) in cases {
            assert_eq!(stock_count(&stock, sql), expected);
        }
        stock
            .execute_batch(
                "DELETE FROM d WHERE rowid=1;
                 INSERT INTO d(rowid,a,b) VALUES(8000,'more','body');
                 INSERT INTO d(d) VALUES('integrity-check');",
            )
            .unwrap();
        drop(stock);
        let conn = Connection::open(db.to_str().unwrap()).await.unwrap();
        assert_eq!(franken_count(&conn, cases[0].0).await, 99);
        assert_eq!(franken_count(&conn, cases[1].0).await, 13049);
        conn.close().await.unwrap();
    });
}

#[test]
fn external_maintenance_preserves_the_bound_index_without_rebuilding_source_text() {
    asupersync::test_utils::run_test(|| async {
        for (mode, command) in [
            (1, "INSERT INTO d(d) VALUES('optimize')"),
            (0, "INSERT INTO d(d,rank) VALUES('merge',-100)"),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let db = dir.path().join("external.db");
            let stock = rusqlite::Connection::open(&db).unwrap();
            stock
                .execute_batch(&format!(
                    "CREATE TABLE s(id INTEGER PRIMARY KEY,a,b);
                     INSERT INTO s VALUES(1,'very plain','body'),(2,'plain','zulu');
                     CREATE VIRTUAL TABLE d USING fts5(a,b,prefix='2 3',content='s',
                         content_rowid='id',columnsize={mode});
                     INSERT INTO d(rowid,a,b) SELECT * FROM s WHERE id=1;
                     INSERT INTO d(rowid,a,b) SELECT * FROM s WHERE id=2;
                     INSERT INTO d(d,rank) VALUES('integrity-check',1);
                     UPDATE s SET a='unindexed' WHERE id=1;"
                ))
                .unwrap();
            let segments = "SELECT count(DISTINCT segid) FROM d_idx";
            assert_eq!(stock_count(&stock, segments), 2);
            drop(stock);
            let conn = Connection::open(db.to_str().unwrap()).await.unwrap();
            conn.execute(command).await.expect(command);
            conn.close().await.unwrap();
            let stock = rusqlite::Connection::open(&db).unwrap();
            assert_eq!(stock_count(&stock, segments), 1);
            for (sql, expected) in [
                ("SELECT count(*) FROM d WHERE d MATCH 'plain'", 2),
                ("SELECT sum(rowid) FROM d WHERE d MATCH 'pla*'", 3),
                ("SELECT rowid FROM d WHERE d MATCH '\"very plain\"'", 1),
                ("SELECT rowid FROM d WHERE d MATCH 'zulu'", 2),
                ("SELECT count(*) FROM d WHERE d MATCH 'unindexed'", 0),
                ("SELECT id FROM s WHERE a='unindexed'", 1),
            ] {
                assert_eq!(stock_count(&stock, sql), expected, "{sql}");
            }
            let check = "INSERT INTO d(d,rank) VALUES('integrity-check',1)";
            assert!(stock.execute_batch(check).is_err());
            stock.execute_batch("UPDATE s SET a='very plain' WHERE id=1").unwrap();
            stock.execute_batch(check).unwrap();
        }
    });
}

#[test]
fn stock_update_keeps_replaced_positions_before_and_after_merge() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("updated.db");
        let path = db.to_str().unwrap();
        let stock = rusqlite::Connection::open(&db).unwrap();
        stock
            .execute_batch(
                "CREATE VIRTUAL TABLE d USING fts5(a,b,prefix='2 3');
                 INSERT INTO d(rowid,a,b) VALUES(1,'old','plain'),(2,'alpha','plain');
                 UPDATE d SET a='new', b='very plain' WHERE rowid=1;
                 INSERT INTO d(rowid,a,b) VALUES(3,'old','other');",
            )
            .unwrap();
        let segments = "SELECT count(DISTINCT segid) FROM d_idx";
        let cases = [
            ("SELECT count(*) FROM d WHERE d MATCH 'plain'", 2),
            ("SELECT count(*) FROM d WHERE d MATCH 'pla*'", 2),
            ("SELECT sum(rowid) FROM d WHERE d MATCH 'old'", 3),
            ("SELECT sum(rowid) FROM d WHERE d MATCH '\"very plain\"'", 1),
        ];
        assert_eq!(stock_count(&stock, segments), 3);
        for (sql, expected) in cases {
            assert_eq!(stock_count(&stock, sql), expected, "{sql}");
        }
        drop(stock);
        let conn = Connection::open(path).await.unwrap();
        for (sql, expected) in cases {
            assert_eq!(franken_count(&conn, sql).await, expected, "{sql}");
        }
        conn.execute("INSERT INTO d(rowid,a,b) VALUES(4,'new','other')")
            .await
            .unwrap();
        conn.close().await.unwrap();
        let stock = rusqlite::Connection::open(&db).unwrap();
        assert_eq!(stock_count(&stock, segments), 1);
        for (sql, expected) in cases {
            assert_eq!(stock_count(&stock, sql), expected, "{sql}");
        }
        let check: String = stock
            .query_row("PRAGMA integrity_check", [], |r| r.get(0))
            .unwrap();
        assert_eq!(check, "ok");
    });
}

#[test]
fn partial_merge_keeps_deletes_that_mask_older_segments() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("levels.db");
        let path = db.to_str().unwrap();
        let segments = "SELECT count(DISTINCT segid) FROM d_idx";
        // A large older level keeps stock from promoting it into the
        // group of small segments about to be merged.
        let stock = rusqlite::Connection::open(&db).unwrap();
        stock
            .execute_batch(
                "CREATE VIRTUAL TABLE d USING fts5(a,b,prefix='2 3');
                 INSERT INTO d(rowid,a,b) VALUES(1,'old','plain'),(2,'alpha','plain');
                 INSERT INTO d(rowid,a,b) VALUES(3,'three','other');
                 WITH RECURSIVE t(i) AS (VALUES(100) UNION ALL SELECT i+1 FROM t WHERE i<3000)
                 INSERT INTO d(rowid,a,b) SELECT i,'word'||i,'something' FROM t;",
            )
            .unwrap();
        assert_eq!(stock_count(&stock, segments), 3);
        drop(stock);
        let conn = Connection::open(path).await.unwrap();
        conn.execute("INSERT INTO d(rowid,a,b) VALUES(5,'five','other')")
            .await
            .unwrap();
        conn.close().await.unwrap();
        let stock = rusqlite::Connection::open(&db).unwrap();
        assert_eq!(stock_count(&stock, segments), 1);
        stock
            .execute_batch(
                "UPDATE d SET a='new',b='gone' WHERE rowid=1;
                 INSERT INTO d(rowid,a,b) VALUES(6,'six','other');
                 INSERT INTO d(rowid,a,b) VALUES(7,'seven','other');",
            )
            .unwrap();
        assert_eq!(stock_count(&stock, segments), 4);
        let cases = [
            ("SELECT count(*) FROM d WHERE d MATCH 'old'", 0),
            ("SELECT sum(rowid) FROM d WHERE d MATCH 'plain'", 2),
            ("SELECT sum(rowid) FROM d WHERE d MATCH 'pla*'", 2),
            ("SELECT sum(rowid) FROM d WHERE d MATCH 'gone'", 1),
        ];
        for (sql, expected) in cases {
            assert_eq!(stock_count(&stock, sql), expected, "{sql}");
        }
        drop(stock);
        let conn = Connection::open(path).await.unwrap();
        conn.execute("INSERT INTO d(rowid,a,b) VALUES(8,'eight','other')")
            .await
            .unwrap();
        conn.close().await.unwrap();
        let stock = rusqlite::Connection::open(&db).unwrap();
        assert_eq!(stock_count(&stock, segments), 2);
        for (sql, expected) in cases {
            assert_eq!(stock_count(&stock, sql), expected, "{sql}");
        }
        let check: String = stock
            .query_row("PRAGMA integrity_check", [], |r| r.get(0))
            .unwrap();
        assert_eq!(check, "ok");
    });
}

#[test]
fn frequent_terms_survive_automatic_merge_and_stock_reopen() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("frequent.db");
        let path = db.to_str().unwrap();
        let stock = rusqlite::Connection::open(&db).unwrap();
        stock
            .execute_batch("CREATE VIRTUAL TABLE d USING fts5(a,b,prefix='2 3')")
            .unwrap();
        for start in [1, 10_001, 20_001] {
            stock
                .execute(
                    "WITH RECURSIVE t(i) AS (
                       VALUES(?1) UNION ALL SELECT i+1 FROM t WHERE i < ?1+9999
                     ) INSERT INTO d(rowid,a,b)
                     SELECT i, CASE WHEN i%1000=0 THEN 'opal' ELSE 'plain' END,
                               CASE WHEN i%500=0 THEN 'opal' ELSE 'body' END FROM t",
                    [start],
                )
                .unwrap();
        }
        let segments = "SELECT count(DISTINCT segid) FROM d_idx";
        let exact = "SELECT count(*) FROM d WHERE d MATCH 'plain'";
        assert_eq!(stock_count(&stock, segments), 3, "one append before merge");
        assert_eq!(stock_count(&stock, exact), 29_970);
        drop(stock);

        let conn = Connection::open(path).await.unwrap();
        conn.execute("INSERT INTO d(rowid,a,b) VALUES(30001,'opal','second')")
            .await
            .unwrap();
        conn.close().await.unwrap();

        let stock = rusqlite::Connection::open(&db).unwrap();
        assert_eq!(stock_count(&stock, segments), 1, "merge actually ran");
        let expected: Vec<i64> = (1..=30_000).filter(|id| id % 1000 != 0).collect();
        for term in ["plain", "pla*", "pl*"] {
            let ids = stock
                .prepare("SELECT rowid FROM d WHERE d MATCH ?1 ORDER BY rowid")
                .unwrap()
                .query_map([term], |r| r.get::<_, i64>(0))
                .unwrap()
                .collect::<rusqlite::Result<Vec<_>>>()
                .unwrap();
            assert_eq!(ids.len(), expected.len(), "{term}");
            assert_eq!(ids.iter().sum::<i64>(), 449_550_000, "{term}");
            assert_eq!(ids, expected, "{term}");
        }
        for (term, count) in [("body", 29_940), ("opal", 61), ("second", 1), ("absent", 0)] {
            assert_eq!(
                stock_count(&stock, &format!("SELECT count(*) FROM d WHERE d MATCH '{term}'")),
                count,
                "{term}"
            );
        }
        let check: String = stock
            .query_row("PRAGMA integrity_check", [], |r| r.get(0))
            .unwrap();
        assert_eq!(check, "ok");
        drop(stock);
        let conn = Connection::open(path).await.unwrap();
        assert_eq!(franken_count(&conn, exact).await, 29_970);
        conn.close().await.unwrap();
    });
}

#[test]
fn gh404_fts5_multi_leaf_index_is_stock_verifiable_and_searchable() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("temp dir");
        let db_path = dir.path().join("gh404_fts5.db");
        let db_str = db_path.to_string_lossy().into_owned();

        let conn = Connection::open(&db_str).await.expect("open franken");
        let probes = build_corpus(&conn, 1_200, 50).await;
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE);")
            .await
            .expect("truncate checkpoint");
        conn.close().await.expect("close franken");

        let stock = rusqlite::Connection::open(&db_path).expect("stock open");

        // Precondition: the index actually spans multiple leaf pages — the
        // whole point of the corpus. If this fires, the corpus shrank below
        // the bug's visibility threshold and the keeper stopped covering it.
        let max_leaf_pgno = stock_count(
            &stock,
            &format!("SELECT max(id & {FTS5_DATA_PGNO_MASK}) FROM t_data WHERE id > 10"),
        );
        assert!(
            max_leaf_pgno >= 2,
            "corpus precondition: segment leaves must span multiple pages, got max pgno {max_leaf_pgno}"
        );

        // (1) Stock structural verification accepts the image. Before the
        // GH#404 fix this reported "malformed inverted index for FTS5 table
        // main.t".
        let integrity: String = stock
            .query_row("PRAGMA integrity_check;", [], |r| r.get(0))
            .expect("stock integrity_check");
        assert_eq!(integrity, "ok", "stock PRAGMA integrity_check");

        // (2) `%_idx` is populated stock-shaped: at least one row, encoded
        // pgno (the low bit is reserved for a separate doclist index).
        let idx_rows = stock_count(&stock, "SELECT count(*) FROM t_idx");
        assert!(idx_rows >= 1, "%_idx must carry seek rows, got {idx_rows}");
        let dlidx_flagged = stock_count(&stock, "SELECT count(*) FROM t_idx WHERE (pgno & 1) != 0");
        assert_eq!(dlidx_flagged, 0, "no %_idx row may claim a doclist-index");

        // (3) Stock MATCH parity on every probe — including tokens whose
        // postings live on leaf pages > 1. Before the fix stock silently
        // returned 0 for every term not on page 1.
        for (term, franken_matches) in &probes {
            let stock_matches = stock_count(
                &stock,
                &format!("SELECT count(*) FROM t WHERE t MATCH '{term}'"),
            );
            assert_eq!(
                stock_matches, *franken_matches,
                "stock/franken MATCH parity for probe term {term:?}"
            );
        }

        // (4) The fts5 auxiliary surface walks the index: an fts5vocab scan
        // enumerates a real vocabulary (previously: "database disk image is
        // malformed").
        stock
            .execute_batch("CREATE VIRTUAL TABLE temp.v USING fts5vocab(main, 't', 'row');")
            .expect("create fts5vocab");
        let vocab_terms = stock_count(&stock, "SELECT count(*) FROM temp.v");
        assert!(
            vocab_terms >= 1_000,
            "fts5vocab must enumerate the unique-token vocabulary, got {vocab_terms}"
        );
        drop(stock);

        // (5) Reopen parity: the `%_idx` rows written for stock must not
        // mislead fsqlite's own lazy reader (it seeks via the same rows).
        let reopened = Connection::open(&db_str).await.expect("reopen franken");
        for (term, franken_matches) in &probes {
            let count = franken_count(
                &reopened,
                &format!("SELECT count(*) FROM t WHERE t MATCH '{term}';"),
            )
            .await;
            assert_eq!(
                count, *franken_matches,
                "fsqlite reopen MATCH parity for probe term {term:?}"
            );
        }
        reopened.close().await.expect("close reopened");
    });
}

/// The GH#404 reporter's deterministic repro (cass#438's `fts_messages`
/// shape), verbatim generator: a ~100-word vocabulary drawn by xorshift64*,
/// transactions of 200 rows in 50-row multi-row `VALUES` batches, and a
/// 50-row `DELETE` slice every 5th transaction (contentless_delete
/// tombstones across segment merges). The reporter ran 40 transactions:
/// fsqlite answered `MATCH 'segment'` with 2,759 rows while stock reported
/// "fts5: corruption on page 47, segment 1", stock `MATCH` silently returned
/// 0 (no `%_idx` rows) and `fts5vocab` errored — reproduced 2026-09-01 with
/// the 0.3.13 engine pinned from crates.io. The keeper runs the first 10
/// transactions of the same stream (2,000 rows, 100 deleted; the 40-txn shape
/// takes minutes and proves nothing extra) and pins that prefix's exact
/// count, 702, measured with the same generator.
const REPORTER_VOCAB: &[&str] = &[
    "agent", "session", "search", "index", "message", "conversation", "token", "prompt",
    "response", "error", "warning", "build", "cargo", "rustc", "compile", "worker", "dispatch",
    "queue", "socket", "daemon", "restart", "reload", "memory", "swap", "disk", "cache",
    "segment", "page", "corruption", "integrity", "check", "validate", "parse", "read", "write",
    "commit", "rollback", "transaction", "checkpoint", "journal", "wal", "frame", "btree",
    "leaf", "interior", "overflow", "freelist", "vacuum", "analyze", "optimize", "merge",
    "tokenize", "porter", "stemming", "relational", "hopeful", "revival", "allowance",
    "inference", "probate", "cease", "controlling", "titles", "flying", "crying", "skies",
    "troubled", "trouble", "relating", "connection", "database", "schema", "virtual", "table",
    "shadow", "content", "docsize", "config", "rowid", "column", "unindexed", "created",
    "workspace", "source", "path", "timestamp", "monday", "tuesday", "wednesday", "thursday",
    "friday", "abstraction", "capability", "deterministic", "asynchronous", "runtime",
    "future", "executor", "polling", "latency", "throughput", "benchmark", "profile",
];
const REPORTER_TXNS: i64 = 10;
const REPORTER_ROWS_PER_TXN: i64 = 200;
const REPORTER_SEED: u64 = 0x9E37_79B9_7F4A_7C15;
/// fsqlite's answer for `MATCH 'segment'` over the first 10 transactions of
/// the reporter's stream (2,000 rows written, 100 deleted). Pinned exactly: a
/// tokenizer, merge, or tombstone drift that changes the visible posting set
/// changes this number (the reporter's full 40-transaction run gives 2,759).
const REPORTER_SEGMENT_MATCHES: i64 = 702;
const REPORTER_LIVE_ROWS: i64 = REPORTER_TXNS * REPORTER_ROWS_PER_TXN
    - (REPORTER_TXNS / 5) * (REPORTER_ROWS_PER_TXN / 4);

fn reporter_word(state: &mut u64) -> &'static str {
    let mut x = *state;
    x ^= x >> 12;
    x ^= x << 25;
    x ^= x >> 27;
    *state = x;
    let idx = usize::try_from(x.wrapping_mul(0x2545_F491_4F6C_DD1D) >> 33).expect("u64 >> 33 fits")
        % REPORTER_VOCAB.len();
    REPORTER_VOCAB[idx]
}

fn reporter_doc(state: &mut u64, n_words: usize, salt: u64) -> String {
    let mut s = String::new();
    for i in 0..n_words {
        if i > 0 {
            s.push(' ');
        }
        s.push_str(reporter_word(state));
        if i % 11 == 7 {
            s.push_str(&format!(" uniq{salt}x{i}"));
        }
    }
    s
}

#[test]
fn gh404_reporter_repro_corpus_is_stock_verifiable_with_exact_match_parity() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("temp dir");
        let db_path = dir.path().join("gh404_reporter.db");
        let db_str = db_path.to_string_lossy().into_owned();

        let conn = Connection::open(&db_str).await.expect("open franken");
        conn.execute(
            "CREATE VIRTUAL TABLE fts_messages USING fts5(\
             content, title, agent, workspace, source_path, created_at UNINDEXED, \
             content='', contentless_delete=1, tokenize='porter');",
        )
        .await
        .expect("create reporter fts5 table");

        let mut state = REPORTER_SEED;
        let mut rowid = 0_i64;
        for txn in 0..REPORTER_TXNS {
            conn.execute("BEGIN").await.expect("begin txn");
            let mut remaining = REPORTER_ROWS_PER_TXN;
            while remaining > 0 {
                let batch = remaining.min(50);
                let mut sql = String::from(
                    "INSERT INTO fts_messages(rowid, content, title, agent, workspace, \
                     source_path, created_at) VALUES ",
                );
                for i in 0..batch {
                    rowid += 1;
                    let content =
                        reporter_doc(&mut state, 40, u64::try_from(rowid).expect("rowid"));
                    let title = reporter_doc(&mut state, 6, u64::try_from(txn).expect("txn"));
                    if i > 0 {
                        sql.push(',');
                    }
                    sql.push_str(&format!(
                        "({rowid}, '{content}', '{title}', 'claude-code', 'ws{w}', \
                         '/data/projects/p{p}/session-{rowid}.jsonl', {ts})",
                        w = txn % 7,
                        p = rowid % 13,
                        ts = 1_756_600_000 + rowid,
                    ));
                }
                sql.push(';');
                conn.execute(&sql).await.expect("insert batch");
                remaining -= batch;
            }
            if txn % 5 == 4 {
                let lo = (txn - 4) * REPORTER_ROWS_PER_TXN + 1;
                let hi = lo + REPORTER_ROWS_PER_TXN / 4;
                conn.execute(&format!(
                    "DELETE FROM fts_messages WHERE rowid >= {lo} AND rowid < {hi};"
                ))
                .await
                .expect("delete slice");
            }
            conn.execute("COMMIT").await.expect("commit txn");
        }

        // fsqlite's own answers while the writer is still open.
        let live = franken_count(
            &conn,
            "SELECT count(*) FROM fts_messages WHERE fts_messages MATCH 'segment';",
        )
        .await;
        assert_eq!(
            live, REPORTER_SEGMENT_MATCHES,
            "fsqlite MATCH 'segment' on the reporter corpus"
        );
        let uniq_probe = format!("uniq{}x7", REPORTER_TXNS * REPORTER_ROWS_PER_TXN);
        let live_uniq = franken_count(
            &conn,
            &format!("SELECT count(*) FROM fts_messages WHERE fts_messages MATCH '{uniq_probe}';"),
        )
        .await;
        assert_eq!(live_uniq, 1, "the last row's unique term is live in fsqlite");
        conn.execute("INSERT INTO fts_messages(fts_messages) VALUES('integrity-check');")
            .await
            .expect("fsqlite fts5 integrity-check");
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE);")
            .await
            .expect("truncate checkpoint");
        conn.close().await.expect("close franken");

        let stock = rusqlite::Connection::open(&db_path).expect("stock open");
        let integrity: String = stock
            .query_row("PRAGMA integrity_check;", [], |r| r.get(0))
            .expect("stock integrity_check");
        assert_eq!(integrity, "ok", "stock PRAGMA integrity_check on the reporter corpus");
        assert_eq!(
            stock_count(&stock, "SELECT count(*) FROM fts_messages_docsize"),
            REPORTER_LIVE_ROWS,
            "docsize rows = written - deleted"
        );
        assert_eq!(
            stock_count(
                &stock,
                "SELECT count(*) FROM fts_messages WHERE fts_messages MATCH 'segment'"
            ),
            REPORTER_SEGMENT_MATCHES,
            "stock MATCH 'segment' parity (was silently 0 before the fix)"
        );
        assert_eq!(
            stock_count(
                &stock,
                &format!(
                    "SELECT count(*) FROM fts_messages WHERE fts_messages MATCH '{uniq_probe}'"
                )
            ),
            1,
            "stock finds the last row's unique term"
        );
        stock
            .execute_batch("INSERT INTO fts_messages(fts_messages) VALUES('integrity-check');")
            .expect("stock fts5 integrity-check command");
        stock
            .execute_batch(
                "CREATE VIRTUAL TABLE temp.v USING fts5vocab(main, 'fts_messages', 'row');",
            )
            .expect("create fts5vocab");
        let vocab_terms = stock_count(&stock, "SELECT count(*) FROM temp.v");
        assert!(
            vocab_terms > REPORTER_VOCAB.len() as i64,
            "fts5vocab enumerates the vocabulary plus uniq terms, got {vocab_terms}"
        );
        drop(stock);

        let reopened = Connection::open(&db_str).await.expect("reopen franken");
        let again = franken_count(
            &reopened,
            "SELECT count(*) FROM fts_messages WHERE fts_messages MATCH 'segment';",
        )
        .await;
        assert_eq!(again, REPORTER_SEGMENT_MATCHES, "fsqlite reopen MATCH parity");
        reopened.close().await.expect("close reopened");
    });
}

/// bd-aks56: `'optimize'` is the in-place migration for a pre-GH#404
/// fsqlite-written index. The seek-less half of that shape is reproduced
/// exactly — a multi-leaf segment with every `%_idx` row removed — and stock
/// must show the GH#404 symptom on it (silent 0 for a term past page 1) while
/// fsqlite, whose reader never consults `%_idx`, still answers. After
/// `'optimize'` the index is one freshly written, seekable segment that stock
/// verifies and searches with full parity.
#[test]
fn gh404_optimize_rewrites_a_seekless_legacy_index_into_stock_shape() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("temp dir");
        let db_path = dir.path().join("gh404_optimize_legacy.db");
        let db_str = db_path.to_string_lossy().into_owned();

        let conn = Connection::open(&db_str).await.expect("open franken");
        let probes = build_corpus(&conn, 1_200, 50).await;
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE);")
            .await
            .expect("truncate checkpoint");
        conn.close().await.expect("close franken");

        // Reproduce the legacy shape: strip every seek row.
        {
            let stock = rusqlite::Connection::open(&db_path).expect("stock open");
            let max_leaf_pgno = stock_count(
                &stock,
                &format!("SELECT max(id & {FTS5_DATA_PGNO_MASK}) FROM t_data WHERE id > 10"),
            );
            assert!(
                max_leaf_pgno >= 2,
                "corpus precondition: segment leaves must span multiple pages, got {max_leaf_pgno}"
            );
            stock
                .execute_batch("DELETE FROM t_idx;")
                .expect("strip %_idx rows");
            assert_eq!(stock_count(&stock, "SELECT count(*) FROM t_idx"), 0);
            // The GH#404 symptom: without seek rows stock never leaves page 1,
            // so the last unique token (on the last leaf page) is invisible.
            let (last_term, last_count) = &probes[2];
            assert_eq!(*last_count, 1, "probe precondition: the last token is live");
            assert_eq!(
                stock_count(
                    &stock,
                    &format!("SELECT count(*) FROM t WHERE t MATCH '{last_term}'")
                ),
                0,
                "legacy precondition: stock silently misses a term past page 1 without %_idx"
            );
        }

        // fsqlite still answers the legacy shape, then rewrites it in place.
        let conn = Connection::open(&db_str).await.expect("reopen franken");
        for (term, franken_matches) in &probes {
            let count = franken_count(
                &conn,
                &format!("SELECT count(*) FROM t WHERE t MATCH '{term}';"),
            )
            .await;
            assert_eq!(count, *franken_matches, "fsqlite reads the seek-less index: {term:?}");
        }
        conn.execute("INSERT INTO t(t) VALUES('optimize');")
            .await
            .expect("optimize");
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE);")
            .await
            .expect("truncate checkpoint after optimize");
        conn.close().await.expect("close franken after optimize");

        let stock = rusqlite::Connection::open(&db_path).expect("stock open post-optimize");
        assert!(
            stock_count(&stock, "SELECT count(*) FROM t_idx") >= 1,
            "optimize wrote %_idx seek rows"
        );
        let integrity: String = stock
            .query_row("PRAGMA integrity_check;", [], |r| r.get(0))
            .expect("stock integrity_check");
        assert_eq!(integrity, "ok", "stock verifies the optimized image");
        for (term, franken_matches) in &probes {
            assert_eq!(
                stock_count(
                    &stock,
                    &format!("SELECT count(*) FROM t WHERE t MATCH '{term}'")
                ),
                *franken_matches,
                "stock/franken MATCH parity after optimize: {term:?}"
            );
        }
        drop(stock);

        let reopened = Connection::open(&db_str).await.expect("reopen franken");
        for (term, franken_matches) in &probes {
            let count = franken_count(
                &reopened,
                &format!("SELECT count(*) FROM t WHERE t MATCH '{term}';"),
            )
            .await;
            assert_eq!(count, *franken_matches, "fsqlite reopen parity after optimize: {term:?}");
        }
        reopened.close().await.expect("close reopened");
    });
}

/// 'delete-all' must clear `%_idx` along with the segments: the next insert
/// restarts segids at 1, so a stale pre-delete-all `%_idx` row for segid 1
/// would alias the new segment's seek space (wrong pages for both engines).
#[test]
fn gh404_fts5_delete_all_clears_idx_and_rebuild_stays_stock_searchable() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("temp dir");
        let db_path = dir.path().join("gh404_fts5_delete_all.db");
        let db_str = db_path.to_string_lossy().into_owned();

        let conn = Connection::open(&db_str).await.expect("open franken");
        let _ = build_corpus(&conn, 600, 50).await;

        conn.execute("INSERT INTO t(t) VALUES('delete-all');")
            .await
            .expect("delete-all");
        let empty = franken_count(&conn, "SELECT count(*) FROM t WHERE t MATCH 'shared';").await;
        assert_eq!(empty, 0, "delete-all empties the index");
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE);")
            .await
            .expect("truncate checkpoint after delete-all");
        conn.close().await.expect("close franken after delete-all");

        // Direct proof that delete-all cleared the seek shadow: any surviving
        // row would belong to a dropped segid and alias the restarted segid
        // space of the next insert generation.
        {
            let stock = rusqlite::Connection::open(&db_path).expect("stock open post-delete-all");
            let idx_left = stock_count(&stock, "SELECT count(*) FROM t_idx");
            assert_eq!(idx_left, 0, "delete-all must clear every %_idx row");
            let integrity: String = stock
                .query_row("PRAGMA integrity_check;", [], |r| r.get(0))
                .expect("stock integrity_check post-delete-all");
            assert_eq!(integrity, "ok", "stock integrity_check after delete-all");
        }

        // Rebuild a small corpus after the reset (fresh segids from 1).
        let conn = Connection::open(&db_str).await.expect("reopen franken");
        conn.execute("BEGIN").await.expect("begin rebuild");
        for rowid in 1..=8_usize {
            conn.execute(&format!(
                "INSERT INTO t(rowid, content, title, created_at) \
                 VALUES ({rowid}, 'fresh {unique}', 'title', '2026-09-01');",
                unique = tok(rowid),
            ))
            .await
            .expect("rebuild insert");
        }
        conn.execute("COMMIT").await.expect("commit rebuild");
        let fresh = franken_count(&conn, "SELECT count(*) FROM t WHERE t MATCH 'fresh';").await;
        assert_eq!(fresh, 8, "rebuilt corpus is searchable live");
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE);")
            .await
            .expect("truncate checkpoint");
        conn.close().await.expect("close franken");

        let stock = rusqlite::Connection::open(&db_path).expect("stock open");
        let integrity: String = stock
            .query_row("PRAGMA integrity_check;", [], |r| r.get(0))
            .expect("stock integrity_check");
        assert_eq!(
            integrity, "ok",
            "stock integrity_check after delete-all + rebuild"
        );
        let matched = stock_count(&stock, "SELECT count(*) FROM t WHERE t MATCH 'fresh'");
        assert_eq!(matched, 8, "stock searches the rebuilt corpus");
    });
}
