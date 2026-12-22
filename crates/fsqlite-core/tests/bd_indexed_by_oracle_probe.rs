#![recursion_limit = "512"]

//! INDEXED BY / NOT INDEXED leaf-hunt (pane af49, 2026-08-21): frank vs rusqlite
//! over the index-hint syntax in SELECT / UPDATE / DELETE — a forced index,
//! NOT INDEXED (full scan), a non-existent index (error on both), and an index
//! the WHERE cannot use (error on both). Results / final state compared; a
//! parse-or-exec rejection of the hint by frank would surface as a divergence.
//! Pass = coverage keeper; a mismatch is a leaf divergence.

use fsqlite_core::connection::Connection;
use fsqlite_types::value::SqliteValue;

fn tag_f(v: &SqliteValue) -> String {
    match v {
        SqliteValue::Null => "NULL".to_owned(),
        SqliteValue::Integer(n) => format!("int:{n}"),
        SqliteValue::Float(f) => format!("real:{f}"),
        SqliteValue::Text(s) => format!("text:{s}"),
        SqliteValue::Blob(b) => format!("blob:{b:?}"),
    }
}
fn tag_r(v: &rusqlite::types::Value) -> String {
    match v {
        rusqlite::types::Value::Null => "NULL".to_owned(),
        rusqlite::types::Value::Integer(n) => format!("int:{n}"),
        rusqlite::types::Value::Real(f) => format!("real:{f}"),
        rusqlite::types::Value::Text(s) => format!("text:{s}"),
        rusqlite::types::Value::Blob(b) => format!("blob:{b:?}"),
    }
}

async fn fq(conn: &Connection, sql: &str) -> Vec<Vec<String>> {
    match conn.query(sql).await {
        Ok(rows) => rows
            .iter()
            .map(|r| r.values().iter().map(tag_f).collect())
            .collect(),
        Err(_) => vec![vec!["ERR".to_owned()]],
    }
}
fn rq(conn: &rusqlite::Connection, sql: &str) -> Vec<Vec<String>> {
    let Ok(mut st) = conn.prepare(sql) else {
        return vec![vec!["ERR".to_owned()]];
    };
    let n = st.column_count();
    match st.query_map([], |row| {
        Ok((0..n)
            .map(|i| tag_r(&row.get_unwrap::<_, rusqlite::types::Value>(i)))
            .collect::<Vec<_>>())
    }) {
        Ok(rows) => rows
            .collect::<Result<Vec<_>, _>>()
            .unwrap_or_else(|_| vec![vec!["ERR".to_owned()]]),
        Err(_) => vec![vec!["ERR".to_owned()]],
    }
}
async fn ex(f: &Connection, r: &rusqlite::Connection, sql: &str) {
    let _ = f.execute(sql).await;
    let _ = r.execute(sql, []);
}

#[test]
fn correlated_index_hints_are_checked_before_reading_outer_rows() {
    const SETUP: &str = "
        CREATE TABLE p(id INTEGER PRIMARY KEY, k INTEGER);
        CREATE INDEX pk ON p(k);
        CREATE INDEX pos ON p(k) WHERE k>0;
        CREATE TABLE c(fk INTEGER);
        CREATE INDEX cf ON c(fk);
        INSERT INTO p VALUES(1,0),(2,1);";
    asupersync::test_utils::run_test(|| async {
        let frank = Connection::open(":memory:").await.unwrap();
        let stock = rusqlite::Connection::open_in_memory().unwrap();
        frank.execute_batch(SETUP).await.unwrap();
        stock.execute_batch(SETUP).unwrap();
        for change in [
            "",
            "INSERT INTO c VALUES(1),(2),(3),(NULL)",
            "DROP INDEX cf",
        ] {
            if !change.is_empty() {
                frank.execute(change).await.unwrap();
                stock.execute(change, []).unwrap();
            }
            for (sql, reason) in [
                (
                    "SELECT count(*) FROM c WHERE EXISTS(SELECT 1 FROM p INDEXED BY bad
                     WHERE p.id=c.fk AND p.id<77)",
                    "no such index: bad",
                ),
                (
                    "SELECT 1 FROM c WHERE EXISTS(SELECT 1 FROM p INDEXED BY cf WHERE p.id=c.fk)",
                    "no such index: cf",
                ),
                (
                    "SELECT EXISTS(SELECT 1 FROM p INDEXED BY bad WHERE p.id=c.fk) FROM c",
                    "no such index: bad",
                ),
                (
                    "SELECT 1 FROM c WHERE EXISTS(SELECT 1 FROM p INDEXED BY pos WHERE p.id=c.fk)",
                    "no query solution",
                ),
                (
                    "SELECT 1 FROM c WHERE EXISTS(SELECT 1 FROM p INDEXED BY bad WHERE p.id=c.fk)
                     LIMIT 0",
                    "no such index: bad",
                ),
                (
                    "SELECT (SELECT k FROM p INDEXED BY bad WHERE p.id=c.fk) FROM c",
                    "no such index: bad",
                ),
                (
                    "SELECT 1 FROM c WHERE fk IN (SELECT k FROM p INDEXED BY bad WHERE id=c.fk)",
                    "no such index: bad",
                ),
                (
                    "SELECT 1 FROM c WHERE EXISTS(SELECT 1 FROM p WHERE id=c.fk UNION ALL
                     SELECT 1 FROM p INDEXED BY bad WHERE id=c.fk)",
                    "no such index: bad",
                ),
            ] {
                assert!(
                    stock
                        .prepare(sql)
                        .unwrap_err()
                        .to_string()
                        .contains(reason),
                    "{sql}"
                );
                let error = frank
                    .prepare(sql)
                    .await
                    .err()
                    .unwrap_or_else(|| panic!("prepared {sql} after {change:?}"));
                assert_eq!(error.to_string(), reason, "{sql} after {change:?}");
                assert_eq!(
                    frank.query(sql).await.unwrap_err().to_string(),
                    reason,
                    "{sql}"
                );
            }
            for sql in [
                "SELECT count(*) FROM c WHERE EXISTS(SELECT 1 FROM p INDEXED BY pk
                 WHERE p.id=c.fk AND p.id<77)",
                "SELECT count(*) FROM c WHERE EXISTS(SELECT 1 FROM p INDEXED BY pos
                 WHERE p.id=c.fk AND p.k>0)",
                "SELECT count(*) FROM c WHERE 0 AND EXISTS(SELECT 1 FROM p INDEXED BY bad
                 WHERE p.id=c.fk)",
                "WITH unused AS (SELECT 1 FROM p INDEXED BY bad) SELECT count(*) FROM c",
            ] {
                let expected = rq(&stock, sql);
                assert_ne!(expected, vec![vec!["ERR".to_owned()]], "{sql}");
                assert_eq!(fq(&frank, sql).await, expected, "{sql} after {change:?}");
            }
        }
    });
}

/// Hints in every nested place a statement can hold one are refused, or
/// accepted, when it is prepared, with stock's message.
#[test]
fn nested_index_hints_prepare_as_stock_does() {
    const SETUP: &str = "
        CREATE TABLE p(id INTEGER PRIMARY KEY, k INTEGER);
        CREATE INDEX pk ON p(k);
        CREATE INDEX pos ON p(k) WHERE k>0;
        CREATE INDEX pair ON p(k) WHERE (k, id) > (0, 0);
        CREATE TABLE c(fk INTEGER);
        CREATE VIEW vp AS SELECT * FROM p;
        INSERT INTO p VALUES(1,0),(2,1);";
    asupersync::test_utils::run_test(|| async {
        let frank = Connection::open(":memory:").await.unwrap();
        let stock = rusqlite::Connection::open_in_memory().unwrap();
        frank.execute_batch(SETUP).await.unwrap();
        stock.execute_batch(SETUP).unwrap();
        let mut mismatches = Vec::new();
        let mut refused = 0;
        let mut accepted = 0;
        for sql in [
            // A CTE hides a table, or names nothing else.
            "WITH p AS (SELECT 1 AS k) SELECT * FROM p INDEXED BY pk",
            "WITH q AS (SELECT 1 AS k) SELECT * FROM q INDEXED BY bad",
            "WITH p AS (SELECT 1 AS k) SELECT 1 FROM c
             WHERE EXISTS (SELECT 1 FROM p INDEXED BY pk WHERE k = fk)",
            "WITH p AS (SELECT 1 AS k) DELETE FROM c
             WHERE EXISTS (SELECT 1 FROM p INDEXED BY pk WHERE k = fk)",
            "WITH p AS (SELECT 1 AS k) SELECT * FROM main.p INDEXED BY pk",
            "WITH u AS (SELECT 1 FROM p INDEXED BY bad) SELECT count(*) FROM u",
            "WITH u AS (SELECT 1 FROM p INDEXED BY bad) SELECT count(*) FROM c",
            // A view.
            "SELECT * FROM vp INDEXED BY pk",
            "SELECT 1 FROM c WHERE EXISTS (SELECT 1 FROM vp INDEXED BY pk WHERE k = fk)",
            // Each arm of a compound.
            "SELECT 1 FROM p UNION ALL SELECT 1 FROM p INDEXED BY bad",
            "SELECT 1 FROM p UNION ALL SELECT 1 FROM p INDEXED BY pos WHERE k = 5",
            "SELECT 1 FROM p UNION ALL SELECT 1 FROM p INDEXED BY pos WHERE k > 0",
            "INSERT INTO c SELECT 1 FROM p UNION ALL SELECT 1 FROM p INDEXED BY bad",
            // A write's subqueries.
            "DELETE FROM c WHERE EXISTS (SELECT 1 FROM p INDEXED BY bad WHERE id = fk)",
            "UPDATE c SET fk = (SELECT k FROM p INDEXED BY bad WHERE id = fk)",
            "UPDATE c SET fk = 1 WHERE fk IN (SELECT k FROM p INDEXED BY pos WHERE id = fk)",
            "INSERT INTO c VALUES ((SELECT k FROM p INDEXED BY bad))",
            "DELETE FROM c RETURNING (SELECT k FROM p INDEXED BY bad WHERE id = fk)",
            // A partial index on a row-value comparison, as written.
            "DELETE FROM c WHERE EXISTS (SELECT 1 FROM p INDEXED BY pair WHERE (k, id) > (0, 0))",
            "SELECT 1 FROM c WHERE EXISTS
             (SELECT 1 FROM p INDEXED BY pair WHERE (k, id) > (0, 0) AND id = fk)",
            "DELETE FROM c WHERE EXISTS (SELECT 1 FROM p INDEXED BY pair WHERE k > 0)",
            "SELECT 1 FROM c WHERE EXISTS
             (SELECT 1 FROM p JOIN c AS c2 INDEXED BY pk ON c2.fk = p.id)",
            "DELETE FROM c WHERE 0 AND EXISTS (SELECT 1 FROM p INDEXED BY bad WHERE id = fk)",
            "DELETE FROM c WHERE EXISTS (SELECT 1 FROM p NOT INDEXED WHERE id = fk)",
        ] {
            let expected = match stock.prepare(sql) {
                Ok(_) => {
                    accepted += 1;
                    Ok(())
                }
                Err(
                    rusqlite::Error::SqlInputError { msg, .. }
                    | rusqlite::Error::SqliteFailure(_, Some(msg)),
                ) => {
                    refused += 1;
                    Err(msg)
                }
                Err(error) => panic!("{sql}: {error}"),
            };
            let actual = frank
                .prepare(sql)
                .await
                .map(|_| ())
                .map_err(|error| error.to_string());
            if actual != expected {
                mismatches.push(format!("{sql}\n  fsqlite {actual:?}\n  stock   {expected:?}"));
            }
        }
        assert!(refused >= 12 && accepted >= 5, "{refused} / {accepted}");
        assert!(mismatches.is_empty(), "{}", mismatches.join("\n"));
    });
}

/// bd-cfdm9. The named index must drive the read, not just receive index
/// maintenance writes. Include both a covering scan and DML with a residual.
#[test]
fn indexed_by_respects_explicit_main_behind_temp() {
    const DDL: &str = "
        CREATE TABLE n(s TEXT);
        CREATE INDEX n_s ON n(s COLLATE NOCASE);
        INSERT INTO n VALUES('a'),('Z'),('B');
        CREATE TABLE dd(k);
        CREATE INDEX dd_k ON dd(k DESC);
        INSERT INTO dd VALUES(1),(4),(2);
        CREATE TABLE re(x INTEGER, v);
        CREATE INDEX re_x ON re(x);
        CREATE INDEX re_partial ON re(v) WHERE x >= 2;
        INSERT INTO re VALUES(1,10),(2,20),(3,30);
        CREATE TEMP TABLE n(z);
        CREATE TEMP TABLE dd(z);
        CREATE TEMP TABLE re(z);
        INSERT INTO temp.re VALUES(99);
        CREATE INDEX temp.temp_only ON re(z);";
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("shadow.db");
        for path in [":memory:", file.to_str().unwrap()] {
            let frank = Connection::open(path).await.unwrap();
            let stock = rusqlite::Connection::open_in_memory().unwrap();
            frank.execute_batch(DDL).await.unwrap();
            stock.execute_batch(DDL).unwrap();
            for (sql, index) in [
                ("SELECT s FROM main.n INDEXED BY n_s ORDER BY s COLLATE NOCASE", "n_s"),
                ("SELECT s AS a FROM main.n INDEXED BY n_s ORDER BY a COLLATE NOCASE DESC", "n_s"),
                ("SELECT k FROM main.dd INDEXED BY dd_k ORDER BY k DESC", "dd_k"),
                ("SELECT x FROM main.re INDEXED BY re_x WHERE x >= 2", "re_x"),
                ("SELECT x FROM main.re INDEXED BY re_x WHERE x >= 2 ORDER BY x", "re_x"),
                ("UPDATE main.re INDEXED BY re_x SET v=v+5 WHERE x>=2 AND v=20", "re_x"),
                ("UPDATE main.re INDEXED BY re_x SET v=v+1 WHERE rowid=1", "re_x"),
                ("DELETE FROM main.re INDEXED BY re_x WHERE x=3", "re_x"),
            ] {
                let plan = format!("EXPLAIN QUERY PLAN {sql}");
                let reference = rq(&stock, &plan);
                assert!(
                    reference.iter().any(|r| r.get(3).is_some_and(|s| s.contains(index))),
                    "stock {plan} {reference:?}"
                );
                let actual = frank.query(&plan).await.unwrap();
                assert!(
                    actual.iter().any(|r| tag_f(&r.values()[3]).contains(index)),
                    "{plan} {actual:?}"
                );
                let ops = frank.query(&format!("EXPLAIN {sql}")).await.unwrap();
                let reader = ops.iter().find(|row| {
                    row.values()[1] == SqliteValue::from("OpenRead")
                        && row.values()[5] == SqliteValue::from(index)
                }).unwrap_or_else(|| panic!("no index reader for {sql}"));
                assert!(ops.iter().any(|row| {
                    row.values()[2] == reader.values()[2]
                        && matches!(&row.values()[1], SqliteValue::Text(op)
                            if matches!(op.as_ref(), "SeekGE" | "Rewind" | "Last"))
                }), "no index traversal for {sql}");
                if sql.starts_with("SELECT") {
                    let expected = rq(&stock, sql);
                    assert!(expected.len() >= 2);
                    assert_eq!(fq(&frank, sql).await, expected, "{sql}");
                    let stmt = frank.prepare(sql).await.unwrap();
                    let rows = stmt.query().await.unwrap();
                    let prepared: Vec<Vec<_>> = rows
                        .iter()
                        .map(|row| row.values().iter().map(tag_f).collect())
                        .collect();
                    assert_eq!(prepared, expected, "prepared {sql}");
                } else {
                    assert_eq!(stock.execute(sql, []).unwrap(), 1);
                    assert_eq!(frank.execute(sql).await.unwrap(), 1, "{sql}");
                }
            }
            // Both remaining keys move beyond the original end of the index.
            // An in-place scan could encounter either row twice.
            let sql = "UPDATE main.re INDEXED BY re_x SET x=x+? WHERE x>=?";
            assert_eq!(stock.execute(sql, [10, 1]).unwrap(), 2);
            let moved = frank.prepare(sql).await.unwrap()
                .execute_with_params(&[SqliteValue::Integer(10), SqliteValue::Integer(1)])
                .await.unwrap();
            assert_eq!(moved, 2);
            let temp_update = "UPDATE temp.re INDEXED BY temp_only SET z=z+1 WHERE z=99";
            assert_eq!(stock.execute(temp_update, []).unwrap(), 1);
            assert_eq!(frank.execute(temp_update).await.unwrap(), 1);
            for sql in [
                "SELECT s COLLATE NOCASE AS a FROM main.n ORDER BY a COLLATE BINARY",
                "SELECT * FROM main.re ORDER BY x",
                "SELECT z FROM temp.re INDEXED BY temp_only",
                "PRAGMA integrity_check",
            ] {
                let expected = rq(&stock, sql);
                assert_ne!(expected, vec![vec!["ERR"]]);
                assert_eq!(fq(&frank, sql).await, expected, "{sql}");
            }
            for (sql, message) in [
                ("SELECT * FROM n INDEXED BY n_s", "no such index: n_s"),
                ("SELECT * FROM main.re INDEXED BY temp_only", "no such index: temp_only"),
                ("UPDATE re INDEXED BY re_x SET z=1", "no such index: re_x"),
                ("DELETE FROM temp.re INDEXED BY re_x WHERE z=100", "no such index: re_x"),
                ("UPDATE main.re INDEXED BY re_partial SET v=0 WHERE x=1", "no query solution"),
            ] {
                assert!(stock.prepare(sql).unwrap_err().to_string().contains(message));
                assert_eq!(frank.query(sql).await.unwrap_err().to_string(), message, "{sql}");
            }
            let temp_delete = "DELETE FROM re INDEXED BY temp_only WHERE z=100";
            assert_eq!(stock.execute(temp_delete, []).unwrap(), 1);
            assert_eq!(frank.execute(temp_delete).await.unwrap(), 1);
            // A shadowed MAIN table cannot use the Clear shortcut. Its
            // partial index may omit rows that must still be deleted.
            let purge = "DELETE FROM main.re INDEXED BY re_partial";
            let extra = "INSERT INTO main.re VALUES(0, 41)";
            stock.execute(extra, []).unwrap();
            frank.execute(extra).await.unwrap();
            assert_eq!(stock.execute(purge, []).unwrap(), 3);
            assert_eq!(frank.prepare(purge).await.unwrap().execute().await.unwrap(), 3);
            assert_eq!(fq(&frank, "SELECT count(*) FROM main.re").await, vec![vec!["int:0"]]);
            frank.close().await.unwrap();
        }
    });
}

#[test]
fn indexed_by_matches_rusqlite_oracle() {
    asupersync::test_utils::run_test(|| async {
        let f = Connection::open(":memory:").await.unwrap();
        let r = rusqlite::Connection::open_in_memory().unwrap();
        for s in [
            "CREATE TABLE t(id INTEGER PRIMARY KEY, k INTEGER, v TEXT)",
            "CREATE INDEX ik ON t(k)",
            "INSERT INTO t VALUES (1,10,'a'),(2,20,'b'),(3,20,'c'),(4,30,'d'),(5,10,'e')",
        ] {
            ex(&f, &r, s).await;
        }
        let mut diffs = Vec::new();
        let check =
            |label: &str, fr: Vec<Vec<String>>, rr: Vec<Vec<String>>, d: &mut Vec<String>| {
                if fr != rr {
                    d.push(format!(
                        "  [{label}]\n     frank= {fr:?}\n     stock= {rr:?}"
                    ));
                }
            };

        // forced index — same results as without the hint
        check(
            "indexed by",
            fq(
                &f,
                "SELECT id,v FROM t INDEXED BY ik WHERE k=20 ORDER BY id",
            )
            .await,
            rq(
                &r,
                "SELECT id,v FROM t INDEXED BY ik WHERE k=20 ORDER BY id",
            ),
            &mut diffs,
        );
        // NOT INDEXED — full scan, same results
        check(
            "not indexed",
            fq(&f, "SELECT id,v FROM t NOT INDEXED WHERE k=10 ORDER BY id").await,
            rq(&r, "SELECT id,v FROM t NOT INDEXED WHERE k=10 ORDER BY id"),
            &mut diffs,
        );
        // hint with a join
        check("indexed by in join", fq(&f, "SELECT a.id,b.id FROM t a INDEXED BY ik JOIN t b ON a.k=b.k WHERE a.id<b.id ORDER BY a.id,b.id").await,
              rq(&r, "SELECT a.id,b.id FROM t a INDEXED BY ik JOIN t b ON a.k=b.k WHERE a.id<b.id ORDER BY a.id,b.id"), &mut diffs);
        // non-existent index -> error on both
        check(
            "no such index",
            fq(&f, "SELECT id FROM t INDEXED BY nope WHERE k=10").await,
            rq(&r, "SELECT id FROM t INDEXED BY nope WHERE k=10"),
            &mut diffs,
        );
        // an index the WHERE cannot use -> error on both (INDEXED BY forces it)
        check(
            "index not usable",
            fq(&f, "SELECT id FROM t INDEXED BY ik WHERE v='a'").await,
            rq(&r, "SELECT id FROM t INDEXED BY ik WHERE v='a'"),
            &mut diffs,
        );

        // DELETE / UPDATE with INDEXED BY
        ex(&f, &r, "UPDATE t INDEXED BY ik SET v='X' WHERE k=30").await;
        check(
            "update indexed by",
            fq(&f, "SELECT id,v FROM t WHERE k=30 ORDER BY id").await,
            rq(&r, "SELECT id,v FROM t WHERE k=30 ORDER BY id"),
            &mut diffs,
        );
        ex(&f, &r, "DELETE FROM t NOT INDEXED WHERE k=10").await;
        check(
            "delete not indexed",
            fq(&f, "SELECT count(*) FROM t").await,
            rq(&r, "SELECT count(*) FROM t"),
            &mut diffs,
        );

        assert!(
            diffs.is_empty(),
            "{} INDEXED BY divergence(s) vs rusqlite:\n{}",
            diffs.len(),
            diffs.join("\n")
        );
        f.close().await.expect("close FrankenSQLite oracle");
    });
}

#[test]
fn gh381_composite_equality_prefix_serves_order_by_without_sorter() {
    asupersync::test_utils::run_test(|| async {
        let f = Connection::open(":memory:").await.unwrap();
        let r = rusqlite::Connection::open_in_memory().unwrap();
        for sql in [
            "CREATE TABLE quotes(quote_id INTEGER PRIMARY KEY, symbol TEXT NOT NULL, observed_at TEXT NOT NULL, payload TEXT)",
            "CREATE INDEX idx_quotes_symbol ON quotes(symbol ASC, observed_at DESC)",
            "CREATE INDEX idx_quotes_observed_at ON quotes(observed_at)",
            "INSERT INTO quotes VALUES (1,'ABC','2026-01-01','a'),(2,'ABC','2026-01-03','b'),(3,'ABC','2026-01-02','c'),(4,'XYZ','2026-01-04','d')",
        ] {
            ex(&f, &r, sql).await;
        }

        for query in [
            "SELECT quote_id FROM quotes WHERE symbol='ABC' ORDER BY observed_at DESC LIMIT 2",
            "SELECT quote_id FROM quotes WHERE symbol='ABC' ORDER BY observed_at ASC LIMIT 2",
            "SELECT quote_id FROM quotes INDEXED BY idx_quotes_symbol WHERE symbol='ABC' ORDER BY observed_at DESC LIMIT 2",
        ] {
            assert_eq!(fq(&f, query).await, rq(&r, query), "row divergence for {query}");

            let details = fq(&f, &format!("EXPLAIN QUERY PLAN {query}")).await;
            let flattened = details
                .iter()
                .flatten()
                .cloned()
                .collect::<Vec<_>>()
                .join("\n");
            let has_composite_search = details.iter().flatten().any(|field| {
                field.contains("SEARCH") && field.contains("idx_quotes_symbol")
            });
            assert!(
                has_composite_search,
                "the equality prefix must search the composite index for {query}, got {details:?}"
            );
            assert!(
                !flattened.contains("TEMP B-TREE"),
                "the ordered index must eliminate the sorter for {query}, got {details:?}"
            );
        }

        let not_indexed = "SELECT quote_id FROM quotes NOT INDEXED WHERE symbol='ABC' ORDER BY observed_at DESC LIMIT 2";
        assert_eq!(
            fq(&f, not_indexed).await,
            rq(&r, not_indexed),
            "NOT INDEXED row divergence"
        );
        let not_indexed_details = fq(&f, &format!("EXPLAIN QUERY PLAN {not_indexed}")).await;
        let not_indexed_plan = not_indexed_details
            .iter()
            .flatten()
            .cloned()
            .collect::<Vec<_>>()
            .join("\n");
        assert!(
            !not_indexed_plan.contains("idx_quotes_symbol"),
            "NOT INDEXED must forbid the composite index, got {not_indexed_details:?}"
        );
        assert!(
            not_indexed_plan.contains("TEMP B-TREE"),
            "NOT INDEXED must retain the ORDER BY sorter, got {not_indexed_details:?}"
        );

        f.close().await.expect("close FrankenSQLite GH#381 oracle");
    });
}

#[test]
fn gh523_indexed_by_order_by_trailing_rowid_and_missing_hint() {
    asupersync::test_utils::run_test(|| async {
        let f = Connection::open(":memory:").await.unwrap();
        let r = rusqlite::Connection::open_in_memory().unwrap();
        for sql in [
            "CREATE TABLE m(id INTEGER PRIMARY KEY, c INTEGER, i INTEGER, t TEXT, UNIQUE(c, i))",
            "INSERT INTO m VALUES (1, 10, 3, 'a'), (2, 10, 1, 'b'), (3, 10, 2, 'c'), (4, 20, 1, 'd')",
        ] {
            ex(&f, &r, sql).await;
        }

        let query = "SELECT id FROM m INDEXED BY sqlite_autoindex_m_1 WHERE c = ?1 ORDER BY i, id LIMIT ?2";
        let eqp = fq(&f, &format!("EXPLAIN QUERY PLAN {query}")).await;
        let eqp_text = eqp
            .iter()
            .flatten()
            .cloned()
            .collect::<Vec<_>>()
            .join("\n");
        assert!(
            eqp_text.contains("SEARCH m USING COVERING INDEX sqlite_autoindex_m_1 (c=?)"),
            "GH#523: expected covering index search without sorter, got {eqp:?}"
        );
        assert!(
            !eqp_text.contains("TEMP B-TREE"),
            "GH#523: trailing rowid ORDER BY term must not add a sorter, got {eqp:?}"
        );

        let stmt = f.prepare(query).await.unwrap();
        let rows = stmt
            .query_with_params(&[
                fsqlite_types::value::SqliteValue::Integer(10),
                fsqlite_types::value::SqliteValue::Integer(2),
            ])
            .await
            .unwrap();
        let ids: Vec<i64> = rows
            .iter()
            .map(|row| match row.values()[0] {
                fsqlite_types::value::SqliteValue::Integer(v) => v,
                ref other => panic!("expected integer id, got {other:?}"),
            })
            .collect();
        assert_eq!(ids, vec![2, 3]);

        // Part 2: missing hinted index must fail at prepare/query_with_params/query
        // in both ORDER BY i and ORDER BY i, id shapes.
        f.execute("CREATE TABLE u(id INTEGER PRIMARY KEY, c INTEGER, i INTEGER, t TEXT)")
            .await
            .unwrap();
        for bad_sql in [
            "SELECT id FROM u INDEXED BY sqlite_autoindex_u_1 WHERE c = ?1 ORDER BY i LIMIT ?2",
            "SELECT id FROM u INDEXED BY sqlite_autoindex_u_1 WHERE c = ?1 ORDER BY i, id LIMIT ?2",
        ] {
            let prep_err = match f.prepare(bad_sql).await {
                Ok(_) => panic!("prepare must reject missing INDEXED BY for {bad_sql}"),
                Err(err) => err,
            };
            assert!(
                prep_err.to_string().contains("no such index: sqlite_autoindex_u_1"),
                "expected no such index error on prepare for {bad_sql}, got {prep_err:?}"
            );
            let qwp_err = f
                .query_with_params(
                    bad_sql,
                    &[
                        fsqlite_types::value::SqliteValue::Integer(10),
                        fsqlite_types::value::SqliteValue::Integer(2),
                    ],
                )
                .await
                .expect_err("query_with_params must reject missing INDEXED BY");
            assert!(
                qwp_err.to_string().contains("no such index: sqlite_autoindex_u_1"),
                "expected no such index error on query_with_params for {bad_sql}, got {qwp_err:?}"
            );
        }

        f.close().await.expect("close FrankenSQLite GH#523 oracle");
    });
}

#[test]
fn gh526_before_update_trigger_when_correlated_exists_prefix_seek() {
    asupersync::test_utils::run_test(|| async {
        let f = Connection::open(":memory:").await.unwrap();
        for sql in [
            "CREATE TABLE t (
                id TEXT PRIMARY KEY,
                c1 TEXT NOT NULL, c2 TEXT NOT NULL, c3 TEXT NOT NULL, c4 TEXT NOT NULL,
                c5 TEXT, c6 TEXT, c7 TEXT, c8 TEXT NOT NULL,
                c9 TEXT, c10 TEXT, c11 INTEGER, c12 TEXT, c13 TEXT, c14 TEXT, c15 TEXT
            )",
            "CREATE INDEX x1 ON t (c3, c4, c8 DESC, c1)",
            "CREATE INDEX x2 ON t (c1, c8 DESC)",
            "CREATE TRIGGER trg_when BEFORE UPDATE ON t
             WHEN EXISTS (
                 SELECT 1 FROM t AS v
                 WHERE v.id IS NOT OLD.id AND v.c14 IS NOT NULL
                   AND v.c1 = NEW.c1 AND v.c2 = NEW.c2 AND v.c3 = NEW.c3 AND v.c4 = NEW.c4
                   AND v.c5 IS NEW.c5 AND v.c6 IS NEW.c6 AND v.c7 IS NEW.c7
                   AND v.c8 = NEW.c8
                   AND v.c9 IS NEW.c9 AND v.c10 IS NEW.c10 AND v.c11 IS NEW.c11
                   AND v.c12 IS NEW.c12 AND v.c13 IS NEW.c13
                 ORDER BY v.c3, v.c4, v.c8 DESC LIMIT 1
             )
             BEGIN
                 SELECT RAISE(ABORT, 'dup');
             END",
        ] {
            f.execute(sql).await.unwrap();
        }

        f.execute("BEGIN").await.unwrap();
        let insert = f
            .prepare(
                "INSERT INTO t VALUES (?1,'s1','p1','us-gaap',?2,'U','FY','10-K',?3,'f1','2025-02-01',0,'main',NULL,?4,'r1')",
            )
            .await
            .unwrap();
        // bd-kwar3: one tag per row. With `i % 200` tags, rows i and i + 1400
        // agreed on every compared column, so the first UPDATE raised 'dup'
        // (stock does too) before the timing bound was ever reached.
        for i in 0..2_000_i64 {
            insert
                .execute_with_params(&[
                    fsqlite_types::value::SqliteValue::Text(format!("id{i}").into()),
                    fsqlite_types::value::SqliteValue::Text(format!("tag{i}").into()),
                    fsqlite_types::value::SqliteValue::Text(format!("2024-12-{:02}", (i % 28) + 1).into()),
                    fsqlite_types::value::SqliteValue::Text(format!("h{i}").into()),
                ])
                .await
                .unwrap();
        }
        f.execute("COMMIT").await.unwrap();

        let started = std::time::Instant::now();
        f.execute("BEGIN").await.unwrap();
        let update = f
            .prepare("UPDATE t SET c14 = ?1 WHERE id = ?2")
            .await
            .unwrap();
        for i in 0..64_i64 {
            update
                .execute_with_params(&[
                    fsqlite_types::value::SqliteValue::Text(format!("nh{i}").into()),
                    fsqlite_types::value::SqliteValue::Text(format!("id{i}").into()),
                ])
                .await
                .unwrap();
        }
        f.execute("COMMIT").await.unwrap();
        let elapsed = started.elapsed();
        assert!(
            elapsed < std::time::Duration::from_secs(2),
            "GH#526: BEFORE UPDATE WHEN EXISTS took {elapsed:?} for 64 updates over 2,000 rows"
        );

        // Also verify duplicate detection still triggers RAISE(ABORT, 'dup') with SQLITE_CONSTRAINT_TRIGGER.
        f.execute("INSERT INTO t VALUES ('dup1','s1','p1','us-gaap','tag0','U','FY','10-K','2024-12-01','f1','2025-02-01',0,'main',NULL,NULL,'r1')")
            .await
            .unwrap();
        let err = f
            .execute("UPDATE t SET c14 = 'h_dup' WHERE id = 'dup1'")
            .await
            .expect_err("duplicate update must fire BEFORE UPDATE WHEN EXISTS trigger");
        assert_eq!(err.to_string(), "dup");
        assert_eq!(err.error_code(), fsqlite_error::ErrorCode::Constraint);
        // SQLITE_CONSTRAINT_TRIGGER: SQLITE_CONSTRAINT (19) | (7 << 8).
        assert_eq!(err.extended_error_code(), 0x13 | (0x7 << 8));

        f.close().await.expect("close FrankenSQLite GH#526 oracle");
    });
}
