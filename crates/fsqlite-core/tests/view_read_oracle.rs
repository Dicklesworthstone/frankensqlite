#![recursion_limit = "512"]

//! Differential oracle: read-side view semantics vs rusqlite (bundled SQLite
//! 3.53). A probe sweep found this surface stock-correct across 14 cases; this
//! keeper locks it in. (INSTEAD OF view DML is covered elsewhere.)
//!
//! Covers simple projection views, aliased/expression columns, a filtering
//! view, an aggregate (GROUP BY) view, a UNION view, a nested view (view over a
//! view), a joined view, a CASE-expression view, a view whose column is a
//! correlated subquery, outer WHERE push-down / ORDER BY+LIMIT / aggregate over
//! a view, joining a view to a table, and re-aggregating an aggregate view.

use fsqlite_core::connection::Connection;
use fsqlite_types::value::SqliteValue;

fn tag_f(v: &SqliteValue) -> String {
    match v {
        SqliteValue::Null => "NULL".to_owned(),
        SqliteValue::Integer(n) => n.to_string(),
        SqliteValue::Float(f) => format!("{f}"),
        SqliteValue::Text(s) => format!("'{s}'"),
        SqliteValue::Blob(b) => format!(
            "X'{}'",
            b.iter().map(|x| format!("{x:02X}")).collect::<String>()
        ),
    }
}
fn tag_r(v: &rusqlite::types::Value) -> String {
    match v {
        rusqlite::types::Value::Null => "NULL".to_owned(),
        rusqlite::types::Value::Integer(n) => n.to_string(),
        rusqlite::types::Value::Real(f) => format!("{f}"),
        rusqlite::types::Value::Text(s) => format!("'{s}'"),
        rusqlite::types::Value::Blob(b) => format!(
            "X'{}'",
            b.iter().map(|x| format!("{x:02X}")).collect::<String>()
        ),
    }
}

async fn fq(f: &Connection, sql: &str) -> Vec<Vec<String>> {
    match f.query_with_params(sql, &[]).await {
        Ok(rows) => rows
            .iter()
            .map(|r| r.values().iter().map(tag_f).collect())
            .collect(),
        Err(e) => vec![vec![format!("<ERR {e:?}>")]],
    }
}
fn rq(r: &rusqlite::Connection, sql: &str) -> Vec<Vec<String>> {
    let mut st = match r.prepare(sql) {
        Ok(st) => st,
        Err(e) => return vec![vec![format!("<ERR {e}>")]],
    };
    let n = st.column_count();
    st.query_map([], |row| {
        Ok((0..n)
            .map(|i| tag_r(&row.get_unwrap::<_, rusqlite::types::Value>(i)))
            .collect())
    })
    .unwrap()
    .collect::<Result<Vec<_>, _>>()
    .unwrap()
}

/// Base data + a battery of views, set up on both engines.
fn setup() -> Vec<&'static str> {
    vec![
        "CREATE TABLE t(id INT, g TEXT, v INT)",
        "INSERT INTO t VALUES (1,'a',10),(2,'a',20),(3,'b',30),(4,'b',5),(5,'c',NULL)",
        "CREATE TABLE u(id INT, label TEXT)",
        "INSERT INTO u VALUES (1,'one'),(3,'three')",
        "CREATE VIEW vsimple AS SELECT id, v FROM t",
        "CREATE VIEW valias AS SELECT id AS k, v*2 AS doubled FROM t",
        "CREATE VIEW vagg AS SELECT g, sum(v) AS total, count(*) AS n FROM t GROUP BY g",
        "CREATE VIEW vfilter AS SELECT id, v FROM t WHERE v > 10",
        "CREATE VIEW vunion AS SELECT id FROM t WHERE g='a' UNION SELECT id FROM t WHERE v > 25",
        "CREATE VIEW vnested AS SELECT k, doubled FROM valias WHERE doubled > 20",
        "CREATE VIEW vjoin AS SELECT t.id, t.v, u.label FROM t JOIN u ON u.id=t.id",
        "CREATE VIEW vexpr AS SELECT id, CASE WHEN v IS NULL THEN 'none' WHEN v>=20 THEN 'hi' ELSE 'lo' END AS bucket FROM t",
        "CREATE VIEW vsub AS SELECT id, (SELECT count(*) FROM t t2 WHERE t2.v > t.v) AS higher FROM t",
    ]
}

async fn agree(sql: &str, msg: &str) {
    let f = Connection::open(":memory:").await.unwrap();
    let r = rusqlite::Connection::open_in_memory().unwrap();
    for s in setup() {
        let _ = f.execute(s).await;
        let _ = r.execute_batch(s);
    }
    let fr = fq(&f, sql).await;
    let rr = rq(&r, sql);
    assert_eq!(
        fr, rr,
        "{msg}\n  sql   ={sql}\n  frank ={fr:?}\n  sqlite={rr:?}"
    );
}

#[test]
fn projection_alias_filter() {
    asupersync::test_utils::run_test(|| async {
        agree("SELECT id, v FROM vsimple ORDER BY id", "simple view").await;
        agree(
            "SELECT k, doubled FROM valias ORDER BY k",
            "aliased + expression columns",
        )
        .await;
        agree("SELECT id, v FROM vfilter ORDER BY id", "filtering view").await;
        agree(
            "SELECT id, bucket FROM vexpr ORDER BY id",
            "CASE-expression view",
        )
        .await;
    });
}

#[test]
fn aggregate_and_union_views() {
    asupersync::test_utils::run_test(|| async {
        agree("SELECT g, total, n FROM vagg ORDER BY g", "aggregate view").await;
        agree("SELECT id FROM vunion ORDER BY id", "UNION view").await;
        agree(
            "SELECT count(*) AS groups, sum(total) AS grand FROM vagg",
            "re-aggregate an aggregate view",
        )
        .await;
    });
}

#[test]
fn outer_clauses_over_view() {
    asupersync::test_utils::run_test(|| async {
        agree(
            "SELECT id FROM vsimple WHERE v >= 20 ORDER BY id",
            "outer WHERE push-down",
        )
        .await;
        agree(
            "SELECT id, v FROM vsimple ORDER BY v DESC LIMIT 2",
            "outer ORDER BY + LIMIT",
        )
        .await;
        agree(
            "SELECT count(*), max(v) FROM vsimple",
            "aggregate over a view",
        )
        .await;
    });
}

#[test]
fn nested_joined_subquery_views() {
    asupersync::test_utils::run_test(|| async {
        agree(
            "SELECT k, doubled FROM vnested ORDER BY k",
            "nested view over a view",
        )
        .await;
        agree("SELECT id, v, label FROM vjoin ORDER BY id", "joined view").await;
        agree(
            "SELECT id, higher FROM vsub ORDER BY id",
            "view with a correlated-subquery column",
        )
        .await;
        agree("SELECT vsimple.id, vsimple.v, u.label FROM vsimple JOIN u ON u.id=vsimple.id ORDER BY vsimple.id", "join a view to a table").await;
    });
}

async fn f_cols_and_rows(f: &Connection, sql: &str) -> (Vec<String>, Vec<Vec<String>>) {
    let stmt = f
        .prepare(sql)
        .await
        .unwrap_or_else(|e| panic!("fsqlite prepare failed for `{sql}`: {e:?}"));
    let cols = stmt.column_names();
    let prepared_rows: Vec<Vec<String>> = stmt
        .query()
        .await
        .unwrap_or_else(|e| panic!("fsqlite prepared query failed for `{sql}`: {e:?}"))
        .iter()
        .map(|r| r.values().iter().map(tag_f).collect())
        .collect();
    let direct_rows: Vec<Vec<String>> = f
        .query(sql)
        .await
        .unwrap_or_else(|e| panic!("fsqlite direct query failed for `{sql}`: {e:?}"))
        .iter()
        .map(|r| r.values().iter().map(tag_f).collect())
        .collect();
    assert_eq!(
        prepared_rows, direct_rows,
        "fsqlite prepared vs direct row mismatch for `{sql}`"
    );
    (cols, prepared_rows)
}

fn r_cols_and_rows(r: &rusqlite::Connection, sql: &str) -> (Vec<String>, Vec<Vec<String>>) {
    let mut stmt = r
        .prepare(sql)
        .unwrap_or_else(|e| panic!("rusqlite prepare failed for `{sql}`: {e}"));
    let cols: Vec<String> = stmt.column_names().map(str::to_owned).collect();
    let n = cols.len();
    let rows = stmt
        .query_map([], |row| {
            Ok((0..n)
                .map(|i| tag_r(&row.get_unwrap::<_, rusqlite::types::Value>(i)))
                .collect())
        })
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    (cols, rows)
}

async fn agree_cols_and_rows(f: &Connection, r: &rusqlite::Connection, sql: &str, msg: &str) {
    let (fc, fr) = f_cols_and_rows(f, sql).await;
    let (rc, rr) = r_cols_and_rows(r, sql);
    assert_eq!(
        fc, rc,
        "{msg}: column names differ\n  sql   ={sql}\n  frank ={fc:?}\n  sqlite={rc:?}"
    );
    assert_eq!(
        fr, rr,
        "{msg}: rows differ\n  sql   ={sql}\n  frank ={fr:?}\n  sqlite={rr:?}"
    );
}

#[test]
fn bd_onefg_derived_table_column_names_and_quoted_refs_match_stock() {
    asupersync::test_utils::run_test(|| async {
        let f = Connection::open(":memory:").await.unwrap();
        let r = rusqlite::Connection::open_in_memory().unwrap();

        let ddl = [
            "CREATE TABLE t(x, y)",
            "INSERT INTO t VALUES(5, 6)",
            "CREATE TABLE u(x)",
            "INSERT INTO u VALUES(2), (1)",
            "CREATE VIEW v2 AS SELECT 1+1, abs(-3), 'lit', x, NULL, -x, (x), (1+1), x COLLATE NOCASE, 1+1, true, (true), false FROM t",
            "CREATE VIEW v_nested AS SELECT *, 2+2 FROM v2",
            "CREATE VIEW v_cte AS WITH inner_c AS (SELECT x+10, (x) FROM t) SELECT *, y+20 FROM inner_c, t",
            "CREATE VIEW v_cte_ref AS WITH inner_c AS (SELECT x+10 FROM t) SELECT \"x+10\" + 1 FROM inner_c",
            "CREATE VIEW v_alias AS SELECT 1+1 AS two, abs(-3) AS three FROM t",
            "CREATE VIEW v_cols(a, b) AS SELECT 1+1, abs(-3) FROM t",
            "CREATE VIEW v_dup AS SELECT 1+1, 1+1, 1+1, x, (x) FROM t",
            "CREATE VIEW v_union AS SELECT 1+1, x FROM t UNION ALL SELECT 2+2, y FROM t",
            "CREATE VIEW v_sub_expr AS SELECT (SELECT count(*) FROM t) FROM t",
            "CREATE VIEW v_ord AS SELECT x+1 FROM u ORDER BY \"x+1\"",
            "CREATE TEMP VIEW tv AS SELECT 1+1, abs(-3), -x FROM t",
        ];
        for sql in ddl {
            f.execute(sql).await.unwrap();
            r.execute_batch(sql).unwrap();
        }

        let cases = [
            (
                "SELECT cid, name FROM pragma_table_info('v2') ORDER BY cid",
                "pragma_table_info(v2)",
            ),
            (
                "SELECT cid, name FROM pragma_table_xinfo('v2') ORDER BY cid",
                "pragma_table_xinfo(v2)",
            ),
            (
                "SELECT cid, name FROM pragma_table_info('v_nested') ORDER BY cid",
                "pragma_table_info(v_nested)",
            ),
            (
                "SELECT cid, name FROM pragma_table_info('v_cte') ORDER BY cid",
                "pragma_table_info(v_cte)",
            ),
            (
                "SELECT cid, name FROM pragma_table_info('v_alias') ORDER BY cid",
                "pragma_table_info(v_alias) negative: explicit alias preserved",
            ),
            (
                "SELECT cid, name FROM pragma_table_info('v_cols') ORDER BY cid",
                "pragma_table_info(v_cols) negative: explicit column list preserved",
            ),
            (
                "SELECT cid, name FROM pragma_table_info('v_dup') ORDER BY cid",
                "pragma_table_info(v_dup) negative: repeated expression :N suffix",
            ),
            (
                "SELECT cid, name FROM pragma_table_info('v_union') ORDER BY cid",
                "pragma_table_info(v_union)",
            ),
            (
                "SELECT cid, name FROM pragma_table_info('v_sub_expr') ORDER BY cid",
                "pragma_table_info(v_sub_expr) scalar subquery column",
            ),
            (
                "SELECT cid, name FROM pragma_table_info('tv') ORDER BY cid",
                "pragma_table_info(tv) TEMP view",
            ),
            ("SELECT * FROM v2", "SELECT * FROM v2 header & rows"),
            (
                "SELECT \"1+1\", \"abs(-3)\", \"'lit'\", \"NULL\", \"-x\", \"(1+1)\", \"1+1:1\" FROM v2",
                "quoted references on v2 must resolve to values, not string literals",
            ),
            (
                "SELECT * FROM (SELECT 1+1, abs(-3), 'lit', x, NULL, -x, (x), (1+1), 1+1 FROM t)",
                "SELECT * FROM subquery header & rows",
            ),
            (
                "SELECT \"1+1\", \"abs(-3)\", \"(1+1)\", \"1+1:1\" FROM (SELECT 1+1, abs(-3), (1+1), 1+1 FROM t)",
                "quoted references on FROM-subquery",
            ),
            (
                "WITH c AS (SELECT 1+1, y*10, (y), 1+1 FROM t) SELECT * FROM c",
                "SELECT * FROM CTE header & rows",
            ),
            (
                "WITH c AS (SELECT y*10 FROM t) SELECT \"y*10\" + 1 FROM c",
                "quoted reference on CTE (bead repro: 61, not 1)",
            ),
            (
                "WITH RECURSIVE r AS (SELECT 1+1 UNION ALL SELECT \"1+1\"+1 FROM r WHERE \"1+1\" < 4) SELECT * FROM r",
                "recursive CTE unaliased expression name",
            ),
            (
                "SELECT * FROM v_nested",
                "nested view in view SELECT * header & rows",
            ),
            (
                "SELECT \"1+1\", \"2+2\" FROM v_nested",
                "quoted references on nested view",
            ),
            (
                "SELECT * FROM v_cte",
                "CTE inside view SELECT * header & rows",
            ),
            (
                "SELECT \"x+10\", \"y+20\" FROM v_cte",
                "quoted references on CTE inside view",
            ),
            (
                "SELECT * FROM v_cte_ref",
                "view referencing its own inner CTE expression by quoted name",
            ),
            (
                "WITH c AS (SELECT *, 3+3 FROM v2) SELECT * FROM c",
                "view inside CTE SELECT * header & rows",
            ),
            (
                "WITH c AS (SELECT *, 3+3 FROM v2) SELECT \"1+1\", \"3+3\" FROM c",
                "quoted references on view inside CTE",
            ),
            (
                "SELECT * FROM (SELECT 1+1 FROM t) a JOIN (SELECT 2+2 FROM t) b",
                "JOIN of FROM-subqueries header & rows",
            ),
            (
                "SELECT \"1+1\", \"2+2\" FROM (SELECT 1+1 FROM t) a JOIN (SELECT 2+2 FROM t) b",
                "quoted references across JOIN of FROM-subqueries",
            ),
            (
                "SELECT \"1+1\", \"abs(-3)\", \"-x\" FROM tv",
                "quoted references on TEMP view",
            ),
            (
                "SELECT * FROM v_ord",
                "negative: ORDER BY \"x+1\" inside view stays DQS literal, not alias (bd-onefg + bd-oije4)",
            ),
            (
                "SELECT * FROM (SELECT x+1 FROM u ORDER BY \"x+1\")",
                "negative: ORDER BY \"x+1\" inside derived table stays DQS literal, not alias",
            ),
            (
                "SELECT * FROM (SELECT x+1 AS \"x+1\" FROM u ORDER BY \"x+1\")",
                "explicit alias \"x+1\" DOES sort in ORDER BY",
            ),
            (
                "WITH cv AS (VALUES(1+1, 2+2)) SELECT * FROM cv",
                "negative: VALUES CTE keeps column1/column2",
            ),
            (
                "SELECT * FROM (VALUES(1+1, 2+2))",
                "negative: VALUES subquery keeps column1/column2",
            ),
            (
                "SELECT \"(SELECT count(*) FROM t)\" FROM v_sub_expr",
                "quoted reference on persistent view scalar subquery column",
            ),
        ];
        for (sql, msg) in cases {
            agree_cols_and_rows(&f, &r, sql, msg).await;
        }

        // Verify CTAS over a view inherits stock's expression column names.
        f.execute("CREATE TABLE ctas_v2 AS SELECT * FROM v2")
            .await
            .unwrap();
        r.execute_batch("CREATE TABLE ctas_v2 AS SELECT * FROM v2")
            .unwrap();
        agree_cols_and_rows(
            &f,
            &r,
            "SELECT cid, name FROM pragma_table_info('ctas_v2') ORDER BY cid",
            "CTAS from view inherits expression column names",
        )
        .await;

        // Multi-statement batch: spans index full batch text, not sliced statement.
        let batch_rows = f
            .query("CREATE TABLE b(k); INSERT INTO b VALUES(9); SELECT \"k+1\" FROM (SELECT k+1 FROM b);")
            .await
            .unwrap();
        assert_eq!(batch_rows.len(), 1);
        assert_eq!(batch_rows[0].values(), &[SqliteValue::Integer(10)]);

        // Negative: with DQS off, ORDER BY "x+1" inside a view body must NOT
        // resolve to an unaliased expression's ENAME_SPAN name (proves the
        // source name is not stored in `ResultColumn::Expr::alias`).
        f.execute("PRAGMA fsqlite.dqs = OFF").await.unwrap();
        let ord_err = f.query("SELECT * FROM v_ord").await;
        assert!(
            ord_err.is_err(),
            "ORDER BY \"x+1\" inside view must not bind unaliased expression as alias: {ord_err:?}"
        );
        f.execute("PRAGMA fsqlite.dqs = ON").await.unwrap();
    });
}

#[test]
fn bd_onefg_file_backed_reopen_temp_and_alter_rename_match_stock() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().unwrap();
        let f_path = dir.path().join("frank_bd_onefg.db");
        let r_path = dir.path().join("stock_bd_onefg.db");
        let f_str = f_path.to_str().unwrap();

        let setup_sql = [
            "CREATE TABLE t(x, y)",
            "INSERT INTO t VALUES(5, 6)",
            "CREATE VIEW v2 AS SELECT 1+1, abs(-3), 'lit', x, NULL, -x, (x), (1+1), 1+1 FROM t",
            "CREATE VIEW v_nested AS SELECT *, 2+2 FROM v2",
            "CREATE VIEW v_cte AS WITH inner_c AS (SELECT x+10, (x) FROM t) SELECT *, y+20 FROM inner_c, t",
            "CREATE VIEW vr AS SELECT x+1, y*2 FROM t",
        ];

        let check_queries = [
            (
                "SELECT cid, name FROM pragma_table_info('v2') ORDER BY cid",
                "pragma_table_info(v2)",
            ),
            ("SELECT * FROM v2", "SELECT * FROM v2"),
            (
                "SELECT \"1+1\", \"abs(-3)\", \"'lit'\", \"NULL\", \"-x\", \"(1+1)\", \"1+1:1\" FROM v2",
                "quoted refs on v2",
            ),
            (
                "SELECT cid, name FROM pragma_table_info('v_nested') ORDER BY cid",
                "pragma_table_info(v_nested)",
            ),
            ("SELECT \"1+1\", \"2+2\" FROM v_nested", "quoted refs v_nested"),
            (
                "SELECT cid, name FROM pragma_table_info('v_cte') ORDER BY cid",
                "pragma_table_info(v_cte)",
            ),
            ("SELECT \"x+10\", \"y+20\" FROM v_cte", "quoted refs v_cte"),
        ];

        // Creating connection: capture names & rows and compare against stock.
        let mut created_snapshots = Vec::new();
        {
            let f = Connection::open(f_str).await.unwrap();
            let r = rusqlite::Connection::open(&r_path).unwrap();
            for sql in setup_sql {
                f.execute(sql).await.unwrap();
                r.execute_batch(sql).unwrap();
            }
            for (sql, msg) in check_queries {
                agree_cols_and_rows(&f, &r, sql, &format!("creating conn: {msg}")).await;
                created_snapshots.push(f_cols_and_rows(&f, sql).await);
            }
        }

        // Reopened file-backed connection (views reloaded from sqlite_master):
        // must match BOTH creating connection AND reopened stock SQLite 3.54.1.
        {
            let f = Connection::open(f_str).await.unwrap();
            let r = rusqlite::Connection::open(&r_path).unwrap();
            for ((sql, msg), expected) in check_queries.into_iter().zip(created_snapshots) {
                agree_cols_and_rows(&f, &r, sql, &format!("reopened conn: {msg}")).await;
                let reopened = f_cols_and_rows(&f, sql).await;
                assert_eq!(
                    reopened, expected,
                    "reopened view diverged from creating connection on `{sql}`"
                );
            }

            // ALTER TABLE RENAME COLUMN keeps view expression names synced.
            f.execute("ALTER TABLE t RENAME COLUMN x TO z")
                .await
                .unwrap();
            r.execute_batch("ALTER TABLE t RENAME COLUMN x TO z")
                .unwrap();
            agree_cols_and_rows(
                &f,
                &r,
                "SELECT cid, name FROM pragma_table_info('vr') ORDER BY cid",
                "pragma_table_info(vr) after ALTER RENAME COLUMN",
            )
            .await;
            agree_cols_and_rows(
                &f,
                &r,
                "SELECT \"z+1\", \"y*2\" FROM vr",
                "quoted ref after ALTER RENAME COLUMN",
            )
            .await;
        }
    });
}

fn set_stock_dqs(r: &rusqlite::Connection, enabled: bool) {
    r.set_db_config(rusqlite::config::DbConfig::SQLITE_DBCONFIG_DQS_DML, enabled)
        .unwrap();
    r.set_db_config(rusqlite::config::DbConfig::SQLITE_DBCONFIG_DQS_DDL, enabled)
        .unwrap();
}

#[test]
fn bd_oije4_view_body_dqs_creating_reopen_alter_and_negatives_match_stock() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().unwrap();
        let f_path = dir.path().join("frank_bd_oije4.db");
        let r_path = dir.path().join("stock_bd_oije4.db");
        let f_str = f_path.to_str().unwrap();

        let setup_sql = [
            "CREATE TABLE t(x, y)",
            "INSERT INTO t VALUES(5, 6), (7, 'nope')",
            "CREATE VIEW v5 AS SELECT x FROM t WHERE y = \"nope\"",
            "CREATE VIEW v4 AS SELECT \"zz\" FROM t",
            "CREATE VIEW v_sub AS SELECT x, (SELECT \"sub_lit\" FROM t t2 WHERE t2.y = \"nope\" LIMIT 1) AS s FROM t WHERE y = \"nope\"",
            "CREATE VIEW v_cte_dqs AS WITH c AS (SELECT x, \"tag_lit\" AS tag FROM t WHERE y = \"nope\") SELECT x, tag FROM c",
            "CREATE VIEW v_nested_over_dqs AS SELECT x, \"outer_lit\" AS o FROM v5",
            "CREATE VIEW v_expr_dqs AS SELECT x || \"tag\" FROM t ORDER BY x",
            "CREATE VIEW v_real AS SELECT \"x\", \"y\" FROM t WHERE \"x\" = 5",
            "CREATE VIEW v_qual AS SELECT t.\"nope_qual\" FROM t",
            "CREATE VIEW v_unq AS SELECT nope_unq FROM t",
        ];

        let dqs_on_queries = [
            ("SELECT * FROM v5 ORDER BY x", "WHERE DQS literal"),
            ("SELECT cid, name FROM pragma_table_info('v4') ORDER BY cid", "pragma_table_info(v4) DQS"),
            ("SELECT name, ncol FROM pragma_table_list('v4')", "pragma_table_list(v4) DQS"),
            ("SELECT * FROM v4", "result-list DQS literal"),
            ("SELECT \"\"\"zz\"\"\" FROM v4", "quoted ref to DQS result column"),
            ("SELECT * FROM v_expr_dqs", "nested expr DQS literal keeps quoted ENAME_SPAN"),
            ("SELECT \"x || \"\"tag\"\"\" FROM v_expr_dqs", "quoted ref to nested expr DQS column"),
            ("SELECT * FROM v_sub ORDER BY x", "nested subquery DQS literal"),
            ("SELECT * FROM v_cte_dqs ORDER BY x", "CTE inside view DQS literal"),
            ("SELECT * FROM v_nested_over_dqs ORDER BY x", "nested view over DQS view"),
            ("SELECT * FROM v_real", "real double-quoted column binds column"),
        ];

        // 1. Creating connection: DQS ON, plus qualified/unquoted error negatives.
        {
            let f = Connection::open(f_str).await.unwrap();
            let r = rusqlite::Connection::open(&r_path).unwrap();
            set_stock_dqs(&r, true);

            for sql in setup_sql {
                f.execute(sql).await.unwrap();
                r.execute_batch(sql).unwrap();
            }
            for (sql, msg) in dqs_on_queries {
                agree_cols_and_rows(&f, &r, sql, &format!("creating conn: {msg}")).await;
            }
            for (sql, msg) in [
                ("SELECT * FROM v_qual", "qualified t.\"nope_qual\" must still error"),
                ("SELECT * FROM v_unq", "unquoted nope_unq must still error"),
            ] {
                assert!(f.query(sql).await.is_err(), "fsqlite: {msg}");
                assert!(r.prepare(sql).is_err(), "stock: {msg}");
            }
        }

        // 2. Reopened file-backed DB (views loaded from sqlite_master):
        //    - DQS ON matches creating connection and stock;
        //    - DQS OFF errors on every DQS view (matching stock);
        //    - ALTER TABLE ADD COLUMN makes view bind the real column dynamically.
        {
            let f = Connection::open(f_str).await.unwrap();
            let r = rusqlite::Connection::open(&r_path).unwrap();
            set_stock_dqs(&r, true);

            for (sql, msg) in dqs_on_queries {
                agree_cols_and_rows(&f, &r, sql, &format!("reopened conn: {msg}")).await;
            }

            // Negative: DQS OFF must error on DQS views, while v_real stays valid.
            f.execute("PRAGMA fsqlite.dqs = OFF").await.unwrap();
            set_stock_dqs(&r, false);
            for (sql, msg) in [
                ("SELECT * FROM v5", "DQS OFF rejects WHERE DQS in view"),
                ("SELECT * FROM v4", "DQS OFF rejects SELECT-list DQS in view"),
                ("SELECT * FROM v_sub", "DQS OFF rejects subquery DQS in view"),
                ("SELECT * FROM v_cte_dqs", "DQS OFF rejects CTE DQS in view"),
            ] {
                assert!(f.query(sql).await.is_err(), "fsqlite: {msg}");
                assert!(f.prepare(sql).await.is_err(), "fsqlite prepare: {msg}");
                assert!(r.prepare(sql).is_err(), "stock: {msg}");
            }
            agree_cols_and_rows(&f, &r, "SELECT * FROM v_real", "DQS OFF keeps real quoted cols")
                .await;

            // Re-enable DQS and verify ALTER TABLE ADD COLUMN yields to real columns,
            // including across a previously prepared statement re-prepare.
            f.execute("PRAGMA fsqlite.dqs = ON").await.unwrap();
            set_stock_dqs(&r, true);

            let prepared_v5 = f.prepare("SELECT * FROM v5 ORDER BY x").await.unwrap();
            let before_rows: Vec<Vec<String>> = prepared_v5
                .query()
                .await
                .unwrap()
                .iter()
                .map(|row| row.values().iter().map(tag_f).collect())
                .collect();
            assert_eq!(before_rows, vec![vec!["7".to_owned()]]);

            f.execute("ALTER TABLE t ADD COLUMN nope DEFAULT 6")
                .await
                .unwrap();
            r.execute_batch("ALTER TABLE t ADD COLUMN nope DEFAULT 6")
                .unwrap();
            agree_cols_and_rows(
                &f,
                &r,
                "SELECT * FROM v5 ORDER BY x",
                "after ALTER ADD COLUMN nope, v5 binds real column nope (returns 5)",
            )
            .await;
            let after_rows: Vec<Vec<String>> = prepared_v5
                .query()
                .await
                .unwrap()
                .iter()
                .map(|row| row.values().iter().map(tag_f).collect())
                .collect();
            assert_eq!(
                after_rows,
                vec![vec!["5".to_owned()]],
                "prepared v5 must re-prepare and bind newly added column nope"
            );

            f.execute("ALTER TABLE t ADD COLUMN zz DEFAULT 99")
                .await
                .unwrap();
            r.execute_batch("ALTER TABLE t ADD COLUMN zz DEFAULT 99")
                .unwrap();
            agree_cols_and_rows(
                &f,
                &r,
                "SELECT cid, name FROM pragma_table_info('v4') ORDER BY cid",
                "after ALTER ADD COLUMN zz, pragma_table_info(v4) reports unquoted zz",
            )
            .await;
            agree_cols_and_rows(
                &f,
                &r,
                "SELECT * FROM v4 ORDER BY zz",
                "after ALTER ADD COLUMN zz, v4 binds real column zz (returns 99)",
            )
            .await;
        }
    });
}
