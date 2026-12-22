#![recursion_limit = "512"]

//! WITHOUT ROWID semantics leaf-hunt (pane af49, 2026-08-21): frank vs rusqlite
//! over the distinct WITHOUT ROWID storage path (a table stored as a PK-keyed
//! index B-tree rather than an integer-rowid heap) — single-column, composite,
//! and TEXT primary keys; natural PK-ordered scans; that `rowid` is NOT a valid
//! column; PK uniqueness enforcement; UPDATE of a PK column (moves the row);
//! DELETE by PK; UPSERT (ON CONFLICT of the PK); a secondary index on a
//! WITHOUT ROWID table; and range scans over a composite PK. Ordered result
//! sets / post-state compared. Pass = coverage keeper; a mismatch is a leaf.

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
fn without_rowid_semantics_match_rusqlite_oracle() {
    asupersync::test_utils::run_test(|| async {
        let f = Connection::open(":memory:").await.unwrap();
        let r = rusqlite::Connection::open_in_memory().unwrap();
        let mut diffs = Vec::new();
        let check =
            |label: &str, fr: Vec<Vec<String>>, rr: Vec<Vec<String>>, d: &mut Vec<String>| {
                if fr != rr {
                    d.push(format!(
                        "  [{label}]\n     frank= {fr:?}\n     stock= {rr:?}"
                    ));
                }
            };

        // ── TEXT single-column PK ──
        for s in [
            "CREATE TABLE kv(k TEXT PRIMARY KEY, v INTEGER) WITHOUT ROWID",
            "INSERT INTO kv VALUES ('banana',2),('apple',1),('cherry',3)",
        ] {
            ex(&f, &r, s).await;
        }
        // natural scan is PK (text) order
        check(
            "wr text pk order",
            fq(&f, "SELECT k,v FROM kv").await,
            rq(&r, "SELECT k,v FROM kv"),
            &mut diffs,
        );
        check(
            "wr text pk explicit order",
            fq(&f, "SELECT k FROM kv ORDER BY k").await,
            rq(&r, "SELECT k FROM kv ORDER BY k"),
            &mut diffs,
        );
        // rowid is NOT a column on WITHOUT ROWID -> both error
        check(
            "wr no rowid column",
            fq(&f, "SELECT rowid FROM kv").await,
            rq(&r, "SELECT rowid FROM kv"),
            &mut diffs,
        );
        // PK uniqueness enforced: duplicate insert rejected
        ex(&f, &r, "INSERT INTO kv VALUES ('apple',99)").await;
        check(
            "wr pk unique",
            fq(&f, "SELECT k,v FROM kv ORDER BY k").await,
            rq(&r, "SELECT k,v FROM kv ORDER BY k"),
            &mut diffs,
        );
        // point lookup by PK
        check(
            "wr pk lookup",
            fq(&f, "SELECT v FROM kv WHERE k='cherry'").await,
            rq(&r, "SELECT v FROM kv WHERE k='cherry'"),
            &mut diffs,
        );
        // UPDATE a non-PK column
        ex(&f, &r, "UPDATE kv SET v=v+10 WHERE k='apple'").await;
        check(
            "wr update nonpk",
            fq(&f, "SELECT k,v FROM kv ORDER BY k").await,
            rq(&r, "SELECT k,v FROM kv ORDER BY k"),
            &mut diffs,
        );
        // UPDATE the PK column (moves the row in the tree)
        ex(&f, &r, "UPDATE kv SET k='avocado' WHERE k='apple'").await;
        check(
            "wr update pk",
            fq(&f, "SELECT k,v FROM kv ORDER BY k").await,
            rq(&r, "SELECT k,v FROM kv ORDER BY k"),
            &mut diffs,
        );
        // UPSERT on the PK
        ex(
            &f,
            &r,
            "INSERT INTO kv VALUES ('banana',100) ON CONFLICT(k) DO UPDATE SET v=v+1",
        )
        .await;
        check(
            "wr upsert",
            fq(&f, "SELECT k,v FROM kv ORDER BY k").await,
            rq(&r, "SELECT k,v FROM kv ORDER BY k"),
            &mut diffs,
        );
        // DELETE by PK
        ex(&f, &r, "DELETE FROM kv WHERE k='cherry'").await;
        check(
            "wr delete",
            fq(&f, "SELECT k FROM kv ORDER BY k").await,
            rq(&r, "SELECT k FROM kv ORDER BY k"),
            &mut diffs,
        );

        // ── composite PK ──
        for s in [
            "CREATE TABLE grid(x INTEGER, y INTEGER, label TEXT, PRIMARY KEY(x,y)) WITHOUT ROWID",
            "INSERT INTO grid VALUES (1,2,'a'),(1,1,'b'),(2,1,'c'),(1,3,'d'),(2,2,'e')",
        ] {
            ex(&f, &r, s).await;
        }
        // scan is composite-PK order (x, then y)
        check(
            "wr composite pk order",
            fq(&f, "SELECT x,y,label FROM grid").await,
            rq(&r, "SELECT x,y,label FROM grid"),
            &mut diffs,
        );
        // range scan over the leading PK column
        check(
            "wr composite range",
            fq(&f, "SELECT x,y FROM grid WHERE x=1 AND y>=2 ORDER BY x,y").await,
            rq(&r, "SELECT x,y FROM grid WHERE x=1 AND y>=2 ORDER BY x,y"),
            &mut diffs,
        );
        // composite PK uniqueness
        ex(&f, &r, "INSERT INTO grid VALUES (1,1,'dup')").await;
        check(
            "wr composite unique",
            fq(&f, "SELECT count(*) FROM grid").await,
            rq(&r, "SELECT count(*) FROM grid"),
            &mut diffs,
        );

        // ── secondary index on a WITHOUT ROWID table ──
        ex(&f, &r, "CREATE INDEX ix_grid_label ON grid(label)").await;
        check(
            "wr secondary index",
            fq(&f, "SELECT x,y FROM grid WHERE label='e'").await,
            rq(&r, "SELECT x,y FROM grid WHERE label='e'"),
            &mut diffs,
        );
        check(
            "wr secondary index scan",
            fq(&f, "SELECT label FROM grid ORDER BY label").await,
            rq(&r, "SELECT label FROM grid ORDER BY label"),
            &mut diffs,
        );

        // ── INTEGER PK WITHOUT ROWID (still index-btree, not a rowid alias) ──
        for s in [
            "CREATE TABLE n(id INTEGER PRIMARY KEY, w TEXT) WITHOUT ROWID",
            "INSERT INTO n VALUES (5,'e'),(1,'a'),(3,'c')",
        ] {
            ex(&f, &r, s).await;
        }
        check(
            "wr int pk order",
            fq(&f, "SELECT id,w FROM n").await,
            rq(&r, "SELECT id,w FROM n"),
            &mut diffs,
        );

        assert!(
            diffs.is_empty(),
            "{} WITHOUT ROWID divergence(s) vs rusqlite:\n{}",
            diffs.len(),
            diffs.join("\n")
        );
    });
}

/// bd-wrrep: an UPDATE of a WITHOUT ROWID table picks its rows by key first and
/// changes them one at a time. A change can remove or alter a row that is still
/// to come, by REPLACE or by a trigger, so each row must be read when its turn
/// comes. It was written back as it had been when it was picked: the wrong row
/// survived `UPDATE OR REPLACE w SET f = 3`, and a secondary index kept entries
/// of rows that were gone.
#[test]
fn updates_read_each_row_when_its_turn_comes() {
    const TABLES: &[&str] = &[
        "CREATE TABLE w(f INTEGER, g TEXT, v, u INTEGER, PRIMARY KEY(f, g)) WITHOUT ROWID",
        "CREATE TABLE w(v, u INTEGER, g TEXT COLLATE NOCASE, f INTEGER, \
         PRIMARY KEY(g, f DESC)) WITHOUT ROWID",
        "CREATE TABLE w(f INTEGER, g TEXT, v, u INTEGER UNIQUE, PRIMARY KEY(f, g)) WITHOUT ROWID",
        // The same statements on an ordinary table.
        "CREATE TABLE w(f INTEGER, g TEXT, v, u INTEGER, PRIMARY KEY(f, g))",
    ];
    const TRIGGERS: &[&str] = &[
        "CREATE TABLE log(m)",
        "CREATE TRIGGER wu AFTER UPDATE ON w BEGIN INSERT INTO log \
         VALUES (old.f || old.v || '>' || new.f || new.v || new.u); END",
        // Changes a row that the statement has yet to reach.
        "CREATE TRIGGER wn AFTER UPDATE OF f ON w WHEN new.v = 'a' BEGIN \
         UPDATE w SET v = 'changed' WHERE v = 'e'; DELETE FROM w WHERE v = 'c'; END",
    ];
    const STATEMENTS: &[&str] = &[
        "UPDATE OR REPLACE w SET f = 3",
        "UPDATE OR REPLACE w SET f = 3 WHERE v <> 'a'",
        "UPDATE OR REPLACE w SET f = 0, v = v || '!'",
        "UPDATE OR REPLACE w SET f = f + 1",
        "UPDATE OR REPLACE w SET f = f - 1 RETURNING f, v",
        "UPDATE OR REPLACE w SET u = 30, v = v || '!'",
        "UPDATE OR REPLACE w SET u = u + 10",
        "UPDATE OR REPLACE w SET f = 3, u = 20",
        "UPDATE OR REPLACE w SET g = 'B'",
        "UPDATE OR REPLACE w SET f = s.k FROM (SELECT 3 AS k) AS s",
        "UPDATE OR REPLACE w SET u = s.k, v = v || k FROM (SELECT 30 AS k) AS s",
        "UPDATE OR IGNORE w SET f = f + 1",
        "UPDATE w SET f = f + 10",
        "DELETE FROM w WHERE f >= 2",
    ];
    const LOOK: &[&str] = &[
        "SELECT changes()",
        "SELECT f, g, v, u FROM w ORDER BY f, g",
        "SELECT u, v FROM w INDEXED BY by_u WHERE u >= 0 ORDER BY u, v",
        "SELECT count(*) FROM w",
        "PRAGMA integrity_check",
    ];
    asupersync::test_utils::run_test(|| async {
        let mut diffs = Vec::new();
        for table in TABLES {
            for triggers in [&[][..], TRIGGERS] {
                for prepared in [false, true] {
                    for sql in STATEMENTS {
                        let f = Connection::open(":memory:").await.unwrap();
                        let r = rusqlite::Connection::open_in_memory().unwrap();
                        let rows = "INSERT INTO w(f, g, v, u) VALUES (0,'a','a',10), \
                                    (2,'a','b',20), (3,'a','c',30), (3,'b','d',40), (4,'b','e',50)";
                        for step in [*table, "CREATE INDEX by_u ON w(u)", rows]
                            .iter()
                            .chain(triggers)
                        {
                            f.execute(step).await.expect(step);
                            r.execute(step, []).expect(step);
                        }
                        let returning = sql.contains("RETURNING");
                        let done = match (prepared, returning) {
                            (false, false) => f.execute(sql).await.map(|_| Vec::new()),
                            (false, true) => f.query(sql).await,
                            (true, _) => {
                                let statement = f.prepare(sql).await.expect(sql);
                                if returning {
                                    statement.query().await
                                } else {
                                    statement.execute().await.map(|_| Vec::new())
                                }
                            }
                        };
                        let expected = if returning {
                            Ok(rq(&r, sql))
                        } else {
                            r.execute(sql, []).map(|_| Vec::new())
                        };
                        let label = format!("{table}\n   triggers={} `{sql}`", !triggers.is_empty());
                        if done.is_ok() != expected.is_ok() {
                            diffs.push(format!("{label}: {done:?} stock {expected:?}"));
                        } else if let (Ok(done), Ok(mut expected)) = (done, expected) {
                            let mut done: Vec<Vec<String>> = done
                                .iter()
                                .map(|row| row.values().iter().map(tag_f).collect())
                                .collect();
                            done.sort();
                            expected.sort();
                            if done != expected {
                                diffs.push(format!("{label}: returned {done:?} stock {expected:?}"));
                            }
                        }
                        let log = (!triggers.is_empty()).then_some("SELECT m FROM log ORDER BY m");
                        for look in LOOK.iter().copied().chain(log) {
                            let (ours, stock) = (fq(&f, look).await, rq(&r, look));
                            assert_ne!(stock, [["ERR"]], "{label}: {look}");
                            if ours != stock {
                                diffs.push(format!("{label}: {look}\n     {ours:?}\n     {stock:?}"));
                            }
                        }
                    }
                }
            }
        }
        assert!(
            diffs.is_empty(),
            "{} difference(s) from stock:\n{}",
            diffs.len(),
            diffs[..diffs.len().min(20)].join("\n")
        );
    });
}

/// bd-wrret: `RETURNING *` gives a VIRTUAL column its value, as naming the
/// column does. The row's registers hold NULL for it.
#[test]
fn returning_star_computes_virtual_columns() {
    asupersync::test_utils::run_test(|| async {
        let f = Connection::open(":memory:").await.unwrap();
        let r = rusqlite::Connection::open_in_memory().unwrap();
        for sql in [
            "CREATE TABLE t(id INT PRIMARY KEY, b, v AS (lower(b)) VIRTUAL, \
             s AS (id * 2) STORED, w AS (v || s) VIRTUAL, c REAL) WITHOUT ROWID",
            "CREATE INDEX tv ON t(v)",
        ] {
            f.execute(sql).await.unwrap();
            r.execute_batch(sql).unwrap();
        }
        for sql in [
            "INSERT INTO t(id, b, c) VALUES (1, 'AB', 1), (2, 2.5, '3'), (3, NULL, NULL) RETURNING *",
            "INSERT INTO t(id, b) VALUES (1, 'Cd') ON CONFLICT(id) DO UPDATE SET b = excluded.b \
             RETURNING *, v",
            "INSERT OR REPLACE INTO t(id, b) VALUES (2, 'EF') RETURNING *",
            "INSERT INTO t(id, b) SELECT id + 10, b || 'X' FROM t RETURNING *, w || '!'",
            "UPDATE t SET b = 'GH', c = 4 WHERE id < 3 RETURNING *",
            "UPDATE t SET id = id + 100 WHERE id > 11 RETURNING *",
            "DELETE FROM t WHERE id <> 1 RETURNING *",
            "SELECT * FROM t",
        ] {
            let (got, expected) = (fq(&f, sql).await, rq(&r, sql));
            assert_eq!(got, expected, "{sql}");
            assert!(!expected.is_empty(), "{sql}");
            assert_ne!(expected, [["ERR"]], "{sql}");
        }
    });
}
