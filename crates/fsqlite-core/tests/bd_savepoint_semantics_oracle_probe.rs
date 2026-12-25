#![recursion_limit = "512"]

//! SAVEPOINT / nested-transaction semantics leaf-hunt (pane af49, 2026-08-21):
//! frank vs rusqlite over single-connection savepoint mechanics — ROLLBACK TO a
//! savepoint undoes writes made since it but leaves the savepoint active (so it
//! can be rolled back to again), RELEASE commits a savepoint's work into the
//! enclosing scope, RELEASE of an OUTER savepoint discards its inner ones, a
//! nested savepoint stack rolls back level-by-level, and a savepoint wrapping a
//! constraint-violating statement. All within an outer BEGIN. Post-state after
//! each step is compared. Pass = coverage keeper; a mismatch is a leaf.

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
fn savepoint_semantics_match_rusqlite_oracle() {
    asupersync::test_utils::run_test(|| async {
        let f = Connection::open(":memory:").await.unwrap();
        let r = rusqlite::Connection::open_in_memory().unwrap();
        for s in [
            "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)",
            "INSERT INTO t VALUES (1,'a')",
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

        // ── ROLLBACK TO leaves the savepoint active; can roll back to it twice ──
        ex(&f, &r, "SAVEPOINT sp1").await;
        ex(&f, &r, "INSERT INTO t VALUES (2,'b')").await;
        ex(&f, &r, "ROLLBACK TO sp1").await; // undoes id=2, sp1 still open
        check(
            "after first rollback-to",
            fq(&f, "SELECT id,v FROM t ORDER BY id").await,
            rq(&r, "SELECT id,v FROM t ORDER BY id"),
            &mut diffs,
        );
        ex(&f, &r, "INSERT INTO t VALUES (3,'c')").await;
        ex(&f, &r, "ROLLBACK TO sp1").await; // undoes id=3; sp1 still open
        check(
            "after second rollback-to",
            fq(&f, "SELECT id,v FROM t ORDER BY id").await,
            rq(&r, "SELECT id,v FROM t ORDER BY id"),
            &mut diffs,
        );
        ex(&f, &r, "INSERT INTO t VALUES (4,'d')").await;
        ex(&f, &r, "RELEASE sp1").await; // commits id=4 into the outer scope
        check(
            "after release keeps work",
            fq(&f, "SELECT id,v FROM t ORDER BY id").await,
            rq(&r, "SELECT id,v FROM t ORDER BY id"),
            &mut diffs,
        );

        // ── nested savepoints: RELEASE of the OUTER discards the inner ──
        ex(&f, &r, "SAVEPOINT outer").await;
        ex(&f, &r, "INSERT INTO t VALUES (5,'e')").await;
        ex(&f, &r, "SAVEPOINT inner").await;
        ex(&f, &r, "INSERT INTO t VALUES (6,'f')").await;
        ex(&f, &r, "ROLLBACK TO inner").await; // undo id=6
        check(
            "nested rollback inner",
            fq(&f, "SELECT id,v FROM t ORDER BY id").await,
            rq(&r, "SELECT id,v FROM t ORDER BY id"),
            &mut diffs,
        );
        ex(&f, &r, "INSERT INTO t VALUES (7,'g')").await;
        ex(&f, &r, "RELEASE outer").await; // commits id=5 and id=7 (and closes inner)
        check(
            "release outer keeps all",
            fq(&f, "SELECT id,v FROM t ORDER BY id").await,
            rq(&r, "SELECT id,v FROM t ORDER BY id"),
            &mut diffs,
        );

        // ── ROLLBACK TO an outer savepoint undoes an inner savepoint's work too ──
        ex(&f, &r, "SAVEPOINT s_a").await;
        ex(&f, &r, "INSERT INTO t VALUES (8,'h')").await;
        ex(&f, &r, "SAVEPOINT s_b").await;
        ex(&f, &r, "INSERT INTO t VALUES (9,'i')").await;
        ex(&f, &r, "ROLLBACK TO s_a").await; // undoes id=8 AND id=9
        check(
            "rollback outer undoes inner",
            fq(&f, "SELECT id,v FROM t ORDER BY id").await,
            rq(&r, "SELECT id,v FROM t ORDER BY id"),
            &mut diffs,
        );
        ex(&f, &r, "RELEASE s_a").await;

        // ── a savepoint wrapping a constraint violation: the failed stmt is undone,
        //    prior savepoint work survives, and we can still ROLLBACK TO / RELEASE ──
        ex(&f, &r, "SAVEPOINT s_c").await;
        ex(&f, &r, "INSERT INTO t VALUES (10,'j')").await;
        ex(&f, &r, "INSERT INTO t VALUES (1,'dup')").await; // PK conflict -> statement fails
        check(
            "savepoint after failed stmt",
            fq(&f, "SELECT id,v FROM t ORDER BY id").await,
            rq(&r, "SELECT id,v FROM t ORDER BY id"),
            &mut diffs,
        );
        ex(&f, &r, "ROLLBACK TO s_c").await; // undoes id=10
        check(
            "rollback after failed stmt",
            fq(&f, "SELECT id,v FROM t ORDER BY id").await,
            rq(&r, "SELECT id,v FROM t ORDER BY id"),
            &mut diffs,
        );
        ex(&f, &r, "RELEASE s_c").await;

        // final state
        check(
            "final state",
            fq(&f, "SELECT id,v FROM t ORDER BY id").await,
            rq(&r, "SELECT id,v FROM t ORDER BY id"),
            &mut diffs,
        );

        assert!(
            diffs.is_empty(),
            "{} savepoint divergence(s) vs rusqlite:\n{}",
            diffs.len(),
            diffs.join("\n")
        );
    });
}

/// The catalog the schema changes below start from.
const SETUP: &[&str] = &[
    "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT, n INTEGER)",
    "CREATE INDEX t_n ON t(n)",
    "CREATE TABLE log(what TEXT, id INTEGER)",
    "CREATE TABLE spare(x)",
    "CREATE VIEW v AS SELECT id, v FROM t WHERE id > 1",
    "CREATE TRIGGER tr AFTER INSERT ON t BEGIN INSERT INTO log VALUES('ins', new.id); END",
    "INSERT INTO t VALUES (1, 'a', 10), (2, 'b', 20)",
    "INSERT INTO spare VALUES (1)",
];

const SCHEMA_CHANGES: &[&str] = &[
    "CREATE TABLE late(a, b)",
    "DROP TABLE spare",
    "ALTER TABLE t ADD COLUMN extra DEFAULT 7",
    "ALTER TABLE t RENAME TO renamed",
    "ALTER TABLE t RENAME COLUMN v TO w",
    "ALTER TABLE t DROP COLUMN v",
    "CREATE INDEX late_ix ON t(v)",
    "DROP INDEX t_n",
    "CREATE VIEW late_v AS SELECT id FROM t",
    "DROP VIEW v",
    "CREATE TRIGGER late_tr AFTER INSERT ON t BEGIN INSERT INTO log VALUES('late', new.id); END",
    "DROP TRIGGER tr",
    "CREATE TEMP TABLE tmp(x)",
    "CREATE TEMP TABLE spare(y DEFAULT 9, z)",
    "CREATE TEMP VIEW tv AS SELECT count(*) AS c FROM t",
    "CREATE TABLE auto(id INTEGER PRIMARY KEY AUTOINCREMENT, x)",
    "ANALYZE",
    "CREATE VIRTUAL TABLE ft USING fts5(body)",
];

/// Writes through the objects the changes make, rename or drop.
const WRITES: &[&str] = &[
    "INSERT INTO t(n) VALUES (30)",
    "INSERT INTO renamed(n) VALUES (40)",
    "INSERT INTO late VALUES (1, 2)",
    "INSERT INTO spare DEFAULT VALUES",
    "INSERT INTO tmp VALUES (1)",
    "INSERT INTO auto(x) VALUES (5)",
    "INSERT INTO ft VALUES ('found')",
];

const PROBES: &[&str] = &[
    "SELECT type, name, tbl_name, sql FROM sqlite_master \
     WHERE name NOT LIKE 'sqlite_stat%' ORDER BY type, name",
    "SELECT type, name, tbl_name, sql FROM sqlite_temp_master ORDER BY type, name",
    "SELECT * FROM t ORDER BY id",
    "SELECT * FROM renamed ORDER BY id",
    "SELECT * FROM late",
    "SELECT * FROM spare",
    "SELECT * FROM main.spare",
    "SELECT * FROM v ORDER BY id",
    "SELECT * FROM late_v ORDER BY id",
    "SELECT * FROM tv",
    "SELECT * FROM tmp",
    "SELECT * FROM log ORDER BY id, what",
    "SELECT * FROM auto",
    "SELECT name, seq FROM sqlite_sequence ORDER BY name",
    "SELECT tbl, idx, stat FROM sqlite_stat1 ORDER BY tbl, idx",
    "SELECT id FROM t INDEXED BY t_n WHERE n >= 20 ORDER BY id",
    "SELECT id FROM t INDEXED BY late_ix WHERE v >= 'b' ORDER BY id",
    "SELECT body FROM ft WHERE ft MATCH 'found'",
];

/// The same statements on both engines, and where they part.
struct Both {
    ours: Connection,
    stock: rusqlite::Connection,
    ran: Vec<String>,
    accepted: usize,
    diffs: Vec<String>,
}

impl Both {
    async fn open(path: &str) -> Self {
        let mut both = Self {
            ours: Connection::open(path).await.expect("open"),
            stock: rusqlite::Connection::open_in_memory().expect("stock open"),
            ran: Vec::new(),
            accepted: 0,
            diffs: Vec::new(),
        };
        both.ours
            .execute("PRAGMA synchronous = OFF")
            .await
            .expect("synchronous");
        both.run_all(SETUP).await;
        both
    }

    async fn run(&mut self, sql: &str) {
        let ours = self.ours.execute(sql).await.err().map(|e| e.to_string());
        let stock = self.stock.execute_batch(sql).err().map(|e| e.to_string());
        self.ran.push(sql.to_owned());
        self.accepted += usize::from(stock.is_none());
        if ours.is_some() != stock.is_some() {
            self.diffs.push(format!(
                "after `{}`\n     ours {ours:?}\n    stock {stock:?}",
                self.ran.join("; ")
            ));
        }
    }

    async fn run_all(&mut self, statements: &[&str]) {
        for sql in statements {
            self.run(sql).await;
        }
    }

    async fn probe(&mut self) {
        for sql in PROBES {
            let ours = fq(&self.ours, sql).await;
            let stock = rq(&self.stock, sql);
            if ours != stock {
                self.diffs.push(format!(
                    "`{sql}` after `{}`\n     ours {ours:?}\n    stock {stock:?}",
                    self.ran.join("; ")
                ));
            }
        }
    }

    /// `outer` after one savepoint, `inner` after a second; back to each, and each change again.
    async fn nested(&mut self, begin: bool, outer: &str, inner: &str) {
        if begin {
            self.run("BEGIN").await;
        }
        self.run_all(&["SAVEPOINT a", outer]).await;
        self.run_all(WRITES).await;
        self.run_all(&["SAVEPOINT b", inner]).await;
        self.run_all(WRITES).await;
        self.probe().await;
        self.run("ROLLBACK TO b").await;
        self.probe().await;
        self.run(inner).await;
        self.run_all(WRITES).await;
        self.probe().await;
        self.run("ROLLBACK TO a").await;
        self.probe().await;
        self.run_all(&[outer, "RELEASE a"]).await;
        self.run_all(WRITES).await;
        if begin {
            self.run("COMMIT").await;
        }
        self.probe().await;
    }
}

/// bd-w4pr1.38.26: a savepoint shares the catalog with the connection, so what changes after it
/// must not reach it. Every pair of schema changes, one savepoint inside the other.
#[test]
fn schema_changes_roll_back_to_their_savepoint_as_in_stock() {
    asupersync::test_utils::run_test(|| async {
        let mut diffs = Vec::new();
        for (i, outer) in SCHEMA_CHANGES.iter().enumerate() {
            for (j, inner) in SCHEMA_CHANGES.iter().enumerate() {
                let mut both = Both::open(":memory:").await;
                both.nested((i + j) % 2 == 0, outer, inner).await;
                assert!(both.accepted > 20, "`{outer}`, `{inner}`: too little ran");
                diffs.append(&mut both.diffs);
            }
        }
        let shown: Vec<_> = diffs.iter().take(12).cloned().collect();
        assert!(diffs.is_empty(), "{}:\n{}", diffs.len(), shown.join("\n"));
    });
}

/// The same on a file, each change paired with one other; a new connection then reads what the
/// first one left.
#[test]
fn schema_changes_on_a_file_roll_back_to_their_savepoint_as_in_stock() {
    asupersync::test_utils::run_test(|| async {
        let mut diffs = Vec::new();
        for (i, change) in SCHEMA_CHANGES.iter().enumerate() {
            let dir = tempfile::tempdir().expect("tempdir");
            let path = dir.path().join("savepoint.db");
            let path = path.to_str().expect("utf-8 path");
            let other = SCHEMA_CHANGES[(i + 5) % SCHEMA_CHANGES.len()];
            let mut both = Both::open(path).await;
            both.nested(i % 2 == 0, change, other).await;
            let main_rows = "SELECT * FROM log ORDER BY id, what";
            let expected = rq(&both.stock, main_rows);
            both.ours.close().await.expect("close");
            let again = Connection::open(path).await.expect("reopen");
            let reread = fq(&again, main_rows).await;
            assert_eq!(reread, expected, "`{change}`, `{other}`: read again");
            diffs.append(&mut both.diffs);
        }
        let shown: Vec<_> = diffs.iter().take(12).cloned().collect();
        assert!(diffs.is_empty(), "{}:\n{}", diffs.len(), shown.join("\n"));
    });
}

/// An edit of the catalog through `writable_schema` goes back with its savepoint as well.
#[test]
fn a_catalog_edit_rolls_back_to_its_savepoint_as_in_stock() {
    asupersync::test_utils::run_test(|| async {
        let mut both = Both::open(":memory:").await;
        both.run_all(&[
            "PRAGMA writable_schema = ON",
            "SAVEPOINT s",
            "UPDATE sqlite_master SET sql = 'CREATE TABLE spare(x, y)' WHERE name = 'spare'",
        ])
        .await;
        let edited = "SELECT sql FROM sqlite_master WHERE name = 'spare'";
        assert_eq!(fq(&both.ours, edited).await, rq(&both.stock, edited));
        both.run_all(&["ROLLBACK TO s", "RELEASE s", "PRAGMA writable_schema = OFF"])
            .await;
        both.run_all(WRITES).await;
        both.probe().await;
        assert!(both.diffs.is_empty(), "{}", both.diffs.join("\n"));
    });
}
