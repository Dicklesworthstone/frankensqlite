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

/// The two engines word the DDL of an FTS5 table's shadow tables differently.
const PROBES: &[&str] = &[
    "SELECT type, name, tbl_name, CASE WHEN name GLOB 'ft_*' THEN NULL ELSE sql END \
     FROM sqlite_master WHERE name NOT LIKE 'sqlite_stat%' ORDER BY type, name",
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

    /// Compares what `probes` read; returns which of them stock could answer.
    async fn probe(&mut self, probes: &[&str]) -> Vec<bool> {
        let mut answered = Vec::with_capacity(probes.len());
        for sql in probes {
            let ours = fq(&self.ours, sql).await;
            let stock = rq(&self.stock, sql);
            answered.push(stock != [["ERR"]]);
            if ours != stock {
                self.diffs.push(format!(
                    "`{sql}` after `{}`\n     ours {ours:?}\n    stock {stock:?}",
                    self.ran.join("; ")
                ));
            }
        }
        answered
    }

    /// `outer` after one savepoint, `inner` after a second; back to each, and each change again.
    ///
    /// Once a savepoint has taken back an FTS5 table that held a row, stock refuses to make the
    /// table again and to commit ("SQL logic error"). We do both, so from there on the engines
    /// have nothing to compare: those sequences end with a ROLLBACK (see
    /// `a_taken_back_fts5_table_leaves_our_transaction_usable`).
    async fn nested(&mut self, begin: bool, outer: &str, inner: &str) {
        let is_virtual = |change: &str| change.starts_with("CREATE VIRTUAL TABLE");
        if begin {
            self.run("BEGIN").await;
        }
        self.run_all(&["SAVEPOINT a", outer]).await;
        self.run_all(WRITES).await;
        self.run_all(&["SAVEPOINT b", inner]).await;
        self.run_all(WRITES).await;
        self.probe(PROBES).await;
        self.run("ROLLBACK TO b").await;
        self.probe(PROBES).await;
        if !is_virtual(inner) {
            self.run(inner).await;
            self.run_all(WRITES).await;
            self.probe(PROBES).await;
        }
        self.run("ROLLBACK TO a").await;
        self.probe(PROBES).await;
        if is_virtual(inner) || is_virtual(outer) {
            self.run("ROLLBACK").await;
        } else {
            self.run_all(&[outer, "RELEASE a"]).await;
            self.run_all(WRITES).await;
            if begin {
                self.run("COMMIT").await;
            }
        }
        self.probe(PROBES).await;
    }
}

/// Runs each script on both engines, in memory and on a file, and compares `probes` after every
/// statement. Each probe must have had something to read at some point.
async fn compare_scripts(scripts: &[&[&str]], probes: &[&str]) {
    let mut diffs = Vec::new();
    let mut answered = vec![false; probes.len()];
    for script in scripts {
        for on_file in [false, true] {
            let dir = tempfile::tempdir().expect("tempdir");
            let path = dir.path().join("script.db");
            let path = if on_file {
                path.to_str().expect("utf-8 path")
            } else {
                ":memory:"
            };
            let mut both = Both::open(path).await;
            for sql in *script {
                both.run(sql).await;
                for (seen, now) in answered.iter_mut().zip(both.probe(probes).await) {
                    *seen |= now;
                }
            }
            if on_file {
                both.ours.close().await.expect("close");
                both.ours = Connection::open(path).await.expect("reopen");
                both.ran.push("reopened".to_owned());
                // A new connection has no TEMP tables; stock's old one still has.
                let main_only = probes.iter().copied().filter(|sql| !sql.contains("temp"));
                both.probe(&main_only.collect::<Vec<_>>()).await;
            }
            diffs.append(&mut both.diffs);
        }
    }
    let shown: Vec<_> = diffs.iter().take(12).cloned().collect();
    assert!(diffs.is_empty(), "{}:\n{}", diffs.len(), shown.join("\n"));
    for (sql, seen) in probes.iter().zip(answered) {
        assert!(seen, "`{sql}` never had a table to read");
    }
}

/// A virtual table that the open transaction created gives its rows back with a savepoint and
/// with a statement that fails halfway, as one from before the transaction does.
#[test]
fn virtual_tables_made_in_the_transaction_follow_its_savepoints() {
    asupersync::test_utils::run_test(|| async {
        compare_scripts(
            &[
                // Savepoints inside savepoints.
                &[
                    "BEGIN",
                    "CREATE VIRTUAL TABLE ft USING fts5(body)",
                    "INSERT INTO ft(rowid, body) VALUES (1, 'found one')",
                    "SAVEPOINT a",
                    "INSERT INTO ft(rowid, body) VALUES (2, 'found two')",
                    "SAVEPOINT b",
                    "DELETE FROM ft WHERE rowid = 1",
                    "UPDATE ft SET body = 'lost' WHERE rowid = 2",
                    "ROLLBACK TO b",
                    "INSERT INTO ft(rowid, body) VALUES (3, 'found three')",
                    "RELEASE b",
                    "ROLLBACK TO a",
                    "INSERT INTO ft(rowid, body) VALUES (4, 'found four')",
                    "RELEASE a",
                    "COMMIT",
                    "INSERT INTO ft(rowid, body) VALUES (5, 'found five')",
                ],
                // A savepoint alone opens the transaction.
                &[
                    "SAVEPOINT a",
                    "CREATE VIRTUAL TABLE ft USING fts5(body)",
                    "SAVEPOINT b",
                    "INSERT INTO ft(rowid, body) VALUES (1, 'found one')",
                    "ROLLBACK TO b",
                    "INSERT INTO ft(rowid, body) VALUES (2, 'found two')",
                    "RELEASE a",
                ],
                // A statement that fails after its first row.
                &[
                    "BEGIN",
                    "CREATE VIRTUAL TABLE ft USING fts5(body)",
                    "INSERT INTO ft(rowid, body) VALUES (1, 'found one')",
                    "INSERT INTO ft(rowid, body) VALUES (2, 'found two'), (1, 'found again')",
                    "COMMIT",
                ],
                // Renamed after the savepoint.
                &[
                    "BEGIN",
                    "CREATE VIRTUAL TABLE ft USING fts5(body)",
                    "INSERT INTO ft(rowid, body) VALUES (1, 'found one')",
                    "SAVEPOINT a",
                    "ALTER TABLE ft RENAME TO ft9",
                    "INSERT INTO ft9(rowid, body) VALUES (2, 'found two')",
                    "ROLLBACK TO a",
                    "COMMIT",
                ],
                // Dropped after the savepoint.
                &[
                    "BEGIN",
                    "CREATE VIRTUAL TABLE ft USING fts5(body)",
                    "INSERT INTO ft(rowid, body) VALUES (1, 'found one')",
                    "SAVEPOINT a",
                    "DROP TABLE ft",
                    "ROLLBACK TO a",
                    "SAVEPOINT c",
                    "INSERT INTO ft(rowid, body) VALUES (2, 'found two')",
                    "DELETE FROM ft WHERE rowid = 1",
                    "ROLLBACK TO c",
                    "COMMIT",
                ],
            ],
            &[
                "SELECT rowid, body FROM ft",
                "SELECT rowid FROM ft WHERE ft MATCH 'found' ORDER BY rowid",
                "SELECT rowid FROM ft WHERE ft MATCH 'lost' ORDER BY rowid",
                "SELECT count(*) FROM ft_content",
                "SELECT rowid FROM ft9 WHERE ft9 MATCH 'found' ORDER BY rowid",
            ],
        )
        .await;
    });
}

/// The same for an R-tree, whose rows live in a tree of nodes; once the table is older than the
/// transaction as well.
#[test]
fn rtrees_follow_the_savepoints_of_their_transaction() {
    asupersync::test_utils::run_test(|| async {
        const CREATE: &str = "CREATE VIRTUAL TABLE rt USING rtree(id, x0, x1)";
        const FILL: &str = "INSERT INTO rt \
            WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 200) \
            SELECT i, i % 17, i % 17 + 3 FROM n";
        compare_scripts(
            &[
                &[
                    "BEGIN",
                    CREATE,
                    "INSERT INTO rt VALUES (1000, 1, 2)",
                    "SAVEPOINT a",
                    FILL,
                    "SAVEPOINT b",
                    "DELETE FROM rt WHERE id % 3 = 0",
                    "UPDATE rt SET x1 = x1 + 5 WHERE id < 90",
                    "ROLLBACK TO b",
                    "DELETE FROM rt WHERE id > 20",
                    "RELEASE b",
                    "ROLLBACK TO a",
                    "INSERT INTO rt VALUES (1001, 3, 4), (1002, 3, 4), (1000, 3, 4)",
                    "RELEASE a",
                    "COMMIT",
                    FILL,
                ],
                &[
                    CREATE,
                    FILL,
                    "BEGIN",
                    "SAVEPOINT a",
                    "DELETE FROM rt",
                    "INSERT INTO rt VALUES (1000, 1, 2)",
                    "ROLLBACK TO a",
                    "DELETE FROM rt WHERE id < 150",
                    "COMMIT",
                    "BEGIN",
                    "DELETE FROM rt",
                    "ROLLBACK",
                ],
                &[
                    "SAVEPOINT a",
                    "SAVEPOINT b",
                    CREATE,
                    "INSERT INTO rt VALUES (1, 1, 2)",
                    "ROLLBACK TO b",
                    CREATE,
                    "INSERT INTO rt VALUES (2, 1, 2)",
                    "RELEASE a",
                ],
            ],
            &[
                "SELECT id, x0, x1 FROM rt",
                "SELECT id FROM rt WHERE x0 >= 3 AND x1 <= 9",
                "SELECT nodeno, data FROM rt_node ORDER BY nodeno",
                "SELECT rowid, nodeno FROM rt_rowid ORDER BY rowid",
                "SELECT nodeno, parentnode FROM rt_parent ORDER BY nodeno",
            ],
        )
        .await;
    });
}

/// A TEMP table that goes away after a savepoint comes back with it: its rows, its index, and a
/// place of its own beside what later statements put into the TEMP database.
#[test]
fn dropped_temp_tables_come_back_with_their_savepoint() {
    asupersync::test_utils::run_test(|| async {
        compare_scripts(
            &[
                // `spare` hides the main table of that name.
                &[
                    "SAVEPOINT a",
                    "CREATE TEMP TABLE spare(y DEFAULT 9, z)",
                    "INSERT INTO spare DEFAULT VALUES",
                    "SAVEPOINT b",
                    "DROP TABLE spare",
                    "INSERT INTO spare DEFAULT VALUES",
                    "ROLLBACK TO b",
                    "INSERT INTO spare VALUES (3, 4)",
                    "RELEASE a",
                ],
                // From before the transaction, with an index.
                &[
                    "CREATE TEMP TABLE spare(y DEFAULT 9, z)",
                    "CREATE INDEX temp.spare_y ON spare(y)",
                    "INSERT INTO spare VALUES (3, 4), (5, 6)",
                    "SAVEPOINT b",
                    "DROP TABLE spare",
                    "ROLLBACK TO b",
                    "CREATE TEMP TABLE tmp(x)",
                    "INSERT INTO tmp VALUES (1)",
                    "RELEASE b",
                    "INSERT INTO spare VALUES (7, 8)",
                    "DROP TABLE spare",
                ],
                // A new table after the drop, taken back with it.
                &[
                    "CREATE TEMP TABLE tmp(x)",
                    "INSERT INTO tmp VALUES (1), (2)",
                    "BEGIN",
                    "SAVEPOINT b",
                    "DROP TABLE tmp",
                    "CREATE TEMP TABLE spare(y DEFAULT 9, z)",
                    "INSERT INTO spare DEFAULT VALUES",
                    "ROLLBACK TO b",
                    "CREATE TEMP TABLE spare(y DEFAULT 9, z)",
                    "INSERT INTO spare VALUES (5, 6)",
                    "COMMIT",
                ],
                // The whole transaction.
                &[
                    "CREATE TEMP TABLE spare(y DEFAULT 9, z)",
                    "INSERT INTO spare DEFAULT VALUES",
                    "BEGIN",
                    "DROP TABLE spare",
                    "ROLLBACK",
                    "INSERT INTO spare VALUES (3, 4)",
                ],
                // The same for a table made from a query, then with an index, then renamed; both
                // databases take new tables afterwards.
                &[
                    "CREATE TEMP TABLE spare AS SELECT id + 2 AS y, v AS z FROM t",
                    "BEGIN",
                    "DROP TABLE spare",
                    "ROLLBACK",
                    "CREATE INDEX temp.spare_y ON spare(y)",
                    "BEGIN",
                    "DROP TABLE spare",
                    "CREATE TABLE late(a, b)",
                    "ROLLBACK",
                    "ALTER TABLE spare RENAME TO tmp",
                    "BEGIN",
                    "DROP TABLE tmp",
                    "ROLLBACK",
                    "INSERT INTO tmp VALUES (3, 'again')",
                    "CREATE TABLE late(a, b)",
                    "CREATE TEMP TABLE spare(y DEFAULT 9, z)",
                    "INSERT INTO spare DEFAULT VALUES",
                    "DROP TABLE tmp",
                ],
            ],
            &[
                "SELECT * FROM spare /* temp */ ORDER BY 1",
                "SELECT * FROM main.spare",
                "SELECT z FROM spare /* temp */ WHERE y = 3",
                "SELECT * FROM tmp /* temp */ ORDER BY 1",
                "SELECT z FROM tmp /* temp */ WHERE y = 3 ORDER BY z",
                "SELECT type, name, sql FROM sqlite_master ORDER BY type, name",
                "SELECT type, name, sql FROM sqlite_temp_master ORDER BY type, name",
            ],
        )
        .await;
    });
}

/// Where the engines part on purpose: after a savepoint has taken back an FTS5 table that held a
/// row, stock can neither make the table again nor commit the transaction, and we can.
#[test]
fn a_taken_back_fts5_table_leaves_our_transaction_usable() {
    asupersync::test_utils::run_test(|| async {
        for path in ["memory", "file"] {
            let dir = tempfile::tempdir().expect("tempdir");
            let file = dir.path().join("usable.db");
            let path = match path {
                "file" => file.to_str().expect("utf-8 path"),
                _ => ":memory:",
            };
            let mut both = Both::open(path).await;
            both.run_all(&[
                "BEGIN",
                "SAVEPOINT b",
                "CREATE VIRTUAL TABLE ft USING fts5(body)",
                "INSERT INTO ft VALUES ('found')",
                "ROLLBACK TO b",
            ])
            .await;
            both.probe(PROBES).await;
            assert!(both.diffs.is_empty(), "{path}: {}", both.diffs.join("\n"));
            for (sql, stock_can) in [
                ("INSERT INTO spare VALUES (2)", true),
                ("CREATE VIRTUAL TABLE ft USING fts5(body)", false),
                ("INSERT INTO ft VALUES ('found again')", false),
                ("COMMIT", false),
            ] {
                assert_eq!(
                    both.stock.execute_batch(sql).is_ok(),
                    stock_can,
                    "{path}: {sql}"
                );
                both.ours.execute(sql).await.expect(sql);
            }
            for (sql, expected) in [
                (
                    "SELECT x FROM spare ORDER BY x",
                    vec![vec!["int:1"], vec!["int:2"]],
                ),
                (
                    "SELECT rowid, body FROM ft WHERE ft MATCH 'found'",
                    vec![vec!["int:1", "text:found again"]],
                ),
            ] {
                assert_eq!(fq(&both.ours, sql).await, expected, "{path}: {sql}");
            }
        }
    });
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
                // Eight of them are the setup.
                assert!(both.accepted > 15, "`{outer}`, `{inner}`: too little ran");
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
        both.probe(PROBES).await;
        assert!(both.diffs.is_empty(), "{}", both.diffs.join("\n"));
    });
}
