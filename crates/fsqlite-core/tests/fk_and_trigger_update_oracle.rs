//! UPDATE under `PRAGMA foreign_keys = ON` and under UPDATE triggers.
//!
//! bd-setrw: both lanes compute each row's new image before the row is
//! written, with an evaluator that knew the declared columns only, so
//! `UPDATE t SET a = rowid` failed with "column not found: rowid" on every
//! table once the pragma was on, and on every table with an UPDATE trigger.
//!
//! bd-fkgat: with the pragma on, every UPDATE ran row by row through that
//! lane, also on tables no foreign key touches: 300,000 rows took 39 s where
//! stock takes 0.3 s. As in stock (fkey.c `sqlite3FkRequired`), only an
//! UPDATE that assigns a child key or a referenced parent key does
//! foreign-key work now. The scripts hold what the shortcut must not lose:
//! refusals and actions for an assigned key on either side, by any spelling
//! of the rowid; the rows a REPLACE deletes without a key being assigned; a
//! row whose key was broken before the statement and is not assigned by it.
//!
//! bd-fkset: an UPDATE that assigns child keys only still ran row by row, 6 s
//! for 30,000 rows against 0.14 s. A child key is checked at the end of the
//! statement, so it runs as one program too.
//!
//! bd-fkdef: the check at the end of the statement, and the one a deferred key
//! gets at COMMIT, judged the row as it was first written. A key that a
//! conflict clause skipped or replaced, or that a trigger or a later statement
//! repaired, was still refused; a row that kept its bad key but moved to
//! another primary key was committed without a parent.
//!
//! bd-nndef: where a NOT NULL constraint stores the column's DEFAULT for a
//! NULL (`OR REPLACE`, or the column's own `ON CONFLICT REPLACE`), the AFTER
//! triggers, the foreign keys and the conflict search of an upsert were still
//! given the NULL, so an orphan was stored without an error.
//!
//! bd-cascl: every level of an ON DELETE CASCADE ran as a statement inside the
//! statement, so the thread's stack bounded a chain: about 8 levels on 2 MiB,
//! 50 on any. Stock stops at 1000.
//!
//! Every script runs on FrankenSQLite in memory and in a file, one-shot and
//! prepared, and each step must answer as stock (rusqlite's bundled SQLite)
//! does in the same run, down to the error text and `changes()`.
//!
//! Local-only: no CI workflow runs fsqlite-core integration targets.

use fsqlite_core::connection::Connection;
use fsqlite_types::value::SqliteValue;
use rusqlite::types::ValueRef;

type Rows = Result<Vec<Vec<String>>, String>;

struct Script {
    name: &'static str,
    steps: &'static [&'static str],
    /// How many steps stock refuses, so a script cannot pass by failing
    /// everywhere, nor lose the refusal it is about.
    refused: usize,
}

const ROWID_IN_SET: &[Script] = &[
    Script {
        name: "pragma_only",
        steps: &[
            "PRAGMA foreign_keys = ON",
            "CREATE TABLE a(k INTEGER, v TEXT)",
            "INSERT INTO a VALUES (7, 'x'), (8, 'y')",
            "UPDATE a SET k = rowid",
            "SELECT changes(), k, v FROM a",
            "UPDATE a SET v = v || oid || _rowid_",
            "SELECT changes(), k, v FROM a",
            "UPDATE a AS z SET k = z.rowid * 10, v = NULL WHERE z.rowid + 0 = 2",
            "SELECT changes(), k, v FROM a",
            "UPDATE main.a SET (k, v) = (oid + 1, a.rowid)",
            "SELECT changes(), k, v FROM a",
            "UPDATE a SET k = rowid RETURNING rowid, k, v",
            "UPDATE a SET k = nosuch",
            "UPDATE a AS z SET k = a.rowid",
            "CREATE TABLE i(id INTEGER PRIMARY KEY, v)",
            "INSERT INTO i VALUES (3, 1), (9, 1)",
            "UPDATE i SET v = rowid * 2",
            "SELECT * FROM i",
            "UPDATE i SET id = rowid + 100, v = oid",
            "SELECT rowid, * FROM i",
        ],
        refused: 2,
    },
    Script {
        name: "child_key_from_rowid",
        steps: &[
            "PRAGMA foreign_keys = ON",
            "CREATE TABLE p(id INTEGER PRIMARY KEY)",
            "INSERT INTO p VALUES (1), (2), (3)",
            "CREATE TABLE c(pid INTEGER REFERENCES p(id), v)",
            "INSERT INTO c VALUES (1, 'a'), (1, 'b')",
            "UPDATE c SET pid = rowid",
            "SELECT rowid, pid, v FROM c",
            // Row 2 would point at 4: refused, and row 1 keeps its key.
            "UPDATE c SET pid = rowid + 2",
            "SELECT rowid, pid, v FROM c",
        ],
        refused: 1,
    },
    Script {
        name: "parent_key_from_rowid",
        steps: &[
            "PRAGMA foreign_keys = ON",
            "CREATE TABLE p(k INTEGER UNIQUE, v)",
            "INSERT INTO p VALUES (7, 'a'), (8, 'b')",
            "CREATE TABLE c(x INTEGER REFERENCES p(k) ON UPDATE CASCADE)",
            "INSERT INTO c VALUES (8), (7), (8)",
            "UPDATE p SET k = 50 + rowid",
            "SELECT rowid, k, v FROM p",
            "SELECT x FROM c ORDER BY rowid",
        ],
        refused: 0,
    },
    Script {
        name: "triggers",
        steps: &[
            "CREATE TABLE a(k INTEGER, v TEXT)",
            "INSERT INTO a VALUES (7, 'x'), (8, 'y')",
            "CREATE TABLE lg(m)",
            "CREATE TRIGGER aa AFTER UPDATE ON a BEGIN \
             INSERT INTO lg VALUES ('after ' || OLD.k || ' ' || NEW.k || ' ' || NEW.rowid); END",
            "UPDATE a SET k = rowid",
            "SELECT k, v FROM a",
            "CREATE TRIGGER ab BEFORE UPDATE ON a BEGIN \
             INSERT INTO lg VALUES ('before ' || OLD.k || ' ' || NEW.k || ' ' || NEW.v); END",
            "UPDATE a SET k = oid + 30, v = a._rowid_",
            "SELECT k, v FROM a",
            "UPDATE a SET v = 'one' || rowid WHERE k = 32",
            "SELECT k, v FROM a",
            "SELECT m FROM lg ORDER BY rowid",
        ],
        refused: 0,
    },
    Script {
        // A declared column owns its name; another alias still reads the rowid.
        name: "declared_rowid_columns",
        steps: &[
            "PRAGMA foreign_keys = ON",
            "CREATE TABLE r(rowid TEXT, z)",
            "INSERT INTO r VALUES ('text', 1), ('more', 2)",
            "UPDATE r SET z = rowid || oid",
            "SELECT * FROM r",
            "CREATE TABLE all3(rowid, _rowid_, oid, z)",
            "INSERT INTO all3 VALUES ('a', 'b', 'c', NULL)",
            "UPDATE all3 SET z = rowid || _rowid_ || oid",
            "SELECT * FROM all3",
            "CREATE TABLE w(a TEXT PRIMARY KEY, rowid INT) WITHOUT ROWID",
            "INSERT INTO w VALUES ('q', 5)",
            "UPDATE w SET rowid = rowid + 1",
            "SELECT * FROM w",
            "UPDATE w SET a = oid",
        ],
        refused: 1,
    },
];

/// A trigger's `old` and `new` rows hold computed values for VIRTUAL columns,
/// also where the statement changes a single row through a FROM clause.
const ONE_ROW_FROM: &[Script] = &[Script {
    name: "virtual_columns_in_old_and_new",
    steps: &[
        "CREATE TABLE t(id INTEGER PRIMARY KEY, a, v AS (a * 10) VIRTUAL, s AS (a + 1) STORED)",
        "CREATE TABLE lg(m)",
        "CREATE TRIGGER bu BEFORE UPDATE ON t BEGIN \
         INSERT INTO lg VALUES ('b ' || old.v || ' ' || old.s || ' ' || new.v || ' ' || new.s); END",
        "CREATE TRIGGER au AFTER UPDATE ON t BEGIN \
         INSERT INTO lg VALUES ('a ' || old.v || ' ' || old.s || ' ' || new.v || ' ' || new.s); END",
        "INSERT INTO t(id, a) VALUES (1, 1), (2, 2), (3, 3)",
        "UPDATE t SET a = q.n FROM (SELECT 7 AS n) AS q WHERE id = 2",
        "SELECT changes(), * FROM t",
        "SELECT m FROM lg ORDER BY rowid",
        "UPDATE t SET a = q.n + a FROM (SELECT 5 AS n) AS q",
        "SELECT changes(), * FROM t",
        "UPDATE t SET a = q.n FROM (SELECT 7 AS n) AS q WHERE id = 9",
        "SELECT changes(), count(*) FROM lg",
        "SELECT m FROM lg ORDER BY rowid",
    ],
    refused: 0,
}];

const SETUP_ORDERS: [&str; 7] = [
    "PRAGMA foreign_keys = ON",
    "CREATE TABLE cust(id INTEGER PRIMARY KEY, n TEXT)",
    "CREATE TABLE ord(id INTEGER PRIMARY KEY, cust_id INTEGER REFERENCES cust(id), st INTEGER)",
    "CREATE TABLE item(ord_id INTEGER REFERENCES ord(id) ON DELETE CASCADE ON UPDATE CASCADE, q)",
    "INSERT INTO cust VALUES (1, 'a'), (2, 'b'), (3, 'c')",
    "INSERT INTO ord VALUES (10, 1, 0), (20, 2, 0), (30, 2, 0)",
    "INSERT INTO item VALUES (10, 1), (10, 2), (20, 3), (30, 4)",
];

const KEY_WORK: &[Script] = &[
    Script {
        name: "columns_outside_every_key",
        steps: &[
            SETUP_ORDERS[0],
            SETUP_ORDERS[1],
            SETUP_ORDERS[2],
            SETUP_ORDERS[3],
            SETUP_ORDERS[4],
            SETUP_ORDERS[5],
            SETUP_ORDERS[6],
            "UPDATE ord SET st = st + id",
            "SELECT changes(), * FROM ord",
            "UPDATE cust SET n = n || id WHERE id > 1",
            "SELECT changes(), * FROM cust",
            "UPDATE item SET q = q * 10 WHERE ord_id = 10",
            "SELECT changes(), * FROM item",
            "UPDATE ord SET st = (SELECT sum(q) FROM item WHERE ord_id = ord.id)",
            "SELECT changes(), * FROM ord",
            "UPDATE ord SET st = 5 WHERE id = 20 RETURNING *",
            "DELETE FROM item WHERE q > 3 RETURNING q, (SELECT st FROM ord WHERE id = ord_id)",
            "SELECT * FROM item",
        ],
        refused: 0,
    },
    Script {
        name: "assigned_keys",
        steps: &[
            SETUP_ORDERS[0],
            SETUP_ORDERS[1],
            SETUP_ORDERS[2],
            SETUP_ORDERS[3],
            SETUP_ORDERS[4],
            SETUP_ORDERS[5],
            SETUP_ORDERS[6],
            // Child side.
            "UPDATE ord SET cust_id = 9",
            "UPDATE ord SET st = 1, CUST_ID = cust_id + 1",
            "UPDATE ord SET (st, cust_id) = (1, 9) WHERE id = 10",
            "SELECT * FROM ord",
            "UPDATE ord SET cust_id = 3 WHERE id = 10",
            // Parent side, by name and through each spelling of the rowid.
            "UPDATE cust SET id = id + 100",
            // (every order now points at 3, so only 3 is held).
            "UPDATE cust SET rowid = 100 WHERE id = 3",
            "UPDATE cust SET n = 'x', _rowid_ = 100 WHERE id = 3",
            "UPDATE cust SET oid = 100 WHERE id = 3",
            "UPDATE cust SET oid = 100 WHERE id = 1",
            "SELECT * FROM cust",
            // The middle table's key cascades to its children.
            "UPDATE ord SET id = id + 1, st = 7",
            "SELECT * FROM ord",
            "SELECT * FROM item",
            "DELETE FROM ord WHERE cust_id = 3 AND id < 30",
            "SELECT * FROM item",
            "DELETE FROM cust",
            "SELECT count(*) FROM cust",
        ],
        refused: 7,
    },
    Script {
        name: "replace_deletes_a_referenced_row",
        steps: &[
            "PRAGMA foreign_keys = ON",
            "CREATE TABLE p(id INTEGER PRIMARY KEY, u UNIQUE, d UNIQUE ON CONFLICT REPLACE)",
            "INSERT INTO p VALUES (1, 'a', 10), (2, 'b', 20), (3, 'c', 30), (4, 'd', 40)",
            "CREATE TABLE c(x REFERENCES p(id))",
            "INSERT INTO c VALUES (2)",
            "CREATE TABLE e(x REFERENCES p(id) ON DELETE CASCADE)",
            "INSERT INTO e VALUES (1), (3), (4)",
            "UPDATE OR REPLACE p SET u = 'b' WHERE id = 1",
            "UPDATE p SET d = 20 WHERE id = 1",
            "SELECT * FROM p",
            "UPDATE OR REPLACE p SET u = 'c' WHERE id = 1",
            "UPDATE p SET d = 40 WHERE id = 1",
            "SELECT * FROM p",
            "SELECT x FROM e",
        ],
        refused: 2,
    },
    Script {
        name: "broken_before_the_statement",
        steps: &[
            "PRAGMA foreign_keys = OFF",
            "CREATE TABLE p(id INTEGER PRIMARY KEY)",
            "INSERT INTO p VALUES (1)",
            "CREATE TABLE c(x REFERENCES p(id), y REFERENCES p(id), v)",
            "INSERT INTO c VALUES (1, 5, 0), (5, 1, 0)",
            "PRAGMA foreign_keys = ON",
            "UPDATE c SET v = v + 1",
            "SELECT changes(), * FROM c",
            "UPDATE c SET x = 1",
            "SELECT * FROM c",
            "UPDATE c SET y = y",
        ],
        refused: 1,
    },
];

const CHILD_KEYS: &[Script] = &[
    Script {
        name: "many_rows",
        steps: &[
            "PRAGMA foreign_keys = ON",
            "CREATE TABLE p(id INTEGER PRIMARY KEY)",
            "INSERT INTO p VALUES (1), (2), (3)",
            "CREATE TABLE c(k INTEGER REFERENCES p(id), u INTEGER UNIQUE, n INTEGER NOT NULL)",
            "INSERT INTO c VALUES (1, 1, 0), (2, 2, 0), (3, 3, 0)",
            "UPDATE c SET k = 1 + k % 3",
            "SELECT changes(), * FROM c",
            // One bad key takes every row back, wherever it stands.
            "UPDATE c SET k = k + 1, n = 5",
            "UPDATE c SET k = u - 1",
            "UPDATE c SET k = CASE u WHEN 3 THEN 9 ELSE 1 END",
            "SELECT changes(), * FROM c",
            "UPDATE c SET k = NULL WHERE u > 1",
            "UPDATE c SET k = '2' WHERE u < 3 RETURNING k, u",
            "SELECT * FROM c",
            // A failing row takes the others back whatever their keys.
            "UPDATE c SET k = 9, u = 7",
            "UPDATE c SET k = 9, n = NULL",
            "UPDATE OR ROLLBACK c SET k = 3, u = u + 10",
            "UPDATE OR ABORT c SET k = 4, u = u - 10",
            "SELECT * FROM c",
        ],
        refused: 6,
    },
    Script {
        // The key of a row that is skipped or replaced is not checked, the
        // key of a row that stays before a failure is.
        name: "conflict_clauses",
        steps: &[
            "PRAGMA foreign_keys = ON",
            "CREATE TABLE p(id INTEGER PRIMARY KEY)",
            "INSERT INTO p VALUES (1), (2), (3)",
            "CREATE TABLE c(k INTEGER REFERENCES p(id), u INTEGER UNIQUE)",
            "INSERT INTO c VALUES (1, 1), (1, 2), (1, 3)",
            "UPDATE OR IGNORE c SET k = 9, u = 3 WHERE u < 3",
            "UPDATE OR IGNORE c SET k = CASE u WHEN 1 THEN 2 ELSE 9 END, u = 8",
            "SELECT changes(), * FROM c",
            "UPDATE OR IGNORE c SET k = 9",
            "UPDATE OR FAIL c SET k = 3, u = 20",
            "SELECT * FROM c",
            "UPDATE OR FAIL c SET k = 9, u = 21",
            "SELECT * FROM c",
            "UPDATE OR REPLACE c SET k = CASE u WHEN 3 THEN 2 ELSE 9 END, u = 30",
            "SELECT * FROM c",
            "INSERT INTO c VALUES (1, 1), (1, 2)",
            "UPDATE OR REPLACE c SET k = 9, u = 40",
            "SELECT * FROM c",
        ],
        refused: 4,
    },
    Script {
        name: "declared_conflict_clauses",
        steps: &[
            "PRAGMA foreign_keys = ON",
            "CREATE TABLE p(id INTEGER PRIMARY KEY)",
            "INSERT INTO p VALUES (1), (2), (3)",
            "CREATE TABLE ci(k INTEGER REFERENCES p(id), u INTEGER UNIQUE ON CONFLICT IGNORE)",
            "INSERT INTO ci VALUES (1, 1), (1, 2), (1, 3)",
            "UPDATE ci SET k = CASE u WHEN 1 THEN 2 ELSE 9 END, u = 8",
            "SELECT * FROM ci",
            "CREATE TABLE cr(k INTEGER REFERENCES p(id), u INTEGER UNIQUE ON CONFLICT REPLACE)",
            "INSERT INTO cr VALUES (1, 1), (1, 2), (1, 3)",
            "UPDATE cr SET k = CASE u WHEN 3 THEN 2 ELSE 9 END, u = 8",
            "SELECT * FROM cr",
            "CREATE TABLE cn(k INTEGER REFERENCES p(id), n INTEGER NOT NULL ON CONFLICT IGNORE)",
            "INSERT INTO cn VALUES (1, 1), (1, 2), (1, 3)",
            "UPDATE cn SET k = CASE n WHEN 2 THEN 9 ELSE 3 END, n = nullif(n, 2)",
            "SELECT * FROM cn",
            "CREATE TABLE cf(k INTEGER REFERENCES p(id), u INTEGER UNIQUE ON CONFLICT FAIL)",
            "INSERT INTO cf VALUES (1, 1), (1, 2), (1, 3)",
            "UPDATE cf SET k = 2, u = 8",
            "SELECT * FROM cf",
        ],
        refused: 1,
    },
    Script {
        name: "deferred",
        steps: &[
            "PRAGMA foreign_keys = ON",
            "CREATE TABLE p(id INTEGER PRIMARY KEY)",
            "INSERT INTO p VALUES (1), (2)",
            "CREATE TABLE d(k INTEGER REFERENCES p(id) DEFERRABLE INITIALLY DEFERRED, n)",
            "INSERT INTO d VALUES (1, 1), (2, 2)",
            "UPDATE d SET k = k + 8",
            "SELECT * FROM d",
            "BEGIN",
            "UPDATE d SET k = k + 8",
            "COMMIT",
            "UPDATE d SET k = k - 7 WHERE n = 1",
            "COMMIT",
            "UPDATE d SET k = 1 WHERE n = 2",
            "COMMIT",
            "SELECT * FROM d",
        ],
        refused: 3,
    },
    Script {
        // Whatever row holds the key at COMMIT, under whichever primary key
        // and table name.
        name: "deferred_rows_that_move",
        steps: &[
            "PRAGMA foreign_keys = ON",
            "CREATE TABLE p(id INTEGER PRIMARY KEY)",
            "INSERT INTO p VALUES (1), (2)",
            "CREATE TABLE d(k INTEGER REFERENCES p(id) DEFERRABLE INITIALLY DEFERRED, \
             n INTEGER PRIMARY KEY)",
            "INSERT INTO d VALUES (1, 1), (2, 2)",
            "BEGIN",
            "UPDATE d SET k = 9 WHERE n = 1",
            "UPDATE d SET n = 50 WHERE n = 1",
            "COMMIT",
            "UPDATE d SET n = 1 WHERE n = 2",
            "COMMIT",
            "INSERT INTO d VALUES (8, 3)",
            "UPDATE d SET n = n + 100",
            "UPDATE d SET k = 1 WHERE k = 9",
            "COMMIT",
            "ALTER TABLE d RENAME TO e",
            "COMMIT",
            "DELETE FROM e WHERE k = 8",
            "COMMIT",
            "SELECT * FROM e",
            // The parent goes, the child moves.
            "BEGIN",
            "DELETE FROM p WHERE id = 1",
            "UPDATE e SET n = n + 1",
            "COMMIT",
            "INSERT INTO p VALUES (1)",
            "COMMIT",
            "BEGIN",
            "UPDATE p SET id = 7 WHERE id = 1",
            "UPDATE e SET n = n + 1",
            "COMMIT",
            "UPDATE e SET k = 7 WHERE k = 1",
            "COMMIT",
            "SELECT * FROM e",
            // A savepoint takes back the row and its key.
            "BEGIN",
            "SAVEPOINT s",
            "UPDATE e SET k = 9",
            "ROLLBACK TO s",
            "COMMIT",
            // The same for a key that is deferred for one transaction.
            "CREATE TABLE i(k INTEGER REFERENCES p(id), n TEXT PRIMARY KEY)",
            "INSERT INTO i VALUES (2, 'a')",
            "BEGIN",
            "PRAGMA defer_foreign_keys = ON",
            "INSERT INTO i SELECT 9, 'b' UNION ALL SELECT 2, 'c'",
            "UPDATE i SET n = n || 'x'",
            "COMMIT",
            "DROP TABLE i",
            "COMMIT",
            "SELECT count(*) FROM sqlite_schema",
        ],
        refused: 7,
    },
    Script {
        name: "repaired_by_triggers",
        steps: &[
            "PRAGMA foreign_keys = ON",
            "CREATE TABLE p(id INTEGER PRIMARY KEY)",
            "INSERT INTO p VALUES (1), (2)",
            "CREATE TABLE c(id INTEGER PRIMARY KEY, k INTEGER REFERENCES p(id), v)",
            "CREATE TRIGGER fix AFTER INSERT ON c WHEN NEW.v = 'fix' BEGIN \
             UPDATE c SET k = 2 WHERE id = NEW.id; END",
            "CREATE TRIGGER gone AFTER INSERT ON c WHEN NEW.v = 'gone' BEGIN \
             DELETE FROM c WHERE id = NEW.id; END",
            "CREATE TRIGGER moved AFTER INSERT ON c WHEN NEW.v = 'moved' BEGIN \
             UPDATE c SET id = id + 100 WHERE id = NEW.id; END",
            "INSERT INTO c VALUES (1, 9, 'fix')",
            "INSERT INTO c VALUES (2, 9, 'gone'), (3, 8, 'fix'), (4, 1, NULL)",
            "INSERT INTO c VALUES (5, 9, 'moved')",
            "INSERT INTO c VALUES (6, 9, 'fix'), (7, 8, 'moved')",
            "INSERT INTO c VALUES (6, 9, 'fix'), (7, 8, NULL)",
            "SELECT * FROM c",
            "CREATE TRIGGER uf AFTER UPDATE OF v ON c WHEN NEW.v = 'fix' BEGIN \
             UPDATE c SET k = 1 WHERE id = NEW.id; END",
            "UPDATE c SET k = 9, v = 'fix'",
            "SELECT * FROM c",
            "UPDATE c SET k = 9, v = CASE id WHEN 4 THEN 'no' ELSE 'fix' END",
            "SELECT * FROM c",
        ],
        refused: 4,
    },
    Script {
        // More skipped keys than are looked up one by one.
        name: "many_skipped_rows",
        steps: &[
            "PRAGMA foreign_keys = ON",
            "CREATE TABLE p(id INTEGER PRIMARY KEY)",
            "INSERT INTO p VALUES (1), (2)",
            "CREATE TABLE c(k INTEGER REFERENCES p(id), u INTEGER UNIQUE)",
            "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 60) \
             INSERT INTO c SELECT 1, i FROM n",
            "UPDATE OR IGNORE c SET k = 1000 + u, u = 60 WHERE u < 60",
            "UPDATE OR IGNORE c SET k = CASE u WHEN 1 THEN 2 ELSE 1000 + u END, u = 100",
            "SELECT changes(), count(*), sum(k), sum(u) FROM c",
            "UPDATE OR IGNORE c SET k = 1000 + u, u = CASE u WHEN 59 THEN 59 ELSE 60 END",
            "UPDATE OR REPLACE c SET k = CASE u WHEN 60 THEN 2 ELSE 1000 + u END, u = 200",
            "UPDATE OR REPLACE c SET k = 1000 + u, u = 200",
            "SELECT count(*), sum(k), sum(u) FROM c",
        ],
        refused: 2,
    },
    Script {
        // bd-fkgen: a key the row computes, or gets as its rowid.
        name: "generated_and_automatic_keys",
        steps: &[
            "PRAGMA foreign_keys = ON",
            "CREATE TABLE p(id INTEGER PRIMARY KEY)",
            "INSERT INTO p VALUES (1), (2), (5)",
            "CREATE TABLE ar(id INTEGER PRIMARY KEY REFERENCES p(id), v)",
            "INSERT INTO ar(v) VALUES ('one')",
            "INSERT INTO ar(v) VALUES ('two')",
            "INSERT INTO ar(v) VALUES ('three')",
            "INSERT INTO ar VALUES (NULL, 'three')",
            "CREATE TABLE gr(id INTEGER PRIMARY KEY, k AS (id % 4) REFERENCES p(id), v)",
            "INSERT INTO gr(v) VALUES ('one'), ('two')",
            "INSERT INTO gr(v) VALUES ('three')",
            "INSERT INTO gr(v) SELECT 'x' UNION ALL SELECT 'y'",
            "INSERT INTO gr VALUES (5, 'five')",
            "SELECT * FROM ar",
            "SELECT * FROM gr",
            // Computed through another generated column, declared later.
            "CREATE TABLE ch(k INTEGER AS (m) STORED REFERENCES p(id), m AS (j ->> '$.p'), \
             j TEXT, z)",
            "INSERT INTO ch(j) VALUES ('{\"p\":1}'), ('{\"p\":\"2\"}'), ('{\"q\":1}')",
            "INSERT INTO ch(j) VALUES ('{\"p\":1}'), ('{\"p\":3}')",
            "INSERT INTO ch(j) SELECT '{\"p\":4}'",
            "UPDATE ch SET j = '{\"p\":5}' WHERE k = 1",
            "UPDATE ch SET j = '{\"p\":6}' WHERE k = 5",
            "SELECT * FROM ch",
            "DELETE FROM p WHERE id = 5",
            "UPDATE p SET id = 9 WHERE id = 5",
            // A broken key stays out of an UPDATE that does not compute it.
            "PRAGMA foreign_keys = OFF",
            "UPDATE ch SET j = '{\"p\":7}' WHERE k = 5",
            "PRAGMA foreign_keys = ON",
            "UPDATE ch SET z = 1",
            "UPDATE ch SET j = j",
            "UPDATE ch SET j = '{\"p\":2}' WHERE k = 7",
            "SELECT * FROM ch",
            "CREATE TABLE cc(u INTEGER UNIQUE, a INTEGER, k INTEGER AS (a + 0) REFERENCES p(id))",
            "INSERT INTO cc(u, a) VALUES (1, 1), (2, 2)",
            "INSERT OR IGNORE INTO cc(u, a) VALUES (1, 99), (3, 1)",
            "INSERT OR REPLACE INTO cc(u, a) VALUES (1, 99)",
            "INSERT OR REPLACE INTO cc(u, a) VALUES (1, 2)",
            "INSERT INTO cc(u, a) VALUES (2, 1) ON CONFLICT(u) DO UPDATE SET a = 88",
            "INSERT INTO cc(u, a) VALUES (2, 1) ON CONFLICT(u) DO UPDATE SET a = 1",
            "UPDATE OR IGNORE cc SET a = 66, u = 1 WHERE u = 2",
            "BEGIN",
            "PRAGMA defer_foreign_keys = ON",
            "INSERT INTO cc(u, a) VALUES (10, 44)",
            "COMMIT",
            "UPDATE cc SET u = 11 WHERE u = 10",
            "COMMIT",
            "UPDATE cc SET a = 1 WHERE u = 11",
            "COMMIT",
            "SELECT * FROM cc",
            "CREATE TABLE wr(n TEXT PRIMARY KEY, a INTEGER, \
             k INTEGER AS (a * 1) STORED REFERENCES p(id)) WITHOUT ROWID",
            "INSERT INTO wr(n, a) VALUES ('a', 1), ('b', 2)",
            "INSERT INTO wr(n, a) VALUES ('c', 3)",
            "UPDATE wr SET a = 9",
            "UPDATE wr SET a = '2'",
            "SELECT * FROM wr",
        ],
        refused: 16,
    },
    Script {
        // bd-fkgen: rowids given out by one statement or by a trigger, and
        // computed keys that wait for COMMIT.
        name: "automatic_keys_in_batches_and_deferred",
        steps: &[
            "PRAGMA foreign_keys = ON",
            "CREATE TABLE p(id INTEGER PRIMARY KEY, v)",
            "INSERT INTO p VALUES (1, 'a'), (2, 'b'), (3, 'c')",
            "CREATE TABLE ar(id INTEGER PRIMARY KEY REFERENCES p(id), v)",
            "INSERT INTO ar(v) VALUES ('one'), ('two')",
            "INSERT INTO ar(v) VALUES ('three'), ('four')",
            "INSERT INTO ar(id, v) VALUES (NULL, 'three'), (NULL, 'four')",
            "INSERT INTO ar(id, v) VALUES (NULL, 'three')",
            "INSERT OR IGNORE INTO ar(v) VALUES ('four')",
            "INSERT INTO ar DEFAULT VALUES",
            "SELECT * FROM ar",
            "CREATE TABLE tr(id INTEGER PRIMARY KEY REFERENCES p(id), v)",
            "CREATE TABLE lg(x)",
            "CREATE TRIGGER ta AFTER INSERT ON lg BEGIN INSERT INTO tr(v) VALUES (new.x); END",
            "INSERT INTO lg VALUES ('a'), ('b'), ('c')",
            "INSERT INTO lg VALUES ('d')",
            "SELECT * FROM tr",
            "SELECT count(*) FROM lg",
            "CREATE TABLE dk(a INTEGER, \
             k AS (a + 0) REFERENCES p(id) DEFERRABLE INITIALLY DEFERRED)",
            "INSERT INTO dk(a) VALUES (44)",
            "BEGIN",
            "INSERT INTO dk(a) VALUES (7)",
            "COMMIT",
            "UPDATE dk SET a = 1",
            "COMMIT",
            "BEGIN",
            "INSERT INTO dk(a) VALUES (8), (1)",
            "DELETE FROM dk WHERE a = 8",
            "COMMIT",
            "BEGIN",
            "UPDATE dk SET a = 9",
            "COMMIT",
            "INSERT INTO p VALUES (9, 'i')",
            "COMMIT",
            "SELECT * FROM dk",
            "CREATE TABLE da(id INTEGER PRIMARY KEY REFERENCES p(id) \
             DEFERRABLE INITIALLY DEFERRED, v)",
            "BEGIN",
            "INSERT INTO da(v) VALUES (1), (2), (3), (4)",
            "COMMIT",
            "INSERT INTO p VALUES (4, 'd')",
            "COMMIT",
            "BEGIN",
            "INSERT INTO da(v) VALUES (5)",
            "COMMIT",
            "UPDATE da SET id = 9 WHERE id = 5",
            "COMMIT",
            "SELECT * FROM da",
            "PRAGMA foreign_key_check",
        ],
        refused: 10,
    },
    Script {
        // bd-fkgen: a parent key follows the columns it is computed from.
        name: "generated_parent_keys",
        steps: &[
            "PRAGMA foreign_keys = ON",
            "CREATE TABLE gp(a INTEGER, k INTEGER AS (a + 100) UNIQUE, z)",
            "INSERT INTO gp(a) VALUES (1), (2), (3), (4)",
            "CREATE TABLE c1(x INTEGER REFERENCES gp(k) ON UPDATE CASCADE ON DELETE SET NULL)",
            "CREATE TABLE c2(x INTEGER REFERENCES gp(k))",
            "INSERT INTO c1 VALUES (101), (102), (104)",
            "INSERT INTO c2 VALUES (103)",
            "UPDATE gp SET a = a + 10 WHERE a IN (1, 2)",
            "UPDATE gp SET z = 5",
            "UPDATE gp SET a = 20 WHERE a = 3",
            "DELETE FROM gp WHERE a = 3",
            "DELETE FROM gp WHERE a = 4",
            "INSERT OR REPLACE INTO gp(a) VALUES (3)",
            "INSERT INTO gp(a) VALUES (11) ON CONFLICT(k) DO UPDATE SET a = 31",
            "INSERT INTO gp(a) VALUES (3) ON CONFLICT(k) DO UPDATE SET a = 33",
            "SELECT * FROM gp",
            "SELECT * FROM c1",
            "SELECT * FROM c2",
        ],
        refused: 3,
    },
    Script {
        name: "shapes_of_tables",
        steps: &[
            "PRAGMA foreign_keys = ON",
            // The parent row can be the row itself, or one the statement
            // changes as well.
            "CREATE TABLE s(id INTEGER PRIMARY KEY, up INTEGER REFERENCES s(id))",
            "INSERT INTO s VALUES (1, 1), (2, 1), (3, 2)",
            "UPDATE s SET up = id",
            "UPDATE s SET up = id + 1",
            "UPDATE s SET up = 4 - id",
            "SELECT * FROM s",
            "UPDATE s SET id = id + 10, up = id + 10",
            "SELECT * FROM s",
            // A key of two columns counts once both have values.
            "CREATE TABLE pp(a, b TEXT COLLATE NOCASE, UNIQUE(a, b))",
            "INSERT INTO pp VALUES (1, 'x'), (2, 'y')",
            "CREATE TABLE cc(a, b, v, FOREIGN KEY(a, b) REFERENCES pp(a, b))",
            "INSERT INTO cc VALUES (1, 'x', 1), (2, 'y', 2), (NULL, 'z', 3)",
            "UPDATE cc SET b = upper(b)",
            "UPDATE cc SET a = 1",
            "UPDATE cc SET a = NULL, b = b || 'q' WHERE v > 1",
            "UPDATE cc SET a = v, b = CASE v WHEN 1 THEN 'x' WHEN 2 THEN 'Y' END",
            "SELECT * FROM cc",
            // The child key is the primary key.
            "CREATE TABLE ck(id INTEGER PRIMARY KEY REFERENCES s(id), v)",
            "INSERT INTO ck VALUES (11, 'a'), (12, 'b')",
            "UPDATE ck SET id = 24 - id",
            "UPDATE ck SET id = id + 1",
            "UPDATE ck SET id = id + 1 WHERE id = 12",
            "UPDATE ck SET rowid = rowid + 1 WHERE id = 13",
            "SELECT * FROM ck",
            "CREATE TABLE w(a TEXT PRIMARY KEY, k INTEGER REFERENCES s(id)) WITHOUT ROWID",
            "INSERT INTO w VALUES ('m', 11), ('n', 12)",
            "UPDATE w SET k = k + 1",
            "UPDATE w SET k = k + 1",
            "SELECT * FROM w",
            // Two children in one row, one of them left alone.
            "CREATE TABLE two(x REFERENCES s(id), y REFERENCES s(id))",
            "INSERT INTO two VALUES (11, 12), (12, 13)",
            "UPDATE two SET x = y, y = x",
            "UPDATE two SET x = x + 1",
            "SELECT * FROM two",
        ],
        refused: 7,
    },
];

const STORED_DEFAULTS: &[Script] = &[
    Script {
        name: "defaults_reach_triggers_and_upserts",
        steps: &[
            "CREATE TABLE log(w, a, b, c, s, v)",
            "CREATE TABLE t(a INTEGER PRIMARY KEY, b NOT NULL DEFAULT 5, \
             c TEXT NOT NULL DEFAULT 7, s AS (b * 2) STORED, v AS (c || typeof(c)))",
            "CREATE TRIGGER t_bi BEFORE INSERT ON t BEGIN \
             INSERT INTO log VALUES ('bi', new.a, new.b, new.c, new.s, new.v); END",
            "CREATE TRIGGER t_ai AFTER INSERT ON t BEGIN \
             INSERT INTO log VALUES ('ai', new.a, new.b, new.c, new.s, new.v); END",
            "CREATE TRIGGER t_bu BEFORE UPDATE ON t BEGIN \
             INSERT INTO log VALUES ('bu', new.a, new.b, new.c, new.s, old.b); END",
            "CREATE TRIGGER t_au AFTER UPDATE ON t BEGIN \
             INSERT INTO log VALUES ('au', new.a, new.b, new.c, new.s, new.v || old.b); END",
            "INSERT OR REPLACE INTO t(a, b, c) VALUES (1, NULL, NULL)",
            "INSERT OR REPLACE INTO t(a, b, c) VALUES (2, 3, NULL), (NULL, NULL, 'x')",
            "INSERT OR REPLACE INTO t(a, b) SELECT a + 10, NULL FROM t WHERE a < 3",
            "INSERT OR REPLACE INTO t(a, b) VALUES (20, NULL) RETURNING a, b, c, s, v",
            "INSERT INTO t(a, b) VALUES (21, NULL)",
            "INSERT OR IGNORE INTO t(a, b) VALUES (22, NULL)",
            "UPDATE OR REPLACE t SET b = NULL WHERE a = 2",
            "UPDATE OR REPLACE t SET b = NULL, c = a WHERE a > 10",
            "UPDATE OR REPLACE t SET c = NULL WHERE a = 1 RETURNING a, b, c, s, v",
            "UPDATE OR REPLACE t SET c = q.n FROM (SELECT NULL AS n) AS q WHERE a = 3",
            "UPDATE t SET c = NULL",
            "SELECT * FROM t",
            "SELECT rowid, * FROM log",
            // One AFTER INSERT trigger and no generated column: a statement
            // of many rows replays one compiled row.
            "DELETE FROM log",
            "CREATE TABLE plain(a INTEGER PRIMARY KEY, b NOT NULL DEFAULT 5, c)",
            "CREATE TRIGGER plain_ai AFTER INSERT ON plain BEGIN \
             INSERT INTO log(w, a, b, c) VALUES ('ai', new.a, new.b, new.c); END",
            "INSERT OR REPLACE INTO plain SELECT a, nullif(a % 3, 0), c FROM t",
            "INSERT OR REPLACE INTO plain VALUES (30, NULL, 0), (31, 1, NULL), (32, NULL, NULL)",
            "SELECT * FROM plain",
            "SELECT rowid, * FROM log",
            // The column's own clause, and the statements that override it.
            "DELETE FROM log",
            "CREATE TABLE own(a INTEGER PRIMARY KEY, b NOT NULL ON CONFLICT REPLACE DEFAULT 5, \
             s AS (b + 1) STORED)",
            "CREATE TRIGGER own_ai AFTER INSERT ON own BEGIN \
             INSERT INTO log(w, a, b, s) VALUES ('ai', new.a, new.b, new.s); END",
            "CREATE TRIGGER own_au AFTER UPDATE ON own BEGIN \
             INSERT INTO log(w, a, b, s) VALUES ('au', new.a, new.b, new.s); END",
            "INSERT INTO own(a, b) VALUES (1, NULL), (2, 2)",
            "UPDATE own SET b = NULL",
            "INSERT OR ABORT INTO own(a, b) VALUES (3, NULL)",
            "UPDATE OR FAIL own SET b = NULL",
            "INSERT INTO own(a, b) VALUES (2, 6) ON CONFLICT(a) DO UPDATE SET b = NULL",
            "INSERT INTO own(a, b) VALUES (2, NULL) ON CONFLICT(a) DO UPDATE SET b = excluded.b + 1",
            "SELECT * FROM own",
            "SELECT rowid, * FROM log",
            // The conflict an upsert finds is the DEFAULT's.
            "DELETE FROM log",
            "CREATE TABLE u(a INTEGER PRIMARY KEY, b NOT NULL DEFAULT 5 UNIQUE, n DEFAULT '')",
            "CREATE TRIGGER u_ai AFTER INSERT ON u BEGIN \
             INSERT INTO log(w, a, b, c) VALUES ('ai', new.a, new.b, new.n); END",
            "CREATE TRIGGER u_au AFTER UPDATE ON u BEGIN \
             INSERT INTO log(w, a, b, c) VALUES ('au', new.a, new.b, new.n); END",
            "INSERT INTO u(a, b) VALUES (1, 5), (2, 6)",
            "INSERT OR REPLACE INTO u(a, b) VALUES (3, NULL) \
             ON CONFLICT(b) DO UPDATE SET n = n || excluded.b",
            "INSERT OR REPLACE INTO u(a, b) VALUES (4, NULL) ON CONFLICT(b) DO NOTHING",
            "SELECT * FROM u",
            "SELECT rowid, * FROM log",
            "CREATE TEMP TABLE tu(a INTEGER PRIMARY KEY, b NOT NULL DEFAULT 5 UNIQUE, n DEFAULT '')",
            "INSERT INTO tu(a, b) VALUES (1, 5), (2, 6)",
            "INSERT OR REPLACE INTO tu(a, b) VALUES (3, NULL) \
             ON CONFLICT(b) DO UPDATE SET n = n || excluded.b",
            "INSERT OR REPLACE INTO tu(a, b) VALUES (4, NULL) ON CONFLICT(b) DO NOTHING",
            "INSERT OR REPLACE INTO tu(a, b) VALUES (7, NULL) ON CONFLICT(a) DO NOTHING",
            "SELECT * FROM tu",
            // A trigger's INSERT takes over the clause of the statement.
            "DELETE FROM log",
            "CREATE TABLE outer_t(a)",
            "CREATE TRIGGER outer_ai AFTER INSERT ON outer_t BEGIN \
             INSERT INTO plain VALUES (new.a, NULL, 'inner'); END",
            "INSERT OR REPLACE INTO outer_t VALUES (40), (41)",
            "INSERT INTO outer_t VALUES (42)",
            "SELECT rowid, * FROM log",
            "SELECT * FROM plain WHERE a >= 40",
            "CREATE TABLE wr(a NOT NULL DEFAULT 1, b DEFAULT 4, c, s AS (a || b), \
             PRIMARY KEY (b, a)) WITHOUT ROWID",
            "CREATE TRIGGER wr_ai AFTER INSERT ON wr BEGIN \
             INSERT INTO log(w, a, b, c, s) VALUES ('ai', new.a, new.b, new.c, new.s); END",
            "CREATE TRIGGER wr_au AFTER UPDATE ON wr BEGIN \
             INSERT INTO log(w, a, b, c, s) VALUES ('au', new.a, new.b, new.c, new.s); END",
            "INSERT OR REPLACE INTO wr VALUES (NULL, NULL, 1), (2, NULL, 2)",
            "UPDATE OR REPLACE wr SET a = NULL, c = 3 WHERE a = 2",
            "SELECT * FROM wr",
            "SELECT rowid, * FROM log",
            // A random DEFAULT is evaluated once.
            "CREATE TABLE r(id TEXT NOT NULL DEFAULT (hex(randomblob(8))), v)",
            "CREATE TABLE rlog(id, w)",
            "CREATE TRIGGER r_ai AFTER INSERT ON r BEGIN INSERT INTO rlog VALUES (new.id, 'i'); END",
            "CREATE TRIGGER r_au AFTER UPDATE ON r BEGIN INSERT INTO rlog VALUES (new.id, 'u'); END",
            "INSERT OR REPLACE INTO r VALUES (NULL, 1)",
            "INSERT OR REPLACE INTO r VALUES (NULL, 2), ('given', 3), (NULL, 4)",
            "SELECT r.v, w, length(id) FROM r JOIN rlog USING (id) ORDER BY 1",
            "UPDATE OR REPLACE r SET id = NULL",
            "SELECT r.v, w, length(id) FROM r JOIN rlog USING (id) ORDER BY 1",
            "SELECT count(*) FROM rlog",
        ],
        refused: 6,
    },
    Script {
        name: "defaults_as_keys",
        steps: &[
            "PRAGMA foreign_keys = ON",
            "CREATE TABLE p(id INTEGER PRIMARY KEY, v)",
            "INSERT INTO p VALUES (1, 'a'), (2, 'b')",
            "CREATE TABLE c(id INTEGER PRIMARY KEY, k NOT NULL DEFAULT 9 REFERENCES p(id), v)",
            "INSERT OR REPLACE INTO c VALUES (1, NULL, 0)",
            "INSERT OR REPLACE INTO c VALUES (1, 1, 0), (2, NULL, 0)",
            "INSERT OR REPLACE INTO c SELECT id, NULL, v FROM p",
            "INSERT OR REPLACE INTO c VALUES (1, 1, 0), (2, 2, 0)",
            "UPDATE OR REPLACE c SET k = NULL WHERE id = 1",
            "UPDATE OR REPLACE c SET k = NULL",
            "INSERT INTO p VALUES (9, 'i')",
            "INSERT OR REPLACE INTO c VALUES (3, NULL, 0)",
            "UPDATE OR REPLACE c SET k = NULL WHERE id = 1",
            "DELETE FROM p WHERE id = 9",
            "SELECT * FROM c",
            // The column's own clause.
            "CREATE TABLE d(id INTEGER PRIMARY KEY, \
             k NOT NULL ON CONFLICT REPLACE DEFAULT 8 REFERENCES p(id))",
            "INSERT INTO d VALUES (1, NULL)",
            "INSERT INTO d VALUES (1, 1), (2, NULL)",
            "INSERT INTO d VALUES (1, 1)",
            "UPDATE d SET k = NULL",
            "INSERT OR ABORT INTO d VALUES (3, NULL)",
            "INSERT INTO d VALUES (1, 2) ON CONFLICT(id) DO UPDATE SET k = NULL",
            "INSERT INTO d VALUES (4, NULL) ON CONFLICT(id) DO UPDATE SET k = 1",
            "SELECT * FROM d",
            // A deferred key, and one that a generated column computes.
            "CREATE TABLE e(id INTEGER PRIMARY KEY, \
             k NOT NULL DEFAULT 7 REFERENCES p(id) DEFERRABLE INITIALLY DEFERRED)",
            "BEGIN",
            "INSERT OR REPLACE INTO e VALUES (1, NULL)",
            "COMMIT",
            "INSERT INTO p VALUES (7, 'g')",
            "COMMIT",
            "CREATE TABLE g(id INTEGER PRIMARY KEY, a NOT NULL DEFAULT 5, \
             k AS (a + 1) STORED REFERENCES p(id))",
            "INSERT OR REPLACE INTO g(a) VALUES (NULL)",
            "INSERT OR REPLACE INTO g(a) VALUES (1)",
            "UPDATE OR REPLACE g SET a = NULL",
            "SELECT * FROM g",
            // The DEFAULT is a parent key.
            "CREATE TABLE pp(id INTEGER PRIMARY KEY, k INTEGER NOT NULL DEFAULT 50 UNIQUE)",
            "CREATE TABLE cc(k INTEGER REFERENCES pp(k) ON UPDATE CASCADE)",
            "INSERT INTO pp VALUES (1, 10), (2, 20)",
            "INSERT INTO cc VALUES (10), (20)",
            "UPDATE OR REPLACE pp SET k = NULL WHERE id = 1",
            "SELECT * FROM cc",
            "INSERT OR REPLACE INTO pp VALUES (3, NULL)",
            "UPDATE OR REPLACE pp SET k = NULL WHERE id = 2",
            "SELECT * FROM pp",
            "SELECT * FROM cc",
            "SELECT * FROM pragma_foreign_key_check",
        ],
        refused: 15,
    },
];

/// Cascades below cascades: which rows go, in which order the actions run (a
/// RESTRICT child may have gone before its parent is reached), and what is
/// left when one of them fails.
const CASCADES: &[Script] = &[
    Script {
        name: "tree",
        refused: 0,
        steps: &[
            "PRAGMA foreign_keys = ON",
            "CREATE TABLE n(id INTEGER PRIMARY KEY, up INT REFERENCES n(id) ON DELETE CASCADE)",
            "CREATE INDEX nu ON n(up)",
            "WITH RECURSIVE c(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM c WHERE i < 200) \
             INSERT INTO n SELECT i, nullif(i / 2, 0) FROM c",
            "DELETE FROM n WHERE id = 3",
            "SELECT changes(), total_changes(), last_insert_rowid()",
            "SELECT count(*), sum(id) FROM n",
            "DELETE FROM n WHERE id IN (4, 5, 9, 40) RETURNING id",
            "SELECT count(*), sum(id) FROM n",
            "UPDATE n SET up = 1 WHERE id = 1",
            "DELETE FROM n WHERE id = 1",
            "SELECT count(*) FROM n",
            "PRAGMA foreign_key_check",
            "PRAGMA integrity_check",
        ],
    },
    Script {
        name: "order",
        refused: 1,
        steps: &[
            "PRAGMA foreign_keys = ON",
            "CREATE TABLE p(id INTEGER PRIMARY KEY)",
            "CREATE TABLE a(id INTEGER PRIMARY KEY, p REFERENCES p(id) ON DELETE CASCADE)",
            "CREATE TABLE b(id INTEGER PRIMARY KEY, p REFERENCES p(id) ON DELETE CASCADE, \
             a REFERENCES a(id) ON DELETE RESTRICT)",
            "CREATE TABLE c(id INTEGER PRIMARY KEY, a REFERENCES a(id) ON DELETE CASCADE, \
             b REFERENCES b(id) ON DELETE SET NULL)",
            "INSERT INTO p VALUES (1), (2)",
            "INSERT INTO a VALUES (10, 1), (11, 1), (20, 2)",
            "INSERT INTO b VALUES (100, 1, 10), (101, 1, 11), (200, 1, 20)",
            "INSERT INTO c VALUES (1, 10, 100), (2, 20, 101), (3, 20, 200)",
            "DELETE FROM p WHERE id = 1",
            "SELECT 'a', * FROM a",
            "SELECT 'b', * FROM b",
            "SELECT 'c', * FROM c",
            "INSERT INTO b VALUES (201, NULL, 20)",
            "DELETE FROM p WHERE id = 2",
            "SELECT 'p', * FROM p",
            "SELECT 'a', * FROM a",
            "SELECT 'c', * FROM c",
        ],
    },
    Script {
        name: "mixed",
        refused: 1,
        steps: &[
            "PRAGMA foreign_keys = ON",
            "CREATE TABLE log(what, id)",
            "CREATE TABLE p(k TEXT PRIMARY KEY, up REFERENCES p(k) ON DELETE CASCADE) WITHOUT ROWID",
            "CREATE TABLE q(k TEXT COLLATE NOCASE UNIQUE REFERENCES p(k) ON DELETE CASCADE, v)",
            "CREATE TABLE r(v CHECK (v <> 'bad'), k DEFAULT 'root' REFERENCES q(k) ON DELETE SET DEFAULT)",
            "CREATE TABLE t(k REFERENCES q(k) ON DELETE CASCADE, z REFERENCES t(z) ON DELETE CASCADE, UNIQUE (z))",
            "CREATE TRIGGER td BEFORE DELETE ON t BEGIN INSERT INTO log VALUES ('t', old.z); END",
            "CREATE TRIGGER ru AFTER UPDATE ON r BEGIN INSERT INTO log VALUES ('r', new.k); END",
            "INSERT INTO p VALUES ('root', NULL), ('a', 'root'), ('b', 'a'), ('c', 'b'), ('d', 'b')",
            "INSERT INTO q VALUES ('root', 1), ('b', 2), ('c', 3)",
            "INSERT INTO q VALUES ('D', 4)",
            "INSERT INTO q SELECT 'd', 5",
            "INSERT INTO r VALUES (1, 'c'), (2, 'b'), (3, 'C')",
            "INSERT INTO t VALUES ('c', 7), ('b', 8), (NULL, 9)",
            "DELETE FROM p WHERE k = 'a'",
            "SELECT * FROM p ORDER BY k",
            "SELECT * FROM q ORDER BY v",
            "SELECT * FROM r ORDER BY v",
            "SELECT * FROM t ORDER BY z",
            "SELECT * FROM log",
            "SELECT changes(), total_changes()",
            "PRAGMA foreign_key_check",
        ],
    },
    Script {
        name: "failing",
        refused: 2,
        steps: &[
            "PRAGMA foreign_keys = ON",
            "CREATE TABLE n(id INTEGER PRIMARY KEY, up INT REFERENCES n(id) ON DELETE CASCADE)",
            "CREATE TABLE leaf(n REFERENCES n(id) ON DELETE RESTRICT)",
            "INSERT INTO n VALUES (1, NULL), (2, 1), (3, 2), (4, 3), (5, 4)",
            "INSERT INTO leaf VALUES (5)",
            "DELETE FROM n WHERE id = 1",
            "SELECT * FROM n",
            "BEGIN",
            "DELETE FROM n WHERE id = 2",
            "SELECT count(*) FROM n",
            "DELETE FROM leaf",
            "INSERT OR REPLACE INTO n VALUES (3, NULL)",
            "SELECT * FROM n",
            "DELETE FROM n WHERE id = 1",
            "COMMIT",
            "SELECT * FROM n",
        ],
    },
];

/// bd-wrign: a BEFORE DELETE trigger that skips one row leaves the others to
/// go. On a WITHOUT ROWID table the whole DELETE stopped at the skipped row
/// and reported success with every row still there.
const SKIPPED_ROWS: &[Script] = &[Script {
    name: "a row the trigger skips",
    refused: 0,
    steps: &[
        "CREATE TABLE r(id INT PRIMARY KEY, a UNIQUE, b)",
        "CREATE TABLE w(id INT PRIMARY KEY, a UNIQUE, b) WITHOUT ROWID",
        "CREATE TABLE k(a TEXT COLLATE NOCASE, b REAL, c, PRIMARY KEY (b DESC, a)) WITHOUT ROWID",
        "CREATE TEMP TABLE tw(id INT PRIMARY KEY, a UNIQUE, b) WITHOUT ROWID",
        "CREATE TRIGGER rd BEFORE DELETE ON r WHEN old.a = 'c' BEGIN SELECT RAISE(IGNORE); END",
        "CREATE TRIGGER wd BEFORE DELETE ON w WHEN old.a = 'c' BEGIN SELECT RAISE(IGNORE); END",
        "CREATE TRIGGER kd BEFORE DELETE ON k WHEN old.c > 7 BEGIN SELECT RAISE(IGNORE); END",
        "CREATE TEMP TRIGGER twd BEFORE DELETE ON tw WHEN old.a = 'c' BEGIN SELECT RAISE(IGNORE); END",
        "INSERT INTO r VALUES (1, 'b', 'x'), (4, 'c', 'y'), (9, 'd', 'z'), (10, 'e', NULL)",
        "INSERT INTO w SELECT * FROM r",
        "INSERT INTO tw SELECT * FROM r",
        "INSERT INTO k VALUES ('x', 1, 1), ('X', 2.5, 8), ('y', 2.5, 3), ('z', -1, 9), ('q', -1, 0)",
        "DELETE FROM r WHERE id < 10 RETURNING id",
        "DELETE FROM w WHERE id < 10 RETURNING id",
        "DELETE FROM tw WHERE id < 10",
        "DELETE FROM k WHERE b < 2",
        "SELECT *, changes() FROM r",
        "SELECT * FROM w",
        "SELECT * FROM tw",
        "SELECT * FROM k",
        "DELETE FROM r",
        "DELETE FROM w",
        "DELETE FROM k",
        "SELECT changes(), total_changes()",
        "DELETE FROM tw WHERE a IN (SELECT a FROM tw)",
        "SELECT * FROM r",
        "SELECT * FROM w",
        "SELECT * FROM k",
        "SELECT * FROM tw",
    ],
}];

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn render_f(value: &SqliteValue) -> String {
    match value {
        SqliteValue::Null => "NULL".to_owned(),
        SqliteValue::Integer(n) => n.to_string(),
        SqliteValue::Float(f) => format!("{f:?}"),
        SqliteValue::Text(text) => format!("'{text}'"),
        SqliteValue::Blob(bytes) => format!("x'{}'", hex(bytes)),
    }
}

fn render_r(value: ValueRef<'_>) -> String {
    match value {
        ValueRef::Null => "NULL".to_owned(),
        ValueRef::Integer(n) => n.to_string(),
        ValueRef::Real(f) => format!("{f:?}"),
        ValueRef::Text(bytes) => format!("'{}'", String::from_utf8_lossy(bytes)),
        ValueRef::Blob(bytes) => format!("x'{}'", hex(bytes)),
    }
}

fn returns_rows(sql: &str) -> bool {
    sql.starts_with("SELECT") || sql.contains(" RETURNING ")
}

fn stock_step(conn: &rusqlite::Connection, sql: &str) -> Rows {
    let run = || -> rusqlite::Result<Vec<Vec<String>>> {
        if !returns_rows(sql) {
            return conn.execute_batch(sql).map(|()| Vec::new());
        }
        let mut statement = conn.prepare(sql)?;
        let width = statement.column_count();
        let mut rows = statement.query([])?;
        let mut out = Vec::new();
        while let Some(row) = rows.next()? {
            out.push(
                (0..width)
                    .map(|i| render_r(row.get_ref_unwrap(i)))
                    .collect(),
            );
        }
        Ok(out)
    };
    run().map_err(|error| match error {
        rusqlite::Error::SqliteFailure(_, Some(message))
        | rusqlite::Error::SqlInputError { msg: message, .. } => message,
        other => other.to_string(),
    })
}

async fn frank_step(conn: &Connection, sql: &str, prepared: bool) -> Rows {
    let result = match (prepared && !sql.starts_with("PRAGMA"), returns_rows(sql)) {
        (false, true) => conn.query(sql).await,
        (false, false) => conn.execute(sql).await.map(|_| Vec::new()),
        (true, rows) => match conn.prepare(sql).await {
            Ok(statement) if rows => statement.query().await,
            Ok(statement) => statement.execute().await.map(|_| Vec::new()),
            Err(error) => Err(error),
        },
    };
    result
        .map(|rows| {
            rows.iter()
                .map(|row| row.values().iter().map(render_f).collect())
                .collect()
        })
        .map_err(|error| error.to_string())
}

/// Run every script in both engines and list each step that answers
/// differently.
fn assert_scripts_match_stock(scripts: &[Script]) {
    let dir = tempfile::tempdir().unwrap();
    let mut diffs = Vec::new();
    asupersync::test_utils::run_test(|| async {
        for script in scripts {
            let stock = rusqlite::Connection::open_in_memory().unwrap();
            stock.execute_batch("PRAGMA foreign_keys = OFF").unwrap();
            let expected: Vec<Rows> = script
                .steps
                .iter()
                .map(|sql| stock_step(&stock, sql))
                .collect();
            let refused = expected.iter().filter(|step| step.is_err()).count();
            assert_eq!(
                refused, script.refused,
                "{}: stock's refusals moved: {expected:?}",
                script.name
            );
            for (target, prepared) in [
                (":memory:".to_owned(), false),
                (":memory:".to_owned(), true),
                (
                    format!("{}/{}-0.db", dir.path().display(), script.name),
                    false,
                ),
                (
                    format!("{}/{}-1.db", dir.path().display(), script.name),
                    true,
                ),
            ] {
                let conn = Connection::open(&target).await.unwrap();
                for (sql, expected) in script.steps.iter().zip(&expected) {
                    let got = frank_step(&conn, sql, prepared).await;
                    if got != *expected {
                        diffs.push(format!(
                            "{} (file {}, prepared {prepared}) `{sql}`:\n  fsqlite {got:?}\n  stock   {expected:?}",
                            script.name,
                            target != ":memory:",
                        ));
                    }
                }
            }
        }
    });
    assert!(
        diffs.is_empty(),
        "{} difference(s) from stock:\n{}",
        diffs.len(),
        diffs.join("\n")
    );
}

#[test]
fn one_row_updates_from_a_join_show_triggers_the_whole_row() {
    assert_scripts_match_stock(ONE_ROW_FROM);
}

#[test]
fn set_values_read_the_rowid_like_stock() {
    assert_scripts_match_stock(ROWID_IN_SET);
}

#[test]
fn updates_do_the_foreign_key_work_stock_does() {
    assert_scripts_match_stock(KEY_WORK);
}

#[test]
fn child_keys_are_checked_as_stock_checks_them() {
    assert_scripts_match_stock(CHILD_KEYS);
}

#[test]
fn defaults_stored_for_nulls_reach_triggers_keys_and_upserts() {
    assert_scripts_match_stock(STORED_DEFAULTS);
}

/// Strict mode refuses the row-by-row lane, so it tells the lanes apart: an
/// UPDATE of many rows runs as one program when it assigns no key or child
/// keys only, on tables with keys on both sides. One that assigns a referenced
/// key does not.
#[test]
fn an_update_that_assigns_no_parent_key_runs_as_one_program() {
    asupersync::test_utils::run_test(|| async {
        let conn = Connection::open(":memory:").await.unwrap();
        for sql in SETUP_ORDERS {
            conn.execute(sql).await.unwrap();
        }
        conn.execute("PRAGMA fsqlite.parity_cert_strict = ON")
            .await
            .unwrap();
        for sql in [
            "UPDATE ord SET st = st + 1",
            "UPDATE item SET q = q + 1 WHERE q > 1",
            "UPDATE cust SET n = n || 'x'",
            "UPDATE ord SET cust_id = 3",
            "UPDATE ord SET cust_id = 1 + st % 3, st = 0",
            "UPDATE OR IGNORE ord SET cust_id = 2",
        ] {
            let changed = conn.execute(sql).await;
            assert_eq!(
                changed.unwrap_or_else(|error| panic!("`{sql}`: {error}")),
                3
            );
        }
        for sql in [
            "UPDATE ord SET id = id + 100",
            "UPDATE ord SET id = id + 100, cust_id = 3",
        ] {
            let keyed = conn.execute(sql).await;
            assert!(
                keyed.is_err(),
                "`{sql}`: strict mode no longer tells the lanes apart: {keyed:?}"
            );
        }
    });
}

#[test]
fn a_row_a_trigger_skips_stays_and_the_others_go() {
    assert_scripts_match_stock(SKIPPED_ROWS);
}

#[test]
fn cascades_below_cascades_run_in_stocks_order() {
    assert_scripts_match_stock(CASCADES);
}

/// A chain of replies as long as stock deletes, on a thread of 2 MiB, and one
/// too long for it: refused, with every row still there.
#[test]
fn a_cascade_goes_as_deep_as_stocks() {
    const SETUP: [&str; 2] = [
        "PRAGMA foreign_keys = ON",
        "CREATE TABLE n(id INTEGER PRIMARY KEY, up INT REFERENCES n(id) ON DELETE CASCADE)",
    ];
    const DELETE: &str = "DELETE FROM n WHERE id = 1";
    const LEFT: &str = "SELECT count(*) FROM n";
    for (rows, refused) in [(1000, false), (1002, true)] {
        let fill = format!(
            "WITH RECURSIVE c(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM c WHERE i < {rows}) \
             INSERT INTO n SELECT i, nullif(i - 1, 0) FROM c"
        );
        let stock = rusqlite::Connection::open_in_memory().unwrap();
        for sql in SETUP.into_iter().chain([fill.as_str()]) {
            stock.execute_batch(sql).unwrap();
        }
        let expected = [DELETE, LEFT].map(|sql| stock_step(&stock, sql));
        assert_eq!(expected[0].is_err(), refused, "{expected:?}");
        let got = std::thread::Builder::new()
            .stack_size(2 * 1024 * 1024)
            .spawn(move || {
                let mut got = Vec::new();
                asupersync::test_utils::run_test(|| async {
                    let conn = Connection::open(":memory:").await.unwrap();
                    for sql in SETUP.into_iter().chain([fill.as_str()]) {
                        conn.execute(sql).await.unwrap();
                    }
                    for sql in [DELETE, LEFT] {
                        got.push(frank_step(&conn, sql, false).await);
                    }
                });
                got
            })
            .unwrap()
            .join()
            .unwrap();
        assert_eq!(got, expected, "{rows} rows");
    }
}
