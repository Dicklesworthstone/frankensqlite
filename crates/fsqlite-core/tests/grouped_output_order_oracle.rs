#![recursion_limit = "512"]

//! What a report asks of a GROUP BY: expressions around its aggregates, and an ORDER BY other than
//! the keys.
//!
//! `SELECT a, count(*) .. GROUP BY a` ran as a compiled program, while `round(avg(n), 2)`,
//! `GROUP BY 1`, `GROUP BY <alias>` or `ORDER BY count(*) DESC LIMIT 10` sent the whole statement to
//! the row evaluator. Programs that did compile could drop their ORDER BY (`GROUP BY id/100
//! ORDER BY id/100 DESC`) or read a name in it as the column where SQLite takes the alias
//! (`SELECT n AS a .. GROUP BY a ORDER BY a`).
//!
//! Each statement here must answer as stock SQLite does, row for row, also where groups tie in the
//! ORDER BY. On a file database it must do so in strict mode, which refuses the row evaluator. The
//! profile counters are process-global, so the tests take turns.

use fsqlite_core::connection::{
    Connection, hot_path_profile_snapshot, reset_hot_path_profile, set_hot_path_profile_enabled,
};
use fsqlite_types::value::SqliteValue;

static SERIAL: std::sync::Mutex<()> = std::sync::Mutex::new(());

fn serial() -> std::sync::MutexGuard<'static, ()> {
    SERIAL
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// The same rows without an index, with one that groups by `a`, with one that covers `a` and `b`
/// (and runs down in `a`), and with one on several keys; an empty table; a table of JSON texts, one
/// of them malformed; and a table with a NOCASE column.
const SCHEMA: &str = "\
    CREATE TABLE t(id INTEGER PRIMARY KEY, a INTEGER, b INTEGER, n INTEGER, x REAL, s TEXT);\
    WITH RECURSIVE c(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM c WHERE i < 230) \
    INSERT INTO t SELECT i, nullif((i * 7) % 13, 5), nullif((i * 31) % 17, 4), i % 5, (i % 9) * 0.5, \
    CASE WHEN i % 23 = 0 THEN NULL WHEN i % 2 THEN 'k' ELSE 'K' END || ((i * 3) % 8) FROM c;\
    CREATE TABLE u AS SELECT * FROM t;\
    CREATE INDEX ua ON u(a);\
    CREATE TABLE v AS SELECT * FROM t;\
    CREATE INDEX vab ON v(a DESC, b);\
    CREATE TABLE w AS SELECT * FROM t;\
    CREATE INDEX wnab ON w(n, a, b);\
    CREATE TABLE z(id INTEGER PRIMARY KEY, a INTEGER, b INTEGER, n INTEGER, x REAL, s TEXT);\
    CREATE TABLE j(g INTEGER, doc TEXT);\
    INSERT INTO j VALUES (1, '[1, 10]'), (2, '[2, '), (3, '[3, 30]'), (4, '[4, 5]');\
    CREATE TABLE c(k TEXT COLLATE NOCASE, n INTEGER);\
    INSERT INTO c VALUES ('b', 1), ('B', 2), ('a', 3), (NULL, 4), ('A', 5);";

const TABLES: [&str; 5] = ["t", "u", "v", "w", "z"];

const AGGREGATES: [&str; 8] = [
    "count(*)",
    "sum(b)",
    "avg(n)",
    "min(b)",
    "max(s)",
    "total(x)",
    "group_concat(b)",
    "count(DISTINCT n)",
];

/// GROUP BY lists; the first key stands for `{k}`.
const KEYS: [&str; 6] = ["a", "n, a", "s", "x", "a % 3", "id / 50"];

/// Expressions over an aggregate `{g}` and a key `{k}`.
const EXPRESSIONS: [&str; 18] = [
    "{g} + 1",
    "round({g}, 2)",
    "-{g}",
    "{g} || 'x'",
    "coalesce({g}, 0)",
    "CASE WHEN {g} > 10 THEN 'big' ELSE {k} END",
    "{g} BETWEEN 1 AND 20",
    "{g} IN (1, 2, 30)",
    "{g} IS NULL",
    "CAST({g} AS TEXT)",
    "typeof({g})",
    "{g} * 1.0 / count(*)",
    "({k}) || '-' || {g}",
    "{g} LIKE '1%'",
    "({k}) + 1",
    "{g} = '18'",
    "{g} < {k}",
    "max({g}, 7)",
];

/// ORDER BY forms on table `@`.
const ORDERED: &[&str] = &[
    // Ties.
    "SELECT a, count(*) FROM @ GROUP BY a ORDER BY count(*)",
    "SELECT a, count(*) FROM @ GROUP BY a ORDER BY count(*) DESC",
    "SELECT a, count(*) FROM @ GROUP BY a ORDER BY count(*) DESC LIMIT 5",
    "SELECT a, count(*) FROM @ GROUP BY a ORDER BY count(*) DESC LIMIT 5 OFFSET 3",
    "SELECT a, count(*) FROM @ GROUP BY a ORDER BY count(*) DESC LIMIT -1 OFFSET 9",
    "SELECT a, count(*) FROM @ GROUP BY a ORDER BY count(*) DESC LIMIT 0",
    "SELECT a, count(*) FROM @ GROUP BY a ORDER BY count(*) DESC LIMIT 3 OFFSET 100",
    "SELECT a, count(*) FROM @ GROUP BY a ORDER BY 1 = 1 DESC",
    "SELECT a, n, count(*) FROM @ GROUP BY a, n ORDER BY count(*) DESC",
    "SELECT a, n, count(*) FROM @ GROUP BY a, n ORDER BY count(*) DESC, n",
    "SELECT a, n, count(*) FROM @ GROUP BY a, n ORDER BY count(*), n DESC",
    "SELECT a, n, count(*) FROM @ GROUP BY a, n ORDER BY count(*) DESC, 1 = 1 DESC, a",
    "SELECT n, a, count(*) FROM @ GROUP BY n, a ORDER BY count(*) DESC, 1 = 1 DESC",
    "SELECT a, count(*) FROM @ WHERE a > 3 GROUP BY a ORDER BY count(*) DESC",
    "SELECT a, count(*) FROM @ WHERE b > 3 GROUP BY a ORDER BY count(*) DESC",
    "SELECT a, count(*) FROM @ WHERE n = 3 GROUP BY a ORDER BY count(*) DESC",
    "SELECT s, count(*) FROM @ GROUP BY s ORDER BY count(*) DESC",
    "SELECT a, sum(b) FROM @ GROUP BY a ORDER BY sum(b) DESC",
    "SELECT a, max(b) FROM @ GROUP BY a ORDER BY max(b) DESC NULLS FIRST",
    "SELECT a, max(b) - min(b) FROM @ GROUP BY a HAVING count(*) > 10 ORDER BY 2 DESC LIMIT 4",
    // The keys themselves.
    "SELECT a, count(*) FROM @ GROUP BY a ORDER BY a DESC",
    "SELECT a, count(*) FROM @ GROUP BY a ORDER BY a NULLS LAST",
    "SELECT a, count(*) FROM @ GROUP BY a ORDER BY a DESC NULLS FIRST",
    "SELECT a, count(*) FROM @ GROUP BY a ORDER BY a NULLS FIRST",
    "SELECT a, n, count(*) FROM @ GROUP BY a, n ORDER BY a DESC, n",
    "SELECT a, n, count(*) FROM @ GROUP BY a, n ORDER BY n, a",
    "SELECT a, n, sum(b) FROM @ GROUP BY a, n ORDER BY a DESC, n DESC, sum(b)",
    // Aliases and ordinals.
    "SELECT substr(s, 1, 2) m, count(*) FROM @ GROUP BY m",
    "SELECT substr(s, 1, 2) m, count(*) FROM @ GROUP BY m ORDER BY m DESC",
    "SELECT substr(s, 1, 2) m, count(*) FROM @ GROUP BY 1",
    "SELECT substr(s, 1, 2) m, count(*) FROM @ GROUP BY 1 ORDER BY 1",
    "SELECT substr(s, 1, 2) m, count(*) FROM @ GROUP BY 1 ORDER BY 2 DESC, 1",
    "SELECT a, count(*) c FROM @ GROUP BY a ORDER BY 1 DESC",
    "SELECT a, count(*) c FROM @ GROUP BY a ORDER BY 2, 1",
    "SELECT a, count(*) c FROM @ GROUP BY a ORDER BY c DESC, a",
    "SELECT a, count(*) c FROM @ GROUP BY a ORDER BY c * 2 DESC, a",
    "SELECT a % 3 k, sum(b) FROM @ GROUP BY k ORDER BY k || 'x' DESC",
    "SELECT sum(b) FROM @ GROUP BY a % 3 ORDER BY a % 3 DESC",
    "SELECT a, n, count(*) FROM @ GROUP BY 1, 2 ORDER BY 2, 1",
    "SELECT a, n, count(*) FROM @ GROUP BY 1, 2 ORDER BY 1 DESC",
    "SELECT 5, count(*) FROM @ GROUP BY 1 ORDER BY 1",
    // An alias that hides a column: GROUP BY takes the column, ORDER BY the alias, and an
    // expression in ORDER BY the column.
    "SELECT -a AS a, count(*) FROM @ GROUP BY a ORDER BY a",
    "SELECT -a AS a, count(*) FROM @ GROUP BY a ORDER BY a DESC",
    "SELECT -a AS a, count(*) FROM @ GROUP BY a ORDER BY a + 0",
    "SELECT count(*) AS a FROM @ GROUP BY a ORDER BY a",
    "SELECT n AS a, a AS n, count(*) FROM @ GROUP BY a, n ORDER BY a, n",
    "SELECT -a AS a, count(*) FROM @ GROUP BY a HAVING a > 3 ORDER BY a",
    // A term outside the output.
    "SELECT a FROM @ GROUP BY a ORDER BY sum(b) DESC",
    "SELECT a FROM @ GROUP BY a ORDER BY avg(x), a",
    "SELECT count(*) FROM @ GROUP BY a ORDER BY a DESC",
    "SELECT count(*) FROM @ GROUP BY a ORDER BY -a",
    "SELECT a, round(avg(x), 2) r FROM @ GROUP BY a ORDER BY r DESC, a DESC",
    // Collations.
    "SELECT s, count(*) FROM @ GROUP BY s ORDER BY s COLLATE NOCASE DESC",
    "SELECT upper(s) z, count(*) FROM @ GROUP BY s ORDER BY z COLLATE NOCASE",
    "SELECT a, max(s) FROM @ GROUP BY a ORDER BY max(s) COLLATE NOCASE DESC, a",
    // DISTINCT.
    "SELECT DISTINCT count(*) FROM @ GROUP BY a ORDER BY 1",
    "SELECT DISTINCT count(*) c FROM @ GROUP BY a ORDER BY c DESC LIMIT 2",
    "SELECT DISTINCT count(*) FROM @ GROUP BY a, n LIMIT 2",
    "SELECT DISTINCT count(*) FROM @ GROUP BY a, n LIMIT 2 OFFSET 1",
    "SELECT DISTINCT count(*) FROM @ GROUP BY a, n LIMIT -1 OFFSET 2",
    "SELECT DISTINCT n, count(*) > 2 FROM @ GROUP BY n, a ORDER BY 2 DESC, 1 LIMIT 3 OFFSET 1",
    "SELECT DISTINCT a, count(*) > 5 FROM @ GROUP BY a ORDER BY 2 DESC",
    "SELECT DISTINCT count(*) FROM @ GROUP BY a ORDER BY a % 2, 1",
    // An index probe per value beside a sort of the finished groups.
    "SELECT a, count(*) FROM @ WHERE a IN (9, 2, 4) GROUP BY a ORDER BY count(*) DESC",
    "SELECT n, a, sum(b) FROM @ WHERE n IN (3, 1) GROUP BY n, a ORDER BY sum(b) DESC, a LIMIT 7",
    "SELECT DISTINCT count(*) FROM @ WHERE a IN (9, 2, 4) GROUP BY a, n ORDER BY 1 DESC",
    // The ORDER BY names only the first keys.
    "SELECT a, n, count(*) FROM @ GROUP BY a, n ORDER BY a DESC",
    "SELECT a, b, count(*) FROM @ GROUP BY a, b ORDER BY a DESC",
    "SELECT n, a, b, count(*) FROM @ GROUP BY n, a, b ORDER BY n DESC, a LIMIT 9",
    // Buckets of the rowid.
    "SELECT id / 50, sum(b) FROM @ GROUP BY id / 50 ORDER BY id / 50 DESC",
    "SELECT id / 50 k, sum(b) FROM @ GROUP BY k ORDER BY k DESC",
    "SELECT id / 50 k, sum(b) FROM @ GROUP BY 1 ORDER BY 2 DESC",
    // Expressions of the keys alone.
    "SELECT a + 1, a % 3 FROM @ GROUP BY a",
    "SELECT 1, a FROM @ GROUP BY a ORDER BY a DESC LIMIT 3",
    // The subtype of a finished JSON aggregate.
    "SELECT a, json_array(json_group_array(b)) FROM @ GROUP BY a",
    "SELECT json_object('k', id, 'v', json_group_object(id, b)) FROM @ WHERE id < 9 GROUP BY id \
     ORDER BY id DESC",
    // An aggregate's second argument read from the row, inside an expression and in a sort key,
    // whatever the order of a group's rows (bd-group-row-order-9nfpv): `s` is two characters long
    // up to row 22.
    "SELECT id, 'v' || json_group_object(s, b) FROM @ WHERE id BETWEEN 20 AND 40 GROUP BY id",
    "SELECT n, 'v' || max(id) || length(group_concat(id, s)) FROM @ WHERE id < 23 GROUP BY n",
    "SELECT n, count(*) FROM @ WHERE id < 23 GROUP BY n ORDER BY length(group_concat(b, s)), n",
];

/// The same rows in a table and a TEMP table whose indexes serve a WHERE in several ways.
const SOUGHT: &str = "\
    CREATE TABLE o(id INTEGER PRIMARY KEY, c INTEGER, s TEXT, d INTEGER, x REAL);\
    WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 120) \
    INSERT INTO o SELECT i, i * 7 % 5, CASE i % 3 WHEN 0 THEN 'a' WHEN 1 THEN 'b' ELSE 'abc' END, \
    CASE WHEN i % 17 = 0 THEN NULL ELSE i * 11 % 13 END, i * 0.25 FROM n;\
    CREATE INDEX o_c ON o(c);\
    CREATE INDEX o_sd ON o(s, d);\
    CREATE INDEX o_d ON o(d);\
    CREATE TEMP TABLE q(id INTEGER PRIMARY KEY, c INTEGER, s TEXT, d INTEGER, x REAL);\
    INSERT INTO q SELECT * FROM o;\
    CREATE INDEX temp.q_c ON q(c);\
    CREATE INDEX temp.q_sd ON q(s, d);\
    CREATE INDEX temp.q_d ON q(d);";

/// WHERE clauses that name rowids or seek an index, in SQLite too, whose order the rows of a group
/// then come in.
const SEEKING: &[&str] = &[
    // Rowids: one, a list, a range.
    "id = 9",
    "id = 9.0",
    "id = 9.5",
    "id = '9'",
    "id = NULL",
    "id = 500",
    "id = 9 AND c = 3",
    "id = 9 AND c = 2",
    "id IN (9, 3, 30, 3, 17, 20)",
    "id IN (9, '3', 2.0, 2.5, 'x', NULL)",
    "id IN (9, 3, 30) AND x > 1",
    "id IN (9, 3, 30) AND c = 1",
    "id IN (NULL)",
    "id BETWEEN 5 AND 15",
    "id BETWEEN 15 AND 5",
    "id BETWEEN 5 AND 60 AND x < 3",
    "id > 4 AND id <= 12",
    "id >= 2.5 AND id < '7'",
    "id > NULL",
    "id > 'x'",
    // One value of an index, or a list of them.
    "c = 2",
    "c = '2'",
    "c = 2.0",
    "c = NULL",
    "c = 9",
    "c = 2 AND x < 3",
    "c IN (4, 1, 4)",
    "c IN (4, 1) AND x > 2",
    "c IN (1, NULL)",
    // A range, alone or behind a pinned column.
    "d BETWEEN 3 AND 5",
    "d BETWEEN 5 AND 3",
    "d > 2.5 AND d < '6'",
    "d BETWEEN 3 AND 5 AND x < 9",
    "s = 'a' AND d BETWEEN 3 AND 9",
    "s = 'a' AND d > 8",
    "s = 'a' AND d < 4",
    "s = 'b' AND d > 8 AND x < 9",
    "s = 'a' AND d IS NULL",
    "s = 'a' AND d = 5",
    "s = 'a' AND d IN (5, 3)",
    "d IS NULL",
    "d IS NULL AND c = 1",
    // An OR: the rows of each term in turn, one that several accept with the first.
    "c = 2 OR d = 5",
    "d = 5 OR c = 2 OR d = 3",
    "(s = 'a' AND d = 8) OR id IN (4, 2)",
    "id = 7 OR id = 3 OR c = 4",
    "id IN (30, 3, 17) OR c = 4 AND x < 9 OR id = 3 AND x < 0.5",
    "c = 2 OR s = 'a' AND d = 3",
    "c = 1 OR (c = 2 AND d = 3)",
    "c IN (1, 2) OR d = 3",
    "d IS NULL OR c = 1",
    "(c = 2 OR d = 5) AND x < 9",
];

/// WHERE clauses SQLite may answer from the index that forms the groups, or by reading the table
/// in another way: the order of a group's rows is left out (bd-group-row-order-9nfpv).
const NARROWING: &[&str] = &[
    "id > 100",
    "id < 20 AND x > 1",
    "id < 9.5 AND id > 3.5",
    "d >= 11",
    "d > 9 AND id > 60",
    "d BETWEEN 3 AND 5 AND id BETWEEN 10 AND 90",
    "s = 'a' AND id > 60",
    "s IN ('b', 'a')",
    "s IN ('a', 'b') AND d BETWEEN 3 AND 5",
    "s GLOB 'a*'",
    "s GLOB 'ab*' AND d > 3",
    "s GLOB 'a?c'",
    "s GLOB 'b'",
    "s GLOB '[ab]*'",
    "s GLOB '9*'",
    "s LIKE 'a%'",
    "c IS 2",
    "c = 2 OR d > 11",
    "c = 2 OR d BETWEEN 3 AND 4",
    "c = 2 OR d = 5 OR x > 28",
    "c = 2 OR NULL",
    "(c = 2 OR d = 5) AND d BETWEEN 3 AND 9",
    "x > 25",
    "NOT c = 2",
];

/// Grouped statements over table `@` under the filter `#`, whatever the order of a group's rows.
const SOUGHT_SHAPES: [&str; 8] = [
    "SELECT id, count(*) FROM @ WHERE # GROUP BY id",
    "SELECT id, max(x) FROM @ WHERE # GROUP BY id ORDER BY id DESC LIMIT 5",
    "SELECT c, count(*), sum(id) FROM @ WHERE # GROUP BY c ORDER BY 1 = 1 DESC",
    "SELECT s, d, count(*) FROM @ WHERE # GROUP BY s, d ORDER BY count(*) DESC LIMIT 6",
    "SELECT d, s, count(*), sum(c) FROM @ WHERE # GROUP BY d, s HAVING count(*) > 1",
    "SELECT DISTINCT count(*) FROM @ WHERE # GROUP BY c, s ORDER BY 1",
    "SELECT c, count(DISTINCT s) FROM @ WHERE # GROUP BY c ORDER BY 2, 1 DESC",
    "SELECT round(avg(x), 3), min(id) || '-' || max(id) FROM @ WHERE # GROUP BY c % 2",
];

/// Those of [`SOUGHT_SHAPES`] that show the order the groups were formed in.
const UNORDERED_GROUPS: [&str; 2] = [SOUGHT_SHAPES[2], SOUGHT_SHAPES[4]];

/// Grouped statements that show the order of a group's rows.
const ROW_ORDER_SHAPES: [&str; 3] = [
    "SELECT s, group_concat(id), count(*) FROM @ WHERE # GROUP BY s",
    "SELECT c, group_concat(id), sum(x) FROM @ WHERE # GROUP BY c ORDER BY 3 DESC, c",
    "SELECT s || count(*), group_concat(d) FROM @ WHERE # GROUP BY s",
];

/// Shapes the row evaluator keeps.
const EVALUATED: &[&str] = &[
    // A bare column inside an expression, and as a sort key.
    "SELECT a, upper(s) FROM t GROUP BY a",
    "SELECT a % 3 || '-' || count(*) FROM t GROUP BY a % 3",
    "SELECT a, count(*) FROM t GROUP BY a ORDER BY n + 0, a",
    "SELECT a % 3 k, sum(b) FROM t GROUP BY k || 'x' ORDER BY 1",
    "SELECT count(*), a % 3 k FROM t GROUP BY k || 'x' HAVING count(*) > 0 ORDER BY k || 'x', 1",
    // Groups under a collation.
    "SELECT k, count(*) + 1 FROM c GROUP BY k ORDER BY 2 DESC, 1",
];

/// Tables of the same rows (60 of them, three times over) that SQLite walks, or not, to form
/// groups by `a` and `b`.
const TIE_TABLES: [(&str, &str); 11] = [
    ("plain", ""),
    ("ia", "CREATE INDEX @_a ON @(a);"),
    ("ia_desc", "CREATE INDEX @_a ON @(a DESC);"),
    ("iab", "CREATE INDEX @_ab ON @(a, b);"),
    ("iadb", "CREATE INDEX @_ab ON @(a DESC, b);"),
    (
        "ia_ib",
        "CREATE INDEX @_a ON @(a); CREATE INDEX @_b ON @(b);",
    ),
    ("ina", "CREATE INDEX @_na ON @(n, a);"),
    ("wr_a", "PRIMARY KEY(a, id)"),
    ("wr_ab", "PRIMARY KEY(a DESC, b, id)"),
    ("wr_ba", "PRIMARY KEY(b, a, id)"),
    ("wr_id", "PRIMARY KEY(id)"),
];

/// WHERE clauses that leave the choice of the walk open, or make it for SQLite.
const TIE_FILTERS: [&str; 27] = [
    "",
    "WHERE a > 3",
    "WHERE a < 9",
    "WHERE a BETWEEN 2 AND 8",
    "WHERE a IN (1, 5, 7, 9)",
    "WHERE b > 3",
    "WHERE b = 5",
    "WHERE b IN (0, 5)",
    "WHERE n = 3",
    "WHERE n = 3 AND z > 2",
    "WHERE n > 2",
    "WHERE z > 2",
    "WHERE id > 40",
    "WHERE id < 120",
    "WHERE a > 3 AND n = 3",
    "WHERE b = 5 AND a > 2",
    "WHERE a IS NOT NULL",
    "WHERE a <> 5",
    "WHERE +a > 3",
    "WHERE b BETWEEN 2 AND 6",
    "WHERE id BETWEEN 40 AND 120",
    "WHERE b > 3 AND n = 3",
    "WHERE b = 5 OR a = 3",
    "WHERE a = 3 OR a = 9",
    "WHERE b = 5 AND n = 3",
    "WHERE a IS NULL",
    "WHERE a >= 2 AND b BETWEEN 2 AND 6",
];

/// Groups of table `@` under the filter `#` that all tie, or have no ORDER BY.
const TIE_SHAPES: [&str; 6] = [
    "SELECT a, count(*) FROM @ # GROUP BY a ORDER BY 1 = 1 DESC",
    "SELECT a, sum(z) FROM @ # GROUP BY a ORDER BY 1 = 1 DESC",
    "SELECT a, b, count(*) FROM @ # GROUP BY a, b ORDER BY 1 = 1 DESC, 1 = 1",
    "SELECT a, b, count(*) FROM @ # GROUP BY b, a ORDER BY 1 = 1, 1 = 1 DESC",
    "SELECT a, b, count(*) FROM @ # GROUP BY b, a",
    "SELECT DISTINCT b, count(*) FROM @ # GROUP BY b, a ORDER BY 1 = 1 DESC, 1 = 1 DESC LIMIT 7",
];

/// Collated, unique, partial and expression indexes, and one on three columns.
const TIE_INDEXES: &str = "\
    CREATE TABLE t(id INTEGER PRIMARY KEY, a INTEGER, b INTEGER, n INTEGER, z INTEGER);\
    WITH RECURSIVE x(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM x WHERE i < 60) \
    INSERT INTO t SELECT i, (i * 7) % 5, (i * 5) % 4, i % 3, (i * 11) % 20 FROM x;\
    CREATE TABLE d(id INTEGER PRIMARY KEY, a INTEGER, b INTEGER, n INTEGER, z INTEGER);\
    CREATE INDEX d_a ON d(a DESC);\
    INSERT INTO d SELECT * FROM t;\
    CREATE TABLE c(id INTEGER PRIMARY KEY, s TEXT COLLATE NOCASE, q TEXT, b INTEGER);\
    CREATE INDEX c_s ON c(s DESC);\
    CREATE INDEX c_q ON c(q COLLATE NOCASE DESC);\
    INSERT INTO c SELECT id, char(97 + a), char(97 + a), b FROM t;\
    CREATE TABLE u(a INTEGER NOT NULL, b INTEGER, c INTEGER);\
    CREATE UNIQUE INDEX u_a ON u(a);\
    INSERT INTO u SELECT id, b, n FROM t WHERE id < 7;\
    CREATE TABLE un(a INTEGER, b INTEGER, c INTEGER);\
    CREATE UNIQUE INDEX un_a ON un(a);\
    INSERT INTO un SELECT id, b, n FROM t WHERE id < 7;\
    CREATE TABLE w(k INTEGER, a INTEGER, b INTEGER, PRIMARY KEY(k)) WITHOUT ROWID;\
    CREATE INDEX w_a ON w(a DESC);\
    INSERT INTO w SELECT id, a, b FROM t;\
    CREATE TABLE abc(a INTEGER, b INTEGER, c INTEGER);\
    CREATE INDEX abc_i ON abc(a DESC, b, c DESC);\
    INSERT INTO abc SELECT a, b, n FROM t;\
    CREATE TABLE p(a INTEGER, b INTEGER);\
    CREATE INDEX p_a ON p(a DESC) WHERE b > 0;\
    INSERT INTO p SELECT a, b FROM t;\
    CREATE TABLE e(a INTEGER, b INTEGER);\
    CREATE INDEX e_a ON e(a % 5 DESC);\
    INSERT INTO e SELECT a + 5 * b, n FROM t;";

const TIES_OVER_INDEXES: &[&str] = &[
    // Rowid keys.
    "SELECT id, count(*) FROM t WHERE id < 6 GROUP BY id ORDER BY 2 DESC",
    "SELECT id, a, count(*) FROM t WHERE id < 6 GROUP BY id, a ORDER BY 3 DESC, 3 DESC",
    "SELECT a, id, count(*) FROM t WHERE id < 6 GROUP BY a, id ORDER BY 3 DESC, 3 DESC",
    "SELECT a, id, count(*) FROM d WHERE id < 6 GROUP BY a, id ORDER BY 3 DESC, 3 DESC",
    "SELECT id, a, count(*) FROM d WHERE id < 6 GROUP BY id, a ORDER BY 3 DESC, 3 DESC",
    // Two walks deliver the groups. One end of a range makes a walk cheaper: by the rowids where
    // the index does not hold what is read, else by the index.
    "SELECT a, id, count(*) FROM d WHERE a > 2 AND id > 50 GROUP BY a, id ORDER BY 3 DESC, 3 DESC",
    "SELECT a, id, sum(z) * 0 FROM d WHERE a > 2 AND id > 50 GROUP BY a, id \
     ORDER BY 3 DESC, 3 DESC",
    "SELECT a, id, sum(z) * 0 FROM d WHERE a > 3 GROUP BY a, id ORDER BY 3 DESC, 3 DESC",
    "SELECT a, id, sum(z) * 0 FROM d WHERE id > 50 GROUP BY a, id ORDER BY 3 DESC, 3 DESC",
    "SELECT a, k, count(*) FROM w WHERE a > 2 AND k > 50 GROUP BY a, k ORDER BY 3 DESC, 3 DESC",
    "SELECT a, k, sum(b) * 0 FROM w WHERE a > 2 AND k > 50 GROUP BY a, k ORDER BY 3 DESC, 3 DESC",
    "SELECT id, count(*) FROM d WHERE a > 3 AND id < 20 GROUP BY id ORDER BY 2 DESC",
    "SELECT id, count(*) FROM d WHERE a = 3 AND id < 20 GROUP BY id ORDER BY 2 DESC",
    // Collations.
    "SELECT s, count(*) FROM c GROUP BY s ORDER BY 2 DESC",
    "SELECT s, count(*) FROM c GROUP BY s ORDER BY 2",
    "SELECT s, count(*) FROM c GROUP BY s",
    "SELECT s, count(*) FROM c GROUP BY s COLLATE BINARY ORDER BY 2",
    "SELECT s, count(*) FROM c GROUP BY s COLLATE NOCASE ORDER BY 2",
    "SELECT q, count(*) FROM c GROUP BY q ORDER BY 2",
    "SELECT q, count(*) FROM c GROUP BY q COLLATE NOCASE ORDER BY 2",
    "SELECT q k, count(*) FROM c GROUP BY k COLLATE NOCASE ORDER BY 2 LIMIT 3 OFFSET 1",
    // A unique index in front of other keys.
    "SELECT a, b, count(*) FROM u GROUP BY a, b ORDER BY 3 DESC, 3 DESC",
    "SELECT a, b, count(*) FROM un GROUP BY a, b ORDER BY 3 DESC, 3 DESC",
    "SELECT b, a, count(*) FROM u GROUP BY b, a ORDER BY 3 DESC, 3 DESC",
    // The key of a WITHOUT ROWID table behind its index.
    "SELECT a, k, count(*) FROM w WHERE k < 8 GROUP BY a, k ORDER BY 3 DESC, 3 DESC",
    "SELECT k, count(*) FROM w WHERE k < 8 GROUP BY k ORDER BY 2 DESC",
    "SELECT a, count(*) FROM w GROUP BY a ORDER BY 2",
    // A column in the middle of the index held to one value.
    "SELECT a, c, count(*) FROM abc WHERE b = 2 GROUP BY a, c ORDER BY 3 * 0, 3 * 0 DESC",
    "SELECT a, b, c, count(*) FROM abc WHERE b = 2 GROUP BY a, b, c \
     ORDER BY 4 * 0, 4 * 0 DESC, 4 * 0",
    "SELECT a, b, count(*) FROM abc WHERE b = 2 GROUP BY a, b ORDER BY 3 * 0, 3 * 0 DESC",
    "SELECT b, a, count(*) FROM abc GROUP BY b, a ORDER BY 3 * 0, 3 * 0 DESC",
    "SELECT b, a, count(*) FROM abc WHERE c = 1 GROUP BY b, a ORDER BY 3 * 0, 3 * 0 DESC",
    "SELECT b, a, count(*) FROM abc WHERE c = 1 GROUP BY b, a",
    // Columns before the key held to one value, one of a list, or a range.
    "SELECT c, count(*) FROM abc WHERE a = 2 AND b IN (0, 1) GROUP BY c ORDER BY 2 * 0",
    "SELECT b, count(*) FROM abc WHERE a = 2 AND b IN (3, 0, 1) GROUP BY b ORDER BY 2 * 0 DESC",
    "SELECT b, count(*) FROM abc WHERE a = 2 AND b > 0 GROUP BY b ORDER BY 2 * 0 DESC",
    "SELECT c, count(*) FROM abc WHERE a = 2 AND b = 1 GROUP BY c ORDER BY 2 * 0",
    // Partial and expression indexes.
    "SELECT a, count(*) FROM p GROUP BY a ORDER BY 2 * 0",
    "SELECT a, count(*) FROM p WHERE b > 0 GROUP BY a ORDER BY 2 * 0",
    "SELECT a % 5, count(*) FROM e GROUP BY a % 5 ORDER BY 2 * 0",
    "SELECT a % 5, count(*) FROM e WHERE b = 1 GROUP BY a % 5 ORDER BY 2 * 0",
    // A key twice, and a constant one.
    "SELECT a, count(*) FROM d GROUP BY a, a ORDER BY 2 * 0, 2 * 0",
    "SELECT a, count(*) FROM d GROUP BY a, 'x' ORDER BY 2 * 0, 2 * 0",
    "SELECT a, count(*) FROM d GROUP BY 'x', a ORDER BY 2 * 0, 2 * 0",
    // Limits.
    "SELECT a, count(*) FROM d WHERE n = 1 GROUP BY a ORDER BY 2 * 0 LIMIT 2",
    "SELECT a, count(*) FROM t WHERE n = 1 GROUP BY a ORDER BY 2 * 0 DESC LIMIT 2",
    // DISTINCT drops a group's row before the sort, so the first of equal rows sorts.
    "SELECT DISTINCT a FROM t GROUP BY a ORDER BY count(*) DESC",
    "SELECT DISTINCT a FROM d GROUP BY a ORDER BY count(*)",
    "SELECT DISTINCT a FROM t GROUP BY a, b ORDER BY count(*) DESC, 1 = 1 DESC",
    "SELECT DISTINCT a FROM t GROUP BY b, a ORDER BY count(*) DESC, 1 = 1 DESC",
    "SELECT DISTINCT n FROM t GROUP BY n, b ORDER BY max(id)",
    "SELECT DISTINCT n FROM t GROUP BY n, b ORDER BY max(id) DESC",
    "SELECT DISTINCT n FROM t GROUP BY n, b ORDER BY max(id) DESC LIMIT 1 OFFSET 1",
];

/// Two tables that share a column name.
const NAMES: &str = "\
    CREATE TABLE t(id INTEGER PRIMARY KEY, a INT, b INT, s TEXT);\
    CREATE TABLE u(id INTEGER PRIMARY KEY, a INT, w INT);\
    INSERT INTO t VALUES (1,1,5,'x'), (2,2,5,'y'), (3,1,6,'x'), (4,3,7,'y'), (5,2,7,'z');\
    INSERT INTO u VALUES (1,1,9), (2,2,9), (3,1,8), (4,3,8), (5,3,7);";

/// Which column or alias a name in GROUP BY, HAVING and ORDER BY stands for, and the statements
/// SQLite rejects over it, with its message.
const NAMED: &[&str] = &[
    // Two tables hold the name: an error before any look at the aliases.
    "SELECT t.a AS a, count(*) FROM t JOIN u ON u.id = t.id GROUP BY a",
    "SELECT t.a AS a, count(*) FROM t JOIN u ON u.id = t.id GROUP BY a + 0",
    // An alias inside an expression, but only where no column has the name.
    "SELECT a % 2 k, sum(b) FROM t GROUP BY k || 'x' ORDER BY 1",
    "SELECT t.a % 2 k, sum(b) FROM t JOIN u ON u.id = t.id GROUP BY k || 'x' ORDER BY 1",
    "SELECT b AS a, count(*) FROM t GROUP BY a || 'x' ORDER BY 1, 2",
    "SELECT s AS q, count(*) FROM t GROUP BY q COLLATE NOCASE ORDER BY 1",
    "SELECT s AS oid, count(*) FROM t GROUP BY oid || '' ORDER BY 1",
    // No alias inside an alias.
    "SELECT a % 2 k, k + 1 m, count(*) FROM t GROUP BY m",
    // DISTINCT over a join: the first of equal rows sorts, and ties take the sorter's order.
    "SELECT DISTINCT t.s, count(*) FROM t JOIN u ON u.id = t.id GROUP BY t.s ORDER BY count(*) DESC",
    "SELECT DISTINCT count(*) FROM t JOIN u ON u.id = t.id GROUP BY t.s, u.w ORDER BY max(t.id) DESC",
    "SELECT DISTINCT count(*), min(t.b) FROM t JOIN u ON u.a = t.a GROUP BY t.s, u.w \
     ORDER BY sum(u.w) DESC, 1",
    // An aggregate of an aggregate.
    "SELECT a, count(*) FROM t GROUP BY a ORDER BY sum(count(*))",
    "SELECT a FROM t GROUP BY a ORDER BY 1 + max(min(b))",
    "SELECT count(*) FROM t ORDER BY sum(count(*))",
    "SELECT a, count(*) c FROM t GROUP BY a ORDER BY sum(c)",
    "SELECT a, count(*) c FROM t GROUP BY a HAVING sum(c) > 1",
    "SELECT a, count(*) c FROM t GROUP BY a ORDER BY sum(b) FILTER (WHERE c > 1)",
    // Allowed: the scalar max(), a window over the groups, and a plain column of that name.
    "SELECT a FROM t GROUP BY a ORDER BY max(min(b), 3), a",
    "SELECT a, count(*) c FROM t GROUP BY a ORDER BY max(c, 1), a",
    "SELECT a, count(*) c FROM t GROUP BY a ORDER BY sum(count(*)) OVER ()",
    "SELECT a, count(*) b FROM t GROUP BY a ORDER BY sum(b), a",
];

/// Statements SQLite rejects.
const REJECTED: &[&str] = &[
    "SELECT a, count(*) FROM t GROUP BY 3",
    "SELECT a, count(*) FROM t GROUP BY 0",
    "SELECT a, count(*) FROM t GROUP BY -1",
    "SELECT a, count(*) FROM t GROUP BY 2",
    "SELECT a, count(*) c FROM t GROUP BY c",
    "SELECT a, count(*) FROM t GROUP BY a ORDER BY 3",
    "SELECT a, count(*) FROM t GROUP BY a ORDER BY 0",
    "SELECT a, count(*) FROM t GROUP BY nosuch",
    "SELECT a, count(*) FROM t GROUP BY a ORDER BY nosuch",
    "SELECT a, count(*) FROM t GROUP BY a ORDER BY sum(count(*))",
    "SELECT sum(b) k FROM t GROUP BY k + 1",
];

fn literal(value: &SqliteValue) -> String {
    match value {
        SqliteValue::Null => "NULL".to_owned(),
        SqliteValue::Integer(n) => n.to_string(),
        SqliteValue::Float(f) => format!("{f:?}"),
        SqliteValue::Text(s) => format!("'{s}'"),
        SqliteValue::Blob(b) => format!(
            "X'{}'",
            b.iter().map(|x| format!("{x:02X}")).collect::<String>()
        ),
    }
}

/// The rows of `sql` with `params`, or run as it stands without a parameter list.
async fn our_rows(
    conn: &Connection,
    sql: &str,
    params: Option<&[SqliteValue]>,
) -> Result<Vec<String>, String> {
    let rows = match params {
        Some(params) => conn.query_with_params(sql, params).await,
        None => conn.query(sql).await,
    }
    .map_err(|error| error.to_string())?;
    Ok(rows
        .iter()
        .map(|row| {
            let values: Vec<String> = row.values().iter().map(literal).collect();
            values.join("|")
        })
        .collect())
}

/// Stock's message without the SQL text rusqlite adds to it.
fn stock_error(error: rusqlite::Error) -> String {
    match error {
        rusqlite::Error::SqlInputError { msg, .. }
        | rusqlite::Error::SqliteFailure(_, Some(msg)) => msg,
        other => other.to_string(),
    }
}

fn stock_rows(
    conn: &rusqlite::Connection,
    sql: &str,
    params: &[SqliteValue],
) -> Result<Vec<String>, String> {
    use rusqlite::types::Value;
    let params = params.iter().map(|value| match value {
        SqliteValue::Null => Value::Null,
        SqliteValue::Integer(n) => Value::Integer(*n),
        SqliteValue::Float(f) => Value::Real(*f),
        SqliteValue::Text(s) => Value::Text(s.to_string()),
        other => panic!("no such parameter here: {other:?}"),
    });
    let mut stmt = conn.prepare(sql).map_err(stock_error)?;
    let columns = stmt.column_count();
    let rows = stmt
        .query_map(rusqlite::params_from_iter(params), |row| {
            let values: Vec<String> = (0..columns)
                .map(|i| {
                    literal(&match row.get_unwrap::<_, Value>(i) {
                        Value::Null => SqliteValue::Null,
                        Value::Integer(n) => SqliteValue::Integer(n),
                        Value::Real(f) => SqliteValue::Float(f),
                        Value::Text(s) => SqliteValue::Text(s.as_str().into()),
                        Value::Blob(b) => SqliteValue::Blob(b.into()),
                    })
                })
                .collect();
            Ok(values.join("|"))
        })
        .map_err(stock_error)?;
    rows.collect::<Result<_, _>>().map_err(stock_error)
}

struct Engines {
    file: Connection,
    memory: Connection,
    stock: rusqlite::Connection,
    _dir: tempfile::TempDir,
}

impl Engines {
    async fn open(schema: &str) -> Self {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("groups.db");
        let file = Connection::open(path.to_str().expect("utf-8 path"))
            .await
            .expect("open file");
        file.execute("PRAGMA synchronous = OFF")
            .await
            .expect("synchronous");
        let memory = Connection::open(":memory:").await.expect("open memory");
        let stock = rusqlite::Connection::open_in_memory().expect("stock open");
        file.execute_batch(schema).await.expect("file schema");
        memory.execute_batch(schema).await.expect("memory schema");
        stock.execute_batch(schema).expect("stock schema");
        Self {
            file,
            memory,
            stock,
            _dir: dir,
        }
    }

    async fn strict(&self, on: bool) {
        self.file
            .execute(if on {
                "PRAGMA fsqlite.parity_cert_strict = ON"
            } else {
                "PRAGMA fsqlite.parity_cert_strict = OFF"
            })
            .await
            .expect("strict");
    }

    /// What differs from stock when `sql` runs, or nothing. An error is one whatever it says.
    async fn differences(&self, sql: &str, params: &[SqliteValue]) -> Vec<String> {
        self.compare(sql, params, |_, _| true).await
    }

    /// As [`Self::differences`], with `same_error` to compare the two messages.
    async fn compare(
        &self,
        sql: &str,
        params: &[SqliteValue],
        same_error: impl Fn(&str, &str) -> bool,
    ) -> Vec<String> {
        let expected = stock_rows(&self.stock, sql, params);
        let mut wrong = Vec::new();
        for (name, conn) in [("file", &self.file), ("memory", &self.memory)] {
            // A statement without parameters can also run without being prepared.
            for params in [Some(params), None] {
                if params.is_none() && sql.contains('?') {
                    continue;
                }
                let got = our_rows(conn, sql, params).await;
                let same = match (&got, &expected) {
                    (Ok(got), Ok(expected)) => got == expected,
                    (Err(got), Err(expected)) => same_error(got, expected),
                    _ => false,
                };
                if !same {
                    let how = params.map_or("direct", |_| "prepared");
                    wrong.push(format!(
                        "{name}, {how}: `{sql}`: {got:?}\n  stock {expected:?}"
                    ));
                }
            }
        }
        wrong
    }
}

fn assert_none(wrong: &[String], of: usize) {
    assert!(
        wrong.is_empty(),
        "{} of {of} statements differ from stock:\n{}",
        wrong.len(),
        wrong[..wrong.len().min(25)].join("\n")
    );
}

#[test]
fn expressions_over_finished_groups_match_stock() {
    let _serial = serial();
    asupersync::test_utils::run_test(|| async {
        let engines = Engines::open(SCHEMA).await;
        engines.strict(true).await;
        let (mut wrong, mut ran) = (Vec::new(), 0_usize);
        for table in TABLES {
            for keys in KEYS {
                let first_key = keys.split(',').next().expect("a key");
                for (at, expression) in EXPRESSIONS.iter().enumerate() {
                    for (which, aggregate) in AGGREGATES.iter().enumerate() {
                        // Under a WHERE a group's rows come in the order of our own access path,
                        // not of the index stock walks (bd-group-row-order-9nfpv).
                        if (at + which) % 4 == 1
                            && *aggregate == "group_concat(b)"
                            && ["v", "w"].contains(&table)
                        {
                            continue;
                        }
                        let output = expression
                            .replace("{g}", aggregate)
                            .replace("{k}", first_key);
                        // Plain, filtered, by groups, a page of them.
                        let sql = match (at + which) % 4 {
                            0 => format!("SELECT {output} FROM {table} GROUP BY {keys}"),
                            1 => format!(
                                "SELECT {keys}, {output} o FROM {table} WHERE id % 3 <> 1 \
                                 GROUP BY {keys} HAVING count(*) > 2"
                            ),
                            2 => format!(
                                "SELECT {output}, {aggregate} FROM {table} GROUP BY {keys} \
                                 LIMIT 4 OFFSET 2"
                            ),
                            _ => format!(
                                "SELECT {keys}, {output} o FROM {table} GROUP BY {keys} \
                                 ORDER BY o DESC, {first_key}"
                            ),
                        };
                        ran += 1;
                        wrong.extend(engines.differences(&sql, &[]).await);
                    }
                }
            }
        }
        assert_none(&wrong, ran);
    });
}

#[test]
fn grouped_order_by_matches_stock() {
    let _serial = serial();
    asupersync::test_utils::run_test(|| async {
        let engines = Engines::open(SCHEMA).await;
        engines.strict(true).await;
        let (mut wrong, mut ran) = (Vec::new(), 0_usize);
        for form in ORDERED {
            for table in TABLES {
                ran += 1;
                wrong.extend(engines.differences(&form.replace('@', table), &[]).await);
            }
        }
        assert_none(&wrong, ran);
    });
}

#[test]
fn shapes_beyond_the_program_match_stock_from_the_row_evaluator() {
    let _serial = serial();
    asupersync::test_utils::run_test(|| async {
        let engines = Engines::open(SCHEMA).await;
        let mut wrong = Vec::new();
        for sql in EVALUATED {
            engines.strict(true).await;
            our_rows(&engines.file, sql, Some(&[]))
                .await
                .expect_err("strict mode refuses the row evaluator");
            engines.strict(false).await;
            wrong.extend(engines.differences(sql, &[]).await);
        }
        for sql in REJECTED {
            stock_rows(&engines.stock, sql, &[]).expect_err("stock rejects it");
            wrong.extend(engines.differences(sql, &[]).await);
        }
        assert_none(&wrong, EVALUATED.len() + REJECTED.len());
    });
}

/// Groups that tie come out in the order SQLite's plan forms them in, which the indexes and the
/// WHERE clause decide.
#[test]
fn groups_form_in_the_order_of_stocks_plan() {
    let _serial = serial();
    asupersync::test_utils::run_test(|| async {
        let mut schema = String::from(
            "CREATE TABLE src AS WITH RECURSIVE c(i) AS \
             (SELECT 1 UNION ALL SELECT i + 1 FROM c WHERE i < 180) \
             SELECT i, (i * 7) % 12, (i * 5) % 10, i % 6, (i * 11) % 20 FROM c;",
        );
        for (table, index) in TIE_TABLES {
            let columns = "a INTEGER, b INTEGER, n INTEGER, z INTEGER";
            if index.starts_with("PRIMARY") {
                schema +=
                    &format!("CREATE TABLE {table}(id INTEGER, {columns}, {index}) WITHOUT ROWID;");
            } else {
                schema += &format!("CREATE TABLE {table}(id INTEGER PRIMARY KEY, {columns});");
                schema += &index.replace('@', table);
            }
            schema += &format!("INSERT INTO {table} SELECT * FROM src;");
        }
        schema += "CREATE INDEX wr_id_a ON wr_id(a);";
        let engines = Engines::open(&schema).await;
        let (mut wrong, mut ran) = (Vec::new(), 0_usize);
        for (table, _) in TIE_TABLES {
            for filter in TIE_FILTERS {
                for shape in TIE_SHAPES {
                    let sql = shape.replace('@', table).replace('#', filter);
                    ran += 1;
                    wrong.extend(engines.differences(&sql, &[]).await);
                }
            }
        }
        let indexed = Engines::open(TIE_INDEXES).await;
        for sql in TIES_OVER_INDEXES {
            ran += 1;
            wrong.extend(indexed.differences(sql, &[]).await);
        }
        assert_none(&wrong, ran);
    });
}

/// A WHERE that names rowids or seeks an index gives the program its rows, in the order it gives
/// them to SQLite.
#[test]
fn a_selective_filter_feeds_the_groups_as_in_stock() {
    let _serial = serial();
    asupersync::test_utils::run_test(|| async {
        let engines = Engines::open(SOUGHT).await;
        let (mut wrong, mut ran, mut apart) = (Vec::new(), 0_usize, 0_usize);
        for table in ["q", "o"] {
            // The row evaluator groups a TEMP table, whose rows it reads in the order of the
            // table (bd-group-row-order-9nfpv).
            let compiled = table == "o";
            engines.strict(compiled).await;
            for (filters, ordered) in [(SEEKING, compiled), (NARROWING, false)] {
                for filter in filters {
                    let row_order = ROW_ORDER_SHAPES.iter().filter(|_| ordered);
                    for shape in SOUGHT_SHAPES.iter().chain(row_order) {
                        let sql = shape.replace('@', table).replace('#', filter);
                        ran += 1;
                        let mut found = engines.differences(&sql, &[]).await;
                        // Prepared on a file, such a statement is compiled, without the indexes
                        // of a TEMP table. Which of them SQLite walks sets the order of groups
                        // that no ORDER BY tells apart, so there it may differ (bd-w4pr1.38.51).
                        if !compiled && UNORDERED_GROUPS.contains(shape) {
                            let all = found.len();
                            found.retain(|found| !found.starts_with("file, prepared"));
                            apart += all - found.len();
                        }
                        wrong.extend(found);
                    }
                }
            }
        }
        assert!(
            apart > 0,
            "a compiled TEMP grouping follows stock: drop its exception"
        );
        // An index named or ruled out by the statement.
        for hint in ["NOT INDEXED", "INDEXED BY o_sd"] {
            for filter in ["s = 'a' AND d > 8 AND id > 60", "s = 'b' AND d = 5"] {
                for shape in SOUGHT_SHAPES {
                    let sql = shape
                        .replace('@', &format!("o {hint}"))
                        .replace('#', filter);
                    ran += 1;
                    wrong.extend(engines.differences(&sql, &[]).await);
                }
            }
        }
        assert_none(&wrong, ran);
    });
}

/// The same with parameters, whose values and types are known only when the program runs.
#[test]
fn a_selective_filter_takes_parameters_as_in_stock() {
    let filters = [
        "id = ?1",
        "id = ?1 AND c <> ?2",
        "id IN (?1, ?2, ?1)",
        "id BETWEEN ?1 AND ?2",
        "c = ?1",
        "c IN (?1, ?2)",
        "c = ?1 AND id < ?2",
        "d BETWEEN ?1 AND ?2 AND x > 1",
        "s = 'a' AND d > ?1 AND d < ?2",
        "c = ?1 OR d = ?2",
        "id = ?1 OR c = ?2 OR id = ?2",
    ];
    let number = SqliteValue::Integer;
    let sets = [
        [number(3), number(9)],
        [number(9), number(3)],
        [number(4), number(4)],
        [SqliteValue::Text("3".into()), SqliteValue::Float(9.0)],
        [SqliteValue::Float(2.5), SqliteValue::Text("x".into())],
        [SqliteValue::Null, number(5)],
        [number(i64::MIN), number(i64::MAX)],
    ];
    let _serial = serial();
    asupersync::test_utils::run_test(|| async {
        let engines = Engines::open(SOUGHT).await;
        engines.strict(true).await;
        let (mut wrong, mut ran) = (Vec::new(), 0_usize);
        for filter in filters {
            for shape in SOUGHT_SHAPES {
                let sql = shape.replace('@', "o").replace('#', filter);
                for params in &sets {
                    // Stock refuses a value for which the statement has no parameter.
                    let params = &params[..if filter.contains("?2") { 2 } else { 1 }];
                    ran += 1;
                    wrong.extend(engines.differences(&sql, params).await);
                }
            }
        }
        assert_none(&wrong, ran);
    });
}

#[test]
fn names_resolve_and_misuse_fails_as_in_stock() {
    let _serial = serial();
    asupersync::test_utils::run_test(|| async {
        let engines = Engines::open(NAMES).await;
        let (mut wrong, mut rejected) = (Vec::new(), 0_usize);
        for sql in NAMED {
            rejected += usize::from(stock_rows(&engines.stock, sql, &[]).is_err());
            wrong.extend(
                engines
                    .compare(sql, &[], |ours, stock| ours.contains(stock))
                    .await,
            );
        }
        assert_none(&wrong, NAMED.len());
        assert_eq!(
            rejected, 9,
            "stock rejects the first two, the alias in an alias and six misuses"
        );
    });
}

/// An output expression that raises does so for a group that is output, not for one that HAVING or
/// OFFSET drops.
#[test]
fn an_expression_raises_only_for_a_group_that_is_output() {
    let _serial = serial();
    asupersync::test_utils::run_test(|| async {
        let engines = Engines::open(SCHEMA).await;
        engines.strict(true).await;
        let output = "SELECT g, json_extract(max(doc), '$[1]') FROM j GROUP BY g";
        let mut wrong = Vec::new();
        for (tail, raises) in [
            ("", true),
            ("HAVING g <> 2", false),
            ("LIMIT 1", false),
            ("LIMIT 2", true),
            ("LIMIT 2 OFFSET 2", false),
            ("ORDER BY g DESC LIMIT 2", false),
            ("ORDER BY count(*), g", true),
            ("HAVING g <> 2 ORDER BY 2 DESC", false),
        ] {
            let sql = format!("{output} {tail}");
            assert_eq!(
                stock_rows(&engines.stock, &sql, &[]).is_err(),
                raises,
                "stock: `{sql}`"
            );
            wrong.extend(engines.differences(&sql, &[]).await);
        }
        assert_none(&wrong, 8);
    });
}

#[test]
fn parameters_reach_expressions_and_sort_keys() {
    let _serial = serial();
    asupersync::test_utils::run_test(|| async {
        let engines = Engines::open(SCHEMA).await;
        engines.strict(true).await;
        let sql = "SELECT a, sum(b) * ?1 || ?2, count(*) FROM @ WHERE n > ?3 GROUP BY a \
                   HAVING count(*) > ?4 ORDER BY sum(b) % ?5 DESC, count(*) * ?1, a LIMIT ?6 OFFSET ?7";
        let sets: [[i64; 5]; 4] = [
            [0, 2, 7, 5, 1],
            [2, 0, 3, -1, 0],
            [-1, 1, 1, 100, 4],
            [9, 0, 5, 5, 0],
        ];
        let mut wrong = Vec::new();
        for table in TABLES {
            let sql = sql.replace('@', table);
            let prepared = engines.file.prepare(&sql).await.expect("prepare");
            for [n, count, modulus, limit, offset] in sets {
                let params = [
                    SqliteValue::Float(1.5),
                    SqliteValue::Text("!".into()),
                    SqliteValue::Integer(n),
                    SqliteValue::Integer(count),
                    SqliteValue::Integer(modulus),
                    SqliteValue::Integer(limit),
                    SqliteValue::Integer(offset),
                ];
                wrong.extend(engines.differences(&sql, &params).await);
                let rows = prepared.query_with_params(&params).await.expect("run");
                let rows: Vec<String> = rows
                    .iter()
                    .map(|row| {
                        let values: Vec<String> = row.values().iter().map(literal).collect();
                        values.join("|")
                    })
                    .collect();
                let expected = stock_rows(&engines.stock, &sql, &params).expect("stock");
                if rows != expected {
                    wrong.push(format!(
                        "prepared `{sql}` {params:?}: {rows:?}\n  stock {expected:?}"
                    ));
                }
            }
        }
        assert_none(&wrong, TABLES.len() * sets.len());
    });
}

/// Groups are collected in a hash table that gives up after its first 4,096 rows when hardly two of
/// them share a group. The statement then reads its rows a second time and sorts them. However the
/// WHERE is served, the second reading must find what the first would have: a seek repeated from
/// the middle of a leaf page ended at that page's last row, which left 192 of 19,550 groups.
#[test]
fn rows_read_again_after_the_hash_table_gives_up_match_stock() {
    let filters = [
        "1",
        "x > 100",
        "id > 450",
        "id >= 6000",
        "id < 11000",
        "id BETWEEN 450 AND 11000",
        "id > 450 AND x > 200",
        "d > 5",
        "d BETWEEN 3 AND 40",
        "d IN (1, 3, 5, 7, 9, 11, 13, 15, 17, 19, 21, 23, 25, 27, 29, 31, 33, 35, 37, 39, 41, 43)",
        "d < 20 OR id BETWEEN 5 AND 9000",
        "id < 3000 OR id > 8000",
    ];
    let shapes = [
        "SELECT k, count(*), sum(id), min(x) FROM t WHERE # GROUP BY k",
        "SELECT k, count(*), sum(id) FROM t WHERE # GROUP BY k ORDER BY 2 DESC, k DESC LIMIT 50",
        "SELECT count(*), sum(n), sum(s) FROM (SELECT k, count(*) n, sum(id) s FROM t WHERE # \
         GROUP BY k)",
    ];
    let _serial = serial();
    asupersync::test_utils::run_test(|| async {
        let engines = Engines::open(
            "CREATE TABLE t(id INTEGER PRIMARY KEY, k INTEGER, d INTEGER, x REAL);\
             WITH RECURSIVE i(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM i WHERE i < 12000) \
             INSERT INTO t SELECT i, i * 7919 % 9001, i % 50, i * 0.25 FROM i;\
             CREATE INDEX t_d ON t(d);",
        )
        .await;
        let mut wrong = Vec::new();
        for filter in filters {
            for shape in shapes {
                let sql = shape.replace('#', filter);
                // Thousands of rows say little in a message: how many differ, and where first.
                let expected = stock_rows(&engines.stock, &sql, &[]).expect("stock runs");
                for (name, conn) in [("file", &engines.file), ("memory", &engines.memory)] {
                    let got = our_rows(conn, &sql, Some(&[])).await.expect("runs");
                    if got != expected {
                        let at = got
                            .iter()
                            .zip(&expected)
                            .position(|(got, expected)| got != expected);
                        wrong.push(format!(
                            "{name}: `{sql}`: {} rows for {}, the first that differs at {at:?}",
                            got.len(),
                            expected.len()
                        ));
                    }
                }
            }
        }
        assert_none(&wrong, 2 * filters.len() * shapes.len());
    });
}

/// Beside a selective WHERE a grouped statement costs what its rows cost, not what the table does,
/// also where only the sort of the finished groups or an expression sets it apart from the plain
/// form.
#[test]
fn a_selective_filter_reads_only_its_rows() {
    // Some forty rows at most, a sort of them and of their groups.
    const MAX_OPCODES: u64 = 2_500;
    let filters = [
        "id IN (5, 50, 500, 5000)",
        "id = 5",
        "id BETWEEN 5000 AND 5020",
        "id <= 20",
        "c = 77",
        "c IN (5, 77)",
        "d BETWEEN 100 AND 101",
        "s = 'k1' AND d BETWEEN 100 AND 110",
        "d BETWEEN 100 AND 101 AND n > 2",
        "c = 77 OR d = 100",
        "c = 77 OR id = 3",
        "id IN (3, 4000) OR c = 77",
    ];
    let shapes = [
        "SELECT n, count(*), sum(id) FROM t WHERE # GROUP BY n",
        "SELECT n, count(*), sum(id) FROM t WHERE # GROUP BY n ORDER BY 2 DESC, 1 LIMIT 3",
        "SELECT n, round(avg(id), 2) FROM t WHERE # GROUP BY n",
        "SELECT n, count(DISTINCT c) FROM t WHERE # GROUP BY n ORDER BY 2, 1",
        "SELECT d, count(*) FROM t WHERE # GROUP BY d ORDER BY d DESC LIMIT 5",
    ];
    let _serial = serial();
    asupersync::test_utils::run_test(|| async {
        let mut ran: Vec<Vec<(String, u64)>> = Vec::new();
        for rows in [10_000_u32, 40_000] {
            // Twenty rows to a value of `c` and to a value of `d` at either size.
            let schema = format!(
                "CREATE TABLE t(id INTEGER PRIMARY KEY, c INTEGER, d INTEGER, n INTEGER, s TEXT);\
                 WITH RECURSIVE i(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM i WHERE i < {rows}) \
                 INSERT INTO t SELECT i, i * 7 % ({rows} / 20), i * 11 % ({rows} / 20), i % 5, \
                 'k' || (i % 4) FROM i;\
                 CREATE INDEX t_c ON t(c);\
                 CREATE INDEX t_d ON t(d);\
                 CREATE INDEX t_sd ON t(s, d);"
            );
            let engines = Engines::open(&schema).await;
            engines.strict(true).await;
            let mut counts = Vec::new();
            // The last one reads the table.
            for filter in filters.into_iter().chain(["n > 2"]) {
                for shape in shapes {
                    // Beside one end of a range of rowids stock walks an index that holds the
                    // groups in order, and so does fsqlite. Beside the control's filter the LIMIT
                    // ends such a walk early.
                    if ["id <= 20", "n > 2"].contains(&filter) && shape.contains("GROUP BY d") {
                        continue;
                    }
                    let sql = shape.replace('#', filter);
                    set_hot_path_profile_enabled(true);
                    reset_hot_path_profile();
                    let ours = our_rows(&engines.file, &sql, Some(&[])).await;
                    let opcodes = hot_path_profile_snapshot().vdbe.opcodes_executed_total;
                    set_hot_path_profile_enabled(false);
                    assert_eq!(ours, stock_rows(&engines.stock, &sql, &[]), "`{sql}`");
                    counts.push((sql, opcodes));
                }
            }
            ran.push(counts);
        }
        let (small, large) = (&ran[0], &ran[1]);
        let sought = small
            .iter()
            .position(|(sql, _)| sql.contains("WHERE n > 2 "))
            .expect("the control ran");
        assert_eq!(small.len() - sought, shapes.len() - 1, "the control");
        for ((sql, small), (_, large)) in small.iter().zip(large).take(sought) {
            assert!(
                *small > 0 && *small <= MAX_OPCODES && *large <= MAX_OPCODES,
                "`{sql}` ran {small} opcodes over 10,000 rows and {large} over 40,000"
            );
        }
        for (sql, large) in &large[sought..] {
            assert!(
                *large > 40_000,
                "the counter saw no scan in `{sql}`: {large}"
            );
        }
    });
}

/// The work around the aggregates is per group, not per row.
#[test]
fn output_expressions_and_sort_keys_cost_nothing_per_row() {
    const ROWS: u64 = 20_000;
    let _serial = serial();
    asupersync::test_utils::run_test(|| async {
        let schema = format!(
            "CREATE TABLE t(id INTEGER PRIMARY KEY, a INTEGER, n INTEGER);\
             WITH RECURSIVE c(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM c WHERE i < {ROWS}) \
             INSERT INTO t SELECT i, i % 50, i % 7 FROM c;"
        );
        let engines = Engines::open(&schema).await;
        engines.strict(true).await;
        set_hot_path_profile_enabled(true);
        let mut counts = Vec::new();
        for sql in [
            "SELECT a, sum(n), count(*) FROM t GROUP BY a",
            "SELECT a, sum(n) * 1.0 / count(*) FROM t GROUP BY a",
            "SELECT a, sum(n), count(*) c FROM t GROUP BY a ORDER BY c DESC, 2 LIMIT 10",
            "SELECT a % 50 k, sum(n), count(*) FROM t GROUP BY 1 ORDER BY 2 DESC",
        ] {
            reset_hot_path_profile();
            our_rows(&engines.file, sql, Some(&[])).await.expect("runs");
            counts.push((sql, hot_path_profile_snapshot().vdbe.opcodes_executed_total));
        }
        set_hot_path_profile_enabled(false);
        let plain = counts[0].1;
        assert!(plain > ROWS, "the counter saw no scan: {counts:?}");
        for (sql, count) in &counts[1..3] {
            assert!(
                *count < plain + 50 * 60,
                "`{sql}` ran {count} opcodes, the plain aggregates {plain}"
            );
        }
        // Its key is an expression, computed per row.
        assert!(
            counts[3].1 < plain + 4 * ROWS,
            "`{}` ran {} opcodes, the plain aggregates {plain}",
            counts[3].0,
            counts[3].1
        );
    });
}
