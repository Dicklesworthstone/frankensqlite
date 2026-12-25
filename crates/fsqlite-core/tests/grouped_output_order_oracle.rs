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
