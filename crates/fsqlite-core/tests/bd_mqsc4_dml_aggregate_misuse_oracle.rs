//! bd-mqsc4: stock SQLite refuses an aggregate or window call that stands,
//! outside any subquery, in an UPDATE's SET value or WHERE, a DELETE's WHERE,
//! a one-row INSERT ... VALUES term, or an upsert's DO UPDATE SET value or
//! WHERE: "misuse of aggregate function NAME()" ("window function" for an
//! OVER call), when it prepares the statement. fsqlite ran `UPDATE t SET
//! w = count(*)` and wrote NULL, at top level and in trigger bodies (where
//! stock refuses the statement that would fire the trigger, whatever its
//! WHEN).
//!
//! Stock resolves those expressions in that order and stops at the first that
//! fails; inside one it walks a call before its arguments and keeps the last
//! misuse it records, and a name it cannot resolve there wins over a misuse.
//! The probes pin each of those choices, the calls that stay legal (inside a
//! subquery, the two-argument scalar max()/min(), an INSERT ... SELECT), and
//! the table left unchanged. Each probe runs on bundled SQLite 3.54.1 and on
//! fsqlite, on `:memory:` and on a file, directly and prepared; its outcome
//! (its rows, or its error text) must equal stock's and is pinned to stock's
//! so the comparison cannot pass vacuously.

use fsqlite_core::connection::Connection;
use fsqlite_types::value::SqliteValue;

fn render_fsqlite(value: &SqliteValue) -> String {
    match value {
        SqliteValue::Null => "NULL".into(),
        SqliteValue::Integer(n) => n.to_string(),
        SqliteValue::Float(f) => format!("{f:?}"),
        SqliteValue::Text(s) => format!("'{s}'"),
        SqliteValue::Blob(b) => format!("x{b:02x?}"),
    }
}

fn render_stock(value: &rusqlite::types::Value) -> String {
    match value {
        rusqlite::types::Value::Null => "NULL".into(),
        rusqlite::types::Value::Integer(n) => n.to_string(),
        rusqlite::types::Value::Real(f) => format!("{f:?}"),
        rusqlite::types::Value::Text(s) => format!("'{s}'"),
        rusqlite::types::Value::Blob(b) => format!("x{b:02x?}"),
    }
}

/// Prepare `sql` on stock and step it to the end: its rows, or the error of
/// the prepare or of a step.
fn stock_outcome(conn: &rusqlite::Connection, sql: &str) -> String {
    let result = (|| -> rusqlite::Result<Vec<Vec<String>>> {
        let mut statement = conn.prepare(sql)?;
        let columns = statement.column_count();
        let mut rows = Vec::new();
        let mut cursor = statement.query([])?;
        while let Some(row) = cursor.next()? {
            rows.push(
                (0..columns)
                    .map(|i| render_stock(&row.get_unwrap::<_, rusqlite::types::Value>(i)))
                    .collect(),
            );
        }
        Ok(rows)
    })();
    match result {
        Ok(rows) => format!("rows={rows:?}"),
        Err(
            rusqlite::Error::SqliteFailure(_, Some(message))
            | rusqlite::Error::SqlInputError { msg: message, .. },
        ) => format!("error: {message}"),
        Err(error) => format!("error: {error}"),
    }
}

/// `sql` on fsqlite, run directly (`Connection::query`) or prepared first (a
/// prepared SELECT is queried, a prepared DML statement executed). DDL
/// probes always run directly.
async fn fsqlite_outcome(conn: &Connection, sql: &str, prepared: bool) -> String {
    let preparable = ["SELECT", "INSERT", "UPDATE", "DELETE", "WITH"]
        .iter()
        .any(|keyword| sql.starts_with(keyword));
    let result = if prepared && preparable {
        match conn.prepare(sql).await {
            Ok(statement) if sql.starts_with("SELECT") => statement.query().await,
            Ok(statement) => statement.execute().await.map(|_| Vec::new()),
            Err(error) => Err(error),
        }
    } else {
        conn.query(sql).await
    };
    match result {
        Ok(rows) => {
            let rows: Vec<Vec<String>> = rows
                .iter()
                .map(|row| row.values().iter().map(render_fsqlite).collect())
                .collect();
            format!("rows={rows:?}")
        }
        Err(error) => format!("error: {error}"),
    }
}

/// Setup statements, then probes, each with the outcome stock must give.
struct Scenario {
    name: &'static str,
    setup: &'static [&'static str],
    probes: &'static [(&'static str, &'static str)],
}

const NO_ROWS: &str = "rows=[]";
const COUNT: &str = "error: misuse of aggregate function count()";
const SUM: &str = "error: misuse of aggregate function sum()";
const UNCHANGED: &str = "rows=[[\"1\", \"0\", \"0\"], [\"2\", \"5\", \"5\"]]";
const CHECK: &str = "SELECT i, w, v FROM src ORDER BY i";
const FIRE: &str = "INSERT INTO t VALUES (5)";
const DROP: &str = "DROP TRIGGER tr";

const SETUP: &[&str] = &[
    "CREATE TABLE src(i INTEGER PRIMARY KEY, w, v)",
    "INSERT INTO src VALUES (1, 0, 0), (2, 5, 5)",
    "CREATE TABLE t(n)",
];

const SCENARIOS: &[Scenario] = &[
    Scenario {
        name: "UPDATE SET and WHERE",
        setup: SETUP,
        probes: &[
            ("UPDATE src SET w = count(*)", COUNT),
            ("UPDATE src SET w = max(w, count(*)) WHERE 0", COUNT),
            ("UPDATE src SET w = count(*) WHERE i = 5", COUNT),
            ("UPDATE src SET w = sum(w) WHERE i = 1", SUM),
            ("UPDATE src SET w = w + 1 WHERE count(*) > 0", COUNT),
            ("UPDATE src SET w = count() WHERE i = 2", COUNT),
            (
                "UPDATE src SET w = group_concat(w)",
                "error: misuse of aggregate function group_concat()",
            ),
            (
                "UPDATE src SET w = COUNT(*)",
                "error: misuse of aggregate function COUNT()",
            ),
            (
                "UPDATE src SET w = sum(w) OVER ()",
                "error: misuse of window function sum()",
            ),
            (
                "UPDATE src SET w = count(*) + total(w) OVER ()",
                "error: misuse of window function total()",
            ),
            ("UPDATE src SET (w, v) = (count(*), 1)", COUNT),
            ("UPDATE src SET w = CASE WHEN 1 THEN count(*) END", COUNT),
            ("UPDATE src SET w = count(*) FILTER (WHERE w > 0)", COUNT),
            ("UPDATE src SET w = 1 WHERE w IN (count(*), 2)", COUNT),
            ("UPDATE src SET w = rowid + count(*)", COUNT),
            ("UPDATE src AS s SET w = s.w + count(*)", COUNT),
            ("UPDATE main.src SET w = main.src.w + count(*)", COUNT),
            // The last misuse of the expression, walked top-down.
            ("UPDATE src SET w = sum(count(*))", COUNT),
            ("UPDATE src SET w = count(*) + sum(w)", SUM),
            // The first expression that fails: SET values in order, then WHERE.
            ("UPDATE src SET w = sum(w), v = count(*)", SUM),
            ("UPDATE src SET w = sum(w) WHERE count(*) > 1", SUM),
            ("UPDATE src SET w = count(*) WHERE nosuch", COUNT),
            // A name that does not resolve wins, in the same or an earlier expression.
            (
                "UPDATE src SET w = nosuch + count(*)",
                "error: no such column: nosuch",
            ),
            (
                "UPDATE src SET w = count(*) + nosuch",
                "error: no such column: nosuch",
            ),
            (
                "UPDATE src SET w = count(nosuch)",
                "error: no such column: nosuch",
            ),
            (
                "UPDATE src SET w = nosuch, v = count(*)",
                "error: no such column: nosuch",
            ),
            (
                "UPDATE src SET w = 1 WHERE nosuch AND count(*)",
                "error: no such column: nosuch",
            ),
            (
                "UPDATE src AS s SET w = src.w + count(*)",
                "error: no such column: src.w",
            ),
            (CHECK, UNCHANGED),
        ],
    },
    Scenario {
        name: "DELETE WHERE",
        setup: SETUP,
        probes: &[
            ("DELETE FROM src WHERE count(*) > 0", COUNT),
            (
                "DELETE FROM src WHERE i = max(1)",
                "error: misuse of aggregate function max()",
            ),
            ("DELETE FROM src WHERE sum(i) + count(*)", COUNT),
            ("DELETE FROM src WHERE rowid = sum(1)", SUM),
            (
                "DELETE FROM src WHERE nosuch = count(*)",
                "error: no such column: nosuch",
            ),
            (CHECK, UNCHANGED),
        ],
    },
    Scenario {
        name: "one-row INSERT VALUES and upsert DO UPDATE",
        setup: SETUP,
        probes: &[
            ("INSERT INTO src VALUES (3, count(*), 1)", COUNT),
            ("INSERT INTO src(i, w) VALUES (4, sum(1))", SUM),
            ("INSERT INTO src VALUES (1, count(*), sum(2))", COUNT),
            ("INSERT INTO src(i) VALUES (count(*), 1)", COUNT),
            (
                "INSERT INTO src(nosuch) VALUES (count(*))",
                "error: table src has no column named nosuch",
            ),
            (
                "INSERT INTO src VALUES (nosuch, count(*), 1)",
                "error: no such column: nosuch",
            ),
            (
                "INSERT INTO src VALUES (1, 1, 1) ON CONFLICT(i) DO UPDATE SET w = count(*)",
                COUNT,
            ),
            (
                "INSERT INTO src VALUES (1, 1, 1) ON CONFLICT(i) DO UPDATE SET w = 2 WHERE sum(1)",
                SUM,
            ),
            (CHECK, UNCHANGED),
        ],
    },
    Scenario {
        name: "calls that stay legal",
        setup: SETUP,
        probes: &[
            (
                "UPDATE src SET w = (SELECT count(*) FROM src) WHERE i = 2",
                NO_ROWS,
            ),
            ("UPDATE src SET w = max(w, 3) WHERE i = 1", NO_ROWS),
            (
                "UPDATE src SET v = v + 1 WHERE i IN (SELECT count(*) FROM src)",
                NO_ROWS,
            ),
            ("DELETE FROM src WHERE i = max(1, 2) AND 0", NO_ROWS),
            (
                "INSERT INTO src SELECT 5, count(*), sum(v) FROM src",
                NO_ROWS,
            ),
            (
                "INSERT INTO src VALUES (6, (SELECT max(i) FROM src), min(1, 2))",
                NO_ROWS,
            ),
            (
                CHECK,
                "rows=[[\"1\", \"3\", \"0\"], [\"2\", \"2\", \"6\"], [\"5\", \"2\", \"6\"], \
                 [\"6\", \"5\", \"1\"]]",
            ),
        ],
    },
    Scenario {
        name: "trigger bodies refuse the statement that fires them",
        setup: SETUP,
        probes: &[
            (
                "CREATE TRIGGER tr AFTER INSERT ON t BEGIN \
                 UPDATE src SET w = count(*) WHERE NEW.n = 6; END",
                NO_ROWS,
            ),
            (FIRE, COUNT),
            (DROP, NO_ROWS),
            (
                "CREATE TRIGGER tr AFTER INSERT ON t WHEN 0 BEGIN \
                 UPDATE src SET w = max(w, total(w)); END",
                NO_ROWS,
            ),
            (FIRE, "error: misuse of aggregate function total()"),
            (DROP, NO_ROWS),
            (
                "CREATE TRIGGER tr AFTER INSERT ON t BEGIN \
                 UPDATE src SET w = sum(w) OVER () WHERE 0; END",
                NO_ROWS,
            ),
            (FIRE, "error: misuse of window function sum()"),
            (DROP, NO_ROWS),
            (
                "CREATE TRIGGER tr AFTER INSERT ON t BEGIN \
                 UPDATE src SET w = count(*), v = NEW.nosuch; END",
                NO_ROWS,
            ),
            (FIRE, COUNT),
            (DROP, NO_ROWS),
            (
                "CREATE TRIGGER tr AFTER INSERT ON t BEGIN \
                 UPDATE src SET w = NEW.nosuch, v = count(*); END",
                NO_ROWS,
            ),
            (FIRE, "error: no such column: NEW.nosuch"),
            (DROP, NO_ROWS),
            (
                "CREATE TRIGGER tr AFTER INSERT ON t BEGIN \
                 INSERT INTO src VALUES (NEW.n + 100, count(*), 1); END",
                NO_ROWS,
            ),
            (FIRE, COUNT),
            (DROP, NO_ROWS),
            (
                "CREATE TRIGGER tr AFTER INSERT ON t BEGIN \
                 INSERT INTO src VALUES (count(*), NEW.nosuch, 1); END",
                NO_ROWS,
            ),
            (FIRE, COUNT),
            (DROP, NO_ROWS),
            (
                "CREATE TRIGGER tr AFTER INSERT ON t BEGIN \
                 INSERT INTO src VALUES (NEW.nosuch, count(*), 1); END",
                NO_ROWS,
            ),
            (FIRE, "error: no such column: NEW.nosuch"),
            (DROP, NO_ROWS),
            (
                "CREATE TRIGGER tr AFTER INSERT ON t BEGIN INSERT INTO src VALUES (NEW.n, 1, 1) \
                 ON CONFLICT(i) DO UPDATE SET w = count(*); END",
                NO_ROWS,
            ),
            (FIRE, COUNT),
            (DROP, NO_ROWS),
            (
                "CREATE TRIGGER tr AFTER INSERT ON t BEGIN INSERT INTO src VALUES (NEW.n, 1, 1) \
                 ON CONFLICT(i) DO UPDATE SET w = 2 WHERE sum(1); END",
                NO_ROWS,
            ),
            (FIRE, SUM),
            (DROP, NO_ROWS),
            (
                "CREATE TRIGGER tr AFTER INSERT ON t BEGIN \
                 UPDATE src SET w = 1 WHERE count(*) > NEW.n; END",
                NO_ROWS,
            ),
            (FIRE, COUNT),
            (DROP, NO_ROWS),
            (
                "CREATE TRIGGER tr AFTER INSERT ON t BEGIN \
                 DELETE FROM src WHERE sum(i) > NEW.n; END",
                NO_ROWS,
            ),
            (FIRE, SUM),
            (DROP, NO_ROWS),
            ("SELECT count(*) FROM t", "rows=[[\"0\"]]"),
            (CHECK, UNCHANGED),
            // Legal: an aggregate inside a subquery fires and writes.
            (
                "CREATE TRIGGER tr AFTER INSERT ON t BEGIN \
                 UPDATE src SET w = (SELECT count(*) FROM src) + NEW.n WHERE i = 2; END",
                NO_ROWS,
            ),
            (FIRE, NO_ROWS),
            ("SELECT count(*) FROM t", "rows=[[\"1\"]]"),
            (CHECK, "rows=[[\"1\", \"0\", \"0\"], [\"2\", \"7\", \"5\"]]"),
        ],
    },
    Scenario {
        name: "UPDATE FROM with aggregates and windows in SET",
        setup: &[
            "CREATE TABLE src(i INTEGER PRIMARY KEY, w, v)",
            "INSERT INTO src VALUES (1, 0, 0), (2, 5, 5), (3, 9, 9)",
            "CREATE TABLE t(n)",
            "CREATE TABLE wr(k TEXT PRIMARY KEY, w INT) WITHOUT ROWID",
            "INSERT INTO wr VALUES ('a', 1), ('b', 2)",
        ],
        probes: &[
            // Stock runs UPDATE ... FROM with an aggregate in SET as an aggregate
            // query with no GROUP BY: 1 output row, bare columns from the first
            // join row (or the lone min/max row), updating that 1 target row.
            ("UPDATE src SET w = count(*) FROM (SELECT 1 AS x)", NO_ROWS),
            (
                CHECK,
                "rows=[[\"1\", \"3\", \"0\"], [\"2\", \"5\", \"5\"], [\"3\", \"9\", \"9\"]]",
            ),
            (
                "UPDATE src SET v = count(*) + src.i FROM (SELECT 1 UNION ALL SELECT 2)",
                NO_ROWS,
            ),
            (
                CHECK,
                "rows=[[\"1\", \"3\", \"7\"], [\"2\", \"5\", \"5\"], [\"3\", \"9\", \"9\"]]",
            ),
            (
                "UPDATE src SET w = total(f.x), v = f.x \
                 FROM (SELECT 3 AS x UNION ALL SELECT 4) AS f WHERE src.i > 1",
                NO_ROWS,
            ),
            (
                CHECK,
                "rows=[[\"1\", \"3\", \"7\"], [\"2\", \"14.0\", \"3\"], [\"3\", \"9\", \"9\"]]",
            ),
            (
                "UPDATE src SET w = min(f.x) \
                 FROM (SELECT 5 AS x UNION ALL SELECT 4) AS f WHERE src.i >= 2",
                NO_ROWS,
            ),
            (
                CHECK,
                "rows=[[\"1\", \"3\", \"7\"], [\"2\", \"4\", \"3\"], [\"3\", \"9\", \"9\"]]",
            ),
            // Lone max() selects bare target rowid from the row achieving max(src.v) (row 3).
            (
                "UPDATE src SET w = max(src.v) + 100 FROM (SELECT 1 AS x)",
                NO_ROWS,
            ),
            (
                CHECK,
                "rows=[[\"1\", \"3\", \"7\"], [\"2\", \"4\", \"3\"], [\"3\", \"109\", \"9\"]]",
            ),
            // Empty join with an aggregate produces a NULL target locator and updates nothing.
            (
                "UPDATE src SET w = count(*) FROM (SELECT 1 AS x) WHERE src.i > 100",
                NO_ROWS,
            ),
            (
                CHECK,
                "rows=[[\"1\", \"3\", \"7\"], [\"2\", \"4\", \"3\"], [\"3\", \"109\", \"9\"]]",
            ),
            // Window functions in UPDATE ... FROM SET update every joined target row.
            (
                "UPDATE src SET w = count(*) OVER () FROM (SELECT 1)",
                NO_ROWS,
            ),
            (
                CHECK,
                "rows=[[\"1\", \"3\", \"7\"], [\"2\", \"3\", \"3\"], [\"3\", \"3\", \"9\"]]",
            ),
            (
                "UPDATE src SET v = row_number() OVER (ORDER BY src.i DESC) FROM (SELECT 1)",
                NO_ROWS,
            ),
            (
                CHECK,
                "rows=[[\"1\", \"3\", \"3\"], [\"2\", \"3\", \"2\"], [\"3\", \"3\", \"1\"]]",
            ),
            // Row-value SET with aggregates in UPDATE ... FROM.
            (
                "UPDATE src SET (w, v) = (count(*), sum(f.x)) \
                 FROM (SELECT 10 AS x UNION ALL SELECT 20) AS f WHERE src.i >= 2",
                NO_ROWS,
            ),
            (
                CHECK,
                "rows=[[\"1\", \"3\", \"3\"], [\"2\", \"4\", \"60\"], [\"3\", \"3\", \"1\"]]",
            ),
            // WITHOUT ROWID target: aggregate updates 1 row; empty join updates nothing.
            ("UPDATE wr SET w = count(*) + 10 FROM (SELECT 1 AS x)", NO_ROWS),
            (
                "UPDATE wr SET w = count(*) FROM (SELECT 1 AS x) WHERE wr.k = 'zzz'",
                NO_ROWS,
            ),
            (
                "SELECT k, w FROM wr ORDER BY k",
                "rows=[[\"'a'\", \"12\"], [\"'b'\", \"2\"]]",
            ),
            // Triggers fire once for the matched aggregate row and zero times on an empty join.
            (
                "CREATE TRIGGER tr_upd AFTER UPDATE ON src BEGIN \
                 INSERT INTO t VALUES (NEW.i * 100 + NEW.w); END",
                NO_ROWS,
            ),
            ("UPDATE src SET w = count(*) FROM (SELECT 1 AS x)", NO_ROWS),
            (
                "UPDATE src SET w = count(*) FROM (SELECT 1 AS x) WHERE 0",
                NO_ROWS,
            ),
            ("SELECT n FROM t ORDER BY rowid", "rows=[[\"103\"]]"),
        ],
    },
    Scenario {
        name: "UPDATE FROM misuse in WHERE, nested aggregates, and trigger bodies",
        setup: SETUP,
        probes: &[
            (
                "UPDATE src SET w = 1 FROM (SELECT 1 AS x) WHERE count(*) > 0",
                COUNT,
            ),
            (
                "UPDATE src SET w = count(*) FROM (SELECT 1 AS x) WHERE count(*) > 0",
                "error: misuse of aggregate: count()",
            ),
            (
                "UPDATE src SET w = 1 FROM (SELECT 1 AS x) WHERE sum(w) OVER () > 0",
                "error: misuse of window function sum()",
            ),
            (
                "UPDATE src SET w = sum(count(*)) FROM (SELECT 1 AS x)",
                COUNT,
            ),
            (
                "UPDATE src SET w = nosuch FROM (SELECT 1 AS x) WHERE count(*) > 0",
                "error: no such column: nosuch",
            ),
            (
                "UPDATE src SET nosuch_target = count(*) FROM (SELECT 1 AS x)",
                "error: no such column: nosuch_target",
            ),
            (
                "UPDATE src SET w = 1 FROM (SELECT 1 AS x) WHERE nosuch AND count(*) > 0",
                "error: no such column: nosuch",
            ),
            (
                "CREATE TRIGGER tr AFTER INSERT ON t BEGIN \
                 UPDATE src SET w = 1 FROM (SELECT 1 AS x) WHERE count(*) > 0; END",
                NO_ROWS,
            ),
            (FIRE, COUNT),
            (DROP, NO_ROWS),
            (
                "CREATE TRIGGER tr AFTER INSERT ON t BEGIN \
                 UPDATE src SET w = count(*) FROM (SELECT 1 AS x); END",
                NO_ROWS,
            ),
            (FIRE, NO_ROWS),
            (DROP, NO_ROWS),
            ("SELECT count(*) FROM t", "rows=[[\"1\"]]"),
            (CHECK, "rows=[[\"1\", \"2\", \"0\"], [\"2\", \"5\", \"5\"]]"),
        ],
    },
    Scenario {
        name: "multi-row INSERT VALUES aggregates and windows",
        setup: SETUP,
        probes: &[
            // 2 rows with an aggregate in either row keeps SF_MultiValue -> error.
            (
                "INSERT INTO src VALUES (10, sum(5), 1), (11, 1, 1)",
                "error: misuse of aggregate: sum()",
            ),
            (
                "INSERT INTO src VALUES (10, 1, 1), (11, count(*), 1)",
                "error: misuse of aggregate: count()",
            ),
            // 3 rows: row 1 aggregate + constant rows 2..3 starts coroutine -> accepted.
            (
                "INSERT INTO src VALUES (10, sum(5), 1), (11, 1, 1), (12, 2, 2)",
                NO_ROWS,
            ),
            // 3 rows: row 2 aggregate blocks coroutine on both (1,2) and (2,3) -> error.
            (
                "INSERT INTO src VALUES (20, 1, 1), (21, sum(5), 1), (22, 2, 2)",
                "error: misuse of aggregate: sum()",
            ),
            // 3 rows: constant rows 1..2 starts coroutine, row 3 aggregate -> accepted.
            (
                "INSERT INTO src VALUES (20, 1, 1), (21, 2, 2), (22, count(*), 3)",
                NO_ROWS,
            ),
            // 4 rows: count(*) in row 3 or row 4 -> accepted (=1).
            (
                "INSERT INTO src VALUES (30, 1, 1), (31, 2, 2), (32, count(*), 3), (33, 4, 4)",
                NO_ROWS,
            ),
            (
                "INSERT INTO src VALUES (40, 1, 1), (41, 2, 2), (42, 3, 3), (43, count(*), 4)",
                NO_ROWS,
            ),
            // Non-deterministic random() in row 1 or 2 prevents coroutine -> row 3 errors.
            (
                "INSERT INTO src VALUES (50, random(), 1), (51, 2, 2), (52, sum(5), 3)",
                "error: misuse of aggregate: sum()",
            ),
            (
                "INSERT INTO src VALUES (50, 1, 1), (51, random(), 2), (52, sum(5), 3)",
                "error: misuse of aggregate: sum()",
            ),
            // Affinity (CAST) in row 1 prevents coroutine on (1,2) -> row 3 errors.
            (
                "INSERT INTO src VALUES (50, CAST(1 AS INT), 1), (51, 2, 2), (52, sum(5), 3)",
                "error: misuse of aggregate: sum()",
            ),
            // WITH clause disables the VALUES co-routine -> row 3 errors.
            (
                "WITH c AS (SELECT 1) INSERT INTO src VALUES (50, 1, 1), (51, 2, 2), (52, count(*), 3)",
                "error: misuse of aggregate: count()",
            ),
            // Window functions disable multiSelectValues -> accepted in any row (even paired with aggregate).
            (
                "INSERT INTO src VALUES (60, count(*) OVER (), 1), (61, 2, 2)",
                NO_ROWS,
            ),
            (
                "INSERT INTO src VALUES (70, sum(5), 1), (71, count(*) OVER (), 2)",
                NO_ROWS,
            ),
            // Name resolution errors still win over multi-row VALUES aggregate misuse.
            (
                "INSERT INTO src VALUES (80, nosuch, 1), (81, count(*), 2)",
                "error: no such column: nosuch",
            ),
            // Nested aggregate in an accepted multi-row VALUES still fails at prepare.
            (
                "INSERT INTO src VALUES (80, 1, 1), (81, 2, 2), (82, sum(count(*)), 3)",
                COUNT,
            ),
            (
                "SELECT i, w, v FROM src WHERE i >= 10 ORDER BY i",
                "rows=[[\"10\", \"5\", \"1\"], [\"11\", \"1\", \"1\"], [\"12\", \"2\", \"2\"], \
                 [\"20\", \"1\", \"1\"], [\"21\", \"2\", \"2\"], [\"22\", \"1\", \"3\"], \
                 [\"30\", \"1\", \"1\"], [\"31\", \"2\", \"2\"], [\"32\", \"1\", \"3\"], [\"33\", \"4\", \"4\"], \
                 [\"40\", \"1\", \"1\"], [\"41\", \"2\", \"2\"], [\"42\", \"3\", \"3\"], [\"43\", \"1\", \"4\"], \
                 [\"60\", \"1\", \"1\"], [\"61\", \"2\", \"2\"], \
                 [\"70\", \"5\", \"1\"], [\"71\", \"1\", \"2\"]]",
            ),
            // Trigger body multi-row VALUES: SQLite re-parses triggers with
            // db->init.busy == 1, disabling the co-routine for both 2-row and
            // 3-row VALUES with aggregates.
            (
                "CREATE TRIGGER tr AFTER INSERT ON t BEGIN \
                 INSERT INTO src VALUES (90, 1, 1), (91, count(*), 2); END",
                NO_ROWS,
            ),
            (FIRE, "error: misuse of aggregate: count()"),
            (DROP, NO_ROWS),
            (
                "CREATE TRIGGER tr AFTER INSERT ON t BEGIN \
                 INSERT INTO src VALUES (90, 1, 1), (91, 2, 2), (92, count(*), 3); END",
                NO_ROWS,
            ),
            (FIRE, "error: misuse of aggregate: count()"),
            (DROP, NO_ROWS),
        ],
    },
];

#[test]
fn aggregates_in_dml_values_and_filters_are_refused_like_stock() {
    let mut expected: Vec<Vec<String>> = Vec::new();
    for scenario in SCENARIOS {
        let stock = rusqlite::Connection::open_in_memory().unwrap();
        for sql in scenario.setup {
            stock
                .execute_batch(sql)
                .unwrap_or_else(|error| panic!("{}: stock setup `{sql}`: {error}", scenario.name));
        }
        let outcomes: Vec<String> = scenario
            .probes
            .iter()
            .map(|(sql, _)| stock_outcome(&stock, sql))
            .collect();
        // Not vacuous: stock gives each pinned outcome.
        for ((sql, pinned), stock_gave) in scenario.probes.iter().zip(&outcomes) {
            assert_eq!(stock_gave, pinned, "{}: stock on `{sql}`", scenario.name);
        }
        expected.push(outcomes);
    }
    asupersync::test_utils::run_test(|| async {
        for file_backed in [false, true] {
            for prepared in [false, true] {
                for (scenario, expected) in SCENARIOS.iter().zip(&expected) {
                    let dir = tempfile::tempdir().unwrap();
                    let path = if file_backed {
                        dir.path().join("bd_mqsc4.db").to_str().unwrap().to_owned()
                    } else {
                        ":memory:".to_owned()
                    };
                    let conn = Connection::open(&path).await.unwrap();
                    for sql in scenario.setup {
                        conn.execute(sql).await.unwrap_or_else(|error| {
                            panic!("{}: fsqlite setup `{sql}`: {error}", scenario.name)
                        });
                    }
                    for ((sql, _), expected) in scenario.probes.iter().zip(expected) {
                        let got = fsqlite_outcome(&conn, sql, prepared).await;
                        assert_eq!(
                            &got, expected,
                            "{} (file_backed={file_backed} prepared={prepared}): `{sql}`",
                            scenario.name
                        );
                    }
                }
            }
        }
    });
}
