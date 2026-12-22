//! bd-xmtrp — Oracle-parity e2e: column-resolution & ambiguity error parity.
//!
//! Like the misuse checks, these confirm frank's name-resolution errors match
//! SQLite's: an unqualified column that exists in two joined tables is
//! "ambiguous column name" (but a qualified reference, or a column unique to one
//! side, resolves fine); a missing column/table errors; and an output-column
//! ALIAS is visible in ORDER BY but NOT in WHERE (where SQLite reports "no such
//! column"). The shared comparison treats (Err,Err) as agreement and flags a
//! divergence (one engine errors, the other succeeds).
#![recursion_limit = "512"]

use fsqlite::Connection;
use fsqlite_types::SqliteValue;

fn render_frank(v: &SqliteValue) -> String {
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

async fn frank_rows(conn: &Connection, sql: &str) -> Result<Vec<Vec<String>>, String> {
    let rows = conn.query(sql).await.map_err(|e| e.to_string())?;
    Ok(rows
        .iter()
        .map(|row| row.values().iter().map(render_frank).collect())
        .collect())
}

/// SQLite's own message: rusqlite's display of an error that carries an
/// offset adds the statement and the offset to it.
fn stock_message(error: rusqlite::Error) -> String {
    match error {
        rusqlite::Error::SqlInputError { msg, .. } => msg,
        other => other.to_string(),
    }
}

fn sqlite_rows(conn: &rusqlite::Connection, sql: &str) -> Result<Vec<Vec<String>>, String> {
    let mut stmt = conn.prepare(sql).map_err(stock_message)?;
    let n = stmt.column_count();
    stmt.query_map([], |row| {
        let mut out = Vec::with_capacity(n);
        for i in 0..n {
            let v: rusqlite::types::Value = row.get_unwrap(i);
            out.push(match v {
                rusqlite::types::Value::Null => "NULL".to_owned(),
                rusqlite::types::Value::Integer(x) => x.to_string(),
                rusqlite::types::Value::Real(f) => format!("{f}"),
                rusqlite::types::Value::Text(s) => format!("'{s}'"),
                rusqlite::types::Value::Blob(b) => format!(
                    "X'{}'",
                    b.iter().map(|x| format!("{x:02X}")).collect::<String>()
                ),
            });
        }
        Ok(out)
    })
    .map_err(|e| e.to_string())?
    .collect::<Result<Vec<_>, _>>()
    .map_err(|e| e.to_string())
}

async fn check(f: &Connection, r: &rusqlite::Connection, queries: &[&str], label: &str) {
    let mut mismatches = Vec::new();
    for q in queries {
        match (frank_rows(f, q).await, sqlite_rows(r, q)) {
            (Ok(a), Ok(b)) if a == b => {}
            (Ok(a), Ok(b)) => {
                mismatches.push(format!("MISMATCH: {q}\n  frank: {a:?}\n  csql:  {b:?}"))
            }
            (Err(e), Ok(b)) => mismatches.push(format!(
                "FRANK_ERR (frank rejected, csql accepted): {q}\n  frank: ERROR({e})\n  csql:  {b:?}"
            )),
            (Ok(a), Err(e)) => mismatches.push(format!(
                "CSQL_ERR (frank accepted, csql rejected): {q}\n  frank: {a:?}\n  csql: ERROR({e})"
            )),
            (Err(_), Err(_)) => {}
        }
    }
    assert!(
        mismatches.is_empty(),
        "{label}: {} mismatch(es)\n{}",
        mismatches.len(),
        mismatches.join("\n")
    );
}

async fn ab() -> (Connection, rusqlite::Connection) {
    let f = Connection::open(":memory:").await.unwrap();
    let r = rusqlite::Connection::open_in_memory().unwrap();
    for s in [
        "CREATE TABLE a (id INTEGER, x INTEGER)",
        "CREATE TABLE b (id INTEGER, y INTEGER)",
        "INSERT INTO a VALUES (1,10),(2,20)",
        "INSERT INTO b VALUES (1,100),(2,200),(3,300)",
    ] {
        f.execute(s).await.unwrap();
        r.execute_batch(s).unwrap();
    }
    (f, r)
}

#[test]
fn ambiguous_column_in_join_is_rejected() {
    asupersync::test_utils::run_test(|| async {
        let (f, r) = ab().await;
        check(
            &f,
            &r,
            &[
                // `id` exists in both a and b -> ambiguous -> error on both.
                "SELECT id FROM a JOIN b ON a.id = b.id",
            ],
            "ambiguous_column_in_join_is_rejected",
        )
        .await;
    });
}

#[test]
fn qualified_or_unique_column_resolves() {
    asupersync::test_utils::run_test(|| async {
        let (f, r) = ab().await;
        check(
            &f,
            &r,
            &[
                // Qualified references disambiguate.
                "SELECT a.id, b.id, y FROM a JOIN b ON a.id = b.id ORDER BY a.id",
                // x is unique to a, y unique to b -> unambiguous.
                "SELECT x, y FROM a JOIN b ON a.id = b.id ORDER BY x",
            ],
            "qualified_or_unique_column_resolves",
        )
        .await;
    });
}

#[test]
fn nonexistent_column_or_table_is_rejected() {
    asupersync::test_utils::run_test(|| async {
        let (f, r) = ab().await;
        check(
            &f,
            &r,
            &[
                "SELECT no_such FROM a",       // no such column
                "SELECT a.nope FROM a",        // no such column on a
                "SELECT * FROM no_such_table", // no such table
            ],
            "nonexistent_column_or_table_is_rejected",
        )
        .await;
    });
}

#[test]
fn output_alias_resolves_in_order_by_and_group_by() {
    asupersync::test_utils::run_test(|| async {
        let (f, r) = ab().await;
        check(
            &f,
            &r,
            &[
                // Alias `w` is visible in ORDER BY...
                "SELECT x AS w FROM a ORDER BY w",
                // ...and in GROUP BY.
                "SELECT x AS w, count(*) FROM a GROUP BY w ORDER BY w",
            ],
            "output_alias_resolves_in_order_by_and_group_by",
        )
        .await;
    });
}

/// bd-7mymt: three-part `schema.table.column` references (e.g. `main.a.id`)
/// must parse and resolve exactly like SQLite. Before the fix the parser
/// rejected the second dot ("expected RightParen, got Dot") and skipped the
/// whole statement. For the `main` database the schema qualifier resolves to
/// the same table as the two-part form, in the SELECT list, FROM clause,
/// JOIN/ON, WHERE, and ORDER BY.
#[test]
fn three_part_schema_qualified_column_resolves() {
    asupersync::test_utils::run_test(|| async {
        let (f, r) = ab().await;
        check(
            &f,
            &r,
            &[
                // Three-part column in SELECT list + FROM + ORDER BY.
                "SELECT main.a.id, main.a.x FROM main.a ORDER BY main.a.id",
                // Three-part column against an unqualified FROM table.
                "SELECT main.a.id, main.a.x FROM a ORDER BY main.a.id",
                // Three-part columns across a JOIN, in ON and WHERE.
                "SELECT main.a.id, main.b.y FROM main.a JOIN main.b \
                 ON main.a.id = main.b.id WHERE main.a.x > 5 ORDER BY main.a.id",
                // Round-trips as a plain projection.
                "SELECT main.a.x FROM main.a WHERE main.a.id = 1",
            ],
            "three_part_schema_qualified_column_resolves",
        )
        .await;
    });
}

/// bd-ujuzr: SQLite resolves a result-column alias in WHERE (leniency); frank
/// rejects it with "no such column". The ORDER BY/GROUP BY alias cases above
/// work, so frank is stricter than SQLite only in the WHERE clause.
#[test]
fn output_alias_in_where() {
    asupersync::test_utils::run_test(|| async {
        let (f, r) = ab().await;
        check(
            &f,
            &r,
            &["SELECT x AS w FROM a WHERE w > 5"], // SQLite -> [10,20]
            "output_alias_in_where",
        )
        .await;
    });
}

/// What one name-resolution case (bd-r35it, bd-4j8b4) does in sqlite3
/// 3.54.1.
#[derive(Clone, Copy)]
enum R35Expect {
    /// Refused at prepare with exactly this message, changing nothing.
    Refused(&'static str),
    /// Answers: a query's rows, or a statement's effect, compared live.
    Answers,
}

/// One case: setup after the shared setup, whether the statement is a query
/// (else it is executed), the statement, and stock's outcome.
struct R35Case {
    setup: &'static [&'static str],
    query: bool,
    sql: &'static str,
    expect: R35Expect,
}

const R35_SETUP: &[&str] = &[
    "CREATE TABLE a(id INTEGER PRIMARY KEY, v)",
    "INSERT INTO a VALUES (1, 10), (2, 20)",
    "CREATE TABLE b(w)",
    "INSERT INTO b VALUES (7)",
    "CREATE TABLE ab(w, id)",
    "INSERT INTO ab VALUES (3, 1)",
    "CREATE TABLE wr(k PRIMARY KEY, x) WITHOUT ROWID",
    "INSERT INTO wr VALUES ('k1', 1)",
    "CREATE VIEW vv AS SELECT id, v FROM a",
    "CREATE VIEW vb AS SELECT w FROM b",
];

/// The tables the cases write, read after each one.
const R35_STATE: &str =
    "SELECT 'a', id, v FROM a UNION ALL SELECT 'ab', w, id FROM ab ORDER BY 1, 2, 3";

const R35_TEMP_A: &[&str] = &[
    "CREATE TEMP TABLE a(id, v)",
    "INSERT INTO temp.a VALUES (5, 50)",
];

const fn r35q(sql: &'static str, expect: R35Expect) -> R35Case {
    R35Case {
        setup: &[],
        query: true,
        sql,
        expect,
    }
}

const fn r35x(sql: &'static str, expect: R35Expect) -> R35Case {
    R35Case {
        setup: &[],
        query: false,
        sql,
        expect,
    }
}

const fn refused(message: &'static str) -> R35Expect {
    R35Expect::Refused(message)
}

const R35_CASES: &[R35Case] = &[
    // A qualifier addressing two items of one name that both have the
    // column: tables, a CTE, a subquery or a view sharing the name.
    r35q(
        "SELECT a.id FROM a, a",
        refused("ambiguous column name: a.id"),
    ),
    r35q(
        "SELECT a.v FROM a JOIN a USING (id)",
        refused("ambiguous column name: a.v"),
    ),
    r35q(
        "WITH c(k) AS (SELECT 1) SELECT c.k FROM c, c",
        refused("ambiguous column name: c.k"),
    ),
    r35q(
        "SELECT x.v FROM a AS x, (SELECT 5 AS v) AS x",
        refused("ambiguous column name: x.v"),
    ),
    r35q(
        "SELECT vv.v FROM vv, vv",
        refused("ambiguous column name: vv.v"),
    ),
    r35q(
        r#"SELECT s."k:1" FROM (SELECT 1 AS k, 2 AS k) AS s, (SELECT 3 AS "k:1") AS s"#,
        refused("ambiguous column name: s.k:1"),
    ),
    r35q(
        "SELECT s.rowid FROM (SELECT rowid FROM a) AS s, (SELECT 1 AS rowid) AS s",
        refused("ambiguous column name: s.rowid"),
    ),
    // Two items with a visible rowid (3.54.1's rowid rule).
    r35q(
        "SELECT x.rowid FROM a AS x, a AS x",
        refused("ambiguous column name: x.rowid"),
    ),
    r35q(
        "SELECT x.oid FROM a AS x, b AS x",
        refused("ambiguous column name: x.oid"),
    ),
    // In a scalar subquery, ORDER BY and GROUP BY.
    r35q(
        "SELECT (SELECT a.v FROM a, a)",
        refused("ambiguous column name: a.v"),
    ),
    r35q(
        "SELECT 1 FROM a, a ORDER BY a.v",
        refused("ambiguous column name: a.v"),
    ),
    r35q(
        "SELECT count(*) FROM a, a GROUP BY a.v",
        refused("ambiguous column name: a.v"),
    ),
    // Star expansion spells `db.name.column` ("*" for a subquery or CTE).
    r35q(
        "SELECT * FROM a, a",
        refused("ambiguous column name: main.a.id"),
    ),
    r35q(
        "SELECT a.* FROM a, a",
        refused("ambiguous column name: main.a.id"),
    ),
    r35q(
        "SELECT * FROM a JOIN a USING (id)",
        refused("ambiguous column name: main.a.v"),
    ),
    r35q(
        "SELECT a.* FROM a, b, a USING (id)",
        refused("ambiguous column name: main.a.v"),
    ),
    r35q(
        "SELECT * FROM A, a",
        refused("ambiguous column name: main.a.id"),
    ),
    r35q(
        "SELECT * FROM a AS T, a AS t",
        refused("ambiguous column name: main.T.id"),
    ),
    r35q(
        "WITH c AS (SELECT 1 AS k) SELECT * FROM c, c",
        refused("ambiguous column name: *.c.k"),
    ),
    r35q(
        "WITH Cc AS (SELECT 1 AS k) SELECT * FROM cc, cC",
        refused("ambiguous column name: *.Cc.k"),
    ),
    r35q(
        "SELECT * FROM (SELECT ID FROM a) AS s, (SELECT 1 AS id) AS s",
        refused("ambiguous column name: *.s.ID"),
    ),
    // The first error in stock's resolution order: result columns, HAVING,
    // WHERE, ON, ORDER BY, GROUP BY.
    r35q("SELECT zz, a.id FROM a, a", refused("no such column: zz")),
    r35q(
        "SELECT a.id FROM a, a WHERE zz",
        refused("ambiguous column name: a.id"),
    ),
    r35q("SELECT zz, * FROM a, a", refused("no such column: zz")),
    r35q(
        "SELECT count(*) FROM a, a WHERE a.id HAVING zz",
        refused("no such column: zz"),
    ),
    r35q(
        "SELECT 1 FROM a JOIN a ON a.id = 1 WHERE zz",
        refused("no such column: zz"),
    ),
    r35q(
        "SELECT 1 FROM a JOIN a ON yy WHERE a.v",
        refused("ambiguous column name: a.v"),
    ),
    r35q(
        "SELECT count(*) FROM a, a GROUP BY zz ORDER BY a.v",
        refused("ambiguous column name: a.v"),
    ),
    // UPDATE: the target shares the name, a multi-item FROM is a nested
    // select-star (with each rowid table's `_ROWID_`), and an unknown SET
    // column of an UPDATE ... FROM comes first.
    r35x(
        "UPDATE a SET v = 1 FROM a WHERE a.id = 1",
        refused("ambiguous column name: a.id"),
    ),
    r35x(
        "UPDATE a SET v = a.v + 1 FROM a AS a WHERE a.id = 1",
        refused("ambiguous column name: a.v"),
    ),
    r35x(
        "UPDATE a SET v = 1 FROM b AS a WHERE a.rowid = 1",
        refused("ambiguous column name: a.rowid"),
    ),
    r35x(
        "UPDATE a SET rowid = 1 FROM a WHERE a.id = 1",
        refused("ambiguous column name: a.id"),
    ),
    r35x(
        "UPDATE a SET v = 1 FROM b, b",
        refused("ambiguous column name: main.b.w"),
    ),
    r35x(
        "UPDATE a SET v = yy FROM b, b",
        refused("ambiguous column name: main.b.w"),
    ),
    r35x(
        "UPDATE ab SET w = 1 FROM a AS x, b AS x",
        refused("ambiguous column name: main.x._ROWID_"),
    ),
    r35x(
        "UPDATE a SET zz = 1 FROM b, b",
        refused("no such column: zz"),
    ),
    r35x(
        "UPDATE a SET zz = 1, v = (SELECT a.v FROM a, a)",
        refused("no such column: zz"),
    ),
    // The item stock binds is not the first of its name.
    r35x("UPDATE a SET v = a.w FROM b AS a", R35Expect::Answers),
    r35q(
        "SELECT x.rowid FROM vb AS x, a AS x ORDER BY 1",
        R35Expect::Answers,
    ),
    r35q(
        "SELECT x.rowid FROM wr AS x, a AS x ORDER BY 1",
        R35Expect::Answers,
    ),
    r35q(
        "SELECT (SELECT s.v FROM (SELECT 1 AS k) AS s) FROM a AS s ORDER BY 1",
        R35Expect::Answers,
    ),
    // Controls: coalesced columns, one item with the column or a visible
    // rowid, other databases, a subquery sharer, no shared column.
    r35q(
        "SELECT a.id FROM a JOIN a USING (id) ORDER BY 1",
        R35Expect::Answers,
    ),
    r35q(
        "SELECT a.v FROM a NATURAL JOIN a ORDER BY 1",
        R35Expect::Answers,
    ),
    r35q(
        "SELECT * FROM a NATURAL JOIN a ORDER BY 1",
        R35Expect::Answers,
    ),
    r35q(
        "SELECT x.w FROM a AS x, b AS x ORDER BY 1",
        R35Expect::Answers,
    ),
    r35q(
        "SELECT * FROM a AS x, b AS x ORDER BY 1",
        R35Expect::Answers,
    ),
    r35q(
        "SELECT x.rowid FROM a AS x, wr AS x ORDER BY 1",
        R35Expect::Answers,
    ),
    r35q(
        "SELECT x.rowid FROM a AS x, (SELECT 1 AS q) AS x ORDER BY 1",
        R35Expect::Answers,
    ),
    r35q(
        "SELECT s.id FROM (SELECT rowid FROM a) AS s, (SELECT 1 AS id) AS s ORDER BY 1",
        R35Expect::Answers,
    ),
    r35q(
        "SELECT s.k FROM (SELECT 1 AS k) AS s, (SELECT 2 AS j) AS s",
        R35Expect::Answers,
    ),
    r35q(
        "SELECT b.* FROM a AS b, a, a ORDER BY 1",
        R35Expect::Answers,
    ),
    R35Case {
        setup: R35_TEMP_A,
        query: true,
        sql: "SELECT main.a.v, temp.a.v FROM main.a, temp.a ORDER BY 1, 2",
        expect: R35Expect::Answers,
    },
    R35Case {
        setup: R35_TEMP_A,
        query: true,
        sql: "SELECT * FROM main.a, temp.a ORDER BY 1, 3",
        expect: R35Expect::Answers,
    },
    r35x(
        "UPDATE a SET v = 1 FROM b, (SELECT 1 AS w) AS b",
        R35Expect::Answers,
    ),
    r35x(
        "UPDATE ab SET w = 1 FROM b AS x, wr AS x",
        R35Expect::Answers,
    ),
];

/// How a bd-r35it statement ended.
#[derive(Debug, PartialEq, Eq)]
enum R35Outcome {
    /// A query's rows; none for an executed statement.
    Rows(Vec<Vec<String>>),
    /// Refused ad hoc, or by `prepare` on the prepared path.
    Refused(String),
    /// Prepared, then refused when run: stock refuses at prepare.
    RefusedAfterPrepare(String),
}

fn r35_stock(case: &R35Case) -> (R35Outcome, Result<Vec<Vec<String>>, String>) {
    let r = rusqlite::Connection::open_in_memory().expect("open rusqlite");
    for statement in R35_SETUP.iter().chain(case.setup) {
        r.execute_batch(statement)
            .unwrap_or_else(|e| panic!("stock setup `{statement}` for `{}`: {e}", case.sql));
    }
    let outcome = if case.query {
        match sqlite_rows(&r, case.sql) {
            Ok(rows) => R35Outcome::Rows(rows),
            Err(e) => R35Outcome::Refused(e),
        }
    } else {
        match r.execute_batch(case.sql) {
            Ok(()) => R35Outcome::Rows(Vec::new()),
            Err(e) => R35Outcome::Refused(stock_message(e)),
        }
    };
    (outcome, sqlite_rows(&r, R35_STATE))
}

/// Runs `case` on a fresh fsqlite connection at `path`, ad hoc or through
/// `prepare` and the prepared statement.
async fn r35_frank(
    case: &R35Case,
    path: &str,
    prepared: bool,
) -> (R35Outcome, Result<Vec<Vec<String>>, String>) {
    let f = Connection::open(path).await.expect("open frank");
    for statement in R35_SETUP.iter().chain(case.setup) {
        f.execute(statement)
            .await
            .unwrap_or_else(|e| panic!("setup `{statement}` for `{}`: {e}", case.sql));
    }
    let outcome = match (prepared, case.query) {
        (false, true) => match frank_rows(&f, case.sql).await {
            Ok(rows) => R35Outcome::Rows(rows),
            Err(e) => R35Outcome::Refused(e),
        },
        (false, false) => match f.execute(case.sql).await {
            Ok(_) => R35Outcome::Rows(Vec::new()),
            Err(e) => R35Outcome::Refused(e.to_string()),
        },
        (true, query) => match f.prepare(case.sql).await {
            Err(e) => R35Outcome::Refused(e.to_string()),
            Ok(statement) if query => match statement.query().await {
                Ok(rows) => R35Outcome::Rows(
                    rows.iter()
                        .map(|row| row.values().iter().map(render_frank).collect())
                        .collect(),
                ),
                Err(e) => R35Outcome::RefusedAfterPrepare(e.to_string()),
            },
            Ok(statement) => match statement.execute().await {
                Ok(_) => R35Outcome::Rows(Vec::new()),
                Err(e) => R35Outcome::RefusedAfterPrepare(e.to_string()),
            },
        },
    };
    (outcome, frank_rows(&f, R35_STATE).await)
}

/// bd-r35it: items of one query that answer to the same name (the same
/// table twice, aliases spelled alike, a CTE, subquery or view under a
/// table's name, an UPDATE's target and a FROM item) are counted as stock's
/// lookupName and selectExpander count them: a qualified column, a rowid,
/// `*` and `name.*` that two of them answer are "ambiguous column name"
/// with stock's exact spelling, reported in stock's resolution order, and
/// refused at prepare without changing anything; where stock binds an item
/// other than the first of its name, fsqlite reads that item. Runs in
/// memory and on disk, ad hoc and prepared, each case also checked against
/// rusqlite live (a pin that drifts from stock fails the keeper). The
/// controls must keep answering: a check refusing every shared name fails
/// them.
#[test]
fn items_sharing_a_name_resolve_like_stock_bd_r35it() {
    asupersync::test_utils::run_test(|| async {
        check_resolution_cases("bd-r35it", R35_CASES).await;
    });
}

/// Runs each case on rusqlite live and on fsqlite in memory and on disk,
/// ad hoc and prepared: fsqlite's outcome and the table state after it must
/// equal stock's, and stock must still give the case's pinned outcome.
async fn check_resolution_cases(tag: &str, cases: &[R35Case]) {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut failures = Vec::new();
    for (index, case) in cases.iter().enumerate() {
        let (stock, stock_state) = r35_stock(case);
        let pinned = match (case.expect, &stock) {
            (R35Expect::Refused(message), R35Outcome::Refused(got)) => got == message,
            (R35Expect::Answers, R35Outcome::Rows(_)) => true,
            _ => false,
        };
        if !pinned {
            failures.push(format!("STOCK DRIFT `{}`: stock {stock:?}", case.sql));
        }
        for (mode, path, prepared) in [
            ("memory/adhoc", ":memory:".to_owned(), false),
            ("memory/prepared", ":memory:".to_owned(), true),
            (
                "file/adhoc",
                dir.path()
                    .join(format!("{tag}_{index}_a.db"))
                    .to_string_lossy()
                    .into_owned(),
                false,
            ),
            (
                "file/prepared",
                dir.path()
                    .join(format!("{tag}_{index}_p.db"))
                    .to_string_lossy()
                    .into_owned(),
                true,
            ),
        ] {
            let (outcome, state) = r35_frank(case, &path, prepared).await;
            if outcome != stock {
                failures.push(format!(
                    "{mode} `{}`: frank {outcome:?}, stock {stock:?}",
                    case.sql
                ));
            }
            if state != stock_state {
                failures.push(format!(
                    "{mode} `{}` then state: frank {state:?}, stock {stock_state:?}",
                    case.sql
                ));
            }
        }
    }
    assert!(
        failures.is_empty(),
        "{tag}: {} failure(s)\n{}",
        failures.len(),
        failures.join("\n")
    );
}

/// bd-4j8b4: the tables the UPDATE ... FROM cases join, after the shared
/// setup (whose `ab` holds `(3, 1)` and `b` holds `7`).
const G4J_SETUP: &[&str] = &[
    "CREATE TABLE c(w, n)",
    "INSERT INTO c VALUES (7, 100)",
    "CREATE TABLE t(x)",
    "INSERT INTO t VALUES (1)",
];

/// The same with a target column named `true`.
const G4J_TRUE_SETUP: &[&str] = &[
    "CREATE TABLE t(x)",
    "INSERT INTO t VALUES (1)",
    "DROP TABLE ab",
    "CREATE TABLE ab(w, id, \"true\")",
    "INSERT INTO ab VALUES (3, 1, 0)",
];

const G4J_TRIGGER_TABLE: &[&str] = &[
    "CREATE TABLE t(x)",
    "INSERT INTO t VALUES (1)",
    "CREATE TABLE tt(x)",
];

const G4J_TRIGGER_TARGET: &[&str] = &[
    "CREATE TABLE t(x)",
    "INSERT INTO t VALUES (1)",
    "CREATE TABLE tt(x)",
    "CREATE TRIGGER tr AFTER INSERT ON tt BEGIN \
     UPDATE ab SET id = 9 FROM b JOIN t ON new.x = ab.id; END",
];

const G4J_TRIGGER_NEW: &[&str] = &[
    "CREATE TABLE t(x)",
    "INSERT INTO t VALUES (1)",
    "CREATE TABLE tt(x)",
    "CREATE TRIGGER tr AFTER INSERT ON tt BEGIN \
     UPDATE ab SET id = 9 FROM b JOIN t ON new.x = 2 AND b.w = 7; END",
];

const fn g4x(sql: &'static str, expect: R35Expect) -> R35Case {
    R35Case {
        setup: G4J_SETUP,
        query: false,
        sql,
        expect,
    }
}

const fn g4with(setup: &'static [&'static str], sql: &'static str, expect: R35Expect) -> R35Case {
    R35Case {
        setup,
        query: false,
        sql,
        expect,
    }
}

const ANSWERS: R35Expect = R35Expect::Answers;

const G4J_CASES: &[R35Case] = &[
    // A reference only the UPDATE target answers, in the ON terms of a FROM
    // of several items: stock refuses it at prepare.
    g4x(
        "UPDATE ab SET id = 9 FROM b JOIN c ON c.w = b.w AND ab.w = 3",
        refused("no such column: ab.w"),
    ),
    g4x(
        "UPDATE ab SET id = 9 FROM b JOIN t ON id = 1",
        refused("no such column: id"),
    ),
    g4x(
        "UPDATE ab AS z SET id = 9 FROM b JOIN t ON z.w = 3",
        refused("no such column: z.w"),
    ),
    g4x(
        "UPDATE ab SET id = 9 FROM b JOIN t ON main.ab.w = 3",
        refused("no such column: main.ab.w"),
    ),
    g4x(
        "UPDATE ab SET id = 9 FROM b JOIN t ON ab.rowid = 1",
        refused("no such column: ab.rowid"),
    ),
    g4x(
        "UPDATE ab SET id = 9 FROM b JOIN t ON (SELECT ab.w) = 3",
        refused("no such column: ab.w"),
    ),
    g4x(
        "UPDATE ab SET id = 9 FROM b JOIN t ON EXISTS (SELECT 1 WHERE ab.w = 3)",
        refused("no such column: ab.w"),
    ),
    g4x(
        "UPDATE ab SET id = 9 FROM b JOIN t ON id IN (SELECT 1)",
        refused("no such column: id"),
    ),
    g4x(
        "UPDATE ab SET id = 9 FROM b JOIN t ON t.x = ab.id",
        refused("no such column: ab.id"),
    ),
    g4x(
        "UPDATE ab SET id = 9 FROM b JOIN t ON t.x = 1 JOIN c ON ab.w = c.w",
        refused("no such column: ab.w"),
    ),
    g4x(
        "UPDATE ab SET id = 9 FROM wr JOIN t ON wr.k = 'k1' AND ab.id = 1",
        refused("no such column: ab.id"),
    ),
    g4x(
        "UPDATE ab SET id = 9 FROM (SELECT 1 AS q) AS s JOIN (SELECT 2 AS r) AS s2 ON rowid = 1",
        refused("no such column: rowid"),
    ),
    g4x(
        "UPDATE ab SET id = 9 FROM b JOIN t ON ab.w = 3 RETURNING *",
        refused("no such column: ab.w"),
    ),
    // Stock's order: the SET column names, the ON terms, then the SET values
    // and the WHERE.
    g4x(
        "UPDATE ab SET zz = 9 FROM b JOIN t ON ab.w = 3",
        refused("no such column: zz"),
    ),
    g4x(
        "UPDATE ab SET id = yy FROM b JOIN t ON ab.w = 3",
        refused("no such column: ab.w"),
    ),
    g4x(
        "UPDATE ab SET id = 9 FROM b JOIN t ON ab.w = 3 WHERE zz = 1",
        refused("no such column: ab.w"),
    ),
    // A trigger body is checked when the statement that fires it compiles;
    // CREATE TRIGGER accepts it.
    g4with(
        G4J_TRIGGER_TARGET,
        "INSERT INTO tt VALUES (2)",
        refused("no such column: ab.id"),
    ),
    g4with(
        G4J_TRIGGER_TABLE,
        "CREATE TRIGGER tr AFTER INSERT ON tt BEGIN \
         UPDATE ab SET id = 9 FROM b JOIN t ON new.x = ab.id; END",
        ANSWERS,
    ),
    // A column one FROM item has binds that item, though the target has it
    // too: fsqlite called these ambiguous, or bound the target from a
    // subquery.
    g4x(
        "UPDATE ab SET id = 9 FROM b JOIN (SELECT 1 AS q) AS s ON w = 7",
        ANSWERS,
    ),
    g4x(
        "UPDATE ab SET id = 9 FROM b JOIN (SELECT 1 AS q) AS s ON w = 3",
        ANSWERS,
    ),
    g4x(
        "UPDATE ab SET id = 9 FROM b JOIN (SELECT 1 AS q) AS s ON rowid = 1",
        ANSWERS,
    ),
    g4x(
        "UPDATE ab SET id = 9 FROM b JOIN t \
         ON EXISTS (SELECT 1 FROM (SELECT 2 AS q2) WHERE q2 = 2 AND w = 7)",
        ANSWERS,
    ),
    g4x(
        "UPDATE ab SET id = 9 FROM t JOIN (SELECT 3 AS w) ON w = 3",
        ANSWERS,
    ),
    g4x("UPDATE ab SET id = 9 FROM b AS ab JOIN t ON w = 7", ANSWERS),
    g4x(
        "UPDATE ab SET id = 9 FROM t JOIN b AS z ON w = 7 AND z.w = 7",
        ANSWERS,
    ),
    g4x("UPDATE ab SET id = 9 FROM b JOIN t ON \"w\" = 7", ANSWERS),
    // A double-quoted name nothing in sight answers is a string (DQS); TRUE
    // is the literal.
    g4x(
        "UPDATE ab SET id = 9 FROM b JOIN t ON \"id\" = 'id'",
        ANSWERS,
    ),
    g4x("UPDATE ab SET id = 9 FROM b JOIN t ON \"id\" = 1", ANSWERS),
    g4with(
        G4J_TRUE_SETUP,
        "UPDATE ab SET id = 9 FROM b JOIN t ON true",
        ANSWERS,
    ),
    g4with(
        G4J_TRUE_SETUP,
        "UPDATE ab SET id = 9 FROM b JOIN t ON \"true\" = 0",
        ANSWERS,
    ),
    // Controls: the UPDATE's own terms see the target (a check hiding it
    // everywhere fails these), ambiguity among the FROM items stays, a
    // trigger's NEW and an inner item of the target's name answer.
    g4x(
        "UPDATE ab SET id = 9 FROM b JOIN c ON c.w = b.w WHERE ab.w = 3",
        ANSWERS,
    ),
    g4x("UPDATE ab SET id = 9 FROM b, t WHERE ab.w = 3", ANSWERS),
    g4x(
        "UPDATE ab SET id = w FROM b JOIN (SELECT 1 AS q) AS s ON s.q = 1",
        refused("ambiguous column name: w"),
    ),
    // Names in a statement whose prepare compiles nothing: a derived table, a
    // CTE or an outer join in the FROM, or a subquery elsewhere.
    g4x(
        "UPDATE ab SET id = zz FROM (SELECT 1 AS q) AS s",
        refused("no such column: zz"),
    ),
    g4x(
        "UPDATE ab SET id = 9 FROM (SELECT 1 AS q) AS s WHERE zz = 1",
        refused("no such column: zz"),
    ),
    g4x(
        "WITH k(q) AS (SELECT 1) UPDATE ab SET id = zz FROM k",
        refused("no such column: zz"),
    ),
    g4x(
        "WITH k(w) AS (SELECT 1) UPDATE ab SET id = w FROM k",
        refused("ambiguous column name: w"),
    ),
    g4x(
        "WITH k(q) AS (SELECT zz) UPDATE ab SET id = q FROM k",
        refused("no such column: zz"),
    ),
    g4x(
        "UPDATE ab SET id = zz FROM b LEFT JOIN t ON t.x = 1",
        refused("no such column: zz"),
    ),
    g4x(
        "UPDATE ab SET id = zz FROM b WHERE b.w IN (SELECT 7)",
        refused("no such column: zz"),
    ),
    g4x(
        "UPDATE ab SET id = (SELECT 1) FROM b WHERE w = 3",
        refused("ambiguous column name: w"),
    ),
    // The same shapes answer when every name is known.
    g4x(
        "UPDATE ab SET id = q + ab.rowid FROM (SELECT 1 AS q) AS s WHERE ab.w = 3",
        ANSWERS,
    ),
    g4x(
        "WITH k(q) AS (SELECT 5) UPDATE ab SET id = k.q FROM k WHERE ab.w = 3",
        ANSWERS,
    ),
    g4x(
        "UPDATE ab SET id = b.w FROM b WHERE b.w IN (SELECT 7) AND ab.w = 3",
        ANSWERS,
    ),
    g4x(
        "UPDATE ab SET id = 9 FROM b JOIN t ON t.x = 1 WHERE w = 3",
        refused("ambiguous column name: w"),
    ),
    g4x(
        "UPDATE ab SET id = 9 FROM b JOIN b AS b2 ON w = 7",
        refused("ambiguous column name: w"),
    ),
    g4x(
        "UPDATE ab SET id = 9 FROM b JOIN t ON zz = 1",
        refused("no such column: zz"),
    ),
    g4x(
        "UPDATE ab SET id = 9 FROM b JOIN t ON EXISTS (SELECT 1 FROM ab AS z WHERE z.w = 3)",
        ANSWERS,
    ),
    g4x(
        "UPDATE ab SET id = 9 FROM b JOIN t ON b.rowid = 1 AND x = 1",
        ANSWERS,
    ),
    g4x(
        "UPDATE wr SET x = 9 FROM b JOIN t ON rowid = 1",
        refused("ambiguous column name: rowid"),
    ),
    g4with(G4J_TRIGGER_NEW, "INSERT INTO tt VALUES (2)", ANSWERS),
];

/// bd-4j8b4: SQLite's parser wraps an UPDATE's FROM of several items in a
/// nested select, whose ON terms resolve without the UPDATE target.
/// fsqlite let the target answer them: it updated rows where stock refuses
/// (`ON ab.w = 3`, `ON id IN (...)`, a trigger body), bound a column a FROM
/// item has to the target from a subquery or through TRUE, and called such a
/// column ambiguous where stock binds the FROM item. Each case runs in
/// memory and on disk, ad hoc and prepared, against rusqlite live, with
/// exact messages and the table state after it.
#[test]
fn update_from_on_terms_resolve_without_the_target_like_stock_bd_4j8b4() {
    asupersync::test_utils::run_test(|| async {
        check_resolution_cases("bd-4j8b4", G4J_CASES).await;
    });
}
