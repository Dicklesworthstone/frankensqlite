//! bd-82fon: trigger-body and recursive-CTE shapes fsqlite refused where
//! stock SQLite 3.54.1 answers.
//!
//! Shape 1: stock refuses a schema-qualified INSERT, UPDATE or DELETE target
//! only in the body of a trigger outside the TEMP schema (triggerStepAllocate
//! checks the schema sqlite3BeginTrigger placed the trigger in). A TEMP
//! trigger, whether created with TEMP, named `temp.x`, or unqualified on a TEMP
//! table, may write `main.t`. fsqlite refused every qualified target at parse.
//!
//! Shape 2: a recursive arm `FROM (c JOIN o)` was "not implemented" in
//! fsqlite; stock's grammar makes a leading parenthesized join the FROM list.
//!
//! Shape 3: under double-quoted strings, `INSERT INTO t VALUES ("hello")` in
//! a trigger body inserts the string; fsqlite failed with "no such column:
//! hello" when the trigger fired.
//!
//! Every statement runs in order on bundled SQLite 3.54.1 and on fsqlite, on
//! `:memory:` and on a file, executed directly and prepared; each one's rows,
//! or its error text, must equal stock's, and is pinned to stock's.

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

fn stock_outcome(conn: &rusqlite::Connection, sql: &str) -> String {
    let result = (|| -> rusqlite::Result<Vec<Vec<String>>> {
        let mut statement = conn.prepare(sql)?;
        let columns = statement.column_count();
        let mut rows = Vec::new();
        // Steps the statement as sqlite3_step does, an unbound parameter
        // reading NULL: `query([])` refuses any statement that has one before
        // stock runs it, and CREATE TRIGGER IF NOT EXISTS over an existing
        // trigger keeps its `?` (sqlite3BeginTrigger returns before the
        // DbFixer that refuses it) yet does nothing (bd-drb18).
        let mut cursor = statement.raw_query();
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

/// `sql` on fsqlite, run directly or prepared first: a SELECT is queried,
/// any other statement executed. fsqlite's `prepare()` takes SELECT, INSERT,
/// UPDATE and DELETE (and PRAGMA), so a CREATE runs directly in both modes.
async fn fsqlite_outcome(conn: &Connection, sql: &str, prepared: bool) -> String {
    let query = sql.starts_with("SELECT")
        || sql.starts_with("WITH")
        || (!sql.starts_with("CREATE") && sql.contains(" RETURNING "));
    let preparable = query
        || ["INSERT", "UPDATE", "DELETE"]
            .iter()
            .any(|verb| sql.starts_with(verb));
    let result = match (prepared && preparable, query) {
        (true, _) => match conn.prepare(sql).await {
            Ok(statement) if query => statement.query().await,
            Ok(statement) => statement.execute().await.map(|_| Vec::new()),
            Err(error) => Err(error),
        },
        (false, true) => conn.query(sql).await,
        (false, false) => conn.execute(sql).await.map(|_| Vec::new()),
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

/// Runs `script` in order on stock (checking each pinned outcome, so the
/// keeper is not vacuous) and then on fsqlite in all four modes; every
/// difference is listed before the test fails.
fn assert_script_matches_stock(script: &[(&str, &str)]) {
    let stock = rusqlite::Connection::open_in_memory().unwrap();
    let expected: Vec<String> = script
        .iter()
        .map(|(sql, _)| stock_outcome(&stock, sql))
        .collect();
    for ((sql, pinned), stock_gave) in script.iter().zip(&expected) {
        assert_eq!(stock_gave, pinned, "stock on `{sql}`");
    }
    asupersync::test_utils::run_test(|| async {
        let mut differences = Vec::new();
        for file_backed in [false, true] {
            for prepared in [false, true] {
                let dir = tempfile::tempdir().unwrap();
                let path = if file_backed {
                    dir.path().join("bd_82fon.db").to_str().unwrap().to_owned()
                } else {
                    ":memory:".to_owned()
                };
                let conn = Connection::open(&path).await.unwrap();
                for ((sql, _), expected) in script.iter().zip(&expected) {
                    let got = fsqlite_outcome(&conn, sql, prepared).await;
                    if &got != expected {
                        differences.push(format!(
                            "file_backed={file_backed} prepared={prepared}: `{sql}`\n  \
                             fsqlite: {got}\n  stock:   {expected}"
                        ));
                    }
                }
            }
        }
        assert!(
            differences.is_empty(),
            "{} differences from stock:\n{}",
            differences.len(),
            differences.join("\n")
        );
    });
}

const THREE: &str = "rows=[[\"1\"], [\"2\"], [\"3\"]]";

/// Shape 2: a recursive arm whose FROM clause opens with a parenthesized
/// join holding the recursive reference, which stock's grammar makes the
/// FROM list itself. fsqlite's join executor refused the parenthesized
/// source ("not implemented").
#[test]
fn a_recursive_arm_may_open_with_a_parenthesized_join_like_stock() {
    let recursive = |arm: &str| {
        format!("WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT {arm}) SELECT x FROM c")
    };
    let statements = [
        recursive("x + 1 FROM (c JOIN o) WHERE x < 3"),
        recursive("x + 1 FROM (o JOIN c) WHERE x < 3"),
        recursive("x + 1 FROM ((c JOIN o)) WHERE x < 3"),
        recursive("x + z FROM (c JOIN o ON x < 3)"),
        recursive("x + 1 FROM (c JOIN o) JOIN o AS q WHERE x < 3"),
        recursive("x + y FROM (c LEFT JOIN p ON y > x) WHERE x < 30"),
        // Negatives: the recursive reference again in a subquery of an ON
        // clause; two references inside the parentheses. (A parenthesized
        // join that does not open the clause, `FROM o JOIN (c JOIN p)`, is
        // stock's "circular reference: c" and still "not implemented" here: a
        // separate defect, reported on bd-82fon.)
        recursive("x + 1 FROM o JOIN c ON (SELECT count(*) FROM c) > 0 WHERE x < 3"),
        recursive("x + 1 FROM (c JOIN c AS d) WHERE x < 3"),
    ];
    let pinned = [
        THREE,
        THREE,
        THREE,
        THREE,
        THREE,
        "rows=[[\"1\"], [\"11\"], [\"21\"], [\"31\"], [\"NULL\"]]",
        "error: multiple recursive references: c",
        "error: multiple references to recursive table: c",
    ];
    let mut script = vec![
        ("CREATE TABLE o(z)", OK),
        ("INSERT INTO o VALUES (1)", OK),
        ("CREATE TABLE p(y)", OK),
        ("INSERT INTO p VALUES (10), (20)", OK),
        // Outside a recursive arm.
        (
            "SELECT z, y FROM (o JOIN p) ORDER BY y",
            "rows=[[\"1\", \"10\"], [\"1\", \"20\"]]",
        ),
        (
            "SELECT z, y FROM (o LEFT JOIN p ON y > 15) ORDER BY y",
            "rows=[[\"1\", \"20\"]]",
        ),
    ];
    script.extend(
        statements
            .iter()
            .map(String::as_str)
            .zip(pinned.iter().copied()),
    );
    assert_script_matches_stock(&script);
}

const OK: &str = "rows=[]";
const QUALIFIED: &str = "error: qualified table names are not allowed on INSERT, UPDATE, \
                         and DELETE statements within triggers";

#[test]
fn a_temp_trigger_may_write_a_qualified_table_like_stock() {
    assert_script_matches_stock(&[
        ("CREATE TABLE t(a DEFAULT 1)", OK),
        ("CREATE TABLE u(b)", OK),
        ("CREATE TEMP TABLE tu(c)", OK),
        // TEMP keyword: INSERT, UPDATE and DELETE on main.t.
        (
            "CREATE TEMP TRIGGER t1 AFTER INSERT ON u BEGIN \
             INSERT INTO main.t VALUES (new.b); \
             UPDATE main.t SET a = a + 10 WHERE a = 2; \
             DELETE FROM main.t WHERE a = 3; END",
            OK,
        ),
        ("INSERT INTO u VALUES (1)", OK),
        ("INSERT INTO u VALUES (2)", OK),
        ("INSERT INTO u VALUES (3)", OK),
        ("SELECT a FROM t ORDER BY a", "rows=[[\"1\"], [\"12\"]]"),
        // A `temp.` trigger name.
        (
            "CREATE TRIGGER temp.t2 AFTER INSERT ON u BEGIN \
             INSERT INTO main.t VALUES (100); END",
            OK,
        ),
        ("INSERT INTO u VALUES (4)", OK),
        (
            "SELECT a FROM t ORDER BY a",
            "rows=[[\"1\"], [\"4\"], [\"12\"], [\"100\"]]",
        ),
        // An unqualified trigger on a TEMP table is a TEMP trigger.
        (
            "CREATE TRIGGER t3 AFTER INSERT ON tu BEGIN \
             INSERT INTO main.t VALUES (new.c); END",
            OK,
        ),
        ("INSERT INTO tu VALUES (7)", OK),
        (
            "SELECT a FROM t ORDER BY a",
            "rows=[[\"1\"], [\"4\"], [\"7\"], [\"12\"], [\"100\"]]",
        ),
        // Negatives: outside TEMP each qualified target is refused, with the
        // trigger named, its table qualified, or a TEMP target.
        (
            "CREATE TRIGGER n1 AFTER INSERT ON u BEGIN INSERT INTO main.t VALUES (5); END",
            QUALIFIED,
        ),
        (
            "CREATE TRIGGER n2 AFTER INSERT ON u BEGIN UPDATE main.t SET a = 1; END",
            QUALIFIED,
        ),
        (
            "CREATE TRIGGER n3 AFTER INSERT ON u BEGIN DELETE FROM main.t; END",
            QUALIFIED,
        ),
        (
            "CREATE TRIGGER main.n4 AFTER INSERT ON u BEGIN INSERT INTO main.t VALUES (5); END",
            QUALIFIED,
        ),
        (
            "CREATE TRIGGER n5 AFTER INSERT ON main.u BEGIN INSERT INTO temp.tu VALUES (5); END",
            QUALIFIED,
        ),
        // IF NOT EXISTS over an existing trigger stops before the body check.
        (
            "CREATE TRIGGER n6 AFTER INSERT ON u BEGIN INSERT INTO t VALUES (5); END",
            OK,
        ),
        (
            "CREATE TRIGGER IF NOT EXISTS n6 AFTER INSERT ON u BEGIN \
             INSERT INTO main.t VALUES (5); END",
            OK,
        ),
        // Errors stock reports first: the trigger's table, then a clause
        // inside the same step.
        (
            "CREATE TRIGGER n7 AFTER INSERT ON nosuch BEGIN INSERT INTO main.t VALUES (5); END",
            "error: no such table: main.nosuch",
        ),
        (
            "CREATE TRIGGER n8 AFTER INSERT ON u BEGIN UPDATE main.t INDEXED BY nx SET a = 1; END",
            "error: the INDEXED BY clause is not allowed on UPDATE or DELETE statements \
             within triggers",
        ),
        (
            "SELECT name FROM sqlite_master WHERE type = 'trigger' ORDER BY name",
            "rows=[[\"'n6'\"]]",
        ),
    ]);
}

/// Shape 3's trigger: a double-quoted VALUES value (top level and inside an
/// expression) beside a double-quoted name that is a column of a SELECT step,
/// or of a subquery in VALUES.
const DQS_TRIGGER: &str = "CREATE TRIGGER tq AFTER INSERT ON o BEGIN \
     INSERT INTO t VALUES (\"hello\"), (new.z), (\"x\" || new.z); \
     INSERT INTO t SELECT \"z\" FROM o WHERE z = new.z; \
     INSERT INTO t VALUES ((SELECT \"z\" FROM o WHERE z = new.z) + 100); END";

#[test]
fn a_double_quoted_value_in_a_trigger_body_is_a_string_like_stock() {
    assert_script_matches_stock(&[
        ("CREATE TABLE t(a)", OK),
        ("CREATE TABLE o(z)", OK),
        ("CREATE TABLE p(w)", OK),
        (DQS_TRIGGER, OK),
        ("INSERT INTO o VALUES (2)", OK),
        (
            "SELECT a, typeof(a) FROM t ORDER BY rowid",
            "rows=[[\"'hello'\", \"'text'\"], [\"2\", \"'integer'\"], [\"'x2'\", \"'text'\"], \
             [\"2\", \"'integer'\"], [\"102\", \"'integer'\"]]",
        ),
        // The schema keeps the text as written.
        (
            "SELECT sql = 'CREATE TRIGGER tq AFTER INSERT ON o BEGIN \
             INSERT INTO t VALUES (\"hello\"), (new.z), (\"x\" || new.z); \
             INSERT INTO t SELECT \"z\" FROM o WHERE z = new.z; \
             INSERT INTO t VALUES ((SELECT \"z\" FROM o WHERE z = new.z) + 100); END' \
             FROM sqlite_master WHERE name = 'tq'",
            "rows=[[\"1\"]]",
        ),
        // Negative: an unquoted name is a column, and there is none.
        (
            "CREATE TRIGGER tb AFTER INSERT ON p BEGIN INSERT INTO t VALUES (hello); END",
            OK,
        ),
        ("INSERT INTO p VALUES (1)", "error: no such column: hello"),
        ("SELECT count(*) FROM p", "rows=[[\"0\"]]"),
    ]);
}

/// The trigger a reopened file reads back from its schema fires the same way.
#[test]
fn a_reopened_trigger_body_keeps_its_double_quoted_strings_like_stock() {
    const READ: &str = "SELECT a, typeof(a) FROM t ORDER BY rowid";
    let dir = tempfile::tempdir().unwrap();
    let stock_path = dir.path().join("stock.db");
    {
        let stock = rusqlite::Connection::open(&stock_path).unwrap();
        stock
            .execute_batch(&format!(
                "CREATE TABLE t(a); CREATE TABLE o(z); {DQS_TRIGGER};"
            ))
            .unwrap();
    }
    let stock = rusqlite::Connection::open(&stock_path).unwrap();
    stock.execute_batch("INSERT INTO o VALUES (3)").unwrap();
    let expected = stock_outcome(&stock, READ);
    assert_eq!(
        expected,
        "rows=[[\"'hello'\", \"'text'\"], [\"3\", \"'integer'\"], [\"'x3'\", \"'text'\"], \
         [\"3\", \"'integer'\"], [\"103\", \"'integer'\"]]",
        "stock"
    );
    asupersync::test_utils::run_test(|| async {
        for prepared in [false, true] {
            let path = dir.path().join(format!("fsqlite_{prepared}.db"));
            let path = path.to_str().unwrap();
            {
                let conn = Connection::open(path).await.unwrap();
                for sql in ["CREATE TABLE t(a)", "CREATE TABLE o(z)", DQS_TRIGGER] {
                    conn.execute(sql).await.unwrap();
                }
            }
            let conn = Connection::open(path).await.unwrap();
            assert_eq!(
                fsqlite_outcome(&conn, "INSERT INTO o VALUES (3)", prepared).await,
                OK,
                "prepared={prepared}"
            );
            assert_eq!(
                fsqlite_outcome(&conn, READ, prepared).await,
                expected,
                "prepared={prepared}"
            );
        }
    });
}

/// bd-xyj6o: bare double-quoted names that resolve to no column fall back to
/// string literals in trigger bodies across UPDATE SET, INSERT ... SELECT,
/// WHERE, DELETE WHERE, UPSERT DO UPDATE SET/WHERE, and trigger WHEN clauses,
/// while double-quoted names that DO resolve (target columns, FROM columns,
/// NEW."col", OLD."col") keep resolving as columns.
#[test]
fn bd_xyj6o_trigger_body_dqs_set_select_where_and_negatives_match_stock() {
    assert_script_matches_stock(&[
        ("CREATE TABLE t(a)", OK),
        ("INSERT INTO t VALUES (1)", OK),
        ("CREATE TABLE o(z)", OK),
        ("CREATE TABLE u(k INTEGER PRIMARY KEY, a)", OK),
        ("INSERT INTO u VALUES (1, 'col_u')", OK),
        // Exact bd-xyj6o repro: UPDATE SET + INSERT ... SELECT.
        (
            "CREATE TRIGGER tu AFTER INSERT ON o WHEN NEW.z = 1 BEGIN \
             UPDATE t SET a = \"hello\"; \
             INSERT INTO t SELECT \"world\"; END",
            OK,
        ),
        ("INSERT INTO o VALUES (1)", OK),
        (
            "SELECT a, typeof(a) FROM t ORDER BY rowid",
            "rows=[[\"'hello'\", \"'text'\"], [\"'world'\", \"'text'\"]]",
        ),
        // WHERE, target-column resolution ("a"), NEW."z", and mixed column+DQS
        // in the same trigger body.
        (
            "CREATE TRIGGER tu2 AFTER INSERT ON o WHEN NEW.\"z\" = 2 BEGIN \
             UPDATE t SET a = 'w' WHERE a = \"hello\"; \
             INSERT INTO t SELECT \"a\" || 'x' FROM t WHERE a = \"world\"; \
             INSERT INTO t VALUES (NEW.\"z\"); END",
            OK,
        ),
        ("INSERT INTO o VALUES (2)", OK),
        (
            "SELECT a, typeof(a) FROM t ORDER BY rowid",
            "rows=[[\"'w'\", \"'text'\"], [\"'world'\", \"'text'\"], \
             [\"'worldx'\", \"'text'\"], [\"2\", \"'integer'\"]]",
        ),
        // Self-updating expression with resolving "a" and DQS "w", plus
        // SELECT list concatenating DQS "nope" with NEW."z", plus DELETE WHERE.
        (
            "CREATE TRIGGER tu3 AFTER INSERT ON o WHEN NEW.z = 3 BEGIN \
             UPDATE t SET a = \"a\" || '!' WHERE a = \"w\"; \
             INSERT INTO t SELECT \"nope\" || NEW.\"z\"; \
             DELETE FROM t WHERE a = \"worldx\"; END",
            OK,
        ),
        ("INSERT INTO o VALUES (3)", OK),
        (
            "SELECT a, typeof(a) FROM t ORDER BY rowid",
            "rows=[[\"'w!'\", \"'text'\"], [\"'world'\", \"'text'\"], \
             [\"2\", \"'integer'\"], [\"'nope3'\", \"'text'\"]]",
        ),
        // Trigger WHEN clause with a bare double-quoted string literal, plus
        // same name "a" acting as DQS string in outer FROM-less SELECT and as
        // column u.a inside a scalar subquery in the same step, plus outer
        // RETURNING observing the firing row.
        (
            "CREATE TRIGGER tu4 AFTER INSERT ON o WHEN NEW.\"z\" = \"go\" BEGIN \
             INSERT INTO t SELECT \"a\" || ':' || (SELECT \"a\" FROM u WHERE k = 1); END",
            OK,
        ),
        ("INSERT INTO o VALUES ('skip') RETURNING z", "rows=[[\"'skip'\"]]"),
        ("INSERT INTO o VALUES ('go') RETURNING z", "rows=[[\"'go'\"]]"),
        (
            "SELECT a FROM t ORDER BY rowid",
            "rows=[[\"'w!'\"], [\"'world'\"], [\"2\"], [\"'nope3'\"], [\"'a:col_u'\"]]",
        ),
        // UPSERT DO UPDATE SET + WHERE inside a trigger body.
        (
            "CREATE TRIGGER tu5 AFTER INSERT ON o WHEN NEW.z = 5 BEGIN \
             INSERT INTO u(k, a) VALUES (1, 'ignored') \
             ON CONFLICT(k) DO UPDATE SET a = \"upserted\" WHERE a = \"col_u\"; END",
            OK,
        ),
        ("INSERT INTO o VALUES (5)", OK),
        ("SELECT k, a FROM u ORDER BY k", "rows=[[\"1\", \"'upserted'\"]]"),
        // OLD."a" resolves to OLD column on UPDATE triggers alongside DQS.
        (
            "CREATE TRIGGER tu_old AFTER UPDATE ON u BEGIN \
             INSERT INTO t SELECT OLD.\"a\" || '->' || \"done\"; END",
            OK,
        ),
        ("UPDATE u SET a = 'final' WHERE k = 1", OK),
        (
            "SELECT a FROM t WHERE a LIKE '%->%'",
            "rows=[[\"'upserted->done'\"]]",
        ),
        // Dynamic schema evolution: adding column `hello` makes `"hello"`
        // resolve to the column instead of falling back to `'hello'`.
        ("CREATE TABLE evo(id INTEGER PRIMARY KEY, out_val TEXT)", OK),
        ("INSERT INTO evo VALUES (1, 'init')", OK),
        ("CREATE TABLE trig_evo(v INTEGER)", OK),
        (
            "CREATE TRIGGER tevo AFTER INSERT ON trig_evo BEGIN \
             UPDATE evo SET out_val = \"dyn\" WHERE id = 1; END",
            OK,
        ),
        ("INSERT INTO trig_evo VALUES (1)", OK),
        ("SELECT out_val FROM evo WHERE id = 1", "rows=[[\"'dyn'\"]]"),
        ("ALTER TABLE evo ADD COLUMN dyn TEXT DEFAULT 'from_col'", OK),
        ("INSERT INTO trig_evo VALUES (2)", OK),
        ("SELECT out_val FROM evo WHERE id = 1", "rows=[[\"'from_col'\"]]"),
        // Negatives: unquoted missing column, unquoted missing column alongside
        // a valid DQS literal, qualified NEW."missing", double-quoted LHS SET
        // target, and RETURNING inside a trigger body.
        ("CREATE TABLE n1(x)", OK),
        (
            "CREATE TRIGGER tn1 AFTER INSERT ON n1 BEGIN UPDATE t SET a = hello; END",
            OK,
        ),
        ("INSERT INTO n1 VALUES (1)", "error: no such column: hello"),
        ("CREATE TABLE n2(x)", OK),
        (
            "CREATE TRIGGER tn2 AFTER INSERT ON n2 BEGIN \
             UPDATE t SET a = \"hello\" WHERE missing_unquoted = 1; END",
            OK,
        ),
        (
            "INSERT INTO n2 VALUES (1)",
            "error: no such column: missing_unquoted",
        ),
        ("CREATE TABLE n3(x)", OK),
        (
            "CREATE TRIGGER tn3 AFTER INSERT ON n3 BEGIN \
             INSERT INTO t SELECT NEW.\"missing\"; END",
            OK,
        ),
        (
            "INSERT INTO n3 VALUES (1)",
            "error: no such column: NEW.missing",
        ),
        ("CREATE TABLE n4(x)", OK),
        (
            "CREATE TRIGGER tn4 AFTER INSERT ON n4 BEGIN \
             UPDATE t SET \"missing_lhs\" = 1; END",
            OK,
        ),
        (
            "INSERT INTO n4 VALUES (1)",
            "error: no such column: missing_lhs",
        ),
        (
            "CREATE TRIGGER tn5 AFTER INSERT ON n4 BEGIN \
             INSERT INTO t VALUES (1) RETURNING \"a\"; END",
            "error: cannot use RETURNING in a trigger",
        ),
    ]);
}

/// bd-xyj6o reopen: file-backed database reopened cleanly still resolves
/// trigger body UPDATE SET / INSERT ... SELECT / WHERE / WHEN DQS literals
/// identically to stock SQLite 3.54.1.
#[test]
fn bd_xyj6o_reopened_trigger_body_dqs_set_select_where_matches_stock() {
    const SETUP: &[&str] = &[
        "CREATE TABLE t(a)",
        "INSERT INTO t VALUES (1)",
        "CREATE TABLE o(z)",
        "CREATE TRIGGER tu AFTER INSERT ON o WHEN NEW.\"z\" = \"go\" BEGIN \
         UPDATE t SET a = \"hello\"; \
         INSERT INTO t SELECT \"world\"; \
         UPDATE t SET a = \"a\" || '!' WHERE a = \"hello\"; END",
    ];
    const READ: &str = "SELECT a, typeof(a) FROM t ORDER BY rowid";
    let dir = tempfile::tempdir().unwrap();
    let stock_path = dir.path().join("bd_xyj6o_stock.db");
    {
        let stock = rusqlite::Connection::open(&stock_path).unwrap();
        for sql in SETUP {
            stock.execute_batch(sql).unwrap();
        }
    }
    let stock = rusqlite::Connection::open(&stock_path).unwrap();
    stock.execute_batch("INSERT INTO o VALUES ('go')").unwrap();
    let expected = stock_outcome(&stock, READ);
    assert_eq!(
        expected,
        "rows=[[\"'hello!'\", \"'text'\"], [\"'world'\", \"'text'\"]]",
        "stock"
    );
    asupersync::test_utils::run_test(|| async {
        for prepared in [false, true] {
            let path = dir.path().join(format!("bd_xyj6o_fsqlite_{prepared}.db"));
            let path = path.to_str().unwrap();
            {
                let conn = Connection::open(path).await.unwrap();
                for sql in SETUP {
                    conn.execute(sql).await.unwrap();
                }
                conn.close().await.unwrap();
            }
            let conn = Connection::open(path).await.unwrap();
            assert_eq!(
                fsqlite_outcome(&conn, "INSERT INTO o VALUES ('go')", prepared).await,
                OK,
                "prepared={prepared}"
            );
            assert_eq!(
                fsqlite_outcome(&conn, READ, prepared).await,
                expected,
                "prepared={prepared}"
            );
            conn.close().await.unwrap();
        }
    });
}

const VARIABLES: &str = "error: trigger cannot use variables";

/// bd-drb18: stock's sqlite3FinishTrigger refuses a bind parameter anywhere
/// in a trigger's WHEN clause or body (its DbFixer), for every parameter
/// spelling and every step kind, TEMP triggers too. fsqlite accepted and
/// stored such triggers. Controls: a `?` inside a string or a quoted name is
/// no parameter, IF NOT EXISTS over an existing trigger does nothing, and
/// the errors sqlite3BeginTrigger and the parser raise come first.
#[test]
fn bd_drb18_a_trigger_with_a_bind_parameter_is_refused_like_stock() {
    assert_script_matches_stock(&[
        ("CREATE TABLE t(a)", OK),
        ("CREATE TABLE log(x UNIQUE)", OK),
        ("CREATE TEMP TABLE tt(c)", OK),
        (
            "CREATE TRIGGER v1 AFTER INSERT ON t BEGIN SELECT ?; END",
            VARIABLES,
        ),
        (
            "CREATE TRIGGER v2 AFTER INSERT ON t BEGIN INSERT INTO log VALUES (?1); END",
            VARIABLES,
        ),
        (
            "CREATE TRIGGER v3 AFTER INSERT ON t WHEN new.a = :x BEGIN \
             INSERT INTO log VALUES (1); END",
            VARIABLES,
        ),
        (
            "CREATE TRIGGER v4 AFTER INSERT ON t BEGIN UPDATE log SET x = @y; END",
            VARIABLES,
        ),
        (
            "CREATE TRIGGER v5 AFTER INSERT ON t BEGIN DELETE FROM log WHERE x = $z; END",
            VARIABLES,
        ),
        (
            "CREATE TRIGGER v6 AFTER INSERT ON t BEGIN \
             INSERT INTO log SELECT a FROM t WHERE a IN (SELECT ?); END",
            VARIABLES,
        ),
        (
            "CREATE TRIGGER v7 AFTER INSERT ON t BEGIN \
             UPDATE log SET x = 1 FROM (SELECT ? AS k) AS s WHERE x = s.k; END",
            VARIABLES,
        ),
        (
            "CREATE TRIGGER v8 AFTER INSERT ON t BEGIN INSERT INTO log VALUES (new.a) \
             ON CONFLICT (x) DO UPDATE SET x = ?; END",
            VARIABLES,
        ),
        (
            "CREATE TRIGGER v9 AFTER INSERT ON t BEGIN INSERT INTO log VALUES (new.a) \
             ON CONFLICT (x) WHERE x > ? DO NOTHING; END",
            VARIABLES,
        ),
        (
            "CREATE TEMP TRIGGER v10 AFTER INSERT ON tt BEGIN SELECT ?; END",
            VARIABLES,
        ),
        (
            "CREATE TRIGGER v11 AFTER INSERT ON t BEGIN SELECT CASE WHEN new.a THEN ?2 END; END",
            VARIABLES,
        ),
        (
            "CREATE TRIGGER v12 BEFORE DELETE ON t WHEN EXISTS \
             (SELECT 1 FROM log WHERE x = ?) BEGIN SELECT 1; END",
            VARIABLES,
        ),
        (
            "CREATE TRIGGER v13 AFTER INSERT ON t BEGIN \
             SELECT sum(a) OVER (ORDER BY a ROWS ? PRECEDING) FROM t; END",
            VARIABLES,
        ),
        // Controls.
        (
            "CREATE TRIGGER c1 AFTER INSERT ON t BEGIN INSERT INTO log VALUES ('?1 :x'); END",
            OK,
        ),
        (
            "CREATE TRIGGER c2 AFTER INSERT ON t WHEN new.a > 0 BEGIN \
             INSERT INTO log SELECT \"$x\" + new.a FROM (SELECT 5 AS \"$x\"); END",
            OK,
        ),
        ("INSERT INTO t VALUES (1)", OK),
        (
            "SELECT x FROM log ORDER BY x",
            "rows=[[\"6\"], [\"'?1 :x'\"]]",
        ),
        (
            "CREATE TRIGGER IF NOT EXISTS c1 AFTER INSERT ON t BEGIN SELECT ?; END",
            OK,
        ),
        (
            "CREATE TRIGGER n1 AFTER INSERT ON nosuch BEGIN SELECT ?; END",
            "error: no such table: main.nosuch",
        ),
        (
            "CREATE TRIGGER c1 AFTER INSERT ON t BEGIN SELECT ?; END",
            "error: trigger c1 already exists",
        ),
        (
            "CREATE TRIGGER n2 AFTER INSERT ON t BEGIN INSERT INTO main.log VALUES (?); END",
            QUALIFIED,
        ),
        (
            "SELECT name FROM sqlite_master WHERE type = 'trigger' ORDER BY name",
            "rows=[[\"'c1'\"], [\"'c2'\"]]",
        ),
        (
            "SELECT name FROM sqlite_temp_master WHERE type = 'trigger'",
            "rows=[]",
        ),
    ]);
}

/// bd-drb18 load side: stored trigger text holding bind parameters (written
/// by an fsqlite that accepted them, or through writable_schema) still
/// loads, and stock's schema load turns each parameter into NULL. fsqlite
/// read the firing statement's own bindings instead, and a `?5` in WHEN
/// failed every INSERT with "bind parameter index out of range".
#[test]
fn bd_drb18_a_loaded_trigger_binds_its_variables_as_null_like_stock() {
    const PLANT: &str = "CREATE TABLE t(a, b); CREATE TABLE log(x, y, z, w); \
         CREATE TRIGGER tr AFTER INSERT ON t BEGIN INSERT INTO log VALUES (1, 2, 3, 4); END; \
         PRAGMA writable_schema = ON; \
         UPDATE sqlite_master SET sql = 'CREATE TRIGGER tr AFTER INSERT ON t \
         WHEN ?5 IS NULL BEGIN INSERT INTO log VALUES (?1, ?2, :x, ?); END' \
         WHERE name = 'tr'; \
         PRAGMA writable_schema = OFF;";
    const READ: &str = "SELECT quote(x), quote(y), quote(z), quote(w) FROM log ORDER BY rowid";
    const FIRE: &str = "INSERT INTO t VALUES (?1, ?2)";
    let dir = tempfile::tempdir().unwrap();
    let plant = |name: &str| {
        let path = dir.path().join(name);
        rusqlite::Connection::open(&path)
            .unwrap()
            .execute_batch(PLANT)
            .unwrap();
        path
    };

    let stock = rusqlite::Connection::open(plant("bd_drb18_stock.db")).unwrap();
    stock.execute(FIRE, rusqlite::params![42, "bee"]).unwrap();
    stock
        .execute_batch("INSERT INTO t VALUES (7, 'sea')")
        .unwrap();
    let expected = stock_outcome(&stock, READ);
    assert_eq!(
        expected,
        "rows=[[\"'NULL'\", \"'NULL'\", \"'NULL'\", \"'NULL'\"], \
         [\"'NULL'\", \"'NULL'\", \"'NULL'\", \"'NULL'\"]]",
        "stock"
    );

    let fsqlite_path = plant("bd_drb18_fsqlite.db");
    asupersync::test_utils::run_test(|| async {
        let conn = Connection::open(fsqlite_path.to_str().unwrap())
            .await
            .unwrap();
        conn.execute_with_params(FIRE, &[SqliteValue::Integer(42), SqliteValue::from("bee")])
            .await
            .expect("a parameterized INSERT fires the loaded trigger");
        conn.execute("INSERT INTO t VALUES (7, 'sea')")
            .await
            .expect("a literal INSERT fires the loaded trigger");
        assert_eq!(fsqlite_outcome(&conn, READ, false).await, expected);
        conn.close().await.unwrap();
    });
}

/// bd-zwopm: outside TEMP, stock's sqlite3FinishTrigger refuses a FROM source
/// qualified with any database but the trigger's own, wherever the body or
/// WHEN names it, with the database as written. fsqlite stored such
/// triggers: the file it wrote was "malformed" to stock, and the trigger
/// failed when it fired. One walk reports the first of this and a variable
/// (bd-drb18): steps, then WHEN; an UPDATE's SET before its FROM; a SELECT's
/// FROM before its expressions. A trigger in an attached database judges
/// against that database. Controls: `main.t` and `MAIN.t` in a main trigger,
/// `aux.at` in an aux trigger, a TEMP trigger reading `aux.at` (it fires).
#[test]
fn bd_zwopm_a_persistent_trigger_naming_another_database_is_refused_like_stock() {
    assert_script_matches_stock(&[
        ("ATTACH ':memory:' AS aux", OK),
        ("CREATE TABLE aux.at(x)", OK),
        ("INSERT INTO aux.at VALUES (5)", OK),
        ("CREATE TABLE aux.alog(y)", OK),
        ("CREATE TABLE t(a)", OK),
        ("CREATE TABLE log(x UNIQUE)", OK),
        ("CREATE TEMP TABLE tt(z)", OK),
        (
            "CREATE TRIGGER d1 AFTER INSERT ON t BEGIN INSERT INTO log SELECT z FROM temp.tt; END",
            "error: trigger d1 cannot reference objects in database temp",
        ),
        (
            "CREATE TRIGGER d2 AFTER INSERT ON t BEGIN INSERT INTO log SELECT x FROM aux.at; END",
            "error: trigger d2 cannot reference objects in database aux",
        ),
        (
            "CREATE TRIGGER d3 AFTER INSERT ON t BEGIN \
             INSERT INTO log VALUES ((SELECT z FROM temp.tt)); END",
            "error: trigger d3 cannot reference objects in database temp",
        ),
        (
            "CREATE TRIGGER d4 AFTER INSERT ON t WHEN EXISTS (SELECT 1 FROM temp.tt) BEGIN \
             SELECT 1; END",
            "error: trigger d4 cannot reference objects in database temp",
        ),
        (
            "CREATE TRIGGER d5 AFTER INSERT ON t BEGIN \
             UPDATE log SET x = (SELECT z FROM temp.tt); END",
            "error: trigger d5 cannot reference objects in database temp",
        ),
        (
            "CREATE TRIGGER d6 AFTER INSERT ON t BEGIN UPDATE log SET x = tt.z FROM temp.tt; END",
            "error: trigger d6 cannot reference objects in database temp",
        ),
        (
            "CREATE TRIGGER d7 AFTER INSERT ON t BEGIN \
             DELETE FROM log WHERE x IN (SELECT z FROM temp.tt); END",
            "error: trigger d7 cannot reference objects in database temp",
        ),
        (
            "CREATE TRIGGER d8 AFTER INSERT ON t BEGIN INSERT INTO log SELECT q FROM nosuchdb.q; END",
            "error: trigger d8 cannot reference objects in database nosuchdb",
        ),
        (
            "CREATE TRIGGER d9 AFTER INSERT ON t BEGIN \
             INSERT INTO log WITH c AS (SELECT z FROM temp.tt) SELECT z FROM c; END",
            "error: trigger d9 cannot reference objects in database temp",
        ),
        (
            "CREATE TRIGGER d10 AFTER INSERT ON t BEGIN INSERT INTO log VALUES (new.a) \
             ON CONFLICT (x) DO UPDATE SET x = (SELECT z FROM temp.tt); END",
            "error: trigger d10 cannot reference objects in database temp",
        ),
        // The name as written. (A keyword spelled so, `TEMP.tt`, is the
        // parser's lowercasing of keyword identifiers: bd-iz94l's keeper.)
        (
            "CREATE TRIGGER d11 AFTER INSERT ON t BEGIN SELECT * FROM t JOIN NoSuch.q ON 1; END",
            "error: trigger d11 cannot reference objects in database NoSuch",
        ),
        // The first refusal of one walk.
        (
            "CREATE TRIGGER m1 AFTER INSERT ON t BEGIN INSERT INTO log SELECT ? FROM temp.tt; END",
            "error: trigger m1 cannot reference objects in database temp",
        ),
        (
            "CREATE TRIGGER m2 AFTER INSERT ON t BEGIN UPDATE log SET x = ? FROM temp.tt; END",
            VARIABLES,
        ),
        (
            "CREATE TRIGGER m3 AFTER INSERT ON t WHEN ? BEGIN \
             INSERT INTO log SELECT z FROM temp.tt; END",
            "error: trigger m3 cannot reference objects in database temp",
        ),
        (
            "CREATE TRIGGER m4 AFTER INSERT ON t WHEN (SELECT 1 FROM temp.tt) BEGIN SELECT ?; END",
            VARIABLES,
        ),
        (
            "CREATE TRIGGER m5 AFTER INSERT ON t BEGIN \
             SELECT ?; INSERT INTO log SELECT z FROM temp.tt; END",
            VARIABLES,
        ),
        // A trigger in an attached database belongs to that database.
        (
            "CREATE TRIGGER aux.a1 AFTER INSERT ON at BEGIN \
             INSERT INTO alog SELECT a FROM main.t; END",
            "error: trigger a1 cannot reference objects in database main",
        ),
        (
            "CREATE TRIGGER aux.a2 AFTER INSERT ON at BEGIN \
             INSERT INTO alog SELECT z FROM temp.tt; END",
            "error: trigger a2 cannot reference objects in database temp",
        ),
        (
            "CREATE TRIGGER aux.a3 AFTER INSERT ON at BEGIN \
             INSERT INTO alog SELECT x FROM aux.at; END",
            OK,
        ),
        // Controls.
        (
            "CREATE TRIGGER c1 AFTER INSERT ON t BEGIN INSERT INTO log SELECT a FROM main.t; END",
            OK,
        ),
        (
            "CREATE TRIGGER c2 AFTER INSERT ON t BEGIN \
             INSERT INTO log SELECT a + 10 FROM MAIN.t WHERE a > 100; END",
            OK,
        ),
        (
            "CREATE TEMP TRIGGER c3 AFTER INSERT ON t BEGIN INSERT INTO tt SELECT x FROM aux.at; END",
            OK,
        ),
        ("INSERT INTO t VALUES (1)", OK),
        ("SELECT x FROM log", "rows=[[\"1\"]]"),
        ("SELECT z FROM tt", "rows=[[\"5\"]]"),
        (
            "SELECT name FROM sqlite_master WHERE type = 'trigger' ORDER BY name",
            "rows=[[\"'c1'\"], [\"'c2'\"]]",
        ),
        (
            "SELECT name FROM aux.sqlite_master WHERE type = 'trigger'",
            "rows=[[\"'a3'\"]]",
        ),
        (
            "SELECT name FROM sqlite_temp_master WHERE type = 'trigger'",
            "rows=[[\"'c3'\"]]",
        ),
    ]);
}

/// bd-zwopm: the database refusal and bd-drb18's variables refusal come from
/// one DbFixer walk, so which one a body draws is the first it meets in
/// stock's order: a SELECT's FROM items and their ON clauses, then its CTEs,
/// its expressions, its FROM subqueries; compound arms (and the rows of a
/// VALUES holding a subquery) right to left; an IN operand before its
/// subquery; a parenthesized join that opens the FROM list as part of that
/// list. A per-part check (sources first, then variables) gets n1, n2, n5-n10
/// and n13 wrong. A multi-row VALUES whose later rows are constant codes them
/// into a coroutine as it parses, so a `?` there never meets the walk: stock
/// stores v1, v2 and v5-v8, and the trigger reads that parameter as NULL when
/// it fires.
#[test]
fn bd_zwopm_the_first_refusal_follows_stock_dbfixer_walk_order() {
    assert_script_matches_stock(&[
        ("CREATE TABLE t(a)", OK),
        ("CREATE TABLE log(x)", OK),
        ("CREATE TEMP TABLE tt(z)", OK),
        (
            "CREATE TRIGGER n1 AFTER INSERT ON t BEGIN \
             INSERT INTO log SELECT ? FROM (SELECT z FROM temp.tt); END",
            VARIABLES,
        ),
        (
            "CREATE TRIGGER n2 AFTER INSERT ON t BEGIN \
             INSERT INTO log SELECT ?, (SELECT z FROM temp.tt); END",
            VARIABLES,
        ),
        (
            "CREATE TRIGGER n3 AFTER INSERT ON t BEGIN \
             INSERT INTO log SELECT (SELECT z FROM temp.tt), ?; END",
            "error: trigger n3 cannot reference objects in database temp",
        ),
        (
            "CREATE TRIGGER n4 AFTER INSERT ON t BEGIN \
             INSERT INTO log SELECT a FROM t WHERE ? UNION ALL SELECT z FROM temp.tt; END",
            "error: trigger n4 cannot reference objects in database temp",
        ),
        (
            "CREATE TRIGGER n5 AFTER INSERT ON t BEGIN \
             INSERT INTO log SELECT z FROM temp.tt UNION ALL SELECT ?; END",
            VARIABLES,
        ),
        (
            "CREATE TRIGGER n6 AFTER INSERT ON t BEGIN \
             INSERT INTO log VALUES (?), ((SELECT z FROM temp.tt)); END",
            "error: trigger n6 cannot reference objects in database temp",
        ),
        (
            "CREATE TRIGGER n7 AFTER INSERT ON t BEGIN \
             INSERT INTO log VALUES ((SELECT z FROM temp.tt)), (?); END",
            VARIABLES,
        ),
        (
            "CREATE TRIGGER n8 AFTER INSERT ON t BEGIN \
             SELECT 1 FROM t JOIN (SELECT 1) ON ? JOIN temp.tt; END",
            VARIABLES,
        ),
        (
            "CREATE TRIGGER n9 AFTER INSERT ON t BEGIN \
             DELETE FROM log WHERE ? AND x IN (SELECT z FROM temp.tt); END",
            VARIABLES,
        ),
        (
            "CREATE TRIGGER n10 AFTER INSERT ON t BEGIN \
             DELETE FROM log WHERE ? IN (SELECT z FROM temp.tt); END",
            VARIABLES,
        ),
        (
            "CREATE TRIGGER n11 AFTER INSERT ON t BEGIN \
             INSERT INTO log WITH c AS (SELECT ?) SELECT z FROM temp.tt; END",
            "error: trigger n11 cannot reference objects in database temp",
        ),
        (
            "CREATE TRIGGER n12 AFTER INSERT ON t BEGIN \
             INSERT INTO log WITH c AS (SELECT z FROM temp.tt) SELECT ? FROM c; END",
            "error: trigger n12 cannot reference objects in database temp",
        ),
        (
            "CREATE TRIGGER n13 AFTER INSERT ON t BEGIN \
             SELECT 1 FROM (SELECT 1 FROM temp.tt) WHERE ?; END",
            VARIABLES,
        ),
        (
            "CREATE TRIGGER n14 AFTER INSERT ON t BEGIN SELECT 1 FROM t JOIN temp.tt ON ?; END",
            "error: trigger n14 cannot reference objects in database temp",
        ),
        (
            "CREATE TRIGGER n15 AFTER INSERT ON t BEGIN \
             UPDATE log SET x = 1 FROM (SELECT ? AS q) JOIN temp.tt ON 1; END",
            "error: trigger n15 cannot reference objects in database temp",
        ),
        (
            "CREATE TRIGGER n16 AFTER INSERT ON t BEGIN \
             SELECT 1 FROM (t JOIN temp.tt ON 1) WHERE ?; END",
            "error: trigger n16 cannot reference objects in database temp",
        ),
        (
            "CREATE TRIGGER n17 AFTER INSERT ON t BEGIN SELECT 1 FROM t, (SELECT ?), temp.tt; END",
            "error: trigger n17 cannot reference objects in database temp",
        ),
        (
            "CREATE TRIGGER n18 AFTER INSERT ON t BEGIN INSERT INTO log VALUES (?), (1); END",
            VARIABLES,
        ),
        // Coroutine rows.
        (
            "CREATE TRIGGER v1 AFTER INSERT ON t BEGIN INSERT INTO log VALUES (1), (?); END",
            OK,
        ),
        (
            "CREATE TRIGGER v2 AFTER INSERT ON t BEGIN INSERT INTO log VALUES (1), (2), (?); END",
            OK,
        ),
        (
            "CREATE TRIGGER v3 AFTER INSERT ON t BEGIN \
             INSERT INTO log VALUES (1), (?), ((SELECT z FROM temp.tt)); END",
            "error: trigger v3 cannot reference objects in database temp",
        ),
        (
            "CREATE TRIGGER v4 AFTER INSERT ON t BEGIN INSERT INTO log VALUES ((SELECT 5)), (?); END",
            VARIABLES,
        ),
        (
            "CREATE TRIGGER v5 AFTER INSERT ON t BEGIN SELECT * FROM (VALUES (1), (?)); END",
            OK,
        ),
        (
            "CREATE TRIGGER v6 AFTER INSERT ON t BEGIN \
             INSERT INTO log SELECT 1 UNION ALL VALUES (1), (?); END",
            OK,
        ),
        (
            "CREATE TRIGGER v7 AFTER INSERT ON t WHEN 1 IN (VALUES (1), (?)) BEGIN SELECT 1; END",
            OK,
        ),
        (
            "CREATE TRIGGER v8 AFTER INSERT ON t BEGIN INSERT INTO log VALUES (1), (?), (3); END",
            OK,
        ),
        ("INSERT INTO t VALUES (9)", OK),
        (
            "SELECT count(*), count(x), sum(x) FROM log",
            "rows=[[\"11\", \"7\", \"10\"]]",
        ),
        (
            "SELECT name FROM sqlite_master WHERE type = 'trigger' ORDER BY name",
            "rows=[[\"'v1'\"], [\"'v2'\"], [\"'v5'\"], [\"'v6'\"], [\"'v7'\"], [\"'v8'\"]]",
        ),
    ]);
}

/// bd-3f2r6: CREATE VIEW runs the same DbFixer walk ("view" flavor) after
/// refusing any bind parameter. A table-valued function's schema is a FROM
/// source like a table's (o1, o2, o10 were stored, and stock then cannot
/// load that schema), and with two foreign databases the error names the
/// first the walk meets (o5-o8 named the other one). A view in an attached
/// database may name that database on a table-valued function (o9: stored as
/// written, and it reads back).
#[test]
fn bd_3f2r6_a_view_naming_another_database_is_refused_in_dbfixer_walk_order() {
    assert_script_matches_stock(&[
        ("ATTACH ':memory:' AS aux", OK),
        ("CREATE TABLE aux.at(x)", OK),
        ("CREATE TABLE t(a)", OK),
        ("CREATE TEMP TABLE tt(z)", OK),
        (
            "CREATE VIEW o1 AS SELECT * FROM temp.json_each(1)",
            "error: view o1 cannot reference objects in database temp",
        ),
        (
            "CREATE VIEW o2 AS SELECT * FROM t, aux.json_each(a)",
            "error: view o2 cannot reference objects in database aux",
        ),
        ("CREATE VIEW o3 AS SELECT * FROM main.json_each(1)", OK),
        (
            "CREATE VIEW o4 AS SELECT * FROM json_each((SELECT z FROM temp.tt))",
            "error: view o4 cannot reference objects in database temp",
        ),
        (
            "CREATE VIEW o5 AS SELECT (SELECT z FROM temp.tt), x FROM aux.at",
            "error: view o5 cannot reference objects in database aux",
        ),
        (
            "CREATE VIEW o6 AS SELECT * FROM t WHERE a IN (SELECT z FROM temp.tt) \
             UNION SELECT x FROM aux.at",
            "error: view o6 cannot reference objects in database aux",
        ),
        (
            "CREATE VIEW o7 AS SELECT * FROM (SELECT z FROM temp.tt), aux.at",
            "error: view o7 cannot reference objects in database aux",
        ),
        (
            "CREATE VIEW o8 AS WITH c AS (SELECT x FROM aux.at) SELECT z FROM temp.tt",
            "error: view o8 cannot reference objects in database temp",
        ),
        ("CREATE VIEW aux.o9 AS SELECT * FROM aux.json_each(1)", OK),
        (
            "CREATE VIEW aux.o10 AS SELECT * FROM main.json_each(1)",
            "error: view o10 cannot reference objects in database main",
        ),
        ("CREATE TEMP VIEW o11 AS SELECT * FROM aux.json_each(1)", OK),
        ("CREATE VIEW o12 AS SELECT * FROM pragma_table_info(1)", OK),
        (
            "CREATE VIEW w1 AS SELECT a FROM t WHERE a IN temp.tt",
            "error: view w1 cannot reference objects in database temp",
        ),
        (
            "CREATE VIEW w3 AS WITH c AS (SELECT z FROM temp.tt) SELECT z FROM c",
            "error: view w3 cannot reference objects in database temp",
        ),
        (
            "CREATE VIEW w4 AS SELECT a FROM t JOIN (SELECT z FROM temp.tt) ON 1",
            "error: view w4 cannot reference objects in database temp",
        ),
        (
            "CREATE VIEW w5 AS SELECT a FROM t UNION SELECT x FROM aux.at",
            "error: view w5 cannot reference objects in database aux",
        ),
        (
            "CREATE VIEW w7 AS SELECT a FROM t WHERE a > (SELECT count(*) FROM nosuch.q)",
            "error: view w7 cannot reference objects in database nosuch",
        ),
        (
            "CREATE VIEW w8 AS SELECT * FROM temp.json_each(1)",
            "error: view w8 cannot reference objects in database temp",
        ),
        (
            "CREATE VIEW aux.w9 AS SELECT a FROM main.t",
            "error: view w9 cannot reference objects in database main",
        ),
        (
            "CREATE VIEW aux.w10 AS SELECT x FROM aux.at \
             WHERE x IN (SELECT z FROM temp.tt)",
            "error: view w10 cannot reference objects in database temp",
        ),
        (
            "CREATE VIEW w11 AS SELECT count(*) \
             FILTER (WHERE a IN (SELECT z FROM temp.tt)) FROM t",
            "error: view w11 cannot reference objects in database temp",
        ),
        (
            "CREATE VIEW w12 AS SELECT a FROM t ORDER BY (SELECT z FROM temp.tt)",
            "error: view w12 cannot reference objects in database temp",
        ),
        ("CREATE VIEW w13 AS SELECT a FROM main.t", OK),
        ("CREATE TEMP VIEW w14 AS SELECT x FROM aux.at", OK),
        (
            "CREATE VIEW p1 AS SELECT ? FROM temp.tt",
            "error: parameters are not allowed in views",
        ),
        (
            "CREATE VIEW p5 AS SELECT * FROM (temp.tt JOIN t ON 1)",
            "error: view p5 cannot reference objects in database temp",
        ),
        (
            "CREATE VIEW p6 AS SELECT * FROM t, (temp.tt JOIN aux.x ON 1)",
            "error: view p6 cannot reference objects in database temp",
        ),
        (
            "CREATE VIEW p7 AS SELECT * FROM t \
             WHERE a IN (VALUES (1), ((SELECT z FROM temp.tt)))",
            "error: view p7 cannot reference objects in database temp",
        ),
        (
            "SELECT name FROM sqlite_master WHERE type = 'view' ORDER BY name",
            "rows=[[\"'o12'\"], [\"'o3'\"], [\"'w13'\"]]",
        ),
        (
            "SELECT name FROM aux.sqlite_master WHERE type = 'view'",
            "rows=[[\"'o9'\"]]",
        ),
        (
            "SELECT sql FROM aux.sqlite_master WHERE name = 'o9'",
            "rows=[[\"'CREATE VIEW o9 AS SELECT * FROM aux.json_each(1)'\"]]",
        ),
        ("SELECT value FROM aux.o9", "rows=[[\"1\"]]"),
        (
            "SELECT name FROM sqlite_temp_master WHERE type = 'view' ORDER BY name",
            "rows=[[\"'o11'\"], [\"'w14'\"]]",
        ),
    ]);
}
