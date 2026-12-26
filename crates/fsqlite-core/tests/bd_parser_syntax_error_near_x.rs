#![recursion_limit = "512"]

// Keeper (bd-parser-syntax-error-format-6w6kp, Part B: expression-position catch-all
// unexpected tokens). An unexpected token in expression position now reports stock's
// `near "<lexeme>": syntax error`; an unexpected end-of-input reports `incomplete
// input`; and (Part A, already landed) a lexer error token reports `unrecognized
// token: "X"` verbatim — all WITHOUT the old `SQL error at offset N:` wrapper.
// Oracle: sqlite3 3.46.1 (parser messages are version-stable). Other emit sites
// (e.g. `expected column name after '.'`, trigger-body restrictions) are deferred to
// later slices and intentionally not asserted here.
use fsqlite_core::connection::Connection;
use fsqlite_error::FrankenError;

#[test]
fn parser_unexpected_tokens_preserve_recoverable_metadata() {
    asupersync::test_utils::run_test(|| async {
        let c = Connection::open(":memory:").await.unwrap();
        let execute_error = c
            .execute("NOT VALID SQL {{{{")
            .await
            .expect_err("malformed statement must be rejected");
        let query_error = c
            .query("SELECT FROM t")
            .await
            .expect_err("malformed query must be rejected");

        for (error, expected_token) in [(execute_error, "NOT"), (query_error, "FROM")] {
            assert!(matches!(
                &error,
                FrankenError::SyntaxError { token } if token == expected_token
            ));
            assert_eq!(
                error.to_string(),
                format!("near \"{expected_token}\": syntax error")
            );
            assert_eq!(error.exit_code(), 1);
            assert_eq!(error.extended_error_code(), 1);
            assert!(!error.is_transient());
            assert!(error.is_user_recoverable());
        }

        let rows = c.query("SELECT 1").await.expect("corrected SQL must succeed");
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].values(), &[fsqlite_types::SqliteValue::Integer(1)]);
    });
}

async fn err_of(sql: &str) -> String {
    let c = Connection::open(":memory:").await.unwrap();
    c.query(sql)
        .await
        .expect_err("malformed SQL must be rejected")
        .to_string()
}

#[test]
fn parser_syntax_errors_match_stock_near_x() {
    asupersync::test_utils::run_test(|| async {
        // Part B: unexpected token in expression position -> near "<lexeme>": syntax error.
        assert_eq!(err_of("SELECT FROM t").await, "near \"FROM\": syntax error");
        assert_eq!(err_of("SELECT .").await, "near \".\": syntax error");
        assert_eq!(
            err_of("SELECT count(DISTINCT *)").await,
            "near \"*\": syntax error",
        );
        // Part B: unexpected end-of-input -> incomplete input.
        assert_eq!(err_of("SELECT").await, "incomplete input");
        assert_eq!(err_of("SELECT 1 +").await, "incomplete input");
        // Part A (already landed): lexer error token -> verbatim, no prefix.
        assert_eq!(err_of("SELECT 0xGG").await, "unrecognized token: \"0xGG\"");

        // Valid SQL is unaffected.
        let c = Connection::open(":memory:").await.unwrap();
        c.execute("CREATE TABLE t(a, b)").await.unwrap();
        c.query("SELECT a FROM t")
            .await
            .expect("valid query must succeed");
    });
}

#[test]
fn parser_expected_family_and_generic_match_stock_near_x() {
    asupersync::test_utils::run_test(|| async {
        // Part B-ext: the "expected X" expression-grammar family (err_here) and the
        // generic statement-position unexpected-token sites (err_expected /
        // err_unexpected) now render as stock's `near "<lexeme>": syntax error`
        // (non-EOF) or `incomplete input` (EOF), with NO `SQL error at offset N:`
        // prefix. Oracle: rusqlite (bundled SQLite 3.53.2) + sqlite3 CLI 3.46.1
        // (parser diagnostics are version-stable). bd-parser-syntax-error-format-6w6kp.

        // ── expected-X expression family (err_here) → near "<lexeme>" ──
        assert_eq!(
            err_of("SELECT 1 BETWEEN 2 3").await,
            "near \"3\": syntax error"
        );
        assert_eq!(
            err_of("SELECT CASE WHEN 1 2 END").await,
            "near \"2\": syntax error"
        );
        assert_eq!(
            err_of("SELECT 1 COLLATE 2").await,
            "near \"2\": syntax error"
        );
        assert_eq!(
            err_of("SELECT count(* ORDER BY 1)").await,
            "near \"ORDER\": syntax error",
        );

        // ── generic statement-position unexpected token (err_unexpected / err_expected) ──
        assert_eq!(err_of("SELECT 1 2").await, "near \"2\": syntax error");
        assert_eq!(
            err_of("WITH x AS (SELECT 1) FOO").await,
            "near \"FOO\": syntax error",
        );
        assert_eq!(err_of("CREATE FOO").await, "near \"FOO\": syntax error");
        assert_eq!(
            err_of("ALTER TABLE t FOO").await,
            "near \"FOO\": syntax error"
        );

        // ── EOF within the expected-X family → incomplete input ──
        assert_eq!(err_of("SELECT 1 BETWEEN 2").await, "incomplete input");
        assert_eq!(err_of("SELECT a.").await, "incomplete input");

        // ── Part C: a NATURAL join with ON/USING → stock's fixed message VERBATIM ──
        assert_eq!(
            err_of("SELECT * FROM t NATURAL JOIN u ON t.a = u.a").await,
            "a NATURAL join may not have an ON or USING clause",
        );
    });
}

/// A token that SQLite's tokenizer does not know, or a string without an end,
/// never gets as far as the grammar: it is named as such wherever it stands,
/// unless the statement went wrong before it.
#[test]
fn an_unknown_token_is_named_wherever_it_stands() {
    const STATEMENTS: &[&str] = &[
        "SELECT 'it's'",
        "SELECT 1 ^ 2",
        "SELECT 1 # 2",
        "SELECT 1 @ 2",
        "SELECT 1 ! 2",
        "SELECT !1",
        "SELECT 1 \\ 2",
        "SELECT 1 {2}",
        "SELECT 1 123abc",
        "SELECT 1 x'1'",
        "SELECT 1 \"b",
        "SELECT 1 `b",
        "SELECT 1 [b",
        "SELECT a ^ b FROM t",
        "SELECT a FROM t WHERE b = 1 ^ 2",
        "SELECT a FROM t ORDER BY a ^ b",
        "SELECT a FROM t ^",
        "SELECT a FROM t ON 1 ^",
        "SELECT (1 ^ 2)",
        "SELECT abs(1 ^)",
        "SELECT CASE 1 ^ END",
        "SELECT 1 BETWEEN 2 ^ 3",
        "SELECT 1 COLLATE ^",
        "SELECT 1 LIMIT 2 ^",
        "UPDATE t SET a = 1 ^ 2",
        "UPDATE t SET ^",
        "INSERT INTO t VALUES (1 ^ 2, 3)",
        "INSERT INTO ^",
        "DELETE FROM t WHERE a = 1 $",
        "CREATE TABLE u(a ^)",
        "CREATE ^",
        "DROP ^ t",
        "PRAGMA ^",
        "^",
        // The grammar stops first.
        "SELECT 'it's fine'",
        "SELECT FROM ^",
        "SELECT 1 2 ^",
        "CREATE FOO ^",
        // Nothing but tokens SQLite knows.
        "SELECT ?0",
        "SELECT 0x1234567890abcdef0",
        "SELECT 1 0x1234567890abcdef0",
        "SELECT 1 ?0",
        "SELECT 1 :b",
        "SELECT 1 0x1F",
    ];
    let stock = rusqlite::Connection::open_in_memory().unwrap();
    stock.execute_batch("CREATE TABLE t(a, b)").unwrap();
    asupersync::test_utils::run_test(|| async {
        let ours = Connection::open(":memory:").await.unwrap();
        ours.execute("CREATE TABLE t(a, b)").await.unwrap();
        let mut unknown = 0;
        for sql in STATEMENTS {
            let expected = match stock.prepare(sql).map(drop) {
                Err(rusqlite::Error::SqlInputError { msg, .. }) => msg,
                other => panic!("{sql}: SQLite says {other:?}"),
            };
            unknown += usize::from(expected.starts_with("unrecognized token: "));
            let error = ours.query(sql).await.expect_err(sql);
            assert_eq!(error.to_string(), expected, "{sql}");
        }
        assert_eq!(unknown, 34);
    });
}

/// The value of a PRAGMA is one number, name or string. Anything else, a bound
/// parameter too, is refused before it could be taken for 0 or for nothing.
#[test]
fn a_pragma_value_is_one_token_as_in_stock() {
    const SETUP: &str = "CREATE TABLE \"left\"(x); CREATE TABLE \"cast\"(x, y); \
                         CREATE TABLE \"a b\"(x, y, z); CREATE TABLE \"on\"(x)";
    const STATEMENTS: &[&str] = &[
        "PRAGMA cache_size = ?",
        "PRAGMA cache_size(?1)",
        "PRAGMA user_version = :v",
        "PRAGMA table_info(@t)",
        "PRAGMA table_info($t)",
        "PRAGMA user_version = 1+1",
        "PRAGMA user_version = 1 || 2",
        "PRAGMA user_version = (9)",
        "PRAGMA user_version = 3 4",
        "PRAGMA user_version = 1_000",
        "PRAGMA cache_size = 1_000",
        "PRAGMA user_version = - ",
        "PRAGMA user_version =",
        "PRAGMA user_version = --3",
        "PRAGMA user_version = - -3",
        "PRAGMA user_version = ~3",
        "PRAGMA user_version = null",
        "PRAGMA foreign_keys = NOT 1",
        "PRAGMA foreign_keys = CASE 1 WHEN 1 THEN 1 END",
        "PRAGMA table_info(x'41')",
        "PRAGMA table_info(main.left)",
        "PRAGMA table_info(left, 2)",
        "PRAGMA table_info()",
        "PRAGMA table_info(-left)",
        "PRAGMA table_info(abs(5))",
        "PRAGMA table_info(exists)",
        "PRAGMA table_info(select)",
        "PRAGMA table_info(left) x",
        // Values, some of which are no expressions.
        "PRAGMA table_info(left)",
        "PRAGMA table_info(LEFT)",
        "PRAGMA table_info(cast)",
        "PRAGMA table_info(on)",
        "PRAGMA table_info(natural)",
        "PRAGMA table_info('left')",
        "PRAGMA table_info(\"a b\")",
        "PRAGMA table_info([a b])",
        "PRAGMA table_info = `a b`",
        "PRAGMA user_version = 5",
        "PRAGMA user_version",
        "PRAGMA user_version = - 3",
        "PRAGMA user_version",
        "PRAGMA user_version(+ /* a sign */ 4)",
        "PRAGMA user_version",
        "PRAGMA user_version == '6'",
        "PRAGMA user_version",
    ];
    /// The first integer of a row of `user_version`, 0 for the other PRAGMAs.
    fn number(sql: &str, first: Option<i64>) -> i64 {
        first.filter(|_| sql.contains("user_version")).unwrap_or(0)
    }
    let stock = rusqlite::Connection::open_in_memory().unwrap();
    stock.execute_batch(SETUP).unwrap();
    let theirs: Vec<Result<Vec<i64>, String>> = STATEMENTS
        .iter()
        .map(|sql| {
            let read = |stmt: &mut rusqlite::Statement<'_>| {
                stmt.query_map([], |row| Ok(number(sql, row.get(0).ok())))?
                    .collect::<rusqlite::Result<Vec<_>>>()
            };
            match stock.prepare(sql).and_then(|mut stmt| read(&mut stmt)) {
                Ok(rows) => Ok(rows),
                Err(
                    rusqlite::Error::SqlInputError { msg, .. }
                    | rusqlite::Error::SqliteFailure(_, Some(msg)),
                ) => Err(msg),
                Err(error) => panic!("{sql}: {error:?}"),
            }
        })
        .collect();
    assert_eq!(theirs.iter().filter(|told| told.is_err()).count(), 28);
    assert_eq!(theirs.last().unwrap(), &Ok(vec![6]));
    asupersync::test_utils::run_test(|| async {
        let ours = Connection::open(":memory:").await.unwrap();
        for table in SETUP.split("; ") {
            ours.execute(table).await.unwrap();
        }
        for (sql, theirs) in STATEMENTS.iter().zip(&theirs) {
            let mine: Result<Vec<i64>, String> = match ours.query(sql).await {
                Ok(rows) => Ok(rows
                    .iter()
                    .map(|row| {
                        let first = match row.values().first() {
                            Some(fsqlite_types::SqliteValue::Integer(first)) => Some(*first),
                            _ => None,
                        };
                        number(sql, first)
                    })
                    .collect()),
                Err(error) => Err(error.to_string()),
            };
            assert_eq!(&mine, theirs, "{sql}");
        }
    });
}

/// Run `setup` then attempt `sql`; return the error text (DDL path).
async fn ddl_err(setup: &[&str], sql: &str) -> String {
    let c = Connection::open(":memory:").await.unwrap();
    for s in setup {
        let _ = c.execute(s).await;
    }
    c.execute(sql)
        .await
        .expect_err("malformed statement must be rejected")
        .to_string()
}

#[test]
fn parser_trigger_body_restrictions_match_stock() {
    asupersync::test_utils::run_test(|| async {
        // Part B-ext + C: trigger-body DML restrictions. Stock (bundled SQLite
        // 3.53.2) reports most of these as near-X grammar errors, and a few as
        // fixed verbatim messages. bd-parser-syntax-error-format-6w6kp.
        let setup = &["CREATE TABLE t(a, b)", "CREATE INDEX ix ON t(a)"];
        let tr = |body: &str| format!("CREATE TRIGGER tr AFTER INSERT ON t BEGIN {body} END");

        // ── near-X (UnexpectedToken) ──
        assert_eq!(
            ddl_err(setup, &tr("INSERT INTO t DEFAULT VALUES;")).await,
            "near \"DEFAULT\": syntax error",
        );
        assert_eq!(
            ddl_err(setup, &tr("UPDATE t SET a = 1 ORDER BY a;")).await,
            "near \"ORDER\": syntax error",
        );
        assert_eq!(
            ddl_err(setup, &tr("UPDATE t SET a = 1 LIMIT 1;")).await,
            "near \"LIMIT\": syntax error",
        );
        assert_eq!(
            ddl_err(setup, &tr("DELETE FROM t ORDER BY a;")).await,
            "near \"ORDER\": syntax error",
        );
        assert_eq!(
            ddl_err(setup, &tr("CREATE TABLE z(a);")).await,
            "near \"CREATE\": syntax error",
        );
        assert_eq!(ddl_err(setup, &tr("")).await, "near \"END\": syntax error");
        assert_eq!(
            ddl_err(setup, "EXPLAIN EXPLAIN SELECT 1").await,
            "near \"EXPLAIN\": syntax error",
        );
        // UPDATE/DELETE RETURNING have no grammar slot in a trigger → near-X.
        assert_eq!(
            ddl_err(setup, &tr("UPDATE t SET a = 1 RETURNING a;")).await,
            "near \"RETURNING\": syntax error",
        );
        assert_eq!(
            ddl_err(setup, &tr("DELETE FROM t RETURNING a;")).await,
            "near \"RETURNING\": syntax error",
        );

        // ── verbatim (Semantic) ──
        assert_eq!(
            ddl_err(setup, &tr("UPDATE main.t SET a = 1;")).await,
            "qualified table names are not allowed on INSERT, UPDATE, and DELETE \
             statements within triggers",
        );
        assert_eq!(
            ddl_err(setup, &tr("UPDATE t INDEXED BY ix SET a = 1;")).await,
            "the INDEXED BY clause is not allowed on UPDATE or DELETE statements within triggers",
        );
        assert_eq!(
            ddl_err(setup, &tr("UPDATE t NOT INDEXED SET a = 1;")).await,
            "the NOT INDEXED clause is not allowed on UPDATE or DELETE statements within triggers",
        );
        // A trigger-body INSERT parses RETURNING then rejects it verbatim.
        assert_eq!(
            ddl_err(setup, &tr("INSERT INTO t VALUES (1, 2) RETURNING a;")).await,
            "cannot use RETURNING in a trigger",
        );
    });
}

#[test]
fn parser_window_frame_bound_errors_match_stock() {
    asupersync::test_utils::run_test(|| async {
        // bd-parser-errfmt-residuals-3giu1: window-frame-bound rejections must
        // read as stock SQLite (sqlite3 3.51, verified; also 3.53), NOT as the
        // old frank-specific "window frame ... bound must ..." phrasings wrapped
        // in a `SQL error at offset N:` prefix. Stock splits these into two
        // shapes: grammar-level near-X (an UNBOUNDED bound in the wrong role)
        // and the fixed `unsupported frame specification` (a semantically
        // impossible start/end ordering). The frame is validated at parse time,
        // so a minimal aggregate over-clause is enough to reach it.
        let over =
            |frame: &str| format!("SELECT sum(x) OVER (ORDER BY x {frame}) FROM (SELECT 1 AS x)");

        // UNBOUNDED FOLLOWING as a frame START → near "FOLLOWING": syntax error.
        assert_eq!(
            err_of(&over("ROWS UNBOUNDED FOLLOWING")).await,
            "near \"FOLLOWING\": syntax error",
        );
        assert_eq!(
            err_of(&over("ROWS BETWEEN UNBOUNDED FOLLOWING AND UNBOUNDED FOLLOWING")).await,
            "near \"FOLLOWING\": syntax error",
        );
        // UNBOUNDED PRECEDING as a frame END → near "PRECEDING": syntax error.
        assert_eq!(
            err_of(&over("ROWS BETWEEN CURRENT ROW AND UNBOUNDED PRECEDING")).await,
            "near \"PRECEDING\": syntax error",
        );
        // A single-bound frame that starts after CURRENT ROW (e.g. `ROWS 1
        // FOLLOWING`) → unsupported frame specification.
        assert_eq!(
            err_of(&over("ROWS 1 FOLLOWING")).await,
            "unsupported frame specification",
        );
        // An end bound that precedes the start bound → unsupported frame
        // specification.
        assert_eq!(
            err_of(&over("ROWS BETWEEN CURRENT ROW AND 1 PRECEDING")).await,
            "unsupported frame specification",
        );
    });
}

#[test]
fn parser_semantically_empty_input_is_a_noop_like_stock() {
    asupersync::test_utils::run_test(|| async {
        // bd-parser-errfmt-residuals-3giu1: stock's sqlite3_prepare_v2 treats
        // empty / whitespace / comment / bare-`;` input as a no-op (SQLITE_OK
        // with a NULL statement) — the C API and CLI return success with no
        // rows, never a parse error. frank previously raised
        // `SQL error at offset 0: no SQL statement provided`; query()/execute()
        // must now agree with stock (matching execute_batch, which already
        // treated these as no-ops).
        let c = Connection::open(":memory:").await.unwrap();
        for sql in [
            "",
            "   ",
            "\n\t ",
            ";",
            " ; ; ",
            "-- just a comment",
            "/* block */",
        ] {
            let rows = c
                .query(sql)
                .await
                .unwrap_or_else(|e| panic!("empty input {sql:?} must be a no-op, got: {e}"));
            assert!(rows.is_empty(), "empty input {sql:?} must yield no rows");
            assert_eq!(
                c.execute(sql)
                    .await
                    .unwrap_or_else(|e| panic!("execute {sql:?} must be a no-op, got: {e}")),
                0,
                "empty input {sql:?} must affect zero rows",
            );
        }
    });
}
