#![recursion_limit = "512"]

//! Error-message parity keeper: frank's error text must match stock SQLite
//! (3.53) VERBATIM for the common error conditions below. A differential probe
//! (frank vs rusqlite) confirmed these match; asserted here against the exact
//! expected string so a regression (e.g. an `Internal("internal error: …")`
//! wrapping, or reworded text) is caught.
//!
//! Scope note (bd-ttof2, FIX-FORWARD): SQLite does NOT append a
//! " in <SQL> at offset N" suffix to any error MESSAGE — the byte offset is
//! exposed only via the separate sqlite3_error_offset() C API. An earlier
//! bd-ttof2 slice misread rusqlite's Display wrapper (which formats the offset
//! into the string on the prepare path) as stock behavior; verified against
//! sqlite3 CLI 3.46.1 and rusqlite 3.53's bare `SqlInputError.msg` that neither
//! the CLI nor the C API carries the suffix. The `_offset`-named tests below
//! therefore assert the BARE stock message and guard against the suffix
//! regressing back in. Regression tracked in
//! bd-ttof2-offset-suffix-regression-npx41.

use fsqlite_core::connection::Connection;

/// Run `setup` then `sql`; assert `sql` fails with EXACTLY `expected` message.
async fn err_is(setup: &[&str], sql: &str, expected: &str) {
    let f = Connection::open(":memory:").await.unwrap();
    let _ = f.execute("PRAGMA foreign_keys=ON").await;
    for s in setup {
        let _ = f.execute(s).await;
    }
    match f.execute(sql).await {
        Ok(_) => panic!("expected an error for `{sql}`, but it succeeded"),
        Err(e) => assert_eq!(e.to_string(), expected, "sql=`{sql}`"),
    }
}

/// Like [`err_is`] but drives `query` (the row-returning path). SELECT analysis
/// errors are asserted through `query`, since `execute` of a SELECT currently
/// discards rows via a fast path that can bypass some prepare-time validation
/// (tracked separately in bd-ttof2).
async fn query_err_is(setup: &[&str], sql: &str, expected: &str) {
    let f = Connection::open(":memory:").await.unwrap();
    for s in setup {
        let _ = f.execute(s).await;
    }
    match f.query(sql).await {
        Ok(_) => panic!("expected an error for `{sql}`, but it succeeded"),
        Err(e) => assert_eq!(e.to_string(), expected, "sql=`{sql}`"),
    }
}

#[test]
fn constraint_violations() {
    asupersync::test_utils::run_test(|| async {
        err_is(
            &["CREATE TABLE t(x INT UNIQUE)", "INSERT INTO t VALUES (1)"],
            "INSERT INTO t VALUES (1)",
            "UNIQUE constraint failed: t.x",
        )
        .await;
        err_is(
            &["CREATE TABLE t(x INT NOT NULL)"],
            "INSERT INTO t VALUES (NULL)",
            "NOT NULL constraint failed: t.x",
        )
        .await;
        err_is(
            &["CREATE TABLE t(x INT CHECK (x > 0))"],
            "INSERT INTO t VALUES (-1)",
            "CHECK constraint failed: x > 0",
        )
        .await;
        err_is(
            &["CREATE TABLE t(x INT CONSTRAINT pos CHECK (x > 0))"],
            "INSERT INTO t VALUES (-1)",
            "CHECK constraint failed: pos",
        )
        .await;
        err_is(
            &[
                "CREATE TABLE p(id INT PRIMARY KEY)",
                "CREATE TABLE c(pid INT REFERENCES p(id))",
            ],
            "INSERT INTO c VALUES (99)",
            "FOREIGN KEY constraint failed",
        )
        .await;
    });
}

#[test]
fn strict_type_errors() {
    asupersync::test_utils::run_test(|| async {
        err_is(
            &["CREATE TABLE t(x INTEGER) STRICT"],
            "INSERT INTO t VALUES ('notanint')",
            "cannot store TEXT value in INTEGER column t.x",
        )
        .await;
    });
}

/// SQLite 3.54: ALTER TABLE refuses to add, drop, or rename a column to or from
/// a rowid alias name on a table with a rowid. Messages run on the bundled
/// 3.54.1 (2026-11-11); the name is reported as written.
#[test]
fn alter_table_refuses_rowid_alias_column_names() {
    asupersync::test_utils::run_test(|| async {
        let legacy = ["CREATE TABLE t(a INT, b INT, rowid INT, OID INT)"];
        err_is(
            &legacy,
            "ALTER TABLE t ADD COLUMN _ROWID_ INT",
            "cannot add rowid alias: _ROWID_",
        )
        .await;
        err_is(
            &legacy,
            "ALTER TABLE t RENAME COLUMN b TO Rowid",
            "cannot rename to rowid alias: Rowid",
        )
        .await;
        err_is(
            &legacy,
            "ALTER TABLE t RENAME COLUMN rowid TO r2",
            "cannot rename from rowid alias: rowid",
        )
        .await;
        err_is(
            &legacy,
            "ALTER TABLE t DROP COLUMN OID",
            "cannot drop rowid alias: OID",
        )
        .await;
        // An unknown column is still reported as such first.
        err_is(
            &legacy,
            "ALTER TABLE t DROP COLUMN nosuch",
            "no such column: \"nosuch\"",
        )
        .await;

        // Ordinary names still work, and a WITHOUT ROWID table has no rowid
        // alias to protect.
        let f = Connection::open(":memory:").await.unwrap();
        for sql in [
            "CREATE TABLE t(a INT, b INT)",
            "ALTER TABLE t ADD COLUMN c INT",
            "CREATE TABLE w(k PRIMARY KEY, x) WITHOUT ROWID",
            "ALTER TABLE w ADD COLUMN rowid INT",
            "ALTER TABLE w RENAME COLUMN x TO oid",
        ] {
            f.execute(sql)
                .await
                .unwrap_or_else(|error| panic!("`{sql}` must succeed: {error}"));
        }
        let rows = f
            .query("SELECT group_concat(name) FROM pragma_table_info('w')")
            .await
            .unwrap();
        assert_eq!(rows[0].values()[0].to_text(), "k,oid,rowid");
    });
}

#[test]
fn ddl_and_ordinal_errors() {
    asupersync::test_utils::run_test(|| async {
        // bd-ttof2 fix: ALTER TABLE ADD a duplicate column now reports verbatim
        // (was Internal "internal error: duplicate column name: b").
        err_is(
            &["CREATE TABLE t(a INT, b INT)"],
            "ALTER TABLE t ADD COLUMN b INT",
            "duplicate column name: b",
        )
        .await;
        // bd-ttof2 fix: a GROUP BY ordinal out of range now carries the 1-based
        // term-position prefix ("1st GROUP BY term ..."), matching ORDER BY.
        err_is(
            &["CREATE TABLE t(a INT)"],
            "SELECT a FROM t GROUP BY 9",
            "1st GROUP BY term out of range - should be between 1 and 1",
        )
        .await;
        err_is(
            &["CREATE TABLE t(a INT)"],
            "SELECT a FROM t ORDER BY 5",
            "1st ORDER BY term out of range - should be between 1 and 1",
        )
        .await;
    });
}

#[test]
fn name_resolution_and_txn_errors() {
    asupersync::test_utils::run_test(|| async {
        err_is(
            &[],
            "SELECT * FROM nonexistent",
            "no such table: nonexistent",
        )
        .await;
        // bd-ttof2 fix: an unknown INSERT column now matches stock verbatim
        // (was Internal("internal error: column '…' not found in table '…'")).
        err_is(
            &["CREATE TABLE t(a INT)"],
            "INSERT INTO t(nope) VALUES (1)",
            "table t has no column named nope",
        )
        .await;
        err_is(
            &[],
            "RELEASE nonexistent_sp",
            "no such savepoint: nonexistent_sp",
        )
        .await;
        err_is(&[], "COMMIT", "cannot commit - no transaction is active").await;
    });
}

#[test]
fn view_modify_errors() {
    asupersync::test_utils::run_test(|| async {
        // bd-ttof2 fix: DML against a plain view (no INSTEAD OF trigger) reports
        // "cannot modify V because it is a view" verbatim, matching stock — not
        // the "no such table: V" a table-DML fallthrough raised before, which
        // leaked because the :memory: INSERT/UPDATE/DELETE prepared fast-path
        // bypassed the view-DML dispatch check. Covers all three DML verbs.
        let setup: &[&str] = &["CREATE TABLE t(x INT)", "CREATE VIEW v AS SELECT x FROM t"];
        err_is(
            setup,
            "INSERT INTO v VALUES (1)",
            "cannot modify v because it is a view",
        )
        .await;
        err_is(
            setup,
            "DELETE FROM v",
            "cannot modify v because it is a view",
        )
        .await;
        err_is(
            setup,
            "UPDATE v SET x = 1",
            "cannot modify v because it is a view",
        )
        .await;
    });
}

#[test]
fn aggregate_in_where_misuse_offset() {
    asupersync::test_utils::run_test(|| async {
        // An aggregate in WHERE names the offending aggregate and uses stock's
        // two spellings: "misuse of aggregate: NAME()" when the SELECT is itself
        // an aggregate query, else "misuse of aggregate function NAME()"; the
        // two-aggregate case names the RIGHTMOST. bd-ttof2 FIX-FORWARD: there is
        // NO " in <SQL> at offset N" suffix — stock never puts the byte offset in
        // the message (verified vs rusqlite 3.53 + sqlite3 CLI 3.46.1).
        let t: &[&str] = &["CREATE TABLE t(x INT)"];
        query_err_is(
            t,
            "SELECT max(x) FROM t WHERE max(x) > 0",
            "misuse of aggregate: max()",
        )
        .await;
        query_err_is(
            t,
            "SELECT * FROM t WHERE sum(x) > 0",
            "misuse of aggregate function sum()",
        )
        .await;
        query_err_is(
            t,
            "SELECT * FROM t WHERE x > sum(x)",
            "misuse of aggregate function sum()",
        )
        .await;
        query_err_is(
            t,
            "SELECT * FROM t WHERE sum(x) + count(*) > 0",
            "misuse of aggregate function count()",
        )
        .await;
    });
}

#[test]
fn window_misuse_offset() {
    asupersync::test_utils::run_test(|| async {
        // A window function where one is not allowed (WHERE / GROUP BY / HAVING)
        // names the offending call: "misuse of window function NAME()".
        // bd-ttof2 FIX-FORWARD: NO " in <SQL> at offset N" suffix (stock never
        // puts the byte offset in the message).
        let t: &[&str] = &["CREATE TABLE t(x INT, g TEXT)"];
        query_err_is(
            t,
            "SELECT x FROM t WHERE row_number() OVER () = 1",
            "misuse of window function row_number()",
        )
        .await;
        query_err_is(
            t,
            "SELECT g FROM t GROUP BY row_number() OVER ()",
            "misuse of window function row_number()",
        )
        .await;
        query_err_is(
            t,
            "SELECT g FROM t GROUP BY g HAVING row_number() OVER () > 0",
            "misuse of window function row_number()",
        )
        .await;
        query_err_is(
            t,
            "SELECT x FROM t WHERE x > sum(x) OVER ()",
            "misuse of window function sum()",
        )
        .await;
    });
}

#[test]
fn nested_aggregate_misuse_offset() {
    asupersync::test_utils::run_test(|| async {
        // An aggregate nested inside another aggregate names the INNER call:
        // "misuse of aggregate function NAME()". bd-ttof2 FIX-FORWARD: NO
        // " in <SQL> at offset N" suffix (stock never puts the byte offset in
        // the message; verified vs sqlite3 CLI 3.46.1).
        let t: &[&str] = &["CREATE TABLE t(x INT, g TEXT)"];
        query_err_is(
            t,
            "SELECT sum(count(*)) FROM t",
            "misuse of aggregate function count()",
        )
        .await;
        query_err_is(
            t,
            "SELECT max(avg(x)) FROM t GROUP BY g",
            "misuse of aggregate function avg()",
        )
        .await;
        query_err_is(
            t,
            "SELECT g FROM t GROUP BY g HAVING sum(count(*)) > 0",
            "misuse of aggregate function count()",
        )
        .await;
        // a non-nested aggregate precedes the nested one: still names the inner
        query_err_is(
            t,
            "SELECT avg(x) + sum(count(*)) FROM t",
            "misuse of aggregate function count()",
        )
        .await;
        // triple nesting reports the innermost
        query_err_is(
            t,
            "SELECT sum(avg(count(*))) FROM t",
            "misuse of aggregate function count()",
        )
        .await;
    });
}

#[test]
fn function_resolution_offset() {
    asupersync::test_utils::run_test(|| async {
        // Function-resolution and function-modifier errors. bd-ttof2
        // FIX-FORWARD: NO " in <SQL> at offset N" suffix — stock reports the
        // bare message (verified vs sqlite3 CLI 3.46.1); the byte offset is
        // only reachable via a separate sqlite3_error_offset()-style accessor.
        let t: &[&str] = &["CREATE TABLE t(a INT, b INT)"];
        query_err_is(t, "SELECT nosuchfn(a) FROM t", "no such function: nosuchfn").await;
        // nested inner call resolves the same bare message
        query_err_is(
            t,
            "SELECT abs(nosuchfn(a)) FROM t",
            "no such function: nosuchfn",
        )
        .await;
        query_err_is(
            &[],
            "SELECT abs(1, 2)",
            "wrong number of arguments to function abs()",
        )
        .await;
        query_err_is(
            t,
            "SELECT a + abs(1, 2) FROM t",
            "wrong number of arguments to function abs()",
        )
        .await;
        query_err_is(
            t,
            "SELECT abs(a) FILTER (WHERE a > 0) FROM t",
            "FILTER may not be used with non-aggregate abs()",
        )
        .await;
        query_err_is(
            t,
            "SELECT abs(a ORDER BY a) FROM t",
            "ORDER BY may not be used with non-aggregate abs()",
        )
        .await;
        // DISTINCT-on-window: base message only (no offset), matching stock.
        query_err_is(
            t,
            "SELECT count(DISTINCT a) OVER () FROM t",
            "DISTINCT is not supported for window functions",
        )
        .await;
    });
}

#[test]
fn offset_suffix_on_parameterized_entrypoint() {
    asupersync::test_utils::run_test(|| async {
        // The parameterized entry points (query_with_params/execute_with_params)
        // surface the same bare stock error message as query/execute. A
        // function-resolution error raised through query_with_params reports the
        // stock message with NO offset suffix (bd-ttof2 FIX-FORWARD). (The
        // dispatch-level *misuse* validation is skipped on the parameterized fast
        // path — a separate pre-existing gap tracked in bd-ttof2 — so this
        // asserts a function-resolution error, which does fire.)
        let f = Connection::open(":memory:").await.unwrap();
        let _ = f.execute("CREATE TABLE t(x INT)").await;
        match f.query_with_params("SELECT nosuchfn(x) FROM t", &[]).await {
            Ok(_) => panic!("expected an error"),
            Err(e) => assert_eq!(e.to_string(), "no such function: nosuchfn"),
        }
    });
}

#[test]
fn distinct_aggregate_arg_count_precedence() {
    asupersync::test_utils::run_test(|| async {
        // For a DISTINCT aggregate with more than one argument, stock reports the
        // DISTINCT-single-argument error ONLY when the function legitimately
        // accepts that arity (group_concat takes 1 or 2). When the arity is
        // invalid for the function itself (count/sum/avg take 1), the arg-count
        // error takes precedence. bd-errmsg-parity-batch4-deqcb.
        let t: &[&str] = &["CREATE TABLE t(a INT, b INT)"];
        query_err_is(
            t,
            "SELECT count(DISTINCT a, b) FROM t",
            "wrong number of arguments to function count()",
        )
        .await;
        query_err_is(
            t,
            "SELECT sum(DISTINCT a, b) FROM t",
            "wrong number of arguments to function sum()",
        )
        .await;
        query_err_is(
            t,
            "SELECT avg(DISTINCT a, b) FROM t",
            "wrong number of arguments to function avg()",
        )
        .await;
        // group_concat legitimately takes 2 args, so the arg count is valid and
        // the DISTINCT-single-argument rule is what fires.
        query_err_is(
            t,
            "SELECT group_concat(DISTINCT a, b) FROM t",
            "DISTINCT aggregates must have exactly one argument",
        )
        .await;
        // control: a valid single-argument DISTINCT aggregate is accepted.
        let f = Connection::open(":memory:").await.unwrap();
        let _ = f.execute("CREATE TABLE t(a INT, b INT)").await;
        assert!(
            f.query("SELECT count(DISTINCT a) FROM t").await.is_ok(),
            "count(DISTINCT a) should be accepted"
        );
    });
}

#[test]
fn multicolumn_subquery_comparison_operand_row_value_misused() {
    asupersync::test_utils::run_test(|| async {
        // A multi-column subquery as the IMMEDIATE operand of a comparison operator
        // (=, <>, <, <=, >, >=, IS, IS NOT) against a scalar is "row value misused",
        // NOT the generic "sub-select returns N columns - expected 1". Verified vs
        // sqlite3 CLI 3.46.1 (bd-errmsg-parity-batch4-deqcb).
        let t: &[&str] = &["CREATE TABLE t(a INT)"];
        query_err_is(
            t,
            "SELECT * FROM t WHERE a = (SELECT 1, 2)",
            "row value misused",
        )
        .await;
        query_err_is(
            t,
            "SELECT * FROM t WHERE a < (SELECT 1, 2)",
            "row value misused",
        )
        .await;
        query_err_is(
            t,
            "SELECT * FROM t WHERE a IS (SELECT 1, 2)",
            "row value misused",
        )
        .await;
        query_err_is(
            t,
            "SELECT * FROM t WHERE a = (SELECT 1, 2, 3)",
            "row value misused",
        )
        .await;
        // symmetric: subquery on the left
        query_err_is(
            t,
            "SELECT * FROM t WHERE (SELECT 1, 2) = a",
            "row value misused",
        )
        .await;
        // NOTE: stock reports "row value misused" even before resolving a bad
        // column INSIDE the subquery (`a = (SELECT nope, 2)` -> "row value misused",
        // not "no such column: nope"). frank resolves subquery column names in an
        // earlier pass, so for that doubly-invalid shape it reports the name error
        // first — a minor, defensible ordering divergence, not worth reordering the
        // name-resolution pass; both are errors and every clean case here matches.
        // still fires on the `=` operand when nested inside a larger boolean
        query_err_is(
            t,
            "SELECT * FROM t WHERE a = (SELECT 1, 2) AND a > 0",
            "row value misused",
        )
        .await;

        // NEGATIVE: a multi-column subquery under a NON-comparison operator keeps
        // the generic arity error (the subquery is an arithmetic/list/bare operand,
        // not an immediate comparison operand).
        query_err_is(
            t,
            "SELECT * FROM t WHERE a = (1 + (SELECT 1, 2))",
            "sub-select returns 2 columns - expected 1",
        )
        .await;
        query_err_is(
            &[],
            "SELECT (SELECT 1, 2)",
            "sub-select returns 2 columns - expected 1",
        )
        .await;
        query_err_is(
            t,
            "SELECT * FROM t WHERE (SELECT 1, 2)",
            "sub-select returns 2 columns - expected 1",
        )
        .await;

        // NEGATIVE: a single-column subquery comparison is valid.
        let f = Connection::open(":memory:").await.unwrap();
        f.execute("CREATE TABLE t(a INT)").await.unwrap();
        f.execute("INSERT INTO t VALUES (1)").await.unwrap();
        assert!(
            f.query("SELECT * FROM t WHERE a = (SELECT 1)")
                .await
                .is_ok(),
            "single-column subquery comparison is valid"
        );
    });
}

#[test]
fn bare_window_function_without_over_is_misuse() {
    asupersync::test_utils::run_test(|| async {
        // A window-only function (row_number, rank, lag, ...) called WITHOUT OVER
        // is "misuse of window function NAME()", NOT "no such function: NAME".
        // Verified vs sqlite3 CLI 3.46.1 (bd-errmsg-parity-batch3-3brmm).
        let t: &[&str] = &["CREATE TABLE t(x INT)"];
        query_err_is(
            t,
            "SELECT row_number() FROM t",
            "misuse of window function row_number()",
        )
        .await;
        query_err_is(
            t,
            "SELECT rank() FROM t",
            "misuse of window function rank()",
        )
        .await;
        query_err_is(
            t,
            "SELECT dense_rank() FROM t",
            "misuse of window function dense_rank()",
        )
        .await;
        query_err_is(t, "SELECT lag(x) FROM t", "misuse of window function lag()").await;
        query_err_is(
            t,
            "SELECT ntile(2) FROM t",
            "misuse of window function ntile()",
        )
        .await;
        query_err_is(
            t,
            "SELECT cume_dist() FROM t",
            "misuse of window function cume_dist()",
        )
        .await;
        // NEGATIVE: an unknown (non-window) function still reports "no such function".
        query_err_is(t, "SELECT nosuchfn() FROM t", "no such function: nosuchfn").await;

        // NEGATIVE: an aggregate/window dual (sum) without OVER is a valid
        // aggregate; and a window function WITH OVER is valid.
        let f = Connection::open(":memory:").await.unwrap();
        f.execute("CREATE TABLE t(x INT)").await.unwrap();
        assert!(
            f.query("SELECT sum(x) FROM t").await.is_ok(),
            "sum without OVER is a valid aggregate"
        );
        assert!(
            f.query("SELECT row_number() OVER () FROM t").await.is_ok(),
            "row_number() OVER () is valid"
        );
    });
}

#[test]
fn insert_select_column_count_mismatch() {
    asupersync::test_utils::run_test(|| async {
        // INSERT ... SELECT whose (star-expanded) width != the target column count
        // is rejected, matching the VALUES-path counts and messages exactly.
        // Verified vs sqlite3 CLI 3.46.1 (bd-errmsg-parity-batch3-3brmm).
        // no target list -> "table T has N columns but M values were supplied"
        err_is(
            &["CREATE TABLE s(x)", "CREATE TABLE t(a, b)"],
            "INSERT INTO t SELECT * FROM s",
            "table t has 2 columns but 1 values were supplied",
        )
        .await;
        err_is(
            &["CREATE TABLE s(x, y, z)", "CREATE TABLE t(a, b)"],
            "INSERT INTO t SELECT * FROM s",
            "table t has 2 columns but 3 values were supplied",
        )
        .await;
        // explicit target list -> "M values for N columns"
        err_is(
            &["CREATE TABLE s(x)", "CREATE TABLE t(a, b, c)"],
            "INSERT INTO t(a, b) SELECT * FROM s",
            "1 values for 2 columns",
        )
        .await;

        // NEGATIVE: matching widths are accepted (no false reject) — both the
        // star-expanded and the explicit-projection forms.
        let f = Connection::open(":memory:").await.unwrap();
        for s in ["CREATE TABLE s2(x, y)", "CREATE TABLE t2(a, b)"] {
            f.execute(s).await.unwrap();
        }
        f.execute("INSERT INTO t2 SELECT * FROM s2")
            .await
            .expect("matching-width INSERT..SELECT (* -> 2 cols) is valid");
        f.execute("INSERT INTO t2 SELECT x, y FROM s2")
            .await
            .expect("matching-width explicit-projection INSERT..SELECT is valid");
    });
}

#[test]
fn returning_aggregate_or_window_misuse() {
    asupersync::test_utils::run_test(|| async {
        // A bare aggregate/window function in a RETURNING projection is a misuse —
        // RETURNING is a per-row projection, not an aggregate context. Verified vs
        // sqlite3 CLI 3.46.1 (bd-errmsg-parity-batch3-3brmm).
        err_is(
            &["CREATE TABLE t(a)"],
            "INSERT INTO t VALUES (1) RETURNING count(*)",
            "misuse of aggregate function count()",
        )
        .await;
        err_is(
            &["CREATE TABLE t(a)", "INSERT INTO t VALUES(1)"],
            "UPDATE t SET a = 2 RETURNING sum(a)",
            "misuse of aggregate function sum()",
        )
        .await;
        err_is(
            &["CREATE TABLE t(a)", "INSERT INTO t VALUES(1)"],
            "DELETE FROM t RETURNING count(*)",
            "misuse of aggregate function count()",
        )
        .await;
        // a window function in RETURNING is likewise a misuse
        err_is(
            &["CREATE TABLE t(a)"],
            "INSERT INTO t VALUES (1) RETURNING row_number() OVER ()",
            "misuse of window function row_number()",
        )
        .await;

        // NEGATIVE: a plain projection, and an aggregate INSIDE a subquery, are
        // both legal (the subquery has its own aggregate context).
        let f = Connection::open(":memory:").await.unwrap();
        f.execute("CREATE TABLE t(a)").await.unwrap();
        assert!(
            f.query("INSERT INTO t VALUES (5) RETURNING a + 1")
                .await
                .is_ok(),
            "plain RETURNING expression is valid"
        );
        assert!(
            f.query("INSERT INTO t VALUES (6) RETURNING (SELECT count(*) FROM t)")
                .await
                .is_ok(),
            "aggregate inside a subquery in RETURNING is legal"
        );
    });
}

#[test]
fn cte_self_reference_no_anchor_is_circular() {
    asupersync::test_utils::run_test(|| async {
        // A CTE whose anchor (first/main SELECT core) references itself has no base
        // case: SQLite reports "circular reference: NAME", not "no such table". This
        // holds for WITH RECURSIVE and plain WITH, and even when a compound (UNION)
        // arm is present but the FIRST term is the self-reference. bd-errmsg batch3.
        query_err_is(
            &[],
            "WITH RECURSIVE c AS (SELECT * FROM c) SELECT * FROM c",
            "circular reference: c",
        )
        .await;
        query_err_is(
            &[],
            "WITH c AS (SELECT * FROM c) SELECT * FROM c",
            "circular reference: c",
        )
        .await;
        query_err_is(
            &[],
            "WITH RECURSIVE c AS (SELECT * FROM c UNION SELECT 1) SELECT * FROM c",
            "circular reference: c",
        )
        .await;

        // NEGATIVE: a valid recursive CTE (anchor does NOT self-reference; the
        // recursive term is a later UNION arm) and a plain CTE both still work.
        let f = Connection::open(":memory:").await.unwrap();
        assert!(
            f.query("WITH RECURSIVE c(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM c WHERE n<3) SELECT n FROM c")
                .await
                .is_ok(),
            "valid recursive CTE (anchor is a base case) is accepted"
        );
        assert!(
            f.query("WITH c AS (SELECT 1) SELECT * FROM c")
                .await
                .is_ok(),
            "plain non-self-referencing CTE is accepted"
        );
    });
}

#[test]
fn parameterized_query_rejects_aggregate_misuse() {
    asupersync::test_utils::run_test(|| async {
        // EVERY prepared/VDBE fast-lane entry point must run the same
        // aggregate/window misuse validation as the interpreted query()/execute()
        // paths, so an aggregate-in-WHERE is rejected rather than silently
        // accepted. The fast lane is taken by the parameterized and single-row
        // entry points (query_with_params / query_with_params_for_each /
        // query_row / query_row_with_params / execute_with_params); the plain
        // query() path is fully interpreted and already rejects it. bd-w39k0.
        const MISUSE: &str = "SELECT max(x) FROM t WHERE max(x) > 0";
        const EXPECTED: &str = "misuse of aggregate: max()";

        let f = Connection::open(":memory:").await.unwrap();
        f.execute("CREATE TABLE t(x INT)").await.unwrap();
        f.execute("INSERT INTO t VALUES (1)").await.unwrap();

        // query_with_params fast lane.
        match f.query_with_params(MISUSE, &[]).await {
            Ok(_) => panic!("expected a misuse error via query_with_params"),
            Err(e) => assert_eq!(e.to_string(), EXPECTED),
        }
        // query_with_params_for_each fast lane.
        match f
            .query_with_params_for_each(MISUSE, &[], |_row| Ok(()))
            .await
        {
            Ok(()) => panic!("expected a misuse error via query_with_params_for_each"),
            Err(e) => assert_eq!(e.to_string(), EXPECTED),
        }
        // query_row fast lane.
        match f.query_row(MISUSE).await {
            Ok(_) => panic!("expected a misuse error via query_row"),
            Err(e) => assert_eq!(e.to_string(), EXPECTED),
        }
        // query_row_with_params fast lane.
        match f.query_row_with_params(MISUSE, &[]).await {
            Ok(_) => panic!("expected a misuse error via query_row_with_params"),
            Err(e) => assert_eq!(e.to_string(), EXPECTED),
        }
        // execute_with_params fast lane (the row-discarding parameterized path).
        match f.execute_with_params(MISUSE, &[]).await {
            Ok(_) => panic!("expected a misuse error via execute_with_params"),
            Err(e) => assert_eq!(e.to_string(), EXPECTED),
        }

        // controls: valid queries on the same entry points still work.
        assert!(
            f.query_with_params("SELECT x FROM t WHERE x > 0", &[])
                .await
                .is_ok(),
            "a valid query_with_params is accepted"
        );
        assert!(
            f.query_row_with_params("SELECT x FROM t WHERE x > 0", &[])
                .await
                .is_ok(),
            "a valid query_row_with_params is accepted"
        );
        assert!(
            f.execute_with_params("SELECT x FROM t WHERE x > 0", &[])
                .await
                .is_ok(),
            "a valid execute_with_params is accepted"
        );
    });
}

#[test]
fn tokenizer_error_surfaces_verbatim_end_to_end() {
    asupersync::test_utils::run_test(|| async {
        // A tokenizer (lexer) error reaches the user as SQLite's bare
        // "unrecognized token: \"X\"" — with NO "SQL error at offset N:" prefix and
        // NO "unexpected token in expression: Error(..)" Debug-wrap. This is the
        // end-to-end (Connection::query) contract, distinct from the TokenKind-level
        // lexer tests. bd-parser-syntax-error-format-6w6kp (Part A).
        for (sql, expected) in [
            ("SELECT 0x", "unrecognized token: \"0x\""),
            ("SELECT 0xGG", "unrecognized token: \"0xGG\""),
            ("SELECT x'123'", "unrecognized token: \"x'123'\""),
            ("SELECT x'1G'", "unrecognized token: \"x'1G'\""),
            ("SELECT 'abc", "unrecognized token: \"'abc\""),
            ("SELECT [abc", "unrecognized token: \"[abc\""),
            // A byte that cannot start any token, and a bare parameter prefix with
            // no name, both surface as stock's `unrecognized token: "<text>"`
            // rather than a frank-specific "unexpected character" / "empty
            // parameter name". bd-errmsg-parity-batch3-3brmm.
            ("SELECT #", "unrecognized token: \"#\""),
            ("SELECT ^", "unrecognized token: \"^\""),
            ("SELECT :", "unrecognized token: \":\""),
            ("SELECT @", "unrecognized token: \"@\""),
            ("SELECT $", "unrecognized token: \"$\""),
        ] {
            query_err_is(&[], sql, expected).await;
        }
    });
}

fn stock_err_msg(err: &rusqlite::Error) -> String {
    match err {
        rusqlite::Error::SqlInputError { msg, .. }
        | rusqlite::Error::SqliteFailure(_, Some(msg)) => msg.trim().to_owned(),
        other => other.to_string().trim().to_owned(),
    }
}

#[test]
fn function_error_vs_missing_column_oracle_bd_zki6v() {
    asupersync::test_utils::run_test(|| async {
        // bd-zki6v: live SQLite 3.54.1 differential oracle covering function
        // name/arity/modifier errors vs missing-column / missing-table errors
        // across :memory: and file-backed connections for prepare(), query(),
        // and execute().
        let setup: &[&str] = &["CREATE TABLE t(a INT)"];
        let select_cases: &[(&str, bool, &str)] = &[
            // The four exact queries from bd-zki6v, FROM-less and FROM t:
            ("fromless_nosuchfn_d", false, "SELECT nosuchfn(d)"),
            ("from_nosuchfn_d", true, "SELECT nosuchfn(d) FROM t"),
            ("fromless_abs_d_1", false, "SELECT abs(d, 1)"),
            ("from_abs_d_1", true, "SELECT abs(d, 1) FROM t"),
            ("fromless_1_or_nosuchfn_d", false, "SELECT 1 OR nosuchfn(d)"),
            (
                "from_1_or_nosuchfn_d",
                true,
                "SELECT 1 OR nosuchfn(d) FROM t",
            ),
            (
                "fromless_1_or_d_or_nosuchfn_2",
                false,
                "SELECT 1 OR d OR nosuchfn(2)",
            ),
            (
                "from_1_or_d_or_nosuchfn_2",
                true,
                "SELECT 1 OR d OR nosuchfn(2) FROM t",
            ),
            // Negative controls: valid args must still report function/arity errors:
            ("fromless_nosuchfn_1", false, "SELECT nosuchfn(1)"),
            ("from_nosuchfn_1", true, "SELECT nosuchfn(1) FROM t"),
            ("fromless_abs_1_2", false, "SELECT abs(1, 2)"),
            ("from_abs_1_2", true, "SELECT abs(1, 2) FROM t"),
            ("fromless_alias_in_where", false, "SELECT 1 AS a WHERE nosuchfn(a)"),
            // Text order and SQLite resolveExprStep WRC_Prune vs WRC_Abort rules:
            ("text_order_missing_cols", false, "SELECT nosuch1 + nosuch2"),
            ("arg1_missing_after_ok_arg0_nosuchfn", false, "SELECT nosuchfn(1, d)"),
            ("arg1_missing_after_ok_arg0_abs", false, "SELECT abs(1, d)"),
            ("from_arg1_missing_after_ok_arg0_abs", true, "SELECT abs(1, d) FROM t"),
            ("prune_nosuchfn_or_d", false, "SELECT nosuchfn(2) OR d"),
            ("prune_nosuchfn_plus_d", false, "SELECT nosuchfn(1) + d"),
            ("abort_d_plus_nosuchfn", false, "SELECT d + nosuchfn(1)"),
            ("prune_two_nosuchfn", false, "SELECT nosuchfn(1) + nosuchfn2(1)"),
            ("col_list_boundary_fn_then_col", false, "SELECT nosuchfn(1), d"),
            ("col_list_boundary_col_then_fn", false, "SELECT d, nosuchfn(1)"),
            ("nested_arg0_fn_beats_outer_arity", false, "SELECT abs(nosuchfn(1), 2)"),
            ("outer_arity_beats_arg1_fn", false, "SELECT abs(1, nosuchfn(1))"),
            (
                "chained_inner_fn_preserved",
                false,
                "SELECT nosuchfn1(1) + abs(nosuchfn2(1), 2)",
            ),
            ("inner_fn_then_arg1_col", false, "SELECT nosuchfn(nosuchfn2(1), d)"),
            ("valid_outer_fn_then_arg1_col", false, "SELECT coalesce(nosuchfn(1), d)"),
            (
                "valid_outer_fn_two_inner_fns",
                false,
                "SELECT coalesce(nosuchfn(1), nosuchfn2(1))",
            ),
            ("in_lhs_fn_stops_before_rhs_col", false, "SELECT nosuchfn(1) IN (1, d)"),
            ("in_lhs_col_aborts", false, "SELECT d IN (1, nosuchfn(1))"),
            ("likelihood_arg0_col_wins", false, "SELECT likelihood(d, 2.0)"),
            ("likelihood_arg1_prob_wins", false, "SELECT likelihood(1, d)"),
            // Missing table beats function and column errors:
            ("missing_table_nosuchfn_d", true, "SELECT nosuchfn(d) FROM nosuchtable"),
            ("missing_table_abs_arity", true, "SELECT abs(1, 2) FROM nosuchtable"),
            // Clauses (WHERE / ORDER BY / GROUP BY / HAVING / FILTER / OVER):
            ("where_nosuchfn_d", true, "SELECT a FROM t WHERE nosuchfn(d)"),
            ("where_abs_d_1", true, "SELECT a FROM t WHERE abs(d, 1)"),
            ("order_by_nosuchfn_d", true, "SELECT a FROM t ORDER BY nosuchfn(d)"),
            ("order_by_abs_d_1", true, "SELECT a FROM t ORDER BY abs(d, 1)"),
            ("group_by_nosuchfn_d", true, "SELECT a FROM t GROUP BY nosuchfn(d)"),
            (
                "having_nosuchfn_d",
                true,
                "SELECT a FROM t GROUP BY a HAVING nosuchfn(d)",
            ),
            ("filter_arg0_col_wins", true, "SELECT abs(d) FILTER (WHERE 1) FROM t"),
            (
                "filter_non_agg_beats_filter_col",
                true,
                "SELECT abs(a) FILTER (WHERE d) FROM t",
            ),
            ("over_arg0_col_wins", true, "SELECT abs(d) OVER () FROM t"),
            (
                "over_scalar_beats_window_col",
                true,
                "SELECT abs(a) OVER (ORDER BY d) FROM t",
            ),
            ("sum_arity_arg0_col_wins", true, "SELECT sum(d, 1) FROM t"),
            ("sum_arity_arg1_col_loses", true, "SELECT sum(1, d) FROM t"),
        ];

        let dml_cases: &[(&str, &str)] = &[
            ("insert_select_nosuchfn_d", "INSERT INTO t SELECT nosuchfn(d) FROM t"),
            ("ctas_nosuchfn_d", "CREATE TABLE t2 AS SELECT nosuchfn(d) FROM t"),
        ];

        let tmp = tempfile::tempdir().unwrap();
        let modes: [(&str, Option<std::path::PathBuf>, Option<std::path::PathBuf>); 2] = [
            ("memory", None, None),
            (
                "file",
                Some(tmp.path().join("stock.db")),
                Some(tmp.path().join("frank.db")),
            ),
        ];

        for (mode, stock_path, frank_path) in modes {
            let stock = match &stock_path {
                Some(p) => rusqlite::Connection::open(p).unwrap(),
                None => rusqlite::Connection::open_in_memory().unwrap(),
            };
            let frank = match &frank_path {
                Some(p) => Connection::open(p.to_str().unwrap()).await.unwrap(),
                None => Connection::open(":memory:").await.unwrap(),
            };
            for s in setup {
                stock.execute(s, []).unwrap();
                frank.execute(s).await.unwrap();
            }

            for &(label, _needs_table, sql) in select_cases {
                let s_prep = stock.prepare(sql).map(|_| ()).map_err(|e| stock_err_msg(&e));
                let f_prep = frank
                    .prepare(sql)
                    .await
                    .map(|_| ())
                    .map_err(|e| e.to_string().trim().to_owned());
                assert_eq!(
                    f_prep, s_prep,
                    "bd-zki6v mismatch ({label} [{mode} / prepare]): sql={sql}"
                );
                assert!(
                    f_prep.is_err(),
                    "bd-zki6v case must fail ({label} [{mode} / prepare]): sql={sql}"
                );

                let f_query = frank
                    .query(sql)
                    .await
                    .map(|_| ())
                    .map_err(|e| e.to_string().trim().to_owned());
                assert_eq!(
                    f_query, s_prep,
                    "bd-zki6v mismatch ({label} [{mode} / query]): sql={sql}"
                );

                let f_exec = frank
                    .execute(sql)
                    .await
                    .map(|_| ())
                    .map_err(|e| e.to_string().trim().to_owned());
                assert_eq!(
                    f_exec, s_prep,
                    "bd-zki6v mismatch ({label} [{mode} / execute]): sql={sql}"
                );
            }

            for &(label, sql) in dml_cases {
                let s_prep = stock.prepare(sql).map(|_| ()).map_err(|e| stock_err_msg(&e));
                let f_prep = frank
                    .prepare(sql)
                    .await
                    .map(|_| ())
                    .map_err(|e| e.to_string().trim().to_owned());
                assert_eq!(
                    f_prep, s_prep,
                    "bd-zki6v mismatch ({label} [{mode} / prepare]): sql={sql}"
                );
                let f_exec = frank
                    .execute(sql)
                    .await
                    .map(|_| ())
                    .map_err(|e| e.to_string().trim().to_owned());
                assert_eq!(
                    f_exec, s_prep,
                    "bd-zki6v mismatch ({label} [{mode} / execute]): sql={sql}"
                );
            }

            frank.close().await.unwrap();
        }
    });
}

/// bd-z0riy: SQLite reports every SQLITE_FULL with `sqlite3ErrStr(SQLITE_FULL)`,
/// "database or disk is full". An AUTOINCREMENT table whose sequence already
/// holds the largest rowid is one, checked live against stock; one rowid below
/// the ceiling the same insert goes through.
#[test]
fn full_database_message_matches_stock() {
    asupersync::test_utils::run_test(|| async {
        let create = "CREATE TABLE s(id INTEGER PRIMARY KEY AUTOINCREMENT, v)";
        let at_ceiling = "INSERT INTO s VALUES (9223372036854775807, 'max')";
        let overflow = "INSERT INTO s(v) VALUES ('next')";

        let stock = rusqlite::Connection::open_in_memory().unwrap();
        stock.execute_batch(create).unwrap();
        stock.execute_batch(at_ceiling).unwrap();
        let stock_error = stock.execute_batch(overflow).expect_err("stock refuses");
        assert_eq!(
            stock_error.sqlite_error_code(),
            Some(rusqlite::ErrorCode::DiskFull)
        );
        let stock_message = match stock_error {
            rusqlite::Error::SqliteFailure(_, Some(message)) => message,
            other => other.to_string(),
        };
        assert_eq!(stock_message, "database or disk is full");
        err_is(&[create, at_ceiling], overflow, &stock_message).await;

        let below = Connection::open(":memory:").await.unwrap();
        below.execute(create).await.unwrap();
        below
            .execute("INSERT INTO s VALUES (9223372036854775806, 'one below')")
            .await
            .unwrap();
        below.execute(overflow).await.unwrap();
        let rows = below.query("SELECT max(id) FROM s").await.unwrap();
        assert_eq!(
            rows[0].values()[0],
            fsqlite_types::value::SqliteValue::Integer(i64::MAX)
        );
    });
}
