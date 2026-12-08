//! bd-ink35 — CREATE VIEW stores the bodies stock stores.
//!
//! SQLite's `sqlite3CreateView` checks only parameters, the view's name and
//! references to other databases; its parser adds a few shape checks (VALUES
//! rows of one width, no DISTINCT or ORDER BY on a window call, the WINDOW
//! clause's own chain, an IN list's row widths). Everything else in the body
//! (the functions it calls, their arity and modifiers, the windows its OVER
//! clauses name, row values and subquery widths) is resolved when the view is
//! used, so stock stores such a view and the first statement that reads it
//! reports the error. Each case runs against rusqlite (bundled 3.54.1), in
//! memory and in files that both engines then reopen.

use fsqlite_core::connection::Connection;
use fsqlite_types::value::SqliteValue;

type Outcome = Result<Vec<Vec<String>>, String>;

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

/// Rows of a SELECT, or an empty result for any other statement.
async fn frank_outcome(conn: &Connection, sql: &str) -> Outcome {
    if !sql.starts_with("SELECT") {
        return conn
            .execute(sql)
            .await
            .map(|_| Vec::new())
            .map_err(|e| e.to_string());
    }
    let rows = conn.query(sql).await.map_err(|e| e.to_string())?;
    Ok(rows
        .iter()
        .map(|row| row.values().iter().map(render_frank).collect())
        .collect())
}

fn stock_error_message(error: rusqlite::Error) -> String {
    match error {
        // rusqlite's Display appends "in <sql> at offset N" to a message
        // stock reports with an error offset.
        rusqlite::Error::SqliteFailure(_, Some(msg))
        | rusqlite::Error::SqlInputError { msg, .. } => msg,
        other => other.to_string(),
    }
}

fn stock_outcome(conn: &rusqlite::Connection, sql: &str) -> Outcome {
    if !sql.starts_with("SELECT") {
        return conn
            .execute_batch(sql)
            .map(|()| Vec::new())
            .map_err(stock_error_message);
    }
    let mut stmt = conn.prepare(sql).map_err(stock_error_message)?;
    let n = stmt.column_count();
    let rows = stmt
        .query_map([], |row| {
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
        .map_err(stock_error_message)?;
    rows.collect::<Result<Vec<_>, _>>()
        .map_err(stock_error_message)
}

fn report(mismatches: &[String]) {
    assert!(
        mismatches.is_empty(),
        "{} mismatch(es)\n{}",
        mismatches.len(),
        mismatches.join("\n")
    );
}

const SETUP: [&str; 3] = [
    "CREATE TABLE t(a, b)",
    "INSERT INTO t VALUES (1, 2), (3, 4)",
    "CREATE TEMP TABLE tt(z)",
];

/// Bodies stock stores and refuses to read.
const DEFERRED: [(&str, &str); 21] = [
    ("v_arity", "SELECT abs(a, b) FROM t"),
    ("v_nofn", "SELECT nosuchfn(a) FROM t"),
    ("v_max0", "SELECT max() FROM t"),
    ("v_rownum", "SELECT row_number(a) OVER () FROM t"),
    ("v_abswin", "SELECT abs(a) OVER () FROM t"),
    ("v_filter", "SELECT abs(a) FILTER (WHERE a > 0) FROM t"),
    (
        "v_winfilter",
        "SELECT row_number() FILTER (WHERE a) OVER () FROM t",
    ),
    ("v_ordnonagg", "SELECT abs(a ORDER BY b) FROM t"),
    ("v_likely", "SELECT likelihood(a, 2.0) FROM t"),
    ("v_distinct2", "SELECT count(DISTINCT a, b) FROM t"),
    ("v_rowvalue", "SELECT a = (SELECT 1, 2) FROM t"),
    ("v_subwidth", "SELECT (SELECT 1, 2) + 1 FROM t"),
    (
        "v_inwidth",
        "SELECT a FROM t WHERE a IN (SELECT a, b FROM t)",
    ),
    ("v_nowin", "SELECT sum(a) OVER nosuchwin FROM t"),
    ("v_nobase", "SELECT sum(a) OVER (nosuch ORDER BY a) FROM t"),
    (
        "v_override",
        "SELECT sum(a) OVER (w ORDER BY a) FROM t WINDOW w AS (ORDER BY b)",
    ),
    ("v_subfn", "SELECT (SELECT nosuchfn(1)) FROM t"),
    ("v_ctefn", "WITH c AS (SELECT abs(1, 2)) SELECT * FROM c"),
    ("v_wherefn", "SELECT a FROM t WHERE nosuchfn(b)"),
    ("v_orderfn", "SELECT a FROM t ORDER BY abs(a, b)"),
    ("v_over", "SELECT * FROM v_arity"),
];

/// Bodies both engines store and read.
const VALID: [(&str, &str); 4] = [
    (
        "v_ok_win",
        "SELECT sum(a) OVER (w ORDER BY a) FROM t WINDOW w AS (PARTITION BY b)",
    ),
    ("v_ok_rowvalue", "SELECT (a, b) = (SELECT 1, 2) FROM t"),
    (
        "v_ok_in",
        "SELECT a FROM t WHERE (a, b) IN (SELECT a, b FROM t)",
    ),
    ("v_ok_fn", "SELECT abs(a), count(*) OVER () FROM t"),
];

/// Bodies stock refuses at creation: its parser's checks, a parameter, and a
/// persistent view that names a TEMP table.
const REFUSED: [(&str, &str); 10] = [
    ("x_param", "SELECT ?1"),
    ("x_values", "VALUES (1), (2, 3)"),
    ("x_inlist", "SELECT a FROM t WHERE (a, b) IN (1, 2)"),
    ("x_distinct_win", "SELECT count(DISTINCT a) OVER () FROM t"),
    ("x_order_win", "SELECT sum(a ORDER BY b) OVER () FROM t"),
    (
        "x_windef",
        "SELECT sum(a) OVER w FROM t WINDOW v AS (), w AS (nosuch)",
    ),
    (
        "x_windef_override",
        "SELECT sum(a) OVER w FROM t WINDOW v AS (ORDER BY a), w AS (v ORDER BY b)",
    ),
    (
        "x_sub_distinct_win",
        "SELECT (SELECT count(DISTINCT a) OVER () FROM t) FROM t",
    ),
    (
        "x_windef_expr",
        "SELECT sum(a) OVER w FROM t WINDOW w AS (ORDER BY sum(a ORDER BY b) OVER ())",
    ),
    ("x_temp", "SELECT z FROM temp.tt"),
];

const VIEW_NAMES: &str = "SELECT name FROM sqlite_master WHERE type = 'view' ORDER BY name";

/// Runs `sql` in both engines and records a difference. Returns stock's
/// outcome so a caller can check the oracle is the one the case expects.
async fn both(
    f: &Connection,
    r: &rusqlite::Connection,
    mode: &str,
    sql: &str,
    mismatches: &mut Vec<String>,
) -> Outcome {
    let frank = frank_outcome(f, sql).await;
    let stock = stock_outcome(r, sql);
    if frank != stock {
        mismatches.push(format!(
            "{mode} {sql}\n  frank {frank:?}\n  stock {stock:?}"
        ));
    }
    stock
}

async fn create_and_read_every_case(
    f: &Connection,
    r: &rusqlite::Connection,
    mode: &str,
    mismatches: &mut Vec<String>,
) {
    for sql in SETUP {
        let setup = both(f, r, mode, sql, mismatches).await;
        assert!(setup.is_ok(), "{mode}: stock runs {sql}");
    }
    for (name, body) in DEFERRED {
        let create = format!("CREATE VIEW {name} AS {body}");
        let created = both(f, r, mode, &create, mismatches).await;
        assert!(created.is_ok(), "{mode}: stock stores {name}");
        let read = both(f, r, mode, &format!("SELECT * FROM {name}"), mismatches).await;
        assert!(read.is_err(), "{mode}: stock refuses to read {name}");
    }
    for (name, body) in VALID {
        let create = format!("CREATE VIEW {name} AS {body}");
        let created = both(f, r, mode, &create, mismatches).await;
        assert!(created.is_ok(), "{mode}: stock stores {name}");
        let read = both(f, r, mode, &format!("SELECT * FROM {name}"), mismatches).await;
        assert!(
            read.as_ref().is_ok_and(|rows| !rows.is_empty()),
            "{mode}: stock reads rows from {name}"
        );
    }
    for (name, body) in REFUSED {
        let create = format!("CREATE VIEW {name} AS {body}");
        let created = both(f, r, mode, &create, mismatches).await;
        assert!(created.is_err(), "{mode}: stock refuses {name}");
    }
    let names = both(f, r, mode, VIEW_NAMES, mismatches).await;
    assert_eq!(
        names.map(|rows| rows.len()),
        Ok(DEFERRED.len() + VALID.len()),
        "{mode}: stock's catalog holds every stored view"
    );
}

/// bd-ink35 — in memory: each view is created, then read, in both engines.
#[test]
fn create_view_defers_body_resolution_like_stock_bd_ink35() {
    asupersync::test_utils::run_test(|| async {
        let f = Connection::open(":memory:").await.unwrap();
        let r = rusqlite::Connection::open_in_memory().unwrap();
        let mut mismatches = Vec::new();
        create_and_read_every_case(&f, &r, "mem", &mut mismatches).await;
        report(&mismatches);
    });
}

/// bd-ink35 — in files: the stored views survive a reopen in both engines,
/// read the same, and stock reads fsqlite's file like its own.
#[test]
fn stored_unresolved_views_reopen_like_stock_bd_ink35() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().unwrap();
        let frank_path = dir.path().join("frank_ink35.db");
        let stock_path = dir.path().join("stock_ink35.db");
        let frank_path = frank_path.to_str().unwrap();
        let mut mismatches = Vec::new();
        {
            let f = Connection::open(frank_path).await.unwrap();
            let r = rusqlite::Connection::open(&stock_path).unwrap();
            create_and_read_every_case(&f, &r, "file", &mut mismatches).await;
        }
        let f = Connection::open(frank_path).await.unwrap();
        let r = rusqlite::Connection::open(&stock_path).unwrap();
        let reads = DEFERRED
            .iter()
            .map(|(name, _)| (name, false))
            .chain(VALID.iter().map(|(name, _)| (name, true)));
        for (name, readable) in reads {
            let read = both(
                &f,
                &r,
                "reopen",
                &format!("SELECT * FROM {name}"),
                &mut mismatches,
            )
            .await;
            assert_eq!(
                read.is_ok(),
                readable,
                "reopen: stock reads {name} only if valid"
            );
        }
        let catalog = "SELECT name, sql FROM sqlite_master WHERE type = 'view' ORDER BY name";
        let stored = both(&f, &r, "reopen", catalog, &mut mismatches).await;
        assert_eq!(
            stored.map(|rows| rows.len()),
            Ok(DEFERRED.len() + VALID.len()),
            "reopen: stock's catalog holds every stored view"
        );
        drop(f);
        let stock_on_frank = rusqlite::Connection::open(frank_path).unwrap();
        let theirs = stock_outcome(&r, catalog);
        let ours_read_by_stock = stock_outcome(&stock_on_frank, catalog);
        if ours_read_by_stock != theirs {
            mismatches.push(format!(
                "stock reading fsqlite's catalog\n  got {ours_read_by_stock:?}\n  want {theirs:?}"
            ));
        }
        assert_eq!(
            stock_outcome(&stock_on_frank, "SELECT * FROM v_arity"),
            Err("wrong number of arguments to function abs()".to_owned()),
            "stock reads fsqlite's stored v_arity and resolves it then"
        );
        let integrity = stock_on_frank
            .query_row("PRAGMA integrity_check", [], |row| row.get::<_, String>(0))
            .unwrap();
        assert_eq!(integrity, "ok");
        report(&mismatches);
    });
}
