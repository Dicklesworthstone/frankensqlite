//! bd-odlw2: ANALYZE, REINDEX and PRAGMA optimize knew only MAIN. With any
//! TEMP table present, bare `ANALYZE`, `PRAGMA optimize`, bare `REINDEX` and
//! `REINDEX <collation>` failed with "database is busy (snapshot conflict on
//! pages ...)": the MAIN resolvers walked the connection schema, which holds
//! TEMP tables under sentinel roots, and probed those roots through the main
//! pager. `ANALYZE aux`, `ANALYZE aux.u`, `ANALYZE w` (a table only `aux`
//! holds), `REINDEX aux.u` and friends failed with "no such table" or
//! "unable to identify the object to be reindexed", bare `ANALYZE` and
//! `PRAGMA optimize` skipped every attached database, and `PRAGMA
//! aux.optimize(0x10003)` labelled its rows `"main"`. The statements now
//! route each target to its database as stock does: MAIN runs the existing
//! code over MAIN's tables, an attached database runs the statement on its
//! own connection (enrolled in an explicit transaction), and a TEMP REINDEX
//! target only has to exist.
//!
//! Each case runs on stock (rusqlite's bundled SQLite 3.54.1) and on
//! fsqlite. `aux` is in memory and is also a file, and each case runs in
//! autocommit, BEGIN ... COMMIT, BEGIN ... ROLLBACK and SAVEPOINT ...
//! ROLLBACK TO, ad hoc and prepared. Every statement's outcome (ok, its rows,
//! or its error message), main/aux sqlite_stat1, whether temp.sqlite_stat1
//! exists, aux's integrity_check and an aux index lookup must match stock's.
//! With `aux` a file, a fresh connection must read the same aux.sqlite_stat1.
//! Non-vacuity: each case names stock's compact result for the modes that
//! keep writes. The base code missed every case before the controls. The
//! controls already matched stock: MAIN-qualified ANALYZE/REINDEX, an
//! unqualified MAIN index, and two error cases.
//!
//! `temp_analyze_is_refused_not_misreported` pins the refusal-only part:
//! fsqlite does not implement temp.sqlite_stat1, so ANALYZE of TEMP objects
//! is refused with a typed NotImplemented and writes nothing. Stock writes
//! temp.sqlite_stat1. The base code instead said "no such table" or
//! "database is busy".
//! Local-only: no CI workflow runs fsqlite-core integration targets.

use fsqlite_core::connection::Connection;
use fsqlite_types::value::SqliteValue;
use rusqlite::types::ValueRef;

/// Every table and index of main and aux is non-empty and indexed, so
/// fsqlite's change-counter-free PRAGMA optimize approximation (it analyzes
/// every non-empty table) and stock's choice coincide. The TEMP index uses
/// NOCASE so `REINDEX nocase` reaches it.
const SETUP: &str = "CREATE TABLE t(id INTEGER PRIMARY KEY, x INT); \
    CREATE INDEX ti ON t(x); \
    INSERT INTO t VALUES (1,1),(2,1),(3,2); \
    CREATE TABLE aux.u(id INTEGER PRIMARY KEY, y INT, z TEXT); \
    CREATE INDEX aux.uy ON u(y); \
    CREATE INDEX aux.uz ON u(z COLLATE NOCASE); \
    INSERT INTO aux.u VALUES (1,10,'a'),(2,10,'B'),(3,20,'c'),(4,30,'c'); \
    CREATE TABLE aux.w(a INT); \
    CREATE INDEX aux.wa ON w(a); \
    INSERT INTO aux.w VALUES (1),(1),(1); \
    CREATE TEMP TABLE tt(a TEXT); \
    CREATE INDEX temp.tta ON tt(a COLLATE NOCASE); \
    INSERT INTO tt VALUES ('x'),('X'),('y');";

/// How a case's statements run.
#[derive(Clone, Copy, Debug)]
enum Mode {
    Autocommit,
    Commit,
    Rollback,
    Savepoint,
}

impl Mode {
    const ALL: [Self; 4] = [
        Self::Autocommit,
        Self::Commit,
        Self::Rollback,
        Self::Savepoint,
    ];

    const fn opening(self) -> &'static [&'static str] {
        match self {
            Self::Autocommit => &[],
            Self::Commit | Self::Rollback => &["BEGIN"],
            Self::Savepoint => &["SAVEPOINT s"],
        }
    }

    const fn closing(self) -> &'static [&'static str] {
        match self {
            Self::Autocommit => &[],
            Self::Commit => &["COMMIT"],
            Self::Rollback => &["ROLLBACK"],
            Self::Savepoint => &["ROLLBACK TO s", "RELEASE s"],
        }
    }

    const fn keeps_writes(self) -> bool {
        matches!(self, Self::Autocommit | Self::Commit)
    }
}

/// A case's result in compact form, and, with `aux` a file, the
/// aux.sqlite_stat1 a fresh connection reads.
#[derive(Debug, PartialEq, Eq)]
struct Outcome {
    compact: String,
    reopened: Option<String>,
}

type Rows = Result<Vec<Vec<String>>, String>;

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn render_f(value: &SqliteValue) -> String {
    match value {
        SqliteValue::Null => "N".to_owned(),
        SqliteValue::Integer(n) => n.to_string(),
        SqliteValue::Float(f) => format!("{f}"),
        SqliteValue::Text(text) => String::from_utf8_lossy(text.as_bytes_direct()).into_owned(),
        SqliteValue::Blob(bytes) => format!("x{}", hex(bytes)),
    }
}

fn render_r(value: ValueRef<'_>) -> String {
    match value {
        ValueRef::Null => "N".to_owned(),
        ValueRef::Integer(n) => n.to_string(),
        ValueRef::Real(f) => format!("{f}"),
        ValueRef::Text(bytes) => String::from_utf8_lossy(bytes).into_owned(),
        ValueRef::Blob(bytes) => format!("x{}", hex(bytes)),
    }
}

/// `ok`, `ok[row;row]` (values joined by `:`), or `err:<message>`.
fn statement_result(rows: &Rows) -> String {
    match rows {
        Ok(rows) if rows.is_empty() => "ok".to_owned(),
        Ok(rows) => format!(
            "ok[{}]",
            rows.iter()
                .map(|row| row.join(":"))
                .collect::<Vec<_>>()
                .join(";")
        ),
        Err(error) => format!("err:{error}"),
    }
}

fn stat_exists_sql(db: &str) -> String {
    format!("SELECT count(*) FROM {db}.sqlite_master WHERE name = 'sqlite_stat1'")
}

fn stat_rows_sql(db: &str) -> String {
    format!(
        "SELECT tbl || '/' || coalesce(idx, '-') || '/' || stat FROM {db}.sqlite_stat1 \
         ORDER BY tbl, idx"
    )
}

const TEMP_STAT_SQL: &str = "SELECT count(*) FROM temp.sqlite_master WHERE name = 'sqlite_stat1'";
const CHECK_SQL: &str = "PRAGMA aux.integrity_check";
const LOOKUP_SQL: &str =
    "SELECT group_concat(id) FROM (SELECT id FROM aux.u WHERE z = 'b' COLLATE NOCASE ORDER BY id)";

/// A query's single value, or the error reading it.
fn single(rows: &Rows) -> String {
    match rows {
        Ok(rows) => rows
            .first()
            .and_then(|row| row.first())
            .cloned()
            .unwrap_or_else(|| "<no row>".to_owned()),
        Err(error) => format!("err:{error}"),
    }
}

/// `db`'s sqlite_stat1 rows joined by `;`, or `none` when it has none.
fn stat_text(exists: &Rows, rows: impl FnOnce() -> Rows) -> String {
    if single(exists) != "1" {
        return "none".to_owned();
    }
    match rows() {
        Ok(rows) => rows
            .iter()
            .map(|row| row.join(":"))
            .collect::<Vec<_>>()
            .join(";"),
        Err(error) => format!("err:{error}"),
    }
}

fn compact(
    results: &[Rows],
    main: &str,
    aux: &str,
    temp: &Rows,
    check: &Rows,
    lookup: &Rows,
) -> String {
    let results = results
        .iter()
        .map(statement_result)
        .collect::<Vec<_>>()
        .join(",");
    format!(
        "{results}|main={main}|aux={aux}|temp={}|chk={}|look={}",
        single(temp),
        single(check),
        single(lookup)
    )
}

fn aux_path(dir: &tempfile::TempDir, prefix: &str, aux_file: bool) -> String {
    if aux_file {
        let path = dir.path().join(format!("{prefix}_aux.db"));
        path.to_str().unwrap().to_owned()
    } else {
        ":memory:".to_owned()
    }
}

fn stock_message(error: rusqlite::Error) -> String {
    match error {
        rusqlite::Error::SqliteFailure(_, Some(message))
        | rusqlite::Error::SqlInputError { msg: message, .. } => message,
        other => other.to_string(),
    }
}

fn stock_rows(conn: &rusqlite::Connection, sql: &str) -> Rows {
    let run = || -> rusqlite::Result<Vec<Vec<String>>> {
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
    run().map_err(stock_message)
}

fn stock_aux_stat(conn: &rusqlite::Connection) -> String {
    stat_text(&stock_rows(conn, &stat_exists_sql("aux")), || {
        stock_rows(conn, &stat_rows_sql("aux"))
    })
}

fn stock(dir: &tempfile::TempDir, aux_file: bool, statements: &[&str], mode: Mode) -> Outcome {
    let aux = aux_path(dir, "r", aux_file);
    let conn = rusqlite::Connection::open_in_memory().unwrap();
    conn.execute_batch(&format!("ATTACH '{aux}' AS aux"))
        .unwrap();
    conn.execute_batch(SETUP).unwrap();
    for sql in mode.opening() {
        conn.execute_batch(sql).unwrap();
    }
    let results: Vec<Rows> = statements
        .iter()
        .map(|sql| stock_rows(&conn, sql))
        .collect();
    for sql in mode.closing() {
        conn.execute_batch(sql).unwrap();
    }
    let main = stat_text(&stock_rows(&conn, &stat_exists_sql("main")), || {
        stock_rows(&conn, &stat_rows_sql("main"))
    });
    let compact = compact(
        &results,
        &main,
        &stock_aux_stat(&conn),
        &stock_rows(&conn, TEMP_STAT_SQL),
        &stock_rows(&conn, CHECK_SQL),
        &stock_rows(&conn, LOOKUP_SQL),
    );
    drop(conn);
    let reopened = aux_file.then(|| {
        let conn = rusqlite::Connection::open_in_memory().unwrap();
        conn.execute_batch(&format!("ATTACH '{aux}' AS aux"))
            .unwrap();
        stock_aux_stat(&conn)
    });
    Outcome { compact, reopened }
}

/// fsqlite's message without the " in <SQL> at offset N" suffix, which
/// rusqlite keeps out of `msg`.
fn fsqlite_message(error: &dyn std::fmt::Display, sql: &str) -> String {
    let message = error.to_string();
    let suffix = format!(" in {sql} at offset ");
    message
        .split_once(&suffix)
        .map_or_else(|| message.clone(), |(head, _)| head.to_owned())
}

fn rows_f(rows: &[fsqlite_core::connection::Row]) -> Vec<Vec<String>> {
    rows.iter()
        .map(|row| row.values().iter().map(render_f).collect())
        .collect()
}

async fn fsqlite_rows(conn: &Connection, sql: &str) -> Rows {
    conn.query(sql)
        .await
        .map(|rows| rows_f(&rows))
        .map_err(|error| fsqlite_message(&error, sql))
}

/// A case statement, ad hoc or prepared. A PRAGMA returns its rows.
async fn fsqlite_statement(conn: &Connection, sql: &str, prepared: bool) -> Rows {
    let returns_rows = sql.starts_with("PRAGMA");
    let result = if prepared {
        match conn.prepare(sql).await {
            Ok(statement) if returns_rows => statement.query().await.map(|rows| rows_f(&rows)),
            Ok(statement) => statement.execute().await.map(|_| Vec::new()),
            Err(error) => Err(error),
        }
    } else if returns_rows {
        conn.query(sql).await.map(|rows| rows_f(&rows))
    } else {
        conn.execute(sql).await.map(|_| Vec::new())
    };
    result.map_err(|error| fsqlite_message(&error, sql))
}

async fn fsqlite_stat(conn: &Connection, db: &str) -> String {
    let exists = fsqlite_rows(conn, &stat_exists_sql(db)).await;
    let rows = if single(&exists) == "1" {
        fsqlite_rows(conn, &stat_rows_sql(db)).await
    } else {
        Ok(Vec::new())
    };
    stat_text(&exists, || rows)
}

async fn fsqlite(
    dir: &tempfile::TempDir,
    aux_file: bool,
    statements: &[&str],
    mode: Mode,
    prepared: bool,
) -> Outcome {
    let aux = aux_path(dir, "f", aux_file);
    let conn = Connection::open(":memory:").await.unwrap();
    conn.execute(&format!("ATTACH '{aux}' AS aux"))
        .await
        .unwrap();
    conn.execute_batch(SETUP).await.unwrap();
    for sql in mode.opening() {
        conn.execute(sql).await.unwrap();
    }
    let mut results = Vec::new();
    for sql in statements {
        results.push(fsqlite_statement(&conn, sql, prepared).await);
    }
    for sql in mode.closing() {
        conn.execute(sql).await.unwrap();
    }
    let main = fsqlite_stat(&conn, "main").await;
    let aux_stat = fsqlite_stat(&conn, "aux").await;
    let compact = compact(
        &results,
        &main,
        &aux_stat,
        &fsqlite_rows(&conn, TEMP_STAT_SQL).await,
        &fsqlite_rows(&conn, CHECK_SQL).await,
        &fsqlite_rows(&conn, LOOKUP_SQL).await,
    );
    conn.close().await.unwrap();
    let reopened = if aux_file {
        let conn = Connection::open(":memory:").await.unwrap();
        conn.execute(&format!("ATTACH '{aux}' AS aux"))
            .await
            .unwrap();
        let stat = fsqlite_stat(&conn, "aux").await;
        conn.close().await.unwrap();
        Some(stat)
    } else {
        None
    };
    Outcome { compact, reopened }
}

/// Each case's statements and stock's compact result when its writes are
/// kept (autocommit or COMMIT), from the 3.54.1 shell.
const CASES: &[(&[&str], &str)] = &[
    (
        &["ANALYZE"],
        "ok|main=t/ti/3 2|aux=u/uy/4 2;u/uz/4 2;w/wa/3 3|temp=0|chk=ok|look=2",
    ),
    (
        &["ANALYZE aux"],
        "ok|main=none|aux=u/uy/4 2;u/uz/4 2;w/wa/3 3|temp=0|chk=ok|look=2",
    ),
    (
        &["ANALYZE AUX.u"],
        "ok|main=none|aux=u/uy/4 2;u/uz/4 2|temp=0|chk=ok|look=2",
    ),
    (
        &["ANALYZE aux.uy"],
        "ok|main=none|aux=u/uy/4 2|temp=0|chk=ok|look=2",
    ),
    (
        &["ANALYZE w"],
        "ok|main=none|aux=w/wa/3 3|temp=0|chk=ok|look=2",
    ),
    (
        &["ANALYZE main"],
        "ok|main=t/ti/3 2|aux=none|temp=0|chk=ok|look=2",
    ),
    (
        &["ANALYZE nosuch.t"],
        "err:unknown database nosuch|main=none|aux=none|temp=0|chk=ok|look=2",
    ),
    (
        &["ANALYZE aux.nosuch"],
        "err:no such table: aux.nosuch|main=none|aux=none|temp=0|chk=ok|look=2",
    ),
    (
        &["ANALYZE temp.nosuch"],
        "err:no such table: temp.nosuch|main=none|aux=none|temp=0|chk=ok|look=2",
    ),
    (&["REINDEX"], "ok|main=none|aux=none|temp=0|chk=ok|look=2"),
    (
        &["REINDEX aux.u"],
        "ok|main=none|aux=none|temp=0|chk=ok|look=2",
    ),
    (
        &["REINDEX aux.uz"],
        "ok|main=none|aux=none|temp=0|chk=ok|look=2",
    ),
    (&["REINDEX w"], "ok|main=none|aux=none|temp=0|chk=ok|look=2"),
    (
        &["REINDEX nocase"],
        "ok|main=none|aux=none|temp=0|chk=ok|look=2",
    ),
    (
        &["REINDEX tt"],
        "ok|main=none|aux=none|temp=0|chk=ok|look=2",
    ),
    (
        &["REINDEX temp.tta"],
        "ok|main=none|aux=none|temp=0|chk=ok|look=2",
    ),
    (
        &["REINDEX nosuch.t"],
        "err:unknown database nosuch|main=none|aux=none|temp=0|chk=ok|look=2",
    ),
    (
        &["REINDEX temp.nosuch"],
        "err:unable to identify the object to be reindexed|main=none|aux=none|temp=0|chk=ok|look=2",
    ),
    (
        &["PRAGMA optimize(0x10003)"],
        "ok[ANALYZE \"main\".\"t\";ANALYZE \"aux\".\"w\";ANALYZE \"aux\".\"u\"]\
         |main=none|aux=none|temp=0|chk=ok|look=2",
    ),
    (
        &["PRAGMA optimize"],
        "ok|main=t/ti/3 2|aux=u/uy/4 2;u/uz/4 2;w/wa/3 3|temp=0|chk=ok|look=2",
    ),
    (
        &["PRAGMA aux.optimize(0x10003)"],
        "ok[ANALYZE \"aux\".\"w\";ANALYZE \"aux\".\"u\"]|main=none|aux=none|temp=0|chk=ok|look=2",
    ),
    (
        &["PRAGMA aux.optimize"],
        "ok|main=none|aux=u/uy/4 2;u/uz/4 2;w/wa/3 3|temp=0|chk=ok|look=2",
    ),
    (
        &["PRAGMA temp.optimize(0x10003)"],
        "ok|main=none|aux=none|temp=0|chk=ok|look=2",
    ),
    (
        &["PRAGMA main.optimize(0x10003)"],
        "ok[ANALYZE \"main\".\"t\"]|main=none|aux=none|temp=0|chk=ok|look=2",
    ),
    (
        &["ANALYZE aux.u", "ANALYZE"],
        "ok,ok|main=t/ti/3 2|aux=u/uy/4 2;u/uz/4 2;w/wa/3 3|temp=0|chk=ok|look=2",
    ),
    // Controls: already matched stock on the base code.
    (
        &["ANALYZE main.t"],
        "ok|main=t/ti/3 2|aux=none|temp=0|chk=ok|look=2",
    ),
    (
        &["ANALYZE ti"],
        "ok|main=t/ti/3 2|aux=none|temp=0|chk=ok|look=2",
    ),
    (
        &["REINDEX main.t", "REINDEX main.ti"],
        "ok,ok|main=none|aux=none|temp=0|chk=ok|look=2",
    ),
    (
        &["REINDEX aux.nosuch"],
        "err:unable to identify the object to be reindexed|main=none|aux=none|temp=0|chk=ok|look=2",
    ),
    (
        &["ANALYZE nosuchtable"],
        "err:no such table: nosuchtable|main=none|aux=none|temp=0|chk=ok|look=2",
    ),
];

#[test]
fn analyze_reindex_optimize_match_stock_across_databases() {
    asupersync::test_utils::run_test(|| async {
        let mut diffs = Vec::new();
        for &(statements, kept) in CASES {
            for mode in Mode::ALL {
                for aux_file in [false, true] {
                    let dir = tempfile::tempdir().unwrap();
                    let expected = stock(&dir, aux_file, statements, mode);
                    if mode.keeps_writes() {
                        assert_eq!(expected.compact, kept, "stock: {mode:?} {statements:?}");
                    }
                    for prepared in [false, true] {
                        let dir = tempfile::tempdir().unwrap();
                        let actual = fsqlite(&dir, aux_file, statements, mode, prepared).await;
                        if actual != expected {
                            diffs.push(format!(
                                "{mode:?} aux_file={aux_file} prepared={prepared} {statements:?}:\n  \
                                 fsqlite={actual:?}\n  stock  ={expected:?}"
                            ));
                        }
                    }
                }
            }
        }
        assert!(
            diffs.is_empty(),
            "{} divergence(s):\n{}",
            diffs.len(),
            diffs.join("\n")
        );
    });
}

/// fsqlite does not implement temp.sqlite_stat1. An ANALYZE that would write
/// it is refused with a typed NotImplemented and leaves no sqlite_stat1
/// anywhere; stock writes temp.sqlite_stat1. Refusal-only: this pins the
/// error, not the capability.
#[test]
fn temp_analyze_is_refused_not_misreported() {
    asupersync::test_utils::run_test(|| async {
        const REFUSAL: &str = "not implemented: ANALYZE of the TEMP database is not yet supported";
        for sql in [
            "ANALYZE temp",
            "ANALYZE tt",
            "ANALYZE temp.tt",
            "ANALYZE temp.tta",
            "ANALYZE tta",
        ] {
            let stock = rusqlite::Connection::open_in_memory().unwrap();
            stock.execute_batch("ATTACH ':memory:' AS aux").unwrap();
            stock.execute_batch(SETUP).unwrap();
            stock.execute_batch(sql).unwrap();
            assert_eq!(
                single(&stock_rows(&stock, TEMP_STAT_SQL)),
                "1",
                "stock: {sql}"
            );

            for prepared in [false, true] {
                let conn = Connection::open(":memory:").await.unwrap();
                conn.execute("ATTACH ':memory:' AS aux").await.unwrap();
                conn.execute_batch(SETUP).await.unwrap();
                let result = fsqlite_statement(&conn, sql, prepared).await;
                assert_eq!(
                    result,
                    Err(REFUSAL.to_owned()),
                    "fsqlite prepared={prepared}: {sql}"
                );
                for db in ["main", "aux", "temp"] {
                    assert_eq!(
                        single(&fsqlite_rows(&conn, &stat_exists_sql(db)).await),
                        "0",
                        "fsqlite prepared={prepared}: {sql} left {db}.sqlite_stat1"
                    );
                }
                conn.close().await.unwrap();
            }
        }
    });
}
