//! GH #350 (bd-xfmv9) — CREATE TRIGGER / INDEX / VIEW text must persist into
//! sqlite_master verbatim, matching stock SQLite. The engine previously
//! re-rendered the AST, collapsing redundant parentheses (e.g. a `WHEN` clause's
//! `(((a) AND (b)))` became `a AND b`), so the stored text was semantically
//! equivalent but byte-different and shorter than what was issued. Any consumer
//! that treats `sqlite_master.sql` as a stable identity — a schema digest, an
//! admission contract pinned from a real store, or stock sqlite3 tooling — could
//! never round-trip such an object.
//!
//! bd-lgolw already fixed this class for CREATE TABLE (verbatim capture via
//! `pending_ddl_source`); bd-xfmv9 extends the same capture to the remaining
//! CREATE object kinds. Each object is checked twice: byte-verbatim against the
//! issued statement (the issue's own methodology) and against the C-SQLite
//! oracle on the identical DDL.

use fsqlite::Connection;
use fsqlite_error::FrankenError;
use fsqlite_types::SqliteValue;

async fn frank_master_sql(conn: &Connection, kind: &str, name: &str) -> String {
    let rows = conn
        .query(&format!(
            "SELECT sql FROM sqlite_master WHERE type = '{kind}' AND name = '{name}'"
        ))
        .await
        .expect("read sqlite_master");
    assert!(!rows.is_empty(), "no sqlite_master row for {kind} {name}");
    match rows[0].values()[0].clone() {
        SqliteValue::Text(s) => s.to_string(),
        other => panic!("sqlite_master.sql for {kind} {name} not text: {other:?}"),
    }
}

fn oracle_master_sql(conn: &rusqlite::Connection, kind: &str, name: &str) -> String {
    conn.query_row(
        "SELECT sql FROM sqlite_master WHERE type = ?1 AND name = ?2",
        rusqlite::params![kind, name],
        |row| row.get::<_, String>(0),
    )
    .expect("oracle read sqlite_master")
}

/// Run `ddl` (a single CREATE statement for `kind`/`name`, preceded by any
/// `setup` statements) on both engines and assert the stored `sqlite_master.sql`
/// is byte-identical to `ddl` on the engine, and identical to the oracle's.
async fn assert_verbatim(setup: &[&str], ddl: &str, kind: &str, name: &str) {
    let f = Connection::open(":memory:").await.expect("open frank");
    let r = rusqlite::Connection::open_in_memory().expect("open oracle");
    for s in setup {
        f.execute(s)
            .await
            .unwrap_or_else(|e| panic!("frank `{s}`: {e}"));
        r.execute_batch(s)
            .unwrap_or_else(|e| panic!("oracle `{s}`: {e}"));
    }
    f.execute(ddl)
        .await
        .unwrap_or_else(|e| panic!("frank `{ddl}`: {e}"));
    r.execute_batch(ddl)
        .unwrap_or_else(|e| panic!("oracle `{ddl}`: {e}"));

    let frank_sql = frank_master_sql(&f, kind, name).await;
    let oracle_sql = oracle_master_sql(&r, kind, name);

    assert_eq!(
        frank_sql, ddl,
        "stored {kind} SQL must be byte-verbatim with the issued statement"
    );
    assert_eq!(
        frank_sql, oracle_sql,
        "stored {kind} SQL must match the C-SQLite oracle"
    );
}

#[test]
fn create_trigger_when_clause_redundant_parens_persist_verbatim_gh350() {
    asupersync::test_utils::run_test(|| async {
        // Redundant parentheses around associative ANDs — semantically neutral,
        // which is exactly why the AST re-render silently dropped them (GH#350).
        assert_verbatim(
            &["CREATE TABLE facts (a TEXT, b TEXT, c TEXT)"],
            "CREATE TRIGGER trg_guard BEFORE INSERT ON facts \
             WHEN NOT (((NEW.a IS NULL) AND (NEW.b IS NULL)) AND (NEW.c IS NULL)) \
             BEGIN SELECT RAISE(ABORT, 'nope'); END",
            "trigger",
            "trg_guard",
        )
        .await;
    });
}

#[test]
fn create_index_partial_where_redundant_parens_persist_verbatim_gh350() {
    asupersync::test_utils::run_test(|| async {
        assert_verbatim(
            &["CREATE TABLE facts (a TEXT, b TEXT, c TEXT)"],
            "CREATE INDEX idx_guard ON facts (a) \
             WHERE (((a IS NOT NULL)) AND (b IS NOT NULL))",
            "index",
            "idx_guard",
        )
        .await;
    });
}

#[test]
fn create_view_redundant_parens_persist_verbatim_gh350() {
    asupersync::test_utils::run_test(|| async {
        assert_verbatim(
            &["CREATE TABLE facts (a TEXT, b TEXT, c TEXT)"],
            "CREATE VIEW v_guard AS \
             SELECT a FROM facts WHERE (((a IS NOT NULL)) AND (b IS NOT NULL))",
            "view",
            "v_guard",
        )
        .await;
    });
}

/// Stock's view of a file: the stored text of `name`, its row count and the
/// integrity check, or the first error.
fn stock_reads(path: &std::path::Path, name: &str) -> rusqlite::Result<(String, i64, String)> {
    let stock = rusqlite::Connection::open(path)?;
    let sql = stock.query_row(
        "SELECT sql FROM sqlite_master WHERE name = ?1 COLLATE NOCASE",
        [name],
        |row| row.get(0),
    )?;
    let rows = stock.query_row(&format!("SELECT count(*) FROM {name}"), [], |row| {
        row.get(0)
    })?;
    let integrity = stock.query_row("PRAGMA integrity_check", [], |row| row.get(0))?;
    Ok((sql, rows, integrity))
}

/// bd-ppy1z: stock reads a database name inside a stored CREATE VIRTUAL TABLE
/// as corruption and refuses the whole file, so every form is written to a file
/// by fsqlite and read back by stock.
#[test]
fn create_virtual_table_stores_the_text_stock_stores() {
    const FTS: &str = "INSERT INTO vt VALUES ('hello world')";
    const RTREE: &str = "INSERT INTO vt VALUES (1, 0.0, 1.0)";
    // The first form is the control: it passes without the fix.
    let cases = [
        ("CREATE VIRTUAL TABLE vt USING fts5(x)", FTS),
        ("CREATE VIRTUAL TABLE main.vt USING fts5(x)", FTS),
        ("CREATE VIRTUAL TABLE \"main\".vt USING fts5(x)", FTS),
        ("CREATE VIRTUAL TABLE [main].[vt] USING fts5(x)", FTS),
        ("CREATE VIRTUAL TABLE main . vt USING fts5(x)", FTS),
        (
            "CREATE VIRTUAL TABLE IF NOT EXISTS main.vt USING fts5(x)",
            FTS,
        ),
        (
            "create virtual table \"Vt\" using fts5 ( x , prefix='2 3' ) ; -- end",
            FTS,
        ),
        ("CREATE VIRTUAL TABLE vt /* c */ USING fts5(x)", FTS),
        (
            "CREATE VIRTUAL TABLE main.vt USING rtree(id, lo, hi)",
            RTREE,
        ),
        (
            "CREATE TABLE t(a); CREATE VIRTUAL TABLE main.vt USING fts5(x); CREATE INDEX i ON t(a)",
            FTS,
        ),
    ];
    asupersync::test_utils::run_test(|| async move {
        let dir = tempfile::tempdir().expect("tempdir");
        let mut wrong = Vec::new();
        for (index, (ddl, insert)) in cases.into_iter().enumerate() {
            let ours = dir.path().join(format!("ours-{index}.db"));
            let theirs = dir.path().join(format!("theirs-{index}.db"));
            let conn = Connection::open(ours.to_str().expect("utf-8 path"))
                .await
                .expect("open");
            conn.execute_batch(ddl)
                .await
                .unwrap_or_else(|error| panic!("fsqlite `{ddl}`: {error}"));
            conn.execute(insert).await.expect("fsqlite insert");
            conn.close().await.expect("close");
            let stock = rusqlite::Connection::open(&theirs).expect("open stock");
            stock
                .execute_batch(&format!("{ddl}\n; {insert}"))
                .unwrap_or_else(|error| panic!("stock `{ddl}`: {error}"));
            drop(stock);

            let expected = stock_reads(&theirs, "vt").expect("stock reads its own file");
            match stock_reads(&ours, "vt") {
                Ok(actual) if actual == expected => {}
                actual => wrong.push(format!(
                    "`{ddl}`\n  stock   {expected:?}\n  fsqlite {actual:?}"
                )),
            }
            let reopened = Connection::open(ours.to_str().expect("utf-8 path"))
                .await
                .expect("reopen");
            let rows = reopened
                .query("SELECT count(*) FROM vt")
                .await
                .expect("fsqlite reads its own file");
            assert_eq!(rows[0].values()[0], SqliteValue::Integer(1), "`{ddl}`");
            reopened.close().await.expect("close reopened");
        }
        assert!(wrong.is_empty(), "stock disagrees:\n{}", wrong.join("\n"));
    });
}

/// bd-ppy1z: `temp.vt` used to be created in MAIN, after which neither engine
/// opened the file. It is refused until TEMP virtual tables exist (bd-4yswv).
#[test]
fn temp_virtual_table_is_refused_and_writes_nothing() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("temp-vtab.db");
        let conn = Connection::open(path.to_str().expect("utf-8 path"))
            .await
            .expect("open");
        conn.execute("CREATE TABLE keep(a)").await.expect("create");
        for ddl in [
            "CREATE VIRTUAL TABLE temp.vt USING fts5(x)",
            "CREATE VIRTUAL TABLE \"TEMP\".vt USING rtree(id, lo, hi)",
        ] {
            let error = conn.execute(ddl).await.expect_err(ddl);
            assert!(
                matches!(error, FrankenError::NotImplemented(_)),
                "`{ddl}`: {error:?}"
            );
        }
        conn.execute("INSERT INTO keep VALUES (1)")
            .await
            .expect("the connection still works");
        conn.close().await.expect("close");

        let stock = rusqlite::Connection::open(&path).expect("open stock");
        let names: String = stock
            .query_row("SELECT group_concat(name) FROM sqlite_master", [], |row| {
                row.get(0)
            })
            .expect("stock opens the file");
        assert_eq!(names, "keep");
    });
}
