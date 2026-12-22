//! bd-12zx7: `sqlite_stat1` as stock writes and keeps it.
//!
//! Stock's ANALYZE (analyzeOneTable, statPush, statGet) tells adjacent index
//! entries' key prefixes apart under each term's collation, with NULLs equal,
//! and reports ceil(rows / distinct prefixes) per term, where 2 becomes 1 when
//! at most one row in eleven repeats its prefix. Before writing, it deletes
//! the old rows `openStatTable` names: all of them for a database,
//! `tbl=<name>` for a table or view, `idx=<name>` for an index, comparing the
//! stored name exactly. DROP INDEX and DROP TABLE delete the dropped object's
//! rows (`sqlite3ClearStatTables`); DROP VIEW does not.
//!
//! Stock (rusqlite, bundled SQLite) builds one file per case; stock and
//! fsqlite each run the case's statements on their own copy, and every
//! statement's rows or error must match. fsqlite runs each case twice, ad hoc
//! and through prepared statements, and both files are read back through a
//! fresh connection at the end. A UTF-16 database repeats the ANALYZE case.
//!
//! Local-only: no workflow runs `crates/fsqlite-core/tests`.

use std::path::{Path, PathBuf};

use fsqlite_core::connection::Connection;

const SETUP: &str = "
CREATE TABLE t(a INTEGER PRIMARY KEY, b TEXT, d TEXT COLLATE NOCASE, r TEXT);
WITH RECURSIVE c(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM c WHERE i < 300)
  INSERT INTO t SELECT i, 'k' || (i % 17), CASE WHEN i % 3 = 0 THEN 'X' ELSE 'x' END || (i % 7),
    'v' || (i % 5) || substr('   ', 1, i % 3) FROM c;
CREATE INDEX t_d ON t(d);
CREATE INDEX t_b_nocase ON t(b COLLATE NOCASE, d);
CREATE INDEX t_r ON t(r COLLATE RTRIM);
CREATE INDEX t_r_bin ON t(r);
CREATE INDEX t_expr ON t(upper(b) COLLATE NOCASE, a % 3);
CREATE TABLE m(x);
INSERT INTO m VALUES (1), (1.0), (2), (2.0), (3), ('3'), (NULL), (NULL), (x'31'), ('1');
CREATE INDEX m_x ON m(x);
CREATE TABLE u(p, q);
INSERT INTO u VALUES (NULL, 1), (NULL, 2), (NULL, 3), (1, 1), (2, 2), (NULL, NULL), (NULL, NULL);
CREATE UNIQUE INDEX u_p ON u(p);
CREATE UNIQUE INDEX u_pq ON u(p, q);
CREATE TABLE nn(p NOT NULL, q);
INSERT INTO nn VALUES (1, 1), (2, 1), (3, 2);
CREATE UNIQUE INDEX nn_p ON nn(p);
CREATE TABLE eleven(v);
INSERT INTO eleven VALUES (1), (2), (3), (4), (5), (6), (7), (8), (9), (10), (10);
CREATE INDEX eleven_v ON eleven(v);
CREATE TABLE part(x, y);
WITH RECURSIVE c(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM c WHERE i < 40)
  INSERT INTO part SELECT i, i % 4 FROM c;
CREATE INDEX part_x ON part(x) WHERE x > 30;
CREATE INDEX part_y ON part(y) WHERE y = 1;
CREATE TABLE w(k TEXT PRIMARY KEY, v INT) WITHOUT ROWID;
WITH RECURSIVE c(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM c WHERE i < 120)
  INSERT INTO w SELECT 'w' || (i % 60) || '-' || i, i % 9 FROM c;
CREATE INDEX w_v ON w(v);
CREATE TABLE w3(a TEXT COLLATE NOCASE, b, PRIMARY KEY(a, b)) WITHOUT ROWID;
INSERT INTO w3 VALUES ('a', 1), ('A', 2), ('b', 1), ('B', 2), ('B', 3);
CREATE TABLE w4(a, b, PRIMARY KEY(a COLLATE NOCASE, b)) WITHOUT ROWID;
INSERT INTO w4 VALUES ('x', 1), ('X', 2), ('y', 3), ('Y', 4);
CREATE TABLE noidx(z);
INSERT INTO noidx VALUES (1), (2);
CREATE TABLE empt(z);
CREATE INDEX empt_z ON empt(z);
CREATE TABLE \"Mixed\"(q);
INSERT INTO \"Mixed\" VALUES (5), (5);
CREATE INDEX \"Mixed_q\" ON \"Mixed\"(q);
CREATE VIEW v AS SELECT a, b FROM t;
";

const STAT1: &str = "SELECT tbl, idx, stat FROM sqlite_stat1 ORDER BY tbl, idx";

struct Case {
    name: &'static str,
    statements: &'static [&'static str],
}

const CASES: &[Case] = &[
    Case {
        name: "bare ANALYZE: collations, NULL-equal UNIQUE prefixes, rounding, WITHOUT ROWID",
        statements: &["ANALYZE", STAT1],
    },
    Case {
        name: "ANALYZE of one table, then of one index",
        statements: &[
            "ANALYZE t",
            STAT1,
            "ANALYZE u_pq",
            STAT1,
            "ANALYZE w3",
            "ANALYZE w4",
            STAT1,
        ],
    },
    Case {
        name: "which old rows ANALYZE deletes",
        statements: &[
            "ANALYZE",
            "INSERT INTO sqlite_stat1 VALUES ('gone', 'gone_i', '5 5'), ('M', NULL, '7'), \
             ('m', 'other', '3 3'), ('u', 'm_x', '2 2'), (5, NULL, '1'), (NULL, 'x', '1')",
            "ANALYZE m",
            STAT1,
            "SELECT rowid, tbl, idx, stat FROM sqlite_stat1 WHERE idx = 'm_x'",
            "INSERT INTO sqlite_stat1 VALUES ('nn', 'm_x', '9 9')",
            "ANALYZE m_x",
            STAT1,
            "ANALYZE",
            STAT1,
        ],
    },
    Case {
        name: "DROP INDEX deletes the index's rows by stored name",
        statements: &[
            "ANALYZE",
            "INSERT INTO sqlite_stat1 VALUES ('t', 'T_D', '1 1')",
            "DROP INDEX t_d",
            STAT1,
            "DROP INDEX MIXED_Q",
            STAT1,
        ],
    },
    Case {
        name: "DROP TABLE deletes the table's rows by stored name",
        statements: &[
            "ANALYZE",
            "DROP TABLE noidx",
            STAT1,
            "INSERT INTO sqlite_stat1 VALUES ('ELEVEN', NULL, '7'), ('eleven', 'zzz', '1 1')",
            "DROP TABLE Eleven",
            STAT1,
            "DROP TABLE w3",
            STAT1,
        ],
    },
    Case {
        name: "ROLLBACK and ROLLBACK TO restore the dropped rows",
        statements: &[
            "ANALYZE",
            "BEGIN",
            "DROP INDEX t_d",
            "DROP TABLE noidx",
            "SELECT count(*) FROM sqlite_stat1",
            "ROLLBACK",
            STAT1,
            "SAVEPOINT s",
            "DROP TABLE m",
            "ROLLBACK TO s",
            "RELEASE s",
            STAT1,
        ],
    },
    Case {
        name: "ANALYZE and REINDEX of a view; DROP VIEW keeps the view's rows",
        statements: &[
            "ANALYZE v",
            "SELECT count(*) FROM sqlite_master WHERE name = 'sqlite_stat1'",
            "INSERT INTO sqlite_stat1 VALUES ('v', NULL, '1'), ('V', NULL, '2')",
            "ANALYZE v",
            STAT1,
            "REINDEX v",
            "REINDEX main.v",
            "INSERT INTO sqlite_stat1 VALUES ('v', NULL, '3')",
            "DROP VIEW v",
            STAT1,
        ],
    },
    Case {
        name: "control: unknown names are still refused",
        statements: &[
            "ANALYZE nosuch",
            "ANALYZE main.nosuch",
            "REINDEX nosuch",
            "DROP INDEX nosuch",
            "SELECT count(*) FROM sqlite_master WHERE name = 'sqlite_stat1'",
        ],
    },
];

fn stock_value(value: rusqlite::types::ValueRef<'_>) -> String {
    match value {
        rusqlite::types::ValueRef::Null => "NULL".to_owned(),
        rusqlite::types::ValueRef::Integer(v) => v.to_string(),
        rusqlite::types::ValueRef::Real(v) => v.to_string(),
        rusqlite::types::ValueRef::Text(v) => String::from_utf8_lossy(v).into_owned(),
        rusqlite::types::ValueRef::Blob(v) => format!("blob{v:?}"),
    }
}

fn stock_run(conn: &rusqlite::Connection, sql: &str) -> String {
    let result = conn.prepare(sql).and_then(|mut statement| {
        let columns = statement.column_count();
        let mut rows = statement.query([])?;
        let mut out = Vec::new();
        while let Some(row) = rows.next()? {
            let values: Vec<String> = (0..columns)
                .map(|i| stock_value(row.get_ref_unwrap(i)))
                .collect();
            out.push(values.join("|"));
        }
        Ok(out)
    });
    match result {
        Ok(rows) => format!("ok [{}]", rows.join(", ")),
        Err(
            rusqlite::Error::SqliteFailure(_, Some(message))
            | rusqlite::Error::SqlInputError { msg: message, .. },
        ) => format!("error {message}"),
        Err(other) => format!("error {other}"),
    }
}

fn fsqlite_value(value: &fsqlite_types::SqliteValue) -> String {
    match value {
        fsqlite_types::SqliteValue::Null => "NULL".to_owned(),
        fsqlite_types::SqliteValue::Text(v) => v.to_string(),
        fsqlite_types::SqliteValue::Blob(v) => format!("blob{:?}", &**v),
        other => other.to_string(),
    }
}

fn starts_with_any(sql: &str, keywords: &[&str]) -> bool {
    let head = sql.trim_start().to_ascii_uppercase();
    keywords.iter().any(|keyword| head.starts_with(keyword))
}

/// Prepared mode prepares the statements whose names resolve at prepare time
/// (and the reads and writes around them); transaction control runs ad hoc.
async fn fsqlite_run(conn: &Connection, sql: &str, prepared: bool) -> String {
    let prepare =
        prepared && starts_with_any(sql, &["ANALYZE", "REINDEX", "DROP", "SELECT", "INSERT"]);
    let result = if !prepare {
        conn.query(sql).await
    } else {
        match conn.prepare(sql).await {
            Ok(statement) if starts_with_any(sql, &["SELECT"]) => statement.query().await,
            Ok(statement) => statement.execute().await.map(|_| Vec::new()),
            Err(error) => Err(error),
        }
    };
    match result {
        Ok(rows) => format!(
            "ok [{}]",
            rows.iter()
                .map(|row| row
                    .values()
                    .iter()
                    .map(fsqlite_value)
                    .collect::<Vec<_>>()
                    .join("|"))
                .collect::<Vec<_>>()
                .join(", ")
        ),
        Err(error) => format!("error {error}"),
    }
}

/// Stock's file for a case: `prefix` and the setup, run by stock, in `dir`.
fn build_source(dir: &Path, prefix: &str) -> PathBuf {
    let source = dir.join("source.db");
    rusqlite::Connection::open(&source)
        .unwrap()
        .execute_batch(&format!("{prefix}{SETUP}"))
        .unwrap();
    source
}

fn stock_case(source: &Path, dir: &Path, statements: &[&str]) -> (Vec<String>, String) {
    let db = dir.join("stock.db");
    std::fs::copy(source, &db).unwrap();
    let conn = rusqlite::Connection::open(&db).unwrap();
    let outputs = statements.iter().map(|sql| stock_run(&conn, sql)).collect();
    drop(conn);
    let reopened = rusqlite::Connection::open(&db).unwrap();
    (outputs, stock_run(&reopened, STAT1))
}

async fn fsqlite_case(
    source: &Path,
    dir: &Path,
    statements: &[&str],
    prepared: bool,
) -> (Vec<String>, String) {
    let db = dir.join(if prepared { "fs_prepared.db" } else { "fs.db" });
    std::fs::copy(source, &db).unwrap();
    let path = db.to_str().unwrap();
    let conn = Connection::open(path).await.unwrap();
    let mut outputs = Vec::with_capacity(statements.len());
    for sql in statements {
        outputs.push(fsqlite_run(&conn, sql, prepared).await);
    }
    drop(conn);
    let reopened = Connection::open(path).await.unwrap();
    let readback = fsqlite_run(&reopened, STAT1, false).await;
    (outputs, readback)
}

/// Every case's mismatches between stock and fsqlite, statement by statement.
async fn divergences(prefix: &str, cases: &[Case]) -> Vec<String> {
    let mut failures = Vec::new();
    for case in cases {
        for prepared in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let source = build_source(dir.path(), prefix);
            let (stock, stock_readback) = stock_case(&source, dir.path(), case.statements);
            let (fsqlite, fs_readback) =
                fsqlite_case(&source, dir.path(), case.statements, prepared).await;
            let mode = if prepared { "prepared" } else { "ad hoc" };
            for ((sql, stock), fsqlite) in case.statements.iter().zip(&stock).zip(&fsqlite) {
                if stock != fsqlite {
                    failures.push(format!(
                        "{} ({mode}): `{sql}`\n  stock:   {stock}\n  fsqlite: {fsqlite}",
                        case.name
                    ));
                }
            }
            if stock_readback != fs_readback {
                failures.push(format!(
                    "{} ({mode}): reopened sqlite_stat1\n  stock:   {stock_readback}\n  fsqlite: {fs_readback}",
                    case.name
                ));
            }
        }
    }
    failures
}

#[test]
fn sqlite_stat1_matches_stock() {
    asupersync::test_utils::run_test(|| async {
        let failures = divergences("", CASES).await;
        assert!(
            failures.is_empty(),
            "{} divergence(s) from stock:\n{}",
            failures.len(),
            failures.join("\n")
        );
    });
}

#[test]
fn utf16_sqlite_stat1_matches_stock() {
    asupersync::test_utils::run_test(|| async {
        let failures = divergences("PRAGMA encoding = 'UTF-16le';", &CASES[..1]).await;
        assert!(
            failures.is_empty(),
            "{} divergence(s) from stock:\n{}",
            failures.len(),
            failures.join("\n")
        );
    });
}

/// Non-vacuity: stock's answers exercise every rule the cases claim to.
#[test]
fn stock_baseline_for_the_cases() {
    let dir = tempfile::tempdir().unwrap();
    let source = build_source(dir.path(), "");
    let (bare, _) = stock_case(&source, dir.path(), CASES[0].statements);
    for expected in [
        "t|t_d|300 43",
        "t|t_b_nocase|300 18 3",
        "t|t_r|300 60",
        "t|t_r_bin|300 20",
        "u|u_p|7 3",
        "u|u_pq|7 3 2",
        "eleven|eleven_v|11 1",
        "m|m_x|10 2",
        "part|NULL|40",
        "w|w|120 1",
        "w3|w3|5 3 1",
        "w4|w4|4 2 1",
    ] {
        assert!(
            bare[1].contains(expected),
            "stock lacks {expected}: {}",
            bare[1]
        );
    }

    let dir = tempfile::tempdir().unwrap();
    let source = build_source(dir.path(), "");
    let (deletes, _) = stock_case(&source, dir.path(), CASES[2].statements);
    assert!(
        deletes[3].contains("M|NULL|7") && !deletes[3].contains("m|other"),
        "{}",
        deletes[3]
    );
    assert!(
        !deletes[7].contains("u|m_x") && !deletes[7].contains("nn|m_x"),
        "{}",
        deletes[7]
    );
    assert!(!deletes[9].contains("gone"), "{}", deletes[9]);

    let dir = tempfile::tempdir().unwrap();
    let source = build_source(dir.path(), "");
    let (drops, _) = stock_case(&source, dir.path(), CASES[3].statements);
    assert!(
        !drops[3].contains("t_d") && drops[3].contains("t|T_D|1 1"),
        "{}",
        drops[3]
    );
    assert!(!drops[5].contains("Mixed_q"), "{}", drops[5]);

    let dir = tempfile::tempdir().unwrap();
    let source = build_source(dir.path(), "");
    let (views, _) = stock_case(&source, dir.path(), CASES[6].statements);
    assert_eq!(views[0], "ok []");
    assert_eq!(views[1], "ok [1]");
    assert!(
        views[4].contains("V|NULL|2") && !views[4].contains("v|NULL|1"),
        "{}",
        views[4]
    );
    assert_eq!(views[5], "ok []");
    assert!(views[9].contains("v|NULL|3"), "{}", views[9]);

    let dir = tempfile::tempdir().unwrap();
    let source = build_source(dir.path(), "");
    let (controls, _) = stock_case(&source, dir.path(), CASES[7].statements);
    assert!(
        controls[..4].iter().all(|out| out.starts_with("error ")),
        "{controls:?}"
    );
}
