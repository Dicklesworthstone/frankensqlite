//! bd-v41ro: a column's declared type is the text SQLite's `sqlite3AddColumn`
//! records from the type as written: the `typetoken` source span (spacing,
//! comments and size arguments as written), a trailing `ALWAYS` / `GENERATED`
//! cut from 16 or more bytes, a standard name (`ANY BLOB INT INTEGER REAL
//! TEXT`) in its canonical upper case whatever its case or quoting, and other
//! quoted text dequoted. `PRAGMA table_xinfo`, a view's column types and ALTER
//! TABLE ADD COLUMN report it. The column's affinity is
//! `sqlite3AffinityType` of that text (no type at all is BLOB, an empty one
//! NUMERIC, case folded ASCII only); only a standard name (`eCType`), not text
//! that dequotes to one, is a STRICT type or makes an INTEGER PRIMARY KEY the
//! rowid. `GENERATED` and `ALWAYS` are type words unless `GENERATED ALWAYS AS`
//! follows.
//!
//! Every check runs on FrankenSQLite and on the bundled stock SQLite, in
//! memory and in files reopened after the schema is built (where rows written
//! and tables made after the reopen take their affinity, STRICT type and rowid
//! alias from the schema read back), and a file FrankenSQLite wrote must read
//! the same in stock as stock's own. Stock's answer is pinned for the rows a
//! naive implementation gets wrong (written text kept verbatim, or the parsed
//! structure re-rendered, or ALWAYS always cut, or the affinity taken from the
//! parsed name), so neither a wrong engine nor a moved oracle passes.
//! Local-only target (no CI allowlist).

use fsqlite_core::connection::Connection;
use fsqlite_types::value::SqliteValue;
use rusqlite::types::ValueRef;

const TABLES: &[&str] = &[
    "CREATE TABLE t(a integer, b Int, c \"INTEGER\", d 'text', e [Real] , f `blob`, g any, \
     h INTEGER  , i int  eger, j \"VARCHAR\"(5), k 'it''s'(3), l \"a\"b, m VARCHAR ( 3 ), \
     n DECIMAL(10,2), o NUMERIC(+1, -2), p DOUBLE   PRECISION, q INT/*c*/EGER, \
     r \"My Type\"(5), s TEXT/*INT*/, u VARCHAR(255), v \"x\"\"y\", \
     w INT GENERATED ALWAYS AS (1), x2 VERYLONGTYPEALWAYS, \
     y2 FOOBARBAZQUXALWAYS GENERATED ALWAYS AS (2), z2 INT ALWAYS AS (3), \
     aa GENERATED ALWAYS AS (4), bb \"\" , cc \"a\", dd [x y](1,2), \
     ee DECIMAL(10,2)GENERATED ALWAYS AS (5), ff TEXT\n  -- trailing comment\n  , \
     gg TEXT /* c */ NOT NULL, hh NUM(1  ,   2  ) , jj FLOAT(1.5e3))",
    "CREATE TABLE t2(a ABCDEFGHIJALWAYS, b ABCDEFGHIALWAYS, c ABCDEFGHIJ ALWAYS, \
     d XYGENERATEDALWAYS, e X GENERATEDALWAYS, f X  GENERATED\tALWAYS AS (1), \
     g INT GENERATED/*c*/ALWAYS AS (2), h XGENERATED always AS (3), l `a``b`, \
     m TEXT  /* c */ , o ' INT', p INTEGER(5), q [INTEGER](5), r xINTEGER)",
    "CREATE VIEW v AS SELECT a, d, m, n, r, u, x2 FROM t",
    "ALTER TABLE t2 ADD COLUMN x1 DECIMAL( 4 ,1 )",
    "ALTER TABLE t2 ADD COLUMN x2 integer",
    "ALTER TABLE t2 ADD COLUMN x3 'Text'",
    "ALTER TABLE t2 ADD COLUMN x4 \"My Type\"(9)",
    "CREATE TABLE s(a integer, b \"TEXT\", c 'real', d any, e Int, f [BLOB]) STRICT",
    "CREATE TABLE af(a \"\", b '', c \"x\"INT, d \u{131}nteger, e X GENERATED ALWAYS, \
     f X GENERATED, g X GENERATED ALWAYS (5), h GENERATED (5), i GENERATED AS (7), \
     j INT GENERATED ALWAYS AS (8) STORED)",
    AF_ROW,
    "CREATE TABLE ctas AS SELECT a, b, c, d, e, f, g, h FROM af",
    "CREATE TABLE ga(a INTEGER GENERATED ALWAYS PRIMARY KEY, b)",
    "INSERT INTO ga VALUES(10, 'x')",
    "CREATE TABLE gb(a INTEGER GENERATED ALWAYS PRIMARY KEY AUTOINCREMENT, b)",
    "INSERT INTO gb VALUES(10, 'x')",
    "CREATE TABLE gf(a INT, b INT CONSTRAINT k GENERATED ALWAYS AS (a) VIRTUAL)",
    "CREATE TABLE s7(a INTEGER GENERATED ALWAYS) STRICT",
    "INSERT INTO s7 VALUES('30')",
    "CREATE TABLE s10(a [integer] PRIMARY KEY AUTOINCREMENT, b)",
];

/// '12' is stored as an integer under NUMERIC affinity, as text under BLOB.
const AF_ROW: &str = "INSERT INTO af(a, b, c, d, e, f, g, h) \
                      VALUES('12', '12', '12.0', '12.0', '12', '12', '12', '12')";

/// Statements stock refuses, with the start of its message.
const REFUSALS: &[(&str, &str)] = &[
    (
        "CREATE TABLE s2(a VARCHAR ( 3 )) STRICT",
        "unknown datatype",
    ),
    ("CREATE TABLE s3(a INT/*c*/EGER) STRICT", "unknown datatype"),
    (
        "CREATE TABLE s4(a \"My Type\"(5)) STRICT",
        "unknown datatype",
    ),
    (
        "CREATE TABLE s5(a \"INTEGER\"(5)) STRICT",
        "unknown datatype",
    ),
    ("CREATE TABLE s6(a 'TEXT'x) STRICT", "unknown datatype"),
    (
        "CREATE TABLE s8(a INTEGER(5) PRIMARY KEY AUTOINCREMENT, b)",
        "AUTOINCREMENT is only allowed",
    ),
    (
        "CREATE TABLE s9(a \"INTEGER\"(5) PRIMARY KEY AUTOINCREMENT, b)",
        "AUTOINCREMENT is only allowed",
    ),
    (
        "CREATE TABLE gc(a X(5) GENERATED ALWAYS)",
        "near \")\": syntax error",
    ),
    (
        "CREATE TABLE gd(a INT NOT NULL GENERATED (1))",
        "near \"(\": syntax error",
    ),
    (
        "CREATE TABLE ge(a INT NOT NULL GENERATED ALWAYS (1))",
        "near \"(\": syntax error",
    ),
];

/// Run on the reopened files only: the rows and the table they make take
/// their affinity, STRICT type and rowid alias from the schema read back.
const AFTER_REOPEN: &[&str] = &[
    AF_ROW,
    "INSERT INTO ga VALUES(20, 'y')",
    "INSERT INTO s7 VALUES('31')",
    "CREATE TABLE ctas2 AS SELECT a, b, c, d, e, f, g, h FROM af",
];

/// `name|type|hidden` rows of each table or view the checks read, and the
/// rows of the queries.
const READS: &[&str] = &[
    "PRAGMA table_xinfo(t)",
    "PRAGMA table_xinfo(t2)",
    "PRAGMA table_xinfo(s)",
    "PRAGMA table_info(v)",
    "PRAGMA table_xinfo(af)",
    "PRAGMA table_info(ctas)",
    "PRAGMA table_xinfo(gf)",
    "PRAGMA table_xinfo(s7)",
    AF_TYPES,
    GA_ALIAS,
    GB_ALIAS,
    S7_TYPES,
];

/// Read on the reopened files after `AFTER_REOPEN`.
const REOPEN_READS: &[&str] = &["PRAGMA table_info(ctas2)"];

const AF_TYPES: &str = "SELECT DISTINCT typeof(a), typeof(b), typeof(c), typeof(d), typeof(e), \
                        typeof(f), typeof(g), typeof(h), i, j FROM af";
const GA_ALIAS: &str = "SELECT DISTINCT rowid = a FROM ga";
const GB_ALIAS: &str = "SELECT DISTINCT rowid = a FROM gb";
const S7_TYPES: &str = "SELECT DISTINCT typeof(a) FROM s7";

/// Stock's whole answer to a query whose rows a naive implementation gets
/// wrong: '12' kept as text under an empty or a dotless-i type, rowid not the
/// `INTEGER GENERATED ALWAYS` primary key, '30' not converted for a STRICT
/// INTEGER column.
const PINNED_ROWS: &[(&str, &str)] = &[
    (
        AF_TYPES,
        "integer|integer|integer|integer|integer|integer|integer|integer|7|8",
    ),
    (GA_ALIAS, "1"),
    (GB_ALIAS, "1"),
    (S7_TYPES, "integer"),
];

/// Stock's declared type for columns a naive implementation misreports.
const PINNED: &[(&str, &str)] = &[
    ("t.a", "INTEGER"),
    ("t.d", "TEXT"),
    ("t.e", "REAL"),
    ("t.m", "VARCHAR ( 3 )"),
    ("t.n", "DECIMAL(10,2)"),
    ("t.q", "INT/*c*/EGER"),
    ("t.r", "My Type"),
    ("t.u", "VARCHAR(255)"),
    ("t.v", "x\"y"),
    ("t.k", "it's"),
    ("t.w", "INT"),
    ("t.x2", "VERYLONGTYPE"),
    ("t.y2", "FOOBARBAZQUXALWAYS"),
    ("t.z2", "INT ALWAYS"),
    ("t.aa", ""),
    ("t.dd", "x y](1,2"),
    ("t.ee", "DECIMAL(10,2)"),
    ("t.gg", "TEXT"),
    ("t2.b", "ABCDEFGHIALWAYS"),
    ("t2.d", "XY"),
    ("t2.g", "INT GENERATED/*c*/"),
    ("t2.h", "X"),
    ("t2.o", " INT"),
    ("t2.q", "INTEGER](5"),
    ("t2.x1", "DECIMAL( 4 ,1 )"),
    ("t2.x2", "INTEGER"),
    ("t2.x3", "TEXT"),
    ("t2.x4", "My Type"),
    ("s.a", "INTEGER"),
    ("s.c", "REAL"),
    ("s.f", "BLOB"),
    ("v.m", "VARCHAR ( 3 )"),
    ("v.r", "My Type"),
    ("af.a", ""),
    ("af.c", "x"),
    ("af.d", "\u{131}nteger"),
    ("af.e", "X"),
    ("af.f", "X GENERATED"),
    ("af.g", "X GENERATED ALWAYS (5)"),
    ("af.h", "GENERATED (5)"),
    ("af.i", "GENERATED"),
    ("af.j", "INT"),
    ("ctas.a", "NUM"),
    ("ctas.c", "NUM"),
    ("ctas.d", "NUM"),
    ("ctas2.a", "NUM"),
    ("ctas2.c", "NUM"),
    ("ctas2.d", "NUM"),
    ("gf.b", "INT"),
    ("s7.a", "INTEGER"),
];

fn frank_text(value: &SqliteValue) -> String {
    match value {
        SqliteValue::Null => "NULL".to_owned(),
        SqliteValue::Integer(n) => n.to_string(),
        SqliteValue::Float(f) => format!("{f}"),
        SqliteValue::Text(s) => s.to_string(),
        SqliteValue::Blob(b) => format!("{b:?}"),
    }
}

fn stock_text(value: ValueRef<'_>) -> String {
    match value {
        ValueRef::Null => "NULL".to_owned(),
        ValueRef::Integer(n) => n.to_string(),
        ValueRef::Real(f) => format!("{f}"),
        ValueRef::Text(t) => String::from_utf8_lossy(t).into_owned(),
        ValueRef::Blob(b) => format!("{b:?}"),
    }
}

/// `name|type|hidden` of a `table_xinfo` row; `name|type` of a `table_info`
/// row; every field of a query's row.
fn row_text(sql: &str, fields: &[String]) -> String {
    if !sql.starts_with("PRAGMA") {
        return fields.join("|");
    }
    match fields {
        [_, name, declared, _, _, _, hidden] => format!("{name}|{declared}|{hidden}"),
        [_, name, declared, ..] => format!("{name}|{declared}"),
        _ => format!("unexpected row {fields:?}"),
    }
}

async fn frank_read(conn: &Connection, sql: &str) -> Vec<String> {
    match conn.query(sql).await {
        Ok(rows) => rows
            .iter()
            .map(|row| {
                row_text(
                    sql,
                    &row.values().iter().map(frank_text).collect::<Vec<_>>(),
                )
            })
            .collect(),
        Err(error) => vec![format!("ERR {error}")],
    }
}

fn stock_message(error: rusqlite::Error) -> String {
    match error {
        rusqlite::Error::SqliteFailure(_, Some(message))
        | rusqlite::Error::SqlInputError { msg: message, .. } => message,
        other => other.to_string(),
    }
}

fn stock_read(conn: &rusqlite::Connection, sql: &str) -> Vec<String> {
    let read = || -> rusqlite::Result<Vec<String>> {
        let mut statement = conn.prepare(sql)?;
        let columns = statement.column_count();
        let mut rows = statement.query([])?;
        let mut out = Vec::new();
        while let Some(row) = rows.next()? {
            let mut fields = Vec::with_capacity(columns);
            for index in 0..columns {
                fields.push(stock_text(row.get_ref(index)?));
            }
            out.push(row_text(sql, &fields));
        }
        Ok(out)
    };
    read().unwrap_or_else(|error| vec![format!("ERR {}", stock_message(error))])
}

async fn frank_execute(conn: &Connection, sql: &str) -> String {
    match conn.execute(sql).await {
        Ok(_) => "ok".to_owned(),
        Err(error) => format!("ERR {error}"),
    }
}

fn stock_execute(conn: &rusqlite::Connection, sql: &str) -> String {
    conn.execute_batch(sql).map_or_else(
        |error| format!("ERR {}", stock_message(error)),
        |()| "ok".to_owned(),
    )
}

/// Runs statements on both engines; every statement's outcome must agree.
async fn run(
    frank: &Connection,
    stock: &rusqlite::Connection,
    label: &str,
    statements: &[&str],
    mismatches: &mut Vec<String>,
) {
    for sql in statements {
        let expected = stock_execute(stock, sql);
        let actual = frank_execute(frank, sql).await;
        if actual != expected {
            mismatches.push(format!(
                "[{label}] {sql}\n  frank: {actual}\n  stock: {expected}"
            ));
        }
    }
}

/// Builds the schema on both engines, and checks stock still refuses the
/// refusals with the pinned message.
async fn build(
    frank: &Connection,
    stock: &rusqlite::Connection,
    label: &str,
    mismatches: &mut Vec<String>,
) {
    run(frank, stock, label, TABLES, mismatches).await;
    for (sql, message) in REFUSALS {
        let expected = stock_execute(stock, sql);
        let actual = frank_execute(frank, sql).await;
        if actual != expected {
            mismatches.push(format!(
                "[{label}] {sql}\n  frank: {actual}\n  stock: {expected}"
            ));
        }
        if !expected
            .strip_prefix("ERR ")
            .is_some_and(|text| text.starts_with(message))
        {
            mismatches.push(format!(
                "[{label}] stock no longer refuses {sql} with {message:?}: {expected}"
            ));
        }
    }
}

/// Compares every read; checks the pinned declared types and rows in stock's
/// answer.
async fn compare(
    frank: &Connection,
    stock: &rusqlite::Connection,
    label: &str,
    reads: &[&str],
    mismatches: &mut Vec<String>,
) {
    for sql in reads {
        let expected = stock_read(stock, sql);
        let actual = frank_read(frank, sql).await;
        if actual != expected {
            mismatches.push(format!(
                "[{label}] {sql}\n  frank: {}\n  stock: {}",
                actual.join("  ;  "),
                expected.join("  ;  ")
            ));
        }
        if let Some((_, pinned)) = PINNED_ROWS.iter().find(|(read, _)| read == sql)
            && expected != [*pinned]
        {
            mismatches.push(format!(
                "[{label}] stock's answer to {sql} moved: {expected:?}, pinned {pinned:?}"
            ));
        }
        if !sql.starts_with("PRAGMA") {
            continue;
        }
        let object = sql
            .trim_end_matches(')')
            .rsplit('(')
            .next()
            .unwrap_or_default();
        for (column, pinned) in PINNED {
            let Some((pin_object, pin_column)) = column.split_once('.') else {
                continue;
            };
            if pin_object != object {
                continue;
            }
            let declared = expected.iter().find_map(|row| {
                let mut fields = row.split('|');
                (fields.next() == Some(pin_column))
                    .then(|| fields.next().unwrap_or_default().to_owned())
            });
            if declared.as_deref() != Some(*pinned) {
                mismatches.push(format!(
                    "[{label}] stock's declared type of {column} moved: {declared:?}, pinned {pinned:?}"
                ));
            }
        }
    }
}

#[test]
fn declared_types_match_stock() {
    asupersync::test_utils::run_test(|| async {
        let mut mismatches = Vec::new();

        let frank = Connection::open(":memory:").await.expect("open frank");
        let stock = rusqlite::Connection::open_in_memory().expect("open stock");
        build(&frank, &stock, "memory", &mut mismatches).await;
        compare(&frank, &stock, "memory", READS, &mut mismatches).await;

        let dir = tempfile::tempdir().expect("tempdir");
        let frank_path = dir.path().join("frank.db");
        let stock_path = dir.path().join("stock.db");
        let frank_name = frank_path.to_str().expect("utf-8 path");
        {
            let frank = Connection::open(frank_name).await.expect("open frank file");
            let stock = rusqlite::Connection::open(&stock_path).expect("open stock file");
            build(&frank, &stock, "file", &mut mismatches).await;
            compare(&frank, &stock, "file", READS, &mut mismatches).await;
        }
        // The schema read back from the files.
        let frank = Connection::open(frank_name)
            .await
            .expect("reopen frank file");
        let stock = rusqlite::Connection::open(&stock_path).expect("reopen stock file");
        compare(&frank, &stock, "reopened", READS, &mut mismatches).await;
        run(&frank, &stock, "reopened", AFTER_REOPEN, &mut mismatches).await;
        compare(&frank, &stock, "after reopen", READS, &mut mismatches).await;
        compare(
            &frank,
            &stock,
            "after reopen",
            REOPEN_READS,
            &mut mismatches,
        )
        .await;
        drop(frank);
        // The file FrankenSQLite wrote reads in stock as stock's own does.
        let frank_in_stock =
            rusqlite::Connection::open(&frank_path).expect("open frank.db in stock");
        for sql in READS.iter().chain(REOPEN_READS) {
            let expected = stock_read(&stock, sql);
            let actual = stock_read(&frank_in_stock, sql);
            if actual != expected {
                mismatches.push(format!(
                    "[frank.db read by stock] {sql}\n  frank.db: {}\n  stock.db: {}",
                    actual.join("  ;  "),
                    expected.join("  ;  ")
                ));
            }
        }

        assert!(
            mismatches.is_empty(),
            "{} mismatch(es)\n{}",
            mismatches.len(),
            mismatches.join("\n")
        );
    });
}
