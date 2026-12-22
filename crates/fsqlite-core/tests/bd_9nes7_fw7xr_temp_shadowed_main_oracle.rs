//! bd-9nes7 and bd-fw7xr: a main table shadowed by a same-named TEMP table.
//!
//! bd-9nes7: a statement naming the shadowed table as `main.<name>` ran with
//! a default cursor layout, because the per-root cursor metadata was built
//! from the connection schema, which holds the TEMP table under that name.
//! A column after a VIRTUAL generated column read NULL (so an UPDATE keyed on
//! it changed nothing), NOCASE-index and WITHOUT ROWID DESC-key seeks found
//! nothing, an ALTER TABLE ADD COLUMN default read NULL, a rowid collision
//! was labelled "PRIMARY KEY constraint failed", and an INSERT into the
//! WITHOUT ROWID DESC table stored its row out of key order (stock, reading
//! the file: "row not in PRIMARY KEY order for wd"). Every statement must
//! match stock (rusqlite's bundled SQLite 3.54.1) in memory and in a file,
//! and stock must read the same rows, catalog and integrity from both files.
//! The control runs the same statements with no TEMP table; the base code
//! already passed it.
//!
//! bd-fw7xr: VACUUM, VACUUM INTO and the PRAGMA rekey image conversion
//! rebuilt the main image from that same schema. They wrote every TEMP table
//! into the main database, and a same-shape shadow replaced the main table's
//! durable rows with the TEMP rows while integrity_check stayed "ok". A
//! spill-sized TEMP table made the rebuild fail "database disk image is
//! malformed". The rebuild now covers exactly the tables main owns.
//! `vacuum_rebuilds_only_main` compares VACUUM INTO, VACUUM main INTO, VACUUM
//! and VACUUM main with stock, with a same-shape shadow, a non-shadowing TEMP
//! table with an index and a trigger, a TEMP view, temp_store=FILE and, in
//! one variant, a 6 MB TEMP table: every statement's outcome and stock's
//! reading of every output file must match.
//!
//! When the shadowed table has an index of its own, stock is no oracle: its
//! VACUUM replays the index DDL, whose unqualified table name the TEMP table
//! captures, so VACUUM fails "index t_v already exists" and VACUUM INTO
//! writes an image without the index. `vacuum_of_an_indexed_shadowed_table`
//! checks fsqlite's images directly, through stock. The rekey test has no
//! stock counterpart either: it converts the database to encrypted and back
//! with the TEMP tables present, then stock reads the plaintext file.
//!
//! Local-only: no CI workflow runs fsqlite-core integration targets.

use std::path::Path;

use fsqlite_core::connection::Connection;
use fsqlite_types::value::SqliteValue;
use rusqlite::types::ValueRef;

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
fn outcome(rows: &Rows) -> String {
    match rows {
        Ok(rows) if rows.is_empty() => "ok".to_owned(),
        Ok(rows) => format!(
            "ok[{}]",
            rows.iter()
                .map(|row| row.join(":"))
                .collect::<Vec<_>>()
                .join(";")
        ),
        Err(message) => format!("err:{message}"),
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

/// Stock's outcome for each statement, read from the database file at `path`.
fn stock_read(path: &Path, statements: &[&str]) -> Vec<String> {
    let conn = rusqlite::Connection::open(path).unwrap();
    statements
        .iter()
        .map(|sql| outcome(&stock_rows(&conn, sql)))
        .collect()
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

async fn fsqlite_rows(conn: &Connection, sql: &str) -> Rows {
    let head = sql.trim_start().to_ascii_uppercase();
    let result = if head.starts_with("SELECT") || head.starts_with("PRAGMA") {
        conn.query(sql).await.map(|rows| {
            rows.iter()
                .map(|row| row.values().iter().map(render_f).collect())
                .collect()
        })
    } else {
        conn.execute(sql).await.map(|_| Vec::new())
    };
    result.map_err(|error| fsqlite_message(&error, sql))
}

async fn fsqlite_setup(conn: &Connection, statements: &[&str]) {
    for sql in statements {
        if let Err(message) = fsqlite_rows(conn, sql).await {
            panic!("fsqlite setup `{sql}`: {message}");
        }
    }
}

fn stock_setup(conn: &rusqlite::Connection, statements: &[&str]) {
    for sql in statements {
        conn.execute_batch(sql)
            .unwrap_or_else(|error| panic!("stock setup `{sql}`: {error}"));
    }
}

/// Appends one line per statement whose outcomes differ.
fn compare(
    label: &str,
    statements: &[&str],
    fsqlite: &[String],
    stock: &[String],
    diffs: &mut Vec<String>,
) {
    assert_eq!(
        fsqlite.len(),
        statements.len(),
        "{label}: fsqlite outcome count"
    );
    assert_eq!(
        stock.len(),
        statements.len(),
        "{label}: stock outcome count"
    );
    for ((sql, actual), expected) in statements.iter().zip(fsqlite).zip(stock) {
        if actual != expected {
            diffs.push(format!(
                "{label} `{sql}`:\n  fsqlite={actual}\n  stock  ={expected}"
            ));
        }
    }
}

fn outcome_of<'a>(statements: &[&str], outcomes: &'a [String], sql: &str) -> &'a str {
    let index = statements
        .iter()
        .position(|candidate| *candidate == sql)
        .unwrap_or_else(|| panic!("no statement `{sql}`"));
    &outcomes[index]
}

fn assert_no_divergence(diffs: &[String]) {
    assert!(
        diffs.is_empty(),
        "{} divergence(s):\n{}",
        diffs.len(),
        diffs.join("\n")
    );
}

/// Main tables whose cursor layout differs from the default: a VIRTUAL
/// generated column, a NOCASE index, a WITHOUT ROWID table with a DESC key, a
/// REAL column with an index, a DESC index, an ALTER TABLE ADD COLUMN default
/// (read from short records), an INTEGER PRIMARY KEY that is not the first
/// column, and AUTOINCREMENT.
const LAYOUT_SETUP: &[&str] = &[
    "CREATE TABLE g(a INT, b INT GENERATED ALWAYS AS (a * 10) VIRTUAL, c TEXT)",
    "INSERT INTO g(a, c) VALUES (1, 'g1'), (2, 'g2')",
    "CREATE TABLE n(id INTEGER PRIMARY KEY, s TEXT)",
    "CREATE INDEX n_s ON n(s COLLATE NOCASE)",
    "INSERT INTO n VALUES (1, 'Apple'), (2, 'banana'), (3, 'CHERRY')",
    "CREATE TABLE wd(a INT, b TEXT, PRIMARY KEY(a DESC)) WITHOUT ROWID",
    "INSERT INTO wd VALUES (1, 'one'), (3, 'three'), (2, 'two')",
    "CREATE TABLE re(id INTEGER PRIMARY KEY, x REAL)",
    "CREATE INDEX re_x ON re(x)",
    "INSERT INTO re VALUES (1, 2.0), (2, 1.0), (3, 3.0)",
    "CREATE TABLE dd(id INTEGER PRIMARY KEY, k INT)",
    "CREATE INDEX dd_k ON dd(k DESC)",
    "INSERT INTO dd VALUES (1, 10), (2, 30), (3, 20)",
    "CREATE TABLE df(id INTEGER PRIMARY KEY, s TEXT)",
    "INSERT INTO df VALUES (1, 'x')",
    "ALTER TABLE df ADD COLUMN n INT DEFAULT 7",
    "CREATE TABLE ip(a TEXT, id INTEGER PRIMARY KEY, b TEXT NOT NULL)",
    "INSERT INTO ip VALUES ('a1', 5, 'b1'), ('a2', 9, 'b2')",
    "CREATE TABLE ai(id INTEGER PRIMARY KEY AUTOINCREMENT, v TEXT)",
    "INSERT INTO ai(v) VALUES ('a'), ('b')",
];

/// A TEMP table named after each main table, with another shape. `temp.ip`
/// has its INTEGER PRIMARY KEY first and `temp.ai` its own AUTOINCREMENT, so a
/// rowid alias or sequence looked up by name would describe the wrong table.
const SHADOWS: &[&str] = &[
    "CREATE TEMP TABLE g(z TEXT)",
    "INSERT INTO temp.g VALUES ('tg')",
    "CREATE TEMP TABLE n(z TEXT)",
    "INSERT INTO temp.n VALUES ('tn')",
    "CREATE TEMP TABLE wd(z TEXT)",
    "INSERT INTO temp.wd VALUES ('twd')",
    "CREATE TEMP TABLE re(z TEXT, x REAL)",
    "INSERT INTO temp.re VALUES ('tre', 4.0)",
    "CREATE TEMP TABLE dd(z TEXT)",
    "INSERT INTO temp.dd VALUES ('tdd')",
    "CREATE TEMP TABLE df(z TEXT)",
    "INSERT INTO temp.df VALUES ('tdf')",
    "CREATE TEMP TABLE ip(id INTEGER PRIMARY KEY, z TEXT)",
    "INSERT INTO temp.ip VALUES (1, 'tip')",
    "CREATE TEMP TABLE ai(id INTEGER PRIMARY KEY AUTOINCREMENT, w TEXT)",
    "INSERT INTO temp.ai(w) VALUES ('tai')",
];

const LAYOUT_STATEMENTS: &[&str] = &[
    "SELECT * FROM main.g ORDER BY a",
    "SELECT b, c FROM main.g WHERE a = 2",
    "UPDATE main.g SET a = a + 100 WHERE c = 'g1'",
    "INSERT INTO main.g(a, c) VALUES (3, 'g3')",
    "SELECT * FROM main.g ORDER BY a",
    "SELECT id FROM main.n WHERE s = 'apple' COLLATE NOCASE",
    "SELECT s FROM main.n WHERE s >= 'b' COLLATE NOCASE ORDER BY s COLLATE NOCASE",
    "INSERT INTO main.n VALUES (4, 'apricot')",
    "SELECT id FROM main.n WHERE s = 'APRICOT' COLLATE NOCASE",
    "SELECT * FROM main.wd",
    "SELECT b FROM main.wd WHERE a = 2",
    "SELECT a FROM main.wd WHERE a > 1",
    "INSERT INTO main.wd VALUES (4, 'four')",
    "DELETE FROM main.wd WHERE a = 3",
    "SELECT * FROM main.wd",
    "SELECT x, typeof(x) FROM main.re WHERE x >= 2 ORDER BY x",
    "SELECT id, x, typeof(x) FROM main.re ORDER BY id",
    "SELECT k FROM main.dd WHERE k > 15 ORDER BY k DESC",
    "SELECT * FROM main.df ORDER BY id",
    "INSERT INTO main.df(id, s) VALUES (2, 'y')",
    "SELECT * FROM main.df ORDER BY id",
    "SELECT rowid, * FROM main.ip ORDER BY id",
    "SELECT a FROM main.ip WHERE id = 9",
    "INSERT INTO main.ip(a, b) VALUES ('a3', 'b3')",
    "INSERT INTO main.ip VALUES ('dup', 5, 'b')",
    "INSERT INTO main.ip(a) VALUES ('nn')",
    "SELECT rowid, * FROM main.ip ORDER BY id",
    "INSERT INTO main.ai(v) VALUES ('c')",
    "DELETE FROM main.ai WHERE v = 'c'",
    "INSERT INTO main.ai(v) VALUES ('d')",
    "SELECT * FROM main.ai ORDER BY id",
    "SELECT name, seq FROM main.sqlite_sequence ORDER BY name",
    "SELECT * FROM g",
    "SELECT * FROM ip",
    "SELECT * FROM ai",
    "PRAGMA main.integrity_check",
];

/// Stock's reading of a layout database file.
const LAYOUT_READ: &[&str] = &[
    "SELECT type, name, tbl_name, sql FROM sqlite_master ORDER BY type, name",
    "SELECT * FROM g ORDER BY 1, 2",
    "SELECT * FROM n ORDER BY 1, 2",
    "SELECT * FROM wd ORDER BY 1, 2",
    "SELECT * FROM re ORDER BY 1, 2",
    "SELECT * FROM dd ORDER BY 1, 2",
    "SELECT * FROM df ORDER BY 1, 2",
    "SELECT * FROM ip ORDER BY 1, 2",
    "SELECT * FROM ai ORDER BY 1, 2",
    "SELECT name, seq FROM sqlite_sequence ORDER BY name",
    "PRAGMA integrity_check",
];

fn layout_statements(shadowed: bool) -> Vec<&'static str> {
    let mut setup = LAYOUT_SETUP.to_vec();
    if shadowed {
        setup.extend_from_slice(SHADOWS);
    }
    setup
}

fn stock_layout(conn: &rusqlite::Connection, shadowed: bool) -> Vec<String> {
    stock_setup(conn, &layout_statements(shadowed));
    LAYOUT_STATEMENTS
        .iter()
        .map(|sql| outcome(&stock_rows(conn, sql)))
        .collect()
}

async fn fsqlite_layout(target: &str, shadowed: bool) -> Vec<String> {
    let conn = Connection::open(target).await.unwrap();
    fsqlite_setup(&conn, &layout_statements(shadowed)).await;
    let mut out = Vec::new();
    for sql in LAYOUT_STATEMENTS {
        out.push(outcome(&fsqlite_rows(&conn, sql).await));
    }
    conn.close().await.unwrap();
    out
}

#[test]
fn shadowed_main_tables_keep_their_own_cursor_layout() {
    asupersync::test_utils::run_test(|| async {
        let mut diffs = Vec::new();
        for shadowed in [false, true] {
            for file in [false, true] {
                let label = format!(
                    "{} {}",
                    if shadowed { "shadowed" } else { "control" },
                    if file { "file" } else { "memory" }
                );
                let dir = tempfile::tempdir().unwrap();
                let stock_path = dir.path().join("stock.db");
                let frank_path = dir.path().join("frank.db");
                let stock_conn = if file {
                    rusqlite::Connection::open(&stock_path).unwrap()
                } else {
                    rusqlite::Connection::open_in_memory().unwrap()
                };
                let expected = stock_layout(&stock_conn, shadowed);
                drop(stock_conn);
                if shadowed {
                    // Non-vacuity: stock answers from the main tables.
                    for (sql, pinned) in [
                        ("SELECT b, c FROM main.g WHERE a = 2", "ok[20:g2]"),
                        (
                            "SELECT id FROM main.n WHERE s = 'apple' COLLATE NOCASE",
                            "ok[1]",
                        ),
                        ("SELECT b FROM main.wd WHERE a = 2", "ok[two]"),
                        ("SELECT * FROM main.df ORDER BY id", "ok[1:x:7]"),
                        (
                            "INSERT INTO main.ip VALUES ('dup', 5, 'b')",
                            "err:UNIQUE constraint failed: ip.id",
                        ),
                        ("PRAGMA main.integrity_check", "ok[ok]"),
                    ] {
                        assert_eq!(
                            outcome_of(LAYOUT_STATEMENTS, &expected, sql),
                            pinned,
                            "stock {label} `{sql}`"
                        );
                    }
                }
                let target = if file {
                    frank_path.to_str().unwrap().to_owned()
                } else {
                    ":memory:".to_owned()
                };
                let actual = fsqlite_layout(&target, shadowed).await;
                compare(&label, LAYOUT_STATEMENTS, &actual, &expected, &mut diffs);
                if file {
                    compare(
                        &format!("{label} stock read"),
                        LAYOUT_READ,
                        &stock_read(&frank_path, LAYOUT_READ),
                        &stock_read(&stock_path, LAYOUT_READ),
                        &mut diffs,
                    );
                }
            }
        }
        assert_no_divergence(&diffs);
    });
}

/// Main objects: `t`, shadowed below and without an index of its own (stock's
/// VACUUM handles that), `keep` with an index, and a view over `t`.
const VACUUM_MAIN: &[&str] = &[
    "PRAGMA temp_store = FILE",
    "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)",
    "INSERT INTO t VALUES (1, 'm1'), (2, 'm2')",
    "CREATE TABLE keep(k TEXT)",
    "CREATE INDEX keep_k ON keep(k)",
    "INSERT INTO keep VALUES ('k')",
    "CREATE VIEW mv AS SELECT v FROM t",
];

/// TEMP objects: a same-shape shadow of `t` (the silent row replacement) with
/// an index, a non-shadowing table with a trigger, and a view.
const VACUUM_TEMP: &[&str] = &[
    "CREATE TEMP TABLE t(id INTEGER PRIMARY KEY, v TEXT)",
    "INSERT INTO temp.t VALUES (1, 't1'), (7, 't7')",
    "CREATE INDEX temp.tt_v ON t(v)",
    "CREATE TEMP TABLE x(a INT, b TEXT)",
    "CREATE TRIGGER temp.x_up AFTER INSERT ON x BEGIN \
     UPDATE x SET b = upper(b) WHERE rowid = new.rowid; END",
    "INSERT INTO temp.x VALUES (1, 'x1')",
    "CREATE TEMP VIEW tv AS SELECT a, b FROM x",
];

/// A TEMP table of about 6 MB, past any in-memory page budget.
const BIG_TEMP: &[&str] = &[
    "CREATE TEMP TABLE big(id INTEGER PRIMARY KEY, pad BLOB)",
    "INSERT INTO temp.big SELECT i, zeroblob(4000) FROM (WITH RECURSIVE s(i) AS \
     (SELECT 1 UNION ALL SELECT i + 1 FROM s WHERE i < 1500) SELECT i FROM s)",
];

/// `@D@` stands for the database's directory.
const VACUUM_STATEMENTS: &[&str] = &[
    "VACUUM INTO '@D@/into1.db'",
    "VACUUM main INTO '@D@/into2.db'",
    "VACUUM",
    "SELECT * FROM main.t ORDER BY id",
    "SELECT * FROM temp.t ORDER BY id",
    "SELECT * FROM t ORDER BY id",
    "SELECT v FROM t WHERE v = 't7'",
    "SELECT * FROM x ORDER BY a",
    "SELECT * FROM tv ORDER BY a",
    "SELECT * FROM mv ORDER BY v",
    "SELECT type, name, tbl_name, sql FROM main.sqlite_master ORDER BY type, name",
    "SELECT type, name, tbl_name FROM temp.sqlite_master ORDER BY type, name",
    "PRAGMA main.integrity_check",
    "INSERT INTO main.t VALUES (3, 'm3')",
    "INSERT INTO x VALUES (3, 'x3')",
    "VACUUM main",
    "SELECT * FROM main.t ORDER BY id",
    "SELECT * FROM t ORDER BY id",
    "SELECT * FROM x ORDER BY a",
    "SELECT type, name, tbl_name, sql FROM main.sqlite_master ORDER BY type, name",
    "PRAGMA main.integrity_check",
];

const BIG_STATEMENTS: &[&str] = &["SELECT count(*), sum(length(pad)) FROM big"];

/// Stock's reading of a database file the VACUUM tests wrote.
const MAIN_READ: &[&str] = &[
    "SELECT type, name, tbl_name, sql FROM sqlite_master ORDER BY type, name",
    "SELECT * FROM t ORDER BY id",
    "SELECT * FROM keep",
    "SELECT * FROM mv ORDER BY v",
    "PRAGMA integrity_check",
];

const MAIN_CATALOG: &str = "ok[index:keep_k:keep:CREATE INDEX keep_k ON keep(k);\
    table:keep:keep:CREATE TABLE keep(k TEXT);\
    table:t:t:CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);\
    view:mv:mv:CREATE VIEW mv AS SELECT v FROM t]";

fn vacuum_setup(big: bool) -> Vec<&'static str> {
    let mut setup = VACUUM_MAIN.to_vec();
    setup.extend_from_slice(VACUUM_TEMP);
    if big {
        setup.extend_from_slice(BIG_TEMP);
    }
    setup
}

fn vacuum_statements(big: bool) -> Vec<&'static str> {
    let mut statements = VACUUM_STATEMENTS.to_vec();
    if big {
        statements.extend_from_slice(BIG_STATEMENTS);
    }
    statements
}

fn stock_vacuum(dir: &Path, big: bool) -> Vec<String> {
    let conn = rusqlite::Connection::open(dir.join("main.db")).unwrap();
    stock_setup(&conn, &vacuum_setup(big));
    let place = dir.to_str().unwrap();
    vacuum_statements(big)
        .iter()
        .map(|sql| outcome(&stock_rows(&conn, &sql.replace("@D@", place))).replace(place, "@D@"))
        .collect()
}

async fn fsqlite_vacuum(dir: &Path, big: bool) -> Vec<String> {
    let conn = Connection::open(dir.join("main.db").to_str().unwrap())
        .await
        .unwrap();
    fsqlite_setup(&conn, &vacuum_setup(big)).await;
    let place = dir.to_str().unwrap();
    let mut out = Vec::new();
    for sql in vacuum_statements(big) {
        let sql = sql.replace("@D@", place);
        out.push(outcome(&fsqlite_rows(&conn, &sql).await).replace(place, "@D@"));
    }
    conn.close().await.unwrap();
    out
}

#[test]
fn vacuum_rebuilds_only_main() {
    asupersync::test_utils::run_test(|| async {
        let mut diffs = Vec::new();
        for big in [false, true] {
            let label = if big { "big" } else { "small" };
            let stock_dir = tempfile::tempdir().unwrap();
            let frank_dir = tempfile::tempdir().unwrap();
            let statements = vacuum_statements(big);
            let expected = stock_vacuum(stock_dir.path(), big);
            // Non-vacuity, first occurrences (before main gains `m3`).
            for (sql, pinned) in [
                ("VACUUM", "ok"),
                ("SELECT * FROM main.t ORDER BY id", "ok[1:m1;2:m2]"),
                ("SELECT * FROM t ORDER BY id", "ok[1:t1;7:t7]"),
            ] {
                assert_eq!(
                    outcome_of(&statements, &expected, sql),
                    pinned,
                    "stock {label} `{sql}`"
                );
            }
            let actual = fsqlite_vacuum(frank_dir.path(), big).await;
            compare(label, &statements, &actual, &expected, &mut diffs);
            for file in ["into1.db", "into2.db", "main.db"] {
                let stock_read_back = stock_read(&stock_dir.path().join(file), MAIN_READ);
                assert_eq!(
                    stock_read_back[0], MAIN_CATALOG,
                    "stock {label} {file} catalog"
                );
                compare(
                    &format!("{label} stock read {file}"),
                    MAIN_READ,
                    &stock_read(&frank_dir.path().join(file), MAIN_READ),
                    &stock_read_back,
                    &mut diffs,
                );
            }
        }
        assert_no_divergence(&diffs);
    });
}

const INDEXED_SHADOW: &[&str] = &[
    "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)",
    "CREATE INDEX t_v ON t(v)",
    "INSERT INTO t VALUES (1, 'm1'), (2, 'm2')",
    "CREATE TEMP TABLE t(id INTEGER PRIMARY KEY, v TEXT)",
    "INSERT INTO temp.t VALUES (1, 't1'), (7, 't7')",
];

/// Stock is no oracle here (see the module docs), so this checks fsqlite's
/// output files through stock: main's catalog, rows and index, nothing TEMP.
#[test]
fn vacuum_of_an_indexed_shadowed_table() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().unwrap();
        let main_path = dir.path().join("main.db");
        let into_path = dir.path().join("into.db");
        let conn = Connection::open(main_path.to_str().unwrap()).await.unwrap();
        fsqlite_setup(&conn, INDEXED_SHADOW).await;
        let mut seen = Vec::new();
        for sql in [
            format!("VACUUM INTO '{}'", into_path.to_str().unwrap()),
            "VACUUM".to_owned(),
            "SELECT * FROM main.t ORDER BY id".to_owned(),
            "SELECT id FROM main.t WHERE v = 'm2'".to_owned(),
            "SELECT * FROM t ORDER BY id".to_owned(),
            "PRAGMA main.integrity_check".to_owned(),
        ] {
            seen.push(outcome(&fsqlite_rows(&conn, &sql).await));
        }
        conn.close().await.unwrap();
        assert_eq!(
            seen,
            [
                "ok",
                "ok",
                "ok[1:m1;2:m2]",
                "ok[2]",
                "ok[1:t1;7:t7]",
                "ok[ok]"
            ],
            "fsqlite"
        );
        let read = [
            "SELECT type, name, tbl_name, sql FROM sqlite_master ORDER BY type, name",
            "SELECT * FROM t ORDER BY id",
            "SELECT id FROM t INDEXED BY t_v WHERE v = 'm2'",
            "PRAGMA integrity_check",
        ];
        let expected = [
            "ok[index:t_v:t:CREATE INDEX t_v ON t(v);\
             table:t:t:CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)]",
            "ok[1:m1;2:m2]",
            "ok[2]",
            "ok[ok]",
        ];
        for path in [&into_path, &main_path] {
            assert_eq!(stock_read(path, &read), expected, "stock reading {path:?}");
        }
    });
}

/// PRAGMA rekey to a key and back to plaintext rebuilds the image twice
/// (convert_database_encryption_state); neither rebuild may carry a TEMP
/// table or replace a shadowed table's rows.
#[test]
fn rekey_round_trip_rebuilds_only_main() {
    asupersync::test_utils::run_test(|| async {
        for big in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("main.db");
            let conn = Connection::open(path.to_str().unwrap()).await.unwrap();
            for pragma in [
                "PRAGMA fsqlite.cipher_argon2_m_cost = 1024;",
                "PRAGMA fsqlite.cipher_argon2_t_cost = 1;",
                "PRAGMA fsqlite.cipher_argon2_p_cost = 1;",
            ] {
                conn.execute(pragma).await.unwrap();
            }
            fsqlite_setup(&conn, &vacuum_setup(big)).await;
            let steps = [
                ("PRAGMA rekey = 'bd-fw7xr-key'", "ok[ok]"),
                ("SELECT * FROM main.t ORDER BY id", "ok[1:m1;2:m2]"),
                ("SELECT * FROM t ORDER BY id", "ok[1:t1;7:t7]"),
                ("SELECT * FROM x ORDER BY a", "ok[1:X1]"),
                ("PRAGMA main.integrity_check", "ok[ok]"),
                ("PRAGMA rekey = ''", "ok[ok]"),
                ("SELECT * FROM main.t ORDER BY id", "ok[1:m1;2:m2]"),
                ("SELECT * FROM t ORDER BY id", "ok[1:t1;7:t7]"),
                ("PRAGMA main.integrity_check", "ok[ok]"),
            ];
            let mut seen = Vec::new();
            for (sql, _) in steps {
                seen.push(format!(
                    "{sql} => {}",
                    outcome(&fsqlite_rows(&conn, sql).await)
                ));
            }
            conn.close().await.unwrap();
            let expected: Vec<String> = steps
                .iter()
                .map(|(sql, pinned)| format!("{sql} => {pinned}"))
                .collect();
            assert_eq!(seen, expected, "fsqlite big={big}");
            assert_eq!(
                stock_read(&path, MAIN_READ),
                [
                    MAIN_CATALOG,
                    "ok[1:m1;2:m2]",
                    "ok[k]",
                    "ok[m1;m2]",
                    "ok[ok]"
                ],
                "stock reading the plaintext file, big={big}"
            );
        }
    });
}
