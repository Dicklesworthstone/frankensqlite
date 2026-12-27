//! bd-temp-hides-vtab-wv3xs: a TEMP table with the name of a virtual table of
//! `main` hides it, as it hides an ordinary table: an unqualified or `temp.`
//! name reaches the TEMP table, and `main.ft` still reaches the virtual table,
//! whose module writes its own shadow tables in `main`. fsqlite sent every
//! statement to the virtual table, so reads gave its rows and writes went to
//! it; over FTS5, and for a DELETE over an R-tree, the statement failed
//! instead (the module's writes went to the TEMP root), `main.ft` included.
//!
//! Stock oracle: rusqlite's bundled SQLite. Each case runs on fresh database
//! files: `main.ft` is an R-tree, an FTS5 table or (the control) an ordinary
//! table holding rows 1 and 2, and then, by variant:
//! - `hidden`: `CREATE TEMP TABLE ft(...)` holding row 9, with a column `t`
//!   the virtual table lacks, so a read of the wrong table shows;
//! - `reloaded`: the same, then a peer connection commits to the file, so the
//!   connection reloads its schema before the statement;
//! - `dropped`: the TEMP table is created and dropped again;
//! - `plain` (the negative): no TEMP table, so every name reaches `main.ft`.
//!
//! The statement must give stock's result (rows, `ok` or the error message)
//! through `execute` and through `prepare`, and afterwards `main.ft`, `ft`,
//! `temp.ft` and a query through the module's index (MATCH, an R-tree range)
//! must read as in stock.
//!
//! One exception, counted and printed: a statement in [`MIXED`] names both
//! `main.ft` and the TEMP `ft`, which while the TEMP table hides a virtual
//! table need different catalogs. fsqlite refuses it (not implemented,
//! bd-wvmix) in the `hidden` and `reloaded` variants over a virtual table;
//! the refusal must leave every read-back as stock's before the statement.
//! Over the ordinary table, and in the other variants, it must match stock.

use fsqlite_core::connection::Connection;
use rusqlite::types::ValueRef;
use std::path::Path;

#[derive(Clone, Copy, Debug)]
enum Kind {
    Rtree,
    Fts5,
    Ordinary,
}

impl Kind {
    fn create(self) -> &'static str {
        match self {
            Self::Rtree => "CREATE VIRTUAL TABLE ft USING rtree(id, a, b)",
            Self::Fts5 => "CREATE VIRTUAL TABLE ft USING fts5(a, b)",
            Self::Ordinary => "CREATE TABLE ft(id INTEGER PRIMARY KEY, a, b)",
        }
    }

    /// A read of `main.ft` through the module's own index.
    fn index_read(self) -> &'static str {
        match self {
            Self::Rtree | Self::Ordinary => "SELECT id FROM main.ft WHERE a >= 3 ORDER BY id",
            Self::Fts5 => "SELECT rowid FROM main.ft WHERE ft MATCH '2 OR 4 OR 7' ORDER BY rowid",
        }
    }
}

#[derive(Clone, Copy, Debug)]
enum Variant {
    Hidden,
    Reloaded,
    Dropped,
    Plain,
}

#[derive(Clone, Copy, Debug)]
enum Lane {
    Execute,
    Prepare,
}

const STATEMENTS: &[&str] = &[
    "SELECT count(*) FROM ft",
    "SELECT rowid, a, b FROM ft WHERE rowid = 2",
    "SELECT count(*) FROM main.ft",
    "SELECT count(*) FROM temp.ft",
    "SELECT m.rowid, t.rowid FROM main.ft AS m, ft AS t ORDER BY 1, 2",
    "INSERT INTO ft(a, b) VALUES (7, 8)",
    "INSERT INTO temp.ft(a, b) VALUES (7, 8)",
    "INSERT INTO main.ft(a, b) VALUES (7, 8)",
    "UPDATE ft SET b = b + 1",
    "UPDATE main.ft SET b = b + 1",
    "UPDATE temp.ft SET b = b + 1",
    "DELETE FROM ft WHERE rowid IN (1, 9)",
    "DELETE FROM main.ft WHERE rowid = 1",
    "DELETE FROM temp.ft",
    "ALTER TABLE ft ADD COLUMN c",
    "INSERT INTO temp.ft(id, a, b) SELECT rowid + 20, a, b FROM main.ft",
    "DROP TABLE ft",
];

/// The statements that name both `main.ft` and the TEMP `ft`.
const MIXED: &[&str] = &[
    "SELECT m.rowid, t.rowid FROM main.ft AS m, ft AS t ORDER BY 1, 2",
    "INSERT INTO temp.ft(id, a, b) SELECT rowid + 20, a, b FROM main.ft",
];

/// Whether fsqlite may refuse `sql` in this case (see the module doc).
fn may_refuse(kind: Kind, variant: Variant, sql: &str) -> bool {
    matches!(kind, Kind::Rtree | Kind::Fts5)
        && matches!(variant, Variant::Hidden | Variant::Reloaded)
        && MIXED.contains(&sql)
}

fn read_backs(kind: Kind) -> [&'static str; 4] {
    [
        "SELECT rowid, * FROM main.ft ORDER BY rowid",
        "SELECT rowid, * FROM ft ORDER BY rowid",
        "SELECT * FROM temp.ft ORDER BY id",
        kind.index_read(),
    ]
}

fn text_of(value: ValueRef<'_>) -> String {
    match value {
        ValueRef::Null => "NULL".to_owned(),
        ValueRef::Integer(value) => value.to_string(),
        ValueRef::Real(value) => format!("{value:?}"),
        ValueRef::Text(value) => format!("'{}'", String::from_utf8_lossy(value)),
        ValueRef::Blob(value) => format!("x{value:?}"),
    }
}

fn frank_text_of(value: &fsqlite_types::value::SqliteValue) -> String {
    use fsqlite_types::value::SqliteValue;
    match value {
        SqliteValue::Null => "NULL".to_owned(),
        SqliteValue::Integer(value) => value.to_string(),
        SqliteValue::Float(value) => format!("{value:?}"),
        SqliteValue::Text(value) => format!("'{value}'"),
        SqliteValue::Blob(value) => format!("x{:?}", value.to_vec()),
    }
}

fn is_query(sql: &str) -> bool {
    sql.starts_with("SELECT")
}

/// A statement's result: its rows for a SELECT, `ok` or its error message.
fn stock_step(db: &rusqlite::Connection, sql: &str) -> String {
    let message = |error: rusqlite::Error| match error {
        rusqlite::Error::SqliteFailure(_, Some(message))
        | rusqlite::Error::SqlInputError { msg: message, .. } => message,
        error => error.to_string(),
    };
    if !is_query(sql) {
        return db
            .execute_batch(sql)
            .map_or_else(message, |()| "ok".to_owned());
    }
    let rows = db.prepare(sql).and_then(|mut statement| {
        let width = statement.column_count();
        statement
            .query_map([], |row| {
                (0..width)
                    .map(|i| row.get_ref(i).map(text_of))
                    .collect::<rusqlite::Result<Vec<_>>>()
            })?
            .collect::<rusqlite::Result<Vec<_>>>()
    });
    rows.map_or_else(message, |rows| format!("{rows:?}"))
}

async fn frank_step(conn: &Connection, lane: Lane, sql: &str) -> String {
    if is_query(sql) {
        let rows = match lane {
            Lane::Execute => conn.query(sql).await,
            Lane::Prepare => match conn.prepare(sql).await {
                Ok(statement) => statement.query().await,
                Err(error) => Err(error),
            },
        };
        return match rows {
            Ok(rows) => {
                let rows: Vec<Vec<String>> = rows
                    .iter()
                    .map(|row| row.values().iter().map(frank_text_of).collect())
                    .collect();
                format!("{rows:?}")
            }
            Err(error) => error.to_string(),
        };
    }
    let result = match lane {
        Lane::Execute => conn.execute(sql).await.map(drop),
        Lane::Prepare => match conn.prepare(sql).await {
            Ok(statement) => statement.execute().await.map(drop),
            Err(error) => Err(error),
        },
    };
    result.map_or_else(|error| error.to_string(), |()| "ok".to_owned())
}

const TEMP_FT: &str = "CREATE TEMP TABLE ft(id INTEGER PRIMARY KEY, a, b, t DEFAULT 'temp')";

fn setup_steps(kind: Kind, variant: Variant) -> Vec<&'static str> {
    let mut steps = vec![
        kind.create(),
        "INSERT INTO ft(rowid, a, b) VALUES (1, 2, 3), (2, 4, 5)",
    ];
    match variant {
        Variant::Hidden | Variant::Reloaded => {
            steps.extend([TEMP_FT, "INSERT INTO temp.ft(id, a, b) VALUES (9, 10, 11)"])
        }
        Variant::Dropped => steps.extend([TEMP_FT, "DROP TABLE temp.ft"]),
        Variant::Plain => {}
    }
    steps
}

/// One case in both engines; returns its mismatches, and whether fsqlite
/// refused the statement as [`may_refuse`] allows.
async fn run_case(
    dir: &Path,
    kind: Kind,
    variant: Variant,
    lane: Lane,
    sql: &str,
) -> (Vec<String>, bool) {
    let stock_path = dir.join("stock.db");
    let frank_path = dir.join("frank.db");
    let stock = rusqlite::Connection::open(&stock_path).expect("stock");
    let conn = Connection::open(frank_path.to_str().expect("utf-8 path"))
        .await
        .expect("fsqlite");
    for step in setup_steps(kind, variant) {
        assert_eq!(
            stock_step(&stock, step),
            "ok",
            "stock setup {kind:?} {step}"
        );
        assert_eq!(
            frank_step(&conn, Lane::Execute, step).await,
            "ok",
            "fsqlite setup {kind:?} {variant:?} {step}"
        );
    }
    if matches!(variant, Variant::Reloaded) {
        let peer = rusqlite::Connection::open(&stock_path).expect("stock peer");
        peer.execute_batch("CREATE TABLE peer(x)")
            .expect("stock peer commit");
        drop(peer);
        let peer = Connection::open(frank_path.to_str().expect("utf-8 path"))
            .await
            .expect("fsqlite peer");
        peer.execute("CREATE TABLE peer(x)")
            .await
            .expect("fsqlite peer commit");
        peer.close().await.expect("fsqlite peer close");
    }
    let mut differ = Vec::new();
    let label = format!("{kind:?} {variant:?} {lane:?}: {sql}");
    let before: Vec<String> = read_backs(kind)
        .iter()
        .map(|read| stock_step(&stock, read))
        .collect();
    let expected = stock_step(&stock, sql);
    let got = frank_step(&conn, lane, sql).await;
    let refused = may_refuse(kind, variant, sql) && got.contains("names both main.ft");
    if got != expected && !refused {
        differ.push(format!(
            "{label}\n    fsqlite {got}\n    stock   {expected}"
        ));
    }
    for (read, stock_before) in read_backs(kind).into_iter().zip(before) {
        // A refused statement changed nothing: stock's state before it.
        let expected = if refused {
            stock_before
        } else {
            stock_step(&stock, read)
        };
        let got = frank_step(&conn, Lane::Execute, read).await;
        if got != expected {
            differ.push(format!(
                "{label}\n  then {read}\n    fsqlite {got}\n    stock   {expected}"
            ));
        }
    }
    (differ, refused)
}

#[test]
fn a_temp_table_hides_a_virtual_table_of_main_as_stock_does() {
    asupersync::test_utils::run_test(|| async {
        let mut differ = Vec::new();
        let mut cases = 0;
        let mut differing_cases = 0;
        let mut plain_differing = 0;
        let mut refused_mixed = 0;
        for kind in [Kind::Rtree, Kind::Fts5, Kind::Ordinary] {
            for variant in [
                Variant::Hidden,
                Variant::Reloaded,
                Variant::Dropped,
                Variant::Plain,
            ] {
                for lane in [Lane::Execute, Lane::Prepare] {
                    for sql in STATEMENTS {
                        let dir = tempfile::tempdir().expect("tempdir");
                        let (found, refused) = run_case(dir.path(), kind, variant, lane, sql).await;
                        cases += 1;
                        refused_mixed += usize::from(refused);
                        if !found.is_empty() {
                            differing_cases += 1;
                            if matches!(variant, Variant::Plain) {
                                plain_differing += 1;
                            }
                        }
                        differ.extend(found);
                    }
                }
            }
        }
        println!(
            "WV3XS cases={cases} differing_cases={differing_cases} plain_differing={plain_differing} \
             refused_mixed={refused_mixed} mismatches={}",
            differ.len()
        );
        assert!(
            differ.is_empty(),
            "{differing_cases} of {cases} cases differ from stock ({} mismatches):\n{}",
            differ.len(),
            differ.join("\n")
        );
    });
}
