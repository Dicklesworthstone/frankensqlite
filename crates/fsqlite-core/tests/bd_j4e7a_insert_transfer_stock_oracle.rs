//! bd-j4e7a: `INSERT INTO t2 SELECT * FROM t1` copies each source record as it
//! is stored, as stock's transfer optimization (insert.c `xferOptimization`)
//! does, when both tables are compatible rowid tables and every index of the
//! target has an equivalent index of the source, whose entries it copies as
//! stored too.
//!
//! Stock-file oracle: stock (bundled SQLite) writes one file holding the
//! source and the target; stock runs the copy on one copy of the file and
//! FrankenSQLite on another. The target's rows and storage classes, the
//! number of rows the statement reports, and the records its b-tree and
//! each of its indexes store (`dbstat`'s rows or entries and summed payload)
//! must match stock's, and so must the b-trees' cells where the copy fills an
//! empty target; stock must find FrankenSQLite's file sound. The transfer shapes must
//! compile to a `RowData` copy; the shapes stock does not transfer must not,
//! and must still store the values stock stores. A target stock has to find
//! empty first (an index without a rowid alias, or a UNIQUE index) is copied
//! row by row when it holds a row, as stock does.

use std::path::Path;

use fsqlite_core::connection::Connection;
use fsqlite_types::value::SqliteValue;

/// 2,000 source rows: `c` holds `v * 1.5`, an integral real for every even
/// `v`, which stock's row-by-row INSERT into an unindexed table stores as an
/// integer.
const FILL_T1: &str = "WITH RECURSIVE s(v) AS (SELECT 1 UNION ALL SELECT v + 1 FROM s WHERE v < 2000) \
     INSERT INTO t1 SELECT v, (v * 7919) % 1000, 'row-' || v, v * 1.5 FROM s;";

const COPY: &str = "INSERT INTO t2 SELECT * FROM t1;";

/// The target's rows with each value's storage class, as stock reads them.
const PROBE: &str = "SELECT rowid, * , typeof(t2.c) FROM t2 ORDER BY rowid;";

fn stock_rows(path: &Path, sql: &str) -> Vec<Vec<String>> {
    let conn = rusqlite::Connection::open(path).expect("stock open");
    let mut statement = conn.prepare(sql).expect("stock prepare");
    let width = statement.column_count();
    statement
        .query_map([], |row| {
            Ok((0..width)
                .map(|i| format!("{:?}", row.get_unwrap::<_, rusqlite::types::Value>(i)))
                .collect())
        })
        .expect("stock query")
        .collect::<Result<Vec<_>, _>>()
        .expect("stock rows")
}

/// What one b-tree stores: (records, payload bytes, cells). The records are
/// a table's rows (its leaf cells) or an index's entries (all its cells: an
/// index b-tree keeps entries in its interior pages too). The cells also
/// count a table's interior cells, rowid dividers whose number depends on
/// how the b-tree split.
fn stored_payload(path: &Path, name: &str) -> (i64, i64, i64) {
    let conn = rusqlite::Connection::open(path).expect("stock open");
    conn.query_row(
        "SELECT coalesce(sum(ncell) FILTER (WHERE pagetype = 'leaf' \
                    OR (SELECT type FROM sqlite_master WHERE name = ?1) = 'index'), 0), \
                coalesce(sum(payload), 0), coalesce(sum(ncell), 0) \
         FROM dbstat WHERE name = ?1",
        [name],
        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
    )
    .expect("stock dbstat")
}

/// How much of the target must be stock's.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Same {
    /// The rows and their storage classes.
    Rows,
    /// Also the records: the rows and index entries, and their payload bytes.
    Records,
    /// Also the b-trees' shape (every cell). A copy into an empty target
    /// appends as stock's does; rows inserted among rows already there split
    /// the b-tree as each engine's insert splits it.
    Tree,
}

fn stock_integrity(path: &Path) -> String {
    let conn = rusqlite::Connection::open(path).expect("stock open");
    conn.query_row("PRAGMA integrity_check;", [], |row| row.get(0))
        .expect("stock integrity_check")
}

/// Whether FrankenSQLite compiles `sql` to a record copy (`RowData`).
async fn compiles_to_transfer(conn: &Connection, sql: &str) -> bool {
    let rows = conn
        .query(&format!("EXPLAIN {sql}"))
        .await
        .expect("fsqlite EXPLAIN");
    rows.iter().any(|row| {
        row.values()
            .get(1)
            .is_some_and(|opcode| matches!(opcode, SqliteValue::Text(name) if name.as_str() == "RowData"))
    })
}

struct Outcome {
    stock_error: Option<String>,
    fsqlite_error: Option<String>,
    stock_changes: u64,
    fsqlite_changes: Option<u64>,
    stock_last_rowid: i64,
    fsqlite_last_rowid: i64,
    transferred: bool,
    stock_file: std::path::PathBuf,
    fsqlite_file: std::path::PathBuf,
}

/// Write `setup` with stock, then run `copy` with stock on one copy of the
/// file and with FrankenSQLite on another.
async fn run_copy(dir: &Path, name: &str, setup: &str, copy: &str) -> Outcome {
    let template = dir.join(format!("{name}-template.db"));
    {
        let conn = rusqlite::Connection::open(&template).expect("stock open template");
        conn.execute_batch(setup).expect("stock setup");
    }
    let stock_file = dir.join(format!("{name}-stock.db"));
    let fsqlite_file = dir.join(format!("{name}-fsqlite.db"));
    std::fs::copy(&template, &stock_file).expect("copy template for stock");
    std::fs::copy(&template, &fsqlite_file).expect("copy template for fsqlite");

    let (stock_error, stock_changes, stock_last_rowid) = {
        let conn = rusqlite::Connection::open(&stock_file).expect("stock open");
        let error = conn.execute_batch(copy).err().map(|error| error.to_string());
        (error, conn.changes(), conn.last_insert_rowid())
    };
    let (fsqlite_error, fsqlite_changes, fsqlite_last_rowid, transferred) = {
        let conn = Connection::open(fsqlite_file.to_string_lossy().as_ref())
            .await
            .expect("fsqlite open");
        let transferred = compiles_to_transfer(&conn, copy).await;
        let (error, changed) = match conn.execute(copy).await {
            Ok(changed) => (None, u64::try_from(changed).ok()),
            Err(error) => (Some(error.to_string()), None),
        };
        (error, changed, conn.last_insert_rowid(), transferred)
    };
    Outcome {
        stock_error,
        fsqlite_error,
        stock_changes,
        fsqlite_changes,
        stock_last_rowid,
        fsqlite_last_rowid,
        transferred,
        stock_file,
        fsqlite_file,
    }
}

/// The target's indexes, from stock's schema.
fn target_indexes(path: &Path) -> Vec<String> {
    let conn = rusqlite::Connection::open(path).expect("stock open");
    let mut statement = conn
        .prepare("SELECT name FROM sqlite_master WHERE type = 'index' AND tbl_name = 't2' ORDER BY name")
        .expect("stock prepare");
    statement
        .query_map([], |row| row.get(0))
        .expect("stock query")
        .collect::<Result<Vec<String>, _>>()
        .expect("stock index names")
}

/// The copy must store what stock stores: the same rows, the same storage
/// classes, the same number of rows reported and last rowid, and, as `same`
/// asks, the same records in the table and in each of its indexes, or the
/// same b-trees.
fn assert_same_target(outcome: &Outcome, same: Same, case: &str) {
    assert_eq!(
        outcome.stock_error.is_some(),
        outcome.fsqlite_error.is_some(),
        "{case}: stock error {:?}, fsqlite error {:?}",
        outcome.stock_error,
        outcome.fsqlite_error
    );
    if outcome.stock_error.is_none() {
        assert_eq!(
            outcome.fsqlite_changes,
            Some(outcome.stock_changes),
            "{case}: rows reported"
        );
        assert_eq!(
            outcome.fsqlite_last_rowid, outcome.stock_last_rowid,
            "{case}: last_insert_rowid()"
        );
    }
    assert_eq!(
        stock_rows(&outcome.fsqlite_file, PROBE),
        stock_rows(&outcome.stock_file, PROBE),
        "{case}: target rows differ from stock's"
    );
    if same != Same::Rows {
        let stored = |path: &Path, name: &str| {
            let (records, payload, cells) = stored_payload(path, name);
            (records, payload, (same == Same::Tree).then_some(cells))
        };
        assert_eq!(
            stored(&outcome.fsqlite_file, "t2"),
            stored(&outcome.stock_file, "t2"),
            "{case}: target records (rows, payload bytes, cells) differ from stock's"
        );
        for index in target_indexes(&outcome.stock_file) {
            assert_eq!(
                stored(&outcome.fsqlite_file, &index),
                stored(&outcome.stock_file, &index),
                "{case}: entries of index {index} (entries, payload bytes, cells) differ from stock's"
            );
        }
    }
    assert_eq!(stock_integrity(&outcome.fsqlite_file), "ok", "{case}");
}

/// Where the target's b-trees may differ from stock's (`Same::Records`: rows
/// inserted among rows already there), the table's must be the one
/// FrankenSQLite's own row-by-row insert builds: the same target filled by
/// `... WHERE 1`, a shape neither engine transfers. So the cells that differ
/// from stock's come from how that insert splits the b-tree, not from the copy.
async fn assert_table_tree_as_row_by_row(dir: &Path, case: &str, setup: &str, outcome: &Outcome) {
    let control = run_copy(
        dir,
        &format!("{case}-where-1"),
        setup,
        "INSERT INTO t2 SELECT * FROM t1 WHERE 1;",
    )
    .await;
    assert!(!control.transferred, "{case}: the WHERE 1 control must run row by row");
    assert_eq!(
        stored_payload(&outcome.fsqlite_file, "t2"),
        stored_payload(&control.fsqlite_file, "t2"),
        "{case}: the table (rows, payload bytes, cells) differs from FrankenSQLite's row-by-row insert"
    );
}

/// The shapes stock transfers into a target with no index: the copy compiles
/// to `RowData` and stores stock's bytes.
#[test]
fn transfer_copies_records_as_stock_does() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("tempdir");
        let ipk = "CREATE TABLE t1(id INTEGER PRIMARY KEY, a INTEGER, b TEXT, c REAL); \
                   CREATE TABLE t2(id INTEGER PRIMARY KEY, a INTEGER, b TEXT, c REAL);";
        let cases = [
            // Stock stored the source's integral reals as integers; the
            // row-by-row path reads them back as reals.
            ("ipk_integral_reals_as_integers", format!("{ipk} {FILL_T1}")),
            // An index made stock store the source's integral reals as reals;
            // the copy keeps them so (the target has no index).
            (
                "ipk_integral_reals_as_reals",
                format!("{ipk} CREATE INDEX t1c ON t1(c); {FILL_T1}"),
            ),
            // No rowid alias: stock gives the rows new rowids.
            (
                "no_rowid_alias_new_rowids",
                "CREATE TABLE t1(id INTEGER, a INTEGER, b TEXT, c REAL); \
                 CREATE TABLE t2(id INTEGER, a INTEGER, b TEXT, c REAL); \
                 INSERT INTO t1(rowid, id, a, b, c) VALUES (5, 1, 2, 'x', 3.0), (10, 4, 5, 'y', 6.5), (20, 7, 8, 'z', 9.0);"
                    .to_owned(),
            ),
            // Records written before ALTER TABLE ADD COLUMN hold fewer values;
            // reading them supplies the shared DEFAULT.
            (
                "short_records_after_add_column",
                "CREATE TABLE t1(id INTEGER PRIMARY KEY, a INTEGER, b TEXT); \
                 INSERT INTO t1 VALUES (1, 10, 'p'), (2, 20, 'q'); \
                 ALTER TABLE t1 ADD COLUMN c REAL DEFAULT 2.5; \
                 INSERT INTO t1 VALUES (3, 30, 'r', 4.0); \
                 CREATE TABLE t2(id INTEGER PRIMARY KEY, a INTEGER, b TEXT, c REAL DEFAULT 2.5);"
                    .to_owned(),
            ),
            // STRICT from STRICT, and an identical CHECK on both sides.
            (
                "strict_with_same_check",
                format!(
                    "CREATE TABLE t1(id INTEGER PRIMARY KEY, a INTEGER, b TEXT, c REAL CHECK (c >= 0)) STRICT; \
                     CREATE TABLE t2(id INTEGER PRIMARY KEY, a INTEGER, b TEXT, c REAL CHECK (c >= 0)) STRICT; {FILL_T1}"
                ),
            ),
        ];
        for (case, setup) in &cases {
            let outcome = run_copy(dir.path(), case, setup, COPY).await;
            assert!(outcome.transferred, "{case}: the copy should compile to RowData");
            assert!(outcome.stock_error.is_none(), "{case}: {:?}", outcome.stock_error);
            assert_same_target(&outcome, Same::Tree, case);
        }
    });
}

/// A rowid already in the target fails the copy as stock fails it, and the
/// failed statement leaves the target as it was.
#[test]
fn transfer_rowid_collision_aborts_as_stock_does() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("tempdir");
        let setup = format!(
            "CREATE TABLE t1(id INTEGER PRIMARY KEY, a INTEGER, b TEXT, c REAL); \
             CREATE TABLE t2(id INTEGER PRIMARY KEY, a INTEGER, b TEXT, c REAL); {FILL_T1} \
             INSERT INTO t2 VALUES (1500, -1, 'kept', 0.5);"
        );
        let outcome = run_copy(dir.path(), "rowid_collision", &setup, COPY).await;
        assert!(outcome.transferred);
        let stock_error = outcome.stock_error.clone().expect("stock fails the copy");
        let fsqlite_error = outcome.fsqlite_error.clone().expect("fsqlite fails the copy");
        assert!(stock_error.contains("UNIQUE constraint failed: t2.id"), "{stock_error}");
        assert!(fsqlite_error.contains("UNIQUE constraint failed: t2.id"), "{fsqlite_error}");
        assert_same_target(&outcome, Same::Tree, "rowid_collision");
        assert_eq!(stock_rows(&outcome.fsqlite_file, PROBE).len(), 1);
    });
}

/// Negative cases: shapes stock does not transfer (among them an indexed
/// target whose source has no such index) compile to no `RowData` and still
/// store the values and storage classes stock stores.
#[test]
fn non_transfer_shapes_run_row_by_row() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("tempdir");
        let ipk_t1 = format!(
            "CREATE TABLE t1(id INTEGER PRIMARY KEY, a INTEGER, b TEXT, c REAL); {FILL_T1}"
        );
        let cases = [
            (
                "affinity_mismatch",
                "CREATE TABLE t1(id INTEGER PRIMARY KEY, a TEXT, b TEXT, c TEXT); \
                 INSERT INTO t1 VALUES (1, '12', 'x', '3.0'), (2, 'abc', 'y', '4.5'); \
                 CREATE TABLE t2(id INTEGER PRIMARY KEY, a INTEGER, b TEXT, c REAL);"
                    .to_owned(),
                COPY,
            ),
            (
                "target_has_index",
                format!(
                    "{ipk_t1} CREATE TABLE t2(id INTEGER PRIMARY KEY, a INTEGER, b TEXT, c REAL); \
                     CREATE INDEX t2a ON t2(a);"
                ),
                COPY,
            ),
            (
                "target_has_insert_trigger",
                format!(
                    "{ipk_t1} CREATE TABLE t2(id INTEGER PRIMARY KEY, a INTEGER, b TEXT, c REAL); \
                     CREATE TABLE log(n); \
                     CREATE TRIGGER t2_ins AFTER INSERT ON t2 BEGIN INSERT INTO log VALUES (new.id); END;"
                ),
                COPY,
            ),
            (
                "where_clause",
                format!(
                    "{ipk_t1} CREATE TABLE t2(id INTEGER PRIMARY KEY, a INTEGER, b TEXT, c REAL);"
                ),
                "INSERT INTO t2 SELECT * FROM t1 WHERE id > 1000;",
            ),
            (
                "strict_target_from_plain_source",
                format!(
                    "{ipk_t1} CREATE TABLE t2(id INTEGER PRIMARY KEY, a INTEGER, b TEXT, c REAL) STRICT;"
                ),
                COPY,
            ),
            (
                "target_check_not_in_source",
                format!(
                    "{ipk_t1} CREATE TABLE t2(id INTEGER PRIMARY KEY, a INTEGER, b TEXT, c REAL CHECK (c < 2000));"
                ),
                COPY,
            ),
            (
                "or_ignore",
                format!(
                    "{ipk_t1} CREATE TABLE t2(id INTEGER PRIMARY KEY, a INTEGER, b TEXT, c REAL); \
                     INSERT INTO t2 VALUES (7, 0, 'kept', 0.5);"
                ),
                "INSERT OR IGNORE INTO t2 SELECT * FROM t1;",
            ),
            (
                "different_collation",
                "CREATE TABLE t1(id INTEGER PRIMARY KEY, a INTEGER, b TEXT, c REAL); \
                 INSERT INTO t1 VALUES (1, 1, 'A', 1.0), (2, 2, 'b', 2.0); \
                 CREATE TABLE t2(id INTEGER PRIMARY KEY, a INTEGER, b TEXT COLLATE NOCASE, c REAL);"
                    .to_owned(),
                COPY,
            ),
            // The target's index has no equivalent in the source: another
            // collation, order or uniqueness, or a different partial WHERE.
            (
                "index_collation_differs",
                format!(
                    "{ipk_t1} CREATE INDEX t1b ON t1(b); \
                     CREATE TABLE t2(id INTEGER PRIMARY KEY, a INTEGER, b TEXT, c REAL); \
                     CREATE INDEX t2b ON t2(b COLLATE NOCASE);"
                ),
                COPY,
            ),
            (
                "index_order_differs",
                format!(
                    "{ipk_t1} CREATE INDEX t1a ON t1(a DESC); \
                     CREATE TABLE t2(id INTEGER PRIMARY KEY, a INTEGER, b TEXT, c REAL); \
                     CREATE INDEX t2a ON t2(a);"
                ),
                COPY,
            ),
            (
                "index_uniqueness_differs",
                format!(
                    "{ipk_t1} CREATE UNIQUE INDEX t1b ON t1(b); \
                     CREATE TABLE t2(id INTEGER PRIMARY KEY, a INTEGER, b TEXT, c REAL); \
                     CREATE INDEX t2b ON t2(b);"
                ),
                COPY,
            ),
            (
                "partial_index_where_differs",
                format!(
                    "{ipk_t1} CREATE INDEX t1b ON t1(b) WHERE a > 500; \
                     CREATE TABLE t2(id INTEGER PRIMARY KEY, a INTEGER, b TEXT, c REAL); \
                     CREATE INDEX t2b ON t2(b) WHERE a > 400;"
                ),
                COPY,
            ),
            // Stock transfers this one (it compares the expressions' column
            // numbers); the copy here compares their SQL, which names other
            // columns, and goes row by row, storing the same values.
            (
                "expression_index_columns_renamed",
                format!(
                    "CREATE TABLE t1(id INTEGER PRIMARY KEY, p INTEGER, q TEXT, r REAL); {FILL_T1} \
                     CREATE INDEX t1e ON t1(p + 1); \
                     CREATE TABLE t2(id INTEGER PRIMARY KEY, a INTEGER, b TEXT, c REAL); \
                     CREATE INDEX t2e ON t2(a + 1);"
                ),
                COPY,
            ),
        ];
        for (case, setup, copy) in &cases {
            let outcome = run_copy(dir.path(), case, setup, copy).await;
            assert!(!outcome.transferred, "{case}: the copy must run row by row");
            assert_same_target(&outcome, Same::Rows, case);
        }
    });
}

/// Indexed targets whose every index has an equivalent index on the source:
/// the copy compiles to `RowData`, and the table and each index store stock's
/// records. All but the last case start from an empty target, and there the
/// b-trees are stock's too.
#[test]
fn indexed_transfer_copies_index_entries_as_stock_does() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("tempdir");
        let t1 = "CREATE TABLE t1(id INTEGER PRIMARY KEY, a INTEGER, b TEXT, c REAL);";
        let t2 = "CREATE TABLE t2(id INTEGER PRIMARY KEY, a INTEGER, b TEXT, c REAL);";
        let cases = [
            (
                "plain_index",
                format!("{t1} CREATE INDEX t1a ON t1(a); {t2} CREATE INDEX t2a ON t2(a); {FILL_T1}"),
            ),
            (
                "unique_nocase_desc_and_two_columns",
                format!(
                    "{t1} CREATE UNIQUE INDEX t1b ON t1(b COLLATE NOCASE DESC); CREATE INDEX t1ac ON t1(a, c); \
                     {t2} CREATE UNIQUE INDEX t2b ON t2(b COLLATE NOCASE DESC); CREATE INDEX t2ac ON t2(a, c); \
                     {FILL_T1}"
                ),
            ),
            (
                "unique_constraint_autoindex",
                format!(
                    "CREATE TABLE t1(id INTEGER PRIMARY KEY, a INTEGER, b TEXT UNIQUE, c REAL); \
                     CREATE TABLE t2(id INTEGER PRIMARY KEY, a INTEGER, b TEXT UNIQUE, c REAL); {FILL_T1}"
                ),
            ),
            // No rowid alias: with an index the rows keep the source's rowids.
            (
                "no_rowid_alias_keeps_rowids",
                "CREATE TABLE t1(id INTEGER, a INTEGER, b TEXT, c REAL); CREATE INDEX t1a ON t1(a); \
                 CREATE TABLE t2(id INTEGER, a INTEGER, b TEXT, c REAL); CREATE INDEX t2a ON t2(a); \
                 INSERT INTO t1(rowid, id, a, b, c) VALUES (5, 1, 2, 'x', 3.0), (10, 4, 5, 'y', 6.5), (20, 7, 2, 'z', 9.0);"
                    .to_owned(),
            ),
            // Columns are matched by position, as stock matches them.
            (
                "columns_renamed_plain_index",
                format!(
                    "CREATE TABLE t1(id INTEGER PRIMARY KEY, p INTEGER, q TEXT, r REAL); CREATE INDEX t1p ON t1(p); \
                     {t2} CREATE INDEX t2a ON t2(a); {FILL_T1}"
                ),
            ),
            (
                "expression_and_partial_indexes",
                format!(
                    "{t1} CREATE INDEX t1e ON t1(a + 1); CREATE INDEX t1p ON t1(b) WHERE a > 500; \
                     {t2} CREATE INDEX t2e ON t2(a + 1); CREATE INDEX t2p ON t2(b) WHERE a > 500; {FILL_T1}"
                ),
            ),
            (
                "source_has_more_indexes",
                format!(
                    "{t1} CREATE INDEX t1a ON t1(a); CREATE INDEX t1b ON t1(b); CREATE INDEX t1c ON t1(c); \
                     {t2} CREATE INDEX t2b ON t2(b); {FILL_T1}"
                ),
            ),
            (
                "autoincrement",
                format!(
                    "CREATE TABLE t1(id INTEGER PRIMARY KEY AUTOINCREMENT, a INTEGER, b TEXT, c REAL); \
                     CREATE INDEX t1a ON t1(a); \
                     CREATE TABLE t2(id INTEGER PRIMARY KEY AUTOINCREMENT, a INTEGER, b TEXT, c REAL); \
                     CREATE INDEX t2a ON t2(a); {FILL_T1}"
                ),
            ),
            // A rowid alias and no UNIQUE index: stock copies into a target
            // that holds rows, and so does this copy.
            (
                "target_holds_rows_plain_index",
                format!(
                    "{t1} CREATE INDEX t1a ON t1(a); {t2} CREATE INDEX t2a ON t2(a); {FILL_T1} \
                     INSERT INTO t2 VALUES (5001, 7, 'kept', 0.5), (5002, 993, 'kept', 1.0);"
                ),
            ),
        ];
        for (case, setup) in &cases {
            let outcome = run_copy(dir.path(), case, setup, COPY).await;
            assert!(outcome.transferred, "{case}: the copy should compile to RowData");
            assert!(outcome.stock_error.is_none(), "{case}: {:?}", outcome.stock_error);
            // Into a target that holds rows stock inserts each entry where
            // it belongs, without OPFLAG_APPEND, and the b-trees split as each
            // engine's insert splits them.
            let same = if case.starts_with("target_holds_rows") { Same::Records } else { Same::Tree };
            assert_same_target(&outcome, same, case);
            if same == Same::Records {
                assert_table_tree_as_row_by_row(dir.path(), case, setup, &outcome).await;
            }
            if *case == "autoincrement" {
                let sequence = "SELECT name, seq FROM sqlite_sequence ORDER BY name;";
                assert_eq!(
                    stock_rows(&outcome.fsqlite_file, sequence),
                    stock_rows(&outcome.stock_file, sequence),
                    "{case}: sqlite_sequence"
                );
            }
        }
    });
}

/// A target that has to be empty for the copy and holds a row is copied row
/// by row, as stock decides at run time: a UNIQUE index checks each copied
/// key against the rows already there, and a table without a rowid alias
/// gives the copied rows new rowids. Copying the stored entries would skip
/// the check, or keep the source's rowids, which the target's row already
/// holds.
#[test]
fn indexed_target_holding_a_row_is_copied_row_by_row() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("tempdir");
        let unique = format!(
            "CREATE TABLE t1(id INTEGER PRIMARY KEY, a INTEGER, b TEXT, c REAL); CREATE UNIQUE INDEX t1b ON t1(b); \
             CREATE TABLE t2(id INTEGER PRIMARY KEY, a INTEGER, b TEXT, c REAL); CREATE UNIQUE INDEX t2b ON t2(b); \
             {FILL_T1}"
        );
        let conflict = format!("{unique} INSERT INTO t2 VALUES (5000, 0, 'row-7', 0.5);");
        let outcome = run_copy(dir.path(), "unique_key_already_there", &conflict, COPY).await;
        assert!(outcome.transferred, "the copy and its row-by-row path are one program");
        let stock_error = outcome.stock_error.clone().expect("stock fails the copy");
        let fsqlite_error = outcome.fsqlite_error.clone().expect("fsqlite fails the copy");
        assert!(stock_error.contains("UNIQUE constraint failed: t2.b"), "{stock_error}");
        assert!(fsqlite_error.contains("UNIQUE constraint failed: t2.b"), "{fsqlite_error}");
        assert_same_target(&outcome, Same::Tree, "unique_key_already_there");
        assert_eq!(stock_rows(&outcome.fsqlite_file, PROBE).len(), 1);

        let other_key = format!("{unique} INSERT INTO t2 VALUES (5000, 0, 'kept', 0.5);");
        let outcome = run_copy(dir.path(), "unique_index_other_key", &other_key, COPY).await;
        assert!(outcome.stock_error.is_none(), "{:?}", outcome.stock_error);
        assert_same_target(&outcome, Same::Records, "unique_index_other_key");
        assert_table_tree_as_row_by_row(dir.path(), "unique_index_other_key", &other_key, &outcome).await;
        assert_eq!(stock_rows(&outcome.fsqlite_file, PROBE).len(), 2001);

        let no_alias = "CREATE TABLE t1(id INTEGER, a INTEGER, b TEXT, c REAL); CREATE INDEX t1a ON t1(a); \
                        CREATE TABLE t2(id INTEGER, a INTEGER, b TEXT, c REAL); CREATE INDEX t2a ON t2(a); \
                        INSERT INTO t1 VALUES (1, 2, 'x', 3.0), (4, 5, 'y', 6.5), (7, 2, 'z', 9.0); \
                        INSERT INTO t2 VALUES (0, 2, 'kept', 0.5);";
        let outcome = run_copy(dir.path(), "no_rowid_alias_new_rowids", no_alias, COPY).await;
        assert!(outcome.stock_error.is_none(), "{:?}", outcome.stock_error);
        assert_same_target(&outcome, Same::Tree, "no_rowid_alias_new_rowids");
        assert_eq!(stock_rows(&outcome.fsqlite_file, PROBE).len(), 4);
    });
}
