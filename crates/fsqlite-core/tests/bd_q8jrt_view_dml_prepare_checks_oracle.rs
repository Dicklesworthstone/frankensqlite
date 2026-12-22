//! bd-q8jrt: DML on a view that an INSTEAD OF trigger handles skipped checks
//! stock makes while it prepares the statement, and refused one statement
//! stock runs.
//!
//! - An UPSERT into the view ran the trigger; stock refuses it ("cannot
//!   UPSERT a view") once the source and its width check out.
//! - An INSERT's column list, a VALUES row or a SELECT that did not supply one
//!   value per view column (or per listed column) was padded with NULL or
//!   truncated; stock reports "table v has no column named zz", "all VALUES
//!   must have the same number of terms", "table v has 3 columns but 2 values
//!   were supplied" or "2 values for 1 columns".
//! - RETURNING naming no column of the view fired every trigger first and
//!   then failed "internal error: column not found: zz", or returned nothing
//!   when no row matched; stock resolves it against the view's own name (not
//!   the alias) before the first firing.
//! - A SET value naming no column failed the same internal way. Stock resolves
//!   each SET value, under the alias when there is one, then its target, and
//!   all of them before the WHERE. With an alias stock resolves the WHERE once
//!   under the view's name and once under the alias, so a qualified name in it
//!   is "no such column".
//! - SET rowid (oid, _rowid_) was refused. Stock accepts it and changes no
//!   column, but without FROM it computes the last rowid target's value first
//!   and fails "datatype mismatch" when that is not an integer. With FROM it
//!   checks column `iRowidExpr` of the row it stored (the view's columns, then
//!   the SET values) instead.
//!
//! Each statement runs on a fresh database on stock (rusqlite's bundled
//! SQLite 3.54.1) and on fsqlite, in memory and file-backed after a reopen,
//! ad hoc and prepared. Its rows (or error) and the rows of the check query
//! (`changes()`, `total_changes()`, the base table and the trigger log) must
//! match stock's. Non-vacuity: each case names the log stock's triggers
//! write, or stock's error. Cases marked control already matched.
//! Local-only: no CI workflow runs fsqlite-core integration targets.

use fsqlite_core::connection::Connection;
use fsqlite_types::value::SqliteValue;
use rusqlite::types::ValueRef;

fn tag_bytes(kind: &str, bytes: &[u8]) -> String {
    let hex: String = bytes.iter().map(|byte| format!("{byte:02x}")).collect();
    format!("{kind}:{hex}")
}

fn tag_f(value: &SqliteValue) -> String {
    match value {
        SqliteValue::Null => "NULL".to_owned(),
        SqliteValue::Integer(n) => format!("int:{n}"),
        SqliteValue::Float(f) => format!("real:{f}"),
        SqliteValue::Text(text) => tag_bytes("text", text.as_bytes_direct()),
        SqliteValue::Blob(bytes) => tag_bytes("blob", bytes),
    }
}

fn tag_r(value: ValueRef<'_>) -> String {
    match value {
        ValueRef::Null => "NULL".to_owned(),
        ValueRef::Integer(n) => format!("int:{n}"),
        ValueRef::Real(f) => format!("real:{f}"),
        ValueRef::Text(bytes) => tag_bytes("text", bytes),
        ValueRef::Blob(bytes) => tag_bytes("blob", bytes),
    }
}

/// Rows as sorted lists of tagged values, or an error's text.
type Outcome = Result<Vec<Vec<String>>, String>;

fn stock(conn: &rusqlite::Connection, sql: &str) -> Outcome {
    let run = || -> rusqlite::Result<Vec<Vec<String>>> {
        let mut statement = conn.prepare(sql)?;
        let width = statement.column_count();
        let mut rows = statement.query([])?;
        let mut out = Vec::new();
        while let Some(row) = rows.next()? {
            out.push((0..width).map(|i| tag_r(row.get_ref_unwrap(i))).collect());
        }
        Ok(out)
    };
    let mut rows = run().map_err(|error| match error {
        // The message alone: rusqlite's text adds the SQL and the offset.
        rusqlite::Error::SqliteFailure(_, Some(message))
        | rusqlite::Error::SqlInputError { msg: message, .. } => message,
        other => other.to_string(),
    })?;
    rows.sort();
    Ok(rows)
}

/// fsqlite's rows, ad hoc (`false`) or through a prepared statement (`true`).
async fn fsqlite(conn: &Connection, sql: &str, prepared: bool) -> Outcome {
    let rows = if prepared {
        match conn.prepare(sql).await {
            Ok(statement) => statement.query_with_params(&[]).await,
            Err(error) => Err(error),
        }
    } else {
        conn.query_with_params(sql, &[]).await
    };
    let mut rows: Vec<Vec<String>> = rows
        .map_err(|error| error.to_string())?
        .iter()
        .map(|row| row.values().iter().map(tag_f).collect())
        .collect();
    rows.sort();
    Ok(rows)
}

/// `v` has INSTEAD OF INSERT, UPDATE and DELETE triggers that write `base`
/// and log each firing to `audit`; `nv` has none. The last statement leaves
/// `changes()` at 2.
const SETUP: &str = "CREATE TABLE base(id INTEGER PRIMARY KEY, name TEXT, qty INT DEFAULT 0); \
     INSERT INTO base VALUES (1, 'a', 5), (2, 'b', 7), (3, 'c', 9); \
     CREATE VIEW v AS SELECT id, name, qty * 2 AS dbl FROM base; \
     CREATE TABLE audit(m); \
     CREATE TRIGGER vi INSTEAD OF INSERT ON v BEGIN \
         INSERT INTO base(id, name, qty) VALUES (new.id, new.name, new.dbl / 2); \
         INSERT INTO audit VALUES ('i:' || new.id || new.name); \
     END; \
     CREATE TRIGGER vu INSTEAD OF UPDATE ON v BEGIN \
         UPDATE base SET name = new.name, qty = new.dbl / 2 WHERE id = old.id; \
         INSERT INTO audit VALUES \
             ('u:' || old.id || old.name || '>' || new.name || '/' || new.dbl); \
     END; \
     CREATE TRIGGER vd INSTEAD OF DELETE ON v BEGIN \
         DELETE FROM base WHERE id = old.id; \
         INSERT INTO audit VALUES ('d:' || old.id); \
     END; \
     CREATE VIEW nv AS SELECT id, name FROM base; \
     CREATE TABLE ks(k); \
     INSERT INTO ks VALUES (2), (3);";

const CHECK: &str = "SELECT changes(), total_changes(), \
     (SELECT group_concat(id || name || qty, ',') FROM (SELECT * FROM base ORDER BY id)), \
     (SELECT group_concat(m, ' ') FROM (SELECT m FROM audit ORDER BY rowid))";

/// Each statement with a tagged value (the trigger log) or the error text
/// stock gives.
const CASES: &[(&str, &str)] = &[
    // UPSERT, after the source and its width.
    (
        "INSERT INTO v VALUES (1, 'u', 2) ON CONFLICT DO NOTHING",
        "cannot UPSERT a view",
    ),
    (
        "INSERT INTO v VALUES (5, 'u', 2) ON CONFLICT(id) DO UPDATE SET name = 'x'",
        "cannot UPSERT a view",
    ),
    (
        "WITH c(x) AS (SELECT 7) \
         INSERT INTO v SELECT x, 'w', 2 FROM c WHERE 1 ON CONFLICT DO NOTHING",
        "cannot UPSERT a view",
    ),
    (
        "INSERT INTO v VALUES (5, 2) ON CONFLICT DO NOTHING",
        "table v has 3 columns but 2 values were supplied",
    ),
    // An INSERT's column list and the width of its source.
    (
        "INSERT INTO v VALUES (8, 'h')",
        "table v has 3 columns but 2 values were supplied",
    ),
    (
        "INSERT INTO main.v VALUES (8, 'h')",
        "table main.v has 3 columns but 2 values were supplied",
    ),
    (
        "INSERT INTO v(id) VALUES (8, 'h')",
        "2 values for 1 columns",
    ),
    (
        "INSERT INTO v(zz) VALUES (8)",
        "table v has no column named zz",
    ),
    (
        "INSERT INTO v VALUES (8, 'h', 2), (9, 'i')",
        "all VALUES must have the same number of terms",
    ),
    (
        "INSERT INTO v SELECT * FROM ks",
        "table v has 3 columns but 1 values were supplied",
    ),
    (
        "INSERT INTO v(id, name) SELECT id + 10, name, qty FROM base",
        "3 values for 2 columns",
    ),
    // control: the rowid may be listed, and goes nowhere.
    (
        "INSERT INTO v(rowid, id, name, dbl) VALUES (5, 5, 'rw', 2)",
        "text:693a357277",
    ),
    // RETURNING names the view's own columns, before the first firing.
    (
        "INSERT INTO v VALUES (4, 'd', 22) RETURNING zz",
        "no such column: zz",
    ),
    (
        "UPDATE v SET name = 'q' WHERE id = 1 RETURNING v.zz",
        "no such column: v.zz",
    ),
    (
        "UPDATE v SET name = 'q' WHERE id = 1 RETURNING oid",
        "no such column: oid",
    ),
    (
        "UPDATE v SET name = 'q' WHERE id = 1 RETURNING base.id",
        "no such column: base.id",
    ),
    (
        "UPDATE v AS t SET name = 'q' WHERE id = 1 RETURNING t.name",
        "no such column: t.name",
    ),
    (
        "DELETE FROM v WHERE id = 1 RETURNING *, rowid",
        "no such column: rowid",
    ),
    (
        "DELETE FROM v AS t WHERE id = 1 RETURNING t.name",
        "no such column: t.name",
    ),
    (
        "UPDATE v SET name = 'q' WHERE 0 RETURNING zz",
        "no such column: zz",
    ),
    ("DELETE FROM v WHERE 0 RETURNING zz", "no such column: zz"),
    (
        "INSERT INTO v SELECT * FROM v WHERE 0 RETURNING zz",
        "no such column: zz",
    ),
    (
        "UPDATE v SET name = 'q' FROM ks WHERE ks.k = v.id RETURNING zz",
        "no such column: zz",
    ),
    // control: the WHERE is resolved first.
    (
        "UPDATE v SET name = 'q' WHERE yy = 1 RETURNING zz",
        "no such column: yy",
    ),
    // control: the view's name, unaliased, in RETURNING.
    (
        "UPDATE v AS t SET name = 'q' WHERE id = 1 RETURNING v.name, name",
        "text:753a31613e712f3130",
    ),
    (
        "DELETE FROM v AS t WHERE id = 1 RETURNING v.name",
        "text:643a31",
    ),
    // SET values, each before its target and all before the WHERE.
    ("UPDATE v SET name = zz WHERE id = 1", "no such column: zz"),
    (
        "UPDATE v SET name = v.zz WHERE id = 1",
        "no such column: v.zz",
    ),
    ("UPDATE v SET zz = yy", "no such column: yy"),
    ("UPDATE v SET name = zz WHERE yy = 1", "no such column: zz"),
    (
        "UPDATE v SET name = name || rowid WHERE id = 1",
        "no such column: rowid",
    ),
    ("UPDATE v SET name = max(zz)", "no such column: zz"),
    (
        "UPDATE v AS t SET name = t.name || 'x' WHERE id = 1",
        "text:753a31613e61782f3130",
    ),
    (
        "UPDATE v AS t SET name = v.name WHERE id = 1",
        "no such column: v.name",
    ),
    // With an alias, a qualified name in the WHERE resolves nowhere.
    (
        "UPDATE v AS t SET name = 'q' WHERE t.id = 1",
        "no such column: t.id",
    ),
    (
        "UPDATE v AS t SET name = 'q' WHERE main.v.id = 1",
        "no such column: main.v.id",
    ),
    ("DELETE FROM v AS t WHERE t.id = 1", "no such column: t.id"),
    // control: without one it resolves.
    (
        "UPDATE v SET name = 'q' WHERE main.v.id = 1",
        "text:753a31613e712f3130",
    ),
    // SET rowid without FROM: the last rowid target, first, an integer.
    (
        "UPDATE v SET rowid = 9 WHERE id = 1",
        "text:753a31613e612f3130",
    ),
    (
        "UPDATE v SET (rowid, name) = (9, 'q') WHERE id = 1",
        "text:753a31613e712f3130",
    ),
    (
        "UPDATE v SET oid = '7', name = 'q' WHERE id = 1",
        "text:753a31613e712f3130",
    ),
    (
        "UPDATE v SET _rowid_ = 2.0 WHERE id = 1",
        "text:753a31613e612f3130",
    ),
    (
        "UPDATE v SET rowid = 'abc' WHERE id = 1",
        "datatype mismatch",
    ),
    (
        "UPDATE v SET rowid = NULL WHERE id = 1",
        "datatype mismatch",
    ),
    (
        "UPDATE v SET name = 'q' || id, rowid = CASE id WHEN 3 THEN 'bad' ELSE id END \
         WHERE id >= 1",
        "datatype mismatch",
    ),
    (
        "UPDATE v SET name = abs(-9223372036854775807 - 1), rowid = 'abc' WHERE id = 1",
        "datatype mismatch",
    ),
    (
        "UPDATE v SET rowid = 'bad', rowid = 1 WHERE id = 1",
        "text:753a31613e612f3130",
    ),
    (
        "UPDATE v SET rowid = 1, rowid = 'bad' WHERE id = 1",
        "datatype mismatch",
    ),
    (
        "UPDATE v SET rowid = (SELECT 'x' FROM ks), name = (SELECT count(*) FROM audit) \
         WHERE id = 1",
        "datatype mismatch",
    ),
    (
        "UPDATE v SET rowid = (SELECT max(k) FROM ks), name = (SELECT count(*) FROM audit) \
         WHERE id = 1",
        "text:753a31613e302f3130",
    ),
    // SET rowid with FROM: column iRowidExpr of the stored row.
    (
        "UPDATE v SET rowid = 9 FROM ks WHERE ks.k = v.id",
        "text:753a32623e622f313420753a33633e632f3138",
    ),
    (
        "UPDATE v SET rowid = 'abc' FROM ks WHERE ks.k = v.id",
        "text:753a32623e622f313420753a33633e632f3138",
    ),
    (
        "UPDATE v SET name = 'q', rowid = 5 FROM ks WHERE ks.k = v.id",
        "datatype mismatch",
    ),
    (
        "UPDATE v SET dbl = 1, name = 'q', rowid = 5 FROM ks WHERE ks.k = v.id",
        "text:753a32623e712f3120753a33633e712f31",
    ),
    (
        "UPDATE v SET name = 'q', dbl = 4, id = 7, rowid = 'x' FROM ks WHERE ks.k = v.id",
        "datatype mismatch",
    ),
    // control: this already matched.
    (
        "UPDATE nv SET rowid = 9",
        "cannot modify nv because it is a view",
    ),
];

/// A stock connection and an fsqlite connection holding `SETUP`. File-backed,
/// both are closed and reopened first, so both start with zero change counts
/// and fsqlite's view and triggers are the ones its schema reload rebuilds.
async fn open_pair(
    dir: &tempfile::TempDir,
    file_backed: bool,
) -> (Connection, rusqlite::Connection) {
    if file_backed {
        let path = dir.path().join("f.db");
        let path = path.to_str().unwrap();
        let f = Connection::open(path).await.unwrap();
        f.execute_batch(SETUP).await.unwrap();
        f.close().await.unwrap();
        let f = Connection::open(path).await.unwrap();
        let r_path = dir.path().join("r.db");
        rusqlite::Connection::open(&r_path)
            .unwrap()
            .execute_batch(SETUP)
            .unwrap();
        let r = rusqlite::Connection::open(&r_path).unwrap();
        (f, r)
    } else {
        let f = Connection::open(":memory:").await.unwrap();
        f.execute_batch(SETUP).await.unwrap();
        let r = rusqlite::Connection::open_in_memory().unwrap();
        r.execute_batch(SETUP).unwrap();
        (f, r)
    }
}

#[test]
fn instead_of_view_dml_prepare_checks_match_stock() {
    asupersync::test_utils::run_test(|| async {
        let mut diffs = Vec::new();
        for file_backed in [false, true] {
            for &(sql, needle) in CASES {
                for prepared in [false, true] {
                    let dir = tempfile::tempdir().unwrap();
                    let (f, r) = open_pair(&dir, file_backed).await;
                    let expected = (stock(&r, sql), stock(&r, CHECK));
                    assert!(
                        format!("{expected:?}").contains(&format!("\"{needle}\"")),
                        "stock: {sql} -> {expected:?} lacks {needle}"
                    );
                    let returned = fsqlite(&f, sql, prepared).await;
                    let actual = (returned, fsqlite(&f, CHECK, false).await);
                    if actual != expected {
                        diffs.push(format!(
                            "file={file_backed} prepared={prepared} {sql}: \
                             fsqlite={actual:?}, stock={expected:?}"
                        ));
                    }
                    f.close().await.unwrap();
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
