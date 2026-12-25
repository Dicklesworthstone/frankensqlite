//! bd-delete-index-eq / bd-update-index-eq (parameterized): `DELETE|UPDATE ... WHERE <single-col-int-
//! indexed> = ?1 [AND <residual>]` seeks the index for a PLACEHOLDER value. The probe is coerced to the
//! column's INTEGER affinity (`Opcode::Affinity`), so a runtime integer / real / text / null bound seeks
//! authoritatively — verified against C SQLite across bound value types via prepared execution.
//!
//! `dml_index_seeks_*` cover the other ways a WHERE can use an index (ranges, key prefixes, IN lists,
//! IS NULL, patterns, ORs), and `dml_reads_its_rows_through_the_index_that_narrows_most` which index
//! each filter takes.
use fsqlite::Connection;
use fsqlite_types::SqliteValue;
fn render(v: &SqliteValue) -> String {
    match v {
        SqliteValue::Null => "NULL".to_owned(),
        SqliteValue::Integer(n) => n.to_string(),
        SqliteValue::Float(f) => format!("{f:?}"),
        SqliteValue::Text(s) => format!("'{s}'"),
        SqliteValue::Blob(b) => format!(
            "X'{}'",
            b.iter().map(|x| format!("{x:02X}")).collect::<String>()
        ),
    }
}
async fn frank_state(c: &Connection) -> Vec<Vec<String>> {
    let mut r: Vec<Vec<String>> = c
        .query("SELECT id, a, c, x FROM t")
        .await
        .unwrap()
        .iter()
        .map(|row| row.values().iter().map(render).collect())
        .collect();
    r.sort();
    r
}
fn sqlite_state(c: &rusqlite::Connection) -> Vec<Vec<String>> {
    let mut stmt = c.prepare("SELECT id, a, c, x FROM t").unwrap();
    let mut r: Vec<Vec<String>> = stmt
        .query_map([], |row| {
            Ok((0..4)
                .map(|i| match row.get_unwrap::<_, rusqlite::types::Value>(i) {
                    rusqlite::types::Value::Null => "NULL".to_owned(),
                    rusqlite::types::Value::Integer(x) => x.to_string(),
                    rusqlite::types::Value::Real(f) => format!("{f:?}"),
                    rusqlite::types::Value::Text(s) => format!("'{s}'"),
                    rusqlite::types::Value::Blob(b) => format!(
                        "X'{}'",
                        b.iter().map(|x| format!("{x:02X}")).collect::<String>()
                    ),
                })
                .collect::<Vec<_>>())
        })
        .unwrap()
        .map(Result::unwrap)
        .collect();
    r.sort();
    r
}
async fn has_op(c: &Connection, sql: &str, prefix: &str) -> bool {
    c.query(&format!("EXPLAIN {sql}")).await.unwrap().iter().any(|row| matches!(row.values().get(1), Some(SqliteValue::Text(o)) if o.to_string().starts_with(prefix)))
}
async fn fresh() -> (Connection, rusqlite::Connection) {
    let f = Connection::open(":memory:").await.unwrap();
    let r = rusqlite::Connection::open_in_memory().unwrap();
    for s in [
        "CREATE TABLE t (id INTEGER PRIMARY KEY, a INTEGER, c INTEGER, x TEXT);",
        "CREATE INDEX idx_c ON t(c);",
    ] {
        f.execute(s).await.unwrap();
        r.execute_batch(s).unwrap();
    }
    for i in 1..=300_i64 {
        let cc = if i % 13 == 0 {
            "NULL".to_owned()
        } else {
            format!("{}", i % 12)
        };
        let s = format!(
            "INSERT INTO t VALUES ({i}, {}, {}, 'v{}');",
            i % 20,
            cc,
            i % 7
        );
        f.execute(&s).await.unwrap();
        r.execute_batch(&s).unwrap();
    }
    (f, r)
}
fn to_rusqlite(v: &SqliteValue) -> rusqlite::types::Value {
    match v {
        SqliteValue::Null => rusqlite::types::Value::Null,
        SqliteValue::Integer(n) => rusqlite::types::Value::Integer(*n),
        SqliteValue::Float(f) => rusqlite::types::Value::Real(*f),
        SqliteValue::Text(s) => rusqlite::types::Value::Text(s.to_string()),
        SqliteValue::Blob(b) => rusqlite::types::Value::Blob(b.to_vec()),
    }
}
// Run a parameterized DML on both engines and diff the resulting table state.
async fn check_param(dml: &str, params: &[SqliteValue], no_rewind: bool) {
    let (f, r) = fresh().await;
    if no_rewind {
        assert!(
            !has_op(&f, dml, "Rewind").await,
            "parameterized index-eq must not full-scan (Rewind): `{dml}`"
        );
    }
    f.execute_with_params(dml, params)
        .await
        .unwrap_or_else(|e| panic!("frank `{dml}` params {params:?}: {e}"));
    let rparams: Vec<rusqlite::types::Value> = params.iter().map(to_rusqlite).collect();
    r.execute(dml, rusqlite::params_from_iter(rparams.iter()))
        .unwrap();
    assert_eq!(
        frank_state(&f).await,
        sqlite_state(&r),
        "state diverged after `{dml}` params {params:?}"
    );
}
#[test]
fn dml_index_eq_param_matches_sqlite() {
    asupersync::test_utils::run_test(|| async {
        let sv = |v: SqliteValue| v;
        // Bare `c = ?1` across bound value types — affinity coercion must make each seek authoritative.
        check_param(
            "DELETE FROM t WHERE c = ?1",
            &[sv(SqliteValue::Integer(5))],
            true,
        )
        .await; // integer -> c=5
        check_param(
            "DELETE FROM t WHERE c = ?1",
            &[sv(SqliteValue::Integer(0))],
            true,
        )
        .await; // many matches
        check_param(
            "DELETE FROM t WHERE c = ?1",
            &[sv(SqliteValue::Integer(999))],
            true,
        )
        .await; // no match
        check_param(
            "DELETE FROM t WHERE c = ?1",
            &[sv(SqliteValue::Float(5.0))],
            true,
        )
        .await; // real 5.0 -> 5
        check_param(
            "DELETE FROM t WHERE c = ?1",
            &[sv(SqliteValue::Float(5.5))],
            true,
        )
        .await; // real 5.5 -> no match
        check_param(
            "DELETE FROM t WHERE c = ?1",
            &[sv(SqliteValue::Text("5".into()))],
            true,
        )
        .await; // text '5' -> 5
        check_param(
            "DELETE FROM t WHERE c = ?1",
            &[sv(SqliteValue::Text("abc".into()))],
            true,
        )
        .await; // text 'abc' -> no match
        check_param("DELETE FROM t WHERE c = ?1", &[sv(SqliteValue::Null)], true).await; // NULL -> matches nothing
        // UPDATE with a parameterized eq (and one that rewrites the indexed column).
        check_param(
            "UPDATE t SET x = ?2 WHERE c = ?1",
            &[
                sv(SqliteValue::Integer(7)),
                sv(SqliteValue::Text("z".into())),
            ],
            true,
        )
        .await;
        check_param(
            "UPDATE t SET c = ?2 WHERE c = ?1",
            &[sv(SqliteValue::Integer(3)), sv(SqliteValue::Integer(103))],
            true,
        )
        .await;
        // Parameterized eq + residual: `c = ?1 AND a > ?2`.
        check_param(
            "DELETE FROM t WHERE c = ?1 AND a > ?2",
            &[sv(SqliteValue::Integer(5)), sv(SqliteValue::Integer(10))],
            true,
        )
        .await;
        check_param(
            "UPDATE t SET x = 'r' WHERE c = ?1 AND a < ?2",
            &[sv(SqliteValue::Integer(0)), sv(SqliteValue::Integer(8))],
            true,
        )
        .await;
    });
}

// TEXT-affinity ('B') indexed column: the probe is coerced to TEXT affinity so `name = <int/text>` seeks
// like the full-scan filter. Only a BINARY collation is admitted (NOCASE declines).
async fn fresh_text(collation: &str) -> (Connection, rusqlite::Connection) {
    let f = Connection::open(":memory:").await.unwrap();
    let r = rusqlite::Connection::open_in_memory().unwrap();
    let ddl = [
        "CREATE TABLE ut (id INTEGER PRIMARY KEY, name TEXT, a INTEGER);".to_owned(),
        format!("CREATE INDEX idx_name ON ut(name{collation});"),
    ];
    for s in &ddl {
        f.execute(s).await.unwrap();
        r.execute_batch(s).unwrap();
    }
    for i in 1..=300_i64 {
        // Half the rows get a 'n<k>' name, half a bare numeric-text '<k>' name (so an integer bound coerces
        // to text and can match), with a few NULLs.
        let name = if i % 11 == 0 {
            "NULL".to_owned()
        } else if i % 2 == 0 {
            format!("'n{}'", i % 20)
        } else {
            format!("'{}'", i % 20)
        };
        let s = format!("INSERT INTO ut VALUES ({i}, {name}, {});", i % 7);
        f.execute(&s).await.unwrap();
        r.execute_batch(&s).unwrap();
    }
    (f, r)
}
async fn ut_state_f(c: &Connection) -> Vec<Vec<String>> {
    let mut r: Vec<Vec<String>> = c
        .query("SELECT id, name, a FROM ut")
        .await
        .unwrap()
        .iter()
        .map(|row| row.values().iter().map(render).collect())
        .collect();
    r.sort();
    r
}
fn ut_state_r(c: &rusqlite::Connection) -> Vec<Vec<String>> {
    let mut stmt = c.prepare("SELECT id, name, a FROM ut").unwrap();
    let mut r: Vec<Vec<String>> = stmt
        .query_map([], |row| {
            Ok((0..3)
                .map(|i| match row.get_unwrap::<_, rusqlite::types::Value>(i) {
                    rusqlite::types::Value::Null => "NULL".to_owned(),
                    rusqlite::types::Value::Integer(x) => x.to_string(),
                    rusqlite::types::Value::Real(f) => format!("{f:?}"),
                    rusqlite::types::Value::Text(s) => format!("'{s}'"),
                    rusqlite::types::Value::Blob(b) => format!(
                        "X'{}'",
                        b.iter().map(|x| format!("{x:02X}")).collect::<String>()
                    ),
                })
                .collect::<Vec<_>>())
        })
        .unwrap()
        .map(Result::unwrap)
        .collect();
    r.sort();
    r
}
async fn check_text(collation: &str, dml: &str, params: &[SqliteValue], no_rewind: bool) {
    let (f, r) = fresh_text(collation).await;
    if no_rewind {
        assert!(
            !has_op(&f, dml, "Rewind").await,
            "text index-eq must not full-scan (Rewind): `{dml}` [{collation}]"
        );
    } else {
        assert!(
            has_op(&f, dml, "Rewind").await,
            "control should full-scan: `{dml}` [{collation}]"
        );
    }
    f.execute_with_params(dml, params)
        .await
        .unwrap_or_else(|e| panic!("frank `{dml}`: {e}"));
    let rparams: Vec<rusqlite::types::Value> = params.iter().map(to_rusqlite).collect();
    r.execute(dml, rusqlite::params_from_iter(rparams.iter()))
        .unwrap();
    assert_eq!(
        ut_state_f(&f).await,
        ut_state_r(&r),
        "state diverged after `{dml}` params {params:?} [{collation}]"
    );
}
#[test]
fn dml_index_eq_param_text_matches_sqlite() {
    asupersync::test_utils::run_test(|| async {
        // BINARY-collation TEXT index: seeks with an Affinity('B')-coerced probe, no Rewind.
        check_text(
            "",
            "DELETE FROM ut WHERE name = ?1",
            &[SqliteValue::Text("n5".into())],
            true,
        )
        .await; // text -> 'n5'
        check_text(
            "",
            "DELETE FROM ut WHERE name = ?1",
            &[SqliteValue::Text("5".into())],
            true,
        )
        .await; // text -> '5'
        check_text(
            "",
            "DELETE FROM ut WHERE name = ?1",
            &[SqliteValue::Integer(5)],
            true,
        )
        .await; // int 5 -> TEXT '5'
        check_text(
            "",
            "DELETE FROM ut WHERE name = ?1",
            &[SqliteValue::Text("nope".into())],
            true,
        )
        .await; // no match
        check_text(
            "",
            "DELETE FROM ut WHERE name = ?1",
            &[SqliteValue::Null],
            true,
        )
        .await; // NULL -> none
        check_text(
            "",
            "UPDATE ut SET a = a + 1 WHERE name = ?1",
            &[SqliteValue::Text("n3".into())],
            true,
        )
        .await;
        check_text(
            "",
            "DELETE FROM ut WHERE name = ?1 AND a > ?2",
            &[SqliteValue::Text("5".into()), SqliteValue::Integer(2)],
            true,
        )
        .await; // + residual
        check_text("", "DELETE FROM ut WHERE 'n7' = name", &[], true).await; // literal value on the LHS, no params
        // NOCASE index declines to a full scan (the coerced probe cannot agree with a NOCASE seek), stays correct.
        check_text(
            " COLLATE NOCASE",
            "DELETE FROM ut WHERE name = ?1",
            &[SqliteValue::Text("N5".into())],
            false,
        )
        .await;
        check_text(
            " COLLATE NOCASE",
            "DELETE FROM ut WHERE name = ?1",
            &[SqliteValue::Integer(5)],
            false,
        )
        .await;
    });
}

// REAL ('E') and NUMERIC ('C') affinity indexed columns.
async fn fresh_num() -> (Connection, rusqlite::Connection) {
    let f = Connection::open(":memory:").await.unwrap();
    let r = rusqlite::Connection::open_in_memory().unwrap();
    for s in [
        "CREATE TABLE nt (id INTEGER PRIMARY KEY, amt REAL, qty NUMERIC, a INTEGER);",
        "CREATE INDEX idx_amt ON nt(amt);",
        "CREATE INDEX idx_qty ON nt(qty);",
    ] {
        f.execute(s).await.unwrap();
        r.execute_batch(s).unwrap();
    }
    for i in 1..=200_i64 {
        let amt = format!("{}.{}", i % 10, if i % 2 == 0 { 0 } else { 5 }); // '0.0','1.5',... incl. whole reals
        let s = format!("INSERT INTO nt VALUES ({i}, {amt}, {}, {});", i % 15, i % 7);
        f.execute(&s).await.unwrap();
        r.execute_batch(&s).unwrap();
    }
    (f, r)
}
async fn nt_state_f(c: &Connection) -> Vec<Vec<String>> {
    let mut r: Vec<Vec<String>> = c
        .query("SELECT id, amt, qty, a FROM nt")
        .await
        .unwrap()
        .iter()
        .map(|row| row.values().iter().map(render).collect())
        .collect();
    r.sort();
    r
}
fn nt_state_r(c: &rusqlite::Connection) -> Vec<Vec<String>> {
    let mut stmt = c.prepare("SELECT id, amt, qty, a FROM nt").unwrap();
    let mut r: Vec<Vec<String>> = stmt
        .query_map([], |row| {
            Ok((0..4)
                .map(|i| match row.get_unwrap::<_, rusqlite::types::Value>(i) {
                    rusqlite::types::Value::Null => "NULL".to_owned(),
                    rusqlite::types::Value::Integer(x) => x.to_string(),
                    rusqlite::types::Value::Real(f) => format!("{f:?}"),
                    rusqlite::types::Value::Text(s) => format!("'{s}'"),
                    rusqlite::types::Value::Blob(b) => format!(
                        "X'{}'",
                        b.iter().map(|x| format!("{x:02X}")).collect::<String>()
                    ),
                })
                .collect::<Vec<_>>())
        })
        .unwrap()
        .map(Result::unwrap)
        .collect();
    r.sort();
    r
}
async fn check_num(dml: &str, params: &[SqliteValue], no_rewind: bool) {
    let (f, r) = fresh_num().await;
    if no_rewind {
        assert!(
            !has_op(&f, dml, "Rewind").await,
            "numeric index-eq must not full-scan: `{dml}`"
        );
    }
    f.execute_with_params(dml, params)
        .await
        .unwrap_or_else(|e| panic!("frank `{dml}`: {e}"));
    let rparams: Vec<rusqlite::types::Value> = params.iter().map(to_rusqlite).collect();
    r.execute(dml, rusqlite::params_from_iter(rparams.iter()))
        .unwrap();
    assert_eq!(
        nt_state_f(&f).await,
        nt_state_r(&r),
        "state diverged after `{dml}` params {params:?}"
    );
}
#[test]
fn dml_index_eq_param_numeric_matches_sqlite() {
    asupersync::test_utils::run_test(|| async {
        // REAL ('E'): whole-number and fractional reals, plus int/text bounds coerced to REAL.
        check_num(
            "DELETE FROM nt WHERE amt = ?1",
            &[SqliteValue::Float(3.0)],
            true,
        )
        .await; // real 3.0 (whole)
        check_num(
            "DELETE FROM nt WHERE amt = ?1",
            &[SqliteValue::Integer(3)],
            true,
        )
        .await; // int 3 -> REAL 3.0
        check_num(
            "DELETE FROM nt WHERE amt = ?1",
            &[SqliteValue::Float(3.5)],
            true,
        )
        .await; // fractional
        check_num(
            "DELETE FROM nt WHERE amt = ?1",
            &[SqliteValue::Text("3.0".into())],
            true,
        )
        .await; // text -> 3.0
        check_num(
            "DELETE FROM nt WHERE amt = ?1",
            &[SqliteValue::Float(99.9)],
            true,
        )
        .await; // no match
        check_num("DELETE FROM nt WHERE amt = ?1", &[SqliteValue::Null], true).await; // NULL -> none
        check_num(
            "UPDATE nt SET a = a + 1 WHERE amt = ?1",
            &[SqliteValue::Float(2.0)],
            true,
        )
        .await;
        // NUMERIC ('C'): whole numbers stored as integers.
        check_num(
            "DELETE FROM nt WHERE qty = ?1",
            &[SqliteValue::Integer(5)],
            true,
        )
        .await; // int 5
        check_num(
            "DELETE FROM nt WHERE qty = ?1",
            &[SqliteValue::Float(5.0)],
            true,
        )
        .await; // real 5.0 -> NUMERIC 5
        check_num(
            "DELETE FROM nt WHERE qty = ?1 AND a > ?2",
            &[SqliteValue::Integer(3), SqliteValue::Integer(2)],
            true,
        )
        .await; // + residual
    });
}

/// A key of each affinity and collation, with NULLs, and values of every
/// storage class; composite, descending and partial indexes.
const SEEK_SCHEMA: [&str; 10] = [
    "CREATE TABLE s(id INTEGER PRIMARY KEY, a INTEGER, b INTEGER, t TEXT, \
     n TEXT COLLATE NOCASE, r REAL, g, v TEXT)",
    "CREATE INDEX s_ab ON s(a, b)",
    "CREATE INDEX s_b ON s(b)",
    "CREATE INDEX s_t ON s(t)",
    "CREATE INDEX s_n ON s(n)",
    "CREATE INDEX s_r ON s(r)",
    "CREATE INDEX s_g ON s(g)",
    "CREATE INDEX s_vb ON s(v DESC, b)",
    "CREATE INDEX s_ar ON s(a, r) WHERE b > 5",
    "WITH RECURSIVE i(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM i WHERE i < 120) \
     INSERT INTO s SELECT i, \
       CASE WHEN i % 11 = 0 THEN NULL ELSE i % 9 END, \
       CASE WHEN i % 7 = 0 THEN NULL ELSE i % 13 END, \
       CASE WHEN i % 10 = 0 THEN NULL WHEN i % 6 = 0 THEN CAST('k' || (i % 12) AS BLOB) \
            ELSE 'k' || (i % 12) END, \
       CASE i % 4 WHEN 0 THEN 'K' || (i % 8) WHEN 1 THEN 'k' || (i % 8) WHEN 2 THEN '' || (i % 8) END, \
       CASE WHEN i % 5 = 0 THEN NULL ELSE (i % 16) / 2.0 END, \
       CASE i % 5 WHEN 0 THEN i % 8 WHEN 1 THEN '' || (i % 8) WHEN 2 THEN CAST('' || (i % 8) AS BLOB) \
            WHEN 3 THEN (i % 8) / 2.0 END, \
       'v' || (i % 6) \
     FROM i",
];

/// [`SEEK_SCHEMA`] in both engines, ours refusing every statement it cannot
/// compile.
async fn seek_databases() -> (Connection, rusqlite::Connection) {
    let f = Connection::open(":memory:").await.unwrap();
    let r = rusqlite::Connection::open_in_memory().unwrap();
    for sql in SEEK_SCHEMA {
        f.execute(sql).await.unwrap();
        r.execute_batch(sql).unwrap();
    }
    f.execute("PRAGMA fsqlite.parity_cert_strict = ON")
        .await
        .unwrap();
    (f, r)
}

async fn frank_table(c: &Connection, sql: &str, params: &[SqliteValue]) -> Vec<Vec<String>> {
    c.query_with_params(sql, params)
        .await
        .unwrap_or_else(|error| panic!("`{sql}` {params:?}: {error}"))
        .iter()
        .map(|row| row.values().iter().map(render).collect())
        .collect()
}

fn sqlite_table(c: &rusqlite::Connection, sql: &str, params: &[SqliteValue]) -> Vec<Vec<String>> {
    let mut stmt = c.prepare(sql).unwrap();
    let width = stmt.column_count();
    let mut rows = stmt
        .query(rusqlite::params_from_iter(params.iter().map(to_rusqlite)))
        .unwrap();
    let mut table = Vec::new();
    while let Some(row) = rows.next().unwrap() {
        table.push(
            (0..width)
                .map(|column| match row.get_unwrap(column) {
                    rusqlite::types::Value::Null => "NULL".to_owned(),
                    rusqlite::types::Value::Integer(x) => x.to_string(),
                    rusqlite::types::Value::Real(x) => format!("{x:?}"),
                    rusqlite::types::Value::Text(x) => format!("'{x}'"),
                    rusqlite::types::Value::Blob(x) => format!(
                        "X'{}'",
                        x.iter()
                            .map(|byte| format!("{byte:02X}"))
                            .collect::<String>()
                    ),
                })
                .collect(),
        );
    }
    table
}

/// Delete and update the rows of `filter`, each in a transaction that is
/// rolled back: the count of changed rows, the RETURNING rows, the table, and
/// the entries of every index must be SQLite's.
async fn check_filter(
    f: &Connection,
    r: &rusqlite::Connection,
    filter: &str,
    values: &[SqliteValue],
) {
    // SQLite refuses more values than the statement has parameters.
    let parameters = (1..=values.len())
        .filter(|number| filter.contains(&format!("?{number}")))
        .max()
        .unwrap_or(0);
    let params = &values[..parameters];
    for (dml, returns) in [
        ("DELETE FROM s", false),
        ("UPDATE s SET v = v || '!'", false),
        // Each index's keys move while the statement runs.
        (
            "UPDATE s SET a = a + 1, b = b + 1, t = t || 'z', n = n || 'z', r = r + 1, g = g + 1",
            false,
        ),
        ("UPDATE s SET id = id + 1000, b = 3", false),
        ("DELETE FROM s", true),
    ] {
        let returning = if returns { " RETURNING id, b, v" } else { "" };
        let dml = format!("{dml} WHERE {filter}{returning}");
        f.execute("BEGIN").await.unwrap();
        r.execute_batch("BEGIN").unwrap();
        if returns {
            let mut got = frank_table(f, &dml, params).await;
            let mut want = sqlite_table(r, &dml, params);
            got.sort();
            want.sort();
            assert_eq!(got, want, "rows returned by `{dml}` {params:?}");
        } else {
            let got = f
                .execute_with_params(&dml, params)
                .await
                .unwrap_or_else(|error| panic!("`{dml}` {params:?}: {error}"));
            let want = r
                .execute(
                    &dml,
                    rusqlite::params_from_iter(params.iter().map(to_rusqlite)),
                )
                .unwrap();
            assert_eq!(got, want, "rows changed by `{dml}` {params:?}");
        }
        let table = "SELECT * FROM s ORDER BY id";
        assert_eq!(
            frank_table(f, table, &[]).await,
            sqlite_table(r, table, &[]),
            "table after `{dml}` {params:?}"
        );
        assert_eq!(
            frank_table(f, "PRAGMA integrity_check", &[]).await,
            [["'ok'"]],
            "indexes after `{dml}` {params:?}"
        );
        f.execute("ROLLBACK").await.unwrap();
        r.execute_batch("ROLLBACK").unwrap();
    }
}

/// Every form of a term on one indexed column, for a key of each affinity and
/// collation and values of each storage class.
#[test]
fn dml_index_seeks_on_one_column_match_sqlite() {
    asupersync::test_utils::run_test(|| async {
        let text = |s: &str| SqliteValue::Text(s.into());
        let integer = SqliteValue::Integer;
        let values = [
            [integer(3), integer(7), integer(5)],
            [
                SqliteValue::Float(3.5),
                SqliteValue::Float(2.0),
                SqliteValue::Float(7.0),
            ],
            [text("3"), text("7"), text("5.0")],
            [text("k3"), text("k7"), text("K5")],
            [text("K1"), text("abc"), text("")],
            [
                SqliteValue::Blob(b"3".to_vec().into()),
                SqliteValue::Blob(b"k6".to_vec().into()),
                integer(3),
            ],
            [SqliteValue::Null, integer(4), text("k4")],
            [
                integer(i64::MIN),
                SqliteValue::Float(1e300),
                integer(i64::MAX),
            ],
        ];
        let forms = [
            "{c} = ?1",
            "?1 >= {c}",
            "{c} < ?1",
            "{c} > ?1",
            "{c} BETWEEN ?1 AND ?2",
            "{c} > ?1 AND {c} <= ?2 AND v <> 'v1'",
            "{c} IN (?1, ?2, ?3)",
            "{c} IS NULL",
            "{c} IS NULL AND v = 'v2'",
            "{c} IS ?1",
            "{c} IS NOT NULL AND {c} < ?1",
            "{c} = ?1 OR {c} = ?2",
            "{c} = ?1 OR {c} > ?2",
            "{c} = ?1 OR id = ?3",
        ];
        let (f, r) = seek_databases().await;
        for column in ["a", "b", "t", "n", "r", "g", "v"] {
            for form in forms {
                let filter = form.replace("{c}", column);
                for values in &values {
                    check_filter(&f, &r, &filter, values).await;
                    if !filter.contains('?') {
                        break;
                    }
                }
            }
        }
    });
}

/// Filters that combine terms, or whose terms an index can only partly serve.
#[test]
fn dml_index_seeks_of_combined_terms_match_sqlite() {
    asupersync::test_utils::run_test(|| async {
        let (f, r) = seek_databases().await;
        let integers = |a, b, c| [a, b, c].map(SqliteValue::Integer);
        for filter in [
            // Equalities, then a range, NULL or an IN list on the next key term.
            "a = ?1 AND b = ?2",
            "a = ?1 AND b < ?2",
            "b >= ?2 AND ?1 = a",
            "a = ?1 AND b BETWEEN ?2 AND ?3",
            "a = ?1 AND b IS NULL",
            "a IS NULL AND b = ?1",
            "a IS NULL AND b IS NULL",
            "a = ?1 AND b IN (?2, ?3)",
            "a IN (?1, ?2) AND b > ?3",
            "a IN (?1, ?2) AND b = ?3",
            "a > ?1 AND b = ?2",
            "v = 'v2' AND b <= ?1",
            "v > 'v2' AND a = ?1",
            // The partial index, its condition with and without other terms.
            "a = ?1 AND b > 5",
            "a = ?1 AND b > 5 AND r < ?3",
            "a = ?1 AND b > 4 AND r < ?3",
            // Terms that cannot hold together, and repeated ones.
            "a = ?1 AND a = ?2",
            "b > ?1 AND b > ?2",
            "b < ?2 AND b IS NULL",
            // ORs whose terms seek different indexes, or none.
            "(a = ?1 OR t = 'k7') AND b > 3",
            "a = ?1 OR (b < ?2 AND v > 'v2')",
            "a = ?1 OR b = ?2 OR t = 'k1' OR id = ?3",
            "(a = ?1 AND b = ?2) OR (a = ?3 AND b IS NULL)",
            "a = ?1 OR r > ?2",
            "a = ?1 OR v LIKE '%1'",
            "a = ?1 OR a + 0 = ?2",
            "NOT (a = ?1)",
            // Rowid bounds beside an index.
            "id > 100 AND a = ?1",
            "id > 20 AND b < ?1",
            "id BETWEEN 10 AND 90 AND b BETWEEN ?1 AND ?2",
            "id < 90 AND b = ?1 OR id = 100",
            // Patterns, which match text and BLOB keys.
            "t LIKE 'k1%'",
            "t GLOB 'k1*'",
            "t GLOB 'k1*' AND a > ?1",
            "t GLOB 'k6'",
            "t GLOB 'K*'",
            "t LIKE ?1",
            "t NOT LIKE 'k1%'",
            "t LIKE 'k1!%' ESCAPE '!'",
            "n LIKE 'k1%'",
            "n LIKE 'K%' AND v = 'v1'",
            "n GLOB 'k*'",
            "n GLOB '2*'",
            "g LIKE '1%'",
            "g GLOB '1*'",
            // Comparisons by another collation than the key's.
            "t = 'K3' COLLATE NOCASE",
            "n = 'K1' COLLATE BINARY",
            "n > 'K1' COLLATE BINARY",
            "n IN ('K1', 'k5')",
            "t IN ('K3', 'k5')",
            "n BETWEEN 'K1' AND 'k5'",
            // Subqueries, of which some read the table that is being changed.
            "a = ?1 AND b < (SELECT avg(b) FROM s)",
            "b > (SELECT max(b) - 3 FROM s)",
            "a = ?1 AND EXISTS (SELECT 1 FROM s AS o WHERE o.id = s.id + 9 AND o.a = ?1)",
            "a = ?1 AND NOT EXISTS (SELECT 1 FROM s AS o WHERE o.id = s.id - 9)",
            "id > 50 AND NOT EXISTS (SELECT 1 FROM s AS o WHERE o.id = s.id - 1 AND o.a > ?1)",
            "id < 50 AND b = (SELECT max(o.b) FROM s AS o WHERE o.a = s.a)",
            "b IN (SELECT o.a FROM s AS o WHERE o.id < 5)",
            "a = ?1 OR b = (SELECT min(b) FROM s)",
        ] {
            for values in [integers(3, 7, 5), integers(7, 2, 3)] {
                check_filter(&f, &r, filter, &values).await;
                if !filter.contains('?') {
                    break;
                }
            }
        }
    });
}

/// The indexes a statement reads its rows through, in program order, or `None`
/// for a scan of the table.
async fn indexes_read(f: &Connection, dml: &str) -> Option<Vec<String>> {
    let program = f.query(&format!("EXPLAIN {dml}")).await.unwrap();
    let opened: Vec<String> = program
        .iter()
        .filter(|row| render(&row.values()[1]) == "'OpenRead'")
        .map(|row| match &row.values()[5] {
            SqliteValue::Text(name) => name.to_string(),
            other => panic!("OpenRead names no b-tree: {other:?}"),
        })
        .collect();
    (!opened.is_empty()).then_some(opened)
}

/// Which index serves which filter, and which filters no index can serve.
#[test]
fn dml_reads_its_rows_through_the_index_that_narrows_most() {
    asupersync::test_utils::run_test(|| async {
        let (f, _r) = seek_databases().await;
        for (filter, indexes) in [
            ("a = 3", vec!["s_ab"]),
            ("a = 3 AND b = 4", vec!["s_ab"]),
            ("a = ?1 AND b < ?2", vec!["s_ab"]),
            ("a IS NULL", vec!["s_ab"]),
            ("b < 3", vec!["s_b"]),
            ("b < ?1 AND v <> 'v1'", vec!["s_b"]),
            ("b BETWEEN ?1 AND ?2", vec!["s_b"]),
            ("a > 3 AND b = 4", vec!["s_b"]),
            ("a = 3 AND b > 5 AND r < 2", vec!["s_ar"]),
            ("a IN (1, 3)", vec!["s_ab"]),
            ("a IN (?1, ?2) AND b = 4", vec!["s_ab"]),
            ("r >= 2.5", vec!["s_r"]),
            ("n = 'k1'", vec!["s_n"]),
            // The BLOBs that match a pattern, and the text.
            ("t GLOB 'k1*'", vec!["s_t", "s_t"]),
            ("a = 3 OR t = 'k7'", vec!["s_ab", "s_t"]),
            ("a = 3 OR id = 7", vec!["s_ab"]),
            ("(a = 3 OR t = 'k7') AND v = 'v1'", vec!["s_vb"]),
            // A rowid range is read in rowid order unless an index narrows more.
            ("id > 100 AND a = 3", vec!["s_ab"]),
            ("id > 100 AND b BETWEEN 2 AND 4", vec!["s_b"]),
        ] {
            for dml in [
                "DELETE FROM s",
                "UPDATE s SET a = 1, b = 2, t = 'x', n = 'x', r = 0",
            ] {
                let dml = format!("{dml} WHERE {filter}");
                let read = indexes_read(&f, &dml).await.unwrap_or_default();
                assert_eq!(read, indexes, "`{dml}`");
            }
        }
        for filter in [
            "id BETWEEN 10 AND 20 AND b < 3",
            "id > 100 AND b > 3",
            "v > 'v2'",
            "a + 0 = 3",
            "a <> 3",
            "b IS NOT NULL",
            "a = 3 OR a + 0 = 4",
            "a = 3 OR v LIKE '%1'",
            "t = 'K3' COLLATE NOCASE",
            "n = 'K1' COLLATE BINARY",
            "t LIKE 'k1%'",
            "t GLOB ?1",
        ] {
            for dml in ["DELETE FROM s", "UPDATE s SET b = 2"] {
                let dml = format!("{dml} WHERE {filter}");
                assert_eq!(indexes_read(&f, &dml).await, None, "`{dml}`");
            }
        }
        for (dml, indexes) in [
            ("DELETE FROM s NOT INDEXED WHERE a = 3", None),
            (
                "DELETE FROM s INDEXED BY s_b WHERE a = 3 AND b = 4",
                Some("s_b"),
            ),
            ("UPDATE s INDEXED BY s_t SET b = 2 WHERE a = 3", Some("s_t")),
        ] {
            assert_eq!(
                indexes_read(&f, dml).await,
                indexes.map(|index| vec![index.to_owned()]),
                "`{dml}`"
            );
        }
        // A row read by index is tested where pass 2 stands on it, except by a
        // subquery, which must not see the rows already changed.
        for (filter, tested_in_pass_one) in [
            ("a = 3 AND v = 'v1' AND b + 0 > 2", false),
            (
                "a = 3 AND NOT EXISTS (SELECT 1 FROM s AS o WHERE o.id = s.id - 9)",
                true,
            ),
        ] {
            let program = f
                .query(&format!("EXPLAIN DELETE FROM s WHERE {filter}"))
                .await
                .unwrap();
            let first = |opcode: &str| {
                program
                    .iter()
                    .position(|row| render(&row.values()[1]) == format!("'{opcode}'"))
                    .unwrap_or_else(|| panic!("no {opcode} for `{filter}`"))
            };
            assert_eq!(
                first("SeekRowid") < first("RowSetAdd"),
                tested_in_pass_one,
                "`{filter}`"
            );
        }
    });
}
