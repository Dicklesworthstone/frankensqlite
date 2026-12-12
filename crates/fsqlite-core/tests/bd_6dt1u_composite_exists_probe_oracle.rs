//! bd-6dt1u: a correlated EXISTS / NOT EXISTS whose equalities pin two or
//! more leading key terms of a multi-column index seeks that index once per
//! outer row, instead of running a nested statement per outer row.
//!
//! The defect: `p.c = ch.z AND p.d = ch.w` over `UNIQUE(c, d)` has two
//! correlated equalities, and the compiled EXISTS emitter only had a rowid or
//! single-column index probe, so SELECT routing sent every such query to the
//! per-outer-row fallback: 7.2 s at 50,000 x 50,000 against stock's 0.007 s.
//! Every composite foreign key check is this shape.
//!
//! Every query runs on bundled SQLite 3.54.1 and on fsqlite, on a file and on
//! `:memory:`, and its rows must equal stock's. The plan must not name the
//! fallback for the shapes the seek answers, and must keep naming it for a
//! correlated residual the seek cannot answer.
//!
//! Negative cases a wrong probe fails: NULL key values (equal nothing), keys
//! whose affinity converts ('7' against an INTEGER column), a NOCASE index
//! probed with a BINARY comparison (the index cannot answer it), a DESC key
//! term (not walked), a correlated residual, a three-column index pinned on
//! two terms, and duplicate prefixes under a non-unique index.

use fsqlite_core::connection::Connection;
use fsqlite_types::value::SqliteValue;

fn tag_f(v: &SqliteValue) -> String {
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

fn tag_r(v: &rusqlite::types::Value) -> String {
    match v {
        rusqlite::types::Value::Null => "NULL".to_owned(),
        rusqlite::types::Value::Integer(n) => n.to_string(),
        rusqlite::types::Value::Real(f) => format!("{f}"),
        rusqlite::types::Value::Text(s) => format!("'{s}'"),
        rusqlite::types::Value::Blob(b) => format!(
            "X'{}'",
            b.iter().map(|x| format!("{x:02X}")).collect::<String>()
        ),
    }
}

async fn fq(f: &Connection, sql: &str) -> Vec<Vec<String>> {
    f.query(sql)
        .await
        .unwrap_or_else(|e| panic!("fsqlite {sql}: {e:?}"))
        .iter()
        .map(|r| r.values().iter().map(tag_f).collect())
        .collect()
}

fn rq(r: &rusqlite::Connection, sql: &str) -> Vec<Vec<String>> {
    let mut st = r.prepare(sql).unwrap_or_else(|e| panic!("stock {sql}: {e}"));
    let n = st.column_count();
    st.query_map([], |row| {
        Ok((0..n)
            .map(|i| tag_r(&row.get_unwrap::<_, rusqlite::types::Value>(i)))
            .collect())
    })
    .unwrap()
    .collect::<Result<Vec<_>, _>>()
    .unwrap()
}

/// Whether fsqlite's plan for `sql` routes it to the per-outer-row fallback.
async fn uses_fallback(f: &Connection, sql: &str) -> bool {
    fq(f, &format!("EXPLAIN QUERY PLAN {sql}"))
        .await
        .iter()
        .flatten()
        .any(|cell| cell.contains("fallback"))
}

const SETUP: &[&str] = &[
    // The child rows are orphaned on purpose; the bundled stock build
    // enforces foreign keys by default.
    "PRAGMA foreign_keys = OFF",
    "CREATE TABLE p(c INT, d INT, e TEXT, UNIQUE(c, d))",
    "CREATE TABLE ch(id INTEGER PRIMARY KEY, z, w, v TEXT, FOREIGN KEY(z, w) REFERENCES p(c, d))",
    "CREATE TABLE q(a TEXT COLLATE NOCASE, b INT, f INT)",
    "CREATE INDEX q_ab ON q(a, b)",
    "CREATE TABLE r(a INT, b INT, c INT, f INT)",
    "CREATE INDEX r_abc ON r(a, b, c)",
    "CREATE TABLE s(a INT, b INT)",
    "CREATE INDEX s_ab ON s(a, b DESC)",
    "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 3000) \
     INSERT INTO p SELECT i, i % 7, 'e' || i FROM n",
    "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 3000) \
     INSERT INTO ch(z, w, v) SELECT i + 3, (i + 3) % 7, 'V' || (i % 5) FROM n",
    "INSERT INTO ch(z, w, v) VALUES (NULL, 1, 'v0'), (8, NULL, 'v1'), ('8', '1', 'v2'), ('x', 1, 'v3')",
    "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 400) \
     INSERT INTO q SELECT 'v' || (i % 5), i % 3, i FROM n",
    "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 400) \
     INSERT INTO r SELECT i % 50, i % 4, i, i FROM n",
    "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 400) \
     INSERT INTO s SELECT i % 50, i % 4 FROM n",
];

/// Queries the seek answers: the plan must not name the fallback.
const SEEK: &[&str] = &[
    "SELECT count(*) FROM ch WHERE NOT EXISTS (SELECT 1 FROM p WHERE p.c = ch.z AND p.d = ch.w)",
    "SELECT count(*) FROM ch WHERE EXISTS (SELECT 1 FROM p WHERE p.c = ch.z AND p.d = ch.w)",
    "SELECT id FROM ch WHERE NOT EXISTS (SELECT 1 FROM p WHERE ch.w = p.d AND ch.z = p.c) ORDER BY id",
    "SELECT count(*) FROM ch WHERE EXISTS (SELECT 1 FROM p WHERE p.c = ch.z AND p.d = ch.w AND p.e > 'e2')",
    "SELECT count(*) FROM ch WHERE EXISTS (SELECT 1 FROM r WHERE r.a = ch.z % 50 AND r.b = ch.w % 4)",
    "SELECT count(*), sum(id) FROM ch WHERE EXISTS (SELECT 1 FROM r WHERE r.a = ch.id % 50 AND r.b = ch.id % 4 AND r.c > 100)",
];

/// Queries the seek must not take: their answers must still be stock's.
const NOT_SEEK: &[&str] = &[
    // A correlated residual: the other columns are checked per outer row.
    "SELECT count(*) FROM ch WHERE EXISTS (SELECT 1 FROM p WHERE p.c = ch.z AND p.d = ch.w AND p.e <> ch.v)",
    // A NOCASE index cannot answer a BINARY comparison of its first term.
    "SELECT count(*) FROM ch WHERE EXISTS (SELECT 1 FROM q WHERE q.a = ch.v COLLATE BINARY AND q.b = ch.w % 3)",
    // A DESC second term is not walked.
    "SELECT count(*) FROM ch WHERE EXISTS (SELECT 1 FROM s WHERE s.a = ch.z % 50 AND s.b = ch.w % 4)",
];

/// Queries whose route is not pinned, compared with stock only.
const ANSWERS: &[&str] = &[
    "SELECT count(*) FROM ch WHERE EXISTS (SELECT 1 FROM q WHERE q.a = ch.v AND q.b = ch.w % 3)",
    "SELECT count(*) FROM pragma_foreign_key_check('ch')",
    "SELECT \"table\", rowid, parent, fkid FROM pragma_foreign_key_check('ch') ORDER BY rowid LIMIT 20",
];

async fn check(path: Option<&std::path::Path>) {
    let label = if path.is_some() { "file" } else { ":memory:" };
    let f = match path {
        Some(dir) => Connection::open(dir.join("f.db").to_string_lossy().as_ref())
            .await
            .unwrap(),
        None => Connection::open(":memory:").await.unwrap(),
    };
    let r = rusqlite::Connection::open_in_memory().unwrap();
    for sql in SETUP {
        f.execute(sql)
            .await
            .unwrap_or_else(|e| panic!("fsqlite setup {sql}: {e}"));
        r.execute_batch(sql)
            .unwrap_or_else(|e| panic!("stock setup {sql}: {e}"));
    }
    for sql in SEEK.iter().chain(NOT_SEEK).chain(ANSWERS) {
        let fr = fq(&f, sql).await;
        let rr = rq(&r, sql);
        assert_eq!(fr, rr, "{label}: {sql}");
    }
    for sql in SEEK {
        assert!(!uses_fallback(&f, sql).await, "{label}: {sql} took the fallback");
    }
    assert!(
        uses_fallback(&f, NOT_SEEK[0]).await,
        "{label}: a correlated residual must stay on the fallback"
    );
    // Non-vacuity: the data holds both answers for the main shape.
    let missing = rq(&r, SEEK[0]);
    let present = rq(&r, SEEK[1]);
    assert_ne!(missing, vec![vec!["0".to_owned()]], "{label}: some child rows lack a parent");
    assert_ne!(present, vec![vec!["0".to_owned()]], "{label}: some child rows have one");

    // PRAGMA foreign_key_check names its tables without the `main.` qualifier
    // so its anti-join reaches the seek; a TEMP table shadowing the parent
    // must not change which parent rows it checks against.
    let before = rq(&r, "PRAGMA foreign_key_check");
    assert_eq!(fq(&f, "PRAGMA foreign_key_check").await, before, "{label}");
    for sql in ["CREATE TEMP TABLE p(c INT, d INT)", "INSERT INTO temp.p VALUES (4, 4)"] {
        f.execute(sql)
            .await
            .unwrap_or_else(|e| panic!("fsqlite {sql}: {e}"));
        r.execute_batch(sql).unwrap();
    }
    let shadowed = rq(&r, "PRAGMA foreign_key_check");
    assert_eq!(shadowed, before, "{label}: stock checks main's parent");
    assert_eq!(
        fq(&f, "PRAGMA foreign_key_check").await,
        shadowed,
        "{label}: a TEMP parent must not shadow main's"
    );
}

#[test]
fn composite_exists_seeks_and_matches_stock_on_a_file() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().unwrap();
        check(Some(dir.path())).await;
    });
}

#[test]
fn composite_exists_seeks_and_matches_stock_in_memory() {
    asupersync::test_utils::run_test(|| async {
        check(None).await;
    });
}
