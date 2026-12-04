#![recursion_limit = "512"]

//! Differential oracle: collation (BINARY / NOCASE / RTRIM) vs rusqlite
//! (bundled SQLite 3.53). A probe sweep found this surface stock-correct across
//! 15 cases; this keeper locks it in.
//!
//! Covers a NOCASE-declared column driving equality, ORDER BY, DISTINCT,
//! GROUP BY, IN, `<`, and min/max; explicit `COLLATE` on a BINARY column and in
//! ORDER BY/GROUP BY; explicit-COLLATE precedence over the column collation;
//! BINARY (default) uppercase-before-lowercase ordering; and RTRIM
//! (trailing-space-insensitive) equality and ordering.

use fsqlite_core::connection::Connection;
use fsqlite_func::collation::CollationFunction;
use fsqlite_types::value::SqliteValue;

struct BuiltinNameOverride {
    name: &'static str,
}

impl CollationFunction for BuiltinNameOverride {
    fn name(&self) -> &str {
        self.name
    }

    fn compare(&self, left: &[u8], right: &[u8]) -> std::cmp::Ordering {
        if self.name == "BINARY" {
            left.to_ascii_lowercase().cmp(&right.to_ascii_lowercase())
        } else {
            left.cmp(right)
        }
    }
}

fn override_builtin(frank: &Connection, stock: &rusqlite::Connection, name: &'static str) {
    frank.register_collation_function(BuiltinNameOverride { name });
    stock
        .create_collation(name, move |left, right| {
            BuiltinNameOverride { name }.compare(left.as_bytes(), right.as_bytes())
        })
        .unwrap();
}

struct RebuildCollation {
    name: &'static str,
}

impl CollationFunction for RebuildCollation {
    fn name(&self) -> &str {
        self.name
    }

    fn compare(&self, left: &[u8], right: &[u8]) -> std::cmp::Ordering {
        right.cmp(left)
    }
}

fn register_rebuild_collation(stock: &rusqlite::Connection, name: &'static str) {
    stock
        .create_collation(name, |left, right| right.as_bytes().cmp(left.as_bytes()))
        .unwrap();
}

async fn assert_rebuild_collation_rows(
    frank: &Connection,
    stock: &rusqlite::Connection,
    name: &str,
    phase: &str,
) {
    assert_eq!(
        rq(stock, "PRAGMA integrity_check"),
        vec![vec!["'ok'".to_owned()]],
        "stock fixture integrity: {name}, {phase}"
    );
    for sql in [
        "PRAGMA integrity_check".to_owned(),
        "SELECT id,k,v FROM t INDEXED BY t_k ORDER BY k".to_owned(),
        "SELECT id,k FROM t INDEXED BY t_k_desc WHERE k >= 'm' ORDER BY k DESC,v"
            .to_owned(),
        "SELECT id,k FROM t INDEXED BY t_partial WHERE k < 'm' ORDER BY k".to_owned(),
        format!(
            "SELECT id,k || '!' FROM t INDEXED BY t_expr \
             ORDER BY (k || '!') COLLATE {name}"
        ),
        "SELECT k,n,payload FROM wr ORDER BY k DESC,n".to_owned(),
        "SELECT k,n FROM wr INDEXED BY wr_n WHERE n >= 3 ORDER BY n,k DESC".to_owned(),
    ] {
        let expected = rq(stock, &sql);
        assert!(
            expected.iter().flatten().all(|value| !value.starts_with("<ERR")),
            "stock must execute {sql}: {expected:?}"
        );
        assert_eq!(
            fq(frank, &sql).await,
            expected,
            "collation={name}, phase={phase}, sql={sql}"
        );
    }
}

/// VACUUM used fresh built-in comparators for both the rebuilt indexes and
/// their validator, silently publishing a different ordering from the source.
/// Named application collations were refused altogether. Both forms of VACUUM
/// must preserve the registered order through secondary, expression, partial,
/// and WITHOUT ROWID primary/suffix keys, including multi-page trees.
#[test]
fn vacuum_preserves_application_collations_and_builtin_overrides() {
    asupersync::test_utils::run_test(|| async {
        for name in ["BINARY", "NOCASE", "RTRIM", "APP_REVERSE"] {
            for file_backed in [false, true] {
                let dir = tempfile::tempdir().unwrap();
                let source_path = dir.path().join("source.db");
                let frank = Connection::open(if file_backed {
                    source_path.to_str().unwrap()
                } else {
                    ":memory:"
                })
                .await
                .unwrap();
                let stock = rusqlite::Connection::open_in_memory().unwrap();
                frank.register_collation_function(RebuildCollation { name });
                register_rebuild_collation(&stock, name);
                let rows = (0..96)
                    .map(|id| {
                        let letter = char::from(b'a' + u8::try_from(id % 26).unwrap());
                        format!("({id},'{letter}{id:03}abcdefghijklmnopqrst',{})", id % 7)
                    })
                    .collect::<Vec<_>>()
                    .join(",");
                let setup = format!(
                    "PRAGMA page_size=512; \
                     CREATE TABLE t(id INTEGER PRIMARY KEY,k TEXT COLLATE {name},v INTEGER); \
                     CREATE UNIQUE INDEX t_k ON t(k COLLATE {name}); \
                     CREATE INDEX t_k_desc ON t(k COLLATE {name} DESC,v); \
                     CREATE INDEX t_partial ON t(k COLLATE {name}) WHERE k < 'm'; \
                     CREATE INDEX t_expr ON t((k || '!') COLLATE {name}); \
                     CREATE TABLE wr(k TEXT COLLATE {name},n INTEGER,payload TEXT, \
                         PRIMARY KEY(k DESC,n)) WITHOUT ROWID; \
                     CREATE INDEX wr_n ON wr(n); \
                     BEGIN; INSERT INTO t VALUES {rows}; \
                     INSERT INTO wr SELECT k,v,printf('%080d',id) FROM t; COMMIT;"
                );
                stock.execute_batch(&setup).unwrap();
                frank.execute_batch(&setup).await.unwrap();
                assert_rebuild_collation_rows(&frank, &stock, name, "before VACUUM").await;

                frank.execute("VACUUM").await.unwrap();
                stock.execute_batch("VACUUM").unwrap();
                assert_rebuild_collation_rows(&frank, &stock, name, "after VACUUM").await;

                let output = dir.path().join("copy.db");
                frank
                    .execute_with_params(
                        "VACUUM INTO ?1",
                        &[SqliteValue::Text(output.to_string_lossy().into_owned().into())],
                    )
                    .await
                    .unwrap();
                let copied_stock = rusqlite::Connection::open_with_flags(
                    &output,
                    rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
                )
                .unwrap();
                // The file carries collation names, not their implementations.
                // Opening it with stock's defaults is intentionally insufficient;
                // the recipient must install the same application comparators.
                if name != "APP_REVERSE" {
                    assert_ne!(
                        rq(&copied_stock, "PRAGMA integrity_check"),
                        vec![vec!["'ok'".to_owned()]],
                        "the fixture must distinguish {name}'s override from its builtin"
                    );
                }
                register_rebuild_collation(&copied_stock, name);
                assert_rebuild_collation_rows(&frank, &copied_stock, name, "VACUUM INTO").await;

                let reopened = Connection::open(output.to_str().unwrap()).await.unwrap();
                reopened.register_collation_function(RebuildCollation { name });
                assert_rebuild_collation_rows(&reopened, &copied_stock, name, "reopened copy")
                    .await;
                reopened.close().await.unwrap();
                frank.close().await.unwrap();
            }
        }
    });
}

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
    match f.query_with_params(sql, &[]).await {
        Ok(rows) => rows
            .iter()
            .map(|r| r.values().iter().map(tag_f).collect())
            .collect(),
        Err(e) => vec![vec![format!("<ERR {e:?}>")]],
    }
}
fn rq(r: &rusqlite::Connection, sql: &str) -> Vec<Vec<String>> {
    let mut st = match r.prepare(sql) {
        Ok(st) => st,
        Err(e) => return vec![vec![format!("<ERR {e}>")]],
    };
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

async fn agree(setup: &[&str], sql: &str, msg: &str) {
    let f = Connection::open(":memory:").await.unwrap();
    let r = rusqlite::Connection::open_in_memory().unwrap();
    for s in setup {
        let _ = f.execute(s).await;
        let _ = r.execute_batch(s);
    }
    let fr = fq(&f, sql).await;
    let rr = rq(&r, sql);
    assert_eq!(
        fr, rr,
        "{msg}\n  sql   ={sql}\n  frank ={fr:?}\n  sqlite={rr:?}"
    );
}

/// A NOCASE-declared column with case-variant rows.
const N: &[&str] = &[
    "CREATE TABLE t(s TEXT COLLATE NOCASE)",
    "INSERT INTO t VALUES ('Apple'),('apple'),('BANANA'),('banana'),('Cherry')",
];

#[test]
fn nocase_column() {
    asupersync::test_utils::run_test(|| async {
        agree(
            N,
            "SELECT s FROM t WHERE s = 'apple' ORDER BY rowid",
            "NOCASE equality",
        )
        .await;
        agree(N, "SELECT s FROM t ORDER BY s", "NOCASE ORDER BY").await;
        agree(N, "SELECT DISTINCT s FROM t ORDER BY s", "NOCASE DISTINCT").await;
        agree(
            N,
            "SELECT count(*) FROM t GROUP BY s ORDER BY s",
            "NOCASE GROUP BY",
        )
        .await;
        agree(
            N,
            "SELECT s FROM t WHERE s < 'c' ORDER BY s",
            "NOCASE < comparison",
        )
        .await;
        agree(
            N,
            "SELECT s FROM t WHERE s IN ('APPLE','banana') ORDER BY rowid",
            "NOCASE IN list",
        )
        .await;
        agree(N, "SELECT min(s), max(s) FROM t", "NOCASE min/max").await;
    });
}

#[test]
fn explicit_collate() {
    asupersync::test_utils::run_test(|| async {
        agree(
            &[
                "CREATE TABLE b(s TEXT)",
                "INSERT INTO b VALUES ('ABC'),('abc'),('xyz')",
            ],
            "SELECT s FROM b WHERE s = 'abc' COLLATE NOCASE ORDER BY rowid",
            "explicit COLLATE NOCASE on a BINARY column",
        )
        .await;
        agree(
            &[
                "CREATE TABLE b(s TEXT)",
                "INSERT INTO b VALUES ('b'),('A'),('c'),('B'),('a')",
            ],
            "SELECT s FROM b ORDER BY s COLLATE NOCASE, s",
            "explicit COLLATE NOCASE in ORDER BY",
        )
        .await;
        agree(
            &[
                "CREATE TABLE b(s TEXT)",
                "INSERT INTO b VALUES ('X'),('x'),('y'),('Y')",
            ],
            "SELECT count(*) FROM b GROUP BY s COLLATE NOCASE ORDER BY s COLLATE NOCASE",
            "explicit COLLATE in GROUP BY",
        )
        .await;
        agree(
            N,
            "SELECT s FROM t WHERE s = 'apple' COLLATE BINARY ORDER BY rowid",
            "explicit COLLATE BINARY overrides the column's NOCASE",
        )
        .await;
    });
}

#[test]
fn binary_and_rtrim() {
    asupersync::test_utils::run_test(|| async {
        agree(
            &[
                "CREATE TABLE b(s TEXT)",
                "INSERT INTO b VALUES ('b'),('A'),('a'),('B')",
            ],
            "SELECT s FROM b ORDER BY s",
            "BINARY default: uppercase sorts before lowercase",
        )
        .await;
        agree(
            &[
                "CREATE TABLE b(s TEXT)",
                "INSERT INTO b VALUES ('Z'),('a'),('M')",
            ],
            "SELECT s FROM b ORDER BY s COLLATE NOCASE",
            "NOCASE affects ASCII letters only",
        )
        .await;
        agree(
            &[
                "CREATE TABLE t(s TEXT COLLATE RTRIM)",
                "INSERT INTO t VALUES ('hi'),('hi   '),('hix')",
            ],
            "SELECT s FROM t WHERE s = 'hi' ORDER BY rowid",
            "RTRIM ignores trailing spaces in equality",
        )
        .await;
        agree(
            &[
                "CREATE TABLE t(s TEXT COLLATE RTRIM)",
                "INSERT INTO t VALUES ('b '),('a'),('a  '),('c')",
            ],
            "SELECT quote(s) FROM t ORDER BY s",
            "RTRIM ORDER BY treats trailing-space variants as equal",
        )
        .await;
    });
}

/// bd-puv2t: canonical TEMP UNIQUE keys are valid only while the registry
/// still supplies the built-in comparator. Application replacements can
/// make two formerly equal keys distinct, or make distinct keys equal.
#[test]
fn builtin_name_overrides_govern_unique_writes() {
    asupersync::test_utils::run_test(|| async {
        for file_backed in [false, true] {
            for storage in ["", "TEMP "] {
                for constraint in ["UNIQUE", "PRIMARY KEY"] {
                    for (declaration, name, first, second) in [
                        ("COLLATE RTRIM", "RTRIM", "key", "key "),
                        ("COLLATE NOCASE", "NOCASE", "key", "KEY"),
                        ("COLLATE BINARY", "BINARY", "key", "KEY"),
                        ("", "BINARY", "key", "KEY"),
                    ] {
                        // None keeps the built-in behavior. The other cases
                        // register before DDL or after the first indexed row.
                        for registration in [None, Some(false), Some(true)] {
                            let dir = tempfile::tempdir().unwrap();
                            let path = dir.path().join("collations.db");
                            let f = Connection::open(if file_backed {
                                path.to_str().unwrap()
                            } else {
                                ":memory:"
                            })
                            .await
                            .unwrap();
                            let r = rusqlite::Connection::open_in_memory().unwrap();
                            if registration == Some(false) {
                                override_builtin(&f, &r, name);
                            }
                            let ddl = format!(
                                "CREATE {storage}TABLE t(k TEXT {declaration} {constraint}, v INTEGER)"
                            );
                            f.execute(&ddl).await.unwrap();
                            r.execute_batch(&ddl).unwrap();
                            let insert = format!("INSERT INTO t VALUES ('{first}',1)");
                            f.execute(&insert).await.unwrap();
                            r.execute(&insert, []).unwrap();
                            if registration == Some(true) {
                                override_builtin(&f, &r, name);
                            }
                            for sql in [
                                format!("INSERT OR IGNORE INTO t VALUES ('{second}',2)"),
                                format!("INSERT OR REPLACE INTO t VALUES ('{second}',3)"),
                                "ALTER TABLE t ADD COLUMN extra INTEGER DEFAULT 7".to_owned(),
                                format!("UPDATE OR IGNORE t SET k='{first}' WHERE v=3"),
                                format!("UPDATE OR REPLACE t SET k='{first}' WHERE v=3"),
                                "DELETE FROM t WHERE v=3".to_owned(),
                                format!("INSERT OR IGNORE INTO t(k,v) VALUES ('{second}',4)"),
                                format!(
                                    "INSERT INTO t(k,v) VALUES ('{first}',5) \
                                     ON CONFLICT(k) DO UPDATE SET v=excluded.v"
                                ),
                                format!(
                                    "INSERT INTO t(k,v) VALUES ('{second}',6) \
                                     ON CONFLICT(k) DO UPDATE SET v=excluded.v"
                                ),
                            ] {
                                let actual = f.execute(&sql).await.unwrap();
                                let expected = r.execute(&sql, []).unwrap();
                                if !sql.starts_with("ALTER") {
                                    assert_eq!(actual, expected, "{ddl}; {registration:?}; {sql}");
                                }
                                assert_eq!(
                                    fq(&f, "SELECT k,v FROM t ORDER BY v").await,
                                    rq(&r, "SELECT k,v FROM t ORDER BY v"),
                                    "file={file_backed}; {ddl}; {registration:?}; {sql}"
                                );
                            }
                            f.close().await.unwrap();
                        }
                    }
                }
            }
        }
    });
}

/// CREATE UNIQUE INDEX validates already stored rows with the registered
/// comparator, including an override installed after the rows were inserted.
#[test]
fn builtin_name_overrides_govern_unique_index_creation() {
    asupersync::test_utils::run_test(|| async {
        for storage in ["", "TEMP "] {
            for (declaration, name, second) in [
                ("COLLATE RTRIM", "RTRIM", "key "),
                ("COLLATE NOCASE", "NOCASE", "KEY"),
                ("COLLATE BINARY", "BINARY", "KEY"),
                ("", "BINARY", "KEY"),
            ] {
                let f = Connection::open(":memory:").await.unwrap();
                let r = rusqlite::Connection::open_in_memory().unwrap();
                let setup = format!(
                    "CREATE {storage}TABLE t(k TEXT {declaration}, v INTEGER); \
                     INSERT INTO t VALUES ('key',1),('{second}',2)"
                );
                f.execute_batch(&setup).await.unwrap();
                r.execute_batch(&setup).unwrap();
                override_builtin(&f, &r, name);
                let sql = "CREATE UNIQUE INDEX t_k ON t(k)";
                let actual = f.execute(sql).await;
                let expected = r.execute(sql, []);
                assert_eq!(actual.is_ok(), expected.is_ok(), "{setup}");
                assert_eq!(
                    fq(&f, "SELECT k,v FROM t ORDER BY v").await,
                    rq(&r, "SELECT k,v FROM t ORDER BY v"),
                    "{setup}"
                );
                if expected.is_ok() {
                    for sql in [
                        "INSERT OR IGNORE INTO t VALUES ('key',3)",
                        "INSERT OR REPLACE INTO t VALUES ('key',4)",
                    ] {
                        assert_eq!(f.execute(sql).await.unwrap(), r.execute(sql, []).unwrap());
                        assert_eq!(
                            fq(&f, "SELECT k,v FROM t ORDER BY v").await,
                            rq(&r, "SELECT k,v FROM t ORDER BY v"),
                            "{setup}; {sql}"
                        );
                    }
                }
                f.close().await.unwrap();
            }
        }
    });
}

/// A named component must not make implicit BINARY components use the
/// application comparator during a composite UNIQUE conflict scan.
#[test]
fn builtin_binary_override_preserves_implicit_composite_keys() {
    asupersync::test_utils::run_test(|| async {
        for file_backed in [false, true] {
            for storage in ["", "TEMP "] {
                for key_columns in ["a,b", "b,a"] {
                    let dir = tempfile::tempdir().unwrap();
                    let path = dir.path().join("composite_collations.db");
                    let f = Connection::open(if file_backed {
                        path.to_str().unwrap()
                    } else {
                        ":memory:"
                    })
                    .await
                    .unwrap();
                    let r = rusqlite::Connection::open_in_memory().unwrap();
                    override_builtin(&f, &r, "BINARY");
                    let ddl = format!(
                        "CREATE {storage}TABLE t(\
                         a TEXT, b TEXT COLLATE BINARY, v INTEGER, UNIQUE({key_columns}))"
                    );
                    f.execute(&ddl).await.unwrap();
                    r.execute_batch(&ddl).unwrap();
                    for sql in [
                        "INSERT INTO t VALUES ('key','x',1)".to_owned(),
                        "INSERT INTO t VALUES ('KEY','X',2)".to_owned(),
                        "INSERT OR IGNORE INTO t VALUES ('key','X',3)".to_owned(),
                        format!(
                            "INSERT INTO t VALUES ('KEY','x',4) \
                             ON CONFLICT({key_columns}) DO UPDATE SET v=excluded.v"
                        ),
                        "UPDATE OR IGNORE t SET a='key' WHERE v=4".to_owned(),
                        "INSERT OR REPLACE INTO t VALUES ('key','X',5)".to_owned(),
                    ] {
                        assert_eq!(
                            f.execute(&sql).await.unwrap(),
                            r.execute(&sql, []).unwrap(),
                            "file={file_backed}; {ddl}; {sql}"
                        );
                        assert_eq!(
                            fq(&f, "SELECT a,b,v FROM t ORDER BY v").await,
                            rq(&r, "SELECT a,b,v FROM t ORDER BY v"),
                            "file={file_backed}; {ddl}; {sql}"
                        );
                    }
                    f.close().await.unwrap();
                }
            }
        }
    });
}

/// A multirow INSERT retains the rightmost index hint between records. A
/// BINARY override can put the next raw-byte-increasing key before that hint.
#[test]
fn builtin_binary_override_keeps_nonunique_index_order_and_seeks() {
    asupersync::test_utils::run_test(|| async {
        for file_backed in [false, true] {
            for storage in ["", "TEMP "] {
                for direction in ["ASC", "DESC"] {
                    let dir = tempfile::tempdir().unwrap();
                    let path = dir.path().join("ordered_collations.db");
                    let f = Connection::open(if file_backed {
                        path.to_str().unwrap()
                    } else {
                        ":memory:"
                    })
                    .await
                    .unwrap();
                    let r = rusqlite::Connection::open_in_memory().unwrap();
                    override_builtin(&f, &r, "BINARY");
                    let values = if direction == "ASC" {
                        "('A',1),('B',2),('a',3),('b',4),('z',5)"
                    } else {
                        "('z',1),('b',2),('a',3),('B',4),('A',5)"
                    };
                    let setup = format!(
                        "CREATE {storage}TABLE t(k TEXT COLLATE BINARY, v INTEGER); \
                         CREATE INDEX t_k ON t(k {direction}); \
                         INSERT INTO t VALUES {values}"
                    );
                    f.execute_batch(&setup).await.unwrap();
                    r.execute_batch(&setup).unwrap();
                    for sql in [
                        "SELECT k,v FROM t ORDER BY v",
                        "SELECT k,v FROM t INDEXED BY t_k ORDER BY k COLLATE BINARY, rowid",
                        "SELECT k,v FROM t INDEXED BY t_k \
                         ORDER BY k COLLATE BINARY DESC, rowid DESC",
                        "SELECT k,v FROM t INDEXED BY t_k WHERE k='b' ORDER BY v",
                        "SELECT k,v FROM t INDEXED BY t_k WHERE k='A' ORDER BY v",
                        "SELECT k,v FROM t INDEXED BY t_k WHERE k>='a' AND k<'C' ORDER BY v",
                        "PRAGMA integrity_check",
                    ] {
                        assert_eq!(
                            fq(&f, sql).await,
                            rq(&r, sql),
                            "file={file_backed}; {setup}; {sql}"
                        );
                    }
                    f.close().await.unwrap();
                }
            }
        }
    });
}
