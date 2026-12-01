//! bd-316w9: SQLite numbers a statement's parameters in text order. `?NNN`
//! takes NNN; an anonymous `?` takes one past the largest number used so far
//! (not one past the previous `?`); `:name`, `@name` and `$name` take one past
//! the largest on their first use and keep it after, the sigil being part of
//! the name. fsqlite stored the wrong parameter when a statement mixed them: a
//! prepared `INSERT INTO t(a, n, id) VALUES (?2, ?, ?1)` bound with
//! `[63, 'z', 99]` stored `63|z|63` where stock stores `63|z|99`, while the
//! trigger-visible NEW row said 99.
//!
//! The probes mix `?NNN`, anonymous `?` and named parameters in INSERT (one
//! and two VALUES rows, a column list in any order, RETURNING, an upsert, a
//! VALUES subquery, INSERT ... SELECT), UPDATE (SET before WHERE, FROM,
//! RETURNING), DELETE (RETURNING) and SELECT (result columns, WHERE, LIMIT,
//! subqueries), on a table with triggers that log NEW and OLD, on one without,
//! and on one with an index. Each probe runs on bundled SQLite 3.54.1 and on
//! fsqlite, on `:memory:` and on a file, prepared and directly; its outcome
//! (its rows, or its change count) must equal stock's, and stock's is pinned
//! so the comparison cannot pass vacuously. The parser's slot table
//! (`bind_parameter_slots`, what `parameter_count` and `parameter_name`
//! report) must equal stock's `sqlite3_bind_parameter_count` and
//! `sqlite3_bind_parameter_name` for every probe.

use fsqlite_core::connection::Connection;
use fsqlite_types::value::SqliteValue;

/// A bound parameter value.
#[derive(Clone, Copy)]
enum P {
    I(i64),
    T(&'static str),
    R(f64),
}

impl P {
    fn fsqlite(self) -> SqliteValue {
        match self {
            Self::I(n) => SqliteValue::Integer(n),
            Self::T(s) => SqliteValue::Text(s.into()),
            Self::R(f) => SqliteValue::Float(f),
        }
    }

    fn stock(self) -> rusqlite::types::Value {
        match self {
            Self::I(n) => rusqlite::types::Value::Integer(n),
            Self::T(s) => rusqlite::types::Value::Text(s.to_owned()),
            Self::R(f) => rusqlite::types::Value::Real(f),
        }
    }
}

/// A statement, its parameters (bound by index from 1), and the outcome stock
/// gives: `changes=N` for a statement without result columns, else its rows.
struct Probe {
    sql: &'static str,
    params: &'static [P],
    stock: &'static str,
}

fn render_fsqlite(value: &SqliteValue) -> String {
    match value {
        SqliteValue::Null => "NULL".into(),
        SqliteValue::Integer(n) => n.to_string(),
        SqliteValue::Float(f) => format!("{f:?}"),
        SqliteValue::Text(s) => format!("'{s}'"),
        SqliteValue::Blob(b) => format!("x{b:02x?}"),
    }
}

fn render_stock(value: &rusqlite::types::Value) -> String {
    match value {
        rusqlite::types::Value::Null => "NULL".into(),
        rusqlite::types::Value::Integer(n) => n.to_string(),
        rusqlite::types::Value::Real(f) => format!("{f:?}"),
        rusqlite::types::Value::Text(s) => format!("'{s}'"),
        rusqlite::types::Value::Blob(b) => format!("x{b:02x?}"),
    }
}

fn returns_rows(sql: &str) -> bool {
    sql.starts_with("SELECT") || sql.contains("RETURNING")
}

/// The probe on stock, and stock's slot table for it: `(count, names)`.
fn stock_outcome(
    conn: &rusqlite::Connection,
    probe: &Probe,
) -> (String, (usize, Vec<Option<String>>)) {
    let mut statement = conn
        .prepare(probe.sql)
        .unwrap_or_else(|error| panic!("stock prepare `{}`: {error}", probe.sql));
    let count = statement.parameter_count();
    let names = (1..=count)
        .map(|index| statement.parameter_name(index).map(str::to_owned))
        .collect();
    for (offset, param) in probe.params.iter().enumerate() {
        statement
            .raw_bind_parameter(offset + 1, param.stock())
            .unwrap_or_else(|error| panic!("stock bind `{}`: {error}", probe.sql));
    }
    let columns = statement.column_count();
    let mut rows = Vec::new();
    let mut cursor = statement.raw_query();
    while let Some(row) = cursor
        .next()
        .unwrap_or_else(|error| panic!("stock step `{}`: {error}", probe.sql))
    {
        rows.push(
            (0..columns)
                .map(|i| render_stock(&row.get_unwrap::<_, rusqlite::types::Value>(i)))
                .collect::<Vec<String>>(),
        );
    }
    drop(cursor);
    let outcome = if columns == 0 {
        format!("changes={}", conn.changes())
    } else {
        format!("rows={rows:?}")
    };
    (outcome, (count, names))
}

/// The probe on fsqlite, prepared first or run directly.
async fn fsqlite_outcome(conn: &Connection, probe: &Probe, prepared: bool) -> String {
    let params: Vec<SqliteValue> = probe.params.iter().map(|param| param.fsqlite()).collect();
    let rows = returns_rows(probe.sql);
    let result = if prepared {
        match conn.prepare(probe.sql).await {
            Ok(statement) if rows => statement.query_with_params(&params).await.map(Ok),
            Ok(statement) => statement.execute_with_params(&params).await.map(Err),
            Err(error) => Err(error),
        }
    } else if rows {
        conn.query_with_params(probe.sql, &params).await.map(Ok)
    } else {
        conn.execute_with_params(probe.sql, &params).await.map(Err)
    };
    match result {
        Ok(Ok(rows)) => {
            let rows: Vec<Vec<String>> = rows
                .iter()
                .map(|row| row.values().iter().map(render_fsqlite).collect())
                .collect();
            format!("rows={rows:?}")
        }
        Ok(Err(changes)) => format!("changes={changes}"),
        Err(error) => format!("error: {error}"),
    }
}

const SETUP: &[&str] = &[
    "CREATE TABLE t(id INTEGER PRIMARY KEY, a TEXT, b BLOB DEFAULT x'0a', n INTEGER, \
     r REAL DEFAULT 2.5)",
    "CREATE TABLE p(id INTEGER PRIMARY KEY, a, n)",
    "CREATE TABLE q(id INTEGER PRIMARY KEY, a, n)",
    "CREATE INDEX q_a ON q(a)",
    "CREATE TABLE log(tag, id, a, n)",
    "CREATE TRIGGER t_bi BEFORE INSERT ON t BEGIN \
     INSERT INTO log VALUES ('bi', NEW.id, NEW.a, NEW.n); END",
    "CREATE TRIGGER t_ai AFTER INSERT ON t BEGIN \
     INSERT INTO log VALUES ('ai', NEW.id, NEW.a, NEW.n); END",
    "CREATE TRIGGER t_au AFTER UPDATE ON t BEGIN \
     INSERT INTO log VALUES ('au', NEW.id, NEW.a, NEW.n); END",
    "CREATE TRIGGER t_bd BEFORE DELETE ON t BEGIN \
     INSERT INTO log VALUES ('bd', OLD.id, OLD.a, OLD.n); END",
];

const T: &str = "SELECT id, a, b, n, r FROM t ORDER BY id";
const PT: &str = "SELECT id, a, n FROM p ORDER BY id";
const QT: &str = "SELECT id, a, n FROM q ORDER BY id";
const ONE: &str = "changes=1";

const fn check(sql: &'static str, stock: &'static str) -> Probe {
    Probe {
        sql,
        params: &[],
        stock,
    }
}

const PROBES: &[Probe] = &[
    // INSERT into the table with triggers: the stored row and NEW agree.
    Probe {
        sql: "INSERT INTO t(a, n, id) VALUES (?2, ?, ?1)",
        params: &[P::I(63), P::T("z"), P::I(99)],
        stock: ONE,
    },
    Probe {
        sql: "INSERT INTO t VALUES (?2, ?, x'01', ?1, ?)",
        params: &[P::I(7), P::I(500), P::T("ti"), P::R(1.5)],
        stock: ONE,
    },
    Probe {
        sql: "INSERT INTO t(id, a, n) VALUES (:id, ?, :id)",
        params: &[P::I(64), P::T("named")],
        stock: ONE,
    },
    Probe {
        sql: "INSERT INTO t(n, a, id) VALUES (?, ?, ?)",
        params: &[P::I(5), P::T("anon"), P::I(65)],
        stock: ONE,
    },
    check(
        T,
        r#"rows=[["63", "'z'", "x[0a]", "99", "2.5"], ["64", "'named'", "x[0a]", "64", "2.5"], ["65", "'anon'", "x[0a]", "5", "2.5"], ["500", "'ti'", "x[01]", "7", "1.5"]]"#,
    ),
    // INSERT into a table without triggers or indexes.
    Probe {
        sql: "INSERT INTO p(a, n, id) VALUES (?2, ?, ?1)",
        params: &[P::I(101), P::T("pa"), P::T("pn")],
        stock: ONE,
    },
    Probe {
        sql: "INSERT INTO p(n, a) VALUES (?, ?)",
        params: &[P::I(10), P::T("x")],
        stock: ONE,
    },
    Probe {
        sql: "INSERT INTO p(n, id, a) VALUES (?3, ?, :k)",
        params: &[P::I(0), P::I(0), P::I(7), P::I(103), P::T("k")],
        stock: ONE,
    },
    Probe {
        sql: "INSERT INTO p VALUES (:i, @i, $i)",
        params: &[P::I(201), P::T("at"), P::T("dollar")],
        stock: ONE,
    },
    Probe {
        sql: "INSERT INTO p VALUES (:i, :i, ?)",
        params: &[P::I(202), P::T("q")],
        stock: ONE,
    },
    Probe {
        sql: "INSERT INTO p(id, a, n) VALUES (?2, ?, ?1), (?, ?5, ?)",
        params: &[
            P::T("n1"),
            P::I(301),
            P::T("a1"),
            P::I(302),
            P::T("a2"),
            P::T("n2"),
        ],
        stock: "changes=2",
    },
    Probe {
        sql: "INSERT INTO p(id, a, n) VALUES (?3, ?, ?1) RETURNING ?, id, a, n",
        params: &[P::I(11), P::T("skip"), P::I(401), P::T("a8"), P::T("ret")],
        stock: r#"rows=[["'ret'", "401", "'a8'", "11"]]"#,
    },
    Probe {
        sql: "INSERT INTO p(id, a, n) VALUES (?2, ?, ?1) \
              ON CONFLICT(id) DO UPDATE SET a = ?, n = ?1 * 10",
        params: &[P::I(5), P::I(301), P::T("dup"), P::T("upd")],
        stock: ONE,
    },
    Probe {
        sql: "INSERT INTO p SELECT ?2, ?, ?1",
        params: &[P::T("n12"), P::I(601), P::T("a12")],
        stock: ONE,
    },
    Probe {
        sql: "INSERT INTO p(id, a, n) VALUES (?2, (SELECT ?), ?1)",
        params: &[P::T("n13"), P::I(701), P::T("a13")],
        stock: ONE,
    },
    // INSERT into a table with an index.
    Probe {
        sql: "INSERT INTO q(a, n) VALUES (?2, ?)",
        params: &[P::I(0), P::T("qa"), P::T("qn")],
        stock: ONE,
    },
    Probe {
        sql: "INSERT INTO q(n, a) VALUES (?, ?)",
        params: &[P::T("qn2"), P::T("qa2")],
        stock: ONE,
    },
    // Names only, one repeated: `:i` is parameter 1 both times.
    Probe {
        sql: "INSERT INTO q(id, a, n) VALUES (:i, :a, :i)",
        params: &[P::I(3), P::T("rq")],
        stock: ONE,
    },
    check(
        PT,
        r#"rows=[["101", "'pa'", "'pn'"], ["102", "'x'", "10"], ["103", "'k'", "7"], ["201", "'at'", "'dollar'"], ["202", "202", "'q'"], ["301", "'upd'", "50"], ["302", "'a2'", "'n2'"], ["401", "'a8'", "11"], ["601", "'a12'", "'n12'"], ["701", "'a13'", "'n13'"]]"#,
    ),
    check(
        QT,
        r#"rows=[["1", "'qa'", "'qn'"], ["2", "'qa2'", "'qn2'"], ["3", "'rq'", "3"]]"#,
    ),
    // UPDATE: SET values come before WHERE in the text.
    Probe {
        sql: "UPDATE t SET a = ?3, n = ? WHERE id = ?1",
        params: &[P::I(500), P::T("x"), P::T("u1a"), P::I(77)],
        stock: ONE,
    },
    Probe {
        sql: "UPDATE t SET n = :v, a = ? WHERE id = :v",
        params: &[P::I(65), P::T("u1b")],
        stock: ONE,
    },
    Probe {
        sql: "UPDATE p SET a = ?2, n = ? WHERE id = ?",
        params: &[P::I(0), P::T("u2a"), P::T("u2n"), P::I(201)],
        stock: ONE,
    },
    Probe {
        sql: "UPDATE p SET n = :v, a = ? WHERE id = ?1",
        params: &[P::I(302), P::T("u3a")],
        stock: ONE,
    },
    Probe {
        sql: "UPDATE p SET n = s.v || ? FROM (SELECT ?2 AS k, ? AS v) AS s WHERE p.id = s.k",
        params: &[P::T("-sfx"), P::I(103), P::T("fromv")],
        stock: ONE,
    },
    Probe {
        sql: "UPDATE p SET a = ?2 WHERE id IN (?, ?1)",
        params: &[P::I(401), P::T("u5"), P::I(202)],
        stock: "changes=2",
    },
    Probe {
        sql: "UPDATE p SET n = ?2 WHERE id = ? RETURNING ?, id, n",
        params: &[P::I(0), P::T("u7n"), P::I(201), P::T("r7")],
        stock: r#"rows=[["'r7'", "201", "'u7n'"]]"#,
    },
    Probe {
        sql: "UPDATE q SET n = ? WHERE a = ?2 AND id = ?",
        params: &[P::T("qn3"), P::T("qa"), P::I(1)],
        stock: ONE,
    },
    check(
        T,
        r#"rows=[["63", "'z'", "x[0a]", "99", "2.5"], ["64", "'named'", "x[0a]", "64", "2.5"], ["65", "'u1b'", "x[0a]", "65", "2.5"], ["500", "'u1a'", "x[01]", "77", "1.5"]]"#,
    ),
    check(
        PT,
        r#"rows=[["101", "'pa'", "'pn'"], ["102", "'x'", "10"], ["103", "'k'", "'fromv-sfx'"], ["201", "'u2a'", "'u7n'"], ["202", "'u5'", "'q'"], ["301", "'upd'", "50"], ["302", "'u3a'", "302"], ["401", "'u5'", "11"], ["601", "'a12'", "'n12'"], ["701", "'a13'", "'n13'"]]"#,
    ),
    check(
        QT,
        r#"rows=[["1", "'qa'", "'qn3'"], ["2", "'qa2'", "'qn2'"], ["3", "'rq'", "3"]]"#,
    ),
    // DELETE.
    Probe {
        sql: "DELETE FROM t WHERE id = ?2 OR id = ?",
        params: &[P::I(0), P::I(999), P::I(500)],
        stock: ONE,
    },
    Probe {
        sql: "DELETE FROM p WHERE id = ?3 OR id = ? RETURNING id, ?",
        params: &[P::I(0), P::I(0), P::I(601), P::I(-1), P::T("r")],
        stock: r#"rows=[["601", "'r'"]]"#,
    },
    Probe {
        sql: "DELETE FROM q WHERE a = ?2 AND id = ?",
        params: &[P::I(0), P::T("qa2"), P::I(2)],
        stock: ONE,
    },
    // SELECT.
    Probe {
        sql: "SELECT ?2, ?, ?1, :x, ?, :x",
        params: &[P::I(1), P::I(2), P::I(3), P::I(4), P::I(5)],
        stock: r#"rows=[["2", "3", "1", "4", "5", "4"]]"#,
    },
    Probe {
        sql: "SELECT ?1, ?, @a, ?, @a, $a",
        params: &[P::I(10), P::I(20), P::I(30), P::I(40), P::I(50)],
        stock: r#"rows=[["10", "20", "30", "40", "30", "50"]]"#,
    },
    Probe {
        sql: "SELECT id, a, n FROM p WHERE id = ?3 AND ? = 1",
        params: &[P::I(0), P::I(0), P::I(202), P::I(1)],
        stock: r#"rows=[["202", "'u5'", "'q'"]]"#,
    },
    Probe {
        sql: "SELECT id FROM p WHERE id > ?2 ORDER BY id LIMIT ?",
        params: &[P::I(0), P::I(200), P::I(2)],
        stock: r#"rows=[["201"], ["202"]]"#,
    },
    Probe {
        sql: "SELECT (SELECT ?2), ?, (SELECT ? + ?1)",
        params: &[P::I(1), P::I(2), P::I(3), P::I(4)],
        stock: r#"rows=[["2", "3", "5"]]"#,
    },
    Probe {
        sql: "SELECT count(*) FROM p WHERE id BETWEEN ?2 AND ?",
        params: &[P::I(0), P::I(300), P::I(401)],
        stock: r#"rows=[["3"]]"#,
    },
    Probe {
        sql: "SELECT id, a, n FROM q WHERE a = ?2 OR n = ?",
        params: &[P::I(0), P::T("qa"), P::T("nomatch")],
        stock: r#"rows=[["1", "'qa'", "'qn3'"]]"#,
    },
    check(
        T,
        r#"rows=[["63", "'z'", "x[0a]", "99", "2.5"], ["64", "'named'", "x[0a]", "64", "2.5"], ["65", "'u1b'", "x[0a]", "65", "2.5"]]"#,
    ),
    check(
        PT,
        r#"rows=[["101", "'pa'", "'pn'"], ["102", "'x'", "10"], ["103", "'k'", "'fromv-sfx'"], ["201", "'u2a'", "'u7n'"], ["202", "'u5'", "'q'"], ["301", "'upd'", "50"], ["302", "'u3a'", "302"], ["401", "'u5'", "11"], ["701", "'a13'", "'n13'"]]"#,
    ),
    check(QT, r#"rows=[["1", "'qa'", "'qn3'"], ["3", "'rq'", "3"]]"#),
    // The triggers saw the rows that were stored.
    check(
        "SELECT tag, id, a, n FROM log ORDER BY rowid",
        r#"rows=[["'bi'", "63", "'z'", "99"], ["'ai'", "63", "'z'", "99"], ["'bi'", "500", "'ti'", "7"], ["'ai'", "500", "'ti'", "7"], ["'bi'", "64", "'named'", "64"], ["'ai'", "64", "'named'", "64"], ["'bi'", "65", "'anon'", "5"], ["'ai'", "65", "'anon'", "5"], ["'au'", "500", "'u1a'", "77"], ["'au'", "65", "'u1b'", "65"], ["'bd'", "500", "'u1a'", "77"]]"#,
    ),
];

#[test]
fn mixed_placeholders_bind_the_parameters_stock_binds() {
    let mut failures: Vec<String> = Vec::new();
    let stock = rusqlite::Connection::open_in_memory().unwrap();
    for sql in SETUP {
        stock
            .execute_batch(sql)
            .unwrap_or_else(|error| panic!("stock setup `{sql}`: {error}"));
    }
    for probe in PROBES {
        let (outcome, (count, names)) = stock_outcome(&stock, probe);
        // Not vacuous: stock gives each pinned outcome.
        if outcome != probe.stock {
            failures.push(format!(
                "stock on `{}`: {outcome}, pinned {}",
                probe.sql, probe.stock
            ));
        }
        // The slot table fsqlite reports equals stock's.
        let slots = fsqlite_parser::bind_parameter_slots(probe.sql);
        let ours: Vec<Option<String>> = (1..=slots.count)
            .map(|index| slots.name_of(index).map(str::to_owned))
            .collect();
        if slots.count != count || ours != names {
            failures.push(format!(
                "slots of `{}`: fsqlite {} {ours:?}, stock {count} {names:?}",
                probe.sql, slots.count
            ));
        }
    }
    let fsqlite_failures = &mut failures;
    asupersync::test_utils::run_test(move || async move {
        for file_backed in [false, true] {
            for prepared in [true, false] {
                let dir = tempfile::tempdir().unwrap();
                let path = if file_backed {
                    dir.path().join("bd_316w9.db").to_str().unwrap().to_owned()
                } else {
                    ":memory:".to_owned()
                };
                let conn = Connection::open(&path).await.unwrap();
                for sql in SETUP {
                    conn.execute(sql)
                        .await
                        .unwrap_or_else(|error| panic!("fsqlite setup `{sql}`: {error}"));
                }
                for probe in PROBES {
                    let got = fsqlite_outcome(&conn, probe, prepared).await;
                    if got != probe.stock {
                        fsqlite_failures.push(format!(
                            "fsqlite (file_backed={file_backed} prepared={prepared}) `{}`: \
                             {got}, stock {}",
                            probe.sql, probe.stock
                        ));
                    }
                }
            }
        }
    });
    assert!(
        failures.is_empty(),
        "{} mismatch(es):\n{}",
        failures.len(),
        failures.join("\n")
    );
}
