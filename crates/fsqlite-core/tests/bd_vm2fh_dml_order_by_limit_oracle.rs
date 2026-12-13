//! bd-vm2fh: `UPDATE` / `DELETE ... ORDER BY ... LIMIT` change the rows SQLite
//! built with SQLITE_ENABLE_UPDATE_DELETE_LIMIT changes, and an ORDER BY
//! without a LIMIT is refused as it refuses it.
//!
//! Stock turns such a statement into `... WHERE key IN (SELECT key FROM t WHERE
//! <where> ORDER BY ... LIMIT ...)` (sqlite3LimitWhere): the key is the rowid
//! of a rowid table, the PRIMARY KEY column of a one-column WITHOUT ROWID key
//! and the vector of PRIMARY KEY columns otherwise, matched under each
//! column's collation; ORDER BY without LIMIT is an error raised once the
//! target table is known. The bundled SQLite lacks the option, so each case's
//! oracle is that rewrite run live on it, and the answers of sqlite3 3.46.1
//! built with the option (`PRAGMA compile_options` lists
//! ENABLE_UPDATE_DELETE_LIMIT) running the statement itself are pinned; a
//! refused statement's message is pinned only. FrankenSQLite runs the
//! statement one-shot and prepared, in memory and in a file, each on a fresh
//! database.
//!
//! Covered: WITHOUT ROWID tables with a TEXT key, a composite key, a DESC key
//! behind INDEXED BY and a key-changing UPDATE, a NOCASE column under a BINARY
//! key, alone or in a composite key (stock's IN compares under the column's
//! collation, so DELETE and UPDATE change both 'a' and 'A'), a WITH clause,
//! ORDER BY ordinals,
//! OFFSET, LIMIT -1, bound parameters, a main table behind a temp table of the
//! same name, and the rowid, INTEGER PRIMARY KEY and fts5 tables that already
//! agreed. Refused: ORDER BY without LIMIT on DELETE, UPDATE and an fts5
//! table, each leaving every row; a missing table reports itself first.
//! Local-only target (no CI allowlist).

use fsqlite_core::connection::{Connection, Row};
use fsqlite_types::value::SqliteValue;
use rusqlite::types::ValueRef;

const SETUP: &[&str] = &[
    "CREATE TABLE t(a INTEGER PRIMARY KEY, b, c);",
    "INSERT INTO t VALUES (1,'x',30),(2,'y',10),(3,'z',20),(4,'w',10),(5,'v',40);",
    "CREATE TABLE h(b, c);",
    "INSERT INTO h VALUES ('p',3),('q',1),('r',2),('s',1);",
    "CREATE TABLE w(k TEXT PRIMARY KEY, v) WITHOUT ROWID;",
    "INSERT INTO w VALUES ('d',4),('b',2),('a',1),('c',3),('e',5);",
    "CREATE TABLE c(x, y, z, PRIMARY KEY(x, y)) WITHOUT ROWID;",
    "INSERT INTO c VALUES (1,'a',10),(1,'b',20),(2,'a',30),(2,'b',40);",
    "CREATE TABLE d(p INT, q TEXT, r, PRIMARY KEY(p DESC, q)) WITHOUT ROWID;",
    "CREATE INDEX dr ON d(r);",
    "INSERT INTO d VALUES (1,'a',1),(1,'b',2),(2,'a',3),(3,'c',4);",
    "CREATE TABLE n(k TEXT COLLATE NOCASE, v, PRIMARY KEY(k COLLATE BINARY)) WITHOUT ROWID;",
    "INSERT INTO n VALUES ('a',1),('A',2),('b',3);",
    "CREATE TABLE m(x TEXT COLLATE NOCASE, y, z, PRIMARY KEY(x COLLATE BINARY, y)) WITHOUT ROWID;",
    "INSERT INTO m VALUES ('a',1,10),('A',1,20),('b',1,30),('a',2,40);",
    "CREATE TABLE x(k TEXT PRIMARY KEY, v) WITHOUT ROWID;",
    "INSERT INTO x VALUES ('m1',1),('m2',2),('m3',3);",
    "CREATE TEMP TABLE x(a INTEGER PRIMARY KEY, v);",
    "INSERT INTO temp.x VALUES (1,10),(2,20),(3,30);",
    "CREATE VIRTUAL TABLE f USING fts5(a);",
    "INSERT INTO f(rowid, a) VALUES (1,'one'),(2,'two'),(3,'three');",
];

const W: &str = "SELECT k, v FROM w ORDER BY k";
const C: &str = "SELECT x, y, z FROM c ORDER BY x, y";
const D: &str = "SELECT p, q, r FROM d ORDER BY p, q";
const M: &str = "SELECT x, y, z FROM m ORDER BY z";
const X: &str = "SELECT 'main', k, v FROM main.x UNION ALL SELECT 'temp', a, v FROM temp.x \
                 ORDER BY 1, 2";
const T: &str = "SELECT a, b, c FROM t ORDER BY a";
const F: &str = "SELECT rowid, a FROM f ORDER BY rowid";

struct Case {
    /// The statement FrankenSQLite runs.
    limited: &'static str,
    /// Stock's sqlite3LimitWhere rewrite of `limited`, run on the bundled
    /// SQLite; `None` when stock refuses `limited`.
    rewrite: Option<&'static str>,
    params: &'static [i64],
    /// Reads the table the statement changed.
    check: &'static str,
    /// `limited`'s outcome, then `check`'s rows, as sqlite3 3.46.1 with the
    /// option answers.
    pinned: &'static str,
}

const CASES: &[Case] = &[
    Case {
        limited: "DELETE FROM w ORDER BY v DESC LIMIT 2",
        rewrite: Some("DELETE FROM w WHERE k IN (SELECT k FROM w ORDER BY v DESC LIMIT 2)"),
        params: &[],
        check: W,
        pinned: "ok => a|1;b|2;c|3",
    },
    Case {
        limited: "UPDATE w SET v = v * 10 WHERE v > 1 ORDER BY k DESC LIMIT 2 OFFSET 1",
        rewrite: Some(
            "UPDATE w SET v = v * 10 WHERE k IN \
             (SELECT k FROM w WHERE v > 1 ORDER BY k DESC LIMIT 2 OFFSET 1)",
        ),
        params: &[],
        check: W,
        pinned: "ok => a|1;b|2;c|30;d|40;e|5",
    },
    Case {
        limited: "DELETE FROM w WHERE v < 4 ORDER BY v LIMIT -1",
        rewrite: Some("DELETE FROM w WHERE k IN (SELECT k FROM w WHERE v < 4 ORDER BY v LIMIT -1)"),
        params: &[],
        check: W,
        pinned: "ok => d|4;e|5",
    },
    Case {
        limited: "DELETE FROM c WHERE z > 10 ORDER BY z DESC LIMIT 2",
        rewrite: Some(
            "DELETE FROM c WHERE (x, y) IN \
             (SELECT x, y FROM c WHERE z > 10 ORDER BY z DESC LIMIT 2)",
        ),
        params: &[],
        check: C,
        pinned: "ok => 1|a|10;1|b|20",
    },
    Case {
        limited: "DELETE FROM c WHERE z > ?1 ORDER BY z DESC LIMIT ?2",
        rewrite: Some(
            "DELETE FROM c WHERE (x, y) IN \
             (SELECT x, y FROM c WHERE z > ?1 ORDER BY z DESC LIMIT ?2)",
        ),
        params: &[10, 2],
        check: C,
        pinned: "ok => 1|a|10;1|b|20",
    },
    Case {
        // The ordinals name the rewrite's result columns, the key (x, y).
        limited: "UPDATE c SET z = -z ORDER BY 2 DESC, 1 LIMIT 3",
        rewrite: Some(
            "UPDATE c SET z = -z WHERE (x, y) IN (SELECT x, y FROM c ORDER BY 2 DESC, 1 LIMIT 3)",
        ),
        params: &[],
        check: C,
        pinned: "ok => 1|a|-10;1|b|-20;2|a|30;2|b|-40",
    },
    Case {
        limited: "DELETE FROM d INDEXED BY dr WHERE r > 1 ORDER BY r LIMIT 1",
        rewrite: Some(
            "DELETE FROM d WHERE (p, q) IN \
             (SELECT p, q FROM d INDEXED BY dr WHERE r > 1 ORDER BY r LIMIT 1)",
        ),
        params: &[],
        check: D,
        pinned: "ok => 1|a|1;2|a|3;3|c|4",
    },
    Case {
        limited: "UPDATE d SET q = 'z' ORDER BY r LIMIT 1",
        rewrite: Some(
            "UPDATE d SET q = 'z' WHERE (p, q) IN (SELECT p, q FROM d ORDER BY r LIMIT 1)",
        ),
        params: &[],
        check: D,
        pinned: "ok => 1|b|2;1|z|1;2|a|3;3|c|4",
    },
    Case {
        // The key 'a' matches 'A' too under the column's NOCASE collation.
        limited: "DELETE FROM n ORDER BY v LIMIT 1",
        rewrite: Some("DELETE FROM n WHERE k IN (SELECT k FROM n ORDER BY v LIMIT 1)"),
        params: &[],
        check: "SELECT k, v FROM n ORDER BY v",
        pinned: "ok => b|3",
    },
    Case {
        limited: "UPDATE n SET v = v * 10 ORDER BY v LIMIT 1",
        rewrite: Some("UPDATE n SET v = v * 10 WHERE k IN (SELECT k FROM n ORDER BY v LIMIT 1)"),
        params: &[],
        check: "SELECT k, v FROM n ORDER BY v",
        pinned: "ok => b|3;a|10;A|20",
    },
    Case {
        // A composite key: ('a', 1) matches ('A', 1) too, but not ('a', 2).
        limited: "DELETE FROM m ORDER BY z LIMIT 1",
        rewrite: Some("DELETE FROM m WHERE (x, y) IN (SELECT x, y FROM m ORDER BY z LIMIT 1)"),
        params: &[],
        check: M,
        pinned: "ok => b|1|30;a|2|40",
    },
    Case {
        // The picked key is ('A', 1); ('a', 1) matches it.
        limited: "UPDATE m SET z = z + 100 ORDER BY z DESC LIMIT 1 OFFSET 2",
        rewrite: Some(
            "UPDATE m SET z = z + 100 WHERE (x, y) IN \
             (SELECT x, y FROM m ORDER BY z DESC LIMIT 1 OFFSET 2)",
        ),
        params: &[],
        check: M,
        pinned: "ok => b|1|30;a|2|40;a|1|110;A|1|120",
    },
    Case {
        limited: "DELETE FROM main.x ORDER BY v DESC LIMIT 1",
        rewrite: Some(
            "DELETE FROM main.x WHERE k IN (SELECT k FROM main.x ORDER BY v DESC LIMIT 1)",
        ),
        params: &[],
        check: X,
        pinned: "ok => main|m1|1;main|m2|2;temp|1|10;temp|2|20;temp|3|30",
    },
    Case {
        limited: "UPDATE x SET v = v + 1 ORDER BY v DESC LIMIT 2",
        rewrite: Some(
            "UPDATE x SET v = v + 1 WHERE rowid IN (SELECT rowid FROM x ORDER BY v DESC LIMIT 2)",
        ),
        params: &[],
        check: X,
        pinned: "ok => main|m1|1;main|m2|2;main|m3|3;temp|1|10;temp|2|21;temp|3|31",
    },
    Case {
        limited: "WITH lim(n) AS (SELECT 2) DELETE FROM w ORDER BY v LIMIT (SELECT n FROM lim)",
        rewrite: Some(
            "WITH lim(n) AS (SELECT 2) DELETE FROM w WHERE k IN \
             (SELECT k FROM w ORDER BY v LIMIT (SELECT n FROM lim))",
        ),
        params: &[],
        check: W,
        pinned: "ok => c|3;d|4;e|5",
    },
    // Rowid, INTEGER PRIMARY KEY and fts5 tables: they agreed before bd-vm2fh.
    Case {
        limited: "DELETE FROM t ORDER BY c, a DESC LIMIT 2 OFFSET 1",
        rewrite: Some(
            "DELETE FROM t WHERE rowid IN \
             (SELECT rowid FROM t ORDER BY c, a DESC LIMIT 2 OFFSET 1)",
        ),
        params: &[],
        check: T,
        pinned: "ok => 1|x|30;4|w|10;5|v|40",
    },
    Case {
        limited: "UPDATE h SET b = upper(b) ORDER BY c DESC, b LIMIT 2",
        rewrite: Some(
            "UPDATE h SET b = upper(b) WHERE rowid IN \
             (SELECT rowid FROM h ORDER BY c DESC, b LIMIT 2)",
        ),
        params: &[],
        check: "SELECT rowid, b, c FROM h ORDER BY rowid",
        pinned: "ok => 1|P|3;2|q|1;3|R|2;4|s|1",
    },
    Case {
        limited: "DELETE FROM f ORDER BY rowid DESC LIMIT 1",
        rewrite: Some(
            "DELETE FROM f WHERE rowid IN (SELECT rowid FROM f ORDER BY rowid DESC LIMIT 1)",
        ),
        params: &[],
        check: F,
        pinned: "ok => 1|one;2|two",
    },
    // Refused by stock, every row left in place.
    Case {
        limited: "DELETE FROM t ORDER BY c",
        rewrite: None,
        params: &[],
        check: T,
        pinned: "ERR ORDER BY without LIMIT on DELETE => 1|x|30;2|y|10;3|z|20;4|w|10;5|v|40",
    },
    Case {
        limited: "UPDATE w SET v = 0 ORDER BY k",
        rewrite: None,
        params: &[],
        check: W,
        pinned: "ERR ORDER BY without LIMIT on UPDATE => a|1;b|2;c|3;d|4;e|5",
    },
    Case {
        limited: "DELETE FROM f ORDER BY rowid",
        rewrite: None,
        params: &[],
        check: F,
        pinned: "ERR ORDER BY without LIMIT on DELETE => 1|one;2|two;3|three",
    },
    Case {
        limited: "DELETE FROM nosuch ORDER BY v",
        rewrite: None,
        params: &[],
        check: "SELECT count(*) FROM t",
        pinned: "ERR no such table: nosuch => 5",
    },
];

fn frank_text(value: &SqliteValue) -> String {
    match value {
        SqliteValue::Null => "NULL".to_owned(),
        SqliteValue::Integer(n) => n.to_string(),
        SqliteValue::Float(f) => format!("{f:?}"),
        SqliteValue::Text(s) => s.to_string(),
        SqliteValue::Blob(b) => format!("x{b:?}"),
    }
}

fn stock_text(value: ValueRef<'_>) -> String {
    match value {
        ValueRef::Null => "NULL".to_owned(),
        ValueRef::Integer(n) => n.to_string(),
        ValueRef::Real(f) => format!("{f:?}"),
        ValueRef::Text(t) => String::from_utf8_lossy(t).into_owned(),
        ValueRef::Blob(b) => format!("x{b:?}"),
    }
}

fn frank_rows(rows: &[Row]) -> String {
    rows.iter()
        .map(|row| {
            row.values()
                .iter()
                .map(frank_text)
                .collect::<Vec<_>>()
                .join("|")
        })
        .collect::<Vec<_>>()
        .join(";")
}

fn stock_rows(conn: &rusqlite::Connection, query: &str) -> String {
    let mut statement = conn
        .prepare(query)
        .unwrap_or_else(|error| panic!("stock check `{query}`: {error}"));
    let columns = statement.column_count();
    let mut rows = statement.query([]).unwrap();
    let mut out = Vec::new();
    while let Some(row) = rows.next().unwrap() {
        let fields = (0..columns)
            .map(|index| stock_text(row.get_ref(index).unwrap()))
            .collect::<Vec<_>>();
        out.push(fields.join("|"));
    }
    out.join(";")
}

/// The rewrite's outcome on the bundled SQLite, then the check's rows; a case
/// stock refuses keeps its pinned message and checks that nothing changed.
fn stock_outcome(case: &Case) -> String {
    let conn = rusqlite::Connection::open_in_memory().unwrap();
    for sql in SETUP {
        conn.execute_batch(sql)
            .unwrap_or_else(|error| panic!("stock setup `{sql}`: {error}"));
    }
    let head = match case.rewrite {
        Some(rewrite) => {
            let params = rusqlite::params_from_iter(case.params.iter());
            match conn.execute(rewrite, params) {
                Ok(_) => "ok".to_owned(),
                Err(error) => format!("ERR {error}"),
            }
        }
        None => case
            .pinned
            .split(" => ")
            .next()
            .expect("a pin has an outcome")
            .to_owned(),
    };
    format!("{head} => {}", stock_rows(&conn, case.check))
}

async fn frank_outcome(conn: &Connection, case: &Case, prepared: bool) -> String {
    for sql in SETUP {
        conn.execute(sql)
            .await
            .unwrap_or_else(|error| panic!("setup `{sql}`: {error}"));
    }
    let params = case
        .params
        .iter()
        .map(|n| SqliteValue::Integer(*n))
        .collect::<Vec<_>>();
    let ran = if prepared {
        match conn.prepare(case.limited).await {
            Ok(statement) => statement.execute_with_params(&params).await,
            Err(error) => Err(error),
        }
    } else {
        conn.execute_with_params(case.limited, &params).await
    };
    let head = match ran {
        Ok(_) => "ok".to_owned(),
        Err(error) => format!("ERR {error}"),
    };
    let rows = conn
        .query(case.check)
        .await
        .unwrap_or_else(|error| panic!("check `{}`: {error}", case.check));
    format!("{head} => {}", frank_rows(&rows))
}

#[test]
fn bd_vm2fh_update_delete_order_by_limit_match_stock() {
    let expected = CASES
        .iter()
        .map(|case| {
            let answer = stock_outcome(case);
            assert_eq!(
                answer, case.pinned,
                "stock's answer to `{}` moved",
                case.limited
            );
            answer
        })
        .collect::<Vec<_>>();

    let dir = tempfile::tempdir().unwrap();
    let mut failures = Vec::new();
    asupersync::test_utils::run_test(|| async {
        for (index, (case, expected)) in CASES.iter().zip(&expected).enumerate() {
            for (how, prepared) in [("one-shot", false), ("prepared", true)] {
                let file = dir.path().join(format!("case{index}_{how}.db"));
                for (storage, path) in [("memory", ":memory:"), ("file", file.to_str().unwrap())] {
                    let conn = Connection::open(path).await.unwrap();
                    let got = frank_outcome(&conn, case, prepared).await;
                    if got != *expected {
                        failures.push(format!(
                            "{storage} {how} `{}`: fsqlite {got} / stock {expected}",
                            case.limited
                        ));
                    }
                }
            }
        }
    });
    assert!(
        failures.is_empty(),
        "{} disagreement(s) with stock:\n{}",
        failures.len(),
        failures.join("\n")
    );
}
