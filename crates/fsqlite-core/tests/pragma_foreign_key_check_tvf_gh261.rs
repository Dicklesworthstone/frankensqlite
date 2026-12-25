#![recursion_limit = "512"]

//! GH #261 (bd-gh-pragma-fk-check), TVF part: the table-valued form
//! `SELECT * FROM pragma_foreign_key_check([table])` must report the same FK
//! violation rows (table, rowid, parent, fkid) as `PRAGMA foreign_key_check`.
//! rusqlite is the oracle.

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

async fn assert_agree(fconn: &Connection, rconn: &rusqlite::Connection, sql: &str) {
    let mut fr: Vec<Vec<String>> = fconn
        .query(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e:?}"))
        .iter()
        .map(|r| r.values().iter().map(tag_f).collect())
        .collect();
    fr.sort();
    let mut st = rconn.prepare(sql).unwrap();
    let n = st.column_count();
    let mut rr: Vec<Vec<String>> = st
        .query_map([], |row| {
            Ok((0..n)
                .map(|i| tag_r(&row.get_unwrap::<_, rusqlite::types::Value>(i)))
                .collect())
        })
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    rr.sort();
    assert_eq!(fr, rr, "pragma_foreign_key_check TVF mismatch on `{sql}`");
}

#[test]
fn pragma_foreign_key_check_tvf_reports_violations_gh261() {
    asupersync::test_utils::run_test(|| async {
        let f = Connection::open(":memory:").await.unwrap();
        let r = rusqlite::Connection::open_in_memory().unwrap();
        // With FK enforcement off we can seed orphaned child rows that
        // foreign_key_check must then report.
        for s in [
            "PRAGMA foreign_keys = OFF",
            "CREATE TABLE p (id INTEGER PRIMARY KEY)",
            "CREATE TABLE c (id INTEGER PRIMARY KEY, pid INTEGER REFERENCES p(id))",
            "INSERT INTO p VALUES (1)",
            "INSERT INTO c VALUES (10, 1)",  // valid
            "INSERT INTO c VALUES (11, 99)", // orphan
            "INSERT INTO c VALUES (12, 42)", // orphan
        ] {
            f.execute(s).await.unwrap();
            r.execute_batch(s).unwrap();
        }
        // TVF, scoped to one table — SELECT * returns all four columns
        // (table, rowid, parent, fkid); order by the rowid column positionally
        // to avoid the separate `rowid`-name-resolution follow-up below.
        assert_agree(
            &f,
            &r,
            "SELECT * FROM pragma_foreign_key_check('c') ORDER BY 2",
        )
        .await;
        // Non-rowid projection (ordered by name) matches too.
        assert_agree(&f, &r, "SELECT \"table\", parent, fkid FROM pragma_foreign_key_check('c') ORDER BY \"table\", parent").await;
        // Whole-schema form + count, usable like any table-valued function.
        assert_agree(
            &f,
            &r,
            "SELECT * FROM pragma_foreign_key_check() ORDER BY 1, 2",
        )
        .await;
        assert_agree(&f, &r, "SELECT count(*) FROM pragma_foreign_key_check('c')").await;
    });
}

/// Child tables that are empty, get rows and lose them again, in and outside
/// of transactions. An empty one is not asked for violations (bd-shrsc).
const FILLED_AND_EMPTIED: [&str; 27] = [
    "PRAGMA foreign_keys = OFF",
    "CREATE TABLE p(id INTEGER PRIMARY KEY, u TEXT UNIQUE)",
    "CREATE TABLE c(id INTEGER PRIMARY KEY, pid REFERENCES p)",
    "CREATE TABLE two(a REFERENCES p, b REFERENCES p(u))",
    "CREATE TABLE orphan(x REFERENCES nowhere)",
    "CREATE TABLE w(k TEXT PRIMARY KEY, x REFERENCES p) WITHOUT ROWID",
    "CREATE TEMP TABLE tp(id INTEGER PRIMARY KEY)",
    "CREATE TEMP TABLE tc(x REFERENCES tp)",
    "BEGIN",
    "INSERT INTO c VALUES(5, 99)",
    "INSERT INTO tc VALUES(4)",
    "ROLLBACK",
    "SAVEPOINT s",
    "INSERT INTO two VALUES(1, 'x')",
    "ROLLBACK TO s",
    "RELEASE s",
    // More than one page of them.
    "INSERT INTO c WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 2000)
         SELECT i, i FROM n",
    "DELETE FROM c WHERE id <> 7",
    "DELETE FROM c WHERE id = 7",
    "INSERT INTO p VALUES(1, 'x')",
    "INSERT INTO two VALUES(1, 'x'), (NULL, 'y'), (2, NULL)",
    "INSERT INTO orphan VALUES(3), (NULL)",
    "INSERT INTO w VALUES('k', 7)",
    "INSERT INTO tc VALUES(4)",
    "DELETE FROM tc WHERE x = 4",
    "DELETE FROM orphan WHERE x = 3",
    "DELETE FROM two WHERE b = 'y' OR b IS NULL",
];

#[test]
fn child_tables_are_checked_while_they_have_rows() {
    asupersync::test_utils::run_test(|| async {
        let folder = tempfile::tempdir().unwrap();
        for in_memory in [true, false] {
            let place = |engine: &str| {
                if in_memory {
                    ":memory:".to_owned()
                } else {
                    folder.path().join(engine).to_string_lossy().into_owned()
                }
            };
            let ours = Connection::open(place("ours")).await.unwrap();
            let stock = rusqlite::Connection::open(place("stock")).unwrap();
            for (number, step) in FILLED_AND_EMPTIED.into_iter().enumerate() {
                ours.execute(step).await.expect(step);
                stock.execute_batch(step).expect(step);
                if number < 2 {
                    // Without `c`, a check of it is refused.
                    continue;
                }
                for check in [
                    "PRAGMA foreign_key_check",
                    "PRAGMA temp.foreign_key_check",
                    "SELECT * FROM pragma_foreign_key_check",
                    "SELECT * FROM pragma_foreign_key_check('c')",
                ] {
                    eprintln!("in memory: {in_memory}, after {step}");
                    assert_agree(&ours, &stock, check).await;
                }
            }
            ours.close().await.unwrap();
        }
    });
}

/// SQLite refuses the check when it cannot compare keys, rows or no rows.
#[test]
fn an_empty_child_table_does_not_hide_a_missing_collation() {
    const REFUSED: &str = "no such collation sequence: backwards";
    asupersync::test_utils::run_test(|| async {
        let folder = tempfile::tempdir().unwrap();
        for (number, tables) in [
            "CREATE TABLE p(b TEXT COLLATE backwards UNIQUE); CREATE TABLE c(x REFERENCES p(b));",
            "CREATE TABLE p(b TEXT COLLATE backwards PRIMARY KEY); CREATE TABLE c(x REFERENCES p);",
            "CREATE TABLE p(b TEXT UNIQUE); CREATE TABLE c(k TEXT COLLATE backwards PRIMARY KEY,
                 x REFERENCES p(b)) WITHOUT ROWID;",
        ]
        .into_iter()
        .enumerate()
        {
            let path = folder.path().join(number.to_string());
            let maker = rusqlite::Connection::open(&path).unwrap();
            maker
                .create_collation("backwards", |a: &str, b: &str| b.cmp(a))
                .unwrap();
            maker.execute_batch(tables).unwrap();
            maker.close().unwrap();

            let stock = rusqlite::Connection::open(&path).unwrap();
            let refused = stock.prepare("PRAGMA foreign_key_check").map(drop);
            let refused = refused.unwrap_err().to_string();
            assert!(refused.contains(REFUSED), "{tables}: {refused}");
            stock.close().unwrap();

            let ours = Connection::open(path.to_string_lossy()).await.unwrap();
            let refused = ours.query("PRAGMA foreign_key_check").await.map(drop);
            assert_eq!(refused.unwrap_err().to_string(), REFUSED, "{tables}");
            ours.close().await.unwrap();
        }
    });
}

/// One transaction sees no children and deletes the parent, a peer sees the
/// parent and adds a child of it. Had one run after the other, one of them
/// would have seen the other's change, so only one of them can commit.
#[test]
fn a_check_of_an_empty_child_table_is_a_read_of_it() {
    asupersync::test_utils::run_test(|| async {
        for look in [
            None,
            Some("SELECT * FROM c"),
            Some("PRAGMA foreign_key_check"),
            Some("PRAGMA foreign_key_check(c)"),
        ] {
            let folder = tempfile::tempdir().unwrap();
            let path = folder.path().join("skew.db");
            let one = Connection::open(path.to_string_lossy()).await.unwrap();
            for sql in [
                "PRAGMA foreign_keys = OFF",
                "CREATE TABLE p(id INTEGER PRIMARY KEY, v)",
                "CREATE TABLE c(x REFERENCES p)",
                "INSERT INTO p VALUES(1, 'a'), (2, 'b')",
            ] {
                one.execute(sql).await.expect(sql);
            }
            let peer = Connection::open(path.to_string_lossy()).await.unwrap();
            peer.execute("PRAGMA foreign_keys = OFF").await.unwrap();

            one.execute("BEGIN").await.unwrap();
            peer.execute("BEGIN").await.unwrap();
            if let Some(look) = look {
                assert!(one.query(look).await.unwrap().is_empty(), "{look}");
            }
            let parent = peer.query("SELECT v FROM p WHERE id = 1").await.unwrap();
            assert_eq!(parent.len(), 1);
            one.execute("DELETE FROM p WHERE id = 1").await.unwrap();
            peer.execute("INSERT INTO c VALUES(1)").await.unwrap();
            let committed = [
                peer.execute("COMMIT").await.is_ok(),
                one.execute("COMMIT").await.is_ok(),
            ];
            // Without a look at the children nothing speaks against either.
            let expected = if look.is_none() { 2 } else { 1 };
            assert_eq!(
                committed.iter().filter(|done| **done).count(),
                expected,
                "{look:?}: {committed:?}"
            );
        }
    });
}
