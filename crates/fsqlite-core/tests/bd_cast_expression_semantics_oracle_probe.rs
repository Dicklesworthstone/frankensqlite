#![recursion_limit = "512"]

//! CAST expression-semantics leaf-hunt (pane af49, 2026-08-21): frank vs
//! rusqlite over the SQLite CAST rules — CAST(x AS INTEGER) truncating a REAL
//! toward zero and parsing a text prefix (leading spaces + digits, stopping at
//! the first non-numeric), CAST(x AS REAL) incl scientific notation, CAST(x AS
//! TEXT) of ints/reals/blobs, CAST(x AS BLOB) (identity of text bytes), CAST(x
//! AS NUMERIC) choosing INT-vs-REAL, out-of-range text/real -> INTEGER clamping,
//! CAST of NULL (stays NULL), and typeof() after each CAST. Scalar results with
//! int/real distinction compared. Pass = coverage keeper; a mismatch is a leaf.

use fsqlite_core::connection::Connection;
use fsqlite_types::value::SqliteValue;

fn tag_f(v: &SqliteValue) -> String {
    match v {
        SqliteValue::Null => "NULL".to_owned(),
        SqliteValue::Integer(n) => format!("int:{n}"),
        SqliteValue::Float(f) => format!("real:{f:?}"),
        SqliteValue::Text(s) => format!("text:{s}"),
        SqliteValue::Blob(b) => format!("blob:{b:?}"),
    }
}
fn tag_r(v: &rusqlite::types::Value) -> String {
    match v {
        rusqlite::types::Value::Null => "NULL".to_owned(),
        rusqlite::types::Value::Integer(n) => format!("int:{n}"),
        rusqlite::types::Value::Real(f) => format!("real:{f:?}"),
        rusqlite::types::Value::Text(s) => format!("text:{s}"),
        rusqlite::types::Value::Blob(b) => format!("blob:{b:?}"),
    }
}

async fn fq(conn: &Connection, sql: &str) -> Vec<Vec<String>> {
    match conn.query(sql).await {
        Ok(rows) => rows
            .iter()
            .map(|r| r.values().iter().map(tag_f).collect())
            .collect(),
        Err(_) => vec![vec!["ERR".to_owned()]],
    }
}
fn rq(conn: &rusqlite::Connection, sql: &str) -> Vec<Vec<String>> {
    let Ok(mut st) = conn.prepare(sql) else {
        return vec![vec!["ERR".to_owned()]];
    };
    let n = st.column_count();
    match st.query_map([], |row| {
        Ok((0..n)
            .map(|i| tag_r(&row.get_unwrap::<_, rusqlite::types::Value>(i)))
            .collect::<Vec<_>>())
    }) {
        Ok(rows) => rows
            .collect::<Result<Vec<_>, _>>()
            .unwrap_or_else(|_| vec![vec!["ERR".to_owned()]]),
        Err(_) => vec![vec!["ERR".to_owned()]],
    }
}

/// bd-castj: a CAST is the same conversion wherever a statement evaluates it.
/// Joins, window functions, in-memory grouping, correlated subqueries,
/// recursive queries, table functions and the check of expression and partial
/// indexes had one of their own, which read an INTEGER through a double:
/// `'1e3'` was 1000, `'9007199254740993'` lost its last digit, and a join on
/// such a key returned another row. TEXT with invalid bytes came back repaired
/// from any CAST AS TEXT. Writes, checks and triggers were right already.
#[test]
fn a_cast_is_the_same_conversion_on_every_path() {
    const SETUP: &[&str] = &[
        "CREATE TABLE t (n INTEGER PRIMARY KEY, x)",
        "INSERT INTO t (x) VALUES ('1e3'), ('1e999'), ('-1e999'), ('.5'), ('5.'), ('+7'), ('1e'), \
         (' -12abc'), (''), ('0x10'), ('9223372036854775808'), ('-9223372036854775809'), \
         ('9007199254740993'), ('-9007199254740993.9'), (char(160) || '5'), \
         (char(9, 10, 11, 12, 13) || '6'), ('- 5'), ('inf'), (1e999), (9.3e18), (-2.9), (12), \
         (NULL), ('4.9e-324'), ('12' || char(0) || '4'), ('1.5e2xyz')",
        // Digits as UTF-8 and as both kinds of UTF-16, and bytes that are no text.
        "INSERT INTO t (x) VALUES (x'31653339'), (x'39303037313939323534373430393933'), \
         (x'313233ff'), (x'ff31'), (x'61ff62'), (x'c3'), (x'3100650033'), (x'31006500330020'), \
         (x'003100650033'), (x'00d83100'), (x'')",
        "CREATE TABLE one AS SELECT 1 AS z",
        "CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT)",
        "INSERT INTO users VALUES (1, 'one'), (1000, 'thousand'), (9007199254740992, 'even'), \
         (9007199254740993, 'odd')",
        "CREATE TABLE events (user_id TEXT, what TEXT)",
        "INSERT INTO events VALUES ('9007199254740993', 'in'), ('9007199254740992', 'out'), \
         ('1e3', 'junk')",
        // Text as stored by a CAST, and by a second one of that text.
        "CREATE TABLE s (n INTEGER PRIMARY KEY, y TEXT)",
        "INSERT INTO s SELECT n, CAST(x AS TEXT) FROM t",
        "UPDATE s SET y = CAST(y AS TEXT)",
        "CREATE TABLE c (a TEXT CHECK (CAST(a AS INTEGER) < 100), \
         b INTEGER DEFAULT (CAST('1e3' AS INTEGER)), g GENERATED ALWAYS AS (CAST(a AS INTEGER)))",
        "INSERT INTO c (a) VALUES ('1e3')",
        "CREATE TABLE log (z)",
        "CREATE TRIGGER e_log AFTER INSERT ON events BEGIN \
         INSERT INTO log VALUES (CAST(new.user_id AS INTEGER)); END",
        "INSERT INTO events VALUES ('9007199254740993', 'again'), ('1e3', 'again')",
        "CREATE INDEX t_cast ON t (CAST(x AS INTEGER), CAST(x AS REAL), CAST(x AS TEXT))",
        "CREATE INDEX t_part ON t (n) WHERE CAST(x AS INTEGER) = 1",
    ];
    const CASTS: &str = "quote(CAST(b.x AS INTEGER)), quote(CAST(b.x AS REAL)), \
         quote(CAST(b.x AS NUMERIC)), hex(CAST(b.x AS TEXT)), quote(CAST(b.x AS BLOB)), \
         hex(CAST(CAST(b.x AS TEXT) AS TEXT))";
    let queries = [
        format!("SELECT b.n, {CASTS} FROM t AS b ORDER BY b.n"),
        format!("SELECT b.n, {CASTS} FROM one LEFT JOIN t AS b ON 1 ORDER BY b.n"),
        format!("SELECT b.n, {CASTS} FROM one FULL JOIN t AS b ON one.z = b.n ORDER BY b.n"),
        format!("SELECT b.n, {CASTS}, count(*) FROM one, t AS b GROUP BY b.n ORDER BY b.n"),
        "SELECT n, quote(max(CAST(x AS INTEGER))), quote(max(CAST(x AS REAL))) FROM t \
         GROUP BY n ORDER BY n"
            .to_owned(),
        "SELECT CAST(x AS INTEGER) AS k, count(*) FROM t GROUP BY k ORDER BY k".to_owned(),
        "SELECT n, quote(max(CAST(x AS INTEGER)) OVER (ORDER BY n)), \
         rank() OVER (ORDER BY CAST(x AS INTEGER)) FROM t ORDER BY n"
            .to_owned(),
        "SELECT n, (SELECT quote(CAST(t.x AS INTEGER)) || quote(CAST(t.x AS REAL))) FROM t \
         ORDER BY n"
            .to_owned(),
        "SELECT n FROM t WHERE CAST(x AS INTEGER) IN (1, 5, 9007199254740993) ORDER BY n"
            .to_owned(),
        "SELECT a.n, b.n FROM t AS a JOIN t AS b ON CAST(a.x AS INTEGER) = CAST(b.x AS INTEGER) \
         ORDER BY a.n, b.n"
            .to_owned(),
        "SELECT u.name, e.what FROM users AS u JOIN events AS e \
         ON u.id = CAST(e.user_id AS INTEGER) ORDER BY 1, 2"
            .to_owned(),
        "SELECT u.name, e.what, CAST(e.user_id AS INTEGER) FROM users AS u LEFT JOIN events AS e \
         ON u.id = CAST(e.user_id AS INTEGER) ORDER BY 1, 2"
            .to_owned(),
        "SELECT name FROM users WHERE id IN (SELECT CAST(user_id AS INTEGER) FROM events) \
         ORDER BY 1"
            .to_owned(),
        "SELECT name FROM users AS u WHERE EXISTS (SELECT 1 FROM events AS e \
         WHERE CAST(e.user_id AS INTEGER) = u.id) ORDER BY 1"
            .to_owned(),
        "WITH RECURSIVE r (n) AS (SELECT CAST('3x' AS INTEGER) UNION ALL \
         SELECT n + 1 FROM r WHERE n < CAST('1e3' AS INTEGER) + 4) SELECT count(*), max(n) FROM r"
            .to_owned(),
        "SELECT value, CAST(value AS INTEGER) FROM json_each('[\"1e3\", \"9007199254740993\"]')"
            .to_owned(),
        "SELECT n, hex(y) FROM s ORDER BY n".to_owned(),
        "SELECT a, b, g FROM c".to_owned(),
        "SELECT z FROM log ORDER BY rowid".to_owned(),
        "PRAGMA integrity_check".to_owned(),
    ];
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().unwrap();
        let mut diffs = Vec::new();
        for encoding in ["UTF-8", "UTF-16le", "UTF-16be"] {
            for on_disk in [false, true] {
                let ours = dir.path().join(format!("{encoding}.db"));
                let ours = if on_disk {
                    ours.to_str().unwrap()
                } else {
                    ":memory:"
                };
                let f = Connection::open(ours).await.unwrap();
                let r = rusqlite::Connection::open_in_memory().unwrap();
                let pragma = format!("PRAGMA encoding = '{encoding}'");
                f.execute(&pragma).await.unwrap();
                r.execute_batch(&pragma).unwrap();
                for sql in SETUP {
                    r.execute_batch(sql).unwrap();
                    f.execute(sql).await.unwrap_or_else(|error| {
                        panic!("{encoding}, on disk {on_disk}: `{sql}`: {error}")
                    });
                }
                for sql in &queries {
                    let stock = rq(&r, sql);
                    assert!(!stock.is_empty() && stock[0][0] != "ERR", "SQLite: `{sql}`");
                    let frank = fq(&f, sql).await;
                    if frank != stock {
                        let row = stock.iter().zip(&frank).find(|(s, f)| s != f);
                        diffs.push(format!(
                            "{encoding}, on disk {on_disk}: `{sql}`\n     {} rows, stock {}; \
                             first (stock, frank): {row:?}",
                            frank.len(),
                            stock.len()
                        ));
                    }
                }
            }
        }
        assert!(
            diffs.is_empty(),
            "{} difference(s):\n{}",
            diffs.len(),
            diffs.join("\n")
        );
    });
}

#[test]
fn cast_expression_semantics_match_rusqlite_oracle() {
    asupersync::test_utils::run_test(|| async {
        let f = Connection::open(":memory:").await.unwrap();
        let r = rusqlite::Connection::open_in_memory().unwrap();

        let exprs = [
            // CAST AS INTEGER: real truncates toward zero
            "SELECT CAST(3.9 AS INTEGER), CAST(-3.9 AS INTEGER), CAST(3.1 AS INTEGER), CAST(-0.5 AS INTEGER)",
            // CAST AS INTEGER of text: parse a leading numeric prefix, else 0
            "SELECT CAST('123abc' AS INTEGER), CAST('  42' AS INTEGER), CAST('abc' AS INTEGER), CAST('' AS INTEGER)",
            "SELECT CAST('-17xyz' AS INTEGER), CAST('+9' AS INTEGER), CAST('  -3.7q' AS INTEGER)",
            // CAST AS INTEGER of a numeric-looking text with exponent (integer parse stops before 'e')
            "SELECT CAST('12e3' AS INTEGER), CAST('0x10' AS INTEGER)",
            // out-of-range text/real -> INTEGER clamps to i64 bounds
            "SELECT CAST('99999999999999999999' AS INTEGER), CAST(9e18 AS INTEGER), CAST(1e19 AS INTEGER), CAST(-1e19 AS INTEGER)",
            // CAST AS REAL: ints, text with exponent, leading text
            "SELECT CAST(5 AS REAL), CAST('3.14' AS REAL), CAST('1e3' AS REAL), CAST('2.5abc' AS REAL), CAST('xyz' AS REAL)",
            // CAST AS TEXT of int/real/blob
            "SELECT CAST(42 AS TEXT), CAST(3.5 AS TEXT), CAST(-7 AS TEXT)",
            "SELECT CAST(x'414243' AS TEXT)", // blob bytes 'ABC' -> text
            // CAST AS BLOB (text/int/real -> their text-encoding bytes)
            "SELECT CAST('hi' AS BLOB), CAST(42 AS BLOB), CAST(3.5 AS BLOB)",
            // CAST AS NUMERIC: integral-valued text -> INTEGER, else REAL
            "SELECT CAST('42' AS NUMERIC), CAST('42.0' AS NUMERIC), CAST('42.5' AS NUMERIC), CAST('1e2' AS NUMERIC)",
            "SELECT CAST(3.0 AS NUMERIC), CAST(3.5 AS NUMERIC)",
            // typeof after CASTs
            "SELECT typeof(CAST(1 AS REAL)), typeof(CAST(1.5 AS INTEGER)), typeof(CAST(1 AS TEXT)), typeof(CAST('x' AS BLOB))",
            "SELECT typeof(CAST('42' AS NUMERIC)), typeof(CAST('42.5' AS NUMERIC)), typeof(CAST('42.0' AS NUMERIC))",
            // CAST of NULL is NULL for every target type
            "SELECT CAST(NULL AS INTEGER), CAST(NULL AS REAL), CAST(NULL AS TEXT), CAST(NULL AS BLOB), CAST(NULL AS NUMERIC)",
            "SELECT typeof(CAST(NULL AS INTEGER))",
            // round-trip: REAL -> TEXT -> REAL preserves value
            "SELECT CAST(CAST(3.14159 AS TEXT) AS REAL)",
            // CAST in a WHERE / comparison context
            "SELECT CAST('10' AS INTEGER) = 10, CAST(10 AS TEXT) = '10', CAST(2.0 AS INTEGER) = 2",
            // hex/large integer literal cast
            "SELECT CAST(0xff AS TEXT), CAST(0xff AS REAL)",
            // whitespace-only and sign-only text
            "SELECT CAST('   ' AS INTEGER), CAST('-' AS INTEGER), CAST('.' AS REAL), CAST('.5' AS REAL)",
        ];

        let mut diffs = Vec::new();
        for q in exprs {
            let fr = fq(&f, q).await;
            let rr = rq(&r, q);
            if fr != rr {
                diffs.push(format!("  `{q}`\n     frank= {fr:?}\n     stock= {rr:?}"));
            }
        }
        assert!(
            diffs.is_empty(),
            "{} CAST-semantics divergence(s) vs rusqlite:\n{}",
            diffs.len(),
            diffs.join("\n")
        );
    });
}
