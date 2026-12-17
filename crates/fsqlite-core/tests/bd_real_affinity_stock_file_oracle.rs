#![recursion_limit = "512"]

//! bd-real-affinity-on-read-lsjei: stock stores an integral value of a
//! REAL-affinity column as an integer in the record, which is smaller, and
//! turns it back into a real when the column is read (`OP_RealAffinity`).
//! FrankenSQLite must do the same when it reads a file stock wrote, or
//! `291.0 / 2` answers 145.
//!
//! Stock (bundled rusqlite) builds the file. FrankenSQLite reads one copy and
//! stock reads another, and every answer must be equal. The reads cover
//! `typeof`, arithmetic, text conversion, comparisons, ORDER BY, GROUP BY,
//! aggregates, index scans, index-only reads, a WITHOUT ROWID table, an ALTER
//! TABLE default, joins, subqueries, views, windows, compounds and prepared
//! parameters. The writes cover UPDATE, INSERT ... SELECT, a trigger's `old.*`
//! and an index-driven DELETE, after which stock checks the FrankenSQLite copy
//! with `PRAGMA integrity_check`.
//!
//! The negatives are what a naive conversion gets wrong. A NUMERIC column and
//! a `FLOATING POINT` column, whose name gives it INTEGER affinity, keep their
//! integers. TEXT and BLOB values in a REAL column stay as they are. The
//! integer primary key stays an integer.

use fsqlite_core::connection::Connection;
use fsqlite_types::value::SqliteValue;

fn tag_f(v: &SqliteValue) -> String {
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

fn tag_r(v: &rusqlite::types::Value) -> String {
    match v {
        rusqlite::types::Value::Null => "NULL".to_owned(),
        rusqlite::types::Value::Integer(n) => n.to_string(),
        rusqlite::types::Value::Real(f) => format!("{f:?}"),
        rusqlite::types::Value::Text(s) => format!("'{s}'"),
        rusqlite::types::Value::Blob(b) => format!(
            "X'{}'",
            b.iter().map(|x| format!("{x:02X}")).collect::<String>()
        ),
    }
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

async fn frank_rows(f: &Connection, sql: &str, params: &[SqliteValue]) -> Vec<Vec<String>> {
    let result = if params.is_empty() {
        f.query(sql).await
    } else {
        f.query_with_params(sql, params).await
    };
    match result {
        Ok(rows) => rows
            .iter()
            .map(|r| r.values().iter().map(tag_f).collect())
            .collect(),
        Err(e) => vec![vec![format!("<ERR {e}>")]],
    }
}

fn stock_rows(r: &rusqlite::Connection, sql: &str, params: &[SqliteValue]) -> Vec<Vec<String>> {
    let mut st = match r.prepare(sql) {
        Ok(st) => st,
        Err(e) => return vec![vec![format!("<ERR {e}>")]],
    };
    let n = st.column_count();
    let params: Vec<rusqlite::types::Value> = params.iter().map(to_rusqlite).collect();
    st.query_map(rusqlite::params_from_iter(params), |row| {
        Ok((0..n)
            .map(|i| tag_r(&row.get_unwrap::<_, rusqlite::types::Value>(i)))
            .collect())
    })
    .unwrap()
    .map(Result::unwrap)
    .collect()
}

/// Built by stock. `c`, `f` and `d` have REAL affinity; `n` NUMERIC and `fp`
/// INTEGER (its type name contains "INT"). Integral reals within 2^47 are
/// stored as integers, larger ones as 8-byte reals; '12' becomes 12.0 and is
/// stored as the integer 12, 'abc' and x'01' stay TEXT and BLOB.
const SETUP: &str = "
CREATE TABLE r(id INTEGER PRIMARY KEY, c REAL, n NUMERIC, f FLOAT, d DOUBLE PRECISION,
               fp FLOATING POINT, t TEXT);
INSERT INTO r VALUES
  (1, 291.0, 5.0, 2.0, 3.0, 4.0, 'a'),
  (2, 1.5, 2.5, 0.5, -1.0, 2.5, 'b'),
  (3, 7, 7, 7, 7, 7, 'c'),
  (4, -3.0, -3.0, -3, 0, -3.0, 'd'),
  (5, 0.0, 0, 0.0, 0, 0.0, 'e'),
  (6, 140737488355327.0, 140737488355327.0, -140737488355328.0, 1e3, 9.0, 'f'),
  (7, 140737488355328.0, 1e300, 9007199254740993, 2.5e-3, 1e18, 'g'),
  (8, NULL, NULL, NULL, NULL, NULL, 'h'),
  (9, '12', '12', '12.0', ' 13 ', '14', 'i'),
  (10, 'abc', 'abc', x'01', '', 'xyz', 'j'),
  (11, 7.0, 6.0, 7.5, 8, 9, 'k'),
  (12, 1000000, 1000000, 99, -42, 1e15, 'l');
CREATE INDEX r_c ON r(c);
CREATE INDEX r_fc ON r(f, c);
CREATE TABLE w(k REAL PRIMARY KEY, v REAL, s TEXT) WITHOUT ROWID;
INSERT INTO w VALUES (3, 1.5, 'x'), (4.0, 8, 'y'), (2.5, 2, 'z'), (7, 291, 'q'), (-3, 0, 'm');
ALTER TABLE r ADD COLUMN e REAL DEFAULT 4;
ALTER TABLE r ADD COLUMN g NUMERIC DEFAULT 4.0;
INSERT INTO r(id, c, n, f, d, fp, t, e, g) VALUES (13, 13, 13, 13, 13, 13, 'm', 6, 6.0);
CREATE TABLE log(id INTEGER, half, kind TEXT);
CREATE VIEW rv AS SELECT id, c, c / 2 AS half FROM r;
";

const QUERIES: [&str; 32] = [
    "SELECT id, c, typeof(c), n, typeof(n), f, typeof(f), d, typeof(d), fp, typeof(fp) FROM r ORDER BY id",
    "SELECT id, c / 2, typeof(c + 0), f * 3, d - 1, n / 2, fp / 2 FROM r WHERE id <= 7 OR id >= 11 ORDER BY id",
    "SELECT * FROM r ORDER BY id",
    "SELECT id, c || '', printf('%s', c), quote(c), CAST(c AS TEXT), json_quote(c) FROM r ORDER BY id",
    "SELECT json_group_array(c), json_group_array(f), json_group_array(d) FROM r",
    "SELECT id, typeof(c) FROM r WHERE c > 6 ORDER BY c",
    "SELECT c, typeof(c) FROM r WHERE c > 0 ORDER BY c",
    "SELECT c FROM r WHERE c BETWEEN -5 AND 300 ORDER BY c DESC",
    "SELECT f, c, typeof(f), typeof(c) FROM r WHERE f >= 0 ORDER BY f, c",
    "SELECT count(*) FROM r WHERE c = 7",
    "SELECT id FROM r WHERE c = 7.0 ORDER BY id",
    "SELECT id, c / 2 FROM r WHERE c = '7' ORDER BY id",
    "SELECT sum(c), total(c), avg(c), min(c), max(c), typeof(sum(c)), typeof(min(c)), count(c) FROM r WHERE id <> 10",
    "SELECT min(c), max(c), typeof(min(c)), typeof(max(c)) FROM r",
    "SELECT sum(n), typeof(sum(n)), sum(fp), typeof(sum(fp)), sum(f), typeof(sum(f)) FROM r WHERE id IN (1, 3, 4, 5, 11, 12)",
    "SELECT c, count(*), typeof(c) FROM r GROUP BY c ORDER BY c",
    "SELECT typeof(c), count(*), sum(c) FROM r GROUP BY typeof(c) ORDER BY 1",
    "SELECT DISTINCT typeof(c), typeof(f) FROM r ORDER BY 1, 2",
    "SELECT id, e, typeof(e), e / 3, g, typeof(g) FROM r ORDER BY id",
    "SELECT k, typeof(k), v, typeof(v), v / 2, s FROM w ORDER BY k",
    "SELECT k, v / 4 FROM w WHERE k = 3",
    "SELECT r.id, r.c / 2, w.v / 2, typeof(w.k) FROM r JOIN w ON w.k = r.c ORDER BY r.id",
    "SELECT id, (SELECT v / 2 FROM w WHERE w.k = r.c) FROM r ORDER BY id",
    "SELECT id FROM r WHERE c IN (SELECT k FROM w) ORDER BY id",
    "SELECT (SELECT c FROM r WHERE id = 1) / 2, (SELECT max(c) FROM r WHERE id < 9) / 2",
    "SELECT c / 2, typeof(c) FROM r WHERE id = 3",
    "SELECT id, half, typeof(c) FROM rv WHERE id < 9 ORDER BY id",
    "WITH x AS (SELECT id, c FROM r WHERE id IN (1, 3, 11)) SELECT id, c / 2, typeof(c) FROM x ORDER BY id",
    "SELECT id, c / 2, sum(c) OVER (ORDER BY id), typeof(sum(c) OVER (ORDER BY id)) FROM r WHERE id < 8 ORDER BY id",
    "SELECT c FROM r WHERE id IN (1, 3) UNION ALL SELECT v FROM w ORDER BY 1",
    "SELECT c FROM r WHERE id IN (1, 3) UNION SELECT k FROM w ORDER BY 1",
    "SELECT id, c / 2 FROM r ORDER BY c / 2 DESC, id LIMIT 4",
];

/// Prepared reads with parameters: a rowid point lookup, an index seek and a
/// WITHOUT ROWID primary-key seek.
const PARAM_QUERIES: [(&str, i64); 6] = [
    ("SELECT c / 2, typeof(c), f / 2 FROM r WHERE id = ?1", 1),
    ("SELECT c / 2, typeof(c), f / 2 FROM r WHERE id = ?1", 3),
    ("SELECT id, c / 2 FROM r WHERE c = ?1 ORDER BY id", 7),
    ("SELECT id, c FROM r WHERE c >= ?1 ORDER BY c", 291),
    ("SELECT v / 2, typeof(k) FROM w WHERE k = ?1", 4),
    ("SELECT count(*), sum(c) FROM r WHERE c < ?1", 300),
];

/// Writes that read a REAL column as they go. Each runs on both copies.
const MUTATIONS: [&str; 6] = [
    "UPDATE r SET t = c / 2 WHERE id <= 4",
    "INSERT INTO log SELECT id, c / 2, typeof(c) FROM r WHERE id < 9",
    "UPDATE r SET n = n + 1 WHERE id = 3",
    "CREATE TRIGGER r_t AFTER UPDATE OF t ON r BEGIN \
       INSERT INTO log VALUES (old.id, old.c / 2, typeof(old.c) || '/' || typeof(new.f)); \
     END; \
     UPDATE r SET t = 'z' WHERE id IN (1, 3, 11, 12)",
    "DELETE FROM r WHERE c = 7",
    "UPDATE w SET s = v / 2 WHERE k > 2; DELETE FROM w WHERE k = 4",
];

const AFTER_QUERIES: [&str; 5] = [
    "SELECT id, c, typeof(c), t, n, typeof(n) FROM r ORDER BY id",
    "SELECT id, half, kind FROM log ORDER BY rowid",
    "SELECT k, v, s, typeof(k) FROM w ORDER BY k",
    "SELECT c, typeof(c) FROM r WHERE c > 0 ORDER BY c",
    "SELECT f, c FROM r WHERE f >= 0 ORDER BY f, c",
];

async fn compare(
    label: &str,
    frank: &Connection,
    stock: &rusqlite::Connection,
    query: &str,
    params: &[SqliteValue],
    failures: &mut Vec<String>,
) {
    let (f, s) = (
        frank_rows(frank, query, params).await,
        stock_rows(stock, query, params),
    );
    if f != s {
        failures.push(format!(
            "{label}: `{query}` {params:?}:\n  frank {f:?}\n  stock {s:?}"
        ));
    }
}

#[test]
fn real_columns_of_a_stock_written_file_read_back_as_reals() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("temp dir");
        let seed = dir.path().join("seed.db");
        rusqlite::Connection::open(&seed)
            .expect("stock seed open")
            .execute_batch(SETUP)
            .expect("stock seed setup");
        let frank_path = dir.path().join("frank.db");
        let stock_path = dir.path().join("stock.db");
        std::fs::copy(&seed, &frank_path).expect("copy seed for frank");
        std::fs::copy(&seed, &stock_path).expect("copy seed for stock");

        let stock = rusqlite::Connection::open(&stock_path).expect("stock open");
        let frank = Connection::open(frank_path.to_str().expect("utf-8 path"))
            .await
            .expect("open stock-written file");

        let mut failures = Vec::new();
        for query in QUERIES {
            compare("loaded", &frank, &stock, query, &[], &mut failures).await;
        }
        for (query, param) in PARAM_QUERIES {
            let params = [SqliteValue::Integer(param)];
            compare("prepared", &frank, &stock, query, &params, &mut failures).await;
        }
        for (step, mutation) in MUTATIONS.iter().enumerate() {
            if let Err(error) = frank.execute_batch(mutation).await {
                failures.push(format!("mutation {step} `{mutation}` failed on frank: {error}"));
            }
            stock.execute_batch(mutation).expect("stock mutation");
            let label = format!("after mutation {step}");
            for query in AFTER_QUERIES {
                compare(&label, &frank, &stock, query, &[], &mut failures).await;
            }
        }
        for query in QUERIES {
            compare("after all mutations", &frank, &stock, query, &[], &mut failures).await;
        }
        frank.close().await.expect("close");

        let check: String = rusqlite::Connection::open(&frank_path)
            .expect("stock opens the FrankenSQLite copy")
            .query_row("PRAGMA integrity_check", [], |row| row.get(0))
            .expect("integrity_check");
        if check != "ok" {
            failures.push(format!("stock integrity_check of the FrankenSQLite copy: {check}"));
        }

        assert!(
            failures.is_empty(),
            "{} answers differ from SQLite:\n{}",
            failures.len(),
            failures.join("\n")
        );
    });
}

/// Writes after [`SETUP`] that store REAL-affinity values through every
/// table-row writer: INSERT ... SELECT, UPDATE (the same size and growing),
/// UPSERT, REPLACE (with ALTER TABLE defaults), a trigger, a STRICT table, a
/// no-type column that keeps its reals, CHECKs, partial and expression
/// indexes, generated columns, `PRAGMA ignore_check_constraints` and the
/// boundary values (bd-wbefq).
const WRITES: &str = "
CREATE TABLE s(id INTEGER PRIMARY KEY, c REAL, a ANY, i INTEGER, t TEXT) STRICT;
INSERT INTO s VALUES (1, 3.0, 3.0, 3, '3.0'), (2, 4, 4.0, 4.0, 'x'), (3, 2.5, 2.5, 5, 'y'),
  (4, -0.0, -0.0, 0, 'z'), (5, NULL, NULL, NULL, NULL), (6, 140737488355328, 1e300, -7, 'w');
INSERT INTO r(id, c, n, f, d, fp, t) SELECT id + 100, c * 2, n, f * 2, d, fp, t FROM r WHERE id <= 12;
UPDATE r SET c = c + 1, f = f / 2 WHERE id % 3 = 0;
UPDATE r SET d = 1e100 WHERE id = 104;
INSERT INTO r(id, c, t) VALUES (200, 5.0, 'u') ON CONFLICT(id) DO UPDATE SET c = excluded.c;
INSERT INTO r(id, c, t) VALUES (200, 6.0, 'u') ON CONFLICT(id) DO UPDATE SET c = excluded.c * 2;
REPLACE INTO r(id, c, t) VALUES (1, 17.0, 'rep');
INSERT INTO r(id, c, f, t) VALUES (300, 0.0, 0.0, 'z'), (301, 1.0, -1.0, 'o'), (302, 0.5, 1e300, 'h'),
  (303, 1e300, -1e300, 'big'), (304, -140737488355328.0, 140737488355327.0, 'lo'),
  (305, 140737488355328.0, -140737488355329.0, 'hi'), (306, '8.0', ' 9 ', 'txt'), (307, 'nan', x'00', 'odd');
CREATE TABLE z(c REAL, f FLOAT, n NUMERIC, b, t TEXT);
INSERT INTO z VALUES (-0.0, -0.0, -0.0, -0.0, 'neg'), (1.0, 2.0, 3.0, 4.0, 5.0),
  (140737488355327.0, -140737488355328.0, 0.5, 6.0, 7.0), (140737488355328.0, 1e300, 2.0, 'x', x'01');
UPDATE z SET b = c * 2 WHERE rowid <= 3;
CREATE TABLE k(id INTEGER PRIMARY KEY, c REAL CHECK (c > -1e18), d REAL);
INSERT INTO k VALUES (1, 3.0, 4.0), (2, 2.5, 6);
UPDATE k SET c = 8.0 WHERE id = 1;
CREATE TABLE u(id INTEGER PRIMARY KEY, c REAL, d REAL, e INTEGER);
CREATE INDEX u_e ON u(e);
INSERT INTO u VALUES (1, 3.0, 4.0, 1), (2, 5.0, 6.0, 2), (3, 7.0, 8.0, 3);
UPDATE u SET d = 9.0 WHERE id = 1;
UPDATE u SET e = 4 WHERE id = 2;
UPDATE u SET id = 10 WHERE id = 3;
CREATE TABLE sw(c REAL PRIMARY KEY, d REAL) STRICT, WITHOUT ROWID;
INSERT INTO sw VALUES (3.0, 4.0), (2.5, 5);
CREATE TRIGGER r_ins AFTER INSERT ON r WHEN new.id = 400 BEGIN
  INSERT INTO log VALUES (new.id, new.c, typeof(new.c));
  INSERT INTO s(id, c, a, i, t) VALUES (new.id, new.c, new.c, 1, 'trig');
END;
INSERT INTO r(id, c, t) VALUES (400, 40.0, 'trig');
INSERT INTO log SELECT id, c * 2, 'half' FROM r WHERE id BETWEEN 300 AND 305;
CREATE TABLE ck(id INTEGER PRIMARY KEY, c REAL, d REAL, b INT CHECK (b > 0));
INSERT INTO ck VALUES (1, 3.0, 4.0, 1), (2, 5, 6.5, 2), (3, 7.0, 8.0, 3);
UPDATE ck SET c = 8.0 WHERE id = 1;
UPDATE ck SET b = 4 WHERE id = 2;
UPDATE ck SET id = 30 WHERE id = 3;
CREATE TABLE cr(id INTEGER PRIMARY KEY, c REAL, CHECK (id > 0));
INSERT INTO cr VALUES (1, 3.0), (2, 4.0);
UPDATE cr SET c = 5.0 WHERE id = 1;
UPDATE cr SET id = 20 WHERE id = 2;
CREATE TABLE px(id INTEGER PRIMARY KEY, c REAL, d REAL, b INT);
CREATE INDEX px_b ON px(b) WHERE c > 0;
CREATE INDEX px_e ON px(b + 1);
CREATE INDEX px_r ON px(c * 2);
INSERT INTO px VALUES (1, 3.0, 4.0, 1), (2, 5.0, 6.0, 2), (3, 7.0, 8.0, 3);
UPDATE px SET d = 7.0 WHERE id = 1;
UPDATE px SET c = 9.0 WHERE id = 2;
UPDATE px SET b = 5 WHERE id = 3;
CREATE TABLE gx(id INTEGER PRIMARY KEY, c REAL, d REAL, g REAL AS (d * 2) STORED, h AS (c + 1));
CREATE INDEX gx_h ON gx(h);
INSERT INTO gx(id, c, d) VALUES (1, 3.0, 4.0), (2, 5.0, 6.0);
UPDATE gx SET d = 8.0 WHERE id = 1;
UPDATE gx SET c = 2.0 WHERE id = 2;
CREATE TABLE wr(k INTEGER PRIMARY KEY, c REAL) WITHOUT ROWID;
INSERT INTO wr VALUES (1, 3.0), (2, 2.5);
UPDATE wr SET c = 4.0 WHERE k = 1;
CREATE TABLE nz(c REAL, d REAL);
INSERT INTO nz VALUES (-0.0, 0.0), (1e15, -1e15), (140737488355327, -140737488355329);
PRAGMA ignore_check_constraints = ON;
INSERT INTO ck VALUES (4, 10.0, 11.0, 4);
PRAGMA ignore_check_constraints = OFF;
CREATE TABLE xs(a REAL, b REAL);
INSERT INTO xs SELECT c, d FROM ck;
CREATE TABLE ci(id INTEGER PRIMARY KEY, c REAL, b INT);
INSERT INTO ci VALUES (1, 3.0, 1), (2, 2.5, 2), (3, -0.0, 3), (4, 7, 4);
CREATE INDEX ci_cb ON ci(c, b);
UPDATE ci SET b = 9 WHERE id = 1;
UPDATE ci SET b = 8 WHERE c = 7;
CREATE TABLE pi(id INTEGER PRIMARY KEY, c REAL, d REAL, t TEXT);
CREATE TABLE pu(id INTEGER PRIMARY KEY, c REAL, t TEXT);
INSERT INTO pu VALUES (1, 1.25, 'a'), (2, 2.25, 'b'), (3, 3.25, 'c');
CREATE TABLE pj(id INTEGER PRIMARY KEY, c REAL, t TEXT);
";

/// Reads of the written rows, beside [`QUERIES`].
const WRITTEN_QUERIES: [&str; 24] = [
    "SELECT id, c, typeof(c), b FROM ci ORDER BY id",
    "SELECT id, c, typeof(c) FROM ci WHERE c > 0 ORDER BY c, b",
    "SELECT id, c, typeof(c), d, typeof(d), b FROM ck ORDER BY id",
    "SELECT id, c, typeof(c) FROM cr ORDER BY id",
    "SELECT id, c, typeof(c), d, typeof(d), b FROM px ORDER BY id",
    "SELECT id, c, d, g, typeof(g), h, typeof(h) FROM gx ORDER BY id",
    "SELECT k, c, typeof(c) FROM wr ORDER BY k",
    "SELECT c, typeof(c), quote(c), d, typeof(d) FROM nz ORDER BY rowid",
    "SELECT a, typeof(a), b, typeof(b) FROM xs ORDER BY rowid",
    "SELECT id, c, typeof(c), d, typeof(d), t FROM pi ORDER BY id",
    "SELECT id, c, typeof(c), t FROM pu ORDER BY id",
    "SELECT count(*), sum(c), typeof(sum(c)), group_concat(typeof(c)) FROM pj",
    "SELECT rowid, c, typeof(c), f, typeof(f), n, typeof(n), b, typeof(b), t FROM z ORDER BY rowid",
    "SELECT id, c, typeof(c), d, typeof(d) FROM k ORDER BY id",
    "SELECT id, c, typeof(c), d, typeof(d), e FROM u ORDER BY id",
    "SELECT c, typeof(c), d, typeof(d) FROM sw ORDER BY c",
    "SELECT id, c, typeof(c), f, typeof(f), d, typeof(d), quote(c), e, typeof(e), g FROM r ORDER BY id",
    "SELECT id, c, typeof(c), a, typeof(a), i, typeof(i), t FROM s ORDER BY id",
    "SELECT id, half, typeof(half), kind FROM log ORDER BY rowid",
    "SELECT count(*), sum(c), total(c), avg(c), min(c), max(c), typeof(sum(c)), sum(b), typeof(sum(b)) FROM big",
    "SELECT typeof(c), typeof(b), count(*) FROM big GROUP BY 1, 2 ORDER BY 1, 2",
    "SELECT c, b FROM big WHERE c = 5000 OR c = 5000.5 OR b = 7 ORDER BY id",
    "SELECT id FROM big WHERE c > 9999.0 AND c < 10001 ORDER BY c",
    "SELECT c / 2, c * 1, c || '', CAST(c AS TEXT), json_object('c', c) FROM s WHERE id <> 6 ORDER BY id",
];

/// A b-tree's records as (rowid, record bytes).
type BtreeRecords = Vec<(u64, Vec<u8>)>;

/// The leaf records of the b-tree rooted at `root` in a checkpointed database
/// file, as (rowid, record bytes), sorted: a rowid table's rows, or an index's
/// (or WITHOUT ROWID table's) keys with rowid 0. Every record these tests
/// write fits on its page (no overflow page).
fn btree_records(file: &[u8], root: u32) -> BtreeRecords {
    fn varint(bytes: &[u8]) -> (u64, usize) {
        let mut value = 0_u64;
        for (i, &byte) in bytes.iter().take(9).enumerate() {
            if i == 8 {
                return ((value << 8) | u64::from(byte), 9);
            }
            value = (value << 7) | u64::from(byte & 0x7f);
            if byte < 0x80 {
                return (value, i + 1);
            }
        }
        unreachable!("a varint is at most nine bytes")
    }
    let page_size = match u16::from_be_bytes([file[16], file[17]]) {
        1 => 65_536,
        size => usize::from(size),
    };
    let mut records = Vec::new();
    let mut pages = vec![root];
    while let Some(page_no) = pages.pop() {
        let start = (usize::try_from(page_no).expect("page number") - 1) * page_size;
        let page = &file[start..start + page_size];
        let header = if page_no == 1 { 100 } else { 0 };
        let kind = page[header];
        let interior = matches!(kind, 0x02 | 0x05);
        assert!(
            matches!(kind, 0x02 | 0x05 | 0x0a | 0x0d),
            "page {page_no} of the b-tree rooted at {root} has type {kind}"
        );
        let cells = usize::from(u16::from_be_bytes([page[header + 3], page[header + 4]]));
        let pointers = header + if interior { 12 } else { 8 };
        if interior {
            pages.push(u32::from_be_bytes(
                page[header + 8..header + 12].try_into().expect("right child"),
            ));
        }
        for cell in 0..cells {
            let at = pointers + 2 * cell;
            let offset = usize::from(u16::from_be_bytes([page[at], page[at + 1]]));
            if interior {
                pages.push(u32::from_be_bytes(
                    page[offset..offset + 4].try_into().expect("left child"),
                ));
            }
            match kind {
                0x0d => {
                    let (len, a) = varint(&page[offset..]);
                    let (rowid, b) = varint(&page[offset + a..]);
                    let body = offset + a + b;
                    let len = usize::try_from(len).expect("record length");
                    records.push((rowid, page[body..body + len].to_vec()));
                }
                // An index key lives in its leaf cell or, on an interior
                // page, in the divider cell after the left child.
                0x0a | 0x02 => {
                    let start = offset + if kind == 0x02 { 4 } else { 0 };
                    let (len, a) = varint(&page[start..]);
                    let body = start + a;
                    let len = usize::try_from(len).expect("key length");
                    records.push((0, page[body..body + len].to_vec()));
                }
                _ => {}
            }
        }
    }
    records.sort();
    records
}

/// Checkpoint `path` into its main file with stock, then the records of each
/// table and index b-tree, by name.
fn btree_records_by_name(path: &std::path::Path) -> Vec<(String, BtreeRecords)> {
    let stock = rusqlite::Connection::open(path).expect("stock opens the file");
    let _: (i64, i64, i64) = stock
        .query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |row| {
            Ok((row.get(0)?, row.get(1)?, row.get(2)?))
        })
        .expect("checkpoint");
    let mut st = stock
        .prepare(
            "SELECT name, rootpage FROM sqlite_master WHERE type IN ('table', 'index') \
             AND rootpage > 0 ORDER BY name",
        )
        .expect("schema");
    let tables: Vec<(String, u32)> = st
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
        .expect("schema rows")
        .map(Result::unwrap)
        .collect();
    drop(st);
    drop(stock);
    let file = std::fs::read(path).expect("read the database file");
    tables
        .into_iter()
        .map(|(name, root)| {
            let records = btree_records(&file, root);
            (name, records)
        })
        .collect()
}

/// The serial types of a record, for a readable failure.
fn serial_types(record: &[u8]) -> Vec<u64> {
    let mut types = Vec::new();
    let header_len = usize::from(record[0]);
    let mut at = 1;
    while at < header_len {
        let mut value = 0_u64;
        loop {
            let byte = record[at];
            at += 1;
            value = (value << 7) | u64::from(byte & 0x7f);
            if byte < 0x80 {
                break;
            }
        }
        types.push(value);
    }
    types
}

#[test]
fn prepared_insert_stores_integral_reals_in_indexed_tables_like_stock() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().unwrap();
        let frank = dir.path().join("frank.db");
        let stock = dir.path().join("stock.db");
        let f = Connection::open(frank.to_str().unwrap()).await.unwrap();
        let r = rusqlite::Connection::open(&stock).unwrap();
        let setup = "CREATE TABLE t(id INTEGER PRIMARY KEY, k TEXT, v REAL);
                     CREATE INDEX t_k ON t(k);
                     CREATE TABLE u(id INTEGER PRIMARY KEY, v REAL);
                     CREATE INDEX u_v ON u(v);
                     BEGIN;";
        f.execute_batch(setup).await.unwrap();
        r.execute_batch(setup).unwrap();
        for sql in [
            "INSERT INTO t(k,v) VALUES ('a',?1)",
            "INSERT INTO u(v) VALUES (?1)",
        ] {
            let stmt = f.prepare(sql).await.unwrap();
            for v in [
                SqliteValue::Float(8.0),
                SqliteValue::Integer(19),
                SqliteValue::Text("10.0".into()),
                SqliteValue::Float(-0.0),
            ] {
                assert_eq!(r.execute(sql, [to_rusqlite(&v)]).unwrap(), 1);
                assert_eq!(stmt.execute_with_params(&[v]).await.unwrap(), 1);
            }
        }
        let sql = "INSERT INTO t(k,v) VALUES ('b',7.0)";
        assert_eq!(f.prepare(sql).await.unwrap().execute().await.unwrap(), 1);
        assert_eq!(r.execute(sql, []).unwrap(), 1);
        f.execute("COMMIT").await.unwrap();
        r.execute_batch("COMMIT").unwrap();
        f.close().await.unwrap();
        drop(r);
        assert_eq!(btree_records_by_name(&frank), btree_records_by_name(&stock));
    });
}

#[test]
fn rowid_accepts_real_minimum_without_truncating_other_lookup_keys() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("rowid.db");
        let stock = rusqlite::Connection::open(&path).unwrap();
        stock
            .execute_batch(
                "CREATE TABLE p(id INTEGER PRIMARY KEY, v TEXT);
                 INSERT INTO p VALUES(-9223372036854775808,'min'),(0,'zero'),(1,'one'),
                                     (9223372036854775807,'max');
                 CREATE TABLE c(fk REAL);
                 INSERT INTO c VALUES(-9223372036854775808.0),(1.5),(0.0),(NULL);",
            )
            .unwrap();
        let frank = Connection::open(path.to_str().unwrap()).await.unwrap();
        let mut failures = Vec::new();
        for sql in [
            "SELECT v FROM p WHERE id=-9223372036854775808.0",
            "SELECT v FROM p WHERE rowid='-9223372036854775808.0'",
            "SELECT v FROM p WHERE +id=-9223372036854775808.0",
            "SELECT c.rowid, (SELECT v FROM p WHERE id=c.fk) FROM c ORDER BY c.rowid",
            "SELECT c.rowid FROM c WHERE EXISTS(SELECT 1 FROM p WHERE id=c.fk) ORDER BY c.rowid",
            "SELECT c.rowid,v FROM c CROSS JOIN p WHERE p.id=c.fk ORDER BY c.rowid",
            "SELECT c.rowid,v FROM c LEFT JOIN p ON p.id=c.fk ORDER BY c.rowid",
            "SELECT v FROM p ORDER BY id LIMIT -9223372036854775808.0",
            "SELECT v FROM p ORDER BY id LIMIT 1 OFFSET -9223372036854775808.0",
            "SELECT 7 LIMIT (SELECT -9223372036854775808.0)",
            "SELECT v FROM p WHERE id IN ('-9223372036854775808.0',1.5,'0') ORDER BY id",
            "SELECT -9 LIMIT '-9223372036854775808'",
            "SELECT 13 LIMIT CAST('-9223372036854775808.0' AS REAL)",
        ] {
            compare("rowid", &frank, &stock, sql, &[], &mut failures).await;
        }
        for sql in [
            "SELECT -9 LIMIT '-9223372036854775808.0'",
            "SELECT v FROM p ORDER BY id LIMIT 1 OFFSET '-9223372036854775808.0'",
            "SELECT 7 LIMIT (SELECT '-9223372036854775808.0')",
            "SELECT 7 LIMIT 9223372036854775808.0",
        ] {
            let error = stock.query_row(sql, [], |_| Ok(())).unwrap_err();
            assert_eq!(error.to_string(), "datatype mismatch", "{sql}");
            assert!(
                matches!(
                    frank.query(sql).await,
                    Err(fsqlite_error::FrankenError::DatatypeMismatch)
                ),
                "{sql}"
            );
        }
        let sql = "SELECT v FROM p WHERE id=?1";
        let stmt = frank.prepare(sql).await.unwrap();
        for key in [
            SqliteValue::Float(-9_223_372_036_854_775_808.0),
            SqliteValue::Text("-9223372036854775808.0".into()),
            SqliteValue::Integer(i64::MIN),
            SqliteValue::Float(-9_223_372_036_854_777_856.0),
            SqliteValue::Integer(i64::MAX),
            SqliteValue::Float(9_223_372_036_854_775_808.0),
            SqliteValue::Float(1.5),
            SqliteValue::Float(-0.0),
            SqliteValue::Text("1.0".into()),
            SqliteValue::Text("1x".into()),
            SqliteValue::Blob(vec![b'1'].into()),
            SqliteValue::Null,
        ] {
            let params = std::slice::from_ref(&key);
            let expected = stock_rows(&stock, sql, params);
            let actual: Vec<Vec<String>> = stmt
                .query_with_params(params)
                .await
                .unwrap()
                .iter()
                .map(|row| row.values().iter().map(tag_f).collect())
                .collect();
            if actual != expected {
                failures.push(format!("key {key:?}: frank {actual:?}, stock {expected:?}"));
            }
        }
        drop(stmt);
        frank.close().await.unwrap();
        assert!(failures.is_empty(), "{}", failures.join("\n"));
    });
}

#[test]
fn integer_primary_key_accepts_exact_minimum_across_prepared_dml() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("dml-min.db");
        let f = Connection::open(path.to_str().unwrap()).await.unwrap();
        let stock = rusqlite::Connection::open_in_memory().unwrap();
        let setup = "CREATE TABLE t(id INTEGER PRIMARY KEY, n INTEGER);
                     INSERT INTO t VALUES(0,0),(1,1),(9223372036854775807,2);
                     BEGIN;";
        f.execute_batch(setup).await.unwrap();
        stock.execute_batch(setup).unwrap();
        let minimum = SqliteValue::Float(-9_223_372_036_854_775_808.0);
        let sql = "INSERT INTO t VALUES(?1,3)";
        let insert = f.prepare(sql).await.unwrap();
        for bad_key in [
            SqliteValue::Text("-9223372036854775808.0".into()),
            SqliteValue::Float(-9_223_372_036_854_777_856.0),
            SqliteValue::Float(9_223_372_036_854_775_808.0),
            SqliteValue::Float(1.5),
            SqliteValue::Blob(vec![b'3'].into()),
        ] {
            let error = stock.execute(sql, [to_rusqlite(&bad_key)]).unwrap_err();
            assert_eq!(error.to_string(), "datatype mismatch", "{bad_key:?}");
            let outcome = insert
                .execute_with_params(std::slice::from_ref(&bad_key))
                .await;
            assert!(
                matches!(outcome, Err(fsqlite_error::FrankenError::DatatypeMismatch)),
                "{bad_key:?}: {outcome:?}"
            );
        }
        let key = std::slice::from_ref(&minimum);
        assert_eq!(stock.execute(sql, [to_rusqlite(&minimum)]).unwrap(), 1);
        assert_eq!(insert.execute_with_params(key).await.unwrap(), 1);
        assert_eq!(f.last_insert_rowid(), i64::MIN);
        drop(insert);
        let sql = "UPDATE t SET n=?1 WHERE id=?2";
        let update = f.prepare(sql).await.unwrap();
        for (key, n) in [
            (minimum, 7),
            (SqliteValue::Text("-9223372036854775808.0".into()), 9),
            (SqliteValue::Float(9_223_372_036_854_775_808.0), 10),
            (SqliteValue::Float(1.5), 11),
            (SqliteValue::Null, 12),
        ] {
            let params = [SqliteValue::Integer(n), key];
            let expected = stock
                .execute(sql, rusqlite::params_from_iter(params.iter().map(to_rusqlite)))
                .unwrap();
            assert_eq!(update.execute_with_params(&params).await.unwrap(), expected);
        }
        drop(update);
        f.execute("COMMIT").await.unwrap();
        stock.execute_batch("COMMIT").unwrap();
        f.close().await.unwrap();
        let saved = rusqlite::Connection::open(&path).unwrap();
        let sql = "SELECT id,n,typeof(id),typeof(n) FROM t ORDER BY id";
        assert_eq!(stock_rows(&saved, sql, &[]), stock_rows(&stock, sql, &[]));
    });
}

#[test]
fn prepared_insert_distinguishes_float_minimum_from_i64_minimum() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().unwrap();
        let frank = dir.path().join("frank.db");
        let stock = dir.path().join("stock.db");
        let f = Connection::open(frank.to_str().unwrap()).await.unwrap();
        let r = rusqlite::Connection::open(&stock).unwrap();
        let setup = "CREATE TABLE plain(k INTEGER);
                     CREATE TABLE indexed(k NUMERIC);
                     CREATE INDEX by_value ON indexed(k);
                     BEGIN;";
        f.execute_batch(setup).await.unwrap();
        r.execute_batch(setup).unwrap();
        for sql in [
            "INSERT INTO plain VALUES (?1)",
            "INSERT INTO indexed VALUES (?1)",
        ] {
            let stmt = f.prepare(sql).await.unwrap();
            for v in [
                SqliteValue::Float(-9_223_372_036_854_775_808.0),
                SqliteValue::Float(-9_223_372_036_854_774_784.0),
                SqliteValue::Integer(i64::MIN),
                SqliteValue::Float(9_223_372_036_854_775_808.0),
            ] {
                assert_eq!(r.execute(sql, [to_rusqlite(&v)]).unwrap(), 1);
                assert_eq!(stmt.execute_with_params(&[v]).await.unwrap(), 1);
            }
        }
        f.execute("COMMIT").await.unwrap();
        r.execute_batch("COMMIT").unwrap();
        f.close().await.unwrap();
        drop(r);
        assert_eq!(btree_records_by_name(&frank), btree_records_by_name(&stock));
    });
}

/// bd-wbefq: FrankenSQLite stores an integral real of a REAL-affinity column
/// as an integer exactly where stock (bundled SQLite 3.54) does, so the same
/// statements write byte-identical table and index b-trees; each engine reads
/// the other's file with the same answers, and stock finds FrankenSQLite's
/// file sound. Stock's `MakeRecord` stores the integer (-2^47 to 2^47 - 1,
/// -0.0 as 0) when it applies the affinity itself: in a STRICT table, and in
/// a rowid table unless the statement evaluates a CHECK that reads a changed
/// column or builds an index key first (every CHECK and index on an INSERT;
/// on an UPDATE, a CHECK reading an assigned column or a moved rowid, and an
/// index whose key, expression or partial WHERE reads one, or any index when
/// the rowid moves; a generated column reading an assigned column counts as
/// assigned). `r`, `ck`, `cr`, `px` and `gx` cover both sides of each rule;
/// `w` and `wr` are WITHOUT ROWID, which keeps its reals unless STRICT. The
/// prepared direct INSERT and UPDATE lanes (`pi`, `pu`) and the compiled
/// insert template (`pj`) build records without `MakeRecord` and must agree.
/// A real in a column without REAL affinity, a non-integral real, 2^47 and
/// beyond, text and blobs keep their storage.
#[test]
#[allow(clippy::too_many_lines)]
fn real_columns_written_by_frankensqlite_are_stored_and_read_as_stock_stores_them() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("temp dir");
        let frank_path = dir.path().join("frank.db");
        let stock_path = dir.path().join("stock.db");
        let stock = rusqlite::Connection::open(&stock_path).expect("stock open");
        let frank = Connection::open(frank_path.to_str().expect("utf-8 path"))
            .await
            .expect("frank open");
        let mut failures = Vec::new();

        // The same statements on both engines: SETUP's literal VALUES and
        // ALTER TABLE defaults, then the writes above.
        stock.execute_batch(SETUP).expect("stock setup");
        stock.execute_batch(WRITES).expect("stock writes");
        if let Err(error) = frank.execute_batch(SETUP).await {
            failures.push(format!("frank setup: {error}"));
        }
        if let Err(error) = frank.execute_batch(WRITES).await {
            failures.push(format!("frank writes: {error}"));
        }
        // Parameter inserts, one-shot and prepared (the prepared direct
        // INSERT lane), binding a REAL, an INTEGER and TEXT to REAL columns.
        let params: [[SqliteValue; 4]; 4] = [
            [
                SqliteValue::Integer(500),
                SqliteValue::Float(8.0),
                SqliteValue::Integer(9),
                SqliteValue::Text("10.0".into()),
            ],
            [
                SqliteValue::Integer(501),
                SqliteValue::Float(0.0),
                SqliteValue::Float(2.5),
                SqliteValue::Text("x".into()),
            ],
            [
                SqliteValue::Integer(502),
                SqliteValue::Float(140_737_488_355_327.0),
                SqliteValue::Float(1.0),
                SqliteValue::Null,
            ],
            [
                SqliteValue::Integer(503),
                SqliteValue::Float(140_737_488_355_328.0),
                SqliteValue::Integer(0),
                SqliteValue::Float(3.0),
            ],
        ];
        let insert = "INSERT INTO r(id, c, f, d, t) VALUES (?1, ?2, ?3, ?4, 'p')";
        for row in &params[..2] {
            if let Err(error) = frank.execute_with_params(insert, row).await {
                failures.push(format!("frank parameter insert {row:?}: {error}"));
            }
            stock
                .execute(insert, rusqlite::params_from_iter(row.iter().map(to_rusqlite)))
                .expect("stock parameter insert");
        }
        let prepared = frank.prepare(insert).await.expect("frank prepare");
        let mut stock_prepared = stock.prepare(insert).expect("stock prepare");
        for row in &params[2..] {
            if let Err(error) = prepared.execute_with_params(row).await {
                failures.push(format!("frank prepared insert {row:?}: {error}"));
            }
            stock_prepared
                .execute(rusqlite::params_from_iter(row.iter().map(to_rusqlite)))
                .expect("stock prepared insert");
        }
        drop(stock_prepared);
        drop(prepared);
        // bd-wbefq: the prepared lanes that build a record without MakeRecord:
        // the direct INSERT lane (an index-free table), the direct UPDATE lane
        // (two REAL columns: the whole row is re-serialized) and its in-place
        // eight-byte patch (one REAL column), each with integral and
        // non-integral reals, integers and -0.0; then enough executions of one
        // INSERT for the compiled insert template.
        let direct_insert = "INSERT INTO pi(id, c, d, t) VALUES (?1, ?2, ?3, ?4)";
        let prepared = frank.prepare(direct_insert).await.expect("frank prepare");
        let mut stock_prepared = stock.prepare(direct_insert).expect("stock prepare");
        for row in [
            [
                SqliteValue::Integer(1),
                SqliteValue::Float(8.0),
                SqliteValue::Integer(9),
                SqliteValue::Text("10.0".into()),
            ],
            [
                SqliteValue::Integer(2),
                SqliteValue::Float(-0.0),
                SqliteValue::Float(2.5),
                SqliteValue::Null,
            ],
            [
                SqliteValue::Integer(3),
                SqliteValue::Integer(140_737_488_355_328),
                SqliteValue::Float(140_737_488_355_327.0),
                SqliteValue::Text("x".into()),
            ],
            [
                SqliteValue::Integer(4),
                SqliteValue::Text("12.0".into()),
                SqliteValue::Float(-140_737_488_355_329.0),
                SqliteValue::Text("y".into()),
            ],
        ] {
            if let Err(error) = prepared.execute_with_params(&row).await {
                failures.push(format!("frank `{direct_insert}` {row:?}: {error}"));
            }
            stock_prepared
                .execute(rusqlite::params_from_iter(row.iter().map(to_rusqlite)))
                .expect("stock prepared insert");
        }
        drop(stock_prepared);
        drop(prepared);
        // REPLACE takes the direct lane's row-value serializer.
        let direct_replace = "INSERT OR REPLACE INTO pi(id, c, d, t) VALUES (?1, ?2, ?3, ?4)";
        let prepared = frank.prepare(direct_replace).await.expect("frank prepare");
        let mut stock_prepared = stock.prepare(direct_replace).expect("stock prepare");
        for row in [
            [
                SqliteValue::Integer(4),
                SqliteValue::Float(12.0),
                SqliteValue::Float(-2.0),
                SqliteValue::Text("r".into()),
            ],
            [
                SqliteValue::Integer(5),
                SqliteValue::Float(0.0),
                SqliteValue::Float(5.5),
                SqliteValue::Null,
            ],
        ] {
            if let Err(error) = prepared.execute_with_params(&row).await {
                failures.push(format!("frank `{direct_replace}` {row:?}: {error}"));
            }
            stock_prepared
                .execute(rusqlite::params_from_iter(row.iter().map(to_rusqlite)))
                .expect("stock prepared replace");
        }
        drop(stock_prepared);
        drop(prepared);
        for sql in [
            "UPDATE pi SET c = ?1 WHERE id = ?2",
            "UPDATE pu SET c = ?1 WHERE id = ?2",
        ] {
            let prepared = frank.prepare(sql).await.expect("frank prepare");
            let mut stock_prepared = stock.prepare(sql).expect("stock prepare");
            for row in [
                [SqliteValue::Float(4.0), SqliteValue::Integer(1)],
                [SqliteValue::Float(2.75), SqliteValue::Integer(2)],
                [SqliteValue::Integer(5), SqliteValue::Integer(3)],
                [SqliteValue::Float(-0.0), SqliteValue::Integer(4)],
            ] {
                if let Err(error) = prepared.execute_with_params(&row).await {
                    failures.push(format!("frank `{sql}` {row:?}: {error}"));
                }
                stock_prepared
                    .execute(rusqlite::params_from_iter(row.iter().map(to_rusqlite)))
                    .expect("stock prepared update");
            }
        }
        let template = "INSERT INTO pj(c, t) VALUES (?1, ?2)";
        let prepared = frank.prepare(template).await.expect("frank prepare");
        let mut stock_prepared = stock.prepare(template).expect("stock prepare");
        for i in 0..64_i32 {
            let row = [
                if i % 2 == 0 {
                    SqliteValue::Float(f64::from(i))
                } else {
                    SqliteValue::Float(f64::from(i) + 0.5)
                },
                SqliteValue::Text("t".into()),
            ];
            if let Err(error) = prepared.execute_with_params(&row).await {
                failures.push(format!("frank `{template}` {row:?}: {error}"));
            }
            stock_prepared
                .execute(rusqlite::params_from_iter(row.iter().map(to_rusqlite)))
                .expect("stock prepared insert");
        }
        drop(stock_prepared);
        drop(prepared);
        // RETURNING sees the REAL value, not the stored integer.
        let returning =
            "INSERT INTO r(id, c, t) VALUES (600, 60.0, 'ret') RETURNING c, typeof(c), c / 7";
        compare("returning", &frank, &stock, returning, &[], &mut failures).await;
        // A table large enough for the scan and aggregate kernels.
        let big = "CREATE TABLE big(id INTEGER PRIMARY KEY, c REAL, b);
                   WITH RECURSIVE n(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM n WHERE x < 20000)
                   INSERT INTO big SELECT x, x * 0.5, x * 0.5 FROM n;";
        stock.execute_batch(big).expect("stock big");
        if let Err(error) = frank.execute_batch(big).await {
            failures.push(format!("frank big: {error}"));
        }
        // The writing connection reads its own rows as stock reads its own.
        for query in QUERIES.iter().chain(&WRITTEN_QUERIES) {
            compare("own writes", &frank, &stock, query, &[], &mut failures).await;
        }
        frank.close().await.expect("frank close");
        drop(stock);

        // (a) Every table's and index's records are byte-for-byte stock's.
        let frank_tables = btree_records_by_name(&frank_path);
        let stock_tables = btree_records_by_name(&stock_path);
        assert_eq!(
            frank_tables
                .iter()
                .map(|(name, _)| name.as_str())
                .collect::<Vec<_>>(),
            stock_tables
                .iter()
                .map(|(name, _)| name.as_str())
                .collect::<Vec<_>>()
        );
        for ((name, frank_records), (_, stock_records)) in frank_tables.iter().zip(&stock_tables) {
            if frank_records.len() != stock_records.len() {
                failures.push(format!(
                    "table {name}: {} rows written by frank, {} by stock",
                    frank_records.len(),
                    stock_records.len()
                ));
            }
            for (f, s) in frank_records.iter().zip(stock_records) {
                if f != s {
                    failures.push(format!(
                        "table {name} rowid {}: frank serial types {:?} {:02x?}, \
                         stock (rowid {}) {:?} {:02x?}",
                        f.0,
                        serial_types(&f.1),
                        f.1,
                        s.0,
                        serial_types(&s.1),
                        s.1
                    ));
                }
            }
        }

        // (b) Each engine reads the other's file with the same answers.
        let stock_reads_frank =
            rusqlite::Connection::open(&frank_path).expect("stock opens frank's file");
        let stock_reads_stock =
            rusqlite::Connection::open(&stock_path).expect("stock reopens its file");
        let frank_reads_stock = Connection::open(stock_path.to_str().expect("utf-8 path"))
            .await
            .expect("frank opens stock's file");
        for query in QUERIES.iter().chain(&WRITTEN_QUERIES) {
            compare(
                "frank reads stock's file",
                &frank_reads_stock,
                &stock_reads_stock,
                query,
                &[],
                &mut failures,
            )
            .await;
            let (on_frank_file, on_stock_file) = (
                stock_rows(&stock_reads_frank, query, &[]),
                stock_rows(&stock_reads_stock, query, &[]),
            );
            if on_frank_file != on_stock_file {
                failures.push(format!(
                    "stock reads frank's file: `{query}`:\n  frank's file {on_frank_file:?}\n  \
                     stock's file {on_stock_file:?}"
                ));
            }
        }
        // (c) Both engines find both files sound. A row may store an integral
        // real as an integer while its index key holds the real (an UPDATE of
        // another column re-stores the row only), which SQLite's check accepts
        // by comparing values.
        let frank_reads_frank = Connection::open(frank_path.to_str().expect("utf-8 path"))
            .await
            .expect("frank reopens its file");
        for (label, frank_side, stock_side) in [
            ("integrity_check of stock's file", &frank_reads_stock, &stock_reads_stock),
            ("integrity_check of frank's file", &frank_reads_frank, &stock_reads_frank),
        ] {
            compare(
                label,
                frank_side,
                stock_side,
                "PRAGMA integrity_check",
                &[],
                &mut failures,
            )
            .await;
        }
        frank_reads_stock.close().await.expect("close");
        frank_reads_frank.close().await.expect("close");
        let check: String = stock_reads_frank
            .query_row("PRAGMA integrity_check", [], |row| row.get(0))
            .expect("integrity_check");
        if check != "ok" {
            failures.push(format!("stock integrity_check of the FrankenSQLite file: {check}"));
        }
        assert!(
            failures.is_empty(),
            "{} differences from SQLite:\n{}",
            failures.len(),
            failures.join("\n")
        );
    });
}

/// TEMP tables through every table-row writer: a plain and a STRICT REAL
/// column, a CTAS copy, INSERT ... VALUES, INSERT ... SELECT, UPDATE and an
/// UPSERT's DO UPDATE. Stock stores an integral real as an integer and reads
/// it back as a real; FrankenSQLite's TEMP rows must read back the same
/// values and storage classes (bd-wbefq).
const TEMP_WRITES: &str = "
    CREATE TABLE src(id INTEGER PRIMARY KEY, r REAL);
    INSERT INTO src VALUES (1, 1.5), (2, 2.0), (3, -4.0);
    CREATE TEMP TABLE tp(id INTEGER PRIMARY KEY, r REAL, n);
    CREATE TEMP TABLE ts(id INTEGER PRIMARY KEY, r REAL, t TEXT) STRICT;
    CREATE TEMP TABLE tu(k INTEGER PRIMARY KEY, r REAL);
    CREATE TEMP TABLE copy AS SELECT * FROM src;
    INSERT INTO tp VALUES (1, 3.0, 1), (2, 7, 2), (3, '8.0', 3), (4, 2.5, 4);
    INSERT INTO ts VALUES (1, 3.0, 'a'), (2, 7, 'b'), (3, 2.5, 'c');
    INSERT INTO tp(r, n) SELECT r, id + 10 FROM src;
    INSERT INTO copy VALUES (4, '6.0'), (5, 9);
    UPDATE tp SET r = r * 2 WHERE n < 3;
    UPDATE ts SET r = 11 WHERE id = 3;
    INSERT INTO tu VALUES (1, 1.5);
    INSERT INTO tu VALUES (1, 4.0) ON CONFLICT(k) DO UPDATE SET r = excluded.r;
    INSERT INTO tu VALUES (2, 6) ON CONFLICT(k) DO UPDATE SET r = excluded.r;
";

const TEMP_QUERIES: [&str; 6] = [
    "SELECT id, r, typeof(r), n FROM temp.tp ORDER BY id",
    "SELECT id, r, typeof(r), t FROM temp.ts ORDER BY id",
    "SELECT id, r, typeof(r) FROM temp.copy ORDER BY id",
    "SELECT k, r, typeof(r) FROM temp.tu ORDER BY k",
    "SELECT typeof(sum(r)), sum(r), max(r), typeof(max(r)) FROM temp.tp",
    "SELECT r, typeof(r), count(*) FROM temp.tp GROUP BY r ORDER BY r",
];

#[test]
fn temp_table_reals_read_back_as_stock_reads_them() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("temp dir");
        let frank_path = dir.path().join("frank.db");
        let stock_path = dir.path().join("stock.db");
        let frank = Connection::open(frank_path.to_str().expect("utf-8 path"))
            .await
            .expect("frank open");
        let stock = rusqlite::Connection::open(&stock_path).expect("stock open");
        frank
            .execute_batch(TEMP_WRITES)
            .await
            .expect("frank TEMP writes");
        stock.execute_batch(TEMP_WRITES).expect("stock TEMP writes");
        let mut failures = Vec::new();
        for query in TEMP_QUERIES {
            compare("temp", &frank, &stock, query, &[], &mut failures).await;
        }
        assert!(
            failures.is_empty(),
            "{} differences from SQLite:\n{}",
            failures.len(),
            failures.join("\n")
        );
    });
}
