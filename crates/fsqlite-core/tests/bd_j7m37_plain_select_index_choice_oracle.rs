//! bd-j7m37: a plain equality SELECT with several indexes led by the probed
//! column must choose the same index as stock SQLite 3.54.1 (covering over
//! non-covering, LogEst loop cost, newest on tie, fully-pinned UNIQUE shortcut),
//! matching both `EXPLAIN QUERY PLAN` (including `USING COVERING INDEX`),
//! zero table `OpenRead`s when covering, and exact unordered row order.
//!
//! Compares FrankenSQLite live against bundled `rusqlite` (SQLite 3.54.1) on:
//! 1. Targeted schemas covering: covering-beats-first, LogEst width tie
//!    (newest wins over narrower raw width), fully-pinned UNIQUE shortcut,
//!    covering `SELECT *`, expression projections, `REAL` affinity covering
//!    reads, flipped `1 = a` with `LIMIT`, multi-column equality `a = 0 AND b = 1`,
//!    and negative controls (`INDEXED BY`, `NOT INDEXED`, single index).
//!    Tested across `:memory:` and file-backed, ad hoc and prepared, and
//!    `PRAGMA fsqlite.parity_cert_strict` OFF and ON.
//! 2. 1,500 randomized schemas x 6 unordered plain-SELECT shapes (9,000 live
//!    comparisons against bundled SQLite 3.54.1): exact EQP detail string,
//!    exact unordered row order, zero table `OpenRead`s when stock uses a
//!    covering index, plus prepared execution every 5th schema and file-backed
//!    execution every 15th schema.

use fsqlite_core::connection::Connection;
use fsqlite_types::value::SqliteValue;

type Rows = Result<Vec<Vec<String>>, String>;

fn tag_f(v: &SqliteValue) -> String {
    match v {
        SqliteValue::Null => "NULL".to_owned(),
        SqliteValue::Integer(n) => format!("int:{n}"),
        SqliteValue::Float(f) => format!("real:{f}"),
        SqliteValue::Text(s) => format!("text:{s}"),
        SqliteValue::Blob(b) => format!("blob:{b:?}"),
    }
}

fn tag_r(v: &rusqlite::types::Value) -> String {
    match v {
        rusqlite::types::Value::Null => "NULL".to_owned(),
        rusqlite::types::Value::Integer(n) => format!("int:{n}"),
        rusqlite::types::Value::Real(f) => format!("real:{f}"),
        rusqlite::types::Value::Text(s) => format!("text:{s}"),
        rusqlite::types::Value::Blob(b) => format!("blob:{b:?}"),
    }
}

fn stock_err(e: rusqlite::Error) -> String {
    match e {
        rusqlite::Error::SqlInputError { msg, .. }
        | rusqlite::Error::SqliteFailure(_, Some(msg)) => msg,
        other => other.to_string(),
    }
}

fn rq(conn: &rusqlite::Connection, sql: &str) -> Rows {
    let mut st = conn.prepare(sql).map_err(stock_err)?;
    let n = st.column_count();
    st.query_map([], |row| {
        Ok((0..n)
            .map(|i| tag_r(&row.get_unwrap::<_, rusqlite::types::Value>(i)))
            .collect())
    })
    .map_err(stock_err)?
    .collect::<Result<Vec<_>, _>>()
    .map_err(stock_err)
}

async fn fq(conn: &Connection, sql: &str, prepared: bool) -> Rows {
    let rows = if prepared {
        match conn.prepare(sql).await {
            Ok(stmt) => stmt.query().await,
            Err(err) => Err(err),
        }
    } else {
        conn.query(sql).await
    };
    rows.map(|rows| {
        rows.iter()
            .map(|row| row.values().iter().map(tag_f).collect())
            .collect()
    })
    .map_err(|err| err.to_string())
}

fn eqp_detail_r(conn: &rusqlite::Connection, sql: &str) -> Result<Vec<String>, String> {
    let rows = rq(conn, &format!("EXPLAIN QUERY PLAN {sql}"))?;
    Ok(rows
        .into_iter()
        .filter_map(|r| r.into_iter().last())
        .collect())
}

async fn eqp_detail_f(conn: &Connection, sql: &str) -> Result<Vec<String>, String> {
    let rows = fq(conn, &format!("EXPLAIN QUERY PLAN {sql}"), false).await?;
    Ok(rows
        .into_iter()
        .filter_map(|r| r.into_iter().last())
        .collect())
}

async fn table_open_read_count(conn: &Connection, sql: &str, table_name: &str) -> usize {
    let rows = conn
        .query(&format!("EXPLAIN {sql}"))
        .await
        .expect("EXPLAIN should succeed");
    rows.iter()
        .filter(|row| {
            let opcode = row.values().get(1).and_then(SqliteValue::as_text);
            let p4 = row.values().get(5).and_then(SqliteValue::as_text);
            opcode == Some("OpenRead")
                && p4.is_some_and(|p4| p4.eq_ignore_ascii_case(table_name))
        })
        .count()
}

const TARGETED_SETUP: &str = "\
CREATE TABLE t (
    id INTEGER PRIMARY KEY,
    a INTEGER,
    b INTEGER,
    w TEXT,
    x REAL,
    c TEXT COLLATE NOCASE,
    d INTEGER
);
CREATE INDEX idx_ab ON t(a, b);
CREATE INDEX idx_aw ON t(a, w);
CREATE INDEX idx_ax ON t(a, x);
CREATE INDEX idx_ac ON t(a, c);
CREATE INDEX idx_ad ON t(a, d DESC);
INSERT INTO t VALUES
    (1, 0, 5, 'w3', 5,   'k30', 10),
    (2, 0, 1, 'w1', 1.5, 'K30', 40),
    (3, 0, 4, 'w4', 4,   'k00', 20),
    (4, 0, 2, 'w2', 2.5, 'K00', 50),
    (5, 0, 3, 'w5', 3,   'k10', 30),
    (6, 1, 9, 'w9', 9,   'z99', 90),
    (7, 1, 2, 'w0', 0.5, 'a00', 10),
    (8, 1, 5, 'w5', 5.0, 'm55', 50),
    (9, 1, 1, 'w8', 8,   'b11', 20);

CREATE TABLE t2 (
    id INTEGER PRIMARY KEY,
    a INTEGER,
    b INTEGER,
    c TEXT COLLATE NOCASE,
    d VARCHAR(24)
);
CREATE INDEX i2_ac ON t2(a, c);
CREATE INDEX i2_abc ON t2(a, b, c);
INSERT INTO t2 VALUES
    (1, 0, 2, 'k30', 'd1'),
    (2, 0, 1, 'K30', 'd2'),
    (3, 0, 3, 'k00', 'd3'),
    (4, 0, 1, 'K00', 'd4'),
    (5, 1, 9, 'q',   'd5');

CREATE TABLE t3 (
    id INTEGER PRIMARY KEY,
    a INTEGER,
    c TEXT COLLATE NOCASE
);
CREATE UNIQUE INDEX u3 ON t3(a);
CREATE INDEX i3_ac ON t3(a, c);
INSERT INTO t3 VALUES (1, 0, 'k'), (2, 1, 'K');

CREATE TABLE t4 (
    id INTEGER PRIMARY KEY,
    a INTEGER,
    b INTEGER,
    c TEXT
);
CREATE INDEX i4_ab ON t4(a, b);
CREATE INDEX i4_abc ON t4(a, b, c);
INSERT INTO t4 VALUES
    (1, 0, 3, 'z'),
    (2, 0, 1, 'm'),
    (3, 0, 2, 'a'),
    (4, 0, 1, 'b');

CREATE TABLE t5 (
    id INTEGER PRIMARY KEY,
    a INTEGER,
    b INTEGER,
    c TEXT
);
CREATE INDEX i5_ac ON t5(a, c);
CREATE INDEX i5_ab ON t5(a, b);
INSERT INTO t5 VALUES
    (1, 0, 1, 'z'),
    (2, 0, 2, 'a'),
    (3, 0, 1, 'b');
";

const TARGETED_CASES: &[(&str, &str)] = &[
    // Covering beats first index; row order follows the covering index.
    ("t", "SELECT c FROM t WHERE a = 0"),
    ("t", "SELECT id, c FROM t WHERE a = 0"),
    ("t", "SELECT a, c FROM t WHERE a = 0"),
    ("t", "SELECT b FROM t WHERE a = 0"),
    ("t", "SELECT w FROM t WHERE a = 0"),
    ("t", "SELECT x FROM t WHERE a = 0"),
    ("t", "SELECT d FROM t WHERE a = 0"),
    ("t", "SELECT id FROM t WHERE a = 0"),
    ("t", "SELECT a, rowid FROM t WHERE a = 0"),
    ("t", "SELECT a + 1 FROM t WHERE a = 0"),
    // Flipped equality + LIMIT.
    ("t", "SELECT c, a FROM t WHERE 1 = a LIMIT 3"),
    ("t", "SELECT d, a FROM t WHERE 1 = a LIMIT 3"),
    // Non-covering: narrowest on LogEst scale, newest on tie.
    ("t", "SELECT * FROM t WHERE a = 0"),
    ("t", "SELECT b, c FROM t WHERE a = 0"),
    // LogEst width tie: newer (a, b, c) beats older (a, c).
    ("t2", "SELECT c FROM t2 WHERE a = 0"),
    ("t2", "SELECT id, c FROM t2 WHERE a = 0"),
    ("t2", "SELECT id FROM t2 WHERE a = 0"),
    ("t2", "SELECT d FROM t2 WHERE a = 0"),
    // Fully pinned UNIQUE index wins even when another index covers.
    ("t3", "SELECT c FROM t3 WHERE a = 0"),
    ("t3", "SELECT a FROM t3 WHERE a = 0"),
    ("t3", "SELECT * FROM t3 WHERE a = 0"),
    // Covering SELECT * (all non-IPK columns in i4_abc).
    ("t4", "SELECT * FROM t4 WHERE a = 0"),
    ("t4", "SELECT id, a, b, c FROM t4 WHERE a = 0"),
    ("t4", "SELECT b FROM t4 WHERE a = 0"),
    // Multi-column equality picks the 2-column pinned index.
    ("t5", "SELECT c FROM t5 WHERE a = 0 AND b = 1"),
    ("t5", "SELECT id, a, b FROM t5 WHERE a = 0 AND b = 1"),
    // Explicit index hints must remain authoritative (negative controls).
    ("t", "SELECT c FROM t INDEXED BY idx_ab WHERE a = 0"),
    ("t", "SELECT c FROM t NOT INDEXED WHERE a = 0"),
];

#[test]
fn plain_select_index_choice_targeted_cases() {
    asupersync::test_utils::run_test(|| async {
        let mut diffs = Vec::new();
        for strict in [false, true] {
            for file_backed in [false, true] {
                let dir = tempfile::tempdir().unwrap();
                let (f, r) = if file_backed {
                    (
                        Connection::open(
                            dir.path()
                                .join(format!("f_{strict}.db"))
                                .to_str()
                                .unwrap(),
                        )
                        .await
                        .unwrap(),
                        rusqlite::Connection::open(dir.path().join(format!("r_{strict}.db")))
                            .unwrap(),
                    )
                } else {
                    (
                        Connection::open(":memory:").await.unwrap(),
                        rusqlite::Connection::open_in_memory().unwrap(),
                    )
                };
                f.execute_batch(TARGETED_SETUP).await.unwrap();
                r.execute_batch(TARGETED_SETUP).unwrap();
                if strict {
                    f.execute("PRAGMA fsqlite.parity_cert_strict = ON;")
                        .await
                        .unwrap();
                }

                for &(table_name, sql) in TARGETED_CASES {
                    let stock_eqp = eqp_detail_r(&r, sql);
                    let frank_eqp = eqp_detail_f(&f, sql).await;
                    if frank_eqp != stock_eqp {
                        diffs.push(format!(
                            "[EQP] strict={strict} file={file_backed} `{sql}`: \
                             fsqlite={frank_eqp:?}, stock={stock_eqp:?}"
                        ));
                    }

                    if stock_eqp
                        .as_ref()
                        .is_ok_and(|rows| rows.iter().any(|d| d.contains("USING COVERING INDEX")))
                    {
                        let opens = table_open_read_count(&f, sql, table_name).await;
                        if opens != 0 {
                            diffs.push(format!(
                                "[COVERING_OPEN] strict={strict} file={file_backed} `{sql}`: \
                                 table OpenRead count={opens}, expected 0 (stock_eqp={stock_eqp:?})"
                            ));
                        }
                    }

                    let stock_rows = rq(&r, sql);
                    for prepared in [false, true] {
                        let frank_rows = fq(&f, sql, prepared).await;
                        if frank_rows != stock_rows {
                            diffs.push(format!(
                                "[ROWS] strict={strict} file={file_backed} prepared={prepared} \
                                 `{sql}`: fsqlite={frank_rows:?}, stock={stock_rows:?}"
                            ));
                        }
                    }
                }
                f.close().await.unwrap();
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

struct SplitMix64(u64);

impl SplitMix64 {
    fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    fn next_usize(&mut self, bound: usize) -> usize {
        (self.next_u64() as usize) % bound
    }
}

const COL_TYPES: &[&str] = &[
    "INTEGER",
    "INT",
    "BIGINT",
    "REAL",
    "TEXT",
    "TEXT COLLATE NOCASE",
    "BLOB",
    "VARCHAR(8)",
    "VARCHAR(24)",
    "VARCHAR(40)",
    "VARCHAR(100)",
    "CHAR(12)",
    "NUMERIC",
    "",
];

fn val_for_type(ty: &str, seed_val: i64) -> String {
    if ty.starts_with("BLOB") {
        format!("x'{:04x}'", (seed_val.unsigned_abs() % 65535) as u16)
    } else if ty.contains("NOCASE") {
        let ch = if seed_val % 2 == 0 { 'K' } else { 'k' };
        format!("'{ch}{:02}'", seed_val.unsigned_abs() % 17)
    } else if ty.starts_with("TEXT") || ty.starts_with("VARCHAR") || ty.starts_with("CHAR") {
        format!("'s{:02}'", seed_val.unsigned_abs() % 31)
    } else if ty == "REAL" {
        if seed_val % 3 == 0 {
            format!("{}", seed_val % 19)
        } else {
            format!("{}.5", seed_val % 19)
        }
    } else {
        format!("{}", seed_val % 29)
    }
}

fn generate_schema(rng: &mut SplitMix64, schema_id: usize) -> (String, Vec<String>) {
    let has_ipk = rng.next_usize(4) != 0;
    let unique_a = rng.next_usize(7) == 0;
    let num_extra = 3 + rng.next_usize(3); // 3..=5 extra columns: c1..cN
    let mut col_defs = Vec::new();
    let mut col_names = Vec::new();
    let mut col_types = Vec::new();

    if has_ipk {
        col_defs.push("id INTEGER PRIMARY KEY".to_owned());
    } else {
        col_defs.push("id INTEGER".to_owned());
    }
    col_defs.push("a INTEGER".to_owned());

    for j in 1..=num_extra {
        let name = format!("c{j}");
        let ty = COL_TYPES[rng.next_usize(COL_TYPES.len())];
        if ty.is_empty() {
            col_defs.push(name.clone());
        } else {
            col_defs.push(format!("{name} {ty}"));
        }
        col_names.push(name);
        col_types.push(ty);
    }

    let mut ddl = vec![format!("CREATE TABLE t ({});", col_defs.join(", "))];

    let num_a_indexes = 2 + rng.next_usize(5); // 2..=6 indexes led by `a`
    for idx_i in 0..num_a_indexes {
        let trailing_len = rng.next_usize(4.min(num_extra + 1)); // 0..=3 trailing cols
        let mut chosen = Vec::new();
        let mut pool: Vec<usize> = (0..num_extra).collect();
        for _ in 0..trailing_len {
            let pick = rng.next_usize(pool.len());
            chosen.push(pool.swap_remove(pick));
        }
        let mut terms = vec!["a".to_owned()];
        for &cidx in &chosen {
            let desc = rng.next_usize(4) == 0;
            if desc {
                terms.push(format!("{} DESC", col_names[cidx]));
            } else {
                terms.push(col_names[cidx].clone());
            }
        }
        let is_unique = unique_a && trailing_len == 0 && rng.next_usize(2) == 0;
        let unique_kw = if is_unique { "UNIQUE " } else { "" };
        ddl.push(format!(
            "CREATE {unique_kw}INDEX idx_{schema_id}_{idx_i} ON t({});",
            terms.join(", ")
        ));
    }

    // Optional distractor index not led by `a`.
    if rng.next_usize(2) == 0 {
        let dcol = &col_names[rng.next_usize(num_extra)];
        ddl.push(format!("CREATE INDEX idx_{schema_id}_dist ON t({dcol});"));
    }

    // Seed rows with different sort orders across every column so distinct
    // index choices yield distinct unordered row orders.
    let mut inserts = Vec::new();
    let row_count = 10_i64;
    for r in 1..=row_count {
        let a_val = if unique_a {
            r - 1
        } else if r <= 5 {
            0
        } else if r <= 9 {
            1
        } else {
            2
        };
        let mut vals = vec![r.to_string(), a_val.to_string()];
        for (cidx, ty) in col_types.iter().enumerate() {
            // Distinct permutations per column index.
            let raw = ((r * (3 + 2 * cidx as i64)) + (schema_id as i64) + (cidx as i64 * 7)) % 23;
            vals.push(val_for_type(ty, raw));
        }
        inserts.push(format!("({})", vals.join(", ")));
    }
    ddl.push(format!("INSERT INTO t VALUES {};", inserts.join(", ")));

    let c_one = &col_names[rng.next_usize(num_extra)];
    let c_two_a = &col_names[rng.next_usize(num_extra)];
    let c_two_b = &col_names[(rng.next_usize(num_extra - 1) + 1) % num_extra];
    let c_lim = &col_names[rng.next_usize(num_extra)];

    let queries = vec![
        "SELECT id FROM t WHERE a = 0".to_owned(),
        "SELECT a, rowid FROM t WHERE a = 0".to_owned(),
        format!("SELECT {c_one} FROM t WHERE a = 0"),
        format!("SELECT id, {c_two_a}, {c_two_b} FROM t WHERE a = 0"),
        "SELECT * FROM t WHERE a = 0".to_owned(),
        format!("SELECT {c_lim}, a FROM t WHERE 1 = a LIMIT 3"),
    ];
    (ddl.join("\n"), queries)
}

#[test]
fn randomized_1500_schemas_match_stock_eqp_and_row_order() {
    asupersync::test_utils::run_test(|| async {
        const TOTAL_SCHEMAS: usize = 1500;
        let mut rng = SplitMix64(0xBD17_3700_2026_1203);
        let dir = tempfile::tempdir().unwrap();
        let mut eqp_diffs = Vec::new();
        let mut row_diffs = Vec::new();
        let mut open_diffs = Vec::new();
        let mut total_queries = 0usize;

        for schema_id in 0..TOTAL_SCHEMAS {
            let (setup_sql, queries) = generate_schema(&mut rng, schema_id);
            let file_backed = schema_id % 15 == 0;
            let test_prepared = schema_id % 5 == 0;

            let (f, r) = if file_backed {
                (
                    Connection::open(
                        dir.path()
                            .join(format!("f_{schema_id}.db"))
                            .to_str()
                            .unwrap(),
                    )
                    .await
                    .unwrap(),
                    rusqlite::Connection::open(dir.path().join(format!("r_{schema_id}.db")))
                        .unwrap(),
                )
            } else {
                (
                    Connection::open(":memory:").await.unwrap(),
                    rusqlite::Connection::open_in_memory().unwrap(),
                )
            };
            f.execute_batch(&setup_sql).await.unwrap();
            r.execute_batch(&setup_sql).unwrap();

            for sql in &queries {
                total_queries += 1;
                let stock_eqp = eqp_detail_r(&r, sql);
                let frank_eqp = eqp_detail_f(&f, sql).await;
                if frank_eqp != stock_eqp {
                    if eqp_diffs.len() < 25 {
                        eqp_diffs.push(format!(
                            "schema={schema_id} file={file_backed} `{sql}`: \
                             fsqlite={frank_eqp:?}, stock={stock_eqp:?}"
                        ));
                    } else {
                        eqp_diffs.push(String::new());
                    }
                }

                if stock_eqp
                    .as_ref()
                    .is_ok_and(|rows| rows.iter().any(|d| d.contains("USING COVERING INDEX")))
                {
                    let opens = table_open_read_count(&f, sql, "t").await;
                    if opens != 0 {
                        if open_diffs.len() < 15 {
                            open_diffs.push(format!(
                                "schema={schema_id} file={file_backed} `{sql}`: \
                                 table OpenRead={opens}, stock_eqp={stock_eqp:?}"
                            ));
                        } else {
                            open_diffs.push(String::new());
                        }
                    }
                }

                let stock_rows = rq(&r, sql);
                let frank_rows = fq(&f, sql, false).await;
                if frank_rows != stock_rows {
                    if row_diffs.len() < 25 {
                        row_diffs.push(format!(
                            "schema={schema_id} file={file_backed} prepared=false `{sql}`: \
                             fsqlite={frank_rows:?}, stock={stock_rows:?}"
                        ));
                    } else {
                        row_diffs.push(String::new());
                    }
                }
                if test_prepared {
                    let frank_prep = fq(&f, sql, true).await;
                    if frank_prep != stock_rows {
                        if row_diffs.len() < 25 {
                            row_diffs.push(format!(
                                "schema={schema_id} file={file_backed} prepared=true `{sql}`: \
                                 fsqlite={frank_prep:?}, stock={stock_rows:?}"
                            ));
                        } else {
                            row_diffs.push(String::new());
                        }
                    }
                }
            }
            f.close().await.unwrap();
        }

        assert_eq!(total_queries, TOTAL_SCHEMAS * 6);
        let sample_eqp: Vec<&str> = eqp_diffs
            .iter()
            .filter(|s| !s.is_empty())
            .map(String::as_str)
            .collect();
        let sample_rows: Vec<&str> = row_diffs
            .iter()
            .filter(|s| !s.is_empty())
            .map(String::as_str)
            .collect();
        let sample_opens: Vec<&str> = open_diffs
            .iter()
            .filter(|s| !s.is_empty())
            .map(String::as_str)
            .collect();
        assert!(
            eqp_diffs.is_empty() && row_diffs.is_empty() && open_diffs.is_empty(),
            "bd-j7m37 1500-schema oracle ({total_queries} queries): \
             {} EQP diffs, {} row-order diffs, {} covering-table-open diffs.\n\
             Sample EQP diffs:\n{}\n\
             Sample row diffs:\n{}\n\
             Sample open diffs:\n{}",
            eqp_diffs.len(),
            row_diffs.len(),
            open_diffs.len(),
            sample_eqp.join("\n"),
            sample_rows.join("\n"),
            sample_opens.join("\n"),
        );
    });
}
