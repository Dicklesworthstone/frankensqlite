//! bd-minmax-index-seek: `SELECT MIN(col)`/`MAX(col)` on a secondary-indexed column now resolves to
//! a single index seek (was an O(n) scan). HARD GATE: the result must be byte-identical to C SQLite
//! (rusqlite) across the correctness surface a value extremum touches — leading NULLs (MIN must skip
//! them), all-NULL and empty tables, INT/REAL/TEXT/BLOB columns, NOCASE collation, DESC index
//! (uses direction-aware index-end seeks), the COALESCE wrapper, and mixed sign/dup values. Plus an
//! opcode gate: the fast path opens the index and emits the direction-appropriate seek/NULL-skip
//! opcodes with NO Rowid-scan of the table.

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

async fn frank_rows(conn: &Connection, sql: &str) -> Vec<Vec<String>> {
    conn.query(sql)
        .await
        .unwrap_or_else(|e| panic!("frank `{sql}`: {e}"))
        .iter()
        .map(|row| row.values().iter().map(render).collect())
        .collect()
}

fn sqlite_rows(conn: &rusqlite::Connection, sql: &str) -> Vec<Vec<String>> {
    let mut stmt = conn.prepare(sql).unwrap();
    let n = stmt.column_count();
    stmt.query_map([], |row| {
        let mut out = Vec::with_capacity(n);
        for i in 0..n {
            out.push(match row.get_unwrap::<_, rusqlite::types::Value>(i) {
                rusqlite::types::Value::Null => "NULL".to_owned(),
                rusqlite::types::Value::Integer(x) => x.to_string(),
                rusqlite::types::Value::Real(f) => format!("{f:?}"),
                rusqlite::types::Value::Text(s) => format!("'{s}'"),
                rusqlite::types::Value::Blob(b) => format!(
                    "X'{}'",
                    b.iter().map(|x| format!("{x:02X}")).collect::<String>()
                ),
            });
        }
        Ok(out)
    })
    .unwrap()
    .map(Result::unwrap)
    .collect()
}

/// True when the EXPLAIN of `sql` opens an index cursor and contains no `Rowid` (full table walk of
/// the aggregate column) — i.e. the MIN/MAX-via-index fast path fired.
async fn uses_index_seek(conn: &Connection, sql: &str) -> bool {
    let rows = conn.query(&format!("EXPLAIN {sql}")).await.unwrap();
    let mut opened_index = false;
    let mut has_rowid_walk = false;
    for row in &rows {
        let vals = row.values();
        if let Some(SqliteValue::Text(op)) = vals.get(1) {
            let op = op.to_string();
            // OpenRead on an index is marked by a P4 index name (col 6 in EXPLAIN is p4/comment).
            if op == "OpenRead" {
                // p3 (col 4) is 0 for the index-only open; distinguish via the P4 comment.
                if let Some(SqliteValue::Text(p4)) = vals.get(5)
                    && p4.to_string().to_lowercase().contains("idx")
                {
                    opened_index = true;
                }
            }
            if op == "Rowid" {
                has_rowid_walk = true;
            }
        }
    }
    opened_index && !has_rowid_walk
}

async fn has_op(conn: &Connection, sql: &str, want: &str) -> bool {
    conn.query(&format!("EXPLAIN {sql}"))
        .await
        .unwrap()
        .iter()
        .any(
            |row| matches!(row.values().get(1), Some(SqliteValue::Text(op)) if op.to_string() == want),
        )
}

/// EXPLAIN opcode names of `sql` on frank.
async fn frank_ops(conn: &Connection, sql: &str) -> Vec<String> {
    conn.query(&format!("EXPLAIN {sql}"))
        .await
        .unwrap()
        .iter()
        .filter_map(|row| match row.values().get(1) {
            Some(SqliteValue::Text(op)) => Some(op.to_string()),
            _ => None,
        })
        .collect()
}

/// EXPLAIN opcode names of `sql` on stock SQLite, live.
fn stock_ops(conn: &rusqlite::Connection, sql: &str) -> Vec<String> {
    let mut stmt = conn.prepare(&format!("EXPLAIN {sql}")).unwrap();
    stmt.query_map([], |row| row.get::<_, String>(1))
        .unwrap()
        .map(Result::unwrap)
        .collect()
}

/// An ordered walk of a whole index: a Rewind/Next loop with no seek to either end.
fn walks_whole_index(ops: &[String]) -> bool {
    ops.iter().any(|op| op == "Rewind")
        && ops.iter().any(|op| op == "Next")
        && !ops.iter().any(|op| {
            matches!(
                op.as_str(),
                "Last" | "SeekGT" | "SeekGE" | "SeekLT" | "SeekLE"
            )
        })
}

/// Byte-exact comparison of one MIN/MAX query across frank and C SQLite.
async fn cmp(f: &Connection, r: &rusqlite::Connection, sql: &str) {
    assert_eq!(
        frank_rows(f, sql).await,
        sqlite_rows(r, sql),
        "MIN/MAX diverged: `{sql}`"
    );
}

#[test]
fn minmax_index_seek_matches_sqlite() {
    asupersync::test_utils::run_test(|| async {
        let f = Connection::open(":memory:").await.expect("frank");
        let r = rusqlite::Connection::open_in_memory().expect("sqlite");
        let schema = [
            // v INT indexed ASC, w TEXT indexed ASC, x REAL indexed ASC, c TEXT indexed NOCASE,
            // d INT indexed DESC (direction-aware end seek), u INT NOT indexed (control).
            "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER, w TEXT, x REAL, c TEXT COLLATE NOCASE, d INTEGER, u INTEGER);",
            "CREATE INDEX idx_v ON t(v);",
            "CREATE INDEX idx_w ON t(w);",
            "CREATE INDEX idx_x ON t(x);",
            "CREATE INDEX idx_c ON t(c);",
            "CREATE INDEX idx_d ON t(d DESC);",
        ];
        for s in schema {
            f.execute(s).await.unwrap();
            r.execute_batch(s).unwrap();
        }
        // Rows with leading NULLs (v NULL for the first several ids) so MIN must skip the NULL region;
        // pseudo-shuffled values; mixed sign; text case variety for NOCASE.
        for i in 1..=400_i64 {
            let has_null = i <= 5; // ids 1..=5 have NULL v / w / x / c
            let v = if has_null {
                "NULL".to_owned()
            } else {
                format!("{}", ((i.wrapping_mul(7)) % 211) - 100)
            };
            let w = if has_null {
                "NULL".to_owned()
            } else {
                format!("'w{:04}'", (i.wrapping_mul(13)) % 500)
            };
            let x = if has_null {
                "NULL".to_owned()
            } else {
                format!("{}.{}", (i.wrapping_mul(3)) % 90, i % 10)
            };
            let c = if has_null {
                "NULL".to_owned()
            } else if i % 2 == 0 {
                format!("'ITEM{:03}'", (i.wrapping_mul(11)) % 300)
            } else {
                format!("'item{:03}'", (i.wrapping_mul(11)) % 300)
            };
            let d = ((i.wrapping_mul(17)) % 333) - 150;
            let u = (i.wrapping_mul(5)) % 400;
            let stmt = format!("INSERT INTO t VALUES ({i}, {v}, {w}, {x}, {c}, {d}, {u});");
            f.execute(&stmt).await.unwrap();
            r.execute_batch(&stmt).unwrap();
        }

        let queries = [
            // INT indexed: MIN skips leading NULLs; MAX is the last entry.
            "SELECT MIN(v) FROM t",
            "SELECT MAX(v) FROM t",
            // TEXT indexed.
            "SELECT MIN(w) FROM t",
            "SELECT MAX(w) FROM t",
            // REAL indexed.
            "SELECT MIN(x) FROM t",
            "SELECT MAX(x) FROM t",
            // NOCASE-collated TEXT: the fast path must use the NOCASE index (matching collation).
            "SELECT MIN(c) FROM t",
            "SELECT MAX(c) FROM t",
            // DESC index: seeks the opposite index ends from ASC, and must still match.
            "SELECT MIN(d) FROM t",
            "SELECT MAX(d) FROM t",
            // NOT indexed control.
            "SELECT MIN(u) FROM t",
            "SELECT MAX(u) FROM t",
            // COALESCE wrapper around the extremum (applied after finalize).
            "SELECT COALESCE(MAX(v), -1) FROM t",
            "SELECT COALESCE(MIN(v), -1) FROM t",
            // Explicit COLLATE forcing BINARY on a NOCASE column: must NOT use the NOCASE index.
            "SELECT MIN(c COLLATE BINARY) FROM t",
            "SELECT MAX(c COLLATE BINARY) FROM t",
        ];
        for sql in queries {
            cmp(&f, &r, sql).await;
        }

        // All-NULL column: MIN and MAX are both NULL.
        for s in [
            "CREATE TABLE n (id INTEGER PRIMARY KEY, v INTEGER);",
            "CREATE INDEX idx_nv ON n(v);",
        ] {
            f.execute(s).await.unwrap();
            r.execute_batch(s).unwrap();
        }
        for i in 1..=50 {
            let stmt = format!("INSERT INTO n VALUES ({i}, NULL);");
            f.execute(&stmt).await.unwrap();
            r.execute_batch(&stmt).unwrap();
        }
        cmp(&f, &r, "SELECT MIN(v) FROM n").await;
        cmp(&f, &r, "SELECT MAX(v) FROM n").await;

        // Empty table: MIN/MAX → NULL.
        for s in [
            "CREATE TABLE e (id INTEGER PRIMARY KEY, v INTEGER);",
            "CREATE INDEX idx_ev ON e(v);",
        ] {
            f.execute(s).await.unwrap();
            r.execute_batch(s).unwrap();
        }
        cmp(&f, &r, "SELECT MIN(v) FROM e").await;
        cmp(&f, &r, "SELECT MAX(v) FROM e").await;
        cmp(&f, &r, "SELECT COALESCE(MIN(v), 99) FROM e").await;

        // Opcode gate: ASC and DESC indexed MIN/MAX use index-end seeks; unsafe shapes still decline.
        assert!(
            uses_index_seek(&f, "SELECT MIN(v) FROM t").await,
            "MIN(v) (indexed ASC) must use the index seek"
        );
        assert!(
            uses_index_seek(&f, "SELECT MAX(v) FROM t").await,
            "MAX(v) (indexed ASC) must use the index seek"
        );
        assert!(
            uses_index_seek(&f, "SELECT MIN(c) FROM t").await,
            "MIN(c) (NOCASE index, NOCASE compare) must use the index seek"
        );
        assert!(
            !uses_index_seek(&f, "SELECT MIN(u) FROM t").await,
            "MIN(u) (no index) must full-scan"
        );
        assert!(
            uses_index_seek(&f, "SELECT MIN(d) FROM t").await
                && has_op(&f, "SELECT MIN(d) FROM t", "Last").await
                && has_op(&f, "SELECT MIN(d) FROM t", "Prev").await,
            "MIN(d) (DESC index) must seek Last and walk back through trailing NULLs with Prev"
        );
        assert!(
            uses_index_seek(&f, "SELECT MAX(d) FROM t").await
                && has_op(&f, "SELECT MAX(d) FROM t", "Rewind").await
                && !has_op(&f, "SELECT MAX(d) FROM t", "Next").await,
            "MAX(d) (DESC index) must use a single Rewind end seek without a Next scan"
        );
        // A BINARY MIN cannot use the NOCASE index's order. Stock 3.54.1 reads that narrow covering
        // index from end to end, with no end seek; bd-5kdea modelled stock's choice (bd-2p6wk).
        let binary_min = "SELECT MIN(c COLLATE BINARY) FROM t";
        assert!(
            walks_whole_index(&stock_ops(&r, binary_min)),
            "stock walks the whole NOCASE index for a BINARY MIN"
        );
        assert!(
            walks_whole_index(&frank_ops(&f, binary_min).await),
            "MIN(c COLLATE BINARY) (NOCASE index, BINARY compare) must not seek the mismatched \
             index's end; it walks the whole index, as stock does"
        );
    });
}
