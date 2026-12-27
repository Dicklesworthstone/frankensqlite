//! bd-w4pr1.38.22: a LIKE prefix through a NOCASE index costs what it
//! matches, not a pass over the table.
//!
//! Two file databases hold 1 000 and 16 000 rows and the same 8 rows the LIKE
//! matches, in mixed case. The program a statement executes is counted with
//! the hot-path profile (`opcodes_executed_total`), which is process-wide, so
//! this keeper is the only test of its binary. Before the walk the count grew
//! with the table: one `Next`, `Column` and LIKE per row. Each statement's
//! opcodes and time are printed before the assertion, so a run on the old code
//! records the same numbers. The statement the bead measured ends in ORDER BY
//! id; it and an ORDER BY of another column walk the index and sort what the
//! walk finds, where they read the whole table before.

use std::time::{Duration, Instant};

use fsqlite_core::connection::{
    Connection, hot_path_profile_snapshot, reset_hot_path_profile, set_hot_path_profile_enabled,
};

const SMALL_ROWS: i64 = 1_000;
const LARGE_ROWS: i64 = 16_000;
const MATCHES: usize = 8;

async fn build(path: &str, rows: i64) -> Connection {
    let conn = Connection::open(path).await.expect("open");
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, name TEXT, pad TEXT)")
        .await
        .expect("create table");
    conn.execute("CREATE INDEX tn ON t(name COLLATE NOCASE)")
        .await
        .expect("create index");
    let payload = "p".repeat(200);
    conn.execute("BEGIN").await.expect("begin");
    for n in 0..rows {
        conn.execute(&format!(
            "INSERT INTO t(name, pad) VALUES ('k{n}', '{payload}')"
        ))
        .await
        .expect("insert");
    }
    for (i, name) in [
        "needle0", "NEEDLE1", "Needle2", "nEEdle3", "needle4x", "NEEDLE5y", "needLE6", "Needle7",
    ]
    .into_iter()
    .enumerate()
    {
        conn.execute(&format!(
            "INSERT INTO t(name, pad) VALUES ('{name}', 'match{i}')"
        ))
        .await
        .expect("insert match");
    }
    conn.execute("COMMIT").await.expect("commit");
    conn
}

/// The opcodes one run of `sql` executes, and the fastest of five runs.
async fn measure(conn: &Connection, sql: &str) -> (u64, Duration) {
    // Warm: the first statement pays the schema load.
    let rows = conn.query(sql).await.expect("warm query");
    assert_eq!(rows.len(), MATCHES, "{sql} matches the {MATCHES} needles");
    set_hot_path_profile_enabled(true);
    reset_hot_path_profile();
    let rows = conn.query(sql).await.expect("profiled query");
    let opcodes = hot_path_profile_snapshot().vdbe.opcodes_executed_total;
    set_hot_path_profile_enabled(false);
    assert_eq!(rows.len(), MATCHES);
    let mut fastest = Duration::MAX;
    for _ in 0..5 {
        let start = Instant::now();
        let rows = conn.query(sql).await.expect("timed query");
        fastest = fastest.min(start.elapsed());
        assert_eq!(rows.len(), MATCHES);
    }
    (opcodes, fastest)
}

#[test]
fn a_like_prefix_through_a_nocase_index_does_not_scale_with_the_table() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("tempdir");
        let small_path = dir.path().join("like_small.db");
        let large_path = dir.path().join("like_large.db");
        let small = build(&small_path.to_string_lossy(), SMALL_ROWS).await;
        let large = build(&large_path.to_string_lossy(), LARGE_ROWS).await;

        let mut findings = Vec::new();
        for sql in [
            "SELECT id FROM t WHERE name LIKE 'needle%'",
            "SELECT id, pad FROM t WHERE name LIKE 'NEEDLE%'",
            "SELECT id FROM t WHERE name LIKE 'needle%' ORDER BY id",
            "SELECT id, pad FROM t WHERE name LIKE 'NEEDLE%' ORDER BY pad DESC",
        ] {
            let (small_opcodes, small_time) = measure(&small, sql).await;
            let (large_opcodes, large_time) = measure(&large, sql).await;
            eprintln!(
                "bd-w4pr1.38.22 {sql}: {SMALL_ROWS} rows {small_opcodes} opcodes {small_time:?}; \
                 {LARGE_ROWS} rows {large_opcodes} opcodes {large_time:?}"
            );
            // 16x the rows, the same matches: the walk's program is the same
            // size, a scan's is 16x.
            if !(large_opcodes < 2 * small_opcodes.max(1) && large_opcodes < 2_000) {
                findings.push(format!(
                    "{sql}: {SMALL_ROWS} rows executed {small_opcodes} opcodes, \
                     {LARGE_ROWS} rows executed {large_opcodes}"
                ));
            }
        }
        assert!(
            findings.is_empty(),
            "a LIKE prefix through a NOCASE index must not read the table:\n{}",
            findings.join("\n")
        );
    });
}
