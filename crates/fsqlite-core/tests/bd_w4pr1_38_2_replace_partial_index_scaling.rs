//! bd-w4pr1.38.2: a REPLACE whose victim has an entry in a partial index costs
//! the same at 8 000 rows as at 1 000: the entry is sought by its key.
//!
//! Counted with the hot-path profile's b-tree copy counters (payloads copied
//! out of a cursor: `local_payload_copy_calls` and
//! `owned_payload_materialization_calls`), which are process-wide, so this
//! keeper is the only test of its binary. Before the change the cleanup read
//! the partial index entry by entry until it met the victim's rowid, one
//! payload copy per entry read, so the count per REPLACE grew with the table.
//! Detector control: an expression index is still cleaned up that way (the
//! bead's second step), so its count must be seen to grow; "flat" cannot pass
//! for a counter that sees nothing. A plain index, sought already, is printed
//! beside them. Each count and time is printed before the assertions, so a run
//! on the old code records the same numbers.

use std::time::{Duration, Instant};

use fsqlite_core::connection::{
    Connection, hot_path_profile_snapshot, reset_hot_path_profile, set_hot_path_profile_enabled,
};

const SMALL_ROWS: i64 = 1_000;
const LARGE_ROWS: i64 = 8_000;
const REPLACES: i64 = 40;
const REPLACES_U64: u64 = 40;

async fn build(path: &str, rows: i64, index: &str) -> Connection {
    let conn = Connection::open(path).await.expect("open");
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, name TEXT UNIQUE, n INT)")
        .await
        .expect("create table");
    conn.execute(index).await.expect("create index");
    conn.execute("BEGIN").await.expect("begin");
    for id in 1..=rows {
        conn.execute(&format!("INSERT INTO t VALUES ({id}, 'k{id:06}', 9)"))
            .await
            .expect("insert");
    }
    conn.execute("COMMIT").await.expect("commit");
    conn
}

/// Payload copies per REPLACE over `REPLACES` statements whose victims sit in
/// the middle of the table (each inside the partial index's WHERE), and the
/// time they took.
async fn measure(conn: &Connection, rows: i64, label: &str) -> (u64, Duration) {
    // Warm: the first statement pays the schema load.
    conn.execute(&format!("REPLACE INTO t VALUES (1, 'w{label}', 9)"))
        .await
        .expect("warm");
    set_hot_path_profile_enabled(true);
    reset_hot_path_profile();
    let start = Instant::now();
    for r in 0..REPLACES {
        let id = rows / 2 + r;
        conn.execute(&format!("REPLACE INTO t VALUES ({id}, 'r{label}{r}', 9)"))
            .await
            .expect("replace");
    }
    let elapsed = start.elapsed();
    let kernels = hot_path_profile_snapshot().btree_copy_kernels;
    set_hot_path_profile_enabled(false);
    let copies = kernels.local_payload_copy_calls + kernels.owned_payload_materialization_calls;
    (copies / REPLACES_U64, elapsed)
}

#[test]
fn a_replace_cleans_a_partial_index_without_reading_it() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("tempdir");
        let mut counts = Vec::new();
        for (label, index) in [
            ("partial", "CREATE INDEX tp ON t(name) WHERE n > 5"),
            ("expression", "CREATE INDEX te ON t(lower(name))"),
            ("plain", "CREATE INDEX tn ON t(name)"),
        ] {
            let mut per_size = Vec::new();
            for rows in [SMALL_ROWS, LARGE_ROWS] {
                let path = dir.path().join(format!("{label}_{rows}.db"));
                let conn = build(&path.to_string_lossy(), rows, index).await;
                let (copies, elapsed) = measure(&conn, rows, label).await;
                eprintln!(
                    "bd-w4pr1.38.2 {label} index, {rows} rows: {copies} payload copies per \
                     REPLACE; {REPLACES} REPLACEs in {elapsed:?}"
                );
                per_size.push(copies);
                conn.close().await.expect("close");
            }
            counts.push((label, per_size[0], per_size[1]));
        }
        let (_, expression_small, expression_large) = counts[1];
        assert!(
            expression_large >= 4 * expression_small.max(1),
            "detector control: an expression index is still read entry by entry, so its count \
             must grow with the table: {expression_small} payload copies per REPLACE at \
             {SMALL_ROWS} rows, {expression_large} at {LARGE_ROWS}"
        );
        let (_, partial_small, partial_large) = counts[0];
        assert!(
            partial_large < 2 * partial_small.max(1) + 8,
            "a REPLACE must seek its victim's partial-index entry: {partial_small} payload copies \
             per REPLACE at {SMALL_ROWS} rows, {partial_large} at {LARGE_ROWS}"
        );
    });
}
