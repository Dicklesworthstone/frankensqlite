//! bd-ci4kt keeper: a read transaction answers its page-cache misses from the
//! WAL snapshot it pinned, also when it reads a page without asking the WAL
//! backend because that snapshot's page index lacks the page.
//!
//! Each engine runs the identical shape on its own file. A writer `W` and a
//! reader `R` share a WAL-mode table of 3,000 rows spread over many leaf
//! pages. `W` rewrites two id ranges (W1). `R` begins and reads half the
//! table, then `W` rewrites two other ranges (W2, overlapping W1 on one
//! side), appends 100 rows and runs a PASSIVE checkpoint while `R`'s snapshot
//! is open. `R` then reads the other half for the first time: pages W1 wrote
//! must come from the WAL, pages only W2 wrote must keep their pre-W2 image,
//! and the appended rows must stay invisible. A second transaction of `R`
//! must see W2, while `W` updates rows under it (W3). Every answer is
//! compared with rusqlite's (stock SQLite), in two variants: the base rows
//! checkpointed into the database file (the WAL holds only W1/W2 frames) and
//! left in the WAL.
//!
//! Fails an implementation that reads every miss from the database file
//! (W1's pages would come back with their base image), one that keeps a page
//! index from an earlier transaction (R's second transaction would miss W2),
//! and one that lets a peer's checkpoint or commit leak into an open
//! snapshot.

use fsqlite_core::connection::Connection;
use fsqlite_types::value::SqliteValue;

const ROWS: i64 = 3_000;
const APPENDED: i64 = 100;
const PAD: &str = "abcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyzabcdefgh";

const W1: &str = "UPDATE t SET v = 'w1-' || id || '-' || substr(v, 1, 60) \
                  WHERE id BETWEEN 400 AND 600 OR id BETWEEN 2200 AND 2300";
const W2: &str = "UPDATE t SET v = 'w2-' || id || '-' || substr(v, 1, 60) \
                  WHERE id BETWEEN 500 AND 700 OR id BETWEEN 2600 AND 2700";
const W3: &str = "UPDATE t SET v = v || '+w3' WHERE id % 97 = 0";

fn digest(lo: i64, hi: i64) -> String {
    format!(
        "SELECT count(*), sum(id), sum(length(v)), \
         sum(CASE WHEN v LIKE 'w1-%' THEN 1 ELSE 0 END), \
         sum(CASE WHEN v LIKE 'w2-%' THEN 1 ELSE 0 END), \
         sum(CASE WHEN v LIKE '%+w3' THEN 1 ELSE 0 END) \
         FROM t WHERE id BETWEEN {lo} AND {hi}"
    )
}

fn point(id: i64) -> String {
    format!(
        "SELECT CASE WHEN v LIKE 'w2-%' THEN 2 WHEN v LIKE 'w1-%' THEN 1 ELSE 0 END, length(v) \
         FROM t WHERE id = {id}"
    )
}

fn insert(id: i64) -> String {
    format!("INSERT INTO t VALUES({id}, 'base-{id}-{PAD}')")
}

fn tag(value: &SqliteValue) -> String {
    match value {
        SqliteValue::Integer(n) => n.to_string(),
        SqliteValue::Text(text) => text.to_string(),
        SqliteValue::Null => "NULL".to_owned(),
        other => format!("{other:?}"),
    }
}

async fn ours_rows(conn: &Connection, sql: &str) -> String {
    let rows = conn.query(sql).await.unwrap_or_else(|e| panic!("fsqlite {sql}: {e}"));
    if rows.is_empty() {
        return "none".to_owned();
    }
    rows.iter()
        .map(|row| row.values().iter().map(tag).collect::<Vec<_>>().join("|"))
        .collect::<Vec<_>>()
        .join(";")
}

async fn ours_exec(conn: &Connection, sql: &str) {
    conn.execute(sql)
        .await
        .unwrap_or_else(|e| panic!("fsqlite {sql}: {e}"));
}

async fn ours(path: &str, checkpoint_base: bool) -> Vec<String> {
    let w = Connection::open(path).await.expect("open W");
    ours_exec(&w, "PRAGMA journal_mode=WAL").await;
    ours_exec(&w, "PRAGMA parallel_workers=1").await;
    ours_exec(&w, "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)").await;
    ours_exec(&w, "BEGIN").await;
    for id in 1..=ROWS {
        ours_exec(&w, &insert(id)).await;
    }
    ours_exec(&w, "COMMIT").await;
    if checkpoint_base {
        ours_rows(&w, "PRAGMA wal_checkpoint(TRUNCATE)").await;
    }
    ours_exec(&w, W1).await;

    let r = Connection::open(path).await.expect("open R");
    ours_exec(&r, "PRAGMA parallel_workers=1").await;
    let mut out = Vec::new();
    ours_exec(&r, "BEGIN").await;
    out.push(format!("R1 A {}", ours_rows(&r, &digest(1, 1500)).await));

    ours_exec(&w, "BEGIN").await;
    ours_exec(&w, W2).await;
    for id in ROWS + 1..=ROWS + APPENDED {
        ours_exec(&w, &insert(id)).await;
    }
    ours_exec(&w, "COMMIT").await;
    let checkpoint = match w.query("PRAGMA wal_checkpoint(PASSIVE)").await {
        Ok(_) => "row".to_owned(),
        Err(error) => format!("error {error}"),
    };
    out.push(format!("ckpt {checkpoint}"));

    for id in [2250, 2650, 3050] {
        out.push(format!("R1 p{id} {}", ours_rows(&r, &point(id)).await));
    }
    out.push(format!(
        "R1 B {}",
        ours_rows(&r, &digest(1501, ROWS + APPENDED)).await
    ));
    ours_exec(&r, "COMMIT").await;

    ours_exec(&r, "BEGIN").await;
    out.push(format!(
        "R2 all {}",
        ours_rows(&r, &digest(1, ROWS + APPENDED)).await
    ));
    ours_exec(&w, W3).await;
    for id in [650, 2650, 3050] {
        out.push(format!("R2 p{id} {}", ours_rows(&r, &point(id)).await));
    }
    ours_exec(&r, "COMMIT").await;

    out.push(format!(
        "W all {}",
        ours_rows(&w, &digest(1, ROWS + APPENDED)).await
    ));
    out.push(format!(
        "R all {}",
        ours_rows(&r, &digest(1, ROWS + APPENDED)).await
    ));
    out.push(format!(
        "integrity {}",
        ours_rows(&r, "PRAGMA integrity_check").await
    ));
    r.close().await.expect("close R");
    w.close().await.expect("close W");
    out
}

fn stock_rows(conn: &rusqlite::Connection, sql: &str) -> String {
    let mut statement = conn
        .prepare(sql)
        .unwrap_or_else(|e| panic!("stock {sql}: {e}"));
    let columns = statement.column_count();
    let rows = statement
        .query_map([], |row| {
            (0..columns)
                .map(|i| {
                    Ok(match row.get_ref(i)? {
                        rusqlite::types::ValueRef::Integer(n) => n.to_string(),
                        rusqlite::types::ValueRef::Text(text) => {
                            String::from_utf8_lossy(text).into_owned()
                        }
                        rusqlite::types::ValueRef::Null => "NULL".to_owned(),
                        other => format!("{other:?}"),
                    })
                })
                .collect::<rusqlite::Result<Vec<_>>>()
                .map(|values| values.join("|"))
        })
        .unwrap_or_else(|e| panic!("stock {sql}: {e}"))
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap_or_else(|e| panic!("stock {sql}: {e}"));
    if rows.is_empty() {
        "none".to_owned()
    } else {
        rows.join(";")
    }
}

fn stock_exec(conn: &rusqlite::Connection, sql: &str) {
    conn.execute_batch(sql)
        .unwrap_or_else(|e| panic!("stock {sql}: {e}"));
}

fn stock(path: &str, checkpoint_base: bool) -> Vec<String> {
    let w = rusqlite::Connection::open(path).expect("open W");
    stock_rows(&w, "PRAGMA journal_mode=WAL");
    stock_exec(&w, "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)");
    stock_exec(&w, "BEGIN");
    for id in 1..=ROWS {
        stock_exec(&w, &insert(id));
    }
    stock_exec(&w, "COMMIT");
    if checkpoint_base {
        stock_rows(&w, "PRAGMA wal_checkpoint(TRUNCATE)");
    }
    stock_exec(&w, W1);

    let r = rusqlite::Connection::open(path).expect("open R");
    let mut out = Vec::new();
    stock_exec(&r, "BEGIN");
    out.push(format!("R1 A {}", stock_rows(&r, &digest(1, 1500))));

    stock_exec(&w, "BEGIN");
    stock_exec(&w, W2);
    for id in ROWS + 1..=ROWS + APPENDED {
        stock_exec(&w, &insert(id));
    }
    stock_exec(&w, "COMMIT");
    let checkpoint = match w.query_row("PRAGMA wal_checkpoint(PASSIVE)", [], |_| Ok(())) {
        Ok(()) => "row".to_owned(),
        Err(error) => format!("error {error}"),
    };
    out.push(format!("ckpt {checkpoint}"));

    for id in [2250, 2650, 3050] {
        out.push(format!("R1 p{id} {}", stock_rows(&r, &point(id))));
    }
    out.push(format!(
        "R1 B {}",
        stock_rows(&r, &digest(1501, ROWS + APPENDED))
    ));
    stock_exec(&r, "COMMIT");

    stock_exec(&r, "BEGIN");
    out.push(format!(
        "R2 all {}",
        stock_rows(&r, &digest(1, ROWS + APPENDED))
    ));
    stock_exec(&w, W3);
    for id in [650, 2650, 3050] {
        out.push(format!("R2 p{id} {}", stock_rows(&r, &point(id))));
    }
    stock_exec(&r, "COMMIT");

    out.push(format!(
        "W all {}",
        stock_rows(&w, &digest(1, ROWS + APPENDED))
    ));
    out.push(format!(
        "R all {}",
        stock_rows(&r, &digest(1, ROWS + APPENDED))
    ));
    out.push(format!(
        "integrity {}",
        stock_rows(&r, "PRAGMA integrity_check")
    ));
    out
}

#[test]
fn bd_ci4kt_page_misses_read_the_pinned_snapshot_like_stock() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("tempdir");
        let mut diffs = Vec::new();
        for (variant, checkpoint_base) in [("base_in_file", true), ("base_in_wal", false)] {
            let ours_path = dir.path().join(format!("ours_{variant}.db"));
            let stock_path = dir.path().join(format!("stock_{variant}.db"));
            let ours = ours(ours_path.to_str().expect("utf-8 path"), checkpoint_base).await;
            let stock = stock(stock_path.to_str().expect("utf-8 path"), checkpoint_base);
            // The shape must discriminate: R's first snapshot sees W1 and not
            // W2 (some rows of each kind in each half), its second sees W2.
            for needle in ["R1 A ", "R1 B ", "R2 all "] {
                let line = stock
                    .iter()
                    .find(|line| line.starts_with(needle))
                    .expect("digest line");
                let fields: Vec<&str> = line[needle.len()..].split('|').collect();
                assert!(
                    fields[3] != "0",
                    "{variant}: stock must see W1 rows in {needle}: {line}"
                );
                assert_eq!(
                    fields[4] != "0",
                    needle == "R2 all ",
                    "{variant}: stock sees W2 rows only in R's second snapshot: {line}"
                );
            }
            if ours != stock {
                diffs.push(format!("{variant}\n  frank={ours:?}\n  stock={stock:?}"));
            }
        }
        assert!(
            diffs.is_empty(),
            "pinned-snapshot page misses differ from stock:\n{}",
            diffs.join("\n")
        );
    });
}
