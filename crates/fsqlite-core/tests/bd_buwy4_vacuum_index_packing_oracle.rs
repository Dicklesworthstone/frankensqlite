//! bd-buwy4: VACUUM and VACUUM INTO lay out every index b-tree as stock's
//! VACUUM does.
//!
//! Stock opens each destination index as a bulk cursor, so every rightmost
//! insert leaves the left sibling full. fsqlite's image writer inserted the
//! sorted keys one at a time and let the general balance split each overfull
//! leaf, which left index pages (and WITHOUT ROWID tables, which are index
//! b-trees) far emptier than stock's: a 20k-row file came out 11% larger.
//!
//! Stock (bundled 3.54.1) builds each database file; one copy is rebuilt by
//! fsqlite and one by stock. For every index b-tree the keeper walks the
//! output files' pages and compares the tree's shape (page type and cell
//! count, in pre-order) and its records in key order, overflow chains
//! followed. Shapes: variable-length keys, a two-column key with DESC, an
//! expression index, a partial index with rows and one with none, NOCASE,
//! keys long enough to overflow, a WITHOUT ROWID table with PRIMARY KEY(a
//! DESC, b) and a UNIQUE autoindex (whose appended key is ASC), a secondary
//! index of that table, a UNIQUE autoindex holding NULLs, and a one-row
//! index. Red on main for the multi-page trees, whose shapes differ.
//!
//! A UTF-16 database keeps the key-by-key build (the bulk build declines
//! one, as the engine's does): its rebuilt index b-trees must still hold
//! stock's records in stock's order and pass integrity_check.
#![cfg(unix)]

use std::path::Path;

use fsqlite_core::connection::Connection;

/// A SQLite varint at `bytes[0..]`: its value and length.
fn varint(bytes: &[u8]) -> (u64, usize) {
    let mut value = 0u64;
    for (i, byte) in bytes.iter().take(8).enumerate() {
        value = (value << 7) | u64::from(byte & 0x7f);
        if byte & 0x80 == 0 {
            return (value, i + 1);
        }
    }
    ((value << 8) | u64::from(bytes[8]), 9)
}

fn be_u16(bytes: &[u8], at: usize) -> usize {
    usize::from(u16::from_be_bytes([bytes[at], bytes[at + 1]]))
}

fn be_u32(bytes: &[u8], at: usize) -> u32 {
    u32::from_be_bytes([bytes[at], bytes[at + 1], bytes[at + 2], bytes[at + 3]])
}

/// One index b-tree, read from a database file's bytes.
#[derive(Debug, Default, PartialEq, Eq)]
struct IndexTree {
    /// (page type, cell count) of each page, in pre-order.
    shape: Vec<(u8, usize)>,
    /// Every record, in key order.
    records: Vec<Vec<u8>>,
}

struct File {
    bytes: Vec<u8>,
    page_size: usize,
    usable: usize,
}

impl File {
    fn read(db: &Path) -> Self {
        let bytes = std::fs::read(db).unwrap();
        let raw = be_u16(&bytes, 16);
        let page_size = if raw == 1 { 65_536 } else { raw };
        let usable = page_size - usize::from(bytes[20]);
        Self {
            bytes,
            page_size,
            usable,
        }
    }

    /// The largest payload an index cell keeps on its page.
    fn max_local(&self) -> usize {
        (self.usable - 12) * 64 / 255 - 23
    }

    /// The payload of `len` bytes starting at `at`, overflow pages followed.
    fn payload(&self, at: usize, len: usize) -> Vec<u8> {
        let max_local = self.max_local();
        let min_local = (self.usable - 12) * 32 / 255 - 23;
        let local = if len <= max_local {
            len
        } else {
            let spill = min_local + (len - min_local) % (self.usable - 4);
            if spill <= max_local { spill } else { min_local }
        };
        let mut out = self.bytes[at..at + local].to_vec();
        let mut next = if local < len {
            be_u32(&self.bytes, at + local)
        } else {
            0
        };
        while out.len() < len {
            assert_ne!(next, 0, "overflow chain ends early");
            let base = (usize::try_from(next).unwrap() - 1) * self.page_size;
            let take = (len - out.len()).min(self.usable - 4);
            out.extend_from_slice(&self.bytes[base + 4..base + 4 + take]);
            next = be_u32(&self.bytes, base);
        }
        out
    }

    fn walk(&self, page: u32, tree: &mut IndexTree) {
        let base = (usize::try_from(page).unwrap() - 1) * self.page_size;
        let header = base + if page == 1 { 100 } else { 0 };
        let kind = self.bytes[header];
        let cells = be_u16(&self.bytes, header + 3);
        tree.shape.push((kind, cells));
        match kind {
            0x0a => {
                for cell in 0..cells {
                    let at = base + be_u16(&self.bytes, header + 8 + 2 * cell);
                    let (len, n) = varint(&self.bytes[at..]);
                    let record = self.payload(at + n, usize::try_from(len).unwrap());
                    tree.records.push(record);
                }
            }
            0x02 => {
                for cell in 0..cells {
                    let at = base + be_u16(&self.bytes, header + 12 + 2 * cell);
                    self.walk(be_u32(&self.bytes, at), tree);
                    let (len, n) = varint(&self.bytes[at + 4..]);
                    let record = self.payload(at + 4 + n, usize::try_from(len).unwrap());
                    tree.records.push(record);
                }
                self.walk(be_u32(&self.bytes, header + 8), tree);
            }
            other => panic!("page {page}: type {other:#04x} is not an index b-tree page"),
        }
    }
}

/// Every index b-tree of the database at `db` (its indexes, and its WITHOUT
/// ROWID tables), by name, read after stock checkpoints any WAL into the
/// file; plus stock's integrity_check and freelist_count.
fn index_trees(db: &Path) -> (Vec<(String, IndexTree)>, String, i64) {
    let conn = rusqlite::Connection::open(db).unwrap();
    conn.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |_| Ok(()))
        .unwrap();
    let mut statement = conn
        .prepare(
            "SELECT s.name, s.rootpage FROM sqlite_schema AS s
             LEFT JOIN pragma_table_list AS l ON l.schema = 'main' AND l.name = s.name
             WHERE s.rootpage > 0 AND (s.type = 'index' OR l.wr = 1)
             ORDER BY s.name",
        )
        .unwrap();
    let roots = statement
        .query_map([], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, u32>(1)?))
        })
        .and_then(Iterator::collect::<rusqlite::Result<Vec<_>>>)
        .unwrap();
    let integrity: String = conn
        .query_row("PRAGMA integrity_check", [], |row| row.get(0))
        .unwrap();
    let freelist: i64 = conn
        .query_row("PRAGMA freelist_count", [], |row| row.get(0))
        .unwrap();
    drop(statement);
    drop(conn);
    let file = File::read(db);
    let trees = roots
        .into_iter()
        .map(|(name, root)| {
            let mut tree = IndexTree::default();
            file.walk(root, &mut tree);
            (name, tree)
        })
        .collect();
    (trees, integrity, freelist)
}

/// Stock's rows of every table, for the row comparison.
fn stock_rows(db: &Path) -> Vec<String> {
    let conn = rusqlite::Connection::open(db).unwrap();
    let tables = conn
        .prepare("SELECT name FROM sqlite_schema WHERE type = 'table' ORDER BY name")
        .unwrap()
        .query_map([], |row| row.get::<_, String>(0))
        .and_then(Iterator::collect::<rusqlite::Result<Vec<_>>>)
        .unwrap();
    let mut out = Vec::new();
    for table in tables {
        let columns = conn
            .prepare(&format!("SELECT * FROM \"{table}\""))
            .unwrap()
            .column_count();
        let order: Vec<String> = (1..=columns).map(|at| at.to_string()).collect();
        let mut statement = conn
            .prepare(&format!(
                "SELECT * FROM \"{table}\" ORDER BY {}",
                order.join(", ")
            ))
            .unwrap();
        let rows = statement
            .query_map([], |row| {
                Ok((0..columns)
                    .map(|i| format!("{:?}", row.get_unwrap::<_, rusqlite::types::Value>(i)))
                    .collect::<Vec<_>>()
                    .join("|"))
            })
            .and_then(Iterator::collect::<rusqlite::Result<Vec<_>>>)
            .unwrap();
        out.push(format!("{table}: {}", rows.join(" ; ")));
    }
    out
}

const SETUP: &str = "
    CREATE TABLE t(x INTEGER PRIMARY KEY, y TEXT, z INT, w REAL);
    WITH RECURSIVE c(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM c WHERE i < 5000)
      INSERT INTO t SELECT i, printf('%.*c%d', (i * 7919) % 190, 'k', i), i % 13, i / 3.0 FROM c;
    CREATE INDEX t_y ON t(y);
    CREATE INDEX t_zy ON t(z, y DESC);
    CREATE INDEX t_expr ON t(lower(y), length(y));
    CREATE INDEX t_part ON t(y) WHERE z = 3;
    CREATE INDEX t_none ON t(w) WHERE w > 1e9;
    CREATE INDEX t_nocase ON t(y COLLATE NOCASE);
    CREATE TABLE o(id INTEGER PRIMARY KEY, big TEXT);
    WITH RECURSIVE c(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM c WHERE i < 300)
      INSERT INTO o SELECT i, printf('%.*c%d', 100 + (i * 37) % 3000, 'o', i) FROM c;
    CREATE INDEX o_big ON o(big);
    CREATE TABLE d(a TEXT, b INT, c TEXT UNIQUE, PRIMARY KEY(a DESC, b)) WITHOUT ROWID;
    WITH RECURSIVE c(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM c WHERE i < 3000)
      INSERT INTO d SELECT printf('%.*c%d', (i * 13) % 120, 'd', i % 700), i,
        printf('u%06d%.*c', i, (i * 7) % 90, 'q') FROM c;
    CREATE INDEX d_b ON d(b DESC);
    CREATE TABLE u(p UNIQUE, q);
    WITH RECURSIVE c(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM c WHERE i < 900)
      INSERT INTO u SELECT CASE WHEN i % 4 = 0 THEN NULL ELSE i END, i FROM c;
    CREATE TABLE one(k);
    INSERT INTO one VALUES ('only');
    CREATE INDEX one_k ON one(k);
";

/// The index b-trees every rebuild must hold.
const TREES: &[&str] = &[
    "d",
    "d_b",
    "o_big",
    "one_k",
    "sqlite_autoindex_d_1",
    "sqlite_autoindex_u_1",
    "t_expr",
    "t_nocase",
    "t_none",
    "t_part",
    "t_y",
    "t_zy",
];

fn stock_exec(db: &Path, sql: &str) {
    rusqlite::Connection::open(db)
        .unwrap()
        .execute_batch(sql)
        .unwrap_or_else(|e| panic!("stock `{sql}` on {}: {e}", db.display()));
}

async fn fsqlite_exec(db: &Path, sql: &str) {
    let conn = Connection::open(db.to_str().unwrap()).await.unwrap();
    conn.execute(sql)
        .await
        .unwrap_or_else(|e| panic!("fsqlite `{sql}` on {}: {e}", db.display()));
    conn.close().await.unwrap();
}

/// fsqlite's rebuilt file against stock's: integrity, the rows, the freelist,
/// and each index b-tree's records; and its shape when `same_shape`.
fn assert_rebuilds_match(what: &str, fs_db: &Path, stock_db: &Path, same_shape: bool) {
    let (stock_trees, stock_integrity, stock_freelist) = index_trees(stock_db);
    let (fs_trees, fs_integrity, fs_freelist) = index_trees(fs_db);
    assert_eq!(stock_integrity, "ok", "{what}: stock integrity_check");
    assert_eq!(fs_integrity, "ok", "{what}: integrity_check");
    assert_eq!(fs_freelist, stock_freelist, "{what}: freelist_count");
    assert_eq!(stock_rows(fs_db), stock_rows(stock_db), "{what}: rows");
    let names: Vec<&str> = stock_trees.iter().map(|(name, _)| name.as_str()).collect();
    assert_eq!(names, TREES, "{what}: stock's index b-trees");
    assert_eq!(
        fs_trees
            .iter()
            .map(|(name, _)| name.as_str())
            .collect::<Vec<_>>(),
        names,
        "{what}: index b-trees"
    );
    let mut mismatched = Vec::new();
    for ((name, fs), (_, stock)) in fs_trees.iter().zip(&stock_trees) {
        assert_eq!(
            fs.records.len(),
            stock.records.len(),
            "{what}: {name} entries"
        );
        for (at, (fs_record, stock_record)) in fs.records.iter().zip(&stock.records).enumerate() {
            assert_eq!(fs_record, stock_record, "{what}: {name} record {at}");
        }
        if same_shape && fs.shape != stock.shape {
            mismatched.push(format!(
                "{name}: {} pages vs stock's {}",
                fs.shape.len(),
                stock.shape.len()
            ));
        }
    }
    assert!(
        mismatched.is_empty(),
        "{what}: index b-tree shapes differ from stock's: {mismatched:?}"
    );
}

/// The keeper is not vacuous: stock's trees have the sizes it relies on.
fn assert_stock_trees_are_non_trivial(stock_db: &Path) {
    let (trees, _, _) = index_trees(stock_db);
    let file = File::read(stock_db);
    let tree = |name: &str| &trees.iter().find(|(n, _)| n == name).unwrap().1;
    for name in [
        "t_y",
        "t_zy",
        "t_expr",
        "t_nocase",
        "d",
        "sqlite_autoindex_d_1",
        "d_b",
    ] {
        assert!(
            tree(name).shape.len() >= 10,
            "stock's {name} spans few pages"
        );
    }
    assert!(tree("t_none").records.is_empty(), "t_none holds rows");
    assert_eq!(tree("one_k").shape, vec![(0x0a, 1)], "one_k");
    assert!(
        tree("o_big")
            .records
            .iter()
            .any(|record| record.len() > file.max_local()),
        "no o_big key overflows"
    );
}

#[test]
fn vacuum_lays_out_index_btrees_as_stock_does() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().unwrap();
        let source = dir.path().join("source.db");
        stock_exec(&source, SETUP);
        let fs_db = dir.path().join("fs.db");
        let stock_db = dir.path().join("stock.db");
        std::fs::copy(&source, &fs_db).unwrap();
        std::fs::copy(&source, &stock_db).unwrap();
        fsqlite_exec(&fs_db, "VACUUM").await;
        stock_exec(&stock_db, "VACUUM");
        assert_stock_trees_are_non_trivial(&stock_db);
        assert_rebuilds_match("VACUUM", &fs_db, &stock_db, true);
    });
}

#[test]
fn vacuum_into_lays_out_index_btrees_as_stock_does() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().unwrap();
        let source = dir.path().join("source.db");
        stock_exec(&source, SETUP);
        let fs_out = dir.path().join("fs_into.db");
        let stock_out = dir.path().join("stock_into.db");
        // Stock first, so its output comes from the file stock wrote.
        stock_exec(
            &source,
            &format!("VACUUM INTO '{}'", stock_out.to_str().unwrap()),
        );
        fsqlite_exec(
            &source,
            &format!("VACUUM INTO '{}'", fs_out.to_str().unwrap()),
        )
        .await;
        assert_rebuilds_match("VACUUM INTO", &fs_out, &stock_out, true);
    });
}

/// CREATE INDEX uses the same loader. On small pages, one index per entry
/// count: the counts where a last leaf starts, where the keys end on the
/// divider after a full leaf, and where the root splits all come up.
#[test]
fn create_index_lays_out_index_btrees_as_stock_does_at_every_size() {
    const ROWS: usize = 300;
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().unwrap();
        let source = dir.path().join("source.db");
        stock_exec(
            &source,
            &format!(
                "PRAGMA page_size = 512;
                 CREATE TABLE t(x INTEGER PRIMARY KEY, y TEXT);
                 WITH RECURSIVE c(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM c WHERE i < {ROWS})
                   INSERT INTO t SELECT i, printf('%.*c%d', (i * 7919) % 50, 'k', i) FROM c;"
            ),
        );
        let fs_db = dir.path().join("fs.db");
        let stock_db = dir.path().join("stock.db");
        std::fs::copy(&source, &fs_db).unwrap();
        std::fs::copy(&source, &stock_db).unwrap();
        let fs_conn = Connection::open(fs_db.to_str().unwrap()).await.unwrap();
        let stock_conn = rusqlite::Connection::open(&stock_db).unwrap();
        fs_conn.execute("PRAGMA synchronous = OFF").await.unwrap();
        stock_conn
            .execute_batch("PRAGMA synchronous = OFF")
            .unwrap();
        for entries in 0..=ROWS {
            let sql = format!("CREATE INDEX i_{entries:03} ON t(y) WHERE x <= {entries}");
            fs_conn.execute(&sql).await.unwrap();
            stock_conn.execute_batch(&sql).unwrap();
        }
        fs_conn.close().await.unwrap();
        drop(stock_conn);

        let (stock_trees, _, _) = index_trees(&stock_db);
        let (fs_trees, fs_integrity, _) = index_trees(&fs_db);
        assert_eq!(fs_integrity, "ok");
        assert_eq!(stock_trees.len(), ROWS + 1);
        assert_eq!(fs_trees.len(), ROWS + 1);
        let interior_pages = |tree: &IndexTree| {
            tree.shape
                .iter()
                .filter(|(page_type, _)| *page_type == 0x02)
                .count()
        };
        assert!(
            stock_trees.iter().any(|(_, tree)| interior_pages(tree) > 2),
            "no stock tree has two interior levels"
        );
        let mismatched: Vec<String> = fs_trees
            .iter()
            .zip(&stock_trees)
            .filter(|(fs, stock)| fs != stock)
            .map(|((name, fs), (_, stock))| {
                format!("{name}: {:?} vs stock's {:?}", fs.shape, stock.shape)
            })
            .collect();
        assert!(
            mismatched.is_empty(),
            "{} index b-trees differ from stock's, the first: {}",
            mismatched.len(),
            mismatched[0]
        );
    });
}

#[test]
fn utf16_vacuum_keeps_stock_index_records() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().unwrap();
        let source = dir.path().join("source.db");
        stock_exec(&source, &format!("PRAGMA encoding = 'UTF-16le';{SETUP}"));
        let fs_db = dir.path().join("fs.db");
        let stock_db = dir.path().join("stock.db");
        std::fs::copy(&source, &fs_db).unwrap();
        std::fs::copy(&source, &stock_db).unwrap();
        fsqlite_exec(&fs_db, "VACUUM").await;
        stock_exec(&stock_db, "VACUUM");
        assert_rebuilds_match("UTF-16 VACUUM", &fs_db, &stock_db, false);
    });
}
