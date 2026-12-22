//! bd-b6vmj: VACUUM and VACUUM INTO write NULL in an INTEGER PRIMARY KEY's
//! record slot, as stock does.
//!
//! The rowid alias is the b-tree key, and stock's record stores NULL in its
//! slot. fsqlite's rebuild serialized each loaded row as it stood, and the
//! loader had put the rowid into that slot. Every rebuilt row whose alias
//! value is outside 0..=1 grew by 1-8 bytes, and rebuilt rowid tables were
//! bigger than stock's VACUUM output. Answers and integrity_check were not
//! affected.
//!
//! Stock (bundled 3.54.1) builds each database file. One copy is rebuilt by
//! fsqlite and one by stock, in place (VACUUM) and into a new file (VACUUM
//! INTO). Every (rowid, record) pair of each table is then read straight from
//! the output files' b-tree pages and must be equal. Stock's records are
//! checked too: NULL in the alias slot of each alias table (a table-level
//! PRIMARY KEY(x DESC) included), and the value kept for a column declared
//! INTEGER PRIMARY KEY DESC and for `int primary key`, which are not aliases
//! (the negative cases: a writer that nulls every INTEGER PRIMARY KEY fails
//! them). The fsqlite outputs must also pass stock's integrity_check and hold
//! the same rows.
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

/// The page size and usable size from a database header.
fn page_geometry(file: &[u8]) -> (usize, usize) {
    let raw = be_u16(file, 16);
    let page_size = if raw == 1 { 65_536 } else { raw };
    (page_size, page_size - usize::from(file[20]))
}

/// Every (rowid, record payload) of the table b-tree rooted at `page`, in
/// key order. The keeper's rows are small: an overflowing cell is an error.
fn collect_table_records(file: &[u8], page: u32, out: &mut Vec<(i64, Vec<u8>)>) {
    let (page_size, usable) = page_geometry(file);
    let base = (usize::try_from(page).unwrap() - 1) * page_size;
    let header = base + if page == 1 { 100 } else { 0 };
    let cells = be_u16(file, header + 3);
    match file[header] {
        0x05 => {
            for cell in 0..cells {
                let at = base + be_u16(file, header + 12 + 2 * cell);
                collect_table_records(file, be_u32(file, at), out);
            }
            collect_table_records(file, be_u32(file, header + 8), out);
        }
        0x0d => {
            for cell in 0..cells {
                let mut at = base + be_u16(file, header + 8 + 2 * cell);
                let (len, n) = varint(&file[at..]);
                at += n;
                let (rowid, n) = varint(&file[at..]);
                at += n;
                let len = usize::try_from(len).unwrap();
                assert!(len <= usable - 35, "page {page}: an overflowing cell");
                out.push((rowid.cast_signed(), file[at..at + len].to_vec()));
            }
        }
        other => panic!("page {page}: type {other:#04x} is not a table b-tree page"),
    }
}

/// The serial types of a record.
fn serial_types(record: &[u8]) -> Vec<u64> {
    let (header_len, mut at) = varint(record);
    let header_len = usize::try_from(header_len).unwrap();
    let mut types = Vec::new();
    while at < header_len {
        let (serial, n) = varint(&record[at..]);
        types.push(serial);
        at += n;
    }
    types
}

/// Stock's view of `table` in the database at `db`: its root page, rows and
/// integrity_check.
fn stock_table(db: &Path, table: &str) -> (u32, Vec<Vec<String>>, String) {
    let conn = rusqlite::Connection::open(db).unwrap();
    let root: u32 = conn
        .query_row(
            "SELECT rootpage FROM sqlite_schema WHERE type = 'table' AND name = ?1",
            [table],
            |row| row.get(0),
        )
        .unwrap_or_else(|e| panic!("{}: root of {table}: {e}", db.display()));
    let mut statement = conn
        .prepare(&format!("SELECT * FROM \"{table}\" ORDER BY rowid"))
        .unwrap();
    let columns = statement.column_count();
    let rows = statement
        .query_map([], |row| {
            Ok((0..columns)
                .map(|i| format!("{:?}", row.get_unwrap::<_, rusqlite::types::Value>(i)))
                .collect::<Vec<_>>())
        })
        .and_then(Iterator::collect)
        .unwrap();
    let integrity: String = conn
        .query_row("PRAGMA integrity_check", [], |row| row.get(0))
        .unwrap();
    (root, rows, integrity)
}

/// The records of `table`, read from the file after stock checkpoints any
/// WAL into it.
fn records_of(db: &Path, table: &str) -> Vec<(i64, Vec<u8>)> {
    rusqlite::Connection::open(db)
        .unwrap()
        .query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |_| Ok(()))
        .unwrap();
    let (root, _, _) = stock_table(db, table);
    let file = std::fs::read(db).unwrap();
    let mut records = Vec::new();
    collect_table_records(&file, root, &mut records);
    records
}

/// One table of a case: its name, and the 0-based record slot of its column
/// declared INTEGER PRIMARY KEY with whether that column is a rowid alias.
struct Table {
    name: &'static str,
    key_slot: Option<(usize, bool)>,
}

const SETUP: &str = "
    CREATE TABLE t(x INTEGER PRIMARY KEY, y TEXT);
    INSERT INTO t VALUES (1, 'a'), (2, 'b'), (300, 'c'), (70000, 'd'), (-5, 'e'),
      (9223372036854775807, 'f'), (0, 'g');
    CREATE INDEX t_y ON t(y);
    CREATE TABLE w(id INTEGER PRIMARY KEY AUTOINCREMENT, v);
    INSERT INTO w(v) VALUES (10), (20), (30);
    CREATE TABLE g(a TEXT, \"Id\" INTEGER PRIMARY KEY, b INT,
      c INT GENERATED ALWAYS AS (b * 2) VIRTUAL);
    INSERT INTO g(a, \"Id\", b) VALUES ('p', 7, 1), ('q', 1000, 2);
    CREATE TABLE tl(x INTEGER, y, PRIMARY KEY(x));
    INSERT INTO tl VALUES (300, 'a'), (70000, 'b');
    CREATE TABLE td(x INTEGER, y, PRIMARY KEY(x DESC));
    INSERT INTO td VALUES (300, 'a'), (70000, 'b');
    CREATE TABLE m(k INTEGER PRIMARY KEY, v TEXT);
    WITH RECURSIVE c(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM c WHERE i < 2000)
      INSERT INTO m SELECT i * 3, printf('%04d', i) FROM c;
    CREATE TABLE d(x INTEGER PRIMARY KEY DESC, y);
    INSERT INTO d VALUES (5, 'a'), (300, 'b');
    CREATE TABLE n(x int primary key, y);
    INSERT INTO n VALUES (300, 'a');
    CREATE TABLE r(a, b);
    INSERT INTO r VALUES (300, 6);
";

const TABLES: &[Table] = &[
    Table {
        name: "t",
        key_slot: Some((0, true)),
    },
    Table {
        name: "w",
        key_slot: Some((0, true)),
    },
    // The VIRTUAL column is not in the record; "Id" is slot 1.
    Table {
        name: "g",
        key_slot: Some((1, true)),
    },
    Table {
        name: "tl",
        key_slot: Some((0, true)),
    },
    // A table-level PRIMARY KEY(x DESC) is an alias; the column form is not.
    Table {
        name: "td",
        key_slot: Some((0, true)),
    },
    Table {
        name: "m",
        key_slot: Some((0, true)),
    },
    Table {
        name: "d",
        key_slot: Some((0, false)),
    },
    Table {
        name: "n",
        key_slot: Some((0, false)),
    },
    Table {
        name: "r",
        key_slot: None,
    },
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

/// Compare fsqlite's rebuilt file with stock's, table by table.
fn assert_rebuilds_match(what: &str, fs_db: &Path, stock_db: &Path) {
    for table in TABLES {
        let stock_records = records_of(stock_db, table.name);
        let fs_records = records_of(fs_db, table.name);
        assert!(!stock_records.is_empty(), "{what}: {} is empty", table.name);
        // Stock's records are what this keeper says they are.
        if let Some((slot, alias)) = table.key_slot {
            for (rowid, record) in &stock_records {
                let null = serial_types(record)[slot] == 0;
                assert_eq!(
                    null, alias,
                    "{what}: stock {} rowid {rowid}: slot {slot} NULL={null}",
                    table.name
                );
            }
        }
        assert_eq!(
            fs_records.len(),
            stock_records.len(),
            "{what}: {} row count",
            table.name
        );
        for (fs, stock) in fs_records.iter().zip(&stock_records) {
            assert_eq!(fs, stock, "{what}: {} (rowid, record)", table.name);
        }
        let (_, fs_rows, fs_integrity) = stock_table(fs_db, table.name);
        let (_, stock_rows, _) = stock_table(stock_db, table.name);
        assert_eq!(fs_integrity, "ok", "{what}: integrity_check");
        assert_eq!(fs_rows, stock_rows, "{what}: {} rows", table.name);
    }
}

#[test]
fn vacuum_writes_null_in_the_rowid_alias_slot_as_stock_does() {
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
        assert_rebuilds_match("VACUUM", &fs_db, &stock_db);
    });
}

#[test]
fn vacuum_into_writes_null_in_the_rowid_alias_slot_as_stock_does() {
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
        assert_rebuilds_match("VACUUM INTO", &fs_out, &stock_out);
    });
}
