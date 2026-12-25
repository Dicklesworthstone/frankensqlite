#![recursion_limit = "512"]

//! bd-zywqc.14 adversarial corpus — database-header corruption.
//!
//! Corrupt a critical field of the 100-byte SQLite header (the 16-byte magic
//! string, or the page-size field) and verify the engine REJECTS the file
//! loudly on open — an error, never a panic and never a silent open that serves
//! wrong data. Cross-checked against stock C SQLite (rusqlite): both engines
//! must reject the same corrupted header (stock reports SQLITE_NOTADB).
//!
//! This exercises the open-path header validation, complementary to the
//! b-tree-structure checks in `adversarial_bit_flip` (which rely on
//! integrity_check). It also confirms the first-open repair pass (bd-zywqc.5)
//! never turns an unreadable header into silent success — a header this broken
//! fails before the pass would run.

use fsqlite_core::connection::Connection;

/// Build a clean, self-contained fsqlite database file.
async fn build_clean_db(dir: &std::path::Path, name: &str) -> String {
    let db = dir.join(name).to_string_lossy().into_owned();
    let conn = Connection::open(&db).await.expect("open");
    conn.execute("PRAGMA journal_mode=DELETE;")
        .await
        .expect("journal_mode");
    conn.execute("CREATE TABLE t(a INTEGER PRIMARY KEY, v TEXT);")
        .await
        .expect("create");
    conn.execute("INSERT INTO t VALUES (1,'x'),(2,'y'),(3,'z');")
        .await
        .expect("insert");
    conn.close().await.expect("close");
    db
}

fn set_byte(db: &str, offset: usize, value: u8) {
    let mut bytes = std::fs::read(db).expect("read image");
    assert!(offset < bytes.len());
    bytes[offset] = value;
    std::fs::write(db, &bytes).expect("write corrupted image");
}

const SQLITE_NOTADB: i32 = 26;

/// The result code with which fsqlite refuses the file, in the open or the
/// first read. `None` is a silent accept (the failure mode this corpus exists
/// to forbid).
async fn fsqlite_refusal(db: &str) -> Option<i32> {
    let conn = match Connection::open(db).await {
        Ok(conn) => conn,
        Err(error) => return Some(error.extended_error_code()),
    };
    let refusal = conn.query("SELECT count(*) FROM t;").await.err();
    conn.close().await.ok();
    refusal.map(|error| error.extended_error_code())
}

/// The same for stock C SQLite, which opens the file at its first access.
fn stock_refusal(db: &str) -> Option<i32> {
    let conn = rusqlite::Connection::open(db).expect("stock opens lazily");
    conn.query_row("SELECT count(*) FROM t;", [], |r| r.get::<_, i64>(0))
        .err()
        .map(|error| {
            error
                .sqlite_error()
                .expect("stock's own error")
                .extended_code
        })
}

async fn assert_header_corruption_rejected(name: &str, offset: usize, value: u8) {
    let dir = tempfile::tempdir().expect("tempdir");
    let db = build_clean_db(dir.path(), &format!("{name}.db")).await;

    // Sanity: the pristine file is readable by stock.
    assert_eq!(
        stock_refusal(&db),
        None,
        "{name}: pristine fixture must be readable before corruption"
    );

    set_byte(&db, offset, value);

    assert_eq!(
        stock_refusal(&db),
        Some(SQLITE_NOTADB),
        "{name}: fixture invalid — stock accepted header corruption at offset {offset} \
         (value {value:#x}); choose a critical header field"
    );
    assert_eq!(
        fsqlite_refusal(&db).await,
        Some(SQLITE_NOTADB),
        "{name}: header corruption at offset {offset} (value {value:#x}) must be refused as \
         stock refuses it, not open and serve wrong data"
    );
}

#[test]
fn a_file_that_never_was_a_database() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("tempdir");
        for (name, bytes) in [
            ("short", b"abc".to_vec()),
            ("text", b"only a text file\n".repeat(40)),
            ("zeros", vec![0; 8192]),
        ] {
            let db = dir.path().join(name).to_string_lossy().into_owned();
            std::fs::write(&db, &bytes).expect("write the file");
            assert_eq!(stock_refusal(&db), Some(SQLITE_NOTADB), "{name}");
            assert_eq!(fsqlite_refusal(&db).await, Some(SQLITE_NOTADB), "{name}");
            assert_eq!(std::fs::read(&db).expect("read the file"), bytes, "{name}");
        }
    });
}

// The magic string "SQLite format 3\0" occupies offsets 0..16; any byte broken
// makes the file not a database. The page-size is a 2-byte big-endian field at
// offsets 16..18 constrained to a power of two in [512, 65536].
#[test]
fn header_magic_byte_0() {
    asupersync::test_utils::run_test(|| async {
        assert_header_corruption_rejected("magic0", 0, 0xFF).await;
    });
}

#[test]
fn header_magic_byte_8() {
    asupersync::test_utils::run_test(|| async {
        assert_header_corruption_rejected("magic8", 8, 0x00).await;
    });
}

#[test]
fn header_magic_byte_15() {
    asupersync::test_utils::run_test(|| async {
        assert_header_corruption_rejected("magic15", 15, 0x01).await;
    });
}

#[test]
fn header_page_size_high_invalid() {
    asupersync::test_utils::run_test(|| async {
        assert_header_corruption_rejected("pagesize_hi", 16, 0xFF).await;
    });
}

#[test]
fn header_page_size_low_not_pow2() {
    asupersync::test_utils::run_test(|| async {
        assert_header_corruption_rejected("pagesize_lo", 17, 0x01).await;
    });
}

#[test]
fn header_read_version_from_the_future() {
    asupersync::test_utils::run_test(|| async {
        assert_header_corruption_rejected("read_version", 19, 0x03).await;
    });
}

#[test]
fn header_payload_fraction() {
    asupersync::test_utils::run_test(|| async {
        assert_header_corruption_rejected("payload_fraction", 21, 0x41).await;
    });
}
