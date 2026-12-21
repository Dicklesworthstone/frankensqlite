//! End-to-end UTF-16le, UTF-16be, and UTF-8 write-encoding oracle suite.
//!
//! Verifies database-encoding-aware writes, schema DDL, constraints, indexes
//! (`BINARY` / `NOCASE` / `RTRIM`), expressions (`hex`, `octet_length`, `length`,
//! `CAST`, `quote`), prepared parameters, `WITHOUT ROWID`, FTS5/R-Tree,
//! explicit `ROLLBACK`, interrupted WAL crash recovery, and fail-closed
//! read-only / unsupported admission against live stock `sqlite3` (and
//! `rusqlite`).
//!
//! All three encodings (`UTF-16le`, `UTF-16be`, `UTF-8`) are exercised
//! independently with separate test functions and per-encoding verification
//! reports.

#![forbid(unsafe_code)]
#![recursion_limit = "512"]

use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;

use fsqlite::Connection;
use fsqlite::compat::{OpenFlags, open_with_flags};
use fsqlite_types::value::SqliteValue;
use fsqlite_vfs::MemoryVfs;
use sha2::{Digest, Sha256};

fn block_on_result<T, F, Fut>(f: F) -> Result<T, String>
where
    F: FnOnce() -> Fut,
    Fut: std::future::Future<Output = Result<T, String>>,
{
    let mut slot: Option<Result<T, String>> = None;
    asupersync::test_utils::run_test(|| async {
        slot = Some(f().await);
    });
    slot.unwrap_or_else(|| Err("async test runner returned without result".to_owned()))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct EncodingCase {
    label: &'static str,
    pragma_name: &'static str,
    header_code: u32,
}

const UTF16LE: EncodingCase = EncodingCase {
    label: "UTF-16le",
    pragma_name: "UTF-16le",
    header_code: 2,
};

const UTF16BE: EncodingCase = EncodingCase {
    label: "UTF-16be",
    pragma_name: "UTF-16be",
    header_code: 3,
};

const UTF8: EncodingCase = EncodingCase {
    label: "UTF-8",
    pragma_name: "UTF-8",
    header_code: 1,
};

/// Mixed-script test rows: ASCII, Latin, Greek, Cyrillic, Arabic, CJK,
/// non-BMP emoji (UTF-16 surrogate pairs), BMP boundary (`U+FF00` vs `U+1F680`),
/// and trailing spaces / case variants for `NOCASE` / `RTRIM` ordering.
const MIXED_SCRIPT_ROWS: &[(i64, &str, &str)] = &[
    (1, "alpha", "ascii-lower"),
    (2, "Alpha", "ascii-upper"),
    (3, "alpha  ", "ascii-rtrim"),
    (4, "beta", "ascii-beta"),
    (5, "\u{0100}", "latin-u0100"),
    (6, "café", "latin-accent"),
    (7, "Über", "latin-umlaut"),
    (8, "Þórshöfn", "latin-icelandic"),
    (9, "Καλημέρα", "greek"),
    (10, "Привет мир", "cyrillic"),
    (11, "مرحبا بالعالم", "arabic"),
    (12, "東京タワー", "cjk-jp"),
    (13, "名前", "cjk-name"),
    (14, "\u{FF00}", "bmp-ff00"),
    (15, "🚀 rocket", "emoji-surrogate"),
    (16, "𝄞 music", "musical-surrogate"),
    (17, "👨\u{200D}👩\u{200D}👧\u{200D}👦", "zwj-emoji"),
];

/// Rows appended by the second engine during bidirectional interop tests.
const MUTATION_ROWS: &[(i64, &str, &str)] = &[
    (18, "Zürich", "mut-latin"),
    (19, "Киев", "mut-cyrillic"),
    (20, "السلام عليكم", "mut-arabic"),
    (21, "日本語テスト", "mut-cjk"),
    (22, "🎉 party 🦀", "mut-emoji"),
];

fn stock_sqlite3_version() -> Result<String, String> {
    let output = Command::new("sqlite3")
        .arg("--version")
        .output()
        .map_err(|e| format!("failed to invoke live `sqlite3 --version`: {e}"))?;
    if !output.status.success() {
        return Err(format!(
            "`sqlite3 --version` exited with {}: {}",
            output.status,
            String::from_utf8_lossy(&output.stderr)
        ));
    }
    Ok(String::from_utf8_lossy(&output.stdout).trim().to_owned())
}

fn run_stock_sqlite3(db_path: &Path, sql: &str) -> Result<String, String> {
    use std::io::Write as _;
    use std::process::Stdio;

    let mut child = Command::new("sqlite3")
        .arg("-bail")
        .arg("-batch")
        .arg("-separator")
        .arg("|")
        .arg(db_path)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|e| format!("failed to spawn live `sqlite3`: {e}"))?;

    if let Some(mut stdin) = child.stdin.take() {
        stdin
            .write_all(sql.as_bytes())
            .map_err(|e| format!("failed to write stdin to live `sqlite3`: {e}"))?;
    }
    let output = child
        .wait_with_output()
        .map_err(|e| format!("failed waiting on live `sqlite3`: {e}"))?;
    if !output.status.success() {
        return Err(format!(
            "live `sqlite3` failed ({}): stderr={}",
            output.status,
            String::from_utf8_lossy(&output.stderr).trim()
        ));
    }
    Ok(String::from_utf8_lossy(&output.stdout).into_owned())
}

fn header_encoding_code(path: &Path) -> Result<u32, String> {
    let bytes = std::fs::read(path)
        .map_err(|e| format!("failed reading DB file {}: {e}", path.display()))?;
    if bytes.len() < 100 {
        return Err(format!(
            "DB file {} shorter than 100-byte header ({} bytes)",
            path.display(),
            bytes.len()
        ));
    }
    let raw: [u8; 4] = bytes[56..60]
        .try_into()
        .map_err(|_| "slice conversion failed".to_owned())?;
    Ok(u32::from_be_bytes(raw))
}

fn sha256_file(path: &Path) -> Result<String, String> {
    let bytes = std::fs::read(path)
        .map_err(|e| format!("failed reading {} for sha256: {e}", path.display()))?;
    let digest = Sha256::digest(&bytes);
    let mut out = String::with_capacity(64);
    for b in digest {
        let _ = write!(out, "{b:02x}");
    }
    Ok(out)
}

fn encode_string_in_db_encoding(s: &str, enc: EncodingCase) -> Vec<u8> {
    match enc.header_code {
        2 => s.encode_utf16().flat_map(u16::to_le_bytes).collect(),
        3 => s.encode_utf16().flat_map(u16::to_be_bytes).collect(),
        _ => s.as_bytes().to_vec(),
    }
}

fn contains_subslice(haystack: &[u8], needle: &[u8]) -> bool {
    !needle.is_empty() && haystack.windows(needle.len()).any(|w| w == needle)
}

fn sql_quote(s: &str) -> String {
    format!("'{}'", s.replace('\'', "''"))
}

fn tag_frank(v: &SqliteValue) -> String {
    match v {
        SqliteValue::Null => "NULL".to_owned(),
        SqliteValue::Integer(n) => n.to_string(),
        SqliteValue::Float(f) => format!("{f}"),
        SqliteValue::Text(s) => format!("T:{s}"),
        SqliteValue::Blob(b) => {
            let mut hex = String::with_capacity(b.len() * 2 + 2);
            hex.push_str("B:");
            for &byte in b.iter() {
                let _ = write!(hex, "{byte:02X}");
            }
            hex
        }
    }
}

fn tag_rusqlite(v: &rusqlite::types::Value) -> String {
    match v {
        rusqlite::types::Value::Null => "NULL".to_owned(),
        rusqlite::types::Value::Integer(n) => n.to_string(),
        rusqlite::types::Value::Real(f) => format!("{f}"),
        rusqlite::types::Value::Text(s) => format!("T:{s}"),
        rusqlite::types::Value::Blob(b) => {
            let mut hex = String::with_capacity(b.len() * 2 + 2);
            hex.push_str("B:");
            for &byte in b {
                let _ = write!(hex, "{byte:02X}");
            }
            hex
        }
    }
}

async fn frank_query_tagged(conn: &Connection, sql: &str) -> Result<Vec<Vec<String>>, String> {
    let rows = conn
        .query(sql)
        .await
        .map_err(|e| format!("fsqlite query `{sql}` failed: {e}"))?;
    Ok(rows
        .iter()
        .map(|row| row.values().iter().map(tag_frank).collect())
        .collect())
}

fn rusqlite_query_tagged(path: &Path, sql: &str) -> Result<Vec<Vec<String>>, String> {
    let conn = rusqlite::Connection::open(path)
        .map_err(|e| format!("rusqlite open {} failed: {e}", path.display()))?;
    let mut stmt = conn
        .prepare(sql)
        .map_err(|e| format!("rusqlite prepare `{sql}` failed: {e}"))?;
    let col_count = stmt.column_count();
    let rows = stmt
        .query_map([], |row| {
            let mut out = Vec::with_capacity(col_count);
            for idx in 0..col_count {
                let v: rusqlite::types::Value = row.get(idx)?;
                out.push(tag_rusqlite(&v));
            }
            Ok(out)
        })
        .map_err(|e| format!("rusqlite query `{sql}` failed: {e}"))?
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| format!("rusqlite collect `{sql}` failed: {e}"))?;
    Ok(rows)
}

fn verify_live_sqlite3_integrity_and_encoding(
    db_path: &Path,
    enc: EncodingCase,
    context: &str,
) -> Result<(), String> {
    let hdr = header_encoding_code(db_path)?;
    if hdr != enc.header_code {
        return Err(format!(
            "[{}][{context}] header bytes 56..60 mismatch: got {hdr}, expected {}",
            enc.label, enc.header_code
        ));
    }
    let out = run_stock_sqlite3(db_path, "PRAGMA encoding;\nPRAGMA integrity_check;\n")?;
    let lines: Vec<&str> = out.lines().map(str::trim).collect();
    if lines != vec![enc.pragma_name, "ok"] {
        return Err(format!(
            "[{}][{context}] live sqlite3 check failed: got {lines:?}, expected [{:?}, \"ok\"]",
            enc.label, enc.pragma_name
        ));
    }
    Ok(())
}

fn check_queries_against_oracles(
    db_path: &Path,
    queries: &[&str],
    enc: EncodingCase,
    context: &str,
) -> Result<(), String> {
    let db_str = db_path.to_string_lossy().into_owned();
    let rt_result = block_on_result(|| async {
        let fconn = Connection::open(&db_str)
            .await
            .map_err(|e| format!("[{}][{context}] fsqlite open failed: {e}", enc.label))?;
        for &sql in queries {
            let frank = frank_query_tagged(&fconn, sql).await?;
            let stock = rusqlite_query_tagged(db_path, sql)?;
            if frank != stock {
                return Err(format!(
                    "[{}][{context}] query mismatch on `{sql}`:\n  frank={frank:?}\n  stock={stock:?}",
                    enc.label
                ));
            }
            // Also cross-check through the live `sqlite3` CLI binary.
            let cli_out = run_stock_sqlite3(db_path, &format!("{sql};\n"))?;
            let cli_line_count = cli_out.lines().count();
            if cli_line_count != stock.len() {
                return Err(format!(
                    "[{}][{context}] live sqlite3 row count ({cli_line_count}) != rusqlite ({}) on `{sql}`",
                    enc.label,
                    stock.len()
                ));
            }
        }
        fconn
            .close()
            .await
            .map_err(|e| format!("[{}][{context}] fsqlite close failed: {e}", enc.label))?;
        Ok::<(), String>(())
    });
    rt_result
}

fn copy_db_and_sidecars(src_db: &Path, dst_dir: &Path, stem: &str) -> Result<PathBuf, String> {
    let dst_db = dst_dir.join(format!("{stem}.db"));
    std::fs::copy(src_db, &dst_db)
        .map_err(|e| format!("failed copying main db {}: {e}", src_db.display()))?;
    for suffix in ["-wal", "-shm", "-journal"] {
        let src_sidecar = PathBuf::from(format!("{}{suffix}", src_db.display()));
        if src_sidecar.exists() {
            let dst_sidecar = PathBuf::from(format!("{}{suffix}", dst_db.display()));
            std::fs::copy(&src_sidecar, &dst_sidecar)
                .map_err(|e| format!("failed copying sidecar {}: {e}", src_sidecar.display()))?;
        }
    }
    Ok(dst_db)
}

fn run_bidirectional_scripts_indexes_and_byte_encoding(enc: EncodingCase) -> Result<(), String> {
    let version = stock_sqlite3_version()?;
    let dir = tempfile::tempdir().map_err(|e| format!("tempdir failed: {e}"))?;

    // ── Direction A: live stock `sqlite3` creates -> FrankenSQLite mutates -> live `sqlite3` verifies
    let dir_a_db = dir.path().join(format!("dir_a_{}.db", enc.label));
    let mut seed_sql = format!(
        "PRAGMA encoding = '{}';\n\
         CREATE TABLE entries(\n\
           id INTEGER PRIMARY KEY,\n\
           val TEXT NOT NULL,\n\
           tag TEXT DEFAULT 'défaut_東京'\n\
         );\n\
         CREATE INDEX idx_bin ON entries(val COLLATE BINARY);\n\
         CREATE INDEX idx_nc  ON entries(val COLLATE NOCASE);\n\
         CREATE INDEX idx_rt  ON entries(val COLLATE RTRIM);\n",
        enc.pragma_name
    );
    for &(id, val, tag) in MIXED_SCRIPT_ROWS {
        let _ = writeln!(
            seed_sql,
            "INSERT INTO entries(id, val, tag) VALUES ({id}, {}, {});",
            sql_quote(val),
            sql_quote(tag)
        );
    }
    // Add two embedded-NUL rows created inside stock sqlite3.
    seed_sql.push_str(
        "INSERT INTO entries(id, val, tag) VALUES \
         (100, 'a' || char(0) || 'b', 'nul-1'), \
         (101, 'a' || char(0) || 'c', 'nul-2');\n",
    );
    run_stock_sqlite3(&dir_a_db, &seed_sql)?;
    verify_live_sqlite3_integrity_and_encoding(&dir_a_db, enc, "dir_a_stock_seed")?;

    // Reopen & mutate in FrankenSQLite via public `fsqlite::Connection`.
    let dir_a_str = dir_a_db.to_string_lossy().into_owned();
    block_on_result(|| async {
        let conn = Connection::open(&dir_a_str)
            .await
            .map_err(|e| format!("[{}] fsqlite open dir_a failed: {e}", enc.label))?;
        let enc_rows = conn
            .query("PRAGMA encoding;")
            .await
            .map_err(|e| format!("[{}] PRAGMA encoding failed: {e}", enc.label))?;
        if enc_rows.len() != 1
            || enc_rows[0].values()[0] != SqliteValue::Text(enc.pragma_name.into())
        {
            return Err(format!(
                "[{}] unexpected PRAGMA encoding on reopen: {:?}",
                enc.label, enc_rows
            ));
        }

        // Direct SQL inserts + prepared parameterized inserts + single-column UPDATE
        // preserving untouched TEXT column + DELETE + embedded NUL parameter.
        for &(id, val, tag) in MUTATION_ROWS {
            conn.execute_with_params(
                "INSERT INTO entries(id, val, tag) VALUES (?1, ?2, ?3);",
                &[
                    SqliteValue::Integer(id),
                    SqliteValue::Text(val.into()),
                    SqliteValue::Text(tag.into()),
                ],
            )
            .await
            .map_err(|e| format!("[{}] prepared insert id={id} failed: {e}", enc.label))?;
        }
        // Embedded NUL via bound parameter.
        conn.execute_with_params(
            "INSERT INTO entries(id, val, tag) VALUES (?1, ?2, ?3);",
            &[
                SqliteValue::Integer(102),
                SqliteValue::Text("x\0y🚀".into()),
                SqliteValue::Text("nul-param".into()),
            ],
        )
        .await
        .map_err(|e| format!("[{}] embedded-NUL param insert failed: {e}", enc.label))?;

        // Single-column UPDATE on a multi-TEXT-column row (regression tripwire for untouched column).
        conn.execute_with_params(
            "UPDATE entries SET tag = ?1 WHERE id = ?2;",
            &[
                SqliteValue::Text("updated_Ελλάδα_🎉".into()),
                SqliteValue::Integer(12),
            ],
        )
        .await
        .map_err(|e| format!("[{}] prepared UPDATE failed: {e}", enc.label))?;

        // Update indexed TEXT column + DELETE one row.
        conn.execute("UPDATE entries SET val = 'München_東京' WHERE id = 4;")
            .await
            .map_err(|e| format!("[{}] indexed UPDATE failed: {e}", enc.label))?;
        conn.execute("DELETE FROM entries WHERE id = 16;")
            .await
            .map_err(|e| format!("[{}] DELETE failed: {e}", enc.label))?;

        // Verify DEFAULT materialization on omitted column.
        conn.execute("INSERT INTO entries(id, val) VALUES (200, 'default_check_مرحبا');")
            .await
            .map_err(|e| format!("[{}] DEFAULT insert failed: {e}", enc.label))?;

        conn.close()
            .await
            .map_err(|e| format!("[{}] fsqlite close dir_a failed: {e}", enc.label))?;
        Ok::<(), String>(())
    })?;

    verify_live_sqlite3_integrity_and_encoding(&dir_a_db, enc, "dir_a_after_fsqlite_mutate")?;

    // Verify newly inserted UTF-16LE/BE/UTF-8 bytes genuinely exist on disk in target encoding.
    let dir_a_bytes = std::fs::read(&dir_a_db)
        .map_err(|e| format!("[{}] read dir_a raw bytes failed: {e}", enc.label))?;
    for probe in ["السلام عليكم", "日本語テスト", "🎉 party 🦀", "München_東京"]
    {
        let expected_bytes = encode_string_in_db_encoding(probe, enc);
        if !contains_subslice(&dir_a_bytes, &expected_bytes) {
            return Err(format!(
                "[{}] expected raw encoded bytes for `{probe}` not found in DB image",
                enc.label
            ));
        }
    }

    let parity_queries: &[&str] = &[
        "SELECT id, hex(CAST(val AS BLOB)), hex(val), octet_length(val), octet_length(id), length(val), hex(tag) FROM entries ORDER BY id",
        "SELECT id FROM entries INDEXED BY idx_bin ORDER BY val COLLATE BINARY, id",
        "SELECT id FROM entries NOT INDEXED ORDER BY val COLLATE BINARY, id",
        "SELECT id FROM entries INDEXED BY idx_nc ORDER BY val COLLATE NOCASE, id",
        "SELECT id FROM entries NOT INDEXED ORDER BY val COLLATE NOCASE, id",
        "SELECT id FROM entries INDEXED BY idx_rt ORDER BY val COLLATE RTRIM, id",
        "SELECT id FROM entries NOT INDEXED ORDER BY val COLLATE RTRIM, id",
        "SELECT id, hex(CAST(val AS BLOB)), quote(val) FROM entries WHERE id >= 100 ORDER BY id",
        "SELECT id, substr(val, 1, 2), substr(val, 1, 4), upper(val), lower(val), val || '_é' FROM entries WHERE id IN (1, 2, 6, 10, 11, 12, 15, 22) ORDER BY id",
        "SELECT hex(123), hex(CAST(123 AS TEXT)), octet_length(123), octet_length(X'010203')",
        "SELECT id FROM entries WHERE val = 'مرحبا بالعالم'",
        "SELECT id FROM entries WHERE val = '🚀 rocket'",
        "SELECT id FROM entries WHERE val > 'café' ORDER BY val COLLATE BINARY, id",
    ];
    check_queries_against_oracles(&dir_a_db, parity_queries, enc, "dir_a_post_mutate")?;

    // ── Direction B: FrankenSQLite creates from scratch -> live `sqlite3` verifies (+ VACUUM & VACUUM INTO)
    let dir_b_db = dir.path().join(format!("dir_b_{}.db", enc.label));
    let dir_b_vacuum_into = dir
        .path()
        .join(format!("dir_b_{}_vacuum_into.db", enc.label));
    let dir_b_str = dir_b_db.to_string_lossy().into_owned();
    let dir_b_into_str = dir_b_vacuum_into.to_string_lossy().into_owned();
    block_on_result(|| async {
        let conn = Connection::open(&dir_b_str)
            .await
            .map_err(|e| format!("[{}] fsqlite open dir_b failed: {e}", enc.label))?;
        conn.execute(&format!("PRAGMA encoding = '{}';", enc.pragma_name))
            .await
            .map_err(|e| format!("[{}] PRAGMA encoding set failed: {e}", enc.label))?;
        conn.execute(
            "CREATE TABLE entries(\
               id INTEGER PRIMARY KEY,\
               val TEXT NOT NULL,\
               tag TEXT DEFAULT 'défaut_東京'\
             );",
        )
        .await
        .map_err(|e| format!("[{}] CREATE TABLE entries failed: {e}", enc.label))?;
        conn.execute("CREATE INDEX idx_bin ON entries(val COLLATE BINARY);")
            .await
            .map_err(|e| format!("[{}] CREATE INDEX idx_bin failed: {e}", enc.label))?;
        conn.execute("CREATE INDEX idx_nc ON entries(val COLLATE NOCASE);")
            .await
            .map_err(|e| format!("[{}] CREATE INDEX idx_nc failed: {e}", enc.label))?;
        conn.execute("CREATE INDEX idx_rt ON entries(val COLLATE RTRIM);")
            .await
            .map_err(|e| format!("[{}] CREATE INDEX idx_rt failed: {e}", enc.label))?;

        for &(id, val, tag) in MIXED_SCRIPT_ROWS.iter().chain(MUTATION_ROWS.iter()) {
            conn.execute_with_params(
                "INSERT INTO entries(id, val, tag) VALUES (?1, ?2, ?3);",
                &[
                    SqliteValue::Integer(id),
                    SqliteValue::Text(val.into()),
                    SqliteValue::Text(tag.into()),
                ],
            )
            .await
            .map_err(|e| format!("[{}] dir_b insert id={id} failed: {e}", enc.label))?;
        }
        conn.execute(
            "INSERT INTO entries(id, val, tag) VALUES \
             (100, 'a' || char(0) || 'b', 'nul-1'), \
             (101, 'a' || char(0) || 'c', 'nul-2');",
        )
        .await
        .map_err(|e| format!("[{}] dir_b embedded-NUL insert failed: {e}", enc.label))?;

        // WITHOUT ROWID table with collated TEXT primary key + secondary index.
        conn.execute(
            "CREATE TABLE wr_items(\
               k TEXT COLLATE NOCASE PRIMARY KEY,\
               v TEXT NOT NULL\
             ) WITHOUT ROWID;",
        )
        .await
        .map_err(|e| format!("[{}] CREATE WITHOUT ROWID failed: {e}", enc.label))?;
        conn.execute("CREATE INDEX idx_wr_v ON wr_items(v COLLATE RTRIM);")
            .await
            .map_err(|e| format!("[{}] CREATE idx_wr_v failed: {e}", enc.label))?;
        for &(k, v) in &[
            ("Café", "東京  "),
            ("Привет", "مرحبا"),
            ("🚀key", "alpha "),
            ("βeta", "gamma"),
        ] {
            conn.execute_with_params(
                "INSERT INTO wr_items(k, v) VALUES (?1, ?2);",
                &[SqliteValue::Text(k.into()), SqliteValue::Text(v.into())],
            )
            .await
            .map_err(|e| format!("[{}] wr_items insert failed: {e}", enc.label))?;
        }

        // In-place VACUUM + VACUUM INTO must both preserve the target encoding.
        conn.execute("VACUUM;")
            .await
            .map_err(|e| format!("[{}] VACUUM failed: {e}", enc.label))?;
        conn.execute_with_params(
            "VACUUM INTO ?1;",
            &[SqliteValue::Text(dir_b_into_str.clone().into())],
        )
        .await
        .map_err(|e| format!("[{}] VACUUM INTO failed: {e}", enc.label))?;

        conn.close()
            .await
            .map_err(|e| format!("[{}] fsqlite close dir_b failed: {e}", enc.label))?;
        Ok::<(), String>(())
    })?;

    verify_live_sqlite3_integrity_and_encoding(&dir_b_db, enc, "dir_b_after_vacuum")?;
    verify_live_sqlite3_integrity_and_encoding(&dir_b_vacuum_into, enc, "dir_b_vacuum_into")?;

    let dir_b_queries: &[&str] = &[
        "SELECT id, hex(CAST(val AS BLOB)), hex(val), octet_length(val), length(val) FROM entries ORDER BY id",
        "SELECT id FROM entries INDEXED BY idx_bin ORDER BY val COLLATE BINARY, id",
        "SELECT id FROM entries INDEXED BY idx_nc ORDER BY val COLLATE NOCASE, id",
        "SELECT id FROM entries INDEXED BY idx_rt ORDER BY val COLLATE RTRIM, id",
        "SELECT k, hex(CAST(v AS BLOB)) FROM wr_items ORDER BY k COLLATE NOCASE",
        "SELECT k, v FROM wr_items INDEXED BY idx_wr_v ORDER BY v COLLATE RTRIM, k COLLATE NOCASE",
    ];
    check_queries_against_oracles(&dir_b_db, dir_b_queries, enc, "dir_b_main")?;
    check_queries_against_oracles(&dir_b_vacuum_into, dir_b_queries, enc, "dir_b_vacuum_into")?;

    eprintln!(
        "AUDIT552_BIDIRECTIONAL encoding={} header_code={} sqlite3_version=\"{}\" status=PASS",
        enc.label, enc.header_code, version
    );
    Ok(())
}

fn run_ddl_constraints_rollback_and_extensions(enc: EncodingCase) -> Result<(), String> {
    let dir = tempfile::tempdir().map_err(|e| format!("tempdir failed: {e}"))?;
    let db_path = dir.path().join(format!("ddl_{}.db", enc.label));
    let db_str = db_path.to_string_lossy().into_owned();

    block_on_result(|| async {
        let conn = Connection::open(&db_str)
            .await
            .map_err(|e| format!("[{}] open ddl db failed: {e}", enc.label))?;

        // 1. BEGIN + PRAGMA encoding + DDL + ROLLBACK must preserve chosen encoding
        //    on the first committed DDL (matches live stock sqlite3).
        conn.execute("BEGIN;")
            .await
            .map_err(|e| format!("[{}] BEGIN before PRAGMA encoding failed: {e}", enc.label))?;
        conn.execute(&format!("PRAGMA encoding = '{}';", enc.pragma_name))
            .await
            .map_err(|e| format!("[{}] PRAGMA encoding in txn failed: {e}", enc.label))?;
        conn.execute("CREATE TABLE rolled_back_t(x TEXT);")
            .await
            .map_err(|e| format!("[{}] rolled-back CREATE TABLE failed: {e}", enc.label))?;
        conn.execute("ROLLBACK;")
            .await
            .map_err(|e| format!("[{}] ROLLBACK after PRAGMA encoding failed: {e}", enc.label))?;
        let enc_after_rb = conn
            .query("PRAGMA encoding;")
            .await
            .map_err(|e| format!("[{}] PRAGMA encoding after ROLLBACK failed: {e}", enc.label))?;
        if enc_after_rb.len() != 1
            || enc_after_rb[0].values()[0] != SqliteValue::Text(enc.pragma_name.into())
        {
            return Err(format!(
                "[{}] PRAGMA encoding after ROLLBACK expected {}, got {:?}",
                enc.label, enc.pragma_name, enc_after_rb
            ));
        }

        // 2. Table with PRIMARY KEY, UNIQUE (BINARY/NOCASE/RTRIM), CHECK, NOT NULL, DEFAULT.
        conn.execute(
            "CREATE TABLE items(\
               id INTEGER PRIMARY KEY,\
               code TEXT NOT NULL UNIQUE COLLATE NOCASE,\
               trim_key TEXT UNIQUE COLLATE RTRIM,\
               label TEXT NOT NULL DEFAULT 'défaut_日本語' CHECK (length(label) > 0 AND label != 'forbidden_ü')\
             );",
        )
        .await
        .map_err(|e| format!("[{}] CREATE TABLE items failed: {e}", enc.label))?;
        conn.execute("CREATE INDEX idx_items_label ON items(label);")
            .await
            .map_err(|e| format!("[{}] CREATE INDEX idx_items_label failed: {e}", enc.label))?;

        // Valid inserts via prepared statements with bound parameters.
        let ins_stmt = conn
            .prepare("INSERT INTO items(id, code, trim_key, label) VALUES (?1, ?2, ?3, ?4);")
            .await
            .map_err(|e| format!("[{}] prepare INSERT failed: {e}", enc.label))?;
        ins_stmt
            .execute_with_params(&[
                SqliteValue::Integer(1),
                SqliteValue::Text("Abc_café".into()),
                SqliteValue::Text("k1".into()),
                SqliteValue::Text("Привет_🚀".into()),
            ])
            .await
            .map_err(|e| format!("[{}] prepared insert 1 failed: {e}", enc.label))?;
        ins_stmt
            .execute_with_params(&[
                SqliteValue::Integer(2),
                SqliteValue::Text("xyz_東京".into()),
                SqliteValue::Text("k2".into()),
                SqliteValue::Text("مرحبا".into()),
            ])
            .await
            .map_err(|e| format!("[{}] prepared insert 2 failed: {e}", enc.label))?;
        // Default label path.
        conn.execute("INSERT INTO items(id, code, trim_key) VALUES (3, 'def_key', 'k3');")
            .await
            .map_err(|e| format!("[{}] DEFAULT insert failed: {e}", enc.label))?;

        // Constraint rejections: NOCASE UNIQUE, RTRIM UNIQUE, PRIMARY KEY, NOT NULL, CHECK.
        for (case_name, bad_sql) in [
            (
                "nocase_unique",
                "INSERT INTO items(id, code, trim_key, label) VALUES (10, 'ABC_café', 'k10', 'ok');",
            ),
            (
                "rtrim_unique",
                "INSERT INTO items(id, code, trim_key, label) VALUES (11, 'fresh_11', 'k1   ', 'ok');",
            ),
            (
                "primary_key",
                "INSERT INTO items(id, code, trim_key, label) VALUES (1, 'fresh_pk', 'k12', 'ok');",
            ),
            (
                "not_null",
                "INSERT INTO items(id, code, trim_key, label) VALUES (13, NULL, 'k13', 'ok');",
            ),
            (
                "check_empty",
                "INSERT INTO items(id, code, trim_key, label) VALUES (14, 'fresh_14', 'k14', '');",
            ),
            (
                "check_unicode",
                "INSERT INTO items(id, code, trim_key, label) VALUES (15, 'fresh_15', 'k15', 'forbidden_ü');",
            ),
        ] {
            if conn.execute(bad_sql).await.is_ok() {
                return Err(format!(
                    "[{}] constraint `{case_name}` should have rejected `{bad_sql}`",
                    enc.label
                ));
            }
        }

        // 3. Explicit ROLLBACK must completely revert DML & DDL inside the transaction.
        conn.execute("BEGIN;")
            .await
            .map_err(|e| format!("[{}] BEGIN for rollback test failed: {e}", enc.label))?;
        conn.execute("INSERT INTO items(id, code, trim_key, label) VALUES (99, 'temp_99', 'k99', 'временный');")
            .await
            .map_err(|e| format!("[{}] txn insert before rollback failed: {e}", enc.label))?;
        conn.execute("UPDATE items SET label = 'mutated_before_rb' WHERE id = 1;")
            .await
            .map_err(|e| format!("[{}] txn update before rollback failed: {e}", enc.label))?;
        conn.execute("CREATE TABLE ephemeral_tbl(a TEXT);")
            .await
            .map_err(|e| format!("[{}] txn DDL before rollback failed: {e}", enc.label))?;
        conn.execute("ROLLBACK;")
            .await
            .map_err(|e| format!("[{}] explicit ROLLBACK failed: {e}", enc.label))?;

        let post_rb = conn
            .query("SELECT id, label FROM items ORDER BY id;")
            .await
            .map_err(|e| format!("[{}] query post-ROLLBACK failed: {e}", enc.label))?;
        if post_rb.len() != 3 || post_rb[0].values()[1] != SqliteValue::Text("Привет_🚀".into())
        {
            return Err(format!(
                "[{}] explicit ROLLBACK did not restore prior state: {post_rb:?}",
                enc.label
            ));
        }

        // 4. ALTER TABLE lifecycle: ADD COLUMN, RENAME COLUMN, DROP COLUMN, RENAME TO, DROP INDEX/TABLE.
        conn.execute("ALTER TABLE items ADD COLUMN note TEXT DEFAULT 'заметка_🌟';")
            .await
            .map_err(|e| format!("[{}] ALTER ADD COLUMN failed: {e}", enc.label))?;
        conn.execute("UPDATE items SET note = 'edited_東京' WHERE id = 2;")
            .await
            .map_err(|e| format!("[{}] UPDATE added column failed: {e}", enc.label))?;
        conn.execute("ALTER TABLE items RENAME COLUMN note TO remark;")
            .await
            .map_err(|e| format!("[{}] ALTER RENAME COLUMN failed: {e}", enc.label))?;
        conn.execute("ALTER TABLE items ADD COLUMN scratch TEXT DEFAULT 'tmp';")
            .await
            .map_err(|e| format!("[{}] ALTER ADD scratch failed: {e}", enc.label))?;
        conn.execute("ALTER TABLE items DROP COLUMN scratch;")
            .await
            .map_err(|e| format!("[{}] ALTER DROP COLUMN failed: {e}", enc.label))?;
        conn.execute("ALTER TABLE items RENAME TO items_v2;")
            .await
            .map_err(|e| format!("[{}] ALTER RENAME TO failed: {e}", enc.label))?;
        conn.execute("DROP INDEX idx_items_label;")
            .await
            .map_err(|e| format!("[{}] DROP INDEX failed: {e}", enc.label))?;
        conn.execute("CREATE TABLE temp_drop(a TEXT);")
            .await
            .map_err(|e| format!("[{}] CREATE temp_drop failed: {e}", enc.label))?;
        conn.execute("INSERT INTO temp_drop VALUES ('bye_👋');")
            .await
            .map_err(|e| format!("[{}] INSERT temp_drop failed: {e}", enc.label))?;
        conn.execute("DROP TABLE temp_drop;")
            .await
            .map_err(|e| format!("[{}] DROP TABLE temp_drop failed: {e}", enc.label))?;

        // 5. WITHOUT ROWID table with collated DESC PK + ALTER TABLE DROP COLUMN
        //    (verifies PK collation/direction/encoding preservation during rewrite).
        conn.execute(
            "CREATE TABLE wr_drop(\
               pk TEXT COLLATE NOCASE,\
               extra TEXT,\
               val TEXT NOT NULL,\
               PRIMARY KEY(pk DESC)\
             ) WITHOUT ROWID;",
        )
        .await
        .map_err(|e| format!("[{}] CREATE wr_drop failed: {e}", enc.label))?;
        for &(pk, extra, val) in &[
            ("alpha", "e1", "東京"),
            ("Beta", "e2", "café"),
            ("gamma", "e3", "🚀"),
            ("Ā_key", "e4", "مرحبا"),
            ("Привет", "e5", "Über"),
        ] {
            conn.execute_with_params(
                "INSERT INTO wr_drop(pk, extra, val) VALUES (?1, ?2, ?3);",
                &[
                    SqliteValue::Text(pk.into()),
                    SqliteValue::Text(extra.into()),
                    SqliteValue::Text(val.into()),
                ],
            )
            .await
            .map_err(|e| format!("[{}] INSERT wr_drop failed: {e}", enc.label))?;
        }
        conn.execute("ALTER TABLE wr_drop DROP COLUMN extra;")
            .await
            .map_err(|e| format!("[{}] ALTER wr_drop DROP COLUMN failed: {e}", enc.label))?;

        // 6. FTS5 + R-Tree virtual tables created & mutated directly in FrankenSQLite.
        conn.execute("CREATE VIRTUAL TABLE docs USING fts5(title, body);")
            .await
            .map_err(|e| format!("[{}] CREATE FTS5 failed: {e}", enc.label))?;
        conn.execute("INSERT INTO docs(title, body) VALUES ('Café Zürich', '東京 tower rocket 🚀'), ('Привет', 'مرحبا lake shore');")
            .await
            .map_err(|e| format!("[{}] INSERT FTS5 failed: {e}", enc.label))?;
        conn.execute("UPDATE docs SET body = 'updated 東京 skyline 🚀' WHERE rowid = 1;")
            .await
            .map_err(|e| format!("[{}] UPDATE FTS5 failed: {e}", enc.label))?;
        conn.execute("CREATE VIRTUAL TABLE boxes USING rtree(id, minX, maxX, minY, maxY);")
            .await
            .map_err(|e| format!("[{}] CREATE RTREE failed: {e}", enc.label))?;
        conn.execute(
            "INSERT INTO boxes VALUES (1, 0.0, 10.5, -2.0, 4.0), (2, 5.0, 15.0, 1.0, 9.0);",
        )
        .await
        .map_err(|e| format!("[{}] INSERT RTREE failed: {e}", enc.label))?;

        conn.close()
            .await
            .map_err(|e| format!("[{}] close ddl db failed: {e}", enc.label))?;
        Ok::<(), String>(())
    })?;

    verify_live_sqlite3_integrity_and_encoding(&db_path, enc, "ddl_constraints_extensions")?;
    // Also verify FTS5 internal integrity check via live stock `sqlite3`.
    run_stock_sqlite3(
        &db_path,
        "INSERT INTO docs(docs) VALUES ('integrity-check');\n",
    )?;

    let queries: &[&str] = &[
        "SELECT id, code, trim_key, label, remark, hex(label) FROM items_v2 ORDER BY id",
        "SELECT pk, val, hex(val) FROM wr_drop ORDER BY pk COLLATE NOCASE DESC",
        "SELECT pk, val FROM wr_drop WHERE pk = 'BETA'",
        "SELECT type, name, tbl_name FROM sqlite_master WHERE name NOT LIKE 'docs_%' AND name NOT LIKE 'boxes_%' ORDER BY type, name",
        "SELECT rowid, title, body FROM docs WHERE docs MATCH 'skyline' ORDER BY rowid",
        "SELECT id, minX, maxX, minY, maxY FROM boxes WHERE minX >= 0.0 ORDER BY id",
    ];
    check_queries_against_oracles(&db_path, queries, enc, "ddl_constraints_extensions")?;

    eprintln!(
        "AUDIT552_DDL_CONSTRAINTS_EXT encoding={} header_code={} status=PASS",
        enc.label, enc.header_code
    );
    Ok(())
}

fn run_interrupted_wal_recovery(enc: EncodingCase) -> Result<(), String> {
    let dir = tempfile::tempdir().map_err(|e| format!("tempdir failed: {e}"))?;

    for &(order_label, wal_first) in &[("enc_then_wal", false), ("wal_then_enc", true)] {
        let live_db = dir
            .path()
            .join(format!("wal_live_{}_{order_label}.db", enc.label));
        let live_str = live_db.to_string_lossy().into_owned();
        let snap_clean_dir = dir
            .path()
            .join(format!("snap_clean_{}_{order_label}", enc.label));
        let snap_torn_dir = dir
            .path()
            .join(format!("snap_torn_{}_{order_label}", enc.label));
        std::fs::create_dir_all(&snap_clean_dir)
            .map_err(|e| format!("create snap_clean_dir failed: {e}"))?;
        std::fs::create_dir_all(&snap_torn_dir)
            .map_err(|e| format!("create snap_torn_dir failed: {e}"))?;

        let (clean_frank_db, clean_stock_db, torn_frank_db, torn_stock_db) = block_on_result(
            || async {
                let conn = Connection::open(&live_str)
                    .await
                    .map_err(|e| format!("[{}][{order_label}] open failed: {e}", enc.label))?;
                if wal_first {
                    conn.execute("PRAGMA journal_mode = WAL;")
                        .await
                        .map_err(|e| format!("[{}][{order_label}] WAL failed: {e}", enc.label))?;
                    conn.execute(&format!("PRAGMA encoding = '{}';", enc.pragma_name))
                        .await
                        .map_err(|e| {
                            format!("[{}][{order_label}] encoding failed: {e}", enc.label)
                        })?;
                } else {
                    conn.execute(&format!("PRAGMA encoding = '{}';", enc.pragma_name))
                        .await
                        .map_err(|e| {
                            format!("[{}][{order_label}] encoding failed: {e}", enc.label)
                        })?;
                    conn.execute("PRAGMA journal_mode = WAL;")
                        .await
                        .map_err(|e| format!("[{}][{order_label}] WAL failed: {e}", enc.label))?;
                }
                conn.execute("PRAGMA wal_autocheckpoint = 0;")
                    .await
                    .map_err(|e| {
                        format!(
                            "[{}][{order_label}] autocheckpoint=0 failed: {e}",
                            enc.label
                        )
                    })?;

                // Commit baseline schema + rows.
                conn.execute(
                    "CREATE TABLE wal_items(\
                       id INTEGER PRIMARY KEY,\
                       name TEXT NOT NULL,\
                       tag TEXT DEFAULT 'wal_défaut_東京'\
                     );",
                )
                .await
                .map_err(|e| format!("[{}][{order_label}] CREATE TABLE failed: {e}", enc.label))?;
                conn.execute("CREATE INDEX idx_wal_name ON wal_items(name COLLATE BINARY);")
                    .await
                    .map_err(|e| {
                        format!(
                            "[{}][{order_label}] CREATE INDEX bin failed: {e}",
                            enc.label
                        )
                    })?;
                conn.execute("CREATE INDEX idx_wal_nc ON wal_items(name COLLATE NOCASE);")
                    .await
                    .map_err(|e| {
                        format!("[{}][{order_label}] CREATE INDEX nc failed: {e}", enc.label)
                    })?;

                for &(id, val, tag) in &MIXED_SCRIPT_ROWS[..10] {
                    conn.execute_with_params(
                        "INSERT INTO wal_items(id, name, tag) VALUES (?1, ?2, ?3);",
                        &[
                            SqliteValue::Integer(id),
                            SqliteValue::Text(val.into()),
                            SqliteValue::Text(tag.into()),
                        ],
                    )
                    .await
                    .map_err(|e| {
                        format!("[{}][{order_label}] baseline insert failed: {e}", enc.label)
                    })?;
                }

                // Checkpoint baseline into main file, then commit further mutations
                // exclusively into the WAL without checkpointing.
                conn.query("PRAGMA wal_checkpoint(TRUNCATE);")
                    .await
                    .map_err(|e| {
                        format!(
                            "[{}][{order_label}] baseline checkpoint failed: {e}",
                            enc.label
                        )
                    })?;

                conn.execute("BEGIN;").await.map_err(|e| {
                    format!("[{}][{order_label}] BEGIN hot-wal failed: {e}", enc.label)
                })?;
                for &(id, val, tag) in &MIXED_SCRIPT_ROWS[10..] {
                    conn.execute_with_params(
                        "INSERT INTO wal_items(id, name, tag) VALUES (?1, ?2, ?3);",
                        &[
                            SqliteValue::Integer(id),
                            SqliteValue::Text(val.into()),
                            SqliteValue::Text(tag.into()),
                        ],
                    )
                    .await
                    .map_err(|e| {
                        format!("[{}][{order_label}] hot-wal insert failed: {e}", enc.label)
                    })?;
                }
                conn.execute("INSERT INTO wal_items(id, name, tag) VALUES (100, 'n' || char(0) || 'ul', 'wal-nul');")
                    .await
                    .map_err(|e| format!("[{}][{order_label}] hot-wal NUL insert failed: {e}", enc.label))?;
                conn.execute("UPDATE wal_items SET tag = 'hot_wal_مرحبا_🚀' WHERE id = 6;")
                    .await
                    .map_err(|e| {
                        format!("[{}][{order_label}] hot-wal update failed: {e}", enc.label)
                    })?;
                conn.execute("COMMIT;").await.map_err(|e| {
                    format!("[{}][{order_label}] COMMIT hot-wal failed: {e}", enc.label)
                })?;

                // Verify live `-wal` file exists and is non-empty before taking crash snapshots.
                let live_wal = PathBuf::from(format!("{}-wal", live_db.display()));
                let wal_len = std::fs::metadata(&live_wal)
                    .map_err(|e| format!("[{}][{order_label}] live -wal missing: {e}", enc.label))?
                    .len();
                if wal_len <= 32 {
                    return Err(format!(
                        "[{}][{order_label}] expected non-empty uncheckpointed -wal (>32 bytes), got {wal_len}",
                        enc.label
                    ));
                }

                // Snapshot A: uncheckpointed hot-WAL crash copy (drop -shm so recovery rebuilds it).
                let clean_frank = copy_db_and_sidecars(&live_db, &snap_clean_dir, "frank")?;
                let clean_stock = copy_db_and_sidecars(&live_db, &snap_clean_dir, "stock")?;

                // Snapshot B: append a torn/corrupt trailing WAL frame (bad checksum) to simulate
                // an interrupted mid-commit write after the last durable commit.
                let torn_frank = copy_db_and_sidecars(&live_db, &snap_torn_dir, "frank")?;
                let torn_stock = copy_db_and_sidecars(&live_db, &snap_torn_dir, "stock")?;
                for torn_db in [&torn_frank, &torn_stock] {
                    let torn_wal = PathBuf::from(format!("{}-wal", torn_db.display()));
                    let mut wal_bytes = std::fs::read(&torn_wal)
                        .map_err(|e| format!("read torn wal failed: {e}"))?;
                    // Append a partial/corrupt 100-byte torn frame tail.
                    wal_bytes.extend_from_slice(&[0xDE, 0xAD, 0xBE, 0xEF].repeat(25));
                    std::fs::write(&torn_wal, &wal_bytes)
                        .map_err(|e| format!("write torn wal failed: {e}"))?;
                }

                conn.close().await.map_err(|e| {
                    format!(
                        "[{}][{order_label}] close live wal db failed: {e}",
                        enc.label
                    )
                })?;
                Ok::<_, String>((clean_frank, clean_stock, torn_frank, torn_stock))
            },
        )?;

        let wal_queries: &[&str] = &[
            "SELECT id, hex(CAST(name AS BLOB)), hex(name), octet_length(name), hex(tag) FROM wal_items ORDER BY id",
            "SELECT id FROM wal_items INDEXED BY idx_wal_name ORDER BY name COLLATE BINARY, id",
            "SELECT id FROM wal_items INDEXED BY idx_wal_nc ORDER BY name COLLATE NOCASE, id",
            "SELECT id FROM wal_items WHERE name = 'مرحبا بالعالم'",
            "SELECT id FROM wal_items WHERE name = '🚀 rocket'",
        ];

        for (snap_kind, frank_db, stock_db) in [
            ("uncheckpointed_hot_wal", clean_frank_db, clean_stock_db),
            ("torn_tail_interrupted_wal", torn_frank_db, torn_stock_db),
        ] {
            // Independently recover `frank_db` in FrankenSQLite (plus perform one more commit
            // + checkpoint to prove post-recovery writability!) and `stock_db` in live sqlite3.
            let frank_str = frank_db.to_string_lossy().into_owned();
            block_on_result(|| async {
                let recovered = Connection::open(&frank_str).await.map_err(|e| {
                    format!(
                        "[{}][{order_label}][{snap_kind}] fsqlite recovery open failed: {e}",
                        enc.label
                    )
                })?;
                let enc_out = recovered.query("PRAGMA encoding;").await.map_err(|e| {
                    format!(
                        "[{}][{order_label}][{snap_kind}] PRAGMA encoding failed: {e}",
                        enc.label
                    )
                })?;
                if enc_out.len() != 1
                    || enc_out[0].values()[0] != SqliteValue::Text(enc.pragma_name.into())
                {
                    return Err(format!(
                        "[{}][{order_label}][{snap_kind}] recovered PRAGMA encoding mismatch: {enc_out:?}",
                        enc.label
                    ));
                }
                for &sql in wal_queries {
                    let frank_rows = frank_query_tagged(&recovered, sql).await?;
                    let stock_rows = rusqlite_query_tagged(&stock_db, sql)?;
                    if frank_rows != stock_rows {
                        return Err(format!(
                            "[{}][{order_label}][{snap_kind}] post-recovery divergence on `{sql}`:\n  frank={frank_rows:?}\n  stock={stock_rows:?}",
                            enc.label
                        ));
                    }
                }
                // Post-recovery write + checkpoint must keep the encoding intact.
                recovered
                    .execute("INSERT INTO wal_items(id, name, tag) VALUES (500, 'post_recovery_東京_🎉', 'after-wal');")
                    .await
                    .map_err(|e| format!("[{}][{order_label}][{snap_kind}] post-recovery insert failed: {e}", enc.label))?;
                recovered
                    .query("PRAGMA wal_checkpoint(TRUNCATE);")
                    .await
                    .map_err(|e| {
                        format!(
                            "[{}][{order_label}][{snap_kind}] post-recovery checkpoint failed: {e}",
                            enc.label
                        )
                    })?;
                recovered.close().await.map_err(|e| {
                    format!(
                        "[{}][{order_label}][{snap_kind}] close recovered db failed: {e}",
                        enc.label
                    )
                })?;
                Ok::<(), String>(())
            })?;

            // Live `sqlite3` validates the recovered & further-mutated FrankenSQLite DB.
            verify_live_sqlite3_integrity_and_encoding(
                &frank_db,
                enc,
                &format!("{order_label}_{snap_kind}_post_recovery"),
            )?;
            let post_row = run_stock_sqlite3(
                &frank_db,
                "SELECT id, name, hex(name) FROM wal_items WHERE id = 500;\n",
            )?;
            if !post_row.contains("post_recovery_東京_🎉") {
                return Err(format!(
                    "[{}][{order_label}][{snap_kind}] live sqlite3 missing post-recovery row: {post_row:?}",
                    enc.label
                ));
            }
        }
    }

    eprintln!(
        "AUDIT552_WAL_RECOVERY encoding={} header_code={} status=PASS",
        enc.label, enc.header_code
    );
    Ok(())
}

fn run_fail_closed_and_readonly_preserves_bytes(enc: EncodingCase) -> Result<(), String> {
    let dir = tempfile::tempdir().map_err(|e| format!("tempdir failed: {e}"))?;
    let db_path = dir.path().join(format!("ro_{}.db", enc.label));

    // Seed with live stock `sqlite3`.
    run_stock_sqlite3(
        &db_path,
        &format!(
            "PRAGMA encoding = '{}';\n\
             CREATE TABLE locked(id INTEGER PRIMARY KEY, body TEXT NOT NULL);\n\
             CREATE INDEX idx_locked_body ON locked(body);\n\
             INSERT INTO locked VALUES (1, 'café'), (2, '東京'), (3, '🚀');\n",
            enc.pragma_name
        ),
    )?;
    let original_sha = sha256_file(&db_path)?;
    let db_str = db_path.to_string_lossy().into_owned();

    // 1. Explicit READONLY open (`OpenFlags::SQLITE_OPEN_READ_ONLY`) reads cleanly,
    //    rejects every mutation, and leaves the file byte-for-byte unchanged.
    block_on_result(|| async {
        let ro = open_with_flags(&db_str, OpenFlags::SQLITE_OPEN_READ_ONLY)
            .await
            .map_err(|e| format!("[{}] SQLITE_OPEN_READ_ONLY open failed: {e}", enc.label))?;
        let rows = ro
            .query("SELECT id, body FROM locked ORDER BY id;")
            .await
            .map_err(|e| format!("[{}] readonly SELECT failed: {e}", enc.label))?;
        if rows.len() != 3 || rows[2].values()[1] != SqliteValue::Text("🚀".into()) {
            return Err(format!(
                "[{}] readonly SELECT mismatch: {rows:?}",
                enc.label
            ));
        }
        for sql in [
            "INSERT INTO locked VALUES (4, 'nope');",
            "UPDATE locked SET body = 'nope' WHERE id = 1;",
            "DELETE FROM locked WHERE id = 1;",
            "CREATE TABLE forbidden(a TEXT);",
            "ALTER TABLE locked ADD COLUMN x TEXT;",
            "DROP TABLE locked;",
            "VACUUM;",
        ] {
            if ro.execute(sql).await.is_ok() {
                return Err(format!("[{}] readonly open must refuse `{sql}`", enc.label));
            }
        }
        ro.close()
            .await
            .map_err(|e| format!("[{}] readonly close failed: {e}", enc.label))?;
        Ok::<(), String>(())
    })?;
    if sha256_file(&db_path)? != original_sha {
        return Err(format!(
            "[{}] SQLITE_OPEN_READ_ONLY mutated file bytes!",
            enc.label
        ));
    }

    // 2. `PRAGMA query_only = ON` on populated DB refuses mutations and invalid encoding
    //    spellings while leaving the file byte-for-byte unchanged.
    block_on_result(|| async {
        let conn = Connection::open(&db_str)
            .await
            .map_err(|e| format!("[{}] query_only open failed: {e}", enc.label))?;
        conn.execute("PRAGMA query_only = ON;")
            .await
            .map_err(|e| format!("[{}] PRAGMA query_only=ON failed: {e}", enc.label))?;
        // Valid encoding change on non-empty DB is a no-op; invalid spelling errors.
        conn.execute("PRAGMA encoding = 'UTF-8';")
            .await
            .map_err(|e| format!("[{}] non-empty PRAGMA encoding noop failed: {e}", enc.label))?;
        for bad_enc in ["PRAGMA encoding = 'UTF-32';", "PRAGMA encoding = 5;"] {
            if conn.execute(bad_enc).await.is_ok() {
                return Err(format!("[{}] `{bad_enc}` must be rejected", enc.label));
            }
        }
        for sql in [
            "INSERT INTO locked VALUES (5, 'blocked');",
            "CREATE TABLE blocked_tbl(a TEXT);",
            "DROP TABLE locked;",
        ] {
            if conn.execute(sql).await.is_ok() {
                return Err(format!("[{}] query_only=ON must refuse `{sql}`", enc.label));
            }
        }
        conn.close()
            .await
            .map_err(|e| format!("[{}] query_only close failed: {e}", enc.label))?;
        Ok::<(), String>(())
    })?;
    if sha256_file(&db_path)? != original_sha {
        return Err(format!(
            "[{}] PRAGMA query_only=ON mutated populated file bytes!",
            enc.label
        ));
    }

    // 3a. Read-only open on a 0-byte empty file: `PRAGMA encoding = '<enc>'`
    //     sets in-memory pending encoding without writing any bytes to disk;
    //     any DDL write fails closed and the 0-byte file remains untouched.
    let empty_ro_path = dir.path().join(format!("empty_ro_{}.db", enc.label));
    std::fs::write(&empty_ro_path, []).map_err(|e| format!("create empty file failed: {e}"))?;
    let empty_ro_before_sha = sha256_file(&empty_ro_path)?;
    let empty_ro_str = empty_ro_path.to_string_lossy().into_owned();
    block_on_result(|| async {
        let conn = open_with_flags(&empty_ro_str, OpenFlags::SQLITE_OPEN_READ_ONLY)
            .await
            .map_err(|e| format!("[{}] open empty_ro failed: {e}", enc.label))?;
        conn.execute(&format!("PRAGMA encoding = '{}';", enc.pragma_name))
            .await
            .map_err(|e| format!("[{}] empty readonly PRAGMA encoding failed: {e}", enc.label))?;
        let got = conn
            .query("PRAGMA encoding;")
            .await
            .map_err(|e| format!("[{}] empty readonly readback failed: {e}", enc.label))?;
        if got.len() != 1 || got[0].values()[0] != SqliteValue::Text(enc.pragma_name.into()) {
            return Err(format!(
                "[{}] empty readonly PRAGMA encoding readback mismatch: {got:?}",
                enc.label
            ));
        }
        if conn.execute("CREATE TABLE nope(a TEXT);").await.is_ok() {
            return Err(format!(
                "[{}] empty readonly CREATE TABLE must be rejected",
                enc.label
            ));
        }
        conn.close()
            .await
            .map_err(|e| format!("[{}] close empty_ro failed: {e}", enc.label))?;
        Ok::<(), String>(())
    })?;
    if sha256_file(&empty_ro_path)? != empty_ro_before_sha {
        return Err(format!(
            "[{}] readonly open on 0-byte DB wrote bytes to disk!",
            enc.label
        ));
    }

    // 3b. `PRAGMA query_only = ON` on an empty initialized DB: `PRAGMA encoding`
    //     sets in-memory pending encoding without writing bytes to disk, and
    //     subsequent DDL fails closed leaving the DB file byte-for-byte identical.
    let empty_qo_path = dir.path().join(format!("empty_qo_{}.db", enc.label));
    let empty_qo_str = empty_qo_path.to_string_lossy().into_owned();
    block_on_result(|| async {
        let init = Connection::open(&empty_qo_str)
            .await
            .map_err(|e| format!("[{}] init empty_qo failed: {e}", enc.label))?;
        init.close()
            .await
            .map_err(|e| format!("[{}] close init empty_qo failed: {e}", enc.label))?;
        Ok::<(), String>(())
    })?;
    let empty_qo_before_sha = sha256_file(&empty_qo_path)?;
    block_on_result(|| async {
        let conn = Connection::open(&empty_qo_str)
            .await
            .map_err(|e| format!("[{}] open empty_qo failed: {e}", enc.label))?;
        conn.execute("PRAGMA query_only = ON;")
            .await
            .map_err(|e| format!("[{}] empty query_only=ON failed: {e}", enc.label))?;
        conn.execute(&format!("PRAGMA encoding = '{}';", enc.pragma_name))
            .await
            .map_err(|e| {
                format!(
                    "[{}] empty query_only PRAGMA encoding failed: {e}",
                    enc.label
                )
            })?;
        let got = conn
            .query("PRAGMA encoding;")
            .await
            .map_err(|e| format!("[{}] empty query_only readback failed: {e}", enc.label))?;
        if got.len() != 1 || got[0].values()[0] != SqliteValue::Text(enc.pragma_name.into()) {
            return Err(format!(
                "[{}] empty query_only PRAGMA encoding readback mismatch: {got:?}",
                enc.label
            ));
        }
        if conn.execute("CREATE TABLE nope(a TEXT);").await.is_ok() {
            return Err(format!(
                "[{}] empty query_only CREATE TABLE must be rejected",
                enc.label
            ));
        }
        conn.close()
            .await
            .map_err(|e| format!("[{}] close empty_qo failed: {e}", enc.label))?;
        Ok::<(), String>(())
    })?;
    if sha256_file(&empty_qo_path)? != empty_qo_before_sha {
        return Err(format!(
            "[{}] query_only=ON on empty DB wrote bytes to disk!",
            enc.label
        ));
    }

    // 4. Cross-encoding ATTACH refusal leaves both main and target byte-identical.
    let other_enc = match enc.header_code {
        2 => UTF16BE,
        3 => UTF8,
        _ => UTF16LE,
    };
    let other_path = dir.path().join(format!("other_{}.db", other_enc.label));
    run_stock_sqlite3(
        &other_path,
        &format!(
            "PRAGMA encoding = '{}'; CREATE TABLE other_t(x TEXT); INSERT INTO other_t VALUES ('hi');\n",
            other_enc.pragma_name
        ),
    )?;
    let other_sha = sha256_file(&other_path)?;
    let other_str = other_path.to_string_lossy().into_owned();
    block_on_result(|| async {
        let main_conn = Connection::open(&db_str)
            .await
            .map_err(|e| format!("[{}] open main for cross-attach failed: {e}", enc.label))?;
        let attach_res = main_conn
            .execute(&format!(
                "ATTACH '{}' AS foreign_aux;",
                other_str.replace('\'', "''")
            ))
            .await;
        match attach_res {
            Ok(_) => {
                return Err(format!(
                    "[{}] cross-encoding ATTACH of {} must be rejected",
                    enc.label, other_enc.label
                ));
            }
            Err(err) => {
                if !err
                    .to_string()
                    .to_ascii_lowercase()
                    .contains("same text encoding")
                {
                    return Err(format!(
                        "[{}] cross-encoding ATTACH gave unexpected error: {err}",
                        enc.label
                    ));
                }
            }
        }
        main_conn
            .close()
            .await
            .map_err(|e| format!("[{}] close main after cross-attach failed: {e}", enc.label))?;
        Ok::<(), String>(())
    })?;
    if sha256_file(&db_path)? != original_sha || sha256_file(&other_path)? != other_sha {
        return Err(format!(
            "[{}] rejected cross-encoding ATTACH modified database files!",
            enc.label
        ));
    }

    // 5. Unsupported writable operation on a caller-provided custom VFS (`VACUUM` on
    //    custom VFS) fails closed while preserving committed encoded data intact.
    block_on_result(|| async {
        let vfs = Arc::new(MemoryVfs::new());
        let conn = Connection::open_with_vfs("virtual-enc-test.db", Arc::clone(&vfs))
            .await
            .map_err(|e| format!("[{}] open_with_vfs failed: {e}", enc.label))?;
        conn.execute(&format!("PRAGMA encoding = '{}';", enc.pragma_name))
            .await
            .map_err(|e| format!("[{}] custom VFS PRAGMA encoding failed: {e}", enc.label))?;
        conn.execute("CREATE TABLE vt(id INTEGER PRIMARY KEY, s TEXT);")
            .await
            .map_err(|e| format!("[{}] custom VFS CREATE TABLE failed: {e}", enc.label))?;
        conn.execute("INSERT INTO vt VALUES (1, 'café_東京_🚀');")
            .await
            .map_err(|e| format!("[{}] custom VFS INSERT failed: {e}", enc.label))?;
        // VACUUM is unsupported on a custom non-host VFS and must fail closed cleanly.
        if conn.execute("VACUUM;").await.is_ok() {
            return Err(format!(
                "[{}] VACUUM on custom VFS should fail closed as unsupported",
                enc.label
            ));
        }
        let rows = conn
            .query("SELECT s, hex(s) FROM vt WHERE id = 1;")
            .await
            .map_err(|e| format!("[{}] custom VFS post-refusal SELECT failed: {e}", enc.label))?;
        if rows.len() != 1 || rows[0].values()[0] != SqliteValue::Text("café_東京_🚀".into()) {
            return Err(format!(
                "[{}] custom VFS row damaged after refused VACUUM: {rows:?}",
                enc.label
            ));
        }
        conn.close()
            .await
            .map_err(|e| format!("[{}] custom VFS close failed: {e}", enc.label))?;
        Ok::<(), String>(())
    })?;

    eprintln!(
        "AUDIT552_FAIL_CLOSED encoding={} header_code={} status=PASS",
        enc.label, enc.header_code
    );
    Ok(())
}

// ── UTF-16le test suite (separate counts & receipts) ─────────────────────────

#[test]
fn utf16le_bidirectional_scripts_indexes_and_byte_encoding() -> Result<(), String> {
    run_bidirectional_scripts_indexes_and_byte_encoding(UTF16LE)
}

#[test]
fn utf16le_ddl_constraints_rollback_and_extensions() -> Result<(), String> {
    run_ddl_constraints_rollback_and_extensions(UTF16LE)
}

#[test]
fn utf16le_interrupted_wal_recovery_oracle() -> Result<(), String> {
    run_interrupted_wal_recovery(UTF16LE)
}

#[test]
fn utf16le_fail_closed_and_readonly_preserves_bytes() -> Result<(), String> {
    run_fail_closed_and_readonly_preserves_bytes(UTF16LE)
}

// ── UTF-16be test suite (separate counts & receipts) ─────────────────────────

#[test]
fn utf16be_bidirectional_scripts_indexes_and_byte_encoding() -> Result<(), String> {
    run_bidirectional_scripts_indexes_and_byte_encoding(UTF16BE)
}

#[test]
fn utf16be_ddl_constraints_rollback_and_extensions() -> Result<(), String> {
    run_ddl_constraints_rollback_and_extensions(UTF16BE)
}

#[test]
fn utf16be_interrupted_wal_recovery_oracle() -> Result<(), String> {
    run_interrupted_wal_recovery(UTF16BE)
}

#[test]
fn utf16be_fail_closed_and_readonly_preserves_bytes() -> Result<(), String> {
    run_fail_closed_and_readonly_preserves_bytes(UTF16BE)
}

// ── UTF-8 control suite (separate counts & receipts) ─────────────────────────

#[test]
fn utf8_bidirectional_scripts_indexes_and_byte_encoding() -> Result<(), String> {
    run_bidirectional_scripts_indexes_and_byte_encoding(UTF8)
}

#[test]
fn utf8_ddl_constraints_rollback_and_extensions() -> Result<(), String> {
    run_ddl_constraints_rollback_and_extensions(UTF8)
}

#[test]
fn utf8_interrupted_wal_recovery_oracle() -> Result<(), String> {
    run_interrupted_wal_recovery(UTF8)
}

#[test]
fn utf8_fail_closed_and_readonly_preserves_bytes() -> Result<(), String> {
    run_fail_closed_and_readonly_preserves_bytes(UTF8)
}

// ── Invalid / unrecognized encoding header negative guard ────────────────────

#[test]
fn corrupt_unknown_encoding_header_fails_closed_byte_identical() -> Result<(), String> {
    let dir = tempfile::tempdir().map_err(|e| format!("tempdir failed: {e}"))?;
    for bad_code in [4_u32, 99_u32] {
        let db_path = dir.path().join(format!("bad_enc_{bad_code}.db"));
        run_stock_sqlite3(
            &db_path,
            "CREATE TABLE t(a TEXT); INSERT INTO t VALUES ('seed');\n",
        )?;
        let mut bytes = std::fs::read(&db_path).map_err(|e| format!("read seed db failed: {e}"))?;
        bytes[56..60].copy_from_slice(&bad_code.to_be_bytes());
        std::fs::write(&db_path, &bytes).map_err(|e| format!("write bad header failed: {e}"))?;
        let before_sha = sha256_file(&db_path)?;
        let db_str = db_path.to_string_lossy().into_owned();

        let opened = block_on_result(|| async { Ok(Connection::open(&db_str).await.is_ok()) })?;
        if opened {
            return Err(format!(
                "invalid header encoding code {bad_code} must fail closed on open"
            ));
        }
        if sha256_file(&db_path)? != before_sha {
            return Err(format!(
                "refused invalid encoding header {bad_code} mutated file bytes!"
            ));
        }
    }
    eprintln!("AUDIT552_INVALID_HEADER_GUARD codes=[4,99] status=PASS");
    Ok(())
}
