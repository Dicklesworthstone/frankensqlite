//! End-to-end acceptance suite and planted negative controls for compatibility
//! page-level encryption (`PRAGMA key`, `PRAGMA rekey`, O(1) KEK re-wrap,
//! WAL/rollback/checkpoint/MVCC composition) — `bd-1vwiy.1` / `bd-1vwiy.2`.

#![cfg(all(not(target_arch = "wasm32"), feature = "native"))]

use std::fs;
use std::path::{Path, PathBuf};

use fsqlite_core::connection::Connection;
use fsqlite_error::FrankenError;
use fsqlite_pager::{
    Argon2Params, ENCRYPTION_RESERVED_BYTES, KeyEnvelope, key_envelope_path_for_db,
};
use fsqlite_types::cx::{CancelReason, Cx};
use fsqlite_types::value::SqliteValue;
use tempfile::tempdir;

fn run_async<F: std::future::Future<Output = ()>>(fut: F) {
    asupersync::test_utils::run_test(|| fut);
}

fn contains_subslice(haystack: &[u8], needle: &[u8]) -> bool {
    !needle.is_empty() && haystack.windows(needle.len()).any(|w| w == needle)
}

fn assert_no_plaintext_on_disk(db_path: &Path, sentinels: &[&[u8]]) {
    let mut files = vec![db_path.to_path_buf(), key_envelope_path_for_db(db_path)];
    for suffix in [
        "-wal",
        "-shm",
        "-journal",
        "-wal-fec",
        "-wal-cert",
        "-wal-cert-head",
    ] {
        let mut s = db_path.as_os_str().to_os_string();
        s.push(suffix);
        files.push(PathBuf::from(s));
    }
    for path in files {
        let Ok(bytes) = fs::read(&path) else {
            continue;
        };
        for sentinel in sentinels {
            assert!(
                !contains_subslice(&bytes, sentinel),
                "plaintext sentinel {:?} leaked into on-disk file {}",
                String::from_utf8_lossy(sentinel),
                path.display()
            );
        }
    }
}

async fn configure_fast_test_argon2(conn: &Connection) {
    conn.execute("PRAGMA fsqlite.cipher_argon2_m_cost = 1024;")
        .await
        .expect("set m_cost");
    conn.execute("PRAGMA fsqlite.cipher_argon2_t_cost = 1;")
        .await
        .expect("set t_cost");
    conn.execute("PRAGMA fsqlite.cipher_argon2_p_cost = 1;")
        .await
        .expect("set p_cost");
}

async fn assert_integrity_ok(conn: &Connection) {
    let rows = conn
        .query("PRAGMA integrity_check;")
        .await
        .expect("integrity_check");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].values(), &[SqliteValue::Text("ok".into())][..]);
}

#[test]
fn test_encrypted_wal_and_rollback_roundtrip_and_zero_plaintext_on_disk() {
    run_async(async {
        let dir = tempdir().expect("tempdir");
        let db_path = dir.path().join("vault_wal.db");
        let db_str = db_path.to_str().expect("utf8 path").to_owned();

        let sentinel_a = "FSQLITE_ENCRYPT_SENTINEL_ALPHA_99887766";
        let sentinel_b = "FSQLITE_ENCRYPT_SENTINEL_BETA_55443322";
        let sentinel_c = "FSQLITE_ROLLBACK_SENTINEL_GAMMA_11223344";

        // 1. Fresh encrypted DB in WAL mode.
        {
            let conn = Connection::open(&db_str).await.expect("open fresh db");
            configure_fast_test_argon2(&conn).await;
            let res = conn
                .query("PRAGMA key = 'alpha-passphrase';")
                .await
                .expect("PRAGMA key on fresh db");
            assert_eq!(res[0].values(), &[SqliteValue::Text("ok".into())][..]);

            conn.execute("CREATE TABLE secret_vault(id INTEGER PRIMARY KEY, secret TEXT NOT NULL);")
                .await
                .expect("create table");
            conn.execute("CREATE INDEX idx_secret_vault_text ON secret_vault(secret);")
                .await
                .expect("create index");
            conn.execute(&format!(
                "INSERT INTO secret_vault(id, secret) VALUES (1, '{sentinel_a}'), (2, '{sentinel_b}');"
            ))
            .await
            .expect("insert encrypted WAL rows");

            // Check on-disk bytes WHILE live WAL frames exist (before checkpoint).
            assert_no_plaintext_on_disk(
                &db_path,
                &[
                    sentinel_a.as_bytes(),
                    sentinel_b.as_bytes(),
                    b"secret_vault",
                    b"alpha-passphrase",
                ],
            );

            let raw_db = fs::read(&db_path).expect("read raw db");
            assert!(raw_db.len() >= 4096);
            assert_ne!(
                &raw_db[..16],
                b"SQLite format 3\0",
                "encrypted DB page 1 must not expose plaintext SQLite magic"
            );

            conn.execute("PRAGMA wal_checkpoint(TRUNCATE);")
                .await
                .expect("checkpoint encrypted WAL");
            assert_integrity_ok(&conn).await;
            conn.close().await.expect("close");
        }

        // Verify zero plaintext after checkpoint + close.
        assert_no_plaintext_on_disk(
            &db_path,
            &[
                sentinel_a.as_bytes(),
                sentinel_b.as_bytes(),
                b"secret_vault",
                b"alpha-passphrase",
            ],
        );

        // 2. Reopen locked: fail closed without key and with wrong key; unlock with right key.
        {
            let conn = Connection::open(&db_str).await.expect("open locked db");

            let err = conn
                .query("SELECT secret FROM secret_vault;")
                .await
                .expect_err("query while locked must fail closed");
            assert!(
                matches!(err, FrankenError::NotADatabase { .. }),
                "expected NotADatabase while locked, got {err:?}"
            );

            let prep_err = conn
                .prepare("SELECT 1;")
                .await
                .expect_err("prepare while locked must fail closed");
            assert!(matches!(prep_err, FrankenError::NotADatabase { .. }));

            let export_err = conn
                .export_bytes()
                .await
                .expect_err("export_bytes while locked must fail closed");
            assert!(matches!(export_err, FrankenError::NotADatabase { .. }));

            let wrong_key_err = conn
                .query("PRAGMA key = 'wrong-passphrase';")
                .await
                .expect_err("wrong key must fail closed");
            assert!(
                matches!(wrong_key_err, FrankenError::NotADatabase { .. }),
                "expected NotADatabase for wrong key, got {wrong_key_err:?}"
            );

            // Still locked after wrong key.
            let still_locked = conn
                .query("SELECT count(*) FROM secret_vault;")
                .await
                .expect_err("must remain locked after wrong key");
            assert!(matches!(still_locked, FrankenError::NotADatabase { .. }));

            // Unlock with right key.
            conn.query("PRAGMA key = 'alpha-passphrase';")
                .await
                .expect("unlock with correct passphrase");

            let rows = conn
                .query("SELECT id, secret FROM secret_vault ORDER BY id;")
                .await
                .expect("read decrypted rows");
            assert_eq!(rows.len(), 2);
            assert_eq!(
                rows[0].values(),
                &[
                    SqliteValue::Integer(1),
                    SqliteValue::Text(sentinel_a.into())
                ][..]
            );
            assert_eq!(
                rows[1].values(),
                &[
                    SqliteValue::Integer(2),
                    SqliteValue::Text(sentinel_b.into())
                ][..]
            );
            assert_integrity_ok(&conn).await;

            // 3. Switch to rollback journal mode (DELETE) and write more rows.
            conn.execute("PRAGMA journal_mode = DELETE;")
                .await
                .expect("switch encrypted DB to DELETE journal mode");
            conn.execute(&format!(
                "INSERT INTO secret_vault(id, secret) VALUES (3, '{sentinel_c}');"
            ))
            .await
            .expect("insert under encrypted rollback journal");
            assert_integrity_ok(&conn).await;
            conn.close().await.expect("close rollback mode");
        }

        assert_no_plaintext_on_disk(
            &db_path,
            &[
                sentinel_a.as_bytes(),
                sentinel_b.as_bytes(),
                sentinel_c.as_bytes(),
                b"secret_vault",
            ],
        );

        // 4. Reopen encrypted rollback-mode DB and verify all 3 rows.
        {
            let conn = Connection::open(&db_str).await.expect("reopen rollback db");
            conn.query("PRAGMA key = 'alpha-passphrase';")
                .await
                .expect("unlock rollback db");
            let rows = conn
                .query("SELECT id, secret FROM secret_vault ORDER BY id;")
                .await
                .expect("query rollback rows");
            assert_eq!(rows.len(), 3);
            assert_eq!(rows[2].values()[1], SqliteValue::Text(sentinel_c.into()));
            assert_integrity_ok(&conn).await;
            conn.close().await.expect("close");
        }
    });
}

#[test]
fn test_production_default_argon2_params_end_to_end() {
    run_async(async {
        let dir = tempdir().expect("tempdir");
        let db_path = dir.path().join("prod_argon2_defaults.db");
        let db_str = db_path.to_str().expect("utf8 path").to_owned();

        // Do NOT override any cipher_argon2_* pragma: exercises production defaults.
        {
            let conn = Connection::open(&db_str).await.expect("open db");
            conn.query("PRAGMA key = 'production-default-kdf-secret';")
                .await
                .expect("init encrypted db with production Argon2id defaults");
            conn.execute("CREATE TABLE t(x TEXT); INSERT INTO t VALUES ('prod_kdf_ok');")
                .await
                .expect("write row");
            conn.execute("PRAGMA wal_checkpoint(TRUNCATE);")
                .await
                .expect("checkpoint");
            conn.close().await.expect("close");
        }

        let key_bytes = fs::read(key_envelope_path_for_db(&db_path)).expect("read -key sidecar");
        let env = KeyEnvelope::from_bytes(&key_bytes).expect("parse -key envelope");
        assert_eq!(env.argon2_params(), &Argon2Params::default());
        assert_eq!(env.reserved_per_page(), ENCRYPTION_RESERVED_BYTES);

        {
            let conn = Connection::open(&db_str).await.expect("reopen db");
            let bad = conn
                .query("PRAGMA key = 'wrong-prod-secret';")
                .await
                .expect_err("wrong key must fail");
            assert!(matches!(bad, FrankenError::NotADatabase { .. }));

            conn.query("PRAGMA key = 'production-default-kdf-secret';")
                .await
                .expect("unlock with production default KDF");
            let rows = conn.query("SELECT x FROM t;").await.expect("select");
            assert_eq!(rows.len(), 1);
            assert_eq!(
                rows[0].values(),
                &[SqliteValue::Text("prod_kdf_ok".into())][..]
            );
            assert_integrity_ok(&conn).await;
            conn.close().await.expect("close");
        }
    });
}

#[test]
fn test_nonce_freshness_across_rewrites_and_checkpoints() {
    run_async(async {
        let dir = tempdir().expect("tempdir");
        let db_path = dir.path().join("nonce_freshness.db");
        let db_str = db_path.to_str().expect("utf8 path").to_owned();

        let conn = Connection::open(&db_str).await.expect("open");
        configure_fast_test_argon2(&conn).await;
        conn.query("PRAGMA key = 'nonce-test-key';")
            .await
            .expect("key");
        conn.execute("CREATE TABLE kv(k INTEGER PRIMARY KEY, v TEXT);")
            .await
            .expect("create");
        conn.execute("INSERT INTO kv VALUES (1, 'v0');")
            .await
            .expect("insert");
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE);")
            .await
            .expect("ckpt 0");

        let mut seen_nonces = std::collections::HashSet::new();
        for i in 1..=5_u32 {
            conn.execute(&format!("UPDATE kv SET v = 'v{i}' WHERE k = 1;"))
                .await
                .expect("update");
            conn.execute("PRAGMA wal_checkpoint(TRUNCATE);")
                .await
                .expect("ckpt");
            let raw = fs::read(&db_path).expect("read db");
            assert!(raw.len() >= 8192, "expected at least 2 pages");
            // Page 2 holds table `kv`: inspect its 24-byte nonce at [page_size-40..page_size-16].
            let p2 = &raw[4096..8192];
            let mut nonce = [0_u8; 24];
            nonce.copy_from_slice(&p2[4096 - 40..4096 - 16]);
            assert_ne!(nonce, [0_u8; 24], "nonce must not be all zeros");
            assert!(
                seen_nonces.insert(nonce),
                "reused nonce detected on write iteration {i}"
            );
        }
        conn.close().await.expect("close");
    });
}

#[test]
fn test_tamper_resistance_page_key_envelope_and_cross_page_swap() {
    run_async(async {
        let dir = tempdir().expect("tempdir");
        let base_db = dir.path().join("tamper_base.db");
        let base_str = base_db.to_str().expect("utf8 path").to_owned();

        {
            let conn = Connection::open(&base_str).await.expect("open");
            configure_fast_test_argon2(&conn).await;
            conn.query("PRAGMA key = 'tamper-guard-key';")
                .await
                .expect("key");
            conn.execute("PRAGMA journal_mode = DELETE;")
                .await
                .expect("delete mode");
            conn.execute("CREATE TABLE t1(id INTEGER PRIMARY KEY, payload TEXT);")
                .await
                .expect("create t1");
            conn.execute("CREATE TABLE t2(id INTEGER PRIMARY KEY, payload TEXT);")
                .await
                .expect("create t2");
            conn.execute("INSERT INTO t1 VALUES (1, 'table_one_payload');")
                .await
                .expect("insert t1");
            conn.execute("INSERT INTO t2 VALUES (1, 'table_two_payload');")
                .await
                .expect("insert t2");
            conn.close().await.expect("close");
        }

        let base_bytes = fs::read(&base_db).expect("read base db");
        let base_key = fs::read(key_envelope_path_for_db(&base_db)).expect("read base key");
        assert!(
            base_bytes.len() >= 4096 * 3,
            "expected at least 3 pages (page 1 master + page 2 t1 + page 3 t2), got {} bytes",
            base_bytes.len()
        );

        // Negative control A: flip 1 bit in page 2 ciphertext, tag, and nonce.
        for (label, offset) in [
            ("ciphertext", 4096 + 64),
            ("nonce", 4096 + (4096 - 40) + 5),
            ("tag", 4096 + (4096 - 16) + 7),
        ] {
            let tampered_db = dir.path().join(format!("tamper_{label}.db"));
            let mut corrupted = base_bytes.clone();
            corrupted[offset] ^= 0x01;
            fs::write(&tampered_db, &corrupted).expect("write tampered db");
            fs::write(key_envelope_path_for_db(&tampered_db), &base_key).expect("write key");

            // Eager open hydrates table pages on unlock and immediately rejects tampered page 2.
            let eager = Connection::open(tampered_db.to_str().unwrap())
                .await
                .expect("open locked tampered db");
            let eager_err = eager
                .query("PRAGMA key = 'tamper-guard-key';")
                .await
                .expect_err("eager unlock must reject tampered page 2");
            assert!(
                matches!(&eager_err, FrankenError::DatabaseCorrupt { detail } if detail.contains("encrypted page 2")),
                "tampered {label} eager unlock expected DatabaseCorrupt on page 2, got {eager_err:?}"
            );
            let locked_err = eager
                .query("SELECT payload FROM t1;")
                .await
                .expect_err("failed unlock must keep connection locked");
            assert!(matches!(locked_err, FrankenError::NotADatabase { .. }));
            eager.close().await.expect("close eager");

            // Schema-only open unlocks page 1 schema, then rejects tampered page 2 on read.
            let lazy = Connection::open_existing_schema_only(tampered_db.to_str().unwrap())
                .await
                .expect("open schema-only locked tampered db");
            lazy.query("PRAGMA key = 'tamper-guard-key';")
                .await
                .expect("page 1 intact so schema-only unlock succeeds");
            let err = lazy
                .query("SELECT payload FROM t1;")
                .await
                .expect_err("tampered page 2 must fail AEAD authentication on read");
            assert!(
                matches!(&err, FrankenError::DatabaseCorrupt { detail } if detail.contains("encrypted page 2")),
                "tampered {label} expected DatabaseCorrupt on page 2, got {err:?}"
            );
            lazy.close().await.expect("close lazy");
        }

        // Negative control B: cross-page AAD swap attack (copy encrypted page 2 onto page 3).
        {
            let swapped_db = dir.path().join("tamper_swap.db");
            let mut swapped = base_bytes.clone();
            let p2_copy = base_bytes[4096..8192].to_vec();
            swapped[8192..12288].copy_from_slice(&p2_copy);
            fs::write(&swapped_db, &swapped).expect("write swapped db");
            fs::write(key_envelope_path_for_db(&swapped_db), &base_key).expect("write key");

            // Eager open catches cross-page AAD mismatch on page 3 immediately during unlock.
            let eager = Connection::open(swapped_db.to_str().unwrap())
                .await
                .expect("open locked swapped db");
            let eager_err = eager
                .query("PRAGMA key = 'tamper-guard-key';")
                .await
                .expect_err("eager unlock must reject cross-page swap on page 3");
            assert!(
                matches!(&eager_err, FrankenError::DatabaseCorrupt { detail } if detail.contains("encrypted page 3")),
                "cross-page swap eager unlock expected DatabaseCorrupt on page 3, got {eager_err:?}"
            );
            eager.close().await.expect("close eager");

            // Schema-only open unlocks page 1, reads intact page 2 (t1), and rejects swapped page 3 (t2).
            let lazy = Connection::open_existing_schema_only(swapped_db.to_str().unwrap())
                .await
                .expect("open schema-only locked swapped db");
            lazy.query("PRAGMA key = 'tamper-guard-key';")
                .await
                .expect("schema-only unlock swapped db");
            let t1_rows = lazy
                .query("SELECT payload FROM t1;")
                .await
                .expect("intact page 2 remains readable");
            assert_eq!(
                t1_rows[0].values(),
                &[SqliteValue::Text("table_one_payload".into())][..]
            );
            let err = lazy
                .query("SELECT payload FROM t2;")
                .await
                .expect_err("cross-page AAD swap onto page 3 must fail closed");
            assert!(
                matches!(&err, FrankenError::DatabaseCorrupt { detail } if detail.contains("encrypted page 3")),
                "cross-page swap expected DatabaseCorrupt on page 3, got {err:?}"
            );
            lazy.close().await.expect("close lazy");
        }

        // Negative control C: tamper `<db>-key` sidecar digest/header.
        {
            let bad_env_db = dir.path().join("tamper_env.db");
            fs::write(&bad_env_db, &base_bytes).expect("write db");
            let mut bad_key = base_key.clone();
            bad_key[24] ^= 0x80; // flip Argon2 parameter byte inside envelope header
            fs::write(key_envelope_path_for_db(&bad_env_db), &bad_key).expect("write bad key");

            let conn = Connection::open(bad_env_db.to_str().unwrap())
                .await
                .expect("open locked bad-env db");
            let err = conn
                .query("PRAGMA key = 'tamper-guard-key';")
                .await
                .expect_err("tampered -key envelope must fail closed");
            assert!(
                matches!(err, FrankenError::DatabaseCorrupt { .. }),
                "tampered -key expected DatabaseCorrupt, got {err:?}"
            );
            conn.close().await.expect("close");
        }

        // Negative control D: deleted `<db>-key` sidecar must fail closed on open.
        {
            let no_key_db = dir.path().join("missing_key.db");
            fs::write(&no_key_db, &base_bytes).expect("write db without -key");
            let open_res = Connection::open(no_key_db.to_str().unwrap()).await;
            assert!(
                open_res.is_err(),
                "opening ciphertext DB with deleted -key sidecar must fail closed"
            );
        }
    });
}

#[test]
fn test_o1_rekey_preserves_db_bytes_and_database_id_and_invalidates_old_key() {
    run_async(async {
        let dir = tempdir().expect("tempdir");
        let db_path = dir.path().join("o1_rekey.db");
        let db_str = db_path.to_str().expect("utf8 path").to_owned();
        let key_path = key_envelope_path_for_db(&db_path);

        // Populate a multi-page encrypted DB (> 20 pages).
        {
            let conn = Connection::open(&db_str).await.expect("open");
            configure_fast_test_argon2(&conn).await;
            conn.query("PRAGMA key = 'initial-passphrase-1';")
                .await
                .expect("key");
            conn.execute("CREATE TABLE blobs(id INTEGER PRIMARY KEY, body TEXT NOT NULL);")
                .await
                .expect("create");
            conn.execute("BEGIN;").await.expect("begin");
            let payload = "Z".repeat(512);
            for i in 1..=200_i64 {
                conn.execute(&format!(
                    "INSERT INTO blobs(id, body) VALUES ({i}, 'row_{i}_{payload}');"
                ))
                .await
                .expect("insert");
            }
            conn.execute("COMMIT;").await.expect("commit");
            conn.execute("PRAGMA wal_checkpoint(TRUNCATE);")
                .await
                .expect("checkpoint");

            let db_bytes_before = fs::read(&db_path).expect("read db before rekey");
            assert!(
                db_bytes_before.len() >= 20 * 4096,
                "expected multi-page DB (>= 80 KiB), got {} bytes",
                db_bytes_before.len()
            );
            let env_before =
                KeyEnvelope::from_bytes(&fs::read(&key_path).expect("read key before"))
                    .expect("parse key before");

            // Execute O(1) KEK re-wrap via PRAGMA rekey.
            let res = conn
                .query("PRAGMA rekey = 'rotated-passphrase-2';")
                .await
                .expect("PRAGMA rekey");
            assert_eq!(res[0].values(), &[SqliteValue::Text("ok".into())][..]);

            let db_bytes_after = fs::read(&db_path).expect("read db after rekey");
            let env_after = KeyEnvelope::from_bytes(&fs::read(&key_path).expect("read key after"))
                .expect("parse key after");

            // Core O(1) proof: ZERO data pages touched on disk!
            assert_eq!(
                db_bytes_before, db_bytes_after,
                "O(1) PRAGMA rekey must NOT rewrite any main-DB page bytes"
            );
            assert_eq!(
                env_before.database_id(),
                env_after.database_id(),
                "O(1) rekey must preserve DatabaseId so existing page AAD stays valid"
            );
            assert_ne!(
                env_before.salt(),
                env_after.salt(),
                "rekey must generate a fresh Argon2id salt"
            );
            assert_ne!(
                env_before.wrapped_dek(),
                env_after.wrapped_dek(),
                "rekey must produce a freshly wrapped DEK ciphertext"
            );
            conn.close().await.expect("close");
        }

        // Plant a simulated crash-leftover `<db>-key.tmp` file alongside `<db>-key`.
        let mut tmp_os = key_path.as_os_str().to_os_string();
        tmp_os.push(".tmp");
        fs::write(PathBuf::from(tmp_os), b"partial crash garbage").expect("write leftover tmp");

        // Reopen: old key MUST fail closed; new key MUST unlock and read all 200 rows.
        {
            let conn = Connection::open(&db_str).await.expect("reopen after rekey");
            let old_err = conn
                .query("PRAGMA key = 'initial-passphrase-1';")
                .await
                .expect_err("superseded key must fail closed");
            assert!(matches!(old_err, FrankenError::NotADatabase { .. }));

            conn.query("PRAGMA key = 'rotated-passphrase-2';")
                .await
                .expect("unlock with rotated key");
            let count = conn
                .query("SELECT count(*) FROM blobs;")
                .await
                .expect("count");
            assert_eq!(count[0].values(), &[SqliteValue::Integer(200)][..]);
            assert_integrity_ok(&conn).await;
            conn.close().await.expect("close");
        }
    });
}

#[test]
fn test_explicit_enable_and_disable_conversion_and_rusqlite_interoperability() {
    run_async(async {
        let dir = tempdir().expect("tempdir");
        let db_path = dir.path().join("convert_roundtrip.db");
        let db_str = db_path.to_str().expect("utf8 path").to_owned();
        let key_path = key_envelope_path_for_db(&db_path);
        let sentinel = "FSQLITE_CONVERSION_SENTINEL_OMEGA_771122";

        // 1. Start with a populated PLAINTEXT database.
        {
            let conn = Connection::open(&db_str).await.expect("open plaintext db");
            configure_fast_test_argon2(&conn).await;
            conn.execute("CREATE TABLE notes(id INTEGER PRIMARY KEY, body TEXT NOT NULL);")
                .await
                .expect("create");
            conn.execute("CREATE INDEX idx_notes_body ON notes(body);")
                .await
                .expect("index");
            conn.execute(&format!(
                "INSERT INTO notes VALUES (1, '{sentinel}'), (2, 'second_note');"
            ))
            .await
            .expect("insert");
            assert!(!key_path.exists(), "plaintext DB must not have -key");

            // Plaintext -> Encrypted conversion via PRAGMA rekey = 'secret'.
            conn.query("PRAGMA rekey = 'convert-secret-key';")
                .await
                .expect("enable encryption via PRAGMA rekey");
            assert!(key_path.exists(), "converted DB must have -key sidecar");

            let rows = conn
                .query("SELECT id, body FROM notes ORDER BY id;")
                .await
                .expect("query after enable conversion");
            assert_eq!(rows.len(), 2);
            assert_eq!(rows[0].values()[1], SqliteValue::Text(sentinel.into()));
            assert_integrity_ok(&conn).await;
            conn.close().await.expect("close encrypted");
        }

        // Verify zero plaintext remains anywhere on disk after enable conversion.
        assert_no_plaintext_on_disk(&db_path, &[sentinel.as_bytes(), b"second_note"]);
        let raw_encrypted = fs::read(&db_path).expect("read encrypted db");
        assert_ne!(&raw_encrypted[..16], b"SQLite format 3\0");

        // 2. Reopen encrypted DB, unlock, then disable encryption via PRAGMA rekey = ''.
        {
            let conn = Connection::open(&db_str).await.expect("reopen locked");
            let err = conn
                .query("SELECT count(*) FROM notes;")
                .await
                .expect_err("must be locked after enable conversion");
            assert!(matches!(err, FrankenError::NotADatabase { .. }));

            conn.query("PRAGMA key = 'convert-secret-key';")
                .await
                .expect("unlock converted db");
            conn.query("PRAGMA rekey = '';")
                .await
                .expect("disable encryption via PRAGMA rekey = ''");
            assert!(
                !key_path.exists(),
                "disabling encryption must remove -key sidecar"
            );
            assert_integrity_ok(&conn).await;
            conn.close().await.expect("close plaintext");
        }

        // 3. Verify plaintext header (`reserved_per_page == 0`), FrankenSQLite keyless open,
        //    AND stock C SQLite (`rusqlite`) full interoperability!
        let raw_plain = fs::read(&db_path).expect("read decrypted db");
        assert_eq!(&raw_plain[..16], b"SQLite format 3\0");
        assert_eq!(raw_plain[20], 0, "disabled DB must have reserved_per_page = 0");

        {
            let conn = Connection::open(&db_str)
                .await
                .expect("open plaintext db without PRAGMA key");
            let rows = conn
                .query("SELECT id, body FROM notes ORDER BY id;")
                .await
                .expect("query without key");
            assert_eq!(rows.len(), 2);
            assert_eq!(rows[0].values()[1], SqliteValue::Text(sentinel.into()));
            assert_integrity_ok(&conn).await;
            conn.close().await.expect("close");
        }

        {
            let stock = rusqlite::Connection::open(&db_path).expect("rusqlite open decrypted db");
            let integrity: String = stock
                .query_row("PRAGMA integrity_check;", [], |row| row.get(0))
                .expect("rusqlite integrity_check");
            assert_eq!(integrity, "ok");
            let mut stmt = stock
                .prepare("SELECT id, body FROM notes ORDER BY id;")
                .expect("rusqlite prepare");
            let rows: Vec<(i64, String)> = stmt
                .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
                .expect("query_map")
                .map(|r| r.expect("row"))
                .collect();
            assert_eq!(
                rows,
                vec![
                    (1, sentinel.to_owned()),
                    (2, "second_note".to_owned()),
                ]
            );
        }
    });
}

/// `PRAGMA key` encrypts a new database by writing its first page anew. The
/// connection may have opened it long before, and a peer have filled it since.
#[test]
fn test_key_leaves_a_database_alone_that_a_peer_has_filled() {
    const CREATE: &str = "CREATE TABLE t(a INTEGER PRIMARY KEY, b)";
    const FILL: &str = "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n \
                        WHERE i < 200) INSERT INTO t SELECT i, zeroblob(100) FROM n";
    run_async(async {
        for journal_mode in ["wal", "delete"] {
            for filled_by_sqlite in [true, false] {
                let case = format!("{journal_mode}, filled by SQLite: {filled_by_sqlite}");
                let dir = tempdir().expect("tempdir");
                let db_path = dir.path().join("filled.db");
                let db_str = db_path.to_str().expect("utf8 path");
                let conn = Connection::open(db_str).await.expect("open new db");
                configure_fast_test_argon2(&conn).await;
                conn.query(&format!("PRAGMA journal_mode = {journal_mode};"))
                    .await
                    .expect("journal mode");

                if filled_by_sqlite {
                    let peer = rusqlite::Connection::open(&db_path).expect("SQLite open");
                    peer.execute_batch(&format!("{CREATE}; {FILL};"))
                        .expect("SQLite fill");
                } else {
                    let peer = Connection::open(db_str).await.expect("peer open");
                    peer.execute(CREATE).await.expect("peer create");
                    peer.execute(FILL).await.expect("peer fill");
                    peer.close().await.expect("peer close");
                }

                let refused = conn.query("PRAGMA key = 'too-late';").await;
                assert!(
                    matches!(refused, Err(FrankenError::NotADatabase { .. })),
                    "{case}: {refused:?}"
                );
                assert!(!key_envelope_path_for_db(&db_path).exists(), "{case}");
                let rows = conn
                    .query("SELECT count(*), sum(length(b)) FROM t;")
                    .await
                    .expect("read the peer's rows");
                assert_eq!(
                    rows[0].values(),
                    &[SqliteValue::Integer(200), SqliteValue::Integer(20_000)][..],
                    "{case}"
                );
                conn.close().await.expect("close");

                let stock = rusqlite::Connection::open(&db_path).expect("SQLite reopen");
                let found: (i64, String) = stock
                    .query_row(
                        "SELECT count(*), (SELECT * FROM pragma_integrity_check) FROM t",
                        [],
                        |row| Ok((row.get(0)?, row.get(1)?)),
                    )
                    .expect("SQLite reads the rows");
                assert_eq!(found, (200, "ok".to_owned()), "{case}");
            }
        }
    });
}

/// What was set before the key stands in the header of the page that the key
/// writes anew.
#[test]
fn test_key_keeps_what_the_header_of_a_new_database_says() {
    run_async(async {
        for journal_mode in ["wal", "delete"] {
            let dir = tempdir().expect("tempdir");
            let db_path = dir.path().join("header.db");
            let db_str = db_path.to_str().expect("utf8 path");
            let settings = async |conn: &Connection| {
                let mut found = Vec::new();
                for name in ["auto_vacuum", "user_version", "application_id"] {
                    let rows = conn
                        .query(&format!("PRAGMA {name};"))
                        .await
                        .expect("read the setting");
                    found.push(rows[0].values()[0].clone());
                }
                found
            };
            let expected = [1, 5, 77].map(SqliteValue::Integer);

            let conn = Connection::open(db_str).await.expect("open new db");
            configure_fast_test_argon2(&conn).await;
            for setting in [
                format!("PRAGMA journal_mode = {journal_mode};").as_str(),
                "PRAGMA auto_vacuum = 1;",
                "PRAGMA user_version = 5;",
                "PRAGMA application_id = 77;",
            ] {
                conn.query(setting).await.expect(setting);
            }
            assert_eq!(settings(&conn).await, expected, "{journal_mode}: before");
            conn.query("PRAGMA key = 'in-time';").await.expect("key");
            assert_eq!(settings(&conn).await, expected, "{journal_mode}: after");

            for statement in [
                "CREATE TABLE t(a INTEGER PRIMARY KEY, b);",
                "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 200) \
                 INSERT INTO t SELECT i, zeroblob(1000) FROM n;",
                "DELETE FROM t WHERE a % 2 = 0;",
            ] {
                conn.execute(statement).await.expect(statement);
            }
            assert_integrity_ok(&conn).await;
            conn.close().await.expect("close");

            let conn = Connection::open(db_str).await.expect("reopen locked");
            conn.query("PRAGMA key = 'in-time';").await.expect("unlock");
            assert_eq!(settings(&conn).await, expected, "{journal_mode}: reopened");
            assert_integrity_ok(&conn).await;
            let rows = conn
                .query("SELECT count(*), sum(length(b)) FROM t;")
                .await
                .expect("read the rows");
            assert_eq!(
                rows[0].values(),
                &[SqliteValue::Integer(100), SqliteValue::Integer(100_000)][..],
                "{journal_mode}"
            );
            conn.close().await.expect("close");
        }
    });
}

/// bd-rkeyj: a conversion cut short leaves a key file beside a plain database,
/// and so does whoever puts another database where an encrypted one lay.
#[test]
fn test_a_key_file_beside_a_plain_database_locks_nothing() {
    run_async(async {
        let dir = tempdir().expect("tempdir");
        let other_path = dir.path().join("other.db");
        let other = Connection::open(other_path.to_str().expect("utf8 path"))
            .await
            .expect("open the other db");
        configure_fast_test_argon2(&other).await;
        other.query("PRAGMA key = 'other';").await.expect("key");
        other.close().await.expect("close");
        let key_of_another =
            fs::read(key_envelope_path_for_db(&other_path)).expect("key file of the other db");

        for (what, key_file) in [
            ("the key of another database", key_of_another.as_slice()),
            ("no key at all", b"rubbish"),
            ("an empty file", b""),
        ] {
            for filled in [true, false] {
                let case = format!("{what}, filled: {filled}");
                let dir = tempdir().expect("tempdir");
                let db_path = dir.path().join("plain.db");
                let db_str = db_path.to_str().expect("utf8 path");
                let key_path = key_envelope_path_for_db(&db_path);
                let conn = Connection::open(db_str).await.expect("open new db");
                conn.execute("PRAGMA user_version = 5;")
                    .await
                    .expect("user version");
                if filled {
                    conn.execute("CREATE TABLE t(a);").await.expect("create");
                    conn.execute("INSERT INTO t VALUES (1);")
                        .await
                        .expect("insert");
                }
                conn.close().await.expect("close");
                fs::write(&key_path, key_file).expect("put the key file there");

                let conn = Connection::open(db_str).await.expect("open beside the key");
                configure_fast_test_argon2(&conn).await;
                let refused = conn.query("PRAGMA key = 'k';").await;
                assert!(
                    matches!(refused, Err(FrankenError::NotADatabase { .. })),
                    "{case}: {refused:?}"
                );
                assert_eq!(
                    fs::read(&key_path).expect("the key file is still there"),
                    key_file,
                    "{case}"
                );
                if !filled {
                    conn.execute("CREATE TABLE t(a);")
                        .await
                        .unwrap_or_else(|error| panic!("{case}: {error}"));
                }
                conn.execute("INSERT INTO t VALUES (2);")
                    .await
                    .unwrap_or_else(|error| panic!("{case}: {error}"));

                // This one says that the database is to be encrypted.
                conn.query("PRAGMA rekey = 'k';")
                    .await
                    .unwrap_or_else(|error| panic!("{case}: rekey: {error}"));
                conn.close().await.expect("close");
                let conn = Connection::open(db_str).await.expect("reopen");
                conn.query("PRAGMA key = 'k';")
                    .await
                    .unwrap_or_else(|error| panic!("{case}: the new key: {error}"));
                let rows = conn
                    .query("SELECT count(*), max(a) FROM t;")
                    .await
                    .expect("read the rows");
                assert_eq!(
                    rows[0].values(),
                    &[
                        SqliteValue::Integer(1 + i64::from(filled)),
                        SqliteValue::Integer(2)
                    ][..],
                    "{case}"
                );
                assert_integrity_ok(&conn).await;
                conn.close().await.expect("close");
            }
        }
    });
}

/// bd-rkeyj: a new key for an encrypted database only wraps its data key
/// anew. A peer may have given the database another data key since.
#[test]
fn test_a_new_key_does_not_replace_that_of_a_database_encrypted_anew() {
    run_async(async {
        let dir = tempdir().expect("tempdir");
        let db_path = dir.path().join("anew.db");
        let db_str = db_path.to_str().expect("utf8 path");
        let idle = Connection::open(db_str).await.expect("open new db");
        configure_fast_test_argon2(&idle).await;
        for statement in [
            "PRAGMA journal_mode = delete;",
            "PRAGMA key = 'one';",
            "CREATE TABLE t(a);",
            "INSERT INTO t VALUES (1), (2), (3);",
        ] {
            idle.query(statement).await.expect(statement);
        }

        let peer = Connection::open(db_str).await.expect("peer open");
        configure_fast_test_argon2(&peer).await;
        for statement in [
            "PRAGMA key = 'one';",
            "PRAGMA rekey = '';",
            "PRAGMA rekey = 'two';",
        ] {
            peer.query(statement).await.expect(statement);
        }
        peer.close().await.expect("peer close");

        // The key that this connection still has does not open page 1.
        let refused = idle.query("PRAGMA rekey = 'three';").await;
        assert!(
            matches!(refused, Err(FrankenError::DatabaseCorrupt { .. })),
            "{refused:?}"
        );
        drop(idle);

        let conn = Connection::open(db_str).await.expect("reopen");
        conn.query("PRAGMA key = 'two';")
            .await
            .expect("the peer's key opens it");
        let rows = conn
            .query("SELECT count(*), sum(a) FROM t;")
            .await
            .expect("read the rows");
        assert_eq!(
            rows[0].values(),
            &[SqliteValue::Integer(3), SqliteValue::Integer(6)][..]
        );
        conn.close().await.expect("close");
    });
}

/// bd-vcenc: `VACUUM` of an encrypted database, and copies of one.
///
/// These tests read the files of an open database, which drops the locks a
/// process has on them, except those that Linux ties to the open file.
#[cfg(target_os = "linux")]
mod rebuilt_and_copied {
    use std::cmp::Ordering;
    use std::collections::BTreeSet;
    use std::fs;
    use std::path::{Path, PathBuf};
    use std::sync::{Arc, Mutex};

    use fsqlite_core::connection::{Connection, DatabaseImagePublication};
    use fsqlite_error::{FrankenError, Result};
    use fsqlite_func::collation::CollationFunction;
    use fsqlite_pager::key_envelope_path_for_db;
    use fsqlite_types::value::SqliteValue;
    use tempfile::tempdir;

    use super::{assert_integrity_ok, configure_fast_test_argon2, contains_subslice, run_async};

    /// Every row has this in it.
    const MARKER: &str = "FSQLITE_VACUUM_SENTINEL_27182818";
    /// What the name of the database that `VACUUM` rebuilds has in it.
    const REBUILT: &str = ".fsqlite-vacuum-rebuild-";
    /// The ways to copy a database into a new file.
    const WAYS: [&str; 3] = ["VACUUM INTO", "compact_verified_into", "backup_exact_to"];

    /// The files that were in a folder, and which of them had [`MARKER`] in
    /// them.
    #[derive(Default)]
    struct Seen {
        listed: Vec<(String, u64)>,
        names: BTreeSet<String>,
        readable: BTreeSet<String>,
    }

    impl Seen {
        fn look(&mut self, folder: &Path) {
            let mut listed = Vec::new();
            for entry in fs::read_dir(folder).expect("list the folder") {
                let entry = entry.expect("entry of the folder");
                let length = entry.metadata().map_or(0, |found| found.len());
                listed.push((entry.file_name().to_string_lossy().into_owned(), length));
            }
            listed.sort();
            if listed == self.listed {
                return;
            }
            for (name, _) in &listed {
                self.names.insert(name.clone());
                if fs::read(folder.join(name))
                    .is_ok_and(|bytes| contains_subslice(&bytes, MARKER.as_bytes()))
                {
                    self.readable.insert(name.clone());
                }
            }
            self.listed = listed;
        }

        fn rebuilt(names: &BTreeSet<String>) -> bool {
            names.iter().any(|name| name.contains(REBUILT))
        }
    }

    /// A collation that looks through a folder when it compares two texts.
    /// `VACUUM` compares the keys of an index while it checks the database
    /// that it has rebuilt, so that one is seen too, though it is gone when
    /// `VACUUM` ends.
    #[derive(Clone)]
    struct Watched {
        folder: PathBuf,
        seen: Arc<Mutex<Option<Seen>>>,
    }

    impl Watched {
        fn new(folder: &Path) -> Self {
            Self {
                folder: folder.to_owned(),
                seen: Arc::default(),
            }
        }

        fn start(&self) {
            *self.seen.lock().expect("what was seen") = Some(Seen::default());
        }

        fn stop(&self) -> Seen {
            let seen = self.seen.lock().expect("what was seen").take();
            seen.expect("the watch was started")
        }
    }

    impl CollationFunction for Watched {
        fn name(&self) -> &'static str {
            "watched"
        }

        fn compare(&self, left: &[u8], right: &[u8]) -> Ordering {
            if let Some(seen) = self.seen.lock().expect("what was seen").as_mut() {
                seen.look(&self.folder);
            }
            left.cmp(right)
        }
    }

    /// A database of 400 rows of which every other one is deleted again.
    async fn half_empty_database(
        path: &Path,
        journal_mode: &str,
        key: Option<&str>,
        watched: Option<&Watched>,
    ) -> Connection {
        let conn = Connection::open(path.to_str().expect("utf8 path"))
            .await
            .expect("open new db");
        configure_fast_test_argon2(&conn).await;
        conn.query(&format!("PRAGMA journal_mode = {journal_mode};"))
            .await
            .expect("journal mode");
        if let Some(key) = key {
            conn.query(&format!("PRAGMA key = '{key}';"))
                .await
                .expect("key");
        }
        let index = if let Some(watched) = watched {
            conn.register_collation_function(watched.clone());
            "CREATE INDEX t_b ON t(b COLLATE watched);"
        } else {
            "CREATE INDEX t_b ON t(b);"
        };
        let fill = format!(
            "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 400) \
             INSERT INTO t SELECT i, printf('%s %04d %s', '{MARKER}', i, hex(zeroblob(100))) FROM n;"
        );
        for statement in [
            "CREATE TABLE t(a INTEGER PRIMARY KEY, b TEXT);",
            index,
            fill.as_str(),
            "DELETE FROM t WHERE a % 2 = 0;",
        ] {
            conn.execute(statement).await.expect(statement);
        }
        conn
    }

    async fn first_value(conn: &Connection, sql: &str) -> SqliteValue {
        let rows = conn
            .query(sql)
            .await
            .unwrap_or_else(|error| panic!("{sql}: {error}"));
        rows[0].values()[0].clone()
    }

    async fn assert_half_left(conn: &Connection, case: &str) {
        let rows = conn
            .query("SELECT count(*), sum(a), min(substr(b, 1, 32)) FROM t;")
            .await
            .unwrap_or_else(|error| panic!("{case}: read the rows: {error}"));
        assert_eq!(
            rows[0].values(),
            &[
                SqliteValue::Integer(200),
                SqliteValue::Integer(40_000),
                SqliteValue::Text(MARKER.into())
            ][..],
            "{case}"
        );
    }

    /// Open an encrypted database with its key, without which it stays shut.
    async fn unlocked(path: &Path, key: &str, watched: &Watched, case: &str) -> Connection {
        let conn = Connection::open(path.to_str().expect("utf8 path"))
            .await
            .unwrap_or_else(|error| panic!("{case}: open locked: {error}"));
        configure_fast_test_argon2(&conn).await;
        conn.register_collation_function(watched.clone());
        for refused in ["SELECT count(*) FROM t;", "PRAGMA key = 'not the key';"] {
            let refused = conn.query(refused).await;
            assert!(
                matches!(refused, Err(FrankenError::NotADatabase { .. })),
                "{case}: {refused:?}"
            );
        }
        conn.query(&format!("PRAGMA key = '{key}';"))
            .await
            .unwrap_or_else(|error| panic!("{case}: unlock with {key}: {error}"));
        conn
    }

    async fn copy_into(conn: &Connection, way: &str, copy: &Path) -> Result<()> {
        match way {
            "VACUUM INTO" => conn
                .execute(&format!("VACUUM INTO '{}';", copy.display()))
                .await
                .map(|_| ()),
            "compact_verified_into" => conn.compact_verified_into(copy).await.map(|_| ()),
            _ => conn.backup_exact_to(copy).await.map(|_| ()),
        }
    }

    #[test]
    fn vacuum_gives_back_the_space_and_keeps_the_encryption() {
        run_async(async {
            for journal_mode in ["wal", "delete"] {
                for key in [Some("lock"), None] {
                    let case = format!("{journal_mode}, key: {key:?}");
                    let dir = tempdir().expect("tempdir");
                    let db_path = dir.path().join("half.db");
                    let watched = Watched::new(dir.path());
                    let conn =
                        half_empty_database(&db_path, journal_mode, key, Some(&watched)).await;
                    let peer = if let Some(key) = key {
                        // The key file names the page size, so that stays.
                        conn.query("PRAGMA page_size = 8192;")
                            .await
                            .expect("page size");
                        unlocked(&db_path, key, &watched, &case).await
                    } else {
                        let peer = Connection::open(db_path.to_str().expect("utf8 path"))
                            .await
                            .expect("peer open");
                        peer.register_collation_function(watched.clone());
                        peer
                    };
                    assert_half_left(&peer, &case).await;
                    let key_file = fs::read(key_envelope_path_for_db(&db_path)).ok();
                    assert_eq!(key_file.is_some(), key.is_some(), "{case}");
                    let SqliteValue::Integer(pages_before) =
                        first_value(&conn, "PRAGMA page_count;").await
                    else {
                        panic!("{case}: no page count");
                    };

                    watched.start();
                    conn.execute("VACUUM;")
                        .await
                        .unwrap_or_else(|error| panic!("{case}: VACUUM: {error}"));
                    let mut seen = watched.stop();
                    assert!(Seen::rebuilt(&seen.names), "{case}: {:?}", seen.names);
                    if key.is_some() {
                        assert_eq!(seen.readable, BTreeSet::new(), "{case}");
                    } else {
                        // So the watch does find what can be read.
                        assert!(Seen::rebuilt(&seen.readable), "{case}: {:?}", seen.readable);
                    }
                    seen = Seen::default();
                    seen.look(dir.path());
                    assert!(!Seen::rebuilt(&seen.names), "{case}: {:?}", seen.names);
                    assert_eq!(seen.readable.is_empty(), key.is_some(), "{case}");
                    assert_eq!(
                        fs::read(key_envelope_path_for_db(&db_path)).ok(),
                        key_file,
                        "{case}"
                    );

                    let SqliteValue::Integer(pages_after) =
                        first_value(&conn, "PRAGMA page_count;").await
                    else {
                        panic!("{case}: no page count");
                    };
                    assert!(
                        pages_after * 3 < pages_before * 2,
                        "{case}: {pages_before} pages, then {pages_after}"
                    );
                    for (pragma, expected) in [
                        ("PRAGMA freelist_count;", SqliteValue::Integer(0)),
                        ("PRAGMA page_size;", SqliteValue::Integer(4096)),
                        (
                            "PRAGMA journal_mode;",
                            SqliteValue::Text(journal_mode.into()),
                        ),
                    ] {
                        assert_eq!(first_value(&conn, pragma).await, expected, "{case}");
                    }
                    for conn in [&conn, &peer] {
                        assert_half_left(conn, &case).await;
                        assert_integrity_ok(conn).await;
                    }
                    conn.close().await.expect("close");
                    peer.close().await.expect("close the peer");
                    let length = fs::metadata(&db_path).expect("database file").len();
                    assert!(
                        i64::try_from(length).expect("length") < pages_before * 4096,
                        "{case}: {length} bytes"
                    );

                    if let Some(key) = key {
                        let conn = unlocked(&db_path, key, &watched, &case).await;
                        assert_half_left(&conn, &case).await;
                        assert_integrity_ok(&conn).await;
                        conn.close().await.expect("close");
                    }
                }
            }
        });
    }

    #[test]
    fn what_opens_a_database_opens_its_copies() {
        run_async(async {
            for journal_mode in ["wal", "delete"] {
                let dir = tempdir().expect("tempdir");
                let db_path = dir.path().join("source.db");
                let watched = Watched::new(dir.path());
                let conn =
                    half_empty_database(&db_path, journal_mode, Some("lock"), Some(&watched)).await;
                let key_file =
                    fs::read(key_envelope_path_for_db(&db_path)).expect("key file of the source");

                for way in WAYS {
                    let case = format!("{journal_mode}, {way}");
                    let copy = dir.path().join(format!("{way}.db"));
                    watched.start();
                    copy_into(&conn, way, &copy)
                        .await
                        .unwrap_or_else(|error| panic!("{case}: {error}"));
                    let mut seen = watched.stop();
                    seen.look(dir.path());
                    assert!(seen.names.contains(&format!("{way}.db")), "{case}");
                    assert_eq!(seen.readable, BTreeSet::new(), "{case}");
                    assert_eq!(
                        fs::read(key_envelope_path_for_db(&copy)).ok().as_ref(),
                        Some(&key_file),
                        "{case}"
                    );

                    let copied = unlocked(&copy, "lock", &watched, &case).await;
                    assert_half_left(&copied, &case).await;
                    assert_integrity_ok(&copied).await;
                    // From here on the two go their own ways.
                    copied
                        .execute("INSERT INTO t VALUES (2, 'only in the copy');")
                        .await
                        .unwrap_or_else(|error| panic!("{case}: insert: {error}"));
                    copied
                        .query("PRAGMA rekey = 'another';")
                        .await
                        .unwrap_or_else(|error| panic!("{case}: rekey: {error}"));
                    copied.close().await.expect("close the copy");
                    let copied = unlocked(&copy, "another", &watched, &case).await;
                    assert_eq!(
                        first_value(&copied, "SELECT count(*) FROM t;").await,
                        SqliteValue::Integer(201),
                        "{case}"
                    );
                    copied.close().await.expect("close the copy");
                    assert_half_left(&conn, &case).await;
                }

                conn.close().await.expect("close");
                let conn = unlocked(&db_path, "lock", &watched, journal_mode).await;
                assert_half_left(&conn, journal_mode).await;
                conn.close().await.expect("close");
            }
        });
    }

    /// Pages of 65536 bytes, which is a 1 in the header, take the same way.
    #[test]
    fn the_largest_pages_are_rebuilt_and_copied() {
        run_async(async {
            for journal_mode in ["wal", "delete"] {
                let dir = tempdir().expect("tempdir");
                let db_path = dir.path().join("large.db");
                let watched = Watched::new(dir.path());
                let conn = Connection::open(db_path.to_str().expect("utf8 path"))
                    .await
                    .expect("open new db");
                configure_fast_test_argon2(&conn).await;
                for statement in [
                    "PRAGMA page_size = 65536;",
                    &format!("PRAGMA journal_mode = {journal_mode};"),
                    "PRAGMA key = 'lock';",
                    "CREATE TABLE t(a INTEGER PRIMARY KEY, b);",
                    "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 400) \
                     INSERT INTO t SELECT i, zeroblob(5000) FROM n;",
                    "DELETE FROM t WHERE a > 100;",
                    "VACUUM;",
                ] {
                    conn.query(statement)
                        .await
                        .unwrap_or_else(|error| panic!("{journal_mode}: {statement}: {error}"));
                }
                let copy = dir.path().join("copy.db");
                copy_into(&conn, "VACUUM INTO", &copy)
                    .await
                    .unwrap_or_else(|error| panic!("{journal_mode}: copy: {error}"));
                conn.close().await.expect("close");

                for path in [&db_path, &copy] {
                    let case = format!("{journal_mode}, {}", path.display());
                    let conn = unlocked(path, "lock", &watched, &case).await;
                    for (sql, expected) in [
                        ("PRAGMA page_size;", 65_536),
                        ("PRAGMA freelist_count;", 0),
                        ("SELECT count(*) FROM t;", 100),
                        ("SELECT sum(length(b)) FROM t;", 500_000),
                    ] {
                        assert_eq!(
                            first_value(&conn, sql).await,
                            SqliteValue::Integer(expected),
                            "{case}: {sql}"
                        );
                    }
                    assert_integrity_ok(&conn).await;
                    conn.close().await.expect("close");
                }
            }
        });
    }

    /// A read-only connection finds the log only when it has the key, and if
    /// there is none it reads the database alone.
    #[test]
    fn a_read_only_connection_reads_and_copies_an_encrypted_database() {
        async fn read_only(path: &Path, case: &str) -> Connection {
            let conn = Connection::open_schema_only(path.to_str().expect("utf8 path"))
                .await
                .unwrap_or_else(|error| panic!("{case}: open read-only: {error}"));
            conn.query("PRAGMA key = 'lock';")
                .await
                .unwrap_or_else(|error| panic!("{case}: unlock read-only: {error}"));
            conn
        }

        run_async(async {
            for journal_mode in ["wal", "delete"] {
                let dir = tempdir().expect("tempdir");
                let db_path = dir.path().join("source.db");
                let watched = Watched::new(dir.path());
                let writer = half_empty_database(&db_path, journal_mode, Some("lock"), None).await;
                writer.close().await.expect("close");

                let case = format!("{journal_mode}, closed before");
                let reader = read_only(&db_path, &case).await;
                assert_half_left(&reader, &case).await;
                let copy = dir.path().join("copy.db");
                copy_into(&reader, "VACUUM INTO", &copy)
                    .await
                    .unwrap_or_else(|error| panic!("{case}: copy: {error}"));
                reader.close().await.expect("close");
                let copied = unlocked(&copy, "lock", &watched, &case).await;
                assert_half_left(&copied, &case).await;
                copied.close().await.expect("close the copy");

                let case = format!("{journal_mode}, open elsewhere");
                let writer = unlocked(&db_path, "lock", &watched, &case).await;
                writer
                    .execute("INSERT INTO t VALUES (2, 'of the writer');")
                    .await
                    .expect("insert");
                let mut log = db_path.as_os_str().to_owned();
                log.push("-wal");
                assert_eq!(
                    fs::metadata(&log).is_ok_and(|log| log.len() > 4096),
                    journal_mode == "wal",
                    "{case}: the row is in the log"
                );
                let reader = read_only(&db_path, &case).await;
                let count = "SELECT count(*) FROM t;";
                assert_eq!(
                    first_value(&reader, count).await,
                    SqliteValue::Integer(201),
                    "{case}"
                );
                writer
                    .execute("INSERT INTO t VALUES (4, 'of the writer');")
                    .await
                    .expect("insert again");
                assert_eq!(
                    first_value(&reader, count).await,
                    SqliteValue::Integer(202),
                    "{case}"
                );
                let refused = reader.execute("DELETE FROM t WHERE a = 1;").await;
                assert!(
                    matches!(refused, Err(FrankenError::ReadOnly)),
                    "{case}: {refused:?}"
                );
                reader.close().await.expect("close");
                writer.close().await.expect("close");
            }
        });
    }

    /// `VACUUM` of an attached database runs on a connection of its own, which
    /// may have no key though the main one is in use.
    #[test]
    fn an_attached_database_is_rebuilt_and_copied_only_with_its_key() {
        run_async(async {
            let dir = tempdir().expect("tempdir");
            let db_path = dir.path().join("attached.db");
            let copy = dir.path().join("copy.db");
            let watched = Watched::new(dir.path());
            let conn = half_empty_database(&db_path, "delete", Some("lock"), None).await;
            conn.close().await.expect("close");
            let length = || fs::metadata(&db_path).expect("the database").len();
            let length_before = length();

            let main = dir.path().join("main.db");
            let conn = Connection::open(main.to_str().expect("utf8 path"))
                .await
                .expect("open main");
            conn.execute(&format!("ATTACH '{}' AS e;", db_path.display()))
                .await
                .expect("attach");
            let copy_attached = format!("VACUUM e INTO '{}';", copy.display());
            for statement in ["VACUUM e;", &copy_attached] {
                let refused = conn.execute(statement).await;
                assert!(
                    matches!(refused, Err(FrankenError::NotADatabase { .. })),
                    "{statement}: {refused:?}"
                );
            }
            assert!(!copy.exists());
            assert!(!key_envelope_path_for_db(&copy).exists());
            assert_eq!(length(), length_before);

            conn.query("PRAGMA e.key = 'lock';").await.expect("unlock");
            for statement in ["VACUUM e;", &copy_attached] {
                conn.execute(statement)
                    .await
                    .unwrap_or_else(|error| panic!("{statement}: {error}"));
            }
            conn.close().await.expect("close");
            assert!(length() < length_before);
            for path in [&db_path, &copy] {
                let case = path.display().to_string();
                let conn = unlocked(path, "lock", &watched, &case).await;
                assert_half_left(&conn, &case).await;
                assert_integrity_ok(&conn).await;
                conn.close().await.expect("close");
            }
        });
    }

    /// A backup that is refused when all of it has been written stays where it
    /// is, as one of a plain database does, and nothing else opens it.
    #[test]
    fn a_whole_copy_keeps_its_key_file() {
        run_async(async {
            let dir = tempdir().expect("tempdir");
            let db_path = dir.path().join("source.db");
            let watched = Watched::new(dir.path());
            let conn = half_empty_database(&db_path, "delete", Some("lock"), None).await;
            let copy = dir.path().join("copy.db");
            let in_the_way = dir.path().join("copy.db-shm");
            fs::write(&in_the_way, b"of another database").expect("put something in the way");

            let refused = conn.backup_exact_to(&copy).await.map(|_| ());
            assert!(
                matches!(refused, Err(FrankenError::DatabaseCorrupt { .. })),
                "{refused:?}"
            );
            assert_eq!(
                fs::read(key_envelope_path_for_db(&copy)).ok(),
                fs::read(key_envelope_path_for_db(&db_path)).ok()
            );
            fs::rename(&in_the_way, dir.path().join("moved")).expect("clear the way");
            let copied = unlocked(&copy, "lock", &watched, "copy").await;
            assert_half_left(&copied, "copy").await;
            copied.close().await.expect("close the copy");
            conn.close().await.expect("close");
        });
    }

    #[test]
    fn a_copy_takes_nothing_away_from_another_database() {
        run_async(async {
            let dir = tempdir().expect("tempdir");
            let db_path = dir.path().join("source.db");
            let watched = Watched::new(dir.path());
            let conn = half_empty_database(&db_path, "wal", Some("lock"), Some(&watched)).await;

            for way in WAYS {
                // A key file without its database may be all that is left to
                // open a backup of that one. A log beside it does not keep an
                // empty copy there.
                for log in [None, Some(b"its log")] {
                    let copy = dir.path().join(format!("{way}, {}.db", log.is_some()));
                    let key_path = key_envelope_path_for_db(&copy);
                    fs::write(&key_path, b"the only key").expect("put a key file there");
                    if let Some(log) = log {
                        let mut path = copy.as_os_str().to_owned();
                        path.push("-wal");
                        fs::write(path, log).expect("put a log there");
                    }
                    let refused = copy_into(&conn, way, &copy).await;
                    assert!(
                        matches!(refused, Err(FrankenError::CannotOpen { .. })),
                        "{way}, {log:?}: {refused:?}"
                    );
                    assert!(!copy.exists(), "{way}, {log:?}");
                    assert_eq!(
                        fs::read(&key_path).expect("the key file is still there"),
                        b"the only key",
                        "{way}, {log:?}"
                    );
                }

                let copy = dir.path().join(format!("{way}, database.db"));
                fs::write(&copy, b"another database").expect("put a database there");
                let refused = copy_into(&conn, way, &copy).await;
                assert!(
                    matches!(refused, Err(FrankenError::CannotOpen { .. })),
                    "{way}: {refused:?}"
                );
                assert_eq!(
                    fs::read(&copy).expect("the database is still there"),
                    b"another database",
                    "{way}"
                );
                assert!(!key_envelope_path_for_db(&copy).exists(), "{way}");
            }
            assert_half_left(&conn, "after the refusals").await;
            conn.close().await.expect("close");

            // Nothing is rebuilt or copied without the key.
            let locked = Connection::open(db_path.to_str().expect("utf8 path"))
                .await
                .expect("open locked");
            let refused = locked.execute("VACUUM;").await;
            assert!(
                matches!(refused, Err(FrankenError::NotADatabase { .. })),
                "{refused:?}"
            );
            for way in WAYS {
                let copy = dir.path().join(format!("{way}, locked.db"));
                let refused = copy_into(&locked, way, &copy).await;
                assert!(
                    matches!(refused, Err(FrankenError::NotADatabase { .. })),
                    "{way}: {refused:?}"
                );
                assert!(!copy.exists(), "{way}");
                assert!(!key_envelope_path_for_db(&copy).exists(), "{way}");
            }
            locked.close().await.expect("close");
        });
    }

    #[test]
    fn a_copy_has_the_key_that_its_source_has_now() {
        run_async(async {
            let dir = tempdir().expect("tempdir");
            let db_path = dir.path().join("source.db");
            let key_path = key_envelope_path_for_db(&db_path);
            let watched = Watched::new(dir.path());
            let conn = half_empty_database(&db_path, "wal", Some("lock"), Some(&watched)).await;

            let peer = unlocked(&db_path, "lock", &watched, "peer").await;
            peer.query("PRAGMA rekey = 'new lock';")
                .await
                .expect("the peer changes the key");
            peer.close().await.expect("close the peer");
            for way in WAYS {
                let copy = dir.path().join(format!("{way}, new.db"));
                copy_into(&conn, way, &copy)
                    .await
                    .unwrap_or_else(|error| panic!("{way}: {error}"));
                let copied = unlocked(&copy, "new lock", &watched, way).await;
                assert_half_left(&copied, way).await;
                copied.close().await.expect("close the copy");
            }

            // A damaged key file is no key to a copy.
            let kept = fs::read(&key_path).expect("key file");
            fs::write(&key_path, b"rubbish").expect("damage the key file");
            for way in WAYS {
                let copy = dir.path().join(format!("{way}, damaged.db"));
                let refused = copy_into(&conn, way, &copy).await;
                assert!(
                    matches!(refused, Err(FrankenError::DatabaseCorrupt { .. })),
                    "{way}: {refused:?}"
                );
                assert!(!copy.exists(), "{way}");
                assert!(!key_envelope_path_for_db(&copy).exists(), "{way}");
            }

            // Without a key file nothing opens the source any more, and what
            // this connection knows is the last way to its rows.
            fs::rename(&key_path, dir.path().join("lost")).expect("lose the key file");
            for way in WAYS {
                let copy = dir.path().join(format!("{way}, rescued.db"));
                copy_into(&conn, way, &copy)
                    .await
                    .unwrap_or_else(|error| panic!("{way}: {error}"));
                let copied = unlocked(&copy, "lock", &watched, way).await;
                assert_half_left(&copied, way).await;
                copied.close().await.expect("close the copy");
            }
            fs::write(&key_path, kept).expect("put the key file back");
            conn.close().await.expect("close");
        });
    }

    #[test]
    fn an_image_replaces_only_a_database_with_its_data_key() {
        run_async(async {
            let dir = tempdir().expect("tempdir");
            let db_path = dir.path().join("source.db");
            let watched = Watched::new(dir.path());
            let conn = half_empty_database(&db_path, "delete", Some("lock"), None).await;
            let image = dir.path().join("image.db");
            conn.compact_verified_into(&image)
                .await
                .expect("make an image");
            conn.execute("DELETE FROM t WHERE a > 9;")
                .await
                .expect("delete");

            let receipt = conn
                .inspect_self_contained_image_receipt(&image)
                .await
                .expect("receipt of the image");
            let snapshot = conn
                .begin_bounded_structural_snapshot(&receipt, &image, 256)
                .await
                .expect("snapshot of the image");
            assert_half_left(snapshot.connection(), "snapshot").await;
            snapshot.finish().await.expect("the image is unchanged");

            // The same passphrase, but another data key, and none at all.
            for key in [Some("lock"), None] {
                let other_path = dir.path().join(format!("other {key:?}.db"));
                let other = half_empty_database(&other_path, "delete", key, None).await;
                other.close().await.expect("close the other");
                let refused = conn
                    .inspect_self_contained_image_receipt(&other_path)
                    .await
                    .map(|_| ());
                assert!(
                    matches!(refused, Err(FrankenError::DatabaseCorrupt { .. })),
                    "{key:?}: {refused:?}"
                );
            }

            let source = conn
                .capture_database_image_receipt()
                .await
                .expect("receipt of the source");
            let handed_in = fs::read(&image).expect("read the image");
            let pending = conn
                .begin_database_image_publication(&source, &receipt, &image)
                .await
                .expect("begin");
            assert_half_left(pending.candidate(), "candidate").await;
            // The image has no key file yet, so a copy would get none either.
            for way in WAYS {
                let copy = dir.path().join(format!("{way}, too early.db"));
                let refused = copy_into(pending.candidate(), way, &copy).await;
                assert!(refused.is_err(), "{way}");
                if way == "VACUUM INTO" {
                    assert!(
                        matches!(refused, Err(FrankenError::NotImplemented(_))),
                        "{refused:?}"
                    );
                }
                assert!(!copy.exists(), "{way}");
                assert!(!key_envelope_path_for_db(&copy).exists(), "{way}");
            }
            // What is given up is again what it was, to the last byte.
            assert!(fs::read(&image).expect("read the image") != handed_in);
            pending.abandon().await.expect("abandon");
            assert!(fs::read(&image).expect("read the image") == handed_in);

            let pending = conn
                .begin_database_image_publication(&source, &receipt, &image)
                .await
                .expect("begin again");
            let published = pending.commit().await.expect("commit");
            assert!(
                matches!(published, DatabaseImagePublication::Rebound { .. }),
                "{published:?}"
            );
            assert_half_left(&conn, "published").await;
            assert_integrity_ok(&conn).await;
            conn.close().await.expect("close");
            let conn = unlocked(&db_path, "lock", &watched, "reopened").await;
            assert_half_left(&conn, "reopened").await;
            conn.close().await.expect("close");
        });
    }
}

/// bd-rkeyj: a `PRAGMA rekey` that encrypts or decrypts a database replaces
/// all of its pages, and its key file comes or goes with them. Whatever ends
/// that early, one of the two databases has to be left whole, with the key
/// that opens it.
///
/// These tests read the files of an open database, which drops the locks a
/// process has on them, except those that Linux ties to the open file.
#[cfg(target_os = "linux")]
mod conversion_cut_short {
    use std::fs;
    use std::path::{Path, PathBuf};
    use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

    use fsqlite_core::connection::Connection;
    use fsqlite_error::{FrankenError, Result};
    use fsqlite_types::LockLevel;
    use fsqlite_types::cx::Cx;
    use fsqlite_types::flags::{AccessFlags, SyncFlags, VfsOpenFlags};
    use fsqlite_types::value::SqliteValue;
    use fsqlite_vfs::{
        FileIdentity, ForeignWalParticipation, ShmRegion, SyncKind, UnixFile, UnixVfs, Vfs,
        VfsFile, WalHeaderLockGuard,
    };
    use tempfile::{TempDir, tempdir};

    use super::{assert_integrity_ok, configure_fast_test_argon2, run_async};

    /// The files of a database, by what their names end in.
    const PARTS: [&str; 4] = ["", "-journal", "-wal", "-key"];
    const JOURNAL: usize = 1;
    /// The first so many parts are read again when they are synced.
    const SYNCED_PARTS: usize = 2;

    /// What each part holds, if it is there.
    type Disk = [Option<Vec<u8>>; PARTS.len()];

    fn part_of(database: &Path, part: usize) -> PathBuf {
        let mut path = database.as_os_str().to_owned();
        path.push(PARTS[part]);
        PathBuf::from(path)
    }

    /// Looks on while a database is changed, and can let it fail.
    #[derive(Default)]
    struct Watch {
        database: PathBuf,
        /// The changing calls made since one was told to fail.
        calls: usize,
        /// Which of them fails, and whether all that follow it do.
        failing: Option<(usize, bool)>,
        /// Every disk that a crash could have left so far, if that is asked.
        left: Option<Vec<Disk>>,
        /// The database and its journal as they were last synced.
        synced: [Option<Vec<u8>>; SYNCED_PARTS],
        /// Whether their names were in the folder when that was last synced.
        named: [bool; SYNCED_PARTS],
    }

    fn held(watch: &Mutex<Watch>) -> MutexGuard<'_, Watch> {
        watch.lock().unwrap_or_else(PoisonError::into_inner)
    }

    impl Watch {
        fn part(&self, path: &Path) -> Option<usize> {
            (0..PARTS.len()).find(|part| part_of(&self.database, *part) == path)
        }

        fn start_recording(&mut self) {
            self.synced = std::array::from_fn(|part| fs::read(part_of(&self.database, part)).ok());
            self.folder_synced();
            self.left = Some(Vec::new());
            self.note();
        }

        /// Note what a crash leaves now: all that was written, or of the
        /// database, its journal or both only what was synced.
        fn note(&mut self) {
            let Some(left) = self.left.as_mut() else {
                return;
            };
            let written: Disk =
                std::array::from_fn(|part| fs::read(part_of(&self.database, part)).ok());
            for lost in [[false, false], [true, false], [false, true], [true, true]] {
                let mut disk = written.clone();
                for (part, lost) in lost.into_iter().enumerate() {
                    if lost {
                        disk[part] = self.synced[part].clone().filter(|_| self.named[part]);
                    }
                }
                if !left.contains(&disk) {
                    left.push(disk);
                }
            }
        }

        /// A call that changes a part is about to be made.
        fn begin(&mut self) -> Result<()> {
            self.note();
            self.calls += 1;
            match self.failing {
                Some((nth, for_good)) if self.calls == nth || (for_good && self.calls > nth) => {
                    Err(FrankenError::Io(std::io::Error::other("the disk fails")))
                }
                _ => Ok(()),
            }
        }

        fn synced(&mut self, part: usize) {
            if let Some(synced) = self.synced.get_mut(part) {
                *synced = fs::read(part_of(&self.database, part)).ok();
            }
        }

        /// What was created stays, and what was deleted stays deleted.
        fn folder_synced(&mut self) {
            self.named = std::array::from_fn(|part| part_of(&self.database, part).exists());
            for (synced, named) in self.synced.iter_mut().zip(self.named) {
                if !named {
                    *synced = None;
                }
            }
        }
    }

    #[derive(Clone)]
    struct WatchedVfs(Arc<Mutex<Watch>>);

    struct WatchedFile {
        file: UnixFile,
        part: Option<usize>,
        watch: Arc<Mutex<Watch>>,
    }

    impl WatchedFile {
        fn change(&mut self, change: impl FnOnce(&mut UnixFile) -> Result<()>) -> Result<()> {
            if self.part.is_none() {
                return change(&mut self.file);
            }
            held(&self.watch).begin()?;
            let changed = change(&mut self.file);
            held(&self.watch).note();
            changed
        }

        /// The watch keeps account of what is synced, and nothing here cuts
        /// the power: the disk itself need not be waited for.
        fn sync_part(&mut self, sync: impl FnOnce(&mut UnixFile) -> Result<()>) -> Result<()> {
            let Some(part) = self.part else {
                return sync(&mut self.file);
            };
            let mut watch = held(&self.watch);
            watch.begin()?;
            watch.synced(part);
            Ok(())
        }
    }

    impl Vfs for WatchedVfs {
        type File = WatchedFile;

        fn name(&self) -> &'static str {
            "watched"
        }

        fn open(
            &self,
            cx: &Cx,
            path: Option<&Path>,
            flags: VfsOpenFlags,
        ) -> Result<(WatchedFile, VfsOpenFlags)> {
            let part = path.and_then(|path| held(&self.0).part(path));
            if part == Some(JOURNAL) && flags.contains(VfsOpenFlags::CREATE) {
                held(&self.0).begin()?;
            }
            let (file, flags) = UnixVfs.open(cx, path, flags)?;
            let watch = Arc::clone(&self.0);
            Ok((WatchedFile { file, part, watch }, flags))
        }

        fn delete(&self, cx: &Cx, path: &Path, sync_dir: bool) -> Result<()> {
            if held(&self.0).part(path).is_none() {
                return UnixVfs.delete(cx, path, sync_dir);
            }
            held(&self.0).begin()?;
            UnixVfs.delete(cx, path, false)?;
            let mut watch = held(&self.0);
            if sync_dir {
                watch.folder_synced();
            }
            watch.note();
            Ok(())
        }

        fn sync_parent_directory(&self, cx: &Cx, path: &Path) -> Result<()> {
            if held(&self.0).part(path).is_none() {
                return UnixVfs.sync_parent_directory(cx, path);
            }
            let mut watch = held(&self.0);
            watch.begin()?;
            watch.folder_synced();
            Ok(())
        }

        fn access(&self, cx: &Cx, path: &Path, flags: AccessFlags) -> Result<bool> {
            UnixVfs.access(cx, path, flags)
        }

        fn path_entry_exists(&self, cx: &Cx, path: &Path) -> Result<bool> {
            UnixVfs.path_entry_exists(cx, path)
        }

        fn path_file_identity(&self, cx: &Cx, path: &Path) -> Result<Option<FileIdentity>> {
            UnixVfs.path_file_identity(cx, path)
        }

        fn path_file_identity_and_size(
            &self,
            cx: &Cx,
            path: &Path,
        ) -> Result<Option<(FileIdentity, Option<u64>)>> {
            UnixVfs.path_file_identity_and_size(cx, path)
        }

        fn probe_foreign_wal_participation(
            &self,
            cx: &Cx,
            path: &Path,
        ) -> Result<ForeignWalParticipation> {
            UnixVfs.probe_foreign_wal_participation(cx, path)
        }

        fn probe_foreign_shm_attachment(
            &self,
            cx: &Cx,
            path: &Path,
        ) -> Result<ForeignWalParticipation> {
            UnixVfs.probe_foreign_shm_attachment(cx, path)
        }

        fn full_pathname(&self, cx: &Cx, path: &Path) -> Result<PathBuf> {
            UnixVfs.full_pathname(cx, path)
        }

        fn randomness(&self, cx: &Cx, buf: &mut [u8]) {
            UnixVfs.randomness(cx, buf);
        }

        fn uses_host_filesystem(&self) -> bool {
            UnixVfs.uses_host_filesystem()
        }

        fn supports_native_wal_shm(&self) -> bool {
            UnixVfs.supports_native_wal_shm()
        }
    }

    macro_rules! pass_on {
        ($($name:ident(&self $(, $arg:ident: $ty:ty)*) $(-> $out:ty)?;)*) => {$(
            fn $name(&self $(, $arg: $ty)*) $(-> $out)? {
                self.file.$name($($arg),*)
            }
        )*};
        ($($name:ident(&mut self $(, $arg:ident: $ty:ty)*) $(-> $out:ty)?;)*) => {$(
            fn $name(&mut self $(, $arg: $ty)*) $(-> $out)? {
                self.file.$name($($arg),*)
            }
        )*};
    }

    impl VfsFile for WatchedFile {
        async fn read(&self, cx: &Cx, buf: &mut [u8], offset: u64) -> Result<usize> {
            self.file.read(cx, buf, offset).await
        }

        /// A crash or a full disk can cut a write at any sector.
        async fn write(&self, cx: &Cx, buf: &[u8], offset: u64) -> Result<()> {
            if self.part.is_none() {
                return self.file.write(cx, buf, offset).await;
            }
            let begun = held(&self.watch).begin();
            let half = buf.len() / 2 / 512 * 512;
            if half > 0 {
                self.file.write(cx, &buf[..half], offset).await?;
                held(&self.watch).note();
            }
            begun?;
            let written = self.file.write(cx, buf, offset).await;
            held(&self.watch).note();
            written
        }

        fn truncate(&mut self, cx: &Cx, size: u64) -> Result<()> {
            self.change(|file| file.truncate(cx, size))
        }

        fn sync(&mut self, cx: &Cx, flags: SyncFlags) -> Result<()> {
            self.sync_part(|file| file.sync(cx, flags))
        }

        fn durable_sync(&mut self, cx: &Cx, kind: SyncKind) -> Result<()> {
            self.sync_part(|file| file.durable_sync(cx, kind))
        }

        async fn acquire_wal_header_lock(
            &self,
            cx: &Cx,
            exclusive: bool,
        ) -> Result<WalHeaderLockGuard> {
            self.file.acquire_wal_header_lock(cx, exclusive).await
        }

        pass_on! {
            file_identity(&self) -> Result<Option<FileIdentity>>;
            refresh_file_identity(&self) -> Result<Option<FileIdentity>>;
            file_size(&self, cx: &Cx) -> Result<u64>;
            external_wal_append_blocked_by_local_transaction(&self) -> bool;
            owns_external_wal_append_write(&self, cx: &Cx) -> Result<bool>;
            wal_write_lock_is_free(&self, cx: &Cx) -> Result<bool>;
            main_file_attached_elsewhere(&self, cx: &Cx) -> Result<bool>;
            live_writer_owns_rollback_journal(&self, cx: &Cx) -> Result<bool>;
            check_reserved_lock(&self, cx: &Cx) -> Result<bool>;
            locking_downgraded_to_whole_file_flock(&self) -> bool;
            holds_main_wal_lifetime_read_lock(&self) -> bool;
            holds_first_attach_exclusive(&self) -> bool;
            shm_barrier(&self);
        }

        pass_on! {
            close(&mut self, cx: &Cx) -> Result<()>;
            lock(&mut self, cx: &Cx, level: LockLevel) -> Result<()>;
            unlock(&mut self, cx: &Cx, level: LockLevel) -> Result<()>;
            lock_external_shared_snapshot(&mut self, cx: &Cx) -> Result<()>;
            restore_external_shared_snapshot_attempt(&mut self, cx: &Cx) -> Result<()>;
            lock_external_wal_append(&mut self, cx: &Cx) -> Result<()>;
            restore_external_wal_append_attempt(&mut self, cx: &Cx) -> Result<()>;
            lock_external_maintenance(&mut self, cx: &Cx, wal_mode: bool) -> Result<()>;
            lock_external_rollback_recovery(&mut self, cx: &Cx, wal_mode: bool) -> Result<()>;
            lock_external_wal_checkpoint(&mut self, cx: &Cx) -> Result<()>;
            lock_external_wal_passive_checkpoint(&mut self, cx: &Cx) -> Result<()>;
            lock_external_wal_recovery(&mut self, cx: &Cx) -> Result<()>;
            restore_external_maintenance_attempt(&mut self, cx: &Cx) -> Result<()>;
            claim_wal_lifetime_before_join(&mut self, cx: &Cx) -> Result<bool>;
            promote_held_shared_to_wal_lifetime_claim(&mut self) -> Result<bool>;
            shm_map(&mut self, cx: &Cx, region: u32, size: u32, extend: bool) -> Result<ShmRegion>;
            shm_map_attached(&mut self, cx: &Cx, region: u32, size: u32) -> Result<ShmRegion>;
            mvcc_shm_map(&mut self, cx: &Cx, bytes: u64, create: bool) -> Result<ShmRegion>;
            shm_lock(&mut self, cx: &Cx, offset: u32, n: u32, flags: u32) -> Result<()>;
            shm_unmap(&mut self, cx: &Cx, delete: bool) -> Result<()>;
            request_first_attach_exclusive(&mut self);
            end_first_attach_exclusive(&mut self, cx: &Cx) -> Result<()>;
            take_first_attach_shm_was_empty(&mut self) -> bool;
            wal_reader_mark_exclusive_acquire(&mut self, cx: &Cx, slot: u32) -> Result<()>;
            try_wal_reader_mark_downgrade_to_shared(&mut self, cx: &Cx, slot: u32) -> Result<bool>;
            wal_reader_slot_acquire(&mut self, cx: &Cx, mx_frame: u32) -> Result<Option<u32>>;
            wal_reader_slot_release(&mut self, cx: &Cx, slot: u32) -> Result<()>;
            wal_private_reader_claim_acquire(&mut self, cx: &Cx) -> Result<()>;
            wal_private_reader_claim_release(&mut self, cx: &Cx) -> Result<()>;
            wal_checkpoint_backfill_gate_acquire(&mut self, cx: &Cx) -> Result<bool>;
            wal_checkpoint_backfill_gate_release(&mut self, cx: &Cx) -> Result<()>;
            wal_checkpoint_reader_horizon(&mut self, cx: &Cx, mx_frame: u32) -> Result<u32>;
            wal_checkpoint_reset_gate_acquire(&mut self, cx: &Cx) -> Result<bool>;
            wal_checkpoint_reset_gate_release(&mut self, cx: &Cx) -> Result<()>;
            set_busy_timeout_ms(&mut self, ms: u64);
        }
    }

    const CONVERSIONS: [(&str, bool); 2] =
        [("PRAGMA rekey = 'k';", true), ("PRAGMA rekey = '';", false)];

    /// From one journal mode into another.
    const MODE_CHANGES: [(&str, &str); 2] = [("delete", "wal"), ("wal", "delete")];

    /// The number of rows, and the sums of `a` and of the lengths of `b`.
    const CONTENT: [i64; 3] = [120, 7_260, 12_000];

    struct Converting {
        conn: Connection,
        watch: Arc<Mutex<Watch>>,
        path: PathBuf,
        _dir: TempDir,
    }

    async fn filled_database(journal_mode: &str) -> Converting {
        let dir = tempdir().expect("tempdir");
        let path = fs::canonicalize(dir.path())
            .expect("the folder's own path")
            .join("cut.db");
        let watch = Arc::new(Mutex::new(Watch {
            database: path.clone(),
            ..Watch::default()
        }));
        let conn = Connection::open_with_vfs(
            path.to_str().expect("utf8 path"),
            WatchedVfs(Arc::clone(&watch)),
        )
        .await
        .expect("open new db");
        configure_fast_test_argon2(&conn).await;
        for statement in [
            format!("PRAGMA journal_mode = {journal_mode};").as_str(),
            "CREATE TABLE t(a INTEGER PRIMARY KEY, b);",
            "CREATE INDEX t_b ON t(b);",
            "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 120) \
             INSERT INTO t SELECT i, printf('%0100d', i) FROM n;",
        ] {
            conn.query(statement).await.expect(statement);
        }
        Converting {
            conn,
            watch,
            path,
            _dir: dir,
        }
    }

    /// Finds every row, without a key or with it. Tells which.
    async fn read_with_ours(conn: &Connection, case: &str) -> bool {
        const ROWS: &str = "SELECT count(*), sum(a), sum(length(b)) FROM t;";
        let is_locked = matches!(
            conn.query(ROWS).await,
            Err(FrankenError::NotADatabase { .. })
        );
        if is_locked {
            conn.query("PRAGMA key = 'k';")
                .await
                .unwrap_or_else(|error| panic!("{case}: the key: {error}"));
        }
        let rows = conn
            .query(ROWS)
            .await
            .unwrap_or_else(|error| panic!("{case}: {error}"));
        assert_eq!(
            rows[0].values(),
            &CONTENT.map(SqliteValue::Integer)[..],
            "{case}"
        );
        assert_integrity_ok(conn).await;
        is_locked
    }

    async fn reopen_with_ours(path: &Path, case: &str) -> bool {
        let conn = Connection::open(path.to_str().expect("utf8 path"))
            .await
            .unwrap_or_else(|error| panic!("{case}: open: {error}"));
        let is_encrypted = read_with_ours(&conn, case).await;
        conn.close()
            .await
            .unwrap_or_else(|error| panic!("{case}: close: {error}"));
        is_encrypted
    }

    /// Finds every row, or no database: it is encrypted then.
    fn read_with_sqlite(path: &Path, case: &str) -> bool {
        let read = rusqlite::Connection::open(path)
            .expect("SQLite open")
            .query_row(
                "SELECT count(*), sum(a), sum(length(b)), \
                 (SELECT * FROM pragma_integrity_check) FROM t",
                [],
                |row| {
                    let content: [i64; 3] = [row.get(0)?, row.get(1)?, row.get(2)?];
                    Ok((content, row.get::<_, String>(3)?))
                },
            );
        match read {
            Ok(found) => {
                assert_eq!(found, (CONTENT, "ok".to_owned()), "{case}: SQLite");
                false
            }
            Err(error) => {
                assert_eq!(
                    error.sqlite_error_code(),
                    Some(rusqlite::ErrorCode::NotADatabase),
                    "{case}: SQLite: {error}"
                );
                true
            }
        }
    }

    /// Puts `disk` into a folder of its own.
    fn put(disk: &Disk) -> (TempDir, PathBuf) {
        let dir = tempdir().expect("tempdir");
        let path = dir.path().join("cut.db");
        for (part, bytes) in disk.iter().enumerate() {
            if let Some(bytes) = bytes {
                fs::write(part_of(&path, part), bytes).expect("put a file back");
            }
        }
        (dir, path)
    }

    #[test]
    fn a_crash_leaves_one_whole_database() {
        run_async(async {
            for journal_mode in ["delete", "wal"] {
                let converting = filled_database(journal_mode).await;
                for (statement, encrypts) in CONVERSIONS {
                    held(&converting.watch).start_recording();
                    converting.conn.query(statement).await.expect(statement);
                    let left = held(&converting.watch).left.take().expect("recorded");
                    let mode = converting
                        .conn
                        .query("PRAGMA journal_mode;")
                        .await
                        .expect("journal mode");
                    assert_eq!(
                        mode[0].values(),
                        &[SqliteValue::Text(journal_mode.into())][..],
                        "{statement} returns to the mode it found"
                    );

                    let mut encrypted = 0;
                    for (index, disk) in left.iter().enumerate() {
                        let case = format!("{journal_mode}, {statement} disk {index}");
                        let (_dir, path) = put(disk);
                        let by_sqlite = read_with_sqlite(&path, &case);
                        let (_dir, path) = put(disk);
                        let by_ours = reopen_with_ours(&path, &case).await;
                        assert_eq!(by_ours, by_sqlite, "{case}: encrypted");
                        encrypted += usize::from(by_ours);
                        if index == 0 {
                            assert_ne!(by_ours, encrypts, "{case}: nothing has been done yet");
                        }
                    }
                    // Both databases, and more than the ends of the conversion.
                    let plain = left.len() - encrypted;
                    let (old, new) = if encrypts {
                        (plain, encrypted)
                    } else {
                        (encrypted, plain)
                    };
                    assert!(
                        old > 20 && new > 0,
                        "{journal_mode}, {statement} {old} disks with the old, {new} with the new"
                    );
                }
            }
        });
    }

    /// A change of journal mode writes page 1 only, but every byte of it if it
    /// is encrypted. Half of one is no page.
    #[test]
    fn a_crash_while_the_journal_mode_changes_leaves_an_encrypted_database_readable() {
        run_async(async {
            for (journal_mode, next) in MODE_CHANGES {
                let changing = filled_database(journal_mode).await;
                let encrypt = CONVERSIONS[0].0;
                changing.conn.query(encrypt).await.expect(encrypt);

                let statement = format!("PRAGMA journal_mode = {next};");
                held(&changing.watch).start_recording();
                changing.conn.query(&statement).await.expect(next);
                let left = held(&changing.watch).left.take().expect("recorded");
                for (index, disk) in left.iter().enumerate() {
                    let case = format!("{journal_mode}, {statement} disk {index}");
                    let (_dir, path) = put(disk);
                    assert!(reopen_with_ours(&path, &case).await, "{case}: plain");
                }
                assert!(left.len() > 5, "{statement} only {} disks", left.len());
            }
        });
    }

    /// Lets each call that changes a file fail in turn while `statement` runs,
    /// once or for good. It is given a database that is encrypted if `before`
    /// says so, and leaves it as it was or as `after` says. Tells how many
    /// calls there are.
    async fn fail_each_call(
        journal_mode: &str,
        statement: &str,
        [before, after]: [bool; 2],
        for_good: bool,
    ) -> usize {
        let mut nth = 0;
        loop {
            nth += 1;
            let case =
                format!("{journal_mode}, {statement} call {nth} fails, for good: {for_good}");
            let Converting {
                conn,
                watch,
                path,
                _dir,
            } = filled_database(journal_mode).await;
            if before {
                conn.query(CONVERSIONS[0].0).await.expect("encrypt");
            }
            {
                let mut watch = held(&watch);
                watch.calls = 0;
                watch.failing = Some((nth, for_good));
            }
            let done = conn.query(statement).await;
            let has_failed = held(&watch).calls >= nth;
            if for_good {
                // The disk works again for the next one only.
                drop(conn);
                held(&watch).failing = None;
            } else {
                held(&watch).failing = None;
                read_with_ours(&conn, &case).await;
                // The end of a connection says so if frames of the log could
                // not be synced. It loses nothing by it.
                if let Err(error) = conn.close().await {
                    assert!(
                        done.is_err() && error.to_string().contains("covered by a failed sync"),
                        "{case}: close: {error}"
                    );
                }
            }
            let is_encrypted = reopen_with_ours(&path, &case).await;
            assert!(
                is_encrypted == after || (done.is_err() && is_encrypted == before),
                "{case}: encrypted: {is_encrypted}, and it said {done:?}"
            );
            if !has_failed {
                done.unwrap_or_else(|error| panic!("{case}: {error}"));
                return nth;
            }
        }
    }

    #[test]
    fn a_failing_disk_leaves_one_whole_database() {
        run_async(async {
            for journal_mode in ["delete", "wal"] {
                for (statement, encrypts) in CONVERSIONS {
                    for for_good in [false, true] {
                        let encrypted = [!encrypts, encrypts];
                        let calls =
                            fail_each_call(journal_mode, statement, encrypted, for_good).await;
                        assert!(calls > 20, "{journal_mode}, {statement} only {calls} calls");
                    }
                }
            }
            for (journal_mode, next) in MODE_CHANGES {
                let statement = format!("PRAGMA journal_mode = {next};");
                for for_good in [false, true] {
                    let calls =
                        fail_each_call(journal_mode, &statement, [true, true], for_good).await;
                    assert!(calls > 5, "{statement} only {calls} calls");
                }
            }
        });
    }
}

#[test]
fn test_encrypted_wal_concurrent_mvcc_writers_and_cancellation() {
    run_async(async {
        let dir = tempdir().expect("tempdir");
        let db_path = dir.path().join("mvcc_encrypted.db");
        let db_str = db_path.to_str().expect("utf8 path").to_owned();

        // Setup two disjoint tables in an encrypted WAL DB.
        {
            let conn = Connection::open(&db_str).await.expect("open setup");
            assert!(
                conn.is_concurrent_mode_default(),
                "concurrent_mode_default MUST remain true on encrypted DBs"
            );
            configure_fast_test_argon2(&conn).await;
            conn.query("PRAGMA key = 'mvcc-enc-key';")
                .await
                .expect("key");
            conn.execute("CREATE TABLE left_t(id INTEGER PRIMARY KEY, v TEXT);")
                .await
                .expect("create left_t");
            conn.execute("CREATE TABLE right_t(id INTEGER PRIMARY KEY, v TEXT);")
                .await
                .expect("create right_t");
            conn.execute("PRAGMA wal_checkpoint(TRUNCATE);")
                .await
                .expect("checkpoint schema");
            conn.close().await.expect("close setup");
        }

        // Open two concurrent connections, unlock both, run overlapping BEGIN transactions
        // on disjoint tables, and commit both concurrently without single-writer blocking.
        {
            let c1 = Connection::open(&db_str).await.expect("open c1");
            let c2 = Connection::open(&db_str).await.expect("open c2");
            assert!(c1.is_concurrent_mode_default());
            assert!(c2.is_concurrent_mode_default());
            c1.query("PRAGMA key = 'mvcc-enc-key';")
                .await
                .expect("unlock c1");
            c2.query("PRAGMA key = 'mvcc-enc-key';")
                .await
                .expect("unlock c2");

            c1.execute("BEGIN;").await.expect("c1 begin");
            c2.execute("BEGIN;").await.expect("c2 begin");
            c1.execute("INSERT INTO left_t VALUES (1, 'from_c1_a'), (2, 'from_c1_b');")
                .await
                .expect("c1 insert");
            c2.execute("INSERT INTO right_t VALUES (1, 'from_c2_a'), (2, 'from_c2_b');")
                .await
                .expect("c2 insert");
            c1.execute("COMMIT;").await.expect("c1 commit");
            c2.execute("COMMIT;").await.expect("c2 commit");

            c1.close().await.expect("close c1");
            c2.close().await.expect("close c2");
        }

        assert_no_plaintext_on_disk(&db_path, &[b"from_c1_a", b"from_c2_b"]);

        // Reopen fresh connection and verify both concurrent writers' commits survived.
        {
            let verify = Connection::open(&db_str).await.expect("open verify");
            verify
                .query("PRAGMA key = 'mvcc-enc-key';")
                .await
                .expect("unlock verify");
            let left = verify
                .query("SELECT count(*) FROM left_t;")
                .await
                .expect("count left");
            let right = verify
                .query("SELECT count(*) FROM right_t;")
                .await
                .expect("count right");
            assert_eq!(left[0].values(), &[SqliteValue::Integer(2)][..]);
            assert_eq!(right[0].values(), &[SqliteValue::Integer(2)][..]);
            assert_integrity_ok(&verify).await;
            verify.close().await.expect("close verify");
        }

        // Verify Cx cancellation returns FrankenError::Abort cleanly on unlock.
        let key_bytes = fs::read(key_envelope_path_for_db(&db_path)).expect("read -key");
        let envelope = KeyEnvelope::from_bytes(&key_bytes).expect("parse -key");
        let cancelled = Cx::new();
        cancelled.cancel_with_reason(CancelReason::UserInterrupt);
        let err = envelope
            .unlock(&cancelled, b"mvcc-enc-key")
            .expect_err("cancelled Cx must abort unlock");
        assert!(
            matches!(err, FrankenError::Abort),
            "expected FrankenError::Abort on cancelled Cx, got {err:?}"
        );
    });
}
