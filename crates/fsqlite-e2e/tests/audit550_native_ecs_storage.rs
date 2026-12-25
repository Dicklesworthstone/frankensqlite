//! Acceptance test suite for FrankenOS audit issue #550:
//! "Make native ECS storage selectable and recoverable from the public Connection API"
//!
//! Verifies all three acceptance criteria:
//! 1. External-consumer create, indexed writes, commit, close, and fresh-process
//!    reopen proving real page reads/writes traverse `TransactionKind::Native` /
//!    `NativePager` / `RaptorQNativeCodec` with zero hidden memory or compatibility
//!    fallback.
//! 2. Cut writes at data (source symbol), repair (partial repair + damaged source
//!    within repair budget), and commit (partial marker) boundaries on disposable
//!    images, plus exceeding the repair budget -> distinct
//!    `FrankenError::RepairBudgetExceeded` (`SQLITE_CORRUPT_REPAIR_BUDGET`).
//! 3. Wrong format (ordinary SQLite compat vs Native ECS), incompatible options
//!    (WAL / WAL-FEC / rollback journal / mismatched page size or overhead /
//!    runtime PRAGMA changes), and missing/wrong encryption key leaving existing
//!    bytes and observed configuration untouched.

use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

use asupersync::runtime::RuntimeBuilder;
use fsqlite::{
    Connection, FrankenError, NATIVE_ECS_MANIFEST_MAGIC, NATIVE_ECS_MANIFEST_SIZE,
    NativeOpenOptions, NativeWalProtectionMode, SQLITE_CORRUPT_REPAIR_BUDGET, SqliteValue,
    native_marker_stream_path, native_symbol_stream_path,
};
use fsqlite_types::{COMMIT_MARKER_RECORD_V1_SIZE, SymbolRecord};
use tempfile::TempDir;

const CHILD_DB_ENV: &str = "FSQLITE_AUDIT550_CHILD_DB";
const CHILD_MODE_ENV: &str = "FSQLITE_AUDIT550_CHILD_MODE";
const REPAIR_BIT: u32 = 1 << 31;

fn path_str(path: &Path) -> &str {
    path.to_str().expect("utf-8 test path")
}

fn block_on<F: std::future::Future>(f: F) -> F::Output {
    RuntimeBuilder::current_thread()
        .blocking_threads(1, 2)
        .build()
        .expect("build current-thread runtime")
        .block_on(f)
}

#[derive(Debug)]
struct ParsedSymbolSpan {
    offset: usize,
    len: usize,
    is_repair: bool,
    record: SymbolRecord,
}

fn parse_symbol_stream(bytes: &[u8]) -> Vec<ParsedSymbolSpan> {
    let mut out = Vec::new();
    let mut offset = 0usize;
    while offset + 51 <= bytes.len() {
        let header = &bytes[offset..offset + 51];
        assert_eq!(&header[..4], b"FSEC", "symbol magic at offset {offset}");
        let payload_len = u32::from_le_bytes(header[47..51].try_into().unwrap()) as usize;
        let wire_len = 51 + payload_len + 25;
        assert!(
            offset + wire_len <= bytes.len(),
            "truncated symbol record at offset {offset}"
        );
        let record = SymbolRecord::from_bytes(&bytes[offset..offset + wire_len])
            .expect("valid symbol record in baseline stream");
        out.push(ParsedSymbolSpan {
            offset,
            len: wire_len,
            is_repair: (record.esi & REPAIR_BIT) != 0,
            record,
        });
        offset += wire_len;
    }
    assert_eq!(
        offset,
        bytes.len(),
        "baseline symbol stream had unexpected tail"
    );
    out
}

fn copy_native_image(src_manifest: &Path, dst_dir: &Path, name: &str) -> PathBuf {
    let dst_manifest = dst_dir.join(name);
    fs::copy(src_manifest, &dst_manifest).expect("copy manifest");
    fs::copy(
        native_symbol_stream_path(src_manifest),
        native_symbol_stream_path(&dst_manifest),
    )
    .expect("copy symbols");
    fs::copy(
        native_marker_stream_path(src_manifest),
        native_marker_stream_path(&dst_manifest),
    )
    .expect("copy markers");
    dst_manifest
}

fn snapshot_native_files(manifest: &Path) -> (Vec<u8>, Vec<u8>, Vec<u8>) {
    (
        fs::read(manifest).expect("read manifest"),
        fs::read(native_symbol_stream_path(manifest)).expect("read symbols"),
        fs::read(native_marker_stream_path(manifest)).expect("read markers"),
    )
}

fn assert_no_compat_sidecars(manifest: &Path) {
    let base = manifest.to_string_lossy();
    for suffix in ["-wal", "-shm", "-journal", "-wal-fec"] {
        let candidate = PathBuf::from(format!("{base}{suffix}"));
        assert!(
            !candidate.exists(),
            "native ECS must not create compatibility sidecar {}",
            candidate.display()
        );
    }
}

/// Subprocess entry point used by Acceptance Test 1 to prove fresh-process
/// reopening and continued native ECS reads + writes.
#[test]
fn acceptance_1_fresh_process_child_entrypoint() {
    let Ok(db_path) = std::env::var(CHILD_DB_ENV) else {
        return;
    };
    let mode = std::env::var(CHILD_MODE_ENV).unwrap_or_default();
    assert_eq!(mode, "verify_and_append");

    block_on(async {
        let conn = Connection::open_native(
            &db_path,
            NativeOpenOptions::default().with_create_if_missing(false),
        )
        .await
        .expect("fresh process must reopen native ECS database");

        let backend_rows = conn
            .query("PRAGMA fsqlite.storage_backend")
            .await
            .expect("query storage_backend");
        assert_eq!(
            backend_rows[0].values()[0],
            SqliteValue::Text("native_ecs".into())
        );

        let jm_rows = conn
            .query("PRAGMA journal_mode")
            .await
            .expect("query journal_mode");
        assert_eq!(
            jm_rows[0].values()[0],
            SqliteValue::Text("native_ecs".into())
        );

        let info_after_open = conn
            .native_storage_info()
            .expect("native_storage_info present");
        assert!(
            info_after_open.recovery.recovered_commits >= 2,
            "fresh process must replay committed native ECS markers, got {:?}",
            info_after_open.recovery
        );
        assert!(
            info_after_open.objects_decoded > 0 && info_after_open.symbols_decoded > 0,
            "fresh process recovery must decode real RaptorQ symbols"
        );
        assert!(
            info_after_open.page_reads > 0,
            "fresh process schema open must read real native pages"
        );

        // Indexed point lookup + full scan aggregate.
        let hit = conn
            .query("SELECT id, code, val FROM items WHERE code = 'CODE-0042'")
            .await
            .expect("indexed lookup in fresh process");
        assert_eq!(hit.len(), 1);
        assert_eq!(hit[0].values()[0], SqliteValue::Integer(42));
        assert_eq!(hit[0].values()[1], SqliteValue::Text("CODE-0042".into()));
        assert_eq!(hit[0].values()[2], SqliteValue::Integer(4200));

        let agg = conn
            .query("SELECT COUNT(*), SUM(val) FROM items")
            .await
            .expect("aggregate scan in fresh process");
        assert_eq!(agg[0].values()[0], SqliteValue::Integer(80));
        // sum_{i=1..=80} (i * 100) = 100 * 80 * 81 / 2 = 324_000
        assert_eq!(agg[0].values()[1], SqliteValue::Integer(324_000));

        let reads_before_write = conn.native_storage_info().unwrap().page_reads;
        assert!(
            reads_before_write > info_after_open.page_reads,
            "queries in fresh process must traverse NativePager page reads ({reads_before_write} vs {})",
            info_after_open.page_reads
        );

        // Append a new indexed row in the fresh process and commit through NativePager.
        conn.execute("INSERT INTO items (id, code, val) VALUES (999, 'CODE-0999', 99900)")
            .await
            .expect("append write in fresh process");

        let info_after_write = conn.native_storage_info().unwrap();
        assert!(
            info_after_write.page_writes > 0
                && info_after_write.commits > 0
                && info_after_write.objects_encoded > 0
                && info_after_write.symbols_encoded > 0
                && info_after_write.repair_symbols_encoded > 0,
            "fresh process write must traverse NativePager and RaptorQNativeCodec: {info_after_write:?}"
        );
        assert!(
            conn.fallback_execution_snapshot().events.is_empty(),
            "fresh process must execute with zero hidden memory/compat fallbacks"
        );

        conn.close().await.expect("close fresh process connection");
    });
}

#[test]
fn acceptance_1_external_create_indexed_commit_and_fresh_process_reopen() {
    let dir = TempDir::new().expect("tempdir");
    let db_path = dir.path().join("native_orders.fsqlite");

    block_on(async {
        let conn = Connection::open_native(path_str(&db_path), NativeOpenOptions::default())
            .await
            .expect("create native ECS database");

        let info0 = conn.native_storage_info().expect("native info");
        assert_eq!(info0.format_version, 1);
        assert_eq!(info0.page_size, 4096);
        assert_eq!(info0.symbol_size, 1024);
        assert_eq!(info0.committed_tip, 1);
        assert!(!info0.encrypted);
        assert!(!info0.read_only);

        conn.execute(
            "CREATE TABLE items (id INTEGER PRIMARY KEY, code TEXT NOT NULL, val INTEGER NOT NULL)",
        )
        .await
        .expect("create table");
        conn.execute("CREATE INDEX idx_items_code ON items(code)")
            .await
            .expect("create index");

        conn.execute("BEGIN").await.expect("begin");
        for i in 1_i64..=80 {
            let sql = format!(
                "INSERT INTO items (id, code, val) VALUES ({i}, 'CODE-{i:04}', {})",
                i * 100
            );
            conn.execute(&sql).await.expect("insert indexed row");
        }
        conn.execute("COMMIT").await.expect("commit");

        let info1 = conn.native_storage_info().unwrap();
        assert!(
            info1.page_reads > 0,
            "expected native page reads: {info1:?}"
        );
        assert!(
            info1.page_writes > 0,
            "expected native page writes: {info1:?}"
        );
        assert!(
            info1.page_allocations > 0,
            "expected native page allocations: {info1:?}"
        );
        assert!(info1.commits >= 3, "expected native commits: {info1:?}");
        assert!(
            info1.objects_encoded > 0
                && info1.symbols_encoded > 0
                && info1.repair_symbols_encoded > 0,
            "expected RaptorQ source + repair encoding: {info1:?}"
        );
        assert!(
            conn.fallback_execution_snapshot().events.is_empty(),
            "native ECS writes must not trigger compatibility fallbacks"
        );

        let info_pragma = conn
            .query("PRAGMA fsqlite.native_storage_info")
            .await
            .expect("query PRAGMA fsqlite.native_storage_info");
        assert_eq!(info_pragma.len(), 1);
        assert_eq!(info_pragma[0].values()[0], SqliteValue::Integer(1));
        assert_eq!(info_pragma[0].values()[1], SqliteValue::Integer(4096));

        conn.close().await.expect("close writer connection");
    });

    // Verify on-disk native layout and absence of compatibility sidecars.
    let manifest_bytes = fs::read(&db_path).expect("read manifest");
    assert_eq!(manifest_bytes.len(), NATIVE_ECS_MANIFEST_SIZE);
    assert_eq!(&manifest_bytes[..16], &NATIVE_ECS_MANIFEST_MAGIC);
    assert!(
        native_symbol_stream_path(&db_path)
            .metadata()
            .unwrap()
            .len()
            > 0
    );
    assert!(
        native_marker_stream_path(&db_path)
            .metadata()
            .unwrap()
            .len()
            > 0
    );
    assert_no_compat_sidecars(&db_path);

    // Spawn a genuinely fresh child process to reopen, query via index, and append.
    let exe = std::env::current_exe().expect("current test executable");
    let output = Command::new(exe)
        .arg("--exact")
        .arg("acceptance_1_fresh_process_child_entrypoint")
        .arg("--nocapture")
        .env(CHILD_DB_ENV, db_path.to_str().unwrap())
        .env(CHILD_MODE_ENV, "verify_and_append")
        .output()
        .expect("spawn fresh process");
    assert!(
        output.status.success(),
        "fresh child process failed:\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );

    // Reopen again in parent to confirm fresh process's native commit survived.
    block_on(async {
        let conn = Connection::open_native(
            path_str(&db_path),
            NativeOpenOptions::default()
                .with_create_if_missing(false)
                .with_read_only(true),
        )
        .await
        .expect("reopen read-only after child process");
        let rows = conn
            .query("SELECT id, code, val FROM items WHERE code = 'CODE-0999'")
            .await
            .expect("verify child row via index");
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].values()[0], SqliteValue::Integer(999));
        assert_eq!(rows[0].values()[2], SqliteValue::Integer(99900));
        let info = conn.native_storage_info().unwrap();
        assert!(info.read_only);
        assert!(info.page_reads > 0);
        conn.close().await.expect("close final read-only handle");
    });
}

#[test]
fn acceptance_2_cut_writes_at_data_repair_commit_boundaries_and_exceed_repair_budget() {
    let dir = TempDir::new().expect("tempdir");
    let base_db = dir.path().join("cut_base.fsqlite");
    // 1.5x overhead gives real RaptorQ source + repair symbols with a tight,
    // testable repair budget.
    let opts = NativeOpenOptions::default().with_repair_overhead_bps(15_000);

    // Phase 1: create database and commit C1.
    block_on(async {
        let conn = Connection::open_native(path_str(&base_db), opts.clone())
            .await
            .expect("create base native db");
        conn.execute("CREATE TABLE log (id INTEGER PRIMARY KEY, body TEXT NOT NULL)")
            .await
            .unwrap();
        conn.execute("BEGIN").await.unwrap();
        for i in 1..=10 {
            conn.execute(&format!(
                "INSERT INTO log VALUES ({i}, 'COMMIT1-ROW-{i:03}-{}')",
                "A".repeat(120)
            ))
            .await
            .unwrap();
        }
        conn.execute("COMMIT").await.unwrap();
        conn.close().await.unwrap();
    });
    let (_manifest_c1, symbols_c1, markers_c1) = snapshot_native_files(&base_db);

    // Phase 2: commit C2 on top of C1.
    block_on(async {
        let conn = Connection::open_native(
            path_str(&base_db),
            opts.clone().with_create_if_missing(false),
        )
        .await
        .expect("reopen for C2");
        conn.execute("BEGIN").await.unwrap();
        for i in 11..=30 {
            conn.execute(&format!(
                "INSERT INTO log VALUES ({i}, 'COMMIT2-ROW-{i:03}-{}')",
                "B".repeat(220)
            ))
            .await
            .unwrap();
        }
        conn.execute("COMMIT").await.unwrap();
        conn.close().await.unwrap();
    });
    let (_manifest_c2, symbols_c2, markers_c2) = snapshot_native_files(&base_db);
    assert!(symbols_c2.len() > symbols_c1.len());
    assert_eq!(
        markers_c2.len(),
        markers_c1.len() + COMMIT_MARKER_RECORD_V1_SIZE
    );

    let c2_spans = parse_symbol_stream(&symbols_c2[symbols_c1.len()..]);
    let first_c2_source = c2_spans
        .iter()
        .find(|s| !s.is_repair)
        .expect("C2 must contain source symbols");
    let first_c2_repair = c2_spans
        .iter()
        .find(|s| s.is_repair)
        .expect("C2 must contain repair symbols");

    // ── Cut 1: Data (source symbol) boundary ─────────────────────────────────
    let cut_data_db = copy_native_image(&base_db, dir.path(), "cut_data.fsqlite");
    let data_cut_len = symbols_c1.len() + first_c2_source.offset + first_c2_source.len / 2;
    fs::write(
        native_symbol_stream_path(&cut_data_db),
        &symbols_c2[..data_cut_len],
    )
    .unwrap();
    fs::write(native_marker_stream_path(&cut_data_db), &markers_c1).unwrap();
    let pre_ro_snapshot = snapshot_native_files(&cut_data_db);

    block_on(async {
        // Read-only open recovers C1 cleanly WITHOUT touching the torn tail.
        let ro = Connection::open_native(
            path_str(&cut_data_db),
            NativeOpenOptions::default()
                .with_create_if_missing(false)
                .with_read_only(true),
        )
        .await
        .expect("read-only recovery after data-boundary cut");
        let rows = ro.query("SELECT COUNT(*) FROM log").await.unwrap();
        assert_eq!(rows[0].values()[0], SqliteValue::Integer(10));
        let info = ro.native_storage_info().unwrap();
        assert!(info.recovery.symbol_tail_bytes_found > 0);
        assert!(!info.recovery.torn_tail_reconciled);
        ro.close().await.unwrap();
    });
    assert_eq!(
        snapshot_native_files(&cut_data_db),
        pre_ro_snapshot,
        "read-only recovery must not modify stream bytes"
    );

    block_on(async {
        // Read-write open verifies C1, reconciles uncommitted torn tail, and accepts new writes.
        let rw = Connection::open_native(
            path_str(&cut_data_db),
            NativeOpenOptions::default().with_create_if_missing(false),
        )
        .await
        .expect("read-write recovery after data-boundary cut");
        let rows = rw.query("SELECT COUNT(*) FROM log").await.unwrap();
        assert_eq!(rows[0].values()[0], SqliteValue::Integer(10));
        let info = rw.native_storage_info().unwrap();
        assert!(info.recovery.symbol_tail_bytes_found > 0);
        assert!(info.recovery.torn_tail_reconciled);
        rw.execute("INSERT INTO log VALUES (100, 'POST-RECOVERY-C3')")
            .await
            .expect("new write after torn-tail reconciliation");
        rw.close().await.unwrap();
    });

    // ── Cut 2a: Repair symbol write-cut boundary (before marker) ─────────────
    let cut_repair_db = copy_native_image(&base_db, dir.path(), "cut_repair_tail.fsqlite");
    let repair_cut_len = symbols_c1.len() + first_c2_repair.offset + first_c2_repair.len / 2;
    fs::write(
        native_symbol_stream_path(&cut_repair_db),
        &symbols_c2[..repair_cut_len],
    )
    .unwrap();
    fs::write(native_marker_stream_path(&cut_repair_db), &markers_c1).unwrap();
    block_on(async {
        let conn = Connection::open_native(
            path_str(&cut_repair_db),
            NativeOpenOptions::default()
                .with_create_if_missing(false)
                .with_read_only(true),
        )
        .await
        .expect("recovery after repair-boundary cut");
        let rows = conn.query("SELECT COUNT(*) FROM log").await.unwrap();
        assert_eq!(rows[0].values()[0], SqliteValue::Integer(10));
        let info = conn.native_storage_info().unwrap();
        assert!(info.recovery.symbol_tail_bytes_found > 0);
        conn.close().await.unwrap();
    });

    // ── Cut 2b: Committed source-symbol damage within repair budget ──────────
    // Find C2's capsule object (the object with the largest symbol count in C2).
    let mut c2_by_obj: std::collections::BTreeMap<_, Vec<&ParsedSymbolSpan>> =
        std::collections::BTreeMap::new();
    for span in &c2_spans {
        c2_by_obj
            .entry(span.record.object_id)
            .or_default()
            .push(span);
    }
    let (&capsule_obj_id, capsule_spans) = c2_by_obj
        .iter()
        .max_by_key(|(_, spans)| spans.len())
        .expect("C2 capsule object");
    let capsule_sources: Vec<_> = capsule_spans
        .iter()
        .filter(|s| !s.is_repair)
        .copied()
        .collect();
    let capsule_repairs: Vec<_> = capsule_spans
        .iter()
        .filter(|s| s.is_repair)
        .copied()
        .collect();
    assert!(
        !capsule_sources.is_empty() && !capsule_repairs.is_empty(),
        "C2 capsule must have both source ({}) and repair ({}) symbols",
        capsule_sources.len(),
        capsule_repairs.len()
    );

    let repairable_db = copy_native_image(&base_db, dir.path(), "repairable_damage.fsqlite");
    let mut damaged_symbols = symbols_c2.clone();
    // Flip a payload byte inside one committed source symbol (CRC/BLAKE3 erasure).
    let victim_payload_pos = symbols_c1.len() + capsule_sources[0].offset + 51 + 7;
    damaged_symbols[victim_payload_pos] ^= 0xFF;
    fs::write(native_symbol_stream_path(&repairable_db), &damaged_symbols).unwrap();

    block_on(async {
        let conn = Connection::open_native(
            path_str(&repairable_db),
            NativeOpenOptions::default()
                .with_create_if_missing(false)
                .with_read_only(true),
        )
        .await
        .expect("committed source-symbol erasure within budget must be repaired by RaptorQ");
        let rows = conn.query("SELECT COUNT(*) FROM log").await.unwrap();
        assert_eq!(rows[0].values()[0], SqliteValue::Integer(30));
        let info = conn.native_storage_info().unwrap();
        assert_eq!(info.recovery.erased_symbols, 1);
        assert!(
            info.recovery.repaired_objects >= 1 && info.repair_reconstructions >= 1,
            "expected RaptorQ repair reconstruction telemetry: {info:?}"
        );
        conn.close().await.unwrap();
    });

    // ── Cut 3: Commit (marker) boundary ──────────────────────────────────────
    let cut_commit_db = copy_native_image(&base_db, dir.path(), "cut_commit.fsqlite");
    // All C2 symbols are present, but C2's commit marker is torn mid-record.
    let marker_cut_len = markers_c1.len() + (COMMIT_MARKER_RECORD_V1_SIZE / 2);
    fs::write(
        native_marker_stream_path(&cut_commit_db),
        &markers_c2[..marker_cut_len],
    )
    .unwrap();
    block_on(async {
        let conn = Connection::open_native(
            path_str(&cut_commit_db),
            NativeOpenOptions::default()
                .with_create_if_missing(false)
                .with_read_only(true),
        )
        .await
        .expect("recovery after commit-marker boundary cut");
        let rows = conn.query("SELECT COUNT(*) FROM log").await.unwrap();
        assert_eq!(
            rows[0].values()[0],
            SqliteValue::Integer(10),
            "uncommitted C2 symbols must not become visible when C2 marker is torn"
        );
        let info = conn.native_storage_info().unwrap();
        assert_eq!(
            info.recovery.marker_tail_bytes_found,
            u64::try_from(COMMIT_MARKER_RECORD_V1_SIZE / 2).unwrap()
        );
        conn.close().await.unwrap();
    });

    // ── Exceed repair budget -> distinct FrankenError::RepairBudgetExceeded ──
    let over_budget_db = copy_native_image(&base_db, dir.path(), "over_repair_budget.fsqlite");
    let mut unrepairable_symbols = symbols_c2.clone();
    // Corrupt ALL repair symbols + one source symbol of C2's capsule so fewer
    // than K intact symbols remain (strictly exceeding repair budget).
    for span in capsule_repairs
        .iter()
        .chain(std::iter::once(&capsule_sources[0]))
    {
        let pos = symbols_c1.len() + span.offset + 51 + 11;
        unrepairable_symbols[pos] ^= 0xA5;
    }
    fs::write(
        native_symbol_stream_path(&over_budget_db),
        &unrepairable_symbols,
    )
    .unwrap();
    let before_over_budget = snapshot_native_files(&over_budget_db);

    block_on(async {
        let err = Connection::open_native(
            path_str(&over_budget_db),
            NativeOpenOptions::default().with_create_if_missing(false),
        )
        .await
        .expect_err("exceeding repair budget must fail closed");
        assert!(
            err.is_repair_budget_exceeded(),
            "expected distinct FrankenError::RepairBudgetExceeded for {capsule_obj_id}, got: {err:?}"
        );
        assert_eq!(
            err.extended_error_code(),
            SQLITE_CORRUPT_REPAIR_BUDGET,
            "expected distinct extended code SQLITE_CORRUPT_REPAIR_BUDGET"
        );
        match err {
            FrankenError::RepairBudgetExceeded {
                surviving_symbols,
                required_symbols,
                ..
            } => {
                assert!(surviving_symbols < required_symbols);
            }
            other => panic!("unexpected error variant: {other:?}"),
        }
    });
    assert_eq!(
        snapshot_native_files(&over_budget_db),
        before_over_budget,
        "failed over-budget recovery must not modify on-disk bytes"
    );
}

#[test]
fn acceptance_3_wrong_format_incompatible_options_and_missing_or_wrong_key_preserve_bytes() {
    let dir = TempDir::new().expect("tempdir");

    // ── 1. Ordinary SQLite compatibility file preserved untouched ────────────
    let compat_db = dir.path().join("ordinary_sqlite.db");
    block_on(async {
        let conn = Connection::open(compat_db.to_str().unwrap())
            .await
            .expect("create ordinary SQLite compat database");
        conn.execute("CREATE TABLE t (k INTEGER PRIMARY KEY, v TEXT)")
            .await
            .unwrap();
        conn.execute("INSERT INTO t VALUES (1, 'compat-preserved')")
            .await
            .unwrap();
        conn.close().await.unwrap();
    });
    let compat_before = fs::read(&compat_db).expect("read compat db bytes");
    assert_eq!(&compat_before[..16], b"SQLite format 3\0");

    block_on(async {
        let err = Connection::open_native(path_str(&compat_db), NativeOpenOptions::default())
            .await
            .expect_err("open_native must refuse ordinary SQLite compatibility file");
        assert!(
            matches!(err, FrankenError::NotADatabase { .. }),
            "expected NotADatabase for ordinary SQLite file, got {err:?}"
        );
    });
    assert_eq!(
        fs::read(&compat_db).unwrap(),
        compat_before,
        "ordinary SQLite file bytes must remain untouched"
    );
    assert!(!native_symbol_stream_path(&compat_db).exists());
    assert!(!native_marker_stream_path(&compat_db).exists());

    // Confirm ordinary SQLite file still opens and reads identically.
    block_on(async {
        let conn = Connection::open(compat_db.to_str().unwrap())
            .await
            .expect("reopen ordinary SQLite database");
        let rows = conn.query("SELECT v FROM t WHERE k = 1").await.unwrap();
        assert_eq!(
            rows[0].values()[0],
            SqliteValue::Text("compat-preserved".into())
        );
        conn.close().await.unwrap();
    });

    // ── 2. Incompatible options fail preflight before creating any files ─────
    let fresh_rejected = dir.path().join("never_created.fsqlite");
    for bad_mode in [
        NativeWalProtectionMode::CompatibleSqliteWal,
        NativeWalProtectionMode::CompatibleWalFecSidecar,
        NativeWalProtectionMode::RollbackJournal,
    ] {
        block_on(async {
            let err = Connection::open_native(
                path_str(&fresh_rejected),
                NativeOpenOptions::default().with_wal_protection(bad_mode),
            )
            .await
            .expect_err("incompatible WAL/journal mode must be rejected before creating files");
            assert!(
                matches!(err, FrankenError::Unsupported),
                "expected Unsupported for {bad_mode:?}, got {err:?}"
            );
        });
        assert!(!fresh_rejected.exists());
        assert!(!native_symbol_stream_path(&fresh_rejected).exists());
        assert!(!native_marker_stream_path(&fresh_rejected).exists());
    }

    // ── 3. Encrypted native ECS: missing key, wrong key, wrong mode, wrong format ─
    let enc_db = dir.path().join("encrypted_native.fsqlite");
    let good_key = [0xA5_u8; 32];
    let wrong_key = [0x5A_u8; 32];
    let sentinel = "TOP_SECRET_NATIVE_ECS_PAYLOAD_9911";

    block_on(async {
        let conn = Connection::open_native(
            path_str(&enc_db),
            NativeOpenOptions::default().with_encryption_key(good_key),
        )
        .await
        .expect("create encrypted native ECS database");
        conn.execute("CREATE TABLE secrets (id INTEGER PRIMARY KEY, body TEXT NOT NULL)")
            .await
            .unwrap();
        conn.execute(&format!("INSERT INTO secrets VALUES (1, '{sentinel}')"))
            .await
            .unwrap();
        let info = conn.native_storage_info().unwrap();
        assert!(info.encrypted && info.authenticated_symbols);
        conn.close().await.unwrap();
    });

    let enc_snapshot = snapshot_native_files(&enc_db);
    // Ciphertext confidentiality check: sentinel plaintext must NOT appear in
    // either the manifest or the on-disk symbol stream.
    assert!(
        !enc_snapshot
            .0
            .windows(sentinel.len())
            .any(|w| w == sentinel.as_bytes()),
        "manifest must not leak plaintext"
    );
    assert!(
        !enc_snapshot
            .1
            .windows(sentinel.len())
            .any(|w| w == sentinel.as_bytes()),
        "encrypted symbol stream must not contain plaintext sentinel"
    );

    // 3a. Ordinary compatibility Connection::open must reject native ECS manifest without mutating bytes.
    block_on(async {
        let err = Connection::open(enc_db.to_str().unwrap())
            .await
            .expect_err("ordinary Connection::open must refuse native ECS manifest");
        assert!(
            matches!(
                err,
                FrankenError::NotADatabase { .. } | FrankenError::InvalidDatabaseHeader { .. }
            ),
            "expected SQLITE_NOTADB as from stock, got {err:?}"
        );
    });
    assert_eq!(snapshot_native_files(&enc_db), enc_snapshot);

    // 3b. Missing required key -> AuthDenied, zero bytes modified.
    block_on(async {
        let err = Connection::open_native(path_str(&enc_db), NativeOpenOptions::default())
            .await
            .expect_err("missing encryption key must fail");
        assert!(
            matches!(err, FrankenError::AuthDenied),
            "expected AuthDenied for missing key, got {err:?}"
        );
    });
    assert_eq!(snapshot_native_files(&enc_db), enc_snapshot);

    // 3c. Wrong key -> AuthDenied, zero bytes modified.
    block_on(async {
        let err = Connection::open_native(
            path_str(&enc_db),
            NativeOpenOptions::default().with_encryption_key(wrong_key),
        )
        .await
        .expect_err("wrong encryption key must fail");
        assert!(
            matches!(err, FrankenError::AuthDenied),
            "expected AuthDenied for wrong key, got {err:?}"
        );
    });
    assert_eq!(snapshot_native_files(&enc_db), enc_snapshot);

    // 3d. Incompatible encryption mode (auth-only vs full AEAD) -> Unsupported, zero bytes modified.
    block_on(async {
        let err = Connection::open_native(
            path_str(&enc_db),
            NativeOpenOptions::default().with_auth_key(good_key),
        )
        .await
        .expect_err("mismatched auth-only mode on encrypted native DB must fail");
        assert!(
            matches!(err, FrankenError::Unsupported),
            "expected Unsupported for auth-only mode on encrypted DB, got {err:?}"
        );
    });
    assert_eq!(snapshot_native_files(&enc_db), enc_snapshot);

    // 3e. Mismatched page_size / repair_overhead_bps -> TypeMismatch, zero bytes modified.
    block_on(async {
        let err_ps = Connection::open_native(
            path_str(&enc_db),
            NativeOpenOptions::default()
                .with_encryption_key(good_key)
                .with_page_size(8192),
        )
        .await
        .expect_err("mismatched page_size must fail");
        assert!(matches!(err_ps, FrankenError::TypeMismatch { .. }));

        let err_bps = Connection::open_native(
            path_str(&enc_db),
            NativeOpenOptions::default()
                .with_encryption_key(good_key)
                .with_repair_overhead_bps(12_500),
        )
        .await
        .expect_err("mismatched repair_overhead_bps must fail");
        assert!(matches!(err_bps, FrankenError::TypeMismatch { .. }));
    });
    assert_eq!(snapshot_native_files(&enc_db), enc_snapshot);

    // 3f. Reopen with correct key, verify data AND verify runtime incompatible PRAGMAs leave bytes & config untouched.
    block_on(async {
        let conn = Connection::open_native(
            path_str(&enc_db),
            NativeOpenOptions::default().with_encryption_key(good_key),
        )
        .await
        .expect("reopen encrypted native DB with correct key");
        let rows = conn
            .query("SELECT body FROM secrets WHERE id = 1")
            .await
            .unwrap();
        assert_eq!(rows[0].values()[0], SqliteValue::Text(sentinel.into()));

        for bad_pragma in [
            "PRAGMA journal_mode = wal",
            "PRAGMA journal_mode = delete",
            "PRAGMA raptorq_repair_symbols = 2",
            "PRAGMA key = 'override'",
            "PRAGMA rekey = 'override2'",
        ] {
            let err = conn
                .execute(bad_pragma)
                .await
                .expect_err(&format!("{bad_pragma} must fail on native ECS"));
            assert!(
                matches!(err, FrankenError::Unsupported),
                "expected Unsupported for `{bad_pragma}`, got {err:?}"
            );
        }

        // Observed configuration remains completely unchanged.
        assert_eq!(
            conn.query("PRAGMA journal_mode").await.unwrap()[0].values()[0],
            SqliteValue::Text("native_ecs".into())
        );
        assert_eq!(
            conn.query("PRAGMA fsqlite.storage_backend").await.unwrap()[0].values()[0],
            SqliteValue::Text("native_ecs".into())
        );
        assert_eq!(
            conn.query("PRAGMA raptorq_repair_symbols").await.unwrap()[0].values()[0],
            SqliteValue::Integer(0)
        );
        let info = conn.native_storage_info().unwrap();
        assert!(info.encrypted && info.authenticated_symbols);
        assert_eq!(info.commits, 0, "rejected pragmas must not commit");
        conn.close().await.unwrap();
    });
    assert_eq!(
        snapshot_native_files(&enc_db),
        enc_snapshot,
        "read + rejected pragmas must not modify any native ECS bytes"
    );
    assert_no_compat_sidecars(&enc_db);

    // ── 4. Key supplied for an unencrypted native ECS database -> rejected ───
    let plain_db = dir.path().join("plain_native.fsqlite");
    block_on(async {
        let conn = Connection::open_native(path_str(&plain_db), NativeOpenOptions::default())
            .await
            .unwrap();
        conn.execute("CREATE TABLE p (x INTEGER)").await.unwrap();
        conn.close().await.unwrap();
    });
    let plain_snapshot = snapshot_native_files(&plain_db);
    block_on(async {
        let err = Connection::open_native(
            path_str(&plain_db),
            NativeOpenOptions::default().with_encryption_key(good_key),
        )
        .await
        .expect_err("supplying encryption key for unencrypted native DB must fail");
        assert!(matches!(err, FrankenError::Unsupported));
        let err2 = Connection::open_native(
            path_str(&plain_db),
            NativeOpenOptions::default()
                .with_wal_protection(NativeWalProtectionMode::CompatibleWalFecSidecar),
        )
        .await
        .expect_err("incompatible WAL-FEC option on existing native DB must fail");
        assert!(matches!(err2, FrankenError::Unsupported));
    });
    assert_eq!(snapshot_native_files(&plain_db), plain_snapshot);
}
