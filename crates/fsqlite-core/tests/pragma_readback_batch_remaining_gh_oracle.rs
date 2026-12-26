#![recursion_limit = "512"]

//! bd-gh-pragma-readback batch — end-to-end oracle census of the sub-issues that
//! the July triage filed but that later work may have already closed:
//!
//! - #236 reverse_unordered_selects — readback AND the scan-reversal effect
//! - #273 locking_mode — text readback ("normal"/"exclusive")
//! - #274 synchronous — INTEGER codes (not names), assignment emits no row
//! - #275 cache_spill — set/get readback (OFF -> 0)
//! - #277 secure_delete — 0 / 1 (ON) / 2 (FAST)
//! - #279 threads — set/get readback
//! - #280 soft_heap_limit / hard_heap_limit — set/get readback
//!
//! Each is pinned differentially against the live rusqlite oracle (SQLite
//! 3.46.1). Where frank's *default* legitimately diverges from stock for
//! model reasons (e.g. synchronous default NORMAL vs FULL, cache_spill default
//! derived from a different cache size), only the unambiguous post-assignment
//! behavior is compared — mirroring the bd-ji5oe trusted_schema-default caveat.

use fsqlite_core::connection::Connection;
use fsqlite_types::value::SqliteValue;

fn tag_f(v: &SqliteValue) -> String {
    match v {
        SqliteValue::Null => "NULL".to_owned(),
        SqliteValue::Integer(n) => n.to_string(),
        SqliteValue::Float(f) => format!("{f}"),
        SqliteValue::Text(s) => format!("'{}'", s.to_ascii_lowercase()),
        SqliteValue::Blob(b) => {
            format!(
                "X'{}'",
                b.iter().map(|x| format!("{x:02X}")).collect::<String>()
            )
        }
    }
}
fn tag_r(v: &rusqlite::types::Value) -> String {
    match v {
        rusqlite::types::Value::Null => "NULL".to_owned(),
        rusqlite::types::Value::Integer(n) => n.to_string(),
        rusqlite::types::Value::Real(f) => format!("{f}"),
        rusqlite::types::Value::Text(s) => format!("'{}'", s.to_ascii_lowercase()),
        rusqlite::types::Value::Blob(b) => {
            format!(
                "X'{}'",
                b.iter().map(|x| format!("{x:02X}")).collect::<String>()
            )
        }
    }
}

async fn fq(f: &Connection, sql: &str) -> Vec<Vec<String>> {
    f.query(sql)
        .await
        .map_err(|e| ("frank query", sql, e))
        .unwrap()
        .iter()
        .map(|r| r.values().iter().map(tag_f).collect())
        .collect()
}
fn rq(r: &rusqlite::Connection, sql: &str) -> Vec<Vec<String>> {
    let mut st = r.prepare(sql).unwrap();
    let n = st.column_count();
    st.query_map([], |row| {
        Ok((0..n)
            .map(|i| tag_r(&row.get_unwrap::<_, rusqlite::types::Value>(i)))
            .collect())
    })
    .unwrap()
    .collect::<Result<Vec<_>, _>>()
    .unwrap()
}

/// Ordered comparison (row order is significant — for scan-order tests).
async fn agree_ordered(f: &Connection, r: &rusqlite::Connection, sql: &str) {
    let fr = fq(f, sql).await;
    let rr = rq(r, sql);
    assert_eq!(fr, rr, "ordered divergence on `{sql}`");
}

/// Exec on both, ignoring output (for setup / assignment statements).
async fn exec_both(f: &Connection, r: &rusqlite::Connection, sql: &str) {
    f.execute(sql)
        .await
        .map_err(|e| ("frank exec", sql, e))
        .unwrap();
    r.execute_batch(sql)
        .map_err(|e| ("rusqlite exec", sql, e))
        .unwrap();
}

/// List pragmas and stat queries must return exactly one TEXT column per row.
async fn text_column(f: &Connection, sql: &str) -> Vec<String> {
    f.query(sql)
        .await
        .map_err(|e| (sql, e))
        .unwrap()
        .iter()
        .map(|row| match row.values() {
            [SqliteValue::Text(s)] => Ok(s.to_string()),
            other => Err((sql, other)),
        })
        .collect::<Result<_, _>>()
        .unwrap()
}

/// #236: reverse_unordered_selects flips the scan direction of an ORDER-BY-less
/// SELECT (and the bare readback agrees).
#[test]
fn reverse_unordered_selects_effect_and_readback_gh236() {
    asupersync::test_utils::run_test(|| async {
        let f = Connection::open(":memory:").await.unwrap();
        let r = rusqlite::Connection::open_in_memory().unwrap();
        exec_both(&f, &r, "CREATE TABLE t(a INTEGER PRIMARY KEY, b TEXT)").await;
        exec_both(&f, &r, "INSERT INTO t VALUES (1,'x'),(2,'y'),(3,'z')").await;
        agree_ordered(&f, &r, "PRAGMA reverse_unordered_selects").await; // 0
        agree_ordered(&f, &r, "SELECT a FROM t").await; // 1,2,3
        exec_both(&f, &r, "PRAGMA reverse_unordered_selects=ON").await;
        agree_ordered(&f, &r, "PRAGMA reverse_unordered_selects").await; // 1
        agree_ordered(&f, &r, "SELECT a FROM t").await; // 3,2,1
        exec_both(&f, &r, "PRAGMA reverse_unordered_selects=OFF").await;
        agree_ordered(&f, &r, "SELECT a FROM t").await; // 1,2,3
    });
}

/// #273: locking_mode readback is text and agrees. The filed bug — an EMPTY
/// readback — is fixed; locking_mode now reports its mode.
///
/// One SQLite quirk is deliberately NOT pinned: `PRAGMA locking_mode=NORMAL`
/// issued while EXCLUSIVE echoes the still-in-effect "exclusive" (SQLite keeps
/// the exclusive lock until the next non-exclusive access). That is an artifact
/// of SQLite's Shared/Reserved/Pending/Exclusive lock-escalation protocol,
/// which FrankenSQLite deliberately does not implement (MVCC handles
/// concurrency at the page level), so frank honestly reports "normal"
/// immediately. Only lock-model-independent behavior is compared here.
#[test]
fn locking_mode_readback_gh273() {
    asupersync::test_utils::run_test(|| async {
        let f = Connection::open(":memory:").await.unwrap();
        let r = rusqlite::Connection::open_in_memory().unwrap();
        agree_ordered(&f, &r, "PRAGMA locking_mode").await; // normal (default)
        agree_ordered(&f, &r, "PRAGMA locking_mode=EXCLUSIVE").await; // exclusive
        agree_ordered(&f, &r, "PRAGMA locking_mode").await; // exclusive
        // (the =NORMAL transition echo is the lock-protocol quirk noted above)
        exec_both(&f, &r, "PRAGMA locking_mode=NORMAL").await;
        agree_ordered(&f, &r, "PRAGMA locking_mode").await; // normal
    });
}

/// #274: synchronous returns INTEGER codes and assignment emits no row.
#[test]
fn synchronous_integer_codes_gh274() {
    asupersync::test_utils::run_test(|| async {
        let f = Connection::open(":memory:").await.unwrap();
        let r = rusqlite::Connection::open_in_memory().unwrap();
        // Assignment: zero rows on both engines.
        assert!(
            fq(&f, "PRAGMA synchronous=FULL").await.is_empty(),
            "assign emits no row"
        );
        assert!(rq(&r, "PRAGMA synchronous=FULL").is_empty());
        agree_ordered(&f, &r, "PRAGMA synchronous").await; // 2
        exec_both(&f, &r, "PRAGMA synchronous=OFF").await;
        agree_ordered(&f, &r, "PRAGMA synchronous").await; // 0
        exec_both(&f, &r, "PRAGMA synchronous=NORMAL").await;
        agree_ordered(&f, &r, "PRAGMA synchronous").await; // 1
        exec_both(&f, &r, "PRAGMA synchronous=EXTRA").await;
        agree_ordered(&f, &r, "PRAGMA synchronous").await; // 3
        exec_both(&f, &r, "PRAGMA synchronous=2").await;
        agree_ordered(&f, &r, "PRAGMA synchronous").await; // 2
    });
}

/// #275: cache_spill OFF reads back 0.
#[test]
fn cache_spill_readback_gh275() {
    asupersync::test_utils::run_test(|| async {
        let f = Connection::open(":memory:").await.unwrap();
        let r = rusqlite::Connection::open_in_memory().unwrap();
        exec_both(&f, &r, "PRAGMA cache_spill=OFF").await;
        agree_ordered(&f, &r, "PRAGMA cache_spill").await; // 0
    });
}

/// #277: secure_delete reports 0 / 1 (ON) / 2 (FAST).
#[test]
fn secure_delete_states_gh277() {
    asupersync::test_utils::run_test(|| async {
        let f = Connection::open(":memory:").await.unwrap();
        let r = rusqlite::Connection::open_in_memory().unwrap();
        exec_both(&f, &r, "PRAGMA secure_delete=FAST").await;
        agree_ordered(&f, &r, "PRAGMA secure_delete").await; // 2
        exec_both(&f, &r, "PRAGMA secure_delete=ON").await;
        agree_ordered(&f, &r, "PRAGMA secure_delete").await; // 1
        exec_both(&f, &r, "PRAGMA secure_delete=OFF").await;
        agree_ordered(&f, &r, "PRAGMA secure_delete").await; // 0
    });
}

/// #279: threads set/get round-trips.
#[test]
fn threads_readback_gh279() {
    asupersync::test_utils::run_test(|| async {
        let f = Connection::open(":memory:").await.unwrap();
        let r = rusqlite::Connection::open_in_memory().unwrap();
        exec_both(&f, &r, "PRAGMA threads=4").await;
        agree_ordered(&f, &r, "PRAGMA threads").await; // 4
        exec_both(&f, &r, "PRAGMA threads=0").await;
        agree_ordered(&f, &r, "PRAGMA threads").await; // 0
    });
}

/// Serializes `heap_limit_readback_gh280` (which temporarily sets SQLite's
/// process-global `hard_heap_limit`) against sibling tests that allocate
/// larger page buffers (e.g. `page_size = 65536`) in the same test binary.
static PROCESS_HEAP_LIMIT_GUARD: std::sync::RwLock<()> = std::sync::RwLock::new(());

/// #280: soft_heap_limit / hard_heap_limit set/get round-trip. These are
/// process-global in both engines but each reads its own independent store.
#[test]
fn heap_limit_readback_gh280() {
    let _guard = PROCESS_HEAP_LIMIT_GUARD
        .write()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    asupersync::test_utils::run_test(|| async {
        let f = Connection::open(":memory:").await.unwrap();
        let r = rusqlite::Connection::open_in_memory().unwrap();
        exec_both(&f, &r, "PRAGMA soft_heap_limit=1000000").await;
        agree_ordered(&f, &r, "PRAGMA soft_heap_limit").await; // 1000000
        exec_both(&f, &r, "PRAGMA hard_heap_limit=2000000").await;
        agree_ordered(&f, &r, "PRAGMA hard_heap_limit").await; // 2000000
        // Restore unlimited heap limits so sibling tests in this process never
        // observe a 2 MB hard cap (SQLITE_NOMEM on 64 KiB page-size checks).
        exec_both(&f, &r, "PRAGMA hard_heap_limit=0").await;
        agree_ordered(&f, &r, "PRAGMA hard_heap_limit").await; // 0
        exec_both(&f, &r, "PRAGMA soft_heap_limit=0").await;
        agree_ordered(&f, &r, "PRAGMA soft_heap_limit").await; // 0
    });
}

/// bd-smlsq: SQLite refuses no value of its own settings. It takes the number
/// at the front of the text, or a word that it knows, and 0, "off" or the
/// present value where there is neither. So `busy_timeout = '5000'` and
/// `foreign_keys = yes` work, and `foreign_keys = maybe` turns the checks off.
///
/// Left out: the heap limits, which belong to the process; `mmap_size`, which
/// has no answer for a database in memory; and the spellings `-0x10` and `1e3`,
/// which SQLite reads as 0 and 1, and we as the numbers that they are. So is
/// `temp_store = 0x10`, where SQLite looks at the first character alone: 0
/// there, and 1 from the 16 here.
#[test]
fn settings_take_any_value_as_stock() {
    const SETTINGS: &[&str] = &[
        "user_version",
        "application_id",
        "schema_version",
        "busy_timeout",
        "cache_size",
        "default_cache_size",
        "cache_spill",
        "page_size",
        "max_page_count",
        "journal_size_limit",
        "auto_vacuum",
        "temp_store",
        "threads",
        "wal_autocheckpoint",
        "analysis_limit",
        "secure_delete",
        "synchronous",
        "foreign_keys",
        "defer_foreign_keys",
        "recursive_triggers",
        "query_only",
        "writable_schema",
        "ignore_check_constraints",
        "read_uncommitted",
        "reverse_unordered_selects",
        "automatic_index",
        "checkpoint_fullfsync",
        "fullfsync",
        "legacy_alter_table",
        "trusted_schema",
        "cell_size_check",
        "short_column_names",
        "full_column_names",
        "count_changes",
        "empty_result_callbacks",
    ];
    // Words stand between the numbers, so that "leaves it alone" and "makes it
    // 0" can be told apart.
    const VALUES: &[&str] = &[
        "7",
        "x",
        "'7'",
        "''",
        "\"7\"",
        "' 5'",
        "3",
        "'5 '",
        "'x'",
        "1",
        "maybe",
        "'1'",
        "0",
        "2",
        "'0'",
        "'2'",
        "-1",
        "yes",
        "'-1'",
        "- 5",
        "+5",
        "'+5'",
        "on",
        "0x10",
        "off",
        "'0x10'",
        "'-0x10'",
        "1.9",
        "true",
        "'1.9'",
        "'12abc'",
        "no",
        "'YES'",
        "false",
        "full",
        "extra",
        "normal",
        "file",
        "none",
        "memory",
        "incremental",
        "default",
        "fast",
        "255",
        "256",
        "257",
        "1024",
        "'1024'",
        "1000",
        "2147483647",
        "2147483648",
        "'2147483648'",
        "-2147483648",
        "-2147483649",
        "4294967297",
        "9223372036854775807",
        "9223372036854775808",
        "'9223372036854775808'",
        "'-9223372036854775809'",
    ];
    let _guard = PROCESS_HEAP_LIMIT_GUARD
        .read()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    asupersync::test_utils::run_test(|| async {
        let open = || async {
            (
                Connection::open(":memory:").await.unwrap(),
                rusqlite::Connection::open_in_memory().unwrap(),
            )
        };
        let mut differences = Vec::new();
        for setting in SETTINGS {
            let (mut f, mut r) = open().await;
            if *setting == "defer_foreign_keys" {
                // It ends with the transaction.
                exec_both(&f, &r, "BEGIN").await;
            }
            for value in VALUES {
                if (*setting, *value) == ("temp_store", "0x10") {
                    continue;
                }
                if matches!(*setting, "page_size" | "auto_vacuum") {
                    // These count only for a database without any page.
                    (f, r) = open().await;
                }
                let assignment = format!("PRAGMA {setting} = {value}");
                let question = format!("PRAGMA {setting}");
                let stock = (rq(&r, &assignment), rq(&r, &question));
                let mut expected = stock.clone();
                if *setting == "synchronous" && matches!(&*stock.1[0][0], "4" | "5" | "6") {
                    // A level that has no name counts as FULL here.
                    expected.1 = vec![vec!["2".to_owned()]];
                }
                let ours = (fq(&f, &assignment).await, fq(&f, &question).await);
                if ours != expected {
                    differences.push(format!("{assignment}: {ours:?}, stock {stock:?}"));
                }
            }
        }
        assert!(differences.is_empty(), "{}", differences.join("\n"));
    });
}

/// bd-smlsq: SQLite takes the first journal mode whose name begins with the
/// text, so `w` is WAL and an empty text DELETE, and with any other word it only
/// answers which mode it is. A checkpoint is passive unless the word is one of
/// the other modes, of which NOOP only counts the frames.
#[test]
fn journal_modes_and_checkpoints_take_any_word_as_stock() {
    const WORDS: &[&str] = &[
        "w", "WA", "walx", "'WAL'", "\"wal\"", "'wal '", "' wal'", "d", "deletes", "p", "PERS",
        "o", "of", "on", "t", "trunc", "m", "mem", "''", "\"\"", "0", "1", "-1", "foo", "default",
    ];
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().unwrap();
        let path = |name: &str| dir.path().join(name).to_str().unwrap().to_owned();
        let f = Connection::open(path("ours.db")).await.unwrap();
        let r = rusqlite::Connection::open(path("stock.db")).unwrap();
        for before in ["delete", "wal"] {
            for word in WORDS {
                agree_ordered(&f, &r, &format!("PRAGMA journal_mode = {before}")).await;
                agree_ordered(&f, &r, &format!("PRAGMA journal_mode = {word}")).await;
                agree_ordered(&f, &r, "PRAGMA journal_mode").await;
            }
        }

        agree_ordered(&f, &r, "PRAGMA journal_mode = delete").await;
        exec_both(&f, &r, "CREATE TABLE t(a)").await;
        agree_ordered(&f, &r, "PRAGMA wal_checkpoint(noop)").await;
        agree_ordered(&f, &r, "PRAGMA journal_mode = wal").await;
        agree_ordered(&f, &r, "PRAGMA wal_checkpoint(noop)").await;
        // Before each of these, new frames; the last ones have copied none.
        for word in ["foo", "1", "''", "-1", "ful", "off", "NOOP", "'noop'"] {
            agree_ordered(&f, &r, "PRAGMA wal_checkpoint = truncate").await;
            exec_both(&f, &r, "INSERT INTO t VALUES (1)").await;
            exec_both(&f, &r, "INSERT INTO t VALUES (2)").await;
            agree_ordered(&f, &r, &format!("PRAGMA wal_checkpoint = {word}")).await;
            agree_ordered(&f, &r, "PRAGMA wal_checkpoint(noop)").await;
        }
        assert_eq!(fq(&f, "PRAGMA wal_checkpoint(noop)").await, [["0", "2", "0"]]);

        // An idle connection counts what another one has written since.
        let f2 = Connection::open(path("ours.db")).await.unwrap();
        let r2 = rusqlite::Connection::open(path("stock.db")).unwrap();
        agree_ordered(&f2, &r2, "SELECT count(*) FROM t").await;
        exec_both(&f, &r, "INSERT INTO t VALUES (3)").await;
        agree_ordered(&f2, &r2, "PRAGMA wal_checkpoint(noop)").await;
        agree_ordered(&f, &r, "PRAGMA wal_checkpoint").await;
        agree_ordered(&f2, &r2, "PRAGMA wal_checkpoint(noop)").await;

        // Asking changes nothing inside of a transaction either.
        exec_both(&f, &r, "BEGIN IMMEDIATE").await;
        exec_both(&f, &r, "INSERT INTO t VALUES (4)").await;
        agree_ordered(&f, &r, "PRAGMA journal_mode = foo").await;
        exec_both(&f, &r, "COMMIT").await;
        agree_ordered(&f2, &r2, "SELECT count(*), sum(a) FROM t").await;
    });
}

fn stock_err_msg(err: &rusqlite::Error) -> String {
    match err {
        rusqlite::Error::SqlInputError { msg, .. } | rusqlite::Error::SqliteFailure(_, Some(msg)) => {
            msg.clone()
        }
        other => other.to_string(),
    }
}

fn frank_err_msg(err: &fsqlite_error::FrankenError) -> String {
    let raw = err.to_string();
    raw.split(" in ").next().unwrap_or(&raw).to_owned()
}

fn rq_outcome(r: &rusqlite::Connection, sql: &str) -> Result<Vec<Vec<String>>, String> {
    let mut st = r.prepare(sql).map_err(|err| stock_err_msg(&err))?;
    let n = st.column_count();
    let rows = st
        .query_map([], |row| {
            Ok((0..n)
                .map(|i| tag_r(&row.get_unwrap::<_, rusqlite::types::Value>(i)))
                .collect())
        })
        .map_err(|err| stock_err_msg(&err))?
        .collect::<Result<Vec<_>, _>>()
        .map_err(|err| stock_err_msg(&err))?;
    Ok(rows)
}

async fn fq_outcome(f: &Connection, sql: &str) -> Result<Vec<Vec<String>>, String> {
    let rows = f.query(sql).await.map_err(|err| frank_err_msg(&err))?;
    Ok(rows
        .iter()
        .map(|row| row.values().iter().map(tag_f).collect())
        .collect())
}

async fn agree_outcome(f: &Connection, r: &rusqlite::Connection, label: &str, sql: &str) {
    let fr = fq_outcome(f, sql).await;
    let rr = rq_outcome(r, sql);
    assert_eq!(fr, rr, "divergence on [{label}] `{sql}`");
}

async fn agree_exec_err(f: &Connection, r: &rusqlite::Connection, label: &str, sql: &str) {
    let fr = f.execute(sql).await.map(|_| ()).map_err(|e| frank_err_msg(&e));
    let rr = r.execute(sql, []).map(|_| ()).map_err(|e| stock_err_msg(&e));
    assert_eq!(fr, rr, "exec outcome divergence on [{label}] `{sql}`");
}

async fn run_max_page_count_read_set_clamp_tvf_oracle(file_backed: bool) {
    let dir = tempfile::tempdir().unwrap();
    let (f, r, f_main_path) = if file_backed {
        let fp = dir.path().join("frank_main.db");
        let rp = dir.path().join("stock_main.db");
        let f = Connection::open(fp.to_str().unwrap()).await.unwrap();
        let r = rusqlite::Connection::open(&rp).unwrap();
        (f, r, Some(fp))
    } else {
        (
            Connection::open(":memory:").await.unwrap(),
            rusqlite::Connection::open_in_memory().unwrap(),
            None,
        )
    };
    let f_aux_path = dir.path().join("frank_aux.db");
    let r_aux_path = dir.path().join("stock_aux.db");

    // Column names match stock on both read and set forms.
    for sql in ["PRAGMA max_page_count", "PRAGMA max_page_count = 100"] {
        let f_stmt = f.prepare(sql).await.unwrap();
        let r_stmt = r.prepare(sql).unwrap();
        let f_cols: Vec<String> = f_stmt.column_names().clone();
        let r_cols: Vec<String> = r_stmt.column_names().map(str::to_owned).collect();
        assert_eq!(f_cols, r_cols, "column_names divergence on `{sql}`");
    }

    // Read default, set forms, invalid/non-positive no-ops, hex/signed strings, upper clamp.
    let read_set_cases = [
        ("default_read", "PRAGMA max_page_count"),
        ("set_100", "PRAGMA max_page_count = 100"),
        ("read_main_100", "PRAGMA main.max_page_count"),
        ("call_80", "PRAGMA max_page_count(80)"),
        ("zero_noop", "PRAGMA max_page_count = 0"),
        ("neg_noop", "PRAGMA max_page_count = -5"),
        ("alpha_noop", "PRAGMA max_page_count = 'abc'"),
        ("trailing_alpha_noop", "PRAGMA max_page_count = '20xyz'"),
        ("float_noop", "PRAGMA max_page_count = 25.9"),
        ("sci_noop", "PRAGMA max_page_count = 1e5"),
        ("ident_on_noop", "PRAGMA max_page_count = on"),
        ("ident_true_noop", "PRAGMA max_page_count = true"),
        (
            "huge_unquoted_overflow_noop",
            "PRAGMA max_page_count = 99999999999999999999",
        ),
        (
            "huge_quoted_overflow_noop",
            "PRAGMA max_page_count = '99999999999999999999'",
        ),
        ("str_50", "PRAGMA max_page_count = '50'"),
        ("str_plus_40", "PRAGMA max_page_count = '+40'"),
        ("unary_plus_30", "PRAGMA max_page_count = +30"),
        ("str_ws_55", "PRAGMA max_page_count = ' 55 '"),
        ("hex_unquoted", "PRAGMA max_page_count = 0x20"),
        ("hex_quoted", "PRAGMA max_page_count = '0x18'"),
        ("clamp_upper_big", "PRAGMA max_page_count = 999999999999"),
        ("clamp_upper_u32max", "PRAGMA max_page_count = 4294967295"),
        (
            "clamp_upper_i64max",
            "PRAGMA max_page_count = 9223372036854775807",
        ),
        ("set_back_to_100", "PRAGMA max_page_count = 100"),
    ];
    for (label, sql) in read_set_cases {
        agree_outcome(&f, &r, label, sql).await;
    }

    // Schema isolation: main vs temp vs attached aux vs unknown schema.
    f.execute(&format!("ATTACH '{}' AS aux", f_aux_path.display()))
        .await
        .unwrap();
    r.execute(&format!("ATTACH '{}' AS aux", r_aux_path.display()), [])
        .unwrap();
    for (label, sql) in [
        ("temp_set_20", "PRAGMA temp.max_page_count = 20"),
        ("main_unchanged_after_temp", "PRAGMA main.max_page_count"),
        ("temp_read_20", "PRAGMA temp.max_page_count"),
        ("aux_set_12", "PRAGMA aux.max_page_count = 12"),
        ("aux_read_12", "PRAGMA aux.max_page_count"),
        ("main_unchanged_after_aux", "PRAGMA main.max_page_count"),
        ("unknown_schema_pragma", "PRAGMA nosuch.max_page_count"),
        // TVF forms
        ("tvf_default", "SELECT max_page_count FROM pragma_max_page_count"),
        (
            "tvf_main",
            "SELECT max_page_count FROM pragma_max_page_count('main')",
        ),
        (
            "tvf_temp",
            "SELECT max_page_count FROM pragma_max_page_count('temp')",
        ),
        (
            "tvf_aux",
            "SELECT max_page_count FROM pragma_max_page_count('aux')",
        ),
        ("tvf_table_info", "PRAGMA table_info(pragma_max_page_count)"),
        (
            "tvf_table_xinfo",
            "PRAGMA table_xinfo(pragma_max_page_count)",
        ),
        (
            "tvf_unknown_schema",
            "SELECT * FROM pragma_max_page_count('nosuch')",
        ),
        (
            "tvf_too_many_args",
            "SELECT * FROM pragma_max_page_count(12, 'main')",
        ),
    ] {
        agree_outcome(&f, &r, label, sql).await;
    }

    // Clamp UP to current page_count after growth.
    exec_both(&f, &r, "CREATE TABLE grow(b BLOB)").await;
    exec_both(&f, &r, "INSERT INTO grow VALUES (zeroblob(40000))").await;
    agree_outcome(&f, &r, "page_count_after_grow", "PRAGMA page_count").await;
    agree_outcome(&f, &r, "clamp_up_to_page_count", "PRAGMA max_page_count = 2").await;
    agree_outcome(&f, &r, "read_after_clamp_up", "PRAGMA max_page_count").await;
    agree_outcome(
        &f,
        &r,
        "tvf_after_clamp_up",
        "SELECT max_page_count FROM pragma_max_page_count",
    )
    .await;

    // Non-persistence across reopen (file-backed).
    if let Some(fp) = f_main_path {
        drop(f);
        drop(r);
        let f2 = Connection::open(fp.to_str().unwrap()).await.unwrap();
        let r2 = rusqlite::Connection::open(dir.path().join("stock_main.db")).unwrap();
        agree_outcome(&f2, &r2, "reopen_resets_default", "PRAGMA max_page_count").await;
    }
}

/// bd-ssgi3: `PRAGMA max_page_count` read/set/clamp, schema isolation, and TVF
/// parity against live SQLite 3.54.1 in both `:memory:` and file-backed modes.
#[test]
fn max_page_count_read_set_clamp_and_tvf_oracle_bd_ssgi3() {
    asupersync::test_utils::run_test(|| async {
        run_max_page_count_read_set_clamp_tvf_oracle(false).await;
        run_max_page_count_read_set_clamp_tvf_oracle(true).await;
    });
}

#[allow(clippy::too_many_lines)]
async fn run_max_page_count_enforcement_oracle(file_backed: bool) {
    let dir = tempfile::tempdir().unwrap();
    let open_pair = |tag: &str| {
        let dir_path = dir.path().to_path_buf();
        let tag = tag.to_owned();
        async move {
            if file_backed {
                let fp = dir_path.join(format!("frank_{tag}.db"));
                let rp = dir_path.join(format!("stock_{tag}.db"));
                (
                    Connection::open(fp.to_str().unwrap()).await.unwrap(),
                    rusqlite::Connection::open(&rp).unwrap(),
                )
            } else {
                (
                    Connection::open(":memory:").await.unwrap(),
                    rusqlite::Connection::open_in_memory().unwrap(),
                )
            }
        }
    };

    // 1. Empty DB cap at 1 page refuses CREATE TABLE; raising to 2 allows it.
    {
        let (f, r) = open_pair("empty_cap").await;
        agree_outcome(&f, &r, "empty_set_1", "PRAGMA max_page_count = 1").await;
        agree_exec_err(&f, &r, "empty_create_refused", "CREATE TABLE t(a)").await;
        agree_outcome(&f, &r, "empty_set_2", "PRAGMA max_page_count = 2").await;
        agree_exec_err(&f, &r, "empty_create_allowed", "CREATE TABLE t(a)").await;
        agree_outcome(&f, &r, "empty_page_count_2", "PRAGMA page_count").await;
    }

    // 2. Autocommit refusal (full1.sql): zeroblob(100000) refused under cap 8,
    //    0 rows, page_count unchanged; small insert still succeeds; raising cap
    //    allows the 100000-byte insert.
    {
        let (f, r) = open_pair("full1").await;
        exec_both(&f, &r, "CREATE TABLE f(b BLOB)").await;
        agree_outcome(&f, &r, "full1_set_8", "PRAGMA max_page_count = 8").await;
        agree_exec_err(
            &f,
            &r,
            "full1_autocommit_refused",
            "INSERT INTO f VALUES (zeroblob(100000))",
        )
        .await;
        agree_outcome(&f, &r, "full1_count_0", "SELECT count(*) FROM f").await;
        agree_outcome(&f, &r, "full1_page_count_unchanged", "PRAGMA page_count").await;
        // Subsequent small insert still fits within cap 8 (verifies EOF tail rewind).
        agree_exec_err(
            &f,
            &r,
            "full1_small_insert_after_refusal",
            "INSERT INTO f VALUES (zeroblob(1000))",
        )
        .await;
        agree_outcome(&f, &r, "full1_count_1", "SELECT count(*) FROM f").await;
        // Control: raising cap lets zeroblob(100000) succeed.
        agree_outcome(&f, &r, "full1_raise_1000", "PRAGMA max_page_count = 1000").await;
        agree_exec_err(
            &f,
            &r,
            "full1_large_insert_control",
            "INSERT INTO f VALUES (zeroblob(100000))",
        )
        .await;
        agree_outcome(
            &f,
            &r,
            "full1_control_rows",
            "SELECT count(*), sum(length(b)) FROM f",
        )
        .await;
    }

    // 3. Explicit transaction refusal (full2.sql): second insert hits SQLITE_FULL,
    //    entire transaction rolls back, COMMIT fails with 'cannot commit - no
    //    transaction is active', 0 rows remain; raising cap lets both commit.
    {
        let (f, r) = open_pair("full2").await;
        exec_both(&f, &r, "CREATE TABLE f(b BLOB)").await;
        agree_outcome(&f, &r, "full2_set_8", "PRAGMA max_page_count = 8").await;
        exec_both(&f, &r, "BEGIN").await;
        agree_exec_err(
            &f,
            &r,
            "full2_first_insert_ok",
            "INSERT INTO f VALUES (zeroblob(1000))",
        )
        .await;
        agree_exec_err(
            &f,
            &r,
            "full2_second_insert_full",
            "INSERT INTO f VALUES (zeroblob(40000))",
        )
        .await;
        agree_exec_err(&f, &r, "full2_commit_no_txn", "COMMIT").await;
        agree_outcome(&f, &r, "full2_count_0", "SELECT count(*) FROM f").await;

        // Control under larger cap: both inserts commit cleanly.
        agree_outcome(&f, &r, "full2_raise_1000", "PRAGMA max_page_count = 1000").await;
        exec_both(&f, &r, "BEGIN").await;
        agree_exec_err(
            &f,
            &r,
            "full2_ctrl_first",
            "INSERT INTO f VALUES (zeroblob(1000))",
        )
        .await;
        agree_exec_err(
            &f,
            &r,
            "full2_ctrl_second",
            "INSERT INTO f VALUES (zeroblob(40000))",
        )
        .await;
        agree_exec_err(&f, &r, "full2_ctrl_commit", "COMMIT").await;
        agree_outcome(
            &f,
            &r,
            "full2_ctrl_rows",
            "SELECT count(*), sum(length(b)) FROM f",
        )
        .await;
    }

    // 4. Nested SAVEPOINT refusal also rolls back the entire outer transaction.
    {
        let (f, r) = open_pair("savepoint").await;
        exec_both(&f, &r, "CREATE TABLE f(b BLOB)").await;
        agree_outcome(&f, &r, "sp_set_8", "PRAGMA max_page_count = 8").await;
        exec_both(&f, &r, "BEGIN").await;
        agree_exec_err(
            &f,
            &r,
            "sp_outer_insert",
            "INSERT INTO f VALUES (zeroblob(1000))",
        )
        .await;
        exec_both(&f, &r, "SAVEPOINT sp").await;
        agree_exec_err(
            &f,
            &r,
            "sp_inner_full",
            "INSERT INTO f VALUES (zeroblob(40000))",
        )
        .await;
        agree_exec_err(&f, &r, "sp_release_gone", "RELEASE sp").await;
        agree_exec_err(&f, &r, "sp_commit_gone", "COMMIT").await;
        agree_outcome(&f, &r, "sp_count_0", "SELECT count(*) FROM f").await;
    }

    // 5. Lowering max_page_count INSIDE an active transaction applies immediately.
    {
        let (f, r) = open_pair("in_txn_cap").await;
        exec_both(&f, &r, "CREATE TABLE f(b BLOB)").await;
        exec_both(&f, &r, "BEGIN").await;
        agree_exec_err(
            &f,
            &r,
            "in_txn_first",
            "INSERT INTO f VALUES (zeroblob(1000))",
        )
        .await;
        agree_outcome(&f, &r, "in_txn_set_5", "PRAGMA max_page_count = 5").await;
        agree_exec_err(
            &f,
            &r,
            "in_txn_second_full",
            "INSERT INTO f VALUES (zeroblob(40000))",
        )
        .await;
        agree_exec_err(&f, &r, "in_txn_commit_gone", "COMMIT").await;
        agree_outcome(&f, &r, "in_txn_count_0", "SELECT count(*) FROM f").await;
    }

    // 6. Freelist reuse at the cap succeeds without growing past max_page_count.
    {
        let (f, r) = open_pair("freelist_reuse").await;
        exec_both(&f, &r, "CREATE TABLE f(id INTEGER PRIMARY KEY, b BLOB)").await;
        exec_both(&f, &r, "INSERT INTO f VALUES (1, zeroblob(16000))").await;
        agree_outcome(&f, &r, "fl_clamp_at_current", "PRAGMA max_page_count = 1").await;
        exec_both(&f, &r, "DELETE FROM f WHERE id = 1").await;
        agree_exec_err(
            &f,
            &r,
            "fl_reinsert_fits_freelist",
            "INSERT INTO f VALUES (2, zeroblob(16000))",
        )
        .await;
        agree_outcome(&f, &r, "fl_count_1", "SELECT count(*) FROM f").await;
        agree_outcome(&f, &r, "fl_page_count_stable", "PRAGMA page_count").await;
    }

    // 7. Attached DB cap enforces independently of main.
    {
        let (f, r) = open_pair("attached").await;
        let f_aux = dir.path().join(format!("frank_aux_enf_{file_backed}.db"));
        let r_aux = dir.path().join(format!("stock_aux_enf_{file_backed}.db"));
        f.execute(&format!("ATTACH '{}' AS aux", f_aux.display()))
            .await
            .unwrap();
        r.execute(&format!("ATTACH '{}' AS aux", r_aux.display()), [])
            .unwrap();
        exec_both(&f, &r, "CREATE TABLE main_f(b BLOB)").await;
        exec_both(&f, &r, "CREATE TABLE aux.aux_f(b BLOB)").await;
        agree_outcome(&f, &r, "aux_cap_8", "PRAGMA aux.max_page_count = 8").await;
        agree_exec_err(
            &f,
            &r,
            "aux_insert_refused",
            "INSERT INTO aux.aux_f VALUES (zeroblob(100000))",
        )
        .await;
        agree_outcome(&f, &r, "aux_count_0", "SELECT count(*) FROM aux.aux_f").await;
        // Main remains uncapped and accepts the large insert.
        agree_exec_err(
            &f,
            &r,
            "main_insert_uncapped",
            "INSERT INTO main_f VALUES (zeroblob(100000))",
        )
        .await;
        agree_outcome(&f, &r, "main_count_1", "SELECT count(*) FROM main_f").await;
    }
}

/// bd-ssgi3: `PRAGMA max_page_count` SQLITE_FULL enforcement, full transaction
/// & savepoint rollback, freelist reuse, attached isolation, and raised-limit
/// controls against live SQLite 3.54.1 in both `:memory:` and file-backed modes.
#[test]
fn max_page_count_enforcement_and_rollback_oracle_bd_ssgi3() {
    asupersync::test_utils::run_test(|| async {
        run_max_page_count_enforcement_oracle(false).await;
        run_max_page_count_enforcement_oracle(true).await;
    });
}

/// bd-ssgi3: concurrent-writer WAL mode stays ON; `PRAGMA max_page_count` holds
/// for the committed database across concurrent `BEGIN CONCURRENT` interleavings
/// AND remains per-connection without breaking peer updates.
#[test]
fn max_page_count_concurrent_writers_wal_bd_ssgi3() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("concurrent_cap.db");
        let path_str = db_path.to_str().unwrap().to_owned();

        // Setup WAL DB with two disjoint tables t1 (page 2) and t2 (page 3) so
        // concurrent writers do not collide on the same B-tree leaf page.
        {
            let setup = Connection::open(&path_str).await.unwrap();
            let cm = setup.query("PRAGMA fsqlite.concurrent_mode").await.unwrap();
            assert_eq!(
                cm[0].values()[0],
                SqliteValue::Integer(1),
                "concurrent_mode MUST remain ON by default"
            );
            setup.execute("PRAGMA journal_mode = WAL").await.unwrap();
            setup
                .execute("CREATE TABLE t1(id INTEGER PRIMARY KEY, b BLOB)")
                .await
                .unwrap();
            setup
                .execute("CREATE TABLE t2(id INTEGER PRIMARY KEY, b BLOB)")
                .await
                .unwrap();
            setup
                .execute("INSERT INTO t1 VALUES (0, zeroblob(100))")
                .await
                .unwrap();
        }

        // 1. Overlapping BEGIN CONCURRENT transactions on two connections both
        //    capped at 8 pages writing disjoint tables: zeroblob(18000) needs 4
        //    overflow pages on a 4096-byte page DB, so each insert alone fits
        //    (3 + 4 = 7 <= 8), while both together would exceed 8 (3 + 4 + 4 = 11 > 8).
        //    The committed DB must NEVER exceed 8 pages.
        {
            let c1 = Connection::open(&path_str).await.unwrap();
            let c2 = Connection::open(&path_str).await.unwrap();
            assert_eq!(
                c1.query("PRAGMA max_page_count = 8").await.unwrap()[0].values()[0],
                SqliteValue::Integer(8)
            );
            assert_eq!(
                c2.query("PRAGMA max_page_count = 8").await.unwrap()[0].values()[0],
                SqliteValue::Integer(8)
            );

            c1.execute("BEGIN CONCURRENT").await.unwrap();
            c2.execute("BEGIN CONCURRENT").await.unwrap();
            c1.execute("INSERT INTO t1 VALUES (1, zeroblob(18000))")
                .await
                .unwrap();
            let c2_insert = c2
                .execute("INSERT INTO t2 VALUES (2, zeroblob(18000))")
                .await;

            // c1 commits first (page_count grows to 7 <= 8).
            c1.execute("COMMIT").await.unwrap();
            let after_c1 = match c1.query("PRAGMA page_count").await.unwrap()[0].values()[0] {
                SqliteValue::Integer(n) => n,
                ref other => panic!("expected integer page_count, got {other:?}"),
            };
            assert!(
                (6..=8).contains(&after_c1),
                "first 18KiB concurrent writer should land in 6..=8 pages, got {after_c1}"
            );

            // If c2's INSERT already hit DatabaseFull (shared pager allocator),
            // verify the exact error; otherwise c2's COMMIT must fail under the
            // WAL append gate after growth renumbering exceeds cap 8.
            match c2_insert {
                Err(err) => {
                    assert_eq!(frank_err_msg(&err), "database or disk is full");
                }
                Ok(_) => {
                    let c2_res = c2.execute("COMMIT").await;
                    assert!(
                        c2_res.is_err(),
                        "second concurrent grower must not exceed max_page_count = 8 (c1 page_count={after_c1})"
                    );
                }
            }
            // Either way, c2 has no leftover active transaction.
            let c2_retry_commit = c2.execute("COMMIT").await;
            assert!(
                c2_retry_commit.is_err(),
                "refused concurrent write/COMMIT must tear down the transaction"
            );

            let check = Connection::open(&path_str).await.unwrap();
            let page_count = match check.query("PRAGMA page_count").await.unwrap()[0].values()[0] {
                SqliteValue::Integer(n) => n,
                ref other => panic!("expected integer page_count, got {other:?}"),
            };
            assert!(
                page_count <= 8,
                "committed page_count {page_count} exceeded concurrent max_page_count = 8"
            );
            let integrity = check.query("PRAGMA integrity_check").await.unwrap();
            assert_eq!(integrity[0].values()[0], SqliteValue::Text("ok".into()));
        }

        // 2. Per-connection isolation: c1 caps at 6 (clamps to current ~7),
        //    uncapped c2 grows DB past c1's cap; c1 can still UPDATE an existing
        //    row, reading PRAGMA max_page_count clamps up to new page_count, and
        //    further growth by c1 fails with DatabaseFull.
        {
            let c1 = Connection::open(&path_str).await.unwrap();
            let c2 = Connection::open(&path_str).await.unwrap();
            let c1_cap = match c1.query("PRAGMA max_page_count = 6").await.unwrap()[0].values()[0] {
                SqliteValue::Integer(n) => n,
                ref other => panic!("expected integer max_page_count, got {other:?}"),
            };
            assert!(c1_cap <= 8);

            // Uncapped c2 grows the database well past c1's cap.
            c2.execute("INSERT INTO t2 VALUES (10, zeroblob(40000))")
                .await
                .unwrap();
            let grown_pages = match c2.query("PRAGMA page_count").await.unwrap()[0].values()[0] {
                SqliteValue::Integer(n) => n,
                ref other => panic!("expected integer page_count, got {other:?}"),
            };
            assert!(grown_pages > c1_cap);

            // c1 updates an existing row without growing — succeeds.
            c1.execute("UPDATE t1 SET b = zeroblob(120) WHERE id = 0")
                .await
                .unwrap();
            // Reading max_page_count on c1 clamps up to the current DB size.
            assert_eq!(
                c1.query("PRAGMA max_page_count").await.unwrap()[0].values()[0],
                SqliteValue::Integer(grown_pages)
            );
            // Trying to grow further on c1 hits DatabaseFull.
            let err = c1
                .execute("INSERT INTO t1 VALUES (11, zeroblob(12000))")
                .await
                .unwrap_err();
            assert_eq!(frank_err_msg(&err), "database or disk is full");
            let integrity = c2.query("PRAGMA integrity_check").await.unwrap();
            assert_eq!(integrity[0].values()[0], SqliteValue::Text("ok".into()));
        }
    });

    // 3. Multi-threaded simultaneous concurrent commit race across 6 rounds:
    //    2 threads each holding an independent Connection with max_page_count = 8
    //    write to disjoint tables (t1 vs t2) under BEGIN CONCURRENT + zeroblob(18000)
    //    (4 overflow pages each: 3 + 4 = 7 <= 8 alone, 3 + 4 + 4 = 11 > 8 together)
    //    and race COMMIT at a Barrier. Committed page_count must NEVER exceed 8
    //    and integrity_check == 'ok'.
    for round in 0..6_u32 {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join(format!("race_{round}.db"));
        let path_str = db_path.to_str().unwrap().to_owned();
        asupersync::test_utils::run_test(|| {
            let path_str = path_str.clone();
            async move {
                let setup = Connection::open(&path_str).await.unwrap();
                setup.execute("PRAGMA journal_mode = WAL").await.unwrap();
                setup
                    .execute("CREATE TABLE t1(id INTEGER PRIMARY KEY, b BLOB)")
                    .await
                    .unwrap();
                setup
                    .execute("CREATE TABLE t2(id INTEGER PRIMARY KEY, b BLOB)")
                    .await
                    .unwrap();
            }
        });

        let barrier = std::sync::Arc::new(std::sync::Barrier::new(2));
        let mut handles = Vec::new();
        for worker in 1..=2_i64 {
            let path = path_str.clone();
            let b = std::sync::Arc::clone(&barrier);
            handles.push(std::thread::spawn(move || {
                let outcome = std::sync::Arc::new(std::sync::Mutex::new(None));
                let outcome_slot = std::sync::Arc::clone(&outcome);
                asupersync::test_utils::run_test(move || async move {
                    let conn = Connection::open(&path).await.unwrap();
                    conn.execute("PRAGMA busy_timeout = 5000").await.unwrap();
                    conn.query("PRAGMA max_page_count = 8").await.unwrap();
                    conn.execute("BEGIN CONCURRENT").await.unwrap();
                    let tbl = if worker == 1 { "t1" } else { "t2" };
                    let ins = conn
                        .execute(&format!(
                            "INSERT INTO {tbl} VALUES ({worker}, zeroblob(18000))"
                        ))
                        .await;
                    b.wait();
                    let final_res = match ins {
                        Ok(_) => conn.execute("COMMIT").await,
                        Err(err) => Err(err),
                    };
                    *outcome_slot.lock().unwrap() = Some(final_res);
                });
                std::sync::Arc::try_unwrap(outcome)
                    .unwrap()
                    .into_inner()
                    .unwrap()
                    .expect("commit ran")
            }));
        }
        let outcomes: Vec<_> = handles.into_iter().map(|h| h.join().unwrap()).collect();
        let ok_count = outcomes.iter().filter(|r| r.is_ok()).count();
        assert!(
            ok_count <= 1,
            "round {round}: at most 1 of two 18KiB writers can fit in 8 pages, got {outcomes:?}"
        );

        asupersync::test_utils::run_test(|| {
            let path_str = path_str.clone();
            async move {
                let verify = Connection::open(&path_str).await.unwrap();
                let page_count = match verify.query("PRAGMA page_count").await.unwrap()[0].values()[0]
                {
                    SqliteValue::Integer(n) => n,
                    ref other => panic!("expected integer page_count, got {other:?}"),
                };
                assert!(
                    page_count <= 8,
                    "round {round}: committed page_count {page_count} exceeded 8!"
                );
                let integrity = verify.query("PRAGMA integrity_check").await.unwrap();
                assert_eq!(integrity[0].values()[0], SqliteValue::Text("ok".into()));
            }
        });
    }
}

// =========================================================================
// bd-e8ynp: Nine previously silently-ignored pragmas
// (analysis_limit, count_changes, empty_result_callbacks, full_column_names,
//  fullfsync, legacy_alter_table, short_column_names, module_list, pragma_list)
// =========================================================================

async fn run_nine_pragmas_defaults_and_tvfs_oracle(file_backed: bool) {
    let dir = tempfile::tempdir().unwrap();
    let (f, r) = if file_backed {
        let f_path = dir.path().join("frank_e8ynp_defaults.db");
        let r_path = dir.path().join("stock_e8ynp_defaults.db");
        (
            Connection::open(f_path.to_str().unwrap()).await.unwrap(),
            rusqlite::Connection::open(&r_path).unwrap(),
        )
    } else {
        (
            Connection::open(":memory:").await.unwrap(),
            rusqlite::Connection::open_in_memory().unwrap(),
        )
    };
    let mode = if file_backed { "file" } else { "mem" };

    // 1. Default readbacks + TVFs + table_info/table_xinfo for all 9 pragmas.
    for pragma in [
        "analysis_limit",
        "count_changes",
        "empty_result_callbacks",
        "full_column_names",
        "short_column_names",
        "fullfsync",
        "legacy_alter_table",
    ] {
        agree_outcome(&f, &r, &format!("{mode}_default_{pragma}"), &format!("PRAGMA {pragma}"))
            .await;
        agree_outcome(
            &f,
            &r,
            &format!("{mode}_tvf_default_{pragma}"),
            &format!("SELECT * FROM pragma_{pragma}"),
        )
        .await;
    }

    for pragma in [
        "analysis_limit",
        "count_changes",
        "empty_result_callbacks",
        "full_column_names",
        "short_column_names",
        "fullfsync",
        "legacy_alter_table",
        "module_list",
        "pragma_list",
    ] {
        agree_outcome(
            &f,
            &r,
            &format!("{mode}_table_info_{pragma}"),
            &format!("PRAGMA table_info(pragma_{pragma})"),
        )
        .await;
        agree_outcome(
            &f,
            &r,
            &format!("{mode}_table_xinfo_{pragma}"),
            &format!("PRAGMA table_xinfo(pragma_{pragma})"),
        )
        .await;
        // All 9 TVFs declare 0 hidden columns -> passing an arg must error on both engines.
        let bad_sql = format!("SELECT * FROM pragma_{pragma}(1)");
        assert!(
            r.prepare(&bad_sql).is_err(),
            "{mode}: stock control expected error for `{bad_sql}`"
        );
        assert!(
            f.query(&bad_sql).await.is_err(),
            "{mode}: frank expected error for `{bad_sql}`"
        );
    }

    // 2. Boolean flag pragmas: set emits 0 rows, bare read and TVF echo new value.
    for (pragma, first, second) in [
        ("count_changes", "ON", "OFF"),
        ("empty_result_callbacks", "1", "0"),
        ("full_column_names", "yes", "no"),
        ("short_column_names", "OFF", "ON"),
        ("fullfsync", "true", "false"),
        ("legacy_alter_table", "ON", "0"),
    ] {
        agree_outcome(
            &f,
            &r,
            &format!("{mode}_set1_{pragma}"),
            &format!("PRAGMA {pragma} = {first}"),
        )
        .await;
        agree_outcome(
            &f,
            &r,
            &format!("{mode}_read1_{pragma}"),
            &format!("PRAGMA {pragma}"),
        )
        .await;
        agree_outcome(
            &f,
            &r,
            &format!("{mode}_tvf1_{pragma}"),
            &format!("SELECT * FROM pragma_{pragma}"),
        )
        .await;
        agree_outcome(
            &f,
            &r,
            &format!("{mode}_set2_{pragma}"),
            &format!("PRAGMA {pragma} = {second}"),
        )
        .await;
        agree_outcome(
            &f,
            &r,
            &format!("{mode}_read2_{pragma}"),
            &format!("PRAGMA {pragma}"),
        )
        .await;
    }

    // 3. analysis_limit parsing, clamping, and readback (emits 1 row on both read & set).
    for (idx, sql) in [
        "PRAGMA analysis_limit = 500",
        "PRAGMA analysis_limit",
        "PRAGMA analysis_limit = -1",
        "PRAGMA analysis_limit = 'abc'",
        "PRAGMA analysis_limit = '123abc'",
        "PRAGMA analysis_limit = 1.9",
        "PRAGMA analysis_limit = ''",
        "PRAGMA analysis_limit = on",
        "PRAGMA analysis_limit = -2147483648",
        "PRAGMA analysis_limit = '  42  '",
        "PRAGMA analysis_limit = '+77'",
        "PRAGMA analysis_limit = '-0'",
        "PRAGMA analysis_limit = 0x10",
        "PRAGMA analysis_limit = '0x20'",
        "PRAGMA analysis_limit = 2147483647",
        "PRAGMA analysis_limit = 2147483648",
        "PRAGMA analysis_limit = 2147483649",
        "PRAGMA analysis_limit = 999999999999",
        "PRAGMA analysis_limit = 9223372036854775807",
        "PRAGMA analysis_limit = 0",
        "SELECT * FROM pragma_analysis_limit",
        "PRAGMA main.analysis_limit",
        "PRAGMA temp.analysis_limit",
    ]
    .into_iter()
    .enumerate()
    {
        agree_outcome(&f, &r, &format!("{mode}_analysis_limit_{idx}"), sql).await;
    }

    // 4. PRAGMA pragma_list & pragma_pragma_list: sorted, deduplicated, honest subset of stock.
    let f_names = text_column(&f, "PRAGMA pragma_list").await;
    let f_tvf_names = text_column(&f, "SELECT name FROM pragma_pragma_list").await;
    let f_arg_names = text_column(&f, "PRAGMA pragma_list = 1").await;
    assert_eq!(f_names, f_tvf_names, "{mode}: pragma_list vs TVF mismatch");
    assert_eq!(f_names, f_arg_names, "{mode}: pragma_list=1 mismatch");
    let mut sorted_unique = f_names.clone();
    sorted_unique.sort();
    sorted_unique.dedup();
    assert_eq!(f_names, sorted_unique, "{mode}: pragma_list must be sorted & unique");

    let stock_plist: std::collections::HashSet<String> = {
        let mut st = r.prepare("PRAGMA pragma_list").unwrap();
        st.query_map([], |row| row.get::<_, String>(0))
            .unwrap()
            .map(Result::unwrap)
            .collect()
    };
    for name in &f_names {
        assert!(
            stock_plist.contains(name),
            "{mode}: fsqlite pragma_list contains unknown pragma `{name}` not in stock"
        );
    }
    for required in [
        "analysis_limit",
        "count_changes",
        "empty_result_callbacks",
        "full_column_names",
        "fullfsync",
        "legacy_alter_table",
        "max_page_count",
        "module_list",
        "pragma_list",
        "short_column_names",
    ] {
        assert!(
            f_names.iter().any(|n| n == required),
            "{mode}: pragma_list missing `{required}`"
        );
    }

    // 5. PRAGMA module_list & pragma_module_list: consistent, sorted, honest.
    let m_stmt = text_column(&f, "PRAGMA module_list").await;
    let m_tvf = text_column(&f, "SELECT name FROM pragma_module_list").await;
    let m_arg = text_column(&f, "PRAGMA module_list = 1").await;
    assert_eq!(m_stmt, m_tvf, "{mode}: module_list vs TVF mismatch");
    assert_eq!(m_stmt, m_arg, "{mode}: module_list=1 mismatch");
    assert!(!m_stmt.is_empty(), "{mode}: module_list must not be empty");
    let mut m_sorted = m_stmt.clone();
    m_sorted.sort();
    m_sorted.dedup();
    assert_eq!(m_stmt, m_sorted, "{mode}: module_list must be sorted & unique");
    assert!(
        m_stmt.iter().any(|n| n == "fsqlite_htm_metrics"),
        "{mode}: module_list should report built-in registered modules, got {m_stmt:?}"
    );
}

#[test]
fn nine_pragmas_defaults_readback_clamping_and_tvfs_oracle_bd_e8ynp() {
    asupersync::test_utils::run_test(|| async {
        run_nine_pragmas_defaults_and_tvfs_oracle(false).await;
        run_nine_pragmas_defaults_and_tvfs_oracle(true).await;
    });
}

// The count row describes the outer DML operation. Check it independently of
// changes(), the execute API's affected rows, and the trigger side effects.
async fn count_view_and_upsert_rows(f: &Connection, r: &rusqlite::Connection) {
    #[derive(Clone, Copy, Debug)]
    enum Api {
        Query,
        QueryRow,
        Prepared,
        Stream,
        Execute,
    }

    exec_both(
        f,
        r,
        "CREATE TABLE base(a INTEGER PRIMARY KEY, b TEXT);
         CREATE VIEW v AS SELECT * FROM base;
         CREATE TRIGGER vi INSTEAD OF INSERT ON v BEGIN
             SELECT RAISE(IGNORE) WHERE new.a < 0;
             INSERT INTO base VALUES(new.a,new.b);
         END;
         CREATE TRIGGER vu INSTEAD OF UPDATE ON v BEGIN
             SELECT RAISE(IGNORE) WHERE new.b='hold';
             UPDATE base SET b=new.b WHERE a=old.a;
         END;
         CREATE TRIGGER vd INSTEAD OF DELETE ON v BEGIN
             SELECT RAISE(IGNORE) WHERE old.a=3;
             DELETE FROM base WHERE a=old.a;
         END;
         CREATE TABLE src(x INT);
         CREATE TRIGGER log_two AFTER INSERT ON src BEGIN
             INSERT INTO log VALUES(new.x),(new.x+1);
         END;",
    )
    .await;

    for api in [Api::Query, Api::QueryRow, Api::Prepared, Api::Stream, Api::Execute] {
        exec_both(f, r, "DELETE FROM base").await;
        for sql in [
            "INSERT INTO v VALUES (1,'x'),(2,'y')",
            "UPDATE v SET b='z'",
            "DELETE FROM v WHERE a=1",
            "INSERT INTO base VALUES(2,'q') ON CONFLICT(a) DO UPDATE SET b=excluded.b",
            "INSERT INTO base VALUES(2,'r'),(3,'s') ON CONFLICT(a) DO UPDATE SET b=excluded.b",
            "INSERT INTO base VALUES(2,'x') ON CONFLICT DO NOTHING",
            "INSERT OR REPLACE INTO base VALUES(2,'replaced')",
            "INSERT INTO base SELECT * FROM base WHERE 0",
            "INSERT INTO src VALUES(42)",
            "UPDATE base SET b='x' WHERE a=999",
            "INSERT INTO v VALUES(-1,'ignored'),(4,'ok')",
            "UPDATE v SET b='hold' WHERE a=4",
            "DELETE FROM v WHERE a=3",
            "UPDATE v SET b='x' WHERE a=999",
            "INSERT INTO base VALUES(2,'x') ON CONFLICT DO UPDATE SET b='no' WHERE 0",
        ] {
            let expected = r
                .prepare(sql)
                .unwrap()
                .query_map([], |row| row.get::<_, i64>(0))
                .unwrap()
                .map(|row| vec![SqliteValue::Integer(row.unwrap())])
                .collect::<Vec<_>>();
            assert_eq!(expected.len(), 1, "{sql}");
            let rows = match api {
                Api::Query => Some(f.query(sql).await.unwrap()),
                Api::QueryRow => Some(vec![f.prepare(sql).await.unwrap().query_row().await.unwrap()]),
                Api::Prepared => Some(f.prepare(sql).await.unwrap().query().await.unwrap()),
                Api::Stream => {
                    let mut rows = Vec::new();
                    f.prepare(sql)
                        .await
                        .unwrap()
                        .query_with_params_for_each(&[], |row| {
                            rows.push(row.clone());
                            Ok(())
                        })
                        .await
                        .unwrap();
                    Some(rows)
                }
                Api::Execute => {
                    let affected = f.execute(sql).await.unwrap();
                    assert_eq!(u64::try_from(affected).unwrap(), r.changes(), "{sql}");
                    None
                }
            };
            if let Some(rows) = rows {
                let actual: Vec<_> = rows.iter().map(|row| row.values()).collect();
                assert_eq!(actual, expected, "{api:?} {sql}");
            }
            agree_ordered(f, r, "SELECT changes(), total_changes()").await;
            agree_ordered(f, r, "SELECT * FROM base ORDER BY a").await;
            agree_ordered(f, r, "SELECT * FROM log ORDER BY rowid").await;
        }
    }
}

async fn count_upsert_replay_rows(f: &Connection, r: &rusqlite::Connection) {
    exec_both(
        f,
        r,
        "CREATE TABLE wr(a TEXT PRIMARY KEY, b TEXT) WITHOUT ROWID;
         CREATE TEMP TABLE tt(a INTEGER PRIMARY KEY, b TEXT);
         ATTACH DATABASE ':memory:' AS aux;
         CREATE TABLE aux.dst(a INTEGER PRIMARY KEY, b TEXT);
         CREATE VIEW aux.dest AS SELECT * FROM dst;
         CREATE TRIGGER aux.vi INSTEAD OF INSERT ON dest BEGIN
             INSERT INTO dst VALUES(new.a,new.b);
         END;
         CREATE TRIGGER aux.vu INSTEAD OF UPDATE ON dest BEGIN
             UPDATE dst SET b=new.b WHERE a=old.a;
         END;
         CREATE TRIGGER aux.vd INSTEAD OF DELETE ON dest BEGIN
             DELETE FROM dst WHERE a=old.a;
         END;
         CREATE TABLE target(a INTEGER PRIMARY KEY, b TEXT);
         CREATE TRIGGER bd BEFORE DELETE ON target BEGIN SELECT RAISE(IGNORE) WHERE old.a=2; END;
         CREATE TRIGGER au AFTER UPDATE ON target BEGIN INSERT INTO log VALUES(new.a); END;
         CREATE TABLE nested(x INT);
         CREATE TRIGGER ai AFTER INSERT ON nested BEGIN
             INSERT INTO target VALUES(1,'tr') ON CONFLICT(a) DO UPDATE SET b=excluded.b;
         END;",
    )
    .await;
    for sql in [
        "INSERT INTO wr VALUES('a','1'),('a','2'),('b','3') ON CONFLICT(a) DO UPDATE SET b=excluded.b",
        "INSERT INTO tt VALUES(1,'1'),(1,'2'),(2,'3') ON CONFLICT(a) DO UPDATE SET b=excluded.b",
        "INSERT INTO aux.dst VALUES(1,'1'),(1,'2'),(2,'3') ON CONFLICT(a) DO UPDATE SET b=excluded.b",
        "INSERT INTO target VALUES(1,'1'),(1,'2'),(2,'3'),(2,'4') ON CONFLICT(a) DO UPDATE SET b=excluded.b",
        "INSERT INTO target SELECT * FROM tt WHERE 1 ON CONFLICT(a) DO UPDATE SET b=excluded.b",
        "INSERT INTO aux.dst SELECT * FROM target WHERE 1 ON CONFLICT(a) DO UPDATE SET b=excluded.b",
        "INSERT INTO aux.dest VALUES(7,'attached'),(8,'view')",
        "UPDATE aux.dest SET b='updated' WHERE a IN (7,8)",
        "DELETE FROM aux.dest WHERE a=7",
        "INSERT INTO nested VALUES(4)",
        "DELETE FROM target WHERE a=2",
        "DELETE FROM target WHERE a IN (1,2)",
    ] {
        agree_ordered(f, r, sql).await;
        agree_ordered(f, r, "SELECT changes(), total_changes()").await;
    }
    // The successful first trigger step still counts after the second one
    // aborts. Neither the inserted row nor the statement count survives.
    let duplicate = "INSERT INTO aux.dest VALUES(9,'first'),(8,'duplicate')";
    let expected_error = rq_outcome(r, duplicate).unwrap_err();
    assert!(expected_error.contains("UNIQUE constraint failed"));
    assert_eq!(fq_outcome(f, duplicate).await.unwrap_err(), expected_error);
    agree_ordered(f, r, "SELECT changes(), total_changes()").await;
    for table in ["wr", "tt", "aux.dst", "target", "log"] {
        agree_ordered(f, r, &format!("SELECT * FROM {table} ORDER BY 1")).await;
    }

    // Reuse the same VM across updates and inserts in both directions.
    let sql = "INSERT INTO base VALUES(?1,'p') ON CONFLICT(a) DO UPDATE SET b=excluded.b";
    let stmt = f.prepare(sql).await.unwrap();
    let mut stock = r.prepare(sql).unwrap();
    for id in [2, 20, 20, 21] {
        let row = stmt.query_row_with_params(&[SqliteValue::Integer(id)]).await.unwrap();
        let expected = stock.query_row([id], |row| row.get::<_, i64>(0)).unwrap();
        assert_eq!(row.values(), &[SqliteValue::Integer(expected)], "{sql} id={id}");
        agree_ordered(f, r, "SELECT changes(), total_changes()").await;
    }
    agree_ordered(f, r, "SELECT * FROM base ORDER BY a").await;
}

async fn run_count_changes_oracle(file_backed: bool) {
    let dir = tempfile::tempdir().unwrap();
    let (f, r) = if file_backed {
        let f_path = dir.path().join("frank_e8ynp_cc.db");
        let r_path = dir.path().join("stock_e8ynp_cc.db");
        (
            Connection::open(f_path.to_str().unwrap()).await.unwrap(),
            rusqlite::Connection::open(&r_path).unwrap(),
        )
    } else {
        (
            Connection::open(":memory:").await.unwrap(),
            rusqlite::Connection::open_in_memory().unwrap(),
        )
    };
    let mode = if file_backed { "file" } else { "mem" };

    exec_both(
        &f,
        &r,
        "CREATE TABLE t(id INTEGER PRIMARY KEY, v INT);\
         CREATE TABLE log(x INT);\
         CREATE TRIGGER tr AFTER INSERT ON t BEGIN INSERT INTO log VALUES (NEW.id); END;",
    )
    .await;

    // Default count_changes = OFF: DML returns 0 rows and empty column names.
    agree_outcome(&f, &r, &format!("{mode}_cc_off_ins"), "INSERT INTO t VALUES (100, 1)").await;
    agree_outcome(
        &f,
        &r,
        &format!("{mode}_cc_off_del"),
        "DELETE FROM t WHERE id = 100",
    )
    .await;

    // Turn ON: INSERT/UPDATE/DELETE emit 1 row with stock column names & counts;
    // RETURNING takes precedence; trigger inner DML does not inflate count.
    agree_outcome(&f, &r, &format!("{mode}_cc_on"), "PRAGMA count_changes = ON").await;
    for (label, sql) in [
        ("ins_2", "INSERT INTO t VALUES (1, 10), (2, 20)"),
        ("ins_ignore_0", "INSERT OR IGNORE INTO t VALUES (1, 99)"),
        ("replace_1", "REPLACE INTO t VALUES (1, 11)"),
        ("upd_2", "UPDATE t SET v = v + 1 WHERE id <= 2"),
        ("upd_0", "UPDATE t SET v = 50 WHERE id = 999"),
        ("del_1", "DELETE FROM t WHERE id = 2"),
        ("del_0", "DELETE FROM t WHERE id = 999"),
        ("ins_ret", "INSERT INTO t VALUES (3, 30) RETURNING id, v"),
        ("upd_ret", "UPDATE t SET v = 99 WHERE id = 3 RETURNING v"),
        ("del_ret", "DELETE FROM t WHERE id = 3 RETURNING id"),
        ("log_check", "SELECT count(*) FROM log"),
    ] {
        agree_outcome(&f, &r, &format!("{mode}_cc_{label}"), sql).await;
    }

    count_view_and_upsert_rows(&f, &r).await;
    count_upsert_replay_rows(&f, &r).await;

    // Prepared DML under count_changes = ON and after flipping back OFF.
    let f_prep = f.prepare("INSERT INTO t VALUES (?, ?)").await.unwrap();
    let r_prep_cols: Vec<String> = r
        .prepare("INSERT INTO t VALUES (?, ?)")
        .unwrap()
        .column_names()
        .map(str::to_owned)
        .collect();
    assert_eq!(f_prep.column_names(), r_prep_cols, "{mode}: prepared INSERT cols");
    let f_rows = f_prep
        .query_with_params(&[SqliteValue::Integer(10), SqliteValue::Integer(100)])
        .await
        .unwrap();
    assert_eq!(f_rows.len(), 1);
    assert_eq!(f_rows[0].values(), &[SqliteValue::Integer(1)]);
    let mut r_stmt = r.prepare("INSERT INTO t VALUES (?, ?)").unwrap();
    let r_vals: Vec<i64> = r_stmt
        .query_map([10i64, 100i64], |row| row.get::<_, i64>(0))
        .unwrap()
        .map(Result::unwrap)
        .collect();
    assert_eq!(r_vals, vec![1]);

    // Flip OFF: held prepared statement re-prepares and emits 0 rows.
    agree_outcome(&f, &r, &format!("{mode}_cc_off_again"), "PRAGMA count_changes = OFF").await;
    agree_ordered(&f, &r, "INSERT INTO v VALUES(25,'off')").await;
    agree_ordered(&f, &r, "SELECT changes(), total_changes()").await;
    agree_ordered(&f, &r, "INSERT INTO aux.dest VALUES(25,'off')").await;
    agree_ordered(&f, &r, "SELECT changes(), total_changes()").await;
    let f_rows_off = f_prep
        .query_with_params(&[SqliteValue::Integer(11), SqliteValue::Integer(110)])
        .await
        .unwrap();
    assert!(f_rows_off.is_empty(), "{mode}: expected 0 rows after count_changes = OFF");
    assert!(
        f_prep.column_names().is_empty(),
        "{mode}: expected empty column_names after count_changes = OFF re-prepare"
    );
    agree_outcome(
        &f,
        &r,
        &format!("{mode}_cc_off_direct"),
        "INSERT INTO t VALUES (12, 120)",
    )
    .await;
}

#[test]
fn count_changes_dml_and_returning_oracle_bd_e8ynp() {
    asupersync::test_utils::run_test(|| async {
        run_count_changes_oracle(false).await;
        run_count_changes_oracle(true).await;
    });
}

async fn run_legacy_alter_table_oracle(file_backed: bool) {
    let dir = tempfile::tempdir().unwrap();
    let mode = if file_backed { "file" } else { "mem" };
    let open_pair = |tag: &str| {
        let dir_path = dir.path().to_path_buf();
        let tag = tag.to_owned();
        async move {
            if file_backed {
                let f_path = dir_path.join(format!("frank_e8ynp_lat_{tag}.db"));
                let r_path = dir_path.join(format!("stock_e8ynp_lat_{tag}.db"));
                (
                    Connection::open(f_path.to_str().unwrap()).await.unwrap(),
                    rusqlite::Connection::open(&r_path).unwrap(),
                )
            } else {
                (
                    Connection::open(":memory:").await.unwrap(),
                    rusqlite::Connection::open_in_memory().unwrap(),
                )
            }
        }
    };

    // 1. legacy_alter_table = ON with foreign_keys = OFF vs ON:
    //    Both succeed despite broken_v, rewrite table/index/trigger ON, and leave
    //    view SQL & trigger BODY SQL unrewritten. FK REFERENCES clauses follow
    //    stock SQLite's exact rule: unrewritten when foreign_keys=OFF, rewritten
    //    when foreign_keys=ON.
    for fk_on in [false, true] {
        let fk_tag = if fk_on { "fk1" } else { "fk0" };
        let (f, r) = open_pair(&format!("on_{fk_tag}")).await;
        exec_both(
            &f,
            &r,
            &format!("PRAGMA foreign_keys = {};", i32::from(fk_on)),
        )
        .await;
        agree_outcome(
            &f,
            &r,
            &format!("{mode}_lat_on_{fk_tag}"),
            "PRAGMA legacy_alter_table = ON",
        )
        .await;
        exec_both(
            &f,
            &r,
            "CREATE TABLE p(a INT PRIMARY KEY, b TEXT, parent_a INT REFERENCES p(a));\
             CREATE INDEX idx_p ON p(b);\
             CREATE VIEW pv AS SELECT a FROM p;\
             CREATE VIEW broken_v AS SELECT nonexistent_col FROM p;\
             CREATE TABLE child(id INT, pid INT REFERENCES p(a));\
             CREATE TABLE audit(x INT);\
             CREATE TRIGGER tr_p AFTER INSERT ON p BEGIN INSERT INTO audit SELECT a FROM p; END;",
        )
        .await;
        agree_exec_err(
            &f,
            &r,
            &format!("{mode}_lat_on_{fk_tag}_rename"),
            "ALTER TABLE p RENAME TO q",
        )
        .await;
        agree_outcome(
            &f,
            &r,
            &format!("{mode}_lat_on_{fk_tag}_master"),
            "SELECT type, name, tbl_name, sql FROM sqlite_master ORDER BY type, name",
        )
        .await;
        // View still references old table `p` -> querying it fails on both engines.
        let r_err = r.prepare("SELECT * FROM pv").is_err();
        let f_err = f.query("SELECT * FROM pv").await.is_err();
        assert!(
            r_err,
            "{mode}/{fk_tag}: stock control expects view pv broken after legacy rename"
        );
        assert!(
            f_err,
            "{mode}/{fk_tag}: frank expects view pv broken after legacy rename"
        );
    }

    // 2. Control: legacy_alter_table = OFF rejects broken view, and on clean schema rewrites everything.
    {
        let (f, r) = open_pair("off_broken").await;
        exec_both(
            &f,
            &r,
            "CREATE TABLE p(a INT PRIMARY KEY, b TEXT);\
             CREATE VIEW broken_v AS SELECT nonexistent_col FROM p;",
        )
        .await;
        let r_err = r.execute("ALTER TABLE p RENAME TO q", []).is_err();
        let f_err = f.execute("ALTER TABLE p RENAME TO q").await.is_err();
        assert!(r_err, "{mode}: stock control expects broken view error when legacy_alter_table=OFF");
        assert!(f_err, "{mode}: frank expects broken view error when legacy_alter_table=OFF");
    }
    {
        let (f, r) = open_pair("off_clean").await;
        exec_both(
            &f,
            &r,
            "CREATE TABLE p(a INT PRIMARY KEY, b TEXT, parent_a INT REFERENCES p(a));\
             CREATE INDEX idx_p ON p(b);\
             CREATE VIEW pv AS SELECT a FROM p;\
             CREATE TABLE child(id INT, pid INT REFERENCES p(a));\
             CREATE TABLE audit(x INT);\
             CREATE TRIGGER tr_p AFTER INSERT ON p BEGIN INSERT INTO audit SELECT a FROM p; END;",
        )
        .await;
        agree_exec_err(&f, &r, &format!("{mode}_lat_off_rename"), "ALTER TABLE p RENAME TO q")
            .await;
        agree_outcome(
            &f,
            &r,
            &format!("{mode}_lat_off_master"),
            "SELECT type, name, tbl_name, sql FROM sqlite_master ORDER BY type, name",
        )
        .await;
    }

    // 3. RENAME COLUMN under legacy_alter_table = ON still rewrites clean views (matching stock).
    {
        let (f, r) = open_pair("rename_col").await;
        agree_outcome(&f, &r, &format!("{mode}_lat_col_on"), "PRAGMA legacy_alter_table = ON")
            .await;
        exec_both(
            &f,
            &r,
            "CREATE TABLE p(a INT, b TEXT);\
             CREATE VIEW pv AS SELECT a FROM p;",
        )
        .await;
        agree_exec_err(
            &f,
            &r,
            &format!("{mode}_lat_rename_col"),
            "ALTER TABLE p RENAME COLUMN a TO a2",
        )
        .await;
        agree_outcome(
            &f,
            &r,
            &format!("{mode}_lat_rename_col_master"),
            "SELECT type, name, sql FROM sqlite_master ORDER BY type, name",
        )
        .await;
    }
}

#[test]
fn legacy_alter_table_rename_oracle_bd_e8ynp() {
    asupersync::test_utils::run_test(|| async {
        run_legacy_alter_table_oracle(false).await;
        run_legacy_alter_table_oracle(true).await;
    });
}

async fn run_column_names_and_analyze_limit_oracle(file_backed: bool) {
    let dir = tempfile::tempdir().unwrap();
    let (f, r) = if file_backed {
        let f_path = dir.path().join("frank_e8ynp_cols.db");
        let r_path = dir.path().join("stock_e8ynp_cols.db");
        (
            Connection::open(f_path.to_str().unwrap()).await.unwrap(),
            rusqlite::Connection::open(&r_path).unwrap(),
        )
    } else {
        (
            Connection::open(":memory:").await.unwrap(),
            rusqlite::Connection::open_in_memory().unwrap(),
        )
    };
    let mode = if file_backed { "file" } else { "mem" };

    exec_both(
        &f,
        &r,
        "CREATE TABLE t(a INT, b INT);\
         CREATE TABLE t2(a INT, c INT);\
         CREATE VIEW v AS SELECT a FROM t;\
         INSERT INTO t VALUES (1, 2);\
         INSERT INTO t2 VALUES (1, 3);",
    )
    .await;

    let queries = [
        "SELECT a FROM t",
        "SELECT t.a FROM t",
        "SELECT a AS alias FROM t",
        "SELECT x.a FROM t AS x",
        "SELECT a + 1 FROM t",
        "SELECT t.a, t2.a FROM t JOIN t2 ON t.a = t2.a",
        "SELECT a FROM (SELECT a FROM t)",
        "SELECT a FROM (SELECT a FROM t) AS sub",
        "SELECT a FROM v",
        "WITH c AS (SELECT a FROM t) SELECT a FROM c",
        "SELECT * FROM t",
        "SELECT t.* FROM t",
        "SELECT x.* FROM t AS x",
        "SELECT * FROM t JOIN t2 USING(a)",
    ];

    for full in [0, 1] {
        for short in [0, 1] {
            exec_both(
                &f,
                &r,
                &format!(
                    "PRAGMA full_column_names = {full}; PRAGMA short_column_names = {short};"
                ),
            )
            .await;
            for sql in queries {
                let r_cols: Vec<String> = r
                    .prepare(sql)
                    .unwrap()
                    .column_names()
                    .map(str::to_owned)
                    .collect();
                let f_cols = f.prepare(sql).await.unwrap().column_names();
                assert_eq!(
                    f_cols, r_cols,
                    "{mode}: column name mismatch for full={full} short={short} on `{sql}`"
                );
            }
        }
    }

    // CREATE VIEW under full=1, short=0 still defines bare column name `a`.
    exec_both(
        &f,
        &r,
        "PRAGMA full_column_names = 1; PRAGMA short_column_names = 0;\
         CREATE VIEW v2 AS SELECT a FROM t;",
    )
    .await;
    agree_outcome(
        &f,
        &r,
        &format!("{mode}_view_col_names_unaffected"),
        "SELECT name FROM pragma_table_info('v2')",
    )
    .await;

    // Reset column name pragmas and verify analysis_limit bounds ANALYZE index scanning.
    exec_both(
        &f,
        &r,
        "PRAGMA full_column_names = 0; PRAGMA short_column_names = 1;\
         CREATE TABLE big(id INTEGER PRIMARY KEY, k INT);\
         CREATE INDEX idx_big_k ON big(k);\
         WITH RECURSIVE cnt(x) AS (VALUES(1) UNION ALL SELECT x + 1 FROM cnt WHERE x < 200)\
         INSERT INTO big SELECT x, x % 5 FROM cnt;",
    )
    .await;
    agree_outcome(&f, &r, &format!("{mode}_anl_lim_0"), "PRAGMA analysis_limit = 0").await;
    exec_both(&f, &r, "ANALYZE").await;
    agree_outcome(
        &f,
        &r,
        &format!("{mode}_anl_stat_full"),
        "SELECT tbl, idx, stat FROM sqlite_stat1 WHERE tbl = 'big' ORDER BY idx",
    )
    .await;

    // With analysis_limit = 15, ANALYZE caps index scan to 15 entries and still populates sqlite_stat1.
    agree_outcome(&f, &r, &format!("{mode}_anl_lim_15"), "PRAGMA analysis_limit = 15").await;
    exec_both(&f, &r, "ANALYZE").await;
    let limited_stat = text_column(
        &f,
        "SELECT stat FROM sqlite_stat1 WHERE tbl = 'big' AND idx = 'idx_big_k'",
    )
    .await;
    assert_eq!(limited_stat.len(), 1);
    let stat_str = &limited_stat[0];
    let parts: Vec<u64> = stat_str
        .split_whitespace()
        .map(|p| p.parse::<u64>().unwrap())
        .collect();
    assert_eq!(parts.len(), 2, "{mode}: expected 2 stat parts, got `{stat_str}`");
    assert_eq!(parts[0], 200, "{mode}: total table rows should stay 200");
    assert!(
        parts[1] < 40,
        "{mode}: bounded analysis_limit=15 sample should produce smaller per-key avg than full scan (40), got `{stat_str}`"
    );
}

#[test]
fn full_and_short_column_names_and_analyze_limit_oracle_bd_e8ynp() {
    asupersync::test_utils::run_test(|| async {
        run_column_names_and_analyze_limit_oracle(false).await;
        run_column_names_and_analyze_limit_oracle(true).await;
    });
}

async fn run_bd_8zi1b_pragmas_and_cache_spill_oracle(file_backed: bool) {
    let dir = tempfile::tempdir().unwrap();
    let mode = if file_backed { "file" } else { "mem" };
    let (f, r) = if file_backed {
        let f_path = dir.path().join("frank_bd_8zi1b.db");
        let r_path = dir.path().join("stock_bd_8zi1b.db");
        (
            Connection::open(f_path.to_str().unwrap()).await.unwrap(),
            rusqlite::Connection::open(&r_path).unwrap(),
        )
    } else {
        (
            Connection::open(":memory:").await.unwrap(),
            rusqlite::Connection::open_in_memory().unwrap(),
        )
    };

    // Bare queries on a fresh connection: all 7 pragmas in bd-8zi1b must match
    // live rusqlite (SQLite 3.54.1), including cache_spill = 483.
    for pragma in [
        "PRAGMA fullfsync",
        "PRAGMA legacy_alter_table",
        "PRAGMA count_changes",
        "PRAGMA full_column_names",
        "PRAGMA short_column_names",
        "PRAGMA empty_result_callbacks",
        "PRAGMA cache_spill",
    ] {
        agree_outcome(&f, &r, &format!("{mode}_bare_{pragma}"), pragma).await;
    }

    // Non-default assignment + readback + restore for every boolean flag pragma
    // in bd-8zi1b (assignments emit 0 rows; readbacks must never silently stay 0).
    for (name, non_default, default_val) in [
        ("fullfsync", "1", "0"),
        ("legacy_alter_table", "1", "0"),
        ("count_changes", "1", "0"),
        ("full_column_names", "1", "0"),
        ("short_column_names", "0", "1"),
        ("empty_result_callbacks", "1", "0"),
    ] {
        let set_non_default = format!("PRAGMA {name} = {non_default}");
        let bare = format!("PRAGMA {name}");
        let set_default = format!("PRAGMA {name} = {default_val}");
        agree_outcome(&f, &r, &format!("{mode}_set_nd_{name}"), &set_non_default).await;
        agree_outcome(&f, &r, &format!("{mode}_get_nd_{name}"), &bare).await;
        agree_outcome(&f, &r, &format!("{mode}_set_df_{name}"), &set_default).await;
        agree_outcome(&f, &r, &format!("{mode}_get_df_{name}"), &bare).await;
    }

    // cache_spill algebra under default negative cache_size (-2000), smaller
    // negative budgets, positive page counts, negative spill KiB budgets, and
    // OFF / ON toggles.
    for sql in [
        "PRAGMA cache_spill",
        "PRAGMA cache_spill = -100",
        "PRAGMA cache_spill",
        "PRAGMA cache_size = -1000",
        "PRAGMA cache_spill",
        "PRAGMA cache_size = -500",
        "PRAGMA cache_spill",
        "PRAGMA cache_size = -4",
        "PRAGMA cache_spill",
        "PRAGMA cache_size = 100",
        "PRAGMA cache_spill",
        "PRAGMA cache_size = -2000",
        "PRAGMA cache_spill = -3000",
        "PRAGMA cache_spill",
        "PRAGMA cache_spill = OFF",
        "PRAGMA cache_spill",
        "PRAGMA cache_spill = ON",
        "PRAGMA cache_spill",
        "PRAGMA cache_spill = 0",
        "PRAGMA cache_spill",
        "PRAGMA cache_spill = 1",
        "PRAGMA cache_spill",
        "PRAGMA cache_size = 0",
        "PRAGMA cache_spill = -1",
        "PRAGMA cache_spill",
    ] {
        agree_outcome(&f, &r, &format!("{mode}_cs_{sql}"), sql).await;
    }

    drop(f);
    drop(r);

    // Verify exact szExtra=136 parity across all 8 SQLite page sizes.
    for ps in [512, 1024, 2048, 4096, 8192, 16384, 32768, 65536] {
        let (pf, pr) = if file_backed {
            let fp = dir.path().join(format!("frank_ps_{ps}.db"));
            let rp = dir.path().join(format!("stock_ps_{ps}.db"));
            (
                Connection::open(fp.to_str().unwrap()).await.unwrap(),
                rusqlite::Connection::open(&rp).unwrap(),
            )
        } else {
            (
                Connection::open(":memory:").await.unwrap(),
                rusqlite::Connection::open_in_memory().unwrap(),
            )
        };
        let set_ps = format!("PRAGMA page_size = {ps}");
        exec_both(&pf, &pr, &set_ps).await;
        agree_outcome(
            &pf,
            &pr,
            &format!("{mode}_ps{ps}_before_tbl"),
            "PRAGMA cache_spill",
        )
        .await;
        exec_both(&pf, &pr, "CREATE TABLE t(x)").await;
        agree_outcome(
            &pf,
            &pr,
            &format!("{mode}_ps{ps}_after_tbl"),
            "PRAGMA cache_spill",
        )
        .await;
    }
}

#[test]
fn bd_8zi1b_pragmas_and_cache_spill_oracle() {
    let _guard = PROCESS_HEAP_LIMIT_GUARD
        .read()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    asupersync::test_utils::run_test(|| async {
        run_bd_8zi1b_pragmas_and_cache_spill_oracle(false).await;
        run_bd_8zi1b_pragmas_and_cache_spill_oracle(true).await;
    });
}
