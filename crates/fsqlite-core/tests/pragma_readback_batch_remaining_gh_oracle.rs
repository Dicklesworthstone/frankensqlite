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
        .unwrap_or_else(|e| panic!("frank `{sql}`: {e:?}"))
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
        .unwrap_or_else(|e| panic!("frank exec `{sql}`: {e:?}"));
    r.execute_batch(sql)
        .unwrap_or_else(|e| panic!("rusqlite exec `{sql}`: {e:?}"));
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

/// #280: soft_heap_limit / hard_heap_limit set/get round-trip. These are
/// process-global in both engines but each reads its own independent store.
#[test]
fn heap_limit_readback_gh280() {
    asupersync::test_utils::run_test(|| async {
        let f = Connection::open(":memory:").await.unwrap();
        let r = rusqlite::Connection::open_in_memory().unwrap();
        exec_both(&f, &r, "PRAGMA soft_heap_limit=1000000").await;
        agree_ordered(&f, &r, "PRAGMA soft_heap_limit").await; // 1000000
        exec_both(&f, &r, "PRAGMA hard_heap_limit=2000000").await;
        agree_ordered(&f, &r, "PRAGMA hard_heap_limit").await; // 2000000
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
