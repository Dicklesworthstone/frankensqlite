#![recursion_limit = "512"]

//! bd-5310l / bd-5h410 — the validated-statement cache must leave every outcome
//! as the uncached path gives it, and stock SQLite with it.
//!
//! `Connection::query` / `execute` skip a top-level statement's pre-dispatch
//! rewrites and validation when the same parsed tree passed them before under
//! an equal guard: the catalog version, the function-registry generation,
//! `PRAGMA foreign_keys` and `PRAGMA trusted_schema`, on a connection with no
//! attached database and no virtual-table state of its own.
//!
//! Three arms run every statement:
//!
//! * `cached`: an ordinary connection, which uses the cache;
//! * `reference`: a connection with a scratch database attached, which the
//!   cache never serves, so it runs every statement uncached;
//! * `stock`: rusqlite (SQLite 3.54.1).
//!
//! The cached and reference arms must agree exactly, rows and error text,
//! `changes()` and `last_insert_rowid()` included. Both are held to stock:
//! rows and success or failure always, the error text wherever the reference
//! arm's text is stock's. Each probe runs three times per state, so the later
//! runs are the ones a stale entry would serve.
//!
//! The second test changes one guard input at a time and asserts, through
//! the connection's hit and miss counters, that the next run misses, that
//! changes outside the guard leave it hitting, and that the eligibility rules
//! keep attached databases and virtual tables out of the cache.

use fsqlite_core::connection::Connection;
use fsqlite_error::{FrankenError, Result};
use fsqlite_func::vtab::{ErasedVtabInstance, VtabModuleFactory};
use fsqlite_func::{AggregateFunction, ScalarFunction};
use fsqlite_types::cx::Cx;
use fsqlite_types::value::SqliteValue;

fn text_of(value: &SqliteValue) -> String {
    match value {
        SqliteValue::Null => "NULL".to_owned(),
        SqliteValue::Integer(value) => value.to_string(),
        SqliteValue::Float(value) => format!("{value:?}"),
        SqliteValue::Text(value) => value.to_string(),
        SqliteValue::Blob(value) => format!("{value:?}"),
    }
}

/// One statement on fsqlite: rows as text lines, or the error text.
async fn run(conn: &Connection, sql: &str) -> std::result::Result<Vec<String>, String> {
    conn.query(sql)
        .await
        .map(|rows| {
            rows.iter()
                .map(|row| {
                    row.values()
                        .iter()
                        .map(text_of)
                        .collect::<Vec<_>>()
                        .join("|")
                })
                .collect()
        })
        .map_err(|error| error.to_string())
}

/// One statement on stock SQLite: rows as text lines, or the error text.
fn run_stock(conn: &rusqlite::Connection, sql: &str) -> std::result::Result<Vec<String>, String> {
    let mut statement = conn.prepare(sql).map_err(|error| error.to_string())?;
    let columns = statement.column_count();
    let mut rows = statement.query([]).map_err(|error| error.to_string())?;
    let mut out = Vec::new();
    loop {
        let row = match rows.next() {
            Ok(Some(row)) => row,
            Ok(None) => break,
            Err(error) => return Err(error.to_string()),
        };
        let mut cells = Vec::with_capacity(columns);
        for index in 0..columns {
            let value: rusqlite::types::Value =
                row.get(index).map_err(|error| error.to_string())?;
            cells.push(match value {
                rusqlite::types::Value::Null => "NULL".to_owned(),
                rusqlite::types::Value::Integer(value) => value.to_string(),
                rusqlite::types::Value::Real(value) => format!("{value:?}"),
                rusqlite::types::Value::Text(value) => value,
                rusqlite::types::Value::Blob(value) => format!("{value:?}"),
            });
        }
        out.push(cells.join("|"));
    }
    Ok(out)
}

/// The three arms (see the module comment).
struct Arms {
    cached: Connection,
    reference: Connection,
    stock: rusqlite::Connection,
    /// Statements whose error text the reference arm already words
    /// differently from stock (older than this cache; reported, not failed).
    wording: Vec<String>,
    /// Cache hits on the cached arm by the statements under test (the
    /// `changes()` probes that follow each one are not counted).
    hits: u64,
}

impl Arms {
    async fn open(dir: &tempfile::TempDir, name: &str) -> Self {
        let path = |suffix: &str| {
            dir.path()
                .join(format!("{name}_{suffix}.db"))
                .to_str()
                .expect("utf-8 path")
                .to_owned()
        };
        let cached = Connection::open(&path("cached"))
            .await
            .expect("open cached");
        let reference = Connection::open(&path("reference"))
            .await
            .expect("open reference");
        for conn in [&cached, &reference] {
            conn.execute("PRAGMA journal_mode=WAL").await.expect("wal");
        }
        // An attached database keeps the reference arm out of the cache.
        reference
            .execute("ATTACH DATABASE ':memory:' AS keeper_reference")
            .await
            .expect("attach on the reference arm");
        let stock = rusqlite::Connection::open(path("stock")).expect("open stock");
        Self {
            cached,
            reference,
            stock,
            wording: Vec::new(),
            hits: 0,
        }
    }

    /// Run `sql` on the three arms and compare as the module comment says.
    async fn step(&mut self, sql: &str) {
        let (hits_before, _) = self.cached.validated_statement_cache_counts();
        let cached = run(&self.cached, sql).await;
        self.hits += self.cached.validated_statement_cache_counts().0 - hits_before;
        let reference = run(&self.reference, sql).await;
        let stock = run_stock(&self.stock, sql);
        assert_eq!(
            cached, reference,
            "cached and uncached runs differ for: {sql}"
        );
        match (&cached, &stock) {
            (Ok(rows), Ok(stock_rows)) => {
                assert_eq!(rows, stock_rows, "rows differ from stock for: {sql}");
            }
            (Err(error), Err(stock_error)) => {
                if error != stock_error {
                    self.wording.push(format!(
                        "{sql}\n    fsqlite: {error}\n    stock:   {stock_error}"
                    ));
                }
            }
            (ours, theirs) => {
                panic!(
                    "outcome differs from stock for: {sql}\n fsqlite: {ours:?}\n stock: {theirs:?}"
                )
            }
        }
        for probe in [
            "SELECT changes()",
            "SELECT total_changes()",
            "SELECT last_insert_rowid()",
        ] {
            let ours = run(&self.cached, probe).await;
            assert_eq!(
                ours,
                run(&self.reference, probe).await,
                "{probe} after: {sql}"
            );
            // total_changes() also counts the schema statements, whose counts
            // other suites hold to stock.
            if probe != "SELECT total_changes()" {
                assert_eq!(
                    ours,
                    run_stock(&self.stock, probe),
                    "{probe} vs stock after: {sql}"
                );
            }
        }
    }

    /// Run each of `probes` three times in a row.
    async fn probe(&mut self, probes: &[&str]) {
        for sql in probes {
            for _ in 0..3 {
                self.step(sql).await;
            }
        }
    }

    /// Run a schema, pragma or transaction statement on the three arms. The
    /// cached and reference arms must agree exactly; stock must succeed or
    /// fail with them, but what such a statement returns and how it leaves
    /// `changes()` is other suites' business.
    async fn setup(&self, sql: &str) {
        let cached = run(&self.cached, sql).await;
        let reference = run(&self.reference, sql).await;
        let stock = run_stock(&self.stock, sql);
        assert_eq!(
            cached, reference,
            "cached and uncached runs differ for: {sql}"
        );
        assert_eq!(
            cached.is_ok(),
            stock.is_ok(),
            "outcome differs from stock for: {sql}\n fsqlite: {cached:?}\n stock: {stock:?}"
        );
        for probe in [
            "SELECT changes()",
            "SELECT total_changes()",
            "SELECT last_insert_rowid()",
        ] {
            assert_eq!(
                run(&self.cached, probe).await,
                run(&self.reference, probe).await,
                "{probe} after: {sql}"
            );
        }
    }

    async fn steps(&self, sqls: &[&str]) {
        for sql in sqls {
            self.setup(sql).await;
        }
    }

    /// The cache served something on the cached arm and nothing on the
    /// reference arm (the comparisons above would otherwise prove little).
    fn assert_engaged(&self, what: &str) {
        assert!(self.hits > 0, "{what}: the cached arm never hit");
        assert_eq!(
            self.reference.validated_statement_cache_counts(),
            (0, 0),
            "{what}: the reference arm must stay uncached"
        );
    }

    fn report(&self, what: &str) {
        for line in &self.wording {
            eprintln!("[{what}] error wording older than the cache (reference arm too): {line}");
        }
    }
}

/// `kind(x)`: a scalar identity, or (registered later under the same name
/// and arity) an aggregate, to change what validation says of one call.
struct KindScalar;

impl ScalarFunction for KindScalar {
    fn name(&self) -> &str {
        "kind_fn"
    }

    fn num_args(&self) -> i32 {
        1
    }

    fn invoke(&self, args: &[SqliteValue]) -> Result<SqliteValue> {
        Ok(args[0].clone())
    }
}

struct KindAggregate;

impl AggregateFunction for KindAggregate {
    type State = i64;

    fn initial_state(&self) -> Self::State {
        0
    }

    fn step(&self, state: &mut Self::State, _args: &[SqliteValue]) -> Result<()> {
        *state += 1;
        Ok(())
    }

    fn finalize(&self, state: Self::State) -> Result<SqliteValue> {
        Ok(SqliteValue::Integer(state))
    }

    fn num_args(&self) -> i32 {
        1
    }

    fn name(&self) -> &str {
        "kind_fn"
    }
}

/// A module that is only ever registered, never instantiated.
struct UnusedModule;

impl VtabModuleFactory for UnusedModule {
    fn create(&self, _cx: &Cx, _args: &[&str]) -> Result<Box<dyn ErasedVtabInstance>> {
        Err(FrankenError::internal(
            "the keeper never instantiates this module",
        ))
    }
}

#[test]
fn validated_statements_run_as_uncached_and_as_stock_across_every_guard_change() {
    // Under `opt-level=0`, the combined multi-phase async test future holding
    // two `Connection` instances exceeds the default 2 MiB libtest thread stack.
    let handle = std::thread::Builder::new()
        .name("bd_5310l_oracle".to_owned())
        .stack_size(16 * 1024 * 1024)
        .spawn(|| {
            asupersync::test_utils::run_test(|| async {
                run_validated_statements_oracle().await;
            });
        })
        .expect("spawn oracle thread");
    handle.join().expect("oracle thread panicked");
}

async fn run_validated_statements_oracle() {
    let dir = tempfile::tempdir().expect("tempdir");
    run_catalog_oracle(&dir).await;
    run_foreign_keys_oracle(&dir).await;
    run_pragmas_oracle(&dir).await;
    run_attach_oracle(&dir).await;
    run_vtab_oracle(&dir).await;
    run_function_registry_oracle().await;
}

async fn run_catalog_oracle(dir: &tempfile::TempDir) {
    // --- the catalog: a forced partial index redefined, DDL rolled back
    // to a savepoint (the schema cookie comes back, the catalog does not),
    // TEMP shadowing, views redefined.
    let mut arms = Arms::open(dir, "catalog").await;
    arms.setup("CREATE TABLE t (id INTEGER PRIMARY KEY, a INTEGER, b TEXT)")
        .await;
    let rows = (1..=40)
        .map(|value| format!("({value}, 'row-{value}')"))
        .collect::<Vec<_>>()
        .join(", ");
    arms.step(&format!("INSERT INTO t(a, b) VALUES {rows}"))
        .await;
    arms.setup("CREATE INDEX t_part ON t(a) WHERE a > 10").await;
    let catalog_probes = [
        "SELECT id FROM t INDEXED BY t_part WHERE a > 20 ORDER BY id",
        "SELECT a, b FROM t WHERE id = 7",
        "SELECT * FROM t WHERE id < 3 ORDER BY id",
        "UPDATE t SET b = b || '+' WHERE id = 5",
        "INSERT INTO t(a, b) VALUES (100, 'hundred')",
        "DELETE FROM t WHERE a = 100",
    ];
    arms.probe(&catalog_probes).await;
    arms.steps(&[
        "DROP INDEX t_part",
        "CREATE INDEX t_part ON t(a) WHERE a > 30",
    ])
    .await;
    // Stock: a > 20 no longer implies the index's a > 30.
    arms.probe(&catalog_probes).await;
    arms.steps(&[
        "BEGIN",
        "SAVEPOINT s1",
        "DROP INDEX t_part",
        "CREATE INDEX t_part ON t(a) WHERE a > 5",
    ])
    .await;
    arms.probe(&catalog_probes).await;
    arms.setup("ROLLBACK TO s1").await;
    arms.probe(&catalog_probes).await;
    arms.steps(&["ALTER TABLE t ADD COLUMN c INTEGER DEFAULT 3"])
        .await;
    arms.probe(&[
        "SELECT c FROM t WHERE id = 2",
        "SELECT * FROM t WHERE id = 2",
    ])
    .await;
    arms.setup("ROLLBACK TO s1").await;
    arms.steps(&["ALTER TABLE t ADD COLUMN d TEXT DEFAULT 'dee'"])
        .await;
    arms.probe(&[
        "SELECT c FROM t WHERE id = 2",
        "SELECT d FROM t WHERE id = 2",
        "SELECT * FROM t WHERE id = 2",
    ])
    .await;
    arms.steps(&["RELEASE s1", "COMMIT"]).await;
    arms.probe(&[
        "SELECT d FROM t WHERE id = 2",
        "SELECT * FROM t WHERE id = 2",
    ])
    .await;
    // TEMP shadowing, plain and inside a savepoint.
    let shadow_probes = [
        "SELECT a FROM t WHERE id = 1",
        "SELECT * FROM t WHERE id = 1",
        "UPDATE t SET a = a + 1 WHERE id = 1",
    ];
    arms.probe(&shadow_probes).await;
    arms.setup("CREATE TEMP TABLE t (id INTEGER PRIMARY KEY, z TEXT)")
        .await;
    arms.step("INSERT INTO temp.t VALUES (1, 'shadow')").await;
    arms.probe(&shadow_probes).await;
    arms.setup("DROP TABLE temp.t").await;
    arms.probe(&shadow_probes).await;
    arms.steps(&[
        "BEGIN",
        "SAVEPOINT s2",
        "CREATE TEMP TABLE t (id INTEGER PRIMARY KEY, a TEXT)",
        "INSERT INTO temp.t VALUES (1, 'temp-a')",
    ])
    .await;
    arms.probe(&shadow_probes).await;
    arms.setup("ROLLBACK TO s2").await;
    arms.probe(&shadow_probes).await;
    arms.steps(&["RELEASE s2", "COMMIT"]).await;
    // Views redefined over the same name.
    arms.setup("CREATE VIEW v AS SELECT id, a FROM t").await;
    let view_probes = [
        "SELECT * FROM v WHERE id = 3",
        "SELECT a FROM v WHERE id = 3",
    ];
    arms.probe(&view_probes).await;
    arms.steps(&["DROP VIEW v", "CREATE VIEW v AS SELECT id, b FROM t"])
        .await;
    arms.probe(&view_probes).await;
    // Distinct literals share one parameterized tree.
    for key in 1..12 {
        arms.step(&format!("SELECT a, b FROM t WHERE id = {key}"))
            .await;
        arms.step(&format!("UPDATE t SET a = a + {key} WHERE id = {key}"))
            .await;
    }
    arms.step("SELECT id, a, b FROM t ORDER BY id").await;
    arms.assert_engaged("catalog");
    arms.report("catalog");
}

async fn run_foreign_keys_oracle(dir: &tempfile::TempDir) {
    // --- PRAGMA foreign_keys: the DELETE truncate optimization skips a
    // forced partial index only while no foreign key needs the parent rows.
    let mut arms = Arms::open(dir, "fk").await;
    arms.steps(&[
        "CREATE TABLE p (id INTEGER PRIMARY KEY, v INTEGER)",
        "CREATE TABLE c (id INTEGER PRIMARY KEY, pid INTEGER REFERENCES p(id))",
        "CREATE INDEX p_part ON p(v) WHERE v > 100",
        "INSERT INTO p VALUES (1, 1), (2, 2)",
    ])
    .await;
    for setting in ["OFF", "ON", "OFF"] {
        arms.setup(&format!("PRAGMA foreign_keys = {setting}"))
            .await;
        for _ in 0..3 {
            for sql in [
                "DELETE FROM p INDEXED BY p_part",
                "INSERT OR IGNORE INTO p VALUES (1, 1), (2, 2)",
                "SELECT count(*) FROM p",
            ] {
                arms.step(sql).await;
            }
        }
    }
    arms.assert_engaged("foreign_keys");
    arms.report("foreign_keys");
}

async fn run_pragmas_oracle(dir: &tempfile::TempDir) {
    // --- pragmas flipped between runs: two a validator does not read, and
    // trusted_schema, a guard input since bd-4xgk8.
    let mut arms = Arms::open(dir, "pragmas").await;
    arms.steps(&[
        "CREATE TABLE r (n INTEGER)",
        "CREATE TRIGGER r_more AFTER INSERT ON r WHEN new.n < 3 BEGIN INSERT INTO r VALUES (new.n + 1); END",
        "CREATE TABLE s (id INTEGER PRIMARY KEY, b TEXT)",
        "INSERT INTO s(b) VALUES ('Row-a'), ('row-b'), ('ROW-c')",
        "CREATE VIEW sv AS SELECT upper(b) AS ub FROM s",
    ])
    .await;
    for setting in ["OFF", "ON", "OFF"] {
        for pragma in ["recursive_triggers", "case_sensitive_like", "trusted_schema"] {
            arms.setup(&format!("PRAGMA {pragma} = {setting}")).await;
        }
        arms.probe(&[
            "INSERT INTO r VALUES (0)",
            "SELECT count(*) FROM r",
            "SELECT count(*) FROM s WHERE b LIKE 'row-%'",
            "SELECT ub FROM sv ORDER BY ub",
        ])
        .await;
        arms.step("DELETE FROM r").await;
    }
    // A double-quoted name: a string while no such column exists, the
    // column once it does.
    arms.probe(&["SELECT \"zz\" FROM s WHERE id = 1"]).await;
    arms.setup("ALTER TABLE s ADD COLUMN zz TEXT DEFAULT 'column'")
        .await;
    arms.probe(&["SELECT \"zz\" FROM s WHERE id = 1"]).await;
    arms.assert_engaged("pragmas");
    arms.report("pragmas");
}

async fn run_attach_oracle(dir: &tempfile::TempDir) {
    // --- an attached database, attached, detached and replaced by a main
    // table of the same name.
    let mut arms = Arms::open(dir, "attach").await;
    arms.steps(&[
        "CREATE TABLE m (id INTEGER PRIMARY KEY, x TEXT)",
        "INSERT INTO m VALUES (1, 'main')",
        "ATTACH DATABASE ':memory:' AS aux",
        "CREATE TABLE aux.at (id INTEGER PRIMARY KEY, x TEXT)",
        "INSERT INTO aux.at VALUES (1, 'aux')",
    ])
    .await;
    let attach_probes = [
        "SELECT x FROM aux.at WHERE id = 1",
        "SELECT x FROM at WHERE id = 1",
        "SELECT x FROM m WHERE id = 1",
    ];
    arms.probe(&attach_probes).await;
    arms.setup("DETACH DATABASE aux").await;
    arms.probe(&attach_probes).await;
    arms.steps(&[
        "CREATE TABLE at (id INTEGER PRIMARY KEY, x TEXT)",
        "INSERT INTO at VALUES (1, 'main-at')",
    ])
    .await;
    arms.probe(&attach_probes).await;
    arms.assert_engaged("attach");
    arms.report("attach");
}

async fn run_vtab_oracle(dir: &tempfile::TempDir) {
    // --- a virtual table: its statements are never cached, and the rest
    // of the connection's statements stop being cached while it exists.
    let mut arms = Arms::open(dir, "vtab").await;
    arms.steps(&[
        "CREATE TABLE plain (id INTEGER PRIMARY KEY, body TEXT)",
        "INSERT INTO plain VALUES (1, 'alpha beta'), (2, 'beta gamma')",
    ])
    .await;
    arms.probe(&["SELECT id FROM plain WHERE body LIKE '%beta%' ORDER BY id"])
        .await;
    arms.assert_engaged("vtab (before)");
    arms.steps(&[
        "CREATE VIRTUAL TABLE ft USING fts5(body)",
        "INSERT INTO ft(rowid, body) SELECT id, body FROM plain",
    ])
    .await;
    let before = arms.cached.validated_statement_cache_counts();
    arms.probe(&[
        "SELECT rowid FROM ft WHERE ft MATCH 'beta' ORDER BY rowid",
        "SELECT id FROM plain WHERE body LIKE '%gamma%' ORDER BY id",
    ])
    .await;
    assert_eq!(
        arms.cached.validated_statement_cache_counts(),
        before,
        "no statement is cached while a virtual table is live"
    );
    arms.report("vtab");
}

async fn run_function_registry_oracle() {
    // --- the function registry: a scalar replaced by an aggregate of the
    // same name and arity. Stock has no such function, so the cached arm
    // is held to the reference arm alone here.
    let cached = Connection::open(":memory:").await.expect("open");
    let reference = Connection::open(":memory:").await.expect("open");
    reference
        .execute("ATTACH DATABASE ':memory:' AS keeper_reference")
        .await
        .expect("attach");
    for conn in [&cached, &reference] {
        conn.execute_batch(
            "CREATE TABLE f (id INTEGER PRIMARY KEY, a INTEGER, b INTEGER);
             INSERT INTO f VALUES (1, 10, 0), (2, 20, 0);",
        )
        .await
        .expect("setup");
        conn.register_deterministic_scalar_function(KindScalar);
    }
    let function_probes = [
        "UPDATE f SET b = kind_fn(a) WHERE id = 1",
        "SELECT kind_fn(a) FROM f WHERE id = 2",
        "SELECT id FROM f WHERE kind_fn(a) > 15",
        "SELECT b FROM f WHERE id = 1",
    ];
    for phase in 0..2 {
        if phase == 1 {
            for conn in [&cached, &reference] {
                conn.register_aggregate_function(KindAggregate);
            }
        }
        for sql in function_probes {
            for _ in 0..3 {
                assert_eq!(
                    run(&cached, sql).await,
                    run(&reference, sql).await,
                    "cached and uncached runs differ for: {sql} (phase {phase})"
                );
            }
        }
    }
    assert!(cached.validated_statement_cache_counts().0 > 0);
    // A collation loaded by SQL only adds a name: a statement that failed
    // without it was never cached, and one that passed stays right.
    for conn in [&cached, &reference] {
        conn.execute_batch(
            "CREATE TABLE w (id INTEGER PRIMARY KEY, word TEXT); INSERT INTO w VALUES (1, 'b'), (2, 'a');",
        )
        .await
        .expect("setup");
    }
    for sql in [
        "SELECT word FROM w ORDER BY word COLLATE keeper_icu",
        "SELECT icu_load_collation('en_US', 'keeper_icu')",
        "SELECT word FROM w ORDER BY word COLLATE keeper_icu",
        "SELECT word FROM w ORDER BY word",
        "SELECT icu_load_collation('de_DE', 'keeper_icu')",
        "SELECT word FROM w ORDER BY word COLLATE keeper_icu",
        "SELECT word FROM w ORDER BY word",
    ] {
        for _ in 0..2 {
            assert_eq!(
                run(&cached, sql).await,
                run(&reference, sql).await,
                "cached and uncached runs differ for: {sql}"
            );
        }
    }
    // The engine's own table function (stock has none): never served from
    // the cache, and the same answer as uncached.
    let (hits_before, _) = cached.validated_statement_cache_counts();
    for _ in 0..3 {
        let sql = "SELECT count(*) >= 0, typeof(count(*)) FROM fsqlite_cache_pages()";
        assert_eq!(run(&cached, sql).await, run(&reference, sql).await, "{sql}");
    }
    assert_eq!(
        cached.validated_statement_cache_counts().0,
        hits_before,
        "a statement over fsqlite_cache_pages() is never a hit"
    );
}

/// Hits and misses since the previous call.
struct Counts {
    last: (u64, u64),
}

impl Counts {
    fn new(conn: &Connection) -> Self {
        Self {
            last: conn.validated_statement_cache_counts(),
        }
    }

    /// `(hits, misses)` since the last call.
    fn delta(&mut self, conn: &Connection) -> (u64, u64) {
        let now = conn.validated_statement_cache_counts();
        let delta = (now.0 - self.last.0, now.1 - self.last.1);
        self.last = now;
        delta
    }
}

const PROBE: &str = "SELECT a FROM t WHERE id = 1";

/// Run `PROBE` once and return the hit/miss delta.
async fn probe_once(conn: &Connection, counts: &mut Counts) -> (u64, u64) {
    counts.delta(conn);
    conn.query(PROBE).await.expect("probe");
    counts.delta(conn)
}

#[test]
fn each_guard_input_alone_turns_the_next_run_into_a_miss() {
    const HIT: (u64, u64) = (1, 0);
    const MISS: (u64, u64) = (0, 1);
    const BYPASS: (u64, u64) = (0, 0);
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("guard.db");
        let conn = Connection::open(path.to_str().expect("utf-8"))
            .await
            .expect("open");
        conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, a INTEGER)")
            .await
            .expect("ddl");
        conn.execute("INSERT INTO t VALUES (1, 10), (2, 20)")
            .await
            .expect("rows");
        let mut counts = Counts::new(&conn);
        assert_eq!(probe_once(&conn, &mut counts).await, MISS, "first run");
        assert_eq!(probe_once(&conn, &mut counts).await, HIT, "second run");

        // Outside the guard: rows, transactions, other pragmas, other reads.
        for sql in [
            "INSERT INTO t VALUES (3, 30)",
            "UPDATE t SET a = a + 1 WHERE id = 2",
            "BEGIN",
            "COMMIT",
            "PRAGMA cache_size = 123",
            "PRAGMA recursive_triggers = ON",
            "PRAGMA case_sensitive_like = ON",
            "SELECT count(*) FROM t",
        ] {
            conn.execute(sql).await.expect(sql);
            assert_eq!(probe_once(&conn, &mut counts).await, HIT, "after {sql}");
        }

        // Distinct literals: one parameterized tree.
        counts.delta(&conn);
        conn.query("SELECT id, a FROM t WHERE id = 2")
            .await
            .expect("literal");
        conn.query("SELECT id, a FROM t WHERE id = 3")
            .await
            .expect("literal");
        assert_eq!(
            counts.delta(&conn),
            (1, 1),
            "distinct literals share one entry"
        );

        // G1, the catalog version: main DDL, TEMP DDL, a rolled-back savepoint.
        for change in [
            "CREATE TABLE other (x)",
            "CREATE TEMP TABLE temp_other (x)",
            "DROP TABLE temp_other",
            "CREATE INDEX t_a ON t(a)",
            "CREATE VIEW tv AS SELECT a FROM t",
        ] {
            conn.execute(change).await.expect(change);
            assert_eq!(probe_once(&conn, &mut counts).await, MISS, "after {change}");
            assert_eq!(
                probe_once(&conn, &mut counts).await,
                HIT,
                "again after {change}"
            );
        }
        conn.execute_batch("BEGIN; SAVEPOINT sp; CREATE TABLE in_sp (x);")
            .await
            .expect("savepoint ddl");
        assert_eq!(
            probe_once(&conn, &mut counts).await,
            MISS,
            "inside the savepoint"
        );
        conn.execute("ROLLBACK TO sp").await.expect("rollback to");
        assert_eq!(
            probe_once(&conn, &mut counts).await,
            MISS,
            "after ROLLBACK TO"
        );
        assert_eq!(
            probe_once(&conn, &mut counts).await,
            HIT,
            "again after ROLLBACK TO"
        );
        conn.execute_batch("RELEASE sp; COMMIT;")
            .await
            .expect("release");
        assert_ne!(
            probe_once(&conn, &mut counts).await,
            BYPASS,
            "after RELEASE / COMMIT"
        );
        assert_eq!(
            probe_once(&conn, &mut counts).await,
            HIT,
            "again after COMMIT"
        );

        // G2, the function registry.
        conn.register_deterministic_scalar_function(KindScalar);
        assert_eq!(
            probe_once(&conn, &mut counts).await,
            MISS,
            "after a registration"
        );
        assert_eq!(probe_once(&conn, &mut counts).await, HIT, "again");

        // G3, PRAGMA foreign_keys.
        for setting in ["ON", "OFF"] {
            conn.execute(&format!("PRAGMA foreign_keys = {setting}"))
                .await
                .expect("fk");
            assert_eq!(
                probe_once(&conn, &mut counts).await,
                MISS,
                "foreign_keys = {setting}"
            );
            assert_eq!(
                probe_once(&conn, &mut counts).await,
                HIT,
                "again, foreign_keys = {setting}"
            );
        }

        // G4, PRAGMA trusted_schema, which decides whether a persistent view
        // may read a pragma table function (bd-4xgk8).
        for setting in ["OFF", "ON"] {
            conn.execute(&format!("PRAGMA trusted_schema = {setting}"))
                .await
                .expect("trusted_schema");
            assert_eq!(
                probe_once(&conn, &mut counts).await,
                MISS,
                "trusted_schema = {setting}"
            );
            assert_eq!(
                probe_once(&conn, &mut counts).await,
                HIT,
                "again, trusted_schema = {setting}"
            );
        }

        // E2: a statement of a multi-statement batch is parsed afresh each
        // time and is never cached; nor is a non-DML statement.
        counts.delta(&conn);
        conn.execute_batch("SELECT 1; SELECT a FROM t WHERE id = 1;")
            .await
            .expect("batch");
        conn.query("PRAGMA user_version").await.expect("pragma");
        assert_eq!(
            counts.delta(&conn),
            BYPASS,
            "batches and pragmas bypass the cache"
        );

        // E6: a statement whose validation enters a virtual-table callback is
        // never recorded, the engine's own module (fsqlite_cache_pages, whose
        // factory the connection registers itself) included: it misses every
        // time, and so never skips the callback.
        for run in 0..3 {
            counts.delta(&conn);
            let rows = conn
                .query("SELECT count(*) >= 0 FROM fsqlite_cache_pages()")
                .await
                .expect("fsqlite_cache_pages()");
            assert_eq!(rows.len(), 1);
            assert_eq!(
                counts.delta(&conn),
                MISS,
                "fsqlite_cache_pages(), run {run}"
            );
        }
        assert_eq!(
            probe_once(&conn, &mut counts).await,
            HIT,
            "other statements still hit"
        );

        // E4: no attached database.
        conn.execute("ATTACH DATABASE ':memory:' AS aux")
            .await
            .expect("attach");
        assert_eq!(probe_once(&conn, &mut counts).await, BYPASS, "attached");
        assert_eq!(
            probe_once(&conn, &mut counts).await,
            BYPASS,
            "still attached"
        );
        conn.execute("DETACH DATABASE aux").await.expect("detach");
        let after_detach = probe_once(&conn, &mut counts).await;
        assert_ne!(after_detach, BYPASS, "eligible again once detached");
        assert_eq!(
            probe_once(&conn, &mut counts).await,
            HIT,
            "and cached again"
        );

        // E5: no virtual-table instance.
        conn.execute("CREATE VIRTUAL TABLE ft USING fts5(body)")
            .await
            .expect("fts5");
        assert_eq!(
            probe_once(&conn, &mut counts).await,
            BYPASS,
            "a live fts5 table"
        );
        assert_eq!(probe_once(&conn, &mut counts).await, BYPASS, "still live");
        conn.close().await.expect("close");

        // E5: no module registered by the application (sticky).
        let other = Connection::open(":memory:").await.expect("open");
        other
            .execute_batch(
                "CREATE TABLE t (id INTEGER PRIMARY KEY, a INTEGER); INSERT INTO t VALUES (1, 1);",
            )
            .await
            .expect("setup");
        let mut counts = Counts::new(&other);
        assert_eq!(probe_once(&other, &mut counts).await, MISS);
        assert_eq!(probe_once(&other, &mut counts).await, HIT);
        other.register_module("keeper_unused", Box::new(UnusedModule));
        assert_eq!(
            probe_once(&other, &mut counts).await,
            BYPASS,
            "after register_module"
        );
        assert_eq!(
            probe_once(&other, &mut counts).await,
            BYPASS,
            "and from then on"
        );

        // E5: a virtual table created over the engine's own module holds a live
        // instance; while it exists nothing is cached, its own reads included.
        let third = Connection::open(":memory:").await.expect("open");
        third
            .execute_batch(
                "CREATE TABLE t (id INTEGER PRIMARY KEY, a INTEGER); INSERT INTO t VALUES (1, 1);",
            )
            .await
            .expect("setup");
        let mut counts = Counts::new(&third);
        assert_eq!(probe_once(&third, &mut counts).await, MISS);
        assert_eq!(probe_once(&third, &mut counts).await, HIT);
        third
            .execute("CREATE VIRTUAL TABLE cp USING fsqlite_cache_pages")
            .await
            .expect("a virtual table over the engine module");
        for run in 0..3 {
            counts.delta(&third);
            let rows = third
                .query("SELECT count(*) >= 0 FROM cp")
                .await
                .expect("read cp");
            assert_eq!(rows.len(), 1);
            assert_eq!(counts.delta(&third), BYPASS, "a read of cp, run {run}");
            assert_eq!(
                probe_once(&third, &mut counts).await,
                BYPASS,
                "while cp exists, run {run}"
            );
        }
    });
}
