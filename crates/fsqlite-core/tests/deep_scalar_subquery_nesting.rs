//! Nested scalar subqueries must never overflow the native stack.
//!
//! `SELECT (SELECT (SELECT ... 7 ...))` nested about 400 deep used to abort
//! the whole process with a stack overflow on any 8 MiB stack (a main thread
//! or a spawned thread alike), while a 512 MiB thread answered 7: the engine
//! ran out of native stack, the statement was fine. The parser admits 999
//! nested subqueries and refuses the 1000th with "Expression tree is too
//! large (maximum depth 1000)", so every depth up to 999 must either answer
//! correctly or fail with a typed error, and none may crash, whether the
//! statement runs through `query` or through `prepare`.
//!
//! The same holds for every other statement that carries the chain: INSERT
//! (VALUES, SELECT, upsert), RETURNING, CREATE TABLE ... AS, EXPLAIN and
//! EXPLAIN QUERY PLAN, a trigger body (created, then fired), UPDATE, DELETE,
//! and reading a view whose body nests it. Those aborted a 2 MiB thread at
//! 700 levels after the SELECT itself was fixed, because each was cloned
//! before any checkpoint sized for its nesting.
//!
//! Some subqueries run as statements of their own, each on the stack of the
//! one around it: `IN (...) AND ...` filters, HAVING, an aggregate's FILTER,
//! nested WITH. Those use up any stack at some depth, so past it they must be
//! refused with a typed error; 12 levels used to abort a 2 MiB thread
//! (bd-nstak).
//!
//! Stock SQLite refuses this chain much earlier: 3.54 answers 43 levels and
//! refuses 44 with the same message, because it adds the heights of nested
//! SELECTs together while resolving names. The shallow cases here are
//! compared with stock (the bundled rusqlite oracle); the deep ones check
//! fsqlite's own answer, which must be the value every level computes.
//!
//! This target has no harness, so it can run cases on the process's real
//! main thread as well as on small spawned threads. Every case runs in its
//! own child process (this binary, re-run with an environment variable): a
//! stack overflow aborts only that child, and the parent reports the case and
//! the child's exit status.

use std::fmt::Write as _;
use std::io::Read as _;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use fsqlite_core::connection::Connection;
use fsqlite_error::FrankenError;
use fsqlite_types::value::SqliteValue;

/// Set in a child's environment to `PLACEMENT SHAPE DEPTH API`.
const CHILD_ENV: &str = "FSQLITE_DEEP_SCALAR_SUBQUERY_CHILD";
/// Every child line the parent reads starts with this.
const RESULT_PREFIX: &str = "deep-scalar-subquery result: ";
const MIB: usize = 1024 * 1024;
/// The main thread runs under this soft `RLIMIT_STACK` on Linux, the size of
/// the default limit almost every distribution ships.
#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
const MAIN_THREAD_STACK_BYTES: usize = 8 * MIB;
/// Rust's default spawned-thread stack.
const SMALL_THREAD_STACK_BYTES: usize = 2 * MIB;
/// A child that runs longer than this has hung.
const CHILD_TIMEOUT: Duration = Duration::from_mins(15);
/// Deepest nesting the parser admits (`SQLITE_MAX_EXPR_DEPTH` - 1).
const DEEPEST_ADMITTED: usize = 999;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Placement {
    /// The process's own main thread.
    Main,
    /// A spawned thread with exactly this many bytes of stack.
    Thread(usize),
}

impl Placement {
    fn label(self) -> String {
        match self {
            Self::Main => "main".to_owned(),
            Self::Thread(bytes) => format!("thread:{bytes}"),
        }
    }

    fn parse(text: &str) -> Self {
        if text == "main" {
            return Self::Main;
        }
        let bytes = text
            .strip_prefix("thread:")
            .and_then(|bytes| bytes.parse().ok())
            .unwrap_or_else(|| panic!("bad placement {text:?}"));
        Self::Thread(bytes)
    }
}

/// How a case runs its statement.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Api {
    /// `Connection::query`.
    Query,
    /// `Connection::prepare`, then `PreparedStatement::query`.
    Prepared,
}

impl Api {
    fn label(self) -> &'static str {
        match self {
            Self::Query => "query",
            Self::Prepared => "prepared",
        }
    }

    fn parse(text: &str) -> Self {
        [Self::Query, Self::Prepared]
            .into_iter()
            .find(|api| api.label() == text)
            .unwrap_or_else(|| panic!("bad api {text:?}"))
    }
}

/// The statement shapes, each nesting `depth` subqueries.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Shape {
    /// `SELECT (SELECT (... (SELECT 7) ...))`: the reported shape.
    Plain,
    /// `SELECT 1 + (SELECT 1 + (... (SELECT 0) ...))`: every level adds one,
    /// so the answer proves each level ran exactly once.
    Counting,
    /// The plain chain as a table-backed WHERE operand, whose innermost
    /// level reads the table.
    TableWhere,
    /// `SELECT EXISTS (SELECT EXISTS (... (SELECT 1) ...))`.
    Exists,
    /// `SELECT 7 IN (SELECT (SELECT (... (SELECT 7) ...)))`.
    InSubquery,
    /// `SELECT x FROM (SELECT x FROM (... (SELECT 7 AS x) ...))`: nested
    /// derived tables rather than scalar subqueries.
    Derived,
    // Other statement kinds carrying the plain chain `S`. Each used to abort
    // a 2 MiB thread at 700 levels: the statement was cloned before any
    // checkpoint sized for its nesting.
    /// `INSERT INTO t(k, v) VALUES (10, S)`, then reads row 10.
    InsertValues,
    /// `INSERT INTO t(k, v) SELECT 11, S`, then reads row 11.
    InsertSelect,
    /// An upsert whose `DO UPDATE SET v = S` rewrites row 1.
    Upsert,
    /// `INSERT ... RETURNING S`.
    Returning,
    /// `CREATE TABLE u AS SELECT S AS x`, then reads `u`.
    CreateTableAs,
    /// `EXPLAIN SELECT S`.
    Explain,
    /// `EXPLAIN QUERY PLAN SELECT S`.
    ExplainQueryPlan,
    /// A trigger whose body runs `UPDATE t SET v = S`, created and then
    /// fired by an insert.
    Trigger,
    /// `CREATE VIEW dv AS SELECT S AS x`, then `SELECT x FROM dv`: the read
    /// is shallow in its text and deep through the view.
    ViewRead,
    /// `UPDATE t SET v = S WHERE k = 3`.
    Update,
    /// `DELETE FROM t WHERE S`, which deletes every row.
    Delete,
    // Shapes that run each level as a statement of its own.
    /// `SELECT k FROM t WHERE k IN (SELECT k FROM t WHERE k IN (...) AND k > 0)`.
    InFilter,
    /// `(SELECT 1 FROM t GROUP BY v HAVING (SELECT 1 FROM t GROUP BY v HAVING ...))`.
    Having,
    /// `(SELECT count(*) FILTER (WHERE (SELECT count(*) FILTER (WHERE ...))))`.
    AggregateFilter,
    /// `WITH w AS (WITH w AS (...) SELECT x FROM w) SELECT x FROM w`.
    With,
}

/// The table the statement kinds work on.
const TABLE_T: &[&str] = &[
    "CREATE TABLE t(k INTEGER PRIMARY KEY, v INTEGER);",
    "INSERT INTO t(k, v) VALUES (1, 5), (2, 7), (3, 9);",
];

impl Shape {
    /// The SELECT shapes.
    const SELECTS: [Self; 6] = [
        Self::Plain,
        Self::Counting,
        Self::TableWhere,
        Self::Exists,
        Self::InSubquery,
        Self::Derived,
    ];

    /// The other statement kinds.
    const STATEMENTS: [Self; 11] = [
        Self::InsertValues,
        Self::InsertSelect,
        Self::Upsert,
        Self::Returning,
        Self::CreateTableAs,
        Self::Explain,
        Self::ExplainQueryPlan,
        Self::Trigger,
        Self::ViewRead,
        Self::Update,
        Self::Delete,
    ];

    /// The shapes that run each level as a statement of its own.
    const NESTED_STATEMENTS: [Self; 4] = [
        Self::InFilter,
        Self::Having,
        Self::AggregateFilter,
        Self::With,
    ];

    fn label(self) -> &'static str {
        match self {
            Self::InFilter => "in-filter",
            Self::Having => "having",
            Self::AggregateFilter => "aggregate-filter",
            Self::With => "with",
            Self::Plain => "plain",
            Self::Counting => "counting",
            Self::TableWhere => "table-where",
            Self::Exists => "exists",
            Self::InSubquery => "in-subquery",
            Self::Derived => "derived",
            Self::InsertValues => "insert-values",
            Self::InsertSelect => "insert-select",
            Self::Upsert => "upsert",
            Self::Returning => "returning",
            Self::CreateTableAs => "create-table-as",
            Self::Explain => "explain",
            Self::ExplainQueryPlan => "explain-query-plan",
            Self::Trigger => "trigger",
            Self::ViewRead => "view-read",
            Self::Update => "update",
            Self::Delete => "delete",
        }
    }

    fn parse(text: &str) -> Self {
        Self::SELECTS
            .into_iter()
            .chain(Self::STATEMENTS)
            .chain(Self::NESTED_STATEMENTS)
            .find(|shape| shape.label() == text)
            .unwrap_or_else(|| panic!("bad shape {text:?}"))
    }

    fn setup(self) -> &'static [&'static str] {
        match self {
            Self::Plain
            | Self::Counting
            | Self::Exists
            | Self::InSubquery
            | Self::Derived
            | Self::CreateTableAs
            | Self::Explain
            | Self::ExplainQueryPlan
            | Self::AggregateFilter
            | Self::With
            | Self::ViewRead => &[],
            Self::TableWhere
            | Self::InFilter
            | Self::Having
            | Self::InsertValues
            | Self::InsertSelect
            | Self::Upsert
            | Self::Returning
            | Self::Trigger
            | Self::Update
            | Self::Delete => TABLE_T,
        }
    }

    /// Whether the deep statement itself returns the rows to check.
    fn returns_rows(self) -> bool {
        Self::SELECTS.contains(&self)
            || Self::NESTED_STATEMENTS.contains(&self)
            || matches!(
                self,
                Self::Returning | Self::Explain | Self::ExplainQueryPlan
            )
    }

    /// Statements run after the deep one succeeds, before [`Self::check`].
    fn after(self) -> &'static [&'static str] {
        match self {
            Self::Trigger => &["INSERT INTO t(k, v) VALUES (4, 0);"],
            _ => &[],
        }
    }

    /// The query whose rows show what a deep statement that returns no rows
    /// did. It runs through the case's API, so a view read is prepared or
    /// queried like any deep statement.
    fn check(self) -> Option<&'static str> {
        match self {
            Self::InsertValues => Some("SELECT v FROM t WHERE k = 10;"),
            Self::InsertSelect => Some("SELECT v FROM t WHERE k = 11;"),
            Self::Upsert => Some("SELECT v FROM t WHERE k = 1;"),
            Self::CreateTableAs => Some("SELECT x FROM u;"),
            Self::Trigger => Some("SELECT v FROM t WHERE k = 4;"),
            Self::ViewRead => Some("SELECT x FROM dv;"),
            Self::Update => Some("SELECT v FROM t WHERE k = 3;"),
            Self::Delete => Some("SELECT count(*) FROM t;"),
            _ => None,
        }
    }

    /// The rows to compare, from what the statement or its check returned:
    /// an EXPLAIN's listing differs between engines, so it counts as one
    /// `explained` row when it is not empty.
    fn summarize(self, rows: Vec<String>) -> Vec<String> {
        match self {
            Self::Explain | Self::ExplainQueryPlan if !rows.is_empty() => {
                vec!["explained".to_owned()]
            }
            _ => rows,
        }
    }

    fn statement(self, depth: usize) -> String {
        let nest = |open: &str, leaf: &str| {
            let mut sql = String::with_capacity(depth * (open.len() + 1) + leaf.len());
            for _ in 0..depth {
                sql.push_str(open);
            }
            sql.push_str(leaf);
            for _ in 0..depth {
                sql.push(')');
            }
            sql
        };
        let wrap = |open: &str, leaf: &str, close: &str| {
            format!("{}{leaf}{}", open.repeat(depth), close.repeat(depth))
        };
        match self {
            Self::InFilter => format!(
                "{} ORDER BY k;",
                wrap("SELECT k FROM t WHERE k IN (", "SELECT k FROM t", ") AND k > 0")
            ),
            Self::Having => format!(
                "SELECT {};",
                wrap("(SELECT 1 FROM t GROUP BY v HAVING ", "1", ")")
            ),
            Self::AggregateFilter => format!(
                "SELECT {};",
                wrap("(SELECT count(*) FILTER (WHERE ", "1", "))")
            ),
            Self::With => format!(
                "{};",
                wrap("WITH w AS (", "SELECT 7 AS x", ") SELECT x FROM w")
            ),
            Self::Plain => format!("SELECT {};", nest("(SELECT ", "7")),
            Self::Counting => format!("SELECT {};", nest("(SELECT 1 + ", "0")),
            Self::TableWhere => format!(
                "SELECT k FROM t WHERE v = {} ORDER BY k;",
                nest("(SELECT ", "(SELECT max(v) - 2 FROM t)")
            ),
            Self::Exists => format!("SELECT {};", nest("EXISTS (SELECT ", "1")),
            Self::InSubquery => format!("SELECT 7 IN {};", nest("(SELECT ", "7")),
            Self::Derived => format!(
                "SELECT x FROM {};",
                nest("(SELECT x FROM ", "(SELECT 7 AS x)")
            ),
            Self::InsertValues => format!(
                "INSERT INTO t(k, v) VALUES (10, {});",
                nest("(SELECT ", "7")
            ),
            Self::InsertSelect => {
                format!("INSERT INTO t(k, v) SELECT 11, {};", nest("(SELECT ", "7"))
            }
            Self::Upsert => format!(
                "INSERT INTO t(k, v) VALUES (1, 0) ON CONFLICT(k) DO UPDATE SET v = {};",
                nest("(SELECT ", "7")
            ),
            Self::Returning => format!(
                "INSERT INTO t(k, v) VALUES (12, 0) RETURNING {};",
                nest("(SELECT ", "7")
            ),
            Self::CreateTableAs => {
                format!("CREATE TABLE u AS SELECT {} AS x;", nest("(SELECT ", "7"))
            }
            Self::Explain => format!("EXPLAIN SELECT {};", nest("(SELECT ", "7")),
            Self::ExplainQueryPlan => {
                format!("EXPLAIN QUERY PLAN SELECT {};", nest("(SELECT ", "7"))
            }
            Self::Trigger => format!(
                "CREATE TRIGGER tr AFTER INSERT ON t BEGIN UPDATE t SET v = {} WHERE k = new.k; END;",
                nest("(SELECT ", "7")
            ),
            Self::ViewRead => format!("CREATE VIEW dv AS SELECT {} AS x;", nest("(SELECT ", "7")),
            Self::Update => format!("UPDATE t SET v = {} WHERE k = 3;", nest("(SELECT ", "7")),
            Self::Delete => format!("DELETE FROM t WHERE {};", nest("(SELECT ", "7")),
        }
    }

    /// What fsqlite must answer at `depth`, one rendered row per element.
    fn expected(self, depth: usize) -> Vec<String> {
        match self {
            Self::Plain
            | Self::Derived
            | Self::InsertValues
            | Self::InsertSelect
            | Self::Upsert
            | Self::Returning
            | Self::CreateTableAs
            | Self::Trigger
            | Self::ViewRead
            | Self::With
            | Self::Update => vec!["int:7".to_owned()],
            Self::InFilter => ["int:1", "int:2", "int:3"].map(str::to_owned).to_vec(),
            Self::Counting => vec![format!("int:{depth}")],
            Self::TableWhere => vec!["int:2".to_owned()],
            Self::Exists | Self::InSubquery | Self::Having | Self::AggregateFilter => {
                vec!["int:1".to_owned()]
            }
            Self::Explain | Self::ExplainQueryPlan => vec!["explained".to_owned()],
            Self::Delete => vec!["int:0".to_owned()],
        }
    }
}

fn render(value: &SqliteValue) -> String {
    match value {
        SqliteValue::Null => "NULL".to_owned(),
        SqliteValue::Integer(n) => format!("int:{n}"),
        SqliteValue::Float(f) => format!("real:{f}"),
        SqliteValue::Text(s) => format!("text:{s}"),
        SqliteValue::Blob(b) => format!("blob:{b:02X?}"),
    }
}

fn render_stock(value: &rusqlite::types::Value) -> String {
    match value {
        rusqlite::types::Value::Null => "NULL".to_owned(),
        rusqlite::types::Value::Integer(n) => format!("int:{n}"),
        rusqlite::types::Value::Real(f) => format!("real:{f}"),
        rusqlite::types::Value::Text(s) => format!("text:{s}"),
        rusqlite::types::Value::Blob(b) => format!("blob:{b:02X?}"),
    }
}

/// What one child reports: the rendered rows, or the error's text.
#[derive(Debug, PartialEq, Eq)]
enum Outcome {
    Rows(Vec<String>),
    Refused(String),
    /// Expected of a case that may use up its stack: these rows, or a refusal
    /// that says so. No child reports it.
    RowsOrTooDeep(Vec<String>),
}

impl Outcome {
    fn accepts(&self, actual: &Self) -> bool {
        match (self, actual) {
            (Self::RowsOrTooDeep(expected), Self::Rows(rows)) => rows == expected,
            (Self::RowsOrTooDeep(_), Self::Refused(message)) => {
                message.starts_with("VIEWs and/or subqueries nested too deep")
            }
            _ => self == actual,
        }
    }
}

/// Run the case on this process's main thread or on a spawned thread, and
/// print one result line. Never returns on a stack overflow: the process
/// aborts, which is what the parent is looking for.
fn child(spec: &str) {
    let mut fields = spec.split(' ');
    let (Some(placement), Some(shape), Some(depth), Some(api), None) = (
        fields.next(),
        fields.next(),
        fields.next(),
        fields.next(),
        fields.next(),
    ) else {
        panic!("bad child spec {spec:?}");
    };
    let placement = Placement::parse(placement);
    let shape = Shape::parse(shape);
    let depth: usize = depth.parse().expect("depth");
    let api = Api::parse(api);
    let started = Instant::now();
    let outcome = match placement {
        Placement::Main => run_case(shape, depth, api),
        Placement::Thread(bytes) => std::thread::Builder::new()
            .name("deep-scalar-subquery".to_owned())
            .stack_size(bytes)
            .spawn(move || run_case(shape, depth, api))
            .expect("spawn the case thread")
            .join()
            .expect("the case thread panicked"),
    };
    let line = match outcome {
        Outcome::Rows(rows) => format!("rows {}", rows.join(",")),
        Outcome::Refused(message) => format!("refused {message}"),
        Outcome::RowsOrTooDeep(_) => unreachable!("only an expectation"),
    };
    println!(
        "{RESULT_PREFIX}{line} ({} ms)",
        started.elapsed().as_millis()
    );
}

fn run_case(shape: Shape, depth: usize, api: Api) -> Outcome {
    let dispatch = tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default());
    tracing::dispatcher::with_default(&dispatch, || {
        let runtime = asupersync::runtime::RuntimeBuilder::current_thread()
            .build()
            .expect("current-thread runtime");
        let conn = runtime
            .block_on(Connection::open(":memory:"))
            .expect("open an in-memory connection");
        for statement in shape.setup() {
            runtime
                .block_on(conn.execute(statement))
                .unwrap_or_else(|error| panic!("setup `{statement}` failed: {error:?}"));
        }
        // Run `sql` through the case's API: its rows, or none for a
        // statement that returns none.
        let run = |sql: &str, rows: bool| -> Result<Vec<String>, FrankenError> {
            let rows = match (api, rows) {
                (Api::Query, true) => runtime.block_on(conn.query(sql))?,
                (Api::Query, false) => runtime.block_on(conn.execute(sql)).map(|_| Vec::new())?,
                (Api::Prepared, true) => {
                    let statement = runtime.block_on(conn.prepare(sql))?;
                    runtime.block_on(statement.query())?
                }
                (Api::Prepared, false) => {
                    let statement = runtime.block_on(conn.prepare(sql))?;
                    runtime.block_on(statement.execute()).map(|_| Vec::new())?
                }
            };
            Ok(rows
                .iter()
                .flat_map(|row| row.values().iter().map(render).collect::<Vec<_>>())
                .collect())
        };
        let sql = shape.statement(depth);
        let result = run(&sql, shape.returns_rows()).and_then(|rows| {
            let Some(check) = shape.check() else {
                return Ok(rows);
            };
            for statement in shape.after() {
                runtime
                    .block_on(conn.execute(statement))
                    .unwrap_or_else(|error| panic!("`{statement}` failed: {error:?}"));
            }
            run(check, true)
        });
        let outcome = match result {
            Ok(rows) => Outcome::Rows(shape.summarize(rows)),
            Err(error) => Outcome::Refused(refusal_text(&error)),
        };
        // The connection is still usable after a deep statement.
        let rows = runtime
            .block_on(conn.query("SELECT 41 + 1;"))
            .expect("a plain statement after the deep one");
        assert_eq!(rows.len(), 1, "one row from SELECT 41 + 1");
        assert_eq!(render(&rows[0].values()[0]), "int:42");
        outcome
    })
}

fn refusal_text(error: &FrankenError) -> String {
    match error {
        FrankenError::ExpressionTooDeep { max } => {
            format!("Expression tree is too large (maximum depth {max})")
        }
        other => format!("{other} [{other:?}]"),
    }
}

/// One case for a child process, and what it must report.
struct Case {
    placement: Placement,
    shape: Shape,
    depth: usize,
    api: Api,
    expected: Outcome,
}

impl Case {
    fn spec(&self) -> String {
        format!(
            "{} {} {} {}",
            self.placement.label(),
            self.shape.label(),
            self.depth,
            self.api.label()
        )
    }
}

/// Run `case` in a child process. `Err` describes a crash, a hang, a missing
/// result or a wrong one.
fn run_child(case: &Case) -> Result<(), String> {
    let spec = case.spec();
    let mut command = Command::new(std::env::current_exe().expect("this test's path"));
    command
        .env(CHILD_ENV, &spec)
        // Spawned threads in a child get exactly the size the case names.
        .env_remove("RUST_MIN_STACK")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let mut child = command
        .spawn()
        .unwrap_or_else(|error| panic!("start child `{spec}`: {error}"));
    let mut out = child.stdout.take().expect("piped stdout");
    let mut err = child.stderr.take().expect("piped stderr");
    let out_reader = std::thread::spawn(move || {
        let mut text = String::new();
        let _ = out.read_to_string(&mut text);
        text
    });
    let err_reader = std::thread::spawn(move || {
        let mut text = String::new();
        let _ = err.read_to_string(&mut text);
        text
    });
    let deadline = Instant::now() + CHILD_TIMEOUT;
    let status = loop {
        match child.try_wait() {
            Ok(Some(status)) => break status,
            Ok(None) if Instant::now() < deadline => std::thread::sleep(Duration::from_millis(20)),
            Ok(None) => {
                let kill = child.kill();
                let wait = child.wait();
                return Err(format!(
                    "`{spec}` did not finish within {CHILD_TIMEOUT:?}: {kill:?} {wait:?}"
                ));
            }
            Err(error) => panic!("wait for case `{spec}`: {error}"),
        }
    };
    let stdout = out_reader.join().expect("stdout reader");
    let stderr = err_reader.join().expect("stderr reader");
    let line = stdout
        .lines()
        .find_map(|line| line.strip_prefix(RESULT_PREFIX))
        .map(str::to_owned);
    let (true, Some(line)) = (status.success(), line) else {
        return Err(format!(
            "`{spec}` crashed or failed: {status}\n--- stdout ---\n{stdout}\n--- stderr ---\n{stderr}"
        ));
    };
    println!("{spec}: {line}");
    let result = line
        .rsplit_once(" (")
        .map_or(line.as_str(), |(head, _)| head);
    let actual = if let Some(rows) = result.strip_prefix("rows ") {
        Outcome::Rows(if rows.is_empty() {
            Vec::new()
        } else {
            rows.split(',').map(str::to_owned).collect()
        })
    } else if let Some(message) = result.strip_prefix("refused ") {
        Outcome::Refused(message.to_owned())
    } else {
        return Err(format!("`{spec}` printed an unreadable result: {line:?}"));
    };
    if case.expected.accepts(&actual) {
        Ok(())
    } else {
        Err(format!(
            "`{spec}`: got {actual:?}, expected {:?}",
            case.expected
        ))
    }
}

/// Give every child's main thread an 8 MiB soft `RLIMIT_STACK` (or the hard
/// limit, if that is lower), which the kernel applies to a main stack at
/// exec. Linux only; elsewhere the platform's default main stack stands.
/// Spawned threads are sized explicitly and do not depend on it.
fn limit_children_main_stack() {
    #[cfg(target_os = "linux")]
    {
        use nix::sys::resource::{RLIM_INFINITY, Resource, getrlimit, setrlimit};
        let (_, hard) = getrlimit(Resource::RLIMIT_STACK).expect("read RLIMIT_STACK");
        let wanted = MAIN_THREAD_STACK_BYTES as u64;
        let limit = if hard == RLIM_INFINITY {
            wanted
        } else {
            wanted.min(hard)
        };
        setrlimit(Resource::RLIMIT_STACK, limit, hard).expect("set RLIMIT_STACK");
    }
}

/// Children run at most this many at a time.
const PARALLEL_CHILDREN: usize = 4;

/// Run every case, [`PARALLEL_CHILDREN`] at a time, and return the failures.
fn run_cases(cases: &[Case]) -> Vec<String> {
    let next = std::sync::atomic::AtomicUsize::new(0);
    let failures = std::sync::Mutex::new(Vec::new());
    std::thread::scope(|scope| {
        for _ in 0..PARALLEL_CHILDREN {
            scope.spawn(|| {
                while let Some(case) =
                    cases.get(next.fetch_add(1, std::sync::atomic::Ordering::Relaxed))
                {
                    if let Err(failure) = run_child(case) {
                        failures.lock().expect("failure list").push(failure);
                    }
                }
            });
        }
    });
    failures.into_inner().expect("failure list")
}

/// Whether fsqlite's parser admits `shape` at `depth`. Past
/// `SQLITE_MAX_EXPR_DEPTH` it refuses with the typed expression-depth error;
/// the counting shape costs two levels of height per subquery, so it reaches
/// the limit at about half the plain shape's depth. Parsed on a big thread so
/// the answer never depends on this process's own stack.
fn parser_admits(shape: Shape, depth: usize) -> bool {
    let sql = shape.statement(depth);
    std::thread::Builder::new()
        .name("deep-scalar-subquery-parse".to_owned())
        .stack_size(256 * MIB)
        .spawn(move || {
            let (statements, errors) = fsqlite_parser::Parser::from_sql(&sql).parse_all();
            match errors.first() {
                None => {
                    assert_eq!(statements.len(), 1, "one statement");
                    true
                }
                Some(error) if error.is_expression_too_deep() => false,
                Some(error) => panic!("{shape:?} at depth {depth} does not parse: {error:?}"),
            }
        })
        .expect("spawn the parse thread")
        .join()
        .expect("the parse thread panicked")
}

/// What fsqlite must do with `shape` at `depth`: answer with every level
/// applied when the parser admits it, otherwise refuse with the typed error.
fn expected_outcome(shape: Shape, depth: usize) -> Outcome {
    if parser_admits(shape, depth) {
        Outcome::Rows(shape.expected(depth))
    } else {
        Outcome::Refused("Expression tree is too large (maximum depth 1000)".to_owned())
    }
}

/// What stock SQLite answers for `shape` at `depth`, or its error text.
fn stock(shape: Shape, depth: usize) -> Outcome {
    let conn = rusqlite::Connection::open_in_memory().expect("open stock SQLite");
    for statement in shape.setup() {
        conn.execute_batch(statement).expect("stock setup");
    }
    let run = |sql: &str| -> rusqlite::Result<Vec<String>> {
        let mut statement = conn.prepare(sql)?;
        let values = statement
            .query_map([], |row| row.get::<_, rusqlite::types::Value>(0))?
            .collect::<Result<Vec<_>, _>>()?;
        Ok(values.iter().map(render_stock).collect())
    };
    let result = run(&shape.statement(depth)).and_then(|rows| {
        let Some(check) = shape.check() else {
            return Ok(rows);
        };
        for statement in shape.after() {
            conn.execute_batch(statement).expect("stock follow-up");
        }
        run(check)
    });
    match result {
        Ok(rows) => Outcome::Rows(shape.summarize(rows)),
        Err(error) => Outcome::Refused(stock_message(&error)),
    }
}

fn stock_message(error: &rusqlite::Error) -> String {
    match error {
        rusqlite::Error::SqliteFailure(_, Some(message)) => message.clone(),
        other => other.to_string(),
    }
}

fn main() {
    if let Ok(spec) = std::env::var(CHILD_ENV) {
        child(&spec);
        return;
    }
    limit_children_main_stack();
    let small = Placement::Thread(SMALL_THREAD_STACK_BYTES);
    let placements = [Placement::Main, small];
    let mut cases = Vec::new();

    // The parser's boundary for the reported shape, which the ladder
    // straddles.
    assert!(parser_admits(Shape::Plain, DEEPEST_ADMITTED));
    assert!(!parser_admits(Shape::Plain, DEEPEST_ADMITTED + 1));

    // 1. The ladder, on the main thread and on a 2 MiB thread: answered with
    //    every level applied, or refused with the typed error past the
    //    parser's limit. 400 levels used to abort any 8 MiB stack.
    for placement in placements {
        for depth in [100, 400, DEEPEST_ADMITTED, DEEPEST_ADMITTED + 1, 2000] {
            cases.push(Case {
                placement,
                shape: Shape::Plain,
                depth,
                api: Api::Query,
                expected: expected_outcome(Shape::Plain, depth),
            });
        }
    }
    // The same through a prepared statement.
    for depth in [400, DEEPEST_ADMITTED, 2000] {
        cases.push(Case {
            placement: small,
            shape: Shape::Plain,
            depth,
            api: Api::Prepared,
            expected: expected_outcome(Shape::Plain, depth),
        });
    }

    // 2. The other SELECT shapes at the depth that used to crash.
    for placement in placements {
        for shape in Shape::SELECTS
            .into_iter()
            .filter(|&shape| shape != Shape::Plain)
        {
            cases.push(Case {
                placement,
                shape,
                depth: 400,
                api: Api::Query,
                expected: expected_outcome(shape, 400),
            });
        }
    }

    // 3. The other statement kinds, each carrying the plain chain: answered
    //    at the deepest admitted nesting and refused past it, on the main
    //    thread and on a 2 MiB thread. 700 levels used to abort a 2 MiB
    //    thread in every one of them except UPDATE and DELETE, which are
    //    measured the same way.
    for shape in Shape::STATEMENTS {
        // EXPLAIN QUERY PLAN takes minutes from 400 levels on (its cost is
        // cubic in the nesting); it shares its statement variant with
        // EXPLAIN, which carries the deep case.
        let answered = if shape == Shape::ExplainQueryPlan {
            100
        } else {
            DEEPEST_ADMITTED
        };
        let shape_placements = if matches!(shape, Shape::Update | Shape::Delete) {
            &placements[1..]
        } else {
            &placements[..]
        };
        for &placement in shape_placements {
            for depth in [answered, DEEPEST_ADMITTED + 1] {
                cases.push(Case {
                    placement,
                    shape,
                    depth,
                    api: Api::Query,
                    expected: expected_outcome(shape, depth),
                });
            }
        }
    }
    // Some of them through prepared statements (`prepare` of EXPLAIN is not
    // supported).
    for shape in [Shape::InsertValues, Shape::CreateTableAs, Shape::ViewRead] {
        cases.push(Case {
            placement: small,
            shape,
            depth: DEEPEST_ADMITTED,
            api: Api::Prepared,
            expected: expected_outcome(shape, DEEPEST_ADMITTED),
        });
    }

    // 4. Shallow nesting answers exactly what stock answers, at depths stock
    //    itself admits (it refuses the plain chain from 44 levels on).
    for shape in Shape::SELECTS.into_iter().chain(Shape::STATEMENTS) {
        for depth in [1, 2, 10, 20] {
            let expected = stock(shape, depth);
            assert_eq!(
                expected,
                Outcome::Rows(shape.expected(depth)),
                "stock's answer for {shape:?} at depth {depth}"
            );
            cases.push(Case {
                placement: small,
                shape,
                depth,
                api: Api::Query,
                expected,
            });
        }
    }

    // 5. The shapes that run each level as a statement of its own: answered
    //    where every stack has room, and past that answered or refused.
    for shape in Shape::NESTED_STATEMENTS {
        for depth in [1, 3, 20] {
            assert_eq!(
                stock(shape, depth),
                Outcome::Rows(shape.expected(depth)),
                "stock's answer for {shape:?} at depth {depth}"
            );
        }
        for (placement, depths) in [(Placement::Main, [3, 16]), (small, [1, 3])] {
            for depth in depths {
                cases.push(Case {
                    placement,
                    shape,
                    depth,
                    api: Api::Query,
                    expected: Outcome::Rows(shape.expected(depth)),
                });
            }
            for (depth, api) in [
                (8, Api::Query),
                (12, Api::Query),
                (24, Api::Query),
                (43, Api::Query),
                (43, Api::Prepared),
                (150, Api::Query),
            ] {
                cases.push(Case {
                    placement,
                    shape,
                    depth,
                    api,
                    expected: Outcome::RowsOrTooDeep(shape.expected(depth)),
                });
            }
        }
    }

    let failures = run_cases(&cases);
    let mut report = String::new();
    for failure in &failures {
        let _ = writeln!(report, "  {failure}");
    }
    assert!(
        failures.is_empty(),
        "{} of {} deep subquery cases failed:\n{report}",
        failures.len(),
        cases.len()
    );
    println!("deep_scalar_subquery_nesting: {} cases ok", cases.len());
}
