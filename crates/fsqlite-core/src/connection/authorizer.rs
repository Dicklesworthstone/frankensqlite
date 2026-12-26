//! Asking a connection's authorizer what a statement may do (bd-aoopz), as
//! `sqlite3_set_authorizer` does.
//!
//! While an authorizer is set, each statement of the connection's user is
//! walked when it is prepared, as it was written and before anything rewrites
//! it. The walk looks every name up the way SQLite does and asks about each
//! action, table, column and function SQLite asks about, under the same
//! names. What the engine runs for itself is never asked about, and neither is
//! reading the schema.
//!
//! An answer of DENY refuses the statement with SQLite's code and text. One of
//! IGNORE changes what is compiled: a column or a function's result reads as
//! NULL, a nested SELECT has no rows, an assigned column keeps its value, and
//! a statement ignored as a whole does nothing. The walk makes these changes
//! in the statement itself, so that no compiled program and no fallback can
//! see a hidden value.
//!
//! The walk fails closed. Where it cannot carry out an IGNORE (in a trigger's
//! body, in a view of an attached database, or for a key a foreign key
//! compares) the statement is refused. So is a statement with a name the walk
//! did not find, unless the engine does not find it either and says so.
#[allow(clippy::wildcard_imports)]
use super::*;

use fsqlite_ast::{Assignment, AssignmentTarget, Cte, TriggerEvent, TriggerTiming, WithClause};
use fsqlite_func::{AuthAction, AuthResult, Authorizer};
use std::panic::{AssertUnwindSafe, catch_unwind};

mod definitions;

const SQLITE_ERROR: i32 = 1;
const SQLITE_AUTH: i32 = 23;

/// What becomes of a statement its connection's authorizer was asked about.
pub(super) enum Authorized {
    AsWritten,
    /// The given statement runs in its place, provided that the one written
    /// can be prepared.
    Instead(Box<Statement>),
    /// A name in it was not found, so that not everything was asked. If the
    /// engine can prepare the statement, it is refused, with this error.
    Unclear(FrankenError),
    /// It does nothing.
    Nothing,
}

/// Why a walk ends early.
enum Stop {
    Refused(FrankenError),
    /// The authorizer ignores the statement as a whole.
    Nothing,
}

type Walked<T = ()> = std::result::Result<T, Stop>;

fn refusal(code: i32, message: impl Into<String>) -> Stop {
    Stop::Refused(FrankenError::FunctionResultCode {
        code,
        message: message.into(),
    })
}

fn not_authorized() -> Stop {
    refusal(SQLITE_AUTH, "not authorized")
}

fn malfunction() -> Stop {
    refusal(SQLITE_ERROR, "authorizer malfunction")
}

impl Connection {
    /// Ask `authorizer` about every statement prepared from now on, or, for
    /// `None`, no one any more. Statements that are prepared already are
    /// prepared, and asked about, again when they next run, unless the
    /// authorizer is only taken away.
    ///
    /// It is asked about what SQLite asks about, under the same names, though
    /// not always in the same order, but not about `iif()` and `if()`, which
    /// are a CASE once parsed. What the engine runs for itself is not
    /// asked about, nor is the text that code called by a running statement
    /// passes to [`Self::execute`] or [`Self::query`]; such code can use
    /// [`Self::prepare`].
    ///
    /// `Deny` refuses the statement. `Ignore` leaves out what was asked about:
    /// a column or a function's result reads as NULL, a nested SELECT has no
    /// rows, an assigned column keeps its value, and a statement does nothing.
    /// It is a refusal too where the engine cannot leave the thing out: in a
    /// trigger, in a view of an attached database or one that is written to,
    /// in an index, and for a column that a foreign key compares.
    pub fn set_authorizer(&self, authorizer: Option<Arc<dyn Authorizer>>) {
        let set = authorizer.is_some();
        let previous = self.authorizer.replace(authorizer);
        // The caller's code may run in its destructor.
        drop(previous);
        if set {
            self.note_function_registry_changed();
            self.txn_replay_poison();
        }
    }

    pub(super) fn has_authorizer(&self) -> bool {
        self.authorizer.borrow().is_some()
    }

    /// Ask the authorizer about `statement`, whose text is on top of the
    /// source stack.
    pub(super) fn authorize(&self, statement: &Statement) -> Result<Authorized> {
        let Some(authorizer) = self.authorizer.borrow().clone() else {
            return Ok(Authorized::AsWritten);
        };
        let mut shared = Shared {
            authorizer,
            names_database: self.attached_schemas.borrow().count() > 0,
            changed: false,
            unclear: false,
            missing: None,
            triggers: HashSet::new(),
            foreign_keys: HashSet::new(),
            views: HashMap::new(),
            open_views: Vec::new(),
            next_source: 0,
            tokens: None,
        };
        // Before a hidden `f(?)` can shift the placeholders after it. If they
        // cannot be numbered, the engine refuses the statement itself.
        let Ok(mut statement) = numbered(statement) else {
            return Ok(Authorized::Unclear(shared.not_everything_asked()));
        };
        let outcome = self.with_fallback_function_registry(|| {
            Walk::new(self, &mut shared, Context::default(), false).statement(&mut statement)
        });
        match outcome {
            Err(Stop::Nothing) => Ok(Authorized::Nothing),
            // SQLite reports the first thing wrong. A name that is not there
            // comes before an answer the walk got after it.
            Ok(()) | Err(Stop::Refused(_)) if shared.unclear => {
                Ok(Authorized::Unclear(shared.not_everything_asked()))
            }
            Err(Stop::Refused(error)) => Err(error),
            Ok(()) if shared.changed => Ok(Authorized::Instead(Box::new(statement))),
            Ok(()) => Ok(Authorized::AsWritten),
        }
    }

    /// Prepare `written`, parsed from `sql`, as far as the authorizer lets it.
    /// `original_sql` is the user's text, and `name_source` its statement
    /// where that is another one.
    pub(super) async fn prepare_if_authorized(
        &self,
        sql: &str,
        original_sql: &str,
        name_source: Option<Arc<Statement>>,
        written: Arc<Statement>,
    ) -> Result<PreparedStatement<'_>> {
        let prepare = |names: Option<Arc<Statement>>, statement: Arc<Statement>, again: bool| {
            Box::pin(self.prepare_parsed(sql, original_sql, names, Ok(statement), again))
        };
        let instead = match self.authorize(&written)? {
            Authorized::AsWritten => return prepare(name_source, written, true).await,
            Authorized::Nothing => {
                // As in SQLite, nothing in it is looked up any more. A PRAGMA
                // no one knows does nothing and has no columns either.
                let nothing = Statement::Pragma(fsqlite_ast::PragmaStatement {
                    name: QualifiedName::bare(NOTHING),
                    value: None,
                });
                return prepare(None, Arc::new(nothing), false).await;
            }
            Authorized::Unclear(error) => Err(error),
            Authorized::Instead(instead) => Ok(*instead),
        };
        // The engine's own errors come first, about what is written.
        drop(prepare(name_source.clone(), Arc::clone(&written), true).await?);
        let instead = instead?;
        if is_prepared_schema_statement(&instead) {
            // CREATE TABLE AS SELECT. It runs from a text, so from this one.
            let text = instead.to_string();
            let mut prepared =
                Box::pin(self.prepare_schema_statement(&text, &text, &instead)).await?;
            prepared.original_sql = Arc::from(original_sql);
            return Ok(prepared);
        }
        let names = name_source.unwrap_or(written);
        prepare(Some(names), Arc::new(instead), false).await
    }

    /// Run the statements of `sql` for the connection's user, asking the
    /// authorizer about each as it is prepared. The rows are those of the
    /// last statement, the count what [`Connection::execute`] answers for it.
    pub(super) async fn run_authorized(
        &self,
        sql: &str,
        params: &[SqliteValue],
    ) -> Result<(Vec<Row>, usize)> {
        clear_error_byte_offset();
        self.error_byte_offset.set(None);
        self.background_status()?;
        self.settle_pending_transaction_cleanup().await?;
        // As without an authorizer, nothing runs unless all of it parses.
        let count = self.cached_parse_multi(sql)?.len();
        let pieces = match count {
            0 => Vec::new(),
            1 => vec![sql],
            _ => batch_statement_sources(sql)
                .filter(|pieces| pieces.len() == count)
                .ok_or_else(|| {
                    FrankenError::internal("the statements to authorize could not be told apart")
                })?,
        };
        let mut last = (Vec::new(), 0);
        for piece in pieces {
            let outcome = Box::pin(self.run_authorized_statement(piece, params)).await;
            last = self
                .keep_error_byte_offset(piece, outcome)
                .inspect_err(|_| {
                    let start = piece.as_ptr().addr() - sql.as_ptr().addr();
                    self.error_byte_offset.set(
                        self.error_byte_offset
                            .get()
                            .and_then(|place| place.checked_add(u32::try_from(start).ok()?)),
                    );
                })?;
        }
        Ok(last)
    }

    /// [`Self::run_authorized`] for a single statement.
    async fn run_authorized_statement(
        &self,
        sql: &str,
        params: &[SqliteValue],
    ) -> Result<(Vec<Row>, usize)> {
        let prepared = Box::pin(self.prepare_asking(sql, true)).await?;
        if prepared.dml_dispatch.is_some() && prepared.returning_dml_statement().is_none() {
            let changed = if params.is_empty() {
                prepared.execute().await?
            } else {
                prepared.execute_with_params(params).await?
            };
            return Ok((Vec::new(), changed));
        }
        let rows = if params.is_empty() {
            prepared.query().await?
        } else {
            prepared.query_with_params(params).await?
        };
        let selects = prepared.prepared_schema_statement().is_none()
            && matches!(
                self.cached_parse_single(sql)?.as_ref(),
                Statement::Select(_)
            );
        let count = if prepared.dml_dispatch.is_none() && (selects || !rows.is_empty()) {
            rows.len()
        } else {
            self.last_changes.get()
        };
        Ok((rows, count))
    }

    /// Ask about a transaction statement that the caller runs through a method
    /// of its own. `false`: it is to do nothing.
    pub(super) fn may_run(&self, statement: &Statement) -> Result<bool> {
        Ok(!matches!(self.authorize(statement)?, Authorized::Nothing))
    }

    /// While the guard lives, what is run on the connection is the engine's
    /// own and not asked about. `None` without an authorizer, or if that is
    /// so already.
    pub(super) fn unasked(&self) -> Option<txn_replay::OutermostCallGuard<'_>> {
        if self.has_authorizer() {
            self.txn_replay_enter_neutral()
        } else {
            None
        }
    }
}

/// The name of no PRAGMA.
const NOTHING: &str = "fsqlite_ignored_statement";

impl PreparedStatement<'_> {
    /// Whether the authorizer had the statement ignored: it does nothing.
    pub(super) fn is_ignored(&self) -> bool {
        matches!(
            self.deferred_query_statement.as_deref(),
            Some(Statement::Pragma(pragma)) if pragma.name.name == NOTHING
        )
    }
}

/// `statement` with its placeholders numbered as SQLite numbers them.
fn numbered(statement: &Statement) -> Result<Statement> {
    let mut statement = number_statement_placeholders(statement)?;
    if let Statement::CreateTable(create) = &mut statement
        && let fsqlite_ast::CreateTableBody::AsSelect(select) = &mut create.body
    {
        **select = canonicalize_select_placeholders(select)?;
    }
    Ok(statement)
}

/// What the walks of one statement share.
struct Shared {
    authorizer: Arc<dyn Authorizer>,
    /// Whether a refused column is named with its database even in `main`,
    /// as SQLite does once a database is attached.
    names_database: bool,
    changed: bool,
    unclear: bool,
    /// What SQLite says as it prepares a statement about a table, index or
    /// trigger that is not there, where the engine may say so only as it runs.
    missing: Option<FrankenError>,
    /// Triggers and foreign-key actions already walked: SQLite codes each
    /// once per statement.
    triggers: HashSet<usize>,
    foreign_keys: HashSet<(usize, bool, String, usize, bool)>,
    views: HashMap<ViewKey, WalkedView>,
    open_views: Vec<(usize, bool, String)>,
    next_source: usize,
    /// The tokens [`Connection::validated_expression_source_name`] keeps.
    tokens: Option<(Arc<str>, Vec<fsqlite_parser::Token>)>,
}

impl Shared {
    fn miss(&mut self, error: FrankenError) {
        self.unclear = true;
        self.missing.get_or_insert(error);
    }

    /// Nothing runs that was not asked about.
    fn not_everything_asked(&mut self) -> FrankenError {
        self.missing
            .take()
            .unwrap_or_else(|| FrankenError::FunctionResultCode {
                code: SQLITE_AUTH,
                message: "not authorized: the authorizer could not be asked about every name"
                    .to_owned(),
            })
    }
}

/// `no such table: main.t`, for a table, index, view or trigger.
fn no_such(kind: &str, name: &QualifiedName) -> FrankenError {
    let schema = name.schema.as_deref().map(|schema| format!("{schema}."));
    let schema = schema.unwrap_or_default();
    FrankenError::FunctionError(format!("no such {kind}: {schema}{}", name.name))
}

/// A view by its connection, whether it is a TEMP one, its name, and the name
/// the statement calls it, which the authorizer is told.
type ViewKey = ((usize, bool, String), String);

#[derive(Clone)]
struct WalkedView {
    columns: Vec<String>,
    /// The body to read instead, if the authorizer hides a part of it.
    instead: Option<SelectStatement>,
}

/// The view, CTE or trigger the authorizer is told a request comes from.
/// SQLite keeps the name of the enclosing one for the reads in a subquery of
/// FROM, but not for the SELECT itself.
#[derive(Clone, Default)]
struct Context {
    reads: Option<String>,
    selects: Option<String>,
}

impl Context {
    fn of(name: &str) -> Self {
        Self {
            reads: Some(name.to_owned()),
            selects: Some(name.to_owned()),
        }
    }
}

/// The database that holds a relation, seen from a walk's connection.
#[derive(Clone, PartialEq, Eq)]
enum Place {
    Main,
    Temp,
    Attached(String),
}

impl Place {
    /// The scope to look in on the connection that owns the database.
    const fn scope(&self) -> PragmaSchemaScope {
        match self {
            Self::Temp => PragmaSchemaScope::Temp,
            Self::Main | Self::Attached(_) => PragmaSchemaScope::Main,
        }
    }
}

#[derive(Clone)]
struct Column {
    name: String,
    hidden: bool,
}

impl Column {
    fn visible(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            hidden: false,
        }
    }
}

/// A table or view, as the authorizer is told of it.
struct Relation {
    name: String,
    database: String,
    place: Place,
    columns: Vec<Column>,
    /// What a read of the rowid is called: the INTEGER PRIMARY KEY's name, or
    /// `ROWID`. `None` without a rowid.
    rowid: Option<String>,
    view: Option<Box<ViewDef>>,
    is_virtual: bool,
}

impl Relation {
    fn column_name(&self, column: &str) -> Option<&str> {
        self.columns
            .iter()
            .find(|known| known.name.eq_ignore_ascii_case(column))
            .map(|known| known.name.as_str())
    }

    /// What the authorizer is told a column that is read is called.
    fn reported_column(&self, column: &str) -> Option<&str> {
        self.column_name(column)
            .or_else(|| self.rowid.as_deref().filter(|_| is_rowid_alias(column)))
    }

    /// And one that is written: there the rowid has its own name even where
    /// an INTEGER PRIMARY KEY holds it.
    fn written_column(&self, column: &str) -> Option<&str> {
        self.column_name(column)
            .or_else(|| (self.rowid.is_some() && is_rowid_alias(column)).then_some("ROWID"))
    }
}

/// `column` of a joined table that USING or NATURAL makes one with that of an
/// earlier table.
struct Merge {
    column: String,
    partner: usize,
    kind: JoinKind,
}

/// An item of a FROM clause, or a row a statement changes.
struct Source {
    id: usize,
    /// What a qualifier calls it.
    name: Option<String>,
    /// The database a three-part name spells.
    owner: Option<String>,
    /// The table and database its columns are reported under. `None` for a
    /// subquery or a CTE, whose columns are not asked about.
    reported: Option<(String, String)>,
    /// The table and database as the statement writes them.
    written: Option<(String, Option<String>)>,
    columns: Vec<Column>,
    rowid: Option<String>,
    /// Whether a column other than the rowid is read.
    used: bool,
    merges: Vec<Merge>,
    /// NEW, OLD and `excluded` answer only to `new.a`.
    qualified_only: bool,
}

/// A column of a source, by position, or its rowid.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Pick {
    Column(usize),
    Rowid,
}

/// Columns one reference reads, each of the source at that position: more
/// than one where a FULL JOIN takes either.
type Picks = SmallVec<[(usize, Pick); 2]>;

impl Source {
    fn position(&self, column: &str) -> Option<usize> {
        self.columns
            .iter()
            .position(|known| known.name.eq_ignore_ascii_case(column))
    }

    fn merge(&self, column: &str) -> Option<&Merge> {
        self.merges
            .iter()
            .find(|merge| merge.column.eq_ignore_ascii_case(column))
    }

    fn answers_to(&self, name: &str, database: Option<&str>) -> bool {
        self.name
            .as_deref()
            .is_some_and(|known| known.eq_ignore_ascii_case(name))
            && database.is_none_or(|database| {
                self.owner
                    .as_deref()
                    .is_some_and(|owner| owner.eq_ignore_ascii_case(database))
            })
    }
}

/// One query's names.
#[derive(Default)]
struct Scope {
    sources: Vec<Source>,
    /// The names of result columns, once they can be used.
    aliases: Vec<String>,
}

/// A column that a `*` stands for.
struct Starred {
    column: String,
    qualifier: Option<String>,
    picks: Picks,
}

impl Scope {
    fn of(sources: Vec<Source>) -> Self {
        Self {
            sources,
            aliases: Vec::new(),
        }
    }

    fn picks(&self, column: &ColumnRef) -> Picks {
        let name = column.column.as_ref();
        let mut picks = Picks::new();
        if let Some(table) = column.table.as_deref() {
            let answering = || {
                self.sources
                    .iter()
                    .enumerate()
                    .filter(|(_, source)| source.answers_to(table, column.schema.as_deref()))
            };
            picks.extend(
                answering().filter_map(|(index, source)| {
                    Some((index, Pick::Column(source.position(name)?)))
                }),
            );
            if picks.is_empty() && is_rowid_alias(name) {
                picks.extend(
                    answering()
                        .filter(|(_, source)| source.rowid.is_some())
                        .map(|(index, _)| (index, Pick::Rowid)),
                );
            }
            return picks;
        }
        let answering = || {
            self.sources
                .iter()
                .enumerate()
                .filter(|(_, source)| !source.qualified_only)
        };
        for (index, source) in answering() {
            let Some(position) = source.position(name) else {
                continue;
            };
            match source.merge(name).map(|merge| merge.kind) {
                Some(JoinKind::Right) => picks.clear(),
                Some(JoinKind::Full) | None => {}
                Some(_) if picks.is_empty() => {}
                Some(_) => continue,
            }
            picks.push((index, Pick::Column(position)));
        }
        if picks.is_empty() && is_rowid_alias(name) {
            picks.extend(
                answering()
                    .filter(|(_, source)| source.rowid.is_some())
                    .map(|(index, _)| (index, Pick::Rowid)),
            );
        }
        picks
    }

    fn has_alias(&self, name: &str) -> bool {
        self.aliases
            .iter()
            .any(|alias| alias.eq_ignore_ascii_case(name))
    }

    /// The columns `*`, or `of.*`, stands for.
    fn starred(&self, of: Option<&QualifiedName>) -> Vec<Starred> {
        let mut starred = Vec::new();
        for (index, source) in self.sources.iter().enumerate() {
            if source.qualified_only
                || of.is_some_and(|of| !source.answers_to(&of.name, of.schema.as_deref()))
            {
                continue;
            }
            for (position, column) in source.columns.iter().enumerate() {
                if column.hidden {
                    continue;
                }
                let mut picks: Picks = smallvec::smallvec![(index, Pick::Column(position))];
                let mut merged = false;
                if of.is_none() {
                    if source.merge(&column.name).is_some() {
                        continue;
                    }
                    for (later, other) in self.sources.iter().enumerate().skip(index + 1) {
                        let Some(merge) = other.merge(&column.name) else {
                            continue;
                        };
                        let (true, Some(position)) =
                            (merge.partner == source.id, other.position(&column.name))
                        else {
                            continue;
                        };
                        merged = true;
                        match merge.kind {
                            JoinKind::Right => {
                                picks.clear();
                                picks.push((later, Pick::Column(position)));
                            }
                            JoinKind::Full => picks.push((later, Pick::Column(position))),
                            JoinKind::Cross | JoinKind::Inner | JoinKind::Left => {}
                        }
                    }
                }
                starred.push(Starred {
                    column: column.name.clone(),
                    qualifier: source.name.clone().filter(|_| !merged),
                    picks,
                });
            }
        }
        starred
    }
}

/// How far the walk is with a CTE, which is walked where it is first read.
enum Progress {
    Unread,
    /// Being walked. Its columns are known if they are declared, or once the
    /// first arm of a recursive one has been walked.
    Reading(Option<Vec<String>>),
    Read(Vec<String>),
}

/// The CTEs of one WITH clause that is in scope.
struct With {
    recursive: bool,
    /// `None` while its body is walked.
    ctes: Vec<Option<Cte>>,
    names: Vec<String>,
    progress: Vec<Progress>,
}

/// What a SELECT is to the statement.
#[derive(Clone, Copy)]
enum Role {
    /// The statement itself, or the rows it inserts.
    Statement,
    Nested,
    /// The body of the CTE at these positions.
    Cte(usize, usize),
}

struct Walk<'a> {
    /// The connection whose `main` and `temp` names are looked up in.
    conn: &'a Connection,
    shared: &'a mut Shared,
    context: Context,
    /// Nothing walked here can be replaced, so an IGNORE that would need it
    /// refuses the statement.
    fixed: bool,
    /// Enclosing queries, outermost first.
    scopes: Vec<Scope>,
    ctes: Vec<With>,
    /// Where the text has a double-quoted name, which is a string if there is
    /// no such column. Only for a trigger; elsewhere these are resolved.
    quoted: DqsQuotedSpanList,
}

/// The operands of `expr`, without those of a nested SELECT.
fn push_operands<'e>(expr: &'e mut Expr, pending: &mut Vec<&'e mut Expr>) {
    match expr {
        Expr::Literal(..)
        | Expr::BoundOuterValue { .. }
        | Expr::Column(..)
        | Expr::Placeholder(..)
        | Expr::Exists { .. }
        | Expr::Subquery(..) => {}
        Expr::BinaryOp { left, right, .. } => pending.extend([&mut **right, &mut **left]),
        Expr::UnaryOp { expr, .. }
        | Expr::IsNull { expr, .. }
        | Expr::Cast { expr, .. }
        | Expr::Collate { expr, .. } => pending.push(expr),
        Expr::Between {
            expr, low, high, ..
        } => pending.extend([&mut **high, &mut **low, &mut **expr]),
        Expr::In { expr, set, .. } => {
            if let InSet::List(items) = set {
                pending.extend(items.iter_mut().rev());
            }
            pending.push(expr);
        }
        Expr::Like {
            expr,
            pattern,
            escape,
            ..
        } => {
            pending.extend(escape.as_deref_mut());
            pending.extend([&mut **pattern, &mut **expr]);
        }
        Expr::Case {
            operand,
            whens,
            else_expr,
            ..
        } => {
            pending.extend(else_expr.as_deref_mut());
            for (when, then) in whens.iter_mut().rev() {
                pending.extend([then, when]);
            }
            pending.extend(operand.as_deref_mut());
        }
        Expr::FunctionCall {
            args,
            order_by,
            filter,
            over,
            ..
        } => {
            if let Some(window) = over {
                push_window(window, pending);
            }
            pending.extend(filter.as_deref_mut());
            pending.extend(order_by.iter_mut().rev().map(|term| &mut term.expr));
            if let FunctionArgs::List(args) = args {
                pending.extend(args.iter_mut().rev());
            }
        }
        Expr::Raise { message, .. } => pending.extend(message.as_deref_mut()),
        Expr::JsonAccess { expr, path, .. } => pending.extend([&mut **path, &mut **expr]),
        Expr::RowValue(items, _) => pending.extend(items.iter_mut().rev()),
    }
}

fn push_window<'e>(window: &'e mut WindowSpec, pending: &mut Vec<&'e mut Expr>) {
    if let Some(frame) = &mut window.frame {
        for bound in std::iter::once(&mut frame.start).chain(frame.end.as_mut()) {
            if let FrameBound::Preceding(expr) | FrameBound::Following(expr) = bound {
                pending.push(expr);
            }
        }
    }
    pending.extend(window.order_by.iter_mut().rev().map(|term| &mut term.expr));
    pending.extend(window.partition_by.iter_mut().rev());
}

/// `SELECT columns FROM source`
fn plain_select(columns: Vec<ResultColumn>, source: TableOrSubquery) -> SelectStatement {
    SelectStatement {
        with: None,
        body: SelectBody {
            select: SelectCore::Select {
                distinct: Distinctness::All,
                columns,
                from: Some(FromClause {
                    source,
                    joins: Vec::new(),
                }),
                where_clause: None,
                group_by: Vec::new(),
                having: None,
                windows: Vec::new(),
            },
            compounds: Vec::new(),
        },
        order_by: Vec::new(),
        limit: None,
    }
}

fn named_table(name: QualifiedName) -> TableOrSubquery {
    TableOrSubquery::Table {
        name,
        alias: None,
        index_hint: None,
        time_travel: None,
    }
}

const fn no_rows() -> LimitClause {
    LimitClause {
        limit: Expr::Literal(Literal::Integer(0), Span::ZERO),
        offset: None,
    }
}

/// The column a term names, below any COLLATE.
fn bare_column(mut expr: &Expr) -> Option<&str> {
    while let Expr::Collate { expr: inner, .. } = expr {
        expr = inner;
    }
    match expr {
        Expr::Column(column, _) if column.table.is_none() => Some(&column.column),
        _ => None,
    }
}

const fn is_ordinal(expr: &Expr) -> bool {
    matches!(expr, Expr::Literal(Literal::Integer(_), _))
}

impl<'a> Walk<'a> {
    const fn new(
        conn: &'a Connection,
        shared: &'a mut Shared,
        context: Context,
        fixed: bool,
    ) -> Self {
        Self {
            conn,
            shared,
            context,
            fixed,
            scopes: Vec::new(),
            ctes: Vec::new(),
            quoted: Vec::new(),
        }
    }

    // ── Asking ──────────────────────────────────────────────────────────

    fn ask(
        &self,
        action: AuthAction,
        first: Option<&str>,
        second: Option<&str>,
        database: Option<&str>,
        context: Option<&str>,
    ) -> AuthResult {
        let authorizer = &self.shared.authorizer;
        // As in rusqlite, a callback that panics refuses.
        catch_unwind(AssertUnwindSafe(|| {
            authorizer.authorize(action, first, second, database, context)
        }))
        .unwrap_or(AuthResult::Deny)
    }

    /// Ask about an action. `false`: it is to be ignored.
    fn permits(
        &self,
        action: AuthAction,
        first: Option<&str>,
        second: Option<&str>,
        database: Option<&str>,
    ) -> Walked<bool> {
        self.permits_in(&self.context, action, first, second, database)
    }

    fn permits_in(
        &self,
        context: &Context,
        action: AuthAction,
        first: Option<&str>,
        second: Option<&str>,
        database: Option<&str>,
    ) -> Walked<bool> {
        match self.ask(action, first, second, database, context.selects.as_deref()) {
            AuthResult::Ok => Ok(true),
            AuthResult::Ignore => Ok(false),
            AuthResult::Deny => Err(not_authorized()),
            AuthResult::Malfunction => Err(malfunction()),
        }
    }

    /// Ask about what the statement is there for: ignored, it does nothing.
    fn whole(
        &self,
        action: AuthAction,
        first: Option<&str>,
        second: Option<&str>,
        database: Option<&str>,
    ) -> Walked {
        if self.permits(action, first, second, database)? {
            return Ok(());
        }
        Err(if self.fixed {
            not_authorized()
        } else {
            Stop::Nothing
        })
    }

    /// Ask about a part of the statement that cannot be left out.
    fn requires(
        &self,
        action: AuthAction,
        first: Option<&str>,
        second: Option<&str>,
        database: Option<&str>,
    ) -> Walked {
        if self.permits(action, first, second, database)? {
            Ok(())
        } else {
            Err(not_authorized())
        }
    }

    /// Ask about reading a column. `false`: it is to read as NULL.
    fn may_read(&self, table: &str, column: &str, database: &str) -> Walked<bool> {
        let context = self.context.reads.as_deref();
        match self.ask(
            AuthAction::Read,
            Some(table),
            Some(column),
            Some(database),
            context,
        ) {
            AuthResult::Ok => Ok(true),
            AuthResult::Ignore if !self.fixed => Ok(false),
            AuthResult::Ignore | AuthResult::Deny => {
                let owner = if self.shared.names_database || database != "main" {
                    format!("{database}.")
                } else {
                    String::new()
                };
                Err(refusal(
                    SQLITE_AUTH,
                    format!("access to {owner}{table}.{column} is prohibited"),
                ))
            }
            AuthResult::Malfunction => Err(malfunction()),
        }
    }

    /// Ask about calling a function. `false`: its result is to be NULL.
    fn may_call(&self, name: &str, written: &str) -> Walked<bool> {
        let context = self.context.reads.as_deref();
        match self.ask(AuthAction::Function, None, Some(name), None, context) {
            AuthResult::Ok => Ok(true),
            AuthResult::Ignore if !self.fixed => Ok(false),
            AuthResult::Ignore | AuthResult::Deny | AuthResult::Malfunction => Err(refusal(
                SQLITE_ERROR,
                format!("not authorized to use function: {written}"),
            )),
        }
    }

    // ── Relations ───────────────────────────────────────────────────────

    fn on<T>(&self, place: &Place, read: impl FnOnce(&Connection) -> T) -> Option<T> {
        match place {
            Place::Attached(schema) => self
                .conn
                .with_attached_connection(schema, |conn| Ok(read(conn)))
                .ok(),
            Place::Main | Place::Temp => Some(read(self.conn)),
        }
    }

    /// Walk something that belongs to the database `place`: it sees none of
    /// this statement's names.
    fn at<T>(
        &mut self,
        place: &Place,
        context: Context,
        fixed: bool,
        run: impl FnOnce(&mut Walk<'_>) -> Walked<T>,
    ) -> Walked<T> {
        let fixed = fixed || self.fixed;
        let shared = &mut *self.shared;
        match place {
            Place::Attached(schema) => self
                .conn
                .with_attached_connection(schema, |conn| {
                    Ok(run(&mut Walk::new(conn, shared, context, true)))
                })
                .unwrap_or_else(|error| Err(Stop::Refused(error))),
            Place::Main | Place::Temp => run(&mut Walk::new(self.conn, shared, context, fixed)),
        }
    }

    /// The database that holds the table or view `name`, if one does.
    fn place_of(&self, name: &QualifiedName) -> Option<Place> {
        let conn = self.conn;
        let holds = |conn: &Connection, scope| {
            is_sqlite_schema_name(&name.name)
                || (scope == PragmaSchemaScope::Temp
                    && canonical_sqlite_temp_schema_name(&name.name).is_some())
                || conn.table_exists_for_scope(&name.name, scope)
                || conn.view_index_for_scope(&name.name, scope).is_some()
        };
        let Some(schema) = name.schema.as_deref() else {
            if is_sqlite_schema_name(&name.name) {
                return Some(Place::Main);
            }
            return [Place::Temp, Place::Main]
                .into_iter()
                .find(|place| holds(conn, place.scope()))
                .or_else(|| {
                    conn.attached_owner_of_bare_table(&name.name)
                        .map(Place::Attached)
                });
        };
        let place = self.place_named(schema)?;
        self.on(&place, |conn| holds(conn, place.scope()))
            .unwrap_or(false)
            .then_some(place)
    }

    /// The open database called `schema`.
    fn place_named(&self, schema: &str) -> Option<Place> {
        if schema.eq_ignore_ascii_case("temp") {
            return Some(Place::Temp);
        }
        let own = self.conn.attach_env.attached_as.as_deref();
        if schema.eq_ignore_ascii_case("main")
            || own.is_some_and(|own| own.eq_ignore_ascii_case(schema))
        {
            return Some(Place::Main);
        }
        self.conn
            .attached_database_names()
            .into_iter()
            .find(|name| name.eq_ignore_ascii_case(schema))
            .map(Place::Attached)
    }

    /// What the authorizer is told the database is called.
    fn database(&self, place: &Place) -> String {
        match place {
            Place::Temp => "temp".to_owned(),
            Place::Attached(schema) => schema.clone(),
            Place::Main => self
                .conn
                .attach_env
                .attached_as
                .as_deref()
                .unwrap_or("main")
                .to_owned(),
        }
    }

    fn relation(&self, name: &QualifiedName) -> Option<Relation> {
        let place = self.place_of(name)?;
        self.relation_in(place, &name.name)
    }

    fn relation_in(&self, place: Place, name: &str) -> Option<Relation> {
        let database = self.database(&place);
        let scope = place.scope();
        let in_temp = scope == PragmaSchemaScope::Temp;
        if is_sqlite_schema_name(name)
            || (in_temp && canonical_sqlite_temp_schema_name(name).is_some())
        {
            return Some(Relation {
                name: definitions::catalog_table(in_temp).to_owned(),
                database,
                place,
                columns: sqlite_master_column_infos()
                    .into_iter()
                    .map(|column| Column::visible(column.name))
                    .collect(),
                rowid: Some("ROWID".to_owned()),
                view: None,
                is_virtual: false,
            });
        }
        let relation = self.on(&place, |conn| {
            if conn.table_exists_for_scope(name, scope) {
                // A virtual table is found by its name alone, which TEMP
                // tables hide.
                let is_virtual = conn.has_live_vtab_instance(name)
                    && (in_temp
                        || !conn
                            .shadowed_main_tables
                            .borrow()
                            .contains_key(&name.to_ascii_lowercase()));
                return conn
                    .with_local_table_schema(name, scope, |table| {
                        (
                            table.name.clone(),
                            table
                                .columns
                                .iter()
                                .map(|column| Column::visible(column.name.clone()))
                                .collect::<Vec<_>>(),
                            (!table.declared_without_rowid()).then(|| {
                                table
                                    .columns
                                    .iter()
                                    .find(|column| column.is_ipk)
                                    .map_or_else(|| "ROWID".to_owned(), |ipk| ipk.name.clone())
                            }),
                        )
                    })
                    .map(|(name, mut columns, rowid)| {
                        if is_virtual {
                            hide_module_columns(conn, &name, &mut columns);
                        }
                        (name, columns, rowid, None, is_virtual)
                    });
            }
            let view = {
                let index = conn.view_index_for_scope(name, scope)?;
                conn.views.borrow().get(index)?.clone()
            };
            let columns = conn
                .view_trigger_column_names(&view.name)
                .unwrap_or_default();
            Some((
                view.name.clone(),
                Connection::deduplicate_relation_column_names(columns)
                    .into_iter()
                    .map(Column::visible)
                    .collect(),
                None,
                Some(Box::new(view)),
                false,
            ))
        })??;
        let (name, columns, rowid, view, is_virtual) = relation;
        Some(Relation {
            name,
            database,
            place,
            columns,
            rowid,
            view,
            is_virtual,
        })
    }

    // ── Names ───────────────────────────────────────────────────────────

    const fn next_id(&mut self) -> usize {
        let id = self.shared.next_source;
        self.shared.next_source += 1;
        id
    }

    /// The columns or rowid `column` names, and the position of their query,
    /// the innermost first. `Err(true)` for the alias of a result column,
    /// `Err(false)` for nothing.
    fn find(&self, column: &ColumnRef) -> std::result::Result<(usize, Picks), bool> {
        for (index, scope) in self.scopes.iter().enumerate().rev() {
            let picks = scope.picks(column);
            if !picks.is_empty() {
                return Ok((index, picks));
            }
            if column.table.is_none() && scope.has_alias(&column.column) {
                return Err(true);
            }
        }
        Err(false)
    }

    /// Ask about each of `picks`. `false`: the reference is to read as NULL.
    fn read(&mut self, scope: usize, picks: &Picks) -> Walked<bool> {
        let mut readable = true;
        for &(index, pick) in picks {
            let source = &mut self.scopes[scope].sources[index];
            let column = match pick {
                Pick::Column(position) => source.columns[position].name.clone(),
                Pick::Rowid => source.rowid.clone().unwrap_or_default(),
            };
            source.used |= source.rowid.as_ref() != Some(&column);
            if let Some((table, database)) = source.reported.clone() {
                readable &= self.may_read(&table, &column, &database)?;
            }
        }
        Ok(readable)
    }

    fn column(&mut self, column: &ColumnRef, span: Span) -> Walked<bool> {
        match self.find(column) {
            Ok((scope, picks)) => self.read(scope, &picks),
            Err(true) => Ok(true),
            Err(false) => {
                let is_name = column.table.is_some()
                    || !self.conn.dqs_enabled.get()
                    || !self.quoted.contains(&(span.start, span.end));
                if is_name {
                    let parts = [&column.schema, &column.table].into_iter().flatten();
                    let parts: Vec<&str> = parts
                        .chain(std::iter::once(&column.column))
                        .map(AsRef::as_ref)
                        .collect();
                    self.shared.miss(FrankenError::FunctionError(format!(
                        "no such column: {}",
                        parts.join(".")
                    )));
                }
                Ok(true)
            }
        }
    }

    // ── Expressions ─────────────────────────────────────────────────────

    fn expr(&mut self, expr: &mut Expr) -> Walked {
        let mut pending = vec![expr];
        while let Some(expr) = pending.pop() {
            if self.node(expr)? {
                push_operands(expr, &mut pending);
            } else {
                *expr = Expr::Literal(Literal::Null, expr.span());
                self.shared.changed = true;
            }
        }
        Ok(())
    }

    fn exprs<'e>(&mut self, exprs: impl IntoIterator<Item = &'e mut Expr>) -> Walked {
        exprs.into_iter().try_for_each(|expr| self.expr(expr))
    }

    /// Ask about `expr` itself, not its operands. `false`: it is to be NULL.
    fn node(&mut self, expr: &mut Expr) -> Walked<bool> {
        match expr {
            Expr::Column(column, span) => {
                let span = *span;
                self.column(column, span)
            }
            // The names of columns too, where a table has such.
            Expr::Literal(literal @ (Literal::True | Literal::False), _) => {
                let name = if matches!(literal, Literal::True) {
                    "true"
                } else {
                    "false"
                };
                match self.find(&ColumnRef::bare(name)) {
                    Ok((scope, picks)) => self.read(scope, &picks),
                    Err(_) => Ok(true),
                }
            }
            Expr::Literal(Literal::CurrentTime, _) => self.may_call("current_time", "CURRENT_TIME"),
            Expr::Literal(Literal::CurrentDate, _) => self.may_call("current_date", "CURRENT_DATE"),
            Expr::Literal(Literal::CurrentTimestamp, _) => {
                self.may_call("current_timestamp", "CURRENT_TIMESTAMP")
            }
            Expr::Like { op, .. } => {
                let written = pattern_operator_name(*op);
                self.may_call(&written.to_ascii_lowercase(), written)
            }
            Expr::JsonAccess { arrow, .. } => {
                let name = arrow.sql_function_name();
                self.may_call(name, name)
            }
            Expr::FunctionCall {
                name, args, over, ..
            } => {
                if !is_stock_fts5_variadic_function(name)
                    && validate_function_call_resolution(name, args, over.as_ref(), Span::ZERO)
                        .is_err()
                {
                    self.shared.unclear = true;
                    return Ok(true);
                }
                self.may_call(&name.to_ascii_lowercase(), name)
            }
            Expr::Subquery(select, _)
            | Expr::Exists {
                subquery: select, ..
            }
            | Expr::In {
                set: InSet::Subquery(select),
                ..
            } => {
                self.select(select, Role::Nested)?;
                Ok(true)
            }
            Expr::In {
                set: set @ InSet::Table(_),
                ..
            } => {
                self.rows_of(set)?;
                Ok(true)
            }
            _ => Ok(true),
        }
    }

    /// `x IN name` reads every column of the table, view or CTE.
    fn rows_of(&mut self, set: &mut InSet) -> Walked {
        let InSet::Table(name) = set else {
            return Ok(());
        };
        if name.schema.is_none() && self.cte_named(&name.name).is_some() {
            self.requires(AuthAction::Select, None, None, None)?;
        }
        let before = std::mem::replace(&mut self.shared.changed, false);
        let mut source = named_table(name.clone());
        let sources = self.source(&mut source)?;
        self.scopes.push(Scope::of(sources));
        let mut columns = vec![ResultColumn::Star];
        self.result_columns(&mut columns, true)?;
        self.ask_about_unread()?;
        self.scopes.pop();
        if self.shared.changed {
            *set = InSet::Subquery(Box::new(plain_select(columns, source)));
        }
        self.shared.changed |= before;
        Ok(())
    }

    // ── SELECT ──────────────────────────────────────────────────────────

    /// Bring the CTEs of a WITH clause into scope.
    fn open_with(&mut self, with: &mut Option<WithClause>) -> bool {
        let Some(with) = with.take() else {
            return false;
        };
        self.ctes.push(With {
            recursive: with.recursive,
            names: with.ctes.iter().map(|cte| cte.name.clone()).collect(),
            progress: with.ctes.iter().map(|_| Progress::Unread).collect(),
            ctes: with.ctes.into_iter().map(Some).collect(),
        });
        true
    }

    fn close_with(&mut self, opened: bool, with: &mut Option<WithClause>) {
        if opened && let Some(scope) = self.ctes.pop() {
            *with = Some(WithClause {
                recursive: scope.recursive,
                ctes: scope.ctes.into_iter().flatten().collect(),
            });
        }
    }

    fn cte_named(&self, name: &str) -> Option<(usize, usize)> {
        self.ctes
            .iter()
            .enumerate()
            .rev()
            .find_map(|(with, scope)| {
                let cte = scope
                    .names
                    .iter()
                    .position(|known| known.eq_ignore_ascii_case(name))?;
                Some((with, cte))
            })
    }

    /// The columns of a CTE, whose body is walked where it is first read.
    /// The statement calls it `written`.
    fn cte(&mut self, with: usize, index: usize, written: &str) -> Walked<Vec<String>> {
        match &self.ctes[with].progress[index] {
            Progress::Read(columns) | Progress::Reading(Some(columns)) => {
                return Ok(columns.clone());
            }
            Progress::Reading(None) => {}
            Progress::Unread => {
                if let Some(cte) = self.ctes[with].ctes[index].take() {
                    return self.cte_body(with, index, cte, written);
                }
            }
        }
        // It reads itself where it may not.
        self.shared.unclear = true;
        Ok(Vec::new())
    }

    fn cte_body(
        &mut self,
        with: usize,
        index: usize,
        mut cte: Cte,
        written: &str,
    ) -> Walked<Vec<String>> {
        let declared = (!cte.columns.is_empty()).then(|| cte.columns.clone());
        let inner = self.ctes.split_off(with + 1);
        let context = std::mem::replace(&mut self.context, Context::of(written));
        self.ctes[with].progress[index] = Progress::Reading(declared.clone());
        let recursive = cte.is_self_referential();
        let columns = self.select(&mut cte.query, Role::Cte(with, index))?;
        if recursive && !self.permits(AuthAction::Recursive, None, None, None)? {
            self.leave_empty(&mut cte.query)?;
        }
        self.context = context;
        self.ctes.extend(inner);
        let columns =
            declared.unwrap_or_else(|| Connection::deduplicate_relation_column_names(columns));
        self.ctes[with].progress[index] = Progress::Read(columns.clone());
        self.ctes[with].ctes[index] = Some(cte);
        Ok(columns)
    }

    fn leave_empty(&mut self, select: &mut SelectStatement) -> Walked {
        if self.fixed {
            return Err(not_authorized());
        }
        select.limit = Some(no_rows());
        self.shared.changed = true;
        Ok(())
    }

    /// Walk a SELECT and tell the names of its columns.
    fn select(&mut self, select: &mut SelectStatement, role: Role) -> Walked<Vec<String>> {
        let SelectStatement {
            with,
            body,
            order_by,
            limit,
        } = &mut *select;
        let opened = self.open_with(with);
        let named = !matches!(role, Role::Statement);
        let mut rows = self.permits(AuthAction::Select, None, None, None)?;
        // A compound's ORDER BY names its result columns, which are read
        // already.
        let own_order = body.compounds.is_empty().then_some(order_by);
        let columns = self.core(&mut body.select, own_order, named)?;
        if let Role::Cte(with, index) = role
            && let progress @ Progress::Reading(None) = &mut self.ctes[with].progress[index]
        {
            *progress = Progress::Reading(Some(columns.clone()));
        }
        for (_, core) in &mut body.compounds {
            rows &= self.permits(AuthAction::Select, None, None, None)?;
            self.core(core, None, named)?;
        }
        if let Some(limit) = limit {
            // It sees no columns, not even an outer query's.
            let scopes = std::mem::take(&mut self.scopes);
            self.expr(&mut limit.limit)?;
            self.exprs(limit.offset.as_mut())?;
            self.scopes = scopes;
        }
        self.close_with(opened, with);
        if !rows {
            if matches!(role, Role::Statement) && !self.fixed {
                return Err(Stop::Nothing);
            }
            self.leave_empty(select)?;
        }
        Ok(columns)
    }

    fn core(
        &mut self,
        core: &mut SelectCore,
        order_by: Option<&mut Vec<OrderingTerm>>,
        named: bool,
    ) -> Walked<Vec<String>> {
        let (columns, from, where_clause, group_by, having, windows) = match core {
            SelectCore::Values(values) => {
                let mut width = 0;
                for row in values.iter_mut() {
                    width = row.len();
                    self.exprs(row)?;
                }
                return Ok((1..=width)
                    .map(|column| format!("column{column}"))
                    .collect());
            }
            SelectCore::Select {
                columns,
                from,
                where_clause,
                group_by,
                having,
                windows,
                ..
            } => (columns, from, where_clause, group_by, having, windows),
        };
        let sources = match from {
            Some(from) => self.sources(from)?,
            None => Vec::new(),
        };
        self.scopes.push(Scope::of(sources));
        let aliases = columns
            .iter()
            .filter_map(|column| match column {
                ResultColumn::Expr { alias, .. } => alias.clone(),
                ResultColumn::Star | ResultColumn::TableStar(_) => None,
            })
            .collect();
        let names = self.result_columns(columns, named)?;
        if let Some(scope) = self.scopes.last_mut() {
            scope.aliases = aliases;
        }
        if let Some(having) = having {
            self.expr(having)?;
        }
        if let Some(where_clause) = where_clause {
            self.expr(where_clause)?;
        }
        if let Some(from) = from {
            self.join_terms(from)?;
        }
        for window in windows {
            let mut pending = Vec::new();
            push_window(&mut window.spec, &mut pending);
            self.exprs(pending)?;
        }
        self.exprs(group_by.iter_mut().filter(|expr| !is_ordinal(expr)))?;
        if let Some(order_by) = order_by {
            self.ordering(order_by)?;
        }
        self.ask_about_unread()?;
        self.scopes.pop();
        Ok(names)
    }

    fn ordering(&mut self, terms: &mut [OrderingTerm]) -> Walked {
        for term in terms {
            let is_result = is_ordinal(&term.expr)
                || bare_column(&term.expr).is_some_and(|name| {
                    self.scopes
                        .last()
                        .is_some_and(|scope| scope.has_alias(name))
                });
            if !is_result {
                self.expr(&mut term.expr)?;
            }
        }
        Ok(())
    }

    /// Walk a result column list and tell the columns' names, which matter
    /// only if they are `named` from outside.
    fn result_columns(
        &mut self,
        columns: &mut Vec<ResultColumn>,
        named: bool,
    ) -> Walked<Vec<String>> {
        let mut names = Vec::with_capacity(columns.len());
        let mut index = 0;
        while index < columns.len() {
            let (starred, explicit) = match &mut columns[index] {
                ResultColumn::Star => self.star(None)?,
                ResultColumn::TableStar(of) => {
                    let of = of.clone();
                    self.star(Some(&of))?
                }
                ResultColumn::Expr { expr, alias } => {
                    let name = self.result_name(expr, alias.as_deref(), names.len(), named);
                    let before = std::mem::replace(&mut self.shared.changed, false);
                    self.expr(expr)?;
                    if self.shared.changed && named && alias.is_none() {
                        *alias = Some(name.clone());
                    }
                    self.shared.changed |= before;
                    names.push(name);
                    index += 1;
                    continue;
                }
            };
            names.extend(starred);
            if let Some(explicit) = explicit {
                let count = explicit.len();
                columns.splice(index..=index, explicit);
                index += count;
            } else {
                index += 1;
            }
        }
        Ok(names)
    }

    /// Ask about the columns a `*` stands for. If one is to read as NULL,
    /// they are listed to be written out.
    fn star(
        &mut self,
        of: Option<&QualifiedName>,
    ) -> Walked<(Vec<String>, Option<Vec<ResultColumn>>)> {
        let Some(scope) = self.scopes.len().checked_sub(1) else {
            self.shared.unclear = true;
            return Ok((Vec::new(), None));
        };
        let starred = self.scopes[scope].starred(of);
        self.shared.unclear |= starred.is_empty();
        let mut names = Vec::with_capacity(starred.len());
        let mut explicit = Vec::with_capacity(starred.len());
        let mut hidden = false;
        for Starred {
            column,
            qualifier,
            picks,
        } in starred
        {
            let expr = if self.read(scope, &picks)? {
                let reference = match qualifier {
                    Some(qualifier) => ColumnRef::qualified(qualifier, column.as_str()),
                    None => ColumnRef::bare(column.as_str()),
                };
                Expr::Column(reference, Span::ZERO)
            } else {
                hidden = true;
                Expr::Literal(Literal::Null, Span::ZERO)
            };
            explicit.push(ResultColumn::Expr {
                expr,
                alias: Some(column.clone()),
            });
            names.push(column);
        }
        self.shared.changed |= hidden;
        Ok((names, hidden.then_some(explicit)))
    }

    /// What an outer query calls a result column.
    fn result_name(
        &mut self,
        expr: &Expr,
        alias: Option<&str>,
        index: usize,
        named: bool,
    ) -> String {
        if let Some(alias) = alias {
            return alias.to_owned();
        }
        if !named {
            return String::new();
        }
        if let Expr::Column(column, _) = expr {
            return match self.find(column) {
                Ok((scope, picks)) => {
                    let (source, pick) = picks[0];
                    let source = &self.scopes[scope].sources[source];
                    match pick {
                        Pick::Column(position) => source.columns[position].name.clone(),
                        Pick::Rowid => source
                            .rowid
                            .clone()
                            .filter(|name| name != "ROWID")
                            .unwrap_or_else(|| "rowid".to_owned()),
                    }
                }
                Err(_) => column.column.to_string(),
            };
        }
        self.conn
            .validated_expression_source_name(expr, &[], &mut self.shared.tokens)
            .unwrap_or_else(|| format!("_c{index}"))
    }

    /// SQLite asks about reading a table of which no column is read, with an
    /// empty column name. It does so for a CTE too, by a name no database
    /// has; that is left out, since it only makes lists of allowed tables
    /// refuse the statement. A name that is missing ends the statement before
    /// that.
    fn ask_about_unread(&self) -> Walked {
        let Some(scope) = self.scopes.last() else {
            return Ok(());
        };
        if self.shared.missing.is_some() {
            return Ok(());
        }
        for source in &scope.sources {
            if !source.used
                && !source.qualified_only
                && source.reported.is_some()
                && let Some((name, database)) = &source.written
            {
                // There is nothing to ignore.
                self.permits(AuthAction::Read, Some(name), Some(""), database.as_deref())?;
            }
        }
        Ok(())
    }

    // ── FROM ────────────────────────────────────────────────────────────

    /// The items of a FROM clause. Each is walked by itself, without the
    /// others' names.
    fn sources(&mut self, from: &mut FromClause) -> Walked<Vec<Source>> {
        let mut sources = self.source(&mut from.source)?;
        for join in &mut from.joins {
            let mut joined = self.source(&mut join.table)?;
            let shared: Vec<String> = match &join.constraint {
                Some(JoinConstraint::Using(columns)) => columns.clone(),
                _ if join.join_type.natural => joined
                    .iter()
                    .flat_map(|source| &source.columns)
                    .filter(|column| {
                        !column.hidden
                            && sources
                                .iter()
                                .any(|source| source.position(&column.name).is_some())
                    })
                    .map(|column| column.name.clone())
                    .collect(),
                _ => Vec::new(),
            };
            for column in shared {
                let partner = sources.iter_mut().find(|source| {
                    source.position(&column).is_some() && source.merge(&column).is_none()
                });
                let other = joined
                    .iter_mut()
                    .find(|source| source.position(&column).is_some());
                if let (Some(partner), Some(other)) = (partner, other) {
                    partner.used = true;
                    other.used = true;
                    other.merges.push(Merge {
                        column,
                        partner: partner.id,
                        kind: join.join_type.kind,
                    });
                }
            }
            sources.append(&mut joined);
        }
        Ok(sources)
    }

    /// The parts of a FROM clause that see its items: the ON terms and the
    /// arguments of table-valued functions.
    fn join_terms(&mut self, from: &mut FromClause) -> Walked {
        if let TableOrSubquery::TableFunction { args, .. } = &mut from.source {
            self.exprs(args)?;
        }
        for join in &mut from.joins {
            if let TableOrSubquery::TableFunction { args, .. } = &mut join.table {
                self.exprs(args)?;
            }
            if let Some(JoinConstraint::On(on)) = &mut join.constraint {
                self.expr(on)?;
            }
        }
        Ok(())
    }

    /// A relation that no database has a name for.
    fn derived(&mut self, name: Option<String>, columns: Vec<String>) -> Source {
        Source {
            id: self.next_id(),
            name,
            owner: None,
            reported: None,
            written: None,
            columns: columns.into_iter().map(Column::visible).collect(),
            rowid: None,
            used: false,
            merges: Vec::new(),
            qualified_only: false,
        }
    }

    fn table(&mut self, relation: &Relation, name: String, written: &QualifiedName) -> Source {
        Source {
            id: self.next_id(),
            name: Some(name),
            owner: Some(relation.database.clone()),
            reported: Some((relation.name.clone(), relation.database.clone())),
            written: Some((written.name.clone(), written.schema.clone())),
            columns: relation.columns.clone(),
            rowid: relation.rowid.clone(),
            used: false,
            merges: Vec::new(),
            qualified_only: false,
        }
    }

    fn source(&mut self, item: &mut TableOrSubquery) -> Walked<Vec<Source>> {
        let source = match item {
            TableOrSubquery::ParenJoin(from) => {
                let sources = self.sources(from)?;
                self.scopes.push(Scope::of(sources));
                self.join_terms(from)?;
                let scope = self.scopes.pop().unwrap_or_default();
                return Ok(scope.sources);
            }
            TableOrSubquery::Subquery { query, alias } => {
                let selects = self.context.selects.take();
                let columns = self.select(query, Role::Nested)?;
                self.context.selects = selects;
                let columns = Connection::deduplicate_relation_column_names(columns);
                let alias = alias.clone();
                self.derived(alias, columns)
            }
            TableOrSubquery::TableFunction { .. } => return self.table_function(item),
            TableOrSubquery::Table { name, alias, .. } => {
                if name.schema.is_none()
                    && let Some((with, index)) = self.cte_named(&name.name)
                {
                    let columns = self.cte(with, index, &name.name)?;
                    let name = alias.clone().unwrap_or_else(|| name.name.clone());
                    let source = self.derived(Some(name), columns);
                    return Ok(vec![source]);
                }
                let Some(relation) = self.relation(name) else {
                    return self.table_function(item);
                };
                let written = name.clone();
                let called = alias.clone().unwrap_or_else(|| name.name.clone());
                let mut source = self.table(&relation, called.clone(), &written);
                if let Some(view) = &relation.view {
                    let walked = self.view(&relation.place, view, &written.name)?;
                    source.columns = walked.columns.iter().map(Column::visible).collect();
                    if let Some(body) = walked.instead {
                        *item = view_in_place(&view.name, walked.columns, body, called);
                        self.shared.changed = true;
                    }
                }
                source
            }
        };
        Ok(vec![source])
    }

    /// A table-valued function, called or, without arguments, only named.
    fn table_function(&mut self, item: &mut TableOrSubquery) -> Walked<Vec<Source>> {
        let (schema, name, args, alias) = match &*item {
            TableOrSubquery::TableFunction {
                schema,
                name,
                args,
                alias,
            } => (schema.clone(), name.clone(), args.as_slice(), alias.clone()),
            TableOrSubquery::Table { name, alias, .. } => (
                name.schema.clone(),
                name.name.clone(),
                &[][..],
                alias.clone(),
            ),
            TableOrSubquery::Subquery { .. } | TableOrSubquery::ParenJoin(_) => {
                return Ok(Vec::new());
            }
        };
        // `ft('one')`, for `ft MATCH 'one'`, reads that virtual table.
        let written = QualifiedName { schema, name };
        if let Some(table) = self.relation(&written).filter(|table| table.is_virtual) {
            let called = alias.unwrap_or_else(|| written.name.clone());
            return Ok(vec![self.table(&table, called, &written)]);
        }
        let missing = no_such("table", &written);
        let QualifiedName { schema, name } = written;
        let Some((columns, hidden)) = self.conn.table_function_column_metadata(&name) else {
            self.shared.miss(missing);
            let source = self.derived(Some(alias.unwrap_or(name)), Vec::new());
            return Ok(vec![source]);
        };
        let reported = name.to_ascii_lowercase();
        let relation = Relation {
            name: reported.clone(),
            database: "main".to_owned(),
            place: Place::Main,
            columns: columns
                .into_iter()
                .map(|name| Column {
                    hidden: hidden.contains(&name.to_ascii_lowercase()),
                    name,
                })
                .collect(),
            rowid: Some("ROWID".to_owned()),
            view: None,
            is_virtual: true,
        };
        let called = alias.unwrap_or_else(|| name.clone());
        let source = self.table(&relation, called.clone(), &QualifiedName { schema, name });
        // A PRAGMA read as a table is still that PRAGMA.
        if let Some(pragma) = reported.strip_prefix("pragma_") {
            let mut texts = args.iter().map(|arg| match arg {
                Expr::Literal(Literal::String(text), _) => Some(text.clone()),
                Expr::Literal(Literal::Integer(value), _) => Some(value.to_string()),
                _ => None,
            });
            let argument = texts.next().flatten();
            let database = texts.next().flatten();
            if !self.permits(
                AuthAction::Pragma,
                Some(pragma),
                argument.as_deref(),
                database.as_deref(),
            )? {
                if self.fixed {
                    return Err(not_authorized());
                }
                *item = table_without_rows(&relation.columns, called);
                self.shared.changed = true;
            }
        }
        Ok(vec![source])
    }

    /// Walk the body of a view the statement calls `written`.
    fn view(&mut self, place: &Place, view: &ViewDef, written: &str) -> Walked<WalkedView> {
        let owner = self
            .on(place, |conn| std::ptr::from_ref(conn).addr())
            .unwrap_or_default();
        let identity = (owner, view.temporary, view.name.to_ascii_lowercase());
        let key = (identity, written.to_owned());
        if let Some(walked) = self.shared.views.get(&key) {
            return Ok(walked.clone());
        }
        if self.shared.open_views.contains(&key.0) {
            self.shared.unclear = true;
            return Ok(WalkedView {
                columns: Vec::new(),
                instead: None,
            });
        }
        self.shared.open_views.push(key.0.clone());
        let before = std::mem::replace(&mut self.shared.changed, false);
        // Written into the statement, the unqualified names of a TEMP view
        // could mean the statement's CTEs.
        let fixed = view.temporary && !self.ctes.is_empty();
        let (columns, body) = self.at(place, Context::of(written), fixed, |walk| {
            let mut query = view.query.clone();
            if !view.temporary {
                qualify_persistent_view_relations(&mut query);
            }
            walk.conn.resolve_view_query_dqs(
                &view.dqs_quoted_spans,
                &view.create_sql,
                &mut query,
                None,
            );
            let _view_sql = walk.conn.enter_source_sql(Arc::clone(&view.create_sql));
            let columns = walk.select(&mut query, Role::Nested)?;
            Ok((columns, query))
        })?;
        self.shared.open_views.pop();
        let walked = WalkedView {
            columns: Connection::deduplicate_relation_column_names(if view.columns.is_empty() {
                columns
            } else {
                view.columns.clone()
            }),
            instead: self.shared.changed.then_some(body),
        };
        self.shared.changed = before;
        self.shared.views.insert(key, walked.clone());
        Ok(walked)
    }

    // ── INSERT, UPDATE, DELETE ──────────────────────────────────────────

    /// The table or view a statement writes to.
    fn target(&mut self, name: &QualifiedName) -> Option<Relation> {
        let target = self.relation(name);
        if target.is_none() {
            self.shared.miss(no_such("table", name));
        }
        target
    }

    fn insert(&mut self, insert: &mut InsertStatement) -> Walked {
        let Some(target) = self.target(&insert.table) else {
            return Ok(());
        };
        self.whole(
            AuthAction::Insert,
            Some(&target.name),
            None,
            Some(&target.database),
        )?;
        let opened = self.open_with(&mut insert.with);
        let many = match &mut insert.source {
            InsertSource::DefaultValues => false,
            InsertSource::Select(select) => {
                self.select(select, Role::Statement)?;
                true
            }
            InsertSource::Values(rows) => {
                let many = rows.len() > 1;
                if many {
                    self.whole(AuthAction::Select, None, None, None)?;
                }
                for row in rows {
                    self.exprs(row)?;
                }
                many
            }
        };
        let called = insert
            .alias
            .clone()
            .unwrap_or_else(|| insert.table.name.clone());
        let mut updates = Vec::new();
        for clause in &mut insert.upsert {
            let existing = self.table(&target, called.clone(), &insert.table);
            let excluded = Source {
                name: Some("excluded".to_owned()),
                reported: None,
                written: None,
                qualified_only: true,
                ..self.table(&target, called.clone(), &insert.table)
            };
            self.scopes.push(Scope::of(vec![existing, excluded]));
            if let Some(conflict) = &mut clause.target {
                self.exprs(conflict.columns.iter_mut().map(|column| &mut column.expr))?;
                self.exprs(conflict.where_clause.as_mut())?;
            }
            if let UpsertAction::Update {
                assignments,
                where_clause,
            } = &mut clause.action
            {
                let statement = self.context.clone();
                self.assignments(assignments, &target, &called, &statement)?;
                self.exprs(where_clause.as_deref_mut())?;
                updates.push(TriggerEvent::Update(
                    Connection::assignment_target_column_names(assignments),
                ));
            }
            self.scopes.pop();
        }
        self.returning(&mut insert.returning, &target)?;
        self.close_with(opened, &mut insert.with);
        self.consequences(
            &target,
            RowChange {
                event: TriggerEvent::Insert,
                upsert_updates: updates,
                replaces: insert.or_conflict == Some(fsqlite_ast::ConflictAction::Replace),
                many,
            },
        )
    }

    fn update(&mut self, update: &mut UpdateStatement) -> Walked {
        let opened = self.open_with(&mut update.with);
        let Some(target) = self.target(&update.table.name) else {
            return Ok(());
        };
        let called = update
            .table
            .alias
            .clone()
            .unwrap_or_else(|| update.table.name.name.clone());
        let statement = self.enter_changed_view(&target);
        let mut sources = vec![self.table(&target, called.clone(), &update.table.name)];
        if let Some(from) = &mut update.from {
            sources.extend(self.sources(from)?);
        }
        self.scopes.push(Scope::of(sources));
        let own = self.context.clone();
        if update.from.is_none() {
            // Without a FROM, the new values are looked at before that.
            self.context.reads.clone_from(&statement.reads);
        }
        self.assignments(&mut update.assignments, &target, &called, &statement)?;
        self.context = own;
        if let Some(from) = &mut update.from {
            self.requires(AuthAction::Select, None, None, None)?;
            self.join_terms(from)?;
            if !from.joins.is_empty() {
                self.read_joined()?;
            }
        }
        self.exprs(update.where_clause.as_mut())?;
        self.ordering(&mut update.order_by)?;
        if update.from.is_some() {
            self.ask_about_unread()?;
        }
        self.scopes.pop();
        if let Some(limit) = &mut update.limit {
            self.expr(&mut limit.limit)?;
            self.exprs(limit.offset.as_mut())?;
        }
        self.view_rows(&target, update.from.is_none())?;
        self.returning(&mut update.returning, &target)?;
        self.context = statement;
        self.close_with(opened, &mut update.with);
        let columns = Connection::assignment_target_column_names(&update.assignments);
        self.consequences(
            &target,
            RowChange {
                event: TriggerEvent::Update(columns),
                upsert_updates: Vec::new(),
                replaces: false,
                many: true,
            },
        )
    }

    /// SQLite makes the joined tables of UPDATE ... FROM a subquery, which
    /// reads all their columns.
    fn read_joined(&self) -> Walked {
        let Some(scope) = self.scopes.last() else {
            return Ok(());
        };
        let columns: Vec<(String, String, String)> = scope
            .sources
            .iter()
            .skip(1)
            .filter_map(|source| Some((source.reported.as_ref()?, &source.columns)))
            .flat_map(|((table, database), columns)| {
                columns
                    .iter()
                    .filter(|column| !column.hidden)
                    .map(|column| (table.clone(), column.name.clone(), database.clone()))
            })
            .collect();
        for (table, column, database) in columns {
            // If one is ignored, its uses are, each where it stands.
            let context = self.context.reads.as_deref();
            match self.ask(
                AuthAction::Read,
                Some(&table),
                Some(&column),
                Some(&database),
                context,
            ) {
                AuthResult::Ok | AuthResult::Ignore => {}
                AuthResult::Deny | AuthResult::Malfunction => {
                    self.may_read(&table, &column, &database)?;
                }
            }
        }
        Ok(())
    }

    fn delete(&mut self, delete: &mut DeleteStatement) -> Walked {
        let opened = self.open_with(&mut delete.with);
        let Some(target) = self.target(&delete.table.name) else {
            return Ok(());
        };
        // Ignored, SQLite deletes the rows one by one.
        self.permits(
            AuthAction::Delete,
            Some(&target.name),
            None,
            Some(&target.database),
        )?;
        let called = delete
            .table
            .alias
            .clone()
            .unwrap_or_else(|| delete.table.name.name.clone());
        let statement = self.enter_changed_view(&target);
        let source = self.table(&target, called, &delete.table.name);
        self.scopes.push(Scope::of(vec![source]));
        self.exprs(delete.where_clause.as_mut())?;
        self.ordering(&mut delete.order_by)?;
        self.scopes.pop();
        if let Some(limit) = &mut delete.limit {
            self.expr(&mut limit.limit)?;
            self.exprs(limit.offset.as_mut())?;
        }
        self.view_rows(&target, true)?;
        self.returning(&mut delete.returning, &target)?;
        self.context = statement;
        self.close_with(opened, &mut delete.with);
        self.consequences(
            &target,
            RowChange {
                event: TriggerEvent::Delete,
                upsert_updates: Vec::new(),
                replaces: false,
                many: true,
            },
        )
    }

    /// SQLite finds and returns the changed rows of a view in the view's name.
    /// Returns the statement's own context, to go back to.
    fn enter_changed_view(&mut self, target: &Relation) -> Context {
        let statement = self.context.clone();
        if target.view.is_some() {
            self.context = Context::of(&target.name);
        }
        statement
    }

    /// Changing the rows of a view runs it, and reads all its columns unless
    /// the statement is an UPDATE ... FROM.
    fn view_rows(&mut self, target: &Relation, reads_columns: bool) -> Walked {
        let Some(view) = &target.view else {
            return Ok(());
        };
        let fixed = std::mem::replace(&mut self.fixed, true);
        let walked = self.view(&target.place, view, &target.name)?;
        if reads_columns {
            for column in &walked.columns {
                self.may_read(&target.name, column, &target.database)?;
            }
        }
        self.fixed = fixed;
        Ok(())
    }

    /// The assignments of a SET clause to the target, which its expressions
    /// call `called`. That the target is changed is asked in the name of
    /// `statement`.
    fn assignments(
        &mut self,
        assignments: &mut [Assignment],
        target: &Relation,
        called: &str,
        statement: &Context,
    ) -> Walked {
        for assignment in assignments {
            self.expr(&mut assignment.value)?;
            let columns = match &assignment.target {
                AssignmentTarget::Column(column) => std::slice::from_ref(column),
                AssignmentTarget::ColumnList(columns) => columns.as_slice(),
            };
            for (index, column) in columns.iter().enumerate() {
                let Some(reported) = target.written_column(column) else {
                    self.shared.miss(FrankenError::FunctionError(format!(
                        "no such column: {column}"
                    )));
                    continue;
                };
                if self.permits_in(
                    statement,
                    AuthAction::Update,
                    Some(&target.name),
                    Some(reported),
                    Some(&target.database),
                )? {
                    continue;
                }
                // It keeps its value; the row still counts as changed.
                let kept = Expr::Column(ColumnRef::qualified(called, column.as_str()), Span::ZERO);
                match (&assignment.target, &mut assignment.value) {
                    _ if self.fixed => return Err(not_authorized()),
                    (AssignmentTarget::Column(_), value) => *value = kept,
                    (AssignmentTarget::ColumnList(columns), Expr::RowValue(values, _))
                        if values.len() == columns.len() =>
                    {
                        values[index] = kept;
                    }
                    (AssignmentTarget::ColumnList(_), _) => return Err(not_authorized()),
                }
                self.shared.changed = true;
            }
        }
        Ok(())
    }

    /// RETURNING sees the target alone, by its own name.
    fn returning(&mut self, returning: &mut Vec<ResultColumn>, target: &Relation) -> Walked {
        if returning.is_empty() {
            return Ok(());
        }
        let own = QualifiedName::bare(target.name.clone());
        let source = self.table(target, target.name.clone(), &own);
        let scopes = std::mem::replace(&mut self.scopes, vec![Scope::of(vec![source])]);
        self.result_columns(returning, false)?;
        self.scopes = scopes;
        Ok(())
    }

    // ── What a changed row sets off ─────────────────────────────────────

    /// The triggers that the change of a row of `target` can fire, and the
    /// foreign keys it concerns.
    fn consequences(&mut self, target: &Relation, change: RowChange) -> Walked {
        let statement = self.context.clone();
        let in_temp = target.place == Place::Temp;
        self.at(&target.place, Context::default(), true, |walk| {
            walk.row_changes(&target.name, in_temp, &change, &statement)
        })
    }

    fn row_changes(
        &mut self,
        table: &str,
        in_temp: bool,
        change: &RowChange,
        statement: &Context,
    ) -> Walked {
        let conn = self.conn;
        let delete = TriggerEvent::Delete;
        let replace_deletes = change.replaces && conn.pragma_state.borrow().recursive_triggers;
        let firing = DmlTriggerFiring {
            table: table.to_owned(),
            schema: Some(if in_temp { "temp" } else { "main" }.to_owned()),
            event: change.event.clone(),
            upsert_updates: Vec::new(),
            replace_deletes,
        };
        let events = std::iter::once(&change.event)
            .chain(&change.upsert_updates)
            .chain(replace_deletes.then_some(&delete));
        let groups: Vec<_> = events
            .flat_map(|event| {
                [
                    (TriggerTiming::Before, event),
                    (TriggerTiming::InsteadOf, event),
                    (TriggerTiming::After, event),
                ]
            })
            .collect();
        for trigger in conn.triggers_in_groups(&firing, &groups) {
            self.trigger(&trigger, table, in_temp)?;
        }
        if conn.fk_cascade_propagation_enabled() {
            self.foreign_keys(table, in_temp, change, statement)?;
        }
        Ok(())
    }

    fn trigger(&mut self, trigger: &Arc<TriggerDef>, table: &str, in_temp: bool) -> Walked {
        if !self.shared.triggers.insert(Arc::as_ptr(trigger).addr()) {
            return Ok(());
        }
        let place = if in_temp { Place::Temp } else { Place::Main };
        let Some(relation) = self.relation_in(place, table) else {
            self.shared.unclear = true;
            return Ok(());
        };
        let mut walk = Walk::new(
            self.conn,
            &mut *self.shared,
            Context::of(&trigger.name),
            true,
        );
        let own = QualifiedName::bare(table);
        let rows = ["new", "old"].map(|row| Source {
            qualified_only: true,
            ..walk.table(&relation, row.to_owned(), &own)
        });
        walk.scopes.push(Scope::of(Vec::from(rows)));
        let trigger = walk.conn.trigger_with_table_function_calls(trigger);
        if let Some(when) = &trigger.when_clause {
            let mut when = when.clone();
            if !trigger.temporary {
                qualify_persistent_view_expr(&mut when, &mut Vec::new());
            }
            walk.quoted.clone_from(&trigger.dqs_quoted_when_spans);
            walk.expr(&mut when)?;
        }
        for (index, step) in trigger.body.iter().enumerate() {
            let mut step = step.clone();
            if !trigger.temporary {
                qualify_persistent_trigger_statement(&mut step);
            }
            walk.quoted = trigger
                .dqs_quoted_body_spans
                .get(index)
                .cloned()
                .unwrap_or_default();
            walk.statement(&mut step)?;
        }
        Ok(())
    }

    /// What SQLite reads and writes for the foreign keys `table` has, or
    /// others have on it. `statement` is where the change comes from.
    fn foreign_keys(
        &mut self,
        table: &str,
        in_temp: bool,
        change: &RowChange,
        statement: &Context,
    ) -> Walked {
        let conn = self.conn;
        let database = self.database(if in_temp { &Place::Temp } else { &Place::Main });
        let updates: Vec<&[String]> = std::iter::once(&change.event)
            .chain(&change.upsert_updates)
            .filter_map(|event| match event {
                TriggerEvent::Update(columns) => Some(columns.as_slice()),
                TriggerEvent::Insert | TriggerEvent::Delete => None,
            })
            .collect();
        let inserts = change.event == TriggerEvent::Insert;
        let deletes = change.event == TriggerEvent::Delete || change.replaces;
        for (child, keys) in conn.foreign_keys_in_database(in_temp) {
            for (index, key) in keys.iter().enumerate() {
                let is_child = child.eq_ignore_ascii_case(table);
                let is_parent = key.parent_table.eq_ignore_ascii_case(table);
                if !is_child && !is_parent {
                    continue;
                }
                let child_columns: Vec<String> = conn
                    .with_table_in_database(in_temp, &child, |table| {
                        table.map(|table| {
                            key.child_columns
                                .iter()
                                .filter_map(|&column| table.columns.get(column))
                                .map(|column| column.name.clone())
                                .collect()
                        })
                    })
                    .unwrap_or_default();
                let (parent, parent_columns) =
                    conn.with_table_in_database(in_temp, &key.parent_table, |parent| {
                        (
                            parent.map_or_else(
                                || key.parent_table.clone(),
                                |parent| parent.name.clone(),
                            ),
                            if key.parent_columns.is_empty() {
                                Connection::fk_implicit_parent_key_columns(parent)
                            } else {
                                key.parent_columns.clone()
                            },
                        )
                    });
                let assigns_child = updates.iter().any(|assigned| {
                    assigned.iter().any(|column| {
                        child_columns
                            .iter()
                            .any(|key| key.eq_ignore_ascii_case(column))
                    })
                });
                if is_child && (inserts || assigns_child) {
                    self.read_key(&parent, &parent_columns, &database, statement)?;
                }
                if !is_parent {
                    continue;
                }
                let assigns_parent = conn.with_table_in_database(in_temp, table, |parent| {
                    updates
                        .iter()
                        .any(|assigned| foreign_key_parent_key_assigned(key, parent, assigned))
                });
                if deletes || assigns_parent || (inserts && change.many) {
                    self.read_key(&child, &child_columns, &database, statement)?;
                }
                for (acts, is_delete, action) in [
                    (deletes, true, key.on_delete),
                    (assigns_parent, false, key.on_update),
                ] {
                    let owner = std::ptr::from_ref(conn).addr();
                    let once = (owner, in_temp, child.to_ascii_lowercase(), index, is_delete);
                    if !acts
                        || matches!(action, FkActionType::NoAction)
                        || !self.shared.foreign_keys.insert(once)
                    {
                        continue;
                    }
                    self.read_key(&parent, &parent_columns, &database, statement)?;
                    if matches!(action, FkActionType::Restrict) {
                        self.requires(AuthAction::Select, None, None, None)?;
                        continue;
                    }
                    let event = if is_delete && matches!(action, FkActionType::Cascade) {
                        self.requires(AuthAction::Delete, Some(&child), None, Some(&database))?;
                        TriggerEvent::Delete
                    } else {
                        for column in &child_columns {
                            self.requires(
                                AuthAction::Update,
                                Some(&child),
                                Some(column),
                                Some(&database),
                            )?;
                        }
                        TriggerEvent::Update(child_columns.clone())
                    };
                    let change = RowChange {
                        event,
                        upsert_updates: Vec::new(),
                        replaces: false,
                        many: true,
                    };
                    self.row_changes(&child, in_temp, &change, statement)?;
                }
            }
        }
        Ok(())
    }

    /// Ask about the columns of a foreign key, for the statement and, if a
    /// trigger has it, for that too.
    fn read_key(
        &mut self,
        table: &str,
        columns: &[String],
        database: &str,
        statement: &Context,
    ) -> Walked {
        for column in columns {
            self.may_read(table, column, database)?;
            if statement.reads.is_some() {
                let own = std::mem::replace(&mut self.context, statement.clone());
                self.may_read(table, column, database)?;
                self.context = own;
            }
        }
        Ok(())
    }
}

/// A statement's change to the rows of its target.
struct RowChange {
    event: TriggerEvent,
    /// What an upsert's DO UPDATE clauses assign.
    upsert_updates: Vec<TriggerEvent>,
    /// Whether it deletes the rows it conflicts with.
    replaces: bool,
    /// Whether SQLite takes it for a change of more than one row.
    many: bool,
}

/// Mark the hidden columns of the virtual table `name`. An FTS5 table has two
/// that its definition does not list: its own name, and `rank`.
#[cfg(feature = "ext-fts5")]
fn hide_module_columns(conn: &Connection, name: &str, columns: &mut Vec<Column>) {
    if conn.is_live_fts5_instance(name) {
        for hidden in [name, "rank"] {
            if !columns
                .iter()
                .any(|column| column.name.eq_ignore_ascii_case(hidden))
            {
                columns.push(Column {
                    name: hidden.to_owned(),
                    hidden: true,
                });
            }
        }
    }
}

#[cfg(not(feature = "ext-fts5"))]
const fn hide_module_columns(_conn: &Connection, _name: &str, _columns: &mut Vec<Column>) {}

/// The rows of `body` under the name `called`, in place of a view.
fn view_in_place(
    view: &str,
    columns: Vec<String>,
    body: SelectStatement,
    called: String,
) -> TableOrSubquery {
    let mut query = plain_select(
        vec![ResultColumn::Star],
        named_table(QualifiedName::bare(view)),
    );
    query.with = Some(WithClause {
        recursive: false,
        ctes: vec![Cte {
            name: view.to_owned(),
            columns,
            materialized: None,
            query: body,
        }],
    });
    TableOrSubquery::Subquery {
        query: Box::new(query),
        alias: Some(called),
    }
}

/// A table with these columns, those that are not hidden, and no rows.
fn table_without_rows(columns: &[Column], called: String) -> TableOrSubquery {
    let columns = columns
        .iter()
        .filter(|column| !column.hidden)
        .map(|column| ResultColumn::Expr {
            expr: Expr::Literal(Literal::Null, Span::ZERO),
            alias: Some(column.name.clone()),
        })
        .collect();
    let query = SelectStatement {
        with: None,
        body: SelectBody {
            select: SelectCore::Select {
                distinct: Distinctness::All,
                columns,
                from: None,
                where_clause: None,
                group_by: Vec::new(),
                having: None,
                windows: Vec::new(),
            },
            compounds: Vec::new(),
        },
        order_by: Vec::new(),
        limit: Some(no_rows()),
    };
    TableOrSubquery::Subquery {
        query: Box::new(query),
        alias: Some(called),
    }
}
