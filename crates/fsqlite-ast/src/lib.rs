//! SQL Abstract Syntax Tree node types for FrankenSQLite.
//!
//! This module defines the complete AST type hierarchy for the SQLite SQL
//! dialect. Every SQL statement parsed by `fsqlite-parser` produces a tree of
//! these nodes. All expression nodes carry a [`Span`] for error reporting.
//!
//! Reference: §10.3–10.4 of the FrankenSQLite specification.

mod display;
mod iterative_ast;
pub use display::quote_ident_if_needed;
pub use iterative_ast::drop_expr_iteratively;
pub mod rebase;
pub mod row_value;

use std::fmt;
use std::sync::Arc;

use fsqlite_types::{SqliteValue, TypeAffinity};

// ---------------------------------------------------------------------------
// Span — source location tracking
// ---------------------------------------------------------------------------

/// A byte-offset range into the original SQL source text.
///
/// Every AST node that represents user-written syntax carries a `Span` so that
/// error messages, EXPLAIN output, and debugging tools can point back to the
/// exact source location.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct Span {
    /// Byte offset of the first character (inclusive).
    pub start: u32,
    /// Byte offset one past the last character (exclusive).
    pub end: u32,
}

impl Span {
    /// Create a new span from start (inclusive) to end (exclusive) byte offsets.
    #[must_use]
    pub const fn new(start: u32, end: u32) -> Self {
        Self { start, end }
    }

    /// A zero-length span at position 0, used as a placeholder.
    pub const ZERO: Self = Self { start: 0, end: 0 };

    /// Merge two spans into one that covers both.
    #[must_use]
    pub const fn merge(self, other: Self) -> Self {
        let start = if self.start < other.start {
            self.start
        } else {
            other.start
        };
        let end = if self.end > other.end {
            self.end
        } else {
            other.end
        };
        Self { start, end }
    }

    /// Length in bytes.
    #[must_use]
    pub const fn len(self) -> u32 {
        self.end - self.start
    }

    /// Whether the span is empty.
    #[must_use]
    pub const fn is_empty(self) -> bool {
        self.start == self.end
    }
}

impl fmt::Debug for Span {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}..{}", self.start, self.end)
    }
}

impl fmt::Display for Span {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}..{}", self.start, self.end)
    }
}

// ---------------------------------------------------------------------------
// Top-level statement
// ---------------------------------------------------------------------------

/// A single parsed SQL statement.
///
/// This is the top-level AST node. The parser produces one `Statement` per
/// semicolon-delimited SQL command.
#[derive(Debug, Clone, PartialEq)]
pub enum Statement {
    // DML
    Select(SelectStatement),
    Insert(InsertStatement),
    Update(UpdateStatement),
    Delete(DeleteStatement),

    // DDL
    CreateTable(CreateTableStatement),
    CreateIndex(CreateIndexStatement),
    CreateView(CreateViewStatement),
    CreateTrigger(CreateTriggerStatement),
    CreateVirtualTable(CreateVirtualTableStatement),
    Drop(DropStatement),
    AlterTable(AlterTableStatement),

    // Transaction control
    Begin(BeginStatement),
    Commit,
    Rollback(RollbackStatement),
    Savepoint(String),
    Release(String),

    // Database operations
    Attach(AttachStatement),
    /// `DETACH`, with the schema name as in [`AttachStatement::schema`].
    Detach(Expr),
    Pragma(PragmaStatement),
    Vacuum(VacuumStatement),

    // Meta / utility
    Reindex(Option<QualifiedName>),
    Analyze(Option<QualifiedName>),
    Explain {
        query_plan: bool,
        stmt: Box<Self>,
    },
}

// ---------------------------------------------------------------------------
// Qualified names
// ---------------------------------------------------------------------------

/// A possibly-schema-qualified name like `main.users` or just `users`.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct QualifiedName {
    /// Optional schema name (e.g. `main`, `temp`).
    pub schema: Option<String>,
    /// The object name.
    pub name: String,
}

impl QualifiedName {
    /// Create an unqualified name.
    #[must_use]
    pub fn bare(name: impl Into<String>) -> Self {
        Self {
            schema: None,
            name: name.into(),
        }
    }

    /// Create a schema-qualified name.
    #[must_use]
    pub fn qualified(schema: impl Into<String>, name: impl Into<String>) -> Self {
        Self {
            schema: Some(schema.into()),
            name: name.into(),
        }
    }
}

impl fmt::Display for QualifiedName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        display::write_qualified_name(f, self)
    }
}

// ---------------------------------------------------------------------------
// Type name
// ---------------------------------------------------------------------------

/// A column type name as written in DDL (e.g. `VARCHAR(255)`, `INTEGER`).
///
/// SQLite does not enforce column types strictly; they only determine affinity.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TypeName {
    /// The type name tokens joined (e.g. `"VARCHAR"`).
    pub name: String,
    /// Optional first size parameter (e.g. `255` in `VARCHAR(255)`).
    pub arg1: Option<String>,
    /// Optional second size parameter (e.g. `10` in `DECIMAL(10,2)`).
    pub arg2: Option<String>,
    /// The type as written: SQLite's `typetoken` source span (parse.y), from
    /// the first type-name token to the end of the last one, or of the `)`
    /// closing the size arguments, comments and whitespace included. In a
    /// column definition without size arguments a following `GENERATED
    /// ALWAYS` is part of it, as SQLite's grammar reads those keywords as more
    /// type-name words (bd-v41ro); a CAST's type is read from it too
    /// ([`Self::cast_type`], bd-eqzqs). `None` when the parser had no source
    /// text (token streams built by the caller) or the CAST type is empty.
    pub source: Option<String>,
}

/// The type names `sqlite3AddColumn` records as a standard column type
/// (`sqlite3StdType`), reported in this spelling whatever case was written.
const STANDARD_TYPE_NAMES: [&str; 6] = ["ANY", "BLOB", "INT", "INTEGER", "REAL", "TEXT"];

impl TypeName {
    /// The declared type SQLite records for a column of this type
    /// (`sqlite3AddColumn`), which `PRAGMA table_info`, a view's column types
    /// and `sqlite3_column_decltype` report, and whose `sqlite3AffinityType`
    /// is the column's affinity.
    ///
    /// From [`Self::source`]: a trailing `ALWAYS`, then `GENERATED`, is cut
    /// from text of 16 or more bytes; a [standard type](Self::standard_type)
    /// comes back in its canonical upper case; any other text, with one pair
    /// of outer quotes stripped as for the standard-name match, is dequoted
    /// as `sqlite3Dequote` does, so when it starts with a quote only the
    /// quoted part is kept. `None` when the cut leaves nothing: the column
    /// has no declared type. Without a source the structured form stands in.
    #[must_use]
    pub fn declared_type(&self) -> Option<String> {
        let Some(source) = self.source.as_deref() else {
            return Some(self.to_string());
        };
        let text = cut_generated_always(source.as_bytes())?;
        if let Some(standard) = standard_type_of(text) {
            return Some(standard.to_owned());
        }
        let text = if text.len() >= 3 {
            dequote_type_token(text)
        } else {
            text
        };
        Some(String::from_utf8_lossy(&dequote_type_text(text)).into_owned())
    }

    /// The standard column type this type is, as `sqlite3AddColumn` matches
    /// it to set `Column.eCType`: after the `GENERATED ALWAYS` cut, text of 3
    /// or more bytes that, with one pair of outer quotes stripped
    /// (`sqlite3DequoteToken`), is ANY, BLOB, INT, INTEGER, REAL or TEXT in
    /// any case. Only these are a STRICT column's types, and only INTEGER
    /// makes a PRIMARY KEY column the rowid. `"INTEGER"(5)` declares the type
    /// `INTEGER` yet is not the standard type. Without a source: the name,
    /// when there are no size arguments.
    #[must_use]
    pub fn standard_type(&self) -> Option<&'static str> {
        match self.source.as_deref() {
            Some(source) => standard_type_of(cut_generated_always(source.as_bytes())?),
            None if self.arg1.is_none() => STANDARD_TYPE_NAMES
                .into_iter()
                .find(|name| self.name.eq_ignore_ascii_case(name)),
            None => None,
        }
    }

    /// The text a CAST to this type reads its affinity from, SQLite's
    /// `TK_CAST` token (`sqlite3ExprAlloc` with dequote): [`Self::source`] as
    /// written, or, when it starts with a quote, dequoted as `sqlite3Dequote`
    /// does, which keeps only the quoted part (`"x"INT` is `x`). Without a
    /// source, the type-name words. A column's type is read differently:
    /// [`Self::declared_type`]. bd-eqzqs.
    #[must_use]
    pub fn cast_type(&self) -> std::borrow::Cow<'_, str> {
        let Some(source) = self.source.as_deref() else {
            return std::borrow::Cow::Borrowed(&self.name);
        };
        match dequote_type_text(source.as_bytes()) {
            std::borrow::Cow::Borrowed(_) => std::borrow::Cow::Borrowed(source),
            std::borrow::Cow::Owned(bytes) => {
                std::borrow::Cow::Owned(String::from_utf8_lossy(&bytes).into_owned())
            }
        }
    }

    /// The affinity `CAST(x AS <this type>)` converts to: SQLite's
    /// `sqlite3AffinityType` of [`Self::cast_type`], which folds case in
    /// ASCII only and makes an empty type NUMERIC. Every CAST path takes its
    /// affinity from here. bd-eqzqs.
    #[must_use]
    pub fn cast_affinity(&self) -> TypeAffinity {
        TypeAffinity::from_type_name(&self.cast_type())
    }
}

/// `sqlite3AddColumn`'s cut: from typetoken text of 16 or more bytes, a
/// trailing `ALWAYS`, then a `GENERATED` before it, with the spaces before
/// each. `None` when nothing is left.
fn cut_generated_always(mut text: &[u8]) -> Option<&[u8]> {
    if text.len() >= 16 && ends_with_ignore_ascii_case(text, b"always") {
        text = trim_trailing_sql_space(&text[..text.len() - 6]);
        if text.len() >= 9 && ends_with_ignore_ascii_case(text, b"generated") {
            text = trim_trailing_sql_space(&text[..text.len() - 9]);
        }
    }
    (!text.is_empty()).then_some(text)
}

/// The standard type name typetoken text matches, once cut.
fn standard_type_of(text: &[u8]) -> Option<&'static str> {
    if text.len() < 3 {
        return None;
    }
    let text = dequote_type_token(text);
    STANDARD_TYPE_NAMES
        .into_iter()
        .find(|name| text.eq_ignore_ascii_case(name.as_bytes()))
}

const fn is_sql_quote(byte: u8) -> bool {
    matches!(byte, b'"' | b'\'' | b'`' | b'[')
}

fn ends_with_ignore_ascii_case(text: &[u8], suffix: &[u8]) -> bool {
    text.len() >= suffix.len() && text[text.len() - suffix.len()..].eq_ignore_ascii_case(suffix)
}

/// `sqlite3Isspace`: space and `\t` through `\r`.
const fn trim_trailing_sql_space(mut text: &[u8]) -> &[u8] {
    while let [rest @ .., b' ' | b'\t'..=b'\r'] = text {
        text = rest;
    }
    text
}

/// `sqlite3DequoteToken`: drop the first and last byte when the first is a
/// quote and no quote lies between them (the last need not close it).
fn dequote_type_token(text: &[u8]) -> &[u8] {
    match text {
        [first, inner @ .., _]
            if is_sql_quote(*first) && !inner.iter().any(|&b| is_sql_quote(b)) =>
        {
            inner
        }
        _ => text,
    }
}

/// `sqlite3Dequote`: text starting with a quote keeps only the quoted part,
/// a doubled closing quote standing for one; other text is unchanged.
fn dequote_type_text(text: &[u8]) -> std::borrow::Cow<'_, [u8]> {
    let Some((&open, rest)) = text.split_first() else {
        return std::borrow::Cow::Borrowed(text);
    };
    if !is_sql_quote(open) {
        return std::borrow::Cow::Borrowed(text);
    }
    let close = if open == b'[' { b']' } else { open };
    let mut out = Vec::with_capacity(rest.len());
    let mut index = 0;
    while let Some(&byte) = rest.get(index) {
        if byte == close {
            if rest.get(index + 1) != Some(&close) {
                break;
            }
            index += 1;
        }
        out.push(byte);
        index += 1;
    }
    std::borrow::Cow::Owned(out)
}

/// `sqlite3Dequote` on text.
///
/// A text whose first character is a quote (`'`, `"`, `` ` ``, or `[` closed
/// by `]`) becomes the content of that first quoted token, a doubled closing
/// quote standing for one, and whatever follows the token is dropped; any
/// other text is returned unchanged. Stock applies it to the source text that
/// names an unnamed CHECK constraint (bd-n4uh3), so `CHECK ("x" > 0)` fails
/// as `x`.
#[must_use]
pub fn sqlite_dequote(text: &str) -> std::borrow::Cow<'_, str> {
    match dequote_type_text(text.as_bytes()) {
        std::borrow::Cow::Borrowed(_) => std::borrow::Cow::Borrowed(text),
        // Only ASCII quote bytes are removed, so the bytes stay valid UTF-8
        // and the lossy conversion is exact.
        std::borrow::Cow::Owned(bytes) => {
            std::borrow::Cow::Owned(String::from_utf8_lossy(&bytes).into_owned())
        }
    }
}

// ---------------------------------------------------------------------------
// Literals
// ---------------------------------------------------------------------------

/// A literal value in SQL source.
#[derive(Debug, Clone, PartialEq)]
pub enum Literal {
    /// Numeric integer literal.
    Integer(i64),
    /// Numeric float literal.
    Float(f64),
    /// String literal (single-quoted).
    String(String),
    /// Blob literal (`X'...'`).
    Blob(Vec<u8>),
    /// The keyword `NULL`.
    Null,
    /// The keyword `TRUE` (integer 1).
    True,
    /// The keyword `FALSE` (integer 0).
    False,
    /// The keyword `CURRENT_TIME`.
    CurrentTime,
    /// The keyword `CURRENT_DATE`.
    CurrentDate,
    /// The keyword `CURRENT_TIMESTAMP`.
    CurrentTimestamp,
}

// ---------------------------------------------------------------------------
// Column references
// ---------------------------------------------------------------------------

/// A reference to a column, possibly qualified with a table name and, for a
/// three-part `schema.table.column` reference, a leading database/schema name.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ColumnRef {
    /// Optional database/schema qualifier — the leading segment of a
    /// three-part `schema.table.column` reference. `None` for bare and
    /// table-qualified references.
    pub schema: Option<Arc<str>>,
    /// Optional table (or alias) qualifier.
    pub table: Option<Arc<str>>,
    /// Column name.
    pub column: Arc<str>,
}

impl ColumnRef {
    /// Create an unqualified column reference (`column`).
    #[must_use]
    pub fn bare(column: impl Into<Arc<str>>) -> Self {
        Self {
            schema: None,
            table: None,
            column: column.into(),
        }
    }

    /// Create a table-qualified column reference (`table.column`).
    #[must_use]
    pub fn qualified(table: impl Into<Arc<str>>, column: impl Into<Arc<str>>) -> Self {
        Self {
            schema: None,
            table: Some(table.into()),
            column: column.into(),
        }
    }

    /// Create a schema-qualified column reference (`schema.table.column`).
    ///
    /// The leading segment names the database/schema (e.g. `main`, `temp`, or
    /// an attached database alias), matching SQLite's three-part column syntax.
    #[must_use]
    pub fn schema_qualified(
        schema: impl Into<Arc<str>>,
        table: impl Into<Arc<str>>,
        column: impl Into<Arc<str>>,
    ) -> Self {
        Self {
            schema: Some(schema.into()),
            table: Some(table.into()),
            column: column.into(),
        }
    }
}

// ---------------------------------------------------------------------------
// Operators
// ---------------------------------------------------------------------------

/// Binary operators.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum BinaryOp {
    // Arithmetic
    Add,
    Subtract,
    Multiply,
    Divide,
    Modulo,

    // String
    Concat,

    // Comparison
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
    Is,
    IsNot,

    // Logical
    And,
    Or,

    // Bitwise
    BitAnd,
    BitOr,
    ShiftLeft,
    ShiftRight,
}

impl BinaryOp {
    /// The requested truth value for SQLite's postfix IS [NOT] TRUE/FALSE.
    /// COLLATE preserves the literal's identity. Numeric values and folded
    /// expressions still use ordinary IS comparison.
    #[must_use]
    pub fn truth_test(self, rhs: &Expr) -> Option<bool> {
        if !matches!(self, Self::Is | Self::IsNot) {
            return None;
        }
        let mut rhs = rhs;
        while let Expr::Collate { expr, .. } = rhs {
            rhs = expr;
        }
        match rhs {
            Expr::Literal(Literal::True, _) => Some(true),
            Expr::Literal(Literal::False, _) => Some(false),
            _ => None,
        }
    }
}

/// Resolve unquoted `TRUE`/`FALSE` to bare column references in a table-scoped expression.
///
/// Rewrites `Expr::Literal(Literal::True/False)` when the enclosing single-table
/// scope (partial index predicate, expression index key, `CHECK` constraint, or
/// generated column) declares a column named `"true"` or `"false"` (case-insensitive).
///
/// Subqueries are intentionally not descended into because each subquery owns
/// its own lexical scope (and single-table schema expressions forbid them).
#[allow(clippy::too_many_lines)]
pub fn resolve_table_true_false_columns_in_expr(
    expr: &mut Expr,
    has_true: bool,
    has_false: bool,
) -> bool {
    if !has_true && !has_false {
        return false;
    }
    match expr {
        Expr::Literal(Literal::True, span) if has_true => {
            *expr = Expr::Column(ColumnRef::bare("true"), *span);
            true
        }
        Expr::Literal(Literal::False, span) if has_false => {
            *expr = Expr::Column(ColumnRef::bare("false"), *span);
            true
        }
        Expr::BinaryOp { left, right, .. } => {
            let l = resolve_table_true_false_columns_in_expr(left, has_true, has_false);
            let r = resolve_table_true_false_columns_in_expr(right, has_true, has_false);
            l || r
        }
        Expr::UnaryOp { expr: inner, .. }
        | Expr::Cast { expr: inner, .. }
        | Expr::Collate { expr: inner, .. }
        | Expr::IsNull { expr: inner, .. } => {
            resolve_table_true_false_columns_in_expr(inner, has_true, has_false)
        }
        Expr::Between {
            expr: inner,
            low,
            high,
            ..
        } => {
            let a = resolve_table_true_false_columns_in_expr(inner, has_true, has_false);
            let b = resolve_table_true_false_columns_in_expr(low, has_true, has_false);
            let c = resolve_table_true_false_columns_in_expr(high, has_true, has_false);
            a || b || c
        }
        Expr::In {
            expr: inner, set, ..
        } => {
            let mut changed = resolve_table_true_false_columns_in_expr(inner, has_true, has_false);
            if let InSet::List(items) = set {
                for item in items {
                    changed |= resolve_table_true_false_columns_in_expr(item, has_true, has_false);
                }
            }
            changed
        }
        Expr::Like {
            expr: inner,
            pattern,
            escape,
            ..
        } => {
            let mut changed = resolve_table_true_false_columns_in_expr(inner, has_true, has_false);
            changed |= resolve_table_true_false_columns_in_expr(pattern, has_true, has_false);
            if let Some(escape) = escape {
                changed |= resolve_table_true_false_columns_in_expr(escape, has_true, has_false);
            }
            changed
        }
        Expr::Case {
            operand,
            whens,
            else_expr,
            ..
        } => {
            let mut changed = operand.as_deref_mut().is_some_and(|op| {
                resolve_table_true_false_columns_in_expr(op, has_true, has_false)
            });
            for (when, then) in whens {
                changed |= resolve_table_true_false_columns_in_expr(when, has_true, has_false);
                changed |= resolve_table_true_false_columns_in_expr(then, has_true, has_false);
            }
            if let Some(else_expr) = else_expr {
                changed |= resolve_table_true_false_columns_in_expr(else_expr, has_true, has_false);
            }
            changed
        }
        Expr::FunctionCall {
            args,
            order_by,
            filter,
            over,
            ..
        } => {
            let mut changed = false;
            if let FunctionArgs::List(items) = args {
                for item in items {
                    changed |= resolve_table_true_false_columns_in_expr(item, has_true, has_false);
                }
            }
            for term in order_by {
                changed |=
                    resolve_table_true_false_columns_in_expr(&mut term.expr, has_true, has_false);
            }
            if let Some(filter) = filter {
                changed |= resolve_table_true_false_columns_in_expr(filter, has_true, has_false);
            }
            if let Some(over) = over {
                for part in &mut over.partition_by {
                    changed |= resolve_table_true_false_columns_in_expr(part, has_true, has_false);
                }
                for term in &mut over.order_by {
                    changed |= resolve_table_true_false_columns_in_expr(
                        &mut term.expr,
                        has_true,
                        has_false,
                    );
                }
                if let Some(frame) = &mut over.frame {
                    for bound in std::iter::once(&mut frame.start).chain(frame.end.as_mut()) {
                        if let FrameBound::Preceding(e) | FrameBound::Following(e) = bound {
                            changed |=
                                resolve_table_true_false_columns_in_expr(e, has_true, has_false);
                        }
                    }
                }
            }
            changed
        }
        Expr::JsonAccess {
            expr: inner, path, ..
        } => {
            let a = resolve_table_true_false_columns_in_expr(inner, has_true, has_false);
            let b = resolve_table_true_false_columns_in_expr(path, has_true, has_false);
            a || b
        }
        Expr::RowValue(items, _) => {
            let mut changed = false;
            for item in items {
                changed |= resolve_table_true_false_columns_in_expr(item, has_true, has_false);
            }
            changed
        }
        Expr::Raise { message, .. } => message
            .as_deref_mut()
            .is_some_and(|msg| resolve_table_true_false_columns_in_expr(msg, has_true, has_false)),
        Expr::Literal(..)
        | Expr::BoundOuterValue { .. }
        | Expr::Column(..)
        | Expr::Exists { .. }
        | Expr::Subquery(..)
        | Expr::Placeholder(..) => false,
    }
}

impl fmt::Display for BinaryOp {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Add => "+",
            Self::Subtract => "-",
            Self::Multiply => "*",
            Self::Divide => "/",
            Self::Modulo => "%",
            Self::Concat => "||",
            Self::Eq => "=",
            Self::Ne => "!=",
            Self::Lt => "<",
            Self::Le => "<=",
            Self::Gt => ">",
            Self::Ge => ">=",
            Self::Is => "IS",
            Self::IsNot => "IS NOT",
            Self::And => "AND",
            Self::Or => "OR",
            Self::BitAnd => "&",
            Self::BitOr => "|",
            Self::ShiftLeft => "<<",
            Self::ShiftRight => ">>",
        })
    }
}

/// Unary operators.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum UnaryOp {
    /// Unary minus (`-expr`).
    Negate,
    /// Unary plus (`+expr`).
    Plus,
    /// Bitwise NOT (`~expr`).
    BitNot,
    /// Logical NOT (`NOT expr`).
    Not,
}

impl UnaryOp {
    /// SQLite applies a minus sign directly to a numeric token, including
    /// after unary plus. Other operands use arithmetic subtraction from
    /// zero. The distinction is observable for REAL zero (bd-xth2k).
    #[must_use]
    pub fn fold_literal_negation(self, mut operand: &Expr) -> Option<SqliteValue> {
        if self != Self::Negate {
            return None;
        }
        while let Expr::UnaryOp {
            op: Self::Plus,
            expr,
            ..
        } = operand
        {
            operand = expr;
        }
        match operand {
            Expr::Literal(Literal::Float(value), _) => Some(SqliteValue::Float(-value)),
            Expr::Literal(Literal::Integer(value), _) => {
                Some(SqliteValue::Integer(*value).sql_negate())
            }
            _ => None,
        }
    }
}

impl fmt::Display for UnaryOp {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Negate => "-",
            Self::Plus => "+",
            Self::BitNot => "~",
            Self::Not => "NOT",
        })
    }
}

/// LIKE operator variants.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum LikeOp {
    Like,
    Glob,
    Match,
    Regexp,
}

/// JSON access arrow types.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum JsonArrow {
    /// `->` extracts as JSON.
    Arrow,
    /// `->>` extracts as text.
    DoubleArrow,
}

impl JsonArrow {
    /// Return the SQL function name that implements this JSON operator.
    #[must_use]
    pub const fn sql_function_name(self) -> &'static str {
        match self {
            Self::Arrow => "->",
            Self::DoubleArrow => "->>",
        }
    }
}

// ---------------------------------------------------------------------------
// Expressions (§10.3 Expr enum)
// ---------------------------------------------------------------------------

/// Collation metadata retained by a value bound from an outer query.
///
/// This is deliberately tri-state. A physical column with no named collation
/// still has the known [`Self::Binary`] collation and therefore wins SQLite's
/// left-to-right declared-collation precedence. [`Self::Unspecified`] is
/// metadata-neutral and is reserved for synthesized values, such as a `FULL
/// JOIN ... USING` coalesced output, that must not donate a collation.
#[derive(Debug, Clone)]
pub enum BoundCollation {
    /// The synthesized value does not define a comparison collation.
    Unspecified,
    /// The source is known to use SQLite's default `BINARY` collation.
    Binary,
    /// The source uses the named collation.
    Named(String),
}

impl BoundCollation {
    /// Convert schema-level declared metadata into a bound-value collation.
    ///
    /// A missing schema declaration means the physical column is known to use
    /// `BINARY`; it does not mean that the bound expression is metadata-neutral.
    #[must_use]
    pub fn from_declared_name(name: Option<String>) -> Self {
        match name {
            Some(name) if name.eq_ignore_ascii_case("BINARY") => Self::Binary,
            Some(name) => Self::Named(name),
            None => Self::Binary,
        }
    }

    /// Return the collation name donated to comparison resolution.
    ///
    /// [`Self::Unspecified`] returns `None`; both other states return a known
    /// collation, including `BINARY`.
    #[must_use]
    pub fn as_name(&self) -> Option<&str> {
        match self {
            Self::Unspecified => None,
            Self::Binary => Some("BINARY"),
            Self::Named(name) => Some(name),
        }
    }
}

impl From<Option<String>> for BoundCollation {
    fn from(name: Option<String>) -> Self {
        Self::from_declared_name(name)
    }
}

impl PartialEq for BoundCollation {
    fn eq(&self, other: &Self) -> bool {
        match (self.as_name(), other.as_name()) {
            (None, None) => true,
            (Some(left), Some(right)) => left.eq_ignore_ascii_case(right),
            (None, Some(_)) | (Some(_), None) => false,
        }
    }
}

impl Eq for BoundCollation {}

/// An expression node in the AST.
///
/// Every variant carries a [`Span`] for source-location tracking. The Expr
/// enum covers all expression forms in the SQLite SQL dialect.
#[derive(Debug)]
pub enum Expr {
    /// A literal constant.
    Literal(Literal, Span),

    /// An outer-query value bound into a correlated expression.
    ///
    /// This is an internal execution node rather than parser output. It keeps
    /// the source expression's comparison metadata after the runtime value has
    /// been substituted. `affinity: None` denotes no declared affinity.
    #[doc(hidden)]
    BoundOuterValue {
        /// Runtime value copied from the outer row.
        value: SqliteValue,
        /// Collation metadata inherited from the source expression.
        collation: BoundCollation,
        /// Declared source affinity, when one exists.
        affinity: Option<TypeAffinity>,
        /// Source span of the outer-column reference being replaced.
        span: Span,
    },

    /// A column reference (possibly table-qualified).
    Column(ColumnRef, Span),

    /// A binary operation: `left op right`.
    BinaryOp {
        left: Box<Self>,
        op: BinaryOp,
        right: Box<Self>,
        span: Span,
    },

    /// A unary operation: `op expr`.
    UnaryOp {
        op: UnaryOp,
        expr: Box<Self>,
        span: Span,
    },

    /// `expr [NOT] BETWEEN low AND high`.
    Between {
        expr: Box<Self>,
        low: Box<Self>,
        high: Box<Self>,
        not: bool,
        span: Span,
    },

    /// `expr [NOT] IN (...)`.
    In {
        expr: Box<Self>,
        set: InSet,
        not: bool,
        span: Span,
    },

    /// `expr [NOT] LIKE/GLOB/MATCH/REGEXP pattern [ESCAPE escape]`.
    Like {
        expr: Box<Self>,
        pattern: Box<Self>,
        escape: Option<Box<Self>>,
        op: LikeOp,
        not: bool,
        span: Span,
    },

    /// `CASE [operand] WHEN ... THEN ... [ELSE ...] END`.
    Case {
        operand: Option<Box<Self>>,
        whens: Vec<(Self, Self)>,
        else_expr: Option<Box<Self>>,
        span: Span,
    },

    /// `CAST(expr AS type_name)`.
    Cast {
        expr: Box<Self>,
        type_name: TypeName,
        span: Span,
    },

    /// `[NOT] EXISTS (subquery)`.
    Exists {
        subquery: Box<SelectStatement>,
        not: bool,
        span: Span,
    },

    /// A scalar subquery: `(SELECT ...)`.
    Subquery(Box<SelectStatement>, Span),

    /// A function call, optionally with DISTINCT, FILTER, and window spec.
    FunctionCall {
        name: String,
        args: FunctionArgs,
        distinct: bool,
        /// In-aggregate ORDER BY (SQLite 3.44+), e.g. `group_concat(x ORDER BY y)`.
        order_by: Vec<OrderingTerm>,
        filter: Option<Box<Self>>,
        over: Option<WindowSpec>,
        span: Span,
    },

    /// `expr COLLATE collation_name`.
    Collate {
        expr: Box<Self>,
        collation: String,
        span: Span,
    },

    /// `expr IS [NOT] NULL` / `expr ISNULL` / `expr NOTNULL`.
    IsNull {
        expr: Box<Self>,
        not: bool,
        span: Span,
    },

    /// `RAISE(action, message)` — used inside trigger bodies.
    Raise {
        action: RaiseAction,
        message: Option<Box<Self>>,
        span: Span,
    },

    /// `expr -> path` or `expr ->> path` (JSON access).
    JsonAccess {
        expr: Box<Self>,
        path: Box<Self>,
        arrow: JsonArrow,
        span: Span,
    },

    /// A row value `(a, b, c)` for multi-column comparisons (SQLite 3.15+).
    RowValue(Vec<Self>, Span),

    /// A bind parameter (`?`, `?NNN`, `:name`, `@name`, `$name`).
    Placeholder(PlaceholderType, Span),
}

impl Expr {
    /// Return the span of this expression node.
    #[must_use]
    pub const fn span(&self) -> Span {
        match self {
            Self::Literal(_, s)
            | Self::Column(_, s)
            | Self::Subquery(_, s)
            | Self::RowValue(_, s)
            | Self::Placeholder(_, s) => *s,
            Self::BoundOuterValue { span, .. }
            | Self::BinaryOp { span, .. }
            | Self::UnaryOp { span, .. }
            | Self::Between { span, .. }
            | Self::In { span, .. }
            | Self::Like { span, .. }
            | Self::Case { span, .. }
            | Self::Cast { span, .. }
            | Self::Exists { span, .. }
            | Self::FunctionCall { span, .. }
            | Self::Collate { span, .. }
            | Self::IsNull { span, .. }
            | Self::Raise { span, .. }
            | Self::JsonAccess { span, .. } => *span,
        }
    }
}

/// Span-ignoring, SQL-semantics-aware structural equality for expressions.
///
/// Two expressions are equal if they have the same structure and all semantic
/// fields match, regardless of their source-location [`Span`] values.  This is
/// essential for partial-index predicate matching and expression-index lookup,
/// where the same logical expression is parsed from different source texts.
///
/// SQL identifiers and function names are case-insensitive, so comparisons of
/// `FunctionCall::name` and `Collate::collation` use
/// `eq_ignore_ascii_case` rather than byte-exact equality.  Column and table
/// names in [`ColumnRef`] are compared via the derived `PartialEq` on that
/// struct, which is currently case-sensitive — this is a known limitation but
/// a safe default because mixed-case column references are rare in practice
/// and would only cause a missed optimisation (silent scan fallback), never a
/// wrong result.
impl Clone for Expr {
    fn clone(&self) -> Self {
        iterative_ast::clone_expr(self)
    }
}

impl PartialEq for Expr {
    fn eq(&self, other: &Self) -> bool {
        iterative_ast::eq_expr(self, other)
    }
}

/// The set of values for an IN expression.
#[derive(Debug, Clone, PartialEq)]
pub enum InSet {
    /// `IN (expr, expr, ...)`
    List(Vec<Expr>),
    /// `IN (SELECT ...)`
    Subquery(Box<SelectStatement>),
    /// `IN table_name` — shorthand for `IN (SELECT * FROM table_name)`.
    Table(QualifiedName),
}

/// Function argument list.
#[derive(Debug, Clone, PartialEq)]
pub enum FunctionArgs {
    /// `func(*)` — used for `COUNT(*)`.
    Star,
    /// `func(arg1, arg2, ...)` or `func()`.
    List(Vec<Expr>),
}

/// A borrowed view of SQL function arguments.
///
/// [`Self::Pair`] exposes the operands of [`Expr::JsonAccess`] as function
/// arguments without allocating or changing the parser's owned AST shape.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum SqlFunctionArgsRef<'a> {
    /// `func(*)` — distinct from an empty argument list even though its arity is zero.
    Star,
    /// A contiguous argument list borrowed from [`FunctionArgs::List`].
    List(&'a [Expr]),
    /// Two non-contiguous arguments, used by the JSON access operators.
    Pair(&'a Expr, &'a Expr),
}

impl<'a> SqlFunctionArgsRef<'a> {
    /// Return the number of expressions supplied to the function.
    ///
    /// `func(*)` has zero expression arguments. Use [`Self::is_star`] when the
    /// distinction between `Star` and an empty `List` matters.
    #[must_use]
    pub const fn len(self) -> usize {
        match self {
            Self::Star => 0,
            Self::List(args) => args.len(),
            Self::Pair(_, _) => 2,
        }
    }

    /// Return whether there are no expression arguments.
    #[must_use]
    pub const fn is_empty(self) -> bool {
        self.len() == 0
    }

    /// Return the registry-compatible signed arity, saturating at `i32::MAX`.
    #[must_use]
    pub fn arity_i32(self) -> i32 {
        i32::try_from(self.len()).unwrap_or(i32::MAX)
    }

    /// Return whether these arguments represent `func(*)`.
    #[must_use]
    pub const fn is_star(self) -> bool {
        matches!(self, Self::Star)
    }

    /// Borrow the argument at `index`, if one exists.
    #[must_use]
    pub fn get(self, index: usize) -> Option<&'a Expr> {
        match self {
            Self::List(args) => args.get(index),
            Self::Pair(first, _) if index == 0 => Some(first),
            Self::Pair(_, second) if index == 1 => Some(second),
            Self::Star | Self::Pair(_, _) => None,
        }
    }

    /// Borrow the first argument, if one exists.
    #[must_use]
    pub fn first(self) -> Option<&'a Expr> {
        self.get(0)
    }

    /// Iterate over the argument expressions without allocating.
    pub fn iter(self) -> impl DoubleEndedIterator<Item = &'a Expr> + ExactSizeIterator + Clone {
        SqlFunctionArgsIter {
            args: self,
            indices: 0..self.len(),
        }
    }

    /// Return the underlying contiguous list, when this view is a list.
    ///
    /// `Star` and `Pair` return `None`; callers that only need traversal should
    /// use [`Self::iter`].
    #[must_use]
    pub const fn as_list(self) -> Option<&'a [Expr]> {
        match self {
            Self::List(args) => Some(args),
            Self::Star | Self::Pair(_, _) => None,
        }
    }

    /// Materialize this borrowed view as the parser's owned argument type.
    #[must_use]
    pub fn to_owned(self) -> FunctionArgs {
        match self {
            Self::Star => FunctionArgs::Star,
            Self::List(args) => FunctionArgs::List(args.to_vec()),
            Self::Pair(first, second) => FunctionArgs::List(vec![first.clone(), second.clone()]),
        }
    }
}

#[derive(Debug, Clone)]
struct SqlFunctionArgsIter<'a> {
    args: SqlFunctionArgsRef<'a>,
    indices: std::ops::Range<usize>,
}

impl<'a> Iterator for SqlFunctionArgsIter<'a> {
    type Item = &'a Expr;

    fn next(&mut self) -> Option<Self::Item> {
        self.indices.next().and_then(|index| self.args.get(index))
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.indices.size_hint()
    }
}

impl DoubleEndedIterator for SqlFunctionArgsIter<'_> {
    fn next_back(&mut self) -> Option<Self::Item> {
        self.indices
            .next_back()
            .and_then(|index| self.args.get(index))
    }
}

impl ExactSizeIterator for SqlFunctionArgsIter<'_> {
    fn len(&self) -> usize {
        self.indices.len()
    }
}

impl std::iter::FusedIterator for SqlFunctionArgsIter<'_> {}

/// A borrowed semantic view of an expression that invokes a SQL function.
///
/// This view normalizes ordinary [`Expr::FunctionCall`] nodes and JSON access
/// operators while retaining the metadata that applies only to explicit
/// function-call syntax.
#[derive(Debug, Clone, Copy)]
pub struct SqlFunctionCallRef<'a> {
    /// Function name used for registry lookup.
    pub name: &'a str,
    /// Borrowed function arguments.
    pub args: SqlFunctionArgsRef<'a>,
    /// Whether the explicit call uses `DISTINCT`.
    pub distinct: bool,
    /// In-aggregate `ORDER BY` terms.
    pub order_by: &'a [OrderingTerm],
    /// Optional aggregate filter expression.
    pub filter: Option<&'a Expr>,
    /// Optional window specification.
    pub over: Option<&'a WindowSpec>,
}

impl Expr {
    /// Whether `test` holds for one of this expression's direct operands,
    /// tried in text order, leaving its subqueries out.
    pub fn any_operand<'s>(&'s self, mut test: impl FnMut(&'s Self) -> bool) -> bool {
        match self {
            Self::BinaryOp { left, right, .. } => test(left) || test(right),
            Self::UnaryOp { expr, .. }
            | Self::Cast { expr, .. }
            | Self::Collate { expr, .. }
            | Self::IsNull { expr, .. } => test(expr),
            Self::Between {
                expr, low, high, ..
            } => test(expr) || test(low) || test(high),
            Self::In { expr, set, .. } => {
                test(expr) || matches!(set, InSet::List(values) if values.iter().any(&mut test))
            }
            Self::Like {
                expr,
                pattern,
                escape,
                ..
            } => test(expr) || test(pattern) || escape.as_deref().is_some_and(&mut test),
            Self::Case {
                operand,
                whens,
                else_expr,
                ..
            } => {
                operand.as_deref().is_some_and(&mut test)
                    || whens.iter().any(|(when, then)| test(when) || test(then))
                    || else_expr.as_deref().is_some_and(&mut test)
            }
            Self::FunctionCall {
                args,
                order_by,
                filter,
                ..
            } => {
                matches!(args, FunctionArgs::List(exprs) if exprs.iter().any(&mut test))
                    || order_by.iter().any(|term| test(&term.expr))
                    || filter.as_deref().is_some_and(&mut test)
            }
            Self::JsonAccess { expr, path, .. } => test(expr) || test(path),
            Self::RowValue(values, _) => values.iter().any(test),
            Self::Raise { message, .. } => message.as_deref().is_some_and(test),
            Self::Exists { .. }
            | Self::Subquery(..)
            | Self::BoundOuterValue { .. }
            | Self::Literal(..)
            | Self::Column(..)
            | Self::Placeholder(..) => false,
        }
    }

    /// Applies `visit` to each of this expression's direct operands, the same
    /// operands [`Self::any_operand`] tests, leaving its subqueries out.
    pub fn for_each_operand_mut<'s>(&'s mut self, mut visit: impl FnMut(&'s mut Self)) {
        match self {
            Self::BinaryOp { left, right, .. } => {
                visit(left);
                visit(right);
            }
            Self::UnaryOp { expr, .. }
            | Self::Cast { expr, .. }
            | Self::Collate { expr, .. }
            | Self::IsNull { expr, .. } => visit(expr),
            Self::Between {
                expr, low, high, ..
            } => {
                visit(expr);
                visit(low);
                visit(high);
            }
            Self::In { expr, set, .. } => {
                visit(expr);
                if let InSet::List(values) = set {
                    values.iter_mut().for_each(visit);
                }
            }
            Self::Like {
                expr,
                pattern,
                escape,
                ..
            } => {
                visit(expr);
                visit(pattern);
                if let Some(escape) = escape {
                    visit(escape);
                }
            }
            Self::Case {
                operand,
                whens,
                else_expr,
                ..
            } => {
                if let Some(operand) = operand {
                    visit(operand);
                }
                for (when, then) in whens {
                    visit(when);
                    visit(then);
                }
                if let Some(else_expr) = else_expr {
                    visit(else_expr);
                }
            }
            Self::FunctionCall {
                args,
                order_by,
                filter,
                ..
            } => {
                if let FunctionArgs::List(exprs) = args {
                    exprs.iter_mut().for_each(&mut visit);
                }
                for term in order_by {
                    visit(&mut term.expr);
                }
                if let Some(filter) = filter {
                    visit(filter);
                }
            }
            Self::JsonAccess { expr, path, .. } => {
                visit(expr);
                visit(path);
            }
            Self::RowValue(values, _) => values.iter_mut().for_each(visit),
            Self::Raise { message, .. } => {
                if let Some(message) = message {
                    visit(message);
                }
            }
            Self::Exists { .. }
            | Self::Subquery(..)
            | Self::BoundOuterValue { .. }
            | Self::Literal(..)
            | Self::Column(..)
            | Self::Placeholder(..) => {}
        }
    }

    /// Whether this expression contains a `RAISE(...)` outside its subqueries.
    #[must_use]
    pub fn contains_raise(&self) -> bool {
        iterative_ast::expr_contains_raise(self)
    }

    /// Whether this expression contains a scalar, EXISTS, or IN subquery.
    ///
    /// A bare `IN table` names an implicit subquery. Subqueries eliminated by
    /// constant-false AND expressions or empty IN lists do not contribute.
    /// Unlike a correlation check, this includes uncorrelated subqueries:
    /// boolean value evaluation can skip either kind when its other operand
    /// determines the result (SQLite's `EP_Subquery` / `exprEvalRhsFirst`).
    #[must_use]
    pub fn contains_subquery(&self) -> bool {
        iterative_ast::expr_contains_subquery(self)
    }

    /// Whether coding this expression as a value codes a `RAISE(...)`: one
    /// outside its subqueries that no `AND` / `OR` simplification drops
    /// ([`Self::simplified_and_or`]). Stock refuses such an expression outside
    /// a trigger program.
    #[must_use]
    pub fn codes_raise(&self) -> bool {
        iterative_ast::expr_codes_raise(self)
    }

    /// The operands SQLite codes when it codes this expression as a value, in
    /// the order it codes them, subqueries left out: an `AND` / `OR` codes
    /// only what [`Self::simplified_and_or`] keeps; a `LIKE`, `GLOB`, `MATCH`
    /// or `REGEXP` codes its pattern before its operand, as the
    /// `like(pattern, expr[, escape])` call it stands for does; and a
    /// function codes its arguments, not its `FILTER` or `ORDER BY` terms.
    #[must_use]
    pub fn coded_operands(&self) -> Vec<&Self> {
        match self {
            Self::BinaryOp {
                op: BinaryOp::And | BinaryOp::Or,
                ..
            } if !std::ptr::eq(self.simplified_and_or(), self) => {
                vec![self.simplified_and_or()]
            }
            Self::Like {
                expr,
                pattern,
                escape,
                ..
            } => [&**pattern, &**expr]
                .into_iter()
                .chain(escape.as_deref())
                .collect(),
            Self::FunctionCall { args, .. } => match args {
                FunctionArgs::List(exprs) => exprs.iter().collect(),
                FunctionArgs::Star => Vec::new(),
            },
            _ => {
                let mut operands = Vec::new();
                self.any_operand(|operand| {
                    operands.push(operand);
                    false
                });
                operands
            }
        }
    }

    /// The part of an `AND` / `OR` tree that SQLite codes, after it drops the
    /// operands a `TRUE` / `FALSE` literal makes irrelevant
    /// (`sqlite3ExprSimplifiedAndOr`): `x AND 0` is `0`, `x AND 1` is `x`,
    /// `1 OR x` is `1`, `0 OR x` is `x`, children first. Any other expression,
    /// or an `AND` / `OR` with nothing to drop, is returned as it is.
    #[must_use]
    pub fn simplified_and_or(&self) -> &Self {
        iterative_ast::expr_simplified_and_or(self)
    }

    /// The first column this expression names, in text order, outside its
    /// subqueries and outside an `AND` the parser replaces with `0`
    /// ([`Self::and_folds_to_zero`]), whose names SQLite never resolves:
    /// `(0 AND nosuch) AND abs(1)` names no column.
    #[must_use]
    pub fn first_column_ref(&self) -> Option<&ColumnRef> {
        let mut pending = vec![self];
        while let Some(expr) = pending.pop() {
            if let Self::Column(column, _) = expr {
                return Some(column);
            }
            if expr.and_folds_to_zero() {
                continue;
            }
            // Operands come in text order; the first is popped first.
            let first = pending.len();
            expr.any_operand(|operand| {
                pending.push(operand);
                false
            });
            pending[first..].reverse();
        }
        None
    }

    /// Whether SQLite takes this condition to be true only of rows in which
    /// the expression that `is_operand` recognizes is not NULL.
    ///
    /// That is how it proves that an index `WHERE x IS NOT NULL` holds every
    /// row a query asks for (`exprImpliesNotNull` of 3.54.1). It goes by the
    /// operators that make NULL of NULL, and by no others: `length(x) = 1`
    /// proves nothing about `x`. An `OR` proves something only if SQLite makes
    /// a list of it, so each side must be an equality of `x`.
    #[must_use]
    pub fn is_true_only_if_not_null(&self, is_operand: impl Fn(&Self) -> bool) -> bool {
        let is_or = |expr: &Self| {
            matches!(
                expr,
                Self::BinaryOp {
                    op: BinaryOp::Or,
                    ..
                }
            )
        };
        if is_or(self) {
            let mut sides = vec![self];
            while let Some(side) = sides.pop() {
                match side {
                    Self::BinaryOp { left, right, .. } if is_or(side) => {
                        sides.extend([&**left, &**right]);
                    }
                    Self::BinaryOp {
                        left,
                        op: BinaryOp::Eq,
                        right,
                        ..
                    } if is_operand(left) || is_operand(right) => {}
                    _ => return false,
                }
            }
            return true;
        }
        // Each expression with whether it may be false: the condition itself
        // must be true, an operand of a comparison only not NULL.
        let mut pending = vec![(self, false)];
        while let Some((expr, may_be_false)) = pending.pop() {
            if is_operand(expr) {
                return true;
            }
            match expr {
                Self::BinaryOp {
                    left, op, right, ..
                } => match op {
                    BinaryOp::Eq
                    | BinaryOp::Ne
                    | BinaryOp::Lt
                    | BinaryOp::Le
                    | BinaryOp::Gt
                    | BinaryOp::Ge
                    | BinaryOp::Add
                    | BinaryOp::Subtract
                    | BinaryOp::BitOr
                    | BinaryOp::ShiftLeft
                    | BinaryOp::ShiftRight
                    | BinaryOp::Concat => pending.extend([(&**left, true), (&**right, true)]),
                    BinaryOp::Multiply | BinaryOp::Divide | BinaryOp::Modulo | BinaryOp::BitAnd => {
                        pending.extend([(&**left, may_be_false), (&**right, may_be_false)]);
                    }
                    BinaryOp::Is if !may_be_false && op.truth_test(right).is_some() => {
                        pending.push((left, true));
                    }
                    _ => {}
                },
                Self::UnaryOp { op, expr, .. } => pending.push((
                    expr,
                    may_be_false || matches!(op, UnaryOp::Not | UnaryOp::BitNot),
                )),
                Self::Collate { expr, .. } => pending.push((expr, may_be_false)),
                Self::Between {
                    expr,
                    low,
                    high,
                    not: false,
                    ..
                } if !may_be_false => {
                    pending.extend([(&**expr, true), (&**low, true), (&**high, true)]);
                }
                // A list that turns out empty compares nothing: `NULL IN ()`
                // is false and `NULL NOT IN ()` true.
                Self::In { expr, set, not, .. } => {
                    let compares = match set {
                        InSet::List(values) => !values.is_empty(),
                        InSet::Subquery(_) | InSet::Table(_) => !may_be_false && !not,
                    };
                    if compares {
                        pending.push((expr, true));
                    }
                }
                Self::IsNull {
                    expr, not: true, ..
                } if !may_be_false && is_operand(expr) => return true,
                _ => {}
            }
        }
        false
    }

    /// Marks the ON expression of a `LEFT`, `RIGHT` or `FULL` join the way
    /// SQLite's `sqlite3SetJoinExpr` marks it `EP_OuterON`: every operand and
    /// list element, not a subquery's body. `ExprAlwaysTrue` /
    /// `ExprAlwaysFalse` reject a marked literal, so no literal decides an
    /// `AND` / `OR` there, and in `t LEFT JOIN u ON json_extract(t.b, '$.a')
    /// OR 1` the call runs. Each `TRUE` / `FALSE` operand of an `AND` / `OR`
    /// becomes `+literal`: the same value, kept by [`Self::simplified_and_or`]
    /// like any other operand. An `AND` that the parser folds to `0` before
    /// the mark ([`Self::and_folds_to_zero`]) becomes that `0` first, as in
    /// SQLite's tree.
    pub fn mark_outer_join_on(&mut self) {
        let mut pending = vec![self];
        while let Some(expr) = pending.pop() {
            if expr.and_folds_to_zero() {
                *expr = Self::Literal(Literal::Integer(0), expr.span());
                continue;
            }
            if let Self::BinaryOp {
                left,
                op: BinaryOp::And | BinaryOp::Or,
                right,
                ..
            } = &mut *expr
            {
                for operand in [left, right] {
                    let span = operand.span();
                    let literal = if operand.and_folds_to_zero() {
                        Self::Literal(Literal::Integer(0), span)
                    } else if operand.is_true_literal() || operand.is_false_literal() {
                        std::mem::replace(&mut **operand, Self::Literal(Literal::Null, span))
                    } else {
                        continue;
                    };
                    **operand = Self::UnaryOp {
                        op: UnaryOp::Plus,
                        expr: Box::new(literal),
                        span,
                    };
                }
            }
            expr.for_each_operand_mut(|operand| pending.push(operand));
        }
    }

    /// `TRUE`, or an integer literal SQLite marks always-true: nonzero and
    /// within 32 bits (`EP_IsTrue`). `2.5`, `'1'`, `-1` (a negation) and
    /// `4294967296` are not.
    #[must_use]
    pub fn is_true_literal(&self) -> bool {
        match self {
            Self::Literal(Literal::True, _) => true,
            Self::Literal(Literal::Integer(value), _) => {
                *value != 0 && i32::try_from(*value).is_ok()
            }
            _ => false,
        }
    }

    /// `FALSE`, or the integer literal `0` (`EP_IsFalse`). `0.0`, `'0'` and
    /// `NULL` are not.
    #[must_use]
    pub const fn is_false_literal(&self) -> bool {
        matches!(self, Self::Literal(Literal::False | Literal::Integer(0), _))
    }

    /// Whether SQLite's parser replaces this `AND` with the integer `0`
    /// (`sqlite3ExprAnd`): one operand is the integer literal `0` (or an `AND`
    /// that folded already, children first) and neither operand calls a
    /// function. This happens before a WHERE clause is split into its AND
    /// terms, so unlike [`Self::simplified_and_or`] it decides whether a
    /// WHERE term is coded at all. `FALSE` does not fold here: the parser has
    /// not made it a literal yet.
    #[must_use]
    pub fn and_folds_to_zero(&self) -> bool {
        iterative_ast::expr_and_folds_to_zero(self)
    }

    /// Whether this expression calls a function outside its subqueries, as
    /// SQLite's `EP_HasFunc` marks it: a function call, `LIKE` / `GLOB` /
    /// `REGEXP` / `MATCH`, `->` / `->>`, or `CURRENT_TIME` / `CURRENT_DATE` /
    /// `CURRENT_TIMESTAMP`, each of which SQLite's parser builds as a function.
    #[must_use]
    pub fn calls_function(&self) -> bool {
        iterative_ast::expr_calls_function(self)
    }

    /// View this expression as a semantic SQL function call, when applicable.
    ///
    /// JSON access operators are exposed as two-argument calls named `->` or
    /// `->>`. This does not alter their parser AST representation or display.
    #[must_use]
    pub fn as_sql_function_call(&self) -> Option<SqlFunctionCallRef<'_>> {
        match self {
            Self::FunctionCall {
                name,
                args,
                distinct,
                order_by,
                filter,
                over,
                ..
            } => Some(SqlFunctionCallRef {
                name,
                args: match args {
                    FunctionArgs::Star => SqlFunctionArgsRef::Star,
                    FunctionArgs::List(args) => SqlFunctionArgsRef::List(args),
                },
                distinct: *distinct,
                order_by,
                filter: filter.as_deref(),
                over: over.as_ref(),
            }),
            Self::JsonAccess {
                expr, path, arrow, ..
            } => Some(SqlFunctionCallRef {
                name: arrow.sql_function_name(),
                args: SqlFunctionArgsRef::Pair(expr, path),
                distinct: false,
                order_by: &[],
                filter: None,
                over: None,
            }),
            _ => None,
        }
    }
}

/// Bind parameter types.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum PlaceholderType {
    /// `?` — anonymous positional.
    Anonymous,
    /// `?NNN` — numbered positional.
    Numbered(u32),
    /// `:name` — colon-prefixed named parameter.
    ColonNamed(String),
    /// `@name` — at-prefixed named parameter.
    AtNamed(String),
    /// `$name` — dollar-prefixed named parameter.
    DollarNamed(String),
    /// `#name` — hash-prefixed named parameter.
    HashNamed(String),
}

/// RAISE action for trigger bodies.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum RaiseAction {
    Ignore,
    Rollback,
    Abort,
    Fail,
}

// ---------------------------------------------------------------------------
// Window specifications
// ---------------------------------------------------------------------------

/// How a window specification refers to a named window.
///
/// SQLite assigns different semantics to a bare `OVER name` reference and a
/// leading base name inside `OVER (name ...)` or `WINDOW child AS (name ...)`.
/// The former selects the named definition directly, while the latter derives
/// a new window and is therefore subject to clause-override restrictions.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum WindowReference {
    /// A bare `OVER name` reference.
    Direct(String),
    /// A base name inside a parenthesized window specification.
    Base(String),
}

impl WindowReference {
    /// Return the referenced window name.
    #[must_use]
    pub fn name(&self) -> &str {
        match self {
            Self::Direct(name) | Self::Base(name) => name,
        }
    }
}

/// Window specification for window functions.
#[derive(Debug, Clone, PartialEq)]
pub struct WindowSpec {
    /// Optional direct or derived reference to a named window.
    pub window_ref: Option<WindowReference>,
    /// PARTITION BY expressions.
    pub partition_by: Vec<Expr>,
    /// ORDER BY terms within the window.
    pub order_by: Vec<OrderingTerm>,
    /// Frame specification.
    pub frame: Option<FrameSpec>,
}

/// Window frame specification.
#[derive(Debug, Clone, PartialEq)]
pub struct FrameSpec {
    /// Frame type: ROWS, RANGE, or GROUPS.
    pub frame_type: FrameType,
    /// Frame start bound.
    pub start: FrameBound,
    /// Frame end bound (None means current row for BETWEEN-less syntax).
    pub end: Option<FrameBound>,
    /// EXCLUDE clause.
    pub exclude: Option<FrameExclude>,
}

/// Window frame type.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum FrameType {
    Rows,
    Range,
    Groups,
}

/// Window frame boundary.
#[derive(Debug, Clone, PartialEq)]
pub enum FrameBound {
    /// `UNBOUNDED PRECEDING`.
    UnboundedPreceding,
    /// `expr PRECEDING`.
    Preceding(Box<Expr>),
    /// `CURRENT ROW`.
    CurrentRow,
    /// `expr FOLLOWING`.
    Following(Box<Expr>),
    /// `UNBOUNDED FOLLOWING`.
    UnboundedFollowing,
}

/// Window frame EXCLUDE clause.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum FrameExclude {
    NoOthers,
    CurrentRow,
    Group,
    Ties,
}

// ---------------------------------------------------------------------------
// SELECT statement
// ---------------------------------------------------------------------------

/// A full SELECT statement, including WITH, ORDER BY, and LIMIT.
#[derive(Debug)]
pub struct SelectStatement {
    /// Optional common table expressions.
    pub with: Option<WithClause>,
    /// The SELECT body (core + compound operators).
    pub body: SelectBody,
    /// ORDER BY clause.
    pub order_by: Vec<OrderingTerm>,
    /// LIMIT clause.
    pub limit: Option<LimitClause>,
}

impl Clone for SelectStatement {
    fn clone(&self) -> Self {
        iterative_ast::clone_select(self)
    }
}

impl PartialEq for SelectStatement {
    fn eq(&self, other: &Self) -> bool {
        iterative_ast::eq_select(self, other)
    }
}

/// WITH clause for common table expressions.
#[derive(Debug, Clone, PartialEq)]
pub struct WithClause {
    /// Whether this is `WITH RECURSIVE`.
    pub recursive: bool,
    /// The CTE definitions.
    pub ctes: Vec<Cte>,
}

/// A single Common Table Expression definition.
#[derive(Debug, Clone, PartialEq)]
pub struct Cte {
    /// CTE name.
    pub name: String,
    /// Optional column name list.
    pub columns: Vec<String>,
    /// Materialization hint.
    pub materialized: Option<CteMaterialized>,
    /// The CTE body query.
    pub query: SelectStatement,
}

/// CTE materialization hint.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CteMaterialized {
    Materialized,
    NotMaterialized,
}

impl WithClause {
    /// SQLite treats the `RECURSIVE` keyword as optional: a CTE whose body
    /// references its own name as a table source is recursive whether or not
    /// `RECURSIVE` was written. Promote `recursive` to `true` in that case so the
    /// recursive-CTE machinery engages for `WITH cte AS (... FROM cte ...)`.
    pub fn normalize_recursive(&mut self) {
        if !self.recursive && self.ctes.iter().any(Cte::is_self_referential) {
            self.recursive = true;
        }
    }
}

impl Cte {
    /// Whether this CTE's body references its own name as a top-level table
    /// source — i.e. it is a recursive CTE. Nested subqueries are deliberately
    /// not inspected: SQLite requires the recursive self-reference at the top
    /// level of the recursive term's FROM clause.
    #[must_use]
    pub fn is_self_referential(&self) -> bool {
        select_references_table(&self.query, &self.name)
    }
}

fn select_references_table(select: &SelectStatement, name: &str) -> bool {
    std::iter::once(&select.body.select)
        .chain(select.body.compounds.iter().map(|(_, core)| core))
        .any(|core| select_core_references_table(core, name))
}

fn select_core_references_table(core: &SelectCore, name: &str) -> bool {
    match core {
        SelectCore::Select {
            from: Some(from), ..
        } => from_references_table(from, name),
        SelectCore::Select { from: None, .. } | SelectCore::Values(_) => false,
    }
}

fn from_references_table(from: &FromClause, name: &str) -> bool {
    table_source_references_table(&from.source, name)
        || from
            .joins
            .iter()
            .any(|join| table_source_references_table(&join.table, name))
}

fn table_source_references_table(source: &TableOrSubquery, name: &str) -> bool {
    match source {
        TableOrSubquery::Table {
            name: qualified, ..
        } => qualified.schema.is_none() && qualified.name.eq_ignore_ascii_case(name),
        TableOrSubquery::ParenJoin(inner) => from_references_table(inner, name),
        TableOrSubquery::Subquery { .. } | TableOrSubquery::TableFunction { .. } => false,
    }
}

/// The body of a SELECT: one or more SELECT cores connected by compound ops.
#[derive(Debug)]
pub struct SelectBody {
    /// The first SELECT core.
    pub select: SelectCore,
    /// Zero or more compound operations (UNION, INTERSECT, EXCEPT).
    pub compounds: Vec<(CompoundOp, SelectCore)>,
}

impl Clone for SelectBody {
    fn clone(&self) -> Self {
        iterative_ast::clone_select_body(self)
    }
}

impl PartialEq for SelectBody {
    fn eq(&self, other: &Self) -> bool {
        iterative_ast::eq_select_body(self, other)
    }
}

impl Drop for SelectBody {
    fn drop(&mut self) {
        iterative_ast::drop_select_body(self);
    }
}

/// Compound SELECT operators.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CompoundOp {
    Union,
    UnionAll,
    Intersect,
    Except,
}

/// How SQLite will execute a syntactic `VALUES` clause.
///
/// SQLite may implement the rows as a coroutine or lower some rows through a
/// `UNION ALL` path. That choice determines which row donates comparison
/// affinity and collation metadata. Parsing records the first row forced onto
/// the `UNION ALL` path; execution later freezes the concrete donor after
/// consulting the active function registry, keeping the parse record.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ValuesRepresentation {
    /// Donor selection has not yet consulted the active function registry.
    Deferred {
        /// First row at which a previously parsed `WITH` clause forces the
        /// `UNION ALL` representation, or `None` when no such row was seen.
        force_union_all_from: Option<usize>,
    },
    /// Donor selection has been resolved for one execution or preparation.
    Frozen {
        /// Row donating comparison metadata, or `None` for an empty
        /// programmatically constructed clause.
        donor_row: Option<usize>,
        /// The parse record, unchanged: a walk of the tree the parser built
        /// (stock's trigger DbFixer, bd-zwopm) needs it after a CREATE
        /// statement froze the clause by the schema-parse rule.
        force_union_all_from: Option<usize>,
    },
}

/// Rows and representation metadata for a first-class `VALUES` clause.
///
/// The outer row collection is private so a frozen donor index cannot be
/// invalidated by inserting or removing rows. Expressions and columns remain
/// mutable through the slice-based accessors because those rewrites preserve
/// row identity.
#[derive(Debug, Clone, PartialEq)]
pub struct ValuesClause {
    rows: Vec<Vec<Expr>>,
    representation: ValuesRepresentation,
}

impl ValuesClause {
    /// Construct a deferred clause that has not observed a preceding `WITH`.
    #[must_use]
    pub fn new(rows: Vec<Vec<Expr>>) -> Self {
        Self::parsed(rows, None)
    }

    /// Construct a deferred clause with parser-derived representation state.
    ///
    /// # Panics
    ///
    /// Panics if `force_union_all_from` does not identify a row in `rows`.
    #[must_use]
    pub fn parsed(rows: Vec<Vec<Expr>>, force_union_all_from: Option<usize>) -> Self {
        assert!(
            force_union_all_from.is_none_or(|index| index < rows.len()),
            "forced VALUES row must be present"
        );
        Self {
            rows,
            representation: ValuesRepresentation::Deferred {
                force_union_all_from,
            },
        }
    }

    /// Return the current representation state.
    #[must_use]
    pub const fn representation(&self) -> ValuesRepresentation {
        self.representation
    }

    /// Return the first parser-forced `UNION ALL` row, deferred or frozen.
    #[must_use]
    pub const fn force_union_all_from(&self) -> Option<usize> {
        match self.representation {
            ValuesRepresentation::Deferred {
                force_union_all_from,
            }
            | ValuesRepresentation::Frozen {
                force_union_all_from,
                ..
            } => force_union_all_from,
        }
    }

    /// Return whether donor selection has been frozen.
    #[must_use]
    pub const fn is_frozen(&self) -> bool {
        matches!(self.representation, ValuesRepresentation::Frozen { .. })
    }

    /// Freeze the row that donates comparison affinity and collation metadata.
    ///
    /// # Panics
    ///
    /// Panics when called on an already-frozen clause, when a donor index is
    /// outside `rows`, or when donor presence does not match row presence.
    pub fn freeze_donor_row(&mut self, donor_row: Option<usize>) {
        assert!(!self.is_frozen(), "VALUES donor is already frozen");
        assert_eq!(
            donor_row.is_some(),
            !self.rows.is_empty(),
            "non-empty VALUES clauses require a donor row"
        );
        assert!(
            donor_row.is_none_or(|index| index < self.rows.len()),
            "VALUES donor row must be present"
        );
        self.representation = ValuesRepresentation::Frozen {
            donor_row,
            force_union_all_from: self.force_union_all_from(),
        };
    }

    /// Return the frozen donor row index, if one exists.
    #[must_use]
    pub const fn donor_row_index(&self) -> Option<usize> {
        match self.representation {
            ValuesRepresentation::Frozen { donor_row, .. } => donor_row,
            ValuesRepresentation::Deferred { .. } => None,
        }
    }

    /// Return the frozen donor row, if one exists.
    #[must_use]
    pub fn donor_row(&self) -> Option<&[Expr]> {
        self.donor_row_index()
            .and_then(|index| self.rows.get(index))
            .map(Vec::as_slice)
    }

    /// Borrow all rows without permitting the outer collection to be resized.
    #[must_use]
    pub fn rows(&self) -> &[Vec<Expr>] {
        &self.rows
    }

    /// Iterate over mutable row contents without exposing whole-row replacement.
    pub fn iter_mut(&mut self) -> impl DoubleEndedIterator<Item = &mut [Expr]> + ExactSizeIterator {
        self.rows.iter_mut().map(Vec::as_mut_slice)
    }

    /// Consume the wrapper and return its rows.
    #[must_use]
    pub fn into_rows(self) -> Vec<Vec<Expr>> {
        self.rows
    }

    /// Replace rows while retaining representation metadata and row identity.
    ///
    /// # Panics
    ///
    /// Panics if the replacement changes the number of rows.
    pub fn replace_rows_preserving_representation(&mut self, rows: Vec<Vec<Expr>>) {
        assert_eq!(
            self.rows.len(),
            rows.len(),
            "VALUES rewrites must preserve row identity"
        );
        self.rows = rows;
    }
}

impl Default for ValuesClause {
    fn default() -> Self {
        Self::new(Vec::new())
    }
}

impl From<Vec<Vec<Expr>>> for ValuesClause {
    fn from(rows: Vec<Vec<Expr>>) -> Self {
        Self::new(rows)
    }
}

impl std::ops::Deref for ValuesClause {
    type Target = [Vec<Expr>];

    fn deref(&self) -> &Self::Target {
        self.rows()
    }
}

impl<'a> IntoIterator for &'a ValuesClause {
    type Item = &'a Vec<Expr>;
    type IntoIter = std::slice::Iter<'a, Vec<Expr>>;

    fn into_iter(self) -> Self::IntoIter {
        self.rows.iter()
    }
}

/// A single SELECT core or VALUES clause.
#[derive(Debug, Clone, PartialEq)]
#[allow(clippy::large_enum_variant)]
pub enum SelectCore {
    /// `SELECT [DISTINCT|ALL] columns FROM ... WHERE ... GROUP BY ... HAVING ... WINDOW ...`
    Select {
        distinct: Distinctness,
        columns: Vec<ResultColumn>,
        from: Option<FromClause>,
        where_clause: Option<Box<Expr>>,
        group_by: Vec<Expr>,
        having: Option<Box<Expr>>,
        windows: Vec<WindowDef>,
    },
    /// `VALUES (row), (row), ...` — first-class in SQLite.
    Values(ValuesClause),
}

/// DISTINCT / ALL modifier on SELECT.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum Distinctness {
    #[default]
    All,
    Distinct,
}

/// A single column in the SELECT result list.
#[derive(Debug, Clone, PartialEq)]
#[allow(clippy::large_enum_variant)]
pub enum ResultColumn {
    /// `*` — all columns from all tables.
    Star,
    /// `table.*` — all columns from a specific table.
    TableStar(QualifiedName),
    /// `expr [AS alias]`.
    Expr { expr: Expr, alias: Option<String> },
}

/// The FROM clause.
#[derive(Debug)]
pub struct FromClause {
    /// The table sources joined together.
    pub source: TableOrSubquery,
    /// JOIN clauses.
    pub joins: Vec<JoinClause>,
}

impl Clone for FromClause {
    fn clone(&self) -> Self {
        iterative_ast::clone_from(self)
    }
}

impl PartialEq for FromClause {
    fn eq(&self, other: &Self) -> bool {
        iterative_ast::eq_from(self, other)
    }
}

// ---------------------------------------------------------------------------
// Time-travel (SQL:2011 temporal queries)
// ---------------------------------------------------------------------------

/// Target for a `FOR SYSTEM_TIME AS OF` clause.
///
/// This is the AST-level representation — decoupled from the MVCC
/// `TimeTravelTarget` in `fsqlite-mvcc`. Conversion happens in the
/// integration layer (`fsqlite-core`).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum TimeTravelTarget {
    /// `FOR SYSTEM_TIME AS OF COMMITSEQ <n>` — pinned to a commit sequence number.
    CommitSequence(u64),
    /// `FOR SYSTEM_TIME AS OF '<iso8601>'` — resolved to a commit sequence later.
    Timestamp(String),
}

/// A `FOR SYSTEM_TIME AS OF ...` clause attached to a table reference.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct TimeTravelClause {
    pub target: TimeTravelTarget,
}

/// A table source in a FROM clause.
#[derive(Debug, Clone, PartialEq)]
pub enum TableOrSubquery {
    /// A named table: `[schema.]table [AS alias] [INDEXED BY idx | NOT INDEXED] [FOR SYSTEM_TIME AS OF ...]`.
    Table {
        name: QualifiedName,
        alias: Option<String>,
        index_hint: Option<IndexHint>,
        time_travel: Option<TimeTravelClause>,
    },
    /// A subquery: `(SELECT ...) [AS alias]`.
    Subquery {
        query: Box<SelectStatement>,
        alias: Option<String>,
    },
    /// A table-valued function call: `[schema.]func(args) [AS alias]`.
    TableFunction {
        schema: Option<String>,
        name: String,
        args: Vec<Expr>,
        alias: Option<String>,
    },
    /// Parenthesized join: `(table JOIN table ...)`.
    ParenJoin(Box<FromClause>),
}

/// Index hint on a FROM table reference.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum IndexHint {
    /// `INDEXED BY index_name`.
    IndexedBy(String),
    /// `NOT INDEXED`.
    NotIndexed,
}

/// A JOIN clause.
#[derive(Debug, Clone, PartialEq)]
pub struct JoinClause {
    /// Join type (INNER, LEFT, CROSS, NATURAL, etc.).
    pub join_type: JoinType,
    /// The right-hand table source.
    pub table: TableOrSubquery,
    /// Join constraint (ON or USING).
    pub constraint: Option<JoinConstraint>,
    /// `USING` column names consumed as hidden table-valued-function arguments
    /// (`xBestIndex` `omit = 1`). Name resolution still observes them in
    /// `constraint`, while join executors skip their equality checks.
    pub omitted_using: Vec<String>,
}

/// Join type modifiers.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct JoinType {
    /// Whether this is a NATURAL join.
    pub natural: bool,
    /// The join kind.
    pub kind: JoinKind,
}

/// The kind of join.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum JoinKind {
    /// Explicit `CROSS JOIN` (prevents join reordering, SQLite's `JT_CROSS`).
    Cross,
    /// `,`, `JOIN`, or `INNER JOIN` (reorderable, SQLite's `JT_INNER`).
    Inner,
    /// `LEFT [OUTER] JOIN`.
    Left,
    /// `RIGHT [OUTER] JOIN` (SQLite 3.39+).
    Right,
    /// `FULL [OUTER] JOIN` (SQLite 3.39+).
    Full,
}

/// Join constraint: ON expression or USING column list.
#[derive(Debug, Clone, PartialEq)]
pub enum JoinConstraint {
    On(Expr),
    Using(Vec<String>),
}

/// Named window definition in the WINDOW clause.
#[derive(Debug, Clone, PartialEq)]
pub struct WindowDef {
    /// Window name.
    pub name: String,
    /// Window specification.
    pub spec: WindowSpec,
}

/// ORDER BY term.
#[derive(Debug, Clone, PartialEq)]
pub struct OrderingTerm {
    /// The expression to order by.
    pub expr: Expr,
    /// Sort direction.
    pub direction: Option<SortDirection>,
    /// NULLS FIRST or NULLS LAST.
    pub nulls: Option<NullsOrder>,
}

/// Sort direction.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SortDirection {
    Asc,
    Desc,
}

/// NULLS ordering.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum NullsOrder {
    First,
    Last,
}

/// LIMIT clause: `LIMIT expr [OFFSET expr]` or `LIMIT expr, expr`.
#[derive(Debug, Clone, PartialEq)]
pub struct LimitClause {
    pub limit: Expr,
    pub offset: Option<Expr>,
}

impl LimitClause {
    /// Was the OFFSET written first, as in `LIMIT offset, count`?
    #[must_use]
    pub fn offset_first(&self) -> bool {
        self.offset.as_ref().is_some_and(|offset| {
            let span = offset.span();
            span != Span::ZERO && span.end <= self.limit.span().start
        })
    }

    /// Bind placeholders in their original SQL order, before either operand
    /// is rewritten. Synthetic clauses without spans use LIMIT then OFFSET.
    pub fn expressions_in_sql_order_mut(&mut self) -> impl Iterator<Item = &mut Expr> {
        let offset_first = self.offset_first();
        let (first, second) = match self.offset.as_mut() {
            Some(offset) if offset_first => (offset, Some(&mut self.limit)),
            offset => (&mut self.limit, offset),
        };
        std::iter::once(first).chain(second)
    }
}

// ---------------------------------------------------------------------------
// INSERT statement
// ---------------------------------------------------------------------------

/// An INSERT statement.
#[derive(Debug, Clone, PartialEq)]
pub struct InsertStatement {
    /// Optional WITH clause.
    pub with: Option<WithClause>,
    /// INSERT or REPLACE or INSERT OR conflict_action.
    pub or_conflict: Option<ConflictAction>,
    /// Target table name.
    pub table: QualifiedName,
    /// Optional alias for the target table.
    pub alias: Option<String>,
    /// Optional column name list.
    pub columns: Vec<String>,
    /// The source of values.
    pub source: InsertSource,
    /// ON CONFLICT (upsert) clauses.
    pub upsert: Vec<UpsertClause>,
    /// RETURNING clause.
    pub returning: Vec<ResultColumn>,
}

/// Source of values for INSERT.
#[derive(Debug, Clone, PartialEq)]
pub enum InsertSource {
    /// `VALUES (row), (row), ...`
    Values(Vec<Vec<Expr>>),
    /// `SELECT ...`
    Select(Box<SelectStatement>),
    /// `DEFAULT VALUES`
    DefaultValues,
}

/// Conflict resolution action.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ConflictAction {
    Rollback,
    Abort,
    Fail,
    Ignore,
    Replace,
}

/// An ON CONFLICT (upsert) clause.
#[derive(Debug, Clone, PartialEq)]
pub struct UpsertClause {
    /// Conflict target columns.
    pub target: Option<UpsertTarget>,
    /// The DO action.
    pub action: UpsertAction,
}

/// Upsert conflict target.
#[derive(Debug, Clone, PartialEq)]
pub struct UpsertTarget {
    /// Indexed columns.
    pub columns: Vec<IndexedColumn>,
    /// Optional WHERE clause for partial index matching.
    pub where_clause: Option<Expr>,
}

/// Upsert action: DO NOTHING or DO UPDATE SET ...
#[derive(Debug, Clone, PartialEq)]
pub enum UpsertAction {
    Nothing,
    Update {
        assignments: Vec<Assignment>,
        where_clause: Option<Box<Expr>>,
    },
}

// ---------------------------------------------------------------------------
// UPDATE statement
// ---------------------------------------------------------------------------

/// An UPDATE statement.
#[derive(Debug, Clone, PartialEq)]
pub struct UpdateStatement {
    /// Optional WITH clause.
    pub with: Option<WithClause>,
    /// UPDATE OR conflict_action.
    pub or_conflict: Option<ConflictAction>,
    /// Target table.
    pub table: QualifiedTableRef,
    /// SET assignments.
    pub assignments: Vec<Assignment>,
    /// Optional FROM clause (SQLite 3.33+).
    pub from: Option<FromClause>,
    /// WHERE clause.
    pub where_clause: Option<Expr>,
    /// RETURNING clause.
    pub returning: Vec<ResultColumn>,
    /// ORDER BY (only with LIMIT).
    pub order_by: Vec<OrderingTerm>,
    /// LIMIT clause.
    pub limit: Option<LimitClause>,
}

/// A SET assignment: `column = expr` or `(col1, col2) = expr`.
#[derive(Debug, Clone, PartialEq)]
pub struct Assignment {
    /// Target column(s).
    pub target: AssignmentTarget,
    /// Value expression.
    pub value: Expr,
}

/// Left-hand side of an assignment.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AssignmentTarget {
    /// Single column name.
    Column(String),
    /// Column name list: `(col1, col2, ...)`.
    ColumnList(Vec<String>),
}

/// A table reference with optional alias and index hint (for UPDATE/DELETE).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QualifiedTableRef {
    pub name: QualifiedName,
    pub alias: Option<String>,
    pub index_hint: Option<IndexHint>,
    pub time_travel: Option<TimeTravelClause>,
}

// ---------------------------------------------------------------------------
// DELETE statement
// ---------------------------------------------------------------------------

/// A DELETE statement.
#[derive(Debug, Clone, PartialEq)]
pub struct DeleteStatement {
    /// Optional WITH clause.
    pub with: Option<WithClause>,
    /// Target table.
    pub table: QualifiedTableRef,
    /// WHERE clause.
    pub where_clause: Option<Expr>,
    /// RETURNING clause.
    pub returning: Vec<ResultColumn>,
    /// ORDER BY (only with LIMIT).
    pub order_by: Vec<OrderingTerm>,
    /// LIMIT clause.
    pub limit: Option<LimitClause>,
}

// ---------------------------------------------------------------------------
// DDL: CREATE TABLE
// ---------------------------------------------------------------------------

/// A CREATE TABLE statement.
#[derive(Debug, Clone, PartialEq)]
#[allow(clippy::struct_excessive_bools)]
pub struct CreateTableStatement {
    /// `IF NOT EXISTS` flag.
    pub if_not_exists: bool,
    /// `CREATE TEMP TABLE`.
    pub temporary: bool,
    /// Table name.
    pub name: QualifiedName,
    /// Table definition body.
    pub body: CreateTableBody,
    /// `WITHOUT ROWID` flag.
    pub without_rowid: bool,
    /// `STRICT` flag (SQLite 3.37+).
    pub strict: bool,
}

/// The body of a CREATE TABLE.
#[derive(Debug, Clone, PartialEq)]
pub enum CreateTableBody {
    /// Column and constraint definitions.
    Columns {
        columns: Vec<ColumnDef>,
        constraints: Vec<TableConstraint>,
    },
    /// `AS SELECT ...`
    AsSelect(Box<SelectStatement>),
}

/// A column definition.
#[derive(Debug, Clone, PartialEq)]
pub struct ColumnDef {
    /// Column name.
    pub name: String,
    /// Optional type name.
    pub type_name: Option<TypeName>,
    /// Column constraints.
    pub constraints: Vec<ColumnConstraint>,
}

/// A constraint on a single column.
#[derive(Debug, Clone, PartialEq)]
pub struct ColumnConstraint {
    /// Optional constraint name.
    pub name: Option<String>,
    /// The constraint kind.
    pub kind: ColumnConstraintKind,
}

/// Column constraint variants.
#[derive(Debug, Clone, PartialEq)]
pub enum ColumnConstraintKind {
    PrimaryKey {
        direction: Option<SortDirection>,
        conflict: Option<ConflictAction>,
        autoincrement: bool,
    },
    NotNull {
        conflict: Option<ConflictAction>,
    },
    Null,
    Unique {
        conflict: Option<ConflictAction>,
    },
    Check(Expr),
    Default(DefaultValue),
    Collate(String),
    ForeignKey(ForeignKeyClause),
    Generated {
        expr: Expr,
        storage: Option<GeneratedStorage>,
    },
}

/// Default value for a column.
#[derive(Debug, Clone, PartialEq)]
pub enum DefaultValue {
    Expr(Expr),
    /// Parenthesized expression: `DEFAULT (expr)`.
    ParenExpr(Expr),
}

/// Generated column storage type.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum GeneratedStorage {
    Stored,
    Virtual,
}

/// A table-level constraint.
#[derive(Debug, Clone, PartialEq)]
pub struct TableConstraint {
    /// Optional constraint name.
    pub name: Option<String>,
    /// The constraint kind.
    pub kind: TableConstraintKind,
}

/// Table constraint variants.
#[derive(Debug, Clone, PartialEq)]
pub enum TableConstraintKind {
    PrimaryKey {
        columns: Vec<IndexedColumn>,
        conflict: Option<ConflictAction>,
        /// `PRIMARY KEY (a AUTOINCREMENT)`: SQLite's grammar takes the keyword
        /// after the column list (DB Browser for SQLite writes this form).
        autoincrement: bool,
    },
    Unique {
        columns: Vec<IndexedColumn>,
        conflict: Option<ConflictAction>,
    },
    Check(Expr),
    ForeignKey {
        columns: Vec<String>,
        clause: ForeignKeyClause,
    },
}

/// An indexed column specification (for PRIMARY KEY, UNIQUE, CREATE INDEX).
#[derive(Debug, Clone, PartialEq)]
pub struct IndexedColumn {
    /// The column expression (usually just a column name).
    pub expr: Expr,
    /// Optional collation.
    pub collation: Option<String>,
    /// Optional sort direction.
    pub direction: Option<SortDirection>,
}

/// A REFERENCES clause for foreign keys.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ForeignKeyClause {
    /// Referenced table.
    pub table: String,
    /// Referenced columns (empty = implicit rowid).
    pub columns: Vec<String>,
    /// ON DELETE / ON UPDATE actions.
    pub actions: Vec<ForeignKeyAction>,
    /// DEFERRABLE clause.
    pub deferrable: Option<Deferrable>,
}

/// Foreign key ON DELETE/UPDATE action.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ForeignKeyAction {
    pub trigger: ForeignKeyTrigger,
    pub action: ForeignKeyActionType,
}

/// When the foreign key action fires.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ForeignKeyTrigger {
    OnDelete,
    OnUpdate,
}

/// Foreign key action type.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ForeignKeyActionType {
    SetNull,
    SetDefault,
    Cascade,
    Restrict,
    NoAction,
}

/// Deferrable constraint specification.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Deferrable {
    pub not: bool,
    pub initially: Option<DeferrableInitially>,
}

/// INITIALLY DEFERRED or INITIALLY IMMEDIATE.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum DeferrableInitially {
    Deferred,
    Immediate,
}

// ---------------------------------------------------------------------------
// DDL: CREATE INDEX
// ---------------------------------------------------------------------------

/// A CREATE INDEX statement.
#[derive(Debug, Clone, PartialEq)]
pub struct CreateIndexStatement {
    /// `CREATE UNIQUE INDEX`.
    pub unique: bool,
    /// `IF NOT EXISTS` flag.
    pub if_not_exists: bool,
    /// Index name.
    pub name: QualifiedName,
    /// Table the index is on.
    pub table: String,
    /// Indexed columns.
    pub columns: Vec<IndexedColumn>,
    /// Optional partial index WHERE clause.
    pub where_clause: Option<Expr>,
}

// ---------------------------------------------------------------------------
// DDL: CREATE VIEW
// ---------------------------------------------------------------------------

/// A CREATE VIEW statement.
#[derive(Debug, Clone, PartialEq)]
pub struct CreateViewStatement {
    /// `IF NOT EXISTS` flag.
    pub if_not_exists: bool,
    /// `CREATE TEMP VIEW`.
    pub temporary: bool,
    /// View name.
    pub name: QualifiedName,
    /// Optional column name list.
    pub columns: Vec<String>,
    /// The view's SELECT query.
    pub query: SelectStatement,
}

// ---------------------------------------------------------------------------
// DDL: CREATE TRIGGER
// ---------------------------------------------------------------------------

/// A CREATE TRIGGER statement.
#[derive(Debug, Clone, PartialEq)]
pub struct CreateTriggerStatement {
    /// `IF NOT EXISTS` flag.
    pub if_not_exists: bool,
    /// `CREATE TEMP TRIGGER`.
    pub temporary: bool,
    /// Trigger name.
    pub name: QualifiedName,
    /// When the trigger fires.
    pub timing: TriggerTiming,
    /// What event triggers it.
    pub event: TriggerEvent,
    /// Optional schema qualifier on the target table (`ON schema.table`, bd-3j81a).
    pub table_schema: Option<String>,
    /// Table the trigger is on.
    pub table: String,
    /// `FOR EACH ROW` (SQLite only supports row-level triggers).
    pub for_each_row: bool,
    /// Optional WHEN condition.
    pub when: Option<Expr>,
    /// Trigger body statements.
    pub body: Vec<Statement>,
}

/// Trigger timing: BEFORE, AFTER, or INSTEAD OF.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum TriggerTiming {
    Before,
    After,
    InsteadOf,
}

/// Trigger event: INSERT, DELETE, or UPDATE [OF columns].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TriggerEvent {
    Insert,
    Delete,
    Update(Vec<String>),
}

// ---------------------------------------------------------------------------
// DDL: CREATE VIRTUAL TABLE
// ---------------------------------------------------------------------------

/// A CREATE VIRTUAL TABLE statement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CreateVirtualTableStatement {
    /// `IF NOT EXISTS` flag.
    pub if_not_exists: bool,
    /// Table name.
    pub name: QualifiedName,
    /// Module name (e.g. `fts5`, `rtree`).
    pub module: String,
    /// Module arguments (opaque strings).
    pub args: Vec<String>,
}

// ---------------------------------------------------------------------------
// DDL: DROP
// ---------------------------------------------------------------------------

/// A DROP statement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DropStatement {
    /// What kind of object to drop.
    pub object_type: DropObjectType,
    /// `IF EXISTS` flag.
    pub if_exists: bool,
    /// Object name.
    pub name: QualifiedName,
}

/// DROP target type.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum DropObjectType {
    Table,
    View,
    Index,
    Trigger,
}

// ---------------------------------------------------------------------------
// DDL: ALTER TABLE
// ---------------------------------------------------------------------------

/// An ALTER TABLE statement.
#[derive(Debug, Clone, PartialEq)]
pub struct AlterTableStatement {
    /// Table name.
    pub table: QualifiedName,
    /// The alteration to perform.
    pub action: AlterTableAction,
}

/// ALTER TABLE action variants.
#[derive(Debug, Clone, PartialEq)]
pub enum AlterTableAction {
    /// `RENAME TO new_name`.
    RenameTo(String),
    /// `RENAME COLUMN old TO new`.
    RenameColumn { old: String, new: String },
    /// `ADD COLUMN column_def`.
    AddColumn(ColumnDef),
    /// `DROP COLUMN column_name`.
    DropColumn(String),
}

// ---------------------------------------------------------------------------
// Transaction control
// ---------------------------------------------------------------------------

/// A BEGIN statement.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct BeginStatement {
    /// Transaction mode.
    pub mode: Option<TransactionMode>,
}

/// Transaction mode for BEGIN.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum TransactionMode {
    Deferred,
    Immediate,
    Exclusive,
    /// FrankenSQLite extension: MVCC concurrent writer mode with Snapshot Isolation.
    Concurrent,
}

/// A ROLLBACK statement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RollbackStatement {
    /// Optional savepoint name to roll back to.
    pub to_savepoint: Option<String>,
}

// ---------------------------------------------------------------------------
// ATTACH / DETACH
// ---------------------------------------------------------------------------

/// An ATTACH statement.
#[derive(Debug, Clone, PartialEq)]
pub struct AttachStatement {
    /// The database file expression.
    pub expr: Expr,
    /// The schema name, which is an expression as well. A name alone, here and
    /// in DETACH, stands for its text and is a string literal.
    pub schema: Expr,
}

// ---------------------------------------------------------------------------
// PRAGMA
// ---------------------------------------------------------------------------

/// A PRAGMA statement.
#[derive(Debug, Clone, PartialEq)]
pub struct PragmaStatement {
    /// Pragma name (possibly schema-qualified).
    pub name: QualifiedName,
    /// Pragma value or call argument.
    pub value: Option<PragmaValue>,
}

/// PRAGMA value form.
#[derive(Debug, Clone, PartialEq)]
pub enum PragmaValue {
    /// `PRAGMA name = value`.
    Assign(Expr),
    /// `PRAGMA name(value)`.
    Call(Expr),
}

// ---------------------------------------------------------------------------
// VACUUM
// ---------------------------------------------------------------------------

/// A VACUUM statement.
#[derive(Debug, Clone, PartialEq)]
pub struct VacuumStatement {
    /// Optional schema name.
    pub schema: Option<String>,
    /// Optional INTO filename.
    pub into: Option<Expr>,
}

// ---------------------------------------------------------------------------
// Name resolution types (§10.4)
// ---------------------------------------------------------------------------

/// A resolved column reference after name resolution.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedColumn {
    /// Index of the table in the FROM clause (0-based).
    pub table_idx: usize,
    /// Column index within that table's schema (0-based).
    pub column_idx: usize,
    /// The table name or alias this resolved to.
    pub table_name: String,
    /// The column name.
    pub column_name: String,
}

/// A table schema entry used during name resolution.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableSchema {
    /// The table name as it appears in the schema.
    pub name: String,
    /// The alias bound in the FROM clause (if any).
    pub alias: Option<String>,
    /// Column names in order.
    pub columns: Vec<String>,
}

impl TableSchema {
    /// The effective name for lookup (alias if present, else table name).
    #[must_use]
    pub fn effective_name(&self) -> &str {
        self.alias.as_deref().unwrap_or(&self.name)
    }
}

/// Errors during name resolution.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ResolveError {
    /// No such table in the FROM clause.
    NoSuchTable { name: String, span: Span },
    /// No such column in the referenced table.
    NoSuchColumn {
        table: String,
        column: String,
        span: Span,
    },
    /// Ambiguous unqualified column reference matches multiple tables.
    AmbiguousColumn {
        column: String,
        candidates: Vec<String>,
        span: Span,
    },
    /// Unqualified column name not found in any table in scope.
    ColumnNotFound { column: String, span: Span },
    /// Correlated subquery references an outer table that doesn't exist.
    NoOuterTable { name: String, span: Span },
}

impl fmt::Display for ResolveError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NoSuchTable { name, span } => {
                write!(f, "no such table: {name} at {span}")
            }
            Self::NoSuchColumn {
                table,
                column,
                span,
            } => {
                write!(f, "no such column: {table}.{column} at {span}")
            }
            Self::AmbiguousColumn {
                column,
                candidates,
                span,
            } => {
                write!(
                    f,
                    "ambiguous column name: {column} (candidates: {}) at {span}",
                    candidates.join(", ")
                )
            }
            Self::ColumnNotFound { column, span } => {
                write!(f, "no such column: {column} at {span}")
            }
            Self::NoOuterTable { name, span } => {
                write!(f, "no such table in outer scope: {name} at {span}")
            }
        }
    }
}

impl std::error::Error for ResolveError {}

/// A scope for name resolution, supporting nested subquery scopes.
#[derive(Debug, Clone)]
pub struct ResolverScope {
    /// Tables available in this scope.
    pub tables: Vec<TableSchema>,
    /// Parent scope (for correlated subquery resolution).
    pub parent: Option<Box<Self>>,
}

impl ResolverScope {
    /// Create a new root scope with the given table schemas.
    #[must_use]
    pub fn new(tables: Vec<TableSchema>) -> Self {
        Self {
            tables,
            parent: None,
        }
    }

    /// Create a child scope for a subquery, with this scope as the parent.
    #[must_use]
    pub fn child(self, tables: Vec<TableSchema>) -> Self {
        Self {
            tables,
            parent: Some(Box::new(self)),
        }
    }

    /// Resolve a possibly-qualified column reference.
    ///
    /// For qualified refs (`t.col`): find table `t` in scope, then verify `col`.
    /// For unqualified refs (`col`): search all tables; error if ambiguous.
    /// If not found in this scope, search parent scopes (correlated subquery).
    pub fn resolve(&self, col: &ColumnRef, span: Span) -> Result<ResolvedColumn, ResolveError> {
        match &col.table {
            Some(table_name) => self.resolve_qualified(table_name, &col.column, span),
            None => self.resolve_unqualified(&col.column, span),
        }
    }

    fn resolve_qualified(
        &self,
        table_name: &str,
        column: &str,
        span: Span,
    ) -> Result<ResolvedColumn, ResolveError> {
        for (idx, table) in self.tables.iter().enumerate() {
            if table.effective_name().eq_ignore_ascii_case(table_name) {
                return match table
                    .columns
                    .iter()
                    .position(|c| c.eq_ignore_ascii_case(column))
                {
                    Some(col_idx) => Ok(ResolvedColumn {
                        table_idx: idx,
                        column_idx: col_idx,
                        table_name: table.effective_name().to_owned(),
                        column_name: table.columns[col_idx].clone(),
                    }),
                    None => Err(ResolveError::NoSuchColumn {
                        table: table_name.to_owned(),
                        column: column.to_owned(),
                        span,
                    }),
                };
            }
        }

        // Try parent scope (correlated subquery).
        if let Some(ref parent) = self.parent {
            return parent.resolve_qualified(table_name, column, span);
        }

        Err(ResolveError::NoSuchTable {
            name: table_name.to_owned(),
            span,
        })
    }

    fn resolve_unqualified(
        &self,
        column: &str,
        span: Span,
    ) -> Result<ResolvedColumn, ResolveError> {
        let mut found: Option<ResolvedColumn> = None;
        let mut candidates = Vec::new();

        for (idx, table) in self.tables.iter().enumerate() {
            if let Some(col_idx) = table
                .columns
                .iter()
                .position(|c| c.eq_ignore_ascii_case(column))
            {
                candidates.push(table.effective_name().to_owned());
                found = Some(ResolvedColumn {
                    table_idx: idx,
                    column_idx: col_idx,
                    table_name: table.effective_name().to_owned(),
                    column_name: table.columns[col_idx].clone(),
                });
            }
        }

        match candidates.len() {
            0 => {
                // Try parent scope (correlated subquery).
                if let Some(ref parent) = self.parent {
                    return parent.resolve_unqualified(column, span);
                }
                Err(ResolveError::ColumnNotFound {
                    column: column.to_owned(),
                    span,
                })
            }
            1 => found.ok_or_else(|| ResolveError::ColumnNotFound {
                column: column.to_owned(),
                span,
            }),
            _ => Err(ResolveError::AmbiguousColumn {
                column: column.to_owned(),
                candidates,
                span,
            }),
        }
    }

    /// Expand `SELECT *` to explicit column references.
    ///
    /// Returns a list of `(table_name, column_name)` pairs in order.
    #[must_use]
    pub fn expand_star(&self) -> Vec<(String, String)> {
        let mut result = Vec::new();
        for table in &self.tables {
            for col in &table.columns {
                result.push((table.effective_name().to_owned(), col.clone()));
            }
        }
        result
    }

    /// Expand `table.*` to explicit column references.
    pub fn expand_table_star(
        &self,
        table_name: &str,
        span: Span,
    ) -> Result<Vec<(String, String)>, ResolveError> {
        for table in &self.tables {
            if table.effective_name().eq_ignore_ascii_case(table_name) {
                return Ok(table
                    .columns
                    .iter()
                    .map(|c| (table.effective_name().to_owned(), c.clone()))
                    .collect());
            }
        }
        Err(ResolveError::NoSuchTable {
            name: table_name.to_owned(),
            span,
        })
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    /// bd-n4uh3: `sqlite3Dequote` keeps only the first quoted token of a
    /// quote-led text; any other text is returned borrowed and unchanged.
    #[test]
    fn test_sqlite_dequote_keeps_first_quoted_token() {
        assert_eq!(sqlite_dequote("\"x\" > 0"), "x");
        assert_eq!(sqlite_dequote("'a' <> x"), "a");
        assert_eq!(sqlite_dequote("[x] > 0 AND x < 9"), "x");
        assert_eq!(sqlite_dequote("`x` > 0"), "x");
        assert_eq!(sqlite_dequote("\"x\"\"y\" IS NULL"), "x\"y");
        assert_eq!(sqlite_dequote("[a]]b] = 1"), "a]b");
        assert_eq!(sqlite_dequote("'\u{e9}t\u{e9}' = x"), "\u{e9}t\u{e9}");
        assert_eq!(sqlite_dequote("\"uu\".a > 0"), "uu");
        for unchanged in ["x > 0", "(x) > 0", "x > 0 AND 'q' <> x", "X'00' = x", ""] {
            assert!(
                matches!(sqlite_dequote(unchanged), std::borrow::Cow::Borrowed(text) if text == unchanged),
                "{unchanged:?} must come back unchanged"
            );
        }
    }

    // --- AST construction tests (§10.3) ---

    #[test]
    fn test_ast_statement_variants_dml() {
        let _ = Statement::Select(SelectStatement {
            with: None,
            body: SelectBody {
                select: SelectCore::Values(
                    vec![vec![Expr::Literal(Literal::Integer(1), Span::ZERO)]].into(),
                ),
                compounds: vec![],
            },
            order_by: vec![],
            limit: None,
        });

        let _ = Statement::Insert(InsertStatement {
            with: None,
            or_conflict: None,
            table: QualifiedName::bare("t"),
            alias: None,
            columns: vec![],
            source: InsertSource::DefaultValues,
            upsert: vec![],
            returning: vec![],
        });

        let table_ref = QualifiedTableRef {
            name: QualifiedName::bare("t"),
            alias: None,
            index_hint: None,
            time_travel: None,
        };
        let _ = Statement::Update(UpdateStatement {
            with: None,
            or_conflict: None,
            table: table_ref.clone(),
            assignments: vec![],
            from: None,
            where_clause: None,
            returning: vec![],
            order_by: vec![],
            limit: None,
        });
        let _ = Statement::Delete(DeleteStatement {
            with: None,
            table: table_ref,
            where_clause: None,
            returning: vec![],
            order_by: vec![],
            limit: None,
        });
    }

    #[test]
    fn test_ast_statement_variants_ddl() {
        let _ = Statement::CreateTable(CreateTableStatement {
            if_not_exists: false,
            temporary: false,
            name: QualifiedName::bare("t"),
            body: CreateTableBody::Columns {
                columns: vec![],
                constraints: vec![],
            },
            without_rowid: false,
            strict: false,
        });

        let _ = Statement::CreateIndex(CreateIndexStatement {
            unique: false,
            if_not_exists: false,
            name: QualifiedName::bare("idx"),
            table: "t".to_owned(),
            columns: vec![],
            where_clause: None,
        });

        let _ = Statement::CreateView(CreateViewStatement {
            if_not_exists: false,
            temporary: false,
            name: QualifiedName::bare("v"),
            columns: vec![],
            query: SelectStatement {
                with: None,
                body: SelectBody {
                    select: SelectCore::Values(vec![].into()),
                    compounds: vec![],
                },
                order_by: vec![],
                limit: None,
            },
        });

        let _ = Statement::CreateTrigger(CreateTriggerStatement {
            if_not_exists: false,
            temporary: false,
            name: QualifiedName::bare("tr"),
            timing: TriggerTiming::Before,
            event: TriggerEvent::Insert,
            table_schema: None,
            table: "t".to_owned(),
            for_each_row: true,
            when: None,
            body: vec![],
        });

        let _ = Statement::CreateVirtualTable(CreateVirtualTableStatement {
            if_not_exists: false,
            name: QualifiedName::bare("vt"),
            module: "fts5".to_owned(),
            args: vec!["content".to_owned()],
        });

        let _ = Statement::Drop(DropStatement {
            object_type: DropObjectType::Table,
            if_exists: false,
            name: QualifiedName::bare("t"),
        });

        let _ = Statement::AlterTable(AlterTableStatement {
            table: QualifiedName::bare("t"),
            action: AlterTableAction::RenameTo("t2".to_owned()),
        });
    }

    #[test]
    fn test_ast_statement_variants_txn_and_misc() {
        let _ = Statement::Begin(BeginStatement { mode: None });
        let _ = Statement::Commit;
        let _ = Statement::Rollback(RollbackStatement { to_savepoint: None });

        let _ = Statement::Savepoint("sp1".to_owned());
        let _ = Statement::Release("sp1".to_owned());

        let _ = Statement::Attach(AttachStatement {
            expr: Expr::Literal(Literal::String("file.db".to_owned()), Span::ZERO),
            schema: Expr::Literal(Literal::String("aux".to_owned()), Span::ZERO),
        });
        let _ = Statement::Detach(Expr::Literal(Literal::String("aux".to_owned()), Span::ZERO));

        let _ = Statement::Pragma(PragmaStatement {
            name: QualifiedName::bare("cache_size"),
            value: None,
        });
        let _ = Statement::Vacuum(VacuumStatement {
            schema: None,
            into: None,
        });

        let _ = Statement::Reindex(None);
        let _ = Statement::Analyze(None);

        let _ = Statement::Explain {
            query_plan: true,
            stmt: Box::new(Statement::Commit),
        };
    }

    #[test]
    fn test_ast_select_body_with_compounds() {
        let core1 =
            SelectCore::Values(vec![vec![Expr::Literal(Literal::Integer(1), Span::ZERO)]].into());
        let core2 =
            SelectCore::Values(vec![vec![Expr::Literal(Literal::Integer(2), Span::ZERO)]].into());
        let core3 =
            SelectCore::Values(vec![vec![Expr::Literal(Literal::Integer(3), Span::ZERO)]].into());

        let body = SelectBody {
            select: core1,
            compounds: vec![(CompoundOp::Union, core2), (CompoundOp::Intersect, core3)],
        };

        assert_eq!(body.compounds.len(), 2);
        assert_eq!(body.compounds[0].0, CompoundOp::Union);
        assert_eq!(body.compounds[1].0, CompoundOp::Intersect);
    }

    #[test]
    fn test_ast_values_as_first_class() {
        let values = SelectCore::Values(
            vec![
                vec![
                    Expr::Literal(Literal::Integer(1), Span::ZERO),
                    Expr::Literal(Literal::Integer(2), Span::ZERO),
                ],
                vec![
                    Expr::Literal(Literal::Integer(3), Span::ZERO),
                    Expr::Literal(Literal::Integer(4), Span::ZERO),
                ],
            ]
            .into(),
        );

        assert!(matches!(values, SelectCore::Values(ref rows) if rows.len() == 2));

        // Values is distinct from Select.
        let select = SelectCore::Select {
            distinct: Distinctness::All,
            columns: vec![],
            from: None,
            where_clause: None,
            group_by: vec![],
            having: None,
            windows: vec![],
        };
        assert!(!matches!(select, SelectCore::Values(_)));
    }

    #[test]
    fn values_clause_preserves_deferred_and_frozen_representation_invariants() {
        let rows = vec![
            vec![Expr::Literal(Literal::Integer(1), Span::ZERO)],
            vec![Expr::Literal(Literal::Integer(2), Span::ZERO)],
        ];
        let mut values = ValuesClause::parsed(rows.clone(), Some(1));

        assert_eq!(values.rows(), rows.as_slice());
        assert_eq!(values.force_union_all_from(), Some(1));
        assert_eq!(
            values.representation(),
            ValuesRepresentation::Deferred {
                force_union_all_from: Some(1),
            }
        );
        assert!(!values.is_frozen());
        assert_eq!(values.donor_row_index(), None);
        assert_eq!(values.donor_row(), None);

        let first_row = values.iter_mut().next().expect("first row must exist");
        first_row[0] = Expr::Literal(Literal::Integer(9), Span::ZERO);
        assert_eq!(values[0][0], Expr::Literal(Literal::Integer(9), Span::ZERO));

        let replacement = vec![
            vec![Expr::Literal(Literal::Integer(3), Span::ZERO)],
            vec![Expr::Literal(Literal::Integer(4), Span::ZERO)],
        ];
        values.replace_rows_preserving_representation(replacement.clone());
        values.freeze_donor_row(Some(1));

        assert!(values.is_frozen());
        // Freezing decides the donor and keeps the parse record (bd-zwopm).
        assert_eq!(values.force_union_all_from(), Some(1));
        assert_eq!(values.donor_row_index(), Some(1));
        assert_eq!(values.donor_row(), Some(replacement[1].as_slice()));
        assert_eq!(
            values.representation(),
            ValuesRepresentation::Frozen {
                donor_row: Some(1),
                force_union_all_from: Some(1),
            }
        );
        assert_eq!(values.clone().into_rows(), replacement);
    }

    #[test]
    fn empty_values_clause_can_freeze_without_a_donor() {
        let mut values = ValuesClause::default();
        values.freeze_donor_row(None);

        assert!(values.is_empty());
        assert!(values.is_frozen());
        assert_eq!(values.donor_row(), None);
        assert!(values.into_rows().is_empty());
    }

    #[test]
    #[should_panic(expected = "forced VALUES row must be present")]
    fn values_clause_rejects_an_invalid_forced_row() {
        let _ = ValuesClause::parsed(
            vec![vec![Expr::Literal(Literal::Integer(1), Span::ZERO)]],
            Some(1),
        );
    }

    #[test]
    #[should_panic(expected = "VALUES donor row must be present")]
    fn values_clause_rejects_an_invalid_donor_row() {
        let mut values =
            ValuesClause::new(vec![vec![Expr::Literal(Literal::Integer(1), Span::ZERO)]]);
        values.freeze_donor_row(Some(1));
    }

    #[test]
    #[allow(clippy::too_many_lines)]
    fn test_ast_expr_variants_core() {
        let span = Span::new(0, 10);
        let dummy = || Box::new(Expr::Literal(Literal::Null, span));

        let exprs: Vec<Expr> = vec![
            Expr::Literal(Literal::Integer(42), span),
            Expr::Column(ColumnRef::bare("x"), span),
            Expr::BinaryOp {
                left: dummy(),
                op: BinaryOp::Add,
                right: dummy(),
                span,
            },
            Expr::UnaryOp {
                op: UnaryOp::Negate,
                expr: dummy(),
                span,
            },
            Expr::Between {
                expr: dummy(),
                low: dummy(),
                high: dummy(),
                not: false,
                span,
            },
            Expr::In {
                expr: dummy(),
                set: InSet::List(vec![]),
                not: false,
                span,
            },
            Expr::Like {
                expr: dummy(),
                pattern: dummy(),
                escape: None,
                op: LikeOp::Like,
                not: false,
                span,
            },
            Expr::Case {
                operand: None,
                whens: vec![],
                else_expr: None,
                span,
            },
            Expr::Cast {
                expr: dummy(),
                type_name: TypeName {
                    name: "INTEGER".to_owned(),
                    arg1: None,
                    arg2: None,
                    source: None,
                },
                span,
            },
            Expr::Collate {
                expr: dummy(),
                collation: "NOCASE".to_owned(),
                span,
            },
            Expr::IsNull {
                expr: dummy(),
                not: false,
                span,
            },
            Expr::JsonAccess {
                expr: dummy(),
                path: dummy(),
                arrow: JsonArrow::Arrow,
                span,
            },
            Expr::RowValue(vec![], span),
            Expr::Placeholder(PlaceholderType::Anonymous, span),
        ];

        for expr in &exprs {
            assert_eq!(expr.span(), span);
        }
    }

    #[test]
    fn test_ast_expr_variants_subqueries_and_calls() {
        let span = Span::new(0, 10);
        let dummy = || Box::new(Expr::Literal(Literal::Null, span));

        let empty_select = SelectStatement {
            with: None,
            body: SelectBody {
                select: SelectCore::Values(vec![].into()),
                compounds: vec![],
            },
            order_by: vec![],
            limit: None,
        };

        let exprs: Vec<Expr> = vec![
            Expr::Exists {
                subquery: Box::new(empty_select.clone()),
                not: false,
                span,
            },
            Expr::Subquery(Box::new(empty_select), span),
            Expr::FunctionCall {
                name: "count".to_owned(),
                args: FunctionArgs::Star,
                distinct: false,
                order_by: vec![],
                filter: None,
                over: None,
                span,
            },
            Expr::Raise {
                action: RaiseAction::Abort,
                message: Some(Box::new(Expr::Literal(
                    Literal::String("error".to_owned()),
                    span,
                ))),
                span,
            },
            // Ensure we still cover at least one boxed expression path for spans.
            Expr::UnaryOp {
                op: UnaryOp::Negate,
                expr: dummy(),
                span,
            },
        ];

        for expr in &exprs {
            assert_eq!(expr.span(), span);
        }
    }

    #[test]
    fn test_ast_function_call_with_window() {
        let span = Span::new(0, 30);
        let expr = Expr::FunctionCall {
            name: "row_number".to_owned(),
            args: FunctionArgs::List(vec![]),
            distinct: false,
            order_by: vec![],
            filter: None,
            over: Some(WindowSpec {
                window_ref: None,
                partition_by: vec![Expr::Column(ColumnRef::bare("dept"), span)],
                order_by: vec![OrderingTerm {
                    expr: Expr::Column(ColumnRef::bare("salary"), span),
                    direction: Some(SortDirection::Desc),
                    nulls: None,
                }],
                frame: Some(FrameSpec {
                    frame_type: FrameType::Rows,
                    start: FrameBound::UnboundedPreceding,
                    end: Some(FrameBound::CurrentRow),
                    exclude: None,
                }),
            }),
            span,
        };

        assert!(matches!(expr, Expr::FunctionCall { over: Some(_), .. }));
        if let Expr::FunctionCall {
            over: Some(ref win),
            ..
        } = expr
        {
            assert_eq!(win.partition_by.len(), 1);
            assert_eq!(win.order_by.len(), 1);
            assert!(win.frame.is_some());
        }
    }

    #[test]
    fn test_ast_like_with_escape() {
        let span = Span::ZERO;
        let expr = Expr::Like {
            expr: Box::new(Expr::Column(ColumnRef::bare("name"), span)),
            pattern: Box::new(Expr::Literal(Literal::String("foo%".to_owned()), span)),
            escape: Some(Box::new(Expr::Literal(
                Literal::String("\\".to_owned()),
                span,
            ))),
            op: LikeOp::Like,
            not: false,
            span,
        };

        assert!(matches!(
            expr,
            Expr::Like {
                escape: Some(_),
                ..
            }
        ));
        if let Expr::Like {
            escape: Some(ref esc),
            ..
        } = expr
        {
            assert!(matches!(esc.as_ref(), Expr::Literal(Literal::String(_), _)));
        }
    }

    #[test]
    fn test_ast_json_access_arrow_types() {
        let span = Span::ZERO;
        let arrow = Expr::JsonAccess {
            expr: Box::new(Expr::Column(ColumnRef::bare("data"), span)),
            path: Box::new(Expr::Literal(Literal::String("$.name".to_owned()), span)),
            arrow: JsonArrow::Arrow,
            span,
        };
        let double_arrow = Expr::JsonAccess {
            expr: Box::new(Expr::Column(ColumnRef::bare("data"), span)),
            path: Box::new(Expr::Literal(Literal::String("$.name".to_owned()), span)),
            arrow: JsonArrow::DoubleArrow,
            span,
        };

        assert!(matches!(
            (&arrow, &double_arrow),
            (
                Expr::JsonAccess {
                    arrow: JsonArrow::Arrow,
                    ..
                },
                Expr::JsonAccess {
                    arrow: JsonArrow::DoubleArrow,
                    ..
                }
            )
        ));
    }

    #[test]
    fn test_sql_function_args_ref_preserves_shape_and_order() {
        let args = [
            Expr::Literal(Literal::Integer(10), Span::ZERO),
            Expr::Literal(Literal::Integer(20), Span::ZERO),
            Expr::Literal(Literal::Integer(30), Span::ZERO),
        ];

        let star = SqlFunctionArgsRef::Star;
        assert_eq!(star.len(), 0);
        assert_eq!(star.arity_i32(), 0);
        assert!(star.is_empty());
        assert!(star.is_star());
        assert_eq!(star.first(), None);
        assert_eq!(star.iter().len(), 0);
        assert_eq!(star.as_list(), None);
        assert_eq!(star.to_owned(), FunctionArgs::Star);

        let empty: [Expr; 0] = [];
        let empty_list = SqlFunctionArgsRef::List(&empty);
        assert!(empty_list.is_empty());
        assert!(!empty_list.is_star());
        assert_eq!(empty_list.as_list(), Some(empty.as_slice()));
        assert_eq!(empty_list.to_owned(), FunctionArgs::List(vec![]));

        let list = SqlFunctionArgsRef::List(&args);
        assert_eq!(list.len(), 3);
        assert_eq!(list.arity_i32(), 3);
        assert_eq!(list.first(), Some(&args[0]));
        assert_eq!(list.get(2), Some(&args[2]));
        assert_eq!(list.get(3), None);
        assert_eq!(
            list.iter().collect::<Vec<_>>(),
            args.iter().collect::<Vec<_>>()
        );
        assert_eq!(list.as_list(), Some(args.as_slice()));
        assert_eq!(list.to_owned(), FunctionArgs::List(args.to_vec()));

        let pair = SqlFunctionArgsRef::Pair(&args[0], &args[2]);
        assert_eq!(pair.len(), 2);
        assert_eq!(pair.arity_i32(), 2);
        assert!(!pair.is_star());
        assert_eq!(pair.as_list(), None);
        assert_eq!(pair.get(0), Some(&args[0]));
        assert_eq!(pair.get(1), Some(&args[2]));
        assert_eq!(pair.get(2), None);

        let mut iter = pair.iter();
        assert_eq!(iter.len(), 2);
        assert_eq!(iter.next(), Some(&args[0]));
        assert_eq!(iter.next_back(), Some(&args[2]));
        assert_eq!(iter.next(), None);
        assert_eq!(
            pair.to_owned(),
            FunctionArgs::List(vec![args[0].clone(), args[2].clone()])
        );
    }

    #[test]
    fn test_explicit_function_call_has_borrowed_semantic_view() {
        let span = Span::new(4, 24);
        let expr = Expr::FunctionCall {
            name: "total".to_owned(),
            args: FunctionArgs::List(vec![Expr::Column(ColumnRef::bare("amount"), span)]),
            distinct: true,
            order_by: vec![OrderingTerm {
                expr: Expr::Column(ColumnRef::bare("sequence"), span),
                direction: Some(SortDirection::Desc),
                nulls: Some(NullsOrder::Last),
            }],
            filter: Some(Box::new(Expr::Literal(Literal::Integer(1), span))),
            over: Some(WindowSpec {
                window_ref: None,
                partition_by: vec![],
                order_by: vec![],
                frame: None,
            }),
            span,
        };

        let Some(call) = expr.as_sql_function_call() else {
            panic!("explicit function call must have a semantic call view");
        };
        assert_eq!(call.name, "total");
        assert_eq!(call.args.len(), 1);
        assert!(!call.args.is_star());
        assert!(call.distinct);
        assert_eq!(call.order_by.len(), 1);
        assert!(matches!(
            call.filter,
            Some(Expr::Literal(Literal::Integer(1), _))
        ));
        assert!(call.over.is_some());

        let star_expr = Expr::FunctionCall {
            name: "count".to_owned(),
            args: FunctionArgs::Star,
            distinct: false,
            order_by: vec![],
            filter: None,
            over: None,
            span,
        };
        let Some(star_call) = star_expr.as_sql_function_call() else {
            panic!("star function call must have a semantic call view");
        };
        assert!(star_call.args.is_star());
        assert_eq!(star_call.args.len(), 0);
    }

    #[test]
    fn test_json_access_has_borrowed_semantic_function_call_view() {
        for (arrow, expected_name) in [(JsonArrow::Arrow, "->"), (JsonArrow::DoubleArrow, "->>")] {
            assert_eq!(arrow.sql_function_name(), expected_name);

            let expr = Expr::JsonAccess {
                expr: Box::new(Expr::Column(ColumnRef::bare("document"), Span::ZERO)),
                path: Box::new(Expr::Literal(
                    Literal::String("$.field".to_owned()),
                    Span::ZERO,
                )),
                arrow,
                span: Span::ZERO,
            };

            let Some(call) = expr.as_sql_function_call() else {
                panic!("JSON access must have a semantic call view");
            };
            assert_eq!(call.name, expected_name);
            assert_eq!(call.args.len(), 2);
            assert!(!call.args.is_star());
            assert!(!call.distinct);
            assert!(call.order_by.is_empty());
            assert_eq!(call.filter, None);
            assert_eq!(call.over, None);

            let SqlFunctionArgsRef::Pair(document, path) = call.args else {
                panic!("JSON access must expose its operands as a borrowed pair");
            };
            assert!(matches!(
                document,
                Expr::Column(column, _) if column.column.as_ref() == "document"
            ));
            assert!(matches!(
                path,
                Expr::Literal(Literal::String(value), _) if value == "$.field"
            ));
        }

        let literal = Expr::Literal(Literal::Integer(1), Span::ZERO);
        assert!(literal.as_sql_function_call().is_none());
    }

    #[test]
    fn test_ast_row_value() {
        let span = Span::ZERO;
        let rv = Expr::RowValue(
            vec![
                Expr::Column(ColumnRef::bare("a"), span),
                Expr::Column(ColumnRef::bare("b"), span),
                Expr::Column(ColumnRef::bare("c"), span),
            ],
            span,
        );

        assert!(matches!(rv, Expr::RowValue(_, _)));
        if let Expr::RowValue(ref elems, _) = rv {
            assert_eq!(elems.len(), 3);
        }
    }

    // --- Name resolution tests (§10.4) ---

    fn make_scope_t1_t2() -> ResolverScope {
        ResolverScope::new(vec![
            TableSchema {
                name: "t1".to_owned(),
                alias: None,
                columns: vec!["a".to_owned(), "b".to_owned()],
            },
            TableSchema {
                name: "t2".to_owned(),
                alias: None,
                columns: vec!["c".to_owned(), "d".to_owned()],
            },
        ])
    }

    #[test]
    fn test_resolve_unambiguous_column() {
        let scope = make_scope_t1_t2();
        let result = scope
            .resolve(&ColumnRef::bare("a"), Span::ZERO)
            .expect("should resolve");
        assert_eq!(result.table_name, "t1");
        assert_eq!(result.column_name, "a");
        assert_eq!(result.table_idx, 0);
        assert_eq!(result.column_idx, 0);
    }

    #[test]
    fn test_resolve_ambiguous_column_error() {
        let scope = ResolverScope::new(vec![
            TableSchema {
                name: "t1".to_owned(),
                alias: None,
                columns: vec!["x".to_owned(), "y".to_owned()],
            },
            TableSchema {
                name: "t2".to_owned(),
                alias: None,
                columns: vec!["x".to_owned(), "z".to_owned()],
            },
        ]);

        let err = scope
            .resolve(&ColumnRef::bare("x"), Span::ZERO)
            .unwrap_err();
        assert!(matches!(err, ResolveError::AmbiguousColumn { .. }));
        if let ResolveError::AmbiguousColumn {
            column, candidates, ..
        } = err
        {
            assert_eq!(column, "x");
            assert_eq!(candidates, vec!["t1", "t2"]);
        }
    }

    #[test]
    fn test_resolve_qualified_column() {
        let scope = make_scope_t1_t2();

        let result = scope
            .resolve(&ColumnRef::qualified("t1", "a"), Span::ZERO)
            .expect("should resolve");
        assert_eq!(result.table_name, "t1");
        assert_eq!(result.column_name, "a");

        let err = scope
            .resolve(&ColumnRef::qualified("t1", "nonexistent"), Span::ZERO)
            .unwrap_err();
        assert!(matches!(err, ResolveError::NoSuchColumn { .. }));
    }

    #[test]
    fn test_resolve_alias_binding() {
        let scope = ResolverScope::new(vec![TableSchema {
            name: "users".to_owned(),
            alias: Some("u".to_owned()),
            columns: vec!["id".to_owned(), "name".to_owned()],
        }]);

        let result = scope
            .resolve(&ColumnRef::qualified("u", "name"), Span::ZERO)
            .expect("should resolve via alias");
        assert_eq!(result.table_name, "u");
        assert_eq!(result.column_name, "name");
    }

    #[test]
    fn test_resolve_star_expansion() {
        let scope = make_scope_t1_t2();
        let expanded = scope.expand_star();
        assert_eq!(
            expanded,
            vec![
                ("t1".to_owned(), "a".to_owned()),
                ("t1".to_owned(), "b".to_owned()),
                ("t2".to_owned(), "c".to_owned()),
                ("t2".to_owned(), "d".to_owned()),
            ]
        );
    }

    #[test]
    fn test_resolve_qualified_star() {
        let scope = make_scope_t1_t2();
        let expanded = scope.expand_table_star("t1", Span::ZERO).unwrap();
        assert_eq!(
            expanded,
            vec![
                ("t1".to_owned(), "a".to_owned()),
                ("t1".to_owned(), "b".to_owned()),
            ]
        );
    }

    #[test]
    fn test_resolve_subquery_scope() {
        // Outer scope has t1(a, b), inner scope has t2(c, d).
        // Inner should be able to resolve t1.a from outer.
        let outer = ResolverScope::new(vec![TableSchema {
            name: "t1".to_owned(),
            alias: None,
            columns: vec!["a".to_owned(), "b".to_owned()],
        }]);

        let inner = outer.child(vec![TableSchema {
            name: "t2".to_owned(),
            alias: None,
            columns: vec!["c".to_owned(), "d".to_owned()],
        }]);

        // Inner can resolve t2.c directly.
        let result = inner
            .resolve(&ColumnRef::qualified("t2", "c"), Span::ZERO)
            .expect("inner table");
        assert_eq!(result.table_name, "t2");

        // Inner can resolve t1.a from outer scope (correlated).
        let result = inner
            .resolve(&ColumnRef::qualified("t1", "a"), Span::ZERO)
            .expect("correlated outer reference");
        assert_eq!(result.table_name, "t1");
        assert_eq!(result.column_name, "a");
    }

    #[test]
    fn test_resolve_scope_shadowing() {
        // Inner scope has t1 that shadows outer t1.
        let outer = ResolverScope::new(vec![TableSchema {
            name: "t1".to_owned(),
            alias: None,
            columns: vec!["outer_col".to_owned()],
        }]);

        let inner = outer.child(vec![TableSchema {
            name: "t1".to_owned(),
            alias: None,
            columns: vec!["inner_col".to_owned()],
        }]);

        // Resolving t1.inner_col should find the inner scope's t1.
        let result = inner
            .resolve(&ColumnRef::qualified("t1", "inner_col"), Span::ZERO)
            .expect("inner shadows outer");
        assert_eq!(result.column_name, "inner_col");

        // Resolving t1.outer_col should fail because inner t1 shadows.
        let err = inner
            .resolve(&ColumnRef::qualified("t1", "outer_col"), Span::ZERO)
            .unwrap_err();
        assert!(matches!(err, ResolveError::NoSuchColumn { .. }));
    }

    #[test]
    fn test_resolve_nonexistent_table_error() {
        let scope = make_scope_t1_t2();
        let err = scope
            .resolve(&ColumnRef::qualified("nonexistent", "a"), Span::ZERO)
            .unwrap_err();
        assert!(matches!(err, ResolveError::NoSuchTable { .. }));
    }

    #[test]
    fn test_resolve_unqualified_column_not_found() {
        let scope = make_scope_t1_t2();
        let err = scope
            .resolve(&ColumnRef::bare("nonexistent"), Span::ZERO)
            .unwrap_err();
        assert!(matches!(err, ResolveError::ColumnNotFound { .. }));
        if let ResolveError::ColumnNotFound { column, .. } = err {
            assert_eq!(column, "nonexistent");
        }
    }

    #[test]
    fn test_resolve_column_in_order_by() {
        // Test that an alias resolves when used as a virtual column.
        let scope = ResolverScope::new(vec![TableSchema {
            name: "result".to_owned(),
            alias: None,
            columns: vec!["total".to_owned()],
        }]);

        let result = scope
            .resolve(&ColumnRef::bare("total"), Span::ZERO)
            .expect("order by alias");
        assert_eq!(result.column_name, "total");
    }

    // --- Span tests ---

    #[test]
    fn test_span_merge() {
        let a = Span::new(5, 10);
        let b = Span::new(15, 20);
        let merged = a.merge(b);
        assert_eq!(merged.start, 5);
        assert_eq!(merged.end, 20);
    }

    #[test]
    fn test_span_len_is_empty() {
        let s = Span::new(10, 20);
        assert_eq!(s.len(), 10);
        assert!(!s.is_empty());

        assert!(Span::ZERO.is_empty());
    }

    // --- QualifiedName tests ---

    #[test]
    fn test_qualified_name_display() {
        let bare = QualifiedName::bare("users");
        assert_eq!(bare.to_string(), "users");

        let qual = QualifiedName::qualified("main", "users");
        assert_eq!(qual.to_string(), "main.users");

        let keyword = QualifiedName::bare("order");
        assert_eq!(keyword.to_string(), "\"order\"");

        let qualified_keyword = QualifiedName::qualified("main", "group");
        assert_eq!(qualified_keyword.to_string(), "main.\"group\"");

        let keyword_schema = QualifiedName::qualified("order", "group");
        assert_eq!(keyword_schema.to_string(), "\"order\".\"group\"");
    }

    // --- Operator display tests ---

    #[test]
    fn test_binary_op_display() {
        assert_eq!(BinaryOp::Add.to_string(), "+");
        assert_eq!(BinaryOp::Concat.to_string(), "||");
        assert_eq!(BinaryOp::And.to_string(), "AND");
        assert_eq!(BinaryOp::IsNot.to_string(), "IS NOT");
    }

    #[test]
    fn test_unary_op_display() {
        assert_eq!(UnaryOp::Negate.to_string(), "-");
        assert_eq!(UnaryOp::Not.to_string(), "NOT");
    }

    // --- Additional coverage tests ---

    #[test]
    fn test_unary_op_display_all_variants() {
        assert_eq!(UnaryOp::Plus.to_string(), "+");
        assert_eq!(UnaryOp::BitNot.to_string(), "~");
    }

    #[test]
    fn test_binary_op_display_all_variants() {
        assert_eq!(BinaryOp::Subtract.to_string(), "-");
        assert_eq!(BinaryOp::Multiply.to_string(), "*");
        assert_eq!(BinaryOp::Divide.to_string(), "/");
        assert_eq!(BinaryOp::Modulo.to_string(), "%");
        assert_eq!(BinaryOp::Eq.to_string(), "=");
        assert_eq!(BinaryOp::Ne.to_string(), "!=");
        assert_eq!(BinaryOp::Lt.to_string(), "<");
        assert_eq!(BinaryOp::Le.to_string(), "<=");
        assert_eq!(BinaryOp::Gt.to_string(), ">");
        assert_eq!(BinaryOp::Ge.to_string(), ">=");
        assert_eq!(BinaryOp::Is.to_string(), "IS");
        assert_eq!(BinaryOp::Or.to_string(), "OR");
        assert_eq!(BinaryOp::BitAnd.to_string(), "&");
        assert_eq!(BinaryOp::BitOr.to_string(), "|");
        assert_eq!(BinaryOp::ShiftLeft.to_string(), "<<");
        assert_eq!(BinaryOp::ShiftRight.to_string(), ">>");
    }

    #[test]
    fn test_span_debug_format() {
        let s = Span::new(10, 25);
        assert_eq!(format!("{s:?}"), "10..25");
    }

    #[test]
    fn test_span_display_format() {
        let s = Span::new(0, 42);
        assert_eq!(format!("{s}"), "0..42");
    }

    #[test]
    fn test_span_zero_properties() {
        assert_eq!(Span::ZERO.start, 0);
        assert_eq!(Span::ZERO.end, 0);
        assert_eq!(Span::ZERO.len(), 0);
        assert!(Span::ZERO.is_empty());
    }

    #[test]
    fn test_span_merge_overlapping() {
        let a = Span::new(5, 15);
        let b = Span::new(10, 20);
        let merged = a.merge(b);
        assert_eq!(merged.start, 5);
        assert_eq!(merged.end, 20);
    }

    #[test]
    fn test_span_merge_reversed_order() {
        let a = Span::new(20, 30);
        let b = Span::new(5, 10);
        let merged = a.merge(b);
        assert_eq!(merged.start, 5);
        assert_eq!(merged.end, 30);
    }

    #[test]
    fn test_table_schema_effective_name_with_alias() {
        let schema = TableSchema {
            name: "users".to_owned(),
            alias: Some("u".to_owned()),
            columns: vec!["id".to_owned()],
        };
        assert_eq!(schema.effective_name(), "u");
    }

    #[test]
    fn test_table_schema_effective_name_without_alias() {
        let schema = TableSchema {
            name: "users".to_owned(),
            alias: None,
            columns: vec!["id".to_owned()],
        };
        assert_eq!(schema.effective_name(), "users");
    }

    #[test]
    fn test_resolve_case_insensitive_table() {
        let scope = ResolverScope::new(vec![TableSchema {
            name: "Users".to_owned(),
            alias: None,
            columns: vec!["Id".to_owned(), "Name".to_owned()],
        }]);

        // Qualified lookup with different case should work.
        let result = scope
            .resolve(&ColumnRef::qualified("users", "id"), Span::ZERO)
            .expect("case-insensitive table match");
        assert_eq!(result.table_name, "Users");
        assert_eq!(result.column_name, "Id");
    }

    #[test]
    fn test_resolve_case_insensitive_unqualified() {
        let scope = ResolverScope::new(vec![TableSchema {
            name: "T".to_owned(),
            alias: None,
            columns: vec!["COL_A".to_owned()],
        }]);

        let result = scope
            .resolve(&ColumnRef::bare("col_a"), Span::ZERO)
            .expect("case-insensitive unqualified match");
        assert_eq!(result.column_name, "COL_A");
    }

    #[test]
    fn test_expand_table_star_nonexistent() {
        let scope = make_scope_t1_t2();
        let err = scope
            .expand_table_star("nonexistent", Span::ZERO)
            .unwrap_err();
        assert!(matches!(err, ResolveError::NoSuchTable { .. }));
    }

    #[test]
    fn test_resolve_error_display_no_such_table() {
        let err = ResolveError::NoSuchTable {
            name: "foo".to_owned(),
            span: Span::new(5, 8),
        };
        assert_eq!(err.to_string(), "no such table: foo at 5..8");
    }

    #[test]
    fn test_resolve_error_display_no_such_column() {
        let err = ResolveError::NoSuchColumn {
            table: "t1".to_owned(),
            column: "bar".to_owned(),
            span: Span::new(10, 16),
        };
        assert_eq!(err.to_string(), "no such column: t1.bar at 10..16");
    }

    #[test]
    fn test_resolve_error_display_ambiguous() {
        let err = ResolveError::AmbiguousColumn {
            column: "id".to_owned(),
            candidates: vec!["users".to_owned(), "orders".to_owned()],
            span: Span::ZERO,
        };
        let msg = err.to_string();
        assert!(msg.contains("ambiguous column name: id"));
        assert!(msg.contains("users, orders"));
    }

    #[test]
    fn test_resolve_error_display_column_not_found() {
        let err = ResolveError::ColumnNotFound {
            column: "xyz".to_owned(),
            span: Span::new(0, 3),
        };
        assert_eq!(err.to_string(), "no such column: xyz at 0..3");
    }

    #[test]
    fn test_resolve_error_display_no_outer_table() {
        let err = ResolveError::NoOuterTable {
            name: "outer_t".to_owned(),
            span: Span::new(1, 8),
        };
        assert_eq!(
            err.to_string(),
            "no such table in outer scope: outer_t at 1..8"
        );
    }

    #[test]
    fn test_resolve_error_is_std_error() {
        let err: Box<dyn std::error::Error> = Box::new(ResolveError::ColumnNotFound {
            column: "x".to_owned(),
            span: Span::ZERO,
        });
        // Verify it implements std::error::Error
        assert!(!err.to_string().is_empty());
    }

    #[test]
    fn test_resolve_unqualified_from_parent_scope() {
        let outer = ResolverScope::new(vec![TableSchema {
            name: "outer_t".to_owned(),
            alias: None,
            columns: vec!["outer_col".to_owned()],
        }]);
        let inner = outer.child(vec![TableSchema {
            name: "inner_t".to_owned(),
            alias: None,
            columns: vec!["inner_col".to_owned()],
        }]);

        // Unqualified column in inner scope falls through to parent.
        let result = inner
            .resolve(&ColumnRef::bare("outer_col"), Span::ZERO)
            .expect("correlated unqualified from parent");
        assert_eq!(result.table_name, "outer_t");
        assert_eq!(result.column_name, "outer_col");
    }

    #[test]
    fn test_distinctness_default_is_all() {
        assert_eq!(Distinctness::default(), Distinctness::All);
    }

    #[test]
    fn test_transaction_mode_concurrent() {
        let begin = BeginStatement {
            mode: Some(TransactionMode::Concurrent),
        };
        assert_eq!(begin.mode, Some(TransactionMode::Concurrent));
    }

    #[test]
    fn test_transaction_mode_all_variants() {
        let modes = [
            TransactionMode::Deferred,
            TransactionMode::Immediate,
            TransactionMode::Exclusive,
            TransactionMode::Concurrent,
        ];
        // Verify all are distinct.
        for (i, a) in modes.iter().enumerate() {
            for (j, b) in modes.iter().enumerate() {
                assert_eq!(i == j, a == b, "modes {i} and {j} distinctness");
            }
        }
    }

    #[test]
    fn test_conflict_action_all_variants() {
        let actions = [
            ConflictAction::Rollback,
            ConflictAction::Abort,
            ConflictAction::Fail,
            ConflictAction::Ignore,
            ConflictAction::Replace,
        ];
        assert_eq!(actions.len(), 5);
        for (i, a) in actions.iter().enumerate() {
            for (j, b) in actions.iter().enumerate() {
                assert_eq!(i == j, a == b);
            }
        }
    }

    #[test]
    fn test_compound_op_all_variants() {
        let ops = [
            CompoundOp::Union,
            CompoundOp::UnionAll,
            CompoundOp::Intersect,
            CompoundOp::Except,
        ];
        assert_eq!(ops.len(), 4);
        assert_ne!(CompoundOp::Union, CompoundOp::UnionAll);
    }

    #[test]
    fn test_drop_object_type_variants() {
        let types = [
            DropObjectType::Table,
            DropObjectType::View,
            DropObjectType::Index,
            DropObjectType::Trigger,
        ];
        assert_eq!(types.len(), 4);
        assert_ne!(DropObjectType::Table, DropObjectType::View);
    }

    #[test]
    fn test_like_op_variants() {
        let ops = [LikeOp::Like, LikeOp::Glob, LikeOp::Match, LikeOp::Regexp];
        assert_eq!(ops.len(), 4);
        assert_ne!(LikeOp::Like, LikeOp::Glob);
    }

    #[test]
    fn test_placeholder_type_variants() {
        let _ = PlaceholderType::Anonymous;
        let _ = PlaceholderType::Numbered(1);
        let _ = PlaceholderType::ColonNamed("param".to_owned());
        let _ = PlaceholderType::AtNamed("param".to_owned());
        let _ = PlaceholderType::DollarNamed("param".to_owned());
        let _ = PlaceholderType::HashNamed("param".to_owned());
        assert_ne!(PlaceholderType::Anonymous, PlaceholderType::Numbered(1));
        // Named variants with different prefixes differ.
        assert_ne!(
            PlaceholderType::ColonNamed("a".to_owned()),
            PlaceholderType::AtNamed("a".to_owned()),
        );
    }

    #[test]
    fn test_raise_action_variants() {
        let actions = [
            RaiseAction::Ignore,
            RaiseAction::Rollback,
            RaiseAction::Abort,
            RaiseAction::Fail,
        ];
        assert_eq!(actions.len(), 4);
        assert_ne!(RaiseAction::Ignore, RaiseAction::Rollback);
    }

    #[test]
    fn test_trigger_timing_variants() {
        let timings = [
            TriggerTiming::Before,
            TriggerTiming::After,
            TriggerTiming::InsteadOf,
        ];
        assert_eq!(timings.len(), 3);
        assert_ne!(TriggerTiming::Before, TriggerTiming::After);
    }

    #[test]
    fn test_trigger_event_update_with_columns() {
        let ev = TriggerEvent::Update(vec!["col1".to_owned(), "col2".to_owned()]);
        assert!(matches!(ev, TriggerEvent::Update(ref cols) if cols.len() == 2));
        assert_ne!(TriggerEvent::Insert, TriggerEvent::Delete);
    }

    #[test]
    fn test_frame_type_variants() {
        let types = [FrameType::Rows, FrameType::Range, FrameType::Groups];
        assert_eq!(types.len(), 3);
        assert_ne!(FrameType::Rows, FrameType::Groups);
    }

    #[test]
    fn test_frame_exclude_variants() {
        let excludes = [
            FrameExclude::NoOthers,
            FrameExclude::CurrentRow,
            FrameExclude::Group,
            FrameExclude::Ties,
        ];
        assert_eq!(excludes.len(), 4);
    }

    #[test]
    fn test_sort_direction_and_nulls_order() {
        assert_ne!(SortDirection::Asc, SortDirection::Desc);
        assert_ne!(NullsOrder::First, NullsOrder::Last);
    }

    #[test]
    fn test_generated_storage_variants() {
        assert_ne!(GeneratedStorage::Stored, GeneratedStorage::Virtual);
    }

    #[test]
    fn test_cte_materialized_variants() {
        assert_ne!(
            CteMaterialized::Materialized,
            CteMaterialized::NotMaterialized
        );
    }

    #[test]
    fn test_in_set_table_variant() {
        let set = InSet::Table(QualifiedName::bare("lookup"));
        assert!(matches!(set, InSet::Table(ref n) if n.name == "lookup"));
    }

    #[test]
    fn test_function_args_star_vs_list() {
        let star = FunctionArgs::Star;
        let list = FunctionArgs::List(vec![]);
        assert_ne!(star, list);
    }

    #[test]
    fn test_insert_source_default_values() {
        let src = InsertSource::DefaultValues;
        assert!(matches!(src, InsertSource::DefaultValues));
        assert_ne!(InsertSource::DefaultValues, InsertSource::Values(vec![]),);
    }

    #[test]
    fn test_pragma_value_variants() {
        let span = Span::ZERO;
        let assign = PragmaValue::Assign(Expr::Literal(Literal::Integer(100), span));
        let call = PragmaValue::Call(Expr::Literal(Literal::Integer(100), span));
        assert_ne!(assign, call);
    }

    #[test]
    fn test_column_ref_constructors() {
        let bare = ColumnRef::bare("col");
        assert!(bare.table.is_none());
        assert_eq!(bare.column.as_ref(), "col");

        let qual = ColumnRef::qualified("tbl", "col");
        assert_eq!(qual.table.as_deref(), Some("tbl"));
        assert_eq!(qual.column.as_ref(), "col");
    }

    #[test]
    fn test_qualified_name_constructors() {
        let bare = QualifiedName::bare("t");
        assert!(bare.schema.is_none());
        assert_eq!(bare.name, "t");

        let qual = QualifiedName::qualified("main", "t");
        assert_eq!(qual.schema.as_deref(), Some("main"));
        assert_eq!(qual.name, "t");
    }

    #[test]
    fn test_deferrable_initially_variants() {
        let deferred = Deferrable {
            not: false,
            initially: Some(DeferrableInitially::Deferred),
        };
        let immediate = Deferrable {
            not: false,
            initially: Some(DeferrableInitially::Immediate),
        };
        assert_ne!(deferred, immediate);

        let not_deferrable = Deferrable {
            not: true,
            initially: None,
        };
        assert_ne!(deferred, not_deferrable);
    }

    #[test]
    fn test_foreign_key_action_types() {
        let types = [
            ForeignKeyActionType::SetNull,
            ForeignKeyActionType::SetDefault,
            ForeignKeyActionType::Cascade,
            ForeignKeyActionType::Restrict,
            ForeignKeyActionType::NoAction,
        ];
        assert_eq!(types.len(), 5);
        assert_ne!(
            ForeignKeyActionType::Cascade,
            ForeignKeyActionType::Restrict
        );
    }

    #[test]
    fn test_foreign_key_trigger_variants() {
        assert_ne!(ForeignKeyTrigger::OnDelete, ForeignKeyTrigger::OnUpdate);
    }

    #[test]
    fn test_index_hint_variants() {
        let indexed = IndexHint::IndexedBy("idx_name".to_owned());
        let not_indexed = IndexHint::NotIndexed;
        assert_ne!(indexed, not_indexed);
    }

    #[test]
    fn test_join_kind_all_variants() {
        let kinds = [
            JoinKind::Cross,
            JoinKind::Inner,
            JoinKind::Left,
            JoinKind::Right,
            JoinKind::Full,
        ];
        assert_eq!(kinds.len(), 5);
        assert_ne!(JoinKind::Left, JoinKind::Right);
    }

    #[test]
    fn test_join_type_natural_flag() {
        let natural_inner = JoinType {
            natural: true,
            kind: JoinKind::Inner,
        };
        let regular_inner = JoinType {
            natural: false,
            kind: JoinKind::Inner,
        };
        assert_ne!(natural_inner, regular_inner);
    }

    #[test]
    fn test_alter_table_all_actions() {
        let rename = AlterTableAction::RenameTo("new_name".to_owned());
        let rename_col = AlterTableAction::RenameColumn {
            old: "old_col".to_owned(),
            new: "new_col".to_owned(),
        };
        let add_col = AlterTableAction::AddColumn(ColumnDef {
            name: "new_col".to_owned(),
            type_name: Some(TypeName {
                name: "INTEGER".to_owned(),
                arg1: None,
                arg2: None,
                source: None,
            }),
            constraints: vec![],
        });
        let drop_col = AlterTableAction::DropColumn("old_col".to_owned());

        // All four variants are distinct.
        assert_ne!(rename, rename_col);
        assert_ne!(add_col, drop_col);
    }

    #[test]
    #[allow(clippy::approx_constant)]
    fn test_literal_all_variants() {
        let _ = Literal::Integer(42);
        let _ = Literal::Float(3.14);
        let _ = Literal::String("hello".to_owned());
        let _ = Literal::Blob(vec![0xDE, 0xAD]);
        let _ = Literal::Null;
        let _ = Literal::True;
        let _ = Literal::False;
        let _ = Literal::CurrentTime;
        let _ = Literal::CurrentDate;
        let _ = Literal::CurrentTimestamp;
        assert_ne!(Literal::True, Literal::False);
        assert_ne!(Literal::CurrentTime, Literal::CurrentDate);
    }

    #[test]
    fn test_json_arrow_variants() {
        assert_ne!(JsonArrow::Arrow, JsonArrow::DoubleArrow);
    }

    #[test]
    fn test_upsert_action_nothing_vs_update() {
        let nothing = UpsertAction::Nothing;
        let update = UpsertAction::Update {
            assignments: vec![],
            where_clause: None,
        };
        assert_ne!(nothing, update);
    }

    #[test]
    fn test_assignment_target_variants() {
        let single = AssignmentTarget::Column("col".to_owned());
        let multi = AssignmentTarget::ColumnList(vec!["a".to_owned(), "b".to_owned()]);
        assert_ne!(single, multi);
    }

    #[test]
    fn test_type_name_with_args() {
        let simple = TypeName {
            name: "INTEGER".to_owned(),
            arg1: None,
            arg2: None,
            source: None,
        };
        let varchar = TypeName {
            name: "VARCHAR".to_owned(),
            arg1: Some("255".to_owned()),
            arg2: None,
            source: None,
        };
        let decimal = TypeName {
            name: "DECIMAL".to_owned(),
            arg1: Some("10".to_owned()),
            arg2: Some("2".to_owned()),
            source: None,
        };
        assert_ne!(simple, varchar);
        assert_ne!(varchar, decimal);
    }

    fn declared(source: &str) -> Option<String> {
        TypeName {
            name: String::new(),
            arg1: None,
            arg2: None,
            source: Some(source.to_owned()),
        }
        .declared_type()
    }

    /// bd-v41ro: each row is what SQLite 3.54.1 reports in `PRAGMA
    /// table_xinfo` for a column declared with that `typetoken` span.
    #[test]
    fn test_declared_type_matches_sqlite_add_column() {
        let rows: &[(&str, Option<&str>)] = &[
            // Kept as written, inner spacing and comments included.
            ("DECIMAL(10,2)", Some("DECIMAL(10,2)")),
            ("VARCHAR ( 3 )", Some("VARCHAR ( 3 )")),
            ("NUMERIC(+1, -2)", Some("NUMERIC(+1, -2)")),
            ("DOUBLE   PRECISION", Some("DOUBLE   PRECISION")),
            ("INT/*c*/EGER", Some("INT/*c*/EGER")),
            ("INTEGER(5)", Some("INTEGER(5)")),
            ("xINTEGER", Some("xINTEGER")),
            // A standard name in any case or quoting is its canonical spelling.
            ("integer", Some("INTEGER")),
            ("'text'", Some("TEXT")),
            ("[Real]", Some("REAL")),
            ("\"TEXT\"", Some("TEXT")),
            ("blob", Some("BLOB")),
            ("Any", Some("ANY")),
            ("int", Some("INT")),
            // Quoted text keeps the quoted part, doubled quotes read as one.
            ("\"My Type\"(5)", Some("My Type")),
            ("'it''s'(3)", Some("it's")),
            ("\"a\"b", Some("a")),
            ("\"x\"\"y\"", Some("x\"y")),
            ("`a``b`", Some("a`b")),
            ("[x y](1,2)", Some("x y](1,2")),
            ("[INTEGER](5)", Some("INTEGER](5")),
            ("' INT'", Some(" INT")),
            ("\"a\"", Some("a")),
            ("\"\"", Some("")),
            // A standard name once dequoted, though not the standard type.
            ("\"INTEGER\"(5)", Some("INTEGER")),
            ("'TEXT'x", Some("TEXT")),
            // A trailing ALWAYS, then GENERATED, is cut from 16 or more bytes.
            ("VERYLONGTYPEALWAYS", Some("VERYLONGTYPE")),
            ("ABCDEFGHIJALWAYS", Some("ABCDEFGHIJ")),
            ("ABCDEFGHIJ ALWAYS", Some("ABCDEFGHIJ")),
            ("XYGENERATEDALWAYS", Some("XY")),
            ("X GENERATEDALWAYS", Some("X")),
            ("X  GENERATED\tALWAYS", Some("X")),
            ("INT GENERATED/*c*/ALWAYS", Some("INT GENERATED/*c*/")),
            ("INTEGER GENERATED ALWAYS", Some("INTEGER")),
            ("GENERATED ALWAYS", None),
            // Too short for the cut, or not ending in ALWAYS.
            ("ABCDEFGHIALWAYS", Some("ABCDEFGHIALWAYS")),
            ("INT always", Some("INT always")),
            ("XGENERATED", Some("XGENERATED")),
            ("X GENERATED", Some("X GENERATED")),
            ("GENERATED", Some("GENERATED")),
            ("GENERATED (5)", Some("GENERATED (5)")),
            ("X GENERATED ALWAYS (5)", Some("X GENERATED ALWAYS (5)")),
            // Not ASCII: kept byte for byte.
            ("\u{131}nteger", Some("\u{131}nteger")),
        ];
        let mismatches: Vec<String> = rows
            .iter()
            .filter_map(|(source, want)| {
                let got = declared(source);
                (got.as_deref() != *want).then(|| format!("{source:?}: got {got:?}, want {want:?}"))
            })
            .collect();
        assert!(mismatches.is_empty(), "{}", mismatches.join("\n"));
    }

    #[test]
    fn test_declared_type_without_source_uses_structured_form() {
        let varchar = TypeName {
            name: "VARCHAR".to_owned(),
            arg1: Some("255".to_owned()),
            arg2: None,
            source: None,
        };
        assert_eq!(varchar.declared_type().as_deref(), Some("VARCHAR(255)"));
        // The source wins over the structured form when present.
        let spaced = TypeName {
            source: Some("VARCHAR ( 255 )".to_owned()),
            ..varchar
        };
        assert_eq!(spaced.declared_type().as_deref(), Some("VARCHAR ( 255 )"));
    }

    /// bd-v41ro: the standard type is what SQLite 3.54.1 accepts in a STRICT
    /// table and, for INTEGER, makes a PRIMARY KEY the rowid. The rows whose
    /// declared type reads as a standard name but is `None` here are the ones
    /// a match on the declared text gets wrong.
    #[test]
    fn test_standard_type_is_sqlite_add_column_match() {
        let rows: &[(&str, Option<&str>)] = &[
            ("INTEGER", Some("INTEGER")),
            ("integer", Some("INTEGER")),
            ("\"INTEGER\"", Some("INTEGER")),
            ("[integer]", Some("INTEGER")),
            ("'int'", Some("INT")),
            ("`Text`", Some("TEXT")),
            ("any", Some("ANY")),
            ("INTEGER GENERATED ALWAYS", Some("INTEGER")),
            ("INT  GENERATED\tALWAYS", Some("INT")),
            ("INTEGER(5)", None),
            ("\"INTEGER\"(5)", None),
            ("'TEXT'x", None),
            ("INT/*c*/EGER", None),
            ("INTEGER GENERATED", None),
            ("INT GENERATED ALWAYS (5)", None),
            ("\"\"", None),
            ("GENERATED ALWAYS", None),
            ("\u{131}nt", None),
        ];
        let mismatches: Vec<String> = rows
            .iter()
            .filter_map(|(source, want)| {
                let got = TypeName {
                    name: String::new(),
                    arg1: None,
                    arg2: None,
                    source: Some((*source).to_owned()),
                }
                .standard_type();
                (got != *want).then(|| format!("{source:?}: got {got:?}, want {want:?}"))
            })
            .collect();
        assert!(mismatches.is_empty(), "{}", mismatches.join("\n"));
        // Without a source: the name, only when there are no size arguments.
        let bare = TypeName {
            name: "integer".to_owned(),
            arg1: None,
            arg2: None,
            source: None,
        };
        assert_eq!(bare.standard_type(), Some("INTEGER"));
        let sized = TypeName {
            arg1: Some("5".to_owned()),
            ..bare
        };
        assert_eq!(sized.standard_type(), None);
    }

    /// bd-eqzqs: a CAST's affinity is `sqlite3AffinityType` of its token as
    /// SQLite 3.54.1 reads it (`CAST('12.5' AS <type>)` answers in the
    /// comments): dequoted only when it starts with a quote, ASCII case
    /// folding, empty NUMERIC. The parsed words (`x INT`, `INTEGER`) would
    /// get the first four rows wrong.
    #[test]
    fn test_cast_affinity_reads_the_cast_token() {
        use TypeAffinity::{Blob, Integer, Numeric, Real, Text};
        let rows: &[(&str, &str, &str, TypeAffinity)] = &[
            // (source, words, cast type, affinity)
            ("\"x\"INT", "x INT", "x", Numeric), // 12.5
            ("'x' INT", "x INT", "x", Numeric),
            ("\u{131}nteger", "\u{131}nteger", "\u{131}nteger", Numeric), // 12.5
            ("\u{131}nt", "\u{131}nt", "\u{131}nt", Numeric),
            ("[INTEGER](5)", "INTEGER", "INTEGER", Integer), // 12
            ("'int'", "int", "int", Integer),                // 12
            ("x \"INT\"", "x INT", "x \"INT\"", Integer),
            ("\"TE\"\"XT\"", "TE\"XT", "TE\"XT", Numeric),
            ("VARCHAR ( 5 )", "VARCHAR", "VARCHAR ( 5 )", Text),
            ("FLOAT", "FLOAT", "FLOAT", Real),
            ("blob", "blob", "blob", Blob),
        ];
        let mismatches: Vec<String> = rows
            .iter()
            .filter_map(|(source, words, cast_type, affinity)| {
                let type_name = TypeName {
                    name: (*words).to_owned(),
                    arg1: None,
                    arg2: None,
                    source: Some((*source).to_owned()),
                };
                let got_type = type_name.cast_type().into_owned();
                let got = (got_type, type_name.cast_affinity());
                (got != ((*cast_type).to_owned(), *affinity))
                    .then(|| format!("{source:?}: got {got:?}, want {cast_type:?} {affinity:?}"))
            })
            .collect();
        assert!(mismatches.is_empty(), "{}", mismatches.join("\n"));
        // Without a source the words stand in; an empty CAST type is NUMERIC.
        let empty = TypeName {
            name: String::new(),
            arg1: None,
            arg2: None,
            source: None,
        };
        assert_eq!(empty.cast_affinity(), Numeric);
        let words = TypeName {
            name: "x INT".to_owned(),
            ..empty
        };
        assert_eq!(words.cast_affinity(), Integer);
    }

    #[test]
    fn test_frame_bound_variants() {
        let span = Span::ZERO;
        let _ = FrameBound::UnboundedPreceding;
        let _ = FrameBound::Preceding(Box::new(Expr::Literal(Literal::Integer(1), span)));
        let _ = FrameBound::CurrentRow;
        let _ = FrameBound::Following(Box::new(Expr::Literal(Literal::Integer(1), span)));
        let _ = FrameBound::UnboundedFollowing;
        assert_ne!(FrameBound::UnboundedPreceding, FrameBound::CurrentRow);
    }

    #[test]
    fn test_result_column_variants() {
        let span = Span::ZERO;
        let star = ResultColumn::Star;
        let table_star = ResultColumn::TableStar(QualifiedName::bare("t1"));
        let expr = ResultColumn::Expr {
            expr: Expr::Literal(Literal::Integer(1), span),
            alias: Some("one".to_owned()),
        };
        assert_ne!(star, table_star);
        assert!(matches!(expr, ResultColumn::Expr { alias: Some(_), .. }));
    }

    #[test]
    fn test_expr_eq_ignores_span() {
        // Two identical literal expressions at different source positions
        // must compare equal (spans are ignored).
        let a = Expr::Literal(Literal::Integer(42), Span::new(0, 2));
        let b = Expr::Literal(Literal::Integer(42), Span::new(100, 102));
        assert_eq!(a, b);

        // Same structure, different spans, nested binary op.
        let c = Expr::BinaryOp {
            left: Box::new(Expr::Column(ColumnRef::bare("x"), Span::new(0, 1))),
            op: BinaryOp::Gt,
            right: Box::new(Expr::Literal(Literal::Integer(0), Span::new(4, 5))),
            span: Span::new(0, 5),
        };
        let d = Expr::BinaryOp {
            left: Box::new(Expr::Column(ColumnRef::bare("x"), Span::new(50, 51))),
            op: BinaryOp::Gt,
            right: Box::new(Expr::Literal(Literal::Integer(0), Span::new(55, 56))),
            span: Span::new(50, 56),
        };
        assert_eq!(c, d);

        // Different values must still be unequal.
        let e = Expr::Literal(Literal::Integer(99), Span::ZERO);
        assert_ne!(a, e);
    }

    #[test]
    fn test_bound_outer_value_equality_preserves_storage_and_metadata() {
        let bound = |value, collation, affinity, span| Expr::BoundOuterValue {
            value,
            collation,
            affinity,
            span,
        };

        let integer = bound(
            SqliteValue::Integer(42),
            BoundCollation::Binary,
            Some(TypeAffinity::Integer),
            Span::new(0, 2),
        );
        let same_semantics = bound(
            SqliteValue::Integer(42),
            BoundCollation::Named("binary".to_owned()),
            Some(TypeAffinity::Integer),
            Span::new(100, 102),
        );
        assert_eq!(integer.span(), Span::new(0, 2));
        assert_eq!(integer, same_semantics);

        let real = bound(
            SqliteValue::Float(42.0),
            BoundCollation::Binary,
            Some(TypeAffinity::Integer),
            Span::ZERO,
        );
        assert_ne!(integer, real, "INTEGER and REAL storage must stay distinct");

        let nocase = bound(
            SqliteValue::Integer(42),
            BoundCollation::Named("NOCASE".to_owned()),
            Some(TypeAffinity::Integer),
            Span::ZERO,
        );
        assert_ne!(integer, nocase);

        let unspecified = bound(
            SqliteValue::Integer(42),
            BoundCollation::Unspecified,
            Some(TypeAffinity::Integer),
            Span::ZERO,
        );
        assert_ne!(integer, unspecified);
        assert_eq!(BoundCollation::Unspecified.as_name(), None);
        assert_eq!(BoundCollation::Binary.as_name(), Some("BINARY"));

        let numeric = bound(
            SqliteValue::Integer(42),
            BoundCollation::Binary,
            Some(TypeAffinity::Numeric),
            Span::ZERO,
        );
        assert_ne!(integer, numeric);
    }

    fn raise_abort() -> Expr {
        Expr::Raise {
            action: RaiseAction::Abort,
            message: Some(Box::new(Expr::Literal(
                Literal::String("boom".to_owned()),
                Span::ZERO,
            ))),
            span: Span::ZERO,
        }
    }

    fn int(value: i64) -> Expr {
        Expr::Literal(Literal::Integer(value), Span::ZERO)
    }

    fn col(name: &str) -> Expr {
        Expr::Column(ColumnRef::bare(name), Span::ZERO)
    }

    fn binary(left: Expr, op: BinaryOp, right: Expr) -> Expr {
        Expr::BinaryOp {
            left: Box::new(left),
            op,
            right: Box::new(right),
            span: Span::ZERO,
        }
    }

    #[test]
    fn contains_raise_finds_a_raise_in_any_operand_but_not_in_a_subquery() {
        assert!(raise_abort().contains_raise());
        assert!(binary(col("a"), BinaryOp::And, raise_abort()).contains_raise());
        let in_case = Expr::Case {
            operand: None,
            whens: vec![(col("a"), raise_abort())],
            else_expr: None,
            span: Span::ZERO,
        };
        assert!(in_case.contains_raise());
        let in_call = Expr::FunctionCall {
            name: "coalesce".to_owned(),
            args: FunctionArgs::List(vec![col("a"), raise_abort()]),
            distinct: false,
            order_by: vec![],
            filter: None,
            over: None,
            span: Span::ZERO,
        };
        assert!(in_call.contains_raise());

        assert!(!binary(col("a"), BinaryOp::Add, int(1)).contains_raise());
        let subquery = Expr::Subquery(
            Box::new(SelectStatement {
                with: None,
                body: SelectBody {
                    select: SelectCore::Values(vec![vec![raise_abort()]].into()),
                    compounds: vec![],
                },
                order_by: vec![],
                limit: None,
            }),
            Span::ZERO,
        );
        assert!(!subquery.contains_raise());
    }

    #[test]
    fn contains_subquery_covers_boolean_operands_and_implicit_in_relations() {
        let select = SelectStatement {
            with: None,
            body: SelectBody {
                select: SelectCore::Values(vec![vec![int(1)]].into()),
                compounds: vec![],
            },
            order_by: vec![],
            limit: None,
        };
        let scalar = Expr::Subquery(Box::new(select.clone()), Span::ZERO);
        let exists = Expr::Exists {
            subquery: Box::new(select.clone()),
            not: false,
            span: Span::ZERO,
        };
        for expr in [scalar.clone(), exists] {
            assert!(expr.contains_subquery());
            assert!(binary(col("a"), BinaryOp::Or, expr.clone()).contains_subquery());
            assert!(binary(int(0), BinaryOp::Or, expr.clone()).contains_subquery());
            assert!(binary(int(1), BinaryOp::And, expr.clone()).contains_subquery());
            assert!(
                binary(
                    Expr::Literal(Literal::Null, Span::ZERO),
                    BinaryOp::And,
                    expr.clone(),
                )
                .contains_subquery()
            );
            for eliminated in [
                binary(int(0), BinaryOp::And, expr.clone()),
                binary(expr, BinaryOp::And, int(0)),
            ] {
                assert!(!eliminated.contains_subquery());
                assert!(!binary(eliminated, BinaryOp::Or, col("a")).contains_subquery());
            }
        }
        for set in [
            InSet::Subquery(Box::new(select)),
            InSet::Table(QualifiedName::bare("t")),
            InSet::List(vec![scalar.clone()]),
        ] {
            assert!(
                Expr::In {
                    expr: Box::new(col("a")),
                    set,
                    not: false,
                    span: Span::ZERO,
                }
                .contains_subquery()
            );
        }
        let nested = Expr::Case {
            operand: Some(Box::new(col("a"))),
            whens: vec![(int(1), scalar.clone())],
            else_expr: Some(Box::new(int(0))),
            span: Span::ZERO,
        };
        assert!(nested.contains_subquery());
        assert!(!binary(col("a"), BinaryOp::Or, int(1)).contains_subquery());
        assert!(
            !Expr::In {
                expr: Box::new(scalar),
                set: InSet::List(vec![]),
                not: true,
                span: Span::ZERO,
            }
            .contains_subquery()
        );
    }

    #[test]
    fn a_condition_proves_its_operand_not_null_as_in_sqlite() {
        let is_x = |expr: &Expr| *expr == col("x");
        let list = |values: Vec<Expr>, not: bool| Expr::In {
            expr: Box::new(col("x")),
            set: InSet::List(values),
            not,
            span: Span::ZERO,
        };
        let between = |not: bool| Expr::Between {
            expr: Box::new(int(3)),
            low: Box::new(int(1)),
            high: Box::new(col("x")),
            not,
            span: Span::ZERO,
        };
        let unary = |op: UnaryOp, expr: Expr| Expr::UnaryOp {
            op,
            expr: Box::new(expr),
            span: Span::ZERO,
        };
        let x_is = |value: i64| binary(col("x"), BinaryOp::Eq, int(value));
        let x_times = binary(col("x"), BinaryOp::Multiply, int(2));
        // Each measured on SQLite 3.54.1, which reads an index WHERE x IS NOT
        // NULL for the first group and never for the second.
        for proof in [
            col("x"),
            x_is(5),
            binary(int(5), BinaryOp::Lt, col("x")),
            binary(x_times.clone(), BinaryOp::Eq, int(4)),
            x_times,
            unary(UnaryOp::Not, x_is(5)),
            list(vec![int(1)], false),
            list(vec![int(1), int(2)], true),
            binary(list(vec![int(1)], false), BinaryOp::Eq, int(0)),
            between(false),
            binary(
                x_is(1),
                BinaryOp::Or,
                binary(x_is(2), BinaryOp::Or, x_is(3)),
            ),
        ] {
            assert!(proof.is_true_only_if_not_null(is_x), "{proof:?}");
        }
        for other in [
            col("y"),
            binary(col("x"), BinaryOp::Is, int(5)),
            // An empty list compares nothing: true even of NULL.
            list(vec![], true),
            list(vec![], false),
            // `NULL BETWEEN 9 AND 1` is false, so its opposite is true.
            between(true),
            unary(UnaryOp::Not, between(false)),
            binary(between(false), BinaryOp::Eq, int(0)),
            binary(
                x_is(1),
                BinaryOp::Or,
                binary(col("y"), BinaryOp::Eq, int(1)),
            ),
            binary(
                binary(x_is(1), BinaryOp::And, x_is(2)),
                BinaryOp::Eq,
                int(1),
            ),
        ] {
            assert!(!other.is_true_only_if_not_null(is_x), "{other:?}");
        }
    }

    #[test]
    fn contains_subquery_covers_function_and_window_expressions() {
        let subquery = Expr::Subquery(
            Box::new(SelectStatement {
                with: None,
                body: SelectBody {
                    select: SelectCore::Values(vec![vec![int(1)]].into()),
                    compounds: vec![],
                },
                order_by: vec![],
                limit: None,
            }),
            Span::ZERO,
        );
        let ordering = |expr| OrderingTerm {
            expr,
            direction: None,
            nulls: None,
        };
        for location in 0..7 {
            let expr = Expr::FunctionCall {
                name: "sum".to_owned(),
                args: FunctionArgs::List(vec![if location == 0 {
                    subquery.clone()
                } else {
                    col("a")
                }]),
                distinct: false,
                order_by: (location == 1)
                    .then(|| ordering(subquery.clone()))
                    .into_iter()
                    .collect(),
                filter: (location == 2).then(|| Box::new(subquery.clone())),
                over: Some(WindowSpec {
                    window_ref: None,
                    partition_by: (location == 3)
                        .then(|| subquery.clone())
                        .into_iter()
                        .collect(),
                    order_by: (location == 4)
                        .then(|| ordering(subquery.clone()))
                        .into_iter()
                        .collect(),
                    frame: Some(FrameSpec {
                        frame_type: FrameType::Rows,
                        start: if location == 5 {
                            FrameBound::Preceding(Box::new(subquery.clone()))
                        } else {
                            FrameBound::UnboundedPreceding
                        },
                        end: (location == 6)
                            .then(|| FrameBound::Following(Box::new(subquery.clone()))),
                        exclude: None,
                    }),
                }),
                span: Span::ZERO,
            };
            assert!(expr.contains_subquery(), "function location {location}");
        }
    }

    #[test]
    fn simplified_and_or_drops_only_what_a_true_or_false_literal_decides() {
        // Pinned against SQLite 3.54.1: outside a trigger each of these is
        // accepted only because the RAISE operand is never coded.
        let and_zero = binary(raise_abort(), BinaryOp::And, int(0));
        assert_eq!(and_zero.simplified_and_or(), &int(0));
        let zero_and = binary(int(0), BinaryOp::And, raise_abort());
        assert_eq!(zero_and.simplified_and_or(), &int(0));
        let true_or = binary(
            Expr::Literal(Literal::True, Span::ZERO),
            BinaryOp::Or,
            raise_abort(),
        );
        assert_eq!(
            true_or.simplified_and_or(),
            &Expr::Literal(Literal::True, Span::ZERO)
        );
        let or_seven = binary(raise_abort(), BinaryOp::Or, int(7));
        assert_eq!(or_seven.simplified_and_or(), &int(7));
        // The other operand is kept: `x AND 1` is x, `0 OR x` is x.
        assert_eq!(
            binary(col("a"), BinaryOp::And, int(1)).simplified_and_or(),
            &col("a")
        );
        assert_eq!(
            binary(int(0), BinaryOp::Or, col("a")).simplified_and_or(),
            &col("a")
        );
        // Children first: (0 OR 1) simplifies to 1, which decides the OR.
        let nested = binary(
            binary(int(0), BinaryOp::Or, int(1)),
            BinaryOp::Or,
            raise_abort(),
        );
        assert_eq!(nested.simplified_and_or(), &int(1));
        // (1 OR 0) simplifies to 1, which keeps the RAISE of the AND.
        let keeps_raise = binary(
            binary(int(1), BinaryOp::Or, int(0)),
            BinaryOp::And,
            raise_abort(),
        );
        assert_eq!(keeps_raise.simplified_and_or(), &raise_abort());

        // Nothing to drop: the expression itself. SQLite marks neither `-1`
        // (a negation) nor 5000000000 (wider than 32 bits) always-true, nor a
        // REAL or TEXT operand, and it simplifies only AND / OR.
        let unchanged = [
            binary(col("a"), BinaryOp::And, raise_abort()),
            binary(
                Expr::UnaryOp {
                    op: UnaryOp::Negate,
                    expr: Box::new(int(1)),
                    span: Span::ZERO,
                },
                BinaryOp::Or,
                raise_abort(),
            ),
            binary(int(5_000_000_000), BinaryOp::Or, raise_abort()),
            binary(
                Expr::Literal(Literal::Float(1.0), Span::ZERO),
                BinaryOp::Or,
                raise_abort(),
            ),
            binary(
                Expr::Literal(Literal::String("1".to_owned()), Span::ZERO),
                BinaryOp::Or,
                raise_abort(),
            ),
            binary(int(0), BinaryOp::Add, raise_abort()),
        ];
        for expr in &unchanged {
            assert!(
                std::ptr::eq(expr.simplified_and_or(), expr),
                "{expr:?} must not simplify"
            );
        }
        let not_and_or = raise_abort();
        assert!(std::ptr::eq(
            not_and_or.simplified_and_or(),
            &raw const not_and_or
        ));
    }

    #[test]
    fn and_folds_to_zero_only_on_an_integer_zero_with_no_function_call() {
        let call = |name: &str, args: Vec<Expr>| Expr::FunctionCall {
            name: name.to_owned(),
            args: FunctionArgs::List(args),
            distinct: false,
            order_by: Vec::new(),
            filter: None,
            over: None,
            span: Span::ZERO,
        };
        // Pinned against SQLite 3.54.1 (UPDATE ... WHERE <expr> outside a
        // trigger is accepted exactly when the AND folds).
        let folds = [
            binary(int(0), BinaryOp::And, raise_abort()),
            binary(raise_abort(), BinaryOp::And, int(0)),
            // (a = 1 AND 0) folds first, then the outer AND.
            binary(
                binary(
                    binary(col("a"), BinaryOp::Eq, int(1)),
                    BinaryOp::And,
                    int(0),
                ),
                BinaryOp::And,
                raise_abort(),
            ),
            binary(
                int(0),
                BinaryOp::And,
                binary(col("a"), BinaryOp::And, raise_abort()),
            ),
        ];
        for expr in &folds {
            assert!(expr.and_folds_to_zero(), "{expr:?} must fold");
        }
        let stays = [
            // FALSE is not a literal yet when the parser folds.
            binary(
                Expr::Literal(Literal::False, Span::ZERO),
                BinaryOp::And,
                raise_abort(),
            ),
            binary(int(1), BinaryOp::And, raise_abort()),
            binary(
                Expr::Literal(Literal::Float(0.0), Span::ZERO),
                BinaryOp::And,
                raise_abort(),
            ),
            // A function call anywhere in either operand blocks the fold.
            binary(
                int(0),
                BinaryOp::And,
                call(
                    "coalesce",
                    vec![Expr::Literal(Literal::Null, Span::ZERO), raise_abort()],
                ),
            ),
            binary(
                binary(
                    binary(call("abs", vec![col("a")]), BinaryOp::Eq, int(1)),
                    BinaryOp::And,
                    int(0),
                ),
                BinaryOp::And,
                raise_abort(),
            ),
            binary(
                int(0),
                BinaryOp::And,
                Expr::Like {
                    expr: Box::new(raise_abort()),
                    pattern: Box::new(col("p")),
                    escape: None,
                    op: LikeOp::Like,
                    not: false,
                    span: Span::ZERO,
                },
            ),
            binary(int(0), BinaryOp::Or, raise_abort()),
        ];
        for expr in &stays {
            assert!(!expr.and_folds_to_zero(), "{expr:?} must not fold");
        }
        // A function inside a subquery is the subquery's own.
        let exists_abs = Expr::Exists {
            subquery: Box::new(SelectStatement {
                with: None,
                body: SelectBody {
                    select: SelectCore::Select {
                        distinct: Distinctness::All,
                        columns: vec![ResultColumn::Expr {
                            expr: call("abs", vec![int(1)]),
                            alias: None,
                        }],
                        from: None,
                        where_clause: None,
                        group_by: Vec::new(),
                        having: None,
                        windows: Vec::new(),
                    },
                    compounds: Vec::new(),
                },
                order_by: Vec::new(),
                limit: None,
            }),
            not: false,
            span: Span::ZERO,
        };
        assert!(!exists_abs.calls_function());
        assert!(Expr::Literal(Literal::CurrentTimestamp, Span::ZERO).calls_function());
        assert!(!raise_abort().calls_function());
    }

    #[test]
    fn first_column_ref_skips_an_and_the_parser_folds() {
        let abs = |arg: Expr| Expr::FunctionCall {
            name: "abs".to_owned(),
            args: FunctionArgs::List(vec![arg]),
            distinct: false,
            order_by: Vec::new(),
            filter: None,
            over: None,
            span: Span::ZERO,
        };
        let name = |expr: &Expr| expr.first_column_ref().map(|c| c.column.clone());
        // bd-ihfr0, pinned against SQLite 3.54.1: `SELECT 0 AND nosuch AND
        // abs(1)` is 0, because `0 AND nosuch` became 0 before resolution.
        let folded_inner = binary(
            binary(int(0), BinaryOp::And, col("nosuch")),
            BinaryOp::And,
            abs(int(1)),
        );
        assert_eq!(name(&folded_inner), None);
        assert_eq!(name(&binary(int(0), BinaryOp::And, col("nosuch"))), None);
        // A function call keeps the AND, so its names are resolved:
        // `SELECT 0 AND abs(nosuch)` fails on `nosuch`.
        let kept = binary(int(0), BinaryOp::And, abs(col("nosuch")));
        assert_eq!(name(&kept).as_deref(), Some("nosuch"));
        // The first name in text order wins, past a folded AND.
        let after_folded = binary(
            binary(int(0), BinaryOp::And, col("gone")),
            BinaryOp::Or,
            binary(col("kept"), BinaryOp::And, abs(col("later"))),
        );
        assert_eq!(name(&after_folded).as_deref(), Some("kept"));
    }

    #[test]
    fn mark_outer_join_on_keeps_each_operand_outside_subqueries() {
        let call = |args: Vec<Expr>| Expr::FunctionCall {
            name: "json_extract".to_owned(),
            args: FunctionArgs::List(args),
            distinct: false,
            order_by: Vec::new(),
            filter: None,
            over: None,
            span: Span::ZERO,
        };
        let plus = |expr: Expr| Expr::UnaryOp {
            op: UnaryOp::Plus,
            expr: Box::new(expr),
            span: Span::ZERO,
        };
        let truth = || Expr::Literal(Literal::True, Span::ZERO);
        let marked = |mut expr: Expr| {
            expr.mark_outer_join_on();
            expr
        };

        // `E OR 1` and `FALSE AND E` keep E: no literal decides them any more.
        let on = marked(binary(call(vec![col("b")]), BinaryOp::Or, int(1)));
        assert_eq!(on, binary(call(vec![col("b")]), BinaryOp::Or, plus(int(1))));
        assert!(std::ptr::eq(on.simplified_and_or(), &raw const on));
        let falsity = Expr::Literal(Literal::False, Span::ZERO);
        let on = marked(binary(falsity.clone(), BinaryOp::And, call(vec![col("b")])));
        assert_eq!(
            on,
            binary(plus(falsity), BinaryOp::And, call(vec![col("b")]))
        );

        // The mark reaches a CASE arm, a function argument and an IN list.
        let case = |when: Expr| Expr::Case {
            operand: None,
            whens: vec![(when, int(1))],
            else_expr: None,
            span: Span::ZERO,
        };
        assert_eq!(
            marked(case(binary(col("x"), BinaryOp::And, truth()))),
            case(binary(col("x"), BinaryOp::And, plus(truth())))
        );
        assert_eq!(
            marked(call(vec![binary(int(7), BinaryOp::Or, col("x"))])),
            call(vec![binary(plus(int(7)), BinaryOp::Or, col("x"))])
        );
        let in_list = |value: Expr| Expr::In {
            expr: Box::new(col("c")),
            set: InSet::List(vec![value, int(5)]),
            not: false,
            span: Span::ZERO,
        };
        assert_eq!(
            marked(in_list(binary(col("x"), BinaryOp::Or, int(1)))),
            in_list(binary(col("x"), BinaryOp::Or, plus(int(1))))
        );

        // Not a subquery's body: `(SELECT x OR 1)` still drops x.
        let subquery = Expr::Subquery(
            Box::new(SelectStatement {
                with: None,
                body: SelectBody {
                    select: SelectCore::Values(
                        vec![vec![binary(col("x"), BinaryOp::Or, int(1))]].into(),
                    ),
                    compounds: vec![],
                },
                order_by: vec![],
                limit: None,
            }),
            Span::ZERO,
        );
        assert_eq!(marked(subquery.clone()), subquery);

        // What is not an always-true / always-false literal is left alone, and
        // so is an operator other than AND / OR.
        for kept in [
            binary(col("x"), BinaryOp::Or, int(4_294_967_296)),
            binary(
                col("x"),
                BinaryOp::Or,
                Expr::Literal(Literal::Float(2.5), Span::ZERO),
            ),
            binary(
                col("x"),
                BinaryOp::Or,
                Expr::UnaryOp {
                    op: UnaryOp::Negate,
                    expr: Box::new(int(1)),
                    span: Span::ZERO,
                },
            ),
            binary(col("x"), BinaryOp::Eq, int(1)),
        ] {
            assert_eq!(marked(kept.clone()), kept);
        }

        // The parser folds `a = 1 AND 0` to 0 before SQLite marks the tree, so
        // the 0 is marked like any literal, and a folding root is that 0.
        let folded = binary(
            binary(col("a"), BinaryOp::Eq, int(1)),
            BinaryOp::And,
            int(0),
        );
        assert_eq!(
            marked(binary(folded.clone(), BinaryOp::Or, call(vec![col("b")]))),
            binary(plus(int(0)), BinaryOp::Or, call(vec![col("b")]))
        );
        assert_eq!(marked(folded), int(0));
    }

    #[test]
    fn codes_raise_skips_only_what_and_or_simplification_drops() {
        let call = |name: &str, args: Vec<Expr>| Expr::FunctionCall {
            name: name.to_owned(),
            args: FunctionArgs::List(args),
            distinct: false,
            order_by: Vec::new(),
            filter: None,
            over: None,
            span: Span::ZERO,
        };
        // Pinned against SQLite 3.54.1 (CREATE INDEX f(<expr>) and a VIRTUAL
        // generated column refuse exactly these).
        let coded = [
            raise_abort(),
            binary(col("a"), BinaryOp::Or, raise_abort()),
            binary(
                Expr::UnaryOp {
                    op: UnaryOp::Negate,
                    expr: Box::new(int(1)),
                    span: Span::ZERO,
                },
                BinaryOp::Or,
                raise_abort(),
            ),
            // A lazily evaluated argument is still coded.
            call("coalesce", vec![col("a"), raise_abort()]),
            Expr::Case {
                operand: None,
                whens: vec![(int(0), raise_abort())],
                else_expr: None,
                span: Span::ZERO,
            },
        ];
        for expr in &coded {
            assert!(expr.codes_raise(), "{expr:?} codes its RAISE");
        }
        let dropped = [
            binary(int(0), BinaryOp::And, raise_abort()),
            binary(
                Expr::Literal(Literal::False, Span::ZERO),
                BinaryOp::And,
                raise_abort(),
            ),
            binary(int(1), BinaryOp::Or, raise_abort()),
            call("abs", vec![binary(int(0), BinaryOp::And, raise_abort())]),
            col("a"),
        ];
        for expr in &dropped {
            assert!(!expr.codes_raise(), "{expr:?} codes no RAISE");
        }
        // bd-rurdt: a function call inside RAISE's dynamic message expression
        // sets EP_HasFunc in SQLite, preventing `0 AND RAISE(ABORT, abs(1))`
        // from folding in WHERE (`and_folds_to_zero()` is false), while value
        // context (`codes_raise()` / `simplified_and_or()`) still drops it.
        let raise_with_func_msg = Expr::Raise {
            action: RaiseAction::Abort,
            message: Some(Box::new(call("abs", vec![int(1)]))),
            span: Span::ZERO,
        };
        let zero_and_func_raise = binary(int(0), BinaryOp::And, raise_with_func_msg);
        assert!(zero_and_func_raise.calls_function());
        assert!(!zero_and_func_raise.and_folds_to_zero());
        assert!(!zero_and_func_raise.codes_raise());

        // Dynamic RAISE message renders back as SQL expression via Display.
        let dyn_raise = Expr::Raise {
            action: RaiseAction::Abort,
            message: Some(Box::new(binary(
                Expr::Literal(Literal::String("neg ".to_owned()), Span::ZERO),
                BinaryOp::Concat,
                Expr::Column(ColumnRef::qualified("new", "v"), Span::ZERO),
            ))),
            span: Span::ZERO,
        };
        assert_eq!(dyn_raise.to_string(), "RAISE(ABORT, 'neg ' || new.v)");
    }

    #[test]
    fn coded_operands_follow_stock_coding_order() {
        // Pinned against SQLite 3.54.1: CREATE TABLE's closing SELECT * names
        // the last generated column loop it codes, so the order shows
        // (`g AS (h LIKE k)` with h and k each naming g fails on "g").
        let names = |expr: &Expr| -> Vec<String> {
            expr.coded_operands()
                .into_iter()
                .map(|operand| match operand {
                    Expr::Column(column, _) => column.column.to_string(),
                    other => format!("{other:?}"),
                })
                .collect()
        };
        for (op, escape) in [
            (LikeOp::Like, Some(col("e"))),
            (LikeOp::Glob, None),
            (LikeOp::Match, None),
            (LikeOp::Regexp, None),
        ] {
            let expected: &[&str] = if escape.is_some() {
                &["p", "x", "e"]
            } else {
                &["p", "x"]
            };
            let like = Expr::Like {
                expr: Box::new(col("x")),
                pattern: Box::new(col("p")),
                escape: escape.map(Box::new),
                op,
                not: false,
                span: Span::ZERO,
            };
            assert_eq!(names(&like), expected, "{op:?}: the pattern is coded first");
        }
        // An AND / OR codes what its simplification keeps, and nothing for a
        // dropped operand.
        assert_eq!(
            names(&binary(col("a"), BinaryOp::And, col("b"))),
            ["a", "b"]
        );
        assert_eq!(names(&binary(col("a"), BinaryOp::Or, int(0))), ["a"]);
        let folded = binary(col("a"), BinaryOp::And, int(0));
        assert_eq!(folded.coded_operands(), [&int(0)]);
        // A function codes its arguments in order, not its FILTER.
        let call = Expr::FunctionCall {
            name: "f".to_owned(),
            args: FunctionArgs::List(vec![col("b"), col("a")]),
            distinct: false,
            order_by: Vec::new(),
            filter: Some(Box::new(col("z"))),
            over: None,
            span: Span::ZERO,
        };
        assert_eq!(names(&call), ["b", "a"]);
        // Everything else codes its operands in text order.
        let case = Expr::Case {
            operand: Some(Box::new(col("o"))),
            whens: vec![(col("w"), col("t"))],
            else_expr: Some(Box::new(col("e"))),
            span: Span::ZERO,
        };
        assert_eq!(names(&case), ["o", "w", "t", "e"]);
        // A RAISE codes its message, which is an expression; IGNORE has none.
        assert_eq!(
            raise_abort().coded_operands(),
            [&Expr::Literal(
                Literal::String("boom".to_owned()),
                Span::ZERO
            )]
        );
        let ignore = Expr::Raise {
            action: RaiseAction::Ignore,
            message: None,
            span: Span::ZERO,
        };
        assert!(ignore.coded_operands().is_empty());
    }
}
