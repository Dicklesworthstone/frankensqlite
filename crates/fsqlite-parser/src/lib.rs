// bd-2tu6: §10.1–10.2 SQL Lexer and Parser
//
// Hand-written SQL statement parser with an explicit heap-backed Pratt/SELECT
// state machine. Produces an AST from `fsqlite-ast`.

pub mod expr;
pub mod lexer;
pub mod parser;
pub mod semantic;
pub mod token;

pub use lexer::{
    BindParameterSlots, Lexer, TokenizeDurationSecondsHistogram, TokenizeMetricsSnapshot,
    bind_parameter_slots, reset_tokenize_metrics, set_force_interner_scan_bench,
    set_tokenize_metrics_enabled, tokenize_metrics_enabled, tokenize_metrics_snapshot,
};
pub use parser::{
    DoubleQuotedNames, ParseError, ParseErrorKind, ParseMetricsSnapshot, Parser,
    StatementParseScratch, default_id_spelling, double_quoted_strings,
    parse_first_statement_with_tail, parse_metrics_enabled, parse_metrics_snapshot,
    parse_single_statement_with_scratch, parse_statements_with_scratch, reset_parse_metrics,
    set_parse_metrics_enabled, with_single_quoted_strings,
};
pub use semantic::{
    ColumnDef as SemanticColumnDef, FunctionArity, ResolveResult, Resolver, Schema, Scope,
    SemanticError, SemanticErrorKind, SemanticMetricsSnapshot, TableDef as SemanticTableDef,
    reset_semantic_metrics, semantic_metrics_snapshot,
};

pub use token::{Token, TokenKind};
