// The `#[cfg(test)]` module drives deeply nested engine futures through
// `run_test`; the default 128 is not enough for the trait-solver queries those
// generate. Harmless for the binary itself (the limit is a compiler budget).
#![recursion_limit = "512"]
// bd-h9o9r: the CLI drives fsqlite-core's deliberately non-`Send`, deeply
// nested engine futures (the same nesting behind the recursion_limit
// above); `future_not_send` and `large_futures` contradict that design —
// see fsqlite-core/src/lib.rs for the full rationale, including why boxing
// was rejected by the perf ledger. Pre-existing cache-masked redness (68
// findings on untouched main), same family as the rest of the chain.
#![allow(clippy::future_not_send)]
#![allow(clippy::large_futures)]

use std::borrow::Cow;
use std::collections::HashMap;
use std::ffi::{OsStr, OsString};
use std::fmt::Write as _;
use std::future::Future;
use std::io::{self, BufRead, ErrorKind, IsTerminal, Write};
use std::path::Path;
use std::pin::Pin;

use fsqlite::{Connection, FrankenError, Row, SqliteValue};
use fsqlite_core::decode_proofs::{
    DECODE_PROOF_SCHEMA_VERSION_V1, DEFAULT_DECODE_PROOF_POLICY_ID, DEFAULT_DECODE_PROOF_SLACK,
    DecodeProofVerificationConfig, EcsDecodeProof, RejectedSymbol, SymbolDigest,
};
use fsqlite_parser::lexer::{Lexer, bind_parameter_slots};
use fsqlite_parser::{Parser, TokenKind};
use fsqlite_types::cx::{CancelReason, Cx};
use fsqlite_types::value::format_sqlite_float_g;
use serde::Deserialize;

const DEFAULT_DB_PATH: &str = ":memory:";
const PROMPT_PRIMARY: &str = "fsqlite> ";
const PROMPT_CONTINUATION: &str = "   ...> ";
const DEFAULT_VERIFY_POLICY_ID: u32 = DEFAULT_DECODE_PROOF_POLICY_ID;
const DEFAULT_VERIFY_SLACK: u32 = DEFAULT_DECODE_PROOF_SLACK;
const ANSI_RESET: &str = "\x1b[0m";
const ANSI_BOLD_CYAN: &str = "\x1b[1;36m";
const ANSI_BOLD_BLUE: &str = "\x1b[1;34m";
const ANSI_GREEN: &str = "\x1b[32m";
const ANSI_MAGENTA: &str = "\x1b[35m";
const ANSI_YELLOW: &str = "\x1b[33m";
const ANSI_DIM: &str = "\x1b[2m";

// Each flag is one of stock sqlite3's independent command-line options.
#[allow(clippy::struct_excessive_bools)]
#[derive(Debug, Clone, PartialEq, Eq)]
struct CliOptions {
    db_path: String,
    command: Option<String>,
    /// Stock `sqlite3 FILENAME [SQL...]`: arguments after the database path,
    /// each run as its own command.
    sql_args: Vec<String>,
    init_path: Option<String>,
    verify_proof_path: Option<String>,
    verify_policy_id: u32,
    verify_slack: u32,
    force_batch: bool,
    /// `-bail`: stop at the first error, as `.bail on` does.
    bail: bool,
    show_help: bool,
    show_version: bool,
}

#[derive(Debug, Deserialize)]
struct VerifyProofInput {
    proof: EcsDecodeProof,
    #[serde(default)]
    symbol_digests: Vec<SymbolDigest>,
    #[serde(default)]
    rejected_symbols: Vec<RejectedSymbol>,
    #[serde(default)]
    expected_policy_id: Option<u32>,
    #[serde(default)]
    decode_success_slack: Option<u32>,
}

#[derive(Clone, Copy)]
enum ShellInput<'a> {
    /// An interactive .read inherits the caller's cancellation scope.
    Script(Option<&'a Cx>),
    Prompt,
    Editor,
}

#[derive(Clone, Copy)]
struct ShellOptions<'a> {
    input: ShellInput<'a>,
    colorize_prompts: bool,
    fail_on_error: bool,
}

impl<'a> ShellOptions<'a> {
    #[cfg(test)]
    const fn interactive() -> Self {
        Self {
            input: ShellInput::Prompt,
            colorize_prompts: false,
            fail_on_error: false,
        }
    }

    const fn batch() -> Self {
        Self {
            input: ShellInput::Script(None),
            colorize_prompts: false,
            fail_on_error: true,
        }
    }

    const fn nested_script(self, operation: Option<&Cx>) -> ShellOptions<'_> {
        ShellOptions {
            input: ShellInput::Script(operation),
            colorize_prompts: self.colorize_prompts,
            fail_on_error: self.fail_on_error,
        }
    }

    const fn script_operation(self) -> Option<&'a Cx> {
        match self.input {
            ShellInput::Script(operation) => operation,
            ShellInput::Editor | ShellInput::Prompt => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum OutputMode {
    /// `.mode list` and `.mode tabs`: each value followed by the column
    /// separator, or by the row separator after the last one (shell.c
    /// `MODE_List`; stock's `tabs` is list mode with a tab separator).
    List,
    Column,
    Table,
    Markdown,
    /// `.mode csv`: list layout with RFC 4180 field quoting.
    Csv,
    Line,
    /// `.mode quote`: SQL-literal rendering (text `'..'`, blob `X'..'`, NULL
    /// bare, numbers bare) with a comma separator — matches sqlite3's quote
    /// mode, the format oracle-comparison tooling reads back.
    Quote,
    /// `.mode insert ?TABLE?`: one `INSERT INTO` statement per row (shell.c
    /// `MODE_Insert`).
    Insert,
    /// `.mode json`: each statement's rows as one JSON array of objects
    /// (shell.c `MODE_Json`).
    Json,
}

/// The modes `.mode` accepts, for its error messages.
const OUTPUT_MODE_NAMES: &str =
    "list, column, table, markdown, csv, tabs, line, quote, insert, json";

/// The stock shell keeps the `.separator` and `.nullvalue` strings in 20-byte
/// buffers (`colSeparator[20]`, `rowSeparator[20]` and `nullValue[20]` in
/// shell.c's `ShellState`) filled with `"%.*s"`, so only their first 19 bytes
/// take effect.
const SHELL_STRING_SETTING_MAX_BYTES: usize = 19;

/// `value` cut to the bytes a stock shell string setting keeps.
fn shell_string_setting(value: &[u8]) -> Vec<u8> {
    value[..value.len().min(SHELL_STRING_SETTING_MAX_BYTES)].to_vec()
}

/// Whether `.parameter` has made its table on this connection. Until it has,
/// no statement looks there for the values of its parameters.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ParameterTable {
    Missing,
    Made,
}

// Each flag is one of stock sqlite3's independent shell settings.
#[allow(clippy::struct_excessive_bools)]
#[derive(Debug, Clone, PartialEq, Eq)]
struct OutputOptions {
    mode: OutputMode,
    headers: bool,
    headers_explicit: bool,
    /// `.timer on`: print stock sqlite3's `Run Time:` line after each statement.
    timer: bool,
    /// `.echo on` (stock `MFLG_ECHO`): write each line of input, and each SQL
    /// batch before it runs, to the output first.
    echo: bool,
    /// `.changes on` (stock `SHFLG_CountChanges`): after each SQL batch that
    /// succeeds, write `changes: N   total_changes: M`.
    count_changes: bool,
    /// `.bail on` or `-bail` (stock `bail_on_error`): a script stops at its
    /// first error. The terminal's own input never does.
    bail: bool,
    /// Written between the values of a row in list, csv and quote modes
    /// (`.separator COL`).
    column_separator: Vec<u8>,
    /// Written after each row in list, csv and quote modes, and after each
    /// line of line mode (`.separator COL ROW`).
    row_separator: Vec<u8>,
    /// What list, column, line and csv modes print for NULL (`.nullvalue`).
    null_value: Vec<u8>,
    /// The table `.mode insert` names, already quoted as stock's
    /// `set_table_name` quotes it.
    insert_table: Vec<u8>,
    parameter_table: ParameterTable,
}

impl Default for OutputOptions {
    fn default() -> Self {
        Self {
            mode: OutputMode::List,
            headers: false,
            headers_explicit: false,
            timer: false,
            echo: false,
            count_changes: false,
            bail: false,
            // sqlite3's default list mode joins columns with a bare `|`
            // (`SEP_Column`), which its oracle-diff tooling reads back.
            column_separator: b"|".to_vec(),
            row_separator: b"\n".to_vec(),
            null_value: Vec::new(),
            insert_table: quote_shell_identifier(b"table"),
            parameter_table: ParameterTable::Missing,
        }
    }
}

impl OutputOptions {
    /// Stock `.mode NAME ?TABLE?` (shell.c `do_meta_command`, `mode`): select
    /// the mode and reset the separators it owns. `list` restores `|` and a
    /// newline, `csv` sets `,` and CRLF, `quote` sets `,` and a newline, `tabs`
    /// is list mode with a tab between columns (the row separator stays),
    /// `line` and `column` reset only the row separator, and `insert` names
    /// `table`, or `table` itself when none is given. Returns `false`, changing
    /// nothing, for a mode this shell does not have.
    fn set_mode(&mut self, name: &str, table: Option<&[u8]>) -> bool {
        match name.to_ascii_lowercase().as_str() {
            "line" | "lines" => {
                self.mode = OutputMode::Line;
                self.row_separator = b"\n".to_vec();
            }
            "column" | "columns" => {
                self.mode = OutputMode::Column;
                if !self.headers_explicit {
                    self.headers = true;
                }
                self.row_separator = b"\n".to_vec();
            }
            // Both grid modes always print a header, without changing the
            // .headers setting used when switching back to a delimited mode.
            "table" => self.mode = OutputMode::Table,
            "markdown" => self.mode = OutputMode::Markdown,
            "list" => {
                self.mode = OutputMode::List;
                self.column_separator = b"|".to_vec();
                self.row_separator = b"\n".to_vec();
            }
            "csv" => {
                // bd-dx29q: csv records end with CRLF (RFC 4180 / sqlite3).
                self.mode = OutputMode::Csv;
                self.column_separator = b",".to_vec();
                self.row_separator = b"\r\n".to_vec();
            }
            "tabs" | "tab" => {
                self.mode = OutputMode::List;
                self.column_separator = b"\t".to_vec();
            }
            "quote" => {
                self.mode = OutputMode::Quote;
                self.column_separator = b",".to_vec();
                self.row_separator = b"\n".to_vec();
            }
            "insert" => {
                self.mode = OutputMode::Insert;
                self.insert_table = quote_shell_identifier(table.unwrap_or(b"table"));
            }
            "json" => self.mode = OutputMode::Json,
            _ => return false,
        }
        true
    }
}

/// SQLite's keywords as `sqlite3_keyword_check` knows them: the
/// tool/mkkeywordhash.c table without the optional `WITHIN`, sorted.
const SQLITE_KEYWORDS: [&str; 147] = [
    "ABORT",
    "ACTION",
    "ADD",
    "AFTER",
    "ALL",
    "ALTER",
    "ALWAYS",
    "ANALYZE",
    "AND",
    "AS",
    "ASC",
    "ATTACH",
    "AUTOINCREMENT",
    "BEFORE",
    "BEGIN",
    "BETWEEN",
    "BY",
    "CASCADE",
    "CASE",
    "CAST",
    "CHECK",
    "COLLATE",
    "COLUMN",
    "COMMIT",
    "CONFLICT",
    "CONSTRAINT",
    "CREATE",
    "CROSS",
    "CURRENT",
    "CURRENT_DATE",
    "CURRENT_TIME",
    "CURRENT_TIMESTAMP",
    "DATABASE",
    "DEFAULT",
    "DEFERRABLE",
    "DEFERRED",
    "DELETE",
    "DESC",
    "DETACH",
    "DISTINCT",
    "DO",
    "DROP",
    "EACH",
    "ELSE",
    "END",
    "ESCAPE",
    "EXCEPT",
    "EXCLUDE",
    "EXCLUSIVE",
    "EXISTS",
    "EXPLAIN",
    "FAIL",
    "FILTER",
    "FIRST",
    "FOLLOWING",
    "FOR",
    "FOREIGN",
    "FROM",
    "FULL",
    "GENERATED",
    "GLOB",
    "GROUP",
    "GROUPS",
    "HAVING",
    "IF",
    "IGNORE",
    "IMMEDIATE",
    "IN",
    "INDEX",
    "INDEXED",
    "INITIALLY",
    "INNER",
    "INSERT",
    "INSTEAD",
    "INTERSECT",
    "INTO",
    "IS",
    "ISNULL",
    "JOIN",
    "KEY",
    "LAST",
    "LEFT",
    "LIKE",
    "LIMIT",
    "MATCH",
    "MATERIALIZED",
    "NATURAL",
    "NO",
    "NOT",
    "NOTHING",
    "NOTNULL",
    "NULL",
    "NULLS",
    "OF",
    "OFFSET",
    "ON",
    "OR",
    "ORDER",
    "OTHERS",
    "OUTER",
    "OVER",
    "PARTITION",
    "PLAN",
    "PRAGMA",
    "PRECEDING",
    "PRIMARY",
    "QUERY",
    "RAISE",
    "RANGE",
    "RECURSIVE",
    "REFERENCES",
    "REGEXP",
    "REINDEX",
    "RELEASE",
    "RENAME",
    "REPLACE",
    "RESTRICT",
    "RETURNING",
    "RIGHT",
    "ROLLBACK",
    "ROW",
    "ROWS",
    "SAVEPOINT",
    "SELECT",
    "SET",
    "TABLE",
    "TEMP",
    "TEMPORARY",
    "THEN",
    "TIES",
    "TO",
    "TRANSACTION",
    "TRIGGER",
    "UNBOUNDED",
    "UNION",
    "UNIQUE",
    "UPDATE",
    "USING",
    "VACUUM",
    "VALUES",
    "VIEW",
    "VIRTUAL",
    "WHEN",
    "WHERE",
    "WINDOW",
    "WITH",
    "WITHOUT",
];

/// Whether `name` is an SQLite keyword, case-insensitively.
fn is_sqlite_keyword(name: &[u8]) -> bool {
    SQLITE_KEYWORDS
        .binary_search_by(|keyword| keyword.bytes().cmp(name.iter().map(u8::to_ascii_uppercase)))
        .is_ok()
}

/// The stock shell's `quoteChar` and `set_table_name`: a name that starts with
/// an ASCII letter or `_`, continues with ASCII letters, digits and `_`, and is
/// not an SQLite keyword stays bare; any other is double-quoted with each `"`
/// doubled.
fn quote_shell_identifier(name: &[u8]) -> Vec<u8> {
    let bare = name
        .first()
        .is_some_and(|&byte| byte.is_ascii_alphabetic() || byte == b'_')
        && name
            .iter()
            .all(|&byte| byte.is_ascii_alphanumeric() || byte == b'_')
        && !is_sqlite_keyword(name);
    if bare {
        return name.to_vec();
    }
    let mut quoted = Vec::with_capacity(name.len() + 2);
    quoted.push(b'"');
    for &byte in name {
        quoted.push(byte);
        if byte == b'"' {
            quoted.push(b'"');
        }
    }
    quoted.push(b'"');
    quoted
}

fn quote_shell_identifier_str(name: &str) -> String {
    String::from_utf8(quote_shell_identifier(name.as_bytes()))
        .expect("quoting a valid UTF-8 identifier produces valid UTF-8")
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ShellFlow {
    Continue,
    Exit,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ShellOutcome {
    flow: ShellFlow,
    had_error: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DotCommandResult {
    NotHandled,
    Continue,
    Exit,
}

/// Bytes of result text held before they are written when standard output is
/// not a terminal.
const STDOUT_BLOCK_BYTES: usize = 64 * 1024;

/// The shell's output stream while standard output is block-buffered.
///
/// Rust's standard output is line-buffered whatever it is connected to, so a
/// result of a million rows was a million `write` calls. Away from a terminal
/// the shell now collects output in blocks, as the stock shell's C stdio does.
/// The buffer is shared with [`InputThatFlushes`] and [`ErrorsAfterOutput`],
/// which write it out at the two moments someone could be waiting to see it.
struct BlockBufferedOutput<'a, W: Write>(&'a std::cell::RefCell<io::BufWriter<W>>);

impl<W: Write> Write for BlockBufferedOutput<'_, W> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.0.borrow_mut().write(buf)
    }

    fn write_all(&mut self, buf: &[u8]) -> io::Result<()> {
        self.0.borrow_mut().write_all(buf)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.0.borrow_mut().flush()
    }
}

/// Standard input that writes pending output out before it waits for more.
///
/// A peer that sends a statement and then reads the answer with the pipe
/// still open must see that answer: once the input already read is used up,
/// the next read may block, so everything printed so far goes out first. A
/// script piped in whole is read in blocks, and flushes once per block.
struct InputThatFlushes<'a, R: io::Read, W: Write> {
    input: io::BufReader<R>,
    pending: &'a std::cell::RefCell<io::BufWriter<W>>,
}

impl<R: io::Read, W: Write> InputThatFlushes<'_, R, W> {
    fn flush_before_waiting(&self) {
        if self.input.buffer().is_empty() {
            // A failed flush keeps its bytes; the next write reports it.
            let _ = self.pending.borrow_mut().flush();
        }
    }
}

impl<R: io::Read, W: Write> io::Read for InputThatFlushes<'_, R, W> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        self.flush_before_waiting();
        self.input.read(buf)
    }
}

impl<R: io::Read, W: Write> BufRead for InputThatFlushes<'_, R, W> {
    fn fill_buf(&mut self) -> io::Result<&[u8]> {
        self.flush_before_waiting();
        self.input.fill_buf()
    }

    fn consume(&mut self, amount: usize) {
        self.input.consume(amount);
    }
}

/// The error stream while standard output is block-buffered: output printed
/// before an error is written out before the error, so the two keep their
/// order when they share a destination.
struct ErrorsAfterOutput<'a, E: Write, W: Write> {
    errors: E,
    pending: &'a std::cell::RefCell<io::BufWriter<W>>,
}

impl<E: Write, W: Write> Write for ErrorsAfterOutput<'_, E, W> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let _ = self.pending.borrow_mut().flush();
        self.errors.write(buf)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.errors.flush()
    }
}

/// Where the shell writes what it prints (stock `p->out`): standard output,
/// or what `.output` or `.once` named. Prompts and line editing always use
/// standard output ([`ShellOutput::terminal`]).
struct ShellOutput<W: Write> {
    stdout: W,
    redirect: Option<OutputRedirect>,
    /// Stock `nPopOutput`: `.once` sets 2, each dot command takes one off and
    /// an SQL batch ends it; at 0 the output goes back to standard output.
    pop_output: u8,
}

enum OutputRedirect {
    File(io::BufWriter<std::fs::File>),
    Stderr(io::Stderr),
    /// `.output off`, which stock sends to `/dev/null`.
    Discard,
}

impl<W: Write> ShellOutput<W> {
    const fn new(stdout: W) -> Self {
        Self {
            stdout,
            redirect: None,
            pop_output: 0,
        }
    }

    /// Standard output itself, whatever `.output` says.
    fn terminal(&mut self) -> &mut W {
        &mut self.stdout
    }

    /// Stock `output_reset`: back to standard output, after writing out and
    /// closing any file.
    fn reset(&mut self) -> io::Result<()> {
        match self.redirect.take() {
            Some(OutputRedirect::File(mut file)) => file.flush(),
            Some(OutputRedirect::Stderr(mut stderr)) => stderr.flush(),
            Some(OutputRedirect::Discard) | None => Ok(()),
        }
    }

    /// The end of a dot command (stock `meta_command_exit`).
    fn after_dot_command(&mut self) -> io::Result<()> {
        if self.pop_output > 0 {
            self.pop_output -= 1;
            if self.pop_output == 0 {
                return self.reset();
            }
        }
        Ok(())
    }

    /// The end of an SQL batch (stock `process_input` after `runOneSqlLine`).
    fn after_sql_batch(&mut self) -> io::Result<()> {
        if self.pop_output > 0 {
            self.pop_output = 0;
            return self.reset();
        }
        Ok(())
    }
}

impl<W: Write> Write for ShellOutput<W> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        match &mut self.redirect {
            None => self.stdout.write(buf),
            Some(OutputRedirect::File(file)) => file.write(buf),
            Some(OutputRedirect::Stderr(stderr)) => stderr.write(buf),
            Some(OutputRedirect::Discard) => Ok(buf.len()),
        }
    }

    fn write_all(&mut self, buf: &[u8]) -> io::Result<()> {
        match &mut self.redirect {
            None => self.stdout.write_all(buf),
            Some(OutputRedirect::File(file)) => file.write_all(buf),
            Some(OutputRedirect::Stderr(stderr)) => stderr.write_all(buf),
            Some(OutputRedirect::Discard) => Ok(()),
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        match &mut self.redirect {
            None => self.stdout.flush(),
            Some(OutputRedirect::File(file)) => file.flush(),
            Some(OutputRedirect::Stderr(stderr)) => stderr.flush(),
            Some(OutputRedirect::Discard) => Ok(()),
        }
    }
}

/// Stack of the thread the shell runs on (see [`run_on_shell_thread`]).
///
/// Since v0.6.0, fsqlite-core polls each top-level SELECT on the running stack
/// while at least 1 MiB of it is left, and otherwise on a freshly mapped 8 MiB
/// segment. It reads what is left from the thread's reported stack bounds. A
/// spawned thread reports the size it was created with. A main thread may not:
/// the static musl release build's `pthread_getattr_np` reports only the part
/// of the main stack mapped so far (a few hundred KiB, though the stack can
/// grow to `RLIMIT_STACK`), and a Windows main thread has whatever the linker
/// reserved (1 MiB by default with MSVC). There, every SELECT moved to a new
/// segment: on the Linux release binary an 8 MiB `mmap`, an `mprotect` and a
/// `munmap` per statement, which doubled the system time of point SELECTs
/// against v0.5.1 (GH#507). fsqlite-core now measures a Linux main thread
/// against `RLIMIT_STACK` itself (`fsqlite_core::native_stack`), but that
/// does not help a Windows main thread, or a musl one when the limit is
/// unlimited. 8 MiB is what a glibc main thread reports under the usual
/// `RLIMIT_STACK`, so the shell sees the same stack on every platform. Pages
/// are committed only as they are touched.
const SHELL_THREAD_STACK_BYTES: usize = 8 * 1024 * 1024;

fn main() {
    let exit_code = run_on_shell_thread(shell_process);
    if exit_code != 0 {
        std::process::exit(exit_code);
    }
}

/// Run `shell` on a thread with [`SHELL_THREAD_STACK_BYTES`] of stack and
/// return what it returns. If the calling thread already has at least half of
/// [`SHELL_THREAD_STACK_BYTES`] available (e.g. a Linux main thread under a
/// standard 8 MiB `RLIMIT_STACK`, `bd-w4pr1.13.10`), run directly on the
/// calling thread to avoid spawning a thread and allocating a second glibc
/// malloc arena on every CLI invocation. If a fallback thread cannot be
/// started, `shell` runs on the calling thread instead.
fn run_on_shell_thread<R: Send + 'static>(shell: fn() -> R) -> R {
    if fsqlite_core::native_stack::remaining()
        .is_some_and(|remaining| remaining >= SHELL_THREAD_STACK_BYTES / 2)
    {
        return shell();
    }
    match std::thread::Builder::new()
        .name("shell".to_owned())
        .stack_size(SHELL_THREAD_STACK_BYTES)
        .spawn(shell)
    {
        Ok(thread) => match thread.join() {
            Ok(result) => result,
            // The shell thread has already reported its panic; carry it on.
            Err(panic) => std::panic::resume_unwind(panic),
        },
        Err(_) => shell(),
    }
}

/// The whole shell process: read options from the environment, run the
/// session, and return its exit code.
fn shell_process() -> i32 {
    let stdin = io::stdin();
    let interactive_input = stdin.is_terminal();
    let stdout = io::stdout();
    let interactive_output = stdout.is_terminal();
    let mut stderr = io::stderr();
    let shell_options = ShellOptions {
        input: if !interactive_input || !interactive_output {
            ShellInput::Script(None)
        } else if std::env::var_os("TERM").is_some_and(|term| term == "dumb") {
            ShellInput::Prompt
        } else {
            ShellInput::Editor
        },
        colorize_prompts: ansi_colors_enabled(
            interactive_output,
            std::env::var_os("NO_COLOR").as_deref(),
            enable_ansi_escape_processing,
        ),
        fail_on_error: !interactive_input,
    };

    // The CLI is the top-level consumer, so it owns the async runtime and hands
    // the resulting `Cx` down into the engine. FrankenSQLite itself never builds
    // a runtime (AGENTS.md).
    let runtime = match shell_runtime_builder().build() {
        Ok(runtime) => runtime,
        Err(error) => {
            let _ = writeln!(stderr, "error: failed to start async runtime: {error}");
            std::process::exit(1);
        }
    };
    if interactive_output {
        // A terminal keeps line buffering: each row shows as it is printed.
        let mut input = stdin.lock();
        let mut stdout = stdout;
        runtime.block_on(run_with_shell_options(
            std::env::args_os(),
            &mut input,
            &mut stdout,
            &mut stderr,
            shell_options,
        ))
    } else {
        let pending = std::cell::RefCell::new(io::BufWriter::with_capacity(
            STDOUT_BLOCK_BYTES,
            stdout.lock(),
        ));
        let mut input = InputThatFlushes {
            input: io::BufReader::with_capacity(STDOUT_BLOCK_BYTES, stdin.lock()),
            pending: &pending,
        };
        let mut out = BlockBufferedOutput(&pending);
        let mut errors = ErrorsAfterOutput {
            errors: &mut stderr,
            pending: &pending,
        };
        let exit_code = runtime.block_on(run_with_shell_options(
            std::env::args_os(),
            &mut input,
            &mut out,
            &mut errors,
            shell_options,
        ));
        // `process::exit` in `main` runs no destructors, so nothing else would
        // write the last block out.
        if pending.borrow_mut().flush().is_err() {
            let _ = writeln!(stderr, "error: failed writing query results");
            if exit_code == 0 { 1 } else { exit_code }
        } else {
            exit_code
        }
    }
}

/// Whether the shell writes ANSI colour sequences (prompts, `.schema` and
/// `.dump` highlighting) to stdout. That needs a terminal, no non-empty
/// `NO_COLOR` (<https://no-color.org>), and a terminal that interprets the
/// sequences: `enable_escapes` turns interpretation on where it is optional
/// and reports whether it is in effect. It runs only when colour is otherwise
/// wanted, so redirected output never changes a console's mode (GH#532).
fn ansi_colors_enabled(
    stdout_is_terminal: bool,
    no_color: Option<&OsStr>,
    enable_escapes: impl FnOnce() -> bool,
) -> bool {
    stdout_is_terminal && no_color.is_none_or(OsStr::is_empty) && enable_escapes()
}

/// A Windows console (cmd.exe, or the Windows PowerShell console host)
/// prints ANSI sequences literally unless its output handle has
/// `ENABLE_VIRTUAL_TERMINAL_PROCESSING`, which a program has to ask for:
/// GH#532 showed `^[[1;36mfsqlite^[[0m>` on Windows 10. Windows Terminal
/// already has the mode on, and a console that refuses it (Windows 10 before
/// version 1511, or older) gets plain prompts. A terminal emulator that is not
/// a console, such as mintty, hands the shell a pipe instead of a console
/// handle and interprets the sequences itself; it says so through `TERM`.
#[cfg(windows)]
fn enable_ansi_escape_processing() -> bool {
    match winapi_util::console::Console::stdout() {
        Ok(mut console) => console.set_virtual_terminal_processing(true).is_ok(),
        Err(_) => std::env::var_os("TERM").is_some_and(|term| !term.is_empty() && term != "dumb"),
    }
}

/// Unix terminals interpret ANSI sequences without being asked.
#[cfg(not(windows))]
const fn enable_ansi_escape_processing() -> bool {
    true
}

fn shell_runtime_builder() -> asupersync::runtime::RuntimeBuilder {
    // Native WAL repair and file I/O share this caller-owned pool. Keep it
    // bounded and on-demand (min 0, max 2) so one-shot read invocations avoid
    // eagerly spawning an unused blocking worker thread (bd-w4pr1.13.10), while
    // retaining `blocking_handle().is_some()` for WAL-FEC and awaiting shutdown.
    let builder = asupersync::runtime::RuntimeBuilder::current_thread().blocking_threads(0, 2);
    // The shell drives one connection, so its task, region and obligation
    // tables start small (they grow on demand; these are not caps), and the
    // diagnostic trace ring, which nothing here reads, keeps 64 events. The
    // default tables and 4,096-event ring were first-touched on every
    // invocation, the largest share of the page faults a one-statement run
    // takes beyond stock's.
    match asupersync::runtime::config::RuntimeStorageBounds::new(16, 4, 16, 64) {
        Some(bounds) => builder.storage_bounds(bounds),
        None => builder,
    }
}

#[cfg(test)]
async fn run<I, R, W, E>(args: I, input: &mut R, out: &mut W, err: &mut E) -> i32
where
    I: IntoIterator<Item = OsString>,
    R: BufRead,
    W: Write,
    E: Write,
{
    run_with_shell_options(args, input, out, err, ShellOptions::interactive()).await
}

/// Open the database `name`. As in SQLite's shell, a name that starts with
/// `file:` is a URI, here and in `ATTACH`.
async fn open_database(
    name: &str,
    env: fsqlite::ConnectionEnv,
) -> Result<Connection, FrankenError> {
    let options = fsqlite::OpenOptions {
        access: fsqlite::OpenAccess::ReadWriteCreate,
        uri: true,
        shared_cache: false,
        memory: false,
        no_follow: false,
    };
    Connection::open_with_options_and_env(name, options, env).await
}

async fn run_with_shell_options<I, R, W, E>(
    args: I,
    input: &mut R,
    out: &mut W,
    err: &mut E,
    shell_options: ShellOptions<'_>,
) -> i32
where
    I: IntoIterator<Item = OsString>,
    R: BufRead,
    W: Write,
    E: Write,
{
    let options = match parse_args(args) {
        Ok(options) => options,
        Err(message) => {
            let _ = writeln!(err, "error: {message}");
            let _ = write_usage(err);
            return 2;
        }
    };

    if options.show_help {
        if write_usage(out).is_err() {
            return 1;
        }
        return 0;
    }

    if options.show_version {
        if writeln!(out, "fsqlite {}", env!("CARGO_PKG_VERSION")).is_err() {
            return 1;
        }
        return 0;
    }

    if let Some(path) = options.verify_proof_path.as_deref() {
        return run_verify_proof(
            path,
            options.verify_policy_id,
            options.verify_slack,
            out,
            err,
        );
    }

    let shell_options = if options.force_batch {
        ShellOptions::batch()
    } else {
        shell_options
    };
    let mut current_db_path = options.db_path.clone();
    // bd-fo6xw: the CLI owns the process runtime (built in main and alive
    // for the whole session), so a RuntimeContext constructed HERE — inside
    // that runtime — captures its strong handle, giving every operation an
    // io_uring driver spawner that outlives the connection. The default
    // process-global env deliberately has no runtime handle, so plain
    // Connection::open keeps the Unix fallback; this is the opt-in surface.
    let mut cli_runtime_env =
        fsqlite::ConnectionEnv::new(std::sync::Arc::new(fsqlite::RuntimeContext::default()));
    // bd-bjm5d: the shell drives its connection from block_on on this
    // current-thread runtime, so every open and operation is serialized on
    // one dedicated thread. Reads and writes may therefore run inline, page
    // sized or larger. Without the marker, the blocking pool that bde346896
    // added for WAL-FEC also took every page I/O: a thread hop plus ~8
    // syscalls per pread, ~1.8x CPU per autocommit statement versus v0.3.18;
    // and it took each 1 MiB WAL commit chunk with a copy of the chunk. The
    // pool still serves WAL-FEC encoding.
    cli_runtime_env.mark_blocking_io_inline_safe();
    let mut connection = match open_database(&options.db_path, cli_runtime_env.clone()).await {
        Ok(connection) => connection,
        Err(error) => {
            let _ = writeln!(err, "error: {error}");
            return 1;
        }
    };
    let mut output_options = OutputOptions {
        bail: options.bail,
        ..OutputOptions::default()
    };
    let mut out = ShellOutput::new(out);

    // Keep every post-open exit inside this block so shutdown is awaited for
    // EOF, dot-command exit, startup failure and command-mode completion.
    let exit_code = async {
        if let Some(path) = options.init_path.as_deref() {
            let Some(outcome) = execute_script_file(
                path,
                &mut connection,
                &mut current_db_path,
                &mut output_options,
                &mut out,
                err,
                shell_options.nested_script(None),
            )
            .await
            else {
                return 1;
            };
            if shell_options.fail_on_error && outcome.had_error {
                return 1;
            }
            if outcome.flow == ShellFlow::Exit {
                return 0;
            }
        }

        if options.command.is_some() || !options.sql_args.is_empty() {
            // Like stock, the first command that fails ends the run.
            for command in options.command.iter().chain(&options.sql_args) {
                let code = run_command(
                    &mut connection,
                    &mut current_db_path,
                    &mut output_options,
                    command,
                    &mut out,
                    err,
                )
                .await;
                if code != 0 {
                    return code;
                }
            }
            return 0;
        }

        run_repl(
            &mut connection,
            &mut current_db_path,
            &mut output_options,
            input,
            &mut out,
            err,
            shell_options,
        )
        .await
    }
    .await;

    // Write out and close a file `.output` left open.
    let output_closed = out.reset();
    if let Err(error) = connection.close_in_place().await {
        let _ = writeln!(err, "error: closing database: {error}");
        return 1;
    }
    if let Err(error) = output_closed {
        let _ = writeln!(err, "error: {error}");
        return 1;
    }
    exit_code
}

#[allow(clippy::too_many_lines)]
fn parse_args<I>(args: I) -> Result<CliOptions, String>
where
    I: IntoIterator<Item = OsString>,
{
    let mut iter = args.into_iter();
    let _argv0 = iter.next();

    let mut db_path = String::from(DEFAULT_DB_PATH);
    let mut has_path = false;
    let mut command: Option<String> = None;
    let mut sql_args = Vec::new();
    let mut init_path: Option<String> = None;
    let mut verify_proof_path: Option<String> = None;
    let mut verify_policy_id = DEFAULT_VERIFY_POLICY_ID;
    let mut verify_slack = DEFAULT_VERIFY_SLACK;
    let mut verify_policy_id_set = false;
    let mut verify_slack_set = false;
    let mut force_batch = false;
    let mut bail = false;
    let mut show_help = false;
    let mut show_version = false;

    while let Some(argument) = iter.next() {
        let arg = argument.to_string_lossy();
        let arg_str = arg.as_ref();

        match arg_str {
            "-h" | "--help" => {
                show_help = true;
            }
            "-V" | "--version" => {
                show_version = true;
            }
            "-c" | "--command" => {
                if verify_proof_path.is_some() {
                    return Err(String::from(
                        "`-c/--command` cannot be combined with `--verify-proof`",
                    ));
                }
                if command.is_some() {
                    return Err(String::from("`-c/--command` may only be provided once"));
                }
                let next = iter
                    .next()
                    .ok_or_else(|| String::from("missing SQL argument for `-c/--command`"))?;
                command = Some(next.to_string_lossy().into_owned());
            }
            "-batch" | "--batch" => {
                force_batch = true;
            }
            "-bail" | "--bail" => {
                bail = true;
            }
            "-init" | "--init" => {
                if verify_proof_path.is_some() {
                    return Err(String::from(
                        "`-init/--init` cannot be combined with `--verify-proof`",
                    ));
                }
                if init_path.is_some() {
                    return Err(String::from("`-init/--init` may only be provided once"));
                }
                let next = iter
                    .next()
                    .ok_or_else(|| String::from("missing file path for `-init/--init`"))?;
                init_path = Some(next.to_string_lossy().into_owned());
            }
            "--verify-proof" => {
                if verify_proof_path.is_some() {
                    return Err(String::from("`--verify-proof` may only be provided once"));
                }
                if command.is_some() {
                    return Err(String::from(
                        "`--verify-proof` cannot be combined with `-c/--command`",
                    ));
                }
                if has_path {
                    return Err(String::from(
                        "`--verify-proof` cannot be combined with a DB path",
                    ));
                }
                let next = iter
                    .next()
                    .ok_or_else(|| String::from("missing JSON file path for `--verify-proof`"))?;
                verify_proof_path = Some(next.to_string_lossy().into_owned());
            }
            "--verify-policy-id" => {
                if verify_policy_id_set {
                    return Err(String::from(
                        "`--verify-policy-id` may only be provided once",
                    ));
                }
                let next = iter.next().ok_or_else(|| {
                    String::from("missing integer argument for `--verify-policy-id`")
                })?;
                verify_policy_id =
                    parse_u32_option(next.to_string_lossy().as_ref(), "--verify-policy-id")?;
                verify_policy_id_set = true;
            }
            "--verify-slack" => {
                if verify_slack_set {
                    return Err(String::from("`--verify-slack` may only be provided once"));
                }
                let next = iter
                    .next()
                    .ok_or_else(|| String::from("missing integer argument for `--verify-slack`"))?;
                verify_slack = parse_u32_option(next.to_string_lossy().as_ref(), "--verify-slack")?;
                verify_slack_set = true;
            }
            _ => {
                if let Some(value) = arg_str.strip_prefix("-c=") {
                    if verify_proof_path.is_some() {
                        return Err(String::from(
                            "`-c/--command` cannot be combined with `--verify-proof`",
                        ));
                    }
                    if command.is_some() {
                        return Err(String::from("`-c/--command` may only be provided once"));
                    }
                    command = Some(value.to_owned());
                    continue;
                }

                if let Some(value) = arg_str.strip_prefix("--command=") {
                    if verify_proof_path.is_some() {
                        return Err(String::from(
                            "`-c/--command` cannot be combined with `--verify-proof`",
                        ));
                    }
                    if command.is_some() {
                        return Err(String::from("`-c/--command` may only be provided once"));
                    }
                    command = Some(value.to_owned());
                    continue;
                }

                if let Some(value) = arg_str.strip_prefix("--init=") {
                    if verify_proof_path.is_some() {
                        return Err(String::from(
                            "`-init/--init` cannot be combined with `--verify-proof`",
                        ));
                    }
                    if init_path.is_some() {
                        return Err(String::from("`-init/--init` may only be provided once"));
                    }
                    init_path = Some(value.to_owned());
                    continue;
                }

                if let Some(value) = arg_str.strip_prefix("--verify-proof=") {
                    if verify_proof_path.is_some() {
                        return Err(String::from("`--verify-proof` may only be provided once"));
                    }
                    if command.is_some() {
                        return Err(String::from(
                            "`--verify-proof` cannot be combined with `-c/--command`",
                        ));
                    }
                    if has_path {
                        return Err(String::from(
                            "`--verify-proof` cannot be combined with a DB path",
                        ));
                    }
                    verify_proof_path = Some(value.to_owned());
                    continue;
                }

                if let Some(value) = arg_str.strip_prefix("--verify-policy-id=") {
                    if verify_policy_id_set {
                        return Err(String::from(
                            "`--verify-policy-id` may only be provided once",
                        ));
                    }
                    verify_policy_id = parse_u32_option(value, "--verify-policy-id")?;
                    verify_policy_id_set = true;
                    continue;
                }

                if let Some(value) = arg_str.strip_prefix("--verify-slack=") {
                    if verify_slack_set {
                        return Err(String::from("`--verify-slack` may only be provided once"));
                    }
                    verify_slack = parse_u32_option(value, "--verify-slack")?;
                    verify_slack_set = true;
                    continue;
                }

                if arg_str.starts_with('-') {
                    return Err(format!("unknown option `{arg_str}`"));
                }

                if verify_proof_path.is_some() {
                    return Err(String::from(
                        "DB path cannot be combined with `--verify-proof`",
                    ));
                }
                if has_path {
                    sql_args.push(arg_str.to_owned());
                    continue;
                }

                arg_str.clone_into(&mut db_path);
                has_path = true;
            }
        }
    }

    if !show_help && verify_proof_path.is_none() && (verify_policy_id_set || verify_slack_set) {
        return Err(String::from(
            "`--verify-policy-id` and `--verify-slack` require `--verify-proof`",
        ));
    }

    Ok(CliOptions {
        db_path,
        command,
        sql_args,
        init_path,
        verify_proof_path,
        verify_policy_id,
        verify_slack,
        force_batch,
        bail,
        show_help,
        show_version,
    })
}

fn parse_u32_option(value: &str, flag: &str) -> Result<u32, String> {
    value
        .parse::<u32>()
        .map_err(|_| format!("invalid integer for `{flag}`: `{value}`"))
}

fn run_verify_proof<W, E>(
    path: &str,
    verify_policy_id: u32,
    verify_slack: u32,
    out: &mut W,
    err: &mut E,
) -> i32
where
    W: Write,
    E: Write,
{
    let contents = match std::fs::read_to_string(path) {
        Ok(contents) => contents,
        Err(error) => {
            let _ = writeln!(err, "error: failed reading proof input `{path}`: {error}");
            return 1;
        }
    };
    let parsed: VerifyProofInput = match serde_json::from_str(&contents) {
        Ok(parsed) => parsed,
        Err(error) => {
            let _ = writeln!(err, "error: invalid proof input JSON `{path}`: {error}");
            return 1;
        }
    };

    let config = DecodeProofVerificationConfig {
        expected_schema_version: DECODE_PROOF_SCHEMA_VERSION_V1,
        expected_policy_id: parsed.expected_policy_id.unwrap_or(verify_policy_id),
        decode_success_slack: parsed.decode_success_slack.unwrap_or(verify_slack),
    };
    let report =
        parsed
            .proof
            .verification_report(config, &parsed.symbol_digests, &parsed.rejected_symbols);

    let rendered = match serde_json::to_string_pretty(&report) {
        Ok(json) => json,
        Err(error) => {
            let _ = writeln!(
                err,
                "error: failed serializing verification report: {error}"
            );
            return 1;
        }
    };
    if writeln!(out, "{rendered}").is_err() {
        let _ = writeln!(err, "error: failed writing verification report");
        return 1;
    }

    if report.ok {
        0
    } else {
        let _ = writeln!(
            err,
            "error: proof verification failed with {} issue(s)",
            report.issues.len()
        );
        1
    }
}

async fn run_command<W, E>(
    connection: &mut Connection,
    current_db_path: &mut String,
    output_options: &mut OutputOptions,
    command: &str,
    out: &mut ShellOutput<W>,
    err: &mut E,
) -> i32
where
    W: Write,
    E: Write,
{
    let mut input = io::Cursor::new({
        let mut buffer = command.as_bytes().to_vec();
        if !buffer.ends_with(b"\n") {
            buffer.push(b'\n');
        }
        buffer
    });
    match run_shell(
        connection,
        current_db_path,
        output_options,
        &mut input,
        out,
        err,
        ShellOptions::batch(),
    )
    .await
    {
        Some(outcome) if !outcome.had_error => 0,
        Some(_) | None => 1,
    }
}

async fn run_repl<R, W, E>(
    connection: &mut Connection,
    current_db_path: &mut String,
    output_options: &mut OutputOptions,
    input: &mut R,
    out: &mut ShellOutput<W>,
    err: &mut E,
    shell_options: ShellOptions<'_>,
) -> i32
where
    R: BufRead,
    W: Write,
    E: Write,
{
    match run_shell(
        connection,
        current_db_path,
        output_options,
        input,
        out,
        err,
        shell_options,
    )
    .await
    {
        Some(outcome) if !(shell_options.fail_on_error && outcome.had_error) => 0,
        Some(_) | None => 1,
    }
}

// `.read FILE` can execute a script that itself contains `.read`, so this sits
// in a cycle with `run_shell`/`try_execute_dot_command`. Boxing this one future
// breaks the otherwise-infinite future type.
fn execute_script_file<'a, W, E>(
    path: &'a str,
    connection: &'a mut Connection,
    current_db_path: &'a mut String,
    output_options: &'a mut OutputOptions,
    out: &'a mut ShellOutput<W>,
    err: &'a mut E,
    shell_options: ShellOptions<'a>,
) -> Pin<Box<dyn Future<Output = Option<ShellOutcome>> + 'a>>
where
    W: Write,
    E: Write,
{
    Box::pin(async move {
        let contents = match std::fs::read_to_string(path) {
            Ok(contents) => contents,
            Err(error) => {
                let _ = writeln!(err, "error: {error}");
                return None;
            }
        };
        let mut nested = io::Cursor::new(contents.into_bytes());
        run_shell(
            connection,
            current_db_path,
            output_options,
            &mut nested,
            out,
            err,
            shell_options,
        )
        .await
    })
}

/// The shell drives SQL on a current-thread runtime. A CPU-bound statement
/// may not yield to another task on that runtime. One scoped signal listener
/// can ask the running operation to stop even while it owns the thread.
#[cfg(unix)]
struct QueryInterrupt {
    current: std::sync::Arc<std::sync::Mutex<Option<fsqlite_types::cx::LocalCancelRelay>>>,
    handle: signal_hook::iterator::Handle,
    listener: Option<std::thread::JoinHandle<()>>,
}

#[cfg(unix)]
impl QueryInterrupt {
    fn listen() -> io::Result<Self> {
        use fsqlite_types::cx::LocalCancelRelay;
        use std::sync::{Arc, Mutex};
        let mut signals = signal_hook::iterator::Signals::new([signal_hook::consts::SIGINT])?;
        let handle = signals.handle();
        let current = Arc::new(Mutex::new(None::<LocalCancelRelay>));
        let slot = Arc::clone(&current);
        let listener = std::thread::Builder::new()
            .name("fsqlite-shell-interrupt".to_owned())
            .spawn(move || {
                for _ in signals.forever() {
                    let relay = slot
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .take();
                    if let Some(relay) = relay {
                        let _ = relay.cancel_local(CancelReason::UserInterrupt);
                    }
                }
            })?;
        Ok(Self {
            current,
            handle,
            listener: Some(listener),
        })
    }

    fn arm(&self, connection: &Connection) -> Cx {
        // A weak relay targets just this operation, never the connection root.
        let (operation, relay) = connection.root_cx().create_child_with_local_cancel_relay();
        *self
            .current
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(relay);
        operation
    }
}

#[cfg(unix)]
impl Drop for QueryInterrupt {
    fn drop(&mut self) {
        self.handle.close();
        if let Some(listener) = self.listener.take() {
            let _ = listener.join();
        }
    }
}

/// History belongs to one interactive REPL. Scripts and batch sessions never
/// open a terminal or contribute commands to it.
#[derive(Default)]
struct LineEditor {
    history: std::collections::VecDeque<String>,
}

impl LineEditor {
    const HISTORY_LIMIT: usize = 200;

    fn remember(&mut self, line: &str) {
        if line.is_empty()
            || line.starts_with(char::is_whitespace)
            || self.history.back().is_some_and(|previous| previous == line)
        {
            return;
        }
        if self.history.len() == Self::HISTORY_LIMIT {
            self.history.pop_front();
        }
        self.history.push_back(line.to_owned());
    }

    async fn complete(connection: &Connection, line: &mut String, cursor: &mut usize) {
        let start = line[..*cursor]
            .char_indices()
            .rev()
            .find(|&(_, ch)| !(ch.is_alphanumeric() || matches!(ch, '_' | '$')))
            .map_or(0, |(i, ch)| i + ch.len_utf8());
        let prefix = &line[start..*cursor];
        if prefix.is_empty() {
            return;
        }
        let matches = |name: &str| {
            name.get(..prefix.len())
                .is_some_and(|s| s.eq_ignore_ascii_case(prefix))
        };
        // Only Tab consults the catalog. Re-read after DDL, rollback and
        // .open without interpolating the typed fragment into a query.
        let mut choices: Vec<_> = SQLITE_KEYWORDS
            .iter()
            .filter(|name| matches(name))
            .map(|name| (*name).to_owned())
            .collect();
        for sql in [
            "SELECT name FROM sqlite_schema WHERE type IN ('table','view')",
            "SELECT name FROM sqlite_temp_schema WHERE type IN ('table','view')",
        ] {
            if let Ok(rows) = connection.query(sql).await {
                choices.extend(
                    rows.iter()
                        .filter_map(|row| row.get(0).and_then(SqliteValue::as_text))
                        .filter(|name| matches(name) && !name.contains(char::is_control))
                        .map(quote_shell_identifier_str),
                );
            }
        }
        choices.sort_unstable();
        choices.dedup();
        if let [choice] = choices.as_slice() {
            line.replace_range(start..*cursor, choice);
            *cursor = start + choice.len();
        }
    }

    async fn read_line(
        &mut self,
        connection: &Connection,
        line: &mut String,
        prompt: &str,
        plain_prompt: &str,
        color: bool,
        out: &mut impl Write,
    ) -> io::Result<usize> {
        use ftui::{Event, KeyCode, KeyEventKind, Modifiers};
        // Limit raw mode to input. Drop the session before SQL execution,
        // nested scripts, EOF, errors and interrupted input.
        let terminal = ftui::TerminalSession::new(ftui::SessionOptions {
            bracketed_paste: true,
            ..ftui::SessionOptions::default()
        })?;
        let mut width = usize::from(terminal.size()?.0);
        let mut cursor = 0;
        let mut draft = String::new();
        let mut position = self.history.len();
        loop {
            draw_input_line(out, prompt, plain_prompt, line, cursor, width, color)?;
            let key = match terminal.read_event()? {
                Some(Event::Key(key)) if key.kind != KeyEventKind::Release => key,
                Some(Event::Resize { width: cols, .. }) => {
                    width = usize::from(cols);
                    continue;
                }
                Some(Event::Paste(paste)) => {
                    let mut text = paste.text.replace("\r\n", "\n").replace('\r', "\n");
                    text.retain(|c| !c.is_control() || matches!(c, '\t' | '\n'));
                    line.insert_str(cursor, &text);
                    cursor += text.len();
                    continue;
                }
                _ => continue,
            };
            let ctrl = key.modifiers.contains(Modifiers::CTRL);
            let previous = || {
                line[..cursor]
                    .char_indices()
                    .next_back()
                    .map_or(0, |(i, _)| i)
            };
            let next = || cursor + line[cursor..].chars().next().map_or(0, char::len_utf8);
            match key.code {
                KeyCode::Char('c') if ctrl => return Err(ErrorKind::Interrupted.into()),
                KeyCode::Char('d') if ctrl && line.is_empty() => {
                    write!(out, "\r\n")?;
                    return Ok(0);
                }
                KeyCode::Enter => {
                    write!(out, "\r\n")?;
                    self.remember(line);
                    line.push('\n');
                    return Ok(line.len());
                }
                KeyCode::Tab => Self::complete(connection, line, &mut cursor).await,
                KeyCode::Up | KeyCode::Down => {
                    if position == self.history.len() {
                        draft.clone_from(line);
                    }
                    position = if key.code == KeyCode::Up {
                        position.saturating_sub(1)
                    } else {
                        (position + 1).min(self.history.len())
                    };
                    line.clone_from(self.history.get(position).unwrap_or(&draft));
                    cursor = line.len();
                }
                KeyCode::Home => cursor = 0,
                KeyCode::End => cursor = line.len(),
                KeyCode::Left => cursor = previous(),
                KeyCode::Right => cursor = next(),
                KeyCode::Backspace => {
                    let start = previous();
                    line.replace_range(start..cursor, "");
                    cursor = start;
                }
                KeyCode::Delete => line.replace_range(cursor..next(), ""),
                KeyCode::Char('d') if ctrl => line.replace_range(cursor..next(), ""),
                KeyCode::Char('a') if ctrl => cursor = 0,
                KeyCode::Char('e') if ctrl => cursor = line.len(),
                KeyCode::Char('u') if ctrl => {
                    line.replace_range(..cursor, "");
                    cursor = 0;
                }
                KeyCode::Char('k') if ctrl => line.truncate(cursor),
                KeyCode::Char(ch) if !ctrl && !ch.is_control() => {
                    line.insert(cursor, ch);
                    cursor += ch.len_utf8();
                }
                _ => {}
            }
        }
    }
}

/// Reserve the last cell to avoid autowrap. Keep pasted SQL newlines in
/// the buffer but display them as spaces while editing one physical line.
fn draw_input_line(
    out: &mut impl Write,
    prompt: &str,
    plain_prompt: &str,
    line: &str,
    cursor: usize,
    width: usize,
    color: bool,
) -> io::Result<()> {
    use ftui::text::{display_width, grapheme_width, graphemes};
    let prompt_width = display_width(plain_prompt);
    let (prompt, prefix) = if prompt_width + 4 < width {
        (prompt, prompt_width)
    } else if width > 3 {
        ("> ", 2)
    } else {
        ("", 0)
    };
    let room = width.saturating_sub(prefix + 1);
    let display = line.replace(['\t', '\n'], " ");
    let mut before = display_width(&display[..cursor]);
    let mut start = 0;
    for g in graphemes(&display[..cursor]) {
        if before <= room {
            break;
        }
        before = before.saturating_sub(grapheme_width(g));
        start += g.len();
    }
    let (visible, _) = ftui::text::truncate_to_width_with_info(&display[start..], room);
    write!(out, "\r\x1b[2K{prompt}")?;
    if color {
        write!(out, "{}", highlight_sql(visible))?;
    } else {
        write!(out, "{visible}")?;
    }
    write!(out, "\r\x1b[{}G", prefix + before + 1)?;
    out.flush()
}

async fn run_shell<R, W, E>(
    connection: &mut Connection,
    current_db_path: &mut String,
    output_options: &mut OutputOptions,
    input: &mut R,
    out: &mut ShellOutput<W>,
    err: &mut E,
    shell_options: ShellOptions<'_>,
) -> Option<ShellOutcome>
where
    R: BufRead,
    W: Write,
    E: Write,
{
    let mut pending_sql = String::new();
    let mut line_buffer = String::new();
    let mut had_error = false;
    let mut editor = matches!(shell_options.input, ShellInput::Editor).then(LineEditor::default);
    let script_operation = shell_options.script_operation();
    #[cfg(unix)]
    let interrupt = match editor.is_some().then(QueryInterrupt::listen).transpose() {
        Ok(listener) => listener,
        Err(error) => {
            let _ = writeln!(err, "error: cannot listen for interrupts: {error}");
            return None;
        }
    };

    loop {
        if script_operation.and_then(Cx::cancel_reason) == Some(CancelReason::UserInterrupt) {
            // Never execute the rest of a script after an interrupted query.
            return None;
        }
        if had_error && output_options.bail && matches!(shell_options.input, ShellInput::Script(_))
        {
            // `.bail on` (stock `process_input`): a script stops at its first
            // error; the terminal's own input goes on.
            return Some(ShellOutcome {
                flow: ShellFlow::Continue,
                had_error,
            });
        }
        if matches!(shell_options.input, ShellInput::Prompt) {
            let prompt = render_prompt(current_db_path, &pending_sql, shell_options);
            let terminal = out.terminal();
            if write!(terminal, "{prompt}")
                .and_then(|()| terminal.flush())
                .is_err()
            {
                return None;
            }
        }

        // `.echo`, `.changes` and a `.once` in force act around each batch,
        // which the slow path below does.
        if pending_sql.is_empty()
            && editor.is_none()
            && script_operation.is_none()
            && !output_options.echo
            && !output_options.count_changes
            && out.pop_output == 0
        {
            // Zero-copy single-line fast path (`bd-ih8ak` Lever 5 v12): borrow
            // complete `\n`-terminated UTF-8 SQL lines straight from `BufRead`
            // without clearing, copying into, or re-validating `line_buffer`.
            // Multi-chunk lines, final EOF lines without `\n`, invalid UTF-8,
            // and dot commands fall back cleanly to `read_line` below.
            let consumed = match input.fill_buf() {
                Ok([]) => {
                    return Some(ShellOutcome {
                        flow: ShellFlow::Continue,
                        had_error,
                    });
                }
                Ok(buf) => {
                    if let Some(nl_pos) = buf.iter().position(|&byte| byte == b'\n') {
                        let raw_line = &buf[..nl_pos];
                        let raw_line = raw_line.strip_suffix(b"\r").unwrap_or(raw_line);
                        if let Ok(line) = std::str::from_utf8(raw_line) {
                            let trimmed = trim_fast(line);
                            let consume_len = nl_pos + 1;
                            if line_is_all_whitespace(trimmed) {
                                Some(consume_len)
                            } else if trimmed.as_bytes()[0] == b'.' {
                                None
                            } else {
                                let scan_input = if trimmed.len() == line.len() {
                                    trimmed
                                } else {
                                    line
                                };
                                let pending = scan_pending_input(scan_input);
                                if pending.complete {
                                    let ran = if pending.lone_plain_statement
                                        && !output_uses_column_names(output_options, false)
                                    {
                                        execute_lone_statement(
                                            connection,
                                            None,
                                            trimmed,
                                            trimmed,
                                            output_options,
                                            out,
                                            err,
                                        )
                                        .await
                                    } else {
                                        execute_sql(
                                            connection,
                                            None,
                                            trimmed,
                                            output_options,
                                            out,
                                            err,
                                        )
                                        .await
                                    };
                                    had_error |= !ran;
                                } else {
                                    pending_sql.push_str(line);
                                }
                                Some(consume_len)
                            }
                        } else {
                            None
                        }
                    } else {
                        None
                    }
                }
                Err(error) if error.kind() == ErrorKind::Interrupted => {
                    pending_sql.clear();
                    let _ = writeln!(out);
                    continue;
                }
                Err(error) => {
                    let _ = writeln!(err, "error: {error}");
                    return None;
                }
            };
            if let Some(consume_len) = consumed {
                input.consume(consume_len);
                continue;
            }
        }

        line_buffer.clear();
        let read = if let Some(editor) = &mut editor {
            let prompt = render_prompt(current_db_path, &pending_sql, shell_options);
            let plain = render_prompt(
                current_db_path,
                &pending_sql,
                ShellOptions {
                    colorize_prompts: false,
                    ..shell_options
                },
            );
            editor
                .read_line(
                    connection,
                    &mut line_buffer,
                    &prompt,
                    &plain,
                    shell_options.colorize_prompts,
                    out.terminal(),
                )
                .await
        } else {
            input.read_line(&mut line_buffer)
        };
        let bytes_read = match read {
            Ok(bytes_read) => bytes_read,
            Err(error) if error.kind() == ErrorKind::Interrupted => {
                // Keep the shell alive on Ctrl-C style interrupts.
                pending_sql.clear();
                let _ = writeln!(out);
                continue;
            }
            Err(error) => {
                let _ = writeln!(err, "error: {error}");
                return None;
            }
        };

        #[cfg(unix)]
        let operation = interrupt.as_ref().map(|listener| listener.arm(connection));
        #[cfg(not(unix))]
        let operation: Option<Cx> = None;
        let operation = operation.as_ref().or(script_operation);
        if bytes_read == 0 {
            if !pending_sql.trim().is_empty() {
                let _binding = operation.map(|cx| connection.bind_operation_cx(cx));
                echo_input(out, output_options, trim_c_space_start(&pending_sql));
                let ran = execute_sql(
                    connection,
                    operation,
                    pending_sql.trim(),
                    output_options,
                    out,
                    err,
                )
                .await;
                had_error |= !ran;
                finish_sql_batch(connection, output_options, out, err, ran);
            }
            return Some(ShellOutcome {
                flow: ShellFlow::Continue,
                had_error,
            });
        }

        let line = trim_trailing_line_endings(&line_buffer);
        let trimmed = trim_fast(line);
        let pending_was_empty = pending_sql.is_empty();

        if pending_was_empty || trim_fast(&pending_sql).is_empty() {
            if line_is_all_whitespace(trimmed) {
                // Stock swallows a line of only spaces and comments while no
                // statement is pending, so a dot command after it still runs.
                echo_input(out, output_options, line);
                continue;
            }
            if trimmed.starts_with('.') {
                echo_input(out, output_options, line);
                if matches!(trimmed, ".exit" | ".quit") {
                    return Some(ShellOutcome {
                        flow: ShellFlow::Exit,
                        had_error,
                    });
                }

                if trimmed == ".help" {
                    if write_repl_help(out).is_err() {
                        return None;
                    }
                    finish_dot_command(out, err);
                    continue;
                }

                match try_execute_dot_command(
                    trimmed,
                    connection,
                    current_db_path,
                    output_options,
                    out,
                    err,
                    shell_options.nested_script(operation),
                    &mut had_error,
                )
                .await
                {
                    DotCommandResult::NotHandled => {}
                    DotCommandResult::Continue => {
                        finish_dot_command(out, err);
                        continue;
                    }
                    DotCommandResult::Exit => {
                        return Some(ShellOutcome {
                            flow: ShellFlow::Exit,
                            had_error,
                        });
                    }
                }
            }
        }

        let _binding = operation.map(|cx| connection.bind_operation_cx(cx));
        if pending_was_empty {
            let pending = scan_pending_input(line);
            if pending.complete {
                echo_input(out, output_options, trim_c_space_start(line));
                // Single-line statement fast path (bd-ih8ak): avoid copying
                // `line` into `pending_sql`, re-trimming, and clearing.
                let ran = if pending.lone_plain_statement
                    && !output_uses_column_names(output_options, false)
                {
                    execute_lone_statement(
                        connection,
                        operation,
                        trimmed,
                        trimmed,
                        output_options,
                        out,
                        err,
                    )
                    .await
                } else {
                    execute_sql(connection, operation, trimmed, output_options, out, err).await
                };
                had_error |= !ran;
                finish_sql_batch(connection, output_options, out, err, ran);
            } else {
                pending_sql.push_str(line);
            }
            continue;
        }

        pending_sql.push('\n');
        pending_sql.push_str(line);

        let pending = scan_pending_input(&pending_sql);
        if pending.complete {
            echo_input(out, output_options, trim_c_space_start(&pending_sql));
            let sql = trim_fast(&pending_sql);
            // The scan has already found what `execute_sql` would look for.
            let ran = if pending.lone_plain_statement
                && !output_uses_column_names(output_options, false)
            {
                execute_lone_statement(connection, operation, sql, sql, output_options, out, err)
                    .await
            } else {
                execute_sql(connection, operation, sql, output_options, out, err).await
            };
            had_error |= !ran;
            finish_sql_batch(connection, output_options, out, err, ran);
            pending_sql.clear();
        }
    }
}

/// `.echo on`: write a line of input, or an SQL batch, as stock's
/// `echo_group_input` does, to wherever output goes.
fn echo_input<W: Write>(out: &mut W, output_options: &OutputOptions, text: &str) {
    if output_options.echo {
        let _ = writeln!(out, "{text}");
    }
}

/// `text` without the leading bytes C's `isspace` skips, as stock keeps the
/// first line of a batch it echoes.
fn trim_c_space_start(text: &str) -> &str {
    text.trim_start_matches([' ', '\t', '\n', '\x0b', '\x0c', '\r'])
}

/// Stock's `line_is_all_whitespace`: only spaces, `--` comments and closed
/// `/* */` comments. A line that opens a block comment it does not close is
/// SQL to accumulate.
fn line_is_all_whitespace(line: &str) -> bool {
    let bytes = line.as_bytes();
    let mut at = 0;
    while at < bytes.len() {
        match bytes[at] {
            b' ' | b'\t' | b'\n' | 0x0b | 0x0c | b'\r' => at += 1,
            b'/' if bytes.get(at + 1) == Some(&b'*') => {
                match bytes[at + 2..].windows(2).position(|pair| pair == b"*/") {
                    Some(end) => at += 2 + end + 2,
                    None => return false,
                }
            }
            b'-' if bytes.get(at + 1) == Some(&b'-') => {
                match bytes[at + 2..].iter().position(|&byte| byte == b'\n') {
                    Some(end) => at += 2 + end + 1,
                    None => return true,
                }
            }
            _ => return false,
        }
    }
    true
}

/// What follows an SQL batch in stock's `process_input`: the `.changes` line
/// when the batch succeeded, then the end of a `.once`.
fn finish_sql_batch<W: Write, E: Write>(
    connection: &Connection,
    output_options: &OutputOptions,
    out: &mut ShellOutput<W>,
    err: &mut E,
    ran: bool,
) {
    if ran && output_options.count_changes {
        let _ = writeln!(
            out,
            "changes: {}   total_changes: {}",
            connection.last_change_count(),
            connection.total_change_count()
        );
    }
    if let Err(error) = out.after_sql_batch() {
        let _ = writeln!(err, "error: {error}");
    }
}

/// The end of a dot command: a `.once` counts it.
fn finish_dot_command<W: Write, E: Write>(out: &mut ShellOutput<W>, err: &mut E) {
    if let Err(error) = out.after_dot_command() {
        let _ = writeln!(err, "error: {error}");
    }
}

fn render_prompt(
    current_db_path: &str,
    pending_sql: &str,
    shell_options: ShellOptions<'_>,
) -> String {
    let primary_prompt = pending_sql.trim().is_empty();
    let is_default_db = current_db_path == DEFAULT_DB_PATH;
    let label = (!is_default_db).then(|| prompt_db_label(current_db_path));
    if primary_prompt {
        return if shell_options.colorize_prompts {
            match label {
                Some(label) => {
                    format!(
                        "{ANSI_BOLD_CYAN}fsqlite{ANSI_RESET}[{ANSI_YELLOW}{label}{ANSI_RESET}]> "
                    )
                }
                None => format!("{ANSI_BOLD_CYAN}fsqlite{ANSI_RESET}> "),
            }
        } else {
            match label {
                Some(label) => format!("fsqlite[{label}]> "),
                None => String::from(PROMPT_PRIMARY),
            }
        };
    }

    let preview = render_pending_sql_preview(pending_sql, shell_options.colorize_prompts);
    if shell_options.colorize_prompts {
        match label {
            Some(label) => {
                format!("{ANSI_DIM}...{ANSI_RESET}[{ANSI_YELLOW}{label}{ANSI_RESET}] {preview}> ")
            }
            None => format!("{ANSI_DIM}...{ANSI_RESET} {preview}> "),
        }
    } else {
        match label {
            Some(label) => format!("...[{label}] {preview}> "),
            None => format!("{PROMPT_CONTINUATION}{preview} "),
        }
    }
}

fn prompt_db_label(current_db_path: &str) -> String {
    if current_db_path == DEFAULT_DB_PATH {
        return current_db_path.to_owned();
    }

    Path::new(current_db_path)
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or(current_db_path)
        .to_owned()
}

/// Some engine checkpoints return SQLITE_ABORT. Only report an interrupt
/// when this very operation received Ctrl-C. Preserve ordinary callback
/// aborts, syntax errors and database failures.
fn shell_query_error(operation: Option<&Cx>, error: FrankenError) -> FrankenError {
    if matches!(error, FrankenError::Abort)
        && operation.and_then(Cx::cancel_reason) == Some(CancelReason::UserInterrupt)
    {
        FrankenError::Interrupt
    } else {
        error
    }
}

async fn execute_sql<W, E>(
    connection: &Connection,
    operation: Option<&Cx>,
    sql: &str,
    output_options: &OutputOptions,
    out: &mut W,
    err: &mut E,
) -> bool
where
    W: Write,
    E: Write,
{
    // The engine parses whatever it is handed, so parsing here as well is
    // only needed to split a batch, to recognize a query plan and to decide
    // whether to ask for column names. A lone INSERT, UPDATE, DELETE or
    // SELECT whose output shows no names needs none of that. If it fails,
    // the full parse runs after all, so a syntax error is still reported in
    // this parser's words and any other error in the engine's. Text with a
    // double quote is left to the batch loop: the engine may rewrite
    // double-quoted strings before it parses, so only without one is the text
    // it parses certain to be the text this parser would have checked first.
    if !output_uses_column_names(output_options, false)
        && !sql.contains('"')
        && let Some(statement_sql) =
            lone_txn_control_statement(sql).or_else(|| lone_plain_statement(sql))
    {
        return execute_lone_statement(
            connection,
            operation,
            sql,
            statement_sql,
            output_options,
            out,
            err,
        )
        .await;
    }
    let mut parser = Parser::from_sql(sql);
    let mut statement_start = 0;
    loop {
        // Connection::query returns only the final statement's rows. Execute
        // one parser-delimited statement at a time so every result is printed
        // and a later error cannot discard earlier output or side effects.
        let (statement, tail_offset) = match parser.parse_next_statement_with_tail() {
            Ok(Some(parsed)) => parsed,
            Ok(None) => return true,
            Err(error) => {
                let error = Connection::parse_error_to_franken_error(sql, error);
                let _ = writeln!(err, "error: {error}");
                return false;
            }
        };
        let statement_sql = sql[statement_start..tail_offset].trim_start();
        let is_query_plan = matches!(
            statement,
            fsqlite_ast::Statement::Explain {
                query_plan: true,
                ..
            }
        );
        // Learning the column names costs a whole prepare: a parse, semantic
        // validation, a compile and a snapshot refresh, which is more than a
        // point query costs to run. Ask only when the statement can return
        // rows and this output configuration can show or measure a name.
        let column_names = if (statement_may_return_rows(&statement)
            || (connection.count_changes_enabled()
                && matches!(
                    statement,
                    fsqlite_ast::Statement::Insert(_)
                        | fsqlite_ast::Statement::Update(_)
                        | fsqlite_ast::Statement::Delete(_)
                )))
            && output_uses_column_names(output_options, is_query_plan)
        {
            infer_result_column_names(connection, statement_sql).await
        } else {
            None
        };
        match run_statement(
            connection,
            statement_sql,
            is_query_plan,
            column_names.as_deref(),
            output_options,
            out,
            err,
        )
        .await
        {
            Ok(true) => {}
            Ok(false) => return false,
            Err(error) => {
                let error = shell_query_error(operation, error);
                let _ = writeln!(err, "error: {error}");
                return false;
            }
        }
        statement_start = tail_offset;
    }
}

/// Run `statement_sql`, the one INSERT, UPDATE, DELETE or SELECT that `sql`
/// consists of, without parsing it in the shell first.
///
/// If it fails, `sql` is parsed after all, so a syntax error is reported in
/// the shell parser's words and any other error in the engine's, exactly as
/// the batch loop of [`execute_sql`] reports them.
async fn execute_lone_statement<W, E>(
    connection: &Connection,
    operation: Option<&Cx>,
    sql: &str,
    statement_sql: &str,
    output_options: &OutputOptions,
    out: &mut W,
    err: &mut E,
) -> bool
where
    W: Write,
    E: Write,
{
    match run_statement(
        connection,
        statement_sql,
        false,
        None,
        output_options,
        out,
        err,
    )
    .await
    {
        Ok(printed) => printed,
        Err(error) => {
            let error = match Parser::from_sql(sql).parse_next_statement_with_tail() {
                Err(parse_error) => Connection::parse_error_to_franken_error(sql, parse_error),
                Ok(_) => shell_query_error(operation, error),
            };
            let _ = writeln!(err, "error: {error}");
            false
        }
    }
}

/// Run one statement and print its rows, then its timer line if asked.
///
/// `Ok(false)` means writing the output failed and that has been reported.
/// `Err` is the engine's error, left for the caller to report.
async fn run_statement<W, E>(
    connection: &Connection,
    statement_sql: &str,
    is_query_plan: bool,
    column_names: Option<&[String]>,
    output_options: &OutputOptions,
    out: &mut W,
    err: &mut E,
) -> Result<bool, FrankenError>
where
    W: Write,
    E: Write,
{
    let parameters = if output_options.parameter_table == ParameterTable::Made {
        parameter_values(connection, statement_sql).await
    } else {
        Vec::new()
    };
    let timer = output_options.timer.then(StatementTimer::start);
    let rows = if parameters.is_empty() {
        connection.query(statement_sql).await?
    } else {
        connection
            .query_with_params(statement_sql, &parameters)
            .await?
    };
    let written = if is_query_plan {
        write_query_plan_tree(&rows, out)
    } else {
        write_rows(&rows, column_names, output_options, out)
    };
    if written.is_err() {
        let _ = writeln!(err, "error: failed writing query results");
        return Ok(false);
    }
    if let Some(timer) = timer
        && writeln!(out, "{}", timer.report()).is_err()
    {
        let _ = writeln!(err, "error: failed writing query results");
        return Ok(false);
    }
    Ok(true)
}

/// The text of `sql` up to and including its semicolon, when `sql` is by its
/// tokens exactly one INSERT, UPDATE, DELETE or SELECT statement: it starts
/// with that keyword and holds no semicolon other than an optional last one.
///
/// This is the same slice the batch loop in [`execute_sql`] hands the engine
/// for such input (statement start to the end of its terminating semicolon,
/// leading whitespace trimmed), found without building a syntax tree. None of
/// these four statements can contain a semicolon, so one that is followed by
/// more tokens starts another statement and the batch loop takes over, as it
/// does for every other kind of statement and for text that does not lex.
fn lone_plain_statement(sql: &str) -> Option<&str> {
    if bytes_alone_delimit_statements(sql) {
        lone_plain_statement_by_bytes(sql)
    } else {
        lone_plain_statement_by_tokens(sql)
    }
}

/// Whether only a single-quoted string or blob can hide a semicolon in `sql`:
/// it has no double quote, backtick or bracket (the quoted names) and no
/// comment opener anywhere.
fn bytes_alone_delimit_statements(sql: &str) -> bool {
    !(sql.bytes().any(|byte| matches!(byte, b'"' | b'`' | b'['))
        || sql.contains("--")
        || sql.contains("/*"))
}

/// [`lone_plain_statement`] read off the bytes, for text that
/// [`bytes_alone_delimit_statements`] accepts.
///
/// The answer is the lexer's, with one exception that changes nothing: text
/// the lexer cannot tokenize outside a string is taken as a statement here,
/// fails in the engine, and is then reported by the batch loop's parser
/// exactly as it would have been.
fn lone_plain_statement_by_bytes(sql: &str) -> Option<&str> {
    let bytes = sql.as_bytes();
    let start = bytes.iter().position(|byte| !byte.is_ascii_whitespace())?;
    // The lexer's first token: a word runs through letters, digits,
    // underscores and non-ASCII bytes.
    let word_end = bytes[start..]
        .iter()
        .position(|byte| !(byte.is_ascii_alphanumeric() || *byte == b'_' || *byte >= 0x80))
        .map_or(bytes.len(), |length| start + length);
    let verb = &bytes[start..word_end];
    if ![&b"select"[..], b"insert", b"update", b"delete"]
        .iter()
        .any(|keyword| verb.eq_ignore_ascii_case(keyword))
    {
        return None;
    }
    let mut in_string = false;
    for (offset, byte) in bytes.iter().enumerate().skip(word_end) {
        match byte {
            b'\'' => in_string = !in_string,
            b';' if !in_string => {
                if !bytes[offset + 1..].iter().all(u8::is_ascii_whitespace) {
                    return None;
                }
                return sql.get(..=offset).map(str::trim_start);
            }
            _ => {}
        }
    }
    // An unterminated string does not lex.
    if in_string {
        return None;
    }
    Some(sql.trim_start())
}

/// [`lone_plain_statement`] by the lexer's tokens, for text with quoted names
/// or comments.
fn lone_plain_statement_by_tokens(sql: &str) -> Option<&str> {
    let mut lexer = Lexer::new(sql);
    let first = lexer.next_token();
    if !matches!(
        first.kind,
        TokenKind::KwInsert | TokenKind::KwUpdate | TokenKind::KwDelete | TokenKind::KwSelect
    ) {
        return None;
    }
    loop {
        let token = lexer.next_token();
        match token.kind {
            TokenKind::Eof => return Some(sql.get(..token.span.end as usize)?.trim_start()),
            TokenKind::Semicolon => {
                return matches!(lexer.next_token().kind, TokenKind::Eof)
                    .then(|| sql.get(..token.span.end as usize))
                    .flatten()
                    .map(str::trim_start);
            }
            TokenKind::Error(_) => return None,
            _ => {}
        }
    }
}

/// Wall-clock and process CPU time for one statement, reported in stock
/// sqlite3's `.timer on` format: `Run Time: real 0.049 user 0.031250 sys 0.015625`.
///
/// The statement runs on the shell's own runtime thread, so process CPU
/// time is the right denominator; it is sampled from `getrusage(RUSAGE_SELF)`
/// where that exists. Rendering rows is excluded, matching the stock shell,
/// which stops its clock when `sqlite3_exec` returns.
struct StatementTimer {
    started: std::time::Instant,
    cpu_at_start: Option<(f64, f64)>,
}

impl StatementTimer {
    fn start() -> Self {
        Self {
            started: std::time::Instant::now(),
            cpu_at_start: process_cpu_seconds(),
        }
    }

    fn report(&self) -> String {
        let real = self.started.elapsed().as_secs_f64();
        match (self.cpu_at_start, process_cpu_seconds()) {
            (Some((user0, sys0)), Some((user1, sys1))) => format!(
                "Run Time: real {real:.3} user {:.6} sys {:.6}",
                (user1 - user0).max(0.0),
                (sys1 - sys0).max(0.0)
            ),
            _ => format!("Run Time: real {real:.3}"),
        }
    }
}

/// `(user, system)` CPU seconds consumed by this process so far.
#[cfg(unix)]
fn process_cpu_seconds() -> Option<(f64, f64)> {
    use nix::sys::resource::{UsageWho, getrusage};
    let usage = getrusage(UsageWho::RUSAGE_SELF).ok()?;
    let seconds =
        |tv: nix::sys::time::TimeVal| tv.tv_sec() as f64 + tv.tv_usec() as f64 / 1_000_000.0;
    Some((seconds(usage.user_time()), seconds(usage.system_time())))
}

#[cfg(not(unix))]
fn process_cpu_seconds() -> Option<(f64, f64)> {
    None
}

fn write_rows<W>(
    rows: &[Row],
    column_names: Option<&[String]>,
    output_options: &OutputOptions,
    out: &mut W,
) -> io::Result<()>
where
    W: Write,
{
    // The stock shell emits headers only when the query produces a row.
    if rows.is_empty() {
        return Ok(());
    }
    let column_count = rows
        .first()
        .map(|row| row.values().len())
        .or_else(|| column_names.map(<[String]>::len))
        .unwrap_or(0);
    let resolved_column_names = resolved_column_names(column_names, column_count);

    match output_options.mode {
        OutputMode::List | OutputMode::Csv | OutputMode::Quote => {
            write_delimited_rows(rows, &resolved_column_names, output_options, out)
        }
        OutputMode::Column | OutputMode::Table | OutputMode::Markdown => {
            write_column_rows(rows, &resolved_column_names, output_options, out)
        }
        OutputMode::Line => write_line_rows(rows, &resolved_column_names, output_options, out),
        OutputMode::Insert => write_insert_rows(rows, &resolved_column_names, output_options, out),
        OutputMode::Json => write_json_rows(rows, &resolved_column_names, out),
    }
}

/// Deepest indentation the stock shell renders; it stops descending once
/// the prefix would overflow its 100-byte buffer (shell.c `eqp_render_level`).
const QUERY_PLAN_MAX_PREFIX: usize = 100 - 7;

/// Writes `EXPLAIN QUERY PLAN` rows (`id|parent|notused|detail`) as the
/// stock shell's tree, which it prints in every output mode:
///
/// ```text
/// QUERY PLAN
/// |--SEARCH a USING INTEGER PRIMARY KEY (rowid=?)
/// `--LIST SUBQUERY 1
///    `--SCAN b
/// ```
///
/// Each row is printed under the row whose id is its parent, in row order.
fn write_query_plan_tree<W>(rows: &[Row], out: &mut W) -> io::Result<()>
where
    W: Write,
{
    if rows.is_empty() {
        return Ok(());
    }
    let nodes: Vec<(i64, i64, Cow<'_, [u8]>)> = rows
        .iter()
        .map(|row| {
            let values = row.values();
            let integer_at = |index: usize| values.get(index).map_or(0, SqliteValue::to_integer);
            let detail = values
                .get(3)
                .map_or(Cow::Borrowed(&b""[..]), render_display_value);
            (integer_at(0), integer_at(1), detail)
        })
        .collect();
    out.write_all(b"QUERY PLAN\n")?;
    let mut prefix = Vec::new();
    write_query_plan_level(&nodes, 0, &mut prefix, out)
}

fn write_query_plan_level<W>(
    nodes: &[(i64, i64, Cow<'_, [u8]>)],
    parent: i64,
    prefix: &mut Vec<u8>,
    out: &mut W,
) -> io::Result<()>
where
    W: Write,
{
    let mut children = nodes
        .iter()
        .filter(|(_, node_parent, _)| *node_parent == parent);
    let mut next = children.next();
    while let Some((id, _, detail)) = next {
        next = children.next();
        out.write_all(prefix)?;
        out.write_all(if next.is_some() { b"|--" } else { b"`--" })?;
        out.write_all(detail)?;
        out.write_all(b"\n")?;
        if prefix.len() < QUERY_PLAN_MAX_PREFIX {
            let depth = prefix.len();
            prefix.extend_from_slice(if next.is_some() { b"|  " } else { b"   " });
            write_query_plan_level(nodes, *id, prefix, out)?;
            prefix.truncate(depth);
        }
    }
    Ok(())
}

#[cfg(test)]
fn format_row(row: &Row) -> String {
    let bytes = row
        .values()
        .iter()
        .map(render_display_value)
        .collect::<Vec<_>>()
        .join(&b"|"[..]);
    String::from_utf8(bytes).expect("format_row fixtures contain UTF-8")
}

fn resolved_column_names(column_names: Option<&[String]>, column_count: usize) -> Vec<String> {
    let mut resolved: Vec<String> = column_names
        .map(|names| names.iter().take(column_count).cloned().collect())
        .unwrap_or_default();
    while resolved.len() < column_count {
        resolved.push(format!("column{}", resolved.len() + 1));
    }
    resolved
}

/// List, csv and quote modes (shell.c `MODE_List`, `MODE_Csv`, `MODE_Quote`):
/// the values of a row joined by the column separator, each row ended by the
/// row separator, both as `.mode` and `.separator` set them.
fn write_delimited_rows<W>(
    rows: &[Row],
    column_names: &[String],
    output_options: &OutputOptions,
    out: &mut W,
) -> io::Result<()>
where
    W: Write,
{
    let column_separator = output_options.column_separator.as_slice();
    let row_separator = output_options.row_separator.as_slice();

    if output_options.headers && !column_names.is_empty() {
        for (index, name) in column_names.iter().enumerate() {
            if index > 0 {
                out.write_all(column_separator)?;
            }
            out.write_all(&render_output_header(name, output_options))?;
        }
        out.write_all(row_separator)?;
    }

    for row in rows {
        for (index, value) in row.values().iter().enumerate() {
            if index > 0 {
                out.write_all(column_separator)?;
            }
            out.write_all(&render_output_value(value, output_options))?;
        }
        out.write_all(row_separator)?;
    }
    Ok(())
}

fn write_column_rows<W>(
    rows: &[Row],
    column_names: &[String],
    options: &OutputOptions,
    out: &mut W,
) -> io::Result<()>
where
    W: Write,
{
    let column_count = rows
        .first()
        .map(|row| row.values().len())
        .unwrap_or(column_names.len());
    let mut widths = vec![0usize; column_count];
    let rendered_names: Vec<_> = column_names
        .iter()
        .take(column_count)
        .map(|name| translate_column_line(name.as_bytes()).0)
        .collect();

    for (width, name) in widths.iter_mut().zip(&rendered_names) {
        *width = display_character_count(name);
    }

    let mut has_multiline_row = false;
    let rendered_rows = rows
        .iter()
        .map(|row| {
            let mut height = 1;
            let cells = row
                .values()
                .iter()
                .zip(&mut widths)
                .map(|(value, width)| {
                    let cell = ColumnCell::new(render_display_or_null(value, &options.null_value));
                    *width = (*width).max(display_character_count(&cell.first));
                    for line in &cell.continuations {
                        *width = (*width).max(display_character_count(line));
                    }
                    height = height.max(1 + cell.continuations.len());
                    cell
                })
                .collect::<Vec<_>>();
            has_multiline_row |= height > 1;
            (cells, height)
        })
        .collect::<Vec<_>>();

    let grid = options.mode != OutputMode::Column;
    let table = options.mode == OutputMode::Table;
    if table {
        write_grid_rule(&widths, b'+', out)?;
    }
    if grid {
        write_column_line(
            rendered_names.iter().map(Cow::as_ref),
            &widths,
            ColumnLine::GridHeader,
            out,
        )?;
        write_grid_rule(&widths, if table { b'+' } else { b'|' }, out)?;
    } else if options.headers && !rendered_names.is_empty() {
        write_column_line(
            rendered_names.iter().map(Cow::as_ref),
            &widths,
            ColumnLine::Plain,
            out,
        )?;
        let underline = widths
            .iter()
            .map(|width| "-".repeat(*width))
            .collect::<Vec<_>>()
            .join(COLUMN_MODE_SEPARATOR);
        writeln!(out, "{underline}")?;
    }

    let style = if grid {
        ColumnLine::GridValue
    } else {
        ColumnLine::Plain
    };
    for (index, (cells, height)) in rendered_rows.iter().enumerate() {
        for line in 0..*height {
            write_column_line(
                cells.iter().map(|cell| cell.line(line)),
                &widths,
                style,
                out,
            )?;
        }
        if table && (has_multiline_row || index + 1 == rendered_rows.len()) {
            write_grid_rule(&widths, b'+', out)?;
        } else if !grid && has_multiline_row && index + 1 < rendered_rows.len() {
            writeln!(out)?;
        }
    }

    Ok(())
}

/// What `.mode column` writes between cells (shell.c `colSep = "  "`); column
/// mode ignores `.separator`.
const COLUMN_MODE_SEPARATOR: &str = "  ";

/// sqlite3 `.mode line` right-aligns column names in a field at least this
/// wide (shell.c `MODE_Line`: `int w = 5;`).
const LINE_MODE_MIN_NAME_WIDTH: usize = 5;

/// `.mode line` (shell.c `MODE_Line`): one `name = value` line per column,
/// each line and each gap between rows written as the row separator.
fn write_line_rows<W>(
    rows: &[Row],
    column_names: &[String],
    output_options: &OutputOptions,
    out: &mut W,
) -> io::Result<()>
where
    W: Write,
{
    // sqlite3 pads every name to the longest one (minimum 5) so the `=` signs
    // line up: `   id = 1` / `name = x`. It measures and pads in bytes
    // (`strlen30` and `%*s`), so a two-byte `é` takes two columns of the field.
    let name_width = column_names
        .iter()
        .map(String::len)
        .max()
        .unwrap_or(0)
        .max(LINE_MODE_MIN_NAME_WIDTH);
    let row_separator = output_options.row_separator.as_slice();
    for (row_index, row) in rows.iter().enumerate() {
        if row_index > 0 {
            out.write_all(row_separator)?;
        }
        for (column_index, value) in row.values().iter().enumerate() {
            let name = column_names
                .get(column_index)
                .map_or("column", String::as_str);
            let padding = name_width.saturating_sub(name.len());
            write!(out, "{:padding$}{name} = ", "")?;
            out.write_all(&render_display_or_null(value, &output_options.null_value))?;
            out.write_all(row_separator)?;
        }
    }
    Ok(())
}

/// `.mode insert` (shell.c `MODE_Insert`): one `INSERT INTO table VALUES(..);`
/// per row, naming the columns after the table when headers are on.
fn write_insert_rows<W>(
    rows: &[Row],
    column_names: &[String],
    output_options: &OutputOptions,
    out: &mut W,
) -> io::Result<()>
where
    W: Write,
{
    let mut prefix = b"INSERT INTO ".to_vec();
    prefix.extend_from_slice(&output_options.insert_table);
    if output_options.headers {
        prefix.push(b'(');
        for (index, name) in column_names.iter().enumerate() {
            if index > 0 {
                prefix.push(b',');
            }
            prefix.extend_from_slice(&quote_shell_identifier(name.as_bytes()));
        }
        prefix.push(b')');
    }
    prefix.extend_from_slice(b" VALUES(");
    for row in rows {
        out.write_all(&prefix)?;
        for (index, value) in row.values().iter().enumerate() {
            if index > 0 {
                out.write_all(b",")?;
            }
            out.write_all(&render_insert_value(value))?;
        }
        out.write_all(b");\n")?;
    }
    Ok(())
}

/// `.mode json` (shell.c `MODE_Json`): the statement's rows as one JSON array
/// of objects keyed by column name, one row per line: `[{"a":1},` then
/// `{"a":2}]`. A statement without rows prints nothing.
fn write_json_rows<W>(rows: &[Row], column_names: &[String], out: &mut W) -> io::Result<()>
where
    W: Write,
{
    for (row_index, row) in rows.iter().enumerate() {
        out.write_all(if row_index == 0 {
            &b"[{"[..]
        } else {
            &b",\n{"[..]
        })?;
        for (column_index, value) in row.values().iter().enumerate() {
            if column_index > 0 {
                out.write_all(b",")?;
            }
            let name = column_names.get(column_index).map_or("", String::as_str);
            out.write_all(&render_json_string(name.as_bytes()))?;
            out.write_all(b":")?;
            out.write_all(&render_json_value(value))?;
        }
        out.write_all(b"}")?;
    }
    if !rows.is_empty() {
        out.write_all(b"]\n")?;
    }
    Ok(())
}

fn display_character_count(value: &[u8]) -> usize {
    // The stock column renderer counts UTF-8 leading bytes for field widths.
    value.iter().filter(|&&byte| byte & 0xc0 != 0x80).count()
}

struct ColumnCell<'a> {
    first: Cow<'a, [u8]>,
    continuations: Vec<Cow<'a, [u8]>>,
}

impl<'a> ColumnCell<'a> {
    fn new(value: Cow<'a, [u8]>) -> Self {
        // Only text and BLOB values can contain line breaks. The display
        // renderer borrows those bytes and owns the generated numeric text.
        let Cow::Borrowed(bytes) = value else {
            return Self {
                first: value,
                continuations: Vec::new(),
            };
        };
        let (first, mut tail) = translate_column_line(bytes);
        let mut continuations = Vec::new();
        while let Some(bytes) = tail {
            let (line, rest) = translate_column_line(bytes);
            continuations.push(line);
            tail = rest;
        }
        Self {
            first,
            continuations,
        }
    }

    fn line(&self, index: usize) -> &[u8] {
        if index == 0 {
            &self.first
        } else {
            self.continuations.get(index - 1).map_or(b"", Cow::as_ref)
        }
    }
}

fn translate_column_line(value: &[u8]) -> (Cow<'_, [u8]>, Option<&[u8]>) {
    // The default sqlite3 column mode wraps at sixty display characters.
    const WRAP_WIDTH: usize = 60;
    const TAB_STOP: usize = 8;
    let mut expanded = None;
    let mut remaining = value;
    let mut column = 0;
    while column < WRAP_WIDTH {
        let Some((&byte, tail)) = remaining.split_first() else {
            break;
        };
        match byte {
            b'\t' => {
                let spaces = (TAB_STOP - column % TAB_STOP).min(WRAP_WIDTH - column);
                let output = expanded.get_or_insert_with(|| {
                    let consumed = value.len() - remaining.len();
                    value[..consumed].to_vec()
                });
                output.extend(std::iter::repeat_n(b' ', spaces));
                remaining = tail;
                column += spaces;
            }
            b' '..=u8::MAX => {
                // Stock consumes continuation bytes with the preceding byte,
                // including runs that do not form a valid UTF-8 sequence.
                let len = 1 + tail.iter().take_while(|&&byte| byte & 0xc0 == 0x80).count();
                if let Some(output) = &mut expanded {
                    output.extend_from_slice(&remaining[..len]);
                }
                remaining = &remaining[len..];
                column += 1;
            }
            _ => break,
        }
    }
    let consumed = value.len() - remaining.len();
    let line = expanded.map_or(Cow::Borrowed(&value[..consumed]), Cow::Owned);
    let tail = match remaining {
        [b' '..=u8::MAX, ..] => remaining,
        [] | [0, ..] => &[],
        [b'\r', b'\n', tail @ ..] | [_, tail @ ..] => tail,
    };
    (line, (!tail.is_empty()).then_some(tail))
}

fn write_grid_rule(widths: &[usize], joint: u8, out: &mut impl Write) -> io::Result<()> {
    out.write_all(&[joint])?;
    for &width in widths {
        write!(out, "{:-<width$}", "", width = width + 2)?;
        out.write_all(&[joint])?;
    }
    writeln!(out)
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ColumnLine {
    Plain,
    GridHeader,
    GridValue,
}

fn write_column_line<'a, W: Write>(
    values: impl IntoIterator<Item = &'a [u8]>,
    widths: &[usize],
    style: ColumnLine,
    out: &mut W,
) -> io::Result<()> {
    let grid = style != ColumnLine::Plain;
    for (index, (value, width)) in values.into_iter().zip(widths).enumerate() {
        if grid {
            out.write_all(b"| ")?;
        } else if index > 0 {
            out.write_all(COLUMN_MODE_SEPARATOR.as_bytes())?;
        }
        let padding = width.saturating_sub(display_character_count(value));
        let left = if style == ColumnLine::GridHeader {
            padding / 2
        } else {
            0
        };
        if left != 0 {
            write!(out, "{:left$}", "")?;
        }
        out.write_all(value)?;
        write!(
            out,
            "{:right$}",
            "",
            right = padding - left + usize::from(grid)
        )?;
    }
    if grid {
        out.write_all(b"|")?;
    }
    writeln!(out)
}

/// A header name in list, csv or quote mode.
fn render_output_header<'a>(name: &'a str, output_options: &OutputOptions) -> Cow<'a, [u8]> {
    match output_options.mode {
        OutputMode::Csv => Cow::Owned(render_csv_field(
            name.as_bytes(),
            &output_options.column_separator,
        )),
        // sqlite3 `.mode quote` SQL-quotes header names too: `'x','y'`.
        OutputMode::Quote => Cow::Owned(render_sql_text_literal(name.as_bytes())),
        OutputMode::List
        | OutputMode::Column
        | OutputMode::Table
        | OutputMode::Markdown
        | OutputMode::Line
        | OutputMode::Insert
        | OutputMode::Json => Cow::Borrowed(name.as_bytes()),
    }
}

/// A value in list, csv or quote mode.
fn render_output_value<'a>(
    value: &'a SqliteValue,
    output_options: &'a OutputOptions,
) -> Cow<'a, [u8]> {
    match output_options.mode {
        // sqlite3 `.mode quote` lowercases blob hex (`X'0aff'`) unlike the other
        // SQL-literal display modes; oracle-diff tooling reads it byte-exact.
        OutputMode::Quote => Cow::Owned(render_quote_value(value)),
        // Stock csv writes `.nullvalue` bare, never quoted.
        OutputMode::Csv if !matches!(value, SqliteValue::Null) => Cow::Owned(render_csv_field(
            &render_display_value(value),
            &output_options.column_separator,
        )),
        OutputMode::List
        | OutputMode::Csv
        | OutputMode::Column
        | OutputMode::Table
        | OutputMode::Markdown
        | OutputMode::Line
        | OutputMode::Insert
        | OutputMode::Json => render_display_or_null(value, &output_options.null_value),
    }
}

/// `list` / `column` / `line` value rendering, matching sqlite3's display
/// modes (bd-zy4es): they print `sqlite3_column_text()` verbatim — bare text
/// (no SQL quoting), an empty string for NULL (the default `.nullvalue`), a
/// blob's raw bytes, and the engine's REAL-to-TEXT form for numbers.
fn render_display_value(value: &SqliteValue) -> Cow<'_, [u8]> {
    let bytes = match value {
        SqliteValue::Null => return Cow::Borrowed(b""),
        // The stored bytes, not the lossy `&str` view, so TEXT that is not
        // valid UTF-8 prints as the stock shell prints it rather than as
        // U+FFFD replacement characters.
        SqliteValue::Text(text) => text.as_bytes_direct(),
        SqliteValue::Blob(bytes) => bytes.as_ref(),
        _ => return Cow::Owned(value.to_string().into_bytes()),
    };
    // The stock shell writes these values as C strings. Preserve raw bytes
    // up to the first NUL, rather than replacing invalid UTF-8 sequences.
    let len = bytes
        .iter()
        .position(|&byte| byte == 0)
        .unwrap_or(bytes.len());
    Cow::Borrowed(&bytes[..len])
}

/// [`render_display_value`] with `.nullvalue`'s text standing in for NULL.
fn render_display_or_null<'a>(value: &'a SqliteValue, null_value: &'a [u8]) -> Cow<'a, [u8]> {
    if matches!(value, SqliteValue::Null) {
        Cow::Borrowed(null_value)
    } else {
        render_display_value(value)
    }
}

/// `sqlite3 .mode quote` renders REAL columns with `sqlite3_snprintf("%!.20g")`
/// (shell.c, `MODE_Quote`): the full 18-19 significant digits of the exact
/// double, decimal point kept, so an INSERT built from the output reproduces
/// the stored value bit for bit.
const QUOTE_MODE_REAL_PRECISION: usize = 20;

/// `.mode quote` value rendering: sqlite3's SQL-literal output (shell.c
/// `MODE_Quote`). NULL is bare, text is `'..'` with `''` escaping, integers are
/// bare, blob hex is lowercase (`X'0aff'`), and reals carry sqlite3's `%!.20g`
/// expansion (`0.1` -> `0.1000000000000000056`, `1e300` ->
/// `1.000000000000000052e+300`) instead of the 17-digit REAL-to-TEXT form, so
/// oracle byte-diff tooling compares cleanly (bd-7p5z3). Text stops at its
/// first NUL, as the stock shell's C strings do.
fn render_quote_value(value: &SqliteValue) -> Vec<u8> {
    match value {
        SqliteValue::Null => b"NULL".to_vec(),
        SqliteValue::Text(_) => render_sql_text_literal(&render_display_value(value)),
        SqliteValue::Blob(bytes) => render_hex_blob_literal(bytes),
        SqliteValue::Float(real) => {
            format_sqlite_float_g(*real, QUOTE_MODE_REAL_PRECISION).into_bytes()
        }
        SqliteValue::Integer(_) => value.to_string().into_bytes(),
    }
}

/// `.mode insert` value rendering (shell.c `MODE_Insert`): NULL and integers
/// bare, text through [`render_escaped_sql_text_literal`], blobs as `X'..'`,
/// infinities as `9.0e+999` / `-9.0e+999` (which read back as infinities), a
/// REAL with an integral value inside the 64-bit range as `%lld.0`, and any
/// other REAL as `%!.20g`.
fn render_insert_value(value: &SqliteValue) -> Vec<u8> {
    match value {
        SqliteValue::Null => b"NULL".to_vec(),
        SqliteValue::Text(_) => render_escaped_sql_text_literal(&render_display_value(value)),
        SqliteValue::Blob(bytes) => render_hex_blob_literal(bytes),
        SqliteValue::Float(real) if real.is_infinite() => {
            shell_infinity_literal(*real).as_bytes().to_vec()
        }
        // Stock tests `r==(double)(sqlite3_int64)r`. The cast is only defined
        // inside the 64-bit range: outside it x86 yields INT64_MIN, which never
        // equals the value, so those REALs take the `%!.20g` branch, as here.
        SqliteValue::Float(real)
            if real.fract() == 0.0 && (-I64_LIMIT_AS_F64..I64_LIMIT_AS_F64).contains(real) =>
        {
            #[allow(
                clippy::cast_possible_truncation,
                reason = "the value is integral and inside the i64 range"
            )]
            let integer = *real as i64;
            format!("{integer}.0").into_bytes()
        }
        SqliteValue::Float(real) => {
            format_sqlite_float_g(*real, QUOTE_MODE_REAL_PRECISION).into_bytes()
        }
        SqliteValue::Integer(_) => value.to_string().into_bytes(),
    }
}

/// 2^63, the first REAL past the top of the 64-bit integer range.
const I64_LIMIT_AS_F64: f64 = 9_223_372_036_854_775_808.0;

/// How the stock shell's insert and json modes write an infinite REAL.
const fn shell_infinity_literal(real: f64) -> &'static str {
    if real.is_sign_positive() {
        "9.0e+999"
    } else {
        "-9.0e+999"
    }
}

/// `.mode json` value rendering (shell.c `MODE_Json`): NULL as `null`,
/// numbers bare (REALs as `%!.20g`, infinities as `9.0e+999` / `-9.0e+999`),
/// and text and blob bytes as JSON strings.
fn render_json_value(value: &SqliteValue) -> Vec<u8> {
    match value {
        SqliteValue::Null => b"null".to_vec(),
        SqliteValue::Text(_) => render_json_string(&render_display_value(value)),
        SqliteValue::Blob(bytes) => render_json_string(bytes),
        SqliteValue::Float(real) if real.is_infinite() => {
            shell_infinity_literal(*real).as_bytes().to_vec()
        }
        SqliteValue::Float(real) => {
            format_sqlite_float_g(*real, QUOTE_MODE_REAL_PRECISION).into_bytes()
        }
        SqliteValue::Integer(_) => value.to_string().into_bytes(),
    }
}

/// The stock shell's `output_json_string`: the bytes in double quotes with `"`
/// and `\` backslash-escaped, `\b \f \n \r \t` by name, every other byte below
/// 0x20 as `\u00XX`, and all other bytes copied. The 3.46 shell's code means
/// exactly this but prints the other controls through `oputf("u%04x", c)`,
/// dropping the backslash, and holds the byte in a signed `char`, so a byte
/// from 0x80 outside valid UTF-8 comes out as `uffffffXX`. Both are invalid
/// JSON, and SQLite 3.54 writes `\u00XX` and copies those text bytes, as here.
fn render_json_string(text: &[u8]) -> Vec<u8> {
    let mut rendered = Vec::with_capacity(text.len() + 2);
    rendered.push(b'"');
    for &byte in text {
        match byte {
            b'"' => rendered.extend_from_slice(b"\\\""),
            b'\\' => rendered.extend_from_slice(b"\\\\"),
            0x08 => rendered.extend_from_slice(b"\\b"),
            0x0c => rendered.extend_from_slice(b"\\f"),
            b'\n' => rendered.extend_from_slice(b"\\n"),
            b'\r' => rendered.extend_from_slice(b"\\r"),
            b'\t' => rendered.extend_from_slice(b"\\t"),
            0x00..=0x1f => {
                let _ = write!(rendered, "\\u{byte:04x}");
            }
            _ => rendered.push(byte),
        }
    }
    rendered.push(b'"');
    rendered
}

/// The stock shell's `output_quoted_string`: the text in single quotes with
/// each `'` doubled; line breaks stay literal.
fn render_sql_text_literal(text: &[u8]) -> Vec<u8> {
    let mut quoted = Vec::with_capacity(text.len() + 2);
    quoted.push(b'\'');
    for &byte in text {
        quoted.push(byte);
        if byte == b'\'' {
            quoted.push(b'\'');
        }
    }
    quoted.push(b'\'');
    quoted
}

/// The stock shell's `output_quoted_escaped_string`, how `.mode insert` writes
/// TEXT so each statement stays on one line: text without a line feed or
/// carriage return is a plain [`render_sql_text_literal`]. Otherwise each line
/// feed becomes a marker the text does not contain (`\n`, else `\012`, else
/// `(\n0)`, `(\n1)`, ...) and the literal is wrapped in
/// `replace(..,'marker',char(10))`; carriage returns likewise, with `\r`,
/// `\015` and `char(13)`, inside the line-feed `replace`.
fn render_escaped_sql_text_literal(text: &[u8]) -> Vec<u8> {
    let line_feed_marker = text
        .contains(&b'\n')
        .then(|| unused_marker(text, b"\\n", b"\\012"));
    let carriage_return_marker = text
        .contains(&b'\r')
        .then(|| unused_marker(text, b"\\r", b"\\015"));
    if line_feed_marker.is_none() && carriage_return_marker.is_none() {
        return render_sql_text_literal(text);
    }
    let mut rendered = Vec::with_capacity(text.len() + 48);
    for marker in [&line_feed_marker, &carriage_return_marker] {
        if marker.is_some() {
            rendered.extend_from_slice(b"replace(");
        }
    }
    rendered.push(b'\'');
    for &byte in text {
        match (byte, &line_feed_marker, &carriage_return_marker) {
            (b'\'', _, _) => rendered.extend_from_slice(b"''"),
            (b'\n', Some(marker), _) | (b'\r', _, Some(marker)) => {
                rendered.extend_from_slice(marker);
            }
            _ => rendered.push(byte),
        }
    }
    rendered.push(b'\'');
    for (marker, code) in [(&carriage_return_marker, 13), (&line_feed_marker, 10)] {
        if let Some(marker) = marker {
            rendered.extend_from_slice(b",'");
            rendered.extend_from_slice(marker);
            let _ = write!(rendered, "',char({code}))");
        }
    }
    rendered
}

/// The stock shell's `unused_string`: the first of `first`, `second`,
/// `(first0)`, `(first1)`, ... that does not occur in `text`.
fn unused_marker(text: &[u8], first: &[u8], second: &[u8]) -> Vec<u8> {
    for candidate in [first, second] {
        if !contains_bytes(text, candidate) {
            return candidate.to_vec();
        }
    }
    let mut counter = 0_u64;
    loop {
        let mut candidate = b"(".to_vec();
        candidate.extend_from_slice(first);
        let _ = write!(candidate, "{counter})");
        if !contains_bytes(text, &candidate) {
            return candidate;
        }
        counter += 1;
    }
}

/// Whether `needle` occurs in `haystack`; an empty needle always does, as with
/// C `strstr`.
fn contains_bytes(haystack: &[u8], needle: &[u8]) -> bool {
    needle.is_empty()
        || haystack
            .windows(needle.len())
            .any(|window| window == needle)
}

/// A blob as the stock shell's `output_hex_blob` writes it: `X'` and lowercase
/// hex digits.
fn render_hex_blob_literal(bytes: &[u8]) -> Vec<u8> {
    let mut rendered = Vec::with_capacity(bytes.len() * 2 + 3);
    rendered.extend_from_slice(b"X'");
    for byte in bytes {
        let _ = write!(rendered, "{byte:02x}");
    }
    rendered.push(b'\'');
    rendered
}

/// The stock shell's `output_csv` for one field: double-quoted, with each `"`
/// doubled, when it is empty, holds a byte its `needCsvQuote` table marks
/// (controls, space, `"`, `'`, DEL and every byte from 0x80), or contains the
/// column separator; otherwise bare.
fn render_csv_field(value: &[u8], column_separator: &[u8]) -> Vec<u8> {
    if value.is_empty()
        || value
            .iter()
            .any(|&byte| byte <= b' ' || byte >= 0x7f || matches!(byte, b'"' | b'\''))
        || contains_bytes(value, column_separator)
    {
        let mut quoted = Vec::new();
        quoted.push(b'"');
        for &byte in value {
            quoted.push(byte);
            if byte == b'"' {
                quoted.push(b'"');
            }
        }
        quoted.push(b'"');
        quoted
    } else {
        value.to_vec()
    }
}

/// Whether `statement` can produce result rows (and so result column names).
fn statement_may_return_rows(statement: &fsqlite_ast::Statement) -> bool {
    use fsqlite_ast::Statement;
    match statement {
        Statement::Select(_) | Statement::Pragma(_) | Statement::Explain { .. } => true,
        Statement::Insert(insert) => !insert.returning.is_empty(),
        Statement::Update(update) => !update.returning.is_empty(),
        Statement::Delete(delete) => !delete.returning.is_empty(),
        _ => false,
    }
}

/// Whether [`write_rows`] can show or measure a column name under these options.
///
/// The delimited and insert modes print names only as a header row or column
/// list. Column mode sizes every column to its name even with headers off, line
/// mode prints a name on every line and json keys every value by its name, so
/// those always need them. A query-plan tree has no columns.
const fn output_uses_column_names(output_options: &OutputOptions, is_query_plan: bool) -> bool {
    if is_query_plan {
        return false;
    }
    match output_options.mode {
        OutputMode::Column
        | OutputMode::Table
        | OutputMode::Markdown
        | OutputMode::Line
        | OutputMode::Json => true,
        OutputMode::List | OutputMode::Csv | OutputMode::Quote | OutputMode::Insert => {
            output_options.headers
        }
    }
}

async fn infer_result_column_names(connection: &Connection, sql: &str) -> Option<Vec<String>> {
    let statement = last_sql_statement(sql)?;
    let prepared = connection.prepare(statement).await.ok()?;
    let column_names = prepared.column_names();
    (!column_names.is_empty()).then_some(column_names)
}

fn render_pending_sql_preview(pending_sql: &str, colorize: bool) -> String {
    let preview = last_sql_statement(pending_sql).unwrap_or(pending_sql);
    let collapsed = preview.split_whitespace().collect::<Vec<_>>().join(" ");
    let preview = truncate_preview(&collapsed, 28);
    if preview.is_empty() {
        String::from("...")
    } else if colorize {
        highlight_sql(&preview)
    } else {
        preview
    }
}

fn truncate_preview(text: &str, max_chars: usize) -> String {
    let mut truncated = text.chars().take(max_chars).collect::<String>();
    if text.chars().count() > max_chars {
        truncated.push_str("...");
    }
    truncated
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StatementScanState {
    Normal,
    SingleQuote,
    DoubleQuote,
    Backtick,
    BracketIdent,
    LineComment,
    BlockComment,
}

impl StatementScanState {
    const fn is_unterminated(self) -> bool {
        matches!(
            self,
            Self::SingleQuote
                | Self::DoubleQuote
                | Self::Backtick
                | Self::BracketIdent
                | Self::BlockComment
        )
    }
}

/// How far the statement [`statement_complete`] is reading has got into
/// `CREATE [TEMP|TEMPORARY] TRIGGER`.
///
/// `sqlite3_complete()` looks at no other words, so the words themselves are
/// never stored.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StatementHead {
    /// No word of the statement has been read.
    Start,
    /// `CREATE`.
    Create,
    /// `CREATE TEMP` or `CREATE TEMPORARY`.
    CreateTemp,
    /// A trigger: its body's semicolons do not end the statement.
    Trigger,
    /// Any other statement.
    Other,
}

impl StatementHead {
    /// The head once `word` has been read after it.
    const fn after(self, word: &[u8]) -> Self {
        match self {
            Self::Start if word.eq_ignore_ascii_case(b"CREATE") => Self::Create,
            Self::Create
                if word.eq_ignore_ascii_case(b"TEMP")
                    || word.eq_ignore_ascii_case(b"TEMPORARY") =>
            {
                Self::CreateTemp
            }
            Self::Create | Self::CreateTemp if word.eq_ignore_ascii_case(b"TRIGGER") => {
                Self::Trigger
            }
            Self::Trigger => Self::Trigger,
            Self::Start | Self::Create | Self::CreateTemp | Self::Other => Self::Other,
        }
    }
}

fn is_line_comment_start(bytes: &[u8], i: usize) -> bool {
    if bytes.get(i) != Some(&b'-') {
        return false;
    }
    if bytes.get(i + 1) != Some(&b'-') {
        return false;
    }
    true
}

fn is_identifier_start(byte: u8) -> bool {
    byte.is_ascii_alphabetic() || byte == b'_'
}

fn is_identifier_continue(byte: u8) -> bool {
    is_identifier_start(byte) || byte.is_ascii_digit()
}

fn last_sql_statement(buffer: &str) -> Option<&str> {
    let bytes = buffer.as_bytes();
    let mut state = StatementScanState::Normal;
    let mut statement_start = 0usize;
    let mut last_statement = None;
    let mut i = 0usize;

    while i < bytes.len() {
        let byte = bytes[i];
        match state {
            StatementScanState::Normal => {
                if is_line_comment_start(bytes, i) {
                    state = StatementScanState::LineComment;
                    i += 2;
                    continue;
                }
                if is_block_comment_start(bytes, i) {
                    state = StatementScanState::BlockComment;
                    i += 2;
                    continue;
                }
                if byte == b'\'' {
                    state = StatementScanState::SingleQuote;
                    i += 1;
                    continue;
                }
                if byte == b'"' {
                    state = StatementScanState::DoubleQuote;
                    i += 1;
                    continue;
                }
                if byte == b'`' {
                    state = StatementScanState::Backtick;
                    i += 1;
                    continue;
                }
                if byte == b'[' {
                    state = StatementScanState::BracketIdent;
                    i += 1;
                    continue;
                }
                if byte == b';' {
                    let statement = buffer[statement_start..=i].trim();
                    if sql_segment_has_tokens(statement) {
                        last_statement = Some(statement);
                    }
                    statement_start = i + 1;
                }
                i += 1;
            }
            StatementScanState::SingleQuote => {
                if byte == b'\'' {
                    if bytes.get(i + 1) == Some(&b'\'') {
                        i += 2;
                    } else {
                        state = StatementScanState::Normal;
                        i += 1;
                    }
                } else {
                    i += buffer[i..].chars().next().map_or(1, char::len_utf8);
                }
            }
            StatementScanState::DoubleQuote => {
                if byte == b'"' {
                    if bytes.get(i + 1) == Some(&b'"') {
                        i += 2;
                    } else {
                        state = StatementScanState::Normal;
                        i += 1;
                    }
                } else {
                    i += buffer[i..].chars().next().map_or(1, char::len_utf8);
                }
            }
            StatementScanState::Backtick => {
                if byte == b'`' {
                    if bytes.get(i + 1) == Some(&b'`') {
                        i += 2;
                    } else {
                        state = StatementScanState::Normal;
                        i += 1;
                    }
                } else {
                    i += buffer[i..].chars().next().map_or(1, char::len_utf8);
                }
            }
            StatementScanState::BracketIdent => {
                if byte == b']' {
                    if bytes.get(i + 1) == Some(&b']') {
                        i += 2;
                    } else {
                        state = StatementScanState::Normal;
                        i += 1;
                    }
                } else {
                    i += buffer[i..].chars().next().map_or(1, char::len_utf8);
                }
            }
            StatementScanState::LineComment => {
                if byte == b'\n' || byte == b'\r' {
                    state = StatementScanState::Normal;
                }
                i += 1;
            }
            StatementScanState::BlockComment => {
                if is_block_comment_end(bytes, i) {
                    state = StatementScanState::Normal;
                    i += 2;
                } else {
                    i += buffer[i..].chars().next().map_or(1, char::len_utf8);
                }
            }
        }
    }

    let trailing = buffer[statement_start..].trim();
    if sql_segment_has_tokens(trailing) {
        last_statement = Some(trailing);
    }

    last_statement
}

fn sql_segment_has_tokens(segment: &str) -> bool {
    let bytes = segment.as_bytes();
    let mut state = StatementScanState::Normal;
    let mut i = 0usize;

    while i < bytes.len() {
        let byte = bytes[i];
        match state {
            StatementScanState::Normal => {
                if byte.is_ascii_whitespace() {
                    i += 1;
                    continue;
                }
                if is_line_comment_start(bytes, i) {
                    state = StatementScanState::LineComment;
                    i += 2;
                    continue;
                }
                if is_block_comment_start(bytes, i) {
                    state = StatementScanState::BlockComment;
                    i += 2;
                    continue;
                }
                return true;
            }
            StatementScanState::SingleQuote
            | StatementScanState::DoubleQuote
            | StatementScanState::Backtick
            | StatementScanState::BracketIdent => unreachable!(),
            StatementScanState::LineComment => {
                if byte == b'\n' || byte == b'\r' {
                    state = StatementScanState::Normal;
                }
                i += 1;
            }
            StatementScanState::BlockComment => {
                if is_block_comment_end(bytes, i) {
                    state = StatementScanState::Normal;
                    i += 2;
                } else {
                    i += segment[i..].chars().next().map_or(1, char::len_utf8);
                }
            }
        }
    }

    false
}

fn highlight_sql(sql: &str) -> String {
    let bytes = sql.as_bytes();
    let mut highlighted = String::with_capacity(sql.len() + 32);
    let mut i = 0usize;

    while i < bytes.len() {
        if is_line_comment_start(bytes, i) {
            let start = i;
            i += 2;
            while i < bytes.len() && !matches!(bytes[i], b'\n' | b'\r') {
                i += sql[i..].chars().next().map_or(1, char::len_utf8);
            }
            push_colored_segment(&mut highlighted, &sql[start..i], ANSI_DIM);
            continue;
        }

        if is_block_comment_start(bytes, i) {
            let start = i;
            i += 2;
            while i < bytes.len() && !is_block_comment_end(bytes, i) {
                i += sql[i..].chars().next().map_or(1, char::len_utf8);
            }
            if is_block_comment_end(bytes, i) {
                i += 2;
            }
            push_colored_segment(&mut highlighted, &sql[start..i], ANSI_DIM);
            continue;
        }

        match bytes[i] {
            b'\'' => {
                let start = i;
                i += 1;
                while i < bytes.len() {
                    if bytes[i] == b'\'' {
                        if bytes.get(i + 1) == Some(&b'\'') {
                            i += 2;
                        } else {
                            i += 1;
                            break;
                        }
                    } else {
                        i += sql[i..].chars().next().map_or(1, char::len_utf8);
                    }
                }
                push_colored_segment(&mut highlighted, &sql[start..i], ANSI_GREEN);
            }
            byte if byte.is_ascii_digit() => {
                let start = i;
                i += 1;
                while i < bytes.len()
                    && (bytes[i].is_ascii_alphanumeric()
                        || matches!(bytes[i], b'.' | b'+' | b'-' | b'_'))
                {
                    i += 1;
                }
                push_colored_segment(&mut highlighted, &sql[start..i], ANSI_MAGENTA);
            }
            byte if is_identifier_start(byte) => {
                let start = i;
                i += 1;
                while i < bytes.len() && is_identifier_continue(bytes[i]) {
                    i += 1;
                }
                let word = &sql[start..i];
                if is_sql_keyword(word) {
                    push_colored_segment(&mut highlighted, word, ANSI_BOLD_BLUE);
                } else {
                    highlighted.push_str(word);
                }
            }
            _ => {
                let ch = sql[i..]
                    .chars()
                    .next()
                    .expect("slice should contain a char");
                highlighted.push(ch);
                i += ch.len_utf8();
            }
        }
    }

    highlighted
}

fn push_colored_segment(buffer: &mut String, segment: &str, color: &str) {
    buffer.push_str(color);
    buffer.push_str(segment);
    buffer.push_str(ANSI_RESET);
}

fn is_sql_keyword(token: &str) -> bool {
    matches!(
        token.to_ascii_uppercase().as_str(),
        "ALTER"
            | "ANALYZE"
            | "AND"
            | "AS"
            | "ASC"
            | "ATTACH"
            | "BEGIN"
            | "BY"
            | "CASE"
            | "CHECK"
            | "COMMIT"
            | "CREATE"
            | "DELETE"
            | "DESC"
            | "DETACH"
            | "DISTINCT"
            | "DROP"
            | "ELSE"
            | "END"
            | "EXISTS"
            | "EXPLAIN"
            | "FROM"
            | "GROUP"
            | "HAVING"
            | "IN"
            | "INDEX"
            | "INSERT"
            | "INTO"
            | "IS"
            | "JOIN"
            | "LEFT"
            | "LIMIT"
            | "NOT"
            | "NULL"
            | "ON"
            | "OR"
            | "ORDER"
            | "PRIMARY"
            | "REPLACE"
            | "RIGHT"
            | "ROLLBACK"
            | "SELECT"
            | "SET"
            | "TABLE"
            | "THEN"
            | "TRANSACTION"
            | "UNION"
            | "UNIQUE"
            | "UPDATE"
            | "VALUES"
            | "VIEW"
            | "WHEN"
            | "WHERE"
    )
}

#[allow(clippy::too_many_arguments)]
async fn try_execute_dot_command<W, E>(
    trimmed: &str,
    connection: &mut Connection,
    current_db_path: &mut String,
    output_options: &mut OutputOptions,
    out: &mut ShellOutput<W>,
    err: &mut E,
    shell_options: ShellOptions<'_>,
    had_error: &mut bool,
) -> DotCommandResult
where
    W: Write,
    E: Write,
{
    if let Some(arg) = dot_command_arg(trimmed, ".import") {
        let result = match ImportSpec::parse(arg, output_options) {
            Ok(spec) => match std::fs::File::open(&spec.path) {
                Ok(file) => {
                    import_delimited(
                        connection,
                        &spec,
                        io::BufReader::new(file),
                        out,
                        err,
                        shell_options.script_operation(),
                    )
                    .await
                }
                Err(error) => Err(format!("{}: {error}", spec.path)),
            },
            Err(error) => Err(error),
        };
        if let Err(error) = result {
            let _ = writeln!(err, "{error}");
            *had_error = true;
        }
        return DotCommandResult::Continue;
    }

    if let Some(arg) = dot_command_arg(trimmed, ".read") {
        let Some(path) = parse_optional_quoted_arg(arg) else {
            let _ = writeln!(err, "error: .read requires a file path");
            *had_error = true;
            return DotCommandResult::Continue;
        };

        match execute_script_file(
            &path,
            connection,
            current_db_path,
            output_options,
            out,
            err,
            shell_options,
        )
        .await
        {
            Some(outcome) => {
                *had_error |= outcome.had_error;
                if outcome.flow == ShellFlow::Exit {
                    return DotCommandResult::Exit;
                }
            }
            None => {
                *had_error = true;
            }
        }
        return DotCommandResult::Continue;
    }

    if let Some(arg) = dot_command_arg(trimmed, ".open") {
        let Some(path) = parse_optional_quoted_arg(arg) else {
            let _ = writeln!(err, "error: .open requires a database path");
            *had_error = true;
            return DotCommandResult::Continue;
        };

        match open_database(&path, fsqlite::ConnectionEnv::default()).await {
            Ok(new_connection) => {
                if let Err(error) = connection.close_in_place().await {
                    let _ = writeln!(err, "error: closing current database: {error}");
                    *had_error = true;
                    if let Err(cleanup_error) = new_connection.close().await {
                        let _ =
                            writeln!(err, "error: closing replacement database: {cleanup_error}");
                    }
                } else {
                    *connection = new_connection;
                    *current_db_path = path;
                    // The table was in the old connection's TEMP schema.
                    output_options.parameter_table = ParameterTable::Missing;
                }
            }
            Err(error) => {
                let _ = writeln!(err, "error: {error}");
                *had_error = true;
            }
        }
        return DotCommandResult::Continue;
    }

    if let Some(arg) = dot_command_arg(trimmed, ".schema") {
        let filter = parse_optional_quoted_arg(arg);
        if let Err(error) = write_schema(
            connection,
            filter.as_deref(),
            shell_options.colorize_prompts,
            out,
        )
        .await
        {
            let _ = writeln!(err, "error: {error}");
            *had_error = true;
        }
        return DotCommandResult::Continue;
    }

    if let Some(arg) = dot_command_arg(trimmed, ".dump") {
        let filter = parse_optional_quoted_arg(arg);
        if let Err(error) = write_dump(
            connection,
            filter.as_deref(),
            shell_options.colorize_prompts,
            out,
        )
        .await
        {
            let _ = writeln!(err, "error: {error}");
            *had_error = true;
        }
        return DotCommandResult::Continue;
    }

    let catalog_listing = dot_command_arg(trimmed, ".tables")
        .map(|arg| (CatalogListing::Tables, arg))
        .or_else(|| {
            dot_command_arg(trimmed, ".indexes")
                .or_else(|| dot_command_arg(trimmed, ".indices"))
                .map(|arg| (CatalogListing::Indexes, arg))
        });
    if let Some((listing, arg)) = catalog_listing {
        let args = split_dot_command_args(arg);
        // Stock reads only the first argument. `.indexes` alone rejects more,
        // "an historical accident" its source keeps; `.tables` ignores them.
        if listing == CatalogListing::Indexes && args.len() > 1 {
            let _ = writeln!(err, "Usage: .indexes ?LIKE-PATTERN?");
            *had_error = true;
            return DotCommandResult::Continue;
        }
        let pattern = args.first().map(|pattern| String::from_utf8_lossy(pattern));
        if let Err(error) = write_catalog_names(connection, listing, pattern.as_deref(), out).await
        {
            let _ = writeln!(err, "error: {error}");
            *had_error = true;
        }
        return DotCommandResult::Continue;
    }

    if let Some(arg) = dot_command_arg(trimmed, ".mode") {
        let args = split_dot_command_args(arg);
        let Some(name) = args.first() else {
            let _ = writeln!(err, "error: .mode requires one of: {OUTPUT_MODE_NAMES}");
            *had_error = true;
            return DotCommandResult::Continue;
        };
        // Stock takes a mode and, for `insert`, a table name; a third word is
        // rejected before anything changes.
        if let Some(extra) = args.get(2) {
            let _ = writeln!(
                err,
                "extra argument: \"{}\"",
                String::from_utf8_lossy(extra)
            );
            *had_error = true;
            return DotCommandResult::Continue;
        }
        let name = String::from_utf8_lossy(name);
        if !output_options.set_mode(&name, args.get(1).map(Vec::as_slice)) {
            let _ = writeln!(
                err,
                "error: unknown output mode `{name}`; expected one of: {OUTPUT_MODE_NAMES}"
            );
            *had_error = true;
        }
        return DotCommandResult::Continue;
    }

    if let Some(arg) = dot_command_arg(trimmed, ".separator") {
        // Stock `.separator COL ?ROW?`. A wrong argument count prints the
        // usage line, yet stock still applies the first two arguments.
        let args = split_dot_command_args(arg);
        if args.is_empty() || args.len() > 2 {
            let _ = writeln!(err, "Usage: .separator COL ?ROW?");
            *had_error = true;
        }
        if let Some(column_separator) = args.first() {
            output_options.column_separator = shell_string_setting(column_separator);
        }
        if let Some(row_separator) = args.get(1) {
            output_options.row_separator = shell_string_setting(row_separator);
        }
        return DotCommandResult::Continue;
    }

    if let Some(arg) = dot_command_arg(trimmed, ".nullvalue") {
        if let [null_value] = split_dot_command_args(arg).as_slice() {
            output_options.null_value = shell_string_setting(null_value);
        } else {
            let _ = writeln!(err, "Usage: .nullvalue STRING");
            *had_error = true;
        }
        return DotCommandResult::Continue;
    }

    if let Some(arg) = abbreviated_command_arg(trimmed, "timeout", 5) {
        // Stock `.timeout MS` (bd-w4pr1.40): `sqlite3_busy_timeout(db,
        // (int)integerValue(MS))`, 0 when no word follows. 0 or less turns the
        // busy handler off; a word that is not a number counts as 0 and is not
        // reported, and words after the first are ignored.
        let value = split_dot_command_args(arg)
            .first()
            .map_or(0, |word| shell_integer_value(word));
        let millis = c_int(value).max(0);
        if let Err(error) = connection
            .execute(&format!("PRAGMA busy_timeout = {millis}"))
            .await
        {
            let _ = writeln!(err, "error: {error}");
            *had_error = true;
        }
        return DotCommandResult::Continue;
    }

    if let Some(arg) = dot_command_arg(trimmed, ".timer") {
        let Some(value) = parse_optional_quoted_arg(arg) else {
            let _ = writeln!(err, "error: .timer requires `on` or `off`");
            *had_error = true;
            return DotCommandResult::Continue;
        };
        let Some(timer) = parse_on_off(&value) else {
            let _ = writeln!(err, "error: .timer expects `on` or `off`, got `{value}`");
            *had_error = true;
            return DotCommandResult::Continue;
        };
        output_options.timer = timer;
        return DotCommandResult::Continue;
    }

    if let Some(arg) =
        dot_command_arg(trimmed, ".headers").or_else(|| dot_command_arg(trimmed, ".header"))
    {
        let Some(value) = parse_optional_quoted_arg(arg) else {
            let _ = writeln!(err, "error: .header/.headers requires `on` or `off`");
            *had_error = true;
            return DotCommandResult::Continue;
        };
        let Some(headers) = parse_on_off(&value) else {
            let _ = writeln!(
                err,
                "error: .header/.headers expects `on` or `off`, got `{value}`"
            );
            *had_error = true;
            return DotCommandResult::Continue;
        };
        output_options.headers = headers;
        output_options.headers_explicit = true;
        return DotCommandResult::Continue;
    }

    if let Some(arg) = abbreviated_command_arg(trimmed, "parameter", 3) {
        match run_parameter_command(connection, arg, output_options, out).await {
            Ok(()) => {}
            Err(error) => {
                let _ = writeln!(err, "error: {error}");
                *had_error = true;
            }
        }
        return DotCommandResult::Continue;
    }

    // bd-shdot: stock's `.bail`, `.changes` and `.echo` take one boolean
    // (`booleanValue`) and print their usage line for any other count.
    for (name, min_len, usage) in [
        ("bail", 3, "Usage: .bail on|off"),
        ("changes", 3, "Usage: .changes on|off"),
        ("echo", 1, "Usage: .echo on|off"),
    ] {
        if let Some(arg) = abbreviated_command_arg(trimmed, name, min_len) {
            if let [value] = split_dot_command_args(arg).as_slice() {
                let value = shell_boolean_value(value, err);
                match name {
                    "bail" => output_options.bail = value,
                    "changes" => output_options.count_changes = value,
                    _ => output_options.echo = value,
                }
            } else {
                let _ = writeln!(err, "{usage}");
                *had_error = true;
            }
            return DotCommandResult::Continue;
        }
    }

    // Stock `.databases` (any prefix from `.da`), which ignores arguments.
    if abbreviated_command_arg(trimmed, "databases", 2).is_some() {
        if let Err(error) = write_database_list(connection, out).await {
            let _ = writeln!(err, "error: {error}");
            *had_error = true;
        }
        return DotCommandResult::Continue;
    }

    // Stock `.output` (any prefix) and `.once` (from `.on`).
    let output_command = abbreviated_command_arg(trimmed, "output", 1)
        .map(|arg| (false, arg))
        .or_else(|| abbreviated_command_arg(trimmed, "once", 2).map(|arg| (true, arg)));
    if let Some((once, arg)) = output_command {
        if let Err(message) = redirect_output(out, once, &split_dot_command_args(arg)) {
            let _ = writeln!(err, "{message}");
            *had_error = true;
        }
        return DotCommandResult::Continue;
    }

    if let Some(arg) = print_command_arg(trimmed) {
        // Stock `.print STRING...`: the arguments joined by one space, then a
        // newline (bd-5heqk).
        let mut line = Vec::new();
        for (index, word) in split_dot_command_args(arg).iter().enumerate() {
            if index > 0 {
                line.push(b' ');
            }
            line.extend_from_slice(word);
        }
        line.push(b'\n');
        if let Err(error) = out.write_all(&line) {
            let _ = writeln!(err, "error: {error}");
            *had_error = true;
        }
        return DotCommandResult::Continue;
    }

    if trimmed.starts_with('.') {
        let _ = writeln!(err, "error: unknown dot command `{trimmed}`");
        *had_error = true;
        DotCommandResult::Continue
    } else {
        DotCommandResult::NotHandled
    }
}

struct ImportSpec {
    path: String,
    table: String,
    schema: Option<String>,
    skip: usize,
    separator: u8,
    terminator: u8,
    ascii: bool,
    verbose: bool,
}

impl ImportSpec {
    fn parse(arg: &str, options: &OutputOptions) -> Result<Self, String> {
        const USAGE: &str = "Usage: .import [--csv|--ascii] [--skip N] [--schema S] FILE TABLE";
        let mut args = split_dot_command_args(arg)
            .into_iter()
            .map(|word| String::from_utf8(word).map_err(|_| USAGE.to_owned()))
            .collect::<Result<Vec<_>, _>>()?
            .into_iter();
        let mut names = Vec::new();
        let mut skip = 0;
        let mut schema = None;
        let mut verbose = false;
        let mut format = None;
        while let Some(word) = args.next() {
            if word.contains('\0') {
                return Err(USAGE.to_owned());
            }
            match word.as_str() {
                "--skip" => skip = args.next().ok_or(USAGE)?.parse().map_err(|_| USAGE)?,
                "--schema" => schema = Some(args.next().ok_or(USAGE)?),
                "--csv" => format = Some((b',', b'\n', false)),
                "--ascii" => format = Some((0x1f, 0x1e, true)),
                "-v" | "--verbose" => verbose = true,
                _ if word.starts_with('-') => return Err(USAGE.to_owned()),
                _ => names.push(word),
            }
        }
        let [path, table]: [String; 2] = names.try_into().map_err(|_| USAGE)?;
        if schema.as_deref().is_some_and(|name| name.contains('\0')) {
            return Err(USAGE.to_owned());
        }
        let (separator, terminator, ascii) = match format {
            Some(format) => format,
            None => {
                let [separator] = options.column_separator.as_slice() else {
                    return Err(
                        "Error: multi-character column separators not allowed for import"
                            .to_owned(),
                    );
                };
                let terminator = match options.row_separator.as_slice() {
                    b"\r\n" => b'\n',
                    [single] => *single,
                    _ => {
                        return Err(
                            "Error: multi-character row separators not allowed for import"
                                .to_owned(),
                        );
                    }
                };
                (*separator, terminator, false)
            }
        };
        Ok(Self {
            path,
            table,
            schema,
            skip,
            separator,
            terminator,
            ascii,
            verbose,
        })
    }

    fn target(&self) -> String {
        let table = quote_identifier(&self.table);
        if let Some(schema) = &self.schema {
            format!("{}.{table}", quote_identifier(schema))
        } else {
            table
        }
    }
}

#[derive(Debug)]
struct ImportRecord {
    fields: Vec<Vec<u8>>,
    /// EOF immediately after a separator differs from an explicit "".
    trailing_separator_at_eof: bool,
}

/// Consume one logical record. A doubled quote and a CRLF can each span
/// buffers. Inside a quoted field even CRLF is part of the value. Count
/// physical lines so a diagnostic following such a record names its start.
struct ImportReader<'a, R: BufRead> {
    input: std::iter::Peekable<io::Bytes<R>>,
    spec: &'a ImportSpec,
    line: usize,
}

impl<R: BufRead> ImportReader<'_, R> {
    fn record(&mut self, err: &mut impl Write) -> io::Result<Option<ImportRecord>> {
        let mut fields = Vec::new();
        let mut field = Vec::new();
        let mut quoted = false;
        let mut quote_line = 0;
        let mut length = 0;
        let mut preamble = 0;
        let spec = self.spec;
        let path = &spec.path;
        loop {
            let Some(byte) = self.input.next().transpose()? else {
                if quoted {
                    writeln!(err, "{path}:{quote_line}: unterminated \"-quoted field")?;
                }
                if length == preamble {
                    return Ok(None);
                }
                let trailing_separator_at_eof =
                    !fields.is_empty() && field.is_empty() && quote_line == 0;
                fields.push(field);
                return Ok(Some(ImportRecord {
                    fields,
                    trailing_separator_at_eof,
                }));
            };
            length += 1;
            if length > fsqlite_types::limits::MAX_LENGTH {
                return Err(io::Error::new(
                    ErrorKind::InvalidData,
                    "import record exceeds SQL limits",
                ));
            }
            if byte == spec.terminator {
                self.line += 1;
            }
            if quoted {
                if byte == b'"' {
                    // Count both bytes of a doubled quote or quote-CR pair,
                    // even when the second came from a new input buffer.
                    if matches!(self.input.peek(), Some(Ok(b'"' | b'\r')))
                        && length == fsqlite_types::limits::MAX_LENGTH
                    {
                        return Err(io::Error::new(
                            ErrorKind::InvalidData,
                            "import record exceeds SQL limits",
                        ));
                    }
                    match self.input.peek() {
                        Some(Ok(b'"')) => {
                            self.input.next();
                            length += 1;
                        }
                        Some(Ok(b'\r')) if spec.terminator != b'\r' && spec.separator != b'\r' => {
                            self.input.next();
                            length += 1;
                            // CR before the row separator closes this field.
                            // A bare CR after a quote is data, including at EOF.
                            if matches!(self.input.peek(), Some(Ok(b)) if *b == spec.terminator) {
                                quoted = false;
                            } else {
                                field.extend_from_slice(b"\"\r");
                            }
                            continue;
                        }
                        None => {
                            quoted = false;
                            continue;
                        }
                        Some(Ok(b)) if *b == spec.separator || *b == spec.terminator => {
                            quoted = false;
                            continue;
                        }
                        _ => writeln!(err, "{path}:{}: unescaped \" character", self.line)?,
                    }
                }
                field.push(byte);
            } else if byte == spec.separator || byte == spec.terminator {
                if !spec.ascii
                    && byte == spec.terminator
                    && quote_line == 0
                    && field.last() == Some(&b'\r')
                {
                    field.pop();
                }
                fields.push(std::mem::take(&mut field));
                quote_line = 0;
                if byte == spec.terminator {
                    return Ok(Some(ImportRecord {
                        fields,
                        trailing_separator_at_eof: false,
                    }));
                }
                // A separator starts another field, even at end of file.
                if fields.len() >= usize::from(fsqlite_types::limits::MAX_COLUMN) {
                    return Err(io::Error::new(
                        ErrorKind::InvalidData,
                        "too many import columns",
                    ));
                }
            } else if !spec.ascii && byte == b'"' && field.is_empty() {
                quoted = true;
                quote_line = self.line;
            } else {
                field.push(byte);
                if !spec.ascii && self.line == 1 && length == 3 && field == b"\xef\xbb\xbf" {
                    field.clear();
                    preamble = length;
                }
            }
        }
    }
}

fn import_header(path: &str, fields: &[Vec<u8>], err: &mut impl Write) -> io::Result<Vec<String>> {
    let mut counts = std::collections::HashMap::new();
    let mut names = Vec::with_capacity(fields.len());
    for field in fields {
        let name =
            std::str::from_utf8(field).map_err(|e| io::Error::new(ErrorKind::InvalidData, e))?;
        if name.contains('\0') {
            return Err(io::Error::new(ErrorKind::InvalidData, "NUL in column name"));
        }
        let name = if name.is_empty() { "?" } else { name };
        *counts.entry(name.to_ascii_lowercase()).or_insert(0usize) += 1;
        names.push(name.to_owned());
    }
    // Rename *all* occurrences, using the same leading zeros for every
    // suffix. Only names that stay unchanged can collide with a suffix.
    let repeated: Vec<_> = names
        .iter()
        .enumerate()
        .filter_map(|(index, name)| (counts[&name.to_ascii_lowercase()] > 1).then_some(index))
        .collect();
    if !repeated.is_empty() {
        let mut zeros = String::new();
        while repeated.iter().any(|&i| {
            let key = format!("{}_{zeros}{}", names[i].to_ascii_lowercase(), i + 1);
            counts.get(&key) == Some(&1)
        }) {
            zeros.push('0');
        }
        let mut changes = Vec::new();
        for i in repeated {
            let name = &mut names[i];
            let original = quote_identifier(name);
            let _ = write!(name, "_{zeros}{}", i + 1);
            changes.push(format!("{original} to {}", quote_identifier(name)));
        }
        writeln!(
            err,
            "Columns renamed during .import {path} due to duplicates:\n{}",
            changes.join(",\n")
        )?;
    }
    Ok(names)
}

async fn import_records(
    conn: &Connection,
    spec: &ImportSpec,
    input: impl BufRead,
    out: &mut impl Write,
    err: &mut impl Write,
    operation: Option<&Cx>,
) -> Result<(), String> {
    let mut reader = ImportReader {
        input: io::Read::bytes(input).peekable(),
        spec,
        line: 1,
    };
    let path = &spec.path;
    let target = spec.target();
    let schema = spec.schema.as_deref().map_or_else(String::new, |schema| {
        format!("{}.", quote_identifier(schema))
    });
    // table_info, unlike table_xinfo, excludes generated and hidden columns.
    let sql = format!(
        "PRAGMA {schema}table_info({})",
        quote_identifier(&spec.table)
    );
    let info = conn.query(&sql).await.map_err(|e| e.to_string())?;
    for _ in 0..spec.skip {
        if operation.and_then(Cx::cancel_reason) == Some(CancelReason::UserInterrupt) {
            return Err(format!("{path}: interrupted"));
        }
        if reader
            .record(err)
            .map_err(|e| format!("{path}: {e}"))?
            .is_none()
        {
            break;
        }
    }
    let columns = if info.is_empty() {
        let header = reader
            .record(err)
            .map_err(|e| format!("{path}: {e}"))?
            .ok_or_else(|| format!("{path}: empty file"))?;
        let names = import_header(path, &header.fields, err).map_err(|e| format!("{path}: {e}"))?;
        let main = if spec.schema.is_none() {
            "\"main\"."
        } else {
            ""
        };
        let mut ddl = format!("CREATE TABLE {main}{target}(\n");
        for (index, name) in names.iter().enumerate() {
            if index > 0 {
                ddl.push_str(if index % 4 == 0 { ",\n " } else { ", " });
            }
            let _ = write!(ddl, "{} TEXT", quote_identifier(name));
        }
        ddl.push(')');
        if spec.verbose {
            writeln!(out, "{ddl}").map_err(|e| e.to_string())?;
        }
        conn.execute(&ddl).await.map_err(|e| e.to_string())?;
        names.len()
    } else {
        info.len()
    };
    let sql = format!(
        "INSERT INTO {target} VALUES({})",
        vec!["?"; columns].join(",")
    );
    let insert = conn.prepare(&sql).await.map_err(|e| e.to_string())?;
    let mut added = 0usize;
    let mut errors = 0usize;
    loop {
        let line = reader.line;
        if operation.and_then(Cx::cancel_reason) == Some(CancelReason::UserInterrupt) {
            return Err(format!("{path}:{line}: interrupted"));
        }
        let Some(ImportRecord {
            mut fields,
            trailing_separator_at_eof,
        }) = reader
            .record(err)
            .map_err(|e| format!("{path}:{line}: {e}"))?
        else {
            break;
        };
        if fields.len() != columns {
            let reason = if fields.len() < columns {
                "filling the rest with NULL"
            } else {
                "extras ignored"
            };
            writeln!(
                err,
                "{path}:{line}: expected {columns} columns but found {} - {reason}",
                fields.len()
            )
            .map_err(|e| e.to_string())?;
        }
        // The shell counts this field in diagnostics but binds NULL unless
        // the CSV separator introduced exactly the last expected column.
        if trailing_separator_at_eof && (spec.ascii || fields.len() < columns) {
            fields.pop();
        }
        let mut values: Vec<_> = fields
            .iter()
            .take(columns)
            .map(|field| {
                // Stock binds imported fields as NUL-terminated text, including
                // an explicitly empty field. Only *missing* fields become NULL.
                let bytes = field.split(|&b| b == 0).next().unwrap_or_default();
                SqliteValue::Text(fsqlite_types::value::SmallText::from_bytes(bytes))
            })
            .collect();
        values.resize(columns, SqliteValue::Null);
        match insert.execute_with_params(&values).await {
            // Like sqlite3 -v, count statements that finished successfully,
            // including rows deliberately skipped by ON CONFLICT IGNORE.
            Ok(_) => added += 1,
            Err(error) => {
                let message = format!("{path}:{line}: INSERT failed: {error}");
                if error.error_code() != fsqlite_error::ErrorCode::Constraint
                    || !conn.in_transaction()
                {
                    return Err(message);
                }
                writeln!(err, "{message}").map_err(|e| e.to_string())?;
                errors += 1;
            }
        }
    }
    if spec.verbose {
        let separator = if info.is_empty() { "\n" } else { "" };
        writeln!(
            out,
            "{separator}Added {added} rows with {errors} errors using {} lines of input",
            reader.line - 1
        )
        .map_err(|e| e.to_string())?;
    }
    Ok(())
}

/// One savepoint owns the schema and rows of this import. A late read or
/// database failure must not commit a partial file or end an outer BEGIN.
async fn import_delimited(
    conn: &Connection,
    spec: &ImportSpec,
    input: impl BufRead,
    out: &mut impl Write,
    err: &mut impl Write,
    operation: Option<&Cx>,
) -> Result<(), String> {
    const RELEASE: &str = "RELEASE fsqlite_shell_import";
    conn.execute("SAVEPOINT fsqlite_shell_import")
        .await
        .map_err(|e| e.to_string())?;
    // Keep rollback and release outside the cancelled operation. Otherwise
    // Ctrl-C can prevent the cleanup of the very savepoint it interrupted.
    let result = {
        let _binding = operation.map(|cx| conn.bind_operation_cx(cx));
        import_records(conn, spec, input, out, err, operation).await
    };
    let failure = match result {
        _ if operation.and_then(Cx::cancel_reason) == Some(CancelReason::UserInterrupt) => {
            format!("{}: interrupted", spec.path)
        }
        Ok(()) => match conn.execute(RELEASE).await {
            Ok(_) => return Ok(()),
            Err(error) => error.to_string(),
        },
        Err(message) => message,
    };
    if conn.in_transaction() {
        conn.execute("ROLLBACK TO fsqlite_shell_import")
            .await
            .map_err(|e| format!("{failure} (import rollback failed: {e})"))?;
        conn.execute(RELEASE)
            .await
            .map_err(|e| format!("{failure} (import savepoint release failed: {e})"))?;
    }
    Err(failure)
}

fn dot_command_arg<'a>(trimmed: &'a str, command: &str) -> Option<&'a str> {
    let rest = trimmed.strip_prefix(command)?;
    if let Some(first_char) = rest.chars().next()
        && !first_char.is_whitespace()
    {
        return None;
    }
    Some(rest.trim())
}

/// The argument text of a `.print` line. Like the stock shell, any prefix of
/// `print` at least three letters long names the command.
fn print_command_arg(trimmed: &str) -> Option<&str> {
    abbreviated_command_arg(trimmed, "print", 3)
}

/// The argument text of a dot command that, as in the stock shell, any prefix
/// of `command` at least `min_len` letters long names (`.pri` for `.print`,
/// `.timeo` for `.timeout`).
fn abbreviated_command_arg<'a>(trimmed: &'a str, command: &str, min_len: usize) -> Option<&'a str> {
    let rest = trimmed.strip_prefix('.')?;
    let name_len = rest
        .bytes()
        .position(is_dot_command_space)
        .unwrap_or(rest.len());
    let name = &rest[..name_len];
    if name.len() >= min_len && command.starts_with(name) {
        Some(&rest[name_len..])
    } else {
        None
    }
}

/// What the stock shell prints for a `.parameter` line it cannot use.
const PARAMETER_USAGE: &str = "\
.parameter CMD ...       Manage SQL parameter bindings
   clear                   Erase all bindings
   init                    Initialize the TEMP table that holds bindings
   list                    List the current parameter bindings
   set PARAMETER VALUE     Given SQL parameter PARAMETER a value of VALUE
                           PARAMETER should start with one of: $ : @ ?
   unset PARAMETER         Remove PARAMETER from the binding table
";

/// `.parameter init|list|set KEY VALUE|unset KEY|clear` (shell.c,
/// `parameter`): the values live in `temp.sqlite_parameters`, where SQL can
/// read and change them too.
async fn run_parameter_command(
    connection: &Connection,
    arg: &str,
    output_options: &mut OutputOptions,
    out: &mut impl Write,
) -> Result<(), FrankenError> {
    let words = split_dot_command_args(arg);
    let words: Vec<Cow<'_, str>> = words
        .iter()
        .map(|word| String::from_utf8_lossy(word))
        .collect();
    let words: Vec<&str> = words.iter().map(AsRef::as_ref).collect();
    match words.as_slice() {
        ["init"] => create_parameter_table(connection, output_options).await?,
        ["set", key, value] => {
            create_parameter_table(connection, output_options).await?;
            set_parameter(connection, key, value).await?;
        }
        // Without the table nothing is set. A ROLLBACK may have undone it, so
        // like stock this does not report a statement that fails.
        ["unset", key] if output_options.parameter_table == ParameterTable::Made => {
            let _ = connection
                .execute_with_params(
                    "DELETE FROM temp.sqlite_parameters WHERE key=?1",
                    &[SqliteValue::Text((*key).into())],
                )
                .await;
        }
        ["clear"] => {
            connection
                .execute("DROP TABLE IF EXISTS temp.sqlite_parameters")
                .await?;
            output_options.parameter_table = ParameterTable::Missing;
        }
        ["list"] if output_options.parameter_table == ParameterTable::Made => {
            let rows = connection
                .query("SELECT key, quote(value) FROM temp.sqlite_parameters ORDER BY key")
                .await
                .unwrap_or_default();
            let lines: Vec<(Cow<'_, str>, Cow<'_, str>)> = rows
                .iter()
                .filter_map(|row| match row.values() {
                    [key, value] => Some((display_value_text(key), display_value_text(value))),
                    _ => None,
                })
                .collect();
            let width = lines
                .iter()
                .map(|(key, _)| key.chars().count())
                .max()
                .unwrap_or_default()
                .min(40);
            for (key, value) in &lines {
                writeln!(out, "{key:<width$} {value}")?;
            }
        }
        ["list"] | ["unset", _] => {}
        _ => out.write_all(PARAMETER_USAGE.as_bytes())?,
    }
    Ok(())
}

fn display_value_text(value: &SqliteValue) -> Cow<'_, str> {
    match render_display_value(value) {
        Cow::Borrowed(bytes) => String::from_utf8_lossy(bytes),
        Cow::Owned(bytes) => Cow::Owned(String::from_utf8_lossy(&bytes).into_owned()),
    }
}

/// Make `temp.sqlite_parameters` unless it exists. The name is reserved, so
/// schema writes are allowed for this one statement.
async fn create_parameter_table(
    connection: &Connection,
    output_options: &mut OutputOptions,
) -> Result<(), FrankenError> {
    let rows = connection.query("PRAGMA writable_schema").await?;
    let writable = rows
        .first()
        .is_some_and(|row| row.values().first() == Some(&SqliteValue::Integer(1)));
    if !writable {
        connection.execute("PRAGMA writable_schema=ON").await?;
    }
    let created = connection
        .execute(
            "CREATE TABLE IF NOT EXISTS temp.sqlite_parameters(\n  key TEXT PRIMARY KEY,\n  value\n) \
             WITHOUT ROWID",
        )
        .await;
    if !writable {
        connection.execute("PRAGMA writable_schema=OFF").await?;
    }
    created?;
    output_options.parameter_table = ParameterTable::Made;
    Ok(())
}

/// Store `value`, taken as an SQL expression, or as text where it is not one:
/// `5+6` stores 11, `it's` stores itself.
async fn set_parameter(
    connection: &Connection,
    key: &str,
    value: &str,
) -> Result<(), FrankenError> {
    let sql = format!(
        "REPLACE INTO temp.sqlite_parameters(key,value)VALUES('{}',{value});",
        key.replace('\'', "''")
    );
    // Like stock, only the first statement of the text counts.
    if let Ok(Some((_, end))) = Parser::from_sql(&sql).parse_next_statement_with_tail()
        && connection.prepare(&sql[..end]).await.is_ok()
    {
        let parameters = parameter_values(connection, &sql[..end]).await;
        connection
            .execute_with_params(&sql[..end], &parameters)
            .await?;
    } else {
        connection
            .execute_with_params(
                "REPLACE INTO temp.sqlite_parameters(key,value)VALUES(?1,?2)",
                &[
                    SqliteValue::Text(key.into()),
                    SqliteValue::Text(value.into()),
                ],
            )
            .await?;
    }
    Ok(())
}

/// The values of `sql`'s parameters, in order: what `temp.sqlite_parameters`
/// holds under the parameter's name, or under `?N` for one without a name, and
/// NULL where it holds nothing (shell.c, `bind_prepared_stmt`).
async fn parameter_values(connection: &Connection, sql: &str) -> Vec<SqliteValue> {
    const MAX_VARIABLE_NUMBER: usize = 32_766;
    let slots = bind_parameter_slots(sql);
    // The engine reports a number out of range.
    if slots.count == 0 || slots.count > MAX_VARIABLE_NUMBER {
        return Vec::new();
    }
    let mut values = vec![SqliteValue::Null; slots.count];
    // A ROLLBACK may have undone the table: then nothing is set.
    let Ok(rows) = connection
        .query("SELECT key, value FROM temp.sqlite_parameters")
        .await
    else {
        return values;
    };
    let mut names: Vec<Option<&str>> = vec![None; slots.count];
    for (number, name) in &slots.names {
        // The engine refuses `?0`.
        if let Some(slot) = number.checked_sub(1).and_then(|index| names.get_mut(index)) {
            slot.get_or_insert(name.as_str());
        }
    }
    let stored: HashMap<&str, &SqliteValue> = rows
        .iter()
        .filter_map(|row| match row.values() {
            [SqliteValue::Text(key), value] => Some((key.as_str(), value)),
            _ => None,
        })
        .collect();
    for (index, (name, value)) in names.iter().zip(&mut values).enumerate() {
        let found = name.map_or_else(
            || stored.get(format!("?{}", index + 1).as_str()),
            |name| stored.get(name),
        );
        if let Some(found) = found {
            *value = (*found).clone();
        }
    }
    values
}

/// The stock shell's `booleanValue`: a word of digits, or of `0x` and hex
/// digits, is true when the low 32 bits of its value are not all zero; `on`
/// and `yes` are true and `off` and `no` false, in any case. Any other word is
/// reported and taken as false, and the command does not fail.
fn shell_boolean_value<E: Write>(word: &[u8], err: &mut E) -> bool {
    let digits = match word.strip_prefix(b"0x") {
        Some(hex) => {
            2 + hex
                .iter()
                .take_while(|byte| byte.is_ascii_hexdigit())
                .count()
        }
        None => word.iter().take_while(|byte| byte.is_ascii_digit()).count(),
    };
    if digits > 0 && digits == word.len() {
        return (shell_integer_value(word) & 0xffff_ffff) != 0;
    }
    if word.eq_ignore_ascii_case(b"on") || word.eq_ignore_ascii_case(b"yes") {
        return true;
    }
    if !(word.eq_ignore_ascii_case(b"off") || word.eq_ignore_ascii_case(b"no")) {
        let _ = writeln!(
            err,
            "ERROR: Not a boolean value: \"{}\". Assuming \"no\".",
            String::from_utf8_lossy(word)
        );
    }
    false
}

/// Stock `.databases`: `NAME: FILE r/w` for each database `PRAGMA
/// database_list` names, `""` for one with no file. Stock also says `r/o` for
/// a read-only database and adds ` read-txn` or ` write-txn` to one a
/// transaction has read or written; the engine reports neither, so this shell
/// always says `r/w` and adds nothing.
async fn write_database_list<W: Write>(connection: &Connection, out: &mut W) -> Result<(), String> {
    let rows = connection
        .query("PRAGMA database_list")
        .await
        .map_err(|error| error.to_string())?;
    for row in &rows {
        let (Some(name), Some(file)) = (
            row.get(1).and_then(SqliteValue::as_text),
            row.get(2).and_then(SqliteValue::as_text),
        ) else {
            continue;
        };
        let file = if file.is_empty() { "\"\"" } else { file };
        writeln!(out, "{name}: {file} r/w").map_err(|error| error.to_string())?;
    }
    Ok(())
}

/// Stock `.output ?FILE?` and `.once ?FILE?` (`dotCmdOutput`): send what the
/// shell prints to FILE (created or emptied), `off` (nowhere), `stdout` or
/// `stderr`: from now on for `.output`, for the next SQL batch or dot command
/// only for `.once`. No FILE means standard output; `--bom` writes a UTF-8
/// byte-order mark first. An argument error changes nothing. Stock's pipe
/// (`|COMMAND`), its editor and spreadsheet forms (`-e`, `-x`, `-w`,
/// `--plain`), `--keep`, `--show`, `--error-prefix` and `memory` are refused.
fn redirect_output<W: Write>(
    out: &mut ShellOutput<W>,
    once: bool,
    args: &[Vec<u8>],
) -> Result<(), String> {
    let command = if once { ".once" } else { ".output" };
    let mut bom = false;
    let mut target: Option<&[u8]> = None;
    for arg in args {
        let shown = String::from_utf8_lossy(arg);
        if let Some(option) = arg.strip_prefix(b"-") {
            let option = option.strip_prefix(b"-").unwrap_or(option);
            if option == b"bom" {
                bom = true;
                continue;
            }
            return Err(
                if matches!(
                    option,
                    b"e" | b"x" | b"w" | b"plain" | b"keep" | b"show" | b"error-prefix"
                ) {
                    format!("error: {command} {shown} is not supported by this shell")
                } else {
                    format!("error: {command}: unknown option {shown}")
                },
            );
        }
        if target.is_some() {
            return Err(format!("error: {command}: surplus argument \"{shown}\""));
        }
        if arg.first() == Some(&b'|') || arg.as_slice() == b"memory" {
            return Err(format!(
                "error: {command} {shown} is not supported by this shell"
            ));
        }
        target = Some(arg);
    }
    out.pop_output = if once { 2 } else { 0 };
    out.reset().map_err(|error| format!("error: {error}"))?;
    out.redirect = match target.unwrap_or(b"stdout") {
        b"stdout" => None,
        b"stderr" => Some(OutputRedirect::Stderr(io::stderr())),
        b"off" => Some(OutputRedirect::Discard),
        path => {
            let path = String::from_utf8_lossy(path);
            match std::fs::File::create(path.as_ref()) {
                Ok(file) => Some(OutputRedirect::File(io::BufWriter::new(file))),
                Err(_) => {
                    return Err(format!(
                        "Error: cannot open \"{path}\"\nError: cannot write to \"{path}\""
                    ));
                }
            }
        }
    };
    if bom {
        out.write_all(b"\xef\xbb\xbf")
            .map_err(|error| format!("error: {error}"))?;
    }
    Ok(())
}

/// The stock shell's `integerValue` (shell.c), which reads the number of
/// `.timeout`: an optional sign, then decimal digits, or `0x` and hex digits,
/// then one of the suffixes KiB, MiB, GiB, KB, MB, GB, K, M or G in any case
/// if it is all that is left of the word. Anything else after the digits is
/// ignored. A number out of range gives `i64::MAX`, or `i64::MIN` when it is
/// negative; a positive hex number past `i64::MAX` wraps, as its C cast does.
fn shell_integer_value(word: &[u8]) -> i64 {
    const SUFFIXES: [(&[u8], u64); 9] = [
        (b"KiB", 1 << 10),
        (b"MiB", 1 << 20),
        (b"GiB", 1 << 30),
        (b"KB", 1_000),
        (b"MB", 1_000_000),
        (b"GB", 1_000_000_000),
        (b"K", 1_000),
        (b"M", 1_000_000),
        (b"G", 1_000_000_000),
    ];
    const LARGEST: u64 = u64::MAX >> 1;
    let (negative, mut rest) = match word {
        [b'-', rest @ ..] => (true, rest),
        [b'+', rest @ ..] => (false, rest),
        _ => (false, word),
    };
    let overflow = if negative { i64::MIN } else { i64::MAX };
    let mut value = 0_u64;
    if let Some(hex) = rest.strip_prefix(b"0x") {
        rest = hex;
        while let Some((&byte, tail)) = rest.split_first() {
            let Some(digit) = char::from(byte).to_digit(16) else {
                break;
            };
            if value > 0x0fff_ffff_ffff_ffff {
                return overflow;
            }
            value = (value << 4) + u64::from(digit);
            rest = tail;
        }
    } else {
        while let [digit @ b'0'..=b'9', tail @ ..] = rest {
            if value > LARGEST / 10 || (value == LARGEST / 10 && *digit >= b'8') {
                return overflow;
            }
            value = value * 10 + u64::from(digit - b'0');
            rest = tail;
        }
    }
    if let Some((_, multiplier)) = SUFFIXES
        .iter()
        .find(|(suffix, _)| suffix.eq_ignore_ascii_case(rest))
    {
        if LARGEST / multiplier < value {
            return overflow;
        }
        value *= multiplier;
    }
    if negative {
        if value > LARGEST {
            return overflow;
        }
        -value.cast_signed()
    } else {
        value.cast_signed()
    }
}

/// C's `(int)` conversion of a 64-bit integer: its low 32 bits.
const fn c_int(value: i64) -> i32 {
    let bytes = value.to_le_bytes();
    i32::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3]])
}

/// The stock shell's `isspace` separators between dot-command arguments.
const fn is_dot_command_space(byte: u8) -> bool {
    matches!(byte, b' ' | b'\t' | b'\n' | 0x0b | 0x0c | b'\r')
}

/// Split dot-command arguments the way the stock shell does: whitespace
/// separates words, `'...'` and `"..."` quote them (a closing quote also ends
/// the word, and an unterminated quote runs to the end of the line), and only
/// double-quoted words resolve backslash escapes. The stock shell keeps at
/// most 51 words including the command name, so at most 50 arguments; the
/// rest of the line is ignored.
fn split_dot_command_args(line: &str) -> Vec<Vec<u8>> {
    const MAX_ARGS: usize = 50;
    let bytes = line.as_bytes();
    let mut args = Vec::new();
    let mut at = 0;
    while at < bytes.len() && args.len() < MAX_ARGS {
        while at < bytes.len() && is_dot_command_space(bytes[at]) {
            at += 1;
        }
        if at == bytes.len() {
            break;
        }
        let delimiter = bytes[at];
        if delimiter == b'\'' || delimiter == b'"' {
            at += 1;
            let start = at;
            while at < bytes.len() && bytes[at] != delimiter {
                if bytes[at] == b'\\' && delimiter == b'"' && at + 1 < bytes.len() {
                    at += 1;
                }
                at += 1;
            }
            let word = &bytes[start..at];
            if at < bytes.len() {
                at += 1;
            }
            args.push(if delimiter == b'"' {
                resolve_backslashes(word)
            } else {
                word.to_vec()
            });
        } else {
            let start = at;
            while at < bytes.len() && !is_dot_command_space(bytes[at]) {
                at += 1;
            }
            args.push(bytes[start..at].to_vec());
        }
    }
    args
}

/// The stock shell's `resolve_backslashes`: `\a \b \t \n \v \f \r \" \' \\`,
/// up to three octal digits (truncated to a byte), and any other escaped
/// character stands for itself.
fn resolve_backslashes(word: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(word.len());
    let mut at = 0;
    while at < word.len() {
        let mut byte = word[at];
        if byte == b'\\' && at + 1 < word.len() {
            at += 1;
            byte = match word[at] {
                b'a' => 0x07,
                b'b' => 0x08,
                b't' => b'\t',
                b'n' => b'\n',
                b'v' => 0x0b,
                b'f' => 0x0c,
                b'r' => b'\r',
                digit @ b'0'..=b'7' => {
                    let mut value = digit - b'0';
                    for _ in 0..2 {
                        match word.get(at + 1) {
                            Some(next @ b'0'..=b'7') => {
                                value = value.wrapping_shl(3).wrapping_add(next - b'0');
                                at += 1;
                            }
                            _ => break,
                        }
                    }
                    value
                }
                other => other,
            };
        }
        out.push(byte);
        at += 1;
    }
    out
}

fn parse_optional_quoted_arg(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }

    if trimmed.len() >= 2
        && ((trimmed.starts_with('"') && trimmed.ends_with('"'))
            || (trimmed.starts_with('\'') && trimmed.ends_with('\'')))
    {
        return Some(trimmed[1..trimmed.len() - 1].to_owned());
    }

    Some(trimmed.to_owned())
}

fn parse_on_off(raw: &str) -> Option<bool> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "on" | "true" | "1" | "yes" => Some(true),
        "off" | "false" | "0" | "no" => Some(false),
        _ => None,
    }
}

/// What `.tables` and `.indexes` list.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CatalogListing {
    /// `.tables ?PATTERN?`: tables and views whose name matches.
    Tables,
    /// `.indexes ?PATTERN?` (or `.indices`): indexes on tables whose name
    /// matches.
    Indexes,
}

/// The width `.tables` and `.indexes` fit their name columns into (shell.c:
/// `nPrintCol = 80/(maxlen+2)`).
const CATALOG_LISTING_WIDTH: usize = 80;

/// `.tables` and `.indexes` (shell.c, the `tables` dot command): the matching
/// names in every attached schema, sorted, with names outside `main` prefixed
/// by their schema (`temp.t`). Only the reserved `sqlite_` prefix is hidden, as
/// stock does since 3.52; the 3.46 shell's `LIKE 'sqlite_%'` also hid legal
/// user names such as `sqlite3_notes`.
async fn write_catalog_names<W>(
    connection: &Connection,
    listing: CatalogListing,
    pattern: Option<&str>,
    out: &mut W,
) -> Result<(), String>
where
    W: Write,
{
    let filter = match listing {
        CatalogListing::Tables => {
            " WHERE type IN ('table','view') AND name NOT LIKE 'sqlite__%' ESCAPE '_' \
             AND name LIKE ?1"
        }
        CatalogListing::Indexes => " WHERE type='index' AND tbl_name LIKE ?1",
    };
    let databases = connection
        .query("PRAGMA database_list")
        .await
        .map_err(|error| error.to_string())?;
    let mut sql = String::new();
    for database in databases
        .iter()
        .filter_map(|row| row.get(1))
        .filter_map(SqliteValue::as_text)
    {
        if !sql.is_empty() {
            sql.push_str(" UNION ALL ");
        }
        if database.eq_ignore_ascii_case("main") {
            sql.push_str("SELECT name FROM ");
        } else {
            let _ = write!(
                sql,
                "SELECT '{}'||'.'||name FROM ",
                database.replace('\'', "''")
            );
        }
        let _ = write!(sql, "{}.sqlite_schema{filter}", quote_identifier(database));
    }
    if sql.is_empty() {
        return Ok(());
    }
    sql.push_str(" ORDER BY 1");
    let rows = connection
        .query_with_params(
            &sql,
            &[SqliteValue::from(pattern.unwrap_or("%").to_owned())],
        )
        .await
        .map_err(|error| error.to_string())?;
    let names = rows
        .iter()
        .filter_map(|row| row.get(0))
        .map(render_display_value)
        .collect::<Vec<_>>();
    write_catalog_name_columns(&names, out).map_err(|error| error.to_string())
}

/// Stock's `.tables` layout: column-major, every column as wide as the longest
/// name (in bytes) and two spaces apart, as many columns as fit in
/// [`CATALOG_LISTING_WIDTH`] and at least one.
fn write_catalog_name_columns<W>(names: &[Cow<'_, [u8]>], out: &mut W) -> io::Result<()>
where
    W: Write,
{
    let Some(width) = names.iter().map(|name| name.len()).max() else {
        return Ok(());
    };
    let columns = (CATALOG_LISTING_WIDTH / (width + 2)).max(1);
    let rows = names.len().div_ceil(columns);
    for row in 0..rows {
        for (index, name) in names.iter().enumerate().skip(row).step_by(rows) {
            if index >= rows {
                out.write_all(b"  ")?;
            }
            out.write_all(name)?;
            let padding = width - name.len();
            write!(out, "{:padding$}", "")?;
        }
        out.write_all(b"\n")?;
    }
    Ok(())
}

/// Mirror SQLite 3.46.1 `shell.c`'s rule that rewrites `CREATE TABLE "` into
/// `CREATE TABLE IF NOT EXISTS "` in both `.dump` and `.schema` output.
fn format_shell_create_table_ddl(sql: &str) -> Cow<'_, str> {
    let bytes = sql.as_bytes();
    if bytes.len() > 13 && bytes[..13].eq_ignore_ascii_case(b"CREATE TABLE ") && bytes[13] == b'"' {
        return Cow::Owned(format!("CREATE TABLE IF NOT EXISTS {}", &sql[13..]));
    }
    Cow::Borrowed(sql)
}

/// Insert `<db>.` before the object name in DDL stored inside a non-`main`
/// schema (`temp` or an `ATTACH`ed database), matching SQLite 3.46.1's
/// `.schema` output.
fn qualify_schema_ddl(db: &str, raw_sql: &str) -> String {
    if db.eq_ignore_ascii_case("main") {
        return raw_sql.to_owned();
    }
    let tokens = Lexer::tokenize(raw_sql);
    let mut idx = 0;
    if !matches!(tokens.get(idx).map(|t| &t.kind), Some(TokenKind::KwCreate)) {
        return raw_sql.to_owned();
    }
    idx += 1;
    let mut temp_kw_span: Option<(usize, usize)> = None;
    while let Some(tok) = tokens.get(idx) {
        match tok.kind {
            TokenKind::KwTemp | TokenKind::KwTemporary => {
                temp_kw_span = Some((tok.span.start as usize, tok.span.end as usize));
                idx += 1;
            }
            TokenKind::KwUnique | TokenKind::KwVirtual => {
                idx += 1;
            }
            _ => break,
        }
    }
    if !matches!(
        tokens.get(idx).map(|t| &t.kind),
        Some(TokenKind::KwTable | TokenKind::KwIndex | TokenKind::KwTrigger | TokenKind::KwView)
    ) {
        return raw_sql.to_owned();
    }
    idx += 1;
    if matches!(tokens.get(idx).map(|t| &t.kind), Some(TokenKind::KwIf))
        && matches!(tokens.get(idx + 1).map(|t| &t.kind), Some(TokenKind::KwNot))
        && matches!(
            tokens.get(idx + 2).map(|t| &t.kind),
            Some(TokenKind::KwExists)
        )
    {
        idx += 3;
    }
    let Some(name_tok) = tokens.get(idx) else {
        return raw_sql.to_owned();
    };
    if matches!(tokens.get(idx + 1).map(|t| &t.kind), Some(TokenKind::Dot)) {
        return raw_sql.to_owned();
    }
    let name_start = name_tok.span.start as usize;
    let db_prefix = format!("{}.", quote_shell_identifier_str(db));
    let mut out = String::with_capacity(raw_sql.len() + db_prefix.len());
    if let Some((temp_start, temp_end)) = temp_kw_span
        && db.eq_ignore_ascii_case("temp")
        && temp_end < name_start
    {
        let mut after_temp = temp_end;
        while raw_sql
            .as_bytes()
            .get(after_temp)
            .is_some_and(u8::is_ascii_whitespace)
        {
            after_temp += 1;
        }
        out.push_str(&raw_sql[..temp_start]);
        out.push_str(&raw_sql[after_temp..name_start]);
    } else {
        out.push_str(&raw_sql[..name_start]);
    }
    out.push_str(&db_prefix);
    out.push_str(&raw_sql[name_start..]);
    out
}

fn unquote_shell_arg(arg: &str) -> String {
    let trimmed = arg.trim();
    if trimmed.len() >= 2 && trimmed.starts_with('"') && trimmed.ends_with('"') {
        return trimmed[1..trimmed.len() - 1].replace("\"\"", "\"");
    }
    if trimmed.len() >= 2 && trimmed.starts_with('\'') && trimmed.ends_with('\'') {
        return trimmed[1..trimmed.len() - 1].replace("''", "'");
    }
    trimmed.to_owned()
}

fn parse_schema_filter(filter: &str) -> (Option<String>, String) {
    let bytes = filter.as_bytes();
    let mut quote: Option<u8> = None;
    let mut i = 0;
    while i < bytes.len() {
        let byte = bytes[i];
        if let Some(q) = quote {
            if byte == q {
                if bytes.get(i + 1) == Some(&q) {
                    i += 2;
                    continue;
                }
                quote = None;
            }
        } else if byte == b'"' || byte == b'\'' {
            quote = Some(byte);
        } else if byte == b'.' {
            return (
                Some(unquote_shell_arg(&filter[..i])),
                unquote_shell_arg(&filter[i + 1..]),
            );
        }
        i += 1;
    }
    (None, unquote_shell_arg(filter))
}

fn sqlite_like_match(text: &str, pattern: &str) -> bool {
    let t: Vec<char> = text.chars().map(|c| c.to_ascii_lowercase()).collect();
    let p: Vec<char> = pattern.chars().map(|c| c.to_ascii_lowercase()).collect();
    let mut dp = vec![false; p.len() + 1];
    dp[0] = true;
    for j in 1..=p.len() {
        if p[j - 1] == '%' {
            dp[j] = dp[j - 1];
        }
    }
    for &tc in &t {
        let mut next = vec![false; p.len() + 1];
        for j in 1..=p.len() {
            next[j] = match p[j - 1] {
                '%' => next[j - 1] || dp[j],
                '_' => dp[j - 1],
                pc => dp[j - 1] && tc == pc,
            };
        }
        dp = next;
    }
    dp[p.len()]
}

async fn write_schema<W>(
    connection: &Connection,
    filter: Option<&str>,
    colorize_sql: bool,
    out: &mut W,
) -> Result<(), String>
where
    W: Write,
{
    let parsed_filter = filter.map(parse_schema_filter);
    let databases = connection
        .query("PRAGMA database_list")
        .await
        .map_err(|error| error.to_string())?;
    let db_names: Vec<String> = databases
        .iter()
        .filter_map(|row| row.get(1))
        .filter_map(SqliteValue::as_text)
        .map(str::to_owned)
        .collect();

    for db in db_names {
        if let Some((Some(db_pat), _)) = parsed_filter.as_ref()
            && !sqlite_like_match(&db, db_pat)
        {
            continue;
        }
        let quoted_db = quote_identifier(&db);
        let rows = if let Some((_, obj_pat)) = parsed_filter.as_ref() {
            let query = format!(
                "SELECT type, name, sql \
                 FROM {quoted_db}.sqlite_schema \
                 WHERE sql IS NOT NULL \
                   AND type IN ('table', 'index', 'trigger', 'view') \
                   AND lower(name) NOT GLOB 'sqlite_*' \
                   AND (name LIKE ?1 OR tbl_name LIKE ?1)"
            );
            connection
                .query_with_params(&query, &[SqliteValue::from(obj_pat.clone())])
                .await
        } else {
            let query = format!(
                "SELECT type, name, sql \
                 FROM {quoted_db}.sqlite_schema \
                 WHERE sql IS NOT NULL \
                   AND type IN ('table', 'index', 'trigger', 'view') \
                   AND lower(name) NOT GLOB 'sqlite_*'"
            );
            connection.query(&query).await
        }
        .map_err(|error| error.to_string())?;

        for row in rows {
            let (
                Some(SqliteValue::Text(obj_type)),
                Some(SqliteValue::Text(obj_name)),
                Some(SqliteValue::Text(raw_sql)),
            ) = (row.get(0), row.get(1), row.get(2))
            else {
                continue;
            };
            let qualified = qualify_schema_ddl(&db, raw_sql);
            let ddl = if obj_type.eq_ignore_ascii_case("table") {
                format_shell_create_table_ddl(&qualified)
            } else {
                Cow::Borrowed(qualified.as_str())
            };
            if obj_type.eq_ignore_ascii_case("view") {
                let pragma_sql = format!(
                    "PRAGMA {quoted_db}.table_info({})",
                    quote_identifier(obj_name)
                );
                let view_cols: Vec<String> = connection
                    .query(&pragma_sql)
                    .await
                    .ok()
                    .map(|info_rows| {
                        info_rows
                            .iter()
                            .filter_map(|info_row| info_row.get(1))
                            .filter_map(SqliteValue::as_text)
                            .map(quote_shell_identifier_str)
                            .collect()
                    })
                    .unwrap_or_default();
                if !view_cols.is_empty() {
                    let display_view = if db.eq_ignore_ascii_case("main") {
                        quote_shell_identifier_str(obj_name)
                    } else {
                        format!(
                            "{}.{}",
                            quote_shell_identifier_str(&db),
                            quote_shell_identifier_str(obj_name)
                        )
                    };
                    let body = ddl.trim().trim_end_matches(';').trim_end();
                    let statement =
                        format!("{body}\n/* {display_view}({}) */;", view_cols.join(","));
                    write_sql_statement(out, &statement, colorize_sql)
                        .map_err(|error| error.to_string())?;
                    continue;
                }
            }
            write_sql_statement(out, &ddl, colorize_sql).map_err(|error| error.to_string())?;
        }
    }

    Ok(())
}

async fn write_dump<W>(
    connection: &Connection,
    filter: Option<&str>,
    colorize_sql: bool,
    out: &mut W,
) -> Result<(), String>
where
    W: Write,
{
    // Pin catalog, rows, sequence counters and schema objects to one snapshot.
    // If the shell is already in a transaction, its uncommitted view is the
    // one to dump and the caller retains ownership of it.
    let snapshot = match fsqlite::compat::Transaction::begin_deferred(connection).await {
        Ok(transaction) => Some(transaction),
        Err(FrankenError::NestedTransaction) => None,
        Err(error) => return Err(error.to_string()),
    };
    let contents = write_dump_contents(connection, filter, colorize_sql, out).await;
    let release = if let Some(mut snapshot) = snapshot {
        snapshot.rollback().await.map_err(|error| error.to_string())
    } else {
        Ok(())
    };
    let has_virtual_tables = contents?;
    release?;
    write_sql_statement(out, "COMMIT;", colorize_sql).map_err(|error| error.to_string())?;
    // The committed catalog can now bind the virtual modules to their
    // restored storage, including on an already-open in-memory connection.
    if has_virtual_tables {
        write_sql_statement(out, "PRAGMA writable_schema=RESET;", colorize_sql)
            .map_err(|error| error.to_string())?;
    }
    Ok(())
}

struct DumpTable<'a> {
    name: &'a str,
    ddl: &'a str,
    virtual_table: bool,
}

fn dump_tables(catalog: &[Row]) -> Vec<DumpTable<'_>> {
    use std::collections::HashSet;

    let catalog_ddl = catalog
        .iter()
        .filter_map(|row| match row.values() {
            [SqliteValue::Text(name), SqliteValue::Text(ddl), ..] => {
                Some((name.to_ascii_lowercase(), ddl.to_string()))
            }
            _ => None,
        })
        .collect::<HashMap<_, _>>();
    let mut shadows = HashSet::new();
    for row in catalog {
        let [
            SqliteValue::Text(name),
            SqliteValue::Text(ddl),
            SqliteValue::Integer(0),
            SqliteValue::Integer(1),
        ] = row.values()
        else {
            continue;
        };
        for shadow in
            fsqlite_core::connection::catalog_virtual_table_shadow_names(name, ddl, &catalog_ddl)
        {
            shadows.insert(shadow.to_ascii_lowercase());
        }
    }

    catalog
        .iter()
        .filter_map(|row| {
            let [
                SqliteValue::Text(name),
                SqliteValue::Text(ddl),
                SqliteValue::Integer(rootpage),
                SqliteValue::Integer(selected),
            ] = row.values()
            else {
                return None;
            };
            (*selected != 0 || shadows.contains(&name.to_ascii_lowercase())).then_some(DumpTable {
                name,
                ddl,
                virtual_table: *rootpage == 0,
            })
        })
        .collect()
}

async fn write_dump_contents<W: Write>(
    connection: &Connection,
    filter: Option<&str>,
    colorize_sql: bool,
    out: &mut W,
) -> Result<bool, String> {
    let table_sql = "\
        SELECT name, sql, rootpage, (?1 IS NULL OR name LIKE ?1) \
        FROM main.sqlite_schema \
        WHERE type = 'table' \
          AND sql IS NOT NULL \
          AND lower(name) NOT GLOB 'sqlite_*'";
    let object_sql = "\
        SELECT sql \
        FROM main.sqlite_schema \
        WHERE sql IS NOT NULL \
          AND type IN ('index', 'trigger', 'view') \
          AND lower(name) NOT GLOB 'sqlite_*'";
    let filtered_object_sql = "\
        SELECT sql \
        FROM main.sqlite_schema \
        WHERE sql IS NOT NULL \
          AND type IN ('index', 'trigger', 'view') \
          AND lower(name) NOT GLOB 'sqlite_*' \
          AND (name LIKE ?1 OR tbl_name LIKE ?1)";

    let pattern = filter.map_or(SqliteValue::Null, |name| SqliteValue::from(name.to_owned()));
    let catalog = connection
        .query_with_params(table_sql, &[pattern])
        .await
        .map_err(|error| error.to_string())?;
    let tables = dump_tables(&catalog);

    // Match sqlite3's .dump preamble: FK enforcement is disabled during reload.
    write_sql_statement(out, "PRAGMA foreign_keys=OFF;", colorize_sql)
        .map_err(|error| error.to_string())?;
    write_sql_statement(out, "BEGIN TRANSACTION;", colorize_sql)
        .map_err(|error| error.to_string())?;

    for table in tables.iter().filter(|table| !table.virtual_table) {
        let ddl = format_shell_create_table_ddl(table.ddl);
        write_sql_statement(out, &ddl, colorize_sql).map_err(|error| error.to_string())?;
        let query_table = quote_identifier(table.name);
        let dump_table = quote_shell_identifier_str(table.name);
        let writable_columns = dump_generated_table_columns(table.ddl);
        let projection = writable_columns.as_deref().unwrap_or("*");
        let insert_columns = writable_columns
            .as_ref()
            .map_or_else(String::new, |columns| format!(" ({columns})"));
        let rows = connection
            .query(&format!("SELECT {projection} FROM main.{query_table};"))
            .await
            .map_err(|error| error.to_string())?;
        for row in rows {
            writeln!(
                out,
                "INSERT INTO {dump_table}{insert_columns} VALUES({});",
                row.values()
                    .iter()
                    .map(sql_literal)
                    .collect::<Vec<_>>()
                    .join(",")
            )
            .map_err(|error| error.to_string())?;
        }
    }

    write_sqlite_sequence_dump(connection, filter, colorize_sql, out).await?;

    // Like sqlite3's shell, register each rootpage-zero table against the
    // restored backing tables. Running CREATE VIRTUAL TABLE would initialize
    // a second index and lose information such as contentless FTS5 postings.
    let has_virtual_tables = tables.iter().any(|table| table.virtual_table);
    if has_virtual_tables {
        write_sql_statement(out, "PRAGMA writable_schema=ON;", colorize_sql)
            .map_err(|error| error.to_string())?;
        for table in tables.iter().filter(|table| table.virtual_table) {
            let name = sql_literal(&SqliteValue::from(table.name));
            let ddl = sql_literal(&SqliteValue::from(table.ddl));
            let statement = format!(
                "INSERT INTO sqlite_schema(type,name,tbl_name,rootpage,sql) VALUES('table',{name},{name},0,{ddl});"
            );
            write_sql_statement(out, &statement, colorize_sql)
                .map_err(|error| error.to_string())?;
        }
        write_sql_statement(out, "PRAGMA writable_schema=OFF;", colorize_sql)
            .map_err(|error| error.to_string())?;
    }

    let object_rows = match filter {
        Some(filter) => {
            connection
                .query_with_params(filtered_object_sql, &[SqliteValue::from(filter.to_owned())])
                .await
        }
        None => connection.query(object_sql).await,
    }
    .map_err(|error| error.to_string())?;

    for row in object_rows {
        let Some(SqliteValue::Text(statement)) = row.get(0) else {
            continue;
        };
        write_sql_statement(out, statement, colorize_sql).map_err(|error| error.to_string())?;
    }

    Ok(has_virtual_tables)
}

/// VIRTUAL and STORED generated values are both recomputed by INSERT.
/// Return an explicit projection only for tables with generated columns.
fn dump_generated_table_columns(create_sql: &str) -> Option<String> {
    use fsqlite_ast::{ColumnConstraintKind, CreateTableBody, Statement};

    let (Statement::CreateTable(table), _) = Parser::from_sql(create_sql)
        .parse_next_statement_with_tail()
        .ok()??
    else {
        return None;
    };
    let CreateTableBody::Columns { mut columns, .. } = table.body else {
        return None;
    };
    let total = columns.len();
    columns.retain(|column| {
        !column
            .constraints
            .iter()
            .any(|constraint| matches!(constraint.kind, ColumnConstraintKind::Generated { .. }))
    });
    (columns.len() != total).then(|| {
        columns
            .iter()
            .map(|column| quote_identifier(&column.name))
            .collect::<Vec<_>>()
            .join(", ")
    })
}

async fn write_sqlite_sequence_dump<W>(
    connection: &Connection,
    filter: Option<&str>,
    colorize_sql: bool,
    out: &mut W,
) -> Result<(), String>
where
    W: Write,
{
    let exists = connection
        .query(
            "SELECT name FROM main.sqlite_schema \
             WHERE type = 'table' AND name = 'sqlite_sequence'",
        )
        .await
        .map_err(|error| error.to_string())?;
    if exists.is_empty() {
        return Ok(());
    }

    let sql = "SELECT name, seq FROM main.sqlite_sequence ORDER BY name";
    let filtered_sql = "\
        SELECT name, seq \
        FROM main.sqlite_sequence \
        WHERE name LIKE ?1 \
        ORDER BY name";
    let rows = match filter {
        Some(filter) => {
            connection
                .query_with_params(filtered_sql, &[SqliteValue::from(filter.to_owned())])
                .await
        }
        None => connection.query(sql).await,
    }
    .map_err(|error| error.to_string())?;
    if rows.is_empty() {
        return Ok(());
    }

    let scoped_reset = filter.is_some();
    if !scoped_reset {
        write_sql_statement(out, "DELETE FROM sqlite_sequence;", colorize_sql)
            .map_err(|error| error.to_string())?;
    }
    let dump_table = quote_shell_identifier_str("sqlite_sequence");
    for row in rows {
        if scoped_reset {
            let Some(sequence_name) = row.get(0) else {
                continue;
            };
            let delete_statement = format!(
                "DELETE FROM sqlite_sequence WHERE name = {};",
                sql_literal(sequence_name)
            );
            write_sql_statement(out, &delete_statement, colorize_sql)
                .map_err(|error| error.to_string())?;
        }
        writeln!(
            out,
            "INSERT INTO {dump_table} VALUES({});",
            row.values()
                .iter()
                .map(sql_literal)
                .collect::<Vec<_>>()
                .join(",")
        )
        .map_err(|error| error.to_string())?;
    }
    Ok(())
}

fn write_sql_statement<W>(out: &mut W, statement: &str, colorize_sql: bool) -> io::Result<()>
where
    W: Write,
{
    let trimmed = statement.trim();
    if trimmed.is_empty() {
        return Ok(());
    }
    let rendered = if colorize_sql {
        highlight_sql(trimmed)
    } else {
        trimmed.to_owned()
    };
    if trimmed.ends_with(';') {
        writeln!(out, "{rendered}")
    } else {
        writeln!(out, "{rendered};")
    }
}

fn quote_identifier(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

fn sql_literal(value: &SqliteValue) -> String {
    match value {
        SqliteValue::Text(text) if !text.is_valid_utf8() => {
            format!("CAST({} AS TEXT)", blob_sql_literal(text.as_bytes_direct()))
        }
        // A NUL terminates SQL input in C shells; preserve NUL losslessly.
        SqliteValue::Text(text) if text.contains('\0') => dump_control_text(text),
        SqliteValue::Text(text) if text.contains(['\n', '\r']) => {
            String::from_utf8(render_escaped_sql_text_literal(text.as_bytes()))
                .expect("escaped valid UTF-8 SQL literal stays valid UTF-8")
        }
        SqliteValue::Text(text) => format!("'{}'", text.replace('\'', "''")),
        SqliteValue::Blob(bytes) => blob_sql_literal(bytes),
        // Non-finite REALs have no SQL literal form; sqlite3's .dump emits
        // 9.0e+999 / -9.0e+999 (which parse back as infinities) and NULL
        // for NaN. Finite REALs match shell.c's INSERT renderer (`1.0`, `2.5`).
        SqliteValue::Float(f) if f.is_nan() => "NULL".to_owned(),
        SqliteValue::Float(_) => String::from_utf8(render_insert_value(value))
            .expect("rendered SQL float literal is valid ASCII"),
        _ => value.to_string(),
    }
}

fn dump_control_text(text: &str) -> String {
    // char() constructs characters in the destination encoding. Use a fixed
    // expression depth even for long runs of controls. Decode escaped tildes
    // last so literal "~0" and "~r" survive.
    let mut sql = String::from("replace(replace(replace('");
    for ch in text.chars() {
        match ch {
            '\'' => sql.push_str("''"),
            '~' => sql.push_str("~e"),
            '\0' => sql.push_str("~0"),
            '\r' => sql.push_str("~r"),
            _ => sql.push(ch),
        }
    }
    sql.push_str("','~0',char(0)),'~r',char(13)),'~e','~')");
    sql
}

fn blob_sql_literal(bytes: &[u8]) -> String {
    let mut rendered = String::from("X'");
    for byte in bytes {
        let _ = write!(rendered, "{byte:02x}");
    }
    rendered.push('\'');
    rendered
}

fn is_block_comment_start(bytes: &[u8], i: usize) -> bool {
    bytes.get(i) == Some(&b'/') && bytes.get(i + 1) == Some(&b'*')
}

fn is_block_comment_end(bytes: &[u8], i: usize) -> bool {
    bytes.get(i) == Some(&b'*') && bytes.get(i + 1) == Some(&b'/')
}

/// What one pass over the shell's pending input finds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct PendingInput {
    /// The input ends a statement, as `sqlite3_complete()` judges it.
    complete: bool,
    /// The input is one complete INSERT, UPDATE, DELETE or SELECT in which
    /// only a single-quoted string could hide a semicolon.
    ///
    /// [`lone_plain_statement`] then answers with the trimmed input itself,
    /// so the read loop need not ask it. `false` promises nothing: text with
    /// a comment or a quoted name is left for [`lone_plain_statement`] to
    /// decide.
    lone_plain_statement: bool,
}

#[cfg(test)]
fn statement_complete(buffer: &str) -> bool {
    scan_pending_input(buffer).complete
}

/// What the shell's pending input is: the one-pass answer for the line it
/// reads most, else the full state scan.
fn scan_pending_input(buffer: &str) -> PendingInput {
    lone_plain_statement_scan(buffer.as_bytes())
        .unwrap_or_else(|| scan_pending_input_by_states(buffer))
}

/// Strip trailing `\n` / `\r` bytes without Unicode pattern scanning.
#[inline]
fn trim_trailing_line_endings(s: &str) -> &str {
    let bytes = s.as_bytes();
    let mut end = bytes.len();
    while end > 0 && matches!(bytes[end - 1], b'\n' | b'\r') {
        end -= 1;
    }
    &s[..end]
}

/// Fast ASCII-first equivalent of [`str::trim`]: strips ASCII whitespace via
/// [`str::trim_ascii`] and falls back to full Unicode [`str::trim`] only when
/// the leading or trailing remaining byte is non-ASCII.
#[inline]
fn trim_fast(s: &str) -> &str {
    let ascii_trimmed = s.trim_ascii();
    let bytes = ascii_trimmed.as_bytes();
    if bytes.first().is_some_and(|&b| b >= 0x80) || bytes.last().is_some_and(|&b| b >= 0x80) {
        ascii_trimmed.trim()
    } else {
        ascii_trimmed
    }
}

/// Plain single-statement transaction-control forms (`BEGIN`, `COMMIT`,
/// `END`, `ROLLBACK`) that return no rows, cannot be `EXPLAIN QUERY PLAN`,
/// and cannot contain an embedded semicolon, so [`execute_sql`] can dispatch
/// them without building a shell-side AST (bd-ih8ak).
fn lone_txn_control_statement(sql: &str) -> Option<&str> {
    let trimmed = sql.trim_ascii();
    let body = trimmed
        .strip_suffix(';')
        .unwrap_or(trimmed)
        .trim_ascii_end();
    if body.len() > 24 {
        return None;
    }
    const FORMS: [&str; 12] = [
        "BEGIN",
        "BEGIN TRANSACTION",
        "BEGIN DEFERRED",
        "BEGIN IMMEDIATE",
        "BEGIN EXCLUSIVE",
        "BEGIN CONCURRENT",
        "COMMIT",
        "COMMIT TRANSACTION",
        "END",
        "END TRANSACTION",
        "ROLLBACK",
        "ROLLBACK TRANSACTION",
    ];
    FORMS
        .iter()
        .any(|form| body.eq_ignore_ascii_case(form))
        .then(|| sql.trim_start())
}

const LONE_SCAN_OUTSIDE_LUT: [u8; 256] = {
    let mut lut = [0_u8; 256];
    lut[b'\'' as usize] = 1;
    lut[b';' as usize] = 2;
    lut[b'"' as usize] = 3;
    lut[b'`' as usize] = 3;
    lut[b'[' as usize] = 3;
    lut[b'-' as usize] = 4;
    lut[b'/' as usize] = 5;
    lut
};

const LONE_SCAN_STRING_LUT: [u8; 256] = {
    let mut lut = [0_u8; 256];
    lut[b'\'' as usize] = 1;
    lut[b'"' as usize] = 3;
    lut[b'`' as usize] = 3;
    lut[b'[' as usize] = 3;
    lut[b'-' as usize] = 4;
    lut[b'/' as usize] = 5;
    lut
};

/// [`scan_pending_input`]'s answer for the line the shell reads most: one
/// INSERT, UPDATE, DELETE or SELECT (or plain BEGIN/COMMIT/END/ROLLBACK)
/// whose only semicolon outside a string is its last significant byte, made
/// of plain text and single-quoted strings, with no `"`, backtick or `[`
/// anywhere and no `--` or `/*` even inside a string. That input is complete
/// (and lone for the four DML/SELECT verbs), exactly as
/// [`scan_pending_input_by_states`] finds; `None` leaves every other input,
/// complete or not, to that scan (bd-w4pr1.13.35, bd-ih8ak).
fn lone_plain_statement_scan(bytes: &[u8]) -> Option<PendingInput> {
    let mut start = 0_usize;
    while start < bytes.len() && bytes[start].is_ascii_whitespace() {
        start += 1;
    }
    if start == bytes.len() {
        return None;
    }
    let mut word_end = start;
    while word_end < bytes.len()
        && (bytes[word_end].is_ascii_alphanumeric() || bytes[word_end] == b'_')
    {
        word_end += 1;
        // Longest accepted verb is `rollback` (8 bytes).
        if word_end - start > 8 {
            return None;
        }
    }
    let verb = &bytes[start..word_end];
    let is_dml_or_select = match verb.len() {
        3 => {
            if !verb.eq_ignore_ascii_case(b"end") {
                return None;
            }
            false
        }
        5 => {
            if !verb.eq_ignore_ascii_case(b"begin") {
                return None;
            }
            false
        }
        6 => match verb[0] | 0x20 {
            b'i' if verb.eq_ignore_ascii_case(b"insert") => true,
            b's' if verb.eq_ignore_ascii_case(b"select") => true,
            b'u' if verb.eq_ignore_ascii_case(b"update") => true,
            b'd' if verb.eq_ignore_ascii_case(b"delete") => true,
            b'c' if verb.eq_ignore_ascii_case(b"commit") => false,
            _ => return None,
        },
        8 => {
            if !verb.eq_ignore_ascii_case(b"rollback") {
                return None;
            }
            false
        }
        _ => return None,
    };
    let rest = &bytes[word_end..];
    // The lexer's word runs on through a non-ASCII byte.
    if rest.first().is_some_and(|byte| !byte.is_ascii()) {
        return None;
    }
    let len = rest.len();
    let mut i = 0_usize;
    while i < len {
        let mut tag = 0_u8;
        while i < len {
            tag = LONE_SCAN_OUTSIDE_LUT[usize::from(rest[i])];
            if tag != 0 {
                break;
            }
            i += 1;
        }
        if tag == 0 {
            return None;
        }
        match tag {
            1 => {
                // Single-quoted string literal: scan until its closing quote,
                // refusing `"`, backtick, `[`, `--`, and `/*` inside strings
                // exactly as the state scan does for `plain`.
                i += 1;
                loop {
                    let mut str_tag = 0_u8;
                    while i < len {
                        str_tag = LONE_SCAN_STRING_LUT[usize::from(rest[i])];
                        if str_tag != 0 {
                            break;
                        }
                        i += 1;
                    }
                    if str_tag == 0 {
                        return None;
                    }
                    match str_tag {
                        1 => {
                            i += 1;
                            break;
                        }
                        4 => {
                            if rest.get(i + 1) == Some(&b'-') {
                                return None;
                            }
                            i += 1;
                        }
                        5 => {
                            if rest.get(i + 1) == Some(&b'*') {
                                return None;
                            }
                            i += 1;
                        }
                        _ => return None,
                    }
                }
            }
            2 => {
                // First semicolon outside a string: complete and single-statement
                // iff only ASCII whitespace follows it.
                return rest[i + 1..]
                    .iter()
                    .all(u8::is_ascii_whitespace)
                    .then_some(PendingInput {
                        complete: true,
                        lone_plain_statement: is_dml_or_select,
                    });
            }
            4 => {
                if rest.get(i + 1) == Some(&b'-') {
                    return None;
                }
                i += 1;
            }
            5 => {
                if rest.get(i + 1) == Some(&b'*') {
                    return None;
                }
                i += 1;
            }
            _ => return None,
        }
    }
    None
}

/// The state machine behind [`scan_pending_input`]: completeness as
/// `sqlite3_complete()` judges it, and whether the input is a lone plain
/// statement.
fn scan_pending_input_by_states(buffer: &str) -> PendingInput {
    let bytes = buffer.as_bytes();
    let mut state = StatementScanState::Normal;
    let mut last_significant: Option<u8> = None;
    // For `lone_plain_statement`: the first thing in the input is one of the
    // four verbs, nothing but plain text and single-quoted strings follows
    // (and no string holds what `bytes_alone_delimit_statements` refuses),
    // and there is exactly one semicolon outside a string.
    let mut starts_with_verb = false;
    let mut plain = true;
    let mut semicolons = 0_u32;
    let mut previous_in_string = b'\'';
    // Trigger awareness (like sqlite3_complete()): a statement starting with
    // CREATE [TEMP|TEMPORARY] TRIGGER contains `;`-terminated body statements
    // and is only complete when its final `;` follows the closing END keyword.
    // `head` follows the first words of the CURRENT statement (reset at each
    // top-level `;`), mirroring sqlite3_complete()'s per-statement state.
    let mut head = StatementHead::Start;
    // sqlite3_complete()'s `;END;` rule: inside a trigger only an END that
    // directly follows a `;` (whitespace and comments aside) can close the
    // body, so the END of a `CASE ... END;` body statement does not.
    let mut end_follows_semi = false;

    let mut i = 0usize;
    while i < bytes.len() {
        let b = bytes[i];
        match state {
            StatementScanState::Normal => {
                if b.is_ascii_whitespace() {
                    i += 1;
                    continue;
                }

                if is_line_comment_start(bytes, i) {
                    state = StatementScanState::LineComment;
                    plain = false;
                    i += 2;
                    continue;
                }

                if is_block_comment_start(bytes, i) {
                    state = StatementScanState::BlockComment;
                    plain = false;
                    i += 2;
                    continue;
                }

                if b.is_ascii_alphanumeric() || b == b'_' {
                    let start = i;
                    while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_')
                    {
                        i += 1;
                    }
                    let previous_significant = last_significant;
                    last_significant = Some(bytes[i - 1]);
                    let word = &bytes[start..i];
                    if previous_significant.is_none() {
                        // The lexer's word runs on through non-ASCII bytes.
                        starts_with_verb = bytes.get(i).is_none_or(u8::is_ascii)
                            && [&b"select"[..], b"insert", b"update", b"delete"]
                                .iter()
                                .any(|verb| word.eq_ignore_ascii_case(verb));
                    }
                    head = head.after(word);
                    end_follows_semi = head == StatementHead::Trigger
                        && word.eq_ignore_ascii_case(b"END")
                        && previous_significant == Some(b';');
                    continue;
                }

                last_significant = Some(b);

                if b == b';' {
                    semicolons += 1;
                    if head == StatementHead::Trigger {
                        // Only `; END ;` closes the trigger body; inner
                        // `;`-terminated body statements do not.
                        if end_follows_semi {
                            head = StatementHead::Start;
                        }
                    } else {
                        // Statement boundary: restart head tracking so a
                        // trailing CREATE TRIGGER in a multi-statement buffer
                        // is detected (sqlite3_complete() resets its state
                        // machine at each semicolon the same way).
                        head = StatementHead::Start;
                    }
                }
                end_follows_semi = false;

                match b {
                    b'\'' => {
                        state = StatementScanState::SingleQuote;
                        previous_in_string = b;
                    }
                    b'"' => {
                        state = StatementScanState::DoubleQuote;
                        plain = false;
                    }
                    b'`' => {
                        state = StatementScanState::Backtick;
                        plain = false;
                    }
                    b'[' => {
                        state = StatementScanState::BracketIdent;
                        plain = false;
                    }
                    _ => {}
                }

                i += 1;
            }
            StatementScanState::SingleQuote => {
                // What `bytes_alone_delimit_statements` refuses anywhere in
                // the text, a string included.
                if matches!(b, b'"' | b'`' | b'[')
                    || (b == b'-' && previous_in_string == b'-')
                    || (b == b'*' && previous_in_string == b'/')
                {
                    plain = false;
                }
                previous_in_string = b;
                if b == b'\'' {
                    if i + 1 < bytes.len() && bytes[i + 1] == b'\'' {
                        i += 2;
                    } else {
                        state = StatementScanState::Normal;
                        i += 1;
                    }
                } else {
                    i += 1;
                }
            }
            StatementScanState::DoubleQuote => {
                if b == b'"' {
                    if i + 1 < bytes.len() && bytes[i + 1] == b'"' {
                        i += 2;
                    } else {
                        state = StatementScanState::Normal;
                        i += 1;
                    }
                } else {
                    i += 1;
                }
            }
            StatementScanState::Backtick => {
                if b == b'`' {
                    if i + 1 < bytes.len() && bytes[i + 1] == b'`' {
                        i += 2;
                    } else {
                        state = StatementScanState::Normal;
                        i += 1;
                    }
                } else {
                    i += 1;
                }
            }
            StatementScanState::BracketIdent => {
                if b == b']' {
                    if i + 1 < bytes.len() && bytes[i + 1] == b']' {
                        i += 2;
                    } else {
                        state = StatementScanState::Normal;
                        i += 1;
                    }
                } else {
                    i += 1;
                }
            }
            StatementScanState::LineComment => {
                if b == b'\n' || b == b'\r' {
                    state = StatementScanState::Normal;
                }
                i += 1;
            }
            StatementScanState::BlockComment => {
                if is_block_comment_end(bytes, i) {
                    state = StatementScanState::Normal;
                    i += 2;
                } else {
                    i += 1;
                }
            }
        }
    }

    let complete = !state.is_unterminated()
        && last_significant == Some(b';')
        && head != StatementHead::Trigger;
    PendingInput {
        complete,
        lone_plain_statement: complete && starts_with_verb && plain && semicolons == 1,
    }
}

fn write_usage<W>(out: &mut W) -> io::Result<()>
where
    W: Write,
{
    writeln!(
        out,
        "Usage: fsqlite [DB_PATH [SQL...]] [-c|--command SQL] [-batch|--batch] [-bail] [-init FILE]\n\
         \n\
         Each SQL argument after DB_PATH runs as its own command, as in stock sqlite3.\n\
         Piped input runs in batch mode automatically (no prompts).\n\
         `-batch` forces batch mode even on a TTY.\n\
         `-bail` stops at the first error (`.bail on`).\n\
         `-init FILE` executes a startup script before command mode or the REPL.\n\
         `-V` / `--version` prints the binary version and exits.\n\
         Dot commands in command mode are also supported: `fsqlite -c \".schema\"`.\n\
         \n\
         Verify decode proof JSON:\n\
         fsqlite --verify-proof proof.json [--verify-policy-id N] [--verify-slack N]\n\
         \n\
         Examples:\n\
         \n\
         fsqlite\n\
         fsqlite app.db\n\
         fsqlite --batch --init boot.sql app.db\n\
         fsqlite -c \"SELECT 1 + 2;\"\n\
         fsqlite app.db \"SELECT count(*) FROM users\" \".tables\"\n\
         fsqlite app.db --command \"SELECT * FROM users;\"\n\
         fsqlite --verify-proof decode_proof.json\n",
    )
}

fn write_repl_help<W>(out: &mut W) -> io::Result<()>
where
    W: Write,
{
    writeln!(
        out,
        "Dot commands:\n\
         \n\
         .bail on|off  Stop a script at its first error\n\
         .changes on|off Print the change counts after each statement\n\
         .databases    List the names and files of the open databases\n\
         .echo on|off  Print each command before it runs\n\
         .help         Show this help\n\
         .open FILE    Re-open the shell against another database\n\
         .tables ?PAT  List tables and views, optionally filtered by LIKE pattern\n\
         .indexes ?PAT List indexes, optionally of tables matching a LIKE pattern\n\
         .schema ?PAT  Show schema SQL, optionally filtered by pattern\n\
         .dump ?PAT    Emit SQL text for schema + table contents\n\
         .import [--csv|--ascii] [--skip N] [--schema S] FILE TABLE\n\
         \x20             Load delimited rows, using a header for a new table\n\
         .mode MODE    Set output mode: list, column, csv, tabs, line, quote, json,\n\
         \x20             table, markdown or insert ?TABLE?\n\
         .separator COL ?ROW? Set the column and row separators\n\
         .nullvalue STR Print STR in place of NULL\n\
         .once ?FILE?  Send the output of the next command to FILE\n\
         .output ?FILE? Send output to FILE, or to stdout when there is none\n\
         .headers on|off Toggle column headers for row output (`.header` alias also works)\n\
         .timer on|off Print `Run Time: real ... user ... sys ...` after each statement\n\
         .timeout MS   Wait up to MS milliseconds for a locked database (0 or less: fail at once)\n\
         .parameter init|list|clear|set NAME VALUE|unset NAME\n\
         \x20             Give the parameters of later statements their values\n\
         .print STRING... Print the words, separated by one space\n\
         .quit         Exit the shell\n\
         .exit         Exit the shell\n\
         .read FILE    Execute SQL from file\n\
         \n\
         Enter SQL statements terminated by `;`.\n\
         Piped stdin runs in batch mode with prompts disabled.\n",
    )
}

#[cfg(test)]
mod tests {
    use std::ffi::{OsStr, OsString};
    use std::fs;
    use std::io::{self, BufRead, Cursor, Read};
    use std::path::PathBuf;
    use std::time::{SystemTime, UNIX_EPOCH};

    use fsqlite_core::decode_proofs::{
        EcsDecodeProof, RejectedSymbol, SymbolDigest, SymbolRejectionReason,
    };
    use fsqlite_types::ObjectId;
    use serde_json::json;

    use super::{
        ANSI_BOLD_BLUE, ANSI_DIM, ANSI_GREEN, ANSI_MAGENTA, ANSI_RESET, BlockBufferedOutput,
        Connection, ErrorsAfterOutput, InputThatFlushes, OutputOptions, Parser, ShellOptions,
        StatementScanState, ansi_colors_enabled, bytes_alone_delimit_statements, format_row,
        highlight_sql, is_block_comment_end, is_block_comment_start, is_line_comment_start,
        lone_plain_statement, lone_plain_statement_by_bytes, lone_plain_statement_by_tokens,
        lone_plain_statement_scan, output_uses_column_names, parse_args, render_display_value,
        render_prompt, run, run_with_shell_options, scan_pending_input,
        scan_pending_input_by_states, statement_complete, write_delimited_rows,
        write_query_plan_tree, write_rows,
    };

    fn parse_from(args: &[&str]) -> Result<super::CliOptions, String> {
        let os_args: Vec<OsString> = args.iter().map(OsString::from).collect();
        parse_args(os_args)
    }

    fn unique_temp_path(prefix: &str, extension: &str) -> PathBuf {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock should be after UNIX_EPOCH");
        let file_name = format!(
            "{prefix}_{}_{}.{}",
            std::process::id(),
            now.as_nanos(),
            extension
        );
        std::env::temp_dir().join(file_name)
    }

    #[derive(Debug)]
    struct InterruptOnceBufRead {
        interrupted_once: bool,
        inner: Cursor<Vec<u8>>,
    }

    impl InterruptOnceBufRead {
        fn new(bytes: Vec<u8>) -> Self {
            Self {
                interrupted_once: false,
                inner: Cursor::new(bytes),
            }
        }
    }

    impl Read for InterruptOnceBufRead {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            self.inner.read(buf)
        }
    }

    impl BufRead for InterruptOnceBufRead {
        fn fill_buf(&mut self) -> io::Result<&[u8]> {
            self.inner.fill_buf()
        }

        fn consume(&mut self, amt: usize) {
            self.inner.consume(amt);
        }

        fn read_line(&mut self, buf: &mut String) -> io::Result<usize> {
            if !self.interrupted_once {
                self.interrupted_once = true;
                return Err(io::Error::new(
                    io::ErrorKind::Interrupted,
                    "simulated interrupt",
                ));
            }
            self.inner.read_line(buf)
        }
    }

    #[test]
    fn test_parse_defaults() {
        let options = parse_from(&["fsqlite"]).expect("default args should parse");
        assert_eq!(options.db_path, ":memory:");
        assert_eq!(options.command, None);
        assert!(!options.show_help);
        assert!(!options.show_version);
    }

    #[test]
    fn test_parse_version_flag() {
        let options = parse_from(&["fsqlite", "--version"]).expect("version args should parse");
        assert!(options.show_version);
    }

    #[test]
    fn test_parse_db_path_and_command() {
        let options =
            parse_from(&["fsqlite", "demo.db", "-c", "SELECT 1;"]).expect("args should parse");
        assert_eq!(options.db_path, "demo.db");
        assert_eq!(options.command.as_deref(), Some("SELECT 1;"));
    }

    #[test]
    fn test_parse_command_equals_form() {
        let options = parse_from(&["fsqlite", "--command=SELECT 2;"]).expect("args should parse");
        assert_eq!(options.command.as_deref(), Some("SELECT 2;"));
    }

    #[test]
    fn test_parse_batch_and_init_flags() {
        let options = parse_from(&["fsqlite", "--batch", "--init", "boot.sql", "demo.db"])
            .expect("batch and init flags should parse");
        assert_eq!(options.db_path, "demo.db");
        assert_eq!(options.init_path.as_deref(), Some("boot.sql"));
        assert!(options.force_batch);
    }

    #[test]
    fn test_parse_verify_proof_mode() {
        let options = parse_from(&[
            "fsqlite",
            "--verify-proof",
            "proof.json",
            "--verify-policy-id",
            "7",
            "--verify-slack=3",
        ])
        .expect("verify-proof args should parse");
        assert_eq!(options.verify_proof_path.as_deref(), Some("proof.json"));
        assert_eq!(options.verify_policy_id, 7);
        assert_eq!(options.verify_slack, 3);
        assert!(options.command.is_none());
    }

    #[test]
    fn test_parse_verify_proof_conflicts_with_command() {
        let error = parse_from(&["fsqlite", "--verify-proof", "proof.json", "-c", "SELECT 1;"])
            .expect_err("verify-proof and command should conflict");
        assert!(error.contains("cannot be combined"));
    }

    #[test]
    fn test_parse_verify_policy_id_requires_verify_proof() {
        let error = parse_from(&["fsqlite", "--verify-policy-id", "7"])
            .expect_err("verify-policy-id should require verify-proof mode");
        assert!(error.contains("require `--verify-proof`"));
    }

    #[test]
    fn test_parse_verify_slack_requires_verify_proof() {
        let error = parse_from(&["fsqlite", "--verify-slack=3"])
            .expect_err("verify-slack should require verify-proof mode");
        assert!(error.contains("require `--verify-proof`"));
    }

    #[test]
    fn test_parse_verify_policy_id_rejects_duplicates() {
        let error = parse_from(&[
            "fsqlite",
            "--verify-proof",
            "proof.json",
            "--verify-policy-id=7",
            "--verify-policy-id",
            "8",
        ])
        .expect_err("duplicate verify-policy-id flags should fail");
        assert_eq!(error, "`--verify-policy-id` may only be provided once");
    }

    #[test]
    fn test_parse_verify_slack_rejects_duplicates() {
        let error = parse_from(&[
            "fsqlite",
            "--verify-proof",
            "proof.json",
            "--verify-slack",
            "3",
            "--verify-slack=4",
        ])
        .expect_err("duplicate verify-slack flags should fail");
        assert_eq!(error, "`--verify-slack` may only be provided once");
    }

    #[test]
    fn test_parse_help_still_allows_verify_flags_without_verify_proof() {
        let options = parse_from(&["fsqlite", "--help", "--verify-policy-id", "7"])
            .expect("help should short-circuit option-specific validation");
        assert!(options.show_help);
        assert_eq!(options.verify_policy_id, 7);
        assert!(options.verify_proof_path.is_none());
    }

    #[test]
    fn test_parse_unknown_option_fails() {
        let error = parse_from(&["fsqlite", "--wat"]).expect_err("unknown option should fail");
        assert!(error.contains("unknown option"));
    }

    #[test]
    fn test_parse_positional_sql_after_db_path() {
        let options = parse_from(&["fsqlite", "a.db", "SELECT 1", "-batch", ".tables"])
            .expect("stock-style SQL arguments should parse");
        assert_eq!(options.db_path, "a.db");
        assert_eq!(options.sql_args, ["SELECT 1", ".tables"]);
        assert!(options.force_batch);
        assert!(options.command.is_none());
    }

    #[test]
    fn test_statement_complete_requires_trailing_semicolon() {
        assert!(statement_complete("SELECT 1;"));
        assert!(statement_complete("SELECT 1;\n"));
        assert!(!statement_complete("SELECT 1"));
    }

    #[test]
    fn test_statement_complete_allows_trailing_line_comment() {
        assert!(statement_complete("SELECT 1; -- comment"));
        assert!(statement_complete("SELECT 1;-- comment"));
        assert!(statement_complete("SELECT 1;\n-- comment"));
        assert!(statement_complete("SELECT 1; -- comment\n"));
    }

    #[test]
    fn test_statement_complete_allows_trailing_block_comment() {
        assert!(statement_complete("SELECT 1; /* comment */"));
        assert!(statement_complete("SELECT 1; /* multi\nline\ncomment */"));
        assert!(!statement_complete("SELECT 1; /* unterminated"));
    }

    #[test]
    fn test_statement_complete_ignores_semicolon_in_string_literal() {
        assert!(!statement_complete("SELECT ';'"));
        assert!(statement_complete("SELECT ';';"));
        assert!(statement_complete("SELECT 'it''s; fine';"));
    }

    #[test]
    fn test_statement_complete_waits_for_trigger_end() {
        // A trigger body's inner `;` must not complete the statement.
        assert!(!statement_complete(
            "CREATE TRIGGER t AFTER INSERT ON x BEGIN\n  UPDATE y SET a = 1;\n"
        ));
        assert!(statement_complete(
            "CREATE TRIGGER t AFTER INSERT ON x BEGIN\n  UPDATE y SET a = 1;\nEND;"
        ));
        assert!(statement_complete(
            "create temp trigger t before delete on x begin select 1; end ;"
        ));
        assert!(!statement_complete(
            "CREATE TEMPORARY TRIGGER t AFTER INSERT ON x BEGIN\n  SELECT 1;\n  SELECT 2;\n"
        ));
        // `END` inside a string literal does not close the trigger.
        assert!(!statement_complete(
            "CREATE TRIGGER t AFTER INSERT ON x BEGIN INSERT INTO y VALUES('END;');\n"
        ));
        // Non-trigger statements are unaffected.
        assert!(statement_complete("BEGIN;"));
        assert!(statement_complete("CREATE TABLE endings(x);"));
        // A trailing CREATE TRIGGER in a multi-statement buffer is still
        // detected (head tracking resets at each top-level `;`).
        assert!(!statement_complete(
            "INSERT INTO t VALUES(1); CREATE TRIGGER tr AFTER INSERT ON x BEGIN SELECT 1;"
        ));
        assert!(statement_complete(
            "INSERT INTO t VALUES(1); CREATE TRIGGER tr AFTER INSERT ON x BEGIN SELECT 1; END;"
        ));
        // The END of a CASE expression is not the trigger's `; END ;` even
        // when a `;` follows it (sqlite3_complete() only accepts END right
        // after a `;`, whitespace and comments aside).
        assert!(!statement_complete(
            "CREATE TRIGGER tr AFTER INSERT ON t BEGIN\n  SELECT CASE WHEN new.a > 0 THEN 1 ELSE 0 END;\n"
        ));
        assert!(!statement_complete(
            "CREATE TRIGGER tr AFTER INSERT ON t BEGIN\n  SELECT CASE WHEN new.a > 0 THEN 1 ELSE 0 END;\n  \
             INSERT INTO log VALUES(new.a);\n"
        ));
        assert!(statement_complete(
            "CREATE TRIGGER tr AFTER INSERT ON t BEGIN\n  SELECT CASE WHEN new.a > 0 THEN 1 ELSE 0 END;\n  \
             INSERT INTO log VALUES(new.a);\nEND;"
        ));
        assert!(statement_complete(
            "CREATE TRIGGER tr AFTER INSERT ON t BEGIN SELECT 1; /* note */ END -- done\n;"
        ));
        // An END that does not follow a `;` leaves the trigger open, as in stock.
        assert!(!statement_complete(
            "CREATE TRIGGER tr AFTER INSERT ON t BEGIN SELECT 1 END;"
        ));
    }

    #[test]
    fn test_repl_trigger_body_with_case_end() {
        asupersync::test_utils::run_test(|| async {
            let mut input = Cursor::new(
                b"CREATE TABLE t(a);\n\
CREATE TABLE log(v);\n\
CREATE TRIGGER tr AFTER INSERT ON t BEGIN\n\
  SELECT CASE WHEN new.a > 0 THEN 1 ELSE 0 END;\n\
  INSERT INTO log VALUES(CASE WHEN new.a > 0 THEN 'pos' ELSE 'neg' END);\n\
END;\n\
INSERT INTO t VALUES(5);\n\
SELECT 'triggers', count(*) FROM sqlite_master WHERE type = 'trigger';\n\
SELECT 'log', v FROM log;\n\
.quit\n"
                    .to_vec(),
            );
            let mut out = Vec::new();
            let mut err = Vec::new();
            let args = vec![OsString::from("fsqlite")];

            let exit_code = run(args, &mut input, &mut out, &mut err).await;

            let stderr = String::from_utf8_lossy(&err);
            assert_eq!(exit_code, 0, "stderr: {stderr}");
            assert!(err.is_empty(), "unexpected stderr: {stderr}");
            let stdout = String::from_utf8(out).expect("output should be utf-8");
            assert!(
                stdout.contains("triggers|1") && stdout.contains("log|pos"),
                "the trigger must be created whole and fire once, got: {stdout}"
            );
        });
    }

    #[test]
    fn test_positional_sql_arguments_run_in_order_like_stock() {
        asupersync::test_utils::run_test(|| async {
            let dir = tempfile::tempdir().expect("tempdir");
            let db = dir.path().join("positional.db");
            let db_arg = db.to_string_lossy().into_owned();
            let argv = |sql: &[&str]| {
                let mut args = vec![OsString::from("fsqlite"), OsString::from(&db_arg)];
                args.extend(sql.iter().map(OsString::from));
                args
            };

            // `sqlite3 DB SQL...`: each argument is one command, run in order,
            // with no trailing semicolon needed.
            let mut out = Vec::new();
            let mut err = Vec::new();
            let args = argv(&[
                "CREATE TABLE t(x)",
                "INSERT INTO t VALUES (1), (2)",
                "SELECT count(*), sum(x) FROM t",
                ".tables",
            ]);
            let exit_code = run(args, &mut Cursor::new(Vec::new()), &mut out, &mut err).await;
            let stderr = String::from_utf8_lossy(&err);
            assert_eq!(exit_code, 0, "stderr: {stderr}");
            let stdout = String::from_utf8(out).expect("output should be utf-8");
            let mut lines = stdout.lines();
            assert_eq!(lines.next(), Some("2|3"), "got: {stdout}");
            assert_eq!(lines.next().map(str::trim), Some("t"), "got: {stdout}");

            // Like stock, the first failing argument exits 1 and the rest do not run.
            let mut out = Vec::new();
            let mut err = Vec::new();
            let args = argv(&["INSERT INTO missing VALUES (1)", "INSERT INTO t VALUES (3)"]);
            let exit_code = run(args, &mut Cursor::new(Vec::new()), &mut out, &mut err).await;
            assert_eq!(exit_code, 1);
            assert!(
                String::from_utf8_lossy(&err).contains("missing"),
                "the failing statement is reported"
            );
            let stock = rusqlite::Connection::open(&db).expect("stock open");
            let rows: i64 = stock
                .query_row("SELECT count(*) FROM t", [], |row| row.get(0))
                .expect("stock count");
            assert_eq!(rows, 2, "the argument after the failure did not run");
        });
    }

    #[test]
    fn test_repl_accepts_multi_line_trigger() {
        asupersync::test_utils::run_test(|| async {
            let mut input = Cursor::new(
                b"CREATE TABLE items(id INTEGER PRIMARY KEY, v TEXT);\n\
CREATE TABLE audit(item_id INTEGER, v TEXT);\n\
CREATE TRIGGER items_ai AFTER INSERT ON items BEGIN\n\
  INSERT INTO audit VALUES(NEW.id, NEW.v);\n\
END;\n\
INSERT INTO items(v) VALUES('hello');\n\
SELECT item_id, v FROM audit;\n\
.quit\n"
                    .to_vec(),
            );
            let mut out = Vec::new();
            let mut err = Vec::new();
            let args = vec![OsString::from("fsqlite")];

            let exit_code = run(args, &mut input, &mut out, &mut err).await;

            let stderr = String::from_utf8_lossy(&err);
            assert_eq!(exit_code, 0, "stderr: {stderr}");
            assert!(err.is_empty(), "unexpected stderr: {stderr}");
            let stdout = String::from_utf8(out).expect("output should be utf-8");
            assert!(
                stdout.contains("hello"),
                "trigger should have fired and audit row should be selected, got: {stdout}"
            );
        });
    }

    #[test]
    fn test_dump_emits_foreign_keys_off_and_nonfinite_reals() {
        asupersync::test_utils::run_test(|| async {
            let mut input = Cursor::new(
                b"CREATE TABLE r(x REAL);\n\
INSERT INTO r VALUES(9e999), (-9e999), (1.5);\n\
.dump\n\
.quit\n"
                    .to_vec(),
            );
            let mut out = Vec::new();
            let mut err = Vec::new();
            let args = vec![OsString::from("fsqlite")];

            let exit_code = run(args, &mut input, &mut out, &mut err).await;

            assert_eq!(exit_code, 0);
            let stdout = String::from_utf8(out).expect("output should be utf-8");
            assert!(
                stdout.contains("PRAGMA foreign_keys=OFF;"),
                "dump must disable FK enforcement for reload, got: {stdout}"
            );
            assert!(
                stdout.contains("9.0e+999"),
                "infinite REAL must dump as a parseable literal, got: {stdout}"
            );
            assert!(
                !stdout.contains("Inf"),
                "raw Inf is not a valid SQL literal, got: {stdout}"
            );
        });
    }

    #[test]
    fn test_statement_complete_treats_double_minus_as_comment() {
        // SQLite treats `--` as a comment regardless of whitespace.
        assert!(!statement_complete("SELECT 1--2;")); // semicolon is part of the comment
        assert!(statement_complete("SELECT 1--2;\n;")); // semicolon on next line completes it
    }

    /// `statement_complete` as it was while it kept an upper-cased copy of
    /// every word: the reference its word-free successor must agree with.
    fn statement_complete_keeping_words(buffer: &str) -> bool {
        let bytes = buffer.as_bytes();
        let mut state = StatementScanState::Normal;
        let mut last_significant: Option<u8> = None;
        let mut head_words: Vec<String> = Vec::with_capacity(3);
        let mut in_trigger = false;
        let mut end_follows_semi = false;

        let mut i = 0usize;
        while i < bytes.len() {
            let b = bytes[i];
            match state {
                StatementScanState::Normal => {
                    if b.is_ascii_whitespace() {
                        i += 1;
                        continue;
                    }

                    if is_line_comment_start(bytes, i) {
                        state = StatementScanState::LineComment;
                        i += 2;
                        continue;
                    }

                    if is_block_comment_start(bytes, i) {
                        state = StatementScanState::BlockComment;
                        i += 2;
                        continue;
                    }

                    if b.is_ascii_alphanumeric() || b == b'_' {
                        let start = i;
                        while i < bytes.len()
                            && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_')
                        {
                            i += 1;
                        }
                        let previous_significant = last_significant;
                        last_significant = Some(bytes[i - 1]);
                        let word = buffer[start..i].to_ascii_uppercase();
                        if !in_trigger && head_words.len() < 3 {
                            head_words.push(word.clone());
                            in_trigger = head_words.first().is_some_and(|w| w == "CREATE")
                                && (head_words.get(1).is_some_and(|w| w == "TRIGGER")
                                    || (head_words
                                        .get(1)
                                        .is_some_and(|w| w == "TEMP" || w == "TEMPORARY")
                                        && head_words.get(2).is_some_and(|w| w == "TRIGGER")));
                        }
                        end_follows_semi =
                            in_trigger && word == "END" && previous_significant == Some(b';');
                        continue;
                    }

                    last_significant = Some(b);

                    if b == b';' {
                        if in_trigger {
                            if end_follows_semi {
                                in_trigger = false;
                                head_words.clear();
                            }
                        } else {
                            head_words.clear();
                        }
                    }
                    end_follows_semi = false;

                    match b {
                        b'\'' => state = StatementScanState::SingleQuote,
                        b'"' => state = StatementScanState::DoubleQuote,
                        b'`' => state = StatementScanState::Backtick,
                        b'[' => state = StatementScanState::BracketIdent,
                        _ => {}
                    }

                    i += 1;
                }
                StatementScanState::SingleQuote => {
                    if b == b'\'' {
                        if i + 1 < bytes.len() && bytes[i + 1] == b'\'' {
                            i += 2;
                        } else {
                            state = StatementScanState::Normal;
                            i += 1;
                        }
                    } else {
                        i += 1;
                    }
                }
                StatementScanState::DoubleQuote => {
                    if b == b'"' {
                        if i + 1 < bytes.len() && bytes[i + 1] == b'"' {
                            i += 2;
                        } else {
                            state = StatementScanState::Normal;
                            i += 1;
                        }
                    } else {
                        i += 1;
                    }
                }
                StatementScanState::Backtick => {
                    if b == b'`' {
                        if i + 1 < bytes.len() && bytes[i + 1] == b'`' {
                            i += 2;
                        } else {
                            state = StatementScanState::Normal;
                            i += 1;
                        }
                    } else {
                        i += 1;
                    }
                }
                StatementScanState::BracketIdent => {
                    if b == b']' {
                        if i + 1 < bytes.len() && bytes[i + 1] == b']' {
                            i += 2;
                        } else {
                            state = StatementScanState::Normal;
                            i += 1;
                        }
                    } else {
                        i += 1;
                    }
                }
                StatementScanState::LineComment => {
                    if b == b'\n' || b == b'\r' {
                        state = StatementScanState::Normal;
                    }
                    i += 1;
                }
                StatementScanState::BlockComment => {
                    if is_block_comment_end(bytes, i) {
                        state = StatementScanState::Normal;
                        i += 2;
                    } else {
                        i += 1;
                    }
                }
            }
        }

        if state.is_unterminated() {
            return false;
        }

        last_significant == Some(b';') && !in_trigger
    }

    // Visit every nonempty sequence in increasing length, with the last
    // position varying fastest. Keep one buffer for the millions of inputs.
    fn visit_sequences(
        pieces: &[&str],
        joiner: &str,
        longest: usize,
        mut check: impl FnMut(&str, &str),
    ) {
        fn extend(
            text: &mut String,
            pieces: &[&str],
            joiner: &str,
            remaining: usize,
            check: &mut impl FnMut(&str, &str),
        ) {
            let prefix = text.len();
            for &piece in pieces {
                text.push_str(piece);
                if remaining == 1 {
                    check(text, piece);
                } else {
                    text.push_str(joiner);
                    extend(text, pieces, joiner, remaining - 1, check);
                }
                text.truncate(prefix);
            }
        }
        let mut text = String::new();
        for length in 1..=longest {
            extend(&mut text, pieces, joiner, length, &mut check);
        }
    }

    #[test]
    fn test_statement_complete_answers_as_it_did_when_it_kept_every_word() {
        // Every sequence of up to five of these pieces, joined by spaces: the
        // words a trigger head is made of in several cases, look-alikes, END
        // with and without a semicolon before it, and the places a semicolon
        // or a word does not count (strings, quoted names, comments).
        const PIECES: [&str; 16] = [
            "CREATE",
            "create",
            "TEMP",
            "Temporary",
            "TRIGGER",
            "trigger",
            "TABLE",
            "END",
            "end",
            "ENDX",
            ";",
            "'a;b'",
            "\"END\"",
            "-- END;\n",
            "/* ; */",
            "x1",
        ];
        let mut compared = 0_u32;
        let mut complete = 0_u32;
        let mut open_trigger_with_last_semicolon = 0_u32;
        visit_sequences(&PIECES, " ", 5, |text, last| {
            let expected = statement_complete_keeping_words(text);
            assert_eq!(statement_complete(text), expected, "{text:?}");
            compared += 1;
            complete += u32::from(expected);
            // A reader that ignored triggers would end the statement here.
            open_trigger_with_last_semicolon += u32::from(!expected && last == ";");
        });
        assert_eq!(compared, 16 + 16 * 16 + 16 * 16 * 16 + 65_536 + 1_048_576);
        assert!(complete > 50_000, "{complete}");
        assert!(
            open_trigger_with_last_semicolon > 1_000,
            "{open_trigger_with_last_semicolon}"
        );

        // The trigger head in any case, and only in the first words.
        for open in [
            "create trigger t after insert on x begin select 1;",
            "Create Temporary Trigger t after insert on x begin select 1;",
            "CREATE TEMP TRIGGER t AFTER INSERT ON x BEGIN SELECT 1;",
            "select 1; create trigger t after insert on x begin select 1;",
            "CREATE TRIGGER t AFTER INSERT ON x BEGIN SELECT 1; ENDX;",
            "CREATE TRIGGER t AFTER INSERT ON x BEGIN SELECT 1; \"END\";",
        ] {
            assert!(!statement_complete(open), "{open}");
            assert!(!statement_complete_keeping_words(open), "{open}");
        }
        for closed in [
            "create trigger t after insert on x begin select 1; end;",
            "Create Temporary Trigger t after insert on x begin select 1; End ;",
            "CREATE TABLE trigger(a);",
            "CREATE TEMP TABLE trigger(a);",
            "CREATE TEMP TEMP TRIGGER;",
            "CREATE UNIQUE INDEX trigger ON t(a);",
            "CREATE TEMPX TRIGGER t;",
            "SELECT create, trigger FROM t;",
            "CREATE /* TEMP */ VIEW trigger AS SELECT 1;",
        ] {
            assert!(statement_complete(closed), "{closed}");
            assert!(statement_complete_keeping_words(closed), "{closed}");
        }
    }

    #[test]
    fn test_pending_input_scan_calls_a_statement_lone_only_where_the_reader_returns_it_whole() {
        // Every sequence of up to five of these pieces, joined by spaces:
        // the four verbs, look-alikes, the semicolon, strings that hide a
        // semicolon, a quote or a comment opener, a quoted name, comments,
        // and a word that is not ASCII.
        const PIECES: [&str; 15] = [
            "SELECT", "insert", "Update", "DELETE", "selectx", "x1", "create", ";", "'a;b'",
            "'a--b'", "'a''b'", "\"q\"", "-- c\n", "/* c */", "\u{e9}",
        ];
        let mut called_lone = 0_u32;
        let mut compared = 0_u32;
        visit_sequences(&PIECES, " ", 5, |text, _| {
            let scan = scan_pending_input(text);
            assert_eq!(
                scan.complete,
                statement_complete_keeping_words(text),
                "{text:?}"
            );
            compared += 1;
            if scan.lone_plain_statement {
                // The read loop hands the trimmed text to the engine as
                // the statement; the reader must name that same slice.
                let trimmed = text.trim();
                assert!(!trimmed.contains('"'), "{text:?}");
                assert_eq!(lone_plain_statement(trimmed), Some(trimmed), "{text:?}");
                called_lone += 1;
            }
        });
        assert_eq!(compared, 15 + 225 + 3_375 + 50_625 + 759_375);
        assert!(called_lone > 4_000, "{called_lone}");

        for lone in [
            "SELECT 1;",
            " insert into t values (1, 'a;b');\n",
            "UPDATE t SET a = 'x''y' WHERE id = 1 ;",
            "delete from t;",
            "select '\u{e9}', a - -1, b / 2 * 3 from t;",
        ] {
            assert!(scan_pending_input(lone).lone_plain_statement, "{lone:?}");
            let trimmed = lone.trim();
            assert_eq!(lone_plain_statement(trimmed), Some(trimmed), "{lone:?}");
        }
        // Complete or not, none of these may be called lone: a second
        // statement, anything that is not plain text and single-quoted
        // strings, and a first word that only starts like a verb.
        for other in [
            "SELECT 1",
            "SELECT 1; SELECT 2;",
            "SELECT 1; -- done",
            "-- first\nSELECT 1;",
            "SELECT /* c */ 1;",
            "SELECT \"a\" FROM t;",
            "SELECT [a] FROM t;",
            "SELECT `a` FROM t;",
            "SELECT 'a--b';",
            "SELECT '/*';",
            "SELECT 'x\"y';",
            "SELECT 'x`y';",
            "SELECT 'x[y';",
            "select\u{e9} 1;",
            "(SELECT 1);",
            "\u{a0}SELECT 1;",
            "CREATE TABLE t(a);",
            "CREATE TRIGGER tr AFTER INSERT ON t BEGIN SELECT 1; END;",
            "SELECT 'unterminated;",
        ] {
            assert!(!scan_pending_input(other).lone_plain_statement, "{other:?}");
        }
    }

    #[test]
    fn test_lone_plain_statement_scan_agrees_with_the_state_scan_wherever_it_answers() {
        // Every sequence of up to five of these pieces joined by a space, and
        // of up to four joined by nothing: verbs and a word, the bytes the
        // quick scan refuses or must see in pairs (`-`, `/`, `*`, quotes,
        // brackets), strings holding them, semicolons, a comment and a byte
        // that is not ASCII.
        const PIECES: [&str; 16] = [
            "INSERT", "select", "x1", ";", "'a;b'", "'p-1-2'", "'a--b'", "'a''b'", "-", "/", "*",
            "'", "\"q\"", "[a]", "-- c\n", "\u{e9}",
        ];
        let mut answered = 0_u32;
        for (joiner, longest, count) in [(" ", 5, 1_118_480), ("", 4, 69_904)] {
            let mut compared = 0_u32;
            visit_sequences(&PIECES, joiner, longest, |text, _| {
                let full = scan_pending_input_by_states(text);
                if let Some(quick) = lone_plain_statement_scan(text.as_bytes()) {
                    assert_eq!(quick, full, "{text:?}");
                    answered += 1;
                }
                assert_eq!(scan_pending_input(text), full, "{text:?}");
                compared += 1;
            });
            assert_eq!(compared, count, "joiner {joiner:?}");
        }
        assert!(answered > 1_000, "{answered}");

        // The lines the scorecard's statement rows feed the shell are read by
        // the quick scan.
        for line in [
            "INSERT INTO e(w,s) VALUES(7,'p-7-3');",
            "INSERT INTO e(w,s) VALUES(42,'payload-42');",
            " select * from t where id = -5 / 2 ; \r\n",
            "UPDATE t SET a = 'x''y;' WHERE id = 1;",
        ] {
            assert_eq!(
                lone_plain_statement_scan(line.as_bytes()),
                Some(scan_pending_input_by_states(line)),
                "{line:?}"
            );
        }
        // What a quick scan that read past strings, comments or a second
        // statement would call lone: each is left to the state scan.
        for other in [
            "SELECT 'a--b';",
            "SELECT '/*';",
            "SELECT 1 -- c\n;",
            "SELECT 1; SELECT 2;",
            "SELECT 1; CREATE TRIGGER t AFTER INSERT ON x BEGIN SELECT 1;",
            "SELECT 'unterminated;",
            "SELECT 1;'",
            "SELECT 1; \u{e9}",
            "SELECT [a];",
            "selectx 1;",
            "select\u{e9} 1;",
            "SELECT 1",
        ] {
            assert_eq!(
                lone_plain_statement_scan(other.as_bytes()),
                None,
                "{other:?}"
            );
        }
    }

    #[test]
    fn test_format_row_joins_with_pipes() {
        asupersync::test_utils::run_test(|| async {
            let mut input = Cursor::new(Vec::<u8>::new());
            let mut out = Vec::new();
            let mut err = Vec::new();
            let args = vec![
                OsString::from("fsqlite"),
                OsString::from("-c"),
                OsString::from("SELECT 1, 'x';"),
            ];
            let exit_code = run(args, &mut input, &mut out, &mut err).await;
            assert_eq!(exit_code, 0);

            let stdout = String::from_utf8(out).expect("output should be utf-8");
            // sqlite3 list mode: bare `|` separator, unquoted text (bd-zy4es).
            assert!(
                stdout.contains("1|x"),
                "expected rendered row in output, got: {stdout}",
            );
        });
    }

    #[test]
    fn test_version_flag_prints_binary_version_without_opening_database() {
        asupersync::test_utils::run_test(|| async {
            let mut input = Cursor::new(Vec::<u8>::new());
            let mut out = Vec::new();
            let mut err = Vec::new();
            let args = vec![OsString::from("fsqlite"), OsString::from("--version")];

            let exit_code =
                run_with_shell_options(args, &mut input, &mut out, &mut err, ShellOptions::batch())
                    .await;
            assert_eq!(exit_code, 0);
            assert!(err.is_empty(), "unexpected stderr: {:?}", err);

            let stdout = String::from_utf8(out).expect("stdout should be utf-8");
            assert_eq!(
                stdout.trim(),
                format!("fsqlite {}", env!("CARGO_PKG_VERSION"))
            );
        });
    }

    /// GH#507: the shell runs on its own stack, whatever stack its caller has.
    ///
    /// fsqlite-core moves a SELECT to a freshly mapped 8 MiB segment when its
    /// stack probe reports less than 1 MiB left. A main thread can be that
    /// short: a Windows one has 1 MiB, and a static musl one used to report
    /// only a few hundred KiB, so on the Linux release binary every statement
    /// paid an mmap, an mprotect and a munmap. A caller thread created with
    /// 256 KiB stands in for such a main thread.
    ///
    /// The check runs in a child process with `RUST_MIN_STACK` at 512 KiB.
    /// This workspace's cargo config gives every test thread 8 MiB, so in the
    /// test process itself a shell thread spawned without its explicit size
    /// would get the full 8 MiB anyway and pass. A release binary has no such
    /// variable, and there a thread without an explicit size gets 2 MiB.
    #[test]
    fn test_shell_thread_has_its_own_stack_whatever_the_caller_has() {
        const CHILD_ENV: &str = "FSQLITE_CLI_SHELL_STACK_CHILD";
        const CHILD_DONE: &str = "shell thread stack check passed";
        if std::env::var_os(CHILD_ENV).is_none() {
            let test_name = concat!(
                module_path!(),
                "::test_shell_thread_has_its_own_stack_whatever_the_caller_has"
            )
            .split_once("::")
            .expect("module path starts with the crate name")
            .1;
            let output = std::process::Command::new(
                std::env::current_exe().expect("this test binary's path"),
            )
            .args([test_name, "--exact", "--nocapture", "--test-threads=1"])
            .env(CHILD_ENV, "1")
            .env("RUST_MIN_STACK", (512 * 1024).to_string())
            .output()
            .expect("run the check in a child process");
            let stdout = String::from_utf8_lossy(&output.stdout);
            let stderr = String::from_utf8_lossy(&output.stderr);
            assert!(
                output.status.success() && stdout.contains(CHILD_DONE),
                "the child check failed ({:?})\nstdout:\n{stdout}\nstderr:\n{stderr}",
                output.status
            );
            return;
        }
        let remaining = std::thread::Builder::new()
            .stack_size(256 * 1024)
            .spawn(|| super::run_on_shell_thread(fsqlite_core::native_stack::remaining))
            .expect("spawn a caller thread with a short stack")
            .join()
            .expect("caller thread");
        #[cfg(target_os = "linux")]
        {
            let remaining = remaining.expect("the shell thread's stack bounds are known on Linux");
            assert!(
                remaining >= super::SHELL_THREAD_STACK_BYTES / 2,
                "the shell ran with {remaining} bytes of stack left, under half of the \
                 {} it is meant to have",
                super::SHELL_THREAD_STACK_BYTES
            );
        }
        #[cfg(not(target_os = "linux"))]
        let _ = remaining;
        println!("{CHILD_DONE}");
    }

    /// The shell's runtime starts with small tables and a 64-event trace
    /// ring, so a one-statement invocation does not first-touch the default
    /// 4,096-event ring and tables; the tables still grow past their initial
    /// sizes, so more concurrent tasks than the 16-slot task table all run.
    #[test]
    fn test_shell_runtime_starts_small_and_grows() {
        let runtime = super::shell_runtime_builder()
            .build()
            .expect("shell runtime");
        assert_eq!(runtime.trace_buffer_capacity(), 64);
        let handles: Vec<_> = (0..64_u32)
            .map(|value| {
                runtime
                    .handle()
                    .try_spawn(async move { value * 2 })
                    .expect("a task beyond the initial table size must spawn")
            })
            .collect();
        let total: u32 = handles
            .into_iter()
            .map(|handle| runtime.block_on(handle))
            .sum();
        assert_eq!(total, (0..64_u32).map(|value| value * 2).sum::<u32>());
    }

    #[test]
    fn test_shell_runtime_generates_wal_fec_before_exit() {
        let runtime = super::shell_runtime_builder()
            .build()
            .expect("shell runtime");
        let dir = tempfile::tempdir().expect("tempdir");
        let db = dir.path().join("shell-fec.db");
        let mut input = Cursor::new(Vec::<u8>::new());
        let mut out = Vec::new();
        let mut err = Vec::new();
        let args = vec![
            OsString::from("fsqlite"),
            db.clone().into_os_string(),
            OsString::from("-c"),
            // bd-71vt5 (owner decision 2026-11-17): generation is opt-in.
            OsString::from(
                "PRAGMA journal_mode = WAL; PRAGMA synchronous = FULL; \
                 PRAGMA wal_autocheckpoint = 0; PRAGMA raptorq_repair_symbols = 2; \
                 CREATE TABLE t(value INTEGER); INSERT INTO t VALUES (42); \
                 SELECT value FROM t;",
            ),
        ];
        let exit_code = runtime.block_on(run_with_shell_options(
            args,
            &mut input,
            &mut out,
            &mut err,
            ShellOptions::batch(),
        ));
        assert_eq!(exit_code, 0, "{}", String::from_utf8_lossy(&err));
        assert!(err.is_empty(), "{}", String::from_utf8_lossy(&err));
        assert!(
            String::from_utf8_lossy(&out)
                .lines()
                .any(|line| line == "42")
        );

        // The opt-in writes only a configuration header (FSQLWFCP), so a
        // group marker proves this is generated repair data. The shell's
        // awaited close drains the worker before returning here.
        let sidecar = fs::read(dir.path().join("shell-fec.db-wal-fec"))
            .expect("the shipped shell runtime must generate WAL repair symbols once opted in");
        assert!(sidecar.windows(8).any(|bytes| bytes == b"FSQLWFEC"));
        let stock = rusqlite::Connection::open(&db).expect("stock SQLite open");
        assert_eq!(
            stock
                .query_row("SELECT value FROM t", [], |row| row.get::<_, i64>(0))
                .expect("stock SQLite query"),
            42,
        );
    }

    /// bd-71vt5 (owner decision 2026-11-17): a default database written by
    /// the shell at `synchronous = FULL` generates no repair symbols: no
    /// `-wal-fec`, no `-wal-fec.lock`, though the shell's runtime could run
    /// the worker.
    #[test]
    fn test_shell_default_database_writes_no_wal_fec() {
        let runtime = super::shell_runtime_builder()
            .build()
            .expect("shell runtime");
        let dir = tempfile::tempdir().expect("tempdir");
        let db = dir.path().join("shell-default.db");
        let mut input = Cursor::new(Vec::<u8>::new());
        let mut out = Vec::new();
        let mut err = Vec::new();
        let args = vec![
            OsString::from("fsqlite"),
            db.clone().into_os_string(),
            OsString::from("-c"),
            OsString::from(
                "PRAGMA journal_mode = WAL; PRAGMA synchronous = FULL; \
                 PRAGMA wal_autocheckpoint = 0; \
                 CREATE TABLE t(value INTEGER); INSERT INTO t VALUES (42); \
                 SELECT value FROM t;",
            ),
        ];
        let exit_code = runtime.block_on(run_with_shell_options(
            args,
            &mut input,
            &mut out,
            &mut err,
            ShellOptions::batch(),
        ));
        assert_eq!(exit_code, 0, "{}", String::from_utf8_lossy(&err));
        assert!(
            String::from_utf8_lossy(&out)
                .lines()
                .any(|line| line == "42")
        );
        // test_shell_runtime_generates_wal_fec_before_exit is the positive
        // control: the same script on the same runtime, opted in, writes one.
        assert!(!dir.path().join("shell-default.db-wal-fec").exists());
        assert!(!dir.path().join("shell-default.db-wal-fec.lock").exists());
    }

    #[test]
    fn test_file_backed_database_roundtrip() {
        // bd-slgya regression guard: the workspace `fsqlite` dep is
        // `default-features = false`, so a dropped facade feature silently
        // compiles out the file-backed pager and every file-DB open fails at
        // runtime — :memory: coverage cannot catch it, and the v0.3.8 release
        // binaries shipped exactly that defect. Solo `-p fsqlite-cli` builds
        // (= the dsr release build) exercise the file path only through this
        // test.
        asupersync::test_utils::run_test(|| async {
            let dir = tempfile::tempdir().expect("tempdir");
            let db_path = dir.path().join("roundtrip.db");
            let db_arg = db_path.to_string_lossy().into_owned();

            let mut input = Cursor::new(Vec::<u8>::new());
            let mut out = Vec::new();
            let mut err = Vec::new();
            let args = vec![
                OsString::from("fsqlite"),
                OsString::from(&db_arg),
                OsString::from("-c"),
                OsString::from(
                    "CREATE TABLE t(x INTEGER); INSERT INTO t VALUES(42); SELECT x FROM t;",
                ),
            ];
            let exit_code =
                run_with_shell_options(args, &mut input, &mut out, &mut err, ShellOptions::batch())
                    .await;
            let stderr = String::from_utf8_lossy(&err).into_owned();
            assert_eq!(exit_code, 0, "file-backed open failed: {stderr}");
            assert!(err.is_empty(), "unexpected stderr: {stderr}");

            let stdout = String::from_utf8(out).expect("output should be utf-8");
            assert!(
                stdout.contains("42"),
                "expected query result, got: {stdout}"
            );
            assert!(db_path.exists(), "database file was not created on disk");
        });
    }

    #[test]
    fn test_repl_quit_command_exits_cleanly() {
        asupersync::test_utils::run_test(|| async {
            let mut input = Cursor::new(b".quit\n".to_vec());
            let mut out = Vec::new();
            let mut err = Vec::new();
            let args = vec![OsString::from("fsqlite")];

            let exit_code = run(args, &mut input, &mut out, &mut err).await;
            assert_eq!(exit_code, 0);
            assert!(err.is_empty(), "unexpected stderr: {:?}", err);
        });
    }

    #[test]
    fn test_repl_executes_statement_then_quits() {
        asupersync::test_utils::run_test(|| async {
            let mut input = Cursor::new(b"SELECT 7;\n.quit\n".to_vec());
            let mut out = Vec::new();
            let mut err = Vec::new();
            let args = vec![OsString::from("fsqlite")];

            let exit_code = run(args, &mut input, &mut out, &mut err).await;
            assert_eq!(exit_code, 0);
            assert!(err.is_empty(), "unexpected stderr: {:?}", err);

            let stdout = String::from_utf8(out).expect("output should be utf-8");
            assert!(stdout.contains('7'), "expected query result in output");
        });
    }

    #[test]
    fn test_batch_mode_suppresses_prompts() {
        asupersync::test_utils::run_test(|| async {
            let mut input = Cursor::new(b"SELECT 7; SELECT 8;\n".to_vec());
            let mut out = Vec::new();
            let mut err = Vec::new();
            let args = vec![OsString::from("fsqlite")];

            let exit_code =
                run_with_shell_options(args, &mut input, &mut out, &mut err, ShellOptions::batch())
                    .await;
            assert_eq!(exit_code, 0);
            assert!(err.is_empty(), "unexpected stderr: {:?}", err);

            let stdout = String::from_utf8(out).expect("output should be utf-8");
            assert_eq!(stdout, "7\n8\n", "both results must be printed in order");
            assert!(
                !stdout.contains("fsqlite> ") && !stdout.contains("   ...> "),
                "batch mode should not render prompts, got: {stdout}",
            );
        });
    }

    #[test]
    fn test_command_mode_statement_batches_preserve_each_result() {
        asupersync::test_utils::run_test(|| async {
            let cases = [
                ("SELECT 1; SELECT 2;", "1\n2\n"),
                ("; /* empty; */ ; -- trailing;", ""),
                (
                    "SELECT 'it''s; fine'; /* ; */ SELECT '雪;'; -- trailing;",
                    "it's; fine\n雪;\n",
                ),
                (
                    "CREATE TABLE t(x); INSERT INTO t VALUES(1); SELECT x FROM t; \
                     UPDATE t SET x = 2; SELECT x FROM t; PRAGMA user_version = 7; \
                     PRAGMA user_version;",
                    "1\n2\n7\n",
                ),
                (
                    "CREATE TABLE t(x); CREATE TABLE audit(x); \
                     CREATE TRIGGER tr AFTER INSERT ON t BEGIN \
                     INSERT INTO audit VALUES(NEW.x); \
                     INSERT INTO audit VALUES('trigger; value'); END; \
                     INSERT INTO t VALUES('first'); SELECT x FROM audit ORDER BY rowid; \
                     SELECT 'last';",
                    "first\ntrigger; value\nlast\n",
                ),
                (
                    ".headers on\nSELECT 1 AS first; SELECT 2 AS second;",
                    "first\n1\nsecond\n2\n",
                ),
            ];
            for (sql, expected) in cases {
                let mut input = Cursor::new(Vec::<u8>::new());
                let mut out = Vec::new();
                let mut err = Vec::new();
                let args = ["fsqlite", "-c", sql].map(OsString::from);
                let exit_code = run(args, &mut input, &mut out, &mut err).await;
                assert_eq!(
                    exit_code,
                    0,
                    "SQL: {sql}; stderr: {}",
                    String::from_utf8_lossy(&err)
                );
                assert!(err.is_empty(), "SQL: {sql}; stderr: {err:?}");
                assert_eq!(out, expected.as_bytes(), "SQL: {sql}");
            }
        });
    }

    #[test]
    fn test_print_dot_command_matches_stock_shell() {
        asupersync::test_utils::run_test(|| async {
            // bd-5heqk. Expected bytes are the stock sqlite3 3.46.1 shell's
            // output for the same script: words joined by one space, quotes
            // grouping and ending words, escapes only inside double quotes,
            // and `.pri`/`.prin` as abbreviations.
            let numbers = (1..=60).map(|n| n.to_string()).collect::<Vec<_>>();
            let script = format!(
                ".print hello\n.print\n.print a b   c\n.print \"a  b\" 'c  d'\n\
                 .print \"tab\\there\" 'no\\tescape'\n.print \"q\\\"uote\" 'it''s'\n\
                 .print \"oct\\101\\60z\" \"bs\\\\x\" \"\\q\"\n.print   lead   trail   \n\
                 .print 'unterminated\n.print \"x\"y z\n.print a\x0bb\nSELECT 1;\n\
                 .pri abbrev\n.prin x\n.print {}\n.print done\n",
                numbers.join(" ")
            );
            let mut input = Cursor::new(script.into_bytes());
            let mut out = Vec::new();
            let mut err = Vec::new();
            let args = vec![OsString::from("fsqlite")];
            let exit_code =
                run_with_shell_options(args, &mut input, &mut out, &mut err, ShellOptions::batch())
                    .await;
            assert_eq!(exit_code, 0, "stderr: {}", String::from_utf8_lossy(&err));
            assert!(err.is_empty(), "stderr: {}", String::from_utf8_lossy(&err));
            let expected = format!(
                "hello\n\na b c\na  b c  d\ntab\there no\\tescape\nq\"uote it s\n\
                 octA0z bs\\x q\nlead trail\nunterminated\nx y z\na b\n1\nabbrev\nx\n{}\ndone\n",
                numbers[..50].join(" ")
            );
            assert_eq!(
                String::from_utf8_lossy(&out),
                expected,
                "`.print` output differs from the stock shell"
            );
        });
    }

    /// bd-w4pr1.40: `.timeout WORD` then `PRAGMA busy_timeout` gives what the
    /// stock 3.54.1 shell gives (`/data/tmp/fsq_work/stock354/sqlite3`,
    /// 2026-12-24): its `integerValue`, then C's `(int)`, 0 or less as 0.
    const STOCK_TIMEOUT_VALUES: [(&str, i64); 37] = [
        ("300", 300),
        ("", 0),
        ("abc", 0),
        ("-5", 0),
        ("1K", 1_000),
        ("1KiB", 1_024),
        ("1kib", 1_024),
        ("2M", 2_000_000),
        ("2g", 2_000_000_000),
        ("3G", 0),
        ("+7", 7),
        ("007", 7),
        ("0x10", 16),
        ("0xFfF", 4_095),
        ("0X10", 0),
        ("0x", 0),
        ("-", 0),
        ("-0x10", 0),
        ("0x1G", 1_000_000_000),
        ("0x7fffffff", 2_147_483_647),
        ("0xffffffff", 0),
        ("0x8000000000000000", 0),
        ("0x1000000000000012C", 0),
        ("5abc", 5),
        ("1.5", 1),
        ("1MiBx", 1),
        ("1 K", 1),
        ("300 400", 300),
        ("'300'", 300),
        ("\"2K\"", 2_000),
        ("4294967596", 300),
        ("-4294967000", 296),
        ("-4294967000K", 296_000),
        ("18446744073709551916", 0),
        ("99999999999999999999", 0),
        ("9223372036854775807", 0),
        ("9223372036854775807K", 0),
    ];

    async fn busy_timeout_after(script: &str) -> (i32, String, String) {
        let mut input = Cursor::new(format!("{script}PRAGMA busy_timeout;\n").into_bytes());
        let mut out = Vec::new();
        let mut err = Vec::new();
        let exit_code = run_with_shell_options(
            vec![OsString::from("fsqlite")],
            &mut input,
            &mut out,
            &mut err,
            ShellOptions::batch(),
        )
        .await;
        (
            exit_code,
            String::from_utf8(out).expect("utf8 stdout"),
            String::from_utf8(err).expect("utf8 stderr"),
        )
    }

    #[test]
    fn test_timeout_dot_command_reads_its_number_as_the_stock_shell_does() {
        asupersync::test_utils::run_test(|| async {
            for (word, expected) in STOCK_TIMEOUT_VALUES {
                // A large timeout first, so a word that is not applied shows.
                let script = format!(".timeout 77777\n.timeout {word}\n");
                let (exit_code, out, err) = busy_timeout_after(&script).await;
                assert_eq!(exit_code, 0, ".timeout {word}: stderr {err}");
                assert!(err.is_empty(), ".timeout {word}: stderr {err}");
                assert_eq!(out, format!("{expected}\n"), ".timeout {word}");
            }
            if let Some((major, minor, version)) = system_sqlite3_version() {
                if (major, minor) >= (3, 54) {
                    for (word, expected) in STOCK_TIMEOUT_VALUES {
                        let script =
                            format!(".timeout 77777\n.timeout {word}\nPRAGMA busy_timeout;\n");
                        assert_eq!(
                            String::from_utf8(system_sqlite3_stdout(script.as_bytes())).unwrap(),
                            format!("{expected}\n"),
                            "system sqlite3 {version}: .timeout {word}"
                        );
                    }
                    eprintln!("event=timeout_values_stock_verified sqlite={version}");
                } else {
                    eprintln!("SKIP: system sqlite3 {version} predates 3.54; values not compared");
                }
            }
            // The number parser itself, where C's `(int)` hides the result.
            for (word, expected) in [
                ("9223372036854775807", i64::MAX),
                ("9223372036854775808", i64::MAX),
                ("-9223372036854775807", -i64::MAX),
                ("-9223372036854775808", i64::MIN),
                ("0xffffffffffffffff", -1),
                ("0x10000000000000000", i64::MAX),
                ("-0x8000000000000000", i64::MIN),
                ("9223372036854775807K", i64::MAX),
                ("-9223372036854775807K", i64::MIN),
                ("8GiB", 8 << 30),
            ] {
                assert_eq!(
                    super::shell_integer_value(word.as_bytes()),
                    expected,
                    "{word}"
                );
            }
        });
    }

    #[test]
    fn test_timeout_dot_command_names_and_its_negatives() {
        asupersync::test_utils::run_test(|| async {
            // Any prefix of `timeout` from five letters names it, as in stock.
            for name in [".timeo", ".timeou", ".timeout"] {
                let (exit_code, out, err) = busy_timeout_after(&format!("{name} 300\n")).await;
                assert_eq!(
                    (exit_code, out.as_str(), err.as_str()),
                    (0, "300\n", ""),
                    "{name}"
                );
            }
            // Negative: a longer word, a shorter one or another case is an
            // unknown command; it fails and leaves the timeout alone.
            for name in [".timeoutx", ".time", ".TIMEOUT"] {
                let (exit_code, out, err) =
                    busy_timeout_after(&format!(".timeout 700\n{name} 300\n")).await;
                assert_eq!(exit_code, 1, "{name}: stdout {out}");
                assert!(err.contains("unknown dot command"), "{name}: stderr {err}");
                assert_eq!(out, "700\n", "{name}");
            }
            // `.timer` is still its own command.
            let (exit_code, _, err) = busy_timeout_after(".timer on\n.timer off\n").await;
            assert_eq!((exit_code, err.as_str()), (0, ""));
            let mut help = Vec::new();
            super::write_repl_help(&mut help).unwrap();
            let help = String::from_utf8(help).unwrap();
            assert!(help.contains("\n.timeout MS "), "{help}");
            assert!(help.contains("\n.print STRING... "), "{help}");
        });
    }

    #[test]
    fn test_timer_dot_command_reports_run_time_per_statement() {
        asupersync::test_utils::run_test(|| async {
            // GH#418 asked for `.timer`; mirror the stock shell's line.
            let mut input = Cursor::new(
                b".timer on\nSELECT 1;\nSELECT 2; SELECT 3;\n.timer off\nSELECT 4;\n".to_vec(),
            );
            let mut out = Vec::new();
            let mut err = Vec::new();
            let args = vec![OsString::from("fsqlite")];
            let exit_code =
                run_with_shell_options(args, &mut input, &mut out, &mut err, ShellOptions::batch())
                    .await;
            assert_eq!(exit_code, 0, "stderr: {}", String::from_utf8_lossy(&err));
            assert!(err.is_empty(), "stderr: {err:?}");
            let out = String::from_utf8(out).expect("utf8 stdout");
            let lines: Vec<&str> = out.lines().collect();
            let is_run_time = |line: &str| {
                let Some(rest) = line.strip_prefix("Run Time: real ") else {
                    return false;
                };
                let mut fields = rest.split_whitespace();
                let real_ok = fields.next().is_some_and(|v| v.parse::<f64>().is_ok());
                // user/sys are present wherever getrusage exists; either way
                // the fields must pair up as `user N sys N`.
                let cpu_ok = match (fields.next(), fields.next(), fields.next(), fields.next()) {
                    (None, ..) => true,
                    (Some("user"), Some(u), Some("sys"), Some(sy)) => {
                        u.parse::<f64>().is_ok() && sy.parse::<f64>().is_ok()
                    }
                    _ => false,
                };
                real_ok && cpu_ok && fields.next().is_none()
            };
            // One timing line per statement while on; none after `.timer off`.
            assert_eq!(lines.len(), 7, "unexpected shell output: {out:?}");
            assert_eq!(lines[0], "1");
            assert!(is_run_time(lines[1]), "line 2: {:?}", lines[1]);
            assert_eq!(lines[2], "2");
            assert!(is_run_time(lines[3]), "line 4: {:?}", lines[3]);
            assert_eq!(lines[4], "3");
            assert!(is_run_time(lines[5]), "line 6: {:?}", lines[5]);
            assert_eq!(lines[6], "4");

            // Missing or unknown argument is an error, not a silent no-op.
            for script in [".timer\n", ".timer maybe\n"] {
                let mut input = Cursor::new(script.as_bytes().to_vec());
                let mut out = Vec::new();
                let mut err = Vec::new();
                let args = vec![OsString::from("fsqlite")];
                let exit_code = run_with_shell_options(
                    args,
                    &mut input,
                    &mut out,
                    &mut err,
                    ShellOptions::batch(),
                )
                .await;
                assert_eq!(
                    exit_code, 1,
                    "batch mode fails on a bad dot command: {script:?}"
                );
                let err = String::from_utf8_lossy(&err);
                assert!(
                    err.starts_with("error: .timer "),
                    "script {script:?}: {err:?}"
                );
                assert!(out.is_empty(), "script {script:?}: {out:?}");
            }
        });
    }

    #[test]
    fn test_command_mode_batch_error_keeps_prior_output_and_commits() {
        asupersync::test_utils::run_test(|| async {
            for failure in ["SELEC 2", "SELECT * FROM missing_table"] {
                let dir = tempfile::tempdir().expect("tempdir");
                let db_path = dir.path().join("batch_error.db");
                let sql = format!(
                    "CREATE TABLE t(x); INSERT INTO t VALUES(1); SELECT x FROM t; \
                     {failure}; INSERT INTO t VALUES(3); SELECT 99;"
                );
                let mut input = Cursor::new(Vec::<u8>::new());
                let mut out = Vec::new();
                let mut err = Vec::new();
                let args = [
                    OsString::from("fsqlite"),
                    db_path.as_os_str().to_owned(),
                    OsString::from("-c"),
                    OsString::from(&sql),
                ];
                let exit_code = run(args, &mut input, &mut out, &mut err).await;
                assert_eq!(exit_code, 1, "SQL: {sql}");
                assert_eq!(out, b"1\n", "earlier result must survive: {sql}");
                assert!(
                    String::from_utf8_lossy(&err).contains("error:"),
                    "failure must be reported: {err:?}"
                );
                let stock = rusqlite::Connection::open_with_flags(
                    &db_path,
                    rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
                )
                .expect("stock opens the closed CLI database");
                let rows: Vec<i64> = stock
                    .prepare("SELECT x FROM t ORDER BY rowid")
                    .expect("earlier CREATE TABLE must survive")
                    .query_map([], |row| row.get(0))
                    .expect("read committed rows")
                    .collect::<rusqlite::Result<_>>()
                    .expect("collect committed rows");
                assert_eq!(rows, [1], "stop before the later INSERT: {sql}");
            }
        });
    }

    #[test]
    fn test_command_mode_batch_preserves_engine_parse_diagnostics() {
        asupersync::test_utils::run_test(|| async {
            for (failure, expected_error) in [
                ("SELEC 2;", "error: near \"SELEC\": syntax error\n"),
                (
                    "SELECT sum(x) OVER (ROWS 1 FOLLOWING) FROM (SELECT 1 AS x);",
                    "error: unsupported frame specification\n",
                ),
                (
                    "SELECT sum(x) OVER (ROWS UNBOUNDED FOLLOWING) FROM (SELECT 1 AS x);",
                    "error: near \"FOLLOWING\": syntax error\n",
                ),
            ] {
                let sql = format!("SELECT '雪'; {failure}");
                let args = ["fsqlite", "-c", &sql].map(OsString::from);
                let mut input = Cursor::new(Vec::<u8>::new());
                let mut out = Vec::new();
                let mut err = Vec::new();
                assert_eq!(run(args, &mut input, &mut out, &mut err).await, 1);
                assert_eq!(out, "雪\n".as_bytes());
                assert_eq!(err, expected_error.as_bytes(), "SQL: {sql}");
            }
        });
    }

    #[test]
    fn test_command_mode_sql_error_returns_failure_exit_code() {
        asupersync::test_utils::run_test(|| async {
            let mut input = Cursor::new(Vec::<u8>::new());
            let mut out = Vec::new();
            let mut err = Vec::new();
            let args = vec![
                OsString::from("fsqlite"),
                OsString::from("-c"),
                OsString::from("SELECT * FROM missing_table;"),
            ];

            let exit_code = run(args, &mut input, &mut out, &mut err).await;
            assert_eq!(exit_code, 1);
            let stderr = String::from_utf8(err).expect("stderr should be utf-8");
            assert!(
                stderr.contains("missing_table") || stderr.contains("no such table"),
                "expected SQL failure in stderr, got: {stderr}",
            );
        });
    }

    #[test]
    fn test_batch_mode_read_error_returns_failure_exit_code() {
        asupersync::test_utils::run_test(|| async {
            let mut input = Cursor::new(b".read /definitely/missing/path.sql\n".to_vec());
            let mut out = Vec::new();
            let mut err = Vec::new();
            let args = vec![OsString::from("fsqlite")];

            let exit_code =
                run_with_shell_options(args, &mut input, &mut out, &mut err, ShellOptions::batch())
                    .await;
            assert_eq!(exit_code, 1);
            let stderr = String::from_utf8(err).expect("stderr should be utf-8");
            assert!(
                stderr.contains("error:"),
                "expected .read failure in stderr, got: {stderr}",
            );
        });
    }

    #[test]
    fn test_repl_read_line_interrupted_keeps_shell_running() {
        asupersync::test_utils::run_test(|| async {
            let mut input = InterruptOnceBufRead::new(b".quit\n".to_vec());
            let mut out = Vec::new();
            let mut err = Vec::new();
            let args = vec![OsString::from("fsqlite")];

            let exit_code = run(args, &mut input, &mut out, &mut err).await;
            assert_eq!(exit_code, 0);
            assert!(err.is_empty(), "unexpected stderr: {:?}", err);
        });
    }

    #[test]
    fn test_repl_read_command_executes_sql_from_file() {
        asupersync::test_utils::run_test(|| async {
            let now = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .expect("clock should be after UNIX_EPOCH");
            let file_name = format!(
                "fsqlite_cli_read_{}_{}.sql",
                std::process::id(),
                now.as_nanos()
            );
            let path = std::env::temp_dir().join(file_name);

            fs::write(&path, "SELECT 42;\n").expect("temp SQL file should be writable");

            let input_script = format!(".read {}\n.quit\n", path.display());
            let mut input = Cursor::new(input_script.into_bytes());
            let mut out = Vec::new();
            let mut err = Vec::new();
            let args = vec![OsString::from("fsqlite")];

            let exit_code = run(args, &mut input, &mut out, &mut err).await;
            let _ = fs::remove_file(&path);

            assert_eq!(exit_code, 0);
            assert!(err.is_empty(), "unexpected stderr: {:?}", err);

            let stdout = String::from_utf8(out).expect("output should be utf-8");
            assert!(
                stdout.contains("42"),
                "expected .read query output in stdout"
            );
        });
    }

    #[test]
    fn test_repl_read_command_requires_path() {
        asupersync::test_utils::run_test(|| async {
            let mut input = Cursor::new(b".read\n.quit\n".to_vec());
            let mut out = Vec::new();
            let mut err = Vec::new();
            let args = vec![OsString::from("fsqlite")];

            let exit_code = run(args, &mut input, &mut out, &mut err).await;
            assert_eq!(exit_code, 0);

            let stderr = String::from_utf8(err).expect("stderr should be utf-8");
            assert!(
                stderr.contains(".read requires a file path"),
                "expected .read path error in stderr",
            );
        });
    }

    #[test]
    fn test_init_file_executes_before_command_mode() {
        asupersync::test_utils::run_test(|| async {
            let path = unique_temp_path("fsqlite_cli_init", "sql");
            fs::write(
                &path,
                "CREATE TABLE seeded(id INTEGER PRIMARY KEY);\nINSERT INTO seeded VALUES(1);\n",
            )
            .expect("startup SQL file should be writable");

            let mut input = Cursor::new(Vec::<u8>::new());
            let mut out = Vec::new();
            let mut err = Vec::new();
            let args = vec![
                OsString::from("fsqlite"),
                OsString::from("--init"),
                path.as_os_str().to_os_string(),
                OsString::from("-c"),
                OsString::from("SELECT COUNT(*) AS n FROM seeded;"),
            ];

            let exit_code = run(args, &mut input, &mut out, &mut err).await;
            let _ = fs::remove_file(&path);

            assert_eq!(exit_code, 0);
            assert!(err.is_empty(), "unexpected stderr: {:?}", err);
            let stdout = String::from_utf8(out).expect("stdout should be utf-8");
            assert!(
                stdout.contains('1'),
                "expected startup script side effects in command mode, got: {stdout}",
            );
        });
    }

    #[test]
    fn test_repl_open_command_switches_database() {
        asupersync::test_utils::run_test(|| async {
            let path = unique_temp_path("fsqlite_cli_open", "db");
            let input_script = format!(
                "CREATE TABLE before_open(id INTEGER);\n.open {}\nSELECT COUNT(*) FROM sqlite_schema WHERE type = 'table' AND name = 'before_open';\n.quit\n",
                path.display()
            );
            let mut input = Cursor::new(input_script.into_bytes());
            let mut out = Vec::new();
            let mut err = Vec::new();
            let args = vec![OsString::from("fsqlite")];

            let exit_code = run(args, &mut input, &mut out, &mut err).await;
            let _ = fs::remove_file(&path);

            assert_eq!(exit_code, 0);
            assert!(err.is_empty(), "unexpected stderr: {:?}", err);

            let stdout = String::from_utf8(out).expect("output should be utf-8");
            assert!(
                stdout.contains('0'),
                "expected .open to switch to a fresh database, got: {stdout}",
            );
        });
    }

    /// bd-aturi: as in SQLite's shell, `file:` names are URIs.
    #[test]
    fn test_database_names_can_be_uris() {
        asupersync::test_utils::run_test(|| async {
            let folder = tempfile::tempdir().expect("tempdir");
            let uri = |name: &str| format!("file:{}/{name}", folder.path().display());
            let script = format!(
                "CREATE TABLE t(a);\nINSERT INTO t VALUES (7);\n\
                 ATTACH '{}' AS two;\nCREATE TABLE two.u(a);\n\
                 .open {}?mode=ro\nSELECT 'row ' || a FROM t;\nINSERT INTO t VALUES (8);\n",
                uri("t%77o.db"),
                uri("one.db"),
            );
            let mut input = Cursor::new(script.into_bytes());
            let mut out = Vec::new();
            let mut err = Vec::new();
            let args = vec![OsString::from("fsqlite"), OsString::from(uri("one.db"))];

            run(args, &mut input, &mut out, &mut err).await;

            let (out, err) = (String::from_utf8_lossy(&out), String::from_utf8_lossy(&err));
            assert!(out.contains("row 7"), "{out}\n{err}");
            assert_eq!(err.lines().count(), 1, "{err}");
            assert!(
                err.contains("attempt to write a readonly database"),
                "{err}"
            );
            for name in ["one.db", "two.db"] {
                assert!(folder.path().join(name).is_file(), "{name}");
            }
        });
    }

    #[test]
    fn test_tables_command_lists_tables_and_views() {
        asupersync::test_utils::run_test(|| async {
            let mut input = Cursor::new(
                b"CREATE TABLE widgets(id INTEGER PRIMARY KEY);\n\
CREATE VIEW widget_names AS SELECT id FROM widgets;\n\
.tables\n\
.quit\n"
                    .to_vec(),
            );
            let mut out = Vec::new();
            let mut err = Vec::new();
            let args = vec![OsString::from("fsqlite")];

            let exit_code = run(args, &mut input, &mut out, &mut err).await;

            assert_eq!(exit_code, 0);
            assert!(err.is_empty(), "unexpected stderr: {:?}", err);
            let stdout = String::from_utf8(out).expect("stdout should be utf-8");
            assert!(
                stdout.contains("widget_names") && stdout.contains("widgets"),
                "expected .tables output to include tables and views, got: {stdout}",
            );
        });
    }

    #[test]
    fn test_mode_and_header_commands_affect_query_rendering() {
        asupersync::test_utils::run_test(|| async {
            let mut input = Cursor::new(
                b".mode column\n\
.header on\n\
SELECT 1 AS one, 'x' AS two;\n\
.quit\n"
                    .to_vec(),
            );
            let mut out = Vec::new();
            let mut err = Vec::new();
            let args = vec![OsString::from("fsqlite")];

            let exit_code = run(args, &mut input, &mut out, &mut err).await;

            assert_eq!(exit_code, 0);
            assert!(err.is_empty(), "unexpected stderr: {:?}", err);
            let stdout = String::from_utf8(out).expect("stdout should be utf-8");
            assert!(
                stdout.contains("one") && stdout.contains("two"),
                "expected headers in column mode output, got: {stdout}",
            );
            // sqlite3 column mode prints text bare (`x`, not `'x'`), each
            // cell padded to its header width: `1    x  ` (bd-zy4es).
            assert!(
                stdout.contains("1    x"),
                "expected row data in column mode output, got: {stdout}",
            );
            assert!(
                !stdout.contains("'x'"),
                "column mode must not SQL-quote text, got: {stdout}",
            );
        });
    }

    #[test]
    fn test_mode_csv_uses_raw_text_and_header_row() {
        asupersync::test_utils::run_test(|| async {
            let mut input = Cursor::new(
                b".mode csv\n\
.header on\n\
SELECT 1 AS one, 'two,three' AS two;\n\
.quit\n"
                    .to_vec(),
            );
            let mut out = Vec::new();
            let mut err = Vec::new();
            let args = vec![OsString::from("fsqlite")];

            let exit_code = run(args, &mut input, &mut out, &mut err).await;

            assert_eq!(exit_code, 0);
            assert!(err.is_empty(), "unexpected stderr: {:?}", err);
            let stdout = String::from_utf8(out).expect("stdout should be utf-8");
            assert!(
                stdout.contains("one,two"),
                "expected CSV header row, got: {stdout}",
            );
            assert!(
                stdout.contains("1,\"two,three\""),
                "expected CSV value escaping without SQL quotes, got: {stdout}",
            );
        });
    }

    async fn assert_display_script_matches_stock(script: &str, expected: &[u8]) {
        let mut input = Cursor::new(script.as_bytes());
        let mut out = Vec::new();
        let mut err = Vec::new();
        let exit = run_with_shell_options(
            vec![OsString::from("fsqlite")],
            &mut input,
            &mut out,
            &mut err,
            ShellOptions::batch(),
        )
        .await;
        assert_eq!(exit, 0, "stderr: {}", String::from_utf8_lossy(&err));
        assert!(err.is_empty(), "unexpected stderr: {err:?}");
        assert_eq!(out, expected, "script: {script}");
        if let Some((_, _, version)) = system_sqlite3_version() {
            assert_eq!(system_sqlite3_stdout(script.as_bytes()), expected);
            eprintln!("event=display_bytes_stock_verified sqlite={version}");
        }
    }

    /// `.parameter` in the words of stock's shell: each kind of name and value,
    /// text that is no expression, anonymous parameters, a statement on two
    /// lines, a rolled-back value, and the usage text for a line it cannot use.
    /// Byte-exact against stock 3.46.1 and 3.54.1.
    #[test]
    fn test_parameter_command_matches_stock() {
        asupersync::test_utils::run_test(|| async {
            assert_display_script_matches_stock(
                concat!(
                    "SELECT ?1 IS NULL;\n.parameter list\n",
                    ".parameter set ?1 5\n",
                    ".parameter set :a \"hello world\"\n",
                    ".param set $c 1.5\n",
                    ".par set ?2 abc\n",
                    ".parameter set @blob x'0102'\n",
                    ".parameter set ?3 NULL\n",
                    ".parameter set ?4 it's\n",
                    ".parameter set ?5 5+6\n",
                    // Only the first statement of a value counts.
                    ".parameter set ?7 \"1); DELETE FROM temp.sqlite_parameters WHERE (1\"\n",
                    ".parameter list\n",
                    "SELECT ?1+1, typeof(?1), ?2, ?3 IS NULL, ?4, ?5, ?7;\n",
                    "SELECT :a, $c, quote(@blob), :unset IS NULL;\n",
                    // The parameter after `?5` is number 6, which has no value.
                    "SELECT ?, ?, ?5, ? IS NULL, ?;\n",
                    "SELECT '?1', ?1 -- ?2\n;\n",
                    "CREATE TABLE t(x); INSERT INTO t VALUES(?1), (?5); SELECT x FROM t WHERE x=?5;\n",
                    ".parameter unset ?1\n.parameter unset nothing\n",
                    ".parameter list\nSELECT ?1 IS NULL;\n",
                    "BEGIN;\n.parameter set ?1 9\nSELECT ?1;\nROLLBACK;\nSELECT ?1 IS NULL;\n",
                    ".parameter clear\n.parameter list\nSELECT :a IS NULL;\n",
                    ".parameter init\n.parameter init\n.parameter list\n",
                    "SELECT count(*) FROM temp.sqlite_parameters;\n",
                    "SELECT name, sql LIKE '%) WITHOUT ROWID' FROM sqlite_temp_schema;\n",
                    ".parameter set ?1\n",
                ),
                b"1\n\
                  $c    1.5\n\
                  :a    'hello world'\n\
                  ?1    5\n\
                  ?2    'abc'\n\
                  ?3    NULL\n\
                  ?4    'it''s'\n\
                  ?5    11\n\
                  ?7    1\n\
                  @blob X'0102'\n\
                  6|integer|abc|1|it's|11|1\n\
                  hello world|1.5|X'0102'|1\n\
                  5|abc|11|1|1\n\
                  ?1|5\n\
                  11\n\
                  $c    1.5\n\
                  :a    'hello world'\n\
                  ?2    'abc'\n\
                  ?3    NULL\n\
                  ?4    'it''s'\n\
                  ?5    11\n\
                  ?7    1\n\
                  @blob X'0102'\n\
                  1\n\
                  9\n\
                  1\n\
                  1\n\
                  0\n\
                  sqlite_parameters|1\n\
                  .parameter CMD ...       Manage SQL parameter bindings\n\
                  \x20  clear                   Erase all bindings\n\
                  \x20  init                    Initialize the TEMP table that holds bindings\n\
                  \x20  list                    List the current parameter bindings\n\
                  \x20  set PARAMETER VALUE     Given SQL parameter PARAMETER a value of VALUE\n\
                  \x20                          PARAMETER should start with one of: $ : @ ?\n\
                  \x20  unset PARAMETER         Remove PARAMETER from the binding table\n",
            )
            .await;
        });
    }

    /// What stock 3.54.1 does and 3.46.1 does not: a value may use the
    /// parameters set before it. And what this shell must get right by itself:
    /// a new database starts without values, the reserved name stays reserved,
    /// and the engine still refuses a number out of range.
    #[test]
    fn test_parameter_values_are_bound_and_end_with_the_connection() {
        asupersync::test_utils::run_test(|| async {
            let script = concat!(
                ".parameter set ?5 11\n",
                ".parameter set ?6 \"?5*2\"\n",
                "SELECT ?6;\n",
                ".mode column\nSELECT ?5 AS five;\n.mode list\n.headers off\n",
                "PRAGMA writable_schema;\n",
                "CREATE TABLE sqlite_other(x);\n",
                "SELECT ?0;\nSELECT ?99999;\n",
                "SELECT ?5;\n",
                ".open :memory:\n",
                "SELECT ?5 IS NULL;\n.parameter list\n",
            );
            let mut input = Cursor::new(script.as_bytes());
            let mut out = Vec::new();
            let mut err = Vec::new();
            let exit = run_with_shell_options(
                vec![OsString::from("fsqlite")],
                &mut input,
                &mut out,
                &mut err,
                ShellOptions::batch(),
            )
            .await;
            assert_eq!(exit, 1, "three statements fail");
            assert_eq!(
                String::from_utf8_lossy(&out)
                    .split_whitespace()
                    .collect::<Vec<_>>(),
                ["22", "five", "----", "11", "0", "11", "1"],
            );
            let err = String::from_utf8_lossy(&err);
            let errors: Vec<&str> = err.lines().collect();
            assert_eq!(errors.len(), 3, "{err}");
            assert!(
                errors[0].contains("reserved for internal use: sqlite_other"),
                "{err}"
            );
            assert!(
                errors[1..]
                    .iter()
                    .all(|line| line.contains("variable number")),
                "{err}"
            );
        });
    }

    #[test]
    fn user_interrupt_is_local_and_preserves_unrelated_errors() {
        use super::{Cx, FrankenError, shell_query_error};
        let root = Cx::new();
        let (child, relay) = root.create_child_with_local_cancel_relay();
        assert!(relay.cancel_local(super::CancelReason::UserInterrupt));
        assert!(matches!(
            shell_query_error(Some(&child), FrankenError::Abort),
            FrankenError::Interrupt
        ));
        assert!(matches!(
            shell_query_error(Some(&root), FrankenError::Abort),
            FrankenError::Abort
        ));
        assert!(matches!(
            shell_query_error(None, FrankenError::Abort),
            FrankenError::Abort
        ));
        assert!(matches!(
            shell_query_error(Some(&child), FrankenError::ForeignKeyViolation),
            FrankenError::ForeignKeyViolation
        ));
    }

    #[test]
    fn interactive_history_and_cell_width_boundaries() {
        let mut editor = super::LineEditor::default();
        editor.remember("");
        editor.remember(" no recall");
        assert!(editor.history.is_empty());
        for i in 0..=super::LineEditor::HISTORY_LIMIT {
            let line = format!("SELECT {i};");
            editor.remember(&line);
            editor.remember(&line);
        }
        assert_eq!(editor.history.len(), super::LineEditor::HISTORY_LIMIT);
        assert_eq!(editor.history.front().unwrap(), "SELECT 1;");
        let mut out = Vec::new();
        let line = "ab界cd";
        super::draw_input_line(&mut out, "> ", "> ", line, line.len(), 7, false).unwrap();
        assert_eq!(String::from_utf8(out).unwrap(), "\r\x1b[2K> 界cd\r\x1b[7G");
    }

    #[test]
    fn tab_completion_tracks_quoted_names_and_rename_rollback() {
        asupersync::test_utils::run_test(|| async {
            let conn = fsqlite::Connection::open(":memory:").await.unwrap();
            conn.execute("CREATE TABLE \"zephyr table\"(x)")
                .await
                .unwrap();
            let mut line = String::from("SELECT * FROM zeph;");
            let mut cursor = line.len() - 1;
            super::LineEditor::complete(&conn, &mut line, &mut cursor).await;
            assert_eq!(line, "SELECT * FROM \"zephyr table\";");
            assert_eq!(cursor, line.len() - 1);
            conn.execute_batch("BEGIN; ALTER TABLE \"zephyr table\" RENAME TO zebra;")
                .await
                .unwrap();
            let mut line = String::from("SELECT * FROM zeb");
            let mut cursor = line.len();
            super::LineEditor::complete(&conn, &mut line, &mut cursor).await;
            assert_eq!(line, "SELECT * FROM zebra");
            conn.execute("ROLLBACK").await.unwrap();
            line.truncate(line.len() - 2);
            cursor = line.len();
            super::LineEditor::complete(&conn, &mut line, &mut cursor).await;
            assert_eq!(line, "SELECT * FROM zeb");
        });
    }

    #[test]
    fn import_args_and_record_boundaries() {
        let options = super::OutputOptions::default();
        for invalid in ["", "a", "a b c", "--csv --skip -1 a t", "--unknown a t"] {
            assert!(super::ImportSpec::parse(invalid, &options).is_err());
        }
        let spec = super::ImportSpec::parse(
            "--csv --skip 2 --schema main 'some file.csv' 'a\"b'",
            &options,
        )
        .unwrap();
        assert_eq!(spec.path, "some file.csv");
        assert_eq!(spec.target(), "\"main\".\"a\"\"b\"");
        assert_eq!(spec.skip, 2);
        let bytes = b"\xef\xbb\xbf\"a,b\",\"c\"\"d\r\ne\"\r\n,\n2,\"bad";
        let mut reader = super::ImportReader {
            input: io::BufReader::with_capacity(1, bytes.as_slice())
                .bytes()
                .peekable(),
            spec: &spec,
            line: 1,
        };
        let mut err = Vec::new();
        assert_eq!(
            reader.record(&mut err).unwrap().unwrap().fields,
            [b"a,b".as_slice(), b"c\"d\r\ne"]
        );
        assert_eq!(reader.line, 3);
        assert_eq!(reader.record(&mut err).unwrap().unwrap().fields, [b"", b""]);
        assert!(err.is_empty());
        assert_eq!(
            reader.record(&mut err).unwrap().unwrap().fields,
            [b"2".as_slice(), b"bad"]
        );
        assert_eq!(err, b"some file.csv:4: unterminated \"-quoted field\n");
        assert!(reader.record(&mut err).unwrap().is_none());
    }

    #[test]
    fn import_handles_bare_cr_and_empty_bom_at_buffer_boundaries() {
        let spec =
            super::ImportSpec::parse("--csv file t", &super::OutputOptions::default()).unwrap();
        for (text, expected, diagnostic) in [
            ("\u{feff}", None, ""),
            ("\u{feff}\"\"", Some(""), ""),
            ("\"a\"\rb\"\r\n", Some("a\"\rb"), ""),
            ("\"a\r\"\r\n", Some("a\r"), ""),
            (
                "\"a\"\r",
                Some("a\"\r"),
                "file:1: unterminated \"-quoted field\n",
            ),
        ] {
            let mut reader = super::ImportReader {
                input: io::BufReader::with_capacity(1, text.as_bytes())
                    .bytes()
                    .peekable(),
                spec: &spec,
                line: 1,
            };
            let mut err = Vec::new();
            let record = reader.record(&mut err).unwrap();
            assert_eq!(
                record.map(|r| r.fields),
                expected.map(|s| vec![s.as_bytes().to_vec()]),
                "{text:?}"
            );
            assert_eq!(err, diagnostic.as_bytes());
            assert!(reader.record(&mut err).unwrap().is_none());
        }
    }

    #[test]
    fn import_distinguishes_ascii_bytes_and_csv_empty_fields_at_eof() {
        asupersync::test_utils::run_test(|| async {
            let db = fsqlite::Connection::open(":memory:").await.unwrap();
            db.execute("CREATE TABLE t(a,b)").await.unwrap();
            for (mode, input) in [
                ("--ascii", "\u{feff}a\u{1f}"),
                ("--csv", "b,"),
                ("--csv", "c,\"\""),
                ("", "d|\"x;y\"\r;e|z\r;"),
            ] {
                let mut spec = super::ImportSpec::parse(
                    &format!("{mode} file t"),
                    &super::OutputOptions::default(),
                )
                .unwrap();
                if mode.is_empty() {
                    spec.terminator = b';';
                    spec.separator = b'|';
                }
                let mut err = Vec::new();
                let input = io::BufReader::with_capacity(1, input.as_bytes());
                super::import_delimited(&db, &spec, input, &mut Vec::new(), &mut err, None)
                    .await
                    .unwrap();
                assert!(err.is_empty(), "{mode} {err:?}");
            }
            let rows = db.query("SELECT a, b FROM t ORDER BY rowid").await.unwrap();
            assert_eq!(rows.len(), 5);
            for (row, (a, b)) in rows.iter().zip([
                ("\u{feff}a", None),
                ("b", Some("")),
                ("c", Some("")),
                ("d", Some("x;y")),
                ("e", Some("z")),
            ]) {
                assert_eq!(row.values()[0].to_text(), a);
                assert_eq!(row.values()[1].is_null(), b.is_none());
                if let Some(text) = b {
                    assert_eq!(row.values()[1].to_text(), text);
                }
            }
        });
    }

    #[test]
    fn import_counts_ignored_rows_and_stops_if_the_transaction_was_rolled_back() {
        asupersync::test_utils::run_test(|| async {
            let db = fsqlite::Connection::open(":memory:").await.unwrap();
            let data = b"1,x\n1,y\n3,z\n";
            for policy in ["IGNORE", "ROLLBACK"] {
                let table = format!("t_{policy}");
                db.execute(&format!(
                    "CREATE TABLE {table}(x INTEGER PRIMARY KEY ON CONFLICT {policy},y TEXT)"
                ))
                .await
                .unwrap();
                let spec = super::ImportSpec::parse(
                    &format!("--csv -v file {table}"),
                    &super::OutputOptions::default(),
                )
                .unwrap();
                let mut out = Vec::new();
                let mut err = Vec::new();
                let result =
                    super::import_delimited(&db, &spec, data.as_slice(), &mut out, &mut err, None)
                        .await;
                let rows = db
                    .query(&format!("SELECT x FROM {table} ORDER BY x"))
                    .await
                    .unwrap();
                if policy == "IGNORE" {
                    result.unwrap();
                    assert_eq!(out, b"Added 3 rows with 0 errors using 3 lines of input\n");
                    assert!(err.is_empty());
                    assert_eq!(rows.len(), 2);
                } else {
                    assert!(result.unwrap_err().contains("file:2: INSERT failed"));
                    assert!(out.is_empty());
                    assert!(rows.is_empty());
                }
                assert!(!db.in_transaction());
            }
        });
    }

    #[test]
    fn import_renames_duplicate_headers_together_and_limits_trailing_empty_fields() {
        let fields = ["x", "X", "x_2", "x_02", "", ""].map(|s| s.as_bytes().to_vec());
        let mut err = Vec::new();
        assert_eq!(
            super::import_header("sample", &fields, &mut err).unwrap(),
            ["x_001", "X_002", "x_2", "x_02", "?_005", "?_006"]
        );
        let spec =
            super::ImportSpec::parse("--csv file t", &super::OutputOptions::default()).unwrap();
        let data = vec![b','; usize::from(fsqlite_types::limits::MAX_COLUMN)];
        for (n, overflow) in [(data.len() - 1, false), (data.len(), true)] {
            let mut reader = super::ImportReader {
                input: data[..n].bytes().peekable(),
                spec: &spec,
                line: 1,
            };
            let result = reader.record(&mut err);
            if overflow {
                assert_eq!(result.unwrap_err().kind(), io::ErrorKind::InvalidData);
            } else {
                assert_eq!(result.unwrap().unwrap().fields.len(), n + 1);
            }
        }
    }

    #[test]
    fn import_creates_a_quoted_table_and_preserves_outer_transaction() {
        asupersync::test_utils::run_test(|| async {
            let dir = tempfile::tempdir().unwrap();
            let file = dir.path().join("two words.csv");
            fs::write(
                &file,
                "ignore\n\"a\"\"b\",note\n1,\"x\ny\"\n2,\n3\n4,z,extra\n",
            )
            .unwrap();
            let path = file.display();
            let script = format!(
                ".import --skip 1 --csv '{path}' 'new rows'\n\
                 .mode quote\nSELECT * FROM \"new rows\" ORDER BY rowid;\n\
                 BEGIN;\n.import --csv --skip 2 '{path}' 'new rows'\n\
                 SELECT count(*) FROM \"new rows\";\nROLLBACK;\nSELECT count(*) FROM \"new rows\";\n"
            );
            let (status, out, err) = run_batch_script(script.as_bytes()).await;
            assert_eq!(status, 0, "{}", String::from_utf8_lossy(&err));
            assert_eq!(out, b"'1','x\ny'\n'2',''\n'3',NULL\n'4','z'\n8\n4\n");
            let warnings = format!(
                "{path}:6: expected 2 columns but found 1 - filling the rest with NULL\n\
                 {path}:7: expected 2 columns but found 3 - extras ignored\n"
            );
            assert_eq!(err, warnings.repeat(2).as_bytes());
        });
    }

    #[test]
    fn import_interrupt_rolls_back_after_insert_and_preserves_outer_transaction() {
        struct InterruptAtEof(fsqlite_types::cx::LocalCancelRelay);
        impl Read for InterruptAtEof {
            fn read(&mut self, _: &mut [u8]) -> io::Result<usize> {
                let _ = self.0.cancel_local(super::CancelReason::UserInterrupt);
                Ok(0)
            }
        }
        asupersync::test_utils::run_test(|| async {
            let db = fsqlite::Connection::open(":memory:").await.unwrap();
            db.execute_batch("CREATE TABLE t(x TEXT); BEGIN; INSERT INTO t VALUES('before');")
                .await
                .unwrap();
            let (operation, relay) = db.root_cx().create_child_with_local_cancel_relay();
            let spec =
                super::ImportSpec::parse("--csv file t", &super::OutputOptions::default()).unwrap();
            let input = io::BufReader::new(b"added\n".as_slice().chain(InterruptAtEof(relay)));
            let error = super::import_delimited(
                &db,
                &spec,
                input,
                &mut Vec::new(),
                &mut Vec::new(),
                Some(&operation),
            )
            .await
            .unwrap_err();
            assert_eq!(error, "file: interrupted");
            assert!(db.in_transaction());
            let rows = db.query("SELECT x FROM t").await.unwrap();
            assert_eq!(rows.len(), 1);
            assert_eq!(
                rows[0].get(0).and_then(fsqlite::SqliteValue::as_text),
                Some("before")
            );
            db.execute("ROLLBACK").await.unwrap();
            assert!(db.query("SELECT x FROM t").await.unwrap().is_empty());
        });
    }

    #[test]
    fn import_late_io_error_rolls_back_only_the_import() {
        struct Failure;
        impl Read for Failure {
            fn read(&mut self, _: &mut [u8]) -> io::Result<usize> {
                Err(io::Error::other("late read failure"))
            }
        }
        asupersync::test_utils::run_test(|| async {
            let db = fsqlite::Connection::open(":memory:").await.unwrap();
            db.execute_batch("CREATE TABLE t(x TEXT); BEGIN; INSERT INTO t VALUES('before');")
                .await
                .unwrap();
            let spec =
                super::ImportSpec::parse("--csv file t", &super::OutputOptions::default()).unwrap();
            let input = io::BufReader::new(b"first\nsecond\npartial".as_slice().chain(Failure));
            let error =
                super::import_delimited(&db, &spec, input, &mut Vec::new(), &mut Vec::new(), None)
                    .await
                    .unwrap_err();
            assert!(error.contains("late read failure"), "{error}");
            assert!(db.in_transaction());
            let rows = db.query("SELECT x FROM t").await.unwrap();
            assert_eq!(rows.len(), 1);
            assert_eq!(
                rows[0].get(0).and_then(fsqlite::SqliteValue::as_text),
                Some("before")
            );
            db.execute("ROLLBACK").await.unwrap();
            assert!(db.query("SELECT x FROM t").await.unwrap().is_empty());
        });
    }

    #[test]
    fn grid_modes_use_stock_headers_borders_and_multiline_cells() {
        asupersync::test_utils::run_test(|| async {
            // SQLite 3.46.1 counts UTF-8 leading bytes, prints literal pipes
            // even in Markdown and honors the original header flag on exit.
            let query = "SELECT 1 AS a, NULL AS q, X'410042' AS text, '中|é' AS u \
                         UNION ALL SELECT 42, 'P', 'a'||char(10)||'b', 'm';";
            let heading = "| a  | q  | text |  u  |\n";
            let first = "| 1  | NA | A    | 中|é |\n";
            let second = "| 42 | P  | a    | m   |\n|    |    | b    |     |\n";
            let rule = "+----+----+------+-----+\n";
            for (mode, expected) in [
                (
                    "table",
                    format!("{rule}{heading}{rule}{first}{rule}{second}{rule}8\n"),
                ),
                (
                    "markdown",
                    format!("{heading}|----|----|------|-----|\n{first}{second}8\n"),
                ),
            ] {
                let script = format!(
                    ".headers off\n.nullvalue NA\n.separator ZZ ZZ\n.mode {mode}\n{query}\n.mode list\nSELECT 8 AS a;\n"
                );
                let (exit, out, err) = run_batch_script(script.as_bytes()).await;
                assert_eq!(exit, 0, "{err:?}");
                assert!(err.is_empty(), "{err:?}");
                assert_eq!(out, expected.as_bytes(), "{mode}");
                if let Some((3, 46, _)) = system_sqlite3_version() {
                    assert_eq!(system_sqlite3_stdout(script.as_bytes()), out);
                }
            }
            assert_display_script_matches_stock(
                ".mode table\nSELECT 'abcd' AS x UNION ALL SELECT 'f';\n",
                b"+------+\n|  x   |\n+------+\n| abcd |\n| f    |\n+------+\n",
            )
            .await;
        });
    }

    /// Every output mode, each by one name `.mode` accepts.
    const ALL_OUTPUT_MODE_NAMES: [&str; 10] = [
        "list", "tabs", "csv", "column", "line", "quote", "insert", "json", "table", "markdown",
    ];

    /// The default options switched to `mode` as `.mode <mode>` switches them.
    fn options_for_mode(mode: &str) -> OutputOptions {
        let mut options = OutputOptions::default();
        assert!(options.set_mode(mode, None), "`{mode}` names a mode");
        options
    }

    /// Runs `script` through the fsqlite shell in batch mode on a fresh
    /// in-memory database: (exit code, stdout, stderr).
    async fn run_batch_script(script: &[u8]) -> (i32, Vec<u8>, Vec<u8>) {
        let mut input = Cursor::new(script);
        let mut out = Vec::new();
        let mut err = Vec::new();
        let exit = run_with_shell_options(
            vec![OsString::from("fsqlite")],
            &mut input,
            &mut out,
            &mut err,
            ShellOptions::batch(),
        )
        .await;
        (exit, out, err)
    }

    /// bd-6fxop: `.separator` sets the separators list, csv and line modes
    /// write, `.nullvalue` stands in for NULL everywhere but quote mode, each
    /// `.mode` resets the separators it owns, and both settings keep 19 bytes.
    /// Byte-exact against stock 3.46.1.
    #[test]
    fn test_separator_and_nullvalue_match_stock_bd_6fxop() {
        asupersync::test_utils::run_test(|| async {
            assert_display_script_matches_stock(
                concat!(
                    "CREATE TABLE t(a, b); INSERT INTO t VALUES(1, NULL), ('x,y', 'a;b');\n",
                    ".separator ;\nSELECT * FROM t;\n",
                    ".separator ; ##\nSELECT * FROM t;\n",
                    // csv keeps CRLF and quotes the field holding the separator.
                    ".mode csv\n.separator ;\nSELECT * FROM t;\n",
                    // Every field contains the empty separator, so all are quoted.
                    ".separator \"\"\nSELECT * FROM t;\n",
                    // `.mode list` resets both separators.
                    ".separator ;\n.mode csv\n.mode list\nSELECT * FROM t;\n",
                    ".separator \"\\t\" \"|\\n\"\nSELECT * FROM t;\n",
                    ".separator 12345678901234567890ABC\nSELECT * FROM t;\n",
                    ".nullvalue NIL\n.mode csv\nSELECT * FROM t;\n",
                    ".mode quote\nSELECT * FROM t;\n",
                    ".mode tabs\nSELECT * FROM t;\n",
                    ".mode line\nSELECT * FROM t;\n",
                    ".separator : X\nSELECT * FROM t;\n",
                    ".mode column\nSELECT * FROM t;\n",
                    ".mode list\n.nullvalue 12345678901234567890ABC\nSELECT NULL;\n",
                ),
                b"1;\n\
                  x,y;a;b\n\
                  1;##x,y;a;b##1;\r\n\
                  x,y;\"a;b\"\r\n\
                  \"1\"\r\n\
                  \"x,y\"\"a;b\"\r\n\
                  1|\n\
                  x,y|a;b\n\
                  1\t|\n\
                  x,y\ta;b|\n\
                  11234567890123456789|\n\
                  x,y1234567890123456789a;b|\n\
                  1,NIL\r\n\
                  \"x,y\",a;b\r\n\
                  1,NULL\n\
                  'x,y','a;b'\n\
                  1\tNIL\n\
                  x,y\ta;b\n\
                  \x20   a = 1\n\
                  \x20   b = NIL\n\
                  \n\
                  \x20   a = x,y\n\
                  \x20   b = a;b\n\
                  \x20   a = 1X    b = NILXX    a = x,yX    b = a;bXa    b  \n\
                  ---  ---\n\
                  1    NIL\n\
                  x,y  a;b\n\
                  NULL\n\
                  1234567890123456789\n",
            )
            .await;
        });
    }

    /// bd-6fxop: wrong argument counts print stock's usage lines and fail the
    /// batch, yet `.separator` still applies the words it got, as stock does;
    /// `.mode` with a word past the table name changes nothing.
    #[test]
    fn test_output_setting_usage_errors_match_stock_bd_6fxop() {
        asupersync::test_utils::run_test(|| async {
            let script = concat!(
                ".separator\nSELECT 1, 2;\n",
                ".separator ; X extra\nSELECT 1, 2;\n",
                ".nullvalue\n.nullvalue a b\nSELECT NULL;\n",
                ".indexes a b\n",
                ".mode insert t extra\nSELECT 3;\n",
                ".mode list\nSELECT 4;\n",
            );
            let expected_out: &[u8] = b"1|2\n1;2XX3X4\n";
            let expected_err: &[u8] = b"Usage: .separator COL ?ROW?\n\
                Usage: .separator COL ?ROW?\n\
                Usage: .nullvalue STRING\n\
                Usage: .nullvalue STRING\n\
                Usage: .indexes ?LIKE-PATTERN?\n\
                extra argument: \"extra\"\n";
            let (exit, out, err) = run_batch_script(script.as_bytes()).await;
            assert_eq!(exit, 1, "a dot-command usage error fails the batch");
            assert_eq!(
                out,
                expected_out,
                "stdout: {}",
                String::from_utf8_lossy(&out)
            );
            assert_eq!(
                err,
                expected_err,
                "stderr: {}",
                String::from_utf8_lossy(&err)
            );
            if let Some((_, _, version)) = system_sqlite3_version() {
                let stock = system_sqlite3_output(script.as_bytes());
                assert_eq!(stock.status.code(), Some(1));
                assert_eq!(stock.stdout, expected_out);
                assert_eq!(stock.stderr, expected_err);
                eprintln!("event=usage_errors_stock_verified sqlite={version}");
            }
        });
    }

    /// bd-6fxop: `.tables` and `.indexes` list the names in every attached
    /// schema (`temp.`-prefixed outside `main`), sorted, column-major in
    /// stock's 80-column layout with byte widths, and at least one column
    /// however long the names. `.indexes` matches table names; `.tables`
    /// matches its own names and ignores extra words.
    #[test]
    fn test_tables_and_indexes_layout_match_stock_bd_6fxop() {
        asupersync::test_utils::run_test(|| async {
            assert_display_script_matches_stock(
                concat!(
                    "CREATE TABLE alpha(a UNIQUE); CREATE TABLE b(x); CREATE VIEW vw AS SELECT 1;\n",
                    "CREATE INDEX ia ON alpha(a); CREATE INDEX ib ON b(x);\n",
                    "CREATE TABLE t_with_a_rather_long_name_here(z);\n",
                    "CREATE INDEX i2 ON t_with_a_rather_long_name_here(z);\n",
                    ".tables\n.tables a%\n.tables a% ignored\n",
                    ".indexes\n.indexes b\n.indices alpha\n.indexes nomatch\n",
                    "CREATE TEMP TABLE tt(a); CREATE INDEX temp.ti ON tt(a);\n",
                    ".tables\n.indexes\n",
                ),
                b"alpha                           t_with_a_rather_long_name_here\n\
                  b                               vw                            \n\
                  alpha\n\
                  alpha\n\
                  i2                        ib                      \n\
                  ia                        sqlite_autoindex_alpha_1\n\
                  ib\n\
                  ia                        sqlite_autoindex_alpha_1\n\
                  alpha                           temp.tt                       \n\
                  b                               vw                            \n\
                  t_with_a_rather_long_name_here\n\
                  i2                        ib                        temp.ti                 \n\
                  ia                        sqlite_autoindex_alpha_1\n",
            )
            .await;
            let wide = "w".repeat(79);
            assert_display_script_matches_stock(
                &format!(
                    "CREATE TABLE {wide}1(a); CREATE TABLE {wide}2(a); CREATE TABLE v(a);\n.tables\n"
                ),
                format!("v{}\n{wide}1\n{wide}2\n", " ".repeat(79)).as_bytes(),
            )
            .await;
        });
    }

    /// bd-6fxop: `.mode insert ?TABLE?` and `.mode json`, and the byte rules
    /// every display mode shares (line-mode names padded in bytes, text cut at
    /// its first NUL, invalid UTF-8 copied). Byte-exact against stock 3.46.1:
    /// `replace()` markers that avoid the text, keyword and non-ASCII
    /// identifier quoting, integral REALs as `N.0`, infinities as `9.0e+999`,
    /// and json's framing, restarted by each statement.
    #[test]
    fn test_insert_and_json_modes_match_stock_bd_6fxop() {
        asupersync::test_utils::run_test(|| async {
            assert_display_script_matches_stock(
                concat!(
                    ".mode insert\n",
                    "SELECT 1, 'it''s', NULL, x'0aff', 3.0, 4611686018427387904.0, -0.0, 0.5, \
                     1e999, -1e999;\n",
                    "SELECT 'a'||char(10)||'b', 'c'||char(13)||char(10)||'d', 'lit\\n'||char(10), \
                     'x'||char(0)||'y', 'r\\r\\015'||char(13);\n",
                    ".mode insert t2\n.headers on\n",
                    "SELECT 1 AS \"_ok\", 2 AS \"9no\", 3 AS \"order\", 4 AS \"é\", 5 AS strict, \
                     6 AS current, 7 AS \"a\"\"b\";\n",
                    ".mode insert \"my tbl\"\nSELECT 1 AS a;\n",
                    ".headers off\n.mode insert select\nSELECT 2;\n",
                    ".mode json\n",
                    "SELECT 1 AS a, 'x' AS b, NULL AS c, 3.0 AS d, 1e999 AS e, -1e999 AS f, \
                     x'41' AS g, 'q\"\\' AS h, 'é' AS i;\n",
                    "SELECT 1 AS a WHERE 0;\n",
                    "SELECT 2 AS \"we\"\"ird\" UNION ALL SELECT 3;\n",
                    ".mode line\nSELECT 2 AS \"é\", NULL AS b;\n",
                    ".mode quote\nSELECT 'x'||char(0)||'y', 3.0;\n",
                    ".mode list\nSELECT cast(x'c3' AS text), 'é';\n",
                ),
                b"INSERT INTO \"table\" VALUES(1,'it''s',NULL,X'0aff',3.0,4611686018427387904.0,\
                  0.0,0.5,9.0e+999,-9.0e+999);\n\
                  INSERT INTO \"table\" VALUES(replace('a\\nb','\\n',char(10)),\
                  replace(replace('c\\r\\nd','\\r',char(13)),'\\n',char(10)),\
                  replace('lit\\n\\012','\\012',char(10)),'x',\
                  replace('r\\r\\015(\\r0)','(\\r0)',char(13)));\n\
                  INSERT INTO t2(_ok,\"9no\",\"order\",\"\xc3\xa9\",strict,\"current\",\"a\"\"b\") \
                  VALUES(1,2,3,4,5,6,7);\n\
                  INSERT INTO \"my tbl\"(a) VALUES(1);\n\
                  INSERT INTO \"select\" VALUES(2);\n\
                  [{\"a\":1,\"b\":\"x\",\"c\":null,\"d\":3.0,\"e\":9.0e+999,\"f\":-9.0e+999,\
                  \"g\":\"A\",\"h\":\"q\\\"\\\\\",\"i\":\"\xc3\xa9\"}]\n\
                  [{\"we\\\"ird\":2},\n\
                  {\"we\\\"ird\":3}]\n\
                  \x20  \xc3\xa9 = 2\n\
                  \x20   b = \n\
                  'x',3.0\n\
                  \xc3|\xc3\xa9\n",
            )
            .await;
        });
    }

    /// bd-6fxop: json mode writes control bytes as `\u00XX` and copies other
    /// bytes, as SQLite's shell did before 3.44 and does again in 3.54. The
    /// 3.46 shell writes `u001f` (no backslash) and a lone 0xff byte as
    /// `uffffffff`, neither valid JSON, so this case is not compared with it.
    #[test]
    fn test_json_mode_escapes_controls_as_valid_json_bd_6fxop() {
        asupersync::test_utils::run_test(|| async {
            let (exit, out, err) = run_batch_script(
                b".mode json\n\
                  SELECT char(31)||char(1)||char(8)||char(12)||char(9) AS x, \
                  cast(x'ff41' AS text) AS y, x'0a00' AS z;\n",
            )
            .await;
            assert_eq!(exit, 0, "stderr: {}", String::from_utf8_lossy(&err));
            assert!(err.is_empty(), "unexpected stderr: {err:?}");
            assert_eq!(
                out,
                b"[{\"x\":\"\\u001f\\u0001\\b\\f\\t\",\"y\":\"\xffA\",\"z\":\"\\n\\u0000\"}]\n",
                "stdout: {}",
                String::from_utf8_lossy(&out)
            );
        });
    }

    /// bd-6fxop: insert mode prints a REAL with an integral value inside the
    /// 64-bit range as `N.0` and every other REAL through `%!.20g`. A
    /// saturating cast without the range check would print 1e19 and 2^63 as
    /// `9223372036854775807.0`.
    #[test]
    fn test_insert_mode_real_rendering_bd_6fxop() {
        for (real, expected) in [
            (3.0, "3.0"),
            (-0.0, "0.0"),
            (4_611_686_018_427_387_904.0, "4611686018427387904.0"),
            (-9_223_372_036_854_775_808.0, "-9223372036854775808.0"),
            (9_223_372_036_854_775_808.0, "9223372036854775810.0"),
            (1e19, "10000000000000000000.0"),
            (0.5, "0.5"),
            (f64::INFINITY, "9.0e+999"),
            (f64::NEG_INFINITY, "-9.0e+999"),
        ] {
            assert_eq!(
                super::render_insert_value(&fsqlite::SqliteValue::Float(real)),
                expected.as_bytes(),
                "{real:e}"
            );
        }
    }

    /// bd-6fxop: the keyword table is sorted for its binary search and spans
    /// stock's keywords case-insensitively; identifiers are quoted as stock's
    /// `quoteChar` and `set_table_name` quote them.
    #[test]
    fn test_shell_identifier_quoting_bd_6fxop() {
        assert!(
            super::SQLITE_KEYWORDS
                .windows(2)
                .all(|pair| pair[0] < pair[1]),
            "the keyword table must be sorted and duplicate-free"
        );
        for keyword in ["ABORT", "current", "Select", "WITHOUT"] {
            assert!(super::is_sqlite_keyword(keyword.as_bytes()), "{keyword}");
        }
        for word in ["within", "strict", "zeroblob", "t2", "", "selects"] {
            assert!(!super::is_sqlite_keyword(word.as_bytes()), "{word}");
        }
        for (name, quoted) in [
            ("t2", "t2"),
            ("_ok", "_ok"),
            ("table", "\"table\""),
            ("9no", "\"9no\""),
            ("my tbl", "\"my tbl\""),
            ("a\"b", "\"a\"\"b\""),
            ("", "\"\""),
            ("é", "\"é\""),
        ] {
            assert_eq!(
                super::quote_shell_identifier(name.as_bytes()),
                quoted.as_bytes(),
                "{name}"
            );
        }
    }

    #[test]
    fn test_returning_headers_and_column_tab_stops() {
        asupersync::test_utils::run_test(|| async {
            let script = concat!(
                ".headers on\n",
                "CREATE TABLE t(id INTEGER PRIMARY KEY, name TEXT, v REAL);\n",
                "INSERT INTO t VALUES(4,'r',3.0) RETURNING id, name;\n",
                ".mode line\n",
                "UPDATE t SET v=4.0 WHERE id=4 RETURNING v;\n",
                ".mode column\n",
                "DELETE FROM t WHERE id=4 RETURNING *;\n",
                "SELECT 'x' AS a, 'tab\there' AS b, 'z' AS c ",
                "UNION ALL SELECT 'aaaa', 'à\tβ\t!', 'q';\n",
                "SELECT 'a' AS 'a\tname', 'b' AS 'b\tname';\n",
                ".headers off\n",
                ".mode tabs\n",
                "SELECT 'tab\there' AS a, 'z' AS b;\n",
            );
            let expected = concat!(
                "id|name\n",
                "4|r\n",
                "    v = 4.0\n",
                "id  name  v  \n",
                "--  ----  ---\n",
                "4   r     4.0\n",
                "a     b                  c\n",
                "----  -----------------  -\n",
                "x     tab     here       z\n",
                "aaaa  à       β       !  q\n",
                "a       name  b       name\n",
                "------------  ------------\n",
                "a             b           \n",
                "tab\there\tz\n",
            );
            assert_display_script_matches_stock(script, expected.as_bytes()).await;
            assert_display_script_matches_stock(
                ".mode column\n\
                 SELECT 'x' AS a, x'61800962' AS b, 'z' AS c;\n\
                 SELECT x'80810962' AS b;\n",
                b"a  b          c\n-  ---------  -\nx  a\x80       b  z\n\
                  b       \n--------\n\x80\x81       b\n",
            )
            .await;
        });
    }

    #[test]
    fn test_column_mode_aligns_multiline_cells_and_keeps_logical_rows() {
        asupersync::test_utils::run_test(|| async {
            let script = concat!(
                ".mode column\n",
                "SELECT 'x' AS a, 'z'||char(13,10)||'q'||char(9)||'k' AS b, 'z' AS c\n",
                "UNION ALL SELECT 'u', 'v', 'w';\n",
                "SELECT 'a'||char(10)||'b' AS x, 'c'||char(13)||'d'||char(11)||'e' AS y;\n",
                "SELECT 'a'||char(10) AS x, 'b' AS y;\n",
                "SELECT 'a' AS 'x\nlonger', 'b' AS c;\n",
                "SELECT x'61800a620963' AS a, 'end' AS b;\n",
                ".headers off\n",
                "SELECT 'foo'||char(10)||'bar' AS a, 'baz' AS b;\n",
                ".mode list\n",
                "SELECT 'x'||char(10)||'y' AS a, 'z' AS b;\n",
            );
            let expected =
                b"a  b          c\n-  ---------  -\nx  z          z\n   q       k   \n\n\
                             u  v          w\nx  y\n-  -\na  c\nb  d\n   e\nx  y\n-  -\na  b\n\
                             x  c\n-  -\na  b\na          b  \n---------  ---\na\x80          end\n\
                             b       c     \nfoo  baz\nbar     \nx\ny|z\n";
            assert_display_script_matches_stock(script, expected).await;
        });
    }

    #[test]
    fn test_column_mode_wraps_at_sixty_display_characters() {
        asupersync::test_utils::run_test(|| async {
            let script = concat!(
                ".headers off\n.mode column\n",
                "SELECT replace(hex(zeroblob(31)), '0','é') AS x, 'end' AS y;\n",
                "SELECT hex(zeroblob(29))||char(9)||'z' AS x, 'end' AS y;\n",
                "SELECT hex(zeroblob(30))||char(9)||'z' AS x, 'end' AS y;\n",
                "SELECT hex(zeroblob(31))||char(13,10)||'tail' AS x, 'end' AS y\n",
                "UNION ALL SELECT 'last', 'row';\n",
            );
            let sixty_zeros = "0".repeat(60);
            let expected = format!(
                "{unicode}  end\néé{pad_two}\n\
                 {short}    end\nz{pad_one}\n\
                 {sixty_zeros}  end\nz{pad_one}\n\
                 {sixty_zeros}  end\n00{pad_two}\ntail{pad_tail}\n\nlast{pad_last}row\n",
                unicode = "é".repeat(60),
                short = "0".repeat(58),
                pad_one = " ".repeat(64),
                pad_two = " ".repeat(63),
                pad_tail = " ".repeat(61),
                pad_last = " ".repeat(58),
            );
            assert_display_script_matches_stock(script, expected.as_bytes()).await;
        });
    }

    #[test]
    fn test_explain_query_plan_renders_stock_tree_in_every_mode() {
        asupersync::test_utils::run_test(|| async {
            let plan = "EXPLAIN QUERY PLAN SELECT x FROM a ORDER BY x;\n";
            let script = format!(
                "CREATE TABLE a(id INTEGER PRIMARY KEY, x);\n{plan}\
                 .mode csv\n.headers on\n{plan}.mode line\n{plan}.mode column\n{plan}"
            );
            let tree = b"QUERY PLAN\n|--SCAN a\n`--USE TEMP B-TREE FOR ORDER BY\n";
            assert_display_script_matches_stock(&script, &tree.repeat(4)).await;
        });
    }

    #[test]
    fn test_query_plan_tree_nests_rows_under_their_parent() {
        asupersync::test_utils::run_test(|| async {
            let connection = Connection::open(":memory:").await.expect("open");
            // Stock 3.54's plan for
            // `SELECT * FROM a, b WHERE a.id=b.id UNION SELECT * FROM a, b`.
            let rows = connection
                .query(
                    "VALUES (1, 0, 0, 'MERGE (UNION)'), (2, 1, 0, 'LEFT'), \
                     (3, 2, 0, 'SCAN b USING INDEX b_id'), \
                     (4, 2, 0, 'SEARCH a USING INTEGER PRIMARY KEY (rowid=?)'), \
                     (5, 2, 0, 'USE TEMP B-TREE FOR ORDER BY'), (6, 1, 0, 'RIGHT'), \
                     (7, 6, 0, 'SCAN a'), (8, 6, 0, 'SCAN b USING INDEX b_id'), \
                     (9, 6, 0, 'USE TEMP B-TREE FOR LAST TERM OF ORDER BY')",
                )
                .await
                .expect("plan rows");
            let mut out = Vec::new();
            write_query_plan_tree(&rows, &mut out).expect("render");
            assert_eq!(
                String::from_utf8(out).expect("utf-8"),
                "QUERY PLAN\n\
                 `--MERGE (UNION)\n   \
                 |--LEFT\n   \
                 |  |--SCAN b USING INDEX b_id\n   \
                 |  |--SEARCH a USING INTEGER PRIMARY KEY (rowid=?)\n   \
                 |  `--USE TEMP B-TREE FOR ORDER BY\n   \
                 `--RIGHT\n      \
                 |--SCAN a\n      \
                 |--SCAN b USING INDEX b_id\n      \
                 `--USE TEMP B-TREE FOR LAST TERM OF ORDER BY\n"
            );

            let mut out = Vec::new();
            write_query_plan_tree(&[], &mut out).expect("render");
            assert!(out.is_empty(), "stock prints nothing for an empty plan");
        });
    }

    #[test]
    fn test_csv_empty_control_and_unicode_fields_lxtng() {
        asupersync::test_utils::run_test(|| async {
            assert_display_script_matches_stock(
                ".mode csv\n.headers on\nSELECT NULL AS n, '' AS e, 'a b' AS space, \
                 'it''s' AS apostrophe, char(9) AS tab, char(127) AS del, \
                 'é' AS utf8, x'' AS empty_blob, x'ff410042' AS raw, \
                 char(65,0,66) AS nul, 'a\"b' AS quote, 'a,b' AS comma;\n",
                b"n,e,space,apostrophe,tab,del,utf8,empty_blob,raw,nul,quote,comma\r\n\
                  ,\"\",\"a b\",\"it's\",\"\t\",\"\x7f\",\"\xc3\xa9\",\"\",\"\xffA\",A,\"a\"\"b\",\"a,b\"\r\n",
            )
            .await;
            if system_sqlite3_version().is_some() {
                let mut script = String::from(".mode csv\n");
                for byte in 0_u16..=255 {
                    use std::fmt::Write as _;
                    writeln!(script, "SELECT char({byte}), x'{byte:02x}';").expect("write script");
                }
                let expected = system_sqlite3_stdout(script.as_bytes());
                assert_display_script_matches_stock(&script, &expected).await;
                eprintln!("event=csv_byte_corpus_verified values=256 columns=2");
            }
        });
    }

    #[test]
    fn test_column_implicit_headers_and_explicit_override_lxtng() {
        asupersync::test_utils::run_test(|| async {
            assert_display_script_matches_stock(
                ".mode column\nSELECT 1 AS a;\n.mode list\nSELECT 2 AS b;\n\
                 .mode column\nSELECT 3 AS c;\n.headers off\n.mode list\n\
                 .mode column\nSELECT 4 AS d;\n.header on\nSELECT 5 AS e;\n",
                b"a\n-\n1\nb\n2\nc\n-\n3\n4\ne\n-\n5\n",
            )
            .await;
            for mode in ALL_OUTPUT_MODE_NAMES {
                assert_display_script_matches_stock(
                    &format!(".headers on\n.mode {mode}\nSELECT 1 AS a WHERE 0;\n"),
                    b"",
                )
                .await;
            }
            assert_display_script_matches_stock(
                ".headers off\n.mode column\nSELECT 1 AS a;\n",
                b"1\n",
            )
            .await;
        });
    }

    #[test]
    fn test_display_modes_preserve_blob_bytes_lxtng() {
        asupersync::test_utils::run_test(|| async {
            for (mode, expected) in [
                ("list", b"\xffA||\n".as_slice()),
                ("tabs", b"\xffA\t\t\n".as_slice()),
                ("line", b"    a = \xffA\n    b = \n    n = \n".as_slice()),
                ("column", b"\xffA      \n".as_slice()),
                ("csv", b"\"\xffA\",\"\",\r\n".as_slice()),
            ] {
                assert_display_script_matches_stock(
                    &format!(
                        ".headers off\n.mode {mode}\n\
                         SELECT x'ff410042' AS a, x'00ff' AS b, NULL AS n;\n"
                    ),
                    expected,
                )
                .await;
            }
        });
    }

    #[test]
    fn test_display_modes_propagate_full_output_buffer_lxtng() {
        asupersync::test_utils::run_test(|| async {
            let conn = fsqlite::Connection::open(":memory:").await.expect("open");
            let rows = conn.query("SELECT x'ff', NULL, ''; ").await.expect("rows");
            for mode in ALL_OUTPUT_MODE_NAMES {
                let mut full_buffer = &mut [][..];
                let error =
                    super::write_rows(&rows, None, &options_for_mode(mode), &mut full_buffer)
                        .expect_err("a full output buffer must report write failure");
                assert_eq!(error.kind(), io::ErrorKind::WriteZero, "mode {mode}");
            }
            conn.close().await.expect("close");
        });
    }

    #[test]
    fn test_shell_shutdown_checkpoints_commits_and_rolls_back_open_writes_uo4uk() {
        asupersync::test_utils::run_test(|| async {
            for (case, ending, expected_exit) in [
                ("eof", "", 0),
                ("quit", ".quit\n", 0),
                ("command", "", 0),
                ("init_exit", ".quit\n", 0),
                ("init_error", "SELECT missing_shutdown_column;\n", 1),
                ("script_error", "SELECT missing_shutdown_column;\n", 1),
                ("switch", ".open :memory:\nSELECT 77;\n", 0),
                ("failed_switch", "", 0),
            ] {
                let dir = tempfile::tempdir().expect("tempdir");
                let path = dir.path().join("shell.db");
                let ending = if case == "failed_switch" {
                    format!(
                        ".open '{}'\nSELECT id FROM shutdown_rows ORDER BY id;\n",
                        dir.path().join("missing-parent/other.db").display()
                    )
                } else {
                    ending.to_owned()
                };
                let script = format!(
                    "PRAGMA journal_mode=WAL;\nPRAGMA wal_autocheckpoint=0;\n\
                     CREATE TABLE shutdown_rows(id INTEGER PRIMARY KEY, value TEXT);\n\
                     INSERT INTO shutdown_rows VALUES(1, 'committed');\n\
                     BEGIN;\nINSERT INTO shutdown_rows VALUES(2, 'must roll back');\n{ending}"
                );
                let mut args = vec![OsString::from("fsqlite"), path.clone().into_os_string()];
                let input_bytes = if case.starts_with("init_") {
                    let init = dir.path().join("init.sql");
                    fs::write(&init, &script).expect("write init script");
                    args.extend([OsString::from("--init"), init.into_os_string()]);
                    // An init exit or error must bypass this failing command.
                    args.extend([
                        OsString::from("-c"),
                        OsString::from("SELECT missing_after_init;"),
                    ]);
                    Vec::new()
                } else if case == "command" {
                    args.extend([OsString::from("-c"), OsString::from(script)]);
                    Vec::new()
                } else {
                    script.into_bytes()
                };
                let mut input = Cursor::new(input_bytes);
                let mut out = Vec::new();
                let mut err = Vec::new();
                let mut shell_options = ShellOptions::batch();
                shell_options.fail_on_error = case != "failed_switch";
                let exit =
                    run_with_shell_options(args, &mut input, &mut out, &mut err, shell_options)
                        .await;
                assert_eq!(exit, expected_exit, "case={case}, stderr={err:?}");
                if case == "failed_switch" {
                    assert!(!err.is_empty(), "failed open must report an error");
                    assert!(out.ends_with(b"1\n2\n"), "old transaction lost: {out:?}");
                } else if expected_exit == 0 {
                    assert!(err.is_empty(), "case={case}, stderr={err:?}");
                } else {
                    assert!(String::from_utf8_lossy(&err).contains("missing_shutdown_column"));
                    assert!(!String::from_utf8_lossy(&err).contains("missing_after_init"));
                }
                // Copy only the main file: a successful oracle read proves
                // the close checkpoint, not recovery by consulting the WAL.
                let checkpoint_image = dir.path().join("checkpoint-image.db");
                fs::copy(&path, &checkpoint_image).expect("copy main database only");
                for oracle_path in [&checkpoint_image, &path] {
                    let oracle = rusqlite::Connection::open(oracle_path).expect("stock reopen");
                    let rows: Vec<(i64, String)> = oracle
                        .prepare("SELECT id, value FROM shutdown_rows ORDER BY id")
                        .unwrap_or_else(|error| {
                            panic!("case={case}, path={oracle_path:?}: {error}")
                        })
                        .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
                        .expect("stock query")
                        .collect::<Result<_, _>>()
                        .expect("stock rows");
                    assert_eq!(rows, [(1, "committed".to_owned())], "case={case}");
                    let integrity: String = oracle
                        .query_row("PRAGMA integrity_check", [], |row| row.get(0))
                        .expect("stock integrity");
                    assert_eq!(integrity, "ok", "case={case}");
                }
                eprintln!(
                    "event=shell_shutdown_verified case={case} rows=1 checkpoint=true rollback=true"
                );
            }
        });
    }

    #[test]
    fn test_mode_quote_renders_sql_literals_with_comma_separator() {
        // `.mode quote` matches sqlite3: SQL-quoted header names, text `'..'`
        // (with `''` escaping), NULL bare, blob `X'..'`, numbers bare, comma sep.
        asupersync::test_utils::run_test(|| async {
            let mut input = Cursor::new(
                b".mode quote\n\
.headers on\n\
SELECT 1 AS one, 'a''b' AS two, NULL AS three, x'01' AS four;\n\
.quit\n"
                    .to_vec(),
            );
            let mut out = Vec::new();
            let mut err = Vec::new();
            let args = vec![OsString::from("fsqlite")];

            let exit_code = run(args, &mut input, &mut out, &mut err).await;

            assert_eq!(exit_code, 0);
            assert!(err.is_empty(), "unexpected stderr: {:?}", err);
            let stdout = String::from_utf8(out).expect("stdout should be utf-8");
            assert!(
                stdout.contains("'one','two','three','four'"),
                "expected SQL-quoted header row, got: {stdout}",
            );
            assert!(
                stdout.contains("1,'a''b',NULL,X'01'"),
                "expected quote-mode SQL-literal value row, got: {stdout}",
            );
        });
    }

    #[test]
    fn test_mode_quote_blob_hex_is_lowercase() {
        // bd-7p5z3(b): sqlite3 `.mode quote` emits blob hex in lowercase
        // (`X'0aff'`) so oracle byte-diff tooling compares cleanly; the other
        // SQL-literal display modes stay uppercase.
        asupersync::test_utils::run_test(|| async {
            let mut input = Cursor::new(
                b".mode quote\n\
SELECT x'0aff' AS b;\n\
.quit\n"
                    .to_vec(),
            );
            let mut out = Vec::new();
            let mut err = Vec::new();
            let args = vec![OsString::from("fsqlite")];

            let exit_code = run(args, &mut input, &mut out, &mut err).await;

            assert_eq!(exit_code, 0);
            assert!(err.is_empty(), "unexpected stderr: {:?}", err);
            let stdout = String::from_utf8(out).expect("stdout should be utf-8");
            assert!(
                stdout.contains("X'0aff'"),
                "expected lowercase blob hex in quote mode, got: {stdout}",
            );
            assert!(
                !stdout.contains("X'0AFF'"),
                "quote mode must not emit uppercase blob hex, got: {stdout}",
            );
        });
    }

    /// bd-7p5z3(b): SQL expressions the `.mode quote` REAL keepers render, one
    /// `SELECT` (one output line) each. The flag marks values whose `%!.20g`
    /// text is identical across SQLite's float-to-text rewrites (3.45 Dekker
    /// double-double, 3.51 widened landing zone, 3.53 exact `Fp2Convert10`):
    /// short exact binary fractions, integer-valued reals, exponent-form
    /// powers of ten, infinities. Everything else is byte-exact only against
    /// a 3.53+ shell.
    const QUOTE_MODE_REAL_CORPUS: &[(&str, bool)] = &[
        ("0.1", false),
        ("-0.1", false),
        ("3.14159", false),
        ("0.1 + 0.2", false),
        ("2.0 / 3.0", false),
        ("0.9999999999999999", false),
        ("1.0", true),
        ("100.0", true),
        ("-2.5", true),
        ("0.5", true),
        ("1.25", true),
        ("0.0", true),
        ("-0.0", true),
        ("1.5e10", true),
        ("123456789012345678.0", true),
        ("1e15", true),
        ("1e19", true),
        ("1e20", true),
        ("1e21", true),
        ("0.0001", false),
        ("0.00001", false),
        ("1e-7", false),
        ("1e300", false),
        ("-1e-300", false),
        ("5e-324", false),
        ("2.2250738585072014e-308", false),
        ("1.7976931348623157e308", false),
        ("49.47", false),
        ("1e999", true),
        ("-1e999", true),
        ("1.5, 'x', NULL, x'0aff', 7", true),
    ];

    fn quote_mode_script() -> Vec<u8> {
        let mut script = String::from(".mode quote\n");
        for (expr, _) in QUOTE_MODE_REAL_CORPUS {
            script.push_str("SELECT ");
            script.push_str(expr);
            script.push_str(";\n");
        }
        script.into_bytes()
    }

    /// Runs the quote-mode corpus through the fsqlite shell (batch mode, so
    /// stdout carries only result rows) and returns one line per `SELECT`.
    async fn fsqlite_quote_mode_lines() -> Vec<String> {
        let mut input = Cursor::new(quote_mode_script());
        let mut out = Vec::new();
        let mut err = Vec::new();
        let args = vec![OsString::from("fsqlite")];
        let exit_code =
            run_with_shell_options(args, &mut input, &mut out, &mut err, ShellOptions::batch())
                .await;
        assert_eq!(exit_code, 0, "stderr: {}", String::from_utf8_lossy(&err));
        assert!(err.is_empty(), "unexpected stderr: {:?}", err);
        let stdout = String::from_utf8(out).expect("stdout should be utf-8");
        let lines: Vec<String> = stdout.lines().map(str::to_owned).collect();
        assert_eq!(
            lines.len(),
            QUOTE_MODE_REAL_CORPUS.len(),
            "one quote-mode line per SELECT, got: {stdout}"
        );
        lines
    }

    /// bd-7p5z3(b): `.mode quote` REAL rendering is sqlite3's `%!.20g`
    /// (shell.c `MODE_Quote`), differential against the bundled stock library
    /// (rusqlite, the workspace conformance oracle) evaluating the same
    /// `printf('%!.20g', <expr>)` the shell calls — byte for byte, every entry.
    #[test]
    fn test_mode_quote_reals_match_stock_printf_20g_bd_7p5z3() {
        asupersync::test_utils::run_test(|| async {
            let lines = fsqlite_quote_mode_lines().await;

            let oracle = rusqlite::Connection::open_in_memory().expect("stock in-memory oracle");
            for ((expr, _), line) in QUOTE_MODE_REAL_CORPUS.iter().zip(&lines) {
                // The mixed row exercises the non-REAL branches; stock renders
                // it as one quote-mode line too, so compare the shell shape.
                let expected: String = if expr.contains(',') {
                    "1.5,'x',NULL,X'0aff',7".to_owned()
                } else {
                    oracle
                        .query_row(&format!("SELECT printf('%!.20g', {expr})"), [], |row| {
                            row.get(0)
                        })
                        .expect("stock printf('%!.20g')")
                };
                assert_eq!(line, &expected, "`.mode quote` rendering of SELECT {expr}");
            }

            // Discriminator: the pre-fix renderer reused the 17-digit
            // REAL-to-TEXT form (`0.1`); stock's quote mode spells out the
            // stored double (`0.1000000000000000056`) so the text round-trips.
            assert_ne!(
                lines[0], "0.1",
                "quote mode must not reuse the 17-digit display form"
            );
            assert!(
                lines[0].starts_with("0.100000000000000005"),
                "expected stock's full-precision 0.1, got {}",
                lines[0]
            );
        });
    }

    /// bd-7p5z3(b): the same corpus through the system `sqlite3` shell itself.
    /// Byte-exact for every entry when that shell is 3.53+ (the exact
    /// `Fp2Convert10` decode fsqlite ports); older shells differ in the last
    /// digits of long expansions, so only the version-stable entries are
    /// compared there and the skipped ones are named on stderr. Skips with a
    /// message when no `sqlite3` binary is on PATH.
    /// The system `sqlite3` shell's `(major, minor, full --version line)`, or
    /// `None` (with a SKIP note on stderr) when there is no usable binary on
    /// PATH — the stock-shell differentials below then do not run.
    fn system_sqlite3_version() -> Option<(u32, u32, String)> {
        let Ok(version_output) = std::process::Command::new("sqlite3")
            .arg("--version")
            .output()
        else {
            eprintln!("SKIP: no `sqlite3` binary on PATH; stock shell differential not run");
            return None;
        };
        if !version_output.status.success() {
            eprintln!("SKIP: `sqlite3 --version` failed; stock shell differential not run");
            return None;
        }
        let version_text = String::from_utf8_lossy(&version_output.stdout)
            .trim()
            .to_owned();
        let mut version_parts = version_text
            .split_whitespace()
            .next()
            .unwrap_or_default()
            .split('.')
            .map(|part| part.parse::<u32>().unwrap_or(0));
        let major = version_parts.next().unwrap_or(0);
        let minor = version_parts.next().unwrap_or(0);
        Some((major, minor, version_text))
    }

    /// Pipes `script` through the system `sqlite3` shell on a fresh in-memory
    /// database and returns its exit status, stdout and stderr.
    fn system_sqlite3_output(script: &[u8]) -> std::process::Output {
        let mut child = std::process::Command::new("sqlite3")
            .arg(":memory:")
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            .spawn()
            .expect("spawn sqlite3");
        {
            use std::io::Write as _;
            let mut stdin = child.stdin.take().expect("sqlite3 stdin");
            stdin.write_all(script).expect("write script to sqlite3");
        }
        child.wait_with_output().expect("sqlite3 output")
    }

    /// [`system_sqlite3_output`]'s stdout, for a script the stock shell runs
    /// without error.
    fn system_sqlite3_stdout(script: &[u8]) -> Vec<u8> {
        let stock = system_sqlite3_output(script);
        assert!(
            stock.status.success(),
            "sqlite3 failed: {}",
            String::from_utf8_lossy(&stock.stderr)
        );
        stock.stdout
    }

    #[test]
    fn test_mode_quote_matches_system_sqlite3_shell_bd_7p5z3() {
        let Some((major, minor, version_text)) = system_sqlite3_version() else {
            return;
        };
        let exact_float_decode = (major, minor) >= (3, 53);

        let stock_stdout = system_sqlite3_stdout(&quote_mode_script());
        let stock_lines: Vec<String> = String::from_utf8_lossy(&stock_stdout)
            .lines()
            .map(str::to_owned)
            .collect();
        assert_eq!(
            stock_lines.len(),
            QUOTE_MODE_REAL_CORPUS.len(),
            "sqlite3 {version_text} printed an unexpected number of quote-mode lines"
        );

        asupersync::test_utils::run_test(|| async {
            let fsqlite_lines = fsqlite_quote_mode_lines().await;
            for (((expr, stable), stock_line), fsqlite_line) in QUOTE_MODE_REAL_CORPUS
                .iter()
                .zip(&stock_lines)
                .zip(&fsqlite_lines)
            {
                if exact_float_decode || *stable {
                    assert_eq!(
                        fsqlite_line, stock_line,
                        "`.mode quote` SELECT {expr}: fsqlite vs sqlite3 {version_text}"
                    );
                } else {
                    eprintln!(
                        "NOTE: sqlite3 {version_text} predates the 3.53 float decode; \
                         SELECT {expr} is compared against the bundled oracle only \
                         (shell printed {stock_line}, fsqlite {fsqlite_line})"
                    );
                }
            }
        });
    }

    /// bd-zy4es: one script exercising every display mode the shell shares with
    /// sqlite3 — `list` (bare `|`, unquoted text, empty NULL, raw blob bytes),
    /// `column`, `line`, `tabs`, `csv`, with and without headers. The reals are
    /// short exact binary fractions so their text is identical on every SQLite
    /// version. The CSV quoting and raw-byte boundary corpus is covered by
    /// the separate bd-lxtng guards. `tabs` runs before `csv` because the stock
    /// shell keeps CSV's CRLF row separator for later modes.
    const DISPLAY_MODE_SCRIPT: &str = concat!(
        "CREATE TABLE t(id INTEGER, name TEXT, note TEXT, b BLOB, r REAL, n);\n",
        "INSERT INTO t VALUES(1, 'plain', 'it''s \"quoted\"', x'4142', 1.5, NULL);\n",
        "INSERT INTO t VALUES(2, 'has|pipe', 'tab\there', x'0a41', -2.5, NULL);\n",
        "INSERT INTO t VALUES(3, 'z', 'a,b', x'43', 100.0, 7);\n",
        ".mode list\n",
        "SELECT id, name, note, b, r, n FROM t ORDER BY id;\n",
        "SELECT NULL, '', 'NULL', x'';\n",
        ".headers on\n",
        "SELECT id, name FROM t WHERE id = 1;\n",
        ".mode column\n",
        "SELECT id, name, r, n FROM t ORDER BY id;\n",
        ".mode line\n",
        "SELECT id, name AS a_longer_name, r, n FROM t WHERE id <= 2 ORDER BY id;\n",
        ".mode tabs\n",
        "SELECT id, name, note, r, n FROM t ORDER BY id;\n",
        ".mode csv\n",
        "SELECT id, name, b, r, n FROM t ORDER BY id;\n",
    );

    /// Byte-exact stdout of `sqlite3 :memory: < DISPLAY_MODE_SCRIPT` — identical
    /// on sqlite3 3.46.1 (Linux) and 3.51.0 (macOS). Note the blob `x'0a41'`
    /// printed as its raw bytes (a line break then `A`), the empty NULL cells,
    /// the right-aligned `line` names and the padded `column` cells.
    const DISPLAY_MODE_STOCK_OUTPUT: &str = concat!(
        "1|plain|it's \"quoted\"|AB|1.5|\n",
        "2|has|pipe|tab\there|\n",
        "A|-2.5|\n",
        "3|z|a,b|C|100.0|7\n",
        "||NULL|\n",
        "id|name\n",
        "1|plain\n",
        "id  name      r      n\n",
        "--  --------  -----  -\n",
        "1   plain     1.5     \n",
        "2   has|pipe  -2.5    \n",
        "3   z         100.0  7\n",
        "           id = 1\n",
        "a_longer_name = plain\n",
        "            r = 1.5\n",
        "            n = \n",
        "\n",
        "           id = 2\n",
        "a_longer_name = has|pipe\n",
        "            r = -2.5\n",
        "            n = \n",
        "id\tname\tnote\tr\tn\n",
        "1\tplain\tit's \"quoted\"\t1.5\t\n",
        "2\thas|pipe\ttab\there\t-2.5\t\n",
        "3\tz\ta,b\t100.0\t7\n",
        "id,name,b,r,n\r\n",
        "1,plain,AB,1.5,\r\n",
        "2,has|pipe,\"\nA\",-2.5,\r\n",
        "3,z,C,100.0,7\r\n",
    );

    /// bd-zy4es: `list`/`column`/`line`/`tabs`/`csv` output is byte-identical
    /// to the sqlite3 shell's. The fsqlite shell must reproduce the pinned stock
    /// output, and when a `sqlite3` binary is on PATH (3.33+, the modern
    /// `column` layout) that binary must reproduce it too, closing the
    /// fsqlite == stock differential live.
    #[test]
    fn test_display_modes_match_stock_sqlite3_shell_bd_zy4es() {
        asupersync::test_utils::run_test(|| async {
            let mut input = Cursor::new(DISPLAY_MODE_SCRIPT.as_bytes().to_vec());
            let mut out = Vec::new();
            let mut err = Vec::new();
            let args = vec![OsString::from("fsqlite")];
            let exit_code =
                run_with_shell_options(args, &mut input, &mut out, &mut err, ShellOptions::batch())
                    .await;
            assert_eq!(exit_code, 0, "stderr: {}", String::from_utf8_lossy(&err));
            assert!(err.is_empty(), "unexpected stderr: {:?}", err);
            let stdout = String::from_utf8(out).expect("stdout should be utf-8");
            assert_eq!(
                stdout, DISPLAY_MODE_STOCK_OUTPUT,
                "fsqlite display modes must print exactly what the sqlite3 shell prints"
            );
        });

        let Some((major, minor, version_text)) = system_sqlite3_version() else {
            return;
        };
        if (major, minor) < (3, 33) {
            eprintln!(
                "SKIP: sqlite3 {version_text} predates the 3.33 column-mode layout; \
                 live stock differential not run"
            );
            return;
        }
        let stock_stdout = system_sqlite3_stdout(DISPLAY_MODE_SCRIPT.as_bytes());
        assert_eq!(
            String::from_utf8_lossy(&stock_stdout),
            DISPLAY_MODE_STOCK_OUTPUT,
            "system sqlite3 {version_text} disagrees with the pinned stock output"
        );
    }

    /// Display output preserves blob bytes and stock's NUL termination.
    #[test]
    fn test_render_display_value_is_bare_text_bd_zy4es() {
        use fsqlite::SqliteValue;

        assert_eq!(render_display_value(&SqliteValue::Null).as_ref(), b"");
        assert_eq!(
            render_display_value(&SqliteValue::from("it's")).as_ref(),
            b"it's"
        );
        assert_eq!(render_display_value(&SqliteValue::from("")).as_ref(), b"");
        assert_eq!(
            render_display_value(&SqliteValue::Integer(-7)).as_ref(),
            b"-7"
        );
        assert_eq!(
            render_display_value(&SqliteValue::Float(0.1 + 0.2)).as_ref(),
            b"0.30000000000000004"
        );
        assert_eq!(
            render_display_value(&SqliteValue::from(b"AB".to_vec())).as_ref(),
            b"AB"
        );
        assert_eq!(
            render_display_value(&SqliteValue::from(vec![0xff, b'A', 0, b'B'])).as_ref(),
            b"\xffA"
        );
    }

    #[test]
    fn test_headers_alias_toggles_header_output() {
        asupersync::test_utils::run_test(|| async {
            let mut input = Cursor::new(
                b".mode column\n\
.headers on\n\
SELECT 1 AS one, 'x' AS two;\n\
.quit\n"
                    .to_vec(),
            );
            let mut out = Vec::new();
            let mut err = Vec::new();
            let args = vec![OsString::from("fsqlite")];

            let exit_code = run(args, &mut input, &mut out, &mut err).await;

            assert_eq!(exit_code, 0);
            assert!(err.is_empty(), "unexpected stderr: {:?}", err);
            let stdout = String::from_utf8(out).expect("stdout should be utf-8");
            assert!(
                stdout.contains("one") && stdout.contains("two"),
                "expected .headers alias to enable column headers, got: {stdout}",
            );
        });
    }

    #[test]
    fn test_command_mode_dot_schema_supports_filtering() {
        asupersync::test_utils::run_test(|| async {
            let path = unique_temp_path("fsqlite_cli_schema", "db");
            let path_text = path.to_string_lossy().into_owned();
            let conn = fsqlite::Connection::open(path_text.clone())
                .await
                .expect("connection should open");
            conn.query("CREATE TABLE widgets(id INTEGER PRIMARY KEY, name TEXT);")
                .await
                .expect("create widgets table");
            conn.query("CREATE TABLE gadgets(id INTEGER PRIMARY KEY, name TEXT);")
                .await
                .expect("create gadgets table");
            drop(conn);

            let mut input = Cursor::new(Vec::<u8>::new());
            let mut out = Vec::new();
            let mut err = Vec::new();
            let args = vec![
                OsString::from("fsqlite"),
                OsString::from(path_text),
                OsString::from("-c"),
                OsString::from(".schema widgets"),
            ];

            let exit_code = run(args, &mut input, &mut out, &mut err).await;
            let _ = fs::remove_file(&path);

            assert_eq!(exit_code, 0);
            assert!(err.is_empty(), "unexpected stderr: {:?}", err);

            let stdout = String::from_utf8(out).expect("output should be utf-8");
            assert!(
                stdout.contains("CREATE TABLE widgets"),
                "expected widgets schema in output, got: {stdout}",
            );
            assert!(
                !stdout.contains("CREATE TABLE gadgets"),
                "unexpected gadgets schema in filtered output: {stdout}",
            );
        });
    }

    #[test]
    fn test_repl_dump_command_emits_schema_and_escaped_values() {
        asupersync::test_utils::run_test(|| async {
            let mut input = Cursor::new(
            b"CREATE TABLE notes(id INTEGER PRIMARY KEY, name TEXT, payload BLOB, note TEXT);\n\
INSERT INTO notes VALUES(1, 'O''Malley', x'0102', NULL);\n\
.dump\n\
.quit\n"
                .to_vec(),
        );
            let mut out = Vec::new();
            let mut err = Vec::new();
            let args = vec![OsString::from("fsqlite")];

            let exit_code = run(args, &mut input, &mut out, &mut err).await;

            assert_eq!(exit_code, 0);
            assert!(err.is_empty(), "unexpected stderr: {:?}", err);

            let stdout = String::from_utf8(out).expect("output should be utf-8");
            assert!(
                stdout.contains("BEGIN TRANSACTION;"),
                "expected transaction header in dump, got: {stdout}",
            );
            assert!(
                stdout.contains("CREATE TABLE notes"),
                "expected table DDL in dump, got: {stdout}",
            );
            assert!(
                stdout.contains("INSERT INTO notes VALUES(1,'O''Malley',X'0102',NULL);"),
                "expected escaped INSERT in dump, got: {stdout}",
            );
            assert!(
                stdout.contains("COMMIT;"),
                "expected transaction trailer in dump, got: {stdout}",
            );
        });
    }

    #[test]
    #[cfg(feature = "fts5")]
    fn test_dump_restores_fts5_postings_rowids_and_actual_shadow_tables() {
        asupersync::test_utils::run_test(|| async {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("fts.db");
            let source = rusqlite::Connection::open(&path).unwrap();
            source
                .execute_batch(
                    "CREATE TABLE My_docs_content(v);
                 INSERT INTO My_docs_content VALUES(73);
                 CREATE VIRTUAL TABLE Books USING fts5(body);
                 INSERT INTO Books(rowid,body) VALUES(4,'first needle'),(91,'other');
                 CREATE VIRTUAL TABLE My_docs USING fts5(body,content='');
                 INSERT INTO My_docs(rowid,body) VALUES(27,'hidden needle'),(61,'other');",
                )
                .unwrap();
            let reader = Connection::open(path.to_str().unwrap()).await.unwrap();
            reader.execute_batch("CREATE TEMP TABLE Books_config(k,v); INSERT INTO temp.Books_config VALUES('wrong',0);").await.unwrap();
            for filter in [None, Some("My_docs"), Some("My_docs%")] {
                let mut bytes = Vec::new();
                super::write_dump(&reader, filter, false, &mut bytes)
                    .await
                    .unwrap();
                let sql = std::str::from_utf8(&bytes).unwrap();
                let stock = rusqlite::Connection::open_in_memory().unwrap();
                stock.execute_batch(sql).unwrap();
                let native = Connection::open(":memory:").await.unwrap();
                native.execute_batch(sql).await.unwrap();
                let mut checks = vec![
                    ("SELECT rowid FROM My_docs WHERE My_docs MATCH 'needle'", 27),
                    ("SELECT rowid FROM My_docs WHERE My_docs MATCH 'other'", 61),
                    (
                        "SELECT count(*) FROM sqlite_schema WHERE name='My_docs_content'",
                        i64::from(filter != Some("My_docs")),
                    ),
                ];
                if filter != Some("My_docs") {
                    checks.push(("SELECT v FROM My_docs_content", 73));
                }
                if filter.is_none() {
                    checks.push(("SELECT rowid FROM Books WHERE Books MATCH 'needle' AND body='first needle'", 4));
                }
                for (query, expected) in checks {
                    assert_eq!(
                        stock.query_row(query, [], |r| r.get::<_, i64>(0)).unwrap(),
                        expected,
                        "{query}"
                    );
                    assert_eq!(
                        native.query_row(query).await.unwrap().get(0),
                        Some(&fsqlite::SqliteValue::Integer(expected)),
                        "{query}"
                    );
                }
            }
        });
    }

    #[test]
    #[cfg(feature = "fts5")]
    fn test_filtered_fts5_dump_checks_catalog_shadow_ownership() {
        asupersync::test_utils::run_test(|| async {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("shadow-ownership.db");
            {
                let stock = rusqlite::Connection::open(&path).unwrap();
                stock.execute_batch(
                    "CREATE VIRTUAL TABLE legacy_docs USING fts5(body, columnsize=0);
                     CREATE TABLE legacy_docs_docsize(note TEXT);
                     INSERT INTO legacy_docs_docsize VALUES ('unrelated user data');
                     CREATE VIRTUAL TABLE current_docs USING fts5(body, columnsize=0, columnsize=1);
                     INSERT INTO current_docs VALUES ('search term');
                     PRAGMA writable_schema=ON;
                     UPDATE sqlite_schema
                        SET sql='CREATE VIRTUAL TABLE legacy_docs USING fts5(body, columnsize=0, columnsize=1)'
                      WHERE name='legacy_docs';",
                )
                .unwrap();
            }
            let reader = Connection::open(path.to_str().unwrap()).await.unwrap();
            for (filter, expected_relation, present) in [
                (Some("legacy_docs"), "legacy_docs_docsize", false),
                (Some("current_docs"), "current_docs_docsize", true),
                (None, "unrelated user data", true),
            ] {
                let mut bytes = Vec::new();
                super::write_dump(&reader, filter, false, &mut bytes)
                    .await
                    .unwrap();
                let sql = std::str::from_utf8(&bytes).unwrap();
                assert_eq!(
                    sql.contains(expected_relation),
                    present,
                    "{filter:?}: {sql}"
                );
            }
        });
    }

    #[test]
    #[cfg(feature = "rtree")]
    fn test_dump_restores_split_rtree_across_page_sizes() {
        asupersync::test_utils::run_test(|| async {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("spatial.db");
            let source = rusqlite::Connection::open(&path).unwrap();
            source
                .execute_batch(
                    "PRAGMA page_size=512;
                 CREATE VIRTUAL TABLE bounds USING rtree_i32(id,lo,hi,+label);
                 WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<180)
                 INSERT INTO bounds SELECT 3*i,i,i,'point-'||i FROM n;
                 CREATE TABLE bounds_notes(v);",
                )
                .unwrap();
            assert!(
                source
                    .query_row("SELECT count(*) FROM bounds_node", [], |r| r
                        .get::<_, i64>(0))
                    .unwrap()
                    > 1
            );
            let reader = Connection::open(path.to_str().unwrap()).await.unwrap();
            let mut bytes = Vec::new();
            super::write_dump(&reader, Some("bounds"), false, &mut bytes)
                .await
                .unwrap();
            let sql = std::str::from_utf8(&bytes).unwrap();
            let stock = rusqlite::Connection::open_in_memory().unwrap();
            let native = Connection::open(":memory:").await.unwrap();
            stock.execute_batch(sql).unwrap();
            native.execute_batch(sql).await.unwrap();
            let add_point = "INSERT INTO bounds VALUES(9000,40,45,'new')";
            stock.execute_batch(add_point).unwrap();
            native.execute(add_point).await.unwrap();
            for (query, expected) in [
                ("SELECT count(*) FROM bounds", 181),
                (
                    "SELECT id FROM bounds WHERE lo<=42 AND hi>=42 AND label='point-42'",
                    126,
                ),
                ("SELECT count(*) FROM bounds WHERE lo<=42 AND hi>=42", 2),
                (
                    "SELECT count(*) FROM sqlite_schema WHERE name='bounds_notes'",
                    0,
                ),
            ] {
                assert_eq!(
                    stock.query_row(query, [], |r| r.get::<_, i64>(0)).unwrap(),
                    expected,
                    "{query}"
                );
                assert_eq!(
                    native.query_row(query).await.unwrap().get(0),
                    Some(&fsqlite::SqliteValue::Integer(expected)),
                    "{query}"
                );
            }
        });
    }

    #[test]
    #[cfg(feature = "fts5")]
    fn test_dump_preserves_typed_contentless_unindexed_storage() {
        asupersync::test_utils::run_test(|| async {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("sparse.db");
            let source = rusqlite::Connection::open(&path).unwrap();
            source.execute_batch(
                "CREATE VIRTUAL TABLE docs USING fts5(title, tag UNINDEXED, body, cost UNINDEXED,
                      content='', contentless_unindexed=1);
                 INSERT INTO docs(rowid,title,tag,body,cost) VALUES(10,'needle',17,'more',X'00FF');"
            ).unwrap();
            let reader = Connection::open(path.to_str().unwrap()).await.unwrap();
            let mut bytes = Vec::new();
            super::write_dump(&reader, Some("docs"), false, &mut bytes)
                .await
                .unwrap();
            let sql = std::str::from_utf8(&bytes).unwrap();
            let stock = rusqlite::Connection::open_in_memory().unwrap();
            stock.execute_batch(sql).unwrap();
            let native = Connection::open(":memory:").await.unwrap();
            native.execute_batch(sql).await.unwrap();
            let physical = "SELECT id FROM docs_content WHERE typeof(c1)='integer' AND c1=17
                                 AND typeof(c3)='blob' AND c3=X'00FF'";
            let hit = "SELECT rowid FROM docs WHERE docs MATCH 'needle'";
            for query in [physical, hit] {
                assert_eq!(
                    stock.query_row(query, [], |r| r.get::<_, i64>(0)).unwrap(),
                    10
                );
                assert_eq!(
                    native.query_row(query).await.unwrap().get(0),
                    Some(&fsqlite::SqliteValue::Integer(10))
                );
            }
            let logical =
                "SELECT rowid FROM docs WHERE typeof(tag)='integer' AND tag=17 AND cost=X'00FF'";
            assert_eq!(
                native.query_row(logical).await.unwrap().get(0),
                Some(&fsqlite::SqliteValue::Integer(10))
            );
            assert_eq!(
                stock
                    .query_row(logical, [], |r| r.get::<_, i64>(0))
                    .unwrap(),
                10
            );
        });
    }

    #[test]
    #[cfg(feature = "fts5")]
    fn test_fts5_contentless_unindexed_cross_engine_writes() {
        asupersync::test_utils::run_test(|| async {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("typed.db");
            let db = Connection::open(path.to_str().unwrap()).await.unwrap();
            db.execute_batch(
                "CREATE VIRTUAL TABLE d USING fts5(title, tag UNINDEXED, content='', body,
                    cost UNINDEXED, contentless_unindexed=1, contentless_delete=1);
                 INSERT INTO d(rowid,title,tag,body,cost) VALUES
                    (10,'needle',17,'hay',X'00FF'),(20,'needle',NULL,'other',NULL);
                 INSERT INTO d(title,tag,body,cost) VALUES('extra',1.25,'another','original');",
            )
            .await
            .unwrap();
            let hit = "SELECT rowid FROM d WHERE d MATCH 'needle' AND title IS NULL AND body IS NULL
                       AND typeof(tag)='integer' AND tag=17 AND typeof(cost)='blob' AND cost=X'00FF'";
            let missing =
                "SELECT rowid FROM d WHERE d MATCH 'needle' AND tag IS NULL AND cost IS NULL";
            for (sql, id) in [(hit, 10), (missing, 20)] {
                assert_eq!(
                    db.query_row(sql).await.unwrap().get(0),
                    Some(&fsqlite::SqliteValue::Integer(id))
                );
            }
            drop(db);
            let stock = rusqlite::Connection::open(&path).unwrap();
            for (sql, id) in [(hit, 10), (missing, 20)] {
                assert_eq!(
                    stock.query_row(sql, [], |r| r.get::<_, i64>(0)).unwrap(),
                    id
                );
            }
            stock
                .execute_batch("UPDATE d SET cost=X'FF00' WHERE rowid=21")
                .unwrap();
            drop(stock);
            let db = Connection::open(path.to_str().unwrap()).await.unwrap();
            db.execute_batch(
                "CREATE TEMP TABLE d_content(id INTEGER PRIMARY KEY,c1,c3);
                 INSERT INTO temp.d_content VALUES(21,'temporary','decoy');",
            )
            .await
            .unwrap();
            let edited = "SELECT rowid FROM d WHERE d MATCH 'extra' AND typeof(tag)='real' AND tag=1.25 AND cost=X'FF00'";
            assert_eq!(
                db.query_row(edited).await.unwrap().get(0),
                Some(&fsqlite::SqliteValue::Integer(21))
            );
            db.execute_batch(
                "BEGIN;
                 UPDATE d SET cost='transient' WHERE rowid=21;
                 ROLLBACK;",
            )
            .await
            .unwrap();
            assert_eq!(
                db.query_row(edited).await.unwrap().get(0),
                Some(&fsqlite::SqliteValue::Integer(21))
            );
            db.execute_batch(
                "UPDATE d SET cost='committed' WHERE rowid=21;
                 UPDATE d SET rowid=rowid+100,title='fresh',body='word' WHERE rowid=10;
                 DELETE FROM d WHERE rowid=20;
                 INSERT INTO d(d) VALUES('optimize');",
            )
            .await
            .unwrap();
            assert!(
                db.execute("UPDATE d SET rowid=21,title='bad',body='bad' WHERE rowid=110")
                    .await
                    .is_err()
            );
            assert_eq!(
                db.query_row("SELECT id FROM temp.d_content WHERE c1='temporary' AND c3='decoy'")
                    .await
                    .unwrap()
                    .get(0),
                Some(&fsqlite::SqliteValue::Integer(21))
            );
            drop(db);
            let stock = rusqlite::Connection::open(&path).unwrap();
            for (query, id) in [
                (
                    "SELECT rowid FROM d WHERE d MATCH 'extra' AND tag=1.25 AND cost='committed'",
                    21,
                ),
                (
                    "SELECT rowid FROM d WHERE d MATCH 'fresh' AND tag=17 AND cost=X'00FF'",
                    110,
                ),
                ("SELECT count(*) FROM d WHERE d MATCH 'needle'", 0),
                ("SELECT count(*) FROM d_content WHERE id=20", 0),
                ("SELECT count(*) FROM d_content WHERE id=10", 0),
            ] {
                assert_eq!(
                    stock.query_row(query, [], |r| r.get::<_, i64>(0)).unwrap(),
                    id,
                    "{query}"
                );
            }
        });
    }

    #[test]
    #[cfg(feature = "fts5")]
    fn test_fts5_sparse_insert_with_no_terms_or_docsize() {
        asupersync::test_utils::run_test(|| async {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("no-terms.db");
            let db = Connection::open(path.to_str().unwrap()).await.unwrap();
            db.execute_batch(
                "CREATE VIRTUAL TABLE s USING fts5(label UNINDEXED, w, content='',
                    columnsize=0, contentless_unindexed=1);
                 INSERT INTO s(label) VALUES(X'00FF');
                 INSERT INTO s(w,label) VALUES('needle',NULL);",
            )
            .await
            .unwrap();
            assert!(
                db.execute("INSERT OR REPLACE INTO s(rowid,w,label) VALUES(1,'wrong',7)")
                    .await
                    .is_err()
            );
            db.execute("UPDATE s SET label=17 WHERE rowid=2")
                .await
                .unwrap();
            db.execute_batch(
                "INSERT INTO s(rowid,w,label) VALUES(3,'removed',99);
                              INSERT INTO s(s,rowid,w) VALUES('delete',3,'removed');
                              CREATE VIRTUAL TABLE a USING fts5(k UNINDEXED,content='',
                                  contentless_unindexed=1,contentless_delete=1);
                              INSERT INTO a(k) VALUES(3),(4);
                              DELETE FROM a WHERE rowid=1;",
            )
            .await
            .unwrap();
            drop(db);
            let stock = rusqlite::Connection::open(&path).unwrap();
            for (sql, expected) in [
                ("SELECT rowid FROM s WHERE label=X'00FF'", 1),
                ("SELECT rowid FROM s WHERE s MATCH 'needle' AND label=17", 2),
                ("SELECT count(*) FROM s WHERE s MATCH 'wrong'", 0),
                ("SELECT count(*) FROM s WHERE s MATCH 'removed'", 0),
                ("SELECT count(*) FROM s_content WHERE id=3", 0),
                ("SELECT rowid FROM a WHERE k=4", 2),
                ("SELECT count(*) FROM a", 1),
            ] {
                assert_eq!(
                    stock.query_row(sql, [], |r| r.get::<_, i64>(0)).unwrap(),
                    expected
                );
            }
        });
    }

    #[test]
    #[cfg(feature = "fts5")]
    fn test_fts5_writes_preserve_ordinary_tables_with_shadow_suffixes() {
        asupersync::test_utils::run_test(|| async {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("ordinary.db");
            let db = Connection::open(path.to_str().unwrap()).await.unwrap();
            db.execute_batch(
                "CREATE TABLE s_content(v); INSERT INTO s_content VALUES('keep content');
                 CREATE TABLE s_docsize(v); INSERT INTO s_docsize VALUES('keep sizes');
                 CREATE VIRTUAL TABLE s USING fts5(body, content='', columnsize=0);",
            )
            .await
            .unwrap();
            for sql in [
                "INSERT INTO s(rowid,body) VALUES(1,'first')",
                "INSERT INTO s(rowid,body) VALUES(2,'second')",
                "INSERT INTO s(s) VALUES('delete-all')",
                "INSERT INTO s(rowid,body) VALUES(3,'third')",
            ] {
                db.execute(sql).await.unwrap();
                for (table, value) in [("s_content", "keep content"), ("s_docsize", "keep sizes")] {
                    let rows = db.query(&format!("SELECT v FROM {table}")).await.unwrap();
                    assert_eq!(rows.len(), 1, "{table} after {sql}");
                    assert_eq!(
                        rows[0].get(0),
                        Some(&fsqlite::SqliteValue::from(value)),
                        "{table} after {sql}"
                    );
                }
            }
            drop(db);
            let stock = rusqlite::Connection::open(&path).unwrap();
            assert_eq!(
                stock
                    .query_row("SELECT rowid FROM s WHERE s MATCH 'third'", [], |r| r
                        .get::<_, i64>(0))
                    .unwrap(),
                3
            );
            assert_eq!(
                stock
                    .query_row("SELECT count(*) FROM s WHERE s MATCH 'first'", [], |r| r
                        .get::<_, i64>(0))
                    .unwrap(),
                0
            );
            let db = Connection::open(path.to_str().unwrap()).await.unwrap();
            assert_eq!(
                db.query_row("SELECT rowid FROM s WHERE s MATCH 'third'")
                    .await
                    .unwrap()
                    .get(0),
                Some(&fsqlite::SqliteValue::Integer(3))
            );
        });
    }

    #[test]
    fn test_writable_schema_reset_reads_transaction_view_and_survives_rollback() {
        asupersync::test_utils::run_test(|| async {
            let db = Connection::open(":memory:").await.unwrap();
            db.execute_batch(
                "CREATE VIEW current_v AS SELECT 1 AS v;
                 BEGIN; SAVEPOINT original;
                 PRAGMA writable_schema=ON;
                 UPDATE sqlite_schema SET sql='CREATE VIEW current_v AS SELECT 2 AS v'
                   WHERE type='view' AND name='current_v';
                 PRAGMA writable_schema=RESET;",
            )
            .await
            .unwrap();
            for (sql, expected) in [
                ("", 2),
                ("ROLLBACK TO original; RELEASE original; COMMIT;", 1),
                (
                    "PRAGMA writable_schema=ON;
                  UPDATE sqlite_schema SET sql='CREATE VIEW current_v AS SELECT 3 AS v'
                    WHERE type='view' AND name='current_v';
                  PRAGMA writable_schema='RESET';",
                    3,
                ),
            ] {
                db.execute_batch(sql).await.unwrap();
                assert_eq!(
                    db.query_row("SELECT v FROM current_v")
                        .await
                        .unwrap()
                        .get(0),
                    Some(&fsqlite::SqliteValue::Integer(expected))
                );
                assert_eq!(
                    db.query_row("PRAGMA writable_schema").await.unwrap().get(0),
                    Some(&fsqlite::SqliteValue::Integer(0))
                );
            }
        });
    }

    #[test]
    fn test_catalog_commands_preserve_user_names_starting_with_sqlite() {
        asupersync::test_utils::run_test(|| async {
            let conn = fsqlite::Connection::open(":memory:").await.unwrap();
            conn.execute_batch(
                "CREATE TABLE sqlite3_notes(id INTEGER PRIMARY KEY AUTOINCREMENT, v);
                 INSERT INTO sqlite3_notes VALUES(7,'saved');
                 CREATE INDEX sqliteX_tag ON sqlite3_notes(v);
                 CREATE VIEW SQLiteView AS SELECT v FROM sqlite3_notes;
                 CREATE TABLE ordinary(v);",
            )
            .await
            .unwrap();

            for filter in [None, Some("sqlite%")] {
                let mut output = Vec::new();
                super::write_catalog_names(
                    &conn,
                    super::CatalogListing::Tables,
                    filter,
                    &mut output,
                )
                .await
                .unwrap();
                let tables: Vec<_> = std::str::from_utf8(&output)
                    .unwrap()
                    .split_whitespace()
                    .collect();
                assert!(tables.contains(&"sqlite3_notes"));
                assert!(tables.contains(&"SQLiteView"));
                assert!(!tables.contains(&"sqlite_sequence"));
                assert_eq!(tables.contains(&"ordinary"), filter.is_none());

                output.clear();
                super::write_schema(&conn, filter, false, &mut output)
                    .await
                    .unwrap();
                let schema = std::str::from_utf8(&output).unwrap();
                for name in ["sqlite3_notes", "sqliteX_tag", "SQLiteView"] {
                    assert!(schema.contains(name), "{schema}");
                }
                assert!(!schema.contains("sqlite_sequence"));

                output.clear();
                super::write_dump(&conn, filter, false, &mut output)
                    .await
                    .unwrap();
                let restored = rusqlite::Connection::open_in_memory().unwrap();
                restored
                    .execute_batch(std::str::from_utf8(&output).unwrap())
                    .unwrap();
                let result: (String, i64, i64) = restored
                    .query_row(
                        "SELECT v, (SELECT count(*) FROM SQLiteView),
                           (SELECT seq FROM sqlite_sequence WHERE name='sqlite3_notes')
                         FROM sqlite3_notes INDEXED BY sqliteX_tag WHERE id=7",
                        [],
                        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                    )
                    .unwrap();
                assert_eq!(result, (String::from("saved"), 1, 7));
            }
        });
    }

    #[test]
    fn test_dump_keeps_one_snapshot_while_a_wal_writer_commits() {
        struct DumpOutput {
            sql: Vec<u8>,
            writer: Option<rusqlite::Connection>,
        }

        impl io::Write for DumpOutput {
            fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
                self.sql.extend_from_slice(buf);
                if self.sql.ends_with(b"INSERT INTO a_head VALUES(0);\n")
                    && let Some(writer) = self.writer.take()
                {
                    writer
                        .execute_batch(
                            "BEGIN; UPDATE a_head SET v=1; UPDATE z_tail SET v=1;
                             CREATE INDEX after_dump_started ON z_tail(v); COMMIT;",
                        )
                        .map_err(io::Error::other)?;
                }
                Ok(buf.len())
            }

            fn flush(&mut self) -> io::Result<()> {
                Ok(())
            }
        }

        asupersync::test_utils::run_test(|| async {
            let directory = tempfile::tempdir().expect("temporary directory");
            let path = directory.path().join("concurrent.db");
            let writer = rusqlite::Connection::open(&path).expect("stock writer");
            writer
                .execute_batch(
                    "PRAGMA journal_mode=WAL;
                     CREATE TABLE a_head(v); CREATE TABLE z_tail(v);
                     INSERT INTO a_head VALUES(0); INSERT INTO z_tail VALUES(0);",
                )
                .expect("create source");
            let reader = fsqlite::Connection::open(path.to_str().unwrap())
                .await
                .expect("dump reader");
            let mut output = DumpOutput {
                sql: Vec::new(),
                writer: Some(writer),
            };
            super::write_dump(&reader, None, false, &mut output)
                .await
                .expect("dump beside stock writer");
            assert!(output.writer.is_none(), "the writer must run during output");
            let read = |db: &rusqlite::Connection| -> (i64, i64, i64) {
                db.query_row(
                    "SELECT (SELECT v FROM a_head), (SELECT v FROM z_tail),
                     (SELECT count(*) FROM sqlite_schema WHERE name='after_dump_started')",
                    [],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                )
                .expect("inspect generations and index")
            };
            assert_eq!(read(&rusqlite::Connection::open(&path).unwrap()), (1, 1, 1));
            let restored = rusqlite::Connection::open_in_memory().unwrap();
            restored
                .execute_batch(std::str::from_utf8(&output.sql).unwrap())
                .expect("restore dump");
            assert_eq!(read(&restored), (0, 0, 0));
            assert!(!reader.in_transaction());
        });
    }

    #[test]
    fn test_dump_releases_only_its_own_transaction_on_success_and_error() {
        asupersync::test_utils::run_test(|| async {
            let conn = fsqlite::Connection::open(":memory:").await.unwrap();
            conn.execute("CREATE TABLE t(v)").await.unwrap();
            let mut full_output: &mut [u8] = &mut [];
            assert!(
                super::write_dump(&conn, None, false, &mut full_output)
                    .await
                    .is_err()
            );
            assert!(!conn.in_transaction());
            conn.execute_batch("BEGIN; INSERT INTO t VALUES(41); SAVEPOINT caller;")
                .await
                .unwrap();
            conn.execute("INSERT INTO t VALUES(42)").await.unwrap();
            let mut dump = Vec::new();
            super::write_dump(&conn, Some("t"), false, &mut dump)
                .await
                .unwrap();
            let restored = rusqlite::Connection::open_in_memory().unwrap();
            restored
                .execute_batch(std::str::from_utf8(&dump).unwrap())
                .unwrap();
            assert_eq!(
                restored
                    .query_row("SELECT sum(v) FROM t", [], |row| row.get::<_, i64>(0))
                    .unwrap(),
                83
            );
            assert!(
                super::write_dump(&conn, None, false, &mut full_output)
                    .await
                    .is_err()
            );
            conn.execute_batch("ROLLBACK TO caller; RELEASE caller; ROLLBACK;")
                .await
                .expect("caller still owns its savepoint and transaction");
            assert_eq!(
                conn.query_row("SELECT count(*) FROM t")
                    .await
                    .unwrap()
                    .get(0),
                Some(&fsqlite::SqliteValue::Integer(0))
            );
        });
    }

    #[test]
    fn test_dump_restores_exact_text_bytes_in_stock_and_fsqlite() {
        asupersync::test_utils::run_test(|| async {
            let directory = tempfile::tempdir().expect("temporary directory");
            let path = directory.path().join("text.db");
            {
                let stock = rusqlite::Connection::open(&path).expect("create source file");
                stock
                    .execute_batch(
                        "CREATE TABLE t(v);
                         INSERT INTO t VALUES (CAST(X'410042' AS TEXT)), (CAST(X'00' AS TEXT)),
                           (CAST(X'804127FF' AS TEXT)), (CAST(X'FF0080' AS TEXT)),
                           (CAST(X'410D0A42' AS TEXT)), ('é''s'), (''),
                           (X'FF0080'), (X''), (NULL),
                           ('~0' || char(0) || '~r' || char(13) || '~e''~é');",
                    )
                    .expect("populate source");
            }
            let mut dump = Vec::new();
            let mut err = Vec::new();
            let status = run(
                vec!["fsqlite".into(), path.into_os_string(), ".dump".into()],
                &mut Cursor::new(Vec::new()),
                &mut dump,
                &mut err,
            )
            .await;
            assert_eq!(status, 0, "{}", String::from_utf8_lossy(&err));
            let dump = String::from_utf8(dump).expect("UTF-8 SQL dump");
            let query = "SELECT typeof(v) || ':' || hex(v) FROM t ORDER BY rowid;";
            let expected = [
                "text:410042",
                "text:00",
                "text:804127FF",
                "text:FF0080",
                "text:410D0A42",
                "text:C3A92773",
                "text:",
                "blob:FF0080",
                "blob:",
                "null:",
                "text:7E30007E720D7E65277EC3A9",
            ];

            let stock = rusqlite::Connection::open_in_memory().expect("restore destination");
            stock.execute_batch(&dump).expect("stock restores dump");
            let restored = stock
                .prepare(query)
                .expect("read restored data")
                .query_map([], |row| row.get::<_, String>(0))
                .expect("query stock")
                .collect::<rusqlite::Result<Vec<_>>>()
                .expect("read stock rows");
            assert_eq!(restored, expected);

            for encoding in ["UTF-16le", "UTF-16be"] {
                let db = rusqlite::Connection::open_in_memory().expect("UTF-16 destination");
                db.pragma_update(None, "encoding", encoding)
                    .expect("set encoding");
                db.execute_batch(&dump).expect("restore into UTF-16");
                let actual_encoding: String = db
                    .pragma_query_value(None, "encoding", |row| row.get(0))
                    .expect("read destination encoding");
                assert_eq!(actual_encoding, encoding);
                let text: String = db
                    .query_row("SELECT v FROM t WHERE rowid=11", [], |row| row.get(0))
                    .expect("read restored Unicode text");
                assert_eq!(text, "~0\0~r\r~e'~é", "{encoding}");
            }

            let mut out = Vec::new();
            let status = run_with_shell_options(
                vec!["fsqlite".into()],
                &mut Cursor::new(format!("{dump}{query}\n")),
                &mut out,
                &mut err,
                ShellOptions::batch(),
            )
            .await;
            assert_eq!(status, 0, "{}", String::from_utf8_lossy(&err));
            let restored = String::from_utf8(out).expect("shell output");
            assert_eq!(restored.lines().collect::<Vec<_>>(), expected);
        });
    }

    #[test]
    fn test_dump_generated_columns_restore_in_stock_sqlite() {
        asupersync::test_utils::run_test(|| async {
            let directory = tempfile::tempdir().expect("temporary directory");
            let path = directory.path().join("generated.db");
            {
                let stock = rusqlite::Connection::open(&path).expect("create stock file");
                stock
                    .execute_batch(
                        r#"CREATE TABLE "g data"(
                            id INTEGER PRIMARY KEY, raw INTEGER,
                            twice INTEGER AS (raw * 2) VIRTUAL, "select" TEXT,
                            plus INTEGER AS (raw + 1) STORED, "a""b" INTEGER
                        );
                        INSERT INTO "g data"(id, raw, "select", "a""b")
                        VALUES (1, 7, 'keep''quoted', 29);"#,
                    )
                    .expect("populate generated columns");
            }
            let args = vec![
                OsString::from("fsqlite"),
                path.into_os_string(),
                ".dump".into(),
            ];
            let mut out = Vec::new();
            let mut err = Vec::new();
            let status = run(args, &mut Cursor::new(Vec::new()), &mut out, &mut err).await;
            assert_eq!(status, 0, "{}", String::from_utf8_lossy(&err));
            let dump = String::from_utf8(out).expect("dump SQL");
            assert!(
                dump.contains(r#"INSERT INTO "g data" ("id", "raw", "select", "a""b") VALUES"#),
                "{dump}"
            );
            let restored = rusqlite::Connection::open_in_memory().expect("restore destination");
            restored.execute_batch(&dump).expect("stock restores dump");
            let row: (i64, i64, i64, String, i64, i64) = restored
                .query_row(
                    r#"SELECT id, raw, twice, "select", plus, "a""b" FROM "g data""#,
                    [],
                    |row| {
                        Ok((
                            row.get(0)?,
                            row.get(1)?,
                            row.get(2)?,
                            row.get(3)?,
                            row.get(4)?,
                            row.get(5)?,
                        ))
                    },
                )
                .expect("restored row");
            assert_eq!(
                row,
                (
                    1_i64,
                    7_i64,
                    14_i64,
                    "keep'quoted".to_owned(),
                    8_i64,
                    29_i64
                )
            );
        });
    }

    #[test]
    fn test_dump_preserves_autoincrement_sequence_for_restore() {
        asupersync::test_utils::run_test(|| async {
            let mut dump_input = Cursor::new(
                b"CREATE TABLE ai(id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT);\n\
INSERT INTO ai(name) VALUES('a');\n\
INSERT INTO ai(name) VALUES('b');\n\
DELETE FROM ai WHERE id = 2;\n\
.dump\n"
                    .to_vec(),
            );
            let mut dump_out = Vec::new();
            let mut dump_err = Vec::new();
            let args = vec![OsString::from("fsqlite")];

            let dump_exit = run_with_shell_options(
                args,
                &mut dump_input,
                &mut dump_out,
                &mut dump_err,
                ShellOptions::batch(),
            )
            .await;
            assert_eq!(dump_exit, 0);
            assert!(
                dump_err.is_empty(),
                "unexpected dump stderr: {:?}",
                dump_err
            );

            let dump = String::from_utf8(dump_out).expect("dump output should be utf-8");
            assert!(
                dump.contains("DELETE FROM sqlite_sequence;"),
                "expected dump to reset sqlite_sequence before restoring AUTOINCREMENT state: {dump}",
            );
            assert!(
                dump.contains("INSERT INTO sqlite_sequence VALUES('ai',2);"),
                "expected dump to preserve AUTOINCREMENT high-water mark: {dump}",
            );

            let restore_script = format!(
                "{dump}\n\
INSERT INTO ai(name) VALUES('c');\n\
SELECT id FROM ai WHERE name = 'c';\n"
            );
            let mut restore_input = Cursor::new(restore_script.into_bytes());
            let mut restore_out = Vec::new();
            let mut restore_err = Vec::new();
            let args = vec![OsString::from("fsqlite")];

            let restore_exit = run_with_shell_options(
                args,
                &mut restore_input,
                &mut restore_out,
                &mut restore_err,
                ShellOptions::batch(),
            )
            .await;
            assert_eq!(restore_exit, 0);
            assert!(
                restore_err.is_empty(),
                "unexpected restore stderr: {:?}",
                restore_err
            );

            let restored = String::from_utf8(restore_out).expect("restore output should be utf-8");
            assert!(
                restored.lines().any(|line| line.trim() == "3"),
                "restored AUTOINCREMENT table should continue at id=3, got: {restored}",
            );
        });
    }

    #[test]
    fn test_filtered_dump_does_not_reset_unrelated_autoincrement_sequence() {
        asupersync::test_utils::run_test(|| async {
            let mut dump_input = Cursor::new(
                b"CREATE TABLE ai(id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT);\n\
INSERT INTO ai(name) VALUES('a');\n\
INSERT INTO ai(name) VALUES('b');\n\
DELETE FROM ai WHERE id = 2;\n\
.dump ai\n"
                    .to_vec(),
            );
            let mut dump_out = Vec::new();
            let mut dump_err = Vec::new();
            let args = vec![OsString::from("fsqlite")];

            let dump_exit = run_with_shell_options(
                args,
                &mut dump_input,
                &mut dump_out,
                &mut dump_err,
                ShellOptions::batch(),
            )
            .await;
            assert_eq!(dump_exit, 0);
            assert!(
                dump_err.is_empty(),
                "unexpected dump stderr: {:?}",
                dump_err
            );

            let dump = String::from_utf8(dump_out).expect("dump output should be utf-8");
            assert!(
                !dump.contains("DELETE FROM sqlite_sequence;"),
                "filtered dump must not clear unrelated sqlite_sequence rows: {dump}",
            );
            assert!(
                dump.contains("DELETE FROM sqlite_sequence WHERE name = 'ai';"),
                "filtered dump should reset only the dumped table sequence row: {dump}",
            );

            let restore_script = format!(
                "CREATE TABLE keep(id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT);\n\
INSERT INTO keep(name) VALUES('k1');\n\
INSERT INTO keep(name) VALUES('k2');\n\
DELETE FROM keep WHERE id = 2;\n\
{dump}\n\
INSERT INTO keep(name) VALUES('k3');\n\
SELECT id FROM keep WHERE name = 'k3';\n"
            );
            let mut restore_input = Cursor::new(restore_script.into_bytes());
            let mut restore_out = Vec::new();
            let mut restore_err = Vec::new();
            let args = vec![OsString::from("fsqlite")];

            let restore_exit = run_with_shell_options(
                args,
                &mut restore_input,
                &mut restore_out,
                &mut restore_err,
                ShellOptions::batch(),
            )
            .await;
            assert_eq!(restore_exit, 0);
            assert!(
                restore_err.is_empty(),
                "unexpected restore stderr: {:?}",
                restore_err
            );

            let restored = String::from_utf8(restore_out).expect("restore output should be utf-8");
            assert!(
                restored.lines().any(|line| line.trim() == "3"),
                "filtered restore should preserve unrelated AUTOINCREMENT sequence state, got: {restored}",
            );
        });
    }

    #[test]
    fn test_format_row_helper_with_connection_row() {
        asupersync::test_utils::run_test(|| async {
            let mut input = Cursor::new(Vec::<u8>::new());
            let mut out = Vec::new();
            let mut err = Vec::new();
            let args = vec![
                OsString::from("fsqlite"),
                OsString::from("-c"),
                OsString::from("SELECT NULL;"),
            ];
            let exit_code = run(args, &mut input, &mut out, &mut err).await;
            assert_eq!(exit_code, 0);

            // Also directly exercise `format_row` on a real row.
            let conn = fsqlite::Connection::open(":memory:")
                .await
                .expect("connection should open");
            let row = conn
                .query_row("SELECT 10, 'abc', NULL;")
                .await
                .expect("query_row should succeed");
            let rendered = format_row(&row);
            // sqlite3 list mode: `|` separator, bare text, NULL empty (bd-zy4es).
            assert_eq!(rendered, "10|abc|");
        });
    }

    /// bd-5310l: the shell skips the prepare that learns column names exactly
    /// when [`write_rows`] cannot use them. Both directions are checked for
    /// every mode and header setting: where the predicate says "unused", real
    /// names and no names print the same bytes; where it says "used", a name
    /// changes the output (column mode with headers off is the case a
    /// headers-only rule gets wrong: the name still sets the column width).
    #[test]
    fn test_column_names_are_skipped_exactly_when_the_output_cannot_use_them() {
        asupersync::test_utils::run_test(|| async {
            let conn = fsqlite::Connection::open(":memory:")
                .await
                .expect("connection should open");
            let rows = conn
                .query("SELECT 1, 'x', NULL, x'00ff'")
                .await
                .expect("query rows");
            let names = vec![
                "a_long_column_name".to_owned(),
                "b".to_owned(),
                "c".to_owned(),
                "d".to_owned(),
            ];
            let render = |options: &OutputOptions, column_names: Option<&[String]>| {
                let mut out = Vec::new();
                write_rows(&rows, column_names, options, &mut out).expect("write rows");
                out
            };
            for mode in ALL_OUTPUT_MODE_NAMES {
                for headers in [false, true] {
                    let options = OutputOptions {
                        headers,
                        ..options_for_mode(mode)
                    };
                    let with_names = render(&options, Some(&names));
                    let without_names = render(&options, None);
                    assert_eq!(
                        output_uses_column_names(&options, false),
                        with_names != without_names,
                        "mode {mode}, headers {headers}: names change the output iff they are used"
                    );
                    assert!(
                        !output_uses_column_names(&options, true),
                        "a query-plan tree never prints column names"
                    );
                }
            }
        });
    }

    /// Every `write` two streams received, in order, each tagged with its stream.
    type WriteLog = std::rc::Rc<std::cell::RefCell<Vec<(char, Vec<u8>)>>>;

    /// A writer that records each `write` it receives, tagged, in a shared log.
    struct Logged(WriteLog, char);

    impl std::io::Write for Logged {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.borrow_mut().push((self.1, buf.to_vec()));
            Ok(buf.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    #[test]
    fn test_block_buffered_output_goes_out_before_a_wait_for_input_and_before_an_error() {
        use std::io::{BufRead as _, Write as _};

        let log = std::rc::Rc::new(std::cell::RefCell::new(Vec::new()));
        let pending = std::cell::RefCell::new(std::io::BufWriter::with_capacity(
            1024,
            Logged(std::rc::Rc::clone(&log), 'o'),
        ));
        let mut out = BlockBufferedOutput(&pending);
        let mut errors = ErrorsAfterOutput {
            errors: Logged(std::rc::Rc::clone(&log), 'e'),
            pending: &pending,
        };
        // Three lines that arrive in one read, as a piped script does.
        let mut input = InputThatFlushes {
            input: std::io::BufReader::new(std::io::Cursor::new(b"one\ntwo\nthree\n".to_vec())),
            pending: &pending,
        };
        // What the destination received, with adjacent writes of one stream joined.
        let received = || {
            let mut joined: Vec<(char, String)> = Vec::new();
            for (stream, bytes) in log.borrow().iter() {
                let text = String::from_utf8(bytes.clone()).expect("utf-8");
                match joined.last_mut() {
                    Some((last, so_far)) if last == stream => so_far.push_str(&text),
                    _ => joined.push((*stream, text)),
                }
            }
            joined
        };
        let writes_of_output = || {
            log.borrow()
                .iter()
                .filter(|(stream, _)| *stream == 'o')
                .count()
        };

        let mut line = String::new();
        input.read_line(&mut line).expect("read");
        writeln!(out, "row 1").expect("write");
        writeln!(out, "row 2").expect("write");
        assert!(received().is_empty(), "rows wait in the block");

        // The second line was read along with the first: nothing can be
        // waiting on the output yet, so it stays buffered.
        line.clear();
        input.read_line(&mut line).expect("read");
        assert_eq!(line, "two\n");
        assert!(received().is_empty(), "input already read forces no write");

        writeln!(out, "row 3").expect("write");
        writeln!(errors, "error: boom").expect("write");
        assert_eq!(
            received(),
            vec![
                ('o', "row 1\nrow 2\nrow 3\n".to_owned()),
                ('e', "error: boom\n".to_owned()),
            ],
            "output printed before an error reaches its destination first"
        );
        assert_eq!(writes_of_output(), 1, "three rows went out as one write");

        writeln!(out, "row 4").expect("write");
        line.clear();
        input.read_line(&mut line).expect("read");
        assert_eq!(line, "three\n");
        assert_eq!(
            writes_of_output(),
            1,
            "row 4 waits while input is still buffered"
        );

        // Nothing read is left, so the next read may block: row 4 goes first.
        line.clear();
        assert_eq!(input.read_line(&mut line).expect("read"), 0);
        assert_eq!(
            received().last(),
            Some(&('o', "row 4\n".to_owned())),
            "pending output is written before waiting for more input"
        );
    }

    #[test]
    fn test_lone_plain_statement_is_the_slice_the_batch_loop_would_run() {
        // Whenever a lone statement is recognized without parsing, the batch
        // loop's parser must agree: it finds exactly one statement there, and
        // the text it would hand the engine is the same slice.
        let recognized = [
            "SELECT 1",
            "SELECT 1;",
            "SELECT a, b FROM t WHERE id = 5;",
            "SELECT ';' AS semi, 'it''s; fine';",
            "SELECT 1 -- trailing; comment\n;",
            "SELECT 1; -- nothing after it but a comment",
            "SELECT 1 /* ; */ ;  \n ",
            "INSERT INTO t(a, b) VALUES (1, 'x;y');",
            "INSERT INTO t VALUES (1) RETURNING a",
            "UPDATE t SET a = a + 1 WHERE id = 3;",
            "DELETE FROM t WHERE id = 3;",
            "  \n  SELECT 1;",
            "select 1 union all select 2 order by 1;",
        ];
        for sql in recognized {
            let lone = lone_plain_statement(sql)
                .unwrap_or_else(|| panic!("expected a lone statement: {sql:?}"));
            let mut parser = Parser::from_sql(sql);
            let (_, tail_offset) = parser
                .parse_next_statement_with_tail()
                .expect("parses")
                .expect("one statement");
            assert_eq!(lone, sql[..tail_offset].trim_start(), "slice for {sql:?}");
            assert!(
                parser
                    .parse_next_statement_with_tail()
                    .expect("no second statement")
                    .is_none(),
                "the batch loop finds nothing after {sql:?}"
            );
        }

        // Everything else goes to the batch loop. The first group is what a
        // rule like "ends with one semicolon" would wrongly take.
        let left_to_the_batch_loop = [
            "SELECT 1; SELECT 2;",
            "SELECT 1; SELECT 2",
            "INSERT INTO t VALUES (1); INSERT INTO t VALUES (2);",
            "SELECT 1;;",
            ";SELECT 1;",
            // Other statement kinds, including ones that hold semicolons.
            "CREATE TABLE t(a);",
            "CREATE TRIGGER tr AFTER INSERT ON t BEGIN SELECT 1; END;",
            "EXPLAIN QUERY PLAN SELECT 1;",
            "EXPLAIN SELECT 1;",
            "WITH c AS (SELECT 1) SELECT * FROM c;",
            "VALUES (1);",
            "REPLACE INTO t VALUES (1);",
            "PRAGMA user_version;",
            "BEGIN;",
            "",
            "   ",
            "-- only a comment",
            // Text that does not lex is reported by the batch loop's parser.
            "SELECT 'unterminated",
        ];
        for sql in left_to_the_batch_loop {
            assert_eq!(lone_plain_statement(sql), None, "{sql:?}");
        }

        // The answer read off the bytes is the answer by tokens wherever the
        // bytes alone decide, and text with a quoted name or a comment is not
        // decided from the bytes.
        let more = [
            "SELECT 'a''b;c' FROM t WHERE id = 1;",
            "SELECT ''''';' ;",
            "SELECT x'3b' FROM t",
            "INSERT INTO t VALUES ('one;', 'two'';') ;  ",
            "INSERT INTO t VALUES ('a;');  SELECT 1;",
            "selectx 1;",
            "SELECT\u{e9} 1;",
            "delete from t where id = 1 ;\n\t ",
            "UPDATE t SET a = ';' WHERE id = 1; x",
        ];
        let mut decided_from_bytes = 0;
        for sql in recognized
            .iter()
            .chain(&left_to_the_batch_loop)
            .chain(&more)
        {
            if bytes_alone_delimit_statements(sql) {
                decided_from_bytes += 1;
                assert_eq!(
                    lone_plain_statement_by_bytes(sql),
                    lone_plain_statement_by_tokens(sql),
                    "{sql:?}"
                );
            } else {
                assert!(
                    sql.contains(['"', '`', '[']) || sql.contains("--") || sql.contains("/*"),
                    "only quoted names and comments need the lexer: {sql:?}"
                );
            }
        }
        assert!(
            decided_from_bytes > 30,
            "most text is decided from the bytes"
        );

        // The one difference: text the lexer rejects outside a string (a blob
        // that is not hex) is a statement by its bytes. It fails in the engine
        // and the batch loop's parser then reports it; the error test below
        // runs this very statement.
        let unlexable = "SELECT x';' FROM t;";
        assert!(bytes_alone_delimit_statements(unlexable));
        assert_eq!(lone_plain_statement_by_bytes(unlexable), Some(unlexable));
        assert_eq!(lone_plain_statement_by_tokens(unlexable), None);
    }

    #[test]
    fn test_lone_statement_errors_read_as_the_batch_loop_reports_them() {
        asupersync::test_utils::run_test(|| async {
            // The batch loop parses a statement before running it: a syntax
            // error is reported in the shell parser's words and nothing runs,
            // any other error in the engine's. A lone statement skips that
            // parse, and must still report exactly what the loop would have.
            let scripts = [
                "SELECT nosuch FROM t WHERE id = 1;",
                "SELECT * FROM nosuch;",
                "SELECT 1 +;",
                "SELECT FROM;",
                "INSERT INTO t VALUES (1, 2, 3, 4);",
                "INSERT INTO t(id) VALUES (1);",
                "INSERT INTO t VALUES (1,;",
                "UPDATE t SET nosuch = 1 WHERE id = 1;",
                "UPDATE t SET WHERE id = 1;",
                "DELETE FROM nosuch WHERE id = 1;",
                "DELETE FROM t WHERE;",
                "SELECT 1 2;",
                "SELECT x';' FROM t;",
            ];
            for script in scripts {
                assert!(
                    lone_plain_statement(script).is_some(),
                    "{script} is a lone statement by its tokens"
                );
                let seeded = || async {
                    let connection = Connection::open(":memory:").await.expect("open");
                    connection
                        .execute("CREATE TABLE t(id INTEGER PRIMARY KEY, a)")
                        .await
                        .expect("ddl");
                    connection
                        .execute("INSERT INTO t VALUES (1, 'one')")
                        .await
                        .expect("seed");
                    connection
                };
                let expected = match Parser::from_sql(script).parse_next_statement_with_tail() {
                    Err(parse_error) => {
                        Connection::parse_error_to_franken_error(script, parse_error).to_string()
                    }
                    Ok(_) => seeded()
                        .await
                        .query(script)
                        .await
                        .expect_err("the statement fails in the engine")
                        .to_string(),
                };
                let connection = seeded().await;
                let mut out = Vec::new();
                let mut err = Vec::new();
                let ok = super::execute_sql(
                    &connection,
                    None,
                    script,
                    &OutputOptions::default(),
                    &mut out,
                    &mut err,
                )
                .await;
                assert!(!ok, "{script} fails");
                assert!(out.is_empty(), "{script} prints no rows");
                assert_eq!(
                    String::from_utf8(err).expect("utf-8"),
                    format!("error: {expected}\n"),
                    "error text for {script}"
                );
                assert_eq!(
                    connection
                        .query("SELECT count(*), max(a) FROM t")
                        .await
                        .expect("state")[0]
                        .values(),
                    seeded()
                        .await
                        .query("SELECT count(*), max(a) FROM t")
                        .await
                        .expect("state")[0]
                        .values(),
                    "{script} changed nothing"
                );
            }
        });
    }

    #[test]
    fn test_csv_mode_terminates_records_with_crlf_dx29q() {
        asupersync::test_utils::run_test(|| async {
            let conn = fsqlite::Connection::open(":memory:")
                .await
                .expect("connection should open");
            conn.execute("CREATE TABLE t(a, b)")
                .await
                .expect("create table");
            conn.execute("INSERT INTO t VALUES (1, 'x'), (2, 'has,comma')")
                .await
                .expect("insert rows");
            let rows = conn.query("SELECT a, b FROM t").await.expect("query rows");
            let column_names = vec!["a".to_owned(), "b".to_owned()];

            // bd-dx29q: `.mode csv` must terminate every record with CRLF
            // (RFC 4180 / sqlite3), quoting the comma-bearing field.
            let mut csv_out = Vec::new();
            write_delimited_rows(&rows, &column_names, &options_for_mode("csv"), &mut csv_out)
                .expect("write csv rows");
            assert_eq!(
                String::from_utf8(csv_out).expect("utf-8"),
                "1,x\r\n2,\"has,comma\"\r\n",
                "CSV mode must emit RFC 4180 CRLF record terminators"
            );

            // `list` mode keeps the bare LF terminator sqlite3 uses.
            let mut list_out = Vec::new();
            write_delimited_rows(
                &rows,
                &column_names,
                &options_for_mode("list"),
                &mut list_out,
            )
            .expect("write list rows");
            let list = String::from_utf8(list_out).expect("utf-8");
            assert!(
                !list.contains('\r'),
                "list mode must not use CRLF: {list:?}"
            );
            assert!(list.ends_with('\n'), "list mode uses a bare LF terminator");
        });
    }

    #[test]
    fn test_highlight_sql_colors_keywords_literals_and_comments() {
        let highlighted = highlight_sql("SELECT 7, 'x' -- note");
        assert!(highlighted.contains(&format!("{ANSI_BOLD_BLUE}SELECT{ANSI_RESET}")));
        assert!(highlighted.contains(&format!("{ANSI_MAGENTA}7{ANSI_RESET}")));
        assert!(highlighted.contains(&format!("{ANSI_GREEN}'x'{ANSI_RESET}")));
        assert!(highlighted.contains(&format!("{ANSI_DIM}-- note{ANSI_RESET}")));
    }

    /// GH#532: a Windows 10 console that does not interpret escape sequences
    /// printed `^[[1;36mfsqlite^[[0m>` because colour was decided by
    /// "stdout is a terminal" alone.
    #[test]
    fn test_ansi_colors_need_a_terminal_that_interprets_them() {
        assert!(
            !ansi_colors_enabled(true, None, || false),
            "a console that cannot interpret escape sequences must get plain prompts"
        );
        assert!(ansi_colors_enabled(true, None, || true));
        assert!(
            !ansi_colors_enabled(false, None, || panic!(
                "redirected output must not change the console mode"
            )),
            "redirected output is never coloured"
        );
        assert!(
            !ansi_colors_enabled(true, Some(OsStr::new("1")), || panic!(
                "NO_COLOR must not change the console mode"
            )),
            "a non-empty NO_COLOR turns colour off"
        );
        assert!(
            ansi_colors_enabled(true, Some(OsStr::new("")), || true),
            "an empty NO_COLOR is ignored, as no-color.org specifies"
        );
    }

    #[test]
    fn test_render_prompt_includes_pending_sql_preview() {
        let prompt = render_prompt(
            "demo.db",
            "SELECT 1 FROM widgets",
            ShellOptions {
                input: super::ShellInput::Prompt,
                colorize_prompts: false,
                fail_on_error: false,
            },
        );
        assert!(
            prompt.contains("SELECT 1 FROM widgets"),
            "expected continuation prompt preview, got: {prompt}",
        );
    }

    #[test]
    fn test_render_prompt_colorizes_pending_sql_preview() {
        let prompt = render_prompt(
            "demo.db",
            "SELECT 7, 'x'",
            ShellOptions {
                input: super::ShellInput::Prompt,
                colorize_prompts: true,
                fail_on_error: false,
            },
        );
        assert!(
            prompt.contains(&format!("{ANSI_BOLD_BLUE}SELECT{ANSI_RESET}")),
            "expected SQL keyword highlighting in prompt preview, got: {prompt}",
        );
        assert!(
            prompt.contains(&format!("{ANSI_MAGENTA}7{ANSI_RESET}")),
            "expected numeric literal highlighting in prompt preview, got: {prompt}",
        );
        assert!(
            prompt.contains(&format!("{ANSI_GREEN}'x'{ANSI_RESET}")),
            "expected string literal highlighting in prompt preview, got: {prompt}",
        );
    }

    #[test]
    fn test_verify_proof_cli_success() {
        asupersync::test_utils::run_test(|| async {
            let now = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .expect("clock should be after UNIX_EPOCH");
            let file_name = format!(
                "fsqlite_cli_verify_proof_ok_{}_{}.json",
                std::process::id(),
                now.as_nanos()
            );
            let path = std::env::temp_dir().join(file_name);

            let oid = ObjectId::derive_from_canonical_bytes(b"cli-proof-ok");
            let symbol_digests = vec![
                SymbolDigest {
                    esi: 0,
                    digest_xxh3: 101,
                },
                SymbolDigest {
                    esi: 1,
                    digest_xxh3: 202,
                },
            ];
            let rejected = vec![RejectedSymbol {
                esi: 9,
                reason: SymbolRejectionReason::HashMismatch,
            }];
            let proof =
                EcsDecodeProof::from_esis(oid, 4, &[0, 1, 2, 3, 4, 5], true, Some(4), 1, 42)
                    .with_symbol_digests(symbol_digests.clone())
                    .with_rejected_symbols(rejected.clone());
            let payload = json!({
                "proof": proof,
                "symbol_digests": symbol_digests,
                "rejected_symbols": rejected
            });
            fs::write(
                &path,
                serde_json::to_string_pretty(&payload).expect("serialize proof payload"),
            )
            .expect("write verify-proof payload");

            let mut input = Cursor::new(Vec::<u8>::new());
            let mut out = Vec::new();
            let mut err = Vec::new();
            let args = vec![
                OsString::from("fsqlite"),
                OsString::from("--verify-proof"),
                path.as_os_str().to_os_string(),
            ];
            let exit_code = run(args, &mut input, &mut out, &mut err).await;
            let _ = fs::remove_file(&path);

            assert_eq!(exit_code, 0);
            assert!(err.is_empty(), "unexpected stderr: {:?}", err);
            let stdout = String::from_utf8(out).expect("stdout should be utf-8");
            assert!(
                stdout.contains("\"ok\": true"),
                "expected successful verification report, got: {stdout}",
            );
        });
    }

    #[test]
    fn test_verify_proof_cli_failure_on_policy_mismatch() {
        asupersync::test_utils::run_test(|| async {
            let now = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .expect("clock should be after UNIX_EPOCH");
            let file_name = format!(
                "fsqlite_cli_verify_proof_fail_{}_{}.json",
                std::process::id(),
                now.as_nanos()
            );
            let path = std::env::temp_dir().join(file_name);

            let oid = ObjectId::derive_from_canonical_bytes(b"cli-proof-fail");
            let proof =
                EcsDecodeProof::from_esis(oid, 4, &[0, 1, 2, 3, 4, 5], true, Some(4), 1, 42);
            let payload = json!({
                "proof": proof,
                "symbol_digests": [],
                "rejected_symbols": []
            });
            fs::write(
                &path,
                serde_json::to_string_pretty(&payload).expect("serialize proof payload"),
            )
            .expect("write verify-proof payload");

            let mut input = Cursor::new(Vec::<u8>::new());
            let mut out = Vec::new();
            let mut err = Vec::new();
            let args = vec![
                OsString::from("fsqlite"),
                OsString::from("--verify-proof"),
                path.as_os_str().to_os_string(),
                OsString::from("--verify-policy-id"),
                OsString::from("999"),
            ];
            let exit_code = run(args, &mut input, &mut out, &mut err).await;
            let _ = fs::remove_file(&path);

            assert_eq!(exit_code, 1);
            let stdout = String::from_utf8(out).expect("stdout should be utf-8");
            assert!(
                stdout.contains("policy_id_mismatch"),
                "expected policy mismatch in report, got: {stdout}",
            );
            let stderr = String::from_utf8(err).expect("stderr should be utf-8");
            assert!(
                stderr.contains("proof verification failed"),
                "expected failure summary in stderr, got: {stderr}",
            );
        });
    }

    #[test]
    fn bd_ekfrv_dump_bytes_match_sqlite3_346_shell() {
        // Exact byte-for-byte oracle captured from /usr/bin/sqlite3 3.46.1:
        // plain table unquoted, spaced/keyword/embedded-quote/leading-digit
        // tables kept quoted, zero space after VALUES commas, and all 5
        // storage classes (NULL, INTEGER, REAL, TEXT, BLOB).
        asupersync::test_utils::run_test(|| async {
            let script = concat!(
                "CREATE TABLE t(a, b, c, d, e);\n",
                "INSERT INTO t VALUES(1, 'x', 2.5, X'DEADBEEF', NULL);\n",
                "INSERT INTO t VALUES(0, 'it''s', 1.0, X'', 'line1'||char(10)||'line2');\n",
                "CREATE TABLE \"my t\"(x);\n",
                "INSERT INTO \"my t\" VALUES(10);\n",
                "CREATE TABLE \"select\"(x);\n",
                "INSERT INTO \"select\" VALUES(20);\n",
                "CREATE TABLE \"a\"\"b\"(x);\n",
                "INSERT INTO \"a\"\"b\" VALUES(30);\n",
                "CREATE TABLE \"1num\"(x);\n",
                "INSERT INTO \"1num\" VALUES(40);\n",
                "CREATE VIEW v AS SELECT a FROM t;\n",
                ".dump\n",
            );
            let mut input = Cursor::new(script.as_bytes().to_vec());
            let mut out = Vec::new();
            let mut err = Vec::new();
            let exit_code = run_with_shell_options(
                vec![OsString::from("fsqlite")],
                &mut input,
                &mut out,
                &mut err,
                ShellOptions::batch(),
            )
            .await;

            assert_eq!(exit_code, 0, "stderr: {}", String::from_utf8_lossy(&err));
            assert!(err.is_empty(), "unexpected stderr: {:?}", err);
            let expected = concat!(
                "PRAGMA foreign_keys=OFF;\n",
                "BEGIN TRANSACTION;\n",
                "CREATE TABLE t(a, b, c, d, e);\n",
                "INSERT INTO t VALUES(1,'x',2.5,X'deadbeef',NULL);\n",
                "INSERT INTO t VALUES(0,'it''s',1.0,X'',replace('line1\\nline2','\\n',char(10)));\n",
                "CREATE TABLE IF NOT EXISTS \"my t\"(x);\n",
                "INSERT INTO \"my t\" VALUES(10);\n",
                "CREATE TABLE IF NOT EXISTS \"select\"(x);\n",
                "INSERT INTO \"select\" VALUES(20);\n",
                "CREATE TABLE IF NOT EXISTS \"a\"\"b\"(x);\n",
                "INSERT INTO \"a\"\"b\" VALUES(30);\n",
                "CREATE TABLE IF NOT EXISTS \"1num\"(x);\n",
                "INSERT INTO \"1num\" VALUES(40);\n",
                "CREATE VIEW v AS SELECT a FROM t;\n",
                "COMMIT;\n",
            );
            let stdout = String::from_utf8(out).expect("stdout must be utf-8");
            assert_eq!(stdout, expected);
        });
    }

    #[test]
    fn bd_ekfrv_schema_view_comments_and_attached_match_sqlite3_346_shell() {
        // Exact byte-for-byte oracle captured from /usr/bin/sqlite3 3.46.1:
        // plain views, views with unaliased & aliased expressions, quoted view
        // names, broken views (omitting comment), attached database tables &
        // views (both unfiltered and filtered), and negative check that tables
        // get no /* ... */ comment.
        asupersync::test_utils::run_test(|| async {
            let script = concat!(
                "CREATE TABLE t(a, b);\n",
                "CREATE TABLE \"my t\"(x);\n",
                "CREATE VIEW v_plain AS SELECT a, b FROM t;\n",
                "CREATE VIEW v_expr AS SELECT a, a+1, b AS \"my col\" FROM t;\n",
                "CREATE VIEW \"my v\" AS SELECT a FROM t;\n",
                "CREATE VIEW v_broken AS SELECT * FROM missing_tbl;\n",
                "ATTACH ':memory:' AS aux;\n",
                "CREATE TABLE aux.at(p);\n",
                "CREATE VIEW aux.av AS SELECT p, p + 1, p + 1 AS \"p plus 1\" FROM at;\n",
                ".schema\n",
                ".schema v_plain\n",
                ".schema aux.av\n",
            );
            let mut input = Cursor::new(script.as_bytes().to_vec());
            let mut out = Vec::new();
            let mut err = Vec::new();
            let exit_code = run_with_shell_options(
                vec![OsString::from("fsqlite")],
                &mut input,
                &mut out,
                &mut err,
                ShellOptions::batch(),
            )
            .await;

            assert_eq!(exit_code, 0, "stderr: {}", String::from_utf8_lossy(&err));
            assert!(err.is_empty(), "unexpected stderr: {:?}", err);
            let expected = concat!(
                "CREATE TABLE t(a, b);\n",
                "CREATE TABLE IF NOT EXISTS \"my t\"(x);\n",
                "CREATE VIEW v_plain AS SELECT a, b FROM t\n",
                "/* v_plain(a,b) */;\n",
                "CREATE VIEW v_expr AS SELECT a, a+1, b AS \"my col\" FROM t\n",
                "/* v_expr(a,\"a+1\",\"my col\") */;\n",
                "CREATE VIEW \"my v\" AS SELECT a FROM t\n",
                "/* \"my v\"(a) */;\n",
                "CREATE VIEW v_broken AS SELECT * FROM missing_tbl;\n",
                "CREATE TABLE aux.at(p);\n",
                "CREATE VIEW aux.av AS SELECT p, p + 1, p + 1 AS \"p plus 1\" FROM at\n",
                "/* aux.av(p,\"p + 1\",\"p plus 1\") */;\n",
                "CREATE VIEW v_plain AS SELECT a, b FROM t\n",
                "/* v_plain(a,b) */;\n",
                "CREATE VIEW aux.av AS SELECT p, p + 1, p + 1 AS \"p plus 1\" FROM at\n",
                "/* aux.av(p,\"p + 1\",\"p plus 1\") */;\n",
            );
            let stdout = String::from_utf8(out).expect("stdout must be utf-8");
            assert_eq!(stdout, expected);
        });
    }
}
