# fsqlite-c-api

SQLite's C API on FrankenSQLite: a shared or static library with the
`sqlite3_*` functions, for programs written for SQLite's own.

## Overview

A C or C++ program, or a language binding, links against this library in place
of SQLite's and needs no code changes as long as it uses the functions listed
below. Everything that Python's `sqlite3` module links against is among them,
so that module runs on FrankenSQLite as it is; the crate's tests compare its
answers on both libraries. The crate builds as a `cdylib` (shared library),
`staticlib` (static library), and `rlib` (Rust library).

The shim wraps the Rust `Connection` type behind opaque `Sqlite3` and
`Sqlite3Stmt` handles, translating between C types and Rust types at the
boundary. All SQLite result codes (`SQLITE_OK`, `SQLITE_ERROR`, `SQLITE_ROW`,
`SQLITE_DONE`, etc.) and column type constants (`SQLITE_INTEGER`,
`SQLITE_FLOAT`, `SQLITE_TEXT`, `SQLITE_BLOB`, `SQLITE_NULL`) are exported.

Built-in observability: `compat_metrics_snapshot()` counts the calls that open,
close, execute, prepare, step, finalize, and read columns or errors. Tracing
spans are emitted at INFO level with the `compat_api` span name.

**Position in the dependency graph:**

```
C/C++ application
  --> fsqlite-c-api (this crate) -- C FFI boundary
    --> fsqlite (public API facade)
      --> fsqlite-core (engine)
        --> fsqlite-parser, fsqlite-planner, fsqlite-vdbe, ...
```

Dependencies: `fsqlite`, `fsqlite-ast`, `fsqlite-error`, `fsqlite-func`,
`fsqlite-parser`, `fsqlite-types`.

Note: This crate allows `unsafe_code` (required for FFI) while the rest of the
workspace forbids it.

## Exported FFI Functions

All names start with `sqlite3_`, and each function does what SQLite documents
for it, except as listed under "Differences from SQLite".

| Purpose | Functions |
|---------|-----------|
| Connections | `open`, `open_v2`, `close`, `close_v2`, `exec`, `get_table`, `free_table`, `busy_timeout`, `busy_handler`, `limit`, `db_config`, `extended_result_codes` |
| Connection state | `changes`, `changes64`, `total_changes`, `total_changes64`, `last_insert_rowid`, `get_autocommit`, `txn_state`, `get_clientdata`, `set_clientdata` |
| Its databases and their files | `db_name`, `db_filename`, `db_readonly`, `file_control`, `wal_checkpoint`, `wal_checkpoint_v2`, `wal_autocheckpoint`, `db_cacheflush`, `temp_directory` (a variable) |
| Errors | `errcode`, `extended_errcode`, `errmsg`, `errstr`, `error_offset`, `set_errmsg` |
| Statements | `prepare`, `prepare_v2`, `prepare_v3`, `step`, `reset`, `finalize`, `sql`, `expanded_sql`, `db_handle`, `next_stmt`, `stmt_busy`, `stmt_readonly`, `stmt_isexplain`, `stmt_explain`, `stmt_status` |
| Parameters | `bind_blob`, `bind_blob64`, `bind_double`, `bind_int`, `bind_int64`, `bind_null`, `bind_text`, `bind_text64`, `bind_value`, `bind_zeroblob`, `bind_zeroblob64`, `bind_parameter_count`, `bind_parameter_index`, `bind_parameter_name`, `clear_bindings`, `transfer_bindings` |
| Where columns come from | `column_decltype`, `column_database_name`, `column_table_name`, `column_origin_name`, `table_column_metadata` |
| Result columns | `column_count`, `data_count`, `column_name`, `column_type`, `column_int`, `column_int64`, `column_double`, `column_text`, `column_blob`, `column_bytes`, `column_value` |
| Application functions | `create_function`, `create_function_v2`, `create_window_function`, `overload_function`, `create_collation`, `create_collation_v2`, `collation_needed`, `user_data`, `context_db_handle`, `aggregate_context`, `aggregate_count`, `get_auxdata`, `set_auxdata` |
| Their arguments | `value_type`, `value_numeric_type`, `value_int`, `value_int64`, `value_double`, `value_text`, `value_blob`, `value_bytes`, `value_encoding`, `value_dup`, `value_free` |
| Their results | `result_null`, `result_int`, `result_int64`, `result_double`, `result_text`, `result_text64`, `result_blob`, `result_blob64`, `result_zeroblob`, `result_zeroblob64`, `result_value`, `result_error`, `result_error_code`, `result_error_nomem`, `result_error_toobig` |
| UTF-16 | `open16`, `prepare16`, `prepare16_v2`, `prepare16_v3`, `errmsg16`, `complete16`, `bind_text16`, `column_text16`, `column_bytes16`, `column_name16`, `column_decltype16`, `column_database_name16`, `column_table_name16`, `column_origin_name16`, `create_function16`, `create_collation16`, `collation_needed16`, `value_text16`, `value_text16le`, `value_text16be`, `value_bytes16`, `result_text16`, `result_text16le`, `result_text16be`, `result_error16` |
| Copies of a database | `backup_init`, `backup_step`, `backup_remaining`, `backup_pagecount`, `backup_finish`, `serialize`, `deserialize` |
| Parts of large values | `blob_open`, `blob_reopen`, `blob_bytes`, `blob_read`, `blob_write`, `blob_close` |
| Watching and stopping | `interrupt`, `is_interrupted`, `progress_handler`, `trace`, `trace_v2`, `profile`, `update_hook`, `commit_hook`, `rollback_hook` |
| Formatted strings | `mprintf`, `vmprintf`, `snprintf`, `vsnprintf`, `str_new`, `str_appendf`, `str_vappendf`, `str_append`, `str_appendall`, `str_appendchar`, `str_reset`, `str_truncate`, `str_errcode`, `str_length`, `str_value`, `str_finish`, `str_free`, `result_str` |
| Library | `initialize`, `shutdown`, `config`, `log`, `libversion`, `libversion_number`, `sourceid`, `compileoption_used`, `compileoption_get`, `threadsafe`, `enable_shared_cache`, `sleep`, `complete`, `keyword_count`, `keyword_name`, `keyword_check`, `stricmp`, `strnicmp`, `strglob`, `strlike`, `randomness` |
| Memory | `malloc`, `malloc64`, `realloc`, `realloc64`, `msize`, `free`, `release_memory`, `db_release_memory` |
| Mutexes | `mutex_alloc`, `mutex_enter`, `mutex_try`, `mutex_leave`, `mutex_free`, `db_mutex` |
| Statistics, which are not kept | `memory_used`, `memory_highwater`, `status`, `status64`, `db_status` |
| Without effect, as in SQLite | `thread_cleanup`, `global_recover` |
| What statements may do | `set_authorizer` |
| Always refused | `enable_load_extension`, `load_extension` |

The functions in the last row exist so that programs load, and fail with
`SQLITE_ERROR` and the text "... is not supported". Switching extension loading
off succeeds. The functions for statistics answer 0 for each counter.

Not there: `sqlite3_wal_hook`, `sqlite3_preupdate_hook`, virtual-table modules,
VFS registration, sessions, snapshots, value subtypes and pointers, heap limits,
and the page-encryption keys.

## Differences from SQLite

- A new database file uses WAL mode and `synchronous = NORMAL`. SQLite's defaults
  are a rollback journal and `FULL`. With `NORMAL` a power failure can take back
  the last commits; the two pragmas change both settings.
- A new connection waits up to five seconds for a lock. With SQLite it does not
  wait until `sqlite3_busy_timeout`, `sqlite3_busy_handler` or
  `PRAGMA busy_timeout` says so. `sqlite3_busy_timeout(db, 0)` gives that.
- The callback of `sqlite3_busy_handler` is asked about statements, and not about
  `sqlite3_backup_step` and checkpoints, which then do not wait.
- The first `sqlite3_step` of a query computes all of its rows and keeps them in
  memory until the statement is reset or finalized. A query without an end never
  returns its first row.
- One connection may be used by one thread at a time (`sqlite3_threadsafe()` is
  2). `sqlite3_interrupt` may be called from any thread.
- `sqlite3_progress_handler` is called every few thousand steps at the most
  often, however small the interval.
- `sqlite3_open` reads the header of a file, and so refuses one that is no
  database. SQLite does that when the first statement runs.
- `sqlite3_close_v2` rolls back and closes the files of a database at once. The
  statements that remain keep the rows they have but do not run again. With
  SQLite, and here for a database in memory, the connection lasts until the last
  of them.
- Connections that share a memory database (`file:NAME?mode=memory&cache=shared`)
  read and write beside each other. With SQLite, one that writes locks the
  others out (`SQLITE_LOCKED_SHAREDCACHE`).
- The only VFS names are `unix` (`win32` on Windows) and, in a URI, `memdb`.
- `sqlite3_file_control` knows four operations: `SQLITE_FCNTL_VFSNAME`,
  `SQLITE_FCNTL_TEMPFILENAME`, and the hints `SQLITE_FCNTL_SIZE_HINT` and
  `SQLITE_FCNTL_CHUNK_SIZE`, which have no effect.
- A callback of a running statement cannot use that statement's transaction. In
  one, it may not write, commit, roll back or use savepoints, and outside of one
  it may not begin one: `SQLITE_BUSY`. SQLite allows most of that. Nor can a
  callback open a value for writing or write to one with `sqlite3_blob_write`.
- A value that is open for writing with `sqlite3_blob_open` does not keep other
  connections from writing. Where SQLite would have made them wait, a conflict
  shows when the last such handle outside of a transaction is closed:
  `sqlite3_blob_close` then returns `SQLITE_BUSY_SNAPSHOT`, and what was written
  since the first of them was opened is undone.
- A handle for reading that was opened inside a transaction ends with it
  (`SQLITE_ABORT`) if another connection has committed meanwhile. The schema
  table cannot be opened with `sqlite3_blob_open`.
- `sqlite3_update_hook` is also told of a single row whose `INSERT` a foreign key
  then refuses.
- The hook of `sqlite3_commit_hook` is not asked when `PRAGMA journal_mode` or
  `PRAGMA auto_vacuum` rewrites the header of a file. If another connection's
  commit makes the engine repeat a transaction, that hook and the one of
  `sqlite3_rollback_hook` are called for each try. A hook that refuses the
  `RELEASE` of the outermost savepoint ends the transaction for good; SQLite then
  still waits for a `COMMIT` or `ROLLBACK`. After a refused `PRAGMA optimize` the
  next one tries again; SQLite takes the tables for analysed.
- `sqlite3_trace_v2` does not tell of the statements that SQLite runs for itself,
  such as reading the schema after a `CREATE TABLE`.
- `sqlite3_get_auxdata` finds what was kept for an argument by the argument's
  value. That works for arguments that are not constant, too, and two calls of a
  function in one statement share it.
- An authorizer (`sqlite3_set_authorizer`) that answers `SQLITE_IGNORE` hides
  more than with SQLite: a nested `SELECT` has no rows even where SQLite makes it
  a part of the outer one, and a column in `RETURNING` is NULL. Where the engine
  cannot leave the thing out, it refuses the statement with `SQLITE_AUTH`: in a
  trigger, in a view of an attached database or one that is written to, in an
  index, and for a column that a foreign key compares. The authorizer is not
  asked about the statements that SQLite runs for itself in `ALTER TABLE` and
  `VACUUM` and for the tables behind a virtual table, nor about `iif()` and
  `if()`, which are a `CASE` here, nor about the key of a `WITHOUT ROWID` table
  in `REINDEX`, which leaves it alone. Before a statement fails for an unknown
  name, it may be asked about more of that statement than by SQLite.
- A statement that runs from its text, such as a change with a subquery or one of
  a view or an attached table, resolves its names only then. `sqlite3_step`, not
  `sqlite3_prepare_v2`, returns the error for an unknown one. Where there is an
  error of `sqlite3_prepare_v2`, `sqlite3_error_offset` also knows the place of a
  name in an `ON` clause, for which SQLite answers -1. An unknown name is an error
  even where SQLite drops it unread, as in `nosuch AND 0`.
- `sqlite3_db_config` cannot switch off what the engine always does (triggers,
  views, comments), nor on what it does not have. Asking for that fails; asking
  for the current state succeeds.
- `sqlite3_txn_state` is `SQLITE_TXN_READ` for the main database from `BEGIN` on,
  which already fixes what the transaction sees, and always `SQLITE_TXN_NONE` for
  `temp`. An attached database only joins the transaction with the first write to
  it and is `SQLITE_TXN_NONE` until then. So is every database outside of a
  transaction, even between two rows of a query: they are in memory by then, and
  hold no snapshot that a checkpoint would have to wait for.
- `sqlite3_wal_checkpoint_v2` refuses `SQLITE_CHECKPOINT_NOOP`.
- `sqlite3_stmt_status` counts runs (`SQLITE_STMTSTATUS_RUN`) and repeated
  compilations (`SQLITE_STMTSTATUS_REPREPARE`), and answers 0 for the rest.
- The destructors of `sqlite3_set_clientdata` run after the connection is closed.
  SQLite runs them before.
- `sqlite3_db_mutex` is null, as with a SQLite that is built or opened without
  serialized threading.
- `sqlite3_prepare_v3` refuses the flags `SQLITE_PREPARE_NO_VTAB` and
  `SQLITE_PREPARE_FROM_DDL`, which would forbid something in the statement. The
  others are hints without effect.
- `sqlite3_limit` lowers three limits: the length of a value, the length of an SQL
  text and the number of variables. The others are fixed, and a new value for one
  of them is ignored.
- `sqlite3_deserialize` only replaces a database that is in memory, copies the
  bytes, and refuses at once those that are not a database.
- `sqlite3_serialize` returns null while the connection has uncommitted changes.
- `sqlite3_libversion` is the SQLite version whose behavior the engine follows.
- `sqlite3_open("")` keeps its temporary database in a private folder of the
  system's temporary directory and removes the folder when it is closed.

Result column names are available immediately after `sqlite3_prepare_v2`,
including for empty queries, PRAGMAs, EXPLAIN, and DML with RETURNING. Each
name is owned by its statement. Its pointer survives ordinary steps, value
conversions, and resets; it expires when the statement is finalized or
automatically reprepared after a schema change.

The connection state getters read the engine's counters and transaction flag
without executing SQL or changing the last C API error. Setting a busy timeout
also preserves that error on success; zero or a negative value disables waiting.

## Key Types

- `Sqlite3` -- Opaque database connection handle (wraps `Connection` +
  last-error state).
- `Sqlite3Stmt` -- Opaque prepared statement handle (wraps SQL string, row
  cache, cursor position, and column metadata).
- `CompatMetricsSnapshot` -- Point-in-time counters for each API function
  (open, close, exec, prepare, step, finalize, column, errmsg).

## Usage (from C)

Use SQLite's `sqlite3.h` declarations and link against `libfsqlite_c_api.so`
or `libfsqlite_c_api.a`. This program prints `42`. `SQLITE_ROW` is `100` and
means a row is available; `SQLITE_DONE` is `101` and means execution finished.

```c
#include <sqlite3.h>
#include <stdio.h>
#include <stdlib.h>

int main(void) {
    sqlite3 *db = NULL;
    sqlite3_stmt *stmt = NULL;
    int status = EXIT_FAILURE;
    int rc = sqlite3_open(":memory:", &db);
    if (rc != SQLITE_OK) {
        fprintf(stderr, "open (%d): %s\n", rc,
                db != NULL ? sqlite3_errmsg(db) : "no database handle");
        goto cleanup;
    }

    rc = sqlite3_prepare_v2(db, "SELECT 42;", -1, &stmt, NULL);
    if (rc != SQLITE_OK) {
        fprintf(stderr, "prepare (%d): %s\n", rc, sqlite3_errmsg(db));
        goto cleanup;
    }
    rc = sqlite3_step(stmt);
    if (rc != SQLITE_ROW) {
        fprintf(stderr, "expected a row, got %d: %s\n", rc, sqlite3_errmsg(db));
        goto cleanup;
    }
    printf("%d\n", sqlite3_column_int(stmt, 0));

    rc = sqlite3_step(stmt);
    if (rc != SQLITE_DONE) {
        fprintf(stderr, "expected completion, got %d: %s\n", rc, sqlite3_errmsg(db));
        goto cleanup;
    }
    status = EXIT_SUCCESS;

cleanup:
    if (stmt != NULL && (rc = sqlite3_finalize(stmt)) != SQLITE_OK) {
        fprintf(stderr, "finalize (%d): %s\n", rc, sqlite3_errmsg(db));
        status = EXIT_FAILURE;
    }
    if (db != NULL && (rc = sqlite3_close(db)) != SQLITE_OK) {
        fprintf(stderr, "close (%d): %s\n", rc, sqlite3_errmsg(db));
        status = EXIT_FAILURE;
    }
    return status;
}
```

## Usage (from Rust, for metrics)

```rust
use fsqlite_c_api::compat_metrics_snapshot;

fn main() {
    let snapshot = compat_metrics_snapshot();
    println!("Total API calls: {}", snapshot.total());
}
```

## Check the shared library

On Unix, the default Cargo tests run a separate Python 3 client using the
standard `ctypes` and `sqlite3` modules. Run just that test from the workspace
root with `cargo test --locked -p fsqlite-c-api --test shared_library`.
The WAL parity script also runs it.

To check an unpacked or installed library, pass its full path to the same
client. On Linux, for example, run

```sh
python3 -I crates/fsqlite-c-api/tests/binding_client.py /path/to/libfsqlite_c_api.so
```

SQLite creates a temporary WAL database. The client loads the supplied
library, binds 64-bit IDs, UTF-8 text and binary data, recovers from a
duplicate key, reuses and clears bindings, and rolls back a deletion.
After the client closes the handle, SQLite independently verifies all rows
and checks the file's integrity.

On Linux, a second client runs Python's own `sqlite3` module: once on the
`libsqlite3.so.0` that Python uses, and once with this library under that name.
Both runs must print the same, and each library must read the database file
that the other one wrote:

```sh
python3 -I crates/fsqlite-c-api/tests/python_module.py /path/to/libfsqlite_c_api.so
```

To run any other Python program on FrankenSQLite, put a link named
`libsqlite3.so.0` to the library into a folder and set `LD_LIBRARY_PATH` to
that folder. This works for a Python that loads SQLite as a shared library.

## License

MIT (with OpenAI/Anthropic Rider) -- see workspace root LICENSE file.
