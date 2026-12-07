//! GH#507: the engine's stack probe and stack reserve on a process's real main
//! thread.
//!
//! libtest runs every `#[test]` on a spawned thread, and every C library
//! reports a spawned thread's stack correctly. The case that went wrong was a
//! main thread: a static musl program's `pthread_getattr_np` reports only the
//! part of the main stack mapped so far, a few hundred KiB at most, although
//! the kernel grows it to the soft `RLIMIT_STACK`. The engine then moved every
//! SELECT to a new 8 MiB stack segment, and its trigger guard (GH#414)
//! measured against a floor far above the real one. This target has no
//! harness, so its `main` runs on the main thread.
//!
//! The kernel sizes a main stack when a program starts, so the parent re-runs
//! this binary once per soft `RLIMIT_STACK` (2, 8 and 32 MiB, then unlimited).
//! Each child checks, on its own main thread:
//!
//! 1. The probe reports the limit minus what lies above `main`, not the mapped
//!    part. With an unlimited limit it falls back to the C library's answer.
//! 2. A recursion through the stack reserve that needs more than the whole
//!    limit completes. So the reserve moved to heap segments before the real
//!    end of the stack, and only after using nearly all of the main stack.
//! 3. The engine on the main thread nests two triggers, runs a recursive
//!    trigger to `MAX_TRIGGER_DEPTH` and reads a 128-deep view chain. In a test
//!    build the guard refuses a 50-level trigger/FK chain on a 2 MiB stack,
//!    with the typed error and a rollback, and a 32 MiB stack runs it.
//!
//! Off Linux there is nothing to check: no other platform reports a main
//! thread's stack from what is mapped.

fn main() {
    #[cfg(target_os = "linux")]
    if std::env::var_os(linux::CHILD_ENV).is_some() {
        linux::child();
    } else {
        linux::parent();
    }
    #[cfg(not(target_os = "linux"))]
    println!("native_stack_main_thread: not Linux, nothing to check");
}

#[cfg(target_os = "linux")]
mod linux {
    use std::process::Command;

    use asupersync::runtime::{Runtime, RuntimeBuilder};
    use fsqlite_core::connection::{Connection, MAX_TRIGGER_DEPTH, MAX_TRIGGER_PROGRAM_DEPTH};
    use fsqlite_core::native_stack;
    use fsqlite_error::FrankenError;
    use fsqlite_types::value::SqliteValue;
    use nix::sys::resource::{RLIM_INFINITY, Resource, getrlimit, setrlimit};

    /// Set in the environment of the child runs.
    pub const CHILD_ENV: &str = "FSQLITE_NATIVE_STACK_MAIN_THREAD_CHILD";
    /// Printed by a child after every check passed.
    const CHILD_DONE_MARKER: &str = "native_stack_main_thread child: all checks passed";
    const MIB: usize = 1024 * 1024;
    /// What can lie on the stack above `main`'s frame: the arguments, the
    /// environment, the auxiliary vector and the runtime's start-up frames. It
    /// comes out of the same limit, and is far below this.
    const ABOVE_MAIN_ALLOWANCE: usize = 512 * 1024;
    /// Stack each level of the recursion in check 2 puts on the stack itself.
    const FRAME_BYTES: usize = 16 * 1024;
    /// Red zone of the recursion in check 2. It is small, so the recursion
    /// only completes if the probe is right to within it.
    const RED_ZONE_BYTES: usize = 64 * 1024;
    const SEGMENT_BYTES: usize = MIB;

    pub fn parent() {
        let (initial_soft, hard) = getrlimit(Resource::RLIMIT_STACK).expect("read RLIMIT_STACK");
        let mut finite_runs = 0;
        for limit in [
            2 * MIB as u64,
            8 * MIB as u64,
            32 * MIB as u64,
            RLIM_INFINITY,
        ] {
            if hard != RLIM_INFINITY && limit > hard {
                println!("RLIMIT_STACK {limit}: above the hard limit {hard}, not run");
                continue;
            }
            setrlimit(Resource::RLIMIT_STACK, limit, hard).expect("set RLIMIT_STACK");
            let output = Command::new(std::env::current_exe().expect("this test's path"))
                .env(CHILD_ENV, "1")
                .output();
            setrlimit(Resource::RLIMIT_STACK, initial_soft, hard).expect("restore RLIMIT_STACK");
            let output = output.expect("start the child run");
            let stdout = String::from_utf8_lossy(&output.stdout);
            let stderr = String::from_utf8_lossy(&output.stderr);
            assert!(
                output.status.success() && stdout.contains(CHILD_DONE_MARKER),
                "the child run with RLIMIT_STACK {limit} failed ({:?})\n\
                 stdout:\n{stdout}\nstderr:\n{stderr}",
                output.status
            );
            print!("{stdout}");
            if limit != RLIM_INFINITY {
                finite_runs += 1;
            }
        }
        assert!(
            finite_runs >= 2,
            "only {finite_runs} finite stack limits could be tried under the hard limit {hard}"
        );
        println!("native_stack_main_thread: ok");
    }

    pub fn child() {
        let (soft, _) = getrlimit(Resource::RLIMIT_STACK).expect("read RLIMIT_STACK");
        let limit = (soft != RLIM_INFINITY)
            .then(|| usize::try_from(soft).expect("a stack limit fits in usize"));
        let label = limit.map_or_else(|| "unlimited".to_owned(), |limit| format!("{limit}"));
        println!("RLIMIT_STACK {label}:");
        let left = probe_reports_the_limit(limit);
        reserve_moves_to_segments_only_at_the_real_end(limit, left);
        if let Some(limit) = limit {
            engine_runs_on_the_main_thread(limit);
        }
        println!("{CHILD_DONE_MARKER}");
    }

    /// Check 1. Returns the stack the probe says is left here.
    fn probe_reports_the_limit(limit: Option<usize>) -> usize {
        let left = native_stack::remaining().expect("a Linux main thread's stack is known");
        // For the record only: what the C library reports. On musl this is the
        // mapped part of the stack, the value the engine used to go by.
        let c_library = stacker::remaining_stack();
        println!("  probe: {left} bytes left; the C library's bounds say {c_library:?}");
        match limit {
            Some(limit) => {
                assert!(
                    left <= limit && left + ABOVE_MAIN_ALLOWANCE >= limit,
                    "on a main thread with a {limit}-byte stack limit the probe says only \
                     {left} bytes are left"
                );
                // glibc derives the same floor for `pthread_getattr_np`, from the
                // same two numbers. The two answers are taken a few frames
                // apart; with 64 KiB pages and a limit that is not a multiple
                // of them the floors can differ by up to 60 KiB more.
                #[cfg(target_env = "gnu")]
                {
                    let c_library = c_library.expect("glibc reports the main stack");
                    assert!(
                        left.abs_diff(c_library) <= 64 * 1024,
                        "the probe ({left}) and glibc ({c_library}) disagree on the main stack"
                    );
                }
            }
            None => {
                let c_library = c_library.expect("the C library reports the main stack");
                assert!(
                    left.abs_diff(c_library) <= 16 * 1024,
                    "with an unlimited stack the probe ({left}) must fall back to the C \
                     library's answer ({c_library})"
                );
            }
        }
        left
    }

    /// The deepest point the recursion of check 2 reached on the main stack,
    /// and how many of its levels ran somewhere else (a heap segment).
    struct Walk {
        start: usize,
        main_window: usize,
        deepest_on_main: usize,
        levels_off_main: usize,
    }

    fn descend(walk: &mut Walk, levels_left: usize) {
        native_stack::maybe_grow(RED_ZONE_BYTES, SEGMENT_BYTES, || {
            let mut frame = [0_u8; FRAME_BYTES];
            let frame = std::hint::black_box(&mut frame);
            frame[0] = 1;
            frame[FRAME_BYTES - 1] = 1;
            let here = frame.as_ptr().addr();
            if here <= walk.start && walk.start - here <= walk.main_window {
                walk.deepest_on_main = walk.deepest_on_main.min(here);
            } else {
                walk.levels_off_main += 1;
            }
            if levels_left > 0 {
                descend(walk, levels_left - 1);
            }
            std::hint::black_box(frame);
        });
    }

    /// Check 2. If the probe put the floor too low, the recursion would run
    /// off the end of the main stack and the process would die. If it put it
    /// too high, the recursion would leave the main stack early.
    fn reserve_moves_to_segments_only_at_the_real_end(limit: Option<usize>, left: usize) {
        let marker = 0_u8;
        let start = std::hint::black_box(&raw const marker).addr();
        let needed = limit.unwrap_or(8 * MIB) + 4 * MIB;
        let mut walk = Walk {
            start,
            main_window: limit.unwrap_or(needed),
            deepest_on_main: start,
            levels_off_main: 0,
        };
        descend(&mut walk, needed / FRAME_BYTES);
        let main_used = start - walk.deepest_on_main;
        println!(
            "  reserve: {needed} bytes of recursion, {main_used} of them on the main stack, \
             {} levels on heap segments",
            walk.levels_off_main
        );
        if let Some(limit) = limit {
            assert!(
                walk.levels_off_main > 0,
                "a recursion bigger than the {limit}-byte stack never left it"
            );
            assert!(
                main_used + RED_ZONE_BYTES + 4 * FRAME_BYTES >= left,
                "the recursion left the main stack after {main_used} bytes, though the probe \
                 said {left} were left"
            );
        }
    }

    fn runtime() -> Runtime {
        RuntimeBuilder::current_thread()
            .build()
            .expect("current-thread runtime")
    }

    fn execute(runtime: &Runtime, conn: &Connection, sql: &str) {
        runtime
            .block_on(conn.execute(sql))
            .unwrap_or_else(|error| panic!("`{sql}` failed: {error:?}"));
    }

    fn integer(runtime: &Runtime, conn: &Connection, sql: &str) -> i64 {
        let rows = runtime
            .block_on(conn.query(sql))
            .unwrap_or_else(|error| panic!("`{sql}` failed: {error:?}"));
        match rows.first().and_then(|row| row.values().first()) {
            Some(SqliteValue::Integer(value)) => *value,
            other => panic!("`{sql}` returned {other:?}, not an integer"),
        }
    }

    fn open(runtime: &Runtime) -> Connection {
        runtime
            .block_on(Connection::open(":memory:"))
            .expect("open an in-memory connection")
    }

    /// Check 3.
    fn engine_runs_on_the_main_thread(limit: usize) {
        let dispatch = tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default());
        tracing::dispatcher::with_default(&dispatch, || {
            let runtime = runtime();
            two_nested_triggers(&runtime, limit);
            recursive_trigger_to_the_cap(&runtime, limit);
            view_chain(&runtime);
            trigger_fk_chain_of_fifty(&runtime, limit);
        });
    }

    /// Run a statement that fires nested trigger programs. On a stack of
    /// 8 MiB or more it must succeed; a smaller one may refuse it, but only
    /// with the typed error and only after rolling it back (`rolled_back`
    /// checks that).
    fn nested_programs(
        runtime: &Runtime,
        conn: &Connection,
        limit: usize,
        sql: &str,
        what: &str,
        rolled_back: impl FnOnce() -> bool,
    ) -> bool {
        match runtime.block_on(conn.execute(sql)) {
            Ok(_) => {
                println!("  engine: {what} ran");
                true
            }
            Err(FrankenError::TriggerRecursionDepthExceeded) if limit < 8 * MIB => {
                assert!(rolled_back(), "the refused {what} must roll back");
                println!("  engine: the guard refused {what} on this small stack");
                false
            }
            Err(error) => {
                panic!("{what} failed on a main thread with a {limit}-byte stack: {error:?}")
            }
        }
    }

    /// A trigger whose body fires a second trigger: the shape the static musl
    /// CLI refused with "too many levels of trigger recursion".
    fn two_nested_triggers(runtime: &Runtime, limit: usize) {
        let conn = open(runtime);
        for sql in [
            "CREATE TABLE t0 (n INTEGER);",
            "CREATE TABLE t1 (n INTEGER);",
            "CREATE TABLE t2 (n INTEGER);",
            "CREATE TRIGGER a AFTER INSERT ON t0 BEGIN INSERT INTO t1 VALUES (new.n); END;",
            "CREATE TRIGGER b AFTER INSERT ON t1 BEGIN INSERT INTO t2 VALUES (new.n); END;",
        ] {
            execute(runtime, &conn, sql);
        }
        let count =
            |table: &str| integer(runtime, &conn, &format!("SELECT count(*) FROM {table};"));
        if nested_programs(
            runtime,
            &conn,
            limit,
            "INSERT INTO t0 VALUES (7);",
            "two nested triggers",
            || count("t0") + count("t1") + count("t2") == 0,
        ) {
            assert_eq!(integer(runtime, &conn, "SELECT sum(n) FROM t2;"), 7);
        }
    }

    /// `MAX_TRIGGER_DEPTH - 1` nested firings, the deepest the cap admits. At
    /// this workspace's ~186 KiB per level that needs well under 8 MiB.
    fn recursive_trigger_to_the_cap(runtime: &Runtime, limit: usize) {
        let conn = open(runtime);
        for sql in [
            "PRAGMA recursive_triggers = ON;".to_owned(),
            "CREATE TABLE r (n INTEGER);".to_owned(),
            format!(
                "CREATE TRIGGER grow AFTER INSERT ON r WHEN new.n < {MAX_TRIGGER_DEPTH} \
                 BEGIN INSERT INTO r VALUES (new.n + 1); END;"
            ),
        ] {
            execute(runtime, &conn, &sql);
        }
        if nested_programs(
            runtime,
            &conn,
            limit,
            "INSERT INTO r VALUES (1);",
            "a recursive trigger to the depth cap",
            || integer(runtime, &conn, "SELECT count(*) FROM r;") == 0,
        ) {
            assert_eq!(
                integer(runtime, &conn, "SELECT max(n) FROM r;"),
                MAX_TRIGGER_DEPTH as i64
            );
        }
    }

    /// A 128-deep view chain: view expansion and every statement go through
    /// the stack reserve.
    fn view_chain(runtime: &Runtime) {
        const DEPTH: usize = 128;
        let conn = open(runtime);
        execute(runtime, &conn, "CREATE VIEW v0 AS SELECT 1 AS x;");
        for level in 1..=DEPTH {
            execute(
                runtime,
                &conn,
                &format!(
                    "CREATE VIEW v{level} AS SELECT x + 1 AS x FROM v{};",
                    level - 1
                ),
            );
        }
        assert_eq!(
            integer(runtime, &conn, &format!("SELECT x FROM v{DEPTH};")),
            DEPTH as i64 + 1
        );
        println!("  engine: a {DEPTH}-deep view chain answered");
    }

    /// A trigger, 48 FK cascades and a trigger: aggregate depth 50, exactly
    /// what the semantic cap admits, so a refusal here can only come from the
    /// stack guard. A 32 MiB stack has room for it and must run it. On a
    /// smaller stack the guard may refuse it, with the typed error and a full
    /// rollback. A guard that cannot see the stack lets it run off the end of
    /// the stack instead, and the child dies. In this workspace's test
    /// profile a level costs about 186 KiB, so the chain needs about 9.3 MiB
    /// and a 2 MiB stack must refuse it.
    fn trigger_fk_chain_of_fifty(runtime: &Runtime, limit: usize) {
        let links = MAX_TRIGGER_PROGRAM_DEPTH - 2;
        let conn = open(runtime);
        execute(runtime, &conn, "PRAGMA foreign_keys = ON;");
        execute(runtime, &conn, "CREATE TABLE trigger_log (entry INTEGER);");
        execute(runtime, &conn, "CREATE TABLE f0 (id INTEGER PRIMARY KEY);");
        for link in 1..=links {
            execute(
                runtime,
                &conn,
                &format!(
                    "CREATE TABLE f{link} (id INTEGER PRIMARY KEY, \
                     parent INTEGER REFERENCES f{}(id) ON DELETE CASCADE);",
                    link - 1
                ),
            );
        }
        execute(runtime, &conn, "INSERT INTO f0 VALUES (1);");
        for link in 1..=links {
            execute(
                runtime,
                &conn,
                &format!("INSERT INTO f{link} VALUES (1, 1);"),
            );
        }
        execute(
            runtime,
            &conn,
            "CREATE TABLE start (id INTEGER PRIMARY KEY);",
        );
        execute(runtime, &conn, "INSERT INTO start VALUES (1);");
        execute(
            runtime,
            &conn,
            "CREATE TRIGGER start_trg AFTER DELETE ON start \
             BEGIN DELETE FROM f0 WHERE id = OLD.id; END;",
        );
        execute(
            runtime,
            &conn,
            &format!(
                "CREATE TRIGGER tail_trg AFTER DELETE ON f{links} \
                 BEGIN INSERT INTO trigger_log VALUES (1); END;"
            ),
        );
        let outcome = runtime.block_on(conn.execute("DELETE FROM start WHERE id = 1;"));
        let logged = integer(runtime, &conn, "SELECT count(*) FROM trigger_log;");
        let tail_rows = integer(runtime, &conn, &format!("SELECT count(*) FROM f{links};"));
        match outcome {
            Ok(_) => {
                assert!(
                    !(cfg!(debug_assertions) && limit <= 2 * MIB),
                    "a 50-level trigger/FK chain needs about 9.3 MiB in a test build, yet a \
                     2 MiB stack admitted it"
                );
                assert_eq!((logged, tail_rows), (1, 0), "the whole chain must have run");
                println!("  engine: a 50-level trigger/FK chain ran");
            }
            Err(FrankenError::TriggerRecursionDepthExceeded) => {
                assert!(
                    limit < 32 * MIB,
                    "a 32 MiB stack has room for the 50-level chain, yet the guard refused it"
                );
                assert_eq!(
                    (logged, tail_rows),
                    (0, 1),
                    "the refused statement must roll back every nested change"
                );
                assert_eq!(integer(runtime, &conn, "SELECT 41 + 1;"), 42);
                println!("  engine: the guard refused a 50-level trigger/FK chain, rolled back");
            }
            Err(error) => panic!("the 50-level trigger/FK chain failed: {error:?}"),
        }
    }
}
