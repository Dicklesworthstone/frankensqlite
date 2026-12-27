//! The shell's `.bail`, `.changes`, `.echo`, `.output`, `.once` and
//! `.databases`, the `-bail` option, and a line of only comments before a dot
//! command (bd-shdot). Each case runs a script through the fsqlite binary and
//! checks its exit status, standard output and the files it wrote against what
//! stock 3.54.1's shell gives for the same script
//! (`/data/tmp/fsq_work/stock354/sqlite3` on ts1, 2026-12-24). `{D}` stands
//! for the case's own directory. Standard error is compared byte for byte
//! where the shell prints stock's text (usage lines, `Not a boolean value`,
//! the `.output` open errors); SQL errors and unknown commands keep this
//! shell's own wording, and there only whether something was printed counts.
//! When a `sqlite3` binary is on PATH the same scripts run through it too and
//! must give the same bytes; 3.46.1 differs from 3.54.1 in two cases
//! (`.output off` and `--bom`), which it is then not asked.
#![cfg(unix)]

use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};

struct Case {
    name: &'static str,
    args: &'static [&'static str],
    script: &'static str,
    /// Files the script reads, written to its directory first.
    inputs: &'static [(&'static str, &'static str)],
    /// A database file the script attaches, created (with one table) first.
    seed_db: Option<&'static str>,
    /// Run on the file `{D}/main.db` rather than `:memory:`.
    main_db_file: bool,
    exit: i32,
    stdout: &'static str,
    /// Stock's standard error, when this shell must print the same.
    stderr: Option<&'static str>,
    stock_has_stderr: bool,
    /// Files the script wrote, and their bytes (`None`: not created).
    files: &'static [(&'static str, Option<&'static [u8]>)],
    /// The first stock version whose shell gives these bytes.
    stock_since: (u32, u32),
}

const CASES: &[Case] = &[
    Case {
        name: "changes_counts",
        args: &[],
        script: ".changes on\nCREATE TABLE t(a);\nINSERT INTO t VALUES(1),(2);\nSELECT 1;\nUPDATE t SET a=a+1;\n.changes off\nINSERT INTO t VALUES(3);\nSELECT count(*) FROM t;\n",
        inputs: &[],
        seed_db: None,
        main_db_file: false,
        exit: 0,
        stdout: "changes: 0   total_changes: 0\nchanges: 2   total_changes: 2\n1\nchanges: 2   total_changes: 2\nchanges: 2   total_changes: 4\n3\n",
        stderr: Some(""),
        stock_has_stderr: false,
        files: &[],
        stock_since: (3, 0),
    },
    Case {
        name: "changes_per_batch",
        args: &[],
        script: ".changes on\nCREATE TABLE t(a); INSERT INTO t VALUES(1);\nINSERT INTO t VALUES(2),(3); DELETE FROM t WHERE a=1;\nBEGIN;\nCOMMIT;\nSELECT 1 AS x WHERE 0;\n",
        inputs: &[],
        seed_db: None,
        main_db_file: false,
        exit: 0,
        stdout: "changes: 1   total_changes: 1\nchanges: 1   total_changes: 4\nchanges: 1   total_changes: 4\nchanges: 1   total_changes: 4\nchanges: 1   total_changes: 4\n",
        stderr: Some(""),
        stock_has_stderr: false,
        files: &[],
        stock_since: (3, 0),
    },
    Case {
        name: "changes_not_after_an_error",
        args: &[],
        script: ".changes on\nCREATE TABLE t(a);\nINSERT INTO t VALUES(1); SELECT nosuch; INSERT INTO t VALUES(2);\nSELECT count(*) FROM t;\n",
        inputs: &[],
        seed_db: None,
        main_db_file: false,
        exit: 1,
        stdout: "changes: 0   total_changes: 0\n1\nchanges: 1   total_changes: 1\n",
        stderr: None,
        stock_has_stderr: true,
        files: &[],
        stock_since: (3, 0),
    },
    Case {
        name: "changes_booleans",
        args: &[],
        script: ".changes 1\nSELECT 1;\n.changes no\nSELECT 2;\n.changes YES\nSELECT 3;\n.changes 0x0\nSELECT 4;\n.changes TRUE\nSELECT 5;\n",
        inputs: &[],
        seed_db: None,
        main_db_file: false,
        exit: 0,
        stdout: "1\nchanges: 0   total_changes: 0\n2\n3\nchanges: 0   total_changes: 0\n4\n5\n",
        stderr: Some("ERROR: Not a boolean value: \"TRUE\". Assuming \"no\".\n"),
        stock_has_stderr: true,
        files: &[],
        stock_since: (3, 0),
    },
    Case {
        name: "changes_usage",
        args: &[],
        script: ".changes\n.changes on off\nSELECT 1;\n",
        inputs: &[],
        seed_db: None,
        main_db_file: false,
        exit: 1,
        stdout: "1\n",
        stderr: Some("Usage: .changes on|off\nUsage: .changes on|off\n"),
        stock_has_stderr: true,
        files: &[],
        stock_since: (3, 0),
    },
    Case {
        name: "echo_batches",
        args: &[],
        script: ".echo on\nSELECT 1; SELECT 2;\nSELECT\n  3;\n-- a comment\n.print x\n  SELECT 4;  \nSELECT 5; -- tail\n\n   \n/* block */\n.echo off\nSELECT 6;\n",
        inputs: &[],
        seed_db: None,
        main_db_file: false,
        exit: 0,
        stdout: "SELECT 1; SELECT 2;\n1\n2\nSELECT\n  3;\n3\n-- a comment\n.print x\nx\nSELECT 4;  \n4\nSELECT 5; -- tail\n5\n\n   \n/* block */\n.echo off\n6\n",
        stderr: Some(""),
        stock_has_stderr: false,
        files: &[],
        stock_since: (3, 0),
    },
    Case {
        name: "echo_errors",
        args: &[],
        script: ".echo on\nSELECT nosuch;\nSELECT 7;\n",
        inputs: &[],
        seed_db: None,
        main_db_file: false,
        exit: 1,
        stdout: "SELECT nosuch;\nSELECT 7;\n7\n",
        stderr: None,
        stock_has_stderr: true,
        files: &[],
        stock_since: (3, 0),
    },
    Case {
        name: "echo_incomplete_at_eof",
        args: &[],
        script: ".echo on\nSELECT 8\n",
        inputs: &[],
        seed_db: None,
        main_db_file: false,
        exit: 0,
        stdout: "SELECT 8\n8\n",
        stderr: Some(""),
        stock_has_stderr: false,
        files: &[],
        stock_since: (3, 0),
    },
    Case {
        name: "echo_usage",
        args: &[],
        script: ".echo\n.echo on extra\nSELECT 1;\n",
        inputs: &[],
        seed_db: None,
        main_db_file: false,
        exit: 1,
        stdout: "1\n",
        stderr: Some("Usage: .echo on|off\nUsage: .echo on|off\n"),
        stock_has_stderr: true,
        files: &[],
        stock_since: (3, 0),
    },
    Case {
        name: "bail_on_sql_error",
        args: &[],
        script: ".bail on\nSELECT nosuch;\nSELECT 2;\n",
        inputs: &[],
        seed_db: None,
        main_db_file: false,
        exit: 1,
        stdout: "",
        stderr: None,
        stock_has_stderr: true,
        files: &[],
        stock_since: (3, 0),
    },
    Case {
        name: "bail_off_goes_on",
        args: &[],
        script: ".bail off\nSELECT nosuch;\nSELECT 2;\n",
        inputs: &[],
        seed_db: None,
        main_db_file: false,
        exit: 1,
        stdout: "2\n",
        stderr: None,
        stock_has_stderr: true,
        files: &[],
        stock_since: (3, 0),
    },
    Case {
        name: "bail_after_an_earlier_error",
        args: &[],
        script: "SELECT nosuch;\n.bail on\nSELECT 2;\n",
        inputs: &[],
        seed_db: None,
        main_db_file: false,
        exit: 1,
        stdout: "",
        stderr: None,
        stock_has_stderr: true,
        files: &[],
        stock_since: (3, 0),
    },
    Case {
        name: "bail_on_dot_command_error",
        args: &[],
        script: ".bail on\n.nosuch\nSELECT 2;\n",
        inputs: &[],
        seed_db: None,
        main_db_file: false,
        exit: 1,
        stdout: "",
        stderr: None,
        stock_has_stderr: true,
        files: &[],
        stock_since: (3, 0),
    },
    Case {
        name: "bail_on_usage_error",
        args: &[],
        script: ".bail on\n.changes\nSELECT 2;\n",
        inputs: &[],
        seed_db: None,
        main_db_file: false,
        exit: 1,
        stdout: "",
        stderr: Some("Usage: .changes on|off\n"),
        stock_has_stderr: true,
        files: &[],
        stock_since: (3, 0),
    },
    Case {
        name: "bail_usage",
        args: &[],
        script: ".bail\nSELECT 3;\n",
        inputs: &[],
        seed_db: None,
        main_db_file: false,
        exit: 1,
        stdout: "3\n",
        stderr: Some("Usage: .bail on|off\n"),
        stock_has_stderr: true,
        files: &[],
        stock_since: (3, 0),
    },
    Case {
        name: "bail_booleans",
        args: &[],
        script: ".bail yes\nSELECT nosuch;\nSELECT 3;\n",
        inputs: &[],
        seed_db: None,
        main_db_file: false,
        exit: 1,
        stdout: "",
        stderr: None,
        stock_has_stderr: true,
        files: &[],
        stock_since: (3, 0),
    },
    Case {
        name: "bail_inside_read",
        args: &[],
        script: ".bail on\n.read {D}/inner.sql\nSELECT 3;\n",
        inputs: &[("inner.sql", "SELECT nosuch;\nSELECT 2;\n")],
        seed_db: None,
        main_db_file: false,
        exit: 1,
        stdout: "",
        stderr: None,
        stock_has_stderr: true,
        files: &[],
        stock_since: (3, 0),
    },
    Case {
        name: "bail_option",
        args: &["-bail"],
        script: "SELECT nosuch;\nSELECT 2;\n",
        inputs: &[],
        seed_db: None,
        main_db_file: false,
        exit: 1,
        stdout: "",
        stderr: None,
        stock_has_stderr: true,
        files: &[],
        stock_since: (3, 0),
    },
    Case {
        name: "output_files",
        args: &[],
        script: ".output {D}/o1.txt\nSELECT 1;\n.output\nSELECT 2;\n.output {D}/o2.txt\nSELECT 3;\n.print p\n.output stdout\nSELECT 4;\n",
        inputs: &[],
        seed_db: None,
        main_db_file: false,
        exit: 0,
        stdout: "2\n4\n",
        stderr: Some(""),
        stock_has_stderr: false,
        files: &[
            ("o1.txt", Some(b"1\n".as_slice())),
            ("o2.txt", Some(b"3\np\n".as_slice())),
        ],
        stock_since: (3, 0),
    },
    Case {
        name: "output_replaces_the_file",
        args: &[],
        script: ".output {D}/o3.txt\nSELECT 'first';\n.output {D}/o3.txt\nSELECT 'second';\n.output\n",
        inputs: &[],
        seed_db: None,
        main_db_file: false,
        exit: 0,
        stdout: "",
        stderr: Some(""),
        stock_has_stderr: false,
        files: &[("o3.txt", Some(b"second\n".as_slice()))],
        stock_since: (3, 0),
    },
    Case {
        name: "output_off",
        args: &[],
        script: ".output off\nSELECT 1;\n.output\nSELECT 2;\n",
        inputs: &[],
        seed_db: None,
        main_db_file: false,
        exit: 0,
        stdout: "2\n",
        stderr: Some(""),
        stock_has_stderr: false,
        files: &[],
        stock_since: (3, 54),
    },
    Case {
        name: "output_bom",
        args: &[],
        script: ".output --bom {D}/o4.txt\nSELECT 1;\n.output\n",
        inputs: &[],
        seed_db: None,
        main_db_file: false,
        exit: 0,
        stdout: "",
        stderr: Some(""),
        stock_has_stderr: false,
        files: &[("o4.txt", Some(b"\xef\xbb\xbf1\n".as_slice()))],
        stock_since: (3, 54),
    },
    Case {
        name: "output_bad_path",
        args: &[],
        script: ".output {D}/no/such/dir/x.txt\nSELECT 1;\n",
        inputs: &[],
        seed_db: None,
        main_db_file: false,
        exit: 1,
        stdout: "1\n",
        stderr: Some(
            "Error: cannot open \"{D}/no/such/dir/x.txt\"\nError: cannot write to \"{D}/no/such/dir/x.txt\"\n",
        ),
        stock_has_stderr: true,
        files: &[],
        stock_since: (3, 0),
    },
    Case {
        name: "once_next_sql",
        args: &[],
        script: ".once {D}/o5.txt\nSELECT 5;\nSELECT 6;\n",
        inputs: &[],
        seed_db: None,
        main_db_file: false,
        exit: 0,
        stdout: "6\n",
        stderr: Some(""),
        stock_has_stderr: false,
        files: &[("o5.txt", Some(b"5\n".as_slice()))],
        stock_since: (3, 0),
    },
    Case {
        name: "once_next_dot_command",
        args: &[],
        script: ".once {D}/o6.txt\n.print in-once\n.print after\n",
        inputs: &[],
        seed_db: None,
        main_db_file: false,
        exit: 0,
        stdout: "after\n",
        stderr: Some(""),
        stock_has_stderr: false,
        files: &[("o6.txt", Some(b"in-once\n".as_slice()))],
        stock_since: (3, 0),
    },
    Case {
        name: "once_then_once",
        args: &[],
        script: ".once {D}/o7.txt\n.once {D}/o8.txt\nSELECT 10;\nSELECT 11;\n",
        inputs: &[],
        seed_db: None,
        main_db_file: false,
        exit: 0,
        stdout: "11\n",
        stderr: Some(""),
        stock_has_stderr: false,
        files: &[
            ("o7.txt", Some(b"".as_slice())),
            ("o8.txt", Some(b"10\n".as_slice())),
        ],
        stock_since: (3, 0),
    },
    Case {
        name: "once_ends_on_an_error",
        args: &[],
        script: ".once {D}/o9.txt\nSELECT nosuch;\nSELECT 9;\n",
        inputs: &[],
        seed_db: None,
        main_db_file: false,
        exit: 1,
        stdout: "9\n",
        stderr: None,
        stock_has_stderr: true,
        files: &[("o9.txt", Some(b"".as_slice()))],
        stock_since: (3, 0),
    },
    Case {
        name: "once_multiline_batch",
        args: &[],
        script: ".once {D}/o10.txt\nSELECT\n  12; SELECT 13;\nSELECT 14;\n",
        inputs: &[],
        seed_db: None,
        main_db_file: false,
        exit: 0,
        stdout: "14\n",
        stderr: Some(""),
        stock_has_stderr: false,
        files: &[("o10.txt", Some(b"12\n13\n".as_slice()))],
        stock_since: (3, 0),
    },
    Case {
        name: "once_with_echo",
        args: &[],
        script: ".echo on\n.once {D}/o11.txt\nSELECT 1;\nSELECT 2;\n",
        inputs: &[],
        seed_db: None,
        main_db_file: false,
        exit: 0,
        stdout: ".once {D}/o11.txt\nSELECT 2;\n2\n",
        stderr: Some(""),
        stock_has_stderr: false,
        files: &[("o11.txt", Some(b"SELECT 1;\n1\n".as_slice()))],
        stock_since: (3, 0),
    },
    Case {
        name: "once_without_a_file",
        args: &[],
        script: ".once\nSELECT 15;\n",
        inputs: &[],
        seed_db: None,
        main_db_file: false,
        exit: 0,
        stdout: "15\n",
        stderr: Some(""),
        stock_has_stderr: false,
        files: &[],
        stock_since: (3, 0),
    },
    Case {
        name: "output_survives_read",
        args: &[],
        script: ".read {D}/redirect.sql\nSELECT 'after-read';\n.output\nSELECT 'stdout';\n",
        inputs: &[("redirect.sql", ".output {D}/o12.txt\nSELECT 'in-read';\n")],
        seed_db: None,
        main_db_file: false,
        exit: 0,
        stdout: "stdout\n",
        stderr: Some(""),
        stock_has_stderr: false,
        files: &[("o12.txt", Some(b"in-read\nafter-read\n".as_slice()))],
        stock_since: (3, 0),
    },
    Case {
        name: "databases_memory",
        args: &[],
        script: ".databases\nATTACH ':memory:' AS aux;\n.databases\n.da\n",
        inputs: &[],
        seed_db: None,
        main_db_file: false,
        exit: 0,
        stdout: "main: \"\" r/w\nmain: \"\" r/w\naux: \"\" r/w\nmain: \"\" r/w\naux: \"\" r/w\n",
        stderr: Some(""),
        stock_has_stderr: false,
        files: &[],
        stock_since: (3, 0),
    },
    Case {
        name: "databases_files",
        args: &[],
        script: "CREATE TABLE z(a);\nATTACH '{D}/other.db' AS other;\n.databases\n",
        inputs: &[],
        seed_db: Some("other.db"),
        main_db_file: true,
        exit: 0,
        stdout: "main: {D}/main.db r/w\nother: {D}/other.db r/w\n",
        stderr: Some(""),
        stock_has_stderr: false,
        files: &[],
        stock_since: (3, 0),
    },
    Case {
        name: "abbreviations",
        args: &[],
        script: ".bai on\n.cha on\n.ec on\n.cha off\n.ec off\n.ou {D}/o13.txt\nSELECT 16;\n.out\n.onc {D}/o14.txt\nSELECT 17;\n.databa\n",
        inputs: &[],
        seed_db: None,
        main_db_file: false,
        exit: 0,
        stdout: ".cha off\n.ec off\nmain: \"\" r/w\n",
        stderr: Some(""),
        stock_has_stderr: false,
        files: &[
            ("o13.txt", Some(b"16\n".as_slice())),
            ("o14.txt", Some(b"17\n".as_slice())),
        ],
        stock_since: (3, 0),
    },
    Case {
        name: "not_abbreviations",
        args: &[],
        script: ".ba on\n.ch on\nSELECT 18;\n",
        inputs: &[],
        seed_db: None,
        main_db_file: false,
        exit: 1,
        stdout: "18\n",
        stderr: None,
        stock_has_stderr: true,
        files: &[],
        stock_since: (3, 0),
    },
    Case {
        name: "not_commands",
        args: &[],
        script: ".bailx on\n.echoes on\n.onces x\nSELECT 19;\n",
        inputs: &[],
        seed_db: None,
        main_db_file: false,
        exit: 1,
        stdout: "19\n",
        stderr: None,
        stock_has_stderr: true,
        files: &[],
        stock_since: (3, 0),
    },
    Case {
        name: "comment_lines_before_dot_commands",
        args: &[],
        script: "-- setup\n.print x\nSELECT 1;\n/* c2 */\n.print y\n  -- indented\n.print z\n",
        inputs: &[],
        seed_db: None,
        main_db_file: false,
        exit: 0,
        stdout: "x\n1\ny\nz\n",
        stderr: Some(""),
        stock_has_stderr: false,
        files: &[],
        stock_since: (3, 0),
    },
    Case {
        name: "block_comment_spanning_lines",
        args: &[],
        script: "/* open\n.print x\n*/ SELECT 1;\n.print y\n",
        inputs: &[],
        seed_db: None,
        main_db_file: false,
        exit: 0,
        stdout: "1\ny\n",
        stderr: Some(""),
        stock_has_stderr: false,
        files: &[],
        stock_since: (3, 0),
    },
];

/// Runs `case` through `shell` in a new directory; the result with that
/// directory written as `{D}`, and the files the case reads back.
fn run_case(shell: &Path, case: &Case) -> (Output, String, String, Vec<Option<Vec<u8>>>) {
    let dir = tempfile::tempdir().expect("tempdir");
    let d = dir.path().to_str().expect("utf8 tempdir");
    for (name, content) in case.inputs {
        fs::write(dir.path().join(name), content.replace("{D}", d)).expect("write input");
    }
    if let Some(name) = case.seed_db {
        let seed = rusqlite::Connection::open(dir.path().join(name)).expect("seed open");
        seed.execute_batch("CREATE TABLE seed(a);").expect("seed");
    }
    let main_db = if case.main_db_file {
        format!("{d}/main.db")
    } else {
        String::from(":memory:")
    };
    // ubs:ignore - the test's own binary or the stock shell under test; argv is not shell-evaluated.
    let mut child = Command::new(shell)
        .args(case.args)
        .arg(&main_db)
        .current_dir(dir.path())
        .env_clear()
        .env("HOME", d)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        // ubs:ignore - integration test helper; the panic is the test's failure report.
        .unwrap_or_else(|error| panic!("start {}: {error}", shell.display()));
    child
        .stdin
        .take()
        .expect("stdin")
        .write_all(case.script.replace("{D}", d).as_bytes())
        .expect("write script");
    let output = child.wait_with_output().expect("shell output");
    let stdout = String::from_utf8_lossy(&output.stdout).replace(d, "{D}");
    let stderr = String::from_utf8_lossy(&output.stderr).replace(d, "{D}");
    let files = case
        .files
        .iter()
        .map(|(name, _)| fs::read(dir.path().join(name)).ok())
        .collect();
    (output, stdout, stderr, files)
}

/// Every way `shell`'s run of `case` differs from the expected bytes.
fn differences(shell: &Path, case: &Case) -> Vec<String> {
    let (output, stdout, stderr, files) = run_case(shell, case);
    let mut found = Vec::new();
    if output.status.code() != Some(case.exit) {
        found.push(format!(
            "exit {:?}, expected {}",
            output.status.code(),
            case.exit
        ));
    }
    if stdout != case.stdout {
        found.push(format!("stdout {stdout:?}, expected {:?}", case.stdout));
    }
    match case.stderr {
        Some(expected) if stderr != expected => {
            found.push(format!("stderr {stderr:?}, expected {expected:?}"));
        }
        _ if stderr.is_empty() == case.stock_has_stderr => {
            found.push(format!(
                "stderr {stderr:?}, expected {}",
                if case.stock_has_stderr {
                    "a message"
                } else {
                    "nothing"
                }
            ));
        }
        _ => {}
    }
    for ((name, expected), got) in case.files.iter().zip(files) {
        if got.as_deref() != *expected {
            found.push(format!(
                "{name}: {:?}, expected {:?}",
                got.as_deref().map(String::from_utf8_lossy),
                expected.map(String::from_utf8_lossy)
            ));
        }
    }
    found
}

#[test]
fn dot_commands_give_stock_bytes() {
    let fsqlite = Path::new(env!("CARGO_BIN_EXE_fsqlite"));
    let mut failed = Vec::new();
    for case in CASES {
        for difference in differences(fsqlite, case) {
            failed.push(format!("{}: {difference}", case.name));
        }
    }
    assert!(
        failed.is_empty(),
        "{} differences from stock 3.54.1:\n{}",
        failed.len(),
        failed.join("\n")
    );
    println!("event=bd_shdot cases={} differences=0", CASES.len());
}

/// The expected bytes are stock's: the system shell, when there is one, gives
/// them too (its own error wording aside).
#[test]
fn the_system_sqlite3_gives_the_same_bytes() {
    let Some((sqlite3, version)) = system_sqlite3() else {
        eprintln!("SKIP: no sqlite3 on PATH");
        return;
    };
    let mut failed = Vec::new();
    let mut asked = 0;
    for case in CASES.iter().filter(|case| version >= case.stock_since) {
        asked += 1;
        for difference in differences(&sqlite3, case) {
            failed.push(format!("{}: {difference}", case.name));
        }
    }
    assert!(
        failed.is_empty(),
        "system sqlite3 {version:?}:\n{}",
        failed.join("\n")
    );
    println!("event=bd_shdot_stock sqlite={version:?} cases={asked}");
}

/// The `sqlite3` on PATH and its `(major, minor)` version.
fn system_sqlite3() -> Option<(PathBuf, (u32, u32))> {
    let path = std::env::split_paths(&std::env::var_os("PATH")?)
        .map(|dir| dir.join("sqlite3"))
        .find(|path| path.is_file())?;
    // ubs:ignore - the test's own binary or the stock shell under test; argv is not shell-evaluated.
    let output = Command::new(&path).arg("--version").output().ok()?;
    if !output.status.success() {
        return None;
    }
    let text = String::from_utf8_lossy(&output.stdout);
    let mut parts = text.split_whitespace().next()?.split('.');
    let major = parts.next()?.parse().ok()?;
    let minor = parts.next()?.parse().ok()?;
    Some((path, (major, minor)))
}
