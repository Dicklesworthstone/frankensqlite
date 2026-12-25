//! Run separate hosts against the shared library Cargo built for this test.
#![cfg(unix)]

use std::env;
use std::process::Command;

/// Python's own `sqlite3` module, an application written for SQLite's library,
/// runs on this one and gets the answers it gets from SQLite.
#[cfg(target_os = "linux")]
#[test]
fn pythons_sqlite3_module_gets_the_same_answers_as_from_sqlite() {
    let output = Command::new("python3")
        .arg("-I")
        .arg(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/python_module.py"
        ))
        .arg(env::current_exe().unwrap())
        .arg("libfsqlite_c_api.so")
        .output()
        .expect("run Python 3 with sqlite3");
    assert!(
        output.status.success(),
        "exited {}\nstdout: {}\nstderr: {}",
        output.status,
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn native_client_round_trips_bound_values_through_sqlite() {
    let runner = env::current_exe().unwrap();
    let name = format!("libfsqlite_c_api{}", env::consts::DLL_SUFFIX);
    let output = Command::new("python3")
        .args(["-I", "-c", include_str!("binding_client.py")])
        .arg(&runner)
        .arg(&name)
        .output()
        .expect("run Python 3 with ctypes and sqlite3");
    assert!(
        output.status.success() && output.stdout == b"SQLite verified all three parcels\n",
        "client of {name} for {runner:?} exited {}\nstdout: {}\nstderr: {}",
        output.status,
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}
