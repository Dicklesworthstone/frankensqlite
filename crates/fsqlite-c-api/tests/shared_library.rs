//! Run a separate host against the shared library Cargo built for this test.
#![cfg(unix)]

use std::env;
use std::process::Command;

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
