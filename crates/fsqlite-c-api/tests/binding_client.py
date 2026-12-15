"""Exercise the same external host against the Cargo cdylib and a packaged library."""

import ctypes as c
import json
import os
from pathlib import Path
import signal
import sqlite3
import sys
import tempfile


OK, CONSTRAINT, RANGE, ROW, DONE = 0, 19, 25, 100, 101
INTEGER, TEXT, BLOB, NULL = 1, 3, 4, 5
TRANSIENT = c.c_void_p(-1)
HANDLE, INT, INT64 = c.c_void_p, c.c_int, c.c_int64


def check(step, actual, expected):
    if actual != expected:
        raise AssertionError(f"{step}: expected {expected!r}, got {actual!r}")


def cargo_library(runner, name):
    if runner.parent.name == "deps":
        return runner.with_name(name)

    # The pinned nightly separates each unit into <hash>/{out,fingerprint}.
    # Match the library Cargo used for this test, even when other feature
    # sets have left similarly named libraries in the same target directory.
    unit = runner.parent.parent
    manifest = unit / "fingerprint/test-integration-test-shared_library.json"
    deps = json.loads(manifest.read_text())["deps"]
    (fingerprint,) = [digest for _, crate, _, digest in deps if crate == "fsqlite_c_api"]
    expected = fingerprint.to_bytes(8, "little").hex()
    matches = [
        stamp.parent.parent / "out" / name
        for stamp in unit.parent.glob("*/fingerprint/lib-fsqlite_c_api")
        if stamp.read_text().strip() == expected
    ]
    if len(matches) != 1:
        raise AssertionError(f"expected one {name} for {manifest} ({expected}), got {matches}")
    return matches[0]


def exercise(library, path):
    api = c.CDLL(str(library.resolve(strict=True)))

    def function(name, result, *args):
        fn = getattr(api, "sqlite3_" + name)
        fn.argtypes = args
        fn.restype = result
        return fn

    connect = function("open", INT, c.c_char_p, c.POINTER(HANDLE))
    close = function("close", INT, HANDLE)
    prepare = function("prepare_v2", INT, HANDLE, c.c_char_p, INT, c.POINTER(HANDLE),
                       c.POINTER(c.c_char_p))
    step = function("step", INT, HANDLE)
    reset = function("reset", INT, HANDLE)
    clear = function("clear_bindings", INT, HANDLE)
    finalize = function("finalize", INT, HANDLE)
    bind_id = function("bind_int64", INT, HANDLE, INT, INT64)
    bind_text = function("bind_text", INT, HANDLE, INT, c.c_char_p, INT, HANDLE)
    bind_blob = function("bind_blob", INT, HANDLE, INT, HANDLE, INT, HANDLE)
    storage_class = function("column_type", INT, HANDLE, INT)
    read_id = function("column_int64", INT64, HANDLE, INT)
    read_text = function("column_text", HANDLE, HANDLE, INT)
    read_blob = function("column_blob", HANDLE, HANDLE, INT)
    length = function("column_bytes", INT, HANDLE, INT)
    last_id = function("last_insert_rowid", INT64, HANDLE)

    expected = [
        (5400001001, "Montréal\0quai 2", b"\x00\x80\xff"),
        (5400001002, "Montréal\0quai 2", b""),
        (5400001003, None, None),
    ]
    seed = sqlite3.connect(path)
    try:
        check("enable WAL", seed.execute("PRAGMA journal_mode=WAL").fetchone(), ("wal",))
        seed.execute("CREATE TABLE parcels(id INTEGER PRIMARY KEY, depot TEXT, proof BLOB)")
    finally:
        seed.close()

    db = HANDLE()
    check("open SQLite file", connect(os.fsencode(path), c.byref(db)), OK)

    def statement(sql):
        stmt = HANDLE()
        check(sql, prepare(db, sql, -1, c.byref(stmt), None), OK)
        if not stmt.value:
            raise AssertionError(f"no statement for {sql!r}")
        return stmt

    insert = statement(b"INSERT INTO parcels VALUES (?1, ?2, ?3)")
    check("reject invalid index", bind_id(insert, 4, 123), RANGE)
    depot = expected[0][1].encode()
    check("bind depot", bind_text(insert, 2, depot, len(depot), TRANSIENT), OK)
    for index, (parcel, _, proof) in enumerate(expected):
        # Reset retains the depot for the second delivery. Clearing removes
        # both it and the empty blob before the third delivery.
        if index == 2:
            check("clear previous values", clear(insert), OK)
        check("bind parcel", bind_id(insert, 1, parcel), OK)
        if proof is not None:
            check("bind proof", bind_blob(insert, 3, proof, len(proof), TRANSIENT), OK)
        check("insert parcel", step(insert), DONE)
        check("last rowid", last_id(db), parcel)
        check("reset successful insert", reset(insert), OK)
        if index == 0:
            check("duplicate key", step(insert), CONSTRAINT)
            check("reset returns the step error once", reset(insert), CONSTRAINT)
            check("reset recovers", reset(insert), OK)
    check("finalize insert", finalize(insert), OK)

    def execute(sql):
        stmt = statement(sql)
        check(sql, step(stmt), DONE)
        check("finalize", finalize(stmt), OK)

    execute(b"BEGIN")
    execute(b"DELETE FROM parcels WHERE id = 5400001001")
    changes = function("changes", INT, HANDLE)
    check("staged deletion", changes(db), 1)
    execute(b"ROLLBACK")

    query = statement(b"SELECT id, depot, proof FROM parcels ORDER BY id")
    for parcel, depot, proof in expected:
        check("next parcel", step(query), ROW)
        check("id storage", storage_class(query, 0), INTEGER)
        check("64-bit id", read_id(query, 0), parcel)
        for column, reader, kind, value in (
            (1, read_text, TEXT, depot.encode() if depot is not None else None),
            (2, read_blob, BLOB, proof),
        ):
            label = f"parcel {parcel} column {column}"
            check(label, storage_class(query, column), NULL if value is None else kind)
            pointer = reader(query, column)
            size = length(query, column)
            check(label + " length", size, len(value or b""))
            if value is None:
                check(label + " null pointer", pointer, None)
            if size:
                if not pointer:
                    raise AssertionError(f"{label}: null data pointer")
                check(label + " bytes", c.string_at(pointer, size), value)
    check("no other parcels", step(query), DONE)
    check("finalize query", finalize(query), OK)
    check("close before independent read", close(db), OK)

    stock = sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)
    try:
        check("SQLite integrity", stock.execute("PRAGMA integrity_check").fetchall(), [("ok",)])
        rows = stock.execute("SELECT id, depot, proof FROM parcels ORDER BY id").fetchall()
        check("SQLite persisted rows", rows, expected)
    finally:
        stock.close()


if __name__ == "__main__":
    signal.alarm(45)
    library = Path(sys.argv[1])
    if len(sys.argv) == 3:
        library = cargo_library(library, sys.argv[2])
    with tempfile.TemporaryDirectory() as directory:
        exercise(library, Path(directory).resolve() / "dispatch.db")
    print("SQLite verified all three parcels")
