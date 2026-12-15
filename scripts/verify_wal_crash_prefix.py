"""Verify acknowledged WAL history across process death (bd-6hdwo.42).

Build fsqlite-cli with --features fsqlite-core/fault-injection. Run with
python3 scripts/verify_wal_crash_prefix.py PATH_TO_FSQLITE PATH_TO_SQLITE3 NEW_DIR
on Unix. Each case keeps its inputs, live transcript and both recovery images.
The witness is emitted inside the engine before the parent sends SIGKILL.
--repair opts in to WAL repair for the process-loss matrix. --damage runs
a separate media corruption matrix using fresh copies of an acknowledged
WAL with and without its last repair group. None of these cuts power.
"""
import argparse
from contextlib import ExitStack
from hashlib import sha256
from itertools import product
import json
import os
from pathlib import Path
import select
import shutil
import signal
import struct
import subprocess
import time


CERTIFICATE = "commit_after_certificate"
APPEND = "commit_after_frame_append"
SYNC = "commit_after_wal_sync_before_publish"
PUBLISH = "commit_after_publish_before_unlock"
PHASES = (CERTIFICATE, APPEND, SYNC, PUBLISH, "checkpoint_after_backfill_before_sync",
          "checkpoint_before_wal_reset", "checkpoint_after_wal_reset")
MARK = "fsqlite-crash-point-paused:"
SETUP = "PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL; PRAGMA synchronous; PRAGMA wal_autocheckpoint=0; PRAGMA raptorq_repair_symbols;"
READ = "SELECT id, tag, hex(body) FROM entries ORDER BY id; PRAGMA integrity_check;"


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def valid(phase, acknowledged, pending, recovered):
    """Exactly the acknowledged prefix plus the phase-permitted atomic tail."""
    if phase not in PHASES or bool(pending) != phase.startswith("commit_"):
        return False
    if phase in (SYNC, PUBLISH):
        return recovered == acknowledged + pending
    return recovered == acknowledged or (phase == APPEND and recovered == acknowledged + pending)


def self_test():
    a, b = ["1", "2"], ["3", "4"]
    require(valid(APPEND, a, b, a + b), "lost acknowledgement")
    require(valid(APPEND, a, b, a), "tail absent")
    for bad in ([], a[1:], a + b[:1], a + a, b + a, a + b + ["7"]):
        require(not valid(APPEND, a, b, bad), ("illegal history accepted", bad))
    require(not valid(CERTIFICATE, a, b, a + b), "unwritten tail")
    require(not valid(SYNC, a, b, a), "durable tail missing")
    require(not valid("unknown", a, [], a), "invalid point")
    require(not valid(PHASES[-1], a, [], a + ["rolled back"]), "rollback leaked")
    # A magic prefix, a duplicate index, and an unrelated group's symbol
    # must never qualify the damaged transaction as protected.
    oti, group = bytes(range(22)), bytes(range(16))
    meta = bytes(44) + oti + group
    symbol = b"FSEC\x01" + group + oti + struct.pack("<II", 2, 512) + bytes(512 + 25)
    check_symbol(symbol, meta, 2, 512)
    for body, index in ((symbol[:4], 2), (symbol, 3), (symbol[:5] + bytes(16) + symbol[21:], 2)):
        try:
            check_symbol(body, meta, index, 512)
        except RuntimeError:
            continue
        raise RuntimeError("invalid repair symbol accepted")


def digest(path):
    return sha256(path.read_bytes()).hexdigest()


def image(db):
    files = {p.name: [p.stat().st_size, digest(p)] for p in db.parent.glob(db.name + "*") if p.is_file()}
    wal = Path(str(db) + "-wal")
    header = wal.read_bytes()[:32] if wal.exists() else b""
    return dict(files=files, header=header.hex(), generation=header[12:24].hex())


def query(exe, db, sql):
    result = subprocess.run([exe, db, sql], capture_output=True, text=True, timeout=20, check=False)
    require(result.returncode == 0 and not result.stderr, (exe, sql, result.returncode, result.stderr))
    return result.stdout.splitlines()


def record(log, **details):
    print(json.dumps(details), file=log, flush=True)
    os.fsync(log.fileno())


def stop(child):
    if child.poll() is None:
        child.kill()
    child.wait(timeout=10)
    child.stdin.close()
    child.stdout.close()


def start(stack, exe, db, log, repair=0, **extra):
    env = {k: v for k, v in os.environ.items() if not k.startswith("FSQLITE_CRASH_")}
    child = subprocess.Popen([exe, db], stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                             stderr=subprocess.STDOUT, env={**env, **extra})
    stack.callback(stop, child)
    step(child, log, SETUP, ["wal", "2", "0", str(repair)])
    return child


def step(child, log, sql, expected, phase=None):
    # A paused child waits on stdin. Never queue another line after the
    # target SQL, even a probe, as that could release the tested boundary.
    end = MARK + phase if phase else "statement finished"
    data = sql + (" SELECT 'missed pause';\n" if phase else "\nSELECT 'statement finished';\n")
    record(log, pid=child.pid, sql=sql)
    child.stdin.write(data.encode())
    child.stdin.flush()
    buf = b""
    deadline = time.monotonic() + 15
    while not buf.endswith((end + "\n").encode()):
        require(select.select([child.stdout], [], [], max(0, deadline - time.monotonic()))[0],
                ("unreached", child.pid, end, buf))
        chunk = os.read(child.stdout.fileno(), 4096)
        require(chunk, ("early exit", child.pid, child.poll(), buf))
        buf += chunk
        if b"error:" in buf or b"missed pause" in buf or (MARK.encode() in buf and not phase):
            raise RuntimeError(("unexpected diagnostic or early pause", child.pid, buf))
    require(buf.decode().splitlines() == expected + [end], ("unexpected reply", sql, buf))
    record(log, pid=child.pid, reply=buf.decode())


def transaction(child, log, tx, width, action, phase=None):
    rows = []
    step(child, log, "BEGIN;", [])
    for key in (tx * 2, tx * 2 + 1):
        size = width + key
        step(child, log, f"INSERT INTO entries VALUES({key},'tag{key}',zeroblob({size}));", [])
        rows.append(f"{key}|tag{key}|" + "00" * size)
    step(child, log, action + ";", [], phase)
    if not phase:
        record(log, outcome=action, tx=tx, writer=child.pid)
    return rows


def scenario(exe, stock, directory, log, phase, count, width, peer, repair):
    db = directory / "case.db"
    schema = "PRAGMA journal_mode=WAL; CREATE TABLE entries(id INTEGER PRIMARY KEY, tag TEXT UNIQUE, body BLOB);"
    require(query(stock, db, schema) == ["wal"], "stock fixture")
    committed, pending = [], []
    commit = phase.startswith("commit_")
    nth = 1 + (count - (count // 2 if peer else 0) if commit else 0)
    record(log, phase=phase, nth=nth, count=count, width=width, peer=peer, repair=repair,
           schema=schema, before=image(db))
    with ExitStack() as stack:
        actor = start(stack, exe, db, log, FSQLITE_CRASH_POINT=phase,
                      FSQLITE_CRASH_AFTER=str(nth), FSQLITE_CRASH_ACTION="pause")
        if repair:
            step(actor, log, f"PRAGMA raptorq_repair_symbols={repair}; PRAGMA raptorq_repair_symbols;",
                 [str(repair)] * 2)
        other = start(stack, exe, db, log, repair) if peer else None
        for tx in range(count):
            writer = other if other and tx % 2 else actor
            committed += transaction(writer, log, tx, width, "COMMIT")
        transaction(other or actor, log, count, width, "ROLLBACK")
        if commit:
            pending = transaction(actor, log, count + 1, width, "COMMIT", phase)
        else:
            mode = "RESTART" if count % 2 else "TRUNCATE"
            step(actor, log, f"PRAGMA wal_checkpoint({mode});", [], phase)
        for child in (actor, other):
            if child:
                require(child.poll() is None, ("dead before signal", child.pid))
                child.kill()
                status = child.wait(timeout=10)
                record(log, killed=child.pid, status=status)
                require(status == -signal.SIGKILL, ("incorrect exit", status))
    record(log, crashed=image(db))
    # Make an independent stock view from the database and WAL alone.
    # Neither engine may silently repair the other reader's input first.
    copy = directory / "stock.db"
    shutil.copyfile(db, copy)
    wal = Path(str(db) + "-wal")
    if wal.exists():
        shutil.copyfile(wal, Path(str(copy) + "-wal"))
    recovered = []
    for engine, path in ((stock, copy), (exe, db), (stock, db)):
        lines = query(engine, path, READ)
        record(log, reader=str(engine), db=str(path), sql=READ, rows=lines, after=image(path))
        require(lines[-1:] == ["ok"], ("integrity", lines[-1:]))
        recovered.append(lines[:-1])
    require(recovered[0] == recovered[1] == recovered[2], "different recovered histories")
    require(valid(phase, committed, pending, recovered[0]), "illegal history, see trace")
    return len(recovered[0])


def check_symbol(payload, meta, esi, size):
    """Check the v1 SymbolRecord envelope against its WalFecGroupMeta."""
    # 51-byte header, one page, then flags, checksum and tag (25 bytes).
    require(len(payload) == 51 + size + 25 and payload[:5] == b"FSEC\x01",
            "invalid repair symbol envelope")
    require(payload[5:21] == meta[66:82] and payload[21:43] == meta[44:66],
            "repair symbol belongs to another group")
    require(struct.unpack_from("<II", payload, 43) == (esi, size),
            "wrong repair symbol index or size")


def covered_group(db, budget):
    """Wait for complete repair records for the last commit of a small WAL."""
    wal = Path(str(db) + "-wal").read_bytes()
    size, _, salt1, salt2 = struct.unpack_from(">4I", wal, 8)
    frames, partial = divmod(len(wal) - 32, size + 24)
    require(frames > 0 and not partial and int.from_bytes(wal[-size-20:-size-16], "big"),
            "missing commit frame")
    until = time.monotonic() + 10
    while time.monotonic() < until:
        # A committed WAL can precede creation of the asynchronous sidecar.
        try:
            data = Path(str(db) + "-wal-fec").read_bytes()
        except FileNotFoundError:
            data = b""
        if len(data) < 24:
            time.sleep(0.02)
            continue
        require(struct.unpack_from("<8sIB", data) == (b"FSQLWFCP", 1, budget),
                "wrong sidecar header or repair budget")
        cursor = 24
        remaining = 0
        last = 0
        meta = None
        while cursor + 4 <= len(data):
            length, = struct.unpack_from("<I", data, cursor)
            cursor += 4
            payload = data[cursor:cursor + length]
            cursor += length
            if len(payload) != length:
                break
            if remaining:
                check_symbol(payload, meta, count + budget - remaining, size)
                remaining -= 1
                continue
            # Only a fresh WAL with contiguous, fully protected transactions
            # is a valid input to this damage matrix.
            require(len(payload) >= 90 and payload.startswith(b"FSQLWFEC"), "invalid group")
            expected_first = last + 1
            version, a, b, first, last, pages, page, count, remaining = struct.unpack_from("<9I", payload, 8)
            require((version, a, b, page, count, remaining) ==
                    (1, salt1, salt2, size, last - first + 1, budget), "wrong WAL generation or group")
            require(first == expected_first and first <= last <= frames and pages > 0
                    and len(payload) == 90 + 20 * count,
                    "incomplete WAL repair group")
            # The page-number vector starts at byte 82. Verify against the
            # actual frame headers, including the final commit size.
            for i in range(count):
                frame = 32 + (first - 1 + i) * (size + 24)
                number, = struct.unpack_from("<I", payload, 82 + 4 * i)
                require(struct.unpack_from(">II", wal, frame) ==
                        (number, pages if i + 1 == count else 0), "wrong repair frame")
            meta = payload
        if cursor == len(data) and last == frames and remaining == 0:
            return data, first, last, size
        time.sleep(0.02)
    raise RuntimeError("repair records did not cover the acknowledged tail")


def damage_matrix(exe, stock, output, smoke):
    """Damage new files only. Keep all inputs, including the prior sidecar."""
    db = output / "source.db"
    require(query(stock, db, "PRAGMA journal_mode=WAL; CREATE TABLE entries(id INTEGER PRIMARY KEY, tag TEXT UNIQUE, body BLOB);")
            == ["wal"], "stock fixture")
    with (output / "history.jsonl").open("x") as log, ExitStack() as stack:
        actor = start(stack, exe, db, log)
        step(actor, log, "PRAGMA raptorq_repair_symbols=3; PRAGMA raptorq_repair_symbols;", ["3", "3"])
        prefix = transaction(actor, log, 0, 30, "COMMIT")
        earlier, _, end, _ = covered_group(db, 3)
        complete = prefix + transaction(actor, log, 1, 15248, "COMMIT")
        protected, first, last, size = covered_group(db, 3)
        require(first == end + 1 and last - first >= 4, "need four non-terminal frames")
        actor.kill()
        status = actor.wait(timeout=10)
        require(status == -signal.SIGKILL, "unexpected source exit")
        record(log, status=status, source=image(db), first=first, last=last, page=size,
               earlier=sha256(earlier).hexdigest(), protected=sha256(protected).hexdigest())
    wal = Path(str(db) + "-wal").read_bytes()
    require(protected == Path(str(db) + "-wal-fec").read_bytes(), "sidecar changed after witness")
    cases = product(range(1 if smoke else 20), (1, 2, 3, 4, None))
    for index, (variant, lost) in enumerate(cases):
        directory = output / str(index)
        directory.mkdir()
        path = directory / "damaged.db"
        damaged = bytearray(wal)
        # Exclude the terminal commit frame. Its checksum anchors repair.
        offsets = [32 + (first - 1 + (variant + i) % (last - first)) * (size + 24)
                   + 24 + (64 + 113 * variant) % size for i in range(lost or 1)]
        for offset in offsets:
            damaged[offset] ^= 128
        # None models acknowledged data with only the preceding repair
        # group durable. It is an intentionally unprotected negative control.
        for suffix, data in (("", db.read_bytes()), ("-wal", damaged),
                             ("-wal-fec", protected if lost else earlier)):
            with Path(str(path) + suffix).open("xb") as stream:
                stream.write(data)
                stream.flush()
                os.fsync(stream.fileno())
        restored = bool(lost and lost <= 3)
        with (directory / "history.jsonl").open("x") as log:
            record(log, lost=lost, offsets=offsets, before=image(path), budget=3, protected=bool(lost))
            for engine in (exe, stock):
                result = query(engine, path, READ)
                record(log, reader=str(engine), rows=result, after=image(path))
                require(result == (complete if restored else prefix) + ["ok"], ("incorrect repair", index))
        print(json.dumps(dict(index=index, offsets=offsets, lost=lost, restored=restored)), flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("engine", type=Path)
    parser.add_argument("stock", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--smoke", action="store_true")
    modes = parser.add_mutually_exclusive_group()
    modes.add_argument("--repair", action="store_true", help="opt in to three repair symbols")
    modes.add_argument("--damage", action="store_true", help="damage separate WAL copies")
    args = parser.parse_args()
    self_test()
    args.output.mkdir()
    for exe in (args.engine, args.stock):
        version = subprocess.check_output([exe.resolve(), "--version"], text=True, timeout=15)
        print(json.dumps(dict(path=str(exe), sha256=digest(exe), version=version.strip())))
    if args.damage:
        damage_matrix(args.engine.resolve(), args.stock.resolve(), args.output, args.smoke)
        return
    cases = product(PHASES, (2,) if args.smoke else (2, 3, 4, 5),
                    (10,) if args.smoke else (10, 5000), (False, True))
    failures = []
    reached = 0
    for index, case in enumerate(cases):
        directory = args.output / str(index)
        directory.mkdir()
        with (directory / "history.jsonl").open("x") as log:
            try:
                rows = scenario(args.engine.resolve(), args.stock.resolve(), directory, log, *case,
                                repair=3 if args.repair else 0)
                print(json.dumps(dict(case=case, index=index, repair=args.repair, rows=rows)), flush=True)
                reached += 1
            except (RuntimeError, OSError, subprocess.SubprocessError) as error:
                failures.append(index)
                record(log, error=str(error))
                print(json.dumps(dict(case=case, index=index, error=str(error))), flush=True)
    print(json.dumps(dict(verified=reached, failures=failures)))
    require(not failures and reached == (14 if args.smoke else 112), "incomplete crash matrix")


if __name__ == "__main__":
    main()
