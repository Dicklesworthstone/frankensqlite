#!/usr/bin/env python3
"""User-shape scorecard: FrankenSQLite CLI builds vs stock sqlite3 (bd-w4pr1.4).

Times the workloads a user of an embedded database actually runs, on
file-backed databases at realistic size, through each engine's command-line
shell: bulk load of 1M rows, scans, GROUP BY, point lookups, joins, sorting,
windows, index builds, UPDATE/DELETE, autocommit and small-transaction writes,
an in-memory script, and 8 concurrent writer processes.

Every arm runs the identical SQL; each workload's final answer is compared
with the first arm (stock sqlite3), so a fast wrong answer is flagged. Each
run records wall time, CPU time (user + system) and peak RSS (wait4), and each
arm records the binary's
SHA-256, its version output, and host load before and after.

Run it in its own memory-capped cgroup. A runaway build (an old release grew to
16 GB here) must not take the calling session with it:

    scripts/build_stock_sqlite3.sh /path/to/stock354
    systemd-run --user --scope --quiet -p MemoryMax=12G -p MemorySwapMax=0 \\
        python3 -I scripts/user_shape_scorecard.py --work /path/to/scratch \\
        --out scorecard.json --md scorecard.md \\
        sqlite354=/path/to/stock354/sqlite3 head=target/release-perf/fsqlite \\
        v0.4.13=/path/to/fsqlite-0.4.13 sqlite354_end=/path/to/stock354/sqlite3

The first arm is the baseline for ratios (time_arm / time_baseline; >1 means
slower than the baseline). Repeat the stock arm last to see host drift (an A/A
check). The run is resumable: arms already present in --out are skipped.

The stock arm is SQLite 3.54.1 built from its amalgamation with the system
build's compile options (scripts/build_stock_sqlite3.sh), not the distribution's
/usr/bin/sqlite3 (bd-31oat, 2026-11-21). Measured in one invocation on
thinkstation1, that shell runs 5-17% fewer instructions than Debian's 3.46.1 on
every row and is more than 5% faster on nine: about half of it is the newer
version (against the same recipe's 3.46.1) and half the build itself. Name the
stock version with every ratio; add /usr/bin/sqlite3 as a second arm to compare
with an older system shell.

Every connection runs SESSION first: synchronous=NORMAL and secure_delete off
(Debian's sqlite3 defaults them to FULL and on). Before anything is measured,
the settings in PARITY_SETTINGS are read back from every arm in each shape the
rows run in, and the run stops if any arm differs or secure_delete is not 0.
This is a diagnostic, not release evidence: see bd-uh1fv for the citable
gauntlet requirements.
"""
import argparse
import hashlib
import json
import os
import platform
import re
import statistics
import subprocess
import threading
import time

# Every connection runs SESSION first (bd-w4pr1.13, 2026-11-20), so both arms do the same work:
# - secure_delete off, upstream's default. Debian's sqlite3 is compiled with SQLITE_SECURE_DELETE, so
#   its arm zeroed freed content while fsqlite's did not (bd-i2u1c).
# - synchronous=NORMAL on the connections that skip PRE too (the reads, the in-memory script and the
#   multi-process writers). Stock defaults to FULL (a WAL sync at every commit) and fsqlite to NORMAL.
SESSION = "PRAGMA synchronous=NORMAL;\nPRAGMA secure_delete=0;\n"
PRE = "PRAGMA journal_mode=WAL;\n" + SESSION
N = 1_000_000
# The settings every arm must run with alike, read back from each arm in each shape its rows run in.
PARITY_SETTINGS = ("synchronous", "secure_delete", "journal_mode", "cache_size", "page_size",
                   "temp_store", "wal_autocheckpoint")

BASE_SETUP = PRE + f"""
CREATE TABLE t(id INTEGER PRIMARY KEY, a INTEGER, b TEXT, c REAL);
BEGIN;
INSERT INTO t SELECT value, (value*7919)%1000, 'row-'||value, value*1.5 FROM generate_series(1,{N});
COMMIT;
SELECT count(*), sum(a) FROM t;
"""
BASE_EXTRA = PRE + """
CREATE TABLE u(a INTEGER PRIMARY KEY, name TEXT);
INSERT INTO u SELECT value, 'name-'||value FROM generate_series(0,999);
CREATE TABLE p(k INTEGER);
INSERT INTO p SELECT (value*7919)%1000000+1 FROM generate_series(1,200000);
CREATE TABLE v1(k INTEGER, x INTEGER);
CREATE TABLE v2(k INTEGER, y INTEGER);
INSERT INTO v1 SELECT (value*31)%5000, value FROM generate_series(1,5000);
INSERT INTO v2 SELECT (value*17)%5000, value FROM generate_series(1,5000);
SELECT count(*) FROM p;
"""
READS = {
    "open": "SELECT 1;",
    "scan_filter_agg": "SELECT count(*), sum(a) FROM t WHERE a > 500;",
    "group_by_1000_groups": "SELECT count(*), sum(n) FROM (SELECT a, count(*) n FROM t GROUP BY a);",
    "rowid_lookups_200k": "SELECT count(*), sum(t.a) FROM p CROSS JOIN t WHERE t.id = p.k;",
    "join_1M_to_pk_1000": "SELECT count(*), sum(length(u.name)) FROM t JOIN u ON u.a = t.a;",
    "order_by_text_limit10": "SELECT count(*), sum(id) FROM (SELECT id FROM t ORDER BY b DESC LIMIT 10);",
    "window_row_number": "SELECT sum(rn) FROM (SELECT row_number() OVER (PARTITION BY a ORDER BY c) rn FROM t);",
    "join_no_index_5k_x_5k": "SELECT count(*) FROM v1 JOIN v2 ON v1.k = v2.k;",
    "count_star": "SELECT count(*) FROM t;",
}
MUT_SETUP = PRE + """
CREATE TABLE m(id INTEGER PRIMARY KEY, a INTEGER, b TEXT, c REAL);
BEGIN;
INSERT INTO m SELECT value, (value*7919)%1000, 'row-'||value, value*1.5 FROM generate_series(1,300000);
COMMIT;
SELECT count(*) FROM m;
"""
MUTS = {
    "create_index_int_300k": "CREATE INDEX m_a ON m(a);\nSELECT count(*) FROM m;",
    "update_10pct_300k": "UPDATE m SET a = a + 1 WHERE id % 10 = 0;\nSELECT sum(a) FROM m;",
    "delete_14pct_300k": "DELETE FROM m WHERE id % 7 = 0;\nSELECT count(*) FROM m;",
}
MEM_SCRIPT = SESSION + """
CREATE TABLE t(id INTEGER PRIMARY KEY, a INTEGER, b TEXT, c REAL);
INSERT INTO t SELECT value, (value*7919)%1000, 'row-'||value, value*1.5 FROM generate_series(1,200000);
CREATE TABLE u(a INTEGER PRIMARY KEY, name TEXT);
INSERT INTO u SELECT value, 'name-'||value FROM generate_series(0,999);
SELECT count(*), sum(a) FROM t WHERE a > 500;
SELECT count(*), sum(n) FROM (SELECT a, count(*) n FROM t GROUP BY a);
SELECT count(*), sum(length(u.name)) FROM t JOIN u ON u.a = t.a;
UPDATE t SET a = a + 1 WHERE id % 10 = 0;
DELETE FROM t WHERE id % 7 = 0;
SELECT count(*), sum(a) FROM t;
"""


def autocommit_script(n):
    lines = [PRE, "CREATE TABLE e(id INTEGER PRIMARY KEY, w INTEGER, s TEXT);"]
    lines += [f"INSERT INTO e(w,s) VALUES({i},'payload-{i}');" for i in range(n)]
    lines.append("SELECT count(*) FROM e;")
    return "\n".join(lines) + "\n"


def txn_script():
    lines = [PRE, "CREATE TABLE e(id INTEGER PRIMARY KEY, w INTEGER, s TEXT);"]
    for i in range(1000):
        lines.append("BEGIN;")
        lines += [f"INSERT INTO e(w,s) VALUES({i},'p-{i}-{j}');" for j in range(10)]
        lines.append("COMMIT;")
    lines.append("SELECT count(*) FROM e;")
    return "\n".join(lines) + "\n"


def oom_victim_first():
    # The engine, never this driver, should be the OOM killer's first choice.
    with open("/proc/self/oom_score_adj", "w", encoding="ascii") as fh:
        fh.write("1000")


def spawn(binp, db, stdin_bytes):
    return subprocess.Popen([binp, db], stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                            stderr=subprocess.PIPE, preexec_fn=oom_victim_first)


def reap(p, deadline):
    """Wait for p with a deadline; return (rc, timed_out, peak_rss_kib, cpu_s)."""
    fired = threading.Event()

    def kill():
        fired.set()
        p.kill()

    timer = threading.Timer(max(0.0, deadline - time.perf_counter()), kill)
    timer.start()
    _, status, usage = os.wait4(p.pid, 0)
    timer.cancel()
    p.returncode = os.waitstatus_to_exitcode(status)
    return p.returncode, fired.is_set(), usage.ru_maxrss, usage.ru_utime + usage.ru_stime


def run(binp, db, script, timeout):
    t0 = time.perf_counter()
    p = spawn(binp, db, script)
    out, err = [], []
    readers = [threading.Thread(target=lambda s=p.stdout: out.append(s.read())),
               threading.Thread(target=lambda s=p.stderr: err.append(s.read()))]
    for r in readers:
        r.start()
    try:
        p.stdin.write(script.encode())
        p.stdin.close()
    except BrokenPipeError:
        pass
    rc, timed_out, rss, cpu = reap(p, t0 + timeout)
    wall = time.perf_counter() - t0
    for r in readers:
        r.join()
    return {"s": wall, "cpu_s": cpu, "rc": rc, "timeout": timed_out, "rss_kib": rss,
            "out": b"".join(out).decode(errors="replace").strip(),
            "err": b"".join(err).decode(errors="replace").strip()[:300]}


def last_line(s):
    lines = [x for x in s.strip().split("\n") if x.strip()]
    return re.sub(r"[\s']", "", lines[-1]) if lines else ""


def summarize(runs):
    ok = [r for r in runs if not r["timeout"] and r["rc"] == 0 and "rror" not in r["err"]]
    return {"median_s": round(statistics.median(r["s"] for r in ok), 4) if ok else None,
            # CPU time matters beside wall: fsqlite's parallel scan workers (default min(cores, 8))
            # can win wall time by spending more total CPU than stock's single thread.
            "median_cpu_s": round(statistics.median(r["cpu_s"] for r in ok), 4) if ok else None,
            "all_cpu_s": [round(r["cpu_s"], 3) for r in runs],
            "all_s": [round(r["s"], 3) for r in runs],
            "peak_rss_mib": max((r["rss_kib"] for r in runs), default=0) // 1024,
            "timeouts": sum(r["timeout"] for r in runs),
            "errors": sum(1 for r in runs if r not in ok and not r["timeout"]),
            "answer": last_line(runs[-1]["out"]),
            "err": runs[-1]["err"][:160]}


def multiproc(binp, work, tag, timeout, nproc=8, nrows=500):
    db = os.path.join(work, f"{tag}_mp_{time.time_ns()}.db")
    r0 = run(binp, db, PRE + "CREATE TABLE e0(id INTEGER PRIMARY KEY, w INTEGER, s TEXT);\n", timeout)
    if r0["rc"] != 0:
        return dict(r0, err="setup: " + r0["err"])
    t0 = time.perf_counter()
    procs = []
    for k in range(nproc):
        body = ["PRAGMA busy_timeout=10000;", SESSION.strip()]
        body += [f"INSERT INTO e0(w,s) VALUES({k},'w{k}-{i}');" for i in range(nrows)]
        p = spawn(binp, db, None)
        p.stdin.write(("\n".join(body) + "\n").encode())
        p.stdin.close()
        procs.append(p)
    rss, timed_out, errs, cpu = 0, False, 0, 0.0
    for p in procs:
        _, to, r, c = reap(p, t0 + timeout)
        rss, timed_out, cpu = max(rss, r), timed_out or to, cpu + c
        errs += p.stderr.read().decode(errors="replace").count("rror")
    wall = time.perf_counter() - t0
    count = run(binp, db, "SELECT count(*) FROM e0;\n", timeout)
    # `summarize` fails a run whose `err` mentions an error, so a clean run reports nothing:
    # "0 error lines" marked every arm of this row as failed, stock included.
    return {"s": wall, "cpu_s": cpu, "rc": 0 if errs == 0 else 1, "timeout": timed_out,
            "rss_kib": rss, "out": f"{last_line(count['out'])}of{nproc * nrows}",
            "err": f"{errs} error lines" if errs else ""}


def provenance(binp):
    with open(binp, "rb") as fh:
        data = fh.read()
    try:
        version = subprocess.run([binp, "--version"], capture_output=True, text=True,
                                 timeout=10).stdout.strip()[:80]
    except (OSError, subprocess.SubprocessError):
        version = "unknown"
    return {"path": binp, "sha256": hashlib.sha256(data).hexdigest(), "version": version,
            "loadavg_start": os.getloadavg()[0]}


def effective_settings(binp, work, tag, timeout):
    """The PARITY_SETTINGS an arm runs with, read back by query in each shape its rows run in:
    `file_pre` (a new file database with PRE first: the bulk load, the mutations, autocommit and
    the transactions), `file_reads` (that WAL file again with SESSION only: the reads and the
    multi-process writers) and `memory` (:memory: with SESSION: the in-memory script)."""
    queries = "".join(f"SELECT '#{name}';\nPRAGMA {name};\n" for name in PARITY_SETTINGS)
    db = os.path.join(work, f"{tag}_settings_{time.time_ns()}.db")
    shapes = {
        "file_pre": (db, PRE + "CREATE TABLE s0(x);\n" + queries),
        "file_reads": (db, SESSION + queries),
        "memory": (":memory:", SESSION + queries),
    }
    out = {}
    for shape, (path, script) in shapes.items():
        got, key = {}, None
        for line in run(binp, path, script, timeout)["out"].splitlines():
            line = line.strip()
            if line.startswith("#"):
                key = line[1:]
                got[key] = None
            elif key is not None and got[key] is None:
                got[key] = line
        out[shape] = got
    return out


def parity_mismatches(settings):
    """Every arm must report the same value of each PARITY_SETTINGS entry in each shape, and
    secure_delete must read 0 everywhere. Returns the mismatches as text lines."""
    bad = []
    labels = list(settings)
    for shape in ("file_pre", "file_reads", "memory"):
        for name in PARITY_SETTINGS:
            values = {label: settings[label].get(shape, {}).get(name) for label in labels}
            distinct = set(values.values())
            if len(distinct) > 1 or None in distinct or (name == "secure_delete" and distinct != {"0"}):
                bad.append(f"{shape} {name}: " + ", ".join(f"{k}={v}" for k, v in values.items()))
    return bad


def measure(label, binp, work, reps, timeout):
    tag = re.sub(r"[^A-Za-z0-9]", "_", label)
    res = {"_provenance": provenance(binp)}
    base, runs = None, []
    for _ in range(reps):
        db = os.path.join(work, f"{tag}_bulk_{time.time_ns()}.db")
        r = run(binp, db, BASE_SETUP, timeout)
        runs.append(r)
        if base is None and r["rc"] == 0 and not r["timeout"]:
            base = db
    res["bulk_insert_1M_one_txn"] = summarize(runs)
    if base:
        extra = run(binp, base, BASE_EXTRA, timeout)
        if extra["rc"] != 0 or extra["timeout"]:
            res["_setup_error"] = extra["err"] or "timeout"
        for name, q in READS.items():
            res[name] = summarize([run(binp, base, SESSION + q + "\n", timeout)
                                   for _ in range(reps)])
    for name, q in MUTS.items():
        runs = []
        for _ in range(reps):
            db = os.path.join(work, f"{tag}_{name}_{time.time_ns()}.db")
            s0 = run(binp, db, MUT_SETUP, timeout)
            runs.append(run(binp, db, PRE + q + "\n", timeout) if s0["rc"] == 0 and not s0["timeout"]
                        else dict(s0, rc=1, err="setup: " + s0["err"]))
        res[name] = summarize(runs)
    res["autocommit_5k_inserts"] = summarize(
        [run(binp, os.path.join(work, f"{tag}_auto_{time.time_ns()}.db"), autocommit_script(5000), timeout)
         for _ in range(reps)])
    res["txn_1000x10_rows"] = summarize(
        [run(binp, os.path.join(work, f"{tag}_txn_{time.time_ns()}.db"), txn_script(), timeout)
         for _ in range(reps)])
    res["memory_script_200k"] = summarize([run(binp, ":memory:", MEM_SCRIPT, timeout) for _ in range(reps)])
    res["multiproc_8x500"] = summarize([multiproc(binp, work, tag, timeout) for _ in range(reps)])
    res["_provenance"]["loadavg_end"] = os.getloadavg()[0]
    return res


def markdown(results):
    labels = list(results)
    base = labels[0]
    workloads = [k for k in results[base] if not k.startswith("_")]
    head = "| workload | " + " | ".join(f"{l} wall s (x{base}) / cpu s (x{base})" for l in labels) + " |"
    lines = [head, "|" + "---|" * (len(labels) + 1)]
    for w in workloads:
        b = results[base].get(w, {})
        cells = []
        for l in labels:
            r = results[l].get(w)
            if not r or r.get("median_s") is None:
                cells.append("failed" if r else "-")
                continue
            ratio = (f" (x{r['median_s'] / b['median_s']:.2f})"
                     if b.get("median_s") else "")
            cpu = ""
            if r.get("median_cpu_s") is not None:
                cpu = f" / {r['median_cpu_s']:.3f}"
                if b.get("median_cpu_s"):
                    cpu += f" (x{r['median_cpu_s'] / b['median_cpu_s']:.2f})"
            wrong = " WRONG ANSWER" if b.get("answer") and r["answer"] != b["answer"] else ""
            cells.append(f"{r['median_s']:.3f}{ratio}{cpu}{wrong}")
        lines.append(f"| {w} | " + " | ".join(cells) + " |")
    return "\n".join(lines) + "\n"


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--work", required=True, help="scratch dir for databases (tmpfs recommended)")
    ap.add_argument("--out", required=True, help="results JSON (resumable)")
    ap.add_argument("--md", help="also write a markdown table here")
    ap.add_argument("--reps", type=int, default=2)
    ap.add_argument("--timeout", type=float, default=150.0, help="seconds per run")
    ap.add_argument("arms", nargs="+", help="label=path/to/shell; first arm is the baseline")
    args = ap.parse_args()
    os.makedirs(args.work, exist_ok=True)
    results = {}
    if os.path.exists(args.out):
        with open(args.out, encoding="utf-8") as fh:
            results = json.load(fh)
    results.setdefault("_host", {"node": platform.node(), "cpus": os.cpu_count(),
                                 "kernel": platform.release(), "started": time.time()})
    host = results.pop("_host")
    # Read every arm of this invocation live; an arm resumed from --out brings the settings it was
    # measured with, and one measured before the readback existed cannot be compared.
    settings = {}
    for arm in args.arms:
        label, binp = arm.split("=", 1)
        settings[label] = effective_settings(binp, args.work, re.sub(r"[^A-Za-z0-9]", "_", label),
                                             args.timeout)
    for label, res in results.items():
        if label not in settings:
            if "_settings" not in res:
                raise SystemExit(f"{args.out}: arm {label} has no settings readback; start a new --out")
            settings[label] = res["_settings"]
    mismatches = parity_mismatches(settings)
    if mismatches:
        print("the arms run with different settings; nothing measured:", *mismatches, sep="\n  ",
              flush=True)
        raise SystemExit(2)
    for arm in args.arms:
        label, binp = arm.split("=", 1)
        if label in results:
            continue
        results[label] = measure(label, binp, args.work, args.reps, args.timeout)
        results[label]["_settings"] = settings[label]
        with open(args.out, "w", encoding="utf-8") as fh:
            json.dump(dict(results, _host=host), fh, indent=1)
        print(label, "done", flush=True)
    if args.md:
        with open(args.md, "w", encoding="utf-8") as fh:
            fh.write(markdown(results))


if __name__ == "__main__":
    main()
