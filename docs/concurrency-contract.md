# FrankenSQLite Concurrency Contract

**Bead / Issue:** [frankensqlite#70](https://github.com/Dicklesworthstone/frankensqlite/issues/70)
(reopened 2026-08-27 after the earlier closure lacked a current swarm receipt).
The public acceptance issue and the open P0 Beads epic `bd-zywqc` both retain
the remaining multi-process durability work.

**Purpose:** state, unambiguously, what concurrency guarantees FrankenSQLite
claims today — and what it does *not* — so caller projects stop re-filing
the same surface-level symptom issues every time the concurrent-write
layer drops a page or returns a stale read.

If a caller asks "does fsqlite work under N-process swarm load," the answer
should be this document plus the harness status, not a chain of point-fix
issues whose common cause was never named.

---

## TL;DR

- **Single-process, multi-Connection via MVCC WAL**: the intended default.
  As checked on 2026-09-05, the double-allocation issue `bd-9inpb` is closed
  after its September 4 acceptance; orphaned-page churn `bd-ioq6x` remains in
  progress. The former blanket ten-writer warning described an older failure
  and is not a current measured limit. Capability claims still require the
  identified source, workload, writer count, duration and actual oracle results.
  The two-writer receipt in `bd-6hdwo.7/.8` proves overlapping disjoint-page
  transactions, not arbitrary high-concurrency churn.
- **Single-process, single-Connection across threads**: *not supported by
  API*. `Connection` is `Send` but not `Sync` by construction: it can move to
  another thread between operations, but two threads cannot use it at once.
  Spawn one Connection per concurrently working OS thread against the same
  file-backed database and coordinate below the Connection API.
- **Multi-process, multi-writer WAL**: *partial, bounded by measured harness
  scale*.
  The `swarm_multiprocess` harness exists (`crates/fsqlite-e2e/src/bin/swarm_multiprocess.rs`)
  because this path was the source of the reopened
  [#70 roll-up](https://github.com/Dicklesworthstone/frankensqlite/issues/70)
  family of bugs. Known limitations are enumerated below; the harness remains
  authoritative for the largest process count proven green on each platform.
- **Failing closed vs silently corrupting**: *goal*. Where a scenario is
  known to be unsafe, the runtime should emit an observable error before
  it scribbles on durable state, not after. Concrete escalation paths are
  listed under [§ Caller guidance](#caller-guidance) below.

---

## Authority

This document is advisory/normative. The machine-readable sources of
truth are:

1. **`crates/fsqlite-e2e/src/bin/swarm_multiprocess.rs`** — the
   multi-process swarm harness. Its assertions define the intended checks;
   only a completed passing run establishes evidence for its exact source,
   platform, workload, process count and duration. Check
   `crates/fsqlite-e2e/artifacts/swarm-multiprocess/` for retained results and
   failure bundles. The harness source alone is not a passing receipt.
2. **`crates/fsqlite-e2e/tests/concurrent_writer_mvcc_oracle_e2e.rs`** —
   file-backed tests using distinct Connections on OS threads, including
   snapshot isolation and stock SQLite reads of retained data. The canonical
   E2E inventory selects this target for concurrent-writer scenarios.
   `correctness_concurrent_writes.rs` and `mvcc_concurrent_writers.rs` keep
   useful sequential in-memory FrankenSQLite reference checks; their threaded
   stock SQLite runs do not prove FrankenSQLite transaction overlap. A test
   target or requested writer count is not execution evidence: concurrency
   acceptance requires observed overlapping transactions, actual storage
   wiring and successful named test results for the identified source.
3. **`docs/canonical_parity_contract.md`** — the SQLite-compatibility
   surface contract; multi-process WAL behavior must match stock SQLite
   for anything this doc classifies as supported.
4. **[`docs/bench-methodology-concurrent-writers.md`](./bench-methodology-concurrent-writers.md)** —
   bench-vs-correctness boundary. Read before quoting any
   throughput number from `bench_concurrent_writers`.

If this document diverges from the harness, the harness wins and this
document is out of date. Fix this doc, not the harness.

---

## The seven questions, answered

This section answers, in plain English, the seven questions enumerated in
[#80](https://github.com/Dicklesworthstone/frankensqlite/issues/80). For
mechanism (MVCC, DPOR, page-conflict math), see the README's
"Concurrency Model" / "Multi-Process MVCC" sections; this section is the
*caller-facing contract*.

### 1. Process count — how many caller processes can safely share one DB file?

- **Single-process**: multiple `Connection` instances are the intended default.
  Do not infer an unconditional writer count from the now-closed `bd-9inpb` or
  a small disjoint-page keeper. Use actual workload-specific acceptance and the
  remaining churn work in `bd-ioq6x`.
- **Multi-process**: target is N ≤ 32 short-lived writers per file
  (matching the swarm harness scale). Today the multi-process surface is
  *partial* — see the reopened
  [#70](https://github.com/Dicklesworthstone/frankensqlite/issues/70)
  roll-up for root-cause history. Treat the largest N at which
  `cargo run -p fsqlite-e2e --bin swarm-multiprocess -- --workers N --seconds 3600`
  is green on your platform as the conservative upper bound. Mixing
  fsqlite and stock-SQLite *concurrent* opens against the same file is
  not supported (each side enforces invariants over its own pager only;
  the on-disk format is interoperable when checkpointed and idle).

### 2. Connection lifetime — short-lived OK, or long-lived only?

Both are supported. The contract is written for short-lived
(`open / work / commit / close` churn), which is the realistic AI-agent
workload. Long-lived connections are also supported and are the cheaper
path: open-time cost amortizes across more transactions. There is no
PRAGMA or runtime mode you have to flip to opt into either; the same
`Connection::open` handles both.

The fsqlite-pager freelist allocator persists committed allocations
through close (the [#56](https://github.com/Dicklesworthstone/frankensqlite/issues/56)
"freelist trunk page exceeds db_size on third+ open" class is regression-netted
by the swarm harness's `sequential_open` criterion); short-lived churn
must not produce process-global state leakage.

### 3. Visibility guarantee — when does B see A's COMMIT?

- **Read-your-own-writes**: immediately, on the same `Connection`.
  `COMMIT` returning `Ok` means the next `query`/`query_with_params` on
  the same `Connection` must see the new row. This is a required invariant,
  not an unconditional multi-process certification: the mixed-stock-connection
  data-loss report [#411](https://github.com/Dicklesworthstone/frankensqlite/issues/411)
  remains open.
- **Cross-Connection (same process)**: visible at B's next transaction
  boundary. Shared commit publication and
  `refresh_memdb_if_stale_with_publication_and_mode` refresh data visibility;
  `schema_cookie`/`schema_generation` additionally invalidate schema-dependent
  plans. Schema checks alone cannot detect all committed data changes.
  Within an active read transaction on B, B sees its own
  consistent snapshot; A's commits become visible when B begins a
  new transaction.
- **Cross-process**: the required behavior is fresh committed data at a new
  snapshot boundary. The current compatibility path uses pager/WAL refresh,
  read marks and VFS coordination; `SharedMvccState` is process-local.
  Native `*.fsqlite-shm` components exist, but do not establish a complete
  public shared-version/commit/retention path. Cross-process acceptance must
  execute on the actual platform/backend. A supported cross-process visibility
  claim requires a current passing target-platform receipt; #70 requires at
  least eight processes for at least one hour. Shared WAL-index publication
  remains tracked by #19 (Unix) and #395 (Windows). No nanosecond propagation
  bound is established by the presence of shared-memory types.

#### Cross-process write skew

With the v0.6.0 Linux CLI, three processes can all commit changes that
violate a constraint spanning different pages. All three commits still
succeed with `PRAGMA fsqlite.serializable = ON` in every process. Use connections
in a single process when transactions depend on serializable isolation.
Retrying busy errors cannot fix a history in which every commit succeeds.

To reproduce on a fresh file, enable WAL and create three tables with
independent roots. Run this setup once.

```sql
PRAGMA journal_mode = WAL;
CREATE TABLE t0(id INTEGER PRIMARY KEY, v INTEGER);
CREATE TABLE t1(id INTEGER PRIMARY KEY, v INTEGER);
CREATE TABLE t2(id INTEGER PRIMARY KEY, v INTEGER);
INSERT INTO t0 VALUES(1,0);
INSERT INTO t1 VALUES(1,0);
INSERT INTO t2 VALUES(1,0);
```

Open that file in three separate `fsqlite` processes. Run each row across
all three sessions before moving to the next row.

| Step | A | B | C |
|---|---|---|---|
| Begin | `BEGIN;` | `BEGIN;` | `BEGIN;` |
| Read | `SELECT v FROM t1 WHERE id=1;` | `SELECT v FROM t2 WHERE id=1;` | `SELECT v FROM t0 WHERE id=1;` |
| Write | `UPDATE t0 SET v=1 WHERE id=1;` | `UPDATE t1 SET v=1 WHERE id=1;` | `UPDATE t2 SET v=1 WHERE id=1;` |
| Finish | `COMMIT;` | `COMMIT;` | `COMMIT;` |

Each reader saw zero, so A would have to run before B, B before C and C
before A. No serial order works. Stock SQLite reopened all three ones and
reported `integrity_check = ok`. Structural integrity cannot detect this
isolation failure. The replay and shared coordination work are tracked in
`bd-6hdwo.41` and `bd-zywqc.20`.

In the current compatibility WAL, a concurrent writer with serializable
isolation passes its read dependencies to the existing append gate.
The in-process dependency graph can handle a run of local commits. The
pager relies on that graph only when the WAL header under the gate still
matches and local publications cover every intervening frame. Otherwise,
an intervening change to a page read by the writer can return
`SQLITE_BUSY_SNAPSHOT` before the append. A later local commit cannot
hide an earlier foreign write.

This check blocks the three-writer example on Linux. It can also abort
acyclic transactions because the other process's read dependencies are
unknown. Retry the entire transaction with a new snapshot. The check does
not establish a shared dependency graph or a general cross-process SSI
guarantee. The `fsqlite.serializable = OFF` control can still commit the
cycle.

### 4. Plan-cache visibility — does the prepared-statement cache participate?

**Yes**, and this is exactly the bug surface that produced the
[beads_rust#252 / #254 / #255](https://github.com/Dicklesworthstone/beads_rust/issues/252)
family. The contract:

- The prepared-plan cache *is* invalidated on schema change
  (`schema_cookie` bump). That part has worked since this code shipped.
- Historically, plan-cache entries did **not** always invalidate on
  *data* changes that shifted index layout (e.g. a B-tree split from a
  concurrent INSERT could leave a cached cursor pointing at a stale
  page). The historical beads_rust#252/#254/#255 reports describe
  `SELECT … WHERE pk = ?` returning zero rows for a freshly-committed
  row, or the wrong row; those symptoms alone do not establish a cache defect.
- A cached prepared statement must bind its reads to the transaction's current
  visibility state; reusing compiled bytecode must not reuse a stale snapshot
  or cursor. The `cross_process_visibility` and `wrong_row_returns` criteria
  exist to test this requirement. Historical fixes and schema-cookie checks
  do not prove it for current multi-process execution: data-only commits need
  not change the schema cookie. Treat cross-process cache correctness as
  conditional on the same source-bound target-platform receipt as visibility.
- Caller obligation: do **not** assume that re-using a prepared
  statement across transaction boundaries on the same connection
  preserves a snapshot. The engine owns snapshot refresh; re-preparing or
  consulting `schema_cookie` alone cannot certify cross-process data visibility.

### 5. Lock-timeout semantics — does `PRAGMA busy_timeout` apply across processes?

- `busy_timeout` supplies a contention budget at participating Connection/VFS
  boundaries. It is not permission to retry every error indefinitely, nor a
  wall-clock bound on a complete transaction or syscall.
- Linux and Darwin use `F_OFD_SETLK` and `F_OFD_GETLK` on shared canonical
  descriptors. Unrelated descriptor closes therefore preserve the main-file
  WAL lifetime claim, SHM dead-man-switch claim, and transaction locks
  (GH#540). Linux requires OFD support and does not fall back to classic
  process-owned locks. See `fcntl_setlk`/`UnixFile::lock` in
  `crates/fsqlite-vfs/src/unix.rs` for platform-specific error and retry behavior.
- Busy, recovery and stale-snapshot errors remain observable. A stale snapshot
  may require rolling back and restarting the transaction; caller retry policy
  must preserve the error, attempt count and deadline. The swarm harness's
  `busy_timeout` criterion provides platform-specific runtime evidence.

### 6. Where fsqlite is **weaker** than stock SQLite

These are intentional or known gaps documented so callers can plan:

- **Multi-process WAL checkpoint coordination** is currently weaker.
  Stock SQLite's checkpoint protocol has been hardened over decades
  against multi-process opener contention. FrankenSQLite's current public
  commit path holds its shared registry guard across validation, pager commit
  and publication; the planned coordinator/group-commit path is not connected
  merely because its primitives exist. Substantial #70 hardening work has landed, while the
  remaining program is tracked by `bd-zywqc`; multi-process *checkpoint* (not
  normal commit) remains the weakest surface. Treat this as a measured
  limitation rather than evidence that the remaining program is complete. The
  symptoms ("WAL file too small for header during rebuild" on warm
  start; transient `freelist trunk page exceeds db_size`) are cataloged
  in the [#70 history](https://github.com/Dicklesworthstone/frankensqlite/issues/70).
  Mitigation: callers should not race `wal_checkpoint(TRUNCATE)` from
  multiple processes; let the auto-checkpointer coordinate, or
  serialize through a single owner.
- **Stale prepared-plan cache vs. concurrent index growth**: stock
  SQLite re-validates prepared statements aggressively on schema or
  catalog change. FrankenSQLite's required cross-process visibility and
  prepared-read behavior still need current native evidence. This is the
  beads_rust#252/#254/#255 symptom class; a schema-cookie check alone does not
  detect data-only commits or establish that a cached read is current.
- **Cross-process advisory lock interop with non-fsqlite openers**:
  stock SQLite is the de-facto standard. If you open the same file
  with both fsqlite and stock SQLite *at the same time*, the participants do
  not yet share a certified WAL-index protocol. #411 reports committed data
  lost when a stock peer closes. Sequential hand-off after successful
  checkpoint and close is the separate file-format conformance surface.
- **No shm-less WAL fallback parity** when shared memory is
  unavailable: stock SQLite degrades gracefully via heap-shm; fsqlite
  falls back to file-lock-based coordination that degrades to
  single-writer (per the README "File-Lock Fallback" section). This is
  a parity gap, not a correctness gap — it is loud, not silent.

### 7. Where fsqlite intends stock-SQLite parity

- Wire format on a checkpointed file is intended to be byte-for-byte
  stock-compatible on the documented supported surface. After successful
  checkpoint, stock SQLite must open the file and
  pass `PRAGMA integrity_check`. This is enforced by
  `crates/fsqlite-e2e/tests/compat_file_format.rs`,
  `crates/fsqlite-e2e/tests/golden_integrity.rs`,
  and the `swarm-multiprocess` harness's `sqlite_integrity_check`
  criterion.
- SQL surface for the conformance corpus: see
  [`docs/canonical_parity_contract.md`](./canonical_parity_contract.md).
- Single-writer + multi-reader WAL semantics: target parity, including
  `busy_timeout` honor, `SQLITE_BUSY` error codes, and `PRAGMA
  wal_autocheckpoint` thresholds.
- `PRAGMA integrity_check` semantics: parity is the target. `bd-y5urj` closed
  on 2026-08-15 after its fixture was corrected to create a real non-root leaf
  and expose its corruption instead of a WAL-shadowed image. It was not a
  checker implementation defect. Retain stock SQLite as an independent oracle
  for current churn/corruption investigations.
- Connection lifecycle: `open` / `close` semantics match stock —
  including the hand-off via WAL checkpoint on the last connection
  closing.

Where parity is a *goal* but not yet *enforced*: anywhere this
document marks "partial" above. The swarm harness is the binary
boundary between parity-claimed and parity-aspired.

---

## The concurrency contract

### Shipped with a tracked high-concurrency limitation: single-process, multi-Connection via MVCC WAL

- *N* Connections opened against the same file-backed database within
  a single process, coordinated through the MVCC WAL layer
  (`fsqlite-mvcc`, `fsqlite-wal`), with the Connection API per thread.
- Read-your-own-writes: a caller that receives success from `COMMIT` can
  read the committed row back on the same Connection.
- Cross-Connection visibility: after a reader's next transaction
  boundary, committed rows from other Connections are visible.
- `PRAGMA integrity_check = ok` after the workload terminates.

The bullets above are the contract target. Acceptance is tied to the executed
source and workload. The older ten-writer allocator failure `bd-9inpb` is
closed; `bd-ioq6x` still tracks orphaned-page churn. A passing two-writer barrier
scenario or an old release decision does not establish every stress shape.

**`journal_mode = 'wal'` means MVCC here, not SQLite's single-writer WAL.**
For file-format compatibility, `PRAGMA journal_mode` reports `wal` (and
file-backed databases default to it), but FrankenSQLite intentionally
replaces SQLite's single-writer `WAL_WRITE_LOCK` with page-level MVCC:
while `concurrent_mode_default` is on (the default and a core invariant),
plain `BEGIN` auto-promotes to `BEGIN CONCURRENT`, so disjoint-page write work
can overlap before coordinated commit validation and publication. Do **not** assume
the classic single-writer WAL contract from the `journal_mode` value alone.
Query the live model with the read-only introspection PRAGMA:

```sql
PRAGMA fsqlite_concurrency;   -- aliases: fsqlite.concurrency, concurrency
```

It returns key/value rows: `journal_mode`, `write_concurrency`
(`concurrent` | `single_writer`), `begin_promotes_to`
(`BEGIN CONCURRENT` | `BEGIN`), `wal_contract` (`mvcc_page_level` |
`sqlite_single_writer` | `n/a`), `write_merge`, and a human-readable
`note`. It is purely observational and changes no behavior. The classic
single-writer WAL contract is available as a comparison/fallback path —
see "Intended: multi-reader, single-writer WAL" below.

**Obligation on callers**: open one Connection per logical worker;
do not try to share a single `Connection` across OS threads — it is
not `Sync` and will not compile.

### Intended: multi-reader, single-writer WAL

- The classic SQLite WAL contract: readers never block, one writer at
  a time, `PRAGMA busy_timeout` governs contention.
- `busy_timeout` is honored at the Connection API. See
  [frankensqlite#45](https://github.com/Dicklesworthstone/frankensqlite/issues/45)
  for the historical `F_SETLK` gap — check its status before relying on
  cross-process busy-timeout honor.

This mode does not certify mixed-stock or multi-process execution. The same
native receipt requirements and shared WAL-index gaps apply.

### Partial: multi-process, multi-writer WAL

This is the path the reopened
[#70](https://github.com/Dicklesworthstone/frankensqlite/issues/70) roll-up
described. Historical symptom families were individually patched, and the
meta-issue was reopened on 2026-08-27 because the earlier closure did not carry
the required current native swarm evidence. The Beads tree also tracks the
remaining implementation and verification:

| Family | Example issues | Observable symptom |
|---|---|---|
| WAL header / checkpoint rebuild | [#19](https://github.com/Dicklesworthstone/frankensqlite/issues/19), [#56](https://github.com/Dicklesworthstone/frankensqlite/issues/56) | "WAL file too small for header during rebuild" on warm start |
| Cross-process locking | [#45](https://github.com/Dicklesworthstone/frankensqlite/issues/45) | `F_SETLK` non-blocking ignores `PRAGMA busy_timeout` |
| Process-global state leak | [#56](https://github.com/Dicklesworthstone/frankensqlite/issues/56) | "freelist trunk page exceeds db_size" on third+ open |
| Prepared-plan cache invalidation | beads_rust [#252](https://github.com/Dicklesworthstone/beads_rust/issues/252), [#254](https://github.com/Dicklesworthstone/beads_rust/issues/254), [#255](https://github.com/Dicklesworthstone/beads_rust/issues/255) | `SELECT ... WHERE pk = ?` returns zero rows (or wrong row) for freshly-committed rows; CTE wrapper masks it |
| Schema-changed-mid-INSERT | [#65](https://github.com/Dicklesworthstone/frankensqlite/issues/65) | "database schema has changed" during long rebuilds |
| FK validation on reused prepared stmt | [#59](https://github.com/Dicklesworthstone/frankensqlite/issues/59) | Wrong FK verdict after prepared statement reuse in write txn |
| Import that survives on stock SQLite | [#69](https://github.com/Dicklesworthstone/frankensqlite/issues/69) | fsqlite corrupts, stock SQLite stays clean on same import |

The common shape — "works on stock SQLite, corrupts or mis-reads on
fsqlite under concurrent load" — was what #70 asked to address at the
root rather than through another point fix.

**Current status**: substantial #70 fixes have landed, but the open P0
`bd-zywqc` epic still carries the remaining program. Multi-process multi-writer
remains **partial** until the swarm harness is green at
N ≥ 8 for ≥ 1 hour on the target platform. The bound is the measurement, not a
claim that the historical issue closure completed every root-cause gate.
The receipt must demonstrate #70's full correctness criteria, including
short-lived connection churn and stock integrity checks; elapsed time and
process count alone do not pass that gate.

### Not supported today

- Cross-process advisory locks honored by non-fsqlite opener. If you
  open the same file with stock SQLite at the same time as fsqlite,
  each side's invariants are about its own pager, not the other's.
- Lock-free cross-process WAL traversal during checkpoint. Readers on
  other processes may observe transient errors during a checkpoint
  if the checkpoint coordinator has not advanced the visible watermark.

---

## Invariants the harness enforces

The `swarm_multiprocess` harness
(`crates/fsqlite-e2e/src/bin/swarm_multiprocess.rs`) is the canonical
test of every supported-scenario invariant. What it asserts:

1. **No disk-image corruption**: `PRAGMA integrity_check` post-run on
   both fsqlite and stock SQLite opening the same file.
2. **No WAL corruption**: no "WAL page index integrity failure,"
   "short header read," or frame-order anomaly after checkpoint.
3. **No silent lost writes**: a COMMIT success means the value is
   readable back by the same connection and by others after their
   next txn boundary.
4. **No stale-plan reads**: `SELECT ... WHERE pk = ?` for a freshly
   committed row returns that row (not zero rows, not a prior
   committed version).
5. **No silent wrong-row returns**: predicate matches actual row.
6. **No process-global leakage**: Nth `Connection::open` against a
   fresh file succeeds with consistent semantics.
7. **Graceful contention**: `PRAGMA busy_timeout` honored across
   processes; callers see `SQLITE_BUSY`, not hang and not zero-commit.

The canonical validation surface is:

```bash
cargo test --locked -p fsqlite-e2e --test concurrent_writer_mvcc_oracle_e2e -- --show-output --test-threads=1
cargo run --locked -p fsqlite-harness --bin e2e_full_suite_runner -- \
    --script crates/fsqlite-e2e/tests/concurrent_writer_mvcc_oracle_e2e.rs \
    --no-retry --execute
cargo run --locked -p fsqlite-e2e --bin swarm-multiprocess -- \
    --workers 8 --seconds 60
```

Run compilation through the repository's RCH policy. The selected canonical
run records its full catalog denominator and omitted scripts; success sets
`selected_scripts_pass`, never the full-suite `overall_pass`. Preserve the
manifest, command output, source hashes and actual named test outcomes.

When the swarm harness fails, it writes a forensic bundle
under `crates/fsqlite-e2e/artifacts/swarm-multiprocess/run-<ts>-pid<pid>/`.
Those bundles are the source-of-truth reproducers for any issue filed
against this document.

---

## Caller guidance

For caller projects (`beads_rust`, `mcp_agent_mail_rust`, anything
that opens `fsqlite` as a dependency):

### Default assumption

Design around **single-process, multi-Connection via MVCC WAL**; that is the
intended default and shipped since v0.2.0. It is safe at the tested writer
counts; qualify higher-load claims with current churn and stock-oracle evidence,
including the remaining `bd-ioq6x` work.
If you think you need multi-process access, re-check — most reports turn out to
be multiple callers that could run in the same process.

### If you really must open from multiple processes

- Treat the swarm as a stress test, not a production load-bearing
  contract. Substantial #70 fixes have landed, but `bd-zywqc` remains open; the
  practical bound is the largest harness scale and duration you have measured
  green on your platform.
- Cap N at whatever your `swarm-multiprocess --workers N --seconds
  3600` run is green on. Publish that number in your caller's own
  README so downstream is not guessing.
- Preserve database and sidecar bytes when startup or checkpoint reports a
  short WAL, malformed freelist or another corruption condition. File length
  alone does not authorize a caller to remove a live sidecar or discard recovery
  evidence. Use the engine's typed recovery path with verified ownership.
- Retain the original error and reproducer. After closing all relevant writers,
  use stock SQLite's checker on the preserved state; do not turn a corruption
  result into success through an unconditional cleanup/retry recipe.

### When you hit a new symptom

Run the harness against your repro:

```bash
cd $(fsqlite-repo)
cargo run -p fsqlite-e2e --bin swarm-multiprocess -- \
    --workers 8 --seconds 300 --seed "$(date +%s)"
```

If the harness is green and your application still corrupts, file an
issue with:

1. The fsqlite commit you are linking against.
2. The forensic-bundle path you captured (see above).
3. Whether stock SQLite opening the same file passes
   `PRAGMA integrity_check` (this is the key diagnostic — if stock
   SQLite also fails, the issue is probably your write path, not
   fsqlite's).
4. Your `PRAGMA`s at open time (especially `journal_mode`,
   `synchronous`, `busy_timeout`, `wal_autocheckpoint`).

A report without (3) is usually a support ticket, not a bug; (3) is
what turns a symptom into a repro against the concurrency contract.

---

## Optional opt-in: refuse multi-process access

For deployments where multi-process swarm access is known to be
unsafe (e.g., the swarm harness red on your configuration, and you
would rather fail closed than degrade), a loud-refusal opt-in would
let callers detect a second-process open and refuse with a
specific `FrankenError::MultiProcessAccessRefused` variant rather than
silently accepting it.

That universal second-process-open refusal is **not implemented**. A narrower,
default-off strict mode exists through `Connection::open_strict_multi_process`
or `ConnectionEnv::set_strict_multi_process(true)`: it reports selected
ambiguous concurrency conditions. It does not reject every second-process open
and is not a multi-process correctness certificate. The broader program
remains tracked by reopened [#70](https://github.com/Dicklesworthstone/frankensqlite/issues/70)
and `bd-zywqc`.
Design notes for whoever
picks it up:

- Use an advisory `fcntl(F_SETLK)` exclusive lock on a sidecar file
  (`.fsqlite-single-process-lock` next to the DB), not on the DB
  file itself — fsqlite's own cross-process locking already owns the
  DB file bytes.
- Gate behind a new `OpenFlags::REFUSE_MULTI_PROCESS` bit so the
  opt-in is explicit; default remains current behavior.
- Emit a distinctive error with the PID of the lock holder so
  operators can identify the other process, rather than a generic
  "locked" message.

When this lands, this document should grow a *"Supported: fail-closed
multi-process refusal"* section above, and the swarm harness should
grow a scenario that proves the refusal actually refuses.

---

## Change log

- **2026-04-20**: Document created in response to #70. Captures the
  contract as it stands at commit `bd770f2f` (Silo-style epoch group
  commit primitive just landed; multi-process swarm path still under
  hardening via the branches enumerated above).
- **2026-04-29**: Added the "seven questions, answered" section in
  response to [#80](https://github.com/Dicklesworthstone/frankensqlite/issues/80).
  Plain-English caller-facing answers to: process count, connection
  lifetime, visibility guarantee, plan-cache visibility, lock-timeout
  semantics, where fsqlite is weaker than stock, where parity is
  intended. Companion regression net is the
  [#79](https://github.com/Dicklesworthstone/frankensqlite/issues/79)
  swarm-writer harness at
  `crates/fsqlite-e2e/tests/swarm_writer_harness.rs`
   (`#[ignore]`-gated; runs via
   `cargo test --profile release-perf -p fsqlite-e2e --test swarm_writer_harness -- --ignored --nocapture --test-threads=1`).
- **2026-08-05**: #70, #79, and #80 are closed. Remaining multi-process work
  moved to the Beads tree; the contract stays *partial* by measurement, and
  multi-process checkpoint remains the weakest surface.
- **2026-08-14**: Reconciled release framing with the shipped tags. v0.2.0
  (2026-08-04), v0.2.1 (2026-08-11), and v0.3.0 (2026-08-13) all shipped;
  `bd-9inpb` (10+ implicit-autocommit writers) was reclassified from a hard
  release-blocker to a tracked open known-limitation, and `bd-zywqc` (issue #70
  multi-process durability) remains the open epic. Also fixed the broken
  `--bin swarm-multiprocess` invocation (was `swarm_multiprocess`) and refreshed
  the stale `unix.rs` `F_SETLK` line-range anchor to a `grep`-stable pointer.
  (bd-concurrency-contract-drift-2m25e)
- **2026-09-09**: Reconciled the 2026-08-27 reopening of #70, made
  cross-process visibility/prepared-read claims conditional on current native
  receipts, and distinguished the existing targeted strict mode from a
  universal second-process-open refusal (#391, bd-q0t78). No new runtime
  certification is implied.
