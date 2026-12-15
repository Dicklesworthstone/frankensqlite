# State Of The Codebase And Next Steps

## Release and main reality check, 2026-12-14 to 2026-12-15

The compatibility engine can exchange real databases with SQLite. Do not
recommend a general migration yet. A successful statement can remove the wrong
row, and SQLite can still report integrity `ok`. First protect the affected
workloads, then prove progress under contention, then judge speed on the same
work. The September checklist below remains historical.

Of the 35 goals reviewed below, three worked in the tested scope, 18
worked partially, five lack sufficient evidence, six lack a connected
production path and three have no identified implementation. They range
from everyday SQL to optional hardware. Weight the wrong writes more
heavily than the number of missing features.

### Reproduce the release decision

The GitHub v0.6.0 Linux amd64 release is commit `61085eb83`. Its archive
matched the release API digest and the epoch-2 minisign signature. The
executable SHA-256 was
`d23841ad0c9c5374b4db296df4a3a70316560cb08eb54ce30c74725671029c91`.
The source audit used `51444a2e7`, 479 commits later. Both say 0.6.0.
The contract in `docs/contracts/sqlite_version_contract.toml` names 3.52.0.
Both the target SQLite 3.52.0 (source ID beginning `557aeb4386`) and
SQLite 3.54.1 (`555e07ef33`) participated. The latter also matches the
workspace's bundled test oracle. Keep the two denominators separate.

The Linux source CLI used for the probes had SHA-256
`ec3199392436c640c3a1db7f4b9ffbfb40b8736e5229490adc5448fd8d6b14fb`.
For build 30153581499777042 on hz3, remote Cargo finished with exit 0.
RCH returned 1 because this planning file changed during the run. That
was the sole reported delta. The recovered binary matched its worker
hash. Treat those observations as candidate behavior. The source
directory was reclaimed before a full manual recheck there. A second
CLI build on vmi1152480 (30153581499777044) timed out with exit 124
without yielding a replacement. The independent SQL runner below
confirmed the mutation through another entry point.

Run each variant in a fresh file. Close the writer, then query the file with
an independent SQLite process.

```sql
CREATE TABLE t(a TEXT, d, b BLOB, n INTEGER);
INSERT INTO t VALUES ('1',1,1,1);
DELETE FROM t WHERE a=(SELECT d FROM t);
SELECT changes(), count(*) FROM t;
-- Reopen
SELECT count(*) FROM t;
PRAGMA integrity_check;
```

For `d` and `b`, stock keeps the row (`0|1`), while the release deletes it
(`1|0`). Both return `ok` after reopen. With `+d` or `n` both engines delete
the row. Keep these controls and test both comparison directions. A column
with BLOB affinity and an expression without affinity must survive subquery
folding as distinct cases. `bd-bsajz` owns the comparison logic.

**Scope of the damage.** With 3.52.0 as the independent reader, repeat the
four variants with operands reversed, then repeat all eight substituting
`UPDATE t SET a='changed'` for `DELETE FROM t`. The release differs on
eight of 16 fresh files, four unintended deletions and four unintended
updates. Every integrity check passes. Require the surviving values and
change counts before promoting the next binary (`bd-6hdwo.38`).

The same eight cases failed with the source CLI. To test downstream
effects, SQLite created four-row files with `CREATE INDEX idx_a ON t(a)`
and an AFTER trigger recording `old.rowid,old.a`. The additional rows were
`('2',2,2,2)`, `('01',3,3,3)` and four NULLs. Select rowid 1 inside the
subquery, request `RETURNING rowid,a` and try both `INDEXED BY idx_a` and
`NOT INDEXED`, both verbs, all four expressions and both transaction
endings. On each CLI 16 of 32 immediate outcomes differed. Rollback
restored the original state. Eight commits left the wrong table and
trigger effects after independent reopen. The presence of an index is
no workaround. These statements do not establish which physical access
path the engine selected.

**A search result can identify the right row and still mislead the user.**
On a fresh database run

```sql
CREATE VIRTUAL TABLE d USING fts5(a,b);
INSERT INTO d(rowid,a,b) VALUES
  (17,'opal','red'),(23,'red','opal'),(29,'opal','opal');
-- Close, reopen, then run each query separately.
SELECT rowid FROM d WHERE a MATCH 'opal' ORDER BY rowid;
SELECT rowid,highlight(d,0,'[',']'),highlight(d,1,'[',']')
  FROM d WHERE a MATCH 'opal' ORDER BY rowid;
```

IDs 17 and 29 agree. The second query errors on the release, as do
`snippet(d,0,'[',']','...',5)` and `bm25(d)`. Substituting
`d MATCH 'a:opal'` gives `29|[opal]|[opal]` where both SQLite versions
give `29|[opal]|opal`. Unrestricted `d MATCH 'opal'` correctly includes
23 and highlights both columns on 29. Preserve the column mask for the
auxiliary functions as well as row selection (`bd-6hdwo.39`). Start with
`collect_fts5_match_queries_for_source` and `build_fts5_aux_context_for_source`
in `crates/fsqlite-core/src/connection.rs`.

### Evidence that does support use today

* On Linux x86-64, each engine created a file, the other wrote to it, and
  the creator reopened it. All six direction/encoding pairs passed with
  each stock version. Checks included UTF-8, UTF-16LE, UTF-16BE, a unique
  text index, Unicode, 9,400 bytes of overflow payload, both rows, the
  encoding header and integrity. Full and filtered FTS5 dumps restored
  through SQLite. Only the full dump included an unrelated table named
  `ordinary_docsize`. Both found document 17.
* The release handled savepoint rollback, a recursive CTE with a sliding
  window, a deferred FK repaired before commit and a cascading delete,
  per-row trigger IGNORE, JSON iteration, a real R-tree update/query,
  generated columns, STRICT rejection and an indexed plan. It rejected
  `sum(ALL v)` and FTS4. The inspected source CLI returned 6 for
  `sum(ALL v)` over two threes (`bd-18kpr`) and supported `.mode json`.
  Both still rejected `.import`, Markdown and table modes. For stored REAL zero,
  `atan2(-v,-1)<0` gave 1 versus 0. Both returned 1 for literal
  `-0.0` (`bd-xth2k`). The literal alone misses the difference.
* On `51444a2e7` the six test executables below ran on Linux x86-64,
  worker hz3, nightly-2026-08-31, locked graph, debug info off, two
  test threads. The RCH Cargo invocation 30153581499777027 timed out
  while building other targets. The compiled executables were identified
  by SHA-256 and run individually on the worker. All 51 tests ran, none
  ignored or filtered. This evidence covers those binaries only.

| Cargo integration target | Passed | What that establishes |
|---|---:|---|
| `concurrent_writer_mvcc_oracle_e2e` | 13 | Includes observed overlap on distinct roots, same-page loser, eight-thread inserts and independent reopen |
| `bd_v9e8q_split_lineage_write_skew` | 9 | Refuses skew on tested point misses, splits, ranges and unrelated intervening commits |
| `wal_fec_live_recovery_e2e` | 5 | Protected frame recovery, inadequate symbols, corrupt sidecar, read-only and unprotected controls |
| `defer_foreign_keys_pragma_gh161_oracle` | 7 | Deferred success and refusal, immediate enforcement and auto-reset |
| `bd_zjocc_time_travel_history_semantics` | 4 | In-memory historical values, compound arms, TEMP shadow and live-state restoration |
| `wal_reset_with_foreign_reader` | 13 | Foreign readers and writers, generation changes, public opens and shared index visibility |

Run the first two via `rch exec -- cargo test --locked -p fsqlite-e2e
--test <target> -- --test-threads=2`, the other four via the same command
with `-p fsqlite-core`. Check the names and nonzero counts in the output.
GitHub Actions is off. Neither a workflow declaration nor a green Cargo
exit by itself proves these cases ran.

**What overlapped.** In a separate `--exact --nocapture` replay of
`observed_disjoint_writer_overlap_for_certificate`, both connections used
io_uring in compatibility mode. Both read at sequence 2. The first two
clean plans, for pages 3 and 2, occurred at logical times 4 and 5. The
commits published at times 6 and 7 with sequences 3 and 4. Another process
running SQLite 3.54.1 read 1 from both tables and returned integrity
`ok`. All 11 embedded source hashes and the lock hash matched the audit
checkout. This is evidence of real two-writer overlap within one process.
There is no 100-writer, many-process or latency conclusion in that trace.

### Larger checks and their limits

RCH 30153581499777035 built `slt_differential_runner` and
`swarm-multiprocess` on vmi1152480. The SHA-256 values were
`7472df876b7bd1c72290b0ca04e8fda2833f6cced06b5bfdbb738e9a04172da7`
and `9858857410a9e6984f5edbd5551b60f317d00f03bee8c76e3f4e6885ef1f2fd2`.
The runner and worker copies matched. The worker source check matched
2,106 tracked Rust sources under crates, crate and root manifests, Cargo
config, lock and toolchain inputs. Execution was on Linux x86-64.

**SQL logic.** Use the corpus at `c93ac416f05635ff5cc490009add936d9753d01d`
from `docs/progress/bd-tbnnt-slt-differential.md`. All 622 file hashes
verified against the manifest, SHA-256
`a2c6278a8a31ed2c279572480ec7f08a18afc58b4eba32f14c53967036642531`.
Run `--jobs 16 --timeout-secs 600 --child-memory-mb 2048
--record-timeout-secs 60`. The 622 distinct result paths exactly matched
the input inventory, including select4 and select5, both previously capped.
All finished. Of 210,786 statements and 5,729,093 queries, 5,939,870
matched strictly. Nine differed in signed zero only. There were no
other result differences, one-sided errors, panics or missing records.
Separately, live SQLite 3.54.1 disagreed with four recorded expectations
in `evidence/slt_lang_aggfunc.test` out of 4,894,303 checks.

**Check the comparator.** Run the CREATE and INSERT above, query counts
for the `+d` and `d` predicates, execute the DELETE, read changes and
count, then check integrity. In this separate seven-record input the
same runner found two actual result mismatches via the blocking prepared
API, one before and one after DELETE. All seven stock expectations agreed.
The report command returned 0. Its exit status means that the run
finished. Read `files.jsonl` and `divergences.jsonl` before making any
claim about results. The big corpus is an in-memory sample that missed a
destructive predicate this small test catches.

**Ordering.** The public source CLI returned byte-identical results to
3.52.0 over SQLite-created files with 100,000 rows in MEMORY and one
million in FILE temp mode. Keys were NULL every 29th row and otherwise
`(id*2381)%4093`. Names cycled through Alfa, alfa and Zürich. Order by
`k DESC,name COLLATE NOCASE,id DESC`. The open trace showed zero versus
131 distinct engine temporary database paths. This does not measure
peak memory or prove interrupted merge cleanup.

**Processes.** Each fresh run used WAL, NORMAL sync, concurrent mode ON,
5,000 ms busy timeout and 32 seed rows. For the last two runs add
`--iters=100 --seconds=120` (a ceiling) and the listed seed. Use a
separate `--artifact-root` for each run.

| Processes | Stop rule | Seed | Committed | Deletes | Stock rows | Busy retries |
|---:|---|---:|---:|---:|---:|---:|
| 8 | 20 seconds | 5067483393979531602 | 16,535 | 1,648 | 14,919 | 0 |
| 16 | 60 seconds | 51444 | 60,159 | 6,090 | 54,101 | 3 |
| 100 | 100 iterations each | 51444 | 10,000 | 945 | 9,087 | 0 |
| 100 | 100 iterations each | 20261215 | 10,000 | 887 | 9,145 | 0 |

All four passed 14 harness criteria. In each 100-process run all 100
distinct PIDs reached exactly 100 commits. The intervals from first to
last logged commit overlapped across all workers. That doesn't imply
100 dirty transactions existed simultaneously. Independent read-only
SQLite 3.52.0 checks found no extra non-seed IDs, no per-worker count
discrepancies, all final progress payloads and integrity `ok`.
`emit_op_jsonl` records the inserted key but omits the updated and
deleted keys. An equal number of wrong deletions within a worker could
escape that reconciliation. Add exact postimages and an independent
acknowledgment stream in .40. Do not infer process-shared SSI from
this workload.

**Recovery.** With `--recovery-smoke`, both children reached the requested
termination point. SQLite independently confirmed that row 13160200
was absent before commit and row 13160201 survived after acknowledgment.
Neither case interrupted a sync or emulated power loss.

**Extension controls.** Check the stock build flags before interpreting
an unsupported operation. The official 3.52.0 Linux x64 tools include
DBSTAT, DBPAGE, CARRAY, GEOPOLY and SESSION. On that shell,
`SELECT count(*) FROM carray(NULL)` returned 0 and `SELECT ieee754(2.5)`
returned `ieee754(5,-1)`. A Geopoly virtual table returned the square
with area 16 for a contained polygon overlap query. Both FrankenSQLite
CLIs lacked these interfaces. Registered polygon scalar functions do
not create the virtual table. After creating a table, the stock
`sqlite_dbpage` virtual table returned the 4,096-byte first page with
the SQLite header. Both FrankenSQLite CLIs rejected it. The shorter
`dbpage` spelling from §14.7 failed in stock too.

### Which parts of the vision are usable

The README's implementation status, limitations and selected gates define
what to try today. The comprehensive V1 specification under `docs/planning`,
especially §§14, 16 and the acceptance criteria, sets the longer horizon.
The older V numbers below keep the September crosswalk searchable. Use this
table for the current verdict. Working means the stated slice ran. Partial
means some functionality exists with a concrete gap. Unproven means an
acceptance result is missing. Unwired means no full production path was
found, even where components exist. Absent means no implementation found
for the named target. These judgments are scoped to the inspected paths.

| Goal | Source or observation at the audit revision | Required next outcome |
|---|---|---|
| V01 SQL | **Working** for the cases above via CLI and public connections | Repeat against the exact distribution on each supported platform |
| V02 Parity | **Partial**. Wrong mutations, signed zero, quantifiers and expression evaluation (`bd-x26uz`) | Correct the evaluator shared by statements and prove persisted results, then qualify the full corpus |
| V03 Default writers | **Working**. Both `connection.rs` constructors (20710, 21527) and e2e settings, executor and fairness defaults are true. CLI reports concurrent 1, serializable 1, merge SAFE | Retain defaults and verify observed overlap in every engine configuration |
| V04 Isolation and recovery | **Partial**. Live split and first-committer checks pass. A policy value alone cannot demonstrate semantic merge | Exercise real same-page rebase and cell movement via `bd-3d5y3`, `bd-vptcs`. Keep conflicts safe |
| V05 Concurrent proof | **Partial**. `bd-6hdwo.7/.8` exercise two roots. December 15 adds 100 overlapping dirty file writers on distinct roots in .40 | Feed that live proof, .41 and .42 into .43. The canonical simulation alone is insufficient |
| V06 Speed and tails | **Unproven** at this revision. In `execute_commit_with_cx` around 105366–105710, eligible file commits release the registry guard across storage work and reacquire for publication. Schema and memory paths differ | Measure admission, physical I/O, publication, retries and p99s on `bd-w4pr1.4/.25–.27` before redesign |
| V07 Shared authority | **Partial**. The Unix WAL index moves data between processes. The registry, `InProcessPageLockTable` and commit index in `SharedMvccCoordinationState` remain local | `bd-zywqc.20` must survive peer death and stale epochs across processes. Test conflict and GC decisions across participants |
| V08 File portability | **Partial**. Linux file exchanges work. Windows mirrors lock bytes with heap-backed shared contents | `bd-6hdwo.9/.10` need two live processes on Windows. Avoid mixing writers there |
| V09 ATTACH atomicity | **Unproven** across a crash between durable decisions | Kill between publications on distinct files, require all-old or all-new after independent reopen (`bd-attached-multidb-crash-atomicity-mhbf1`) |
| V10 Async and cancellation | **Partial**. Public async engine and real io_uring exist. `ensure_write_coordinator_service_started` still waits for shutdown | Unify the commit handoff (`bd-1b7j0.1`), protect outstanding buffers (.35), exercise cancellation before and after durability (`bd-2jpu6`) |
| V11 Planning | **Partial**. Indexed SEARCH observed. Skip scan and long explicit join chains have open execution work | `bd-nax2y`, `bd-3jyou`, `bd-1dp9.6.7.5/.6` need measured plans, correct rows and bounded materialization |
| V12 Extensions | **Partial**. JSON and spatial smoke work. Manual Session plus apply exist in `fsqlite/src/lib.rs` and `compat/changeset.rs`. FTS4 missing | `bd-26rjq`, `bd-9u4zp`, .44, .46–.48, .51 and .58–.60 need stock differential checks on actual modules |
| V13 FTS5 | **Partial**. Real shadow reload and dump, incorrect column-scoped highlighting and pending large-corpus proof | Fix .39, then run ranked search, incremental writes and RSS on real CASS data (`bd-fts5-lazy-shadow-reads-itcc4.5/.6`) |
| V14 Resource controls | **Partial**. `apply_cache_size_to_pager`, `execute_pragma_mmap_size` and temp runtime wiring exist. The old blanket inert verdict is obsolete | Resolve `bd-uy0w4` under growth, truncate and VACUUM. Verify allocations, spill I/O and actual workers independently of PRAGMA readback |
| V15 Native ECS SQL | **Unwired**. Setting `fsqlite.mode=native` returned no mode. Subsequent SELECT success says nothing about storage | `bd-3mgq5.3/.4/.9/.10/.21/.22` need distinct persisted storage identities and the same SQL corpus after restart |
| V16 Native commit | **Partial**. `native_commit/durable.rs` now has a durable coordinator. Ordinary SQL uses the compatibility pager | `bd-3mgq5.7/.8` must prove two actual sync boundaries, validation and index recovery from public writes |
| V17 Durable SSI | **Unproven**. Runtime conflicts and durable replayable witnesses have separate obligations | Replay authentic witnesses after loss, epoch turnover and slot reuse (`bd-3mgq5.5/.6`) |
| V18 Repair | **Working** for tested opt-in WAL groups. CLI with four symbols created a 33,680-byte sidecar. The unprotected control loses a damaged commit | Keep opt-in, pool and protected-range preconditions visible. Verify the exact repair boundary (`bd-1hi.10/.11`) before extending coverage |
| V19 Encryption | **Partial**. Current `unlock_with_cipher` and `execute_pragma_rekey` replace the old no-op diagnosis. Native envelope and C key APIs remain separate | Verify restart, failed conversions and sidecar lifetime independently on each path (`bd-1vwiy`). No new cryptographic assurance here |
| V20 History | **Partial**. In memory, AS OF sequence 2 returned 7 while live read returned 9. File reads failed explicitly. Snapshot capture skips files | `bd-1mt2x`, `bd-cd7jt`, `bd-acg74` need reopened histories across DDL, old readers, truncation and expiry |
| V21 Replication | **Unwired** from SQL commit to durable follower SQL | `bd-3mgq5.11/.12/.17/.18` need snapshot resume, quorum and restarted follower equality before the loss budget |
| V22 Tiering | **Unwired** for durable remote receipt, eviction and verified refill | Exercise real remote failures and the last local copy in `bd-3mgq5.19/.20/.23/.24` |
| V23 Epochs and compaction | **Unproven** as one recoverable system | Retain pinned snapshots through interrupted publication and reclaimed storage (`bd-3mgq5.13–.16/.25`) |
| V24 Queues | **Partial**. Transaction telemetry works. A test-created queue cannot establish built-in SQL ownership | .11–.14 must exercise claims, expiry, cancellation and reclaim on fresh connections |
| V25 SLOs | **Unwired** from live samples through actuation | .15–.18 require shadow decisions before bounded cancel-aware control. Reject fabricated telemetry |
| V26 Browser | **Partial**. Worker persistence modes save explicit snapshots. `vfs-init.ts` does not supply per-page durability | `bd-1f72r`, `bd-13yok`, `bd-2ua2e` need worker death and restart before and after checkpoints |
| V27 Rust, C and shell | **Partial**. `blocking.rs` has Send, non-Sync connections and aggregate/window registration. C prepare/step is a subset. The release shell lacks JSON and Markdown output modes and `.import` | `bd-aoopz`, `bd-2jpu6.6`, .49/.50 need executable consumer programs, hook/backup lifecycle and terminal sessions |
| V28 Release | **Partial**. Signed Linux archive verified. Release API lists Linux amd64/arm64 and Windows amd64. macOS archives missing (`bd-kwvn1`) | Require exact-tag DSR, clean installs, version agreement and linked test evidence (`bd-7rg1a`, `bd-1dp9.9.8`, `bd-2yqp6.7.3`) |
| V29 Bounds | **Unproven**. Synthetic pruning is distinct from total resident version bytes under long-lived readers | .19–.22 need active and idle horizon tests including cleanup, peak and steady-state bytes |
| V30 Multi-WAL | **Unwired**. One ordinary WAL per database | .23/.24 require evidence of a single-stream bottleneck first, then atomic multi-shard recovery |
| V31 Consensus | **Absent** for end-to-end linearizable reads | .25/.26 require real replication first, then leader loss and partition histories |
| V32 GPU | **Absent** for production bulk repair | .27/.28 require measured hardware benefit, identical decoding and CPU fallback |
| V33 PMEM | **Absent** for a persistence-domain-aware public path | .29/.30 require real hardware and power interruption receipts |
| V34 Vector and parallel SQL | **Partial**. Selected aggregate work reached SQL by `b899115a9`. This does not establish generic parallel plans | `bd-b434d` and .33 need worker observations, non-associative value checks and cancellation |
| V35 Column projections | **Unwired** for persistent automatic groups | .31/.32 require transactional maintenance and snapshot equivalence after DML, compaction and restart |

Bare child numbers refer to `bd-6hdwo`. The table consolidates the README,
the specification and prior project ambitions. A long-term item in this
table is not automatically a release requirement for compatibility mode.

### Bridge priorities

1. Require actual surviving rows for write predicates and actual matching
   positions for search results. Run against the signed binary and the proposed
   replacement on the same fixtures. Treat an unsupported operation separately
   from a successfully executed wrong result.
2. Require the Phase 6 gates to exercise real storage. Keep the model tests as
   unit evidence. Compare the complete set of committed keys and values after
   restart with an independently recorded acknowledgment history.
3. Run the release scorecard only on candidates with correct answers. Keep
   the existing performance thresholds and the scope hold in `bd-w4pr1.17`.
4. Carry the uncovered CLI and extension work in the graph. Keep the full
   target in the specification separate from the current parity denominator.

### What changes a release decision

**Fix first.** Gate affected write workloads on .38 and `bd-bsajz`.
Run the same fixtures using the distributed binary and its replacement.
Retain the release as a known failure control. A correct result on one
query plan is insufficient if a prepared, indexed or reversed comparison
still commits a different mutation. Independently fix excluded FTS hits
and check ranking on a real corpus. Continue normal correctness work
during the scope hold.

**Prove the writer contract.** Keep the current unit models and add
live measurements at the call sites in
`crates/fsqlite-harness/src/verification_gates.rs`. Each successful claim
needs a matching, completed workload, source, executable and outcome.
In particular, `execute_gate` checking a command's exit code cannot tell
an exact test from a filter that matched nothing.

| Current selection at 51444a2e7 | Test that would discriminate the failure |
|---|---|
| Phase 3 parser suite and roundtrip property. B-tree properties in `cursor.rs:33613–33683` generate lengths below 200 and 500 | Account for 95% of the reference grammar and an hour of real fuzzing. Run 10,000 operations on one evolving tree. Setting the number of cases to 10,000 exercises a different property |
| Phase 4 `test_sorter_spill_to_disk_under_low_threshold` in `engine.rs:53392` pushes five values with a one-byte threshold | Compare complete SQL output for 100,000 in-memory rows and one million rows with observed spill and merge |
| Phase 5 `assessment_produces_parity_verdict` uses a 12-scenario assessment. Phase 6 `bd_2npr_mvcc_concurrent_writer_stress:898` simulates the crash | .42 must reach each interruption in a process, then reconcile acknowledged effects in 100 distinct scenarios. Separate durability from the later repair window |
| Phase 6 `bd_2npr_mvcc_concurrent_writer_stress:796` simulates 100 total transactions including aborts. Its deadlock flag is initialized to false | .40 needs 100 simultaneous writers with 100 writes each, durable values, a progress watchdog and no phantom rows |
| `bd_bca_2_phase6_mvcc_ssi_compliance` supplies dependency flags and checks permutations. `csqlite_wal_snapshot_read_stability` uses rusqlite | .41 must exercise actual reads and commit decisions across representatives of three-transaction schedules. Distinguish missed dependencies, FCW refusal and legitimate aborts |
| `eprocess.rs:1885` repeats a known-good sample on 100 threads 1,000 times. GC unit tests prune constructed chains | Observe INV-1 through INV-7 over one million real operations and measure retained bytes against the specified 2× bound with stalled readers |
| `test_rebase_merge_distinct_offsets_succeeds` changes two byte offsets in one example | Run 1,000 disjoint and 1,000 overlapping attempts on live B-tree pages. Force cell relocation and compare all successful merges with serial execution |
| Phase 8 JSON selection uses eight statements. The FTS case queries FrankenSQLite. `rtree_spatial_scenario_rows_match_csqlite` creates an ordinary table | .44 needs live oracle populations of 50 window, 200 JSON, 100 FTS and 50 real R-tree queries |
| Phase 9 core golden manifest has 33 entries and 218 queries. The checksum test rejects an empty manifest but its minimum query count is zero | .45 requires the 1,000+ distinct file target. Preserve reviewed expectations. Report every skip, error, timeout and intentional divergence |
| `bd_3fve_2_phase9_cli_conformance_replication_compliance` reads requirement markers. `bd_m0l2_raptorq_e2e_integration` drops symbols on objects | Execute shell scripts and terminal sessions. After durable replication works, measure real end-to-end completion under 10% packet loss within 1.2× of the same no-loss workload |

**Prove progress across processes.** Preserve separate probes. First
establish the preconditions in `bd-zywqc.19`, then run at least eight
processes for one hour for the issue 70 target. Separately, `bd-0wb8l`
calls for 16 processes for 48 hours on each required platform with
periodic stock checks. Every worker must make progress. Record peer
termination, snapshot age, retries, deadlines, data agreement and
shutdown. An aggregate row count can hide a starved writer.

**Measure the same work.** Preserve `bd-w4pr1.17`'s hold on peripheral
development until the median single-thread ratio is at most 2× and
throughput at four or more writers reaches stock. Run the user-shape
scorecard, blocking API and multi-writer workloads against live SQLite
in the same invocation. Match storage, sync policy, dataset, answers,
transaction boundaries, retry budgets and packaging. Retain A/A noise
bands, intervals, tail latencies and every losing cell. Follow
`bd-w4pr1.25/.26/.27` in order, from per-row limits of 3× time and
0.33× throughput to 1.25× and 0.80×, then parity in every required cell.
Keep the same-source regression check independent. The December 14
entries in `docs/progress/perf-negative-results.md` show why. REAL
aggregate gains apply to specific queries. The glibc PGO result did
not clear the shipped musl scan/filter gate. This audit establishes
no new speed ratio.

**Expand only where the foundations hold.** For native mode, persist
the root and witness objects, exercise validation and sync during
publication, and make public SQL survive reopen before running native
parity, replication, tiering and compaction together. Require consistent
transactions across disk, queue, history, automatic Session and derived
column representations. For cancellation and process loss, verify resource
release as well as results. Keep optional hardware paths behind real
capability and measurement checks. Ship compatibility fixes independently
of long-term research.

### Can the work graph close the gap?

**No, completion of the previous backlog would still leave gaps.**
The initial 5,111 issues included 4,310 closed, 526 open, 258 in progress,
four blocked, 11 deferred and two batch-pending. Broad epics exist for
many ambitions. A comparison-expression ticket did not require the
installed CLI to preserve committed rows. A title mentioning extensions
did not ensure a working virtual table. A model could satisfy a closed
ticket while the stated live acceptance criterion remained unmeasured.
There is no credible completion percentage or delivery date in those
counts.

The additional work is under `bd-6hdwo`, label `reality-check-20261214`.
Existing implementation owners keep their scopes. Each change includes
its own tests. Integration work checks separate public outcomes.

| Missing or insufficiently specified outcome | Work and order |
|---|---|
| Mutations through independent reopen | `bd-bsajz` precedes .38. Keep the known destructive release as a negative control |
| Column-scoped FTS auxiliaries | .39 can start now alongside the broader auxiliary function work. Feed the failing positions into .44 |
| Real workload behind Phase 6 | .40 writers, .41 SSI, .42 interruption, .52 live invariants and .53 merge feed .43. Only .53 needs earlier merge integration (`bd-vptcs` and `bd-3d5y3`) |
| Actual populations behind conformance claims | .54 parser and fuzz duration, .55 B-tree sequences and sorter sizes, .44 windows and extensions, .45 distinct SQL goldens |
| Independent shell and extension availability | .46 dbstat, .47 page access, .48 CSV table, .49 import and .50 shell experience feed .57 installed-artifact testing. .58 Geopoly, .59 IEEE 754 and .60 carray have distinct reference cases |
| Changes made by SQL, including triggers | .51 automatic Session capture and exchange outside the manual recorder |
| Replication under loss | .56 after `bd-3mgq5.18`, subject to the scope hold |
| Large authoritative FTS5 postings | .61 protects both writers. .62 alternates maintenance across engines and compares each intermediate state |
| Bounded transactions across processes | .63 connects SQL writes to private spill. .64 verifies recovery after both that and shared authority |
| Stale slot cleanup | .65 preserves ownership through reuse. .66 observes it with independent processes after `bd-zywqc.20` |
| Installed verification | .67 executes scenario identities. .68 reruns independently and rejects absent execution |
| Extension consumers | .51 precedes .69 Session interchange. .60 precedes .70 carray lifetime checks. .58 and .59 also feed .57 |
| Checkpointed repair | After the scope hold, .71 connects checkpoint generations and .72 tests damage limits and policy under repeated observation |
| FTS5 failures found while implementing the plan | .73 carries the declared detail through rowid-only posting reads and writes. The first repairs cover .74 paused merges and .75 external maintenance. Finish .76 external row selection and .62 stock vocabulary reconnect before repeating the large replay |

Keep the comparison owner on the mutation defect. Prioritize .73
before another FTS5 write-compatibility claim. Follow with .62, .76
and .39. The concurrency lanes can reuse the live observations below.
At the first assessment, `br ready --limit 0 --json`
identified 234 ready issues including 18 of the first 23 after a fresh
import. `bv --robot-triage` classified 496 actionable, 315 blocked by
readiness and 13 parked. The tools have different scopes. The graph's
top picks concern compilation and ownership telemetry. They do not
outweigh a reproduced wrong write. Both cycle checks were empty.

**Audit limits.** The suite and project instructions and README were
read in full. A separate inventory covered 61 planning, specification,
design and contract documents (43,976 lines before this revision).
The extended review covered the design, contract and historical plan
inventory in parallel, including the comprehensive V1 specification.
It followed the requirements into source and selected live paths.
Mathematical claims and historical results still require independent
verification. The Rust source AST scan
found no `todo!` or `unimplemented!` calls in crate source trees. The
examples above show how omitted dispatch and tests of different
workloads survive that scan. The five-target harness run timed out
building dependencies. Remote disk admission prevented retries. No
passing result is attributed to those targets, including the known
`bd-7d6cv` cancellation case. No full workspace test, release
certificate, sustained performance qualification or cross-platform
sign-off is implied. These are observations before the repairs.

### What the larger populations exposed on December 15

**A successful append can destroy the existing search index.** Keep
an intact database copy before writing. The affected content-backed
tables retained the original text. Reopen with SQLite to compare actual
matches with that text. Changing the writer cannot restore postings
already discarded. Do not assume contentless indexes are recoverable
without the source documents.

Create `d USING fts5(a,b)` with SQLite 3.52.0. Run this statement three
times on the same file, binding 1, 10001, 20001 respectively. Repeat
with `prefix='2 3'`.

```sql
WITH RECURSIVE t(i) AS (
  VALUES(?1) UNION ALL SELECT i+1 FROM t WHERE i < ?1+9999
)
INSERT INTO d(rowid,a,b)
SELECT i, CASE WHEN i%1000=0 THEN 'opal' ELSE 'plain' END,
          CASE WHEN i%500=0 THEN 'opal' ELSE 'body' END FROM t;
```

Close SQLite. Append `INSERT INTO d(rowid,a,b) VALUES(30001,'opal','second')`
with either audited FrankenSQLite executable, then reopen with SQLite.
Distinct segment IDs fell from three to one. Content still counted
29,970 plain rows with rowid sum 449,550,000. Exact and prefix searches
returned zero. The rare term opal still returned 61 rows and second
returned the new row. The shell exited successfully even on an integrity
check that printed a checksum mismatch.

The comparison used fresh files at 3, 3,000, 30,000 and 99,999 rows,
one or three seed statements, with and without prefix indexes. Five
of 16 writes per FrankenSQLite executable produced checksum failures.
All 16 stock writes preserved the index. The same 30,000 rows in one
statement survived. Count real segments because SQLite can generate
several during one large statement. A separate 100,000-row prefix
case lost 99,900 plain and 99,800 body matches. Another timed probe
expired during reads and supplies no write result.

Both the pending flush and `encode_merged_segment` in
`fsqlite-ext-fts5/src/lib.rs` skipped terms above the 60,000-byte
estimate. The shadow index is authoritative on reopen. Require the
writer to continue one term across pages, restart absolute rowids,
preserve positions and index only term starts. Keep the old many-word
test as well as a many-document test and a long position list. Require
both readers, independently ordered row identities, reverse traversal,
later words and an actual merge (`bd-6hdwo.61`). The unrelated segment
count difference in `bd-216tn` does not establish lost postings.

**Small databases are affected too.** On a separate SQLite-created
file, one UPDATE writes a delete marker for old positions and new
positions for the very same term. Treating the marker alone as deletion
loses the new match. Run the following in SQLite, then reopen with
FrankenSQLite.

```sql
CREATE VIRTUAL TABLE d USING fts5(a,b,prefix='2 3');
INSERT INTO d(rowid,a,b) VALUES(1,'old','plain'),(2,'alpha','plain');
UPDATE d SET a='new',b='very plain' WHERE rowid=1;
INSERT INTO d(rowid,a,b) VALUES(3,'old','other');
```

Both audited clients missed row 1 for plain before the next write.
After `INSERT INTO d(rowid,a,b) VALUES(4,'new','other')` the SQLite
reader also missed it. Even SQLite optimize did not restore it.
Check plain, pl* and pla* on 1 and 2, the phrase "very plain" on 1,
and old on 3 alone. Repeat with b unchanged, b replaced by gone,
and no prefix indexes. The gone variant must never resurrect row 1.

**Force a partial merge too.** Include 2,901 distinct filler terms
in the first run so the older segment stays at a higher level.
After merging once, change row 1 from old/plain to new/gone in SQLite.
Append two single-row transactions in SQLite and a third in
FrankenSQLite. Confirm the segment count fell from four to two. In
both audited clients, SQLite then found the deleted old term on 1 and
plain on both 1 and 2. The vocabulary and checksum were wrong, even
after optimize. A merge must retain a deletion while an older segment
outside the merge could still contain the same term and rowid.

**Recovery observed on copies only.** For each of the two damaged
30,000-row seed files above, a SQLite 3.52.0 process ran
`INSERT INTO d(d) VALUES('rebuild')` against a separate copy with
intact internal content. A fresh SQLite process returned 29,970 exact
and prefix hits, 29,940 body hits and integrity `ok`. Preserve the
original first and validate the content against a known source. This
observation does not establish recovery of external or contentless data.

**A paused SQLite merge can turn a successful append into an unreadable
index.** Use either a regular two-column FTS5 table or one declared with
`content='',contentless_delete=1`. Run the following statements with
SQLite 3.52.0.

```sql
INSERT INTO d(d,rank) VALUES('pgsz',256);
WITH RECURSIVE t(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM t WHERE i<100)
INSERT INTO d(rowid,a,b) SELECT i,'plain','body' FROM t;
INSERT INTO d(rowid,a,b) VALUES(7000,'zulu','second');
INSERT INTO d(d,rank) VALUES('merge',-1);
INSERT INTO d(rowid,a,b) VALUES(7001,'third','body');
```

Confirm four distinct segment IDs and integrity `ok`. Use either
audited client for a single insert at 7002 with fourth/body.
Both returned success on both files. SQLite then reported a corrupt
structure record. The application had consumed a run of inputs while
leaving the previous active input count in the structure. Preserve
the partial output and its inputs until compaction reconciles them.
Also check a fresh `optimize` call immediately after the partial merge,
without the two later inserts. Both audited clients rejected it
(`bd-6hdwo.74`).

**An external-content table can lose every match on optimize.** Create
`s(id INTEGER PRIMARY KEY,a,b)` with two rows, very plain/body and
plain/zulu. Index one row per transaction using
`fts5(a,b,prefix='2 3',content='s',content_rowid='id')`. Close SQLite.
From a new FrankenSQLite process run `INSERT INTO d(d) VALUES('optimize')`.
Both audited clients could leave a two-row source and zero segments.
Use SQLite's `INSERT INTO d(d,rank) VALUES('integrity-check',1)` to
compare the index with the source. A general integrity check can still
return `ok`. Intentionally change the source without touching the
index in a separate control. Maintenance must preserve the disagreement.
Only a requested rebuild should import the new text (`bd-6hdwo.75`).

**Check the entire result.** With `fts5(body,detail=none)` and just one
row containing anchor at rowid 7, SQLite read 7, 9 and 11 from either
audited writer. A helper that stopped at the first row missed this.
The bytes 07 02 02 denote one posting in a full-detail list and three
rowids in a rowid-only list. Decode using the declaration at every read
and merge, including the vocabulary and integrity paths (`bd-6hdwo.73`).
Reopen the vocabulary itself in another process too. After a SQLite
create, `fts5vocab(d,'instance')` failed on root page zero in a separate
FrankenSQLite process. Recreating the vocabulary on every connection
hides this case (`bd-2nzo8.4.7`, `bd-6hdwo.62`).

### What changed in the first repair runs

The release and audit builds above remain affected. On December 15,
Linux x86-64 RCH job 30153581499777127 built the maintenance candidate
from the same lockfile, with SHA-256
`de6a6fd2927009918658274ba30d9e4cfa661d875dfa1cdf91cbe796baf1d43d`.
The measurements below use this binary and independent SQLite 3.52.0
processes on new files.

| Observation | Before | Maintenance candidate |
|---|---|---|
| Seed and append, 16 combinations per writer | 5 damaged files per audited writer | 0 damaged, matching the stock control |
| Ordered matches and continuation checks | 79 of 187 checks failed per audited writer | 187 passed |
| Two successive merges with an older run | 34 of 88 checks failed per audited writer | 88 passed |
| Append while a stock merge was paused | 46 of 50 checks failed per audited writer | 50 passed |
| Paused optimize and bound external-content maintenance | 115 of 355 checks failed per audited writer | 355 passed |

Each check tests a specific observation. Several can fail on one file.
The candidate splits oversized postings across leaves. It keeps a
replacement's positions and carries a deletion through partial compaction
when an older version may remain. The 30,000-row case now returns all
29,970 expected plain hits and the correct rowid sum. The separate
114 update and 36 boundary checks also passed. An intentionally missing
continuation still raised an error. No existing damaged file was modified.

Automatic merges skip both halves of a paused SQLite merge. A full
optimize can consume the remaining inputs and retire their count.
External-content maintenance now compacts the bound index, including
its prefix keys and column totals. It preserves a deliberate discrepancy
with source text until the caller restores the source. The broader
eight-stage replay still failed 24 of 464 checks, all on reopened
vocabulary positions. It used 30,000 regular and tracked-contentless
documents each and 1,002 external documents. Some external queries on
30,000 documents exceeded the separate 120-second deadline. Keep those
timeouts visible when evaluating the smaller run. The earlier writer
with the frequent-term repair alone exceeded that deadline 21 times
on external-content exact and prefix queries in seven successive
states. The live scan requests a ranked search and throws away its
scores. Trace that path separately from the index loss on optimize
(`bd-6hdwo.76`).

On the newer base `fd1c7a690` with the maintenance and materialized
vocabulary repairs, Linux x86-64 RCH job 30153581499777165 passed all
seven vocabulary tests. A saved FrankenSQLite vocabulary now reflects
a later SQLite update in row, column and instance views. That path has
an empty backing table. A SQLite-created vocabulary has root page zero
and takes a different path. The same job passed 11 of 12 GH404 tests.
The remaining test detected the extra rowids in the `detail=none`
case above. Treat the combined job as failed.

The storage cancellation regression was independently reproducible.
The unchanged tier compliance suite went from 5 of 6 to 6 of 6 after
checking cancellation before attempting symbol admission. All 30
focused storage tests passed. The remote tier in these tests is an
in-process test double. These tests establish no network availability,
packet-loss tolerance or follower catch-up time.

### One hundred overlapping writes on independent pages

The new `hundred_live_writers_hold_ten_thousand_inserts_before_first_commit`
case in `fsqlite-e2e/tests/concurrent_writer_mvcc_oracle_e2e.rs` ran
twice on Linux x86-64 on December 15. The test binary from RCH job
30153581499777188, built on `cefa3a171` with the new guard and the
unconnected external row selection candidate, had SHA-256
`1dd3371b871269172bf200513d6230052905953c1124a98d4c33d22ba0cbe83c`.
The binary excludes the later upstream changes to WAL validation and
prepared schema renewal. Both independent executions passed all 15 tests.

SQLite created a real WAL file with 100 tables on different root
pages. Each of 100 public connections took a concurrent snapshot with
plain BEGIN. The driver held all of them until every worker had begun,
then withheld all commit permissions until every worker had returned
from 100 successful INSERT statements. In both runs each of the three
stages logged 100 different workers. There were zero retries and no
memory fallback. A fresh read-only SQLite 3.54.1 connection returned
the planned and acknowledged 10,000 triples exactly, the original page
count and integrity `ok`. The same-page conflict test and negative ledger
controls also passed. See `bd-6hdwo.40` comment 15975.

The remote execution of the same binary on vmi1156319 also passed
the 100-writer case and both controls. The suite finished **14 of 15**
there. The separate `concurrent_scaling_ratio_does_not_degrade` test
measures 50 single-insert transactions per thread. The best-of-three
four-thread to one-thread ratio was 33.03 against a limit below 8.
Five isolated reruns there returned 20.54, 12.92, 15.80, 13.01 and
11.90. The two local runs measured 4.75 and 4.76. Keep the original
threshold and investigate the difference on `bd-rxfuu`. These are
same-engine observations on shared hosts. They do not establish a
cause or a throughput advantage over SQLite.

Workers shared published sequence values. The row ledger establishes
what survived. It does not establish a unique sequence per writer.
This schedule excludes page splits and uses one process. It leaves
same-leaf merging, cross-process progress, crash histories and the
release gate integration as separate work.

**Other observations.** In a separate 100,000-row R-tree seeded by
SQLite, all three readers returned 282 intersecting boxes with ID sum
13,985,931. The inclusive upper edge returned two with sum 199,999.
After the tested updates SQLite's R-tree and database checks passed.
These two windows do not meet the 50-case requirement. Retain ordinary
table substitution as a negative control. Add peer-frame last_value
(`bd-rk242`), 24-hour input normalization and missing decimal_sum to
the comparison. PRAGMA read_uncommitted changed from 0 to 1 on all three
shells. Readback alone cannot tell whether two transactions exchange
dirty data. For affinity, the four direct comparisons above return
0,0,1,1 everywhere. Subquery wrapping is the discriminating operation.

### Which work changes the decision

Read these rows with the implementations and outcomes in V01–V35
above. R denotes the README line and § the comprehensive V1 specification.
Coverage asks whether the work queued before this review required the
stated public result. Full means it did, even if the work is unfinished.
Gap means no matching acceptance condition was found for part of the goal.
Partial means existing work addresses only a subset. Effort is relative
to the next outcome, from one localized change (S) to cross-crate (M),
multiple live systems (L) or a separate storage or hardware project (XL).
Priorities are ordered by harm to current users, then by dependencies.

| Goal | Source | Prior coverage | Priority and size | What must happen first |
|---|---|---|---|---|
| V01 | R19, 1397 | Full | P1 M | Reuse the SQL smoke scripts against installed binaries |
| V02 | R843, §12.16 | Gap | P0 M | Fix scalar coercion and verify mutations with .38 |
| V03 | R83, 404 | Full | P0 S | Retain the default constructors and simultaneous precommit barrier |
| V04 | R462, 912, §5.10 | Partial | P0 L | Prove snapshot and first-committer rules before allowing any merge |
| V05 | R2975, §22 | Gap | P1 L | .40–.43 and .52–.53, including the schedule counterexample below |
| V06 | R1607, §17.8 | Partial | P1 L | Meet every existing equivalent-work ratio after correctness |
| V07 | R1938, §§5.6, 21.2 | Partial | P0 XL | Prevent slot reuse races before relying on cross-process ownership |
| V08 | R95, §11.10 | Partial | P1 L | Verify independent writers, checkpoint and namespace migration per OS |
| V09 | R878, §12 | Full | P0 L | Prove the all-database recovery decision between syncs |
| V10 | R1127, §4 | Partial | P1 L | Settle submitted I/O and preserve cancellation through recovery |
| V11 | R791, §10 | Partial | P1 M | Compare selected plans and actual visited rows on representative inputs |
| V12 | R1239, §§13–14 | Gap | P2 L | Complete registered SQL and typed binding paths, then run installed clients |
| V13 | R1239, §14 | Gap | P0 M | .61 before a write recommendation, .39 before recommending ranked snippets |
| V14 | R1036, §§5.9.2, 6.9 | Gap | P1 L | Bound private changes and test forced spill while readers pin old pages |
| V15 | R1762, §3.5 | Partial | P2 XL | Prove storage identity through public SQL, restart and fallback refusal |
| V16 | R1877, §5.9 | Partial | P2 XL | Demonstrate actual persisted decision and recovery roots on that path |
| V17 | §5.6.4, §5.7 | Partial | P1 L | Capture real failed and successful validation histories across epochs |
| V18 | R1826, §§3.4, 21.9 | Partial | P2 L | Separate WAL success, main-file checkpoint repair and repair policy |
| V19 | R1976 | Partial | P2 L | Require actual converted file and sidecar behavior per public entry point |
| V20 | R1786, §21.10 | Partial | P1 L | Read durable old snapshots after schema and checkpoint changes |
| V21 | §§3.4.3, 22 | Gap | P2 XL | Only measure .56 after durable primary and follower equivalence |
| V22 | §§3.5.11, 17.4.3 | Partial | P2 XL | Prove remote receipts and safe eviction before automatic movement |
| V23 | R1912, §7.13 | Partial | P2 L | Prove root pinning through interrupted rewrite and reclaim |
| V24 | R376, .11–.14 | Partial | P2 L | Use builtin claims on reopened databases from competing processes |
| V25 | §4.17, .15–.18 | Partial | P2 L | Link real observations to safe decisions and reversible actuation |
| V26 | R3031, 3425 | Partial | P2 L | Observe durable checkpoint boundaries under abrupt browser shutdown |
| V27 | R1377, 1397, §16 | Gap | P1 L | Exercise real shell sessions, Rust bindings and C ownership failures |
| V28 | R31, 3038, §22 | Gap | P1 L | Complete .45, .57, exact oracle qualification and missing platform runs |
| V29 | R588, §6.9 | Partial | P1 L | Measure active and idle pins, retained bytes and post-cancel cleanup |
| V30 | §21.3 | Full | P3 XL | Establish a measured single-log limit before sharding |
| V31 | §21.4 | Full | P3 XL | Require V21 and linearizable partition histories |
| V32 | §21.5 | Full | P3 XL | Require V18 and identical output with fallback on actual devices |
| V33 | §21.6 | Full | P3 XL | Require a real persistence domain and interrupted-power recovery |
| V34 | §21.7 | Partial | P2 L | Validate generic plans across worker counts, cancellations and numeric limits |
| V35 | §21.8 | Full | P3 XL | Preserve a single visible snapshot across row and column maintenance |

V15–V16 and the expansion of V18–V19, V21–V23 and V26 remain subject
to the owner hold in `bd-w4pr1.17`. Correctness repairs remain eligible.
An executable target, a checklist and a successful validation each answer
different questions. In particular, keep the 3.54.1 runs as diagnostics
under `docs/canonical_parity_contract.md` until the pinned 3.52.0 run
exists. Any release decision must account for the deferred strict
comparison in `bd-reality-check-1022-llk6g.36`.

### Counterexamples to use when deciding what counts

1. **Two schedules that must stay distinct.** In
   `fsqlite-harness/src/tla.rs`, `are_independent` allows B's Begin to
   swap with A's Commit. But Begin samples the latest commit sequence.
   A writes page p. B begins, A commits, B writes p and tries to commit.
   Reverse just the middle pair. Only one ordering has a post-snapshot
   writer on p. A reduction must preserve both outcomes. Compare full and
   reduced reachable outcomes on small inputs before using reduction
   for .41. Count aborts by cause, including SI and SSI controls. Exercise
   monitor shutdown after a failed merge proof and verify durable state.
   A rejected write_merge=OFF setting cannot establish that mode.
2. **A slot needs one cleanup owner through final publication.**
   In `fsqlite-mvcc/src/core_types.rs` near 3312, 3550 and 3628 the
   release CAS publishes zero before clearing metadata. In
   `cache_aligned.rs` near 720 a losing claimant still calls release.
   A new claimant between those operations could lose its PID or a
   snapshot pin. This is a source-level schedule, with no observed SQL
   incident attributed to it. Stop the cleaner, reuse immediately,
   resume the loser and verify all fields plus the oldest visible version.
   Exercise failed cleanup and a second cleaner. Check mapped lock-table
   capacity after churning more distinct page IDs than buckets.
3. **Count bytes where they live.** Neither tested shell returned a value
   for `fsqlite.txn_write_set_mem_bytes`. The Spilled constructor at
   `fsqlite-mvcc/src/write_coordinator.rs:1050` is a test. A real SQL
   transaction must see its latest bytes across spill, savepoint rollback
   and commit, including handoff after the coordinator changes process.
   Test failure before validation, descriptor loss and memory pressure.
   Distinguish spill from recovery, which must depend only on durable state.
4. **Count actual execution.** The 11 Quick identities and the 37 Full
   cases in `docs/design/verification-suite-composition.md` need a runnable
   mapping. Search for the phantom case MVCC-COR-04 and check the emitted
   commands against `realdb_e2e.rs` around 6380–6545. A rendered command
   gives no transaction outcome. Likewise, tests around 369, 384 and 522
   of `raptorq_permeation_audit.rs` inspect descriptions or examples.
   Consume real follower state and independently decoded page bytes.
5. **Account for optional stopping.** A Wilson bound evaluated after
   every observation in `repair_symbols.rs` cannot alone justify arbitrary
   stopping. For a fixed ceiling p and an alternative q below p, a
   Bernoulli likelihood ratio multiplies by q/p on failure and
   (1−q)/(1−p) otherwise. Under a conditional failure probability at
   least p, its conditional expected multiplier is at most one. A
   predeclared mixture can therefore test at 1/alpha with a simultaneous
   error allocation across streams. Define the failure unit and dependence
   assumptions first. Do not lower redundancy on correlated missing data,
   an unidentified denominator or an invalid restart. For admission,
   retain offered load before saturation. A value clipped to capacity
   can never trigger an overload test that requires exceeding capacity.

These are decision tests. A slot helper, an example trace and an observed
multi-process database outcome have different scopes. Retire each row
when its corresponding public acceptance test supersedes it.

## Encoded index writes, backups and TEMP schema ownership, 2026-11-22

FrankenSQLite previously wrote a UTF-8 key when a UTF-16 database's index
expression cast text to BLOB. Stock SQLite then missed qualifying rows in
the saved index. On Linux `ee8809bd0` (CLI build `30097323753220078`),
all 354 comparisons with SQLite 3.54.1 passed across UTF-8, UTF-16LE and
UTF-16BE, including indexed writes, transaction rollback and independently
reopened backups. The backup cases include WITHOUT ROWID tables whose
secondary index stores a composite primary key. On the same build, all 16
checkpoint comparisons passed with a reader holding a WAL snapshot across
PASSIVE, FULL, RESTART and TRUNCATE. The optional per-page XXH3 check in
specification §7.7 remains open on `bd-fjieg`. On `17f3faa49`, setting
`PRAGMA page_checksum=ON` before creating the first table left database
header byte 20 at zero after reopen. Section 7.4 requires 16 reserved
bytes per page when checksums are enabled.

The Linux CLI at `17f3faa49` (build `30097323753220111`) also matched
SQLite 3.54.1 on 168 malformed UTF-16 checks. An unrelated UPDATE used to
replace an unpaired surrogate in the saved text even though both engines
reported `integrity_check=ok`. Both engines now recover the original bytes
after UPDATE, rollback and VACUUM INTO. A UNIQUE index can still distinguish
two different stored keys with the same UTF-8 projection. Nine raw TEXT,
BLOB and NULL controls passed on the same binary.

On that build, all 80 schema and 40 trigger and AUTOINCREMENT ownership
checks matched SQLite. Renaming a TEMP table preserves the same-named main
table, its dependent objects and its rowid high-water mark. After issuing
and deleting rowid 100, the next main row received 101 while the TEMP table
shadowed it, and the following row received 102 after the TEMP rename.
Fresh processes confirmed the persistent rows and catalog. The 354
encoded-write and 16 active-reader checkpoint comparisons passed again.

## TEMP spill cancellation and rollback, 2026-11-22

A failed disk read during a TEMP table rewrite could discard the original
spill location. On `066f8f355` the rewrite reads every needed row before
changing any location. Failing the second read left all 25 stored rows
and their UNIQUE index entries intact. Retrying with a live statement
context recovered the rows. The injected failure and cancellation test
passed on Linux (RCH `30097323753220135`, `bd-ragyd`).

Rolling back a TEMP column addition and a UNIQUE index also restores
the prior row width and constraints. Both engines then accepted a duplicate
key and applied a new column default to both rows, including the previously
spilled 16,384-byte row. The final CLI repeated all 667 encoding, schema,
ownership, checkpoint and raw-text comparisons above. All 56 tests in
13 affected integration suites passed (RCH `30097323753220125`), including
all nine TEMP-storage and five mmap tests. The types suite passed all 593
tests and the VDBE suite passed all 1,263 active tests. Its sole ignored
test is a manual performance benchmark.

## Compound writes, integrity checks and historical reads, 2026-11-21 through 2026-11-22

Stock SQLite reopened a database written by the previous engine and found
`5,5` after a compound INSERT that should have stored `5,7,10`. Both files
passed `integrity_check`. On `39ef96b0f`, all four compound INSERT tests
passed against bundled SQLite 3.54.1, including both database creators,
recursive CTEs, bound RETURNING and rollback after a later row failed.
The compound reader now also applies the snapshot specified by each SELECT
arm. All four historical-query tests passed, including reads at different
commit sequences in one query and restoration of the live view afterward
(Linux RCH `30097323753219011`, `bd-wiffk`, `bd-cglsc`). Durable history
across file reopen remains open on `bd-cd7jt`.

With file-backed temporary storage and a one-page cache, the previous CLI
failed to create an index on a 1,048,577-byte BLOB. On `269f4b0ac`
(Linux CLI build `30097323753219225`), FrankenSQLite built the index on
files created by each engine. Fresh FrankenSQLite and SQLite 3.54.1
processes read all three rows in index order and passed `integrity_check`
on both files. Both readers also recovered every byte of a separate
1,048,577-byte mixed-byte BLOB through the index (`bd-46l13`).

Both shells dumped and restored the mixed-byte database on Linux
`4ab88f36f`. For all four combinations of dumper and restorer, both
engines read the original 1,048,577 bytes through the restored index.
A separate compound INSERT produced NULL, integer, real, quoted Unicode
text and a BLOB with embedded zeros. Across both database creators,
dumpers and restorers, both readers recovered the expected storage
classes, values and index order after an UPDATE.

On Linux `585ef19cb`, the same forced-spill index workload succeeded on
stock-created FULL and INCREMENTAL auto-vacuum databases. After deletion,
FULL shrank from 517 pages to 4. INCREMENTAL kept 513 pages on its
freelist until explicit reclamation reduced the file to 4 pages. Both
readers passed `integrity_check` and `quick_check`. All six core
auto-vacuum oracle tests and both stock-database write guards passed
(`bd-1q134`).

The previous CLI also reported `ok` on three saved corrupt WAL databases.
On `4ab88f36f` (Linux build `30097323753219356`), both `integrity_check`
and `quick_check` identified a stock-reported rowid on each file. On eight
constructed databases, all 16 checks matched SQLite's tree, page, cell and
signed rowid. This includes right children whose first key is too small,
where SQLite reports the preceding divider. All five regression tests
passed, including healthy collated and WITHOUT ROWID trees (`bd-3koph`).
One saved file contains two independent errors. On November 22 the Linux
CLI from `f0479acb4` (RCH build `30097323753219668`) reported both in
SQLite's order at a limit of two. All 108 comparisons across the three
saved WAL families matched SQLite 3.54.1, including capped checks across
two attached copies. A migration that repaired an orphan but left a rowid
error kept its backup and withheld its completion marker (`bd-vojth`).

On `6afdf69c3`, all 144 table-specific checks matched SQLite 3.54.1,
including missing names, TEMP shadowing and tables shared by attachments.
The preceding implementation disagreed in 104 cases. In 56 further checks,
both engines reported stored CHECK violations in main, TEMP and attachment
order and stopped at the requested limit. Eight releasing-lock cases
also verified that the aggregate check honors the connection's busy
timeout even after main has filled the error limit.

The same CLI matched SQLite on ten attached-database `secure_delete`
cases, including ON, OFF, FAST, a held writer and a later attachment.
After checkpoint and close, the free space in each database file retained
or erased the deleted marker as SQLite did. Both readers also recovered
the surviving rows after rollback in all eight combinations of database
creator, writer and journal mode (`bd-d4fr8`).

On November 22, the previous CLI returned `ok` for an unconditional
index missing a stored entry. It disagreed with SQLite 3.54.1 in 20 of
52 checks on each engine's files. On `913e81be4`, all 104 checks matched.
Both shells inspected the damaged table, an unaffected table and an
attached copy, then reopened the files after each engine ran `REINDEX`.
The cases cover rowid and WITHOUT ROWID tables, ordinary and expression
indexes, and a healthy partial index. Twelve further checks matched the
order and limits for a table with two short indexes and a CHECK violation
(`bd-rhhl9`). Full `integrity_check` also detects a short secondary index
on WITHOUT ROWID tables as of `5b42b1ebf`. An equal-size index that omitted
a qualifying row still passed at that point. On November 22, the Linux CLI
at `2fd6b3a6e` named the missing rows on files created by either engine.
All 72 index-membership and healthy-file comparisons matched SQLite,
including UTF-16 expression indexes, partial predicates, and composite
primary keys with different collations. All 240 short-index, scope, limit
and repair checks also passed. An index on a generated column that refers
to a later declaration passed on the healthy stock file. The full check
holds one secondary index's expected keys in memory while switching from
the table scan to index lookups. Peak memory on large tables remains unmeasured.

Migration preserved the original backup byte for byte in both repair
cases. When the only defect was an orphan page, it repaired the file and
recorded completion. When a secondary index still lacked a qualifying row,
the full check named that row and migration left the completion marker
absent (RCH CLI build `30097323753220028`, `bd-rhhl9`). On the same
source, all 39 tests in ten integration targets passed on Linux,
including both direct and prepared PRAGMAs (RCH `30097323753220039`).

Native writes at `5b42b1ebf` also exposed an encoding defect. On a UTF-16
database, a partial index whose predicate casts text to BLOB can omit a row
that qualifies in the database's byte order. Stock SQLite reported the
missing row on both UTF-16LE and UTF-16BE files. The same schema and data
passed on UTF-8 and on files created by stock in all three encodings.
The reader at `2fd6b3a6e` identified the same missing row as stock in each
file. Running stock `REINDEX` on copies repaired both UTF-16 indexes.
Both engines then reopened the two original rows and passed the full check.

## Compatibility and concurrent writers, 2026-11-20 through 2026-11-21

Two Linux CLI processes opened the same WAL database with the default settings.
Both reported `fsqlite.concurrent_mode=1`. Using plain `BEGIN`, each updated a
different, already populated table and read its own write. Both writes completed
before either commit. The second writer committed first. Fresh FrankenSQLite
and stock SQLite 3.54.1 processes read back both values (`11|22`) and reported
`integrity_check=ok`. This exercises the disjoint-write case in V03–V05.
Cross-process conflict handling and the many-writer performance gate still
have their own acceptance on `bd-zywqc.20` and `bd-z4zl7`.

On Linux `4ab88f36f`, two processes read the same row before either wrote.
After one committed, SQLite rejected the stale writer at UPDATE and
FrankenSQLite rejected it at COMMIT with a page-2 snapshot conflict. Both
readers reopened both database origins with the committed value and
`integrity_check=ok`. Killing a writer after its uncommitted UPDATE also
preserved the previous value in all four creator/writer combinations. A
new writer then committed successfully. On `585ef19cb` two separate
writers starting from maximum rowid 1 both received 2 from
`INSERT ... RETURNING id`. Across both database origins, both commit
orders and plain or explicit concurrent BEGIN, the first commit succeeded
and the second raised a page-2 snapshot conflict. A fresh retry returned
3. Both engines reopened both rows. Process-shared implicit rowid
allocation and global commit identity remain on `bd-zywqc.20`.

A different stale-writer schedule can lose committed data. On
`07da95426`, the `bd-p9wzl` investigator reproduced a stock writer
merging leaves while a FrankenSQLite transaction held an older snapshot.
FrankenSQLite acknowledged its subsequent commit, but a fresh reader
could not find the inserted row. Both engines reported `integrity_check=ok`.
The issue also records a lost update and a missing index entry. Verifying
the fix for that schedule takes priority over a throughput claim.

The September GH407 count query now returns the expected integer 1 on both
engines. A separate wrong-answer path remained in forced partial indexes. An
alias in a self-join could borrow the other table occurrence's predicate, and
applying `COLLATE` to the literal in `IS TRUE` could omit rows from a stored
index. On source `2873c6c0f` with the reviewed fixes, all 18 tests across the
three partial-index oracle targets passed (RCH `30097323753218207`). The CLI
from build `30097323753218215` also repaired a previously incomplete index
with `REINDEX`; stock SQLite recovered the two missing rows. Across 96 further
memory/file cases, both engines returned the expected rows and agreed on forced
index admission. Their automatic index choices differed in 28 cases. For
example, adding `ORDER BY id` to an equality lookup on both columns of a
partial index produced a table scan where stock used the covering index
(`bd-81jud`). Other V02 work covers boolean-looking column names (`bd-pud7p`)
and numeric conversion of underflowing exponents (`bd-ulvzg`).

The same 96 predicate and storage combinations were exercised with UPDATE
and DELETE, both with ordinary planning and with `INDEXED BY`. Across 768
stock and FrankenSQLite invocations, affected rows, indexed-column changes,
integrity and post-rollback table contents agreed. The 28 automatic index
choices above still differ.

Stock SQLite also exposed a stored-index defect in UTF-16 databases. A BLOB
predicate could select different rows after reopen depending on which engine
created the index. The VM and interpreted paths now evaluate numeric truth
using the database encoding, including underflowing exponents. Cursorless
prepared expressions receive that encoding too. In native builds
`30097323753218307` and `30097323753218334`, both engines agreed on scans, forced index reads,
rollback, and reopen for 12 combinations of encoding, creator, and writer.
`REINDEX` repaired indexes made by the preceding implementation in both
UTF-16 byte orders. Stock SQLite then returned the expected rows and passed
`integrity_check` (`bd-384bo`, `bd-ulvzg`).

Numbering parameters before rewriting a WITH statement fixed named recursive
queries and sibling CTEs that previously reused another definition's value.
Six query shapes with changing bindings passed against bundled SQLite on
direct and retained prepared statements. The WASM built from the integrated
source (`30097323753218341`) passed 28 comparisons, including a bound query
where an inner WITH shadows the outer CTE name. All 31 browser tests passed
with the module supplied. The integrated native build also passed all eight
cases across the recursive and nested-name targets. Workspace checking and
strict Clippy matched all 2,983 files in their remote source receipts
(`30097323753218325` and `30097323753218326`, `bd-3iai6`).

Several September conclusions have changed. The canonical overlap tests,
executable Rust/C examples, and dependency and specification repairs have
recorded passing runs on `bd-6hdwo.1` through `.8`. The pager now enforces
`cache_size` (`bd-dwjnq.1/.2`). Mapping, temporary storage and worker limits
retain separate open tasks. The native codec tests passed on `bd-3mgq5.1/.2`;
native SQL durability still depends on authenticated bootstrap, durable
publication and public SQL routing (`bd-3mgq5.3` through `.10`).
The WAL crate has a storage-backed two-barrier publisher in
`native_durability.rs`. Its caller must supply verified commit objects and
own the append lease. The existing publisher is a concrete starting point
for the native SQL path.

For V20, three successive in-memory commits yielded the expected historical
states (empty, `before`, `after`), matching stock databases stopped at each
boundary. The same temporal queries on a file reported a missing snapshot at
all three boundaries, both before and after reopen. The current row remained
`after` (`bd-cd7jt`). On a fresh connection, the V24 virtual-table names
`fsqlite_queue`, `fsqlite_lease` and `fsqlite_worker_ranges` all reported
an unregistered module (`bd-6hdwo.11`).

For V26, a named browser database failed at first open because the worker
passed its storage name to the WASM pager as a file path. The worker now
opens an in-memory SQL handle and uses the name for checkpoint storage.
In Chromium 143 the public SDK checkpointed SQL rows through the real WASM
core on both OPFS and IndexedDB. Fresh workers recovered the acknowledged
revision and rows, discarded a later uncheckpointed insert, and passed
`integrity_check`. All 30 browser storage and Web Lock cases passed with
the WASM module supplied. Page-level durability remains open on `bd-2ua2e`.

The SDK rebase journal now reports cancellation and deadline expiry during
history writes with the journal error code and the original changeset error
as its cause. Interrupting a row-conflict rollback retains the row-level error.
The application row, receipt and history stayed consistent in all three cases
(`bd-9mx3k`). The four-worker reference SQLite test exposed an admission
problem. One connection acquired 260 transactions while three peers waited
2.7 seconds each. In other runs a peer exhausted its five-second budget.
The adapter now yields on an unsuccessful `BEGIN IMMEDIATE` within the same
budget. All four workers committed jobs, and SQLite counted 128 unique effects
and 128 attempts. A held writer still timed out, and a failed effect kept its
original row and lease (`bd-q1qg2`). Both package builds, both typechecks and
all 140 Vitest cases passed.
Across all 124 SDK and worker Node test files, 4,799 cases passed with zero
skips using the corrected WASM core and the four-connection admission guard.

Two public entry points still expose significant limits. FTS5 and R-tree
virtual tables could be created, while FTS3 creation reported an unregistered
module (`bd-26rjq`). A new database opened with `PRAGMA key` retained its
ordinary SQLite header. Stock SQLite read its row without supplying any key
(`bd-1vwiy.1`). Applications requiring encryption cannot rely on that pragma.
The 35-goal checklist and bridge plan below identify the remaining owners.
The November runs cover Linux compatibility behavior; Windows interoperability,
crash recovery, release qualification and performance require their named runs.

## Reality check — 2026-09-04

This section records the September assessment and the work it identified.
It applies the complete `reality-check-for-project` workflow: documented goals,
source and shipped behavior, backlog coverage, a bridge plan, ambition rounds,
and repeated Beads refinement. It is an assessment and implementation backlog,
not a claim that the planned engine changes have been implemented.

### Verdict and evidence boundary

FrankenSQLite is a substantial, functioning SQL database implementation. It is
not finished, not established as a fully compatible SQLite replacement, and not
yet delivering its full concurrent-writer, native durability, and distributed
storage vision through production entrypoints. The principal problem is the
distance between sophisticated component implementations and their integration
into the database users actually open. A second problem is evidence that proves
less than its surrounding prose or closed Bead implies.

The source inspection started at `069063ea1076e3944e4e750b33284cc64d183f7e` on
`main`, with pre-existing edits to `connection.rs` and two GH408 probe files.
Peers continued editing that file during the review. Source findings identify
symbols as well as paths; they are not an assertion that a clean exact revision
was tested. No engine source was changed by this assessment.

Current working-tree core SQL proof is **71 passed, 0 failed** after a peer's
lock repair. Both the initial local conformance
attempt and the permitted RCH retry on `vmi1227854` exited 101 before running a
test: Cargo needed to update `Cargo.lock` under `--locked`. The manifest adds
`stacker`, while that initial lock lacked `stacker` and `psm`. The first RCH content-receipt
attempt separately rejected the existing `.doctor/latest` symlink; retrying the
normal remote lane reached Cargo and confirmed the lock failure. Do not relax
`--locked` or count either failure as a product-test result.

A peer then repaired the working lock with stacker 0.1.25 and psm 0.1.32.
The audit detected that change and launched a fresh locked conformance run on
RCH worker `hz4`; it passed dependency resolution and started compiling at
2026-09-04T22:26:03Z. Local HEAD had advanced to metadata commit
`1449aa98cfebd7d9854f6ccc280fe7d78ee81941`, with peer source edits still present.
This is a working-tree run, not clean-commit certification. It finished at
2026-09-04T22:31:16Z with exit 0: 71 passed, 0 failed, 0 ignored, 0 filtered;
test execution took 0.43 seconds after 5m11s compilation. All 71 named test
verdicts were independently attributed despite interleaved logs. The suite
also emitted 76 `drop_close` warnings about missing awaited close, so it does
not prove region quiescence or complete transactional cleanup. That residual
was added to existing async-test migration owner `bd-ybde3`. Workspace-wide
check/clippy/fmt, full conformance and concurrency certification were not run
by this assessment. No engine code was changed by this assessment.

Shipped behavior was tested separately using the official Darwin arm64
**v0.3.16** asset, published 2026-09-04, whose release manifest names source
`90d340d9de1d0121b8715096166abff5d2c6d58a`. The archive SHA-256 matched the
GitHub asset digest
`0fb98eee3a828a270f222611537bb1b6b63144a1b0629efbc773451627efc8c1`.
This checks archive integrity, not the minisign signature. The diagnostic
oracle was Apple's SQLite **3.51.0**, not the canonical parity target 3.52.0;
these probes are not a strict conformance certificate.

- Passed on the released binary: basic CRUD, joins/CTEs/windows, savepoints,
  JSON extraction/table iteration, FTS5 MATCH, R-tree, STRICT integer coercion,
  and real `defer_foreign_keys` behavior. Ordinary tables, FTS5, and UTF-16LE
  text reopened successfully. Stock SQLite read the files and returned
  `integrity_check=ok`.
- Four overlapping CLI processes each committed ten inserts to a disjoint
  table. All forty rows and sums were correct, and stock integrity checking
  passed. Process lifetimes overlapping does **not** prove transaction overlap,
  SSI correctness, many-writer scaling, fairness, or crash safety.
- Reproduced **GH407 / bd-0pkki**: an outer `COUNT(*)` over an `IN` subquery
  containing `GROUP BY ... HAVING count(DISTINCT ...)` returned `NULL` where
  stock returned `1`, both with successful exits. This is a silent wrong result.
- `PRAGMA key` accepted a key, but the file retained the ordinary SQLite header
  and stock SQLite read the plaintext without a key. Encryption is not wired.
- FTS3 and the Geopoly virtual table explicitly failed as unimplemented.
  File-backed historical SQL failed with a missing-snapshot error.

Probe inputs, JSON outcomes, release metadata, hashes, and complete failed
build logs are retained at
`/tmp/frankensqlite-reality-20260904-wpCKDs`. That is a local audit bundle,
not a permanent public artifact. The Beads contain the important reproductions
and acceptance conditions so implementation does not depend on that directory.

### Document authority and intake

AGENTS.md (975 lines) and README.md (3,020 lines) were read completely. The
parallel source-investigation lanes also completed the canonical comprehensive
spec (18,208 lines), its CODEX companion (2,230), both identical spec-difference
documents, all seventeen other planning documents (8,878), all 28 design
documents, both ADRs, concurrency/invariant/recovery contracts, relevant crate
READMEs and proof packs, FTS5 architecture and proof contracts, and worker/SDK
documentation. The release architecture and connection-decomposition plans
were read separately. Historical assurance essays were examined as analysis,
not current test receipts.

The performance negative ledger received its full 636-heading inventory plus
the complete relevant entries; its entire 22,245-line historical body was not
read. This assessment ran no optimization experiment and claims no new
performance measurement. The source investigation traced each goal's runtime
seam; it was not an exhaustive line-by-line audit of all Rust source.

The documents disagree on important requirements. These are defects to repair
in their existing sources, not permission to shrink the goal:

1. Canonical spec §2.4 still prescribes serialized default BEGIN, directly
   violating AGENTS and both live `concurrent_mode_default = true` constructors.
   Preserve concurrent defaults; correct the stale specification.
2. Commit visibility must use committed `CommitSeq`, with a retained floor
   version for old snapshots. Older TxnId/in-flight algorithms are historical.
   Resolve the spec's incompatible page-witness rules before implementing them.
3. RaptorQ's probabilistic decoding cannot support “any K symbols always
   reconstruct.” State rank-failure/slack and corruption-model assumptions.
   TLA skeleton invariants equal to TRUE are not whole-engine checked proofs.
4. “Wait-free modulo RwLock” and instruction-count-derived nanosecond worst-case
   waits are not scheduler-independent progress proofs. A queue model defining
   `L=min(C, lambda*W)` cannot trigger on `L>C`. Repair the actual mathematics.
5. Process death, power loss, unsynced append failure, and durable-but-unpublished
   commits have different outcomes. An un-fsynced write need not disappear on
   process reopen; a durable commit must not be called rolled back just because
   its notification was lost.
6. README's synchronous examples, unavailable `defer_foreign_keys` claim,
   universal aligned/no-copy page claims, and channel-coordinator description
   conflict with current code. The C example confuses ROW (100) and DONE (101).
7. Actions is disabled, verified live on 2026-09-04. Owner decision `bd-0p0sp`
   keeps it off and uses DSR. Workflow membership is not an executed gate;
   several old plans still require auto-publish or merge protection by Actions.

### Vision checklist and gap coverage

`PARTIAL` means some real implementation; `UNPROVEN` means the stated guarantee
has not been demonstrated on the audited source; `INTEGRATION GAP` means useful
components exist without the promised live database path. A passing shipped
smoke is explicitly narrower than full acceptance. Closed primitive work is
retained as useful evidence and is not counted as a completed product feature.

| # | Concrete promised user outcome | Current reality | Existing owner / missing seam |
|---|---|---|---|
| V01 | Ordinary SQL through Rust and CLI | Real; released smoke and 71 working-tree core SQL oracle tests pass; lifecycle warnings remain | `bd-1dp9`, `bd-2yqp6`, `bd-ybde3`; complete reproducibility checks remain |
| V02 | Full SQLite semantic parity | PARTIAL; GH407 wrong result, trigger limits, encoding/collation and WITHOUT ROWID residuals | `bd-0pkki`, `bd-3lj3`, `bd-nc5hv`, `bd-yqjjx` |
| V03 | Concurrent writers enabled by default | Implemented in both constructors and harness defaults; preserve as an invariant | Existing MVCC/concurrency owners; never introduce global write serialization |
| V04 | Page-level conflict handling with serializability and crash safety | Real live FCW/SSI and page ownership; unresolved allocator/orphan/multi-page frontiers | `bd-ioq6x`, `bd-i09t3`, `bd-filebacked-mvcc-planning-frontier-zvwzb`, existing keeper owners |
| V05 | Concurrency evidence measures actual concurrent storage execution | Two named canonical suites run FrankenSQLite sequentially in memory | New selector/observed-overlap keeper under existing certification work |
| V06 | High throughput and bounded tail latency from many writers | UNPROVEN at this source; physical commit awaits under registry guard | `bd-i0tn6`, `bd-1b7j0.1`, `bd-uh1fv`, `bd-kjw76`; profile before changing safe publication |
| V07 | Cross-process MVCC/SSI/GC authority | PARTIAL; live process-local registry plus WAL/lock/certificate mechanisms | `bd-zywqc.20`, `bd-2385c`, `bd-1goc2` |
| V08 | Stock-compatible durable files on supported OSes | Basic macOS reopen works; Windows lock plane real, shared-content mapping still heap-backed | Existing Windows lock receipt plus missing GH395 content-mapping owner |
| V09 | Cross-database ATTACH transactions atomic through crashes | In-process transaction handling exists; crash window remains | `bd-attached-multidb-crash-atomicity-mhbf1` |
| V10 | Structured async work and bounded cancellation | Async public path real; sync/truncate still blocking and coordinator task only awaits shutdown | `bd-2jpu6`, `bd-28z4i.1`, `bd-1b7j0.1`, `bd-33igf` |
| V11 | Effective planner and bounded storage execution | Single-table planner genuinely wired; skip-scan and interpreter/fallback retirement incomplete | `bd-nax2y`, `bd-1dp9.6.7.3/.5/.6` |
| V12 | Complete useful extensions | JSON/FTS5/Rtree real; FTS3, Geopoly vtab, automatic Session integration incomplete | `bd-26rjq`, `bd-9u4zp`; keep feature denominator intact |
| V13 | FTS5 works on large consumer corpora with bounded memory | Lazy MATCH, precomputed ranked scores and shadow persistence are real; full scans/mutations retain promotion paths; complete large-corpus acceptance remains open | `bd-fts5-lazy-shadow-reads-itcc4.5/.6`, `bd-2nzo8.5.3` |
| V14 | PRAGMA resource controls change real engine behavior | cache_size/mmap_size/temp_store/threads stored but inert | `bd-dwjnq`; split concrete resources and prove effects |
| V15 | Native ECS database through public SQL | INTEGRATION GAP; capsule/record/codec machinery exists, public pager remains compatibility path | `bd-3mgq5` needs granular runtime children |
| V16 | Native crash-durable two-fsync commit and recoverable indexes | `native_commit` toggles booleans, accumulates markers; no actual fsync and SSI revalidation skipped | Reuse closed `bd-15jh` primitives; new durable integration and crash keepers |
| V17 | Durable SSI witnesses and independently replayable commit proofs | Object/model machinery exists; no demonstrated live durable witness plane in both modes | Reuse `bd-3t3.9`, `bd-1if1`; missing production bridge |
| V18 | Ordinary database self-heals using RaptorQ | Optional FEC hooks/components exist; ordinary Connection adapter starts without hook | `bd-ewwia`, `bd-d1tdm`, native integration; require genuine corruption recovery |
| V19 | Authenticated, encrypted pages and durable key rotation | Crypto modules exist; released PRAGMA key silently leaves plaintext | `bd-1vwiy`; real compat/native paths and wrong-key/restart tests |
| V20 | Historical SQL survives reopen, DDL, compaction and retention | History infrastructure exists; file-backed SQL probe fails | `bd-cd7jt`, `bd-acg74`, `bd-yaomh.*`, `bd-1mt2x` |
| V21 | Native replication, quorum durability and snapshot catch-up | Closed transport/model components; missing full source-SQL to durable follower SQL path | Closed `bd-1hi.19`/`bd-2kc4`; new live integration children |
| V22 | Real tiered storage with safe local reclamation | Closed model components; no proven production upload/receipt/evict/refill path | Closed `bd-1hi.29`/`bd-2d3i.3`; `bd-28z4i.6.1` only partial coverage |
| V23 | Durable epochs, authenticated bootstrap and retention-safe native compaction | Component state machines exist, real publication/restart obligations unproved | Reuse epoch/compaction machinery; new native integration children |
| V24 | First-class SQL queues, leases, worker ranges and honest diagnostics | Closed track uses ordinary test-created tables and seeded diagnostic strings | Closed `bd-agent-swarm-coordination-transparency-8jr6u`; missing production registration/storage and telemetry |
| V25 | SLO policy controls real execution safely | Closed pure evaluator/report; Production source and actuator remain future | Closed `bd-swarm-slo-resource-governor-qb256`; new sampler/actuator seams, reuse telemetry/composition owners |
| V26 | Browser persistence, workers, SDK ownership and lifecycle | Promise/worker/memory path real; OPFS/IDB not implemented; transaction/dispose state defects | Existing WASM epics; refine `bd-3mwjr`, `bd-3r8ay`, `bd-odjvh` |
| V27 | Consumable C/Rust interfaces and examples | Simple C facade real; step eagerly materializes rows; Rust/C README examples broken | Simple-use C acceptance was valid; new executable-example keeper, review `bd-2jpu6.6` against async architecture |
| V28 | Honest release and parity certification | DSR release exists; Actions off; one locked SQL target passes, full exact-release proof remains open | `bd-1dp9.9.8`, `bd-zywqc.9`, `bd-wwqen.8`, DSR canary owner |
| V29 | Byte-bounded memory, snapshot age, and mathematically justified progress | PARTIAL/UNPROVEN across live subsystems; stale proof claims cannot certify budgets | Existing trigger/resource work; verify complete live budget coverage and repair proofs |
| V30 | Physical multi-WAL shards with atomic cross-shard decisions | Parallel buffer/segment machinery exists; ordinary adapter still has one WAL path | Current parallel-WAL owners plus staged `bd-6hdwo.23/.24` |
| V31 | Durable consensus with explicit linearizable reads | No production election/log-agreement/read-consistency protocol found | Staged `bd-6hdwo.25/.26`, after real replication/snapshots |
| V32 | GPU acceleration of real bulk RaptorQ work | No GPU provider found; CPU codec is real | Staged `bd-6hdwo.27/.28`, measured hardware admission and native snapshot consumer |
| V33 | PMEM-native durability without ordinary WAL | No PMEM VFS/persistence-domain path found | Staged `bd-6hdwo.29/.30`; actual hardware proof required |
| V34 | Public vectorized analytical SQL and parallel workers | Operator modules real but not live SQL dispatch; batch MakeRecord is a real narrower optimization | Refined `bd-b434d`, companion `bd-6hdwo.33` |
| V35 | Persistent automatically materialized compressed column groups | In-memory cracking/batches exist, persistent dual-store integration absent | Staged `bd-6hdwo.31/.32` |

The starting Beads snapshot contained **3,851** issues: 3,392 closed, 380 open,
62 in progress, 2 explicitly blocked, 11 deferred, and 4 batch-pending.
Derived blocked-by-dependency counts overlap those statuses. The closed share
is not a percentage of product completion.

Implementing every previously open/in-progress Bead would not, by itself,
close the entire vision. Major SQL/browser/performance work is already covered,
but several live-integration requirements are represented only by closed
component tasks. Native work has coarse coverage without sufficient executable
decomposition. Some open acceptance criteria are stale or permit simulated
evidence, and an epic was incorrectly a blocking prerequisite of its own
leaves. Refining that graph is part of this assessment, not an excuse to
replace the backlog or reopen every historical component.

### Bridge plan: deliver user-visible capabilities with separate proof

**First complete a trustworthy execution baseline.** The peer lock repair and
71-test SQL run resolve the initial dependency blockage. Retain that locked
source baseline and complete required workspace check/clippy/fmt and the
remaining reproducibility checks through the approved Cargo route.
Keep the failing GH407 SQL in its existing owner. Bind canonical concurrency
selectors to actual file-backed overlap and reject falsely labeled sequential
receipts. Correct authority contradictions and execute consumer examples.

**Stabilize compatibility correctness before performance surgery.** Existing
P0 allocator, orphaned-page, multi-page update, busy-recovery and attached-DB
owners retain their scopes. `bd-9inpb` is closed; its successful allocator
repair does not close `bd-ioq6x`. Finish the live cross-process authority and
Windows content mapping with real stock interoperability. Channel unification
and moving physical I/O out of the registry must preserve allocation ownership,
durable sequence reservation, publication order, cancellation and retry safety.
Do not shorten the lock by dropping its current correctness protection.

**Complete SQL and resource behavior in existing tracks.** Retire specific
fallbacks only after their oracle coverage exists; preserve the real planner
integration already landed. Extend FTS5 acceptance to ranked/snippet queries,
small writes, rollback and reopen on the actual large corpus, measuring RSS and
hydration. Wire resource PRAGMAs to real budgets. Finish heap trigger frames,
extension functionality, browser storage and SDK transaction/lifecycle rules.
Do not use nominal API presence, fake workers, or quick small-corpus MATCH as
proof of those goals.

**Build native mode as a vertical database path.** Reuse existing codecs and
models, then add: durable authenticated object-store bootstrap; real two-fsync
commit/recovery; a SQL pager that persists schema/pages/indexes; durable SSI
witnesses and replayable proofs in both modes; streaming multi-block snapshots;
retention-safe compaction; epoch/key transitions; genuine follower apply and
quorum receipts; and real remote tier upload/refill/eviction. Each implementation
has a separate test Bead. Encryption and historical SQL keep their canonical
owners and gain mode-specific runtime acceptance. Compatibility stays available
and concurrent writers stay enabled by default in both modes.

**Finish closed features at their missing boundaries.** SQL coordination must
register real queue/lease/range surfaces on a fresh Connection without test
CREATE TABLE substitutes. Diagnostics must come from executed statements and
actual conflicts/fallbacks. The SLO governor must first receive real shadow
signals, then act at bounded cancel-aware admission/helper/checkpoint seams,
with a verified kill switch. Reuse the evaluator and contracts; do not build
another report/schema framework in place of the missing engine integration.

**Qualify the exact release through DSR/local/RCH execution.** Run semantic,
concurrency, crash, corruption and resource lanes separately; bind every result
to revision, dirty-source manifest, platform, toolchain, feature set, command,
profile, seed, oracle version, outcomes and artifact hashes. A skipped build,
zero tests, unsupported mode, both-engines-error result or model-only test must
not become a pass. Preserve the full canonical feature denominator. Performance
claims require the same-source representative matrix, correct release-perf and
portable-versus-native provenance, quiet-host authorization where needed, and
the negative-results ledger before experimentation.

### Shared implementation and test contract

Every new implementation Bead states its runtime seam, prerequisite capability,
error/cancellation behavior and observable user outcome. Every companion test
Bead covers positive, boundary, failure and adversarial cases, including a
negative control that fails when the intended path is bypassed. Storage tests
use actual public Connection, pager and WAL/native files; process-kill tests
use sacrificial test-owned database copies. No user or peer files may be deleted.

Use existing crate test directories and runner infrastructure, never inert
workspace-root tests. For relevant `bd-zywqc` fixes, enumerate all nine taxonomy
categories or a permitted explicit exemption. Log with the canonical E2E schema
(`run_id`, UTC timestamp, phase, event_type, scenario/seed and context paths),
adding transaction/process/connection IDs, mode, observed overlap, commit and
durability boundaries where applicable. Never log keys or plaintext secrets.
Each closure names commands, revision, platform, actual test records, exit
codes, first divergence and reproducible artifacts. Actions stays off.

### Iteration record

**Ambition 1 — replace native feature labels with a durable database sequence.**
The initial bridge was too coarse about native storage. The following bounded
capabilities preserve all native promises and make their prerequisites explicit.
Every row receives a separate implementation and companion proof Bead; existing
encryption/history owners retain their identities.

| Node | Runtime deliverable | Prerequisite capabilities | Distinguishing acceptance |
|---|---|---|---|
| N0 | Correct snapshot ESI, genuine repair decoding, fail-closed codec errors | Existing codec | Permanently erase source ESI 0; reconstruct exact bytes from real repair symbols; no success-seed search |
| N1 | Durable SymbolStore and authenticated native root bootstrap | Existing envelopes/logs | Actual native files reopen in another process; torn roots and wrong identities fail closed |
| N4 | Durable witnesses and replayable SSI proof, both modes | N1 and live SSI | Recompute write-skew/phantom verdict from persisted evidence after process restart |
| N2 | Real capsule/fsync1/marker/fsync2/publication/ACK | N1, N4 | Kill at every boundary; every acknowledged transaction survives; no phantom commit |
| N3 | Public native SQL pager, schema, version and index storage | N2 | CRUD/DDL/index/transaction oracle after reopen; repair/rebuild indexes from committed history |
| N5 | Consistent resumable multi-block checkpoint/snapshot | N0, N3, N4 | Transfer during writes with loss/reordering; second database agrees at one committed boundary |
| N6 | Durable native compaction and retention | N3, N4, N5 | Cross-process old snapshots stay readable; kill/cancel every publish phase; measure real reclaimed bytes |
| N7 | Authenticated epoch/policy rotation | N1, N2; native SQL for final keeper | Reject forged/future epochs and old-policy new publication; retain authenticated historical epochs |
| N8 | Real follower apply, transport and durable remote quorum | N0, N3, N4, N5, N7 and durable object receipts | Follower SQL survives restart; pre-fsync ACK cannot count; duplicate/unauthorized identities cannot satisfy quorum |
| N9 | Remote tier upload, verified receipt, safe eviction and refill | N6, N7; shared durable receipt contract | Interrupted upload retains local safety; historical reads refill real remote bytes after restart |
| N10 | Real page encryption and key rotation | Compat path independent; native N3/N7 | Missing/wrong key fails after reopen; ciphertext repair and crash-safe KEK rewrap of the stable DEK |
| N11 | Historical schema/page/index SQL | Native N3/N6; existing compatibility history path | DDL/drop/index changes, timestamp edges and retention races resolve to historical contents |
| N12 | Same public SQL corpus in actual compat and native modes | N3 | A native label over memory/compat storage is rejected; results remain separated by mode |

This decomposition exposed concrete defects before any network integration:
`snapshot_shipping` passes `isi-k` to the locked asupersync codec that requires
ESI >= K; both receive paths currently reconstruct only when all source symbols
arrive; encoding failure and WASM paths can emit deterministic fake repair
packets. Existing tests can call a run repaired merely because a repair packet
was seen before every source packet eventually arrived. These are source
deductions, not executed reproductions. N0 must fix the real codec call and
decoder integration, with permanent erasure tests, before N5/N8 can qualify.

N4 precedes N2: witness persistence integrates with the existing live SSI seam,
so proof publication does not create a circular native-commit dependency.
Existing component implementations and closure history remain credited where
supported. Each original acceptance contract is assessed separately; closed
status alone does not establish runtime integration.

**Ambition 2 — test the consumer operation that defeats the abstraction.**
The first native pass still allowed a component to report success while the
user operation failed. Add these concrete adversarial acceptance boundaries:

- SDK callback transaction ownership: pause a callback after writing A, issue
  unrelated database write B, then roll back A. B must be explicitly refused or
  execute outside A; a successful B must not disappear. Escaped transaction
  handles reject after completion. Preserve callback errors if rollback fails.
- SDK disposal: every in-flight request settles exactly once on close/crash,
  later database and prepared-handle requests fail promptly, and repeated close
  has a defined outcome. Current `pending.clear()` can abandon promises.
- FTS5: cold-open a large index, run MATCH with BM25/snippet, make a small write,
  roll it back, and reopen. Record hydrated rows and peak RSS throughout, not
  just lazy-open or small MATCH success. Preserve the already-wired lazy
  precomputed score path and existing real-corpus owners; mutation/full-scan
  promotion and full-sequence acceptance remain distinct from ranked reads.
- Encryption: split compatibility and native implementation prerequisites so
  a usable compatibility encryption path is not blocked on the whole native
  architecture. Missing-key reopen, authenticated metadata, nonce uniqueness,
  key rotation and ciphertext repair are independent required outcomes.
- Native history: bind historical schema, roots and indexes together. Test
  DROP/ALTER/index changes between snapshots, not only updates in one schema.
  Retained history must survive compaction and remote refill; expired history
  must fail explicitly rather than silently returning current rows.
- Replication: permanently remove source symbols, use fixed loss schedules,
  and require durable follower SQL after restart. Seeing a repair packet or
  counting caller-provided store IDs cannot prove decoding or remote durability.
- SLO enforcement: disconnect the actuator while leaving the evaluator/report
  intact; the enforcement test must fail. Control actions must preserve SQL
  correctness, bounded cleanup and concurrent defaults under composition.
- A complete release run must actually execute every selected target. Bind
  compiler/test outcomes and mode identities, reject zero-test/skip/paired-error
  shortcuts, and retain the full feature denominator. Add these requirements
  to existing certification/orchestrator owners instead of a new framework.

**Ambition 3 — use mathematical structure to reduce uncertainty and work.**
Additional sophistication is useful only if it improves an actual acceptance
decision. Reuse existing mechanisms with these operational proof obligations:

1. **Conflict histories and partial-order exploration.** Trace real read/write,
   validation, durable publication and cancellation events; construct the
   dependency graph and check forbidden cycles against recorded SQL outcomes.
   Feed the same live seams into existing LabRuntime/DPOR work. Explore
   independent-event equivalence classes instead of multiplying arbitrary
   thread schedules. The independence relation itself needs counterexamples
   involving allocation, page reuse, schema changes and witness retention.
   A scheduler model or a TLA skeleton is explicitly narrower than this proof.
2. **Durability as a state machine with a recoverable decision.** Define the
   linearization and durable-decision points, enumerate crash/cancel cuts,
   and require replay to reach the same terminal result. A lost ACK is an
   uncertain completion requiring idempotent reconciliation, not automatic
   rollback. Apply this to attached databases, native commit, key rotation,
   compaction and remote receipts. Do not confuse process death with power loss.
3. **Byte conservation and bounded retention.** Every variable subsystem must
   identify who reserves bytes, who releases them, and what happens at a limit.
   Cover pages/deltas, writes, witnesses, pins, indexes, symbols, sort/aggregate
   state, trigger frames, request queues and buffers. Counters cannot be mere
   reported estimates while allocations grow unbounded. Enforce live snapshot
   age with the caller's monotonic budget and typed error; the standalone
   TransactionManager's timeout test does not prove Connection enforcement.
4. **Conditional performance models, measured on their assumptions.** Separate
   offered load, admitted load, service time and queue depth; avoid a clamped
   variable that makes overload detection impossible. Tail-latency claims need
   measured arrival/service distributions and explicit scheduler assumptions.
   Existing e-process/conformal machinery may monitor or prioritize evidence;
   it cannot guarantee every safety predicate or predict an alarm before loss.
5. **Decode and remote-durability uncertainty.** Include rank deficiency,
   correlated losses, authentication failures, block identity and distinct
   durable stores. Measure actual decoder rank/contribution, retain sufficient
   local data until authenticated durable receipts meet policy, and fail closed
   when assumptions cannot be established. No unconditional “any K” theorem.
6. **Preserve distant goals without letting them hide current blockers.** The
   §21 WAL-multiplexing, consensus, GPU, PMEM, vector execution and column-store
   horizons remain explicit targets. Closed future-work compliance reports do
   not implement them. Map them to existing runtime owners or staged follow-up
   tasks with admission evidence, dependencies and honest platform boundaries.
   They do not block compatibility correctness or justify hardware/fleet work
   without its required authorization.

These refinements are acceptance and implementation requirements, not fresh
claims of mathematical verification or measured speed. The resulting Beads
must preserve the actual user goals even when a proposed mechanism fails its
correctness or keep gate.

**Refinement 1 — lifecycle, semantic prerequisites and honest terminal scope.**
Reviewed every newly created Bead and the modified existing SQL/SDK/FTS/native
contracts. Converted implementation/test pairs to co-ready related work with
their actual shared prerequisites; implementation closure requires the
independent keeper, while the keeper can run against code still in progress.
This removes a lifecycle deadlock that an acyclic graph alone did not detect.
Populated structured acceptance criteria, corrected native/vector/SDK umbrella
blocking edges, and tailored pure-doc/lock checks to avoid artificial tests.

Native bootstrap proof now starts with compatibility SQL and actual durable
witness-store operations, then requires full native SQL replay downstream.
Added explicit protection of unpublished writer objects during compaction,
directory-sync crash cuts, progressive read-only snapshots, real page/capsule
corruption recovery, retained historical epochs and complete encrypted-copy
coverage. Split pre-publication object durability receipts from post-marker
follower apply (`bd-3mgq5.23/.24`), avoiding a quorum/publication deadlock.
The later combined keeper (`bd-3mgq5.25`) proves history, encryption, compaction
and remote refill together. A focused SDK keeper (`bd-6hdwo.34`) can run without
waiting for unrelated streaming/pooling work. FTS/resource acceptance now
addresses shared-cache arbitration, realistic posting work, isolated corpus
mutation and resource-policy transitions. Distant PMEM/column-store milestones
cannot close before their full promised behavior is delivered.

**Refinement 2 — eliminate proof prerequisites that depend on their consumers.**
Read the complete storage/native/resource contracts again and validated the
full typed graph plus conceptual implementation-to-companion closure edges.
Snapshot foundations now prove real durable pin/resume behavior; the later
compactor and combined keeper prove transfer during compaction. Receipt
foundations prove actual durable objects and local publication admission;
downstream replication proves distinct follower-apply ACK and SQL. This removes
two semantic cycles without reversing the correct capability dependencies.
Completed missing descriptions/structured criteria, linked canonical owners,
and separated SDK lifecycle/transaction subtargets so the base SDK can unblock
its transaction extension. Actual `br` validation found no missing references
or augmented pair-closure cycles. `bv`'s cycle computation is skipped at this
graph size, so its generic DAG advisory is not accepted as proof.

**Refinement 3 — specify what survives remote failure and keep mode proofs separate.**
Reviewed all native/encryption/history/horizon contracts again. Durable-object
receipts now include a retention obligation across remote restart/compaction;
they cannot merely attest that bytes existed in the past. Full quorum
transaction success additionally requires recoverable authenticated remote
commit-decision evidence before the client ACK, while follower application
remains a separate state. This does not silently introduce a consensus promise.
The local historical-SQL pair now explicitly delegates remote composition to
the later combined keeper. Added `bd-1vwiy.5` for compatibility-mode encryption,
history, checkpoint and retention: native-mode evidence cannot cover it.
Updated the existing history matrix's inert test-path/Actions assumptions and
kept ciphertext randomization separate from canonical page comparison.

This pass also refreshed the changing source evidence: the peer lock repair
enabled the 71/0 RCH SQL result, and the observed missing-close warnings became
an explicit existing-owner task rather than an unqualified lifecycle pass.

**Refinement 4 — make pressure behavior achievable and credit landed FTS work.**
The retention reaper (`bd-vhytr`) must preserve pins and promised history even
when unrelated allocations or fully pinned history make the free-space target
unreachable. Its acceptance now requires bounded reclamation and explicit
pressure/admission outcomes, with deterministic quota injection and separate
eligible/pinned/reclaimed byte evidence. It no longer requires filling the
host filesystem or achieving an impossible unconditional free-space result.

FTS lazy `.5` now independently runs the captured real corpus through public
Connection; downstream `.6` adds actual cass integration without a closure
loop. A source freshness check corrected the initial scoring diagnosis:
`build_fts5_aux_context_for_source` already uses `lazy_auxiliary_score_snapshot`
and `Fts5PrecomputedScores`, while snippet/highlight use projected text and
query terms. This is real implemented work. Conditional full scans/mutations
and maintenance still retain promotion paths. Matched-row/posting maps and
materialized result vectors also require measured bounds on huge hit sets,
including small LIMIT queries. The revised matrix and existing memory/test
owners preserve that distinction; no fresh FTS performance claim is made.

**Refinement 5 — complete the remaining self-contained parent contracts.**
The full 100-Bead review found three existing rows without a description or
structured acceptance. Their underlying outcomes were present in older
comments, but the SDK scaffold also still accepted an inactive CI build.
Revised `bd-3qdw1` around the existing package, actual ESM/CJS/declaration/worker
artifacts and executed consumer resolution. Added explicit GH407 regression
acceptance to `bd-0pkki` and full mode/composition/parity closure to `bd-1sf8n`.
All original outcomes remain. Storage/native/resource review found no further
capability-ordering or proof-ownership changes. Since this round did find
changes, the review continued through a further convergence confirmation.

**Refinement 6 — converged with no further Bead changes.**
Rechecked the final contracts, vision coverage, implementation/test lifecycle,
full dependency data and source-versus-release evidence. Independent reviews
confirmed the storage/native/resource and SQL/SDK/FTS contracts, including the
three last rewrites. No further actionable contradiction, omitted goal or
closure cycle was found in the reviewed scope. This completes the three
ambition passes and six refinement passes; the extra pass was necessary
because the fifth still found changes.

### Implementation handoff and validation

The campaign is `bd-6hdwo`. It adds **75 Beads**: 35 implementation/test pairs,
four additional independent test tasks, and the campaign epic. **39** of the
new Beads are companion tests. **25 existing Beads** were refined, including
canonical owners, dependencies and acceptance contracts. No implementation
Bead was closed by this assessment.

Every one of the 35 extracted vision goals now maps to existing, refined or
new implementation/proof owners. This closes the identified planning coverage
gaps, not the implementation gaps. Completing the old backlog alone would
have missed those integration and proof obligations. Completing the revised
contracts supplies a concrete route to the documented vision; execution must
still demonstrate the promised outcomes, and new findings remain possible.

| Workstream | Concrete owners and proof tasks |
|---|---|
| Locked baseline, authority, examples and observed concurrency | `bd-6hdwo.1` through `.8` |
| Windows shared WAL contents | `bd-6hdwo.9/.10` |
| SQL queues/leases/ranges, execution diagnostics, SLO sampling and control | `bd-6hdwo.11` through `.18` |
| Live snapshot lifetime and complete byte accounting | `bd-6hdwo.19` through `.22` |
| Native codecs, store, witnesses, commit, SQL, snapshots, compaction, epochs, replication, remote tier and dual-mode parity | `bd-3mgq5.1` through `.22` |
| Durable object receipts and combined native history/encryption/remote proof | `bd-3mgq5.23` through `.25` |
| Real cache, mmap, temp-store and auxiliary-thread controls | `bd-dwjnq.1` through `.8` |
| Compatibility/native encryption and independent compatibility history composition | `bd-1vwiy.1` through `.5` |
| Local native historical SQL | `bd-1mt2x.1/.2` |
| Physical WAL multiplexing, consensus, GPU, PMEM and persistent column groups | `bd-6hdwo.23` through `.32` |
| Public vector execution and focused real-worker SDK proof | `bd-6hdwo.33/.34`, with existing `bd-b434d`, `bd-3r8ay`, `bd-3mwjr` and `bd-odjvh` |
| Full FTS consumer behavior and memory | Existing `bd-fts5-lazy-shadow-reads-itcc4.5/.6` and `bd-2nzo8.5.3` |

Final tracker validation covered **all 3,926 issues**, with no missing
references, blocking cycles, hierarchy cycles or cycles after adding the 35
conceptual implementation-to-test closure requirements. All 100 campaign and
refined rows have descriptions and structured acceptance; every new pair has
its related companion and shared external prerequisites. `br sync --status`
reported healthy, zero dirty rows and no DB/JSONL coverage drift.

The required final `bv --robot-triage` completed at 2026-09-04T22:57:02Z.
Its reader included 3,455 issues and omitted 471 older issues with unsupported
types/statuses; every new campaign issue was included. The omissions include
seven open issues, so `bv` counts and generic rankings are advisory. Its large
graph cycle computation is skipped; the full-data checks above supply that
proof. Do not interpret its ranking of a broad WASM epic as a low-effort
implementation recommendation or derive a release ETA from the partial graph.

The useful next work is the existing correctness frontier and GH407, alongside
`bd-6hdwo.7/.8` for genuine file-backed concurrency evidence and the remaining
baseline verification in `.1/.2`. Exact reservations and current ready/status
checks still govern ownership. Independent source-ready work includes authority
repair, Windows contents, real resource controls and the native codec/store
foundations. Later native and hardware horizons retain their explicit
prerequisites and platform authorization boundaries.

`git diff --check` passed. UBS exited 0 on the three documentation/Beads files
but reported no recognized source language; that is a non-applicable source
scan, not an engine quality certificate. The historical assessment body is
byte-for-byte preserved. Detailed tracker, release and RCH evidence remains in
the local audit bundle named above; durable reproductions and acceptance are
embedded in the relevant Beads.

### Historical assessment below

The remainder preserves the earlier performance investigation and rejected
experiments. Its references to “current,” active blockers, and source state
describe its original March-era context, not the September assessment above.

---

This document is a self-contained handoff for external review. It summarizes what FrankenSQLite is trying to do, where the largest performance gaps versus stock SQLite remain, what has already been tried, what worked, what failed, and what looks most promising next.

## Direct Answers Up Front

- Yes, the recent structural preclaim experiment has now been manually reverted from the working tree. The failed benchmark artifacts remain useful historical evidence, but they no longer describe the current code state.
- The benchmark evidence says the structural preclaim idea was a **bad idea** in the forms tried so far. It made the key `commutative_inserts_disjoint_keys / frankensqlite / c8` row much worse, not better.
- I no longer have high confidence in the "acquire shared structural pages earlier" intuition. The evidence now suggests the real issue is not simply *when* contention is detected, but the fact that the shared structural pages become a convoy point at all.
- The revert was done surgically rather than with a destructive git checkout, because the repo still has a dirty working tree with other agents' edits.
- MCP Agent Mail was unavailable during this revert session because the server kept timing out, so coordination could not be completed there even though that remains the intended workflow.

## What This Project Is

FrankenSQLite is an independent ground-up Rust reimplementation of SQLite. The core point of the project is not merely "SQLite in Rust." The core point is to preserve SQLite-like behavior and compatibility while removing SQLite's biggest concurrency bottleneck: the fact that stock SQLite effectively allows only one writer at a time.

At a high level, stock SQLite is a compact, highly optimized embedded SQL engine built around:

- SQL parsing and planning
- a bytecode virtual machine
- a pager and page cache
- SQLite-format B-tree pages for tables and indexes
- a WAL or rollback-journal persistence model

That design is extremely fast on the uncontended single-writer path. It is one of the most performance-tuned software systems in existence. The tradeoff is that write concurrency is intentionally limited. In normal WAL mode, one writer owns the write lock at a time, and everyone else either waits or retries.

FrankenSQLite keeps much of the same broad database shape:

- SQL text is still parsed and compiled into a VDBE-style execution path
- storage is still page-oriented
- tables and indexes are still represented through SQLite-style B-tree structures
- compatibility with ordinary SQLite database files remains a central current-runtime goal

The big difference is that FrankenSQLite tries to replace SQLite's serialized write regime with page-level MVCC so that multiple writers can make progress concurrently when they truly touch different pages.

## What FrankenSQLite Adds Beyond Stock SQLite

The primary new capabilities and design goals are:

### 1. Concurrent writers by default

In stock SQLite, one writer owns the write path. In FrankenSQLite, the design goal is that `BEGIN` effectively behaves like concurrent mode by default, so writers only conflict when they touch the same physical pages or trip serializability rules.

The purpose of this is straightforward:

- raise write throughput on multi-core machines
- avoid a global writer bottleneck
- let independent writers proceed without queueing behind one another

### 2. Serializable snapshot isolation for the concurrent path

The project does not want "faster but weaker" concurrency. The goal is still correct transactional behavior. So the concurrent path layers serializable/snapshot-style validation over page-level write ownership rather than simply letting conflicting writers race.

The purpose of this is:

- preserve correctness
- prevent subtle anomalies such as write skew
- give concurrent writers stronger semantics than "best effort parallelism"

### 3. A safe Rust engine core

The project is also a clean-room Rust engine effort, with most of the engine in safe Rust. That is important for maintainability and correctness, but it is not the benchmark target by itself. Safe Rust is not the reason to exist; concurrent-writer performance is.

### 4. A broader long-term architecture vision

The repo and README also describe larger ambitions such as self-healing durability and native storage modes. Those matter to the long-term project story, but they are not the main thing being benchmarked in the current SQLite-comparison matrix. The performance question in this report is mainly about the live compatibility/pager-backed runtime.

## What Is Actually Being Benchmarked Right Now

This matters because the report needs to be explicit about the current runtime shape rather than the aspirational architecture.

The current benchmark matrix is primarily exercising the live compatibility-oriented path:

- the SQL frontend
- the VDBE/compiler and execution machinery
- the pager-backed storage path
- the MVCC/write-coordination machinery
- the SQLite-style B-tree/table/index layer

In other words, the benchmark is not testing a hypothetical future native object store. It is testing the real current engine path that is supposed to compete with SQLite today.

That means the relevant questions are not abstract. They are:

- how expensive is the current write path versus SQLite's write path?
- how much extra coordination work is FrankenSQLite doing?
- when SQL operations look disjoint, are they actually disjoint in terms of physical pages and B-tree structure?
- how much baseline overhead has the Rust engine accumulated even before concurrency helps?

## Runtime Architecture Walkthrough For The Benchmarked Path

The most useful mental model for the current benchmarked runtime is a top-to-bottom walkthrough of the live path.

### 1. Connection / orchestration layer

This is the layer that owns:

- transaction mode decisions
- connection state
- schema/bootstrap handling
- statement dispatch
- the handoff into compilation and execution

At a high level, this layer decides whether a statement runs in the ordinary path, the concurrent path, or a compatibility/fallback-oriented path. It also owns enough transaction state that a bug here can either corrupt measurements or make the whole engine look slower than it really is. That is why the commit-planning regression fix mattered: it restored correctness, but it did not materially change the performance frontier.

### 2. SQL frontend

This layer turns SQL text into executable work:

- parse the SQL
- resolve names and tables/indexes
- decide execution shape
- prepare the execution program

The benchmark matrix especially exposes this layer in:

- all `c1` rows
- all `mixed_read_write` rows

If this layer is too expensive, even perfect storage concurrency cannot save the overall benchmark.

### 3. VDBE / execution engine

This is the bytecode-style execution core that steps through the compiled program, drives cursors, and issues reads/writes into the storage stack.

At a high level it is where:

- loops run
- rows are decoded
- expressions are evaluated
- storage cursors are advanced
- page writes are ultimately triggered

This layer sits at the boundary between "SQL engine cost" and "storage engine cost." In mixed workloads, it is one of the main places where broad baseline inefficiency can accumulate.

### 4. Cursor and B-tree layer

This is where logical table/index work becomes physical page work. It is responsible for:

- locating keys/rows in tree structure
- reading and writing cells
- handling leaf overflow
- choosing split/rebalance behavior
- updating parent/divider structure

This layer is central to the flagship failure because the benchmark may say "disjoint inserts," but the B-tree may still force those inserts through shared structural pages.

### 5. Pager / VFS / page-buffer layer

This layer manages:

- page fetch and page cache interaction
- reads from backing storage
- write staging and page normalization
- page buffer ownership and copying
- read/write calls into the underlying file abstraction

This layer is especially implicated by mixed workload profiles showing `IoUringFile::read`, `malloc`, and `memmove`. Even if MVCC were perfect, excessive cost here would still leave the engine trailing SQLite.

### 6. MVCC coordination layer

This is the project's core differentiator. It is responsible for:

- tracking staged page versions for the current transaction
- enforcing page ownership / conflict rules
- validating snapshot and commit sequence assumptions
- deciding whether a write can proceed
- restoring or cleaning up state on failed concurrent attempts

This is where the engine is trying to win against SQLite, but it is also where the worst hot-path costs are currently concentrated.

### 7. Allocation / metadata / commit-publication layer

This layer includes:

- allocator-visible page changes
- page-one/freelist effects
- pending commit page surface construction
- publication sequencing and commit-index updates

This is where independent logical work can become coupled again. Even if the main leaf writes are separate, shared allocator or publication surfaces can still turn the workload back into a choke point.

### 8. Benchmark harness layer

The matrix is not just a storage benchmark; it is a workload harness that:

- opens real databases
- drives the same kinds of operations repeatedly
- changes concurrency systematically
- records retries, aborts, and throughput

That is why the matrix is so valuable. It does not just say "the engine is slow." It helps identify whether the loss is:

- baseline and constant-factor
- retry-amplified
- structural
- fixture-shape-sensitive
- or all of the above

## High-Level Implementation Strategy

At a high level, FrankenSQLite tries to stay near SQLite's storage model while changing the write-concurrency model.

The current live design can be described this way:

- SQL is parsed, planned/compiled, and executed through the engine stack rather than delegated to SQLite.
- Storage is page-based, not row-MVCC-based.
- Writers stage page changes inside transaction-local structures.
- Concurrent writer coordination is done around physical pages, not whole connections or whole tables.
- Conflict detection, snapshot validation, and commit/publication machinery decide whether a transaction can publish its page updates.
- B-tree operations still perform structural work such as leaf splits, parent updates, and allocator interactions on SQLite-style pages.

This is the key design tension in the whole project:

- page-level MVCC is attractive because it keeps file-format and storage-model continuity with SQLite
- but page-level MVCC means physical shared pages become the real conflict surface
- so any shared metadata page, parent page, right-edge page, root page, or allocator page can destroy the "writers are independent" story even when the SQL statements look independent

That tension is at the center of the current performance disaster.

## Why This Architecture Can Beat SQLite In Principle

The optimistic case is real.

If two writers genuinely touch different pages, then FrankenSQLite should be able to let both proceed concurrently while stock SQLite serializes them through its single-writer regime. The `hot_page_contention` family shows that this is not just theoretical: on some high-concurrency rows, MVCC does approach or beat SQLite. (Correction, 2026-11-29, bd-5p6y2: those rows used a stock arm that slept 2-250 ms after every SQLITE_BUSY. Against stock configured with a writer mutex, MVCC is 0.06-0.11x stock at c8; see the 27-row matrix.)

So the concurrent-writer thesis is not imaginary. It is just not being realized broadly enough, and it is being crushed by other costs.

## Why This Same Architecture Can Also Lose Badly

FrankenSQLite is trying to buy concurrency by adding machinery that stock SQLite largely does not need on its uncontended path.

At a high level, that machinery includes:

- transaction-local staged page state
- page ownership/lock bookkeeping
- snapshot and serializability validation
- commit-index and publish coordination
- restore/rollback handling for failed concurrent writes
- extra logic around allocator/page-one and structural B-tree surfaces

That creates two broad ways to lose:

### 1. Baseline engine overhead

Even before concurrency matters, FrankenSQLite may simply do more work per operation than SQLite. That includes frontend work, page copying/staging, buffer normalization, bookkeeping, and extra storage-path logic.

If this overhead is too large, FrankenSQLite loses even at low concurrency and even in single-writer mode.

### 2. Conflict amplification

Even when SQL operations seem independent, the engine may force them to converge on shared physical structures:

- page 1
- allocator/freelist metadata
- shared parent/internal B-tree pages
- right-edge growth paths
- commit/publication bottlenecks

When that happens, the project does not just fail to beat SQLite. It can become much worse than its own single-writer mode, because it pays both the baseline overhead and the failed-concurrency overhead.

## Project Goal

FrankenSQLite exists to beat stock SQLite on concurrent writes by replacing SQLite's single-writer serialization with MVCC page-level versioning. The project goal is:

- Match or beat SQLite on normal workloads.
- Beat SQLite clearly on highly concurrent writes.
- Preserve correctness and SQLite-like semantics.

The central failure right now is that FrankenSQLite is still much slower than SQLite on most benchmark rows, and even the "disjoint concurrent inserts" showcase row remains unstable and generally behind.

## How The Project Design Relates To The Performance Gaps

The benchmark matrix makes much more sense once the above architecture is kept in mind.

### Why single-writer performance matters so much

FrankenSQLite is not only losing on MVCC rows. It is also losing badly in its own single-writer lane. That means a large part of the gap has nothing to do with successful or failed concurrent writers. It means the current engine stack is still doing too much work relative to SQLite's extremely optimized baseline.

### Why the "disjoint inserts" row is so revealing

`commutative_inserts_disjoint_keys` is supposed to showcase the value of page-level MVCC. If independent inserts still collide there, it means one of two things is happening:

- the engine's notion of "shared page" is much broader than the SQL workload suggests
- or the concurrent machinery is so expensive that even a partly-successful disjoint path still loses

In practice, the evidence says both are happening.

### Why "hot page contention" is not the whole story

`hot_page_contention` is the family where the concurrent-writer idea actually looks plausible. But even there, the gains only show up clearly at high concurrency, and the baseline still trails SQLite badly at low concurrency. So the project has not merely failed to fix one lock. It has accumulated a system-wide cost problem plus a structural-conflict problem.

### Why compatibility with SQLite pages cuts both ways

Staying close to SQLite's page/B-tree format is useful because it preserves compatibility and keeps the engine conceptually aligned with SQLite. But it also means the engine inherits real structural hot spots:

- parents must still be updated
- leaves still split
- allocator metadata still exists
- root/right-edge effects still exist

So if the implementation is not extremely careful, page-level MVCC ends up being "concurrent writers, except on all the pages that matter most during growth and balancing."

## Current Dirty Working Tree Reality

The repo is currently dirty in many files, including work by other agents. The most relevant files for the current performance discussion are:

- [balance.rs](/data/projects/frankensqlite/crates/fsqlite-btree/src/balance.rs)
- [cursor.rs](/data/projects/frankensqlite/crates/fsqlite-btree/src/cursor.rs)
- [engine.rs](/data/projects/frankensqlite/crates/fsqlite-vdbe/src/engine.rs)
- [connection.rs](/data/projects/frankensqlite/crates/fsqlite-core/src/connection.rs)

The current recent performance-related edits that are definitely mine are concentrated in:

- [balance.rs](/data/projects/frankensqlite/crates/fsqlite-btree/src/balance.rs)
- [engine.rs](/data/projects/frankensqlite/crates/fsqlite-vdbe/src/engine.rs)
- [connection.rs:8873](/data/projects/frankensqlite/crates/fsqlite-core/src/connection.rs:8873)
- [connection.rs:12952](/data/projects/frankensqlite/crates/fsqlite-core/src/connection.rs:12952)
- [connection.rs:13021](/data/projects/frankensqlite/crates/fsqlite-core/src/connection.rs:13021)
- [connection.rs:13248](/data/projects/frankensqlite/crates/fsqlite-core/src/connection.rs:13248)
- [connection.rs:13262](/data/projects/frankensqlite/crates/fsqlite-core/src/connection.rs:13262)

## Benchmark Facts That Matter

### Whole-suite baseline

The last completed whole-suite matrix before the recent structural-preclaim experiments is:

- [sqlite_plus_mvcc_nowarm_repeat1.jsonl](/data/projects/frankensqlite/artifacts/perf/20260313_canonical_baseline/sqlite_plus_mvcc_nowarm_repeat1.jsonl)
- [sqlite_plus_mvcc_nowarm_repeat1.md](/data/projects/frankensqlite/artifacts/perf/20260313_canonical_baseline/sqlite_plus_mvcc_nowarm_repeat1.md)

That run showed:

- MVCC beat SQLite in only `2/27` rows.
- Single-writer beat SQLite in `0/27` rows.
- Median MVCC throughput was about `0.133x` SQLite.
- Median single-writer throughput was about `0.134x` SQLite.

### Matrix legend: what each cell is really exercising

Before listing the full 27-row matrix, it helps to define the subsystem shorthand used below.

Subsystem shorthand:

- `SQL` = parser, name resolution, compilation, VDBE setup/teardown
- `READ` = row decode, cursor reads, read-side execution/materialization
- `IO` = pager, VFS, page fetch/write, page-buffer normalization and copying
- `MVCC` = page ownership, staged page state, snapshot validation, write coordination
- `BT` = B-tree insert/delete/navigation, leaf split, parent update, rebalance
- `ALLOC` = allocator, freelist, page-one metadata, pending commit page surface
- `RETRY` = lock wait path, wake path, backoff, retry/abort amplification
- `PUB` = commit/publication sequencing, commit index, centralized finalization surfaces

High-level design of each subsystem that appears in the matrix:

- `SQL`
  - This is the front half of the engine: parse SQL text, resolve names, build/choose execution shape, and prepare the VDBE/program state that will run the statement.
  - It matters most in low-concurrency rows and mixed workloads, because fixed per-statement cost shows up there immediately.

- `READ`
  - This is the read-side execution path after compilation: cursor navigation, record decode, row materialization, and returning values to the executor.
  - It matters most in `mixed_read_write`, where the engine is doing more than just staging writes.

- `IO`
  - This is the compatibility-oriented storage surface: pager, VFS file operations, page cache interaction, page buffer normalization, and copying data into or out of page-aligned structures.
  - It matters in every row, because every real read or write eventually becomes page movement.

- `MVCC`
  - This is the project's core innovation layer: staged page ownership, snapshot rules, page-level conflict tracking, and the machinery that lets multiple writers attempt work concurrently.
  - It should be the source of the project's upside, but it is also one of the largest current cost centers.

- `BT`
  - This is the SQLite-style B-tree layer for tables and indexes: leaf edits, split decisions, divider handling, parent updates, and rebalance logic.
  - It is especially important in insert-heavy workloads, because logical row operations ultimately become structural page operations here.

- `ALLOC`
  - This is the page allocation/free surface: freelist effects, page-one metadata, and whatever allocator-visible pages must be part of the transaction's commit surface.
  - It matters because logically disjoint inserts can still collide if they all need the same metadata updates.

- `RETRY`
  - This is the dynamic conflict-response system: waiting, waking, backoff, and re-entering the write path after contention.
  - It matters most when the engine is already doing something too expensive, because it multiplies that cost.

- `PUB`
  - This is the finalization layer: commit index updates, publication sequencing, and other centralized surfaces that decide when staged work becomes visible.
  - It matters because even a very concurrent execution path can still bottleneck at publication if this layer is too centralized or too expensive.

Workload design at a high level:

- `commutative_inserts_disjoint_keys`
  - intended to stress concurrent inserts that should mostly stay disjoint
  - should primarily reward good `MVCC`, `BT`, and `ALLOC` behavior
  - if this collapses, the engine is probably manufacturing false sharing or paying too much per-page coordination cost

- `hot_page_contention`
  - intentionally drives writers into overlapping hot pages
  - primarily stresses `MVCC`, `RETRY`, and `PUB`
  - this is where a good concurrent-writer design should at least stay competitive when contention is unavoidable

- `mixed_read_write`
  - stresses the whole engine at once
  - combines `SQL`, `READ`, `IO`, `MVCC`, `BT`, and `PUB`
  - this is the best family for spotting broad baseline inefficiency rather than only write-conflict pathologies

Concurrency tier design at a high level:

- `c1`
  - almost pure baseline cost; minimal true concurrency benefit available
  - bad `c1` numbers usually mean the engine is just expensive

- `c4`
  - transitional regime
  - starts to expose coordination costs and conflict geometry
  - often the best place to see whether concurrency begins helping before outright collapse

- `c8`
  - amplifies every shared-surface mistake
  - if the architecture has hidden serialization or retry storms, this tier exposes it

### Full 27-row matrix with retries and subsystem interpretation

All numbers below come from the complete baseline artifacts above. `SW%` means FrankenSQLite single-writer as a percent of SQLite throughput. `MVCC%` means FrankenSQLite MVCC as a percent of SQLite throughput.

Correction (2026-11-29, bd-5p6y2): the SQLite column came from realdb-e2e's stock arm as it was then. That arm used a deferred `BEGIN` with SQLite's busy handler off (`busy_timeout=0`) and slept 2-250 ms after every SQLITE_BUSY, so at c4 and c8 it spent most of its run asleep.

- Re-measured on 2026-11-29 with `realdb-e2e run` (stock SQLite 3.54.1, thinkstation1, 15 runs per cell). Stock used `BEGIN IMMEDIATE` under an in-process writer mutex with `busy_timeout=5000`, the best of three configurations and now realdb-e2e's default. FrankenSQLite MVCC against that stock arm:
  - `hot_page_contention`: 0.62-0.74x at c4 and 0.06-0.11x at c8. Stock runs 24-28k ops/s at c8, against 1.0-1.5k for the old arm.
  - `commutative_inserts_disjoint_keys`: 0.64-0.74x at c4 and 0.10-0.22x at c8.
  - `mixed_read_write`: 1.10-1.27x at c4 and 0.10-0.14x at c8.
- The fixtures were stand-ins: the same projects' beads databases from 2026-03-09. The canonical goldens are not on that host, and these workloads write only their own tables.
- Neither measurement compares the c1 rows like for like. The stock c1 timing includes opening its worker connection inside the timed window, while FrankenSQLite's c1 path runs sequentially without one.
- Data: the bd-5p6y2 comments and the 2026-11-29 bd-5p6y2 entry in `docs/progress/perf-negative-results.md`.

Correction (2026-12-01, bd-jlznj, bd-tnw10): the 2026-11-29 numbers above still timed different work on the two arms, and FrankenSQLite still slept after a conflict.

- Stock's timed window held its worker opens, PRAGMAs and the last connection close, which checkpoints the WAL: 20-30 ms per run, against a stock workload of 0.1-2 ms. FrankenSQLite's c1 window held none of that, and its c4/c8 window held only its worker opens. Since bd-jlznj both arms time only the workload.
- FrankenSQLite's arm slept 2, 4, 8 ... 250 ms before re-running a batch after a busy error. Since bd-tnw10 it retries at once, the best of three schedules measured.
- Re-measured on 2026-12-01 with `realdb-e2e run` (stock SQLite 3.54.1 at the bd-5p6y2 best default, the same stand-in fixtures, thinkstation1, 15 runs per cell). FrankenSQLite MVCC against stock:
  - `hot_page_contention`: 0.18-0.19x at c1, 0.14x at c4, 0.14x at c8.
  - `commutative_inserts_disjoint_keys`: 0.09x at c1, 0.14x at c4, 0.66-0.94x at c8.
  - `mixed_read_write`: 0.17x at c1, 0.18-0.20x at c4, 0.19-0.20x at c8.
- The 2026-11-29 c1 ratios (FrankenSQLite at 1.5-40x stock) measured that window difference, not the engines. The 2026-03-13 tables below predate both fixes.
- Data: the bd-jlznj and bd-tnw10 comments and their 2026-12-01 entries in `docs/progress/perf-negative-results.md`.

#### Fixture: `frankensqlite`

| Workload | C | SQLite ops/s | SW ops/s | MVCC ops/s | SW% | MVCC% | SW retries | MVCC retries | Subsystems stressed | High-level signature |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---|---|
| commutative_inserts_disjoint_keys | 1 | 6193 | 717 | 807 | 12 | 13 | 0 | 0 | SQL IO MVCC BT ALLOC PUB | baseline cost already huge before contention matters |
| commutative_inserts_disjoint_keys | 4 | 5391 | 545 | 1021 | 10 | 19 | 40 | 24 | SQL IO MVCC BT ALLOC RETRY PUB | MVCC helps relative to SW, but still far behind SQLite |
| commutative_inserts_disjoint_keys | 8 | 2960 | 527 | 74 | 18 | 3 | 89 | 101 | IO MVCC BT ALLOC RETRY PUB | catastrophic false-sharing/retry collapse in flagship row |
| hot_page_contention | 1 | 6598 | 826 | 809 | 13 | 12 | 0 | 0 | SQL IO MVCC BT PUB | baseline deficit dominates; contention path not yet decisive |
| hot_page_contention | 4 | 5419 | 919 | 1322 | 17 | 24 | 38 | 0 | IO MVCC BT RETRY PUB | first clear sign MVCC can help under real contention |
| hot_page_contention | 8 | 1534 | 797 | 1436 | 52 | 94 | 79 | 9 | MVCC RETRY PUB | near-parity case; strongest evidence current thesis can work |
| mixed_read_write | 1 | 3378 | 108 | 98 | 3 | 3 | 0 | 0 | SQL READ IO MVCC BT PUB | whole-engine baseline overhead is severe |
| mixed_read_write | 4 | 2746 | 269 | 271 | 10 | 10 | 13 | 0 | SQL READ IO MVCC BT PUB | both modes still baseline-bound |
| mixed_read_write | 8 | 759 | 373 | 424 | 49 | 56 | 32 | 0 | READ IO MVCC BT PUB | some MVCC help, but broad engine cost still dominates |

#### Fixture: `frankentui`

| Workload | C | SQLite ops/s | SW ops/s | MVCC ops/s | SW% | MVCC% | SW retries | MVCC retries | Subsystems stressed | High-level signature |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---|---|
| commutative_inserts_disjoint_keys | 1 | 6307 | 842 | 801 | 13 | 13 | 0 | 0 | SQL IO MVCC BT ALLOC PUB | same large baseline gap as `frankensqlite` fixture |
| commutative_inserts_disjoint_keys | 4 | 5335 | 603 | 967 | 11 | 18 | 42 | 26 | SQL IO MVCC BT ALLOC RETRY PUB | moderate MVCC lift, still nowhere close to SQLite |
| commutative_inserts_disjoint_keys | 8 | 1027 | 555 | 10 | 54 | 1 | 95 | 185 | IO MVCC BT ALLOC RETRY PUB | worst observed collapse; retry storm overwhelms everything |
| hot_page_contention | 1 | 5981 | 784 | 787 | 13 | 13 | 0 | 0 | SQL IO MVCC BT PUB | baseline deficit again dominant |
| hot_page_contention | 4 | 5531 | 964 | 1310 | 17 | 24 | 20 | 0 | IO MVCC BT RETRY PUB | MVCC improvement becomes visible |
| hot_page_contention | 8 | 1029 | 666 | 1446 | 65 | 141 | 74 | 10 | MVCC RETRY PUB | clearest outright MVCC win over SQLite in whole matrix |
| mixed_read_write | 1 | 3394 | 97 | 104 | 3 | 3 | 0 | 0 | SQL READ IO MVCC BT PUB | whole-engine baseline path still unacceptable |
| mixed_read_write | 4 | 2757 | 258 | 281 | 9 | 10 | 11 | 0 | SQL READ IO MVCC BT PUB | mostly baseline cost, not retry collapse |
| mixed_read_write | 8 | 1494 | 249 | 440 | 17 | 29 | 42 | 0 | READ IO MVCC BT PUB | MVCC helps some, but still heavily behind SQLite |

#### Fixture: `frankensearch`

| Workload | C | SQLite ops/s | SW ops/s | MVCC ops/s | SW% | MVCC% | SW retries | MVCC retries | Subsystems stressed | High-level signature |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---|---|
| commutative_inserts_disjoint_keys | 1 | 6373 | 869 | 735 | 14 | 12 | 0 | 0 | SQL IO MVCC BT ALLOC PUB | large baseline gap again appears immediately |
| commutative_inserts_disjoint_keys | 4 | 5308 | 601 | 978 | 11 | 18 | 32 | 20 | SQL IO MVCC BT ALLOC RETRY PUB | same pattern as other fixtures at medium concurrency |
| commutative_inserts_disjoint_keys | 8 | 1514 | 680 | 13 | 45 | 1 | 144 | 183 | IO MVCC BT ALLOC RETRY PUB | near-total MVCC collapse with extreme retry count |
| hot_page_contention | 1 | 6786 | 794 | 936 | 12 | 14 | 0 | 0 | SQL IO MVCC BT PUB | baseline cost dominates, but MVCC slightly ahead of SW |
| hot_page_contention | 4 | 10017 | 927 | 1347 | 9 | 13 | 32 | 0 | IO MVCC BT RETRY PUB | SQLite is exceptionally strong here; MVCC still far behind |
| hot_page_contention | 8 | 1041 | 944 | 1160 | 91 | 111 | 92 | 10 | MVCC RETRY PUB | second outright MVCC win over SQLite in whole matrix |
| mixed_read_write | 1 | 439 | 107 | 58 | 24 | 13 | 0 | 0 | SQL READ IO MVCC BT PUB | even when SQLite is slow, FrankenSQLite is still much slower |
| mixed_read_write | 4 | 4694 | 313 | 287 | 7 | 6 | 8 | 0 | SQL READ IO MVCC BT PUB | baseline engine overhead dominates dramatically |
| mixed_read_write | 8 | 746 | 290 | 458 | 39 | 61 | 35 | 0 | READ IO MVCC BT PUB | better than SW, still clearly behind SQLite |

### Per-cell subsystem interpretation rules

To keep the matrix exhaustive without writing 27 long prose essays, each row above should be read with the following subsystem logic in mind.

For every `commutative_inserts_disjoint_keys` cell:

- `SQL` matters mostly at `c1`, because any fixed compile/setup cost is exposed directly.
- `BT` matters because inserts can force leaf growth, sibling creation, parent divider changes, and right-edge effects.
- `ALLOC` matters because "disjoint keys" can still converge on shared allocation metadata.
- `MVCC` matters because each page write pays ownership and validation cost.
- `RETRY` matters strongly at `c4` and especially `c8`, where false disjointness becomes visible.
- `PUB` matters because even independent page work must still be committed.

For every `hot_page_contention` cell:

- the workload is intentionally designed so `MVCC`, `RETRY`, and `PUB` are the center of gravity
- `BT` still matters because hot updates usually land on a narrow set of pages
- `c1` mostly shows baseline tax
- `c4` shows whether contention handling begins to pay off
- `c8` shows whether the concurrent design can outperform SQLite when hot overlap is unavoidable

For every `mixed_read_write` cell:

- `SQL`, `READ`, and `IO` matter much more than in the pure-write families
- `MVCC` still matters on the write half, but the row is also measuring general engine maturity
- bad results here are a broad indictment of the whole stack, not just concurrent write coordination
- if retries stay low but throughput is still bad, the likely explanation is whole-engine baseline overhead rather than pure conflict collapse

### Cross-matrix high-level takeaways from the full table

The full matrix makes several broad points unavoidable:

- The engine is not merely failing on one or two pathological rows. It loses badly across almost the whole table.
- The single-writer lane is too slow almost everywhere, which proves there is a large baseline efficiency deficit independent of MVCC.
- The concurrent-writer machinery does have real value in a narrow slice of the matrix, mainly `hot_page_contention` at `c8`.
  - Correction (2026-11-29, bd-5p6y2): not against a competently configured stock arm. Stock is 9-17x faster there; see the correction at the top of the 27-row matrix.
- The flagship `commutative_inserts_disjoint_keys` family is the clearest evidence that SQL-level independence is not becoming physical-page independence in the current implementation.
- Retry counts become extreme exactly where MVCC collapses hardest, which is strong evidence that false shared surfaces plus expensive retry machinery are a central part of the disaster.

### Cross-matrix rollups by workload family and concurrency tier

Averaging across the three real fixtures gives a clearer shape of the performance frontier.

| Workload | C | Avg SQLite ops/s | Avg SW ops/s | Avg MVCC ops/s | Avg SW% of SQLite | Avg MVCC% of SQLite | What that says |
|---|---:|---:|---:|---:|---:|---:|---|
| commutative_inserts_disjoint_keys | 1 | 6291 | 809 | 781 | 13 | 12 | baseline insert path is already far too slow |
| commutative_inserts_disjoint_keys | 4 | 5345 | 583 | 989 | 11 | 19 | MVCC helps some, but still badly trails SQLite |
| commutative_inserts_disjoint_keys | 8 | 1834 | 587 | 32 | 32 | 2 | catastrophic MVCC collapse on the supposed showcase family |
| hot_page_contention | 1 | 6455 | 801 | 844 | 12 | 13 | baseline deficit still dominates |
| hot_page_contention | 4 | 6989 | 937 | 1326 | 13 | 19 | MVCC benefit starts to appear under real overlap |
| hot_page_contention | 8 | 1201 | 802 | 1347 | 67 | 112 | only family where MVCC broadly delivers on the thesis |
| mixed_read_write | 1 | 2404 | 104 | 87 | 4 | 4 | broad whole-engine baseline problem |
| mixed_read_write | 4 | 3399 | 280 | 280 | 8 | 8 | both modes still baseline-bound |
| mixed_read_write | 8 | 1000 | 304 | 441 | 30 | 44 | some MVCC help, but still clearly below SQLite |

This rollup is useful because it isolates the broad patterns:

- the engine is baseline-bad at `c1` across all families
- `hot_page_contention` is the only family where MVCC clearly scales toward or past SQLite
- `commutative_inserts_disjoint_keys` becomes the single clearest failure of the current architecture at `c8`
- `mixed_read_write` remains a broad system-performance problem, not just a concurrency problem

### Fixture-level characterization

The three fixtures are not interchangeable. They appear to stress different physical-layout properties.

#### `frankensqlite`

- useful as the most "home project" fixture
- shows the canonical disjoint-write collapse and near-parity hot-page case
- likely reflects a representative but not maximally pathological page-layout shape

#### `frankentui`

- produces the harshest collapse on `commutative_inserts_disjoint_keys c8`
- also produces the strongest MVCC win on `hot_page_contention c8`
- strongly suggests a layout where the difference between true hot-page wins and false-disjoint losses is extremely pronounced

#### `frankensearch`

- has some unusual mixed-workload shapes, including a very slow SQLite `mixed_read_write c1` baseline that FrankenSQLite still fails to capitalize on
- shows both strong hot-page behavior and extreme disjoint-write collapse
- suggests that row width, index mix, or structural shape may be especially important here

The key lesson is that fixes should not be judged on a single fixture. A change that helps one layout but worsens another can still be net harmful.

### Most informative focused row: `commutative_inserts_disjoint_keys / frankensqlite / c8`

This is the single most revealing row because it is supposed to be the project showcase. Instead it has been unstable and often catastrophic.

Important artifact snapshots:

- Deep-profile disaster:
  - [disjoint_c8_fsqlite_mvcc.stdout.json](/data/projects/frankensqlite/artifacts/perf/20260313_deep_profile/disjoint_c8_fsqlite_mvcc.stdout.json)
  - [disjoint_c8_sqlite3.stdout.json](/data/projects/frankensqlite/artifacts/perf/20260313_deep_profile/disjoint_c8_sqlite3.stdout.json)
  - SQLite: about `1026.79 ops/s`
  - FrankenSQLite MVCC: about `22.28 ops/s`

- Better current-tree run before the latest failed preclaim work:
  - [disjoint_c8_release_perf_both.jsonl](/data/projects/frankensqlite/artifacts/perf/20260314_direct_handle_owned_fastpath_pass3/disjoint_c8_release_perf_both.jsonl)
  - SQLite: about `1485.28 ops/s`
  - FrankenSQLite MVCC: about `684.07 ops/s`

- Another relatively decent run on a nearby tree:
  - [disjoint_c8_release_perf_both.jsonl](/data/projects/frankensqlite/artifacts/perf/20260314_direct_handle_owned_fastpath_v2/disjoint_c8_release_perf_both.jsonl)
  - SQLite: about `1027.36 ops/s`
  - FrankenSQLite MVCC: about `859.15 ops/s`

- Broad structural preclaim experiment that failed badly:
  - [disjoint_c8_release_perf_both.jsonl](/data/projects/frankensqlite/artifacts/perf/20260314_structural_preclaim/disjoint_c8_release_perf_both.jsonl)
  - SQLite: about `2794.48 ops/s`
  - FrankenSQLite MVCC: about `133.91 ops/s`

- Parent-only structural preclaim experiment that was even worse:
  - [disjoint_c8_release_perf_both.jsonl](/data/projects/frankensqlite/artifacts/perf/20260314_parent_preclaim/disjoint_c8_release_perf_both.jsonl)
  - SQLite completed at about `2935.38 ops/s`
  - FrankenSQLite MVCC never completed before manual termination

### Lower-concurrency data is also bad

From [sqlite_plus_mvcc_nowarm_repeat1.jsonl](/data/projects/frankensqlite/artifacts/perf/20260314_commit_planning_fix/sqlite_plus_mvcc_nowarm_repeat1.jsonl):

- `c1` on `commutative_inserts_disjoint_keys / frankensqlite`
  - SQLite: `6893.01 ops/s`
  - MVCC: `840.66 ops/s`

- `c4` on `commutative_inserts_disjoint_keys / frankensqlite`
  - SQLite: `5346.89 ops/s`
  - MVCC: `1099.75 ops/s`

This matters because it shows the problem is not only high-concurrency lock contention. FrankenSQLite also has major baseline overhead at lower concurrency.

### Matrix-wide diagnosis by workload family

The complete whole-suite matrix is important because it shows the gap is not one single bug. Different workload families fail in different ways.

#### 1. `commutative_inserts_disjoint_keys`

This should be the flagship workload for the project, because if writers really are disjoint at the page level, MVCC should shine here.

What the complete matrix shows:

- On `frankensqlite`
  - `c1`: SQLite `6193 ops/s`, MVCC `807 ops/s`, single-writer `717 ops/s`
  - `c4`: SQLite `5391`, MVCC `1021`, single-writer `545`
  - `c8`: SQLite `2960`, MVCC `74`, single-writer `527`

- On `frankentui`
  - `c1`: SQLite `6307`, MVCC `801`, single-writer `842`
  - `c4`: SQLite `5335`, MVCC `967`, single-writer `603`
  - `c8`: SQLite `1027`, MVCC `10`, single-writer `555`

- On `frankensearch`
  - `c1`: SQLite `6373`, MVCC `735`, single-writer `869`
  - `c4`: SQLite `5308`, MVCC `978`, single-writer `601`
  - `c8`: SQLite `1514`, MVCC `13`, single-writer `680`

What that implies:

- At `c1`, MVCC is already only about `0.11x` to `0.13x` of SQLite. That is a baseline engine cost problem, not a contention problem.
- At `c4`, MVCC improves relative to its own `c1` numbers, but it is still only about `0.18x` to `0.19x` of SQLite. That means there is still major overhead before the worst contention effects even arrive.
- At `c8`, MVCC collapses catastrophically on all three fixtures in the complete baseline snapshot, much worse than single-writer. That strongly suggests an MVCC-specific conflict amplification problem on top of the baseline gap.
- Single-writer is also far behind SQLite, but it does not collapse nearly as badly as MVCC on `c8`. That isolates a large part of the catastrophic `c8` failure to concurrent write coordination, not just generic engine slowness.

This is the clearest evidence that "disjoint" SQL-level inserts are still not disjoint in the real storage structures.

#### 2. `hot_page_contention`

This workload is the one place where the project's core idea actually shows through.

What the complete matrix shows:

- On `frankensqlite`
  - `c1`: SQLite `6598`, MVCC `809`, single-writer `826`
  - `c4`: SQLite `5419`, MVCC `1322`, single-writer `919`
  - `c8`: SQLite `1534`, MVCC `1436`, single-writer `797`

- On `frankentui`
  - `c1`: SQLite `5981`, MVCC `787`, single-writer `784`
  - `c4`: SQLite `5531`, MVCC `1310`, single-writer `964`
  - `c8`: SQLite `1029`, MVCC `1446`, single-writer `666`

- On `frankensearch`
  - `c1`: SQLite `6786`, MVCC `936`, single-writer `794`
  - `c4`: SQLite `10017`, MVCC `1347`, single-writer `927`
  - `c8`: SQLite `1041`, MVCC `1160`, single-writer `944`

What that implies:

- At `c1`, MVCC and single-writer are both still only about `0.12x` to `0.14x` of SQLite. Again, the baseline cost is poor before concurrency benefits matter.
- At `c4`, MVCC begins to outperform FrankenSQLite single-writer meaningfully, but it is still far behind SQLite.
- At `c8`, MVCC is near parity or better on this family: about `0.94x` on `frankensqlite`, `1.40x` on `frankentui`, and `1.11x` on `frankensearch`.
  - Correction (2026-11-29, bd-5p6y2): those c8 ratios were taken against a stock arm that slept 2-250 ms after every SQLITE_BUSY with its busy handler off. Against stock running `BEGIN IMMEDIATE` under a writer mutex with `busy_timeout=5000`, MVCC is 0.06-0.11x stock at c8 and 0.62-0.74x at c4. See the correction at the top of the 27-row matrix.

This is the strongest evidence that the core concurrent-writer thesis is not fundamentally impossible. When the conflict pattern matches the engine's strengths, MVCC can beat its own single-writer mode and sometimes beat SQLite. But the win is much smaller and much rarer than the project goal requires.

#### 3. `mixed_read_write`

This family is important because it tests not just writer conflict handling, but general end-to-end engine cost.

What the complete matrix shows:

- On `frankensqlite`
  - `c1`: SQLite `3378`, MVCC `98`, single-writer `108`
  - `c4`: SQLite `2746`, MVCC `271`, single-writer `269`
  - `c8`: SQLite `759`, MVCC `424`, single-writer `373`

- On `frankentui`
  - `c1`: SQLite `3394`, MVCC `104`, single-writer `97`
  - `c4`: SQLite `2757`, MVCC `281`, single-writer `258`
  - `c8`: SQLite `1494`, MVCC `440`, single-writer `249`

- On `frankensearch`
  - `c1`: SQLite `439`, MVCC `58`, single-writer `107`
  - `c4`: SQLite `4694`, MVCC `287`, single-writer `313`
  - `c8`: SQLite `746`, MVCC `458`, single-writer `290`

What that implies:

- The mixed workload is not just a concurrency problem. At `c1`, both FrankenSQLite modes are often only around `0.03x` to `0.13x` of SQLite.
- MVCC does help somewhat at higher concurrency versus FrankenSQLite single-writer, especially at `c8`, but it still remains well below SQLite.
- The `frankensearch c1` row is especially useful because SQLite itself is relatively slow there at `439 ops/s`, yet MVCC is still only `58 ops/s`. So FrankenSQLite loses badly even on rows where SQLite is not at peak throughput.

This family strongly suggests that broad end-to-end engine overhead remains too high in the parser/VDBE/storage path, independent of the specific concurrent write conflict story.

### Matrix-wide diagnosis by engine mode

The single-writer lane is extremely informative because it tells us what part of the gap is not caused by MVCC.

Key facts from the complete matrix:

- Single-writer beats SQLite in `0/27` rows.
- Single-writer is often in the same rough band as MVCC at low concurrency.
- On `hot_page_contention c8`, MVCC materially beats single-writer.
- On `commutative_inserts_disjoint_keys c8`, MVCC is often much worse than single-writer.

What that implies:

- There is a large baseline engine gap that exists even without concurrent MVCC wins or losses.
- MVCC is not the whole problem. Even if MVCC overhead vanished, the single-writer lane still shows a large deficit versus SQLite.
- But MVCC also introduces a second, separate problem on the disjoint-insert family: it can amplify conflicts so badly that it performs much worse than FrankenSQLite's own single-writer mode.

The cleanest way to say it is:

- `single-writer vs SQLite` measures the baseline engine gap.
- `MVCC vs single-writer` measures the incremental benefit or harm of concurrent-writer machinery.
- Right now the baseline gap is already large, and the MVCC machinery only helps in a narrow slice of cases.

### What the profiling and counters suggest, and what they do not

There are several plausible explanations for the performance gap. The profiling evidence narrows them down.

#### 1. Wall-clock time is being burned in the write path and retry machinery

On the catastrophic `disjoint c8` row, the strongest evidence remains:

- [disjoint_c8_fsqlite_mvcc.perfreport.txt](/data/projects/frankensqlite/artifacts/perf/20260313_deep_profile/disjoint_c8_fsqlite_mvcc.perfreport.txt)
- [disjoint_c8_fsqlite_mvcc.perfstat.csv](/data/projects/frankensqlite/artifacts/perf/20260313_deep_profile/disjoint_c8_fsqlite_mvcc.perfstat.csv)

Important facts:

- about `95%` of samples were in the write path around [engine.rs:880](/data/projects/frankensqlite/crates/fsqlite-vdbe/src/engine.rs:880)
- about `47.1M` instructions per op for MVCC versus about `0.79M` for SQLite
- IPC about `0.046` for MVCC versus about `0.90` for SQLite

That is consistent with:

- heavy lock/wait/retry churn
- many repeated checks and restaging operations
- lots of cycles spent stalled or spinning through coordination logic rather than retiring useful work

#### 2. This is not primarily a cache-locality story

The cache data on the catastrophic row does not support "poor cache locality is the main reason" as the leading explanation.

On the same `disjoint c8` deep-profile run:

- MVCC cache-miss rate was about `19.5%`
- SQLite cache-miss rate was about `21.5%`

That does not mean cache behavior is irrelevant, but it strongly argues that cache locality is not the first-order explanation for the gigantic throughput gap.

#### 3. This is not mainly a "fails to use multiple cores" story

On the catastrophic `disjoint c8` run:

- SQLite used about `0.19 CPUs`
- MVCC used about `5.7 CPUs`

So MVCC is not sitting single-threaded while SQLite races ahead. It is using multiple cores, but those cores are not doing productive work efficiently.

The correct interpretation is:

- SQLite is fast with little parallel CPU because its uncontended single-writer path is highly efficient.
- FrankenSQLite MVCC spreads work across cores, but the work is low-IPC, coordination-heavy, and retry-heavy.

This is wasted parallelism, not lack of parallelism.

#### 4. Parser/AST/row decode overhead is real, but it is not the whole explanation

The internal hot-profile artifacts for the same workload are:

- [summary.md](/data/projects/frankensqlite/artifacts/perf/20260313_profile_drilldown/disjoint_c8_frankensqlite_mvcc/summary.md)
- [profile.json](/data/projects/frankensqlite/artifacts/perf/20260314_hot_profile_disjoint_c8_current/profile.json)

Those artifacts show:

- parser + compile time in the hundreds of microseconds
- record decode time in the low single-digit milliseconds
- row materialization time in the sub-millisecond to ~1 millisecond range

Compared to a wall time around `10.4s`, those subsystems are not enough to explain the catastrophic disjoint-write row.

However, they still matter for the broader matrix:

- single-writer is also far behind SQLite
- mixed read/write remains poor even where retries are not the full story
- the mixed deep profile also shows nontrivial cost in `write_page`, `IoUringFile::read`, `malloc`, `memmove`, and VDBE setup

So parser and row materialization are not the dominant cause of the worst concurrent-write disaster, but they are still part of the broad baseline gap.

#### 5. I/O and memory-copy overhead are also part of the mixed-workload gap

The mixed `c8` perf artifacts are:

- [mixed_c8_fsqlite_mvcc.perfstat.csv](/data/projects/frankensqlite/artifacts/perf/20260313_deep_profile/mixed_c8_fsqlite_mvcc.perfstat.csv)
- [mixed_c8_fsqlite_mvcc.perfreport.txt](/data/projects/frankensqlite/artifacts/perf/20260313_deep_profile/mixed_c8_fsqlite_mvcc.perfreport.txt)

Important facts:

- MVCC on this row had IPC about `0.79`, much better than the catastrophic disjoint row
- the top sampled function was still `SharedTxnPageIo::write_page`
- `IoUringFile::read`, `malloc`, `_int_malloc`, `memmove`, and cursor/page-pointer work all showed up in the hot report

That suggests:

- on mixed workloads, the engine is not primarily failing because of wild lock convoy collapse
- instead it is paying a broad cost in page I/O, page copying, allocation churn, and engine setup/teardown

This lines up with the matrix-wide observation that single-writer is also far behind SQLite.

### Likely sources of the overall performance gap, ranked by importance

Based on the full matrix and profiling evidence, the likely gap sources are:

#### Tier 1: highest confidence

- **Shared structural-page conflict amplification during inserts**
  - strongest evidence: `commutative_inserts_disjoint_keys c8` collapses in MVCC but not nearly as hard in single-writer
  - likely mechanism: parent/internal/divider/right-edge pages become convoy points

- **Excessively expensive MVCC write-path coordination**
  - strongest evidence: [engine.rs:880](/data/projects/frankensqlite/crates/fsqlite-vdbe/src/engine.rs:880) dominates profiles, with terrible IPC and huge instruction counts
  - likely mechanism: repeated lock checks, commit-index checks, staging, restore logic, and retry loops

- **Large baseline engine overhead even without MVCC wins/losses**
  - strongest evidence: single-writer loses badly to SQLite on almost every row, including `c1`
  - likely mechanism: extra copies, staging, planner/VDBE overhead, page handling, and engine setup cost

#### Tier 2: high but not primary

- **Allocator/page-1 metadata false sharing**
  - strongest evidence: earlier debugging showed allocator operations still drag page 1 into the conflict surface
  - likely effect: SQL-level disjoint work is not disjoint in page-space terms

- **Page copying / heap allocation / memmove churn**
  - strongest evidence: mixed-workload perf report shows `malloc`, `_int_malloc`, `memmove`, `PageData::into_vec`, and VFS reads
  - likely effect: hurts both MVCC and single-writer, especially on mixed read/write

- **Residual centralized coordination**
  - strongest evidence: commit-index, lock-table, and other central structures still exist in hot paths
  - likely effect: adds more shared coordination cost than SQLite's tuned uncontended write path

#### Tier 3: plausible but not leading

- **Poor cache locality**
  - evidence does not support this as the main cause of the large gap

- **Failure to exploit all cores**
  - evidence actively argues against this explanation; MVCC uses cores, but inefficiently

### Additional broad hypotheses worth keeping in mind

The following causes are not yet top-ranked by evidence, but they are still technically plausible contributors to the extreme gap.

#### 1. Compatibility-path tax versus SQLite's fully mature hot path

FrankenSQLite is trying to compete with SQLite while still honoring SQLite-compatible storage behavior and while some fallback or compatibility-oriented execution surfaces still exist in the current runtime.

Why this matters:

- SQLite's hot path is decades-old and ruthlessly tuned
- FrankenSQLite may be paying extra abstraction, layering, or fallback costs that a mature monolithic C path does not pay
- some workloads may traverse less-mature engine surfaces more often than expected

This is unlikely to explain the worst concurrent-insert collapse by itself, but it could explain part of the broad single-writer and low-concurrency deficit.

#### 2. Page-level MVCC may be fighting the grain of SQLite-style structural pages

Page-level MVCC is attractive because it preserves the file-format and B-tree worldview. But SQLite's page layout was designed for a serialized writer model, not for many concurrent writers mutating nearby structure.

Why this matters:

- parent and right-edge updates can become disproportionately important
- a page-level concurrency scheme may inherit structural hot spots that row-level systems avoid differently
- some conflict surfaces may be "designed in" unless the B-tree growth policy is changed substantially

This is one of the core strategic risks of the current architecture.

#### 3. Serializable validation overhead may be too expensive in the current implementation

The concurrent path is not just taking page locks. It is also trying to preserve strong semantics.

Why this matters:

- read and write witness tracking can add per-operation cost
- snapshot validation and commit-time checks can add fixed overhead
- if those checks are implemented conservatively or redundantly, their cost compounds across retries

Current evidence says this is real, though not yet isolated as the dominant single sub-cause.

#### 4. Overflow pages and wide-row behavior may amplify physical conflict surfaces

The real databases in the corpus have different row widths, index mixes, and payload shapes.

Why this matters:

- wider rows can alter leaf occupancy
- overflow chains can create more page touches per logical row operation
- fewer rows per page can increase split frequency and allocator pressure

This may help explain why fixture behavior diverges and why some databases exhibit much harsher collapse geometry than others.

#### 5. Too much per-operation state repair in the failure path

Several fixes have been necessary around rollback, stale synthetic state, page-one cleanup, and savepoint behavior.

Why this matters:

- it suggests the failure path is complicated
- any complexity in the failure path becomes a throughput problem when retries are frequent
- restoring correctness after each failed attempt may itself become a large fraction of total time

This is one reason the gap can explode under contention rather than merely degrade smoothly.

#### 6. Layering and ownership churn across many crates may be creating hidden constant factors

The workspace decomposition is architecturally clean, but it may have nontrivial constant costs in the hot path.

Why this matters:

- page data may cross multiple ownership and conversion boundaries
- generic abstractions can inhibit the kind of highly specialized fast path SQLite has
- even safe, correct abstractions can add enough per-operation work to be visible against SQLite

This hypothesis mainly targets the baseline gap rather than the catastrophic concurrent collapse.

### Subsystem-by-subsystem map of where the gap could be coming from

Another useful way to look at the problem is by subsystem rather than by benchmark family.

#### 1. SQL frontend and compilation

Relevant layers:

- parser
- name resolution / planning
- VDBE/codegen
- statement setup and teardown

Why this could matter:

- every statement pays some fixed cost before any useful storage work happens
- if those fixed costs are materially above SQLite's, `c1` and mixed-workload rows will look bad even without serious contention

What the evidence says:

- this is probably a real contributor to the broad baseline gap
- it is probably not the primary explanation for the catastrophic `disjoint c8` collapse
- it matters more for mixed and low-concurrency rows than for the worst retry storm

#### 2. Pager, VFS, and page-buffer handling

Relevant layers:

- page fetch
- page normalization
- read/write buffer ownership changes
- VFS read/write path

Why this could matter:

- every read or write can pay for buffer reshaping, cloning, zero-fill, or copy work
- even if concurrency were perfect, this would still hurt the single-writer lane

What the evidence says:

- mixed workload profiles show `IoUringFile::read`, `malloc`, `_int_malloc`, and `memmove`
- this is a strong candidate for part of the baseline gap
- this does not by itself explain why MVCC can collapse much worse than FrankenSQLite single-writer

#### 3. MVCC write staging and page ownership bookkeeping

Relevant layers:

- `SharedTxnPageIo::write_page_internal`
- page-lock ownership
- snapshot validation
- staged page state
- restore/rollback bookkeeping

Why this could matter:

- every page write can require more checks and more state transitions than SQLite performs
- any redundant bookkeeping here gets multiplied by every row and every retry

What the evidence says:

- this is one of the strongest current suspects
- the dominant hot path sits here
- it clearly contributes both to baseline cost and to retry amplification

#### 4. B-tree structural maintenance

Relevant layers:

- leaf splits
- parent divider updates
- right-edge growth
- non-root rebalance paths

Why this could matter:

- logical SQL independence does not imply physical page independence
- if many inserts funnel through the same parent or internal pages, MVCC degenerates into a convoy

What the evidence says:

- this is the strongest architectural explanation for the `disjoint` workload collapse
- recent experiments show that "claim the shared structure earlier" makes things worse, not better
- the engine likely needs to avoid shared structural mutation more often, not just coordinate it differently

#### 5. Allocator, freelist, and page-one metadata

Relevant layers:

- page allocation/free
- page-one conflict surface
- pending commit surface around allocator-visible pages

Why this could matter:

- independent inserts can still collide if they all touch the same allocator metadata
- this creates false sharing unrelated to user-visible row independence

What the evidence says:

- this is a real source of false conflict
- it is probably not the only reason for the worst rows, but it likely compounds the structural B-tree problem

#### 6. Wait path, wake path, and retry policy

Relevant layers:

- page-lock conflict handling
- park/wake or retry loops
- benchmark-level busy retry backoff

Why this could matter:

- once contention begins, poor retry behavior can turn a modest conflict rate into wall-clock disaster
- the engine can spend time not only losing, but losing expensively

What the evidence says:

- this is clearly part of the catastrophic rows
- the live profiles and thread states show workers using CPU or sleeping while making little useful progress
- it is not enough to reduce retries; the work done per retry also has to shrink dramatically

#### 7. Commit/publication and central coordination surfaces

Relevant layers:

- commit index
- shared lock tables
- publish sequencing
- pending commit page construction

Why this could matter:

- even if page-level concurrency is good, centralized publication can reintroduce choke points
- any central structure in a hot path is dangerous if it is touched frequently enough

What the evidence says:

- this remains a meaningful concern
- current evidence suggests it is not the first-order reason the flagship `disjoint` row collapses
- it likely becomes more important once the bigger structural conflicts are reduced

### Why the regressions can be extreme rather than modest

The current failures are not just additive. They are multiplicative.

At a high level, the bad rows look like this:

1. FrankenSQLite starts with a worse baseline cost than SQLite on each operation.
2. The workload begins to create physical-page conflicts that the SQL shape does not make obvious.
3. Each conflict triggers retries, waits, or abort/restart work.
4. Each retry re-enters a path that is already more expensive than SQLite's base path.
5. Structural pages and allocator metadata cause many writers to collide again.
6. Wall-clock time explodes, IPC collapses, and throughput falls off a cliff.

That is why the results can go from "still too slow" at `c1` to "utter collapse" at `c8`.

This is also why some ideas can backfire so badly. A change that slightly increases the duration of shared structural ownership does not just add a small constant cost. It can:

- increase the number of waiting writers
- increase the probability of retry cascades
- increase the amount of wasted work each losing writer performs
- turn a partially concurrent workload into an effectively serialized convoy

That is what made the structural preclaim experiments so damaging. They did not merely fail to help. They made the multiplicative part of the bad feedback loop worse.

### Why fixture-specific variance still matters

The three real fixtures do not behave identically:

- `frankensqlite`
- `frankentui`
- `frankensearch`

That is useful, not noise. It suggests the conflict surface depends materially on real B-tree shape and database contents:

- fanout and depth
- leaf occupancy
- hot right-edge behavior
- free-page distribution
- index/table mix
- row width and overflow behavior

So the problem is not just "the engine is slow in the abstract." It is also that some physical layouts create much worse collision geometry than others. Any future fix should therefore be judged not just by one fixture, but by whether it makes the whole corpus less sensitive to layout shape.

### What the current evidence still does not prove

Some hypotheses remain plausible but are not yet strongly established.

- We do not yet have proof that one specific allocator redesign will solve the disjoint-write collapse.
- We do not yet have proof that an optimistic micro-publish scheme for parent updates will outperform the current approach.
- We do not yet know exactly how much of the single-writer gap comes from frontend/VDBE work versus pager/VFS work versus page-buffer churn.
- We do not yet know whether the current mixed-workload gap is mostly a storage-path problem or a broader whole-engine efficiency problem.

That uncertainty is important. The report should not pretend we know more than we do. But we do know enough to say the following with high confidence:

- the performance disaster is real
- it is not caused by a single bug
- it is not mainly caused by cache misses
- it is not mainly caused by failure to use cores
- it is not solved by claiming shared structural pages earlier
- it does involve both a baseline efficiency deficit and a concurrency-conflict amplification deficit

### A more complete current interpretation

The broadest accurate summary is:

- FrankenSQLite currently has **two overlapping performance problems**.
- First, it has a **baseline engine-efficiency problem**. That is why even single-writer and low-concurrency rows are far behind SQLite.
- Second, it has a **concurrent structural-conflict problem**. That is why the disjoint-write showcase row can collapse much worse than single-writer.

The project is therefore not stuck on just one bug. It needs:

- one line of work to reduce baseline cost
- another line of work to stop "disjoint" concurrent inserts from converging on shared structural surfaces

The failed structural preclaim experiments are now useful precisely because they falsified one tempting but wrong idea: making shared structural ownership earlier and longer does not help. It worsens the convoy.

## Biggest Known Problems

### 1. The MVCC write hot path is still far too expensive

The central hot path is [engine.rs:880](/data/projects/frankensqlite/crates/fsqlite-vdbe/src/engine.rs:880), `SharedTxnPageIo::write_page_internal`.

This path currently does too much:

- page-1 conflict-surface logic
- concurrent handle locking
- commit-index stale-snapshot checking
- page-lock acquisition or wait/retry
- MVCC page staging
- pager write staging and restore logic
- synthetic pending-commit-surface cleanup

The best profiling evidence for this is:

- [disjoint_c8_fsqlite_mvcc.perfstat.csv](/data/projects/frankensqlite/artifacts/perf/20260313_deep_profile/disjoint_c8_fsqlite_mvcc.perfstat.csv)
- [disjoint_c8_fsqlite_mvcc.perfreport.txt](/data/projects/frankensqlite/artifacts/perf/20260313_deep_profile/disjoint_c8_fsqlite_mvcc.perfreport.txt)

The key facts from that profile were:

- about `95%` of sampled cycles were in the write path
- about `47.1M` instructions per op for MVCC versus about `0.79M` for SQLite
- IPC around `0.046`, which is terrible
- several cores were busy, but mostly doing stalled or retry-heavy work

So the problem is not "FrankenSQLite fails to use cores." It is using cores to do expensive, low-IPC, conflict-heavy work.

### 2. "Disjoint" inserts are not truly disjoint in engine terms

There are at least two reasons:

- allocator/page-1 metadata conflicts
- shared B-tree structural page conflicts

The page-1 issue shows up in the concurrent path around:

- [engine.rs:1409](/data/projects/frankensqlite/crates/fsqlite-vdbe/src/engine.rs:1409)
- [engine.rs:1458](/data/projects/frankensqlite/crates/fsqlite-vdbe/src/engine.rs:1458)

Earlier investigation showed that `allocate_page`, `free_page`, and some writes still drag page 1 into the conflict surface. That means transactions that look disjoint at the SQL level still collide on shared metadata.

### 3. B-tree structure changes converge many writers onto the same parent/internal pages

The critical structural code is:

- [balance.rs:389](/data/projects/frankensqlite/crates/fsqlite-btree/src/balance.rs:389), `balance_nonroot`
- [balance.rs:962](/data/projects/frankensqlite/crates/fsqlite-btree/src/balance.rs:962), `prepare_leaf_table_local_split`
- [balance.rs:1077](/data/projects/frankensqlite/crates/fsqlite-btree/src/balance.rs:1077), `balance_table_leaf_local_split`
- [balance.rs:1606](/data/projects/frankensqlite/crates/fsqlite-btree/src/balance.rs:1606), `apply_child_replacement`

The key problem is that many logically separate inserts still converge on:

- the same parent page
- the same divider update path
- the same right-edge/internal-page rewrite logic

This means the workload named `commutative_inserts_disjoint_keys` is not actually disjoint at the B-tree structure level.

### 4. Retry amplification is still severe

The retry/abort counts on the key row remain high even in improved runs:

- about `144` retries/aborts in the deep-profile disaster
- about `152` in one improved run
- about `162` in another improved run
- about `168` in the failed broad-preclaim run

This means even when throughput looks less catastrophic than `22 ops/s`, the engine is still spending too much time colliding, retrying, and restaging.

### 5. There is still baseline overhead even when contention is not the dominant problem

The `c1` and `c4` numbers show this clearly. At low concurrency, the engine is still far behind SQLite, which means there is fundamental per-operation cost outside of lock contention.

Likely contributors include:

- extra page staging and copies
- too much bookkeeping per page write
- more expensive commit planning / pending surface construction
- parser / VDBE / row materialization overhead in mixed workloads

### 6. Residual global or centralized coordination still exists

Some earlier pathologies were caused by globally central logic in or around:

- the concurrent registry
- the shared page lock table
- the commit index
- the compatibility publish path

Some of this has been improved, but the design still has central coordination surfaces that are much more expensive than SQLite's tuned single-writer fast path on uncontended work.

## What Has Already Been Tried

### 1. Benchmark fixture and corpus fixes

What was done:

- fixed the benchmark to use the canonical pinned working-copy fixture paths instead of naive defaults
- collected larger, richer sample DBs including Agent Mail stores and other corpora

What it accomplished:

- improved benchmark validity
- did not improve engine performance directly

### 2. Generalized profiling and hot-profile capture

What was done:

- expanded profiling coverage beyond only `mixed_read_write`
- profiled the actual `commutative_inserts_disjoint_keys / c8` hotspot

What it accomplished:

- this was useful and necessary
- it identified [engine.rs:880](/data/projects/frankensqlite/crates/fsqlite-vdbe/src/engine.rs:880) as the dominant hot path
- it established that the problem is heavy write-path work and retry churn, not merely idle cores

### 3. Row-cache and hot-path micro-optimizations in the VDBE/storage path

What was done:

- fixed or improved row-cache behavior in the storage cursor path
- reduced some redundant page/row decode work

What it accomplished:

- these changes were useful for baseline overhead
- they were not the first-order fix for the catastrophic `disjoint c8` row

### 4. Direct-handle / already-owned-page fast paths

What was done:

- moved away from rediscovering transaction state through more expensive lookup patterns
- improved fast paths when the same transaction already owns the page
- fixed savepoint rollback behavior so already-owned pages could be restaged correctly

What it accomplished:

- this was a real improvement
- it helped move `disjoint c8` from catastrophic values into the `684-859 ops/s` range on some trees
- it did **not** get us to SQLite parity

### 5. Page-one synthetic tracking cleanup

What was done:

- fixed synthetic page-one tracking cleanup and related restore logic

What it accomplished:

- it removed at least one source of false conflict and state corruption
- it did not solve the core concurrent insert bottleneck

### 6. Commit-planning regression fix

What was done:

- fixed a correctness regression in [connection.rs:8873](/data/projects/frankensqlite/crates/fsqlite-core/src/connection.rs:8873), [connection.rs:12952](/data/projects/frankensqlite/crates/fsqlite-core/src/connection.rs:12952), [connection.rs:13021](/data/projects/frankensqlite/crates/fsqlite-core/src/connection.rs:13021), [connection.rs:13248](/data/projects/frankensqlite/crates/fsqlite-core/src/connection.rs:13248), and [connection.rs:13262](/data/projects/frankensqlite/crates/fsqlite-core/src/connection.rs:13262)
- the bug was that commit planning tried to pull pending pages from `self.active_txn` after autocommit had already detached the transaction handle

What it accomplished:

- restored correct MVCC execution instead of crashing with internal errors
- got the benchmark matrix back to the old bad frontier
- improved correctness, not performance

### 7. Structural preclaim experiment: full structural page set

What was done:

- temporarily added a `preclaim_write_pages` hook through [cursor.rs](/data/projects/frankensqlite/crates/fsqlite-btree/src/cursor.rs)
- temporarily added concurrent preclaim/rollback logic in [engine.rs](/data/projects/frankensqlite/crates/fsqlite-vdbe/src/engine.rs)
- tried preclaiming the structural page set before split/rebalance writes

What it accomplished:

- correctness of the helper is fine
- the benchmark result was terrible
- on the key row it dropped MVCC to about `133.91 ops/s`
- the code has now been reverted, so this is historical evidence only

Why it failed:

- it widened the claimed surface and held shared pages earlier
- that created a convoy effect instead of removing contention

### 8. Structural preclaim experiment: parent-only

What was done:

- narrowed the preclaim to just the shared parent hotspot

What it accomplished:

- correctness again was fine
- performance was even worse in practice
- SQLite finished immediately, and MVCC did not finish before manual termination
- this experiment has also now been reverted

Why it failed:

- it still turned the parent into a long-lived serialized choke point
- it confirms that "claim shared structure earlier" is the wrong direction

### 9. No-op write elision and unchanged-page preservation

What was done:

- introduced or strengthened logic to avoid rewriting pages when the final page image is unchanged
- preserved original page images more carefully during structural operations and rollback paths

What it accomplished:

- this reduced some unnecessary page churn
- it improved correctness around rollback and reduced avoidable writes
- it was beneficial, but clearly not enough to overcome the dominant conflict and coordination costs

### 10. Local leaf-split fast path work

What was done:

- added and refined a more local `LeafTable` split path intended to avoid immediately falling into broader sibling rebalance work
- later fixed a concrete bug where the local split path was too eager when the parent lacked room

What it accomplished:

- this was a reasonable direction because it tries to reduce shared structural work
- however, the implementation proved delicate, and at least one version worsened behavior before the parent-capacity gate was fixed
- the broader idea still seems directionally better than preclaim, but it is not yet a decisive win

### 11. Fresh-eyes audit and correctness cleanup on touched paths

What was done:

- reread recent performance-related edits looking for obvious correctness bugs and edge cases
- fixed issues such as wrong fast-path assumptions, oversized page-buffer handling, and page-one cleanup/reconciliation bugs

What it accomplished:

- prevented some benchmark and runtime results from being polluted by correctness regressions
- improved confidence that the current bad performance is mostly "real slowness," not just hidden breakage
- did not materially close the core throughput gap on its own

### 12. Revert of the structural preclaim experiment

What was done:

- manually reverted the explicit structural preclaim hook and its call sites without reverting unrelated or earlier non-preclaim improvements

What it accomplished:

- returned the codebase to a cleaner preclaim-free state
- removed a known bad idea from the live tree
- preserved the failed benchmark artifacts as historical evidence

### 13. Fresh release-perf builds and repeated focused reruns

What was done:

- rebuilt fresh binaries
- reran the benchmark matrix and focused rows multiple times after major code changes
- compared against prior artifacts to distinguish correctness regressions from genuine performance movement

What it accomplished:

- established that some fixes only restored the old bad frontier rather than improving it
- identified the difference between "fixed a regression" and "actually moved the performance frontier"
- provided the historical record needed to see which ideas helped a little, helped meaningfully, or actively made things worse

## What Has Worked Versus What Has Not

### What has worked

- fixing benchmark fixture resolution and corpus quality
- fixing the commit-planning regression
- profiling the actual bad row instead of generic workloads
- direct-handle / owned-page fast paths
- some row-cache and redundant bookkeeping reductions
- no-op page-write elision and some rollback hygiene improvements
- reverting the known-bad structural preclaim experiment
- repeatedly rerunning the same focused rows after each major change so false progress is easier to catch

### What has not worked

- broad structural preclaim
- parent-only structural preclaim
- the general intuition that earlier deterministic page claiming would remove the bottleneck
- relying on more measurement without turning the findings into code changes
- keeping the failed structural-preclaim code landed
- assuming that a correctness regression fix is also a performance fix
- assuming that a narrower structural lock scope automatically means a shorter effective convoy

## Broader Technical Failure Modes To Pressure-Test

Even with the evidence already in hand, it is useful to keep a broader failure-mode catalog in mind so future experiments stay grounded.

### 1. Work inflation per logical operation

One SQL insert/update may simply translate into far more engine work than in SQLite:

- more pages touched
- more state tracked
- more copies created
- more checks performed

This is the most basic way to lose to SQLite.

### 2. Hidden serialization despite explicit concurrent design

The engine can claim to be concurrent at the API level while still serializing in practice on:

- parent pages
- allocator metadata
- shared registries
- commit publication

This is how a design can be "concurrent on paper" and still disappoint badly in real workloads.

### 3. Feedback loops between conflict and repair work

The engine may not just lose once when a conflict happens. It may:

- detect a conflict
- repair or restore state
- re-enter the expensive path
- collide again

That turns contention into a positive feedback loop.

### 4. Mature SQLite specialization versus generality tax

SQLite has an enormous advantage in maturity:

- fewer layers
- fewer ownership transitions
- fewer defensive restore paths
- more locally specialized code in exactly the hot operations it cares about

Any generalized or cleaner design in FrankenSQLite has to overcome that constant-factor disadvantage before its concurrency wins can matter.

### 5. Physical-layout sensitivity

The engine may perform acceptably on some page layouts and catastrophically on others. That means fixes must not merely improve an average case; they need to reduce sensitivity to:

- tree depth
- page fullness
- right-edge growth
- allocator state
- wide rows and overflow usage

### 6. Correctness-preserving but throughput-poisoning conservatism

A system can be perfectly correct and still disastrously slow if it preserves correctness through:

- too many barriers
- too much defensive copying
- too many restore paths
- too conservative a conflict surface

One of the core challenges here is to stop paying correctness costs in places where they are not actually needed, without weakening the semantics.

### 7. Work-surface mismatch between logical operations and physical operations

This is one of the most dangerous classes of failure in a page-oriented MVCC engine.

At the SQL level, a benchmark might say:

- "these inserts touch different keys"
- "these writers should commute"
- "these updates are independent"

But the storage engine may translate that into:

- same parent page
- same allocator metadata page
- same right-edge growth path
- same commit/publication hotspot

When that happens, the logical workload description becomes misleading. The benchmark is no longer measuring the idealized operation shape. It is measuring the engine's translation of that shape into page-space. This is likely one of the main reasons the "disjoint inserts" family is such a disaster.

### 8. Local optimizations that worsen global queueing behavior

Some performance ideas can be locally rational and globally harmful.

Examples:

- claiming a shared page earlier to avoid discovering contention later
- holding more structural context to reduce retries inside one transaction
- widening a fast path without carefully modeling what it does to shared ownership duration

The structural preclaim experiments are the clearest example so far. They looked like they would reduce wasted mid-operation work, but globally they worsened queueing and convoy duration.

### 9. Mature-engine asymmetry

SQLite is not merely "another implementation." It is an implementation that has had decades of specialization pressure.

That means FrankenSQLite is not only competing against an algorithmic baseline. It is competing against:

- path length that has been shaved relentlessly
- branch structure shaped by years of benchmark pressure
- highly mature data motion patterns
- narrow hot paths with minimal indirection

This matters because some FrankenSQLite regressions may not come from "bugs" in the ordinary sense. They may come from being 2x or 3x too expensive in many tiny places, which only becomes obvious once compared against SQLite.

### 10. Interaction effects across layers

The worst regressions may not belong cleanly to one subsystem.

Examples:

- a B-tree split decision can increase allocator pressure
- allocator pressure can widen the MVCC conflict surface
- a widened conflict surface can increase retries
- retries magnify the cost of page copies and restore logic
- page copies magnify the importance of VFS and allocator churn

That is why the matrix must be read as a systems problem, not as a hunt for a single bad function.

## Detailed Intervention Ledger

This section is intentionally redundant with some earlier sections. The goal is to make it very easy for an external reviewer to see what was tried, why it was tried, and whether it:

- improved the performance frontier
- merely fixed a regression
- improved correctness without changing speed
- or made performance actively worse

### Phase 1: Benchmark validity and corpus realism

What was done:

- fixed the benchmark harness to resolve the canonical pinned real-database fixtures rather than naive default paths
- expanded the corpus with larger and more realistic databases, especially Agent Mail and related real stores

Why it mattered:

- without this, benchmark results could be distorted by toy or misresolved fixtures
- realistic page layouts are necessary to expose the true structural conflict geometry

What it changed:

- improved confidence in the measurements
- did not directly improve engine speed

### Phase 2: Deep profiling of the real bad rows

What was done:

- generalized the profiling flow so it could target the actual problematic workloads rather than only a generic mixed workload
- captured `perf stat`, `perf report`, internal profile summaries, and workload-specific artifacts for the true hotspots

Why it mattered:

- this moved the work out of the realm of vague suspicion
- it established that the catastrophic row was dominated by the write path, not by the parser or idle cores

What it changed:

- materially improved diagnosis
- did not directly improve throughput

### Phase 3: Row-cache and decode-path cleanup

What was done:

- reactivated or corrected row-cache behavior in the storage cursor path
- reduced redundant decode/materialization work where possible

Why it mattered:

- mixed and single-writer rows were obviously too slow even without severe retry storms
- low-concurrency rows expose these fixed costs sharply

What it changed:

- helped baseline overhead somewhat
- did not solve the flagship concurrent-insert collapse

### Phase 4: Direct-handle and already-owned-page fast-path work

What was done:

- reduced repeated rediscovery of concurrent transaction state
- improved handling when the current transaction already owns a page
- corrected savepoint/rollback behavior so owned pages remain restageable without re-entering stale checks incorrectly

Why it mattered:

- repeated handle lookup and redundant ownership bookkeeping are exactly the kinds of hot-path costs that grow under retry pressure

What it changed:

- this is one of the few interventions that clearly improved the bad row materially
- it moved the focused `disjoint c8` row from catastrophic levels into the rough `684-859 ops/s` band on some trees
- it still left the engine behind SQLite

Category:

- real frontier improvement

### Phase 5: Page-one synthetic tracking cleanup

What was done:

- fixed stale synthetic page-one tracking and related cleanup/restore behavior

Why it mattered:

- page 1 had already been identified as a false conflict surface
- stale state here could create both correctness issues and avoidable conflict amplification

What it changed:

- improved correctness and removed at least one source of false sharing
- not enough by itself to change the overall performance story

Category:

- correctness plus likely small performance help

### Phase 6: Commit-planning regression repair

What was done:

- fixed commit-planning logic that had started looking for pending commit pages after the active transaction handle had already been detached in autocommit flows

Why it mattered:

- this bug could make benchmark runs fail or produce internal errors instead of valid measurements

What it changed:

- restored correct MVCC execution
- returned the benchmark to the old bad frontier
- did not materially improve throughput

Category:

- regression fix, not frontier improvement

### Phase 7: No-op write elision and unchanged-page preservation

What was done:

- added or reinforced logic to skip writes when a page image did not materially change
- preserved original page images more carefully through rollback and restore paths

Why it mattered:

- unnecessary rewrites enlarge the conflict surface and waste I/O/copy work

What it changed:

- reduced some avoidable churn
- directionally correct, but not enough to dominate the overall picture

Category:

- likely small real improvement

### Phase 8: Local leaf-split work

What was done:

- introduced and refined a more local `LeafTable` split path so inserts would not immediately fall into broader sibling-rebalance work
- later fixed a concrete bug where the local split path could fire when the parent lacked room

Why it mattered:

- reducing structural fan-out is one of the few ideas that attacks the problem at the correct architectural level

What it changed:

- directionally promising
- implementation proved delicate
- one version clearly worsened behavior before the parent-capacity gate fix

Category:

- promising direction, not yet validated as a strong frontier improvement

### Phase 9: Structural preclaim experiments

What was done:

- first tried preclaiming a broader structural page set
- then tried narrowing the idea to parent-only preclaim

Why it mattered:

- the hypothesis was that deterministic earlier ownership could reduce mid-operation wasted work

What it changed:

- correctness was fine
- performance got dramatically worse
- these experiments are now valuable mainly because they falsified a tempting intuition

Category:

- actively harmful idea; reverted

### Phase 10: Fresh-eyes audit passes

What was done:

- reread recent changes looking for wrong assumptions, unsafe fast paths, oversized buffer mistakes, and cleanup/reconciliation bugs

Why it mattered:

- without this, the benchmark story can get polluted by hidden correctness breakage or accidental path inflation

What it changed:

- removed several distortions
- increased confidence that the remaining slowness is genuine and systemic

Category:

- correctness and hygiene work; may remove noise from perf results

### Phase 11: Manual revert of structural preclaim

What was done:

- surgically removed the explicit structural preclaim hook and its live call sites without using destructive git rollback

Why it mattered:

- the idea had already been proven harmful
- leaving it landed would contaminate all future benchmark interpretation

What it changed:

- removed a known bad idea from the current tree
- preserved the failed artifacts as historical evidence

Category:

- cleanup of a known-bad performance regression

## What Changed The Frontier Versus What Merely Fixed Regressions

This distinction matters because the project has repeatedly had sessions where something important was fixed, but the performance frontier did not actually move.

### Clear or likely frontier improvements

- direct-handle / already-owned-page fast-path work
- some row-cache and redundant bookkeeping reductions
- no-op write elision / unchanged-page preservation

### Important fixes that mostly restored validity or correctness

- benchmark fixture-resolution and corpus repair
- commit-planning regression fix
- page-one synthetic tracking cleanup
- fresh-eyes audit fixes

### Clearly harmful ideas

- broad structural preclaim
- parent-only structural preclaim

### Still unresolved

- whether local structural-op redesign can produce a large real gain
- how much of the baseline gap is frontend versus storage-path versus data-motion cost
- how much allocator redesign can reduce the "false disjoint" problem

## Best Current Interpretation

The strongest current interpretation is:

- FrankenSQLite does **not** mainly lose because it discovers parent conflicts late.
- FrankenSQLite loses because shared structural pages exist in the first place, and once they are touched, the current machinery around them is too expensive.
- Early acquisition makes this worse because it lengthens the shared critical region.
- Therefore the right target is probably **not** "better early locking."
- The right target on the concurrent-insert side is probably "avoid shared structural mutation most of the time, and when it is unavoidable, make the shared publish window extremely short."
- But that is only half the problem. The single-writer lane and low-concurrency rows also show that the engine has a separate baseline-efficiency deficit versus SQLite.

## Most Promising Future Avenues

### 1. Reduce how often inserts need shared structural mutation at all

This is the most promising direction.

Ideas to pressure-test:

- leave more slack in leaves under concurrent-insert-heavy workloads
- redesign split thresholds for concurrency rather than compactness
- reduce eager parent rewrites
- bias toward structures that keep inserts leaf-local longer

The core idea is: the best shared-page conflict is the one that never happens.

### 2. Turn split/rebalance into an optimistic local plan plus a tiny publish window

This is still only a hypothesis now, not something I have high confidence in yet.

The promising variant would be:

- compute the new leaf/sibling images locally
- validate parent version or shape without holding it early
- acquire the parent only for a short final publish step
- abort and retry if the parent changed underneath

This is very different from the failed "preclaim early and hold" approach.

### 3. Make allocator growth more truly disjoint

This remains important.

Ideas to pressure-test:

- extent or page-range reservation
- per-writer allocator regions
- rowid or page allocation strategies that reduce shared metadata churn

This is especially relevant because page-1 and allocator metadata have already been shown to create false conflict surfaces.

### 4. Continue shaving the core write-page machinery

Even after structure-level fixes, [engine.rs:880](/data/projects/frankensqlite/crates/fsqlite-vdbe/src/engine.rs:880) still looks too expensive.

Promising targets include:

- fewer handle/lock-table/commit-index round trips per page
- less staging/copying per page
- less restore/synthetic-surface cleanup complexity in the common case
- less work for already-owned pages

### 5. Attack the baseline engine gap directly, independent of MVCC

The matrix proves this has to be a first-class track, not a side quest.

Promising targets include:

- reducing `PageData` cloning and ownership churn
- reducing VFS read / buffer normalization / page copy overhead
- reducing per-statement engine setup cost
- reducing parser / compile / record decode / row materialization overhead on mixed workloads
- reducing allocator pressure and transient heap churn in common paths

If this track is ignored, even a perfect concurrent-writer story will still leave FrankenSQLite far behind SQLite on a large chunk of the matrix.

### 6. Revisit commit/publication critical sections after the structural issue is addressed

There are still serialized regions in commit/publication paths. Those are probably not the first-order reason the showcase row fails, but they likely still matter once the bigger conflict problem is addressed.

### 7. Keep measurement focused and adversarial

Measurement is still necessary, but it should be tightly coupled to one concrete code hypothesis at a time. The failed preclaim experiments are a good example of the kind of hard falsification that is actually useful.

## My Current Recommendation

- Keep the structural preclaim experiment reverted.
- Keep the confirmed correctness fix in [connection.rs](/data/projects/frankensqlite/crates/fsqlite-core/src/connection.rs) for commit planning.
- Preserve the direct-handle / owned-page / rollback fixes that materially improved the bad row before the preclaim regression.
- Ask GPT Pro to focus on **two parallel questions**:
  - how to avoid or drastically shorten shared B-tree structural mutation for concurrent inserts
  - how to reduce the broad baseline engine cost that shows up even in single-writer and low-concurrency rows

## Questions I Would Want GPT Pro To Answer

- What concrete B-tree design changes would keep concurrent inserts leaf-local longer without breaking correctness?
- Is there a sound optimistic structural-publish scheme that avoids holding parent pages across page construction?
- How should the allocator or rowid assignment be changed so SQL-level disjoint inserts are also disjoint in page-space terms?
- What parts of [engine.rs:880](/data/projects/frankensqlite/crates/fsqlite-vdbe/src/engine.rs:880) can be radically simplified without weakening correctness?
- Which parts of the broad baseline gap versus SQLite are most likely due to page-copy/staging overhead versus planner/VDBE overhead versus pager/VFS overhead?
- Which currently shared surfaces are fundamental, and which are accidental artifacts of the present implementation?

## What GPT Pro Would Still Need To Know

If I imagine approaching this project fresh, with **only** this report and no direct code access yet, there is still a clear next layer of information I would want before committing to a major redesign. The right goal is not "more random measurement." The right goal is to obtain the **minimum additional information that would most reduce uncertainty about the highest-EV fixes**.

The missing information falls into three buckets:

- exact workload semantics
- exact physical page-touch and retry surfaces
- exact per-operation cost decomposition

Those buckets matter because this project is losing for at least two distinct reasons:

- **conflict amplification** in the concurrent-writer path
- **broad baseline inefficiency** even when contention is not the main issue

The next information requested from the codebase should be designed to separate those two effects cleanly.

### Highest-value missing information, in the order I would want it

### 1. Exact workload definitions for every benchmark family

This is the single most important missing layer.

The benchmark labels are useful, but they are still abstractions. To reason well about the results, GPT Pro would want a short, precise description of what every worker is actually doing in each family:

- how many statements per transaction
- whether each transaction contains only inserts or a read/write mix
- whether inserts are monotonic rowid inserts, random key inserts, or indexed inserts
- whether the workload touches one table or several
- whether secondary indexes are present and updated
- whether reads are point lookups, scans, or index-assisted probes
- whether "disjoint" means disjoint SQL keys only, or also disjoint rowid ranges, or disjoint pages by construction

Without that layer, it is too easy to misread the meaning of a bad matrix cell. For example, a row named `commutative_inserts_disjoint_keys` sounds like the perfect showcase for MVCC, but if those inserts still share upper B-tree pages, right-edge growth, allocator metadata, or secondary indexes, then the workload is only logically disjoint, not physically disjoint.

What I would want in the report is:

- one short subsection per workload family
- pseudo-operational transaction descriptions
- a statement of which tables and indexes participate
- a statement of whether the benchmarked SQL shape is intended to be page-disjoint, merely key-disjoint, or not disjoint at all

### 2. Per-workload page-touch summaries

The next thing GPT Pro would want is a concise mapping from logical operation to physical page classes touched.

This does **not** need to be code. It needs to be an operational summary for each workload family and concurrency tier:

- leaf data pages
- parent/internal B-tree pages
- root pages
- right-edge growth path pages
- page-1 metadata
- freelist / allocator surfaces
- commit / publish metadata surfaces
- read-side snapshot or registry surfaces

The key question is:

- when one benchmark row performs badly, which page classes are actually common conflict surfaces?

That matters because different remedies apply depending on the answer:

- if the main shared surface is the target leaf, the problem is true hot-page contention
- if the main shared surface is the parent or right edge, the problem is structural amplification
- if the main shared surface is page 1 or allocator metadata, the problem is false disjointness
- if the main shared surface is commit/publication, the problem is residual centralization

This information would let GPT Pro distinguish:

- unavoidable conflicts
- accidental implementation-induced conflicts
- false conflicts created by metadata organization

### 3. One-operation path comparison: SQLite vs FrankenSQLite single-writer vs FrankenSQLite MVCC

The report currently explains the architecture broadly, but GPT Pro would still benefit from a very short "what happens during one representative operation" narrative.

Specifically, for:

- one representative insert transaction
- one representative mixed read/write transaction

I would want a step-by-step but high-level comparison:

- what stock SQLite does
- what FrankenSQLite single-writer does
- what FrankenSQLite MVCC does

Not code. Just the logical stages.

This would reveal where FrankenSQLite pays extra work relative to SQLite:

- more planner or execution setup
- more page buffer normalization or copying
- more bookkeeping around write ownership
- more page-surface tracking
- more commit metadata handling
- more restore/retry/cleanup machinery

This kind of side-by-side path explanation is incredibly useful because it turns "FrankenSQLite is slower" into "FrankenSQLite performs these seven extra kinds of work per logical operation."

### 4. Retry-cause taxonomy, not just retry counts

The report already includes retry counts in the matrix, which is helpful, but GPT Pro would want retries broken down by **reason**.

For example:

- retry because target leaf page was already owned
- retry because parent page changed or was busy
- retry because right-edge split path converged
- retry because allocator/page-1 metadata conflicted
- retry because snapshot/version validation failed
- retry because commit/publication surface changed

This distinction matters enormously. A raw retry count of `162` tells us the system is suffering. A cause distribution would tell us where to intervene first.

If most retries come from:

- parent/internal pages, then B-tree structural redesign is the priority
- page 1 / allocator, then allocator redesign is the priority
- snapshot validation, then MVCC state model and publication ordering deserve more scrutiny
- publication surfaces, then the residual centralized publish window is likely larger than currently believed

### 5. Coarse additive cost breakdowns for representative rows

The report contains profiling interpretation, but GPT Pro would still want a more additive decomposition for a few anchor rows.

The most important anchors are:

- `commutative_inserts_disjoint_keys / c1`
- `commutative_inserts_disjoint_keys / c8`
- `hot_page_contention / c8`
- `mixed_read_write / c1`
- `mixed_read_write / c8`

For each of those, I would want an approximate budget for:

- SQL parse / compile / statement setup
- read-side cursor / decode work
- page fetch / cache / normalization
- write-page staging and bookkeeping
- B-tree structure work
- retry and waiting time
- commit / publication work

This does not need to be perfect. Even rough splits would help determine whether the major gains are most likely to come from:

- B-tree design
- MVCC write-path simplification
- allocator redesign
- data-motion reduction
- frontend execution-path reduction

### 6. Fixture structural summaries

The report already says that fixture shape matters, but GPT Pro would want a more explicit profile for each benchmark fixture:

- number of pages
- B-tree depth of the relevant tables and indexes
- approximate leaf occupancy
- right-edge growth tendency
- number of secondary indexes touched by the write workloads
- overflow-page prevalence
- freelist size and allocator state

This would help explain why some rows behave differently across:

- `frankensqlite`
- `frankentui`
- `frankensearch`

It would also help separate:

- algorithmic problems that are fixture-agnostic
- physical-layout problems that depend heavily on existing tree shape

### 7. Copy / allocation / transient-buffer accounting

One broad concern throughout this investigation has been that FrankenSQLite may simply move too many bytes and allocate too much transient memory per operation compared with stock SQLite.

So GPT Pro would want simple accounting such as:

- number of page clones per logical write
- bytes copied per transaction
- number of heap allocations per transaction
- frequency of `malloc`, `memcpy`, `memmove`, or equivalent buffer churn in hot paths
- whether page staging is reusing storage or re-allocating repeatedly

This matters especially because the matrix shows that the single-writer lane is also far behind SQLite. That strongly suggests that concurrency alone is not the whole story.

### 8. Lock-hold and wait-duration distributions

If the system is losing wall-clock time to blocking or convoying, the next useful layer is not just "which page was contended," but also:

- how long the lock or logical ownership was held
- how long other writers waited
- how many wait events occurred per successful transaction
- whether waits were many tiny bursts or fewer long stalls

This is particularly relevant because the failed preclaim experiment demonstrated that simply moving acquisition earlier can make convoying drastically worse. GPT Pro would want hard evidence about hold durations before recommending any broader acquisition strategy.

### 9. Fallback-path and compatibility-path frequency

The report explains that the current runtime is hybrid and compatibility-oriented, but GPT Pro would want to know how often the benchmark actually traverses the intended fast path versus slower transitional logic.

For the benchmarked workloads, I would want to know:

- how often execution goes through the best intended native path
- how often it falls through compatibility-oriented machinery
- whether some workloads disproportionately trigger the slower path
- whether the slower path is structural or incidental

This matters because if a large fraction of the benchmark is still flowing through non-final compatibility logic, then some of the current gap is not an indictment of the long-term architecture so much as an indictment of the current implementation path.

### 10. Commit/publication critical-section timing

The report already notes that commit/publication still contains some centralized regions. GPT Pro would want their approximate timing and frequency so it can assess whether those regions are a second-order issue or a hidden first-order one.

For example:

- duration of pending-commit-surface construction
- duration of commit-index updates
- duration of publish or version-chain publication windows
- how much time is spent under any shared lock or coordination structure during commit

Even if commit/publication is not the dominant cause of the worst `disjoint c8` collapse, it may still materially cap scalability in other rows.

### Additional context GPT Pro would want about prior work

### 11. A compressed attempt ledger with before/after row deltas

The report already contains a rich intervention history, but GPT Pro would benefit from a more compressed summary table:

- hypothesis
- subsystem touched
- representative before row
- representative after row
- result category:
  - real frontier gain
  - regression fix
  - neutral
  - harmful

That table would let a fresh reader avoid re-running dead-end ideas and quickly identify which interventions actually moved throughput versus merely restored correctness.

### 12. One explicit statement of the current authoritative tree and best-known row

A fresh reader would also want a single unambiguous statement of:

- which tree is the current source of truth
- which experiments are historical only
- what the best known focused result is on the current live path
- what the full-matrix source of truth is, even if stale

That helps prevent confusion between:

- old catastrophic rows
- temporary regressions
- reverted experiments
- current known-good but still too-slow behavior

### 13. A clear constraint list for acceptable solutions

Finally, GPT Pro would want the solution constraints stated explicitly in one place.

Examples:

- correctness must be preserved
- concurrent-writer mode must remain on by default
- no regression to SQLite-style global writer serialization
- no weakening of serializable guarantees just to win benchmark rows
- avoid accumulating compatibility or technical-debt shims

Those constraints matter because some superficially attractive performance fixes would simply amount to giving up the project’s purpose.

### Recommended order for the next information-gathering pass

If I wanted the smallest next evidence set that would most improve planning quality, I would gather the following in this exact order:

1. exact workload definitions
2. per-workload page-touch summaries
3. one-operation path comparison across SQLite / Franken single-writer / Franken MVCC
4. retry-cause taxonomy
5. fixture structural summaries
6. coarse subsystem cost breakdowns for anchor rows
7. copy / allocation accounting
8. lock-hold and wait-duration distributions
9. fallback / compatibility-path frequency
10. commit/publication timing

That list is intentionally ordered so that the earliest items answer:

- what the workload *means*
- where it *really collides physically*
- and what kind of *work inflation* is happening

Only after those are known does it make sense to dig deeper into more specialized timing and memory-motion details.

### Why this matters

The risk in a project like this is not just moving too slowly. The risk is moving in the wrong direction because the system’s failures are easy to misdiagnose:

- a workload that looks logically disjoint may not be physically disjoint
- a hot row may be dominated by waiting rather than useful work
- a single optimization that helps one path may worsen global queueing
- a fix that restores correctness may create the illusion of performance progress even when the frontier has not changed

So the point of this section is to define the **next best evidence frontier** for a fresh, high-powered reviewer. It is the shortest path from "rich but incomplete diagnosis" to "high-confidence intervention design."

## Verification Status Of The Current Experiments

Before the revert, the structural-preclaim experiments compiled and passed their own focused tests. That established that they were failed ideas, not trivial build breakage.

After the revert, the current tree has passed:

- `cargo test -p fsqlite-btree test_balance_table_leaf_local_split -- --nocapture`
- `cargo check --workspace --all-targets`
- `cargo clippy --workspace --all-targets -- -D warnings`
- `cargo fmt --all --check`

Those post-revert results should be treated as the source of truth for the current tree. I have not rerun the focused benchmark row after the revert yet, so the performance state after removing the preclaim experiment still needs a fresh measurement.
