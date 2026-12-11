# GATE probe run, main 3e63f0430, 2026-12-10 (release-perf; stock SQLite 3.54.1 live in every probe)

Host thinkstation1 (64 CPUs, kernel 7.0.0-30-generic), governor performance.
- probe A arm `sqlite354`: sha256 `e82be4ba9f1c98b4b44875d635826d97b7c8772d86f7c26d11ba8130ece16d01`, version `3.54.1 2026-10-16 14:45:20 555e07ef33f69a0957d24d8e555b70246`, load at start 7.39, at end 7.28
- probe A arm `head`: sha256 `55e103247f712699e4973419201d1ca608842567633bfd16017a3f9b651656f7`, version `fsqlite 0.6.0`, load at start 7.28, at end 7.09
- probe A arm `sqlite354_end`: sha256 `e82be4ba9f1c98b4b44875d635826d97b7c8772d86f7c26d11ba8130ece16d01`, version `3.54.1 2026-10-16 14:45:20 555e07ef33f69a0957d24d8e555b70246`, load at start 7.09, at end 7.01

## Probe A: user-shape scorecard (5 reps each, wall and CPU median; ratio to stock)

A/A = stock at the end of the run over stock at the start (the band is 0.95-1.05).

| row | stock wall s | fsqlite wall s | wall x | cpu x | A/A wall x | answers equal |
|---|---|---|---|---|---|---|
| bulk_insert_1M_one_txn | 0.4928 | 0.7243 | 1.47 | 1.52 | 1.03 | yes |
| open | 0.0063 | 0.0080 | 1.27 | 1.31 | 0.83 | yes |
| scan_filter_agg | 0.0504 | 0.0140 | 0.28 | 1.01 | 0.99 | yes |
| group_by_1000_groups | 0.2023 | 0.1044 | 0.52 | 0.51 | 0.99 | yes |
| rowid_lookups_200k | 0.3810 | 0.6049 | 1.59 | 1.59 | 1.01 | yes |
| join_1M_to_pk_1000 | 0.1567 | 0.2682 | 1.71 | 1.72 | 1.01 | yes |
| order_by_text_limit10 | 0.0608 | 0.1138 | 1.87 | 1.89 | 0.99 | yes |
| window_row_number | 0.5988 | 0.4341 | 0.72 | 0.72 | 0.99 | yes |
| join_no_index_5k_x_5k | 0.0086 | 0.0105 | 1.22 | 1.25 | 0.93 | yes |
| count_star | 0.0180 | 0.0104 | 0.58 | 1.54 | 1.01 | yes |
| create_index_int_300k | 0.1141 | 0.1988 | 1.74 | 1.66 | 1.10 | yes |
| update_10pct_300k | 0.0917 | 0.1389 | 1.51 | 1.51 | 1.12 | yes |
| delete_14pct_300k | 0.0826 | 0.1338 | 1.62 | 1.50 | 1.15 | yes |
| autocommit_5k_inserts | 0.2834 | 0.3084 | 1.09 | 2.39 | 1.08 | yes |
| txn_1000x10_rows | 0.1231 | 0.1485 | 1.21 | 1.63 | 1.08 | yes |
| memory_script_200k | 0.1496 | 0.2374 | 1.59 | 1.59 | 1.01 | yes |
| multiproc_8x500 | 0.1908 | 0.3683 | 1.93 | 2.49 | 0.89 | yes |

Stock moved outside the A/A band on open (0.83), join_no_index_5k_x_5k (0.93), create_index_int_300k (1.10), update_10pct_300k (1.12), delete_14pct_300k (1.15), autocommit_5k_inserts (1.08), txn_1000x10_rows (1.08), multiproc_8x500 (0.89): the wall ratio of those rows is not decidable from this run.

## Probe B: blocking API vs rusqlite (bundled 3.54.1), ns per op

```
elf_sha256 e86333e0e3d1686298312206b4f30c7c9d02c53168ac55148c1b15440f8cbbf4
workload             fsqlite ns     async ns     stock ns       F/C   Async/C       A/A
point_rowid                2477         2175         3337      0.75      0.65      0.98
point_index               16164        15398         2911      5.55      5.28      1.00
insert_txn                 1248          905          288      4.33      3.14      0.98
insert_autocommit         51053            -        31973      1.70         -      0.98
adhoc_update             145444            -        33037      3.80         -      0.98
```

## Probe C/D (disk)

### C. mt-mvcc-bench (in-process writers, fsqlite/stock throughput; 5 interleaved rounds)

| workload | writers | profile | F wps | stock wps | F/stock [CI95] | A/A [CI95] | verdict | F retried/failed | stock retried/failed | Ir/row F : stock | CPU-s F : stock (CPU/wall) | threads F (writers+helpers, pool) | load start-end |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| bulk_separate | 16 | release-perf | 4083928 | 2303708 | 1.779 [1.768, 2.268] | 1.009 [0.982, 1.087] | >=stock | 0/0 | 0/0 | 7.6k : 4.0k | 0.043 (9.08) : 0.012 (1.63) | [16]+[2], [0] | 4.3-4.5 |
| bulk_separate | 1 | release-perf | 1076309 | 2028175 | 0.546 [0.445, 0.612] | 0.986 [0.915, 1.054] | LOSS | 0/0 | 0/0 | 6.3k : 3.8k | 0.002 (2.06) : 0.001 (1.47) | [1]+[0], [0] | 3.2-3.1 |
| bulk_separate | 2 | release-perf | 1313424 | 2326068 | 0.565 [0.500, 0.669] | 0.951 [0.918, 1.060] | LOSS | 0/0 | 0/0 | 6.5k : 3.8k | 0.005 (3.23) : 0.001 (1.68) | [2]+[0, 1], [0] | 3.2-3.2 |
| bulk_separate | 4 | release-perf | 2344977 | 2309117 | 1.002 [0.848, 1.079] | 0.979 [0.963, 1.030] | ~parity | 0/0 | 0/0 | 6.7k : 3.9k | 0.010 (4.21) : 0.003 (1.71) | [4]+[1, 2], [0] | 3.6-3.7 |
| bulk_separate | 8 | release-perf | 3382315 | 2291082 | 1.463 [1.351, 1.728] | 0.990 [0.965, 1.023] | >=stock | 0/0 | 0/0 | 6.6k : 3.9k | 0.019 (5.88) : 0.006 (1.64) | [8]+[1, 2], [0] | 3.8-3.8 |
| bulk_shared | 16 | release-perf | 341692 | 1500424 | 0.228 [0.174, 0.244] | 1.023 [0.943, 1.056] | LOSS | 571/0 | 0/0 | 24.3k : 5.5k | 0.097 (2.08) : 0.015 (1.40) | [16]+[0, 1], [0] | 4.3-4.3 |
| bulk_shared | 1 | release-perf | 1111573 | 2118806 | 0.521 [0.418, 0.665] | 1.030 [0.913, 1.090] | LOSS | 0/0 | 0/0 | 6.3k : 3.8k | 0.002 (2.18) : 0.001 (1.47) | [1]+[0], [0] | 3.2-3.2 |
| bulk_shared | 2 | release-perf | 620125 | 1910468 | 0.301 [0.035, 0.438] | 1.060 [0.660, 1.274] | UNDECIDED(A/A) | 5/0 | 0/0 | 9.0k : 4.8k | 0.006 (0.38) : 0.002 (1.64) | [2]+[0, 1], [0] | 2.7-2.9 |
| bulk_shared | 4 | release-perf | 466714 | 1925207 | 0.259 [0.212, 0.514] | 0.980 [0.830, 1.865] | LOSS | 33/0 | 0/0 | 10.1k : 4.8k | 0.011 (1.96) : 0.003 (1.51) | [4]+[0], [0] | 3.6-3.6 |
| bulk_shared | 8 | release-perf | 410298 | 1680027 | 0.237 [0.102, 0.276] | 1.055 [0.880, 1.150] | UNDECIDED(A/A) | 156/0 | 0/0 | 39.7k : 5.1k | 0.059 (1.44) : 0.007 (1.45) | [8]+[0, 1], [0] | 3.8-3.8 |
| onerow_separate | 16 | release-perf | 24301 | 32981 | 0.737 [0.625, 1.027] | 1.006 [0.662, 1.414] | ~parity | 190/0 | 0/0 | 274.3k : 17.4k | 4.301 (5.53) : 0.273 (0.73) | [16]+[23, 29], [0] | 4.3-5.1 |
| onerow_separate | 1 | release-perf | 16582 | 26444 | 0.624 [0.605, 0.890] | 1.022 [0.978, 1.086] | LOSS | 0/0 | 0/0 | 76.6k : 16.6k | 0.064 (1.05) : 0.015 (0.40) | [1]+[0], [0] | 2.9-2.9 |
| onerow_separate | 2 | release-perf | 12513 | 29200 | 0.400 [0.368, 0.470] | 0.971 [0.917, 1.097] | LOSS | 0/0 | 0/0 | 180.0k : 16.8k | 0.327 (1.99) : 0.031 (0.49) | [2]+[0, 2], [0] | 3.4-3.6 |
| onerow_separate | 4 | release-perf | 14379 | 36241 | 0.373 [0.321, 0.456] | 0.849 [0.804, 0.989] | UNDECIDED(A/A) | 2/0 | 0/0 | 191.3k : 17.0k | 0.781 (2.52) : 0.064 (0.57) | [4]+[3, 11], [0] | 3.8-3.8 |
| onerow_separate | 8 | release-perf | 18354 | 41603 | 0.433 [0.402, 0.615] | 0.914 [0.690, 1.394] | UNDECIDED(A/A) | 23/0 | 0/0 | 218.8k : 17.2k | 1.751 (3.86) : 0.135 (0.59) | [8]+[17, 20], [0] | 4.1-4.3 |
| onerow_shared | 16 | release-perf | 11827 | 28062 | 0.402 [0.293, 0.484] | 0.887 [0.756, 1.225] | UNDECIDED(A/A) | 6152/0 | 0/0 | 269.6k : 20.1k | 4.259 (2.96) : 0.298 (0.61) | [16]+[20, 33], [0] | 4.0-4.3 |
| onerow_shared | 1 | release-perf | 17090 | 26498 | 0.645 [0.625, 0.771] | 1.008 [0.986, 1.030] | LOSS | 0/0 | 0/0 | 76.6k : 16.6k | 0.062 (1.05) : 0.015 (0.40) | [1]+[0], [0] | 3.0-3.0 |
| onerow_shared | 2 | release-perf | 11218 | 33379 | 0.341 [0.237, 0.379] | 1.009 [0.986, 2.118] | LOSS | 89/0 | 0/0 | 82.2k : 17.1k | 0.137 (0.77) : 0.033 (0.44) | [2]+[0, 1], [0] | 3.1-3.2 |
| onerow_shared | 4 | release-perf | 10429 | 35891 | 0.286 [0.256, 0.355] | 0.965 [0.922, 1.115] | LOSS | 505/0 | 0/0 | 180.6k : 19.2k | 0.645 (1.55) : 0.071 (0.64) | [4]+[0, 1], [0] | 3.8-3.9 |
| onerow_shared | 8 | release-perf | 10686 | 38516 | 0.277 [0.263, 0.308] | 1.070 [0.916, 1.435] | UNDECIDED(A/A) | 2157/0 | 0/0 | 220.9k : 20.8k | 1.649 (2.13) : 0.145 (0.76) | [8]+[15, 16], [0] | 3.8-4.0 |

### D. 8 CLI processes x 500 autocommit INSERTs (throughput ratio = stock wall / fsqlite wall; 5 interleaved reps)

| tables | profile | F wall s | stock wall s | F/stock [min, max] | A/A [min, max] | verdict | rows present | stock integrity_check | error lines F : stock | CPU-s F : stock | threads/process F : stock | Ir/process F : stock | load start-end |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| shared | fsqlite_release_perf | 0.323 | 0.185 | 0.561 [0.553, 0.760] | 0.939 [0.852, 1.070] | UNDECIDED(A/A) | 5/5 (stock 5/5) | 5/5 (stock db 5/5) | 0 : 0 | 0.287 : 0.101 | [2, 3] : [1] | 32.44M : 12.40M | 4.5-4.5 |
| separate | fsqlite_release_perf | 0.301 | 0.201 | 0.669 [0.562, 0.764] | 1.056 [0.939, 1.162] | UNDECIDED(A/A) | 5/5 (stock 5/5) | 5/5 (stock db 5/5) | 0 : 0 | 0.271 : 0.101 | [2] : [1] | 32.68M : 12.50M | 4.6-4.6 |


## Probe C/D (tmpfs)

### C. mt-mvcc-bench (in-process writers, fsqlite/stock throughput; 5 interleaved rounds)

| workload | writers | profile | F wps | stock wps | F/stock [CI95] | A/A [CI95] | verdict | F retried/failed | stock retried/failed | Ir/row F : stock | CPU-s F : stock (CPU/wall) | threads F (writers+helpers, pool) | load start-end |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| bulk_separate | 16 | release-perf | 4332202 | 2332919 | 1.857 [1.820, 1.943] | 1.036 [0.936, 1.081] | >=stock | 0/0 | 0/0 | 6.6k : 3.9k | 0.039 (7.28) : 0.012 (1.54) | [16]+[2, 3], [0] | 4.2-4.2 |
| bulk_separate | 1 | release-perf | 1135254 | 2184417 | 0.492 [0.323, 0.559] | 0.979 [0.926, 1.063] | LOSS | 0/0 | 0/0 | 6.3k : 3.8k | 0.002 (2.00) : 0.001 (1.45) | [1]+[0], [0] | 4.3-4.3 |
| bulk_separate | 2 | release-perf | 1471945 | 2380890 | 0.633 [0.533, 0.691] | 1.040 [0.889, 4.804] | LOSS | 0/0 | 0/0 | 6.5k : 3.8k | 0.005 (3.18) : 0.001 (1.61) | [2]+[0, 1], [0] | 3.5-3.5 |
| bulk_separate | 4 | release-perf | 2397518 | 2490062 | 0.951 [0.834, 1.119] | 1.045 [0.878, 2.275] | ~parity | 0/0 | 0/0 | 6.6k : 3.9k | 0.010 (4.58) : 0.003 (1.57) | [4]+[1], [0] | 3.4-3.4 |
| bulk_separate | 8 | release-perf | 3649242 | 2603111 | 1.401 [1.242, 1.656] | 0.987 [0.932, 1.080] | >=stock | 0/0 | 0/0 | 7.0k : 3.9k | 0.020 (6.19) : 0.006 (1.66) | [8]+[1, 3], [0] | 3.5-3.5 |
| bulk_shared | 16 | release-perf | 320942 | 1577574 | 0.196 [0.192, 0.239] | 1.011 [0.884, 1.018] | LOSS | 579/0 | 0/0 | 24.7k : 5.5k | 0.099 (2.20) : 0.015 (1.38) | [16]+[0, 1], [0] | 4.2-4.2 |
| bulk_shared | 1 | release-perf | 1069917 | 2152385 | 0.495 [0.363, 0.572] | 1.053 [0.945, 1.077] | UNDECIDED(A/A) | 0/0 | 0/0 | 6.2k : 3.8k | 0.002 (2.05) : 0.001 (1.56) | [1]+[0], [0] | 4.4-4.4 |
| bulk_shared | 2 | release-perf | 1008426 | 2047288 | 0.442 [0.330, 0.569] | 0.956 [0.803, 1.549] | LOSS | 5/0 | 0/0 | 9.0k : 3.9k | 0.006 (1.80) : 0.001 (1.68) | [2]+[0, 1], [0] | 3.6-3.6 |
| bulk_shared | 4 | release-perf | 562590 | 2178970 | 0.256 [0.183, 0.396] | 1.171 [0.961, 1.248] | UNDECIDED(A/A) | 31/0 | 0/0 | 16.6k : 4.5k | 0.015 (1.64) : 0.003 (1.53) | [4]+[0, 1], [0] | 3.3-3.4 |
| bulk_shared | 8 | release-perf | 369049 | 1835341 | 0.213 [0.189, 0.232] | 1.001 [0.870, 1.175] | LOSS | 150/0 | 0/0 | 18.1k : 4.7k | 0.034 (1.74) : 0.006 (1.49) | [8]+[0], [0] | 3.5-3.5 |
| onerow_separate | 16 | release-perf | 27986 | 65750 | 0.427 [0.409, 0.467] | 0.701 [0.541, 1.084] | UNDECIDED(A/A) | 153/0 | 0/0 | 265.1k : 16.6k | 4.121 (6.69) : 0.205 (0.82) | [16]+[18, 25], [0] | 4.7-4.6 |
| onerow_separate | 1 | release-perf | 17530 | 81741 | 0.214 [0.202, 0.218] | 0.997 [0.914, 1.067] | LOSS | 0/0 | 0/0 | 76.5k : 16.6k | 0.061 (1.03) : 0.013 (1.03) | [1]+[0], [0] | 3.9-3.9 |
| onerow_separate | 2 | release-perf | 12766 | 66004 | 0.198 [0.180, 0.212] | 1.005 [0.988, 1.056] | LOSS | 0/0 | 0/0 | 173.0k : 16.6k | 0.297 (1.81) : 0.025 (0.85) | [2]+[1, 3], [0] | 3.4-3.4 |
| onerow_separate | 4 | release-perf | 18798 | 61883 | 0.300 [0.290, 0.321] | 0.957 [0.838, 1.059] | LOSS | 0/0 | 0/0 | 197.1k : 16.5k | 0.717 (3.08) : 0.050 (0.80) | [4]+[3, 8], [0] | 3.3-3.6 |
| onerow_separate | 8 | release-perf | 24248 | 65050 | 0.380 [0.332, 0.424] | 1.077 [0.822, 1.214] | UNDECIDED(A/A) | 9/0 | 0/0 | 222.5k : 16.5k | 1.742 (4.81) : 0.101 (0.77) | [8]+[13, 14], [0] | 3.7-4.0 |
| onerow_shared | 16 | release-perf | 14787 | 59320 | 0.238 [0.221, 0.331] | 1.002 [0.760, 1.873] | LOSS | 6569/0 | 0/0 | 275.9k : 18.7k | 4.544 (3.81) : 0.215 (0.63) | [16]+[14, 24], [0] | 4.2-4.4 |
| onerow_shared | 1 | release-perf | 17776 | 81205 | 0.219 [0.217, 0.227] | 1.016 [0.937, 1.062] | LOSS | 0/0 | 0/0 | 76.5k : 16.6k | 0.060 (1.03) : 0.013 (1.02) | [1]+[0], [0] | 4.2-4.4 |
| onerow_shared | 2 | release-perf | 15889 | 64969 | 0.245 [0.217, 0.264] | 1.035 [1.000, 1.183] | LOSS | 81/0 | 0/0 | 81.9k : 17.9k | 0.126 (1.07) : 0.025 (0.84) | [2]+[0, 1], [0] | 3.5-3.5 |
| onerow_shared | 4 | release-perf | 13278 | 61727 | 0.212 [0.182, 0.239] | 1.050 [0.897, 1.402] | UNDECIDED(A/A) | 492/0 | 0/0 | 194.2k : 18.0k | 0.668 (2.05) : 0.051 (0.78) | [4]+[0, 4], [0] | 3.3-3.3 |
| onerow_shared | 8 | release-perf | 14465 | 68185 | 0.228 [0.205, 0.248] | 1.047 [0.801, 1.176] | LOSS | 2053/0 | 0/0 | 226.0k : 18.5k | 1.670 (2.87) : 0.104 (0.85) | [8]+[7, 9], [0] | 3.5-3.5 |

### D. 8 CLI processes x 500 autocommit INSERTs (throughput ratio = stock wall / fsqlite wall; 5 interleaved reps)

| tables | profile | F wall s | stock wall s | F/stock [min, max] | A/A [min, max] | verdict | rows present | stock integrity_check | error lines F : stock | CPU-s F : stock | threads/process F : stock | Ir/process F : stock | load start-end |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|

(probe D was not run on this volume)


## P0 keepers

- bd-multipage-concurrent-update-missing-row-1fc2c: `tests::concurrent_writers_stress_conservation` (fsqlite lib, dev profile, the 512-byte-payload multi-leaf shape) 20/20 passed (stress20_summary.txt; the per-transfer receipts are left out).
- bd-filebacked-mvcc-planning-frontier-zvwzb: `test_filebacked_concurrent_commit_uses_pager_sequence_after_clock_floor_race` (fsqlite-core lib, dev profile) 5/5 passed (zvwzb.txt).
- bd-t16-busy-recovery-qzu9p: T16 showcase (bd_wsw3p t16_fsqlite_outperforms_csqlite_at_16_threads), built and run locally at main 3e63f0430 on 2026-12-11 (rch syncs without .git, so the test's source identity reads `unknown` there): passed, 16-thread per-worker-transaction: median F/C=40.4637x, lower bound (order statistic 7 of 22, >=95% confidence)=22.1720x, threshold=1.0000x, wins=22/22, expected_rows_per_sample=3200. Stock's per-sample throughput is quantized by its busy-handler sleep schedule (4.4k-17.8k ops/s against probe C's 2.3M rows/s on the bulk_separate 16-writer shape), so this row measures lock-wait policy, not engine speed. Provenance and every sample: t16_summary.txt.
