# bd-tbnnt: the public sqllogictest corpus against stock SQLite, live

`slt_differential_runner` (crates/fsqlite-harness/src/bin) runs every record of the sqllogictest
corpus on fsqlite and on stock SQLite 3.54.1 (bundled rusqlite) in the same process. It compares
their answers rendered as the reference runner renders them (I as %lld, R as %.3f, T with "(empty)"
and '@' for non-printables, rowsort/valuesort applied before hashing), and it also checks stock
against the answers recorded in the corpus, which confirms the renderer. Each file runs in its own
child process with fresh `:memory:` connections on both engines. A child is stopped above a resident
memory cap or after a time limit on one record.

## Reproduce

```
git clone --depth 1 https://github.com/gregrahn/sqllogictest.git corpus
# commit c93ac416f05635ff5cc490009add936d9753d01d (2026-10-07), 622 *.test files
(cd corpus && find test -name '*.test' | sort | xargs sha256sum) | sha256sum
# a2c6278a8a31ed2c279572480ec7f08a18afc58b4eba32f14c53967036642531
cargo build -p fsqlite-harness --bin slt_differential_runner --release
target/release/slt_differential_runner --corpus corpus/test --out slt-run --jobs 16 \
    --child-memory-mb 2048 --record-timeout-secs 60
```

The run writes `summary.md` (below), `files.jsonl` (one line per file) and `divergences.jsonl`
(every differing record with both answers). The sqlite.org fossil mirror of the corpus refuses
automated downloads, so this uses the GitHub mirror.

## Run of 2026-12-13

fsqlite 02f9f657e plus bd-18kpr (parser `f(ALL x)`, landed as 21348c570), runner ELF sha256 2fa2115328ad2998, 16 jobs,
92 s wall on csd. The run before bd-18kpr matched 97.790% of records, and all 131,167 of its
fsqlite-error records were `near "ALL"`.

- **Every record on which both engines answered matches**, apart from 9 strict-only records in
  random/select. Their renderings are equal and the values differ only in the sign of a REAL zero
  (`-x` for `x = 0.0` is -0.0 in fsqlite and +0.0 in stock; bd-xth2k).
- **select4.test and select5.test stop at the 2 GiB cap.** These are 6- and 15-table comma joins
  that stock reorders and fsqlite runs in the written order as a nested loop, so they take memory in
  proportion to the cross product (bd-9nh8k). Stock answers select5's record 838 in 0.00 s and
  4.8 MB.
- **Stock disagrees with the recorded answers on 4 records**, all in
  evidence/slt_lang_aggfunc.test. The cause is not investigated here. fsqlite's answers equal
  stock's on all 4, so they are not fsqlite divergences.

Non-vacuity: the same runner built over a mutant whose sorter ignores DESC (`is_desc = false` in
`compare_sorter_rows`; ELF b2f67f4cfc4a9c1a) reports 60,850 result mismatches on the same corpus,
all in index/orderby_nosort (46,676 + 10,506 + 3,668), against 0 for the engine as committed.

- Corpus: `/data/tmp/fsq_work/slt/corpus/test` (gregrahn/sqllogictest c93ac416f056 (2026-10-07), fsqlite 02f9f657e + bd-18kpr ALL fix + runner)
- Oracle: stock SQLite 3.54.1 (bundled rusqlite), live in each file's process
- Per file: fresh `:memory:` connections on both engines; timeout 600 s; stopped above 2048 MiB resident or 60 s on one record; 16 jobs; wall 92 s
- Runner check: stock agrees with the corpus's recorded answers on 4889037 of 4889041 checked records (4 disagree)

Records run on fsqlite: 5934586 (209057 statements, 5725529 queries in the files; 0 not run after an fsqlite panic).

| group | files | done | timeout/crash | fsqlite panic | records | match | pass | result mismatch | strict-only | fsqlite error only | fsqlite ok only | stock vs recorded |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| (top level) | 5 | 3 | 2 | 0 | 5413 | 5413 | 100.000% | 0 | 0 | 0 | 0 | 0 |
| evidence | 12 | 12 | 0 | 0 | 489 | 489 | 100.000% | 0 | 0 | 0 | 0 | 4 |
| index/between/1 | 1 | 1 | 0 | 0 | 10022 | 10022 | 100.000% | 0 | 0 | 0 | 0 | 0 |
| index/between/10 | 6 | 6 | 0 | 0 | 60189 | 60189 | 100.000% | 0 | 0 | 0 | 0 | 0 |
| index/between/100 | 5 | 5 | 0 | 0 | 50615 | 50615 | 100.000% | 0 | 0 | 0 | 0 | 0 |
| index/between/1000 | 1 | 1 | 0 | 0 | 3792 | 3792 | 100.000% | 0 | 0 | 0 | 0 | 0 |
| index/commute/10 | 35 | 35 | 0 | 0 | 345360 | 345360 | 100.000% | 0 | 0 | 0 | 0 | 0 |
| index/commute/100 | 13 | 13 | 0 | 0 | 131591 | 131591 | 100.000% | 0 | 0 | 0 | 0 | 0 |
| index/commute/1000 | 4 | 4 | 0 | 0 | 37370 | 37370 | 100.000% | 0 | 0 | 0 | 0 | 0 |
| index/delete/1 | 1 | 1 | 0 | 0 | 10907 | 10907 | 100.000% | 0 | 0 | 0 | 0 | 0 |
| index/delete/10 | 6 | 6 | 0 | 0 | 61911 | 61911 | 100.000% | 0 | 0 | 0 | 0 | 0 |
| index/delete/100 | 4 | 4 | 0 | 0 | 44015 | 44015 | 100.000% | 0 | 0 | 0 | 0 | 0 |
| index/delete/1000 | 2 | 2 | 0 | 0 | 23762 | 23762 | 100.000% | 0 | 0 | 0 | 0 | 0 |
| index/delete/10000 | 1 | 1 | 0 | 0 | 20347 | 20347 | 100.000% | 0 | 0 | 0 | 0 | 0 |
| index/in/10 | 6 | 6 | 0 | 0 | 60219 | 60219 | 100.000% | 0 | 0 | 0 | 0 | 0 |
| index/in/100 | 5 | 5 | 0 | 0 | 50636 | 50636 | 100.000% | 0 | 0 | 0 | 0 | 0 |
| index/in/1000 | 2 | 2 | 0 | 0 | 22052 | 22052 | 100.000% | 0 | 0 | 0 | 0 | 0 |
| index/orderby/10 | 26 | 26 | 0 | 0 | 261349 | 261349 | 100.000% | 0 | 0 | 0 | 0 | 0 |
| index/orderby/100 | 4 | 4 | 0 | 0 | 40563 | 40563 | 100.000% | 0 | 0 | 0 | 0 | 0 |
| index/orderby/1000 | 1 | 1 | 0 | 0 | 11043 | 11043 | 100.000% | 0 | 0 | 0 | 0 | 0 |
| index/orderby_nosort/10 | 40 | 40 | 0 | 0 | 402082 | 402082 | 100.000% | 0 | 0 | 0 | 0 | 0 |
| index/orderby_nosort/100 | 7 | 7 | 0 | 0 | 71002 | 71002 | 100.000% | 0 | 0 | 0 | 0 | 0 |
| index/orderby_nosort/1000 | 2 | 2 | 0 | 0 | 22083 | 22083 | 100.000% | 0 | 0 | 0 | 0 | 0 |
| index/random/10 | 15 | 15 | 0 | 0 | 150490 | 150490 | 100.000% | 0 | 0 | 0 | 0 | 0 |
| index/random/100 | 2 | 2 | 0 | 0 | 20246 | 20246 | 100.000% | 0 | 0 | 0 | 0 | 0 |
| index/random/1000 | 9 | 9 | 0 | 0 | 37432 | 37432 | 100.000% | 0 | 0 | 0 | 0 | 0 |
| index/view/10 | 8 | 8 | 0 | 0 | 49046 | 49046 | 100.000% | 0 | 0 | 0 | 0 | 0 |
| index/view/100 | 6 | 6 | 0 | 0 | 42738 | 42738 | 100.000% | 0 | 0 | 0 | 0 | 0 |
| index/view/1000 | 1 | 1 | 0 | 0 | 6823 | 6823 | 100.000% | 0 | 0 | 0 | 0 | 0 |
| index/view/10000 | 1 | 1 | 0 | 0 | 10622 | 10622 | 100.000% | 0 | 0 | 0 | 0 | 0 |
| random/aggregates | 130 | 130 | 0 | 0 | 1292350 | 1292350 | 100.000% | 0 | 0 | 0 | 0 | 0 |
| random/expr | 120 | 120 | 0 | 0 | 1200366 | 1200366 | 100.000% | 0 | 0 | 0 | 0 | 0 |
| random/groupby | 14 | 14 | 0 | 0 | 133338 | 133338 | 100.000% | 0 | 0 | 0 | 0 | 0 |
| random/select | 127 | 127 | 0 | 0 | 1244323 | 1244314 | 99.999% | 0 | 9 | 0 | 0 | 0 |
| **all** | 622 | 620 | 2 | 0 | 5934586 | 5934577 | 100.000% | 0 | 9 | 0 | 0 | 4 |

Columns: *result mismatch* = both engines answered and the sqllogictest renderings differ; *strict-only* = renderings equal but a value's storage class or exact value differs; *fsqlite error only* = stock answered, fsqlite raised an error; *fsqlite ok only* = stock raised an error, fsqlite did not.

## fsqlite errors where stock answered (clustered)

| count | message |
|---|---|

## stock errors where fsqlite answered (clustered)

| count | stock message |
|---|---|

## Files that timed out, crashed or panicked

- `/data/tmp/fsq_work/slt/corpus/test/select4.test`: stopped: memory cap: 2074 MiB resident at record 2063: SELECT a3, a2, e1, a9+b9, e4*658+b1, x8   FROM t3, t1, t9, t2, t8, t4  WHERE (e9=245 OR 35=e9 OR 799=e9)    AND c2=374    AND a3=e1    AND b4 in (408,261,877,33)    AND e8 in (874,329,487,242,533,56,203,893)    AND a1 in (380,992,32,189,338,358,161,538) 
- `/data/tmp/fsq_work/slt/corpus/test/select5.test`: stopped: memory cap: 2168 MiB resident at record 838: SELECT x56,x43,x12,x9,x61,x50,x45,x58,x18,x47,x1,x17,x29,x2,x5   FROM t17,t56,t43,t5,t2,t50,t12,t58,t29,t1,t9,t47,t61,t18,t45  WHERE b1=a58    AND a29=b61    AND a2=b18    AND a61=b12    AND a12=b45    AND a9=b17    AND a56=b5    AND b58=a47    AND a2=5    AND a1=b43    AND b29=a17    AND b50=a45    AND b56=a18    AND b47=a5    AND a43=b9 
