# Part E, breadth: 183 everyday statement shapes on main at 63a61ecc3

`scripts/shape_breadth.py` (22f524e7a) with stock 3.54.1 live in every run. The measure is user instructions of the
shell, without the cost of opening the database and reading a first row. No gate is met: 13 of 183 shapes cost stock's
instructions or fewer.

| Run | Shapes | Median | At or under stock | Over 10x | Over 50x | No answer in 12 s | Steeper than stock | Failed gate 1 |
|---|---|---|---|---|---|---|---|---|
| WAL (`breadth_wal.json`) | 183 | 4.22x | 13 | 47 | 21 | 4 | 20 | 53 |
| DELETE (`breadth_delete.json`) | 183 | 5.89x | 11 | 72 | 23 | 5 | 40 | 82 |
| WAL, `--bound numbered` (`breadth_numbered.json`) | 147 | 4.46x | 11 | 42 | 21 | 4 | 20 | 48 |
| WAL, `--bound anonymous` | 147 | 4.59x | 11 | 44 | 21 | 4 | 20 | 50 |
| WAL, `--bound named` | 147 | 4.47x | 12 | 43 | 21 | 4 | 20 | 49 |

0 wrong answers. thinkstation1 (Threadripper PRO 5975WX), governor `performance`, shared host, databases on ZFS,
2026-12-26 06:31 to 06:36 UTC. Stock d4b2b954.., fsqlite 2e59dc04.. (`release-perf`, x86_64-unknown-linux-gnu, not
stripped).

## What is far from stock (WAL)

- No answer: `in correlated`, `join on or`, `join on range`, `update from`.
- Over 400x, and growing with the table where stock seeks: `recursive tree` 5,930x, `or two indexes` 4,309x (rows
  2,276x), six WITHOUT ROWID shapes 438x to 3,323x, `union order limit` 2,665x, `keyset paging` 644x, `delete in
  row-value subquery` 525x, `like prefix nocase index` 451x.
- 50x to 250x: subqueries that depend on the outer row, and `left join 3`.

## Checks of the probe itself

- Stock as both arms: 183 shapes, ratios 0.9998 to 1.0005, none failed; 147 shapes with `--bound numbered`, 0.9995 to
  1.0021, none failed.
- A slowed arm, the code before the first bd-w4pr1.38 series (bf86ce81f, e1e7ae93..), against `breadth_wal.json` as
  `--baseline`: 62 shapes failed.
- In DELETE mode one fsqlite binary differs from itself by up to three times on a join. Repeat such a row before calling
  it a change.
