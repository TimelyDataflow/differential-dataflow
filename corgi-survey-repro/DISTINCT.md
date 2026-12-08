# Distinct values in the merges of LDBC SF1

## Bottom line

These are measurements only; they do not assess any coding scheme.
Over every merge survey of one LDBC SF1 mixed run at DDIR 9018d09e (3507 calls, 303,925,497 rows), weighted by rows:
- Times: the epoch lane (`time.0`) holds 2 distinct values over both sides for 93% of rows and 1 for the other 7%; the inner lane (`time.1`, 31 million rows) holds 1 to 6.
- Keys: the leading key column (`key.0`, the 64-bit hash DDIR prepends to a compound key; 271 million rows) has a median of 0.23 distinct values per row (p90 0.50).
- Keys, continued: the declared key's fields have far fewer, with medians of 0.0024 (`key.1.0`) and 0.033 (`key.1.1`) distinct values per row; integer keys that are not hashed (`key`, 33 million rows) have a median of 0.24.
- Values: integer values (`val`, 232 million rows) have a median of 0.0002 distinct values per row and a p90 of 0.080; the fields of product values have medians from 0.0009 to 0.0024.
- Runs: in the chunk's sorted order, only the epoch lane has long runs (a median mean run of 841,434 rows); the key fields have median mean runs of 2.3 (`key.0`), 10.6 (`key.1.0`) and 3.8 (`key.1.1`), and values about 1.
Two arrangements of query ic5 hold 67% of the rows, and they differ: in one the hashed key has a median of 0.37 distinct values per row and the value 3 distinct values in every merge; in the other the hashed key has 0.0014 and the value 0.040.

## What was counted

Each merge is two sorted, consolidated chunks, each holding whole rows `(key, val, time)`.
A leaf column is a column of integers (floats are counted by their bits) at a path in that value: a product's fields are `.0`, `.1`, and so on; a list gives its row lengths (`.len`) and its elements (`[]`); a sum gives its tags (`.tag`) and each lane (`|0`, `|1`, ...).
When DDIR hashes a compound key it prepends the hash, so `key.0` is the 64-bit identifier and `key.1` the declared key (for example, `key.1.0` and `key.1.1` for a key `(Int, Int)`); an integer key is not hashed and is the leaf `key`.
`time.0` is the epoch lane and `time.1` the lane of an enclosing iteration.
For each leaf column of each merge: rows on each side; distinct values on each side and over both sides together; min, max and the bits of max − min; and runs of equal adjacent values on each side in the chunk's sorted order (sorted by key, then value, then time).
Every count is exact, by sorting each column.
"Distinct per row" is the distinct values over both sides divided by the rows on both sides; for a list's elements, rows are elements.
The distributions are over merges, each weighted by its rows: the median and p90 are the values at which half and nine tenths of all rows are covered.
"Mean run" is a merge's rows divided by its runs of equal adjacent values, both sides together.

## Two sources

All merges: a `git archive` of DDIR 9018d09e, patched with `capture/apply_capture.py` and `capture/apply_distinct.py` (measurement only, never committed), counts every leaf of both inputs at every merge survey in one LDBC SF1 mixed run, authored plans, one worker, and prints them to the server's log (`results/distinct-all-merges.log`); no pair data is written.
This was cheap: the run took 50 s of wall time, and its measured wire time was 26,973 ms, against about 21,600 ms without the counting.
The captured pairs: the 150 pairs in `data/`, counted by `cargo run --release --bin stats` (`results/stats.tsv`), which also counts distinct whole keys, whole values and `(key, val)` pairs.
The 150 pairs are biased toward large merges: they are the 100 surveys with the largest survey times plus a seeded sample of 50 others (see `BUG_REPORT.md`), so they hold 179,647,143 of the run's 303,925,497 rows, mostly from a few arrangements.
`python3 distinct_summary.py results/stats.tsv results/distinct-all-merges.log` prints every summary here, and more leaves (`results/distinct-summary.txt`).

## All merges, per leaf column

Leaf columns with at least 10 million rows, over all 3507 merge surveys:

| Leaf | Merges | Rows | Distinct per row: median | p90 | max | Bits: median | max | Mean run: median | min |
|---|---|---|---|---|---|---|---|---|---|
| key | 1525 | 32,592,359 | 0.2369 | 1.0000 | 1.0000 | 42 | 46 | 2.16 | 1.00 |
| key.0 | 1982 | 271,333,138 | 0.2296 | 0.5000 | 1.0000 | 62 | 64 | 2.34 | 1.00 |
| key.1.0 | 1911 | 271,331,986 | 0.0024 | 0.0075 | 1.0000 | 46 | 46 | 10.61 | 1.00 |
| key.1.1 | 1893 | 270,819,874 | 0.0331 | 0.0850 | 1.0000 | 42 | 46 | 3.77 | 1.00 |
| key.1.2 | 465 | 11,973,436 | 0.0122 | 0.2603 | 1.0000 | 46 | 46 | 1.69 | 1.00 |
| time.0 | 3507 | 303,925,497 | 0.0000 | 0.0000 | 1.0000 | 1 | 5 | 841,434 | 1.00 |
| time.1 | 1115 | 30,924,771 | 0.0000 | 0.0001 | 1.0000 | 2 | 3 | 8.32 | 1.00 |
| val | 1200 | 232,374,933 | 0.0002 | 0.0803 | 1.0000 | 8 | 62 | 1.00 | 1.00 |
| val.0 | 1260 | 44,639,919 | 0.0010 | 0.0050 | 0.9259 | 46 | 46 | 1.03 | 1.00 |
| val.1 | 1069 | 47,864,712 | 0.0024 | 0.2535 | 0.9811 | 37 | 62 | 1.12 | 1.00 |
| val.2 | 571 | 16,141,013 | 0.0009 | 0.0700 | 1.0000 | 37 | 62 | 16.22 | 1.00 |
| val[] | 125 | 15,900,597 | 0.0000 | 0.0002 | 0.5714 | 7 | 44 | 1.05 | 1.00 |
| val.0[] | 72 | 33,847,560 | 0.0000 | 0.0000 | 0.3889 | 8 | 44 | 1.02 | 1.00 |
| val.1[] | 197 | 60,862,872 | 0.0000 | 0.0001 | 0.5000 | 7 | 8 | 1.04 | 1.00 |

Distinct values over both sides of a merge, as a share of all rows: `time.0` has 1 distinct value for 6.9% of rows and 2 for 93.1%; `time.1` has 1 for 1.6%, 2 for 26.6%, 3 for 40.1%, 4 for 8.9%, 5 for 10.4% and 6 for 12.4%.
A max of 1.0 distinct per row comes from small merges, of one or a few rows.

## All merges, by arrangement

The six arrangements with the most rows; an arrangement is a spine's operator address, with the DDIR program that installed it.

| Program | Arrangement | Merges | Rows | Leaf | Distinct per row: median | p90 | max | Bits: median | Mean run: median |
|---|---|---|---|---|---|---|---|---|---|
| ic5 | `spine@[13, 28]` | 66 | 102,135,948 | key.0 | 0.3657 | 0.4594 | 0.7320 | 62 | 2.18 |
| | | | | key.1.0 | 0.0038 | 0.0076 | 0.0118 | 46 | 2.18 |
| | | | | key.1.1 | 0.0390 | 0.0780 | 0.1121 | 42 | 2.18 |
| | | | | val | 0.0000 | 0.0000 | 0.0000 | 2 | 1.00 |
| | | | | time.0 | 0.0000 | 0.0000 | 0.0000 | 1 | 1,048,576 |
| ic5 | `spine@[13, 49]` | 66 | 102,135,948 | key.0 | 0.0014 | 0.0028 | 0.0029 | 62 | 364.47 |
| | | | | key.1.0 | 0.0013 | 0.0025 | 0.0026 | 46 | 364.47 |
| | | | | key.1.1 | 0.0000 | 0.0000 | 0.0000 | 2 | 663.66 |
| | | | | val | 0.0403 | 0.0805 | 0.1181 | 42 | 1.00 |
| | | | | time.0 | 0.0000 | 0.0000 | 0.0000 | 1 | 1,048,576 |
| ic14 | `spine@[22, 25]` | 8 | 14,943,696 | key.0 | 0.0150 | 0.0150 | 0.0150 | 64 | 33.40 |
| | | | | key.1.0 | 0.0000 | 0.0000 | 0.0000 | 2 | 50.02 |
| | | | | key.1.1 | 0.0050 | 0.0050 | 0.0050 | 46 | 33.40 |
| | | | | val.0 | 0.0050 | 0.0050 | 0.0050 | 46 | 1.00 |
| | | | | val.1 | 0.0000 | 0.0000 | 0.0000 | 8 | 1.11 |
| ic14 | `spine@[22, 18, 8]` | 88 | 9,697,904 | key.0 | 0.0977 | 0.2075 | 1.0000 | 64 | 5.18 |
| | | | | key.1.0 | 0.0000 | 0.0000 | 0.0429 | 2 | 7.77 |
| | | | | key.1.1 | 0.0341 | 0.0720 | 0.8571 | 46 | 5.18 |
| | | | | val | 0.0002 | 0.0003 | 0.0857 | 8 | 1.01 |
| | | | | time.1 | 0.0000 | 0.0000 | 0.0286 | 3 | 18.27 |
| ic12 | `spine@[20, 38]` | 8 | 5,161,704 | key.0 | 0.3858 | 0.3887 | 0.3887 | 64 | 1.30 |
| | | | | key.1.1 | 0.1941 | 0.3725 | 0.3725 | 42 | 1.30 |
| | | | | val.0 | 0.0010 | 0.0019 | 0.0019 | 46 | 1.05 |
| | | | | val.1 | 0.2535 | 0.4865 | 0.4865 | 42 | 1.00 |
| graph | `spine@[1, 35, 8]` | 4 | 4,507,695 | key.0 | 1.0000 | 1.0000 | 1.0000 | 64 | 1.00 |
| | | | | key.1.0 | 1.0000 | 1.0000 | 1.0000 | 42 | 1.00 |
| | | | | key.1.1 | 0.5063 | 0.5506 | 0.8387 | 42 | 1.00 |
| | | | | time.1 | 0.0000 | 0.0000 | 0.0000 | 2 | 4.28 |

Each arrangement's other leaves (`time.0` of ic14, ic12 and graph; `key.1.0` of ic12) are in `results/distinct-summary.txt`.
In `spine@[13, 28]` the value takes 3 distinct values over both sides in each of its 66 merges; in `spine@[13, 49]` the second key field takes 3 in each of its 66.

## The captured pairs

Over the 150 captured pairs, per leaf column, weighted by rows (biased toward large merges, as above):

| Leaf | Pairs | Rows | Distinct per row: median | p90 | max | Bits: median | max | Mean run: median |
|---|---|---|---|---|---|---|---|---|
| key | 25 | 4,739,756 | 0.5000 | 0.5000 | 1.0000 | 42 | 46 | 1.00 |
| key.0 | 125 | 174,907,387 | 0.0150 | 0.3659 | 1.0000 | 62 | 64 | 33.40 |
| key.1.0 | 122 | 174,907,299 | 0.0013 | 0.0038 | 0.5000 | 46 | 46 | 50.02 |
| key.1.1 | 122 | 174,907,299 | 0.0050 | 0.0425 | 1.0000 | 42 | 46 | 33.40 |
| time.0 | 150 | 179,647,143 | 0.0000 | 0.0000 | 1.0000 | 1 | 5 | 1,048,576 |
| val | 93 | 151,439,963 | 0.0046 | 0.0406 | 0.6667 | 42 | 62 | 1.00 |
| val.0 | 38 | 26,297,576 | 0.0050 | 0.0050 | 0.5000 | 46 | 46 | 1.00 |
| val.1 | 37 | 25,480,678 | 0.0000 | 0.2535 | 0.5000 | 8 | 46 | 1.11 |

Whole columns over the captured pairs, distinct per row, weighted by rows:

| Column | Both sides: median | p90 | max | One side: median | p90 | max |
|---|---|---|---|---|---|---|
| whole keys | 0.0150 | 0.3660 | 1.0000 | 0.0299 | 0.7320 | 1.0000 |
| whole values | 0.0265 | 0.0487 | 0.8333 | 0.0531 | 0.0974 | 1.0000 |
| `(key, val)` | 0.5000 | 0.5000 | 1.0000 | 1.0000 | 1.0000 | 1.0000 |

On one side, every `(key, val)` occurs once for the median and the p90 row; over both sides, the same `(key, val)`s occur on both sides, so `(key, val)` has 0.5 distinct per row there.
For example, pair 2370 (ic5, `spine@[13, 28]`, 1,048,576 rows a side): 767,435 distinct whole keys on each side and over both, 3 distinct values, 1,048,576 distinct `(key, val)` pairs on each side and over both; `time.0` is 58 on one side and 59 on the other.

## How to run

```text
cd ~/Projects/corgi-survey-repro                       # on mini-00
cargo build --release
./target/release/stats data > results/stats.tsv
# every merge, in ~/Projects/pr-1120 with capture/*.py copied there:
git archive 9018d09e | tar -x -C dist9018d09e          # from the DDIR repository, into a new directory
python3 apply_capture.py dist9018d09e && python3 apply_distinct.py dist9018d09e ~/Projects/corgi-survey-repro
(cd dist9018d09e && cargo build --release -p ddir-server)
python3 benchmark.py sf1-bench --run dist9018d09e d1
grep -E "^(SPINE|SURVEY|DISTINCT)" sf1-bench/dist9018d09e-d1.log > ~/Projects/corgi-survey-repro/results/distinct-all-merges.log
python3 distinct_summary.py results/stats.tsv results/distinct-all-merges.log
```

Machine: mini-00, `Mac16,10`, Apple M4, 16 GiB, macOS 26.1 (25B78); cargo and rustc 1.95.0; corgi at frankmcsherry/WIP rev `915dfcc3f86f9a7cd122d02523544c95e104f81f`.
