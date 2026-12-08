# Where merge's work after the survey goes, at 9018d09e

## Bottom line

Measured: on the captured LDBC SF1 pairs, the work after the survey is 2.70 s, and 89% of it is three steps whose cost follows the number of runs, not the bytes copied: `gather_spans` for rows (1.48 s), building `Spans` (0.66 s) and `gather_spans` for diffs (0.27 s).
Measured: on these pairs every survey run is one row (178.3 million runs for 178.6 million output rows), and `gather_spans` copies rows at 8.2 ns a row, against 0.9 ns a row on a shape whose runs are 4096 rows long.
Measured: the readout's second copy (`bridge::to_corgi`) costs 1.0 to 1.1 ns a row on both shapes: 181 ms of 2.70 s (7%) on the captured pairs, and 1.17 of 2.3 ms (about half) on the long-run shape; a moving readout (`into_corgi`) takes 0.4 ms for all captured pairs.
Measured: per survey input row, the repro's work after the survey (15.0 ns) matches DDIR's on LDBC SF1 at 9018d09e (4.5 s over 303.8 million rows, 14.8 ns).
My reading: with LDBC's shape the cost is per run, so a fix must make one-row runs cheap, in `Spans` and in `gather_spans`; on long runs the readout copy is half the cost, so a fix must not make long runs worse, and removing the second copy pays off there.

## What was measured

The binary `emission` (`src/bin/emission.rs`) follows `CorgiChunk::merge` at 9018d09e (`interactive/src/runtime/chunk.rs`, with `Spans`, `emit_spans` and `CorgiChunk::read`) from the views to the merged chunks' `Value`s, and times each step:
- `view`: both sides' rows and diffs viewed into a new `Heap`;
- `survey`: `Heap::survey` over whole rows;
- `suffix_find`: the trailing run of rows one side holds, withheld;
- `sums`: the matched rows' diffs gathered, added and tested against zero, and the mask read;
- `spans`: building `Spans` from the runs, cut at `TARGET` (2^20 rows) as merge cuts them;
- `gather_rows` and `gather_diffs`: `gather_spans` for each piece's rows and diffs;
- `readout`: `bridge::to_corgi` for each piece's rows and diffs, and the split of the rows into their fields, as `CorgiChunk::read` does;
- `suffix_copy` and `suffix_readout`: the withheld rows copied and read out;
- `drop_heap`.
Each step's time is the least of 5 runs.
The allocator is mimalloc 0.1.52, as in DDIR's server.
Every output, emitted and withheld, is checked row by row and diff by diff against an independent merge, design 1's plan on corgi's reference engine (`plan::reference_plan`, as DDIR's merge at 1993629c forms it); the program panics on a mismatch, and none occurred.
Bytes are corgi's byte-encoding length (`corgi::bytes::length_in_bytes`) of what each step copies; `gather_spans` writes, and the readout copies again, the same columns.

## Shapes

Captured: the 150 LDBC SF1 pairs in `data/` (see `BUG_REPORT.md`): 179,647,143 input rows, 73.5% of the merge survey time of the run they came from.
Long runs: built from captured pair 2370 (ic5, 1,048,576 rows on each side, the same `(key, val)`s in the same order, at different times) by `long_runs` with blocks of 4096 rows by position.
The first side keeps its rows in even blocks (524,288 rows).
The second side keeps its own rows in odd blocks and also holds the first side's row at the start of each even block (524,416 rows); that row's diff is the negation in every other even block, so it cancels, and the same diff in the others.
Its survey reports 383 runs: runs of 4095 rows of the first side and 4096 rows of the second, between one-row runs both sides hold.
No captured pair has long runs at scale: the largest pairs with a mean run over 4 rows hold 11,093 and 117,771 rows (pairs 1273 and 2056, mean run 8.3 rows), and one pair has 1,048,576 rows against 1.

## Per step, captured pairs (totals over 150 pairs)

178,344,643 survey runs (after the withheld run), 178,325,955 spans, 235 pieces, 178,560,982 output rows and 1,048,785 withheld rows.

| Step | ms | ns per run | ns per output row | Bytes |
|---|---|---|---|---|
| survey (for reference) | 3391.5 | 19.0 | 19.0 | |
| suffix_find | 0.0 | 0.00 | 0.00 | |
| sums | 109.3 | 0.61 | 0.61 | |
| spans | 657.1 | 3.68 | 3.66 | |
| gather_rows | 1477.8 | 8.29 | 8.23 | 6,700,664,512 |
| gather_diffs | 270.9 | 1.52 | 1.51 | 1,428,493,496 |
| readout | 181.2 | 1.02 | 1.01 | 8,129,158,008 (rows and diffs) |
| suffix_copy | 1.2 | 0.01 | 0.01 | 50,375,984 |
| suffix_readout | 1.2 | 0.01 | 0.01 | 50,375,984 |
| drop_heap | 0.0 | 0.00 | 0.00 | |
| after the survey | 2698.8 | 15.13 | 15.03 | |

One of these pairs, 2370 (2,097,151 runs and output rows): survey 51.8 ms; sums 1.3, spans 7.4, gather_rows 16.8, gather_diffs 3.2, readout 2.2 ms.
Two other runs of the same build gave 2667.9 and 2704.1 ms after the survey, with every step within 2% of the table.

## Per step, long runs

383 survey runs, 319 spans, 1 piece, 1,044,416 output rows and 4096 withheld rows.

| Step | ms | ns per run | ns per output row | Bytes |
|---|---|---|---|---|
| survey (for reference) | 0.059 | 154 | 0.06 | |
| suffix_find | 0.000 | 0.00 | 0.00 | |
| sums | 0.002 | 4.35 | 0.00 | |
| spans | 0.002 | 3.92 | 0.00 | |
| gather_rows | 0.922 | 2407 | 0.88 | 41,776,824 |
| gather_diffs | 0.183 | 479 | 0.17 | 8,355,352 |
| readout | 1.165 | 3043 | 1.11 | 50,132,176 (rows and diffs) |
| suffix_copy | 0.006 | 14.5 | 0.01 | 196,816 |
| suffix_readout | 0.004 | 9.8 | 0.00 | 196,816 |
| drop_heap | 0.000 | 0.11 | 0.00 | |
| after the survey | 2.3 | | 2.2 | |

## The readout's second copy

Measured with a throwaway build of the same binary against a patched copy of corgi 915dfcc3 whose `bridge::into_corgi` is `pub` (the one-line change `pub(crate) fn into_corgi` to `pub fn into_corgi` in `corgi/src/flat/bridge.rs`), with the feature `moving_readout`; that copy is not the crate's dependency.
For each pair, every piece's gathered rows and diffs are read out as one product, by `to_corgi` followed by dropping the heap, and, from a second heap built the same way, by `into_corgi`, which moves the columns the heap wrote; the two results are checked equal, and each time is the least of 5.

| Shape | `to_corgi` and drop | `into_corgi` |
|---|---|---|
| captured, all pairs | 189.5 ms | 0.4 ms |
| long runs | 1.14 ms | under 0.005 ms |

The same throwaway build measured the `spans` step at 1070.0 ms on the captured pairs, against 652.0 to 658.1 ms in three runs of the crate's own build, though the source of that step is the same; its other steps were within 2% of the table.

## Against LDBC

On LDBC SF1, DDIR's per-step timers measured merge's work after the survey at 4.5 s at 9018d09e and 1.7 s at 1993629c (`TIMES_IN_CORGI_MEASUREMENTS.md`, section 2, mini-01 worktree); at 9018d09e that was pair sums 143 ms, spans 1421 to 1432 ms, and gather and readout 2907 to 2921 ms, over 303.8 million surveyed rows.
Per surveyed row that is 14.8 ns at 9018d09e and 5.7 to 5.8 ns at 1993629c (1714 and 1745 ms over 299.4 and 303.4 million rows); the repro measures 15.0 ns per input row at 9018d09e's emission on the captured pairs.
By step, per surveyed row: spans 4.7 ns in DDIR against 3.7 ns here; gather and readout 9.6 ns in DDIR against 10.8 ns here.
The repro has no 1993629c emission to compare; `MERGE_DESIGNS.md` measures that design's step after the survey only up to its merge plan, without copying.

## My reading

This section is my interpretation, not a measurement.
On LDBC's merges almost every run is one row, because updates and their retractions share `(key, val)` and differ in time, so a whole-row survey reports a run per row; every per-run cost then becomes a per-row cost.
The two per-run costs are DDIR's `Spans` builder (3.7 ns a run: five pushes and a cut test) and corgi's `gather_spans` with one-row spans (8.2 ns a row against 0.9 ns a row in 4096-row spans), and together they are about 80% of the work after the survey.
The bytes themselves are cheap: the readout copies every byte again at about 1 ns a row, and `gather_spans` on long spans runs at the same rate.
So a fix for LDBC's shape should make a one-row run cost about what a row costs to copy, either by a gather that takes rows one by one (as 1993629c's `gather_lanes` with tags and offsets did) when runs are short, or by a cheaper span gather and span builder; which one is a question to measure, not settled here.
On long runs the readout's second copy is half of the remaining cost, so a moving readout (or no readout, as slab-backed chunks would have) matters there, while on LDBC's shape it is 7%.
Any change should be measured on both shapes, since a per-row gather that suits LDBC would copy long runs a row at a time.

## How to run

```text
cd ~/Projects/corgi-survey-repro          # on mini-00
cargo build --release
./target/release/emission data 5 > results/emission-n5.tsv
```

The moving readout, in a throwaway copy (as run, in `~/Projects/pr-1120` on mini-00):

```text
cp -R ~/.cargo/git/checkouts/wip-79dc0ef9158dee05/915dfcc corgi-915dfcc3-pub-into-corgi
sed -i '' 's/pub(crate) fn into_corgi/pub fn into_corgi/' corgi-915dfcc3-pub-into-corgi/corgi/src/flat/bridge.rs
mkdir emission-moving && cp -R ~/Projects/corgi-survey-repro/{src,Cargo.toml,Cargo.lock} emission-moving/
printf '\n[patch."https://github.com/frankmcsherry/WIP"]\ncorgi = { path = "../corgi-915dfcc3-pub-into-corgi/corgi" }\n' >> emission-moving/Cargo.toml
cd emission-moving && cargo build --release --features moving_readout --bin emission
./target/release/emission ~/Projects/corgi-survey-repro/data 5 > ~/Projects/corgi-survey-repro/results/emission-moving-readout-n5.tsv
```

Machine: mini-00, `Mac16,10`, Apple M4, 16 GiB, macOS 26.1 (25B78); cargo and rustc 1.95.0; corgi at frankmcsherry/WIP rev `915dfcc3f86f9a7cd122d02523544c95e104f81f`; mimalloc 0.1.52.
