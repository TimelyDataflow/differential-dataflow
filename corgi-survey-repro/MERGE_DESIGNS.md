# Two merge designs on two engines

## Summary

On the 150 captured LDBC SF1 merge inputs, design 1 (survey `(key, val)`, then resolve the shared groups) is faster than design 2 (survey whole rows, then sum the matched diffs) on both engines: it takes 61% (reference) and 64% (flat) of design 2's time, under mimalloc 0.1.52.
Design 1 takes 2167 ms on the reference engine and 2574 ms on flat; design 2 takes 3534 and 4032 ms.
Step a makes the difference: 2a takes 1489 ms more than 1a on the reference engine and 1686 ms more on flat, while 1b takes 122 ms more than 2b on the reference engine and 228 ms more on flat.
All four end in the same merge plan for every pair.
This is a question about DDIR's design; the corgi survey reproduction is `BUG_REPORT.md`.

## The designs

Design 1 is DDIR's merge at 1993629c (`interactive/src/runtime/chunk.rs`, `CorgiChunk::merge`):
- 1a: survey `(key, val)`;
- 1b: resolve the groups both sides hold, all at once and not one group at a time: a group of one row on each side orders its pair by one comparison of times, the other groups' rows are sorted by time within their group, equal times sum their diffs, and zero sums drop.
On the reference engine 1b uses `compare_idx`, `gather_lanes` and `sort_blocks` with the groups as labels, as 1993629c does; on flat it uses `Heap::signs` (through `V::id()`), `Heap::gather` and `Heap::sort_rows` with one segment per group.

Design 2 is DDIR's merge at 9018d09e:
- 2a: survey whole rows `(key, val, time)`;
- 2b: sum the diffs of the rows both sides hold and drop zeros.
On flat 2b gathers the matched diffs, adds them elementwise and compares the sums with zero, as 9018d09e does; on the reference engine it adds them in a loop.

Each ends in the merge plan: the output rows in merge order as (side, row, diff), a row both sides hold once with the summed diff, and zero sums dropped.
The plans of all four must be equal for every pair, or the program panics; building the plan is part of step b, and copying the output is left out.
Unlike DDIR's merge, the plan covers both inputs whole, with no suffix withheld.

## Results

`cargo run --release --bin merge_designs -- data 5` on mini-00; each step's time is the least of 5 runs; flat's view of both sides (rows and diffs) into the heap is timed on its own and took 0.3 ms over all pairs.
Totals over the 150 pairs, step a + step b, ms:

| mimalloc 0.1.52 | Reference engine | Flat |
|---|---|---|
| Design 1 | 1658.5 + 508.9 = 2167.4 | 1958.3 + 615.4 = 2573.7 |
| Design 2 | 3147.4 + 387.0 = 3534.4 | 3644.2 + 387.4 = 4031.6 |

Design 1 is faster on 123 (reference) and 128 (flat) of the 150 pairs.
The plans hold 179,609,767 rows, from 179,647,143 input rows.
The groups both sides hold at `(key, val)` are 89,165,494 of one row on each side and 130 of three or four rows, and none larger; so nearly every shared group takes 1b's one-comparison path.
The 76 pairs from LDBC query ic5 account for most of the time: reference 1358.0 + 420.2 and 2636.6 + 320.9 ms, flat 1486.9 + 508.6 and 2861.3 + 321.7 ms (design 1, then design 2).
Steps a here include turning the survey's runs into tuples, so they are a little above the surveys alone in `BUG_REPORT.md`.

Every pair's times and its shared groups by size are in `results/merge-designs-n5-mimalloc.tsv`.
A first run under the system allocator was dropped: a timing under the system allocator is not data.
The mimalloc numbers came from a throwaway copy of the crate with `mimalloc = "=0.1.52"` added and `#[global_allocator] static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;` appended to `src/bin/merge_designs.rs`.

## Machine and toolchain

As in `BUG_REPORT.md`: mini-00, `Mac16,10`, Apple M4, 16 GiB, macOS 26.1 (25B78); cargo and rustc 1.95.0; corgi at frankmcsherry/WIP rev `915dfcc3f86f9a7cd122d02523544c95e104f81f`.
