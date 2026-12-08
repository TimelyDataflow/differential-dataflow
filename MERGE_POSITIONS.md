# Merge by output positions

The positions merge module was removed from DDIR (`interactive/src/runtime/merge_positions.rs`) by the commit that adds this line; the item merge (`MERGE_ITEMS.md`) replaced it in `CorgiChunk::merge`, and the repro crate keeps its own copy for offline benches.

## Bottom line

Measured: with `CorgiChunk::merge` merging by output positions (7ff9efe1), LDBC SF1 mixed takes 17,448 ms, against 21,639 ms at 9018d09e (−19.4%), 17,168 ms at 1993629c (+1.6%) and 17,778 ms at 697cd04a (−1.9%); SF0.1 is −19.9% against 9018d09e, −0.4% against 1993629c and −3.4% against 697cd04a.
Measured: merge's own time on LDBC SF1 is 3.41 s, against about 9.7 s at 9018d09e (`TIMES_IN_CORGI_MEASUREMENTS.md`).
Measured: on the captured merges the positions merge takes 11.09 ns per input row, against 37.41 for survey plus emission and 8.24 for the plain linear merge; on deep history 6.91, against 20.13 and 4.34.
Measured: on the long-run shape it takes 6.56 ns per row, against 2.34 for survey plus emission, so long runs are 2.8 times slower than before; copying consecutive positions as blocks takes that to 5.77 but makes the captured merges 67% slower (18.54), so it is not in the commit.
Every output matched 9018d09e's merge and the reference plan, row by row and diff by diff; LDBC answers matched; the test suite, difftest and AoC pass.
The initial tick stays about 15% slower than 1993629c, as it was at 9018d09e; that is ingest, not merge.
Since: merge reads its pieces and suffix out in one `into_corgi` call (corgi 3c36b9be), and its readout share on LDBC SF1 falls from 470.8 ms to 89.6 ms (see "Readout in one call").

## What changed

`interactive/src/runtime/merge_positions.rs` is a batch function over corgi's `Heap`, with no DDIR types: two sorted, consolidated values and their diffs in, the merged rows and diffs out as heap values in pieces of at most `TARGET` rows, and the withheld suffix as a side and a row.
Every row gets an expanded output slot, `i + j` for a row at cursor `i` when the other side's cursor is at `j`, as in the rank-merge prototype (`~/Projects/corgi-survey-investigation/survey-probe/rank-merge/src/rank.rs` on mini-00, read, not modified).
Rows are refined field by field in corgi's order: a product's fields in order, and each group still tied is ranked against the other side's.
A leaf is ranked by a two-cursor pass (integers as integers, floats by corgi's order key `corgi::flat::col::key`); a sum or a list, whose order is corgi's own, by binary searches over `Heap::signs`, all groups' searches in one call a step; nothing is sorted.
A row both sides hold has one slot: the row of `a` holds it with the wrapping sum of the two diffs, and a keep mask drops zero sums and the row's second slot; one pass compacts the slots.
The output rows are gathered by position from the two inputs, one `Heap::gather` a piece; the readout (`bridge::to_corgi`) is unchanged here, and one `into_corgi` call since (see "Readout in one call").
`Spans` and `emit_spans` are gone.
Decision: the order of sums and lists is taken from corgi's `Heap::signs` rather than reimplemented, so that it agrees with corgi's sort by construction; this costs a binary search a row for those fields; in LDBC's merges lists occur only in a few small arrangements' keys and in some values (`DISTINCT.md` in the repro crate).
Input that is not consolidated panics, in release builds too, where the merge sees it: rows still tied after the last field with more than one on a side (changed after 7ff9efe1, which summed them).

## Checks

- A new test builds random inputs of six shapes (integer pairs; byte strings with shared prefixes; floats with −0.0, NaN and infinities; sums of an integer and of a product holding a list; lists of products holding strings; units beside bytes), sorts and consolidates each side with corgi, and compares the positions merge with the survey merge it replaces, in one piece and in pieces of three rows, row by row, diff by diff and in the suffix; it also asserts that rows held by both sides occur for every shape.
- In the repro crate, every captured pair and both synthetic shapes: the positions merge's pieces and suffix match 9018d09e's survey merge and `plan::reference_plan`, row by row and diff by diff.
- LDBC SF0.1 and SF1 mixed: 746 reads, the same rows and sha256 in all 8 runs of the 4 arms at each scale.
- Release tests: 418 passed, 0 failed, 11 ignored; debug tests: 418 passed, 0 failed, 11 ignored.
- Difftest (`DIFFTEST_SEED=0 DIFFTEST_CASES=2000`): 2000 passed, 0 refused, 0 failed.
- AoC `run.sh`: 33 of 33 `ok`.

## LDBC

Mixed, authored plans, one worker, on mini-00 (`Mac16,10`, Apple M4, 16 GiB, macOS 26.1); each arm built fresh by `git archive <commit>` and `cargo build --release -p ddir-server`, all with the same resolved `Cargo.lock` (sha256 `983fd19b…`), and run twice, interleaved (`run-mp.sh`, tags `s8a` and `s8b`); ms:

| Arm | SF0.1 wire | SF0.1 tick | SF1 wire | SF1 tick |
|---|---|---|---|---|
| 7ff9efe1 (positions) | 2008.5, 2012.6 | 668.2, 664.1 | 17447.7, 17448.5 | 8470.1, 8502.5 |
| 9018d09e | 2514.1, 2508.9 | 664.6, 662.7 | 21641.3, 21636.0 | 8662.6, 8696.0 |
| 1993629c | 2015.1, 2021.6 | 582.5, 580.7 | 17176.2, 17160.6 | 7356.2, 7349.7 |
| 697cd04a | 2087.0, 2076.0 | 574.7, 575.0 | 17845.9, 17710.4 | 7329.3, 7467.4 |

Binary sha256: 7ff9efe1 `c068696d84a31e4c85c3ad12ce7b9ef07899c3ef299709f6cfd0b08211af6963`, 9018d09e `7e124e5f9cd9f6c88ca017407c0c2153114124e91cc154758354f67794e50637`, 1993629c `643bb92fa2bd2490aca82d3da8b1b5629d4a8932344b85114900aad5767427c8`, 697cd04a `9a8abdf6b4c58c1b6b0aebade06abab7ffc9a347ed76fae9a1ca9b211fc70046`.
A first run of the same arms (tags `s7a`, `s7b`) was started from zsh in the background, which lowers the priority of background jobs; its times were 15 to 25% higher and its two SF1 runs of 7ff9efe1 differed by 23%, so it is not used; the run above was started at normal priority.
The corgi agent's runs and a corgi build were also active on mini-00 during that first run, so lowered priority is not the only cause.

Merge's steps on LDBC, from a measurement-only copy of 7ff9efe1 with step timers (`capture/apply_mp_steps.py` in the repro crate, sha256 `f183888eeca62a744857ef7030e2677799e025b727521d03818d785f894c5dd9`; its SF1 wire time was 17,445 ms), ms:

| Step | SF0.1 | SF1 |
|---|---|---|
| view both chunks | 2.4 | 3.6 |
| walk the shape | 2.7 | 33.1 |
| refine keys | 80.3 | 690.9 |
| refine values | 104.5 | 665.9 |
| refine times | 21.8 | 194.6 |
| tied slots and horizon | 0.5 | 3.3 |
| consolidate (slots, sums, keep mask, compaction) | 49.8 | 517.5 |
| write rows (gather by position, pieces of `TARGET`) | 92.1 | 781.3 |
| write diffs | 4.7 | 52.1 |
| readout (`to_corgi`) | 26.8 | 266.2 |
| suffix copy and readout, and dropping the heap | 2.5 | 205.1 |
| total | 388.1 | 3413.6 |

The readout's second copy is 7.8% of merge at SF1.
The `TARGET` cut is inside "write rows": each piece is one gather.

## Readout in one call

With corgi 3c36b9be, `CorgiChunk::merge` puts its pieces and its suffix (`heap::range` of the survivor) into one product and reads it out with one `bridge::into_corgi` call (`CorgiChunk::read_all`), which consumes the heap and moves out the columns it wrote instead of copying them.
Before, each piece and the suffix were read by `to_corgi`, each column copied again after the gather that wrote it.
The merge itself is unchanged.

Merge's readout share on LDBC SF1 mixed, from the step timers (`capture/apply_mp_steps.py`, which marks `suffix` and `readout and drop` for the new layout), two runs an arm, interleaved, ms:

| Step | before (915dfcc3) | after (3c36b9be) |
|---|---|---|
| readout of the pieces | 278.9, 264.9 | — |
| suffix copy and readout, and dropping the heap | 248.6, 149.2 | — |
| suffix copy | — | 81.8, 81.7 |
| readout of pieces and suffix, and dropping the heap | — | 7.9, 7.8 |
| readout share | 527.5, 414.1 (mean 470.8) | 89.7, 89.5 (mean 89.6) |
| merge, all steps | 3492.9, 3397.0 | 3116.1, 3078.6 |

The freed buffers are now dropped with the chunks that hold them, outside merge, so not all of the 381 ms is saved; the wire times in `INGEST.md` ("Readout in one call") hold both ingest's and merge's change: SF1 16,748 ms before and 16,277 after, means of two untimed runs each.
Arms, builds and checks are as described there.

## Repro

In `~/Projects/corgi-survey-repro` on mini-00 (and `corgi-survey-repro/` here), `src/merge_positions.rs` is this module copied unchanged; it builds with corgi 915dfcc3 alone.
`src/bin/positions.rs` times a whole merge call as `CorgiChunk::merge` makes it (views, merge, readout, suffix copy and readout), the least of 3 runs a process, two processes, interleaved with the rank-merge prototype's binary (run unmodified, `target/release/rank-merge <data> all 3`, sha256 `3dbb7f4d…`), under mimalloc 0.1.52; ns per input row:

| Shape | Positions | With block copy | Readout alone | Linear | Survey + emission |
|---|---|---|---|---|---|
| captured, 150 pairs | 11.09 | 18.54 | 1.06 (10%) | 8.24 | 37.41 |
| long runs | 6.56 | 5.77 | 1.07 (16%) | 4.40 | 2.34 |
| deep history | 6.91 | 11.48 | 0.68 (10%) | 4.34 | 20.13 |

By step on the captured pairs, ns per input row: refine keys 2.46 (three key leaves), values 1.23, times 0.79; consolidate 1.98; write rows 2.75; write diffs 0.19; readout 1.07.
On long runs the same steps take 0.83 (refine), 1.64 (consolidate), 2.71 (write rows) and 1.07 (readout): the positions merge writes a row at a time where survey plus emission copies runs.
Commands:

```text
cd ~/Projects/corgi-survey-repro                     # on mini-00
cargo build --release --bin positions
./target/release/positions data 3 > results/positions-r1.tsv
~/Projects/corgi-survey-investigation/survey-probe/rank-merge/target/release/rank-merge $PWD/data all 3 > results/rank-merge-pos-r1.tsv
# again as -r2, then:
python3 positions_summary.py results/positions-r1.tsv results/positions-r2.tsv -- results/rank-merge-pos-r1.tsv results/rank-merge-pos-r2.tsv
```

LDBC, in `~/Projects/pr-1120` on mini-00 with the repro's `capture/run-mp.sh`, `capture/summarize-mp.py` and `capture/parse-mpstep.py` copied there:

```text
git archive <commit> | tar -x -C r<commit>; (cd r<commit> && cargo build --release -p ddir-server)
python3 apply_mp_steps.py t7ff9efe1 positions_steps.py; (cd t7ff9efe1 && cargo build --release -p ddir-server)
sh -c 'nohup ./run-mp.sh > run-mp.log 2>&1 &'
python3 summarize-mp.py s8a,s8b r7ff9efe1 r9018d09e r1993629c r697cd04a
python3 parse-mpstep.py sf01-bench/t7ff9efe1-m2.log sf1-bench/t7ff9efe1-m2.log
```
