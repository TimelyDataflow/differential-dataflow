# Merge by item descent

## Bottom line

Measured: with `CorgiChunk::merge` switched to the item merge, LDBC SF1 mixed takes 16,796 ms of wire time, against 17,377 ms with the positions merge at 7ff9efe1 (−3.3%), and SF0.1 takes 1,909 ms against 1,987 (−3.9%), both on mini-02; the initial tick is unchanged (+0.0% and +0.8%).
Measured: on the captured LDBC SF1 merges the item merge takes 8.65 ns per input row, against 11.05 for the positions merge (7ff9efe1's module) and 8.28 for the plain linear merge; without the readout to corgi values, which the linear merge does not do, it takes 7.61.
Measured: on long runs 2.31 against 6.56 and 4.38; on random distinct keys 6.08 against 7.26 and 5.69; on deep history 5.40 against 6.92 and 4.33.
`CorgiChunk::merge` still calls the positions merge; switching is one line in `interactive/src/runtime/chunk.rs`.
Every output matched 9018d09e's survey merge and the reference plan in the repro, and the positions merge in the tests; LDBC answers matched; the test suite, difftest and AoC pass.

## What changed

`interactive/src/runtime/merge_items/` is a batch function over corgi's `Heap`, with no DDIR types, of the same form as `merge_positions`: two sorted, consolidated values and their diffs in, the merged rows and diffs out as heap values in pieces of at most `piece` rows, and the withheld suffix as a side and a first row.
It builds against corgi alone: at 3c36b9be, DDIR's pin since 2a38ac64, and at 915dfcc3 in the repro.
It reads nothing out: `CorgiChunk::merge` reads its pieces and suffix out with `into_corgi` in one call (2a38ac64) whichever merge it calls.
To switch, `merge_positions::merge(&mut h, &r1, &r2, &d1, &d2, TARGET)` in `CorgiChunk::merge` becomes `crate::runtime::merge_items::merge(&mut h, &r1, &r2, &d1, &d2, TARGET)`; the LDBC arm below is exactly that change.

It is the corgi agent's handoff on mini-00 (`~/Projects/corgi-survey-investigation/survey-probe/rank-merge/src/item_merge/`, read, not modified), ported file by file: the descent (`levels.rs`), its view (`view.rs`), the bit plan (`bits.rs`), the fourth-code writer (`fourth.rs`) and its layout (`survivors.rs`), and the writer's columns (`data.rs`); `nodes.rs` is new.
Each file's header lists what changed from the handoff.
The handoff's range writer is not ported: the corgi agent chose the bits writer (`WRITER_CHOICE.md` there), and nothing was measured with ranges here.

The descent refines items, one field at a time in corgi's order: a run of rows of one side, a group of rows tied on every field so far, and at the last field a run of rows both sides hold.
Each tied group is split by a two-cursor pass with galloping over the field's values; a field that cannot split any group is skipped whole.
The writer packs the items into two presence bits per output position.
With no row on both sides it copies each column into its pieces from the bits.
Otherwise it sums the diffs of the rows both sides hold, turns a match whose sum is zero into a fourth code (neither bit), lays the surviving rows out in their pieces, and copies each column once, straight into its piece.

Decisions:
- Heap values are taken apart once (`nodes.rs`), so that the descent and the writer read columns as plain slices with the heap borrowed; corgi hands out a sum's lanes only through `Heap::map_lanes`, which is called with the identity on a second handle.
- The withheld suffix is not written: the plan keeps the candidate positions before it, and the writer places none of the suffix's rows.
- The contract's release `assert!` is in the descent: where a row both sides hold is tied with a second row on either side, the merge panics with `merge_items::merge: input not consolidated`. With no field at all, each side must hold at most one row.

## Shapes

The handoff held products, units, `i64` and `u8` leaves (the two widths compared as integers), float keys as corgi's reference values store them, and lists of `i64` or `u8` leaves of one width on both sides.
Its own header says sums and other list schemas "would need additional dispatch before use".

| Shape | In the handoff | Added here | Test |
|---|---|---|---|
| products, nested; units | yes | read from heap nodes | six-shape test (all shapes), `merge_items_reads_every_storage` |
| `i64`, `u8`, one width on each side | yes | | six-shape test (integer pairs; units beside bytes) |
| integers held affine | no | written out once | `merge_items_reads_every_storage` |
| floats | as stored keys | the heap's `f64`s compared by `corgi::flat::col::key`, so −0.0 before 0.0 and NaN beyond the infinities by its bits | six-shape test (floats with −0.0, NaN, infinities), `merge_items_agrees_on_long_inputs` |
| lists of `u8` or `i64` (byte strings) | yes | list ends held affine (one stride) | six-shape test (byte strings with shared prefixes), `merge_items_reads_every_storage` |
| lists of integers of two widths | no (panic) | descent widens the byte side once; writer gathers | `merge_items_reads_every_storage` |
| lists of floats | no | descent compares slices of their keys; writer copies slices | `merge_items_agrees_on_long_inputs` |
| lists of a product of one leaf (beside units) | no | compared as lists of that leaf; written by corgi's gather | `merge_items_agrees_on_long_inputs` |
| lists of products, of lists, of sums | no | one field, compared by element position, a row that ends first being less; written by corgi's gather | six-shape test (lists of products holding strings; sums of a product holding a list) |
| sums | no | one field, compared by tag, then by the row in the tag's lane; written by corgi's gather | six-shape test (sums) |
| mixed integer widths across the two sides of one leaf | yes | | `merge_items_agrees_on_long_inputs`, `merge_items_reads_every_storage` |

A sum, or a list of anything but a leaf, is one field whose rows compare by a scalar walk of corgi's order over columns already in hand (`view::Tree`): no batch comparison is called a row at a time, and nothing is searched a row at a time.
A comparison reads each row only as far as its first difference, and the descent compares a row a bounded number of times plus the galloping within its run, as it does for every field.
Its writer gathers such a field by corgi's `Heap::gather`, from a column of each output row's source that the bit writer copies like any other column.
The order agrees with corgi's sort (`flat/kernels/order/sort.rs` at 915dfcc3): sums by tag then lane (`sort_sum`), lists lexicographically with a proper prefix first (`sort_list`, `window_key` for bytes), floats by `key`, integers signed at either width.
No shape needed a corgi change.

## Checks

- The six-shape randomized test next to the positions merge in `chunk.rs` (`merge_positions_agrees_with_the_survey_merge`) now runs the item merge too: integer pairs; byte strings with shared prefixes; floats with −0.0, NaN and infinities; sums of an integer and of a product holding a list; lists of products holding strings; units beside bytes.
  Each output is checked against the survey merge row by row, diff by diff and in its suffix, and against the positions merge piece by piece, in one piece and in pieces of three rows.
- New tests: `merge_items_agrees_on_long_inputs` (up to 2,200 rows a side, word boundaries, batches of tied pairs, a first field shared whole, cancellations, lists of floats, lists of a one-leaf product, bytes on one side and `i64` on the other, pieces of 64 and 100 rows); `merge_items_reads_every_storage` (affine integers, list ends of one stride against ends by column, `i64` lists against `u8` lists); `merge_items_rejects_unconsolidated_input` and `..._on_the_other_side` (`#[should_panic]`); the handoff's two writer tests, on the heap.
- Repro, on mini-00: every captured pair, long runs, deep history and random distinct keys, the item merge's pieces and suffix matched 9018d09e's survey merge and `plan::reference_plan`, row by row and diff by diff.
- LDBC SF0.1 and SF1 mixed: 746 reads, the same rows and sha256 in all 4 runs of the 2 arms at each scale.
- Release tests: 426 passed, 0 failed, 11 ignored; debug tests: 427 passed, 0 failed, 11 ignored (the extra one is the base's debug-only test of the positions merge).
- Difftest (`DIFFTEST_SEED=0 DIFFTEST_CASES=2000`): 2000 passed, 0 refused, 0 failed.
- AoC `run.sh`: 33 of 33 `ok`.
- These four run on mini-02 at the branch's head as committed, where `CorgiChunk::merge` still uses the positions merge.
  With the merge switched (the LDBC arm below), difftest also passed 2000 of 2000 and AoC 33 of 33.

## Repro

On mini-00 (`Mac16,10`, Apple M4), mimalloc 0.1.52, corgi 915dfcc3, rustc 1.95.0, fat LTO, one codegen unit, under `.bench-lock`.
`src/bin/items.rs` makes one merge call as `CorgiChunk::merge` makes it: view both chunks, merge into pieces of 2^20 rows, read each piece out with `bridge::to_corgi`, and copy and read out the suffix.
It times the item merge and the positions merge alternately, 3 calls each per shape, and keeps each one's least; the phases are those of the least call.
The linear merge is rank-merge's binary run unmodified (sha256 `2a72be7a…`, copied aside for the run), `all` for the captured pairs, long runs and deep history and `runs … random` for random distinct keys, alternating with `items` (sha256 `170c020b…`); its time is each pair's least of 3 calls.
The new files are also committed in the repro's own git on mini-00 (326ab47).
Two rounds; ns per input row (both sides):

| Shape | Item merge | Positions (7ff9efe1) | Linear | Item merge without readout |
|---|---|---|---|---|
| captured, 150 pairs | 8.65, 8.64 | 11.05, 11.08 | 8.28, 8.39 | 7.61, 7.60 |
| long runs | 2.31, 2.31 | 6.56, 6.54 | 4.38, 4.38 | 1.24, 1.24 |
| deep history | 5.40, 5.42 | 6.92, 6.97 | 4.33, 4.36 | 4.76, 4.78 |
| random distinct | 6.08, 6.07 | 7.26, 7.31 | 5.69, 5.71 | 5.54, 5.52 |

The item merge's phases, round 1, ns per input row:

| Shape | Descent | Conversion | Write | Readout |
|---|---|---|---|---|
| captured | 4.08 | 0.41 | 3.11 | 1.04 |
| long runs | 0.11 | 0.03 | 1.09 | 1.07 |
| deep history | 1.92 | 0.53 | 2.31 | 0.64 |
| random distinct | 3.45 | 0.62 | 1.47 | 0.54 |

Descent includes taking the heap values apart and the views; conversion is the bit plan and, with rows on both sides, the sums and the fourth code; write is the layout, the copies into the pieces, and the output values in the heap; readout is `to_corgi` of the pieces and the suffix, outside the module, as `CorgiChunk::merge` has it.
"Without readout" subtracts the readout from the total.
The linear merge writes corgi reference values directly and has no heap readout; the item merge's descent, conversion and write together (7.60 on the captured pairs) are its comparable part.
The positions merge's numbers match `MERGE_POSITIONS.md` (11.09, 6.56, 6.91).

Commands:

```text
cd ~/Projects/corgi-survey-repro                     # on mini-00, holding ~/Projects/pr-1120/.bench-lock
cargo build --release --bin items
for r in 1 2; do
  ./target/release/items data 3 > results/items-r$r.tsv
  $RANK_MERGE $PWD/data all 3 > results/rank-merge-items-r$r.tsv
  $RANK_MERGE runs $PWD/data random 3 > results/rank-merge-random-items-r$r.tsv
done
python3 items_summary.py results/items-r1.tsv results/rank-merge-items-r1.tsv results/rank-merge-random-items-r1.tsv \
  results/items-r2.tsv results/rank-merge-items-r2.tsv results/rank-merge-random-items-r2.tsv
```

## LDBC

Mixed, authored plans, one worker, on mini-02 (`Mac16,10`, Apple M4, 16 GiB, macOS 15.6), which nothing else used during the runs; mini-00, where `MERGE_POSITIONS.md` measured, was busy, so compare these arms only with each other.
Each arm was built there fresh by `git archive <commit>` and `cargo build --release -p ddir-server` (rustc 1.95.0, `CARGO_BUILD_JOBS=4`), with the same resolved `Cargo.lock` (sha256 `983fd19b…`), under mimalloc 0.1.52 as DDIR's server has it, and run twice, interleaved, at normal priority (`capture/run-mi.sh`, tags `mi1a` and `mi1b`):
- `r7ff9efe1`: the positions merge, binary sha256 `56c15e805ee59dc59c9ce550d5f94eb0b5693c62949a3f53d3c2b22063b104a5`;
- `i7880331a`: this branch at 7880331a (before its rebase; the module is unchanged by it), with the one line of `CorgiChunk::merge` switched to `crate::runtime::merge_items::merge`, binary sha256 `4cfb42a9733cf625fef67414e03cf1fee4d5f2fab38c52d4efbea15c63d27f8f`.

The item arm's base differs from 7ff9efe1 only in the positions merge's release check (c8f00302) and in files outside the server.
Wire and initial tick, ms:

| Arm | SF0.1 wire | SF0.1 tick | SF1 wire | SF1 tick |
|---|---|---|---|---|
| i7880331a (items) | 1907.0, 1910.5 | 660.9, 659.0 | 16839.4, 16752.9 | 8416.2, 8450.5 |
| r7ff9efe1 (positions) | 1986.1, 1987.8 | 654.3, 654.5 | 17465.0, 17288.7 | 8443.6, 8415.8 |

The positions arm's times on mini-02 are within 1.2% of those on mini-00 in `MERGE_POSITIONS.md` (2010.6 and 17448.1 ms there).
The merge's own time on LDBC was not measured by step here.

Commands, in `~/Projects/pr-1120` on mini-02, with `benchmark.py`, `run-mi.sh`, `summarize-mp.py`, the harness's `base/interactive/bench/ldbc` and the `sf01-bench` and `sf1-bench` request streams copied from mini-00:

```text
git archive 7ff9efe1 | tar -x -C r7ff9efe1                  # on mini-01, copied over
git archive 7880331a | tar -x -C i7880331a                  # then the one-line switch in chunk.rs
(cd r7ff9efe1 && cargo build --release -p ddir-server); (cd i7880331a && cargo build --release -p ddir-server)
./run-mi.sh > run-mi.log 2>&1
python3 summarize-mp.py mi1a,mi1b i7880331a r7ff9efe1
```
