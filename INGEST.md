# Where ingest's time goes

## Bottom line

Since: consolidation is now one pass over the sort's runs, and on LDBC SF1 mixed it takes 2.71 ns a row in the initial tick, against 5.10 before (53aec021) and 3.24 at 1993629c; the tick takes 8,026 ms, against 8,499 and 7,311 (see "Consolidation in one pass").
Sort: flat's packing fires, but on these rows it costs more than it saves: with packing turned off, `sort_rows` in the initial tick takes 17.16 ns a row against 18.03 with it, and 1993629c's sort takes 15.69 (see "Sort: does packing fire?").
Readout: with corgi 3c36b9be, ingest reads its result out in one `into_corgi` call, which moves the columns the heap wrote instead of copying them; its readout takes 6.05 ns a row in the initial tick against 7.08 before, and LDBC SF1 mixed takes 16,277 ms against 16,748 (see "Readout in one call").
Since: that readout is 95.6% `flat_all`, the gather that resolves the rows' route; nothing is copied out, and corgi's copy-every-column fallback never fires (`BRANCH_STATUS.md`, "Ingest's readout, split").

Measured on LDBC SF1 mixed: the initial tick takes 8,507 ms at the branch head (c8f00302) and 7,276 ms at 1993629c, 1,231 ms (16.9%) more, and ingest accounts for 1,111 ms of that.
Measured: three of ingest's steps account for the difference in the initial tick: the readout (+410 ms, 6.88 against 4.36 ns a row), the sort (+381 ms, 18.18 against 15.84 ns a row, counting 1993629c's time-word packing with its sort) and consolidation (+307 ms, 5.09 against 3.20 ns a row).
Measured: concatenating blocks (−15 ms), presenting keys (+28 ms), `hold_wide`, the views and dropping the heap together change the tick by less than 20 ms.
The other 120 ms of the tick's difference are outside ingest, and these timers do not see them.
The timers explain the difference, so ingest's inputs were not captured.
No ingest code changed.

## Steps, and how they map

At the head (c8f00302), ingest is `CorgiChunk::from_columns` and the chunker's `flush`, on one heap each:
- `view`: the blocks', or the columns', views into the heap, and the diffs as a borrowed leaf;
- `concat`: the key, value and time blocks end to end (`heap::concat`, a `gather_spans`; `flush` only);
- `present_key`: corgi's `hash_rows` prepended to a compound key, or an integer key widened (`heap::present_key`; `flush` only);
- `hold_wide`: an integer value held as `i64`s;
- `sort`: `Heap::sort_rows` over the rows `(key, val, time lanes)`;
- `consolidate`: `heap::consolidate`: the diffs gathered by the permutation, summed by run as the rows of a list, compared with zero and filtered;
- `readout`: the kept rows as a route (`route_to`), read out by `bridge::to_corgi`, which resolves the route by a gather and copies every column again;
- `drop heap`.

At 1993629c the same calls run on corgi values:
- `concat`: `concat_blocks` (corgi's `gather_lanes`) for keys, values and times, and `ColTimes::from_value`; maps to `concat`;
- `present_key`: `corgi::hash` prepended, or the key widened; maps to `present_key`;
- `hold_wide`: maps to `hold_wide`;
- `time_words`: the time lanes packed into sort words; with `sort`, maps to the head's `sort`;
- `sort`: corgi's `sort_blocks` over `(key, val, time words)`;
- `consolidate`: `consolidate_runs`, one pass over the sort's runs in Rust; maps to `consolidate`;
- `readout`: `gather` of the kept rows into corgi values and `CorgiChunk::from_rows`, one copy; maps to `readout`;
- no `view` and no heap to drop.
A call within a call (1993629c's `flush` calls `from_columns`) is timed as part of the outer call; calls with no rows are not timed.

## Per step, LDBC SF1 mixed

Each ingest call is placed in the benchmark event whose wall-clock window holds its start; the initial tick is the `initial_tick` events, and the rest is every other call, loading included.
Both commits made the same calls: 550 in the initial tick (162,837,456 rows in, 296,068 a call, 131,674,099 out), and 5,584 in the rest (275,944,123 rows in, 49,417 a call, 226,846,197 out).
Means of two runs each; ms, and ns a row in.

Initial tick:

| Step | c8f00302 ms | ns/row | 1993629c ms | ns/row | Difference ms |
|---|---|---|---|---|---|
| view | 4.8 | 0.03 | — | — | +4.8 |
| concat | 180.5 | 1.11 | 195.8 | 1.20 | −15.3 |
| present_key | 133.2 | 0.82 | 105.5 | 0.65 | +27.7 |
| hold_wide | 0.0 | 0.00 | 4.5 | 0.03 | −4.5 |
| sort (and time words at 1993629c) | 2959.9 | 18.18 | 2578.9 | 15.84 | +381.0 |
| consolidate | 828.5 | 5.09 | 521.2 | 3.20 | +307.3 |
| readout | 1119.6 | 6.88 | 710.1 | 4.36 | +409.5 |
| drop heap | 0.4 | 0.00 | — | — | +0.4 |
| ingest | 5226.7 | 32.10 | 4115.8 | 25.28 | +1110.9 |

1993629c's time words took 26.6 ms of its 2578.9 (0.16 ns a row).

The rest:

| Step | c8f00302 ms | ns/row | 1993629c ms | ns/row |
|---|---|---|---|---|
| view | 4.6 | 0.02 | — | — |
| concat | 228.0 | 0.83 | 223.1 | 0.81 |
| present_key | 627.9 | 2.28 | 491.9 | 1.78 |
| hold_wide | 29.5 | 0.11 | 33.8 | 0.12 |
| sort (and time words) | 7431.4 | 26.93 | 5626.7 | 20.39 |
| consolidate | 1493.8 | 5.41 | 1162.3 | 4.21 |
| readout | 2518.6 | 9.13 | 1623.9 | 5.88 |
| drop heap | 1.0 | 0.00 | — | — |
| ingest | 12334.7 | 44.70 | 9161.6 | 33.20 |

Most of the rest's ingest is in loading, which the mixed wire time does not count.

Wire and initial tick of the timed runs, ms: c8f00302 17,543.8 and 17,484.5, tick 8,543.7 and 8,469.9; 1993629c 17,121.8 and 17,205.0, tick 7,275.1 and 7,277.1.
The untimed head (7ff9efe1, whose ingest is the same) measured 17,448 ms and a tick of 8,486 ms in `MERGE_POSITIONS.md`, so the timers add little.

## How it was run

mini-00: `Mac16,10`, Apple M4, 16 GiB, macOS 26.1 (25B78); cargo and rustc 1.95.0; mimalloc 0.1.52 (DDIR's server allocator).
Each arm is a `git archive` of its commit with `corgi-survey-repro/capture/apply_ingest.py` applied (measurement only, not committed), built with `cargo build --release -p ddir-server`; both resolved `Cargo.lock` sha256 `983fd19b…`.
Binary sha256: c8f00302 with timers `9f05a9b8373f5245f9eb36124cabe4dc46972f72e845f14938ea0c64fb233a16`; 1993629c with timers `fdeb0b9414b90f6d6e296e25e6f7dc4bf2d4dc87d86268a6c062ae495646eaac`.
The runs were in the foreground of one ssh session, at normal priority, interleaved, with `uptime` load 1.44 before and 1.45 after and no other busy process in `ps`:

```text
cd ~/Projects/pr-1120                                  # on mini-00
git archive c8f00302 | tar -x -C ic8f00302             # from the DDIR repository; likewise i1993629c
python3 apply_ingest.py ic8f00302 head; python3 apply_ingest.py i1993629c 1993629c
(cd ic8f00302 && cargo build --release -p ddir-server); (cd i1993629c && cargo build --release -p ddir-server)
python3 make_bench_walls.py                            # bench_walls.py: benchmark.py with each event's wall-clock window
for r in ic8f00302-w1 i1993629c-w1 i1993629c-w2 ic8f00302-w2; do python3 bench_walls.py sf1-bench --run ${r%-*} ${r#*-}; done
python3 parse-ingest.py sf1-bench ic8f00302-w1 ic8f00302-w2 i1993629c-w1 i1993629c-w2
```

The scripts are in `corgi-survey-repro/capture/` (`apply_ingest.py`, `make_bench_walls.py`, `parse-ingest.py`).

## Consolidation in one pass

`heap::consolidate` replaced its five heap steps (the diffs gathered by the permutation, made a list with a run a row, summed by `reduce`, compared with zero, filtered) with one pass over the sort's `perm` and `starts`: each run's diffs summed with wrapping, read where the heap holds them, and the first row of each run whose sum is not zero kept.
The gather of the kept rows that follows is unchanged, a corgi gather.
Ingest, `advance` and `Updates::consolidate` all call it, so all three take the pass.

Measured, LDBC SF1 mixed, the same harness and calls as above; means of the clean runs, ms (ns a row in):

| | one pass | 53aec021 | 1993629c |
|---|---|---|---|
| consolidate, initial tick | 441.4 (2.71) | 830.4 (5.10) | 527.8 (3.24) |
| consolidate, rest | 900.5 (3.26) | 1487.4 (5.39) | 1158.7 (4.20) |
| ingest, initial tick | 4799.7 | 5206.1 | 4129.6 |
| initial tick | 8026.4 | 8499.0 | 7310.9 |
| wire | 16788.4 | 17497.8 | 17088.0 |

Runs: one pass 3 (tick 7,974.7 to 8,063.6), 53aec021 4 (8,436.4 to 8,535.3), 1993629c 2 (7,308.8 and 7,312.9); interleaved as one pass, 53aec021, 1993629c, 1993629c, 53aec021, one pass (left out, below), then 53aec021, one pass, one pass, 53aec021.
Left out: a first set of six runs, during which another session's `rank-merge` ran at 100% CPU on mini-00 without the lock, and one run of the one-pass arm after which a `rustc` was seen at 99.8% CPU.
The answers of every event (746 hashed answers) are the same in all three arms.
Binary sha256, with timers: one pass `0d460a2dd4108dcdda58b3c61a903326b96ed525a3baeb83ef1f00b4eada29fb`, 53aec021 `1d82e563f90d385538103960d297829d36b32b2034526690968be98e8aa37f72`, 1993629c `c01f4aa844fa6109107cf9473a1edd4534613d32e5266c5fd98183254daece8d`; `Cargo.lock` sha256 `983fd19b…` for all three.

Direct timing, `corgi-survey-repro/src/bin/consolidate.rs` on mini-00: the 150 captured merge pairs, each pair's two sides sorted together by `Heap::sort_rows`, then consolidated three ways, the sort not timed, the least of 3 runs each.
Over 179,647,143 rows: the five heap steps 841.7 ms (4.69 ns a row), the one pass 288.9 ms (1.61), and 1993629c's `consolidate_runs` 352.7 ms (1.96); all three keep the same rows and sums.
These inputs have few equal rows (179,628,455 runs for 179,647,143 rows), so this times the pass over runs of one row, not the summing of long runs.
Results in `corgi-survey-repro/results/consolidate-n3.tsv`.

## Sort: does packing fire?

Packing fires in 506 of the 736 places the initial tick's sorts try it, but rarely where it helps: on these rows it costs more than it saves.
Measured inside `sort_rows`, initial tick: 18.19 ns a row, of which 4.18 are packing attempts (1.51 in attempts that fail and are thrown away), 13.52 are sorting, and 0.48 are set-up and the final pass.
With packing turned off, the initial tick's sort takes 17.16 ns a row against 18.03 with it (−0.87), and the rest's 25.65 against 27.09 (−1.44).
1993629c's sort takes 15.69 and 20.27: packing explains 0.87 of the initial tick's 2.34 ns a row against 1993629c, and the other 1.47 (5.38 in the rest) is not attributed here; that needs 1993629c's sort timed by level, which was not done.
No code changed; the probe and the no-packing arm are measurement-only copies of corgi.

### What the sort sorts

`sort_rows` flattens a row `(key, val, time lanes)` into its leaf fields and sorts them one position at a time, trying at each position to pack the leading leaf fields into one word (`packed`, in `corgi/src/flat/kernels/order/sort.rs` at 915dfcc3).
A field's bits are the spread of its order words, highest less lowest, over the rows at hand.
`packed` takes leaf fields in order while their bits sum to at most 64, and packs if that is at least two fields; otherwise the position sorts one field (`sort_at`).

The fields, in practice, weighted by rows (initial tick; the rest):
- the leading field: a hashed key, 64 bits, for compound keys (57 M rows; 251 M); an integer key, 33 to 63 bits, LDBC ids of 37 to 46 bits (98 M; 16 M); 1 to 32 bits (6 M; 8 M); constant, 0 bits (2 M; 2 M);
- the rest of a key and the value: ids of 37 to 46 bits; `u8` tags and small integers of 0 to 18 bits;
- the time lanes: 0 bits wherever packing examined them in the initial tick (one time), and 0 bits in all but 33 thousand row-examinations in the rest.
`corgi-survey-repro/results/sortprobe-sf1.txt` lists, per row shape, each position's bits and outcome.

### Why packing rarely helps here

Each position the initial tick's sorts reached, by outcome; ns a row in for the packing attempt and for the sort that followed (the rest's numbers in `sortprobe-sf1.txt`):

| Outcome | Positions | Rows tied on entry, a row in | Attempt | Sort |
|---|---|---|---|---|
| not packed: a non-leaf field (a list, a sum) | 31 | 0.05 | 0.01 | 1.84 |
| not packed: the first field is 64 bits (a hash) | 58 | 0.25 | 0.34 | 2.63 |
| not packed: two fields over 64 bits (two ids) | 141 | 0.72 | 1.16 | 4.71 |
| packed, at most one field varying | 350 | 0.44 | 1.29 | 2.54 |
| packed, two or more fields varying | 156 | 0.31 | 1.39 | 1.79 |

From the code and these numbers:
- A hashed key takes all 64 bits, so nothing but a constant field packs after it.
- Two LDBC ids take 74 to 92 bits, so an id never packs with the next id.
- Half the packs (350 of 506) pack one varying field with constant ones, for example a value with the tick's one time, or a hash with a constant tag; the sort then orders by that one field, as `sort_at` would have, after reading every packed field.
- An attempt reads every row of the input through the current permutation (`index.len()`), not only the rows still tied, into one `Vec<u64>` per field; a failed attempt is thrown away and `sort_at` reads the field again.
1993629c's sort (`corgi::arrange::sort_blocks`, corgi's older sort) decides packing from declared widths, without reading data; an `i64` there is 64 bits, so it never packs two of them, and its attempts cost nothing.
DDIR packed 1993629c's time lanes itself (`time_words`, 0.16 ns a row), dropping constant lanes.

### How it was run

The probe is `corgi-survey-repro/capture/apply_sortprobe.py`: it patches a copy of corgi 915dfcc3 to note, while on, each top-level position's rows tied on entry, the bits each examined field spans, how many fields packed, and the time of the attempt and of the sort after it, plus `sort_rows`'s set-up and final pass; and patches the one-pass arm (9e899a3c with ingest timers) to turn the probe on around ingest's `sort_rows`, print a line a call, and use the copy through `[patch]`.
`capture/parse-sortprobe.py` places each line in its benchmark event and sums by phase, outcome and shape.
The probe arm's sort step measured 18.21 ns a row in the initial tick against 17.87 to 18.11 for the same commit without it.
The no-packing arm (`capture/run-nopack.sh`) is the one-pass arm with corgi's `packed` returning `None` at once; it ran interleaved with the one-pass arm (one pass, no packing, no packing, one pass), one run each with the lock held and no other busy process.
Initial tick sort, ns a row: one pass 18.11 and 17.94, no packing 17.15 and 17.16; rest 27.28 and 26.89 against 25.70 and 25.60; initial tick 8,134 and 8,057 ms against 7,925 and 7,953; wire 16,881 and 16,786 against 16,517 and 16,490.
Answers are the same in all arms.
Binary sha256: probe `b177ff4b84652eae3fac1fd4378ef8bb24d0fcce6ad11941511af43e00c02a0b`, no packing `f09e3d5ca1935d9c67dd5dd2ce612fefedc11cba5f995e4590cc4c459de9b253`.

## Readout in one call

DDIR's corgi pin moved from 915dfcc3 to 3c36b9be (frankmcsherry/WIP#173), which makes `bridge::into_corgi` public and changes nothing else.
`into_corgi` consumes the heap: it resolves routes, moves out each column the heap wrote instead of copying it, and shares each input column the heap left unchanged.
Ingest now reads its rows and sums out together, as one product, in one `into_corgi` call (`heap::read_all`, `CorgiChunk::read_all`), where it made two `to_corgi` calls, each copying every column.
Ingest's rows are a route, so the readout still gathers them once: that gather is the one copy left.
Merge does the same with its pieces and its suffix; its numbers are in `MERGE_POSITIONS.md`.

Measured, LDBC SF1 mixed, ingest step timers, two runs an arm, interleaved (before, after, after, before); readout ms (ns a row in):

| | before (915dfcc3) | after (3c36b9be) |
|---|---|---|
| readout, initial tick | 1173.8, 1131.4 (7.08) | 984.2, 985.2 (6.05) |
| readout, rest | 2558.0, 2540.0 (9.24) | 2292.0, 2280.6 (8.29) |

In the after arm the heap is dropped inside the readout, so its `drop heap` step (0.1 to 0.3 ms) is in `readout`; before, it was its own step, 0.3 to 1.0 ms.
1993629c's readout, a gather and `from_rows`, took 4.37 ns a row in the initial tick (above).

Wire time, untimed builds, ms; the initial tick in brackets:

| | before (915dfcc3) | after (3c36b9be) |
|---|---|---|
| SF1 | 16,730.6, 16,765.8 (8,038.1, 8,035.9) | 16,295.9, 16,258.8 (7,888.3, 7,899.8) |
| SF0.1 | 1,913.6, 1,917.3, 1,916.1 (625.3, 626.9, 623.1) | 1,882.9, 1,884.2, 1,883.1 (620.0, 619.2, 617.1) |

SF1 is 470.8 ms (2.8%) faster, its initial tick 143 ms; SF0.1 is 32.3 ms (1.7%) faster.
The timed builds' SF1 wire times were 16,922.5 and 16,893.4 before, 16,528.6 and 16,345.7 after.
The answers of every event match across all arms, at SF1 against the earlier runs above, and at SF0.1 between the arms.

How it was run: mini-00, as above, with the lock held and no other busy process seen before any run.
Before is a `git archive` of 3e7be791, after the same with this change; timed builds have `apply_ingest.py` (`head`, or `onecall` for the new layout) and `apply_mp_steps.py` applied, untimed builds nothing.
`Cargo.lock` sha256: before `983fd19b…`, after `8407d3f4…`, differing only in corgi's line.
Binary sha256: timed before `b1d7466643887088ba85d0667f62bf0d6ebe4bb58d8ba05cd084d8070a01731f`, timed after `bb94b4af113737fc3b56fb39404609ceed689083a12a2841cbcdcc26013dcdb0`, untimed before `ecba37a9338db18721de74b38fb1d21bdf1c1a57d52aa42247cb24b474a4445b`, untimed after `fcdf4ffa2e049bd311600c80f00b8a859d196068d9e19f463cbc168f00855f46`.
