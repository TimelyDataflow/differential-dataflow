# Where ingest's time goes

## Bottom line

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
