# Branch status: ddir-times-in-corgi

Status at the commit that adds this text, pushed 2026-12-08, for the coordinator.
It covers the work since `9018d09e`; each topic has its own note at the repo root, named below.

## Bottom line

Measured on mini-01, untimed and interleaved: the head (`c1e258db`) takes LDBC SF1 mixed in 14,532 ms of wire time against 17,449 ms for base `697cd04a` (−16.7%), and SF0.1 in 1,689 ms against 2,014 (−16.2%); all 746 answers match (see "Head against base").
The initial tick is 0.4% slower than base on SF1, within the run-to-run spread, and 3.7% slower on SF0.1.
`CorgiChunk::merge` calls corgi's `Heap::merge_prefix` (`c1e258db`), on the owner's approval, and DDIR's item merge is deleted; one known gap is accepted for now: lists of non-leaves in row values merge more slowly in corgi ("Merge in corgi (switched)").
Since `9018d09e` the branch changes `interactive/` by +576 and −188 lines, net +388, in four files.
At `26b77755` (corgi `3c36b9be`), at SF1 ingest is 554 ms slower than base, in its sort (+349 ms, all in the key fields) and its readout (+274 ms, bookkeeping around gathers that cost the same as base's); the chunk operations are 355 ms faster, and 90 ms elsewhere in the tick is not split (see "The initial tick against base").
Settle now reads out with one `into_corgi` call too (`26b77755`): its readout fell from 706 ms a run on SF1 to 8 ms, and settle as a whole from 1,446 ms to 777 (see "Settle").
Before `c1e258db`, `CorgiChunk::merge` called DDIR's item merge (`c0836b02`), which checked its input in full in debug builds (`89b22e65`); the positions merge module was removed from DDIR (`198149a9`), and `MERGE_POSITIONS.md` and the repro crate's copy remain as records.
The positions merge (`7ff9efe1`) had taken SF1 from 21,639 ms at `9018d09e` to 17,448 ms on mini-00; the item merge measured faster on every shape, and 3.3% faster on SF1 and 3.9% on SF0.1 than the positions merge on mini-02.
Ingest consolidates in one pass, and ingest, merge, advance, extract, the containers and settle each read their outputs out with one `bridge::into_corgi` call; `to_corgi` remains only in tests that read a value and keep using the heap.
Ingest's readout at corgi `3c36b9be`, 3,107 ms a run on SF1, is 95.6% `flat_all`, the gather that resolves its rows' route; corgi's copy-every-column fallback never fires, and nothing is copied out (see "Ingest's readout, split").
Corgi is pinned at `07c22378`, master with frankmcsherry/WIP#178 (a sum's tags read out at their storage) and WIP#179 (lists of leaves surveyed and copied as slices in `merge_prefix`) (`30757763`).
With #179, switching DDIR to corgi's `merge_prefix` cuts rest-of-run merge time by 4.7% on SF1 and 4.3% on SF0.1, with wire time and the initial tick unchanged within spread; three shape classes are slower by 1.3 to 2.5 ms each (six more by under 0.3 ms), and the owner approved the switch ("Merge in corgi (switched)").
Before #178 and #179 the pin was `ec09cb7b`, master with WIP#174, which rewrites flat's survey as the item descent and adds `Heap::merge` and `Heap::merge_prefix` (`6e3917f4`); with it alone `merge_prefix` took 82% more merge time on SF1.
Before that the pin was `12f840c5`, master with WIP#176, which has `route_leaf` iterate positions held as a slice (`17c1b290`), and before that `e3248730`, master with WIP#175, which resolves a route's leaf fields with the positions read in place (`942d50a7`); with it ingest's readout takes 131 ms less in the initial tick and 272 ms less in the rest on SF1 (see "The readout after WIP#175").
#175 removes 210 ms of positions and tags from the initial tick, but its leaf copy (`route_leaf`) is 60 ms slower than the gathers it replaced, and lists of leaves 9 ms slower; that is the missing 38%, measured on mini-01 ("Split by node kind").
#176 makes the leaf copy faster than the old gathers: `i64` values take 0.912 ns each in the initial tick and 1.387 in the rest, against 0.939 and 1.459 before #175, and the readout takes 72 ms less in the initial tick and 240 ms less in the rest than at #175 ("After WIP#176").
Untimed on mini-01, the initial tick at `942d50a7` is 93.9 ms (1.3%) slower than base `697cd04a`, and the whole run 14.6% faster; this was not rerun at `17c1b290`.
Before #175 the pin was `3c36b9be`, the merge commit of WIP#173, which makes `into_corgi` public.

## Head against base

The head (`c1e258db`) is 16.7% faster than base `697cd04a` on LDBC SF1 mixed and 16.2% faster on SF0.1, in wire time.
Its initial tick is 0.4% slower on SF1, within the run-to-run spread, and 3.7% slower on SF0.1.
All 746 answers match in every run.
This is the number the PR quotes.

Wire time, ms, mean of four runs:

| Scale | Head | Base | Change |
|---|---|---|---|
| SF1 | 14,532.0 | 17,449.2 | −16.7% |
| SF0.1 | 1,688.8 | 2,014.2 | −16.2% |

Initial tick, ms, mean of four runs:

| Scale | Head | Base | Change |
|---|---|---|---|
| SF1 | 7,305.5 | 7,279.1 | +0.4% |
| SF0.1 | 575.2 | 554.6 | +3.7% |

The runs, ms:
- SF1 wire, head 14,534.4, 14,521.2, 14,555.6, 14,516.8; base 17,285.4, 17,543.0, 17,466.5, 17,501.8.
- SF1 tick, head 7,266.0, 7,305.1, 7,315.6, 7,335.3; base 7,151.3, 7,328.2, 7,337.5, 7,299.6.
- SF0.1 wire, head 1,676.6, 1,681.1, 1,698.2, 1,699.1; base 1,997.4, 2,009.8, 2,016.9, 2,032.6.
- SF0.1 tick, head 571.5, 572.6, 578.6, 578.3; base 546.3, 551.3, 561.2, 559.5.

How: LDBC mixed, authored plans, one worker, `benchmark.py` (untimed), on mini-01 (`Mac16,10`, Apple M4, 16 GiB), where the builds also ran, under its one lock for builds and runs, at normal priority (started with `nohup` from bash, nice 0).
Interleaved base, head, head, base, base, head, head, base at each scale, on 2026-12-08 from 18:24 to 18:30 EST, each set after four quiet checks 30 s apart, with checks before and after each run for builds, servers, copies, XProtect and any process over 15% of a core; none flagged a run.
Each binary's first run was left out.
Both arms are untimed builds of `git archive <commit>` with `cargo build --release -p ddir-server`, rustc 1.96.0 (`ac68faa20`), `CARGO_BUILD_JOBS=4`, mimalloc 0.1.52 (the server's allocator).
Head `c1e258db`: `Cargo.lock` sha256 `d3db31f631ba2366911c4ee25df13b8aee4f0109deae84eee632ec45e2af838e` (corgi `07c22378`), binary sha256 `442bbb31c4958811c683ba10077f7c0159e4440682e35f43fa4dfd7c573089fc`.
Base `697cd04a`: `Cargo.lock` sha256 `32ef871efc409c89d95fb55c49c57f80bc666228b135957a1e08726dcf12751c` (corgi `915dfcc3`), binary sha256 `8d9f5b66899218e9129a02d6aec8c1de2846c7d4b4daeb9be431b38a47b6c0ca`, the binary of every earlier head-against-base run, built on mini-01 before.
The 746 reads give the same rows and sha256 in every run, and the same as every earlier run.

Earlier, on mini-02, head `26b77755` (corgi `3c36b9be`, DDIR's item merge) was 13.2% faster than base on SF1 (15,066.2 against 17,366.2 ms) and 13.7% on SF0.1 (1,764.3 against 2,043.5), and its initial tick 4.2% and 7.2% slower (7,574.4 against 7,271.7 ms, 604.1 against 563.3).
Those runs and these are on different machines.

### Where the saving comes from

The SF1 wire saving is in the chunk operations: merge takes 2.31 s less and advance 1.63 s less, against 1.30 s more in ingest's sort; join and reduce cost the same.
The wire total counts only the three timed rounds (their update, binds, releases, restore and reads); the initial tick, the load, the installs, the warmup round and the retire are not in it.
By phase, the saving is in the binds (−1.77 s), the update (−0.86 s) and the restore (−0.72 s); the releases take 0.43 s more.
SF0.1's initial tick is 20 ms slower (24.5 ms in the timed builds): ingest takes 27 ms more (its sort 15, its readout 7) and the container operations 28 ms more, against 27 ms less outside the timers.

SF1 wire by phase, ms, the head-against-base runs above:

| Phase | Head | Base | Change |
|---|---|---|---|
| binds | 7,372.7 | 9,143.4 | −1,770.7 |
| update | 622.6 | 1,485.1 | −862.6 |
| restore | 532.0 | 1,249.0 | −717.0 |
| releases | 5,947.5 | 5,514.1 | +433.4 |
| reads | 57.1 | 57.4 | −0.3 |
| **total** | **14,532.0** | **17,449.2** | **−2,917.2** |

SF1 timed rounds by operation, the largest changes, ms:

| Operation | Head | Base | Change |
|---|---|---|---|
| merge | 1,409.5 | 3,722.6 | −2,313.1 |
| advance | 1,058.6 | 2,691.0 | −1,632.4 |
| settle | 435.0 | 703.6 | −268.6 |
| ingest's sort | 5,221.9 | 3,917.0 | +1,304.9 |
| containers | 223.8 | 7.1 | +216.6 |
| outside the timers | 414.4 | 647.4 | −233.0 |
| **wire** | **14,539.0** | **17,423.0** | **−2,884.1** |

Join (2,144.8 against 2,146.2 ms) and reduce (1,094.2 against 1,040.9) change little; half join, its batcher and the exchange never run on LDBC with one worker (no calls in either arm).
The head's container operations include `CorgiContainer::select` and `regather`, which base does not have; whatever does that work in base is outside these timers.
SF0.1's timed rounds follow SF1's: merge −260 ms, advance −174 ms, ingest +96 ms (its sort +72), for −332 ms of wire time.

How: timed builds of `git archive c1e258db` and `697cd04a` with measurement-only timers, not committed: each operation's exclusive time (`apply_optime.py`: merge, advance, extract, settle, the container operations, join, half join and its batcher, reduce, exchange) and ingest's step timers (`apply_ingest.py` for the head, `apply_base_ingest.py`, derived from the readout split's base patch, for base).
Each timer's time goes to the wire event whose window holds it; time between events is left out.
Built and run on mini-01 like the runs above: binary sha256 `68bc6feb…` (head) and `cbe2b2dd…` (base); three timed runs an arm a scale, interleaved base, head, head, base, base, head, on 2026-12-08 from 19:13 to 19:30 EST, then two untimed runs an arm interleaved for the timers' cost; no check flagged a run, and each new binary's first run was left out.
The timers add 0.6 to 0.7% to SF1's wire time and 0.5 to 0.6% to its initial tick, and 3.7 to 3.8% and 2.5% at SF0.1.
The 746 answers are the same in every run.
The phase tables come from the head-against-base runs; the full per-operation tables, for every phase and both scales, are in `frankmcsherry/agent-reports` under `mini-01/ddir-times-in-corgi/head-vs-base/`.

## Commits since 9018d09e

| Commit | What | Note |
|---|---|---|
| `47f0f79d` | Fresh measurements of base, `1993629c` and `9018d09e`; merge and advance benches; `minimal`'s cost | `TIMES_IN_CORGI_MEASUREMENTS.md`, `CORGI_ARRANGE_NOTE.md` |
| `13764a13` | Corgi-only survey repro from captured LDBC SF1 merges; two merge designs on both engines | `corgi-survey-repro/BUG_REPORT.md`, `MERGE_DESIGNS.md` |
| `c145d926` | Merge's emission step, measured step by step | `corgi-survey-repro/EMISSION.md` |
| `17ef70f2` | Distinct keys, values and times in merges | `corgi-survey-repro/DISTINCT.md` |
| `5359fc1e` | Dictionary-coded merge prototype | `corgi-survey-repro/DICTIONARY.md` |
| `7ff9efe1`, `9f8bd8d1` | Positions merge replaces survey plus emission | `MERGE_POSITIONS.md` |
| `c8f00302` | Unconsolidated merge input panics in release builds | `MERGE_POSITIONS.md` |
| `53aec021` | Ingest step timers at the head and at `1993629c` | `INGEST.md` |
| `9e899a3c` | Consolidation in one pass over the sort's runs | `INGEST.md` |
| `6c9dd80f` | Full adjacent-row check of merge input in debug builds | `MERGE_POSITIONS.md` |
| `3e7be791` | Where ingest's sort time goes, and whether packing fires | `INGEST.md` |
| `2a38ac64`, `c1e52201` | Pin bump to `3c36b9be`; one `into_corgi` readout in ingest and merge | `INGEST.md`, `MERGE_POSITIONS.md` |
| `10da6b60`, `1b80cfd6`, `213b7e6a` | Item merge, beside the positions merge | `MERGE_ITEMS.md` |
| `c0836b02` | `CorgiChunk::merge` calls the item merge | `MERGE_ITEMS.md` |
| `89b22e65` | Full adjacent-row check of item merge input in debug builds | this note, "Merge" |
| `198149a9` | Positions merge removed from DDIR; tests check the item merge against the survey merge | `MERGE_POSITIONS.md` |
| `7d966e12`, `b03896a2`, `1a93bb42` and notes | One `into_corgi` readout in advance, extract and the containers | this note, "Readout in one call" |
| `26b77755` and notes | One `into_corgi` readout in settle | this note, "Settle" |
| `942d50a7` and notes | Pin bump to `e3248730`, corgi master with WIP#175 | this note, "The readout after WIP#175" |
| `17c1b290` and notes | Pin bump to `12f840c5`, corgi master with WIP#176 | this note, "After WIP#176" |
| `6e3917f4` | Pin bump to `ec09cb7b`, corgi master with WIP#174 | this note, "Merge in corgi (switched)" |
| `18a28c92` | Merge tests check against a concatenate, sort and consolidate reference, not the survey merge | this note, "Merge in corgi (switched)" |
| `30757763` | Pin bump to `07c22378`, corgi master with WIP#178 and WIP#179 | this note, "After WIP#179" |
| `c1e258db` | `CorgiChunk::merge` calls corgi's `Heap::merge_prefix`; `merge_items` removed | this note, "Merge in corgi (switched)" |

## Merge

The survey-based merge at `9018d09e` was slow because of its per-run cost: on LDBC, update and retraction pairs differ only in time, so whole-row runs are one row long.
A dictionary-coded merge measured only 5% cheaper than the linear merge on the captured LDBC merges, where keys are 30% distinct, and encoding costs about 1.7 merges.

The positions merge refines field by field and gives each row its output slot.
Merge's own time on LDBC SF1 fell from about 9.7 s to 3.41 s.
Its binary search calls `Heap::signs` once per search step over all probes, not once per row.

The item merge is the corgi agent's final handoff: item descent, and a bit writer with a fourth code for cancelled matches, unconditional stores, and writes straight into the final pieces.
It was ported and generalized to every shape the six-shape randomized test holds, each step linear, with no corgi change.
Repro on mini-00, ns per input row:

| Shape | Item merge | Without readout | Positions | Linear |
|---|---|---|---|---|
| Captured SF1 pairs | 8.65 | 7.61 | 11.05 | 8.28 |
| Long runs | 2.31 | 1.24 | 6.56 | 4.38 |
| Deep history | 5.40 | 4.76 | 6.92 | 4.33 |
| Random distinct | 6.08 | 5.54 | 7.26 | 5.69 |

The linear merge has no readout, so compare it with the "without readout" column.
The positions merge's 2.8x regression on long runs is gone.
Linear still wins on deep history.

LDBC mixed on mini-02, wire ms, two interleaved runs an arm:

| Arm | SF0.1 | SF1 |
|---|---|---|
| Item merge, switched on | 1907.0, 1910.5 | 16839.4, 16752.9 |
| Positions, `7ff9efe1` | 1986.1, 1987.8 | 17465.0, 17288.7 |

All 746 answers matched in every run.

The merge contract: inputs sorted and consolidated, the survivor's suffix past the horizon withheld, output cut into pieces of `TARGET` rows.
The item merge panics in release builds when a row both sides hold ties another row on either side, as the positions merge did.
That release check misses a row repeated within one side only; debug builds also run a full adjacent-row `signs` check of each side (`89b22e65`, as `6c9dd80f` gave the positions merge).

## Merge in corgi (switched)

`CorgiChunk::merge` calls corgi's `Heap::merge_prefix` (`c1e258db`), and DDIR's `merge_items` is deleted, on the owner's approval.
With WIP#179 the switch is a net win: rest-of-run merge time falls 4.7% on SF1 and 4.3% on SF0.1, and wire time and the initial tick are unchanged within spread.
Three shape classes are slower beyond run-to-run spread, by 1.3 to 2.5 ms each, and six more by under 0.3 ms.

Known gap, accepted for now, to be closed in corgi later: on SF1, 8 merge calls whose values are a list of non-leaves, `L[((i,i),(L[u8],L[u8]))]`, take 2.42 ms against 0.68 ms with `merge_items`.
They are outside #179's fast path, which covers lists of leaves, and are most of the largest slower class, rows whose values hold strings.
None of the slower classes is #179's known limitation: their list elements are bytes on both sides.

### After WIP#179

Merge ms, rest of the run, mean of three timed runs a build, interleaved on mini-01, `merge_items` at `30757763` against `merge_prefix` at `e59295d5`:

| Shape class | SF1 | SF0.1 |
|---|---|---|
| keys u8 | 754.8 → 673.8 | 82.6 → 73.3 |
| integers only | 890.6 → 886.2 | 103.9 → 102.5 |
| vals u8 | 112.4 → 107.9 | 19.0 → 17.6 |
| vals a string | 122.1 → 124.6 | 24.9 → 26.2 |
| keys u8, vals a string | 43.4 → 40.2 | 10.9 → 10.8 |
| keys a string | 39.6 → 37.9 | 9.9 → 9.8 |
| **all** | **1,964.8 → 1,872.6** | **251.7 → 241.0** |

In the initial tick, merge takes 81.7 → 84.6 ms on SF1, almost all in the integers-only class, and 0.6 → 0.3 ms on SF0.1.

The classes slower beyond spread, every switch run above every `merge_items` run, ms:

| Where | Class | Before | After |
|---|---|---|---|
| SF1 rest | vals a string | 122.1 | 124.6 |
| SF1 tick | integers only | 80.9 | 83.4 |
| SF0.1 rest | vals a string | 24.9 | 26.2 |

Six more classes are slower beyond spread by under 0.3 ms each, in calls with byte keys and float values or with keys stored as bytes on one side and `i64` on the other.
Within SF1's string values, the 8 calls of `L[((i,i),(L[u8],L[u8]))]` go from 0.68 to 2.42 ms; the 34 calls of `(i, L[u8])` from 37.7 to 39.0 ms.

Untimed, ms, three runs each, interleaved:

| | Before | After |
|---|---|---|
| SF1 wire | 14,534.7 | 14,515.1 |
| SF1 tick | 7,216.8 | 7,243.4 |
| SF0.1 wire | 1,680.1 | 1,672.7 |
| SF0.1 tick | 570.8 | 571.4 |

The switch, with `merge_items/` deleted, is +58 and −1,896 lines, net −1,838, all in `interactive/`; it was measured as `e59295d5` and pushed as `c1e258db`, whose `interactive/` tree is the same.
With it, `interactive/` is +388 lines net since `9018d09e`, against +2,226 at `30757763`.
It removes `merge_items`' three tests of its own internals; release tests give 422 passed, 0 failed, 11 ignored, and debug tests 423, 0 and 11, with no warnings.

How: timed builds with the per-call merge timer (`apply_mtimer2.py`), binary sha256 `51f7bd54…` (`merge_items`) and `ff4bf65e…` (`merge_prefix`); untimed `9d4c57c7…` and `f89647a3…`; rustc 1.96.0, mimalloc 0.1.52, `Cargo.lock` sha256 `d3db31f6…` (corgi `07c22378`).
Interleaved B S S B B S at each scale, timed and untimed, on 2026-12-08 from 17:35 to 17:56 EST, each set after four quiet checks 30 s apart, with busy checks around each run; each binary's first run left out, and no check flagged a run.
The 746 answers are the same in every run.
The full tables by size bucket and class, and each class's per-run times, are in the private repository `frankmcsherry/agent-reports`, under `mini-01/ddir-times-in-corgi/merge-179/`.

### With WIP#174 alone

Corgi's `Heap::merge_prefix` at `ec09cb7b` was slower than DDIR's `merge_items` on LDBC, and DDIR kept `merge_items`, on the owner's decision.
The gap was all in arrangements whose rows hold lists (strings, `L[u8]`): they carried 106% of the rest-of-run gap on SF1 and 103% on SF0.1, and every other shape merged a little faster in corgi.
No size bucket carried most of the gap, so the merge was not split by phase.
That switch (`1c2a3c7f`) was never pushed, and its local branch is deleted.

Switch against the bump before it, interleaved on mini-01, ms (ns a row in):

| | merge_items (`6e3917f4`) | merge_prefix (`1c2a3c7f`) |
|---|---|---|
| SF1 merge, initial tick | 81.7 (5.82) | 84.6 (6.03) |
| SF1 merge, rest | 1,985.2 (6.85) | 3,609.2 (12.45) |
| SF1 initial tick, untimed | 7,282.3 | 7,306.4 |
| SF1 wire, untimed | 14,623.7 | 15,846.2 |
| SF0.1 merge, rest | 255.3 (9.38) | 635.3 (23.33) |
| SF0.1 initial tick, untimed | 573.0 | 573.9 |
| SF0.1 wire, untimed | 1,690.5 | 1,970.0 |

Merge time is the merge call alone, from timed builds (three kept runs a scale at SF1, four at SF0.1); tick and wire are from untimed builds, four runs each.
Every switch run was slower than every bump run in merge time and in wire time; the initial tick is the same within the run-to-run spread.

Consolidation checks: corgi's `merge_prefix` makes the same two checks as DDIR's, so the switch kept neither of DDIR's.
In every build a tie class with more than one row on a side panics ("merge: unconsolidated tied rows"), which is DDIR's release check; in debug builds each side's rows must be strictly increasing by an adjacent `signs` check ("merge: rows must be strictly increasing"), which is `89b22e65`'s check.
Corgi also rejects zero input diffs in every build.

### Where the gap is

Merge calls by size, SF1, rest of the run, the merge call alone, mean of three runs of each build interleaved; rows in are both sides' rows; the smaller side's share is the median of the smaller side's rows over the larger's:

| Rows in a call | Calls | Rows | Smaller / larger | merge_items ms (ns a row) | Share of merge_items | merge_prefix ms (ns a row) | Gap ms | Share of gap |
|---|---|---|---|---|---|---|---|---|
| 2^1 | 245 | 549 | 1.000 | 0.5 (849.27) | 0.0% | 0.6 (1081.66) | 0.1 | 0.0% |
| 2^2 | 636 | 3,600 | 1.000 | 1.8 (488.52) | 0.1% | 17.7 (4912.14) | 15.9 | 1.0% |
| 2^3 | 106 | 1,199 | 1.000 | 0.2 (153.32) | 0.0% | 0.2 (140.00) | -0.0 | -0.0% |
| 2^4 | 62 | 1,346 | 1.000 | 0.1 (108.65) | 0.0% | 0.2 (113.64) | 0.0 | 0.0% |
| 2^5 | 316 | 15,483 | 1.000 | 2.4 (155.24) | 0.1% | 15.9 (1029.68) | 13.5 | 0.8% |
| 2^6 | 293 | 30,174 | 1.000 | 1.8 (60.32) | 0.1% | 12.3 (407.47) | 10.5 | 0.7% |
| 2^7 | 43 | 8,128 | 1.000 | 0.2 (26.84) | 0.0% | 2.1 (261.75) | 1.9 | 0.1% |
| 2^8 | 59 | 24,266 | 0.144 | 0.4 (17.61) | 0.0% | 0.7 (29.51) | 0.3 | 0.0% |
| 2^9 | 62 | 52,763 | 0.006 | 0.5 (8.98) | 0.0% | 0.8 (16.00) | 0.4 | 0.0% |
| 2^10 | 185 | 296,558 | 1.000 | 5.5 (18.49) | 0.3% | 24.8 (83.64) | 19.3 | 1.2% |
| 2^11 | 233 | 690,933 | 1.000 | 14.3 (20.76) | 0.7% | 84.0 (121.51) | 69.6 | 4.3% |
| 2^12 | 230 | 1,373,779 | 1.000 | 19.0 (13.83) | 1.0% | 150.4 (109.49) | 131.4 | 8.2% |
| 2^13 | 202 | 2,220,536 | 1.000 | 21.7 (9.79) | 1.1% | 78.3 (35.25) | 56.5 | 3.5% |
| 2^14 | 230 | 5,236,241 | 1.000 | 50.8 (9.71) | 2.5% | 141.4 (27.00) | 90.5 | 5.7% |
| 2^15 | 192 | 7,929,359 | 1.000 | 88.2 (11.12) | 4.4% | 374.3 (47.21) | 286.2 | 17.9% |
| 2^16 | 98 | 8,806,010 | 1.000 | 99.9 (11.35) | 5.0% | 593.9 (67.45) | 494.0 | 30.8% |
| 2^17 | 42 | 8,423,740 | 1.000 | 75.1 (8.92) | 3.8% | 101.8 (12.08) | 26.6 | 1.7% |
| 2^18 | 47 | 16,692,220 | 1.000 | 173.1 (10.37) | 8.7% | 633.3 (37.94) | 460.2 | 28.7% |
| 2^19 | 31 | 23,792,700 | 0.555 | 133.3 (5.60) | 6.7% | 120.9 (5.08) | -12.4 | -0.8% |
| 2^20 | 67 | 84,274,390 | 0.000 | 309.5 (3.67) | 15.5% | 287.3 (3.41) | -22.1 | -1.4% |
| 2^21 | 62 | 130,023,424 | 1.000 | 1,000.7 (7.70) | 50.1% | 959.9 (7.38) | -40.8 | -2.5% |
| **all** | **3,441** | **289,897,398** | | **1,999.1 (6.90)** | | **3,600.8 (12.42)** | **1,601.8** | |

Most merge time and most rows are in calls of 2^19 rows and more, where corgi is 4% to 9% faster; the gap is in calls of 2^10 to 2^18 rows, spread over several buckets (2^16 31%, 2^18 29%, 2^15 18%).
In the initial tick the gap is 3.7 ms (80.8 against 84.6 ms over 66 calls), 48% of it in the three calls of 2^21 rows.

By the shape of the rows (keys, values, times; "list" is a list, here always of bytes, "u8" a byte leaf, "-" only `i64` leaves and products), SF1, rest of the run, ms (ns a row in):

| Shape class | Calls | Rows | merge_items | merge_prefix | Gap ms | Share of gap |
|---|---|---|---|---|---|---|
| keys - , vals list | 641 | 6,545,340 | 126.6 (19.34) | 1,471.5 (224.82) | 1,344.9 | 84.0% |
| keys list, vals - | 126 | 2,209,150 | 40.0 (18.09) | 270.2 (122.30) | 230.2 | 14.4% |
| keys u8, vals list | 96 | 2,450,832 | 44.2 (18.02) | 162.6 (66.36) | 118.5 | 7.4% |
| keys - , vals - | 1,093 | 129,037,032 | 906.9 (7.03) | 906.2 (7.02) | -0.7 | -0.0% |
| keys - , vals u8 | 452 | 12,950,753 | 116.7 (9.01) | 108.4 (8.37) | -8.3 | -0.5% |
| keys u8, vals - | 866 | 136,531,614 | 762.7 (5.59) | 679.8 (4.98) | -82.9 | -5.2% |
| nine other classes | 167 | 172,677 | 2.0 | 2.1 | 0.1 | 0.0% |

The times are integer lanes in every chunk on LDBC, and no sum appears in any chunk's rows.
Classes with a list carry 1,693.6 ms of the 1,601.8 ms gap; the others take 91.8 ms less in corgi.
With a list, corgi takes 3.7 to 11.6 times as long a row.
The top arrangements by gap all hold strings: `spine@[20, 29]` (rows `i | (i, L[u8]) | (i)`) 418.1 ms, 26.1%; `spine@[13, 64]` 193.0 ms, 12.1%; `spine@[20, 40]` 165.9 ms, 10.4%; `spine@[19, 25]` 136.5 ms, 8.5%; `spine@[12, 31]` 91.3 ms, 5.7%.

SF0.1, rest of the run: 253.6 ms against 631.8 (gap 378.1 ms); classes with a list carry 387.7 ms of it (keys - , vals list 72.0%; keys list 19.8%; keys u8, vals list 10.8%), the others 9.6 ms less; calls of 2^13 and 2^14 rows carry 58%.
In the initial tick of SF0.1 corgi is 0.4 ms faster (0.6 against 0.3 ms over 28 calls).

How: timed builds of `git archive 6e3917f4` and `1c2a3c7f` with a per-call merge timer (`apply_mtimer2.py`: each side's rows, the merge call's time, and each side's shape read from its values' headers before the timer starts), built on mini-01, rustc 1.96.0, mimalloc 0.1.52, `Cargo.lock` sha256 `abae2737…` (corgi `ec09cb7b`); binary sha256 `a6e00910…` (merge_items) and `ede08319…` (merge_prefix).
Interleaved B S S B B S at each scale, on 2026-12-08 from 12:55 to 13:00 EST, after four quiet checks 30 s apart, with busy checks around each run; each binary's first run left out.
The runs made the same 3,507 merge calls at SF1 (3,251 at SF0.1), the same rows and shapes, a few late calls in another order; calls are matched by what they are, not by position.
Arrangements are named from a run of the capture build (below), whose calls are the same; 106 keys of rows and shape carry more than one arrangement, and none of them is in the rest-of-run top list.
The 746 answers are the same in every run.
The earlier switch numbers (first table) are from builds that time the merge alone, without the shape, from 12:15 to 12:30 EST; one pair of those runs was left out (SafariSafeBrowsing at 74% of a core between them).

### Captured merges

131 rest-of-run merges of SF1 at `6e3917f4`, 701 MB, are in `corgi-survey-repro/data/merge-6e3917f4/` on mini-01, which `corgi-survey-repro/.gitignore` ignores (`/data`); nothing of it is committed.
They are a seeded sample (seed 0) over size buckets and over rows with and without lists: three per group, five per group with lists from 2^10 to 2^18 rows (where the gap is), two per group from 2^19 up, where no call has a list.
The format is that of the earlier merge captures (`capture/apply_capture.py` at `9018d09e`): `pair-<idx>-a.bin`, `-b.bin`, `-a.diffs.bin` and `-b.diffs.bin` in corgi's byte encoding, rows `Prod([keys, vals, Prod(time lanes)])`.
`capture-sig.txt` lists the calls by signature (arrangement, rows of each side, occurrence), `capture-sig-selection.tsv` their phase, bucket, class and shape, and `manifest.tsv` each pair's call index and shape; all 131 signatures were found and written, with the shapes they were chosen by.
The capture patch is `apply_capture2.py`, adapted from `apply_capture.py` to record in `CorgiChunk::merge`; it and the selection script are in the session scratchpad.
All 131 pairs replay through `merge_items::merge` and `Heap::merge_prefix` with the same pieces, rows, diffs and suffix, in pieces of `TARGET` (2^20) rows (a scratch example on a `git archive` of `6e3917f4`, not committed), for example pair 597 (`spine@[20, 40]`, 53,163 rows a side, strings in the values) and pair 1188 (`spine@[13, 28]`, 2^20 rows a side, integers).

### The merge tests' reference

The merge tests now check `merge_items` against a reference that concatenates both sides, sorts with corgi's `sort_rows` and consolidates with DDIR's `heap::consolidate`, in place of the survey merge, which used corgi's survey, rewritten by #174 (`18a28c92`).
Neither the sort nor the consolidation goes through the survey: in corgi `ec09cb7b` and `07c22378` only `Heap::survey`, `find` and the merge call the survey code.
The merge's pieces, then the rows of its withheld suffix, must equal the reference in order, and the suffix must be the trailing run of one side.
The survey merge is removed; nothing else used it.

## The initial tick against base

Measured: at SF1 the head's initial tick is 295 ms slower than base `697cd04a` in timed runs (7,604.8 against 7,310.2 ms) and 279 ms (3.8%) in untimed runs (7,608.9 against 7,329.6), against 303 ms in "Head against base" above.
Ingest is 554 ms slower, the four chunk operations are 355 ms faster, and the rest of the tick, not split by these timers, is 90 ms slower.
Within ingest, the sort (+349 ms) and the readout (+274 ms) carry the excess; concat and consolidation are faster than base.
No fix was made: this is a report.

Initial tick, LDBC SF1 mixed, ms (ns a row in), mean of the clean timed runs:

| Step | head `26b77755` | `1993629c` | base `697cd04a` | head − base |
|---|---|---|---|---|
| view | 4.1 | — | — | +4.1 |
| concat | 176.4 (1.08) | 195.0 (1.20) | 230.8 (1.42) | −54.4 |
| present_key | 131.1 (0.81) | 105.4 (0.65) | 108.8 (0.67) | +22.3 |
| drop blocks | 6.1 | 4.5 | 3.5 | +2.6 |
| sort, time words included | 2,910.1 (17.87) | 2,619.1 (16.08) | 2,561.4 (15.73) | +348.7 |
| consolidate | 445.0 (2.73) | 526.9 (3.24) | 489.9 (3.01) | −44.9 |
| readout | 974.4 (5.98) | 708.9 (4.35) | 700.7 (4.30) | +273.7 |
| drop heap | 1.8 | — | — | +1.8 |
| **ingest** | **4,649.1 (28.55)** | **4,159.8 (25.55)** | **4,095.2 (25.15)** | **+553.9** |
| probes | 5.4 | 0.2 | 0.2 | +5.2 |
| merge, advance, extract, settle | 84.3, 124.8, 33.8, 199.5 | 181.2, 87.4, 55.1, 402.7 | 216.0, 150.1, 56.1, 375.1 | −131.7, −25.3, −22.3, −175.6 |
| **four chunk operations** | **442.4** | **726.4** | **797.3** | **−354.9** |
| rest of the tick | 2,507.9 | 2,452.5 | 2,417.6 | +90.3 |
| **tick** | **7,604.8** | **7,338.9** | **7,310.2** | **+294.6** |

The rows sum to the tick by construction; "rest of the tick" is joins, reduces, exchange and the rest, not split here.
Its +90.3 ms is outside the run-to-run spread (head 2,501.0 to 2,512.5, base 2,394.1 to 2,433.9).

### The sort's excess

The head's sort is slower than base's only in the key fields.

| Initial tick, ms | head | base | `1993629c` |
|---|---|---|---|
| key fields | 1,968.9, of which packing attempts 462.1 | 1,484.9 | 1,515.5 |
| value fields | 868.6, of which packing attempts 222.5 | 951.5 | 977.2 |
| time fields | 0 (no rows tied) | time words built, 27.6 | 26.9 |
| set-up, final pass | 50.0, 21.3 | 27.1 | 27.0 |
| ordering tied rows apart | — | 71.7 | 73.8 |

Head minus base: key fields +484.0, value fields −82.9, set-up and final pass +44.2, base's tied-rows step −71.7, base's time words −27.6, together +348.7.
Flat's packing attempts cost 684.6 ms (4.20 ns a row); the key fields' excess over base (2.97 ns a row) is about the size of the key-field attempts (2.84 ns a row).
That is a match in size, not a cause: the attempts' packed results also do sorting work, and turning packing off saved only 0.87 ns a row (`INGEST.md`), leaving the sort 1.47 ns a row slower than `1993629c`'s.
So `INGEST.md`'s 1.47 ns a row now sits in the key fields, but what in them costs it is not yet shown.
On the owner's word this goes to a corgi investigation, with no DDIR change.

#### Capturing ingest's key columns for the corgi investigation

Capture the input of ingest's one sort, in `ingest` in `interactive/src/runtime/chunk.rs`, where `from_columns` and the chunker's `flush` both reach `h.sort_rows(&rows, …)` with `rows = Prod([keys, vals, times])`.
Just before that call, read `rows` out with `bridge::to_corgi(&mut h, &rows)`, which leaves the heap usable, and write it with `corgi::bytes::write_to`; the keys are its first field.
Write whole rows, not keys alone, so the investigation can replay the whole sort and check that the keys' cost does not depend on the values and time lanes beside them.

Do it as a measurement-only patch on a `git archive` of `26b77755`, never committed, in the form of `corgi-survey-repro/capture/apply_capture.py`, which captured merge inputs at `9018d09e`:
- print one line per call: its index, the owning arrangement (`capture_label`), whether it is in the initial tick, its rows, the sort's nanoseconds and the rows' shape;
- with `DDIR_CAPTURE_SIG` and `DDIR_CAPTURE_DIR` set, write only the calls whose label, rows and occurrence are listed, so calls are found by what they are, not their position;
- choose the calls from a timing-only run first, as `select_pairs.py` did: the initial tick's slowest sorts, and a seeded sample of the rest.

Capture a selection, not every call: the initial tick's sorts take 162.8 M rows, and ingest's readout alone moved 5.62 GB of columns for its 131.7 M output rows ("Ingest's readout, split").
Build on mini-01; run the capture on mini-02 under its bench lock and keep the data there, beside the merge captures; nothing on mini-00; the capture run's own times are not data.
The replay should first reproduce the head's split by field position on the captured rows (key fields 1,968.9 ms with 462.1 ms of packing attempts, in the table above), then compare base's sort on the same rows.

### The readout's excess

The gathers themselves cost the same in all three arms; the head's excess is the work flat's `flat_all` does around them.

| Initial tick, ms | head | `1993629c` | base |
|---|---|---|---|
| DDIR before the gather (`route_to`, releases) | 48.4 | 0.3 | 0.1 |
| positions converted to `usize`, once per route and once per leaf | 165.1 (1.01) | — | — |
| zero tags (`vec![0; rows]`) built for each leaf's gather | 46.3 (0.28) | — | — |
| `i64` leaf gathers: key, value, time | 505.7: 192.4, 176.3, 137.1 | 504.4: 193.2, 178.6, 132.7 | 496.4: 192.6, 174.6, 129.2 |
| `u8` leaf gathers | 7.9 | 9.5 | 9.4 |
| strings: ends, elements, and the head's `runs_of` check | 191.0: 24.3, 57.4, 109.3 | 193.9: 97.3, 94.2, 2.4 | 194.0 |
| frees of gathered-from columns | 0.2 | 0.2 | 0.3 |
| value readout, heap drop, split, `from_rows` | 6.1 | 0.0 | 0.0 |
| unaccounted | 3.1 | 0.3 | 0.3 |
| **readout** | **974.4 (5.98)** | **708.9 (4.35)** | **700.7 (4.30)** |

Worked out from the probes' counts, not timed: per leaf in the initial tick the head writes 4.49 GB of positions as `usize` and 4.64 GB of zero tags in order to gather 4.29 GB of `i64` data.
In the rest of the run the head's readout is 2,216.5 ms against 1,604.1 at base; positions 350.5 ms, tags 95.0, `route_to` 82.9 and `runs_of` 11.5 are the head's alone, and the `i64` gathers are 1,495.5 against 1,454.8 at `1993629c`.
The positions conversion and the zero tags are inside corgi's `flat_all` (its gather takes `usize` positions and a tag per row); on the owner's word they went into a small corgi PR, WIP#175, with no DDIR change, and DDIR now pins it (`942d50a7`, next section).

### The readout after WIP#175

Measured: with corgi at `e3248730` (WIP#175), ingest's readout takes 131 ms less in the initial tick (0.81 ns a row) and 272 ms less in the rest (0.98 ns a row).
That is about 62% of the 211 ms the probes above put on the positions conversion and zero tags in the initial tick (165.1 and 46.3), and about 61% of their 445.5 ms in the rest (350.5 and 95.0).
The remaining 38% is #175's leaf copy, which costs more than the gather it replaced, and a smaller slowdown in lists of leaves; the split is in "Split by node kind" below.

LDBC SF1 mixed, ms (ns a row in), before `b025c8d6` (corgi `3c36b9be`), after `942d50a7` (corgi `e3248730`):

| | before | after |
|---|---|---|
| readout, initial tick | 950.4, 969.8 (5.84, 5.96) | 825.4, 832.3 (5.07, 5.11) |
| readout, rest | 2,177.0, 2,206.5 (7.89, 8.00) | 1,916.2, 1,924.3 (6.94, 6.97) |
| ingest, initial tick | 4,532.3, 4,621.9 (27.83, 28.38) | 4,444.1, 4,475.2 (27.29, 27.48) |
| ingest, rest | 11,060.0, 11,251.8 (40.08, 40.78) | 10,923.0, 10,933.1 (39.58, 39.62) |
| wire | 14,864.4, 15,082.8 | 14,736.2, 14,746.1 |
| initial tick | 7,385.8, 7,551.1 | 7,293.3, 7,341.3 |

Rows in: 162.8 M in the initial tick (550 calls), 275.9 M in the rest (5,584 calls), the same in all four runs.
The 746 answers are the same in all four runs, and the same as in every run above.

How: timed builds of `git archive <commit>` with `apply_ingest.py onecall` (ingest step timers; the readout step includes the heap's drop), built on mini-01, mimalloc 0.1.52 in both; the two `Cargo.lock` files differ only in corgi's line (sha256 before `ce63563d…`, after `03b10e44…`).
Run on mini-02 under its bench lock, interleaved before, after, after, before, with `run-ops2.sh`'s checks for builds, servers, copies and XProtect before and after each run, on 2026-12-08 from 09:00 to 09:02 EST.
A first set of four was thrown out: an interactive `claude` session on mini-02 (running since Nov 30, not ours) used 36.5% of a core at the check before its first run; during the kept set it used 0.65 s of CPU in all.
Binary sha256: before `121629b4b31553881adf0aef8303e8c4faf52e30c7b379ab3a7a081e63457fa5`, after `babbc7cba04bd7831567bcb870b08f15f03612f71ddb9841257c0da7c5bb803a`.

#### Split by node kind

Measured on mini-01: in the initial tick #175 removes 210.3 ms of positions and tags, its leaf copy (`route_leaf`) costs 60.1 ms more than the gathers it replaced, and lists of leaves cost 8.8 ms more, so the readout saves 141.3 ms.
In the rest it removes 455.8 ms, its leaf copy costs 151.7 ms more, and the readout saves 306.6 ms.
So the missing 38% is the leaf copy: per value, `route_leaf` copies an `i64` in 1.050 ns against 0.944 for the old gather in the initial tick (+11%), and 1.587 against 1.454 in the rest (+9%); bytes cost more, 0.443 against 0.325 ns.
The copies write the same bytes in both arms, and the slowdown is spread over keys, values and times (+16.9, +19.6 and +20.5 ms in the initial tick).
What in the copy's loop costs it is not shown: the probes time each copy whole.
WIP#176 changes only that loop, to iterate positions held as a slice, and the copy is then faster than the old gather ("After WIP#176").
The old gather read `usize` positions that `positions_of` had just written; `route_leaf` reads the `i64` positions column through `with_ints!`; both read the source with a bounds-checked `get`.
Lists of leaves run the same code in both arms (`positions_of`, zero tags, `gather_runs`), yet take 8.8 ms more in the initial tick after #175 (runs 191.3 to 194.4 ms before, 198.8 to 202.6 after); that is unexplained, and in the rest they differ by 0.6 ms.

LDBC SF1 mixed, ms (ns a row in), mean of three runs an arm; before is `b025c8d6` with corgi `3c36b9be`, after is `942d50a7` with corgi `e3248730`, both with probes:

| Part | Initial tick, before | after | Rest, before | after |
|---|---|---|---|---|
| **readout** | **979.1 (6.01)** | **837.8 (5.15)** | **2,249.0 (8.15)** | **1,942.4 (7.04)** |
| `route_to`, with the two releases around it | 48.9 (0.30) | 48.9 (0.30) | 84.8 (0.31) | 84.5 (0.31) |
| …its scan for misses | 48.7 (0.30) | 48.7 (0.30) | 83.4 (0.30) | 83.2 (0.30) |
| `flat_all` | 923.7 (5.67) | 781.9 (4.80) | 2,149.5 (7.79) | 1,843.8 (6.68) |
| …positions to `usize` at each route | 71.1 (0.44) | — | 165.6 (0.60) | — |
| …positions to `usize` for each leaf | 94.6 (0.58) | — | 195.4 (0.71) | — |
| …zero tags for each leaf | 44.6 (0.27) | — | 94.8 (0.34) | — |
| …leaf copies, `i64` | 506.2 (3.11) | 563.4 (3.46) | 1,512.7 (5.48) | 1,650.6 (5.98) |
| …leaf copies, `u8` | 7.9 (0.05) | 10.8 (0.07) | 53.3 (0.19) | 67.1 (0.24) |
| …leaf copies, `f64` | 0.0 | 0.0 | 0.0 | 0.0 |
| …lists of leaves, all | 198.1 (1.22) | 206.9 (1.27) | 117.7 (0.43) | 118.3 (0.43) |
| ……positions to `usize` | 3.7 | 5.0 | 1.6 | 1.6 |
| ……zero tags | 1.6 | 1.4 | 0.7 | 1.2 |
| ……`gather_runs`: runs, spans and ends, elements | 192.8: 23.8, 57.0, 110.0 | 200.5: 27.5, 61.0, 110.0 | 115.4: 11.5, 40.6, 61.8 | 115.5: 11.6, 41.2, 61.2 |
| …lists of non-leaves, positions to `usize` | 0.0 | 0.0 | 0.0 | 0.0 |
| …sums | none | none | none | none |
| …product builds, non-leaf routes, releases | 0.3 | 0.3 | 2.3 | 2.4 |
| …unaccounted | 0.9 | 0.5 | 7.7 | 5.4 |
| value readout, heap drop, DDIR after the call | 6.5 | 7.0 | 14.7 | 14.1 |

Every leaf copy after #175 takes `route_leaf`'s slice path: its constant and affine paths never ran, nor did the old gather's constant and integer paths; 31 leaves in the initial tick and 586 in the rest were empty.
Its positions are `i64` in every call (2,681 in the initial tick, 28,689 in the rest).
`route_to`'s scan never found a miss, so it wrote nothing; it reads the positions in place, 1,053 MB in the initial tick and 1,815 MB in the rest, and takes the same time in both arms.
The readout before #175 is 6.01 ns a row on mini-01 against 5.98 on mini-02 ("The readout's excess").

Bytes written, MB, initial tick and rest:

| | Initial tick, before | after | Rest, before | after |
|---|---|---|---|---|
| positions as `usize`, at routes over products | 3,278.8 | — | 7,384.2 | — |
| positions as `usize`, for each leaf | 4,486.8 | — | 9,316.8 | — |
| zero tags, for each leaf | 4,486.8 | — | 9,316.8 | — |
| positions as `usize`, lists of leaves | 158.5 | 158.5 | 98.2 | 98.2 |
| zero tags, lists of leaves | 158.5 | 158.5 | 98.2 | 98.2 |
| lists of leaves' runs (`runs_of`, 24 bytes a run) | 17.7 | 17.7 | 11.8 | 11.8 |
| lists of leaves' spans (start and length, 16 bytes a row) | 155.6 | 155.6 | 174.4 | 174.4 |
| positions as `usize`, lists of non-leaves | 0.03 | 0.03 | 0.9 | 0.9 |
| sums' lanes (`lanes_of`), `route_to`'s fixed positions | 0 | 0 | 0 | 0 |
| leaf data copied: `i64`, `u8`, `f64` | 4,292.1, 24.3, 0.2 | the same | 8,322.1, 124.3, 0.2 | the same |
| lists of leaves' ends and elements | 142.3, 246.1 | the same | 85.2, 165.6 | the same |

The zero tags are counted at 8 bytes a row as allocated; a zeroed allocation need not write them.
After #175 the positions and tags left are those of lists of leaves and of lists of non-leaves, 317 MB in the initial tick and 197 MB in the rest, against 12,569 and 26,215 MB before.

How: probe builds of `git archive 942d50a7` and `git archive b025c8d6` (the same DDIR code), each with `apply_ingest.py onecall` and DDIR's readout timers, the probe turned on before `route_to`, and a `[patch]` to a scratch copy of corgi (`e3248730` and `3c36b9be`) with the same probes wherever the two corgis' code is the same, and each version's own probes in `routes.rs`; nothing is committed.
The probes time `route_leaf` whole, split by the storage it reads; the old route's positions, tags and leaf gather separately; each list of leaves' positions, tags and `gather_runs`, and its parts; and `route_to`'s scan, fix-up and route.
Built and run on mini-01 (`Mac16,10`, Apple M4, 16 GiB) under its one lock for builds and runs, rustc 1.96.0, `CARGO_BUILD_JOBS=4`, mimalloc 0.1.52 (the server's allocator) in every binary, at normal priority (started with `nohup` from bash, nice 0), on 2026-12-08 from 10:25 to 10:28 EST, interleaved before, after, after, before, before, after.
Before and after every kept run a check found no `rustc`, `cargo`, other `ddir_server`, copy or busy XProtect, and no process over 15% of a core.
Each binary's first run was left out: XProtect was at 32% of a core at the check before the first of them.
The 746 answers are the same in every run, and the same as mini-02's runs of `g942d50a7`.
Binary sha256: before `db81c8d45371a3fef87d87d0a6f41d0893a3501e75d32c9d217004f0f71e9a32`, after `5b94aea946701a839d6f2fc68865ba59b0d07e3d54e14b080b49b83a6a0c8436`.
`Cargo.lock` sha256 `356c08a23b69f4f900bd39538f105396d91235d36d45bc2e018d2b723af1ce8e` in both, made from the pinned locks (`ce63563d…` and `03b10e44…`, which differ only in corgi's line) with corgi as a path.
A first build of the three mini-01 arms let cargo resolve a fresh `Cargo.lock` (the repo does not track one), with newer dependencies; it was set aside unrun and rebuilt with the pinned locks.
With these probes the initial tick takes 7,682.6 ms before and 7,463.5 after, of which ingest 4,704.5 and 4,553.9.

#### After WIP#176

Measured on mini-01: with corgi at `12f840c5` (WIP#176), `route_leaf` copies an `i64` in 0.912 ns in the initial tick and 1.387 ns in the rest, faster than both #175 (1.039 and 1.605) and the old gathers before #175 (0.939 and 1.459).
Bytes are back to the old gathers' cost: 0.320 and 0.425 ns, against 0.438 and 0.529 at #175 and 0.317 and 0.422 before it.
The readout takes 72.3 ms less than at #175 in the initial tick and 239.9 ms less in the rest.
Lists of leaves cost the same at #175 and #176; their 8 ms excess over `3c36b9be` in the initial tick persists and is still unexplained.

LDBC SF1 mixed, ms (ns a row in, or ns a value for the copies), probe builds; #175 is `942d50a7` with corgi `e3248730`, #176 is `17c1b290` with corgi `12f840c5`, four runs each, interleaved:

| Part | Initial tick, #175 | #176 | Rest, #175 | #176 |
|---|---|---|---|---|
| **readout** | **826.9 (5.08)** | **754.6 (4.63)** | **1,955.9 (7.09)** | **1,716.0 (6.22)** |
| `flat_all` | 772.1 (4.74) | 700.5 (4.30) | 1,859.5 (6.74) | 1,619.8 (5.87) |
| leaf copies, `i64` | 557.3 (1.039 a value) | 489.3 (0.912) | 1,669.3 (1.605) | 1,442.4 (1.387) |
| leaf copies, `u8` | 10.6 (0.438 a value) | 7.8 (0.320) | 65.8 (0.529) | 52.8 (0.425) |
| lists of leaves, all | 203.2 (1.25) | 202.6 (1.24) | 116.8 (0.42) | 116.9 (0.42) |
| `route_to`'s scan | 47.2 (0.29) | 47.2 (0.29) | 81.2 (0.29) | 81.1 (0.29) |

A second interleaved set of the same two binaries (three runs of #175, four of #176) gave the same: `i64` copies at 1.048 and 0.916 ns a value in the initial tick and 1.585 and 1.385 in the rest, readouts 837.3 and 764.3 ms in the initial tick and 1,944.8 and 1,721.0 in the rest.

Against the probe build before #175 (`b025c8d6`, corgi `3c36b9be`), interleaved, three runs each, the readout at #176 takes 218.8 ms less in the initial tick (973.5 against 754.7) and 531.5 ms less in the rest (2,250.1 against 1,718.6).
In that set the old gathers copy an `i64` in 0.939 ns in the initial tick and 1.459 in the rest, and #176 in 0.909 and 1.388.
Lists of leaves take 195.5 ms before #175 and 203.6 at #176 in the initial tick (gathers 185.1 to 192.5 ms against 196.4 to 198.2), and 115.8 and 116.8 in the rest.
The 8.1 ms is in `runs_of` (24.1 against 27.3), spans and ends (56.1 against 59.6) and positions (4.2 against 5.1); these run the same code in all three corgis.

How: the probes of "Split by node kind", applied unchanged to a scratch copy of corgi `12f840c5`, with `git archive 17c1b290`, built on mini-01 with the same `Cargo.lock` as the #175 probe build (sha256 `356c08a2…`), mimalloc 0.1.52, rustc 1.96.0.
Runs as in "Split by node kind" (one lock, `nohup` from bash at nice 0, the same checks before and after each run), on 2026-12-08 from 11:06 to 11:30 EST; the second and third sets each began after four checks 30 s apart found no process over 15% of a core.
Thrown out: each binary's first run (the check before them found an interactive `claude` at 17.7% of a core), and a #175 run whose after-check found `mobileassetd` at 60.4% of a core; it and `softwareupdated` stayed busy until 11:16:53.
Its rerun, alone and after they went quiet, took 3% less wire time than any other #175 run (14,668.7 ms against 14,766.8 to 15,162.4), so it was left out too, and the first table is the fresh set that followed.
The 746 answers are the same in every run, and the same as mini-02's runs of `g942d50a7`.
Binary sha256: #176 `1213d259baab210dd060b2bceab22d4f45ef3012a38af18d88ec8e6d6ca8527a`; #175 and before #175 as in "Split by node kind".
The pinned `Cargo.lock` at `17c1b290` differs from `942d50a7`'s only in corgi's line (sha256 `f4c4309003a879762f06c2e092222b4ca9bb5610832b1a3a15a1f8b889ab04e0`).

#### The initial tick against base after WIP#175

Measured untimed on mini-01: the initial tick at `942d50a7` (the code of `2ccf49c4`) takes 7,422.9 ms against 7,329.0 for base `697cd04a`, 93.9 ms (1.3%) slower; the run takes 14,948.2 ms of wire time against 17,502.6 (−14.6%).

| Arm | Initial tick, ms | Wire, ms |
|---|---|---|
| head `942d50a7` | 7,412.7, 7,421.6, 7,434.3 (mean 7,422.9) | 14,946.1, 14,931.7, 14,966.7 (14,948.2) |
| base `697cd04a` | 7,331.6, 7,329.6, 7,325.7 (7,329.0) | 17,499.7, 17,496.2, 17,512.0 (17,502.6) |

On mini-02 the head `26b77755` was 4.2% slower in the initial tick ("Head against base"); the two numbers are from different machines and different heads, so the drop is not all #175's.
How: `benchmark.py`, the same machine, lock, checks and priority as the split above, interleaved base, head, head, base, base, head, from 10:28 to 10:31 EST, each binary's first run left out.
The 746 answers are the same in all six runs, and the same as mini-02's.
Binary sha256: head `29dae62a4a589c025d803d014a57ded81e6694eaff5ab3aa645e999267c7edfc` (`Cargo.lock` `03b10e4434914632ae3984f5cba3d9980bb12c42b0745434facf16eae86dc08f`), base `8d9f5b66899218e9129a02d6aec8c1de2846c7d4b4daeb9be431b38a47b6c0ca`, the binary of "Head against base", built earlier on mini-01 (`Cargo.lock` `32ef871efc409c89d95fb55c49c57f80bc666228b135957a1e08726dcf12751c`).

### How it was measured

On mini-02 (`Mac16,10`, Apple M4), mimalloc 0.1.52 in every binary, builds on mini-01; 24 runs under the bench lock, timed and untimed builds of all three arms, interleaved A B C C B A and then the reverse, with checks for builds, servers and copies before and after each run.
Each timed arm's first run was left out: XProtect was scanning the newly copied binaries.
Probes sit in a scratch copy of corgi (`3c36b9be` for the head, `915dfcc3` for the others) reached by a `[patch]`, and in DDIR measurement-only timers; nothing is committed.
The timed head's tick is within 4 ms of the untimed head's.
The 746 answers match in all 24 runs.
Binary sha256: timed head `ce6ba751e5a91d7c3a5d2f6aa9ee3e9ec8e8b6352890a914d750863905310652`, timed `1993629c` `069e3685f171dc4a802abf4500e3d7910b3de533fc46242f93ab36c2ed527df5`, timed base `960bfcbce54ef5c1813e8656c924d0ea526ce8a62bec8f8e0d6ff88ba332c8fe`, untimed head `08ef05a033e2e4666be430c3ce37b18ad50adef259da91d66b31fa92c1ee9d11`, untimed `1993629c` `c26e592d4c762545eb9805bc4239980e532fa49a1514618f399980b6084013ff`, untimed base `8d9f5b66899218e9129a02d6aec8c1de2846c7d4b4daeb9be431b38a47b6c0ca`.

## Ingest

At `c8f00302` the initial tick of SF1 was 16.9% slower than at `1993629c`.
Three steps explained it: the readout (+410 ms), the sort (+381 ms) and consolidation (+307 ms).

- Consolidation now takes 2.71 ns a row, against 5.10 before and 3.24 at `1993629c`.
- The readout now takes 6.05 ns a row in the initial tick, against 7.08 before; merge's readout share fell from 470.8 ms to 89.6 ms.
- Flat's sort packing fires in 506 of the 736 places the initial tick's sorts try it but does not pay on LDBC, where hashed keys use 64 bits and ids 37 to 46: with packing off the sort takes 17.16 ns a row against 18.03 with it, and 15.69 at `1993629c`.
  The remaining 1.47 ns a row is in the key fields, by level; what there costs it is not yet shown ("The sort's excess").

### Ingest's readout, split

Ingest's readout is almost all `flat_all`, the gather inside `into_corgi` that resolves the route to the sorted, consolidated rows; reading the value out, the heap's drop and DDIR's work around the call are each small.
Corgi's fallback that copies every column (taken when a sum's lanes are out of row order, or a select survives) never fires: it was off in all 72,481 `into_corgi` calls of the run, ingest's and every other operation's.

LDBC SF1 mixed, ms a run (ns a row in), two runs, measured on mini-03:

| Part | Initial tick | Rest |
|---|---|---|
| Readout, total | 970.0, 983.3 (5.96, 6.04) | 2,269.1, 2,254.7 (8.22, 8.17) |
| DDIR before the call: `release`, `route_to`, `release`, the product | 46.3, 47.9 (0.28, 0.29) | 80.5, 81.7 (0.29, 0.30) |
| `flat_all`: resolving the route | 918.1, 929.8 (5.64, 5.71) | 2,178.0, 2,162.3 (7.89, 7.84) |
| `sums_in_order` | 0.0, 0.0 | 0.3, 0.3 |
| Value readout, total | 4.9, 4.8 (0.03) | 7.0, 7.1 (0.03) |
| …integer row ends to `usize` | 4.3, 4.2 | 1.7, 1.8 |
| …columns moved | 0.2, 0.2 | 1.6, 1.6 |
| …columns copied, shared, or sum lanes gathered | 0 | 0 |
| Heap drop | 0.4, 0.4 | 1.0, 0.9 |
| DDIR after the call: split, `from_rows` | 0.4, 0.4 | 2.0, 1.9 |

The same span as the 3,090.5 ms of "Readout in one call" below measures 3,107.0, 3,110.6 and 3,106.6 ms in three runs here.

Counts, the same in every run:
- Calls: 550 in the initial tick (162.8 M rows in, 131.7 M out), 5,584 in the rest (275.9 M in, 226.8 M out).
- Leaves moved: 3,261 (5.62 GB) in the initial tick, 37,402 (10.43 GB) in the rest; none copied and none shared from the input.
- Row ends converted to `usize`, all from columns the heap wrote: 80 lists (142 MB) in the initial tick, 3,610 (86 MB) in the rest; 1,125 and 11,807 lists have stride ends and need nothing written.
- No sum appears in ingest's output, and no select survives `flat_all`.

Shape: every call returns a product of two one-row lists, the rows `(key, val, time)` and the `i64` sums.
Leaves are `i64` and `u8`, with `f64` in 21 of 263 shapes; strings are lists of `u8`, whose ends the heap wrote in 111 shapes and are a stride in 35.
Most rows go through four shapes: `(i64, i64, (i64))` and `(i64, (i64, i64), (i64))` in the initial tick, `((i64, (i64, i64)), i64, (i64))` and `((i64, (i64, u8)), i64, (i64))` in the rest.

Worked out from the moved bytes, not timed: `flat_all` writes about 36 to 38 bytes an output row, about 7.0 ns an output row in the initial tick and 9.6 in the rest.
The initial tick is cheaper a row while writing about the same bytes a row; these probes do not show why.
`flat_all`'s own parts (`positions_of`, the per-field `gather_runs`, the span gather for string lists, the release of the gathered-from columns) were not split.

How: a `git archive` of `b03896a2` with `apply_ingest.py onecall` and a `[patch]` to a scratch copy of corgi `3c36b9be` with probes in `bridge.rs` (not committed), built on mini-01, and an untimed archive of the same commit.
Measured on mini-03 (`Mac16,10`, Apple M4, 16 GiB) under its bench lock, at normal priority, one run at a time, with no `rustc` or `cargo` running; mimalloc 0.1.52, the server's allocator.
A first timed run was left out: macOS's XProtect scanned the newly copied binary just before it.
The timers add 0.66% to wire time (timed 15,569.1 and 15,726.6 ms, untimed 15,490.1 and 15,600.4).
The 746 answers match in all six runs, and match mini-02's runs of `b03896a2`.
Binary sha256: timed `949cf6aeca4b60c0bd509eaf219124349aed5e1aa10bc7eeee26367b055fe0e6`, untimed `4562ec1e1291c9c9afc20d3c6455822a72954fc46a2655a5ee5249fe8b142a9d`; `Cargo.lock` sha256 untimed `ce63563d…`, timed `356c08a2…`, differing only in corgi's source line.

## Readout in one call: advance, extract, containers, settle

Each operation group now reads its results out with one `into_corgi` call, as ingest and merge have since `2a38ac64`; each change was measured alone against the commit before it.

How: LDBC SF1 mixed, authored plans, one worker, on mini-02 (`Mac16,10`, Apple M4, 16 GiB), under `~/Projects/pr-1120/.bench-lock`, two runs an arm, interleaved (before, after, after, before), at normal priority, with no `rustc`, `cargo`, other `ddir_server`, copy (`rsync`, `scp`, `cp`, `ditto`, `tar`, `gzip`) or busy XProtect before or after any run (`run-ops2.sh`).
The advance, extract and container numbers are clean reruns from 08:25 to 08:34 EST on 2026-12-08, with the same binaries (same sha256) as the first runs, which a data copy overlapped (see "Measurement hygiene"); each section keeps one line with the first runs' means.
Each arm is a `git archive` of its commit with measurement-only timers (`apply_opsteps.py`, in the session scratchpad and copied to `~/Projects/pr-1120` on mini-02), built on mini-01 with `cargo build --release -p ddir-server`, one `Cargo.lock` for all arms (sha256 `ce63563d…`, corgi `3c36b9be`, mimalloc 0.1.52, the server's allocator).
The timers time each operation from entry to return, its heap's drop included, and each readout inside it: `to_corgi`, `into_corgi` with the heap's drop, and the copy or move of the diffs.
Totals are whole-run, loading included, as of the last print, at most 100 ms before the run ends, so call and row counts differ by up to 1.5% between runs; compare ns a row.
Before, the heap's drop is outside the readout; after, it is inside, as in `INGEST.md`.

### Advance (`7d966e12`)

Ms (ns a row in), before `89b22e65`, after `7d966e12`:

| | before | after |
|---|---|---|
| advance readout | 117.3, 119.0 (0.49, 0.49) | 91.8, 89.8 (0.39, 0.37) |
| advance, all steps | 1615.0, 1626.0 (6.71, 6.76) | 1562.0, 1587.1 (6.67, 6.62) |

Advance saves about 0.1 ns a row in its readout and about 0.1 in all, about 20 ms of 1.6 s over the run.
Its readout was already small: its pieces are routes, which both readouts resolve by one gather.
Wire time of the timed builds, ms: before 15,640.8 and 15,722.3, after 15,630.3 and 15,585.8; initial tick 7,807.1 and 7,855.9, after 7,831.8 and 7,831.6.
The 746 answers are the same in all four runs.
A first clean-rerun set was set aside: an interactive `claude` session on mini-02 used 19.6% of a core at the check before its second run; it gave all steps 6.68 and 6.64 ns a row before, 6.57 and 6.62 after, the same conclusion.
Binary sha256: before `78072be789c798042fe918489cd893f484a41a86683bc21622c837130b4e78c8`, after `460b1c6cbbe98c08e566effc99252ba5bdafbf6053edc89bf7bb539b260fb8f7`.
The first runs, which the copy overlapped, had means of 117.0 and 92.3 ms for the readout and 1,627.0 and 1,565.7 ms for all steps, before and after, and put the saving at about 0.2 ns a row, 60 ms.

The same timers show where the remaining `to_corgi` readouts are, before this group's changes, ms (ns a row in), the mean of the two before runs: container `select` 959.5 (7.21), `settle` 729.5 (0.82), `Updates::select` 94.7 (8.22), extract 0.6 (0.00; it rarely splits); ingest, outside these operations, reads out 3,071.9 ms with `into_corgi`.

### Extract (`b03896a2`)

Ms (ns a row in), before `198149a9`, after `b03896a2`:

| | before | after |
|---|---|---|
| extract readout | 0.6, 0.6 (0.00, 0.00) | 0.6, 0.6 (0.00, 0.00) |
| extract, all steps | 105.1, 108.5 (0.31, 0.32) | 108.8, 107.3 (0.32, 0.31) |

On LDBC extract almost never splits a chunk: it keeps or ships 4,891 chunks whole, with no readout, so the change does not show here.
Wire time of the timed builds, ms: before 15,674.1 and 15,599.7, after 15,561.8 and 15,606.0; initial tick 7,773.9 and 7,814.3, after 7,803.2 and 7,792.9.
The 746 answers are the same in all four runs, and the same as in the advance runs.
The first runs, which the copy overlapped, had means of 0.65 and 0.6 ms for the readout and 105.7 and 108.4 ms for all steps, before and after.
Binary sha256: before `0fe144eb498c131abd47b9a4c6e46f8cc39fad3c514d982ea7b6db2bc1654cb5`, after `10a1502bb14b360c50fe6eab8ad241ff8d02a01a06fa7d455d76c399f71ff92a`.

### Containers (`1a93bb42`)

Ms (ns a row in), before `b03896a2`, after `1a93bb42`:

| | before | after |
|---|---|---|
| container `select` readout | 959.8, 961.9 (7.21, 7.23) | 813.6, 802.7 (6.11, 6.03) |
| container `select`, all steps | 1051.8, 1057.7 (7.90, 7.95) | 906.0, 895.6 (6.81, 6.73) |
| `Updates::select` readout | 95.9, 95.1 (8.32, 8.25) | 86.5, 86.9 (7.51, 7.54) |
| `Updates::select`, all steps | 114.9, 114.0 (9.97, 9.90) | 103.6, 103.8 (8.99, 9.01) |
| `results_in` readout | 3.0, 2.9 (0.36, 0.35) | 1.0, 1.0 (0.12, 0.12) |
| `Updates::consolidate` readout | 1.3, 1.3 (10.89, 10.63) | 1.4, 1.4 (11.72, 11.74) |
| `regather` readout | 0.1, 0.1 (0.99, 0.98) | 0.1, 0.1 (0.90, 0.90) |

Container `select` saves about 1.1 ns a row in its readout, about 150 ms over the run; with `Updates::select` and `results_in`, the group saves about 160 ms.
`Updates::consolidate` is 0.1 ms slower over 746 calls of about 165 rows each, where the one readout's fixed cost outweighs the copies it saves.
A first version passed the inputs' values to every readout; its consolidate readout took 1.6 ms, because it searched the parts' columns for buffers it could never share, so only `results_in`, where the heap can leave a time lane unchanged, passes them now.
Wire time of the timed builds, ms: before 15,544.0 and 15,569.1, after 15,504.2 and 15,547.4; initial tick 7,823.2 and 7,843.0, after 7,780.2 and 7,774.1.
The 746 answers are the same in all four runs, and the same as in the advance and extract runs.
The first runs, which the copy overlapped, had means of 946.0 and 798.0 ms for the container `select` readout and 1,037.6 and 889.9 ms for all its steps, before and after.
Binary sha256: before as for extract's after, after `a2e287d6ac874ab147cc3cd81b427eff683a044019c49a97d5ad854a51a0a666`.

### Settle (`26b77755`)

Ms (ns a row in), before `4fea991e` (the code of `1a93bb42`), after `26b77755`:

| | before | after |
|---|---|---|
| settle readout | 704.9, 706.3 (0.80, 0.80) | 7.5, 8.0 (0.01, 0.01) |
| settle, all steps | 1446.9, 1446.0 (1.63, 1.63) | 787.9, 765.1 (0.89, 0.86) |

Settle saves about 698 ms a run in its readout and about 670 ms in all.
Before, `to_corgi` copied every column that the coalesce's concatenation or the split's ranges had just written; now `into_corgi` moves them out.
Rows in count every chunk settle is given, coalesced, split or neither: 885.7 M over the run in every run, in 35,212 to 35,271 calls.
The coalesce passes the run's values to the readout only when one chunk of the run holds rows, the one case where the heap hands an input column back unchanged; whether that case occurs on LDBC was not measured.
Wire time of the timed builds, ms: before 15,145.1 and 15,393.3, after 15,014.6 and 15,026.1; initial tick 7,509.3 and 7,713.0, after 7,487.4 and 7,531.3.
The 746 answers are the same in all four runs, and the same as in the advance, extract and container runs.
These runs' checks also looked for copies and XProtect, as in "Head against base", and found none.
A first set of four runs was thrown out: XProtect was busy (32% of a core) at the check before its first run.
Binary sha256: before `0e43b107e97d08b611630b770199ecaac6fd08a9d234d3251de2bc63dc225a04`, after `ed8eaade64e3434c5e7283b80bf4ea8bddbfa2bce71fbde831cca85b38c36e09`.

## Checks at the head

On mini-01, at `c1e258db` (corgi `07c22378`, merge in corgi), under the mini-01 lock with `CARGO_BUILD_JOBS=4`: release tests 422 passed, 0 failed, 11 ignored; debug tests 423 passed, 0 failed, 11 ignored; difftest (`DIFFTEST_SEED=0 DIFFTEST_CASES=2000`) 2000 passed, 0 refused, 0 failed; AoC `run.sh` 33 of 33.
The three tests fewer than before are `merge_items`' tests of its own internals, removed with it.
At `30757763` (the pin bump to `07c22378`): release tests 425 passed, 0 failed, 11 ignored; debug tests 426 passed, 0 failed, 11 ignored.
At `18a28c92` (the merge tests' new reference, corgi `ec09cb7b`): release tests 425 passed, 0 failed, 11 ignored; debug tests 426 passed, 0 failed, 11 ignored.
At `6e3917f4` (the pin bump to `ec09cb7b`) release tests gave 425 passed, 0 failed, 11 ignored; difftest and AoC were not rerun after `17c1b290`.
At `17c1b290` (corgi `12f840c5`): release tests 425 passed, 0 failed, 11 ignored; debug tests 426 passed, 0 failed, 11 ignored; difftest (`DIFFTEST_SEED=0 DIFFTEST_CASES=2000`) 2000 passed, 0 refused, 0 failed; AoC `run.sh` 33 of 33.
The same counts held at `26b77755`.
The counts are one release test and two debug tests fewer than at `89b22e65` (426 and 428): the removed positions-merge tests.

## Decisions waiting on the owner

Done since `213b7e6a`, on the owner's word: the switch to the item merge, its debug-only full check, the positions merge's removal, one `into_corgi` readout in advance, extract, the containers and settle, the reruns of head against base and of the advance, extract and container readouts on mini-02 with no copy running, the corgi pin bumps to `e3248730` (WIP#175), `12f840c5` (WIP#176), `ec09cb7b` (WIP#174) and `07c22378` (WIP#178, WIP#179), keeping DDIR's merge at `ec09cb7b`, and switching to corgi's merge at `07c22378`.

Also done since: which mini-00 results overlapped the corgi agent's runs (below), ingest's readout split, and where the initial tick's gap goes (above, measure only).

1. The initial tick is 4.2% slower than base at SF1 and 7.2% at SF0.1; where it goes is in "The initial tick against base". Both ingest excesses are in corgi: the sort's key fields, and `flat_all`'s positions conversion and zero tags in the readout. Corgi takes both, on the owner's word, with no DDIR change: the positions conversion and zero tags are fixed by WIP#175, now pinned (`942d50a7`), which took 131 ms off the initial tick's readout, about 62% of the 211 ms they cost ("The readout after WIP#175"); the rest is #175's leaf copy, 60 ms slower than the gathers it replaced ("Split by node kind"), which WIP#176, now pinned (`17c1b290`), makes faster than those gathers ("After WIP#176"); the sort's key fields go into a corgi investigation (capture note under "The sort's excess").
Untimed on mini-01 after #175, the initial tick was 93.9 ms (1.3%) slower than base ("The initial tick against base after WIP#175"); at the head (`c1e258db`) it is 0.4% slower on SF1, within spread, and 3.7% slower on SF0.1 ("Head against base").
2. Deep history, where linear still wins (4.33 against 4.76 ns a row), is for the corgi agent if it matters.
3. Decided: switch to corgi's merge now, accepting the gap on lists of non-leaves until corgi covers them; done in `c1e258db`. The question was whether to switch now or wait: with #179 the switch cuts rest-of-run merge time by 4.7% on SF1 and 4.3% on SF0.1, but three shape classes are slower by 1.3 to 2.5 ms each ("Merge in corgi (switched)").

## Measurement hygiene

On mini-00 the corgi agent's rank-merge runs overlapped some of our measurements, because it does not take `~/Projects/pr-1120/.bench-lock`; those runs were discarded and rerun.
It should take the lock.
The item-merge agent once removed another agent's lock by mistake; the lock was missing for about 7 seconds (23:11:05 to 23:11:12 EST on 2026-12-07), during run `i53aec021-d3`, while `ps` showed only our server, and the item agent's build waited for the lock, so that run is clear.
Since 2026-12-08 mini-00 belongs to the corgi agent; we build on mini-01 and measure on mini-02 and mini-03.
From the split by node kind on (2026-12-08, 10:25 EST), measurements run on mini-01, where the builds also run, never at the same time: one lock on mini-01 covers both.
Other agents use mini-00, mini-02 and mini-03.

### Which mini-00 results overlapped the corgi agent's runs

The corgi agent left no transcript, so its activity on mini-00 was read from its files' times, its build folders, and `ps` snapshots our agents took; "clear" means no file or process evidence of corgi activity during our run.
Times are mini-00 local (EST), 2026-12-07; the corgi agent's first file there is at 12:13:42.

Overlapped (the owner decided not to rerun these: the item merge supersedes the survey, and `BUG_REPORT.md` is marked superseded):
1. `corgi-survey-repro/BUG_REPORT.md`, system-allocator results (`survey-n5.tsv`, 12:18:26 to 12:19:58): the headline 2.5x, the ratio table, the per-arrangement table and the largest-gap pairs; corgi probes ran at 12:18:42, 12:19:09 and 12:19:50.
   They were system-allocator numbers, so the rerun is under mimalloc only.
2. `corgi-survey-repro/BUG_REPORT.md`, mimalloc row (`survey-n5-mimalloc.tsv`, 12:20:56 to 12:21:52): a corgi debug build at 12:21:41.
3. Optional: the capture run behind "In DDIR" in `BUG_REPORT.md` (3,731.6 ms, the 1.49 ratio, 12:13:21 to 12:14:04), which overlapped only a 3-second `git worktree add`.

Clear: all of `TIMES_IN_CORGI_MEASUREMENTS.md` (before 12:13); `MERGE_DESIGNS.md`, `EMISSION.md` and `DICTIONARY.md`; `MERGE_POSITIONS.md`'s LDBC, step, repro and readout runs; every table in `INGEST.md`; `MERGE_ITEMS.md`'s repro.
Runs that did overlap and were already left out of every note: six ingest runs and one one-pass run (`INGEST.md`), and `MERGE_POSITIONS.md`'s first run `s7` and step run `m1`.

`MERGE_DESIGNS.md`'s system-allocator table and numbers were dropped, on the owner's word; its mimalloc table remains.
Reruns of the repro go on mini-02, where its captured data now is (`~/Projects/corgi-survey-repro/data`).

A copy of that data from mini-00 to mini-02 (`rsync` over Tailscale) ran from about 04:22 to 06:10 EST on 2026-12-08, during the advance, extract, container and head-against-base runs on mini-02, which checked for builds and servers but not for it.
It used 23.35 s of CPU in 107 minutes (about 0.4% of one core) and read the network and wrote the disk throughout; its effect on those runs was not measured.
The rest of the copy finished over Thunderbolt in 13 s, under the bench lock, with nothing else running.
The head-against-base runs were rerun from 07:57 to 08:01 EST, and the advance, extract and container runs from 08:25 to 08:34 EST, with checks for copies too; their numbers replace the overlapped ones.
Only advance's conclusion changed: it saves about 0.1 ns a row in all, not 0.2.
The settle runs (07:55 to 07:57) came after the copy and checked for copies too.
