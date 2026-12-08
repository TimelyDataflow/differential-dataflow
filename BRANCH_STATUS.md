# Branch status: ddir-times-in-corgi

Status at the commit that adds this text, pushed 2026-12-08, for the coordinator.
It covers the work since `9018d09e`; each topic has its own note at the repo root, named below.

## Bottom line

Measured, interleaved on mini-02 with no build, server or copy running: the head (`26b77755`) takes LDBC SF1 mixed in 15,066 ms of wire time against 17,366 ms for base `697cd04a` (−13.2%), and SF0.1 in 1,764 ms against 2,044 (−13.7%); all 746 answers match (see "Head against base").
These runs replace earlier ones that a data copy overlapped (see "Measurement hygiene").
The initial tick is still slower than base, by 4.2% at SF1 and 7.2% at SF0.1; that is ingest (`INGEST.md`).
Settle now reads out with one `into_corgi` call too (`26b77755`): its readout fell from 706 ms a run on SF1 to 8 ms, and settle as a whole from 1,446 ms to 777 (see "Settle").
`CorgiChunk::merge` calls the item merge (`c0836b02`), which checks its input in full in debug builds (`89b22e65`); the positions merge module was removed from DDIR (`198149a9`), and `MERGE_POSITIONS.md` and the repro crate's copy remain as records.
The positions merge (`7ff9efe1`) had taken SF1 from 21,639 ms at `9018d09e` to 17,448 ms on mini-00; the item merge measured faster on every shape, and 3.3% faster on SF1 and 3.9% on SF0.1 than the positions merge on mini-02.
Ingest consolidates in one pass, and ingest, merge, advance, extract, the containers and settle each read their outputs out with one `bridge::into_corgi` call; `to_corgi` remains only in tests that read a value and keep using the heap.
Ingest's readout, 3,107 ms a run on SF1, is 95.6% `flat_all`, the gather that resolves its rows' route; corgi's copy-every-column fallback never fires, and nothing is copied out (see "Ingest's readout, split").
Corgi is pinned at `3c36b9be`, the merge commit of frankmcsherry/WIP#173, which makes `into_corgi` public; no other corgi change was made or needed.

## Head against base

LDBC mixed, authored plans, one worker, on mini-02 (`Mac16,10`, Apple M4, 16 GiB), under `~/Projects/pr-1120/.bench-lock`, at normal priority, interleaved base, head, head, base, base, head at each scale (`run-ops2.sh`, tags `e1` to `e3`), on 2026-12-08 from 07:57 to 08:01 EST.
Before and after every run a check found no `rustc`, `cargo`, other `ddir_server`, `rsync`, `scp`, `cp`, `ditto`, `tar` or `gzip`, no busy XProtect, and no process over 15% of a core; the one match was an idle `pollard` (0% CPU, up 7 days), which the earlier runs' checks show too.
Both arms are untimed builds of `git archive <commit>` with `cargo build --release -p ddir-server` on mini-01, rustc 1.95.0, `CARGO_BUILD_JOBS=4`, mimalloc 0.1.52 (the server's allocator), copied to mini-02 by scp under the bench lock.
Head is `26b77755`; its `Cargo.lock` sha256 is `ce63563dd8e62e8c7015a5b54febbaac36ddcbf90167d18af66dbe1068255993` (corgi `3c36b9be`), binary sha256 `bac5f3eee5e98223dcaeb72844dbfed26adcc656b2d6068268e67565f283dd52`.
Base `697cd04a` resolves corgi `915dfcc3`; its `Cargo.lock` sha256 is `32ef871efc409c89d95fb55c49c57f80bc666228b135957a1e08726dcf12751c`, differing from the head's only in corgi's line, binary sha256 `8d9f5b66899218e9129a02d6aec8c1de2846c7d4b4daeb9be431b38a47b6c0ca`, the same binary as in the earlier runs.
Ms:

| Arm | SF0.1 wire | SF0.1 tick | SF1 wire | SF1 tick |
|---|---|---|---|---|
| head `26b77755` | 1767.8, 1760.7, 1764.3 (mean 1764.3) | 605.9, 605.4, 600.9 (604.1) | 15053.2, 15063.5, 15081.9 (15066.2) | 7568.8, 7567.4, 7586.9 (7574.4) |
| base `697cd04a` | 2042.1, 2044.0, 2044.5 (2043.5) | 561.4, 564.7, 563.8 (563.3) | 17312.7, 17366.9, 17419.0 (17366.2) | 7239.0, 7304.5, 7271.6 (7271.7) |

The head is 13.2% faster than base on SF1 and 13.7% on SF0.1; its initial tick is 4.2% slower on SF1 and 7.2% on SF0.1.
The 746 reads give the same rows and sha256 in all six runs at each scale, and the same as in the earlier runs and the item-merge arm in `MERGE_ITEMS.md`.
At SF0.1 both arms ran about 3% slower than in the earlier runs (base 2,043.5 against 1,982.8 ms); a second interleaved set right after gave base 2,028.3, 2,031.1, 2,037.2 and head 1,758.4, 1,762.0, 1,767.1, so it repeats; the cause was not found.
At SF1 base is within 0.2% of the earlier runs, and within 2.4% of base on mini-00 in `MERGE_POSITIONS.md` (17,778 ms).

The earlier runs, of head `b116cb64` (before settle's change) and the same base, overlapped a data copy on mini-02; their means were head 15,440.1 and base 17,334.1 ms on SF1, and 1,716.9 and 1,982.8 on SF0.1.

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

## Ingest

At `c8f00302` the initial tick of SF1 was 16.9% slower than at `1993629c`.
Three steps explained it: the readout (+410 ms), the sort (+381 ms) and consolidation (+307 ms).

- Consolidation now takes 2.71 ns a row, against 5.10 before and 3.24 at `1993629c`.
- The readout now takes 6.05 ns a row in the initial tick, against 7.08 before; merge's readout share fell from 470.8 ms to 89.6 ms.
- Flat's sort packing fires in 506 of the 736 places the initial tick's sorts try it but does not pay on LDBC, where hashed keys use 64 bits and ids 37 to 46: with packing off the sort takes 17.16 ns a row against 18.03 with it, and 15.69 at `1993629c`.
  The remaining 1.47 ns a row is not explained; it is a corgi question, left open for now.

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

How: LDBC SF1 mixed, authored plans, one worker, on mini-02 (`Mac16,10`, Apple M4, 16 GiB), under `~/Projects/pr-1120/.bench-lock`, two runs an arm, interleaved (before, after, after, before), at normal priority, with no `rustc`, `cargo` or other `ddir_server` running before or after any run.
Each arm is a `git archive` of its commit with measurement-only timers (`apply_opsteps.py`, in the session scratchpad and copied to `~/Projects/pr-1120` on mini-02), built on mini-01 with `cargo build --release -p ddir-server`, one `Cargo.lock` for all arms (sha256 `ce63563d…`, corgi `3c36b9be`, mimalloc 0.1.52, the server's allocator).
The timers time each operation from entry to return, its heap's drop included, and each readout inside it: `to_corgi`, `into_corgi` with the heap's drop, and the copy or move of the diffs.
Totals are whole-run, loading included, as of the last print, at most 100 ms before the run ends, so call and row counts differ by up to 1.5% between runs; compare ns a row.
Before, the heap's drop is outside the readout; after, it is inside, as in `INGEST.md`.

### Advance (`7d966e12`)

Ms (ns a row in), before `89b22e65`, after `7d966e12`:

| | before | after |
|---|---|---|
| advance readout | 117.0, 117.0 (0.49, 0.50) | 92.6, 91.9 (0.40, 0.39) |
| advance, all steps | 1653.4, 1600.5 (6.95, 6.84) | 1566.8, 1564.5 (6.70, 6.64) |

Advance saves about 0.1 ns a row in its readout and about 0.2 in all, about 60 ms of 1.6 s over the run.
Its readout was already small: its pieces are routes, which both readouts resolve by one gather.
Wire time of the timed builds, ms: before 15,339.3 and 15,581.8, after 15,461.3 and 15,482.4; initial tick 7,671.9 and 7,788.4, after 7,666.1 and 7,742.3.
The 746 answers are the same in all four runs.
Binary sha256: before `78072be789c798042fe918489cd893f484a41a86683bc21622c837130b4e78c8`, after `460b1c6cbbe98c08e566effc99252ba5bdafbf6053edc89bf7bb539b260fb8f7`.

The same timers show where the remaining `to_corgi` readouts are, before this group's changes, ms (ns a row in): container `select` 943.9 (7.09), `settle` 732.5 (0.83), `Updates::select` 94.5 (8.20), extract 0.6 (0.00; it rarely splits); ingest, outside these operations, reads out 3,090.5 ms with `into_corgi`.

### Extract (`b03896a2`)

Ms (ns a row in), before `198149a9`, after `b03896a2`:

| | before | after |
|---|---|---|
| extract readout | 0.6, 0.7 (0.00, 0.00) | 0.6, 0.6 (0.00, 0.00) |
| extract, all steps | 107.7, 103.6 (0.32, 0.30) | 107.4, 109.4 (0.32, 0.32) |

On LDBC extract almost never splits a chunk: it keeps or ships 4,891 chunks whole, with no readout, so the change does not show here.
Wire time of the timed builds, ms: before 15,244.9 and 15,551.0, after 15,429.6 and 15,578.5; initial tick 7,579.9 and 7,773.5, after 7,661.1 and 7,728.6.
The 746 answers are the same in all four runs, and the same as in the advance runs.
Binary sha256: before `0fe144eb498c131abd47b9a4c6e46f8cc39fad3c514d982ea7b6db2bc1654cb5`, after `10a1502bb14b360c50fe6eab8ad241ff8d02a01a06fa7d455d76c399f71ff92a`.

### Containers (`1a93bb42`)

Ms (ns a row in), before `b03896a2`, after `1a93bb42`:

| | before | after |
|---|---|---|
| container `select` readout | 934.6, 957.3 (7.02, 7.19) | 799.1, 796.9 (6.00, 5.99) |
| container `select`, all steps | 1023.5, 1051.6 (7.69, 7.90) | 889.1, 890.7 (6.68, 6.69) |
| `Updates::select` readout | 94.8, 94.2 (8.23, 8.18) | 84.2, 84.1 (7.31, 7.30) |
| `Updates::select`, all steps | 114.0, 113.9 (9.89, 9.88) | 101.0, 101.0 (8.77, 8.76) |
| `results_in` readout | 2.7, 3.0 (0.33, 0.36) | 1.0, 1.1 (0.13, 0.13) |
| `Updates::consolidate` readout | 1.3, 1.3 (10.40, 10.52) | 1.4, 1.4 (11.60, 11.65) |
| `regather` readout | 0.1, 0.1 (0.97, 1.00) | 0.1, 0.1 (0.87, 0.88) |

Container `select` saves about 1.0 ns a row in its readout, about 145 ms over the run; with `Updates::select` and `results_in`, the group saves about 160 ms.
`Updates::consolidate` is 0.1 ms slower over 746 calls of about 165 rows each, where the one readout's fixed cost outweighs the copies it saves.
A first version passed the inputs' values to every readout; its consolidate readout took 1.6 ms, because it searched the parts' columns for buffers it could never share, so only `results_in`, where the heap can leave a time lane unchanged, passes them now.
Wire time of the timed builds, ms: before 15,252.8 and 15,553.6, after 15,400.2 and 15,430.3; initial tick 7,560.9 and 7,779.7, after 7,630.1 and 7,706.0.
The 746 answers are the same in all four runs, and the same as in the advance and extract runs.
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

On mini-01, at `26b77755` (the head's code): release tests 425 passed, 0 failed, 11 ignored; debug tests 426 passed, 0 failed, 11 ignored; difftest (`DIFFTEST_SEED=0 DIFFTEST_CASES=2000`) 2000 passed, 0 refused, 0 failed; AoC `run.sh` 33 of 33.
The counts are one release test and two debug tests fewer than at `89b22e65` (426 and 428): the removed positions-merge tests.

## Decisions waiting on the owner

Done since `213b7e6a`, on the owner's word: the switch to the item merge, its debug-only full check, the positions merge's removal, one `into_corgi` readout in advance, extract, the containers and settle, and the rerun of head against base on mini-02 with no copy running.

Also done since: which mini-00 results overlapped the corgi agent's runs (below), and ingest's readout split (above, measure only).

1. Whether to split `flat_all` into its parts, to find where ingest's 5.6 to 7.9 ns a row of route resolution goes.
2. Whether to rerun the advance, extract and container runs, which the data copy overlapped (below).
3. The initial tick is 4.2% slower than base at SF1 and 7.2% at SF0.1; the causes found are in `INGEST.md` (sort packing, and 1.47 ns a row of sort not yet attributed, a corgi question, left open for now).
4. Deep history, where linear still wins (4.33 against 4.76 ns a row), is for the corgi agent if it matters.

## Measurement hygiene

On mini-00 the corgi agent's rank-merge runs overlapped some of our measurements, because it does not take `~/Projects/pr-1120/.bench-lock`; those runs were discarded and rerun.
It should take the lock.
The item-merge agent once removed another agent's lock by mistake; the lock was missing for about 7 seconds (23:11:05 to 23:11:12 EST on 2026-12-07), during run `i53aec021-d3`, while `ps` showed only our server, and the item agent's build waited for the lock, so that run is clear.
Since 2026-12-08 mini-00 belongs to the corgi agent; we build on mini-01 and measure on mini-02 and mini-03.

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
The head-against-base runs were rerun from 07:57 to 08:01 EST, with checks for copies too, and their numbers replace the overlapped ones; the advance, extract and container runs were not rerun.
The settle runs (07:55 to 07:57) came after the copy and checked for copies too.
