# Merge survey slowdown: a corgi-only reproduction

**Superseded.** DDIR's merge no longer surveys: it merges by item descent (`MERGE_ITEMS.md`, `c0836b02`), so the survey timings below are kept as a record and will not be rerun.
They are not data in any case: those under the system allocator are not, and both the system-allocator results and the mimalloc row ran while the corgi agent's probes and a build were active on mini-00 (`BRANCH_STATUS.md`, "Which mini-00 results overlapped the corgi agent's runs").

## Summary

On 150 survey inputs captured from LDBC SF1, flat's `Heap::survey` over whole rows takes 2.5 times as long as corgi's reference `survey_groups` over `(key, val)`, with the system allocator (5558 against 2218 ms).
That ratio combines two factors, which this crate measures separately.
Flat against reference on the same unit: 1.19 times over `(key, val)` (2649 against 2218 ms) and 1.04 times over whole rows (5558 against 5361 ms).
Whole rows against `(key, val)` on the same engine: 2.42 times on the reference engine and 2.10 times on flat.
The same pairs, in the same binary linked with mimalloc as DDIR's server is, give flat against reference 1.19 and 1.17, whole rows against `(key, val)` 1.89 and 1.86, and 2.20 overall.
Flat and the reference engine report identical runs for every pair, on both units.

## The symptom

DDIR's merge of two sorted, consolidated chunks surveys how their rows interleave.
DDIR at 1993629c called corgi's reference `survey_groups` over `(key, val)`; DDIR at 9018d09e calls flat's `Heap::survey` over whole rows `(key, val, time)`.
On LDBC SF1 (authored plans, one worker), per-step timers measured the merge's survey at 2.4 s (2383 and 2444 ms in two runs) at 1993629c and 5.0 to 5.1 s (5035 and 5120 ms) at 9018d09e.
That change includes both the engine change (reference to flat) and the unit change (`(key, val)` to whole rows), so LDBC alone cannot tell them apart.
Those measurements are in `~/Projects/dd-master-next-lanes/TIMES_IN_CORGI_MEASUREMENTS.md` on mini-01, section 2.

## The synthetic measurement before this one

DDIR's `runtime::chunk::bench::merge_shapes` test timed a survey alone on synthetic chunks of 2^20 rows per side (source: `TIMES_IN_CORGI_MEASUREMENTS.md`, section 2, measured on mini-01 in the 9018d09e test binary).
In the `ldbc` shape each key holds one or two times on each side; in the `many` shape each key holds 64 times on each side.
Times are one `u64` lane, keys are integers and values are 0; flat times include the view.

| Shape | reference `(key, val)` | reference whole rows | flat `(key, val)` | flat whole rows |
|---|---|---|---|---|
| ldbc | 12.84 ms | 25.16 ms | 23.60 ms | 46.62 ms |
| many | 0.44 ms | 34.48 ms | 1.64 ms | 27.55 ms |

In that shape flat took 1.84 to 1.85 times as long as the reference engine on either unit, which is larger than the 1.04 to 1.19 measured on the captured data below.

## The captured pairs

The pairs are the inputs of `Heap::survey` in DDIR's merge, captured from one LDBC SF1 mixed run of DDIR at 9018d09e.
Each side is a `Value`, `Prod([keys, vals, Prod(time lanes)])`, written with `corgi::bytes::write_to`, so `(key, val)` and whole rows come from the same file; each side's diffs are written too, for `MERGE_DESIGNS.md`.
`data/` holds 600 files of pairs (`pair-<idx>-a.bin`, `-b.bin`, `-a.diffs.bin`, `-b.diffs.bin`), `manifest.tsv` and the capture run's server log, 7.6 GB in all.
The run made 3507 merge surveys taking 5076.4 ms in all.
The pairs are the 100 surveys with the largest times in an earlier timing-only run, and a sample of 50 of the others (Python's `random.seed(0)`), found again in the capture run by their arrangement, rows per side and occurrence.
In the capture run the kept pairs took 3731.6 ms, 73.5% of the survey time (the 100: 73.3%; the 50: 0.2%).
The two runs made the same 3507 calls by rows per side; their order differed from the 3268th call on, which is why pairs are found by what they are and not by position.

Each pair records the arrangement it came from: the spine's operator address (`label`), the operator (`CorgiArrange` for every kept pair) and the DDIR program it was installed by (`program`).
The binding inside the program was not recovered.
Two arrangements of LDBC query ic5 hold 75 of the 150 pairs, and 2909 of the 3732 ms the kept pairs took inside DDIR.

## Results

`cargo run --release -- data 5` on mini-00; each time is the least of 5 runs; a flat time includes viewing both sides into a new `Heap`; the views took 0.3 ms over `(key, val)` and 0.5 ms over whole rows, in all.
An earlier run with 1 run per variant gave totals within 1.3% of these.

| Allocator | reference `(key, val)` | flat `(key, val)` | reference whole rows | flat whole rows |
|---|---|---|---|---|
| system (this crate) | 2218.4 ms | 2648.6 ms | 5361.0 ms | 5558.1 ms |
| mimalloc 0.1.52 | 1543.8 ms | 1833.6 ms | 2916.8 ms | 3403.7 ms |

| Ratio | system | mimalloc |
|---|---|---|
| flat / reference, `(key, val)` | 1.19 | 1.19 |
| flat / reference, whole rows | 1.04 | 1.17 |
| whole rows / `(key, val)`, reference | 2.42 | 1.89 |
| whole rows / `(key, val)`, flat | 2.10 | 1.86 |
| flat whole rows / reference `(key, val)` | 2.51 | 2.20 |

By arrangement, with the system allocator (pairs; ms for reference `(key, val)`, flat `(key, val)`, reference whole rows, flat whole rows; and the same calls' survey time measured inside DDIR):

| Program | Arrangement | Pairs | ref kv | flat kv | ref rows | flat rows | in DDIR |
|---|---|---|---|---|---|---|---|
| ic5 | `spine@[13, 28]` | 38 | 765.9 | 1446.7 | 2114.6 | 2670.6 | 1846.7 |
| ic5 | `spine@[13, 49]` | 37 | 1002.0 | 611.8 | 2410.9 | 1715.6 | 1062.6 |
| ic14 | `spine@[22, 25]` | 8 | 150.4 | 197.2 | 256.4 | 439.8 | 296.2 |
| ic12 | `spine@[20, 38]` | 8 | 107.1 | 133.9 | 156.0 | 227.0 | 174.2 |
| bi9 | `spine@[31, 42]` | 1 | 33.9 | 56.2 | 87.9 | 111.2 | 61.1 |
| bi9 | `spine@[31, 39]` | 1 | 28.9 | 36.2 | 57.3 | 85.9 | 60.3 |

Flat is slower than the reference engine over `(key, val)` on `spine@[13, 28]` (1.89 times) and faster on `spine@[13, 49]` (0.61 times), though the pairs of the two have the same statistics below.

### The pairs with the largest gaps

The largest flat-over-reference gap over `(key, val)` is pair 2370 (ic5, `spine@[13, 28]`): reference 17.7 ms, flat 49.7 ms; over whole rows, reference 60.4 ms, flat 86.3 ms.
The largest gap over whole rows is pair 659 (same arrangement): reference 45.8 ms, flat 84.7 ms; over `(key, val)`, 22.9 and 48.9 ms.
The largest gap between flat whole rows and reference `(key, val)` is pair 3308 (bi9, `spine@[31, 42]`): 111.2 against 33.9 ms.
A pair where flat is faster over `(key, val)` is pair 1192 (ic5, `spine@[13, 49]`): reference 26.4 ms, flat 17.0 ms; over whole rows 64.3 and 52.7 ms.

These pairs share one form:

| Pair | Rows per side | Key shape | Value shape | Runs over `(key, val)` | Runs over whole rows | Groups both sides hold, `(key, val)` | Their size | Rows equal on both sides | Distinct values per time lane |
|---|---|---|---|---|---|---|---|---|---|
| 2370, 659 | 1,048,576 | `Prod([Int, Prod([Int, Int])])` | `Int` | 1,048,576 | 2,097,152 | 1,048,576 | 1 row on each side | 0 | [2] |
| 1192 | 1,048,576 | `Prod([Int, Prod([Int, Int])])` | `Int` | 1,048,576 | 2,097,152 | 1,048,576 | 1 row on each side | 0 | [2] |
| 3308 | 1,048,576 | `Prod([Int, Prod([Int, Int])])` | `Int` | 1,048,576 | 2,097,152 | 1,048,576 | 1 row on each side | 0 | [2] |
| 736 (ic14) | 933,978 | `Prod([Int, Prod([Int, Int])])` | `Prod([Int, Int])` | 933,978 | 1,867,956 | 933,978 | 1 row on each side | 0 | [2] |
| 1121 (ic12) | 424,183 | `Prod([Int, Prod([Int, Int])])` | `Prod([Int, Int])` | 424,183 | 848,366 | 424,183 | 1 row on each side | 0 | [2] |

In each, every `(key, val)` is on both sides, once on each, at different times; no whole row is on both sides; the time lane holds two values over both sides.
Over all 150 pairs, the groups both sides hold at `(key, val)` are 89,165,494 of one row on each side and 130 of three or four rows.
Every pair's line, with these statistics, is in `results/survey-n5.tsv`; `python3 analyze.py results/survey-n5.tsv` prints the summaries above.

## Check against LDBC

Inside DDIR the kept calls' flat whole-row surveys took 3731.6 ms.
This crate measures them at 5558.1 ms with the system allocator and 3403.7 ms with mimalloc, so the absolute times depend on the allocator, and the repro's system-allocator times are 1.49 times DDIR's.
LDBC measured only two of the four variants, on all calls: flat whole rows against reference `(key, val)` was 5.0 to 5.1 s against 2.4 s, 2.1 times.
On the kept pairs that ratio is 2.51 (system allocator) and 2.20 (mimalloc), so the repro shows a gap of the same direction and a somewhat larger size.
LDBC cannot split the gap into its two factors, so the split above has no LDBC counterpart to check against.
The synthetic `ldbc` shape split it differently from the captured pairs: flat against reference 1.84 to 1.85 there, against 1.04 to 1.19 here; whole rows against `(key, val)` 1.96 to 1.98 there, against 1.86 to 2.42 here.
The selection was not tuned to make these agree.

## How to reproduce

The crate is `~/Projects/corgi-survey-repro` on mini-00; it depends on corgi at frankmcsherry/WIP rev `915dfcc3f86f9a7cd122d02523544c95e104f81f`, built with DDIR's release profile (opt-level 3, `lto = true`, `codegen-units = 1`, debug info).
It also depends on mimalloc 0.1.52, which only the `emission` binary (`EMISSION.md`) uses as its allocator; the survey numbers here use the system allocator.

```text
cd ~/Projects/corgi-survey-repro
cargo build --release
./target/release/corgi-survey-repro data 5 > results/survey-n5.tsv
python3 analyze.py results/survey-n5.tsv
```

The program panics if flat and the reference engine report different runs for any pair, on either unit.
The mimalloc numbers came from a throwaway copy of the crate with `mimalloc = "=0.1.52"` (DDIR's version) added and `#[global_allocator] static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;` appended to `src/main.rs`; its output is `results/survey-n5-mimalloc.tsv`.

The capture, in `capture/` (measurement-only patches, applied to a `git archive` of DDIR, never committed):

```text
# on mini-01, in ~/Projects/dd-master-next-lanes
git archive 9018d09e | ssh mini-00 "mkdir -p ~/Projects/pr-1120/cap9018d09e && tar -x -C ~/Projects/pr-1120/cap9018d09e"
# on mini-00, in ~/Projects/pr-1120 (the LDBC harness, with capture/*.py copied there)
python3 apply_capture.py cap9018d09e && (cd cap9018d09e && cargo build --release -p ddir-server)
python3 benchmark.py sf1-bench --run cap9018d09e c3          # timing only: SURVEY lines in sf1-bench/cap9018d09e-c3.log
python3 select_pairs.py                                      # capture-sig.txt, capture-sig-selection.tsv
DDIR_CAPTURE_SIG=$PWD/capture-sig.txt DDIR_CAPTURE_DIR=<crate>/data python3 benchmark.py sf1-bench --run cap9018d09e c6
python3 manifest.py <crate>/data                             # checks every signature was found; writes data/manifest.tsv
```

The patch prints one `SURVEY` line per merge survey (call index, arrangement, rows per side, view and survey nanoseconds) and one `SPINE` line per arrangement (operator, address, program), and writes the chosen pairs.

## Machine and toolchain

mini-00: `Mac16,10`, Apple M4, 10 cores (4 performance, 6 efficiency), 16 GiB memory, macOS 26.1 (build 25B78).
cargo 1.95.0 (f2d3ce0bd 2026-03-21), rustc 1.95.0 (59807616e 2026-04-14).
