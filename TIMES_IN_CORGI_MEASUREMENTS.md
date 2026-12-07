# Times in corgi: measurements of 697cd04a, 1993629c and 9018d09e

Measured 2026-12-07.

## Bottom line

Built fresh from the exact commits, 9018d09e (ms4a) is 26.6% slower than 1993629c (ms3b) on LDBC SF1 mixed, and 25.9% slower at SF0.1.
The earlier run from copied trees gave the same picture: every total ratio below is within 1.2 points of it.
Merge is the larger cause: on LDBC SF1 it takes about 9.7 s in 9018d09e against 4.2 to 4.4 s in 1993629c.
Of that, the survey over whole rows takes 5.0 to 5.1 s, against 2.4 s for 1993629c's survey over `(key, val)`.
Advance is faster in 9018d09e: 1.97 s against 3.91 to 3.98 s on LDBC SF1.
Advance's calls where no time moves cost 178 ms in 9018d09e against 58 ms in 1993629c; they are 1355 of 9204 calls and 5.6% of the rows.
The single-chunk column sharing that 9018d09e dropped mattered for 492 calls holding 502 rows in all, 0.2 ms against 1.4 ms.
In a synthetic merge alone, 9018d09e takes 1.6 to 2.1 times as long as 1993629c on both shapes measured, including the shape with 64 times per `(key, val)` on each side.

## Machines

LDBC ran on mini-00, and the synthetic merge and advance runs on mini-01.
Both are `Mac16,10`, Apple M4, 10 cores (4 performance, 6 efficiency), 16 GiB memory (`hw.memsize` 17179869184), macOS 26.1 (build 25B78), as `sysctl -n hw.model machdep.cpu.brand_string hw.memsize hw.ncpu hw.perflevel0.physicalcpu hw.perflevel1.physicalcpu` and `sw_vers` report.
The toolchain is cargo 1.95.0 (f2d3ce0bd 2026-03-21) and rustc 1.95.0 (59807616e 2026-04-14).
Nothing else heavy ran on mini-00 during the LDBC runs.

## 1. LDBC from fresh builds of the exact commits

### How the arms were built

Each arm is a `git archive` of its commit from `~/Projects/dd-master-next-lanes` on mini-01, unpacked on mini-00 and built there:

```text
git archive <commit> | ssh mini-00 "mkdir -p ~/Projects/pr-1120/r<commit> && tar -x -C ~/Projects/pr-1120/r<commit>"
ssh mini-00 'cd ~/Projects/pr-1120/r<commit> && cargo build --release -p ddir-server'
```

`Cargo.lock` is ignored by git, so each build resolved its own; all three resolved the same lock file, sha256 `983fd19b3591922557a43c7175b3788ccccd9cf763e43734e952d3a73b28462f`.

| Arm | Commit | Tree | sha256 of `target/release/ddir_server` |
|---|---|---|---|
| base | 697cd04a | c0910c95 | `5fab5e86b2e0434014c01bbc15e59d3bde3c3e83869093924b8f376e49781ce6` |
| ms3b | 1993629c | b474b316 | `5c5aeb4d085f9acb4c1cc78be7ac80ce44d9c25dd35bf811173dce3e2472c1dd` |
| ms4a | 9018d09e | 0975cae4 | `9de43fcc154667639d8395b38e5edb03f2d3846e8aa3daab82afaeb8ae613d41` |

The build trees were deleted after the runs.

### How the runs were made

The harness is `~/Projects/pr-1120` on mini-00: `benchmark.py` for the mixed stream, `isolated.py` for one query at a time, authored plans, one worker.
It imports the LDBC suite from `~/Projects/pr-1120/base/interactive/bench/ldbc` (a tree at 6388a1f2), and reads the prepared request streams in `sf01-bench/` and `sf1-bench/`.
`benchmark.py` runs `~/Projects/pr-1120/<arm>/target/release/ddir_server`.
The script is `~/Projects/pr-1120/run-remeasure.sh`, and its summary `summarize-remeasure.py -v`, whose output is `summary-remeasure.txt`:

```text
order="r697cd04a-s6a r1993629c-s6a r9018d09e-s6a r9018d09e-s6b r1993629c-s6b r697cd04a-s6b"
for scale in sf01 sf1; do for run in $order; do
  python3 benchmark.py "$scale-bench" --run "${run%-*}" "${run#*-}"; done; done
for scale in sf01 sf1; do for run in $order; do
  python3 isolated.py "$scale" "${run%-*}" "${run#*-}" > "logs-remeasure-isolated-$scale-$run.txt"; done; done
for run in r697cd04a-s6c r1993629c-s6c r9018d09e-s6c r9018d09e-s6d r1993629c-s6d r697cd04a-s6d r697cd04a-s6e r1993629c-s6e r9018d09e-s6e; do
  python3 isolated.py sf1 "${run%-*}" "${run#*-}" is5 is6 is7 > "logs-remeasure-alone-sf1-$run.txt"; done
```

Each arm ran twice per scale, interleaved as above.
Every arm gave the same answers: 746 reads, each with the same row count and sha256, in all 6 mixed runs at each scale.

### Totals

Mixed wire time sums the measured (not warm-up) requests; the initial tick is the first epoch's requests; isolated sums each query's measured rounds over all 41 queries.

| Measure (ms) | 697cd04a | 1993629c | 9018d09e | 9018d09e vs 1993629c | 9018d09e vs 697cd04a |
|---|---|---|---|---|---|
| SF0.1 mixed wire, two runs | 2019.0, 2032.7 | 1945.1, 1958.8 | 2454.4, 2458.9 | +25.9% | +21.3% |
| SF0.1 initial tick | 550.1, 560.0 | 556.0, 564.4 | 643.1, 645.1 | +15.0% | +16.0% |
| SF0.1 isolated sum | 2162.4, 2148.3 | 2078.8, 2075.8 | 2587.5, 2582.8 | +24.4% | +19.9% |
| SF1 mixed wire | 17490.8, 17545.3 | 17015.4, 17088.7 | 21552.3, 21614.9 | +26.6% | +23.2% |
| SF1 initial tick | 7272.0, 7298.1 | 7222.6, 7292.3 | 8587.8, 8587.1 | +18.3% | +17.9% |
| SF1 isolated sum | 17429.3, 17455.7 | 16904.4, 16947.3 | 21363.6, 21385.1 | +26.3% | +22.5% |

The percentages compare the means of the two runs.
The two runs of one arm differ by at most 0.7% in wire and isolated totals, and by at most 1.8% in the initial tick.

IS5 to IS7 at SF1, each run alone, three runs, ms:

| Query | 697cd04a | 1993629c | 9018d09e |
|---|---|---|---|
| is5 | 8.67, 8.23, 8.97 | 8.75, 8.82, 8.60 | 8.82, 8.72, 8.83 |
| is6 | 8.02, 7.91, 8.34 | 7.75, 8.13, 7.81 | 7.99, 8.27, 8.15 |
| is7 | 12.23, 11.77, 12.26 | 12.14, 12.42, 12.20 | 12.57, 11.70, 12.52 |

### Per query

Each query's isolated time, the mean of the two runs, ms.
The spread between the two runs of each arm is in `summary-remeasure.txt`; it is at most 31 ms (ic5 at SF1) and under 1 ms for most queries.

| Scale | Query | 697cd04a | 1993629c | 9018d09e | 9018d09e vs 1993629c | 9018d09e vs 697cd04a |
|---|---|---|---|---|---|---|
| SF0.1 | bi1 | 3.3 | 3.4 | 3.5 | +2.8% | +4.2% |
| SF0.1 | bi2 | 3.4 | 3.4 | 3.5 | +2.6% | +3.5% |
| SF0.1 | bi3 | 3.3 | 3.4 | 3.5 | +4.4% | +5.4% |
| SF0.1 | bi4 | 3.6 | 3.7 | 3.9 | +5.3% | +8.4% |
| SF0.1 | bi5 | 3.2 | 3.3 | 3.4 | +4.4% | +5.8% |
| SF0.1 | bi6 | 3.3 | 3.5 | 3.6 | +4.5% | +9.4% |
| SF0.1 | bi7 | 3.1 | 3.2 | 3.3 | +4.8% | +5.8% |
| SF0.1 | bi8 | 3.2 | 3.3 | 3.5 | +3.1% | +6.4% |
| SF0.1 | bi9 | 3.4 | 3.5 | 3.6 | +3.7% | +6.8% |
| SF0.1 | bi10 | 4.0 | 4.0 | 4.1 | +3.5% | +4.4% |
| SF0.1 | bi11 | 3.0 | 3.2 | 3.5 | +6.9% | +14.3% |
| SF0.1 | bi12 | 3.4 | 3.5 | 3.6 | +3.6% | +6.8% |
| SF0.1 | bi13 | 3.4 | 3.5 | 3.7 | +6.3% | +9.9% |
| SF0.1 | bi14 | 4.3 | 4.5 | 4.8 | +8.0% | +12.0% |
| SF0.1 | bi15 | 3.6 | 3.6 | 3.7 | +4.4% | +3.2% |
| SF0.1 | bi16 | 3.2 | 3.4 | 3.4 | +1.4% | +5.7% |
| SF0.1 | bi17 | 3.3 | 3.4 | 3.4 | +1.5% | +6.0% |
| SF0.1 | bi18 | 3.2 | 3.2 | 3.4 | +6.0% | +7.4% |
| SF0.1 | bi19 | 22.0 | 23.0 | 24.8 | +8.0% | +13.1% |
| SF0.1 | bi20 | 3.4 | 3.5 | 3.7 | +4.9% | +6.8% |
| SF0.1 | ic1 | 106.1 | 106.2 | 115.8 | +9.1% | +9.2% |
| SF0.1 | ic2 | 24.4 | 24.3 | 27.4 | +12.9% | +12.0% |
| SF0.1 | ic3 | 29.0 | 29.2 | 34.4 | +17.6% | +18.5% |
| SF0.1 | ic4 | 180.9 | 175.9 | 209.7 | +19.3% | +15.9% |
| SF0.1 | ic5 | 929.6 | 870.3 | 1172.0 | +34.7% | +26.1% |
| SF0.1 | ic6 | 30.2 | 30.3 | 36.3 | +19.8% | +20.2% |
| SF0.1 | ic7 | 28.1 | 28.0 | 32.9 | +17.4% | +17.0% |
| SF0.1 | ic8 | 18.0 | 17.6 | 20.8 | +18.0% | +15.9% |
| SF0.1 | ic9 | 96.9 | 95.1 | 111.4 | +17.1% | +14.9% |
| SF0.1 | ic10 | 56.4 | 55.7 | 69.2 | +24.2% | +22.7% |
| SF0.1 | ic11 | 59.2 | 58.6 | 65.7 | +12.0% | +11.0% |
| SF0.1 | ic12 | 145.3 | 141.4 | 175.4 | +24.1% | +20.8% |
| SF0.1 | ic13 | 41.3 | 41.6 | 49.0 | +17.8% | +18.6% |
| SF0.1 | ic14 | 257.5 | 247.5 | 295.0 | +19.2% | +14.5% |
| SF0.1 | is1 | 7.6 | 7.7 | 8.1 | +5.3% | +6.3% |
| SF0.1 | is2 | 18.5 | 18.4 | 22.1 | +20.0% | +19.0% |
| SF0.1 | is3 | 12.7 | 12.6 | 14.4 | +13.6% | +13.2% |
| SF0.1 | is4 | 7.0 | 7.1 | 8.1 | +14.0% | +15.0% |
| SF0.1 | is5 | 6.1 | 6.1 | 7.1 | +15.2% | +16.8% |
| SF0.1 | is6 | 5.6 | 5.8 | 7.0 | +20.6% | +25.1% |
| SF0.1 | is7 | 8.4 | 8.6 | 9.5 | +9.8% | +13.5% |
| SF1 | bi1 | 3.3 | 3.4 | 3.3 | -3.4% | -0.5% |
| SF1 | bi2 | 3.3 | 3.4 | 3.4 | -2.1% | +0.3% |
| SF1 | bi3 | 3.4 | 3.5 | 3.4 | -0.8% | +1.6% |
| SF1 | bi4 | 3.7 | 3.8 | 3.9 | +2.6% | +5.3% |
| SF1 | bi5 | 3.3 | 3.3 | 3.4 | +3.5% | +4.7% |
| SF1 | bi6 | 4.6 | 4.3 | 4.6 | +5.8% | -0.7% |
| SF1 | bi7 | 3.3 | 3.4 | 3.5 | +2.5% | +4.4% |
| SF1 | bi8 | 3.4 | 3.5 | 3.6 | +2.7% | +4.7% |
| SF1 | bi9 | 3.5 | 3.5 | 3.6 | +3.1% | +4.4% |
| SF1 | bi10 | 4.0 | 4.1 | 4.2 | +2.4% | +4.6% |
| SF1 | bi11 | 3.3 | 3.4 | 3.6 | +6.3% | +7.6% |
| SF1 | bi12 | 3.5 | 3.5 | 3.7 | +4.9% | +6.0% |
| SF1 | bi13 | 3.5 | 3.5 | 3.6 | +3.1% | +5.7% |
| SF1 | bi14 | 4.1 | 4.3 | 4.5 | +4.7% | +10.8% |
| SF1 | bi15 | 3.5 | 3.7 | 3.7 | -1.1% | +5.4% |
| SF1 | bi16 | 3.4 | 3.5 | 3.5 | +1.7% | +4.6% |
| SF1 | bi17 | 3.5 | 3.6 | 3.7 | +2.9% | +5.6% |
| SF1 | bi18 | 3.3 | 3.4 | 3.5 | +3.2% | +6.7% |
| SF1 | bi19 | 144.2 | 146.7 | 155.9 | +6.2% | +8.1% |
| SF1 | bi20 | 3.5 | 3.6 | 3.8 | +6.3% | +8.1% |
| SF1 | ic1 | 769.6 | 765.6 | 808.3 | +5.6% | +5.0% |
| SF1 | ic2 | 48.6 | 47.9 | 55.7 | +16.2% | +14.6% |
| SF1 | ic3 | 121.9 | 121.2 | 145.7 | +20.3% | +19.5% |
| SF1 | ic4 | 624.2 | 604.5 | 720.2 | +19.1% | +15.4% |
| SF1 | ic5 | 10770.6 | 10456.6 | 13710.4 | +31.1% | +27.3% |
| SF1 | ic6 | 212.9 | 208.3 | 259.0 | +24.3% | +21.7% |
| SF1 | ic7 | 60.4 | 57.3 | 72.2 | +26.0% | +19.5% |
| SF1 | ic8 | 34.2 | 33.3 | 42.5 | +27.8% | +24.5% |
| SF1 | ic9 | 500.8 | 482.7 | 576.6 | +19.4% | +15.1% |
| SF1 | ic10 | 415.5 | 408.8 | 498.9 | +22.1% | +20.1% |
| SF1 | ic11 | 272.8 | 270.9 | 301.4 | +11.2% | +10.5% |
| SF1 | ic12 | 747.1 | 714.0 | 899.0 | +25.9% | +20.3% |
| SF1 | ic13 | 95.9 | 95.7 | 113.5 | +18.6% | +18.4% |
| SF1 | ic14 | 2452.4 | 2340.2 | 2825.3 | +20.7% | +15.2% |
| SF1 | is1 | 8.3 | 8.6 | 8.5 | -0.8% | +2.7% |
| SF1 | is2 | 41.6 | 40.1 | 52.2 | +30.3% | +25.7% |
| SF1 | is3 | 21.1 | 21.0 | 23.2 | +10.5% | +9.9% |
| SF1 | is4 | 8.7 | 8.8 | 9.0 | +2.7% | +4.0% |
| SF1 | is5 | 7.5 | 7.8 | 7.8 | +0.1% | +3.8% |
| SF1 | is6 | 6.8 | 7.0 | 6.7 | -4.7% | -2.6% |
| SF1 | is7 | 10.4 | 10.4 | 12.1 | +15.9% | +16.3% |

### The earlier run, from copied trees

An earlier run used copies of the trees in `~/Projects/pr-1120/pr`, `ms3b` and `ms4a`, made before this one; its summary is `~/Projects/pr-1120/summary-ms4a-9018d09e.txt`, from `run-ms4a.sh` and `summarize-ms4a.py -v` (tags `s5a` to `s5e`, the same interleaving).
Each copy was compared with its commit's tree by `rsync -rcn --delete --itemize-changes --exclude target --exclude .git <git archive of the commit>/ mini-00:Projects/pr-1120/<copy>/`, which compares contents by checksum.
- `pr` matches 697cd04a's tree file for file, apart from its own `Cargo.lock` (sha256 `2e3d1089…`), which git ignores.
- `ms3b` matches 1993629c's tree, apart from its `Cargo.lock` (sha256 `983fd19b…`, the same as the fresh builds').
- `ms4a` matched 9018d09e's tree, apart from its `Cargo.lock` (sha256 `32ef871e…`) and a file `REV` holding the commit hash, which I added; this copy was deleted after the check.

The binaries were sha256 `adf2b6b31ff65928a1a618c75180776e7b8f605c2577067c02231eae13e7550b` (`pr`) and `e6b18e244b9e49247ed97cd12634b7fca817e7acfcb5784732b84b887894db3a` (`ms3b`); for `ms4a` only its sha1 was recorded, `26fec48a9bc25fb975d1b4220521ac1aa6a6df61`.

| Measure (ms) | pr (697cd04a) | ms3b (1993629c) | ms4a (9018d09e) | ms4a vs ms3b |
|---|---|---|---|---|
| SF0.1 mixed wire | 2062.8, 2058.1 | 2002.9, 2001.9 | 2493.9, 2498.6 | +24.7% |
| SF0.1 initial tick | 573.5, 564.7 | 578.0, 572.5 | 659.4, 657.1 | +14.4% |
| SF0.1 isolated sum | 2167.9, 2151.2 | 2090.0, 2091.8 | 2592.7, 2597.9 | +24.1% |
| SF1 mixed wire | 17583.9, 17591.4 | 17064.4, 17059.1 | 21631.6, 21638.2 | +26.8% |
| SF1 initial tick | 7244.6, 7380.7 | 7294.0, 7303.0 | 8612.0, 8616.6 | +18.0% |
| SF1 isolated sum | 17365.7, 17466.6 | 16891.2, 16895.1 | 21352.9, 21362.1 | +26.4% |

Answers matched in that run too: 746 reads in all 6 mixed runs at each scale.

## 2. Merge

### What 9018d09e does, and why

Merge in 9018d09e is one `Heap::survey` over whole rows `(key, val, time)`, and this was deliberate.
The brief for that milestone asked for merge as one survey over whole rows, with no speed-only special paths, to find the simplest design on the heap.
Each side is consolidated, so a row both sides hold is one row on each side: their two diffs are summed by one elementwise add, a zero sum drops the row, and every other run is copied as a range.
The survivor's pushed-back suffix is the survey's trailing run of rows only one side holds.

### What that form removes

Compared with 1993629c, merge no longer needs:
- `compare_idx` (in flat, `Heap::signs`), which ordered the times of each class holding one row on each side;
- the sort of the other classes' rows by class and time (`sort_blocks` with class labels) and the pass that summed them;
- the separate path for classes with one row on each side;
- the binary searches with `compare_at` that found the survivor's suffix, and the `partition` helper they used.

The merge function body went from 118 non-blank lines, comments included, (1993629c `chunk.rs` lines 237 to 360) to 60 (9018d09e lines 289 to 352), and `partition` (10 lines) went.
The runs are now kept by a `Spans` builder and copied by `emit_spans`, 54 non-blank lines with their docs, which merge alone uses; so the net change is 128 lines to 114.

### What it costs

The comment 9018d09e removed said that a survey over `(key, val)` with times took 1.8 times as long as one without, on LDBC SF0.1 (525 against 291 ms), measured with corgi's reference `survey_groups`.
Measured here, a survey over whole rows takes 1.96 times as long as one over `(key, val)` with corgi's `survey_groups`, and 1.98 times with flat's `survey`, in the LDBC-like synthetic shape at 2^20 rows.
On LDBC SF1, 9018d09e's flat survey over whole rows takes 2.1 to 2.2 times as long as 1993629c's corgi survey over `(key, val)` (5035 to 5120 ms against 2383 to 2444 ms).

LDBC SF1, mixed, from per-step timers (below), two runs each, ms:

| Step | 1993629c | 9018d09e |
|---|---|---|
| merge total (calls 3435 to 3502) | 4216, 4377 | 9748, 9662 |
| survey | 2383, 2444 (`survey_groups` over `(key, val)`) | 5120, 5035 (flat `survey` over whole rows, with the view) |
| rest | 1714, 1745 (pairs, class sort, gather) | 143, 143 pair sums; 1421, 1432 spans; 2921, 2907 gather and read out |

The 9018d09e totals add the timer's view, work and readout; the step marks are printed at most every 250 ms and the last print is used, so a run's last few calls may be missing from the marks (the call counts differ by up to 67 between runs).
With times in the survey, LDBC's update and retraction pairs, which share `(key, val)` and differ in time, become runs of one row each; the `spans` step is DDIR's bookkeeping per run, so it is per row there.

### Merge alone, synthetic

The test `merge_shapes` in `interactive/src/runtime/chunk.rs` (module `bench`, `#[ignore]`) builds two chunks by `from_columns` and times `merge` driven until one side is spent, as the fueled merger drives it, best of 20 runs at 2^16 rows per side and of 5 at 2^20.
Times are `u64` (one lane); keys are integers and values are 0.
It also times a survey alone, over `(key, val)` and over whole rows, by corgi's reference `survey_groups` and by flat's `Heap::survey` (views included).
- `ldbc`: each key has a row at time 1 on the first side (and one at time 3 for every third key), and one at time 2 on the second side (and one at time 1, cancelling, for every fourth key).
- `many`: each key has 64 times on each side, even times on the first side and odd on the second, so every shared class must order 128 times.

Run on mini-01, two runs interleaved (1993629c, 9018d09e, 1993629c, 9018d09e); the second run, ms (the first agreed within 3% at 2^20 rows):

| Shape | Rows in | 1993629c merge | 9018d09e merge | Ratio |
|---|---|---|---|---|
| ldbc | 169,302 | 2.70 (16.0 ns/row) | 5.67 (33.5 ns/row) | 2.1 |
| many | 131,072 | 2.03 (15.5 ns/row) | 3.87 (29.5 ns/row) | 1.9 |
| ldbc | 2,708,822 | 54.84 (20.2 ns/row) | 87.80 (32.4 ns/row) | 1.6 |
| many | 2,097,152 | 38.83 (18.5 ns/row) | 65.03 (31.0 ns/row) | 1.7 |

Surveys alone at 2^20 rows per side, in the 9018d09e binary, ms:

| Shape | corgi `(key, val)` | corgi whole rows | flat `(key, val)` | flat whole rows |
|---|---|---|---|---|
| ldbc | 12.84 | 25.16 | 23.60 | 46.62 |
| many | 0.44 | 34.48 | 1.64 | 27.55 |

The same survey in the 1993629c binary measured corgi `(key, val)` at 15.55 ms in the `ldbc` shape, so one function differs by up to 21% between the two binaries.
In the `ldbc` shape the merge's added time (33 ms) is about the survey's added time (flat whole rows 46.62 against corgi `(key, val)` 15.55 in 1993629c's binary).
In the `many` shape 1993629c's `(key, val)` survey costs 0.44 ms and it orders the times by sorting the shared classes, while 9018d09e's survey of whole rows costs 27.55 ms; 9018d09e's merge is the slower one in this shape too (65.03 against 38.83 ms).

To repeat, from the worktree with the module in `chunk.rs` (or a `git archive` of 9018d09e with the module appended to `interactive/src/runtime/chunk.rs`):

```text
cargo test --release -p interactive --lib runtime::chunk::bench -- --ignored --nocapture --test-threads=1
```

For 1993629c, append the same module (from the line `/// Merge and advance alone, on synthetic chunks, timed.` to the end of the file) to a `git archive` of 1993629c, and build it with its own `CARGO_TARGET_DIR`.
Sharing one target directory between the two copies made cargo reuse the first copy's test binary for the second.
The binaries measured had sha256 `599386da1a22b1352c66b2955e1c8e8072f6524c660e0116892573c0c587744c` (1993629c) and `90b8c6fe0f66bc7ba8a72af0911e5026e17b457f3e61727390f67b164aec91a5` (9018d09e); both were built from clean archives with the module appended, before the commit that adds this file, whose only other code change is a doc comment in `heap.rs`.

## 3. Advance

### What changed, and whether it was meant

9018d09e's advance sorts every complete row's time within its `(key, val)` group and sums equal rows, whether or not any time moved, and copies its output out of the heap.
Dropping the skip when no time moves was deliberate: the brief asked for no milestone-1 speed shortcuts.
Dropping the sharing of a single input chunk's columns was a side effect of dropping that skip, not a separate decision.
In 1993629c the sharing came from three pieces of `chunk.rs`:
- lines 412 to 418: with one input chunk, `input.pop_front().unwrap().parts()` took its columns as shared `Arc`s, with no concatenation;
- line 450: `let changed = times.advance_by(frontier, end);`, which rewrites a lane only when the max changes it;
- lines 463 and 464: `if !changed { if end == n { Self::emit(rows, diffs, out); } … }`, where `emit` (line 175) pushes `Self::from_rows(rows, diffs)`, the input's own columns, when the rows fit in `TARGET`.
So the output shared the input's columns only with one input chunk, no time moving, and `end == n`, which in practice means `done`.
When no time moved but a carry was withheld, 1993629c copied rows `0..end` by `gather`.
9018d09e still views a single input chunk without copying it (`view_all`); what it lost is handing the input's columns on as the output.

### LDBC SF1: advance calls by case

Each advance call is classified before it starts: one input chunk or more, whether `advance_by` would change any input row's time (all rows, including the withheld carry; 1993629c's own `changed` looks at complete rows only), and `done`.
The time runs from after that classification until the call returns.
Every call is printed, so these counts are exact; the two commits saw the same calls (9204 calls, 240,866,536 rows).

| One input chunk | Time moves | `done` | Calls | Rows | 1993629c ms (two runs) | 9018d09e ms (two runs) |
|---|---|---|---|---|---|---|
| no | no | no | 423 | 8,311,679 | 43.2, 43.2 | 117.4, 117.6 |
| no | yes | no | 2621 | 172,318,651 | 3061.4, 3004.9 | 1356.9, 1363.0 |
| yes | no | no | 440 | 5,108,945 | 15.1, 15.1 | 59.1, 58.5 |
| yes | no | yes | 492 | 502 | 0.2, 0.2 | 1.4, 1.4 |
| yes | yes | no | 2807 | 55,122,295 | 856.4, 843.3 | 426.4, 425.7 |
| yes | yes | yes | 2421 | 4,464 | 2.3, 2.3 | 5.0, 5.0 |
| all | | | 9204 | 240,866,536 | 3978.6, 3909.0 | 1966.2, 1971.2 |

No time moves in 1355 calls (14.7%) holding 13,421,126 rows (5.6%): 58.5 ms in 1993629c against 177.9 and 177.5 ms in 9018d09e.
6160 calls have one input chunk.
The case where 1993629c shared columns (one input, no time moving, `done`) is 492 calls holding 502 rows.
Where times move, 9018d09e takes 1788 and 1794 ms against 3920 and 3851 ms.

9018d09e's advance steps on the same runs, ms: view 215, 219; asserts and group bounds 243, 238 (the asserts are `debug_assert!`, so this is `group_bounds`); carry 4.5, 4.5; prefix and join with the frontier 55, 55; sort 764, 771; consolidate 536, 536; route and read out 119, 120.

### Advance alone, synthetic

The test `advance_no_change` in the same module times one `advance` call on a chunk whose keys each hold four times, 10 to 13, best of 50 runs (5 at 2^20 rows).
The frontier `{5}` moves no time; `{12}` moves two of the four, for comparison.
It runs with one input chunk and with the rows split into two chunks, and with `done` and without (which withholds the last group).
Run on mini-01 as above; the second run, ms (at 2^20 rows the first run agreed within 3%; at 1024 rows the first run was up to 4 times slower):

| Rows | Frontier | Inputs | `done` | 1993629c | 9018d09e |
|---|---|---|---|---|---|
| 1024 | {5} | 1 | yes | 0.000 | 0.012 |
| 1024 | {5} | 1 | no | 0.003 | 0.012 |
| 1024 | {5} | 2 | yes | 0.002 | 0.012 |
| 1024 | {5} | 2 | no | 0.004 | 0.013 |
| 65536 | {5} | 1 | yes | 0.015 | 0.577 |
| 65536 | {5} | 1 | no | 0.096 | 0.584 |
| 65536 | {5} | 2 | yes | 0.042 | 0.579 |
| 65536 | {5} | 2 | no | 0.118 | 0.602 |
| 1048576 | {5} | 1 | yes | 0.245 | 12.217 |
| 1048576 | {5} | 1 | no | 1.583 | 12.213 |
| 1048576 | {5} | 2 | yes | 0.926 | 12.872 |
| 1048576 | {5} | 2 | no | 2.284 | 12.951 |
| 1048576 | {12} | 1 | yes | 8.281 | 7.502 |
| 1048576 | {12} | 1 | no | 8.289 | 7.455 |
| 1048576 | {12} | 2 | yes | 8.930 | 8.156 |
| 1048576 | {12} | 2 | no | 8.816 | 8.134 |

With no time moving, 9018d09e costs about 12 ns a row at 2^20 rows in every case; 1993629c costs 0.2 ns a row when it hands on the input's columns, and 0.9 to 2.2 ns a row when it concatenates or copies rows `0..end`.
When times move, 9018d09e is 8 to 10% faster at 2^20 rows.

## The per-step timers

The timers are measurement-only patches, applied to `git archive` copies and never committed; they live on mini-00 in `~/Projects/pr-1120`:
- 9018d09e: `python3 apply_timing.py <tree> && python3 apply_marks.py <tree> && python3 apply_cases.py <tree> ms4a`;
- 1993629c: `python3 apply_timing_ms3b.py <tree> && python3 apply_marks_ms3b.py <tree> && python3 apply_cases.py <tree> ms3b`.
`timing.rs` holds the timer code the scripts insert.
The timer builds had sha256 `7c8248b1ab0758d19e97331f8ac23c937a93f5344f420b899b344244e9a24659` (1993629c) and `5748cb56faa5fba531f809fc86f3a6aa4131dee9d8c732c41b222f8d2be72c81` (9018d09e), and were deleted after the runs.
They ran as `python3 benchmark.py sf1-bench --run t1993629c u1`, then `t9018d09e u1`, `t9018d09e u2`, `t1993629c u2`, with mixed wire times 17213.8, 21812.7, 21797.2 and 17166.9 ms, within 1.2% of the untimed builds.
`python3 parse-timers.py sf1-bench/t*-u*.log` gives the merge and advance tables above from the server logs.

## Files

- This file.
- `interactive/src/runtime/chunk.rs`: the `#[ignore]` module `bench` at the end, with `merge_shapes` and `advance_no_change`.
