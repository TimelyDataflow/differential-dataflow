# Routing released half join positions by arrangement chunk

**Preserve ascending order. Separate finding a match from deciding to consolidate.** A global sort with the same direct lookups gets most of the benefit on resident data. Routing first helps when the chunk directory can reject requests before sorting. There is still a reason to use binary join for many-to-many matches.

## Reproduce

From this revision at the workspace root, with Python 3 and Rust installed, run

```sh
python3 interactive/bench/half_join/run.py
cargo test -p interactive --lib --tests
```

The runner copies the workspace to a temporary directory, installs the private benchmark and switches both tactics back to their production bounds. It uses the workspace lockfile when present, generates one otherwise and saves the resolved lockfile, log and raw CSV in `target/half-join`. Pass a different output directory as the first argument. Set `REPS` to change the default of nine. [Recorded samples](raw.csv) give the raw and reference row counts and each elapsed time in ns.

Measured on Apple M4, 16 GiB, macOS 26.1 arm64, rustc 1.96.0 ac68faa20, release with 16 codegen units, LTO and debug info off. Base b076a855, tactic 0cfaf290, Corgi 713152520b7d49ba6479710047991cc981fdca41. One thread on a resident arrangement. One checked warmup per variant, then rotate the starting variant on each repetition. Small differences can be noise.

## What is timed

Time starts at tactic preparation and includes iteration, lookup, time checks, projection, materializing and dropping the output pages. All variants receive ready positions or prepared batches. Construction, lifting, staging, frontier management and a consumer are outside the timer. This measures one direction with a complete right side. An end-to-end delta join also has another direction and pays to deliver these inputs.

The left side has 16 runs of integer keys and lifted values at (1,0) with weight 3. The right has one batch at (0,0) with weight −2. Every result includes key, both values, carried time, update time and weight. Each warmup checks the entire consolidated multiset against the generator's reference. Timed repetitions check the raw count. For ordered fixtures we construct real left Corgi chunks and take the half join runs from those columns. Ascending uses a single ordered batch. Runs uses 16 independently sorted batches of shuffled rows with overlapping key ranges. Shuffled presents the same rows in random order. The cancellation control uses raw streams throughout.

| Mode | Work |
| --- | --- |
| stock | Disable routing and use the general sort, net and pair loops in the same build. |
| global | Sort all positions by identifier, then slice at chunk bounds and use direct lookups. The sort can recognize sorted input. |
| force | Route each position by upper bound and sort inside each bucket, even for ascending input. |
| bucket | The draft. Slice ascending input, route large sorted runs in slices, otherwise route by position. Sort unresolved buckets by identifier. |
| find | Same routing as force, then Corgi graph Find on unsorted positions. Includes graph invocation per occupied chunk. Only used on singleton right keys without cancellation. |
| binary | DDIR binary tactic on the same prepared chunks with a projection retaining the left data time. Only shown for arranged left inputs. |

The four sorted half join variants share the existing sorted range search. Comparing global and bucket holds the direct lookup rule fixed. Comparing force and find changes both sorting and the search kernel. The latter includes Corgi graph overhead. Stock retains the small empty cursor checks in the shared loop.

## Selected medians in ms

| Case | Left order | Stock | Global | Force | Bucket | Find | Binary |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Wide | Ascending | 4.08 | 3.83 | 4.25 | 3.80 | 4.91 | 4.89 |
| Wide | Runs | 4.90 | 4.56 | 4.72 | 4.50 | 4.61 | 6.20 |
| Wide | Shuffled | 5.10 | 4.64 | 4.87 | 4.85 | 4.76 | — |
| Repeat | Ascending | 2.70 | 1.62 | 2.05 | 1.55 | 3.21 | 2.03 |
| Repeat | Shuffled | 4.86 | 2.16 | 2.39 | 2.40 | 2.62 | — |
| Gaps | Runs | 2.04 | 1.30 | 0.95 | 0.68 | 0.94 | 3.28 |
| Gaps | Shuffled | 1.85 | 1.15 | 0.88 | 0.86 | 0.89 | — |
| Miss | Shuffled | 2.83 | 2.12 | 2.21 | 2.18 | 2.07 | — |
| Fan4 | Ascending | 3.97 | 2.61 | 2.75 | 2.55 | — | 2.91 |
| Many | Ascending | 2.66 | 2.73 | 2.91 | 2.73 | — | 1.93 |
| Dense | Shuffled | 2.87 | 2.20 | 2.25 | 2.22 | 1.76 | — |
| Large | Shuffled | 36.89 | 30.08 | 31.52 | 31.80 | 29.43 | — |
| Cancel | Shuffled | 2.27 | 2.27 | 2.27 | 2.28 | — | — |

* Wide samples 65,536 of 4,194,304 keys evenly across 256 chunks. Repeat uses 16 distinct left values per requested key. Miss probes odd identifiers among even ones. Gaps spaces the same right chunks apart so 61,440 positions fall between ranges and only 4,096 need sorting. Large uses 524,288 jittered hits spanning two output pages. Dense hits all 65,536 keys.
* Fan4 and Many each emit 131,072 pairs. Fan4 has one request per key against four rows. Many has four requests per key against four rows. Cancel pairs each left row with its inverse. The remaining fixtures vary the number of chunks and requests, including four chunks of 1,048,576 rows. See [the generator](measure.rs).
* The first version searched before detecting cancellation and made opposing updates more expensive. Mixed-sign passes now keep the general algorithm. Repeating the search for multi-row matches also cost time. The draft keeps those ranges and walks a same-sign range directly when only one request needs it. A shared endpoint always retains all its pieces for netting.

## Recommendation and limits

For ascending data, the global sort already handles order well. Bypass scatter and use contiguous slices. For arbitrary resident streams, keep a global sort as a serious alternative. Bucketing earns its keep when it can drop work early. In-range misses show why range metadata alone is insufficient. A per-chunk membership filter could change that result.

A same-sign pass with only one row on at least one side of a match needs linear candidate work. Skipping netting can still increase equal projected output downstream. Many-to-many groups still pay for the general machinery, and the draft retains position buckets and ranges until consumed. Mixed signs anywhere in the pass and multiple right batches conservatively retain the general path. The benchmark uses integer identifiers. Collision, split-key, paging and temporal behavior have separate tests. No disk reads, compression, Bloom filters, scheduling changes or delayed releases are simulated.
