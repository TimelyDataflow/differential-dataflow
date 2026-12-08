# Dictionary-coded chunks for merge: a prototype

## Bottom line

Measured, merging chunks already in dictionary form takes 7.74 ns per input row on the captured LDBC SF1 pairs, against 8.16 for the plain linear merge and 9.54 to 9.86 for the two position merges.
On the long-run shape it takes 3.39 ns per row, against 4.31 linear, 3.62 to 4.03 positions and 2.33 for survey plus emission.
On the deep-history shape it takes 2.47 ns per row, against 4.23 linear and 6.84 to 7.05 positions.
Measured, encoding both sides costs 12.95 ns per input row on the captured pairs and 13.9 to 14.2 on the synthetic shapes, more than any merge here; it is timed apart from the merge, as a stored chunk would already be encoded.
Measured, every triple packed into one `u64`: all 150 captured pairs and both synthetic pairs, every row; the merged dictionaries needed at most 38 ID bits.
Measured, on the captured pairs most of the merge's time is merging the key dictionaries (845 ms of 1390 ms), because the keys have 54 million distinct values over 180 million rows; merging the packed triples takes 1.35 ns per row.
My reading: the merge of encoded chunks is cheaper than any arm here once the key dictionaries are small, but on LDBC's captured merges it is only 5% cheaper than plain linear, and it pays only if chunks stay encoded across many merges, since encoding costs about 1.7 merges.

## What was built

`src/bin/dictionary.rs` in this crate, on corgi 915dfcc3 with no corgi or DDIR changes, with mimalloc 0.1.52 as its allocator.

Encode (timed apart from the merge):
- Each side's key, value and time columns each become a dictionary, the sorted distinct values of that column on that side, held as a corgi `Value`, and a `u32` ID per row, assigned in the dictionary's sorted order so that ID order is value order.
- Keys sort in the chunk's own key order, which for a hashed key is `(hash, key)`; a chunk's keys are already sorted, so their dictionary is their runs (`Heap::group_bounds`), with no sort.
- Values and times are sorted (`Heap::sort_rows`) to find their distinct values and each row's rank.
- The diffs are kept as they are.

Merge (timed by step):
- (a) Each column's two dictionaries are merged by one flat `Heap::survey` over the distinct values, which also gives where each side's entries land; the merged dictionary is gathered from the survey's runs. This work follows distinct values, not rows.
- (b) Both sides' IDs are remapped into the merged dictionaries, a lookup a row (`remap`).
- When the merged dictionaries' ID bits sum to 64 or fewer, each row's `(key_id, val_id, time_id)` is packed into one `u64`, key in the high bits, so that word order is row order (`pack`); otherwise the row keeps three `u32`s, compared as a tuple. The unpacked path is checked on every input but never timed here, because every input packed.
- (c) The two sorted sequences of triples are merged, the diffs of equal triples summed with wrapping and zeros dropped, into pieces of at most `TARGET` (2^20) rows (`merge`).
- The withheld suffix is the rest of one side after the other side runs out, which is 9018d09e's suffix (the side's rows beyond the other side's last row); it is left in its side's own encoding, its IDs and diffs copied, as 9018d09e pushes it back unmerged (`emit`).
- The pieces are emitted in dictionary form: the merged dictionaries, shared by all pieces through an `Rc`, the packed IDs and the diffs (`emit`).
- The merged dictionaries are not pruned. Pruning would need a pass over the output to mark the IDs still used, a second remap of the output IDs and a gather of the dictionaries; the entries it would remove belong to rows that cancelled or went to the suffix, which on the captured pairs are few (the rank-merge prototype counts 18,688 whole-row matches over the 150 pairs). How many entries pruning would remove was not measured.

Check: every output, pieces and suffix, is decoded (IDs unpacked, then each column compared through its dictionary with `compare_idx`) and compared with `plan::reference_plan`, row by row and diff by diff, on the packed path and again on the unpacked path; the program panics on a mismatch, and none occurred.

## The baselines

The plain linear merge, the two position merges (early and late consolidation) and survey plus emission are the rank-merge prototype of another session, in `~/Projects/corgi-survey-investigation/survey-probe/rank-merge` on mini-00, which I read and ran but did not modify or rebuild.
Its binary (`target/release/rank-merge`, sha256 `3dbb7f4d699c698e64f87c1e3cf43d7ac8bd590df8102c917c101ef87299bccb`) ran as built, with `rank-merge <data> all 3`.
Its timed call starts from corgi `Value`s and ends with corgi `Value`s: it includes preparing views of the inputs, the merge, writing and splitting the output columns into the same `TARGET` pieces and withheld suffix as 9018d09e, and excludes verification and dropping the output.
The dictionary merge starts from encoded chunks and ends with encoded chunks, with the same pieces and suffix, and excludes encoding, verification and dropping the output; encoding is reported beside it, and the sum of the two too.
The shapes are the same inputs in both: the 150 captured pairs, the long-run shape (`long_runs` of pair 2370 in blocks of 4096, copied from `src/bin/emission.rs`), and the deep-history shape (`deep`, copied from the rank-merge prototype's `src/main.rs`: 2,048 shared `(key, val)`s, four per key; half with 1,024 times a side and half with one; the left's times even, the right's matching every eighth and one greater otherwise).

The arms were interleaved by process on mini-00: dictionary, rank-merge, dictionary, rank-merge, with nothing else running.
The dictionary binary (sha256 `f64724a80079409fd6a487741bb02169799e95ef1ad3eb1fde24315225c78b32`) takes each pair's least of 3 runs, per step and for the whole merge; the rank-merge binary records 3 runs of each algorithm per pair.
Each arm's time per pair is its least over both of its processes (6 runs), summed over a shape's pairs and divided by the shape's input rows on both sides; the rank-merge prototype's own README uses the median of its 3 runs, which is given too.

## Totals

ns per input row (both sides):

| Shape | Rows | Dictionary merge | Encoding | Encoding + merge | Linear | Early | Late | Survey + emission |
|---|---|---|---|---|---|---|---|---|
| captured, 150 pairs | 179,647,143 | 7.74 | 12.95 | 20.69 | 8.16 (median 8.39) | 9.54 (9.66) | 9.86 (10.00) | 34.26 (34.66) |
| long runs | 1,048,704 | 3.39 | 13.89 | 17.27 | 4.31 (4.37) | 3.62 (3.74) | 4.03 (4.11) | 2.33 (2.39) |
| deep history | 2,099,200 | 2.47 | 14.16 | 16.63 | 4.23 (4.24) | 6.84 (6.84) | 7.05 (7.08) | 18.63 (18.75) |

In ms: the captured dictionary merge took 1389.8 ms against 1465.4 ms linear; encoding took 2326.6 ms.

## Steps

Each step's least per pair, summed over a shape. The distinct values are the sizes of both sides' dictionaries of that column, summed over the shape's pairs: captured key 54,165,095, value 12,737,572, time 328; long runs key 767,598, value 6, time 3; deep history key 1,024, value 8, time 2,048. Steps that are not one column's are divided by all three.

| Step | Captured ms | ns/row | ns/distinct | Long ms | ns/row | Deep ms | ns/row |
|---|---|---|---|---|---|---|---|
| encode key | 395.35 | 2.20 | 7.30 | 4.46 | 4.25 | 1.17 | 0.56 |
| encode value | 1493.84 | 8.32 | 117.28 | 5.74 | 5.47 | 12.26 | 5.84 |
| encode time | 437.37 | 2.43 | 1,333,445 | 4.37 | 4.17 | 16.30 | 7.76 |
| (a) merge key dictionaries | 845.51 | 4.71 | 15.61 | 1.09 | 1.04 | 0.01 | 0.01 |
| (a) merge value dictionaries | 105.30 | 0.59 | 8.27 | 0.00 | 0.00 | 0.00 | 0.00 |
| (a) merge time dictionaries | 0.15 | 0.00 | 451.22 | 0.00 | 0.00 | 0.02 | 0.01 |
| (b) remap IDs | 147.66 | 0.82 | 2.21 | 0.81 | 0.77 | 1.86 | 0.89 |
| pack triples | 40.61 | 0.23 | 0.61 | 0.24 | 0.23 | 0.48 | 0.23 |
| (c) merge triples, sum diffs | 242.97 | 1.35 | 3.63 | 1.38 | 1.31 | 2.77 | 1.32 |
| emit pieces and suffix | 0.48 | 0.00 | 0.01 | 0.00 | 0.00 | 0.00 | 0.00 |

Per distinct value, merging key dictionaries cost 15.61 ns on the captured pairs and 1.43 ns on the long-run shape, whose keys are the same as pair 2370's but each held by one side in long runs; merging value dictionaries cost 8.27 ns on the captured pairs.
Encoding time per distinct time value is large because there are few distinct times; its per-row figure is the meaningful one.

## Packing

All 150 captured pairs (179,647,143 rows) and both synthetic pairs packed into one `u64` per triple; the largest sum of merged ID bits was 38 on the captured pairs, 23 on the long-run shape and 22 on deep history.

## My reading

This section is my interpretation, not a measurement.
Once data is encoded, the per-row work of a merge is small and the same on every shape: a remap, a pack and a merge of integers cost about 2.4 ns a row together, against 4.2 to 4.3 for the plain linear merge on the synthetic shapes.
What varies is the dictionary merge, which follows distinct values; LDBC's keys have many distinct values (30% of rows on the captured pairs), so merging the key dictionaries costs more than the rows' own merge there, and the gain over linear shrinks to 5%.
Encoding costs more than a merge, so dictionary-coded chunks would pay only if chunks are kept encoded through their life in the spine and merged several times, and if encoding happens once, at ingest, where rows are sorted anyway.
Survey plus emission stays the cheapest on long runs, where it copies spans; the dictionary merge still compares and writes every row there.
Keeping dictionaries unpruned keeps the merge simple; whether stale entries grow over many merges was not measured.

## A second stage, for later (not built)

A second stage would back `CorgiChunk` with dictionaries: each chunk holding its key, value and time dictionaries and packed IDs, with the columns that readers see presented as `Heap::route_to` views of the dictionaries by the IDs, so that tactics and readouts read them unchanged.
It would then run LDBC's answer checks (the 746 reads compared by sha256 across runs) to confirm that existing programs work unchanged, before measuring.

## How to run

```text
cd ~/Projects/corgi-survey-repro          # on mini-00
cargo build --release --bin dictionary
./target/release/dictionary data 3 > results/dictionary-r1.tsv
~/Projects/corgi-survey-investigation/survey-probe/rank-merge/target/release/rank-merge $PWD/data all 3 > results/rank-merge-r1.tsv
./target/release/dictionary data 3 > results/dictionary-r2.tsv
~/Projects/corgi-survey-investigation/survey-probe/rank-merge/target/release/rank-merge $PWD/data all 3 > results/rank-merge-r2.tsv
python3 dictionary_summary.py results/dictionary-r1.tsv results/dictionary-r2.tsv -- results/rank-merge-r1.tsv results/rank-merge-r2.tsv
```

Machine: mini-00, `Mac16,10`, Apple M4, 16 GiB, macOS 26.1 (25B78); cargo and rustc 1.95.0; corgi at frankmcsherry/WIP rev `915dfcc3f86f9a7cd122d02523544c95e104f81f`; mimalloc 0.1.52.
