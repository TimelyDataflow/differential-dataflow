# corgi::arrange and slab-backed chunks

Planning note, first written 2026-12-07 at `1993629c`, refreshed 2026-12-07 at `9018d09e`.
Measurements are in `TIMES_IN_CORGI_MEASUREMENTS.md`, next to this note.
Work since `9018d09e` is summarized in `BRANCH_STATUS.md`; it supersedes this note on merge, the readout and the corgi pin.
The merge survey reproduction on captured LDBC SF1 data, and the comparison of two merge designs on both engines, are in `corgi-survey-repro/` (`BUG_REPORT.md`, `MERGE_DESIGNS.md`).

## Bottom line

Chunk and container operations no longer call `corgi::arrange` on `Value`s: each views its inputs into one flat `Heap`, works there, and reads back once.
The tactics (join, reduce, half join) still read `Arc`-backed columns, so `ColTimes` has not shrunk and most of the coupling remains.
LDBC authored SF1 is about 23% slower than base at `9018d09e`, where `1993629c` was about 3% faster (fresh builds: 21584, 17052 and 17518 ms mixed wire, means of two runs).
Most of the loss is in merge, which now surveys whole rows, and in ingest; see the measurements file.
No corgi changes were needed.

## Goal, as the owner stated it

The aim is not to force logic into corgi.
It is to move enough logic that the shapes behind the data can change: for example, a CHUNK that holds serialized data corgi borrows from, without `Arc` wrappers everywhere.
The system is meant for out-of-core operation: chunks may be compressed or spilled to disk, and nicely typed Rust objects should not always be floating around.
The intended form is a view over `&[u64]`, 8-byte aligned, cast with bytemuck.
Rust UDFs embedded in corgi as host ops are welcome: when the corgi spelling is too complex, or corgi lacks the words for the right asymptotics, mock it as a UDF and migrate it later if it matters.
Rust code against `Arc` columns teaches us little.

## Branch state

Branch `ddir-times-in-corgi` on `frankmcsherry/differential-dataflow`, base `697cd04a`, pushed at `9018d09e`.
Corgi is pinned at frankmcsherry/WIP rev `915dfcc3`.

- `1993629c` and before (step 2): DDIR's per-row time logic removed, lane count fixed per scope, diff arithmetic wraps.
- `4c1f1ba1`: chunk operations (merge, advance, extract, ingest, concat, settle) run on one corgi `Heap` each.
- `9018d09e`: the container's gathers, path summary and consolidation run on one `Heap` each.

New DDIR batch functions over `Heap` are in `interactive/src/runtime/heap.rs`: `select`, `concat`, `range`, `consolidate`, `join_constant`, `beyond`, `minimal`, `coordinates`, `present_key`, `hold_wide`.
`meet_lanes` and `extend_antichain` are in `col_times.rs`.
There are still no host ops: plain batch functions over `Heap` were enough, and a host op is only needed where a corgi graph must call the function.

Milestone 1's speed-only paths were removed on purpose, to find the simplest design on `Heap` first:
- merge's `(key, val)` survey with `compare_idx` within shared classes, its path for one row per side, and its binary searches;
- advance's skip when no time moves, and packed time words in ingest and advance.

## Coupling to the `Arc` representation

Grep lines in `interactive/src/{runtime,backend,server}`.

| Kind of access | `1993629c` | `9018d09e` |
|---|---|---|
| `corgi::arrange` qualified lines | 31 | 23 |
| `corgi::arrange`, counting bare calls of imported names | 106 | 64 |
| `ColTimes::lanes()` slice reads | 30 | 30 |
| `.diffs()` slice reads | 35 | 35 |
| Leaf accessors (`as_i64`, `into_i64`, `int_lane`, `ident`) | 31 | 33 |
| Building `Value` leaves (`CValue::i64`, `corgi::Value::i64`, `R::column`) | 28 | 23 |
| Host ops | 0 | 0 |

The first note gave rounded counts (~29, ~30, ~35, ~36, ~28); the table above is a recount with one set of patterns.
Two of the 33 leaf-accessor lines are a new container test.
Inside chunk and container operations these lines went from 54 to 2: the `diffs()` accessor the tactics use, and `R::column` on the empty-ingest path.
The rest are in the tactics, or in `chunk.rs` helpers the tactics call (`time_words`, `present_key` over corgi values, `ident`, `colliding_keys`, `concat_blocks`).

## corgi::arrange against flat

`corgi::arrange` (defined in corgi `src/lib.rs`, implemented in `src/ops/cmp/`) runs on the reference engine and takes `&Value`.
Flat's `Heap` (`src/flat/heap/`, `src/flat/kernels/order.rs`) has host-facing versions.

| DDIR uses (`corgi::arrange`) | Flat `Heap` method | Notes |
|---|---|---|
| `sort_blocks(labels, v) -> (perm, labels)` | `sort_rows(v, ends) -> (perm, starts)` | Refines one lane at a time. |
| `group_bounds(v)` | `group_bounds(v)` | Same. |
| `survey_groups(a, b)` | `survey(a, b) -> Vec<Run>` | Galloping; work follows runs. |
| `gather_lanes(srcs, tags, off)` | `gather_spans(srcs, tags, starts, lens)` | Copies runs as slices. |
| `gather(v, idx)` | `gather_rows`, `gather_copy` | |
| `compare_idx`, `equal_idx`, `compare_at` | `Heap::signs(a, b, ia, ib)` | Reachable through the public `V::id()`; the first note was wrong to call it unreachable. Merge no longer needs it. |

Flat can also build a view over a slab with public API:
- `flat::col::parcel(buf: &[i64], lanes)` borrows typed lanes from one word buffer, with no copy.
- `Heap::leaf(Lane)` takes a borrowed lane (`Slot::Borrowed`).
- `Heap::prod`, `Heap::list` and `Heap::sum_borrowed` assemble nested shapes.
- `Heap::affine_leaf` and `Heap::constant` give constant columns with no buffer (`flat::col::Affine`); advance uses them for the frontier.

What still forces copies:
- `corgi::bytes::read_from` decodes every leaf into a fresh `Arc<Vec>`.
- `bridge::to_corgi` copies every column when it returns a `Value`, because the readout that moves columns (`into_corgi`) is `pub(crate)`.
- DDIR stores chunks as `Value`s, so every operation starts by viewing `Arc`s and ends by building them.

## Words corgi seems to lack

Each is spelled today as a DDIR batch function over `Heap`.
None blocks the design, and none is a corgi PR yet.

- A sum over a sort's runs: `consolidate` gathers the diffs by the permutation, builds a list, reduces with `Add`, compares with zero and filters.
- A filter over a plain column: `select` wraps the column as a one-row list for `filter`.
- Minimal elements under a lane-wise partial order: `minimal`, below.
- Lane-wise operations over a product: `join_constant` and `beyond` loop over the lanes.

## `minimal` and its cost

`heap::minimal(h, times, width) -> Vec<Vec<i64>>` takes a column of times and returns their antichain of minimal times.
It sorts the rows once, takes the least remaining row as minimal, and drops the rows at or beyond it in one pass over the lanes, until no rows remain.
There is one pass for each minimal time found.

- With one lane there is one pass, because the least row is at or below every row.
- With more lanes it is quadratic when the kept times form a large antichain: each pass drops only its own row, so the passes read n + (n-1) + ... + 1 rows.
- `extend_antichain` calls it on the rows the residual frontier does not already cover, so only those rows count towards n.

The algorithm stays as it is for now.
Its interface, a column of times in and an antichain out, is meant to let a batch algorithm replace it without changing callers.
The half-join batcher still uses the older `ColTimes::minimal` over row indices (`half_join/batcher.rs:77`), which is quadratic in the number of minimal elements.

LDBC installs every program at root width 1, so root-scope times have one lane.
These authored plans have nested scopes, where times have two lanes: `bi10`, `bi15`, `bi19` and `bi20` (`search`), `ic12` (`below`), `ic13` (`search`), and `ic14` (`dist`, `back`, `walk`).
No authored plan nests a scope inside another, so no LDBC time has more than two lanes.

## The five questions from the first note

1. Should DDIR move off `corgi::arrange` entirely onto `Heap` methods, or should `corgi::arrange` take borrowed views?
   Answered for chunks and containers: they moved onto `Heap` methods, and `corgi::arrange` is left behind.
   The tactics have not moved yet.
2. Is `compare_idx` needed in flat?
   Answered: flat has `Heap::signs`, reachable through `V::id()`, and the new merge does not need it because it surveys whole rows.
   Open: whether merge should survey `(key, val, time)` or `(key, val)`; see below.
3. Should building a `Heap` view from a header plus a slab live in corgi or in DDIR?
   Not answered by these commits.
   The planning discussion put it in corgi, next to `term.rs`, as a later corgi PR.
4. Host ops are row-local; is passing a whole chunk as one list row the intended idiom?
   Answered differently: DDIR wrote plain batch functions over `Heap` rather than host ops, and needed none.
   A host op is for when a corgi graph must call the function.
5. What should the slab header record?
   Not answered by these commits.
   The planning discussion's answer: node structure, and each lane's kind, range and length; sorted and consolidated are static properties of the chunk type, not header fields.

## What remains

- Move the tactics (join, reduce, half join) onto `Heap`; this is where `.lanes()`, `.diffs()` and `ColTimes` shrink.
- `ColTimes` shrinks to the width, the `T` marker, and conversions at the DD boundary (antichains, `Sweep`, `Pending`, `ValueHistory`).
- Chunks stored as a header plus a `[u64]` slab, viewed into a `Heap` without copies.
- Merge's survey unit.
  The whole-row survey is about 2x the `(key, val)` survey, and merge as a whole is 1.6 to 2.1x slower, in both synthetic shapes measured, including 64 times per `(key, val)` on each side.
  Both shapes interleave the two sides' times, so whole-row runs are one row long; a shape where one side holds long runs of times within a shared class is not measured.
  On LDBC, update and retraction pairs differ only in time, so run bookkeeping is per row.
  A nested survey, `(key, val)` first and then times within shared classes, would keep the `(key, val)` survey's cost and order times only where both sides hold a class; it matches a chunk laid out as a trie of `(key, val)` to times.
- `sort_rows` refines one lane at a time; whether flat should pack lanes is a corgi question.
- The heap path assumes diffs are an integer leaf (`CorgiDiff::lane`), true of `i64`, the only diff type today.
- `minimal`'s quadratic case, above.
