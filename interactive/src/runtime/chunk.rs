//! `CorgiChunk`: a [`Chunk`](differential_dataflow::trace::chunk::Chunk) held as corgi columns:
//! keys, values, times as integer lanes in a [`ColTimes`] (no per-row `PointStamp`), and diffs.
//! It is a **`Chunk` but NOT `NavigableChunk`**:
//! it exposes no `Ord` key, no cursor, no sorted-trie layout — the merge/advance/settle transducers
//! drive everything through corgi, over the rows `(key, val, time)` as one corgi value, which
//! corgi orders as the chunk is ordered. Each operation views its chunks into one corgi [`Heap`],
//! does every step there, and reads its output chunks back once, at the end. Merge refines the
//! rows into items, field by field, and writes the result from them ([`merge_items`]); ingest sorts
//! and consolidates; advance joins times
//! with the frontier, a lane at a time, and sorts times within their groups. No step reads a time
//! a row at a time. The steps corgi has no one word for are DDIR's batch functions over the heap,
//! in [`heap`](crate::runtime::heap) and [`merge_items`].
//! Consumption is the tactics' job (they read the columns in bulk), which
//! is exactly why cursor-less `Chunk` suffices here.
//!
//! This is a faithful port of the reference [`VecChunk`](differential_dataflow::trace::chunk::vec):
//! same resumable merge→advance→settle pipeline and grade-at-yield invariant, with the flat
//! `Rc<Vec<row>>` swapped for corgi columns. Adopting the `Chunk` framework gives us the fueled,
//! graded `ChunkBatchMerger` for free.
//!
//! Order: `(key, val, time)` by corgi structural order over `Prod([keys, vals, times])`; on the
//! times that is their `Ord`. Any consistent total order is fine — correctness compares
//! multisets, not DDIR's `Ord`.
//!
//! Simplification vs `VecChunk`: `merge` processes only the two front chunks per call (no mid-merge
//! refill), so the source positions of its rows stay valid for the whole call. The `Chunk` contract
//! permits this — "consume at least one input; the harness may re-invoke."

use std::collections::VecDeque;
use std::rc::Rc;

use timely::progress::Antichain;
use timely::progress::frontier::AntichainRef;

use differential_dataflow::difference::Semigroup;
use differential_dataflow::trace::chunk::{pack, Chunk, ChunkBatch};

use corgi::arrange::{equal_idx, gather_lanes};
use corgi::flat::col::{Affine, Lane};
use corgi::flat::heap::{Ends, Heap, V};
use corgi::flat::kernels::wise::{Num, Pred};
use corgi::Value as CValue;

use crate::runtime::col_times::{extend_antichain, frontier_lanes, meet_lanes, ColTime, ColTimes};
use crate::runtime::heap;
use crate::runtime::merge_items;

/// The chunk size the merge and the advance emit, and the unit the fueled merger yields on.
/// Larger than `VecChunk`'s 8192 to amortize corgi's per-chunk columnar set-up (each chunk
/// boundary costs a `gather` materialization). Swept at 1M nodes with `INGEST` at 2^24: 2^18 to
/// 2^20 takes ast's initial epoch 6.98 to 5.46 s and kcore's 4.27 to 3.05 with churn epochs flat;
/// 2^22 is within noise of that; 2^24 costs a merge-heavy churn epoch 11% (ast 2.42 -> 2.69 s).
const TARGET: usize = 1 << 20;

/// How many rows the chunker accumulates before sorting them into one chunk: the ingest bundle.
/// A separate knob from `TARGET`, since a radix sort of a big bundle is cheaper than merging its
/// pieces while the merger's granularity is `TARGET`'s to set. On its own, 2^18 to 2^22 at 1M
/// nodes takes kcore's initial epoch 4.27 to 3.42 s and scc's 22.99 to 22.16 with churn flat;
/// 2^24 sorts the whole of a large epoch's input at once.
const INGEST: usize = 1 << 24;

/// A diff that corgi holds as a column, so that corgi sums it where it sorts the rows. DDIR's
/// diffs are integers.
pub trait CorgiDiff: Semigroup + Clone + 'static {
    /// The diffs as a corgi column.
    fn column(diffs: Vec<Self>) -> CValue;
    /// A column [`CorgiDiff::column`] made, or a corgi program returned, borrowed.
    fn slice(column: &CValue) -> &[Self];
    /// The diffs as a column a heap borrows: an integer leaf, which corgi sums.
    fn lane(diffs: &[Self]) -> Lane<'_>;
    /// The diffs a heap holds in an integer leaf, read out.
    fn read(h: &Heap, diffs: &V) -> Vec<Self>;
    /// Add `other`, wrapping on overflow: diffs wrap, as corgi's integers do, and a sum must
    /// not panic on data.
    fn add_wrapping(&mut self, other: &Self);
    /// Negate, wrapping: the least diff is its own negation.
    fn negate_wrapping(&mut self);
}

impl CorgiDiff for i64 {
    fn column(diffs: Vec<Self>) -> CValue { CValue::i64(diffs) }
    fn slice(column: &CValue) -> &[Self] {
        corgi::arrange::borrowed_i64(column).expect("a diff column is held as i64s")
    }
    fn lane(diffs: &[Self]) -> Lane<'_> { Lane::I64(diffs) }
    fn read(h: &Heap, diffs: &V) -> Vec<Self> { h.ints(diffs).into_owned() }
    fn add_wrapping(&mut self, other: &Self) { *self = self.wrapping_add(*other); }
    fn negate_wrapping(&mut self) { *self = self.wrapping_neg(); }
}

/// Shared, immutable chunk contents. `Clone` of a `CorgiChunk` is an `Rc` bump.
///
/// Same payload as [`CorgiContainer`](crate::runtime::container::CorgiContainer), and the two
/// should eventually be ONE type: both hold times as a `ColTimes`, and they differ only in
/// invariants (sorted+consolidated+shared here, raw+owned there).
struct Inner<T> {
    /// Key column (corgi), aligned with `vals`/`times`/`diffs`, sorted by `(key, val, time)`.
    keys: CValue,
    /// Val column (corgi).
    vals: CValue,
    /// Per-update times, as corgi integer lanes, which sort beside the keys and values.
    times: ColTimes<T>,
    /// Per-update diffs, as a corgi column.
    diffs: CValue,
}

/// A sorted, consolidated run of `((key, val), time, diff)` held as corgi columns, shared via `Rc`.
pub struct CorgiChunk<T, R>(Rc<Inner<T>>, std::marker::PhantomData<R>);

impl<T, R> Clone for CorgiChunk<T, R> {
    fn clone(&self) -> Self { CorgiChunk(Rc::clone(&self.0), std::marker::PhantomData) }
}

impl<T, R: CorgiDiff> Default for CorgiChunk<T, R> {
    fn default() -> Self {
        Self::from_parts(CValue::Unit(0), CValue::Unit(0), ColTimes::default(), R::column(Vec::new()))
    }
}

/// The sum of `diffs`, or `None` when it is zero: the consolidation of one set of equal rows.
/// The sum wraps.
pub(crate) fn net<'a, R: CorgiDiff + 'a>(mut diffs: impl Iterator<Item = &'a R>) -> Option<R> {
    let mut sum = diffs.next()?.clone();
    for d in diffs { sum.add_wrapping(d); }
    (!sum.is_zero()).then_some(sum)
}

/// Whether the chunks' times have one width, as every chunk of one trace does: its scope's.
/// Chunks without rows have no width to agree on.
fn one_width<'a, T: 'a, R: 'a>(chunks: impl IntoIterator<Item = &'a CorgiChunk<T, R>>) -> bool {
    let mut widths = chunks.into_iter().filter(|ch| ch.0.times.len() > 0).map(|ch| ch.0.times.width());
    let first = widths.next();
    widths.all(|w| Some(w) == first)
}

impl<T, R: CorgiDiff> CorgiChunk<T, R> {
    fn from_parts(keys: CValue, vals: CValue, times: ColTimes<T>, diffs: CValue) -> Self {
        CorgiChunk(Rc::new(Inner { keys, vals, times, diffs }), std::marker::PhantomData)
    }
    /// A chunk of rows `Prod([keys, vals, times])`, the times a `Prod` of lanes, with their diffs
    /// as a corgi column.
    fn from_rows(rows: CValue, diffs: CValue) -> Self {
        let mut cols = rows.into_prod("corgi chunk rows").unwrap();
        let times = ColTimes::from_value(cols.pop().unwrap(), diffs.len());
        let vals = cols.pop().unwrap();
        let keys = cols.pop().unwrap();
        Self::from_parts(keys, vals, times, diffs)
    }
    /// The chunk's rows `(key, val, time)`, as one product whose times are a product of lanes,
    /// and its diffs, viewed in `h`: their columns borrowed, not copied. The rows' structural
    /// order is the chunk's order, so one heap call sorts, surveys or copies all three.
    fn view<'a>(&'a self, h: &mut Heap<'a>) -> (V, V) {
        let keys = heap::view(h, &self.0.keys);
        let vals = heap::view(h, &self.0.vals);
        let times = self.0.times.view(h);
        let rows = h.prod([keys, vals, times]);
        (rows, heap::view(h, &self.0.diffs))
    }
    /// The chunks' rows and diffs viewed in `h`, end to end. One chunk is only viewed.
    fn view_all<'a>(h: &mut Heap<'a>, chunks: &'a [Self]) -> (V, V) {
        debug_assert!(one_width(chunks), "chunks with times of two widths");
        let mut views: Vec<(V, V)> = chunks.iter().filter(|ch| ch.len_() > 0).map(|ch| ch.view(h)).collect();
        if views.len() == 1 { return views.pop().unwrap(); }
        let rows = heap::concat(h, &views.iter().map(|v| &v.0).collect::<Vec<_>>());
        let diffs = heap::concat(h, &views.iter().map(|v| &v.1).collect::<Vec<_>>());
        for (r, d) in views { h.release(r); h.release(d); }
        (rows, diffs)
    }
    /// A chunk of rows and diffs that `h` holds, as [`CorgiChunk::view`] lays them out, read out.
    fn read(h: &mut Heap, rows: V, diffs: V) -> Self {
        let rows = heap::read(h, rows);
        let diffs = heap::read(h, diffs);
        Self::from_rows(rows, diffs)
    }
    /// Chunks of rows and diffs that `h` holds, as [`CorgiChunk::view`] lays them out, read out
    /// in one readout that consumes the heap ([`heap::read_all`]), sharing `input`'s columns
    /// where the heap left them unchanged.
    fn read_all(h: Heap, input: &CValue, parts: Vec<(V, V)>) -> Vec<Self> {
        let vs = parts.into_iter().flat_map(|(r, d)| [r, d]).collect();
        let mut vals = heap::read_all(h, input, vs).into_iter();
        let mut out = Vec::new();
        while let (Some(rows), Some(diffs)) = (vals.next(), vals.next()) { out.push(Self::from_rows(rows, diffs)); }
        out
    }
    /// The chunk's rows and diffs, `Prod([keys, vals, times, diffs])` (cheap `Arc` bumps): the
    /// values whose columns [`CorgiChunk::view`] borrows, for a readout to share.
    fn values(&self) -> CValue {
        CValue::Prod(vec![self.0.keys.clone(), self.0.vals.clone(), self.0.times.value(), self.0.diffs.clone()])
    }
    /// The `(key, val)` sort payload as one corgi `Prod` column (cheap `Arc` bumps).
    #[cfg(test)]
    fn kv(&self) -> CValue { CValue::Prod(vec![self.0.keys.clone(), self.0.vals.clone()]) }
    /// The rows as one corgi value, as [`CorgiChunk::view`] lays them out (cheap `Arc` bumps).
    #[cfg(test)]
    fn rows(&self) -> CValue { CValue::Prod(vec![self.0.keys.clone(), self.0.vals.clone(), self.0.times.value()]) }
    pub(crate) fn keys(&self) -> &CValue { &self.0.keys }
    pub(crate) fn vals(&self) -> &CValue { &self.0.vals }
    pub fn times(&self) -> &ColTimes<T> { &self.0.times }
    pub(crate) fn diffs(&self) -> &[R] { R::slice(&self.0.diffs) }
    fn len_(&self) -> usize { self.0.times.len() }
}

impl<T, R> CorgiChunk<T, R>
where
    T: ColTime,
    R: CorgiDiff,
{
    /// The rows of `rows` at positions `at`, with diffs `diffs`, as pieces of at most `TARGET`
    /// rows, still in `h`, for one readout to read them out.
    fn pieces_at(h: &mut Heap, rows: &V, at: V, diffs: V) -> Vec<(V, V)> {
        let n = h.rows(&at);
        let mut pieces = Vec::new();
        for s in (0..n).step_by(TARGET) {
            let (a, d) = if n <= TARGET {
                (h.share(&at), h.share(&diffs))
            } else {
                let e = (s + TARGET).min(n);
                (heap::range(h, &at, s, e), heap::range(h, &diffs, s, e))
            };
            let r = h.route_to(rows, &a);
            h.release(a);
            pieces.push((r, d));
        }
        h.release(at);
        h.release(diffs);
        pieces
    }
}


impl<T, R> Chunk for CorgiChunk<T, R>
where
    T: ColTime,
    R: CorgiDiff,
{
    type Time = T;
    const TARGET: usize = TARGET;

    fn len(&self) -> usize { self.0.times.len() }

    /// Merge of the two front chunks through their shared horizon, FULLY consolidating equal
    /// `(key, val, time)` triples and pushing back the survivor's suffix (the fueled-merger
    /// contract). Batched: [`merge_items::merge`] refines the rows field by field in corgi's order
    /// into items (runs of one side, groups still tied, rows both sides hold), packs them into two
    /// presence bits an output position, and copies each column from the two chunks straight into
    /// pieces of `TARGET` rows.
    /// Each side is consolidated, so a row both hold is one row on each side: its two diffs are
    /// summed, and a sum of zero drops the row.
    fn merge(in1: &mut VecDeque<Self>, in2: &mut VecDeque<Self>, out: &mut VecDeque<Self>) {
        let c1 = in1.pop_front().unwrap();
        let c2 = in2.pop_front().unwrap();
        let (n1, n2) = (c1.len_(), c2.len_());
        debug_assert_eq!(c1.times().width(), c2.times().width(), "merged chunks with times of two widths");
        let mut h = Heap::new();
        let (r1, d1) = c1.view(&mut h);
        let (r2, d2) = c2.view(&mut h);
        let merged = merge_items::merge(&mut h, &r1, &r2, &d1, &d2, TARGET);
        let mut parts = merged.pieces;

        // Push back the survivor's unconsumed suffix (all `>` the horizon), ahead of its deque.
        // The lesser of the two chunks' last rows is the horizon: that chunk is spent, and the
        // other's rows beyond the horizon are its suffix.
        let suffix = merged.suffix.map(|(side, s)| {
            let (r, d, n) = if side == 0 { (&r1, &d1, n1) } else { (&r2, &d2, n2) };
            let part = (heap::range(&mut h, r, s, n), heap::range(&mut h, d, s, n));
            parts.push(part);
            side
        });
        // The pieces and the suffix are read out together, in one readout.
        let input = CValue::Prod(vec![c1.values(), c2.values()]);
        let mut chunks = Self::read_all(h, &input, parts);
        match suffix {
            Some(0) => in1.push_front(chunks.pop().unwrap()),
            Some(_) => in2.push_front(chunks.pop().unwrap()),
            None => {}
        }
        out.extend(chunks);
    }

    fn extract(
        input: &mut VecDeque<Self>,
        frontier: AntichainRef<T>,
        residual: &mut Antichain<T>,
        keep: &mut VecDeque<Self>,
        ship: &mut VecDeque<Self>,
    ) {
        // Move whole chunks; only a split needs to gather its two payload pieces.
        let Some(chunk) = input.pop_front() else { return };
        let n = chunk.len_();
        if n == 0 { return; }
        let width = chunk.times().width();
        let mut h = Heap::new();
        let (rows, diffs) = chunk.view(&mut h);
        let times = h.field_of(&rows, 2);
        let beyond = heap::beyond(&mut h, &times, width, &frontier_lanes(frontier, width));
        let kept = heap::count(&h, &beyond);
        if kept == 0 {
            drop(h);
            ship.push_back(chunk);
            return;
        }
        if kept == n {
            extend_antichain(&mut h, times, width, residual);
            drop(h);
            keep.push_back(chunk);
            return;
        }
        h.release(times);
        let shared = h.share(&beyond);
        let before = heap::not(&mut h, shared);
        let both = h.prod([rows, diffs]);
        let shared = h.share(&both);
        let (kept_rows, kept_diffs) = { let k = heap::select(&mut h, beyond, both); h.unpair(k) };
        let (shipped_rows, shipped_diffs) = { let s = heap::select(&mut h, before, shared); h.unpair(s) };
        // Only kept rows can change the residual.
        let times = h.field_of(&kept_rows, 2);
        extend_antichain(&mut h, times, width, residual);
        keep.push_back(Self::read(&mut h, kept_rows, kept_diffs));
        ship.push_back(Self::read(&mut h, shipped_rows, shipped_diffs));
    }

    fn advance(
        input: &mut VecDeque<Self>,
        frontier: AntichainRef<T>,
        done: bool,
        out: &mut VecDeque<Self>,
    ) {
        // Concatenate the pushed-back carry with the newly-arrived chunks, then advance/consolidate
        // each *complete* `(key, val)` group; withhold the last group as the carry unless `done`.
        let mut chunks: Vec<Self> = input.drain(..).filter(|ch| ch.len_() > 0).collect();
        if chunks.is_empty() { return; }
        let width = chunks[0].times().width();
        let mut h = Heap::new();
        let (rows, diffs) = Self::view_all(&mut h, &chunks);
        let n = h.rows(&rows);
        // The input is merge output, sorted and consolidated, which is what DD's `ChunkBatchMerger`
        // feeds here.
        debug_assert!({
            let (perm, starts) = h.sort_rows(&rows, Ends::Affine(Affine::stride(n, 1)));
            perm.iter().enumerate().all(|(i, &p)| i == p) && starts.iter().all(|&s| s)
        }, "advance: input rows not sorted, or equal rows not consolidated");
        debug_assert!({
            let shared = h.share(&diffs);
            let zero = h.cmp_k(shared, Pred::Eq, Num::I(0));
            heap::count(&h, &zero) == 0
        }, "advance: input with a zero diff");

        // The groups of equal `(key, val)`. The carry is the trailing group, unless `done`.
        let kv = { let keys = h.field_of(&rows, 0); let vals = h.field_of(&rows, 1); h.prod([keys, vals]) };
        let mut bounds = h.group_bounds(&kv);
        h.release(kv);
        if !done { bounds.pop(); }
        let end = bounds.last().copied().unwrap_or(0);
        // Giant-key case: a single group spanning the whole buffer → no group provably complete.
        if end == 0 {
            // More than one chunk was concatenated: the heap made every column read out.
            let carry = (chunks.len() > 1).then(|| Self::read_all(h, &CValue::Unit(0), vec![(rows, diffs)]).pop().unwrap());
            input.push_front(carry.unwrap_or_else(|| chunks.pop().unwrap()));
            return;
        }
        // The carry is read out with the advanced pieces, last.
        let carry = (end < n).then(|| (heap::range(&mut h, &rows, end, n), heap::range(&mut h, &diffs, end, n)));

        // Times of the complete rows advance a lane at a time: advancing by a frontier is the join
        // with the meet of its elements, a max with one constant per lane. The carry keeps its
        // times, so it stays sorted. Advancing can reorder a group's times and make them equal,
        // so the rows are sorted by time within their groups, and equal times sum.
        let rows = h.prefix(rows, end);
        let diffs = h.prefix(diffs, end);
        let (keys, vals, times) = (h.field_of(&rows, 0), h.field_of(&rows, 1), h.field_of(&rows, 2));
        h.release(rows);
        let times = match meet_lanes(frontier) {
            Some(meet) => heap::join_constant(&mut h, times, width, &meet),
            None => times,
        };
        let groups: Vec<i64> = bounds.iter().map(|&e| e as i64).collect();
        let (perm, starts) = h.sort_rows(&times, Ends::Col(&groups));
        let rows = h.prod([keys, vals, times]);
        let (at, sums) = heap::consolidate(&mut h, &diffs, &perm, &starts);
        let mut parts = Self::pieces_at(&mut h, &rows, at, sums);
        let carried = carry.is_some();
        parts.extend(carry);
        // The pieces and the carry are read out together, in one readout.
        let values = CValue::Prod(chunks.iter().map(|ch| ch.values()).collect());
        let mut read = Self::read_all(h, &values, parts);
        if carried { input.push_front(read.pop().unwrap()); }
        out.extend(read);
    }

    /// Maximal packing via the harness [`pack`]: coalesce by concatenating rows, split by copying
    /// two ranges, seal as a no-op (corgi chunks are never paged here). Each is one heap.
    fn settle(input: &mut VecDeque<Self>, done: bool, out: &mut VecDeque<Self>) {
        pack(
            input,
            done,
            out,
            |run| {
                let mut h = Heap::new();
                let (rows, diffs) = Self::view_all(&mut h, &run);
                Self::read(&mut h, rows, diffs)
            },
            |chunk, m| {
                let n = chunk.len_();
                let mut h = Heap::new();
                let (rows, diffs) = chunk.view(&mut h);
                let (lr, ld) = (heap::range(&mut h, &rows, 0, m), heap::range(&mut h, &diffs, 0, m));
                let (rr, rd) = (heap::range(&mut h, &rows, m, n), heap::range(&mut h, &diffs, m, n));
                (Self::read(&mut h, lr, ld), Self::read(&mut h, rr, rd))
            },
            |chunk| chunk,
        );
    }
}

/// Consolidate rows that a sort has ordered: `perm` lists rows in order, and `labels[q]` numbers
/// the run of equal rows position `q` is in, as `sort_blocks` returns them. Each run's diffs are
/// summed, wrapping, and a run whose sum is not zero gives its first row and the sum, in sorted
/// order.
pub(crate) fn consolidate_runs<R: CorgiDiff>(perm: &[usize], labels: &[u64], diffs: &[R]) -> (Vec<usize>, Vec<R>) {
    // The labels number the runs densely, so the last one bounds the survivors.
    let runs = labels.last().map_or(0, |&l| l as usize + 1);
    let (mut rows, mut sums) = (Vec::with_capacity(runs), Vec::with_capacity(runs));
    let mut q = 0;
    while q < perm.len() {
        let start = q;
        while q < perm.len() && labels[q] == labels[start] { q += 1; }
        if let Some(sum) = net(perm[start..q].iter().map(|&row| &diffs[row])) {
            rows.push(perm[start]);
            sums.push(sum);
        }
    }
    // The diffs become the chunk's: do not let cancellation leave them holding room for every run.
    if sums.len() * 2 < sums.capacity() { sums.shrink_to_fit(); }
    (rows, sums)
}

/// Sort the rows `(key, val, time)` held in `h` and consolidate equal rows (summing diffs,
/// dropping zeros) into one chunk.
///
/// One heap sort orders the rows, keys, values and times, a column at a time, and marks the runs
/// of equal rows. Consolidation sums each run's diffs as the rows of a list, with no comparisons.
/// The rows, times included, are read out once, from the surviving source rows. An integer value
/// is held as `i64`s, as an integer key is, so that readers may borrow it whichever chunk of the
/// arrangement it is in.
///
/// This is not a corgi program: on 2^16 rows, a program that sorted with
/// `sort_by` and summed with `cut` and `fold_add` took 4.4 ms on rows holding strings, against
/// 2.6 ms for a sort and a pass over its runs, its sort alone 3.3 ms; on rows of integers it took
/// 0.9 to 1.2 ms against 1.2 ms.
fn ingest<T: ColTime, R: CorgiDiff>(mut h: Heap, keys: V, vals: V, times: V, diffs: V) -> CorgiChunk<T, R> {
    let vals = heap::hold_wide(&mut h, vals);
    let rows = h.prod([keys, vals, times]);
    let n = h.rows(&rows);
    let (perm, starts) = h.sort_rows(&rows, Ends::Affine(Affine::stride(n, 1)));
    let (at, sums) = heap::consolidate(&mut h, &diffs, &perm, &starts);
    h.release(diffs);
    let out = h.route_to(&rows, &at);
    h.release(at);
    // The heap made every column read out (the route's gather, the sums): no input to share.
    CorgiChunk::read_all(h, &CValue::Unit(0), vec![(out, sums)]).pop().unwrap()
}

/// The times as corgi columns that sort as the times do, for a sort or survey to order rows by.
///
/// Times compare lexicographically by lane, each lane a non-negative integer. A lane that is
/// constant throughout decides nothing and is left out; the others are taken as offsets from their
/// least value, and consecutive lanes are packed into one `u64` wherever their spreads fit
/// together, the earlier lane in the higher bits. Corgi orders an integer column as `i64`s, so each
/// word is offset by `2^63`, under which the two orders agree. Within one flush DDIR's times differ
/// little, so they are usually one word: one more level for the sort to refine the rows still
/// tied, not one per lane. Measured on 2^16 rows, sorting by the lanes instead was
/// 1.5 times slower on rows of integers and 1.2 times on rows holding strings.
pub(crate) fn time_words<T>(times: &ColTimes<T>) -> Vec<CValue> {
    let lanes = times.lanes();
    let spans: Vec<(u64, u32)> = lanes.iter().map(|lane| {
        let (least, most) = lane.iter().fold((u64::MAX, 0), |(l, m), &x| (l.min(x as u64), m.max(x as u64)));
        (least, 64 - most.saturating_sub(least).leading_zeros())
    }).collect();
    let mut words = Vec::new();
    let mut j = 0;
    while j < lanes.len() {
        let (least, bits) = spans[j];
        j += 1;
        if bits == 0 {
            continue;
        }
        let mut word: Vec<u64> = lanes[j - 1].iter().map(|&x| x as u64 - least).collect();
        let mut used = bits;
        while j < lanes.len() && used + spans[j].1 <= 64 {
            let (least, bits) = spans[j];
            if bits > 0 {
                for (w, &x) in word.iter_mut().zip(lanes[j]) { *w = (*w << bits) | (x as u64 - least); }
                used += bits;
            }
            j += 1;
        }
        words.push(CValue::i64(word.into_iter().map(|w| (w ^ (1 << 63)) as i64).collect()));
    }
    words
}

impl<T, R> CorgiChunk<T, R>
where
    T: ColTime,
    R: CorgiDiff,
{
    /// One sorted+consolidated chunk from columns already in corgi form (the column-native arrange
    /// ingest — no transcode): one heap sorts the rows `(key, val, time)` and sums the diffs of
    /// equal rows ([`ingest`]).
    pub fn from_columns(keys: CValue, vals: CValue, times: ColTimes<T>, diffs: Vec<R>) -> Self {
        let chunk = if times.is_empty() {
            // An integer value is held as `i64`s, as an integer key is, so that readers may borrow
            // it whichever chunk of the arrangement it is in.
            Self::from_parts(keys, hold_wide(vals), times, R::column(diffs))
        } else {
            let mut h = Heap::new();
            let (k, v, t) = (heap::view(&mut h, &keys), heap::view(&mut h, &vals), times.view(&mut h));
            let d = h.leaf(R::lane(&diffs));
            ingest(h, k, v, t, d)
        };
        debug_assert!({
            let lane = int_lane(key_lane(chunk.keys()));
            lane.is_some_and(|ids| ids.windows(2).all(|pair| pair[0] <= pair[1]))
        }, "arrangement key must lead with a sorted i64 identifier lane");
        chunk
    }
}

/// Build a `ChunkBatch<CorgiChunk>` from corgi key/val COLUMNS directly (no transcode): sort +
/// consolidate into one chunk, then `settle`. The column-native egress the reduce seals its
/// output with (it gathers the shipped rows' columns and hands them here).
pub(crate) fn columns_to_batch<T, R>(keys: CValue, vals: CValue, times: ColTimes<T>, diffs: Vec<R>) -> ChunkBatch<CorgiChunk<T, R>>
where
    T: ColTime,
    R: CorgiDiff,
{
    let chunk = CorgiChunk::from_columns(keys, vals, times, diffs);
    settle_one(chunk)
}

/// Grade one chunk into a `ChunkBatch`.
fn settle_one<T, R>(chunk: CorgiChunk<T, R>) -> ChunkBatch<CorgiChunk<T, R>>
where
    T: ColTime,
    R: CorgiDiff,
{
    let mut input = VecDeque::new();
    if chunk.len_() > 0 { input.push_back(chunk); }
    let mut output = VecDeque::new();
    CorgiChunk::settle(&mut input, true, &mut output);
    ChunkBatch::new(output.into())
}

/// A column-native arrange **chunker**: turns input `CorgiContainer`s into sorted+consolidated
/// `CorgiChunk`s WITHOUT `ContainerChunker`'s drain-to-rows. Paired with the
/// standard `ChunkBatcher`/`ChunkBuilder`, the arrange ingest stays column-native — no
/// columns→rows→columns round-trip at the arrangement boundary.
///
/// Crucially it **accumulates to `INGEST`** before consolidating (like `ContainerChunker`), so it
/// emits few large chunks rather than one tiny chunk per input container — otherwise the columnar
/// per-chunk set-up (`gather`/`sort_perm`) dominates when input arrives as many small batches.
pub(crate) struct CorgiChunker<T, R> {
    /// Un-consolidated key/val/time column blocks (one per absorbed container), flat diffs.
    k_blocks: Vec<CValue>,
    v_blocks: Vec<CValue>,
    t_blocks: Vec<ColTimes<T>>,
    /// The rows the blocks hold.
    rows: usize,
    diffs: Vec<R>,
    ready: VecDeque<CorgiChunk<T, R>>,
    current: Option<CorgiChunk<T, R>>,
}

impl<T, R> Default for CorgiChunker<T, R> {
    fn default() -> Self {
        CorgiChunker { k_blocks: Vec::new(), v_blocks: Vec::new(), t_blocks: Vec::new(), rows: 0, diffs: Vec::new(), ready: VecDeque::new(), current: None }
    }
}

/// An arrangement's key column, in the form every consumer of a `CorgiChunk` can rely on:
/// **it leads with an integer, and the chunk is sorted by that integer.**
///
/// A key that is already an integer (an `Int` leaf, or the 1-field `Prod` that
/// [`corgi::arrange::leaf_slice`] also reads through) is used as it stands — the value IS the
/// identifier, injectively, and a hash lane would cost 8 bytes a row to say the same thing.
/// Any other key shape — multi-field `Prod`, `List`, `Sum`, `Unit` — is hashed and the hash is
/// PREPENDED, so the key becomes `Prod([hash, key])`. `CorgiChunk::from_columns` then sorts
/// lexicographically over lanes, which is hash order with the real key as tie-break.
///
/// The original key stays in the column, which is what makes the hash safe: colliding keys land
/// adjacent and sub-sorted, so they are told apart by comparison rather than by luck, and reads
/// recover the real key by [`recover_key`]. The two forms are distinguishable after the fact
/// (`leaf_slice` succeeds on exactly the un-prepended one) because no compound key reaches an
/// arrangement un-prepended.
///
/// The identifier lane is held as `i64`s, so readers borrow it ([`ident`]). Corgi chooses how to
/// hold an integer column (a mask or a sum tag may be held as bytes); a key held narrower is
/// widened here, once.
///
/// The hash is computed ONCE here, at ingest, and thereafter moves as data: `merge`, `advance`
/// and `settle` permute key columns with `gather_lanes`, so no transducer recomputes it.
pub(crate) fn present_key(keys: CValue) -> CValue {
    match corgi::arrange::leaf_slice(&keys) {
        Some(_) => hold_wide(keys),
        None => {
            let hashes = corgi::hash(&keys).into_iter().map(|h| h as i64).collect();
            CValue::Prod(vec![CValue::i64(hashes), keys])
        }
    }
}

/// An integer column (an `Int` leaf, or a 1-field `Prod` of one) held as `i64`s; any other
/// column as it is. Corgi chooses how to hold an integer column, and may hold one narrower.
fn hold_wide(col: CValue) -> CValue {
    match corgi::arrange::leaf_slice(&col) {
        Some(std::borrow::Cow::Owned(ids)) => rewrap(&col, ids),
        _ => col,
    }
}

/// An integer column's values held as `i64`s, wrapped in `template`'s single-field products.
pub(crate) fn rewrap(template: &CValue, ids: Vec<i64>) -> CValue {
    match template {
        CValue::Prod(fields) => CValue::Prod(vec![rewrap(&fields[0], ids)]),
        _ => CValue::i64(ids),
    }
}

/// An integer column's values, borrowed: `Some` exactly when the column is an `Int` leaf (or a
/// 1-field `Prod` of one) held as `i64`s. An integer column held narrower is `None`, and a
/// reader that can take one falls back to its structural path.
pub(crate) fn int_lane(col: &CValue) -> Option<&[i64]> {
    match col {
        CValue::Prod(fields) if fields.len() == 1 => int_lane(&fields[0]),
        _ => corgi::arrange::borrowed_i64(col),
    }
}

/// The identifier lane of a [`present_key`] column, borrowed: the key's own values when it is an
/// integer, and the prepended hash lane otherwise. `present_key` holds it as `i64`s.
pub(crate) fn ident(keys: &CValue) -> &[i64] {
    int_lane(key_lane(keys)).expect("an arrangement's identifier lane is held as i64s")
}

/// The integer identifier of each row of a [`present_key`] column: the key's own values when it is
/// an integer, and the prepended hash lane otherwise. Never re-hashes.
pub(crate) fn key_ids(keys: &CValue) -> Vec<i64> {
    ident(keys).to_vec()
}

/// The single column an arrangement is sorted by, for seeking: the key itself when it is an
/// integer, else the prepended hash lane. Always an `i64` leaf, so `find_ranges` over it takes
/// corgi's integer fast path whatever the underlying key shape.
///
/// One rule covers both forms, because [`present_key`] leaves exactly three possibilities: a bare
/// `Int`, the 1-field `Prod` that also counts as an integer, or a prepended `Prod([hash, key])`.
/// The leading field is the identifier in all three.
fn key_lane(keys: &CValue) -> &CValue {
    match keys {
        CValue::Prod(cols) => &cols[0],
        _ => keys,
    }
}

/// Whether [`present_key`] prepended a hash to this key — i.e. whether rows sharing an identifier
/// may hold DIFFERENT keys. False for primitive-integer keys, whose identifier is injective, so
/// readers can skip the checks that guard against collisions entirely.
pub(crate) fn key_is_hashed(keys: &CValue) -> bool {
    corgi::arrange::leaf_slice(keys).is_none()
}

/// Undo [`present_key`]: the key as the rest of the system knows it.
/// Cloning the column shares its primitive buffers.
pub(crate) fn recover_key(keys: &CValue) -> CValue {
    recover_key_ref(keys).clone()
}

/// Borrow the declared key without its arrangement-only identifier lane.
/// Use before gathering a projection input to avoid copying a discarded hash column.
pub(crate) fn recover_key_ref(keys: &CValue) -> &CValue {
    match keys {
        CValue::Prod(cols) if corgi::arrange::leaf_slice(keys).is_none() => &cols[1],
        _ => keys,
    }
}

/// Validate the matched identifier runs for a block, batching by column pair. Runs are sub-sorted by real
/// key, so matching each run's endpoints to a representative checks every row without visiting it.
/// Each `(key, column, start, end)` names a non-empty identifier run, with `end` exclusive.
/// Coordinates name borrowed real-key columns; self checks and duplicate singleton endpoints vanish.
pub(super) fn colliding_keys(
    keys: usize,
    columns: &[&CValue],
    runs: impl Iterator<Item = (usize, usize, usize, usize)>,
) -> Vec<bool> {
    let mut first = vec![None; keys];
    let mut pairs = Vec::new();
    for (key, column, start, end) in runs {
        let reference = *first[key].get_or_insert((column, start));
        for row in std::iter::once(start).chain((end - start > 1).then_some(end - 1)) {
            if (column, row) != reference {
                pairs.push((column, reference.0, row, reference.1, key));
            }
        }
    }
    let mut colliding = vec![false; keys];
    pairs.sort_unstable_by_key(|p| (p.0, p.1, p.2));
    let (mut left, mut right) = (Vec::new(), Vec::new());
    for group in pairs.chunk_by(|a, b| (a.0, a.1) == (b.0, b.1)) {
        left.clear(); right.clear();
        left.extend(group.iter().map(|p| p.2));
        right.extend(group.iter().map(|p| p.3));
        let signs = equal_idx(columns[group[0].0], columns[group[0].1], &left, &right);
        for (pair, sign) in group.iter().zip(signs) { colliding[pair.4] |= sign != 0; }
    }
    colliding
}

/// Concatenate column blocks into one column, copying each block a range at a time.
///
/// Each block goes to corgi's multi-source `gather_lanes` as a list of one row that holds the
/// whole block, so the gather picks one row per block rather than one per row, and corgi copies
/// each block's elements as one range at every level it can (leaves, products, lists, references
/// into one arena); a sum falls back to row positions, as a gather of rows would. The result's
/// one list holds the concatenation.
pub(crate) fn concat_blocks(blocks: &[CValue]) -> CValue {
    if blocks.len() == 1 {
        return blocks[0].clone();
    }
    let lists: Vec<CValue> = blocks.iter().map(|b| CValue::List(corgi::Bounds::Stride(b.len(), 1), Box::new(b.clone()))).collect();
    let srcs: Vec<Option<&CValue>> = lists.iter().map(Some).collect();
    let picks: Vec<usize> = (0..blocks.len()).collect();
    let (_, column) = gather_lanes(&srcs, &picks, &vec![0; blocks.len()]).into_list("concat_blocks").unwrap();
    column
}

impl<T, R> CorgiChunker<T, R>
where
    T: ColTime,
    R: CorgiDiff,
{
    /// Consolidate the accumulated blocks into one graded chunk, on one heap: concatenate the
    /// columns, present the keys ([`heap::present_key`]), then sort and consolidate ([`ingest`]).
    fn flush(&mut self) {
        if self.rows == 0 {
            return;
        }
        // Every block is from one scope, and has its width.
        debug_assert!(self.t_blocks.windows(2).all(|pair| pair[0].width() == pair[1].width()), "blocks with times of two widths");
        let chunk = {
            let mut h = Heap::new();
            let keys: Vec<V> = self.k_blocks.iter().map(|b| heap::view(&mut h, b)).collect();
            let vals: Vec<V> = self.v_blocks.iter().map(|b| heap::view(&mut h, b)).collect();
            let times: Vec<V> = self.t_blocks.iter().map(|b| b.view(&mut h)).collect();
            let keys = heap::concat(&mut h, &keys.iter().collect::<Vec<_>>());
            let keys = heap::present_key(&mut h, keys);
            let vals = heap::concat(&mut h, &vals.iter().collect::<Vec<_>>());
            let times = heap::concat(&mut h, &times.iter().collect::<Vec<_>>());
            let diffs = h.leaf(R::lane(&self.diffs));
            ingest(h, keys, vals, times, diffs)
        };
        self.k_blocks.clear();
        self.v_blocks.clear();
        self.t_blocks.clear();
        self.rows = 0;
        // The diffs are copied into the chunk; their buffer, up to `INGEST` rows, is not kept.
        self.diffs = Vec::new();
        if chunk.len_() > 0 {
            self.ready.push_back(chunk);
        }
    }
}

impl<T, R> timely::container::PushInto<&mut crate::runtime::container::CorgiContainer<T, R>> for CorgiChunker<T, R>
where
    T: ColTime,
    R: CorgiDiff,
{
    fn push_into(&mut self, c: &mut crate::runtime::container::CorgiContainer<T, R>) {
        if c.is_empty() {
            return;
        }
        let (keys, vals, times, mut diffs) = std::mem::take(c).into_parts();
        self.k_blocks.push(keys);
        self.v_blocks.push(vals);
        self.rows += times.len();
        self.t_blocks.push(times);
        if self.diffs.is_empty() {
            // The first block can donate its owned diffs; later blocks append to the donated one.
            self.diffs = diffs;
        } else {
            self.diffs.append(&mut diffs);
        }
        if self.rows >= INGEST {
            self.flush();
        }
    }
}

impl<T, R> timely::container::ContainerBuilder for CorgiChunker<T, R>
where
    T: ColTime,
    R: CorgiDiff,
{
    type Container = CorgiChunk<T, R>;
    // `extract` ships ready chunks, leaving the sub-`INGEST` remainder to accumulate further.
    fn extract(&mut self) -> Option<&mut Self::Container> {
        self.current = self.ready.pop_front();
        self.current.as_mut()
    }
    // `finish` also flushes the remainder (called until it returns None).
    fn finish(&mut self) -> Option<&mut Self::Container> {
        self.flush();
        self.extract()
    }
}

#[cfg(test)]
mod test {
    use super::*;
    use crate::runtime::merge_positions;
    use corgi::arrange::{compare_at, gather, sort_blocks};
    use std::cmp::Ordering;
    use differential_dataflow::trace::chunk::{ChunkBatchMerger, is_graded};
        use differential_dataflow::trace::implementations::spine_fueled::Merger;
    use std::collections::BTreeMap;

    fn xorshift(s: &mut u64) -> u64 { *s ^= *s << 13; *s ^= *s >> 7; *s ^= *s << 17; *s }

    /// Rows `rows` with diffs `diffs`, sorted by corgi and consolidated: equal rows summed,
    /// zero sums dropped.
    fn sorted(rows: &CValue, diffs: &[i64]) -> (CValue, CValue) {
        let mut h = Heap::new();
        let v = heap::view(&mut h, rows);
        let d = h.leaf(Lane::I64(diffs));
        let (perm, starts) = h.sort_rows(&v, Ends::Affine(Affine::stride(rows.len(), 1)));
        let (at, sums) = heap::consolidate(&mut h, &d, &perm, &starts);
        let out = h.route_to(&v, &at);
        (heap::read(&mut h, out), heap::read(&mut h, sums))
    }

    /// The merge of 9018d09e, as it was before positions: a survey over whole rows, the
    /// survivor's trailing one-sided run withheld, matched rows' diffs summed and zeros dropped,
    /// and the runs copied in one piece. The merged rows, their diffs, and the suffix.
    fn survey_merge(a: &CValue, b: &CValue, da: &CValue, db: &CValue) -> (Option<CValue>, Vec<i64>, Option<(usize, usize)>) {
        use corgi::flat::kernels::order::Run;
        let (n1, n2) = (a.len(), b.len());
        let mut h = Heap::new();
        let (r1, r2) = (heap::view(&mut h, a), heap::view(&mut h, b));
        let runs = h.survey(&r1, &r2);
        let (mut s1, mut s2) = (n1, n2);
        let mut body = runs.len();
        while body > 0 {
            match runs[body - 1] {
                Run::A(lo, _) if s2 == n2 => s1 = lo,
                Run::B(lo, _) if s1 == n1 => s2 = lo,
                _ => break,
            }
            body -= 1;
        }
        let (x, y) = (da.as_i64("diffs").unwrap(), db.as_i64("diffs").unwrap());
        let (mut tags, mut starts, mut lens, mut diffs) = (Vec::new(), Vec::new(), Vec::new(), Vec::new());
        for run in &runs[..body] {
            match *run {
                Run::A(lo, hi) => { tags.push(0); starts.push(lo); lens.push(hi - lo); diffs.extend_from_slice(&x[lo..hi]); }
                Run::B(lo, hi) => { tags.push(1); starts.push(lo); lens.push(hi - lo); diffs.extend_from_slice(&y[lo..hi]); }
                Run::Both(a_lo, a_hi, b_lo, b_hi) => {
                    assert!(a_hi == a_lo + 1 && b_hi == b_lo + 1);
                    let sum = x[a_lo].wrapping_add(y[b_lo]);
                    if sum != 0 { tags.push(0); starts.push(a_lo); lens.push(1); diffs.push(sum); }
                }
            }
        }
        let rows = (!tags.is_empty()).then(|| {
            let g = h.gather_spans(&[&r1, &r2], &tags, &starts, corgi::flat::heap::Lens::Each(&lens));
            heap::read(&mut h, g)
        });
        let suffix = if s1 < n1 { Some((0, s1)) } else if s2 < n2 { Some((1, s2)) } else { None };
        (rows, diffs, suffix)
    }

    /// A pool of `n` random rows of shape `shape`, from small domains, so that rows tie on
    /// prefixes and repeat: integer pairs; byte strings with shared prefixes; floats including
    /// -0.0, NaN and infinities; sums of an integer and of a product holding a list; lists of
    /// products holding strings; and units beside bytes.
    fn pool(shape: usize, n: usize, seed: &mut u64) -> CValue {
        let mut r = |k: u64| xorshift(seed) % k;
        let ints = |r: &mut dyn FnMut(u64) -> u64, k: u64| CValue::i64((0..n).map(|_| r(k) as i64 - 1).collect());
        let list = |r: &mut dyn FnMut(u64) -> u64, rows: usize, max: u64, elems: &mut dyn FnMut(&mut dyn FnMut(u64) -> u64, usize) -> CValue| {
            let mut ends = Vec::with_capacity(rows);
            let mut total = 0;
            for _ in 0..rows { total += r(max + 1) as usize; ends.push(total); }
            CValue::List(ends.into(), Box::new(elems(r, total)))
        };
        let bytes = |r: &mut dyn FnMut(u64) -> u64, k: usize| CValue::u8((0..k).map(|_| b'a' + r(2) as u8).collect());
        match shape {
            0 => CValue::Prod(vec![ints(&mut r, 4), ints(&mut r, 3)]),
            1 => CValue::Prod(vec![list(&mut r, n, 4, &mut |r, k| bytes(r, k)), ints(&mut r, 2)]),
            2 => {
                let picks = [0.0, -0.0, 1.5, -2.0, f64::NAN, f64::INFINITY, f64::NEG_INFINITY];
                CValue::Prod(vec![CValue::f64((0..n).map(|_| picks[r(picks.len() as u64) as usize]).collect()), ints(&mut r, 2)])
            }
            3 => {
                let tags: Vec<usize> = (0..n).map(|_| r(2) as usize).collect();
                let ones = tags.iter().filter(|&&t| t == 1).count();
                let lane0 = CValue::i64((0..n - ones).map(|_| r(3) as i64).collect());
                let lane1 = CValue::Prod(vec![CValue::i64((0..ones).map(|_| r(2) as i64).collect()), list(&mut r, ones, 3, &mut |r, k| CValue::i64((0..k).map(|_| r(3) as i64).collect()))]);
                CValue::Prod(vec![CValue::sum(tags, vec![lane0, lane1]), ints(&mut r, 2)])
            }
            4 => CValue::Prod(vec![list(&mut r, n, 3, &mut |r, k| CValue::Prod(vec![CValue::i64((0..k).map(|_| r(2) as i64).collect()), list(r, k, 2, &mut |r, k| bytes(r, k))])), ints(&mut r, 2)]),
            _ => CValue::Prod(vec![CValue::Unit(n), CValue::u8((0..n).map(|_| r(3) as u8).collect()), ints(&mut r, 3)]),
        }
    }

    /// Merge input that is not consolidated panics, in release builds too: here `a` holds a row
    /// twice that `b` also holds.
    ///
    /// In debug builds the full check fires first, with its own message.
    #[test]
    #[cfg_attr(not(debug_assertions), should_panic(expected = "merge_positions::merge: input not consolidated"))]
    #[cfg_attr(debug_assertions, should_panic(expected = "merge_positions::merge: an input is not sorted and consolidated"))]
    fn merge_positions_rejects_unconsolidated_input() {
        let (a, b) = (CValue::Prod(vec![CValue::i64(vec![1, 1, 2])]), CValue::Prod(vec![CValue::i64(vec![1, 3])]));
        let (da, db) = (CValue::i64(vec![1, 1, 1]), CValue::i64(vec![1, 1]));
        let mut h = Heap::new();
        let (ra, rb, va, vb) = (heap::view(&mut h, &a), heap::view(&mut h, &b), heap::view(&mut h, &da), heap::view(&mut h, &db));
        merge_positions::merge(&mut h, &ra, &rb, &va, &vb, usize::MAX);
    }

    /// In debug builds, merge input that is not consolidated panics even where the other side
    /// holds no matching row: here `a` holds a row twice that `b` does not hold.
    #[cfg(debug_assertions)]
    #[test]
    #[should_panic(expected = "merge_positions::merge: an input is not sorted and consolidated")]
    fn merge_positions_rejects_a_repeat_on_one_side() {
        let (a, b) = (CValue::Prod(vec![CValue::i64(vec![1, 1, 2])]), CValue::Prod(vec![CValue::i64(vec![3])]));
        let (da, db) = (CValue::i64(vec![1, 1, 1]), CValue::i64(vec![1]));
        let mut h = Heap::new();
        let (ra, rb, va, vb) = (heap::view(&mut h, &a), heap::view(&mut h, &b), heap::view(&mut h, &da), heap::view(&mut h, &db));
        merge_positions::merge(&mut h, &ra, &rb, &va, &vb, usize::MAX);
    }

    /// The item merge panics on input that is not consolidated, in release builds too: here `a`
    /// holds a row twice that `b` also holds.
    ///
    /// In debug builds the full check fires first, with its own message.
    #[test]
    #[cfg_attr(not(debug_assertions), should_panic(expected = "merge_items::merge: input not consolidated"))]
    #[cfg_attr(debug_assertions, should_panic(expected = "merge_items::merge: an input is not sorted and consolidated"))]
    fn merge_items_rejects_unconsolidated_input() {
        let (a, b) = (CValue::Prod(vec![CValue::i64(vec![1, 1, 2])]), CValue::Prod(vec![CValue::i64(vec![1, 3])]));
        let (da, db) = (CValue::i64(vec![1, 1, 1]), CValue::i64(vec![1, 1]));
        let mut h = Heap::new();
        let (ra, rb, va, vb) = (heap::view(&mut h, &a), heap::view(&mut h, &b), heap::view(&mut h, &da), heap::view(&mut h, &db));
        merge_items::merge(&mut h, &ra, &rb, &va, &vb, usize::MAX);
    }

    /// As above, with the repeated row on `b`'s side, behind a first field that ties.
    #[test]
    #[cfg_attr(not(debug_assertions), should_panic(expected = "merge_items::merge: input not consolidated"))]
    #[cfg_attr(debug_assertions, should_panic(expected = "merge_items::merge: an input is not sorted and consolidated"))]
    fn merge_items_rejects_unconsolidated_input_on_the_other_side() {
        let (a, b) = (CValue::Prod(vec![CValue::i64(vec![0, 4]), CValue::i64(vec![1, 1])]), CValue::Prod(vec![CValue::i64(vec![0, 4, 4]), CValue::i64(vec![1, 1, 1])]));
        let (da, db) = (CValue::i64(vec![1, 1]), CValue::i64(vec![1, 1, 1]));
        let mut h = Heap::new();
        let (ra, rb, va, vb) = (heap::view(&mut h, &a), heap::view(&mut h, &b), heap::view(&mut h, &da), heap::view(&mut h, &db));
        merge_items::merge(&mut h, &ra, &rb, &va, &vb, usize::MAX);
    }

    /// In debug builds, the item merge panics on input that is not consolidated even where the
    /// other side holds no matching row: here `a` holds a row twice that `b` does not hold.
    #[cfg(debug_assertions)]
    #[test]
    #[should_panic(expected = "merge_items::merge: an input is not sorted and consolidated")]
    fn merge_items_rejects_a_repeat_on_one_side() {
        let (a, b) = (CValue::Prod(vec![CValue::i64(vec![1, 1, 2])]), CValue::Prod(vec![CValue::i64(vec![3])]));
        let (da, db) = (CValue::i64(vec![1, 1, 1]), CValue::i64(vec![1]));
        let mut h = Heap::new();
        let (ra, rb, va, vb) = (heap::view(&mut h, &a), heap::view(&mut h, &b), heap::view(&mut h, &da), heap::view(&mut h, &db));
        merge_items::merge(&mut h, &ra, &rb, &va, &vb, usize::MAX);
    }

    /// Check a merge's `pieces` and `suffix` against the survey merge's `rows`, `diffs` and
    /// `expected` suffix, and that each piece holds at most `piece` rows. Returns the pieces' rows
    /// and diffs, read out.
    #[allow(clippy::too_many_arguments)]
    fn check_pieces(h: &mut Heap, pieces: Vec<(V, V)>, suffix: Option<(usize, usize)>, rows: &Option<CValue>, diffs: &[i64], expected: Option<(usize, usize)>, piece: usize, name: &str) -> Vec<(CValue, Vec<i64>)> {
        assert_eq!(suffix, expected, "{name}: suffix");
        let mut k = 0;
        let mut out = Vec::new();
        for (r, d) in pieces {
            let (r, d) = (heap::read(h, r), heap::read(h, d));
            let d = d.as_i64("diffs").unwrap().into_owned();
            assert!(d.len() <= piece && !d.is_empty(), "{name}: a piece of {} rows", d.len());
            assert_eq!(&d[..], &diffs[k..k + d.len()], "{name}: diffs");
            let expected = rows.as_ref().expect("rows where the survey merge has none");
            let at: Vec<usize> = (0..d.len()).collect();
            let from: Vec<usize> = (k..k + d.len()).collect();
            assert!(corgi::arrange::compare_idx(&r, expected, &at, &from).iter().all(|&s| s == 0), "{name}: rows differ");
            k += d.len();
            out.push((r, d));
        }
        assert_eq!(k, diffs.len(), "{name}: rows merged");
        out
    }

    /// Whether two merges' pieces, read out, hold the same rows and diffs, cut at the same places.
    fn same_pieces(x: &[(CValue, Vec<i64>)], y: &[(CValue, Vec<i64>)]) -> bool {
        x.len() == y.len() && x.iter().zip(y).all(|((r, d), (s, e))| {
            let at: Vec<usize> = (0..d.len()).collect();
            d == e && corgi::arrange::compare_idx(r, s, &at, &at).iter().all(|&c| c == 0)
        })
    }

    /// The positions merge agrees with the survey merge it replaced, row by row, diff by diff and
    /// in its suffix, on inputs of many shapes that corgi sorts and consolidates, in one piece and
    /// in pieces of a few rows. So does the item merge, which also matches the positions merge
    /// piece by piece.
    #[test]
    fn merge_positions_agrees_with_the_survey_merge() {
        let mut seed = 0x5EED_1234u64;
        for shape in 0..6 {
            // Rows both sides held, merged into one or cancelled, over the shape's trials.
            let mut matched = 0;
            for _ in 0..60 {
                let p = (xorshift(&mut seed) % 40) as usize + 1;
                let pool = pool(shape, p, &mut seed);
                let side = |seed: &mut u64| {
                    let n = (xorshift(seed) % 50) as usize;
                    let at: Vec<usize> = (0..n).map(|_| (xorshift(seed) % p as u64) as usize).collect();
                    let diffs: Vec<i64> = (0..n).map(|_| (xorshift(seed) % 5) as i64 - 2).collect();
                    sorted(&gather(&pool, &at), &diffs)
                };
                let ((a, da), (b, db)) = (side(&mut seed), side(&mut seed));
                let (rows, diffs, suffix) = survey_merge(&a, &b, &da, &db);
                let withheld = suffix.map_or(0, |(side, s)| if side == 0 { a.len() - s } else { b.len() - s });
                matched += a.len() + b.len() - withheld - diffs.len();
                for piece in [usize::MAX, 3] {
                    let mut current = None;
                    for items in [false, true] {
                        let mut h = Heap::new();
                        let (ra, rb, va, vb) = (heap::view(&mut h, &a), heap::view(&mut h, &b), heap::view(&mut h, &da), heap::view(&mut h, &db));
                        let (pieces, got) = if items {
                            let m = merge_items::merge(&mut h, &ra, &rb, &va, &vb, piece);
                            (m.pieces, m.suffix)
                        } else {
                            let m = merge_positions::merge(&mut h, &ra, &rb, &va, &vb, piece);
                            (m.pieces, m.suffix)
                        };
                        let name = format!("shape {shape}, {}", if items { "items" } else { "positions" });
                        let pieces = check_pieces(&mut h, pieces, got, &rows, &diffs, suffix, piece, &name);
                        // The item merge against the positions merge: the same pieces.
                        match current.take() {
                            None => current = Some(pieces),
                            Some(positions) => assert!(same_pieces(&pieces, &positions), "{name}: pieces differ from merge_positions"),
                        }
                    }
                }
            }
            assert!(matched > 0, "shape {shape}: no rows held by both sides");
        }
    }

    /// The item merge agrees with the survey merge and the positions merge on longer inputs, which
    /// reach its word boundaries, its batches of 32 tied pairs, its galloping, its first field
    /// shared whole by two sides of one length, and its pieces that cut words: rows of an integer,
    /// a byte string, a float, a list of floats, a list of a product of a unit and an integer, and
    /// an integer from a wider domain, and the same with the last field as bytes on one side and
    /// `i64`s on the other.
    #[test]
    fn merge_items_agrees_on_long_inputs() {
        let mut seed = 0x1DE5_CE47u64;
        let picks = [0.0, -0.0, 1.5, f64::NAN, f64::NEG_INFINITY];
        for trial in 0..24 {
            let n = 200 + (xorshift(&mut seed) % 2000) as usize;
            let k = 1 + (xorshift(&mut seed) % 64);
            let (wide_a, wide_b) = (trial % 3 != 1, trial % 3 != 2);
            let side = |seed: &mut u64, first: Option<&[i64]>, wide: bool| {
                let first: Vec<i64> = match first { Some(f) => f.to_vec(), None => (0..n).map(|_| (xorshift(seed) % k) as i64).collect() };
                let mut ends = Vec::new();
                let mut bytes = Vec::new();
                for _ in 0..n {
                    for _ in 0..xorshift(seed) % 3 { bytes.push(b'a' + (xorshift(seed) % 2) as u8); }
                    ends.push(bytes.len());
                }
                let floats: Vec<f64> = (0..n).map(|_| picks[(xorshift(seed) % picks.len() as u64) as usize]).collect();
                // Lists of floats, and lists of a product of a unit and an integer, of 0 or 1 elements.
                let (mut float_ends, mut float_elems, mut prod_ends, mut prod_elems) = (Vec::new(), Vec::new(), Vec::new(), Vec::new());
                for _ in 0..n {
                    if xorshift(seed) % 2 == 0 { float_elems.push(picks[(xorshift(seed) % picks.len() as u64) as usize]); }
                    float_ends.push(float_elems.len());
                    if xorshift(seed) % 2 == 0 { prod_elems.push((xorshift(seed) % 2) as i64); }
                    prod_ends.push(prod_elems.len());
                }
                let units = prod_elems.len();
                let float_list = CValue::List(float_ends.into(), Box::new(CValue::f64(float_elems)));
                let prod_list = CValue::List(prod_ends.into(), Box::new(CValue::Prod(vec![CValue::Unit(units), CValue::i64(prod_elems)])));
                let last: Vec<u8> = (0..n).map(|_| (xorshift(seed) % 200) as u8).collect();
                let last = if wide { CValue::i64(last.iter().map(|&x| x as i64).collect()) } else { CValue::u8(last) };
                let rows = CValue::Prod(vec![CValue::i64(first.clone()), CValue::List(ends.into(), Box::new(CValue::u8(bytes))), CValue::f64(floats), float_list, prod_list, last]);
                let diffs: Vec<i64> = (0..n).map(|_| (xorshift(seed) % 3) as i64 + 1).collect();
                (sorted(&rows, &diffs), first)
            };
            let ((a, da), first) = side(&mut seed, None, wide_a);
            // Every fourth trial, `b` shares `a`'s first column (as a multiset, so whole once sorted).
            let ((b, db), _) = side(&mut seed, (trial % 4 == 0).then_some(&first[..]), wide_b);
            // Cancel some rows both sides hold: `b` takes the negation of `a`'s diff on every
            // third row `a` holds, which `b` also holds.
            let db = {
                let (x, mut y) = (da.as_i64("diffs").unwrap().into_owned(), db.as_i64("diffs").unwrap().into_owned());
                let (mut i, mut j) = (0, 0);
                while i < a.len() && j < b.len() {
                    match compare_at(&a, i, &b, j) {
                        Ordering::Less => i += 1,
                        Ordering::Greater => j += 1,
                        Ordering::Equal => { if j % 3 == 0 { y[j] = -x[i]; } i += 1; j += 1; }
                    }
                }
                CValue::i64(y)
            };
            let (rows, diffs, suffix) = survey_merge(&a, &b, &da, &db);
            for piece in [usize::MAX, 100, 64] {
                let mut current = None;
                for items in [false, true] {
                    let mut h = Heap::new();
                    let (ra, rb, va, vb) = (heap::view(&mut h, &a), heap::view(&mut h, &b), heap::view(&mut h, &da), heap::view(&mut h, &db));
                    let (pieces, got) = if items {
                        let m = merge_items::merge(&mut h, &ra, &rb, &va, &vb, piece);
                        (m.pieces, m.suffix)
                    } else {
                        let m = merge_positions::merge(&mut h, &ra, &rb, &va, &vb, piece);
                        (m.pieces, m.suffix)
                    };
                    let name = format!("trial {trial}, piece {piece}, items {items}");
                    let pieces = check_pieces(&mut h, pieces, got, &rows, &diffs, suffix, piece, &name);
                    match current.take() {
                        None => current = Some(pieces),
                        Some(positions) => assert!(same_pieces(&pieces, &positions), "{name}: pieces differ from merge_positions"),
                    }
                }
            }
        }
    }

    /// The item merge reads every storage corgi has for a leaf and a list's row ends: integers as
    /// bytes, as `i64`s and affine, floats, and rows of one length; and the two sides may store
    /// one field differently. It agrees with the positions merge.
    #[test]
    fn merge_items_reads_every_storage() {
        use corgi::flat::col::{ColData, Kind};
        use corgi::flat::heap::BoundsIn;
        // `a`: (affine 0, 2, 4, .., bytes, rows of two bytes, floats); `b`: (i64s, i64s, lists
        // of i64s by ends, floats).
        let n = 300;
        let mut h = Heap::new();
        let a = {
            let f0 = h.affine_leaf(Affine { a: 0, b: 2, len: n }, Kind::I64);
            let f1 = h.leaf(ColData::u8((0..n).map(|i| (i % 3) as u8).collect()));
            let e = h.leaf(ColData::u8((0..2 * n).map(|i| (i % 5) as u8).collect()));
            let f2 = h.list(BoundsIn::Stride { k: 2, rows: n }, e);
            let f3 = h.leaf(ColData::f64((0..n).map(|i| if i % 2 == 0 { -0.0 } else { 0.0 }).collect()));
            h.prod([f0, f1, f2, f3])
        };
        let b = {
            let f0 = h.leaf(ColData::i64((0..n as i64).collect()));
            let f1 = h.leaf(ColData::i64((0..n).map(|i| (i % 3) as i64).collect()));
            let ends: Vec<usize> = (0..n).map(|i| 2 * i + 2 - (i % 7 == 0) as usize).collect();
            let e = h.leaf(ColData::i64((0..*ends.last().unwrap()).map(|i| (i % 5) as i64).collect()));
            let f2 = h.list_with(ends, e);
            let f3 = h.leaf(ColData::f64((0..n).map(|i| if i % 4 == 0 { -0.0 } else { 0.0 }).collect()));
            h.prod([f0, f1, f2, f3])
        };
        let da = h.leaf(ColData::i64(vec![1; n]));
        let db = h.leaf(ColData::i64((0..n).map(|i| if i % 5 == 0 { -1 } else { 1 }).collect()));
        let mut outs = Vec::new();
        for items in [false, true] {
            let m = if items { let m = merge_items::merge(&mut h, &a, &b, &da, &db, 64); (m.pieces, m.suffix) } else { let m = merge_positions::merge(&mut h, &a, &b, &da, &db, 64); (m.pieces, m.suffix) };
            let pieces: Vec<(CValue, Vec<i64>)> = m.0.into_iter().map(|(r, d)| (heap::read(&mut h, r), heap::read(&mut h, d).as_i64("diffs").unwrap().into_owned())).collect();
            outs.push((pieces, m.1));
        }
        assert_eq!(outs[0].1, outs[1].1, "suffix");
        assert!(same_pieces(&outs[0].0, &outs[1].0), "pieces differ from merge_positions");
        assert!(outs[0].0.iter().map(|p| p.1.len()).sum::<usize>() > n, "rows merged");
    }

    /// An integer column of these values.
    fn ints(xs: Vec<u64>) -> CValue { CValue::i64(xs.into_iter().map(|x| x as i64).collect()) }

    /// An integer column's values.
    fn lane(col: &CValue) -> Vec<u64> { col.as_i64("lane").unwrap().iter().map(|&x| x as u64).collect() }

    #[test]
    fn ingest_nested_payload_matches_scalar_consolidation() {
        type T = crate::ir::Time;
        // Lists compare by length before content; their elements are products.
        let ends: Vec<usize> = (0..32).scan(0, |end, i| { *end += i % 5; Some(*end) }).collect();
        let elements = *ends.last().unwrap();
        let values = CValue::List(ends.into(), Box::new(CValue::Prod(vec![
            ints((0..elements).map(|i| (i % 7) as u64).collect()),
            ints((0..elements).map(|i| (i % 3) as u64).collect()),
        ])));
        for n in [0, 1, 64, 1024] {
            for cancel_all in [false, true] {
                let mut seed = 719;
                let rows: Vec<_> = (0..n).map(|_| xorshift(&mut seed) as usize % 32).collect();
                let keys = ints(rows.iter().map(|&r| (r % 4) as u64).collect());
                let vals = gather(&values, &rows);
                let kv = CValue::Prod(vec![keys.clone(), vals.clone()]);
                let times: ColTimes<T> = rows.iter().map(|&r| T::new([(r % 2) as u64, (r % 3) as u64, (r % 5) as u64].into_iter().collect())).collect();
                let diffs: Vec<i64> = (0..n).map(|_| (xorshift(&mut seed) % 5) as i64 - 2).collect();
                // The paired case cancels every triple, including on unordered input.
                let input: Vec<usize> = if cancel_all { (0..n).chain(0..n).collect() } else { (0..n).collect() };
                let diffs = if cancel_all { diffs.iter().copied().chain(diffs.iter().map(|d| -d)).collect() } else { diffs };
                let keys = gather(&keys, &input);
                let vals = gather(&vals, &input);
                let times = times.gather(&input);
                let mut order: Vec<_> = (0..input.len()).collect();
                order.sort_by(|&a, &b| compare_at(&kv, input[a], &kv, input[b]).then_with(|| times.get(a).cmp(&times.get(b))));
                let mut expected: Vec<(usize, i64)> = Vec::new();
                for row in order {
                    if let Some((last, diff)) = expected.last_mut() {
                        if compare_at(&kv, input[*last], &kv, input[row]) == Ordering::Equal
                            && times.get(*last) == times.get(row) {
                            *diff += diffs[row];
                            continue;
                        }
                    }
                    expected.push((row, diffs[row]));
                }
                expected.retain(|(_, d)| *d != 0);
                let result = CorgiChunk::from_columns(keys, vals, times.clone(), diffs);
                assert_eq!(result.len_(), expected.len(), "n={n}, cancel={cancel_all}");
                let actual = result.kv();
                for (i, &(row, diff)) in expected.iter().enumerate() {
                    assert_eq!(compare_at(&actual, i, &kv, input[row]), Ordering::Equal);
                    assert_eq!(result.times().get(i), times.get(row));
                    assert_eq!(result.diffs()[i], diff);
                }
            }
        }
    }

    /// The words `time_words` builds order rows exactly as their times do, whatever the lanes
    /// hold: a constant lane, values across the whole range below `2^63`, spreads too wide to
    /// share one word.
    #[test]
    fn time_words_order_rows_as_their_times() {
        let mut seed = 7;
        let n = 512;
        let picks = [0, 1, 5, (1 << 62) - 1, 1 << 62, (1 << 63) - 1];
        let lanes: Vec<Vec<u64>> = vec![
            vec![9; n],
            (0..n).map(|_| xorshift(&mut seed) % 4).collect(),
            (0..n).map(|_| picks[xorshift(&mut seed) as usize % picks.len()]).collect(),
            (0..n).map(|_| xorshift(&mut seed) % 3).collect(),
        ];
        let times = ColTimes::<crate::ir::Time>::from_raw_lanes(lanes, n);
        let (order, labels) = sort_blocks(&[], &CValue::Prod(time_words(&times)));
        for k in 1..n {
            let (a, b) = (order[k - 1], order[k]);
            assert_ne!(times.get(a).cmp(&times.get(b)), Ordering::Greater);
            assert_eq!(times.get(a) == times.get(b), labels[k - 1] == labels[k]);
        }
    }

    #[test]
    fn chunker_owned_lanes_match_scalar_across_flushes() {
        use timely::container::{ContainerBuilder, PushInto};
        use crate::runtime::container::CorgiContainer;
        let mut builder = CorgiChunker::<crate::ir::Time, i64>::default();
        let mut source = CorgiContainer::default();
        let mut seed = 731;
        for blocks in [1, 3, 1, 5] {
            let mut expected = BTreeMap::new();
            // Empty containers do not consume the first-block opportunity.
            builder.push_into(&mut source);
            for block in 0..blocks {
                let (mut keys, mut times, mut diffs) = (Vec::new(), Vec::new(), Vec::new());
                for row in 0..64 {
                    let key = xorshift(&mut seed) % 8;
                    let time = crate::ir::Time::new((0..(block + row) % 4)
                        .map(|_| xorshift(&mut seed) % 3).collect());
                    let diff = (xorshift(&mut seed) % 5) as i64 - 2;
                    keys.push(key);
                    times.push(time.clone());
                    diffs.push(diff);
                    *expected.entry((key, time)).or_insert(0i64) += diff;
                }
                let donated = diffs.as_ptr();
                source = CorgiContainer::new(ints(keys), CValue::Unit(64), times.into_iter().collect(), diffs);
                builder.push_into(&mut source);
                if block == 0 { assert_eq!(builder.diffs.as_ptr(), donated); }
                assert!(source.times().is_empty() && source.diffs().is_empty());
            }
            expected.retain(|_, diff| *diff != 0);
            let result = builder.finish().unwrap();
            let keys = lane(result.keys());
            let actual: BTreeMap<_, _> = (0..result.len_()).map(|i|
                ((keys[i], result.times().get(i)), result.diffs()[i])).collect();
            assert_eq!(actual.len(), result.len_(), "duplicate output triples");
            assert_eq!(actual, expected);
            assert!(builder.finish().is_none());
        }
    }

    #[test]
    fn int_lane_borrows_through_single_field_products() {
        let leaf = CValue::i64(vec![-3, 0, 5, 9]);
        let pointer = int_lane(&leaf).unwrap().as_ptr();
        for col in [leaf.clone(), CValue::Prod(vec![leaf.clone()]),
                    CValue::Prod(vec![CValue::Prod(vec![leaf])])] {
            let lane = int_lane(&col).unwrap();
            assert_eq!(lane, &[-3, 0, 5, 9]);
            assert_eq!(lane.as_ptr(), pointer);
        }
    }

    /// A key corgi holds as bytes (here a comparison mask) is an integer key like any other: it is
    /// its own identifier, held as `i64`s, and not hashed.
    #[test]
    fn byte_held_integer_keys_are_presented_as_i64() {
        let xs = CValue::i64(vec![-3, 0, 5, 9]);
        let mask = corgi::eval_graph(&{
            let mut b = corgi::Builder::<corgi::NumOp>::default();
            let input = b.input();
            let out = b.add(corgi::CmpOp::RelImm(corgi::Pred::Gt, corgi::Scalar::Int(0)), vec![input]);
            b.finish(out)
        }, xs);
        assert_eq!(int_lane(&mask), None, "corgi holds a mask as bytes");
        for keys in [mask.clone(), CValue::Prod(vec![mask])] {
            let presented = present_key(keys);
            assert!(!key_is_hashed(&presented));
            assert_eq!(ident(&presented), &[0, 0, 1, 1]);
        }
    }

    #[test]
    fn cancelled_merge_does_not_retain_input_sized_diff_storage() {
        let mut retained_capacity = None;
        for rows in [16, 256, 4096] {
            let make = |diffs| CorgiChunk::from_columns(
                ints((0..rows).collect()), CValue::Unit(rows as usize),
                (0..rows).map(|_| 0u64).collect(), diffs,
            );
            let mut retractions = vec![-1i64; rows as usize];
            *retractions.last_mut().unwrap() = -2;
            let mut left = VecDeque::from([make(vec![1i64; rows as usize])]);
            let mut right = VecDeque::from([make(retractions)]);
            let mut output = VecDeque::new();
            CorgiChunk::merge(&mut left, &mut right, &mut output);
            assert!(left.is_empty() && right.is_empty());
            assert_eq!(output.len(), 1);
            assert_eq!(output[0].diffs(), &[-1]);
            assert_eq!(lane(output[0].keys()), &[rows - 1]);
            // The diffs' buffer, moved out of the uniquely held chunk: `into_i64` moves it, rather
            // than copying it, exactly when the buffer is where the chunk's diffs live.
            let inner = Rc::try_unwrap(output.pop_front().unwrap().0).ok().expect("the output chunk is held once");
            let held = corgi::arrange::borrowed_i64(&inner.diffs).unwrap().as_ptr();
            let buffer = inner.diffs.into_i64("diffs").unwrap();
            assert_eq!(buffer.as_ptr(), held, "the diffs' buffer was moved, not copied");
            let capacity = buffer.capacity();
            assert_eq!(*retained_capacity.get_or_insert(capacity), capacity,
                "one surviving row should not retain storage proportional to cancelled input");
        }
    }

    #[test]
    fn advance_owned_and_shared_nested_times_matches_reference() {
        use differential_dataflow::lattice::Lattice;
        type T = crate::ir::Time;
        let time = |outer, coords: &[u64]| T::new(std::iter::once(outer).chain(coords.iter().copied()).collect());
        let times = [time(0, &[]), time(1, &[2, 3]), time(2, &[1, 4]), time(2, &[3, 1]), time(3, &[2])];
        let rows: Vec<_> = (0..5).flat_map(|k| (0..2).flat_map(move |v| (0..5).map(move |t| (k, v, t))))
            .map(|(k, v, i)| ((k, v), times[i].clone(), if i % 2 == 0 { 1i64 } else { -1 }))
            .collect();
        for frontier in [Antichain::new(), Antichain::from_elem(time(3, &[2, 2])),
                         Antichain::from(vec![time(1, &[4, 1]), time(3, &[1, 2])])] {
            let mut expected = BTreeMap::new();
            for (kv, t, d) in &rows {
                let mut t = t.clone();
                t.advance_by(frontier.borrow());
                *expected.entry((*kv, t)).or_insert(0i64) += d;
            }
            expected.retain(|_, d| *d != 0);
            for size in [1, 3, rows.len()] {
                for shared in [false, true] {
                    let chunks: Vec<_> = rows.chunks(size).map(|rows| CorgiChunk::from_columns(
                        ints(rows.iter().map(|r| r.0.0).collect()),
                        ints(rows.iter().map(|r| r.0.1).collect()),
                        ColTimes::from_times(rows.iter().map(|r| &r.1), 3), rows.iter().map(|r| r.2).collect(),
                    )).collect();
                    let retained = if shared { chunks.clone() } else { Vec::new() };
                    let (mut input, mut output) = (VecDeque::new(), VecDeque::new());
                    for chunk in chunks {
                        input.push_back(chunk);
                        CorgiChunk::advance(&mut input, frontier.borrow(), false, &mut output);
                    }
                    CorgiChunk::advance(&mut input, frontier.borrow(), true, &mut output);
                    assert!(input.is_empty());
                    let mut actual = BTreeMap::new();
                    let mut previous = None;
                    for chunk in output {
                        let keys = lane(chunk.keys());
                        let vals = lane(chunk.vals());
                        for i in 0..chunk.len_() {
                            let key = ((keys[i], vals[i]), chunk.times().get(i));
                            assert!(previous.as_ref().is_none_or(|p| p < &key));
                            previous = Some(key.clone());
                            assert!(actual.insert(key, chunk.diffs()[i]).is_none());
                        }
                    }
                    assert_eq!(actual, expected, "size={size}, shared={shared}, frontier={frontier:?}");
                    drop(retained);
                }
            }
        }
    }

    #[test]
    fn extract_moves_whole_structured_chunks() {
        let source = CorgiChunk::from_columns(ints(vec![0, 0, 1, 1]),
            CValue::List(corgi::Bounds::Stride(1, 4), Box::new(ints(vec![7, 7, 8, 8]))),
            vec![0u64, 1, 2, 3].into_iter().collect(), vec![1i64, -1, 2, -3]);
        for frontier in [0, 2, 4] {
            for initial in [0, 5] {
                let mut input = VecDeque::from([source.clone()]);
                let (mut keep, mut ship) = (VecDeque::new(), VecDeque::new());
                let mut residual = Antichain::from_elem(initial);
                let mut expected = residual.clone();
                for row in 0..source.len_() {
                    if source.times().get(row) >= frontier { expected.insert(source.times().get(row)); }
                }
                CorgiChunk::extract(&mut input, AntichainRef::new(&[frontier]),
                    &mut residual, &mut keep, &mut ship);
                assert!(input.is_empty());
                assert_eq!(residual, expected);
                for (output, kept) in [(&keep, true), (&ship, false)] {
                    let selected: Vec<_> = (0..source.len_())
                        .filter(|&row| (source.times().get(row) >= frontier) == kept).collect();
                    assert_eq!(output.len(), usize::from(!selected.is_empty()));
                    if let Some(chunk) = output.front() {
                        assert_eq!(chunk.len_(), selected.len());
                        for (row, &original) in selected.iter().enumerate() {
                            assert_eq!(compare_at(&chunk.kv(), row, &source.kv(), original), Ordering::Equal);
                            assert_eq!(chunk.times().get(row), source.times().get(original));
                            assert_eq!(chunk.diffs()[row], source.diffs()[original]);
                        }
                        if selected.len() == source.len_() {
                            assert!(Rc::ptr_eq(&source.0, &chunk.0));
                        } else {
                            assert!(!Rc::ptr_eq(&source.0, &chunk.0));
                        }
                    }
                }
            }
        }
        let mut input = VecDeque::from([CorgiChunk::<u64, i64>::default()]);
        let (mut keep, mut ship) = (VecDeque::new(), VecDeque::new());
        let mut residual = Antichain::from_elem(5);
        CorgiChunk::extract(&mut input, AntichainRef::new(&[0]), &mut residual, &mut keep, &mut ship);
        assert!(input.is_empty() && keep.is_empty() && ship.is_empty());
        assert_eq!(residual, Antichain::from_elem(5));
    }

    /// `extract` must split rows at the frontier and extend the residual with exactly the kept
    /// times, whether a chunk is kept whole, shipped whole, or split.
    #[test]
    fn extract_matches_owned_times_for_whole_and_split_chunks() {
        type T = crate::ir::Time;
        let time = |outer, coords: &[u64]| T::new(std::iter::once(outer).chain(coords.iter().copied()).collect());
        let times = [time(0, &[]), time(1, &[2]), time(2, &[0, 3]), time(1, &[4, 1]), time(3, &[1])];
        let frontiers = [Antichain::new(), Antichain::from_elem(time(0, &[])), Antichain::from_elem(time(1, &[1])),
                         Antichain::from(vec![time(1, &[3]), time(2, &[0, 1])]), Antichain::from_elem(time(9, &[]))];
        for frontier in &frontiers {
            for size in [1, 2, times.len()] {
                let chunks: Vec<_> = (0..times.len()).collect::<Vec<_>>().chunks(size).map(|rows| CorgiChunk::from_columns(
                    ints(rows.iter().map(|&r| r as u64).collect()), ints(vec![0; rows.len()]),
                    rows.iter().map(|&r| times[r].clone()).collect(), vec![1i64; rows.len()],
                )).collect();
                let mut residual = Antichain::from_elem(time(5, &[5]));
                let mut expected = residual.clone();
                for t in times.iter().filter(|t| frontier.less_equal(t)) { expected.insert_ref(t); }
                let (mut input, mut keep, mut ship) = (VecDeque::from(chunks), VecDeque::new(), VecDeque::new());
                while !input.is_empty() {
                    CorgiChunk::extract(&mut input, frontier.borrow(), &mut residual, &mut keep, &mut ship);
                }
                assert_eq!(residual, expected, "frontier={frontier:?}, size={size}");
                for (chunks, beyond) in [(keep, true), (ship, false)] {
                    let mut actual: Vec<T> = chunks.iter().flat_map(|c| c.times().to_vec()).collect();
                    let mut expected: Vec<T> = times.iter().filter(|t| frontier.less_equal(t) == beyond).cloned().collect();
                    actual.sort(); expected.sort();
                    assert_eq!(actual, expected, "frontier={frontier:?}, size={size}, beyond={beyond}");
                }
            }
        }
    }

    /// Build a single sorted+consolidated CorgiChunk from u64 (key,val,time,diff) rows.
    fn chunk(rows: &[((u64, u64), u64, i64)]) -> CorgiChunk<u64, i64> {
        // Sort + consolidate by ((k,v),t) so a chunk is a legal sorted run.
        let mut m: BTreeMap<((u64, u64), u64), i64> = BTreeMap::new();
        for &(kv, t, d) in rows { *m.entry((kv, t)).or_insert(0) += d; }
        m.retain(|_, d| *d != 0);
        let keys = ints(m.keys().map(|((k, _), _)| *k).collect());
        let vals = ints(m.keys().map(|((_, v), _)| *v).collect());
        let times: ColTimes<u64> = m.keys().map(|(_, t)| *t).collect();
        let diffs = m.values().copied().collect();
        CorgiChunk::from_parts(keys, vals, times, CValue::i64(diffs))
    }

    fn read_batch(b: &ChunkBatch<CorgiChunk<u64, i64>>) -> BTreeMap<((u64, u64), u64), i64> {
        let mut m = BTreeMap::new();
        for ch in &b.chunks {
            let ks = lane(ch.keys());
            let vs = lane(ch.vals());
            for i in 0..ch.len_() { *m.entry(((ks[i], vs[i]), ch.times().get(i))).or_insert(0) += ch.diffs()[i]; }
        }
        m.retain(|_, d| *d != 0);
        m
    }

    fn reference(u1: &[((u64, u64), u64, i64)], u2: &[((u64, u64), u64, i64)], f: u64) -> BTreeMap<((u64, u64), u64), i64> {
        let mut m = BTreeMap::new();
        for u in u1.iter().chain(u2) { *m.entry((u.0, u.1.max(f))).or_insert(0) += u.2; } // advance_by on u64 = max
        m.retain(|_, d| *d != 0);
        m
    }

    /// Cut a consolidated set into a batch of small chunks (globally sorted; groups straddle).
    fn batch(rows: &[((u64, u64), u64, i64)], sz: usize) -> ChunkBatch<CorgiChunk<u64, i64>> {
        let mut m: BTreeMap<((u64, u64), u64), i64> = BTreeMap::new();
        for &(kv, t, d) in rows { *m.entry((kv, t)).or_insert(0) += d; }
        m.retain(|_, d| *d != 0);
        let all: Vec<((u64, u64), u64, i64)> = m.into_iter().map(|((kv, t), d)| (kv, t, d)).collect();
        let chunks: Vec<_> = all.chunks(sz.max(1)).map(chunk).collect();
        ChunkBatch::new(chunks)
    }

    /// One merge call on chunks whose `(key, val)` classes hold one or several rows on each side:
    /// the output and the pushed-back rows are in `(key, val, time)` order, the output stops at
    /// the lesser last row, and together they hold the sum of the inputs.
    #[test]
    fn merge_pairs_and_classes_match_reference() {
        let mut seed = 0x51ED_2701u64;
        for _ in 0..300 {
            let gen = |seed: &mut u64| -> Vec<((u64, u64), u64, i64)> {
                let n = (xorshift(seed) % 30) as usize + 1;
                (0..n).map(|_| ((xorshift(seed) % 6, 0), xorshift(seed) % 4, if xorshift(seed) % 3 == 0 { -1 } else { 1 })).collect()
            };
            let (u1, u2) = (gen(&mut seed), gen(&mut seed));
            let (b1, b2) = (batch(&u1, 1 << 20), batch(&u2, 1 << 20));
            if b1.chunks.is_empty() || b2.chunks.is_empty() { continue; }
            let (mut in1, mut in2) = (VecDeque::from(b1.chunks.clone()), VecDeque::from(b2.chunks.clone()));
            let mut out = VecDeque::new();
            CorgiChunk::merge(&mut in1, &mut in2, &mut out);
            let read = |c: &CorgiChunk<u64, i64>| -> Vec<((u64, u64), u64, i64)> {
                let (ks, ts) = (lane(c.keys()), c.times().to_vec());
                (0..c.len()).map(|i| ((ks[i], 0), ts[i], c.diffs()[i])).collect()
            };
            let emitted: Vec<_> = out.iter().flat_map(read).collect();
            for w in emitted.windows(2) { assert!((w[0].0, w[0].1) < (w[1].0, w[1].1), "u1={u1:?}\nu2={u2:?}"); }
            let rest: Vec<_> = in1.iter().chain(&in2).flat_map(read).collect();
            if let (Some(last), Some(first)) = (emitted.last(), rest.iter().map(|r| (r.0, r.1)).min()) {
                assert!((last.0, last.1) < first, "emitted past the horizon\nu1={u1:?}\nu2={u2:?}");
            }
            let mut got: BTreeMap<((u64, u64), u64), i64> = BTreeMap::new();
            for (kv, t, d) in emitted.into_iter().chain(rest) { *got.entry((kv, t)).or_insert(0) += d; }
            got.retain(|_, d| *d != 0);
            let mut want: BTreeMap<((u64, u64), u64), i64> = BTreeMap::new();
            for &(kv, t, d) in u1.iter().chain(&u2) { *want.entry((kv, t)).or_insert(0) += d; }
            want.retain(|_, d| *d != 0);
            assert_eq!(got, want, "u1={u1:?}\nu2={u2:?}");
        }
    }

    #[test]
    fn batch_merger_resumable_matches_reference() {
        let mut seed = 0x9E3779B97F4A7C15u64;
        for _ in 0..200 {
            let gen = |seed: &mut u64| -> Vec<((u64, u64), u64, i64)> {
                let n = (xorshift(seed) % 40) as usize + 1;
                (0..n).map(|_| {
                    let k = xorshift(seed) % 10; let v = xorshift(seed) % 3; let t = xorshift(seed) % 6;
                    let d = if xorshift(seed) % 4 == 0 { -1 } else { 1 };
                    ((k, v), t, d)
                }).collect()
            };
            let u1 = gen(&mut seed);
            let u2 = gen(&mut seed);
            let sz = (xorshift(&mut seed) % 4) as usize + 1;
            let f = xorshift(&mut seed) % 6;
            let (s1, s2) = (batch(&u1, sz), batch(&u2, sz));
            let frontier = Antichain::from_elem(f);

            let mut merger = ChunkBatchMerger::new(&s1, &s2, frontier.borrow());
            loop {
                let mut fuel = 1isize; // tiny → many yields, each settling
                merger.work(&s1, &s2, &mut fuel);
                if fuel > 0 { break; }
            }
            let result = merger.done();
            let chunks: &[CorgiChunk<u64, i64>] = result.as_ref().map_or(&[], |b| &b.chunks[..]);
            assert!(is_graded(chunks), "ungraded: {:?}", chunks.iter().map(Chunk::len).collect::<Vec<_>>());
            let want = reference(&u1, &u2, f);
            // The output is in `(key, val, time)` order, each triple once.
            let rows: Vec<CValue> = chunks.iter().map(|c| c.rows()).collect();
            let at: Vec<(usize, usize)> = (0..chunks.len()).flat_map(|c| (0..chunks[c].len()).map(move |i| (c, i))).collect();
            for w in at.windows(2) {
                let ((c, i), (d, j)) = (w[0], w[1]);
                assert_eq!(compare_at(&rows[c], i, &rows[d], j), Ordering::Less, "out of order\nu1={u1:?}\nu2={u2:?}\nf={f}");
            }
            // A merge that cancels to nothing reports an absent payload.
            assert_eq!(result.is_none(), want.is_empty(), "absence must track emptiness\nu1={u1:?}\nu2={u2:?}\nf={f}");
            assert_eq!(result.as_ref().map_or_else(BTreeMap::new, read_batch), want, "u1={u1:?}\nu2={u2:?}\nf={f}");
        }
    }
}

/// Merge and advance alone, on synthetic chunks, timed. Not run by default:
///
/// ```text
/// cargo test --release -p interactive --lib runtime::chunk::bench -- --ignored --nocapture --test-threads=1
/// ```
///
/// It uses only what `CorgiChunk` had before its operations moved onto the heap (`from_columns`,
/// `merge`, `advance`, `kv`, `rows`), so the same module runs against either version.
#[cfg(test)]
mod bench {
    use super::*;
    use std::time::Instant;

    type C = CorgiChunk<u64, i64>;

    /// A chunk of rows `(key, 0, time)` with their diffs, sorted and consolidated by `from_columns`.
    fn chunk(rows: &[(u64, u64, i64)]) -> C {
        let keys = CValue::i64(rows.iter().map(|r| r.0 as i64).collect());
        let vals = CValue::i64(vec![0; rows.len()]);
        let times = ColTimes::from_raw_lanes(vec![rows.iter().map(|r| r.1).collect()], rows.len());
        C::from_columns(keys, vals, times, rows.iter().map(|r| r.2).collect())
    }

    /// The least of `reps` timings of `f`, in milliseconds.
    fn best(reps: usize, mut f: impl FnMut()) -> f64 {
        (0..reps).map(|_| { let start = Instant::now(); f(); start.elapsed().as_secs_f64() * 1e3 }).fold(f64::MAX, f64::min)
    }

    /// Merge two chunks as the fueled merger drives it: until one side is spent.
    fn merge_all(a: &C, b: &C) -> usize {
        let (mut in1, mut in2, mut out) = (VecDeque::from([a.clone()]), VecDeque::from([b.clone()]), VecDeque::new());
        while !in1.is_empty() && !in2.is_empty() { C::merge(&mut in1, &mut in2, &mut out); }
        out.iter().chain(&in1).chain(&in2).map(Chunk::len).sum()
    }

    /// Two merge shapes, at two sizes: the time of a whole merge, and of a survey alone over
    /// `(key, val)` and over whole rows, by corgi's reference `survey_groups` and by the flat heap.
    ///
    /// - `ldbc`: each `(key, val)` holds one or two times on each side, as an update and its
    ///   retraction do; a quarter of the keys cancel a row.
    /// - `many`: each `(key, val)` holds 64 times on each side, interleaved.
    #[test]
    #[ignore]
    fn merge_shapes() {
        for n in [1usize << 16, 1 << 20] {
            let n = n as u64;
            let ldbc_a: Vec<_> = (0..n).flat_map(|k| std::iter::once((k, 1, 1)).chain((k % 3 == 0).then_some((k, 3, 1)))).collect();
            let ldbc_b: Vec<_> = (0..n).flat_map(|k| std::iter::once((k, 2, -1)).chain((k % 4 == 0).then_some((k, 1, -1)))).collect();
            let many_a: Vec<_> = (0..n / 64).flat_map(|k| (0..64).map(move |t| (k, 2 * t, 1))).collect();
            let many_b: Vec<_> = (0..n / 64).flat_map(|k| (0..64).map(move |t| (k, 2 * t + 1, 1))).collect();
            for (shape, a, b) in [("ldbc", ldbc_a, ldbc_b), ("many", many_a, many_b)] {
                let (a, b) = (chunk(&a), chunk(&b));
                let rows = Chunk::len(&a) + Chunk::len(&b);
                let reps = if n <= 1 << 16 { 20 } else { 5 };
                let mut out = 0;
                let merge = best(reps, || out = merge_all(&a, &b));
                let (akv, bkv, arows, brows) = (a.kv(), b.kv(), a.rows(), b.rows());
                let corgi_kv = best(reps, || { corgi::arrange::survey_groups(&akv, &bkv); });
                let corgi_rows = best(reps, || { corgi::arrange::survey_groups(&arows, &brows); });
                let flat = |x: &CValue, y: &CValue| best(reps, || {
                    let mut h = corgi::flat::heap::Heap::new();
                    let (x, y) = (corgi::flat::bridge::view(&mut h, x), corgi::flat::bridge::view(&mut h, y));
                    h.survey(&x, &y);
                });
                let (flat_kv, flat_rows) = (flat(&akv, &bkv), flat(&arows, &brows));
                println!("BENCH merge shape {shape} rows_in {rows} rows_out {out} merge_ms {merge:.2} ns_per_row {:.1} \
                    survey_ms corgi_kv {corgi_kv:.2} corgi_rows {corgi_rows:.2} flat_kv {flat_kv:.2} flat_rows {flat_rows:.2}",
                    merge * 1e6 / rows as f64);
            }
        }
    }

    /// Advance alone, when no time moves and when times do, on one input chunk and on two: the
    /// time of one call with `done`, and of one without, which withholds the last group.
    /// Each key holds four times, 10 to 13; the frontier `{5}` moves none of them and `{12}`
    /// moves two of the four.
    #[test]
    #[ignore]
    fn advance_no_change() {
        for n in [1usize << 10, 1 << 16, 1 << 20] {
            let rows: Vec<_> = (0..(n / 4) as u64).flat_map(|k| (10..14).map(move |t| (k, t, 1))).collect();
            let one = chunk(&rows);
            let (lo, hi) = rows.split_at(rows.len() / 2);
            let two = [chunk(lo), chunk(hi)];
            let reps = if n <= 1 << 16 { 50 } else { 5 };
            for frontier in [5u64, 12] {
                for (inputs, chunks) in [(1, std::slice::from_ref(&one)), (2, &two[..])] {
                    for done in [true, false] {
                        let mut out = 0;
                        let ms = best(reps, || {
                            let (mut input, mut output) = (chunks.iter().cloned().collect::<VecDeque<_>>(), VecDeque::new());
                            C::advance(&mut input, AntichainRef::new(&[frontier]), done, &mut output);
                            out = output.iter().map(Chunk::len).sum::<usize>();
                        });
                        println!("BENCH advance rows {n} frontier {frontier} inputs {inputs} done {done} rows_out {out} ms {ms:.3} ns_per_row {:.1}",
                            ms * 1e6 / n as f64);
                    }
                }
            }
        }
    }
}
