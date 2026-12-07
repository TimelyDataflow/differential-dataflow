//! `CorgiChunk`: a [`Chunk`](differential_dataflow::trace::chunk::Chunk) held as corgi columns:
//! keys, values, times as integer lanes in a [`ColTimes`] (no per-row `PointStamp`), and diffs.
//! It is a **`Chunk` but NOT `NavigableChunk`**:
//! it exposes no `Ord` key, no cursor, no sorted-trie layout — the merge/advance/settle transducers
//! drive everything through corgi, over the rows `(key, val, time)` as one corgi value, which
//! corgi orders as the chunk is ordered. Merge surveys the two chunks' rows and gathers the
//! result in one call; ingest sorts and gathers; advance joins times with the frontier in one
//! lane pass and, if that changed any time, sorts times within their groups. No step reads a time
//! a row at a time.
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
//! refill), so `gather_lanes` source indices stay valid for the whole call. The `Chunk` contract
//! permits this — "consume at least one input; the harness may re-invoke."

use std::collections::VecDeque;
use std::rc::Rc;

use timely::progress::Antichain;
use timely::progress::frontier::AntichainRef;

use differential_dataflow::difference::Semigroup;
use differential_dataflow::trace::chunk::{pack, Chunk, ChunkBatch};

use corgi::arrange::{compare_at, compare_idx, equal_idx, gather, gather_lanes, group_bounds, sort_blocks, survey_groups, GroupRun};
use corgi::Value as CValue;

use crate::runtime::col_times::{ColTime, ColTimes};

use std::cmp::Ordering;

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

/// How many of `range`'s positions, from its start, satisfy `pred`, which holds on a prefix of
/// the range: a binary search.
fn partition(range: std::ops::Range<usize>, pred: impl Fn(usize) -> bool) -> usize {
    let (mut lo, mut hi) = (range.start, range.end);
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        if pred(mid) { lo = mid + 1; } else { hi = mid; }
    }
    lo - range.start
}

/// The sum of `diffs`, or `None` when it is zero: the consolidation of one set of equal rows.
/// The sum wraps.
pub(crate) fn net<'a, R: CorgiDiff + 'a>(mut diffs: impl Iterator<Item = &'a R>) -> Option<R> {
    let mut sum = diffs.next()?.clone();
    for d in diffs { sum.add_wrapping(d); }
    (!sum.is_zero()).then_some(sum)
}

/// The rows of `(key, val, time)` as one corgi value, `Prod([keys, vals, times])`, the times a
/// `Prod` of lanes. Its structural order is the chunk's order, so one corgi call sorts, surveys or
/// gathers all three.
fn rows_of<T>(keys: &CValue, vals: &CValue, times: &ColTimes<T>) -> CValue {
    CValue::Prod(vec![keys.clone(), vals.clone(), times.value()])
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
    /// The `(key, val)` sort payload as one corgi `Prod` column (cheap `Arc` bumps).
    fn kv(&self) -> CValue { CValue::Prod(vec![self.0.keys.clone(), self.0.vals.clone()]) }
    /// The rows as one corgi value ([`rows_of`]; cheap `Arc` bumps).
    fn rows(&self) -> CValue { rows_of(&self.0.keys, &self.0.vals, &self.0.times) }
    /// A chunk of rows as [`rows_of`] makes them, with their diffs as a corgi column.
    fn from_rows(rows: CValue, diffs: CValue) -> Self {
        let mut cols = rows.into_prod("corgi chunk rows").unwrap();
        let times = ColTimes::from_value(cols.pop().unwrap(), diffs.len());
        let vals = cols.pop().unwrap();
        let keys = cols.pop().unwrap();
        Self::from_parts(keys, vals, times, diffs)
    }
    /// The chunk's columns; each is shared, so this copies nothing.
    fn parts(&self) -> (CValue, CValue, ColTimes<T>, CValue) {
        (self.0.keys.clone(), self.0.vals.clone(), self.0.times.clone(), self.0.diffs.clone())
    }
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
    /// `TARGET`-sized chunks of `rows` and their `diffs`, the output of a program.
    fn emit(rows: CValue, diffs: CValue, out: &mut VecDeque<Self>) {
        let n = diffs.len();
        if n == 0 { return; }
        if n <= TARGET {
            out.push_back(Self::from_rows(rows, diffs));
            return;
        }
        for s in (0..n).step_by(TARGET) {
            let idx: Vec<usize> = (s..(s + TARGET).min(n)).collect();
            out.push_back(Self::from_rows(gather(&rows, &idx), gather(&diffs, &idx)));
        }
    }

    /// `TARGET`-sized chunks of the rows `keep` selects, with their `diffs`.
    fn emit_rows(rows: &CValue, keep: &[usize], diffs: Vec<R>, out: &mut VecDeque<Self>) {
        if keep.len() <= TARGET {
            if !keep.is_empty() { out.push_back(Self::from_rows(gather(rows, keep), R::column(diffs))); }
            return;
        }
        for (k, d) in keep.chunks(TARGET).zip(diffs.chunks(TARGET)) {
            out.push_back(Self::from_rows(gather(rows, k), R::column(d.to_vec())));
        }
    }

    /// Concatenate a run of (globally-sorted) chunks into one combined `(rows, diffs)`, the
    /// columns a range at a time ([`concat_blocks`]).
    fn concat(chunks: &[Self]) -> (CValue, CValue) {
        debug_assert!(one_width(chunks), "concatenated chunks with times of two widths");
        let total: usize = chunks.iter().map(Self::len_).sum();
        if total == 0 {
            return (rows_of(&CValue::Unit(0), &CValue::Unit(0), &ColTimes::<T>::default()), R::column(Vec::new()));
        }
        let rows: Vec<CValue> = chunks.iter().map(|ch| ch.rows()).collect();
        let diffs: Vec<CValue> = chunks.iter().map(|ch| ch.0.diffs.clone()).collect();
        (concat_blocks(&rows), concat_blocks(&diffs))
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
    /// contract). Batched: corgi's `survey_groups` reports the interleaving of the two `(key, val)`
    /// columns as maximal ranges exclusive to one side and equal classes as their ranges on BOTH
    /// sides, so rows only one side holds are copied by range, and only the classes both sides
    /// hold — where consolidation can happen — are merged on their times. They are merged all at
    /// once: one corgi sort orders their rows by class and time, and one pass sums equal rows. The
    /// shape is walked once per level per chunk, never once per row. Rows, times included, are
    /// gathered once, by one corgi call.
    ///
    /// The survey reads `(key, val)` without times: with times it took 1.8 times as long on LDBC
    /// SF0.1 (525 against 291 ms), as nearly every row is then a class of its own. A corgi program
    /// that sorted the two chunks together took twice as long as a survey (1206 against 630 ms).
    fn merge(in1: &mut VecDeque<Self>, in2: &mut VecDeque<Self>, out: &mut VecDeque<Self>) {
        let c1 = in1.pop_front().unwrap();
        let c2 = in2.pop_front().unwrap();
        let (n1, n2) = (c1.len_(), c2.len_());
        let (t1, t2) = (c1.times(), c2.times());
        let (d1, d2) = (c1.diffs(), c2.diffs());

        let runs = survey_groups(&c1.kv(), &c2.kv());

        // Where the survivor's pushed-back suffix starts. The lesser of the two chunks' last rows is
        // the horizon: that chunk is spent, and the other's rows beyond the horizon are its suffix.
        // Rows are sorted, so the suffix is found by binary search, in `log n` comparisons.
        debug_assert_eq!(t1.width(), t2.width(), "merged chunks with times of two widths");
        let (p1, p2) = (c1.rows(), c2.rows());
        let (mut s1, mut s2) = (n1, n2);
        if compare_at(&p1, n1 - 1, &p2, n2 - 1) == Ordering::Less {
            s2 = partition(0..n2, |j| compare_at(&p2, j, &p1, n1 - 1) != Ordering::Greater);
        } else {
            s1 = partition(0..n1, |i| compare_at(&p1, i, &p2, n2 - 1) != Ordering::Greater);
        }

        // The classes both sides hold, below the suffixes. Nearly all hold one row on each side
        // (on LDBC SF0.1, 13.0 M of 13.03 M classes): an update and its retraction, say. One
        // corgi comparison of their times, pair by pair, orders each such pair. The other
        // classes' rows are sorted by class and time in one corgi sort, and summed in one pass.
        let (v1, v2) = (t1.value(), t2.value());
        let (mut pa, mut pb) = (Vec::new(), Vec::new());
        let (mut tags, mut offs, mut labels) = (Vec::new(), Vec::new(), Vec::new());
        for (class, run) in runs.iter().filter(|run| matches!(run, GroupRun::Both(..))).enumerate() {
            let GroupRun::Both(a_lo, a_hi, b_lo, b_hi) = *run else { unreachable!() };
            let (a_hi, b_hi) = (a_hi.min(s1).max(a_lo), b_hi.min(s2).max(b_lo));
            if a_hi - a_lo == 1 && b_hi - b_lo == 1 {
                pa.push(a_lo);
                pb.push(b_lo);
            } else {
                tags.resize(tags.len() + (a_hi - a_lo), 0);
                offs.extend(a_lo..a_hi);
                tags.resize(tags.len() + (b_hi - b_lo), 1);
                offs.extend(b_lo..b_hi);
                labels.resize(tags.len(), class as u64);
            }
        }
        let signs = compare_idx(&v1, &v2, &pa, &pb);
        // Each sorted class's surviving rows, in order, with their class.
        let (mut ctags, mut coffs, mut csums) = (Vec::new(), Vec::new(), Vec::new());
        if !tags.is_empty() {
            let order = gather_lanes(&[Some(&v1), Some(&v2)], &tags, &offs);
            let (perm, eq) = sort_blocks(&labels, &order);
            drop(order);
            let diff = |q: usize| if tags[q] == 0 { &d1[offs[q]] } else { &d2[offs[q]] };
            let mut q = 0;
            while q < perm.len() {
                let start = q;
                while q < perm.len() && eq[q] == eq[start] { q += 1; }
                if let Some(sum) = net(perm[start..q].iter().map(|&row| diff(row))) {
                    ctags.push(tags[perm[start]]);
                    coffs.push(offs[perm[start]]);
                    csums.push((labels[perm[start]], sum));
                }
            }
        }
        drop((tags, offs, labels, v1, v2));

        let (mut tags, mut offs) = (Vec::with_capacity(n1 + n2), Vec::with_capacity(n1 + n2));
        // Emitted chunks own this allocation. Size it by surviving rows so cancellation
        // does not leave a small result holding storage for both full inputs.
        let mut diffs: Vec<R> = Vec::new();
        let (mut class, mut next, mut pair) = (0u64, 0, 0);
        for run in runs.iter() {
            match *run {
                GroupRun::A(lo, hi) => {
                    let hi = hi.min(s1).max(lo);
                    tags.resize(tags.len() + (hi - lo), 0);
                    offs.extend(lo..hi);
                    diffs.extend_from_slice(&d1[lo..hi]);
                }
                GroupRun::B(lo, hi) => {
                    let hi = hi.min(s2).max(lo);
                    tags.resize(tags.len() + (hi - lo), 1);
                    offs.extend(lo..hi);
                    diffs.extend_from_slice(&d2[lo..hi]);
                }
                // A pair: its rows in time order, or one row with the sum of both diffs.
                GroupRun::Both(a_lo, _, b_lo, _) if pair < pa.len() && (pa[pair], pb[pair]) == (a_lo, b_lo) => {
                    match signs[pair] {
                        -1 => { tags.extend([0, 1]); offs.extend([a_lo, b_lo]); diffs.extend([d1[a_lo].clone(), d2[b_lo].clone()]); }
                        1 => { tags.extend([1, 0]); offs.extend([b_lo, a_lo]); diffs.extend([d2[b_lo].clone(), d1[a_lo].clone()]); }
                        _ => if let Some(d) = net([&d1[a_lo], &d2[b_lo]].into_iter()) { tags.push(0); offs.push(a_lo); diffs.push(d); },
                    }
                    pair += 1;
                    class += 1;
                }
                GroupRun::Both(..) => {
                    let start = next;
                    while next < csums.len() && csums[next].0 == class { next += 1; }
                    tags.extend_from_slice(&ctags[start..next]);
                    offs.extend_from_slice(&coffs[start..next]);
                    diffs.extend(csums[start..next].iter().map(|(_, d)| d.clone()));
                    class += 1;
                }
            }
        }
        drop((runs, ctags, coffs, csums, pa, pb, signs));

        let srcs = [Some(&p1), Some(&p2)];
        let n = diffs.len();
        for s in (0..n).step_by(TARGET) {
            let e = (s + TARGET).min(n);
            let part = if n <= TARGET { std::mem::take(&mut diffs) } else { diffs[s..e].to_vec() };
            out.push_back(Self::from_rows(gather_lanes(&srcs, &tags[s..e], &offs[s..e]), R::column(part)));
        }
        drop(tags);
        drop(offs);

        // Push back the survivor's unconsumed suffix (all `>` the horizon), ahead of its deque.
        if s1 < n1 {
            let idx: Vec<usize> = (s1..n1).collect();
            in1.push_front(Self::from_rows(gather(&p1, &idx), R::column(d1[s1..].to_vec())));
        }
        if s2 < n2 {
            let idx: Vec<usize> = (s2..n2).collect();
            in2.push_front(Self::from_rows(gather(&p2, &idx), R::column(d2[s2..].to_vec())));
        }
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
        let times = chunk.times();
        if times.is_empty() { return; }
        let beyond = times.beyond(frontier);
        if beyond.iter().all(|b| !b) {
            ship.push_back(chunk);
            return;
        }
        if beyond.iter().all(|b| *b) {
            let covered = times.beyond(residual.borrow());
            let fresh: Vec<usize> = (0..times.len()).filter(|&i| !covered[i]).collect();
            for i in times.minimal(&fresh) { residual.insert(times.get(i)); }
            keep.push_back(chunk);
            return;
        }
        let rows = chunk.rows();
        let (mut ki, mut si) = (Vec::new(), Vec::new());
        for (i, is_beyond) in beyond.into_iter().enumerate() {
            if is_beyond { ki.push(i); } else { si.push(i); }
        }
        if !ki.is_empty() {
            // Only kept rows the residual does not already cover can change it; timestamps are
            // built for the minimal ones among those.
            let covered = times.beyond(residual.borrow());
            let fresh: Vec<usize> = ki.iter().copied().filter(|&i| !covered[i]).collect();
            for i in times.minimal(&fresh) { residual.insert(times.get(i)); }
            keep.push_back(Self::from_rows(gather(&rows, &ki), gather(&chunk.0.diffs, &ki)));
        }
        if !si.is_empty() {
            ship.push_back(Self::from_rows(gather(&rows, &si), gather(&chunk.0.diffs, &si)));
        }
    }

    fn advance(
        input: &mut VecDeque<Self>,
        frontier: AntichainRef<T>,
        done: bool,
        out: &mut VecDeque<Self>,
    ) {
        // Concatenate the pushed-back carry with the newly-arrived chunks, then advance/consolidate
        // each *complete* `(key, val)` group; withhold the last group as the carry unless `done`.
        if input.is_empty() { return; }
        let (keys, vals, mut times, diffs) = if input.len() == 1 {
            // Merge output normally arrives as one chunk: its columns are shared, not copied.
            input.pop_front().unwrap().parts()
        } else {
            let (rows, diffs) = Self::concat(&input.drain(..).collect::<Vec<_>>());
            Self::from_rows(rows, diffs).parts()
        };
        let n = times.len();
        if n == 0 { return; }
        // When no time moves, the rows below are emitted as they are. That is correct only for
        // merge output, sorted and consolidated, which is what DD's `ChunkBatchMerger` feeds here.
        debug_assert!(n < 2 || {
            let (lo, hi): (Vec<usize>, Vec<usize>) = (0..n - 1).map(|i| (i, i + 1)).unzip();
            let rows = rows_of(&keys, &vals, &times);
            compare_idx(&rows, &rows, &lo, &hi).iter().all(|&sign| sign < 0)
        }, "advance: input rows not sorted, or equal rows not consolidated");
        debug_assert!(R::slice(&diffs).iter().all(|d| !d.is_zero()), "advance: input with a zero diff");

        // The carry is the trailing `(key, val)` group, unless `done`. Rows are sorted by
        // `(key, val)`, so its start is found by binary search, in `log n` comparisons.
        let kv = CValue::Prod(vec![keys.clone(), vals.clone()]);
        let end = if done { n } else {
            let (mut lo, mut hi) = (0, n - 1);
            while lo < hi {
                let mid = lo + (hi - lo) / 2;
                if compare_at(&kv, mid, &kv, n - 1) == Ordering::Equal { hi = mid; } else { lo = mid + 1; }
            }
            lo
        };
        // Giant-key case: a single group spanning the whole buffer → no group provably complete.
        if end == 0 {
            input.push_front(Self::from_parts(keys, vals, times, diffs));
            return;
        }

        // Times of the complete rows advance in one lane-wise pass: advancing by a frontier is the
        // join with the meet of its elements, a max with one constant per lane. The carry keeps its
        // times, so it stays sorted.
        let changed = times.advance_by(frontier, end);
        let rows = rows_of(&keys, &vals, &times);
        drop((keys, vals));
        if end < n {
            let idx: Vec<usize> = (end..n).collect();
            input.push_front(Self::from_rows(gather(&rows, &idx), gather(&diffs, &idx)));
        }

        // The input is merge output, sorted and consolidated. When no time changed, the complete
        // rows are already the output. Otherwise advancing can reorder a group's times and make
        // them equal, so the rows are sorted by time within their groups, in one corgi sort whose
        // labels are the groups, and equal times sum. The carry is a block of its own, sorted last
        // and not read. Surviving rows are gathered, keys, values and times together.
        if !changed {
            if end == n { Self::emit(rows, diffs, out); }
            else {
                let idx: Vec<usize> = (0..end).collect();
                Self::emit(gather(&rows, &idx), gather(&diffs, &idx), out);
            }
            return;
        }
        let bounds = group_bounds(&kv);
        drop(kv);
        let mut labels = Vec::with_capacity(n);
        for (group, &g_end) in bounds.iter().enumerate() { labels.resize(g_end, group as u64); }
        let words = time_words(&times);
        let order = if words.is_empty() { CValue::Unit(n) } else { CValue::Prod(words) };
        let (perm, runs) = sort_blocks(&labels, &order);
        drop((labels, order));
        let (keep, sums) = consolidate_runs(&perm[..end], &runs[..end], R::slice(&diffs));
        drop((perm, runs, diffs));
        Self::emit_rows(&rows, &keep, sums, out);
    }

    /// Maximal packing via the harness [`pack`]: coalesce by concatenating columns (`gather_lanes`),
    /// split with `gather`, seal as a no-op (corgi chunks are never paged here).
    fn settle(input: &mut VecDeque<Self>, done: bool, out: &mut VecDeque<Self>) {
        pack(
            input,
            done,
            out,
            |run| {
                let (rows, diffs) = Self::concat(&run);
                Self::from_rows(rows, diffs)
            },
            |chunk, m| {
                let rows = chunk.rows();
                let n = chunk.len_();
                let left: Vec<usize> = (0..m).collect();
                let right: Vec<usize> = (m..n).collect();
                let l = Self::from_rows(gather(&rows, &left), gather(&chunk.0.diffs, &left));
                let r = Self::from_rows(gather(&rows, &right), gather(&chunk.0.diffs, &right));
                (l, r)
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

/// Sort the rows `(key, val, time)` and consolidate equal rows (summing diffs, dropping zeros)
/// into one chunk.
///
/// One corgi `sort_blocks` (discrimination sort) orders `(key, val)` and the times, packed as
/// [`time_words`], and numbers the runs of equal rows. Consolidation is then one pass over the runs
/// that sums each run's diffs, with no comparisons. The rows, times included, are gathered once,
/// after consolidation, from the surviving source rows.
///
/// This is not a corgi program: on 2^16 rows, a program that sorted with
/// `sort_by` and summed with `cut` and `fold_add` took 4.4 ms on rows holding strings, against
/// 2.6 ms here, its sort alone 3.3 ms; on rows of integers it took 0.9 to 1.2 ms against 1.2 ms.
fn sort_consolidate<T: ColTime, R: CorgiDiff>(keys: CValue, vals: CValue, times: ColTimes<T>, diffs: Vec<R>) -> CorgiChunk<T, R> {
    let mut fields = vec![keys.clone(), vals.clone()];
    fields.extend(time_words(&times));
    let sortable = CValue::Prod(fields);
    let (perm, labels) = sort_blocks(&[], &sortable);
    drop(sortable);
    let (keep, sums) = consolidate_runs(&perm, &labels, &diffs);
    drop((perm, labels, diffs));
    let rows = rows_of(&keys, &vals, &times);
    drop((keys, vals, times));
    CorgiChunk::from_rows(gather(&rows, &keep), R::column(sums))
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
    /// ingest — no transcode): one corgi program sorts the rows `(key, val, time)` and sums the
    /// diffs of equal rows.
    pub fn from_columns(keys: CValue, vals: CValue, times: ColTimes<T>, diffs: Vec<R>) -> Self {
        // An integer value is held as `i64`s, as an integer key is, so that readers may borrow it
        // whichever chunk of the arrangement it is in.
        let vals = hold_wide(vals);
        let chunk = if times.is_empty() {
            Self::from_parts(keys, vals, times, R::column(diffs))
        } else {
            sort_consolidate(keys, vals, times, diffs)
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
    /// Consolidate the accumulated blocks into one graded chunk (concat columns, then sort+consolidate).
    fn flush(&mut self) {
        if self.rows == 0 {
            return;
        }
        let keys = present_key(concat_blocks(&self.k_blocks));
        let vals = concat_blocks(&self.v_blocks);
        // Every block is from one scope, and has its width.
        debug_assert!(self.t_blocks.windows(2).all(|pair| pair[0].width() == pair[1].width()), "blocks with times of two widths");
        let times = ColTimes::from_value(concat_blocks(&self.t_blocks.iter().map(ColTimes::value).collect::<Vec<_>>()), self.rows);
        self.k_blocks.clear();
        self.v_blocks.clear();
        self.t_blocks.clear();
        self.rows = 0;
        let diffs = std::mem::take(&mut self.diffs);
        let chunk = CorgiChunk::from_columns(keys, vals, times, diffs);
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
        if c.times.is_empty() {
            return;
        }
        self.k_blocks.push(std::mem::replace(&mut c.keys, CValue::Unit(0)));
        self.v_blocks.push(std::mem::replace(&mut c.vals, CValue::Unit(0)));
        self.rows += c.times.len();
        self.t_blocks.push(std::mem::take(&mut c.times));
        if self.diffs.is_empty() {
            // The first block can donate its owned diffs. Return our empty
            // buffer to the sender; later blocks append to the donated one.
            std::mem::swap(&mut self.diffs, &mut c.diffs);
        } else {
            self.diffs.append(&mut c.diffs);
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
    use corgi::arrange::compare_at;
    use differential_dataflow::trace::chunk::{ChunkBatchMerger, is_graded};
        use differential_dataflow::trace::implementations::spine_fueled::Merger;
    use std::collections::BTreeMap;

    fn xorshift(s: &mut u64) -> u64 { *s ^= *s << 13; *s ^= *s >> 7; *s ^= *s << 17; *s }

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
                let (mut keys, mut times) = (Vec::new(), Vec::new());
                for row in 0..64 {
                    let key = xorshift(&mut seed) % 8;
                    let time = crate::ir::Time::new((0..(block + row) % 4)
                        .map(|_| xorshift(&mut seed) % 3).collect());
                    let diff = (xorshift(&mut seed) % 5) as i64 - 2;
                    keys.push(key);
                    times.push(time.clone());
                    source.diffs.push(diff);
                    *expected.entry((key, time)).or_insert(0i64) += diff;
                }
                source.keys = ints(keys);
                source.times = times.into_iter().collect();
                source.vals = CValue::Unit(64);
                let donated = source.diffs.as_ptr();
                builder.push_into(&mut source);
                if block == 0 { assert_eq!(builder.diffs.as_ptr(), donated); }
                assert!(source.times.is_empty() && source.diffs.is_empty());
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
