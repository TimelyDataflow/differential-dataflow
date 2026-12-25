//! `CorgiChunk` holds keys, values, times and diffs as shared Corgi frames.
//! It is a **`Chunk` but NOT `NavigableChunk`**:
//! it exposes no `Ord` key, no cursor, no sorted-trie layout — the merge/advance/settle transducers
//! drive everything through the structural order and gather primitives on [`corgi::Heap`].
//! A cursor-less `Chunk` suffices because the tactics consume the columns in bulk.
//!
//! This is a faithful port of the reference [`VecChunk`](differential_dataflow::trace::chunk::vec):
//! same resumable merge→advance→settle pipeline and grade-at-yield invariant, with the flat
//! `Rc<Vec<row>>` swapped for corgi columns. Adopting the `Chunk` framework gives us the fueled,
//! graded `ChunkBatchMerger` for free.
//!
//! Chunks compare rows `(arrangement key, value, time)` in corgi structural order (see
//! [`Indexed`]), which on times is their `Ord`. Every chunk of an arrangement holds times of one
//! width, its scope's. This puts each identifier's rows
//! together, with distinct keys under the same hash in separate runs.
//!
//! Sorting and surveying use the same structural order, so a chunk merges in the order it was sorted.
//!
//! Simplification vs `VecChunk`: `merge` processes only the two front chunks per call (no mid-merge
//! refill), so gather source indices stay valid for the whole call. The `Chunk` contract
//! permits this — "consume at least one input; the harness may re-invoke."

#[cfg(test)]
use std::borrow::Cow;
use std::collections::VecDeque;
use std::rc::Rc;

use timely::progress::Antichain;
use timely::progress::frontier::AntichainRef;

use differential_dataflow::trace::chunk::{pack_by_weight, Chunk, ChunkBatch};

use corgi::{Handle, Heap, IntLane, Lens, OffsRef, Shape, Root, publish};
use super::search::{endpoints, hash_offsets};
use super::{container::{concat, CorgiContainer}, diffs::{Diffs, Extras, Segments, consolidate_runs}};

#[cfg(test)]
use crate::ir::Diff;
use crate::ir::Time;
use crate::runtime::times::{self, Times};

use std::mem::size_of_val;

/// Row limit for merge and advance output before settling.
/// Larger than `VecChunk`'s 8192 to amortize corgi's per-chunk columnar set-up (each chunk
/// boundary costs a `gather` materialization). Swept at 1M nodes with `INGEST` at 2^24: 2^18 to
/// 2^20 takes ast's initial epoch 6.98 to 5.46 s and kcore's 4.27 to 3.05 with churn epochs flat;
/// 2^22 is within noise of that; 2^24 costs a merge-heavy churn epoch 11% (ast 2.42 -> 2.69 s).
const ROW_LIMIT: usize = 1 << 20;

/// Work units per settled chunk. At 40 bytes per unit this targets about 40 MiB.
const SETTLE_TARGET: usize = 1 << 20;

/// How many rows the chunker accumulates before sorting them into one chunk: the ingest bundle.
/// A separate knob from `ROW_LIMIT`, since a radix sort of a big bundle is cheaper than merging its
/// pieces while the merger's granularity is `ROW_LIMIT`'s to set. On its own, 2^18 to 2^22 at 1M
/// nodes takes kcore's initial epoch 4.27 to 3.42 s and scc's 22.99 to 22.16 with churn flat;
/// 2^24 sorts the whole of a large epoch's input at once.
const INGEST: usize = 1 << 24;

/// Update columns with one signed `i64` identifier per row. The same row
/// index selects the identifier, declared key, value, time and diff.
///
/// Use `ids()` to find candidates and `keys()` to read the declared keys.
/// The key's shape determines both the identifier and the arrangement key
/// that `presented()` supplies to corgi for comparison.
///
/// | Declared key | `ids()` | `ids_are_hashes()` | Arrangement key |
/// | --- | --- | --- | --- |
/// | Integer, possibly wrapped in singleton products | Integer itself | false | Declared key |
/// | Any other shape | Routing hash | true | `(hash, declared key)` |
///
/// For a fixed integer key shape, equal identifiers imply equal keys.
/// For hashed keys, compare the declared keys to distinguish collisions.
/// Identifiers are always available. An absent hash lane never means
/// that a caller needs to compute hashes.
///
/// Preparing identifiers preserves row order and multiplicity. A half-join
/// run can contain repeats in any order. Only [`CorgiChunk`] promises sorted
/// identifiers and consolidated updates.
#[cfg_attr(test, derive(Clone))]
pub struct Indexed {
    columns: CorgiContainer,
    hashes: Option<Vec<u64>>,
}

impl Indexed {
    /// Prepare identifiers for exactly these resident rows, in their current order.
    pub(crate) fn new(keys: Root, vals: Root, times: Times, diffs: Diffs) -> Self {
        Self::from_key(Key::admit(keys), vals, times, diffs)
    }

    /// Reuse identifiers already permuted along with the keys by a corgi operation.
    pub(super) fn from_key(keys: Key, vals: Root, times: Times, diffs: Diffs) -> Self {
        let Key { data: keys, hashes } = keys;
        debug_assert_eq!(keys.len(), times.len());
        debug_assert_eq!(vals.len(), times.len());
        debug_assert_eq!(diffs.len(), times.len());
        debug_assert!(hashes.as_ref().is_none_or(|ids| ids.len() == times.len()));
        Self { columns: CorgiContainer { keys, vals, times, diffs }, hashes }
    }

    /// Borrow the full arrangement key into the heap for sorting or comparison.
    pub(super) fn presented<'h>(&'h self, h: &mut Heap<'h>) -> Handle {
        present(h, self.keys(), self.hashes.as_deref())
    }

    /// Rows `(arrangement key, value, time)`, in the order chunks hold them.
    fn rows<'h>(&'h self, h: &mut Heap<'h>) -> Handle {
        let k = self.presented(h);
        let v = self.vals().import(h);
        let t = self.times().frame().import(h);
        h.prod([k, v, t])
    }

    /// Identifiers in row order. A resident hash is an offset from i64::MIN.
    /// Integer keys lend their original offsets, including singleton products.
    pub(crate) fn ids(&self) -> IntLane<'_> {
        match &self.hashes {
            Some(hashes) => hash_lane(hashes),
            None if self.times().is_empty() => IntLane { base: 0, offs: OffsRef::U0(&[]) },
            None => self.keys().root().int_reader().lane(),
        }
    }

    /// Whether matching identifiers require a key comparison for collisions.
    /// An admitted non-integer column has a hash lane even with zero rows.
    /// The default empty chunk bypasses admission and has no hash lane.
    pub(crate) fn ids_are_hashes(&self) -> bool { self.hashes.is_some() }

    /// The declared key column, with its original shape and no hash prefix.
    pub(crate) fn keys(&self) -> &Root { &self.columns.keys }
    pub(crate) fn vals(&self) -> &Root { &self.columns.vals }
    pub fn times(&self) -> &Times { &self.columns.times }
    pub(crate) fn diff_column(&self) -> &Root { self.columns.diffs.frame() }
    /// The chunk's grade. Published Corgi frames already have a byte image, so reading its length
    /// borrows it.
    fn weight(&self) -> usize {
        let rows = self.times().len();
        let bytes = self.columns.frames().map(|frame| frame.encoded().unwrap().len()).iter().sum::<usize>();
        weigh(rows, bytes + rows * usize::from(self.hashes.is_some()) * size_of::<u64>())
    }
    pub(crate) fn diff_reader(&self) -> corgi::IntReader<'_> { self.columns.diffs.reader() }
    #[cfg(test)]
    pub(crate) fn diffs(&self) -> Cow<'_, [Diff]> { self.columns.diffs.ints() }

    /// Share the frames, and leave any routing hashes behind. Row positions are unchanged.
    pub(crate) fn container(&self) -> CorgiContainer { self.columns.clone() }
}

#[cfg(feature = "experimental-pager")]
mod pager;
#[cfg(feature = "experimental-pager")]
pub use pager::Pinned;

/// Keep the information needed to plan a read alongside the resident data.
struct Entry {
    rows: usize,
    bounds: Option<(i64, i64)>,
    #[cfg(not(feature = "experimental-pager"))]
    data: Indexed,
    #[cfg(feature = "experimental-pager")]
    data: pager::Page,
}

/// Charge at least one unit per update, or one per 40 bytes of column data.
/// Forty bytes covers two integers, a time, a diff and a routing identifier.
fn weigh(rows: usize, bytes: usize) -> usize {
    if rows == 0 { 0 } else { rows.max(bytes.div_ceil(40)) }
}

/// Bounds for the corresponding field across a proposed concatenation.
/// For a list the range is zero through the total number of children.
#[derive(Default)]
struct FieldSize {
    rows: usize,
    lo: i64,
    hi: i64,
}

/// Only needed when two or more pieces could fit. Walk the same shapes in
/// preorder for each piece, accumulating one set of bounds per field. No
/// payload scan or gather is required to reject a combination.
#[derive(Default)]
struct RunSize {
    fields: Vec<FieldSize>,
    rows: usize,
}

impl RunSize {
    fn extend(&mut self, chunk: &CorgiChunk) -> usize {
        let data = chunk.full();
        self.rows += chunk.len_();
        let mut next = 0;
        let mut bytes = self.rows * usize::from(data.ids_are_hashes()) * size_of::<u64>();
        for root in data.columns.frames() {
            let field = root.root();
            bytes = bytes.saturating_add(16).saturating_add(self.field(field, &field.shape(), &mut next));
        }
        weigh(self.rows, bytes)
    }

    fn field(&mut self, field: corgi::Field, shape: &Shape, next: &mut usize) -> usize {
        if *next == self.fields.len() { self.fields.push(FieldSize::default()); }
        let size = &mut self.fields[*next];
        *next += 1;
        let n = field.len();
        if let Shape::Int = shape {
            if n != 0 {
                // Bound the values by the base and the full range of the
                // stored offsets. In particular a constant has range zero.
                let lane = field.int_reader().lane();
                let bits = corgi::with_offsets!(lane, |xs| 8 * size_of_val(&xs[0]));
                let hi = lane.base.saturating_add_unsigned(((1u128 << bits) - 1) as u64);
                if size.rows == 0 {
                    size.lo = lane.base;
                    size.hi = hi;
                } else {
                    size.lo = size.lo.min(lane.base);
                    size.hi = size.hi.max(hi);
                }
            }
        } else if let Shape::List(_) = shape {
            size.hi = size.hi.saturating_add(field.child(0).unwrap().len() as i64);
        }
        size.rows = size.rows.saturating_add(n);
        let width = match shape {
            Shape::Int | Shape::List(_) => match size.hi.abs_diff(size.lo) {
                0 => 0, 1..=255 => 1, 256..=65_535 => 2, 65_536..=4_294_967_295 => 4, _ => 8,
            },
            Shape::Float => 8,
            Shape::Sum(_) => 1,
            Shape::Unit | Shape::Prod(_) => 0,
            Shape::Opaque(_) => unreachable!("concrete frame"),
        };
        // CORGIAR2 has at most four header words per node. Three suffice
        // for nodes with payload, leaving a word for their alignment.
        let mut bytes = size.rows.saturating_mul(width).saturating_add(32);
        match shape {
            Shape::List(child) => bytes = bytes.saturating_add(self.field(field.child(0).unwrap(), child, next)),
            Shape::Prod(children) | Shape::Sum(children) => {
                for (i, child) in children.iter().enumerate() {
                    bytes = bytes.saturating_add(self.field(field.child(i).unwrap(), child, next));
                }
            }
            _ => {}
        }
        bytes
    }
}

/// Immutable updates sorted by (arrangement key, value, time), with equal
/// triples consolidated. The identifiers described by [`Indexed`] are
/// nondecreasing. Within a hash collision the declared key breaks ties.
/// Cloning a chunk increments the descriptor's `Rc` count without pinning it.
pub struct CorgiChunk {
    entry: Rc<Entry>,
    // Work reserved when packing this handle, independent of other batches sharing the entry.
    // It preserves earlier grading decisions. A pager must account for resident allocations separately.
    weight: usize,
}

impl Clone for CorgiChunk {
    fn clone(&self) -> Self { Self { entry: Rc::clone(&self.entry), weight: self.weight } }
}

impl Default for CorgiChunk {
    fn default() -> Self {
        Self::from_indexed(Indexed { columns: CorgiContainer::default(), hashes: None })
    }
}

/// An open read. Row positions into these columns remain valid for this pin's
/// lifetime. A subsequent keyed read may return a different subset.
#[must_use]
#[cfg(not(feature = "experimental-pager"))]
pub struct Pinned(Rc<Entry>);

#[cfg(not(feature = "experimental-pager"))]
impl std::ops::Deref for Pinned {
    type Target = Indexed;
    fn deref(&self) -> &Self::Target { &self.0.data }
}

impl CorgiChunk {
    fn from_indexed(data: Indexed) -> Self {
        let rows = data.times().len();
        let bounds = (rows != 0).then(|| endpoints(data.ids()));
        let weight = data.weight();
        #[cfg(feature = "experimental-pager")]
        let data = pager::Page::new(data);
        Self { entry: Rc::new(Entry { rows, bounds, data }), weight }
    }

    /// Inclusive signed identifier bounds. Only an empty chunk has no bounds.
    pub fn bounds(&self) -> Option<(i64, i64)> { self.entry.bounds }

    /// With no restriction (`None`), pin the whole chunk, even if empty.
    /// With `Some(ids)`, the identifiers must be sorted. The read covers
    /// every update for those identifiers and may include extra rows.
    /// A return value of `None` proves a miss. `Some(&[])` always misses.
    pub fn pin(&self, id_restriction: Option<&[i64]>) -> Option<Pinned> {
        if let Some(ids) = id_restriction {
            debug_assert!(ids.is_sorted());
            let overlaps = self.bounds().is_some_and(|(lo, hi)| {
                ids.get(ids.partition_point(|&id| id < lo)).is_some_and(|&id| id <= hi)
            });
            if !overlaps { return None; }
        }
        #[cfg(feature = "experimental-pager")]
        return Some(pager::full(&self.entry));
        #[cfg(not(feature = "experimental-pager"))]
        Some(Pinned(Rc::clone(&self.entry)))
    }

    fn full(&self) -> Pinned { self.pin(None).unwrap() }

    /// A chunk of rows already sorted and consolidated.
    fn from_rows(h: &mut Heap, rows: Handle, diffs: Diffs) -> Self {
        let [k, v, t] = [0, 1, 2].map(|field| h.field_of(&rows, field));
        h.release(rows);
        let keys = Key::split(h, k);
        let vals = publish(h, v).unwrap();
        let times = Times::publish(h, t);
        Self::from_indexed(Indexed::from_key(keys, vals, times, diffs))
    }
}

/// A read of one inclusive identifier range across batches.
/// The initial pins include every distinct identifier present in the range,
/// but may omit some updates for `end`.
pub(super) struct Scan<'a> {
    /// Inclusive upper bound from [`CorgiChunk::read_end`].
    pub end: i64,
    /// Pinned chunks may also contain rows outside the range.
    pub pins: Vec<Pinned>,
    /// Later chunks in each batch that also contain `end`.
    continuations: Vec<&'a [CorgiChunk]>,
}

impl Scan<'_> {
    /// Ensure the pins cover all updates for the sorted `ids` in this range.
    /// Append pins only if the last requested identifier is `end`.
    pub(super) fn complete(&mut self, ids: &[i64]) {
        if ids.last() == Some(&self.end) {
            for chunk in self.continuations.drain(..).flatten() {
                self.pins.extend(chunk.pin(Some(&[self.end])));
            }
        }
    }
}

impl CorgiChunk {
    /// Split into chunks of at most `size` rows in order. Copy stored identifiers
    /// so that even deliberately forged hash collisions survive the split.
    #[cfg(test)]
    pub(super) fn test_parts(&self, size: usize) -> ChunkBatch<Self> {
        let read = self.full();
        let mut h = Heap::new();
        let rows = read.rows(&mut h);
        let diffs = read.diff_column().import(&mut h);
        let chunks = (0..self.len_()).step_by(size)
            .map(|start| Self::span(&mut h, &rows, &diffs, start..self.len_().min(start + size))).collect();
        ChunkBatch::new(chunks)
    }

    /// Return the suffix after skipping chunks whose maximum identifier is below `lo`.
    fn from_id(chunks: &[Self], lo: i64) -> &[Self] {
        // Batch chunks are nonempty, so each has bounds. Keep equality because
        // updates for `lo` can occur on both sides of a chunk boundary.
        &chunks[chunks.partition_point(|ch| ch.bounds().unwrap().1 < lo)..]
    }

    /// Choose the inclusive end of a read from `lo` using only chunk headers.
    /// Each batch can contribute one chunk plus continuations of the final identifier.
    /// In each batch, find the first chunk whose maximum identifier is at least `lo`.
    /// If another chunk follows, use that maximum as a candidate.
    /// Return the smallest candidate, or `i64::MAX` if there are none.
    pub(super) fn read_end<'a>(batches: impl IntoIterator<Item = &'a Rc<ChunkBatch<Self>>>, lo: i64) -> i64 {
        let mut end = i64::MAX;
        for batch in batches {
            let chunks = Self::from_id(&batch.chunks, lo);
            // The last chunk imposes no limit because there is no next chunk to open.
            if chunks.len() > 1 {
                end = end.min(chunks[0].bounds().unwrap().1);
            }
        }
        end
    }

    /// Pin the first chunk in each batch whose bounds overlap `lo..=end`,
    /// where [`Self::read_end`] determines `end`. [`Scan::complete`] adds any
    /// remaining pins for that identifier.
    pub(super) fn scan(batches: &[Rc<ChunkBatch<Self>>], lo: i64) -> Scan<'_> {
        let end = Self::read_end(batches, lo);
        let mut pins = Vec::new();
        let mut continuations = Vec::new();
        for batch in batches {
            let chunks = Self::from_id(&batch.chunks, lo);
            let Some((first, rest)) = chunks.split_first() else { continue };
            if first.bounds().unwrap().0 > end { continue; }
            pins.push(first.full());
            let n = rest.partition_point(|ch| ch.bounds().unwrap().0 <= end);
            if n > 0 { continuations.push(&rest[..n]); }
        }
        Scan { end, pins, continuations }
    }

    /// Pin all updates for the sorted `ids` across batches, including shared endpoints.
    /// Pins may include other identifiers. They follow batch and chunk order
    /// so callers can refer to rows by pin index and row offset.
    pub(super) fn pin_batches(batches: &[Rc<ChunkBatch<Self>>], ids: &[i64]) -> Vec<Pinned> {
        debug_assert!(ids.is_sorted());
        let mut pins = Vec::new();
        for batch in batches {
            let mut chunks = &batch.chunks[..];
            let mut wanted = ids;
            while let Some(&first) = wanted.first() {
                let Some((ch, tail)) = Self::from_id(chunks, first).split_first() else { break };
                let (lo, hi) = ch.bounds().unwrap();
                wanted = &wanted[wanted.partition_point(|&id| id < lo)..];
                let end = wanted.partition_point(|&id| id <= hi);
                if end != 0 {
                    #[cfg(feature = "experimental-pager")]
                    pager::selected(&ch.entry, &wanted[..end], &mut pins);
                    #[cfg(not(feature = "experimental-pager"))]
                    pins.extend(ch.pin(Some(&wanted[..end])));
                }
                chunks = tail;
            }
        }
        pins
    }

    /// Copy a range of sorted rows into a chunk.
    fn span(h: &mut Heap, rows: &Handle, diffs: &Handle, range: std::ops::Range<usize>) -> Self {
        let part = h.gather_spans(&[rows], &[0], &[range.start], Lens::All(range.len()));
        let diffs = Diffs::span(h, diffs, range);
        Self::from_rows(h, part, diffs)
    }

    /// Gather consolidated rows in order into chunks of at most `ROW_LIMIT`, beside their diffs.
    fn emit(h: &mut Heap, sources: &[&Handle], tags: &[usize], offs: &[usize], diffs: Handle, out: &mut VecDeque<Self>) {
        let n = offs.len();
        if n <= ROW_LIMIT {
            if n > 0 {
                let rows = h.gather(sources, tags, offs);
                let diffs = Diffs::from_frame(publish(h, diffs).unwrap());
                out.push_back(Self::from_rows(h, rows, diffs));
            }
            return;
        }
        for start in (0..n).step_by(ROW_LIMIT) {
            let end = (start + ROW_LIMIT).min(n);
            let rows = h.gather(sources, &tags[start..end], &offs[start..end]);
            let part = Diffs::span(h, &diffs, start..end);
            out.push_back(Self::from_rows(h, rows, part));
        }
        h.release(diffs);
    }

    /// Concatenate a sorted chain one contiguous span per column per chunk.
    /// A single chunk is borrowed.
    fn concat<'h>(h: &mut Heap<'h>, chunks: &'h [Pinned]) -> [Handle; 2] {
        let rows = chunks.iter().map(|ch| ch.rows(h)).collect();
        let diffs = chunks.iter().map(|ch| ch.diff_column().import(h)).collect();
        concat(h, [rows, diffs])
    }

    /// Prepend smaller pieces of an oversized chunk to the work queue in row order.
    fn split_into(self, queue: &mut VecDeque<Self>) {
        // We have a whole-chunk estimate, so we cannot cheaply size a prefix to fit the carry.
        // Cut every piece from the same source. Repeatedly copying the
        // suffix of a large ingest bundle would be quadratic. Spread
        // wide rows evenly by estimated size, then reweigh each piece
        // in the packing loop in case payloads are skewed.
        let n = self.len_();
        let step = if self.weight() == n {
            Self::TARGET
        } else {
            n.div_ceil(self.weight().div_ceil(Self::TARGET))
        };
        let mut h = Heap::new();
        let chunk = self.full();
        let rows = chunk.rows(&mut h);
        let diffs = chunk.diff_column().import(&mut h);
        for start in (0..n).step_by(step).rev() {
            queue.push_front(Self::span(&mut h, &rows, &diffs, start..(start + step).min(n)));
        }
    }

    /// Reserve space for widening before packing. The packer then sees
    /// the same cuts, including across a yield. A rejected pair stays apart
    /// even if each piece on its own compresses to a constant.
    fn reserve_growth(input: &mut VecDeque<Self>) {
        let mut pending = std::mem::take(input);
        let mut run = RunSize::default();
        let mut reserved = 0;
        while let Some(mut chunk) = pending.pop_front() {
            if chunk.weight > Self::TARGET && chunk.len() > 1 {
                chunk.split_into(&mut pending);
                continue;
            }
            if reserved != 0 && chunk.weight <= Self::TARGET - reserved {
                // Defer looking at even the first piece until it has a candidate neighbor.
                if run.rows == 0 { run.extend(input.back().unwrap()); }
                let needed = run.extend(&chunk);
                if needed <= Self::TARGET {
                    chunk.weight = chunk.weight.max(needed.saturating_sub(reserved));
                    reserved += chunk.weight;
                    input.push_back(chunk);
                    continue;
                }
                // Record the cut on the preceding run, leaving the new
                // piece its original weight for planning the next run.
                input.back_mut().unwrap().weight += Self::TARGET - reserved - chunk.weight + 1;
            }
            run = RunSize::default();
            reserved = chunk.weight.min(Self::TARGET);
            input.push_back(chunk);
        }
    }

    fn len_(&self) -> usize { self.entry.rows }
}

impl Chunk for CorgiChunk {
    type Time = Time;
    const TARGET: usize = SETTLE_TARGET;

    fn len(&self) -> usize { self.entry.rows }

    fn weight(&self) -> usize { self.weight }

    /// Merge of the two front chunks through their shared horizon, FULLY consolidating equal
    /// `(key, val, time)` triples and pushing back the survivor's suffix (the fueled-merger
    /// contract). Batched: [`corgi::Heap::survey`] reports the interleaving of the two columns of
    /// triples as pairs of counts, for maximal runs exclusive to one side and for the triples on
    /// BOTH sides, where consolidation can happen. The shape is walked once per level per chunk, never once per row.
    fn merge(in1: &mut VecDeque<Self>, in2: &mut VecDeque<Self>, out: &mut VecDeque<Self>) {
        let c1 = in1.pop_front().unwrap().full();
        let c2 = in2.pop_front().unwrap().full();
        let mut h = Heap::new();
        let (rows1, rows2) = (c1.rows(&mut h), c2.rows(&mut h));
        let (n1, n2) = (c1.times().len(), c2.times().len());
        let d1 = c1.diff_column().import(&mut h);
        let d2 = c2.diff_column().import(&mut h);

        let (left, right) = h.survey(&rows1, &rows2);
        let (mut tags, mut offs) = (Vec::with_capacity(n1 + n2), Vec::with_capacity(n1 + n2));
        let mut extras = Extras::default();
        // Stop as soon as either input is spent: its last triple is the shared horizon. This
        // leaves a final exclusive run on the survivor for the next merge.
        let (mut p1, mut p2) = (0, 0);
        for (x, y) in left.into_iter().zip(right) {
            if p1 == n1 || p2 == n2 { break; }
            if x != 0 && y != 0 {
                // A chunk holds a triple once.
                debug_assert_eq!((x, y), (1, 1));
                extras.push(tags.len(), (1, p2));
                tags.push(0);
                offs.push(p1);
            } else {
                let (side, lo, n) = if y == 0 { (0, p1, x) } else { (1, p2, y) };
                if n == 1 {
                    tags.push(side);
                    offs.push(lo);
                } else {
                    tags.resize(tags.len() + n, side);
                    offs.extend(lo..lo + n);
                }
            }
            (p1, p2) = (p1 + x, p2 + y);
        }

        // Drop a candidate triple only if every component of its sum is zero.
        let (kept, sums) = extras.sum_nonzero(&mut h, &[&d1, &d2], &tags, &offs);
        drop(extras);
        if let Some(kept) = kept {
            (tags, offs) = kept.iter().map(|&i| (tags[i], offs[i])).unzip();
        }
        Self::emit(&mut h, &[&rows1, &rows2], &tags, &offs, sums, out);
        drop(tags);
        drop(offs);

        // Push back the survivor's unconsumed suffix (all `>` the horizon), ahead of its deque.
        if p1 < n1 { in1.push_front(Self::span(&mut h, &rows1, &d1, p1..n1)); }
        if p2 < n2 { in2.push_front(Self::span(&mut h, &rows2, &d2, p2..n2)); }
    }

    fn extract(
        input: &mut VecDeque<Self>,
        frontier: AntichainRef<Time>,
        residual: &mut Antichain<Time>,
        keep: &mut VecDeque<Self>,
        ship: &mut VecDeque<Self>,
    ) {
        // Move whole chunks; only a split needs to gather its two payload pieces.
        let Some(chunk) = input.pop_front() else { return };
        let read = chunk.full();
        let beyond = read.times().beyond(frontier);
        let (kept, shipped): (Vec<usize>, Vec<usize>) = (0..beyond.len()).partition(|&i| beyond[i]);
        if !kept.is_empty() { read.times().extend_frontier(&kept, residual); }
        for (selected, side) in [(kept, keep), (shipped, ship)] {
            if selected.is_empty() { continue; }
            if selected.len() == beyond.len() { side.push_back(chunk.clone()); continue; }
            let mut h = Heap::new();
            let rows = read.rows(&mut h);
            let part = h.gather_rows(&rows, &selected);
            let diffs = read.diff_column().import(&mut h);
            let diffs = Diffs::gather(&mut h, &diffs, &selected);
            side.push_back(Self::from_rows(&mut h, part, diffs));
        }
    }

    fn advance(
        input: &mut VecDeque<Self>,
        frontier: AntichainRef<Time>,
        done: bool,
        out: &mut VecDeque<Self>,
    ) {
        // Advancing joins every time with the frontier's meet. Chunks the join leaves alone move
        // as they are, until one it changes: a later update stays later, and distinct, because an
        // unchanged time is at or past the meet in every coordinate.
        let meet = times::meet(frontier);
        while input.front().is_some_and(|chunk| meet.as_ref().is_none_or(|meet| chunk.full().times().at_least(meet))) {
            out.extend(input.pop_front());
        }
        // Concatenate the pushed-back carry with the newly-arrived chunks, then advance/consolidate
        // each *complete* `(key, val)` group; withhold the last group as the carry unless `done`.
        let chunks: Vec<_> = input.iter().map(Self::full).collect();
        let mut h = Heap::new();
        let n = chunks.iter().map(|ch| ch.times().len()).sum();
        if n == 0 { input.clear(); return; }
        let [rows, diffs] = Self::concat(&mut h, &chunks);
        let [k, v, times] = [0, 1, 2].map(|field| h.field_of(&rows, field));
        let kv = h.prod([k, v]);

        // Flat finds group boundaries in one scan of adjacent pairs.
        let bounds = h.group_bounds(&kv); // exclusive group ends, ascending, `bounds.last() == n`

        // Giant-key case: a single group spanning the whole buffer → no group provably complete.
        // A lone chunk returns to the input as it is, with its original grade.
        if !done && bounds.len() == 1 && chunks.len() == 1 { return; }
        input.clear();

        // Withhold the trailing group as the carry unless `done` (its start = the 2nd-to-last end).
        let end = if done { n } else { bounds.iter().rev().nth(1).copied().unwrap_or(0) };
        if end == 0 {
            let diffs = Diffs::from_frame(publish(&mut h, diffs).unwrap());
            input.push_front(Self::from_rows(&mut h, rows, diffs));
            return;
        }
        if end < n { input.push_front(Self::span(&mut h, &rows, &diffs, end..n)); }
        h.release(rows);

        // Advance + consolidate each complete group. All rows of a group share `(key, val)`, and
        // advancing can reorder a group's times, so each group's rows are re-sorted by time and
        // equal times sum. Surviving rows are gathered.
        // A reader in a loop can hold a frontier with more coordinates than these times.
        // Leaving those at zero is as good: every time the reader may still ask about is
        // past them already.
        let mut meet = meet.expect("an empty frontier changes no time");
        meet.truncate(chunks[0].times().width());
        let times = times::as_of(&mut h, times, &meet);
        let bounds: Vec<i64> = bounds.into_iter().map(|end| end as i64).collect();
        let words = time_words(&mut h, &times);
        let sortable = if words.is_empty() { h.unit(n) } else { h.prod(words) };
        let (perm, starts) = h.sort_segments(&sortable, &bounds);
        h.release(sortable);
        let (kept, sums) = sum_runs(&mut h, &perm[..end], &starts[..end], &diffs);
        let (k, v) = h.unpair(kv);
        let rows = h.prod([k, v, times]);
        Self::emit(&mut h, &[&rows], &vec![0; kept.len()], &kept, sums, out);
    }

    /// Pack by estimated column work, gathering only to split or concatenate.
    /// The grade limits settled work. Ingest, merge and advance can materialize larger intermediates.
    fn settle(input: &mut VecDeque<Self>, done: bool, out: &mut VecDeque<Self>) {
        if input.is_empty() { return; }
        if input.len() > 1 || input[0].weight > Self::TARGET {
            Self::reserve_growth(input);
        }
        pack_by_weight(
            input,
            done,
            out,
            |run| {
                let weight = run.iter().map(Self::weight).sum();
                let mut h = Heap::new();
                let pins: Vec<_> = run.into_iter().map(|ch| ch.full()).collect();
                let [rows, diffs] = Self::concat(&mut h, &pins);
                let diffs = Diffs::from_frame(publish(&mut h, diffs).unwrap());
                let mut chunk = Self::from_rows(&mut h, rows, diffs);
                debug_assert!(chunk.weight <= weight, "concatenation exceeded its reservation");
                chunk.weight = weight;
                chunk
            },
            |chunk, _remaining, queue| chunk.split_into(queue),
            #[cfg(feature = "experimental-pager")]
            pager::seal,
            #[cfg(not(feature = "experimental-pager"))]
            std::convert::identity,
        );
    }
}

/// Sum the diffs in each run of sorted rows `perm`, where `starts` marks the first of each run.
/// Return the first row of each run whose sum is not zero, and the sums.
fn sum_runs(h: &mut Heap, perm: &[usize], starts: &[bool], diffs: &Handle) -> (Vec<usize>, Handle) {
    if h.logical_shape(diffs) == Shape::Int {
        let (rows, sums) = consolidate_runs(perm, starts, h.int_reader(diffs));
        return (rows, h.i64(sums));
    }
    let mut first = Vec::new();
    let mut groups = Segments::default();
    for (i, &row) in perm.iter().enumerate() {
        if starts[i] { first.push(row); }
        groups.push((0, row));
        if i + 1 == perm.len() || starts[i + 1] { groups.seal(); }
    }
    let (keep, sums) = groups.sum(h, &[diffs]);
    (keep.into_iter().map(|i| first[i]).collect(), sums)
}

/// Build a chunk sorted by `(key, val, time)`, summing diffs for equal triples and dropping zeros.
///
/// One columnar [`Heap::sort_segments`] (discrimination sort) orders by `(key, val, time)`, the times joining
/// as trailing fields ([`time_words`]), and marks the starts of equal runs. Consolidation is then
/// one pass that sums each run's diffs, with no comparisons. The payload is gathered once, after
/// consolidation, from the surviving source rows. The permutation maps sorted positions to
/// input rows. Sorting is stable, so ties keep input order.
pub(super) fn sort_consolidate(h: &mut Heap, keys: Handle, vals: Handle, times: Handle, diffs: Handle) -> CorgiChunk {
    assert_eq!(h.rows(&times), h.rows(&diffs));
    let mut fields = vec![h.share(&keys), h.share(&vals)];
    fields.extend(time_words(h, &times));
    let sortable = h.prod(fields);
    let (perm, starts) = h.sort_segments(&sortable, &[]);
    h.release(sortable);
    let (kept, sums) = sum_runs(h, &perm, &starts, &diffs);
    h.release(diffs);
    drop((perm, starts));
    let rows = h.prod([keys, vals, times]);
    let survivors = h.gather_rows(&rows, &kept);
    h.release(rows);
    let sums = Diffs::from_frame(publish(h, sums).unwrap());
    CorgiChunk::from_rows(h, survivors, sums)
}

/// The times as corgi columns that sort as the times do, for [`sort_consolidate`] to sort by.
///
/// Times compare lexicographically by lane, each lane an integer. A lane that is constant
/// throughout decides nothing and is left out; the others are taken as offsets from their least
/// value, and consecutive lanes are packed into one `u64` wherever their spreads fit together, the
/// earlier lane in the higher bits. Corgi orders an integer column as `i64`s, so each word is offset
/// by `2^63`, under which the two orders agree. Within one flush DDIR's times differ little, so they
/// are usually one word: one more level for the sort to refine the rows still tied, not one per lane.
fn time_words(h: &mut Heap, times: &Handle) -> Vec<Handle> {
    let share = h.share(times);
    let lanes = times::split(h, share);
    let mut words: Vec<(Vec<u64>, u32)> = Vec::new();
    for lane in &lanes {
        corgi::with_ints!(h.int_reader(lane), |read| {
            let rows = 0..h.rows(lane);
            let (least, most) = rows.clone().map(read).fold((i64::MAX, i64::MIN), |(l, m), x| (l.min(x), m.max(x)));
            if least >= most { continue; }
            let bits = 64 - most.abs_diff(least).leading_zeros();
            match words.last_mut() {
                Some((word, used)) if *used + bits <= 64 => {
                    for (w, i) in word.iter_mut().zip(rows) { *w = (*w << bits) | read(i).abs_diff(least); }
                    *used += bits;
                }
                _ => words.push((rows.map(|i| read(i).abs_diff(least)).collect(), bits)),
            }
        });
    }
    for lane in lanes { h.release(lane); }
    words.into_iter().map(|(word, _)| h.i64(word.into_iter().map(|w| (w ^ (1 << 63)) as i64).collect())).collect()
}

impl CorgiChunk {
    /// One sorted+consolidated chunk from columns already in corgi form (the column-native arrange
    /// ingest — no transcode). All chunks of one arrangement must have the same time width.
    pub fn from_columns(keys: Root, vals: Root, times: Times, diffs: Diffs) -> Self {
        // An integer value is held as `i64`s, as an integer key is, so that readers may borrow it
        // whichever chunk of the arrangement it is in.
        let mut h = Heap::new();
        let k = keys.import(&mut h);
        let v = vals.import(&mut h);
        let k = present_key(&mut h, k);
        let t = times.frame().import(&mut h);
        let diffs = diffs.frame().import(&mut h);
        sort_consolidate(&mut h, k, v, t, diffs)
    }
}

/// Grade one chunk into a `ChunkBatch`.
#[cfg(test)]
pub(super) fn batch(keys: Root, vals: Root, times: Times, diffs: Vec<Diff>) -> ChunkBatch<CorgiChunk> {
    settle_one(CorgiChunk::from_columns(keys, vals, times, diffs.into()))
}

#[cfg(test)]
pub(super) fn forced(keys: Key, vals: Root, times: Times, diffs: Vec<i64>) -> CorgiChunk {
    let mut h = Heap::new();
    let k = present(&mut h, &keys.data, keys.hashes.as_deref());
    let v = vals.import(&mut h);
    let t = times.frame().import(&mut h);
    let diffs = h.i64(diffs);
    sort_consolidate(&mut h, k, v, t, diffs)
}

#[cfg(test)]
fn settle_one(chunk: CorgiChunk) -> ChunkBatch<CorgiChunk> {
    let mut input = VecDeque::new();
    if chunk.len_() > 0 { input.push_back(chunk); }
    let mut output = VecDeque::new();
    CorgiChunk::settle(&mut input, true, &mut output);
    ChunkBatch::new(output.into())
}

/// Try a local reduction on sizeable messages before paying to exchange them.
/// Many small messages get their first attempt together in the chunker.
const COMBINE: usize = 1 << 11;
/// Bound random access in the hash table even on very large input columns.
const GROUPS: usize = 1 << 12;

pub(crate) fn precombine(c: &CorgiContainer) -> Option<CorgiContainer> {
    if c.times.len() < COMBINE { return None; }
    let mut h = Heap::new();
    let keys = c.keys.import(&mut h);
    let vals = c.vals.import(&mut h);
    let times = c.times.frame().import(&mut h);
    let diffs = c.diffs.frame().import(&mut h);
    combine(&mut h, [keys, vals, times, diffs])
}

/// Every nonconstant component of (key, value, time) participates. Reuse the
/// sort's injective packing of time lanes. For a single-time sum this leaves
/// the declared key alone, including when it is a single integer column.
fn combine(h: &mut Heap, [keys, vals, times, diffs]: [Handle; 4]) -> Option<CorgiContainer> {
    let mut fields = vec![h.share(&keys)];
    if h.logical_shape(&vals) != Shape::Unit { fields.push(h.share(&vals)); }
    fields.extend(time_words(h, &times));
    let groups = if fields.len() == 1 { fields.pop().unwrap() } else { h.prod(fields) };
    let (rows, sums) = super::diffs::try_consolidate(h, &groups, &diffs, GROUPS.min(h.rows(&diffs) / 2))?;
    let keys = h.gather_rows(&keys, &rows);
    let vals = h.gather_rows(&vals, &rows);
    Some(CorgiContainer {
        keys: publish(h, keys).unwrap(),
        vals: publish(h, vals).unwrap(),
        times: Times::gather(h, &times, &rows),
        diffs: Diffs::from_frame(publish(h, sums).unwrap()),
    })
}

/// Accumulate input blocks, periodically combining repeated triples without
/// ordering them. Only flush sorts, when the trace needs an ordered chunk.
pub(crate) struct CorgiChunker {
    /// One block of frames per input container, and their rows in all.
    k_blocks: Vec<Root>,
    v_blocks: Vec<Root>,
    t_blocks: Vec<Times>,
    d_blocks: Vec<Diffs>,
    rows: usize,
    /// Row count at which to retry after an unproductive probe.
    next: usize,
    ready: VecDeque<CorgiChunk>,
    current: Option<CorgiChunk>,
}

impl Default for CorgiChunker {
    fn default() -> Self {
        CorgiChunker { next: COMBINE, k_blocks: Vec::new(), v_blocks: Vec::new(), t_blocks: Vec::new(), d_blocks: Vec::new(), rows: 0, ready: VecDeque::new(), current: None }
    }
}

/// The frame only holds the declared key. For non-integer keys a resident
/// hash vector leads the temporary comparison product, with real keys breaking
/// ties. Merge, advance and settle permute both together without rehashing.
pub(super) struct Key {
    pub data: Root,
    /// Signed routing hashes stored with the top bit flipped, in signed sort order.
    pub hashes: Option<Vec<u64>>,
}

fn integer(s: &Shape) -> bool {
    match s {
        Shape::Int => true,
        Shape::Prod(fs) if fs.len() == 1 => integer(&fs[0]),
        _ => false,
    }
}

fn hash_lane(hashes: &[u64]) -> IntLane<'_> {
    IntLane { base: i64::MIN, offs: OffsRef::U64(hashes) }
}

impl Key {
    /// Supply logical hashes to force collisions in tests.
    #[cfg(test)]
    pub(crate) fn with_hashes(data: Root, hashes: impl IntoIterator<Item = i64>) -> Self {
        let hashes = hashes.into_iter().map(|x| x.abs_diff(i64::MIN)).collect();
        Self { data, hashes: Some(hashes) }
    }

    pub(super) fn admit(data: Root) -> Self {
        if integer(&data.root().shape()) { return Self { data, hashes: None }; }
        let mut h = Heap::new();
        let key = data.import(&mut h);
        let hashes = h.row_hashes(&key).into_iter().map(|x| x ^ (1u64 << 63)).collect();
        Self { data, hashes: Some(hashes) }
    }

    pub(super) fn split(h: &mut Heap, presented: Handle) -> Self {
        if integer(&h.logical_shape(&presented)) {
            Self { data: publish(h, presented).unwrap(), hashes: None }
        } else {
            let (ids, key) = h.unpair(presented);
            let hashes = Some(hash_offsets(h.int_reader(&ids).lane()));
            h.release(ids);
            Self { data: publish(h, key).unwrap(), hashes }
        }
    }
}

fn present<'h>(h: &mut Heap<'h>, data: &'h Root, hashes: Option<&'h [u64]>) -> Handle {
    let key = data.import(h);
    if let Some(ids) = hashes {
        let lane = h.borrow_ints(hash_lane(ids));
        h.prod([lane, key])
    } else { key }
}

/// Present an arrangement key for sorting. The leading integer is its identifier,
/// and every chunk is sorted by that identifier.
///
/// An integer, including one wrapped in singleton products, is its own identifier.
/// A hash would cost another eight bytes per row. [`Indexed::ids`] reads the integer
/// lane directly, including byte and constant columns.
///
/// For any other shape, prepend the routing hash to form `(hash, key)`. Sorting
/// puts colliding keys next to one another and compares the real keys to break
/// ties. A collision therefore cannot make distinct keys equal.
///
/// [`Key::split`] keeps the declared key in the frame and the hash beside it.
/// [`Indexed::presented`] borrows both back into the heap. Merge, advance and settle
/// move them together, so the hash is computed only once, at admission.
pub(super) fn present_key(h: &mut Heap, key: Handle) -> Handle {
    if integer(&h.logical_shape(&key)) { return key; }
    // This is a new logical column, not the resident offset vector.
    let hashes = h.row_hashes(&key).into_iter().map(|x| x as i64).collect();
    let ids = h.i64(hashes);
    h.prod([ids, key])
}

/// Validate the matched identifier runs for a block, batching by column pair. Runs are sub-sorted by real
/// key, so matching each run's endpoints to a representative checks every row without visiting it.
/// Each `(key, column, start, end)` names a non-empty identifier run, with `end` exclusive.
/// Coordinates name borrowed real-key columns; self checks and duplicate singleton endpoints vanish.
pub(super) fn colliding_keys(
    keys: usize,
    columns: &[&Root],
    runs: impl Iterator<Item = (usize, usize, usize, usize)>,
) -> Vec<bool> {
    let mut h = Heap::new();
    let columns: Vec<_> = columns.iter().map(|v| v.import(&mut h)).collect();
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
        let signs = h.equal_idx(&columns[group[0].0], &columns[group[0].1], &left, &right);
        for (pair, sign) in group.iter().zip(signs) { colliding[pair.4] |= sign != 0; }
    }
    colliding
}

impl CorgiChunker {
    fn columns<'a>(&'a self, h: &mut Heap<'a>) -> [Handle; 4] {
        let keys = self.k_blocks.iter().map(|v| v.import(h)).collect();
        let vals = self.v_blocks.iter().map(|v| v.import(h)).collect();
        let times = self.t_blocks.iter().map(|t| t.frame().import(h)).collect();
        let diffs = self.d_blocks.iter().map(|d| d.frame().import(h)).collect();
        concat(h, [keys, vals, times, diffs])
    }

    fn reset(&mut self) {
        self.k_blocks.clear();
        self.v_blocks.clear();
        self.t_blocks.clear();
        self.d_blocks.clear();
        self.rows = 0;
        self.next = COMBINE;
    }

    // Retry only after doubling. Once we have tried the full group
    // budget, adding rows cannot lower the number of distinct triples.
    fn back_off(&mut self) {
        self.next = if self.rows >= 2 * GROUPS { INGEST } else { 2 * self.rows };
    }

    fn compact(&mut self) {
        let mut h = Heap::new();
        let columns = self.columns(&mut h);
        if let Some(c) = combine(&mut h, columns) {
            drop(h);
            self.reset();
            if !c.times.is_empty() { self.push(c); }
            self.next = COMBINE.max(2 * self.rows);
        } else {
            self.back_off();
        }
    }

    fn push(&mut self, c: CorgiContainer) {
        self.rows += c.times.len();
        self.k_blocks.push(c.keys);
        self.v_blocks.push(c.vals);
        self.t_blocks.push(c.times);
        self.d_blocks.push(c.diffs);
    }

    /// Consolidate the accumulated blocks into one sorted run. Settling grades it later.
    fn flush(&mut self) {
        if self.rows == 0 { return; }
        let mut h = Heap::new();
        let [keys, vals, times, diffs] = self.columns(&mut h);
        let keys = present_key(&mut h, keys);
        let chunk = sort_consolidate(&mut h, keys, vals, times, diffs);
        drop(h);
        self.reset();
        if chunk.len_() > 0 {
            self.ready.push_back(chunk);
        }
    }
}

impl timely::container::PushInto<&mut crate::runtime::container::CorgiContainer> for CorgiChunker {
    fn push_into(&mut self, c: &mut crate::runtime::container::CorgiContainer) {
        if c.times.is_empty() {
            return;
        }
        let added = c.times.len();
        self.push(std::mem::take(c));
        if self.rows >= INGEST {
            self.flush();
        } else if self.rows >= self.next {
            // A large block already had its own attempt before exchange.
            if added >= COMBINE { self.back_off(); }
            else { self.compact(); }
        }
    }
}

impl timely::container::ContainerBuilder for CorgiChunker {
    type Container = CorgiChunk;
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
    use corgi::build;
    use crate::runtime::fixtures as f;
    use crate::server::host_time;
    use differential_dataflow::trace::chunk::{ChunkBatchMerger, is_graded};
    use differential_dataflow::trace::implementations::spine_fueled::Merger;
    use std::collections::BTreeMap;

    fn values(ids: IntLane) -> Vec<i64> {
        let value = |x: u64| i64::try_from(i128::from(ids.base) + i128::from(x)).unwrap();
        use corgi::Offset;
        corgi::with_offsets!(ids, |xs| xs.iter().map(|x| value(x.word())).collect())
    }

    fn xorshift(s: &mut u64) -> u64 { *s ^= *s << 13; *s ^= *s >> 7; *s ^= *s << 17; *s }

    /// An integer column of these values.
    fn ints(xs: Vec<u64>) -> Root { f::ints(xs.into_iter().map(|x| x as i64)) }

    /// Times of one coordinate.
    fn column(xs: impl IntoIterator<Item = u64>) -> Times {
        Times::new(&xs.into_iter().map(host_time).collect::<Vec<_>>(), 1)
    }

    /// An integer column's values.
    fn lane(col: &Root) -> Vec<u64> { col.root().ints().iter().map(|&x| x as u64).collect() }

    fn wide(start: i64, lengths: &[usize]) -> CorgiChunk {
        let n = lengths.len();
        let values = build(|h| {
            let mut bytes = Vec::new();
            let mut ends = Vec::new();
            for (i, &len) in lengths.iter().enumerate() {
                bytes.extend(std::iter::repeat_n((start + i as i64) as u8, len));
                ends.push(bytes.len());
            }
            let bytes = h.u8(bytes);
            h.list_from_ends(ends, bytes).unwrap()
        }).unwrap();
        CorgiChunk::from_columns(f::ints(start..start + n as i64), values, column(0..n as u64), vec![1; n].into())
    }

    #[test]
    fn grading_preserves_update_counts_and_fuel() {
        use differential_dataflow::trace::implementations::spine_fueled::SpineBatch;
        use differential_dataflow::trace::chunk::ChunkMerger;
        use differential_dataflow::batcher::merge::Merger as Ladder;
        type C = CorgiChunk;
        let chunk = wide(0, &[1000, 4000]);
        let work = chunk.weight();
        assert!(work >= 5000 / 40);
        assert_eq!(ChunkMerger::<C>::len(&chunk), 2);
        let batch = Rc::new(ChunkBatch::new(vec![chunk]));
        assert_eq!(batch.len(), 2);
        let empty = ChunkBatch::new(Vec::new());
        let mut merger = ChunkBatchMerger::new(&batch, &empty, Antichain::from_elem(host_time(0)).borrow());
        let mut fuel = 1;
        merger.work(&batch, &empty, &mut fuel);
        assert_eq!(fuel, 1 - 2);
        fuel = 1;
        merger.work(&batch, &empty, &mut fuel);
        assert_eq!(merger.done().unwrap().len(), 2);
    }

    #[test]
    fn fusion_preserves_weight_across_settles() {
        let mut input = VecDeque::from([wide(0, &[14, 17])]);
        let mut out = VecDeque::new();
        let right = wide(2, &[2000]);
        let separate = input[0].weight() + right.weight();
        CorgiChunk::settle(&mut input, false, &mut out);
        assert!(out.is_empty());
        input.push_back(right);
        CorgiChunk::settle(&mut input, true, &mut out);
        assert_eq!(out.len(), 1);
        // The second piece is constant on its own and widens in the run.
        assert!(out[0].weight() > separate);
        assert!(out[0].full().weight() <= out[0].weight());
        let weight = out[0].weight();
        assert_eq!(values(out[0].full().ids()), &[0, 1, 2]);
        let mut settled = VecDeque::new();
        CorgiChunk::settle(&mut out, true, &mut settled);
        assert_eq!(settled[0].weight(), weight);
    }

    #[test]
    fn skewed_split_keeps_an_indivisible_update_alone() {
        let mut input = VecDeque::from([wide(0, &[1]), wide(1, &[2, 3, 40 * SETTLE_TARGET + 1, 5, 6])]);
        assert!(input[1].weight() > SETTLE_TARGET);
        let mut out = VecDeque::new();
        CorgiChunk::settle(&mut input, false, &mut out);
        assert!(is_graded(out.make_contiguous()));
        CorgiChunk::settle(&mut input, true, &mut out);
        assert!(is_graded(out.make_contiguous()));
        assert_eq!(out.iter().map(Chunk::len).collect::<Vec<_>>(), [3, 1, 2]);
        // The huge row is cheap in isolation, but would expand again
        // if either neighbor joined it.
        assert!(matches!(out[1].full().vals().root().child(0).unwrap().int_reader().lane().offs, OffsRef::U0(_)));
        assert!(out.iter().all(|c| c.full().weight() <= c.weight()));
        assert_eq!(out[1].bounds(), Some((3, 3)));
        assert_eq!(out[1].full().vals().root().child(0).unwrap().len(), 40 * SETTLE_TARGET + 1);
        assert_eq!(values(out[0].full().ids()), &[0, 1, 2]);
        assert_eq!(values(out[2].full().ids()), &[4, 5]);
    }

    #[test]
    fn different_constant_lists_do_not_expand_past_target() {
        // Each frame holds just a constant. Together they would need 48 MiB.
        let n = 3 * SETTLE_TARGET;
        let make = |base| {
            let vals = build(|h| {
                let child = h.borrow_ints(IntLane { base, offs: OffsRef::U0(&[(); 3 * SETTLE_TARGET]) });
                h.list_from_ends(vec![n], child).unwrap()
            }).unwrap();
            CorgiChunk::from_columns(ints(vec![base as u64]), vals, column([0u64]), vec![1].into())
        };
        let mut input = VecDeque::from([make(1), make(1 << 40)]);
        let mut out = VecDeque::new();
        CorgiChunk::settle(&mut input, false, &mut out);
        CorgiChunk::settle(&mut input, true, &mut out);
        assert_eq!(out.len(), 2);
        assert!(is_graded(out.make_contiguous()));
        let mut again = VecDeque::new();
        CorgiChunk::settle(&mut out, true, &mut again);
        assert_eq!(again.len(), 2);
        assert!(is_graded(again.make_contiguous()));
    }

    #[test]
    fn reserve_for_diffs_that_widen_on_concatenation() {
        // Four wide value columns and the keys fit. Eight-byte diffs put the run over target.
        let n = 500_000;
        let make = |start: i64, diff| CorgiChunk::from_columns(
            f::ints(start..start + n as i64),
            f::product((0..4).map(|_| f::ints((start..start + n as i64).map(|i| i << 33))).collect()),
            Times::constant(&host_time(1), 1, n), vec![diff; n].into(),
        );
        let mut input = VecDeque::from([make(0, 1i64), make(n as i64, 1i64 << 40)]);
        assert!(input.iter().all(|c| matches!(c.full().diff_reader().lane().offs, OffsRef::U0(_))));
        assert!(input.iter().map(Chunk::weight).sum::<usize>() <= SETTLE_TARGET);
        let mut out = VecDeque::new();
        CorgiChunk::settle(&mut input, true, &mut out);
        assert_eq!(out.len(), 2);
        assert!(is_graded(out.make_contiguous()));
    }

    #[test]
    fn empty_identifiers_preserve_the_key_representation() {
        let empty = CorgiChunk::default();
        let empty = empty.full();
        assert!(!empty.ids_are_hashes());
        assert!(empty.ids().offs.is_empty());

        let units = Indexed::new(f::unit(0), f::unit(0), Times::default(), Diffs::default());
        assert!(units.ids_are_hashes());
        assert!(units.ids().offs.is_empty());
    }

    #[test]
    fn resident_hash_offsets_survive_presentation_and_split() {
        let data = f::unit(3);
        let words = [0, 1u64 << 63, u64::MAX];
        let mut h = Heap::new();
        let presented = present(&mut h, &data, Some(&words));
        let key = Key::split(&mut h, presented);
        assert_eq!(key.hashes.as_deref(), Some(words.as_slice()));
    }

    #[test]
    fn chunk_orders_by_identifier_then_declared_key() {
        // (1, 0) and (3, 0) collide. Only the repeated (3, 0) consolidates.
        let keys = Key::with_hashes(
            f::product(vec![f::ints([3, 1, 2, 3]), f::ints([0; 4])]),
            [7, 7, -1, 7],
        );
        let chunk = forced(keys, f::unit(4), column([0u64; 4]), vec![1; 4]);
        let chunk = chunk.full();
        assert!(chunk.ids_are_hashes());
        assert_eq!(values(chunk.ids()), &[-1, 7, 7]);
        assert_eq!(&*chunk.keys().root().child(0).unwrap().ints(), &[2, 1, 3]);
        assert_eq!(chunk.diffs().as_ref(), &[1, 1, 2]);
    }

    #[test]
    fn indexed_columns_round_trip_without_exposing_the_hash_lane() {
        let keys = f::product(vec![ints(vec![2, 1, 2]), ints(vec![7, 8, 9])]);
        let run = Indexed::new(keys, f::unit(3), column(0u64..3), vec![1i64, -1, 2].into());
        assert!(run.ids_are_hashes());
        let c = run.container();
        assert!(std::sync::Arc::ptr_eq(run.keys(), &c.keys));
        assert!(std::sync::Arc::ptr_eq(run.vals(), &c.vals));
        assert_eq!(c.times.to_vec(), [0, 1, 2].map(host_time));
        assert_eq!(c.diffs.ints().as_ref(), &[1, -1, 2]);
        assert!(std::sync::Arc::ptr_eq(run.columns.diffs.frame(), c.diffs.frame()));
        let again = Indexed::new(c.keys, c.vals, c.times, c.diffs);
        assert_eq!(values(again.ids()), values(run.ids()));
    }

    #[test]
    fn keyed_pins_check_signed_bounds_without_opening_misses() {
        let make = |xs: &[i64]| CorgiChunk::from_columns(f::ints(xs.iter().copied()),
            f::unit(xs.len()), column(0..xs.len() as u64), vec![1i64; xs.len()].into());
        let empty = CorgiChunk::default();
        let middle = make(&[-5, 7]);
        assert_eq!(middle.bounds(), Some((-5, 7)));
        assert_eq!(empty.bounds(), None);
        assert!(empty.pin(Some(&[0])).is_none());
        assert!(middle.pin(Some(&[])).is_none());
        assert!(middle.pin(Some(&[i64::MIN, -6, 8, i64::MAX])).is_none());
        assert!(empty.pin(None).is_some());
        let batches = [Rc::new(ChunkBatch::new(vec![
            make(&[i64::MIN, -5]), middle, make(&[7, i64::MAX]),
        ])), Rc::new(ChunkBatch::new(vec![make(&[7])]))];
        assert!(CorgiChunk::pin_batches(&batches, &[]).is_empty());
        let extremes = CorgiChunk::pin_batches(&batches, &[i64::MIN, i64::MAX]);
        assert_eq!(extremes.len(), 2);
        let pins = CorgiChunk::pin_batches(&batches, &[-5, 7]);
        drop(batches); // The reads keep their columns alive independently.
        assert_eq!(pins.len(), 4);
        assert_eq!(pins.iter().map(|p| values(p.ids()).iter().filter(|&&id| id == 7).count()).sum::<usize>(), 3);
    }

    #[test]
    fn header_walk_bounds_pins_and_finishes_shared_identifiers() {
        let make = |xs: &[i64]| CorgiChunk::from_columns(f::ints(xs.iter().copied()),
            f::unit(xs.len()), column(0..xs.len() as u64), vec![1i64; xs.len()].into());
        let batches = [
            Rc::new(make(&[i64::MIN, -5, -5, -5, -5, 0, 7, 8, i64::MAX]).test_parts(2)),
            Rc::new(make(&[-8, 2, 9, i64::MAX]).test_parts(2)),
        ];
        let mut lo = i64::MIN;
        let mut reads = Vec::new();
        loop {
            let mut scan = CorgiChunk::scan(&batches, lo);
            let hi = scan.end;
            assert!(scan.pins.len() <= batches.len());
            scan.complete(&[hi]);
            let pins = scan.pins;
            let mut ids = Vec::new();
            for pin in &pins {
                ids.extend(values(pin.ids()).iter().copied().filter(|id| (lo..=hi).contains(id)));
            }
            ids.sort_unstable();
            reads.push((hi, pins.len(), ids));
            let Some(next) = hi.checked_add(1) else { break };
            lo = next;
        }
        assert_eq!(reads, [
            (-5, 4, vec![i64::MIN, -8, -5, -5, -5, -5]),
            (0, 2, vec![0]),
            (2, 1, vec![2]),
            (8, 1, vec![7, 8]),
            (i64::MAX, 2, vec![9, i64::MAX, i64::MAX]),
        ]);
    }

    #[test]
    fn identifiers_can_be_rebuilt_from_just_the_selected_columns() {
        let keys = f::product(vec![ints(vec![2, 1, 2]), ints(vec![7, 8, 9])]);
        let ch = CorgiChunk::from_columns(keys, f::unit(3), column(0u64..3), vec![1i64; 3].into());
        let read = ch.full();
        assert!(read.ids_are_hashes());
        let ids = values(read.ids());
        assert_eq!(ch.bounds(), Some((ids[0], ids[2])));
        let row = 1;
        let mut h = Heap::new();
        let k = read.keys().import(&mut h);
        let one = h.gather_rows(&k, &[row]);
        let hydrated = Indexed::new(publish(&mut h, one).unwrap(), f::unit(1),
            Times::new(&[read.times().get(row)], 1), vec![read.diffs()[row]].into());
        assert_eq!(values(hydrated.ids()), &[ids[row]]);
        assert_eq!(hydrated.keys().root().shape(), read.keys().root().shape());
    }

    #[test]
    fn ingest_nested_payload_matches_scalar_consolidation() {
        // The scalar oracle orders the same lists of pairs lexicographically.
        let ends: Vec<usize> = (0..32).scan(0, |end, i| { *end += i % 5; Some(*end) }).collect();
        let elements = *ends.last().unwrap();
        let scalar: Vec<_> = ends.iter().enumerate().map(|(r, &end)| {
            let start = if r == 0 { 0 } else { ends[r - 1] };
            (r % 4, (start..end).map(|i| (i % 7, i % 3)).collect::<Vec<_>>())
        }).collect();
        let values = build(|h| {
            let a = h.i64((0..elements).map(|i| (i % 7) as i64).collect());
            let b = h.i64((0..elements).map(|i| (i % 3) as i64).collect());
            let pair = h.prod([a,b]);
            h.list_from_ends(ends, pair).unwrap()
        }).unwrap();
        for n in [0, 1, 64, 1024] {
            for cancel_all in [false, true] {
                let mut seed = 719;
                let rows: Vec<_> = (0..n).map(|_| xorshift(&mut seed) as usize % 32).collect();
                let keys = ints(rows.iter().map(|&r| (r % 4) as u64).collect());
                let mut h = Heap::new();
                let v = values.import(&mut h);
                let selected = h.gather_rows(&v, &rows);
                let vals = publish(&mut h, selected).unwrap();
                let kv = f::product(vec![keys.clone(), vals.clone()]);
                let times: Vec<Time> = rows.iter().map(|&r| crate::server::host_point([(r % 2) as u64, (r % 3) as u64, (r % 5) as u64]).unwrap()).collect();
                let diffs: Vec<i64> = (0..n).map(|_| (xorshift(&mut seed) % 5) as i64 - 2).collect();
                // The paired case cancels every triple, including on unordered input.
                let input: Vec<usize> = if cancel_all { (0..n).chain(0..n).collect() } else { (0..n).collect() };
                let diffs = if cancel_all { diffs.iter().copied().chain(diffs.iter().map(|d| -d)).collect() } else { diffs };
                let mut h = Heap::new();
                let [keys, vals] = [&keys, &vals].map(|root| {
                    let column = root.import(&mut h);
                    let selected = h.gather_rows(&column, &input);
                    publish(&mut h, selected).unwrap()
                });
                let times: Vec<Time> = input.iter().map(|&row| times[row].clone()).collect();
                let mut order: Vec<_> = (0..input.len()).collect();
                let key = |i: usize| &scalar[rows[input[i]]];
                order.sort_by(|&a, &b| key(a).cmp(key(b)).then_with(|| times[a].cmp(&times[b])));
                let mut expected: Vec<(usize, i64)> = Vec::new();
                for row in order {
                    if let Some((last, diff)) = expected.last_mut() {
                        if key(*last) == key(row)
                            && times[*last] == times[row] {
                            *diff += diffs[row];
                            continue;
                        }
                    }
                    expected.push((row, diffs[row]));
                }
                expected.retain(|(_, d)| *d != 0);
                let result = CorgiChunk::from_columns(keys, vals, Times::new(&times, 3), diffs.into());
                assert_eq!(result.len_(), expected.len(), "n={n}, cancel={cancel_all}");
                let result = result.full();
                let mut h = Heap::new();
                let [k, v] = [result.keys(), result.vals()].map(|root| root.import(&mut h));
                let actual = h.prod([k, v]);
                let kv = kv.import(&mut h);
                let actual_rows: Vec<_> = (0..expected.len()).collect();
                let source_rows: Vec<_> = expected.iter().map(|&(row, _)| input[row]).collect();
                if let Some(i) = h.equal_idx(&actual, &kv, &actual_rows, &source_rows).iter().position(|&d| d != 0) {
                    panic!("row {i} differs from source row {} (n={n}, cancel={cancel_all})", source_rows[i]);
                }
                for (i, &(row, diff)) in expected.iter().enumerate() {
                    assert_eq!(result.times().get(i), times[row]);
                    assert_eq!(result.diffs()[i], diff);
                }
            }
        }
    }

    /// The words `time_words` builds order rows exactly as their times do, whatever the lanes
    /// hold: a constant lane, the largest coordinate, spreads too wide to share one word.
    #[test]
    fn time_words_order_rows_as_their_times() {
        let mut seed = 7;
        let n = 512;
        let picks = [0, 1, 5, 1 << 62, i64::MAX as u64 - 1, i64::MAX as u64];
        let lanes: Vec<Vec<u64>> = vec![
            vec![9; n],
            (0..n).map(|_| xorshift(&mut seed) % 4).collect(),
            (0..n).map(|_| picks[xorshift(&mut seed) as usize % picks.len()]).collect(),
            (0..n).map(|_| xorshift(&mut seed) % 3).collect(),
        ];
        let times = Times::from_lanes(lanes, n).unwrap();
        let mut h = Heap::new();
        let column = times.frame().import(&mut h);
        let words = time_words(&mut h, &column);
        let times = times.to_vec();
        let payload = h.prod(words);
        let (order, starts) = h.sort_segments(&payload, &[]);
        for k in 1..n {
            let (a, b) = (order[k - 1], order[k]);
            assert!(times[a] <= times[b]);
            assert_eq!(times[a] == times[b], !starts[k]);
        }
    }

    #[test]
    fn combine_matches_sort_on_full_triples() {
        // Non-integer keys, non-unit values and incomparable times. A row can
        // recur on either side of every block boundary.
        let mut seed = 991;
        let n = COMBINE * 3 + 77;
        let mut times = Vec::new();
        let mut keys = Vec::new();
        let mut vals = Vec::new();
        let mut diffs = Vec::new();
        for _ in 0..n {
            keys.push(xorshift(&mut seed) % 11);
            vals.push(xorshift(&mut seed) % 7);
            times.push(crate::server::host_point([xorshift(&mut seed) % 3, xorshift(&mut seed) % 5]).unwrap());
            diffs.push((xorshift(&mut seed) % 7) as i64 - 3);
        }
        let keys = f::product(vec![ints(keys), f::unit(n)]);
        let c = CorgiContainer { keys, vals: ints(vals), times: Times::new(&times, 2), diffs: diffs.into() };
        let ordered = |c: CorgiContainer| CorgiChunk::from_columns(c.keys, c.vals, c.times, c.diffs).full();
        let combined = precombine(&c).unwrap();
        let count = combined.times.len();
        let (actual, expected) = (ordered(combined), ordered(c));
        assert_eq!(actual.times().len(), count);
        assert_eq!(actual.keys(), expected.keys());
        assert_eq!(actual.vals(), expected.vals());
        assert_eq!(actual.times().to_vec(), expected.times().to_vec());
        assert_eq!(actual.diffs(), expected.diffs());
    }

    fn block(start: usize, n: usize, groups: usize, diff: Diff) -> CorgiContainer {
        CorgiContainer {
            keys: f::ints((start..start+n).map(|i| (i % groups) as i64)),
            vals: f::unit(n),
            times: column((0..n).map(|_| 5)),
            diffs: vec![diff; n].into(),
        }
    }

    #[test]
    fn combine_small_blocks_and_resume_after_cancellation() {
        use timely::container::{ContainerBuilder, PushInto};
        let mut b = CorgiChunker::default();
        for diff in [1, -1] {
            let mut c = block(0, COMBINE / 2, 4, diff);
            assert!(precombine(&c).is_none());
            b.push_into(&mut c);
        }
        assert_eq!(b.rows, 0);
        assert!(b.t_blocks.is_empty());
        assert!(b.k_blocks.is_empty());
        assert!(b.extract().is_none());
        for _ in 0..4 { b.push_into(&mut block(0, COMBINE / 2, 4, 1)); }
        assert_eq!(b.rows, 4);
        let chunk = b.finish().unwrap().full();
        assert_eq!(lane(chunk.keys()), [0, 1, 2, 3]);
        assert_eq!(chunk.diffs().as_ref(), &[COMBINE as i64 / 2; 4]);
        assert!(b.finish().is_none());
    }

    #[test]
    fn combine_retries_after_doubling() {
        use timely::container::{ContainerBuilder, PushInto};
        let mut b = CorgiChunker::default();
        let n = COMBINE;
        assert!(precombine(&block(0, n, n, 1)).is_none());
        for i in 0..2 { b.push_into(&mut block(i * n / 2, n / 2, n, 1)); }
        assert_eq!(b.rows, n);
        assert_eq!(b.next, 2 * n);
        // With a larger budget, the same keys now fit.
        for i in 0..2 { b.push_into(&mut block(i * n / 2, n / 2, n, 1)); }
        assert_eq!(b.rows, n);
        assert_eq!(b.k_blocks.len(), 1);
        let chunk = b.finish().unwrap().full();
        assert_eq!(lane(chunk.keys()), (0..n as u64).collect::<Vec<_>>());
        assert_eq!(chunk.diffs(), vec![2; n]);
        assert_eq!(b.next, COMBINE);
    }

    #[test]
    fn over_budget_blocks_wait_for_sort() {
        use timely::container::{ContainerBuilder, PushInto};
        let mut b = CorgiChunker::default();
        let size = COMBINE / 2;
        let n = 2 * GROUPS;
        for i in (0..n).step_by(size) { b.push_into(&mut block(i, size, n, 1)); }
        assert_eq!(b.next, INGEST);
        // A later retraction still cancels against the original input.
        b.push_into(&mut block(0, size, n, -1));
        let chunk = b.finish().unwrap().full();
        assert_eq!(lane(chunk.keys()), (size as u64..n as u64).collect::<Vec<_>>());
        assert_eq!(chunk.diffs(), vec![1; n - size]);
        assert_eq!(b.next, COMBINE);
    }

    #[test]
    fn chunker_owned_lanes_match_scalar_across_flushes() {
        use timely::container::{ContainerBuilder, PushInto};
        use crate::runtime::container::CorgiContainer;
        let mut builder = CorgiChunker::default();
        let mut source = CorgiContainer::default();
        let mut seed = 731;
        for blocks in [1, 3, 1, 5] {
            let mut expected = BTreeMap::new();
            // Empty containers do not consume the first-block opportunity.
            builder.push_into(&mut source);
            for block in 0..blocks {
                let mut keys = Vec::new();
                let mut diffs = Vec::new();
                let mut times = Vec::new();
                for row in 0..64 {
                    let key = xorshift(&mut seed) % 8;
                    let time = crate::server::host_point((0..(block + row) % 4)
                        .map(|_| xorshift(&mut seed) % 3)).unwrap();
                    let diff = (xorshift(&mut seed) % 5) as i64 - 2;
                    keys.push(key);
                    times.push(time.clone());
                    diffs.push(diff);
                    *expected.entry((key, time)).or_insert(0i64) += diff;
                }
                source.keys = ints(keys);
                source.vals = f::unit(64);
                source.times = Times::new(&times, 3);
                source.diffs = diffs.into();
                let donated = source.diffs.frame().clone();
                builder.push_into(&mut source);
                assert!(std::sync::Arc::ptr_eq(builder.d_blocks.last().unwrap().frame(), &donated));
                assert!(source.times.is_empty() && source.diffs.is_empty());
            }
            expected.retain(|_, diff| *diff != 0);
            let result = builder.finish().unwrap();
            let result = result.full();
            let keys = lane(result.keys());
            let actual: BTreeMap<_, _> = (0..result.times().len()).map(|i|
                ((keys[i], result.times().get(i)), result.diffs()[i])).collect();
            assert_eq!(actual.len(), result.times().len(), "duplicate output triples");
            assert_eq!(actual, expected);
            assert!(builder.finish().is_none());
        }
    }

    #[test]
    fn byte_ids_keep_the_frame_and_singleton() {
        let root = f::product(vec![build(|h| h.u8(vec![9, 6, 3, 0])).unwrap()]);
        assert!(matches!(root.root().ints(), Cow::Owned(_)));
        let key = Indexed::new(root.clone(), f::unit(4), column(0u64..4), vec![1i64; 4].into());
        assert!(std::sync::Arc::ptr_eq(key.keys(), &root));
        assert!(!key.ids_are_hashes());
        assert_eq!(values(key.ids()), &[9, 6, 3, 0]);
        assert!(matches!(key.ids().offs, OffsRef::U8(&[9, 6, 3, 0])));
        let ch = CorgiChunk::from_columns(root, f::unit(4), column(0u64..4), vec![1i64; 4].into());
        let ch = ch.full();
        assert_eq!(values(ch.ids()), &[0, 3, 6, 9]);
        assert!(!ch.ids_are_hashes());
        assert_eq!(ch.keys().root().shape(), Shape::Prod(vec![Shape::Int]));
    }

    #[test]
    fn one_row_integer_keys_through_sort_consolidate_and_repack() {
        for wrapped in [false, true] {
            for make in [
                (|x| build(|h| h.u8(vec![x as u8])).unwrap()) as fn(i64) -> Root,
                |x| f::ints([x]),
                |x| build(|h| {
                    let column = h.i64(vec![x]);
                    h.gather_rows(&column, &[0])
                }).unwrap(),
            ] {
                let chunk = |x| {
                    let key = make(x);
                    let key = if wrapped { f::product(vec![key]) } else { key };
                    let shape = key.root().shape();
                    let c = CorgiChunk::from_columns(key, f::unit(1), column([0u64]), vec![1i64].into());
                    assert_eq!(c.bounds(), Some((x, x)));
                    assert_eq!(c.full().keys().root().shape(), shape);
                    assert!(!c.full().ids_are_hashes());
                    assert_eq!(values(c.full().ids()), &[x]);
                    c
                };
                let mut input = VecDeque::from([chunk(7), chunk(255)]);
                let shape = input[0].full().keys().root().shape();
                let mut packed = VecDeque::new();
                CorgiChunk::settle(&mut input, true, &mut packed);
                assert_eq!(packed.len(), 1);
                assert_eq!(packed[0].full().keys().root().shape(), shape);
                assert!(!packed[0].full().ids_are_hashes());
                assert_eq!(values(packed[0].full().ids()), &[7, 255]);
            }
        }
    }

    #[test]
    fn constant_and_dense_ids_through_merge_advance_and_pack() {
        for step in [0, 3] {
            let chunk = |n: usize, start: i64, time: u64| {
                let keys = f::product(vec![f::ints((0..n as i64).map(|i| start + step * i))]);
                if step == 0 {
                    assert!(matches!(keys.root().int_reader().lane().offs, OffsRef::U0(_)));
                }
                CorgiChunk::from_columns(keys, f::unit(n), column(time..time + n as u64), vec![1i64; n].into())
            };
            let ids = |c: &CorgiChunk, expected: &[i64]| {
                assert_eq!(c.bounds(), Some((expected[0], expected[expected.len() - 1])));
                let c = c.full();
                assert!(!c.ids_are_hashes());
                assert_eq!(values(c.ids()), expected);
            };
            let keys = [1, 1 + step, 1 + 2 * step, 1 + 3 * step];
            let mut left = VecDeque::from([chunk(4, 1, 0)]);
            let mut right = VecDeque::from([chunk(4, 1, 4)]);
            let mut merged = VecDeque::new();
            CorgiChunk::merge(&mut left, &mut right, &mut merged);
            // Merge stops at the left input's last time. Check the published
            // prefix and the right suffix before the harness rejoins them.
            assert!(left.is_empty());
            assert_eq!((merged.len(), right.len()), (1, 1));
            let pairs = keys.map(|k| [k, k]);
            let (prefix, suffix) = pairs.as_flattened().split_at(if step == 0 { 4 } else { 7 });
            ids(&merged[0], prefix);
            ids(&right[0], suffix);
            merged.append(&mut right);

            // Pack into one source so advance exercises the single-source gather.
            let mut settled = VecDeque::new();
            CorgiChunk::settle(&mut merged, true, &mut settled);
            assert_eq!(settled.len(), 1);
            ids(&settled[0], pairs.as_flattened());

            // Advancing all times to 8 leaves one row per distinct key.
            let mut advanced = VecDeque::new();
            CorgiChunk::advance(&mut settled, Antichain::from_elem(host_time(8)).borrow(), true, &mut advanced);
            assert_eq!(advanced.len(), 1);
            ids(&advanced[0], if step == 0 { &keys[..1] } else { &keys });

            // Force pack to split an oversized chunk, then coalesce its tail with a neighbour.
            let last = 1 + SETTLE_TARGET as i64 * step;
            let mut input = VecDeque::from([chunk(SETTLE_TARGET + 1, 1, 0), chunk(1, last + step, SETTLE_TARGET as u64 + 1)]);
            let mut packed = VecDeque::new();
            CorgiChunk::settle(&mut input, true, &mut packed);
            assert_eq!(packed.len(), 2);
            assert_eq!(packed[0].len_(), SETTLE_TARGET);
            assert!(values(packed[0].full().ids()).iter().copied().eq((0..SETTLE_TARGET as i64).map(|i| 1 + step * i)));
            ids(&packed[1], &[last, last + step]);
        }
    }

    #[test]
    fn int_lane_borrows_through_single_field_products() {
        let leaf = f::ints([-3, 0, 5, 9]);
        for col in [leaf.clone(), f::product(vec![leaf.clone()]),
                    f::product(vec![f::product(vec![leaf])])] {
            let OffsRef::U8(xs) = col.root().int_reader().lane().offs else { panic!("expected bytes") };
            let pointer = xs.as_ptr();
            let key = Indexed::new(col, f::unit(4), column(0u64..4), vec![1i64; 4].into());
            let OffsRef::U8(lane) = key.ids().offs else { panic!("expected borrowed bytes") };
            assert_eq!(values(key.ids()), &[-3, 0, 5, 9]);
            assert_eq!(lane.as_ptr(), pointer);
        }
    }

    /// A key corgi holds as bytes (here a comparison mask) is an integer key like any other: it is
    /// its own identifier and needs no hash.
    #[test]
    fn byte_held_integer_keys_keep_their_storage() {
        let xs = f::ints([-3, 0, 5, 9]);
        let mask = corgi::eval_graph(&{
            let mut b = corgi::Builder::<corgi::NumOp>::default();
            let input = b.input();
            let out = b.add(corgi::CmpOp::RelImm(corgi::Pred::Gt, corgi::Scalar::Int(0)), vec![input]);
            b.finish(out)
        }, xs);
        assert!(matches!(mask.root().ints(), Cow::Owned(_)));
        for keys in [mask.clone(), f::product(vec![mask])] {
            let mut h = Heap::new();
            let v = keys.import(&mut h);
            let presented = present_key(&mut h, v);
            let key = Indexed::from_key(Key::split(&mut h, presented), f::unit(4), column(0u64..4), vec![1i64; 4].into());
            assert!(!key.ids_are_hashes());
            assert!(matches!(key.ids().offs, OffsRef::U8(&[0, 0, 1, 1])));
            assert_eq!(key.keys(), &keys);
            assert_eq!(CorgiChunk::from_indexed(key).bounds(), Some((0, 1)));
        }
    }

    #[test]
    fn reserve_for_times_that_widen_on_concatenation() {
        // Eight constant coordinates become eight full words per row together.
        for rows in [4096, 330_000] {
            let make = |start: i64, x| CorgiChunk::from_columns(
                f::ints(start..start + rows as i64), f::unit(rows),
                Times::constant(&crate::server::host_point([x; 8]).unwrap(), 8, rows),
                vec![1i64; rows].into(),
            );
            let mut input = VecDeque::from([make(0, 1), make(rows as i64, 1 + (1 << 40))]);
            assert_eq!(input.iter().map(Chunk::weight).sum::<usize>(), 2 * rows);
            let mut out = VecDeque::new();
            CorgiChunk::settle(&mut input, true, &mut out);
            assert_eq!(out.len(), if rows == 4096 { 1 } else { 2 });
            assert!(is_graded(out.make_contiguous()));
            for chunk in out {
                let bytes: usize = chunk.full().columns.frames().iter()
                    .map(|frame| frame.encoded().unwrap().len()).sum();
                assert!(chunk.weight() >= weigh(chunk.len(), bytes));
            }
        }
    }

    #[test]
    fn grade_counts_the_published_product_diff() {
        let n = 128;
        let diffs = f::product((0..8).map(|_| f::ints((1..=n as i64).map(|x| x << 40))).collect());
        let chunk = CorgiChunk::from_columns(
            f::ints(0..n as i64), f::unit(n), column(0..n as u64), Diffs::from_frame(diffs),
        );
        let read = chunk.full();
        let bytes: usize = [read.keys(), read.vals(), read.times().frame(), read.diff_column()].map(|frame| frame.encoded().unwrap().len()).iter().sum();
        assert!(bytes > 40 * n);
        assert_eq!(chunk.weight(), bytes.div_ceil(40));
    }

    #[test]
    fn product_corrections_through_sort_merge_and_advance() {
        let diffs = |counts: &[i64], amounts: &[i64]| {
            Diffs::from_frame(f::product(vec![f::ints(counts.iter().copied()), f::ints(amounts.iter().copied())]))
        };
        let chunk = |keys: Vec<u64>, times: &[u64], counts: &[i64], amounts: &[i64]| {
            CorgiChunk::from_columns(ints(keys), f::unit(times.len()), column(times.iter().copied()), diffs(counts, amounts))
        };
        // Key 1 has (2, 10) at time 0 and (1, 7) at time 1. Retract
        // both counts at time 0 and remove key 2 entirely in the merge.
        let mut left = VecDeque::from([chunk(vec![2, 1, 1, 1], &[0, 1, 0, 0], &[1, 1, 1, 1], &[3, 7, 4, 6])]);
        let mut right = VecDeque::from([chunk(vec![1, 2], &[0, 0], &[-2, -1], &[-12, -3])]);
        let mut merged = VecDeque::new();
        CorgiChunk::merge(&mut left, &mut right, &mut merged);
        assert!(left.is_empty() && right.is_empty());
        assert_eq!(merged.len(), 1);
        let read = merged[0].full();
        assert_eq!(lane(read.keys()), [1, 1]);
        assert_eq!(read.diff_column(), diffs(&[0, 1], &[-2, 7]).frame());
        drop(read);

        let mut advanced = VecDeque::new();
        CorgiChunk::advance(&mut merged, Antichain::from_elem(host_time(2)).borrow(), true, &mut advanced);
        assert_eq!(advanced.len(), 1);
        let read = advanced[0].full();
        assert_eq!(read.times().to_vec(), [host_time(2)]);
        assert_eq!(read.diff_column(), diffs(&[1], &[5]).frame());
    }

    #[test]
    fn sort_sums_permuted_byte_diffs() {
        let bytes = Diffs::from_frame(corgi::build(|h| h.u8(vec![1, 7, 255])).unwrap());
        let chunk = CorgiChunk::from_columns(
            f::ints([2, 1, 2]), f::unit(3), column([0u64; 3]), bytes,
        );
        assert_eq!(chunk.full().diffs().as_ref(), &[7, 256]);
    }

    #[test]
    fn compact_diffs_in_merge_and_advance() {
        let bytes = || Diffs::from_frame(corgi::build(|h| h.u8(vec![1, 255])).unwrap());
        // The normal ingestion sort emits fresh sums. Start with already
        // ordered columns so the merge and advance kernels see the bytes.
        let make = |diffs| CorgiChunk::from_indexed(Indexed::new(
            f::ints([1, 1]), f::unit(2), column([0u64, 1]), diffs,
        ));
        let mut left = VecDeque::from([make(bytes())]);
        let mut right = VecDeque::from([make(vec![-1, i64::MAX].into())]);
        let mut out = VecDeque::new();
        CorgiChunk::merge(&mut left, &mut right, &mut out);
        assert_eq!(out[0].full().diffs().as_ref(), &[i64::MAX.wrapping_add(255)]);

        let mut input = VecDeque::from([make(bytes())]);
        out.clear();
        CorgiChunk::advance(&mut input, Antichain::from_elem(host_time(1)).borrow(), true, &mut out);
        assert_eq!(out[0].full().diffs().as_ref(), &[256]);
    }

    #[test]
    fn merge_copies_mixed_width_ranges_and_cancels_the_overlap() {
        let make = |keys: [i64; 3], diffs| CorgiChunk::from_indexed(Indexed::new(
            f::ints(keys), f::unit(3), column([0u64; 3]), diffs,
        ));
        let bytes = Diffs::from_frame(corgi::build(|h| h.u8(vec![255, 2, 3])).unwrap());
        let mut left = VecDeque::from([make([1, 2, 5], bytes)]);
        let mut right = VecDeque::from([make([3, 4, 5], vec![-4, 500, -3].into())]);
        let mut out = VecDeque::new();
        CorgiChunk::merge(&mut left, &mut right, &mut out);
        assert!(left.is_empty() && right.is_empty());
        assert_eq!(out.len(), 1);
        let read = out[0].full();
        assert_eq!(lane(read.keys()), &[1, 2, 3, 4]);
        assert_eq!(read.diffs().as_ref(), &[255, 2, -4, 500]);
    }

    #[test]
    fn advance_owned_and_shared_nested_times_matches_reference() {
        use differential_dataflow::lattice::Lattice;
        let time = |outer, coords: &[u64]| crate::server::host_point(std::iter::once(outer).chain(coords.iter().copied())).unwrap();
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
                        Times::new(&rows.iter().map(|r| r.1.clone()).collect::<Vec<_>>(), 3), rows.iter().map(|r| r.2).collect(),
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
                        let chunk = chunk.full();
                        let keys = lane(chunk.keys());
                        let vals = lane(chunk.vals());
                        for i in 0..chunk.times().len() {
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
    fn advance_moves_chunks_ahead_of_the_first_change() {
        // One (key, value) across four chunks. Only the third time changes, and it meets the fourth.
        let times = [[1, 2, 3], [2, 1, 4], [3, 2, 0], [3, 2, 1]].map(|t| crate::server::host_point(t).unwrap());
        let chunks = times.clone().map(|time| CorgiChunk::from_columns(
            ints(vec![7]), ints(vec![8]), Times::constant(&time, 3, 1), vec![5i64].into()));
        let frontier = Antichain::from_elem(crate::server::host_point([1, 1, 1]).unwrap());
        let (mut input, mut out) = (VecDeque::from(chunks.clone()), VecDeque::new());
        CorgiChunk::advance(&mut input, frontier.borrow(), true, &mut out);
        assert!(input.is_empty());
        assert_eq!(out.len(), 3);
        assert!((0..2).all(|i| Rc::ptr_eq(&out[i].entry, &chunks[i].entry)));
        let last = out[2].full();
        assert_eq!((last.times().len(), last.times().get(0), last.diffs()[0]), (1, times[3].clone(), 10));
    }

    #[test]
    fn extract_moves_whole_structured_chunks() {
        let source = CorgiChunk::from_columns(ints(vec![0, 0, 1, 1]),
            build(|h| { let v = h.i64(vec![7, 7, 8, 8]); h.list_stride(1, 4, v).unwrap() }).unwrap(),
            column([0u64, 1, 2, 3]), vec![1i64, -1, 2, -3].into());
        let read = source.full();
        for frontier in [0, 2, 4].map(host_time) {
            for initial in [0, 5].map(host_time) {
                let mut input = VecDeque::from([source.clone()]);
                let (mut keep, mut ship) = (VecDeque::new(), VecDeque::new());
                let mut residual = Antichain::from_elem(initial.clone());
                let mut expected = residual.clone();
                for row in 0..source.len_() {
                    if read.times().get(row) >= frontier { expected.insert(read.times().get(row)); }
                }
                CorgiChunk::extract(&mut input, AntichainRef::new(std::slice::from_ref(&frontier)),
                    &mut residual, &mut keep, &mut ship);
                assert!(input.is_empty());
                assert_eq!(residual, expected);
                for (output, kept) in [(&keep, true), (&ship, false)] {
                    let selected: Vec<_> = (0..source.len_())
                        .filter(|&row| (read.times().get(row) >= frontier) == kept).collect();
                    assert_eq!(output.len(), usize::from(!selected.is_empty()));
                    if let Some(chunk) = output.front() {
                        assert_eq!(chunk.len_(), selected.len());
                        let rows: Vec<_> = (0..chunk.len_()).collect();
                        let chunk = chunk.full();
                        let mut h = Heap::new();
                        let (a,b) = (chunk.rows(&mut h), read.rows(&mut h));
                        if let Some(i) = h.equal_idx(&a, &b, &rows, &selected).iter().position(|&d| d != 0) {
                            panic!("extracted row {i} differs from source row {}", selected[i]);
                        }
                        for (row, &original) in selected.iter().enumerate() {
                            assert_eq!(chunk.times().get(row), read.times().get(original));
                            assert_eq!(chunk.diffs()[row], read.diffs()[original]);
                        }
                        if selected.len() == source.len_() {
                            assert!(Rc::ptr_eq(&source.entry, &chunk.0));
                        } else {
                            assert!(!Rc::ptr_eq(&source.entry, &chunk.0));
                        }
                    }
                }
            }
        }
        let mut input = VecDeque::from([CorgiChunk::default()]);
        let (mut keep, mut ship) = (VecDeque::new(), VecDeque::new());
        let mut residual = Antichain::from_elem(host_time(5));
        CorgiChunk::extract(&mut input, AntichainRef::new(&[host_time(0)]), &mut residual, &mut keep, &mut ship);
        assert!(input.is_empty() && keep.is_empty() && ship.is_empty());
        assert_eq!(residual, Antichain::from_elem(host_time(5)));
    }

    /// `extract` must split rows at the frontier and extend the residual with exactly the kept
    /// times, whether a chunk is kept whole, shipped whole, or split.
    #[test]
    fn extract_matches_owned_times_for_whole_and_split_chunks() {
        let time = |outer, coords: &[u64]| crate::server::host_point(std::iter::once(outer).chain(coords.iter().copied())).unwrap();
        let times = [time(0, &[]), time(1, &[2]), time(2, &[0, 3]), time(1, &[4, 1]), time(3, &[1])];
        let frontiers = [Antichain::new(), Antichain::from_elem(time(0, &[])), Antichain::from_elem(time(1, &[1])),
                         Antichain::from(vec![time(1, &[3]), time(2, &[0, 1])]), Antichain::from_elem(time(9, &[]))];
        for frontier in &frontiers {
            for size in [1, 2, times.len()] {
                let chunks: Vec<_> = (0..times.len()).collect::<Vec<_>>().chunks(size).map(|rows| CorgiChunk::from_columns(
                    ints(rows.iter().map(|&r| r as u64).collect()), ints(vec![0; rows.len()]),
                    Times::new(&rows.iter().map(|&r| times[r].clone()).collect::<Vec<_>>(), 3), vec![1i64; rows.len()].into(),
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
                    let mut actual: Vec<Time> = chunks.iter().flat_map(|c| c.full().times().to_vec()).collect();
                    let mut expected: Vec<Time> = times.iter().filter(|t| frontier.less_equal(t) == beyond).cloned().collect();
                    actual.sort(); expected.sort();
                    assert_eq!(actual, expected, "frontier={frontier:?}, size={size}, beyond={beyond}");
                }
            }
        }
    }

    /// Build a single sorted+consolidated CorgiChunk from u64 (key,val,time,diff) rows.
    fn chunk(rows: &[((u64, u64), u64, i64)]) -> CorgiChunk {
        // Sort + consolidate by ((k,v),t) so a chunk is a legal sorted run.
        let mut m: BTreeMap<((u64, u64), u64), i64> = BTreeMap::new();
        for &(kv, t, d) in rows { *m.entry((kv, t)).or_insert(0) += d; }
        m.retain(|_, d| *d != 0);
        let keys = ints(m.keys().map(|((k, _), _)| *k).collect());
        let vals = ints(m.keys().map(|((_, v), _)| *v).collect());
        let times = column(m.keys().map(|(_, t)| *t));
        let diffs = m.values().copied().collect();
        CorgiChunk::from_columns(keys, vals, times, diffs)
    }

    fn read_batch(b: &ChunkBatch<CorgiChunk>) -> BTreeMap<((u64, u64), Time), i64> {
        let mut m = BTreeMap::new();
        for ch in &b.chunks {
            let ch = ch.full();
            let ks = lane(ch.keys());
            let vs = lane(ch.vals());
            for i in 0..ch.times().len() { *m.entry(((ks[i], vs[i]), ch.times().get(i))).or_insert(0) += ch.diffs()[i]; }
        }
        m.retain(|_, d| *d != 0);
        m
    }

    fn reference(u1: &[((u64, u64), u64, i64)], u2: &[((u64, u64), u64, i64)], f: u64) -> BTreeMap<((u64, u64), Time), i64> {
        let mut m = BTreeMap::new();
        for u in u1.iter().chain(u2) { *m.entry((u.0, host_time(u.1.max(f)))).or_insert(0) += u.2; } // advance_by on one coordinate = max
        m.retain(|_, d| *d != 0);
        m
    }

    /// Cut a consolidated set into a batch of small chunks (globally sorted; groups straddle).
    fn batch(rows: &[((u64, u64), u64, i64)], sz: usize) -> ChunkBatch<CorgiChunk> {
        let mut m: BTreeMap<((u64, u64), u64), i64> = BTreeMap::new();
        for &(kv, t, d) in rows { *m.entry((kv, t)).or_insert(0) += d; }
        m.retain(|_, d| *d != 0);
        let all: Vec<((u64, u64), u64, i64)> = m.into_iter().map(|((kv, t), d)| (kv, t, d)).collect();
        let chunks: Vec<_> = all.chunks(sz.max(1)).map(chunk).collect();
        ChunkBatch::new(chunks)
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
            let frontier = Antichain::from_elem(host_time(f));

            let mut merger = ChunkBatchMerger::new(&s1, &s2, frontier.borrow());
            loop {
                let mut fuel = 1isize; // tiny → many yields, each settling
                merger.work(&s1, &s2, &mut fuel);
                if fuel > 0 { break; }
            }
            let result = merger.done();
            let chunks: &[CorgiChunk] = result.as_ref().map_or(&[], |b| &b.chunks[..]);
            assert!(is_graded(chunks), "ungraded: {:?}", chunks.iter().map(Chunk::len).collect::<Vec<_>>());
            let want = reference(&u1, &u2, f);
            // A merge that cancels to nothing reports an absent payload.
            assert_eq!(result.is_none(), want.is_empty(), "absence must track emptiness\nu1={u1:?}\nu2={u2:?}\nf={f}");
            assert_eq!(result.as_ref().map_or_else(BTreeMap::new, read_batch), want, "u1={u1:?}\nu2={u2:?}\nf={f}");
        }
    }

    #[test]
    fn split_and_reassemble_a_column() {
        let mut h = Heap::new();
        let a = h.i64(vec![1, 1, 2, 4]);
        // Copy rows 1..3 as one range at every level.
        let middle = h.gather_spans(&[&a], &[0], &[1], Lens::All(2));
        assert_eq!(&*h.ints(&middle), &[1, 2]);
        let blocks = [
            h.gather_spans(&[&a], &[0], &[0], Lens::All(1)),
            h.gather_spans(&[&a], &[0], &[1], Lens::All(3)),
        ];
        let b = h.gather_spans(&[&blocks[0], &blocks[1]], &[0, 1], &[0, 0], Lens::Each(&[1, 3]));
        assert_eq!(&*h.ints(&b), &*h.ints(&a));
    }

    #[test]
    fn stable_sort_starts_a_run_at_each_segment_even_across_ties() {
        let mut h = Heap::new();
        let v = h.i64(vec![3, 1, 3, 5, 2, 5, 5]);
        assert_eq!(h.sort_segments(&v, &[]),
            (vec![1, 4, 0, 2, 3, 5, 6], vec![true, true, true, false, true, false, false]));
        assert_eq!(h.sort_segments(&v, &[3, 7]),
            (vec![1, 0, 2, 4, 3, 5, 6], vec![true, true, false, true, true, false, false]));
        let two = h.i64(vec![3, 3]);
        assert_eq!(h.sort_segments(&two, &[1, 1, 2]).1, [true, true]);
    }
}
