//! The corgi join: DD's [`JoinTactic`], over corgi chunks.
//!
//! # The algorithm, with times as columns of integers
//!
//! A join has no schedule to work out: every pair of rows with one key, one from each input,
//! is one output row, at the join of the two times and with the product of the two diffs.
//! The only time operation is the coordinate-wise max.
//!
//! Steps marked `[call]` are calls into the columnar framework, each made once for all the keys
//! at hand.
//!
//! ```text
//! prep(input 0, input 1, fresh, meet):          -- the fresh input's times are at or beyond meet
//!
//!   1. FRAME
//!      floor = meet ∨ since                      -- every row's time reads as (stored ∨ floor)
//!      the input with fewer rows gives the keys  -- only a key both inputs hold has pairs
//!      the keys are taken a BLOCK at a time, in order: the next keys of that input, up to a
//!        bound on the rows of each of its chunks, cut where no chunk holds a lesser key unread
//!      find each of the block's keys in each chunk of both inputs, among the rows no earlier
//!        block reached                           -- as row ranges; nothing is copied
//!      go by windows of the block's keys, bounded by the rows they hold
//!
//!   2. SIDES: per input, the window's rows by key, as runs of rows in their chunks
//!      a key whose rows cannot merge keeps them: one row, or rows of one sign whose values the
//!        projection reads whole
//!      any other key: [call: gather] the times, join them with floor a lane at a time,
//!        [call: sort by (key, value read, time)], sum the diffs of equal rows, drop zeros
//!                                                -- "value read" is what the projection reads
//!      a key with no row left on either side produces nothing
//!
//!   3. PAIRS: per key, each row of side 0 with each row of side 1, as where the two rows are
//!      and the diff of each
//!      under an identifier that holds several real keys: [call: equal rows] the two real keys
//!        of each pair, and keep the pairs where they are equal
//!      stop at a bound on pairs, and resume there on the next call
//!
//!   4. diff = diff 0 * diff 1, in one pass
//!      time = time 0 ∨ time 1 ∨ floor: [call: gather] each side's times, then the max, a lane
//!        at a time
//!      [call: gather] the key and the two values of each pair
//!      [call: projection] over all pairs
//!      yield the rows with their times and diffs
//! ```
//!
//! # What must hold
//!
//! * Step 2 is an economy, not a requirement: without it the output is the same once consolidated.
//!   It may only merge rows the projection cannot tell apart, at equal times as read.
//! * An identifier that holds several real keys is not netted, and its pairs are kept only where
//!   the two real keys are equal.
//!
//! # What it costs
//!
//! * A block holds its keys, and one row range for each key in each chunk that has it. Its keys
//!   are at most [`BLOCK`] rows of each chunk of the input that gives them, and one key's rows
//!   more. Nothing is held for the keys beyond the block.
//! * Each chunk's rows are passed once, in order, over all the blocks.
//! * A key with `n0` and `n1` rows after step 2 yields `n0 * n1` pairs.
//!   Reading times as of `floor` collapses the history of the input that is not fresh, but the
//!   fresh input's own times stay apart.
//! * A key with [`LONG`] rows or more on both sides, some of which may cancel, is instead replayed
//!   in time order with netting as it goes, by DD's [`bilinear_wave`], so that its work follows
//!   its netted accumulations. That is the one place here that builds time values.
//!
//! # Known limits
//!
//! * A replayed key's pairs are all formed before any is yielded, so that key's output is held
//!   at once, whatever the bound on pairs.
//! * A replayed key costs one sort of its own, on each side.

use std::borrow::Cow;
use std::ops::Range;
use std::rc::Rc;

use differential_dataflow::operators::int_proxy::join::bilinear_wave;
use differential_dataflow::operators::join::{Fresh, JoinTactic};
use differential_dataflow::operators::ValueHistory;
use differential_dataflow::trace::chunk::ChunkBatch;

use corgi::arrange::{equal_idx, gather_lanes, sort_blocks};
use corgi::{shape_of_value, Demand, Graph, NumOp, Shape, Value as CValue};

use crate::ir::{Diff, Lambda};
use crate::lambda::compile_projection;
use crate::runtime::chunk::{colliding_keys, consolidate_runs, ident, key_is_hashed, recover_key_ref, CorgiChunk};
use crate::runtime::col_times::{held_coordinates, ColTime, ColTimes, TimesBuilder};
use crate::runtime::container::CorgiContainer;
use crate::runtime::reduce::Matches;
use crate::runtime::search::matching_ranges;

type CBatch<T> = Rc<ChunkBatch<CorgiChunk<T, Diff>>>;

/// Rows of each chunk of the input that gives the keys, per block of keys. Small under test, so
/// that small inputs take many blocks; likewise the two bounds below.
const BLOCK: usize = if cfg!(test) { 3 } else { 1 << 16 };
/// Rows of both inputs per window of keys.
const WINDOW: usize = if cfg!(test) { 4 } else { 1 << 16 };
/// Pairs per output container.
const PAIRS: usize = if cfg!(test) { 7 } else { 1 << 18 };
/// A key with this many rows on both sides, some of which may cancel, is replayed in time order.
const LONG: usize = 16;

/// A join over corgi chunks.
pub(crate) struct CorgiJoinTactic<T> {
    /// The projection, narrowed to what it reads, and what that is.
    projection: Rc<(Graph<NumOp>, Reads<3>)>,
    /// Both inputs are read as of this time, one coordinate for each lane.
    since: Vec<i64>,
    _t: std::marker::PhantomData<T>,
}

/// What a projection reads from the columns gathered for each match.
pub(super) struct Reads<const N: usize> {
    /// Each input's demand, applied to its columns before gathering.
    pub(super) columns: [Demand; N],
    /// Once gathered, retained inputs are taken whole; unread inputs are dropped.
    pub(super) argument: Demand,
    /// The shape the narrowed graph takes.
    pub(super) shape: Shape,
}

impl<const N: usize> Reads<N> {
    pub(super) fn new(demand: Demand, input: &Shape) -> Self {
        let shape = demand.projected_shape(input).expect("a demand on the join's input");
        let Demand::Prod(parts) = &demand else {
            return Reads { columns: std::array::from_fn(|_| demand.clone()), argument: demand, shape };
        };
        let columns = parts.clone().try_into().expect("one demand per input column");
        let argument = Demand::Prod(parts.iter().map(|part| if *part == Demand::None { Demand::None } else { Demand::All }).collect());
        Reads { columns, argument, shape }
    }
}

/// Borrow whole columns; projecting partial ones shares their leaves and costs only their shape.
pub(super) fn demanded<'a>(demand: &Demand, cols: impl Iterator<Item = &'a CValue>) -> Vec<Cow<'a, CValue>> {
    if *demand == Demand::None { return Vec::new(); }
    cols.map(|col| match demand {
        Demand::All => Cow::Borrowed(col),
        _ => Cow::Owned(demand.project(col.clone()).expect("the join column's demand")),
    }).collect()
}

/// The block's exclusive identifier bound: for each chunk with more than `budget` rows left,
/// take the identifier `budget` rows in and bump past its whole run, then choose the least of
/// those bounds. A chunk may therefore contribute `budget + run length` rows rather than obeying
/// a hard cap; the expansion is what keeps one identifier wholly within one block. `None` when no
/// chunk is over budget — the block runs to the end and the walk is exhausted.
///
/// This is the whole point of a totally ordered identifier: the block's extent is decided by
/// reading ONE value per chunk, before anything is read in bulk, so each chunk can then be
/// read exactly once over exactly the rows the block needs. Deciding it the other way round —
/// read a fixed number of rows, then discover how far the block can reach — leaves whatever
/// was read past the bound to be discarded and read again next block, and the further apart
/// the chunks' key densities are, the more that is.
fn block_horizon<T: ColTime>(chunks: &[&CorgiChunk<T, Diff>], starts: &[usize], budget: usize) -> Option<i64> {
    let mut horizon: Option<i64> = None;
    for (c, &s) in chunks.iter().zip(starts) {
        let lane = ident(c.keys());
        if lane.len() - s <= budget {
            continue;
        }
        // Past the whole run of the identifier at the budget, so the block ends at a key
        // boundary. `None` on overflow means nothing can exceed it: run to the end.
        let Some(bound) = lane[s + budget].checked_add(1) else { continue };
        horizon = Some(horizon.map_or(bound, |h: i64| h.min(bound)));
    }
    horizon
}

impl<T: ColTime> CorgiJoinTactic<T> {
    /// A join by a projection over inputs of the key's and both values' shapes, both read as of
    /// `since`, with times of `width` lanes. A type error is a panic with corgi's message: install
    /// type-checked the program, so it is not reached.
    pub(crate) fn new(projection: &Lambda, [k, v0, v1]: [Shape; 3], since: T, width: usize) -> Self {
        let compiled = compile_projection(projection, &[k.clone(), v0.clone(), v1.clone()])
            .unwrap_or_else(|e| panic!("join projection: type error at shapes ({k}, {v0}, {v1}): {e}"));
        let input = Shape::Prod(vec![k, v0, v1]);
        let narrowed = corgi::narrow(compiled, &Demand::All)
            .unwrap_or_else(|e| panic!("join projection: narrowing a compiled graph at {input}: {e}"));
        CorgiJoinTactic { projection: Rc::new((narrowed.graph, Reads::new(narrowed.input, &input))), since: held_coordinates(&since, width), _t: std::marker::PhantomData }
    }
}

impl<T: ColTime> JoinTactic<T, CBatch<T>, CBatch<T>, CorgiContainer<T, Diff>> for CorgiJoinTactic<T> {
    fn prep(&mut self, input0: Vec<CBatch<T>>, input1: Vec<CBatch<T>>, _fresh: Fresh, meet: T) -> Box<dyn Iterator<Item = CorgiContainer<T, Diff>>> {
        // The join of `meet` and `since`, lane by lane.
        let floor = held_coordinates(&meet, self.since.len()).into_iter().zip(&self.since).map(|(m, &s)| m.max(s)).collect();
        Box::new(Unit { projection: Rc::clone(&self.projection), batches: [input0, input1], floor, cursor: None, found: None, next: 0, window: None })
    }
}

/// One call's work: the join of two lists of batches, a window of keys at a time.
struct Unit<T: ColTime> {
    projection: Rc<(Graph<NumOp>, Reads<3>)>,
    batches: [Vec<CBatch<T>>; 2],
    /// Every time is read as its join with this, which has one coordinate for each lane.
    floor: Vec<i64>,
    /// The input that gives the keys, and for each input and each chunk of it, the first row
    /// that no block has reached; set by the first call.
    cursor: Option<(usize, [Vec<usize>; 2])>,
    /// The block at hand: its keys, where each input's chunks hold them, and how many rows of
    /// both inputs each key has.
    found: Option<(Vec<i64>, [Matches; 2], Vec<usize>)>,
    /// The first key of the block that is in no window yet.
    next: usize,
    window: Option<Window<T>>,
}

/// A window's rows, and how far its pairs have been yielded.
struct Window<T> {
    sides: [Side; 2],
    /// The keys of the window that hold several real keys; empty when none do.
    colliding: Vec<bool>,
    /// The next pair: a key, and for each side a piece and a row of it.
    at: (usize, [usize; 2], [usize; 2]),
    /// The pairs of the keys that were replayed, yielded before the rest.
    replayed: Pairs<ColTimes<T>>,
}

/// Pairs with their times and diffs written out: for each side, where each pair's row is; each
/// pair's diff; and the pairs' times, as they are built and once built.
struct Pairs<Times> {
    tags: [Vec<usize>; 2],
    offsets: [Vec<usize>; 2],
    diffs: Vec<Diff>,
    times: Times,
    /// How many have been yielded.
    next: usize,
}

impl<T> Pairs<TimesBuilder<T>> {
    fn new(width: usize) -> Self {
        Pairs { tags: Default::default(), offsets: Default::default(), diffs: Vec::new(), times: TimesBuilder::new(width), next: 0 }
    }
    fn finish(self) -> Pairs<ColTimes<T>> {
        let Pairs { tags, offsets, diffs, times, next } = self;
        Pairs { tags, offsets, diffs, times: times.finish(), next }
    }
}

/// Replay key `k`, long on both sides, in time order, netting as it goes, and take its rows
/// out of `sides`.
///
/// Every pair of a key's rows is one output row, so a key with long histories on both sides
/// would yield their product. DD's [`bilinear_wave`] instead steps through both histories by
/// time, and nets each side's rows that the other side's remaining times cannot tell apart, so
/// the work follows the netted accumulations. It works on time values and on names for values:
/// here a value's name is its rank among the key's values as read, by one sort.
fn replay<T: ColTime>(chunks: &[Vec<&CorgiChunk<T, Diff>>; 2], sides: &mut [Side; 2], k: usize, floor: &[i64], reads: &[Demand], pairs: &mut Pairs<TimesBuilder<T>>) {
    let width = floor.len();
    // Per side: the history, and a row holding each named value.
    let mut histories = [ValueHistory::<u64, T, Diff>::new(), ValueHistory::new()];
    let mut named: [Vec<(usize, usize)>; 2] = [Vec::new(), Vec::new()];
    for side in 0..2 {
        let (mut tags, mut offsets, mut diffs) = (Vec::new(), Vec::new(), Vec::new());
        for &(chunk, start, end, diff) in &sides[side].pieces[sides[side].starts[k]..sides[side].starts[k + 1]] {
            tags.extend(std::iter::repeat_n(chunk, end - start));
            offsets.extend(start..end);
            if diff != 0 { diffs.extend(std::iter::repeat_n(diff, end - start)); } else { diffs.extend_from_slice(&chunks[side][chunk].diffs()[start..end]); }
        }
        // Rows in value order, so that equal values are together and take one name.
        let (order, groups) = if reads[side + 1] == Demand::None { ((0..tags.len()).collect(), vec![0; tags.len()]) } else {
            let values = demanded(&reads[side + 1], chunks[side].iter().map(|chunk| chunk.vals()));
            sort_blocks(&[], &gather_lanes(&values.iter().map(|column| Some(&**column)).collect::<Vec<_>>(), &tags, &offsets))
        };
        // The rows' times as read: [call: gather] from the chunks, then joined with the floor, a
        // lane at a time. DD's history holds owned times, which are built from this column.
        let mut times = ColTimes::gather_from(&chunks[side].iter().map(|chunk| chunk.times()).collect::<Vec<_>>(), &tags, &offsets).padded(width);
        times.join_constant(floor);
        let names = &mut named[side];
        let edits = order.iter().enumerate().map(|(q, &row)| {
            if q == 0 || groups[q] != groups[q - 1] { names.push((tags[row], offsets[row])); }
            (names.len() as u64 - 1, times.get(row), diffs[row])
        });
        histories[side].load_iter(edits, None);
        // The key's rows are spoken for.
        let held = sides[side].starts[k]..sides[side].starts[k + 1];
        for piece in &mut sides[side].pieces[held] { *piece = (0, 0, 0, 0); }
    }
    let [left, right] = &mut histories;
    bilinear_wave(left, right, |name0, name1, time: T, diff: Diff| {
        for (side, name) in [name0, name1].into_iter().enumerate() {
            let (tag, offset) = named[side][name as usize];
            pairs.tags[side].push(tag);
            pairs.offsets[side].push(offset);
        }
        pairs.diffs.push(diff);
        pairs.times.push(&time);
    });
}

/// One input's rows for a window, by key, as pieces.
///
/// A piece is a run of rows in one chunk. Rows are not copied out of their chunks: a key whose
/// rows cannot merge has the runs the search found. A netted key has one piece to a surviving
/// row, with the diff its rows summed to.
struct Side {
    /// Key `k` has pieces `starts[k]..starts[k + 1]`.
    starts: Vec<usize>,
    /// A chunk, its rows `start..end`, and their diff; zero where each row's is as its chunk has it.
    pieces: Vec<(usize, usize, usize, Diff)>,
}

/// The chunks of some batches that hold rows, in order.
fn chunks_of<T: ColTime>(batches: &[CBatch<T>]) -> Vec<&CorgiChunk<T, Diff>> {
    batches.iter().flat_map(|batch| batch.chunks.iter()).filter(|chunk| !chunk.diffs().is_empty()).collect()
}

/// The part of one chunk's matches that is of the keys `window`.
fn part<'a>(found: &'a [(usize, Range<usize>)], window: &Range<usize>) -> &'a [(usize, Range<usize>)] {
    &found[found.partition_point(|m| m.0 < window.start)..found.partition_point(|m| m.0 < window.end)]
}

impl Side {
    /// The rows `chunks` hold at `found` for the keys of `window` that `common` marks. A key
    /// whose rows can merge is netted by the value the projection reads, `demand`, and its time
    /// as read, at or after `floor`, one coordinate for each lane. The keys `colliding` marks are
    /// left as they are.
    fn new<T: ColTime>(chunks: &[&CorgiChunk<T, Diff>], found: &Matches, window: &Range<usize>, common: &[bool], floor: &[i64], demand: &Demand, colliding: &[bool]) -> Self {
        let keys = window.len();
        let mut starts = vec![0; keys + 1];
        for (key, _) in found.iter().flat_map(|found| part(found, window)) {
            if common[key - window.start] { starts[key - window.start + 1] += 1; }
        }
        for k in 0..keys { starts[k + 1] += starts[k]; }
        let mut next = starts.clone();
        let mut pieces = vec![(0, 0, 0, 0); starts[keys]];
        for (chunk, found) in found.iter().enumerate() {
            for (key, rows) in part(found, window) {
                let k = key - window.start;
                if !common[k] { continue; }
                pieces[next[k]] = (chunk, rows.start, rows.end, 0);
                next[k] += 1;
            }
        }
        let side = Side { starts, pieces };
        // A key is netted only if it can have rows to merge: several rows, and either diffs of
        // both signs, which may cancel, or values the projection reads in part, which may then
        // be equal as read. Rows of one sign with distinct values would all survive.
        let partial = *demand != Demand::All;
        let several: Vec<bool> = (0..keys).map(|k| {
            let pieces = &side.pieces[side.starts[k]..side.starts[k + 1]];
            if pieces.iter().map(|piece| piece.2 - piece.1).sum::<usize>() < 2 || colliding.get(k).copied().unwrap_or(false) { return false; }
            let diffs = || pieces.iter().flat_map(|&(chunk, start, end, _)| &chunks[chunk].diffs()[start..end]);
            partial || (diffs().any(|diff| *diff > 0) && diffs().any(|diff| *diff < 0))
        }).collect();
        if !several.contains(&true) { return side; }
        // The rows to net, with their keys.
        let (mut labels, mut tags, mut offsets) = (Vec::new(), Vec::new(), Vec::new());
        for k in (0..keys).filter(|k| several[*k]) {
            for &(chunk, start, end, _) in &side.pieces[side.starts[k]..side.starts[k + 1]] {
                labels.extend(std::iter::repeat_n(k as u64, end - start));
                tags.extend(std::iter::repeat_n(chunk, end - start));
                offsets.extend(start..end);
            }
        }
        // Sort by the value read, then the time as read. The times only need to group.
        let mut columns = Vec::with_capacity(2);
        if *demand != Demand::None {
            let values = demanded(demand, chunks.iter().map(|chunk| chunk.vals()));
            columns.push(gather_lanes(&values.iter().map(|column| Some(&**column)).collect::<Vec<_>>(), &tags, &offsets));
        }
        // The times as read: [call: gather] from the chunks, then joined with the floor, a lane at
        // a time. A lane the chunks lack would be the floor's alone in every row, and groups nothing.
        let mut times = ColTimes::gather_from(&chunks.iter().map(|chunk| chunk.times()).collect::<Vec<_>>(), &tags, &offsets);
        times.join_constant(floor);
        columns.push(times.value());
        let (perm, groups) = sort_blocks(&labels, &CValue::Prod(columns));
        // Sum the diffs of equal rows, and drop zeros, in one pass over the groups.
        let diffs: Vec<Diff> = tags.iter().zip(&offsets).map(|(&chunk, &row)| chunks[chunk].diffs()[row]).collect();
        let (kept, sums) = consolidate_runs(&perm, &groups, &diffs);
        // Rebuild the side, key by key: a netted key's surviving rows, or the key's pieces. The
        // surviving rows are in sorted order, and so by key.
        let mut netted = Side { starts: vec![0], pieces: Vec::new() };
        let mut s = 0;
        for k in 0..keys {
            if several[k] {
                while s < kept.len() && labels[kept[s]] == k as u64 {
                    let row = kept[s];
                    netted.pieces.push((tags[row], offsets[row], offsets[row] + 1, sums[s]));
                    s += 1;
                }
            } else {
                netted.pieces.extend_from_slice(&side.pieces[side.starts[k]..side.starts[k + 1]]);
            }
            netted.starts.push(netted.pieces.len());
        }
        netted
    }
}

impl<T: ColTime> Unit<T> {
    /// Gather the next window's rows; `false` when the keys are exhausted.
    fn advance(&mut self) -> bool {
        let chunks = [chunks_of(&self.batches[0]), chunks_of(&self.batches[1])];
        if chunks[0].is_empty() || chunks[1].is_empty() { return false; }
        // The input with fewer rows gives the keys: a key the other input alone holds has no
        // pairs, and need not be looked at.
        let (driver, starts) = self.cursor.get_or_insert_with(|| {
            let rows = |side: usize| chunks[side].iter().map(|chunk| chunk.diffs().len()).sum::<usize>();
            (if rows(0) <= rows(1) { 0 } else { 1 }, [vec![0; chunks[0].len()], vec![0; chunks[1].len()]])
        });
        if self.found.as_ref().is_none_or(|(keys, ..)| self.next >= keys.len()) {
            // The next block: the keys below a bound that some chunk of the driving input sets,
            // a block's rows in. Each chunk of both inputs is read from where the last block
            // stopped, up to that bound.
            let horizon = block_horizon(&chunks[*driver], &starts[*driver], BLOCK);
            let ends = [0, 1].map(|side| chunks[side].iter().zip(&starts[side]).map(|(chunk, &start)| {
                let lane = ident(chunk.keys());
                horizon.map_or(lane.len(), |horizon| start + lane[start..].partition_point(|id| *id < horizon))
            }).collect::<Vec<_>>());
            // One chunk holds its keys in order; several are sorted together.
            let mut parts = chunks[*driver].iter().zip(starts[*driver].iter().zip(&ends[*driver])).map(|(chunk, (&start, &end))| &ident(chunk.keys())[start..end]).filter(|part| !part.is_empty());
            let mut keys: Vec<i64> = parts.next().map_or(Vec::new(), |part| part.to_vec());
            let mut several = false;
            for part in parts {
                keys.extend_from_slice(part);
                several = true;
            }
            if several { keys.sort_unstable(); }
            keys.dedup();
            if keys.is_empty() { return false; }
            let mut scratch = Vec::new();
            let found = [0, 1].map(|side| chunks[side].iter().enumerate().map(|(chunk, held)| {
                let (start, end) = (starts[side][chunk], ends[side][chunk]);
                let mut found = Vec::new();
                matching_ranges(&keys, &ident(held.keys())[start..end], &mut scratch, &mut found);
                for (_, rows) in &mut found { *rows = rows.start + start..rows.end + start; }
                found
            }).collect::<Matches>());
            *starts = ends;
            let mut held = vec![0; keys.len()];
            for (key, rows) in found.iter().flatten().flatten() { held[*key] += rows.len(); }
            self.found = Some((keys, found, held));
            self.next = 0;
        }
        let (keys, found, held) = self.found.as_ref().expect("set above");
        // The next keys, until they hold the window's rows. A key is never split.
        let (mut end, mut rows) = (self.next, 0);
        while end < keys.len() && rows < WINDOW {
            rows += held[end];
            end += 1;
        }
        let window = self.next..end;
        self.next = end;

        // Only a key with rows in both inputs has pairs.
        let mut common = vec![true; window.len()];
        for found in found.iter() {
            let mut present = vec![false; window.len()];
            for (key, _) in found.iter().flat_map(|found| part(found, &window)) { present[key - window.start] = true; }
            for (common, present) in common.iter_mut().zip(present) { *common &= present; }
        }
        let colliding = if chunks.iter().flatten().any(|chunk| key_is_hashed(chunk.keys())) {
            let columns: Vec<&CValue> = chunks.iter().flatten().map(|chunk| recover_key_ref(chunk.keys())).collect();
            let common = &common;
            let runs = found[0].iter().chain(&found[1]).enumerate()
                .flat_map(|(chunk, found)| part(found, &window).iter().filter(move |(key, _)| common[*key - window.start]).map(move |(key, rows)| (*key - window.start, chunk, rows.start, rows.end)));
            let colliding = colliding_keys(window.len(), &columns, runs);
            if colliding.contains(&true) { colliding } else { Vec::new() }
        } else { Vec::new() };
        let reads = &self.projection.1.columns;
        let mut sides = [0, 1].map(|side| Side::new(&chunks[side], &found[side], &window, &common, &self.floor, &reads[side + 1], &colliding));
        // A key long on both sides, with rows that may cancel, is replayed.
        let mut replayed = Pairs::new(self.floor.len());
        for k in 0..window.len() {
            if !common[k] || colliding.get(k).copied().unwrap_or(false) { continue; }
            let long = [0, 1].map(|side| sides[side].pieces[sides[side].starts[k]..sides[side].starts[k + 1]].iter().map(|piece| piece.2 - piece.1).sum::<usize>() >= LONG);
            if long != [true, true] { continue; }
            let mixed = |side: usize| {
                let diffs = || sides[side].pieces[sides[side].starts[k]..sides[side].starts[k + 1]].iter()
                    .flat_map(|&(chunk, start, end, diff)| chunks[side][chunk].diffs()[start..end].iter().map(move |held| if diff != 0 { diff } else { *held }));
                diffs().any(|diff| diff > 0) && diffs().any(|diff| diff < 0)
            };
            if mixed(0) || mixed(1) { replay(&chunks, &mut sides, k, &self.floor, &reads[..], &mut replayed); }
        }
        self.window = Some(Window { sides, colliding, at: (0, [0; 2], [0; 2]), replayed: replayed.finish() });
        true
    }

    /// The window's next pairs, as a container; `None` when it has no more.
    fn pairs(&mut self) -> Option<CorgiContainer<T, Diff>> {
        let chunks = [chunks_of(&self.batches[0]), chunks_of(&self.batches[1])];
        let width = self.floor.len();
        let Window { sides: [left, right], colliding, at, replayed } = self.window.as_mut()?;
        // The replayed keys' pairs first: their times and diffs are written out.
        let (tags0, offsets0, tags1, offsets1, diffs, times) = if replayed.next < replayed.diffs.len() {
            let take = replayed.next..replayed.diffs.len().min(replayed.next + PAIRS);
            replayed.next = take.end;
            let times = if take == (0..replayed.diffs.len()) { replayed.times.clone() } else { replayed.times.gather(&take.clone().collect::<Vec<_>>()) };
            let [tags0, tags1] = [0, 1].map(|side| replayed.tags[side][take.clone()].to_vec());
            let [offsets0, offsets1] = [0, 1].map(|side| replayed.offsets[side][take.clone()].to_vec());
            (tags0, offsets0, tags1, offsets1, replayed.diffs[take].to_vec(), times)
        } else {
        // Each pair: where its two rows are, and the diff of each as its side holds it.
        let (mut tags0, mut offsets0, mut tags1, mut offsets1) = (Vec::<usize>::new(), Vec::<usize>::new(), Vec::<usize>::new(), Vec::<usize>::new());
        let (mut diffs0, mut diffs1) = (Vec::<Diff>::new(), Vec::<Diff>::new());
        // The pairs under identifiers that hold several real keys.
        let mut suspect: Vec<usize> = Vec::new();
        // Pairs are formed until some are kept, or the window has no more.
        loop {
            let (mut k, [mut a, mut b], [mut i, mut j]) = *at;
            let keys = left.starts.len() - 1;
            'keys: while k < keys {
                // Under an identifier that holds several real keys, a pair must be of one real key.
                let colliding = colliding.get(k).copied().unwrap_or(false);
                a = a.max(left.starts[k]);
                while a < left.starts[k + 1] {
                    let (chunk0, start0, end0, diff0) = left.pieces[a];
                    i = i.max(start0);
                    while i < end0 {
                        let diff0 = if diff0 != 0 { diff0 } else { chunks[0][chunk0].diffs()[i] };
                        b = b.max(right.starts[k]);
                        while b < right.starts[k + 1] {
                            let (chunk1, start1, end1, diff1) = right.pieces[b];
                            j = j.max(start1);
                            let rows = j..end1.min(j + (PAIRS - offsets1.len()));
                            if rows.is_empty() { break 'keys; }
                            let before = offsets1.len();
                            offsets1.extend(rows.clone());
                            if diff1 != 0 { diffs1.extend(std::iter::repeat_n(diff1, rows.len())); }
                            else { diffs1.extend_from_slice(&chunks[1][chunk1].diffs()[rows.clone()]); }
                            if colliding { suspect.extend(before..offsets1.len()); }
                            let pairs = rows.len();
                            tags0.extend(std::iter::repeat_n(chunk0, pairs));
                            offsets0.extend(std::iter::repeat_n(i, pairs));
                            tags1.extend(std::iter::repeat_n(chunk1, pairs));
                            diffs0.extend(std::iter::repeat_n(diff0, pairs));
                            j = rows.end;
                            if j < end1 { break 'keys; }
                            (b, j) = (b + 1, 0);
                        }
                        (b, i) = (0, i + 1);
                    }
                    (a, i) = (a + 1, 0);
                }
                (k, a) = (k + 1, 0);
            }
            *at = (k, [a, b], [i, j]);
            // The suspect pairs of one real key are kept: [call: equal rows], once for each pair of
            // chunks they are of.
            if !suspect.is_empty() {
                suspect.sort_unstable_by_key(|&pair| (tags0[pair], tags1[pair]));
                let mut keep = vec![true; offsets1.len()];
                let (mut left, mut right) = (Vec::new(), Vec::new());
                for group in suspect.chunk_by(|&a, &b| (tags0[a], tags1[a]) == (tags0[b], tags1[b])) {
                    left.clear();
                    right.clear();
                    left.extend(group.iter().map(|&pair| offsets0[pair]));
                    right.extend(group.iter().map(|&pair| offsets1[pair]));
                    let signs = equal_idx(recover_key_ref(chunks[0][tags0[group[0]]].keys()), recover_key_ref(chunks[1][tags1[group[0]]].keys()), &left, &right);
                    for (&pair, sign) in group.iter().zip(signs) { keep[pair] = sign == 0; }
                }
                for column in [&mut tags0, &mut offsets0, &mut tags1, &mut offsets1] { retain_kept(column, &keep); }
                for column in [&mut diffs0, &mut diffs1] { retain_kept(column, &keep); }
                suspect.clear();
            }
            // Pairs that were all of other keys leave nothing to ship, with more perhaps to come.
            if !offsets1.is_empty() { break; }
            if at.0 >= left.starts.len() - 1 { return None; }
        }

        // Each pair's diff: the product of its rows' diffs, in one pass. Products wrap.
        let diffs: Vec<Diff> = diffs0.iter().zip(&diffs1).map(|(d0, d1)| d0.wrapping_mul(*d1)).collect();
        // Each pair's time: the join of its rows' times as read. [call: gather] each side's times,
        // then join them lane by lane, and with the floor.
        let side_times = |side: usize, tags: &[usize], offsets: &[usize]| {
            ColTimes::gather_from(&chunks[side].iter().map(|chunk| chunk.times()).collect::<Vec<_>>(), tags, offsets)
        };
        let mut times = side_times(0, &tags0, &offsets0);
        times.join(&side_times(1, &tags1, &offsets1));
        let mut times = times.padded(width);
        times.join_constant(&self.floor);
        (tags0, offsets0, tags1, offsets1, diffs, times)
        };

        // The projection, over each pair's key and values, each projected to what is read of it.
        let (graph, reads) = &*self.projection;
        let [dk, d0, d1] = &reads.columns;
        let gather = |demand: &Demand, columns: Vec<&CValue>, tags: &[usize], offsets: &[usize]| {
            if *demand == Demand::None { return CValue::Unit(tags.len()); }
            let columns = demanded(demand, columns.into_iter());
            gather_lanes(&columns.iter().map(|column| Some(&**column)).collect::<Vec<_>>(), tags, offsets)
        };
        let keys = gather(dk, chunks[0].iter().map(|chunk| recover_key_ref(chunk.keys())).collect(), &tags0, &offsets0);
        let vals0 = gather(d0, chunks[0].iter().map(|chunk| chunk.vals()).collect(), &tags0, &offsets0);
        let vals1 = gather(d1, chunks[1].iter().map(|chunk| chunk.vals()).collect(), &tags1, &offsets1);
        let argument = reads.argument.project(CValue::Prod(vec![keys, vals0, vals1])).expect("the join's input has the shape its demand is on");
        let shape = shape_of_value(&argument);
        assert!(shape == reads.shape, "join projection: input read as {shape} reached an operator narrowed to {}", reads.shape);
        let mut columns = corgi::eval_graph(graph, argument).into_prod("corgi join projection").unwrap();
        let vals = columns.pop().unwrap();
        let keys = columns.pop().unwrap();
        Some(CorgiContainer { keys, vals, times, diffs })
    }
}

/// Keep the elements of `column` that `keep` marks, in order.
fn retain_kept<X>(column: &mut Vec<X>, keep: &[bool]) {
    let mut at = 0;
    column.retain(|_| { at += 1; keep[at - 1] });
}

impl<T: ColTime> Iterator for Unit<T> {
    type Item = CorgiContainer<T, Diff>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            if let Some(container) = self.pairs() { return Some(container); }
            if !self.advance() { return None; }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use timely::progress::Timestamp;
    use differential_dataflow::lattice::Lattice;
    use crate::ir::Time;
    use crate::runtime::chunk::{columns_to_batch, present_key};

    /// A key, a value, a time and a diff. Under hashed identifiers the key `k` is held as `(k, 7k)`.
    type Row = (i64, i64, Time, Diff);

    fn ints(xs: impl Iterator<Item = i64>) -> CValue { CValue::i64(xs.collect()) }

    /// A deterministic source of small numbers.
    struct Rng(u64);
    impl Rng {
        fn below(&mut self, n: u64) -> u64 {
            self.0 = self.0.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            (self.0 >> 33) % n
        }
    }

    /// One input: some batches of random rows over few keys, values and times, and the rows.
    /// Keys are integers; or pairs under their hash; or pairs under an identifier forged to
    /// `k % 2`, which several real keys then share.
    fn input(rng: &mut Rng, batches: usize, rows: usize, keys: u64, identifiers: &str) -> (Vec<CBatch<Time>>, Vec<Row>) {
        let mut all = Vec::new();
        let batches = (0..batches).map(|_| {
            let rows: Vec<Row> = (0..rows).map(|_| {
                let time = Time::new([rng.below(3), rng.below(3)].into_iter().collect());
                (rng.below(keys) as i64 - 1, rng.below(4) as i64, time, if rng.below(3) == 0 { -1 } else { 1 })
            }).collect();
            let pairs = CValue::Prod(vec![ints(rows.iter().map(|r| r.0)), ints(rows.iter().map(|r| r.0 * 7))]);
            let keys = match identifiers {
                "integer" => present_key(ints(rows.iter().map(|r| r.0))),
                "hashed" => present_key(pairs),
                _ => CValue::Prod(vec![ints(rows.iter().map(|r| r.0.rem_euclid(2))), pairs]),
            };
            let batch = columns_to_batch(keys, ints(rows.iter().map(|r| r.1)), ColTimes::from_times(rows.iter().map(|r| &r.2), 2), rows.iter().map(|r| r.3).collect());
            all.extend(rows);
            Rc::new(batch)
        }).collect();
        (batches, all)
    }

    /// The join is every pair of rows of one key, at the join of their times as read and with the
    /// product of their diffs: over several batches a side, in blocks, windows and containers of a
    /// few rows; for keys with few rows and with many, of both signs; for integer keys, hashed
    /// keys, and real keys that share an identifier; for projections that read all or part of a
    /// pair; and for inputs read as of a later time.
    #[test]
    fn meets_what_the_definition_meets() {
        let int = |n: i64| n.to_string();
        let tup = |xs: Vec<String>| format!("tuple({})", xs.join(","));
        let projections: [(&str, fn(String, String, String) -> (String, String)); 3] = [
            ("(k, (v0, v1))", |k, v0, v1| (k, format!("tuple({v0},{v1})"))),
            ("(v1, k)", |k, _, v1| (v1, k)),
            ("(v0, v0)", |_, v0, _| (v0.clone(), v0)),
        ];
        for identifiers in ["integer", "hashed", "forged"] {
            for (seed, (rows, keys)) in [(8, 6), (30, 3), (60, 2)].into_iter().enumerate() {
                for since in [Time::minimum(), Time::new([1, 1].into_iter().collect())] {
                    for (body, project) in projections {
                        let mut rng = Rng(seed as u64 + 1);
                        let (batches0, rows0) = input(&mut rng, 3, rows, keys, identifiers);
                        let (batches1, rows1) = input(&mut rng, 2, rows, keys, identifiers);
                        let key = if identifiers == "integer" { Shape::Int } else { Shape::Prod(vec![Shape::Int, Shape::Int]) };
                        let lambda = Lambda::new(format!("let (k, v0, v1) = input in {body}"), &corgi::Scope::default());
                        let mut tactic = CorgiJoinTactic::new(&lambda, [key, Shape::Int, Shape::Int], since.clone(), 2);
                        let mut got: Vec<_> = tactic.prep(batches0, batches1, Fresh::Input0, Time::minimum()).flat_map(|c| c.into_updates()).collect();
                        let mut expect = Vec::new();
                        for a in &rows0 {
                            for b in rows1.iter().filter(|b| b.0 == a.0) {
                                let key = if identifiers == "integer" { int(a.0) } else { tup(vec![int(a.0), int(a.0 * 7)]) };
                                expect.push((project(key, int(a.1), int(b.1)), a.2.join(&b.2).join(&since), a.3 * b.3));
                            }
                        }
                        differential_dataflow::consolidation::consolidate_updates(&mut got);
                        differential_dataflow::consolidation::consolidate_updates(&mut expect);
                        assert!(!expect.is_empty());
                        assert_eq!(got, expect, "{identifiers} keys, {rows} rows, since {since:?}, {body}");
                    }
                }
            }
        }
    }
}
