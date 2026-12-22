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
//!      take the keys in order, a BLOCK at a time, stopping at a chunk boundary on either
//!        side or the driving chunks' row budget, always finishing the last identifier
//!      pin the other input for the block's keys and locate matching ranges in both reads
//!      go by windows of the block's keys, bounded by the rows they hold
//!
//!   2. SIDES: per input, the window's rows by key, as runs of rows in their chunks
//!      a key whose rows cannot merge keeps them: one row, or rows of one sign whose values the
//!        projection reads whole
//!      any other key: [call: sort by (key, value read, time)], sum the diffs of equal rows,
//!        drop zeros                              -- "value read" is what the projection reads
//!      a key with no row left on either side produces nothing
//!
//!   3. PAIRS: per key, each row of side 0 with each row of side 1
//!      time = time 0 ∨ time 1, diff = diff 0 * diff 1
//!      under an identifier that holds several real keys: [call: equal rows] the two real keys
//!        of each pair, and keep the pairs where they are equal
//!      stop at a bound on pairs, and resume there on the next call
//!
//!   4. [call: gather] the key and the two values of each pair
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
//!   more. Only the current block has match positions.
//! * Blocks advance by identifier. Lookup positions are local to each block's pins.
//! * A key with `n0` and `n1` rows after step 2 yields `n0 * n1` pairs.
//!   Reading times as of `floor` collapses the history of the input that is not fresh, but the
//!   fresh input's own times stay apart.
//! * A key with [`LONG`] rows or more on both sides, some of which may cancel, is instead replayed
//!   in time order with netting as it goes, by DD's [`bilinear_wave`], so that its work follows
//!   its netted accumulations. That is the one place here that builds time values.
//!
//! # Known limits
//!
//! * Each batch may contribute a chunk plus continuations of a shared identifier.
//!   Neither the number of batches nor a single identifier's history is bounded here.
//! * Pins last one block. A boundary in any batch or the row budget can reopen
//!   chunks on either side. With distinct identifiers, the row budget alone
//!   opens a full 2^20-row driving chunk about 16 times. Eviction between
//!   blocks could turn each of those opens into a storage read.
//! * The driving chunks are opened before checking whether the other input's
//!   bounds rule out the entire range.
//! * A replayed key's pairs are all formed before any is yielded, so that key's output is held
//!   at once, whatever the bound on pairs.
//! * A replayed key costs one sort of its own, on each side.

use std::ops::Range;
use std::rc::Rc;

use differential_dataflow::operators::int_proxy::join::bilinear_wave;
use differential_dataflow::operators::join::{Fresh, JoinTactic};
use differential_dataflow::operators::ValueHistory;
use differential_dataflow::trace::chunk::{Chunk, ChunkBatch};

use corgi::{Root, publish, Demand, Graph, NumOp, Shape, Field, Handle, Heap};

use crate::ir::{Diff, Lambda};
use crate::lambda::compile_projection;
use crate::runtime::chunk::{colliding_keys, CorgiChunk, Pinned};
use crate::runtime::col_times::{ColTime, ColTimes};
use crate::runtime::container::CorgiContainer;
use crate::runtime::diffs::pick;
use crate::runtime::reduce::Matches;
use crate::runtime::search::{block_start, collect_from, matching_ranges, matching_ranges_in};

type CBatch<T> = Rc<ChunkBatch<CorgiChunk<T>>>;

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
    /// Both inputs are read as of this time.
    since: T,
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

/// Import the requested fields, projecting before gathering so discarded
/// payloads never enter the output.
pub(super) fn gathered<'h>(h: &mut Heap<'h>, demand: &Demand, columns: impl Iterator<Item=Field<'h>>, tags: &[usize], offsets: &[usize]) -> Handle {
    if *demand == Demand::None { return h.unit(tags.len()); }
    let sources: Vec<_> = columns.map(|field| {
        let v = field.import(h);
        h.project(demand, v).expect("the join column's demand")
    }).collect();
    let out = h.gather(&sources.iter().collect::<Vec<_>>(), tags, offsets);
    for v in sources { h.release(v); }
    out
}

impl<T: ColTime> CorgiJoinTactic<T> {
    /// A join by a projection over inputs of the key's and both values' shapes, both read as of
    /// `since`. A type error is a panic with corgi's message: install type-checked the program,
    /// so it is not reached.
    pub(crate) fn new(projection: &Lambda, [k, v0, v1]: [Shape; 3], since: T) -> Self {
        let compiled = compile_projection(projection, &[k.clone(), v0.clone(), v1.clone()])
            .unwrap_or_else(|e| panic!("join projection: type error at shapes ({k}, {v0}, {v1}): {e}"));
        let input = Shape::Prod(vec![k, v0, v1]);
        let narrowed = corgi::narrow(compiled, &Demand::All)
            .unwrap_or_else(|e| panic!("join projection: narrowing a compiled graph at {input}: {e}"));
        CorgiJoinTactic { projection: Rc::new((narrowed.graph, Reads::new(narrowed.input, &input))), since }
    }
}

impl<T: ColTime> JoinTactic<T, CBatch<T>, CBatch<T>, CorgiContainer<T>> for CorgiJoinTactic<T> {
    fn prep(&mut self, input0: Vec<CBatch<T>>, input1: Vec<CBatch<T>>, _fresh: Fresh, meet: T) -> Box<dyn Iterator<Item = CorgiContainer<T>>> {
        let floor: Vec<u64> = meet.join(&self.since).coordinates().collect();
        let batches = [input0, input1];
        let rows = batches.each_ref().map(|side| side.iter().flat_map(|b| &b.chunks).map(Chunk::len).sum::<usize>());
        let driver = usize::from(rows[0] > rows[1]);
        Box::new(Unit { projection: Rc::clone(&self.projection), batches, floor, driver,
            lower: Some(i64::MIN), block: None, next: 0, window: None })
    }
}

/// One call's work: the join of two lists of batches, a window of keys at a time.
struct Unit<T: ColTime> {
    projection: Rc<(Graph<NumOp>, Reads<3>)>,
    batches: [Vec<CBatch<T>>; 2],
    /// Every time is read as its join with this.
    floor: Vec<u64>,
    /// The smaller input supplies keys. Resume at the first unread identifier.
    driver: usize,
    lower: Option<i64>,
    block: Option<Block<T>>,
    /// The first key of the block that is in no window yet.
    next: usize,
    window: Option<Window>,
}

/// Both inputs' pins, matches and row counts for one block of identifiers.
/// Matches and windows refer to positions in these exact pins until the block ends.
struct Block<T> {
    pins: [Vec<Pinned<T>>; 2],
    found: [Matches; 2],
    held: Vec<usize>,
}

/// A window's rows, and how far its pairs have been yielded.
struct Window {
    sides: [Side; 2],
    /// The keys of the window that hold several real keys; empty when none do.
    colliding: Vec<bool>,
    /// The next pair: a key, and for each side a piece and a row of it.
    at: (usize, [usize; 2], [usize; 2]),
    /// The pairs of the keys that were replayed, yielded before the rest.
    replayed: Pairs,
}

/// Pairs with their times and diffs written out: where each pair's two rows are, its diff, and
/// its time as `width` coordinates.
#[derive(Default)]
struct Pairs {
    rows: Vec<[(usize, usize); 2]>,
    diffs: Vec<Diff>,
    times: Vec<u64>,
    /// How many have been yielded.
    next: usize,
}

/// Replay key `k`, long on both sides, in time order, netting as it goes, and take its rows
/// out of `sides`.
///
/// Every pair of a key's rows is one output row, so a key with long histories on both sides
/// would yield their product. DD's [`bilinear_wave`] instead steps through both histories by
/// time, and nets each side's rows that the other side's remaining times cannot tell apart, so
/// the work follows the netted accumulations. It works on time values and on names for values:
/// here a value's name is its rank among the key's values as read, by one sort.
fn replay<T: ColTime>(chunks: &[Vec<Pinned<T>>; 2], sides: &mut [Side; 2], k: usize, floor: &[u64], width: usize, reads: &[Demand], pairs: &mut Pairs) {
    // Per side: the history, and a row holding each named value.
    let mut histories = [ValueHistory::<u64, T, Diff>::new(), ValueHistory::new()];
    let mut named: [Vec<(usize, usize)>; 2] = [Vec::new(), Vec::new()];
    for side in 0..2 {
        let (mut tags, mut offsets, mut diffs) = (Vec::new(), Vec::new(), Vec::new());
        for &(chunk, start, end, diff) in &sides[side].pieces[sides[side].starts[k]..sides[side].starts[k + 1]] {
            tags.extend(std::iter::repeat_n(chunk, end - start));
            offsets.extend(start..end);
            if diff != 0 {
                diffs.extend(std::iter::repeat_n(diff, end - start));
            } else {
                corgi::with_ints!(chunks[side][chunk].diff_reader(), |read| diffs.extend((start..end).map(read)));
            }
        }
        // Rows in value order, so that equal values are together and take one name.
        let (order, starts) = if reads[side + 1] == Demand::None { ((0..tags.len()).collect(), vec![false; tags.len()]) } else {
            let mut h = Heap::new();
            let values = gathered(&mut h, &reads[side+1], chunks[side].iter().map(|chunk| chunk.vals().root()), &tags, &offsets);
            h.sort_segments(&values, &[])
        };
        let names = &mut named[side];
        let edits = order.iter().enumerate().map(|(q, &row)| {
            if q == 0 || starts[q] { names.push((tags[row], offsets[row])); }
            let lanes = chunks[side][tags[row]].times().raw_lanes();
            let time = T::from_coordinates((0..width).map(|j| lanes.get(j).map_or(0, |lane| lane[offsets[row]]).max(floor.get(j).copied().unwrap_or(0))));
            (names.len() as u64 - 1, time, diffs[row])
        });
        histories[side].load_iter(edits, None);
        // The key's rows are spoken for.
        let held = sides[side].starts[k]..sides[side].starts[k + 1];
        for piece in &mut sides[side].pieces[held] { *piece = (0, 0, 0, 0); }
    }
    let [left, right] = &mut histories;
    bilinear_wave(left, right, |name0, name1, time: T, diff: Diff| {
        pairs.rows.push([named[0][name0 as usize], named[1][name1 as usize]]);
        pairs.diffs.push(diff);
        pairs.times.extend(time.coordinates().chain(std::iter::repeat(0)).take(width));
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

/// The part of one chunk's matches that is of the keys `window`.
fn part<'a>(found: &'a [(usize, Range<usize>)], window: &Range<usize>) -> &'a [(usize, Range<usize>)] {
    &found[found.partition_point(|m| m.0 < window.start)..found.partition_point(|m| m.0 < window.end)]
}

/// The most coordinates any time read here has.
fn width<T: ColTime>(chunks: &[Vec<Pinned<T>>; 2], floor: &[u64]) -> usize {
    chunks.iter().flatten().map(|chunk| chunk.times().width()).fold(floor.len(), usize::max)
}

impl Side {
    /// Both signs must occur for any cancellation. Check whole pieces in place.
    fn mixed<T: ColTime>(&self, chunks: &[Pinned<T>], key: usize) -> bool {
        let mut sign = 0;
        let mut opposite = |d: Diff| {
            if sign == 0 { sign = d.signum(); }
            d != 0 && d.signum() != sign
        };
        for &(chunk, start, end, diff) in &self.pieces[self.starts[key]..self.starts[key + 1]] {
            if diff != 0 {
                if opposite(diff) { return true; }
            } else if corgi::with_ints!(chunks[chunk].diff_reader(), |read| (start..end).map(read).any(&mut opposite)) {
                return true;
            }
        }
        false
    }

    /// The rows `chunks` hold at `found` for the keys of `window` that `common` marks. A key
    /// whose rows can merge is netted by the value the projection reads, `demand`, and its time
    /// as read, at or after `floor`. The keys `colliding` marks are left as they are.
    fn new<T: ColTime>(chunks: &[Pinned<T>], found: &Matches, window: &Range<usize>, common: &[bool], floor: &[u64], width: usize, demand: &Demand, colliding: &[bool]) -> Self {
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
            partial || side.mixed(chunks, k)
        }).collect();
        if !several.contains(&true) { return side; }
        // The rows to net, with their keys.
        let (mut ends, mut tags, mut offsets) = (Vec::new(), Vec::new(), Vec::new());
        for k in (0..keys).filter(|k| several[*k]) {
            for &(chunk, start, end, _) in &side.pieces[side.starts[k]..side.starts[k + 1]] {
                tags.extend(std::iter::repeat_n(chunk, end - start));
                offsets.extend(start..end);
            }
            ends.push(tags.len() as i64);
        }
        // Sort by the value read, then the time as read. The times only need to group.
        let mut h = Heap::new();
        let mut columns = Vec::with_capacity(width + 1);
        if *demand != Demand::None {
            columns.push(gathered(&mut h, demand, chunks.iter().map(|chunk| chunk.vals().root()), &tags, &offsets));
        }
        for j in 0..width {
            let floor = floor.get(j).copied().unwrap_or(0);
            columns.push(h.i64(tags.iter().zip(&offsets).map(|(&chunk, &row)| {
                chunks[chunk].times().raw_lanes().get(j).map_or(0, |lane| lane[row]).max(floor) as i64
            }).collect()));
        }
        let data = if columns.is_empty() { h.unit(tags.len()) } else { h.prod(columns) };
        let (perm, starts) = h.sort_segments(&data, &ends);
        // Rebuild the side, key by key: a netted key's surviving rows, or the key's pieces.
        let columns: Vec<_> = chunks.iter().map(|c| c.diff_reader()).collect();
        let mut netted = Side { starts: vec![0], pieces: Vec::new() };
        let mut ends = ends.into_iter();
        let mut q = 0;
        for k in 0..keys {
            if several[k] {
                let end = ends.next().unwrap() as usize;
                while q < end {
                    let first = perm[q];
                    let mut diff = pick(columns[tags[first]], offsets[first]);
                    q += 1;
                    while q < end && !starts[q] {
                        diff = diff.wrapping_add(pick(columns[tags[perm[q]]], offsets[perm[q]]));
                        q += 1;
                    }
                    if diff != 0 { netted.pieces.push((tags[first], offsets[first], offsets[first] + 1, diff)); }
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
    /// Read the next block of driving identifiers and advance `lower` past it.
    /// Each identifier includes all its updates on both sides. Return `None`
    /// when the driving input is exhausted.
    fn read_block(&mut self) -> Option<Block<T>> {
        let lo = self.lower?;
        let driver = self.driver;
        let other = 1 - driver;
        let mut scan = CorgiChunk::scan(&self.batches[driver], lo);
        // Jump gaps before choosing a probe-side cut. Include the whole
        // run of the identifier at the row budget on each driving lane.
        let mut first = None;
        let mut hi = scan.end;
        let mut parts = Vec::with_capacity(scan.pins.len());
        for chunk in &scan.pins {
            let lane = chunk.ids();
            let (start, next, cut) = block_start(lane, lo, BLOCK);
            if let Some(key) = next { first = Some(first.map_or(key, |x: i64| x.min(key))); }
            if let Some(key) = cut { hi = hi.min(key); }
            parts.push((lane, start..start));
        }
        hi = hi.min(CorgiChunk::read_end(&self.batches[other], first?));
        self.lower = hi.checked_add(1);
        let mut keys = Vec::new();
        for (lane, rows) in &mut parts {
            rows.end = collect_from(*lane, rows.start, hi, &mut keys);
        }
        if parts.len() > 1 { keys.sort_unstable(); }
        keys.dedup();
        if keys.is_empty() { return None; }

        let mut scratch = Vec::new();
        let mut found: [Matches; 2] = Default::default();
        for (lane, rows) in parts {
            let mut hits = Vec::new();
            matching_ranges_in(&keys, lane, rows, &mut scratch, &mut hits);
            found[driver].push(hits);
        }
        let mut pins: [Vec<_>; 2] = Default::default();
        scan.complete(&keys);
        pins[driver] = scan.pins;
        pins[other] = CorgiChunk::pin_batches(&self.batches[other], &keys);
        // The driving chunks above already have matches. Only their
        // continuations and the other input still need to be searched.
        for side in [driver, other] {
            for chunk in &pins[side][found[side].len()..] {
                let mut hits = Vec::new();
                matching_ranges(&keys, chunk.ids(), &mut scratch, &mut hits);
                found[side].push(hits);
            }
        }
        let mut held = vec![0; keys.len()];
        for (key, rows) in found.iter().flatten().flatten() { held[*key] += rows.len(); }
        Some(Block { pins, found, held })
    }

    /// Gather the next window's rows; `false` when the keys are exhausted.
    fn advance(&mut self) -> bool {
        self.window = None;
        while self.block.as_ref().is_none_or(|block| self.next >= block.held.len()) {
            self.block = None; // release the old pins before asking for the next block
            let Some(block) = self.read_block() else { return false };
            if block.pins[1 - self.driver].is_empty() { continue; }
            self.block = Some(block);
            self.next = 0;
        }
        let Block { pins: chunks, found, held } = self.block.as_ref().unwrap();
        // The next keys, until they hold the window's rows. A key is never split.
        let (mut end, mut rows) = (self.next, 0);
        while end < held.len() && rows < WINDOW {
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
        let colliding = if chunks.iter().flatten().any(|chunk| chunk.ids_are_hashes()) {
            let columns: Vec<&Root> = chunks.iter().flatten().map(|chunk| chunk.keys()).collect();
            let common = &common;
            let runs = found[0].iter().chain(&found[1]).enumerate()
                .flat_map(|(chunk, found)| part(found, &window).iter().filter(move |(key, _)| common[*key - window.start]).map(move |(key, rows)| (*key - window.start, chunk, rows.start, rows.end)));
            let colliding = colliding_keys(window.len(), &columns, runs);
            if colliding.contains(&true) { colliding } else { Vec::new() }
        } else { Vec::new() };
        let width = width(chunks, &self.floor);
        let reads = &self.projection.1.columns;
        let mut sides = [0, 1].map(|side| Side::new(&chunks[side], &found[side], &window, &common, &self.floor, width, &reads[side + 1], &colliding));
        // A key long on both sides, with rows that may cancel, is replayed.
        let mut replayed = Pairs::default();
        for k in 0..window.len() {
            if !common[k] || colliding.get(k).copied().unwrap_or(false) { continue; }
            let long = [0, 1].map(|side| sides[side].pieces[sides[side].starts[k]..sides[side].starts[k + 1]].iter().map(|piece| piece.2 - piece.1).sum::<usize>() >= LONG);
            if long != [true, true] { continue; }
            let mixed = |side: usize| sides[side].mixed(&chunks[side], k);
            if mixed(0) || mixed(1) { replay(chunks, &mut sides, k, &self.floor, width, &reads[..], &mut replayed); }
        }
        self.window = Some(Window { sides, colliding, at: (0, [0; 2], [0; 2]), replayed });
        true
    }

    /// The window's next pairs, as a container; `None` when it has no more.
    fn pairs(&mut self) -> Option<CorgiContainer<T>> {
        let chunks = &self.block.as_ref()?.pins;
        let width = width(chunks, &self.floor);
        let Window { sides: [left, right], colliding, at, replayed } = self.window.as_mut()?;
        // The replayed keys' pairs first: their times and diffs are written out.
        let (tags0, offsets0, tags1, offsets1, diffs, lanes): (Vec<usize>, Vec<usize>, Vec<usize>, Vec<usize>, Vec<Diff>, Vec<Vec<u64>>) = if replayed.next < replayed.diffs.len() {
            let take = replayed.next..replayed.diffs.len().min(replayed.next + PAIRS);
            replayed.next = take.end;
            let rows = &replayed.rows[take.clone()];
            let lanes = (0..width).map(|j| take.clone().map(|pair| replayed.times[pair * width + j]).collect()).collect();
            (rows.iter().map(|row| row[0].0).collect(), rows.iter().map(|row| row[0].1).collect(), rows.iter().map(|row| row[1].0).collect(), rows.iter().map(|row| row[1].1).collect(), replayed.diffs[take].to_vec(), lanes)
        } else {
        // Each pair: where its two rows are, and its diff.
        let (mut tags0, mut offsets0, mut tags1, mut offsets1, mut diffs) = (Vec::<usize>::new(), Vec::<usize>::new(), Vec::<usize>::new(), Vec::<usize>::new(), Vec::<Diff>::new());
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
                    let left_diffs = chunks[0][chunk0].diff_reader();
                    while i < end0 {
                        let diff0 = if diff0 != 0 { diff0 } else { pick(left_diffs, i) };
                        b = b.max(right.starts[k]);
                        while b < right.starts[k + 1] {
                            let (chunk1, start1, end1, diff1) = right.pieces[b];
                            j = j.max(start1);
                            let rows = j..end1.min(j + (PAIRS - diffs.len()));
                            if rows.is_empty() { break 'keys; }
                            let before = diffs.len();
                            offsets1.extend(rows.clone());
                            if diff1 != 0 {
                                diffs.extend(std::iter::repeat_n(diff0.wrapping_mul(diff1), rows.len()));
                            } else {
                                corgi::with_ints!(chunks[1][chunk1].diff_reader(), |read| {
                                    diffs.extend(rows.clone().map(|r| diff0.wrapping_mul(read(r))));
                                });
                            }
                            if colliding { suspect.extend(before..diffs.len()); }
                            let pairs = diffs.len() - before;
                            tags0.extend(std::iter::repeat_n(chunk0, pairs));
                            offsets0.extend(std::iter::repeat_n(i, pairs));
                            tags1.extend(std::iter::repeat_n(chunk1, pairs));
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
                let mut keep = vec![true; diffs.len()];
                let (mut left, mut right) = (Vec::new(), Vec::new());
                for group in suspect.chunk_by(|&a, &b| (tags0[a], tags1[a]) == (tags0[b], tags1[b])) {
                    left.clear();
                    right.clear();
                    left.extend(group.iter().map(|&pair| offsets0[pair]));
                    right.extend(group.iter().map(|&pair| offsets1[pair]));
                    let mut h = Heap::new();
                    let a = chunks[0][tags0[group[0]]].keys().import(&mut h);
                    let b = chunks[1][tags1[group[0]]].keys().import(&mut h);
                    let signs = h.equal_idx(&a, &b, &left, &right);
                    for (&pair, sign) in group.iter().zip(signs) { keep[pair] = sign == 0; }
                }
                for column in [&mut tags0, &mut offsets0, &mut tags1, &mut offsets1] {
                    let mut pair = 0;
                    column.retain(|_| { pair += 1; keep[pair - 1] });
                }
                let mut pair = 0;
                diffs.retain(|_| { pair += 1; keep[pair - 1] });
                suspect.clear();
            }
            // Pairs that were all of other keys leave nothing to ship, with more perhaps to come.
            if !diffs.is_empty() { break; }
            if at.0 >= left.starts.len() - 1 { return None; }
        }

        // Each pair's time: the join of its rows' times as read.
        let stored = |side: usize| -> Vec<Vec<&[u64]>> {
            chunks[side].iter().map(|chunk| (0..width).map(|j| chunk.times().raw_lanes().get(j).map_or(&[][..], |lane| &lane[..])).collect()).collect()
        };
        let (stored0, stored1) = (stored(0), stored(1));
        let lanes: Vec<Vec<u64>> = (0..width).map(|j| {
            let floor = self.floor.get(j).copied().unwrap_or(0);
            (0..diffs.len()).map(|pair| {
                let time0 = stored0[tags0[pair]][j].get(offsets0[pair]).copied().unwrap_or(0);
                let time1 = stored1[tags1[pair]][j].get(offsets1[pair]).copied().unwrap_or(0);
                time0.max(time1).max(floor)
            }).collect()
        }).collect();
        (tags0, offsets0, tags1, offsets1, diffs, lanes)
        };

        // The projection, over each pair's key and values, each projected to what is read of it.
        let (graph, reads) = &*self.projection;
        let [dk, d0, d1] = &reads.columns;
        let mut h = Heap::new();
        let keys = gathered(&mut h, dk, chunks[0].iter().map(|chunk| chunk.keys().root()), &tags0, &offsets0);
        let vals0 = gathered(&mut h, d0, chunks[0].iter().map(|chunk| chunk.vals().root()), &tags0, &offsets0);
        let vals1 = gathered(&mut h, d1, chunks[1].iter().map(|chunk| chunk.vals().root()), &tags1, &offsets1);
        let input = h.prod([keys, vals0, vals1]);
        let argument = h.project(&reads.argument, input).expect("the join's input has the shape its demand is on");
        let shape = h.logical_shape(&argument);
        assert!(shape == reads.shape, "join projection: input read as {shape} reached an operator narrowed to {}", reads.shape);
        let output = h.eval(graph, argument).unwrap();
        let (k, v) = h.unpair(output);
        let (keys, vals) = (publish(&mut h, k).unwrap(), publish(&mut h, v).unwrap());
        let times = ColTimes::from_raw_lanes(lanes, diffs.len());
        Some(CorgiContainer { keys, vals, times, diffs: diffs.into() })
    }
}

impl<T: ColTime> Iterator for Unit<T> {
    type Item = CorgiContainer<T>;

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
    use crate::runtime::{chunk::{Key, forced}, fixtures as f};

    /// A key, a value, a time and a diff. Under hashed identifiers the key `k` is held as `(k, 7k)`.
    type Row = (i64, i64, Time, Diff);

    fn ints(xs: impl Iterator<Item = i64>) -> Root { f::ints(xs) }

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
                let time = crate::server::host_point([rng.below(3), rng.below(3)]).unwrap();
                (rng.below(keys) as i64 - 1, rng.below(4) as i64, time, if rng.below(3) == 0 { -1 } else { 1 })
            }).collect();
            let pairs = f::product(vec![ints(rows.iter().map(|r| r.0)), ints(rows.iter().map(|r| r.0 * 7))]);
            let keys = match identifiers {
                "integer" => Key::admit(ints(rows.iter().map(|r| r.0))),
                "hashed" => Key::admit(pairs),
                _ => Key::with_hashes(pairs, rows.iter().map(|r| r.0.rem_euclid(2))),
            };
            let chunk = forced(keys, ints(rows.iter().map(|r| r.1)), rows.iter().map(|r| r.2.clone()).collect(), rows.iter().map(|r| r.3).collect());
            let batch = chunk.test_parts(7);
            all.extend(rows);
            Rc::new(batch)
        }).collect();
        (batches, all)
    }

    #[test]
    fn pin_only_the_block_including_its_continuations() {
        let make = |keys: &[i64]| CorgiChunk::from_columns(f::ints(keys.iter().copied()),
            f::ints(0..keys.len() as i64), std::iter::repeat_n(Time::minimum(), keys.len()).collect(), vec![1; keys.len()].into());
        let driver = Rc::new(make(&[-9, 10, 11, 12, 20, 20, 20, 20, 20, 20, 20, 20, 21]).test_parts(5));
        let probe = Rc::new(make(&[-9, 0, 1, 2, 11, 12, 20, 25]).test_parts(2));
        let projection = Lambda::new("let (k, x, y) = input in (x, y)".into(), &corgi::Scope::default());
        let tactic = CorgiJoinTactic::new(&projection, [Shape::Int, Shape::Int, Shape::Int], Time::minimum());
        let mut unit = Unit {
            projection: tactic.projection, batches: [vec![driver], vec![probe]], floor: Vec::new(),
            driver: 0, lower: Some(i64::MIN), block: None, next: 0, window: None,
        };
        let mut blocks = Vec::new();
        while let Some(block) = unit.read_block() {
            blocks.push((block.pins.each_ref().map(Vec::len), block.held));
        }
        // Skip the probe-only gap. All eight updates for 20 meet the
        // probe's one update together, including both later chunks.
        assert_eq!(blocks, [
            ([1, 1], vec![2]),
            ([1, 1], vec![1, 2, 2]),
            ([3, 1], vec![9]),
            ([1, 1], vec![1]),
        ]);
    }

    #[test]
    fn keyed_reads_keep_shared_endpoints_across_chunks() {
        let make = |key, val| CorgiChunk::from_columns(f::ints([key]), f::ints([val]),
            std::iter::once(Time::minimum()).collect(), vec![1].into());
        let left = Rc::new(ChunkBatch::new(vec![make(-1, 0), make(7, 1), make(7, 2), make(i64::MAX, 3)]));
        let right = Rc::new(ChunkBatch::new(vec![make(-1, 0), make(1, 0), make(7, 4), make(7, 5), make(i64::MAX, 6)]));
        let projection = Lambda::new("let (k, x, y) = input in (x, y)".into(), &corgi::Scope::default());
        let mut tactic = CorgiJoinTactic::new(&projection, [Shape::Int, Shape::Int, Shape::Int], Time::minimum());
        let mut iter = tactic.prep(vec![left], vec![right], Fresh::Input0, Time::minimum());
        let mut pairs: Vec<_> = iter.by_ref().flat_map(|c| c.into_updates()).map(|((x, y), _, d)| {
            assert_eq!(d, 1);
            (x.parse::<i64>().unwrap(), y.parse::<i64>().unwrap())
        }).collect();
        pairs.sort();
        assert_eq!(pairs, [(0, 0), (1, 4), (1, 5), (2, 4), (2, 5), (3, 6)]);
        assert!(iter.next().is_none());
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
                for since in [Time::minimum(), crate::server::host_point([1, 1]).unwrap()] {
                    for (body, project) in projections {
                        let mut rng = Rng(seed as u64 + 1);
                        let (batches0, rows0) = input(&mut rng, 3, rows, keys, identifiers);
                        let (batches1, rows1) = input(&mut rng, 2, rows, keys, identifiers);
                        let key = if identifiers == "integer" { Shape::Int } else { Shape::Prod(vec![Shape::Int, Shape::Int]) };
                        let lambda = Lambda::new(format!("let (k, v0, v1) = input in {body}"), &corgi::Scope::default());
                        let mut tactic = CorgiJoinTactic::new(&lambda, [key, Shape::Int, Shape::Int], since.clone());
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
