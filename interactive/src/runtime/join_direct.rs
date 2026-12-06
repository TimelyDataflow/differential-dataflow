//! A corgi join that implements DD's [`JoinTactic`] itself, with no proxy tactic between.
//!
//! PROTOTYPE, beside [`CorgiJoinBackend`]. Select it with `DDIR_JOIN=direct`.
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
//!   more. Nothing is held for the keys beyond the block.
//! * Each chunk's rows are passed once, in order, over all the blocks.
//! * A key with `n0` and `n1` rows after step 2 yields `n0 * n1` pairs.
//!   Reading times as of `floor` collapses the history of the input that is not fresh, but the
//!   fresh input's own times stay apart.
//! * A key with [`LONG`] rows or more on both sides, some of which may cancel, is instead replayed
//!   in time order with netting as it goes, by DD's [`bilinear_wave`], so that its work follows
//!   its netted accumulations. That is the one place here that builds time values.

use std::ops::Range;
use std::rc::Rc;

use differential_dataflow::operators::int_proxy::join::bilinear_wave;
use differential_dataflow::operators::join::{Fresh, JoinTactic};
use differential_dataflow::operators::ValueHistory;
use differential_dataflow::trace::chunk::ChunkBatch;

use corgi::arrange::{equal_idx, gather_lanes, sort_blocks};
use corgi::{shape_of_value, Demand, Graph, NumOp, Shape, Value as CValue};

use crate::ir::{Diff, Lambda};
use crate::runtime::chunk::{colliding_keys, ident, key_is_hashed, recover_key_ref, CorgiChunk};
use crate::runtime::col_times::{ColTime, ColTimes};
use crate::runtime::container::CorgiContainer;
use crate::runtime::join::{block_horizon, demanded, CorgiJoinBackend, Reads};
use crate::runtime::reduce::Matches;
use crate::runtime::search::matching_ranges;

type CBatch<T> = Rc<ChunkBatch<CorgiChunk<T, Diff>>>;

/// Rows of each chunk of the input that gives the keys, per block of keys.
const BLOCK: usize = 1 << 16;
/// Rows of both inputs per window of keys.
const WINDOW: usize = 1 << 16;
/// Pairs per output container.
const PAIRS: usize = 1 << 18;
/// A key with this many rows on both sides, some of which may cancel, is replayed in time order.
const LONG: usize = 16;

/// A join over corgi chunks.
pub(crate) struct CorgiJoinTactic<T> {
    /// The projection, narrowed to what it reads, and what that is.
    projection: Rc<(Graph<NumOp>, Reads<3>)>,
    /// Both inputs are read as of this time.
    since: T,
    /// Rows of each chunk per block of keys.
    block: usize,
}

impl<T: ColTime> CorgiJoinTactic<T> {
    pub(crate) fn new(projection: &Lambda, shapes: [Shape; 3], since: T) -> Self {
        // MEASUREMENT ONLY: the block size can be set from outside.
        let block = std::env::var("DDIR_JOIN_BLOCK").ok().and_then(|block| block.parse().ok()).unwrap_or(BLOCK);
        CorgiJoinTactic { projection: Rc::new(CorgiJoinBackend::<T>::new(projection, shapes).into_parts()), since, block }
    }
}

impl<T: ColTime> JoinTactic<T, CBatch<T>, CBatch<T>, CorgiContainer<T, Diff>> for CorgiJoinTactic<T> {
    fn prep(&mut self, input0: Vec<CBatch<T>>, input1: Vec<CBatch<T>>, _fresh: Fresh, meet: T) -> Box<dyn Iterator<Item = CorgiContainer<T, Diff>>> {
        let floor: Vec<u64> = meet.join(&self.since).coordinates().collect();
        Box::new(Unit { projection: Rc::clone(&self.projection), batches: [input0, input1], floor, block: self.block.max(1), cursor: None, found: None, next: 0, window: None })
    }
}

/// One call's work: the join of two lists of batches, a window of keys at a time.
struct Unit<T: ColTime> {
    projection: Rc<(Graph<NumOp>, Reads<3>)>,
    batches: [Vec<CBatch<T>>; 2],
    /// Every time is read as its join with this.
    floor: Vec<u64>,
    /// Rows of each chunk per block of keys.
    block: usize,
    /// The input that gives the keys, and for each input and each chunk of it, the first row
    /// that no block has reached; set by the first call.
    cursor: Option<(usize, [Vec<usize>; 2])>,
    /// The block at hand: its keys, where each input's chunks hold them, and how many rows of
    /// both inputs each key has.
    found: Option<(Vec<i64>, [Matches; 2], Vec<usize>)>,
    /// The first key of the block that is in no window yet.
    next: usize,
    window: Option<Window>,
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
fn replay<T: ColTime>(chunks: &[Vec<&CorgiChunk<T, Diff>>; 2], sides: &mut [Side; 2], k: usize, floor: &[u64], width: usize, reads: &[Demand], pairs: &mut Pairs) {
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
        let names = &mut named[side];
        let edits = order.iter().enumerate().map(|(q, &row)| {
            if q == 0 || groups[q] != groups[q - 1] { names.push((tags[row], offsets[row])); }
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

/// The chunks of some batches that hold rows, in order.
fn chunks_of<T: ColTime>(batches: &[CBatch<T>]) -> Vec<&CorgiChunk<T, Diff>> {
    batches.iter().flat_map(|batch| batch.chunks.iter()).filter(|chunk| !chunk.diffs().is_empty()).collect()
}

/// The part of one chunk's matches that is of the keys `window`.
fn part<'a>(found: &'a [(usize, Range<usize>)], window: &Range<usize>) -> &'a [(usize, Range<usize>)] {
    &found[found.partition_point(|m| m.0 < window.start)..found.partition_point(|m| m.0 < window.end)]
}

/// The most coordinates any time read here has.
fn width<T: ColTime>(chunks: &[Vec<&CorgiChunk<T, Diff>>; 2], floor: &[u64]) -> usize {
    chunks.iter().flatten().map(|chunk| chunk.times().width()).chain([floor.len(), 1]).max().unwrap_or(1)
}

impl Side {
    /// The rows `chunks` hold at `found` for the keys of `window` that `common` marks. A key
    /// whose rows can merge is netted by the value the projection reads, `demand`, and its time
    /// as read, at or after `floor`. The keys `colliding` marks are left as they are.
    fn new<T: ColTime>(chunks: &[&CorgiChunk<T, Diff>], found: &Matches, window: &Range<usize>, common: &[bool], floor: &[u64], width: usize, demand: &Demand, colliding: &[bool]) -> Self {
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
        let mut columns = Vec::with_capacity(width + 1);
        if *demand != Demand::None {
            let values = demanded(demand, chunks.iter().map(|chunk| chunk.vals()));
            columns.push(gather_lanes(&values.iter().map(|column| Some(&**column)).collect::<Vec<_>>(), &tags, &offsets));
        }
        for j in 0..width {
            let floor = floor.get(j).copied().unwrap_or(0);
            columns.push(CValue::i64(tags.iter().zip(&offsets).map(|(&chunk, &row)| {
                chunks[chunk].times().raw_lanes().get(j).map_or(0, |lane| lane[row]).max(floor) as i64
            }).collect()));
        }
        let (perm, groups) = sort_blocks(&labels, &CValue::Prod(columns));
        // Rebuild the side, key by key: a netted key's surviving rows, or the key's pieces.
        let mut netted = Side { starts: vec![0], pieces: Vec::new() };
        let mut q = 0;
        for k in 0..keys {
            if several[k] {
                while q < perm.len() && labels[perm[q]] == k as u64 {
                    let (first, group) = (perm[q], groups[q]);
                    let mut diff = 0;
                    while q < perm.len() && groups[q] == group {
                        diff += chunks[tags[perm[q]]].diffs()[offsets[perm[q]]];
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
            let horizon = block_horizon(&chunks[*driver], &starts[*driver], self.block);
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
        let width = width(&chunks, &self.floor);
        let reads = &self.projection.1.columns;
        let mut sides = [0, 1].map(|side| Side::new(&chunks[side], &found[side], &window, &common, &self.floor, width, &reads[side + 1], &colliding));
        // A key long on both sides, with rows that may cancel, is replayed.
        let mut replayed = Pairs::default();
        for k in 0..window.len() {
            if !common[k] || colliding.get(k).copied().unwrap_or(false) { continue; }
            let long = [0, 1].map(|side| sides[side].pieces[sides[side].starts[k]..sides[side].starts[k + 1]].iter().map(|piece| piece.2 - piece.1).sum::<usize>() >= LONG);
            if long != [true, true] { continue; }
            let mixed = |side: usize| {
                let diffs = || sides[side].pieces[sides[side].starts[k]..sides[side].starts[k + 1]].iter()
                    .flat_map(|&(chunk, start, end, diff)| chunks[side][chunk].diffs()[start..end].iter().map(move |held| if diff != 0 { diff } else { *held }));
                diffs().any(|diff| diff > 0) && diffs().any(|diff| diff < 0)
            };
            if mixed(0) || mixed(1) { replay(&chunks, &mut sides, k, &self.floor, width, &reads[..], &mut replayed); }
        }
        self.window = Some(Window { sides, colliding, at: (0, [0; 2], [0; 2]), replayed });
        true
    }

    /// The window's next pairs, as a container; `None` when it has no more.
    fn pairs(&mut self) -> Option<CorgiContainer<T, Diff>> {
        let chunks = [chunks_of(&self.batches[0]), chunks_of(&self.batches[1])];
        let width = width(&chunks, &self.floor);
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
                    while i < end0 {
                        let diff0 = if diff0 != 0 { diff0 } else { chunks[0][chunk0].diffs()[i] };
                        b = b.max(right.starts[k]);
                        while b < right.starts[k + 1] {
                            let (chunk1, start1, end1, diff1) = right.pieces[b];
                            j = j.max(start1);
                            let rows = j..end1.min(j + (PAIRS - diffs.len()));
                            if rows.is_empty() { break 'keys; }
                            let before = diffs.len();
                            offsets1.extend(rows.clone());
                            if diff1 != 0 { diffs.extend(std::iter::repeat_n(diff0 * diff1, rows.len())); }
                            else { diffs.extend(chunks[1][chunk1].diffs()[rows.clone()].iter().map(|diff| diff0 * diff)); }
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
                    let signs = equal_idx(recover_key_ref(chunks[0][tags0[group[0]]].keys()), recover_key_ref(chunks[1][tags1[group[0]]].keys()), &left, &right);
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
        let times = ColTimes::from_raw_lanes(lanes, diffs.len());
        Some(CorgiContainer { keys, vals, times, diffs })
    }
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

/// MEASUREMENT ONLY: a join tactic that reports the time its work took, when it is dropped.
pub(crate) struct Timed<J> { pub(crate) inner: J, pub(crate) name: &'static str, pub(crate) spent: Rc<std::cell::Cell<std::time::Duration>> }

impl<T, B0, B1, C: 'static, J: JoinTactic<T, B0, B1, C>> JoinTactic<T, B0, B1, C> for Timed<J> {
    fn prep(&mut self, input0: Vec<B0>, input1: Vec<B1>, fresh: Fresh, meet: T) -> Box<dyn Iterator<Item = C>> {
        let start = std::time::Instant::now();
        let mut inner = self.inner.prep(input0, input1, fresh, meet);
        let spent = Rc::clone(&self.spent);
        spent.set(spent.get() + start.elapsed());
        Box::new(std::iter::from_fn(move || {
            let start = std::time::Instant::now();
            let next = inner.next();
            spent.set(spent.get() + start.elapsed());
            next
        }))
    }
}

impl<J> Drop for Timed<J> {
    fn drop(&mut self) {
        if std::env::var("DDIR_REDUCE_TIME").is_ok() { eprintln!("join {}: {:.1} ms", self.name, self.spent.get().as_secs_f64() * 1e3); }
    }
}
