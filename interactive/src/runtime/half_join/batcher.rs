//! The half join's batcher: arrivals wait in a merge ladder of chains in time order, and what
//! the frontier unblocks leaves the fronts of the chains as runs, in the order they are held.

use std::borrow::Cow;

use timely::progress::Antichain;
use timely::progress::frontier::AntichainRef;

use differential_dataflow::batcher::{Batcher, Extract};
use differential_dataflow::batcher::merge::{MergeLadder, Merger};

use corgi::arrange::{gather, gather_lanes};
use corgi::flat::col::Lane;
use corgi::flat::heap::{Heap, V};
use corgi::Value as CValue;

use crate::runtime::col_times::{before_at, before_bound, held, ColTimes, Lanes};
use crate::runtime::heap;
use crate::ir::{Diff, Time};

use super::{Part, Run, CC};

/// The most rows in one [`Run`]. Small under test, so that units hold many runs.
const RUN: usize = if cfg!(test) { 4 } else { 1 << 16 };

/// The most rows a merge puts in one [`TimeChunk`]. Releasing part of a chunk recomputes its
/// lower bound, which costs its length. Small under test, so that chains hold many chunks.
const TIME_TARGET: usize = if cfg!(test) { 5 } else { 1 << 16 };

/// Updates in the total order on their times: rows `(t, key, val)`, where `t` is the update's own
/// time as a `Prod` of `Int` lanes, sorted in corgi's structural order and consolidated. The
/// structural order on the lanes is lexicographic, which is the total order on times.
pub(super) struct TimeChunk {
    /// `Prod([t, key, val])`.
    rows: CValue,
    diffs: Vec<Diff>,
    /// Rows before `start` have been released.
    start: usize,
    /// The minimal times among the rows from `start` on, in the partial order.
    lower: Antichain<Time>,
}

impl Default for TimeChunk {
    fn default() -> Self { TimeChunk { rows: CValue::Unit(0), diffs: Vec::new(), start: 0, lower: Antichain::new() } }
}

impl TimeChunk {
    fn new(rows: CValue, diffs: Vec<Diff>) -> Self {
        let mut chunk = TimeChunk { rows, diffs, start: 0, lower: Antichain::new() };
        chunk.set_lower();
        chunk
    }

    /// Sorts and consolidates rows `(t, key, val)` on a heap ([`heap::consolidate`]).
    fn form(rows: CValue, diffs: Vec<Diff>) -> Option<Self> {
        let mut h = Heap::new();
        let r = heap::view(&mut h, &rows);
        let d = h.leaf(Lane::I64(&diffs));
        let (at, sums) = heap::consolidate(&mut h, &r, None, &d);
        if h.rows(&sums) == 0 { return None; }
        let r = h.route_to(&r, &at);
        // The heap made every column read out (the route's gather, the sums): no input to share.
        TimeChunk::read_all(h, &CValue::Unit(0), vec![(r, sums)]).pop()
    }

    /// Chunks of rows and diffs that `h` holds, read out in one readout that consumes the heap
    /// ([`heap::read_all`]), sharing `input`'s columns where the heap left them unchanged.
    fn read_all(h: Heap, input: &CValue, parts: Vec<(V, V)>) -> Vec<Self> {
        let mut read = heap::read_all(h, input, parts.into_iter().flat_map(|(r, d)| [r, d]).collect()).into_iter();
        let mut out = Vec::new();
        while let (Some(rows), Some(diffs)) = (read.next(), read.next()) { out.push(TimeChunk::new(rows, diffs.into_i64("half_join diffs").unwrap())); }
        out
    }

    /// The number of rows not yet released.
    fn len(&self) -> usize { self.diffs.len() - self.start }

    /// The time lanes, as integers.
    fn lanes(&self) -> Vec<Cow<'_, [i64]>> { time_lanes(&self.rows) }

    /// The times, as a column; its lanes are shared, not copied.
    fn times(&self) -> ColTimes<Time> {
        let CValue::Prod(fields) = &self.rows else { panic!("half_join: rows that are not (t, key, val)") };
        ColTimes::from_value(fields[0].clone(), self.diffs.len())
    }

    /// Recompute `lower` from the rows not yet released: the minimal times among them, found on
    /// a heap ([`heap::minimal`]), with an owned time built for each minimal one alone.
    fn set_lower(&mut self) {
        let times = self.times();
        let mut h = Heap::new();
        let all = times.view(&mut h);
        let rest = heap::range(&mut h, &all, self.start, self.diffs.len());
        h.release(all);
        let minimal = heap::minimal(&mut h, rest, times.width());
        self.lower = minimal.into_iter().map(|t| Time::from_coordinates(t.into_iter().map(|x| x as u64))).collect();
    }

    /// The end of the rows `bound` unblocks: those before the bound in the total order, and those
    /// equal to it when `strict`. A bound may be a prefix of the lanes. No bound unblocks every row.
    fn unblocked(&self, bound: Option<&[i64]>, strict: bool) -> usize {
        let Some(bound) = bound else { return self.diffs.len() };
        let lanes = self.lanes();
        let (mut lo, mut hi) = (self.start, self.diffs.len());
        while lo < hi {
            let mid = (lo + hi) / 2;
            if before_at(lanes.iter().take(bound.len()).map(|lane| lane[mid]), bound.iter().copied(), strict) { lo = mid + 1 } else { hi = mid }
        }
        lo
    }

    /// Release the rows up to `end`, which no longer count towards `lower`.
    fn release_to(&mut self, end: usize) -> TimeChunk {
        let rows: Vec<usize> = (self.start..end).collect();
        let released = TimeChunk { rows: gather(&self.rows, &rows), diffs: self.diffs[self.start..end].to_vec(), start: 0, lower: Antichain::new() };
        self.start = end;
        self.set_lower();
        released
    }
}

/// Concatenate column blocks into one column, copying each block a range at a time.
///
/// Each block goes to corgi's multi-source `gather_lanes` as a list of one row that holds the
/// whole block, so the gather picks one row per block rather than one per row, and corgi copies
/// each block's elements as one range at every level it can (leaves, products, lists, references
/// into one arena); a sum falls back to row positions, as a gather of rows would. The result's
/// one list holds the concatenation.
fn concat_blocks(blocks: &[CValue]) -> CValue {
    if blocks.len() == 1 {
        return blocks[0].clone();
    }
    let lists: Vec<CValue> = blocks.iter().map(|b| CValue::List(corgi::Bounds::Stride(b.len(), 1), Box::new(b.clone()))).collect();
    let srcs: Vec<Option<&CValue>> = lists.iter().map(Some).collect();
    let picks: Vec<usize> = (0..blocks.len()).collect();
    let (_, column) = gather_lanes(&srcs, &picks, &vec![0; blocks.len()]).into_list("concat_blocks").unwrap();
    column
}

/// Staged updates as rows `(t, key, val)`, their times `width` lanes, and their diffs.
fn stage_rows(stage: Vec<CC>, width: usize) -> Option<(CValue, Vec<Diff>)> {
    if stage.is_empty() { return None; }
    assert!(stage.iter().all(|c| c.times().width() == width), "half_join: times of another width than the scope's");
    let keys = concat_blocks(&stage.iter().map(|c| c.keys.clone()).collect::<Vec<_>>());
    let vals = concat_blocks(&stage.iter().map(|c| c.vals.clone()).collect::<Vec<_>>());
    let lanes = concat_blocks(&stage.iter().map(|c| c.times().value()).collect::<Vec<_>>());
    let diffs: Vec<Diff> = stage.iter().flat_map(|c| c.diffs().iter().copied()).collect();
    Some((CValue::Prod(vec![lanes, keys, vals]), diffs))
}

/// The time lanes of rows `(t, key, val)`, as integers.
fn time_lanes(rows: &CValue) -> Vec<Cow<'_, [i64]>> {
    let CValue::Prod(fields) = rows else { panic!("half_join: rows that are not (t, key, val)") };
    let CValue::Prod(lanes) = &fields[0] else { panic!("half_join: a time that is not a tuple") };
    lanes.iter().map(|lane| lane.as_i64("half_join time lane").unwrap()).collect()
}

/// Rows `start..` of each part `(rows, start, diffs)`, in order, as one column and their diffs.
fn concat_parts(parts: &[(&CValue, usize, &[Diff])]) -> (CValue, Vec<Diff>) {
    if let [(rows, 0, diffs)] = parts { return ((*rows).clone(), diffs.to_vec()); }
    let sources: Vec<Option<&CValue>> = parts.iter().map(|p| Some(p.0)).collect();
    let (mut tags, mut offs, mut diffs) = (Vec::new(), Vec::new(), Vec::new());
    for (tag, (_, start, part)) in parts.iter().enumerate() {
        tags.resize(tags.len() + (part.len() - start), tag);
        offs.extend(*start..part.len());
        diffs.extend_from_slice(&part[*start..]);
    }
    (gather_lanes(&sources, &tags, &offs), diffs)
}

/// The unreleased rows of `chunks`, in order, as one column and their diffs.
fn live_rows(chunks: &[TimeChunk]) -> (CValue, Vec<Diff>) {
    concat_parts(&chunks.iter().map(|c| (&c.rows, c.start, &c.diffs[..])).collect::<Vec<_>>())
}

/// Merges chains of [`TimeChunk`]s, consolidating equal rows.
#[derive(Default)]
pub(super) struct TimeMerger;

impl Merger for TimeMerger {
    type Chunk = TimeChunk;

    /// Corgi's `Heap::merge` of the chains' unreleased rows: it sums the diffs of rows both hold,
    /// drops the sums of zero, and writes pieces of at most `TIME_TARGET` rows.
    fn merge(&mut self, list1: Vec<TimeChunk>, list2: Vec<TimeChunk>, output: &mut Vec<TimeChunk>, _stash: &mut Vec<TimeChunk>) {
        let (a, ad) = live_rows(&list1);
        let (b, bd) = live_rows(&list2);
        // A chain whose rows all cancelled has no chunks, and nothing to merge.
        if ad.is_empty() || bd.is_empty() { output.extend(list1.into_iter().chain(list2)); return; }
        let mut h = Heap::new();
        let (va, vb) = (heap::view(&mut h, &a), heap::view(&mut h, &b));
        let (da, db) = (h.leaf(Lane::I64(&ad)), h.leaf(Lane::I64(&bd)));
        let pieces = h.merge(&va, &da, &vb, &db, std::num::NonZeroUsize::new(TIME_TARGET));
        output.extend(TimeChunk::read_all(h, &CValue::Prod(vec![a.clone(), b.clone()]), pieces));
    }

    fn len(chunk: &TimeChunk) -> usize { chunk.len() }
}

/// Stages a lifted stream's updates and releases those the arrangement's frontier has unblocked.
///
/// An update at `t` is unblocked once no arrangement time that precedes it in the total order can
/// still arrive: the frontier's least element `b` bounds every time yet to come, so `t ≤ b` suffices
/// when only strictly earlier times meet `t`, and `t < b` when equal ones do too. An empty frontier
/// unblocks everything.
///
/// Updates wait in a merge ladder of chains in time order, so what a frontier releases from each
/// chain is a prefix: whole chunks from its front, and part of at most one more. Arrivals the
/// frontier already unblocks skip the ladder, and are released as they came, uncopied. Released
/// rows are in no order of keys: the tactic sorts them as it takes them.
pub(crate) struct HalfJoinBatcher {
    strict: bool,
    /// The number of lanes in a time: the scope depth, plus one.
    width: usize,
    /// Arrivals not yet sorted.
    stage: Vec<CC>,
    ladder: MergeLadder<TimeMerger>,
    /// The minimal times among retained updates.
    lower: Antichain<Time>,
}

impl HalfJoinBatcher {
    pub(crate) fn new(strict: bool, width: usize) -> Self {
        HalfJoinBatcher { strict, width, stage: Vec::new(), ladder: MergeLadder::new(None, 0), lower: Antichain::new() }
    }
}

impl Batcher<CC> for HalfJoinBatcher {
    fn insert(&mut self, container: &mut CC) {
        if !container.is_empty() {
            self.stage.push(std::mem::take(container));
        }
    }
}
impl Extract for HalfJoinBatcher {
    type Time = Time;
    type Output = Vec<Run>;

    fn extract<'a>(&'a mut self, frontier: AntichainRef<'_, Time>) -> (Option<Vec<Run>>, AntichainRef<'a, Time>) {
        let width = self.width;
        let least = frontier.iter().min();
        let mut strict = self.strict;
        // A coordinate no lane holds, past a loop's last round, is above every row's: the rows
        // before the bound are those at or before its prefix, which is the bound used.
        let bound: Option<Vec<i64>> = least.map(|b| {
            let coords = b.coordinates_at(width);
            let held: Vec<i64> = coords.iter().map_while(|&x| held(x)).collect();
            if held.len() < width { strict = true; }
            held
        });

        // Arrivals the bound already unblocks are released without entering the ladder.
        let (mut staged, mut blocked) = (Vec::new(), Vec::new());
        let mut unblocked = Vec::new();
        for c in std::mem::take(&mut self.stage) {
            let Some(b) = &bound else { staged.push(c); continue };
            before_bound(&c.times().lanes()[..b.len()], 0..c.len(), b, strict, &mut unblocked);
            // Most arrivals are released whole; look before listing rows.
            if !unblocked.contains(&false) { staged.push(c); continue; }
            let (now, later): (Vec<usize>, Vec<usize>) = (0..c.len()).partition(|&i| unblocked[i]);
            if now.is_empty() { blocked.push(c); }
            else {
                staged.push(c.select(&now));
                blocked.push(c.select(&later));
            }
        }
        if let Some(chunk) = stage_rows(blocked, width).and_then(|(rows, diffs)| TimeChunk::form(rows, diffs)) {
            self.ladder.insert_chain(vec![chunk]);
        }

        let mut released = Vec::new();
        self.ladder.retain_chains(|chain| {
            let whole = chain.iter().take_while(|c| c.unblocked(bound.as_deref(), strict) == c.diffs.len()).count();
            released.extend(chain.drain(..whole));
            if let Some(front) = chain.first_mut() {
                let end = front.unblocked(bound.as_deref(), strict);
                if end > front.start { released.push(front.release_to(end)); }
            }
        });
        self.lower = Antichain::new();
        for chunk in self.ladder.chains().flatten() {
            for t in chunk.lower.elements() { self.lower.insert(t.clone()); }
        }
        let released = (!released.is_empty() || !staged.is_empty()).then(|| into_runs(released, staged));
        (released, self.lower.borrow())
    }
}

/// Released rows, from chunks and from arrivals released on arrival, as runs, in the order they
/// are held: an arrival is one run, uncopied. Each source is dropped once its runs are formed.
fn into_runs(released: Vec<TimeChunk>, staged: Vec<CC>) -> Vec<Run> {
    let mut runs = Vec::new();
    for chunk in released {
        let CValue::Prod(fields) = &chunk.rows else { panic!("half_join: a time chunk that is not (t, key, val)") };
        Part { keys: fields[1].clone(), vals: &fields[2], times: chunk.lanes(), diffs: &chunk.diffs, rows: chunk.start..chunk.diffs.len() }.runs(RUN, &mut runs);
    }
    for c in staged {
        let (keys, vals, times, diffs) = c.into_parts();
        runs.push(Run { keys: crate::runtime::chunk::present_key(keys), vals, times, diffs });
    }
    runs
}

#[cfg(test)]
mod tests {
    use super::*;
    use super::super::test_util::*;
    use crate::runtime::chunk::recover_key;
    use crate::runtime::container::CorgiContainer;

    /// The batcher releases what the frontier's least element unblocks, and bounds what it keeps.
    #[test]
    fn releases_by_the_least_frontier_element() {
        let released = |strict: bool, frontier: &[Time]| -> (Vec<Time>, Vec<Time>) {
            let mut batcher = HalfJoinBatcher::new(strict, 2);
            let times = [t(1, 0), t(0, 5), t(0, 2)];
            batcher.insert(&mut container(&[1, 2, 3], &[0, 0, 0], &[(0, 0); 3], &times, &[1, 1, 1]));
            let frontier: Antichain<Time> = frontier.iter().cloned().collect();
            let (out, lower) = batcher.extract(frontier.borrow());
            let mut out: Vec<Time> = out.unwrap_or_default().iter().flat_map(|c| c.times().to_vec()).collect();
            out.sort();
            let mut lower = lower.to_vec();
            lower.sort();
            (out, lower)
        };
        assert_eq!(released(true, &[t(1, 0)]), (vec![t(0, 2), t(0, 5), t(1, 0)], vec![]));
        assert_eq!(released(false, &[t(1, 0)]), (vec![t(0, 2), t(0, 5)], vec![t(1, 0)]));
        // (0, [5]) and (1, [0]) are incomparable, so both bound what is kept.
        assert_eq!(released(false, &[t(0, 3), t(2, 0)]), (vec![t(0, 2)], vec![t(0, 5), t(1, 0)]));
        assert_eq!(released(true, &[]), (vec![t(0, 2), t(0, 5), t(1, 0)], vec![]));
    }

    /// Against a model that holds each update until the frontier unblocks it: over rounds of random
    /// arrivals, some already unblocked, and an advancing frontier, each extraction releases exactly
    /// the unblocked updates, and reports a bound that covers every update it
    /// keeps and holds only times it keeps.
    #[test]
    fn releases_what_the_model_releases() {
        use std::collections::BTreeMap;
        for strict in [false, true] {
            for seed in 0..40 {
                let mut rng = Rng(seed);
                let mut batcher = HalfJoinBatcher::new(strict, 2);
                let mut pending: BTreeMap<(Time, i64, i64), Diff> = BTreeMap::new();
                for round in 0..14u64 {
                    for _ in 0..rng.below(4) {
                        let n = rng.below(9) as usize;
                        let keys: Vec<i64> = (0..n).map(|_| rng.below(4) as i64).collect();
                        let vals: Vec<i64> = (0..n).map(|_| rng.below(3) as i64).collect();
                        let times: Vec<Time> = (0..n).map(|_| t(round / 3 + rng.below(3), rng.below(3))).collect();
                        let diffs: Vec<Diff> = (0..n).map(|_| rng.diff()).collect();
                        for i in 0..n { *pending.entry((times[i].clone(), keys[i], vals[i])).or_default() += diffs[i]; }
                        batcher.insert(&mut container(&keys, &vals, &vec![(0, 0); n], &times, &diffs));
                    }
                    let frontier: Antichain<Time> = if round == 13 { Antichain::new() } else { [t(round / 3, round % 3), t(round / 3 + 1, 0)].into_iter().collect() };
                    let bound = frontier.iter().min().cloned();
                    let unblocked = |time: &Time| bound.as_ref().is_none_or(|b| time < b || (strict && time == b));

                    let (out, lower) = batcher.extract(frontier.borrow());
                    let lower = lower.to_owned();
                    let mut got = Vec::new();
                    for chunk in out.unwrap_or_default() {
                        let c = CorgiContainer::new(recover_key(chunk.keys()), chunk.vals().clone(), chunk.times().clone(), chunk.diffs().to_vec());
                        got.extend(c.into_updates());
                    }
                    let released: Vec<_> = pending.keys().filter(|(time, _, _)| unblocked(time)).cloned().collect();
                    let mut expect = Vec::new();
                    for entry in released {
                        let d = pending.remove(&entry).unwrap();
                        let (time, k, v) = entry;
                        if d != 0 { expect.push(((int(k), tup(vec![int(v), tup(vec![int(0), int(0)])])), time, d)); }
                    }
                    assert_eq!(consolidated(got), consolidated(expect), "seed {seed}, round {round}, strict {strict}: the released updates");
                    for ((time, _, _), d) in pending.iter() {
                        assert!(*d == 0 || lower.less_equal(time), "seed {seed}, round {round}: the bound covers a kept update at {time:?}");
                    }
                    for b in lower.elements() {
                        assert!(pending.keys().any(|(time, _, _)| time == b), "seed {seed}, round {round}: the bound holds {b:?}, which no kept update has");
                    }
                }
                assert!(pending.values().all(|&d| d == 0), "an empty frontier releases everything");
            }
        }
    }
}
