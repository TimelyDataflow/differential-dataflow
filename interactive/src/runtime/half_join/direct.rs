//! A corgi half join that implements dogs3's [`HalfJoinTactic`] itself, with no proxy tactic between.
//!
//! PROTOTYPE, beside [`CorgiHalfJoinBackend`]. Select it with `DDIR_HALF_JOIN=direct`.
//!
//! # The algorithm, with times as columns of integers
//!
//! A released update is `(key, (val, s))` at time `t`, with diff `d`. It meets each arranged row
//! `(key, v1)` at time `t2`, with diff `d2`, where `t2` comes before `t`. Each meeting is one
//! output row: the projection of `(key, val, v1, s ∨ t2)`, at time `t`, with diff `d * d2`.
//!
//! Two time operations are needed, both on columns of integers:
//!
//! ```text
//!   t2 before t    compare coordinates in order; the first that differs decides.
//!                  Equal times count unless the half join is strict.
//!   s ∨ t2         the coordinate-wise max
//! ```
//!
//! Steps marked `[call]` are calls into the columnar framework, each made once for all the rows
//! at hand.
//!
//! ```text
//! prep(runs of released updates, arrangement batches, lower):
//!
//!   the released rows are taken a PASS at a time: the next rows, as they arrived, up to a bound
//!   for each pass:
//!     1. ORDER: sort the pass's rows by key, as a list of (key, where the row is)
//!          -- only the key column is read; no row is moved
//!     2. for each arrangement chunk, in order:
//!          SKIP the chunk unless a key of the pass is within the chunk's least and greatest keys
//!            -- decided from the chunk's two bounds, and a search of the pass's sorted keys
//!          FIND: search the chunk for the pass's distinct keys in that range, all together,
//!            both lists being in order
//!          PAIRS: each row of the pass with each of the chunk's rows of its identifier whose
//!            time, read as (stored ∨ since), is before the row's time
//!            -- a key with few rows on either side: every pair is compared
//!            -- a key with many rows on both sides: both are put in time order, and the chunk's
//!               rows before each of the pass's rows are then a prefix that only grows
//!          stop at a bound on pairs, and resume there on the next call
//!     3. if identifiers are hashes: [call: equal rows] the two real keys of each pair,
//!          and keep the pairs where they are equal
//!        [call: gather] each pair's key, value and arranged value
//!        data time = s ∨ (t2 as read), per coordinate the projection reads
//!        [call: projection] over all pairs
//!        yield the rows, each at its update's own time, with the product of the diffs
//! ```
//!
//! # What must hold
//!
//! * Arranged times are compared as read, and read the same way by every half join of one delta
//!   query: the order between `t2` and `t` decides which of the query's paths reports a pair.
//! * Nothing is netted. The half join is linear in both inputs, and rows that cancel produce
//!   outputs that cancel.
//!
//! TBD: should we consolidate updates before shipping them? Arranged rows that cancel as read,
//! such as the history an import is read past, give output rows that cancel, and a chain of
//! half joins multiplies them at each step. They are netted eventually, downstream. Netting
//! here would stop the growth at its source, and is best done knowing what the next operator
//! reads of a row, which this operator is not told.
//! * An identifier that holds several real keys has its pairs kept only where the real keys agree.
//!
//! # What it costs, and what bounds it
//!
//! * A chunk is opened by a pass only if one of the pass's keys lies within the chunk's bounds,
//!   and then it is searched once, for all of the pass's keys in order.
//! * One call opens a chunk at most once per pass, so at most (released rows / [`PASS`]) times,
//!   rounded up. [`PASS`] is the control: larger passes open chunks fewer times, and sort more
//!   rows at once. One pass for everything is a full sort; a pass of one row is a search per row.
//! * A pass holds 16 bytes for each of its rows, for the sorted list.
//! * A key costs one output row for each pair that meets, and time comparisons in proportion to
//!   its rows: with fewer than [`LONG`] rows on either side every pair is compared, at most
//!   [`LONG`] comparisons for each row of the other side; otherwise the key's rows in the pass
//!   and in the chunk are each sorted by time, once for the pass and once for each chunk opened.
//! * Under hashed identifiers each pair's real keys are compared, all of a container's at once.
//!   An identifier that holds several real keys forms pairs that this drops, which is work
//!   with no output.
//! * A call returns only with output, as the proxy tactic's does: rows that meet nothing are
//!   passed over without a return to the driver.

use std::ops::Range;
use std::rc::Rc;

use differential_dogs3::operators::half_join::HalfJoinTactic;
use timely::progress::Antichain;

use corgi::arrange::{equal_idx, gather_lanes};
use corgi::{shape_of_value, Demand, Graph, NumOp, Value as CValue};

use crate::ir::{Diff, Time};
use crate::runtime::chunk::{ident, key_is_hashed, recover_key_ref, CorgiChunk};
use crate::runtime::col_times::{ColTimes, Lanes};
use crate::runtime::container::CorgiContainer;
use crate::runtime::join::{demanded, Reads};
use crate::runtime::search::matching_ranges;

use super::backend::{run_fields, CorgiHalfJoinBackend};
use super::{NativeBatch, Run, CC};

/// Released rows per pass. One call opens a chunk at most once for each pass.
const PASS: usize = 1 << 20;

/// A key with at least this many rows in the pass, and in a chunk, is paired in time order.
const LONG: usize = 16;

/// Pairs per output container.
const PAIRS: usize = 1 << 18;

/// A half join over corgi chunks.
pub(crate) struct CorgiHalfJoinTactic {
    /// The projection, narrowed to what it reads; what that is; and the lanes in a time.
    projection: Rc<(Graph<NumOp>, Reads<4>, usize)>,
    /// Equal times do not meet.
    strict: bool,
    /// The arrangement is read as of this time.
    since: Vec<u64>,
    /// Released rows per pass.
    pass: usize,
    /// MEASUREMENT ONLY: passes, chunks opened, chunks skipped, released rows.
    counts: Rc<std::cell::Cell<[u64; 4]>>,
}

impl CorgiHalfJoinTactic {
    /// A half join with the projection `backend` compiled.
    pub(crate) fn new(backend: CorgiHalfJoinBackend, strict: bool, since: &Time) -> Self {
        // MEASUREMENT ONLY: the pass size can be set from outside.
        let pass = std::env::var("DDIR_HALF_JOIN_PASS").ok().and_then(|pass| pass.parse().ok()).unwrap_or(PASS);
        CorgiHalfJoinTactic { projection: Rc::new(backend.into_parts()), strict, since: since.coordinates().collect(), pass, counts: Default::default() }
    }
}

impl Drop for CorgiHalfJoinTactic {
    fn drop(&mut self) {
        let [passes, opened, skipped, rows] = self.counts.get();
        if std::env::var("DDIR_REDUCE_TIME").is_ok() { eprintln!("halfjoin visits: {passes} passes, {opened} chunks opened, {skipped} skipped, {rows} released rows"); }
    }
}

impl HalfJoinTactic<Time, NativeBatch, Run, CC> for CorgiHalfJoinTactic {
    fn prep(&mut self, runs: Vec<Run>, batches: Vec<NativeBatch>, _lower: Antichain<Time>) -> Box<dyn Iterator<Item = CC>> {
        Box::new(Unit { projection: Rc::clone(&self.projection), strict: self.strict, since: self.since.clone(), bound: self.pass.max(1), counts: Rc::clone(&self.counts), runs, batches, next: (0, 0), pass: None })
    }
}

/// One call's work: released runs against the arrangement's batches, a pass at a time.
struct Unit {
    projection: Rc<(Graph<NumOp>, Reads<4>, usize)>,
    strict: bool,
    since: Vec<u64>,
    /// Released rows per pass.
    bound: usize,
    counts: Rc<std::cell::Cell<[u64; 4]>>,
    runs: Vec<Run>,
    batches: Vec<NativeBatch>,
    /// The first released row not yet in a pass: a run, and a row of it.
    next: (usize, usize),
    pass: Option<Pass>,
}

/// Some released rows in key order, and how far their pairs have been yielded.
struct Pass {
    /// Each row's identifier, run, and place in the run; sorted by identifier. An identifier with
    /// at least [`LONG`] rows has them in time order.
    rows: Vec<(i64, u32, u32)>,
    /// The next pair: a chunk, a row of `rows`, and a row of the chunk. For a key paired in time
    /// order, the last is a place in `timed`'s order instead.
    at: (usize, usize, usize),
    /// For the key at hand in the chunk at hand, when it is paired in time order: where the key's
    /// rows start in `rows`, the chunk's rows of the key in order of time as read, and how many
    /// of them are before the row of `rows` at hand.
    timed: Option<(usize, Vec<usize>, usize)>,
    /// For the chunk at hand, once it is opened: the pass's distinct identifiers within its
    /// bounds, the rows of the chunk found for each that it holds, in order, and the first of
    /// those not yet passed.
    found: Option<(Vec<i64>, Vec<(usize, Range<usize>)>, usize)>,
}

/// The chunks of some batches that hold rows, in order.
fn chunks_of(batches: &[NativeBatch]) -> Vec<&CorgiChunk<Time, Diff>> {
    batches.iter().flat_map(|batch| batch.chunks.iter()).filter(|chunk| !chunk.diffs().is_empty()).collect()
}

impl Unit {
    /// The next pass: the next released rows, up to the bound, in key order. `false` if none are left.
    fn advance(&mut self) -> bool {
        let mut rows = Vec::new();
        let (mut run, mut row) = self.next;
        while run < self.runs.len() && rows.len() < self.bound {
            let ids = ident(self.runs[run].keys());
            let end = ids.len().min(row + (self.bound - rows.len()));
            rows.extend((row..end).map(|row| (ids[row], run as u32, row as u32)));
            (run, row) = if end == ids.len() { (run + 1, 0) } else { (run, end) };
        }
        self.next = (run, row);
        if rows.is_empty() { return false; }
        rows.sort_unstable();
        // A key with many rows has them put in time order, for `pairs` to meet a chunk's rows of
        // the key in time order too.
        let own: Vec<&[Vec<u64>]> = self.runs.iter().map(|run| run.times().raw_lanes()).collect();
        let lanes = own.iter().map(|own| own.len()).max().unwrap_or(0);
        let time = |row: &(i64, u32, u32), lane: usize| own[row.1 as usize].get(lane).map_or(0, |lane| lane[row.2 as usize]);
        let mut start = 0;
        while start < rows.len() {
            let mut end = start + 1;
            while end < rows.len() && rows[end].0 == rows[start].0 { end += 1; }
            if end - start >= LONG {
                rows[start..end].sort_unstable_by(|a, b| (0..lanes).map(|lane| time(a, lane).cmp(&time(b, lane))).find(|order| order.is_ne()).unwrap_or(std::cmp::Ordering::Equal));
            }
            start = end;
        }
        let mut counts = self.counts.get();
        counts[0] += 1;
        counts[3] += rows.len() as u64;
        self.counts.set(counts);
        self.pass = Some(Pass { rows, at: (0, 0, 0), timed: None, found: None });
        true
    }

    /// The current pass's next pairs, as a container; `None` when it has no more.
    fn pairs(&mut self, chunks: &[&CorgiChunk<Time, Diff>]) -> Option<CC> {
        let (graph, reads, width) = &*self.projection;
        let width = *width;
        let runs = &self.runs;
        let pass = self.pass.as_mut()?;
        // Each pair: a run and a row of it, and a chunk and a row of it.
        let (mut rs, mut us, mut cs, mut js) = (Vec::new(), Vec::new(), Vec::new(), Vec::new());
        let own: Vec<&[Vec<u64>]> = runs.iter().map(|run| run.times().raw_lanes()).collect();
        // Under hashed identifiers, a pair must also be of one real key.
        let hashed = runs.first().is_some_and(|run| key_is_hashed(run.keys()));
        let mut counts = self.counts.get();
        // Pairs are formed until some are kept, or the pass has no more.
        loop {
            let (mut c, mut q, mut j) = pass.at;
            // The pass's rows of the key at hand, found when the chunk holds many rows of it.
            let mut group = 0..0;
            'chunks: while c < chunks.len() {
                let chunk = chunks[c];
                let (lane, stored) = (ident(chunk.keys()), chunk.times().raw_lanes());
                // The pass's rows whose keys are within the chunk's bounds. With none, the chunk is not opened.
                let (least, greatest) = (lane[0], lane[lane.len() - 1]);
                let within = pass.rows.partition_point(|row| row.0 < least)..pass.rows.partition_point(|row| row.0 <= greatest);
                if within.is_empty() {
                    counts[2] += 1;
                    c += 1;
                    continue;
                }
                // FIND, once for the chunk: both lists ascend, and are searched together.
                let (ids, found, first) = pass.found.get_or_insert_with(|| {
                    counts[1] += 1;
                    let mut ids: Vec<i64> = pass.rows[within.clone()].iter().map(|row| row.0).collect();
                    ids.dedup();
                    let mut found = Vec::new();
                    matching_ranges(&ids, lane, &mut Vec::new(), &mut found);
                    (ids, found, 0)
                });
                q = q.max(within.start);
                while q < within.end {
                    let (id, run, u) = (pass.rows[q].0, pass.rows[q].1 as usize, pass.rows[q].2 as usize);
                    while *first < found.len() && ids[found[*first].0] < id { *first += 1; }
                    if let Some(held) = found.get(*first).filter(|held| ids[held.0] == id).map(|held| held.1.clone()) {
                        // Whether the chunk's row `j`, read as of `since`, is before the released row.
                        let before = |j: usize| {
                            for lane in 0..stored.len().max(own[run].len()).max(self.since.len()) {
                                let theirs = stored.get(lane).map_or(0, |lane| lane[j]).max(self.since.get(lane).copied().unwrap_or(0));
                                let ours = own[run].get(lane).map_or(0, |lane| lane[u]);
                                if theirs != ours { return theirs < ours; }
                            }
                            !self.strict
                        };
                        if held.len() >= LONG && !group.contains(&q) {
                            group = pass.rows.partition_point(|row| row.0 < id)..pass.rows.partition_point(|row| row.0 <= id);
                        }
                        if held.len() >= LONG && group.len() >= LONG {
                            // Many rows on both sides. The pass has the key's rows in time order; with
                            // the chunk's in time order too, those before each row of the pass are a
                            // prefix, which only grows from one row of the pass to the next.
                            if pass.timed.as_ref().map(|timed| timed.0) != Some(group.start) {
                                let read = |j: usize, lane: usize| stored.get(lane).map_or(0, |lane| lane[j]).max(self.since.get(lane).copied().unwrap_or(0));
                                let lanes = stored.len().max(self.since.len());
                                let mut order: Vec<usize> = held.clone().collect();
                                order.sort_unstable_by(|&a, &b| (0..lanes).map(|lane| read(a, lane).cmp(&read(b, lane))).find(|order| order.is_ne()).unwrap_or(std::cmp::Ordering::Equal));
                                pass.timed = Some((group.start, order, 0));
                            }
                            let (_, order, prefix) = pass.timed.as_mut().expect("set above");
                            while *prefix < order.len() && before(order[*prefix]) { *prefix += 1; }
                            while j < *prefix {
                                if us.len() >= PAIRS { break 'chunks; }
                                rs.push(run);
                                us.push(u);
                                cs.push(c);
                                js.push(order[j]);
                                j += 1;
                            }
                        } else {
                            j = j.max(held.start);
                            while j < held.end {
                                if us.len() >= PAIRS { break 'chunks; }
                                if before(j) {
                                    rs.push(run);
                                    us.push(u);
                                    cs.push(c);
                                    js.push(j);
                                }
                                j += 1;
                            }
                        }
                    }
                    (q, j) = (q + 1, 0);
                }
                (c, q) = (c + 1, 0);
                pass.found = None;
                pass.timed = None;
            }
            pass.at = (c, q, j);
            self.counts.set(counts);
            // Under hashed identifiers, the pairs of one real key are kept: [call: equal rows], once
            // for each run and chunk the pairs are of.
            if hashed {
                let mut order: Vec<usize> = (0..us.len()).collect();
                order.sort_unstable_by_key(|&pair| (rs[pair], cs[pair]));
                let mut keep = vec![true; us.len()];
                let (mut left, mut right) = (Vec::new(), Vec::new());
                for group in order.chunk_by(|&a, &b| (rs[a], cs[a]) == (rs[b], cs[b])) {
                    left.clear();
                    right.clear();
                    left.extend(group.iter().map(|&pair| us[pair]));
                    right.extend(group.iter().map(|&pair| js[pair]));
                    let signs = equal_idx(recover_key_ref(runs[rs[group[0]]].keys()), recover_key_ref(chunks[cs[group[0]]].keys()), &left, &right);
                    for (&pair, sign) in group.iter().zip(signs) { keep[pair] = sign == 0; }
                }
                if keep.contains(&false) {
                    for column in [&mut rs, &mut us, &mut cs, &mut js] {
                        let mut pair = 0;
                        column.retain(|_| { pair += 1; keep[pair - 1] });
                    }
                }
            }
            // Pairs that were all of other keys leave nothing to ship, with more perhaps to come.
            if !us.is_empty() { break; }
            if pass.at.0 >= chunks.len() { return None; }
        }

        // The projection, over each pair's key, value, arranged value and joined data time, each
        // projected to what is read of it.
        let rows = us.len();
        let [dk, d0, d1, dt] = &reads.columns;
        let many = |demand: &Demand, columns: Vec<&CValue>, tags: &[usize], offsets: &[usize]| {
            if *demand == Demand::None { return CValue::Unit(rows); }
            let columns = demanded(demand, columns.into_iter());
            gather_lanes(&columns.iter().map(|column| Some(&**column)).collect::<Vec<_>>(), tags, offsets)
        };
        let keys = many(dk, runs.iter().map(|run| recover_key_ref(run.keys())).collect(), &rs, &us);
        let vals = many(d0, runs.iter().map(|run| &run_fields(run)[0]).collect(), &rs, &us);
        let arranged = many(d1, chunks.iter().map(|chunk| chunk.vals()).collect(), &cs, &js);
        let time = if *dt == Demand::None { CValue::Unit(rows) } else {
            let data: Vec<&[CValue]> = runs.iter().map(|run| {
                let CValue::Prod(data) = &run_fields(run)[1] else { panic!("half_join: a time as data that is not a tuple") };
                assert_eq!(data.len(), width, "half_join: a time as data of the wrong width");
                &data[..]
            }).collect();
            let lanes = (0..width).map(|lane| {
                if matches!(dt, Demand::Prod(fields) if fields[lane] == Demand::None) { return CValue::Unit(rows); }
                let data: Vec<std::borrow::Cow<[i64]>> = data.iter().map(|data| data[lane].as_i64("half_join time lane").unwrap()).collect();
                let since = self.since.get(lane).copied().unwrap_or(0);
                CValue::i64((0..rows).map(|pair| {
                    let theirs = chunks[cs[pair]].times().raw_lanes().get(lane).map_or(0, |lane| lane[js[pair]]).max(since);
                    data[rs[pair]][us[pair]].max(theirs as i64)
                }).collect())
            }).collect();
            dt.project(CValue::Prod(lanes)).expect("the joined data time's demand")
        };
        let argument = reads.argument.project(CValue::Prod(vec![keys, vals, arranged, time])).expect("the half join's input has the shape its demand is on");
        let shape = shape_of_value(&argument);
        assert!(shape == reads.shape, "half_join: pairs read as {shape} reached a projection narrowed to {}", reads.shape);
        let mut columns = corgi::eval_graph(graph, argument).into_prod("half_join projection").unwrap();
        let vals = columns.pop().unwrap();
        let keys = columns.pop().unwrap();
        let diffs = (0..rows).map(|pair| runs[rs[pair]].diffs()[us[pair]] * chunks[cs[pair]].diffs()[js[pair]]).collect();
        // Each output row is at its released row's own time.
        let lanes = (0..own.iter().map(|own| own.len()).max().unwrap_or(0))
            .map(|lane| (0..rows).map(|pair| own[rs[pair]].get(lane).map_or(0, |lane| lane[us[pair]])).collect()).collect();
        Some(CorgiContainer { keys, vals, times: ColTimes::from_raw_lanes(lanes, rows), diffs })
    }
}

impl Iterator for Unit {
    type Item = CC;

    fn next(&mut self) -> Option<CC> {
        // The batches are held by the unit, and outlive the borrow.
        let batches = self.batches.clone();
        let chunks = chunks_of(&batches);
        if chunks.is_empty() { return None; }
        loop {
            if let Some(container) = self.pairs(&chunks) { return Some(container); }
            if !self.advance() { return None; }
        }
    }
}

/// MEASUREMENT ONLY: a half-join tactic and batcher that report the time they took, when dropped.
pub(crate) struct Timed<X> { pub(crate) inner: X, pub(crate) name: &'static str, pub(crate) spent: Rc<std::cell::Cell<std::time::Duration>> }

impl<T, B, C0, C1: 'static, X: HalfJoinTactic<T, B, C0, C1>> HalfJoinTactic<T, B, C0, C1> for Timed<X> {
    fn prep(&mut self, chunks: Vec<C0>, batches: Vec<B>, lower: Antichain<T>) -> Box<dyn Iterator<Item = C1>> {
        let start = std::time::Instant::now();
        let mut inner = self.inner.prep(chunks, batches, lower);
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

impl<C, X: differential_dataflow::batcher::Batcher<C>> differential_dataflow::batcher::Batcher<C> for Timed<X> {
    fn insert(&mut self, container: &mut C) {
        let start = std::time::Instant::now();
        self.inner.insert(container);
        self.spent.set(self.spent.get() + start.elapsed());
    }
}

impl<X: differential_dataflow::batcher::Extract> differential_dataflow::batcher::Extract for Timed<X> {
    type Time = X::Time;
    type Output = X::Output;
    fn extract<'a>(&'a mut self, upper: timely::progress::frontier::AntichainRef<'_, Self::Time>) -> (Option<Self::Output>, timely::progress::frontier::AntichainRef<'a, Self::Time>) {
        let start = std::time::Instant::now();
        let spent = Rc::clone(&self.spent);
        let result = self.inner.extract(upper);
        spent.set(spent.get() + start.elapsed());
        result
    }
}

impl<X> Drop for Timed<X> {
    fn drop(&mut self) {
        if std::env::var("DDIR_REDUCE_TIME").is_ok() { eprintln!("{}: {:.1} ms", self.name, self.spent.get().as_secs_f64() * 1e3); }
    }
}
