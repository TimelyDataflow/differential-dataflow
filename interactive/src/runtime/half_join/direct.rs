//! A corgi half join that implements dogs3's [`HalfJoinTactic`] itself, with no proxy tactic between.
//!
//! It stands beside [`CorgiHalfJoinBackend`], which the proxy tactic drives and which is the default.
//! `DDIR_HALF_JOIN=direct` selects this one. The switch is temporary: one of the two is to be removed.
//! It takes released rows as the batcher holds them, not in identifier order, and sorts each pass itself.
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
//!        NET the rows: for a key with several, [call: sort by (key, value, s, t)], sum the
//!          diffs of equal rows, and drop zeros     -- of value and s, only what is read
//!        per key: its row at the least time, and the least of its rows' s, per coordinate
//!     2. for each arrangement chunk, in order:
//!          SKIP the chunk unless a key of the pass is within the chunk's least and greatest keys
//!            -- decided from the chunk's two bounds, and a search of the pass's sorted keys
//!          FIND: search the chunk for the pass's distinct keys in that range, all together,
//!            both lists being in order
//!          EARLY: a chunk row whose time, read as (stored ∨ since), is before the least time
//!            of its key in the pass is before all of the key's rows; it is set aside
//!          PAIRS: each row of the pass with each other chunk row of its identifier whose time
//!            as read is before the row's time
//!            -- a key with few rows on either side: every pair is compared
//!            -- a key with many rows on both sides: both are put in time order, and the chunk's
//!               rows before each of the pass's rows are then a prefix that only grows
//!     3. after the last chunk, NET the early rows of each key, from all chunks:
//!          for a key with several, [call: sort by (key, value, t2 as read ∨ the key's least s)],
//!            sum the diffs of equal rows, and drop zeros     -- of each, only what is read
//!          PAIRS: each row of the pass with each early row left of its key; no time is compared
//!     pairs are formed up to a bound, and resumed from there on the next call; for each lot:
//!     4. if identifiers are hashes: [call: equal rows] the two real keys of each pair,
//!          and keep the pairs where they are equal
//!        [call: gather] each pair's key, value and arranged value
//!        data time = s ∨ (t2 as read), per coordinate the projection reads
//!        [call: projection] over all pairs
//!        yield the rows, each at its update's own time, with the product of the netted diffs
//! ```
//!
//! # What must hold
//!
//! * Arranged times are compared as read, and read the same way by every half join of one delta
//!   query: the order between `t2` and `t` decides which of the query's paths reports a pair.
//!   Netting moves no time that is compared: the early rows are found by comparing times as
//!   read, and are then known to meet every row of their key.
//! * Early rows may be netted as of the key's least `s` because an output's data time is
//!   `s ∨ t2`, and every `s` of the key is at or beyond the least: `s ∨ t2 = s ∨ (t2 ∨ least)`.
//! * Rows are netted only where the output cannot tell them apart: equal in the real key, in
//!   what the projection reads of the value and the data time, and for released rows in `t`.
//! * An identifier that holds several real keys has its pairs kept only where the real keys agree.
//!
//! # Why both inputs are netted, and the output is not
//!
//! The half join is linear in both inputs, so rows that cancel produce outputs that cancel, and
//! a chain of half joins would multiply them at each step. Netting the arranged rows means the
//! pairs that would cancel are never formed. Netting the released rows nets what the stage
//! before shipped, after its projection. The last stage's output is left to whoever reads it.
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
//! * A pass also holds 12 bytes for each early row until they are netted, and 24 for each left.
//!
//! # Known limits
//!
//! * Netting is within a pass. Released rows that cancel in different passes are both paired, and
//!   arranged rows are netted only if they are before every row of their key in the pass: a row
//!   between two of the key's times is paired as stored.
//! * A key's early rows are sorted by value whenever it has several, though rows of one chunk
//!   are stored in that order already.
//! * A chunk carries no key bounds of its own: the test for skipping it reads the first and last
//!   rows of its key column.

use std::ops::Range;
use std::rc::Rc;

use differential_dogs3::operators::half_join::HalfJoinTactic;
use timely::progress::Antichain;

use corgi::arrange::{equal_idx, gather_lanes, sort_blocks};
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
}

impl CorgiHalfJoinTactic {
    /// A half join with the projection `backend` compiled.
    pub(crate) fn new(backend: CorgiHalfJoinBackend, strict: bool, since: &Time) -> Self {
        // TEMPORARY, FOR TESTS: `DDIR_HALF_JOIN_PASS` sets the pass size, so that small inputs take many passes.
        let pass = std::env::var("DDIR_HALF_JOIN_PASS").ok().and_then(|pass| pass.parse().ok()).unwrap_or(PASS);
        CorgiHalfJoinTactic { projection: Rc::new(backend.into_parts()), strict, since: since.coordinates().collect(), pass }
    }
}

impl HalfJoinTactic<Time, NativeBatch, Run, CC> for CorgiHalfJoinTactic {
    fn prep(&mut self, runs: Vec<Run>, batches: Vec<NativeBatch>, _lower: Antichain<Time>) -> Box<dyn Iterator<Item = CC>> {
        Box::new(Unit { projection: Rc::clone(&self.projection), strict: self.strict, since: self.since.clone(), bound: self.pass.max(1), runs, batches, next: (0, 0), pass: None })
    }
}

/// One call's work: released runs against the arrangement's batches, a pass at a time.
struct Unit {
    projection: Rc<(Graph<NumOp>, Reads<4>, usize)>,
    strict: bool,
    since: Vec<u64>,
    /// Released rows per pass.
    bound: usize,
    runs: Vec<Run>,
    batches: Vec<NativeBatch>,
    /// The first released row not yet in a pass: a run, and a row of it.
    next: (usize, usize),
    pass: Option<Pass>,
}

/// Some released rows in key order, and how far their pairs have been yielded.
struct Pass {
    /// Each row's identifier, run, and place in the run; sorted by identifier. An identifier with
    /// at least [`LONG`] rows has them in time order. Rows equal in all that is read are one row.
    rows: Vec<(i64, u32, u32)>,
    /// Each row's diff: its own, summed with those of the rows equal to it.
    diffs: Vec<Diff>,
    /// Each row's key: the identifiers, numbered in order.
    key: Vec<u32>,
    /// Per key, where its rows start in `rows`, and one entry more for the end.
    starts: Vec<usize>,
    /// Per key, the row of `rows` with its least time.
    least: Vec<usize>,
    /// Per key, the least data time of its rows, a lane at a time: `width` to a key. Empty when
    /// the projection reads no time.
    meets: Vec<u64>,
    /// The next pair: a chunk, a row of `rows`, and a place in `late`'s list. Past the last chunk
    /// the third is a place among the key's rows of `netted`.
    at: (usize, usize, usize),
    /// For the key at hand in the chunk at hand: the key, the chunk's rows of it that are not
    /// early, and, when they are in order of time as read, how many are before the row of `rows`
    /// at hand.
    late: (u32, Vec<usize>, Option<usize>),
    /// The early rows met so far: arranged rows before every row of their key in the pass. Each
    /// is a key, a chunk, and a row of it.
    early: Vec<(u32, u32, u32)>,
    /// The early rows netted, once every chunk is passed: a key, a chunk and row that stand for
    /// the rows equal to it, and their summed diff; by key.
    netted: Option<Vec<(u32, u32, u32, Diff)>>,
    /// For the chunk at hand, once it is opened: the pass's distinct identifiers within its
    /// bounds, the rows of the chunk found for each that it holds, in order, and the first of
    /// those not yet passed.
    found: Option<(Vec<i64>, Vec<(usize, Range<usize>)>, usize)>,
}

/// The rows of `columns` at `tags` and `offsets`, projected to `demand`.
fn gathered(demand: &Demand, columns: Vec<&CValue>, tags: &[usize], offsets: &[usize]) -> CValue {
    if *demand == Demand::None { return CValue::Unit(tags.len()); }
    let columns = demanded(demand, columns.into_iter());
    gather_lanes(&columns.iter().map(|column| Some(&**column)).collect::<Vec<_>>(), tags, offsets)
}

/// Sum the diffs of equal rows. `rows` are in blocks by `labels`, which ascend, and rows of one
/// block are equal when they are equal in every one of `fields`. Calls `kept` with one row of
/// each set of equal rows whose diffs do not sum to zero, and the sum.
fn net(labels: &[u64], fields: Vec<CValue>, diff: impl Fn(usize) -> Diff, mut kept: impl FnMut(usize, Diff)) {
    // With nothing to tell rows apart, a block is one set.
    let (perm, groups) = if fields.is_empty() { ((0..labels.len()).collect(), labels.to_vec()) } else { sort_blocks(labels, &CValue::Prod(fields)) };
    let mut at = 0;
    while at < perm.len() {
        let mut sum = diff(perm[at]);
        let mut next = at + 1;
        while next < perm.len() && groups[next] == groups[at] {
            sum += diff(perm[next]);
            next += 1;
        }
        if sum != 0 { kept(perm[at], sum); }
        at = next;
    }
}

/// The chunks of some batches that hold rows, in order.
fn chunks_of(batches: &[NativeBatch]) -> Vec<&CorgiChunk<Time, Diff>> {
    batches.iter().flat_map(|batch| batch.chunks.iter()).filter(|chunk| !chunk.diffs().is_empty()).collect()
}

impl Unit {
    /// The next pass: the next released rows, up to the bound, netted and in key order. `false`
    /// if none are left.
    fn advance(&mut self) -> bool {
        let (_, reads, width) = &*self.projection;
        let width = *width;
        let [_, d0, _, dt] = &reads.columns;
        let runs = &self.runs;
        let own: Vec<&[Vec<u64>]> = runs.iter().map(|run| run.times().raw_lanes()).collect();
        let lanes = own.iter().map(|own| own.len()).max().unwrap_or(0);
        let time = |row: &(i64, u32, u32), lane: usize| own[row.1 as usize].get(lane).map_or(0, |lane| lane[row.2 as usize]);
        let by_time = |a: &(i64, u32, u32), b: &(i64, u32, u32)| (0..lanes).map(|lane| time(a, lane).cmp(&time(b, lane))).find(|order| order.is_ne()).unwrap_or(std::cmp::Ordering::Equal);
        let hashed = runs.first().is_some_and(|run| key_is_hashed(run.keys()));
        // Each run's time as data, by lane, if the projection reads any of it.
        let data: Vec<Vec<std::borrow::Cow<[i64]>>> = if *dt == Demand::None { Vec::new() } else {
            runs.iter().map(|run| {
                let CValue::Prod(data) = &run_fields(run)[1] else { panic!("half_join: a time as data that is not a tuple") };
                assert_eq!(data.len(), width, "half_join: a time as data of the wrong width");
                data.iter().map(|lane| lane.as_i64("half_join time lane").unwrap()).collect()
            }).collect()
        };
        loop {
            let mut rows = Vec::new();
            let (mut run, mut row) = self.next;
            while run < runs.len() && rows.len() < self.bound {
                let ids = ident(runs[run].keys());
                let end = ids.len().min(row + (self.bound - rows.len()));
                rows.extend((row..end).map(|row| (ids[row], run as u32, row as u32)));
                (run, row) = if end == ids.len() { (run + 1, 0) } else { (run, end) };
            }
            self.next = (run, row);
            if rows.is_empty() { return false; }
            rows.sort_unstable();
            // NET the rows: those of one identifier that are equal in all that is read, and at one
            // time, are one row with their summed diff. An identifier with one row has nothing to net.
            let (mut multi, mut labels) = (Vec::new(), Vec::new());
            let mut start = 0;
            while start < rows.len() {
                let mut end = start + 1;
                while end < rows.len() && rows[end].0 == rows[start].0 { end += 1; }
                if end - start > 1 {
                    multi.extend(start..end);
                    labels.extend(std::iter::repeat_n(start as u64, end - start));
                }
                start = end;
            }
            let mut diffs: Vec<Diff> = rows.iter().map(|row| runs[row.1 as usize].diffs()[row.2 as usize]).collect();
            if !multi.is_empty() {
                let tags: Vec<usize> = multi.iter().map(|&q| rows[q].1 as usize).collect();
                let offsets: Vec<usize> = multi.iter().map(|&q| rows[q].2 as usize).collect();
                let mut fields = Vec::new();
                if hashed { fields.push(gathered(&Demand::All, runs.iter().map(|run| recover_key_ref(run.keys())).collect(), &tags, &offsets)); }
                if *d0 != Demand::None { fields.push(gathered(d0, runs.iter().map(|run| &run_fields(run)[0]).collect(), &tags, &offsets)); }
                if *dt != Demand::None { fields.push(gathered(dt, runs.iter().map(|run| &run_fields(run)[1]).collect(), &tags, &offsets)); }
                for lane in 0..lanes { fields.push(CValue::i64(multi.iter().map(|&q| time(&rows[q], lane) as i64).collect())); }
                let mut keep = vec![true; rows.len()];
                for &q in &multi { keep[q] = false; }
                let mut sums = Vec::new();
                net(&labels, fields, |at| diffs[multi[at]], |at, sum| sums.push((multi[at], sum)));
                for (q, sum) in sums {
                    keep[q] = true;
                    diffs[q] = sum;
                }
                if keep.contains(&false) {
                    let mut q = 0;
                    rows.retain(|_| { q += 1; keep[q - 1] });
                    let mut q = 0;
                    diffs.retain(|_| { q += 1; keep[q - 1] });
                }
                if rows.is_empty() { continue; }
            }
            // The keys: each identifier's rows, the one at its least time, and its least data time.
            // A key with many rows has them put in time order, for `pairs` to meet a chunk's rows
            // of the key in time order too.
            let (mut key, mut starts, mut least, mut meets) = (Vec::with_capacity(rows.len()), vec![0], Vec::new(), Vec::new());
            let mut start = 0;
            while start < rows.len() {
                let mut end = start + 1;
                while end < rows.len() && rows[end].0 == rows[start].0 { end += 1; }
                if end - start >= LONG {
                    let mut group: Vec<((i64, u32, u32), Diff)> = rows[start..end].iter().copied().zip(diffs[start..end].iter().copied()).collect();
                    group.sort_unstable_by(|a, b| by_time(&a.0, &b.0));
                    for (at, (row, diff)) in group.into_iter().enumerate() { (rows[start + at], diffs[start + at]) = (row, diff); }
                }
                least.push((start..end).min_by(|&a, &b| by_time(&rows[a], &rows[b])).expect("a key has a row"));
                if *dt != Demand::None {
                    for lane in 0..width {
                        meets.push(rows[start..end].iter().map(|row| data[row.1 as usize][lane][row.2 as usize] as u64).min().expect("a key has a row"));
                    }
                }
                key.extend(std::iter::repeat_n(starts.len() as u32 - 1, end - start));
                starts.push(end);
                start = end;
            }
            self.pass = Some(Pass { rows, diffs, key, starts, least, meets, at: (0, 0, 0), late: (u32::MAX, Vec::new(), None), early: Vec::new(), netted: None, found: None });
            return true;
        }
    }

    /// The current pass's next pairs, as a container; `None` when it has no more.
    fn pairs(&mut self, chunks: &[&CorgiChunk<Time, Diff>]) -> Option<CC> {
        let (graph, reads, width) = &*self.projection;
        let width = *width;
        let [dk, d0, d1, dt] = &reads.columns;
        let runs = &self.runs;
        let (since, strict) = (&self.since, self.strict);
        let pass = self.pass.as_mut()?;
        // Each pair: a run and a row of it, a chunk and a row of it, and the product of their
        // diffs as netted.
        let (mut rs, mut us, mut cs, mut js, mut ds) = (Vec::new(), Vec::new(), Vec::new(), Vec::new(), Vec::<Diff>::new());
        let own: Vec<&[Vec<u64>]> = runs.iter().map(|run| run.times().raw_lanes()).collect();
        // Under hashed identifiers, a pair must also be of one real key.
        let hashed = runs.first().is_some_and(|run| key_is_hashed(run.keys()));
        // A chunk row's time as read, by lane.
        let read = |stored: &[Vec<u64>], j: usize, lane: usize| stored.get(lane).map_or(0, |lane| lane[j]).max(since.get(lane).copied().unwrap_or(0));
        // Whether a chunk's row `j`, as read, is before a released row.
        let before = |stored: &[Vec<u64>], j: usize, row: &(i64, u32, u32)| {
            let (run, u) = (row.1 as usize, row.2 as usize);
            for lane in 0..stored.len().max(own[run].len()).max(since.len()) {
                let (theirs, ours) = (read(stored, j, lane), own[run].get(lane).map_or(0, |lane| lane[u]));
                if theirs != ours { return theirs < ours; }
            }
            !strict
        };
        // Pairs are formed until some are kept, or the pass has no more.
        loop {
            let (mut c, mut q, mut j) = pass.at;
            'chunks: while c < chunks.len() {
                let chunk = chunks[c];
                let (lane, stored) = (ident(chunk.keys()), chunk.times().raw_lanes());
                // The pass's rows whose keys are within the chunk's bounds. With none, the chunk is not opened.
                let (least, greatest) = (lane[0], lane[lane.len() - 1]);
                let within = pass.rows.partition_point(|row| row.0 < least)..pass.rows.partition_point(|row| row.0 <= greatest);
                if within.is_empty() { c += 1; continue; }
                // FIND, once for the chunk: both lists ascend, and are searched together.
                let (ids, found, first) = pass.found.get_or_insert_with(|| {
                    let mut ids: Vec<i64> = pass.rows[within.clone()].iter().map(|row| row.0).collect();
                    ids.dedup();
                    let mut found = Vec::new();
                    matching_ranges(&ids, lane, &mut Vec::new(), &mut found);
                    (ids, found, 0)
                });
                q = q.max(within.start);
                while q < within.end {
                    let id = pass.rows[q].0;
                    while *first < found.len() && ids[found[*first].0] < id { *first += 1; }
                    if let Some(held) = found.get(*first).filter(|held| ids[held.0] == id).map(|held| held.1.clone()) {
                        let key = pass.key[q];
                        // EARLY, once for the key in the chunk: the chunk's rows before the key's
                        // least row are before all of its rows. They are set aside, to be netted
                        // across chunks and paired after the last one. The rest are paired here.
                        if pass.late.0 != key {
                            let (least, list) = (&pass.rows[pass.least[key as usize]], &mut pass.late.1);
                            list.clear();
                            for j in held {
                                if before(stored, j, least) { pass.early.push((key, c as u32, j as u32)); } else { list.push(j); }
                            }
                            // Many rows on both sides. The pass has the key's rows in time order; with
                            // the chunk's in time order too, those before each row of the pass are a
                            // prefix, which only grows from one row of the pass to the next.
                            let timed = list.len() >= LONG && pass.starts[key as usize + 1] - pass.starts[key as usize] >= LONG;
                            if timed {
                                let lanes = stored.len().max(since.len());
                                list.sort_unstable_by(|&a, &b| (0..lanes).map(|lane| read(stored, a, lane).cmp(&read(stored, b, lane))).find(|order| order.is_ne()).unwrap_or(std::cmp::Ordering::Equal));
                            }
                            (pass.late.0, pass.late.2) = (key, timed.then_some(0));
                        }
                        let (row, list) = (&pass.rows[q], &pass.late.1);
                        let diff = pass.diffs[q];
                        if let Some(prefix) = &mut pass.late.2 {
                            while *prefix < list.len() && before(stored, list[*prefix], row) { *prefix += 1; }
                            while j < *prefix {
                                if us.len() >= PAIRS { break 'chunks; }
                                rs.push(row.1 as usize);
                                us.push(row.2 as usize);
                                cs.push(c);
                                js.push(list[j]);
                                ds.push(diff * chunk.diffs()[list[j]]);
                                j += 1;
                            }
                        } else {
                            while j < list.len() {
                                if us.len() >= PAIRS { break 'chunks; }
                                if before(stored, list[j], row) {
                                    rs.push(row.1 as usize);
                                    us.push(row.2 as usize);
                                    cs.push(c);
                                    js.push(list[j]);
                                    ds.push(diff * chunk.diffs()[list[j]]);
                                }
                                j += 1;
                            }
                        }
                    }
                    (q, j) = (q + 1, 0);
                }
                (c, q) = (c + 1, 0);
                pass.found = None;
                pass.late.0 = u32::MAX;
            }
            // Past the last chunk: the early rows are netted, and each meets every row of its key.
            if c == chunks.len() {
                let netted = pass.netted.get_or_insert_with(|| {
                    let mut early = std::mem::take(&mut pass.early);
                    // Each chunk gave its rows in key order: a sort that finds such runs merges them.
                    early.sort();
                    let mut netted = Vec::with_capacity(early.len());
                    // NET the early rows of a key, from all chunks: those equal in all that is read are
                    // one row with their summed diff. A key with one early row has nothing to net.
                    let (mut multi, mut labels) = (Vec::new(), Vec::new());
                    for group in early.chunk_by(|a, b| a.0 == b.0) {
                        if group.len() == 1 {
                            netted.push((group[0].0, group[0].1, group[0].2, chunks[group[0].1 as usize].diffs()[group[0].2 as usize]));
                        } else {
                            multi.extend_from_slice(group);
                            labels.extend(std::iter::repeat_n(group[0].0 as u64, group.len()));
                        }
                    }
                    if !multi.is_empty() {
                        let tags: Vec<usize> = multi.iter().map(|row| row.1 as usize).collect();
                        let offsets: Vec<usize> = multi.iter().map(|row| row.2 as usize).collect();
                        let mut fields = Vec::new();
                        if hashed { fields.push(gathered(&Demand::All, chunks.iter().map(|chunk| recover_key_ref(chunk.keys())).collect(), &tags, &offsets)); }
                        if *d1 != Demand::None { fields.push(gathered(d1, chunks.iter().map(|chunk| chunk.vals()).collect(), &tags, &offsets)); }
                        // The time, where the projection reads it: an output's data time is the
                        // row's time as read joined with a data time of the key, each of which is at
                        // or beyond the key's least, so rows that agree once joined with the least
                        // give the same outputs.
                        if *dt != Demand::None {
                            for lane in (0..width).filter(|&lane| !matches!(dt, Demand::Prod(fields) if fields[lane] == Demand::None)) {
                                fields.push(CValue::i64(multi.iter().map(|&(key, chunk, row)| {
                                    read(chunks[chunk as usize].times().raw_lanes(), row as usize, lane).max(pass.meets[key as usize * width + lane]) as i64
                                }).collect()));
                            }
                        }
                        net(&labels, fields, |at| chunks[multi[at].1 as usize].diffs()[multi[at].2 as usize], |at, sum| netted.push((multi[at].0, multi[at].1, multi[at].2, sum)));
                        // Two runs in key order: the keys with one early row, and the rest.
                        netted.sort_by_key(|row| row.0);
                    }
                    netted
                });
                let mut from = 0;
                'rows: while q < pass.rows.len() {
                    let (key, row) = (pass.key[q], &pass.rows[q]);
                    // Keys ascend in both lists.
                    while from < netted.len() && netted[from].0 < key { from += 1; }
                    while from + j < netted.len() && netted[from + j].0 == key {
                        if us.len() >= PAIRS { break 'rows; }
                        let (_, chunk, early, diff) = netted[from + j];
                        rs.push(row.1 as usize);
                        us.push(row.2 as usize);
                        cs.push(chunk as usize);
                        js.push(early as usize);
                        ds.push(pass.diffs[q] * diff);
                        j += 1;
                    }
                    (q, j) = (q + 1, 0);
                }
            }
            pass.at = (c, q, j);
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
                    let mut pair = 0;
                    ds.retain(|_| { pair += 1; keep[pair - 1] });
                }
            }
            // Pairs that were all of other keys leave nothing to ship, with more perhaps to come.
            if !us.is_empty() { break; }
            if pass.at.0 >= chunks.len() && pass.at.1 >= pass.rows.len() { return None; }
        }

        // The projection, over each pair's key, value, arranged value and joined data time, each
        // projected to what is read of it.
        let rows = us.len();
        let many = gathered;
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
        // Each output row is at its released row's own time.
        let lanes = (0..own.iter().map(|own| own.len()).max().unwrap_or(0))
            .map(|lane| (0..rows).map(|pair| own[rs[pair]].get(lane).map_or(0, |lane| lane[us[pair]])).collect()).collect();
        Some(CorgiContainer { keys, vals, times: ColTimes::from_raw_lanes(lanes, rows), diffs: ds })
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
