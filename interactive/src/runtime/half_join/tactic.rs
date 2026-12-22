//! The corgi half join: dogs3's [`HalfJoinTactic`], over corgi chunks.
//!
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
//!     Repeat steps 2 and 3 for disjoint ranges of the pass's distinct identifiers.
//!     2. for each arrangement chunk covering keys in the range:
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
//! * Each request opens at most one chunk per batch plus continuations of its final
//!   identifier. A chunk that spans several ranges can be opened several times in
//!   one pass. Each released row participates in only one range of the pass.
//! * A pass holds 16 bytes for each of its rows, for the sorted list.
//! * A key costs one output row for each pair that meets, and time comparisons in proportion to
//!   its rows: with fewer than [`LONG`] rows on either side every pair is compared, at most
//!   [`LONG`] comparisons for each row of the other side; otherwise the key's rows in the pass
//!   and in the chunk are each sorted by time, once for the pass and once for each chunk opened.
//! * Under hashed identifiers each pair's real keys are compared, all of a container's at once.
//!   An identifier that holds several real keys forms pairs that this drops, which is work
//!   with no output.
//! * A call returns only with output: rows that meet nothing are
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

use std::ops::Range;
use std::rc::Rc;

use differential_dogs3::operators::half_join::HalfJoinTactic;
use timely::progress::Antichain;

use corgi::{publish, Demand, Graph, NumOp, Shape, Field, Handle, Heap};

use crate::ir::{Diff, Lambda, Time};
use crate::lambda::compile_projection;
use crate::runtime::chunk::{CorgiChunk, Pinned};
use crate::runtime::col_times::{ColTimes, Lanes};
use crate::runtime::container::CorgiContainer;
use crate::runtime::diffs::pick;
use crate::runtime::join::{gathered, Reads};
use crate::runtime::search::{append_run, endpoints, matching_ranges};
use crate::shapes::time_shape;

use super::{NativeBatch, Run, CC};

/// Released rows per pass. Tests use small limits on rows and pairs to
/// exercise both starting a new pass and resuming within a pass.
const PASS: usize = if cfg!(test) { 5 } else { 1 << 20 };

/// A key with at least this many rows in the pass, and in a chunk, is paired in time order.
const LONG: usize = 16;

/// Pairs per output container.
const PAIRS: usize = if cfg!(test) { 7 } else { 1 << 18 };

/// A half join over corgi chunks.
pub(crate) struct CorgiHalfJoinTactic {
    /// The projection, narrowed to what it reads; what that is; and the lanes in a time.
    projection: Rc<(Graph<NumOp>, Reads<4>, usize)>,
    /// Equal times do not meet.
    strict: bool,
    /// The arrangement is read as of this time.
    since: Vec<u64>,
}

impl CorgiHalfJoinTactic {
    /// A half join by a projection over a key, an update's value, and an arranged value of these
    /// shapes, with times of `width` lanes, the arrangement read as of `since`. A type error is
    /// a panic with corgi's message: install type-checked the program, so it is not reached.
    pub(crate) fn new(projection: &Lambda, width: usize, [k, v0, v1]: [Shape; 3], strict: bool, since: &Time) -> Self {
        let shapes = [k, v0, v1, time_shape(width)];
        let compiled = compile_projection(&projection.on_half_join_columns(), &shapes)
            .unwrap_or_else(|e| panic!("half_join: type error at {shapes:?}: {e}"));
        let input = Shape::Prod(shapes.into());
        let narrowed = corgi::narrow(compiled, &Demand::All)
            .unwrap_or_else(|e| panic!("half_join: narrowing a compiled projection at {input}: {e}"));
        let projection = Rc::new((narrowed.graph, Reads::new(narrowed.input, &input), width));
        CorgiHalfJoinTactic { projection, strict, since: since.coordinates().collect() }
    }
}

impl HalfJoinTactic<Time, NativeBatch, Run, CC> for CorgiHalfJoinTactic {
    fn prep(&mut self, runs: Vec<Run>, batches: Vec<NativeBatch>, _lower: Antichain<Time>) -> Box<dyn Iterator<Item = CC>> {
        if batches.iter().all(|batch| batch.chunks.is_empty()) {
            return Box::new(std::iter::empty());
        }
        Box::new(Unit { projection: Rc::clone(&self.projection), strict: self.strict, since: self.since.clone(), runs, batches, next: (0, 0), pass: None })
    }
}

/// One call's work: released runs against the arrangement's batches, a pass at a time.
struct Unit {
    projection: Rc<(Graph<NumOp>, Reads<4>, usize)>,
    strict: bool,
    since: Vec<u64>,
    runs: Vec<Run>,
    batches: Vec<NativeBatch>,
    /// The first released row not yet in a pass: a run, and a row of it.
    next: (usize, usize),
    pass: Option<Pass>,
}

/// Some released rows in key order, and how far their pairs have been yielded.
struct Pass {
    /// The pass's distinct identifiers in ascending order.
    ids: Vec<i64>,
    /// Indices in `ids` covered by the current request.
    active: Range<usize>,
    /// Arrangement chunks pinned for the active identifiers. Late and netted
    /// rows refer to positions in these pins across output containers.
    chunks: Vec<Pinned<Time>>,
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
    /// The chunk's matching row ranges and the first one still to visit.
    found: Option<(Vec<(usize, Range<usize>)>, usize)>,
}

impl Pass {
    /// Release the current pins and advance to the next identifier range
    /// with pinned arrangement chunks. Return `false` when the pass is exhausted.
    /// Finish yielding the current range's pairs before advancing.
    fn next_range(&mut self, batches: &[NativeBatch]) -> bool {
        // Invalidate all saved row positions when releasing their pins.
        self.chunks.clear();
        self.netted = None;
        self.found = None;
        self.early.clear();
        self.late.0 = u32::MAX;
        while let Some(&first) = self.ids.get(self.active.end) {
            let start = self.active.end;
            let end = CorgiChunk::read_end(batches, first);
            let count = self.ids[start..].partition_point(|&id| id <= end);
            self.active = start..start + count;
            // Pin all chunks for each identifier together so its early rows
            // can cancel across chunk boundaries.
            self.chunks = CorgiChunk::pin_batches(batches, &self.ids[self.active.clone()]);
            if !self.chunks.is_empty() {
                self.at = (0, 0, 0);
                return true;
            }
        }
        false
    }
}

/// Sum the diffs of equal rows. `rows` are in blocks with exclusive ends `ends`, and rows of one
/// block are equal when they are equal in every one of `fields`. Calls `kept` with one row of
/// each set of equal rows whose diffs do not sum to zero, and the sum.
fn net(h: &mut Heap, ends: &[i64], fields: Vec<Handle>, diff: impl Fn(usize) -> Diff, mut kept: impl FnMut(usize, Diff)) {
    // With nothing to tell rows apart, a block is one set.
    if fields.is_empty() {
        let mut start = 0;
        for &end in ends {
            let sum = (start..end as usize).map(&diff).fold(0, Diff::wrapping_add);
            if sum != 0 { kept(start, sum); }
            start = end as usize;
        }
        return;
    }
    let data = h.prod(fields);
    let (perm, starts) = h.sort_segments(&data, ends);
    h.release(data);
    let mut at = 0;
    while at < perm.len() {
        let mut sum = diff(perm[at]);
        let mut next = at + 1;
        while next < perm.len() && !starts[next] {
            sum = sum.wrapping_add(diff(perm[next]));
            next += 1;
        }
        if sum != 0 { kept(perm[at], sum); }
        at = next;
    }
}

fn data_time(run: &Run, width: usize) -> Field<'_> {
    let time = run.vals().root().child(1).unwrap();
    assert!(time.child(width).is_none(), "half_join: a time as data of the wrong width");
    time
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
        let hashed = runs.first().is_some_and(|run| run.ids_are_hashes());
        assert!(lanes <= width, "half_join: a time wider than its scope");
        // Each run's time as data, by lane, if the projection reads any of it.
        let data: Vec<Vec<std::borrow::Cow<[i64]>>> = if *dt == Demand::None { Vec::new() } else {
            runs.iter().map(|run| {
                let data = data_time(run, width);
                (0..width).map(|i| data.child(i).unwrap().ints()).collect()
            }).collect()
        };
        loop {
            let mut rows = Vec::new();
            let (mut run, mut row) = self.next;
            while run < runs.len() && rows.len() < PASS {
                let ids = runs[run].ids();
                let end = ids.offs.len().min(row + (PASS - rows.len()));
                append_run(ids, row..end, run as u32, &mut rows);
                (run, row) = if end == ids.offs.len() { (run + 1, 0) } else { (run, end) };
            }
            self.next = (run, row);
            if rows.is_empty() { return false; }
            rows.sort_unstable();
            // NET the rows: those of one identifier that are equal in all that is read, and at one
            // time, are one row with their summed diff. An identifier with one row has nothing to net.
            let (mut multi, mut ends) = (Vec::new(), Vec::new());
            let mut start = 0;
            while start < rows.len() {
                let mut end = start + 1;
                while end < rows.len() && rows[end].0 == rows[start].0 { end += 1; }
                if end - start > 1 {
                    multi.extend(start..end);
                    ends.push(multi.len() as i64);
                }
                start = end;
            }
            let columns: Vec<_> = runs.iter().map(|r| r.diff_reader()).collect();
            let mut diffs: Vec<Diff> = rows.iter().map(|row| pick(columns[row.1 as usize], row.2 as usize)).collect();
            if !multi.is_empty() {
                let tags: Vec<usize> = multi.iter().map(|&q| rows[q].1 as usize).collect();
                let offsets: Vec<usize> = multi.iter().map(|&q| rows[q].2 as usize).collect();
                let mut h = Heap::new();
                let mut fields = Vec::new();
                if hashed { fields.push(gathered(&mut h, &Demand::All, runs.iter().map(|run| run.keys().root()), &tags, &offsets)); }
                if *d0 != Demand::None { fields.push(gathered(&mut h, d0, runs.iter().map(|run| run.vals().root().child(0).unwrap()), &tags, &offsets)); }
                if *dt != Demand::None { fields.push(gathered(&mut h, dt, runs.iter().map(|run| run.vals().root().child(1).unwrap()), &tags, &offsets)); }
                for lane in 0..lanes { fields.push(h.i64(multi.iter().map(|&q| time(&rows[q], lane) as i64).collect())); }
                let mut keep = vec![true; rows.len()];
                for &q in &multi { keep[q] = false; }
                let mut sums = Vec::new();
                net(&mut h, &ends, fields, |at| diffs[multi[at]], |at, sum| sums.push((multi[at], sum)));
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
            let ids: Vec<_> = starts[..starts.len() - 1].iter().map(|&at| rows[at].0).collect();
            let mut pass = Pass {
                ids, active: 0..0, chunks: Vec::new(), rows, diffs, key, starts, least, meets,
                at: (0, 0, 0), late: (u32::MAX, Vec::new(), None), early: Vec::new(), netted: None, found: None,
            };
            if !pass.next_range(&self.batches) { continue; }
            self.pass = Some(pass);
            return true;
        }
    }

    /// The current pass's next pairs, as a container; `None` when it has no more.
    fn pairs(&mut self) -> Option<CC> {
        let (graph, reads, width) = &*self.projection;
        let width = *width;
        let [dk, d0, d1, dt] = &reads.columns;
        let runs = &self.runs;
        let (since, strict) = (&self.since, self.strict);
        let pass = self.pass.as_mut()?;
        let chunks = &pass.chunks;
        let active = &pass.ids[pass.active.clone()];
        let active_rows = pass.starts[pass.active.start]..pass.starts[pass.active.end];
        // Each pair: a run and a row of it, a chunk and a row of it, and the product of their
        // diffs as netted.
        let (mut rs, mut us, mut cs, mut js, mut ds) = (Vec::new(), Vec::new(), Vec::new(), Vec::new(), Vec::<Diff>::new());
        let own: Vec<&[Vec<u64>]> = runs.iter().map(|run| run.times().raw_lanes()).collect();
        // Under hashed identifiers, a pair must also be of one real key.
        let hashed = runs.first().is_some_and(|run| run.ids_are_hashes());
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
                let chunk = &chunks[c];
                let (lane, stored) = (chunk.ids(), chunk.times().raw_lanes());
                assert!(stored.len() <= width, "half_join: a time wider than its scope");
                // Clip to this request even when the chunk spans several requests.
                let (least, greatest) = endpoints(lane);
                let start = active.partition_point(|&id| id < least);
                let end = active.partition_point(|&id| id <= greatest);
                let ids = &active[start..end];
                if ids.is_empty() { c += 1; continue; }
                let within = pass.starts[pass.active.start + start]..pass.starts[pass.active.start + end];
                // FIND, once for the chunk: both lists ascend, and are searched together.
                let (found, first) = pass.found.get_or_insert_with(|| {
                    let mut found = Vec::new();
                    matching_ranges(ids, lane, &mut Vec::new(), &mut found);
                    (found, 0)
                });
                q = q.max(within.start);
                let changes = chunk.diff_reader();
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
                                ds.push(diff.wrapping_mul(pick(changes, list[j])));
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
                                    ds.push(diff.wrapping_mul(pick(changes, list[j])));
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
                    let (mut multi, mut ends) = (Vec::new(), Vec::new());
                    let columns: Vec<_> = chunks.iter().map(|c| c.diff_reader()).collect();
                    for group in early.chunk_by(|a, b| a.0 == b.0) {
                        if group.len() == 1 {
                            netted.push((group[0].0, group[0].1, group[0].2, pick(columns[group[0].1 as usize], group[0].2 as usize)));
                        } else {
                            multi.extend_from_slice(group);
                            ends.push(multi.len() as i64);
                        }
                    }
                    if !multi.is_empty() {
                        let tags: Vec<usize> = multi.iter().map(|row| row.1 as usize).collect();
                        let offsets: Vec<usize> = multi.iter().map(|row| row.2 as usize).collect();
                        let mut h = Heap::new();
                        let mut fields = Vec::new();
                        if hashed { fields.push(gathered(&mut h, &Demand::All, chunks.iter().map(|chunk| chunk.keys().root()), &tags, &offsets)); }
                        if *d1 != Demand::None { fields.push(gathered(&mut h, d1, chunks.iter().map(|chunk| chunk.vals().root()), &tags, &offsets)); }
                        // The time, where the projection reads it: an output's data time is the
                        // row's time as read joined with a data time of the key, each of which is at
                        // or beyond the key's least, so rows that agree once joined with the least
                        // give the same outputs.
                        if *dt != Demand::None {
                            for lane in (0..width).filter(|&lane| !matches!(dt, Demand::Prod(fields) if fields[lane] == Demand::None)) {
                                fields.push(h.i64(multi.iter().map(|&(key, chunk, row)| {
                                    read(chunks[chunk as usize].times().raw_lanes(), row as usize, lane).max(pass.meets[key as usize * width + lane]) as i64
                                }).collect()));
                            }
                        }
                        net(&mut h, &ends, fields, |at| pick(columns[multi[at].1 as usize], multi[at].2 as usize), |at, sum| netted.push((multi[at].0, multi[at].1, multi[at].2, sum)));
                        // Two runs in key order: the keys with one early row, and the rest.
                        netted.sort_by_key(|row| row.0);
                    }
                    netted
                });
                let mut from = 0;
                q = q.max(active_rows.start);
                'rows: while q < active_rows.end {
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
                        ds.push(pass.diffs[q].wrapping_mul(diff));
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
                    let mut h = Heap::new();
                    let a = runs[rs[group[0]]].keys().import(&mut h);
                    let b = chunks[cs[group[0]]].keys().import(&mut h);
                    let signs = h.equal_idx(&a, &b, &left, &right);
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
            if pass.at.0 >= chunks.len() && pass.at.1 >= active_rows.end { return None; }
        }

        // The projection, over each pair's key, value, arranged value and joined data time, each
        // projected to what is read of it.
        let rows = us.len();
        let mut h = Heap::new();
        let keys = gathered(&mut h, dk, runs.iter().map(|run| run.keys().root()), &rs, &us);
        let vals = gathered(&mut h, d0, runs.iter().map(|run| run.vals().root().child(0).unwrap()), &rs, &us);
        let arranged = gathered(&mut h, d1, chunks.iter().map(|chunk| chunk.vals().root()), &cs, &js);
        let time = if *dt == Demand::None { h.unit(rows) } else {
            let data: Vec<_> = runs.iter().map(|run| data_time(run, width)).collect();
            let lanes: Vec<_> = (0..width).map(|lane| {
                if matches!(dt, Demand::Prod(fields) if fields[lane] == Demand::None) { return h.unit(rows); }
                let data: Vec<std::borrow::Cow<[i64]>> = data.iter().map(|data| data.child(lane).unwrap().ints()).collect();
                let since = self.since.get(lane).copied().unwrap_or(0);
                h.i64((0..rows).map(|pair| {
                    let theirs = chunks[cs[pair]].times().raw_lanes().get(lane).map_or(0, |lane| lane[js[pair]]).max(since);
                    data[rs[pair]][us[pair]].max(theirs as i64)
                }).collect())
            }).collect();
            let time = crate::runtime::col_times::time_column(&mut h, lanes, rows);
            h.project(dt, time).expect("the joined data time's demand")
        };
        let input = h.prod([keys, vals, arranged, time]);
        let argument = h.project(&reads.argument, input).expect("the half join's input has the shape its demand is on");
        let shape = h.logical_shape(&argument);
        assert!(shape == reads.shape, "half_join: pairs read as {shape} reached a projection narrowed to {}", reads.shape);
        let output = h.eval(graph, argument).unwrap();
        let (k, v) = h.unpair(output);
        let (keys, vals) = (publish(&mut h, k).unwrap(), publish(&mut h, v).unwrap());
        // Each output row is at its released row's own time.
        let lanes = (0..own.iter().map(|own| own.len()).max().unwrap_or(0))
            .map(|lane| (0..rows).map(|pair| own[rs[pair]].get(lane).map_or(0, |lane| lane[us[pair]])).collect()).collect();
        Some(CorgiContainer { keys, vals, times: ColTimes::from_raw_lanes(lanes, rows), diffs: ds.into() })
    }
}

impl Iterator for Unit {
    type Item = CC;

    fn next(&mut self) -> Option<CC> {
        loop {
            if let Some(container) = self.pairs() { return Some(container); }
            if self.pass.as_mut().is_some_and(|pass| pass.next_range(&self.batches)) { continue; }
            self.pass = None;
            if !self.advance() { return None; }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use super::super::test_util::*;
    use timely::progress::Timestamp;
    use crate::runtime::{chunk::{batch, forced, Key}, fixtures as f};

    /// Keep the complete timed match row.
    fn pairing() -> Lambda { Lambda::new("let row = input in row".into(), &corgi::Scope::default()) }

    /// A half join that keeps the whole row, at these shapes.
    fn tactic(strict: bool, shapes: [Shape; 3]) -> CorgiHalfJoinTactic {
        CorgiHalfJoinTactic::new(&pairing(), 2, shapes, strict, &Time::minimum())
    }

    #[test]
    fn empty_arrangement_releases_runs_at_prep() {
        let mut tactic = tactic(false, [Shape::Int, Shape::Int, Shape::Int]);
        let empty = Rc::new(differential_dataflow::trace::chunk::ChunkBatch::new(Vec::new()));
        for batches in [vec![], vec![empty]] {
            let rows = container(&[1], &[3], &[(1, 0)], &[t(1, 0)], &[1]);
            let keys = std::sync::Arc::downgrade(&rows.keys);
            let run = Run::new(rows.keys, rows.vals, rows.times, rows.diffs);
            let mut pairs = tactic.prep(vec![run], batches, Antichain::from_elem(t(1, 0)));
            assert!(keys.upgrade().is_none());
            assert!(pairs.next().is_none());
        }
    }

    #[test]
    #[should_panic(expected = "half_join: a time wider than its scope")]
    fn rejects_an_extra_coordinate_even_when_time_is_unread() {
        let batch = Rc::new(batch(
            ints(&[1]), ints(&[2]),
            [Time::from_coordinates([0, 0, 1].into_iter())].into_iter().collect(), vec![1],
        ));
        let rows = container(&[1], &[3], &[(1, 0)], &[t(1, 0)], &[1]);
        let run = Run::new(rows.keys, rows.vals, rows.times, rows.diffs);
        let projection = Lambda::new("let (k, _) = input in (k, ())".into(), &corgi::Scope::default());
        let mut tactic = CorgiHalfJoinTactic::new(&projection, 2, [Shape::Int, Shape::Int, Shape::Int], true, &Time::minimum());
        tactic.prep(vec![run], vec![batch], Antichain::from_elem(t(1, 0))).for_each(drop);
    }

    /// Rows the projection cannot tell apart cancel: here two arranged rows that differ only in
    /// what is not read, of opposite signs, leave nothing for the released rows to meet.
    #[test]
    fn unread_churn_cancels() {
        for change_data in [false, true] {
            let arranged = Rc::new(batch(
                ints(&[1, 1]), f::product(vec![ints(&[8, 8]), ints(&[20, 21])]),
                [t(0, 0), t(0, 0)].into_iter().collect(), vec![1, -1],
            ));
            let run = Run::new(ints(&[1; 4]), f::product(vec![
                f::product(vec![ints(&[7; 4]), ints(&[10, 11, 12, 13])]),
                lifted(&[(3, 0), (3, 0), (4, 0), if change_data { (5, 0) } else { (4, 0) }]),
            ]), [t(2, 0), t(2, 0), t(2, 0), if change_data { t(2, 0) } else { t(3, 0) }].into_iter().collect(), vec![1, -1, 1, -1].into());
            let pair = Shape::Prod(vec![Shape::Int, Shape::Int]);
            let lambda = Lambda::new("let (k, (((a, _), (b, _)), _)) = input in (k, (a, b))".into(), &corgi::Scope::default());
            let mut tactic = CorgiHalfJoinTactic::new(&lambda, 2, [Shape::Int, pair.clone(), pair], false, &Time::minimum());
            let lower: Antichain<Time> = [t(2, 0)].into_iter().collect();
            assert_eq!(tactic.prep(vec![run], vec![arranged], lower).count(), 0);
        }
    }

    /// An update meets the arranged rows before it in the total order on times, strictly or not:
    /// never a later one, even one beyond it in a later coordinate alone. Its data time joins the
    /// arranged row's, coordinate by coordinate, and every output row is covered by `lower`.
    #[test]
    fn meets_what_precedes_in_the_total_order() {
        let arranged = Rc::new(batch(
            ints(&[1, 1, 1, 1, 1]),
            ints(&[50, 100, 200, 300, 400]),
            [t(0, 1), t(0, 5), t(1, 0), t(2, 0), t(1, 2)].into_iter().collect(),
            vec![1, 1, 1, 1, 1],
        ));
        // Updates of key 1 at (1, [0]) and at (0, [3]), each with its own time as data.
        let updates = container(&[1, 1], &[7, 8], &[(1, 0), (0, 3)], &[t(1, 0), t(0, 3)], &[2, 1]);
        let updates = Run::new(updates.keys, updates.vals, updates.times, updates.diffs);
        let lower: Antichain<Time> = [t(0, 3), t(1, 0)].into_iter().collect();
        let rows = |strict: bool| -> Vec<((String, String), Time, Diff)> {
            let mut tactic = tactic(strict, [Shape::Int, Shape::Int, Shape::Int]);
            let mut rows: Vec<_> = tactic.prep(vec![updates.clone()], vec![Rc::clone(&arranged)], lower.clone())
                .flat_map(|c| c.into_updates())
                .collect();
            assert!(rows.iter().all(|row| lower.less_equal(&row.1)), "every output row is covered by lower");
            rows.sort();
            rows
        };
        let row = |x: i64, y: i64, data: (i64, i64), time: Time, diff: Diff| {
            ((int(1), tup(vec![tup(vec![int(x), int(y)]), tup(vec![int(data.0), int(data.1)])])), time, diff)
        };
        let mut strict = vec![
            row(7, 50, (1, 1), t(1, 0), 2),
            row(7, 100, (1, 5), t(1, 0), 2),
            row(8, 50, (0, 3), t(0, 3), 1),
        ];
        strict.sort();
        assert_eq!(rows(true), strict);
        // Not strict, the update at (1, [0]) also meets the arranged row at (1, [0]).
        let mut loose = strict.clone();
        loose.push(row(7, 200, (1, 0), t(1, 0), 2));
        loose.sort();
        assert_eq!(rows(false), loose);
    }

    /// A shared hash does not make distinct real keys equal: time filtering precedes the key
    /// checks, and strictness, signed diffs and candidate order survive them.
    #[test]
    fn colliding_keys_are_checked_after_time_filtering() {
        let keys = |ks: &[i64]| Key::with_hashes(
            f::product(vec![ints(ks), ints(&ks.iter().map(|k| k * 7).collect::<Vec<_>>())]),
            std::iter::repeat_n(42, ks.len()),
        );
        let arranged_keys: Vec<i64> = (0..4).flat_map(|k| [k; 3]).collect();
        let arranged_vals: Vec<i64> = (0..12).collect();
        let arranged = Rc::new(differential_dataflow::trace::chunk::ChunkBatch::new(vec![forced(
            keys(&arranged_keys), ints(&arranged_vals),
            (0..4).flat_map(|_| [t(0, 0), t(1, 0), t(2, 0)]).collect(),
            (0..4).flat_map(|_| [1, -1, 2]).collect(),
        )]));
        let update_keys: Vec<i64> = (0..6).collect();
        let updates = Run::from_key(
            keys(&update_keys), f::product(vec![ints(&update_keys), lifted(&[(1, 0); 6])]),
            (0..6).map(|_| t(1, 0)).collect(), vec![2, -1, 2, -1, 2, -1].into(),
        );
        for strict in [false, true] {
            let pair = Shape::Prod(vec![Shape::Int, Shape::Int]);
            let mut tactic = tactic(strict, [pair, Shape::Int, Shape::Int]);
            let got: Vec<_> = tactic.prep(vec![updates.clone()], vec![Rc::clone(&arranged)], Antichain::from_elem(t(1, 0)))
                .flat_map(|c| c.into_updates()).collect();
            let mut expected = Vec::new();
            for k in 0..4 {
                for epoch in 0..if strict { 1 } else { 2 } {
                    expected.push((
                        (tup(vec![int(k), int(k * 7)]),
                         tup(vec![tup(vec![int(k), int(k * 3 + epoch)]), tup(vec![int(1), int(0)])])),
                        t(1, 0), if k % 2 == 0 { 2 } else { -1 } * if epoch == 0 { 1 } else { -1 },
                    ));
                }
            }
            assert_eq!(consolidated(got), consolidated(expected), "strict {strict}");
        }
    }

    /// The output is the definition's whether an identifier holds one real key or several, over
    /// two arranged batches.
    #[test]
    fn identifiers_that_collide_and_that_do_not() {
        // Real keys 0 and 1 share identifier 0; every other key is its own identifier.
        let hash = |k: i64| if k < 2 { 0 } else { k };
        let keys = |ks: &[i64]| Key::with_hashes(
            f::product(vec![ints(ks), ints(&ks.iter().map(|k| k * 7).collect::<Vec<_>>())]),
            ks.iter().copied().map(hash),
        );
        let arranged_keys: Vec<i64> = (0..4).flat_map(|k| [k; 2]).collect();
        let arranged_vals: Vec<i64> = (0..8).collect();
        let arranged: Vec<NativeBatch> = (0..2).map(|half| Rc::new(differential_dataflow::trace::chunk::ChunkBatch::new(vec![forced(
            keys(&arranged_keys), ints(&arranged_vals.iter().map(|v| v + 100 * half).collect::<Vec<_>>()),
            (0..8).map(|_| t(0, 0)).collect(), vec![1; 8],
        )]))).collect();
        let update_keys: Vec<i64> = (0..5).collect();
        let updates = Run::from_key(
            keys(&update_keys), f::product(vec![ints(&update_keys), lifted(&[(1, 0); 5])]),
            (0..5).map(|_| t(1, 0)).collect(), vec![1; 5].into(),
        );
        let pair = Shape::Prod(vec![Shape::Int, Shape::Int]);
        let mut tactic = tactic(true, [pair, Shape::Int, Shape::Int]);
        let got: Vec<_> = tactic.prep(vec![updates], arranged, Antichain::from_elem(t(1, 0)))
            .flat_map(|c| c.into_updates()).collect();
        let mut expected = Vec::new();
        for k in 0..4i64 {
            for v in [2 * k, 2 * k + 1] {
                for half in 0..2 {
                    expected.push(((tup(vec![int(k), int(k * 7)]), tup(vec![tup(vec![int(k), int(v + 100 * half)]), tup(vec![int(1), int(0)])])), t(1, 0), 1));
                }
            }
        }
        assert_eq!(consolidated(got), consolidated(expected));
    }

    /// Against the definition, over several arranged chunks and released updates in several runs
    /// spanning many passes, with keys that are integers and keys that are hashed: each update
    /// meets exactly the arranged rows of its key that precede it, and is covered by `lower`.
    #[test]
    fn meets_what_the_definition_meets() {
        for hashed in [false, true] {
            for strict in [false, true] {
                for seed in 0..40 {
                    let mut rng = Rng(seed);
                    let key_col = |ks: &[i64]| if hashed { f::product(vec![ints(ks), ints(&ks.iter().map(|k| k * 7).collect::<Vec<_>>())]) } else { ints(ks) };
                    let key_val = |k: i64| if hashed { tup(vec![int(k), int(k * 7)]) } else { int(k) };
                    let mut arranged_rows = Vec::new();
                    let batches: Vec<NativeBatch> = (0..3).map(|_| {
                        let n = 1 + rng.below(20) as usize;
                        let ks: Vec<i64> = (0..n).map(|_| rng.below(6) as i64).collect();
                        let vs: Vec<i64> = (0..n).map(|_| rng.below(100) as i64).collect();
                        let ts: Vec<Time> = (0..n).map(|_| t(rng.below(4), rng.below(3))).collect();
                        let ds: Vec<Diff> = (0..n).map(|_| rng.diff()).collect();
                        for i in 0..n { arranged_rows.push((ks[i], vs[i], ts[i].clone(), ds[i])); }
                        Rc::new(CorgiChunk::from_columns(key_col(&ks), ints(&vs), ts.into_iter().collect(), ds.into()).test_parts(4))
                    }).collect();
                    let n = 1 + rng.below(40) as usize;
                    let ks: Vec<i64> = (0..n).map(|_| rng.below(8) as i64).collect();
                    let vs: Vec<i64> = (0..n).map(|_| rng.below(10) as i64).collect();
                    let ss: Vec<(i64, i64)> = (0..n).map(|_| (rng.below(4) as i64, rng.below(3) as i64)).collect();
                    let ts: Vec<Time> = (0..n).map(|_| t(rng.below(4), rng.below(3))).collect();
                    // A time as data is at or beyond the update's own time.
                    let ss: Vec<(i64, i64)> = ss.iter().zip(&ts).map(|(s, t)| (s.0.max(t.first().copied().map_or(0, i64::from)), s.1.max(t.get(1).copied().map_or(0, i64::from)))).collect();
                    let ds: Vec<Diff> = (0..n).map(|_| rng.diff()).collect();
                    // The updates as several runs, of random lengths, as one extraction releases them.
                    let mut runs = Vec::new();
                    let mut lo = 0;
                    while lo < n {
                        let hi = (lo + 1 + rng.below(6) as usize).min(n);
                        runs.push(Run::new(key_col(&ks[lo..hi]), f::product(vec![ints(&vs[lo..hi]), lifted(&ss[lo..hi])]), ts[lo..hi].iter().cloned().collect(), ds[lo..hi].to_vec().into()));
                        lo = hi;
                    }
                    let lower: Antichain<Time> = ts.iter().cloned().collect();

                    let mut expect = Vec::new();
                    for i in 0..n {
                        for (k2, v1, t2, d2) in arranged_rows.iter() {
                            if *k2 != ks[i] || !(*t2 < ts[i] || (!strict && *t2 == ts[i])) { continue; }
                            // The data time: the update's, joined with the arranged row's time.
                            let joined = [ss[i].0, ss[i].1].into_iter().enumerate().map(|(lane, s)| s.max(t2.get(lane).copied().map_or(0, i64::from)));
                            let s = tup(joined.map(int).collect());
                            expect.push(((key_val(ks[i]), tup(vec![tup(vec![int(vs[i]), int(*v1)]), s])), ts[i].clone(), ds[i] * d2));
                        }
                    }
                    let key = if hashed { Shape::Prod(vec![Shape::Int, Shape::Int]) } else { Shape::Int };
                    let mut tactic = tactic(strict, [key, Shape::Int, Shape::Int]);
                    let mut got = Vec::new();
                    for c in tactic.prep(runs, batches, lower.clone()) {
                        for row in c.into_updates() {
                            assert!(lower.less_equal(&row.1), "every output row is covered by lower");
                            got.push(row);
                        }
                    }
                    assert_eq!(consolidated(got), consolidated(expect), "seed {seed}, strict {strict}, hashed {hashed}");
                }
            }
        }
    }

    /// No pair is formed for arranged rows that cancel: here each value is added in one batch and
    /// removed in a later one, both before the released rows, and the projection does not read
    /// the time.
    #[test]
    fn nets_arranged_rows_that_cancel() {
        let vs: Vec<i64> = (0..50).collect();
        let batches: Vec<NativeBatch> = [(t(0, 0), 1), (t(1, 0), -1)].into_iter().map(|(time, diff)| {
            Rc::new(batch(ints(&[1; 50]), ints(&vs), std::iter::repeat_n(time, 50).collect(), vec![diff; 50]))
        }).collect();
        // One value more is added and stays.
        let stays = Rc::new(batch(ints(&[1]), ints(&[99]), [t(1, 0)].into_iter().collect(), vec![1]));
        let run = Run::new(ints(&[1; 3]), f::product(vec![ints(&[7, 8, 9]), lifted(&[(2, 0); 3])]), std::iter::repeat_n(t(2, 0), 3).collect(), vec![1; 3].into());
        let projection = Lambda::new("let (k, ((v0, v1), _)) = input in (k, (v0, v1))".into(), &corgi::Scope::default());
        let lower = Antichain::from_elem(t(2, 0));
        let mut tactic = CorgiHalfJoinTactic::new(&projection, 2, [Shape::Int, Shape::Int, Shape::Int], false, &Time::minimum());
        assert_eq!(tactic.prep(vec![run.clone()], batches.clone(), lower.clone()).count(), 0, "all rows cancel");
        let batches: Vec<NativeBatch> = batches.into_iter().chain([stays]).collect();
        let got: Vec<_> = tactic.prep(vec![run], batches, lower).flat_map(|c| c.into_updates()).collect();
        // One row for each released row, and no more: nothing was left to cancel downstream.
        assert_eq!(got.len(), 3);
        let expected = [7, 8, 9].into_iter().map(|v| ((int(1), tup(vec![int(v), int(99)])), t(2, 0), 1)).collect();
        assert_eq!(consolidated(got), consolidated(expected));
    }

    /// Narrowed to what its projection reads, a half join gives the unnarrowed half join's rows:
    /// over wide update and arranged values, keys read or not, integer and hashed keys, and a
    /// projection that reads nothing.
    #[test]
    fn narrowed_projection_matches_the_unnarrowed_half_join() {
        for hashed in [false, true] {
            let key_col = |ks: &[i64]| if hashed { f::product(vec![ints(ks), ints(&ks.iter().map(|k| k * 7).collect::<Vec<_>>())]) } else { ints(ks) };
            let wide = |xs: &[i64]| f::product((0..4).map(|f| ints(&xs.iter().map(|x| 10 * f + x).collect::<Vec<_>>())).collect());
            let mut rng = Rng(7);
            let batches: Vec<NativeBatch> = (0..2).map(|_| {
                let n = 1 + rng.below(20) as usize;
                let ks: Vec<i64> = (0..n).map(|_| rng.below(6) as i64).collect();
                let vs: Vec<i64> = (0..n).map(|_| rng.below(100) as i64).collect();
                let ts: Vec<Time> = (0..n).map(|_| t(rng.below(3), rng.below(3))).collect();
                let ds: Vec<Diff> = (0..n).map(|_| rng.diff()).collect();
                Rc::new(batch(key_col(&ks), wide(&vs), ts.into_iter().collect(), ds))
            }).collect();
            let n = 30;
            let ks: Vec<i64> = (0..n).map(|_| rng.below(8) as i64).collect();
            let vs: Vec<i64> = (0..n).map(|_| rng.below(10) as i64).collect();
            let ss: Vec<(i64, i64)> = (0..n).map(|_| (2 + rng.below(2) as i64, 2 + rng.below(2) as i64)).collect();
            let ts: Vec<Time> = (0..n).map(|_| t(2, rng.below(3))).collect();
            let ds: Vec<Diff> = (0..n).map(|_| rng.diff()).collect();
            let run = Run::new(key_col(&ks), f::product(vec![wide(&vs), lifted(&ss)]), ts.iter().cloned().collect(), ds.into());
            let lower: Antichain<Time> = ts.iter().cloned().collect();
            let key = if hashed { Shape::Prod(vec![Shape::Int, Shape::Int]) } else { Shape::Int };
            let shapes = [key, Shape::Prod(vec![Shape::Int; 4]), Shape::Prod(vec![Shape::Int; 4])];
            let bodies = ["(k, (a, e))", "((), (d, h))", "(k, ())", "((), ())", "(k, (v0, v1))", "(t.1, (a, t.0))", "(t, ())", if hashed { "let (x, _) = k in (x, g)" } else { "(k, (b, f))" }];
            for body in bodies {
                let lambda = Lambda::new(format!("let (k, ((v0, v1), t)) = input in let (a, b, c, d) = v0 in let (e, f, g, h) = v1 in {body}"), &corgi::Scope::default());
                let narrowed = CorgiHalfJoinTactic::new(&lambda, 2, shapes.clone(), true, &Time::minimum());
                let columns = [shapes[0].clone(), shapes[1].clone(), shapes[2].clone(), time_shape(2)];
                let graph = compile_projection(&lambda.on_half_join_columns(), &columns).unwrap().graph().clone();
                let original = CorgiHalfJoinTactic { projection: Rc::new((graph, Reads::new(Demand::All, &Shape::Prod(columns.into())), 2)), strict: true, since: Vec::new() };
                let rows = |mut tactic: CorgiHalfJoinTactic| {
                    consolidated(tactic.prep(vec![run.clone()], batches.clone(), lower.clone()).flat_map(|c| c.into_updates()).collect())
                };
                let got = rows(narrowed);
                assert!(!got.is_empty(), "the case meets something");
                assert_eq!(got, rows(original), "hashed {hashed}, body {body}");
            }
        }
    }
}
