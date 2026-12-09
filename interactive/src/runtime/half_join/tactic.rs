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
//!                  As a column of verdicts: from the last lane to the first, each lane decides
//!                  the rows that differ there, and leaves the others as they are.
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
//!     1. ORDER: [call: gather] the pass's times, and [call: sort] the pass's rows by key and
//!          time, as a list of (key, where the row is)
//!          -- only the key and time columns are read; no row is moved
//!        NET the rows: for a key with several, [call: sort by (key, value, s, t)], sum the
//!          diffs of equal rows, and drop zeros     -- of value and s, only what is read
//!        [call: gather] the rows' times
//!        per key: its first row, at its least time, and the least of its rows' s, per coordinate
//!     2. for each arrangement chunk, in order:
//!          SKIP the chunk unless a key of the pass is within the chunk's least and greatest keys
//!            -- decided from the chunk's two bounds, and a search of the pass's sorted keys
//!          FIND: search the chunk for the pass's distinct keys in that range, all together,
//!            both lists being in order
//!          EARLY: [call: gather] the found rows' times, read as (stored ∨ since); a chunk row
//!            whose time as read is before the least time of its key in the pass is before all
//!            of the key's rows; it is set aside   -- one column of verdicts for all found rows
//!          PAIRS: each row of the pass with each other chunk row of its identifier whose time
//!            as read is before the row's time
//!            -- a key with few rows on either side: a column of verdicts, for each row of the
//!               pass, over the key's rows in the chunk
//!            -- a key with many rows on both sides: [call: sort] the chunk's rows of all such
//!               keys by time as read; the chunk's rows before each of the pass's rows are then
//!               a prefix that only grows
//!     3. after the last chunk, NET the early rows of each key, from all chunks:
//!          for a key with several, [call: sort by (key, value, t2 as read ∨ the key's least s)],
//!            sum the diffs of equal rows, and drop zeros     -- of each, only what is read
//!          PAIRS: each row of the pass with each early row left of its key; no time is compared
//!     pairs are formed up to a bound, and resumed from there on the next call; for each lot:
//!     4. if identifiers are hashes: [call: equal rows] the two real keys of each pair,
//!          and keep the pairs where they are equal
//!        [call: gather] each pair's key, value and arranged value
//!        data time = s ∨ (t2 as read), per coordinate the projection reads: [call: gather] s
//!          and t2, then the max, a lane at a time
//!        [call: projection] over all pairs
//!        yield the rows, each at its update's own time, [call: gather], with the product of the
//!          netted diffs, in one pass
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
//! * A pass holds 16 bytes for each of its rows, for the sorted list, and 8 for each lane of its
//!   time.
//! * A key costs one output row for each pair that meets, and time comparisons in proportion to
//!   its rows: with fewer than [`LONG`] rows on either side every pair is compared, at most
//!   [`LONG`] comparisons for each row of the other side; otherwise the key's rows in the chunk
//!   are sorted by time, once for each chunk opened. The pass's rows are sorted by time with
//!   their keys, once for the pass.
//! * An opened chunk holds a row number and a time as read for each of its rows of the pass's
//!   keys that is not early.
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
//! * A chunk carries no key bounds of its own: the test for skipping it reads the first and last
//!   rows of its key column.

use std::ops::Range;
use std::rc::Rc;

use differential_dogs3::operators::half_join::HalfJoinTactic;
use timely::progress::Antichain;

use corgi::arrange::{equal_idx, gather_lanes, sort_blocks};
use corgi::{shape_of_value, Demand, Graph, NumOp, Shape, Value as CValue};

use crate::ir::{Diff, Lambda, Time};
use crate::lambda::compile_projection;
use crate::runtime::chunk::{consolidate_runs, ident, key_is_hashed, recover_key_ref, CorgiChunk};
use crate::runtime::col_times::{before_at, before_bound, before_rows, held_coordinates, ColTimes};
use crate::runtime::container::CorgiContainer;
use crate::runtime::join::{demanded, Reads};
use crate::runtime::search::matching_ranges;
use crate::shapes::time_shape;

use super::{NativeBatch, Run, CC};

/// Released rows per pass. One call opens a chunk at most once for each pass. Small under test,
/// so that small inputs take many passes; likewise the bound on pairs.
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
    /// The arrangement is read as of this time, one coordinate for each lane.
    since: Vec<i64>,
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
        CorgiHalfJoinTactic { projection, strict, since: held_coordinates(since, width) }
    }
}

impl HalfJoinTactic<Time, NativeBatch, Run, CC> for CorgiHalfJoinTactic {
    fn prep(&mut self, runs: Vec<Run>, batches: Vec<NativeBatch>, _lower: Antichain<Time>) -> Box<dyn Iterator<Item = CC>> {
        Box::new(Unit { projection: Rc::clone(&self.projection), strict: self.strict, since: self.since.clone(), runs, batches, next: (0, 0), pass: None })
    }
}

/// One call's work: released runs against the arrangement's batches, a pass at a time.
struct Unit {
    projection: Rc<(Graph<NumOp>, Reads<4>, usize)>,
    strict: bool,
    since: Vec<i64>,
    runs: Vec<Run>,
    batches: Vec<NativeBatch>,
    /// The first released row not yet in a pass: a run, and a row of it.
    next: (usize, usize),
    pass: Option<Pass>,
}

/// Some released rows in key order, and how far their pairs have been yielded.
struct Pass {
    /// Each row's identifier, run, and place in the run; sorted by identifier, and an identifier's
    /// rows by time. Rows equal in all that is read are one row.
    rows: Vec<(i64, u32, u32)>,
    /// Each row's diff: its own, summed with those of the rows equal to it.
    diffs: Vec<Diff>,
    /// Each row's time.
    times: ColTimes<Time>,
    /// Each row's key: the identifiers, numbered in order.
    key: Vec<u32>,
    /// Per key, where its rows start in `rows`, and one entry more for the end. A key's first
    /// row is at its least time.
    starts: Vec<usize>,
    /// Per lane, and in it per key, the least data time of the key's rows. Empty when the
    /// projection reads no time.
    meets: Vec<Vec<i64>>,
    /// The next pair: a chunk, a row of `rows`, and a place among the late rows of the row's key
    /// in the chunk. Past the last chunk the third is a place among the key's rows of `netted`.
    at: (usize, usize, usize),
    /// The chunk at hand, once it is opened.
    opened: Option<Opened>,
    /// The early rows met so far: arranged rows before every row of their key in the pass. Each
    /// is a key, a chunk, and a row of it.
    early: Vec<(u32, u32, u32)>,
    /// The early rows netted, once every chunk is passed: a key, a chunk and row that stand for
    /// the rows equal to it, and their summed diff; by key.
    netted: Option<Vec<(u32, u32, u32, Diff)>>,
}

/// A chunk, opened by a pass: the chunk's rows of the pass's keys that are not early, by key.
struct Opened {
    /// The pass's distinct identifiers within the chunk's bounds.
    ids: Vec<i64>,
    /// For each identifier the chunk holds, in order: its place in `ids`, its rows' place in
    /// `late`, and whether they are in order of time as read.
    entries: Vec<(usize, Range<usize>, bool)>,
    /// The rows of the chunk that are not early, by key.
    late: Vec<usize>,
    /// Their times as read.
    read: ColTimes<Time>,
    /// The first entry not yet passed.
    first: usize,
    /// For the entry at hand, when it is in time order: the entry, and how many of its rows are
    /// before the row of the pass at hand.
    prefix: (usize, usize),
}

/// The rows of `columns` at `tags` and `offsets`, projected to `demand`.
fn gathered(demand: &Demand, columns: Vec<&CValue>, tags: &[usize], offsets: &[usize]) -> CValue {
    if *demand == Demand::None { return CValue::Unit(tags.len()); }
    let columns = demanded(demand, columns.into_iter());
    gather_lanes(&columns.iter().map(|column| Some(&**column)).collect::<Vec<_>>(), tags, offsets)
}

/// Sum the diffs of equal rows. `rows` are in blocks by `labels`, which ascend, and rows of one
/// block are equal when they are equal in every one of `fields`. Returns one row of each set of
/// equal rows whose diffs do not sum to zero, and the sum: [call: sort by the fields], then one
/// pass over the sets.
fn consolidate_by_fields(labels: &[u64], fields: Vec<CValue>, diffs: &[Diff]) -> (Vec<usize>, Vec<Diff>) {
    // With nothing to tell rows apart, a block is one set.
    let (perm, groups) = if fields.is_empty() { ((0..labels.len()).collect(), labels.to_vec()) } else { sort_blocks(labels, &CValue::Prod(fields)) };
    consolidate_runs(&perm, &groups, diffs)
}

/// A run's values as its fields `[val, time as data]`.
fn run_fields(run: &Run) -> &[CValue] {
    match run.vals() {
        CValue::Prod(fields) => &fields[..],
        _ => panic!("half_join: a stream value that is not (val, time)"),
    }
}

/// The times as data of the runs' rows at `tags` and `offsets`, a lane at a time: [call: gather].
fn data_times(runs: &[Run], width: usize, tags: &[usize], offsets: &[usize]) -> Vec<CValue> {
    let sources: Vec<Option<&CValue>> = runs.iter().map(|run| Some(&run_fields(run)[1])).collect();
    let CValue::Prod(lanes) = gather_lanes(&sources, tags, offsets) else { panic!("half_join: a time as data that is not a tuple") };
    assert_eq!(lanes.len(), width, "half_join: a time as data of the wrong width");
    lanes
}

/// Each run's times: the runs are of the scope the half join is in.
fn run_times(runs: &[Run], width: usize) -> Vec<&ColTimes<Time>> {
    debug_assert!(runs.iter().all(|run| run.times().is_empty() || run.times().width() == width), "half_join: a run of times of another width than the scope's");
    runs.iter().map(|run| run.times()).collect()
}

/// The chunks of some batches that hold rows, in order.
fn chunks_of(batches: &[NativeBatch]) -> Vec<&CorgiChunk<Time>> {
    batches.iter().flat_map(|batch| batch.chunks.iter()).filter(|chunk| !chunk.diffs().is_empty()).collect()
}

/// Rows' runs and places in them, as tags and offsets for a gather.
fn places(rows: &[(i64, u32, u32)]) -> (Vec<usize>, Vec<usize>) {
    rows.iter().map(|row| (row.1 as usize, row.2 as usize)).unzip()
}

/// The times as corgi columns that sort as the times do, for `sort_blocks` to order rows by.
///
/// Times compare lexicographically by lane, each lane a non-negative integer. A lane that is
/// constant throughout decides nothing and is left out; the others are taken as offsets from their
/// least value, and consecutive lanes are packed into one `u64` wherever their spreads fit
/// together, the earlier lane in the higher bits. Corgi orders an integer column as `i64`s, so each
/// word is offset by `2^63`, under which the two orders agree. Times that differ little are one
/// word: one more level for the sort to refine the rows still tied, not one per lane. Measured on 2^16 rows with `sort_blocks`, sorting by the lanes instead
/// was 1.5 times slower on rows of integers and 1.2 times on rows holding strings. Ingest's heap
/// sort takes the lanes; on LDBC SF1 these words would make it 3.4% faster, not 1.5 times.
fn time_words<T>(times: &ColTimes<T>) -> Vec<CValue> {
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

impl Unit {
    /// The next pass: the next released rows, up to the bound, netted and in key order. `false`
    /// if none are left.
    fn advance(&mut self) -> bool {
        let (_, reads, width) = &*self.projection;
        let width = *width;
        let [_, d0, _, dt] = &reads.columns;
        let runs = &self.runs;
        let times_of_runs = run_times(runs, width);
        let hashed = runs.first().is_some_and(|run| key_is_hashed(run.keys()));
        loop {
            let mut rows = Vec::new();
            let (mut run, mut row) = self.next;
            while run < runs.len() && rows.len() < PASS {
                let ids = ident(runs[run].keys());
                let end = ids.len().min(row + (PASS - rows.len()));
                rows.extend((row..end).map(|row| (ids[row], run as u32, row as u32)));
                (run, row) = if end == ids.len() { (run + 1, 0) } else { (run, end) };
            }
            self.next = (run, row);
            if rows.is_empty() { return false; }
            // ORDER the rows by identifier, and an identifier's rows by time: [call: gather] their
            // times, and [call: sort] by both.
            let (tags, offsets) = places(&rows);
            let mut fields = vec![CValue::i64(rows.iter().map(|row| row.0).collect())];
            fields.extend(time_words(&ColTimes::gather_from(&times_of_runs, &tags, &offsets)));
            let (perm, _) = sort_blocks(&[], &CValue::Prod(fields));
            let mut rows: Vec<(i64, u32, u32)> = perm.iter().map(|&at| rows[at]).collect();
            // NET the rows: those of one identifier that are equal in all that is read, and at one
            // time, are one row with their summed diff. An identifier with one row has nothing to net.
            let (mut multi, mut labels) = (Vec::new(), Vec::new());
            let mut start = 0;
            while start < rows.len() {
                let mut end = start + 1;
                while end < rows.len() && rows[end].0 == rows[start].0 { end += 1; }
                if end - start > 1 {
                    let label = labels.last().map_or(0, |l| l + 1);
                    multi.extend(start..end);
                    labels.extend(std::iter::repeat_n(label, end - start));
                }
                start = end;
            }
            let mut diffs: Vec<Diff> = rows.iter().map(|row| runs[row.1 as usize].diffs()[row.2 as usize]).collect();
            if !multi.is_empty() {
                let (tags, offsets) = places(&multi.iter().map(|&q| rows[q]).collect::<Vec<_>>());
                let mut fields = Vec::new();
                if hashed { fields.push(gathered(&Demand::All, runs.iter().map(|run| recover_key_ref(run.keys())).collect(), &tags, &offsets)); }
                if *d0 != Demand::None { fields.push(gathered(d0, runs.iter().map(|run| &run_fields(run)[0]).collect(), &tags, &offsets)); }
                if *dt != Demand::None { fields.push(gathered(dt, runs.iter().map(|run| &run_fields(run)[1]).collect(), &tags, &offsets)); }
                fields.push(ColTimes::gather_from(&times_of_runs, &tags, &offsets).value());
                let (kept, sums) = consolidate_by_fields(&labels, fields, &multi.iter().map(|&q| diffs[q]).collect::<Vec<_>>());
                let mut keep = vec![true; rows.len()];
                for &q in &multi { keep[q] = false; }
                for (at, sum) in kept.into_iter().zip(sums) {
                    keep[multi[at]] = true;
                    diffs[multi[at]] = sum;
                }
                // What is kept stays in order.
                if keep.contains(&false) {
                    let mut q = 0;
                    rows.retain(|_| { q += 1; keep[q - 1] });
                    let mut q = 0;
                    diffs.retain(|_| { q += 1; keep[q - 1] });
                }
                if rows.is_empty() { continue; }
            }
            // The keys: each identifier's rows, the first of which is at its least time.
            let (mut key, mut starts) = (Vec::with_capacity(rows.len()), vec![0]);
            let mut start = 0;
            while start < rows.len() {
                let mut end = start + 1;
                while end < rows.len() && rows[end].0 == rows[start].0 { end += 1; }
                key.extend(std::iter::repeat_n(starts.len() as u32 - 1, end - start));
                starts.push(end);
                start = end;
            }
            // The rows' times, [call: gather], and the least data time of each key, lane by lane:
            // [call: gather] the data times, then the least of each key's run of each lane.
            let (tags, offsets) = places(&rows);
            let times = ColTimes::gather_from(&times_of_runs, &tags, &offsets);
            let meets = if *dt == Demand::None { Vec::new() } else {
                data_times(runs, width, &tags, &offsets).iter().map(|lane| {
                    let lane = lane.as_i64("half_join time lane").unwrap();
                    starts.windows(2).map(|key| *lane[key[0]..key[1]].iter().min().expect("a key has a row")).collect()
                }).collect()
            };
            self.pass = Some(Pass { rows, diffs, times, key, starts, meets, at: (0, 0, 0), opened: None, early: Vec::new(), netted: None });
            return true;
        }
    }

    /// The current pass's next pairs, as a container; `None` when it has no more.
    fn pairs(&mut self, chunks: &[&CorgiChunk<Time>]) -> Option<CC> {
        let (graph, reads, width) = &*self.projection;
        let width = *width;
        let [dk, d0, d1, dt] = &reads.columns;
        let runs = &self.runs;
        let since = &self.since[..];
        // Equal times meet unless the half join is strict.
        let or_equal = !self.strict;
        let Pass { rows, diffs, times, key, starts, meets, at, opened, early, netted } = self.pass.as_mut()?;
        // Each pair: a row of the pass, a chunk and a row of it, and the chunk row's diff as netted.
        let (mut qs, mut cs, mut js, mut ds) = (Vec::new(), Vec::new(), Vec::new(), Vec::<Diff>::new());
        // The pairs' runs and places in them, once their rows are known.
        let (mut rs, mut us);
        let own = times.lanes();
        let chunk_times: Vec<&ColTimes<Time>> = chunks.iter().map(|chunk| chunk.times()).collect();
        let chunk_diffs: Vec<&[Diff]> = chunks.iter().map(|chunk| chunk.diffs()).collect();
        // Under hashed identifiers, a pair must also be of one real key.
        let hashed = runs.first().is_some_and(|run| key_is_hashed(run.keys()));
        // The time of the pass's row at hand, and which of a key's rows in a chunk are before it.
        let (mut bound, mut before) = (vec![0; width], Vec::new());
        // Pairs are formed until some are kept, or the pass has no more.
        loop {
            let (mut c, mut q, mut j) = *at;
            'chunks: while c < chunks.len() {
                let chunk = chunks[c];
                let lane = ident(chunk.keys());
                // The pass's rows whose keys are within the chunk's bounds. With none, the chunk is not opened.
                let (least, greatest) = (lane[0], lane[lane.len() - 1]);
                let within = rows.partition_point(|row| row.0 < least)..rows.partition_point(|row| row.0 <= greatest);
                if within.is_empty() { c += 1; continue; }
                let Opened { ids, entries, late, read, first, prefix } = opened.get_or_insert_with(|| {
                    open(chunk, c, &rows[within.clone()], key[within.start], starts, &own, since, or_equal, early)
                });
                let read = read.lanes();
                q = q.max(within.start);
                while q < within.end {
                    let id = rows[q].0;
                    while *first < entries.len() && ids[entries[*first].0] < id { *first += 1; }
                    if let Some((_, held, timed)) = entries.get(*first).filter(|entry| ids[entry.0] == id) {
                        for (b, lane) in bound.iter_mut().zip(&own) { *b = lane[q]; }
                        if *timed {
                            // The key's rows are in time order on both sides: those before the
                            // row at hand are a prefix, which only grows from one row of the pass
                            // to the next.
                            if prefix.0 != *first { *prefix = (*first, 0); }
                            while prefix.1 < held.len() && before_at(read.iter().map(|lane| lane[held.start + prefix.1]), bound.iter().copied(), or_equal) { prefix.1 += 1; }
                            while j < prefix.1 {
                                if qs.len() >= PAIRS { break 'chunks; }
                                let row = late[held.start + j];
                                qs.push(q);
                                cs.push(c);
                                js.push(row);
                                ds.push(chunk_diffs[c][row]);
                                j += 1;
                            }
                        } else {
                            before_bound(&read, held.clone(), &bound, or_equal, &mut before);
                            while j < held.len() {
                                if qs.len() >= PAIRS { break 'chunks; }
                                if before[j] {
                                    let row = late[held.start + j];
                                    qs.push(q);
                                    cs.push(c);
                                    js.push(row);
                                    ds.push(chunk_diffs[c][row]);
                                }
                                j += 1;
                            }
                        }
                    }
                    (q, j) = (q + 1, 0);
                }
                (c, q) = (c + 1, 0);
                *opened = None;
            }
            // Past the last chunk: the early rows are netted, and each meets every row of its key.
            if c == chunks.len() {
                let netted = netted.get_or_insert_with(|| {
                    let mut early = std::mem::take(early);
                    // Each chunk gave its rows in key order: a sort that finds such runs merges them.
                    early.sort();
                    let mut netted = Vec::with_capacity(early.len());
                    // NET the early rows of a key, from all chunks: those equal in all that is read are
                    // one row with their summed diff. A key with one early row has nothing to net.
                    let (mut multi, mut labels) = (Vec::new(), Vec::new());
                    for group in early.chunk_by(|a, b| a.0 == b.0) {
                        if group.len() == 1 {
                            netted.push((group[0].0, group[0].1, group[0].2, chunk_diffs[group[0].1 as usize][group[0].2 as usize]));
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
                        // give the same outputs. [call: gather] the times, then join them with
                        // `since` and with the key's least, a lane at a time.
                        if *dt != Demand::None {
                            let mut read = ColTimes::gather_from(&chunk_times, &tags, &offsets).padded(width);
                            read.join_constant(since);
                            let read = read.lanes();
                            for lane in (0..width).filter(|&lane| !matches!(dt, Demand::Prod(fields) if fields[lane] == Demand::None)) {
                                let meets = &meets[lane];
                                fields.push(CValue::i64(read[lane].iter().zip(&multi).map(|(&x, row)| x.max(meets[row.0 as usize])).collect()));
                            }
                        }
                        let diffs: Vec<Diff> = multi.iter().map(|row| chunk_diffs[row.1 as usize][row.2 as usize]).collect();
                        let (kept, sums) = consolidate_by_fields(&labels, fields, &diffs);
                        netted.extend(kept.into_iter().zip(sums).map(|(at, sum)| (multi[at].0, multi[at].1, multi[at].2, sum)));
                        // Two runs in key order: the keys with one early row, and the rest.
                        netted.sort_by_key(|row| row.0);
                    }
                    netted
                });
                let mut from = 0;
                'rows: while q < rows.len() {
                    let key = key[q];
                    // Keys ascend in both lists.
                    while from < netted.len() && netted[from].0 < key { from += 1; }
                    while from + j < netted.len() && netted[from + j].0 == key {
                        if qs.len() >= PAIRS { break 'rows; }
                        let (_, chunk, early, diff) = netted[from + j];
                        qs.push(q);
                        cs.push(chunk as usize);
                        js.push(early as usize);
                        ds.push(diff);
                        j += 1;
                    }
                    (q, j) = (q + 1, 0);
                }
            }
            *at = (c, q, j);
            (rs, us) = places(&qs.iter().map(|&q| rows[q]).collect::<Vec<_>>());
            // Under hashed identifiers, the pairs of one real key are kept: [call: equal rows], once
            // for each run and chunk the pairs are of.
            if hashed {
                let mut order: Vec<usize> = (0..qs.len()).collect();
                order.sort_unstable_by_key(|&pair| (rs[pair], cs[pair]));
                let mut keep = vec![true; qs.len()];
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
                    for column in [&mut qs, &mut rs, &mut us, &mut cs, &mut js] {
                        let mut pair = 0;
                        column.retain(|_| { pair += 1; keep[pair - 1] });
                    }
                    let mut pair = 0;
                    ds.retain(|_| { pair += 1; keep[pair - 1] });
                }
            }
            // Pairs that were all of other keys leave nothing to ship, with more perhaps to come.
            if !qs.is_empty() { break; }
            if at.0 >= chunks.len() && at.1 >= rows.len() { return None; }
        }

        // The projection, over each pair's key, value, arranged value and joined data time, each
        // projected to what is read of it.
        let pairs = qs.len();
        let many = gathered;
        let keys = many(dk, runs.iter().map(|run| recover_key_ref(run.keys())).collect(), &rs, &us);
        let vals = many(d0, runs.iter().map(|run| &run_fields(run)[0]).collect(), &rs, &us);
        let arranged = many(d1, chunks.iter().map(|chunk| chunk.vals()).collect(), &cs, &js);
        // The data time `s ∨ t2`, `t2` as read: [call: gather] `s` from the runs and `t2` from the
        // chunks, then join them, and `since`, a lane at a time.
        let time = if *dt == Demand::None { CValue::Unit(pairs) } else {
            let t2 = ColTimes::gather_from(&chunk_times, &cs, &js);
            let t2 = t2.lanes();
            let lanes = data_times(runs, width, &rs, &us).into_iter().enumerate().map(|(lane, s)| {
                if matches!(dt, Demand::Prod(fields) if fields[lane] == Demand::None) { return CValue::Unit(pairs); }
                let mut s = s.into_i64("half_join time lane").unwrap();
                // A lane the arranged times lack is zero, which the max leaves alone.
                if let Some(t2) = t2.get(lane) { for (x, &y) in s.iter_mut().zip(t2.iter()) { *x = (*x).max(y); } }
                if since[lane] > 0 { for x in s.iter_mut() { *x = (*x).max(since[lane]); } }
                CValue::i64(s)
            }).collect();
            dt.project(CValue::Prod(lanes)).expect("the joined data time's demand")
        };
        let argument = reads.argument.project(CValue::Prod(vec![keys, vals, arranged, time])).expect("the half join's input has the shape its demand is on");
        let shape = shape_of_value(&argument);
        assert!(shape == reads.shape, "half_join: pairs read as {shape} reached a projection narrowed to {}", reads.shape);
        let mut columns = corgi::eval_graph(graph, argument).into_prod("half_join projection").unwrap();
        let vals = columns.pop().unwrap();
        let keys = columns.pop().unwrap();
        // Each output row is at its released row's own time, [call: gather], with the product of
        // the two rows' diffs as netted, in one pass. Products wrap.
        let out_times = times.gather(&qs);
        let out_diffs = qs.iter().zip(&ds).map(|(&q, d)| diffs[q].wrapping_mul(*d)).collect();
        Some(CorgiContainer::new(keys, vals, out_times, out_diffs))
    }
}

/// Open chunk `c` for a pass: find the pass's keys in it, set its EARLY rows aside, and order the
/// late rows of keys long on both sides by time as read.
///
/// `within` are the pass's rows within the chunk's bounds, the first of key `first_key`; `starts`
/// and `own` are the pass's keys and times. A chunk row whose time as read, `stored ∨ since`, is
/// before the time of its key's first row in the pass, its least, is before every row of the key.
#[allow(clippy::too_many_arguments)]
fn open(chunk: &CorgiChunk<Time>, c: usize, within: &[(i64, u32, u32)], first_key: u32, starts: &[usize], own: &[&[i64]], since: &[i64], or_equal: bool, early: &mut Vec<(u32, u32, u32)>) -> Opened {
    // FIND: both lists ascend, and are searched together.
    let mut ids: Vec<i64> = within.iter().map(|row| row.0).collect();
    ids.dedup();
    let mut found = Vec::new();
    matching_ranges(&ids, ident(chunk.keys()), &mut Vec::new(), &mut found);
    // The chunk's rows of the pass's keys, each with its key: the identifiers are numbered in order.
    let rows: Vec<usize> = found.iter().flat_map(|(_, held)| held.clone()).collect();
    let keys: Vec<usize> = found.iter().flat_map(|(id, held)| std::iter::repeat_n(first_key as usize + id, held.len())).collect();
    // Their times as read: [call: gather], then joined with `since`, a lane at a time. The
    // arrangement may be from an enclosing scope, and narrower: it is read at the scope's width.
    // A time wider than the scope panics here.
    let mut read = chunk.times().gather(&rows).padded(own.len());
    read.join_constant(since);
    // EARLY: each row against its key's least time, gathered for each row, in one column pass.
    let least: Vec<Vec<i64>> = own.iter().map(|lane| keys.iter().map(|&key| lane[starts[key]]).collect()).collect();
    let mut is_early = Vec::new();
    before_rows(&read.lanes(), &least.iter().map(Vec::as_slice).collect::<Vec<_>>(), or_equal, &mut is_early);
    // The early rows are set aside, to be netted across chunks and paired after the last one.
    // The rest are kept, by key, to be paired here.
    let (mut kept, mut entries) = (Vec::with_capacity(rows.len()), Vec::with_capacity(found.len()));
    let mut at = 0;
    for (id, held) in &found {
        let begin = kept.len();
        for _ in held.clone() {
            if is_early[at] { early.push((keys[at] as u32, c as u32, rows[at] as u32)); } else { kept.push(at); }
            at += 1;
        }
        // Many rows on both sides. The pass has the key's rows in time order; with the chunk's in
        // time order too, those before each row of the pass are a prefix.
        let key = first_key as usize + id;
        let timed = kept.len() - begin >= LONG && starts[key + 1] - starts[key] >= LONG;
        entries.push((*id, begin..kept.len(), timed));
    }
    // The late rows of such keys: [call: sort] by key and time as read.
    if entries.iter().any(|entry| entry.2) {
        let (mut positions, mut labels) = (Vec::new(), Vec::new());
        for (e, (_, held, timed)) in entries.iter().enumerate() {
            if *timed {
                positions.extend(held.clone());
                labels.extend(std::iter::repeat_n(e as u64, held.len()));
            }
        }
        let sortable = read.gather(&positions.iter().map(|&p| kept[p]).collect::<Vec<_>>());
        let (perm, _) = sort_blocks(&labels, &sortable.value());
        let sorted: Vec<usize> = perm.iter().map(|&p| kept[positions[p]]).collect();
        for (&p, row) in positions.iter().zip(sorted) { kept[p] = row; }
    }
    let late = kept.iter().map(|&at| rows[at]).collect();
    Opened { ids, entries, late, read: read.gather(&kept), first: 0, prefix: (usize::MAX, 0) }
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

#[cfg(test)]
mod tests {
    use super::*;
    use super::super::test_util::*;
    use timely::progress::Timestamp;
    use crate::runtime::col_times::Lanes;
    use crate::runtime::chunk::{columns_to_batch, present_key};

    /// The words `time_words` builds order rows exactly as their times do, whatever the lanes
    /// hold: a constant lane, values across the whole range below `2^63`, spreads too wide to
    /// share one word.
    #[test]
    fn time_words_order_rows_as_their_times() {
        let mut rng = Rng(7);
        let n = 512;
        let picks = [0, 1, 5, (1 << 62) - 1, 1 << 62, (1 << 63) - 1];
        let lanes: Vec<Vec<u64>> = vec![
            vec![9; n],
            (0..n).map(|_| rng.below(4)).collect(),
            (0..n).map(|_| picks[rng.below(picks.len() as u64) as usize]).collect(),
            (0..n).map(|_| rng.below(3)).collect(),
        ];
        let times = ColTimes::<Time>::from_raw_lanes(lanes, n).unwrap();
        let (order, labels) = sort_blocks(&[], &CValue::Prod(time_words(&times)));
        for k in 1..n {
            let (a, b) = (order[k - 1], order[k]);
            assert_ne!(times.get(a).cmp(&times.get(b)), std::cmp::Ordering::Greater);
            assert_eq!(times.get(a) == times.get(b), labels[k - 1] == labels[k]);
        }
    }

    /// Keep the complete timed match row.
    fn pairing() -> Lambda { Lambda::new("let row = input in row".into(), &corgi::Scope::default()) }

    /// A half join that keeps the whole row, at these shapes.
    fn tactic(strict: bool, shapes: [Shape; 3]) -> CorgiHalfJoinTactic {
        CorgiHalfJoinTactic::new(&pairing(), 2, shapes, strict, &Time::minimum())
    }

    #[test]
    #[should_panic(expected = "a time wider than its scope")]
    fn rejects_an_extra_coordinate_even_when_time_is_unread() {
        let batch = Rc::new(columns_to_batch(
            present_key(ints(&[1])), ints(&[2]),
            [Time::from_coordinates([0, 0, 1].into_iter())].into_iter().collect(), vec![1],
        ));
        let rows = container(&[1], &[3], &[(1, 0)], &[t(1, 0)], &[1]);
        let (keys, vals, times, diffs) = rows.into_parts();
        let run = Run::new(keys, vals, times, diffs);
        let projection = Lambda::new("let (k, _) = input in (k, ())".into(), &corgi::Scope::default());
        let mut tactic = CorgiHalfJoinTactic::new(&projection, 2, [Shape::Int, Shape::Int, Shape::Int], true, &Time::minimum());
        tactic.prep(vec![run], vec![batch], Antichain::from_elem(t(1, 0))).for_each(drop);
    }

    /// Rows the projection cannot tell apart cancel: here two arranged rows that differ only in
    /// what is not read, of opposite signs, leave nothing for the released rows to meet.
    #[test]
    fn unread_churn_cancels() {
        for change_data in [false, true] {
            let arranged = Rc::new(columns_to_batch(
                present_key(ints(&[1, 1])), CValue::Prod(vec![ints(&[8, 8]), ints(&[20, 21])]),
                times(&[t(0, 0), t(0, 0)]), vec![1, -1],
            ));
            let run = Run::new(ints(&[1; 4]), CValue::Prod(vec![
                CValue::Prod(vec![ints(&[7; 4]), ints(&[10, 11, 12, 13])]),
                lifted(&[(3, 0), (3, 0), (4, 0), if change_data { (5, 0) } else { (4, 0) }]),
            ]), ColTimes::from_times(&[t(2, 0), t(2, 0), t(2, 0), if change_data { t(2, 0) } else { t(3, 0) }], 2), vec![1, -1, 1, -1]);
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
        let arranged = Rc::new(columns_to_batch(
            present_key(ints(&[1, 1, 1, 1, 1])),
            ints(&[50, 100, 200, 300, 400]),
            times(&[t(0, 1), t(0, 5), t(1, 0), t(2, 0), t(1, 2)]),
            vec![1, 1, 1, 1, 1],
        ));
        // Updates of key 1 at (1, [0]) and at (0, [3]), each with its own time as data.
        let updates = container(&[1, 1], &[7, 8], &[(1, 0), (0, 3)], &[t(1, 0), t(0, 3)], &[2, 1]);
        let (keys, vals, times, diffs) = updates.into_parts();
        let updates = Run::new(keys, vals, times, diffs);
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
        let keys = |ks: &[i64]| CValue::Prod(vec![
            ints(&vec![42; ks.len()]),
            CValue::Prod(vec![ints(ks), ints(&ks.iter().map(|k| k * 7).collect::<Vec<_>>())]),
        ]);
        let arranged_keys: Vec<i64> = (0..4).flat_map(|k| [k; 3]).collect();
        let arranged_vals: Vec<i64> = (0..12).collect();
        let arranged = Rc::new(differential_dataflow::trace::chunk::ChunkBatch::new(vec![CorgiChunk::from_columns(
            keys(&arranged_keys), ints(&arranged_vals),
            times(&(0..4).flat_map(|_| [t(0, 0), t(1, 0), t(2, 0)]).collect::<Vec<_>>()),
            (0..4).flat_map(|_| [1, -1, 2]).collect(),
        )]));
        let update_keys: Vec<i64> = (0..6).collect();
        let updates = Run {
            keys: keys(&update_keys),
            vals: CValue::Prod(vec![ints(&update_keys), lifted(&[(1, 0); 6])]),
            times: ColTimes::from_times(&vec![t(1, 0); 6], 2),
            diffs: vec![2, -1, 2, -1, 2, -1],
        };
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
        let keys = |ks: &[i64]| CValue::Prod(vec![
            ints(&ks.iter().map(|&k| hash(k)).collect::<Vec<_>>()),
            CValue::Prod(vec![ints(ks), ints(&ks.iter().map(|k| k * 7).collect::<Vec<_>>())]),
        ]);
        let arranged_keys: Vec<i64> = (0..4).flat_map(|k| [k; 2]).collect();
        let arranged_vals: Vec<i64> = (0..8).collect();
        let arranged: Vec<NativeBatch> = (0..2).map(|half| Rc::new(differential_dataflow::trace::chunk::ChunkBatch::new(vec![CorgiChunk::from_columns(
            keys(&arranged_keys), ints(&arranged_vals.iter().map(|v| v + 100 * half).collect::<Vec<_>>()),
            times(&vec![t(0, 0); 8]), vec![1; 8],
        )]))).collect();
        let update_keys: Vec<i64> = (0..5).collect();
        let updates = Run {
            keys: keys(&update_keys),
            vals: CValue::Prod(vec![ints(&update_keys), lifted(&[(1, 0); 5])]),
            times: ColTimes::from_times(&vec![t(1, 0); 5], 2),
            diffs: vec![1; 5],
        };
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
                    let key_col = |ks: &[i64]| if hashed { CValue::Prod(vec![ints(ks), ints(&ks.iter().map(|k| k * 7).collect::<Vec<_>>())]) } else { ints(ks) };
                    let key_val = |k: i64| if hashed { tup(vec![int(k), int(k * 7)]) } else { int(k) };
                    let mut arranged_rows = Vec::new();
                    let batches: Vec<NativeBatch> = (0..3).map(|_| {
                        let n = 1 + rng.below(20) as usize;
                        let ks: Vec<i64> = (0..n).map(|_| rng.below(6) as i64).collect();
                        let vs: Vec<i64> = (0..n).map(|_| rng.below(100) as i64).collect();
                        let ts: Vec<Time> = (0..n).map(|_| t(rng.below(4), rng.below(3))).collect();
                        let ds: Vec<Diff> = (0..n).map(|_| rng.diff()).collect();
                        for i in 0..n { arranged_rows.push((ks[i], vs[i], ts[i].clone(), ds[i])); }
                        Rc::new(columns_to_batch(present_key(key_col(&ks)), ints(&vs), times(&ts), ds))
                    }).collect();
                    let n = 1 + rng.below(40) as usize;
                    let ks: Vec<i64> = (0..n).map(|_| rng.below(8) as i64).collect();
                    let vs: Vec<i64> = (0..n).map(|_| rng.below(10) as i64).collect();
                    let ss: Vec<(i64, i64)> = (0..n).map(|_| (rng.below(4) as i64, rng.below(3) as i64)).collect();
                    let ts: Vec<Time> = (0..n).map(|_| t(rng.below(4), rng.below(3))).collect();
                    // A time as data is at or beyond the update's own time.
                    let ss: Vec<(i64, i64)> = ss.iter().zip(&ts).map(|(s, t)| (s.0.max(t.first().copied().unwrap_or(0) as i64), s.1.max(t.get(1).copied().unwrap_or(0) as i64))).collect();
                    let ds: Vec<Diff> = (0..n).map(|_| rng.diff()).collect();
                    // The updates as several runs, of random lengths, as one extraction releases them.
                    let mut runs = Vec::new();
                    let mut lo = 0;
                    while lo < n {
                        let hi = (lo + 1 + rng.below(6) as usize).min(n);
                        runs.push(Run::new(key_col(&ks[lo..hi]), CValue::Prod(vec![ints(&vs[lo..hi]), lifted(&ss[lo..hi])]), ColTimes::from_times(&ts[lo..hi], 2), ds[lo..hi].to_vec()));
                        lo = hi;
                    }
                    let lower: Antichain<Time> = ts.iter().cloned().collect();

                    let mut expect = Vec::new();
                    for i in 0..n {
                        for (k2, v1, t2, d2) in arranged_rows.iter() {
                            if *k2 != ks[i] || !(*t2 < ts[i] || (!strict && *t2 == ts[i])) { continue; }
                            // The data time: the update's, joined with the arranged row's time.
                            let joined = [ss[i].0, ss[i].1].into_iter().enumerate().map(|(lane, s)| s.max(t2.get(lane).copied().unwrap_or(0) as i64));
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
            Rc::new(columns_to_batch(present_key(ints(&[1; 50])), ints(&vs), times(&vec![time; 50]), vec![diff; 50]))
        }).collect();
        // One value more is added and stays.
        let stays = Rc::new(columns_to_batch(present_key(ints(&[1])), ints(&[99]), times(&[t(1, 0)]), vec![1]));
        let run = Run::new(ints(&[1; 3]), CValue::Prod(vec![ints(&[7, 8, 9]), lifted(&[(2, 0); 3])]), ColTimes::from_times(&[t(2, 0), t(2, 0), t(2, 0)], 2), vec![1; 3]);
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
            let key_col = |ks: &[i64]| if hashed { CValue::Prod(vec![ints(ks), ints(&ks.iter().map(|k| k * 7).collect::<Vec<_>>())]) } else { ints(ks) };
            let wide = |xs: &[i64]| CValue::Prod((0..4).map(|f| ints(&xs.iter().map(|x| 10 * f + x).collect::<Vec<_>>())).collect());
            let mut rng = Rng(7);
            let batches: Vec<NativeBatch> = (0..2).map(|_| {
                let n = 1 + rng.below(20) as usize;
                let ks: Vec<i64> = (0..n).map(|_| rng.below(6) as i64).collect();
                let vs: Vec<i64> = (0..n).map(|_| rng.below(100) as i64).collect();
                let ts: Vec<Time> = (0..n).map(|_| t(rng.below(3), rng.below(3))).collect();
                let ds: Vec<Diff> = (0..n).map(|_| rng.diff()).collect();
                Rc::new(columns_to_batch(present_key(key_col(&ks)), wide(&vs), times(&ts), ds))
            }).collect();
            let n = 30;
            let ks: Vec<i64> = (0..n).map(|_| rng.below(8) as i64).collect();
            let vs: Vec<i64> = (0..n).map(|_| rng.below(10) as i64).collect();
            let ss: Vec<(i64, i64)> = (0..n).map(|_| (2 + rng.below(2) as i64, 2 + rng.below(2) as i64)).collect();
            let ts: Vec<Time> = (0..n).map(|_| t(2, rng.below(3))).collect();
            let ds: Vec<Diff> = (0..n).map(|_| rng.diff()).collect();
            let run = Run::new(key_col(&ks), CValue::Prod(vec![wide(&vs), lifted(&ss)]), ColTimes::from_times(&ts, 2), ds);
            let lower: Antichain<Time> = ts.iter().cloned().collect();
            let key = if hashed { Shape::Prod(vec![Shape::Int, Shape::Int]) } else { Shape::Int };
            let shapes = [key, Shape::Prod(vec![Shape::Int; 4]), Shape::Prod(vec![Shape::Int; 4])];
            let bodies = ["(k, (a, e))", "((), (d, h))", "(k, ())", "((), ())", "(k, (v0, v1))", "(t.1, (a, t.0))", "(t, ())", if hashed { "let (x, _) = k in (x, g)" } else { "(k, (b, f))" }];
            for body in bodies {
                let lambda = Lambda::new(format!("let (k, ((v0, v1), t)) = input in let (a, b, c, d) = v0 in let (e, f, g, h) = v1 in {body}"), &corgi::Scope::default());
                let narrowed = CorgiHalfJoinTactic::new(&lambda, 2, shapes.clone(), true, &Time::minimum());
                let columns = [shapes[0].clone(), shapes[1].clone(), shapes[2].clone(), time_shape(2)];
                let graph = compile_projection(&lambda.on_half_join_columns(), &columns).unwrap().graph().clone();
                let original = CorgiHalfJoinTactic { projection: Rc::new((graph, Reads::new(Demand::All, &Shape::Prod(columns.into())), 2)), strict: true, since: vec![0; 2] };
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
