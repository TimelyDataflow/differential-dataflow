//! A corgi reduce that implements DD's [`ReduceTactic`] itself, with no proxy tactic between.
//!
//! It stands beside [`CorgiReduceBackend`], which the proxy tactic drives and which is the default.
//! `DDIR_REDUCE=direct` selects this one. The switch is temporary: one of the two is to be removed.
//!
//! # The algorithm, with times as columns of integers
//!
//! A time is a row of integer coordinates, one column to a coordinate, and a missing coordinate
//! is zero. The algorithm needs four things of times, each a column operation:
//!
//! ```text
//!   s <= t      every coordinate of s is <= that of t
//!   s ∨ t       the coordinate-wise max           (the join)
//!   beyond(t)   some element u of upper has u <= t
//!   order       sort rows by their coordinates, first coordinate first
//! ```
//!
//! The sort order is compatible with `<=`: a time sorts after every time below it.
//! No step needs a time as a value of its own, apart from the two calls to `pending`.
//!
//! Steps marked `[call]` are calls into the columnar framework. Each is made once for all the
//! keys at hand, never once per key. The rest is loops over integer columns.
//!
//! ```text
//! retire(prior input, output, novel input, lower, upper, held):
//!
//!   1. FRAME
//!      if every held time is beyond upper: return (nothing, held)
//!      owed = pending.activate(upper)            -- (key, time) carried from earlier retires
//!      keys = the keys of the novel rows and of owed
//!      find each key's rows in each batch        -- as row ranges; nothing is copied
//!      if the input is read as of `since`: an input row's time reads as (stored ∨ since)
//!        (skipped when `since` is at or before all of lower, as it then changes no time read here)
//!
//!   2. CANDIDATES: per key, the times to evaluate at
//!      seeds(key) = its owed times and its novel rows' times, as stored, before any netting
//!      a. one seed, and every other row r has time(r) <= seed or beyond(time(r) ∨ seed):
//!           candidates = [seed]
//!           later rows = those with beyond(time(r) ∨ seed), each carrying time(r) ∨ seed
//!      b. otherwise, close the seeds under joins with the key's row times and with each other:
//!           C = seeds
//!           repeat until C stops growing:
//!             for c in C, for t a row time of the key or a member of C, with not (t <= c):
//!               j = c ∨ t
//!               if beyond(j): pend (j, key)      -- not expanded; a later retire starts from it
//!               else: add j to C
//!           a seed that is itself beyond is pended, not evaluated
//!         [call: sort by (key, time), distinct] keeps C small between rounds
//!      number each key's candidates in sort order: 0, 1, 2, ...
//!
//!   3. WAVES: wave w is every key's candidate number w, called `at`; a key leaves when it has no more
//!      a. take each input row r of the key with time(r) <= at
//!         [call: sort by (key, value)], sum the diffs of equal values, drop zeros
//!         shortcut: a key of kind (a) that one novel batch holds needs no sort; its rows are the list
//!      b. [call: lambda] over the wave's lists
//!         wanted(key) = its rows, (value, diff)
//!      c. have(key) = the key's output rows with time <= at
//!                   + the changes shipped in earlier waves for the key at times <= at
//!         change(key) = wanted(key) - have(key), by value
//!         [call: sort by (key, value)] over the wanted rows and the have rows, sum diffs, drop zeros
//!         ship change(key) at time `at`
//!         shortcut: a key with one candidate ships wanted, and its output rows negated;
//!           the seal nets them
//!
//!   4. PENDS of kind (a), by value, so that cancelling rows pend nothing
//!      [call: sort by (key, value)] the later rows, input and output alike
//!      sum diffs per (key, value, time ∨ seed); pend (time ∨ seed, key) for each nonzero sum
//!
//!   5. SEAL
//!      pending.insert(all pends)
//!      [call: sort by (key, value, time)], sum diffs, drop zeros: the output batch, maybe empty
//!      return (batch, pending.frontier())
//! ```
//!
//! # What must hold
//!
//! * Seeds are taken before netting. A novel row that cancels against the history still seeds.
//! * A pended time is not expanded in this retire. The retire that admits it finds its joins.
//! * `have` counts this retire's own earlier changes, not only the stored output.
//! * The frontier returned is `pending`'s. A pend left out loses work; a pend too many holds a
//!   capability until its retire.
//!
//! # Why waves
//!
//! The lambda's input at a candidate does not depend on the earlier candidates' changes, so every
//! (key, candidate) could be handed to one lambda call. Two things forbid that in general.
//!
//! * Resources. A key with many candidates and many values would have its values laid out once
//!   per candidate, all at the same time. A wave holds each key's values once.
//! * Diffs that cannot be negated. Step 3c subtracts. Where a diff type has no negation, the
//!   reducer itself must be shown what the key has so far and say what to add, so each candidate
//!   needs the changes of the ones before it, and they must go in sequence.
//!
//! # What is exact, and what it costs
//!
//! * Kind (a) is exact: step 4 drops a pend whose rows cancel.
//! * Kind (b) is correct and may do too much. The closure looks at times only. Rows that cancel
//!   still form joins, so it may evaluate where nothing changes, and pend a time for nothing.
//!   The exact schedule needs the values: see the recipe in DD's `int_proxy::reduce`.
//! * A key of kind (b) with `S` candidates and `H` rows costs `S * H` row tests in steps 2 and 3.
//!   A key with many candidates should instead go through its times in order once, keeping a
//!   running sum per value and compacting as it goes. That is DD's [`Sweep`], which is also exact.
//!
//! # What this file does today
//!
//! Kind (a) is as written, on the time columns where the batches store them: it builds no time
//! value, and copies no row.
//!
//! Kind (b) is as written, on coordinates, for a key with at most [`REPLAY`] candidates. Its row
//! locations, times and diffs are first copied into columns, by key. Step 2b's sort is not
//! used: with so few candidates each is compared with the others.
//!
//! A key with more candidates is replayed through DD's [`Sweep`], a round at a time, each round
//! being every such key's next time. This is the one place that builds time values: the sweep
//! takes them.
//!
//! # Known limits
//!
//! * A replayed key is evaluated at each time its sweep stops at, and each evaluation reads the
//!   key's accumulated rows. A key with `H` rows at `H` times that stay apart costs in proportion
//!   to `H * H`, though few of those times change the output. The proxy tactic costs the same,
//!   as both use [`Sweep`].
//! * A round makes one lambda call for all replayed keys, so there are as many calls as the
//!   longest replay has times.

use std::ops::Range;
use std::rc::Rc;

use timely::progress::Antichain;

use differential_dataflow::consolidation::consolidate;
use differential_dataflow::operators::int_proxy::pending::Pending;
use differential_dataflow::operators::int_proxy::reduce::Sweep;
use differential_dataflow::operators::reduce::ReduceTactic;
use differential_dataflow::trace::chunk::ChunkBatch;
use differential_dataflow::trace::{Description, Span};

use corgi::arrange::{equal_idx, gather_lanes, sort_blocks};
use corgi::{Bounds, Demand, Graph, NumOp, Shape, Value as CValue};

use crate::ir::{Diff, Reducer};
use crate::runtime::chunk::{colliding_keys, columns_to_batch, key_is_hashed, recover_key, recover_key_ref, CorgiChunk};
use crate::runtime::col_times::{ColTime, ColTimes};
use crate::runtime::reduce::{chunks_of, gather_refs, retire_keys, search, CorgiReduceBackend, Matches, Reads};

type CBatch<T> = Rc<ChunkBatch<CorgiChunk<T, Diff>>>;

/// A `(column, row)`.
type At = (usize, usize);

/// A label planned for more evaluations than this is replayed rather than rescanned.
const REPLAY: usize = 4;

/// A reduce over corgi chunks.
pub(crate) struct CorgiReduceTactic<T: ColTime> {
    /// The reducer's graph, narrowed to what it reads.
    graph: Graph<NumOp>,
    /// What the graph reads of its input.
    reads: Reads,
    /// The reducer is invariant under consolidation of equal projected values.
    project_values: bool,
    /// How many of each key's first values the graph is handed, if not all.
    limit: Option<usize>,
    /// The input is read as of this time.
    since: T,
    /// The times carried between retires, by key identifier.
    pending: Pending<T, i64>,
    /// Input rows per window.
    budget: usize,
}

/// One side's rows for a window, grouped by label.
struct Rows<T> {
    /// Each row's chunk and row in it.
    src: Vec<At>,
    times: ColTimes<T>,
    diffs: Vec<Diff>,
    /// Label `l` holds rows `starts[l]..starts[l + 1]`.
    starts: Vec<usize>,
}

impl<T> Rows<T> {
    fn new() -> Self { Rows { src: Vec::new(), times: ColTimes::default(), diffs: Vec::new(), starts: Vec::new() } }
    fn of(&self, label: usize) -> Range<usize> { self.starts[label]..self.starts[label + 1] }
}

/// The times to evaluate each label at, as coordinates, `width` to a time: label `l` has times
/// `starts[l]..starts[l + 1]`, in an order that puts a time after those before it.
struct Plan {
    times: Vec<u64>,
    width: usize,
    starts: Vec<usize>,
    /// Labels with too many times to rescan at each; `times` holds none for them.
    replay: Vec<usize>,
}

impl Plan {
    fn count(&self, label: usize) -> usize { self.starts[label + 1] - self.starts[label] }
    fn time(&self, index: usize) -> &[u64] { &self.times[index * self.width..][..self.width] }
}

/// A change to a label's output: a value in the pool, the row holding its key, and a diff.
#[derive(Clone, Copy)]
struct Change { label: usize, val: At, key: At, diff: Diff }

/// The output rows of a retire, as coordinates until the batch is built.
struct Shipped<T> { keys: Vec<At>, vals: Vec<At>, times: ColTimes<T>, diffs: Vec<Diff> }

/// The retire's chunks and the columns its coordinates name.
struct Retire<'a, T: ColTime> {
    /// Input chunks, prior then novel; `ins[prior..]` are novel.
    ins: Vec<&'a CorgiChunk<T, Diff>>,
    prior: usize,
    outs: Vec<&'a CorgiChunk<T, Diff>>,
    /// The input then output chunks' key columns.
    key_cols: Vec<CValue>,
    /// The input chunks' values, as consolidated: whole, or projected when that is sound.
    sort_cols: Vec<CValue>,
    /// The input chunks' values as the lambda reads them, where that differs from `sort_cols`.
    read_cols: Option<Vec<CValue>>,
    /// The retire's upper bound, each element as coordinates.
    upper: Vec<Vec<u64>>,
    /// The time an input row is read as of, as coordinates; empty when rows read as stored.
    floor: Vec<u64>,
    /// The most coordinates any time here has.
    width: usize,
}

impl<T: ColTime> Retire<'_, T> {
    /// The chunk a row's `(column, row)` names: the input chunks, then the output chunks.
    fn chunk(&self, column: usize) -> &CorgiChunk<T, Diff> {
        if column < self.ins.len() { self.ins[column] } else { self.outs[column - self.ins.len()] }
    }
    /// A chunk's time columns as they are read: `width` of them, each the stored column, which is
    /// empty where the chunk holds none, and the least value a row reads as.
    fn lanes(&self, column: usize) -> Vec<(&[u64], u64)> {
        let stored = self.chunk(column).times().raw_lanes();
        (0..self.width).map(|j| {
            let floor = if column < self.ins.len() { self.floor.get(j).copied().unwrap_or(0) } else { 0 };
            (stored.get(j).map_or(&[][..], |lane| &lane[..]), floor)
        }).collect()
    }
    /// Whether the time with coordinates `time(j)` is at or beyond the upper bound.
    fn beyond(&self, time: impl Fn(usize) -> u64) -> bool {
        self.upper.iter().any(|bound| bound.iter().enumerate().all(|(j, x)| *x <= time(j)))
    }
}

/// The part of one chunk's matches that is of the keys `window`.
fn part<'a>(found: &'a [(usize, Range<usize>)], window: &Range<usize>) -> &'a [(usize, Range<usize>)] {
    &found[found.partition_point(|m| m.0 < window.start)..found.partition_point(|m| m.0 < window.end)]
}

/// One side's rows for the window's one-time candidates, key by key and in chunk order.
struct Held {
    /// Key `k` has rows `starts[k]..starts[k + 1]`.
    starts: Vec<usize>,
    at: Vec<At>,
    diffs: Vec<Diff>,
    /// For a row at or before its key's time, `BEFORE`. For any other, where `joins` holds the
    /// join of its time with its key's: `width` coordinates from that multiple of `width`.
    later: Vec<u32>,
    joins: Vec<u64>,
}

/// Marks a row at or before its key's time.
const BEFORE: u32 = u32::MAX;

/// The window's one-time keys.
struct OneTime {
    is: Vec<bool>,
    /// Each key's time, as `retire.width` coordinates.
    times: Vec<u64>,
    input: Held,
    output: Held,
}

impl Held {
    /// The rows that chunks hold for the window's candidates, those `is` marks; chunk `c` of
    /// `found` is column `base + c`.
    ///
    /// Each row of a chunk before `novel` is tested against its key's time, in `times`, where the
    /// chunk stores it. A row that is neither at or before that time, nor joins with it to a time
    /// at or beyond the upper bound, ends its key's candidacy. Later chunks hold novel rows, which
    /// are at their key's time.
    fn new<T: ColTime>(retire: &Retire<T>, found: &Matches, base: usize, novel: usize, window: &Range<usize>, is: &mut [bool], times: &[u64]) -> Self {
        let w = retire.width;
        // Candidacies end as rows are read; the keys whose rows are read are fixed first.
        let read = is.to_vec();
        let mut starts = vec![0; window.len() + 1];
        for (key, rows) in found.iter().flat_map(|found| part(found, window)) {
            if read[key - window.start] { starts[key - window.start + 1] += rows.len(); }
        }
        for k in 0..window.len() { starts[k + 1] += starts[k]; }
        let mut next = starts.clone();
        let total = starts[window.len()];
        let (mut at, mut diffs, mut later, mut joins) = (vec![(0, 0); total], vec![0; total], vec![BEFORE; total], Vec::new());
        for (chunk, found) in found.iter().enumerate() {
            let lanes = retire.lanes(base + chunk);
            let changes = retire.chunk(base + chunk).diffs();
            for (key, rows) in part(found, window) {
                let k = key - window.start;
                if !read[k] { continue; }
                let time = &times[k * w..][..w];
                for row in rows.clone() {
                    let to = next[k];
                    next[k] += 1;
                    at[to] = (base + chunk, row);
                    diffs[to] = changes[row];
                    if chunk >= novel || !is[k] { continue; }
                    let coordinate = |j: usize| lanes[j].0.get(row).copied().unwrap_or(0).max(lanes[j].1);
                    if (0..w).all(|j| coordinate(j) <= time[j]) { continue; }
                    later[to] = (joins.len() / w) as u32;
                    joins.extend((0..w).map(|j| coordinate(j).max(time[j])));
                    if !retire.beyond(|j| joins[joins.len() - w + j]) { is[k] = false; }
                }
            }
        }
        Held { starts, at, diffs, later, joins }
    }
}

/// Which of the window's identifiers hold several real keys; empty when none can.
fn collisions<T: ColTime>(retire: &Retire<T>, in_found: &Matches, out_found: &Matches, window: &Range<usize>) -> Vec<bool> {
    let chunks = || retire.ins.iter().chain(&retire.outs);
    if !chunks().any(|chunk| key_is_hashed(chunk.keys())) { return Vec::new(); }
    let columns: Vec<&CValue> = chunks().map(|chunk| recover_key_ref(chunk.keys())).collect();
    let runs = in_found.iter().chain(out_found).enumerate()
        .flat_map(|(chunk, found)| part(found, window).iter().map(move |(key, rows)| (*key - window.start, chunk, rows.start, rows.end)));
    let colliding = colliding_keys(window.len(), &columns, runs);
    if colliding.contains(&true) { colliding } else { Vec::new() }
}

impl<T: ColTime + Ord> CorgiReduceTactic<T> {
    pub(crate) fn new(reducer: Reducer, limit: Option<usize>, shape: (Shape, Shape), since: T) -> Self {
        let (graph, reads, project_values, limit) = CorgiReduceBackend::<T>::new(reducer, limit, shape).into_parts();
        CorgiReduceTactic { graph, reads, project_values, limit, since, pending: Pending::default(), budget: 1 << 20 }
    }

    /// The window's one-time keys, with their rows.
    ///
    /// A key is one-time when its owed times and its novel rows' times are one time `t`, not at or
    /// beyond the upper bound, and each of its other rows is at or before `t` or joins with `t` to
    /// a time at or beyond the bound. It is then evaluated once, at `t`. An identifier that holds
    /// several real keys is not treated as one-time.
    ///
    /// Reads time columns where they are stored, and builds no time.
    fn one_time(&self, retire: &Retire<T>, idents: &[i64], window: &Range<usize>, in_found: &Matches, out_found: &Matches, owed: &[(i64, &T)], colliding: &[bool]) -> OneTime {
        let w = retire.width;
        // Per key: no seed yet, one seed, or more.
        #[derive(Clone, Copy, PartialEq)]
        enum Seeds { None, One, Many }
        let mut seeds = vec![Seeds::None; idents.len()];
        let mut times = vec![0; idents.len() * w];
        let mut seed = |k: usize, coordinate: &dyn Fn(usize) -> u64| {
            let slot = &mut times[k * w..][..w];
            match seeds[k] {
                Seeds::None => {
                    for (j, x) in slot.iter_mut().enumerate() { *x = coordinate(j); }
                    seeds[k] = Seeds::One;
                }
                Seeds::One => if slot.iter().enumerate().any(|(j, x)| *x != coordinate(j)) { seeds[k] = Seeds::Many; },
                Seeds::Many => {}
            }
        };
        // The owed times; they and the identifiers ascend.
        let (mut k, mut coords) = (0, Vec::new());
        if let (Some(first), Some(last)) = (idents.first(), idents.last()) {
            for (ident, time) in &owed[owed.partition_point(|o| o.0 < *first)..owed.partition_point(|o| o.0 <= *last)] {
                while idents[k] < *ident { k += 1; }
                coords.clear();
                coords.extend(time.coordinates());
                seed(k, &|j| coords.get(j).copied().unwrap_or(0));
            }
        }
        // The novel rows' times.
        for chunk in retire.prior..retire.ins.len() {
            let lanes = retire.lanes(chunk);
            for (key, rows) in part(&in_found[chunk], window) {
                for row in rows.clone() { seed(key - window.start, &|j| lanes[j].0.get(row).copied().unwrap_or(0).max(lanes[j].1)); }
            }
        }
        let mut is: Vec<bool> = (0..idents.len()).map(|k| {
            seeds[k] == Seeds::One && !colliding.get(k).copied().unwrap_or(false) && !retire.beyond(|j| times[k * w + j])
        }).collect();
        let input = Held::new(retire, in_found, 0, retire.prior, window, &mut is, &times);
        let output = Held::new(retire, out_found, retire.ins.len(), usize::MAX, window, &mut is, &times);
        OneTime { is, times, input, output }
    }

    /// Evaluate the window's one-time keys, each at its time, out of the chunks: one lambda call
    /// for all of them, their output at or before their times retracted, and the joins of their
    /// later rows with their times sent to `pend`.
    ///
    /// What the lambda returns is shipped beside the retractions; sealing the batch nets the two.
    fn complete(&self, retire: &Retire<T>, idents: &[i64], keys: &OneTime, pool: &mut Vec<CValue>, shipped: &mut Shipped<T>, pend: &mut Vec<(T, i64)>) {
        let w = retire.width;
        let OneTime { is, times, input, output } = keys;
        let time = |k: usize| &times[k * w..][..w];
        let limit = self.limit.unwrap_or(usize::MAX);
        // The lambda's lists: values where the chunks hold them, their diffs, and per list its
        // key, its end, and a row holding the key.
        let (mut vals, mut diffs, mut blocks) = (Vec::<At>::new(), Vec::<Diff>::new(), Vec::<(usize, usize, At)>::new());
        // Rows to net by value, with their keys. The times they carry, each after its key.
        let (mut rows, mut labels, mut carried) = (Vec::<usize>::new(), Vec::<u64>::new(), Vec::<u64>::new());
        for k in (0..idents.len()).filter(|k| is[*k]) {
            let block = input.starts[k]..input.starts[k + 1];
            let Some(&first) = input.at.get(block.start).filter(|_| !block.is_empty()) else { continue };
            // One novel chunk holds the key: its rows are at the key's time, and a chunk holds a
            // value once at a time, so they are the key's values, in order and netted.
            if first.0 >= retire.prior && retire.floor.is_empty() && input.at[block.clone()].iter().all(|at| at.0 == first.0) {
                let block = block.start..block.end.min(block.start.saturating_add(limit));
                vals.extend_from_slice(&input.at[block.clone()]);
                diffs.extend_from_slice(&input.diffs[block.start..block.start + block.len()]);
                blocks.push((k, vals.len(), first));
            } else {
                labels.extend(std::iter::repeat_n(k as u64, block.len()));
                rows.extend(block);
            }
        }
        let (mut open, mut start) = (usize::MAX, 0);
        net(retire, input, &rows, &labels, &retire.sort_cols, 0, &mut carried, |k, at, count| {
            if open != k {
                (open, start) = (k, vals.len());
                blocks.push((k, start, at));
            }
            if vals.len() - start < limit {
                vals.push(at);
                diffs.push(count);
                blocks.last_mut().unwrap().1 = vals.len();
            }
        });
        // The output at or before each key's time is retracted at that time; the rest is netted
        // for the times it carries.
        rows.clear();
        labels.clear();
        for k in (0..idents.len()).filter(|k| is[*k]) {
            for row in output.starts[k]..output.starts[k + 1] {
                let at = output.at[row];
                if output.later[row] == BEFORE {
                    shipped.push(at, (at.0 - retire.ins.len(), at.1), time(k), -output.diffs[row]);
                } else {
                    rows.push(row);
                    labels.push(k as u64);
                }
            }
        }
        net(retire, output, &rows, &labels, &pool[..retire.outs.len()], retire.ins.len(), &mut carried, |_, _, _| unreachable!("the rows are not at or before their key's time"));
        // Each key pends a time once, however many of its values carry it.
        let mut carried: Vec<&[u64]> = carried.chunks(w + 1).collect();
        carried.sort_unstable();
        carried.dedup();
        pend.extend(carried.into_iter().map(|entry| (T::from_coordinates(entry[1..].iter().copied()), idents[entry[0] as usize])));
        if blocks.is_empty() { return; }
        let (out_vals, out_diffs, blocks) = self.apply(retire, vals.into_iter(), diffs, blocks);
        let (column, mut row) = (pool.len(), 0);
        pool.push(out_vals);
        for (k, end, key) in blocks {
            for row in row..end { shipped.push(key, (column, row), time(k), out_diffs[row]); }
            row = end;
        }
    }

    /// The times to evaluate each label at, with the times beyond the upper bound sent to `pend`.
    ///
    /// A label's times are its seeds, closed under joins with its rows' times and with each other.
    /// A join at or beyond the bound is pended and goes no further. A label with more than
    /// [`REPLAY`] times is left to be replayed, and pends nothing here.
    fn plan(&self, retire: &Retire<T>, idents: &[i64], input: &Rows<T>, output: &Rows<T>, owed: &[(i64, &T)], pend: &mut Vec<(T, i64)>) -> Plan {
        let w = retire.width;
        let mut plan = Plan { times: Vec::new(), width: w, starts: vec![0], replay: Vec::new() };
        // One label's candidates, its rows' times, and its pends, as coordinates, `w` to a time.
        let (mut found, mut rows, mut pends) = (Vec::<u64>::new(), Vec::<u64>::new(), Vec::<u64>::new());
        let le = |a: &[u64], b: &[u64]| a.iter().zip(b).all(|(a, b)| a <= b);
        let mut at = 0;
        for (label, &ident) in idents.iter().enumerate() {
            found.clear();
            rows.clear();
            pends.clear();
            // The seeds: the times owed to the identifier, which labels that share it share, and
            // the novel rows' times.
            while at < owed.len() && owed[at].0 < ident { at += 1; }
            for (_, time) in owed[at..].iter().take_while(|o| o.0 == ident) {
                found.extend(time.coordinates().chain(std::iter::repeat(0)).take(w));
            }
            for row in input.of(label) {
                let into = if input.src[row].0 >= retire.prior { &mut found } else { &mut rows };
                into.extend((0..w).map(|j| input.times.coordinate(j, row)));
            }
            for row in output.of(label) { rows.extend((0..w).map(|j| output.times.coordinate(j, row))); }
            // A seed at or beyond the bound is pended. The rest are the first candidates.
            let mut seeds = std::mem::take(&mut found);
            for seed in seeds.chunks(w) {
                if retire.beyond(|j| seed[j]) { pends.extend_from_slice(seed); }
                else if found.len() <= REPLAY * w && !found.chunks(w).any(|time| time == seed) { found.extend_from_slice(seed); }
            }
            // Join each candidate with each row time and each other candidate.
            let (mut next, mut join) = (0, vec![0; w]);
            while next * w < found.len() && found.len() <= REPLAY * w {
                for other in 0..rows.len() / w + found.len() / w {
                    // Past the bound the label is replayed, and its candidates are not used: stop,
                    // so that the list each join is looked up in stays short.
                    if found.len() > REPLAY * w { break; }
                    let time = if other < rows.len() / w { &rows[other * w..][..w] } else { &found[(other - rows.len() / w) * w..][..w] };
                    let candidate = &found[next * w..][..w];
                    if le(time, candidate) { continue; }
                    for j in 0..w { join[j] = time[j].max(candidate[j]); }
                    if retire.beyond(|j| join[j]) { pends.extend_from_slice(&join); }
                    else if !found.chunks(w).any(|time| time == &join[..]) { found.extend_from_slice(&join); }
                }
                next += 1;
            }
            seeds.clear();
            if found.len() > REPLAY * w {
                plan.replay.push(label);
            } else {
                // In coordinate order, which puts a time after those before it.
                let mut order: Vec<&[u64]> = found.chunks(w).collect();
                order.sort();
                for time in order { plan.times.extend_from_slice(time); }
                pend.extend(pends.chunks(w).map(|time| (T::from_coordinates(time.iter().copied()), ident)));
            }
            plan.starts.push(plan.times.len() / w);
        }
        plan
    }

    /// What the lambda wants for each label, from its selected input rows: the output values, their
    /// diffs, and per label with any, its end among them and the row holding its key.
    fn desired(&self, retire: &Retire<T>, input: &Rows<T>, rows: &[usize], labels: &[u64]) -> Option<(CValue, Vec<Diff>, Vec<(usize, usize, At)>)> {
        if rows.is_empty() { return None; }
        // Consolidate each label's rows by value.
        let sorted = gather_refs(&retire.sort_cols, rows.iter().map(|&row| input.src[row]));
        let (perm, groups) = sort_blocks(labels, &sorted);
        let (mut kept, mut diffs, mut blocks) = (Vec::new(), Vec::new(), Vec::<(usize, usize, At)>::new());
        let (mut q, mut start) = (0, 0);
        while q < perm.len() {
            let (first, group) = (perm[q], groups[q]);
            let mut diff = input.diffs[rows[first]];
            q += 1;
            while q < perm.len() && groups[q] == group {
                diff += input.diffs[rows[perm[q]]];
                q += 1;
            }
            if diff == 0 { continue; }
            let label = labels[first] as usize;
            if blocks.last().is_none_or(|block| block.0 != label) {
                start = kept.len();
                blocks.push((label, start, input.src[rows[first]]));
            }
            // A limit hands the lambda each label's first values only.
            if self.limit.is_none_or(|limit| kept.len() - start < limit) {
                kept.push(first);
                diffs.push(diff);
                blocks.last_mut().unwrap().1 = kept.len();
            }
        }
        if blocks.is_empty() { return None; }
        Some(self.apply(retire, kept.iter().map(|&at| input.src[rows[at]]), diffs, blocks))
    }

    /// The lambda over lists of input values: each value where the input chunks hold it, with its
    /// diff, and per list its end and the row holding its key. Returns the output values, their
    /// diffs, and the lists with their ends among the output.
    fn apply(&self, retire: &Retire<T>, vals: impl ExactSizeIterator<Item = At>, diffs: Vec<Diff>, mut blocks: Vec<(usize, usize, At)>) -> (CValue, Vec<Diff>, Vec<(usize, usize, At)>) {
        let vals = match self.reads.value {
            Demand::None => CValue::Unit(vals.len()),
            _ => gather_refs(retire.read_cols.as_ref().unwrap_or(&retire.sort_cols), vals),
        };
        let keys = if self.reads.key { recover_key(&gather_refs(&retire.key_cols, blocks.iter().map(|block| block.2))) } else { CValue::Unit(blocks.len()) };
        let lists = CValue::List(Bounds::offsets(blocks.iter().map(|block| block.1).collect()), Box::new(CValue::Prod(vec![vals, CValue::i64(diffs)])));
        let argument = self.reads.argument.project(CValue::Prod(vec![keys, lists])).expect("the reduce's input has the shape its demand is on");
        let shape = corgi::shape_of_value(&argument);
        assert!(shape == self.reads.shape, "reduce: input read as {shape} reached an operator narrowed to {}", self.reads.shape);
        let (bounds, elems) = corgi::eval_graph(&self.graph, argument).into_list("reduce output").unwrap();
        let mut fields = elems.into_prod("reduce output").unwrap();
        let out_diffs = fields.pop().unwrap().into_i64("reduce output diffs").unwrap().to_vec();
        let out_vals = fields.pop().unwrap();
        for (block, end) in blocks.iter_mut().zip(bounds.to_vec()) { block.1 = end; }
        (out_vals, out_diffs, blocks)
    }

    /// Evaluate the labels planned for replay, each through a [`Sweep`], a round at a time: every
    /// label's next time at once.
    fn replay(&self, retire: &Retire<T>, idents: &[i64], input: &Rows<T>, output: &Rows<T>, plan: &Plan, owed: &[(i64, &T)], upper: &Antichain<T>, pool: &mut Vec<CValue>, shipped: &mut Shipped<T>, pend: &mut Vec<(T, i64)>) {
        /// One label's replay.
        struct Replay<T> {
            ident: i64,
            sweep: Sweep<T, Diff, Diff, u64, u64>,
            /// Where the input chunks hold each input value, by its name: its rank among the label's.
            inputs: Vec<At>,
            /// Where the pool holds each output value, by its name; and the names by value hash.
            outputs: Vec<At>,
            named: std::collections::HashMap<u64, Vec<u64>>,
            /// A row holding the label's key.
            key: At,
            at: Option<T>,
        }
        /// The names of some output values, each asked as a replay, the value's hash, and where
        /// the pool holds it. A value takes the name its replay has for an equal value, or a new one.
        ///
        /// Values are compared only where their hashes agree, and all at once: each round is one
        /// [call: equal rows] for each pair of pool columns. A value new to its replay is named
        /// without a comparison. A second round is needed only for values that met no name in the
        /// first and share a hash: the first of them is named, and the rest are compared with it.
        fn name_all<T>(live: &mut [Replay<T>], pool: &[CValue], asks: &[(usize, u64, At)]) -> Vec<u64> {
            let mut names = vec![u64::MAX; asks.len()];
            // How many of its replay's names of its hash each ask has been compared with.
            let mut tried = vec![0; asks.len()];
            let mut open: Vec<usize> = (0..asks.len()).collect();
            // Each comparison: the two pool columns, the two rows, the ask, and the name it is for.
            let mut pairs = Vec::new();
            let (mut left, mut right) = (Vec::new(), Vec::new());
            while !open.is_empty() {
                pairs.clear();
                for &ask in &open {
                    let (replay, hash, at) = asks[ask];
                    let Some(held) = live[replay].named.get(&hash) else { continue };
                    for &name in &held[tried[ask]..] {
                        let other = live[replay].outputs[name as usize];
                        pairs.push((other.0, at.0, other.1, at.1, ask, name));
                    }
                    tried[ask] = held.len();
                }
                pairs.sort_unstable();
                for group in pairs.chunk_by(|a, b| (a.0, a.1) == (b.0, b.1)) {
                    left.clear();
                    right.clear();
                    left.extend(group.iter().map(|pair| pair.2));
                    right.extend(group.iter().map(|pair| pair.3));
                    let signs = equal_idx(&pool[group[0].0], &pool[group[0].1], &left, &right);
                    for (pair, sign) in group.iter().zip(signs) { if sign == 0 { names[pair.4] = pair.5; } }
                }
                // Of the values that met no name, the first of each hash takes a new one. The
                // rest have that name yet to meet.
                open.retain(|&ask| {
                    if names[ask] != u64::MAX { return false; }
                    let (replay, hash, at) = asks[ask];
                    let replay = &mut live[replay];
                    let held = replay.named.entry(hash).or_default();
                    if tried[ask] < held.len() { return true; }
                    names[ask] = replay.outputs.len() as u64;
                    held.push(names[ask]);
                    replay.outputs.push(at);
                    false
                });
            }
            names
        }

        let mut pended = Vec::new();
        // Each label's replay, and what its sweep is loaded with once its output values are named.
        // Input values are named by rank, so that names ascend as values do: one sort, of every
        // label's input rows.
        let rows: Vec<(usize, usize)> = plan.replay.iter().enumerate().flat_map(|(index, &label)| input.of(label).map(move |row| (index, row))).collect();
        let (perm, groups) = if rows.is_empty() { (Vec::new(), Vec::new()) } else {
            let indexes: Vec<u64> = rows.iter().map(|row| row.0 as u64).collect();
            sort_blocks(&indexes, &gather_refs(&retire.sort_cols, rows.iter().map(|row| input.src[row.1])))
        };
        let mut q = 0;
        let (mut live, loads): (Vec<Replay<T>>, Vec<_>) = plan.replay.iter().enumerate().map(|(index, &label)| {
            let ident = idents[label];
            let lo = owed.partition_point(|o| o.0 < ident);
            let owed = owed[lo..].iter().take_while(move |o| o.0 == ident).map(|o| o.1.clone());
            let mut novel: Vec<T> = input.of(label).filter(|&row| input.src[row].0 >= retire.prior).map(|row| input.times.get(row)).collect();
            novel.sort();
            novel.dedup();
            // The label's rows are next in the sorted order, by value.
            let (mut inputs, mut edits) = (Vec::new(), Vec::<(u64, T, Diff)>::new());
            while q < perm.len() && rows[perm[q]].0 == index {
                let row = rows[perm[q]].1;
                if inputs.is_empty() || groups[q] != groups[q - 1] { inputs.push(input.src[row]); }
                edits.push((inputs.len() as u64 - 1, input.times.get(row), input.diffs[row]));
                q += 1;
            }
            // Output values are named as they are met.
            let key = input.of(label).next().map(|row| input.src[row]).or_else(|| output.of(label).next().map(|row| output.src[row])).expect("a label has rows");
            (Replay { ident, sweep: Sweep::new(), inputs, outputs: Vec::new(), named: Default::default(), key, at: None }, (label, owed, novel, edits))
        }).unzip();
        // Output values are named as they are met: here the output rows of every label at once.
        let held: Vec<(usize, usize, At)> = loads.iter().enumerate()
            .flat_map(|(index, load)| output.of(load.0).map(move |row| (index, row, (output.src[row].0 - retire.ins.len(), output.src[row].1)))).collect();
        let hashes = if held.is_empty() { Vec::new() } else { corgi::hash(&gather_refs(pool, held.iter().map(|held| held.2))) };
        let asks: Vec<(usize, u64, At)> = held.iter().zip(hashes).map(|(held, hash)| (held.0, hash, held.2)).collect();
        let names = name_all(&mut live, pool, &asks);
        let mut next = 0;
        for (index, (replay, (_, owed, novel, edits))) in live.iter_mut().zip(loads).enumerate() {
            let mut history = Vec::new();
            while next < held.len() && held[next].0 == index {
                history.push((names[next], output.times.get(held[next].1), output.diffs[held[next].1]));
                next += 1;
            }
            history.sort_by(|a: &(u64, T, Diff), b| (a.0, &a.1).cmp(&(b.0, &b.1)));
            replay.sweep.load(owed, novel.into_iter(), edits.into_iter(), history.into_iter());
            replay.at = replay.sweep.next_crossing(upper, &mut pended);
            pend.extend(pended.drain(..).map(|time| (time, replay.ident)));
        }

        let (mut accumulated, mut current) = (Vec::new(), Vec::new());
        loop {
            live.retain(|replay| replay.at.is_some());
            if live.is_empty() { break; }
            // Each label's input as of its time, and the lambda over all of them.
            let (mut vals, mut diffs, mut blocks) = (Vec::new(), Vec::new(), Vec::new());
            for (index, replay) in live.iter().enumerate() {
                accumulated.clear();
                replay.sweep.input_at(replay.at.as_ref().unwrap(), &mut accumulated);
                let kept = self.limit.map_or(accumulated.len(), |limit| limit.min(accumulated.len()));
                if kept > 0 || !accumulated.is_empty() {
                    vals.extend(accumulated[..kept].iter().map(|&(name, _)| replay.inputs[name as usize]));
                    diffs.extend(accumulated[..kept].iter().map(|&(_, diff)| diff));
                    blocks.push((index, vals.len(), replay.key));
                }
            }
            let (column, mut desired) = (pool.len(), (Vec::new(), Vec::new(), Vec::new()));
            if !blocks.is_empty() {
                let (vals, diffs, blocks) = self.apply(retire, vals.into_iter(), diffs, blocks);
                desired = (corgi::hash(&vals), diffs, blocks);
                pool.push(vals);
            }
            // Each label's corrections: what it wants, less what it has, by name.
            let (hashes, diffs, blocks) = desired;
            let mut asks = Vec::with_capacity(hashes.len());
            let mut row = 0;
            for &(index, end, _) in &blocks {
                asks.extend((row..end).map(|row| (index, hashes[row], (column, row))));
                row = end;
            }
            let names = name_all(&mut live, pool, &asks);
            let (mut block, mut row) = (0, 0);
            for (index, replay) in live.iter_mut().enumerate() {
                let at = replay.at.take().unwrap();
                current.clear();
                replay.sweep.output_at(&at, &mut current);
                for change in current.iter_mut() { change.1 = -change.1; }
                if blocks.get(block).is_some_and(|b| b.0 == index) {
                    let end = blocks[block].1;
                    for row in row..end { current.push((names[row], diffs[row])); }
                    (block, row) = (block + 1, end);
                }
                consolidate(&mut current);
                for &(name, diff) in current.iter() {
                    shipped.keys.push(replay.key);
                    shipped.vals.push(replay.outputs[name as usize]);
                    shipped.times.push(&at);
                    shipped.diffs.push(diff);
                }
                replay.sweep.commit(&at, current.iter().copied());
                replay.at = replay.sweep.next_crossing(upper, &mut pended);
                pend.extend(pended.drain(..).map(|time| (time, replay.ident)));
            }
        }
    }

    /// Evaluate a window's labels at their planned times, a wave at a time.
    fn evaluate(&self, retire: &Retire<T>, input: &Rows<T>, output: &Rows<T>, plan: &Plan, pool: &mut Vec<CValue>, shipped: &mut Shipped<T>) {
        let mut live: Vec<usize> = (0..plan.starts.len() - 1).filter(|&label| plan.count(label) > 0).collect();
        // The corrections so far of labels with evaluations to come, each with its time's index.
        let mut carried: Vec<(Change, usize)> = Vec::new();
        let (mut rows, mut labels, mut changes) = (Vec::new(), Vec::new(), Vec::<Change>::new());
        let mut wave = 0;
        while !live.is_empty() {
            rows.clear();
            labels.clear();
            changes.clear();
            // Each label's rows at or before its time: input to reduce, and output to retract.
            for &label in &live {
                let coords = plan.time(plan.starts[label] + wave);
                for row in input.of(label) {
                    if input.times.row_le(row, coords) {
                        rows.push(row);
                        labels.push(label as u64);
                    }
                }
                for row in output.of(label) {
                    if output.times.row_le(row, coords) {
                        let (chunk, at) = output.src[row];
                        changes.push(Change { label, val: (chunk - retire.ins.len(), at), key: output.src[row], diff: -output.diffs[row] });
                    }
                }
            }
            for (change, time) in &carried {
                if plan.time(*time).iter().zip(plan.time(plan.starts[change.label] + wave)).all(|(a, b)| a <= b) {
                    changes.push(Change { diff: -change.diff, ..*change });
                }
            }
            // With nothing to retract, what the lambda wants is the correction.
            let net = !changes.is_empty();
            if let Some((vals, diffs, blocks)) = self.desired(retire, input, &rows, &labels) {
                let (column, mut row) = (pool.len(), 0);
                pool.push(vals);
                for (label, end, key) in blocks {
                    changes.extend((row..end).map(|row| Change { label, val: (column, row), key, diff: diffs[row] }));
                    row = end;
                }
            }
            if net {
                // Net each label's changes by value.
                changes.sort_by_key(|change| change.label);
                let labels: Vec<u64> = changes.iter().map(|change| change.label as u64).collect();
                let (perm, groups) = sort_blocks(&labels, &gather_refs(pool, changes.iter().map(|change| change.val)));
                let (mut q, mut netted) = (0, Vec::new());
                while q < perm.len() {
                    let (mut change, group) = (changes[perm[q]], groups[q]);
                    q += 1;
                    while q < perm.len() && groups[q] == group {
                        change.diff += changes[perm[q]].diff;
                        q += 1;
                    }
                    if change.diff != 0 { netted.push(change); }
                }
                changes = netted;
            }
            for change in &changes {
                let time = plan.starts[change.label] + wave;
                shipped.push(change.key, change.val, plan.time(time), change.diff);
                if plan.count(change.label) > wave + 1 { carried.push((*change, time)); }
            }
            wave += 1;
            live.retain(|&label| plan.count(label) > wave);
            carried.retain(|(change, _)| plan.count(change.label) > wave);
        }
    }
}

/// Net the rows `select` of `held`, which are of one-time keys, by value; `labels` holds each
/// row's key and ascends.
///
/// The rows' values are in `columns`, column `c` of a row being `columns[c - base]`. Each key's
/// rows are sorted by value, and each run of equal values is netted two ways. Its rows at or
/// before the key's time sum to the value's count there, and `value` receives each count that is
/// not zero, with the key and one row of the value: a key at a time, values ascending. Its other
/// rows are netted by their joins with the key's time, and each join that does not net to zero
/// goes to `carried`, as the key and then the join's coordinates.
fn net<T: ColTime>(retire: &Retire<T>, held: &Held, select: &[usize], labels: &[u64], columns: &[CValue], base: usize, carried: &mut Vec<u64>, mut value: impl FnMut(usize, At, Diff)) {
    if select.is_empty() { return; }
    let w = retire.width;
    let (perm, groups) = sort_blocks(labels, &gather_refs(columns, select.iter().map(|&row| (held.at[row].0 - base, held.at[row].1))));
    // The current value's rows that are not at or before the key's time.
    let mut later: Vec<usize> = Vec::new();
    let joined = |row: usize| &held.joins[held.later[row] as usize * w..][..w];
    let mut q = 0;
    while q < perm.len() {
        let (first, group, k) = (held.at[select[perm[q]]], groups[q], labels[perm[q]] as usize);
        let mut count = 0;
        later.clear();
        while q < perm.len() && groups[q] == group {
            let row = select[perm[q]];
            if held.later[row] == BEFORE { count += held.diffs[row]; } else { later.push(row); }
            q += 1;
        }
        if count != 0 { value(k, first, count); }
        if later.len() > 1 { later.sort_by(|a, b| joined(*a).cmp(joined(*b))); }
        let mut i = 0;
        while i < later.len() {
            let (row, mut diff) = (later[i], 0);
            while i < later.len() && joined(later[i]) == joined(row) {
                diff += held.diffs[later[i]];
                i += 1;
            }
            if diff != 0 {
                carried.push(k as u64);
                carried.extend_from_slice(joined(row));
            }
        }
    }
}

impl<T> Shipped<T> {
    /// Ship a change: a row holding its key, its value in the pool, its time as coordinates, and its diff.
    fn push(&mut self, key: At, val: At, time: &[u64], diff: Diff) {
        self.keys.push(key);
        self.vals.push(val);
        self.times.push_coordinates(time);
        self.diffs.push(diff);
    }
}

/// The rows of the input and output chunks for the keys `window` that `skip` does not mark, by label, and each label's key
/// as an index into the window. A label is one real key: an identifier that holds several is
/// split, by one sort of its rows' real keys.
fn window_rows<T: ColTime>(retire: &Retire<T>, in_found: &Matches, out_found: &Matches, window: Range<usize>, skip: &[bool], colliding: &[bool]) -> (Rows<T>, Rows<T>, Vec<usize>) {
    let chunks: Vec<&CorgiChunk<T, Diff>> = retire.ins.iter().chain(&retire.outs).copied().collect();
    // (key, rank of the real key under it, chunk, rows)
    let mut runs: Vec<(usize, u64, usize, Range<usize>)> = Vec::new();
    for (chunk, found) in in_found.iter().chain(out_found).enumerate() {
        runs.extend(part(found, &window).iter().filter(|(key, _)| !skip[*key - window.start]).map(|(key, rows)| (*key - window.start, 0, chunk, rows.clone())));
    }
    if !colliding.is_empty() {
        let columns: Vec<&CValue> = chunks.iter().map(|chunk| recover_key_ref(chunk.keys())).collect();
        let mut single: Vec<(usize, usize, usize)> = runs.iter().filter(|run| colliding[run.0])
            .flat_map(|(key, _, chunk, rows)| rows.clone().map(move |row| (*key, *chunk, row))).collect();
        single.sort_by_key(|row| row.0);
        runs.retain(|run| !colliding[run.0]);
        let labels: Vec<u64> = single.iter().map(|row| row.0 as u64).collect();
        let sources: Vec<Option<&CValue>> = columns.iter().copied().map(Some).collect();
        let (tags, offsets): (Vec<usize>, Vec<usize>) = single.iter().map(|row| (row.1, row.2)).unzip();
        let (perm, ranks) = sort_blocks(&labels, &gather_lanes(&sources, &tags, &offsets));
        runs.extend(perm.iter().zip(ranks).map(|(&at, rank)| (single[at].0, rank, single[at].1, single[at].2..single[at].2 + 1)));
    }
    runs.sort_by_key(|run| (run.0, run.1));
    let (mut input, mut output, mut label_keys) = (Rows::new(), Rows::new(), Vec::new());
    let mut last = None;
    for (key, rank, chunk, rows) in runs {
        if last != Some((key, rank)) {
            last = Some((key, rank));
            label_keys.push(key);
            input.starts.push(input.src.len());
            output.starts.push(output.src.len());
        }
        let side = if chunk < retire.ins.len() { &mut input } else { &mut output };
        side.src.extend(rows.clone().map(|row| (chunk, row)));
        side.times.push_range(chunks[chunk].times(), rows.start, rows.end);
        side.diffs.extend_from_slice(&chunks[chunk].diffs()[rows]);
    }
    input.starts.push(input.src.len());
    output.starts.push(output.src.len());
    (input, output, label_keys)
}

impl<T: ColTime + Ord> ReduceTactic<T, CBatch<T>, CBatch<T>> for CorgiReduceTactic<T> {
    fn retire(
        &mut self,
        source_batches: Vec<CBatch<T>>,
        output_batches: Vec<CBatch<T>>,
        input_batches: Vec<CBatch<T>>,
        lower: &Antichain<T>,
        upper: &Antichain<T>,
        held: &Antichain<T>,
    ) -> (Option<Span<T, CBatch<T>>>, Antichain<T>) {
        // The recipe's frame: nothing held in the interval, nothing to do; otherwise take what is
        // due, and afterwards carry what was pended and report the frontier of what is carried.
        if held.elements().iter().all(|time| upper.less_equal(time)) { return (None, held.clone()); }
        let due = self.pending.activate(upper.borrow());
        if due.rows.is_empty() && input_batches.is_empty() { return (None, self.pending.frontier()); }
        let owed: Vec<(i64, &T)> = due.rows.iter().map(|&(key, time)| (key, &due.times[time])).collect();
        let mut pend = Vec::new();

        let novel = chunks_of(&input_batches);
        let mut ins = chunks_of(&source_batches);
        let prior = ins.len();
        ins.extend(novel.iter().copied());
        let outs = chunks_of(&output_batches);
        let whole: Vec<CValue> = ins.iter().map(|chunk| chunk.vals().clone()).collect();
        let read: Vec<CValue> = ins.iter().map(|chunk| self.reads.value.project(chunk.vals().clone()).expect("a chunk's values have the reduce's value shape")).collect();
        let (sort_cols, read_cols) = match (self.project_values, &self.reads.value) {
            (_, Demand::All) => (whole, None),
            (true, _) => (read, None),
            (false, _) => (whole, Some(read)),
        };
        let key_cols = ins.iter().chain(&outs).map(|chunk| chunk.keys().clone()).collect();
        // An import's history is read as of `since`; past it, stored times read as they are.
        let since = Antichain::from_elem(self.since.clone());
        let as_of = !lower.elements().iter().all(|time| self.since.less_equal(time));
        let bounds: Vec<Vec<u64>> = upper.elements().iter().map(|time| time.coordinates().collect()).collect();
        let floor: Vec<u64> = if as_of { self.since.coordinates().collect() } else { Vec::new() };
        let width = ins.iter().chain(&outs).map(|chunk| chunk.times().width())
            .chain(bounds.iter().map(Vec::len)).chain(owed.iter().map(|o| o.1.coordinates().count())).chain([floor.len(), 1]).max().unwrap_or(1);
        let retire = Retire { ins, prior, outs, key_cols, sort_cols, read_cols, upper: bounds, floor, width };

        let mut changed: Vec<i64> = owed.iter().map(|o| o.0).collect();
        changed.dedup();
        let keys = retire_keys(&novel, &changed);
        let (in_found, out_found) = (search(&retire.ins, &keys), search(&retire.outs, &keys));
        let mut rows_held = vec![0; keys.len()];
        for (key, rows) in in_found.iter().flatten() { rows_held[*key] += rows.len(); }

        // The pool of output values: the output chunks' own, then what each wave's lambda returns.
        let mut pool: Vec<CValue> = retire.outs.iter().map(|chunk| chunk.vals().clone()).collect();
        let mut shipped = Shipped { keys: Vec::new(), vals: Vec::new(), times: ColTimes::default(), diffs: Vec::new() };
        let mut start = 0;
        while start < keys.len() {
            // The next keys, until they hold the budget of input rows. A key is never split.
            let (mut end, mut held) = (start, 0);
            while end < keys.len() && (held < self.budget || rows_held[end] == 0) {
                held += rows_held[end];
                end += 1;
            }
            let window = start..end;
            let colliding = collisions(&retire, &in_found, &out_found, &window);
            // The one-time keys are evaluated out of the chunks.
            let one_time = self.one_time(&retire, &keys[window.clone()], &window, &in_found, &out_found, &owed, &colliding);
            self.complete(&retire, &keys[window.clone()], &one_time, &mut pool, &mut shipped, &mut pend);
            // The rest have their rows collected, and are planned.
            if one_time.is.contains(&false) {
                let (mut input, output, label_keys) = window_rows(&retire, &in_found, &out_found, window, &one_time.is, &colliding);
                if as_of { input.times.advance_by(since.borrow(), input.times.len()); }
                let idents: Vec<i64> = label_keys.iter().map(|&key| keys[start + key]).collect();
                let plan = self.plan(&retire, &idents, &input, &output, &owed, &mut pend);
                self.evaluate(&retire, &input, &output, &plan, &mut pool, &mut shipped);
                if !plan.replay.is_empty() { self.replay(&retire, &idents, &input, &output, &plan, &owed, upper, &mut pool, &mut shipped, &mut pend); }
            }
            start = end;
        }

        self.pending.insert(pend);
        // A one-time key's output is shipped beside its retractions, so the rows may net to nothing.
        let batch = (!shipped.diffs.is_empty()).then(|| {
            let keys = gather_refs(&retire.key_cols, shipped.keys.into_iter());
            columns_to_batch(keys, gather_refs(&pool, shipped.vals.into_iter()), shipped.times, shipped.diffs)
        }).filter(|batch| !batch.chunks.is_empty()).map(Rc::new);
        let description = Description::new(lower.clone(), upper.clone(), Antichain::from_elem(T::minimum()));
        (Some(Span::new(description, batch)), self.pending.frontier())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;
    use timely::progress::Timestamp;
    use differential_dataflow::operators::int_proxy::reduce::ProxyReduceTactic;
    use differential_dataflow::operators::int_proxy::BackendFrontier;
    use crate::ir::Time;
    use crate::parse::Reducer as Sugar;
    use crate::runtime::chunk::present_key;
    use crate::runtime::feed::print;

    type Row = (u64, (u64, u64), Time, Diff);

    fn ints(xs: impl Iterator<Item = u64>) -> CValue { CValue::i64(xs.map(|x| x as i64).collect()) }

    /// Random rows over few keys and values, at times `(outer, a, b)` with `outer < 3` and `a, b < side`.
    fn random_rows(seed: u64, count: usize, keys: u64, side: u64) -> Vec<Row> {
        let mut state = seed;
        let mut next = |n: u64| {
            state = state.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            (state >> 33) % n
        };
        (0..count).map(|_| (next(keys), (next(3), next(3)), Time::new([next(3), next(side), next(side)].into_iter().collect()), [1, -1, 2][next(3) as usize])).collect()
    }

    /// One batch of the rows, with keys `(k, 7k)` identified by their hash, or forged to `k % 2`.
    fn batch(rows: &[&Row], forged: bool) -> Option<CBatch<Time>> {
        if rows.is_empty() { return None; }
        let pairs = |pair: fn(&Row) -> (u64, u64)| CValue::Prod(vec![ints(rows.iter().map(|r| pair(r).0)), ints(rows.iter().map(|r| pair(r).1))]);
        let keys = pairs(|r| (r.0, r.0 * 7));
        let keys = if forged { CValue::Prod(vec![ints(rows.iter().map(|r| r.0 % 2)), keys]) } else { present_key(keys) };
        let chunk = CorgiChunk::from_columns(keys, pairs(|r| r.1), rows.iter().map(|r| r.2.clone()).collect(), rows.iter().map(|r| r.3).collect());
        Some(Rc::new(ChunkBatch::new(vec![chunk])))
    }

    /// The direct tactic and the proxy tactic produce the same output, retire by retire: over
    /// three retires of rows at many incomparable times, for labels with few times and with many,
    /// for each reducer, and for real keys that share an identifier.
    #[test]
    fn agrees_with_the_proxy_tactic() {
        let shape = Shape::Prod(vec![Shape::Int, Shape::Int]);
        let lambda = crate::ir::Lambda::new("let (_, vals) = input in \
            ((((0, vals) fold ((acc, ((a, _), d)) -> (acc, (a, d) mul) add)), 1) enlist, ((vals len), -2) enlist) append".into(), &corgi::Scope::default());
        let sugars = [Sugar::Count, Sugar::Distinct, Sugar::Min, Sugar::Collect].map(|sugar| (Reducer::Expr(sugar.lambda()), sugar.limit()));
        let mut replayed = false;
        for (reducer, limit) in sugars.into_iter().chain([(Reducer::Expr(lambda), None)]) {
            for (count, keys, side) in [(300, 5, 3), (120, 40, 2), (200, 6, 1)] {
                let rows = random_rows(0x51ED_270B_2A4F_3C11 ^ count as u64, count, keys, side);
                // `late`: the input is read as of outer time 1, as an import is, and the first retire
                // takes the rows of outer times 0 and 1 together.
                for (forged, late) in [(false, false), (true, false), (false, true), (true, true)] {
                    let since = if late { crate::server::host_time(1) } else { Time::minimum() };
                    let run = |direct: bool| {
                        let mut tactic: Box<dyn ReduceTactic<Time, CBatch<Time>, CBatch<Time>>> = if direct {
                            Box::new(CorgiReduceTactic::new(reducer.clone(), limit, (shape.clone(), shape.clone()), since.clone()))
                        } else {
                            let backend = CorgiReduceBackend::<Time>::new(reducer.clone(), limit, (shape.clone(), shape.clone()));
                            Box::new(ProxyReduceTactic::new(BackendFrontier::new(backend, Antichain::from_elem(since.clone()))))
                        };
                        let (mut source, mut output, mut netted) = (Vec::new(), Vec::new(), Vec::new());
                        let mut held = Antichain::from_elem(Time::minimum());
                        let mut lower = held.clone();
                        for outer in (late as u64)..3u64 {
                            let upper = if outer == 2 { Antichain::new() } else { Antichain::from_elem(crate::server::host_time(outer + 1)) };
                            let novel: Vec<&Row> = rows.iter().filter(|r| r.2.iter().next().copied().unwrap_or(0).max(late as u64) == outer).collect();
                            let input: Vec<CBatch<Time>> = batch(&novel, forged).into_iter().collect();
                            let (span, frontier) = tactic.retire(source.clone(), output.clone(), input.clone(), &lower, &upper, &held);
                            let mut shipped = BTreeMap::new();
                            for batch in span.and_then(|span| span.inner).iter() {
                                for chunk in batch.chunks.iter() {
                                    let keys = recover_key(chunk.keys());
                                    for i in 0..chunk.diffs().len() {
                                        *shipped.entry((print(&keys, i), print(chunk.vals(), i), chunk.times().get(i))).or_insert(0) += chunk.diffs()[i];
                                    }
                                }
                                output.push(batch.clone());
                            }
                            shipped.retain(|_, diff| *diff != 0);
                            netted.push((shipped, frontier.clone()));
                            source.extend(input);
                            // Hold what the tactic asks, and what the next input needs.
                            held = frontier;
                            held.insert(crate::server::host_time(outer + 1));
                            lower = upper;
                        }
                        netted
                    };
                    let (direct, proxy) = (run(true), run(false));
                    assert!(!proxy[0].0.is_empty());
                    // Read late, no output is at a time before `since`.
                    assert!(!late || proxy.iter().all(|(shipped, _)| shipped.keys().all(|(_, _, time)| timely::PartialOrder::less_equal(&since, time))));
                    assert_eq!(direct, proxy, "{reducer:?}, rows={count}, forged={forged}, late={late}");
                }
                // Some labels here have more times than are rescanned.
                let mut times = BTreeMap::<u64, std::collections::BTreeSet<&Time>>::new();
                for row in rows.iter().filter(|r| r.2.iter().next().copied().unwrap_or(0) == 0) { times.entry(row.0).or_default().insert(&row.2); }
                replayed |= times.values().any(|times| times.len() > REPLAY);
            }
        }
        assert!(replayed);
    }
}
