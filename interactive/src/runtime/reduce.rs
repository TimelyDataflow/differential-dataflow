//! The corgi reduce: DD's [`ReduceTactic`], over corgi chunks.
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
//! No step needs a time as a value of its own, apart from the calls to `pending` and the replay.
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
//!      repeat through step 6 for disjoint ranges of identifiers, in order
//!      keys = the keys of the novel rows and of owed within this range
//!      find each key's rows in each batch        -- as row ranges; nothing is copied
//!      if the input is read as of `since`: an input row's time reads as (stored ∨ since)
//!        (skipped when `since` is at or before all of lower, as it then changes no time read here)
//!
//!   2. KINDS: per key
//!      seeds(key) = its owed times and its novel rows' times, as stored, before any netting
//!      a. one seed, not beyond, and every other row r has time(r) <= seed or beyond(time(r) ∨ seed):
//!           the key is evaluated once, at its seed
//!           later rows = those with beyond(time(r) ∨ seed), each carrying time(r) ∨ seed
//!      b. any other key is replayed, in step 5
//!
//!   3. EVALUATE the keys of kind (a), all together, each at its seed, called `at`
//!      a. take each input row r of the key with time(r) <= at
//!         [call: sort by (key, value)], sum the indexed diffs of equal values, drop zeros
//!         a key that one novel chunk holds already has its list
//!         unit values with no later rows use the key boundaries as sum segments
//!      b. [call: lambda] over the keys' lists
//!         wanted(key) = its rows, (value, diff)
//!      c. ship wanted(key) at time `at`, and the key's output rows with time <= at, negated;
//!           the seal nets them
//!
//!   4. PENDS of kind (a), by value, so that cancelling rows pend nothing
//!      [call: sort by (key, value)] the later rows, input and output alike
//!      sum diffs per (key, value, time ∨ seed); pend (time ∨ seed, key) for each nonzero sum
//!
//!   5. REPLAY the keys of kind (b), each through DD's [`Sweep`], a round at a time
//!      [call: sort by (key, value)] the keys' input rows: a value's name is its rank
//!      [call: hash, equal rows] the keys' output rows: equal values share a name
//!      [call: sum segments] compact input by (label, name, advanced time), preserving raw seeds
//!      each round steps the live sweeps to their next crossings
//!        [call: sum segments] compact the advanced input buffers, then close each crossing
//!        [call: sum segments] combine visible rows by (label, name), then apply the limit
//!        [call: lambda] over each key's input as of its time
//!        [call: hash, equal rows] name the values returned
//!        ship what the key wants, less what it has, at its time; and tell its sweep
//!      the sweep pends the times it reaches that are beyond
//!
//!   6. SEAL
//!      [call: sort by (key, value, time)], sum diffs and drop zeros per range
//!      after the last range, finish packing one batch and insert all pends
//!      return (batch, pending.frontier())
//! ```
//!
//! # What must hold
//!
//! * Seeds are taken before netting. A novel row that cancels against the history still seeds.
//! * A pended time is not expanded in this retire. The retire that admits it finds its joins.
//! * What a replayed key has at a time counts this retire's own earlier changes, not only the
//!   stored output.
//! * The frontier returned is `pending`'s. A pend left out loses work; a pend too many holds a
//!   capability until its retire.
//!
//! # The two kinds
//!
//! * Kind (a) is on the time columns where the batches store them: it builds no time value, and
//!   copies no row. It is exact: step 4 drops a pend whose rows cancel.
//! * Kind (b) goes through its times in order once, keeping a running sum per value and
//!   compacting as it goes. That is [`Sweep`], which is exact, and is the reference: see the
//!   recipe in DD's `int_proxy::reduce`. This is the one place that builds time values: the
//!   sweep takes them. Each input edit indexes the loaded or compacted diff column.
//! * The rounds go in sequence because each time's changes depend on the changes before it.
//!
//! An earlier version had a third path, for a key with two to four times: the times closed under
//! joins, on coordinates, with no sweep. It was two to three and a half times faster on such
//! keys, and was removed to leave two paths. Making the sweep cheap for a key with few times
//! is the follow-up.
//!
//! # Known limits
//!
//! * A replayed key is evaluated at each time its sweep stops at, and each evaluation reads the
//!   key's accumulated rows. A key with `H` rows at `H` times that stay apart costs in proportion
//!   to `H * H`, though few of those times change the output. DD's proxy tactic costs the same,
//!   as both use [`Sweep`].
//! * Within a window, a round makes one lambda call for all replayed keys.
//! * A boundary in one batch can cause a chunk in another to be reopened.
//!   Novel input stays pinned while we work through its prior input and output ranges.

use std::ops::Range;
use std::rc::Rc;

use timely::PartialOrder;
use timely::progress::{Antichain, Timestamp};

use differential_dataflow::consolidation::consolidate;
use differential_dataflow::lattice::Lattice;
use differential_dataflow::operators::int_proxy::pending::Pending;
use differential_dataflow::operators::int_proxy::reduce::Sweep;
use differential_dataflow::operators::reduce::ReduceTactic;
use differential_dataflow::trace::chunk::{ChunkBatch, ChunkBatchBuilder};
use differential_dataflow::trace::{Builder, Description, Span};

use corgi::{Root, Demand, Graph, NumOp, Shape, Handle, Heap};

use crate::ir::{Diff, Reducer, Time};
use crate::lambda::compile_reduce;
use crate::runtime::chunk::{colliding_keys, sort_consolidate, CorgiChunk, Pinned};
use crate::runtime::search::matching_ranges;
use crate::runtime::times;
use super::diffs::Segments;

type CBatch = Rc<ChunkBatch<CorgiChunk>>;

/// A `(column, row)`. Unzip a batch of these references into source tags and row offsets for gather.
type At = (usize, usize);

/// Where each of a list of chunks holds some ascending keys: per chunk, the `(key index, rows)` of
/// each key it holds, in key order.
pub(super) type Matches = Vec<Vec<(usize, Range<usize>)>>;

/// What a reduce's lambda reads of its input `(key, vals)`, `vals` a list of `(val, diff)`, as
/// Corgi's demand analysis finds it. Each key's list keeps its length and order whatever is read.
struct Reads {
    /// Whether the key is read at all. A key read only in part is gathered whole.
    key: bool,
    /// The demand on each value: the value columns are projected by it before they are gathered.
    value: Demand,
    /// The demand on the input once its values are gathered so, which projects it to the shape
    /// the narrowed graph takes.
    argument: Demand,
    /// That shape, `(key, vals)` projected by the lambda's demand.
    shape: Shape,
}

impl Reads {
    /// `demand` is the lambda's demand on `input`, its `(key, vals)` shape.
    fn new(demand: Demand, input: &Shape) -> Self {
        let shape = demand.projected_shape(input).expect("a demand on the reduce's input");
        let Demand::Prod(parts) = &demand else {
            let read = demand != Demand::None;
            let value = if read { Demand::All } else { Demand::None };
            return Reads { key: read, value, argument: demand, shape };
        };
        // The values are projected by their demand before they are gathered, so the argument then
        // takes them whole (or not at all), with whatever it reads of the diffs.
        let (value, list) = match &parts[1] {
            Demand::List(element) => match &**element {
                Demand::Prod(pair) => {
                    let gathered = if pair[0] == Demand::None { Demand::None } else { Demand::All };
                    (pair[0].clone(), Demand::List(Box::new(Demand::Prod(vec![gathered, pair[1].clone()]))))
                }
                other => (other.clone(), parts[1].clone()),
            },
            other => (other.clone(), other.clone()),
        };
        Reads { key: parts[0] != Demand::None, value, argument: Demand::Prod(vec![parts[0].clone(), list]), shape }
    }
}

/// Where `chunks` hold the ascending `keys`.
///
/// Both the keys and stored identifier lane are sorted; [`matching_ranges`] chooses between
/// merging them and searching the keys in lockstep.
fn search(chunks: &[&Pinned], keys: &[i64]) -> Matches {
    let mut scratch = Vec::new();
    chunks.iter().map(|chunk| {
        let mut found = Vec::new();
        if chunk.times().is_empty() { return found; }
        matching_ranges(keys, chunk.ids(), &mut scratch, &mut found);
        found
    }).collect()
}

/// A reduce over corgi chunks.
pub(crate) struct CorgiReduceTactic {
    /// The reducer's graph, narrowed to what it reads.
    graph: Graph<NumOp>,
    /// What the graph reads of its input.
    reads: Reads,
    /// The reducer is invariant under consolidation of equal projected values.
    project_values: bool,
    /// How many of each key's first values the graph is handed, if not all.
    limit: Option<usize>,
    diff_shape: Shape,
    /// The input is read as of this time.
    since: Time,
    /// The times carried between retires, by key identifier.
    pending: Pending<Time, i64>,
    /// The lanes in a time of the reduce's scope.
    width: usize,
    /// Input rows per window.
    budget: usize,
}

/// One side's rows for a window, grouped by label.
struct Rows {
    /// Each row's chunk and row in it.
    src: Vec<At>,
    /// Each row's time as read.
    times: Vec<Time>,
    /// Label `l` holds rows `starts[l]..starts[l + 1]`.
    starts: Vec<usize>,
}

impl Rows {
    fn new() -> Self { Rows { src: Vec::new(), times: Vec::new(), starts: Vec::new() } }
    fn of(&self, label: usize) -> Range<usize> { self.starts[label]..self.starts[label + 1] }
}

/// Output updates for one identifier range, with keys and values stored as row references.
/// Times are a lane at a time.
struct Shipped { keys: Vec<At>, vals: Vec<At>, times: Vec<Vec<i64>>, diffs: Vec<Diff> }

/// Pinned inputs, prior outputs and time bounds for one identifier range.
struct Retire<'a> {
    /// Input chunks, prior then novel; `ins[prior..]` are novel.
    ins: Vec<&'a Pinned>,
    prior: usize,
    outs: Vec<&'a Pinned>,
    /// The input then output chunks' key columns.
    key_cols: Vec<Handle>,
    input_diffs: Vec<Handle>,
    output_diffs: Vec<Handle>,
    input_times: Vec<Handle>,
    output_times: Vec<Handle>,
    /// The input chunks' values, as consolidated: whole, or projected when that is sound.
    sort_cols: Vec<Handle>,
    /// The input chunks' values as the lambda reads them, where that differs from `sort_cols`.
    read_cols: Option<Vec<Handle>>,
    /// The retire's upper bound, each element as coordinates.
    upper: Vec<Vec<i64>>,
    /// The time an input row is read as of, as coordinates; empty when rows read as stored.
    floor: Vec<i64>,
    /// The lanes in a time.
    width: usize,
}

impl Retire<'_> {
    /// The chunk a row's `(column, row)` names: the input chunks, then the output chunks.
    fn chunk(&self, column: usize) -> &Pinned {
        if column < self.ins.len() { self.ins[column] } else { self.outs[column - self.ins.len()] }
    }
    /// The times of some rows as they are read. The rows are all of the input or all of the output,
    /// whose first column is `base`.
    fn times(&self, h: &mut Heap, rows: &[At], base: usize) -> Handle {
        // There may be no output yet, and so no column to infer a shape from.
        if rows.is_empty() { return times::constant(h, &[], self.width, 0); }
        // Output columns also start at zero when no input chunks remain.
        let input = base < self.ins.len();
        let columns = if input { &self.input_times } else { &self.output_times };
        let (tags, offsets): (Vec<_>, Vec<_>) = rows.iter().map(|at| (at.0 - base, at.1)).unzip();
        let times = h.gather(&columns.iter().collect::<Vec<_>>(), &tags, &offsets);
        if input { times::as_of(h, times, &self.floor) } else { times }
    }
    /// Whether the time with coordinates `time(j)` is at or beyond the upper bound.
    fn beyond(&self, time: impl Fn(usize) -> i64) -> bool {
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
    /// For a row at or before its key's time, `BEFORE`. For any other, where `joins` holds the
    /// join of its time with its key's: `width` coordinates from that multiple of `width`.
    later: Vec<u32>,
    joins: Vec<i64>,
}

/// Marks a row at or before its key's time.
const BEFORE: u32 = u32::MAX;

/// The window's one-time keys.
struct OneTime {
    is: Vec<bool>,
    /// Each key's time, as `retire.width` coordinates.
    times: Vec<i64>,
    input: Held,
    output: Held,
}

impl Held {
    /// The rows that chunks hold for the window's candidates, those `is` marks; chunk `c` of
    /// `found` is column `base + c`.
    ///
    /// Each row of a chunk before `novel` is tested against its key's time, in `times`. A row that
    /// is neither at or before that time, nor joins with it to a time at or beyond the upper bound,
    /// ends its key's candidacy. Later chunks hold novel rows, which are at their key's time.
    fn new(h: &mut Heap, retire: &Retire, found: &Matches, base: usize, novel: usize, window: &Range<usize>, is: &mut [bool], times: &[i64]) -> Self {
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
        let (mut at, mut later, mut joins) = (vec![(0, 0); total], vec![BEFORE; total], Vec::new());
        for (chunk, found) in found.iter().enumerate() {
            for (key, rows) in part(found, window) {
                let k = key - window.start;
                if !read[k] { continue; }
                for (to, row) in at[next[k]..].iter_mut().zip(rows.clone()) { *to = (base + chunk, row); }
                next[k] += rows.len();
            }
        }
        // Every row read is gathered, though a candidacy that ends skips the rest of its key's.
        let lanes = retire.times(h, &at, base);
        let lanes = times::ints(h, lanes);
        for k in 0..window.len() {
            let time = &times[k * w..][..w];
            for row in starts[k]..starts[k + 1] {
                if !is[k] { break; }
                if at[row].0 - base >= novel { continue; }
                // At width zero all times are equal, so no row reaches the division below.
                if lanes.iter().zip(time).all(|(lane, x)| lane[row] <= *x) { continue; }
                later[row] = (joins.len() / w) as u32;
                joins.extend(lanes.iter().zip(time).map(|(lane, x)| lane[row].max(*x)));
                if !retire.beyond(|j| joins[joins.len() - w + j]) { is[k] = false; }
            }
        }
        Held { starts, at, later, joins }
    }
}

/// Which of the window's identifiers hold several real keys; empty when none can.
fn collisions(retire: &Retire, in_found: &Matches, out_found: &Matches, window: &Range<usize>) -> Vec<bool> {
    let chunks = || retire.ins.iter().chain(&retire.outs);
    if !chunks().any(|chunk| chunk.ids_are_hashes()) { return Vec::new(); }
    let columns: Vec<&Root> = chunks().map(|chunk| chunk.keys()).collect();
    let runs = in_found.iter().chain(out_found).enumerate()
        .flat_map(|(chunk, found)| part(found, window).iter().map(move |(key, rows)| (*key - window.start, chunk, rows.start, rows.end)));
    let colliding = colliding_keys(window.len(), &columns, runs);
    if colliding.contains(&true) { colliding } else { Vec::new() }
}

impl CorgiReduceTactic {
    /// A reduce of input of these key and value shapes, read as of `since`, with times of `width`
    /// lanes. The reducer compiles here; a type error is a panic with corgi's message, which
    /// install's type check keeps from being reached.
    pub(crate) fn new(reducer: Reducer, limit: Option<usize>, (kshape, vshape): (Shape, Shape), diff_shape: Shape, since: Time, width: usize) -> Self {
        let Reducer::Expr(lambda) = reducer;
        let compiled = compile_reduce(&lambda, &kshape, &vshape, &diff_shape)
            .unwrap_or_else(|e| panic!("reduce: type error at shapes ({kshape}, {vshape}): {e}"));
        // The graph rebuilt to read only what it reads, and the demand saying what that is.
        let input = Shape::Prod(vec![kshape, Shape::List(Box::new(Shape::Prod(vec![vshape, diff_shape.clone()])))]);
        // A limit observes whole-value order and entry boundaries. Demand alone does not prove
        // that merging those entries is valid; the sum analysis also checks disappearing groups.
        let project_values = limit.is_none() && crate::passes::reduce_demand::projection(&compiled).is_some();
        let narrowed = corgi::narrow(compiled, &Demand::All)
            .unwrap_or_else(|e| panic!("reduce: narrowing a compiled graph at {input}: {e}"));
        CorgiReduceTactic { diff_shape, graph: narrowed.graph, reads: Reads::new(narrowed.input, &input), project_values, limit, since, pending: Pending::default(), width, budget: 1 << 20 }
    }

    /// The window's one-time keys, with their rows.
    ///
    /// A key is one-time when its owed times and its novel rows' times are one time `t`, not at or
    /// beyond the upper bound, and each of its other rows is at or before `t` or joins with `t` to
    /// a time at or beyond the bound. It is then evaluated once, at `t`. An identifier that holds
    /// several real keys is not treated as one-time.
    ///
    /// Reads time lanes directly or by gathering. Streams visible output runs when possible.
    #[allow(clippy::too_many_arguments)]
    fn one_time(&self, h: &mut Heap, retire: &Retire, idents: &[i64], window: &Range<usize>, in_found: &Matches, out_found: &Matches, owed: &[(i64, &Time)], colliding: &[bool], shipped: &mut Shipped) -> OneTime {
        let w = retire.width;
        // Per key: no seed yet, one seed, or more.
        #[derive(Clone, Copy, PartialEq)]
        enum Seeds { None, One, Many }
        let mut seeds = vec![Seeds::None; idents.len()];
        let mut times = vec![0; idents.len() * w];
        let mut seed = |k: usize, coordinate: &dyn Fn(usize) -> i64| {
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
                coords.extend(time.iter().copied().map(i64::from));
                seed(k, &|j| coords.get(j).copied().unwrap_or(0));
            }
        }
        // The novel rows' times.
        let (mut novel, mut keys) = (Vec::new(), Vec::new());
        for chunk in retire.prior..retire.ins.len() {
            for (key, rows) in part(&in_found[chunk], window) {
                keys.extend(std::iter::repeat_n(key - window.start, rows.len()));
                novel.extend(rows.clone().map(|row| (chunk, row)));
            }
        }
        let lanes = retire.times(h, &novel, 0);
        let lanes = times::ints(h, lanes);
        for (row, k) in keys.into_iter().enumerate() { seed(k, &|j| lanes[j][row]); }
        let mut is: Vec<bool> = (0..idents.len()).map(|k| {
            seeds[k] == Seeds::One && !colliding.get(k).copied().unwrap_or(false) && !retire.beyond(|j| times[k * w + j])
        }).collect();
        let input = Held::new(h, retire, in_found, 0, retire.prior, window, &mut is, &times);
        // Within an output chunk, rows already agree on the key and run by value.
        // If all matched output is visible we can stream the retractions directly.
        let output = if shipped.retract_runs(retire, out_found, window, &is, &times) {
            Held { starts: vec![0; window.len() + 1], at: Vec::new(), later: Vec::new(), joins: Vec::new() }
        } else {
            Held::new(h, retire, out_found, retire.ins.len(), usize::MAX, window, &mut is, &times)
        };
        OneTime { is, times, input, output }
    }

    /// Evaluate the window's one-time keys, each at its time, out of the chunks: one lambda call
    /// for all of them, their output at or before their times retracted, and the joins of their
    /// later rows with their times sent to `pend`.
    ///
    /// What the lambda returns is shipped beside the retractions; sealing the batch nets the two.
    fn complete(&self, h: &mut Heap, retire: &Retire, idents: &[i64], keys: &OneTime, pool: &mut Vec<Handle>, shipped: &mut Shipped, pend: &mut Vec<(Time, i64)>) {
        let w = retire.width;
        let OneTime { is, times, input, output } = keys;
        let time = |k: usize| &times[k * w..][..w];
        let limit = self.limit.unwrap_or(usize::MAX);
        // The lambda's lists: values where the chunks hold them, their diffs, and per list its
        // key, its end, and a row holding the key.
        let (mut vals, mut blocks) = (Vec::<At>::new(), Vec::<(usize, usize, At)>::new());
        // Rows to net by value, with their keys. The times they carry, each after its key.
        let (mut rows, mut carried) = (Vec::new(), Vec::new());
        let (mut segment_keys, mut ends) = (Vec::new(), Vec::new());
        for k in (0..idents.len()).filter(|k| is[*k]) {
            let block = input.starts[k]..input.starts[k + 1];
            let Some(&first) = input.at.get(block.start).filter(|_| !block.is_empty()) else { continue };
            // One novel chunk holds the key: its rows are at the key's time, and a chunk holds a
            // value once at a time, so they are the key's values, in order and netted.
            if first.0 >= retire.prior && retire.floor.is_empty() && input.at[block.clone()].iter().all(|at| at.0 == first.0) {
                let block = block.start..block.end.min(block.start.saturating_add(limit));
                vals.extend_from_slice(&input.at[block.clone()]);
                blocks.push((k, vals.len(), first));
            } else {
                rows.extend(block);
                segment_keys.push(k);
                ends.push(rows.len() as i64);
            }
        }
        let (mut open, mut start) = (usize::MAX, 0);
        // Direct rows share their value locations. The remaining rows index a single sum column.
        let direct = vals.len();
        let mut selected = Vec::new();
        let netted = net(h, retire, input, &rows, &segment_keys, &ends, &retire.sort_cols, &retire.input_diffs, 0, &mut carried, |k, at, offset| {
            if open != k {
                (open, start) = (k, vals.len());
                blocks.push((k, start, at));
            }
            if vals.len() - start < limit {
                vals.push(at);
                selected.push(offset);
                blocks.last_mut().unwrap().1 = vals.len();
            }
        });
        // The output at or before each key's time is retracted at that time; the rest is netted
        // for the times it carries.
        rows.clear();
        segment_keys.clear();
        ends.clear();
        let columns: Vec<_> = retire.outs.iter().map(|c| c.diff_reader()).collect();
        super::diffs::with_diffs!(&columns, |read| {
            for k in (0..idents.len()).filter(|k| is[*k]) {
                let start = rows.len();
                for row in output.starts[k]..output.starts[k + 1] {
                    let at = output.at[row];
                    if output.later[row] == BEFORE {
                        shipped.push(at, (at.0 - retire.ins.len(), at.1), time(k), read(at.0 - retire.ins.len(), at.1).wrapping_neg());
                    } else {
                        rows.push(row);
                    }
                }
                if rows.len() != start {
                    segment_keys.push(k);
                    ends.push(rows.len() as i64);
                }
            }
        });
        let later = net(h, retire, output, &rows, &segment_keys, &ends, &pool[..retire.outs.len()], &retire.output_diffs, retire.ins.len(), &mut carried, |_, _, _| unreachable!("the rows are not at or before their key's time"));
        if let Some(later) = later { h.release(later); }
        // Each key pends a time once, however many of its values carry it.
        let mut carried: Vec<&[i64]> = carried.chunks(w + 1).collect();
        carried.sort_unstable();
        carried.dedup();
        pend.extend(carried.into_iter().map(|entry| (times::from_coordinates(entry[1..].iter().copied()), idents[entry[0] as usize])));
        if blocks.is_empty() {
            if let Some(sums) = netted { h.release(sums); }
            return;
        }
        // The sums are visited once in order. A limit or pending row may leave gaps.
        let diffs = match netted {
            Some(sums) if direct == 0 && selected.len() == h.rows(&sums) => sums,
            Some(sums) if direct == 0 => {
                let part = h.gather_rows(&sums, &selected);
                h.release(sums);
                part
            }
            None if retire.input_diffs.len() == 1 && direct == h.rows(&retire.input_diffs[0])
                && vals.iter().enumerate().all(|(i, at)| at.1 == i) => h.share(&retire.input_diffs[0]),
            other => {
                let sources: Vec<_> = retire.input_diffs.iter().chain(&other).collect();
                let (tags, offsets): (Vec<_>, Vec<_>) = vals[..direct].iter().copied()
                    .chain(selected.into_iter().map(|row| (retire.input_diffs.len(), row))).unzip();
                let result = h.gather(&sources, &tags, &offsets);
                if let Some(sums) = other { h.release(sums); }
                result
            }
        };
        let (out_vals, out_diffs, blocks) = self.apply(h, retire, vals.into_iter(), diffs, blocks);
        let (column, mut row) = (pool.len(), 0);
        pool.push(out_vals);
        for (k, end, key) in blocks {
            for row in row..end { shipped.push(key, (column, row), time(k), out_diffs[row]); }
            row = end;
        }
    }

    /// The lambda over lists of input values: each value where the input chunks hold it, with its
    /// diff, and per list its end and the row holding its key. Returns the output values, their
    /// diffs, and the lists with their ends among the output.
    fn apply(&self, h: &mut Heap, retire: &Retire, vals: impl ExactSizeIterator<Item = At>, diffs: Handle, mut blocks: Vec<(usize, usize, At)>) -> (Handle, Vec<Diff>, Vec<(usize, usize, At)>) {
        let vals = match self.reads.value {
            Demand::None => h.unit(vals.len()),
            _ => {
                let columns = retire.read_cols.as_ref().unwrap_or(&retire.sort_cols);
                let (tags, offsets): (Vec<_>, Vec<_>) = vals.unzip();
                h.gather(&columns.iter().collect::<Vec<_>>(), &tags, &offsets)
            }
        };
        let keys = if self.reads.key {
            let (tags, offsets): (Vec<_>, Vec<_>) = blocks.iter().map(|block| block.2).unzip();
            let key = h.gather(&retire.key_cols.iter().collect::<Vec<_>>(), &tags, &offsets);
            if retire.chunk(tags[0]).ids_are_hashes() {
                let (hashes, keys) = h.unpair(key);
                h.release(hashes);
                keys
            } else { key }
        } else { h.unit(blocks.len()) };
        let pairs = h.prod([vals, diffs]);
        let lists = h.list_from_ends(blocks.iter().map(|block| block.1).collect(), pairs).unwrap();
        let input = h.prod([keys, lists]);
        let argument = h.project(&self.reads.argument, input).expect("the reduce's input has the shape its demand is on");
        let shape = h.logical_shape(&argument);
        assert!(shape == self.reads.shape, "reduce: input read as {shape} reached an operator narrowed to {}", self.reads.shape);
        let output = h.eval(&self.graph, argument).unwrap();
        let (bounds, elems) = h.split_list(output);
        let (out_vals, diffs) = h.unpair(elems);
        let out_diffs = h.ints(&diffs).into_owned();
        h.release(diffs);
        for (block, end) in blocks.iter_mut().zip(bounds.ends()) { block.1 = end; }
        (out_vals, out_diffs, blocks)
    }

    /// Evaluate a window's labels, each through a [`Sweep`], a round at a time: every label's
    /// next time at once.
    fn replay(&self, h: &mut Heap, retire: &Retire, idents: &[i64], input: &Rows, output: &Rows, owed: &[(i64, &Time)], upper: &Antichain<Time>, pool: &mut Vec<Handle>, shipped: &mut Shipped, pend: &mut Vec<(Time, i64)>) {
        /// One label's replay.
        struct Replay {
            ident: i64,
            sweep: Sweep<Time, At, Diff, u64, u64>,
            /// Where the input chunks hold each input value, by its name: its rank among the label's.
            inputs: Vec<At>,
            /// Where the pool holds each output value, by its name; and the names by value hash.
            outputs: Vec<At>,
            named: std::collections::HashMap<u64, Vec<u64>>,
            /// A row holding the label's key.
            key: At,
            at: Option<Time>,
        }
        /// The names of some output values, each asked as a replay, the value's hash, and where
        /// the pool holds it. A value takes the name its replay has for an equal value, or a new one.
        ///
        /// Values are compared only where their hashes agree, and all at once: each round is one
        /// [call: equal rows] for each pair of pool columns. A value new to its replay is named
        /// without a comparison. A second round is needed only for values that met no name in the
        /// first and share a hash: the first of them is named, and the rest are compared with it.
        fn name_all(h: &Heap, live: &mut [Replay], pool: &[Handle], asks: &[(usize, u64, At)]) -> Vec<u64> {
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
                    let signs = h.equal_idx(&pool[group[0].0], &pool[group[0].1], &left, &right);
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
        let (perm, starts) = if input.src.is_empty() { (Vec::new(), Vec::new()) } else {
            let ends: Vec<_> = input.starts[1..].iter().map(|&end| end as i64).collect();
            let (tags, offsets): (Vec<_>, Vec<_>) = input.src.iter().copied().unzip();
            let values = h.gather(&retire.sort_cols.iter().collect::<Vec<_>>(), &tags, &offsets);
            let order = h.sort_segments(&values, &ends);
            h.release(values);
            order
        };
        let (mut live, loads): (Vec<Replay>, Vec<_>) = (0..idents.len()).map(|label| {
            let ident = idents[label];
            let lo = owed.partition_point(|o| o.0 < ident);
            let owed = owed[lo..].iter().take_while(move |o| o.0 == ident).map(|o| o.1.clone());
            let mut novel: Vec<Time> = input.of(label).filter(|&row| input.src[row].0 >= retire.prior).map(|row| input.times[row].clone()).collect();
            novel.sort();
            novel.dedup();
            // The label's rows are next in the sorted order, by value.
            let (mut inputs, mut edits) = (Vec::new(), Vec::<((u64, Time), At)>::new());
            for q in input.of(label) {
                let row = perm[q];
                if starts[q] { inputs.push(input.src[row]); }
                edits.push(((inputs.len() as u64 - 1, input.times[row].clone()), input.src[row]));
            }
            // Output values are named as they are met.
            let key = input.of(label).next().map(|row| input.src[row]).or_else(|| output.of(label).next().map(|row| output.src[row])).expect("a label has rows");
            (Replay { ident, sweep: Sweep::new(), inputs, outputs: Vec::new(), named: Default::default(), key, at: None }, (label, owed, novel, edits))
        }).unzip();
        // Output values are named as they are met: here the output rows of every label at once.
        let held: Vec<(usize, usize, At)> = loads.iter().enumerate()
            .flat_map(|(index, load)| output.of(load.0).map(move |row| (index, row, (output.src[row].0 - retire.ins.len(), output.src[row].1)))).collect();
        let hashes = if held.is_empty() { Vec::new() } else {
            let (tags, offsets): (Vec<_>, Vec<_>) = held.iter().map(|held| held.2).unzip();
            let values = h.gather(&pool.iter().collect::<Vec<_>>(), &tags, &offsets);
            let hashes = h.row_hashes(&values);
            h.release(values);
            hashes
        };
        let asks: Vec<(usize, u64, At)> = held.iter().zip(hashes).map(|(held, hash)| (held.0, hash, held.2)).collect();
        let names = name_all(h, &mut live, pool, &asks);
        let mut next = 0;
        let mut histories = Vec::new();
        let columns: Vec<_> = retire.outs.iter().map(|c| c.diff_reader()).collect();
        super::diffs::with_diffs!(&columns, |read| {
            for (index, (replay, (_, owed, novel, mut edits))) in live.iter_mut().zip(loads).enumerate() {
                let mut history = Vec::new();
                while next < held.len() && held[next].0 == index {
                    let (col, row) = output.src[held[next].1];
                    history.push((names[next], output.times[held[next].1].clone(), read(col - retire.ins.len(), row)));
                    next += 1;
                }
                history.sort_by(|a: &(u64, Time, Diff), b| (a.0, &a.1).cmp(&(b.0, &b.1)));
                if let Some(meet) = replay.sweep.begin_load(owed, novel.into_iter()) {
                    for ((_, time), _) in &mut edits { time.join_assign(meet); }
                }
                replay.sweep.load_output(history.into_iter());
                histories.push(edits);
            }
        });

        // Column 0 holds the unstepped edits for the entire replay. Column 1
        // holds only the previous crossing's survivors, replaced every wave.
        let sources: Vec<_> = retire.input_diffs.iter().collect();
        let mut segments = Segments::default();
        let loaded = compact(h, &mut segments, &sources, &mut histories.iter_mut().collect::<Vec<_>>(), 0, &self.diff_shape);
        for (replay, edits) in live.iter_mut().zip(histories) {
            replay.sweep.load_compacted_input(edits.into_iter().map(|((v, t), d)| (v, t, d)));
        }
        let mut buffered = h.empty_for(&self.diff_shape);
        let mut current = Vec::new();
        let mut entries = Vec::new();
        loop {
            for replay in &mut live {
                replay.at = replay.sweep.prepare_crossing(upper, &mut pended);
                pend.extend(pended.drain(..).map(|time| (time, replay.ident)));
            }
            live.retain(|replay| replay.at.is_some());
            if live.is_empty() { break; }
            let mut buffers: Vec<_> = live.iter_mut().map(|r| r.sweep.input_buffer()).collect();
            let sums = compact(h, &mut segments, &[&loaded, &buffered], &mut buffers, 1, &self.diff_shape);
            h.release(buffered);
            buffered = sums;

            // Visibility is a second segmentation, by (label, value). A
            // cancelled value cannot occupy one of the reducer's limit slots.
            entries.clear();
            segments.clear();
            for (index, replay) in live.iter_mut().enumerate() {
                let at = replay.at.as_ref().unwrap();
                consolidate(replay.sweep.output_buffer());
                replay.sweep.finish_crossing(at, upper, &mut pended);
                pend.extend(pended.drain(..).map(|time| (time, replay.ident)));
                for run in replay.sweep.input_buffer().chunk_by(|a, b| a.0.0 == b.0.0) {
                    let mut any = false;
                    for ((_, time), (_, row)) in run {
                        if time.less_equal(at) { segments.push((0, *row)); any = true; }
                    }
                    if any {
                        segments.seal();
                        entries.push((index, replay.inputs[run[0].0.0 as usize]));
                    }
                }
            }
            // Entries are disjoint nonempty runs, in buffer order. If
            // there are as many entries as edits, every edit is visible
            // and each value already has exactly one nonzero diff.
            let (kept, sums) = if entries.len() == h.rows(&buffered) {
                ((0..entries.len()).collect(), h.share(&buffered))
            } else { segments.sum_nonzero(h, &[&buffered]) };
            let (mut vals, mut offsets, mut blocks) = (Vec::new(), Vec::new(), Vec::new());
            let limit = self.limit.unwrap_or(usize::MAX);
            let (mut open, mut start) = (usize::MAX, 0);
            for (row, entry) in kept.into_iter().enumerate() {
                let (index, value) = entries[entry];
                if index != open {
                    (open, start) = (index, vals.len());
                    blocks.push((index, start, live[index].key));
                }
                if vals.len() - start < limit {
                    vals.push(value);
                    offsets.push(row);
                    blocks.last_mut().unwrap().1 = vals.len();
                }
            }
            let (column, mut desired) = (pool.len(), (Vec::new(), Vec::new(), Vec::new()));
            if blocks.is_empty() { h.release(sums); }
            else {
                let diffs = if offsets.len() == h.rows(&sums) { sums } else {
                    let selected = h.gather_rows(&sums, &offsets);
                    h.release(sums);
                    selected
                };
                let (vals, diffs, blocks) = self.apply(h, retire, vals.into_iter(), diffs, blocks);
                desired = (h.row_hashes(&vals), diffs, blocks);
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
            let names = name_all(h, &mut live, pool, &asks);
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
                let time: Vec<_> = at.iter().copied().map(i64::from).chain(std::iter::repeat(0)).take(retire.width).collect();
                for &(name, diff) in current.iter() {
                    shipped.push(replay.key, replay.outputs[name as usize], &time, diff);
                }
                replay.sweep.commit(&at, current.iter().copied());
            }
        }
        h.release(buffered);
        h.release(loaded);
    }
}

/// Sort and identify equal (value, time) runs independently for each key.
/// Only source indices cross the boundary to Corgi. Recycle the vectors
/// in place, assigning dense offsets in the new column to survivors.
fn compact<T: Ord>(h: &mut Heap, segments: &mut Segments, sources: &[&Handle], buffers: &mut [&mut Vec<((u64, T), At)>], tag: usize, shape: &Shape) -> Handle {
    segments.clear();
    for buffer in buffers.iter_mut() {
        buffer.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        for run in buffer.chunk_by(|a, b| a.0 == b.0) {
            for (_, at) in run { segments.push(*at); }
            segments.seal();
        }
        buffer.dedup_by(|a, b| a.0 == b.0);
    }
    if sources.is_empty() { return h.empty_for(shape); }
    let (keep, sums) = segments.sum_nonzero(h, sources);
    let (mut group, mut row) = (0, 0);
    for buffer in buffers {
        buffer.retain_mut(|(_, at)| {
            let live = keep.get(row) == Some(&group);
            if live { *at = (tag, row); row += 1; }
            group += 1;
            live
        });
    }
    debug_assert_eq!(row, keep.len());
    sums
}

/// All edits are visible and each input diff is one integer.
/// Fold directly into the result slab while walking each key's value runs.
/// Unit values have one run per key. Other values use the sort permutation.
fn net_ints(
    h: &mut Heap, diffs: &[Handle], keys: &[usize], ends: &[i64],
    at: impl Fn(usize) -> At, starts: impl Fn(usize) -> bool,
    mut value: impl FnMut(usize, At, usize),
) -> Handle {
    let columns: Vec<_> = diffs.iter().map(|d| h.int_reader(d)).collect();
    let mut sums = Vec::with_capacity(keys.len());
    super::diffs::with_diffs!(&columns, |read| {
        let mut i = 0;
        for (&key, &end) in keys.iter().zip(ends) {
            while i < end as usize {
                let first = at(i);
                let mut sum = read(first.0, first.1);
                i += 1;
                while i < end as usize && !starts(i) {
                    let (column, row) = at(i);
                    sum = sum.wrapping_add(read(column, row));
                    i += 1;
                }
                if sum != 0 {
                    value(key, first, sums.len());
                    sums.push(sum);
                }
            }
        }
    });
    h.i64(sums)
}

/// Net the rows `select` of `held`, which are of one-time keys, by value. Each nonempty
/// segment has one key in `keys` and an exclusive end in `ends`, in ascending key order.
///
/// The rows' values are in `columns`, column `c` of a row being `columns[c - base]`. Each key's
/// rows are grouped by value. For each nonzero sum at or before the key's time, `value`
/// receives the key, a representative row and the sum's index in the returned column.
/// Keys and values are visited in order. Later rows are netted by their joins with the
/// key's time. Each surviving join goes to `carried` as the key followed by its coordinates.
fn net(h: &mut Heap, retire: &Retire, held: &Held, select: &[usize], keys: &[usize], ends: &[i64], columns: &[Handle], diffs: &[Handle], base: usize, carried: &mut Vec<i64>, mut value: impl FnMut(usize, At, usize)) -> Option<Handle> {
    if select.is_empty() { return None; }
    let w = retire.width;
    debug_assert_eq!(keys.len(), ends.len());
    debug_assert!(keys.is_sorted());
    // Output rows reach net only to carry later times. The direct paths
    // below therefore use input locations, whose column numbers start at 0.
    let visible = held.joins.is_empty();
    debug_assert!(!visible || base == 0);
    let scalar = visible && h.logical_shape(&diffs[0]) == Shape::Int;
    let unit = visible && h.logical_shape(&columns[0]) == Shape::Unit;
    let at = |i: usize| held.at[select[i]];
    if scalar && unit {
        return Some(net_ints(h, diffs, keys, ends, at, |_| false, value));
    }
    let (tags, offsets): (Vec<_>, Vec<_>) = select.iter().map(|&row| (held.at[row].0 - base, held.at[row].1)).unzip();
    let sources: Vec<_> = diffs.iter().collect();
    // For unit values (including a proven projection to unit), the key
    // boundaries already partition the sums unless some rows lie later.
    if unit {
        let groups: Vec<_> = ends.iter().map(|&end| end as usize).collect();
        let (keep, sums) = super::diffs::sum_indexed(h, &sources, &tags, &offsets, &groups);
        for (offset, group) in keep.into_iter().enumerate() {
            value(keys[group], held.at[select[groups[group] - 1]], offset);
        }
        return Some(sums);
    }
    let values = h.gather(&columns.iter().collect::<Vec<_>>(), &tags, &offsets);
    let (perm, starts) = h.sort_segments(&values, ends);
    h.release(values);
    if scalar {
        return Some(net_ints(h, diffs, keys, ends, |i| at(perm[i]), |i| starts[i], value));
    }
    // Without deferred times each sorted run is exactly one sum. Reuse
    // the gather buffers in permutation order and recover the key by rank.
    if visible {
        let (mut tags, mut offsets) = (tags, offsets);
        let mut groups = Vec::with_capacity(ends.len());
        for (i, &pick) in perm.iter().enumerate() {
            let (tag, row) = held.at[select[pick]];
            tags[i] = tag - base;
            offsets[i] = row;
            if i > 0 && starts[i] { groups.push(i); }
        }
        groups.push(perm.len());
        let (keep, sums) = super::diffs::sum_indexed(h, &sources, &tags, &offsets, &groups);
        let mut key = 0;
        for (offset, group) in keep.into_iter().enumerate() {
            let end = groups[group];
            while end > ends[key] as usize { key += 1; }
            value(keys[key], held.at[select[perm[end - 1]]], offset);
        }
        return Some(sums);
    }
    // The current value's rows that are not at or before the key's time.
    let mut later: Vec<usize> = Vec::new();
    let joined = |row: usize| &held.joins[held.later[row] as usize * w..][..w];
    let (mut q, mut segment) = (0, 0);
    let (mut sums, mut groups) = (Segments::default(), Vec::new());
    let source = |row: usize| (held.at[row].0 - base, held.at[row].1);
    while q < perm.len() {
        if q == ends[segment] as usize { segment += 1; }
        let k = keys[segment];
        let mut before = None;
        later.clear();
        loop {
            let row = select[perm[q]];
            if held.later[row] == BEFORE {
                sums.push(source(row));
                before = Some(row);
            } else { later.push(row); }
            q += 1;
            if q == perm.len() || starts[q] { break; }
        }
        if let Some(row) = before { sums.seal(); groups.push((k, row)); }
        later.sort_unstable_by(|a, b| joined(*a).cmp(joined(*b)));
        for run in later.chunk_by(|a, b| joined(*a) == joined(*b)) {
            for &row in run { sums.push(source(row)); }
            sums.seal();
            groups.push((k, run[0]));
        }
    }
    let (keep, column) = sums.sum_nonzero(h, &sources);
    for (offset, group) in keep.into_iter().enumerate() {
        let (k, row) = groups[group];
        if held.later[row] == BEFORE { value(k, held.at[row], offset); }
        else {
            carried.push(k as i64);
            carried.extend_from_slice(joined(row));
        }
    }
    Some(column)
}

impl Shipped {
    /// Retract visible one-time outputs by chunk. A key's update time is fixed,
    /// so within a run only the sum of the old diffs matters. The usual seal
    /// combines survivors across chunks and with the newly requested output.
    fn retract_runs(&mut self, retire: &Retire, found: &Matches, window: &Range<usize>, eligible: &[bool], times: &[i64]) -> bool {
        if retire.width != 1 || found.is_empty() { return false; }
        // Check the entire window before emitting. Other paths retain all
        // rows, including later times that may have to be scheduled.
        for (c, matches) in retire.outs.iter().zip(found) {
            if c.ids_are_hashes() || c.vals().root().shape() != Shape::Int { return false; }
            let lanes = c.times().lanes();
            if lanes.len() > 1 { return false; }
            if let Some(&lane) = lanes.first() {
                let visible = corgi::with_ints!(lane, |t| part(matches, window).iter().all(|(id, rows)| {
                    let k = id - window.start;
                    !eligible[k] || rows.clone().all(|r| t(r) <= times[k])
                }));
                if !visible { return false; }
            }
        }
        for (c, matches) in found.iter().enumerate() {
            let vals = retire.outs[c].vals().root().int_reader();
            let diffs = retire.outs[c].diff_reader();
            corgi::with_ints!(vals, |v| {
                for &(id, ref rows) in part(matches, window) {
                    let k = id - window.start;
                    if !eligible[k] { continue; }
                    let mut i = rows.start;
                    while i < rows.end {
                        let first = i;
                        let mut sum = super::diffs::pick(diffs, i).wrapping_neg();
                        i += 1;
                        while i < rows.end && v(i) == v(first) {
                            sum = sum.wrapping_sub(super::diffs::pick(diffs, i));
                            i += 1;
                        }
                        if sum != 0 {
                            self.push((retire.ins.len() + c, first), (c, first), &times[k..=k], sum);
                        }
                    }
                }
            });
        }
        true
    }

    /// Ship a change: a row holding its key, its value in the pool, its time as coordinates, and its diff.
    fn push(&mut self, key: At, val: At, time: &[i64], diff: Diff) {
        self.keys.push(key);
        self.vals.push(val);
        for (lane, &x) in self.times.iter_mut().zip(time) { lane.push(x); }
        self.diffs.push(diff);
    }
}

/// The rows of the input and output chunks for the keys `window` that `skip` does not mark, by label, and each label's key
/// as an index into the window. A label is one real key: an identifier that holds several is
/// split, by one sort of its rows' real keys.
fn window_rows(h: &mut Heap, retire: &Retire, in_found: &Matches, out_found: &Matches, window: Range<usize>, skip: &[bool], colliding: &[bool]) -> (Rows, Rows, Vec<usize>) {
    // (key, rank of the real key under it, chunk, rows)
    let mut runs: Vec<(usize, u64, usize, Range<usize>)> = Vec::new();
    for (chunk, found) in in_found.iter().chain(out_found).enumerate() {
        runs.extend(part(found, &window).iter().filter(|(key, _)| !skip[*key - window.start]).map(|(key, rows)| (*key - window.start, 0, chunk, rows.clone())));
    }
    if !colliding.is_empty() {
        let mut single: Vec<(usize, usize, usize)> = runs.iter().filter(|run| colliding[run.0])
            .flat_map(|(key, _, chunk, rows)| rows.clone().map(move |row| (*key, *chunk, row))).collect();
        single.sort_by_key(|row| row.0);
        runs.retain(|run| !colliding[run.0]);
        let mut ends = Vec::new();
        let mut end = 0;
        for group in single.chunk_by(|a, b| a.0 == b.0) {
            end += group.len();
            ends.push(end as i64);
        }
        // Within an identifier the leading hash is constant.
        let (tags, offsets): (Vec<_>, Vec<_>) = single.iter().map(|row| (row.1, row.2)).unzip();
        let values = h.gather(&retire.key_cols.iter().collect::<Vec<_>>(), &tags, &offsets);
        let (perm, starts) = h.sort_segments(&values, &ends);
        h.release(values);
        // Every nonempty segment starts a run, including the first. Only
        // collision handling needs dense ranks aligned with the permutation.
        let mut rank = 0;
        for (q, at) in perm.into_iter().enumerate() {
            if q > 0 && starts[q] { rank += 1; }
            let (key, chunk, row) = single[at];
            runs.push((key, rank, chunk, row..row + 1));
        }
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
        side.src.extend(rows.map(|row| (chunk, row)));
    }
    input.starts.push(input.src.len());
    output.starts.push(output.src.len());
    for (side, base) in [(&mut input, 0), (&mut output, retire.ins.len())] {
        let times = retire.times(h, &side.src, base);
        side.times = times::owned_times(h, times);
    }
    (input, output, label_keys)
}

impl ReduceTactic<Time, CBatch, CBatch> for CorgiReduceTactic {
    fn retire(
        &mut self,
        source_batches: Vec<CBatch>,
        output_batches: Vec<CBatch>,
        input_batches: Vec<CBatch>,
        lower: &Antichain<Time>,
        upper: &Antichain<Time>,
        held: &Antichain<Time>,
    ) -> (Option<Span<Time, CBatch>>, Antichain<Time>) {
        // The recipe's frame: nothing held in the interval, nothing to do; otherwise take what is
        // due, and afterwards carry what was pended and report the frontier of what is carried.
        if held.elements().iter().all(|time| upper.less_equal(time)) { return (None, held.clone()); }
        let due = self.pending.activate(upper.borrow());
        if due.rows.is_empty() && input_batches.is_empty() { return (None, self.pending.frontier()); }
        let owed: Vec<(i64, &Time)> = due.rows.iter().map(|&(key, time)| (key, &due.times[time])).collect();
        let mut pend = Vec::new();

        // Sort and consolidate each disjoint range before releasing its
        // pins. The builder packs their already ordered outputs across cuts.
        let mut builder = ChunkBatchBuilder::default();
        let mut lo = i64::MIN;
        let mut remaining = owed.as_slice();
        loop {
            let mut novel = CorgiChunk::scan(&input_batches, lo);
            let hi = novel.end;
            let (mut due_here, tail) = remaining.split_at(remaining.partition_point(|o| o.0 <= hi));
            remaining = tail;
            let mut keys = Vec::new();
            for chunk in &novel.pins {
                super::search::collect_keys(chunk.ids(), lo, hi, &mut keys);
            }
            keys.extend(due_here.iter().map(|o| o.0));
            keys.sort_unstable();
            keys.dedup();

            // A sparse novel chunk can span the entire history. Subdivide
            // its actual identifiers before asking for prior or output pins.
            let mut todo = keys.as_slice();
            while let Some(&first) = todo.first() {
                let end = CorgiChunk::read_end(source_batches.iter().chain(&output_batches), first);
                let (part, rest) = todo.split_at(todo.partition_point(|&id| id <= end));
                todo = rest;
                let (pending, later) = due_here.split_at(due_here.partition_point(|o| o.0 <= end));
                due_here = later;
                novel.complete(part);
                if let Some(mut chunk) = self.retire_range(
                    &source_batches, &output_batches, &novel.pins, part, pending, lower, upper, &mut pend,
                ) {
                    builder.push(&mut chunk);
                }
            }
            let Some(next) = hi.checked_add(1) else { break };
            lo = next;
        }
        self.pending.insert(pend);
        let description = Description::new(lower.clone(), upper.clone(), Antichain::from_elem(Time::minimum()));
        (Some(Span::new(description, builder.done().map(Rc::new))), self.pending.frontier())
    }
}

impl CorgiReduceTactic {
    /// Reduce the sorted identifiers in `keys` for this retirement.
    /// Append deferred work to `pend`. Return `None` if no contributions remain
    /// to gather, otherwise return the consolidated chunk.
    #[allow(clippy::too_many_arguments)]
    fn retire_range(
        &self, source_batches: &[CBatch], output_batches: &[CBatch],
        novel: &[Pinned], keys: &[i64], owed: &[(i64, &Time)],
        lower: &Antichain<Time>, upper: &Antichain<Time>, pend: &mut Vec<(Time, i64)>,
    ) -> Option<CorgiChunk> {
        // The caller keeps the novel input pinned across ranges. Keep the heap
        // and row references local so the history pins can drop after the gather.
        let prior_pins = CorgiChunk::pin_batches(source_batches, keys);
        let output_pins = CorgiChunk::pin_batches(output_batches, keys);
        let prior = prior_pins.len();
        let ins: Vec<_> = prior_pins.iter().chain(novel).collect();
        let outs: Vec<_> = output_pins.iter().collect();
        let mut h = Heap::new();
        let whole: Vec<_> = ins.iter().map(|chunk| chunk.vals().import(&mut h)).collect();
        let (sort_cols, read_cols) = if self.reads.value == Demand::All {
            (whole, None)
        } else {
            let read = whole.iter().map(|v| {
                let copy = h.share(v);
                h.project(&self.reads.value, copy).expect("a chunk's values have the reduce's value shape")
            }).collect();
            if self.project_values {
                for v in whole { h.release(v); }
                (read, None)
            } else { (whole, Some(read)) }
        };
        let key_cols = ins.iter().chain(&outs).map(|chunk| chunk.presented(&mut h)).collect();
        // An import's history is read as of `since`; past it, stored times read as they are.
        let as_of = !lower.elements().iter().all(|time| self.since.less_equal(time));
        let bounds: Vec<Vec<i64>> = upper.elements().iter().map(times::coordinates).collect();
        let floor = if as_of { times::coordinates(&self.since) } else { Vec::new() };
        let width = self.width;
        let input_times = ins.iter().map(|c| c.times().import(&mut h, width)).collect();
        let output_times = outs.iter().map(|c| c.times().import(&mut h, width)).collect();
        let input_diffs = ins.iter().map(|c| c.diff_column().import(&mut h)).collect();
        let output_diffs = outs.iter().map(|c| c.diff_column().import(&mut h)).collect();
        let retire = Retire { ins, prior, outs, key_cols, input_diffs, output_diffs, input_times, output_times, sort_cols, read_cols, upper: bounds, floor, width };

        let (in_found, out_found) = (search(&retire.ins, keys), search(&retire.outs, keys));
        let mut rows_held = vec![0; keys.len()];
        for (key, rows) in in_found.iter().flatten() { rows_held[*key] += rows.len(); }

        // The pool of output values: the output chunks' own, then what each lambda call returns.
        let mut pool: Vec<Handle> = retire.outs.iter().map(|chunk| chunk.vals().import(&mut h)).collect();
        let mut shipped = Shipped { keys: Vec::new(), vals: Vec::new(), times: vec![Vec::new(); width], diffs: Vec::new() };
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
            let one_time = self.one_time(&mut h, &retire, &keys[window.clone()], &window, &in_found, &out_found, owed, &colliding, &mut shipped);
            self.complete(&mut h, &retire, &keys[window.clone()], &one_time, &mut pool, &mut shipped, pend);
            // The rest have their rows collected, and are replayed.
            if one_time.is.contains(&false) {
                let (input, output, label_keys) = window_rows(&mut h, &retire, &in_found, &out_found, window, &one_time.is, &colliding);
                let idents: Vec<i64> = label_keys.iter().map(|&key| keys[start + key]).collect();
                self.replay(&mut h, &retire, &idents, &input, &output, owed, upper, &mut pool, &mut shipped, pend);
            }
            start = end;
        }

        // Gather owned output before releasing the pins. Retractions and
        // additions for a key cannot straddle ranges, so we can consolidate here.
        (!shipped.diffs.is_empty()).then(|| {
            let (tags, offsets): (Vec<_>, Vec<_>) = shipped.keys.into_iter().unzip();
            let output_keys = h.gather(&retire.key_cols.iter().collect::<Vec<_>>(), &tags, &offsets);
            let (tags, offsets): (Vec<_>, Vec<_>) = shipped.vals.into_iter().unzip();
            let vals = h.gather(&pool.iter().collect::<Vec<_>>(), &tags, &offsets);
            let diffs = h.i64(shipped.diffs);
            let lanes = shipped.times.into_iter().map(|lane| h.i64(lane)).collect();
            let times = times::product(&mut h, lanes, tags.len());
            sort_consolidate(&mut h, output_keys, vals, times, diffs)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;
    use timely::container::PushInto;
    use differential_dataflow::consolidation::consolidate_updates;
    use differential_dataflow::operators::int_proxy::reduce::ProxyReduceTactic;
    use differential_dataflow::operators::int_proxy::vec_backend::VecReduceBackend;
    use differential_dataflow::operators::int_proxy::BackendFrontier;
    use differential_dataflow::trace::chunk::vec::VecChunk;
    use differential_dataflow::trace::cursor::Cursor;
    use differential_dataflow::trace::Navigable;
    use crate::parse::Reducer as Sugar;
    use crate::runtime::{chunk::{Key, forced}, fixtures as f};

    /// A key, a value, a time and a diff. The key `k` is held as `(k, 7k)`.
    type Row = (u64, (u64, u64), Time, Diff);
    /// A batch of DD's vector chunks, keyed by a hash: the reference tactic's storage.
    type VBatch<W> = Rc<ChunkBatch<VecChunk<u64, ((u64, u64), W), Time, Diff>>>;
    /// Output updates, netted: each key, value and time, as integers, with its diff.
    type Netted = BTreeMap<(Vec<u64>, Vec<u64>, Time), Diff>;

    #[test]
    fn retract_visible_output_runs() {
        use crate::server::host_time;
        let tactic = CorgiReduceTactic::new(
            Reducer::Expr(Sugar::Count.lambda()), Sugar::Count.limit(),
            (Shape::Int, Shape::Int), Shape::Int, host_time(0), 1,
        );
        let batch = |rows: &[(i64, i64, u64, i64)]| {
            let times: Vec<_> = rows.iter().map(|r| host_time(r.2)).collect();
            Rc::new(crate::runtime::chunk::batch(
                f::ints(rows.iter().map(|r| r.0)), f::ints(rows.iter().map(|r| r.1)),
                crate::runtime::times::Times::new(&times, 1), rows.iter().map(|r| r.3).collect(),
            ))
        };
        let due = host_time(5);
        let mut pending = Vec::new();
        let read = |batches: &[CBatch], pend: &mut Vec<_>| tactic.retire_range(
            &[], batches, &[], &[7, 8], &[(7, &due), (8, &due)],
            &Antichain::from_elem(due.clone()), &Antichain::from_elem(host_time(6)), pend,
        );
        // A run cancels within one chunk. A second cancels across the two.
        // Equal values on adjacent keys stay separate, including at the query time.
        let a = batch(&[(7, 1, 1, 1), (7, 1, 2, -1), (7, 2, 2, 1), (8, 2, 1, 1)]);
        let b = batch(&[(7, 2, 3, -1), (7, 3, 3, 1), (7, 3, 4, -1), (7, 3, 5, 1)]);
        let result = read(&[Rc::clone(&a), b], &mut pending).unwrap().pin(None).unwrap();
        assert_eq!(&*result.keys().root().ints(), &[7, 8]);
        assert_eq!(&*result.vals().root().ints(), &[3, 2]);
        assert_eq!(&*result.diffs(), &[-1, -1]);
        assert_eq!(result.times().to_vec(), vec![due.clone(), due.clone()]);
        assert!(pending.is_empty());

        // A later row in the last chunk requires the ordinary pending path.
        // It must not double-retract rows of the first chunk.
        let future = batch(&[(7, 2, 7, -1)]);
        let fallback = read(&[a, future], &mut pending).unwrap().pin(None).unwrap();
        assert_eq!(&*fallback.keys().root().ints(), &[7, 8]);
        assert_eq!(&*fallback.vals().root().ints(), &[2, 2]);
        assert_eq!(&*fallback.diffs(), &[-1, -1]);
        assert_eq!(pending, [(host_time(7), 7)]);

        // When all the old runs cancel there is nothing to gather.
        pending.clear();
        let gone = batch(&[(7, 1, 1, 1), (7, 1, 2, -1)]);
        assert!(read(&[gone], &mut pending).is_none());
        assert!(pending.is_empty());
    }

    #[test]
    fn retire_with_only_output_history() {
        use crate::server::host_time;
        let tactic = CorgiReduceTactic::new(
            Reducer::Expr(Sugar::Count.lambda()), Sugar::Count.limit(),
            (Shape::Int, Shape::Int), Shape::Int, host_time(5), 1,
        );
        // The last input for key 7 is gone. Only a previous output and a
        // pending evaluation remain. The input read floor must not move the output.
        let old = Rc::new(crate::runtime::chunk::batch(
            f::ints([7]), f::ints([9]), crate::runtime::times::Times::new(&[host_time(1)], 1), vec![1],
        ));
        let due = host_time(2);
        let mut pending = Vec::new();
        let chunk = tactic.retire_range(
            &[], &[old], &[], &[7], &[(7, &due)],
            &Antichain::from_elem(host_time(2)), &Antichain::new(), &mut pending,
        ).unwrap();
        let result = chunk.pin(None).unwrap();
        assert_eq!(result.times().to_vec(), vec![due]);
        assert_eq!(&*result.diffs(), &[-1]);
        assert!(pending.is_empty());
    }

    #[test]
    fn integer_runs_sum_mixed_encodings() {
        let mut h = Heap::new();
        let columns = [h.u8(vec![255, 7]), h.i64(vec![-7, -1])];
        let picks = [(0, 1), (1, 0), (1, 1), (0, 0)];
        let mut kept = Vec::new();
        let sums = net_ints(&mut h, &columns, &[3, 8], &[2, 4], |i| picks[i], |_| false,
            |key, row, offset| kept.push((key, row, offset)));
        assert_eq!(kept, [(8, (1, 1), 0)]);
        assert_eq!(&*h.ints(&sums), &[254]);
    }

    #[test]
    fn integer_runs_keep_offsets_aligned_after_cancellation() {
        let mut h = Heap::new();
        let columns = [h.i64(vec![5, i64::MAX, 7]), h.i64(vec![-5, 1, -2])];
        let picks = [(0, 0), (1, 0), (1, 1), (0, 1), (0, 2), (1, 2)];
        // The first key cancels. The second has two values and its first sum wraps.
        let mut kept = Vec::new();
        let sums = net_ints(&mut h, &columns, &[3, 8], &[2, 6], |i| picks[i], |i| i == 4,
            |key, row, offset| kept.push((key, row, offset)));
        assert_eq!(kept, [(8, (1, 1), 0), (8, (0, 2), 1)]);
        assert_eq!(&*h.ints(&sums), &[i64::MIN, 5]);

        // With unit values only the key boundaries split runs.
        kept.clear();
        let sums = net_ints(&mut h, &columns, &[3, 8], &[2, 6], |i| picks[i], |_| false,
            |key, row, offset| kept.push((key, row, offset)));
        assert_eq!(kept, [(8, (1, 1), 0)]);
        assert_eq!(&*h.ints(&sums), &[i64::MIN + 5]);
    }

    #[test]
    fn compact_each_wave_before_closing() {
        // Ordered times make every prefix one compactable entry. Even
        // prefixes cancel, but their seed must still cause a crossing.
        const N: usize = 4096;
        let changes: Vec<_> = (0..N).map(|i| if i % 2 == 0 { 1i64 } else { -1 }).collect();
        let mut h = Heap::new();
        let raw = h.i64(changes.clone());
        let mut indexed = Sweep::<usize, At, i64, u64, u64>::new();
        let mut scalar = Sweep::<usize, i64, i64, u64, u64>::new();
        scalar.load(std::iter::empty(), 0..N, changes.into_iter().enumerate().map(|(t,d)| (0,t,d)), std::iter::empty());
        indexed.begin_load(std::iter::empty(), 0..N);
        indexed.load_compacted_input((0..N).map(|i| (0, i, (0, i))));
        let mut buffered = h.i64(vec![]);
        let mut segments = Segments::default();
        let (upper, mut pending) = (Antichain::new(), Vec::new());
        for i in 0..N {
            let at = indexed.prepare_crossing(&upper, &mut pending).unwrap();
            assert_eq!(Some(at), scalar.next_crossing(&upper, &mut pending));
            assert_eq!(at, i);
            assert!(indexed.input_buffer().len() <= 2);
            let sums = compact(&mut h, &mut segments, &[&raw, &buffered], &mut [indexed.input_buffer()], 1, &Shape::Int);
            h.release(buffered);
            buffered = sums;
            indexed.finish_crossing(&at, &upper, &mut pending);
            assert_eq!(indexed.input_buffer().len(), scalar.input_buffer().len());
            assert_eq!(indexed.input_buffer().len(), 1 - i % 2);
            if i % 2 == 0 { assert_eq!(&*h.ints(&buffered), &[1]); }
        }
        assert_eq!(indexed.prepare_crossing(&upper, &mut pending), None);
        assert!(pending.is_empty());
    }

    /// Demand is insufficient: entry counts, limits, extrema on signed lists and zero-emitting
    /// sums must keep whole-value identity. A weighted sum that suppresses zero may consolidate.
    #[test]
    fn projected_values_require_a_mergeable_reducer() {
        let shape = (Shape::Int, Shape::Prod(vec![Shape::Int, Shape::Int]));
        let sum = "let n = vals map (((v, _), d) -> (v, d) mul) fold_add in (n, (n, 1)) enlist filter";
        for (body, limit, expected) in [
            (sum, None, true), (sum, Some(1), false),
            ("(vals map ((_, d) -> d) fold_add, 1) enlist", None, false),
            ("(vals len, 1) enlist", None, false),
            ("(vals head.0.0, 1) enlist", Some(1), false),
            ("(vals map (((v, _), _) -> v) fold_min, 1) enlist", None, false),
            ("(vals map (((v, _), _) -> v) fold_max, 1) enlist", None, false),
        ] {
            let lambda = crate::ir::Lambda::new(format!("let (_, vals) = input in {body}"), &corgi::Scope::default());
            let tactic = CorgiReduceTactic::new(Reducer::Expr(lambda), limit, shape.clone(), Shape::Int, Time::minimum(), 1);
            assert_eq!(tactic.project_values, expected, "{body}, limit={limit:?}");
        }
        let tactic = CorgiReduceTactic::new(Reducer::Expr(Sugar::Count.lambda()), None, shape, Shape::Int, Time::minimum(), 1);
        assert!(tactic.project_values);
    }

    /// corgi orders `(Int, List(Int))` rows as Rust orders `(i64, Vec<i64>)`: signed integers, and
    /// lists lexicographically, a prefix first.
    #[test]
    fn corgi_order_matches_rust_for_ragged_lists_and_signed_products() {
        let mut rows = Vec::new();
        for n in [-3, 0, 7] {
            for list in [vec![], vec![0], vec![1], vec![1, -1], vec![1, 0], vec![2], vec![2, -2, 0]] {
                rows.push((n, list));
            }
        }
        rows.reverse();
        let ends: Vec<usize> = rows.iter().scan(0, |end, (_, list)| { *end += list.len(); Some(*end) }).collect();
        let mut h = Heap::new();
        let a = h.i64(rows.iter().map(|r| r.0).collect());
        let b = h.i64(rows.iter().flat_map(|r| r.1.iter().copied()).collect());
        let lists = h.list_from_ends(ends, b).unwrap();
        let columns = h.prod([a, lists]);
        let (perm, _) = h.sort_segments(&columns, &[]);
        let actual: Vec<_> = perm.into_iter().map(|i| rows[i].clone()).collect();
        rows.sort();
        assert_eq!(actual, rows);
    }

    fn ints(xs: impl Iterator<Item = u64>) -> Root { f::ints(xs.map(|x| x as i64)) }

    /// The rows of a column of `Int` leaves, products of them, or units, as vectors.
    fn rows_of(col: &Root) -> Vec<Vec<u64>> {
        let fields: Vec<_> = match col.root().shape() {
            Shape::Unit => Vec::new(),
            Shape::Prod(fs) => (0..fs.len()).map(|i| col.root().child(i).unwrap().ints()).collect(),
            _ => vec![col.root().ints()],
        };
        (0..col.len()).map(|i| fields.iter().map(|field| field[i] as u64).collect()).collect()
    }

    /// Random rows over few keys and values, at times `(outer, a, b)` with `outer < 3` and `a, b < side`.
    fn random_rows(seed: u64, count: usize, keys: u64, side: u64) -> Vec<Row> {
        let mut state = seed;
        let mut next = |n: u64| {
            state = state.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            (state >> 33) % n
        };
        (0..count).map(|_| (next(keys), (next(3), next(3)), crate::server::host_point([next(3), next(side), next(side)]).unwrap(), [1, -1, 2][next(3) as usize])).collect()
    }

    /// One batch of the rows, with keys `(k, 7k)` identified by their hash, or forged to `k % 2`.
    fn batch(rows: &[&Row], forged: bool) -> Option<CBatch> {
        if rows.is_empty() { return None; }
        let pairs = |pair: fn(&Row) -> (u64, u64)| f::product(vec![ints(rows.iter().map(|r| pair(r).0)), ints(rows.iter().map(|r| pair(r).1))]);
        let keys = pairs(|r| (r.0, r.0 * 7));
        let keys = if forged { Key::with_hashes(keys, rows.iter().map(|r| (r.0 % 2) as i64)) } else { Key::admit(keys) };
        let chunk = forced(keys, pairs(|r| r.1), crate::runtime::times::Times::new(&rows.iter().map(|r| r.2.clone()).collect::<Vec<_>>(), 3), rows.iter().map(|r| r.3).collect());
        Some(Rc::new(chunk.test_parts(7)))
    }

    /// The same rows as one batch of the reference tactic's storage, under the same identifiers
    /// when they are forged.
    fn vec_batch(rows: &[&Row], forged: bool) -> Option<VBatch<(u64, u64)>> {
        if rows.is_empty() { return None; }
        let mut updates: Vec<_> = rows.iter().map(|r| ((if forged { r.0 % 2 } else { r.0 }, ((r.0, r.0 * 7), r.1)), r.2.clone(), r.3)).collect();
        consolidate_updates(&mut updates);
        let mut chunk = VecChunk::default();
        for update in updates { chunk.push_into(update); }
        Some(Rc::new(ChunkBatch::new(vec![chunk])))
    }

    /// The reducers under test: as the reduce is given them, with their limit, and as a function
    /// of a key's values in order with their non-zero diffs, which is never empty.
    fn reducers() -> Vec<(Reducer, Option<usize>, fn(&[((u64, u64), Diff)]) -> Vec<(Vec<u64>, Diff)>)> {
        let lambda = crate::ir::Lambda::new("let (_, vals) = input in \
            ((((0, vals) fold ((acc, ((a, _), d)) -> (acc, (a, d) mul) add)), 1) enlist, ((vals len), -2) enlist) append".into(), &corgi::Scope::default());
        vec![
            (Reducer::Expr(Sugar::Count.lambda()), Sugar::Count.limit(), |vals| {
                let n: Diff = vals.iter().map(|(_, d)| d).sum();
                if n == 0 { vec![] } else { vec![(vec![n as u64], 1)] }
            }),
            (Reducer::Expr(Sugar::Distinct.lambda()), Sugar::Distinct.limit(), |vals| vals.iter().map(|((a, b), _)| (vec![*a, *b], 1)).collect()),
            (Reducer::Expr(Sugar::Min.lambda()), Sugar::Min.limit(), |vals| vec![(vec![vals[0].0.0, vals[0].0.1], 1)]),
            (Reducer::Expr(lambda), None, |vals| {
                let sum: Diff = vals.iter().map(|((a, _), d)| *a as Diff * d).sum();
                vec![(vec![sum as u64], 1), (vec![vals.len() as u64], -2)]
            }),
        ]
    }

    /// The tactic produces what DD's reference does, retire by retire: the proxy tactic over its
    /// vector backend, which holds the same rows in its own storage. Over three retires of rows
    /// at many incomparable times, for keys with one time and with many, for each reducer, for
    /// real keys that share an identifier, and for an input read as of a later time.
    #[test]
    fn agrees_with_the_reference_tactic() {
        let shape = Shape::Prod(vec![Shape::Int, Shape::Int]);
        let mut replayed = false;
        for (reducer, limit, wanted) in reducers() {
            for (count, keys, side) in [(300, 5, 3), (120, 40, 2), (200, 6, 1)] {
                let rows = random_rows(0x51ED_270B_2A4F_3C11 ^ count as u64, count, keys, side);
                // `late`: the input is read as of outer time 1, as an import is, and the first retire
                // takes the rows of outer times 0 and 1 together.
                for (forged, late) in [(false, false), (true, false), (false, true), (true, true)] {
                    let since = if late { crate::server::host_time(1) } else { Time::minimum() };
                    // The retires: each one's novel rows, and its bounds.
                    let retires: Vec<(Vec<&Row>, Antichain<Time>)> = ((late as u64)..3).map(|outer| {
                        let novel = rows.iter().filter(|r| r.2.first().copied().map_or(0, u64::from).max(late as u64) == outer).collect();
                        (novel, if outer == 2 { Antichain::new() } else { Antichain::from_elem(crate::server::host_time(outer + 1)) })
                    }).collect();
                    // Drive a tactic through the retires, holding what it asks and what the next
                    // input needs, and report what each ships and the frontier it returns.
                    fn drive<B1: Clone, B2: Clone>(
                        tactic: &mut dyn ReduceTactic<Time, B1, B2>,
                        inputs: Vec<(Option<B1>, Antichain<Time>)>,
                        read_and_retain: impl Fn(B2) -> (Netted, B2),
                    ) -> Vec<(Netted, Antichain<Time>)> {
                        let (mut source, mut output, mut results) = (Vec::new(), Vec::new(), Vec::new());
                        let mut held = Antichain::from_elem(Time::minimum());
                        let mut lower = held.clone();
                        for (input, upper) in inputs {
                            let input: Vec<B1> = input.into_iter().collect();
                            let (span, frontier) = tactic.retire(source.clone(), output.clone(), input.clone(), &lower, &upper, &held);
                            let mut shipped = Netted::new();
                            if let Some(batch) = span.and_then(|span| span.inner) {
                                let (rows, retained) = read_and_retain(batch);
                                shipped = rows;
                                output.push(retained);
                            }
                            shipped.retain(|_, diff| *diff != 0);
                            results.push((shipped, frontier.clone()));
                            source.extend(input);
                            held = frontier;
                            for time in upper.elements() { held.insert(time.clone()); }
                            lower = upper;
                        }
                        results
                    }
                    let mut direct = CorgiReduceTactic::new(reducer.clone(), limit, (shape.clone(), shape.clone()), Shape::Int, since.clone(), 3);
                    let direct = drive(&mut direct, retires.iter().map(|(novel, upper)| (batch(novel, forged), upper.clone())).collect(), |batch: CBatch| {
                        assert!(differential_dataflow::trace::chunk::is_graded(&batch.chunks));
                        let mut rows = Netted::new();
                        for chunk in batch.chunks.iter() {
                            let chunk = chunk.pin(None).unwrap();
                            let (keys, vals) = (rows_of(chunk.keys()), rows_of(chunk.vals()));
                            for i in 0..chunk.diffs().len() { *rows.entry((keys[i].clone(), vals[i].clone(), chunk.times().get(i))).or_insert(0) += chunk.diffs()[i]; }
                        }
                        // Give later retires output boundaries independent of the seven-row input cuts.
                        let chunks = batch.chunks.iter().flat_map(|chunk| chunk.test_parts(3).chunks).collect();
                        (rows, Rc::new(ChunkBatch::new(chunks)))
                    });
                    let logic = move |_key: &(u64, u64), input: &[((u64, u64), Diff)], current: &mut Vec<(Vec<u64>, Diff)>, updates: &mut Vec<(Vec<u64>, Diff)>| {
                        if !input.is_empty() { updates.extend(wanted(input)); }
                        updates.extend(current.iter().map(|(value, diff)| (value.clone(), -diff)));
                    };
                    let mut reference = ProxyReduceTactic::new(BackendFrontier::new(VecReduceBackend::new(logic), Antichain::from_elem(since.clone())));
                    let reference = drive(&mut reference, retires.iter().map(|(novel, upper)| (vec_batch(novel, forged), upper.clone())).collect(), |batch: VBatch<Vec<u64>>| {
                        let mut rows = Netted::new();
                        for chunk in batch.chunks.iter() {
                            let mut cursor = chunk.cursor();
                            while cursor.key_valid(chunk) {
                                while cursor.val_valid(chunk) {
                                    let ((k, k7), value) = cursor.val(chunk).clone();
                                    cursor.map_times(chunk, |time, diff| *rows.entry((vec![k, k7], value.clone(), time.clone())).or_insert(0) += *diff);
                                    cursor.step_val(chunk);
                                }
                                cursor.step_key(chunk);
                            }
                        }
                        (rows, batch)
                    });
                    assert!(!reference[0].0.is_empty());
                    // Read late, no output is at a time before `since`.
                    assert!(!late || reference.iter().all(|(shipped, _)| shipped.keys().all(|(_, _, time)| timely::PartialOrder::less_equal(&since, time))));
                    assert_eq!(direct, reference, "{reducer:?}, rows={count}, forged={forged}, late={late}");
                }
                // Some keys here have several times in the first retire, and are replayed.
                let mut times = BTreeMap::<u64, std::collections::BTreeSet<&Time>>::new();
                for row in rows.iter().filter(|r| r.2.first().copied().map_or(0, u64::from) == 0) { times.entry(row.0).or_default().insert(&row.2); }
                replayed |= times.values().any(|times| times.len() > 1);
            }
        }
        assert!(replayed);
    }
}
