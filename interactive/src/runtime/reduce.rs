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
//!         [call: sort by (key, value)], sum the diffs of equal values, drop zeros
//!         shortcut: a key that one novel batch holds needs no sort; its rows are the list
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
//!      load each key's sweep with its seeds, and its input and output rows as (name, time, diff)
//!      a round is every key's next time, as its sweep gives it; a key leaves when it has no more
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
//!   sweep takes them. The key's row locations, times and diffs are first copied into columns.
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

use timely::progress::Antichain;

use differential_dataflow::consolidation::consolidate;
use differential_dataflow::operators::int_proxy::pending::Pending;
use differential_dataflow::operators::int_proxy::reduce::Sweep;
use differential_dataflow::operators::reduce::ReduceTactic;
use differential_dataflow::trace::chunk::{ChunkBatch, ChunkBatchBuilder};
use differential_dataflow::trace::{Builder, Description, Span};

use corgi::{Root, Demand, Graph, NumOp, Shape, Handle, Heap};

use crate::ir::{Diff, Reducer};
use crate::lambda::compile_reduce;
use crate::runtime::chunk::{colliding_keys, sort_consolidate, CorgiChunk, Pinned};
use crate::runtime::col_times::{ColTime, ColTimes};
use crate::runtime::search::matching_ranges;

type CBatch<T> = Rc<ChunkBatch<CorgiChunk<T>>>;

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
fn search<T: ColTime>(chunks: &[&Pinned<T>], keys: &[i64]) -> Matches {
    let mut scratch = Vec::new();
    chunks.iter().map(|chunk| {
        let mut found = Vec::new();
        if chunk.times().is_empty() { return found; }
        matching_ranges(keys, chunk.ids(), &mut scratch, &mut found);
        found
    }).collect()
}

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

/// Output updates for one identifier range, with keys and values stored as row references.
struct Shipped<T> { keys: Vec<At>, vals: Vec<At>, times: ColTimes<T>, diffs: Vec<Diff> }

/// Pinned inputs, prior outputs and time bounds for one identifier range.
struct Retire<'a, T: ColTime> {
    /// Input chunks, prior then novel; `ins[prior..]` are novel.
    ins: Vec<&'a Pinned<T>>,
    prior: usize,
    outs: Vec<&'a Pinned<T>>,
    /// The input then output chunks' key columns.
    key_cols: Vec<Handle>,
    /// The input chunks' values, as consolidated: whole, or projected when that is sound.
    sort_cols: Vec<Handle>,
    /// The input chunks' values as the lambda reads them, where that differs from `sort_cols`.
    read_cols: Option<Vec<Handle>>,
    /// The retire's upper bound, each element as coordinates.
    upper: Vec<Vec<u64>>,
    /// The time an input row is read as of, as coordinates; empty when rows read as stored.
    floor: Vec<u64>,
    /// The most coordinates any time here has.
    width: usize,
}

impl<T: ColTime> Retire<'_, T> {
    /// The chunk a row's `(column, row)` names: the input chunks, then the output chunks.
    fn chunk(&self, column: usize) -> &Pinned<T> {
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
            let changes = retire.chunk(base + chunk).diff_reader();
            for (key, rows) in part(found, window) {
                let k = key - window.start;
                if !read[k] { continue; }
                let time = &times[k * w..][..w];
                for row in rows.clone() {
                    let to = next[k];
                    next[k] += 1;
                    at[to] = (base + chunk, row);
                    diffs[to] = super::diffs::pick(changes, row);
                    if chunk >= novel || !is[k] { continue; }
                    let coordinate = |j: usize| lanes[j].0.get(row).copied().unwrap_or(0).max(lanes[j].1);
                    // At width zero all times are equal, so no row reaches the division below.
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
    if !chunks().any(|chunk| chunk.ids_are_hashes()) { return Vec::new(); }
    let columns: Vec<&Root> = chunks().map(|chunk| chunk.keys()).collect();
    let runs = in_found.iter().chain(out_found).enumerate()
        .flat_map(|(chunk, found)| part(found, window).iter().map(move |(key, rows)| (*key - window.start, chunk, rows.start, rows.end)));
    let colliding = colliding_keys(window.len(), &columns, runs);
    if colliding.contains(&true) { colliding } else { Vec::new() }
}

impl<T: ColTime + Ord> CorgiReduceTactic<T> {
    /// A reduce of input of these key and value shapes, read as of `since`. The reducer compiles
    /// here; a type error is a panic with corgi's message, which install's type check keeps from
    /// being reached.
    pub(crate) fn new(reducer: Reducer, limit: Option<usize>, (kshape, vshape): (Shape, Shape), since: T) -> Self {
        let Reducer::Expr(lambda) = reducer;
        let compiled = compile_reduce(&lambda, &kshape, &vshape)
            .unwrap_or_else(|e| panic!("reduce: type error at shapes ({kshape}, {vshape}): {e}"));
        // The graph rebuilt to read only what it reads, and the demand saying what that is.
        let input = Shape::Prod(vec![kshape, Shape::List(Box::new(Shape::Prod(vec![vshape, Shape::Int])))]);
        // A limit observes whole-value order and entry boundaries. Demand alone does not prove
        // that merging those entries is valid; the sum analysis also checks disappearing groups.
        let project_values = limit.is_none() && crate::passes::reduce_demand::projection(&compiled).is_some();
        let narrowed = corgi::narrow(compiled, &Demand::All)
            .unwrap_or_else(|e| panic!("reduce: narrowing a compiled graph at {input}: {e}"));
        CorgiReduceTactic { graph: narrowed.graph, reads: Reads::new(narrowed.input, &input), project_values, limit, since, pending: Pending::default(), budget: 1 << 20 }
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
    fn complete(&self, h: &mut Heap, retire: &Retire<T>, idents: &[i64], keys: &OneTime, pool: &mut Vec<Handle>, shipped: &mut Shipped<T>, pend: &mut Vec<(T, i64)>) {
        let w = retire.width;
        let OneTime { is, times, input, output } = keys;
        let time = |k: usize| &times[k * w..][..w];
        let limit = self.limit.unwrap_or(usize::MAX);
        // The lambda's lists: values where the chunks hold them, their diffs, and per list its
        // key, its end, and a row holding the key.
        let (mut vals, mut diffs, mut blocks) = (Vec::<At>::new(), Vec::<Diff>::new(), Vec::<(usize, usize, At)>::new());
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
                diffs.extend_from_slice(&input.diffs[block.start..block.start + block.len()]);
                blocks.push((k, vals.len(), first));
            } else {
                rows.extend(block);
                segment_keys.push(k);
                ends.push(rows.len() as i64);
            }
        }
        let (mut open, mut start) = (usize::MAX, 0);
        net(h, retire, input, &rows, &segment_keys, &ends, &retire.sort_cols, 0, &mut carried, |k, at, count| {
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
        segment_keys.clear();
        ends.clear();
        for k in (0..idents.len()).filter(|k| is[*k]) {
            let start = rows.len();
            for row in output.starts[k]..output.starts[k + 1] {
                let at = output.at[row];
                if output.later[row] == BEFORE {
                    shipped.push(at, (at.0 - retire.ins.len(), at.1), time(k), output.diffs[row].wrapping_neg());
                } else {
                    rows.push(row);
                }
            }
            if rows.len() != start {
                segment_keys.push(k);
                ends.push(rows.len() as i64);
            }
        }
        net(h, retire, output, &rows, &segment_keys, &ends, &pool[..retire.outs.len()], retire.ins.len(), &mut carried, |_, _, _| unreachable!("the rows are not at or before their key's time"));
        // Each key pends a time once, however many of its values carry it.
        let mut carried: Vec<&[u64]> = carried.chunks(w + 1).collect();
        carried.sort_unstable();
        carried.dedup();
        pend.extend(carried.into_iter().map(|entry| (T::from_coordinates(entry[1..].iter().copied()), idents[entry[0] as usize])));
        if blocks.is_empty() { return; }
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
    fn apply(&self, h: &mut Heap, retire: &Retire<T>, vals: impl ExactSizeIterator<Item = At>, diffs: Vec<Diff>, mut blocks: Vec<(usize, usize, At)>) -> (Handle, Vec<Diff>, Vec<(usize, usize, At)>) {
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
        let diffs = h.i64(diffs);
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
    fn replay(&self, h: &mut Heap, retire: &Retire<T>, idents: &[i64], input: &Rows<T>, output: &Rows<T>, owed: &[(i64, &T)], upper: &Antichain<T>, pool: &mut Vec<Handle>, shipped: &mut Shipped<T>, pend: &mut Vec<(T, i64)>) {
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
        fn name_all<T>(h: &Heap, live: &mut [Replay<T>], pool: &[Handle], asks: &[(usize, u64, At)]) -> Vec<u64> {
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
        let (mut live, loads): (Vec<Replay<T>>, Vec<_>) = (0..idents.len()).map(|label| {
            let ident = idents[label];
            let lo = owed.partition_point(|o| o.0 < ident);
            let owed = owed[lo..].iter().take_while(move |o| o.0 == ident).map(|o| o.1.clone());
            let mut novel: Vec<T> = input.of(label).filter(|&row| input.src[row].0 >= retire.prior).map(|row| input.times.get(row)).collect();
            novel.sort();
            novel.dedup();
            // The label's rows are next in the sorted order, by value.
            let (mut inputs, mut edits) = (Vec::new(), Vec::<(u64, T, Diff)>::new());
            for q in input.of(label) {
                let row = perm[q];
                if starts[q] { inputs.push(input.src[row]); }
                edits.push((inputs.len() as u64 - 1, input.times.get(row), input.diffs[row]));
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
}

/// Net the rows `select` of `held`, which are of one-time keys, by value. Each nonempty
/// segment has one key in `keys` and an exclusive end in `ends`, in ascending key order.
///
/// The rows' values are in `columns`, column `c` of a row being `columns[c - base]`. Each key's
/// rows are sorted by value, and each run of equal values is netted two ways. Its rows at or
/// before the key's time sum to the value's count there, and `value` receives each count that is
/// not zero, with the key and one row of the value: a key at a time, values ascending. Its other
/// rows are netted by their joins with the key's time, and each join that does not net to zero
/// goes to `carried`, as the key and then the join's coordinates.
fn net<T: ColTime>(h: &mut Heap, retire: &Retire<T>, held: &Held, select: &[usize], keys: &[usize], ends: &[i64], columns: &[Handle], base: usize, carried: &mut Vec<u64>, mut value: impl FnMut(usize, At, Diff)) {
    if select.is_empty() { return; }
    let w = retire.width;
    debug_assert_eq!(keys.len(), ends.len());
    debug_assert!(keys.is_sorted());
    let (tags, offsets): (Vec<_>, Vec<_>) = select.iter().map(|&row| (held.at[row].0 - base, held.at[row].1)).unzip();
    let values = h.gather(&columns.iter().collect::<Vec<_>>(), &tags, &offsets);
    let (perm, starts) = h.sort_segments(&values, ends);
    h.release(values);
    // The current value's rows that are not at or before the key's time.
    let mut later: Vec<usize> = Vec::new();
    let joined = |row: usize| &held.joins[held.later[row] as usize * w..][..w];
    let (mut q, mut segment) = (0, 0);
    while q < perm.len() {
        if q == ends[segment] as usize { segment += 1; }
        let k = keys[segment];
        let first = held.at[select[perm[q]]];
        let mut count = 0i64;
        later.clear();
        loop {
            let row = select[perm[q]];
            if held.later[row] == BEFORE { count = count.wrapping_add(held.diffs[row]); } else { later.push(row); }
            q += 1;
            if q == perm.len() || starts[q] { break; }
        }
        if count != 0 { value(k, first, count); }
        if later.len() > 1 { later.sort_by(|a, b| joined(*a).cmp(joined(*b))); }
        let mut i = 0;
        while i < later.len() {
            let (row, mut diff) = (later[i], 0i64);
            while i < later.len() && joined(later[i]) == joined(row) {
                diff = diff.wrapping_add(held.diffs[later[i]]);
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
fn window_rows<T: ColTime>(h: &mut Heap, retire: &Retire<T>, in_found: &Matches, out_found: &Matches, window: Range<usize>, skip: &[bool], colliding: &[bool]) -> (Rows<T>, Rows<T>, Vec<usize>) {
    let chunks: Vec<&Pinned<T>> = retire.ins.iter().chain(&retire.outs).copied().collect();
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
        side.src.extend(rows.clone().map(|row| (chunk, row)));
        side.times.push_range(chunks[chunk].times(), rows.start, rows.end);
        corgi::with_ints!(chunks[chunk].diff_reader(), |read| side.diffs.extend(rows.map(read)));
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
        let description = Description::new(lower.clone(), upper.clone(), Antichain::from_elem(T::minimum()));
        (Some(Span::new(description, builder.done().map(Rc::new))), self.pending.frontier())
    }
}

impl<T: ColTime + Ord> CorgiReduceTactic<T> {
    /// Reduce the sorted identifiers in `keys` for this retirement.
    /// Append deferred work to `pend`. Return `None` if there were no updates
    /// before consolidation, otherwise return the consolidated chunk.
    #[allow(clippy::too_many_arguments)]
    fn retire_range(
        &self, source_batches: &[CBatch<T>], output_batches: &[CBatch<T>],
        novel: &[Pinned<T>], keys: &[i64], owed: &[(i64, &T)],
        lower: &Antichain<T>, upper: &Antichain<T>, pend: &mut Vec<(T, i64)>,
    ) -> Option<CorgiChunk<T>> {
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
        let since = Antichain::from_elem(self.since.clone());
        let as_of = !lower.elements().iter().all(|time| self.since.less_equal(time));
        let bounds: Vec<Vec<u64>> = upper.elements().iter().map(|time| time.coordinates().collect()).collect();
        let floor: Vec<u64> = if as_of { self.since.coordinates().collect() } else { Vec::new() };
        let width = ins.iter().chain(&outs).map(|chunk| chunk.times().width())
            .chain(bounds.iter().map(Vec::len)).chain(owed.iter().map(|o| o.1.coordinates().count())).fold(floor.len(), usize::max);
        let retire = Retire { ins, prior, outs, key_cols, sort_cols, read_cols, upper: bounds, floor, width };

        let (in_found, out_found) = (search(&retire.ins, keys), search(&retire.outs, keys));
        let mut rows_held = vec![0; keys.len()];
        for (key, rows) in in_found.iter().flatten() { rows_held[*key] += rows.len(); }

        // The pool of output values: the output chunks' own, then what each lambda call returns.
        let mut pool: Vec<Handle> = retire.outs.iter().map(|chunk| chunk.vals().import(&mut h)).collect();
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
            let one_time = self.one_time(&retire, &keys[window.clone()], &window, &in_found, &out_found, owed, &colliding);
            self.complete(&mut h, &retire, &keys[window.clone()], &one_time, &mut pool, &mut shipped, pend);
            // The rest have their rows collected, and are replayed.
            if one_time.is.contains(&false) {
                let (mut input, output, label_keys) = window_rows(&mut h, &retire, &in_found, &out_found, window, &one_time.is, &colliding);
                if as_of { input.times.advance_by(since.borrow(), input.times.len()); }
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
            sort_consolidate(&mut h, output_keys, vals, shipped.times, diffs)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;
    use timely::container::PushInto;
    use timely::progress::Timestamp;
    use differential_dataflow::consolidation::consolidate_updates;
    use differential_dataflow::operators::int_proxy::reduce::ProxyReduceTactic;
    use differential_dataflow::operators::int_proxy::vec_backend::VecReduceBackend;
    use differential_dataflow::operators::int_proxy::BackendFrontier;
    use differential_dataflow::trace::chunk::vec::VecChunk;
    use differential_dataflow::trace::cursor::Cursor;
    use differential_dataflow::trace::Navigable;
    use crate::ir::Time;
    use crate::parse::Reducer as Sugar;
    use crate::runtime::{chunk::{Key, forced}, fixtures as f};

    /// A key, a value, a time and a diff. The key `k` is held as `(k, 7k)`.
    type Row = (u64, (u64, u64), Time, Diff);
    /// A batch of DD's vector chunks, keyed by a hash: the reference tactic's storage.
    type VBatch<W> = Rc<ChunkBatch<VecChunk<u64, ((u64, u64), W), Time, Diff>>>;
    /// Output updates, netted: each key, value and time, as integers, with its diff.
    type Netted = BTreeMap<(Vec<u64>, Vec<u64>, Time), Diff>;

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
            let tactic = CorgiReduceTactic::new(Reducer::Expr(lambda), limit, shape.clone(), Time::minimum());
            assert_eq!(tactic.project_values, expected, "{body}, limit={limit:?}");
        }
        let tactic = CorgiReduceTactic::new(Reducer::Expr(Sugar::Count.lambda()), None, shape, Time::minimum());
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
    fn batch(rows: &[&Row], forged: bool) -> Option<CBatch<Time>> {
        if rows.is_empty() { return None; }
        let pairs = |pair: fn(&Row) -> (u64, u64)| f::product(vec![ints(rows.iter().map(|r| pair(r).0)), ints(rows.iter().map(|r| pair(r).1))]);
        let keys = pairs(|r| (r.0, r.0 * 7));
        let keys = if forged { Key::with_hashes(keys, rows.iter().map(|r| (r.0 % 2) as i64)) } else { Key::admit(keys) };
        let chunk = forced(keys, pairs(|r| r.1), rows.iter().map(|r| r.2.clone()).collect(), rows.iter().map(|r| r.3).collect());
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
                    let mut direct = CorgiReduceTactic::new(reducer.clone(), limit, (shape.clone(), shape.clone()), since.clone());
                    let direct = drive(&mut direct, retires.iter().map(|(novel, upper)| (batch(novel, forged), upper.clone())).collect(), |batch: CBatch<Time>| {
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
