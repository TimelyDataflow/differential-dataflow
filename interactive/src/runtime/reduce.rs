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
//!      keys = the keys of the novel rows and of owed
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
//!      [call: sort by time ∨ seed, within each (key, value)]
//!      sum diffs per (key, value, time ∨ seed); pend (time ∨ seed, key) for each nonzero sum
//!      [call: sort by (key, time ∨ seed)]: each key pends a time once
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
//!      pending.insert(all pends)
//!      [call: sort by (key, value, time)], sum diffs, drop zeros: the output batch, maybe empty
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
//! * Kind (a) gathers its rows' times into columns, as they are read, and compares and joins
//!   them a lane at a time: its seeds, its rows tested against their keys' times, and the joins
//!   of its later rows. It builds a time value only for each time it pends. It is exact: step 4
//!   drops a pend whose rows cancel.
//! * Kind (b) goes through its times in order once, keeping a running sum per value and
//!   compacting as it goes. That is [`Sweep`], which is exact, and is the reference: see the
//!   recipe in DD's `int_proxy::reduce`. This is where a time value is built for each row: the
//!   sweep takes them. The key's row locations, times and diffs are first copied into columns,
//!   and its novel times are made distinct on those columns, by one sort for all keys.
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
//! * A round makes one lambda call for all replayed keys, so there are as many calls as the
//!   longest replay has times.

use std::ops::Range;
use std::rc::Rc;

use timely::progress::Antichain;

use differential_dataflow::operators::int_proxy::pending::Pending;
use differential_dataflow::operators::int_proxy::reduce::Sweep;
use differential_dataflow::operators::reduce::ReduceTactic;
use differential_dataflow::trace::chunk::ChunkBatch;
use differential_dataflow::trace::{Description, Span};

use corgi::arrange::{equal_idx, gather_lanes, sort_blocks};
use corgi::{Bounds, Demand, Graph, NumOp, Shape, Value as CValue};

use crate::ir::{Diff, Reducer};
use crate::lambda::compile_reduce;
use crate::runtime::chunk::{colliding_keys, columns_to_batch, consolidate_runs, ident, key_ids, key_is_hashed, recover_key, recover_key_ref, CorgiChunk};
use crate::runtime::col_times::{beyond_lanes, frontier_lanes, held_coordinates, less_equal_bound, ColTime, ColTimes, TimesBuilder};
use crate::runtime::search::matching_ranges;

type CBatch<T> = Rc<ChunkBatch<CorgiChunk<T, Diff>>>;

/// A `(column, row)`.
type At = (usize, usize);

/// The rows `refs` names, each a `(column, row)` of `columns`, as one column.
fn gather_refs(columns: &[CValue], refs: impl Iterator<Item = (usize, usize)>) -> CValue {
    let srcs: Vec<Option<&CValue>> = columns.iter().map(Some).collect();
    let (tags, offs): (Vec<usize>, Vec<usize>) = refs.unzip();
    gather_lanes(&srcs, &tags, &offs)
}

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
fn search<T: ColTime>(chunks: &[&CorgiChunk<T, Diff>], keys: &[i64]) -> Matches {
    let mut scratch = Vec::new();
    chunks.iter().map(|chunk| {
        let mut found = Vec::new();
        if chunk.diffs().is_empty() { return found; }
        matching_ranges(keys, ident(chunk.keys()), &mut scratch, &mut found);
        found
    }).collect()
}

fn chunks_of<T>(batches: &[CBatch<T>]) -> Vec<&CorgiChunk<T, Diff>>
where
    T: ColTime,
{
    batches.iter().flat_map(|b| b.chunks.iter()).collect()
}

/// A retire's keys, ascending: those the novel batches touch, and the `changed` set the harness
/// supplies.
fn retire_keys<T: ColTime>(novel_chunks: &[&CorgiChunk<T, Diff>], changed: &[i64]) -> Vec<i64> {
    let mut keys: Vec<i64> = novel_chunks.iter().flat_map(|chunk| key_ids(chunk.keys())).chain(changed.iter().copied()).collect();
    keys.sort_unstable();
    keys.dedup();
    keys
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
    /// Times are read and written at this many lanes, the scope's.
    width: usize,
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

/// The output rows of a retire, as coordinates until the batch is built.
struct Shipped<T> { keys: Vec<At>, vals: Vec<At>, times: TimesBuilder<T>, diffs: Vec<Diff> }

/// The times due at a retire: the distinct times, as a column and as DD holds them, and each
/// `(key identifier, index of its time)`, ascending.
struct Owed<'a, T> {
    times: ColTimes<T>,
    owned: &'a [T],
    rows: &'a [(i64, usize)],
}

impl<T> Owed<'_, T> {
    /// The rows of the identifiers `idents`, which ascend: per identifier, its rows' range.
    fn ranges(&self, idents: &[i64]) -> Vec<Range<usize>> {
        let mut at = self.rows.partition_point(|o| o.0 < idents.first().copied().unwrap_or(i64::MAX));
        idents.iter().map(|&ident| {
            let start = at;
            while at < self.rows.len() && self.rows[at].0 == ident { at += 1; }
            start..at
        }).collect()
    }
}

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
    /// The retire's upper bound, its elements as `width` coordinates, less any that no time
    /// reaches.
    upper: Vec<Vec<i64>>,
    /// The time an input row is read as of, as `width` coordinates; empty when rows read as stored.
    floor: Vec<i64>,
    /// The coordinates of every time here, the scope's width.
    width: usize,
    /// Each chunk's time lanes as it stores them, the input then the output chunks. The input
    /// chunks may be of an arrangement from an enclosing scope, with fewer lanes than `width`;
    /// a lane they lack is zero.
    stored: Vec<Vec<&'a [i64]>>,
}

impl<T: ColTime> Retire<'_, T> {
    /// The chunk a row's `(column, row)` names: the input chunks, then the output chunks.
    fn chunk(&self, column: usize) -> &CorgiChunk<T, Diff> {
        if column < self.ins.len() { self.ins[column] } else { self.outs[column - self.ins.len()] }
    }
    /// The times of the input chunks' rows (`input`), or the output chunks', each row `offsets[i]`
    /// of chunk `tags[i]`, as they are read: one gather, at the scope's width, and an input row
    /// joined with the floor. The input chunks may be of an arrangement from an enclosing scope,
    /// narrower; they are read at the scope's width.
    fn times(&self, input: bool, tags: &[usize], offsets: &[usize]) -> ColTimes<T> {
        let chunks = if input { &self.ins } else { &self.outs };
        let columns: Vec<&ColTimes<T>> = chunks.iter().map(|chunk| chunk.times()).collect();
        let mut times = ColTimes::gather_from(&columns, tags, offsets).padded(self.width);
        if input && !self.floor.is_empty() { times.join_constant(&self.floor); }
        times
    }
    /// For each row of `times`, whether it is at or beyond the upper bound.
    fn beyond(&self, times: &ColTimes<T>) -> Vec<bool> {
        beyond_lanes(&times.lanes(), &self.upper)
    }
}

/// The part of one chunk's matches that is of the keys `window`.
fn part<'a>(found: &'a [(usize, Range<usize>)], window: &Range<usize>) -> &'a [(usize, Range<usize>)] {
    &found[found.partition_point(|m| m.0 < window.start)..found.partition_point(|m| m.0 < window.end)]
}

/// One side's rows for the window's one-time candidates, key by key and in chunk order.
struct Held<T> {
    /// Key `k` has rows `starts[k]..starts[k + 1]`.
    starts: Vec<usize>,
    at: Vec<At>,
    diffs: Vec<Diff>,
    /// For a row at or before its key's time, `BEFORE`. For any other, the row of `joins` that
    /// holds the join of its time with its key's.
    later: Vec<u32>,
    joins: ColTimes<T>,
}

/// Marks a row at or before its key's time.
const BEFORE: u32 = u32::MAX;

/// The window's one-time keys.
struct OneTime<T> {
    is: Vec<bool>,
    /// Each key's time: its first seed's, which is every seed's for a one-time key.
    times: ColTimes<T>,
    input: Held<T>,
    output: Held<T>,
}

impl<T: ColTime> Held<T> {
    /// The rows that the input chunks (`input`) or the output chunks hold for the window's
    /// candidates, those `is` marks; chunk `c` of `found` is chunk `c` of its side.
    ///
    /// The rows of chunks before `novel` are tested against their key's time, in `times`: each
    /// run of a key's rows in a chunk is compared, lane by lane, with the key's time, where the
    /// chunk stores it. A row read as of the floor is at or before the key's time when its stored
    /// time and the floor both are. The rows not at or before it have their times gathered, as
    /// they are read, and joined with their keys'; a row whose join is not at or beyond the upper
    /// bound ends its key's candidacy. Later chunks hold novel rows, which are at their key's time.
    fn new(retire: &Retire<T>, found: &Matches, input: bool, novel: usize, window: &Range<usize>, is: &mut [bool], times: &ColTimes<T>) -> Self {
        // Rows are named by `(column, row)`, the input chunks' columns first.
        let base = if input { 0 } else { retire.ins.len() };
        // Candidacies end as rows are tested; the keys whose rows are held are fixed first.
        let read = is.to_vec();
        let mut starts = vec![0; window.len() + 1];
        for (key, rows) in found.iter().flat_map(|found| part(found, window)) {
            if read[key - window.start] { starts[key - window.start + 1] += rows.len(); }
        }
        for k in 0..window.len() { starts[k + 1] += starts[k]; }
        let mut next = starts.clone();
        let total = starts[window.len()];
        let (mut at, mut diffs) = (vec![(0, 0); total], vec![0; total]);
        let key_lanes = times.lanes();
        let floor = if input { &retire.floor[..] } else { &[] };
        let (mut bound, mut before) = (vec![0; retire.width], Vec::new());
        // The rows not at or before their key's time: where each is held, its chunk and row, and
        // its key.
        let (mut after, mut tags, mut offsets, mut keys) = (Vec::new(), Vec::new(), Vec::new(), Vec::new());
        for (chunk, found) in found.iter().enumerate() {
            let held = retire.chunk(base + chunk);
            let stored = &retire.stored[base + chunk];
            for (key, rows) in part(found, window) {
                let k = key - window.start;
                if !read[k] { continue; }
                let to = next[k];
                next[k] += rows.len();
                diffs[to..next[k]].copy_from_slice(&held.diffs()[rows.clone()]);
                for (to, row) in (to..next[k]).zip(rows.clone()) { at[to] = (base + chunk, row); }
                if chunk >= novel { continue; }
                // Most runs are at or before their key's time whole; look before listing rows.
                let floor_before = floor.iter().zip(&key_lanes).all(|(&f, lane)| f <= lane[k]);
                let all_before = stored.iter().zip(&key_lanes).all(|(lane, key_lane)| lane[rows.clone()].iter().all(|&x| x <= key_lane[k]));
                if floor_before && all_before { continue; }
                for (b, lane) in bound.iter_mut().zip(&key_lanes) { *b = lane[k]; }
                before.resize(rows.len(), true);
                less_equal_bound(stored, rows.clone(), &bound, &mut before);
                for (i, row) in rows.clone().enumerate() {
                    if floor_before && before[i] { continue; }
                    after.push(to + i);
                    tags.push(chunk);
                    offsets.push(row);
                    keys.push(k);
                }
            }
        }
        let mut later = vec![BEFORE; total];
        let mut joins = ColTimes::default();
        if !after.is_empty() {
            joins = retire.times(input, &tags, &offsets);
            joins.join(&times.gather(&keys));
            let beyond = retire.beyond(&joins);
            for (index, &row) in after.iter().enumerate() {
                later[row] = index as u32;
                if !beyond[index] { is[keys[index]] = false; }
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
    /// A reduce of input of these key and value shapes, read as of `since`, with times of `width`
    /// lanes. The reducer compiles here; a type error is a panic with corgi's message, which
    /// install's type check keeps from being reached.
    pub(crate) fn new(reducer: Reducer, limit: Option<usize>, (kshape, vshape): (Shape, Shape), since: T, width: usize) -> Self {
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
        CorgiReduceTactic { graph: narrowed.graph, reads: Reads::new(narrowed.input, &input), project_values, limit, since, width, pending: Pending::default(), budget: 1 << 20 }
    }

    /// The window's one-time keys, with their rows.
    ///
    /// A key is one-time when its owed times and its novel rows' times are one time `t`, not at or
    /// beyond the upper bound, and each of its other rows is at or before `t` or joins with `t` to
    /// a time at or beyond the bound. It is then evaluated once, at `t`. An identifier that holds
    /// several real keys is not treated as one-time.
    ///
    /// A key's time is its first seed, gathered into one column for all keys. Each seed is
    /// compared with it lane by lane: a run of novel rows where its chunk stores it, and an owed
    /// time where the column of due times holds it. Nothing builds a time.
    fn one_time(&self, retire: &Retire<T>, idents: &[i64], window: &Range<usize>, in_found: &Matches, out_found: &Matches, owed: &Owed<T>, colliding: &[bool]) -> OneTime<T> {
        let keys = idents.len();
        // Each key's time is its first seed: its first novel row's, as read, or else its first
        // owed time. Every key has one, as the retire's keys are those of the novel rows and of
        // the owed times.
        let mut first: Vec<Option<At>> = vec![None; keys];
        for (chunk, found) in in_found.iter().enumerate().skip(retire.prior) {
            for (key, rows) in part(found, window) { first[key - window.start].get_or_insert((chunk, rows.start)); }
        }
        let ranges = owed.ranges(idents);
        let (novel_tags, novel_offsets): (Vec<usize>, Vec<usize>) = first.iter().flatten().copied().unzip();
        let owed_first: Vec<usize> = (0..keys).filter(|&k| first[k].is_none()).map(|k| {
            owed.rows.get(ranges[k].start).filter(|_| !ranges[k].is_empty()).expect("a retire's key without a novel row or an owed time").1
        }).collect();
        let (mut novel_at, mut owed_at) = (0, 0);
        let (tags, offsets): (Vec<usize>, Vec<usize>) = first.iter().map(|first| match first {
            Some(_) => { novel_at += 1; (0, novel_at - 1) }
            None => { owed_at += 1; (1, owed_at - 1) }
        }).unzip();
        let times = ColTimes::gather_from(&[&retire.times(true, &novel_tags, &novel_offsets), &owed.times.gather(&owed_first)], &tags, &offsets);
        // A key has one seed when every seed equals its time, lane by lane: each run of its novel
        // rows where a chunk stores it, each joined with the floor, and each owed time.
        let mut one = vec![true; keys];
        let key_lanes = times.lanes();
        let floor = |j: usize| retire.floor.get(j).copied().unwrap_or(0);
        for (chunk, found) in in_found.iter().enumerate().skip(retire.prior) {
            let stored = &retire.stored[chunk];
            for (key, rows) in part(found, window) {
                let k = key - window.start;
                for (j, key_lane) in key_lanes.iter().enumerate() {
                    let (bound, floor) = (key_lane[k], floor(j));
                    one[k] &= match stored.get(j) {
                        Some(lane) => lane[rows.clone()].iter().all(|&x| x.max(floor) == bound),
                        None => floor == bound,
                    };
                }
            }
        }
        let owed_lanes = owed.times.lanes();
        for k in 0..keys {
            for o in &owed.rows[ranges[k].clone()] {
                one[k] &= owed_lanes.iter().zip(&key_lanes).all(|(lane, key_lane)| lane[o.1] == key_lane[k]);
            }
        }
        let beyond = retire.beyond(&times);
        let mut is: Vec<bool> = (0..keys).map(|k| one[k] && !colliding.get(k).copied().unwrap_or(false) && !beyond[k]).collect();
        let input = Held::new(retire, in_found, true, retire.prior, window, &mut is, &times);
        let output = Held::new(retire, out_found, false, usize::MAX, window, &mut is, &times);
        OneTime { is, times, input, output }
    }

    /// Evaluate the window's one-time keys, each at its time, out of the chunks: one lambda call
    /// for all of them, their output at or before their times retracted, and the joins of their
    /// later rows with their times sent to `pend`.
    ///
    /// What the lambda returns is shipped beside the retractions; sealing the batch nets the two.
    fn complete(&self, retire: &Retire<T>, idents: &[i64], keys: &OneTime<T>, pool: &mut Vec<CValue>, shipped: &mut Shipped<T>, pend: &mut Vec<(T, i64)>) {
        let OneTime { is, times, input, output } = keys;
        let limit = self.limit.unwrap_or(usize::MAX);
        // The key of each row shipped here, whose time the row takes.
        let mut at_key = Vec::new();
        // The lambda's lists: values where the chunks hold them, their diffs, and per list its
        // key, its end, and a row holding the key.
        let (mut vals, mut diffs, mut blocks) = (Vec::<At>::new(), Vec::<Diff>::new(), Vec::<(usize, usize, At)>::new());
        // Rows to net by value, with their keys. The times they carry, each a key and a row of
        // its side's joins.
        let (mut rows, mut labels) = (Vec::<usize>::new(), Vec::<u64>::new());
        let (mut carried_in, mut carried_out) = (Vec::new(), Vec::new());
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
        net(input, &rows, &labels, &retire.sort_cols, 0, &mut carried_in, |k, at, count| {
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
                    shipped.keys.push(at);
                    shipped.vals.push((at.0 - retire.ins.len(), at.1));
                    shipped.diffs.push(output.diffs[row].wrapping_neg());
                    at_key.push(k);
                } else {
                    rows.push(row);
                    labels.push(k as u64);
                }
            }
        }
        net(output, &rows, &labels, &pool[..retire.outs.len()], retire.ins.len(), &mut carried_out, |_, _, _| unreachable!("the rows are not at or before their key's time"));
        pend_carried(idents, [(&input.joins, carried_in), (&output.joins, carried_out)], pend);
        if !blocks.is_empty() {
            let (out_vals, out_diffs, blocks) = self.apply(retire, vals.into_iter(), diffs, blocks);
            let (column, mut row) = (pool.len(), 0);
            pool.push(out_vals);
            for (k, end, key) in blocks {
                shipped.keys.extend(std::iter::repeat_n(key, end - row));
                shipped.vals.extend((row..end).map(|row| (column, row)));
                at_key.extend(std::iter::repeat_n(k, end - row));
                row = end;
            }
            shipped.diffs.extend(out_diffs);
        }
        if !at_key.is_empty() {
            let shipped_times = times.gather(&at_key);
            shipped.times.push_lanes(&shipped_times.lanes(), 0, shipped_times.len());
        }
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

    /// Evaluate a window's labels, each through a [`Sweep`], a round at a time: every label's
    /// next time at once.
    fn replay(&self, retire: &Retire<T>, idents: &[i64], input: &Rows<T>, output: &Rows<T>, owed: &Owed<T>, upper: &Antichain<T>, pool: &mut Vec<CValue>, shipped: &mut Shipped<T>, pend: &mut Vec<(T, i64)>) {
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
        let rows: Vec<(usize, usize)> = (0..idents.len()).flat_map(|label| input.of(label).map(move |row| (label, row))).collect();
        let (perm, groups) = if rows.is_empty() { (Vec::new(), Vec::new()) } else {
            let indexes: Vec<u64> = rows.iter().map(|row| row.0 as u64).collect();
            sort_blocks(&indexes, &gather_refs(&retire.sort_cols, rows.iter().map(|row| input.src[row.1])))
        };
        // Each label's novel times, distinct and ascending: one sort of every label's novel rows
        // by time, and a time built for each distinct one, as the sweep takes them.
        let novel_rows: Vec<&(usize, usize)> = rows.iter().filter(|row| input.src[row.1].0 >= retire.prior).collect();
        let mut novel_times: Vec<Vec<T>> = vec![Vec::new(); idents.len()];
        if !novel_rows.is_empty() {
            let labels: Vec<u64> = novel_rows.iter().map(|row| row.0 as u64).collect();
            let times = input.times.gather(&novel_rows.iter().map(|row| row.1).collect::<Vec<_>>());
            let (order, equal) = sort_blocks(&labels, &times.value());
            for q in 0..order.len() {
                if q == 0 || equal[q] != equal[q - 1] { novel_times[novel_rows[order[q]].0].push(times.get(order[q])); }
            }
        }
        let owed_ranges = owed.ranges(idents);
        let mut q = 0;
        let (mut live, loads): (Vec<Replay<T>>, Vec<_>) = novel_times.into_iter().enumerate().map(|(label, novel)| {
            let ident = idents[label];
            let owed = owed.rows[owed_ranges[label].clone()].iter().map(|o| owed.owned[o.1].clone());
            // The label's rows are next in the sorted order, by value.
            let (mut inputs, mut edits) = (Vec::new(), Vec::<(u64, T, Diff)>::new());
            while q < perm.len() && rows[perm[q]].0 == label {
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
            // The sweep reads each value's edits together; it orders a value's edits by time itself.
            history.sort_by_key(|edit: &(u64, T, Diff)| edit.0);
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
                for change in current.iter_mut() { change.1 = change.1.wrapping_neg(); }
                if blocks.get(block).is_some_and(|b| b.0 == index) {
                    let end = blocks[block].1;
                    for row in row..end { current.push((names[row], diffs[row])); }
                    (block, row) = (block + 1, end);
                }
                consolidate_wrapping(&mut current);
                shipped.keys.extend(std::iter::repeat_n(replay.key, current.len()));
                shipped.vals.extend(current.iter().map(|&(name, _)| replay.outputs[name as usize]));
                shipped.times.push_repeated(&at, current.len());
                shipped.diffs.extend(current.iter().map(|&(_, diff)| diff));
                replay.sweep.commit(&at, current.iter().copied());
                replay.at = replay.sweep.next_crossing(upper, &mut pended);
                pend.extend(pended.drain(..).map(|time| (time, replay.ident)));
            }
        }
    }
}

/// Net the rows `select` of `held`, which are of one-time keys, by value; `labels` holds each
/// row's key and ascends.
///
/// The rows' values are in `columns`, column `c` of a row being `columns[c - base]`. One sort
/// orders each key's rows by value, and each run of equal values is netted two ways. Its rows at
/// or before the key's time sum to the value's count there, and `value` receives each count that
/// is not zero, with the key and one row of the value: a key at a time, values ascending. Its
/// other rows are netted by their joins with the key's time, ordered by a second sort within each
/// run, and each join that does not net to zero goes to `carried`, as the key and the row of
/// `held.joins` that holds the join.
fn net<T>(held: &Held<T>, select: &[usize], labels: &[u64], columns: &[CValue], base: usize, carried: &mut Vec<(u64, usize)>, mut value: impl FnMut(usize, At, Diff)) {
    if select.is_empty() { return; }
    let (perm, groups) = sort_blocks(labels, &gather_refs(columns, select.iter().map(|&row| (held.at[row].0 - base, held.at[row].1))));
    let diffs: Vec<Diff> = select.iter().map(|&row| held.diffs[row]).collect();
    let (before, after): (Vec<usize>, Vec<usize>) = (0..perm.len()).partition(|&q| held.later[select[perm[q]]] == BEFORE);
    let runs = |positions: &[usize]| -> (Vec<usize>, Vec<u64>) { positions.iter().map(|&q| (perm[q], groups[q])).unzip() };
    let (rows, values) = runs(&before);
    let (rows, counts) = consolidate_runs(&rows, &values, &diffs);
    for (row, count) in rows.into_iter().zip(counts) { value(labels[row] as usize, held.at[select[row]], count); }
    if after.is_empty() { return; }
    // The later rows, in value order, and their joins; equal joins of a value are summed.
    let (rows, values) = runs(&after);
    let joins: Vec<usize> = rows.iter().map(|&row| held.later[select[row]] as usize).collect();
    let (order, equal) = sort_blocks(&values, &held.joins.gather(&joins).value());
    let later_diffs: Vec<Diff> = rows.iter().map(|&row| diffs[row]).collect();
    let (kept, _) = consolidate_runs(&order, &equal, &later_diffs);
    carried.extend(kept.into_iter().map(|i| (labels[rows[i]], joins[i])));
}

/// Pend each time a key's later rows carry, once however many of its values carry it: per side,
/// its joins and the `(key, row of the joins)` it carries. The keys are indexes into `idents`.
/// The distinct pairs are found by one sort of the keys with the joins; each is built as a time
/// for [`Pending`].
fn pend_carried<T: ColTime>(idents: &[i64], sides: [(&ColTimes<T>, Vec<(u64, usize)>); 2], pend: &mut Vec<(T, i64)>) {
    let (mut keys, mut tags, mut offsets) = (Vec::new(), Vec::new(), Vec::new());
    for (side, (_, carried)) in sides.iter().enumerate() {
        for &(key, row) in carried {
            keys.push(key as i64);
            tags.push(side);
            offsets.push(row);
        }
    }
    if keys.is_empty() { return; }
    let times = ColTimes::gather_from(&[sides[0].0, sides[1].0], &tags, &offsets);
    let (order, equal) = sort_blocks(&[], &CValue::Prod(vec![CValue::i64(keys.clone()), times.value()]));
    for q in 0..order.len() {
        if q == 0 || equal[q] != equal[q - 1] { pend.push((times.get(order[q]), idents[keys[order[q]] as usize])); }
    }
}

/// Sum the diffs of equal names, wrapping, and drop those that sum to zero; the names ascend.
fn consolidate_wrapping(changes: &mut Vec<(u64, Diff)>) {
    changes.sort_unstable_by_key(|change| change.0);
    let mut kept = 0;
    for i in 0..changes.len() {
        if kept > 0 && changes[kept - 1].0 == changes[i].0 {
            changes[kept - 1].1 = changes[kept - 1].1.wrapping_add(changes[i].1);
        } else {
            if kept > 0 && changes[kept - 1].1 == 0 { kept -= 1; }
            changes[kept] = changes[i];
            kept += 1;
        }
    }
    if kept > 0 && changes[kept - 1].1 == 0 { kept -= 1; }
    changes.truncate(kept);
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
        side.diffs.extend_from_slice(&chunks[chunk].diffs()[rows]);
    }
    input.starts.push(input.src.len());
    output.starts.push(output.src.len());
    // Each side's times, as they are read, in one gather.
    for (side, base, is_input) in [(&mut input, 0, true), (&mut output, retire.ins.len(), false)] {
        let (tags, offsets): (Vec<usize>, Vec<usize>) = side.src.iter().map(|&(chunk, row)| (chunk - base, row)).unzip();
        side.times = retire.times(is_input, &tags, &offsets);
    }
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
        let width = self.width;
        let owed = Owed { times: ColTimes::from_times(&due.times, width), owned: &due.times, rows: &due.rows };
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
        let as_of = !lower.elements().iter().all(|time| self.since.less_equal(time));
        let floor = if as_of { held_coordinates(&self.since, width) } else { Vec::new() };
        let stored = ins.iter().chain(&outs).map(|chunk| chunk.times().lanes()).collect();
        let retire = Retire { ins, prior, outs, key_cols, sort_cols, read_cols, upper: frontier_lanes(upper.borrow(), width), floor, width, stored };

        let mut changed: Vec<i64> = owed.rows.iter().map(|o| o.0).collect();
        changed.dedup();
        let keys = retire_keys(&novel, &changed);
        let (in_found, out_found) = (search(&retire.ins, &keys), search(&retire.outs, &keys));
        let mut rows_held = vec![0; keys.len()];
        for (key, rows) in in_found.iter().flatten() { rows_held[*key] += rows.len(); }

        // The pool of output values: the output chunks' own, then what each lambda call returns.
        let mut pool: Vec<CValue> = retire.outs.iter().map(|chunk| chunk.vals().clone()).collect();
        let mut shipped = Shipped { keys: Vec::new(), vals: Vec::new(), times: TimesBuilder::new(width), diffs: Vec::new() };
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
            // The rest have their rows collected, and are replayed.
            if one_time.is.contains(&false) {
                let (input, output, label_keys) = window_rows(&retire, &in_found, &out_found, window, &one_time.is, &colliding);
                let idents: Vec<i64> = label_keys.iter().map(|&key| keys[start + key]).collect();
                self.replay(&retire, &idents, &input, &output, &owed, upper, &mut pool, &mut shipped, &mut pend);
            }
            start = end;
        }

        self.pending.insert(pend);
        // A one-time key's output is shipped beside its retractions, so the rows may net to nothing.
        let batch = (!shipped.diffs.is_empty()).then(|| {
            let keys = gather_refs(&retire.key_cols, shipped.keys.into_iter());
            columns_to_batch(keys, gather_refs(&pool, shipped.vals.into_iter()), shipped.times.finish(), shipped.diffs)
        }).filter(|batch| !batch.chunks.is_empty()).map(Rc::new);
        let description = Description::new(lower.clone(), upper.clone(), Antichain::from_elem(T::minimum()));
        (Some(Span::new(description, batch)), self.pending.frontier())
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
    use crate::runtime::chunk::present_key;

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
            let tactic = CorgiReduceTactic::new(Reducer::Expr(lambda), limit, shape.clone(), Time::minimum(), 1);
            assert_eq!(tactic.project_values, expected, "{body}, limit={limit:?}");
        }
        let tactic = CorgiReduceTactic::new(Reducer::Expr(Sugar::Count.lambda()), None, shape, Time::minimum(), 1);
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
        let columns = CValue::Prod(vec![
            CValue::int(rows.iter().map(|r| r.0)),
            CValue::List(ends.into(), Box::new(CValue::int(rows.iter().flat_map(|r| r.1.iter().copied())))),
        ]);
        let (perm, _) = sort_blocks(&vec![0; rows.len()], &columns);
        let actual: Vec<_> = perm.into_iter().map(|i| rows[i].clone()).collect();
        rows.sort();
        assert_eq!(actual, rows);
    }

    fn ints(xs: impl Iterator<Item = u64>) -> CValue { CValue::i64(xs.map(|x| x as i64).collect()) }

    /// The rows of a column of `Int` leaves, products of them, or units, as vectors.
    fn rows_of(col: &CValue) -> Vec<Vec<u64>> {
        let fields: Vec<Vec<i64>> = match col {
            CValue::Unit(_) => Vec::new(),
            CValue::Prod(fields) => fields.iter().map(|field| field.as_i64("rows_of").unwrap().into_owned()).collect(),
            leaf => vec![leaf.as_i64("rows_of").unwrap().into_owned()],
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
        (0..count).map(|_| (next(keys), (next(3), next(3)), Time::new([next(3), next(side), next(side)].into_iter().collect()), [1, -1, 2][next(3) as usize])).collect()
    }

    /// One batch of the rows, with keys `(k, 7k)` identified by their hash, or forged to `k % 2`.
    fn batch(rows: &[&Row], forged: bool) -> Option<CBatch<Time>> {
        if rows.is_empty() { return None; }
        let pairs = |pair: fn(&Row) -> (u64, u64)| CValue::Prod(vec![ints(rows.iter().map(|r| pair(r).0)), ints(rows.iter().map(|r| pair(r).1))]);
        let keys = pairs(|r| (r.0, r.0 * 7));
        let keys = if forged { CValue::Prod(vec![ints(rows.iter().map(|r| r.0 % 2)), keys]) } else { present_key(keys) };
        let chunk = CorgiChunk::from_columns(keys, pairs(|r| r.1), ColTimes::from_times(rows.iter().map(|r| &r.2), 3), rows.iter().map(|r| r.3).collect());
        Some(Rc::new(ChunkBatch::new(vec![chunk])))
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
                        let novel = rows.iter().filter(|r| r.2.iter().next().copied().unwrap_or(0).max(late as u64) == outer).collect();
                        (novel, if outer == 2 { Antichain::new() } else { Antichain::from_elem(crate::server::host_time(outer + 1)) })
                    }).collect();
                    // Drive a tactic through the retires, holding what it asks and what the next
                    // input needs, and report what each ships and the frontier it returns.
                    fn drive<B1: Clone, B2: Clone>(
                        tactic: &mut dyn ReduceTactic<Time, B1, B2>,
                        inputs: Vec<(Option<B1>, Antichain<Time>)>,
                        read: impl Fn(&B2) -> Netted,
                    ) -> Vec<(Netted, Antichain<Time>)> {
                        let (mut source, mut output, mut results) = (Vec::new(), Vec::new(), Vec::new());
                        let mut held = Antichain::from_elem(Time::minimum());
                        let mut lower = held.clone();
                        for (input, upper) in inputs {
                            let input: Vec<B1> = input.into_iter().collect();
                            let (span, frontier) = tactic.retire(source.clone(), output.clone(), input.clone(), &lower, &upper, &held);
                            let mut shipped = Netted::new();
                            if let Some(batch) = span.and_then(|span| span.inner) {
                                for (row, diff) in read(&batch) { *shipped.entry(row).or_insert(0) += diff; }
                                output.push(batch);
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
                    let mut direct = CorgiReduceTactic::new(reducer.clone(), limit, (shape.clone(), shape.clone()), since.clone(), 3);
                    let direct = drive(&mut direct, retires.iter().map(|(novel, upper)| (batch(novel, forged), upper.clone())).collect(), |batch: &CBatch<Time>| {
                        let mut rows = Netted::new();
                        for chunk in batch.chunks.iter() {
                            let (keys, vals) = (rows_of(&recover_key(chunk.keys())), rows_of(chunk.vals()));
                            for i in 0..chunk.diffs().len() { *rows.entry((keys[i].clone(), vals[i].clone(), chunk.times().get(i))).or_insert(0) += chunk.diffs()[i]; }
                        }
                        rows
                    });
                    let logic = move |_key: &(u64, u64), input: &[((u64, u64), Diff)], current: &mut Vec<(Vec<u64>, Diff)>, updates: &mut Vec<(Vec<u64>, Diff)>| {
                        if !input.is_empty() { updates.extend(wanted(input)); }
                        updates.extend(current.iter().map(|(value, diff)| (value.clone(), -diff)));
                    };
                    let mut reference = ProxyReduceTactic::new(BackendFrontier::new(VecReduceBackend::new(logic), Antichain::from_elem(since.clone())));
                    let reference = drive(&mut reference, retires.iter().map(|(novel, upper)| (vec_batch(novel, forged), upper.clone())).collect(), |batch: &VBatch<Vec<u64>>| {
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
                        rows
                    });
                    assert!(!reference[0].0.is_empty());
                    // Read late, no output is at a time before `since`.
                    assert!(!late || reference.iter().all(|(shipped, _)| shipped.keys().all(|(_, _, time)| timely::PartialOrder::less_equal(&since, time))));
                    assert_eq!(direct, reference, "{reducer:?}, rows={count}, forged={forged}, late={late}");
                }
                // Some keys here have several times in the first retire, and are replayed.
                let mut times = BTreeMap::<u64, std::collections::BTreeSet<&Time>>::new();
                for row in rows.iter().filter(|r| r.2.iter().next().copied().unwrap_or(0) == 0) { times.entry(row.0).or_default().insert(&row.2); }
                replayed |= times.values().any(|times| times.len() > 1);
            }
        }
        assert!(replayed);
    }
}
