//! The time column of an update batch. Like keys, values and diffs it lives in a
//! shared Corgi frame between operators and can be borrowed into a working heap.
//!
//! Every DDIR time is a product of nonnegative integers: the root coordinates, then one per
//! enclosing loop. A column is a product of `width` integers, one lane per coordinate, or a unit
//! when there are none. Lanes are read in place at the width they are stored.
//!
//! A scope fixes the width of the arrangements it builds. Rows entering from an outer scope keep
//! their narrower column, and [`Times::import`] presents it at the reader's width: the absent
//! coordinates are zero, each one's minimum, and a constant lane takes no storage.
//!
//! Corgi's order on these products is lexicographic, which is the timestamps' own `Ord`:
//! a `PointStamp` strips trailing zeros, and a shorter prefix sorts first just as zero padding does.
//! The partial order and the lattice operations are lane-wise, as a product of chains is distributive.
//! A timestamp is only built where DD wants one.

use std::sync::LazyLock;

use corgi::{Builder, CmpOp, Field, Graph, Handle, Heap, IntLane, IntReader, NumOp, OffsRef, Root, Shape, build, publish};
use timely::progress::{Antichain, frontier::AntichainRef};

use crate::coordinate::Coord;
use crate::ir::Time;
use super::EMPTY;
use super::diffs::pick;

/// A time's coordinates in order. Absent trailing coordinates are zero.
pub(crate) fn coordinates(time: &Time) -> Vec<i64> { time.iter().copied().map(i64::from).collect() }

/// The time with these coordinates. `new` strips trailing zeros, which is the canonical form.
pub(crate) fn from_coordinates(coords: impl Iterator<Item = i64>) -> Time {
    Time::new(coords.map(|x| Coord::try_from(x as u64).expect("a time coordinate is nonnegative")).collect())
}

/// One time per update. Cloning shares the frame with the original batch.
#[derive(Clone, PartialEq)]
pub struct Times(Root);

impl Default for Times {
    fn default() -> Self { Times(EMPTY.clone()) }
}

impl std::fmt::Debug for Times {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { self.to_vec().fmt(f) }
}

/// A column as wide as its widest time.
impl FromIterator<Time> for Times {
    fn from_iter<I: IntoIterator<Item = Time>>(iter: I) -> Self {
        let times: Vec<Time> = iter.into_iter().collect();
        Self::new(&times, times.iter().map(|time| time.len()).max().unwrap_or(0))
    }
}

impl Times {
    /// Owned times as a column of `width` lanes.
    pub fn new(times: &[Time], width: usize) -> Self {
        Self(build(|h| owned(h, times, width)).unwrap())
    }

    /// `rows` copies of one time.
    pub(crate) fn constant(time: &Time, width: usize, rows: usize) -> Self {
        Self(build(|h| constant(h, &coordinates(time), width, rows)).unwrap())
    }

    /// Validate lanes that each hold `rows` coordinates.
    pub fn from_lanes(lanes: Vec<Vec<u64>>, rows: usize) -> Result<Self, String> {
        assert!(lanes.iter().all(|lane| lane.len() == rows), "every lane must hold {rows} rows");
        for &x in lanes.iter().flatten() { Coord::try_from(x)?; }
        Ok(Self(build(|h| {
            let lanes = lanes.into_iter().map(|lane| h.i64(lane.into_iter().map(|x| x as i64).collect())).collect();
            product(h, lanes, rows)
        }).unwrap()))
    }

    pub(crate) fn from_frame(frame: Root) -> Self {
        let shape = frame.root().shape();
        assert!(shape == crate::shapes::time_shape(lanes_in(&shape)), "unexpected time shape {shape}");
        Self(frame)
    }

    pub fn len(&self) -> usize { self.0.len() }
    pub fn is_empty(&self) -> bool { self.0.is_empty() }
    pub fn frame(&self) -> &Root { &self.0 }

    /// The number of lanes.
    pub fn width(&self) -> usize { self.fields().count() }

    fn fields(&self) -> impl Iterator<Item = Field<'_>> { (0..).map_while(|j| self.0.root().child(j)) }

    /// Each lane, to read in place with [`corgi::with_ints!`].
    pub fn lanes(&self) -> Vec<IntReader<'_>> { self.fields().map(|lane| lane.int_reader()).collect() }

    /// The owned time at row `i`. Reserve for boundaries where DD wants a timestamp.
    pub fn get(&self, i: usize) -> Time {
        from_coordinates(self.lanes().into_iter().map(|lane| pick(lane, i)))
    }

    /// Materialize the whole column.
    pub fn to_vec(&self) -> Vec<Time> {
        let lanes: Vec<_> = self.fields().map(|lane| lane.ints()).collect();
        (0..self.len()).map(|i| from_coordinates(lanes.iter().map(|lane| lane[i]))).collect()
    }

    /// The coordinates, lane by lane.
    pub fn to_lanes(&self) -> Vec<Vec<u64>> {
        self.lanes().into_iter()
            .map(|lane| corgi::with_ints!(lane, |read| (0..lane.len()).map(|i| read(i) as u64).collect())).collect()
    }

    /// Borrow the column as `width` lanes.
    pub(crate) fn import<'h>(&'h self, h: &mut Heap<'h>, width: usize) -> Handle {
        let held = self.width();
        assert!(held <= width, "a time of {held} coordinates in a scope of {width}");
        if held == width { return self.0.import(h); }
        let mut lanes: Vec<_> = self.fields().map(|lane| lane.import(h)).collect();
        lanes.extend((held..width).map(|_| repeat(h, 0, self.len())));
        product(h, lanes, self.len())
    }

    pub(super) fn gather(h: &mut Heap, column: &Handle, rows: &[usize]) -> Self {
        let selected = h.gather_rows(column, rows);
        Self(publish(h, selected).unwrap())
    }

    pub(crate) fn publish(h: &mut Heap, column: Handle) -> Self { Self(publish(h, column).unwrap()) }

    /// The column at `width` lanes, shared if it has them already.
    pub(crate) fn widened(self, width: usize) -> Self {
        if self.width() == width { return self; }
        let mut h = Heap::new();
        let column = self.import(&mut h, width);
        Self::publish(&mut h, column)
    }

    /// The first `width` lanes, or `None` if some row has a later coordinate.
    pub(crate) fn narrowed(self, width: usize) -> Option<Self> {
        let extra = self.lanes().into_iter().skip(width).any(|lane| corgi::with_ints!(lane, |read| (0..lane.len()).any(|i| read(i) != 0)));
        if extra { return None; }
        Some(if self.width() <= width { self } else { self.results_in(Some(width), &[]).0 })
    }

    /// Each time joined with `floor`.
    pub(crate) fn advanced(&self, floor: &Time) -> Self {
        let mut h = Heap::new();
        let width = self.width().max(floor.len());
        let column = self.import(&mut h, width);
        let column = as_of(&mut h, column, &coordinates(floor));
        Self::publish(&mut h, column)
    }

    /// Keep the first `retain` lanes, then add `steps[j]` to lane `j`, where absent lanes start at
    /// zero. A row that overflows has no result, as the owned summary's `None` says: with any such
    /// row, the rows that remain are returned beside their column.
    pub(crate) fn results_in(&self, retain: Option<usize>, steps: &[Coord]) -> (Self, Option<Vec<usize>>) {
        let held = self.width().min(retain.unwrap_or(usize::MAX));
        let steps: Vec<i64> = steps.iter().copied().map(i64::from).chain(std::iter::repeat(0)).take(held.max(steps.len())).collect();
        let mut alive = vec![true; self.len()];
        for (&step, lane) in steps[..held].iter().zip(self.lanes()).filter(|(step, _)| **step != 0) {
            let limit = i64::MAX - step;
            corgi::with_ints!(lane, |read| for (i, alive) in alive.iter_mut().enumerate() { *alive &= read(i) <= limit; });
        }
        let keep = alive.contains(&false).then(|| (0..self.len()).filter(|&i| alive[i]).collect::<Vec<_>>());
        let kept = keep.as_ref().map(|keep| {
            let mut h = Heap::new();
            let column = self.0.import(&mut h);
            Self::gather(&mut h, &column, keep)
        });
        let source = kept.as_ref().unwrap_or(self);
        // An empty lane can retain any base, even one that would overflow on this step.
        if source.is_empty() { return (Self::constant(&Time::default(), steps.len(), 0), keep); }
        let mut h = Heap::new();
        let mut lanes: Vec<_> = source.lanes().into_iter().zip(&steps[..held]).map(|(lane, step)| {
            // A lane holds a base and offsets from it, so adding a constant moves the base alone.
            let lane = lane.lane();
            h.borrow_ints(IntLane { base: lane.base + step, offs: lane.offs })
        }).collect();
        lanes.extend(steps[held..].iter().map(|&step| repeat(&mut h, step, source.len())));
        let result = product(&mut h, lanes, source.len());
        (Self::publish(&mut h, result), keep)
    }

    /// For each row, whether some element of `frontier` is less than or equal to it.
    pub(crate) fn beyond(&self, frontier: AntichainRef<Time>) -> Vec<bool> {
        let lanes = self.lanes();
        let mut beyond = vec![false; self.len()];
        let mut dominated = vec![true; self.len()];
        for f in frontier.iter() {
            dominated.fill(true);
            for (j, bound) in f.iter().copied().map(i64::from).enumerate().filter(|(_, bound)| *bound != 0) {
                match lanes.get(j) {
                    Some(&lane) => corgi::with_ints!(lane, |read| for (i, d) in dominated.iter_mut().enumerate() { *d &= bound <= read(i); }),
                    None => dominated.fill(false),
                }
            }
            for (b, &d) in beyond.iter_mut().zip(&dominated) { *b |= d; }
        }
        beyond
    }

    /// Whether every coordinate held is at least `floor`'s, read from the lanes' bases alone. A lane
    /// whose base is lower than its least value can report a false `false`.
    pub(super) fn at_least(&self, floor: &[i64]) -> bool {
        self.lanes().iter().zip(floor).all(|(lane, floor)| lane.lane().base >= *floor)
    }

    /// The rows at or before `point`.
    pub(crate) fn through(&self, point: &Time) -> Vec<usize> {
        let mut through = vec![true; self.len()];
        for (j, lane) in self.lanes().into_iter().enumerate() {
            let bound = point.get(j).copied().map_or(0, i64::from);
            corgi::with_ints!(lane, |read| for (i, t) in through.iter_mut().enumerate() { *t &= read(i) <= bound; });
        }
        (0..self.len()).filter(|&i| through[i]).collect()
    }

    /// For each row, whether it is before `bound` in the total order, or equal to it when `or_equal`.
    pub(crate) fn precede(&self, bound: &[i64], or_equal: bool) -> Vec<bool> {
        let lanes = self.lanes();
        let mut precede = vec![or_equal; self.len()];
        // Each lane decides over those after it, unless it is equal.
        for j in (0..lanes.len().max(bound.len())).rev() {
            let bound = bound.get(j).copied().unwrap_or(0);
            match lanes.get(j) {
                Some(&lane) => corgi::with_ints!(lane, |read| for (i, p) in precede.iter_mut().enumerate() {
                    let x = read(i);
                    *p = x < bound || (x == bound && *p);
                }),
                None => if bound > 0 { precede.fill(true) },
            }
        }
        precede
    }

    /// Insert the times at `rows` into `frontier`.
    ///
    /// Only rows the frontier does not cover can change it, and only the minimal ones among those
    /// are built. Quadratic in the number of minimal elements.
    pub(crate) fn extend_frontier(&self, rows: &[usize], frontier: &mut Antichain<Time>) {
        let covered = self.beyond(frontier.borrow());
        let fresh: Vec<usize> = rows.iter().copied().filter(|&i| !covered[i]).collect();
        let lanes: Vec<Vec<i64>> = self.lanes().into_iter()
            .map(|lane| corgi::with_ints!(lane, |read| fresh.iter().map(|&i| read(i)).collect())).collect();
        let less_equal = |i: usize, j: usize| lanes.iter().all(|lane| lane[i] <= lane[j]);
        let mut minimal: Vec<usize> = Vec::new();
        for i in 0..fresh.len() {
            if minimal.iter().any(|&m| less_equal(m, i)) { continue; }
            minimal.retain(|&m| !less_equal(i, m));
            minimal.push(i);
        }
        for i in minimal { frontier.insert(from_coordinates(lanes.iter().map(|lane| lane[i]))); }
    }
}

fn lanes_in(shape: &Shape) -> usize {
    if let Shape::Prod(lanes) = shape { lanes.len() } else { 0 }
}

/// A product of lanes. A fieldless product has no lane from which to infer its row count.
pub(super) fn product(h: &mut Heap, lanes: Vec<Handle>, rows: usize) -> Handle {
    if lanes.is_empty() { h.unit(rows) } else { h.prod(lanes) }
}

/// One integer in every row, which takes no storage: a slice of units has a length and no memory.
fn repeat(h: &mut Heap, x: i64, rows: usize) -> Handle {
    h.borrow_ints(IntLane { base: x, offs: OffsRef::U0(Vec::leak(vec![(); rows])) })
}

/// One time in every row, zero past its last coordinate.
pub(super) fn constant(h: &mut Heap, time: &[i64], width: usize, rows: usize) -> Handle {
    assert!(time.len() <= width, "a time of {} coordinates in a scope of {width}", time.len());
    let lanes = (0..width).map(|j| repeat(h, time.get(j).copied().unwrap_or(0), rows)).collect();
    product(h, lanes, rows)
}

/// Owned times as `width` lanes.
pub(super) fn owned(h: &mut Heap, times: &[Time], width: usize) -> Handle {
    assert!(times.iter().all(|time| time.len() <= width), "a time wider than its scope of {width}");
    let lanes = (0..width).map(|j| h.i64(times.iter().map(|time| time.get(j).copied().map_or(0, i64::from)).collect())).collect();
    product(h, lanes, times.len())
}

/// The lanes of a column in a heap.
pub(super) fn split(h: &mut Heap, column: Handle) -> Vec<Handle> {
    let width = lanes_in(&h.logical_shape(&column));
    let lanes = (0..width).map(|j| h.field_of(&column, j)).collect();
    h.release(column);
    lanes
}

/// A column's coordinates, lane by lane, for a host loop over rows already gathered.
pub(super) fn ints(h: &mut Heap, column: Handle) -> Vec<Vec<i64>> {
    split(h, column).into_iter().map(|lane| {
        let xs = h.ints(&lane).into_owned();
        h.release(lane);
        xs
    }).collect()
}

/// A column's times, for DD's own algorithms.
pub(super) fn owned_times(h: &mut Heap, column: Handle) -> Vec<Time> {
    let rows = h.rows(&column);
    let lanes = ints(h, column);
    (0..rows).map(|i| from_coordinates(lanes.iter().map(|lane| lane[i]))).collect()
}

static MAX: LazyLock<Graph<NumOp>> = LazyLock::new(|| {
    let mut b = Builder::default();
    let x = b.input();
    let y = b.add(CmpOp::Max, vec![x]);
    b.finish(y)
});

/// The join of two columns row by row, a maximum in each lane.
pub(crate) fn join(h: &mut Heap, a: Handle, b: Handle) -> Handle {
    let rows = h.rows(&a);
    let (a, b) = (split(h, a), split(h, b));
    let lanes = a.into_iter().zip(b).map(|(a, b)| {
        // Every value is at least its lane's base, so a constant no greater changes nothing.
        let (x, y) = (h.int_reader(&a).lane(), h.int_reader(&b).lane());
        if matches!(y.offs, OffsRef::U0(_)) && y.base <= x.base { h.release(b); return a; }
        let pair = h.prod([a, b]);
        h.eval(&*MAX, pair).unwrap()
    }).collect();
    product(h, lanes, rows)
}

/// The meet of a frontier's elements. Advancing by a frontier is the meet
/// over its elements of the joins with each; in a product of chains that is the join with the
/// elements' meet, which this is. An empty frontier has none, and advances nothing.
pub(super) fn meet(frontier: AntichainRef<Time>) -> Option<Vec<i64>> {
    frontier.iter().map(coordinates).reduce(|a, b| a.into_iter().zip(b).map(|(a, b)| a.min(b)).collect())
}

/// Each time of a column joined with `floor`.
pub(super) fn as_of(h: &mut Heap, times: Handle, floor: &[i64]) -> Handle {
    if floor.iter().all(|&x| x == 0) { return times; }
    let width = lanes_in(&h.logical_shape(&times));
    let floor = constant(h, floor, width, h.rows(&times));
    join(h, times, floor)
}

/// The times of the picked rows, `(tags[i], offsets[i])` naming a column and a row of it, read as
/// of `floor` at `width` lanes.
pub(super) fn gathered<'h>(h: &mut Heap<'h>, columns: impl Iterator<Item = &'h Times>, tags: &[usize], offsets: &[usize], floor: &[i64], width: usize) -> Handle {
    // There may be no column to infer a shape from.
    if tags.is_empty() { return constant(h, &[], width, 0); }
    let sources: Vec<_> = columns.map(|times| times.import(h, width)).collect();
    let times = h.gather(&sources.iter().collect::<Vec<_>>(), tags, offsets);
    for source in sources { h.release(source); }
    as_of(h, times, floor)
}

#[cfg(test)]
mod tests {
    use super::*;
    use differential_dataflow::lattice::Lattice;
    use timely::PartialOrder;

    type T = crate::ir::Time;

    fn t(outer: u64, coords: &[u64]) -> T {
        crate::server::host_point(std::iter::once(outer).chain(coords.iter().copied())).unwrap()
    }

    /// A narrow column and a wide one read as the same times at one width.
    #[test]
    fn gather_across_widths() {
        let values = vec![t(0, &[]), t(1, &[2]), t(2, &[3, 4]), t(3, &[]), t(4, &[5, 6, 7])];
        let (narrow, wide): (Times, Times) = (values[..2].iter().cloned().collect(), values.iter().cloned().collect());
        assert_eq!((narrow.width(), wide.width()), (2, 4));
        let mut h = Heap::new();
        let picked = gathered(&mut h, [&narrow, &wide].into_iter(), &[1, 0, 1, 0], &[4, 1, 2, 0], &[2], 4);
        let picked = Times::publish(&mut h, picked);
        assert_eq!(picked.width(), 4);
        assert_eq!(picked.to_vec(), [4, 1, 2, 0].map(|i: usize| values[i].join(&t(2, &[]))));
        assert_eq!(narrow.widened(3).to_vec(), values[..2]);
        assert_eq!(wide.clone().narrowed(3), None);
        assert_eq!(wide.widened(6).narrowed(4).unwrap().to_vec(), values);
    }

    /// A constant column takes no more storage for more rows.
    #[test]
    fn constant_columns_take_no_payload() {
        let bytes = |rows| Times::constant(&t(7, &[1]), 4, rows).frame().encoded().unwrap().len();
        assert_eq!(bytes(1), bytes(1000));
        assert_eq!(Times::constant(&t(7, &[1]), 4, 3).to_vec(), vec![t(7, &[1]); 3]);
        assert_eq!(Times::constant(&Time::default(), 0, 3).to_vec(), vec![Time::default(); 3]);
    }

    /// The column's order must agree with the timestamp's own `Ord` for every pair: the chunk sorts
    /// and merges by the former and every other layer reasons with the latter.
    #[test]
    fn column_order_matches_owned_order() {
        let times: Vec<T> = vec![
            t(0, &[]), t(0, &[0]), t(0, &[1]), t(0, &[2]), t(0, &[3]),
            t(0, &[1, 1]), t(0, &[1, 2]), t(0, &[2, 1]), t(0, &[3, 1]), t(0, &[3, 2]),
            t(0, &[1, 1, 1]), t(0, &[3, 1, 2]), t(0, &[3, 2, 1]),
            t(1, &[]), t(1, &[3]), t(1, &[3, 1]),
        ];
        let store: Times = times.iter().cloned().collect();
        for bound in &times {
            for or_equal in [false, true] {
                let expected: Vec<_> = times.iter().map(|x| x < bound || (or_equal && x == bound)).collect();
                assert_eq!(store.precede(&coordinates(bound), or_equal), expected, "{bound:?}");
            }
        }
        let mut h = Heap::new();
        let column = store.frame().import(&mut h);
        let (order, starts) = h.sort_segments(&column, &[]);
        for k in 1..times.len() {
            let (a, b) = (&times[order[k - 1]], &times[order[k]]);
            assert!(a <= b);
            assert_eq!(a != b, starts[k]);
        }
    }

    #[test]
    fn advancing_an_empty_lane_preserves_the_result_width() {
        let max = t(i64::MAX as u64, &[]);
        for rows in [0, 1] {
            let input = Times::constant(&max, 1, rows);
            let (out, keep) = input.results_in(None, &[Coord::ONE, Coord::ONE]);
            assert_eq!((out.len(), out.width()), (0, 2));
            assert_eq!(keep, (rows != 0).then(Vec::new));
        }
    }

    /// The edge operations on lanes must agree with the same operations on owned timestamps: a path
    /// summary on every row, joining two columns, and truncation.
    #[test]
    fn edge_operations_match_owned_times() {
        use differential_dataflow::dynamic::pointstamp::PointStampSummary;
        let times: Vec<T> = vec![t(0, &[]), t(0, &[2]), t(1, &[1, 1]), t(2, &[0, 3]), t(3, &[4]), t(1, &[5, 0, 2])];
        let col: Times = times.iter().cloned().collect();
        let steps = [
            PointStampSummary { retain: None, actions: vec![0, 0, 1] },
            PointStampSummary { retain: Some(2), actions: vec![1] },
            PointStampSummary { retain: Some(1), actions: vec![0, 7] },
            PointStampSummary { retain: None, actions: vec![0, 0, 0, 0, 1] },
            PointStampSummary { retain: None, actions: vec![0, u64::from(Coord::MAX) - 3] },
            PointStampSummary { retain: Some(0), actions: vec![] },
        ].map(|step| PointStampSummary {
            retain: step.retain,
            actions: step.actions.into_iter().map(|x| Coord::try_from(x).unwrap()).collect(),
        });
        for step in &steps {
            let (out, keep) = col.results_in(step.retain, &step.actions);
            use timely::progress::PathSummary;
            let expected: Vec<(usize, T)> = times.iter().enumerate().filter_map(|(i, x)| step.results_in(x).map(|y| (i, y))).collect();
            assert_eq!(out.to_vec(), expected.iter().map(|(_, y)| y.clone()).collect::<Vec<_>>(), "{step:?}");
            let kept: Vec<usize> = expected.iter().map(|(i, _)| *i).collect();
            assert_eq!(keep.unwrap_or_else(|| (0..times.len()).collect()), kept, "{step:?}");
        }
        // Each lane varies in both columns, in one, and in neither.
        let others: Vec<T> = [3u64, 0, 1, 5, 0, 0].iter().map(|&d| t(1, &[0, d])).collect();
        let other: Times = others.iter().cloned().collect();
        let mut h = Heap::new();
        let expected: Vec<T> = times.iter().zip(&others).map(|(x, y)| x.join(y)).collect();
        for (a, b) in [(&col, &other), (&other, &col)] {
            let (a, b) = (a.import(&mut h, 4), b.import(&mut h, 4));
            let joined = join(&mut h, a, b);
            assert_eq!(Times::publish(&mut h, joined).to_vec(), expected);
        }
        assert_eq!(col.results_in(Some(2), &[]).0.to_vec(), vec![t(0, &[]), t(0, &[2]), t(1, &[1]), t(2, &[0]), t(3, &[4]), t(1, &[5])]);
        assert_eq!(Times::from_lanes(col.to_lanes(), col.len()).unwrap().to_vec(), times);
        assert!(Times::from_lanes(vec![vec![1 << 63]], 1).is_err());
    }

    /// `meet`, `beyond`, `through` and `extend_frontier` must agree with the lattice on owned timestamps.
    #[test]
    fn lattice_operations_match_owned_times() {
        let times: Vec<T> = vec![
            t(0, &[]), t(0, &[2]), t(1, &[1, 1]), t(2, &[0, 3]), t(3, &[4]), t(1, &[5, 0, 2]), t(5, &[]),
        ];
        let frontiers = [
            Antichain::new(),
            Antichain::from_elem(t(2, &[1])),
            Antichain::from(vec![t(1, &[3]), t(2, &[1, 2])]),
            Antichain::from(vec![t(0, &[6]), t(1, &[2, 4]), t(3, &[0, 0, 1])]),
        ];
        for frontier in &frontiers {
            let store: Times = times.iter().cloned().collect();
            let expected: Vec<_> = times.iter().map(|x| frontier.less_equal(x)).collect();
            assert_eq!(store.beyond(frontier.borrow()), expected, "beyond {frontier:?}");
            let advanced = meet(frontier.borrow()).map_or(store.clone(), |meet| store.advanced(&from_coordinates(meet.into_iter())));
            let mut expected = times.clone();
            for x in expected.iter_mut() { x.advance_by(frontier.borrow()); }
            assert_eq!(advanced.to_vec(), expected, "advance by {frontier:?}");
        }
        let store: Times = times.iter().cloned().chain(times.iter().cloned()).collect();
        for point in &times {
            let expected: Vec<_> = (0..store.len()).filter(|&i| store.get(i).less_equal(point)).collect();
            assert_eq!(store.through(point), expected);
        }
        let rows: Vec<usize> = (0..store.len()).rev().collect();
        for start in frontiers {
            let (mut actual, mut expected) = (start.clone(), start);
            store.extend_frontier(&rows, &mut actual);
            for x in &times { expected.insert_ref(x); }
            assert_eq!(actual, expected);
        }
    }
}
