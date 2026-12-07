//! Per-tuple times for `CorgiChunk`, stored as corgi integer columns.
//!
//! Every DDIR time is a product of integers: an epoch and one coordinate per enclosing scope.
//! A column of them is `width` corgi `Int` leaves held as `i64`s, one lane per coordinate.
//! The width is the scope's, set where the column is built: the root's width, and one lane more
//! for each enclosing scope. It does not depend on the data: a coordinate a `PointStamp` strips is
//! a lane of zeros. Columns that meet, in a merge, a concatenation or a comparison, have one width.
//!
//! Widths change only where scopes do. Entering a scope adds a lane of zeros (a path summary one
//! lane wider than the column, in [`ColTimes::results_in`]), and leaving one truncates. An
//! arrangement entered into a nested scope keeps its batches as they are, narrower than the
//! scope, and its readers read them at the scope's width ([`ColTimes::padded`]).
//!
//! Because the lanes are corgi columns, a chunk's times sort, survey and gather together with its
//! keys and values in one corgi call: [`ColTimes::value`] is the lanes as one `Prod`, and
//! [`ColTimes::from_value`] takes such a `Prod` back. A timestamp is only built where DD wants one
//! (`get`, `to_vec`, and the residual frontier).
//!
//! Coordinates are DD's `u64`s, held as `i64`s, and must be below `2^63`: the two agree there,
//! in value and in order. A path summary whose result would not fit drops the row, as an owned
//! summary that overflows does.
//!
//! The total order is the lexicographic order of the lanes, which is the timestamps' own `Ord`:
//! a `PointStamp` strips trailing zeros, and a shorter prefix sorts first just as zero padding does.
//! The partial order and the lattice operations are lane-wise, as a product of chains is distributive.
//!
//! A column with rows has at least one lane, so that its `Prod` carries its row count: a corgi
//! product with no fields has none. Every scope has a lane, the root's epoch.
//!
//! The lanes are shared: cloning a column bumps reference counts, and an operation that rewrites
//! a lane in place copies it only when it is shared. A column is built a row at a time by a
//! [`TimesBuilder`], which owns its buffers until it is finished.

use std::cmp::Ordering;
use std::marker::PhantomData;

use corgi::flat::heap::{Heap, V};
use corgi::Value as CValue;
use differential_dataflow::dynamic::pointstamp::{PointStamp, PointStampSummary};
use differential_dataflow::lattice::Lattice;

use crate::runtime::heap;
use timely::progress::Antichain;
use timely::progress::frontier::AntichainRef;
use timely::progress::Timestamp;

/// A timestamp that is a sequence of integer coordinates, each with minimum zero.
/// Absent trailing coordinates are zero.
pub trait Lanes: Sized {
    /// The coordinates, in order.
    fn coordinates(&self) -> impl Iterator<Item = u64> + '_;
    /// The time with these coordinates; an iterator shorter than the time's own coordinates supplies zeros.
    fn from_coordinates(coords: impl Iterator<Item = u64>) -> Self;
    /// The coordinates as `width` of them, zeros after the time's own. A time is at most as wide
    /// as its scope; a coordinate beyond `width` is not returned.
    fn coordinates_at(&self, width: usize) -> Vec<u64> {
        debug_assert!(self.coordinates().skip(width).all(|x| x == 0), "a time wider than {width} lanes");
        let mut coords: Vec<u64> = self.coordinates().take(width).collect();
        coords.resize(width, 0);
        coords
    }
}

impl Lanes for u64 {
    fn coordinates(&self) -> impl Iterator<Item = u64> + '_ { std::iter::once(*self) }
    fn from_coordinates(mut coords: impl Iterator<Item = u64>) -> Self { coords.next().unwrap_or(0) }
}

impl<const N: usize> Lanes for PointStamp<u64, N> {
    fn coordinates(&self) -> impl Iterator<Item = u64> + '_ { self.iter().copied() }
    // `new` strips trailing zeros, which is the canonical form.
    fn from_coordinates(coords: impl Iterator<Item = u64>) -> Self { PointStamp::new(coords.collect()) }
}

/// A timestamp usable as a lane column: DD's time algebra plus [`Lanes`].
pub trait ColTime: Timestamp + Lattice + Lanes {}
impl<T: Timestamp + Lattice + Lanes> ColTime for T {}

/// A path summary as lane operations: keep the first `retain` lanes (all if `None`), then add
/// `adds[j]` to lane `j`. A summary with more `adds` than the column has lanes adds lanes of
/// zeros first: entering a scope is such a summary, of zeros one lane wider. A result that
/// overflows does not exist, as the owned summary's `None`.
pub trait LaneSummary {
    fn lane_steps(&self) -> (Option<usize>, Vec<u64>);
}

impl LaneSummary for u64 {
    fn lane_steps(&self) -> (Option<usize>, Vec<u64>) { (None, vec![*self]) }
}

impl LaneSummary for PointStampSummary<u64> {
    fn lane_steps(&self) -> (Option<usize>, Vec<u64>) { (self.retain, self.actions.clone()) }
}

/// A DD coordinate as a lane holds it. Coordinates are below `2^63`, where the two agree.
#[inline]
fn held(x: u64) -> i64 { x as i64 }

/// A lane's value as a DD coordinate.
#[inline]
fn coordinate(x: i64) -> u64 { x as u64 }

/// An integer column's `i64`s, borrowed. Every lane is built as `i64`s and corgi's gathers keep
/// them so.
fn slice(lane: &CValue) -> &[i64] {
    corgi::arrange::borrowed_i64(lane).expect("a time lane is held as i64s")
}

/// A column of times as lanes: `lanes[j]` holds coordinate `j` of every row.
pub struct ColTimes<T> {
    lanes: Vec<CValue>,
    len: usize,
    _t: PhantomData<T>,
}

/// No rows and no lanes: the column of an empty container, which timely makes without knowing
/// its scope. An empty column's width says nothing, and widths are checked only between columns
/// that have rows.
impl<T> Default for ColTimes<T> {
    fn default() -> Self { ColTimes { lanes: Vec::new(), len: 0, _t: PhantomData } }
}

impl<T> Clone for ColTimes<T> {
    fn clone(&self) -> Self { ColTimes { lanes: self.lanes.clone(), len: self.len, _t: PhantomData } }
}

impl<T> ColTimes<T> {
    #[inline]
    pub fn len(&self) -> usize { self.len }

    #[inline]
    pub fn is_empty(&self) -> bool { self.len == 0 }

    /// A column from lanes that each hold `len` rows; its width is the number of lanes.
    pub(crate) fn from_lanes(lanes: Vec<Vec<i64>>, len: usize) -> Self {
        assert!(lanes.iter().all(|lane| lane.len() == len), "every lane must hold {len} rows");
        debug_assert!(len == 0 || !lanes.is_empty(), "a column with rows has a lane");
        ColTimes { lanes: lanes.into_iter().map(CValue::i64).collect(), len, _t: PhantomData }
    }

    /// A column from DD coordinates in lanes that each hold `len` rows. The buffers are reused.
    pub fn from_raw_lanes(lanes: Vec<Vec<u64>>, len: usize) -> Self {
        Self::from_lanes(lanes.into_iter().map(|lane| lane.into_iter().map(held).collect()).collect(), len)
    }

    /// The column [`ColTimes::value`] made, or any `Prod` of integer lanes of `len` rows.
    pub(crate) fn from_value(value: CValue, len: usize) -> Self {
        let lanes = value.into_prod("time lanes").unwrap();
        debug_assert!(lanes.iter().all(|lane| corgi::arrange::borrowed_i64(lane).is_some_and(|l| l.len() == len)));
        debug_assert!(len == 0 || !lanes.is_empty(), "a column with rows has a lane");
        ColTimes { lanes, len, _t: PhantomData }
    }

    /// The times at `width`, a row at a time, each coordinate directly into its lane.
    pub fn from_times<'a>(times: impl IntoIterator<Item = &'a T>, width: usize) -> Self where T: Lanes + 'a {
        let mut out = TimesBuilder::new(width);
        for t in times { out.push(t); }
        out.finish()
    }

    /// The number of lanes.
    pub(crate) fn width(&self) -> usize { self.lanes.len() }

    /// The lanes, borrowed: `lanes()[j][i]` is coordinate `j` of row `i`.
    pub fn lanes(&self) -> Vec<&[i64]> { self.lanes.iter().map(slice).collect() }

    /// The column at `width`: the column's own lanes, shared, then a new lane of zeros for each it
    /// lacks. A reader in a nested scope that hands an enclosing arrangement's rows on builds them
    /// so, as does one that gathers them.
    pub(crate) fn padded(&self, width: usize) -> Self {
        assert!(self.lanes.len() <= width || self.len == 0, "times of {} lanes read at {width}, a time wider than its scope", self.lanes.len());
        let mut lanes = self.lanes.clone();
        lanes.resize_with(width, || CValue::i64(vec![0; self.len]));
        ColTimes { lanes, len: self.len, _t: PhantomData }
    }

    /// The lanes as one corgi `Prod`. Sorted, surveyed or gathered beside keys and values, it
    /// orders rows as their times do.
    pub(crate) fn value(&self) -> CValue { CValue::Prod(self.lanes.clone()) }

    /// The lanes viewed in `h` as one product, borrowed, not copied: sorted, surveyed or copied
    /// beside keys and values, it orders rows as their times do. A column without lanes has no
    /// rows, and is the unit.
    pub(crate) fn view<'a>(&'a self, h: &mut Heap<'a>) -> V {
        if self.lanes.is_empty() { return h.unit(self.len); }
        let lanes: Vec<V> = self.lanes.iter().map(|lane| heap::view(h, lane)).collect();
        h.prod(lanes)
    }

    /// Rewrite lane `j` in place, which copies it only if it is shared.
    fn rewrite(&mut self, j: usize, f: impl FnOnce(&mut [i64])) {
        let lane = std::mem::replace(&mut self.lanes[j], CValue::Unit(0));
        let mut xs = lane.into_i64("time lane").unwrap();
        f(&mut xs);
        self.lanes[j] = CValue::i64(xs);
    }

    /// A new column of the selected rows, in selection order.
    pub(crate) fn gather(&self, rows: &[usize]) -> Self {
        let lanes = self.lanes.iter().map(|lane| corgi::arrange::gather(lane, rows)).collect();
        ColTimes { lanes, len: rows.len(), _t: PhantomData }
    }

    /// A new column of row `offsets[i]` of `columns[tags[i]]` for each `i`: one corgi gather for
    /// all lanes. The columns are of one scope's batches, and so of one width, which the result has.
    pub(crate) fn gather_from(columns: &[&ColTimes<T>], tags: &[usize], offsets: &[usize]) -> Self {
        if tags.is_empty() { return ColTimes::default(); }
        let mut widths = columns.iter().filter(|c| c.len > 0).map(|c| c.width());
        let width = widths.next().expect("rows gathered from columns without rows");
        assert!(widths.all(|w| w == width), "times of two widths gathered together");
        let values: Vec<Option<CValue>> = columns.iter().map(|c| (c.len > 0).then(|| c.value())).collect();
        let sources: Vec<Option<&CValue>> = values.iter().map(Option::as_ref).collect();
        Self::from_value(corgi::arrange::gather_lanes(&sources, tags, offsets), tags.len())
    }

    /// Join every row with the same row of `other`, lane by lane: the lane-wise max. A lane only
    /// `other` has is taken from it, shared, as a missing lane is zero.
    pub(crate) fn join(&mut self, other: &ColTimes<T>) {
        assert_eq!(self.len, other.len, "times of two lengths joined");
        for j in 0..self.width().min(other.width()) {
            let theirs = slice(&other.lanes[j]);
            self.rewrite(j, |lane| for (x, &y) in lane.iter_mut().zip(theirs) { *x = (*x).max(y); });
        }
        for lane in other.lanes.iter().skip(self.width()) { self.lanes.push(lane.clone()); }
    }

    /// Join every row with the time `coords`, which has a coordinate for each lane, and say whether
    /// any time changed. A lane the max would not change is not rewritten, so it is not copied
    /// when shared.
    pub(crate) fn join_constant(&mut self, coords: &[i64]) -> bool {
        debug_assert!(coords.len() >= self.width() || self.len == 0, "a constant of {} lanes joined with times of {}", coords.len(), self.width());
        self.join_prefix(coords, self.len)
    }

    /// Join rows `0..end` with the time `coords`, lane by lane; coordinates past the width are not
    /// applied.
    fn join_prefix(&mut self, coords: &[i64], end: usize) -> bool {
        let mut changed = false;
        for (j, &m) in coords.iter().enumerate().take(self.lanes.len()) {
            if m == 0 { continue; }
            if slice(&self.lanes[j])[..end].iter().all(|&x| x >= m) { continue; }
            self.rewrite(j, |lane| for x in &mut lane[..end] { *x = (*x).max(m); });
            changed = true;
        }
        changed
    }

    /// The owned time at row `i`. Reserve for boundaries where DD wants a timestamp.
    pub fn get(&self, i: usize) -> T where T: Lanes {
        T::from_coordinates(self.lanes.iter().map(|lane| coordinate(slice(lane)[i])))
    }

    /// Materialize the whole column to `Vec<T>`.
    pub fn to_vec(&self) -> Vec<T> where T: Lanes {
        let lanes = self.lanes();
        (0..self.len).map(|i| T::from_coordinates(lanes.iter().map(|lane| coordinate(lane[i])))).collect()
    }

    /// Advance rows `0..end` by `frontier`, in place, and say whether any time changed: the join
    /// with the frontier's meet ([`meet_lanes`]). An empty frontier leaves rows unchanged. A lane
    /// that the max would not change is not rewritten, so it is not copied when shared.
    pub(crate) fn advance_by(&mut self, frontier: AntichainRef<T>, end: usize) -> bool where T: Lanes {
        if end == 0 { return false; }
        match meet_lanes(frontier) {
            Some(meet) => self.join_prefix(&meet, end),
            None => false,
        }
    }

    /// For each row, whether some element of `frontier` is less than or equal to it. A frontier
    /// element's coordinate beyond the column's width is compared with zero.
    pub(crate) fn beyond(&self, frontier: AntichainRef<T>) -> Vec<bool> where T: Lanes {
        beyond_lanes(&self.lanes(), &frontier_lanes(frontier, self.width()))
    }

    /// For each row, whether its time is less than or equal to `point`, lane by lane. A coordinate
    /// of `point` past the width bounds nothing, as the row's is zero there, and one at or past
    /// `2^63` bounds every row's.
    pub(crate) fn less_equal_to(&self, point: &T) -> Vec<bool> where T: Lanes {
        let mut out = vec![true; self.len];
        // A coordinate `point` lacks is zero.
        for (lane, bound) in self.lanes().into_iter().zip(point.coordinates().chain(std::iter::repeat(0))) {
            let bound = i64::try_from(bound).unwrap_or(i64::MAX);
            for (o, &x) in out.iter_mut().zip(lane) { *o &= x <= bound; }
        }
        out
    }

    /// The minimal elements among the selected rows, as row indices, one per distinct minimal time.
    /// Quadratic in the number of minimal elements; callers first discard rows a known frontier covers.
    pub(crate) fn minimal(&self, rows: &[usize]) -> Vec<usize> {
        let lanes = self.lanes();
        let less_equal = |i: usize, j: usize| lanes.iter().all(|lane| lane[i] <= lane[j]);
        let mut minimal: Vec<usize> = Vec::new();
        for &i in rows {
            if minimal.iter().any(|&m| less_equal(m, i)) { continue; }
            minimal.retain(|&m| !less_equal(i, m));
            minimal.push(i);
        }
        minimal
    }

    /// Raise coordinate `k` of each row to at least `values[i]`: the join with a time that is
    /// `values[i]` at coordinate `k` and zero elsewhere. A negative value is below every
    /// coordinate, and changes nothing. `k` is below the width.
    pub(crate) fn join_lane(&mut self, k: usize, values: &[i64]) {
        assert_eq!(values.len(), self.len);
        debug_assert!(k < self.lanes.len(), "lane {k} of times of {} lanes", self.lanes.len());
        self.rewrite(k, |lane| for (x, &v) in lane.iter_mut().zip(values) { *x = (*x).max(v); });
    }

    /// Keep only the first `width` coordinates of every row, and at least one lane.
    pub(crate) fn truncate(&mut self, width: usize) {
        if width == 0 && self.len > 0 {
            self.lanes.truncate(1);
            self.rewrite(0, |lane| lane.fill(0));
        } else {
            self.lanes.truncate(width);
        }
    }

    /// Apply a path summary to every row, in place. Returns the surviving row indices when some
    /// row's result overflowed and was dropped, and `None` when every row survived.
    pub(crate) fn results_in<S: LaneSummary>(&mut self, step: &S) -> Option<Vec<usize>> {
        let (retain, adds) = step.lane_steps();
        if let Some(retain) = retain { self.truncate(retain); }
        // Entering a scope: a lane of zeros for each coordinate the summary has and the column lacks.
        while self.lanes.len() < adds.len() { self.lanes.push(CValue::i64(vec![0; self.len])); }
        let len = self.len;
        let mut alive: Option<Vec<bool>> = None;
        for (j, &add) in adds.iter().enumerate() {
            if add == 0 { continue; }
            // An addend past `i64::MAX` overflows every row; corgi's own add would wrap.
            let add = i64::try_from(add).ok();
            let alive = &mut alive;
            self.rewrite(j, |lane| {
                for (i, x) in lane.iter_mut().enumerate() {
                    match add.and_then(|add| x.checked_add(add)) {
                        Some(y) => *x = y,
                        None => alive.get_or_insert_with(|| vec![true; len])[i] = false,
                    }
                }
            });
        }
        alive.map(|alive| {
            let keep: Vec<usize> = (0..self.len).filter(|&i| alive[i]).collect();
            *self = self.gather(&keep);
            keep
        })
    }
}

/// The meet of a frontier's elements, as lanes hold coordinates, or `None` for an empty frontier.
/// Advancing by a frontier is the meet over its elements of the joins with each; in a product of
/// chains that is the join with the elements' meet, so each lane takes a max with one constant.
///
/// Coordinates absent from an element are zero, so the meet is as short as the shortest element.
/// Its coordinates beyond a column's width are not applied: readers in a nested scope compact an
/// arrangement they entered with times one lane wider than its batches. Advancing by the meet
/// without them advances by a lesser time, which is always sound.
pub(crate) fn meet_lanes<T: Lanes>(frontier: AntichainRef<T>) -> Option<Vec<i64>> {
    let mut meet: Option<Vec<u64>> = None;
    for f in frontier.iter() {
        match &mut meet {
            Some(m) => {
                let mut len = 0;
                for (m, x) in m.iter_mut().zip(f.coordinates()) { *m = (*m).min(x); len += 1; }
                m.truncate(len);
            }
            None => meet = Some(f.coordinates().collect()),
        }
    }
    meet.map(|meet| meet.into_iter().map(held).collect())
}

/// Extend `residual` with the minimal times among the rows of `times`, a product of `width` lanes
/// in `h`: owned times, at DD's boundary. Only rows the residual does not already cover can change
/// it, and a time is built for each minimal one among those.
pub(crate) fn extend_antichain<T: ColTime>(h: &mut Heap, times: V, width: usize, residual: &mut Antichain<T>) {
    let covered = heap::beyond(h, &times, width, &frontier_lanes(residual.borrow(), width));
    let fresh = heap::not(h, covered);
    let fresh = heap::select(h, fresh, times);
    for coords in heap::minimal(h, fresh, width) {
        residual.insert(T::from_coordinates(coords.into_iter().map(coordinate)));
    }
}

/// A time's coordinates as `width` lanes hold them.
pub(crate) fn held_coordinates<T: Lanes>(t: &T, width: usize) -> Vec<i64> {
    t.coordinates_at(width).into_iter().map(held).collect()
}

/// For each of the rows `rows` of `times`, whether it is before `bound` in the total order, or
/// equal to it when `or_equal`, into `out`. `times` and `bound` have one width.
///
/// The total order is lexicographic, so a column of verdicts is built from the last lane to the
/// first: a lane decides the rows that differ from the bound there, and leaves the others with
/// the verdict of the lanes after it.
pub(crate) fn before_bound(times: &[&[i64]], rows: std::ops::Range<usize>, bound: &[i64], or_equal: bool, out: &mut Vec<bool>) {
    debug_assert_eq!(times.len(), bound.len(), "times compared with a bound of another width");
    out.clear();
    out.resize(rows.len(), or_equal);
    for (lane, &b) in times.iter().zip(bound).rev() {
        for (o, &x) in out.iter_mut().zip(&lane[rows.clone()]) { *o = x < b || (x == b && *o); }
    }
}

/// For each row, whether its time in `times` is before its time in `bounds` in the total order,
/// or equal to it when `or_equal`, into `out`; as [`before_bound`], with a bound for each row.
pub(crate) fn before_rows(times: &[&[i64]], bounds: &[&[i64]], or_equal: bool, out: &mut Vec<bool>) {
    debug_assert_eq!(times.len(), bounds.len(), "times compared with bounds of another width");
    out.clear();
    out.resize(times.first().map_or(0, |lane| lane.len()), or_equal);
    for (lane, bound) in times.iter().zip(bounds).rev() {
        for ((o, &x), &b) in out.iter_mut().zip(lane.iter()).zip(bound.iter()) { *o = x < b || (x == b && *o); }
    }
}

/// For each row of `times`, whether some element of `bounds` is less than or equal to it, lane by
/// lane. Each bound has a coordinate for each lane, as [`frontier_lanes`] makes them.
pub(crate) fn beyond_lanes(times: &[&[i64]], bounds: &[Vec<i64>]) -> Vec<bool> {
    let len = times.first().map_or(0, |lane| lane.len());
    let mut beyond = vec![false; len];
    let mut dominated = vec![true; len];
    for bound in bounds {
        debug_assert_eq!(bound.len(), times.len(), "a bound of another width than its times");
        dominated.fill(true);
        for (lane, &b) in times.iter().zip(bound) {
            if b == 0 { continue; }
            for (d, &x) in dominated.iter_mut().zip(lane.iter()) { *d &= b <= x; }
        }
        for (o, &d) in beyond.iter_mut().zip(&dominated) { *o |= d; }
    }
    beyond
}

/// A frontier's elements as `width` lanes hold them, for [`beyond_lanes`]. An element that no
/// time of `width` lanes is at or beyond is left out: one with a coordinate past `width` that is
/// not zero, or with a coordinate at or past `2^63`, which no lane holds.
pub(crate) fn frontier_lanes<T: Lanes>(frontier: AntichainRef<T>, width: usize) -> Vec<Vec<i64>> {
    frontier.iter().filter_map(|f| {
        let mut coords = Vec::with_capacity(width);
        for (j, x) in f.coordinates().enumerate() {
            if j < width { coords.push(i64::try_from(x).ok()?); } else if x != 0 { return None; }
        }
        coords.resize(width, 0);
        Some(coords)
    }).collect()
}

/// For each of the rows `rows` of `times`, whether it is less than or equal to `bound` in the
/// partial order, into `out`, one verdict a row: lane by lane. `times` may have fewer lanes than
/// `bound`: a lane it lacks is zero, and a bound's coordinate is at least zero.
pub(crate) fn less_equal_bound(times: &[&[i64]], rows: std::ops::Range<usize>, bound: &[i64], out: &mut [bool]) {
    debug_assert!(times.len() <= bound.len(), "times compared with a bound of fewer lanes");
    debug_assert_eq!(out.len(), rows.len());
    out.fill(true);
    for (lane, &b) in times.iter().zip(bound) {
        for (o, &x) in out.iter_mut().zip(&lane[rows.clone()]) { *o &= x <= b; }
    }
}

/// Whether one time, as its coordinates, is before another in the total order, or equal to it
/// when `or_equal`: for a search or a merge that compares one pair at a time.
#[inline]
pub(crate) fn before_at(time: impl Iterator<Item = i64>, bound: impl Iterator<Item = i64>, or_equal: bool) -> bool {
    match time.cmp(bound) {
        Ordering::Less => true,
        Ordering::Equal => or_equal,
        Ordering::Greater => false,
    }
}

/// Builds a [`ColTimes`] of a fixed width a row or a range at a time, in buffers it owns.
pub(crate) struct TimesBuilder<T> {
    lanes: Vec<Vec<i64>>,
    len: usize,
    _t: PhantomData<T>,
}

impl<T> TimesBuilder<T> {
    /// A builder of columns of `width` lanes.
    pub(crate) fn new(width: usize) -> Self { TimesBuilder { lanes: vec![Vec::new(); width], len: 0, _t: PhantomData } }

    /// Append an owned time, each coordinate directly into its lane, zeros after its own.
    pub(crate) fn push(&mut self, t: &T) where T: Lanes { self.push_repeated(t, 1) }

    /// Append an owned time `n` times: a lane at a time, one fill of each.
    pub(crate) fn push_repeated(&mut self, t: &T, n: usize) where T: Lanes {
        debug_assert!(t.coordinates().skip(self.lanes.len()).all(|x| x == 0), "a time wider than {} lanes", self.lanes.len());
        let mut coords = t.coordinates();
        for lane in &mut self.lanes { lane.resize(lane.len() + n, coords.next().map_or(0, held)); }
        self.len += n;
    }

    /// Append rows `[s, e)` of `lanes`, one for each lane, one slice copy per lane.
    pub(crate) fn push_lanes(&mut self, lanes: &[&[i64]], s: usize, e: usize) {
        debug_assert_eq!(lanes.len(), self.lanes.len(), "lanes for a column of another width");
        if e <= s { return; }
        for (lane, src) in self.lanes.iter_mut().zip(lanes) { lane.extend_from_slice(&src[s..e]); }
        self.len += e - s;
    }

    /// The column built.
    pub(crate) fn finish(self) -> ColTimes<T> { ColTimes::from_lanes(self.lanes, self.len) }
}

/// Test convenience: the times as a column as wide as the widest of them, and at least one lane.
#[cfg(test)]
impl<T: Lanes> FromIterator<T> for ColTimes<T> {
    fn from_iter<I: IntoIterator<Item = T>>(iter: I) -> Self {
        let times: Vec<T> = iter.into_iter().collect();
        let width = times.iter().map(|t| t.coordinates().count()).max().unwrap_or(0).max(1);
        Self::from_times(&times, width)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use timely::progress::Antichain;

    type T = crate::ir::Time;

    fn t(outer: u64, coords: &[u64]) -> T {
        T::new(std::iter::once(outer).chain(coords.iter().copied()).collect())
    }

    #[test]
    fn range_copy_gather_and_padding() {
        let values = vec![t(0, &[]), t(1, &[2]), t(2, &[3, 4]), t(3, &[]), t(4, &[5, 6, 7])];
        let source = ColTimes::<T>::from_times(&values, 4);
        assert_eq!(source.width(), 4);
        let mut copy = TimesBuilder::new(4);
        copy.push(&t(9, &[8, 7]));
        copy.push_lanes(&source.lanes(), 1, 4);
        copy.push_lanes(&source.lanes(), 2, 2);
        copy.push_lanes(&source.lanes(), 0, 5);
        let expected: Vec<_> = std::iter::once(t(9, &[8, 7]))
            .chain(values[1..4].iter().cloned()).chain(values.iter().cloned()).collect();
        assert_eq!(copy.finish().to_vec(), expected);
        assert_eq!(source.gather(&[4, 0, 4]).to_vec(), vec![values[4].clone(), values[0].clone(), values[4].clone()]);
        // A narrower column read or built at a wider width has lanes of zeros, and the same times.
        let narrow = ColTimes::<T>::from_times(&values[..3], 3);
        let padded = narrow.padded(5);
        assert_eq!(padded.width(), 5);
        assert!(padded.lanes()[3..].iter().all(|lane| lane.len() == 3 && lane.iter().all(|&x| x == 0)));
        assert_eq!(padded.to_vec(), values[..3]);
        // A column of minimum times still has its lanes, so its `Prod` has rows.
        let least = ColTimes::<T>::from_times(&vec![t(0, &[]); 3], 2);
        assert_eq!(least.width(), 2);
        assert_eq!(least.value().len(), 3);
        assert_eq!(least.to_vec(), vec![t(0, &[]); 3]);
    }

    /// The lane order, as corgi orders the lanes' `Prod`, must agree with the timestamp's own `Ord`
    /// for every pair: the chunk sorts and merges by the former and every other layer reasons
    /// with the latter.
    #[test]
    fn col_times_order_matches_owned_order() {
        let times: Vec<T> = vec![
            t(0, &[]), t(0, &[0]), t(0, &[1]), t(0, &[2]), t(0, &[3]),
            t(0, &[1, 1]), t(0, &[1, 2]), t(0, &[2, 1]), t(0, &[3, 1]), t(0, &[3, 2]),
            t(0, &[1, 1, 1]), t(0, &[3, 1, 2]), t(0, &[3, 2, 1]),
            t(1, &[]), t(1, &[3]), t(1, &[3, 1]),
            t((1 << 63) - 1, &[]), t(1 << 40, &[1]),
        ];
        let store: ColTimes<T> = times.iter().cloned().collect();
        let narrow = ColTimes::<T>::from_times(&times[..5], store.width());
        let column = store.value();
        let n = times.len();
        let (ia, ib): (Vec<usize>, Vec<usize>) = (0..n).flat_map(|i| (0..n).map(move |j| (i, j))).unzip();
        let signs = corgi::arrange::compare_idx(&column, &column, &ia, &ib);
        for ((&i, &j), sign) in ia.iter().zip(&ib).zip(signs) {
            assert_eq!(times[i].cmp(&times[j]), sign.cmp(&0), "{:?} vs {:?}", times[i], times[j]);
        }
        // The column comparisons, against a bound and against a bound for each row, and the one
        // comparison of a pair, agree with the owned order, with equal times counted or not.
        let lanes = store.lanes();
        let narrow_lanes = narrow.lanes();
        let mut out = Vec::new();
        for or_equal in [false, true] {
            let before = |a: &T, b: &T| a < b || (or_equal && a == b);
            for j in 0..narrow.len() {
                let bound: Vec<i64> = narrow_lanes.iter().map(|lane| lane[j]).collect();
                before_bound(&lanes, 0..n, &bound, or_equal, &mut out);
                assert_eq!(out, times.iter().map(|x| before(x, &times[j])).collect::<Vec<_>>(), "against {:?}", times[j]);
                for i in 0..n {
                    let at = before_at(lanes.iter().map(|lane| lane[i]), bound.iter().copied(), or_equal);
                    assert_eq!(at, before(&times[i], &times[j]), "{:?} against {:?}", times[i], times[j]);
                }
            }
            let reversed: Vec<T> = times.iter().rev().cloned().collect();
            let bounds = ColTimes::<T>::from_times(&reversed, store.width());
            before_rows(&lanes, &bounds.lanes(), or_equal, &mut out);
            assert_eq!(out, times.iter().zip(&reversed).map(|(a, b)| before(a, b)).collect::<Vec<_>>());
        }
    }

    /// The column joins agree with joins of owned times: of two columns of one width, of columns
    /// of two widths, with a constant, and of rows gathered from several columns.
    #[test]
    fn joins_and_gathers_match_owned_times() {
        let times: Vec<T> = vec![t(0, &[]), t(0, &[2]), t(1, &[1, 1]), t(2, &[0, 3]), t(3, &[4]), t(1, &[5, 0, 2])];
        let others: Vec<T> = vec![t(1, &[1]), t(0, &[]), t(0, &[2, 0]), t(5, &[1]), t(0, &[0, 0, 7]), t(1, &[5, 0, 2])];
        let col = ColTimes::<T>::from_times(&times, 4);
        for width in [2, 4, 5] {
            let other = ColTimes::<T>::from_times(&others.iter().map(|x| T::from_coordinates(x.coordinates().take(width))).collect::<Vec<_>>(), width);
            let mut joined = col.clone();
            joined.join(&other);
            assert_eq!(joined.width(), width.max(4));
            let expected: Vec<T> = times.iter().zip(other.to_vec()).map(|(a, b)| a.join(&b)).collect();
            assert_eq!(joined.to_vec(), expected, "width {width}");
            assert_eq!(col.to_vec(), times, "the shared original is unchanged");
        }
        let floor = t(1, &[2]);
        let mut raised = col.clone();
        assert!(raised.join_constant(&held_coordinates(&floor, 4)));
        assert_eq!(raised.to_vec(), times.iter().map(|x| x.join(&floor)).collect::<Vec<_>>());
        assert!(!raised.join_constant(&held_coordinates(&floor, 4)), "a second join changes nothing");
        let second = ColTimes::<T>::from_times(&others, 4);
        let (tags, offsets) = (vec![1, 0, 0, 1, 1], vec![5, 0, 3, 2, 2]);
        let gathered = ColTimes::gather_from(&[&col, &second, &ColTimes::default()], &tags, &offsets);
        let sources = [&times, &others];
        assert_eq!(gathered.to_vec(), tags.iter().zip(&offsets).map(|(&c, &i)| sources[c][i].clone()).collect::<Vec<_>>());
    }

    /// The edge operations on lanes must agree with the same operations on owned timestamps: a path
    /// summary on every row, raising one coordinate, reading one coordinate, and truncation.
    #[test]
    fn edge_operations_match_owned_times() {
        use differential_dataflow::dynamic::pointstamp::PointStampSummary;
        use timely::progress::PathSummary;
        let times: Vec<T> = vec![t(0, &[]), t(0, &[2]), t(1, &[1, 1]), t(2, &[0, 3]), t(3, &[4]), t(1, &[5, 0, 2])];
        let col: ColTimes<T> = times.iter().cloned().collect();
        let steps = [
            PointStampSummary { retain: None, actions: vec![0, 0, 1] },
            PointStampSummary { retain: Some(2), actions: vec![1] },
            PointStampSummary { retain: Some(1), actions: vec![0, 7] },
            PointStampSummary { retain: None, actions: vec![0, 0, 0, 0, 1] },
            PointStampSummary { retain: Some(0), actions: vec![] },
        ];
        for step in &steps {
            let mut out = col.clone();
            let keep = out.results_in(step);
            let expected: Vec<(usize, T)> = times.iter().enumerate().filter_map(|(i, x)| step.results_in(x).map(|y| (i, y))).collect();
            assert_eq!(out.to_vec(), expected.iter().map(|(_, y)| y.clone()).collect::<Vec<_>>(), "{step:?}");
            let kept: Vec<usize> = expected.iter().map(|(i, _)| *i).collect();
            assert_eq!(keep.unwrap_or_else(|| (0..times.len()).collect()), kept, "{step:?}");
            // The summary rewrote a copy: the original's shared lanes are unchanged.
            assert_eq!(col.to_vec(), times);
        }
        // Coordinates are held below `2^63`: a result past that is dropped, as an owned summary
        // drops one past `u64::MAX`.
        let far = PointStampSummary { retain: None, actions: vec![0, (1 << 63) - 3] };
        let mut out = col.clone();
        assert_eq!(out.results_in(&far), Some(vec![0, 1, 2, 3]));
        assert_eq!(out.to_vec(), [0, 1, 2, 3].map(|i| far.results_in(&times[i]).unwrap()));
        let delays = vec![3i64, 0, 1, 5, -2, 0];
        let mut raised = col.clone();
        raised.join_lane(2, &delays);
        let expected: Vec<T> = times.iter().zip(&delays).map(|(x, &d)| x.join(&t(0, &[0, d.max(0) as u64]))).collect();
        assert_eq!(raised.to_vec(), expected);
        assert_eq!(col.lanes()[1], [0, 2, 1, 0, 4, 5]);
        let mut cut = col.clone();
        cut.truncate(2);
        assert_eq!(cut.to_vec(), vec![t(0, &[]), t(0, &[2]), t(1, &[1]), t(2, &[0]), t(3, &[4]), t(1, &[5])]);
        let raw: Vec<Vec<u64>> = col.lanes().iter().map(|lane| lane.iter().map(|&x| x as u64).collect()).collect();
        let rebuilt = ColTimes::<T>::from_raw_lanes(raw, col.len());
        assert_eq!(rebuilt.to_vec(), times);
    }

    /// `advance_by`, `beyond` and `minimal` must agree with the lattice on owned timestamps.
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
            let mut store: ColTimes<T> = times.iter().cloned().collect();
            let expected: Vec<_> = times.iter().map(|x| frontier.less_equal(x)).collect();
            assert_eq!(store.beyond(frontier.borrow()), expected, "beyond {frontier:?}");
            // A frontier element no lane can reach bounds no row.
            let mut far = frontier.clone();
            far.insert(t(0, &[1 << 63]));
            far.insert(t(0, &[0, 0, 0, 0, 0, 1]));
            assert_eq!(store.beyond(far.borrow()), expected, "beyond {far:?}");
            store.advance_by(frontier.borrow(), 5);
            let mut expected = times.clone();
            for x in expected[..5].iter_mut() { x.advance_by(frontier.borrow()); }
            assert_eq!(store.to_vec(), expected, "advance by {frontier:?}");
        }
        // `less_equal_to` agrees with the owned order, for a point wider than the column and for a
        // point with a coordinate past what a lane holds.
        let store: ColTimes<T> = times.iter().cloned().collect();
        for point in [t(1, &[2]), t(2, &[5, 0, 2]), t(5, &[4, 3, 2, 1]), t(3, &[u64::MAX]), t(u64::MAX, &[])] {
            let expected: Vec<bool> = times.iter().map(|x| timely::PartialOrder::less_equal(x, &point)).collect();
            assert_eq!(store.less_equal_to(&point), expected, "at or before {point:?}");
        }
        let store: ColTimes<T> = times.iter().cloned().chain(times.iter().cloned()).collect();
        let rows: Vec<usize> = (0..store.len()).rev().collect();
        let actual: Antichain<T> = store.minimal(&rows).into_iter().map(|i| store.get(i)).collect();
        assert_eq!(store.minimal(&rows).len(), actual.len(), "one row per distinct minimal time");
        assert_eq!(actual, times.iter().cloned().collect::<Antichain<T>>());
    }
}
