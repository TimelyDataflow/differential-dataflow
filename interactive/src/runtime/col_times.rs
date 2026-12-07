//! Per-tuple times for `CorgiChunk`, stored as corgi integer columns.
//!
//! Every DDIR time is a product of integers: an epoch and one coordinate per enclosing scope.
//! A column of them is `width` corgi `Int` leaves held as `i64`s, one lane per coordinate,
//! `width` the most coordinates any row carries; shorter rows are padded with zero, each
//! coordinate's minimum. Because the lanes are corgi columns, a chunk's times sort, survey and
//! gather together with its keys and values in one corgi call: [`ColTimes::value`] is the lanes as
//! one `Prod`, and [`ColTimes::from_value`] takes such a `Prod` back. A timestamp is only built
//! where DD wants one (`get`, `to_vec`, and the residual frontier).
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
//! product with no fields has none. A column whose rows are all the minimum has one lane of zeros.
//!
//! The lanes are shared: cloning a column bumps reference counts, and an operation that rewrites
//! a lane in place copies it only when it is shared. A column is built a row at a time by a
//! [`TimesBuilder`], which owns its buffers until it is finished.

use std::cmp::Ordering;
use std::marker::PhantomData;

use corgi::Value as CValue;
use differential_dataflow::dynamic::pointstamp::{PointStamp, PointStampSummary};
use differential_dataflow::lattice::Lattice;
use timely::progress::frontier::AntichainRef;
use timely::progress::Timestamp;

/// A timestamp that is a sequence of integer coordinates, each with minimum zero.
/// Absent trailing coordinates are zero.
pub trait Lanes: Sized {
    /// The coordinates, in order.
    fn coordinates(&self) -> impl Iterator<Item = u64> + '_;
    /// The time with these coordinates; an iterator shorter than the time's own coordinates supplies zeros.
    fn from_coordinates(coords: impl Iterator<Item = u64>) -> Self;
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
/// `adds[j]` to lane `j`, where lanes beyond the column's width start at zero. A result that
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

    /// A column from lanes that each hold `len` rows. A column with rows and no lanes gets one
    /// lane of zeros.
    pub(crate) fn from_lanes(mut lanes: Vec<Vec<i64>>, len: usize) -> Self {
        assert!(lanes.iter().all(|lane| lane.len() == len), "every lane must hold {len} rows");
        if len > 0 && lanes.is_empty() { lanes.push(vec![0; len]); }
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
        if len > 0 && lanes.is_empty() { return Self::from_lanes(Vec::new(), len); }
        ColTimes { lanes, len, _t: PhantomData }
    }

    /// The number of lanes.
    pub(crate) fn width(&self) -> usize { self.lanes.len() }

    /// The lanes, borrowed: `lanes()[j][i]` is coordinate `j` of row `i`.
    pub fn lanes(&self) -> Vec<&[i64]> { self.lanes.iter().map(slice).collect() }

    /// Lane `j`, borrowed; `None` beyond the column's width, where every coordinate is zero.
    #[inline]
    pub fn lane_slice(&self, j: usize) -> Option<&[i64]> { self.lanes.get(j).map(slice) }

    /// The lanes as one corgi `Prod` of `width` lanes, those beyond the column's own width zeros.
    /// Sorted, surveyed or gathered beside keys and values, it orders rows as their times do.
    /// Padding writes a lane of zeros for each missing lane.
    pub(crate) fn value(&self, width: usize) -> CValue {
        assert!(width >= self.lanes.len(), "times narrowed to {width} lanes from {}", self.lanes.len());
        let mut lanes = self.lanes.clone();
        lanes.resize_with(width, || CValue::i64(vec![0; self.len]));
        CValue::Prod(lanes)
    }

    /// Coordinate `j` of row `i`, zero beyond the column's width.
    #[inline]
    fn at(&self, j: usize, i: usize) -> u64 {
        self.lanes.get(j).map_or(0, |lane| coordinate(slice(lane)[i]))
    }

    /// Rewrite lane `j` in place, which copies it only if it is shared.
    fn rewrite(&mut self, j: usize, f: impl FnOnce(&mut [i64])) {
        let lane = std::mem::replace(&mut self.lanes[j], CValue::Unit(0));
        let mut xs = lane.into_i64("time lane").unwrap();
        f(&mut xs);
        self.lanes[j] = CValue::i64(xs);
    }

    /// Add zero lanes until the column has `width` lanes.
    fn widen(&mut self, width: usize) {
        while self.lanes.len() < width {
            self.lanes.push(CValue::i64(vec![0; self.len]));
        }
    }

    /// A new column of the selected rows, in selection order.
    pub(crate) fn gather(&self, rows: &[usize]) -> Self {
        let lanes = self.lanes.iter().map(|lane| corgi::arrange::gather(lane, rows)).collect();
        ColTimes { lanes, len: rows.len(), _t: PhantomData }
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

    /// Order this column's row `i` against `other`'s row `j`.
    #[inline]
    pub(crate) fn cmp_cross(&self, i: usize, other: &ColTimes<T>, j: usize) -> Ordering {
        for k in 0..self.lanes.len().max(other.lanes.len()) {
            match self.at(k, i).cmp(&other.at(k, j)) {
                Ordering::Equal => continue,
                o => return o,
            }
        }
        Ordering::Equal
    }

    /// Advance rows `0..end` by `frontier`, in place, and say whether any time changed. Advancing
    /// by a frontier is the meet over its elements of the joins with each; in a product of chains
    /// that is the join with the elements' meet, so each lane takes a max with one constant. An
    /// empty frontier leaves rows unchanged. A lane that the max would not change is not
    /// rewritten, so it is not copied when shared.
    pub(crate) fn advance_by(&mut self, frontier: AntichainRef<T>, end: usize) -> bool where T: Lanes {
        if frontier.is_empty() || end == 0 { return false; }
        let mut meet: Option<Vec<u64>> = None;
        for f in frontier.iter() {
            match &mut meet {
                // Coordinates absent from either side are zero, so the meet is as short as the shortest.
                Some(m) => {
                    let mut len = 0;
                    for (m, x) in m.iter_mut().zip(f.coordinates()) { *m = (*m).min(x); len += 1; }
                    m.truncate(len);
                }
                None => meet = Some(f.coordinates().collect()),
            }
        }
        let meet = meet.unwrap();
        let mut changed = false;
        for (j, &m) in meet.iter().enumerate() {
            if m == 0 { continue; }
            let m = held(m);
            if self.lane_slice(j).is_some_and(|lane| lane[..end].iter().all(|&x| x >= m)) { continue; }
            self.widen(j + 1);
            self.rewrite(j, |lane| for x in &mut lane[..end] { *x = (*x).max(m); });
            changed = true;
        }
        changed
    }

    /// For each row, whether some element of `frontier` is less than or equal to it.
    pub(crate) fn beyond(&self, frontier: AntichainRef<T>) -> Vec<bool> where T: Lanes {
        let lanes = self.lanes();
        let mut beyond = vec![false; self.len];
        let mut dominated = vec![true; self.len];
        for f in frontier.iter() {
            dominated.fill(true);
            for (j, bound) in f.coordinates().enumerate() {
                if bound == 0 { continue; }
                let bound = held(bound);
                match lanes.get(j) {
                    Some(lane) => for (d, &x) in dominated.iter_mut().zip(lane.iter()) { *d &= bound <= x; },
                    None => dominated.fill(false),
                }
            }
            for (b, &d) in beyond.iter_mut().zip(&dominated) { *b |= d; }
        }
        beyond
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

    /// Coordinate `k` of every row, as a corgi column, zero where the column is narrower. Shares
    /// the lane's buffer.
    pub(crate) fn lane_value(&self, k: usize) -> CValue {
        self.lanes.get(k).cloned().unwrap_or_else(|| CValue::i64(vec![0; self.len]))
    }

    /// Coordinate `k` of every row, zero where the column is narrower.
    pub fn lane(&self, k: usize) -> Vec<u64> {
        self.lanes.get(k).map_or_else(|| vec![0; self.len], |lane| slice(lane).iter().map(|&x| coordinate(x)).collect())
    }

    /// Raise coordinate `k` of each row to at least `values[i]`: the join with a time that is
    /// `values[i]` at coordinate `k` and zero elsewhere.
    pub(crate) fn lane_max(&mut self, k: usize, values: &[u64]) {
        assert_eq!(values.len(), self.len);
        self.widen(k + 1);
        self.rewrite(k, |lane| for (x, &v) in lane.iter_mut().zip(values) { *x = (*x).max(held(v)); });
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
        self.widen(adds.len());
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

impl<T: Lanes> FromIterator<T> for ColTimes<T> {
    fn from_iter<I: IntoIterator<Item = T>>(iter: I) -> Self {
        let mut out = TimesBuilder::default();
        for t in iter { out.push(&t); }
        out.finish()
    }
}

impl<'a, T: Lanes> FromIterator<&'a T> for ColTimes<T> {
    fn from_iter<I: IntoIterator<Item = &'a T>>(iter: I) -> Self {
        let mut out = TimesBuilder::default();
        for t in iter { out.push(t); }
        out.finish()
    }
}

/// Builds a [`ColTimes`] a row or a range at a time, in buffers it owns.
pub(crate) struct TimesBuilder<T> {
    lanes: Vec<Vec<i64>>,
    len: usize,
    _t: PhantomData<T>,
}

impl<T> Default for TimesBuilder<T> {
    fn default() -> Self { TimesBuilder { lanes: Vec::new(), len: 0, _t: PhantomData } }
}

impl<T> TimesBuilder<T> {
    /// Add zero lanes until there are `width`.
    fn widen(&mut self, width: usize) {
        while self.lanes.len() < width {
            self.lanes.push(vec![0; self.len]);
        }
    }

    /// Append an owned time, each coordinate directly into its lane.
    pub(crate) fn push(&mut self, t: &T) where T: Lanes {
        let mut width = 0;
        for (j, x) in t.coordinates().enumerate() {
            if j == self.lanes.len() { self.lanes.push(vec![0; self.len]); }
            self.lanes[j].push(held(x));
            width = j + 1;
        }
        for lane in &mut self.lanes[width..] { lane.push(0); }
        self.len += 1;
    }

    /// Append the time with these coordinates, absent ones being zero.
    pub(crate) fn push_coordinates(&mut self, coords: &[u64]) {
        self.widen(coords.len());
        for (j, lane) in self.lanes.iter_mut().enumerate() { lane.push(coords.get(j).copied().map_or(0, held)); }
        self.len += 1;
    }

    /// Append rows `[s, e)` of `other`, one slice copy per lane.
    pub(crate) fn push_range(&mut self, other: &ColTimes<T>, s: usize, e: usize) {
        if e <= s { return; }
        self.widen(other.lanes.len());
        for (j, lane) in self.lanes.iter_mut().enumerate() {
            match other.lanes.get(j) {
                Some(src) => lane.extend_from_slice(&slice(src)[s..e]),
                None => lane.resize(lane.len() + (e - s), 0),
            }
        }
        self.len += e - s;
    }

    /// The column built.
    pub(crate) fn finish(self) -> ColTimes<T> { ColTimes::from_lanes(self.lanes, self.len) }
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
    fn range_copy_and_gather_across_widths() {
        let values = vec![t(0, &[]), t(1, &[2]), t(2, &[3, 4]), t(3, &[]), t(4, &[5, 6, 7])];
        let source: ColTimes<T> = values.iter().cloned().collect();
        let mut copy = TimesBuilder::default();
        copy.push(&t(9, &[8, 7]));
        copy.push_range(&source, 1, 4);
        copy.push_range(&source, 2, 2);
        copy.push_range(&source, 0, 5);
        let expected: Vec<_> = std::iter::once(t(9, &[8, 7]))
            .chain(values[1..4].iter().cloned()).chain(values.iter().cloned()).collect();
        assert_eq!(copy.finish().to_vec(), expected);
        let mut copy = TimesBuilder::default();
        copy.push_range(&source, 4, 5);
        assert_eq!(copy.finish().to_vec(), values[4..5]);
        let narrow: ColTimes<T> = values[..2].iter().cloned().collect();
        let mut wide = TimesBuilder::default();
        wide.push(&t(0, &[1, 2, 3]));
        wide.push_range(&narrow, 0, 2);
        assert_eq!(wide.finish().to_vec(), vec![t(0, &[1, 2, 3]), values[0].clone(), values[1].clone()]);
        assert_eq!(source.gather(&[4, 0, 4]).to_vec(), vec![values[4].clone(), values[0].clone(), values[4].clone()]);
        // A column of minimum times still has a lane, so its `Prod` has rows.
        let least: ColTimes<T> = vec![t(0, &[]); 3].into_iter().collect();
        assert_eq!(least.width(), 1);
        assert_eq!(least.value(1).len(), 3);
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
        let narrow: ColTimes<T> = times[..5].iter().cloned().collect();
        let column = store.value(store.width());
        let n = times.len();
        let (ia, ib): (Vec<usize>, Vec<usize>) = (0..n).flat_map(|i| (0..n).map(move |j| (i, j))).unzip();
        let signs = corgi::arrange::compare_idx(&column, &column, &ia, &ib);
        for ((&i, &j), sign) in ia.iter().zip(&ib).zip(signs) {
            assert_eq!(times[i].cmp(&times[j]), sign.cmp(&0), "{:?} vs {:?}", times[i], times[j]);
            if j < 5 {
                assert_eq!(times[i].cmp(&times[j]), store.cmp_cross(i, &narrow, j));
                assert_eq!(times[j].cmp(&times[i]), narrow.cmp_cross(j, &store, i));
            }
        }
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
        let delays = vec![3u64, 0, 1, 5, 0, 0];
        let mut raised = col.clone();
        raised.lane_max(2, &delays);
        let expected: Vec<T> = times.iter().zip(&delays).map(|(x, &d)| x.join(&t(0, &[0, d]))).collect();
        assert_eq!(raised.to_vec(), expected);
        assert_eq!(col.lane(1), vec![0, 2, 1, 0, 4, 5]);
        assert_eq!(col.lane(9), vec![0; 6]);
        let mut cut = col.clone();
        cut.truncate(2);
        assert_eq!(cut.to_vec(), vec![t(0, &[]), t(0, &[2]), t(1, &[1]), t(2, &[0]), t(3, &[4]), t(1, &[5])]);
        let raw: Vec<Vec<u64>> = (0..col.width()).map(|j| col.lane(j)).collect();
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
            store.advance_by(frontier.borrow(), 5);
            let mut expected = times.clone();
            for x in expected[..5].iter_mut() { x.advance_by(frontier.borrow()); }
            assert_eq!(store.to_vec(), expected, "advance by {frontier:?}");
        }
        let store: ColTimes<T> = times.iter().cloned().chain(times.iter().cloned()).collect();
        let rows: Vec<usize> = (0..store.len()).rev().collect();
        let actual: Antichain<T> = store.minimal(&rows).into_iter().map(|i| store.get(i)).collect();
        assert_eq!(store.minimal(&rows).len(), actual.len(), "one row per distinct minimal time");
        assert_eq!(actual, times.iter().cloned().collect::<Antichain<T>>());
    }
}
