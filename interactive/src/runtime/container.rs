//! The corgi-native container: corgi columns for the (key,val) payload, times as a lane column,
//! diffs a plain Rust Vec; its gathers and path summary run on a corgi heap. This is what flows
//! on dataflow edges in the corgi backend; operators transform block→block via `eval_graph` with
//! NO per-op transcode.
//!
//! Trait surface: `Accountable + Default + Clone` (= `timely::Container`) for dataflow edges,
//! `Negate`/`Enter`/`Leave`/`ResultsIn` for iterative scopes, and `ContainerBytes` (in
//! `bytes`) for crossing a process boundary. Splitting one of these across
//! workers is [`exchange`](crate::runtime::exchange)'s job.

use timely::Accountable;
use timely::progress::Timestamp;

use differential_dataflow::collection::containers::{Enter, Leave, Negate, ResultsIn};

use corgi::flat::col::{Affine, Kind};
use corgi::flat::heap::{Ends, Heap, V};
use corgi::flat::kernels::wise::{Bin, Num, Pred};

use crate::runtime::chunk::CorgiDiff;
use crate::runtime::col_times::{ColTimes, LaneSummary, Lanes};
use crate::runtime::feed::print;
use crate::runtime::heap;

/// A batch of `(key, val, time, diff)` updates: payload columnar (corgi), times as lanes, diffs native Rust.
///
/// Same payload as the chunk contents in [`chunk`](crate::runtime::chunk), and the two should
/// eventually be ONE type — see the note on the chunk's `Inner`. They share their time storage,
/// and differ in invariants (sorted+consolidated+shared there, raw+owned here) and in their diffs
/// (a corgi column there, a `Vec` here).
///
/// The times and diffs are private: callers read them as columns ([`CorgiContainer::times`],
/// [`CorgiContainer::diffs`]) and change them by the methods here, which move all four columns
/// together and keep their row counts equal.
pub struct CorgiContainer<T, R> {
    /// Key column (corgi columnar `Value`).
    pub keys: corgi::Value,
    /// Val column (corgi columnar `Value`).
    pub vals: corgi::Value,
    /// Per-update times as lanes, which corgi gathers beside the keys and values.
    times: ColTimes<T>,
    /// Per-update diffs.
    diffs: Vec<R>,
}

impl<T, R> CorgiContainer<T, R> {
    /// The updates `(keys[i], vals[i], times[i], diffs[i])`. The four columns have one length.
    pub fn new(keys: corgi::Value, vals: corgi::Value, times: ColTimes<T>, diffs: Vec<R>) -> Self {
        let rows = diffs.len();
        assert!(times.len() == rows && keys.len() == rows && vals.len() == rows,
            "corgi container: {} keys, {} vals, {} times and {rows} diffs", keys.len(), vals.len(), times.len());
        CorgiContainer { keys, vals, times, diffs }
    }

    /// The number of updates.
    pub fn len(&self) -> usize { self.diffs.len() }

    pub fn is_empty(&self) -> bool { self.diffs.is_empty() }

    /// The times, as lanes.
    pub fn times(&self) -> &ColTimes<T> { &self.times }

    /// The diffs.
    pub fn diffs(&self) -> &[R] { &self.diffs }

    /// The four columns: keys, vals, times and diffs.
    pub fn into_parts(self) -> (corgi::Value, corgi::Value, ColTimes<T>, Vec<R>) { (self.keys, self.vals, self.times, self.diffs) }

    /// The same updates with these keys and values, one for each.
    pub(crate) fn with_payload(self, keys: corgi::Value, vals: corgi::Value) -> Self {
        CorgiContainer::new(keys, vals, self.times, self.diffs)
    }

    /// The updates `rows`, in that order, with these keys and values, one for each: a row's time
    /// and diff are gathered, and repeat where a row does. One heap gathers both.
    pub(crate) fn regather(&self, keys: corgi::Value, vals: corgi::Value, rows: &[usize]) -> Self where R: CorgiDiff {
        if rows.is_empty() { return CorgiContainer::new(keys, vals, ColTimes::default(), Vec::new()); }
        let mut h = Heap::new();
        let times = self.times.view(&mut h);
        let diffs = h.leaf(R::lane(&self.diffs));
        let times = h.gather_rows(&times, rows);
        let diffs = h.gather_rows(&diffs, rows);
        // The times and the diffs are read out together, in one readout. The gathers wrote both
        // columns: no input to share.
        let mut read = heap::read_all(h, &corgi::Value::Unit(0), vec![times, diffs]).into_iter();
        let (times, diffs) = (read.next().unwrap(), read.next().unwrap());
        CorgiContainer::new(keys, vals, ColTimes::from_value(times, rows.len()), R::from_column(diffs))
    }

    /// The updates `rows`, in that order: one heap gathers the four columns.
    pub(crate) fn select(&self, rows: &[usize]) -> Self where R: CorgiDiff {
        if rows.is_empty() { return CorgiContainer::default(); }
        let mut h = Heap::new();
        let (updates, diffs) = self.view(&mut h);
        let updates = h.gather_rows(&updates, rows);
        let diffs = h.gather_rows(&diffs, rows);
        // The gathers wrote every column: no input to share.
        Self::read_all(h, &corgi::Value::Unit(0), updates, diffs)
    }

    /// The keys, values and times as one product, and the diffs, viewed in `h`: borrowed, not
    /// copied.
    fn view<'a>(&'a self, h: &mut Heap<'a>) -> (V, V) where R: CorgiDiff {
        let keys = heap::view(h, &self.keys);
        let vals = heap::view(h, &self.vals);
        let times = self.times.view(h);
        let updates = h.prod([keys, vals, times]);
        (updates, h.leaf(R::lane(&self.diffs)))
    }

    /// Updates that `h` holds, as [`CorgiContainer::view`] lays them out, read out in one readout
    /// that consumes the heap ([`heap::read_all`]), sharing `input`'s columns where the heap left
    /// them unchanged.
    fn read_all(h: Heap, input: &corgi::Value, updates: V, diffs: V) -> Self where R: CorgiDiff {
        let mut read = heap::read_all(h, input, vec![updates, diffs]).into_iter();
        let (updates, diffs) = (read.next().unwrap(), R::from_column(read.next().unwrap()));
        let mut fields = updates.into_prod("container updates").unwrap();
        let times = ColTimes::from_value(fields.pop().unwrap(), diffs.len());
        let vals = fields.pop().unwrap();
        let keys = fields.pop().unwrap();
        CorgiContainer::new(keys, vals, times, diffs)
    }
}

impl<T, R> Default for CorgiContainer<T, R> {
    fn default() -> Self {
        // Empty sentinel columns (shape-agnostic length-0 unit columns).
        CorgiContainer { keys: corgi::Value::Unit(0), vals: corgi::Value::Unit(0), times: ColTimes::default(), diffs: Vec::new() }
    }
}

impl<T, R: Clone> Clone for CorgiContainer<T, R> {
    fn clone(&self) -> Self {
        // corgi `Value` clone is an Arc bump on the leaf buffers — columns are shared, not copied.
        CorgiContainer { keys: self.keys.clone(), vals: self.vals.clone(), times: self.times.clone(), diffs: self.diffs.clone() }
    }
}

impl<T: 'static, R: 'static> Accountable for CorgiContainer<T, R> {
    #[inline]
    fn record_count(&self) -> i64 {
        self.diffs.len() as i64
    }
}

impl<T: Lanes + 'static, R: Clone + 'static> CorgiContainer<T, R> {
    /// Test convenience: a container from updates whose keys and values are written as a feed
    /// writes them, at the collection's shapes.
    #[cfg(test)]
    pub(crate) fn from_updates(updates: Vec<((String, String), T, R)>, kshape: &corgi::Shape, vshape: &corgi::Shape) -> Self {
        let mut decoder = crate::runtime::feed::FeedDecoder::new(kshape, vshape);
        let (mut times, mut diffs) = (Vec::with_capacity(updates.len()), Vec::with_capacity(updates.len()));
        for ((key, val), time, diff) in updates {
            decoder.push(&key, Some(&val), 1).unwrap();
            times.push(time);
            diffs.push(diff);
        }
        let Updates { keys, vals, .. } = decoder.finish();
        CorgiContainer::new(keys, vals, times.into_iter().collect(), diffs)
    }

    /// Test convenience: the container's updates, their keys and values printed as a feed writes
    /// them.
    #[cfg(test)]
    pub(crate) fn into_updates(self) -> Vec<((String, String), T, R)> {
        let rows = (0..self.diffs.len()).map(|i| (print(&self.keys, i), print(&self.vals, i)));
        rows.zip(self.times.to_vec()).zip(self.diffs).map(|((row, time), diff)| (row, time, diff)).collect()
    }
}

impl<T> CorgiContainer<T, crate::ir::Diff> {
    /// The updates without their times.
    pub fn without_times(self) -> Updates {
        Updates { keys: self.keys, vals: self.vals, diffs: self.diffs }
    }
}

/// A collection's updates as columns, without times: update `i` is row `i` of `keys` and `vals`,
/// with multiplicity `diffs[i]`. What a feed brings in, and what a snapshot gives back.
#[derive(Clone, Debug, PartialEq)]
pub struct Updates {
    pub keys: corgi::Value,
    pub vals: corgi::Value,
    pub diffs: Vec<crate::ir::Diff>,
}

impl Updates {
    /// No updates, at these shapes.
    pub(crate) fn empty((k, v): &(corgi::Shape, corgi::Shape)) -> Self {
        Updates { keys: corgi::Value::empty(k), vals: corgi::Value::empty(v), diffs: Vec::new() }
    }

    pub fn len(&self) -> usize {
        self.diffs.len()
    }

    pub fn is_empty(&self) -> bool {
        self.diffs.is_empty()
    }

    /// The updates at `rows`, in that order: one heap gathers the three columns.
    pub fn select(&self, rows: &[usize]) -> Self {
        let mut h = Heap::new();
        let (updates, diffs) = self.view(&mut h);
        let updates = h.gather_rows(&updates, rows);
        let diffs = h.gather_rows(&diffs, rows);
        // The gathers wrote every column: no input to share.
        Updates::read_all(h, &corgi::Value::Unit(0), updates, diffs)
    }

    /// The keys and values as one product, and the diffs, viewed in `h`: borrowed, not copied.
    fn view<'a>(&'a self, h: &mut Heap<'a>) -> (V, V) {
        let keys = heap::view(h, &self.keys);
        let vals = heap::view(h, &self.vals);
        (h.prod([keys, vals]), h.leaf(<crate::ir::Diff as CorgiDiff>::lane(&self.diffs)))
    }

    /// Updates that `h` holds, as [`Updates::view`] lays them out, read out in one readout that
    /// consumes the heap ([`heap::read_all`]), sharing `input`'s columns where the heap left them
    /// unchanged.
    fn read_all(h: Heap, input: &corgi::Value, updates: V, diffs: V) -> Self {
        let mut read = heap::read_all(h, input, vec![updates, diffs]).into_iter();
        let (updates, diffs) = (read.next().unwrap(), read.next().unwrap());
        let diffs = <crate::ir::Diff as CorgiDiff>::from_column(diffs);
        let mut fields = updates.into_prod("updates").unwrap();
        let vals = fields.pop().unwrap();
        let keys = fields.pop().unwrap();
        Updates { keys, vals, diffs }
    }

    /// `parts`, all of the shapes `shape`, as one: the updates of equal key and value summed, those
    /// summing to zero dropped, and the rest in key-then-value order.
    pub fn consolidate(parts: Vec<Updates>, shape: &(corgi::Shape, corgi::Shape)) -> Updates {
        let parts: Vec<Updates> = parts.into_iter().filter(|p| !p.is_empty()).collect();
        if parts.is_empty() {
            return Updates::empty(shape);
        }
        // The parts end to end, as one key-and-value column, then sorted, on one heap.
        let mut h = Heap::new();
        let views: Vec<(V, V)> = parts.iter().map(|p| p.view(&mut h)).collect();
        let rows = heap::concat(&mut h, &views.iter().map(|v| &v.0).collect::<Vec<_>>());
        let diffs = heap::concat(&mut h, &views.iter().map(|v| &v.1).collect::<Vec<_>>());
        // The sort marks runs of equal rows as it orders them; one sum per run, wrapping.
        let n = h.rows(&rows);
        let (order, starts) = h.sort_rows(&rows, Ends::Affine(Affine::stride(n, 1)));
        let (at, sums) = heap::consolidate(&mut h, &diffs, &order, &starts);
        let rows = h.route_to(&rows, &at);
        // The heap made every column read out (the route's gather, the sums): no input to share.
        Updates::read_all(h, &corgi::Value::Unit(0), rows, sums)
    }

    /// The updates as text: each key and value as a feed writes it ([`print`]), and its diff.
    pub fn rows(&self) -> Vec<(String, String, crate::ir::Diff)> {
        (0..self.len()).map(|i| (print(&self.keys, i), print(&self.vals, i), self.diffs[i])).collect()
    }
}

// Commands cross Timely as serde records; the columns travel in corgi's byte encoding.
impl serde::Serialize for Updates {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let encode = |v: &corgi::Value| {
            let mut bytes = Vec::with_capacity(corgi::bytes::length_in_bytes(v));
            corgi::bytes::write_to(v, &mut bytes).map(|()| bytes).map_err(serde::ser::Error::custom)
        };
        serde::Serialize::serialize(&(encode(&self.keys)?, encode(&self.vals)?, &self.diffs), serializer)
    }
}

impl<'de> serde::Deserialize<'de> for Updates {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let (keys, vals, diffs): (Vec<u8>, Vec<u8>, Vec<crate::ir::Diff>) = serde::Deserialize::deserialize(deserializer)?;
        let decode = |bytes: &[u8]| corgi::bytes::read_from(bytes).map(|(v, _)| v).map_err(serde::de::Error::custom);
        Ok(Updates { keys: decode(&keys)?, vals: decode(&vals)?, diffs })
    }
}

// --- Container traits required by the `Backend` bound + iterative scopes ---
// Diffs live in Rust and times in lanes, so these are plain passes; the corgi key/val columns only
// move (`gather`) when `ResultsIn` drops rows. `Enter`/`Leave` are identity for DDIR's same-Time
// dynamic timestamp model (region entry doesn't change the time type; `leave_dynamic` pops the coord).
// The lanes change where the scope does: the renderer adds the child's lane after `Enter`, and pops
// it before `Leave`, each by a `ResultsIn` summary.

impl<T: Timestamp, R: CorgiDiff> Negate for CorgiContainer<T, R> {
    /// Negates every diff, wrapping: the least diff is its own negation.
    fn negate(mut self) -> Self {
        for d in self.diffs.iter_mut() {
            d.negate_wrapping();
        }
        self
    }
}

impl<T: Timestamp, R: 'static> Enter<T, T> for CorgiContainer<T, R> {
    type InnerContainer = Self;
    fn enter(self) -> Self {
        self
    }
}

impl<T: Timestamp, R: 'static> Leave<T, T> for CorgiContainer<T, R> {
    type OuterContainer = Self;
    fn leave(self) -> Self {
        self
    }
}

impl<T: Timestamp, R: CorgiDiff> ResultsIn<T::Summary> for CorgiContainer<T, R>
where
    T::Summary: LaneSummary,
{
    /// The summary applies lane by lane, on one heap: keep the first `retain` lanes (all if
    /// `None`), and at least one; then add `adds[j]` to lane `j`. A summary with more `adds` than
    /// the column has lanes adds lanes of zeros first: entering a scope is such a summary, of zeros
    /// one lane wider. A row whose result overflows is dropped, as the owned summary's `None`
    /// drops it. When no row is dropped, the keys, values and diffs are kept as they are.
    fn results_in(self, step: &T::Summary) -> Self {
        if self.is_empty() { return self; }
        let (retain, adds) = step.lane_steps();
        let n = self.len();
        let width = self.times.width();
        let kept = retain.map_or(width, |r| r.min(width));
        let mut h = Heap::new();
        let (updates, diffs) = self.view(&mut h);
        let times = h.field_of(&updates, 2);
        let (mut lanes, mut over) = (Vec::new(), None);
        for j in 0..kept.max(adds.len()).max(1) {
            // A lane past those kept is zeros: a lane a summary adds, or the one lane of a summary
            // that keeps none.
            let lane = if j < kept { h.field_of(&times, j) } else { h.affine_leaf(Affine::constant(0, n), Kind::I64) };
            let add = adds.get(j).copied().unwrap_or(0);
            if add == 0 { lanes.push(lane); continue; }
            // Coordinates are below `2^63`. A row past `i64::MAX - add` overflows, and an addend
            // past `i64::MAX` overflows every row; corgi's own add would wrap.
            let limit = i64::try_from(add).map_or(-1, |add| i64::MAX - add);
            let shared = h.share(&lane);
            let past = h.cmp_k(shared, Pred::Gt, Num::I(limit));
            over = Some(match over { Some(over) => h.bin(over, past, Bin::Or), None => past });
            let addend = h.affine_leaf(Affine::constant(add as i64, n), Kind::I64);
            lanes.push(h.bin(lane, addend, Bin::Add));
        }
        h.release(times);
        let times = h.prod(lanes);
        match over {
            Some(over) if heap::count(&h, &over) > 0 => {
                let (keys, vals) = (h.field_of(&updates, 0), h.field_of(&updates, 1));
                let updates = h.prod([keys, vals, times]);
                let alive = heap::not(&mut h, over);
                let shared = h.share(&alive);
                let updates = heap::select(&mut h, alive, updates);
                let diffs = heap::select(&mut h, shared, diffs);
                // The selections wrote every column: no input to share.
                Self::read_all(h, &corgi::Value::Unit(0), updates, diffs)
            }
            _ => {
                // Lanes the summary left unchanged are shared with `self`, not copied.
                let input = self.times.value();
                let times = heap::read_all(h, &input, vec![times]).pop().unwrap();
                CorgiContainer::new(self.keys, self.vals, ColTimes::from_value(times, n), self.diffs)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use differential_dataflow::dynamic::pointstamp::PointStampSummary;
    use timely::progress::PathSummary;

    type T = crate::ir::Time;

    fn t(outer: u64, coords: &[u64]) -> T {
        T::new(std::iter::once(outer).chain(coords.iter().copied()).collect())
    }

    /// A path summary on every row agrees with the summary on owned times: lanes kept, added and
    /// raised, and a row whose result overflows dropped with its key, value and diff.
    #[test]
    fn results_in_matches_owned_times() {
        let times: Vec<T> = vec![t(0, &[]), t(0, &[2]), t(1, &[1, 1]), t(2, &[0, 3]), t(3, &[4]), t(1, &[5, 0, 2])];
        let n = times.len();
        let keys = corgi::Value::i64((0..n as i64).collect());
        let vals = corgi::Value::Prod(vec![corgi::Value::i64((0..n as i64).map(|i| 10 * i).collect())]);
        let diffs: Vec<i64> = (1..=n as i64).collect();
        let container = CorgiContainer::new(keys, vals, times.iter().cloned().collect(), diffs.clone());
        // Coordinates are held below `2^63`: a result past that is dropped, as an owned summary
        // drops one past `u64::MAX`. An addend past `i64::MAX` drops every row.
        let steps = [
            PointStampSummary { retain: None, actions: vec![0, 0, 1] },
            PointStampSummary { retain: Some(2), actions: vec![1] },
            PointStampSummary { retain: Some(1), actions: vec![0, 7] },
            PointStampSummary { retain: None, actions: vec![0, 0, 0, 0, 1] },
            PointStampSummary { retain: Some(0), actions: vec![] },
            PointStampSummary { retain: None, actions: vec![0, (1 << 63) - 3] },
            PointStampSummary { retain: None, actions: vec![0, 1 << 63] },
        ];
        for step in &steps {
            let out = container.clone().results_in(step);
            let expected: Vec<(usize, T)> = times.iter().enumerate()
                .filter_map(|(i, x)| step.results_in(x).filter(|y| y.iter().all(|&c| c < 1 << 63)).map(|y| (i, y)))
                .collect();
            assert_eq!(out.times().to_vec(), expected.iter().map(|(_, y)| y.clone()).collect::<Vec<_>>(), "{step:?}");
            assert_eq!(out.diffs(), &expected.iter().map(|(i, _)| diffs[*i]).collect::<Vec<_>>()[..], "{step:?}");
            let kept: Vec<i64> = expected.iter().map(|(i, _)| *i as i64).collect();
            assert_eq!(&*out.keys.as_i64("keys").unwrap(), &kept[..], "{step:?}");
            // The summary made new lanes: the original's are unchanged.
            assert_eq!(container.times().to_vec(), times);
        }
        assert_eq!(&*container.clone().results_in(&steps[5]).keys.as_i64("keys").unwrap(), &[0, 1, 2, 3]);
        assert!(container.clone().results_in(&steps[6]).is_empty());
    }
}
