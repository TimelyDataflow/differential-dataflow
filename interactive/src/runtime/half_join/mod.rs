//! The corgi half join: a [`Batcher`](differential_dataflow::batcher::Batcher) that releases a
//! lifted stream's updates once the arrangement can no longer gain rows that precede them, and a
//! [`HalfJoinTactic`](differential_dogs3::operators::half_join::HalfJoinTactic) that meets the
//! released updates with the arrangement's chunks, column at a time, and projects the pairs.
//! Both plug into dogs3's `half_join_with_tactic`, which owns progress, capabilities, and
//! yielding; the tactic owns which pairs meet and at what times.
//!
//! An update is `(key, (val, s))` at time `t`: `s` is a time as data, a `Prod` of `Int` lanes as
//! `lift` writes it, and `t` the update's own time. It meets each arranged row `(key, v1)` at time
//! `t2` with `t2 < t` in the total order on times (`≤` unless strict), giving
//! `(key', (val', s ∨ t2))` at time `t` with the product of the diffs, where `(key', val')` is the
//! projection over `(key, val, v1)`. The total order is the lexicographic order of the time lanes,
//! which is DD's `Ord` on these times.
//!
//! The batcher keeps arrivals in time order and releases them as runs, in the order it holds
//! them; the tactic takes a unit's runs a pass at a time and sorts each pass by identifier. A
//! [`Run`] is what passes between them.

use std::borrow::Cow;
use std::rc::Rc;

use differential_dataflow::trace::chunk::ChunkBatch;

use corgi::arrange::gather;
use corgi::Value as CValue;

use crate::runtime::chunk::{present_key, CorgiChunk};
use crate::runtime::col_times::ColTimes;
use crate::runtime::container::CorgiContainer;
use crate::ir::{Diff, Time};

mod batcher;
mod tactic;

pub(crate) use batcher::HalfJoinBatcher;
pub(crate) use tactic::CorgiHalfJoinTactic;

type CC = CorgiContainer<Time, Diff>;
type NativeBatch = Rc<ChunkBatch<CorgiChunk<Time, Diff>>>;

/// A run of released updates, as the batcher hands them to the tactic: in the order the batcher
/// held them, with keys as [`present_key`] presents them. One extraction releases several runs.
/// Runs are not consolidated: what one extraction releases from different chains may repeat a
/// row.
#[derive(Clone)]
pub(crate) struct Run {
    keys: CValue,
    vals: CValue,
    times: ColTimes<Time>,
    diffs: Vec<Diff>,
}

impl Run {
    /// These updates as one run.
    #[cfg(test)]
    pub(crate) fn new(keys: CValue, vals: CValue, times: ColTimes<Time>, diffs: Vec<Diff>) -> Self {
        Run { keys: present_key(keys), vals, times, diffs }
    }
    pub(crate) fn keys(&self) -> &CValue { &self.keys }
    pub(crate) fn vals(&self) -> &CValue { &self.vals }
    pub(crate) fn times(&self) -> &ColTimes<Time> { &self.times }
    pub(crate) fn diffs(&self) -> &[Diff] { &self.diffs }
}

/// Rows `rows` of released columns, from a time chunk.
struct Part<'a> {
    keys: CValue,
    vals: &'a CValue,
    /// The times, a lane at a time.
    times: Vec<Cow<'a, [i64]>>,
    diffs: &'a [Diff],
    rows: std::ops::Range<usize>,
}

impl Part<'_> {
    /// The part's rows as runs of at most `size` rows, their times its lanes, one for each of the
    /// scope's. Each run is gathered from one window of the part, so its reads stay within it.
    fn runs(&self, size: usize, out: &mut Vec<Run>) {
        let keys = present_key(self.keys.clone());
        for lo in self.rows.clone().step_by(size) {
            let hi = (lo + size).min(self.rows.end);
            let rows: Vec<usize> = (lo..hi).collect();
            let lanes = self.times.iter().map(|lane| lane[lo..hi].to_vec()).collect();
            out.push(Run {
                keys: gather(&keys, &rows),
                vals: gather(self.vals, &rows),
                times: ColTimes::from_lanes(lanes, rows.len()),
                diffs: rows.iter().map(|&i| self.diffs[i]).collect(),
            });
        }
    }
}

/// The rows of `c` at `rows`, in that order.
fn gather_rows(c: &CC, rows: &[usize]) -> CC {
    CorgiContainer {
        keys: gather(&c.keys, rows),
        vals: gather(&c.vals, rows),
        times: c.times.gather(rows),
        diffs: rows.iter().map(|&i| c.diffs[i]).collect(),
    }
}

#[cfg(test)]
mod test_util {
    use super::*;

    /// The time `[outer, inner]`, at scope depth one.
    pub(super) fn t(outer: u64, inner: u64) -> Time { Time::new(smallvec::smallvec![outer, inner]) }
    pub(super) fn ints(xs: &[i64]) -> CValue { CValue::i64(xs.to_vec()) }
    /// Times at scope depth one, as a column of the scope's width, as every batch of it is.
    pub(super) fn times(ts: &[Time]) -> ColTimes<Time> { ColTimes::from_times(ts, 2) }
    pub(super) fn lifted(s: &[(i64, i64)]) -> CValue { CValue::Prod(vec![ints(&s.iter().map(|p| p.0).collect::<Vec<_>>()), ints(&s.iter().map(|p| p.1).collect::<Vec<_>>())]) }
    pub(super) fn container(keys: &[i64], vals: &[i64], s: &[(i64, i64)], times: &[Time], diffs: &[Diff]) -> CC {
        CorgiContainer { keys: ints(keys), vals: CValue::Prod(vec![ints(vals), lifted(s)]), times: ColTimes::from_times(times, 2), diffs: diffs.to_vec() }
    }
    /// A row's key or value as a feed writes it: an integer, or a tuple of them.
    pub(super) fn int(n: i64) -> String { n.to_string() }
    pub(super) fn tup(xs: Vec<String>) -> String { format!("tuple({})", xs.join(",")) }

    /// A deterministic source of small numbers.
    pub(super) struct Rng(pub(super) u64);
    impl Rng {
        pub(super) fn below(&mut self, n: u64) -> u64 {
            self.0 = self.0.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            (self.0 >> 33) % n
        }
        pub(super) fn diff(&mut self) -> Diff { if self.below(3) == 0 { -1 } else { 1 } }
    }

    pub(super) fn consolidated(mut rows: Vec<((String, String), Time, Diff)>) -> Vec<((String, String), Time, Diff)> {
        differential_dataflow::consolidation::consolidate_updates(&mut rows);
        rows
    }
}
