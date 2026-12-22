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

use corgi::{publish, Field, Heap, Lens};
#[cfg(test)]
use corgi::Root;

use crate::runtime::chunk::{present_key, CorgiChunk, Key};
use crate::runtime::col_times::ColTimes;
use crate::runtime::container::CorgiContainer;
use crate::ir::Time;
use crate::runtime::diffs::Diffs;

mod batcher;
mod tactic;

pub(crate) use batcher::HalfJoinBatcher;
pub(crate) use tactic::CorgiHalfJoinTactic;

type CC = CorgiContainer<Time>;
type NativeBatch = Rc<ChunkBatch<CorgiChunk<Time>>>;

/// Released updates in the order the batcher held them. Identifiers can
/// be out of order and updates from different chains can repeat. One
/// extraction can release several runs.
pub(crate) type Run = super::chunk::Indexed<Time>;

/// Rows `rows` of released columns, from a time chunk.
struct Part<'a> {
    keys: Field<'a>,
    vals: Field<'a>,
    /// The times, a lane at a time.
    times: Vec<Cow<'a, [i64]>>,
    diffs: &'a Diffs,
    rows: std::ops::Range<usize>,
}

impl Part<'_> {
    /// The part's rows as runs of at most `size` rows, their times written as `width` lanes. Each
    /// run is gathered from one window of the part, so its reads stay within it.
    fn runs(&self, size: usize, width: usize, out: &mut Vec<Run>) {
        let mut h = Heap::new();
        let k = self.keys.import(&mut h);
        let v = self.vals.import(&mut h);
        let d = self.diffs.frame().import(&mut h);
        for lo in self.rows.clone().step_by(size) {
            let rows = lo..(lo + size).min(self.rows.end);
            let lanes = (0..width).map(|lane| match self.times.get(lane) {
                Some(times) => times[rows.clone()].iter().map(|&t| t as u64).collect(),
                None => vec![0; rows.len()],
            }).collect();
            let keys = h.gather_spans(&[&k], &[0], &[lo], Lens::All(rows.len()));
            let keys = present_key(&mut h, keys);
            let vals = h.gather_spans(&[&v], &[0], &[lo], Lens::All(rows.len()));
            out.push(Run::from_key(
                Key::split(&mut h, keys), publish(&mut h, vals).unwrap(),
                ColTimes::from_raw_lanes(lanes, rows.len()),
                self.diffs.algebra().span(&mut h, &d, rows),
            ));
        }
    }
}

/// The rows of `c` at `rows`, in that order.
fn gather_rows(c: &CC, rows: &[usize]) -> CC {
    let mut h = Heap::new();
    let [keys, vals] = [&c.keys, &c.vals].map(|root| {
        let column = root.import(&mut h);
        let selected = h.gather_rows(&column, rows);
        publish(&mut h, selected).unwrap()
    });
    let diffs = c.diffs.frame().import(&mut h);
    CorgiContainer {
        keys, vals,
        times: c.times.gather(rows),
        diffs: c.diffs.algebra().gather(&mut h, &diffs, rows),
    }
}

#[cfg(test)]
mod test_util {
    use crate::ir::Diff;
    use crate::runtime::fixtures as f;
    use super::*;

    /// The time `[outer, inner]`, at scope depth one.
    pub(super) fn t(outer: u64, inner: u64) -> Time { crate::server::host_point([outer, inner]).unwrap() }
    pub(super) fn ints(xs: &[i64]) -> Root { f::ints(xs.iter().copied()) }
    pub(super) fn lifted(s: &[(i64, i64)]) -> Root { f::product(vec![ints(&s.iter().map(|p| p.0).collect::<Vec<_>>()), ints(&s.iter().map(|p| p.1).collect::<Vec<_>>())]) }
    pub(super) fn container(keys: &[i64], vals: &[i64], s: &[(i64, i64)], times: &[Time], diffs: &[Diff]) -> CC {
        CorgiContainer { keys: ints(keys), vals: f::product(vec![ints(vals), lifted(s)]), times: times.iter().cloned().collect(), diffs: diffs.to_vec().into() }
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
