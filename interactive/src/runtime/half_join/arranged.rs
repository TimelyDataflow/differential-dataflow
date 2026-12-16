//! A scalar lift of an arrangement can wait as a chunk handle. Release disjoint
//! time windows, then gather the matching rows into the ordinary tactic's runs.
use super::{
    CC, CorgiChunk, CorgiHalfJoinTactic, Diff, Heap, NativeBatch, Rc, Run, Time, gather, publish,
};
use crate::runtime::{col_times::Lanes, search::matching_ranges};
use differential_dataflow::batcher::{Batcher, Extract};
use differential_dataflow::trace::Span;
use differential_dogs3::operators::half_join::HalfJoinTactic;
use std::cell::RefCell;
use std::collections::BTreeMap;
use timely::progress::{Antichain, frontier::AntichainRef};

type Spans = Vec<Span<Time, NativeBatch>>;
/// Across partial releases, pay for at most one chunk's worth of timestamp
/// probes. Then index the suffix once, including keys absent at this release.
enum Access {
    Probe { remaining: usize },
    Indexed(BTreeMap<u64, Vec<usize>>),
}
fn scalar(t: &Time) -> u64 {
    debug_assert!(t.iter().len() <= 1);
    t.iter().next().copied().unwrap_or(0)
}

#[derive(Clone)]
pub(crate) struct Window {
    chunk: CorgiChunk<Time, Diff>,
    since: u64,
    lower: u64,
    upper: Option<u64>,
    whole: bool,
    // Shared by successive releases of this chunk.
    access: Rc<RefCell<Access>>,
}

pub(crate) struct Windows {
    strict: bool,
    since: u64,
    // Group by the earliest time that could still be released. A stalled
    // frontier needs only the minimum, even when more spans arrive.
    held: BTreeMap<u64, Vec<Window>>,
    lower: Antichain<Time>,
}

impl Windows {
    pub(crate) fn new(strict: bool, since: Time) -> Self {
        Self {
            strict,
            since: scalar(&since),
            held: BTreeMap::new(),
            lower: Antichain::new(),
        }
    }
}

impl Batcher<Spans> for Windows {
    fn insert(&mut self, spans: &mut Spans) {
        for mut span in spans.drain(..) {
            let Some(batch) = span.inner.take() else {
                continue;
            };
            // Compaction or an as-of read may put rows beyond the original
            // upper. Extend it to cover the advanced times (including MAX).
            let floor = span
                .desc
                .since()
                .elements()
                .first()
                .map(scalar)
                .unwrap_or(0)
                .max(self.since);
            let lo = scalar(&span.lower().elements()[0]).max(self.since);
            let upper = span
                .upper()
                .elements()
                .first()
                .and_then(|t| Some(scalar(t).max(floor.checked_add(1)?)));
            // A strict request at the minimum cannot own a pair.
            let lower = lo.max(u64::from(self.strict));
            if upper.is_some_and(|u| u <= lower) {
                continue;
            }
            for chunk in &batch.chunks {
                if !chunk.diffs().is_empty() {
                    self.held.entry(lower).or_default().push(Window {
                        chunk: chunk.clone(),
                        since: self.since,
                        lower,
                        upper,
                        whole: lo == lower,
                        access: Rc::new(RefCell::new(Access::Probe {
                            remaining: chunk.diffs().len(),
                        })),
                    });
                }
            }
        }
    }
}

impl Extract for Windows {
    type Time = Time;
    type Output = Vec<Window>;
    fn extract<'a>(
        &'a mut self,
        frontier: AntichainRef<Time>,
    ) -> (Option<Vec<Window>>, AntichainRef<'a, Time>) {
        // The inclusive path needs to have seen updates at t. The strict
        // path can release t as soon as all times below t are complete.
        let cut = frontier
            .iter()
            .next()
            .and_then(|t| scalar(t).checked_add(u64::from(self.strict)));
        let mut out = vec![];
        self.lower = Antichain::new();
        while let Some((&lo, _)) = self.held.first_key_value() {
            if cut.is_some_and(|c| lo >= c) {
                break;
            }
            let (_, windows) = self.held.pop_first().unwrap();
            for mut w in windows {
                #[cfg(test)]
                scaling::VISITS.set(scaling::VISITS.get() + 1);
                if let Some(c) = cut.filter(|&c| w.upper.is_none_or(|hi| c < hi)) {
                    // Only the suffix stays queued. Its new lower bound is
                    // at the cut, so this extraction cannot visit it again.
                    w.whole = false;
                    out.push(Window {
                        upper: Some(c),
                        ..w.clone()
                    });
                    w.lower = c;
                    self.held.entry(c).or_default().push(w);
                } else {
                    out.push(w);
                }
            }
        }
        if let Some((&lo, _)) = self.held.first_key_value() {
            self.lower.insert(Time::from_coordinates([lo].into_iter()));
        }
        ((!out.is_empty()).then_some(out), self.lower.borrow())
    }
}

impl Window {
    fn time(&self, i: usize) -> u64 {
        #[cfg(test)]
        scaling::READS.set(scaling::READS.get() + 1);
        self.chunk
            .times()
            .raw_lanes()
            .first()
            .map_or(0, |ts| ts[i])
            .max(self.since)
    }

    fn select(&self, needles: Option<&[i64]>) -> Option<Run> {
        let c = &self.chunk;
        let mut rows = vec![];
        let mut access = self.access.borrow_mut();
        let mut probed = false;
        if let (Some(ids), Access::Probe { remaining }) = (needles, &mut *access) {
            // IDs can collide. The ordinary tactic still checks real keys.
            // A single needle may cover the entire chunk. Charge by the
            // lengths of the ranges, before inspecting any timestamps.
            let mut matches = vec![];
            matching_ranges(ids, &c.ids(), &mut vec![], &mut matches);
            let cost = matches.iter().map(|(_, range)| range.len()).sum::<usize>();
            if self.whole || cost < *remaining {
                *remaining = remaining.saturating_sub(cost);
                probed = true;
                for (_, range) in matches {
                    rows.extend(range.filter(|&i| {
                        let t = self.time(i);
                        self.lower <= t && self.upper.is_none_or(|u| t < u)
                    }));
                }
            }
        }
        if !probed && !self.whole {
            if matches!(*access, Access::Probe { .. }) {
                let mut map = BTreeMap::<u64, Vec<usize>>::new();
                for i in 0..c.diffs().len() {
                    let t = self.time(i);
                    if t >= self.lower {
                        map.entry(t).or_default().push(i);
                    }
                }
                *access = Access::Indexed(map);
            }
            let Access::Indexed(by_time) = &mut *access else {
                unreachable!()
            };
            while let Some((&t, _)) = by_time.first_key_value() {
                if self.upper.is_some_and(|u| t >= u) {
                    break;
                }
                rows.extend(by_time.pop_first().unwrap().1);
            }
        }
        let (keys, vals, times, diffs) = if self.whole && needles.is_none() {
            let ts = (0..c.diffs().len())
                .map(|i| self.time(i))
                .collect::<Vec<_>>();
            (c.keys().clone(), c.vals().clone(), ts, c.diffs().to_vec())
        } else {
            if rows.is_empty() {
                return None;
            }
            let ts = rows.iter().map(|&i| self.time(i)).collect();
            (
                gather(c.keys(), &rows),
                gather(c.vals(), &rows),
                ts,
                rows.iter().map(|&i| c.diffs()[i]).collect(),
            )
        };
        let mut h = Heap::new();
        let value = vals.import(&mut h);
        let lane = h.i64(times.iter().map(|&t| t as i64).collect());
        let time = h.prod([lane]);
        let lifted = h.prod([value, time]);
        let len = times.len();
        Some(Run::new(
            keys,
            publish(&mut h, lifted),
            super::ColTimes::from_raw_lanes(vec![times], len),
            diffs,
        ))
    }
}

pub(crate) struct Select(pub(crate) CorgiHalfJoinTactic);

impl HalfJoinTactic<Time, NativeBatch, Window, CC> for Select {
    fn prep(
        &mut self,
        windows: Vec<Window>,
        batches: Vec<NativeBatch>,
        lower: Antichain<Time>,
    ) -> Box<dyn Iterator<Item = CC>> {
        let chunks = || batches.iter().flat_map(|b| &b.chunks);
        let right = chunks().map(|c| c.diffs().len()).sum::<usize>();
        let mut ids = None;
        let runs = windows
            .iter()
            .filter_map(|w| {
                // A miss at this release says nothing about the next window.
                // Once bucketed, keep draining that index even if the ratio changes.
                let sparse = w.chunk.diffs().len() > right.saturating_mul(4)
                    && matches!(*w.access.borrow(), Access::Probe { .. });
                let needles = sparse.then(|| {
                    ids.get_or_insert_with(|| {
                        let mut keys = Vec::with_capacity(right);
                        for c in chunks().filter(|c| !c.diffs().is_empty()) {
                            keys.extend_from_slice(&c.ids());
                        }
                        keys.sort_unstable();
                        keys.dedup();
                        keys
                    })
                    .as_slice()
                });
                w.select(needles)
            })
            .collect();
        self.0.prep(runs, batches, lower)
    }
}

#[cfg(test)]
mod tests {
    use super::super::test_util::{ints, t};
    use super::*;
    use crate::runtime::chunk::batch;
    use differential_dataflow::trace::Description;

    #[test]
    fn release_across_sparse_and_dense_windows() {
        let front = |x| Antichain::from_elem(t(x, 0));
        for strict in [false, true] {
            for since in [0, 3, 9] {
                let mut state = Windows::new(strict, t(since, 0));
                let keys: Vec<_> = (0..8).collect();
                let data = batch(
                    ints(&keys),
                    ints(&keys),
                    (0..8).map(|i| t(i, 0)).collect(),
                    vec![1; 8],
                );
                state.insert(&mut vec![Span::new(
                    Description::new(front(0), front(8), front(0)),
                    Some(Rc::new(data)),
                )]);
                let mut seen = vec![];
                for f in [
                    front(0),
                    front(1),
                    front(1),
                    front(4),
                    front(6),
                    Antichain::new(),
                ] {
                    let (slices, lower) = state.extract(f.borrow());
                    for w in slices.into_iter().flatten() {
                        // Force a change from probing to bucketing mid-span.
                        let ids = (w.lower < 4).then_some(keys.as_slice());
                        if let Some(run) = w.select(ids) {
                            for (i, &k) in run.keys.ids().iter().enumerate() {
                                let time = since.max(k as u64);
                                assert_eq!(run.times().get(i), t(time, 0));
                                assert_eq!(
                                    run.vals().root().child(1).unwrap().child(0).unwrap().ints()[i],
                                    time as i64
                                );
                                seen.push(k);
                            }
                        }
                    }
                    let mut expected = vec![];
                    for &k in &keys {
                        let time = since.max(k as u64);
                        if strict && time == 0 {
                            continue;
                        }
                        if f.elements().first().is_none_or(|bound| {
                            time < scalar(bound) || strict && time == scalar(bound)
                        }) {
                            expected.push(k);
                        } else {
                            assert!(lower.less_equal(&t(time, 0)));
                        }
                    }
                    seen.sort_unstable();
                    assert_eq!(seen, expected);
                    if f.is_empty() {
                        assert!(lower.is_empty());
                    }
                }
            }
        }
    }

    #[test]
    fn a_sparse_miss_does_not_discard_a_later_match() {
        let mut w = Windows::new(false, t(0, 0));
        let data = batch(
            ints(&[1, 2, 2]),
            ints(&[1, 2, 3]),
            [t(0, 0), t(0, 0), t(1, 0)].into_iter().collect(),
            vec![1, -2, 3],
        );
        let front = |x| Antichain::from_elem(t(x, 0));
        w.insert(&mut vec![Span::new(
            Description::new(front(0), front(2), front(0)),
            Some(Rc::new(data)),
        )]);
        let first = w.extract(front(1).borrow()).0.unwrap();
        assert!(first[0].select(Some(&[3])).is_none());
        let last = w.extract(front(2).borrow()).0.unwrap();
        assert_eq!(last[0].select(Some(&[2])).unwrap().diffs(), &[3]);
    }
}

#[cfg(test)]
mod scaling {
    use super::super::test_util::{ints, t};
    use super::*;
    use crate::runtime::chunk::batch;
    use differential_dataflow::trace::Description;

    thread_local! {
        pub(super) static READS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
        pub(super) static VISITS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    }

    fn front(n: usize) -> Antichain<Time> {
        Antichain::from_elem(t(n as u64, 0))
    }

    fn span(lo: usize, hi: usize) -> Span<Time, NativeBatch> {
        let n = hi - lo;
        let data = batch(
            ints(&vec![1; n]),
            ints(&vec![0; n]),
            (lo..hi).map(|i| t(i as u64, 0)).collect(),
            vec![1; n],
        );
        Span::new(
            Description::new(front(lo), front(hi), front(0)),
            Some(Rc::new(data)),
        )
    }

    #[test]
    fn one_matching_key_released_one_time_at_a_time() {
        for n in [128, 256, 512] {
            let mut state = Windows::new(false, t(0, 0));
            state.insert(&mut vec![span(0, n)]);
            READS.set(0);
            for i in 0..n {
                let (slices, _) = state.extract(front(i + 1).borrow());
                let slices = slices.unwrap();
                assert_eq!(slices.len(), 1);
                let run = slices[0].select(Some(&[1])).unwrap();
                assert_eq!(run.diffs(), &[1]);
                assert_eq!(run.times().get(0), t(i as u64, 0));
            }
            let reads = READS.get();
            eprintln!("scale,hot,{n},{reads}");
            assert!(reads <= 3 * n, "{reads} timestamp reads for {n} rows");
        }
    }

    #[test]
    fn repeated_small_probes_index_the_entire_remaining_suffix() {
        let n = 128;
        let mut state = Windows::new(false, t(0, 0));
        // One eighth of the chunk matches. Seven releases remain sparse.
        // The eighth must index all remaining keys, including future hits.
        let keys: Vec<_> = (0..n).map(|i| if i % 8 == 0 { 1 } else { 2 }).collect();
        let data = batch(
            ints(&keys),
            ints(&vec![0; n]),
            (0..n).map(|i| t(i as u64, 0)).collect(),
            vec![1; n],
        );
        state.insert(&mut vec![Span::new(
            Description::new(front(0), front(n), front(0)),
            Some(Rc::new(data)),
        )]);
        READS.set(0);
        for (i, &key) in keys.iter().enumerate() {
            let (slices, _) = state.extract(front(i + 1).borrow());
            let slices = slices.unwrap();
            let w = &slices[0];
            let run = w.select((i < 8).then_some(&[1][..]));
            assert_eq!(matches!(*w.access.borrow(), Access::Indexed(_)), i >= 7);
            if i >= 7 || key == 1 {
                let run = run.unwrap();
                assert_eq!(run.times().get(0), t(i as u64, 0));
                assert_eq!(run.keys.ids()[0], key);
            } else {
                assert!(run.is_none());
            }
        }
        assert!(READS.get() <= 3 * n);
    }

    #[test]
    fn stalled_frontier_does_not_revisit_pending_windows() {
        for n in [128, 256, 512] {
            let mut state = Windows::new(false, t(0, 0));
            VISITS.set(0);
            for i in 0..n {
                state.insert(&mut vec![span(i, i + 1)]);
                let (slices, lower) = state.extract(front(0).borrow());
                assert!(slices.is_none());
                assert_eq!(lower, front(0).borrow());
            }
            let visits = VISITS.get();
            eprintln!("scale,stalled,{n},{visits}");
            assert!(
                visits <= n,
                "{visits} pending windows visited for {n} inserts"
            );
            let (slices, lower) = state.extract(Antichain::new().borrow());
            assert!(lower.is_empty());
            assert_eq!(slices.unwrap().len(), n);
            assert_eq!(VISITS.get(), n);
        }
    }
}
