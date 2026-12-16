//! Materialize the matched subset of several chunks after projecting away
//! unread value fields. One dictionary row per (key, projected value) and
//! one range of signed edits per key. Only the output page expands products.

use super::*;
use crate::runtime::publication::Root;
use differential_dataflow::consolidation::consolidate_from;
use differential_dataflow::lattice::Lattice;

use differential_dataflow::operators::ValueHistory;

type Edit = ((usize, Time), Diff);

pub(super) struct Packed {
    values: Option<Root>,
    edits: Vec<Edit>,
    starts: Vec<usize>,
    replay: Option<Replay>,
    // Resume even in the middle of a single request's product.
    request: usize,
    offset: usize,
}

fn request_time(unit: &Unit, q: usize) -> Time {
    let (_, run, row) = unit.pass.as_ref().unwrap().rows[q];
    unit.runs[run as usize].times().get(row as usize)
}

/// The clock ordering admissions is the request's DD time t. The clock
/// advancing the buffer is the meet of the remaining *carried* times s.
/// The two need not agree, even in the order in which they occur.
struct Replay {
    order: Vec<usize>,
    floors: Vec<Option<Time>>,
    history: ValueHistory<usize, Time, Diff>,
}

impl Replay {
    fn new(unit: &Unit, mixed: &[bool]) -> Self {
        let pass = unit.pass.as_ref().unwrap();
        let (_, reads, width) = &*unit.projection;
        let dt = &reads.columns[3];
        // Do not advance unread lanes until after the eligibility comparison.
        // Afterwards they can all collapse to the same coordinate.
        let data: Vec<Vec<_>> = unit
            .runs
            .iter()
            .map(|run| {
                if *dt == Demand::None {
                    return vec![];
                }
                let time = data_time(run, *width);
                (0..*width).map(|i| time.child(i).unwrap().ints()).collect()
            })
            .collect();
        let mut order: Vec<_> = (0..pass.rows.len()).collect();
        let mut floors = vec![None; order.len()];
        for (k, range) in pass.starts.windows(2).enumerate() {
            if !mixed[k] {
                continue;
            }
            let group = &mut order[range[0]..range[1]];
            // The tactic already orders long runs.
            if group.len() < LONG {
                group.sort_unstable_by_key(|&q| request_time(unit, q));
            }
            let mut meet: Option<Time> = None;
            for &q in group.iter().rev() {
                let (_, run, row) = pass.rows[q];
                let mut s = Time::from_coordinates((0..*width).map(|lane| {
                    if *dt == Demand::None
                        || matches!(dt,Demand::Prod(fields) if fields[lane]==Demand::None)
                    {
                        u64::MAX
                    } else {
                        data[run as usize][lane][row as usize] as u64
                    }
                }));
                if let Some(tail) = &meet {
                    s.meet_assign(tail);
                }
                floors[q] = Some(s.clone());
                meet = Some(s);
            }
        }
        Self {
            order,
            floors,
            history: ValueHistory::new(),
        }
    }

    fn visible<'a>(
        &'a mut self,
        unit: &Unit,
        pos: usize,
        offset: usize,
        edits: &'a [Edit],
    ) -> &'a [Edit] {
        let q = self.order[pos];
        let Some(floor) = &self.floors[q] else {
            return edits;
        };
        if offset == 0 {
            let pass = unit.pass.as_ref().unwrap();
            let first = pos == pass.starts[pass.key[q] as usize];
            if first {
                self.history
                    .load_iter(edits.iter().map(|((v, t), d)| (*v, t.clone(), *d)), None);
            }
            let cut = request_time(unit, q);
            let mut changed = first || self.floors[self.order[pos - 1]].as_ref() != Some(floor);
            while self
                .history
                .time()
                .is_some_and(|t| t < &cut || (!unit.strict && t == &cut))
            {
                self.history.step();
                changed = true;
            }
            // For each remaining s, s join z == s join (z join floor).
            // The unread suffix of the history retains its original times.
            if changed {
                self.history.advance_buffer_by(floor);
            }
        }
        self.history.buffer()
    }
}

impl Packed {
    pub(super) fn prepare(unit: &mut Unit, chunks: &[&CorgiChunk<Time, Diff>]) -> Option<Self> {
        if unit.runs[0].keys.hashes.is_some() {
            return None;
        }
        let pass = unit.pass.as_ref().unwrap();
        if pass.rows.len() == pass.least.len() {
            return None;
        }
        // With one chunk, a single group must be both long and mixed.
        // The tactic orders long groups by time, so the endpoints suffice.
        if chunks.len() == 1
            && !pass.starts.windows(2).any(|r| {
                r[1] - r[0] >= LONG && request_time(unit, r[0]) != request_time(unit, r[1] - 1)
            })
        {
            return None;
        }
        let mut cuts = vec![];
        let mut mixed = vec![];
        for (k, range) in pass.starts.windows(2).enumerate() {
            let first = request_time(unit, pass.least[k]);
            let last = if range[1] - range[0] >= LONG {
                request_time(unit, range[1] - 1)
            } else {
                (range[0]..range[1])
                    .map(|q| request_time(unit, q))
                    .max()
                    .unwrap()
            };
            mixed.push(first != last);
            cuts.push(last);
        }
        let (_, reads, width) = &*unit.projection;
        let width = *width;
        let [_, _, demand, dt] = &reads.columns;
        let since = Time::from_coordinates(unit.since.iter().copied());
        let ids: Vec<_> = pass.least.iter().map(|&q| pass.rows[q].0).collect();
        // Keep each chunk's local match indices until we have decided
        // whether to pack. The ordinary loop can consume them unchanged.
        let mut located = vec![vec![]; chunks.len()];
        let mut offsets = vec![0; chunks.len()];
        let mut seen = vec![false; ids.len()];
        let mut pack = false;
        let mut scratch = vec![];
        for (c, chunk) in chunks.iter().enumerate() {
            assert!(
                chunk.times().width() <= width,
                "half_join: a time wider than its scope"
            );
            let keys = chunk.ids();
            let lo = ids.partition_point(|id| *id < keys[0]);
            let hi = ids.partition_point(|id| *id <= keys[keys.len() - 1]);
            if lo >= hi {
                continue;
            }
            offsets[c] = lo;
            matching_ranges(&ids[lo..hi], &keys, &mut scratch, &mut located[c]);
            for &(index, _) in &located[c] {
                let k = lo + index;
                let requests = pass.starts[k + 1] - pass.starts[k];
                // A long mixed run can reuse history within a single chunk.
                pack |= (requests > 1 && seen[k]) || (requests >= LONG && mixed[k]);
                seen[k] = true;
            }
        }
        if !pack {
            unit.pass.as_mut().unwrap().located = located;
            return None;
        }
        let replay = mixed.contains(&true).then(|| Replay::new(unit, &mixed));
        let mut hits = vec![];
        for (c, matches) in located.into_iter().enumerate() {
            hits.extend(matches.into_iter().map(|(i, r)| (offsets[c] + i, c, r)));
        }
        hits.sort_unstable_by_key(|hit| hit.0);
        // Keep the read time intact through the ownership test.
        let (mut tags, mut rows, mut labels, mut times) = (vec![], vec![], vec![], vec![]);
        for (k, c, range) in hits {
            for j in range {
                let time = chunks[c].times().get(j).join(&since);
                if time > cuts[k] || (unit.strict && time == cuts[k]) {
                    continue;
                }
                let time = if mixed[k] {
                    time
                } else {
                    Time::from_coordinates((0..width).map(|lane| {
                        if *dt == Demand::None
                            || matches!(dt, Demand::Prod(fields) if fields[lane] == Demand::None)
                        {
                            return 0;
                        }
                        time.get(lane)
                            .copied()
                            .unwrap_or(0)
                            .max(pass.meets[k * width + lane])
                    }))
                };
                tags.push(c);
                rows.push(j);
                labels.push(k as u64);
                times.push(time);
            }
        }

        let mut edits = vec![];
        let mut starts = vec![0];
        let mut values = None;
        if !rows.is_empty() {
            let mut h = Heap::new();
            let column = gathered(
                &mut h,
                demand,
                chunks.iter().map(|c| c.vals().root()),
                &tags,
                &rows,
            );
            // Segment ends refer to the gathered rows. A key with no
            // eligible edits contributes no segment, but keeps its range.
            let ends = (1..rows.len())
                .filter(|&i| labels[i] != labels[i - 1])
                .chain([rows.len()])
                .map(|i| i as i64)
                .collect::<Vec<_>>();
            let (perm, new_value) = if *demand == Demand::None {
                let mut first = vec![false; rows.len()];
                first[0] = true;
                for &end in &ends[..ends.len() - 1] {
                    first[end as usize] = true;
                }
                ((0..rows.len()).collect(), first)
            } else {
                h.sort_segments(&column, &ends)
            };
            let mut representatives = vec![];
            for (i, pos) in perm.into_iter().enumerate() {
                if i == 0 || new_value[i] {
                    representatives.push(pos);
                }
                let id = representatives.len() - 1;
                let diff = chunks[tags[pos]].diffs()[rows[pos]];
                // The permutation is grouped by key, including when adjacent
                // keys have identical projected values. Keep empty ranges too.
                let k = labels[pos] as usize;
                while starts.len() <= k {
                    consolidate_from(&mut edits, *starts.last().unwrap());
                    starts.push(edits.len());
                }
                edits.push(((id, std::mem::take(&mut times[pos])), diff));
            }
            if *demand != Demand::None {
                let unique = h.gather_rows(&column, &representatives);
                values = Some(publish(&mut h, unique));
            }
            consolidate_from(&mut edits, *starts.last().unwrap());
        }
        starts.resize(ids.len() + 1, edits.len());
        Some(Self {
            values,
            edits,
            starts,
            replay,
            request: 0,
            offset: 0,
        })
    }

    pub(super) fn page(&mut self, unit: &Unit) -> Option<CC> {
        let pass = unit.pass.as_ref().unwrap();
        let (mut rs, mut us, mut js, mut ds) = (vec![], vec![], vec![], vec![]);
        let mut times = ColTimes::<Time>::new();
        let needs_time = unit.projection.1.columns[3] != Demand::None;
        while self.request < pass.rows.len() && js.len() < PAIRS {
            let q = self
                .replay
                .as_ref()
                .map_or(self.request, |r| r.order[self.request]);
            let (_, r, u) = pass.rows[q];
            let key = pass.key[q] as usize;
            let edits = &self.edits[self.starts[key]..self.starts[key + 1]];
            let edits = match self.replay.as_mut() {
                Some(replay) => replay.visible(unit, self.request, self.offset, edits),
                None => edits,
            };
            let end = edits.len().min(self.offset + PAIRS - js.len());
            for ((j, time), diff) in &edits[self.offset..end] {
                rs.push(r as usize);
                us.push(u as usize);
                js.push(*j);
                ds.push(pass.diffs[q] * diff);
                if needs_time {
                    times.push(time);
                }
            }
            self.offset = end;
            if end == edits.len() {
                self.request += 1;
                self.offset = 0;
            }
        }
        if js.is_empty() {
            return None;
        }
        let mut h = Heap::new();
        let arranged = match &self.values {
            Some(v) => {
                let column = v.import(&mut h);
                h.gather_rows(&column, &js)
            }
            None => h.unit(js.len()),
        };
        Some(unit.project(&mut h, arranged, rs, us, ds, |i, lane| {
            times.raw_lanes().get(lane).map_or(0, |l| l[i])
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::super::super::test_util::*;
    use super::*;
    use crate::runtime::{chunk::batch, publication::fixtures as f};

    // Drive the actual pass decision, including stream projection and netting.
    fn prepared(requests: &[(i64, u64)], chunks: &[&[i64]]) -> Unit {
        let n = requests.len();
        assert!(n <= PASS);
        let c = container(
            &requests.iter().map(|q| q.0).collect::<Vec<_>>(),
            &(0..n as i64).collect::<Vec<_>>(),
            &requests.iter().map(|q| (q.1 as i64, 0)).collect::<Vec<_>>(),
            &requests.iter().map(|q| t(q.1, 0)).collect::<Vec<_>>(),
            &vec![1; n],
        );
        let tactic = CorgiHalfJoinTactic::new(
            &Lambda::new("let row = input in row".into(), &Default::default()),
            2,
            [Shape::Int, Shape::Int, Shape::Int],
            false,
            &t(0, 0),
        );
        let batches: Vec<_> = chunks
            .iter()
            .map(|keys| {
                Rc::new(batch(
                    ints(keys),
                    ints(keys),
                    std::iter::repeat_n(t(0, 0), keys.len()).collect(),
                    vec![1; keys.len()],
                ))
            })
            .collect();
        let mut unit = Unit {
            projection: tactic.projection,
            strict: false,
            since: vec![],
            runs: vec![Run::new(c.keys, c.vals, c.times, c.diffs)],
            batches: batches.clone(),
            next: (0, 0),
            pass: None,
            packed: None,
        };
        assert!(unit.advance());
        unit.packed = Packed::prepare(&mut unit, &chunks_of(&batches));
        unit
    }

    fn packs(requests: &[(i64, u64)], chunks: &[&[i64]]) -> bool {
        prepared(requests, chunks).packed.is_some()
    }

    #[test]
    fn rejected_packing_preserves_chunk_local_matches() {
        let unit = prepared(
            &[(1, 1), (2, 1), (2, 1), (3, 1), (4, 1)],
            &[&[0, 2], &[3, 4], &[9]],
        );
        assert!(unit.packed.is_none());
        let located = &unit.pass.as_ref().unwrap().located;
        // Key 2 is the second needle in chunk 0. Chunk 1 starts at key 3.
        assert_eq!(
            located,
            &[vec![(1, 1..2)], vec![(0, 0..1), (1, 1..2)], vec![]]
        );
        let mut keys: Vec<_> = unit
            .flat_map(|page| page.keys.root().ints().to_vec())
            .collect();
        keys.sort_unstable();
        assert_eq!(keys, [2, 2, 3, 4]);
    }

    #[test]
    fn packing_needs_fragmentation_and_reuse_on_the_same_key() {
        let requests = [(1, 1), (1, 1), (2, 1)];
        // Key 1 is reused, only key 2 is fragmented. The chunk bounds
        // overlap key 1 on both sides, so checking bounds is insufficient.
        assert!(!packs(&requests, &[&[0, 1, 2], &[0, 2]]));
        assert!(!packs(&[(1, 1), (2, 1)], &[&[1, 2], &[1, 2]]));
        assert!(packs(&requests, &[&[1, 2], &[1]]));
    }

    #[test]
    fn single_chunk_needs_one_matching_long_mixed_group() {
        let mut requests = vec![(1, 1); LONG];
        requests.extend([(2, 0), (2, 1)]);
        assert!(!packs(&requests, &[&[1, 2]]));
        requests[0].1 = 0;
        assert!(!packs(&requests, &[&[2]]));
        assert!(packs(&requests, &[&[1, 2]]));
    }

    #[test]
    fn cancel_after_projection_and_resume_a_key_across_pages() {
        // The negative rows differ in an unread field, and cancel even
        // values below 10. The second chunk also contains an exact tie.
        let input = |values: Vec<i64>, extra, time, diff| {
            let n = values.len();
            Rc::new(batch(
                ints(&vec![2; n]),
                f::product(vec![ints(&values), ints(&vec![extra; n])]),
                std::iter::repeat_n(time, n).collect(),
                vec![diff; n],
            ))
        };
        let batches = vec![
            input((0..20).collect(), 7, t(0, 1), 1),
            input((0..10).step_by(2).collect(), 9, t(0, 2), -1),
            input(vec![50], 4, t(1, 0), 2),
        ];
        let c = container(
            &[1, 2, 2, 3],
            &[0, 3, 4, 5],
            &[(1, 2); 4],
            &[t(1, 0), t(1, 0), t(1, 0), t(1, 0)],
            &[1, 2, -3, 1],
        );
        let run = Run::new(c.keys, c.vals, c.times, c.diffs);
        let projection = Lambda::new(
            "let (k, ((x, (y, _)), s)) = input in (k, ((x, y), s))".into(),
            &Default::default(),
        );
        for strict in [false, true] {
            let mut tactic = CorgiHalfJoinTactic::new(
                &projection,
                2,
                [Shape::Int, Shape::Int, Shape::Prod(vec![Shape::Int; 2])],
                strict,
                &t(0, 0),
            );
            let pages: Vec<_> = tactic
                .prep(
                    vec![run.clone()],
                    batches.clone(),
                    Antichain::from_elem(t(1, 0)),
                )
                .collect();
            assert!(pages.len() > 1 && pages.iter().all(|page| page.diffs.len() <= PAIRS));
            let mut got: Vec<_> = pages
                .into_iter()
                .flat_map(|page| page.into_updates())
                .collect();
            let mut want = vec![];
            for (x, d) in [(3, 2), (4, -3)] {
                for y in (0..20)
                    .filter(|&y| y >= 10 || y % 2 != 0)
                    .chain((!strict).then_some(50))
                {
                    let v = tup(vec![tup(vec![int(x), int(y)]), tup(vec![int(1), int(2)])]);
                    want.push(((int(2), v), t(1, 0), if y == 50 { 2 * d } else { d }));
                }
            }
            got.sort();
            want.sort();
            assert_eq!(got, want, "raw output, strict={strict}");
        }
    }

    #[test]
    fn admit_by_read_time_then_cancel_before_pairing() {
        // The import floor moves the insertion to 7. At 5 neither
        // event is visible. At 9 and 12 they must already cancel.
        let batch = Rc::new(batch(
            ints(&[1, 1]),
            ints(&[23, 23]),
            [t(2, 0), t(8, 0)].into_iter().collect(),
            vec![2, -2],
        ));
        let ts = [9, 5, 12, 7, 8];
        let c = container(
            &[1; 5],
            &[9, 5, 12, 7, 8],
            &ts.map(|x| (x as i64, 0)),
            &ts.map(|x| t(x, 0)),
            &[3; 5],
        );
        let run = Run::new(c.keys, c.vals, c.times, c.diffs);
        let projection = Lambda::new(
            "let (k, ((x, y), _)) = input in (k, (x,y))".into(),
            &Default::default(),
        );
        for strict in [true, false] {
            let mut tactic = CorgiHalfJoinTactic::new(
                &projection,
                2,
                [Shape::Int, Shape::Int, Shape::Int],
                strict,
                &t(7, 0),
            );
            let got: Vec<_> = tactic
                .prep(
                    vec![run.clone()],
                    vec![Rc::clone(&batch)],
                    Antichain::from_elem(t(5, 0)),
                )
                .flat_map(|page| page.into_updates())
                .collect();
            let x = if strict { 8 } else { 7 };
            assert_eq!(
                got,
                vec![((int(1), tup(vec![int(x), int(23)])), t(x as u64, 0), 6)]
            );
        }
    }

    #[test]
    fn advance_only_by_remaining_carried_times() {
        // The two events of each value meet all requests. Their joined
        // data times differ at the first request only. The second request
        // carries (2,3), ahead of its own DD time (2,0).
        let vs: Vec<_> = (0..11).collect();
        let input = |u, d| {
            Rc::new(batch(
                ints(&[1; 11]),
                ints(&vs),
                std::iter::repeat_n(t(0, u), 11).collect(),
                vec![d; 11],
            ))
        };
        let batches = vec![input(1, 1), input(2, -1)];
        let c = container(
            &[1; 3],
            &[3, 1, 2],
            &[(3, 2), (1, 0), (2, 3)],
            &[t(3, 0), t(1, 0), t(2, 0)],
            &[1; 3],
        );
        let run = Run::new(c.keys, c.vals, c.times, c.diffs);
        let projection = Lambda::new("let row = input in row".into(), &Default::default());
        let mut tactic = CorgiHalfJoinTactic::new(
            &projection,
            2,
            [Shape::Int, Shape::Int, Shape::Int],
            false,
            &t(0, 0),
        );
        let mut got: Vec<_> = tactic
            .prep(vec![run], batches, Antichain::from_elem(t(1, 0)))
            .flat_map(|page| page.into_updates())
            .collect();
        let mut expected = vec![];
        for y in vs {
            for (u, d) in [(1, 1), (2, -1)] {
                expected.push((
                    (
                        int(1),
                        tup(vec![tup(vec![int(1), int(y)]), tup(vec![int(1), int(u)])]),
                    ),
                    t(1, 0),
                    d,
                ));
            }
        }
        got.sort();
        expected.sort();
        assert_eq!(
            got, expected,
            "no later cancelling pairs, even across pages"
        );
    }
}
