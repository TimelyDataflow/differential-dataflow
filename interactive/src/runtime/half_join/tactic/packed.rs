//! Materialize the matched subset of several chunks after projecting away
//! unread value fields. One dictionary row per (key, projected value) and
//! one range of signed edits per key. Only the output page expands products.

use super::*;
use crate::runtime::publication::Root;
use differential_dataflow::consolidation::consolidate_from;
use differential_dataflow::lattice::Lattice;

type Edit = ((usize, Time), Diff);

pub(super) struct Packed {
    values: Option<Root>,
    edits: Vec<Edit>,
    starts: Vec<usize>,
    // Resume even in the middle of a single request's product.
    request: usize,
    offset: usize,
}

fn request_time(unit: &Unit, q: usize) -> Time {
    let (_, run, row) = unit.pass.as_ref().unwrap().rows[q];
    unit.runs[run as usize].times().get(row as usize)
}

impl Packed {
    pub(super) fn prepare(unit: &mut Unit, chunks: &[&CorgiChunk<Time, Diff>]) -> Option<Self> {
        if chunks.len() < 2 || unit.runs[0].keys.hashes.is_some() {
            return None;
        }
        let pass = unit.pass.as_ref().unwrap();
        // No repeated requests after netting: no reuse. Test this before
        // touching the arranged chunks, even if there are many of them.
        if pass.rows.len() == pass.least.len() {
            return None;
        }
        // All requests of a key must agree about which edits they can see.
        let mut cuts = vec![];
        for range in pass.starts.windows(2) {
            let cut = request_time(unit, range[0]);
            if (range[0] + 1..range[1]).any(|q| request_time(unit, q) != cut) {
                return None;
            }
            cuts.push(cut);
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
                // The same key must be reused and match two chunks.
                pack |= requests > 1 && seen[k];
                seen[k] = true;
            }
        }
        if !pack {
            unit.pass.as_mut().unwrap().located = located;
            return None;
        }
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
                let time = Time::from_coordinates((0..width).map(|lane| {
                    if *dt == Demand::None
                        || matches!(dt, Demand::Prod(fields) if fields[lane] == Demand::None)
                    {
                        return 0;
                    }
                    time.get(lane)
                        .copied()
                        .unwrap_or(0)
                        .max(pass.meets[k * width + lane])
                }));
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
            let q = self.request;
            let (_, r, u) = pass.rows[q];
            let key = pass.key[q] as usize;
            let edits = &self.edits[self.starts[key]..self.starts[key + 1]];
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
}
