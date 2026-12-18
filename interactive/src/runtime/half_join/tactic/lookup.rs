//! Resolve a pass of released positions against one ordered batch.
use std::collections::VecDeque;
use std::ops::Range;

use super::{matching_ranges, CorgiChunk, Diff, Time};

/// Identifier, run and position.
pub(super) type Row = (i64, u32, u32);
/// Run and position, chunk and matching range.
pub(super) type Hit = (u32, u32, u32, Range<u32>);

/// Distinct identifiers, their matching ranges, and a cursor into the matches.
pub(super) type Found = (Vec<i64>, Vec<(usize, Range<usize>)>, usize);

/// Keep just the ranges still needed by the general join in its traversal order.
#[derive(Default)]
pub(super) struct Ranges(VecDeque<(usize, Found)>);

impl Ranges {
    fn push(&mut self, c: usize, id: i64, range: Range<usize>) {
        if self.0.back().is_none_or(|(prev, _)| *prev != c) {
            self.0.push_back((c, Found::default()));
        }
        let (_, (ids, found, _)) = self.0.back_mut().unwrap();
        found.push((ids.len(), range));
        ids.push(id);
    }

    pub(super) fn take_chunk(&mut self, c: usize) -> Option<Found> {
        while self.0.front().is_some_and(|row| row.0 < c) {
            self.0.pop_front();
        }
        if self.0.front()?.0 != c {
            return None;
        }
        self.0.pop_front().map(|(_, found)| found)
    }
}

/// Bucket by the first inclusive upper bound. A shared endpoint belongs to
/// the first bucket only. Its requests go back to the general join, which
/// visits *all* pieces and nets their early rows together.
pub(super) fn resolve(
    mut rows: Vec<Row>,
    chunks: &[&CorgiChunk<Time, Diff>],
) -> (Vec<Hit>, Vec<Row>, Ranges) {
    let mut cached = Ranges::default();
    let bounds: Vec<_> = chunks
        .iter()
        .map(|c| {
            let ids = c.ids();
            (ids[0], ids[ids.len() - 1])
        })
        .collect();
    if !bounds.windows(2).all(|ab| ab[0].1 <= ab[1].0) {
        rows.sort_unstable();
        return (Vec::new(), rows, cached);
    }
    let (mut hits, mut rest) = (Vec::new(), Vec::new());
    let (mut ids, mut starts, mut scratch, mut found) =
        (Vec::new(), Vec::new(), Vec::new(), Vec::new());
    let mut probe = |c: usize, bucket: &[Row]| {
        if bucket.is_empty() {
            return;
        }
        ids.clear();
        starts.clear();
        for (i, &(id, _, _)) in bucket.iter().enumerate() {
            if ids.last() != Some(&id) {
                ids.push(id);
                starts.push(i);
            }
        }
        starts.push(bucket.len());
        let lane = chunks[c].ids();
        matching_ranges(&ids, &lane, &mut scratch, &mut found);
        for (i, range) in found.drain(..) {
            let group = &bucket[starts[i]..starts[i + 1]];
            let shared = bounds.get(c + 1).is_some_and(|&(low, _)| low == ids[i]);
            // Without a product between two repeated sides the number of
            // candidate pairs is linear in the input. Neither side may cancel.
            let direct = range.len() == 1
                || (group.len() == 1 && {
                    let ds = &chunks[c].diffs()[range.clone()];
                    ds.iter().all(|d| d.signum() == ds[0].signum())
                });
            if !shared && direct {
                let js = range.start as u32..u32::try_from(range.end).expect("chunk fits u32");
                hits.extend(group.iter().map(|&(_, r, u)| (r, u, c as u32, js.clone())));
            } else {
                rest.extend_from_slice(group);
                cached.push(c, ids[i], range);
                // The last key of this chunk may fill any number of
                // subsequent chunks and end partway through another.
                let mut next = c + 1;
                while bounds.get(next).is_some_and(|&(low, _)| low == ids[i]) {
                    let end = chunks[next].ids().partition_point(|&x| x == ids[i]);
                    cached.push(next, ids[i], 0..end);
                    next += 1;
                }
            }
        }
    };

    let split = |mut left: &[Row], visit: &mut dyn FnMut(usize, &[Row])| {
        for (c, &(lo, hi)) in bounds.iter().enumerate() {
            if left.is_empty() {
                break;
            }
            let end = left.partition_point(|r| r.0 <= hi);
            let start = left[..end].partition_point(|r| r.0 < lo);
            if start < end {
                visit(c, &left[start..end]);
            }
            left = &left[end..];
        }
    };
    if rows.is_sorted_by_key(|r| r.0) {
        // A sequence of ascending chunks is already partitioned.
        split(&rows, &mut probe);
    } else {
        let mut buckets = vec![Vec::new(); chunks.len()];
        for run in rows.chunk_by(|a, b| a.1 == b.1) {
            // Range overlap between sorted runs still requires a local sort.
            // Only walk the directory if it is smaller than the run.
            if run.len() > chunks.len() && run.is_sorted_by_key(|r| r.0) {
                split(run, &mut |c, slice| buckets[c].extend_from_slice(slice));
            } else {
                for &row in run {
                    let c = bounds.partition_point(|&(_, hi)| hi < row.0);
                    if c < bounds.len() && bounds[c].0 <= row.0 {
                        buckets[c].push(row);
                    }
                }
            }
        }
        drop(rows);
        for (c, mut bucket) in buckets.into_iter().enumerate() {
            bucket.sort_unstable_by_key(|r| r.0);
            probe(c, &bucket);
        }
    }
    (hits, rest, cached)
}
