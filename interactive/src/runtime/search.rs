//! Match sorted key sets without restarting a binary search for every key.

use corgi::{IntLane, Offset, OffsRef, with_offsets};
use std::ops::Range;

pub(super) fn endpoints(lane: IntLane) -> (i64, i64) {
    with_offsets!(lane, |xs| {
        debug_assert!(xs.is_sorted());
        (lane.value(xs[0]), lane.value(xs[xs.len()-1]))
    })
}

/// Copy into the resident hash frame, even if a gather narrowed the lane.
pub(super) fn hash_offsets(lane: IntLane) -> Vec<u64> {
    if let IntLane { base: i64::MIN, offs: OffsRef::U64(xs) } = lane {
        return xs.to_vec();
    }
    let shift = lane.base.abs_diff(i64::MIN);
    with_offsets!(lane, |xs| xs.iter().map(|&x| shift + x.word()).collect())
}

/// Half-join update runs need not be sorted.
pub(super) fn append_run(lane: IntLane, rows: Range<usize>, run: u32, out: &mut Vec<(i64, u32, u32)>) {
    with_offsets!(lane, |xs| {
        out.extend(rows.map(|i| (lane.value(xs[i]), run, i as u32)));
    })
}

fn lower<W: Offset>(xs: &[W], lane: IntLane, lo: i64) -> usize {
    lane.offset(lo).map_or(0, |k| xs.partition_point(|x| x.word() < k))
}

fn upper<W: Offset>(xs: &[W], lane: IntLane, hi: i64) -> usize {
    lane.offset(hi).map_or(0, |k| xs.partition_point(|x| x.word() <= k))
}

/// First row at or above lo, its key, and the inclusive key at the block budget.
pub(super) fn block_start(lane: IntLane, lo: i64, budget: usize) -> (usize, Option<i64>, Option<i64>) {
    with_offsets!(lane, |xs| {
        let start = lower(xs, lane, lo);
        let key = |i: usize| xs.get(i).map(|x| lane.value(*x));
        (start, key(start), key(start.saturating_add(budget)))
    })
}

/// Append only the selected identifiers for a cross-chunk key union.
fn collect<W: Offset>(xs: &[W], lane: IntLane, start: usize, hi: i64, keys: &mut Vec<i64>) -> usize {
    let end = start + upper(&xs[start..], lane, hi);
    keys.extend(xs[start..end].iter().map(|x| lane.value(*x)));
    end
}

pub(super) fn collect_from(lane: IntLane, start: usize, hi: i64, keys: &mut Vec<i64>) -> usize {
    with_offsets!(lane, |xs| collect(xs, lane, start, hi, keys))
}

pub(super) fn collect_keys(lane: IntLane, lo: i64, hi: i64, keys: &mut Vec<i64>) {
    with_offsets!(lane, |xs| {
        let start = lower(xs, lane, lo);
        collect(xs, lane, start, hi, keys);
    });
}

/// Matching ranges in a sorted identifier lane, indexed by a sorted, unique
/// needle set. Both positions advance monotonically; galloping skips long gaps
/// while adjacent keys take constant work. Absent keys produce no item.
struct MatchingRanges<'a, W> {
    lane: IntLane<'a>,
    needles: &'a [i64],
    haystack: &'a [W],
    needle: usize,
    row: usize,
}

impl<'a, W: Offset> MatchingRanges<'a, W> {
    fn new(needles: &'a [i64], lane: IntLane<'a>, haystack: &'a [W]) -> Self {
        debug_assert!(needles.windows(2).all(|w| w[0] < w[1]));
        debug_assert!(haystack.windows(2).all(|w| w[0] <= w[1]));
        Self {
            lane,
            needles,
            haystack,
            needle: 0,
            row: 0,
        }
    }
}

impl<W: Offset> Iterator for MatchingRanges<'_, W> {
    type Item = (usize, Range<usize>);

    fn next(&mut self) -> Option<Self::Item> {
        while let (Some(&needle), Some(&key)) =
            (self.needles.get(self.needle), self.haystack.get(self.row))
        {
            let target = self.lane.offset(needle).unwrap();
            match key.word().cmp(&target) {
                std::cmp::Ordering::Less => {
                    self.row = gallop(self.haystack, self.row + 1, |x| x.word() < target);
                }
                std::cmp::Ordering::Greater => {
                    self.needle = gallop(self.needles, self.needle + 1, |x| *x < self.lane.value(key));
                }
                std::cmp::Ordering::Equal => {
                    let start = self.row;
                    self.row = gallop(self.haystack, start + 1, |x| *x == key);
                    let index = self.needle;
                    self.needle += 1;
                    return Some((index, start..self.row));
                }
            }
        }
        None
    }
}

/// Return (needle index, matching row range) for each hit.
pub(super) fn matching_ranges(
    needles: &[i64], lane: IntLane, scratch: &mut Vec<(usize, u64)>,
    out: &mut Vec<(usize, Range<usize>)>,
) {
    matching_ranges_in(needles, lane, 0..lane.offs.len(), scratch, out);
}

pub(super) fn matching_ranges_in(
    needles: &[i64], lane: IntLane, rows: Range<usize>, scratch: &mut Vec<(usize, u64)>,
    out: &mut Vec<(usize, Range<usize>)>,
) {
    out.clear();
    if rows.is_empty() || needles.is_empty() { return; }
    // Clip before subtracting. Preserve indices in the original needle list.
    let skip = if needles[0] < lane.base { needles.partition_point(|&x| x < lane.base) } else { 0 };
    if skip == needles.len() { return; }
    with_offsets!(lane, |xs| search(&needles[skip..], lane, &xs[rows.clone()], scratch, out));
    if skip != 0 || rows.start != 0 {
        for (i, r) in out {
            *i += skip;
            r.start += rows.start;
            r.end += rows.start;
        }
    }
}

/// Search sparse needles in lockstep so cache misses can overlap.
/// Otherwise merge the two sorted lists, galloping over long gaps.
fn search<W: Offset>(
    needles: &[i64], lane: IntLane, haystack: &[W], scratch: &mut Vec<(usize, u64)>,
    out: &mut Vec<(usize, Range<usize>)>,
) {
    let n = haystack.len();
    let depth = (usize::BITS - n.leading_zeros()) as usize;
    // A random probe costs several sequential merge steps; at four, loads that present most of
    // a chunk keep the merge, and incremental rounds that present few keys take the search.
    if 4 * needles.len() * depth > n + needles.len() {
        out.extend(MatchingRanges::new(needles, lane, haystack));
        return;
    }
    debug_assert!(needles.windows(2).all(|w| w[0] < w[1]));
    debug_assert!(haystack.windows(2).all(|w| w[0] <= w[1]));
    scratch.clear();
    scratch.extend(needles.iter().map(|&k| (0, lane.offset(k).unwrap())));
    let mut size = n;
    while size > 1 {
        let half = size / 2;
        for (pos, needle) in scratch.iter_mut() {
            let mid = *pos + half;
            *pos = if haystack[mid].word() < *needle { mid } else { *pos };
        }
        size -= half;
    }
    for (j, &(pos, needle)) in scratch.iter().enumerate() {
        let start = pos + (haystack[pos].word() < needle) as usize;
        if start < n && haystack[start].word() == needle {
            let mut end = start + 1;
            while end < n && haystack[end].word() == needle {
                end += 1;
            }
            out.push((j, start..end));
        }
    }
}

/// First index at or after `start` outside a predicate's prefix.
fn gallop<T>(xs: &[T], start: usize, predicate: impl Fn(&T) -> bool) -> usize {
    let mut pos = start;
    if pos < xs.len() && predicate(&xs[pos]) {
        let mut step = 1;
        while pos + step < xs.len() && predicate(&xs[pos + step]) {
            pos += step;
            step <<= 1;
        }
        step >>= 1;
        while step > 0 {
            if pos + step < xs.len() && predicate(&xs[pos + step]) {
                pos += step;
            }
            step >>= 1;
        }
        pos += 1;
    }
    pos
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sorted_matches_agree_with_independent_searches() {
        let mut seed = 0x9e3779b97f4a7c15u64;
        let mut random = || {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed
        };
        for trial in 0..200 {
            let mut needles: Vec<_> = (0..trial % 40).map(|_| (random() % 97) as i64 - 48).collect();
            let mut haystack: Vec<_> = (0..trial).map(|_| (random() % 97) as i64 - 48).collect();
            if trial % 3 == 0 {
                needles.push(i64::MAX);
                haystack.push(i64::MAX);
            }
            needles.sort_unstable();
            needles.dedup();
            haystack.sort_unstable();
            let expected: Vec<_> = needles
                .iter()
                .enumerate()
                .filter_map(|(i, key)| {
                    let start = haystack.iter().position(|x| x == key)?;
                    let end = haystack.iter().rposition(|x| x == key).unwrap() + 1;
                    Some((i, start..end))
                })
                .collect();
            let words: Vec<_> = haystack.iter().map(|&x| x.wrapping_sub(i64::MIN) as u64).collect();
            let lane = IntLane { base: i64::MIN, offs: OffsRef::U64(&words) };
            assert_eq!(
                MatchingRanges::new(&needles, lane, &words).collect::<Vec<_>>(),
                expected
            );
            let (mut scratch, mut out) = (Vec::new(), Vec::new());
            matching_ranges(&needles, lane, &mut scratch, &mut out);
            assert_eq!(out, expected);
        }
    }

    #[test]
    fn offset_searches_agree_with_signed_keys() {
        const MIN: i64 = i64::MIN;
        const MAX: i64 = i64::MAX;
        fn check(lane: IntLane, keys: &[i64]) {
            let probes = [MIN, MIN+1, -129, -128, -1, 0, 1, 127, 128, 256, MAX-1, MAX];
            let expected: Vec<_> = keys.iter().map(|&k| (k as u64) ^ (1 << 63)).collect();
            assert_eq!(hash_offsets(lane), expected);
            for &lo in &probes {
                let start = keys.partition_point(|&k| k < lo);
                assert_eq!(block_start(lane, lo, 1),
                    (start, keys.get(start).copied(), keys.get(start + 1).copied()));
                for &hi in &probes {
                    let mut out = vec![];
                    collect_keys(lane, lo, hi, &mut out);
                    let want: Vec<_> = keys.iter().copied().filter(|&k| lo <= k && k <= hi).collect();
                    assert_eq!(out, want);
                }
            }
            let (mut scratch, mut out) = (vec![], vec![]);
            for start in 0..=keys.len().min(2) {
                let rows = start..keys.len();
                matching_ranges_in(&probes, lane, rows.clone(), &mut scratch, &mut out);
                let want: Vec<_> = probes.iter().enumerate().filter_map(|(i, k)| {
                    let mut hits = rows.clone().filter(|&r| keys[r] == *k);
                    let first = hits.next()?;
                    Some((i, first..hits.next_back().unwrap_or(first) + 1))
                }).collect();
                assert_eq!(out, want);
            }
        }
        check(IntLane { base: 1, offs: OffsRef::U0(&[]) }, &[]);
        check(IntLane { base: -1, offs: OffsRef::U0(&[(); 3]) }, &[-1; 3]);
        check(IntLane { base: -128, offs: OffsRef::U8(&[0,127,128,128,255]) }, &[-128,-1,0,0,127]);
        check(IntLane { base: MAX-1, offs: OffsRef::U8(&[0,1]) }, &[MAX-1,MAX]);
        check(IntLane { base: -256, offs: OffsRef::U16(&[0,255,256,256,u16::MAX]) },
            &[-256,-1,0,0,65_279]);
        let base = MAX - i64::from(u32::MAX);
        check(IntLane { base, offs: OffsRef::U32(&[0,u32::MAX-1,u32::MAX]) }, &[base,MAX-1,MAX]);
        check(IntLane { base: 0, offs: OffsRef::U64(&[0,256]) }, &[0,256]);
        let sign = 1u64 << 63;
        check(IntLane { base: MIN, offs: OffsRef::U64(&[0,sign-1,sign,sign+1,u64::MAX]) },
            &[MIN,-1,0,1,MAX]);
        // Exercise the sparse probe loop with skips and long duplicate runs.
        let bytes: Vec<_> = (0..=255u8).flat_map(|x| [x; 8]).collect();
        let keys: Vec<_> = bytes.iter().map(|&x| x as i64 - 128).collect();
        check(IntLane { base: -128, offs: OffsRef::U8(&bytes) }, &keys);
    }
}
