//! Counts in the main column are the lengths for one-sided or final Both
//! items and the left length for Tied. The right counts have one entry per Tied.
//!
//! The descent, ported from the spike's `src/item_merge/levels.rs`. Changes:
//! - `rank_last` asserts, in release builds too, that a row both sides hold is not tied with a
//!   second row on either side: input that is not consolidated panics, naming the merge. With no
//!   field at all, both sides must hold one row each.
//! - `survey` reads the fields in `(a, b)` order and keeps no statistics: the spike's per-field
//!   clock, probe counter (`Counted`) and `Stats` are not ported, nor its swap to `(small,
//!   large)`, which served the counter.
//! - `Runs::suffix` takes the two sides' row counts in place of the view; `Runs::bytes` and
//!   `intersection` are not ported.
use super::view::{typed, Keys, Lists, Plain, Read, Rows, View, Wide};
use super::view::Field;
use super::NOT_CONSOLIDATED;
use std::cmp::Ordering;
pub const LEFT: u8 = 0;
pub const RIGHT: u8 = 1;
pub const TIED: u8 = 2;
pub const BOTH: u8 = 3;

#[derive(Default)]
pub struct Runs {
    pub kind: Vec<u8>,
    pub len: Vec<u32>,
    pub right_ties: Vec<u32>,
}
impl Runs {
    fn clear(&mut self) {
        self.kind.clear();
        self.len.clear();
        self.right_ties.clear()
    }
    fn push(&mut self, kind: u8, n: usize) {
        if n == 0 {
            return;
        }
        if kind != TIED && self.kind.last() == Some(&kind) {
            *self.len.last_mut().unwrap() += n as u32
        } else {
            self.kind.push(kind);
            self.len.push(n as u32)
        }
    }
    fn tied(&mut self, a: usize, b: usize) {
        self.push(TIED, a);
        self.right_ties.push(b as u32)
    }
    /// The withheld suffix of finished items over sides of `na` and `nb` rows: the last item, if
    /// it is one-sided, as its side, its first row there, and its rows.
    pub fn suffix(&self, na: usize, nb: usize) -> Option<(u8, usize, usize)> {
        let &kind = self.kind.last()?;
        let n = *self.len.last().unwrap() as usize;
        (kind <= RIGHT).then(|| (kind, (if kind == LEFT { na } else { nb }) - n, n))
    }
}

// Count an already-known first item, then double and bisect the rest of its range.
#[inline]
fn run_end(start: usize, limit: usize, mut inside: impl FnMut(usize) -> bool) -> usize {
    let mut lo = start + 1;
    if lo == limit || !inside(lo) {
        return lo;
    }
    let mut jump = 2;
    lo += 1;
    while start + jump < limit && inside(start + jump) {
        lo = start + jump + 1;
        jump *= 2
    }
    let mut hi = (start + jump).min(limit);
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        if inside(mid) {
            lo = mid + 1
        } else {
            hi = mid
        }
    }
    lo
}
/// The lower rank of each smaller-side row in the remaining opposite slice.
/// Consecutive lower ranks give an exclusive range; equality consumes one more
/// opposite row because these are consolidated whole keys.
fn rank_last<S: Read, L: Read<Item = S::Item>>(
    s: S,
    l: L,
    small: std::ops::Range<usize>,
    large: std::ops::Range<usize>,
    small_side: u8,
    out: &mut Runs,
) {
    let (mut j, end) = (large.start, large.end);
    for i in small.clone() {
        if j == end {
            out.push(small_side, small.end - i);
            return;
        }
        let x = s.at(i);
        let lo = if l.at(j) < x {
            run_end(j, end, |k| l.at(k) < x)
        } else {
            j
        };
        out.push(1 - small_side, lo - j);
        if lo < end && l.at(lo) == x {
            // A row both sides hold: equal to no other row of either side.
            assert!(
                (lo + 1 == end || l.at(lo + 1) != x) && (i + 1 == small.end || s.at(i + 1) != x),
                "{NOT_CONSOLIDATED}: rows equal on every field on one side, and held by the other side"
            );
            out.push(BOTH, 1);
            j = lo + 1
        } else {
            out.push(small_side, 1);
            j = lo
        }
    }
    out.push(1 - small_side, end - j);
}
#[inline]
fn split<const LAST: bool, A: Read, B: Read<Item = A::Item>>(
    a: A,
    b: B,
    mut i: usize,
    mut j: usize,
    ei: usize,
    ej: usize,
    out: &mut Runs,
) {
    if ei == i + 1 && ej == j + 1 {
        match a.at(i).cmp(&b.at(j)) {
            Ordering::Less => {
                out.push(LEFT, 1);
                out.push(RIGHT, 1)
            }
            Ordering::Greater => {
                out.push(RIGHT, 1);
                out.push(LEFT, 1)
            }
            Ordering::Equal if LAST => out.push(BOTH, 1),
            Ordering::Equal => out.tied(1, 1),
        }
        return;
    }
    if LAST {
        if ei - i <= ej - j {
            rank_last(a, b, i..ei, j..ej, LEFT, out)
        } else {
            rank_last(b, a, j..ej, i..ei, RIGHT, out)
        }
        return;
    }
    while i < ei && j < ej {
        let x = a.at(i);
        let y = b.at(j);
        match x.cmp(&y) {
            Ordering::Less => {
                let end = run_end(i, ei, |k| a.at(k) < y);
                out.push(LEFT, end - i);
                i = end
            }
            Ordering::Greater => {
                let end = run_end(j, ej, |k| b.at(k) < x);
                out.push(RIGHT, end - j);
                j = end
            }
            Ordering::Equal => {
                let ea = run_end(i, ei, |k| a.at(k) == x);
                let eb = run_end(j, ej, |k| b.at(k) == y);
                out.tied(ea - i, eb - j);
                i = ea;
                j = eb
            }
        }
    }
    out.push(LEFT, ei - i);
    out.push(RIGHT, ej - j)
}
// The identical-first-field case is a shared prefix, regardless of what any
// later field does. Check it only on equal-sized inputs, so the check costs O(s).
fn root_shared<A: Read, B: Read<Item = A::Item>>(a: A, b: B, n: usize, out: &mut Runs) -> bool {
    if !(0..n).all(|k| a.at(k) == b.at(k)) {
        return false;
    }
    let mut i = 0;
    while i < n {
        let x = a.at(i);
        let mut end = i + 1;
        while end < n && a.at(end) == x {
            end += 1
        }
        out.tied(end - i, end - i);
        i = end;
    }
    true
}
// Inputs are sorted within each tied parent. Equal endpoints prove a field
// cannot split that parent. Reuse the old columns when every parent survives.
fn unchanged<A: Read, B: Read<Item = A::Item>>(a: A, b: B, old: &Runs) -> bool {
    let (mut i, mut j, mut t) = (0, 0, 0);
    for (&tag, &len) in old.kind.iter().zip(&old.len) {
        let n = len as usize;
        match tag {
            LEFT => i += n,
            RIGHT => j += n,
            TIED => {
                let m = old.right_ties[t] as usize;
                t += 1;
                let x = a.at(i);
                if x != b.at(j)
                    || (n > 1 && a.at(i + n - 1) != x)
                    || (m > 1 && b.at(j + m - 1) != x)
                {
                    return false;
                }
                i += n;
                j += m;
            }
            _ => unreachable!(),
        }
    }
    true
}
fn level<const LAST: bool, A: Read, B: Read<Item = A::Item>>(
    a: A,
    b: B,
    old: &Runs,
    out: &mut Runs,
) {
    let (mut i, mut j, mut t) = (0, 0, 0);
    let mut item = 0;
    let mut next_check = 0;
    while item < old.kind.len() {
        let kind = old.kind[item];
        let n = old.len[item] as usize;
        // A sequence of shared singleton prefixes is a sequence of independent
        // comparisons on two contiguous slices. Their relative order is arbitrary.
        const BATCH: usize = 32;
        if item >= next_check
            && kind == TIED
            && old.kind.len() - item >= BATCH
            && old.right_ties.len() - t >= BATCH
            && old.kind[item..item + BATCH].iter().all(|&k| k == TIED)
            && old.len[item..item + BATCH].iter().all(|&x| x == 1)
            && old.right_ties[t..t + BATCH].iter().all(|&x| x == 1)
        {
            if !LAST && (0..BATCH).all(|q| a.at(i + q) == b.at(j + q)) {
                out.kind.extend_from_slice(&old.kind[item..item + BATCH]);
                out.len.extend_from_slice(&old.len[item..item + BATCH]);
                out.right_ties
                    .extend_from_slice(&old.right_ties[t..t + BATCH]);
            } else {
                out.kind.reserve(2 * BATCH);
                out.len.reserve(2 * BATCH);
                for q in 0..BATCH {
                    match a.at(i + q).cmp(&b.at(j + q)) {
                        Ordering::Less => {
                            out.push(LEFT, 1);
                            out.push(RIGHT, 1)
                        }
                        Ordering::Greater => {
                            out.push(RIGHT, 1);
                            out.push(LEFT, 1)
                        }
                        Ordering::Equal if LAST => out.push(BOTH, 1),
                        Ordering::Equal => out.tied(1, 1),
                    }
                }
            }
            item += BATCH;
            i += BATCH;
            j += BATCH;
            t += BATCH;
            continue;
        }
        if item >= next_check {
            next_check = item + BATCH;
        }
        match kind {
            LEFT => {
                out.push(LEFT, n);
                i += n
            }
            RIGHT => {
                out.push(RIGHT, n);
                j += n
            }
            TIED => {
                let m = old.right_ties[t] as usize;
                t += 1;
                split::<LAST, _, _>(a, b, i, j, i + n, j + m, out);
                i += n;
                j += m
            }
            _ => unreachable!(),
        }
        item += 1;
    }
}
/// The finished items of the two sides of `v`: runs of `a` alone (`LEFT`), of `b` alone
/// (`RIGHT`), and of rows both hold (`BOTH`), in merged order.
pub fn survey(v: &View) -> Runs {
    let (na, nb) = (v.na, v.nb);
    assert!(na.max(nb) <= u32::MAX as usize, "merge_items::merge: a side of more than u32::MAX rows");
    let (mut old, mut new) = (Runs::default(), Runs::default());
    if na == 0 || nb == 0 {
        old.push(if na == 0 { RIGHT } else { LEFT }, na + nb);
        return old;
    }
    if v.fields.is_empty() {
        // Every row is equal to every other.
        assert!((na, nb) == (1, 1), "{NOT_CONSOLIDATED}: rows of no fields, {na} and {nb} on the two sides");
        old.push(BOTH, 1);
        return old;
    }
    old.tied(na, nb);
    for (i, f) in v.fields.iter().enumerate() {
        let mut reused = false;
        typed!(f, a, b, {
            if i + 1 == v.fields.len() {
                level::<true, _, _>(a, b, &old, &mut new)
            } else if i == 0 && na == nb && root_shared(a, b, na, &mut new) {
            } else if i > 0 && unchanged(a, b, &old) {
                reused = true
            } else {
                level::<false, _, _>(a, b, &old, &mut new)
            }
        });
        if reused {
            continue;
        }
        std::mem::swap(&mut old, &mut new);
        new.clear();
        if old.right_ties.is_empty() {
            break;
        }
    }
    old.right_ties = Vec::new();
    old
}

#[cfg(test)]
mod tests {
    use super::super::view::Plain;
    use super::*;
    #[test]
    fn keep_distinct_shared_prefixes_until_last_lane() {
        let mut root = Runs::default();
        root.tied(7, 7);
        let mut prefix = Runs::default();
        level::<false, _, _>(
            Plain(&[1, 1, 2, 4, 4, 5, 7]),
            Plain(&[0, 1, 2, 2, 4, 5, 6]),
            &root,
            &mut prefix,
        );
        assert_eq!(prefix.kind, [RIGHT, TIED, TIED, TIED, TIED, RIGHT, LEFT]);
        assert_eq!(prefix.len, [1, 2, 1, 2, 1, 1, 1]);
        assert_eq!(prefix.right_ties, [1, 2, 1, 1]);
        let mut last = Runs::default();
        level::<true, _, _>(
            Plain(&[0, 1, 1, 0, 1, 3, 0]),
            Plain(&[0, 1, 1, 2, 0, 3, 0]),
            &prefix,
            &mut last,
        );
        assert_eq!(
            last.kind,
            [RIGHT, LEFT, BOTH, RIGHT, BOTH, LEFT, BOTH, RIGHT, LEFT]
        );
        assert_eq!(last.len, [1, 1, 2, 1, 1, 1, 1, 1, 1]);
        assert!(last.right_ties.is_empty());
    }
}
