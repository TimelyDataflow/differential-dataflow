//! The diff column of an update batch. Like keys and values it lives in a shared
//! Corgi frame between operators and can be borrowed into a working heap.
//!
//! Scalar operators read integers at their stored width with `corgi::with_ints!`.

use std::borrow::Cow;
use std::sync::LazyLock;
use corgi::{ArithOp, BinOp, Builder, Graph, Handle, Heap, IntReader, Lens, NumOp, Root, Shape, build, publish};
use crate::ir::Diff;

/// One difference per update. Cloning shares the frame with the original batch.
#[derive(Clone, PartialEq)]
pub struct Diffs(Root);

impl Default for Diffs {
    fn default() -> Self {
        static EMPTY: LazyLock<Diffs> = LazyLock::new(|| Diffs::from(Vec::new()));
        EMPTY.clone()
    }
}

impl std::fmt::Debug for Diffs {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.ints().fmt(f)
    }
}

impl From<Vec<Diff>> for Diffs {
    fn from(values: Vec<Diff>) -> Self {
        Self(build(|h| h.i64(values)).unwrap())
    }
}

impl FromIterator<Diff> for Diffs {
    fn from_iter<I: IntoIterator<Item = Diff>>(iter: I) -> Self {
        Self::from(iter.into_iter().collect::<Vec<_>>())
    }
}

impl Diffs {
    pub fn len(&self) -> usize { self.0.len() }
    pub fn is_empty(&self) -> bool { self.0.is_empty() }
    pub fn frame(&self) -> &Root { &self.0 }

    pub(crate) fn from_frame(frame: Root) -> Self {
        assert_eq!(frame.root().shape(), Shape::Int, "expected integer diffs");
        Self(frame)
    }

    /// Borrow dense integers or expand the entire column. For indexed reads use [`Self::reader`].
    pub fn ints(&self) -> Cow<'_, [Diff]> { self.0.root().ints() }

    /// Read integer diffs in place with [`corgi::with_ints!`].
    pub fn reader(&self) -> IntReader<'_> { self.0.root().int_reader() }

    pub(super) fn gather(h: &mut Heap, column: &Handle, rows: &[usize]) -> Self {
        let selected = h.gather_rows(column, rows);
        Self(publish(h, selected).unwrap())
    }

    pub(super) fn span(h: &mut Heap, column: &Handle, rows: std::ops::Range<usize>) -> Self {
        let part = h.gather_spans(&[column], &[0], &[rows.start], Lens::All(rows.len()));
        Self(publish(h, part).unwrap())
    }

    pub(crate) fn negate(&self) -> Self {
        let mut h = Heap::new();
        let column = self.0.import(&mut h);
        let negated = Self::negate_column(&mut h, column);
        Self(publish(&mut h, negated).unwrap())
    }

    pub(crate) fn negate_column(h: &mut Heap, diffs: Handle) -> Handle {
        static NEG: LazyLock<Graph<NumOp>> = LazyLock::new(|| arithmetic(ArithOp::Neg));
        h.eval(&NEG, diffs).unwrap()
    }

    pub(crate) fn scale_column(h: &mut Heap, diffs: Handle, factors: Handle) -> Handle {
        static MUL: LazyLock<Graph<NumOp>> = LazyLock::new(|| arithmetic(ArithOp::Bin(BinOp::Mul)));
        assert_eq!(h.rows(&diffs), h.rows(&factors));
        let pair = h.prod([diffs, factors]);
        h.eval(&MUL, pair).unwrap()
    }
}

fn arithmetic(op: ArithOp) -> Graph<NumOp> {
    let mut b = Builder::default();
    let x = b.input();
    let y = b.add(op, vec![x]);
    b.finish(y)
}

/// One sparse lookup. For a range, dispatch once with `corgi::with_ints!`.
pub(super) fn pick(column: IntReader<'_>, row: usize) -> Diff {
    corgi::with_ints!(column, |read| read(row))
}

/// Sum the diffs in each run of a Corgi sort. Return one representative
/// source position per surviving group, aligned with the output column.
pub(super) fn consolidate_runs(perm: &[usize], starts: &[bool], diffs: IntReader<'_>) -> (Vec<usize>, Diffs) {
    assert_eq!(perm.len(), diffs.len());
    let runs = starts.iter().filter(|&&s| s).count();
    let (mut rows, mut sums) = (Vec::with_capacity(runs), Vec::with_capacity(runs));
    corgi::with_ints!(diffs, |read| {
        let mut q = 0;
        while q < perm.len() {
            let rep = perm[q];
            let mut sum = read(rep);
            q += 1;
            while q < perm.len() && !starts[q] {
                sum = sum.wrapping_add(read(perm[q]));
                q += 1;
            }
            if sum != 0 {
                rows.push(rep);
                sums.push(sum);
            }
        }
    });
    (rows, sums.into())
}

/// Optimistically number up to `limit` distinct keys and scatter-add their
/// diffs. The caller can keep the original rows if a probe fails.
pub(super) fn try_consolidate(h: &mut Heap, keys: &Handle, diffs: &Handle, limit: usize) -> Option<(Vec<usize>, Handle)> {
    let n = h.rows(keys);
    assert_eq!(n, h.rows(diffs));
    let (groups, first) = if h.logical_shape(keys) == Shape::Int {
        corgi::with_ints!(h.int_reader(keys), |read| number((0..n).map(|i| read(i) as u64), limit))?
    } else if let Some(words) = key_words(h, keys) {
        number(words.into_iter(), limit)?
    } else {
        let hashes = h.row_hashes(keys);
        let (groups, first) = number(hashes.into_iter(), limit)?;
        // Distinct keys sharing a hash must fall back to ordered consolidation.
        let rows: Vec<_> = (0..n).collect();
        let reps: Vec<_> = groups.iter().map(|&g| first[g]).collect();
        if h.equal_idx(keys, keys, &rows, &reps).contains(&1) { return None; }
        (groups, first)
    };
    let mut sums = vec![0i64; first.len()];
    corgi::with_ints!(h.int_reader(diffs), |read| {
        for (i, &g) in groups.iter().enumerate() {
            sums[g] = sums[g].wrapping_add(read(i));
        }
    });
    let (rows, sums) = first.into_iter().zip(sums).filter(|&(_, d)| d != 0).unzip();
    Some((rows, h.i64(sums)))
}

/// Assign dense group numbers in first occurrence order. Keep the table at
/// most half full and abandon a probe after 64 slots, even below the limit.
fn number(words: impl ExactSizeIterator<Item = u64>, limit: usize) -> Option<(Vec<usize>, Vec<usize>)> {
    let size = (2 * limit.max(1)).next_power_of_two();
    let shift = u64::BITS - size.ilog2();
    let mut table = vec![None; size];
    let mut groups = Vec::with_capacity(words.len());
    let mut first = Vec::with_capacity(limit);
    for (i, word) in words.enumerate() {
        let home = (word.wrapping_mul(0x9e37_79b9_7f4a_7c15) >> shift) as usize;
        let mut slot = home;
        let group = loop {
            match table[slot] {
                None => {
                    if first.len() == limit { return None; }
                    let g = first.len();
                    table[slot] = Some((word, g));
                    first.push(i);
                    break g;
                }
                Some((other, g)) if other == word => break g,
                _ => {
                    slot = (slot + 1) & (size - 1);
                    if (slot.wrapping_sub(home) & (size - 1)) == 64 { return None; }
                }
            }
        };
        groups.push(group);
    }
    Some((groups, first))
}

/// Pack integer fields into disjoint bit ranges. A singleton list contributes
/// just its element. Every other list needs structural equality.
fn key_words(h: &mut Heap, keys: &Handle) -> Option<Vec<u64>> {
    fn pack(h: &mut Heap, col: &Handle, shape: &Shape, words: &mut [u64], mut used: u32) -> Option<u32> {
        match shape {
            Shape::Prod(fields) => {
                for (i, field) in fields.iter().enumerate() {
                    let child = h.field_of(col, i);
                    let next = pack(h, &child, field, words, used);
                    h.release(child);
                    used = next?;
                }
                Some(used)
            }
            Shape::List(field) => {
                let share = h.share(col);
                let (part, elems) = h.split_list(share);
                let result = if h.rows(&elems) == words.len() && part.ends().eq(1..=words.len()) {
                    pack(h, &elems, field, words, used)
                } else { None };
                h.release(elems);
                result
            }
            Shape::Int => corgi::with_ints!(h.int_reader(col), |read| {
                let (lo, hi) = (0..words.len()).map(read).fold((i64::MAX, i64::MIN), |(a, b), x| (a.min(x), b.max(x)));
                if lo >= hi { return Some(used); }
                let width = 64 - hi.abs_diff(lo).leading_zeros();
                if used + width > 64 { return None; }
                for (i, word) in words.iter_mut().enumerate() {
                    *word |= (read(i).wrapping_sub(lo) as u64) << used;
                }
                Some(used + width)
            }),
            _ => None,
        }
    }
    let mut words = vec![0; h.rows(keys)];
    pack(h, keys, &h.logical_shape(keys), &mut words, 0)?;
    Some(words)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn narrow_keys_and_diffs_can_accumulate_beyond_one_byte() {
        let mut h = Heap::new();
        let keys = h.u8(vec![2, 1, 2]);
        let diffs = h.u8(vec![255, 1, 2]);
        let (rows, sums) = try_consolidate(&mut h, &keys, &diffs, 2).unwrap();
        assert_eq!(rows, [0, 1]);
        assert_eq!(&*h.ints(&sums), &[257, 1]);
    }

    #[test]
    fn packed_keys_and_structural_fallback() {
        let mut h = Heap::new();
        let x = h.i64(vec![i64::MIN, i64::MAX, i64::MIN]);
        assert_eq!(key_words(&mut h, &x).unwrap(), [0, u64::MAX, 0]);
        let flags = h.u8(vec![65, 70, 65]);
        let lists = h.list_from_ends(vec![1, 2, 3], flags).unwrap();
        assert_eq!(key_words(&mut h, &lists).unwrap(), [0, 5, 0]);
        let y = h.u8(vec![1, 2, 1]);
        let keys = h.prod([x, y]);
        assert!(key_words(&mut h, &keys).is_none());
        let diffs = h.i64(vec![-1, 7, 1]);
        assert!(try_consolidate(&mut h, &keys, &diffs, 1).is_none());
        let (rows, sums) = try_consolidate(&mut h, &keys, &diffs, 2).unwrap();
        assert_eq!(rows, [1]);
        assert_eq!(&*h.ints(&sums), &[7]);
        let vals = h.u8(vec![1, 2, 1]);
        let ragged = h.list_from_ends(vec![0, 2, 3], vals).unwrap();
        assert!(key_words(&mut h, &ragged).is_none());
        assert!(try_consolidate(&mut h, &ragged, &diffs, 2).is_none());
    }
}
