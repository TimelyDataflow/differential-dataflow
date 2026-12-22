//! The diff column of an update batch. Like keys and values it lives in a shared
//! Corgi frame between operators and can be borrowed into a working heap.
//!
//! A unit column represents presence. Integers can represent sums or
//! minima. Products of integers add componentwise. Arrangement and reduce
//! work on whole columns.

use std::borrow::Cow;
use std::sync::LazyLock;
use corgi::{ArithOp, BinOp, Builder, Graph, Handle, Heap, IntReader, Lens, NumOp, Root, Shape, build, publish};
use crate::ir::Diff;
use crate::shapes::Algebra;

/// One difference per update. Cloning shares the frame with the original batch.
#[derive(Clone, PartialEq)]
pub struct Diffs(Root, Algebra);

impl Default for Diffs {
    fn default() -> Self {
        static EMPTY: LazyLock<Diffs> = LazyLock::new(|| Diffs::from(Vec::new()));
        EMPTY.clone()
    }
}

impl std::fmt::Debug for Diffs {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if self.0.root().shape() == Shape::Int { self.ints().fmt(f) }
        else { super::feed::Column(self.0.root()).fmt(f) }
    }
}

impl From<Vec<Diff>> for Diffs {
    fn from(values: Vec<Diff>) -> Self {
        Self(build(|h| h.i64(values)).unwrap(), Algebra::Sum)
    }
}

impl FromIterator<Diff> for Diffs {
    fn from_iter<I: IntoIterator<Item = Diff>>(iter: I) -> Self {
        Self::from(iter.into_iter().collect::<Vec<_>>())
    }
}

impl Algebra {
    /// Check the physical column once, when it becomes a batch of diffs.
    pub(crate) fn diffs(self, frame: Root) -> Diffs {
        let shape = frame.root().shape();
        let valid = match self {
            Self::Sum => crate::shapes::diff_shape(&shape),
            Self::Min => shape == Shape::Int,
            Self::Present => shape == Shape::Unit,
        };
        assert!(valid, "unexpected difference shape {shape} for {self:?}");
        Diffs(frame, self)
    }

    pub(crate) fn publish_diffs(self, h: &mut Heap, column: Handle) -> Diffs {
        self.diffs(publish(h, column).unwrap())
    }

    pub(super) fn gather(self, h: &mut Heap, column: &Handle, rows: &[usize]) -> Diffs {
        let selected = h.gather_rows(column, rows);
        self.publish_diffs(h, selected)
    }

    pub(super) fn span(self, h: &mut Heap, column: &Handle, rows: std::ops::Range<usize>) -> Diffs {
        let part = h.gather_spans(&[column], &[0], &[rows.start], Lens::All(rows.len()));
        self.publish_diffs(h, part)
    }
}

impl Diffs {
    pub fn len(&self) -> usize { self.0.len() }
    pub fn is_empty(&self) -> bool { self.0.is_empty() }
    pub fn frame(&self) -> &Root { &self.0 }

    #[cfg(test)]
    pub(crate) fn from_frame(frame: Root) -> Self { Algebra::Sum.diffs(frame) }

    /// Transport presents every input as integers. Check this before sharding
    /// so a bad presence update cannot be accepted on just some workers.
    pub fn all_ones(&self) -> bool {
        let reader = self.reader();
        if reader.is_empty() { return true; }
        if let corgi::OffsRef::U0(_) = reader.lane().offs { return reader.lane().base == 1; }
        corgi::with_ints!(reader, |read| (0..reader.len()).all(|i| read(i) == 1))
    }

    pub(crate) fn present(rows: usize) -> Self {
        Self(build(|h| h.unit(rows)).unwrap(), Algebra::Present)
    }

    pub(crate) fn algebra(&self) -> Algebra { self.1 }

    /// Interpret the integer transport column at a minimum input.
    pub(crate) fn into_min(self) -> Self { Algebra::Min.diffs(self.0) }

    /// Borrow dense integers or expand the entire column. For indexed reads use [`Self::reader`].
    /// Panics for products and presence. Use [`Self::frame`] for shape-independent access.
    pub fn ints(&self) -> Cow<'_, [Diff]> {
        assert_eq!(self.0.root().shape(), Shape::Int);
        self.0.root().ints()
    }

    /// Read scalar diffs in place with [`corgi::with_ints!`]. Panics for products and presence.
    pub fn reader(&self) -> IntReader<'_> {
        assert_eq!(self.0.root().shape(), Shape::Int);
        self.0.root().int_reader()
    }

    pub(crate) fn negate(&self) -> Self {
        let mut h = Heap::new();
        assert_eq!(self.1, Algebra::Sum, "lattice diffs have no inverse");
        let column = self.0.import(&mut h);
        let negated = Self::negate_column(&mut h, column);
        Self(publish(&mut h, negated).unwrap(), self.1)
    }

    pub(crate) fn negate_column(h: &mut Heap, diffs: Handle) -> Handle {
        static NEG: LazyLock<Graph<NumOp>> = LazyLock::new(|| arithmetic(ArithOp::Neg));
        let shape = h.logical_shape(&diffs);
        map_leaves(h, diffs, &shape, &|h, leaf| h.eval(&NEG, leaf).unwrap())
    }

    pub(crate) fn scale_column(h: &mut Heap, diffs: Handle, factors: Handle) -> Handle {
        static MUL: LazyLock<Graph<NumOp>> = LazyLock::new(|| arithmetic(ArithOp::Bin(BinOp::Mul)));
        assert_eq!(h.rows(&diffs), h.rows(&factors));
        let (values, scalar) = if h.logical_shape(&factors) == Shape::Int { (diffs, factors) } else { (factors, diffs) };
        let shape = h.logical_shape(&values);
        let result = map_leaves(h, values, &shape, &|h, leaf| {
            let factor = h.share(&scalar);
            let pair = h.prod([leaf, factor]);
            h.eval(&MUL, pair).unwrap()
        });
        h.release(scalar);
        result
    }
}

fn arithmetic(op: ArithOp) -> Graph<NumOp> {
    let mut b = Builder::default();
    let x = b.input();
    let y = b.add(op, vec![x]);
    b.finish(y)
}

/// Consume the product before applying the native arithmetic op, so that
/// unique leaves can be updated in place.
fn map_leaves(h: &mut Heap, x: Handle, shape: &Shape, f: &impl Fn(&mut Heap, Handle) -> Handle) -> Handle {
    let Shape::Prod(fields) = shape else { return f(h, x) };
    let parts: Vec<_> = (0..fields.len()).map(|i| h.field_of(&x, i)).collect();
    h.release(x);
    let mapped: Vec<_> = parts.into_iter().zip(fields).map(|(v,s)| map_leaves(h, v, s, f)).collect();
    h.prod(mapped)
}

/// One sparse lookup. For a range, dispatch once with `corgi::with_ints!`.
pub(super) fn pick(column: IntReader<'_>, row: usize) -> Diff {
    corgi::with_ints!(column, |read| read(row))
}

/// Specialize indexed reads across batches with a common encoding. For mixed
/// encodings, dispatch per lookup to avoid expanding unused rows.
macro_rules! with_diffs {
    ($cols:expr, |$read:ident| $body:expr) => {{
        let cols: &[corgi::IntReader<'_>] = $cols;
        corgi::with_ints!(cols, |$read| $body, else {
            let $read = |s: usize, i: usize| $crate::runtime::diffs::pick(cols[s], i);
            $body
        })
    }};
}
pub(super) use with_diffs;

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

/// A list of contributions per group. The caller orders groups, chooses
/// sources and retains the metadata. All fields share the same zero test.
#[derive(Default)]
pub(super) struct Segments {
    tags: Vec<usize>,
    rows: Vec<usize>,
    ends: Vec<usize>,
}

impl Segments {
    pub(super) fn clear(&mut self) {
        self.tags.clear();
        self.rows.clear();
        self.ends.clear();
    }

    pub(super) fn push(&mut self, (tag, row): (usize, usize)) {
        self.tags.push(tag);
        self.rows.push(row);
    }

    pub(super) fn seal(&mut self) {
        debug_assert!(self.ends.last().copied().unwrap_or(0) < self.rows.len());
        self.ends.push(self.rows.len());
    }

    /// Fold raw contributions. Even singleton sums can be zero.
    pub(super) fn fold(&self, h: &mut Heap, sources: &[&Handle], op: Algebra) -> (Vec<usize>, Handle) {
        fold_indexed(h, sources, &self.tags, &self.rows, &self.ends, op)
    }

    /// Every source row has already survived consolidation. A wave of
    /// singletons is just a gather, including when the selection is empty.
    pub(super) fn fold_nonzero(&self, h: &mut Heap, sources: &[&Handle], op: Algebra) -> (Vec<usize>, Handle) {
        if self.ends.len() == self.rows.len() {
            return ((0..self.ends.len()).collect(), h.gather(sources, &self.tags, &self.rows));
        }
        self.fold(h, sources, op)
    }
}

/// Apply a common grouping to every leaf. A zero in one field alone
/// cannot remove a row, so make a single selection for the whole product.
fn grouped(h: &mut Heap, columns: &[&Handle], count: usize, fold: impl Fn(&[IntReader<'_>]) -> Vec<i64>) -> (Vec<usize>, Handle) {
    fn totals(h: &mut Heap, cols: &[&Handle], shape: &Shape, fold: &impl Fn(&[IntReader<'_>]) -> Vec<i64>) -> Handle {
        let Shape::Prod(fields) = shape else {
            let sums = fold(&cols.iter().map(|c| h.int_reader(c)).collect::<Vec<_>>());
            return h.i64(sums);
        };
        let sums: Vec<_> = fields.iter().enumerate().map(|(i,s)| {
            let parts: Vec<_> = cols.iter().map(|c| h.field_of(c, i)).collect();
            let out = totals(h, &parts.iter().collect::<Vec<_>>(), s, fold);
            for part in parts { h.release(part); }
            out
        }).collect();
        h.prod(sums)
    }
    let shape = h.logical_shape(columns[0]);
    let sums = totals(h, columns, &shape, &fold);
    let mut kept: Vec<_> = (0..count).collect();
    if shape == Shape::Int {
        corgi::with_ints!(h.int_reader(&sums), |read| kept.retain(|&i| read(i) != 0));
    } else {
        // A missing row reads as the structural zero.
        let live = h.equal_idx(&sums, &sums, &kept, &vec![usize::MAX; count]);
        kept.retain(|&i| live[i] != 0);
    }
    if kept.len() == count { return (kept, sums); }
    let result = h.gather_rows(&sums, &kept);
    h.release(sums);
    (kept, result)
}

/// Read in destination order. The exclusive ends partition the source positions.
/// Groups are nonempty. Every minimum survives, including 0 and i64::MAX.
pub(super) fn fold_indexed(h: &mut Heap, sources: &[&Handle], tags: &[usize], rows: &[usize], ends: &[usize], op: Algebra) -> (Vec<usize>, Handle) {
    match op {
        Algebra::Present => ((0..ends.len()).collect(), h.unit(ends.len())),
        Algebra::Sum => sum_indexed(h, sources, tags, rows, ends),
        Algebra::Min => {
            let cols: Vec<_> = sources.iter().map(|c| h.int_reader(c)).collect();
            let minima = with_diffs!(&cols, |read| {
                let mut start = 0;
                ends.iter().map(|&end| {
                    let result = (start..end).map(|i| read(tags[i], rows[i])).min().unwrap();
                    start = end;
                    result
                }).collect()
            });
            ((0..ends.len()).collect(), h.i64(minima))
        }
    }
}

/// Each leaf reads only the positions that contribute to these groups.
pub(super) fn sum_indexed(h: &mut Heap, sources: &[&Handle], tags: &[usize], rows: &[usize], ends: &[usize]) -> (Vec<usize>, Handle) {
    debug_assert_eq!(tags.len(), rows.len());
    debug_assert_eq!(ends.last().copied().unwrap_or(0), rows.len());
    grouped(h, sources, ends.len(), |cols| {
        with_diffs!(cols, |read| {
            let mut start = 0;
            ends.iter().map(|&end| {
                let mut sum = 0i64;
                for (&tag, &row) in tags[start..end].iter().zip(&rows[start..end]) {
                    sum = sum.wrapping_add(read(tag, row));
                }
                start = end;
                sum
            }).collect()
        })
    })
}

/// Optimistically number up to `limit` distinct keys and combine their
/// diffs. The caller can keep the original rows if a probe fails.
pub(super) fn try_consolidate(h: &mut Heap, op: Algebra, keys: &Handle, diffs: &Handle, limit: usize) -> Option<(Vec<usize>, Handle)> {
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
    if op == Algebra::Present {
        let units = h.unit(first.len());
        return Some((first, units));
    }
    if op == Algebra::Min {
        let mut minima = vec![i64::MAX; first.len()];
        corgi::with_ints!(h.int_reader(diffs), |read| {
            for (i, &g) in groups.iter().enumerate() {
                minima[g] = minima[g].min(read(i));
            }
        });
        return Some((first, h.i64(minima)));
    }
    let (keep, sums) = grouped(h, &[diffs], first.len(), |cols| {
        let mut sums = vec![0i64; first.len()];
        corgi::with_ints!(cols[0], |read| {
            for (i, &g) in groups.iter().enumerate() {
                sums[g] = sums[g].wrapping_add(read(i));
            }
        });
        sums
    });
    Some((keep.into_iter().map(|i| first[i]).collect(), sums))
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
    fn routed_product_sums_keep_partial_zeros() {
        let mut h = Heap::new();
        let counts = h.i64(vec![1, -1, 0]);
        let amounts = h.u8(vec![2, 3, 0]);
        let signed = h.i64(vec![i64::MAX, 1, 0]);
        let inner = h.prod([amounts, signed]);
        let data = h.prod([counts, inner]);
        let selected = h.gather_rows(&data, &[2, 1, 0]);
        let (keep, result) = sum_indexed(&mut h, &[&data, &selected], &[0, 1, 1], &[0, 1, 0], &[0, 2, 3]);
        assert_eq!(keep, [1]);
        let (counts, inner) = h.unpair(result);
        let (amounts, signed) = h.unpair(inner);
        assert_eq!(&*h.ints(&counts), &[0]);
        assert_eq!(&*h.ints(&amounts), &[5]);
        assert_eq!(&*h.ints(&signed), &[i64::MIN]);
    }

    #[test]
    fn scatter_drops_only_whole_product_zeros() {
        let mut h = Heap::new();
        let keys = h.i64(vec![1, 2, 1, 2]);
        let counts = h.i64(vec![1, 1, -1, -1]);
        let sums = h.i64(vec![5, 3, -12, -3]);
        let diffs = h.prod([counts, sums]);
        let (rows, totals) = try_consolidate(&mut h, Algebra::Sum, &keys, &diffs, 2).unwrap();
        assert_eq!(rows, [0]);
        let (counts, sums) = h.unpair(totals);
        assert_eq!(&*h.ints(&counts), &[0]);
        assert_eq!(&*h.ints(&sums), &[-7]);
    }

    #[test]
    fn narrow_keys_and_diffs_can_accumulate_beyond_one_byte() {
        let mut h = Heap::new();
        let keys = h.u8(vec![2, 1, 2]);
        let diffs = h.u8(vec![255, 1, 2]);
        let (rows, sums) = try_consolidate(&mut h, Algebra::Sum, &keys, &diffs, 2).unwrap();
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
        assert!(try_consolidate(&mut h, Algebra::Sum, &keys, &diffs, 1).is_none());
        let (rows, sums) = try_consolidate(&mut h, Algebra::Sum, &keys, &diffs, 2).unwrap();
        assert_eq!(rows, [1]);
        assert_eq!(&*h.ints(&sums), &[7]);
        let vals = h.u8(vec![1, 2, 1]);
        let ragged = h.list_from_ends(vec![0, 2, 3], vals).unwrap();
        assert!(key_words(&mut h, &ragged).is_none());
        assert!(try_consolidate(&mut h, Algebra::Sum, &ragged, &diffs, 2).is_none());
    }
}
