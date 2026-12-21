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
