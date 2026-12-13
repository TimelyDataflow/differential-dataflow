//! DDIR's arrangement kernels on corgi's flat [`Heap`]: sort, group bounds, survey, gather,
//! concatenation, equality and the content hash.
//!
//! Each function views its corgi inputs into one heap (their columns borrowed, only headers
//! written), does its steps there with the heap's own methods, and reads any value it produces
//! back as a corgi value once, at the end (`bridge::into_corgi`).
//!
//! This is the only DDIR module that names `corgi::flat`.
//! Times and diffs stay host-side, in `ColTimes` and `Vec<R>`.
//!
//! Order and hash are flat's. Flat's structural order is corgi's, and its content hash is
//! identical to corgi's (`flat/kernels/order/hash.rs`), so content ids do not change. Every sort
//! and survey of DDIR's chunks goes through here, so the order a chunk was sorted by is the order
//! it is merged by.

use corgi::flat::bridge;
use corgi::flat::col::Affine;
use corgi::flat::heap::{Ends, Lens};
use corgi::Value as CValue;

/// Types and conversions used by DDIR host kernels.
pub use corgi::flat::{bridge::{to_corgi, to_flat}, col::ColData, heap::{Heap, V}};

pub(crate) use corgi::flat::kernels::order::Run;

/// The rows of `v` sorted within the blocks `labels` marks: `labels` is non-decreasing, one
/// label per row, a block the maximal run of one label, or empty for one block. Returns
/// `(perm, refined)`: `perm[k]` is the row at sorted position `k` (stable, so ties keep input
/// order), and `refined[k]` numbers the runs of rows equal and in one block densely from zero,
/// aligned with `perm`.
pub(crate) fn sort_blocks(labels: &[u64], v: &CValue) -> (Vec<usize>, Vec<u64>) {
    let n = v.len();
    debug_assert!(labels.is_empty() || labels.len() == n, "sort_blocks: one label per row");
    debug_assert!(labels.windows(2).all(|w| w[0] <= w[1]), "sort_blocks: labels must be non-decreasing");
    if n <= 1 {
        return ((0..n).collect(), vec![0; n]);
    }
    // The blocks as segment ends: where the label changes, and the end.
    let ends: Vec<i64> = if labels.is_empty() { Vec::new() } else {
        let mut ends: Vec<i64> = (1..n).filter(|&q| labels[q] != labels[q - 1]).map(|q| q as i64).collect();
        ends.push(n as i64);
        ends
    };
    let mut h = Heap::new();
    let x = bridge::view(&mut h, v);
    let segments = if labels.is_empty() { Ends::Affine(Affine::stride(n, 1)) } else { Ends::Col(&ends) };
    let (perm, starts) = h.sort_rows(&x, segments);
    // Every segment starts a run, so the first position does: the count is never below zero.
    let mut run = 0u64;
    let refined = starts.iter().enumerate().map(|(q, &s)| { run += (s && q > 0) as u64; run }).collect();
    (perm, refined)
}

/// Exclusive ends of the maximal runs of equal neighbouring rows in `keys` (sorted, or grouped so
/// that equal rows are adjacent): the last is `keys.len()`, and empty for no rows.
pub(crate) fn group_bounds(keys: &CValue) -> Vec<usize> {
    let mut h = Heap::new();
    let x = bridge::view(&mut h, keys);
    h.group_bounds(&x)
}

/// How two columns, each in structural order, interleave: maximal runs of one side below the
/// other's next row, and classes of rows equal on both sides, maximal on both.
/// Each [`Run`] holds ranges in one or both inputs.
pub(crate) fn survey(a: &CValue, b: &CValue) -> Vec<Run> {
    let mut h = Heap::new();
    let x = bridge::view(&mut h, a);
    let y = bridge::view(&mut h, b);
    h.survey(&x, &y)
}

/// Rows `idx` of `v`, in order.
pub(crate) fn gather(v: &CValue, idx: &[usize]) -> CValue {
    let mut h = Heap::new();
    let x = bridge::view(&mut h, v);
    let out = h.gather_rows(&x, idx);
    h.release(x);
    bridge::into_corgi(h, v, out)
}

/// Rows `lo .. hi` of `v`, copied as one range at every level.
pub(crate) fn range(v: &CValue, lo: usize, hi: usize) -> CValue {
    let mut h = Heap::new();
    let x = bridge::view(&mut h, v);
    let out = h.gather_spans(&[&x], &[0], &[lo], Lens::All(hi - lo));
    h.release(x);
    bridge::into_corgi(h, v, out)
}

/// Row `i` of the result is row `offs[i]` of `srcs[tags[i]]`, all sources one shape.
/// A `None` source is one no tag names; at least one source is present.
pub(crate) fn gather_lanes(srcs: &[Option<&CValue>], tags: &[usize], offs: &[usize]) -> CValue {
    let witness = srcs.iter().flatten().next().copied().expect("gather_lanes: no source present");
    let mut h = Heap::new();
    let w = bridge::view(&mut h, witness);
    let xs: Vec<V> = srcs.iter().map(|s| match s { Some(s) => bridge::view(&mut h, s), None => h.share(&w) }).collect();
    let refs: Vec<&V> = xs.iter().collect();
    let out = h.gather(&refs, tags, offs);
    for x in xs { h.release(x); }
    h.release(w);
    // The result's columns are new, so the input given for sharing unchanged columns is moot.
    bridge::into_corgi(h, witness, out)
}

/// `blocks`, all one shape, end to end: each copied as one range of rows at every level.
pub(crate) fn concat(blocks: &[CValue]) -> CValue {
    if blocks.len() == 1 {
        return blocks[0].clone();
    }
    let mut h = Heap::new();
    let xs: Vec<V> = blocks.iter().map(|b| bridge::view(&mut h, b)).collect();
    let refs: Vec<&V> = xs.iter().collect();
    let tags: Vec<usize> = (0..blocks.len()).collect();
    let lens: Vec<usize> = blocks.iter().map(CValue::len).collect();
    let out = h.gather_spans(&refs, &tags, &vec![0; blocks.len()], Lens::Each(&lens));
    for x in xs { h.release(x); }
    bridge::into_corgi(h, &blocks[0], out)
}

/// For each `k`, zero when row `ia[k]` of `a` equals row `ib[k]` of `b` (same shape), and nonzero
/// otherwise.
pub(crate) fn equal_idx(a: &CValue, b: &CValue, ia: &[usize], ib: &[usize]) -> Vec<i8> {
    let mut h = Heap::new();
    let x = bridge::view(&mut h, a);
    let y = bridge::view(&mut h, b);
    h.equal_idx(&x, &y, ia, ib)
}

/// First row at which two equal-length columns disagree.
pub(crate) fn first_difference(a: &CValue, b: &CValue) -> Option<usize> {
    assert_eq!(a.len(), b.len());
    let rows: Vec<_> = (0..a.len()).collect();
    equal_idx(a, b, &rows, &rows).iter().position(|&d| d != 0)
}

/// The content hash of each row of `v`: flat's, identical to corgi's `hash`.
pub(crate) fn hash(v: &CValue) -> Vec<u64> {
    let mut h = Heap::new();
    let x = bridge::view(&mut h, v);
    let out = h.hash_rows(x);
    h.ints(&out).iter().map(|&w| w as u64).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ints(xs: &[i64]) -> CValue { CValue::i64(xs.to_vec()) }

    #[test]
    fn sort_is_stable_within_blocks_and_numbers_their_runs() {
        let v = ints(&[3, 1, 3, 5, 2, 5, 5]);
        assert_eq!(sort_blocks(&[], &v), (vec![1, 4, 0, 2, 3, 5, 6], vec![0, 1, 2, 2, 3, 3, 3]));
        assert_eq!(sort_blocks(&[0, 0, 0, 1, 1, 1, 1], &v),
            (vec![1, 0, 2, 4, 3, 5, 6], vec![0, 1, 1, 2, 3, 3, 3]));
        assert_eq!(sort_blocks(&[0, 1], &ints(&[3, 3])).1, [0, 1]);
    }

    #[test]
    fn sorted_runs_and_column_operations() {
        let a = ints(&[1, 1, 2, 4]);
        let b = ints(&[1, 2, 2, 3]);
        assert_eq!(group_bounds(&a), [2, 3, 4]);
        assert_eq!(group_bounds(&b), [1, 3, 4]);
        assert_eq!(survey(&a, &b), [Run::Both(0, 2, 0, 1), Run::Both(2, 3, 1, 3), Run::B(3, 4), Run::A(3, 4)]);
        assert_eq!(first_difference(&a, &b), Some(1));
        assert_eq!(first_difference(&a, &a), None);
        let hashes = hash(&a);
        assert_eq!(hashes[0], hashes[1]);
        assert_eq!(gather_lanes(&[Some(&a), None, Some(&b)], &[2, 0, 2], &[1, 3, 3]), ints(&[2, 4, 3]));
        assert_eq!(range(&a, 1, 3), ints(&[1, 2]));
        assert_eq!(concat(&[a, b]), ints(&[1, 1, 2, 4, 1, 2, 2, 3]));
    }
}
