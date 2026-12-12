//! DDIR's arrangement kernels on corgi's flat [`Heap`]: sort, group bounds, survey, gather,
//! concatenation, equality and the content hash.
//!
//! Each function views its corgi inputs into one heap (their columns borrowed, only headers
//! written), does its steps there with the heap's own methods, and reads any value it produces
//! back as a corgi value once, at the end (`bridge::into_corgi`).
//!
//! They stand in for `corgi::arrange::{sort_blocks, group_bounds, survey_groups, gather,
//! gather_lanes, equal_idx}` and `corgi::hash`, which wrap corgi's older row engine, with the same
//! contracts, so that the chunk algorithms calling them are unchanged. Times and diffs are not
//! here: they stay host-side, in `ColTimes` and `Vec<R>`.
//!
//! Order and hash are flat's. Flat's structural order is corgi's, and its content hash is
//! identical to corgi's (`flat/kernels/order/hash.rs`), so content ids do not change. Every sort
//! and survey of DDIR's chunks goes through here, so the order a chunk was sorted by is the order
//! it is merged by.

use corgi::flat::bridge;
use corgi::flat::col::Affine;
use corgi::flat::heap::{Ends, Heap, Lens, V};
use corgi::Value as CValue;

pub(crate) use corgi::flat::kernels::order::Run;

/// The rows of `v` sorted within the blocks `labels` marks: `labels` is non-decreasing, one
/// label per row, a block the maximal run of one label, or empty for one block. Returns
/// `(perm, refined)`: `perm[k]` is the row at sorted position `k` (stable, so ties keep input
/// order), and `refined[k]` numbers the runs of rows equal and in one block densely from zero,
/// aligned with `perm`. This is corgi's `sort_blocks` contract.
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
/// that equal rows are adjacent): the last is `keys.len()`, and empty for no rows. This is corgi's
/// `group_bounds` contract.
pub(crate) fn group_bounds(keys: &CValue) -> Vec<usize> {
    let mut h = Heap::new();
    let x = bridge::view(&mut h, keys);
    h.group_bounds(&x)
}

/// How two columns, each in structural order, interleave: maximal runs of one side below the
/// other's next row, and classes of rows equal on both sides, maximal on both. This is corgi's
/// `survey_groups` contract, with flat's [`Run`] for corgi's `GroupRun` (the same three cases).
pub(crate) fn survey(a: &CValue, b: &CValue) -> Vec<Run> {
    let mut h = Heap::new();
    let x = bridge::view(&mut h, a);
    let y = bridge::view(&mut h, b);
    h.survey(&x, &y)
}

/// Rows `idx` of `v`, in order: corgi's `gather`.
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

/// Row `i` of the result is row `offs[i]` of `srcs[tags[i]]`, all sources one shape: corgi's
/// `gather_lanes`. A `None` source is one no tag names; at least one source is present.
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
/// otherwise: corgi's `equal_idx`. Flat's indexed equality (`pairs_differ`) is not public, so
/// this asks for the order (`signs`), whose zeros are the equal pairs.
pub(crate) fn equal_idx(a: &CValue, b: &CValue, ia: &[usize], ib: &[usize]) -> Vec<i8> {
    assert_eq!(ia.len(), ib.len(), "equal_idx: pair count");
    let mut h = Heap::new();
    let x = bridge::view(&mut h, a);
    let y = bridge::view(&mut h, b);
    h.signs(x.id(), y.id(), ia, ib)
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

    /// `sort_blocks` keeps blocks in place, sorts within them stably, and numbers runs densely,
    /// as corgi's does.
    #[test]
    fn sort_blocks_matches_corgi() {
        let v = CValue::Prod(vec![ints(&[3, 1, 3, 5, 2, 5, 5]), ints(&[0, 0, 0, 1, 1, 1, 0])]);
        for labels in [vec![], vec![0u64, 0, 0, 1, 1, 1, 1], vec![0, 0, 0, 0, 0, 2, 2]] {
            assert_eq!(sort_blocks(&labels, &v), corgi::arrange::sort_blocks(&labels, &v), "labels {labels:?}");
        }
    }

    /// The other kernels agree with corgi's on a small product with a list field.
    #[test]
    fn kernels_match_corgi() {
        let list = CValue::List(corgi::Bounds::offsets(vec![1, 1, 3, 4, 6]), Box::new(ints(&[7, 1, 2, 9, 1, 2])));
        let a = CValue::Prod(vec![ints(&[1, 1, 2, 2, 3]), list]);
        let sorted = corgi::arrange::gather(&a, &corgi::arrange::sort_perm(&a));
        let b = gather(&sorted, &[0, 2, 2, 4]);
        assert_eq!(b, corgi::arrange::gather(&sorted, &[0, 2, 2, 4]));
        assert_eq!(group_bounds(&b), corgi::arrange::group_bounds(&b));
        let runs: Vec<_> = survey(&sorted, &b).into_iter().map(|r| match r {
            Run::A(l, h) => corgi::arrange::GroupRun::A(l, h),
            Run::B(l, h) => corgi::arrange::GroupRun::B(l, h),
            Run::Both(a, b, c, d) => corgi::arrange::GroupRun::Both(a, b, c, d),
        }).collect();
        assert_eq!(runs, corgi::arrange::survey_groups(&sorted, &b));
        let (ia, ib) = ([0, 1, 2, 4], [0, 1, 1, 3]);
        let same = |s: Vec<i8>| s.into_iter().map(|x| x == 0).collect::<Vec<_>>();
        assert_eq!(same(equal_idx(&sorted, &b, &ia, &ib)), same(corgi::arrange::equal_idx(&sorted, &b, &ia, &ib)));
        assert_eq!(hash(&a), corgi::hash(&a));
        let lanes = gather_lanes(&[Some(&a), None, Some(&b)], &[2, 0, 2], &[1, 4, 3]);
        assert_eq!(lanes, corgi::arrange::gather_lanes(&[Some(&a), None, Some(&b)], &[2, 0, 2], &[1, 4, 3]));
        assert_eq!(concat(&[a.clone(), b.clone()]), corgi::arrange::gather_lanes(&[Some(&a), Some(&b)], &[0, 0, 0, 0, 0, 1, 1, 1, 1], &[0, 1, 2, 3, 4, 0, 1, 2, 3]));
        assert_eq!(range(&a, 1, 4), corgi::arrange::gather(&a, &[1, 2, 3]));
    }
}
