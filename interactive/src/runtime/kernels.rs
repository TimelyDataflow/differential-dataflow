//! DDIR adapts block labels, row ranges and column diagnostics to [`corgi::rows`].
//! Sorting and surveying use the same structural order, so a chunk merges in the order it was sorted.
//! Times and diffs stay host-side in `ColTimes` and `Vec<R>`.
//!
//! Only host kernels need the flat types and conversions below, because corgi's
//! [`HostKernel::eval`](corgi::HostKernel::eval) takes an arena and a value in it.

use corgi::{rows, Value as CValue};

/// Types and conversions used by DDIR host kernels.
pub use corgi::flat::{bridge::{to_corgi, to_flat}, col::ColData, heap::{Heap, V}};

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
    let (perm, starts) = rows::sort_rows(v, &ends);
    // Every segment starts a run, so the first position does: the count is never below zero.
    let mut run = 0u64;
    let refined = starts.iter().enumerate().map(|(q, &s)| { run += (s && q > 0) as u64; run }).collect();
    (perm, refined)
}

/// Rows `lo .. hi` of `v`, copied as one range at every level.
pub(crate) fn range(v: &CValue, lo: usize, hi: usize) -> CValue {
    rows::gather_spans(std::slice::from_ref(v), &[0], &[lo], &[hi - lo])
}

/// First row at which two equal-length columns disagree.
pub(crate) fn first_difference(a: &CValue, b: &CValue) -> Option<usize> {
    assert_eq!(a.len(), b.len());
    let rows: Vec<_> = (0..a.len()).collect();
    rows::equal_idx(a, b, &rows, &rows).iter().position(|&d| d != 0)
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
    fn first_difference_reports_the_first_unequal_row() {
        let a = ints(&[1, 1, 2, 4]);
        let b = ints(&[1, 2, 2, 3]);
        assert_eq!(first_difference(&a, &b), Some(1));
        assert_eq!(first_difference(&a, &a), None);
    }

    #[test]
    fn split_and_reassemble_a_column() {
        let a = ints(&[1, 1, 2, 4]);
        assert_eq!(range(&a, 1, 3), ints(&[1, 2]));
        let blocks = [range(&a, 0, 1), range(&a, 1, 4)];
        assert_eq!(crate::runtime::chunk::concat_blocks(&blocks), a);
    }
}
