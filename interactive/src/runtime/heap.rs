//! DDIR's batch functions over corgi's flat [`Heap`]: the steps a chunk operation needs that corgi
//! has no one word for. Each reads values already in the heap and leaves its result there.
//!
//! A chunk operation views its inputs into one heap (their columns borrowed, not copied), does
//! every step there, with the heap's own methods and these functions, and reads its results back
//! as corgi values once, at the end ([`read_all`]; tests that keep using the heap read with `read`).
//!
//! What each function stands in for:
//! - [`select`]: the rows of a column where a mask is set. Corgi's `filter` does this to a list's
//!   elements; a column is given to it as a list of one row.
//! - [`concat`]: values end to end, a run of rows each, by `gather_spans`.
//! - [`consolidate`]: after a sort, each run of equal rows as its first row and the sum of its
//!   diffs, and runs that sum to zero dropped: one pass over the sort's runs.
//! - [`join_constant`], [`beyond`]: lattice operations of times against constant times, a lane at
//!   a time, with corgi's elementwise max, comparisons, and masks.
//! - [`minimal`]: the minimal times among some rows, one column pass for each one found.
//! - [`present_key`]: an arrangement's key, its identifier lane leading (corgi's hash, or the
//!   integer key held as `i64`s).

use corgi::flat::bridge;
use corgi::flat::col::{Affine, ColData, Kind};
use corgi::flat::heap::{BoundsIn, Heap, Lens, V};
use corgi::flat::kernels::wise::{Bin, Num, Pred};
use corgi::Value as CValue;

/// A corgi value in `h`, its columns borrowed: only headers are written.
pub(crate) fn view<'a>(h: &mut Heap<'a>, value: &'a CValue) -> V {
    bridge::view(h, value)
}

/// `v` read back out of `h` as a corgi value. Every column the heap made is copied, and every
/// route resolved; a column borrowed from an input is copied too.
#[cfg(test)]
pub(crate) fn read(h: &mut Heap, v: V) -> CValue {
    let out = bridge::to_corgi(h, &v);
    h.release(v);
    out
}

/// Each of `vs` read out of `h` as a corgi value, in one readout that consumes the heap
/// (`bridge::into_corgi`): every route is resolved, a column the heap wrote is moved out, not
/// copied, and a column of `input` the heap left unchanged is shared, not copied. `input` holds
/// the values the heap borrowed its inputs from (by [`view`]); a column found nowhere in it is
/// copied, so a caller whose results the heap made entirely may pass any value. Each of `vs` is
/// held as a list of one row, so that values of different lengths make one product.
pub(crate) fn read_all(mut h: Heap, input: &CValue, vs: Vec<V>) -> Vec<CValue> {
    if vs.is_empty() { return Vec::new(); }
    let rows: Vec<V> = vs.into_iter().map(|v| {
        let n = h.rows(&v);
        h.list(BoundsIn::Stride { k: n, rows: 1 }, v)
    }).collect();
    let all = h.prod(rows);
    let all = bridge::into_corgi(h, input, all).into_prod("heap::read_all").unwrap();
    all.into_iter().map(|row| row.into_list("heap::read_all").unwrap().1).collect()
}

/// The rows of `x` where `mask` is set, in order: corgi's `filter`, over one list that holds every
/// row of `x`.
pub(crate) fn select(h: &mut Heap, mask: V, x: V) -> V {
    let n = h.rows(&x);
    let pair = h.prod([mask, x]);
    let list = h.list(BoundsIn::Stride { k: n, rows: 1 }, pair);
    let kept = h.filter(list);
    h.elems(kept)
}

/// The mask that is set where `mask` is not.
pub(crate) fn not(h: &mut Heap, mask: V) -> V {
    h.cmp_k(mask, Pred::Eq, Num::I(0))
}

/// How many rows of `mask` are set.
pub(crate) fn count(h: &Heap, mask: &V) -> usize {
    h.mask(mask).iter().filter(|&&b| b != 0).count()
}

/// `parts`, all of one shape, end to end: each copied as one run of rows.
pub(crate) fn concat(h: &mut Heap, parts: &[&V]) -> V {
    let tags: Vec<usize> = (0..parts.len()).collect();
    let lens: Vec<usize> = parts.iter().map(|p| h.rows(p)).collect();
    h.gather_spans(parts, &tags, &vec![0; parts.len()], Lens::Each(&lens))
}

/// Rows `lo .. hi` of `v`, as a copy.
pub(crate) fn range(h: &mut Heap, v: &V, lo: usize, hi: usize) -> V {
    h.gather_spans(&[v], &[0], &[lo], Lens::All(hi - lo))
}

/// Consolidate rows a sort has ordered: `perm` lists rows in order and `starts` marks where each
/// run of equal rows begins, as [`Heap::sort_rows`] returns them; `diffs` are the rows' diffs, a
/// leaf of integers. Each run's diffs are summed, wrapping. A run whose sum is not zero gives the
/// position of its first row, and its sum, in sorted order; the others are dropped. One pass over
/// `perm` and `starts`, reading the diffs where the heap holds them.
pub(crate) fn consolidate(h: &mut Heap, diffs: &V, perm: &[usize], starts: &[bool]) -> (V, V) {
    let (firsts, sums) = {
        let d = h.ints(diffs);
        let (mut firsts, mut sums) = (Vec::new(), Vec::new());
        let mut q = 0;
        while q < perm.len() {
            let first = perm[q];
            let mut sum = d[first];
            q += 1;
            while q < perm.len() && !starts[q] {
                sum = sum.wrapping_add(d[perm[q]]);
                q += 1;
            }
            if sum != 0 {
                firsts.push(first as i64);
                sums.push(sum);
            }
        }
        (firsts, sums)
    };
    (h.leaf(ColData::i64(firsts)), h.leaf(ColData::i64(sums)))
}

/// Each row of `times`, a product of `width` lanes, joined with the time `coords`, lane by lane:
/// a max with a constant column for each lane. Coordinates past the width are not applied, and a
/// lane whose coordinate is zero is shared as it is: a lane's values are at least zero.
pub(crate) fn join_constant(h: &mut Heap, times: V, width: usize, coords: &[i64]) -> V {
    let n = h.rows(&times);
    let mut lanes = Vec::with_capacity(width);
    for j in 0..width {
        let lane = h.field_of(&times, j);
        lanes.push(match coords.get(j) {
            Some(&c) if c != 0 => {
                let constant = h.affine_leaf(Affine::constant(c, n), Kind::I64);
                h.bin(lane, constant, Bin::Max)
            }
            _ => lane,
        });
    }
    h.release(times);
    h.prod(lanes)
}

/// For each row of `times`, a product of `width` lanes, whether some time of `bounds` is less than
/// or equal to it, lane by lane: a mask. Each bound has a coordinate for each lane.
pub(crate) fn beyond(h: &mut Heap, times: &V, width: usize, bounds: &[Vec<i64>]) -> V {
    let n = h.rows(times);
    let mut any: Option<V> = None;
    for bound in bounds {
        debug_assert_eq!(bound.len(), width, "a bound of another width than its times");
        let mut all: Option<V> = None;
        // A lane's coordinates are at least zero, so a bound of zero there holds for every row.
        for (j, &b) in bound.iter().enumerate().filter(|&(_, &b)| b != 0) {
            let lane = h.field_of(times, j);
            let at = h.cmp_k(lane, Pred::Ge, Num::I(b));
            all = Some(match all { Some(all) => h.bin(all, at, Bin::And), None => at });
        }
        let all = all.unwrap_or_else(|| h.affine_leaf(Affine::constant(1, n), Kind::U8));
        any = Some(match any { Some(any) => h.bin(any, all, Bin::Or), None => all });
    }
    any.unwrap_or_else(|| h.affine_leaf(Affine::constant(0, n), Kind::U8))
}

/// The coordinates of row `i` of `times`, a product of `width` lanes: for a time DD wants owned.
pub(crate) fn coordinates(h: &mut Heap, times: &V, width: usize, i: usize) -> Vec<i64> {
    (0..width).map(|j| {
        let lane = h.field_of(times, j);
        let x = h.ints(&lane)[i];
        h.release(lane);
        x
    }).collect()
}

/// The minimal times among the rows of `times`, a product of `width` lanes, each once, as
/// coordinates. The rows are sorted once; the least remaining row is minimal, and one pass over
/// the lanes drops the rows at or beyond it. There is a pass for each minimal time.
///
/// Cost: one sort of n rows, then for each of the k minimal times found, a pass over the remaining
/// rows and every lane, and a copy of the rows it keeps.
/// With one lane the least row is at or below every row, so there is one pass.
/// With more lanes it is quadratic when the kept times form a large antichain: every pass drops
/// only its own row, and the passes read n + (n-1) + ... + 1 rows.
/// The interface is a column of times in and an antichain out, so that a batch algorithm can
/// replace this one without changing callers.
pub(crate) fn minimal(h: &mut Heap, times: V, width: usize) -> Vec<Vec<i64>> {
    let n = h.rows(&times);
    let (perm, _) = h.sort_rows(&times, corgi::flat::heap::Ends::Affine(Affine::stride(n, 1)));
    let mut rest = h.gather_copy(&[&times], &vec![0; n], &perm);
    h.release(times);
    let mut found = Vec::new();
    while h.rows(&rest) > 0 {
        h.flat(&rest);
        let least = coordinates(h, &rest, width, 0);
        let at = beyond(h, &rest, width, std::slice::from_ref(&least));
        let below = not(h, at);
        rest = select(h, below, rest);
        found.push(least);
    }
    h.release(rest);
    found
}

/// An arrangement's key column, in the form every reader of a chunk relies on: it leads with an
/// integer identifier held as `i64`s (see [`crate::runtime::chunk::present_key`], which this
/// agrees with). An integer key is its own identifier, widened if corgi holds it narrower; any
/// other key has its content hash prepended.
pub(crate) fn present_key(h: &mut Heap, keys: V) -> V {
    if integer_column(h, &keys) {
        return hold_wide(h, keys);
    }
    let shared = h.share(&keys);
    let hashes = h.hash_rows(shared);
    h.prod([hashes, keys])
}

/// Whether `v` is an integer leaf, or a product of one field that is.
fn integer_column(h: &Heap, v: &V) -> bool {
    let mut s = h.sh(v);
    while s.arity() == Some(1) { s = s.field(0); }
    s.is_int()
}

/// An integer column (an integer leaf, or a product of one field that is one) held as `i64`s:
/// corgi may hold an integer column as bytes. Any other column as it is.
pub(crate) fn hold_wide(h: &mut Heap, v: V) -> V {
    if h.sh(&v).arity() == Some(1) {
        let field = h.field(v, 0);
        let wide = hold_wide(h, field);
        return h.prod([wide]);
    }
    if h.sh(&v).leaf() == Some(Kind::U8) {
        let wide = h.ints(&v).into_owned();
        h.release(v);
        return h.leaf(ColData::i64(wide));
    }
    v
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ints(xs: &[i64]) -> CValue { CValue::i64(xs.to_vec()) }

    /// `present_key` on the heap agrees with the one on corgi values, which the readers of an
    /// arrangement and the exchange use: integer keys of either storage, products, lists, sums.
    #[test]
    fn present_key_agrees_with_corgi_values() {
        let xs = ints(&[3, -1, 3, 9]);
        let bytes = corgi::eval_graph(&{
            let mut b = corgi::Builder::<corgi::NumOp>::default();
            let input = b.input();
            let out = b.add(corgi::CmpOp::RelImm(corgi::Pred::Gt, corgi::Scalar::Int(0)), vec![input]);
            b.finish(out)
        }, xs.clone());
        let pair = CValue::Prod(vec![xs.clone(), ints(&[0, 1, 0, 1])]);
        let list = CValue::List(vec![1usize, 1, 3, 4].into(), Box::new(ints(&[5, 6, 7, 8])));
        for keys in [xs.clone(), CValue::Prod(vec![xs]), bytes.clone(), CValue::Prod(vec![bytes]), pair, list] {
            let expected = crate::runtime::chunk::present_key(keys.clone());
            let mut h = Heap::new();
            let v = view(&mut h, &keys);
            let presented = present_key(&mut h, v);
            assert_eq!(read(&mut h, presented), expected, "{keys:?}");
        }
    }

    /// `minimal` and `beyond` agree with the partial order on coordinates.
    #[test]
    fn minimal_and_beyond_match_the_partial_order() {
        let rows: Vec<[i64; 3]> = vec![[2, 0, 1], [1, 3, 0], [1, 1, 1], [2, 0, 1], [0, 5, 5], [1, 1, 2], [3, 3, 3]];
        let lanes: Vec<CValue> = (0..3).map(|j| ints(&rows.iter().map(|r| r[j]).collect::<Vec<_>>())).collect();
        let le = |a: &[i64], b: &[i64]| a.iter().zip(b).all(|(x, y)| x <= y);
        let mut h = Heap::new();
        let views: Vec<V> = lanes.iter().map(|l| view(&mut h, l)).collect();
        let times = h.prod(views);
        let bounds = vec![vec![1, 1, 1], vec![0, 4, 0]];
        let mask = beyond(&mut h, &times, 3, &bounds);
        let expected: Vec<u8> = rows.iter().map(|r| bounds.iter().any(|b| le(b, r)) as u8).collect();
        assert_eq!(&*h.mask(&mask), &expected[..]);
        let mut found = minimal(&mut h, times, 3);
        found.sort();
        let mut expected: Vec<Vec<i64>> = rows.iter().filter(|r| !rows.iter().any(|s| le(s, &r[..]) && s != *r)).map(|r| r.to_vec()).collect();
        expected.sort();
        expected.dedup();
        assert_eq!(found, expected);
    }
}
