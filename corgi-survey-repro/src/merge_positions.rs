//! Merge two sorted, consolidated columns of rows by output positions: a batch function over
//! corgi's flat `Heap`, with no DDIR types, shaped as a corgi word could be.
//!
//! The inputs are two values `a` and `b` whose rows are sorted by corgi's structural order and
//! hold no two equal rows, and their diffs, integer leaves. The outputs are the merged rows and
//! diffs, as values in the heap, in pieces of at most `piece` rows; rows equal on both sides
//! appear once, from `a`, with the sum of their diffs (wrapping), and a sum of zero drops the row.
//! The survivor's suffix, the rows of one side beyond the other side's last row, is not merged:
//! the result says where it starts, so that the caller can hold it back.
//!
//! Each side must be sorted and consolidated: no row of `a` equal to another row of `a`, nor of
//! `b`. Two checks enforce this, and each panics when it fails:
//! - In every build, where the merge sees it for free: rows still tied with each other after the
//!   last field are equal, and more than one of them on one side is input that is not
//!   consolidated. Equal rows on one side that no row of the other side matches pass this check.
//! - In debug builds only, in full: each side's rows are compared with their next row, one corgi
//!   comparison of adjacent pairs a side (`Heap::signs`), and each must be strictly less, which
//!   also catches a row repeated on one side alone, and rows out of order.
//!
//! Every row has an expanded output position, its slot: a row of `a` at cursor `i`, when `b`'s
//! cursor is at `j`, goes to slot `i + j`, as the rank-merge prototype has it, so a tied group
//! needs only its two ranges. The rows are refined a field at a time, in the order corgi compares
//! them: a product's fields in order, and within each the leaves. Each group of rows still tied is
//! ranked against the other side's, never sorted: a leaf by a two-cursor pass over its values
//! (integers as integers, floats by corgi's order key), and a sum or a list, whose order is
//! corgi's own, by binary searches over corgi's comparison of row pairs (`Heap::signs`), every
//! group's searches in one call a step. A row both sides hold has one slot: the row of `a` holds it,
//! with the sum of the two diffs, and a slot whose sum is zero is dropped. The
//! output rows are gathered by position from the two inputs, one corgi gather a piece.

use corgi::flat::col::{key, ColData, Kind};
use corgi::flat::heap::{Heap, V};

/// The result of [`merge`].
pub struct Merged {
    /// The merged rows and their diffs, in pieces of at most `piece` rows, in order.
    pub pieces: Vec<(V, V)>,
    /// The withheld suffix: its side (0 for `a`, 1 for `b`) and its first row. Every row of that
    /// side from there on is beyond the other side's last row, and is not in `pieces`.
    pub suffix: Option<(usize, usize)>,
}

/// Rows `a0 .. a1` of `a` and `b0 .. b1` of `b`, equal on every field refined so far. Their slots
/// are `a0 + b0 .. a1 + b1`.
#[derive(Clone, Copy, Debug)]
struct Group { a0: usize, a1: usize, b0: usize, b1: usize }

/// Each row's slot, once its group no longer ties it to the other side.
struct Slots { a: Vec<usize>, b: Vec<usize> }

/// Merge `a` and `b`, with diffs `da` and `db`, into pieces of at most `piece` rows. See the
/// module documentation.
pub fn merge(h: &mut Heap, a: &V, b: &V, da: &V, db: &V, piece: usize) -> Merged {
    let (n, m) = (h.rows(a), h.rows(b));
    debug_assert!(increasing(h, a) && increasing(h, b), "merge_positions::merge: an input is not sorted and consolidated");
    let mut slots = Slots { a: vec![0; n], b: vec![0; m] };
    let tied = refine(h, a, b, vec![Group { a0: 0, a1: n, b0: 0, b1: m }], &mut slots);
    // Rows still tied are equal on every field: they share their group's first slot. Each side is
    // consolidated, so a group holds at most one row of each.
    for g in &tied {
        assert!(g.a1 - g.a0 <= 1 && g.b1 - g.b0 <= 1,
            "merge_positions::merge: input not consolidated: rows {}..{} of `a` and {}..{} of `b` are equal", g.a0, g.a1, g.b0, g.b1);
        for s in &mut slots.a[g.a0..g.a1] { *s = g.a0 + g.b0; }
        for s in &mut slots.b[g.b0..g.b1] { *s = g.a0 + g.b0; }
    }

    // The horizon: the lesser of the two sides' last rows. The other side's rows beyond it are the
    // suffix, and every row at or before it is merged.
    let (horizon, suffix) = match (n, m) {
        (0, 0) => (None, None),
        (_, 0) => (None, Some((0, 0))),
        (0, _) => (None, Some((1, 0))),
        _ => {
            let (la, lb) = (slots.a[n - 1], slots.b[m - 1]);
            if la < lb { (Some(la), Some((1, slots.b.partition_point(|&s| s <= la)))) }
            else if lb < la { (Some(lb), Some((0, slots.a.partition_point(|&s| s <= lb)))) }
            else { (Some(la), None) }
        }
    };
    let Some(horizon) = horizon else { return Merged { pieces: Vec::new(), suffix } };

    // Each slot's source row and diff, its sum where a row is on both sides, and whether it is
    // kept: a slot is dropped when its two rows sum to zero, and the second slot of such a row is
    // empty.
    let slots_n = horizon + 1;
    let (mut tags, mut offs, mut diffs, mut keep) = (vec![0usize; slots_n], vec![0usize; slots_n], vec![0i64; slots_n], vec![true; slots_n]);
    {
        let (xa, xb) = (h.ints(da), h.ints(db));
        for (i, &s) in slots.a.iter().enumerate() {
            if s <= horizon { tags[s] = 0; offs[s] = i; diffs[s] = xa[i]; }
        }
        for (j, &s) in slots.b.iter().enumerate() {
            if s <= horizon { tags[s] = 1; offs[s] = j; diffs[s] = xb[j]; }
        }
        for g in tied.iter().filter(|g| g.a1 > g.a0 && g.b1 > g.b0) {
            let first = g.a0 + g.b0;
            if first > horizon { continue; }
            let sum = xa[g.a0].wrapping_add(xb[g.b0]);
            tags[first] = 0;
            offs[first] = g.a0;
            diffs[first] = sum;
            keep[first] = sum != 0;
            if first + 1 < slots_n { keep[first + 1] = false; }
        }
    }
    // The kept slots, in order: a compaction by the mask.
    let mut out = 0;
    for s in 0..slots_n {
        tags[out] = tags[s];
        offs[out] = offs[s];
        diffs[out] = diffs[s];
        out += keep[s] as usize;
    }
    tags.truncate(out);
    offs.truncate(out);
    diffs.truncate(out);

    let mut pieces = Vec::new();
    for s in (0..out).step_by(piece.max(1)) {
        let e = (s + piece).min(out);
        let rows = h.gather(&[a, b], &tags[s..e], &offs[s..e]);
        let d = h.leaf(ColData::i64(diffs[s..e].to_vec()));
        pieces.push((rows, d));
    }
    Merged { pieces, suffix }
}

/// Whether each row of `v` is strictly less than its next row, in corgi's order: one comparison
/// of all adjacent pairs.
fn increasing(h: &Heap, v: &V) -> bool {
    let n = h.rows(v);
    if n < 2 { return true; }
    let (lo, hi): (Vec<usize>, Vec<usize>) = (0..n - 1).map(|i| (i, i + 1)).unzip();
    h.signs(v.id(), v.id(), &lo, &hi).iter().all(|&s| s < 0)
}

/// Refine `groups` by the values `a` and `b`, field by field in corgi's order: rows the values
/// tell apart get their slots, and the groups still tied are returned, in order.
fn refine(h: &mut Heap, a: &V, b: &V, groups: Vec<Group>, slots: &mut Slots) -> Vec<Group> {
    if groups.is_empty() { return groups; }
    let (arity, leaf) = { let s = h.sh(a); (s.arity(), s.leaf()) };
    if let Some(k) = arity {
        // A product: its fields in order. A product of no fields (a unit) tells nothing apart.
        let mut groups = groups;
        for f in 0..k {
            if groups.is_empty() { break; }
            let (fa, fb) = (h.field_of(a, f), h.field_of(b, f));
            groups = refine(h, &fa, &fb, groups, slots);
            h.release(fa);
            h.release(fb);
        }
        return groups;
    }
    match leaf {
        Some(Kind::F64) => { let (x, y) = (h.floats(a), h.floats(b)); ranked(groups, |i| key(x[i]), |j| key(y[j]), slots) }
        Some(_) => { let (x, y) = (h.ints(a), h.ints(b)); ranked(groups, |i| x[i], |j| y[j], slots) }
        None => searched(h, a, b, groups, slots),
    }
}

/// Rank each group's rows against the other side's by a value each row has, `wa` and `wb`, in
/// one two-cursor pass: a row less than the other side's next row takes its slot, and the rows
/// equal on both sides form a group.
fn ranked<K: Ord + Copy>(groups: Vec<Group>, wa: impl Fn(usize) -> K, wb: impl Fn(usize) -> K, slots: &mut Slots) -> Vec<Group> {
    let mut out = Vec::new();
    for g in groups {
        let (mut i, mut j) = (g.a0, g.b0);
        while i < g.a1 && j < g.b1 {
            let (x, y) = (wa(i), wb(j));
            if x < y { slots.a[i] = i + j; i += 1; }
            else if y < x { slots.b[j] = i + j; j += 1; }
            else {
                let (mut i2, mut j2) = (i + 1, j + 1);
                while i2 < g.a1 && wa(i2) == x { i2 += 1; }
                while j2 < g.b1 && wb(j2) == x { j2 += 1; }
                out.push(Group { a0: i, a1: i2, b0: j, b1: j2 });
                i = i2;
                j = j2;
            }
        }
        for i in i..g.a1 { slots.a[i] = i + j; }
        let i = g.a1;
        for j in j..g.b1 { slots.b[j] = i + j; }
    }
    out
}

/// Rank each group's rows of `a` against its rows of `b` by corgi's comparison of row pairs: for
/// every row of `a`, the bounds of the rows of `b` equal to it, by binary search, all groups'
/// searches in one call a step. Then one pass a group places the rows, as [`ranked`] does.
fn searched(h: &Heap, a: &V, b: &V, groups: Vec<Group>, slots: &mut Slots) -> Vec<Group> {
    // The rows of `a` in the groups, each with its group's range of `b`.
    let (mut rows, mut lo, mut hi) = (Vec::new(), Vec::new(), Vec::new());
    for g in &groups {
        for i in g.a0..g.a1 { rows.push(i); lo.push(g.b0); hi.push(g.b1); }
    }
    // `below`: the first row of `b` not less than the row of `a`; `upto`: not at most it.
    let bound = |strict: bool| -> Vec<usize> {
        let (mut l, mut u) = (lo.clone(), hi.clone());
        let mut live: Vec<usize> = (0..rows.len()).filter(|&k| l[k] < u[k]).collect();
        while !live.is_empty() {
            let ia: Vec<usize> = live.iter().map(|&k| rows[k]).collect();
            let ib: Vec<usize> = live.iter().map(|&k| (l[k] + u[k]) / 2).collect();
            let signs = h.signs(a.id(), b.id(), &ia, &ib);
            for ((&k, &mid), &s) in live.iter().zip(&ib).zip(&signs) {
                // The row of `a` against `b`'s middle row: past it, or at or before it.
                if s > 0 || (!strict && s == 0) { l[k] = mid + 1; } else { u[k] = mid; }
            }
            live.retain(|&k| l[k] < u[k]);
        }
        l
    };
    let (below, upto) = (bound(true), bound(false));
    let mut out = Vec::new();
    let mut k = 0;
    for g in groups {
        let (mut i, mut j) = (g.a0, g.b0);
        while i < g.a1 {
            let (l, u) = (below[k], upto[k]);
            for j in j..l { slots.b[j] = i + j; }
            j = j.max(l);
            if u > l {
                let (mut i2, mut k2) = (i + 1, k + 1);
                while i2 < g.a1 && below[k2] == l && upto[k2] == u { i2 += 1; k2 += 1; }
                out.push(Group { a0: i, a1: i2, b0: l, b1: u });
                i = i2;
                k = k2;
                j = u;
            } else {
                slots.a[i] = i + j;
                i += 1;
                k += 1;
            }
        }
        for j in j..g.b1 { slots.b[j] = i + j; }
    }
    out
}
