//! Merge two sorted, consolidated columns of rows by item descent: a batch function over corgi's
//! flat `Heap`, with no DDIR types, shaped as a corgi word could be. `CorgiChunk::merge` calls it.
//! It replaced [`merge_positions`](super::merge_positions) there, whose arguments and result have
//! the same form, and which the tests keep as a cross-check.
//!
//! # Contract
//!
//! The inputs are two values `a` and `b` whose rows are sorted by corgi's structural order, and
//! their diffs, integer leaves. Each side must be consolidated: no row of `a` equal to another row
//! of `a`, nor of `b`. The outputs are the merged rows and diffs, as values in the heap, in pieces
//! of at most `piece` rows, in order; a row both sides hold appears once, from `a`, with the sum of
//! its two diffs (wrapping), and a sum of zero drops the row. The survivor's suffix, the rows of
//! one side beyond the other side's last row, is not merged: the result gives its side and first
//! row, so that the caller can push it back.
//!
//! Two checks enforce that each side is sorted and consolidated, and each panics when it fails:
//! - In every build, where the descent sees it: a group of rows tied at the last field with more
//!   than one row on a side is input that is not consolidated. Equal rows on one side that no row
//!   of the other side matches pass this check.
//! - In debug builds only, in full: each side's rows are compared with their next row, one corgi
//!   comparison of adjacent pairs a side (`Heap::signs`), and each must be strictly less, which
//!   also catches a row repeated on one side alone, and rows out of order.
//!
//! # How
//!
//! The descent ([`levels`]) refines a list of items, one field at a time in the order corgi
//! compares rows: a run of rows of `a` alone, a run of `b` alone, a group of rows tied on every
//! field so far (its rows on each side), and at the last field a run of rows both sides hold. Each
//! tied group is split by a two-cursor pass with galloping over the field's values; a field that
//! cannot split any group is skipped whole. The fields ([`view`]) are a product's leaves in order;
//! integers compare as integers at either width, floats by corgi's order key, and a list of leaves
//! as a slice, a proper prefix first. A sum, or a list of anything else, is one field whose rows
//! compare by a scalar walk of corgi's order over columns already in hand: a sum by its tag, then
//! by its row in the tag's lane; a list by element position, a row that ends first being less.
//! Nothing is sorted, and nothing is searched a row at a time.
//!
//! The writer packs the items into two presence bits per output position ([`bits`]: one per side,
//! both at a row both sides hold) and copies each column a word of positions at a time: a word of
//! one kind extends to a block copy, and a mixed word selects its source row by row. With no row on
//! both sides it writes the pieces directly from the bits (`bits::disjoint`). Otherwise
//! ([`fourth`]) it first sums the diffs of the rows both sides hold, and turns each match whose sum
//! is zero into a fourth code (neither bit set); the layout ([`survivors`]) then places each
//! surviving row in its piece, and each column is copied once, straight into its piece: a mixed
//! word stores every candidate and advances the destination only at a survivor, and the diffs of
//! the matches that survive are patched in. Leaves and lists of leaves are copied directly
//! ([`data`]); a sum, or a list of anything else, is gathered by corgi from the source row each
//! output row comes from, which the writer copies as a column of its own.
//!
//! # Origin
//!
//! Ported from the rank-merge spike on mini-00
//! (`~/Projects/corgi-survey-investigation/survey-probe/rank-merge`, read, not modified):
//! `src/item_merge/levels.rs` is [`levels`], `src/item_merge/view.rs` is [`view`],
//! `src/item_merge/bits.rs` is [`bits`], `src/item_merge/fourth.rs` is [`fourth`],
//! `src/item_merge/survivors.rs` is [`survivors`], and `src/item_merge/data.rs` is [`data`];
//! [`nodes`] is new. Each file lists what changed from the spike. The spike's range writer
//! (`src/smaller/run_form/writer.rs`) is not ported: its corgi agent chose the bits writer
//! (`WRITER_CHOICE.md` there).

use std::time::{Duration, Instant};

use corgi::flat::heap::{Heap, V};

pub mod bits;
pub mod data;
pub mod fourth;
pub mod levels;
pub mod nodes;
pub mod survivors;
pub mod view;

/// The message of the panic on input that is not consolidated.
pub(crate) const NOT_CONSOLIDATED: &str = "merge_items::merge: input not consolidated";
/// The message of the debug-only panic on input that is not sorted and consolidated.
pub(crate) const NOT_INCREASING: &str = "merge_items::merge: an input is not sorted and consolidated";

/// The result of [`merge`].
pub struct Merged {
    /// The merged rows and their diffs, in pieces of at most `piece` rows, in order.
    pub pieces: Vec<(V, V)>,
    /// The withheld suffix: its side (0 for `a`, 1 for `b`) and its first row. Every row of that
    /// side from there on is beyond the other side's last row, and is not in `pieces`.
    pub suffix: Option<(usize, usize)>,
}

/// The time of a merge's phases: the descent (taking the inputs apart, the views and the
/// items), the conversion of the items into the writer's bits (and, with rows on both sides, the
/// matches' sums and the fourth code), and the write (the layout, the copies into the pieces, and
/// the output values in the heap).
#[derive(Clone, Copy, Debug, Default)]
pub struct Phases {
    pub descent: Duration,
    pub conversion: Duration,
    pub write: Duration,
}

/// Merge `a` and `b`, with diffs `da` and `db`, into pieces of at most `piece` rows. See the
/// module documentation.
pub fn merge(h: &mut Heap, a: &V, b: &V, da: &V, db: &V, piece: usize) -> Merged {
    merge_timed(h, a, b, da, db, piece, &mut Phases::default())
}

/// [`merge`], recording the time of each phase in `phases`.
pub fn merge_timed(h: &mut Heap, a: &V, b: &V, da: &V, db: &V, piece: usize, phases: &mut Phases) -> Merged {
    let piece = piece.max(1);
    let start = Instant::now();
    // The descent and the writers read columns as plain slices: no route may remain.
    h.flat_all(a);
    h.flat_all(b);
    let (na, nb) = (h.rows(a), h.rows(b));
    assert_eq!((h.rows(da), h.rows(db)), (na, nb), "merge_items::merge: diffs and rows differ in length");
    debug_assert!(increasing(h, a) && increasing(h, b), "{NOT_INCREASING}");
    let (ta, tb) = (nodes::take(h, a), nodes::take(h, b));
    let runs = levels::survey(&view::View::new(h, &ta, &tb, na, nb));
    let tail = runs.suffix(na, nb);
    phases.descent = start.elapsed();

    let start = Instant::now();
    let built: Vec<data::Built> = {
        let (xa, xb) = (h.ints(da), h.ints(db));
        let mut plan = bits::encode(&runs, na, nb, tail);
        drop(runs);
        let disjoint = plan.rows == na + nb;
        let matches = (!disjoint).then(|| fourth::mark(&mut plan, &xa, &xb));
        phases.conversion = start.elapsed();
        let start = Instant::now();
        let input = data::Input::new(h, &ta, &tb, xa, xb);
        let tables = match &matches {
            None => bits::disjoint(&input, &plan, piece),
            Some(m) => fourth::write::<false>(&input, &plan, m, piece),
        };
        let built = tables.into_iter().map(data::Table::built).collect();
        phases.write = start.elapsed();
        built
    };
    let start = Instant::now();
    let pieces = built.into_iter().map(|t| t.place(h, &ta, &tb)).collect();
    nodes::release(h, ta);
    nodes::release(h, tb);
    phases.write += start.elapsed();
    Merged { pieces, suffix: tail.map(|(side, row, _)| (side as usize, row)) }
}

/// Whether each row of `v` is strictly less than its next row, in corgi's order: one comparison
/// of all adjacent pairs.
fn increasing(h: &Heap, v: &V) -> bool {
    let n = h.rows(v);
    if n < 2 { return true; }
    let (lo, hi): (Vec<usize>, Vec<usize>) = (0..n - 1).map(|i| (i, i + 1)).unzip();
    h.signs(v.id(), v.id(), &lo, &hi).iter().all(|&s| s < 0)
}
