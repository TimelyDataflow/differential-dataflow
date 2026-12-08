//! 10 = left, 01 = right, 11 = surviving match, 00 = cancelling match
//! (left bit printed first). Padding in the last word is outside the plan.
//!
//! The writer for inputs with rows on both sides, ported from the spike's handoff
//! `src/item_merge/fourth.rs`. Changes:
//! - The withheld suffix is not written: `write` retains no candidate at or past `Bits::body`, so
//!   the layout consumes the suffix's rows and places none of them, and lays out pieces of `piece`
//!   rows with no tail piece.
//! - `write` returns the pieces' tables, which the merge builds in the heap.
use super::{
    bits::{mask, Bits, Word},
    data::{Input, Table},
    survivors::{Layout, Piece},
};
pub(crate) struct Matches {
    pub(crate) sums: Vec<(usize, i64)>,
    pub(crate) kept: usize,
}
pub(crate) fn mark(bits: &mut Bits, da: &[i64], db: &[i64]) -> Matches {
    let (mut a, mut b, mut cancelled) = (0, 0, 0);
    let mut sums = vec![];
    for (k, w) in bits.words.iter_mut().enumerate() {
        let (l, r) = (w.l, w.r);
        let mut hits = l & r;
        while hits != 0 {
            let bit = hits.trailing_zeros() as usize;
            let lower = mask(bit);
            let sum = da[a + (l & lower).count_ones() as usize]
                .wrapping_add(db[b + (r & lower).count_ones() as usize]);
            if sum == 0 {
                w.l &= !(1 << bit);
                w.r &= !(1 << bit);
                cancelled += 1;
            } else {
                sums.push((k * 64 + bit - cancelled, sum));
            }
            hits &= hits - 1;
        }
        a += l.count_ones() as usize;
        b += r.count_ones() as usize;
    }
    assert_eq!((a, b), (da.len(), db.len()));
    Matches {
        sums,
        kept: bits.rows - cancelled,
    }
}
pub(crate) fn decode(_: usize, w: Word, valid: u64) -> (Word, u64) {
    let live = w.l | w.r;
    let dead = !live & valid;
    (
        Word {
            l: w.l | dead,
            r: w.r | dead,
        },
        live,
    )
}
pub(crate) fn diffs<const SKIP: bool>(
    input: &Input,
    piece: &Piece,
    sums: &[(usize, i64)],
    start: usize,
    next: &mut usize,
) -> Vec<i64> {
    let mut ds = piece.column::<_, SKIP>(&input.da, &input.db);
    let end = start + ds.len();
    while let Some(&(pos, sum)) = sums.get(*next) {
        if pos >= end {
            break;
        }
        ds[pos - start] = sum;
        *next += 1;
    }
    ds
}
/// The merged rows of `input` that `bits` (marked by [`mark`] into `m`) describes, before the
/// withheld suffix, in pieces of at most `piece` rows.
pub(crate) fn write<'a, const SKIP: bool>(input: &Input<'a>, bits: &Bits, m: &Matches, piece: usize) -> Vec<Table<'a>> {
    // The suffix's candidates come last, and none of them is a match: the rows kept before it.
    let body = bits.body;
    let kept = m.kept - (bits.rows - body);
    let plan = Layout::new(
        bits,
        kept,
        piece,
        |k, w, valid| {
            let (src, live) = decode(k, w, valid);
            (src, live & mask(body.saturating_sub(k * 64).min(64)))
        },
        input.da.len(),
        input.db.len(),
    );
    let (mut start, mut next) = (0, 0);
    let out = plan.write::<SKIP>(input, |_, piece| {
        let ds = diffs::<SKIP>(input, piece, &m.sums, start, &mut next);
        start += ds.len();
        ds
    });
    assert_eq!((start, next), (kept, m.sums.len()));
    out
}

#[cfg(test)]
mod tests {
    use corgi::flat::bridge::{to_corgi, view};
    use corgi::flat::heap::Heap;
    use corgi::Value;

    #[test]
    fn trailing_cancellations_can_overwrite_the_spare_slot() {
        fn rows(keys: Vec<i64>) -> Value {
            let n = keys.len();
            Value::Prod(vec![Value::i64(keys), Value::Unit(n), Value::Unit(n)])
        }
        let (a, b) = (rows(vec![0, 2, 4, 5, 6]), rows(vec![1, 2, 3, 5, 6]));
        let (da, db) = (Value::i64(vec![10, 3, 11, -9, i64::MIN]), Value::i64(vec![20, 4, 12, 9, i64::MIN]));
        let mut h = Heap::new();
        let (ra, rb, va, vb) = (view(&mut h, &a), view(&mut h, &b), view(&mut h, &da), view(&mut h, &db));
        let out = super::super::merge(&mut h, &ra, &rb, &va, &vb, 1 << 20);
        let [(body, diffs)] = out.pieces.as_slice() else {
            panic!("expected one body chunk")
        };
        let Value::Prod(fields) = to_corgi(&mut h, body) else {
            unreachable!()
        };
        assert_eq!(fields[0].as_i64("key").unwrap().as_ref(), [0, 1, 2, 3, 4]);
        assert_eq!(to_corgi(&mut h, diffs).as_i64("diff").unwrap().as_ref(), [10, 20, 7, 12, 11]);
        assert!(out.suffix.is_none());
    }
}
