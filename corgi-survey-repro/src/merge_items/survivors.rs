//! Place surviving rows directly in their final chunk. Inputs to the layout
//! specify source consumption and a separate mask of candidates to retain.
//!
//! The layout of surviving rows in their pieces, and the copy of a column into a piece, ported
//! from the spike's handoff `src/item_merge/survivors.rs`; [`fourth`](super::fourth) drives them.
//! Changes:
//! - The pieces hold `piece` rows, not the spike's fixed `TARGET`, and there is no tail piece:
//!   the withheld suffix is not written (see `fourth::write`).
//! - `Piece::payload` copies every field kind of [`data`](super::data), and `Layout::write` copies
//!   the gathered fields' sources (`ids`) as one more column, and returns the pieces' tables,
//!   which the merge builds in the heap.
//! - The handoff's `write`, which `fourth::write` replaced there, is not ported.
use super::bits::{self, mask, Bits, Word};
use super::data::{each, Buffer, Field, Input, Table};

#[derive(Clone, Copy)]
enum Op {
    Range {
        right: bool,
        start: usize,
        len: usize,
    },
    Word {
        a: usize,
        b: usize,
        sources: Word,
        keep: u64,
        n: usize,
    },
}
pub(crate) struct Piece {
    pub(crate) rows: usize,
    ops: Vec<Op>,
}
impl Piece {
    fn append(&mut self, a: usize, b: usize, sources: Word, keep: u64, n: usize) {
        if keep == 0 {
            return;
        }
        let valid = mask(n);
        let right = sources.l == 0;
        if keep == valid && (sources.l == valid || right) {
            // Payload and unpatched diffs take the left source on a match.
            let start = if right { b } else { a };
            if let Some(Op::Range {
                right: r,
                start: s,
                len,
            }) = self.ops.last_mut()
            {
                if *r == right && *s + *len == start {
                    *len += n;
                    return;
                }
            }
            self.ops.push(Op::Range {
                right,
                start,
                len: n,
            });
        } else {
            self.ops.push(Op::Word {
                a,
                b,
                sources,
                keep,
                n,
            });
        }
    }
    pub(crate) fn payload<'a, const SKIP: bool>(&self, input: &Input<'a>) -> Vec<Buffer<'a>> {
        input
            .cols
            .iter()
            .map(|f| each!(f, |a, b| self.column::<_, SKIP>(a, b)))
            .collect()
    }
    pub(crate) fn column<T: Copy, const SKIP: bool>(&self, left: &[T], right: &[T]) -> Vec<T> {
        let mut out = Vec::with_capacity(self.rows + 1);
        for &op in &self.ops {
            match op {
                Op::Range {
                    right: r,
                    start,
                    len,
                } => {
                    let src = if r { right } else { left };
                    out.extend_from_slice(&src[start..start + len]);
                }
                Op::Word {
                    a,
                    b,
                    sources,
                    keep,
                    n,
                } if keep == mask(n) => bits::mixed(&mut out, left, right, a, b, sources, n),
                Op::Word {
                    a,
                    b,
                    sources,
                    keep,
                    n,
                } => {
                    filtered_word::<T, SKIP>(&mut out, &left[a..], &right[b..], sources, keep, n);
                }
            }
        }
        assert_eq!(out.len(), self.rows);
        out
    }
}

// The direct writer advances the destination only at a survivor. A cancelled
// candidate may overwrite the next free slot (the allocation has one spare).
// SKIP is only true in the comparison with the older conditional writer.
fn filtered_word<T: Copy, const SKIP: bool>(
    out: &mut Vec<T>,
    a: &[T],
    b: &[T],
    sources: Word,
    mut keep: u64,
    n: usize,
) {
    let (mut l, mut r) = (sources.l, sources.r);
    assert_eq!(l | r, mask(n));
    assert_eq!(keep & !mask(n), 0);
    assert!(a.len() >= l.count_ones() as usize && b.len() >= r.count_ones() as usize);
    let start = out.len();
    let end = start + keep.count_ones() as usize;
    assert!(end < out.capacity());
    // The active source points into its slice; the other can be one-past.
    // Every retained slot is initialized before exposing the new length.
    unsafe {
        let (mut x, mut y) = (a.as_ptr(), b.as_ptr());
        let mut dst = out.as_mut_ptr().add(start);
        for _ in 0..n {
            if !SKIP || keep & 1 != 0 {
                let src = if l & 1 != 0 { x } else { y };
                dst.write(*src);
            }
            dst = dst.add((keep & 1) as usize);
            x = x.add((l & 1) as usize);
            y = y.add((r & 1) as usize);
            keep >>= 1;
            l >>= 1;
            r >>= 1;
        }
        out.set_len(end);
    }
}

pub(crate) struct Layout {
    pub(crate) pieces: Vec<Piece>,
}
impl Layout {
    pub(crate) fn new(
        bits: &Bits,
        kept: usize,
        piece: usize,
        decode: impl FnMut(usize, Word, u64) -> (Word, u64),
        na: usize,
        nb: usize,
    ) -> Self {
        let sizes = (0..kept).step_by(piece).map(|i| (kept - i).min(piece));
        Self::with_sizes(bits, sizes, decode, na, nb)
    }
    pub(crate) fn with_sizes(
        bits: &Bits,
        sizes: impl IntoIterator<Item = usize>,
        mut decode: impl FnMut(usize, Word, u64) -> (Word, u64),
        na: usize,
        nb: usize,
    ) -> Self {
        let mut pieces: Vec<_> = sizes
            .into_iter()
            .map(|rows| Piece { rows, ops: vec![] })
            .collect();
        let (mut a, mut b, mut piece, mut filled) = (0, 0, 0, 0);
        for (k, &word) in bits.words.iter().enumerate() {
            let mut n = (bits.rows - k * 64).min(64);
            let (mut src, mut keep) = decode(k, word, mask(n));
            assert_eq!(src.l | src.r, mask(n));
            assert_eq!(keep & !mask(n), 0);
            loop {
                if keep == 0 {
                    a += src.l.count_ones() as usize;
                    b += src.r.count_ones() as usize;
                    break;
                }
                let room = pieces[piece].rows - filled;
                let take = if keep.count_ones() as usize > room {
                    let mut x = keep;
                    for _ in 1..room {
                        x &= x - 1
                    }
                    x.trailing_zeros() as usize + 1
                } else {
                    n
                };
                let valid = mask(take);
                let part = Word {
                    l: src.l & valid,
                    r: src.r & valid,
                };
                let live = keep & valid;
                pieces[piece].append(a, b, part, live, take);
                filled += live.count_ones() as usize;
                a += part.l.count_ones() as usize;
                b += part.r.count_ones() as usize;
                if filled == pieces[piece].rows {
                    piece += 1;
                    filled = 0
                }
                if take == n {
                    break;
                }
                src.l >>= take;
                src.r >>= take;
                keep >>= take;
                n -= take;
            }
        }
        assert_eq!((a, b, piece), (na, nb, pieces.len()));
        Self { pieces }
    }
    pub(crate) fn write<'a, const SKIP: bool>(
        &self,
        input: &Input<'a>,
        mut diffs: impl FnMut(usize, &Piece) -> Vec<i64>,
    ) -> Vec<Table<'a>> {
        let mut body = Vec::with_capacity(self.pieces.len());
        for (i, p) in self.pieces.iter().enumerate() {
            let cols = p.payload::<SKIP>(input);
            let ids = input.ids.as_ref().map(|(a, b)| p.column::<_, SKIP>(a, b));
            let ds = diffs(i, p);
            assert_eq!(ds.len(), p.rows);
            body.push(Table { cols, ids, diffs: ds });
        }
        body
    }
}

#[cfg(test)]
mod tests {
    use corgi::flat::bridge::{to_corgi, view};
    use corgi::flat::heap::Heap;
    use corgi::Value;

    #[test]
    fn cancelled_words_before_partial_word_and_suffix() {
        fn rows(n: usize) -> Value {
            Value::Prod(vec![
                Value::i64((0..n as i64).collect()),
                Value::Unit(n),
                Value::Unit(n),
            ])
        }
        // Two wholly cancelled words followed by a surviving match, a
        // cancellation and a right-only suffix, all in the same final word.
        let a = rows(130);
        let b = rows(132);
        let da = Value::i64(vec![1; 130]);
        let mut right_diffs = vec![-1; 132];
        right_diffs[128] = 3;
        let db = Value::i64(right_diffs);
        let mut h = Heap::new();
        let (ra, rb, va, vb) = (view(&mut h, &a), view(&mut h, &b), view(&mut h, &da), view(&mut h, &db));
        let out = super::super::merge(&mut h, &ra, &rb, &va, &vb, 1 << 20);
        let [(body, ds)] = out.pieces.as_slice() else {
            panic!("expected one body chunk")
        };
        let Value::Prod(fields) = to_corgi(&mut h, body) else {
            unreachable!()
        };
        assert_eq!(fields[0].as_i64("key").unwrap().as_ref(), [128]);
        assert_eq!(to_corgi(&mut h, ds).as_i64("diff").unwrap().as_ref(), [4]);
        // The suffix is withheld, not written: its side and first row.
        assert_eq!(out.suffix, Some((1, 130)));
    }
}
