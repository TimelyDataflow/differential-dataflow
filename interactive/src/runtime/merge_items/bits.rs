//! Candidate positions in merged order. Initially the two planes encode source presence.
//! The fourth-code encoder changes a cancelling match to 00 before matched output.
//!
//! The bit plan, its column copies, and the writer for inputs with no row on both sides, ported
//! from the spike's handoff `src/item_merge/bits.rs`; the writer for the other inputs is
//! [`fourth`](super::fourth), over [`survivors`](super::survivors). Changes:
//! - The withheld suffix is not written: `Bits` keeps the candidate positions before it (`body`)
//!   and the rows of each side they consume (`used`), and `disjoint` writes through `body` only,
//!   where the spike wrote the suffix as a final chunk.
//! - `encode` takes the two sides' row counts and the suffix in place of the view.
//! - `disjoint` cuts pieces of `piece` rows, not the spike's fixed `TARGET`, and copies every field
//!   kind of [`data`](super::data), the gathered fields' sources (`ids`) among them.
use super::data::{each, Buffer, Field, Input, Table};
use super::levels::{Runs, BOTH, LEFT, RIGHT};

#[derive(Clone, Copy, Default)]
pub struct Word {
    pub l: u64,
    pub r: u64,
}
impl Word {
    fn uniform(k: u8) -> Self {
        Self {
            l: 0u64.wrapping_sub((k != RIGHT) as u64),
            r: 0u64.wrapping_sub((k != LEFT) as u64),
        }
    }
    fn low(self, n: usize) -> Self {
        let m = mask(n);
        Self {
            l: self.l & m,
            r: self.r & m,
        }
    }
    fn shifted(self, n: usize) -> Self {
        Self {
            l: self.l >> n,
            r: self.r >> n,
        }
    }
    fn kind_mask(self, k: u8) -> u64 {
        match k {
            LEFT => self.l & !self.r,
            RIGHT => self.r & !self.l,
            BOTH => self.l & self.r,
            _ => unreachable!(),
        }
    }
}
#[inline]
pub(crate) fn mask(n: usize) -> u64 {
    if n == 0 {
        0
    } else {
        u64::MAX >> (64 - n)
    }
}
pub struct Bits {
    pub words: Vec<Word>,
    pub rows: usize,
    pub(crate) na: usize,
    pub(crate) nb: usize,
    /// The candidate positions before the withheld suffix.
    pub(crate) body: usize,
    /// The rows of each side the positions before the suffix consume.
    pub(crate) used: (usize, usize),
}
struct Builder {
    words: Vec<Word>,
    pending: Word,
    used: usize,
}
impl Builder {
    fn append(&mut self, w: Word, n: usize) {
        if n == 0 {
            return;
        }
        let w = w.low(n);
        self.pending.l |= w.l << self.used;
        self.pending.r |= w.r << self.used;
        let room = 64 - self.used;
        if n < room {
            self.used += n;
            return;
        }
        self.words.push(self.pending);
        self.used = n - room;
        self.pending = if self.used == 0 {
            Word::default()
        } else {
            w.shifted(room)
        };
    }
    fn run(&mut self, k: u8, mut n: usize) {
        let w = Word::uniform(k);
        if self.used != 0 {
            let first = n.min(64 - self.used);
            self.append(w, first);
            n -= first
        }
        self.words.resize(self.words.len() + n / 64, w);
        self.append(w, n % 64);
    }
    fn tags(&mut self, tags: &[u8]) {
        let mut rows = tags.chunks_exact(64);
        for block in &mut rows {
            let w = pack64(block);
            if self.used == 0 {
                self.words.push(w)
            } else {
                self.append(w, 64)
            }
        }
        let end = rows.remainder();
        if !end.is_empty() {
            let mut tail = [0u8; 64];
            tail[..end.len()].copy_from_slice(end);
            self.append(pack64(&tail), end.len())
        }
    }
}
#[inline]
fn pack64(tags: &[u8]) -> Word {
    // Gather the low bit of each byte into a byte in the same row order.
    const LOW: u64 = 0x0101010101010101;
    const PACK: u64 = 0x0102040810204080;
    let mut r = 0;
    let mut both = 0;
    for (i, eight) in tags.chunks_exact(8).enumerate() {
        let x = u64::from_le_bytes(eight.try_into().unwrap());
        r |= (((x & LOW).wrapping_mul(PACK)) >> 56) << (8 * i);
        both |= ((((x >> 1) & LOW).wrapping_mul(PACK)) >> 56) << (8 * i);
    }
    Word { l: !r | both, r }
}
/// The bits of the finished items `r` over sides of `na` and `nb` rows, whose withheld suffix
/// is `tail` (see `Runs::suffix`).
pub fn encode(r: &Runs, na: usize, nb: usize, tail: Option<(u8, usize, usize)>) -> Bits {
    let rows = r.len.iter().map(|&n| n as usize).sum::<usize>();
    let mut b = Builder {
        words: Vec::with_capacity(rows.div_ceil(64)),
        pending: Word::default(),
        used: 0,
    };
    let mut scratch = [0u8; 64 * 32 + 8];
    for (tags, lens) in r.kind.chunks(64).zip(r.len.chunks(64)) {
        if lens.iter().all(|&n| n == 1) {
            b.tags(tags)
        } else if lens.iter().all(|&n| n <= 32) {
            let mut n = 0;
            for (&tag, &len) in tags.iter().zip(lens) {
                let len = len as usize;
                scratch[n..n + 8].copy_from_slice(&[tag; 8]);
                if len > 8 {
                    scratch[n + 8..n + len].fill(tag)
                }
                n += len;
            }
            b.tags(&scratch[..n])
        } else {
            for (&tag, &n) in tags.iter().zip(lens) {
                b.run(tag, n as usize)
            }
        }
    }
    if b.used != 0 {
        b.words.push(b.pending)
    }
    assert_eq!(b.words.len(), rows.div_ceil(64));
    let (body, used) = match tail {
        Some((LEFT, _, n)) => (rows - n, (na - n, nb)),
        Some((_, _, n)) => (rows - n, (na, nb - n)),
        None => (rows, (na, nb)),
    };
    Bits {
        words: b.words,
        rows,
        na,
        nb,
        body,
        used,
    }
}

// The pointer selection precedes the load. An exhausted side can contribute its
// one-past pointer, and the presence bit ensures it is never dereferenced.
#[inline(never)]
pub(crate) fn mixed<T: Copy>(out: &mut Vec<T>, a: &[T], b: &[T], i: usize, j: usize, mut w: Word, n: usize) {
    assert!(a.len() - i >= w.l.count_ones() as usize && b.len() - j >= w.r.count_ones() as usize);
    assert_eq!(w.l | w.r, mask(n));
    let (mut x, mut y) = (a[i..].as_ptr(), b[j..].as_ptr());
    out.extend((0..n).map(|_| unsafe {
        let lp = (w.l & 1) as usize;
        let rp = (w.r & 1) as usize;
        let src = if lp != 0 { x } else { y };
        x = x.add(lp);
        y = y.add(rp);
        w = w.shifted(1);
        *src
    }))
}

pub(crate) fn column_range<T: Copy>(
    a: &[T],
    b: &[T],
    bits: &Bits,
    range: std::ops::Range<usize>,
    cursors: &mut (usize, usize),
) -> Vec<T> {
    assert_eq!((a.len(), b.len()), (bits.na, bits.nb));
    let mut out = Vec::with_capacity(range.len());
    let end = range.end;
    let (mut i, mut j) = *cursors;
    let mut pos = range.start;
    while pos < end {
        let off = pos % 64;
        let n = (64 - off).min(end - pos);
        let w = bits.words[pos / 64].shifted(off).low(n);
        let valid = mask(n);
        let kind = if w.l == valid && w.r == 0 {
            LEFT
        } else if w.r == valid && w.l == 0 {
            RIGHT
        } else if w.l == valid && w.r == valid {
            BOTH
        } else {
            mixed(&mut out, a, b, i, j, w, n);
            i += w.l.count_ones() as usize;
            j += w.r.count_ones() as usize;
            pos += n;
            continue;
        };
        let begin = pos;
        pos += n;
        while pos < end {
            let available = (end - pos).min(64);
            let prefix =
                (bits.words[pos / 64].kind_mask(kind).trailing_ones() as usize).min(available);
            pos += prefix;
            if prefix < available {
                break;
            }
        }
        let take = pos - begin;
        if kind == RIGHT {
            out.extend_from_slice(&b[j..j + take])
        } else {
            out.extend_from_slice(&a[i..i + take])
        }
        if kind != RIGHT {
            i += take
        }
        if kind != LEFT {
            j += take
        }
    }
    *cursors = (i, j);
    out
}

/// With no matches there are no diff edits or cancelled rows. Write straight
/// into final pieces; carry row cursors across arbitrary word/chunk boundaries.
pub(crate) fn disjoint<'a>(input: &Input<'a>, bits: &Bits, piece: usize) -> Vec<Table<'a>> {
    let body_rows = bits.body;
    let pieces: Vec<_> = (0..body_rows)
        .step_by(piece)
        .map(|i| i..i.saturating_add(piece).min(body_rows))
        .collect();
    let mut tables: Vec<_> = pieces
        .iter()
        .map(|_| Table {
            cols: Vec::with_capacity(input.cols.len()),
            ids: None,
            diffs: vec![],
        })
        .collect();
    for f in &input.cols {
        let mut at = (0, 0);
        for (part, table) in pieces.iter().zip(&mut tables) {
            let col = each!(f, |a, b| column_range(a, b, bits, part.clone(), &mut at));
            table.cols.push(col)
        }
        assert!(matches!(f, Field::Gather) || at == bits.used);
    }
    if let Some((a, b)) = &input.ids {
        let mut at = (0, 0);
        for (part, table) in pieces.iter().zip(&mut tables) {
            table.ids = Some(column_range(a, b, bits, part.clone(), &mut at));
        }
        assert_eq!(at, bits.used);
    }
    let mut at = (0, 0);
    for (part, table) in pieces.iter().zip(&mut tables) {
        table.diffs = column_range(&input.da, &input.db, bits, part.clone(), &mut at);
    }
    assert_eq!(at, bits.used);
    tables
}
