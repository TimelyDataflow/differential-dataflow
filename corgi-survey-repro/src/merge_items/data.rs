//! Prepare primitive and list-slice views once per call. Keep the original
//! product and unit structure as the schema for final CORGI chunks.
//!
//! The writer's columns, and the output in the heap. Ported from the spike's
//! `src/item_merge/data.rs`. Changes:
//! - The values are heap nodes ([`Node`]), of any shape corgi holds, not `(key, val, time)` rows.
//! - Floats are copied as the heap holds them, `f64`s, where the spike copied the order keys
//!   corgi's reference values store; a list of floats is copied as slices too.
//! - An integer column of two widths, or affine, is widened or written out once (the spike's
//!   `Int` did the same for widths).
//! - New: a sum, a list of anything but a leaf, and a list of leaves of two storages, are
//!   gathered by corgi (`Heap::gather`) from the source row each output row comes from. The writer
//!   copies those sources as one column of its own (`ids`: row times two, plus the side), which
//!   the zero sums compact and the pieces cut as they do every column.
//! - The output is built in the heap (`Built::place`) rather than as corgi reference values, and
//!   the withheld suffix is not written: the merge reports only its side and first row. The
//!   spike's `finish_chunks` and splits are gone with the handoff's writers, which write each
//!   piece directly.
use super::nodes::{self, Node};
use corgi::flat::col::{ColData, ColRef};
use corgi::flat::heap::{BoundsIn, Ends, Heap, V};
use std::borrow::Cow;

pub enum Field<'a> {
    Int(Cow<'a, [i64]>, Cow<'a, [i64]>),
    Byte(&'a [u8], &'a [u8]),
    Float(&'a [f64], &'a [f64]),
    Bytes(Vec<&'a [u8]>, Vec<&'a [u8]>),
    Ints(Vec<&'a [i64]>, Vec<&'a [i64]>),
    Floats(Vec<&'a [f64]>, Vec<&'a [f64]>),
    /// Gathered by corgi from the rows the `ids` column names.
    Gather,
}
pub enum Buffer<'a> {
    Int(Vec<i64>),
    Byte(Vec<u8>),
    Float(Vec<f64>),
    Bytes(Vec<&'a [u8]>),
    Ints(Vec<&'a [i64]>),
    Floats(Vec<&'a [f64]>),
    Gather,
}
fn lists<'a, T>(ends: Ends, xs: &'a [T]) -> Vec<&'a [T]> {
    match ends {
        Ends::Col(ends) => {
            let mut lo = 0;
            ends.iter()
                .map(|&hi| {
                    let hi = hi as usize;
                    let out = &xs[lo..hi];
                    lo = hi;
                    out
                })
                .collect()
        }
        e => match e.width() {
            Some(w) if w != 0 => xs[..w * e.rows()].chunks_exact(w).collect(),
            Some(_) => vec![&xs[..0]; e.rows()],
            None => (0..e.rows()).map(|r| &xs[e.start(r)..e.end(r)]).collect(),
        },
    }
}
fn widen(c: ColRef) -> Cow<[i64]> {
    match c {
        ColRef::I64(s) => Cow::Borrowed(s),
        ColRef::U8(s) => Cow::Owned(s.iter().map(|&x| x as i64).collect()),
        ColRef::Affine(f) => Cow::Owned(f.to_vec()),
        ColRef::F64(_) => panic!("merge_items: integers on one side, floats on the other"),
    }
}
fn fields<'a>(h: &'a Heap, a: &Node, b: &Node, out: &mut Vec<Field<'a>>) {
    match (a, b) {
        (Node::Prod(x), Node::Prod(y)) => {
            assert_eq!(x.len(), y.len());
            for (l, r) in x.iter().zip(y) {
                fields(h, l, r, out)
            }
        }
        (Node::Unit, Node::Unit) => {}
        (Node::List(x, l), Node::List(y, r)) => {
            out.push(match (&**l, &**r) {
                (Node::Leaf(l), Node::Leaf(r)) => {
                    let (x, y) = (h.ends(x.id()), h.ends(y.id()));
                    match (nodes::col(h, l), nodes::col(h, r)) {
                        (ColRef::I64(i), ColRef::I64(j)) => Field::Ints(lists(x, i), lists(y, j)),
                        (ColRef::U8(i), ColRef::U8(j)) => Field::Bytes(lists(x, i), lists(y, j)),
                        (ColRef::F64(i), ColRef::F64(j)) => Field::Floats(lists(x, i), lists(y, j)),
                        _ => Field::Gather,
                    }
                }
                _ => Field::Gather,
            })
        }
        (Node::Leaf(a), Node::Leaf(b)) => out.push(match (nodes::col(h, a), nodes::col(h, b)) {
            (ColRef::U8(i), ColRef::U8(j)) => Field::Byte(i, j),
            (ColRef::F64(i), ColRef::F64(j)) => Field::Float(i, j),
            (i, j) => Field::Int(widen(i), widen(j)),
        }),
        (Node::Sum(..), Node::Sum(..)) => out.push(Field::Gather),
        _ => panic!("merge_items: the two sides have different shapes"),
    }
}
pub struct Input<'a> {
    pub cols: Vec<Field<'a>>,
    /// Each row's source, row times two plus the side, on each side: present when a field is
    /// gathered.
    pub ids: Option<(Vec<u32>, Vec<u32>)>,
    pub da: Cow<'a, [i64]>,
    pub db: Cow<'a, [i64]>,
}
impl<'a> Input<'a> {
    pub fn new(h: &'a Heap, a: &Node, b: &Node, da: Cow<'a, [i64]>, db: Cow<'a, [i64]>) -> Self {
        let mut cols = vec![];
        fields(h, a, b, &mut cols);
        let ids = cols.iter().any(|f| matches!(f, Field::Gather)).then(|| {
            assert!(da.len().max(db.len()) <= 1 << 31, "merge_items::merge: a side of more than 2^31 rows with a gathered field");
            ((0..da.len() as u32).map(|i| i << 1).collect(), (0..db.len() as u32).map(|j| j << 1 | 1).collect())
        });
        Self { cols, ids, da, db }
    }
}

impl<'a> Buffer<'a> {
    fn value(self) -> Col {
        fn list<T: Copy>(v: Vec<&[T]>, make: impl FnOnce(Vec<T>) -> ColData) -> Col {
            let mut ends = Vec::with_capacity(v.len());
            let mut n = 0;
            for x in &v {
                n += x.len();
                ends.push(n as i64);
            }
            let mut xs = Vec::with_capacity(n);
            for x in v {
                xs.extend_from_slice(x)
            }
            Col::List(ends, make(xs))
        }
        match self {
            Self::Int(v) => Col::Leaf(ColData::i64(v)),
            Self::Byte(v) => Col::Leaf(ColData::u8(v)),
            Self::Float(v) => Col::Leaf(ColData::f64(v)),
            Self::Bytes(v) => list(v, ColData::u8),
            Self::Ints(v) => list(v, ColData::i64),
            Self::Floats(v) => list(v, ColData::f64),
            Self::Gather => Col::Gather,
        }
    }
}

pub struct Table<'a> {
    pub cols: Vec<Buffer<'a>>,
    pub ids: Option<Vec<u32>>,
    pub diffs: Vec<i64>,
}
impl<'a> Table<'a> {
    /// The table's columns, owned, so that the heap can take them.
    pub fn built(self) -> Built {
        Built {
            cols: self.cols.into_iter().map(Buffer::value).collect(),
            ids: self.ids.map(|ids| ids.into_iter().map(|x| ((x & 1) as usize, (x >> 1) as usize)).unzip()),
            diffs: self.diffs,
        }
    }
}

/// An output column, owned.
pub enum Col {
    Leaf(ColData),
    /// Row ends and elements.
    List(Vec<i64>, ColData),
    Gather,
}
/// A piece of the output, owned: its columns, each row's source side and row where a field is
/// gathered, and its diffs.
pub struct Built {
    pub cols: Vec<Col>,
    pub ids: Option<(Vec<usize>, Vec<usize>)>,
    pub diffs: Vec<i64>,
}
impl Built {
    /// The piece as rows and diffs in the heap, in the shape of `a` (and `b`).
    pub fn place(self, h: &mut Heap, a: &Node, b: &Node) -> (V, V) {
        fn pack(h: &mut Heap, a: &Node, b: &Node, cols: &mut impl Iterator<Item = Col>, ids: &Option<(Vec<usize>, Vec<usize>)>, n: usize) -> V {
            match (a, b) {
                (Node::Unit, _) => h.unit(n),
                (Node::Prod(fa), Node::Prod(fb)) => {
                    let parts: Vec<V> = fa.iter().zip(fb).map(|(x, y)| pack(h, x, y, cols, ids, n)).collect();
                    h.prod(parts)
                }
                _ => match cols.next().unwrap() {
                    Col::Leaf(c) => h.leaf(c),
                    Col::List(ends, xs) => {
                        let e = h.leaf(xs);
                        h.list(BoundsIn::Ends(ColData::i64(ends).into()), e)
                    }
                    Col::Gather => {
                        let (Node::List(x, _) | Node::Sum(x, _), Node::List(y, _) | Node::Sum(y, _)) = (a, b) else {
                            panic!("merge_items: only lists and sums are gathered")
                        };
                        let (tags, offs) = ids.as_ref().unwrap();
                        h.gather(&[x, y], tags, offs)
                    }
                },
            }
        }
        let n = self.diffs.len();
        let mut cols = self.cols.into_iter();
        let rows = pack(h, a, b, &mut cols, &self.ids, n);
        assert!(cols.next().is_none());
        (rows, h.leaf(ColData::i64(self.diffs)))
    }
}

/// Each output column as the writer copies it from the two sides' columns, `$copy` over the
/// slices `$a` and `$b`.
macro_rules! each {
    ($f:expr, |$a:ident, $b:ident| $copy:expr) => {
        match $f {
            Field::Int(x, y) => { let ($a, $b) = (&x[..], &y[..]); Buffer::Int($copy) }
            Field::Byte(x, y) => { let ($a, $b) = (*x, *y); Buffer::Byte($copy) }
            Field::Float(x, y) => { let ($a, $b) = (*x, *y); Buffer::Float($copy) }
            Field::Bytes(x, y) => { let ($a, $b) = (&x[..], &y[..]); Buffer::Bytes($copy) }
            Field::Ints(x, y) => { let ($a, $b) = (&x[..], &y[..]); Buffer::Ints($copy) }
            Field::Floats(x, y) => { let ($a, $b) = (&x[..], &y[..]); Buffer::Floats($copy) }
            Field::Gather => Buffer::Gather,
        }
    };
}
pub(crate) use each;
