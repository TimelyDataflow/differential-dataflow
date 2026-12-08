//! Borrow each physical field once. Width conversions of leaves and list bounds are read
//! only at probed indices.
//!
//! The descent's fields, in the order corgi compares rows: a product's fields in order, nested
//! products spread out and units skipped, as corgi's sort lists them. Ported from the spike's
//! `src/item_merge/view.rs`. Changes:
//! - The values are heap nodes ([`Node`]), not corgi reference values, and need not be
//!   `(key, val, time)` rows: any shape corgi holds.
//! - Floats are read from the heap's `f64`s through corgi's order key ([`key`]), where the spike
//!   read the keys corgi's reference values store.
//! - An affine integer column is written out once; a list of floats has its elements' keys
//!   written out once, and a list of integers of two widths has its byte side widened once.
//! - A list whose elements are a product of one leaf (beside units) is a list of that leaf.
//! - New: [`Tree`], one field for a sum or a list of anything else, its rows compared by a scalar
//!   walk of corgi's order (a sum by its tag, then by its row in the tag's lane; a list by element
//!   position, a row that ends first being less).
//! - The fields are built in `(a, b)` order, and the view keeps both sides' row counts: the
//!   spike's swap to `(small, large)` served its probe counter, which is not ported.
//! - `Read::append` is not ported: the descent does not use it.

use super::nodes::{self, Node};
use corgi::flat::col::{key, ColRef};
use corgi::flat::heap::{Ends, Heap};
use std::borrow::Cow;
use std::cmp::Ordering;

pub trait Read: Copy {
    type Item: Copy + Ord;
    fn at(self, i: usize) -> Self::Item;
}
#[derive(Clone, Copy)]
pub struct Plain<'a, T>(pub &'a [T]);
impl<T: Ord + Copy> Read for Plain<'_, T> {
    type Item = T;
    #[inline]
    fn at(self, i: usize) -> T {
        self.0[i]
    }
}
#[derive(Clone, Copy)]
pub struct Wide<'a>(pub &'a [u8]);
impl Read for Wide<'_> {
    type Item = i64;
    #[inline]
    fn at(self, i: usize) -> i64 {
        self.0[i] as i64
    }
}
/// Floats by corgi's order key: `-0.0` before `0.0`, and NaNs by their bits, beyond the
/// infinities on the side of their sign.
#[derive(Clone, Copy)]
pub struct Keys<'a>(pub &'a [f64]);
impl Read for Keys<'_> {
    type Item = u64;
    #[inline]
    fn at(self, i: usize) -> u64 {
        key(self.0[i])
    }
}
#[derive(Clone, Copy)]
pub struct Lists<'a, T>(pub Ends<'a>, pub &'a [T]);
impl<'a, T: Ord + Copy> Read for Lists<'a, T> {
    type Item = &'a [T];
    #[inline]
    fn at(self, i: usize) -> &'a [T] {
        let (lo, hi) = match self.0 {
            Ends::Col(e) => (if i == 0 { 0 } else { e[i - 1] as usize }, e[i] as usize),
            e => (e.start(i), e.end(i)),
        };
        &self.1[lo..hi]
    }
}
/// Rows of a [`Tree`].
#[derive(Clone, Copy)]
pub struct Rows<'t, 'a>(pub &'t Tree<'a>);
impl<'t, 'a> Read for Rows<'t, 'a> {
    type Item = Row<'t, 'a>;
    #[inline]
    fn at(self, i: usize) -> Row<'t, 'a> {
        Row(self.0, i)
    }
}

/// A field whose rows corgi orders through more than one column: a sum, or a list of anything but
/// a leaf. Its rows compare by a scalar walk of corgi's order over the columns, read in place.
pub enum Tree<'a> {
    Unit,
    Leaf(ColRef<'a>),
    Prod(Vec<Tree<'a>>),
    List(Ends<'a>, Box<Tree<'a>>),
    /// The tags, the lane offsets, and the lanes.
    Sum(ColRef<'a>, ColRef<'a>, Vec<Tree<'a>>),
}
impl<'a> Tree<'a> {
    fn new(h: &'a Heap, n: &Node) -> Self {
        match n {
            Node::Unit => Tree::Unit,
            Node::Leaf(v) => Tree::Leaf(nodes::col(h, v)),
            Node::Prod(fs) => Tree::Prod(fs.iter().map(|f| Tree::new(h, f)).collect()),
            Node::List(v, e) => Tree::List(h.ends(v.id()), Box::new(Tree::new(h, e))),
            Node::Sum(v, ls) => {
                let (tags, offs) = nodes::tags(h, v);
                Tree::Sum(tags, offs, ls.iter().map(|l| Tree::new(h, l)).collect())
            }
        }
    }
    /// Row `i` of `self` against row `j` of `other`, in corgi's order.
    fn cmp(&self, i: usize, other: &Tree, j: usize) -> Ordering {
        match (self, other) {
            (Tree::Unit, Tree::Unit) => Ordering::Equal,
            (Tree::Leaf(x), Tree::Leaf(y)) => word(*x, i).cmp(&word(*y, j)),
            (Tree::Prod(xs), Tree::Prod(ys)) => {
                for (x, y) in xs.iter().zip(ys) {
                    let c = x.cmp(i, y, j);
                    if c != Ordering::Equal {
                        return c;
                    }
                }
                Ordering::Equal
            }
            // Element by element; a row that ends first is a prefix of the other, and less.
            (Tree::List(ex, x), Tree::List(ey, y)) => {
                let (a, z) = (ex.start(i), ex.end(i));
                let (b, w) = (ey.start(j), ey.end(j));
                for p in 0..(z - a).min(w - b) {
                    let c = x.cmp(a + p, y, b + p);
                    if c != Ordering::Equal {
                        return c;
                    }
                }
                (z - a).cmp(&(w - b))
            }
            // By tag, then by the row in the tag's lane.
            (Tree::Sum(ta, oa, xs), Tree::Sum(tb, ob, ys)) => {
                let (s, t) = (nodes::int(*ta, i), nodes::int(*tb, j));
                s.cmp(&t).then_with(|| {
                    let s = s as usize;
                    xs[s].cmp(nodes::int(*oa, i) as usize, &ys[s], nodes::int(*ob, j) as usize)
                })
            }
            _ => panic!("merge_items: the two sides have different shapes"),
        }
    }
}
/// The order word of element `i` of a leaf: an integer at either width with its sign bit
/// flipped, so that unsigned order is signed order, and a float's order key.
#[inline]
fn word(c: ColRef, i: usize) -> u64 {
    const SIGN: u64 = 1 << 63;
    match c {
        ColRef::I64(s) => s[i] as u64 ^ SIGN,
        ColRef::U8(s) => s[i] as u64 ^ SIGN,
        ColRef::Affine(f) => f.at(i) as u64 ^ SIGN,
        ColRef::F64(s) => key(s[i]),
    }
}
/// A row of a [`Tree`], ordered as corgi orders it.
#[derive(Clone, Copy)]
pub struct Row<'t, 'a>(&'t Tree<'a>, usize);
impl PartialEq for Row<'_, '_> {
    fn eq(&self, o: &Self) -> bool {
        self.cmp(o) == Ordering::Equal
    }
}
impl Eq for Row<'_, '_> {}
impl PartialOrd for Row<'_, '_> {
    fn partial_cmp(&self, o: &Self) -> Option<Ordering> {
        Some(self.cmp(o))
    }
}
impl Ord for Row<'_, '_> {
    fn cmp(&self, o: &Self) -> Ordering {
        self.0.cmp(self.1, o.0, o.1)
    }
}

pub enum Field<'a> {
    I(Cow<'a, [i64]>, Cow<'a, [i64]>),
    B(&'a [u8], &'a [u8]),
    IB(Cow<'a, [i64]>, &'a [u8]),
    BI(&'a [u8], Cow<'a, [i64]>),
    F(&'a [f64], &'a [f64]),
    BL(Ends<'a>, &'a [u8], Ends<'a>, &'a [u8]),
    IL(Ends<'a>, Cow<'a, [i64]>, Ends<'a>, Cow<'a, [i64]>),
    /// A list of floats, as their order keys.
    FL(Ends<'a>, Vec<u64>, Ends<'a>, Vec<u64>),
    T(Tree<'a>, Tree<'a>),
}
macro_rules! typed {
    ($f:expr, $a:ident,$b:ident,$expr:expr) => {
        match $f {
            Field::I(x, y) => { let ($a, $b) = (Plain(&x[..]), Plain(&y[..])); $expr }
            Field::B(x, y) => { let ($a, $b) = (Plain(*x), Plain(*y)); $expr }
            Field::IB(x, y) => { let ($a, $b) = (Plain(&x[..]), Wide(*y)); $expr }
            Field::BI(x, y) => { let ($a, $b) = (Wide(*x), Plain(&y[..])); $expr }
            Field::F(x, y) => { let ($a, $b) = (Keys(*x), Keys(*y)); $expr }
            Field::BL(ex, x, ey, y) => { let ($a, $b) = (Lists(*ex, *x), Lists(*ey, *y)); $expr }
            Field::IL(ex, x, ey, y) => { let ($a, $b) = (Lists(*ex, &x[..]), Lists(*ey, &y[..])); $expr }
            Field::FL(ex, x, ey, y) => { let ($a, $b) = (Lists(*ex, &x[..]), Lists(*ey, &y[..])); $expr }
            Field::T(x, y) => { let ($a, $b) = (Rows(x), Rows(y)); $expr }
        }
    };
}
pub(crate) use typed;

/// An integer column as bytes, or as `i64`s (an affine one written out).
enum Ints<'a> {
    Bytes(&'a [u8]),
    Words(Cow<'a, [i64]>),
}
fn ints(c: ColRef) -> Ints {
    match c {
        ColRef::U8(s) => Ints::Bytes(s),
        ColRef::I64(s) => Ints::Words(Cow::Borrowed(s)),
        ColRef::Affine(f) => Ints::Words(Cow::Owned(f.to_vec())),
        ColRef::F64(_) => panic!("merge_items: integers on one side, floats on the other"),
    }
}
/// An integer column as `i64`s, bytes widened.
fn words(i: Ints) -> Cow<[i64]> {
    match i {
        Ints::Bytes(s) => Cow::Owned(s.iter().map(|&x| x as i64).collect()),
        Ints::Words(w) => w,
    }
}
/// The one leaf a list's elements order as, if they are one: a leaf, or a product of one field
/// that is one (beside fields that are units).
fn sole(n: &Node) -> Option<&Node> {
    fn units(n: &Node) -> bool {
        match n {
            Node::Unit => true,
            Node::Prod(fs) => fs.iter().all(units),
            _ => false,
        }
    }
    match n {
        Node::Leaf(_) => Some(n),
        Node::Prod(fs) => {
            let mut rest = fs.iter().filter(|f| !units(f));
            match (rest.next(), rest.next()) {
                (Some(f), None) => sole(f),
                _ => None,
            }
        }
        _ => None,
    }
}
fn flatten<'a>(h: &'a Heap, s: &Node, l: &Node, out: &mut Vec<Field<'a>>) {
    match (s, l) {
        (Node::Unit, Node::Unit) => (),
        (Node::Prod(a), Node::Prod(b)) => {
            assert_eq!(a.len(), b.len());
            for (x, y) in a.iter().zip(b) {
                flatten(h, x, y, out)
            }
        }
        (Node::List(sa, a), Node::List(lb, b)) => {
            let (ea, eb) = (h.ends(sa.id()), h.ends(lb.id()));
            out.push(match (sole(a), sole(b)) {
                (Some(Node::Leaf(x)), Some(Node::Leaf(y))) => match (nodes::col(h, x), nodes::col(h, y)) {
                    (ColRef::F64(x), ColRef::F64(y)) => {
                        Field::FL(ea, x.iter().map(|&f| key(f)).collect(), eb, y.iter().map(|&f| key(f)).collect())
                    }
                    (x, y) => match (ints(x), ints(y)) {
                        (Ints::Bytes(x), Ints::Bytes(y)) => Field::BL(ea, x, eb, y),
                        (x, y) => Field::IL(ea, words(x), eb, words(y)),
                    },
                },
                _ => Field::T(Tree::new(h, s), Tree::new(h, l)),
            })
        }
        (Node::Leaf(a), Node::Leaf(b)) => out.push(match (nodes::col(h, a), nodes::col(h, b)) {
            (ColRef::F64(a), ColRef::F64(b)) => Field::F(a, b),
            (a, b) => match (ints(a), ints(b)) {
                (Ints::Words(a), Ints::Words(b)) => Field::I(a, b),
                (Ints::Words(a), Ints::Bytes(b)) => Field::IB(a, b),
                (Ints::Bytes(a), Ints::Words(b)) => Field::BI(a, b),
                (Ints::Bytes(a), Ints::Bytes(b)) => Field::B(a, b),
            },
        }),
        (Node::Sum(..), Node::Sum(..)) => out.push(Field::T(Tree::new(h, s), Tree::new(h, l))),
        _ => panic!("merge_items: the two sides have different shapes"),
    }
}
pub struct View<'a> {
    pub fields: Vec<Field<'a>>,
    pub na: usize,
    pub nb: usize,
}
impl<'a> View<'a> {
    pub fn new(h: &'a Heap, a: &Node, b: &Node, na: usize, nb: usize) -> Self {
        let mut fields = vec![];
        flatten(h, a, b, &mut fields);
        Self { fields, na, nb }
    }
}
