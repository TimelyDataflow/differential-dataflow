//! A value taken apart into handles to its nodes, once, so that the descent and the writers can
//! read its columns with the heap borrowed, and build the output in its shape. New: the spike read
//! corgi's reference values, which carry their parts; a heap value hands them out through calls
//! that need the heap mutably.

use corgi::flat::col::{ColRef, Kind};
use corgi::flat::heap::{Heap, NodeKind, V};

/// A value's nodes: a handle to each leaf, list and sum, and a product's fields in order.
pub enum Node {
    /// A product of no fields.
    Unit,
    Leaf(V),
    Prod(Vec<Node>),
    /// The list, and its elements.
    List(V, Box<Node>),
    /// The sum, and its lanes in order.
    Sum(V, Vec<Node>),
}

/// The nodes of `v`, which holds no route (see `Heap::flat_all`).
pub fn take(h: &mut Heap, v: &V) -> Node {
    let (arity, leaf, list, lanes) = { let s = h.sh(v); (s.arity(), s.leaf(), s.elem().is_some(), s.lanes()) };
    if let Some(k) = arity {
        if k == 0 { return Node::Unit; }
        return Node::Prod((0..k).map(|i| {
            let f = h.field_of(v, i);
            let n = take(h, &f);
            h.release(f);
            n
        }).collect());
    }
    if leaf.is_some() { return Node::Leaf(h.share(v)); }
    if list {
        let e = h.elems_of(v.id());
        let e = h.handle(e);
        let n = take(h, &e);
        h.release(e);
        return Node::List(h.share(v), Box::new(n));
    }
    let k = lanes.expect("a leaf, product, list or sum");
    // Corgi hands out a sum's lanes only through `map_lanes`: the identity on every lane, over a
    // second handle to the sum, keeps a handle to each and leaves the sum as it was.
    let mut ls = Vec::with_capacity(k);
    let all: Vec<usize> = (0..k).collect();
    let s = h.share(v);
    let s = h.map_lanes(s, &all, |h, _, l| { ls.push(h.share(&l)); Ok(l) }).expect("the lanes of a sum");
    h.release(s);
    let ns = ls.iter().map(|l| take(h, l)).collect();
    for l in ls { h.release(l); }
    Node::Sum(h.share(v), ns)
}

/// Give up the handles of `n`.
pub fn release(h: &mut Heap, n: Node) {
    match n {
        Node::Unit => {}
        Node::Leaf(v) => h.release(v),
        Node::Prod(fs) => for f in fs { release(h, f) },
        Node::List(v, e) => { h.release(v); release(h, *e); }
        Node::Sum(v, ls) => { h.release(v); for l in ls { release(h, l) } }
    }
}

/// A leaf's column, wherever it lives; an empty leaf as an empty slice of its kind.
pub fn col<'h>(h: &'h Heap, v: &V) -> ColRef<'h> {
    match h.header(v).kind {
        NodeKind::Leaf { kind, .. } if h.rows(v) == 0 => match kind {
            Kind::I64 => ColRef::I64(&[]),
            Kind::U8 => ColRef::U8(&[]),
            Kind::F64 => ColRef::F64(&[]),
        },
        NodeKind::Leaf { col, .. } => h.col(col),
        k => panic!("merge_items: a leaf expected, found {k:?}"),
    }
}

/// A sum's tag and lane offset columns.
pub fn tags<'h>(h: &'h Heap, v: &V) -> (ColRef<'h>, ColRef<'h>) {
    match h.header(v).kind {
        NodeKind::Sum { tags, offs, .. } => (h.col(tags), h.col(offs)),
        k => panic!("merge_items: a sum expected, found {k:?}"),
    }
}

/// Element `i` of an integer column.
#[inline]
pub fn int(c: ColRef, i: usize) -> i64 {
    match c {
        ColRef::I64(s) => s[i],
        ColRef::U8(s) => s[i] as i64,
        ColRef::Affine(f) => f.at(i),
        ColRef::F64(_) => panic!("merge_items: integers expected, found floats"),
    }
}
