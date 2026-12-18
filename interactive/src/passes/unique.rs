//! Which collections are sets, and which of their fields determine the rest. Drops reductions
//! that such facts show to be the identity, `distinct` first among them.
//!
//! A *key* of a collection is a set of fields such that, at every time, each combination of their
//! values is found in at most one row, and that row has count exactly one. A collection with any
//! key is therefore a set. Keys say both things at once on purpose: a collection can have one row
//! per value and still hold that row twice, and `distinct` is needed there.
//!
//! Fields are the leaves of the row `(key, val)`: products are expanded and units dropped, so
//! that re-nesting a row does not change what is known of it. Lists and sums are single leaves.
//!
//! A key is not enough for a union: two sets are a set together only if they share no row. Two
//! more facts decide that. A *constant* is a field with one value in every row. A *witness* says
//! that every row agrees with some row of another collection on some fields, and what is constant
//! in that other row, even in fields this collection has since dropped. Posts are messages of
//! kind 0 and replies are messages of kind 1, so a post's id is never a reply's, and that stays
//! known after both drop the kind. Witnesses also show that `a - b` removes only rows `a` has.
//!
//! Facts are about the accumulated collection at each time, never about how updates arrive, so
//! only operators that are functions of data carry them. Feedback starts from "empty", which is
//! what a variable holds in its first round, and facts are weakened until a round preserves them:
//! that is induction on rounds.

use std::collections::{BTreeMap, BTreeSet};

use corgi::{ArithOp, BinOp, BitOp, CmpOp, Graph, NodeRef, NumOp, Op, Pred, Shape};
use crate::ir::{Lambda, LinearOp, Reducer};
use crate::level::Level;
use crate::scope_ir::{Bind, Item, Node, Program, Ref, Scope, Source};
use crate::shapes::{self, CollShape, ItemShapes, ScopeShapes};

/// A field of a row `(key, val)`: `[0]` and `[1]` are the key and value.
pub type Path = Vec<usize>;
pub type Key = BTreeSet<Path>;

/// Keep few keys and few ways of re-expressing each. Dropping one only loses precision.
const LIMIT: usize = 8;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Const { Int(i64), Variant(usize) }

/// A collection, by the address of what defines it.
type Id = Vec<usize>;

/// Every row agrees with some row of `source`, at the same time, on `fields`.
#[derive(Clone, Debug, PartialEq)]
pub struct Witness {
    source: Id,
    /// The source's keys.
    keys: Vec<Key>,
    /// This collection's fields, and the source's fields they equal.
    fields: BTreeMap<Path, Path>,
    /// Constants of the source's row, by the source's fields.
    consts: BTreeMap<Path, Const>,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct Facts {
    /// Minimal keys. None: the collection may not be a set.
    pub keys: Vec<Key>,
    /// The keys are those of the negated collection, whose counts are all minus one.
    pub negative: bool,
    /// Fields with one value, or one variant, in every row.
    pub consts: BTreeMap<Path, Const>,
    pub witnesses: Vec<Witness>,
    /// Which collection this is, if others may have witnesses in it.
    id: Option<Id>,
}

/// `None` is a collection known to be empty at every time, which satisfies every fact.
pub type Known = Option<Facts>;

fn minimal(keys: impl IntoIterator<Item = Key>) -> Vec<Key> {
    let mut keys: Vec<Key> = keys.into_iter().collect();
    keys.sort_by(|a, b| (a.len(), a).cmp(&(b.len(), b)));
    let mut out: Vec<Key> = Vec::new();
    for key in keys { if !out.iter().any(|k| k.is_subset(&key)) { out.push(key); } }
    out.truncate(LIMIT);
    out
}

impl Facts {
    pub fn new(keys: Vec<Key>) -> Self { Self { keys: minimal(keys), ..Self::default() } }
    /// A field with one integer value distinguishes no rows.
    fn normalize(mut self) -> Self {
        let fixed = |p: &Path| matches!(self.consts.get(p), Some(Const::Int(_)));
        self.keys = minimal(std::mem::take(&mut self.keys).into_iter().map(|k| k.into_iter().filter(|p| !fixed(p)).collect()));
        self
    }
    /// What holds of a collection that is one or the other.
    fn either(&self, other: &Self) -> Self {
        let mut witnesses = Vec::new();
        for a in &self.witnesses {
            for b in other.witnesses.iter().filter(|b| b.source == a.source) {
                witnesses.push(Witness { fields: common(&a.fields, &b.fields), consts: common(&a.consts, &b.consts), ..a.clone() });
            }
        }
        let keys = if self.negative != other.negative { Vec::new() }
            else { minimal(self.keys.iter().flat_map(|a| other.keys.iter().map(move |b| a | b))) };
        Self { keys, negative: self.negative, consts: common(&self.consts, &other.consts), witnesses: strongest(witnesses), id: None }
    }
    fn is_set(&self) -> bool { !self.keys.is_empty() && !self.negative }
    /// Facts about which rows are present, and not how many times.
    fn unkeyed(&self) -> Self { Self { keys: Vec::new(), negative: false, id: None, ..self.clone() } }
    /// Let other collections have witnesses in this one, whose rows have these fields.
    fn named(mut self, id: Id, fields: Key) -> Self {
        if self.id.is_none() {
            self.witnesses.push(Witness { source: id.clone(), keys: if self.negative { Vec::new() } else { self.keys.clone() },
                fields: fields.into_iter().map(|f| (f.clone(), f)).collect(), consts: self.consts.clone() });
            self.witnesses = strongest(std::mem::take(&mut self.witnesses));
            self.id = Some(id);
        }
        self
    }
    /// The fields that tell a row of `self` from any row of `other`, if some do.
    fn apart(&self, other: &Self) -> Option<Key> {
        let differ = |a: &BTreeMap<Path, Const>, b: &BTreeMap<Path, Const>| a.iter().find(|(p, c)| b.get(*p).is_some_and(|d| d != *c)).map(|(p, _)| p.clone());
        if let Some(p) = differ(&self.consts, &other.consts) { return Some([p].into()); }
        for a in &self.witnesses {
            for b in other.witnesses.iter().filter(|b| b.source == a.source && differ(&a.consts, &b.consts).is_some()) {
                // Rows equal on a key of the source would have the same witness.
                let shared = common(&a.fields, &b.fields);
                for key in &a.keys {
                    let found: Option<Key> = key.iter().map(|k| shared.iter().find(|(_, q)| *q == k).map(|(p, _)| p.clone())).collect();
                    if found.is_some() { return found; }
                }
            }
        }
        None
    }
}

fn common<V: Clone + PartialEq>(a: &BTreeMap<Path, V>, b: &BTreeMap<Path, V>) -> BTreeMap<Path, V> {
    a.iter().filter(|(p, c)| b.get(*p) == Some(c)).map(|(p, c)| (p.clone(), c.clone())).collect()
}

/// Drop witnesses that another implies.
fn strongest(witnesses: Vec<Witness>) -> Vec<Witness> {
    let implies = |a: &Witness, b: &Witness| a.source == b.source
        && b.fields.iter().all(|(p, q)| a.fields.get(p) == Some(q)) && b.consts.iter().all(|(p, c)| a.consts.get(p) == Some(c));
    let mut out: Vec<Witness> = Vec::new();
    for w in witnesses {
        if w.fields.is_empty() || out.iter().any(|o| implies(o, &w)) { continue; }
        out.retain(|o| !implies(&w, o));
        out.push(w);
    }
    out.truncate(LIMIT);
    out
}

/// What holds of a collection that is one or the other.
fn either(a: &Known, b: &Known) -> Known {
    match (a, b) { (None, x) | (x, None) => x.clone(), (Some(a), Some(b)) => Some(a.either(b)) }
}

/// What holds of a union of parts with the same sign. It is a set only if its parts are and no
/// two share a row.
fn union(parts: &[&Facts]) -> Facts {
    if let [one] = parts { return (*one).clone(); }
    let mut out = parts[0].clone();
    for p in &parts[1..] { out = out.either(p); }
    for (i, a) in parts.iter().enumerate() {
        for b in &parts[..i] {
            match a.apart(b) {
                Some(tags) => for k in &mut out.keys { k.extend(tags.iter().cloned()); },
                None => { out.keys.clear(); return out; }
            }
        }
    }
    out.keys = minimal(std::mem::take(&mut out.keys));
    out
}

/// What holds of a union, whose rows have these fields. Removing a set of rows that are all in
/// one of the added parts leaves a part of what was added.
fn concat(parts: Vec<Known>, fields: &Key) -> Known {
    let parts: Vec<Facts> = parts.into_iter().flatten().collect();
    let (minus, plus): (Vec<&Facts>, Vec<&Facts>) = parts.iter().partition(|p| p.negative);
    if plus.is_empty() || minus.is_empty() { return (!parts.is_empty()).then(|| union(&parts.iter().collect::<Vec<_>>())); }
    let (added, removed) = (union(&plus), union(&minus));
    let within = |m: &&Facts| m.witnesses.iter().any(|w| plus.iter().any(|p| p.id.as_ref() == Some(&w.source))
        && fields.iter().all(|f| w.fields.get(f) == Some(f)));
    if added.is_set() && !removed.keys.is_empty() && minus.iter().all(within) { return Some(Facts { id: None, ..added }); }
    Some(union(&parts.iter().collect::<Vec<_>>()).unkeyed())
}

fn at<'a>(shape: &'a Shape, path: &[usize]) -> Option<&'a Shape> {
    path.iter().try_fold(shape, |s, &i| if let Shape::Prod(fs) = s { fs.get(i) } else { None })
}

fn leaves(shape: &Shape, at: &Path, out: &mut Key) {
    match shape {
        Shape::Unit => {}
        Shape::Prod(fs) => for (i, f) in fs.iter().enumerate() { let mut p = at.clone(); p.push(i); leaves(f, &p, out); },
        _ => { out.insert(at.clone()); }
    }
}

/// The fields of a row of `shape` at or below `path`.
fn fields(shape: &Shape, path: &Path) -> Key {
    let mut out = Key::new();
    if let Some(s) = at(shape, path) { leaves(s, path, &mut out); }
    out
}

/// A test on a row: a field has a value, or two fields have the same.
#[derive(Clone, Debug)]
enum Test { Is(Path, i64), Same(Path, Path) }

/// What a lambda's value is, in terms of the fields of one input row.
#[derive(Clone, Debug)]
enum Abs {
    Path(Path),
    Tuple(Vec<Abs>),
    Int(i64),
    /// The value determines these fields (an injective function of them); none if opaque.
    Determines(Key),
    Variant(usize, Key),
    /// Zero or one, and one only when every test holds.
    Mask(Vec<Test>),
    /// `one`: at most one element. Otherwise one element per value of the reduced group, or
    /// fewer. `whole`: exactly the group's values, so that `head` is one of them.
    List { one: bool, whole: bool, elem: Box<Abs> },
}

impl Abs {
    fn opaque() -> Self { Self::Determines(Key::new()) }
    fn field(&self, i: usize) -> Self {
        match self {
            Self::Path(p) => { let mut p = p.clone(); p.push(i); Self::Path(p) }
            Self::Tuple(fs) => fs.get(i).cloned().unwrap_or_else(Self::opaque),
            _ => Self::opaque(),
        }
    }
    fn determines(&self, row: &Shape) -> Key {
        match self {
            Self::Path(p) => fields(row, p),
            Self::Tuple(fs) => fs.iter().flat_map(|f| f.determines(row)).collect(),
            Self::Determines(k) | Self::Variant(_, k) => k.clone(),
            Self::Int(_) | Self::Mask(_) | Self::List { .. } => Key::new(),
        }
    }
    /// The tests that hold when this integer is nonzero.
    fn tests(&self) -> Vec<Test> { if let Self::Mask(t) = self { t.clone() } else { Vec::new() } }
}

/// Read a lambda's graph. `arg` describes its input, of shape `input`, over a row of shape `row`.
fn read(graph: &Graph<NumOp>, arg: Abs, input: &Shape, row: &Shape) -> Option<Abs> {
    let shapes = corgi::node_shapes(graph, input).ok()?;
    let mut abs: Vec<Abs> = Vec::new();
    for (n, node) in graph.nodes().enumerate() {
        let next = match node {
            NodeRef::Input => arg.clone(),
            NodeRef::Tuple(fs) => Abs::Tuple(fs.iter().map(|&i| abs[i].clone()).collect()),
            NodeRef::Op(op, i) => {
                let x = &abs[i];
                // An operator that is one-to-one on an integer column keeps what it determines.
                let one_to_one = || if shapes[n] == Shape::Int { Abs::Determines(x.determines(row)) } else { Abs::opaque() };
                let pair = || (x.field(0), x.field(1));
                // Comparisons give 0 or 1, even when nothing is known of the test.
                let equal = |x: &Abs, c: i64| match x {
                    Abs::Path(p) if at(row, p) == Some(&Shape::Int) => Abs::Mask(vec![Test::Is(p.clone(), c)]),
                    _ => Abs::Mask(Vec::new()),
                };
                match op {
                    NumOp::Core(Op::Field(f)) => x.field(*f),
                    NumOp::Core(Op::Pattern(_) | Op::Clone) => x.clone(),
                    NumOp::Core(Op::Lit(c)) if shapes[n] == Shape::Int => Abs::Int(c.root().ints()[0]),
                    NumOp::Core(Op::Enlist) => Abs::List { one: true, whole: false, elem: Box::new(x.clone()) },
                    NumOp::Core(Op::Inject(tag, _)) => Abs::Variant(*tag, x.determines(row)),
                    NumOp::Core(Op::Filter) => match x {
                        Abs::List { one, elem, .. } => Abs::List { one: *one, whole: false, elem: Box::new(elem.field(1)) },
                        _ => Abs::opaque(),
                    },
                    NumOp::Core(Op::MapList(body)) => match (x, &shapes[i]) {
                        (Abs::List { one, elem, .. }, Shape::List(s)) =>
                            Abs::List { one: *one, whole: false, elem: Box::new(read(body, (**elem).clone(), s, row)?) },
                        _ => Abs::opaque(),
                    },
                    // `head` of a group's values, which are never empty.
                    NumOp::Core(Op::Gather) => match pair() {
                        (Abs::Int(0), Abs::List { whole: true, elem, .. }) => *elem,
                        _ => Abs::opaque(),
                    },
                    NumOp::Arith(ArithOp::Bin(BinOp::Add | BinOp::Sub)) | NumOp::Arith(ArithOp::Bits(BitOp::AddB64 | BitOp::SubB64)) => match pair() {
                        (Abs::Int(_), _) | (_, Abs::Int(_)) => one_to_one(),
                        _ => Abs::opaque(),
                    },
                    NumOp::Arith(ArithOp::BinImm(BinOp::Add | BinOp::Sub, _) | ArithOp::ImmBin(_, BinOp::Add | BinOp::Sub) | ArithOp::Neg) => one_to_one(),
                    NumOp::Cmp(CmpOp::Rel(Pred::Eq)) => match pair() {
                        (Abs::Int(c), x) | (x, Abs::Int(c)) => equal(&x, c),
                        (Abs::Path(p), Abs::Path(q)) => Abs::Mask(fields(row, &p).into_iter().zip(fields(row, &q)).map(|(p, q)| Test::Same(p, q)).collect()),
                        _ => Abs::Mask(Vec::new()),
                    },
                    NumOp::Cmp(CmpOp::RelImm(Pred::Eq, corgi::Scalar::Int(c))) => equal(x, *c),
                    // `x ne 0`, which `all` puts around each of its tests.
                    NumOp::Cmp(CmpOp::RelImm(Pred::Ne, corgi::Scalar::Int(0))) => Abs::Mask(x.tests()),
                    NumOp::Cmp(CmpOp::Rel(_) | CmpOp::RelImm(..)) => Abs::Mask(Vec::new()),
                    // Nonzero only if both sides are, and 0 or 1 if either side is.
                    NumOp::Arith(ArithOp::Bits(BitOp::And)) => match pair() {
                        (a, b) if matches!(a, Abs::Mask(_)) || matches!(b, Abs::Mask(_)) => Abs::Mask(a.tests().into_iter().chain(b.tests()).collect()),
                        _ => Abs::opaque(),
                    },
                    // Of two numbers that are 0 or 1. With a negative side it could be nonzero
                    // although the other side is zero.
                    NumOp::Cmp(CmpOp::Min) => match pair() {
                        (Abs::Mask(a), Abs::Mask(b)) => Abs::Mask(a.into_iter().chain(b).collect()),
                        _ => Abs::opaque(),
                    },
                    _ => Abs::opaque(),
                }
            }
        };
        abs.push(next);
    }
    Some(abs[graph.output()].clone())
}

/// Facts of the collection that `out`, of shape `shape`, makes of each row of `row`.
fn project(facts: &Facts, row: &Shape, out: &Abs, shape: &Shape) -> Facts {
    // Each entry: these output fields together determine these input fields.
    let mut entries: Vec<(Key, Key)> = Vec::new();
    let mut consts = BTreeMap::new();
    let mut copies: Vec<(Path, Path)> = Vec::new();
    let mut walk = vec![(out.clone(), Path::new())];
    while let Some((abs, path)) = walk.pop() {
        match (at(shape, &path), &abs) {
            (Some(Shape::Unit) | None, _) => {}
            (Some(Shape::Prod(fs)), Abs::Tuple(_) | Abs::Path(_)) => for i in 0..fs.len() {
                let mut p = path.clone(); p.push(i);
                walk.push((abs.field(i), p));
            },
            _ => {
                match &abs {
                    Abs::Int(c) => { consts.insert(path.clone(), Const::Int(*c)); }
                    Abs::Variant(t, _) => { consts.insert(path.clone(), Const::Variant(*t)); }
                    Abs::Path(p) => {
                        copies.push((path.clone(), p.clone()));
                        if let Some(c) = facts.consts.get(p) { consts.insert(path.clone(), c.clone()); }
                    }
                    _ => {}
                }
                entries.push((fields(shape, &path), abs.determines(row)));
            }
        }
    }
    entries.sort();
    let mut keys = Vec::new();
    for key in &facts.keys {
        // Cover the key's fields one at a time, following each output that holds the next one.
        let mut pending = vec![(key.clone(), Key::new())];
        while let Some((mut left, have)) = pending.pop() {
            let Some(next) = left.pop_first() else { keys.push(have); if keys.len() > 4 * LIMIT { break; } continue };
            for (out, ins) in entries.iter().filter(|(_, ins)| ins.contains(&next)).take(LIMIT) {
                pending.push((&left - ins, &have | out));
            }
        }
    }
    let witnesses = facts.witnesses.iter().map(|w| Witness {
        fields: copies.iter().filter_map(|(out, p)| Some((out.clone(), w.fields.get(p)?.clone()))).collect(), ..w.clone()
    }).collect();
    Facts { keys: minimal(keys), negative: facts.negative, consts, witnesses: strongest(witnesses), id: None }.normalize()
}

/// Every field of rows with this key and value.
pub fn row_fields(key: &Shape, val: &Shape) -> Key { fields(&row(key, val), &Path::new()) }

fn row(key: &Shape, val: &Shape) -> Shape { Shape::Prod(vec![key.clone(), val.clone()]) }

fn lambda(l: &Lambda, arg: Abs, input: &Shape, row: &Shape) -> Abs {
    l.graph().ok().and_then(|g| read(g, arg, input, row)).unwrap_or_else(Abs::opaque)
}

/// Move the fields at or under `from` to `to`.
fn rebase(facts: &Facts, from: &[usize], to: &[usize]) -> Facts {
    let mv = |p: &Path| match p.strip_prefix(from) { Some(rest) => [to, rest].concat(), None => p.clone() };
    Facts {
        keys: facts.keys.iter().map(|k| k.iter().map(mv).collect()).collect(),
        consts: facts.consts.iter().map(|(p, c)| (mv(p), c.clone())).collect(),
        witnesses: facts.witnesses.iter().map(|w| Witness { fields: w.fields.iter().map(|(p, q)| (mv(p), q.clone())).collect(), ..w.clone() }).collect(),
        negative: facts.negative,
        id: None,
    }
}

fn linear(mut facts: Facts, ops: &[LinearOp], input: &CollShape, level: Level) -> Facts {
    let Ok(steps) = shapes::linear_shapes(ops, input.key.clone(), input.val.clone(), level) else { return Facts::default() };
    for (op, pair) in ops.iter().zip(steps.windows(2)) {
        let (before, after) = (row(&pair[0].0, &pair[0].1), row(&pair[1].0, &pair[1].1));
        let read = |l| lambda(l, Abs::Path(Path::new()), &before, &before);
        facts = match op {
            LinearOp::Project(l) => project(&facts, &before, &read(l), &after),
            LinearOp::Filter(l) => {
                for test in read(l).tests() {
                    match test {
                        Test::Is(p, c) => {
                            for w in &mut facts.witnesses {
                                if let Some(q) = w.fields.get(&p) { w.consts.insert(q.clone(), Const::Int(c)); }
                            }
                            facts.consts.insert(p, Const::Int(c));
                        }
                        // Either field does for the other in a key.
                        Test::Same(p, q) => {
                            let swap = |k: &Key, a: &Path, b: &Path| { let mut k = k.clone(); if k.remove(a) { k.insert(b.clone()); } k };
                            facts.keys = minimal(facts.keys.iter().flat_map(|k| [swap(k, &p, &q), swap(k, &q, &p)]));
                        }
                    }
                }
                facts.id = None;
                facts.normalize()
            }
            LinearOp::Negate => Facts { negative: !facts.negative, id: None, ..facts },
            LinearOp::Scale => {
                let one = facts.consts.get(&vec![1, 1]) == Some(&Const::Int(1));
                let out = Abs::Tuple(vec![Abs::Path(vec![0]), Abs::Path(vec![1, 0])]);
                project(&if one { facts } else { facts.unkeyed() }, &before, &out, &after)
            }
            LinearOp::FlatMap(l) => match read(l) {
                Abs::List { one: true, elem, .. } => project(&facts, &before, &elem, &after),
                _ => Facts::default(),
            },
            // A row retracted at a later time than its insertion leaves two lifted rows.
            LinearOp::Lift => rebase(&Facts { witnesses: Vec::new(), ..facts.unkeyed() }, &[1], &[1, 0]),
            // The added time is a function of the row, so at each time a row is wholly present
            // or wholly absent: the result is a subset of the projection of the input.
            LinearOp::JoinFunction(l) => match read(l) {
                Abs::List { one: true, elem, .. } if matches!(elem.field(2), Abs::Int(1)) => project(&facts, &before, &elem.field(0), &after),
                _ => Facts::default(),
            },
        };
    }
    facts
}

/// The reducer's output list over a group, as a function of the group's rows `(key, val)`.
fn reduction(reducer: &Reducer, input: &CollShape) -> Abs {
    let Reducer::Expr(l) = reducer;
    let vals = Abs::List { one: false, whole: true, elem: Box::new(Abs::Tuple(vec![Abs::Path(vec![1]), Abs::opaque()])) };
    let list = Shape::List(Box::new(Shape::Prod(vec![input.val.clone(), Shape::Int])));
    lambda(l, Abs::Tuple(vec![Abs::Path(vec![0]), vals]), &row(&input.key, &list), &row(&input.key, &input.val))
}

/// The rows a reduce makes, when each has count one: the value, and whether each key has at most
/// one. A row is made per value at most, so a reducer handed one value per key makes one row.
fn reduced_rows(reducer: &Reducer, limit: Option<usize>, input: &CollShape) -> Option<(bool, Abs)> {
    match reduction(reducer, input) {
        Abs::List { one, elem, .. } if matches!(elem.field(1), Abs::Int(1)) => Some((one || limit == Some(1), elem.field(0))),
        _ => None,
    }
}

fn reduce(input: &Facts, reducer: &Reducer, limit: Option<usize>, shape: &CollShape, out: &CollShape) -> Facts {
    let before = row(&shape.key, &shape.val);
    let Some((one, val)) = reduced_rows(reducer, limit, shape) else { return Facts::default() };
    // The reducer reads each present row once, or one row per key: a set, whatever the input was.
    let mut seen = Facts { negative: false, ..input.clone() };
    seen.keys.push(fields(&before, &if one { vec![0] } else { vec![] }));
    let seen = Facts { keys: minimal(seen.keys), ..seen }.normalize();
    project(&seen, &before, &Abs::Tuple(vec![Abs::Path(vec![0]), val]), &row(&out.key, &out.val))
}

/// Whether the reduce returns an input with these facts unchanged.
fn is_identity(input: &Facts, reducer: &Reducer, limit: Option<usize>, shape: &CollShape) -> bool {
    let Some((one, val)) = reduced_rows(reducer, limit, shape) else { return false };
    let before = row(&shape.key, &shape.val);
    let key = fields(&before, &vec![0]);
    // A limited reducer is handed only each key's first values, and drops any others.
    let every = !one && limit.is_none();
    input.is_set() && limit != Some(0) && (every || input.keys.iter().any(|k| k.is_subset(&key))) && returns(&val, &vec![1], &shape.val)
}

/// Whether `abs` is the field at `path`, of shape `shape`, perhaps taken apart and put together.
fn returns(abs: &Abs, path: &Path, shape: &Shape) -> bool {
    match (shape, abs) {
        (Shape::Unit, _) => true,
        (_, Abs::Path(p)) => p == path,
        (Shape::Prod(fs), _) => fs.iter().enumerate().all(|(i, f)| { let mut p = path.clone(); p.push(i); returns(&abs.field(i), &p, f) }),
        _ => false,
    }
}

fn join(left: &Facts, right: &Facts, projection: &Lambda, l: &CollShape, r: &CollShape, out: &CollShape) -> Facts {
    let (left, right) = (rebase(left, &[1], &[1, 0]), rebase(right, &[1], &[1, 1]));
    let before = row(&l.key, &row(&l.val, &r.val));
    let key = fields(&before, &vec![0]);
    let mut keys = Vec::new();
    for a in &left.keys {
        for b in &right.keys {
            keys.push(a | b);
            // Each row meets at most one row of a side keyed by the join key.
            if b.is_subset(&key) { keys.push(a.clone()); }
            if a.is_subset(&key) { keys.push(b.clone()); }
        }
    }
    let mut consts = left.consts;
    consts.extend(right.consts);
    let witnesses = left.witnesses.into_iter().chain(right.witnesses).collect();
    let both = Facts { keys: minimal(keys), negative: left.negative != right.negative, consts, witnesses, id: None }.normalize();
    project(&both, &before, &lambda(projection, Abs::Path(Path::new()), &before, &before), &row(&out.key, &out.val))
}

/// Facts for one scope's collections, indexed as the scope indexes them.
#[derive(Clone, Debug)]
pub struct ScopeFacts { pub imports: Vec<Known>, pub vars: Vec<Known>, pub items: Vec<ItemFacts>, pub exports: Vec<Known> }
#[derive(Clone, Debug)]
pub enum ItemFacts { Op(Known), Sub(ScopeFacts) }

impl ScopeFacts {
    pub fn of(&self, r: &Ref) -> Known {
        match r {
            Ref::Local(i) => if let ItemFacts::Op(f) = &self.items[*i] { f.clone() } else { unreachable!() },
            Ref::Import(i) => self.imports[*i].clone(),
            Ref::Var(v) => self.vars[*v].clone(),
            Ref::ChildExport(i, e) => if let ItemFacts::Sub(c) = &self.items[*i] { c.exports[*e].clone() } else { unreachable!() },
        }
    }
}

fn node(n: &Node, facts: &ScopeFacts, shapes: &ScopeShapes, out: &Option<CollShape>, level: Level) -> Known {
    // A collection without a shape is one nothing is known of.
    let unknown = Some(Facts::default());
    match n {
        Node::Linear { input, ops } => {
            let (f, Some(s)) = (facts.of(input)?, shapes.of(input)) else { return unknown };
            Some(linear(f, ops, &s, level))
        }
        Node::Concat(refs) => {
            let Some(s) = out else { return unknown };
            concat(refs.iter().map(|r| facts.of(r)).collect(), &fields(&row(&s.key, &s.val), &vec![]))
        }
        Node::Arrange(r) | Node::Inspect { input: r, .. } => facts.of(r),
        Node::Join { left, right, projection } => {
            let (l, r) = (facts.of(left)?, facts.of(right)?);
            let (Some(ls), Some(rs), Some(out)) = (shapes.of(left), shapes.of(right), out) else { return unknown };
            Some(join(&l, &r, projection, &ls, &rs, out))
        }
        // Reads times.
        Node::HalfJoin { .. } => unknown,
        Node::Reduce { input, reducer, limit } => {
            let f = facts.of(input)?;
            let (Some(s), Some(out)) = (shapes.of(input), out) else { return unknown };
            Some(reduce(&f, reducer, *limit, &s, out))
        }
    }
}

fn scope(s: &Scope, imports: Vec<Known>, shapes: &ScopeShapes, level: Level, at: &Id) -> ScopeFacts {
    let mut vars = vec![None; s.vars.len()];
    let uses = super::structural::use_counts(s, &vec![false; s.items.len()]);
    let name = |at: &Id, f: Known, shape: &Option<CollShape>, i: usize| match (f, shape) {
        (Some(f), Some(shape)) => Some(f.named([at.as_slice(), &[i]].concat(), fields(&row(&shape.key, &shape.val), &vec![]))),
        (f, _) => f,
    };
    let imports: Vec<Known> = imports.into_iter().zip(&shapes.imports).enumerate().map(|(i, (f, shape))| name(at, f, shape, s.items.len() + i)).collect();
    // A variable holds last round's rows, so its witnesses must be from outside the loop, where
    // rounds agree. A region's feedback steps a coordinate that others share.
    let steady = |w: &Witness| s.kind == crate::scope_ir::ScopeKind::Loop && !w.source.starts_with(at);
    for round in 0.. {
        let mut facts = ScopeFacts { imports: imports.clone(), vars, items: Vec::new(), exports: Vec::new() };
        for (item, shape) in s.items.iter().zip(&shapes.items) {
            let next = match (item, shape) {
                (Item::Op(n), ItemShapes::Op(out)) => {
                    let f = node(n, &facts, shapes, out, level);
                    ItemFacts::Op(if uses[facts.items.len()] > 1 { name(at, f, out, facts.items.len()) } else { f })
                }
                (Item::Sub(c), ItemShapes::Sub(shapes)) => {
                    let imports = c.imports.iter().map(|i| if let Source::Parent(r) = &i.from { facts.of(r) } else { unreachable!() }).collect();
                    let child = [at.as_slice(), &[facts.items.len()]].concat();
                    let mut f = scope(c, imports, shapes, level.enter(c.kind), &child);
                    // Past the child's items and imports, so that no two collections share an address.
                    let base = c.items.len() + c.imports.len();
                    f.exports = std::mem::take(&mut f.exports).into_iter().zip(&shapes.exports).enumerate()
                        .map(|(e, (f, shape))| name(&child, f, shape, base + e)).collect();
                    ItemFacts::Sub(f)
                }
                _ => unreachable!(),
            };
            facts.items.push(next);
        }
        let mut next = facts.vars.clone();
        for Bind { var, value } in &s.binds {
            let value = facts.of(value).map(|f| Facts { witnesses: f.witnesses.into_iter().filter(steady).collect(), id: None, ..f });
            next[*var] = either(&facts.vars[*var], &value);
            // Facts only weaken, so this ends by itself; do not wait long for it.
            if round == 32 { next[*var] = Some(Facts::default()); }
        }
        if next == facts.vars {
            facts.exports = s.exports.iter().map(|e| facts.of(&e.value)).collect();
            return facts;
        }
        vars = next;
    }
    unreachable!()
}

/// Facts for every collection. `declared` supplies the keys of a root source, and must hold of it.
pub fn analyze(program: &Program, shapes: &ScopeShapes, declared: &dyn Fn(&Source) -> Facts) -> ScopeFacts {
    let imports = program.root.imports.iter().map(|i| Some(declared(&i.from))).collect();
    scope(&program.root, imports, shapes, Level::root(program.root_width()), &Vec::new())
}

/// Redirect readers of each reduce that returns its input unchanged to that input, an
/// arrangement with the same key, and remove it. Observations are made before items are removed.
pub(super) fn run(program: &mut Program, shapes: &ScopeShapes, declared: &dyn Fn(&Source) -> Facts, observe: &mut super::Observe<'_>) {
    let facts = analyze(program, shapes, declared);
    elide_scope(&mut program.root, &facts, shapes, "root", observe);
}

/// Remove each reduce that returns its input unchanged, and count them. Tests pass facts about
/// inputs here; an install declares none.
pub fn elide(program: &mut Program, shapes: &ScopeShapes, declared: &dyn Fn(&Source) -> Facts) -> usize {
    let mut removed = 0;
    run(program, shapes, declared, &mut |_, _, _, _, _, _| removed += 1);
    removed
}

fn elide_scope(s: &mut Scope, facts: &ScopeFacts, shapes: &ScopeShapes, path: &str, observe: &mut super::Observe<'_>) {
    let ordinals = super::item_ordinals(s);
    let mut dead = vec![false; s.items.len()];
    let mut remap: Vec<Ref> = (0..s.items.len()).map(Ref::Local).collect();
    for i in 0..s.items.len() {
        if let (Item::Sub(c), ItemFacts::Sub(f), ItemShapes::Sub(sh)) = (&mut s.items[i], &facts.items[i], &shapes.items[i]) {
            let path = format!("{path}/{}", c.name);
            elide_scope(c, f, sh, &path, observe);
        }
        let Item::Op(Node::Reduce { input, reducer, limit }) = &s.items[i] else { continue };
        let (Some(f), Some(shape)) = (facts.of(input), shapes.of(input)) else { continue };
        // `collect` makes lists of units from units, which no field tells apart.
        if shapes.of(&Ref::Local(i)).as_ref() != Some(&shape) || !is_identity(&f, reducer, *limit, &shape) { continue; }
        remap[i] = if let Ref::Local(j) = input { remap[*j].clone() } else { input.clone() };
        dead[i] = true;
        observe(path, s, &ordinals, "removed redundant reduce", i, if let Ref::Local(j) = remap[i] { j } else { i });
    }
    if !dead.contains(&true) { return; }
    s.for_each_ref(|r| if let Ref::Local(i) = r { *r = remap[*i].clone(); });
    super::structural::compact(s, &dead);
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::passes::{self, Config};

    /// The reduces of `text` before the pass, and after it.
    fn reduces(text: &str) -> (usize, usize) {
        fn count(s: &Scope) -> usize {
            s.items.iter().map(|i| match i { Item::Sub(c) => count(c), Item::Op(Node::Reduce { .. }) => 1, _ => 0 }).sum()
        }
        let planned = |config: Config| {
            let mut p = crate::lower::lower_tree(crate::parse::pipe::parse(text));
            passes::run(&mut p, &|_| None, &config, &crate::server::host_time(0), &mut |_, _, _| {});
            count(&p.root)
        };
        (planned(Config { redundant_reduces: false, ..Config::default() }), planned(Config::default()))
    }

    /// Datalog translated without thought: each rule's head is made distinct, then each relation.
    /// What stays: the input's, the relation's, the rule within the relation (its counts matter
    /// not, but this pass does not ask what readers need), and two true projections.
    #[test]
    fn naive_datalog() {
        assert_eq!(reduces(r#"
            let edge = input 0 : (int, int) | distinct;
            tc: {
                let r1 = edge | map((x, y) -> ((x, y), ())) | distinct;
                let r2 = tc | map(((x, y), ()) -> (y, x)) | join(edge, (_, (x, z)) -> ((x, z), ())) | distinct;
                set tc = r1 + r2 | distinct;
            }
            let sym = tc::tc | map(((x, y), ()) -> ((y, x), ())) | distinct;
            let back = sym | join(tc::tc, (r, _) -> (r, ())) | distinct;
            let loops = tc::tc | filter(((x, y), ()) -> (x, y) eq) | map(((x, _), ()) -> (x, ())) | distinct;
            let source = edge | map((x, _) -> (x, ())) | distinct;
            let least = edge | min | distinct;
            let degree = edge | count | distinct;
            let two = edge | map((x, y) -> (y, x)) | join(edge, (y, (x, z)) -> ((x, y, z), ())) | distinct;
            let pairs = two | map(((x, _, z), ()) -> ((x, z), ())) | distinct;
            let neither = tc::tc - (tc::tc | join(sym, (r, _) -> (r, ()))) | distinct;
            output "back" = back; output "loops" = loops; output "source" = source; output "least" = least;
            output "degree" = degree; output "pairs" = pairs; output "neither" = neither;"#), (15, 7));
    }

    /// A limited reduce is handed each key's first values only, and so drops rows even of a set.
    /// Sugar never writes such a `distinct`; `explain` does.
    #[test]
    fn limits_drop_rows() {
        let reducer = Reducer::Expr(crate::parse::Reducer::Distinct.lambda());
        let shape = CollShape { key: Shape::Int, val: Shape::Int, time: 1, diff: Shape::Int };
        let pairs = Facts::new(vec![row_fields(&Shape::Int, &Shape::Int)]);
        let keyed = Facts::new(vec![row_fields(&Shape::Int, &Shape::Unit)]);
        for (limit, of_pairs, of_keyed) in [(None, true, true), (Some(1), false, true), (Some(2), false, true), (Some(0), false, false)] {
            assert_eq!(is_identity(&pairs, &reducer, limit, &shape), of_pairs, "{limit:?}");
            assert_eq!(is_identity(&keyed, &reducer, limit, &shape), of_keyed, "{limit:?}");
        }
        let first = reduce(&Facts::default(), &reducer, Some(1), &shape, &shape);
        assert_eq!(first.keys, keyed.keys);
    }

    /// Nothing is known of an input: rows may repeat, or have negative counts.
    #[test]
    fn inputs_are_not_sets() {
        assert_eq!(reduces(r#"output "out" = input 0 : (int, int) | distinct;"#), (1, 1));
        assert_eq!(reduces(r#"output "out" = input 0 : (int, int) | distinct | negate | distinct;"#), (2, 2));
        assert_eq!(reduces(r#"let d = input 0 : (int, int) | distinct; output "out" = d + d | distinct;"#), (2, 2));
        assert_eq!(reduces(r#"output "out" = input 0 : (int, int) | min | min;"#), (2, 1));
    }
}
