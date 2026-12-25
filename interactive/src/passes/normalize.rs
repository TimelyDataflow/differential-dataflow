//! Hold rows in one normal form, so that shape alone never costs an index.
//!
//! `k`, `(k)` and `(k, ())` carry the same data, and so do `(a, (b, c))` and `(a, b, c)`. Held as
//! written they are different rows: they hash to different workers, and a map between two of them
//! hides an index from its reader. This pass holds each row as a key and a value, each one flat
//! tuple without `()` or one-field tuples, and rewrites the lambdas to read and write that. Maps
//! that only reshaped a row become the identity, and `compose-maps` removes them.
//!
//! The key and the value are flattened apart. `(a, b)` is indexed by `a`, and `((a, b), ())` by
//! both, so the two stay different. A row with no key is held as `(row, ())`, as it is stored.
//! Flattening keeps the order of rows, which `min`, `collect` and `limit` read.
//! Lists and enums are held as written.
//!
//! What the program shows keeps the shape it was written with: inputs, traces, outputs and
//! inspected rows. A collection that only outputs read is held as written, rather than flattened and
//! built up again. So is an index that an output publishes, unless a join needs its key flat.

use corgi::Shape;
use crate::ir::{Lambda, LinearOp, Reducer};
use crate::level::Level;
use crate::parse::Reducer as Sugar;
use crate::scope_ir::{Item, Node, Program, Ref, Scope, ScopeKind, Source};
use crate::shapes::{is_pair, linear_shapes, CollShape, ItemShapes, ScopeShapes};

/// How a value is held, given the shape it was written with.
#[derive(Clone, Debug, PartialEq)]
enum Held {
    /// As written.
    Written,
    /// As one tuple of the parts that are not tuples, or the part itself if there is one.
    Flat,
    /// As the same tuple, with each field held in its own way.
    Fields(Vec<Held>),
    /// A row with no key, as `(flat row, ())`.
    Bare,
}
use Held::*;

/// The parts of a value that are not tuples, in order, as text and as paths.
fn parts(shape: &Shape, path: &mut Vec<usize>, out: &mut Vec<(Vec<usize>, Shape)>) {
    match shape {
        Shape::Unit => {}
        Shape::Prod(fields) => for (i, field) in fields.iter().enumerate() {
            path.push(i);
            parts(field, path, out);
            path.pop();
        },
        other => out.push((path.clone(), other.clone())),
    }
}

fn parts_of(shape: &Shape) -> Vec<(Vec<usize>, Shape)> {
    let mut out = Vec::new();
    parts(shape, &mut Vec::new(), &mut out);
    out
}

fn flat(shape: &Shape) -> Shape {
    let mut parts: Vec<_> = parts_of(shape).into_iter().map(|(_, shape)| shape).collect();
    match parts.len() { 0 => Shape::Unit, 1 => parts.remove(0), _ => Shape::Prod(parts) }
}

fn fields(shape: &Shape) -> &[Shape] {
    let Shape::Prod(fields) = shape else { panic!("expected a tuple, got {shape}") };
    fields
}

fn select(x: &str, path: &[usize]) -> String { path.iter().fold(x.to_owned(), |x, i| format!("{x}.{i}")) }
fn tuple(fields: Vec<String>) -> String { format!("({})", fields.join(", ")) }

impl Held {
    /// The normal form of a row.
    fn normal(row: &Shape) -> Self { if is_pair(row) { Fields(vec![Flat, Flat]) } else { Bare } }

    fn shape(&self, written: &Shape) -> Shape {
        match self {
            Written => written.clone(),
            Flat => flat(written),
            Fields(held) => Shape::Prod(held.iter().zip(fields(written)).map(|(h, s)| h.shape(s)).collect()),
            Bare => Shape::Prod(vec![flat(written), Shape::Unit]),
        }
    }

    fn as_written(&self, written: &Shape) -> bool { self.shape(written) == *written }

    /// The value as written, from `x`, the value as held.
    fn read(&self, written: &Shape, x: &str) -> String {
        if self.as_written(written) { return x.into(); }
        match self {
            Written => x.into(),
            Flat => {
                fn build(shape: &Shape, x: &str, one: bool, next: &mut usize) -> String {
                    match shape {
                        Shape::Unit => "()".into(),
                        Shape::Prod(fields) => tuple(fields.iter().map(|f| build(f, x, one, next)).collect()),
                        _ if one => x.into(),
                        _ => { *next += 1; format!("{x}.{}", *next - 1) }
                    }
                }
                build(written, x, parts_of(written).len() == 1, &mut 0)
            }
            Fields(held) => tuple(held.iter().zip(fields(written)).enumerate().map(|(i, (h, s))| h.read(s, &format!("{x}.{i}"))).collect()),
            Bare => Flat.read(written, &format!("{x}.0")),
        }
    }

    /// The value as held, from `x`, the value as written.
    fn write(&self, written: &Shape, x: &str) -> String {
        if self.as_written(written) { return x.into(); }
        match self {
            Written => x.into(),
            Flat => {
                let mut parts: Vec<_> = parts_of(written).into_iter().map(|(path, _)| select(x, &path)).collect();
                match parts.len() { 0 => "()".into(), 1 => parts.remove(0), _ => tuple(parts) }
            }
            Fields(held) => tuple(held.iter().zip(fields(written)).enumerate().map(|(i, (h, s))| h.write(s, &format!("{x}.{i}"))).collect()),
            Bare => format!("({}, ())", Flat.write(written, x)),
        }
    }

    /// Where the parts of the written value are in the held one, for the names a lambda gave them.
    fn moves(&self, written: &Shape, from: &mut Vec<usize>, to: &mut Vec<usize>, out: &mut Vec<(Vec<usize>, Vec<usize>)>) {
        if self.as_written(written) || matches!(written, Shape::Prod(_)) && matches!(self, Fields(_)) { out.push((from.clone(), to.clone())); }
        match (self, written) {
            (Bare, _) => { to.push(0); Flat.moves(written, from, to, out); to.pop(); }
            (Flat, _) if !self.as_written(written) => {
                let parts = parts_of(written);
                for (i, (path, _)) in parts.iter().enumerate() {
                    let at = if parts.len() == 1 { to.clone() } else { [&to[..], &[i]].concat() };
                    out.push(([&from[..], path].concat(), at));
                }
            }
            (_, Shape::Prod(shapes)) => for (i, shape) in shapes.iter().enumerate() {
                let held = if let Fields(held) = self { &held[i] } else { &Written };
                from.push(i);
                to.push(i);
                held.moves(shape, from, to, out);
                from.pop();
                to.pop();
            },
            _ => {}
        }
    }
}

/// `lambda` over the held form of its input, giving what `body` writes over its result.
fn over(lambda: &Lambda, input: &Shape, held: &Held, body: impl Fn(&str) -> String) -> Lambda {
    let composed = Lambda::compose("x", &[(lambda, held.read(input, "x"))], |out| body(&out[0]));
    let mut moves = Vec::new();
    held.moves(input, &mut Vec::new(), &mut Vec::new(), &mut moves);
    let written = crate::lambda::print::pattern_names(&lambda.src);
    let names = moves.into_iter().filter_map(|(from, to)| Some((to, written.get(&from)?.clone()))).collect();
    super::canonical::respell(&composed, &held.shape(input), &names).unwrap_or(composed)
}

/// A map from one held form of a row to another.
fn between(row: &Shape, from: &Held, to: &Held) -> Lambda {
    let identity = Lambda::new("let x = input in x".into(), &corgi::Scope::default());
    over(&identity, row, from, |x| to.write(row, x))
}

/// How the readers of a collection want its rows.
#[derive(Clone, Copy, Debug, Default)]
struct Readers {
    /// An output, an `inspect`, or something only they read, wants them as written.
    written: bool,
    /// A half join reads them as its stream, and wants the time that `lift` wrote as it is.
    stream: bool,
    /// `scale` reads them, and wants the row inside each in normal form.
    scaled: bool,
    /// Something wants the normal form.
    normal: bool,
    /// A join reads them as an index, so their key must be held as the other side's is.
    joined: bool,
    /// A reduction publishes the index it makes, and its key is not flat. They want the key as written.
    keyed: bool,
    /// Reductions that read them.
    reductions: usize,
}

impl Readers {
    fn add(&mut self, other: Readers) {
        self.written |= other.written;
        self.stream |= other.stream;
        self.scaled |= other.scaled;
        self.normal |= other.normal;
        self.joined |= other.joined;
        self.reductions += other.reductions;
        self.keyed |= other.keyed;
    }

    /// The form for the rows of an operator that is not an index.
    fn rows(&self, row: &Shape) -> Held {
        // `as-of-drop` looks for the time where `lift` put it, so keep it there if any reader needs it.
        if self.stream { Fields(vec![Flat, Fields(vec![Flat, Written])]) }
        else if self.normal { Held::normal(row) }
        else if self.written { Written }
        else if self.scaled { Fields(vec![Held::normal(&fields(row)[0]), Written]) }
        else if self.keyed { KEYED.into() }
        else { Held::normal(row) }
    }

    /// The form for the rows of an `arrange`.
    fn index(&self, row: &Shape) -> Held {
        if self.written && self.key_is_free(row) { return Written; }
        // A reduction's output has the key of its input.
        if self.keyed && self.reductions == 1 && !(self.written || self.stream || self.scaled || self.normal) { return KEYED.into(); }
        Held::normal(row)
    }

    fn key_is_free(&self, row: &Shape) -> bool { !self.joined || Flat.as_written(&fields(row)[0]) }
}

/// The rows of an index with its key as written.
const KEYED: [Held; 2] = [Written, Flat];
impl From<[Held; 2]> for Held { fn from(sides: [Held; 2]) -> Self { Fields(sides.into()) } }

const NORMAL: Readers = Readers { written: false, stream: false, scaled: false, normal: true, joined: false, reductions: 0, keyed: false };
const WRITTEN: Readers = Readers { written: true, normal: false, ..NORMAL };
const STREAM: Readers = Readers { stream: true, normal: false, ..NORMAL };
const SCALED: Readers = Readers { scaled: true, normal: false, ..NORMAL };
const JOINED: Readers = Readers { joined: true, ..NORMAL };

/// The readers of each collection made in a scope.
struct ScopeReaders { items: Vec<ItemReaders>, imports: Vec<Readers> }
enum ItemReaders { Op(Readers), Sub(ScopeReaders) }

/// Find the readers of each collection, last to first. `exports` are the readers of the scope's
/// exports in its parent.
fn readers(scope: &Scope, shapes: &ScopeShapes, exports: &[Readers]) -> ScopeReaders {
    let mut items: Vec<Vec<Readers>> = scope.items.iter().map(|item| match item {
        Item::Op(_) => vec![Readers::default()],
        Item::Sub(child) => vec![Readers::default(); child.exports.len()],
    }).collect();
    let mut imports = vec![Readers::default(); scope.imports.len()];
    let mut add = |items: &mut Vec<Vec<Readers>>, r: &Ref, with: Readers| match r {
        Ref::Local(i) => items[*i][0].add(with),
        Ref::ChildExport(i, e) => items[*i][*e].add(with),
        Ref::Import(i) => imports[*i].add(with),
        Ref::Var(_) => {}
    };
    for bind in &scope.binds { add(&mut items, &bind.value, NORMAL); }
    for (export, &with) in scope.exports.iter().zip(exports) { add(&mut items, &export.value, with); }
    let mut out = Vec::new();
    for (i, item) in scope.items.iter().enumerate().rev() {
        let node = match item {
            Item::Op(node) => node,
            Item::Sub(child) => {
                let ItemShapes::Sub(inner) = &shapes.items[i] else { unreachable!("a scope's shapes are a scope's") };
                let inner = readers(child, inner, &items[i]);
                for (import, &with) in child.imports.iter().zip(&inner.imports) {
                    if let Source::Parent(r) = &import.from { add(&mut items, r, with); }
                }
                out.push(ItemReaders::Sub(inner));
                continue;
            }
        };
        let mine = items[i][0];
        let row = shapes.of(&Ref::Local(i)).expect("inferred").row;
        match node {
            // These give the rows they read, so they pass on what is wanted of them.
            Node::Linear { input, ops } if ops.iter().all(keeps_rows) => add(&mut items, input, Readers { joined: false, ..mine }),
            Node::Concat(inputs) => for r in inputs { add(&mut items, r, Readers { joined: false, ..mine }); },
            Node::Arrange(input) => add(&mut items, input, Readers { joined: mine.joined, ..match mine.index(&row) {
                Written => WRITTEN,
                held if held == KEYED.into() => Readers { keyed: true, normal: false, ..NORMAL },
                _ => NORMAL,
            } }),
            Node::Reduce { input, .. } => {
                let keyed = mine.written && !mine.joined && !Flat.as_written(&fields(&row)[0]);
                add(&mut items, input, Readers { reductions: 1, keyed, normal: false, ..NORMAL });
            }
            Node::Join { left, right, .. } => for r in [left, right] { add(&mut items, r, JOINED); },
            Node::HalfJoin { stream, arrangement, .. } => { add(&mut items, stream, STREAM); add(&mut items, arrangement, JOINED); }
            Node::Inspect { input, .. } => add(&mut items, input, WRITTEN),
            Node::Linear { input, ops } => {
                // A lambda can read any form, so a chain that starts with one wants none.
                add(&mut items, input, match ops.iter().find(|op| !keeps_rows(op)) {
                    // `scale` gives the row it reads, so one that is wanted as written is read as written.
                    Some(LinearOp::Scale) if matches!(ops.last(), Some(LinearOp::Scale)) && mine.rows(&row) == Written => WRITTEN,
                    Some(LinearOp::Scale) => SCALED,
                    Some(LinearOp::Lift) => NORMAL,
                    _ => Readers::default(),
                });
            }
        }
        out.push(ItemReaders::Op(mine));
    }
    out.reverse();
    ScopeReaders { items: out, imports }
}

fn keeps_rows(op: &LinearOp) -> bool { matches!(op, LinearOp::Filter(_) | LinearOp::Negate) }

/// A collection's rows: their shape as written, and how they are held.
#[derive(Clone, Debug)]
struct Rows {
    written: Shape,
    held: Held,
    /// Whether this is already an index, which an `arrange` reuses.
    index: bool,
}

impl Rows {
    fn new(written: Shape, held: Held) -> Self { Rows { written, held, index: false } }
    fn index(self) -> Self { Rows { index: true, ..self } }
    fn shape(&self) -> Shape { self.held.shape(&self.written) }
    /// How the key and value of an index are held.
    fn sides(&self) -> [Held; 2] {
        match &self.held { Fields(held) => [held[0].clone(), held[1].clone()], Written => [Written, Written], Flat | Bare => unreachable!("an index has pairs") }
    }
}

/// A scope as it is rebuilt. Its items refer to each other by their new positions.
struct Builder {
    items: Vec<Item>,
    labels: Vec<String>,
    /// The rows of each item, one per export for a child scope.
    rows: Vec<Vec<Rows>>,
    imports: Vec<Rows>,
    vars: Vec<Rows>,
    changed: usize,
}

impl Builder {
    fn rows(&self, r: &Ref) -> &Rows {
        match r {
            Ref::Local(i) => &self.rows[*i][0],
            Ref::ChildExport(i, e) => &self.rows[*i][*e],
            Ref::Import(i) => &self.imports[*i],
            Ref::Var(v) => &self.vars[*v],
        }
    }

    fn push(&mut self, item: Item, label: &str, rows: Vec<Rows>) -> Ref {
        self.items.push(item);
        self.labels.push(label.into());
        self.rows.push(rows);
        Ref::Local(self.items.len() - 1)
    }

    fn op(&mut self, node: Node, label: &str, rows: Rows) -> Ref { self.push(Item::Op(node), label, vec![rows]) }

    /// The rows of `r`, held as `held`.
    fn hold(&mut self, r: Ref, held: Held, label: &str) -> Ref {
        let rows = self.rows(&r).clone();
        if held.shape(&rows.written) == rows.shape() { return r; }
        self.changed += 1;
        let map = between(&rows.written, &rows.held, &held);
        self.op(Node::Linear { input: r, ops: vec![LinearOp::Project(map)] }, label, Rows::new(rows.written, held))
    }

    fn normal(&mut self, r: Ref, label: &str) -> Ref {
        let held = Held::normal(&self.rows(&r).written);
        self.hold(r, held, label)
    }

    /// An index of the rows of `r` in normal form, for a join whose sides hold their keys differently.
    /// `r` is one already, unless it is a trace or an index an output publishes.
    fn normal_index(&mut self, r: Ref, label: &str) -> Ref {
        let normal = self.normal(r.clone(), label);
        if normal == r { return r; }
        let rows = self.rows(&normal).clone().index();
        self.op(Node::Arrange(normal), label, rows)
    }
}

/// How a chain should hold its rows before each op and after the last, given what is wanted of it, so
/// that each op can read what the one before gives. `steps` are the shapes there, as written.
fn wanted(ops: &[LinearOp], steps: &[Shape], want: Held) -> Vec<Held> {
    let mut wanted = vec![want];
    for (i, op) in ops.iter().enumerate().rev() {
        let after = wanted.last().unwrap().clone();
        wanted.push(match op {
            LinearOp::Filter(_) | LinearOp::Negate => after,
            LinearOp::Scale => Fields(vec![after, Written]),
            LinearOp::Project(_) | LinearOp::FlatMap(_) | LinearOp::JoinFunction(_) | LinearOp::Lift => Held::normal(&steps[i]),
        });
    }
    wanted.reverse();
    wanted
}

/// Whether a chain moves whole rows before any lambda can rewrite them, so that it must read them as `wanted`.
fn moves_rows(ops: &[LinearOp]) -> bool { matches!(ops.iter().find(|op| !keeps_rows(op)), Some(LinearOp::Scale | LinearOp::Lift)) }

/// Rewrite a chain to read `rows` as held. It gives them as `targets` ends, but for a chain that
/// ends with `lift`, or only filters.
fn linear(ops: Vec<LinearOp>, rows: Rows, steps: &[Shape], targets: &[Held], changed: &mut usize) -> (Vec<LinearOp>, Rows) {
    let mut held = rows.held;
    let mut out = Vec::new();
    for (i, op) in ops.into_iter().enumerate() {
        let (row, next, target) = (&steps[i], &steps[i + 1], &targets[i + 1]);
        let same = held.as_written(row) && target.as_written(next);
        // A map that only moves fields is spelled one way, so that it equals another that makes the same rows.
        let same = same && !matches!(&op, LinearOp::Project(f) if super::canonical::moves_fields(f, row));
        match op {
            LinearOp::Filter(f) if !held.as_written(row) => {
                *changed += 1;
                out.push(LinearOp::Filter(over(&f, row, &held, |keep| keep.into())));
            }
            LinearOp::Filter(_) | LinearOp::Negate => out.push(op),
            LinearOp::Project(_) | LinearOp::FlatMap(_) | LinearOp::JoinFunction(_) if same => { out.push(op); held = target.clone(); }
            LinearOp::Project(f) => {
                *changed += 1;
                out.push(LinearOp::Project(over(&f, row, &held, |y| target.write(next, y))));
                held = target.clone();
            }
            LinearOp::FlatMap(f) => {
                *changed += 1;
                let each = target.write(next, "y");
                out.push(LinearOp::FlatMap(over(&f, row, &held, |list| if each == "y" { list.into() } else { format!("{list} map (y -> {each})") })));
                held = target.clone();
            }
            LinearOp::JoinFunction(f) => {
                *changed += 1;
                let each = target.write(next, "y");
                out.push(LinearOp::JoinFunction(over(&f, row, &held, |list| if each == "y" { list.into() } else { format!("{list} map ((y, t, d) -> ({each}, t, d))") })));
                held = target.clone();
            }
            LinearOp::Scale | LinearOp::Lift => {
                let need = &targets[i];
                if need.shape(row) != held.shape(row) {
                    *changed += 1;
                    out.push(LinearOp::Project(between(row, &held, need)));
                }
                held = match (&op, need) {
                    (LinearOp::Scale, _) => target.clone(),
                    // The time goes beside the value as it is.
                    (_, Fields(sides)) => Fields(vec![sides[0].clone(), Fields(vec![sides[1].clone(), Written])]),
                    _ => unreachable!("`lift` reads pairs"),
                };
                out.push(op);
            }
        }
    }
    (out, Rows::new(steps.last().unwrap().clone(), held))
}

/// Whether `lambda` gives its answer whatever the key.
fn ignores_key(lambda: &Lambda, input: &Shape) -> bool {
    lambda.graph().ok()
        .and_then(|graph| crate::lambda::normalize::canonical(graph, input).ok())
        .and_then(|graph| Some(corgi::analyze_demand(&graph, input, &corgi::Demand::All).ok()?.input_demand().clone()))
        .is_some_and(|demand| matches!(demand, corgi::Demand::Prod(sides) if sides[0] == corgi::Demand::None))
}

/// Rewrite a reducer to read keys and values as held, and to give values as `out`.
fn reducer(reducer: Reducer, limit: Option<usize>, input: &CollShape, sides: &[Held; 2], given: &Shape, out: &Held, changed: &mut usize) -> Reducer {
    let (key, val) = (&fields(&input.row)[0], &fields(&input.row)[1]);
    let lambda = reducer.lambda();
    // These say nothing about the value's shape, and give it as they read it.
    let any = [Sugar::Min, Sugar::Distinct].iter().any(|s| s.lambda() == lambda) && out == &sides[1]
        || Sugar::Count.lambda() == lambda
        || limit == Some(1) && crate::reducers::key_set("_") == lambda;
    let argument = |key: Shape, val: Shape| Shape::Prod(vec![key, Shape::List(Box::new(Shape::Prod(vec![val, input.diff.clone()])))]);
    let same = sides[1].as_written(val) && out.as_written(given)
        && (sides[0].as_written(key) || ignores_key(&lambda, &argument(key.clone(), val.clone())));
    if any || same { return reducer; }
    *changed += 1;
    let one = sides[1].read(val, "v");
    let vals = if one == "v" { "vals".into() } else { format!("vals map ((v, d) -> ({one}, d))") };
    let each = out.write(given, "v");
    let composed = Lambda::compose("(k, vals)", &[(&lambda, format!("({}, {vals})", sides[0].read(key, "k")))],
        |list| if each == "v" { list[0].clone() } else { format!("{} map ((v, d) -> ({each}, d))", list[0]) });
    // The names of the values are inside a list, which the pattern does not reach.
    let mut moves = Vec::new();
    sides[0].moves(key, &mut vec![0], &mut vec![0], &mut moves);
    moves.push((vec![1], vec![1]));
    let written = crate::lambda::print::pattern_names(&lambda.src);
    let names = moves.into_iter().filter_map(|(from, to)| Some((to, written.get(&from)?.clone()))).collect();
    let held = argument(sides[0].shape(key), sides[1].shape(val));
    Reducer::Expr(super::canonical::respell(&composed, &held, &names).unwrap_or(composed))
}

/// Rewrite a scope, given how its imports are held. Returns how its exports are.
fn rewrite(scope: &mut Scope, shapes: &ScopeShapes, readers: &ScopeReaders, imports: Vec<Rows>, level: Level, root: bool) -> (Vec<Rows>, usize) {
    let vars: Vec<_> = shapes.vars.iter().map(|var| {
        let row = var.as_ref().expect("inferred").row.clone();
        let held = Held::normal(&row);
        Rows::new(row, held)
    }).collect();
    for (var, rows) in scope.vars.iter_mut().zip(&vars) { if var.shape.is_some() { var.shape = Some(rows.shape()); } }
    let labelled = scope.labels.len() == scope.items.len();
    let mut out = Builder { items: Vec::new(), labels: Vec::new(), rows: Vec::new(), imports, vars, changed: 0 };
    let mut moved: Vec<usize> = Vec::new();
    let at = |moved: &[usize], r: &mut Ref| if let Ref::Local(i) | Ref::ChildExport(i, _) = r { *i = moved[*i]; };
    for (i, item) in std::mem::take(&mut scope.items).into_iter().enumerate() {
        let label = if labelled { scope.labels[i].as_str() } else { "" };
        let (mut node, mine) = match (item, &readers.items[i]) {
            (Item::Op(node), ItemReaders::Op(mine)) => (node, mine),
            (Item::Sub(mut child), ItemReaders::Sub(inner)) => {
                let ItemShapes::Sub(shapes) = &shapes.items[i] else { unreachable!("a scope's shapes are a scope's") };
                let imports = child.imports.iter_mut().map(|import| {
                    let Source::Parent(r) = &mut import.from else { unreachable!("a child imports from its parent") };
                    at(&moved, r);
                    let rows = out.rows(r).clone();
                    if import.shape.is_some() { import.shape = Some(rows.shape()); }
                    rows
                }).collect();
                let kind = child.kind;
                let (mut rows, changed) = rewrite(&mut child, shapes, inner, imports, level.enter(kind), false);
                out.changed += changed;
                // Leaving a loop changes times, so its indexes do not leave with their rows.
                if kind == ScopeKind::Loop { for rows in &mut rows { rows.index = false; } }
                out.push(Item::Sub(child), label, rows);
                moved.push(out.items.len() - 1);
                continue;
            }
            _ => unreachable!("an item's readers match it"),
        };
        let read = node.refs().next().and_then(|r| shapes.of(r));
        node.for_each_ref(|r| at(&moved, r));
        let row = shapes.of(&Ref::Local(i)).expect("inferred").row;
        let mut changed = 0;
        match node {
            Node::Linear { input, ops } => {
                let steps = linear_shapes(&ops, out.rows(&input).written.clone(), level).expect("the program was typed");
                let targets = wanted(&ops, &steps, mine.rows(&row));
                let input = if moves_rows(&ops) { out.hold(input, targets[0].clone(), label) } else { input };
                let rows = out.rows(&input).clone();
                let (ops, rows) = linear(ops, rows, &steps, &targets, &mut changed);
                out.op(Node::Linear { input, ops }, label, rows);
            }
            Node::Concat(inputs) => {
                let held = mine.rows(&row);
                let inputs = inputs.into_iter().map(|r| out.hold(r, held.clone(), label)).collect();
                out.op(Node::Concat(inputs), label, Rows::new(row, held));
            }
            Node::Arrange(input) => {
                let input = if out.rows(&input).index { input } else { out.hold(input, mine.index(&row), label) };
                let rows = out.rows(&input).clone().index();
                out.op(Node::Arrange(input), label, rows);
            }
            Node::Join { mut left, mut right, projection } => {
                let key = |rows: &Rows| fields(&rows.shape())[0].clone();
                if key(out.rows(&left)) != key(out.rows(&right)) {
                    left = out.normal_index(left, label);
                    right = out.normal_index(right, label);
                }
                let (l, r) = (out.rows(&left).clone(), out.rows(&right).clone());
                let input = Shape::Prod(vec![fields(&l.written)[0].clone(), Shape::Prod(vec![fields(&l.written)[1].clone(), fields(&r.written)[1].clone()])]);
                let ([key, lval], [_, rval]) = (l.sides(), r.sides());
                let read = Fields(vec![key, Fields(vec![lval, rval])]);
                let held = mine.rows(&row);
                let projection = if read.as_written(&input) && held.as_written(&row) { projection } else {
                    changed += 1;
                    over(&projection, &input, &read, |y| held.write(&row, y))
                };
                out.op(Node::Join { left, right, projection }, label, Rows::new(row, held));
            }
            Node::HalfJoin { stream, arrangement, strict, projection } => {
                let stream = out.hold(stream, Fields(vec![Flat, Fields(vec![Flat, Written])]), label);
                let arrangement = out.normal_index(arrangement, label);
                let (s, a) = (out.rows(&stream).written.clone(), out.rows(&arrangement).clone());
                let [val, time] = fields(&fields(&s)[1]) else { unreachable!("a stream carries its time") };
                let input = Shape::Prod(vec![fields(&s)[0].clone(), Shape::Prod(vec![Shape::Prod(vec![val.clone(), fields(&a.written)[1].clone()]), time.clone()])]);
                let read = Fields(vec![Flat, Fields(vec![Fields(vec![Flat, a.sides()[1].clone()]), Written])]);
                let held = mine.rows(&row);
                let projection = if read.as_written(&input) && held.as_written(&row) { projection } else {
                    changed += 1;
                    over(&projection, &input, &read, |y| held.write(&row, y))
                };
                out.op(Node::HalfJoin { stream, arrangement, strict, projection }, label, Rows::new(row, held));
            }
            Node::Reduce { input, reducer: given, limit } => {
                let sides = out.rows(&input).sides();
                let (key, val) = (&fields(&row)[0], &fields(&row)[1]);
                // Publish this index if its key is as written. Otherwise a map after it writes both.
                let held = if mine.written && sides[0].as_written(key) { Written } else { Flat };
                let given = reducer(given, limit, &read.expect("inferred"), &sides, val, &held, &mut changed);
                let rows = Rows::new(row.clone(), Fields(vec![sides[0].clone(), held])).index();
                out.op(Node::Reduce { input, reducer: given, limit }, label, rows);
            }
            Node::Inspect { input, label: name } => {
                let input = out.hold(input, Written, label);
                out.op(Node::Inspect { input, label: name }, label, Rows::new(row, Written));
            }
        }
        out.changed += changed;
        moved.push(out.items.len() - 1);
    }
    for bind in &mut scope.binds {
        at(&moved, &mut bind.value);
        bind.value = out.normal(bind.value.clone(), &format!("set {}", scope.vars[bind.var].name));
    }
    let exports = scope.exports.iter_mut().map(|export| {
        at(&moved, &mut export.value);
        if root { export.value = out.hold(export.value.clone(), Written, &format!("output {}", export.name)); }
        let rows = out.rows(&export.value).clone();
        if export.shape.is_some() { export.shape = Some(rows.shape()); }
        rows
    }).collect();
    for (_, r) in &mut scope.names { at(&moved, r); }
    scope.items = out.items;
    if labelled { scope.labels = out.labels; }
    (exports, out.changed)
}

/// Hold the rows of `program` in normal form. Returns the number of operators changed or added.
/// Does nothing to a program whose shapes are not all known.
pub(super) fn run(program: &mut Program, shapes: &ScopeShapes) -> usize {
    let imports = program.root.imports.iter().zip(&shapes.imports).map(|(import, shape)| {
        Rows { written: shape.as_ref().expect("inferred").row.clone(), held: Written, index: matches!(import.from, Source::Trace(_)) }
    }).collect();
    let readers = readers(&program.root, shapes, &vec![WRITTEN; program.root.exports.len()]);
    let level = Level::root(program.root_width());
    rewrite(&mut program.root, shapes, &readers, imports, level, true).1
}
