//! Hold the keys and values of arrangements in one form, so that their shape never costs an index.
//!
//! Rows have any shape. To `arrange` them they must be pairs, and from there the split into key and
//! value is real. This pass starts from the arrangements, and leaves other rows alone. It holds each
//! key, and each value, as one flat tuple without `()` or one-field tuples. So arrangements by `k`,
//! `(k)` and `(k, ())` are the same, and `(a, b)` and `((a, b), ())` are not: their keys differ.
//! What makes the rows of an arrangement writes that form, and what reads it is rewritten to match.
//!
//! Some arrangements keep the shape they were written with: a bound trace, which this program does
//! not build, one that an output publishes, and the key of one that a half join reads, as its other
//! input is not arranged. The two sides of a join have one form of key, so if one side keeps its
//! shape then the other does too.
//!
//! Flattening keeps the order of rows, which `min`, `collect` and `limit` read. Lists and enums are
//! held as written.

use corgi::Shape;
use crate::ir::{Lambda, LinearOp, Reducer};
use crate::lambda::print::{pattern_names, Names};
use crate::level::Level;
use crate::parse::Reducer as Sugar;
use crate::scope_ir::{Item, Node, Program, Ref, Scope, ScopeKind, Source};
use crate::shapes::{linear_shapes, ItemShapes, ScopeShapes};
use super::canonical::respell;

type Path = Vec<usize>;

/// The parts of a value that are not tuples, in order.
fn parts(shape: &Shape) -> Vec<(Path, Shape)> {
    match shape {
        Shape::Unit => Vec::new(),
        Shape::Prod(fields) => fields.iter().enumerate().flat_map(|(i, field)| {
            parts(field).into_iter().map(move |(path, shape)| ([&[i], &path[..]].concat(), shape))
        }).collect(),
        other => vec![(Vec::new(), other.clone())],
    }
}

/// One tuple of the parts, or the part itself if there is one.
fn flat(shape: &Shape) -> Shape {
    let mut parts: Vec<_> = parts(shape).into_iter().map(|(_, shape)| shape).collect();
    match parts.len() { 0 => Shape::Unit, 1 => parts.remove(0), _ => Shape::Prod(parts) }
}

fn fields(shape: &Shape) -> &[Shape] {
    let Shape::Prod(fields) = shape else { panic!("expected a tuple, got {shape}") };
    fields
}

fn select(x: &str, path: &[usize]) -> String { path.iter().fold(x.to_owned(), |x, i| format!("{x}.{i}")) }
fn tuple(fields: Vec<String>) -> String { format!("({})", fields.join(", ")) }

/// Which parts of a row are held flat. The rest is as written.
#[derive(Clone, Debug, Default, PartialEq)]
struct Held(Vec<Path>);

impl Held {
    /// Hold these parts of `row` flat. A part that is flat as written is not listed.
    fn new(row: &Shape, paths: impl IntoIterator<Item = Path>) -> Self {
        Held(paths.into_iter().filter(|path| {
            let part = path.iter().fold(row, |shape, &i| &fields(shape)[i]);
            flat(part) != *part
        }).collect())
    }

    fn as_written(&self) -> bool { self.0.is_empty() }
    fn has(&self, path: &[usize]) -> bool { self.0.iter().any(|p| p == path) }

    /// Build something for `row`: `flat` gives it for a part held flat, and `same` for one as written.
    fn build<T>(&self, row: &Shape, at: &mut Path, flat: &dyn Fn(&Shape, &Path) -> T, same: &dyn Fn(&Shape, &Path) -> T, tuple: &dyn Fn(Vec<T>) -> T) -> T {
        if self.has(at) { return flat(row, at); }
        if !self.0.iter().any(|path| path.starts_with(at)) { return same(row, at); }
        tuple(fields(row).iter().enumerate().map(|(i, field)| {
            at.push(i);
            let built = self.build(field, at, flat, same, tuple);
            at.pop();
            built
        }).collect())
    }

    /// The shape of `row` as held.
    fn shape(&self, row: &Shape) -> Shape {
        self.build(row, &mut Vec::new(), &|part, _| flat(part), &|part, _| part.clone(), &Shape::Prod)
    }

    /// The row as written, from `x`, the row as held.
    fn read(&self, row: &Shape, x: &str) -> String {
        fn unflatten(shape: &Shape, parts: &mut dyn Iterator<Item = String>) -> String {
            match shape {
                Shape::Unit => "()".into(),
                Shape::Prod(fields) => tuple(fields.iter().map(|field| unflatten(field, parts)).collect()),
                _ => parts.next().expect("one for each part"),
            }
        }
        self.build(row, &mut Vec::new(), &|part, at| {
            let (x, one) = (select(x, at), parts(part).len() == 1);
            unflatten(part, &mut (0..).map(|i| if one { x.clone() } else { format!("{x}.{i}") }))
        }, &|_, at| select(x, at), &tuple)
    }

    /// The row as held, from `x`, the row as written.
    fn write(&self, row: &Shape, x: &str) -> String {
        self.build(row, &mut Vec::new(), &|part, at| {
            let mut parts: Vec<_> = parts(part).iter().map(|(path, _)| select(&select(x, at), path)).collect();
            match parts.len() { 0 => "()".into(), 1 => parts.remove(0), _ => tuple(parts) }
        }, &|_, at| select(x, at), &tuple)
    }

    /// The names a lambda gave to parts of `row` as written, for the same parts as held.
    fn names(&self, row: &Shape, written: Names) -> Names {
        written.into_iter().filter_map(|(path, name)| {
            let Some(at) = self.0.iter().find(|at| path.starts_with(at)) else { return Some((path, name)) };
            let parts = parts(at.iter().fold(row, |shape, &i| &fields(shape)[i]));
            let i = parts.iter().position(|(part, _)| *part == path[at.len()..])?;
            Some((if parts.len() == 1 { at.clone() } else { [&at[..], &[i]].concat() }, name))
        }).collect()
    }
}

/// `lambda` over rows as held, giving what `body` writes over its result.
fn over(lambda: &Lambda, row: &Shape, held: &Held, body: impl Fn(&str) -> String) -> Lambda {
    let composed = Lambda::compose("x", &[(lambda, held.read(row, "x"))], |out| body(&out[0]));
    respell(&composed, &held.shape(row), &held.names(row, pattern_names(&lambda.src))).unwrap_or(composed)
}

/// The key and the value of an arrangement, as positions in `Forms`.
type Index = [usize; 2];

/// Keys and values that must have one form, and whether that is the form they were written with.
#[derive(Default)]
struct Forms { same: Vec<usize>, written: Vec<bool> }

impl Forms {
    fn add(&mut self) -> usize {
        self.same.push(self.same.len());
        self.written.push(false);
        self.same.len() - 1
    }
    fn find(&self, mut i: usize) -> usize { while self.same[i] != i { i = self.same[i]; } i }
    fn join(&mut self, a: usize, b: usize) {
        let (a, b) = (self.find(a), self.find(b));
        self.written[a] |= self.written[b];
        self.same[b] = a;
    }
    fn keep(&mut self, i: usize) { let i = self.find(i); self.written[i] = true; }

    /// How the rows of an arrangement are held.
    fn held(&self, row: &Shape, index: Index) -> Held {
        Held::new(row, (0..2).filter(|&side| !self.written[self.find(index[side])]).map(|side| vec![side]))
    }
}

/// Which collections of a scope are arrangements. An item has one entry, or one per export for a child.
struct Arranged { items: Vec<Vec<Option<Index>>>, children: Vec<Option<Arranged>> }

impl Arranged {
    fn of(&self, imports: &[Option<Index>], r: &Ref) -> Option<Index> {
        match r {
            Ref::Local(i) => self.items[*i][0],
            Ref::ChildExport(i, e) => self.items[*i][*e],
            Ref::Import(i) => imports[*i],
            Ref::Var(_) => None,
        }
    }

    /// Find the arrangements of `scope`, and what holds of their forms. Also returns its exports.
    fn find(scope: &Scope, imports: &[Option<Index>], forms: &mut Forms) -> (Self, Vec<Option<Index>>) {
        let mut this = Arranged { items: Vec::new(), children: Vec::new() };
        for item in &scope.items {
            let of = |r: &Ref| this.of(imports, r);
            let index = |r: &Ref| of(r).expect("checked to be an arrangement");
            let (item, child) = match item {
                Item::Sub(child) => {
                    let imports: Vec<_> = child.imports.iter().map(|import| match &import.from { Source::Parent(r) => of(r), _ => None }).collect();
                    let (inner, exports) = Arranged::find(child, &imports, forms);
                    // Leaving a loop changes times, so an arrangement leaves as its rows.
                    (if child.kind == ScopeKind::Loop { vec![None; exports.len()] } else { exports }, Some(inner))
                }
                Item::Op(Node::Arrange(input)) => (vec![of(input).or_else(|| Some([forms.add(), forms.add()]))], None),
                Item::Op(Node::Reduce { input, reducer, .. }) => {
                    let [key, val] = index(input);
                    (vec![Some([key, if gives_values(reducer) { val } else { forms.add() }])], None)
                }
                Item::Op(node) => {
                    match node {
                        Node::Join { left, right, .. } => forms.join(index(left)[0], index(right)[0]),
                        // The stream is not arranged, so its key is as written.
                        Node::HalfJoin { arrangement, .. } => forms.keep(index(arrangement)[0]),
                        _ => {}
                    }
                    (vec![None], None)
                }
            };
            this.items.push(item);
            this.children.push(child);
        }
        let exports = scope.exports.iter().map(|export| this.of(imports, &export.value)).collect();
        (this, exports)
    }
}

/// Whether a reducer gives values that it reads, whatever their shape.
fn gives_values(reducer: &Reducer) -> bool { [Sugar::Min, Sugar::Distinct].iter().any(|sugar| sugar.lambda() == reducer.lambda()) }

/// A collection's rows: their shape as written, how they are held, and whether they are arranged.
#[derive(Clone, Debug)]
struct Rows { written: Shape, held: Held, arranged: bool }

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

    /// The rows of `r`, held as `held`.
    fn hold(&mut self, r: Ref, held: &Held, label: &str) -> Ref {
        let rows = self.rows(&r).clone();
        if rows.held == *held { return r; }
        let identity = Lambda::new("let x = input in x".into(), &corgi::Scope::default());
        let map = self.lambda(identity, &rows.written, &rows.held, |x| held.write(&rows.written, x));
        self.push(Item::Op(Node::Linear { input: r, ops: vec![LinearOp::Project(map)] }), label, vec![Rows { held: held.clone(), arranged: false, ..rows }])
    }

    /// `lambda` over rows as held. `each` writes the result, from its name.
    fn lambda(&mut self, mut lambda: Lambda, row: &Shape, held: &Held, each: impl Fn(&str) -> String) -> Lambda {
        if held.as_written() && each("y") == "y" {
            // Simplify the graph as for a rewritten lambda, so that equal ones are equal. The text stays.
            if let Some(simple) = respell(&lambda, row, &Names::new()) { lambda.graph = simple.graph; }
            return lambda;
        }
        self.changed += 1;
        over(&lambda, row, held, each)
    }

    /// Rewrite a chain to read rows as `held`, and its last lambda that makes rows to give them as
    /// `target`. `steps` are the written shapes before each op and after the last. Returns how the
    /// chain gives its rows: a chain without such a lambda gives what it reads.
    fn linear(&mut self, ops: Vec<LinearOp>, held: Held, steps: &[Shape], target: &Held) -> (Vec<LinearOp>, Held) {
        let written = Held::default();
        let last = ops.iter().rposition(|op| !keeps_rows(op));
        let mut held = held;
        let ops = ops.into_iter().enumerate().map(|(i, op)| {
            let (row, next) = (&steps[i], &steps[i + 1]);
            let to = if last == Some(i) { target } else { &written };
            let (op, gives) = match op {
                LinearOp::Filter(f) => (LinearOp::Filter(self.lambda(f, row, &held, |keep| keep.into())), None),
                LinearOp::Negate => (op, None),
                LinearOp::Project(f) => (LinearOp::Project(self.lambda(f, row, &held, |y| to.write(next, y))), Some(to)),
                LinearOp::FlatMap(f) => (LinearOp::FlatMap(self.lambda(f, row, &held, |list| {
                    if to.as_written() { list.into() } else { format!("{list} map (y -> {})", to.write(next, "y")) }
                })), Some(to)),
                LinearOp::JoinFunction(f) => (LinearOp::JoinFunction(self.lambda(f, row, &held, |list| {
                    if to.as_written() { list.into() } else { format!("{list} map ((y, t, d) -> ({}, t, d))", to.write(next, "y")) }
                })), Some(to)),
                // These read rows as written, and give them so.
                LinearOp::Scale | LinearOp::Lift => (op, Some(&written)),
            };
            if let Some(gives) = gives { held = gives.clone(); }
            op
        }).collect();
        (ops, held)
    }

    /// Rewrite a reducer to read `row`, a key and a value, as `held`, and to give the value `given` as `out`.
    fn reducer(&mut self, reducer: Reducer, limit: Option<usize>, row: &Shape, diff: &Shape, held: &Held, given: &Shape, out: &Held) -> Reducer {
        let lambda = reducer.lambda();
        // These read nothing of the key or the value but whether two are equal.
        if gives_values(&reducer) || Sugar::Count.lambda() == lambda || limit == Some(1) && crate::reducers::key_set("_") == lambda { return reducer; }
        let argument = |row: &Shape| Shape::Prod(vec![fields(row)[0].clone(), Shape::List(Box::new(Shape::Prod(vec![fields(row)[1].clone(), diff.clone()])))]);
        let same = !held.has(&[1]) && !out.has(&[1]) && (held.as_written() || ignores_key(&lambda, &argument(row)));
        if same { return reducer; }
        self.changed += 1;
        // Written over the parts of a row `x`, so the key is `x.0` and one of the values is `x.1`.
        let side = |i: usize| Held(if held.has(&[i]) { vec![vec![]] } else { vec![] });
        let vals = if held.has(&[1]) { format!("vals map ((v, d) -> ({}, d))", side(1).read(&fields(row)[1], "v")) } else { "vals".into() };
        let composed = Lambda::compose("(k, vals)", &[(&lambda, format!("({}, {vals})", side(0).read(&fields(row)[0], "k")))], |list| {
            if out.has(&[1]) { format!("{} map ((v, d) -> ({}, d))", list[0], Held(vec![vec![]]).write(&fields(given)[1], "v")) } else { list[0].clone() }
        });
        // Values are in a list, which the pattern does not reach into, so only the key's names move.
        let names = Held(held.0.iter().filter(|path| path[0] == 0).cloned().collect()).names(row, pattern_names(&lambda.src));
        Reducer::Expr(respell(&composed, &argument(&held.shape(row)), &names).unwrap_or(composed))
    }
}

/// Whether an op gives rows that it reads, as they are.
fn keeps_rows(op: &LinearOp) -> bool { matches!(op, LinearOp::Filter(_) | LinearOp::Negate) }

/// Whether `lambda` gives its answer whatever the key.
fn ignores_key(lambda: &Lambda, input: &Shape) -> bool {
    lambda.graph().ok()
        .and_then(|graph| crate::lambda::normalize::canonical(graph, input).ok())
        .and_then(|graph| Some(corgi::analyze_demand(&graph, input, &corgi::Demand::All).ok()?.input_demand().clone()))
        .is_some_and(|demand| matches!(demand, corgi::Demand::Prod(sides) if sides[0] == corgi::Demand::None))
}

/// The form in which each item should give its rows, if all that reads them is one `arrange`, perhaps
/// through sums and filters. Then no map is needed between them.
fn targets(scope: &Scope, arranged: &Arranged, shapes: &ScopeShapes, forms: &Forms) -> Vec<Held> {
    let uses = super::structural::use_counts(scope, &vec![false; scope.items.len()]);
    let mut targets = vec![Held::default(); scope.items.len()];
    for (i, item) in scope.items.iter().enumerate().rev() {
        let Item::Op(node) = item else { continue };
        let target = match node {
            Node::Arrange(_) => forms.held(&shapes.of(&Ref::Local(i)).expect("inferred").row, arranged.items[i][0].expect("an arrangement")),
            Node::Concat(_) => targets[i].clone(),
            Node::Linear { ops, .. } if ops.iter().all(keeps_rows) => targets[i].clone(),
            _ => continue,
        };
        for r in node.refs() {
            if let Ref::Local(j) = r { if uses[*j] == 1 { targets[*j] = target.clone(); } }
        }
    }
    targets
}

/// Rewrite a scope, given the rows of its imports. Returns the rows of its exports.
fn rewrite(scope: &mut Scope, shapes: &ScopeShapes, arranged: &Arranged, forms: &Forms, imports: Vec<Rows>, level: Level) -> (Vec<Rows>, usize) {
    let written = Held::default();
    let targets = targets(scope, arranged, shapes, forms);
    let vars = shapes.vars.iter().map(|var| Rows { written: var.as_ref().expect("inferred").row.clone(), held: written.clone(), arranged: false }).collect();
    let labelled = scope.labels.len() == scope.items.len();
    let mut out = Builder { items: Vec::new(), labels: Vec::new(), rows: Vec::new(), imports, vars, changed: 0 };
    let mut moved: Vec<usize> = Vec::new();
    let at = |moved: &[usize], r: &mut Ref| if let Ref::Local(i) | Ref::ChildExport(i, _) = r { *i = moved[*i]; };
    for (i, item) in std::mem::take(&mut scope.items).into_iter().enumerate() {
        let label = if labelled { scope.labels[i].as_str() } else { "" };
        let mut node = match item {
            Item::Op(node) => node,
            Item::Sub(mut child) => {
                let (ItemShapes::Sub(shapes), Some(arranged)) = (&shapes.items[i], &arranged.children[i]) else { unreachable!("a child scope is one in each") };
                let imports = child.imports.iter_mut().map(|import| {
                    let Source::Parent(r) = &mut import.from else { unreachable!("a child imports from its parent") };
                    at(&moved, r);
                    let rows = out.rows(r).clone();
                    if import.shape.is_some() { import.shape = Some(rows.held.shape(&rows.written)); }
                    rows
                }).collect();
                let kind = child.kind;
                let (rows, changed) = rewrite(&mut child, shapes, arranged, forms, imports, level.enter(kind));
                out.changed += changed;
                out.push(Item::Sub(child), label, rows);
                moved.push(out.items.len() - 1);
                continue;
            }
        };
        let read = node.refs().next().and_then(|r| shapes.of(r));
        node.for_each_ref(|r| at(&moved, r));
        let row = shapes.of(&Ref::Local(i)).expect("inferred").row;
        let target = targets[i].clone();
        let mut held = target.clone();
        let is_arranged = arranged.items[i][0].is_some();
        let node = match node {
            Node::Linear { input, ops } => {
                // These move whole rows, and have no lambda to rewrite.
                let whole = matches!(ops.iter().find(|op| !keeps_rows(op)), Some(LinearOp::Scale | LinearOp::Lift));
                let input = if whole { out.hold(input, &written, label) } else { input };
                let rows = out.rows(&input).clone();
                let steps = linear_shapes(&ops, rows.written, level).expect("the program was typed");
                let (ops, gives) = out.linear(ops, rows.held, &steps, &target);
                held = gives;
                Node::Linear { input, ops }
            }
            Node::Concat(inputs) => Node::Concat(inputs.into_iter().map(|r| out.hold(r, &held, label)).collect()),
            Node::Arrange(input) => {
                held = forms.held(&row, arranged.items[i][0].expect("an arrangement"));
                Node::Arrange(if out.rows(&input).arranged { input } else { out.hold(input, &held, label) })
            }
            Node::Join { left, right, projection } => {
                let (l, r) = (out.rows(&left), out.rows(&right));
                let ([key, a], [_, b]) = (fields(&l.written), fields(&r.written)) else { unreachable!("an arrangement has pairs") };
                let input = Shape::Prod(vec![key.clone(), Shape::Prod(vec![a.clone(), b.clone()])]);
                let read = [(l.held.has(&[0]), vec![0]), (l.held.has(&[1]), vec![1, 0]), (r.held.has(&[1]), vec![1, 1])];
                let read = Held::new(&input, read.into_iter().filter(|(flat, _)| *flat).map(|(_, path)| path));
                Node::Join { left, right, projection: out.lambda(projection, &input, &read, |y| held.write(&row, y)) }
            }
            Node::HalfJoin { stream, arrangement, strict, projection } => {
                let (s, a) = (out.rows(&stream), out.rows(&arrangement));
                let ([key, val], [_, b]) = (fields(&s.written), fields(&a.written)) else { unreachable!("both have pairs") };
                let [val, time] = fields(val) else { unreachable!("a stream carries its time") };
                let input = Shape::Prod(vec![key.clone(), Shape::Prod(vec![Shape::Prod(vec![val.clone(), b.clone()]), time.clone()])]);
                let read = Held::new(&input, a.held.has(&[1]).then(|| vec![1, 0, 1]));
                let stream = out.hold(stream, &written, label);
                Node::HalfJoin { stream, arrangement, strict, projection: out.lambda(projection, &input, &read, |y| held.write(&row, y)) }
            }
            Node::Reduce { input, reducer, limit } => {
                held = forms.held(&row, arranged.items[i][0].expect("an arrangement"));
                let from = out.rows(&input).held.clone();
                let read = read.expect("inferred");
                Node::Reduce { input, reducer: out.reducer(reducer, limit, &read.row, &read.diff, &from, &row, &held), limit }
            }
            Node::Inspect { input, label: name } => Node::Inspect { input: out.hold(input, &written, label), label: name },
        };
        let made = out.push(Item::Op(node), label, vec![Rows { written: row, held, arranged: is_arranged }]);
        if !is_arranged { out.hold(made, &target, label); }
        moved.push(out.items.len() - 1);
    }
    for bind in &mut scope.binds {
        at(&moved, &mut bind.value);
        bind.value = out.hold(bind.value.clone(), &written, &format!("set {}", scope.vars[bind.var].name));
    }
    let exports = scope.exports.iter_mut().map(|export| {
        at(&moved, &mut export.value);
        // What leaves a loop is not arranged.
        if scope.kind == ScopeKind::Loop { export.value = out.hold(export.value.clone(), &written, &export.name); }
        let rows = out.rows(&export.value).clone();
        let rows = Rows { arranged: rows.arranged && scope.kind != ScopeKind::Loop, ..rows };
        if export.shape.is_some() { export.shape = Some(rows.held.shape(&rows.written)); }
        rows
    }).collect();
    for (_, r) in &mut scope.names { at(&moved, r); }
    scope.items = out.items;
    if labelled { scope.labels = out.labels; }
    (exports, out.changed)
}

/// Hold the arrangements that `program` builds in one form. Returns the number of lambdas rewritten.
pub(super) fn run(program: &mut Program, shapes: &ScopeShapes) -> usize {
    let mut forms = Forms::default();
    let bound: Vec<_> = program.root.imports.iter().map(|import| matches!(import.from, Source::Trace(_)).then(|| [forms.add(), forms.add()])).collect();
    let (arranged, published) = Arranged::find(&program.root, &bound, &mut forms);
    for index in bound.iter().chain(&published).flatten() { for side in index { forms.keep(*side); } }
    let imports = shapes.imports.iter().zip(&bound).map(|(shape, bound)| {
        Rows { written: shape.as_ref().expect("inferred").row.clone(), held: Held::default(), arranged: bound.is_some() }
    }).collect();
    let level = Level::root(program.root_width());
    rewrite(&mut program.root, shapes, &arranged, &forms, imports, level).1
}
