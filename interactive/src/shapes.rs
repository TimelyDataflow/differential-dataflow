//! Static shapes for a program's collections.
//!
//! Every collection has one shape for all of its updates: a shape for its data, its time, and
//! its diff. The data shape is a `(key, val)` pair of corgi shapes, while the IR keeps that split.
//! The time is a product of integers, the root coordinates and one per enclosing loop.
//! Signed sums and minimum proposals share the same integer representation.
//! Presence uses unit. Published results always use signed integer sums.
//!
//! Shapes start at the program's sources, from their ascriptions or from the caller, and follow
//! from each operator's rule. Slots are typed by corgi's typer (`crate::lambda::slot_shape`), so a
//! shape here is the shape the corgi backend would compile against. Feedback variables take
//! the shape of what is bound to them, found by iterating to a fixed point. Variable and
//! export declarations constrain the key and value. The binding supplies the diff.
//!
//! A collection whose shape cannot be determined is `None`, and the reason is recorded as
//! *unknown*: some source upstream has no shape. Shapes that are known but disagree (a slot
//! that does not type, a join of different keys, a variable bound to another shape than it is
//! used at) are *conflicts*: the program has no meaning at those shapes.

use corgi::Shape;
use crate::level::Level;

use crate::lambda::slot_shape;
use crate::ir::{Lambda, LinearOp, Reducer};
use crate::scope_ir as st;

/// The additive shapes supported by arrangements and reduce inputs.
pub(crate) fn diff_shape(shape: &Shape) -> bool {
    match shape {
        Shape::Int => true,
        Shape::Prod(fields) => !fields.is_empty() && fields.iter().all(diff_shape),
        _ => false,
    }
}

/// Operation on a diff column. Sum includes products of sums.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum Algebra {
    #[default]
    Sum,
    Min,
    Present,
}

impl Algebra {
    pub(crate) fn declaration(self) -> &'static str {
        match self {
            Self::Sum => "",
            Self::Min => " diff min(int)",
            Self::Present => " diff present",
        }
    }
}

/// The operation determines the column type, except for additive products.
#[derive(Clone, Debug, PartialEq)]
pub enum DiffShape {
    Sum(Shape),
    Min,
    Present,
}

impl DiffShape {
    pub const SIGNED: Self = Self::Sum(Shape::Int);

    pub fn column(&self) -> &Shape {
        match self {
            Self::Sum(shape) => shape,
            Self::Min => &Shape::Int,
            Self::Present => &Shape::Unit,
        }
    }

    pub fn algebra(&self) -> Algebra {
        match self {
            Self::Sum(_) => Algebra::Sum,
            Self::Min => Algebra::Min,
            Self::Present => Algebra::Present,
        }
    }
}

impl std::fmt::Display for DiffShape {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Sum(shape) => shape.fmt(f),
            Self::Min => f.write_str("min(int)"),
            Self::Present => f.write_str("present"),
        }
    }
}

/// The shape of a collection's updates.
#[derive(Clone, Debug, PartialEq)]
pub struct CollShape {
    pub key: Shape,
    pub val: Shape,
    /// The number of integer coordinates in a time: the root width, plus one per enclosing loop.
    pub time: usize,
    pub diff: DiffShape,
}

impl CollShape {
    /// The row a half join presents to its projection, including the joined time as data.
    pub(crate) fn half_join_row(self, arranged_val: Shape) -> Result<Shape, String> {
        let time = time_shape(self.time);
        match self.val {
            Shape::Prod(mut fields) if fields.len() == 2 && fields[1] == time => {
                let pair = Shape::Prod(vec![fields.swap_remove(0), arranged_val]);
                Ok(Shape::Prod(vec![self.key, Shape::Prod(vec![pair, time])]))
            }
            other => Err(format!("a stream value of shape {other}, not (val, {time}) as `lift` makes it")),
        }
    }

    fn new(key: Shape, val: Shape, level: Level) -> Self {
        CollShape { key, val, time: level.width(), diff: DiffShape::SIGNED }
    }
}

/// The shapes of one scope's collections, indexed as the scope indexes them.
#[derive(Clone, Debug, Default)]
pub struct ScopeShapes {
    pub imports: Vec<Option<CollShape>>,
    pub vars: Vec<Option<CollShape>>,
    pub items: Vec<ItemShapes>,
    pub exports: Vec<Option<CollShape>>,
}

#[derive(Clone, Debug)]
pub enum ItemShapes {
    Op(Option<CollShape>),
    Sub(ScopeShapes),
}

impl ScopeShapes {
    /// The shape of `r`, a reference within this scope.
    pub fn of(&self, r: &st::Ref) -> Option<CollShape> {
        match r {
            st::Ref::Local(i) => match &self.items[*i] { ItemShapes::Op(s) => s.clone(), ItemShapes::Sub(_) => None },
            st::Ref::Import(i) => self.imports[*i].clone(),
            st::Ref::Var(v) => self.vars[*v].clone(),
            st::Ref::ChildExport(i, e) => match &self.items[*i] { ItemShapes::Sub(c) => c.exports[*e].clone(), ItemShapes::Op(_) => None },
        }
    }
    /// The scope at `path` (indices of `Sub` items from this one).
    pub(crate) fn at(&self, path: &[usize]) -> &ScopeShapes {
        match path.split_first() {
            None => self,
            Some((c, rest)) => match &self.items[*c] { ItemShapes::Sub(s) => s.at(rest), ItemShapes::Op(_) => panic!("not a scope") },
        }
    }
}

/// What inference could not settle.
#[derive(Clone, Debug, Default)]
pub struct Problems {
    /// Collections without a shape, because a source upstream has none.
    pub unknown: Vec<String>,
    /// Shapes that disagree: the program has no meaning at them.
    pub conflicts: Vec<String>,
}

/// Infer the shapes of `program`'s collections. `source` supplies the shape of a root source
/// that carries no ascription. Each loop adds one coordinate to the program’s root time.
pub fn infer(program: &st::Program, source: &dyn Fn(&st::Source) -> Option<(Shape, Shape)>) -> (ScopeShapes, Problems) {
    let level = Level::root(program.root_width());
    let imports: Vec<Option<CollShape>> = program.root.imports.iter().map(|imp| {
        imp.shape.clone().or_else(|| source(&imp.from)).map(|(k, v)| {
            let mut shape = CollShape::new(k, v, level);
            shape.diff = match imp.algebra {
                Algebra::Sum => DiffShape::SIGNED,
                Algebra::Min => DiffShape::Min,
                Algebra::Present => DiffShape::Present,
            };
            shape
        })
    }).collect();
    let mut problems = Problems::default();
    for (imp, s) in program.root.imports.iter().zip(&imports) {
        if imp.algebra != Algebra::Sum && !matches!(imp.from, st::Source::Input(_)) {
            problems.conflicts.push(format!("{} requires a writable input", imp.algebra.declaration().trim()));
        }
        if s.is_none() { problems.unknown.push(format!("root: source `{}` has no shape", imp.name)); }
    }
    let shapes = infer_scope(&program.root, imports, level, "root", &mut problems);
    (shapes, problems)
}

fn infer_scope(s: &st::Scope, mut imports: Vec<Option<CollShape>>, parent: Level, at: &str, problems: &mut Problems) -> ScopeShapes {
    let level = parent.enter(s.kind);
    for shape in imports.iter_mut().flatten() { shape.time = level.width(); }
    // Infer from bindings before seeding otherwise untyped cycles with declarations.
    // A declaration constrains only the row, so preserve the inferred diff.
    let mut vars = vec![None; s.vars.len()];
    if !vars.is_empty() {
        vars = infer_variables(s, &imports, vars, level, at);
        let mut seeded = false;
        for (var, shape) in s.vars.iter().zip(&mut vars) {
            if let Some((key, val)) = &var.shape {
                seeded |= shape.is_none();
                let diff = shape.take().map_or(DiffShape::SIGNED, |bound| bound.diff);
                *shape = Some(CollShape { key: key.clone(), val: val.clone(), time: level.width(), diff });
            }
        }
        if seeded {
            vars = infer_variables(s, &imports, vars, level, at);
        }
    }
    // Report diagnostics in source order once feedback shapes have settled.
    loop {
        let mut pass = Problems::default();
        let mut shapes = ScopeShapes { imports: imports.clone(), vars: vars.clone(), items: Vec::new(), exports: Vec::new() };
        for (i, item) in s.items.iter().enumerate() {
            let here = format!("{at}/n{i}");
            let shape = match item {
                st::Item::Op(node) => ItemShapes::Op(infer_node(node, &shapes, level, &here, &mut pass)),
                st::Item::Sub(child) => {
                    let child_imports = child.imports.iter().map(|imp| match &imp.from {
                        st::Source::Parent(r) => shapes.of(r),
                        other => { pass.conflicts.push(format!("{here}: a nested scope imports {other:?}")); None }
                    }).collect();
                    let name = format!("{at}/{}", child.name);
                    let c = infer_scope(child, child_imports, level, &name, &mut pass);
                    ItemShapes::Sub(c)
                }
            };
            shapes.items.push(shape);
        }
        let mut changed = false;
        for b in &s.binds {
            let value = shapes.of(&b.value);
            match (&vars[b.var], value) {
                (None, Some(v)) => { vars[b.var] = Some(v); changed = true; }
                (Some(old), Some(v)) if old.diff.algebra() != v.diff.algebra() => pass.conflicts.push(format!("{at}: feedback requires matching diff algebras")),
                (Some(old), Some(v)) if old.diff != v.diff => pass.conflicts.push(format!("{at}: variable `{}` is bound with diff {} but used with diff {}", s.vars[b.var].name, v.diff, old.diff)),
                (Some(old), Some(v)) if *old != v => pass.conflicts.push(format!("{at}: variable `{}` is bound at ({}, {}) but declared or used at ({}, {})", s.vars[b.var].name, v.key, v.val, old.key, old.val)),
                (None, None) => pass.unknown.push(format!("{at}: variable `{}` has no shape", s.vars[b.var].name)),
                _ => {}
            }
        }
        if changed { continue; }
        // Exports leave to the parent's level. A declared export must match its value's shape,
        // and supplies it where the value's is unknown.
        shapes.exports = s.exports.iter().map(|e| {
            let value = shapes.of(&e.value);
            let diff = value.as_ref().map_or(DiffShape::SIGNED, |c| c.diff.clone());
            if at == "root" && diff.algebra() != Algebra::Sum {
                pass.conflicts.push(format!("{at}: reduce {diff} diffs to signed sums before publication"));
            } else if at == "root" && diff != DiffShape::SIGNED {
                pass.conflicts.push(format!("{at}: output `{}` has diff {diff}. Reduce product diffs to integers before publication", e.name));
            }
            let (k, v) = match (value, &e.shape) {
                (Some(c), Some((k, v))) if c.key != *k || c.val != *v => {
                    pass.conflicts.push(format!("{at}: output `{}` is declared ({k}, {v}) but is ({}, {})", e.name, c.key, c.val));
                    (c.key, c.val)
                }
                (Some(c), _) => (c.key, c.val),
                (None, Some((k, v))) => (k.clone(), v.clone()),
                (None, None) => return None,
            };
            Some(CollShape { key: k, val: v, time: parent.width(), diff })
        }).collect();
        problems.unknown.extend(pass.unknown);
        problems.conflicts.extend(pass.conflicts);
        return shapes;
    }
}

/// Propagate new shapes only to their readers. Rescanning the whole scope per
/// feedback variable takes quadratic time even for `set a = b` chains.
fn infer_variables(s: &st::Scope, imports: &[Option<CollShape>], vars: Vec<Option<CollShape>>, level: Level, at: &str) -> Vec<Option<CollShape>> {
    use std::collections::VecDeque;
    let count = s.items.len();
    let mut readers = vec![Vec::new(); count + s.vars.len()];
    let mut edge = |r: &st::Ref, reader| {
        let source = match r {
            st::Ref::Local(i) | st::Ref::ChildExport(i, _) => *i,
            st::Ref::Var(v) => count + v,
            st::Ref::Import(_) => return,
        };
        readers[source].push(reader);
    };
    for (i, item) in s.items.iter().enumerate() {
        match item {
            st::Item::Op(node) => for r in node.refs() { edge(r, i); },
            st::Item::Sub(child) => for import in &child.imports {
                if let st::Source::Parent(r) = &import.from { edge(r, i); }
            },
        }
    }
    let mut binds = vec![None; s.vars.len()];
    for bind in &s.binds {
        binds[bind.var] = Some(&bind.value);
        edge(&bind.value, count + bind.var);
    }
    let mut shapes = ScopeShapes { imports: imports.to_vec(), vars,
        items: vec![ItemShapes::Op(None); count], exports: Vec::new() };
    let mut pending: VecDeque<_> = (0..readers.len()).collect();
    let mut queued = vec![true; readers.len()];
    while let Some(i) = pending.pop_front() {
        queued[i] = false;
        let mut ignored = Problems::default();
        let changed = if i >= count {
            let var = i - count;
            let value = binds[var].and_then(|r| shapes.of(r));
            match (&mut shapes.vars[var], value) {
                (slot @ None, Some(value)) => { *slot = Some(value); true }
                // A declaration can seed a cycle with a non-default diff.
                // Refine the scalar default once. Further disagreements are conflicts.
                (Some(old), Some(value)) if old.diff == DiffShape::SIGNED && value.diff != DiffShape::SIGNED => {
                    old.diff = value.diff;
                    true
                }
                _ => false,
            }
        } else {
            match &s.items[i] {
                st::Item::Op(node) => {
                    let next = infer_node(node, &shapes, level, at, &mut ignored);
                    let ItemShapes::Op(old) = &mut shapes.items[i] else { unreachable!() };
                    let changed = *old != next;
                    *old = next;
                    changed
                }
                st::Item::Sub(child) => {
                    let imports = child.imports.iter().map(|import| match &import.from {
                        st::Source::Parent(r) => shapes.of(r),
                        _ => None,
                    }).collect();
                    let next = infer_scope(child, imports, level, at, &mut ignored);
                    let changed = match &shapes.items[i] {
                        ItemShapes::Sub(old) => old.exports != next.exports,
                        _ => true,
                    };
                    shapes.items[i] = ItemShapes::Sub(next);
                    changed
                }
            }
        };
        if changed {
            for &reader in &readers[i] {
                if !queued[reader] { pending.push_back(reader); queued[reader] = true; }
            }
        }
    }
    shapes.vars
}

/// The shape of a time carried as data, with one integer per coordinate.
pub(crate) fn time_shape(width: usize) -> Shape {
    if width == 0 { Shape::Unit } else { Shape::Prod(vec![Shape::Int; width]) }
}

/// The shapes a linear chain at `level` sees: before each op, then after the last.
pub(crate) fn linear_shapes(ops: &[LinearOp], key: Shape, val: Shape, level: Level) -> Result<Vec<(Shape, Shape)>, String> {
    let (mut k, mut v) = (key, val);
    let mut steps = Vec::with_capacity(ops.len() + 1);
    for op in ops {
        steps.push((k.clone(), v.clone()));
        let env = [k.clone(), v.clone()];
        match op {
            LinearOp::Project(p) => (k, v) = pair_shape(p, &env).map_err(|e| format!("map: {e}"))?,
            LinearOp::Filter(t) => match slot_shape(t, &env)? {
                Shape::Int => {}
                s => return Err(format!("predicate of shape {s}, not an integer")),
            },
            LinearOp::Negate => {}
            LinearOp::ScaleMin => {
                v = match v {
                    Shape::Prod(mut fields) if fields.len() == 2 && fields[1] == Shape::Int => fields.swap_remove(0),
                    other => return Err(format!("scale(min): expected (value, Int), got {other}")),
                };
            }
            LinearOp::Scale => {
                v = match v {
                    Shape::Prod(mut fields) if fields.len() == 2 && diff_shape(&fields[1]) => fields.swap_remove(0),
                    other => return Err(format!("scale: expected (value, Int or product of Int), got {other}")),
                };
            }
            LinearOp::FlatMap(t) => match slot_shape(t, &env)? {
                Shape::List(e) => (k, v) = row_shape(*e)?,
                s => return Err(format!("flatmap of shape {s}, not a list")),
            },
            LinearOp::Lift => v = Shape::Prod(vec![v, time_shape(level.width())]),
            LinearOp::JoinFunction(t) => {
                let shape = slot_shape(t, &env).map_err(|e| format!("join_function: {e}"))?;
                let (key, val) = join_function_output(&shape, level.width())?;
                (k, v) = (key.clone(), val.clone());
            }
        }
    }
    steps.push((k, v));
    Ok(steps)
}

pub(crate) fn row_shape(shape: Shape) -> Result<(Shape, Shape), String> {
    match shape {
        Shape::Prod(mut fs) if fs.len() == 2 => { let v = fs.pop().unwrap(); Ok((fs.pop().unwrap(), v)) }
        other => Err(format!("gives {other}, not (key, val)")),
    }
}

/// The `(key, val)` shapes a projection gives over rows of `rows`.
fn pair_shape(projection: &Lambda, rows: &[Shape]) -> Result<(Shape, Shape), String> {
    row_shape(slot_shape(projection, rows)?)
}

/// The output value shape of `reduce(lambda)` over a key of shape `key` with values of shape `val`:
/// the lambda reads the key and a `List` of `(val, diff)`, and must give a `List` of `(val, diff)`.
fn reduce_shape(lambda: &Lambda, key: &Shape, val: &Shape, diff: &Shape) -> Result<Shape, String> {
    let env = [key.clone(), Shape::List(Box::new(Shape::Prod(vec![val.clone(), diff.clone()])))];
    match slot_shape(lambda, &env).map_err(|e| format!("reduce: {e}"))? {
        Shape::List(e) => match *e {
            Shape::Prod(mut fs) if fs.len() == 2 && fs[1] == Shape::Int => Ok(fs.swap_remove(0)),
            other => Err(format!("reduce: output elements of shape {other}, not (val, diff)")),
        },
        other => Err(format!("reduce: output of shape {other}, not a list of (val, diff)")),
    }
}

/// A `join_function` writes the same time tuple that `lift` reads.
/// Inference and compilation both check the list before the backend reads its fields.
pub(crate) fn join_function_output(shape: &Shape, width: usize) -> Result<(&Shape, &Shape), String> {
    let wrong = || format!("join_function: expected a list of ((key, val), {}, Int), got {shape}", time_shape(width));
    let Shape::List(elem) = shape else { return Err(wrong()) };
    let Shape::Prod(fields) = &**elem else { return Err(wrong()) };
    let [Shape::Prod(row), time, Shape::Int] = fields.as_slice() else { return Err(wrong()) };
    let [key, val] = row.as_slice() else { return Err(wrong()) };
    if *time != time_shape(width) {
        if width == 1 && *time == Shape::Int {
            return Err("join_function: expected a one-coordinate time tuple (Int), got Int. Write `(t)` for a scalar coordinate `t`".into());
        }
        return Err(wrong());
    }
    Ok((key, val))
}

fn infer_node(node: &st::Node, shapes: &ScopeShapes, level: Level, at: &str, problems: &mut Problems) -> Option<CollShape> {
    let mut fail = |e: String| { problems.conflicts.push(format!("{at}: {e}")); None };
    match node {
        st::Node::Linear { input, ops } => {
            let c = shapes.of(input)?;
            match linear_shapes(ops, c.key, c.val, level) {
                Ok(mut steps) => {
                    let mut diff = c.diff;
                    for (op, (_, val)) in ops.iter().zip(&steps) {
                        if let LinearOp::ScaleMin = op {
                            if diff != DiffShape::Present { return fail("scale(min) requires diff present".into()); }
                            diff = DiffShape::Min;
                        } else if diff.algebra() != Algebra::Sum && matches!(op, LinearOp::Negate | LinearOp::Scale | LinearOp::JoinFunction(_)) {
                            let kind = if diff == DiffShape::Min { "minimum" } else { "presence" };
                            return fail(format!("{kind} diffs do not support negate, scale or join_function"));
                        } else if let LinearOp::Scale = op {
                            let Shape::Prod(pair) = val else { unreachable!() };
                            if pair[1] != Shape::Int {
                                if diff != DiffShape::SIGNED { return fail("scale requires one scalar operand".into()); }
                                diff = DiffShape::Sum(pair[1].clone());
                            }
                        }
                    }
                    let (key, val) = steps.pop().unwrap();
                    Some(CollShape { key, val, time: level.width(), diff })
                }
                Err(e) => fail(e),
            }
        }
        st::Node::Concat(refs) => {
            let known: Vec<CollShape> = refs.iter().filter_map(|r| shapes.of(r)).collect();
            let first = known.first()?.clone();
            if let Some(other) = known.iter().find(|c| **c != first) {
                if first.diff.algebra() != other.diff.algebra() { return fail("concat requires matching diff algebras".into()); }
                if first.diff != other.diff {
                    return fail(format!("concat requires matching diffs, got {} and {}", first.diff, other.diff));
                }
                return fail(format!("concat of ({}, {}) and ({}, {})", first.key, first.val, other.key, other.val));
            }
            Some(first)
        }
        st::Node::Arrange(r) | st::Node::Inspect { input: r, .. } => shapes.of(r),
        st::Node::Join { left, right, projection } => {
            let (l, r) = (shapes.of(left)?, shapes.of(right)?);
            if l.diff != DiffShape::SIGNED || r.diff != DiffShape::SIGNED { return fail("join requires integer diffs".into()); }
            if l.key != r.key { return fail(format!("join keys {} and {}", l.key, r.key)); }
            match pair_shape(projection, &[l.key, Shape::Prod(vec![l.val, r.val])]) {
                Ok((k, v)) => Some(CollShape::new(k, v, level)),
                Err(e) => fail(format!("join: {e}. The projection takes (key, (left, right)) as its input.")),
            }
        }
        st::Node::HalfJoin { stream, arrangement, projection, .. } => {
            let (s, a) = (shapes.of(stream)?, shapes.of(arrangement)?);
            if s.diff != DiffShape::SIGNED || a.diff != DiffShape::SIGNED { return fail("half_join requires integer diffs".into()); }
            if s.key != a.key { return fail(format!("half_join keys {} and {}", s.key, a.key)); }
            let input = match s.half_join_row(a.val) {
                Ok(shape) => shape,
                Err(e) => return fail(format!("half_join: {e}")),
            };
            match projection.graph().and_then(|g| corgi::shape_of(g, &input)).and_then(row_shape) {
                Ok((k, v)) => Some(CollShape::new(k, v, level)),
                Err(e) => fail(format!("half_join: {e}. The projection takes (key, ((left, right), time)) as its input.")),
            }
        }
        st::Node::Reduce { input, reducer, .. } => {
            let c = shapes.of(input)?;
            let Reducer::Expr(lambda) = reducer;
            let v = match reduce_shape(lambda, &c.key, &c.val, c.diff.column()) {
                Ok(v) => v,
                Err(e) if c.diff.algebra() != Algebra::Sum => return fail(format!("{e} (input diff {})", c.diff)),
                Err(e) if c.diff != DiffShape::SIGNED => return fail(format!("{e} (scale supplied diff {})", c.diff)),
                Err(e) => return fail(e),
            };
            Some(CollShape::new(c.key, v, level))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{lower, parse};

    fn shapes_of(src: &str) -> (ScopeShapes, Problems) {
        let mut p = lower::lower_tree(parse::pipe::parse(src));
        crate::passes::optimize(&mut p);
        infer(&p, &|_| None)
    }

    const REACH: &str = r#"
        let edges = input 0 : ((int, int), ()) | map(((src, dst), ()) -> ((src), (dst)));
        let roots = input 1 : ((int), ()) | map(((n), ()) -> ((n), ()));
        reach: {
            let proposals = reach | join(edges, (_, (_, dst)) -> (dst, ()));
            set reach = roots + proposals | distinct;
        }
        output "result" = reach::reach | map(_ -> ((), ())) | arrange;
    "#;

    #[test]
    fn feedback_aliases_in_both_orders_reach_the_same_shapes() {
        for reverse in [false, true] {
            let mut bindings: Vec<_> = (0..128).map(|i| {
                format!("set v{i} = {};", if i == 0 { "::x".into() } else { format!("v{}", i - 1) })
            }).collect();
            if reverse { bindings.reverse(); }
            let text = format!("let x = input 0 : (int, int); s: {{ {} }} output \"out\" = s::v127;", bindings.join(" "));
            let (shapes, problems) = shapes_of(&text);
            assert!(problems.unknown.is_empty() && problems.conflicts.is_empty(), "{problems:?}");
            assert_eq!(shapes.exports[0], Some(CollShape::new(Shape::Int, Shape::Int, Level::root(1))));
        }
    }

    #[test]
    fn old_join_pattern_reports_the_new_binder() {
        let (_, problems) = shapes_of(r#"let a = input 0 : (int, int);
            output "out" = a | join(a, (k, l, r) -> (k, r));"#);
        assert!(problems.conflicts.iter().any(|e| e.contains("3 fields") && e.contains("(key, (left, right))")), "{problems:?}");
    }

    #[test]
    fn declared_sources_shape_every_collection() {
        let (shapes, problems) = shapes_of(REACH);
        assert!(problems.unknown.is_empty() && problems.conflicts.is_empty(), "{problems:?}");
        let ItemShapes::Sub(reach) = &shapes.items.iter().find(|i| matches!(i, ItemShapes::Sub(_))).unwrap() else { unreachable!() };
        let var = reach.vars[0].clone().unwrap();
        assert_eq!((var.key, var.val, var.time), (Shape::Prod(vec![Shape::Int]), Shape::Unit, 2));
    }

    #[test]
    fn undeclared_sources_leave_collections_unshaped() {
        let (_, problems) = shapes_of(&REACH.replace(" : ((int, int), ())", "").replace(" : ((int), ())", ""));
        assert!(problems.conflicts.is_empty(), "{problems:?}");
        assert!(problems.unknown.iter().any(|e| e.contains("`0` has no shape")), "{problems:?}");
        assert!(problems.unknown.iter().any(|e| e.contains("variable `reach` has no shape")), "{problems:?}");
    }

    #[test]
    fn declared_variables_and_exports_are_checked() {
        let declared = REACH
            .replace("set reach =", "var reach : ((int), ());\n            set reach =")
            .replace("output \"result\" =", "output \"result\" : ((), ()) =");
        let (_, problems) = shapes_of(&declared);
        assert!(problems.unknown.is_empty() && problems.conflicts.is_empty(), "{problems:?}");

        let (_, problems) = shapes_of(&REACH.replace("set reach =", "var reach : ((int, int), ());\n            set reach ="));
        assert!(problems.conflicts.iter().any(|e| e.contains("variable `reach`")), "{problems:?}");
        let (_, problems) = shapes_of(&REACH.replace("output \"result\" =", "output \"result\" : ((int), ()) ="));
        assert!(problems.conflicts.iter().any(|e| e.contains("output `result`")), "{problems:?}");
    }

    #[test]
    fn declared_cycle_can_feed_a_product_binding() {
        let p = lower::lower_tree(parse::pipe::parse(r#"
            r: {
                var y : (int, ());
                var z : (int, int);
                set z = z;
                set y = z | map((k, v) -> (k, ((), (1, v)))) | scale;
            }
            output t = r::y | reduce((_, vals) -> vals map ((_, d) -> (d, 1)));
        "#));
        let (shapes, problems) = infer(&p, &|_| None);
        assert!(problems.conflicts.is_empty() && problems.unknown.is_empty(), "{problems:?}");
        assert_eq!(shapes.exports[0].as_ref().unwrap().val, Shape::Prod(vec![Shape::Int; 2]));
    }

    #[test]
    fn a_declared_export_supplies_an_unknown_shape() {
        let (shapes, problems) = shapes_of(r#"output "out" : ((int), ()) = input 0;"#);
        assert!(problems.conflicts.is_empty(), "{problems:?}");
        let out = shapes.exports[0].clone().unwrap();
        assert_eq!((out.key, out.val), (Shape::Prod(vec![Shape::Int]), Shape::Unit));
    }
}
