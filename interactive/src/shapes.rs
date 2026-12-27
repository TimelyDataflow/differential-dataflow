//! Static shapes for a program's collections.
//!
//! Every collection has one shape for all of its updates: a shape for its data, its time, and
//! its diff. The data shape is any corgi shape. Arranging it takes a `(key, val)` pair.
//! The time is a product of integers, the root coordinates and one per enclosing loop.
//! Diffs are integers or nonempty products of integer diffs. Sources, published
//! outputs and reduce results carry integers.
//!
//! Shapes start at the program's sources, from their ascriptions or from the caller, and follow
//! from each operator's rule. Slots are typed by corgi's typer (`crate::lambda::slot_shape`), so a
//! shape here is the shape the corgi backend would compile against. Feedback variables take
//! the shape of what is bound to them, found by iterating to a fixed point. Variable and
//! export declarations constrain the row, and the diff if they give one.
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

/// The shape of a collection's updates. A row may have any shape. Only what reads an index
/// needs it to be a `(key, val)` pair, and asks with [`CollShape::pair`].
#[derive(Clone, Debug, PartialEq)]
pub struct CollShape {
    pub row: Shape,
    /// The number of integer coordinates in a time: the root width, plus one per enclosing loop.
    pub time: usize,
    pub diff: Shape,
}

impl CollShape {
    /// The key and value, of a row that has them.
    pub fn pair(&self) -> Result<(Shape, Shape), String> { pair(&self.row) }

    /// The row a join presents to its projection.
    pub(crate) fn join_row(&self, right: &CollShape) -> Result<Shape, String> {
        let ((key, left), (_, right)) = (self.pair()?, right.pair()?);
        Ok(Shape::Prod(vec![key, Shape::Prod(vec![left, right])]))
    }

    /// The row a reduce presents to its lambda.
    pub(crate) fn reduce_row(&self) -> Result<Shape, String> {
        let (key, val) = self.pair()?;
        Ok(Shape::Prod(vec![key, Shape::List(Box::new(Shape::Prod(vec![val, self.diff.clone()])))]))
    }

    /// The row a half join presents to its projection, including the joined time as data.
    pub(crate) fn half_join_row(&self, arranged: &CollShape) -> Result<Shape, String> {
        let time = time_shape(self.time);
        let ((key, val), (_, arranged)) = (self.pair()?, arranged.pair()?);
        match val {
            Shape::Prod(mut fields) if fields.len() == 2 && fields[1] == time => {
                let pair = Shape::Prod(vec![fields.swap_remove(0), arranged]);
                Ok(Shape::Prod(vec![key, Shape::Prod(vec![pair, time])]))
            }
            other => Err(format!("a stream value of shape {other}, not (val, {time}) as `lift` makes it")),
        }
    }

    fn new(row: Shape, level: Level) -> Self {
        CollShape { row, time: level.width(), diff: Shape::Int }
    }
}

/// Whether a row has a key and a value: it is a tuple of two fields.
pub fn is_pair(row: &Shape) -> bool { matches!(row, Shape::Prod(fields) if fields.len() == 2) }

/// The key and value of a row that has them.
pub fn pair(row: &Shape) -> Result<(Shape, Shape), String> {
    match row {
        Shape::Prod(fs) if fs.len() == 2 => Ok((fs[0].clone(), fs[1].clone())),
        other => Err(format!("needs rows of (key, val), and these are {other}. `map` them to pairs first, as in `map(x -> (x, ()))`")),
    }
}

/// The two columns a row is stored and fed as: a pair's key and value, or a row and unit.
/// The choice follows from the shape, which is static. No lambda sees it.
pub fn columns(row: &Shape) -> (Shape, Shape) {
    pair(row).unwrap_or_else(|_| (row.clone(), Shape::Unit))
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
pub fn infer(program: &st::Program, source: &dyn Fn(&st::Source) -> Option<Shape>) -> (ScopeShapes, Problems) {
    let level = Level::root(program.root_width());
    let imports: Vec<Option<CollShape>> = program.root.imports.iter().map(|imp| {
        let declared = imp.shape.clone().or_else(|| source(&imp.from).map(st::Declared::from));
        declared.map(|d| CollShape { row: d.row, time: level.width(), diff: d.diff.unwrap_or(Shape::Int) })
    }).collect();
    let mut problems = Problems::default();
    for (imp, s) in program.root.imports.iter().zip(&imports) {
        if s.is_none() { problems.unknown.push(format!("root: source `{}` has no shape", imp.name)); }
    }
    let shapes = infer_scope(&program.root, imports, level, "root", &mut problems);
    (shapes, problems)
}

fn infer_scope(s: &st::Scope, mut imports: Vec<Option<CollShape>>, parent: Level, at: &str, problems: &mut Problems) -> ScopeShapes {
    let level = parent.enter(s.kind);
    for shape in imports.iter_mut().flatten() { shape.time = level.width(); }
    // Infer from bindings before seeding otherwise untyped cycles with declarations.
    // A declaration may leave out the diff, so preserve any inferred product diff.
    let mut vars = vec![None; s.vars.len()];
    if !vars.is_empty() {
        vars = infer_variables(s, &imports, vars, level, at);
        let mut seeded = false;
        for (var, shape) in s.vars.iter().zip(&mut vars) {
            if let Some(declared) = &var.shape {
                seeded |= shape.is_none();
                let bound = shape.take().map_or(Shape::Int, |bound| bound.diff);
                *shape = Some(CollShape { row: declared.row.clone(), time: level.width(), diff: declared.diff.clone().unwrap_or(bound) });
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
                st::Item::Op(node) => {
                    if let st::Node::Arrange(r) = node {
                        // Lowering arranges what an operator reads as an index, so name that
                        // operator: the author may not have written an `arrange`.
                        if let Some(Err(e)) = shapes.of(r).map(|c| c.pair()) {
                            pass.conflicts.push(format!("{here}: {} {e}", index_reader(s, i)));
                        }
                    }
                    ItemShapes::Op(infer_node(node, &shapes, level, &here, &mut pass))
                }
                st::Item::Sub(child) => {
                    let name = format!("{at}/{}", child.name);
                    // A nested import takes its value's shape. If it also declares one, they must match.
                    let child_imports = child.imports.iter().map(|imp| match &imp.from {
                        st::Source::Parent(r) => {
                            let shape = shapes.of(r);
                            if let (Some(c), Some(st::Declared { row, diff })) = (&shape, &imp.shape) {
                                if c.row != *row {
                                    pass.conflicts.push(format!("{name}: import `{}` is declared {row} but is {}", imp.name, c.row));
                                }
                                if let Some(diff) = diff.as_ref().filter(|d| **d != c.diff) {
                                    pass.conflicts.push(format!("{name}: import `{}` is declared with diff {diff} but has diff {}", imp.name, c.diff));
                                }
                            }
                            shape
                        }
                        other => { pass.conflicts.push(format!("{here}: a nested scope imports {other:?}")); None }
                    }).collect();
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
                (Some(old), Some(v)) if old.diff != v.diff => pass.conflicts.push(format!("{at}: variable `{}` is bound with diff {} but declared or used with diff {}", s.vars[b.var].name, v.diff, old.diff)),
                (Some(old), Some(v)) if *old != v => pass.conflicts.push(format!("{at}: variable `{}` is bound at {} but declared or used at {}", s.vars[b.var].name, v.row, old.row)),
                (None, None) => pass.unknown.push(format!("{at}: variable `{}` has no shape", s.vars[b.var].name)),
                _ => {}
            }
        }
        if changed { continue; }
        // Exports leave to the parent's level. A declared export must match its value's shape,
        // and supplies it where the value's is unknown.
        shapes.exports = s.exports.iter().map(|e| {
            let value = shapes.of(&e.value);
            let declared = e.shape.as_ref().and_then(|d| d.diff.clone());
            let diff = value.as_ref().map(|c| c.diff.clone()).or(declared.clone()).unwrap_or(Shape::Int);
            if let Some(declared) = declared.filter(|d| *d != diff) {
                pass.conflicts.push(format!("{at}: output `{}` is declared with diff {declared} but has diff {diff}", e.name));
            }
            if at == "root" && diff != Shape::Int {
                pass.conflicts.push(format!("{at}: output `{}` has diff {diff}. Reduce product diffs to integers before publication", e.name));
            }
            let row = match (value, e.shape.as_ref().map(|d| &d.row)) {
                (Some(c), Some(row)) if c.row != *row => {
                    pass.conflicts.push(format!("{at}: output `{}` is declared {row} but is {}", e.name, c.row));
                    c.row
                }
                (Some(c), _) => c.row,
                (None, Some(row)) => row.clone(),
                (None, None) => return None,
            };
            Some(CollShape { row, time: parent.width(), diff })
        }).collect();
        problems.unknown.extend(pass.unknown);
        problems.conflicts.extend(pass.conflicts);
        return shapes;
    }
}

/// The word for the first operator in `s` that reads item `i` as an index, or `arrange` if none does.
fn index_reader(s: &st::Scope, i: usize) -> &'static str {
    use crate::parse::Reducer as Word;
    let reads = |node: &st::Node| node.inputs().any(|(r, access)| access == st::Access::Index && *r == st::Ref::Local(i));
    let reader = s.items.iter().find_map(|item| match item { st::Item::Op(node) if reads(node) => Some(node), _ => None });
    match reader {
        Some(st::Node::Join { .. }) => "join",
        Some(st::Node::HalfJoin { .. }) => "half_join",
        Some(st::Node::Reduce { reducer: Reducer::Expr(lambda), .. }) =>
            [(Word::Min, "min"), (Word::Collect, "collect")]
                .into_iter().find(|(word, _)| word.lambda() == *lambda).map_or("reduce", |(_, name)| name),
        _ => "arrange",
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
                // A declaration can seed a cycle that feeds a product-valued binding.
                // Refine the scalar default once. Further disagreements are conflicts.
                (Some(old), Some(value)) if old.diff == Shape::Int && value.diff != Shape::Int
                    && s.vars[var].shape.as_ref().is_none_or(|d| d.diff.is_none()) => {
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
pub(crate) fn linear_shapes(ops: &[LinearOp], mut row: Shape, level: Level) -> Result<Vec<Shape>, String> {
    let mut steps = Vec::with_capacity(ops.len() + 1);
    for op in ops {
        steps.push(row.clone());
        match op {
            LinearOp::Project(p) => row = slot_shape(p, &row).map_err(|e| format!("map: {e}"))?,
            LinearOp::Filter(t) => match slot_shape(t, &row)? {
                Shape::Int => {}
                s => return Err(format!("predicate of shape {s}, not an integer")),
            },
            LinearOp::Negate => {}
            LinearOp::Scale => {
                let (x, factor) = pair(&row).map_err(|e| format!("scale {e}"))?;
                if !diff_shape(&factor) { return Err(format!("scale: expected (row, Int or product of Int), got {row}")); }
                row = x;
            }
            LinearOp::FlatMap(t) => match slot_shape(t, &row)? {
                Shape::List(e) => row = *e,
                s => return Err(format!("flatmap of shape {s}, not a list")),
            },
            LinearOp::Lift => {
                let (k, v) = pair(&row).map_err(|e| format!("lift {e}"))?;
                row = Shape::Prod(vec![k, Shape::Prod(vec![v, time_shape(level.width())])]);
            }
            LinearOp::JoinFunction(t) => {
                let shape = slot_shape(t, &row).map_err(|e| format!("join_function: {e}"))?;
                row = join_function_output(&shape, level.width())?.clone();
            }
        }
    }
    steps.push(row);
    Ok(steps)
}

/// The output value shape of `reduce(lambda)` over `input`, a key and a `List` of `(val, diff)`.
/// The lambda must give a `List` of `(val, diff)`.
fn reduce_shape(lambda: &Lambda, input: &Shape) -> Result<Shape, String> {
    match slot_shape(lambda, input).map_err(|e| format!("reduce: {e}"))? {
        Shape::List(e) => match *e {
            Shape::Prod(mut fs) if fs.len() == 2 && fs[1] == Shape::Int => Ok(fs.swap_remove(0)),
            other => Err(format!("reduce: output elements of shape {other}, not (val, diff)")),
        },
        other => Err(format!("reduce: output of shape {other}, not a list of (val, diff)")),
    }
}

/// A `join_function` writes the same time tuple that `lift` reads.
/// Inference and compilation both check the list before the backend reads its fields.
pub(crate) fn join_function_output(shape: &Shape, width: usize) -> Result<&Shape, String> {
    let wrong = || format!("join_function: expected a list of (row, {}, Int), got {shape}", time_shape(width));
    let Shape::List(elem) = shape else { return Err(wrong()) };
    let Shape::Prod(fields) = &**elem else { return Err(wrong()) };
    let [row, time, Shape::Int] = fields.as_slice() else { return Err(wrong()) };
    if *time != time_shape(width) {
        if width == 1 && *time == Shape::Int {
            return Err("join_function: expected a one-coordinate time tuple (Int), got Int. Write `(t)` for a scalar coordinate `t`".into());
        }
        return Err(wrong());
    }
    Ok(row)
}

fn infer_node(node: &st::Node, shapes: &ScopeShapes, level: Level, at: &str, problems: &mut Problems) -> Option<CollShape> {
    let mut fail = |e: String| { problems.conflicts.push(format!("{at}: {e}")); None };
    match node {
        st::Node::Linear { input, ops } => {
            let c = shapes.of(input)?;
            match linear_shapes(ops, c.row, level) {
                Ok(mut steps) => {
                    let mut diff = c.diff;
                    for (op, row) in ops.iter().zip(&steps) {
                        if let LinearOp::Scale = op {
                            let (_, factor) = pair(row).expect("typed above");
                            if factor != Shape::Int {
                                if diff != Shape::Int { return fail("scale requires one scalar operand".into()); }
                                diff = factor;
                            }
                        }
                    }
                    let row = steps.pop().unwrap();
                    Some(CollShape { row, time: level.width(), diff })
                }
                Err(e) => fail(e),
            }
        }
        st::Node::Concat(refs) => {
            let known: Vec<CollShape> = refs.iter().filter_map(|r| shapes.of(r)).collect();
            let first = known.first()?.clone();
            if let Some(other) = known.iter().find(|c| **c != first) {
                if first.diff != other.diff {
                    return fail(format!("concat requires matching diffs, got {} and {}", first.diff, other.diff));
                }
                return fail(format!("concat of {} and {}", first.row, other.row));
            }
            Some(first)
        }
        st::Node::Inspect { input: r, .. } => shapes.of(r),
        // `infer_scope` reports an arrangement of other rows.
        st::Node::Arrange(r) => shapes.of(r).filter(|c| is_pair(&c.row)),
        st::Node::Join { left, right, projection } => {
            let (l, r) = (shapes.of(left)?, shapes.of(right)?);
            if l.diff != Shape::Int || r.diff != Shape::Int { return fail("join requires integer diffs".into()); }
            let input = match l.join_row(&r) { Ok(row) => row, Err(e) => return fail(format!("join {e}")) };
            let (left, right) = (l.pair().unwrap().0, r.pair().unwrap().0);
            if left != right { return fail(format!("join keys {left} and {right}")); }
            match slot_shape(projection, &input) {
                Ok(row) => Some(CollShape::new(row, level)),
                Err(e) => fail(format!("join: {e}. The projection takes (key, (left, right)) as its input.")),
            }
        }
        st::Node::HalfJoin { stream, arrangement, projection, .. } => {
            let (s, a) = (shapes.of(stream)?, shapes.of(arrangement)?);
            if s.diff != Shape::Int || a.diff != Shape::Int { return fail("half_join requires integer diffs".into()); }
            if let (Ok((s, _)), Ok((a, _))) = (s.pair(), a.pair()) {
                if s != a { return fail(format!("half_join keys {s} and {a}")); }
            }
            let input = match s.half_join_row(&a) {
                Ok(shape) => shape,
                Err(e) => return fail(format!("half_join: {e}")),
            };
            match slot_shape(projection, &input) {
                Ok(row) => Some(CollShape::new(row, level)),
                Err(e) => fail(format!("half_join: {e}. The projection takes (key, ((left, right), time)) as its input.")),
            }
        }
        st::Node::Reduce { input, reducer, .. } => {
            let c = shapes.of(input)?;
            let Reducer::Expr(lambda) = reducer;
            let input = match c.reduce_row() { Ok(row) => row, Err(e) => return fail(format!("reduce {e}")) };
            let v = match reduce_shape(lambda, &input) {
                Ok(v) => v,
                Err(e) if c.diff != Shape::Int => return fail(format!("{e} (scale supplied diff {})", c.diff)),
                Err(e) => return fail(e),
            };
            Some(CollShape::new(Shape::Prod(vec![c.pair().unwrap().0, v]), level))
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
            assert_eq!(shapes.exports[0], Some(CollShape::new(Shape::Prod(vec![Shape::Int, Shape::Int]), Level::root(1))));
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
        assert_eq!((var.row, var.time), (Shape::Prod(vec![Shape::Prod(vec![Shape::Int]), Shape::Unit]), 2));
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
    fn declared_diffs_are_checked() {
        let rows = "let x = input 0 : (int, int) -> int | map((k, v) -> (k, (1, v))) | scale; r: {";
        let out = "} output \"out\" : (int, int) -> int = r::y | count | map((k, (n, _)) -> (k, n));";
        // In a loop with a base case, in one with none, and through a second variable.
        for body in ["var y : int -> (int, int); set y = x + y;", "var y : int -> (int, int); set y = y;",
            "var y : int; set y = z; var z : int -> (int, int); set z = y;"] {
            let (_, problems) = shapes_of(&format!("{rows} {body} {out}"));
            assert!(problems.unknown.is_empty() && problems.conflicts.is_empty(), "{body}: {problems:?}");
        }
        for (body, out, reason) in [
            ("var y : int -> int; set y = x;", out, "variable `y` is bound with diff (Int, Int) but declared or used with diff Int"),
            ("var y : int -> (int, (int, int)); set y = x;", out, "variable `y` is bound with diff (Int, Int) but declared or used with diff (Int, (Int, Int))"),
            ("set y = x;", "} output \"out\" : (int, int) -> (int, int) = r::y | count | map((k, (n, _)) -> (k, n));", "output `out` is declared with diff (Int, Int) but has diff Int"),
        ] {
            let (_, problems) = shapes_of(&format!("{rows} {body} {out}"));
            assert!(problems.conflicts.iter().any(|e| e.contains(reason)), "{body}: {problems:?}");
        }
    }

    #[test]
    fn declared_cycle_can_feed_a_product_binding() {
        let p = lower::lower_tree(parse::pipe::parse(r#"
            r: {
                var y : (int, ());
                var z : (int, int);
                set z = z;
                set y = z | map((k, v) -> ((k, ()), (1, v))) | scale;
            }
            output t = r::y | reduce((_, vals) -> vals map ((_, d) -> (d, 1)));
        "#));
        let (shapes, problems) = infer(&p, &|_| None);
        assert!(problems.conflicts.is_empty() && problems.unknown.is_empty(), "{problems:?}");
        assert_eq!(shapes.exports[0].as_ref().unwrap().pair().unwrap().1, Shape::Prod(vec![Shape::Int; 2]));
    }

    #[test]
    fn a_declared_export_supplies_an_unknown_shape() {
        let (shapes, problems) = shapes_of(r#"output "out" : ((int), ()) = input 0;"#);
        assert!(problems.conflicts.is_empty(), "{problems:?}");
        let out = shapes.exports[0].clone().unwrap();
        assert_eq!(out.row, Shape::Prod(vec![Shape::Prod(vec![Shape::Int]), Shape::Unit]));
    }
}
