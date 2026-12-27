//! What must be true of a program for rendering it to succeed.
//!
//! [`validate`] checks a program and the shapes of its sources, and nothing else: no worker, no
//! catalog, no time. The renderer accepts only the [`Valid`] it returns, so a program that would
//! fail partway through rendering is refused before any operator is built.
//!
//! A valid program has these properties.
//!
//! 1. **Links.** Every reference names something that exists and is rendered before its reader:
//!    an earlier operator, an export of an earlier child scope, an import, or a variable. Binds,
//!    exports and source names may read any item. Nested scopes import only from their parent,
//!    and the root, which is a region, imports only inputs and traces.
//! 2. **Feedback.** Every variable is bound exactly once, and has a time coordinate to advance.
//! 3. **Names.** No two outputs share a name. An input imported twice has one shape.
//! 4. **Limits.** Every `reduce(limit n, ..)` has `n` at least one.
//! 5. **Indexes.** Every join, reduce, and arranged side of a half join reads an index. None is
//!    built on its behalf.
//! 6. **Shapes.** Every collection has a known, concrete shape, and all uses of it agree: with
//!    each other, with declarations, and with what the program's sources supply.
//!    The program's inputs and outputs have `int` diffs.
//! 7. **Lambdas.** Every lambda compiles at the shapes it reads.
//!    Finding shapes already types every lambda, so no program is known to fail only here.
//!
//! [`Valid`] keeps the compiled lambdas, and the renderer uses those: it compiles nothing.
//!
//! Later properties are meaningful only if earlier ones hold, so checking stops at the first of
//! three groups (1 to 4, then 5 and 6, then 7) with a problem, and reports all of that group's.
//!
//! What depends on the server is checked by `Server::install`, also before it builds anything:
//! that the program's name is free, that each trace it imports exists and can be read as of the
//! program's start, and that no trace has more time coordinates than the program.

use corgi::Shape;
use crate::ir::Reducer;
use crate::lambda::{half_join_kernel, join_kernel, linear_kernels, reduce_kernel, Kernel, ReduceKernel};
use crate::level::Level;
use crate::scope_ir::{Item, Node, Program, Ref, RowShape, Scope, ScopeKind, Source};
use crate::shapes::{self, ItemShapes, ScopeShapes};

/// A program with the properties above, the shapes of its collections, and its lambdas compiled
/// at those shapes. Only [`validate`] makes one.
pub struct Valid<'a> {
    program: &'a Program,
    shapes: ScopeShapes,
    code: Vec<Code>,
}

/// The compiled lambdas of a scope item, as [`ItemShapes`] is its shapes.
pub(crate) enum Code {
    /// An operator without lambdas.
    None,
    /// One per op of the chain; `None` for the ops without a lambda.
    Linear(Vec<Option<Kernel>>),
    /// A join's or half join's projection.
    Join(Kernel),
    Reduce(ReduceKernel),
    /// A child scope's items.
    Sub(Vec<Code>),
}

impl<'a> Valid<'a> {
    /// The program, and the compiled lambdas of the root's items, for the renderer to consume.
    pub(crate) fn into_code(self) -> (&'a Program, Vec<Code>) { (self.program, self.code) }
    /// Each output's name and row shape.
    pub fn outputs(&self) -> impl Iterator<Item = (&'a str, RowShape)> + '_ {
        self.program.root.exports.iter().zip(&self.shapes.exports).map(|(export, shape)| {
            let shape = shape.as_ref().expect("a valid program's collections have shapes");
            (export.name.as_str(), shape.row.clone())
        })
    }
}

/// Check every property. `source` gives the shape a trace is published at, if it is published.
/// The error lists the problems found.
pub fn validate<'a>(program: &'a Program, source: &dyn Fn(&Source) -> Option<RowShape>) -> Result<Valid<'a>, Vec<String>> {
    let shapes = check(program, source)?;
    let mut problems = Vec::new();
    let code = lambdas(&program.root, &shapes, Level::root(program.root_width()), "root", &mut problems);
    if problems.is_empty() { Ok(Valid { program, shapes, code }) } else { Err(problems) }
}

/// Check all but the lambdas' compilation, which a pass may yet change: enough to run the passes.
pub(crate) fn check(program: &Program, source: &dyn Fn(&Source) -> Option<RowShape>) -> Result<ScopeShapes, Vec<String>> {
    structure(program)?;
    let mut problems = Vec::new();
    if let Err(e) = program.root.check_indexes(None) { problems.push(e); }
    for import in &program.root.imports {
        let (Source::Trace(trace), Some(declared), Some(shape)) = (&import.from, &import.shape, source(&import.from)) else { continue };
        if shape != declared.row {
            problems.push(format!("input {:?}, bound to {trace:?}, is declared {} but it is published as {}",
                import.name, declared.row, shape));
        }
    }
    // Only a trace's shape comes from outside; an input's must be declared.
    let (shapes, found) = shapes::infer(program, &|from| source(from).filter(|_| matches!(from, Source::Trace(_))));
    if !found.conflicts.is_empty() { problems.push(format!("conflicting shapes: {}", found.conflicts.join("; "))); }
    // A published output is an index. A function's outputs, which inference also sees, are not.
    for (export, shape) in program.root.exports.iter().zip(&shapes.exports) {
        if let Some(Err(e)) = shape.as_ref().map(|s| s.pair()) { problems.push(format!("root: output `{}` {e}", export.name)); }
    }
    problems.extend(published_diffs(program, &shapes));
    if !found.unknown.is_empty() { problems.push(format!("collections without a shape: {}", found.unknown.join("; "))); }
    // The rest follow from what is reported above, if anything is.
    if problems.is_empty() { known(&program.root, &shapes, "root", &mut problems); }
    if problems.is_empty() { Ok(shapes) } else { Err(problems) }
}

/// What a program reads and publishes has `int` diffs. A function's inputs and outputs, which
/// inference also sees, may have others.
pub(crate) fn published_diffs(program: &Program, shapes: &ScopeShapes) -> Vec<String> {
    let inputs = program.root.imports.iter().filter_map(|import| {
        let diff = import.shape.as_ref()?.diff.as_ref().filter(|d| **d != Shape::Int)?;
        Some(format!("root: input `{}` is declared with diff {diff}, and a program's inputs have `int` diffs", import.name))
    });
    let outputs = program.root.exports.iter().zip(&shapes.exports).filter_map(|(export, shape)| {
        let diff = &shape.as_ref().filter(|s| s.diff != Shape::Int)?.diff;
        Some(format!("root: output `{}` has diff {diff}. Reduce product diffs to integers before publication", export.name))
    });
    inputs.chain(outputs).collect()
}

/// Check links, feedback, names and limits, which need no shapes. No other walk of the program
/// is safe until these hold: they index by its references.
pub(crate) fn structure(program: &Program) -> Result<(), Vec<String>> {
    let mut problems = Vec::new();
    let root = &program.root;
    if root.kind != ScopeKind::Region { problems.push("root: the program root must be a region".into()); }
    if let Err(e) = program.check_feedback() { problems.push(e); }
    // Each output is published under its own name. The language refuses two outputs of one
    // name, but a program built as IR, such as an explanation, may not.
    let mut outputs = std::collections::HashSet::new();
    for export in &root.exports {
        if !outputs.insert(&export.name) { problems.push(format!("root: two outputs are named {:?}", export.name)); }
    }
    let mut inputs = std::collections::HashMap::new();
    for import in &root.imports {
        match &import.from {
            Source::Input(input) => {
                if *inputs.entry(input).or_insert(&import.shape) != &import.shape {
                    problems.push(format!("root: input {input} is declared at two shapes"));
                }
            }
            Source::Trace(_) => {}
            Source::Parent(_) => problems.push(format!("root: import {:?} is from a parent, and the root has none", import.name)),
        }
    }
    links(root, "root", &mut problems);
    if problems.is_empty() { Ok(()) } else { Err(problems) }
}

/// Check the references, binds and limits of `scope` and the scopes within it.
fn links(scope: &Scope, at: &str, problems: &mut Vec<String>) {
    // What is wrong with `r`, read when the first `ready` items have been rendered.
    let broken = |r: &Ref, ready: usize| -> Option<String> {
        let item = |i: usize| if i < ready { scope.items.get(i) } else { None };
        match *r {
            Ref::Local(i) => match item(i) {
                Some(Item::Op(_)) => None,
                Some(Item::Sub(_)) => Some(format!("reads n{i}, a scope, as if it were a collection")),
                None if i < scope.items.len() => Some(format!("reads n{i} before it is defined")),
                None => Some(format!("reads n{i}, which does not exist")),
            },
            Ref::ChildExport(i, e) => match item(i) {
                Some(Item::Sub(child)) if e < child.exports.len() => None,
                Some(Item::Sub(_)) => Some(format!("reads export {e} of scope n{i}, which does not exist")),
                Some(Item::Op(_)) => Some(format!("reads an export of n{i}, which is not a scope")),
                None if i < scope.items.len() => Some(format!("reads scope n{i} before it is defined")),
                None => Some(format!("reads scope n{i}, which does not exist")),
            },
            Ref::Import(i) if i < scope.imports.len() => None,
            Ref::Import(i) => Some(format!("reads import {i}, which does not exist")),
            Ref::Var(v) if v < scope.vars.len() => None,
            Ref::Var(v) => Some(format!("reads variable {v}, which does not exist")),
        }
    };
    for (i, item) in scope.items.iter().enumerate() {
        match item {
            Item::Op(node) => {
                for r in node.refs() {
                    if let Some(e) = broken(r, i) { problems.push(format!("{} {e}", place(scope, at, i))); }
                }
                if let Node::Reduce { limit: Some(0), .. } = node {
                    problems.push(format!("{}: a reduce's limit must be at least one", place(scope, at, i)));
                }
            }
            Item::Sub(child) => {
                for import in &child.imports {
                    match &import.from {
                        Source::Parent(r) => if let Some(e) = broken(r, i) {
                            problems.push(format!("{at}/{}: import {:?} {e}", child.name, import.name));
                        },
                        _ => problems.push(format!("{at}/{}: import {:?} is from outside the program, which only the root can read", child.name, import.name)),
                    }
                }
                links(child, &format!("{at}/{}", child.name), problems);
            }
        }
    }
    let mut bound = vec![0; scope.vars.len()];
    for bind in &scope.binds {
        let Some(count) = bound.get_mut(bind.var) else {
            problems.push(format!("{at}: binds variable {}, which does not exist", bind.var));
            continue;
        };
        *count += 1;
        if let Some(e) = broken(&bind.value, scope.items.len()) {
            problems.push(format!("{at}: the binding of variable `{}` {e}", scope.vars[bind.var].name));
        }
    }
    for (var, count) in scope.vars.iter().zip(bound) {
        if count != 1 { problems.push(format!("{at}: variable `{}` is bound {count} times, not once", var.name)); }
    }
    for export in &scope.exports {
        if let Some(e) = broken(&export.value, scope.items.len()) {
            problems.push(format!("{at}: output `{}` {e}", export.name));
        }
    }
    // Names are for printing, but the passes keep them up to date by following them.
    for (name, value) in &scope.names {
        if let Some(e) = broken(value, scope.items.len()) { problems.push(format!("{at}: the name `{name}` {e}")); }
    }
}

/// Every collection must have a shape, and no source or variable a shape with parameters.
fn known(scope: &Scope, shapes: &ScopeShapes, at: &str, problems: &mut Vec<String>) {
    for row in shapes.imports.iter().chain(&shapes.vars).flatten() {
        if !row.row.is_concrete() {
            problems.push(format!("{at}: needs concrete shapes, and one is {}", row.row));
        }
    }
    for (i, (item, shape)) in scope.items.iter().zip(&shapes.items).enumerate() {
        match (item, shape) {
            (Item::Sub(child), ItemShapes::Sub(shapes)) => known(child, shapes, &format!("{at}/{}", child.name), problems),
            (_, ItemShapes::Op(Some(_))) => {}
            _ => problems.push(format!("{} has no shape", place(scope, at, i))),
        }
    }
}

/// Compile the lambdas of a scope's items. Those that do not compile are reported in `problems`,
/// and the result is then of no use.
fn lambdas(scope: &Scope, shapes: &ScopeShapes, parent: Level, at: &str, problems: &mut Vec<String>) -> Vec<Code> {
    let level = parent.enter(scope.kind);
    scope.items.iter().zip(&shapes.items).enumerate().map(|(i, (item, inner))| match (item, inner) {
        (Item::Op(node), _) => compile(node, shapes, level).unwrap_or_else(|e| {
            problems.push(format!("{}: {e}", place(scope, at, i)));
            Code::None
        }),
        (Item::Sub(child), ItemShapes::Sub(inner)) => Code::Sub(lambdas(child, inner, level, &format!("{at}/{}", child.name), problems)),
        (Item::Sub(_), ItemShapes::Op(_)) => unreachable!("a scope's shapes are a scope's"),
    }).collect()
}

/// Compile the lambdas of `node` at the shapes of its inputs.
fn compile(node: &Node, shapes: &ScopeShapes, level: Level) -> Result<Code, String> {
    let row = |r: &Ref| shapes.of(r).expect("every collection has a shape (checked above)");
    Ok(match node {
        Node::Linear { input, ops } => {
            let input = row(input);
            Code::Linear(linear_kernels(ops, input.row, level)?)
        }
        Node::Join { left, right, projection } => {
            let (left, right) = (row(left), row(right));
            let ((key, left), (_, right)) = (left.pair()?, right.pair()?);
            Code::Join(join_kernel(projection, [key, left, right])?)
        }
        Node::HalfJoin { stream, arrangement, projection, .. } => {
            let (stream, arranged) = (row(stream), row(arrangement));
            // The stream's value is `(val, time)`, as `lift` makes it; the projection reads the val.
            let ((key, val), (_, arranged)) = (stream.pair()?, arranged.pair()?);
            let Shape::Prod(mut fields) = val else { return Err(format!("a stream value of shape {val}, not (val, time)")) };
            Code::Join(half_join_kernel(projection, [key, fields.swap_remove(0), arranged], level.width())?)
        }
        Node::Reduce { input, reducer: Reducer::Expr(lambda), limit } => {
            let input = row(input);
            let (key, val) = input.pair()?;
            Code::Reduce(reduce_kernel(lambda, [&key, &val, &input.diff], *limit)?)
        }
        Node::Arrange(_) | Node::Concat(_) | Node::Inspect { .. } => Code::None,
    })
}

/// An item, by its position and the statement it came from.
fn place(scope: &Scope, at: &str, item: usize) -> String {
    match scope.labels.get(item) {
        Some(label) => format!("{at}/n{item} ({label})"),
        None => format!("{at}/n{item}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::panic::{catch_unwind, AssertUnwindSafe};
    use crate::passes::Config;

    /// A small generator, so that a failure names the damage that repeats it.
    struct Rng(u64);
    impl Rng {
        fn below(&mut self, n: usize) -> usize {
            self.0 ^= self.0 << 13; self.0 ^= self.0 >> 7; self.0 ^= self.0 << 17;
            (self.0 % n as u64) as usize
        }
    }

    fn every_ref(scope: &mut Scope, f: &mut dyn FnMut(&mut Ref)) {
        scope.for_each_ref(&mut *f);
        for item in &mut scope.items { if let Item::Sub(child) = item { every_ref(child, f); } }
    }

    /// Point one reference somewhere else, or drop or repeat a bind.
    fn damage(program: &mut Program, rng: &mut Rng) {
        fn binds(scope: &mut Scope, f: &mut dyn FnMut(&mut Vec<crate::scope_ir::Bind>)) {
            f(&mut scope.binds);
            for item in &mut scope.items { if let Item::Sub(child) = item { binds(child, f); } }
        }
        if rng.below(8) == 0 {
            let repeat = rng.below(2) == 0;
            let mut left = 1;
            binds(&mut program.root, &mut |binds| if left > 0 && !binds.is_empty() {
                left = 0;
                if repeat { let bind = binds[0].clone(); binds.push(bind); } else { binds.remove(0); }
            });
            return;
        }
        let mut count = 0;
        every_ref(&mut program.root, &mut |_| count += 1);
        let target = rng.below(count);
        let to = match rng.below(6) {
            0 => Ref::Import(rng.below(3)),
            1 => Ref::Var(rng.below(3)),
            2 => Ref::ChildExport(rng.below(12), rng.below(3)),
            _ => Ref::Local(rng.below(12)),
        };
        let mut at = 0;
        every_ref(&mut program.root, &mut |r| { if at == target { *r = to.clone(); } at += 1; });
    }

    /// The claim this module makes: what `validate` accepts renders, and what it refuses is
    /// refused as an error. Damage checked-in programs and install each result as it is.
    #[test]
    fn damaged_programs_render_or_are_refused_but_never_panic() {
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
        let mut programs = Vec::new();
        for dir in ["tests/plan_pairs/cases", "tests/programs", "examples/programs", "examples/recipes", "examples/server/programs"] {
            let mut paths: Vec<_> = std::fs::read_dir(root.join(dir)).unwrap().map(|e| e.unwrap().path()).collect();
            paths.sort();
            for path in paths.into_iter().filter(|p| p.extension().is_some_and(|e| e == "ddp")) {
                let text = std::fs::read_to_string(&path).unwrap();
                let program = crate::lower::lower_tree(crate::parse::pipe::parse(&text));
                if validate(&program, &|_| None).is_ok() { programs.push((path, program)); }
            }
        }
        assert!(programs.len() > 40, "only {} programs", programs.len());
        let (mut rendered, mut refused) = (0, 0);
        for (path, program) in &programs {
            for seed in 1..=12u64 {
                let mut damaged = program.clone();
                let mut rng = Rng(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15));
                for _ in 0..1 + rng.below(2) { damage(&mut damaged, &mut rng); }
                let outcome = catch_unwind(AssertUnwindSafe(|| timely::execute_directly(move |worker| {
                    let mut server = crate::server::Server::new();
                    server.set_passes(Config::none());
                    server.install(worker, "p", &damaged)
                })));
                match outcome {
                    Ok(Ok(())) => rendered += 1,
                    Ok(Err(e)) => { assert!(!e.contains("panicked"), "{} with seed {seed}: {e}", path.display()); refused += 1 }
                    Err(_) => panic!("{} with seed {seed} panicked", path.display()),
                }
            }
        }
        assert!(rendered > 0 && refused > 0, "{rendered} rendered, {refused} refused");
        println!("{} programs: {rendered} rendered, {refused} refused", programs.len());
    }
}
