//! Compare plan stages with a bijection of items, imports, variables, and child exports.
//! Scalar equality is equality of graphs compiled at the known input type, not sampled values.

use crate::ir::{Lambda, LinearOp, Reducer};
use crate::scope_ir::{Item, Node, Program, Ref, RowShape, Scope, Source};
use crate::shapes::{ItemShapes, ScopeShapes};
use super::{ddp::DdpStage, Report, Stage};

impl Report {
    /// Differences after renaming scope-local items. Exported trace names remain observable.
    /// Collection topology is compared as given; scalar compilation proves pattern checks.
    /// This diagnostic compares two supplied plans. Optimizing one again may change its graph.
    pub fn compare_final(&self, other: &Report) -> Vec<String> {
        compare_stages(self.stages.last().unwrap(), other.stages.last().unwrap())
    }

    /// Compare a view with the result of lowering its DDP with the same bindings.
    /// Compare parsed syntax at the lowered stage.
    /// Expand linear chains into individual instructions and intern repeated parent references in supplied IR.
    /// No optimizer runs on either side.
    pub fn compare_lowered(&self, view: DdpStage, lowered: Program, source: &dyn Fn(&Source) -> Option<RowShape>) -> Vec<String> {
        let mut original = self.stages[view.ir_index().unwrap_or(0)].program.clone();
        // Programs supplied as IR can have several slots for the same parent reference.
        // Lowering already interns these for programs supplied as text.
        if self.context.parsed.is_none() { original.root.intern_child_imports(); }
        split_linear(&mut original.root);
        let a = super::stage(view.name(), original, source);
        let b = super::stage("lowered again", lowered, source);
        compare_stages(&a, &b)
    }
}

fn compare_stages(a: &Stage, b: &Stage) -> Vec<String> {
    let mut differences = Vec::new();
    if !a.unresolved.is_empty() || !b.unresolved.is_empty() {
        differences.push("cannot compare unresolved imports".into());
    }
    if a.program.root_width() != b.program.root_width() {
        differences.push(format!("root time width {} differs from {}", a.program.root_width(), b.program.root_width()));
    }
    if !a.problems.is_empty() || !b.problems.is_empty() { differences.push("cannot compare invalid shapes".into()); }
    compare(&a.program.root, &a.shapes, &b.program.root, &b.shapes, None, "root", &mut differences);
    differences
}

/// DDP spells each linear instruction separately.
/// Redirect readers to the last instruction of each chain before adding the links within it.
fn split_linear(scope: &mut Scope) {
    let mut last = Vec::with_capacity(scope.items.len());
    let mut next = 0;
    for item in &mut scope.items {
        next += 1;
        match item {
            Item::Sub(child) => split_linear(child),
            Item::Op(Node::Linear { ops, .. }) => next += ops.len().saturating_sub(1),
            _ => {}
        }
        last.push(next - 1);
    }
    if next == scope.items.len() { return; }
    scope.for_each_ref(|r| if let Ref::Local(i) | Ref::ChildExport(i, _) = r { *i = last[*i]; });
    let labels = std::mem::take(&mut scope.labels);
    for (i, item) in std::mem::take(&mut scope.items).into_iter().enumerate() {
        match item {
            Item::Op(Node::Linear { mut input, ops }) if ops.len() > 1 => {
                for op in ops {
                    scope.items.push(Item::Op(Node::Linear { input, ops: vec![op] }));
                    input = Ref::Local(scope.items.len() - 1);
                }
            }
            other => scope.items.push(other),
        }
        if let Some(label) = labels.get(i) { scope.labels.resize(scope.items.len(), label.clone()); }
    }
}

struct Mapping {
    imports: Vec<usize>,
    items: Vec<usize>,
    exports: Vec<Vec<usize>>,
}

impl Mapping {
    fn same(&self, a: &Ref, b: &Ref) -> bool {
        match (a, b) {
            (Ref::Import(a), Ref::Import(b)) => self.imports.get(*a) == Some(b),
            (Ref::Local(a), Ref::Local(b)) => self.items.get(*a) == Some(b),
            (Ref::Var(a), Ref::Var(b)) => a == b,
            (Ref::ChildExport(a, x), Ref::ChildExport(b, y)) => self.items.get(*a) == Some(b) && self.exports.get(*a).and_then(|e| e.get(*x)) == Some(y),
            _ => false,
        }
    }
}

fn lambda(a: &Lambda, b: &Lambda, input: Option<&corgi::Shape>) -> bool {
    let Some(input) = input else { return false };
    let compile = |lambda: &Lambda| corgi::compile(lambda.graph()?.as_ref().clone(), input);
    match (compile(a), compile(b)) {
        (Ok(a), Ok(b)) => a.graph() == b.graph(),
        _ => false,
    }
}

/// Input types for each scalar slot, including each step of a linear chain.
fn input_shapes(node: &Node, shapes: &ScopeShapes) -> Option<Vec<corgi::Shape>> {
    Some(match node {
        Node::Linear { input, ops } => {
            let shape = shapes.of(input)?;
            let mut steps = crate::shapes::linear_shapes(ops, shape.row, crate::level::Level::root(shape.time)).ok()?;
            steps.pop();
            steps
        }
        Node::Join { left, right, .. } => {
            let (l, r) = (shapes.of(left)?, shapes.of(right)?);
            vec![l.join_row(&r).ok()?]
        }
        Node::HalfJoin { stream, arrangement, .. } => {
            let (s, a) = (shapes.of(stream)?, shapes.of(arrangement)?);
            vec![s.half_join_row(&a).ok()?]
        }
        Node::Reduce { input, .. } => {
            vec![shapes.of(input)?.reduce_row().ok()?]
        }
        _ => Vec::new(),
    })
}

fn linear(a: &LinearOp, b: &LinearOp, input: Option<&corgi::Shape>) -> bool {
    match (a, b) {
        (LinearOp::Project(a), LinearOp::Project(b)) | (LinearOp::Filter(a), LinearOp::Filter(b))
        | (LinearOp::FlatMap(a), LinearOp::FlatMap(b))
        | (LinearOp::JoinFunction(a), LinearOp::JoinFunction(b)) => lambda(a, b, input),
        (LinearOp::Negate, LinearOp::Negate) | (LinearOp::Scale, LinearOp::Scale) | (LinearOp::Lift, LinearOp::Lift) => true,
        _ => false,
    }
}

fn reducer(a: &Reducer, b: &Reducer, input: Option<&corgi::Shape>) -> bool {
    match (a, b) {
        (Reducer::Expr(a), Reducer::Expr(b)) => lambda(a, b, input),
    }
}

fn node(a: &Node, b: &Node, map: &Mapping, scalar: bool, inputs: &[corgi::Shape]) -> bool {
    match (a, b) {
        (Node::Linear { input: a, ops: x }, Node::Linear { input: b, ops: y }) => map.same(a, b) && (!scalar || (x.len() == y.len() && x.iter().zip(y).enumerate().all(|(i, (a, b))| linear(a, b, inputs.get(i))))),
        (Node::Concat(a), Node::Concat(b)) => a.len() == b.len() && a.iter().zip(b).all(|(a, b)| map.same(a, b)),
        (Node::Host { input: a, operator: x }, Node::Host { input: b, operator: y }) => map.same(a, b) && x == y,
        (Node::Arrange(a), Node::Arrange(b)) => map.same(a, b),
        (Node::Join { left: a, right: b, projection: p }, Node::Join { left: c, right: d, projection: q }) => map.same(a, c) && map.same(b, d) && (!scalar || lambda(p, q, inputs.first())),
        (Node::HalfJoin { stream: a, arrangement: b, strict: s, projection: p }, Node::HalfJoin { stream: c, arrangement: d, strict: t, projection: q }) => map.same(a, c) && map.same(b, d) && s == t && (!scalar || lambda(p, q, inputs.first())),
        (Node::Reduce { input: a, reducer: x, limit: s }, Node::Reduce { input: b, reducer: y, limit: t }) => map.same(a, b) && s == t && (!scalar || reducer(x, y, inputs.first())),
        (Node::Inspect { input: a, label: x }, Node::Inspect { input: b, label: y }) => map.same(a, b) && x == y,
        _ => false,
    }
}

fn compare(a: &Scope, ash: &ScopeShapes, b: &Scope, bsh: &ScopeShapes, parent: Option<&Mapping>, path: &str, diff: &mut Vec<String>) -> Vec<usize> {
    if a.items.len() != b.items.len() { diff.push(format!("{path}: item count {} -> {}", a.items.len(), b.items.len())); }
    if a.imports.len() != b.imports.len() { diff.push(format!("{path}: import count {} -> {}", a.imports.len(), b.imports.len())); }
    if ash.vars != bsh.vars { diff.push(format!("{path}: feedback variable shapes or order changed")); }
    let mut map = Mapping { imports: vec![usize::MAX; a.imports.len()], items: vec![usize::MAX; a.items.len()], exports: vec![Vec::new(); a.items.len()] };
    let mut used = vec![false; b.imports.len()];
    for (i, imp) in a.imports.iter().enumerate() {
        let found = b.imports.iter().enumerate().position(|(j, other)| !used[j] && ash.imports[i] == bsh.imports[j] && match (&imp.from, &other.from) {
            (Source::Feed(a), Source::Feed(b)) | (Source::Input(a), Source::Input(b)) => a == b,
            (Source::Trace(a), Source::Trace(b)) => a == b,
            (Source::Parent(a), Source::Parent(b)) => parent.is_some_and(|m| m.same(a, b)),
            _ => false,
        });
        if let Some(j) = found { map.imports[i] = j; used[j] = true; }
        else { diff.push(format!("{path}: import {} has no matching source and shape", imp.name)); }
    }
    let mut used = vec![false; b.items.len()];
    for (i, item) in a.items.iter().enumerate() {
        let label = a.labels.get(i).map(String::as_str).unwrap_or("item");
        let at = format!("{path}/{label}[{i}]");
        match item {
            Item::Op(op) => {
                let inputs = input_shapes(op, ash).unwrap_or_default();
                let find = |scalar| b.items.iter().enumerate().position(|(j, other)| !used[j] && match other {
                    Item::Op(other) => node(op, other, &map, scalar, &inputs), _ => false,
                });
                let exact = find(true);
                let found = exact.or_else(|| find(false));
                if let Some(j) = found {
                    map.items[i] = j; used[j] = true;
                    if exact.is_none() {
                        let detail = if let (Node::Linear { ops: x, .. }, Item::Op(Node::Linear { ops: y, .. })) = (op, &b.items[j]) {
                            if x.len() != y.len() { format!("linear chain length {} -> {}", x.len(), y.len()) }
                            else { format!("compiled scalar graph changed at slots {:?}", x.iter().zip(y).enumerate().filter(|(i, (x, y))| !linear(x, y, inputs.get(*i))).map(|(i, _)| i).collect::<Vec<_>>()) }
                        } else { "compiled scalar graph or reducer changed".into() };
                        diff.push(format!("{at}: {detail}"));
                    }
                    if ash.of(&Ref::Local(i)) != bsh.of(&Ref::Local(j)) { diff.push(format!("{at}: output shape changed")); }
                } else { diff.push(format!("{at}: no item with matching operator and input edges")); }
            }
            Item::Sub(child) => {
                // Scope order is stable under lowering. Names are only a hint for diagnostics.
                let found = b.items.iter().enumerate().find(|(j, item)| !used[*j] && matches!(item, Item::Sub(c) if c.name == child.name))
                    .or_else(|| b.items.iter().enumerate().find(|(j, item)| !used[*j] && matches!(item, Item::Sub(_))));
                if let Some((j, Item::Sub(other))) = found {
                    if child.kind != other.kind { diff.push(format!("{at}: scope kind changed")); }
                    let (ItemShapes::Sub(x), ItemShapes::Sub(y)) = (&ash.items[i], &bsh.items[j]) else { unreachable!() };
                    map.items[i] = j; used[j] = true;
                    map.exports[i] = compare(child, x, other, y, Some(&map), &format!("{path}/{}", child.name), diff);
                } else { diff.push(format!("{at}: no matching child scope")); }
            }
        }
    }
    for (j, used) in used.iter().enumerate() {
        if !used { diff.push(format!("{path}: extra item {}[{j}]", b.labels.get(j).map(String::as_str).unwrap_or("item"))); }
    }
    if a.binds.len() != b.binds.len() || a.binds.iter().any(|x| !b.binds.iter().any(|y| x.var == y.var && map.same(&x.value, &y.value))) {
        diff.push(format!("{path}: feedback bindings changed"));
    }
    let mut exports = vec![usize::MAX; a.exports.len()];
    let mut used = vec![false; b.exports.len()];
    for (i, export) in a.exports.iter().enumerate() {
        if let Some(j) = b.exports.iter().enumerate().position(|(j, other)| !used[j] && map.same(&export.value, &other.value) && (parent.is_some() || export.name == other.name)) {
            exports[i] = j; used[j] = true;
        } else { diff.push(format!("{path}: export {:?} changed", export.name)); }
    }
    if used.iter().any(|used| !used) { diff.push(format!("{path}: extra exports")); }
    exports
}
