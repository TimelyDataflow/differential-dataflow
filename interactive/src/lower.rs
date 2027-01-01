//! Lowering from AST to the scope-tree IR.
//!
//! Statement order within a scope does not affect semantics: each scope
//! buckets its statements (rejecting duplicate names), pre-declares its
//! `set` variables so anything in the scope can refer to them, topologically lowers
//! `let`s and child scopes by dependency (a cycle among `let`s is an error;
//! use `set` for recursion), then lowers exports and the `set` bodies
//! (each emitting a `Bind`).
//!
//! Renaming local bindings or reordering independent statements can change slot numbers
//! and construction order. For example, child scopes collect free names in sorted order.
//! Each parent reference enters a child once, even if several names refer to it.
//! Distinct computations remain distinct. Only an optimizer may decide to share them.

use std::collections::{BTreeSet, HashMap, HashSet};

use crate::parse::*;
use crate::ir::LinearOp;
mod functions;
use functions::{Functions, Pending};

enum Child<'a> {
    Body(st::ScopeKind, &'a [Stmt]),
    Call(&'a str, &'a [(String, Expr)]),
}


#[derive(Clone, Copy)]
enum ItemKind { Let { publish: bool }, Scope }

/// Programs publish indexes. Functions and nested scopes return the values they compute.
enum Body<'a> { Program(Option<&'a mut Vec<String>>), Function, Nested(st::ScopeKind, &'a [PathKey]) }

#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
enum RefName {
    Plain(String),
    Path(PathKey),
}

/// The target identifies the definition. The anchor only tells us how to reach it.
#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
struct PathKey { target: Vec<String>, field: String }

impl PathKey {
    fn display(&self) -> String {
        if self.target.is_empty() { format!("::{}", self.field) }
        else { format!("::{}::{}", self.target.join("::"), self.field) }
    }
}

#[derive(Default)]
struct ScopeNames { bindings: BTreeSet<String>, children: BTreeSet<String> }

#[derive(Default)]
struct PathPlan {
    imports: HashMap<Vec<String>, BTreeSet<PathKey>>,
    exports: HashMap<Vec<String>, BTreeSet<PathKey>>,
    deps: HashMap<Vec<String>, HashMap<String, BTreeSet<String>>>,
    path_edges: HashMap<Vec<String>, HashMap<(String, String), BTreeSet<String>>>,
}

fn scope_label(path: &[String]) -> &str { path.last().map(String::as_str).unwrap_or("root") }

fn scope_address(path: &[String]) -> String {
    if path.is_empty() { "::".to_string() }
    else { format!("::{}", path.join("::")) }
}

fn export_lookup(key: &PathKey, address: &[String]) -> RefName {
    if key.target == address { RefName::Plain(key.field.clone()) }
    else { RefName::Path(key.clone()) }
}

fn collect_scopes(funcs: &Functions, body: &[Stmt], path: &[String], visible: &mut HashMap<String, Vec<String>>,
                  scopes: &mut HashMap<Vec<String>, ScopeNames>) {
    let mut names = ScopeNames::default();
    let mut all = BTreeSet::new();
    for stmt in body {
        let name = match stmt {
            Stmt::Func { .. } => panic!("function declarations belong at the program root"),
            Stmt::Feed(_, n, _) | Stmt::Input(_, n, _) | Stmt::Let(n, ..) | Stmt::Output(n, ..) | Stmt::Set(n, _) | Stmt::Scope(n, _, _) | Stmt::Call { name: n, .. } => n,
            Stmt::Var(..) => continue,
        };
        // Duplicate and conflicting definitions are reported while lowering.
        all.insert(name.clone());
        match stmt {
            Stmt::Scope(..) | Stmt::Call { .. } => { names.children.insert(name.clone()); }
            _ => { names.bindings.insert(name.clone()); }
        }
    }
    for child in &names.children {
        if let Some(other) = visible.get(child) {
            panic!("scope `{child}` in `{}` ({}) shadows visible scope `{}` in `{}` ({})",
                scope_label(path), scope_address(path), child, scope_label(other), scope_address(other));
        }
        let mut address = path.to_vec();
        address.push(child.clone());
        visible.insert(child.clone(), address);
    }
    scopes.insert(path.to_vec(), names);
    for stmt in body {
        if let Stmt::Scope(name, _, nested) = stmt {
            let mut address = path.to_vec();
            address.push(name.clone());
            collect_scopes(funcs, nested, &address, visible, scopes);
        } else if let Stmt::Call { name, func, .. } = stmt {
            let template = funcs.get(func).unwrap_or_else(|| panic!("unknown function `{func}`"));
            let bindings = template.root.exports.iter().map(|e| e.name.clone()).collect();
            let mut address = path.to_vec();
            address.push(name.clone());
            scopes.insert(address, ScopeNames { bindings, children: BTreeSet::new() });
        }
    }
    // Siblings share the same visible names. Remove only this scope's additions
    // when returning to its parent, rather than cloning the whole map per child.
    for child in &scopes[path].children { visible.remove(child); }
}

fn resolve_path(parts: &[String], absolute: bool, here: &[String],
                scopes: &HashMap<Vec<String>, ScopeNames>) -> (Vec<String>, PathKey, String) {
    let written = format!("{}{}", if absolute { "::" } else { "" }, parts.join("::"));
    let (anchor, skip) = if absolute { (Vec::new(), 0) } else {
        let first = &parts[0];
        let mut found = None;
        for depth in (1..=here.len()).rev() {
            let candidate = here[..depth].to_vec();
            if scope_label(&candidate) == first {
                found = Some((candidate, 1));
                break;
            }
        }
        if let Some(found) = found { found } else {
            let mut found = None;
            for depth in (0..=here.len()).rev() {
                let candidate = here[..depth].to_vec();
                if scopes[&candidate].children.contains(first) {
                    found = Some((candidate, 0));
                    break;
                }
            }
            found.unwrap_or_else(|| {
                if (0..=here.len()).any(|depth| scopes[&here[..depth]].bindings.contains(first)) {
                    panic!("path `{written}` needs a scope at `{first}`, but `{first}` is a binding visible from `{}` ({})",
                        scope_label(here), scope_address(here));
                }
                panic!("path `{written}` has unknown anchor `{first}` from scope `{}` ({})",
                    scope_label(here), scope_address(here));
            })
        }
    };
    assert!(parts.len() > skip, "path `{written}` in `{}` needs a final binding", scope_label(here));
    let mut target = anchor.clone();
    for component in &parts[skip..parts.len()-1] {
        let names = &scopes[&target];
        if !names.children.contains(component) {
            if names.bindings.contains(component) {
                panic!("path `{written}` needs a scope at `{component}` in `{}`, but it is a binding (at {})",
                    scope_label(&target), scope_address(&target));
            }
            panic!("path `{written}` has unknown child scope `{component}` in `{}` ({})",
                scope_label(&target), scope_address(&target));
        }
        target.push(component.clone());
        if here.starts_with(&target) {
            let suffix = parts[skip + target.len() - anchor.len()..].join("::");
            panic!("path `{written}` descends into enclosing scope `{}` from `{}`; inside `{}`, write `{suffix}` ({} from {})",
                scope_label(&target), scope_label(&anchor), scope_label(&target), scope_address(&target), scope_address(&anchor));
        }
    }
    let field = parts.last().unwrap();
    let names = &scopes[&target];
    if names.children.contains(field) {
        panic!("path `{written}` needs a binding at `{field}` in `{}`, but it is a scope ({})",
            scope_label(&target), scope_address(&target));
    }
    if !names.bindings.contains(field) {
        panic!("path `{written}`: scope `{}` does not define field `{field}` ({})",
            scope_label(&target), scope_address(&target));
    }
    (anchor, PathKey { target, field: field.clone() }, written)
}

fn resolve_expr(expr: &mut Expr, here: &[String], item: Option<&str>,
                scopes: &HashMap<Vec<String>, ScopeNames>, plan: &mut PathPlan) {
    match expr {
        Expr::Path(parts, absolute) => {
            let (anchor, key, written) = resolve_path(parts, *absolute, here, scopes);
            for depth in anchor.len()+1..=key.target.len() {
                plan.exports.entry(key.target[..depth].to_vec()).or_default().insert(key.clone());
            }
            for depth in anchor.len()+1..=here.len() {
                plan.imports.entry(here[..depth].to_vec()).or_default().insert(key.clone());
            }
            let needed = key.target.get(anchor.len()).cloned().unwrap_or_else(|| key.field.clone());
            let dependent = if here == anchor { item.map(str::to_string) }
                else { here.get(anchor.len()).cloned() };
            if let Some(dependent) = dependent {
                if dependent != needed {
                    plan.deps.entry(anchor.clone()).or_default().entry(dependent.clone()).or_default().insert(needed.clone());
                    plan.path_edges.entry(anchor).or_default().entry((dependent, needed)).or_default().insert(written);
                }
            }
            *expr = Expr::ResolvedPath { target: key.target, field: key.field };
        }
        Expr::Map(e, _) | Expr::Reduce(e, _) | Expr::Filter(e, _)
        | Expr::Negate(e) | Expr::Scale(e) | Expr::FlatMap(e, _)
        | Expr::Lift(e) | Expr::JoinFunction(e, _) | Expr::Inspect(e, _) | Expr::Arrange(e) =>
            resolve_expr(e, here, item, scopes, plan),
        Expr::Join(l, r, _) | Expr::HalfJoin(l, r, _, _) => {
            resolve_expr(l, here, item, scopes, plan);
            resolve_expr(r, here, item, scopes, plan);
        }
        Expr::Concat(parts) => for part in parts { resolve_expr(part, here, item, scopes, plan); },
        Expr::Name(_) | Expr::ResolvedPath { .. } => {},
    }
}

fn resolve_body(body: &mut [Stmt], here: &[String], scopes: &HashMap<Vec<String>, ScopeNames>, plan: &mut PathPlan) {
    for stmt in body {
        match stmt {
            Stmt::Func { .. } => panic!("function declarations belong at the program root"),
            Stmt::Let(name, _, expr) | Stmt::Output(name, _, expr) => resolve_expr(expr, here, Some(name), scopes, plan),
            Stmt::Set(_, expr) => resolve_expr(expr, here, None, scopes, plan),
            Stmt::Feed(..) | Stmt::Input(..) | Stmt::Var(..) => {},
            Stmt::Call { name, args, .. } => {
                for (_, arg) in args { resolve_expr(arg, here, Some(name), scopes, plan); }
            }
            Stmt::Scope(name, _, nested) => {
                let mut address = here.to_vec();
                address.push(name.clone());
                resolve_body(nested, &address, scopes, plan);
            }
        }
    }
}

/// Free names of `expr` that are defined at this scope level, excluding the
/// item's own name (a let referencing its own name is just an unresolved
/// reference for the current pass — not a self-dep).
fn expr_deps(expr: &Expr, defined: &BTreeSet<&str>, self_name: &str) -> BTreeSet<String> {
    let mut free = BTreeSet::new();
    expr_free_names(expr, &mut free);
    dependency_names(free, defined, self_name)
}

/// Free names of a scope body (names referenced inside that aren't bound
/// inside), restricted to names defined at the enclosing level.
fn scope_body_deps(body: &[Stmt], defined: &BTreeSet<&str>, self_name: &str) -> BTreeSet<String> {
    let mut free = BTreeSet::new();
    collect_body_free_names(body, &mut free);
    dependency_names(free, defined, self_name)
}

fn dependency_names(free: BTreeSet<RefName>, defined: &BTreeSet<&str>, self_name: &str) -> BTreeSet<String> {
    free.into_iter().filter_map(|name| match name {
        RefName::Plain(n) if n != self_name && defined.contains(n.as_str()) => Some(n),
        _ => None,
    }).collect()
}

/// Names this expression refers to that the surrounding scope must resolve.
fn expr_free_names(expr: &Expr, out: &mut BTreeSet<RefName>) {
    match expr {
        Expr::Name(n) => { out.insert(RefName::Plain(n.clone())); },
        Expr::ResolvedPath { .. } => {},
        Expr::Path(..) => unreachable!("paths must be resolved before lowering"),
        Expr::Map(e, _) | Expr::Reduce(e, _) | Expr::Filter(e, _)
            | Expr::Negate(e) | Expr::Scale(e)
            | Expr::FlatMap(e, _) | Expr::Lift(e) | Expr::JoinFunction(e, _)
            | Expr::Inspect(e, _) | Expr::Arrange(e) => expr_free_names(e, out),
        Expr::Join(l, r, _) | Expr::HalfJoin(l, r, _, _) => { expr_free_names(l, out); expr_free_names(r, out); },
        Expr::Concat(es) => { for e in es { expr_free_names(e, out); } },
    }
}

/// Recursively collect names referenced in `body`'s expressions that aren't
/// bound somewhere within `body` itself. The recursion descends through
/// nested scopes, masking out their local bindings as it goes.
fn collect_body_free_names(body: &[Stmt], out: &mut BTreeSet<RefName>) {
    let mut local = BTreeSet::new();
    for stmt in body {
        match stmt {
            Stmt::Func { .. } => panic!("function declarations belong at the program root"),
            Stmt::Feed(_, n, _) | Stmt::Input(_, n, _) | Stmt::Let(n, ..) | Stmt::Output(n, ..) | Stmt::Var(n, _) | Stmt::Set(n, _) | Stmt::Scope(n, _, _) | Stmt::Call { name: n, .. } => { local.insert(n.as_str()); },
        }
    }
    let mut inner = BTreeSet::new();
    collect_body_references(body, &mut inner);
    for name in inner {
        let bound = match &name {
            RefName::Plain(n) => local.contains(n.as_str()),
            RefName::Path(_) => false,
        };
        if !bound { out.insert(name); }
    }
}

/// References from this body, after each descendant masks its own bindings.
fn collect_body_references(body: &[Stmt], out: &mut BTreeSet<RefName>) {
    for stmt in body {
        match stmt {
            Stmt::Func { .. } => panic!("function declarations belong at the program root"),
            Stmt::Let(_, _, e) | Stmt::Output(_, _, e) | Stmt::Set(_, e) => expr_free_names(e, out),
            Stmt::Feed(..) | Stmt::Input(..) | Stmt::Var(..) => {},
            Stmt::Call { args, .. } => for (_, arg) in args { expr_free_names(arg, out); },
            Stmt::Scope(_, _, b) => collect_body_free_names(b, out),
        }
    }
}

// ===== Scope-tree lowering (AST -> scope_ir) =====
//
// Produces the tree IR (see `scope_ir`): each `{ .. }` becomes an
// owned child scope, cross-scope flow becomes explicit import/export edges,
// and feedback vars are first-class. `feed` and `input` external sources are
// accepted at the root scope only. Shapes are not stored on the tree (beyond
// an import's optional contract); they are derived from the data where needed.

use crate::scope_ir as st;

/// Lower `text` with each named input bound to the trace its label names, for tests of programs
/// that read published traces.
#[cfg(test)]
pub(crate) fn lower_bound(text: &str) -> st::Program {
    let mut program = lower_tree(crate::parse::pipe::parse(text));
    let labels: Vec<String> = program.root.imports.iter()
        .filter(|i| matches!(i.from, st::Source::Input(crate::scope_ir::InputId::Name(_))))
        .map(|i| i.name.clone()).collect();
    program.bind(labels.iter().map(|l| (l.as_str(), l.as_str()))).unwrap();
    program
}

pub fn lower_tree(stmts: Vec<Stmt>) -> st::Program {
    lower_tree_with_bindings(stmts, []).expect("no bindings to resolve")
}

/// Lower the graph from its declarations, then bind inputs to published traces.
pub fn lower_tree_with_bindings<'a>(
    stmts: Vec<Stmt>,
    bindings: impl IntoIterator<Item = (&'a str, &'a str)>,
) -> Result<st::Program, String> {
    lower_tree_at_width(stmts, bindings, 1)
}

/// Lower at the root width that will be used to install the program.
/// A call's argument may contain time as data. Its signature is only
/// available here, before the call becomes an ordinary region.
pub fn lower_tree_at_width<'a>(
    stmts: Vec<Stmt>,
    bindings: impl IntoIterator<Item = (&'a str, &'a str)>,
    width: usize,
) -> Result<st::Program, String> {
    lower_with_changes(stmts, bindings, width, None)
}

/// When planning from source, record the arrangements that lowering supplies.
/// Once the graph is built these are indistinguishable from authored ones.
pub(crate) fn lower_with_changes<'a>(
    mut stmts: Vec<Stmt>,
    bindings: impl IntoIterator<Item = (&'a str, &'a str)>,
    width: usize,
    mut changes: Option<&mut Vec<String>>,
) -> Result<st::Program, String> {
    let funcs = functions::definitions(&mut stmts, width)?;
    let (mut program, pending) = lower_body(stmts, &funcs, width, Body::Program(changes.as_deref_mut()));
    // Only a call's signature and a declared `let` need shapes.
    if !pending.is_empty() {
        let (shapes, problems) = crate::shapes::infer(&program, &|_| None);
        pending.check(&funcs, &shapes, &problems, &[])?;
    }
    // Several names, or several arguments of a call, can read one definition.
    program.root.intern_imports();
    // Give private scopes their printed names before reporting where we insert indexes.
    if !funcs.is_empty() {
        functions::avoid_shadowing(&mut program.root, &mut HashSet::new());
    }
    arrange_inputs(&mut program.root, None, changes.map(|log| ("root".to_string(), log)));
    program.bind(bindings)?;
    Ok(program)
}

/// Arrange each input that its reader needs indexed and that is not already, just before the reader.
fn arrange_inputs(
    scope: &mut st::Scope,
    parent: Option<(&[st::Item], &[bool])>,
    mut changes: Option<(String, &mut Vec<String>)>,
) {
    use st::{Item, Node, Ref};
    let imports = scope.import_indexes(parent);
    let mut remap = Vec::new();
    let mut items = Vec::new();
    let mut labels = Vec::new();
    for (mut item, label) in std::mem::take(&mut scope.items).into_iter().zip(std::mem::take(&mut scope.labels)) {
        item.for_each_ref(|r| if let Ref::Local(i) | Ref::ChildExport(i, _) = r { *i = remap[*i]; });
        match &mut item {
            Item::Sub(child) => {
                let nested = changes.as_mut().map(|(path, log)| (format!("{path}/{}", child.name), &mut **log));
                arrange_inputs(child, Some((&items, &imports)), nested);
            },
            Item::Op(node) => {
                let reader = match node {
                    Node::Join { .. } => "join",
                    Node::HalfJoin { .. } => "half_join",
                    Node::Reduce { .. } => "reduce",
                    _ => "operator",
                };
                for (i, (input, access)) in node.inputs_mut().enumerate() {
                    if access != st::Access::Index || st::indexed(&items, &imports, input) { continue; }
                    if let Some((path, log)) = &mut changes {
                        log.push(format!("inserted arrange for {reader} input {} in {path}/{label}", i + 1));
                    }
                    let r = Ref::Local(items.len());
                    items.push(Item::Op(Node::Arrange(input.clone())));
                    labels.push(label.clone());
                    *input = r;
                }
            },
        }
        remap.push(items.len());
        items.push(item);
        labels.push(label);
    }
    scope.items = items;
    scope.labels = labels;
    let remap_ref = |r: &mut Ref| if let Ref::Local(i) | Ref::ChildExport(i, _) = r { *i = remap[*i]; };
    for bind in &mut scope.binds { remap_ref(&mut bind.value); }
    for export in &mut scope.exports { remap_ref(&mut export.value); }
    for (_, value) in &mut scope.names { remap_ref(value); }
}

// A function body uses the same lowering as a program, up to the point where
// the caller's indexes determine the final arrangements.
fn lower_body(mut stmts: Vec<Stmt>, funcs: &Functions, width: usize, body: Body<'_>) -> (st::Program, Pending) {
    let mut scopes = HashMap::new();
    // The program root has no source-level name; `::` is its only explicit anchor.
    let mut visible = HashMap::new();
    collect_scopes(funcs, &stmts, &[], &mut visible, &mut scopes);
    let mut plan = PathPlan::default();
    resolve_body(&mut stmts, &[], &scopes, &mut plan);
    let empty = HashMap::new();
    let mut pending = Pending::default();
    let root = lower_scope_tree(&[], &stmts, &empty, &plan, body, funcs, &mut pending);
    (st::Program::new(root, width), pending)
}

/// Expr-lowering state for one scope. Resolves names to scope-local `Ref`s and
/// accumulates this scope's nodes and (input/trace) imports.
struct ScopeLower {
    items: Vec<st::Item>,
    /// Each item's statement name (see `st::Scope::labels`).
    labels: Vec<String>,
    /// The statement being lowered, which names the items it pushes.
    statement: String,
    imports: Vec<st::Import>,
    env: HashMap<RefName, st::Ref>,        // local names, qualified child exports, and imports
}

impl ScopeLower {
    fn push(&mut self, n: st::Node) -> st::Ref {
        let i = self.items.len();
        self.items.push(st::Item::Op(n));
        self.labels.push(self.statement.clone());
        st::Ref::Local(i)
    }
    fn lower_expr(&mut self, e: &Expr) -> st::Ref {
        match e {
            Expr::Name(name) => self.env.get(&RefName::Plain(name.clone())).cloned()
                .unwrap_or_else(|| panic!("unresolved name `{}`", name)),
            Expr::ResolvedPath { target, field } => self.env.get(&RefName::Path(PathKey { target: target.clone(), field: field.clone() })).cloned()
                .unwrap_or_else(|| panic!("unresolved path `::{}::{}`", target.join("::"), field)),
            Expr::Path(..) => unreachable!("paths must be resolved before lowering"),
            Expr::Map(e, p)     => { let r = self.lower_expr(e); self.push(st::Node::Linear { input: r, ops: vec![LinearOp::Project(p.clone())] }) },
            Expr::Filter(e, c)  => { let r = self.lower_expr(e); self.push(st::Node::Linear { input: r, ops: vec![LinearOp::Filter(c.clone())] }) },
            Expr::Negate(e)     => { let r = self.lower_expr(e); self.push(st::Node::Linear { input: r, ops: vec![LinearOp::Negate] }) },
            Expr::FlatMap(e, t) => { let r = self.lower_expr(e); self.push(st::Node::Linear { input: r, ops: vec![LinearOp::FlatMap(t.clone())] }) },
            Expr::Scale(e)      => { let r = self.lower_expr(e); self.push(st::Node::Linear { input: r, ops: vec![LinearOp::Scale] }) },
            Expr::Lift(e)       => { let r = self.lower_expr(e); self.push(st::Node::Linear { input: r, ops: vec![LinearOp::Lift] }) },
            Expr::JoinFunction(e, t) => { let r = self.lower_expr(e); self.push(st::Node::Linear { input: r, ops: vec![LinearOp::JoinFunction(t.clone())] }) },
            Expr::Arrange(e)    => { let r = self.lower_expr(e); self.push(st::Node::Arrange(r)) },
            // Before binding, arrange_inputs supplies missing indexes for joins and reductions.
            // Explicit arranges stay where written.
            Expr::Join(l, r, p) => {
                let left = self.lower_expr(l);
                let right = self.lower_expr(r);
                self.push(st::Node::Join { left, right, projection: p.clone() })
            },
            // A half join reads its stream as updates and only its second input arranged.
            Expr::HalfJoin(s, r, strict, p) => {
                let stream = self.lower_expr(s);
                let arrangement = self.lower_expr(r);
                self.push(st::Node::HalfJoin { stream, arrangement, strict: *strict, projection: p.clone() })
            },
            // The rows of the input, each once, whatever their shape.
            Expr::Reduce(e, Reducer::Distinct) => {
                let row = self.lower_expr(e);
                let keyed = self.push(st::Node::Linear { input: row, ops: vec![LinearOp::Project(crate::reducers::whole_row_key())] });
                let once = self.push(st::Node::Reduce { input: keyed, reducer: crate::ir::Reducer::Expr(Reducer::Distinct.lambda()), limit: None });
                self.push(st::Node::Linear { input: once, ops: vec![LinearOp::Project(crate::reducers::whole_row())] })
            },
            // Each row of the input, with how many there are.
            Expr::Reduce(e, Reducer::Count) => {
                let row = self.lower_expr(e);
                let keyed = self.push(st::Node::Linear { input: row, ops: vec![LinearOp::Project(crate::reducers::whole_row_key())] });
                self.push(st::Node::Reduce { input: keyed, reducer: crate::ir::Reducer::Expr(Reducer::Count.lambda()), limit: None })
            },
            Expr::Reduce(e, red)=> {
                let r = self.lower_expr(e);
                self.push(st::Node::Reduce { input: r, reducer: crate::ir::Reducer::Expr(red.lambda()), limit: red.limit() })
            },
            Expr::Inspect(e, l) => { let r = self.lower_expr(e); self.push(st::Node::Inspect { input: r, label: l.clone() }) },
            Expr::Concat(es)    => { let rs: Vec<st::Ref> = es.iter().map(|e| self.lower_expr(e)).collect(); self.push(st::Node::Concat(rs)) },
        }
    }
}

fn lower_scope_tree(
    address: &[String],
    body: &[Stmt],
    parent_env: &HashMap<RefName, st::Ref>,
    plan: &PathPlan,
    mut role: Body<'_>,
    funcs: &Functions,
    work: &mut Pending,
) -> st::Scope {
    let kind = match role {
        Body::Program(_) | Body::Function => st::ScopeKind::Region,
        Body::Nested(kind, _) => kind,
    };
    let scope_name = scope_label(address);
    let mut s = ScopeLower {
        items: Vec::new(),
        labels: Vec::new(),
        statement: String::new(),
        imports: Vec::new(),
        env: HashMap::new(),
    };

    // Pre-create imports from this scope's transitive free names (names used
    // here or in a descendant but not defined here). Doing it up front handles
    // cross-level references: an outer name a grandchild needs is imported into
    // every scope on the path.
    if let Body::Nested(..) = role {
        let mut free = BTreeSet::new();
        collect_body_free_names(body, &mut free);
        free.extend(plan.imports.get(address).into_iter().flatten().cloned().map(RefName::Path));
        for name in free {
            let from = parent_env.get(&name).cloned().unwrap_or_else(|| match &name {
                RefName::Plain(n) => panic!("scope references unknown outer name `{}`", n),
                RefName::Path(key) => panic!("path `{}` is unavailable in scope `{scope_name}`", key.display()),
            });
            let i = s.imports.len();
            s.imports.push(st::Import { name: match &name {
                RefName::Plain(n) => n.clone(),
                RefName::Path(key) => key.display(),
            }, from: st::Source::Parent(from), shape: None });
            s.env.insert(name, st::Ref::Import(i));
        }
    }

    // Bucket statements.
    let mut lets: HashMap<String, (Option<&st::RowShape>, &Expr)> = HashMap::new();
    let mut sets: Vec<(&str, &Expr)> = Vec::new();
    let mut set_names = HashSet::new();
    let mut declarations: HashMap<&str, &Option<st::RowShape>> = HashMap::new();
    let mut child_bodies: HashMap<String, Child> = HashMap::new();
    let mut order: Vec<(ItemKind, String)> = Vec::new();
    for stmt in body {
        match stmt {
            Stmt::Func { .. } => panic!("function declarations belong at the program root"),
            Stmt::Let(n, _, e) | Stmt::Output(n, _, e) => {
                // An export keeps its own declared shape.
                let shape = if let Stmt::Let(_, shape, _) = stmt { shape.as_ref() } else { None };
                assert!(lets.insert(n.clone(), (shape, e)).is_none(), "`{n}` defined twice: `let` and `output` both name a collection");
                let publish = matches!(role, Body::Program(_)) && matches!(stmt, Stmt::Output(..));
                order.push((ItemKind::Let { publish }, n.clone()));
            },
            Stmt::Var(n, s) => { assert!(declarations.insert(n, s).is_none(), "var `{n}` declared twice"); },
            Stmt::Set(n, e) => {
                assert!(set_names.insert(n.as_str()), "set `{n}` defined twice");
                sets.push((n, e));
            },
            Stmt::Scope(n, kind, b) => { assert!(child_bodies.insert(n.clone(), Child::Body(*kind, b)).is_none(), "scope `{n}` defined twice"); order.push((ItemKind::Scope, n.clone())); },
            Stmt::Call { name, func, args } => {
                assert!(child_bodies.insert(name.clone(), Child::Call(func, args)).is_none(), "scope `{name}` defined twice");
                order.push((ItemKind::Scope, name.clone()));
            }
            Stmt::Feed(..) | Stmt::Input(..) => {},
        }
    }

    // Inputs need nothing lowered before them.
    let mut names = Vec::new();
    let mut input_labels = HashSet::new();
    for stmt in body {
        let (label, name, shape, from) = match stmt {
            Stmt::Input(label, name, shape) => (label, name, shape, st::Source::Input(label.clone())),
            Stmt::Feed(label, name, shape) => (label, name, shape, st::Source::Feed(label.clone())),
            _ => continue,
        };
        assert!(input_labels.insert(label), "input `{}` is declared twice", label.label());
        assert!(!lets.contains_key(name) && !set_names.contains(name.as_str()) && !child_bodies.contains_key(name),
            "`{name}` names an input, and is defined again in this scope");
        let r = st::Ref::Import(s.imports.len());
        s.imports.push(st::Import { name: label.label(), from, shape: Some(shape.clone()) });
        names.push((name.clone(), r.clone()));
        let path = PathKey { target: address.to_vec(), field: name.clone() };
        assert!(s.env.insert(RefName::Plain(name.clone()), r.clone()).is_none(), "two inputs are named `{name}`");
        s.env.insert(RefName::Path(path), r);
    }

    for name in declarations.keys() {
        assert!(set_names.contains(name), "var `{name}` has no set in this scope");
    }
    for (name, _) in &sets {
        assert!(!lets.contains_key(*name) && !child_bodies.contains_key(*name),
            "set `{name}` conflicts with a let, output or child scope in this scope");
    }
    for name in lets.keys() {
        assert!(!child_bodies.contains_key(name), "`{name}` is both a let or output and a child scope");
    }

    // Pre-declare feedback variables so anything in the scope can refer to them.
    let mut vars: Vec<st::Var> = Vec::new();
    let mut var_id: HashMap<&str, usize> = HashMap::new();
    for (name, _) in &sets {
        let idx = vars.len();
        let shape = declarations.get(name).and_then(|shape| (*shape).clone());
        vars.push(st::Var { name: (*name).to_string(), shape });
        s.env.insert(RefName::Plain((*name).to_string()), st::Ref::Var(idx));
        s.env.insert(RefName::Path(PathKey { target: address.to_vec(), field: (*name).to_string() }), st::Ref::Var(idx));
        var_id.insert(*name, idx);
    }

    // Topologically lower lets and child scopes (deps restricted to local
    // let/scope names; vars are already bound).
    let defined: BTreeSet<&str> = lets.keys().map(|k| k.as_str())
        .chain(child_bodies.keys().map(|k| k.as_str())).collect();
    let mut deps: HashMap<String, BTreeSet<String>> = HashMap::new();
    for (n, (_, e)) in &lets { deps.insert(n.clone(), expr_deps(e, &defined, n)); }
    for (n, child) in &child_bodies {
        let needed = match child {
            Child::Body(_, b) => scope_body_deps(b, &defined, n),
            Child::Call(_, args) => args.iter().flat_map(|(_, e)| expr_deps(e, &defined, n)).collect(),
        };
        deps.insert(n.clone(), needed);
    }
    if let Some(path_deps) = plan.deps.get(address) {
        for (name, needed) in path_deps {
            if let Some(deps) = deps.get_mut(name) {
                deps.extend(needed.iter().filter(|n| defined.contains(n.as_str())).cloned());
            }
        }
    }
    drop(defined);

    // Only program outputs need an index before we bind their names.
    let indexes = match role {
        Body::Program(_) => s.imports.iter().map(|i| i.from.indexed(None)).collect::<Vec<_>>(),
        _ => Vec::new(),
    };

    // Kahn's algorithm, taking the earliest ready item in `order` each step: the same order as
    // repeatedly scanning for the first item with no pending deps, in O((n + e) log n).
    let mut pending: Vec<Option<(ItemKind, String)>> = order.into_iter().map(Some).collect();
    let index: HashMap<String, usize> = pending.iter().enumerate()
        .map(|(i, it)| (it.as_ref().unwrap().1.clone(), i)).collect();
    let mut users: Vec<Vec<usize>> = vec![Vec::new(); pending.len()];
    let mut remaining: Vec<usize> = vec![0; pending.len()];
    for (i, it) in pending.iter().enumerate() {
        for d in &deps[&it.as_ref().unwrap().1] {
            remaining[i] += 1;
            if let Some(&j) = index.get(d) { users[j].push(i); }
        }
    }
    drop(deps);
    let mut ready: BTreeSet<usize> = (0..pending.len()).filter(|&i| remaining[i] == 0).collect();
    while let Some(pos) = ready.pop_first() {
        for &u in &users[pos] {
            remaining[u] -= 1;
            if remaining[u] == 0 { ready.insert(u); }
        }
        let (kind, name) = pending[pos].take().unwrap();
        match kind {
            ItemKind::Let { publish } => {
                let (shape, e) = lets.remove(&name).unwrap();
                s.statement = name.clone();
                let mut r = s.lower_expr(e);
                // Bind the published index here, before any reference to this name is lowered.
                if publish && !st::indexed(&s.items, &indexes, &r) {
                    if let Body::Program(Some(log)) = &mut role {
                        log.push(format!("inserted arrange for output {name}"));
                    }
                    r = s.push(st::Node::Arrange(r));
                }
                if let Some(shape) = shape { work.lets.push((work.path.clone(), name.clone(), r.clone(), shape.clone())); }
                names.push((name.clone(), r.clone()));
                s.env.insert(RefName::Plain(name.clone()), r.clone());
                s.env.insert(RefName::Path(PathKey { target: address.to_vec(), field: name }), r);
            },
            ItemKind::Scope => {
                let mut child_address = address.to_vec();
                child_address.push(name.clone());
                let wanted: Vec<PathKey> = plan.exports.get(&child_address).into_iter().flatten().cloned().collect();
                let child = match child_bodies.remove(&name).unwrap() {
                    Child::Body(kind, b) => {
                        work.path.push(s.items.len());
                        let child = lower_scope_tree(&child_address, b, &s.env, plan, Body::Nested(kind, &wanted), funcs, work);
                        work.path.pop();
                        child
                    }
                    Child::Call(func, args) => {
                        s.statement = name.clone();
                        funcs[func].instantiate(&child_address, args, &wanted, &mut s, work)
                    }
                };
                let cidx = s.items.len();
                s.items.push(st::Item::Sub(child));
                s.labels.push(name.clone());
                for (slot, key) in wanted.into_iter().enumerate() {
                    s.env.insert(RefName::Path(key), st::Ref::ChildExport(cidx, slot));
                }
            },
        }
    }

    let rest: Vec<String> = pending.into_iter().flatten().map(|(_, n)| n).collect();
    if !rest.is_empty() {
        let names: BTreeSet<_> = rest.iter().cloned().collect();
        let paths: BTreeSet<_> = plan.path_edges.get(address).into_iter().flat_map(HashMap::iter)
            .filter(|((from, to), _)| names.contains(from) && names.contains(to))
            .flat_map(|(_, paths)| paths.iter().cloned()).collect();
        panic!("cycle between scopes or lets in `{scope_name}` ({}): {:?}; paths {:?}; use `set` in this scope to break the cycle",
            scope_address(address), rest, paths);
    }

    // Lower set bodies and emit binds.
    let mut binds: Vec<st::Bind> = Vec::new();
    for (name, e) in &sets {
        s.statement = (*name).to_string();
        let r = s.lower_expr(e);
        binds.push(st::Bind { var: var_id[*name], value: r });
    }

    // Exports: the root takes its `output` statements; a child surrenders the
    // fields its parent asked for.
    let mut exports: Vec<st::Export> = Vec::new();
    if let Body::Nested(_, exports_wanted) = role {
        for key in exports_wanted {
            let r = s.env.get(&export_lookup(key, address)).cloned()
                .unwrap_or_else(|| panic!("path `{}` is unavailable in scope `{scope_name}`", key.display()));
            let name = if key.target == address { key.field.clone() } else { key.display() };
            exports.push(st::Export { name, value: r, shape: None });
        }
    } else {
        for stmt in body {
            // The names were bound in dependency order. Publish them in declaration order.
            let Stmt::Output(name, shape, _) = stmt else { continue };
            let value = s.env[&RefName::Plain(name.clone())].clone();
            exports.push(st::Export { name: name.clone(), value, shape: shape.clone() });
        }
    }

    st::Scope { kind, name: scope_name.to_string(), imports: s.imports, vars, items: s.items, labels: s.labels, names, binds, exports }
}

#[cfg(test)]
mod tree_tests {
    use super::*;
    use crate::scope_ir::{Ref, Source};

    fn parse(src: &str) -> Vec<Stmt> { crate::parse::pipe::parse(src) }
    fn subs(s: &st::Scope) -> Vec<&st::Scope> {
        s.items.iter().filter_map(|i| match i { st::Item::Sub(c) => Some(c), _ => None }).collect()
    }
    fn child<'a>(scope: &'a st::Scope, name: &str) -> &'a st::Scope {
        subs(scope).into_iter().find(|c| c.name == name).unwrap()
    }
    fn reads_a_child_export(s: &st::Scope) -> bool {
        s.items.iter().any(|i| matches!(i, st::Item::Op(st::Node::Linear { input: Ref::ChildExport(..), .. })))
    }

    #[test]
    fn declarations_determine_join_indexes_before_binding() {
        use st::{Item::Op, Node::*};
        let text = "feed roots as r : (int, ()); input 0 as e : (int, int); output hop = r | join(e);";
        let mut later = lower_tree(parse(text));
        let check = |p: &st::Program| assert!(matches!(p.root.items.as_slice(), [
            Op(Arrange(Ref::Import(0))),
            Op(Join { left: Ref::Local(0), right: Ref::Import(1), .. }),
            Op(Arrange(Ref::Local(1))),
        ]));
        check(&later);
        let bindings = [("0", "graph::edges")];
        later.bind(bindings).unwrap();
        check(&later);
        check(&lower_tree_with_bindings(parse(text), bindings).unwrap());
        let error = later.bind([("roots", "graph::edges")]).unwrap_err();
        assert!(error.contains("cannot bind feed"), "{error}");
    }

    #[test]
    fn references_to_an_output_read_its_published_index() {
        use st::{Item::Op, Node::*};
        let text = "
            feed rows : (int, int);
            output low = first | min;
            output first = rows;
            output alias = first;
            output independent = rows;
        ";
        let p = lower_tree(parse(text));
        assert!(matches!(p.root.items.as_slice(), [
            Op(Arrange(Ref::Import(0))),
            Op(Reduce { input: Ref::Local(0), .. }),
            Op(Arrange(Ref::Import(0))),
        ]));
        let outputs: Vec<_> = p.root.exports.iter().map(|e| e.value.clone()).collect();
        assert_eq!(outputs, [Ref::Local(1), Ref::Local(0), Ref::Local(0), Ref::Local(2)]);
        let plan = crate::plan::report(text, &|_| None, &crate::passes::Config::none()).unwrap();
        let emitted = plan.emit_ddp().unwrap().text;
        let diff = plan.compare_lowered(crate::plan::ddp::DdpStage::Lowered, lower_tree(parse(&emitted)), &|_| None);
        assert!(diff.is_empty(), "{emitted} {diff:?}");
    }

    #[test]
    fn reuses_local_arrangements_without_passes() {
        let producer = "min";
        let text = format!(r#"
            feed 0 as rows_in : (int, ());
            let rows = rows_in | {producer};
            output join = rows | join(rows, (k, (_, _)) -> (k, ()));
            output half = rows | lift | half_join(rows, 0, (k, ((_, _), t)) -> (k, ((), t)));
            output reduce = rows | min;
            output distinct = rows | distinct;
        "#);
        let program = lower_tree(parse(&text));
        // One for the input, and one for `distinct`, which groups whole rows. One for each output
        // but `reduce`, which is an index already.
        assert_eq!(program.root.items.iter().filter(|item| matches!(item, st::Item::Op(st::Node::Arrange(_)))).count(), 5, "{producer}");
        let passes = crate::passes::Config::none();
        let report = crate::plan::report(&text, &|_| None, &passes).unwrap();
        let printed = report.emit_ddp().unwrap().text;
        let replanned = crate::plan::report(&printed, &|_| None, &passes).unwrap();
        assert!(report.compare_final(&replanned).is_empty(), "{producer}");
        assert_eq!(printed, replanned.emit_ddp().unwrap().text, "{producer}");
    }

    #[test]
    fn count_groups_whole_rows_whatever_their_shape() {
        use st::{Item::Op, Node::*};
        for row in ["int", "(int, ())", "(int, int)", "(int, int, int)", "List(int)"] {
            let text = format!(r#"feed 0 as rows : {row}; output out = rows | count | min;"#);
            let program = lower_tree(parse(&text));
            // `min` reads the index of `count`, whose key is the row.
            assert!(matches!(program.root.items.as_slice(), [
                Op(Linear { input: Ref::Import(0), .. }), Op(Arrange(Ref::Local(0))),
                Op(Reduce { input: Ref::Local(1), .. }), Op(Reduce { input: Ref::Local(2), .. }),
            ]), "{text}");
        }
    }

    #[test]
    fn distinct_groups_whole_rows_whatever_their_shape() {
        use st::{Item::Op, Node::*};
        for row in ["int", "(int, ())", "(int, int)", "(int, int, int)", "List(int)"] {
            let text = format!(r#"feed 0 as rows : {row}; output out = rows | distinct | map(x -> (x, ()));"#);
            let program = lower_tree(parse(&text));
            assert!(matches!(program.root.items.as_slice(), [
                Op(Linear { input: Ref::Import(0), .. }), Op(Arrange(Ref::Local(0))),
                Op(Reduce { input: Ref::Local(1), .. }), Op(Linear { input: Ref::Local(2), .. }),
                Op(Linear { input: Ref::Local(3), .. }), Op(Arrange(Ref::Local(4))),
            ]), "{text}");
        }
    }

    /// Rows of `(k, ())` are grouped by `k` when passes run, so a reader by `k` shares the index.
    #[test]
    fn a_distinct_of_unit_values_is_an_index() {
        for (row, arranges) in [("(int, ())", 3), ("(int, int)", 4)] {
            let text = format!(r#"
                feed 0 as rows_in : {row};
                let rows = rows_in | distinct;
                feed 1 as rows1 : (int, int);
                output out = rows | join(rows1, (k, (_, x)) -> (k, x));
            "#);
            let mut program = lower_tree(parse(&text));
            crate::passes::optimize(&mut program);
            program.root.check_indexes(None).unwrap();
            let found = program.root.items.iter().filter(|i| matches!(i, st::Item::Op(st::Node::Arrange(_)))).count();
            assert_eq!(found, arranges, "{row}");
        }
    }

    #[test]
    fn reductions_read_an_existing_index() {
        let program = lower_tree(parse(r#"
            feed 0 as rows_in : (int, int);
            let rows = rows_in | arrange;
            output min = rows | min;
            output collect = rows | collect;
        "#));
        let arranges = program.root.items.iter().filter(|i| matches!(i, st::Item::Op(st::Node::Arrange(_)))).count();
        assert_eq!(arranges, 1);
    }

    #[test]
    fn arranges_only_the_lookup_side_of_a_half_join() {
        use st::{Item::Op, Node::*};
        let program = lower_tree(parse(r#"
            feed 0 as a : (int, int);
            feed 1 as b : (int, int);
            output pairs = a | lift | half_join(b, 0);
        "#));
        assert!(matches!(program.root.items.as_slice(), [
            Op(Linear { .. }), Op(Arrange(Ref::Import(1))),
            Op(HalfJoin { stream: Ref::Local(0), arrangement: Ref::Local(1), .. }),
            Op(Arrange(Ref::Local(2))), // to publish
        ]));
    }

    #[test]
    fn arranges_consumers_of_unindexed_rows() {
        let program = lower_tree(parse(r#"
            feed 0 as rows_in : (int, int);
            let rows = rows_in | distinct | map((k, v) -> (v, k));
            output join = rows | join(rows, (k, (a, _)) -> (k, a));
            output half = rows | lift | half_join(rows, 0, (k, ((a, _), t)) -> (k, (a, t)));
            output reduce = rows | min;
            output distinct = rows | distinct;
        "#));
        for item in &program.root.items {
            let inputs = match item {
                st::Item::Op(st::Node::Join { left, right, .. }) => vec![left, right],
                st::Item::Op(st::Node::HalfJoin { arrangement, .. }) => vec![arrangement],
                st::Item::Op(st::Node::Reduce { input, .. }) => vec![input],
                _ => Vec::new(),
            };
            for input in inputs { assert!(st::indexed(&program.root.items, &[], input), "{item:?}"); }
        }
    }

    #[test]
    fn keeps_explicit_arranges_and_scope_boundaries() {
        let program = lower_tree_with_bindings(parse(r#"
            feed 0 as rows_in : (int, ());
            let rows = rows_in | arrange | arrange;
            inner: { let reduced = ::rows | min; }
            output local = rows | min | arrange;
            output child = inner::reduced | min;
            input trace as trace_in : (int, ());
            output trace = trace_in | min;
        "#), [("trace", "p::trace")]).unwrap();
        let arranges: Vec<_> = program.root.items.iter().filter_map(|item| match item {
            st::Item::Op(st::Node::Arrange(input)) => Some(input),
            _ => None,
        }).collect();
        // The two written indexes on rows and the one after min survive,
        // alongside the required index on the child export. The trace is already indexed.
        assert_eq!(arranges.len(), 4);
        assert!(arranges.iter().any(|input| matches!(input, Ref::ChildExport(..))));
        let inner = child(&program.root, "inner");
        assert!(matches!(&inner.items[0], st::Item::Op(st::Node::Reduce { input: Ref::Import(_), .. })));
        program.root.check_indexes(None).unwrap();
    }

    #[test]
    fn child_reads_the_index_of_a_reduce() {
        for value in ["()", "int"] {
            let text = format!(r#"
                feed 0 as rows_in : (int, {value});
                let rows = rows_in | collect;
                child: {{ let low = ::rows | min; }}
                output low = child::low;
            "#);
            let program = lower_tree(parse(&text));
            assert!(matches!(child(&program.root, "child").items[0], st::Item::Op(st::Node::Reduce { .. })), "{value}");
            program.root.check_indexes(None).unwrap();
        }
    }

    #[test]
    fn set_bindings_ignore_statement_order_across_nested_scopes() {
        let src = "\
            feed 0 as seed : (int, int);\n\
            outer: {\n\
                set a = ::seed + from_inner;\n\
                inner: { set c = outer::a + c; var c; }\n\
                let from_inner = inner::c;\n\
                var a : ((int), ());\n\
                set b = ::seed + from_inner;\n\
                var b;\n\
            }\n\
            output out = outer::a;";
        let program = lower_tree(parse(src));
        let outer = subs(&program.root)[0];
        let inner = subs(outer)[0];
        assert_eq!(outer.vars.iter().map(|v| v.name.as_str()).collect::<Vec<_>>(), ["a", "b"]);
        assert_eq!(outer.binds.len(), 2);
        assert!(outer.vars[0].shape.is_some());
        assert!(outer.vars[1].shape.is_none());
        assert_eq!(inner.vars.len(), 1);
        assert_eq!(inner.binds.len(), 1);
    }

    #[test]
    fn rejects_invalid_set_and_var_names() {
        for (src, expected) in [
            ("set x = x; set x = x;", "set `x` defined twice"),
            ("s: { set x = x; set x = x; }", "set `x` defined twice"),
            ("s: { var x; }", "var `x` has no set"),
            ("s: { var x; let y = x; }", "var `x` has no set"),
            ("s: { var x; var x; set x = x; }", "var `x` declared twice"),
            ("s: { let x = x; set x = x; }", "set `x` conflicts"),
            ("s: { x: {} set x = x; }", "set `x` conflicts"),
            ("s: { var x; child: { set x = x; } }", "var `x` has no set"),
            ("feed 0 as rows : (int, int); output a = rows; feed 1 as rows1 : (int, int); output a = rows1;", "`a` defined twice"),
        ] {
            let err = std::panic::catch_unwind(|| lower_tree(parse(src))).unwrap_err();
            let message = err.downcast_ref::<String>().expect("string panic");
            assert!(message.contains(expected), "{src}: {message}");
        }
    }

    /// Repeated references and aliases of the same parent value use one import.
    #[test]
    fn one_import_per_parent_reference() {
        let p = lower_tree(parse(r#"
            feed 0 as rows : (int, int);
            let z = rows | negate;
            let a = z;
            s: { t: { let v = ::rows + ::rows + ::a + ::z; } let o = t::v; }
            output out = s::o;"#));
        let s = child(&p.root, "s");
        assert_eq!(s.imports.len(), 2);
        for source in [Source::Parent(Ref::Local(0)), Source::Parent(Ref::Import(0))] {
            assert!(s.imports.iter().any(|i| i.from == source));
        }
        assert_eq!(child(s, "t").imports.len(), 2);
    }

    #[test]
    fn calls_share_repeated_arguments_across_nested_scopes() {
        for (args, count) in [("a = rows, b = rows", 1), ("a = a, b = z", 1), ("a = rows, b = z", 2)] {
            let p = lower_tree(parse(&format!(r#"
                feed 0 as rows : (int, int);
                func pair {{ input a : (int, int); input b : (int, int); t: {{ let v = ::a + ::b; }} output o = t::v; }}
                let z = rows | negate;
                let a = z;
                let s = call pair {{ {args} }};
                output out = s::o;"#)));
            let s = child(&p.root, "s");
            assert_eq!(s.imports.len(), count, "{args}");
            assert_eq!(child(s, "t").imports.len(), count, "{args}");
        }
    }

    #[test]
    fn lowers_reach_to_tree() {
        let src = "\
            feed 0 as edges_in : ((int, int), ());\n\
            let edges = edges_in | map(((src, dst), ()) -> (src, dst));\n\
            feed 1 as roots_in : ((int), ());\n\
            let roots = roots_in | map(((n), ()) -> (n, ()));\n\
            reach: {\n\
                let proposals = reach | join(::edges, (_, (_, dst)) -> (dst, ()));\n\
                set reach = ::roots + proposals | distinct;\n\
            }\n\
            output result = reach::reach | map(_ -> ((), ())) | arrange | inspect(\"total\");";
        let prog = lower_tree(parse(src));

        // root: two Feed imports, one child (reach), one export.
        assert_eq!(prog.root.imports.len(), 2);
        assert!(prog.root.imports.iter().all(|i| matches!(i.from, Source::Feed(_))));
        assert_eq!(subs(&prog.root).len(), 1);
        assert_eq!(prog.root.exports.len(), 1);
        assert_eq!(prog.root.exports[0].name, "result");

        // the reach scope: one feedback var, two Parent imports, one bind,
        // and one export named "reach".
        let reach = subs(&prog.root)[0];
        assert_eq!(reach.vars.len(), 1);
        assert_eq!(reach.imports.len(), 2);
        assert!(reach.imports.iter().all(|i| matches!(i.from, Source::Parent(_))));
        assert_eq!(reach.binds.len(), 1);
        assert_eq!(reach.exports.len(), 1);
        assert_eq!(reach.exports[0].name, "reach");

        // the root export chain consumes the child's export.
        assert!(reads_a_child_export(&prog.root), "root should read reach::reach as a child export");
    }

    #[test]
    fn lowers_two_level_nesting_with_transitive_import() {
        // root -> outer -> inner, with `i` (a root input) used only deep in inner.
        let src = "\
            feed 0 as i_in : ((int, int), ());\n\
            let i = i_in | map(((a, b), ()) -> (a, b));\n\
            outer: {\n\
                inner: {\n\
                    set x = ::i | distinct;\n\
                }\n\
                let y = inner::x;\n\
            }\n\
            output result = outer::y;";
        let prog = lower_tree(parse(src));
        assert_eq!(subs(&prog.root).len(), 1);              // outer
        let outer = subs(&prog.root)[0];
        assert_eq!(subs(outer).len(), 1);                   // inner
        let inner = subs(outer)[0];
        assert_eq!(inner.vars.len(), 1);                    // x
        // `i` is threaded as an import through both levels.
        assert!(outer.imports.iter().any(|im| im.name == "::i"));
        assert!(inner.imports.iter().any(|im| im.name == "::i"));
    }

    #[test]
    fn lowers_scc_depth_two() {
        let src = include_str!("../examples/programs/scc.ddp");
        let prog = lower_tree(parse(src));
        assert_eq!(subs(&prog.root).len(), 1); // outer
        let outer = subs(&prog.root)[0];
        assert_eq!(subs(outer).len(), 2); // fwd, bwd (depth 2)
        assert_eq!(outer.vars.len(), 1); // trim
        assert!(outer.exports.iter().any(|e| e.name == "scc"));
        for child in subs(outer) {
            assert_eq!(child.vars.len(), 1); // proposals
            assert!(child.exports.iter().any(|e| e.name == "labels"));
        }
        assert!(reads_a_child_export(&prog.root)); // root reads outer::scc
    }

    #[test]
    fn grandchild_reads_uncle_export_through_parent() {
        let src = "feed 0 as source : (int, int); uncle: { let value = ::source; } \
            parent: { child: { let result = ::uncle::value; } let result = child::result; } \
            output out = parent::result;";
        let prog = lower_tree(parse(src));
        let uncle = child(&prog.root, "uncle");
        let parent = child(&prog.root, "parent");
        let grandchild = child(parent, "child");
        assert_eq!(uncle.exports[0].name, "value");
        let parent_import = parent.imports.iter().find(|i| i.name == "::uncle::value").unwrap();
        assert!(matches!(parent_import.from, Source::Parent(Ref::ChildExport(..))));
        let child_import = grandchild.imports.iter().find(|i| i.name == "::uncle::value").unwrap();
        assert!(matches!(child_import.from, Source::Parent(Ref::Import(_))));
    }

    #[test]
    #[should_panic(expected = "scope `X` in `outer` (::outer) shadows visible scope `X` in `X` (::X)")]
    fn local_child_shadows_outer_scope() {
        let src = "feed 0 as source0 : (int, int); feed 1 as source1 : (int, int); \
            X: { let value = ::source0; } \
            outer: { X: { let value = ::source1; } \
                inner: { let picked = outer::X::value; } let result = inner::picked; } \
            output out = outer::result;";
        lower_tree(parse(src));
    }

    #[test]
    fn var_body_reads_sibling_var() {
        let src = "feed 0 as source : (int, int); first: { set result = ::second::value; } \
            second: { set value = ::source; } output out = first::result;";
        let prog = lower_tree(parse(src));
        let first = child(&prog.root, "first");
        assert!(matches!(first.imports.iter().find(|i| i.name == "::second::value").unwrap().from,
            Source::Parent(Ref::ChildExport(..))));
        assert!(matches!(first.binds[0].value, Ref::Import(_)));
    }

    #[test]
    fn local_binding_does_not_hide_outer_scope_qualifier() {
        let src = "feed 0 as source : (int, int); X: { let value = ::source; } \
            middle: { let X = ::source; let result = ::X::value; } \
            output out = middle::result;";
        let prog = lower_tree(parse(src));
        let middle = child(&prog.root, "middle");
        assert!(middle.imports.iter().any(|i| i.name == "::X::value"
            && matches!(i.from, Source::Parent(Ref::ChildExport(..)))));
    }

    #[test]
    #[should_panic(expected = "cycle between scopes or lets in `root` (::): [\"first\", \"second\"]")]
    fn sibling_scope_cycle_is_rejected() {
        lower_tree(parse("first: { let x = ::second::y; } second: { let y = ::first::x; }"));
    }

    #[test]
    fn scope_cycle_names_both_paths() {
        let error = std::panic::catch_unwind(|| {
            lower_tree(parse("first: { let x = ::second::y; } second: { let y = ::first::x; }"));
        }).unwrap_err();
        let message = error.downcast_ref::<String>().unwrap();
        assert!(message.contains("first::x") && message.contains("second::y"), "{message}");
    }

    #[test]
    #[should_panic(expected = "path `::second::missing`: scope `second` does not define field `missing`")]
    fn missing_sibling_field_names_scope_and_field() {
        lower_tree(parse("feed 0 as source : (int, int); first: { let x = ::second::missing; } second: { let value = ::source; }"));
    }

    #[test]
    #[should_panic(expected = "`X` is both a let or output and a child scope")]
    fn binding_and_scope_cannot_share_a_name() {
        lower_tree(parse("feed 0 as a : (int, int); let X = a; X: { let value = ::a; }"));
    }

    #[test]
    fn root_path_descends_three_scopes() {
        let src = "feed 0 as source : (int, int); a: { b: { c: { let value = ::source; } } } \
            output out = a::b::c::value;";
        let prog = lower_tree(parse(src));
        assert_eq!(child(child(child(&prog.root, "a"), "b"), "c").exports[0].name, "value");
        // The scope's rows are indexed at the root, to publish.
        let Ref::Local(i) = prog.root.exports[0].value else { panic!("a local index") };
        assert!(matches!(prog.root.items[i], st::Item::Op(st::Node::Arrange(Ref::ChildExport(..)))));
    }

    #[test]
    fn grandchild_reads_uncles_child() {
        let src = "feed 0 as source : (int, int); uncle: { branch: { let value = ::source; } } \
            parent: { child: { let result = ::uncle::branch::value; } let result = child::result; } \
            output out = parent::result;";
        let prog = lower_tree(parse(src));
        let parent = child(&prog.root, "parent");
        let grandchild = child(parent, "child");
        assert!(parent.imports.iter().any(|i| i.name == "::uncle::branch::value"
            && matches!(i.from, Source::Parent(Ref::ChildExport(..)))));
        assert!(grandchild.imports.iter().any(|i| i.name == "::uncle::branch::value"
            && matches!(i.from, Source::Parent(Ref::Import(_)))));
    }

    #[test]
    fn enclosing_scope_reads_the_rest_inside_it() {
        let src = "feed 0 as source : (int, int); outer: { fwd: { let labels = ::source; } \
            bwd: { let result = outer::fwd::labels; } let result = bwd::result; } \
            output out = outer::result;";
        let prog = lower_tree(parse(src));
        let outer = child(&prog.root, "outer");
        let bwd = child(outer, "bwd");
        assert!(bwd.imports.iter().any(|i| i.name == "::outer::fwd::labels"
            && matches!(i.from, Source::Parent(Ref::ChildExport(..)))));
    }

    #[test]
    fn one_field_can_be_read_at_two_anchors() {
        let src = "feed 0 as source : (int, int); outer: { fwd: { let labels = ::source; } \
            bwd: { let result = outer::fwd::labels; } let result = bwd::result; } \
            other: { let result = ::outer::fwd::labels; } \
            output out = outer::result + other::result;";
        let prog = lower_tree(parse(src));
        assert_eq!(child(child(&prog.root, "outer"), "fwd").exports.len(), 1);
        assert!(child(&prog.root, "other").imports.iter().any(|i| i.name == "::outer::fwd::labels"));
        // Nor does a scope between the readers and the definition pass it on twice.
        let nested = "feed 0 as source : (int, int); outer: { mid: { fwd: { let labels = ::source; } } \
            let result = mid::fwd::labels; } output out = outer::result + outer::mid::fwd::labels;";
        let tree = lower_tree(parse(nested));
        assert_eq!(child(child(&tree.root, "outer"), "mid").exports.len(), 1);
    }

    #[test]
    #[should_panic(expected = "path `outer::fwd::labels` descends into enclosing scope `fwd` from `outer`; inside `fwd`, write `labels`")]
    fn path_into_enclosing_scope_is_rejected() {
        lower_tree(parse("feed 0 as edges : (int, int); outer: { fwd: { let labels = ::edges; let x = outer::fwd::labels; } }"));
    }

    #[test]
    fn disjoint_subtrees_can_reuse_scope_name() {
        let src = "feed 0 as source : (int, int); left: { shared: { let value = ::source; } \
            let result = shared::value; } right: { shared: { let value = ::source; } \
            let result = shared::value; } output out = left::result + right::result;";
        let prog = lower_tree(parse(src));
        assert_eq!(child(child(&prog.root, "left"), "shared").exports[0].name, "value");
        assert_eq!(child(child(&prog.root, "right"), "shared").exports[0].name, "value");
    }

    #[test]
    fn root_is_available_as_a_child_scope_name() {
        let prog = lower_tree(parse("feed 0 as source : (int, int); root: { let value = ::source; } output out = root::value;"));
        assert_eq!(child(&prog.root, "root").exports[0].name, "value");
    }

    #[test]
    #[should_panic(expected = "path `unknown::value` has unknown anchor `unknown` from scope `root`")]
    fn unknown_anchor_names_path_and_scope() {
        lower_tree(parse("output out = unknown::value;"));
    }

    #[test]
    #[should_panic(expected = "path `a::missing::value` has unknown child scope `missing` in `a`")]
    fn unknown_child_names_path_and_scope() {
        lower_tree(parse("feed 0 as x : (int, int); a: { let value = ::x; } output out = a::missing::value;"));
    }

    #[test]
    #[should_panic(expected = "path `a::value::field` needs a scope at `value` in `a`, but it is a binding")]
    fn binding_cannot_be_path_scope() {
        lower_tree(parse("feed 0 as x : (int, int); a: { let value = ::x; } output out = a::value::field;"));
    }

    #[test]
    #[should_panic(expected = "path `a::b` needs a binding at `b` in `a`, but it is a scope")]
    fn scope_cannot_be_path_field() {
        lower_tree(parse("feed 0 as x : (int, int); a: { b: { let value = ::x; } } output out = a::b;"));
    }
}

#[cfg(test)]
mod optimize_tests {
    use super::*;
    use crate::scope_ir::{Item, Node, Ref};

    fn parse(src: &str) -> Vec<Stmt> { crate::parse::pipe::parse(src) }
    fn ops(s: &st::Scope) -> Vec<&Node> {
        s.items.iter().filter_map(|i| match i { Item::Op(n) => Some(n), _ => None }).collect()
    }

    #[test]
    fn fuses_linear_chains() {
        let src = "feed 0 as a_in : ((int, int), ()); let a = a_in | map(((a, b), ()) -> (a, b)) | filter((a, b) -> (a, b) ne) | negate;\noutput result = a;";
        let mut p = lower_tree(parse(src));
        assert_eq!(p.op_count(), 4); // three single-op Linears and an output index
        crate::passes::optimize(&mut p);
        assert_eq!(p.op_count(), 2, "chain should fuse to one Linear before the index");
        let Node::Linear { ops, .. } = ops(&p.root)[0] else { panic!("expected a Linear") };
        assert_eq!(ops.len(), 3, "fused Linear carries all three ops in order");
        assert!(matches!(ops[0], LinearOp::Project(_)));
        assert!(matches!(ops[2], LinearOp::Negate));
    }

    #[test]
    fn shares_arrangements_across_joins() {
        // `a` feeds two joins; its two implicit Arranges must dedup to one.
        let src = "\
            feed 0 as edges : ((int, int), ());\n\
            let a = edges | map(((a, b), ()) -> (a, b));\n\
            let b = edges | map(((a, b), ()) -> (b, a));\n\
            let j1 = a | join(b, (_, (x, y)) -> (x, y));\n\
            let j2 = a | join(b, (_, (x, y)) -> (y, x));\n\
            output result = j1 + j2;";
        let mut p = lower_tree(parse(src));
        crate::passes::optimize(&mut p);
        let arranges = ops(&p.root).iter().filter(|n| matches!(n, Node::Arrange(_))).count();
        assert_eq!(arranges, 3, "one shared arrangement per distinct input (a, b), and the output's");
    }

    #[test]
    fn collapses_arrange_of_reduce() {
        // An explicit Arrange directly after a Reduce can be collapsed.
        let src = "\
            feed 0 as a_in : (int, ());\n\
            let a = a_in | min | arrange;\n\
            feed 1 as b : (int, int);\n\
            output result = a | join(b, (_, (x, _)) -> (x, ()));";
        let mut p = lower_tree(parse(src));
        let redundant = |program: &st::Program| ops(&program.root).into_iter().any(|n| {
            matches!(n, Node::Arrange(Ref::Local(j)) if matches!(&program.root.items[*j], Item::Op(Node::Reduce { .. })))
        });
        assert!(redundant(&p));
        crate::passes::optimize(&mut p);
        assert!(!redundant(&p), "Arrange of a Reduce should have collapsed");
    }

    #[test]
    fn optimizes_within_nested_scopes() {
        // The feedback-dependent chain stays inside its scope; optimize must recurse.
        let src = "\
            feed 0 as edges : ((int, int), ());\n\
            let e = edges | map(((a, b), ()) -> (a, b));\n\
            s: {\n\
                set x = (::e + x) | map((a, b) -> (b, a)) | filter((a, b) -> (a, b) ne) | distinct;\n\
            }\n\
            output result = s::x;";
        let mut p = lower_tree(parse(src));
        crate::passes::optimize(&mut p);
        let Item::Sub(child) = p.root.items.iter().find(|i| matches!(i, Item::Sub(_))).unwrap() else { unreachable!() };
        let linears: Vec<usize> = ops(child).iter().filter_map(|n| match n { Node::Linear { ops, .. } => Some(ops.len()), _ => None }).collect();
        assert_eq!(linears, vec![3, 1], "the map and filter fuse, with the map that starts `distinct`");
    }

    /// An input's source is its label, whatever order inputs are written in, and its import is
    /// named by its label.
    #[test]
    fn inputs_are_their_labels() {
        for text in [
            "input b : ((int), ()); input a : ((int), ()); feed 1 as z : ((int), ()); output out = a + b + z;",
            "feed 1 as z : ((int), ()); input a : ((int), ()); input b : ((int), ()); output out = b + a + z;",
        ] {
            let p = lower_tree(parse(text));
            let mut labels: Vec<_> = p.root.imports.iter().map(|i| (i.name.as_str(), i.from.clone())).collect();
            labels.sort_by_key(|(name, _)| name.to_string());
            use crate::scope_ir::InputId::{Name, Number};
            assert_eq!(labels, vec![("1", st::Source::Feed(Number(1))), ("a", st::Source::Input(Name("a".into()))), ("b", st::Source::Input(Name("b".into())))]);
        }
    }

    #[test]
    #[should_panic(expected = "expected an input's name, got `:`")]
    fn inputs_have_labels() {
        lower_tree(parse("input : ((int), ()); output out = a;"));
    }

    #[test]
    #[should_panic(expected = "`import` is gone")]
    fn import_is_gone() {
        lower_tree(parse("let a = import \"p::a\" : ((int), ()); output out = a;"));
    }

    #[test]
    fn input_names_do_not_read_as_numbers() {
        for name in ["+1", "1x", "a b", "a=b", "g::a", ""] {
            let text = format!("input {name} as a : ((int), ()); output out = a;");
            assert!(std::panic::catch_unwind(|| parse(&text)).is_err(), "{name:?} is accepted");
        }
        lower_tree(parse("input inputs as a : ((int), ()); input input1 as b : ((int), ()); output out = a + b;"));
        use crate::scope_ir::InputId;
        assert_eq!(InputId::parse("1"), InputId::Number(1));
        for text in ["+1", "1x", "input1"] { assert_eq!(InputId::parse(text), InputId::Name(text.into())); }
    }
}
