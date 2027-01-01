//! Scope-tree IR: a tree of scopes, each owning its IR, with cross-scope flow
//! as explicit import/export edges and feedback variables first-class.
//! `lower::lower_tree` (AST -> tree) builds it; the backends' `render_tree`
//! (tree -> dataflow) walk it.
//!
//! # Why a tree
//!
//! A scope boundary is a real semantic barrier: rewrites must account for its
//! imports, exports, and feedback. An arrangement of an unchanged parent import
//! can be shared through an explicit import of the arranged parent binding.
//! A `Scope` owns its items, and nothing crosses except through an explicit edge.
//!
//! The guiding principle throughout: make explicit anything a consumer would
//! otherwise have to analyze the IR to recover. Feedback variables are a
//! first-class list (the renderer never scans for them), `items` is in
//! dependency order (rendering is a straight walk, no topological pass), and
//! cross-scope references are edges (no reconstruction of who-refers-to-whom).
//!
//! # Two axes of a scope
//!
//! Both regions and loops render as timely regions. Only a loop adds a
//! PointStamp coordinate. Feedback advances the current coordinate, so a
//! region may contain feedback and a loop may have none.
//!
//! # Cross-scope names
//!
//! Names are local to a scope; the front-end's spanning names (`edges`,
//! `scope::field`) are resolved by lowering into local handles plus edges.
//! Identity is the *definition an edge points at*, not string equality: two
//! imports targeting the same definition are the same entity, so facts
//! learned at a definition propagate to every importer along its edges.

use crate::ir::{Lambda, LinearOp, Reducer};

type ItemId = usize; // index into `Scope::items`
type ImportId = usize; // index into `Scope::imports`
type VarId = usize; // index into `Scope::vars`

/// A reference, resolved *within its own scope*. Nothing here can name an item
/// in another scope's interior — cross-scope flow goes through imports/exports.
#[derive(Clone, Debug, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
pub enum Ref {
    /// An earlier `Op` item in this scope.
    Local(ItemId),
    /// A value entered via this scope's imports.
    Import(ImportId),
    /// A feedback variable of this scope.
    Var(VarId),
    /// Export `usize` of a `Sub` item (a child scope) in this scope.
    ChildExport(ItemId, usize),
}

/// A program's input, as a client names it: by its label, a number (`input 0`) or a name
/// (`input edges`). Workers resolve a label against the program installed, so a client's view
/// of the program cannot misdirect a feed, and a number only ever finds the input written with it.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, serde::Serialize, serde::Deserialize)]
pub enum InputId {
    Number(usize),
    Name(String),
}

impl InputId {
    /// Digits are a number, and anything else a name, in the spelling names are kept in.
    pub fn parse(text: &str) -> Self {
        let digits = !text.is_empty() && text.bytes().all(|b| b.is_ascii_digit());
        match text.parse() {
            Ok(number) if digits => InputId::Number(number),
            _ => InputId::Name(crate::names::canonical(text)),
        }
    }

    /// Whether `label` is a number, the label of `input N`.
    pub fn is_number(label: &str) -> bool { matches!(Self::parse(label), InputId::Number(_)) }

    /// The label as a client writes it, and as an input's import is named.
    pub fn label(&self) -> String { match self { InputId::Number(n) => n.to_string(), InputId::Name(name) => name.clone() } }

    /// Whether `text` may name an input: a name as programs keep it, in NFC, so that it never reads
    /// as a number, and not a keyword.
    pub fn is_name(text: &str) -> bool {
        crate::names::whole(text).is_some_and(|name| name == text) && !crate::ir::KEYWORDS.contains(&text)
    }
}

/// As messages quote the label: `0`, or `"edges"`.
impl std::fmt::Display for InputId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self { InputId::Number(n) => write!(f, "{n}"), InputId::Name(name) => write!(f, "{name:?}") }
    }
}

/// A label as a client writes it: digits are a number, and anything else a name.
impl From<&str> for InputId {
    fn from(label: &str) -> Self { InputId::parse(label) }
}

impl From<usize> for InputId {
    fn from(number: usize) -> Self { InputId::Number(number) }
}

/// Where an import's value comes from. Inner scopes import from the parent; the
/// root imports the program's external sources: inputs, and the traces a load binds them to.
#[derive(Clone, Debug, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
pub enum Source {
    /// A reference in the parent scope.
    Parent(Ref),
    /// A private port. Install gives it a writable slot of its own.
    Feed(InputId),
    /// A named external trace, always imported as an arrangement (root only).
    Trace(String),
    /// A declared arrangement awaiting a binding to a published trace.
    Input(InputId),
}

impl Source {
    pub(crate) fn indexed(&self, parent: Option<(&[Item], &[bool])>) -> bool {
        match self {
            Self::Feed(_) => false,
            Self::Input(_) | Self::Trace(_) => true,
            Self::Parent(r) => parent.is_some_and(|(items, imports)| indexed(items, imports, r)),
        }
    }
}

/// The shape of a collection's rows. An operator that reads an index needs a `(key, val)` pair.
pub type RowShape = corgi::Shape;

// Install commands cross workers in bincode's positional format. Keep
// absent shapes and empty labels on the wire so later fields stay aligned.
/// A value brought into a scope — `enter_region` (+ `enter_dynamic` if iterating).
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct Import {
    pub name: String,
    pub from: Source,
    /// Optional external encoding contract; unlike derived intermediate shapes,
    /// this can describe empty lists and sum lanes absent from the input rows.
    #[serde(default)]
    pub shape: Option<RowShape>,
}

/// A value surrendered up — `leave_region` (+ `leave_dynamic` if iterating).
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct Export {
    pub name: String,
    pub value: Ref,
    /// A declared shape, checked against the shape inferred for `value` (see `shapes`).
    #[serde(default)]
    pub shape: Option<RowShape>,
}

/// A feedback variable, identified by its index in `Scope::vars`. Carries its
/// source name (readability, cross-scope name visibility). Its shape may be
/// declared; otherwise `shapes` infers it from what is bound to it.
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct Var {
    pub name: String,
    /// A declared shape, checked against the shape of what is bound to it (see `shapes`).
    #[serde(default)]
    pub shape: Option<RowShape>,
}

/// Closes a feedback loop: `var <- value`.
#[derive(Clone, Debug, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
pub struct Bind {
    pub var: VarId,
    pub value: Ref,
}

/// A pure operator. Sources (`Input`/`Import`) are imports; structure
/// (`Scope`/`Variable`/`Leave`/`Bind`) is the scope itself — neither is a node.
#[derive(Clone, Debug, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
pub enum Node {
    Linear { input: Ref, ops: Vec<LinearOp> },
    Concat(Vec<Ref>),
    /// Build a fresh index from rows. Direct IR constructors must
    /// provide an indexed input to both sides of Join, the second input of
    /// HalfJoin, the input of Reduce, and each root export. Arrange, Reduce
    /// and bound traces guarantee one, including through imports and region exports.
    /// Re-lower old programs that relied on implicit reader builds.
    Arrange(Ref),
    /// `projection` is a lambda over `(key, (left val, right val))` giving `(key', val')`.
    Join { left: Ref, right: Ref, projection: Lambda },
    /// Each update of `stream`, `(key, (val, time))` with `time` a time as data (as `lift` writes
    /// it), meets the rows of `arrangement` at its key whose times are less than the update's own
    /// in the total order on times, or less or equal unless `strict`. Each pair gives
    /// `(key, ((val, arranged val), time ∨ t2))` to `projection`, whose result is the output row.
    /// The output keeps the update's own timestamp, and its
    /// diff is the product of the two. The arrangement's changes produce no output.
    HalfJoin { stream: Ref, arrangement: Ref, strict: bool, projection: Lambda },
    /// `reducer`'s lambda over each key and its values. With `limit = Some(k)` it is handed only
    /// the key's first `k` values of non-zero net, in value order, whatever their sums.
    Reduce { input: Ref, reducer: Reducer, limit: Option<usize> },
    Inspect { input: Ref, label: String },
    /// The registered host operator of this name: see [`crate::operator`].
    Host { input: Ref, operator: String },
}

/// A row reader can flatten an index. An index reader requires an indexed predecessor.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Access { Rows, Index }

// One edge order and policy for read-only walks and in-place remapping.
// The same match borrows the node either immutably or mutably.
macro_rules! inputs {
    ($node:expr) => {{
        use Access::*;
        let (first, second, rest) = match $node {
            Node::Linear { input, .. } | Node::Inspect { input, .. } | Node::Host { input, .. } | Node::Arrange(input) => (Some((input, Rows)), None, None),
            Node::Reduce { input, .. } => (Some((input, Index)), None, None),
            Node::Join { left, right, .. } => (Some((left, Index)), Some((right, Index)), None),
            Node::HalfJoin { stream, arrangement, .. } => (Some((stream, Rows)), Some((arrangement, Index)), None),
            Node::Concat(rs) => (None, None, Some(rs)),
        };
        first.into_iter().chain(second).chain(rest.into_iter().flatten().map(|r| (r, Rows)))
    }};
}

impl Node {
    pub(crate) fn indexed(&self) -> bool {
        match self {
            Self::Arrange(_) | Self::Reduce { .. } => true,
            Self::Join { .. } | Self::HalfJoin { .. } | Self::Linear { .. }
            | Self::Concat(_) | Self::Inspect { .. } | Self::Host { .. } => false,
        }
    }
    pub(crate) fn inputs(&self) -> impl Iterator<Item = (&Ref, Access)> { inputs!(self) }
    pub(crate) fn inputs_mut(&mut self) -> impl Iterator<Item = (&mut Ref, Access)> { inputs!(self) }
    pub(crate) fn refs(&self) -> impl Iterator<Item = &Ref> { self.inputs().map(|(r, _)| r) }
    pub(crate) fn for_each_ref(&mut self, mut f: impl FnMut(&mut Ref)) {
        for (r, _) in self.inputs_mut() { f(r); }
    }
}

/// A region preserves indexes in both directions. Follow just the selected
/// export, resolving a forwarded import in its parent. Loop exits retime rows.
pub(crate) fn indexed<'a>(mut items: &'a [Item], imports: &[bool], mut r: &'a Ref) -> bool {
    // A chain of sibling regions can be arbitrarily long. Keep only the open regions.
    let mut parents = smallvec::SmallVec::<[(&[Item], &Scope); 1]>::new();
    loop {
        match *r {
            Ref::Local(i) => return matches!(items.get(i), Some(Item::Op(n)) if n.indexed()),
            Ref::Var(_) => return false,
            Ref::Import(i) => {
                let Some((parent, child)) = parents.pop() else { return imports.get(i).copied().unwrap_or(false) };
                let Source::Parent(input) = &child.imports[i].from else { return false };
                items = parent;
                r = input;
            }
            Ref::ChildExport(i, e) => {
                let Some(Item::Sub(child)) = items.get(i) else { return false };
                if child.kind == ScopeKind::Loop { return false; }
                parents.push((&items[..i], child));
                items = &child.items;
                r = &child.exports[e].value;
            }
        }
    }
}

impl Scope {
    /// An empty scope. The program root is a region.
    pub fn new(kind: ScopeKind, name: impl Into<String>) -> Self {
        Self {
            kind, name: name.into(), imports: Vec::new(), vars: Vec::new(), items: Vec::new(),
            labels: Vec::new(), names: Vec::new(), binds: Vec::new(), exports: Vec::new(),
        }
    }

    /// Root feedback semantics extend through regions up to the first loop.
    pub(crate) fn root_feedback(&self) -> Option<&Var> {
        self.vars.first().or_else(|| self.items.iter().find_map(|item| match item {
            Item::Sub(child) if child.kind == ScopeKind::Region => child.root_feedback(),
            _ => None,
        }))
    }

    /// A parent edge retains its representation on entry into a child.
    pub(crate) fn import_indexes(&self, parent: Option<(&[Item], &[bool])>) -> Vec<bool> {
        self.imports.iter().map(|i| i.from.indexed(parent)).collect()
    }

    /// Assumes a well-linked tree. No inference or repair of missing Arrange nodes.
    /// Only the root, which has no parent, publishes its exports. Any other scope can export rows.
    pub(crate) fn check_indexes(&self, parent: Option<(&[Item], &[bool])>) -> Result<(), String> {
        let imports = self.import_indexes(parent);
        for (i, item) in self.items.iter().enumerate() {
            match item {
                Item::Sub(child) => child.check_indexes(Some((&self.items[..i], &imports)))
                    .map_err(|e| format!("{}/{e}", self.name))?,
                Item::Op(n) => for (r, access) in n.inputs() {
                    if access == Access::Index && !indexed(&self.items[..i], &imports, r) {
                        return Err(format!("{}/n{i} ({}) requires an arrangement of {r:?}", self.name,
                            self.labels.get(i).map_or("unlabelled", String::as_str)));
                    }
                }
            }
        }
        if parent.is_none() {
            for export in &self.exports {
                if !indexed(&self.items, &imports, &export.value) {
                    return Err(format!("{}: output `{}` requires an arrangement of {:?}", self.name, export.name, export.value));
                }
            }
        }
        Ok(())
    }
}

/// An item in a scope's body: a pure operator or a nested child scope. The
/// `items` vec is in dependency order, so rendering is a straight walk — no
/// topological re-analysis. `Ref::Local`/`ChildExport` index into it.
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub enum Item {
    Op(Node),
    Sub(Scope),
}

/// Structural identity, excluding diagnostic names and labels. Export positions and
/// declared shapes matter; an Inspect's label remains part of its operator.
#[derive(PartialEq, Eq, Hash)]
pub(crate) enum ItemKey<'a> {
    Op(&'a Node),
    Sub {
        kind: ScopeKind,
        imports: Vec<(&'a Source, &'a Option<RowShape>)>,
        vars: Vec<&'a Option<RowShape>>,
        items: Vec<ItemKey<'a>>,
        binds: &'a [Bind],
        exports: Vec<(&'a Ref, &'a Option<RowShape>)>,
    },
}

impl Item {
    pub(crate) fn key(&self) -> ItemKey<'_> {
        match self {
            Item::Op(node) => ItemKey::Op(node),
            Item::Sub(s) => ItemKey::Sub {
                kind: s.kind,
                imports: s.imports.iter().map(|i| (&i.from, &i.shape)).collect(),
                vars: s.vars.iter().map(|v| &v.shape).collect(),
                items: s.items.iter().map(Item::key).collect(),
                binds: &s.binds,
                exports: s.exports.iter().map(|e| (&e.value, &e.shape)).collect(),
            },
        }
    }

    /// References read by this item, in the scope that owns it.
    pub(crate) fn for_each_ref(&mut self, mut f: impl FnMut(&mut Ref)) {
        match self {
            Item::Op(node) => node.for_each_ref(&mut f),
            Item::Sub(child) => for imp in child.imports.iter_mut() {
                if let Source::Parent(r) = &mut imp.from { f(r); }
            },
        }
    }
}

/// The root inherits its time from the host, like a region from its parent.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
pub enum ScopeKind {
    Region,
    Loop,
}

impl ScopeKind {
    pub(crate) fn keyword(self) -> &'static str {
        match self { Self::Region => "region", Self::Loop => "loop" }
    }
}

/// A scope owns its children inline in `items`.
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct Scope {
    pub kind: ScopeKind,
    /// The source name of the `{ .. }` block ("root" for the program root).
    /// Names the timely region at render time and labels the scope in viz.
    pub name: String,
    pub imports: Vec<Import>,
    pub vars: Vec<Var>,
    pub items: Vec<Item>,
    /// For each item, the name of the statement it was lowered from: the `let`, `set`, or
    /// `output` whose expression built it, or a child scope's name. Diagnostics only. Empty
    /// for a scope built without them; a reader uses it only when it has one entry per item.
    #[serde(default)]
    pub labels: Vec<String>,
    /// Source bindings for printing. These are not dataflow uses: fusion may erase a binding.
    #[serde(skip)]
    pub names: Vec<(String, Ref)>,
    pub binds: Vec<Bind>,
    pub exports: Vec<Export>,
}

/// The root scope imports the program's external sources and exports its outputs.
/// Lowering fixes the number of root time coordinates before erasing call signatures.
/// A stored timestamp can omit trailing zeros, so it cannot supply this width.
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct Program {
    pub root: Scope,
    root_width: usize,
}

impl Program {
    /// Build a program with this many root time coordinates.
    pub fn new(root: Scope, root_width: usize) -> Self {
        Self { root, root_width }
    }

    /// The arity of the root time tuple, independent of its stored coordinates.
    pub fn root_width(&self) -> usize { self.root_width }

    /// Check the feedback step even when planning a program without a trace catalog.
    pub(crate) fn check_feedback(&self) -> Result<(), String> {
        // Feedback advances the last coordinate by one. Only a loop introduces a coordinate.
        if self.root_width() == 0 {
            if let Some(var) = self.root.root_feedback() {
                return Err(format!(
                    "feedback variable `{}` has no time coordinate to advance at width 0. Use a loop to introduce a round",
                    var.name
                ));
            }
        }
        Ok(())
    }

    /// Check the root time requirements shared by planning and installation.
    /// A trace can have more coordinates than its current read floor.
    pub fn check_root_width(&self, name: &str, trace_width: impl Fn(&str) -> Option<usize>) -> Result<(), String> {
        let root_width = self.root_width();
        self.check_feedback().map_err(|e| format!("program {name:?}: {e}"))?;
        for imp in &self.root.imports {
            let Source::Trace(key) = &imp.from else { continue };
            if let Some(width) = trace_width(key).filter(|&width| width > root_width) {
                return Err(format!("cannot import trace {key:?} of width {width} into width {root_width}"));
            }
        }
        Ok(())
    }

    /// Bind root inputs to published traces without changing the graph.
    /// Install checks the declared shape against the published trace.
    pub fn bind<'a>(&mut self, bindings: impl IntoIterator<Item = (&'a str, &'a str)>) -> Result<(), String> {
        for (label, trace) in bindings {
            let id = InputId::parse(label);
            let import = self.root.imports.iter_mut()
                .find(|import| matches!(&import.from, Source::Input(i) | Source::Feed(i) if *i == id))
                .ok_or_else(|| format!("binding names no input {label:?}"))?;
            if matches!(import.from, Source::Feed(_)) {
                return Err(format!("cannot bind feed {label:?} to a trace; declare it with `input`"));
            }
            if import.shape.is_none() { return Err(format!("input {label:?} declares no shape")); }
            import.from = Source::Trace(crate::names::canonical(trace));
        }
        Ok(())
    }

    /// Print the tree as indented structural text (readability, not
    /// parseability): imports and vars first, items in order (`Sub`s nest),
    /// then binds and exports.
    pub fn dump(&self) {
        dump_scope(&self.root, 0);
    }

    /// Total operator (`Op`) count across all scopes.
    pub fn op_count(&self) -> usize {
        fn count(s: &Scope) -> usize {
            s.items.iter().map(|i| match i { Item::Op(_) => 1, Item::Sub(c) => count(c) }).sum()
        }
        count(&self.root)
    }
}

impl Scope {
    /// Apply a dependency-preserving item order, including names and child edges.
    pub(crate) fn reorder(&mut self, order: &[usize]) {
        let mut remap = vec![0; order.len()];
        for (new, &old) in order.iter().enumerate() { remap[old] = new; }
        let items = std::mem::take(&mut self.items);
        let mut items: Vec<_> = items.into_iter().map(Some).collect();
        self.items = order.iter().map(|&i| items[i].take().unwrap()).collect();
        if self.labels.len() == order.len() {
            self.labels = order.iter().map(|&i| self.labels[i].clone()).collect();
        }
        self.for_each_ref(|r| if let Ref::Local(i) | Ref::ChildExport(i, _) = r { *i = remap[*i]; });
    }

    /// One import per source edge and declared shape, keeping the first name for provenance.
    /// Visit parents first because redirecting an import can expose duplicates in a child.
    pub(crate) fn intern_imports(&mut self) -> bool {
        let imports = std::mem::take(&mut self.imports);
        let mut remap = Vec::with_capacity(imports.len());
        let mut seen = std::collections::HashMap::new();
        for import in imports {
            let next = self.imports.len();
            let index = *seen.entry((import.from.clone(), import.shape.clone())).or_insert(next);
            if index == next { self.imports.push(import); }
            remap.push(index);
        }
        let changed = remap.len() != self.imports.len();
        if changed { self.for_each_ref(|r| if let Ref::Import(i) = r { *i = remap[*i]; }); }
        changed | self.intern_child_imports()
    }

    /// Repeated references to a parent binding share an edge, even when the root's
    /// separate input declarations happen to bind the same trace.
    pub(crate) fn intern_child_imports(&mut self) -> bool {
        let mut changed = false;
        for item in &mut self.items {
            if let Item::Sub(child) = item { changed |= child.intern_imports(); }
        }
        changed
    }

    /// Apply `f` to every `Ref` in this scope: operator inputs, child-scope
    /// import edges, binds, and exports.
    pub(crate) fn for_each_ref(&mut self, mut f: impl FnMut(&mut Ref)) {
        for item in self.items.iter_mut() { item.for_each_ref(&mut f); }
        for b in self.binds.iter_mut() { f(&mut b.value); }
        for e in self.exports.iter_mut() { f(&mut e.value); }
        for (_, r) in &mut self.names { f(r); }
    }
}

fn fmt_ref(r: &Ref) -> String {
    match r {
        Ref::Local(i) => format!("n{}", i),
        Ref::Import(k) => format!("in{}", k),
        Ref::Var(v) => format!("v{}", v),
        Ref::ChildExport(c, j) => format!("n{}::{}", c, j),
    }
}

fn dump_scope(s: &Scope, indent: usize) {
    let pad = "  ".repeat(indent);
    println!("{}{}: {{", pad, if s.name.is_empty() { "scope" } else { &s.name });
    dump_scope_body(s, indent);
    println!("{}}}", pad);
}

fn dump_scope_inner(s: &Scope, indent: usize) {
    // As `dump_scope`, but the caller began the opening line.
    println!("{}: {{", if s.name.is_empty() { "scope" } else { &s.name });
    dump_scope_body(s, indent);
    println!("{}}}", "  ".repeat(indent));
}

fn dump_scope_body(s: &Scope, indent: usize) {
    let pad2 = "  ".repeat(indent + 1);
    for (k, imp) in s.imports.iter().enumerate() {
        let from = match &imp.from {
            Source::Parent(r) => fmt_ref(r),
            Source::Feed(id) => format!("feed {}", id.label()),
            Source::Input(id) => format!("input {}", id.label()),
            Source::Trace(n) => format!("import {:?}", n),
        };
        println!("{}in{} = {} ({:?});", pad2, k, from, imp.name);
    }
    for (v, var) in s.vars.iter().enumerate() {
        println!("{}var v{} ({:?});", pad2, v, var.name);
    }
    for (i, item) in s.items.iter().enumerate() {
        match item {
            Item::Op(node) => {
                let desc = match node {
                    Node::Linear { input, ops } => {
                        let ops: Vec<&str> = ops.iter().map(|op| match op {
                            LinearOp::Project(_) => "project", LinearOp::Filter(_) => "filter",
                            LinearOp::Negate => "negate",
                            LinearOp::Scale => "scale",
                            LinearOp::FlatMap(_) => "flatmap",
                            LinearOp::Lift => "lift", LinearOp::JoinFunction(_) => "join_function",
                        }).collect();
                        format!("{} | {}", fmt_ref(input), ops.join(" | "))
                    }
                    Node::Concat(refs) => refs.iter().map(fmt_ref).collect::<Vec<_>>().join(" + "),
                    Node::Arrange(r) => format!("{} | arrange", fmt_ref(r)),
                    Node::Join { left, right, .. } => format!("join({}, {})", fmt_ref(left), fmt_ref(right)),
                    Node::HalfJoin { stream, arrangement, strict, .. } => format!("{} | half_join({}, {})", fmt_ref(stream), fmt_ref(arrangement), *strict as u8),
                    Node::Reduce { input, reducer, limit } => format!("{} | {:?} limit={limit:?}", fmt_ref(input), reducer),
                    Node::Inspect { input, label } => format!("{} | inspect(\"{}\")", fmt_ref(input), label),
                    Node::Host { input, operator } => format!("{} | host {operator}", fmt_ref(input)),
                };
                println!("{}n{} = {};", pad2, i, desc);
            }
            Item::Sub(child) => {
                print!("{}n{} = {} ", pad2, i, child.kind.keyword());
                dump_scope_inner(child, indent + 1);
            }
        }
    }
    for b in &s.binds {
        println!("{}bind v{} = {};", pad2, b.var, fmt_ref(&b.value));
    }
    for e in &s.exports {
        println!("{}output {:?} = {};", pad2, e.name, fmt_ref(&e.value));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Express a reach-shaped program by hand: it exercises items (Op + Sub),
    // every `Ref` variant, and both relevant `Source` variants — proving the
    // shape can represent a real scoped, iterative program.
    #[test]
    fn expresses_a_scoped_iterative_program() {
        let noproj = Lambda::new("let _ = input in ((), ())".into(), &corgi::Scope::default());
        let inner = Scope {
            kind: ScopeKind::Loop,
            name: "reach".into(),
            imports: vec![
                Import { name: "edges".into(), from: Source::Parent(Ref::Import(0)), shape: None },
                Import { name: "roots".into(), from: Source::Parent(Ref::Import(1)), shape: None },
            ],
            vars: vec![Var { name: "reach".into(), shape: None }],
            items: vec![
                // proposals = reach JOIN edges  — references Var + Import
                Item::Op(Node::Arrange(Ref::Var(0))),
                Item::Op(Node::Arrange(Ref::Import(0))),
                Item::Op(Node::Join { left: Ref::Local(0), right: Ref::Local(1), projection: noproj.clone() }),
                // body = roots + proposals       — references Import + Local
                Item::Op(Node::Concat(vec![Ref::Import(1), Ref::Local(2)])),
            ],
            labels: vec![],
            names: vec![],
            binds: vec![Bind { var: 0, value: Ref::Local(3) }], // reach <- body
            exports: vec![Export { name: "reach".into(), value: Ref::Var(0), shape: None }],
        };
        let root = Scope {
            imports: vec![
                Import { name: "0".into(), from: Source::Input(0.into()), shape: None },
                Import { name: "1".into(), from: Source::Input(1.into()), shape: None },
            ],
            // item 0 = the reach sub-scope, which exports rows, and item 1 their index, to publish
            items: vec![Item::Sub(inner), Item::Op(Node::Arrange(Ref::ChildExport(0, 0)))],
            exports: vec![Export { name: "result".into(), value: Ref::Local(1), shape: None }],
            ..Scope::new(ScopeKind::Region, "root")
        };
        let prog = Program::new(root, 1);

        assert_eq!(prog.root.items.len(), 2);
        assert!(matches!(prog.root.items[0], Item::Sub(_)));
        let Item::Sub(reach) = &prog.root.items[0] else { unreachable!() };
        assert_eq!(reach.vars.len(), 1);
        assert!(matches!(prog.root.items[1], Item::Op(Node::Arrange(Ref::ChildExport(0, 0)))));
        assert_eq!(prog.root.imports[0].from, Source::Input(0.into()));
        assert!(matches!(reach.binds[0].value, Ref::Local(3)));
        prog.root.check_indexes(None).unwrap();
    }
}
