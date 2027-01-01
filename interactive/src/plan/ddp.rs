//! Whole-program views in the existing DDP language. Renderer choices remain comments.

use std::collections::{BTreeSet, BTreeMap, HashMap};
use std::fmt::Write;

use corgi::Shape;
use crate::ir::{Lambda, LinearOp, Reducer};
use crate::names::identifier;
use crate::scope_ir::{Export, Item, Node, Ref, Scope, Source};
use crate::shapes::{self, ItemShapes, ScopeShapes};
use super::Report;
use crate::parse::{Expr, Stmt, pipe::NamedShape};

mod parsed;

pub(crate) struct Context {
    types: Vec<(String, Vec<(String, Shape)>)>,
    /// The declared structs, which lambda source may name: each field's shape, and the struct
    /// it is declared as, if one.
    structs: Vec<(String, Vec<NamedShape>)>,
    aliases: Vec<NamedShape>,
    scope: corgi::Scope,
    pub(super) parsed: Option<Vec<Stmt>>,
}

impl Context {
    /// Struct and alias names share the namespace of generated enums.
    fn reserved(&self) -> impl Iterator<Item = &str> {
        self.structs.iter().map(|(n, _)| n.as_str()).chain(self.aliases.iter().map(|(n, ..)| n.as_str()))
    }

    pub(super) fn for_program() -> Self {
        let mut context = Self::new("");
        context.parsed = None;
        context
    }

    pub(super) fn new(text: &str) -> Self {
        let (types, scope, structs, aliases) = crate::parse::pipe::print_context(text);
        Self { types, structs, aliases, scope, parsed: Some(crate::parse::pipe::parse(text)) }
    }
}

/// The ordered whole-program views. Parsed syntax precedes the four IR stages.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DdpStage { Parsed, Lowered, Optimized, Projected, AsOf }

impl DdpStage {
    pub const ALL: [Self; 5] = [Self::Parsed, Self::Lowered, Self::Optimized, Self::Projected, Self::AsOf];

    pub fn name(self) -> &'static str {
        match self {
            Self::Parsed => "parsed", Self::Lowered => "lowered", Self::Optimized => "optimized",
            Self::Projected => "projected", Self::AsOf => "as-of",
        }
    }

    pub(super) fn ir_index(self) -> Option<usize> {
        match self {
            Self::Parsed => None, Self::Lowered => Some(0), Self::Optimized => Some(1),
            Self::Projected => Some(2), Self::AsOf => Some(3),
        }
    }
}

/// Counts are scalar slots in one emitted view. Source requires exact compiled-graph equality.
#[derive(Debug, Default, Clone, Copy)]
pub struct LambdaCounts {
    pub source: usize,
    pub graph: usize,
    /// Graph spellings that recompile to a different graph. No sampling is used here.
    pub graph_changed: usize,
}

pub struct Emitted {
    pub text: String,
    pub lambdas: LambdaCounts,
}

impl Report {
    /// Write the final stage as DDP. Refuses incomplete plans and unavailable scalar spellings.
    /// Installation-time choices are comments; this is not an executable-plan serialization.
    pub fn emit_ddp(&self) -> Result<Emitted, String> {
        self.emit_ddp_at(DdpStage::AsOf)
    }

    /// Emit all five whole programs, in preparation order.
    pub fn emit_ddp_stages(&self) -> Result<Vec<(DdpStage, Emitted)>, String> {
        DdpStage::ALL.into_iter().map(|stage| Ok((stage, self.emit_ddp_at(stage)?))).collect()
    }

    /// Emit one whole program. The parsed view walks the AST; the others walk the actual IR.
    pub fn emit_ddp_at(&self, view: DdpStage) -> Result<Emitted, String> {
        let mut printer = Printer { params: None, as_of: &self.as_of, context: &self.context, types: self.context.types.clone(), counts: LambdaCounts::default() };
        let mut body = String::new();
        if let Some(index) = view.ir_index() {
            let stage = self.stages.get(index).ok_or("missing preparation stage")?;
            if !self.unresolved.is_empty() || !stage.problems.is_empty() {
                return Err(format!("incomplete plan: unresolved imports {:?}; problems {:?}", self.unresolved, stage.problems));
            }
            printer.scope(&stage.program.root, &stage.shapes, None, 0, crate::level::Level::root(stage.program.root_width()), &mut body)?;
        } else {
            printer.statements(self.context.parsed.as_deref().ok_or("parsed syntax unavailable for a program supplied as IR")?, 0, &mut body)?;
        }
        // Lambda source kept as written may name structs and aliases, so the program declares them all.
        let mut declarations = String::new();
        for (name, fields) in &self.context.structs {
            let fields = fields.iter().map(|(f, s, named)| Ok(format!("{f}: {}", match named { Some(n) => n.clone(), None => printer.shape(s)? })));
            writeln!(declarations, "struct {name} = {{ {} }};", fields.collect::<Result<Vec<_>, String>>()?.join(", ")).unwrap();
        }
        for (name, shape, target) in &self.context.aliases {
            let body = match target { Some(n) => n.clone(), None => printer.shape(shape)? };
            writeln!(declarations, "type {name} = {body};").unwrap();
        }
        let mut text = String::new();
        for i in 0..printer.types.len() { printer.declare_type(i, &mut text)?; }
        text.push_str(&declarations);
        text.push_str(&body);
        Ok(Emitted { text, lambdas: printer.counts })
    }
}

struct Printer<'a> {
    params: Option<Vec<String>>,
    as_of: &'a [u64],
    context: &'a Context,
    types: Vec<(String, Vec<(String, Shape)>)>,
    counts: LambdaCounts,
}

fn fresh(base: &str, used: &mut BTreeSet<String>, next: &mut BTreeMap<String, usize>) -> String {
    let base = identifier(base);
    let mut name = base.clone();
    let n = next.entry(base.clone()).or_insert(2);
    while !used.insert(name.clone()) { name = format!("{base}{n}"); *n += 1; }
    name
}

/// Lowering names an export by its path when it only passes on a child's export. Readers spell
/// that path, so the scope needs no binding for it.
fn passes_on(export: &Export) -> Option<(usize, usize)> {
    match export.value {
        Ref::ChildExport(i, e) if export.name.contains("::") => Some((i, e)),
        _ => None,
    }
}

/// Each export of a child scope, as the scope that holds the child writes it. The path starts at
/// the child: one from the root could descend into a scope that encloses the reader.
fn export_paths(child: &Scope) -> Vec<String> {
    let mut nested = BTreeMap::new();
    child.exports.iter().zip(export_names(child)).map(|(export, name)| {
        let name = match passes_on(export) {
            Some((i, e)) => nested.entry(i).or_insert_with(|| {
                let Item::Sub(inner) = &child.items[i] else { panic!("a child export reads a scope") };
                export_paths(inner)
            })[e].clone(),
            None => name,
        };
        format!("{}::{name}", child.name)
    }).collect()
}

// IR producers can use export names that are not identifiers. Nested exports
// need local DDP bindings; a root export needs its own name, or the plan is not printed.
fn export_names(scope: &Scope) -> Vec<String> {
    let mut used: BTreeSet<_> = scope.names.iter().map(|(name, _)| name.clone())
        .chain(scope.vars.iter().map(|v| v.name.clone()))
        .chain(scope.imports.iter().map(|i| i.name.clone()))
        .chain(scope.items.iter().filter_map(|i| if let Item::Sub(s) = i { Some(s.name.clone()) } else { None }))
        .chain(scope.exports.iter().filter(|e| identifier(&e.name) == e.name).map(|e| e.name.clone()))
        .collect();
    let mut next = BTreeMap::new();
    scope.exports.iter().map(|e| {
        if passes_on(e).is_some() || identifier(&e.name) == e.name { e.name.clone() }
        else { fresh(&e.name, &mut used, &mut next) }
    }).collect()
}

struct Names {
    items: Vec<String>,
    imports: Vec<String>,
    vars: Vec<String>,
    exports: Vec<Vec<String>>,
    aliases: HashMap<Ref, String>,
    root: bool,
}

impl Names {
    fn new(scope: &Scope, parent: Option<(&Scope, &Names)>) -> Self {
        let mut used: BTreeSet<_> = scope.names.iter().map(|(n, _)| n.clone())
            .chain(scope.vars.iter().map(|v| v.name.clone()))
            .chain(scope.items.iter().filter_map(|i| if let Item::Sub(s) = i { Some(s.name.clone()) } else { None }))
            .chain(scope.imports.iter().filter(|i| parent.is_some() && !i.name.contains("::")).map(|i| identifier(&i.name))).collect();
        used.extend(export_names(scope));
        let mut next = BTreeMap::new();
        let mut aliases = HashMap::new();
        // An output's name is its own, so an input that it publishes needs another.
        let outputs: BTreeSet<_> = scope.exports.iter().filter(|_| parent.is_none()).map(|e| &e.name).collect();
        for (name, r) in scope.names.iter().filter(|(n, r)| !matches!(r, Ref::Import(_)) || !outputs.contains(n)) { aliases.entry(r.clone()).or_insert_with(|| name.clone()); }
        let authored = |r: &Ref| aliases.get(r).cloned();
        let imports: Vec<String> = scope.imports.iter().enumerate().map(|(i, import)| match &import.from {
            Source::Parent(r) => {
                let (scope, names) = parent.expect("nested scope has a parent");
                let name = names.of(r);
                // An enclosing scope is an anchor, not a path to descend through.
                // Only a forwarded import already names the common ancestor.
                if names.root { format!("::{name}") }
                else if matches!(r, Ref::Import(_)) { name }
                else { format!("{}::{name}", scope.name) }
            }
            _ => authored(&Ref::Import(i)).unwrap_or_else(|| fresh(&import.name, &mut used, &mut next)),
        }).collect();
        let items = scope.items.iter().enumerate().map(|(i, item)| {
            if let Item::Sub(child) = item { return child.name.clone(); }
            if let Some(name) = authored(&Ref::Local(i)) { return name; }
            if let Item::Op(Node::Arrange(input)) = item {
                let base = authored(input).or_else(|| match input {
                    Ref::Import(k) => imports[*k].rsplit("::").next().map(str::to_string),
                    Ref::Var(k) => Some(scope.vars[*k].name.clone()),
                    _ => None,
                });
                if let Some(base) = base { return fresh(&format!("{base}_idx"), &mut used, &mut next); }
            }
            let role = match item {
                Item::Op(Node::Arrange(_)) => "idx",
                Item::Op(Node::Linear { ops, .. }) => match ops.as_slice() {
                    [LinearOp::Project(_)] => "map", [LinearOp::Filter(_)] => "filter", [LinearOp::Negate] => "neg", _ => "rows",
                },
                Item::Op(Node::Join { .. } | Node::HalfJoin { .. }) => "join",
                Item::Op(Node::Reduce { .. }) => "reduce",
                Item::Op(Node::Concat(_)) => "rows",
                Item::Op(Node::Inspect { .. }) => "inspect",
                Item::Op(Node::Host { operator, .. }) => operator,
                Item::Sub(_) => unreachable!(),
            };
            fresh(&format!("{}_{role}", scope.labels.get(i).map(String::as_str).unwrap_or("item")), &mut used, &mut next)
        }).collect();
        let exports = scope.items.iter().map(|item| match item {
            Item::Sub(child) => export_paths(child),
            _ => Vec::new(),
        }).collect();
        Self { items, imports, vars: scope.vars.iter().map(|v| v.name.clone()).collect(), exports, aliases, root: parent.is_none() }
    }

    fn of(&self, r: &Ref) -> String {
        if matches!(r, Ref::ChildExport(_, _)) {
            if let Some(name) = self.aliases.get(r) { return name.clone(); }
        }
        self.raw(r)
    }

    fn raw(&self, r: &Ref) -> String {
        match r {
            Ref::Local(i) => self.items[*i].clone(), Ref::Import(i) => self.imports[*i].clone(),
            Ref::Var(i) => self.vars[*i].clone(), Ref::ChildExport(i, e) => self.exports[*i][*e].clone(),
        }
    }
}

/// Only an unnamed result read once along the same statement's pipeline can be inlined.
/// Count aliases, exports and child imports too, as each needs a name to refer to.
fn readers(scope: &Scope) -> (Vec<bool>, Vec<bool>) {
    let labels = if scope.labels.len() == scope.items.len() { &scope.labels[..] } else { &[] };
    let mut imports = vec![false; scope.imports.len()];
    let mut seen = vec![false; scope.items.len()];
    let mut inline = vec![false; scope.items.len()];
    let mut mark = |r: &Ref, statement: Option<&String>| match r {
        Ref::Import(i) => imports[*i] = true,
        Ref::Local(i) => {
            inline[*i] = !seen[*i] && statement.is_some_and(|label| labels.get(*i) == Some(label));
            seen[*i] = true;
        }
        _ => {}
    };
    for (_, r) in &scope.names { mark(r, None); }
    for bind in &scope.binds { mark(&bind.value, Some(&scope.vars[bind.var].name)); }
    for export in &scope.exports { mark(&export.value, None); }
    for (i, item) in scope.items.iter().enumerate() {
        match item {
            Item::Op(node) => {
                let mut inputs = node.refs();
                // Continue only from the preceding item. Moving a left input past
                // the right one can reverse the two index builds of a self-join.
                if !matches!(node, Node::Concat(_)) {
                    if let Some(left) = inputs.next() {
                        let adjacent = matches!(left, Ref::Local(j) if *j + 1 == i);
                        mark(left, labels.get(i).filter(|_| adjacent));
                    }
                }
                for r in inputs { mark(r, None); }
            }
            Item::Sub(child) => for import in &child.imports {
                if let Source::Parent(r) = &import.from { mark(r, None); }
            },
        }
    }
    // Lowering puts set bodies after all the definitions. Only the trailing
    // pipelines can stay in set statements without crossing another definition.
    let tail = inline.iter().rposition(|&step| !step).map_or(0, |i| i + 1);
    for bind in &scope.binds {
        if let Ref::Local(i) = bind.value {
            if i < tail { inline[i] = false; }
        }
    }
    (inline, imports)
}

/// Parent edges can remain unread when dead-code is off. DDP normally recreates
/// these edges from readers, so spell an unused edge as an alias to retain it.
fn unread_imports(scope: &Scope, names: &Names, read: &[bool]) -> Vec<(String, Ref)> {
    if names.root { return Vec::new(); }
    if read.iter().all(|&read| read) { return Vec::new(); }
    let mut used = scope.names.iter().map(|(name, _)| name.clone())
        .chain(names.items.iter().cloned()).chain(names.vars.iter().cloned())
        .chain(export_names(scope)).collect();
    let mut next = BTreeMap::new();
    read.iter().enumerate().filter(|(_, read)| !**read).map(|(i, _)| {
        (fresh("unused_import", &mut used, &mut next), Ref::Import(i))
    }).collect()
}

impl Printer<'_> {
    /// Declare type `i`, after any sum types first named while spelling it, so a second
    /// print of the emitted program declares them in the same order.
    fn declare_type(&mut self, i: usize, text: &mut String) -> Result<(), String> {
        let named = self.types.len();
        let (name, variants) = self.types[i].clone();
        let variants = variants.iter().map(|(v, s)| Ok(if *s == Shape::Unit { v.clone() } else { format!("{v} {}", self.shape(s)?) })).collect::<Result<Vec<_>, String>>()?;
        for j in named..self.types.len() { self.declare_type(j, text)?; }
        writeln!(text, "enum {name} = {};", variants.join(" | ")).unwrap();
        Ok(())
    }

    fn shape(&mut self, shape: &Shape) -> Result<String, String> {
        Ok(match shape {
            Shape::Opaque(i) => self.params.as_ref().and_then(|p| p.get(*i)).cloned()
                .ok_or_else(|| format!("cannot emit an unresolved type parameter {shape}"))?,
            Shape::Sum(parts) if !shape.is_concrete() => match parts.as_slice() {
                [a,b] => format!("Result({}, {})", self.shape(a)?, self.shape(b)?),
                _ => return Err("unknown parameterized sum".into()),
            },
            Shape::Unit => "()".into(), Shape::Int => "int".into(), Shape::Float => "float".into(),
            Shape::Prod(fields) => format!("({})", fields.iter().map(|s| self.shape(s)).collect::<Result<Vec<_>, _>>()?.join(", ")),
            Shape::List(s) => format!("List({})", self.shape(s)?),
            Shape::Sum(lanes) => {
                if let Some((name, _)) = self.types.iter().find(|(_, v)| v.iter().map(|(_, s)| s).eq(lanes)) { return Ok(name.clone()); }
                let mut n = self.types.len();
                while self.types.iter().map(|(name, _)| name.as_str()).chain(self.context.reserved()).any(|name| name == format!("Sum{n}")) { n += 1; }
                let name = format!("Sum{n}");
                self.types.push((name.clone(), lanes.iter().enumerate().map(|(i, s)| (format!("V{i}"), s.clone())).collect()));
                name
            }
        })
    }

    fn lambda(&mut self, lambda: &Lambda, input: Option<Shape>) -> Result<String, String> {
        let input = input.ok_or("lambda input shape is unknown")?;
        let graph = lambda.graph()?;
        let compiled = corgi::compile(graph.as_ref().clone(), &input)?;
        let src = qualify(&lambda.src, &self.context.types);
        if let Some(parsed) = corgi::parse_ml_in(&src, &self.context.scope).ok() {
            if corgi::compile(parsed, &input).is_ok_and(|parsed| parsed.graph() == compiled.graph()) {
                self.counts.source += 1;
                return Ok(slot_text(&src));
            }
        }
        let reserved: Vec<_> = self.context.reserved().collect();
        let printed = crate::lambda::print::print_named(lambda, Some(&input), false, &self.context.types, &reserved);
        if printed.fallback { return Err(printed.text); }
        self.counts.graph += 1;
        let (pat, body) = printed.text.split_once(" -> ").ok_or("graph printer did not produce a slot")?;
        let parsed = corgi::parse_ml_in(&format!("let {pat} = input in {body}"), &self.context.scope)?;
        if corgi::compile(parsed, &input)?.graph() != compiled.graph() { self.counts.graph_changed += 1; }
        Ok(printed.text)
    }

    fn scope(&mut self, scope: &Scope, shapes: &ScopeShapes, parent: Option<(&Scope, &Names)>, depth: usize, level: crate::level::Level, out: &mut String) -> Result<(), String> {
        // A printed name must be of one thing, or the text would not parse, or would read the other.
        let clash = |name: &str| Err(format!("`{name}` names two things in scope `{}`", scope.name));
        let children: BTreeSet<_> = scope.items.iter().filter_map(|i| if let Item::Sub(s) = i { Some(&s.name) } else { None }).collect();
        let vars: Vec<_> = scope.vars.iter().enumerate().map(|(i, v)| (&v.name, Ref::Var(i))).collect();
        let mut bound = BTreeMap::new();
        for (name, r) in scope.names.iter().map(|(n, r)| (n, r)).chain(vars.iter().map(|(n, r)| (*n, r))).chain(scope.exports.iter().filter(|e| passes_on(e).is_none()).map(|e| (&e.name, &e.value))) {
            if children.contains(name) || *bound.entry(name).or_insert(r) != r { return clash(name); }
        }
        // An output defines its name, so it cannot have the name even of the variable it publishes.
        if let Some(e) = scope.exports.iter().find(|e| parent.is_none() && matches!(e.value, Ref::Var(i) if scope.vars[i].name == e.name)) { return clash(&e.name); }
        let names = Names::new(scope, parent);
        let indent = "    ".repeat(depth);
        if scope.kind == crate::scope_ir::ScopeKind::Loop {
            writeln!(out, "{indent}-- Loop depth {}. The new coordinate starts at zero.", level.depth).unwrap();
        } else if depth == 0 && level.width() == 1 {
            writeln!(out, "-- Time lanes: epoch.").unwrap();
        } else if depth == 0 {
            writeln!(out, "-- Root time width: {}.", level.width()).unwrap();
        }
        if depth == 0 && scope.imports.iter().any(|i| matches!(i.from, Source::Trace(_))) {
            writeln!(out, "-- Imported histories advance to G = {:?}.", self.as_of).unwrap();
        }
        let mut defined = BTreeSet::new();
        for (i, imp) in scope.imports.iter().enumerate() {
            let name = &names.imports[i];
            match &imp.from {
                Source::Feed(_) | Source::Input(_) | Source::Trace(_) => {
                    // An input is written by its label; a bound input's binding belongs to the load.
                    let shape = imp.shape.clone().or_else(|| shapes.imports[i].as_ref().map(|s| s.row.clone())).ok_or("source shape unknown")?;
                    let index = if imp.from.indexed(None) { " -- Reuse the bound trace's index." } else { "" };
                    let keyword = if matches!(imp.from, Source::Feed(_)) { "feed" } else { "input" };
                    writeln!(out, "{indent}{} : {};{index}", input(keyword, &imp.name, name)?, self.shape(&shape)?).unwrap();
                    defined.insert(name.clone());
                }
                Source::Parent(_) => {},
            }
        }
        for var in &scope.vars {
            let shape = var.shape.as_ref().map(|s| self.shape(s).map(|s| format!(" : {s}"))).transpose()?.unwrap_or_default();
            writeln!(out, "{indent}var {}{shape};", var.name).unwrap();
            defined.insert(var.name.clone());
        }
        let local_exports = export_names(scope);
        // Schedule aliases at their defining item, preserving authored-then-export order.
        let mut aliases_at = vec![Vec::new(); scope.items.len() + 1];
        let exports = scope.exports.iter().zip(&local_exports)
            .filter(|(export, _)| !names.root && passes_on(export).is_none())
            .map(|(export, name)| (name, &export.value));
        let (inline, read) = readers(scope);
        let unread = unread_imports(scope, &names, &read);
        // An output that names an item is printed as that item's definition.
        let mut heads: Vec<Option<String>> = vec![None; scope.items.len()];
        let mut outputs = BTreeMap::new();
        for export in scope.exports.iter().filter(|_| names.root) {
            if !crate::scope_ir::InputId::is_name(&export.name) { return Err(format!("output {:?} is not a DDP identifier", export.name)); }
            let shape = export.shape.as_ref().map(|s| self.shape(s).map(|s| format!(" : {s}"))).transpose()?.unwrap_or_default();
            let head = format!("output {}{shape}", export.name);
            match &export.value {
                Ref::Local(i) if names.items[*i] == export.name => heads[*i] = Some(head),
                value => { outputs.insert(&export.name, format!("{head} = {};", names.raw(value))); }
            }
        }
        for (name, r) in scope.names.iter().map(|(n, r)| (n, r)).filter(|(n, _)| !outputs.contains_key(n)).chain(exports).chain(unread.iter().map(|(n, r)| (n, r))) {
            let at = match r { Ref::Local(i) | Ref::ChildExport(i, _) => i + 1, _ => 0 };
            aliases_at[at].push((name, r));
        }
        // Move each prefix into its sole reader so a long pipeline needs no repeated copying.
        let start = |r: &Ref, prefixes: &mut [Option<String>]| match r {
            Ref::Local(i) if inline[*i] => prefixes[*i].take().unwrap(),
            _ => names.of(r),
        };
        let mut prefixes = vec![None; scope.items.len()];
        aliases(&aliases_at[0], &names, &mut defined, &indent, out);
        for (i, item) in scope.items.iter().enumerate() {
            match item {
                Item::Sub(child) => {
                    let ItemShapes::Sub(child_shapes) = &shapes.items[i] else { unreachable!() };
                    writeln!(out, "{indent}let {} = {} {{", child.name, child.kind.keyword()).unwrap();
                    self.scope(child, child_shapes, Some((scope, &names)), depth + 1, level.enter(child.kind), out)?;
                    writeln!(out, "{indent}}};").unwrap();
                }
                Item::Op(node) => {
                    let expr = self.node(node, |r| start(r, &mut prefixes), &names, shapes, level)?;
                    if inline[i] {
                        prefixes[i] = Some(expr);
                    } else {
                        let name = names.items[i].clone();
                        let head = heads[i].take().unwrap_or_else(|| format!("let {name}"));
                        writeln!(out, "{indent}{head} = {expr};").unwrap();
                        defined.insert(name);
                    }
                }
            }
            aliases(&aliases_at[i + 1], &names, &mut defined, &indent, out);
        }
        for bind in &scope.binds {
            writeln!(out, "{indent}set {} = {};", names.vars[bind.var], start(&bind.value, &mut prefixes)).unwrap();
        }
        for (export, local) in scope.exports.iter().zip(local_exports) {
            let value = names.of(&export.value);
            if depth == 0 {
                if let Some(output) = outputs.get(&export.name) { writeln!(out, "{indent}{output}").unwrap(); }
            } else if passes_on(export).is_none() && !defined.contains(&local) {
                writeln!(out, "{indent}let {local} = {value};").unwrap();
                defined.insert(local);
            }
        }
        Ok(())
    }

    fn node(&mut self, node: &Node, start: impl FnOnce(&Ref) -> String, names: &Names, shapes: &ScopeShapes, level: crate::level::Level) -> Result<String, String> {
        Ok(match node {
            Node::Linear { input, ops } => {
                let mut row = shapes.of(input).map(|s| s.row);
                let mut expr = start(input);
                for op in ops {
                    let shape = row.clone();
                    let (word, lambda) = match op {
                        LinearOp::Project(l) => ("map", Some(l)), LinearOp::Filter(l) => ("filter", Some(l)),
                        LinearOp::FlatMap(l) => ("flatmap", Some(l)),
                        LinearOp::JoinFunction(l) => ("join_function", Some(l)), LinearOp::Negate => ("negate", None),
                        LinearOp::Scale => ("scale", None), LinearOp::Lift => ("lift", None),
                    };
                    expr += &format!(" | {word}");
                    if let Some(l) = lambda { expr += &format!("({})", self.lambda(l, shape)?); }
                    row = row.and_then(|row| shapes::linear_shapes(std::slice::from_ref(op), row, level).ok()?.pop());
                }
                expr
            }
            Node::Concat(refs) => refs.iter().map(|r| names.of(r)).collect::<Vec<_>>().join(" + "),
            Node::Arrange(r) => start(r) + " | arrange",
            Node::Join { left, right, projection } if projection.returns_input() => start(left) + &format!(" | join({})", names.of(right)),
            Node::Join { left, right, projection } => {
                let input = shapes.of(left).zip(shapes.of(right)).and_then(|(l, r)| l.join_row(&r).ok());
                start(left) + &format!(" | join({}, {})", names.of(right), self.lambda(projection, input)?)
            }
            Node::HalfJoin { stream, arrangement, strict, projection } if projection.returns_input() => start(stream) + &format!(" | half_join({}, {})", names.of(arrangement), u8::from(*strict)),
            Node::HalfJoin { stream, arrangement, strict, projection } => {
                let input = shapes.of(stream).zip(shapes.of(arrangement)).and_then(|(s, a)| s.half_join_row(&a).ok());
                start(stream) + &format!(" | half_join({}, {}, {})", names.of(arrangement), u8::from(*strict), self.lambda(projection, input)?)
            }
            Node::Reduce { input, reducer, limit } => {
                let word = match reducer {
                    Reducer::Expr(l) => {
                        let input = shapes.of(input).and_then(|s| s.reduce_row().ok());
                        format!("reduce({}{})", limit_text(*limit), self.lambda(l, input)?)
                    }
                };
                start(input) + " | " + &word
            }
            Node::Inspect { input, label } => {
                start(input) + &format!(" | inspect({})", quoted(label)?)
            }
            Node::Host { input, operator } => start(input) + &format!(" | host {operator}"),
        })
    }
}

fn aliases(aliases: &[(&String, &Ref)], names: &Names, defined: &mut BTreeSet<String>, indent: &str, out: &mut String) {
    for &(name, r) in aliases {
        if defined.insert(name.clone()) { writeln!(out, "{indent}let {name} = {};", names.raw(r)).unwrap(); }
    }
}

/// A reduce's limit as DDP writes it, before its lambda: `limit 1, `.
pub(crate) fn limit_text(limit: Option<usize>) -> String {
    limit.map_or(String::new(), |k| format!("limit {k}, "))
}

/// Print a `feed` or `input`, leaving out a name that is the label.
fn input(word: &str, label: &str, name: &str) -> Result<String, String> {
    use crate::scope_ir::InputId;
    if !InputId::is_number(label) && !InputId::is_name(label) { return Err(format!("source {label:?} has no input label")); }
    Ok(if label == name { format!("{word} {label}") } else { format!("{word} {label} as {name}") })
}

fn quoted(text: &str) -> Result<String, String> {
    if text.contains('"') { return Err("DDP text cannot contain a quote".into()); }
    Ok(format!("\"{text}\""))
}

fn slot_text(src: &str) -> String {
    if let Some((pat, body)) = src.strip_prefix("let ").and_then(|s| s.split_once(" = input in ")) {
        format!("{pat} -> {body}")
    } else { format!("input -> {src}") }
}

/// Qualify unique declared variants, without touching strings, comments, or local enum names.
fn qualify(src: &str, types: &[(String, Vec<(String, Shape)>)]) -> String {
    let mut out = String::new();
    let mut chars = src.char_indices().peekable();
    let mut inject = false;
    while let Some((start, c)) = chars.next() {
        if c == '"' || c == '#' {
            out.push(c);
            while let Some((_, next)) = chars.next() {
                out.push(next);
                if c == '"' && next == '\\' { if let Some((_, escaped)) = chars.next() { out.push(escaped); } }
                else if (c == '"' && next == '"') || (c == '#' && next == '\n') { break; }
            }
        } else if let Some((mut word, mut rest)) = corgi::ident(&src[start..]) {
            // A variant already written with its enum is one word, `Foo::Bar`.
            while let Some((name, after)) = rest.strip_prefix("::").and_then(corgi::ident) {
                word = format!("{word}::{name}").into();
                rest = after;
            }
            while chars.next_if(|&(i, _)| i < src.len() - rest.len()).is_some() {}
            let matches: Vec<_> = types.iter().filter(|(_, vs)| vs.iter().any(|(v, _)| *v == word)).collect();
            if inject && matches.len() == 1 && !src.contains("enum ") { write!(out, "{}::{word}", matches[0].0).unwrap(); }
            else { out.push_str(&word); }
            inject = word == "inject";
        } else { out.push(c); if !c.is_whitespace() { inject = false; } }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn plan(text: &str) -> Report { super::super::report(text, &|_| None, &crate::passes::Config::all()).unwrap() }

    fn roundtrip(text: &str) -> String {
        let before = plan(text);
        let output = before.emit_ddp().unwrap().text;
        let after = lowered(&output);
        assert!(before.compare_final(&after).is_empty(), "{:?}\n{output}", before.compare_final(&after));
        assert_eq!(output, after.emit_ddp_at(DdpStage::Lowered).unwrap().text);
        output
    }

    #[test]
    fn names_in_any_script_round_trip() {
        let before = plan(r#"
            enum État = Payée int | Ouverte;
            struct 注文 = { 数量: int, 単価: int };
            feed ventes as v : (int, 注文);
            func 集計 { input 行 : (int, int); output 合計 = 行 | scale | count; }
            let état = v | map((k, o : 注文) -> (k, o.数量 inject Payée));
            let s = call 集計 { 行 = v | map((k, 注文 { 数量, 単価 }) -> (k, (数量, 単価) mul)) };
            let β = loop { var α : (int, int); set α = α + ::s::合計 | distinct; };
            output été = β::α;
            output вид = état;
        "#);
        let output = before.emit_ddp().unwrap().text;
        assert_eq!(lowered(&output).exports, before.exports);
        for name in ["feed ventes", "output été", "output вид", "État::Payée"] { assert!(output.contains(name), "{name}: {output}"); }
        // the names it makes up keep the letters of those they come from
        assert!(!output.contains("__"), "{output}");
    }

    #[test]
    fn binding_a_trace_supplies_its_index() {
        let text = r#"
            input x : (int, int);
            output relay = x;
            output min = x | min;
        "#;
        let report = super::super::report_bound(text, &[("x", "p::x")],
            &|_| Some(corgi::Shape::Prod(vec![corgi::Shape::Int, corgi::Shape::Int])), &crate::passes::Config::all()).unwrap();
        let stage = report.stages.last().unwrap().print();
        assert!(stage.contains("as index: reuse arrangement"), "{stage}");
        let ddp = report.emit_ddp().unwrap().text;
        assert!(ddp.contains("output relay = x;"), "{ddp}");
        assert!(ddp.contains("Reuse the bound trace's index."), "{ddp}");
        assert!(!ddp.contains("| arrange"), "{ddp}");
    }

    #[test]
    fn a_loop_reuses_its_parent_index_without_optimization() {
        let before = plan(r#"
            feed edges : (int, int);
            feed seed : (int, ());
            let index = edges | arrange;
            s: {
                var seen : (int, ());
                let step = seen | join(::index, (_, ((), dst)) -> (dst, ()));
                set seen = ::seed + step | distinct;
            }
            output seen = s::seen;
        "#);
        // Reapplying the optimizer would hide an extra Arrange added by lowering.
        let text = before.emit_ddp().unwrap().text;
        let after = super::super::report(&text, &|_| None, &crate::passes::Config::none()).unwrap();
        assert!(before.compare_final(&after).is_empty(), "{text}");
        assert_eq!(after.emit_ddp_at(DdpStage::Lowered).unwrap().text, text);
    }

    // Compare the lowered graphs directly to catch duplicate scope crossings.
    fn lowered(text: &str) -> Report {
        let program = crate::lower::lower_tree(crate::parse::pipe::parse(text));
        let valid = crate::validate::validate(&program, &|_| None).unwrap();
        let exports = valid.outputs().map(|(name, shape)| (name.to_owned(), shape)).collect();
        Report {
            stages: vec![super::super::stage("as lowered", program, &|_| None)],
            unresolved: Vec::new(), exports, context: Context::new(text), as_of: vec![0],
        }
    }

    #[test]
    fn same_graph_preserves_different_definition_boundaries() {
        let inline = "output out = merged | map(((a, _), ()) -> (a, ())) | arrange;";
        let named = "let selected = merged | map(((a, _), ()) -> (a, ()));\noutput out = selected | arrange;";
        let program = |body| lowered(&format!("feed merged : ((int, int), ());\n{body}"));
        assert!(program(inline).compare_final(&program(named)).is_empty());
        for body in [inline, named] {
            let before = program(body);
            let printed = before.emit_ddp_at(DdpStage::Lowered).unwrap().text;
            assert!(printed.ends_with(&format!("\n{body}\n")), "{printed}");
            let after = lowered(&printed);
            assert!(before.compare_final(&after).is_empty(), "{printed}");
            assert_eq!(printed, after.emit_ddp_at(DdpStage::Lowered).unwrap().text);
        }
    }

    #[test]
    fn self_join_keeps_both_indexes_in_order_without_optimization() {
        let before = lowered("feed x : (int, int); output out = x | join(x);");
        let text = before.emit_ddp_at(DdpStage::Lowered).unwrap().text;
        assert_eq!(text.matches("| arrange").count(), 3, "{text}");
        assert!(before.compare_final(&lowered(&text)).is_empty(), "{text}");
    }

    #[test]
    fn set_pipeline_stays_before_the_next_sets_index_builds() {
        let before = lowered("feed x : (int, int);
            var a : (int, int);
            var b : (int, (int, int));
            set a = x | min;
            set b = x | join(x);
            output out = a;
            output out2 = b;");
        let text = before.emit_ddp_at(DdpStage::Lowered).unwrap().text;
        assert!(before.compare_final(&lowered(&text)).is_empty(), "{text}");
    }

    #[test]
    fn shared_anonymous_prefix_gets_one_binding() {
        let before = plan("feed x : (int, int); output out = x | join(x);");
        let text = before.emit_ddp().unwrap().text;
        assert_eq!(text.matches("| arrange").count(), 2, "{text}"); // the shared input and the output
        assert!(text.contains("let x_idx = x | arrange;"), "{text}");
        assert!(text.contains("output out = x_idx | join(x_idx) | arrange;"), "{text}");
        assert!(before.compare_final(&lowered(&text)).is_empty(), "{text}");
    }

    #[test]
    fn renaming_and_reordering_preserve_both_computations() {
        let before = lowered(r#"feed i : (int, int); feed j : (int, int);
            p: { let x = ::i | negate; let y = ::j | min; let v = x + y; }
            q: { let x = ::i | negate; let y = ::j | min; let v = x + y; }
            output out = p::v + q::v;"#);
        let after = lowered(r#"feed i as z : (int, int); feed j : (int, int);
            q: { let y = ::j | min; let x = ::z | negate; let v = x + y; }
            p: { let a = ::z | negate; let b = ::j | min; let c = a + b; }
            output out = p::c + q::v;"#);
        assert_eq!(before.stages[0].program.root.items.iter().filter(|i| matches!(i, Item::Sub(_))).count(), 2);
        assert_eq!(before.compare_final(&after), Vec::<String>::new());
    }

    /// A nested export is written by a path that every reader can use: from beside the scope that
    /// holds it, from outside a scope around it, and inside a function's body.
    #[test]
    fn nested_exports_are_paths_from_their_readers() {
        for text in [
            r#"feed 0 as i : (int, int);
               u: { q: { let a = ::i + ::i; } }
               output out = u::q::a;"#,
            r#"feed 0 as i : (int, int);
               u: { q: { s: { let a = ::i | negate; } } let b = q::s::a | negate; r: { let c = u::q::s::a | min; } }
               output out = u::b + u::r::c;"#,
            r#"feed 0 as i : (int, int);
               u: { q: { s: { t: { let a = ::i | negate; } } } let b = q::s::t::a | negate; }
               output out = u::q::s::t::a + u::b;"#,
            r#"feed 0 as i : (int, int);
               func f {
                   input p : (int, int);
                   u: { q: { s: { let b = ::p | min; let a = ::p | negate; } } let c = q::s::a + q::s::b; }
                   output o = u::c + u::q::s::a;
               }
               s: { let c = call f { p = ::i }; let d = call f { p = c::o }; }
               output out = s::c::o + s::d::o;"#,
        ] {
            let before = lowered(text);
            let first = before.emit_ddp_at(DdpStage::Lowered).unwrap().text;
            let after = lowered(&first);
            assert_eq!(before.compare_final(&after), Vec::<String>::new(), "{first}");
            assert_eq!(after.emit_ddp_at(DdpStage::Lowered).unwrap().text, first);
            roundtrip(text);
        }
    }

    #[test]
    fn cross_scope_paths_start_at_the_common_ancestor() {
        let before = lowered(r#"
            feed x : (int, int);
            let source = region { let value = ::x; };
            let outer = loop {
                let x = ::source::value | negate;
                let left = loop { let value = outer::x; };
                let right = region {
                    let inner = loop {
                        let x = outer::x | negate;
                        let result = x + outer::x + ::x + outer::left::value + ::source::value;
                    };
                };
            };
            output out = outer::right::inner::result;
        "#);
        let text = before.emit_ddp_at(DdpStage::Lowered).unwrap().text;
        assert!(text.contains("let result = x + outer::x + ::x + outer::left::value + ::source::value;"), "{text}");
        assert!(text.contains("output out = outer::right::inner::result"), "{text}");
        assert!(before.compare_final(&lowered(&text)).is_empty(), "{text}");
    }

    /// Inputs print by their labels, and keep them, also when the program reads them in another order.
    #[test]
    fn named_inputs_round_trip() {
        let text = r#"
            feed first as a : ((int), ());
            feed 0 as b : ((int), ());
            feed third as c : ((int), ());
            output out = c + b + a;
        "#;
        let inputs = |report: &Report| {
            let mut inputs: Vec<_> = report.stages.last().unwrap().program.root.imports.iter()
                .filter_map(|i| match &i.from { Source::Feed(id) => Some(id.clone()), _ => None }).collect();
            inputs.sort();
            inputs
        };
        let output = roundtrip(text);
        assert!(output.contains("feed first") && output.contains("feed third"), "{output}");
        assert_eq!(inputs(&plan(text)), inputs(&lowered(&output)), "{output}");
        use crate::scope_ir::InputId::{Name, Number};
        assert_eq!(inputs(&plan(text)), vec![Number(0), Name("first".into()), Name("third".into())]);
    }

    #[test]
    fn source_names_types_aliases_and_scope_paths() {
        roundtrip(r#"
            feed 0 as source : (int, ());
            outer: {
                first: { let result = ::source; }
                second: { let result = outer::first::result; }
                let result = second::result;
            }
            let answer = outer::result;
            let alias = answer;
            output out = alias;
        "#);
    }

    #[test]
    fn identity_joins_print_without_a_projection() {
        for (operator, args, explicit) in [
            ("join", "b", false),
            ("join", "b, x -> x", false),
            ("join", "b, (k, (l, r)) -> (k, (r, l))", true),
            ("half_join", "b, 0", false),
            ("half_join", "b, 0, x -> x", false),
            ("half_join", "b, 0, (k, ((l, r), _)) -> (k, (r, l))", true),
        ] {
            let left = if operator == "half_join" { "a | lift" } else { "a" };
            let text = format!(r#"feed 0 as a : (int, int); feed 1 as b : (int, int);
                output out = {left} | {operator}({args});"#);
            let report = plan(&text);
            for stage in DdpStage::ALL {
                let printed = report.emit_ddp_at(stage).unwrap().text;
                let join_args = printed.split_once(&format!("| {operator}(")).unwrap().1.split_once(';').unwrap().0;
                assert_eq!(join_args.contains(" -> "), explicit, "{stage:?}: {printed}");
                assert_eq!(lowered(&printed).exports, report.exports, "{stage:?}: {printed}");
            }
        }
    }

    #[test]
    fn concat_flattens_private_inputs_and_keeps_shared_ones() {
        let text = roundtrip(r#"
            feed 0 as a : (int, ());
            feed 1 as b : (int, ());
            let shared = a + b;
            let part = b + shared;
            let more = part + a;
            output rows = a + more + shared;
        "#);
        assert!(text.contains("let shared = a + b;"), "{text}");
        assert!(text.contains("a + b + shared + a + shared | arrange;"), "{text}");
    }

    #[test]
    fn fused_names_and_generated_names_do_not_collide() {
        let output = roundtrip(r#"
            feed 0 as x : (int, int);
            let result_idx = x | map((k, v) -> (v, k));
            let intermediate = x | filter((k, _) -> (k, 0) gt);
            let result = intermediate | map((k, v) -> (k, v)) | join(result_idx);
            output out = result;
        "#);
        assert!(output.contains("let result_idx ="));
        assert!(output.contains("| filter((k, _) -> (k, 0) gt)"));
        assert!(!output.contains("map((k, v) -> (k, v))"));
    }

    #[test]
    fn comparison_checks_edges_sharing_graphs_and_export_names() {
        let source = r#"feed 0 as a : (int, int); feed 1 as b : (int, int);
            let x = a | map((k, v) -> (k, (v, 1) add)); output out = x + b;"#;
        let a = plan(source);
        let renamed = plan(&source.replace("feed 0 as a", "feed 0 as renamed").replace("= a |", "= renamed |"));
        assert!(a.compare_final(&renamed).is_empty());
        for different in [source.replace("(v, 1) add", "(v, 2) add"), source.replace("x + b", "b + x"), source.replace("output out", "output other")] {
            assert!(!a.compare_final(&plan(&different)).is_empty());
        }
    }

    #[test]
    fn incomplete_plans_are_not_emitted_as_executable_ddp() {
        let report = super::super::report_bound(r#"input missing : (int, ()); output out = missing;"#, &[("missing", "absent::missing")], &|_| None, &crate::passes::Config::all()).unwrap();
        assert!(report.emit_ddp().is_err());
    }

    /// Only a program not written as text can give one name to two things. Its plan is
    /// refused, unless preparing it dropped one of the two.
    #[test]
    fn a_name_of_two_things_is_not_emitted() {
        for (text, name) in [
            ("feed a : (int, int); let z = a | negate; output y = z | map((k, v) -> (v, k)); output w = a;", "z"),
            ("feed a : (int, int); s: { let n = ::a | negate; } let z = s::n; output y = z | map((k, v) -> (v, k)); output w = a;", "z"),
            ("feed a : (int, int); s: { let n = ::a | negate; } output y = s::n; output w = a;", "s"),
            ("feed a : (int, int); set v = a; output y = v | negate; output w = v;", "v"),
            ("feed a : (int, int); s: { let z = ::a | negate; let y = z + z; let w = ::a; } output o = s::y + s::w;", "z"),
            ("feed a : (int, int); s: { set v = ::a; let y = v | negate; let w = y + y; } output o = s::y + s::w;", "v"),
        ] {
            for config in [crate::passes::Config::none(), crate::passes::Config::all()] {
                let mut program = crate::lower::lower_tree(crate::parse::pipe::parse(text));
                let root = &mut program.root;
                let scope = if text.contains("output w") { root } else {
                    root.items.iter_mut().find_map(|i| if let Item::Sub(s) = i { Some(s) } else { None }).unwrap()
                };
                scope.exports.iter_mut().find(|e| e.name == "w").unwrap().name = name.into();
                let report = super::super::report_program(program, &|_| None, &config).unwrap();
                match report.emit_ddp() {
                    Err(error) => assert!(error.contains("names two things"), "{error}"),
                    Ok(emitted) => {
                        assert!(config != crate::passes::Config::none(), "{}", emitted.text);
                        assert_eq!(lowered(&emitted.text).exports, report.exports, "{}", emitted.text);
                    }
                }
            }
        }
    }

    /// Only a program not written as text can have such a label, and its plan would not parse.
    #[test]
    fn labels_that_are_not_names_are_not_emitted() {
        let mut report = plan(r#"feed edges : (int, int); output out = edges;"#);
        assert!(report.emit_ddp().is_ok());
        for label in ["let", "input", "a b"] {
            for stage in &mut report.stages { stage.program.root.imports[0].name = label.into(); }
            assert!(report.emit_ddp().is_err(), "{label}");
        }
    }

    #[test]
    fn parsed_view_preserves_grouping_paths_and_all_statements() {
        let source = r#"
            feed 0 as a : (int, int);
            feed 1 as b : (int, int);
            feed 2 as unused : (int, int);
            empty: {}
            nested: { let both = (::a + ::b) + (::a | negate); }
            let x = nested::both + (b | map((k, v) -> (v, k)));
            output all = x | map((k, v) -> (v, k));
            output other = a | map((k, v) -> (k, (v, 1) add));
        "#;
        let before = lowered(source);
        let parsed = before.emit_ddp_at(DdpStage::Parsed).unwrap();
        let after = lowered(&parsed.text);
        assert!(before.compare_final(&after).is_empty(), "{:?}", before.compare_final(&after));
        assert_eq!(parsed.text, after.emit_ddp_at(DdpStage::Parsed).unwrap().text);
        assert!(parsed.text.contains("feed 2 as unused : (int, int)"));
        assert!(parsed.text.contains("let empty = loop {\n};"));
        assert!(!parsed.text.contains(" | arrange"));
    }

    #[test]
    fn graph_wins_over_stale_source_and_uses_declared_sums() {
        let report = plan("enum Member = User int | Group int; feed 0 as x : (int, Member); output out = x | map((k, v) -> (k inject Group, v));");
        let mut printer = Printer { params: None, as_of: &report.as_of, context: &report.context, types: report.context.types.clone(), counts: LambdaCounts::default() };
        let mut lambda = Lambda::new("let (k, v) = input in (k inject Group, v)".into(), &report.context.scope);
        lambda.src = "let (k, v) = input in (k, v)".into();
        let text = printer.lambda(&lambda, Some(Shape::Prod(vec![Shape::Int, Shape::Sum(vec![Shape::Int, Shape::Int])]))).unwrap();
        assert!(text.contains("inject Member::Group"), "{text}");
    }

    #[test]
    fn composed_reductions_and_as_of_filters_are_printed() {
        let before = plan(include_str!("../../bench/txn/maintained.ddp"));
        let output = before.emit_ddp().unwrap();
        let best = output.text.lines().find(|line| line.trim().starts_with("let best = ")).unwrap();
        assert!(best.contains("| arrange | reduce(limit 1,"), "{best}");
        assert!(!output.text.contains("Added by"));
        assert_eq!(output.lambdas.graph_changed, 0);
        assert_eq!(lowered(&output.text).exports, before.exports);
        let before = plan(r#"feed 0 as a : (int, ()); feed 1 as b : (int, ());
            output out = a | lift | half_join(b, 1, (k, ((x, _), t)) -> (k, (x, t)));"#);
        let output = before.emit_ddp().unwrap().text;
        assert!(output.contains("| lift | filter("), "{output}");
        assert!(!output.contains("Added by"));
        assert!(output.contains("half_join("));
        assert_eq!(lowered(&output).exports, before.exports);
    }
    #[test]
    fn hoisted_names_placement_and_aliases_are_stable() {
        let text = r#"feed 0 as rows : (int, int);
            let reads = rows | filter((k, _) -> (k, 0) ge);
            output occupied = rows | negate;
            output tail = rows | filter((k, _) -> (k, 4) ge);
            child: {
                let rk = ::reads | map((k, v) -> (v, k));
                let occupied = ::reads | map((k, v) -> (k, (v, 1) add));
                let both = rk + occupied;
            }
            output out = child::both;
            "#;
        let output = roundtrip(text);
        assert!(output.contains("let rk = reads | map("), "{output}");
        assert!(output.contains("let reads_map = reads | map("), "{output}");
        assert!(output.find("let rk =").unwrap() < output.find("output occupied =").unwrap(), "{output}");
        let child = output.split("let child = loop {").nth(1).unwrap().split('}').next().unwrap();
        assert!(!child.contains("let rk") && !child.contains("let occupied"), "{output}");
    }


    #[test]
    fn hoisted_joins_follow_the_latest_input() {
        let text = r#"feed 0 as rows : (int, int);
            let early = rows | map((k, v) -> (v, k));
            let late = rows | filter((k, v) -> (k, v) lt);
            output between = rows | map((k, v) -> (k, v neg));
            child: { let pair = ::early | join(::late); }
            output out = child::pair;
            "#;
        let printed = roundtrip(text);
        assert!(printed.find("let late =").unwrap() < printed.find("let pair =").unwrap(), "{printed}");
        assert!(printed.find("let pair =").unwrap() < printed.find("output between =").unwrap(), "{printed}");
        assert!(printed.contains("let pair = ::pair;"), "{printed}");
    }

}
