//! Read-only planning, diagnostic reports, and final-stage DDP output.

pub mod ddp;
mod compare;

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write;
use std::panic::{catch_unwind, AssertUnwindSafe};

use corgi::Shape;
use crate::server::{HostTime, host_time};
use crate::ir::{Lambda, LinearOp, Reducer};
use crate::passes::{Config, Measurement, Pass, Timings};
use std::time::Instant;
use crate::scope_ir::{Access, Item, Node, Program, Ref, RowShape, Scope, Source};
use crate::shapes::{self, CollShape, ItemShapes, ScopeShapes};

/// The four preparation stages. A bound trace supplies its producer's arrangement.
/// A stage whose pass is switched off still appears, unchanged, and says so.
pub struct Report {
    pub stages: Vec<Stage>,
    pub timings: Timings,
    pub parsing: Measurement,
    /// Recovering source spellings for the DDP emitter (includes its syntax parse).
    pub context_time: Measurement,
    /// Missing providers, even when the import declares a shape.
    pub unresolved: Vec<String>,
    /// Inferred exports for planning another program. Empty if preparation is incomplete.
    pub exports: BTreeMap<String, RowShape>,
    context: ddp::Context,
    as_of: Vec<u64>,
}

/// One scope tree and its inferred shapes, before rendering.
pub struct Stage {
    pub name: &'static str,
    pub program: Program,
    pub shapes: ScopeShapes,
    pub changes: Vec<String>,
    pub problems: Vec<String>,
    unresolved: Vec<String>,
}

/// Parse, lower, and run the passes `passes` switches on, as install would, without installing.
/// `source` supplies published trace shapes; a declaration alone does not resolve a bound input.
/// Lambdas use the same registered functions as the DDP parser. The default as-of is
/// zero, matching a fresh server; use `report_at` for a different import frontier.
pub fn report(text: &str, source: &dyn Fn(&str) -> Option<RowShape>, passes: &Config) -> Result<Report, String> {
    report_at(text, source, passes, 0)
}

/// Plan with an explicit root as-of time, extended by zero lanes in nested loops.
pub fn report_at(text: &str, source: &dyn Fn(&str) -> Option<RowShape>, passes: &Config, as_of: u64) -> Result<Report, String> {
    report_with_read_floor(text, &[], source, passes, |_| as_of)
}

/// Plan with inputs bound to published traces, as `load … name=trace` binds them.
pub fn report_bound(text: &str, bindings: &[(&str, &str)], source: &dyn Fn(&str) -> Option<RowShape>, passes: &Config) -> Result<Report, String> {
    report_with_read_floor(text, bindings, source, passes, |_| 0)
}

/// Plan a scalar program, with `bindings` applied, at the read floor supplied for its bound inputs.
pub fn report_with_read_floor(
    text: &str,
    bindings: &[(&str, &str)],
    source: &dyn Fn(&str) -> Option<RowShape>,
    passes: &Config,
    read_floor: impl FnOnce(&Program) -> u64,
) -> Result<Report, String> {
    report_at_width(text, bindings, source, passes, 1, |p| crate::server::host_point([read_floor(p)]))
}

/// Plan at the same root width and import read floor as installation.
/// The floor alone cannot supply the width because timestamps omit trailing zeros.
pub fn report_at_width(
    text: &str,
    bindings: &[(&str, &str)],
    source: &dyn Fn(&str) -> Option<RowShape>,
    passes: &Config,
    width: usize,
    read_floor: impl FnOnce(&Program) -> Result<HostTime, String>,
) -> Result<Report, String> {
    caught_report(|| {
        let start = Instant::now();
        let parsed = crate::parse::pipe::parse(text);
        let mut parsing = Measurement::default();
        parsing.record(start.elapsed(), 0);
        let start = Instant::now();
        let program = crate::lower::lower_tree_at_width(parsed, bindings.iter().copied(), width)?;
        let mut lowering = Measurement::default();
        lowering.record(start.elapsed(), 0);
        let start = Instant::now();
        let context = ddp::Context::new(text);
        let mut context_time = Measurement::default();
        context_time.record(start.elapsed(), 0);
        let as_of = read_floor(&program)?;
        let mut report = build_report(program, context, source, passes, as_of)?;
        report.parsing = parsing;
        report.timings.lowering = lowering;
        report.context_time = context_time;
        Ok(report)
    })
}

/// Prepare an already lowered program, such as an explanation rewrite.
/// Parsed syntax is unavailable for this entry point.
pub fn report_program(program: Program, source: &dyn Fn(&str) -> Option<RowShape>, passes: &Config) -> Result<Report, String> {
    report_program_at(program, source, passes, host_time(0))
}

/// Prepare an already lowered program with an explicit root as-of time.
pub fn report_program_at(program: Program, source: &dyn Fn(&str) -> Option<RowShape>, passes: &Config, as_of: HostTime) -> Result<Report, String> {
    caught_report(|| build_report(program, ddp::Context::for_program(), source, passes, as_of))
}

fn caught_report(build: impl FnOnce() -> Result<Report, String>) -> Result<Report, String> {
    catch_unwind(AssertUnwindSafe(build)).map_err(|panic| {
        if let Some(message) = panic.downcast_ref::<String>() { message.clone() }
        else if let Some(message) = panic.downcast_ref::<&str>() { message.to_string() }
        else { "planning panicked without a text message".into() }
    })?
}

/// Plan a program and emit its final stage in today's DDP syntax.
pub fn emit_ddp(text: &str, source: &dyn Fn(&str) -> Option<RowShape>, passes: &Config) -> Result<ddp::Emitted, String> {
    report(text, source, passes)?.emit_ddp()
}

fn build_report(mut program: Program, context: ddp::Context, source: &dyn Fn(&str) -> Option<RowShape>, passes: &Config, as_of: HostTime) -> Result<Report, String> {
    // Planning walks the program's references, so they must lead somewhere.
    crate::validate::structure(&program).map_err(|problems| problems.join("; "))?;
    let width = program.root_width();
    if as_of.len() > width { return Err("root width must contain the as-of point".into()); }
    let mut catalog = BTreeMap::new();
    let mut unresolved = Vec::new();
    let mut problems = Vec::new();
    for import in &program.root.imports {
        match &import.from {
            Source::Trace(name) => {
                let shape = catalog.entry(name.clone()).or_insert_with(|| source(name));
                if let Some(shape) = shape {
                    if import.shape.as_ref().is_some_and(|declared| declared != shape) {
                        return Err(format!("input {} bound to {} declares {} but its provider has {}", quote(&import.name), quote(name), row(import.shape.as_ref().unwrap()), row(shape)));
                    }
                } else {
                    unresolved.push(name.clone());
                }
            }
            Source::Input(id) if import.shape.is_none() => problems.push(format!("input {id} has no declared shape")),
            _ => {}
        }
    }
    unresolved.sort();
    unresolved.dedup();
    let resolve = |source: &Source| match source {
        Source::Trace(name) => catalog.get(name).cloned().flatten(),
        _ => None,
    };
    let mut stages: Vec<Stage> = Vec::new();
    let timings = crate::passes::run(&mut program, &resolve, passes, &as_of, &mut |name, program, changes| {
        let mut next = stage(name, program.clone(), &resolve);
        next.changes = stage_changes(name, changes, stages.last(), &next);
        stages.push(next);
    });
    let live_traces: BTreeSet<_> = program.root.imports.iter().filter_map(|i| match &i.from {
        Source::Trace(name) => Some(name.as_str()), _ => None,
    }).collect();
    unresolved.retain(|name| live_traces.contains(name.as_str()));
    let valid = problems.is_empty() && unresolved.is_empty() && stages[1].problems.is_empty();
    let exports = stages[1].shapes.exports.clone();
    for stage in &mut stages { stage.problems.extend(problems.iter().cloned()); }
    // The last stage is what install would render, so hold it to what install requires.
    let last = stages.last_mut().unwrap();
    if unresolved.is_empty() && last.problems.is_empty() {
        if let Err(problems) = crate::validate::validate(&last.program, &resolve) { last.problems = problems; }
    }
    let exports = if valid {
        stages.last().unwrap().program.root.exports.iter().zip(exports).filter_map(|(export, shape)| {
            shape.map(|shape| (export.name.clone(), (shape.key, shape.val)))
        }).collect()
    } else { BTreeMap::new() };
    let mut as_of: Vec<_> = as_of.iter().copied().map(u64::from).collect();
    as_of.resize(width, 0);
    Ok(Report { stages, timings, parsing: Measurement::default(), context_time: Measurement::default(), unresolved, exports, context, as_of })
}

fn stage_changes(name: &str, changes: &[crate::passes::Change], before: Option<&Stage>, after: &Stage) -> Vec<String> {
    use crate::passes::Change;
    let mut result = Vec::new();
    for change in changes {
        match change {
            Change::Structural { path, action, from, to } if from.label == to.label && from.ordinal == to.ordinal => {
                result.push(format!("{action} {path}/{}#{} (name before compaction)", quote(&from.label), from.ordinal));
            }
            Change::Structural { path, action, from, to } => result.push(format!(
                "{action} {path}/{}#{} into {path}/{}#{} (names before compaction)",
                quote(&from.label), from.ordinal, quote(&to.label), to.ordinal,
            )),
            // Aggregate counters are for timings, not deterministic statement diffs.
            Change::Rewritten { .. } => {},
            Change::Masked(masked) => {
                result.push(format!("{masked} field masks and map fusions"));
                result.extend(changed_statements(before.unwrap(), after, "masked"));
            }
            Change::AsOf(inserted) => {
                result.push(format!("inserted {inserted} filters dropping G where continuing paths reach a strict half join"));
                result.extend(changed_statements(before.unwrap(), after, "added as-of filter to"));
            }
            Change::NoProjection => result.push("no fields masked (the pass also returns zero for unsupported or rejected candidates)".into()),
            Change::Rejected => result.push(if name == "after projection" {
                "projection candidate rejected by shape/export checks; kept the optimizer output"
            } else {
                "as-of candidate rejected by shape/export checks; kept the previous stage"
            }.into()),
            Change::Skipped => result.push("skipped: unresolved imports or invalid/unknown shapes prevent installation".into()),
            Change::Off(pass) => result.push(format!("{pass} switched off")),
        }
    }
    result
}

fn stage(name: &'static str, program: Program, source: &dyn Fn(&Source) -> Option<RowShape>) -> Stage {
    let (shapes, mut problems) = shapes::infer(&program, source);
    if let Err(e) = program.root.check_indexes(None) { problems.conflicts.push(e); }
    let unresolved = program.root.imports.iter().filter_map(|import| match &import.from {
        Source::Trace(name) if source(&import.from).is_none() => Some(name.clone()),
        _ => None,
    }).collect();
    Stage { name, program, shapes, changes: Vec::new(), problems: problems.conflicts.into_iter().chain(problems.unknown).collect(), unresolved }
}

/// Display options. Evaluation is opt-in because registered words can be expensive.
#[derive(Clone, Copy, Default)]
pub struct PrintOptions {
    pub lambda_source: bool,
    pub check_lambdas: bool,
    pub timings: bool,
}

/// Counts refer to operator slots, including all nested scalar bodies in each check.
#[derive(Clone, Copy, Default, Debug, PartialEq, Eq)]
pub struct LambdaCounts {
    pub printed: usize,
    pub checked: usize,
    pub failed: usize,
    pub fallback: usize,
    pub exact: usize,
    pub sampled: usize,
}

impl LambdaCounts {
    fn add(&mut self, other: Self) {
        self.printed += other.printed; self.checked += other.checked;
        self.failed += other.failed; self.fallback += other.fallback;
        self.exact += other.exact; self.sampled += other.sampled;
    }
    fn line(&self) -> String {
        format!("printed={}, checked={}, failed={}, fallback={}, exact={}, sampled={}", self.printed, self.checked, self.failed, self.fallback, self.exact, self.sampled)
    }
}

pub struct PrintedPlan {
    pub text: String,
    pub lambdas: LambdaCounts,
}

impl Report {
    /// Print all stages and their changes, with no runtime identities or wall-clock values.
    pub fn print(&self) -> String { self.print_with(PrintOptions::default()).text }

    pub fn print_with(&self, options: PrintOptions) -> PrintedPlan {
        let start = Instant::now();
        let mut out = String::from("Not yet parseable DDP. Read-only plan report.\n");
        writeln!(out, "Imported histories advance to G = {:?}; nested lanes are zero.", self.as_of).unwrap();
        out.push_str("All updates must be at or beyond G. No frontier checks or installation.\n");
        out.push_str("Lambda checks compare compiled graphs, then generated rows if the graphs differ. Sampling is not a proof.\n");
        out.push_str("Other renderer internals are not shown. Type variant names and erased aliases are not retained.\n");
        for name in &self.unresolved { writeln!(out, "Unresolved import: {} (a declared shape is not a provider)", quote(name)).unwrap(); }
        let mut lambdas = LambdaCounts::default();
        for stage in &self.stages {
            writeln!(out, "\n=== {} ===", stage.name).unwrap();
            if stage.changes.is_empty() { out.push_str("Changes: none\n"); }
            else {
                out.push_str("Changes:\n");
                for change in &stage.changes { writeln!(out, "  - {change}").unwrap(); }
            }
            let printed = stage.print_with(options);
            out.push_str(&printed.text);
            lambdas.add(printed.lambdas);
        }
        writeln!(out, "Lambda total: {}", lambdas.line()).unwrap();
        if options.timings { out.push_str(&self.timing_table(Some(("plan printing", start.elapsed())))); }
        PrintedPlan { text: out, lambdas }
    }

    /// Display-only wall times. Pass rows are subtotals, not additional stage time.
    /// `printing` lets the CLI report DDP emission separately, on stderr.
    pub fn timing_table(&self, printing: Option<(&str, std::time::Duration)>) -> String {
        let mut out = String::from("\nPlanning timings (wall seconds):\n");
        writeln!(out, "{:<32} {:>10} {:>7} {:>9}", "stage / pass", "seconds", "runs", "changes").unwrap();
        let mut row = |name: &str, measurement: &Measurement| {
            writeln!(out, "{name:<32} {:>10.6} {:>7} {:>9}", measurement.elapsed.as_secs_f64(), measurement.runs, measurement.changes).unwrap();
        };
        for (name, measurement) in [
            ("parse", &self.parsing), ("lowering", &self.timings.lowering),
            ("optimizer", &self.timings.optimizer), ("projection", &self.timings.projection),
            ("as-of drop", &self.timings.as_of_drop), ("report snapshots and diffs", &self.timings.observers),
            ("DDP source context", &self.context_time),
        ] { row(name, measurement); }
        if let Some((name, elapsed)) = printing {
            row(name, &Measurement { elapsed, runs: 1, changes: 0 });
        }
        for pass in Pass::ALL { row(&format!("  {}", pass.name()), self.timings.pass(pass)); }
        writeln!(out, "Fixed-point rounds: optimizer={}, initial hoisting={}, projection={}",
            self.timings.optimizer_rounds, self.timings.hoist_rounds, self.timings.projection_rounds).unwrap();
        out.push_str("Pass totals include projection's optimizer calls and rejected candidates. Do not add them to stages.\n");
        out.push_str("Shape inference includes schedule and projection checks; snapshot inference is in report snapshots.\n");
        out.push_str("Changes count rewrite observations (bulk compositions count once); stage changes count accepted rewrites.\n");
        out.push_str("Zero runs means not called. Projection includes provider/shape checks even when switched off.\n");
        out
    }

}

impl Stage {
    /// Print one stage in dependency order. Generated item suffixes are local ordinals within
    /// a statement, not runtime identities; compaction may renumber them between stages.
    pub fn print(&self) -> String { self.print_with(PrintOptions::default()).text }

    pub fn print_with(&self, options: PrintOptions) -> PrintedPlan {
        let mut out = String::from("Not yet parseable DDP.\n");
        if options.lambda_source { out.push_str("Lambdas show diagnostic source; it may differ from the graph. Checks still use graph output.\n"); }
        else { out.push_str("Lambdas show compiled graphs as DDP expressions; graph fallbacks are marked.\n"); }
        for problem in &self.problems { writeln!(out, "Problem: {problem}").unwrap(); }
        out.push_str("Trace imports share the producer's arrangement. Row readers can share a conversion.\n");
        let mut slots = Slots { options, counts: LambdaCounts::default(), notes: Vec::new() };
        let unresolved = self.unresolved.iter().cloned().collect();
        print_scope(&self.program.root, &self.shapes, None, &unresolved, 0, crate::level::Level::root(self.program.root_width()), "root", &mut slots, &mut out);
        for note in slots.notes { writeln!(out, "{note}").unwrap(); }
        writeln!(out, "Lambdas: {}", slots.counts.line()).unwrap();
        PrintedPlan { text: out, lambdas: slots.counts }
    }
}

struct Slots {
    options: PrintOptions,
    counts: LambdaCounts,
    notes: Vec<String>,
}

impl Slots {
    fn lambda(&mut self, lambda: &Lambda, input: Option<Shape>, at: &str) -> String {
        self.counts.printed += 1;
        use crate::lambda::print::Check;
        let printed = crate::lambda::print::print(lambda, input.as_ref(), self.options.check_lambdas);
        self.counts.fallback += usize::from(printed.fallback);
        match printed.check {
            Check::Exact => { self.counts.checked += 1; self.counts.exact += 1; }
            Check::Sampled => { self.counts.checked += 1; self.counts.sampled += 1; }
            Check::Failed(error) => {
                self.counts.checked += 1; self.counts.failed += 1;
                self.notes.push(format!("Lambda check FAILED at {at}: {error}"));
            }
            Check::Unchecked(why) if self.options.check_lambdas => self.notes.push(format!("Lambda unchecked at {at}: {why}")),
            Check::Unchecked(_) => {}
        }
        if self.options.lambda_source { return source_lambda(lambda); }
        printed.text
    }
}

fn quote(text: &str) -> String { format!("\"{}\"", text.chars().flat_map(char::escape_default).collect::<String>()) }
fn row((key, val): &RowShape) -> String { format!("({key}, {val})") }
fn shape(shape: Option<CollShape>) -> String {
    shape.map(|s| format!("({}, {}); time = {} integer lanes; diff = int", s.key, s.val, s.time)).unwrap_or_else(|| "unknown".into())
}

struct Names {
    items: Vec<String>,
    imports: Vec<String>,
    vars: Vec<String>,
    exports: Vec<Vec<String>>,
}

impl Names {
    fn new(scope: &Scope) -> Self {
        let mut counts = BTreeMap::new();
        let items = scope.items.iter().enumerate().map(|(i, item)| {
            if let Item::Sub(child) = item { return format!("scope {}", quote(&child.name)); }
            let label = label(scope, i);
            let count = counts.entry(label.clone()).or_insert(0);
            *count += 1;
            format!("{}#{}", quote(&label), count)
        }).collect();
        Names {
            items,
            imports: scope.imports.iter().enumerate().map(|(i, v)| format!("import {}@{i}", quote(&v.name))).collect(),
            vars: scope.vars.iter().map(|v| format!("var {}", quote(&v.name))).collect(),
            exports: scope.items.iter().map(|item| match item {
                Item::Sub(child) => child.exports.iter().map(|e| quote(&e.name)).collect(),
                Item::Op(_) => Vec::new(),
            }).collect(),
        }
    }
    fn of(&self, r: &Ref) -> String {
        match r {
            Ref::Local(i) => self.items[*i].clone(),
            Ref::Import(i) => self.imports[*i].clone(),
            Ref::Var(i) => self.vars[*i].clone(),
            Ref::ChildExport(i, e) => format!("{}::{}", self.items[*i], self.exports[*i][*e]),
        }
    }
}

fn label(scope: &Scope, i: usize) -> String {
    if scope.labels.len() == scope.items.len() { scope.labels[i].clone() }
    else { format!("unlabeled item {i}") }
}

fn source_lambda(lambda: &Lambda) -> String { format!("lambda {{ {} }}", lambda.src) }

fn linear(op: &LinearOp) -> String {
    match op {
        LinearOp::Project(l) => format!("map({})", source_lambda(l)),
        LinearOp::Filter(l) => format!("filter({})", source_lambda(l)),
        LinearOp::Negate => "negate".into(),
        LinearOp::Scale => "scale".into(),
        LinearOp::FlatMap(l) => format!("flatmap({})", source_lambda(l)),
        LinearOp::Lift => "lift".into(),
        LinearOp::JoinFunction(l) => format!("join_function({})", source_lambda(l)),
    }
}

fn reducer(reducer: &Reducer, limit: Option<usize>) -> String {
    match reducer {
        Reducer::Expr(l) => format!("reduce({}input -> {})", ddp::limit_text(limit), l.src),
    }
}

fn node(node: &Node, names: &Names) -> String {
    match node {
        Node::Linear { input, ops } => format!("{} | linear [ {} ]", names.of(input), ops.iter().map(linear).collect::<Vec<_>>().join(" | ")),
        Node::Concat(refs) => format!("concat({})", refs.iter().map(|r| names.of(r)).collect::<Vec<_>>().join(", ")),
        Node::Arrange(input) => format!("{} | arrange", names.of(input)),
        Node::Join { left, right, projection } if projection.returns_input() => format!("{} | join({})", names.of(left), names.of(right)),
        Node::Join { left, right, projection } => format!("{} | join({}, {})", names.of(left), names.of(right), source_lambda(projection)),
        Node::HalfJoin { stream, arrangement, strict, projection } if projection.returns_input() => format!("{} | half_join({}, strict={strict})", names.of(stream), names.of(arrangement)),
        Node::HalfJoin { stream, arrangement, strict, projection } => format!("{} | half_join({}, strict={strict}, {})", names.of(stream), names.of(arrangement), source_lambda(projection)),
        Node::Reduce { input, reducer: r, limit } => format!("{} | {}", names.of(input), reducer(r, *limit)),
        Node::Inspect { input, label } => format!("{} | inspect({})", names.of(input), quote(label)),
    }
}

// Slot inputs mirror shapes::linear_shapes and the join/reduce typing rules.
fn printed_node(node: &Node, names: &Names, shapes: &ScopeShapes, level: crate::level::Level, at: &str, slots: &mut Slots) -> String {
    match node {
        Node::Linear { input, ops } => {
            let mut input = shapes.of(input).map(|s| (s.key, s.val));
            let mut printed = Vec::new();
            for (i, op) in ops.iter().enumerate() {
                let shape = input.as_ref().map(|(k, v)| Shape::Prod(vec![k.clone(), v.clone()]));
                let name = match op {
                    LinearOp::Project(_) => "map", LinearOp::Filter(_) => "filter",
                    LinearOp::FlatMap(_) => "flatmap", LinearOp::JoinFunction(_) => "join_function",
                    LinearOp::Negate => "negate", LinearOp::Scale => "scale", LinearOp::Lift => "lift",
                };
                printed.push(match op {
                    LinearOp::Project(l) | LinearOp::Filter(l) | LinearOp::FlatMap(l) | LinearOp::JoinFunction(l) =>
                        format!("{name}({})", slots.lambda(l, shape, &format!("{at}/{name}[{i}]"))),
                    _ => name.into(),
                });
                input = input.and_then(|(k, v)| shapes::linear_shapes(std::slice::from_ref(op), k, v, level).ok()?.pop());
            }
            let Node::Linear { input, .. } = node else { unreachable!() };
            format!("{} | linear [ {} ]", names.of(input), printed.join(" | "))
        }
        Node::Join { left, right, projection } if !projection.returns_input() => {
            let input = shapes.of(left).zip(shapes.of(right)).map(|(l, r)| Shape::Prod(vec![l.key, Shape::Prod(vec![l.val, r.val])]));
            format!("{} | join({}, {})", names.of(left), names.of(right), slots.lambda(projection, input, &format!("{at}/join")))
        }
        Node::HalfJoin { stream, arrangement, strict, projection } if !projection.returns_input() => {
            let input = shapes.of(stream).zip(shapes.of(arrangement)).and_then(|(s, a)| s.half_join_row(a.val).ok());
            format!("{} | half_join({}, strict={strict}, {})", names.of(stream), names.of(arrangement), slots.lambda(projection, input, &format!("{at}/half_join")))
        }
        Node::Reduce { input, reducer: Reducer::Expr(l), limit } => {
            let input_shape = shapes.of(input).map(|s| Shape::Prod(vec![s.key, Shape::List(Box::new(Shape::Prod(vec![s.val, s.diff])))]));
            format!("{} | reduce({}{})", names.of(input), ddp::limit_text(*limit), slots.lambda(l, input_shape, &format!("{at}/reduce")))
        }
        _ => self::node(node, names)
    }
}

fn form(indexed: bool) -> &'static str {
    if indexed { "arrangement" } else { "rows" }
}

fn access_name(access: Access) -> &'static str {
    match access { Access::Rows => "rows", Access::Index => "index", Access::Ensure => "arrange/reuse" }
}

fn print_scope(scope: &Scope, shapes: &ScopeShapes, parent: Option<(&Names, &[Item], &[bool])>, unresolved: &BTreeSet<String>, depth: usize, level: crate::level::Level, path: &str, slots: &mut Slots, out: &mut String) {
    let names = Names::new(scope);
    let indent = "  ".repeat(depth);
    writeln!(out, "{indent}{} {} {{", if depth == 0 { "scope" } else { scope.kind.keyword() }, quote(&scope.name)).unwrap();
    let imports = scope.import_indexes(parent.map(|(_, items, indexes)| (items, indexes)));
    let mut readers = vec![Vec::new(); imports.len()];
    for (j, item) in scope.items.iter().enumerate() {
        match item {
            Item::Op(node) => for (r, access) in node.inputs() {
                let mode = access_name(access);
                if let Ref::Import(i) = r { readers[*i].push(format!("{} ({mode})", names.items[j])); }
            },
            Item::Sub(child) => for imp in &child.imports {
                if let Source::Parent(Ref::Import(i)) = &imp.from {
                    readers[*i].push(format!("scope {} import {} (pass through {})", quote(&child.name), quote(&imp.name), form(imports[*i])));
                }
            },
        }
    }
    for bind in &scope.binds {
        if let Ref::Import(i) = &bind.value { readers[*i].push(format!("{} (rows)", names.vars[bind.var])); }
    }
    for export in &scope.exports {
        if let Ref::Import(i) = &export.value {
            readers[*i].push(format!("output {} ({})", quote(&export.name), if depth == 0 { "arrange/reuse" } else if scope.kind == crate::scope_ir::ScopeKind::Region { "pass through" } else { "rows" }));
        }
    }
    for (i, import) in scope.imports.iter().enumerate() {
        let source = match &import.from {
            Source::Input(id) => format!("input {id}"),
            Source::Trace(name) if unresolved.contains(name) => format!("unresolved trace {} (shape, if known, is declared)", quote(name)),
            Source::Trace(name) => format!("trace {}", quote(name)),
            Source::Parent(r) => format!("parent {}", parent.expect("a nested scope has a parent").0.of(r)),
        };
        writeln!(out, "{indent}  {} = {source} : {}; arrives as {}", names.imports[i], shape(shapes.imports[i].clone()), form(imports[i])).unwrap();
        writeln!(out, "{indent}    readers: {}", if readers[i].is_empty() { "none".into() } else { readers[i].join(", ") }).unwrap();
    }
    for (i, var) in scope.vars.iter().enumerate() {
        writeln!(out, "{indent}  var {} : {}", quote(&var.name), shape(shapes.vars[i].clone())).unwrap();
    }
    for (i, item) in scope.items.iter().enumerate() {
        match item {
            Item::Sub(child) => {
                let ItemShapes::Sub(child_shapes) = &shapes.items[i] else { unreachable!() };
                print_scope(child, child_shapes, Some((&names, &scope.items, &imports)), unresolved, depth + 1, level.enter(child.kind), &format!("{path}/{}", child.name), slots, out);
            }
            Item::Op(op) => {
                writeln!(out, "{indent}  let {} [statement {}] = {}", names.items[i], quote(&label(scope, i)), printed_node(op, &names, shapes, level, &format!("{path}/{}", names.items[i]), slots)).unwrap();
                writeln!(out, "{indent}    : {}; output {}", shape(shapes.of(&Ref::Local(i))), form(op.indexed())).unwrap();
                for (r, access) in op.inputs() {
                    let mode = access_name(access);
                    let conversion = match (access, crate::scope_ir::indexed(&scope.items, &imports, r)) {
                        (Access::Rows, true) => "flatten arrangement to rows",
                        (Access::Rows, false) => "rows",
                        (Access::Index, false) => "missing arrangement",
                        (Access::Ensure, false) => "build arrangement",
                        (Access::Index | Access::Ensure, true) => "reuse arrangement",
                    };
                    writeln!(out, "{indent}    reads {} as {mode}: {conversion}", names.of(r)).unwrap();
                }
            }
        }
    }
    for bind in &scope.binds {
        let net = if level.depth == 0 { "arrange to net updates, then " } else { "" };
        writeln!(out, "{indent}  set {} = {}; {net}feedback advances scope lane {} by 1", names.vars[bind.var], names.of(&bind.value), level.width() - 1).unwrap();
    }
    for (i, export) in scope.exports.iter().enumerate() {
        let action = if scope.kind == crate::scope_ir::ScopeKind::Loop { "read rows; leave scope and truncate its time coordinate" }
        else if depth > 0 { form(crate::scope_ir::indexed(&scope.items, &imports, &export.value)) }
        else if crate::scope_ir::indexed(&scope.items, &imports, &export.value) { "publish existing arrangement" }
        else { "build export arrangement" };
        writeln!(out, "{indent}  output {} = {} : {}; renderer: {action}", quote(&export.name), names.of(&export.value), shape(shapes.exports[i].clone())).unwrap();
    }
    writeln!(out, "{indent}}}").unwrap();
}

#[derive(Default)]
struct Statement {
    items: Vec<String>,
    shapes: Vec<String>,
    lambdas: Vec<String>,
}

fn statements(stage: &Stage) -> BTreeMap<String, Statement> {
    fn visit(scope: &Scope, shapes: &ScopeShapes, path: &str, result: &mut BTreeMap<String, Statement>) {
        let names = Names::new(scope);
        for (i, item) in scope.items.iter().enumerate() {
            match item {
                Item::Sub(child) => {
                    let ItemShapes::Sub(shapes) = &shapes.items[i] else { unreachable!() };
                    visit(child, shapes, &format!("{path}/{}", child.name), result);
                }
                Item::Op(op) => {
                    let entry = result.entry(format!("{path}/{}", quote(&label(scope, i)))).or_default();
                    entry.items.push(node(op, &names));
                    entry.shapes.push(shape(shapes.of(&Ref::Local(i))));
                    match op {
                        Node::Linear { ops, .. } => entry.lambdas.extend(ops.iter().map(linear)),
                        Node::Join { projection, .. } | Node::HalfJoin { projection, .. } => entry.lambdas.push(source_lambda(projection)),
                        Node::Reduce { reducer: Reducer::Expr(l), .. } => entry.lambdas.push(source_lambda(l)),
                        _ => {}
                    }
                }
            }
        }
    }
    let mut result = BTreeMap::new();
    visit(&stage.program.root, &stage.shapes, "root", &mut result);
    result
}

fn changed_statements(before: &Stage, after: &Stage, action: &str) -> Vec<String> {
    let before = statements(before);
    let after = statements(after);
    let mut changes = Vec::new();
    for (name, next) in &after {
        if let Some(prev) = before.get(name) {
            let delta = next.items.len() as isize - prev.items.len() as isize;
            if delta > 0 { changes.push(format!("added {delta} items to {name}")); }
            if delta < 0 { changes.push(format!("removed {} items from {name}", -delta)); }
            if next.lambdas != prev.lambdas { changes.push(format!("{action} {name}")); }
            else if next.items != prev.items { changes.push(format!("rewired {name}")); }
            else if next.shapes != prev.shapes { changes.push(format!("changed shape of {name}")); }
        } else { changes.push(format!("added {name}")); }
    }
    for name in before.keys() {
        if !after.contains_key(name) { changes.push(format!("removed {name}")); }
    }
    changes
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn providers_are_required_and_as_of_filters_are_visible() {
        let provider = report(r#"output "rows" = input 0 : (int, int);"#, &|_| None, &Config::all()).unwrap();
        let text = r#"
            let rows = input "rows" : (int, int);
            output "out" = rows | lift | half_join(rows, 1, (k, ((v, w), t)) -> (k, (v, t)));
        "#;
        let missing = report_bound(text, &[("rows", "rows")], &|_| None, &Config::all()).unwrap();
        assert_eq!(missing.unresolved, ["rows"]);
        assert!(missing.exports.is_empty());
        let plan = report_bound(text, &[("rows", "rows")], &|name| provider.exports.get(name).cloned(), &Config::all()).unwrap();
        assert!(plan.unresolved.is_empty());
        assert!(plan.stages[3].changes.iter().any(|s| s.contains("inserted 1 filters")));
        assert!(plan.print_with(PrintOptions { lambda_source: true, ..PrintOptions::default() }).text.contains("(t0, 0) ne"));
        assert_eq!(plan.print(), report_bound(text, &[("rows", "rows")], &|name| provider.exports.get(name).cloned(), &Config::all()).unwrap().print());
        assert!(report_bound(text, &[("rows", "rows")], &|_| Some((Shape::Unit, Shape::Unit)), &Config::all()).is_err());
    }
}
