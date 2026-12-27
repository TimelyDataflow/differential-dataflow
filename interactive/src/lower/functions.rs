//! Check each definition in isolation. A call copies a region, with references
//! to the caller only at its input ports. No function survives into the plan.

use super::*;
use crate::shapes::{self, ScopeShapes};
use corgi::Shape;

pub(super) type Functions = HashMap<String, Template>;

pub(super) struct Template {
    pub(super) root: st::Scope,
    params: Vec<String>,
}

/// What the shapes of a lowered body must satisfy. The tree does not record these.
#[derive(Default)]
pub(super) struct Pending {
    pub(super) path: Vec<usize>,
    calls: Vec<(Vec<usize>, String, String)>,
    /// Each declared `let`: the path of its scope, its name, its value and its shape.
    pub(super) lets: Vec<(Vec<usize>, String, st::Ref, Shape)>,
}

pub(super) fn definitions(stmts: &mut Vec<Stmt>, width: usize) -> Result<Functions, String> {
    let mut funcs = Functions::new();
    if !stmts.iter().any(|s| matches!(s, Stmt::Func { .. })) {
        return Ok(funcs);
    }
    let mut pending = std::collections::BTreeMap::new();
    for stmt in std::mem::take(stmts) {
        if let Stmt::Func { name, params, inputs, body } = stmt {
            if pending.insert(name.clone(), (params, inputs, body)).is_some() {
                return Err(format!("duplicate function `{name}`"));
            }
        } else {
            stmts.push(stmt);
        }
    }

    // Even unused definitions must check. Resolve calls from leaves upwards.
    fn callees(body: &[Stmt], out: &mut BTreeSet<String>) {
        for stmt in body {
            match stmt {
                Stmt::Call { func, .. } => {
                    out.insert(func.clone());
                }
                Stmt::Scope(_, _, child) => callees(child, out),
                _ => {}
            }
        }
    }
    let mut deps = std::collections::BTreeMap::new();
    for (name, (_, _, body)) in &pending {
        let mut calls = BTreeSet::new();
        callees(body, &mut calls);
        if let Some(f) = calls.iter().find(|f| !pending.contains_key(*f)) {
            return Err(format!("function `{name}` calls unknown function `{f}`"));
        }
        deps.insert(name.clone(), calls);
    }
    while !pending.is_empty() {
        let Some(name) = pending.keys().find(|n| deps[*n].iter().all(|f| funcs.contains_key(f))).cloned() else {
            return Err(format!("recursive function calls involving {:?}: use a loop with set", pending.keys()));
        };
        let (params, inputs, mut body) = pending.remove(&name).unwrap();
        let mut args = Vec::new();
        for (label, shape) in inputs {
            let input = Expr::Input(st::InputId::Name(label.clone()));
            args.push(Stmt::Let(label, None, Expr::TypedSource(Box::new(input), shape)));
        }
        args.append(&mut body);
        let (mut program, work) = lower_body(args, &funcs, width);
        program.root.name = name.clone();
        let root = &mut program.root;
        if root.exports.is_empty() {
            return Err(format!("function `{name}` declares no outputs"));
        }
        if let Some(var) = root.root_feedback() {
            return Err(format!("function `{name}` needs an explicit loop for feedback variable `{}`", var.name));
        }
        prepare_body(root, &name)?;
        let (inferred, problems) = shapes::infer(&program, &|_| None);
        work.check(&funcs, &inferred, &problems, &params).map_err(|e| format!("function `{name}`: {e}"))?;
        if let Some(issue) = problems.conflicts.first().or(problems.unknown.first()) {
            let issue = issue.strip_prefix("root: ").unwrap_or(issue);
            return Err(format!("function `{name}`: {}", name_shapes(issue, &params)));
        }
        let template = Template { root: program.root, params };
        template.check_inputs(&format!("function `{name}`"), &inferred, &template.params)?;
        funcs.insert(name, template);
    }
    Ok(funcs)
}

// Corgi spells opaque shapes T0, T1, etc. in its error strings.
// Translate once because a parameter may itself be named T0.
// Keep backticks and path separators attached to identifiers.
fn name_shapes(text: &str, params: &[String]) -> String {
    let mut out = String::new();
    let separators = [' ', '(', ')', '{', '}', '<', '>', ',', '.'];
    for part in text.split_inclusive(separators) {
        let token = part.trim_end_matches(separators);
        let name = token.strip_prefix('T').and_then(|i| i.parse::<usize>().ok()).and_then(|i| params.get(i));
        out.push_str(name.map_or(token, String::as_str));
        out.push_str(&part[token.len()..]);
    }
    out
}

fn prepare_body(scope: &mut st::Scope, name: &str) -> Result<(), String> {
    for var in &scope.vars {
        if var.shape.as_ref().is_some_and(|row| !row.is_concrete()) {
            return Err(format!("function `{name}`: omit the generic type annotation on variable `{}`", var.name));
        }
    }
    for item in &mut scope.items {
        match item {
            st::Item::Sub(child) => {
                // Absolute paths through this child would point into the caller.
                // Use internal labels that the DDP printer gives fresh local names.
                for (i, export) in child.exports.iter_mut().enumerate() {
                    if export.name.contains("::") {
                        export.name = format!("private:{i}");
                    }
                }
                prepare_body(child, name)?;
            }
            st::Item::Op(st::Node::HalfJoin { .. }) => {
                return Err(format!(
                    "function `{name}`: `half_join` uses the caller's timestamp order to decide which updates match. Move it to the caller."
                ));
            }
            st::Item::Op(st::Node::Linear { ops, .. }) => {
                for op in ops {
                    let reason = match op {
                        LinearOp::Lift => "`lift` adds a timestamp to each value",
                        LinearOp::JoinFunction(_) => {
                            "`join_function` must emit a timestamp for each update, including when used by `delay`"
                        }
                        _ => continue,
                    };
                    return Err(format!(
                        "function `{name}`: {reason}. Each enclosing loop adds a coordinate, so the signature cannot fix the timestamp width. Move the operator to the caller."
                    ));
                }
            }
            _ => {}
        }
    }
    Ok(())
}

impl Template {
    pub(super) fn instantiate(
        &self,
        path: &[String],
        args: &[(String, Expr)],
        wanted: &[PathKey],
        parent: &mut ScopeLower,
        work: &mut Pending,
    ) -> st::Scope {
        let mut child = self.root.clone();
        let func = &self.root.name;
        child.name = path.last().unwrap().clone();
        for (label, _) in args {
            assert!(child.imports.iter().any(|i| i.name == *label), "unknown input `{label}` to `{func}`");
        }
        for input in &mut child.imports {
            let (_, expr) = args
                .iter()
                .find(|(label, _)| *label == input.name)
                .unwrap_or_else(|| panic!("missing input `{}` to `{func}`", input.name));
            input.from = st::Source::Parent(parent.lower_expr(expr));
            input.shape = None;
        }
        // Several paths can name the same output. Keep the parent's slot order.
        child.exports.clear();
        for (key, slot) in wanted.iter().zip(export_slots(wanted, path)) {
            if slot == child.exports.len() {
                let mut export = self.root.exports.iter().find(|e| e.name == key.field).unwrap().clone();
                export.shape = None;
                child.exports.push(export);
            }
        }
        let mut indices = work.path.clone();
        indices.push(parent.items.len());
        work.calls.push((indices, path.join("::"), func.clone()));
        child
    }

    // Bind only parameters in the signature. An argument may itself be rigid
    // when checking a call inside another function.
    fn check_inputs(&self, at: &str, shapes: &ScopeShapes, caller: &[String]) -> Result<(), String> {
        let mut bindings = vec![None; self.params.len()];
        for (port, shape) in self.root.imports.iter().zip(&shapes.imports) {
            let here = format!("{at}, input `{}`", port.name);
            let actual = shape.as_ref().ok_or_else(|| format!("{here}: cannot infer the argument shape"))?;
            let expected = port.shape.as_ref().unwrap();
            match_shape(expected, &actual.row, &self.params, caller, &mut bindings).map_err(|e| format!("{here}: {e}"))?;
            // The definition was checked with `int` diffs, and an input cannot declare others.
            if actual.diff != Shape::Int { return Err(format!("{here}: expected diff {}, got {}", Shape::Int, actual.diff)); }
        }
        if let Some(i) = bindings.iter().position(Option::is_none) {
            return Err(format!("{at}: parameter `{}` does not occur in any input", self.params[i]));
        }
        Ok(())
    }
}

fn match_shape<'a>(
    formal: &Shape,
    actual: &'a Shape,
    params: &[String],
    caller: &[String],
    bound: &mut [Option<&'a Shape>],
) -> Result<(), String> {
    match (formal, actual) {
        (Shape::Opaque(i), _) => match bound[*i] {
            Some(old) if old != actual => {
                return Err(format!(
                    "parameter `{}` was {}, got {}",
                    params[*i],
                    name_shapes(&old.to_string(), caller),
                    name_shapes(&actual.to_string(), caller)
                ))
            }
            _ => bound[*i] = Some(actual),
        },
        (Shape::List(a), Shape::List(b)) => match_shape(a, b, params, caller, bound)?,
        (Shape::Prod(a), Shape::Prod(b)) | (Shape::Sum(a), Shape::Sum(b)) if a.len() == b.len() => {
            for (x, y) in a.iter().zip(b) {
                match_shape(x, y, params, caller, bound)?;
            }
        }
        _ if formal == actual => (),
        _ => {
            return Err(format!(
                "expected {}, got {}",
                name_shapes(&formal.to_string(), params),
                name_shapes(&actual.to_string(), caller)
            ))
        }
    }
    Ok(())
}

impl Pending {
    pub(super) fn is_empty(&self) -> bool { self.calls.is_empty() && self.lets.is_empty() }

    pub(super) fn check(&self, funcs: &Functions, shapes: &ScopeShapes, problems: &shapes::Problems, caller: &[String]) -> Result<(), String> {
        for (path, name, value, declared) in &self.lets {
            match shapes.at(path).of(value) {
                Some(actual) if actual.row != *declared => return Err(format!("`{name}` is declared {} but is {}",
                    name_shapes(&declared.to_string(), caller), name_shapes(&actual.row.to_string(), caller))),
                // Later checks report conflicts, but a load may yet settle what is only unknown.
                None if problems.conflicts.is_empty() => return Err(format!("cannot check the shape of `{name}`: {}", problems.unknown.join("; "))),
                _ => {}
            }
        }
        for (path, name, func) in &self.calls {
            funcs[func].check_inputs(&format!("call `{name}` to `{func}`"), shapes.at(path), caller)?;
        }
        Ok(())
    }
}

// The IR uses positional references, so scope names matter only in print.
// Give private scopes unambiguous names for the printed plan.
pub(super) fn avoid_shadowing(scope: &mut st::Scope, visible: &mut HashSet<String>) {
    let mut used: HashSet<_> = scope
        .names
        .iter()
        .map(|(n, _)| n.clone())
        .chain(scope.vars.iter().map(|v| v.name.clone()))
        .chain(scope.items.iter().filter_map(|item| match item {
            st::Item::Sub(c) => Some(c.name.clone()),
            _ => None,
        }))
        .collect();
    let mut local = Vec::new();
    for (item, label) in scope.items.iter_mut().zip(&mut scope.labels) {
        let st::Item::Sub(child) = item else { continue };
        if visible.contains(&child.name) {
            let base = &child.name;
            let name = (2..)
                .map(|i| format!("{base}_{i}"))
                .find(|n| !visible.contains(n) && !used.contains(n) && !scope.exports.iter().any(|e| e.name == *n))
                .unwrap();
            used.insert(name.clone());
            child.name = name.clone();
            *label = name;
        }
        visible.insert(child.name.clone());
        local.push(child.name.clone());
    }
    for item in &mut scope.items {
        if let st::Item::Sub(child) = item {
            avoid_shadowing(child, visible);
        }
    }
    for name in local {
        visible.remove(&name);
    }
}
