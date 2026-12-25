//! Local, shape-preserving rewrites over the scope tree.

use corgi::{Graph, NodeRef, NumOp, Op, Shape};
use crate::ir::{Lambda, LinearOp};
use crate::level::Level;
use crate::lambda::{normalize::canonical, print::Names, Projection};
use crate::scope_ir::{Import, Item, Node, Ref, Scope, Source};
use crate::shapes::{ItemShapes, ScopeShapes};

/// Compose adjacent maps, remove identity maps, and cancel adjacent negations.
/// Structural fusion has already respected shared edges. No other operator is crossed.
pub(super) fn canonical_linear(scope: &mut Scope, shapes: &ScopeShapes, level: Level) -> usize {
    let mut changed = 0;
    for (item, shape) in scope.items.iter_mut().zip(&shapes.items) {
        match (item, shape) {
            (Item::Sub(child), ItemShapes::Sub(shapes)) => changed += canonical_linear(child, shapes, level.enter(child.kind)),
            (Item::Op(Node::Linear { input, ops }), _) => {
                let steps = shapes.of(input).and_then(|s| {
                    crate::shapes::linear_shapes(ops, s.row, level).ok()
                });
                let mut pending = Vec::new();
                for (i, op) in std::mem::take(ops).into_iter().enumerate() {
                    let input = steps.as_ref().map(|s| s[i].clone());
                    if matches!(op, LinearOp::Negate) && matches!(pending.last(), Some((LinearOp::Negate, _))) {
                        pending.pop();
                        changed += 1;
                    } else if matches!((&op, &input), (LinearOp::Project(map), Some(input)) if identity(map, input)) {
                        changed += 1;
                    } else { pending.push((op, input)); }
                }
                let mut result: Vec<(LinearOp, Option<Shape>)> = Vec::new();
                let mut pending = pending.into_iter().peekable();
                while let Some((op, input)) = pending.next() {
                    if !matches!(op, LinearOp::Project(_)) || input.is_none() {
                        result.push((op, input));
                        continue;
                    }
                    let mut run = vec![(op, input)];
                    while matches!(pending.peek(), Some((LinearOp::Project(_), Some(_)))) {
                        run.push(pending.next().unwrap());
                    }
                    if run.len() > 16 {
                        let maps: Vec<_> = run.iter().map(|(op, _)| {
                            let LinearOp::Project(map) = op else { unreachable!() }; map
                        }).collect();
                        let start = run[0].1.as_ref().unwrap();
                        if let Some(composed) = compose_run(&maps, start) {
                            if !identity(&composed, start) {
                                result.push((LinearOp::Project(composed), Some(start.clone())));
                            }
                            changed += 1;
                            continue;
                        }
                        // Preserve the pairwise fallback at unsupported scalar kernels.
                        // Supported runs take the single composition above.
                    }
                    for (op, input) in run {
                        if let (LinearOp::Project(map), Some(_)) = (&op, &input) {
                            if let Some((LinearOp::Project(first), Some(start))) = result.last() {
                                if let Some(composed) = compose_run(&[first, map], start) {
                                    let start = start.clone();
                                    result.pop();
                                    if !identity(&composed, &start) {
                                        result.push((LinearOp::Project(composed), Some(start)));
                                    }
                                    changed += 1;
                                    continue;
                                }
                            }
                        }
                        result.push((op, input));
                    }
                }
                *ops = result.into_iter().map(|(op, _)| op).collect();
            }
            _ => {}
        }
    }
    // An empty chain is an alias. Redirect its readers, including names and exports.
    let mut dead = vec![false; scope.items.len()];
    let mut remap: Vec<_> = (0..scope.items.len()).map(Ref::Local).collect();
    for i in 0..scope.items.len() {
        if let Item::Op(Node::Linear { input, ops }) = &scope.items[i] {
            if ops.is_empty() {
                remap[i] = if let Ref::Local(j) = input { remap[*j].clone() } else { input.clone() };
                dead[i] = true;
                changed += 1;
            }
        }
    }
    scope.for_each_ref(|r| if let Ref::Local(i) = r { *r = remap[*i].clone(); });
    super::structural::compact(scope, &dead);
    changed
}

/// Where one map undoes another, read what the first one reads. Fusion does this for a first map
/// with one reader. With several, or one in a child scope, the first map stays for the others, and
/// `map(x -> (x, ()))` after a `distinct` still finds the index the `distinct` has.
pub(super) fn undo_shared(scope: &mut Scope, shapes: &ScopeShapes) -> usize { undo(scope, shapes, &[]) }

/// `entered` gives, for an import whose value is a map in the parent, that map, its input as an
/// import, and the shape of that input.
fn undo(scope: &mut Scope, shapes: &ScopeShapes, entered: &[Option<(Ref, Lambda, Shape)>]) -> usize {
    let mut changed = 0;
    let mut remap: Vec<_> = (0..scope.items.len()).map(Ref::Local).collect();
    for i in 0..scope.items.len() {
        let map = |r: &Ref| match r {
            Ref::Local(i) => match &scope.items[*i] {
                Item::Op(Node::Linear { input, ops }) => match ops.as_slice() {
                    [LinearOp::Project(map)] => Some((input.clone(), map.clone(), shapes.of(input)?.row)),
                    _ => None,
                },
                _ => None,
            },
            Ref::Import(k) => entered.get(*k)?.clone(),
            Ref::Var(_) | Ref::ChildExport(..) => None,
        };
        if let Item::Sub(child) = &scope.items[i] {
            let maps: Vec<_> = child.imports.iter().map(|import| match &import.from { Source::Parent(r) => map(r), _ => None }).collect();
            let (Item::Sub(child), ItemShapes::Sub(inner)) = (&mut scope.items[i], &shapes.items[i]) else { unreachable!("a scope's shapes are a scope's") };
            let before = child.imports.len();
            let entered: Vec<_> = maps.into_iter().enumerate().map(|(k, map)| map.map(|(input, map, row)| {
                child.imports.push(Import { name: child.imports[k].name.clone(), from: Source::Parent(input), shape: None });
                (Ref::Import(child.imports.len() - 1), map, row)
            })).collect();
            changed += undo(child, inner, &entered);
            // Keep only the inputs that some reader now uses.
            let mut used = vec![false; child.imports.len()];
            child.for_each_ref(|r| if let Ref::Import(k) = r { used[*k] = true; });
            for k in (before..used.len()).rev().filter(|k| !used[*k]) {
                child.imports.remove(k);
                child.for_each_ref(|r| if let Ref::Import(j) = r { if *j > k { *j -= 1; } });
            }
            continue;
        }
        let Some((read, second, _)) = map(&Ref::Local(i)) else { continue };
        let Some((source, first, row)) = map(&read) else { continue };
        if compose_run(&[&first, &second], &row).is_some_and(|both| identity(&both, &row)) {
            remap[i] = if let Ref::Local(k) = source { remap[k].clone() } else { source };
            changed += 1;
        }
    }
    scope.for_each_ref(|r| if let Ref::Local(i) = r { *r = remap[*i].clone(); });
    let dead: Vec<_> = remap.iter().enumerate().map(|(i, r)| *r != Ref::Local(i)).collect();
    super::structural::compact(scope, &dead);
    changed
}

/// `lambda` simplified over `input`, and written out again with these names for the parts it reads.
/// `None` if the printer cannot write it exactly.
pub(super) fn respell(lambda: &Lambda, input: &Shape, names: &Names) -> Option<Lambda> { compose_named(&[lambda], input, names) }

fn compose_run(maps: &[&Lambda], input: &Shape) -> Option<Lambda> {
    // The first map's names are for the same rows, so they still fit.
    compose_named(maps, input, &crate::lambda::print::pattern_names(&maps[0].src))
}

fn compose_named(maps: &[&Lambda], input: &Shape, names: &Names) -> Option<Lambda> {
    let mut builder = corgi::Builder::default();
    let mut output_id = builder.input();
    let mut output = input.clone();
    for map in maps {
        let graph = map.graph().ok()?;
        output = corgi::shape_of(graph, &output).ok()?;
        output_id = builder.graft(graph, output_id);
    }
    let graph = builder.finish(output_id);
    let mut composed = Lambda { src: String::new(), graph: Ok(std::sync::Arc::new(graph)), added_by: None };
    let graph = composed.graph().ok()?;
    let graph = canonical(graph, input).ok()?;
    if corgi::shape_of(&graph, input).ok()? != output { return None; }
    composed.graph = Ok(std::sync::Arc::new(graph));
    // The graph is authoritative. Keep a readable spelling only if it reparses to the
    // same checked graph. Unsupported kernels leave the original pair alone.
    let printed = crate::lambda::print::print_reusing(&composed, input, names);
    if printed.fallback { return None; }
    let (pattern, body) = printed.text.split_once(" -> ")?;
    let src = format!("let {pattern} = input in {body}");
    let mut words = crate::lambda::base_scope();
    for f in crate::lambda::registered() { words.word(f.name(), crate::lambda::function_word(&f)).ok()?; }
    let parsed = corgi::parse_ml_in(&src, &words).ok()?;
    if corgi::shape_of(&parsed, input).ok()? != output { return None; }
    // The printer spells the compiled graph, which corgi can simplify further than `canonical`
    // does: a tuple rebuilt from every field of its input reads the input, inside a match arm too.
    // Accept such a spelling when it compiles to the same graph at this input type, as
    // `Reducer::project` does.
    if canonical(&parsed, input).ok()? != **composed.graph().ok()?
        && corgi::compile(parsed.clone(), input).ok()?.graph() != corgi::compile(composed.graph().ok()?.as_ref().clone(), input).ok()?.graph() { return None; }
    composed.src = src;
    // Retain the surface pattern checks after proving graph equality without them.
    // This keeps serialization and exact plan round trips faithful to the new graph.
    composed.graph = Ok(std::sync::Arc::new(corgi::optimize(&parsed)));
    #[cfg(test)]
    check_maps(maps, Some(&composed), input);
    Some(composed)
}

/// Prove identity by tuple wiring at the checked shape, including reconstructed products
/// and unit fields. Arithmetic identities and source-text guesses are not proofs here.
fn identity(lambda: &Lambda, input: &Shape) -> bool {
    let result = (|| {
        let graph = lambda.graph().ok()?;
        if corgi::shape_of(graph, input).ok()? != *input { return None; }
        let graph = canonical(graph, input).ok()?;
        let projection = wiring(&graph)?;
        Some(projection.expanded(input)? == Projection::Field(Vec::new()).expanded(input)?)
    })().unwrap_or(false);
    #[cfg(test)]
    if result { check_maps(&[lambda], None, input); }
    result
}

/// Whether `lambda` computes nothing, and only gives fields of its input.
pub(super) fn moves_fields(lambda: &Lambda, input: &Shape) -> bool {
    lambda.graph().ok().and_then(|graph| canonical(graph, input).ok()).is_some_and(|graph| wiring(&graph).is_some())
}

fn wiring(graph: &Graph<NumOp>) -> Option<Projection> {
    let mut values: Vec<Projection> = Vec::new();
    for node in graph.nodes() {
        values.push(match node {
            NodeRef::Input => Projection::Field(Vec::new()),
            NodeRef::Tuple(fields) => Projection::Tuple(fields.iter().map(|&i| values[i].clone()).collect()),
            NodeRef::Op(NumOp::Core(Op::Field(field)), i) => values[i].field(*field)?,
            NodeRef::Op(NumOp::Core(Op::Unit), _) => Projection::Unit,
            _ => return None,
        });
    }
    Some(values[graph.output()].clone())
}

/// Evaluate the original sequence, not an optimized composition of it. This runs for
/// every accepted rewrite in unit tests.
#[cfg(test)]
fn check_maps(before: &[&Lambda], after: Option<&Lambda>, shape: &Shape) {
    let mut seed = 0x5eed_d1ff_c0de_2026;
    for rows in [0, 1, 17, 64] {
        let mut h = corgi::Heap::new();
        let input = crate::lambda::print::generated(&mut h, shape, rows, &mut seed);
        let mut a = h.share(&input);
        for lambda in before { a = h.eval(lambda.graph().unwrap(), a).unwrap(); }
        let b = match after {
            Some(lambda) => h.eval(lambda.graph().unwrap(), input).unwrap(),
            None => input,
        };
        assert_eq!(h.rows(&a), h.rows(&b));
        let indices: Vec<_> = (0..h.rows(&a)).collect();
        if let Some(row) = h.equal_idx(&a, &b, &indices, &indices).iter().position(|&d| d != 0) {
            panic!("map rewrite differs at row {row} in a {rows}-row batch: {before:?} -> {after:?}");
        }
    }
}

#[cfg(test)]
#[path = "tests.rs"]
mod tests;
