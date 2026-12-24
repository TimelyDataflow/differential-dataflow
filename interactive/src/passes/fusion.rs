//! Independent fusion of key-preserving value projections into reductions.
use crate::scope_ir::{self as st, Item, Node, Ref};
use crate::shapes::{self, ItemShapes, ScopeShapes};
use crate::{ir::LinearOp, lambda::Projection, level::Level};
use corgi::Shape;

/// Independently fold key-preserving value projections into single-reader
/// reductions. This can make the reduction's index available to the reader.
/// The preparation schedule never invokes this as part of field demand.
pub fn reduce_maps(
    program: &mut st::Program,
    source: &dyn Fn(&st::Source) -> Option<st::RowShape>,
) -> usize {
    let (types, problems) = shapes::infer(program, source);
    if !problems.conflicts.is_empty() || !problems.unknown.is_empty() {
        return 0;
    }
    let mut candidate = program.clone();
    let count = fuse_reduce_maps(
        &mut candidate.root,
        &types,
        Level::root(program.root_width()),
    );
    if count == 0 {
        return 0;
    }
    let (checked, problems) = shapes::infer(&candidate, source);
    if !problems.conflicts.is_empty()
        || !problems.unknown.is_empty()
        || checked.exports != types.exports
    {
        return 0;
    }
    *program = candidate;
    count
}

/// Fuse value maps. A shared reduction, a
/// changed key, or a map that computes anything beyond tuple wiring is left alone.
fn fuse_reduce_maps(scope: &mut st::Scope, shapes: &ScopeShapes, level: Level) -> usize {
    let mut dead = vec![false; scope.items.len()];
    let mut changed = 0;
    let mut counts = super::structural::use_counts(scope, &dead);
    // Resolve removed maps in dependency order. Update all consumers once.
    let mut remap: Vec<_> = (0..scope.items.len()).collect();
    for i in 0..scope.items.len() {
        if let (Item::Sub(child), ItemShapes::Sub(shapes)) = (&mut scope.items[i], &shapes.items[i])
        {
            changed += fuse_reduce_maps(child, shapes, level.enter(child.kind));
        }
        let Item::Op(Node::Linear {
            input: Ref::Local(j),
            ops,
        }) = &scope.items[i]
        else {
            continue;
        };
        let original = *j;
        let j = remap[original];
        if counts[j] != 1 || !matches!(&scope.items[j], Item::Op(Node::Reduce { .. })) {
            continue;
        }
        let Some(shape) = shapes.of(&Ref::Local(original)) else {
            continue;
        };
        let Ok(steps) = shapes::linear_shapes(ops, shape.key.clone(), shape.val.clone(), level)
        else {
            continue;
        };
        let mut projections = Vec::new();
        for (op, (key, val)) in ops.iter().zip(&steps) {
            let LinearOp::Project(lambda) = op else { break };
            let Some(projection) =
                Projection::of(lambda, &Shape::Prod(vec![key.clone(), val.clone()]))
                    .and_then(|p| p.value(key, val))
            else {
                break;
            };
            projections.push(projection);
        }
        if projections.is_empty() {
            continue;
        }
        let Item::Op(Node::Reduce { input, reducer, .. }) = &mut scope.items[j] else {
            unreachable!()
        };
        let Some(shape) = shapes.of(input) else {
            continue;
        };
        for projection in &projections {
            *reducer = reducer.project(projection, &shape.key, &shape.val, &shape.diff);
        }
        changed += projections.len();
        let Item::Op(Node::Linear { ops, .. }) = &mut scope.items[i] else {
            unreachable!()
        };
        ops.drain(..projections.len());
        if ops.is_empty() {
            dead[i] = true;
            remap[i] = j;
            counts[j] = counts[i];
        }
    }
    scope.for_each_ref(|r| {
        if let Ref::Local(i) = r {
            *i = remap[*i];
        }
    });
    super::structural::compact(scope, &dead);
    changed
}
