//! Reduce sugar and composition. Every reducer denotes a lambda over `(key, vals)`;
//! `vals` is nonempty, ordered, and holds `(value, nonzero diff)` pairs.

use crate::ir::{Lambda, Reducer};
use crate::lambda::Projection;

/// Distinct after its input has been keyed by the whole record.
pub(crate) fn unit_distinct() -> Lambda {
    Lambda::new("let (_, vals) = input in vals map (((), _) -> ((), 1))".into(), &corgi::Scope::default())
}

/// A fragment test's key set: `()` with diff 1 for each key that has values. `val` is the test's
/// value pattern, all wildcards, which the reduce checks the tested value against.
pub(crate) fn key_set(val: &str) -> Lambda {
    Lambda::new(format!("let (k, vals : List(({val}, int))) = input in ((), 1) enlist"), &corgi::Scope::default())
}

/// A reduce sugar whose lowering waits for its input's shape.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ByShape {
    /// Keyed by the whole record, so that a key's values are not read together.
    Distinct,
    /// Values projected away, so that a key's values are not read together.
    Count,
}

/// Finish lowering distinct and count once the tree's shapes are known. A unit-valued input
/// needs no projection. Otherwise distinct writes the record key and its inverse into the IR, and
/// count writes the projection to a unit value, where arrangements, projections and readers
/// can see them. Insert required arrangements as each consumer is emitted,
/// once the final node of each producer is known.
pub(crate) fn finish_lowering(
    scope: &mut crate::scope_ir::Scope,
    shapes: &crate::shapes::ScopeShapes,
    pending: &std::collections::HashMap<Vec<String>, Vec<(usize, ByShape)>>,
    path: &mut Vec<String>,
    parent: Option<(&[crate::scope_ir::Item], &[bool])>,
) {
    use crate::scope_ir::{self, Access, Item, Node, Ref};
    use crate::ir::LinearOp;
    let imports = scope.import_indexes(parent);
    let sites = pending.get(path).map_or(&[][..], Vec::as_slice);
    let mut sites = sites.iter().copied().peekable();
    let mut remap = Vec::new();
    let mut items = Vec::new();
    let mut labels = Vec::new();
    let remap_ref = |r: &mut Ref, remap: &[usize]| {
        if let Ref::Local(i) | Ref::ChildExport(i, _) = r { *i = remap[*i]; }
    };
    for (i, mut item) in std::mem::take(&mut scope.items).into_iter().enumerate() {
        let site = if sites.peek().map(|s| s.0) == Some(i) { sites.next().map(|s| s.1) } else { None };
        // Whether the reduce's values are not unit: count then drops them, and distinct keys by the whole record.
        let valued = site.is_some() && match &item {
            Item::Op(Node::Reduce { input, .. }) => !shapes.of(input).is_some_and(|s| s.val == corgi::Shape::Unit),
            _ => false,
        };
        // Child imports must name the final producers after shape expansion.
        item.for_each_ref(|r| remap_ref(r, &remap));
        if let Item::Sub(child) = &mut item {
            let crate::shapes::ItemShapes::Sub(shapes) = &shapes.items[i] else { unreachable!() };
            path.push(child.name.clone());
            finish_lowering(child, shapes, pending, path, Some((&items, &imports)));
            path.pop();
        }
        let mut push = |mut node: Node| {
            // Distinct can replace a Reduce with a map back from the record key.
            // Check consumers after remapping, when their actual input is known.
            for (input, access) in node.inputs_mut() {
                if access == Access::Index && !scope_ir::indexed(&items, &imports, input) {
                    let r = Ref::Local(items.len());
                    items.push(Item::Op(Node::Arrange(input.clone())));
                    labels.push(scope.labels[i].clone());
                    *input = r;
                }
            }
            let r = Ref::Local(items.len());
            items.push(Item::Op(node));
            labels.push(scope.labels[i].clone());
            r
        };
        if site == Some(ByShape::Count) {
            let Item::Op(Node::Reduce { input, reducer, limit }) = item else { unreachable!() };
            let input = if valued {
                push(Node::Linear { input, ops: vec![LinearOp::Project(Lambda::new("let (k, _) = input in (k, ())".into(), &corgi::Scope::default()))] })
            } else { input };
            push(Node::Reduce { input, reducer, limit });
        } else if site == Some(ByShape::Distinct) {
            let Item::Op(Node::Reduce { input, .. }) = item else { unreachable!() };
            let input = if valued {
                push(Node::Linear { input, ops: vec![LinearOp::Project(Lambda::new("let (k, v) = input in ((k, v), ())".into(), &corgi::Scope::default()))] })
            } else { input };
            // Both paths now have unit values: either they were known to be unit,
            // or the map above keyed the collection by its whole record.
            let reducer = Reducer::Expr(unit_distinct());
            let output = push(Node::Reduce { input, reducer, limit: None });
            if valued {
                push(Node::Linear { input: output, ops: vec![LinearOp::Project(Lambda::new("let (kv, ()) = input in kv".into(), &corgi::Scope::default()))] });
            }
        } else if let Item::Op(node) = item {
            push(node);
        } else {
            items.push(item);
            labels.push(scope.labels[i].clone());
        }
        remap.push(items.len() - 1);
    }
    for bind in &mut scope.binds { remap_ref(&mut bind.value, &remap); }
    for export in &mut scope.exports { remap_ref(&mut export.value, &remap); }
    for (_, value) in &mut scope.names { remap_ref(value, &remap); }
    scope.items = items;
    scope.labels = labels;
}

impl crate::parse::Reducer {
    /// The definitions of the four sugars. Empty keys are suppressed by reduce itself.
    pub(crate) fn lambda(&self) -> Lambda {
        let body = match self {
            // Lowered with a limit of one, so `vals` holds just the least value.
            Self::Min => "let first = vals head in (first.0, 1) enlist",
            Self::Distinct => "vals map ((v, _) -> (v, 1))",
            Self::Count => "let diffs = vals map ((_, d) -> d) in let n = diffs fold_add in (n, (n, 1)) enlist filter",
            Self::Collect => "let lists = vals map ((v, d) -> (v, (0, d) range) cap_list map ((v, _) -> v)) in let flat = lists flatten in (flat, 1) enlist",
            Self::Expr(lambda, _) => return lambda.clone(),
        };
        Lambda::new(format!("let (_, vals) = input in {body}"), &corgi::Scope::default())
    }

    /// How many of each key's first values the lambda is handed: one for `min`, all for the other
    /// sugars, and what `reduce(limit k, …)` says.
    pub(crate) fn limit(&self) -> Option<usize> {
        match self {
            Self::Min => Some(1),
            Self::Distinct | Self::Count | Self::Collect => None,
            Self::Expr(_, limit) => *limit,
        }
    }
}

impl Reducer {
    pub(crate) fn lambda(&self) -> Lambda {
        let Self::Expr(lambda) = self;
        lambda.clone()
    }

    /// Apply a projection to each output value, preserving its diff and the grouping key.
    pub(crate) fn project(&self, projection: &Projection, key: &corgi::Shape, val: &corgi::Shape, diff: &corgi::Shape) -> Self {
        let base = self.lambda();
        let mut composed = Lambda::compose("arg", &[(&base, "arg".into())], |names| {
            format!("{} map ((_value, _diff) -> ({}, _diff))", names[0], projection.text("_value"))
        });
        // Accept the graph printer's spelling only when reparsing gives the same graph
        // compiled at this input type, which proves and removes the patterns in either
        // spelling. Then keep the spelling's graph, as reparsing it would build: lambdas
        // equal as printed stay equal in the plan, so structural merging sees them.
        let input = corgi::Shape::Prod(vec![key.clone(), corgi::Shape::List(Box::new(corgi::Shape::Prod(vec![val.clone(), diff.clone()])))]);
        let spelling = (|| {
            let printed = crate::lambda::print::print_composed(&composed, &input);
            if printed.fallback { return None; }
            let (pattern, body) = printed.text.split_once(" -> ")?;
            let src = format!("let {pattern} = input in {body}");
            let mut words = crate::lambda::base_scope();
            for f in crate::lambda::registered() { words.word(f.name(), crate::lambda::function_word(&f)).ok()?; }
            let parsed = corgi::parse_ml_in(&src, &words).ok()?;
            let graph = composed.graph().ok()?;
            if corgi::compile(parsed.clone(), &input).ok()?.graph()
                != corgi::compile(graph.as_ref().clone(), &input).ok()?.graph() { return None; }
            Some((src, parsed))
        })();
        if let Some((src, parsed)) = spelling {
            composed.src = src;
            composed.graph = Ok(std::sync::Arc::new(parsed));
        }
        Self::Expr(composed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::parse::Reducer as Sugar;
    use corgi::{Heap, Shape};

    #[test]
    fn composed_spelling_is_its_own_graph() {
        let base = Sugar::Min.lambda();
        let projection = Projection::Tuple(vec![Projection::Unit, Projection::Field(vec![1])]);
        let mechanical = Lambda::compose("arg", &[(&base, "arg".into())], |names| {
            format!("{} map ((_value, _diff) -> ({}, _diff))", names[0], projection.text("_value"))
        });
        let Reducer::Expr(readable) = Reducer::Expr(base).project(&projection, &Shape::Int, &Shape::Prod(vec![Shape::Int, Shape::Int]), &Shape::Int);
        assert!(!readable.src.contains("_call0"), "{}", readable.src);
        assert!(readable.src.contains("head"));
        let parsed = Lambda::new(readable.src.clone(), &corgi::Scope::default());
        assert_eq!(readable.graph().unwrap(), parsed.graph().unwrap());
        let val = Shape::Prod(vec![Shape::Int, Shape::Int]);
        assert_eq!(crate::lambda::compile_reduce(&readable, &Shape::Int, &val, &Shape::Int).unwrap().0.graph(),
            crate::lambda::compile_reduce(&mechanical, &Shape::Int, &val, &Shape::Int).unwrap().0.graph());
        // The known input type also proves authored nested pattern checks.
        let base = Lambda::new("let ((k, _), vals) = input in (vals head.0, 1) enlist".into(), &corgi::Scope::default());
        let Reducer::Expr(kept) = Reducer::Expr(base).project(&projection, &Shape::Prod(vec![Shape::Int, Shape::Int]), &Shape::Prod(vec![Shape::Int, Shape::Int]), &Shape::Int);
        assert!(!kept.src.contains("_call0"), "{}", kept.src);
        let parsed = Lambda::new(kept.src.clone(), &corgi::Scope::default());
        assert_eq!(crate::lambda::compile_reduce(&kept, &val, &val, &Shape::Int).unwrap().0.graph(),
            crate::lambda::compile_reduce(&parsed, &val, &val, &Shape::Int).unwrap().0.graph());
    }

    #[test]
    fn definitions_and_projections_round_trip() {
        let shape = Shape::Prod(vec![Shape::Int, Shape::Int]);
        for sugar in [Sugar::Min, Sugar::Distinct, Sugar::Count, Sugar::Collect] {
            let lambda = sugar.lambda();
            crate::lambda::compile_reduce(&lambda, &Shape::Int, &shape, &Shape::Int).unwrap();
            let projection = if matches!(sugar, Sugar::Min | Sugar::Distinct) {
                Projection::Tuple(vec![Projection::Unit, Projection::Field(vec![1])])
            } else { Projection::Unit };
            let Reducer::Expr(lambda) = Reducer::Expr(sugar.lambda()).project(&projection, &Shape::Int, &shape, &Shape::Int);
            let reparsed = Lambda::new(lambda.src.clone(), &corgi::Scope::default());
            let (running, _) = crate::lambda::compile_reduce(&lambda, &Shape::Int, &shape, &Shape::Int).unwrap();
            let (printed, _) = crate::lambda::compile_reduce(&reparsed, &Shape::Int, &shape, &Shape::Int).unwrap();
            assert_eq!(running.graph(), printed.graph(), "{sugar:?}: {}", lambda.src);
            // The spelling emitted by ddir-plan is already valid DDP. Replanning it
            // must not add a mask to the output that was narrowed in the expression.
            let text = format!("output \"out\" = input 0 : (int, (int, int)) | reduce(input -> {});", lambda.src);
            let mut program = crate::lower::lower_tree(crate::parse::pipe::parse(&text));
            crate::passes::optimize(&mut program);
            assert_eq!(crate::passes::projection::pushdown(&mut program, &|_| None).unwrap(), 0);
        }
        // Nonempty input with zero total count emits nothing; a negative total is retained.
        let lambda = crate::lambda::compile_reduce(&Sugar::Count.lambda(), &Shape::Int, &Shape::Int, &Shape::Int).unwrap().0.graph().clone();
        let mut h = Heap::new();
        let k = h.i64(vec![1,2]);
        let v = h.i64(vec![10,20,30]);
        let d = h.i64(vec![1,-1,-2]);
        let pairs = h.prod([v,d]);
        let lists = h.list_from_ends(vec![2,3], pairs).unwrap();
        let input = h.prod([k, lists]);
        let output = h.eval(&lambda, input).unwrap();
        let (bounds, values) = h.split_list(output);
        assert!(bounds.ends().eq([0, 1]));
        let (v,d) = h.unpair(values);
        assert_eq!(&*h.ints(&v), &[-2]);
        assert_eq!(&*h.ints(&d), &[1]);
    }

}
