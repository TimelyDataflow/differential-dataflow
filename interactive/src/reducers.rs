//! Reduce sugar and composition. Every reducer denotes a lambda over `(key, vals)`;
//! `vals` is nonempty, ordered, and holds `(value, nonzero diff)` pairs.

use crate::ir::{Lambda, Reducer};
use crate::lambda::Projection;

/// A fragment test's key set: `()` with diff 1 for each key that has values. `val` is the test's
/// value pattern, all wildcards, which the reduce checks the tested value against.
pub(crate) fn key_set(val: &str) -> Lambda {
    Lambda::new(format!("let (k, vals : List(({val}, int))) = input in ((), 1) enlist"), &corgi::Scope::default())
}

/// `distinct` and `count` group whole rows. Lowering makes a row the key, with a unit value, before
/// the reduce. After the reduce of a `distinct`, it makes the key the row again.
pub(crate) fn whole_row_key() -> Lambda { Lambda::new("let x = input in (x, ())".into(), &corgi::Scope::default()) }
pub(crate) fn whole_row() -> Lambda { Lambda::new("let (x, ()) = input in x".into(), &corgi::Scope::default()) }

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
        assert_eq!(crate::lambda::compile_reduce(&readable, &Shape::Int, &val, &Shape::Int).unwrap().graph(),
            crate::lambda::compile_reduce(&mechanical, &Shape::Int, &val, &Shape::Int).unwrap().graph());
        // The known input type also proves authored nested pattern checks.
        let base = Lambda::new("let ((k, _), vals) = input in (vals head.0, 1) enlist".into(), &corgi::Scope::default());
        let Reducer::Expr(kept) = Reducer::Expr(base).project(&projection, &Shape::Prod(vec![Shape::Int, Shape::Int]), &Shape::Prod(vec![Shape::Int, Shape::Int]), &Shape::Int);
        assert!(!kept.src.contains("_call0"), "{}", kept.src);
        let parsed = Lambda::new(kept.src.clone(), &corgi::Scope::default());
        assert_eq!(crate::lambda::compile_reduce(&kept, &val, &val, &Shape::Int).unwrap().graph(),
            crate::lambda::compile_reduce(&parsed, &val, &val, &Shape::Int).unwrap().graph());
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
            let running = crate::lambda::compile_reduce(&lambda, &Shape::Int, &shape, &Shape::Int).unwrap();
            let printed = crate::lambda::compile_reduce(&reparsed, &Shape::Int, &shape, &Shape::Int).unwrap();
            assert_eq!(running.graph(), printed.graph(), "{sugar:?}: {}", lambda.src);
            // The spelling emitted by ddir-plan is already valid DDP. Replanning it
            // must not add a mask to the output that was narrowed in the expression.
            let text = format!("output \"out\" = input 0 : (int, (int, int)) | reduce(input -> {});", lambda.src);
            let mut program = crate::lower::lower_tree(crate::parse::pipe::parse(&text));
            crate::passes::optimize(&mut program);
            assert_eq!(crate::passes::projection::pushdown(&mut program, &|_| None).unwrap(), 0);
        }
        // Nonempty input with zero total count emits nothing; a negative total is retained.
        let lambda = crate::lambda::compile_reduce(&Sugar::Count.lambda(), &Shape::Int, &Shape::Int, &Shape::Int).unwrap().graph().clone();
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
