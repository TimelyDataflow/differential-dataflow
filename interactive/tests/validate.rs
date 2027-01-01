//! `validate` names what is wrong with a program, and install and the planner agree with it.
//! `src/validate.rs` has the sweep that damages real programs at random.

use std::panic::{catch_unwind, AssertUnwindSafe};

use interactive::ir::LinearOp;
use interactive::passes::Config;
use interactive::scope_ir::*;
use interactive::server::Server;
use interactive::validate::validate;
use interactive::{lower, parse};

const PROGRAM: &str = r#"
    feed 0 as edges : (int, int);
    let nodes = edges | map((a, _) -> (a, ())) | distinct;
    reach: {
        var seen : (int, ());
        let next = seen | join(::edges, (_, (_, dst)) -> (dst, ()));
        set seen = ::nodes + next | distinct;
    }
    output reached = reach::seen;
    output low = edges | lift | half_join(edges, 1, (k, ((_, v), t)) -> (k, (v, t))) | min;
"#;

fn lowered(text: &str) -> Program { lower::lower_tree(parse::pipe::parse(text)) }

fn child(p: &mut Program) -> &mut Scope {
    p.root.items.iter_mut().find_map(|i| match i { Item::Sub(s) => Some(s), _ => None }).unwrap()
}

fn op(s: &mut Scope, want: impl Fn(&Node) -> bool) -> &mut Node {
    s.items.iter_mut().find_map(|i| match i { Item::Op(n) if want(n) => Some(n), _ => None }).unwrap()
}

fn is_reduce(n: &Node) -> bool { matches!(n, Node::Reduce { .. }) }

/// Install under `config`. The inner result is install's; the outer is an error if it panicked.
fn install(p: &Program, config: Config) -> Result<Result<(), String>, String> {
    let p = p.clone();
    catch_unwind(AssertUnwindSafe(|| timely::execute_directly(move |worker| {
        let mut server = Server::new();
        server.set_passes(config);
        let before = worker.next_dataflow_index();
        let result = server.install(worker, "p", &p);
        if result.is_err() {
            assert_eq!(worker.next_dataflow_index(), before, "a refused program built a dataflow");
        }
        result
    }))).map_err(|e| e.downcast_ref::<String>().cloned().or(e.downcast_ref::<&str>().map(|s| s.to_string())).unwrap_or_default())
}

type Break = fn(&mut Program);

#[test]
fn a_reexport_still_requires_pairs() {
    let mut program = lowered("input rows : int; output relay = rows;");
    program.bind([("rows", "p::rows")]).unwrap();
    let Err(problems) = validate(&program, &|_| Some(corgi::Shape::Int)) else { panic!("published a scalar") };
    assert!(problems.iter().any(|e| e.contains("output `relay` needs rows of (key, val)")), "{problems:?}");
}

#[test]
fn each_property_is_checked_and_named() {
    let good = lowered(PROGRAM);
    assert!(validate(&good, &|_| None).is_ok());
    assert_eq!(install(&good, Config::none()), Ok(Ok(())));
    let cases: &[(&str, Break)] = &[
        // Links.
        ("before it is defined", |p| {
            let last = p.root.items.len() - 1;
            let Node::Linear { input, .. } = op(&mut p.root, |n| matches!(n, Node::Linear { .. })) else { unreachable!() };
            *input = Ref::Local(last);
        }),
        ("reads n99, which does not exist", |p| p.root.exports[0].value = Ref::Local(99)),
        ("a scope, as if it were a collection", |p| {
            let at = p.root.items.iter().position(|i| matches!(i, Item::Sub(_))).unwrap();
            p.root.exports[0].value = Ref::Local(at);
        }),
        ("which is not a scope", |p| p.root.exports[0].value = Ref::ChildExport(0, 0)),
        ("export 7 of scope", |p| {
            let Node::Arrange(Ref::ChildExport(_, e)) = op(&mut p.root, |n| matches!(n, Node::Arrange(Ref::ChildExport(..)))) else { unreachable!() };
            *e = 7;
        }),
        ("reads import 9, which does not exist", |p| p.root.exports[0].value = Ref::Import(9)),
        ("reads variable 0, which does not exist", |p| p.root.exports[0].value = Ref::Var(0)),
        ("only the root can read", |p| child(p).imports[0].from = Source::Input(0.into())),
        ("the root has none", |p| p.root.imports[0].from = Source::Parent(Ref::Import(0))),
        ("must be a region", |p| p.root.kind = ScopeKind::Loop),
        ("the name `gone` reads n99", |p| p.root.names.push(("gone".into(), Ref::Local(99)))),
        // Feedback.
        ("bound 0 times", |p| child(p).binds.clear()),
        ("bound 2 times", |p| { let b = child(p).binds[0].clone(); child(p).binds.push(b); }),
        ("binds variable 5", |p| child(p).binds[0].var = 5),
        // Names.
        ("two outputs are named", |p| p.root.exports[1].name = p.root.exports[0].name.clone()),
        ("declared twice", |p| p.root.imports.push(p.root.imports[0].clone())),
        ("declared twice", |p| {
            let mut import = p.root.imports[0].clone();
            import.shape = Some(corgi::Shape::Prod(vec![corgi::Shape::Int, corgi::Shape::Unit]));
            p.root.imports.push(import);
        }),
        // Limits. This reduce is read by nothing, so a pass may remove it before the final check.
        ("limit must be at least one", |p| {
            let mut unread = op(&mut p.root, is_reduce).clone();
            let Node::Reduce { limit, .. } = &mut unread else { unreachable!() };
            *limit = Some(0);
            p.root.items.push(Item::Op(unread));
        }),
        ("limit must be at least one", |p| {
            let Node::Reduce { limit, .. } = op(&mut p.root, is_reduce) else { unreachable!() };
            *limit = Some(0);
        }),
        // Indexes.
        ("requires an arrangement", |p| {
            let Node::Reduce { input, .. } = op(child(p), is_reduce) else { unreachable!() };
            *input = Ref::Var(0);
        }),
        // A loop exit, a feed and a linear operator supply rows.
        ("output `reached` requires an arrangement", |p| {
            let Node::Arrange(rows) = op(&mut p.root, |n| matches!(n, Node::Arrange(Ref::ChildExport(..)))) else { unreachable!() };
            p.root.exports[0].value = rows.clone();
        }),
        ("output `low` requires an arrangement", |p| p.root.exports[1].value = Ref::Import(0)),
        ("output `reached` requires an arrangement", |p| {
            let rows = p.root.items.iter().position(|i| matches!(i, Item::Op(Node::Linear { .. }))).unwrap();
            p.root.exports[0].value = Ref::Local(rows);
        }),
        // Shapes.
        ("conflicting shapes", |p| {
            let Node::Linear { ops, .. } = op(&mut p.root, |n| matches!(n, Node::Linear { .. })) else { unreachable!() };
            ops.push(LinearOp::Scale);
        }),
        ("has no shape", |p| p.root.items.push(Item::Op(Node::Concat(Vec::new())))),
        ("import `::edges` is declared", |p| {
            let import = child(p).imports.iter_mut().find(|i| i.name == "::edges").unwrap();
            import.shape = Some(corgi::Shape::Prod(vec![corgi::Shape::Int, corgi::Shape::Unit]));
        }),
        // A lambda that cannot be typed at the shape it reads.
        ("conflicting shapes", |p| {
            let Node::Linear { ops, .. } = op(&mut p.root, |n| matches!(n, Node::Linear { .. })) else { unreachable!() };
            let mut other = lowered(r#"feed 0 as rows : (int, int); output out = rows | map((k, v) -> (k, v.3));"#);
            let Node::Linear { ops: wrong, .. } = op(&mut other.root, |_| true) else { unreachable!() };
            *ops = wrong.clone();
        }),
    ];
    for (reason, damage) in cases {
        let mut p = good.clone();
        damage(&mut p);
        for config in [Config::none(), Config::default(), Config::all()] {
            match install(&p, config) {
                Ok(Err(e)) => assert!(e.contains(reason), "expected {reason:?}, got {e}"),
                other => panic!("{reason}: {other:?}"),
            }
        }
        let problems = validate(&p, &|_| None).err().unwrap_or_else(|| panic!("{reason}: accepted"));
        assert!(problems.iter().any(|e| e.contains(reason)), "{reason}: {problems:?}");
        // Planning says so too, rather than printing a plan that cannot be loaded.
        match interactive::plan::report_program(p, &|_| None, &Config::none()) {
            Err(e) => assert!(e.contains(reason), "expected {reason:?}, got {e}"),
            Ok(report) => assert!(!report.stages.last().unwrap().problems.is_empty(), "{reason}"),
        }
    }
}
