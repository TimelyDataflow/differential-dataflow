//! Projection changes what reduce stores, without changing which input wins.

use interactive::server::host_time;
use timely::progress::Antichain;
use corgi::Shape;
use interactive::{ir::{LinearOp, Reducer}, lower, parse, passes::projection};
use interactive::scope_ir::{Item, Node, Program, Ref};
use interactive::server::Server;

/// What the first output's `arrange` reads immediately after projection, before structural cleanup.
fn published(program: &Program) -> &Item {
    let Ref::Local(index) = program.root.exports[0].value else { panic!("a local index") };
    let Item::Op(Node::Arrange(Ref::Local(rows))) = program.root.items[index] else { panic!("the output's arrange") };
    &program.root.items[rows]
}

#[test]
fn latest_write_stores_only_the_payload_and_suppresses_unchanged_payloads() {
    let text = r#"
        feed 0 as rows_in : ((int, int, int), ());
        let rows = rows_in | map(((k, neg_wid, v), ()) -> (k, (neg_wid, v)));
        let best = rows | min;
        output answer = best | map((k, (_, v)) -> (k, ((), v)));
    "#;
    let mut original = lower::lower_tree(parse::pipe::parse(text));
    interactive::passes::optimize(&mut original);
    let mut projected = original.clone();
    assert!(projection::pushdown(&mut projected, &|_| None).unwrap() > 0);
    assert!(matches!(published(&projected), Item::Op(Node::Reduce { reducer: Reducer::Expr(_), .. })));
    assert_eq!(projection::pushdown(&mut projected, &|_| None).unwrap(), 0);
    original.root.exports[0].name = "before".into();
    projected.root.exports[0].name = "after".into();
    timely::execute_directly(move |worker| {
        let mut server = Server::new();
        server.set_export_taps(true);
        server.install(worker, "before", &original).unwrap();
        server.install(worker, "after", &projected).unwrap();
        for (tick, rows) in [
            "1,-1,7\n1,0,99",
            "1,-1,7 diff=-1\n1,-2,7", // Only the ordering field changes.
            "1,-3,8", // The new winner has a different payload.
            "1,-3,8 diff=-1\n1,-2,7 diff=-1\n1,0,99 diff=-1", // The key disappears.
        ].into_iter().enumerate() {
            for name in ["before", "after"] { server.feed(name, &0.into(), rows, tick as u64).unwrap(); }
            for name in ["before", "after"] {
                server.seal(name, &0.into(), &Antichain::from_elem(host_time(tick as u64 + 1))).unwrap();
            }
            server.spin(worker);
            let after = server.snapshot(worker, "after::after").unwrap();
            assert_eq!(server.snapshot(worker, "before::before").unwrap().rows(), after.rows());
            if tick < 3 {
                // This export directly reads the reduce's output arrangement.
                assert_eq!(after.vals.root().shape(), Shape::Prod(vec![Shape::Unit, Shape::Int]));
                assert_eq!(after.rows(), vec![("1".into(), format!("tuple(tuple(),{})", if tick < 2 { 7 } else { 8 }), 1)]);
            }
            let changes = server.take_changes("after::after");
            let records: usize = changes.iter().map(|c| c.diffs.len()).sum();
            if tick == 1 { assert_eq!(records, 0, "no output update, even before consolidation"); }
            else { assert!(records > 0); }
        }
    });
}

#[test]
fn demand_mask_enters_an_arbitrary_reduce_and_keeps_its_diffs() {
    let text = r#"
        feed 0 as rows_in : ((int, int, int), ());
        let rows = rows_in | map(((k, a, b), ()) -> (k, (a, b)));
        let reduced = rows | reduce((_, vals) -> vals map ((v, d) -> (v, (d, 2) mul)));
        output answer = reduced | map((k, (_, b)) -> ((k, b), ()));
    "#;
    let mut original = lower::lower_tree(parse::pipe::parse(text));
    interactive::passes::optimize(&mut original);
    let mut projected = original.clone();
    assert!(projection::pushdown(&mut projected, &|_| None).unwrap() > 0);
    assert_eq!(projection::pushdown(&mut projected, &|_| None).unwrap(), 0);
    let (shapes, problems) = interactive::shapes::infer(&projected, &|_| None);
    assert!(problems.conflicts.is_empty());
    for (i, item) in projected.root.items.iter().enumerate() {
        if matches!(item, Item::Op(Node::Reduce { .. })) {
            assert_eq!(shapes.of(&Ref::Local(i)).unwrap().pair().unwrap().1, Shape::Prod(vec![Shape::Unit, Shape::Int]));
        }
    }
    original.root.exports[0].name = "before".into();
    projected.root.exports[0].name = "after".into();
    timely::execute_directly(move |worker| {
        let mut server = Server::new();
        server.install(worker, "before", &original).unwrap();
        server.install(worker, "after", &projected).unwrap();
        for (tick, rows) in ["1,10,7\n1,20,7 diff=-2", "1,10,7 diff=-1\n1,20,7 diff=2"].into_iter().enumerate() {
            for name in ["before", "after"] { server.feed(name, &0.into(), rows, tick as u64).unwrap(); }
            for name in ["before", "after"] {
                server.seal(name, &0.into(), &Antichain::from_elem(host_time(tick as u64 + 1))).unwrap();
            }
            server.spin(worker);
            assert_eq!(server.snapshot(worker, "before::before").unwrap().rows(), server.snapshot(worker, "after::after").unwrap().rows());
        }
    });
}

#[test]
fn fusion_requires_one_reader_an_unchanged_key_and_a_value_projection() {
    for (map, extra, fused) in [
        ("(k, (a, b)) -> (k, (b, a, b))", "", true),
        ("(k, (a, b)) -> (k, b)", "output also = best;", false),
        ("(k, (a, b)) -> (b, a)", "", false),
        ("(k, (a, b)) -> (k, (b, 1) add)", "", false),
        ("(k, (a, b)) -> (k, (k, b))", "", false),
    ] {
        let text = format!("feed 0 as rows : (int, (int, int)); let best = rows | min; output out = best | map({map}); {extra}");
        let mut program = lower::lower_tree(parse::pipe::parse(&text));
        interactive::passes::optimize(&mut program);
        projection::pushdown(&mut program, &|_| None).unwrap();
        assert_eq!(matches!(published(&program), Item::Op(Node::Reduce { .. })), fused, "{map}; {extra}");
        if !fused { assert!(matches!(published(&program), Item::Op(Node::Linear { ops, .. }) if matches!(ops.last(), Some(LinearOp::Project(_))))); }
    }
}
