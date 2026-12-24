//! Projection changes what reduce stores, without changing which input wins.

use interactive::server::host_time;
use timely::progress::Antichain;
use corgi::Shape;
use interactive::{ir::{LinearOp, Reducer}, lower, parse, passes::{projection, fusion}};
use interactive::scope_ir::{Item, Node, Ref};
use interactive::server::Server;

#[test]
fn latest_write_stores_only_the_payload_and_suppresses_unchanged_payloads() {
    let text = r#"
        let rows = input 0 : ((int, int, int), ()) | map(((k, neg_wid, v), ()) -> (k, (neg_wid, v)));
        let best = rows | min;
        output "answer" = best | map((k, (_, v)) -> (k, ((), v)));
    "#;
    let mut original = lower::lower_tree(parse::pipe::parse(text));
    interactive::passes::optimize(&mut original);
    let mut projected = original.clone();
    assert!(fusion::reduce_maps(&mut projected, &|_| None) > 0);
    let Ref::Local(index) = projected.root.exports[0].value else { panic!("a local reduce") };
    assert!(matches!(&projected.root.items[index], Item::Op(Node::Reduce { reducer: Reducer::Expr(_), .. })));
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
        let rows = input 0 : ((int, int, int), ()) | map(((k, a, b), ()) -> (k, (a, b)));
        let reduced = rows | reduce((_, vals) -> vals map ((v, d) -> (v, (d, 2) mul)));
        output "answer" = reduced | map((k, (_, b)) -> ((k, b), ()));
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
            assert_eq!(shapes.of(&Ref::Local(i)).unwrap().val, Shape::Prod(vec![Shape::Unit, Shape::Int]));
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
        ("(k, (a, b)) -> (k, b)", "output \"also\" = best;", false),
        ("(k, (a, b)) -> (b, a)", "", false),
        ("(k, (a, b)) -> (k, (b, 1) add)", "", false),
        ("(k, (a, b)) -> (k, (k, b))", "", false),
    ] {
        let text = format!("let rows = input 0 : (int, (int, int)); let best = rows | min; output \"out\" = best | map({map}); {extra}");
        let mut program = lower::lower_tree(parse::pipe::parse(&text));
        interactive::passes::optimize(&mut program);
        fusion::reduce_maps(&mut program, &|_| None);
        let Ref::Local(index) = program.root.exports[0].value else { panic!("local output") };
        assert_eq!(matches!(&program.root.items[index], Item::Op(Node::Reduce { .. })), fused, "{map}; {extra}");
        if !fused { assert!(matches!(&program.root.items[index], Item::Op(Node::Linear { ops, .. }) if matches!(ops.last(), Some(LinearOp::Project(_))))); }
    }
}

#[test]
fn reduce_fusion_has_its_own_entry_point() {
    let text = r#"let a = input 0 : (int, (int,int));
        output "m" = a | min | map((k, (x, _)) -> (k, x));"#;
    let mut program = lower::lower_tree(parse::pipe::parse(text));
    let n = program.op_count();
    assert_eq!(
        interactive::passes::fusion::reduce_maps(&mut program, &|_| None),
        1
    );
    assert_eq!(program.op_count(), n - 1);
    assert_eq!(
        interactive::passes::fusion::reduce_maps(&mut program, &|_| None),
        0
    );
}
