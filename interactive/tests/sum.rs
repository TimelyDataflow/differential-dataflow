use interactive::server::{HostTime, Server};
use interactive::{lower, parse};
use timely::progress::Antichain;

#[test]
fn signed_sums_at_product_times() {
    timely::execute_directly(|worker| {
        let mut server = Server::new();
        let src = r#"
            input amounts : (int, int);
            output root = amounts | scale | count;
            nested_scope: { set total = amounts | scale | count; }
            output nested = nested_scope::total;
        "#;
        let mut program = lower::lower_tree_at_width(parse::pipe::parse(src), [], 2).unwrap();
        interactive::passes::optimize(&mut program);
        server.install(worker, "p", &program).unwrap();
        let time = |a, b| interactive::server::host_point([a, b]).unwrap();
        server.feed_at("p", &"amounts".into(), "1 val=5 diff=2\n2 val=-3\n3 val=0", &time(0, 1)).unwrap();
        server.feed_at("p", &"amounts".into(), "1 val=10 diff=-1\n2 val=-3 diff=-2", &time(1, 0)).unwrap();
        server.feed_at("p", &"amounts".into(), "1 val=4", &time(2, 1)).unwrap();
        server.seal("p", &"amounts".into(), &Antichain::new()).unwrap();

        for output in ["p::root", "p::nested"] {
            for (point, expected) in [
                (time(0, 1), vec![(1, 10), (2, -3)]),
                (time(1, 0), vec![(1, -10), (2, 6)]),
                (time(1, 1), vec![(2, 3)]),
                (time(2, 1), vec![(1, 4), (2, 3)]),
            ] {
                let rows = server.snapshot_as_of(worker, output, &point).unwrap().rows();
                let expected: Vec<_> = expected.into_iter().map(|(k, v)| (k.to_string(), v.to_string(), 1)).collect();
                assert_eq!(rows, expected, "{output} at {point:?}");
            }
        }
    });
}

#[test]
fn sum_requires_integer_fields() {
    timely::execute_directly(|worker| {
        for value in ["()", "float", "((), int)", "List(int)"] {
            let src = format!(r#"input 0 as rows : (int, {value}); output total = rows | scale | count;"#);
            let program = lower::lower_tree(parse::pipe::parse(&src));
            let error = Server::new().install(worker, "p", &program).unwrap_err();
            assert!(error.contains("scale") && error.contains("Int"), "{value}: {error}");
        }
    });
}

#[test]
fn scale_preserves_values_and_multiplies_signed_diffs() {
    let src = r#"
        input 0 as x_in : (int, (int, int));
        let x = x_in | map((k, (v, r)) -> ((k, v), r));
        output rows = x | scale;
        output totals = x | scale | map((k, _) -> k) | count;
    "#;
    for optimize in [false, true] {
        timely::execute_directly(move |worker| {
            let mut server = Server::new();
            let mut program = lower::lower_tree_at_width(parse::pipe::parse(src), [], 0).unwrap();
            if optimize { interactive::passes::optimize(&mut program); }
            server.install(worker, "p", &program).unwrap();
            let rows = "1 val=tuple(7,-3) diff=2\n1 val=tuple(8,4) diff=-1\n2 val=tuple(9,0)";
            server.feed_at("p", &0.into(), rows, &HostTime::default()).unwrap();
            server.seal("p", &0.into(), &Antichain::new()).unwrap();
            assert_eq!(server.snapshot(worker, "p::rows").unwrap().rows(), [
                ("1".into(), "7".into(), -6), ("1".into(), "8".into(), -4)
            ]);
            assert_eq!(server.snapshot(worker, "p::totals").unwrap().rows(), [("1".into(), "-10".into(), 1)]);
        });
    }
}
