use interactive::{lower, parse, server::{Server, host_point}};
use timely::progress::Antichain;

#[test]
fn signed_products_at_incomparable_times() {
    for optimize in [false, true] {
        timely::execute_directly(move |worker| {
            let src = r#"
                feed 0 as x : (int, int);
                output totals = x
                    | map((k,v) -> ((k, ()), (1, (v, (v,v) mul))))
                    | scale
                    | reduce((_, vals) -> vals map ((_, d) -> (d, 1)));
                output expanded = x
                    | join_function((k,v) -> ((k, ()), (0,0), (1, (v, (v,v) mul))) enlist)
                    | reduce((_, vals) -> vals map ((_, d) -> (d, 1)));
            "#;
            let mut program = lower::lower_tree_at_width(parse::pipe::parse(src), [], 2).unwrap();
            if optimize { interactive::passes::optimize(&mut program); }
            let mut server = Server::new();
            server.install(worker, "p", &program).unwrap();
            let time = |a,b| host_point([a,b]).unwrap();
            server.feed_at("p", &0.into(), "1 val=5 diff=-1\n2 val=3", &time(0,1)).unwrap();
            server.feed_at("p", &0.into(), "1 val=12\n2 val=3 diff=-1", &time(1,0)).unwrap();
            server.feed_at("p", &0.into(), "3 val=-4 diff=2", &time(2,1)).unwrap();
            server.seal("p", &0.into(), &Antichain::new()).unwrap();
            for (point, expected) in [
                (time(0,1), vec![(1,"tuple(-1,tuple(-5,-25))"), (2,"tuple(1,tuple(3,9))")]),
                (time(1,0), vec![(1,"tuple(1,tuple(12,144))"), (2,"tuple(-1,tuple(-3,-9))")]),
                (time(1,1), vec![(1,"tuple(0,tuple(7,119))")]),
                (time(2,1), vec![(1,"tuple(0,tuple(7,119))"), (3,"tuple(2,tuple(-8,32))")]),
            ] {
                let expected: Vec<_> = expected.into_iter().map(|(k,v)| (k.to_string(), v.to_string(), 1)).collect();
                for name in ["p::totals", "p::expanded"] {
                    let rows = server.snapshot_as_of(worker, name, &point).unwrap().rows();
                    assert_eq!(rows, expected, "{name} at {point:?}, optimize={optimize}");
                }
            }
        });
    }
}

#[test]
fn first_live_product_across_retires() {
    timely::execute_directly(|worker| {
        let src = r#"
            feed 0 as x : (int, (int, int));
            let a = x | map((k,(v,z)) -> ((k,v),(1,z))) | scale | arrange;
            output first = a | reduce(limit 1, (_, vals) -> vals map ((v,d) -> ((v,d),1)));
            output counts = a | reduce(limit 1, (_, vals) -> vals map ((v,d) -> ((v,d.0),1)));
        "#;
        let mut program = lower::lower_tree(parse::pipe::parse(src));
        interactive::passes::optimize(&mut program);
        let mut server = Server::new();
        server.install(worker, "p", &program).unwrap();
        // Exercise repeated trace merging. At the second step the first
        // value remains present even for the reducer reading only counts.
        for epoch in 0..48 {
            let (updates, expected, projected) = match epoch % 4 {
                0 => ("1 val=tuple(1,5)\n1 val=tuple(2,8)", "tuple(1,tuple(1,5))", "tuple(1,1)"),
                1 => ("1 val=tuple(1,12) diff=-1", "tuple(1,tuple(0,-7))", "tuple(1,0)"),
                2 => ("1 val=tuple(1,5) diff=-1\n1 val=tuple(1,12)", "tuple(2,tuple(1,8))", "tuple(2,1)"),
                _ => ("1 val=tuple(2,8) diff=-1", "", ""),
            };
            let at = |t| interactive::server::host_time(t);
            server.feed_at("p", &0.into(), updates, &at(epoch)).unwrap();
            server.advance_input("p", &0.into(), &at(epoch + 1)).unwrap();
            server.spin(worker);
            for (name, val) in [("p::first", expected), ("p::counts", projected)] {
                let result = server.snapshot(worker, name).unwrap().rows();
                if val.is_empty() { assert!(result.is_empty()); }
                else { assert_eq!(result, [("1".into(), val.into(), 1)], "at {epoch}"); }
            }
        }
    });
}

#[test]
fn unsupported_product_boundaries_are_rejected_on_install() {
    timely::execute_directly(|worker| {
        let input = "feed 0 as x_in : (int, int); let x = x_in | map((k,v) -> ((k,()),(1,v))) | scale;";
        for (output, message) in [
            ("x", "publication"),
            ("x + (x | reduce((_, vals) -> ((), 1) enlist))", "matching diffs"),
            ("x | join(x, (k,_) -> (k,()))", "join requires integer diffs"),
            ("x | map((k,_) -> ((k,()),(1,1))) | scale", "scalar operand"),
            ("x | join_function(r -> (r, (0), (1,1)) enlist)", "scalar operand"),
            ("x_in | join_function(r -> (r, (0), (1,())) enlist)", "join_function"),
        ] {
            let src = format!("{input} output answer = {output};");
            let program = lower::lower_tree(parse::pipe::parse(&src));
            let err = Server::new().install(worker, "p", &program).unwrap_err();
            assert!(err.contains(message), "{err}");
        }
    });
}

#[test]
fn direct_and_netted_products_share_a_window() {
    timely::execute_directly(|worker| {
        use interactive::server::host_time;
        let src = r#"
            feed 0 as rows : (int, int);
            output totals = rows | map((k,v) -> (k, (1,v)))
                | scale
                | count;
        "#;
        let program = lower::lower_tree(parse::pipe::parse(src));
        let mut server = Server::new();
        server.install(worker, "p", &program).unwrap();
        // Key 2 comes straight from the new chunk. The others need the
        // previous chunk. Key 1 disappears and key 3 has a zero count.
        for (epoch, rows) in [
            (0, "1 val=5\n3 val=7\n4 val=10"),
            (1, "1 val=5 diff=-1\n2 val=8\n3 val=11 diff=-1\n4 val=3"),
        ] {
            server.feed_at("p", &0.into(), rows, &host_time(epoch)).unwrap();
            server.advance_input("p", &0.into(), &host_time(epoch + 1)).unwrap();
            server.spin(worker);
        }
        assert_eq!(server.snapshot(worker, "p::totals").unwrap().rows(), [
            ("2".into(), "tuple(1,8)".into(), 1),
            ("3".into(), "tuple(0,-4)".into(), 1),
            ("4".into(), "tuple(2,13)".into(), 1),
        ]);
    });
}

#[test]
fn feedback_annotation_preserves_the_bound_diff() {
    for declaration in ["var y;", "var y : (int, ());"] {
        let src = format!(r#"
            feed 0 as x_in : (int, int);
            let x = x_in | map((k,v) -> ((k,()),(1,v))) | scale;
            r: {{ {declaration} set y = ::x; }}
            output totals = r::y | reduce((_, vals) -> vals map ((_, d) -> (d, 1)));
        "#);
        let mut program = lower::lower_tree(parse::pipe::parse(&src));
        for optimize in [false, true] {
            if optimize { interactive::passes::optimize(&mut program); }
            let rows = vec!["1 val=5 diff=-1".into(), "1 val=12".into()];
            let data = interactive::server::evaluate(timely::Config::process(1), &program, &[rows]);
            assert_eq!(data["totals"].rows(), [("1".into(), "tuple(0,7)".into(), 1)]);
        }
    }
}
