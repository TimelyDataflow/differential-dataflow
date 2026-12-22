//! Admission, consolidation and publication of insert-only inputs.
use interactive::{
    lower, parse,
    server::{Server, host_point, host_time},
};
use timely::progress::Antichain;

const PROPOSALS: &str = r#"
    let facts = input 0 : (int, int) diff present;
    let via_scale = facts | map((k,v) -> (k,((),v))) | scale(min) | arrange;
    let direct = input 1 : (int, ()) diff min(int);
    output scaled = via_scale | reduce((_, vals) -> vals map ((_, d) -> (d, 1)));
    output raw = direct | reduce((_, vals) -> vals map ((_, d) -> (d, 1)));
    output both = via_scale + direct | reduce((_, vals) -> vals map ((_, d) -> (d, 1)));
    output reference = facts | min;
    output unique = facts | reduce((_, vals) -> vals map ((v, ()) -> (v, 1)));
"#;

#[test]
fn two_ways_to_propose() {
    let mut program = lower::lower_tree(parse::pipe::parse(PROPOSALS));
    for optimize in [false, true] {
        if optimize {
            interactive::passes::optimize(&mut program);
        }
        let values = [(1, 3), (2, 0), (3, i64::MAX), (1, -5), (2, 7), (2, 0), (1, -5)];
        let facts = values.map(|(k, v)| format!("{k} val={v}"));
        let direct = values.map(|(k, v)| format!("{k} diff={v}"));
        let data = interactive::server::evaluate(timely::Config::process(2), &program, &[facts.into(), direct.into()]);
        for name in ["scaled", "raw", "reference", "both"] {
            let expected = [(1, -5), (2, 0), (3, i64::MAX)].map(|(k, v)| (k.to_string(), v.to_string(), 1));
            assert_eq!(data[name].rows(), expected, "{name} optimize={optimize}");
        }
        assert_eq!(data["unique"].rows().len(), 5);
        assert!(data["unique"].rows().iter().all(|r| r.2 == 1));
    }
}

#[test]
fn presence_validated_before_admission() {
    timely::execute_directly(|worker| {
        let program = lower::lower_tree(parse::pipe::parse(PROPOSALS));
        let mut server = Server::new();
        server.install(worker, "p", &program).unwrap();
        for id in [0, 1] {
            let e = server.load(worker, "p", &id.into(), "p::raw", 1).unwrap_err();
            assert!(e.contains("signed trace"), "{e}");
        }
        for diff in [-1, 0, 2] {
            let rows = format!("1 val=3\n1 val=9 diff={diff}");
            let e = server.feed_at("p", &0.into(), &rows, &host_time(0)).unwrap_err();
            assert!(e.contains("diff present"), "{e}");
        }
        let mut d = interactive::runtime::feed::FeedDecoder::new(&corgi::Shape::Int, &corgi::Shape::Int);
        d.push("7", Some("5"), 1).unwrap();
        d.push("7", Some("6"), -1).unwrap();
        assert!(server.feed_timed("p", &0.into(), d.finish(), vec![0, 1]).is_err());
        server.feed("p", &0.into(), "4 val=1 diff=1", 0).unwrap();
        server.seal("p", &0.into(), &Antichain::new()).unwrap();
        server.seal("p", &1.into(), &Antichain::new()).unwrap();
        assert_eq!(
            server.snapshot_as_of(worker, "p::unique", &host_time(2)).unwrap().rows(),
            [("4".into(), "1".into(), 1)]
        );
    });
}

#[test]
fn incomparable_facts_and_minima() {
    timely::execute_directly(|worker| {
        let program = lower::lower_tree_at_width(parse::pipe::parse(PROPOSALS), [], 2).unwrap();
        let mut server = Server::new();
        server.install(worker, "p", &program).unwrap();
        let time = |x, y| host_point([x, y]).unwrap();
        for (a, b, v) in [(0, 1, 9), (1, 0, 4), (0, 2, 4), (2, 1, 0), (1, 3, -3)] {
            server.feed_at("p", &0.into(), &format!("1 val={v}"), &time(a, b)).unwrap();
            server.feed_at("p", &1.into(), &format!("1 diff={v}"), &time(a, b)).unwrap();
        }
        for i in 0..2 {
            server.seal("p", &i.into(), &Antichain::new()).unwrap();
        }
        for (x, y, v) in [(1, 0, 4), (0, 1, 9), (1, 1, 4), (1, 2, 4), (2, 2, 0), (2, 3, -3)] {
            for name in ["scaled", "raw", "reference", "both"] {
                let rows = server.snapshot_as_of(worker, &format!("p::{name}"), &time(x, y)).unwrap().rows();
                assert_eq!(rows, [("1".into(), v.to_string(), 1)], "{name} at ({x},{y})");
            }
        }
        let rows = server.snapshot_as_of(worker, "p::unique", &time(1, 2)).unwrap().rows();
        assert_eq!(rows, [("1".into(), "4".into(), 1), ("1".into(), "9".into(), 1)]);
    });
}

#[test]
fn plan_round_trip() {
    let plan = interactive::plan::emit_ddp(PROPOSALS, &|_| None, &interactive::passes::Config::all()).unwrap();
    for text in ["diff present", "diff min(int)", "scale(min)"] {
        assert!(plan.text.contains(text), "{}", plan.text);
    }
    let program = lower::lower_tree(parse::pipe::parse(&plan.text));
    let data = interactive::server::evaluate(
        timely::Config::process(1),
        &program,
        &[vec!["1 val=0".into()], vec!["1 diff=-7".into()]],
    );
    assert_eq!(data["both"].rows(), [("1".into(), "-7".into(), 1)]);
}

#[test]
fn input_algebras_are_checked_before_install() {
    timely::execute_directly(|worker| {
        let defs = "let p = input 0 : (int, int) diff present; let s = input 1 : (int, int); let m = input 2 : (int, int) diff min(int);";
        for (expr, error) in [
            ("s | map((k,v) -> (k,((),v))) | scale(min)", "requires diff present"),
            ("p | map((k,v) -> (k,((),v))) | scale", "presence diffs"),
            ("p | negate | min", "presence diffs"),
            ("p + s | min", "matching diff algebras"),
            ("m + s | min", "matching diff algebras"),
            ("m | negate | min", "minimum diffs"),
            ("m | join(s)", "join requires"),
            ("m", "publication"),
            ("p", "publication"),
            ("p | join(s)", "join requires"),
            ("p | map((k,v) -> (k,((),(v,v)))) | scale(min)", "scale(min)"),
        ] {
            let program = lower::lower_tree(parse::pipe::parse(&format!("{defs} output r = {expr};")));
            let e = Server::new().install(worker, "p", &program).unwrap_err();
            assert!(e.contains(error), "{expr} gave {e}");
        }
        for id in ["0", "1"] {
            let mut program = lower::lower_tree(parse::pipe::parse(PROPOSALS));
            assert!(program.bind([(id, "some::signed_trace")]).unwrap_err().contains("signed diffs"));
        }
    });
}

#[test]
fn feedback_preserves_minimum_even_though_the_column_is_an_integer() {
    let src = r#"
        let x = input 0 : (int, ()) diff min(int);
        r: { var y : (int, ()); set y = x; }
        output best = r::y + x | reduce((_, vals) -> vals map ((_, d) -> (d, 1)));
    "#;
    let mut program = lower::lower_tree(parse::pipe::parse(src));
    interactive::passes::optimize(&mut program);
    let rows = vec!["1 diff=8".into(), "1 diff=-2".into()];
    let data = interactive::server::evaluate(timely::Config::process(1), &program, &[rows]);
    assert_eq!(data["best"].rows(), [("1".into(), "-2".into(), 1)]);
}

#[test]
fn repeated_presence_across_epochs() {
    timely::execute_directly(|worker| {
        let program = lower::lower_tree(parse::pipe::parse(PROPOSALS));
        let mut server = Server::new();
        server.install(worker, "p", &program).unwrap();
        for epoch in 0..32 {
            let v = 4 - (epoch / 3) as i64;
            server.feed_at("p", &0.into(), &format!("1 val={v}\n1 val={v}"), &host_time(epoch)).unwrap();
            server.feed_at("p", &1.into(), &format!("1 diff={v}"), &host_time(epoch)).unwrap();
            for i in 0..2 {
                server.advance_input("p", &i.into(), &host_time(epoch + 1)).unwrap();
            }
            server.spin(worker);
            for name in ["scaled", "raw", "reference", "both"] {
                let rows = server.snapshot(worker, &format!("p::{name}")).unwrap().rows();
                assert_eq!(rows, [("1".into(), v.to_string(), 1)], "{name} at {epoch}");
            }
            let rows = server.snapshot(worker, "p::unique").unwrap().rows();
            assert_eq!(rows.len(), (epoch / 3 + 1) as usize);
            assert!(rows.iter().all(|r| r.2 == 1));
        }
    });
}

#[test]
fn consolidate_before_exchange() {
    let program = lower::lower_tree(parse::pipe::parse(PROPOSALS));
    let facts = (0..16384).map(|i| format!("{} val={}", i % 3, i % 7)).collect();
    let raw = (0..16384).map(|i| format!("{} diff={}", i % 3, i % 7)).collect();
    let data = interactive::server::evaluate(timely::Config::process(2), &program, &[facts, raw]);
    for name in ["scaled", "raw", "reference", "both"] {
        assert_eq!(data[name].rows(), [0, 1, 2].map(|k| (k.to_string(), "0".into(), 1)), "{name}");
    }
    assert_eq!(data["unique"].rows().len(), 21);
}
