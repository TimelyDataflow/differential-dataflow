//! Type-check the definition even when no call would expose its mistake.
use corgi::Shape::*;
use interactive::plan::ddp::DdpStage;
use interactive::{lower, parse, passes::Config, plan, server::evaluate};

const PAIRS: &str = include_str!("../examples/programs/functions/pairs.ddp");
const REACH: &str = include_str!("../examples/programs/functions/reach.ddp");

fn reject(text: &str, why: &str) {
    let Err(e) = plan::report(text, &|_| None, &Config::none()) else { panic!("accepted {text}") };
    assert!(e.contains(why), "expected {why} in {e}");
}

fn roundtrip(text: &str) {
    for config in [Config::none(), Config::all()] {
        let first = plan::report(text, &|_| None, &config).unwrap();
        let parsed = first.emit_ddp_at(DdpStage::Parsed).unwrap().text;
        assert_eq!(parsed.contains("func "), text.contains("func "));
        let reparsed = plan::report(&parsed, &|_| None, &config).unwrap();
        assert!(first.compare_final(&reparsed).is_empty(), "{parsed}");
        let explicit = first.emit_ddp().unwrap().text;
        assert!(!explicit.contains("func "));
        let second = plan::report(&explicit, &|_| None, &Config::none()).unwrap();
        let diff = first.compare_final(&second);
        assert!(diff.is_empty(), "{explicit}: {diff:?}");
        assert_eq!(explicit, second.emit_ddp().unwrap().text);
    }
}

#[test]
fn collection_calls_require_a_contextual_keyword() {
    reject(&PAIRS.replace("call pair_up", "pair_up"), "let matches = call pair_up");
    let src = r#"
        func loop<K> {
            input rows : (K, ());
            output result = rows;
        }
        let call = input 0 : (int, ());
        let copy = call;
        let r = call loop { rows = copy };
        output "out" = r::result;
    "#;
    roundtrip(src);
}

#[test]
fn outputs_infer_independently_and_reuse_indexes() {
    let p = plan::report(PAIRS, &|_| None, &Config::none()).unwrap();
    assert_eq!(p.exports["pairs"], Prod(vec![Int, Prod(vec![Int, List(Box::new(Int))])]));
    assert_eq!(p.exports["counts"], Prod(vec![Int, Int]));
    roundtrip(PAIRS);

    let trace = PAIRS.replace("input 0", "input \"p\"").replace("input 1", "input \"a\"");
    let p = plan::report_bound(
        &trace,
        &[("p", "people::by_id"), ("a", "address::by_id")],
        &|t| Some(Prod(vec![Int, if t == "people::by_id" { Int } else { List(Box::new(Int)) }])),
        &Config::none(),
    )
    .unwrap();
    // The remaining index is the one for count.
    assert_eq!(p.emit_ddp().unwrap().text.matches("| arrange").count(), 1);
}

#[test]
fn one_loop_body_at_two_key_types() {
    roundtrip(REACH);
    let prog = lower::lower_tree(parse::pipe::parse(REACH));
    let inputs = [
        vec!["1".into()],
        vec!["1 val=2".into(), "2 val=3".into(), "3 val=1".into(), "4 val=5".into()],
        vec!["8,1".into(), "9,2".into()],
        vec!["8,1 val=2".into(), "8,2 val=3".into(), "9,1 val=7".into(), "9,2 val=4".into()],
    ];
    for workers in [1, 2] {
        let out = evaluate(timely::Config::process(workers), &prog, &inputs);
        let keys = |n: &str| {
            let mut keys: Vec<_> = out[n]
                .rows()
                .into_iter()
                .map(|(k, _, d)| {
                    assert_eq!(d, 1);
                    k
                })
                .collect();
            keys.sort();
            keys
        };
        assert_eq!(keys("reachable"), ["1", "2", "3"]);
        assert_eq!(keys("by_graph"), ["tuple(8,1)", "tuple(8,2)", "tuple(8,3)", "tuple(9,2)", "tuple(9,4)"]);
    }
}

#[test]
fn composition_rebinds_parameters_and_keeps_the_callers_time() {
    let src = r#"
        func forward<B, A> {
            input x : (A, B);
            let inner = call flip { rows = x };
            output swapped = inner::result;
        }
        func flip<X,Y> {
            input rows : (X,Y);
            output result = rows | map((x,y) -> (y,x));
        }
        let answers = loop {
            let call = call forward { x = data };
            let tagged = call::swapped | lift;
        };
        let data = input 0 : (int, List(int));
        output "out" = answers::tagged;
    "#;
    let p = plan::report(src, &|_| None, &Config::none()).unwrap();
    assert_eq!(p.exports["out"], Prod(vec![List(Box::new(Int)), Prod(vec![Int, Prod(vec![Int, Int])])]));
    roundtrip(src);
}

#[test]
fn arguments_match_the_whole_signature_even_if_unused() {
    let src = r#"
        func choose<K,V> {
            input first : ((K, List(V)), Option(K));
            input second : (K,V);
            output result = second;
        }
        let c = call choose {second = b, first = a};
        let a = input 0 : ((int, List(float)), Option(int));
        let b = input 1 : (int,float);
        output "answer" = c::result;
    "#;
    roundtrip(src);
    reject(&src.replace("Option(int)", "Option(float)"), "parameter `K`");
    reject(&src.replace("input 1 : (int,float)", "input 1 : (int,int)"), "parameter `V`");
    reject(&src.replace("List(float)", "float"), "expected List");
    reject(&src.replace(", first = a", ""), "missing input");
    reject(&src.replace(", first = a", ", extra = a, first = a"), "unknown input");
    reject(&src.replace(", first = a", ", first = a, first = b"), "duplicate argument");
}

#[test]
fn errors_in_unused_definitions_are_reported() {
    let def = |body: &str| format!("func f<T> {{ input x : (T,()); {body} }}");
    reject(&def("output y = x | map((k,v) -> ((k,1) add,v));"), "got (T, Int)");
    reject(&def("let r = region { output hidden = x; }; output y = x;"), "function root");
    reject(&def("set y = x; output z = y;"), "explicit loop");
    reject(&def("let again = call f { x = x }; output y = again::y;"), "recursive function");
    reject(&def("output y = x;").replace("<T>", "<T,U>"), "parameter `U`");
    reject(&def("output y = x;").replace("<T>", "<T,T>"), "duplicate type parameter");
    reject(&def("output y = x;").replace("(T,())", "(int,())"), "does not occur");
    reject(&format!("let outside = input 0 : (int, ()); {}", def("output y = outside;")), "unresolved name");
    reject(&REACH.replace("plain::vertices", "plain::seeds"), "does not define field");
    reject(&PAIRS.replace("input 1 : (int,", "input 1 : (float,"), "parameter `K`");
}

#[test]
fn diagnostics_use_the_parameter_names_in_each_signature() {
    // Parameter names can themselves look like opaque indices.
    reject(
        "func f<T1,T0> { input x : (T1,T0); output T0 : (T0,T1) = x; }",
        "function `f`: output `T0` is declared (T0, T1) but is (T1, T0)",
    );
    let nested = "
        func f<T> { input x : (T,List(T)); output y = x; }
        func nested<A,B> { input u : (A,B); let q = call f { x = u }; output z = q::y; }
    ";
    reject(nested, "function `nested`: call `q` to `f`, input `x`: expected List<T>, got B");
    reject(&nested.replace("List(T)", "T"), "parameter `T` was A, got B");
}

#[test]
fn diagnostics_explain_which_part_of_caller_time_is_needed() {
    for (op, reason) in [
        ("lift", "`lift` adds a timestamp"),
        ("join_function((k,v) -> ((k,v),(1),1) enlist)", "`join_function` must emit a timestamp"),
        ("delay((k,v) -> (1))", "`delay`. Each enclosing loop adds a coordinate"),
        ("half_join(x, 0)", "`half_join` uses the caller's timestamp order"),
    ] {
        reject(&format!("func f<K> {{ input x : (K,()); output y = x | {op}; }}"), reason);
    }
}

#[test]
fn caller_and_function_names_are_independent() {
    roundtrip(&REACH.replace("plain", "traversal"));
    reject(&REACH.replace("output vertices =", "let vertices = edges; output vertices ="), "defined twice");
    reject(
        &REACH.replace("output vertices =", "output traversal =").replace("::vertices", "::traversal"),
        "both a let and child scope",
    );
}

#[test]
fn deep_exports_are_relative_to_the_instance() {
    roundtrip(
        r#"
        func deep<K> {
            input x : (K, ());
            let outer = region {
                let nested = region {
                    let a = x | negate;
                };
            };
            output y = outer::nested::a;
        }
        let outer = call deep { x = input 0 : (int,()) };
        output "a" = outer::y;
    "#,
    );
}

#[test]
fn sum_in_a_function_lowers_without_time() {
    let src = r#"
        func totals<K> {
            input rows : (K, int);
            output total = rows | scale | count;
        }
        let t = call totals { rows = input 0 : ((int, int), int) };
        output result = t::total;
    "#;
    for passes in [Config::none(), Config::all()] {
        let plan = plan::report(src, &|_| None, &passes).unwrap();
        let text = plan.emit_ddp().unwrap().text;
        assert!(text.contains("| scale"), "{text}");
        assert!(!text.contains("lift") && !text.contains("join_function"), "{text}");
        let again = plan::report(&text, &|_| None, &passes).unwrap();
        assert!(plan.compare_final(&again).is_empty(), "{text}");
    }
}

#[test]
fn generic_reductions_follow_updates_and_retractions() {
    use interactive::server::{host_time, Server};
    use timely::progress::Antichain;
    let src = r#"
        func summarize<K,V> {
            input x : (K,V);
            output rows = x | distinct;
            output counts = x | map((k, _) -> k) | count;
        }
        let a = call summarize { x = input 0 : (int,()) };
        let b = call summarize { x = input 1 : (int,int) };
        output "a" = a::rows;
        output "b" = b::rows;
        output "ac" = a::counts;
        output "bc" = b::counts;
    "#;
    roundtrip(src);
    let printed = plan::report(src, &|_| None, &Config::none()).unwrap().emit_ddp().unwrap().text;
    assert!(printed.contains("let b = region"), "{printed}");
    let prog = lower::lower_tree(parse::pipe::parse(src));
    timely::execute_directly(move |worker| {
        let mut s = Server::new();
        s.install(worker, "f", &prog).unwrap();
        for (epoch, diff, count) in [(0, 2, 2), (1, -1, 1), (2, -1, 0)] {
            s.feed("f", &0.into(), &format!("7 diff={diff}"), epoch).unwrap();
            s.feed("f", &1.into(), &format!("7 val=4 diff={diff}"), epoch).unwrap();
            for i in [0, 1] {
                s.seal("f", &i.into(), &Antichain::from_elem(host_time(epoch + 1))).unwrap();
            }
            s.spin(worker);
            for (name, value) in
                [("a", "tuple()".into()), ("b", "4".into()), ("ac", count.to_string()), ("bc", count.to_string())]
            {
                let rows = s.snapshot(worker, &format!("f::{name}")).unwrap().rows();
                let expected = if count == 0 { vec![] } else { vec![("7".into(), value, 1)] };
                assert_eq!(rows, expected, "{name} at {epoch}");
            }
        }
    });
}

#[test]
fn outputs_are_local_in_functions_and_programs() {
    let reversed = PAIRS.replace(
        "    output pairs = left | join(right);\n    output counts = pairs | map((k, _) -> k) | count;",
        "    output counts = pairs | map((k, _) -> k) | count;\n    output pairs = left | join(right);",
    );
    assert_ne!(PAIRS, reversed);
    roundtrip(&reversed);
    let source = r#"
        output counts : (int, int) = pairs | map((k, _) -> k) | count;
        let r = region { let copy = ::pairs; };
        output pairs = left | join(right);
        output "copy" = r::copy;
        let left = input 0 : (int,int);
        let right = input 1 : (int,int);
    "#;
    roundtrip(source);
    let report = plan::report(source, &|_| None, &Config::none()).unwrap();
    assert_eq!(report.exports["pairs"], report.exports["copy"]);
    let parsed = report.emit_ddp_at(DdpStage::Parsed).unwrap().text;
    assert!(parsed.contains("output pairs = ") && parsed.contains("output \"copy\" = "));
    assert_eq!(report.emit_ddp().unwrap().text.matches("| join(").count(), 1);
    reject("output a = b; output b = a;", "cycle");
    reject("func f { output a = b; output b = a; }", "cycle");
    reject("output a = input 0 : (int, ()); output \"a\" = a;", "defined twice");
    reject("let r = region { output a = x; };", "program or function root");
}

#[test]
fn quoted_exports_do_not_bind_or_shadow_locals() {
    let src = r#"
        let top = input 0 : (int,float);
        output "top" = top | map((k, _) -> k) | count;
        output "original" = top;
    "#;
    roundtrip(src);
    let p = plan::report(src, &|_| None, &Config::none()).unwrap();
    assert_eq!(p.exports["top"], Prod(vec![Int, Int]));
    assert_eq!(p.exports["original"], Prod(vec![Int, Float]));
    reject(r#"output "top" = input 0 : (int, ()); output y = top;"#, "unresolved name");
}

/// A call signature disappears at lowering, but the time tuple it checked must survive.
#[test]
fn lowered_program_keeps_its_root_width() {
    let src = r#"
        func id<K> { input x : (K, (int, (int, int))); output result = x; }
        let a = input 0 : (int, int);
        let f = call id { x = a | lift };
        output out = f::result;
    "#;
    let program = lower::lower_tree_at_width(parse::pipe::parse(src), [], 2).unwrap();
    let report = plan::report_program(program, &|_| None, &Config::all()).unwrap();
    assert_eq!(report.exports["out"], Prod(vec![Int, Prod(vec![Int, Prod(vec![Int, Int])])]));
    assert!(report.stages.iter().all(|s| s.program.root_width() == 2));
    assert!(report.print().contains("G = [0, 0]"));
}

/// A function's rows need not be pairs, on the way in or out.
#[test]
fn rows_without_a_key_go_in_and_out() {
    roundtrip(r#"
        func next<T> {
            input xs : int;
            input rows : T;
            output more = xs | map(x -> (x, 1) add);
            output same = rows;
        }
        let r = call next { xs = input 0 : int, rows = input 1 : (int, int, int) };
        output "out" = r::more | map(x -> (x, ()));
        output "same" = r::same | map((a, b, c) -> (a, (b, c)));
    "#);
}

#[test]
fn a_let_may_declare_its_shape() {
    let src = r#"
        func swap<A, B> {
            input rows : (A, B);
            let turned : (B, A) = rows | map((a, b) -> (b, a));
            output out = turned;
        }
        enum Size = Small | Large int;
        let edges : (int, int) = input "edges" : (int, int);
        let sizes = input "sizes" : (int, Size);
        let starts : int = edges | map((a, _) -> a);
        let back = call swap { rows = edges };
        let near = loop {
            var reach : (int, int);
            let next : (int, int) = reach | join(edges, (_, (a, b)) -> (b, a));
            set reach = edges + next | distinct;
        };
        output "near" = near::next + back::out + (starts | map(k -> (k, k)));
        output "sizes" = sizes;
    "#;
    roundtrip(src);
    for (from, to, why) in [
        ("turned : (B, A)", "turned : (A, B)", "function `swap`: `turned` is declared (A, B) but is (B, A)"),
        ("starts : int", "starts : (int, int)", "`starts` is declared (Int, Int) but is Int"),
        ("next : (int, int)", "next : (int, ())", "`next` is declared (Int, ()) but is (Int, Int)"),
        // A name no one reads is checked too.
        ("output \"sizes\"", "let unread : int = sizes; output \"sizes\"", "`unread` is declared Int but is (Int, "),
        ("input \"edges\" : (int, int)", "input \"edges\" : (int, ())", "`edges` is declared (Int, Int) but is (Int, ())"),
        ("input \"edges\" : (int, int)", "input \"edges\"", "cannot check the shape of `edges`: root: source `edges` has no shape"),
    ] {
        reject(&src.replacen(from, to, 1), why);
    }
    // A mistake inside the value is reported as itself.
    let wrong = plan::report(&src.replacen("(b, a));\n            output", "(b, c));\n            output", 1), &|_| None, &Config::none());
    assert!(!wrong.err().unwrap().contains("cannot check"));
    for (kind, body) in [("loop", "loop { let x = edges; }"), ("region", "region { let x = edges; }"), ("call", "call swap { rows = edges }")] {
        let text = format!("let edges = input 0 : (int, int); let many : int = {body};");
        let panic = std::panic::catch_unwind(|| parse::pipe::parse(&text)).unwrap_err();
        assert!(panic.downcast_ref::<String>().unwrap().contains(&format!("`many` names a {kind}")));
    }
}

/// A definition is checked with `int` diffs, so a call may not bring others.
#[test]
fn arguments_have_int_diffs() {
    let src = r#"
        func totals<K> {
            input xs : K;
            let counts : (K, int) = xs | count;
            output result = counts;
        }
        let pairs = input 0 : (int, (int, int)) | scale;
        let a = call totals { xs = pairs };
        output out = a::result;
    "#;
    let why = "call `a` to `totals`, input `xs`: expected diff Int, got (Int, Int)";
    reject(src, why);
    plan::report(&src.replace("(int, (int, int))", "(int, int)"), &|_| None, &Config::none()).unwrap();
    // A call inside a function has the same rule.
    let inner = src.replace("let pairs = input 0 : (int, (int, int)) | scale;", "func outer { input rows : (int, (int, int)); let a = call totals { xs = rows | scale }; output out = a::result; }")
        .replace("let a = call totals { xs = pairs };\n        output out = a::result;", "let b = call outer { rows = input 0 : (int, (int, int)) };\n        output out = b::out;");
    reject(&inner, &format!("function `outer`: {why}"));
}

#[test]
fn inputs_are_declared_by_label() {
    let src = r#"
        output orders = raw | map((id, (store, dollars)) -> (store, dollars));
        input orders as raw : (int, (int, int));
        input 0 as rates : (int, int);
        input as : (int, ());
        func total<K> {
            output amounts = pairs | map((k, v) -> (k, v)) | scale | count;
            input amounts as pairs : (K, int);
            input kept : (K, ());
            output kept_amounts = amounts | join(kept, (k, (v, _)) -> (k, v));
        }
        let c = call total { kept = as, amounts = orders + rates };
        output count = c::kept_amounts;
    "#;
    for config in [Config::none(), Config::all()] {
        // Written out as `let`s of input expressions, it is the same plan.
        let old = src.replace("input orders as raw", "let raw = input \"orders\"")
            .replace("input 0 as rates", "let rates = input 0").replace("input as :", "let as = input \"as\" :");
        let (new, old) = (plan::report(src, &|_| None, &config).unwrap(), plan::report(&old, &|_| None, &config).unwrap());
        assert!(new.compare_final(&old).is_empty(), "{:?}", new.compare_final(&old));
        for text in [new.emit_ddp_at(DdpStage::Parsed).unwrap().text, new.emit_ddp().unwrap().text] {
            let again = plan::report(&text, &|_| None, &config).unwrap();
            assert!(new.compare_final(&again).is_empty(), "{text}");
        }
    }
    // Only a label can be bound or passed, and only a name can be read.
    let bound = plan::report_bound(src, &[("orders", "shop::orders")], &|_| Some(Prod(vec![Int, Prod(vec![Int, Int])])), &Config::none()).unwrap();
    assert!(bound.unresolved.is_empty());
    let message = |text: String| {
        let panic = std::panic::catch_unwind(|| lower::lower_tree(parse::pipe::parse(&text))).unwrap_err();
        panic.downcast_ref::<String>().cloned().unwrap_or_else(|| panic.downcast_ref::<&str>().unwrap().to_string())
    };
    for (from, to, why) in [
        ("amounts = orders", "pairs = orders", "unknown input `pairs` to `total`"),
        ("input as :", "input orders as other :", "input `orders` is declared twice"),
        ("input as :", "input other as raw :", "two inputs are named `raw`"),
        ("input as :", "input orders_2 as orders :", "`orders` names an input, and is defined again in this scope"),
        ("raw | map", "orders_in | map", "unresolved name `orders_in`"),
    ] {
        let found = message(src.replacen(from, to, 1));
        assert!(found.contains(why), "expected {why} in {found}");
    }
}
