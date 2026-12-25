//! Rows of any shape. Only what reads an index needs `(key, val)`.

use std::panic::{catch_unwind, AssertUnwindSafe};

use interactive::passes::Config;
use interactive::plan;
use interactive::server::{host_time, Server};
use timely::progress::Antichain;
use interactive::{lower, parse};

/// Rows that are not pairs, through every operator that accepts them.
const PROGRAM: &str = r#"
    let words = input 0 : List(int);
    let near = words
        | flatmap(w -> w)
        | filter(x -> (x, 0) ne)
        | map(x -> (x, x, 1))
        | flatmap(row -> (row, [-1, 1]) cap_list)
        | map(((a, b, n), d) -> ((a, d) add, b, n));
    let kept = near + (near | negate | filter((a, _, _) -> (a, 3) eq));
    chain: {
        var seen : int;
        let more = seen | map(x -> (x, 1) sub) | filter(x -> (x, 0) gt);
        set seen = (kept | map((a, _, _) -> a)) + more | distinct;
    }
    output "out" = chain::seen | map(x -> (x, ())) | join(kept | map((a, b, _) -> (a, b)), (a, ((), b)) -> (a, b));
"#;

/// The same program as every collection had to be written before.
const PAIRS: &str = r#"
    let words = input 0 : (List(int), ());
    let near = words
        | flatmap((w, ()) -> w map (x -> (x, ())))
        | filter((x, ()) -> (x, 0) ne)
        | map((x, ()) -> ((x, x, 1), ()))
        | flatmap((row, ()) -> (row, [-1, 1]) cap_list)
        | map(((a, b, n), d) -> (((a, d) add, b, n), ()));
    let kept = near + (near | negate | filter(((a, _, _), ()) -> (a, 3) eq));
    chain: {
        var seen : (int, ());
        let more = seen | map((x, ()) -> ((x, 1) sub, ())) | filter((x, ()) -> (x, 0) gt);
        set seen = (kept | map(((a, _, _), ()) -> (a, ()))) + more | distinct;
    }
    output "out" = chain::seen | join(kept | map(((a, b, _), ()) -> (a, b)), (a, ((), b)) -> (a, b));
"#;

fn run(text: &'static str, config: Config, workers: usize) -> Vec<(String, String, i64)> {
    let results = timely::execute(timely::Config::process(workers), move |worker| {
        let mut server = Server::new();
        server.set_passes(config);
        server.install(worker, "p", &lower::lower_tree(parse::pipe::parse(text))).unwrap();
        if worker.index() == 0 {
            server.feed("p", &0.into(), "list(1,0,3)\nlist(3,5)\nlist()", 0).unwrap();
        }
        server.seal("p", &0.into(), &Antichain::from_elem(host_time(1))).unwrap();
        server.snapshot_as_of(worker, "p::out", &host_time(0)).unwrap().rows()
    }).unwrap();
    let mut rows: Vec<_> = results.join().into_iter().flat_map(|r| r.unwrap()).collect();
    rows.sort();
    rows
}

#[test]
fn rows_need_no_key_between_indexes() {
    let expected = run(PAIRS, Config::none(), 1);
    assert!(expected.len() > 3, "{expected:?}");
    for config in [Config::none(), Config::default(), Config::all()] {
        for workers in [1, 2] {
            assert_eq!(run(PROGRAM, config, workers), expected, "{config:?} on {workers}");
        }
    }
}

#[test]
fn printed_plans_replay() {
    for config in [Config::none(), Config::all()] {
        let first = plan::report(PROGRAM, &|_| None, &config).unwrap();
        let text = first.emit_ddp().unwrap().text;
        assert!(text.contains(": List(int)"), "{text}");
        let second = plan::report(&text, &|_| None, &config).unwrap();
        assert!(first.compare_final(&second).is_empty(), "{text}");
    }
}

#[test]
fn an_index_needs_pairs_and_says_so() {
    let refused = |text: &str| {
        let program = lower::lower_tree(parse::pipe::parse(text));
        catch_unwind(AssertUnwindSafe(|| timely::execute_directly(move |worker| {
            Server::new().install(worker, "p", &program).unwrap_err()
        }))).expect("a refusal, not a panic")
    };
    // Each error names the operator as the program does, not the `arrange` that lowering adds.
    for (op, name) in [("arrange", "arrange"), ("count", "count"), ("min", "min"), ("collect", "collect"),
        ("reduce((k, vs) -> vs)", "reduce"), ("join(x)", "join"), ("lift", "lift"), ("scale", "scale"), ("map(x -> x)", "output `out`")] {
        let error = refused(&format!("let x = input 0 : int; output \"out\" = x | {op};"));
        let expected = format!("{name} needs rows of (key, val), and these are Int");
        assert!(error.contains(&expected), "{op}: {error}");
    }
    let error = refused("let x = input 0 : (int, int); let y = input 1 : int; output \"out\" = x | lift | half_join(y, 1, (k, ((a, _), t)) -> (k, (a, t)));");
    assert!(error.contains("half_join needs rows"), "{error}");
}

/// A function's output is not published, so it can have any shape.
#[test]
fn functions_take_and_give_any_row() {
    let text = r#"
        func unique<T> {
            input rows : T;
            output once = rows | distinct;
        }
        let words = input 0 : List(int);
        let near = words | flatmap(w -> w);
        chain: {
            var seen : int;
            let more = seen | map(x -> (x, 1) sub) | filter(x -> (x, 0) gt);
            let all = call unique { rows = near + more };
            set seen = all::once;
        }
        let pairs = call unique { rows = chain::seen | map(x -> (0, x)) };
        output "out" = pairs::once;
    "#;
    let zero = |x: i64| ("0".to_string(), x.to_string(), 1);
    for config in [Config::none(), Config::default(), Config::all()] {
        assert_eq!(run(text, config, 1), [0, 1, 2, 3, 4, 5].map(zero), "{config:?}");
    }
}

/// `count` groups by the first of two fields, however they are written.
#[test]
fn two_fields_are_a_key_and_a_value() {
    for shape in ["(int, int)", "Cell"] {
        let text = format!("struct Cell = {{ row: int, col: int }};\nlet cells = input 0 : {shape}; output \"out\" = cells | count;");
        let report = plan::report(&text, &|_| None, &Config::none()).unwrap();
        assert!(report.stages.last().unwrap().problems.is_empty(), "{shape}");
        let whole = format!("struct Cell = {{ row: int, col: int }};\nlet cells = input 0 : {shape}; output \"out\" = cells | map(c -> (c, ())) | count;");
        let whole = plan::report(&whole, &|_| None, &Config::none()).unwrap();
        assert_ne!(report.exports["out"], whole.exports["out"], "{shape}");
    }
}

#[test]
fn explain_refuses_rows_without_a_key() {
    let explain = |text: &str| interactive::explain::try_explain_with(&lower::lower_tree(parse::pipe::parse(text)), Default::default());
    for text in [PROGRAM, "output \"out\" = input 0 : int | map(x -> (x, ()));", "output \"out\" = input 0 : (int, ()) | map((x, ()) -> x);"] {
        let error = explain(text).err().expect("a refusal");
        assert!(error.contains("explain: covers programs whose rows are all (key, val), and this one has rows of"), "{error}");
    }
    assert!(explain(PAIRS).is_ok());
}

/// `distinct` gives each row once, whatever its shape.
#[test]
fn distinct_gives_each_row_once() {
    // Each `x` has the rows `x, x` and `x, 0`, which are one row when `x` is 0. The input holds 3 twice.
    let expected = [(0, 1), (1, 2), (3, 2), (5, 2)].map(|(x, n)| (x.to_string(), n.to_string(), 1));
    for (row, zero, pattern) in [
        ("(x, x)", "(x, 0)", "(x, _)"),
        ("(x, x, 1)", "(x, 0, 1)", "(x, _, _)"),
        ("((x, x), ())", "((x, 0), ())", "((x, _), ())"),
    ] {
        let text: &'static str = Box::leak(format!(r#"
            let xs = input 0 : List(int) | flatmap(w -> w);
            let rows = (xs | map(x -> {row})) + (xs | map(x -> {zero}));
            output "out" = rows | distinct | map({pattern} -> (x, ())) | count;
        "#).into_boxed_str());
        for config in [Config::none(), Config::default(), Config::all()] {
            for workers in [1, 2] { assert_eq!(run(text, config, workers), expected, "{row}: {config:?}"); }
        }
    }
}
