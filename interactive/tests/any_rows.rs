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
        set seen = (kept | map((a, _, _) -> a)) + more | map(x -> (x, ())) | distinct | map((x, ()) -> x);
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
    for op in ["arrange", "distinct", "count", "min", "collect", "join(x)", "lift", "scale", "map(x -> x)"] {
        let error = refused(&format!("let x = input 0 : int; output \"out\" = x | {op};"));
        assert!(error.contains("needs rows of (key, val), and these are Int"), "{op}: {error}");
    }
}
