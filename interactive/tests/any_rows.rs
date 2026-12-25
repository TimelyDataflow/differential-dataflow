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
    for (op, name) in [("arrange", "arrange"), ("min", "min"), ("collect", "collect"),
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

/// `count` counts each row, however many fields it has and however they are written.
#[test]
fn count_counts_each_row() {
    // Each `x` has the rows `x, x` and `x, 0`, written below as one number. The input holds 3 twice.
    let expected = [(0, 2), (10, 1), (11, 1), (30, 2), (33, 2), (50, 1), (55, 1)].map(|(x, n)| (x.to_string(), n.to_string(), 1));
    for (row, zero, pattern) in [
        ("(x, x)", "(x, 0)", "(x, y)"),
        ("(x, x, 1)", "(x, 0, 1)", "(x, y, _)"),
        ("((x, x), ())", "((x, 0), ())", "((x, y), ())"),
    ] {
        let text: &'static str = Box::leak(format!(r#"
            let xs = input 0 : List(int) | flatmap(w -> w);
            let rows = (xs | map(x -> {row})) + (xs | map(x -> {zero}));
            output "out" = rows | count | map(({pattern}, n) -> (((x, 10) mul, y) add, n));
        "#).into_boxed_str());
        for config in [Config::none(), Config::default(), Config::all()] {
            for workers in [1, 2] { assert_eq!(run(text, config, workers), expected, "{row}: {config:?}"); }
        }
    }
    let bare = run("output \"out\" = input 0 : List(int) | flatmap(w -> w) | count;", Config::default(), 1);
    assert_eq!(bare, [(0, 1), (1, 1), (3, 2), (5, 1)].map(|(x, n)| (x.to_string(), n.to_string(), 1)));
    let fields = "struct Cell = { row: int, col: int }; output \"out\" = input 0 : Cell | count;";
    let shape = plan::report(fields, &|_| None, &Config::none()).unwrap().exports["out"].clone();
    assert_eq!(shape.to_string(), "((Int, Int), Int)");
}

/// Each row that a program computes needs the same inputs, however the rows between are written.
#[test]
fn explain_takes_any_row() {
    let demand = |text: &'static str, row: String| timely::execute_directly(move |worker| {
        let program = interactive::explain::explain(&lower::lower_tree(parse::pipe::parse(text)));
        let mut server = Server::new();
        server.install(worker, "p", &program).unwrap();
        server.feed("p", &0.into(), "list(1,0,3)\nlist(3,5)\nlist()", 0).unwrap();
        server.feed("p", &"query".into(), &row, 0).unwrap();
        for input in [0.into(), "query".into()] { server.seal("p", &input, &Antichain::new()).unwrap(); }
        server.snapshot_as_of(worker, &format!("p::{}", program.root.exports[0].name), &host_time(0)).unwrap().rows()
    });
    for (key, val, _) in run(PAIRS, Config::none(), 1) {
        let row = format!("{key} val=tuple({val},1)");
        let padded = demand(PAIRS, row.clone());
        assert!(!padded.is_empty(), "{row}");
        assert_eq!(demand(PROGRAM, row.clone()), padded, "{row}");
    }
}

/// Explain covers the rows a program makes along the way, whatever their shape.
#[test]
fn explain_covers_rows_without_a_key_inside_a_program() {
    let text = "let nodes = input 0 : (int, int) | map((a, _) -> a); output \"out\" = (nodes + nodes) | distinct | filter(x -> (x, 0) gt) | map(x -> (x, x));";
    interactive::explain::try_explain_with(&lower::lower_tree(parse::pipe::parse(text)), Default::default()).unwrap();
}

/// A total of each key: `scale` leaves the key as a row, and `count` adds up its diffs.
#[test]
fn scale_and_count_make_a_sum() {
    let text = "let xs = input 0 : List(int) | flatmap(w -> w); output \"out\" = xs | map(x -> (x, x)) | scale | count;";
    // The input holds 1, 0, 3, 3 and 5. The total for 0 is zero, so its row is absent.
    let expected = [(1, 1), (3, 6), (5, 5)].map(|(x, n)| (x.to_string(), n.to_string(), 1));
    for config in [Config::none(), Config::default(), Config::all()] { assert_eq!(run(text, config, 2), expected); }
    // One index, whose key is the row `scale` makes, and no map after it.
    let plan = plan::report("output \"out\" = input 0 : (int, int) | scale | count;", &|_| None, &Config::default()).unwrap().emit_ddp().unwrap().text;
    assert_eq!((plan.matches("| arrange;").count(), plan.matches("| map(").count()), (1, 1), "{plan}");
}

/// A `distinct` of bare rows is an index, and each reader that pairs the rows again uses that index:
/// one reader or several, also in a region.
#[test]
fn a_distinct_is_the_index_its_readers_use() {
    let indexes = |body: &str| {
        let text = format!("let edges = input 0 : (int, int); let nodes = edges | map((a, _) -> a) | distinct; {body}");
        let count = |config: Config| {
            let text = plan::report(&text, &|_| None, &config).unwrap().emit_ddp().unwrap().text;
            (text.matches("| arrange;").count(), text.matches("| map(").count())
        };
        (count(Config { compose_maps: false, ..Config::default() }).0, count(Config::default()))
    };
    // The index of `edges`, and one before each `distinct`. The maps left make `nodes` and flip `edges`.
    let one = "output \"a\" = nodes | map(k -> (k, ())) | join(edges);";
    assert_eq!(indexes(one), (3, (2, 1)));
    let two = format!("{one} output \"b\" = nodes | map(k -> (k, ())) | join(edges | map((a, b) -> (b, a)));");
    assert_eq!(indexes(&two), (4, (3, 2)));
    let sum = "let both = nodes + (edges | map((_, b) -> b)) | distinct; output \"a\" = both | map(k -> (k, ())) | join(edges);";
    assert_eq!(indexes(sum), (4, (3, 4)));
    // The loop's variable is not an index, so its reader builds one.
    let reach = "r: { set seen = nodes + (seen | map(k -> (k, ())) | join(edges, (_, ((), b)) -> b)) | distinct; }
        output \"a\" = r::seen | map(k -> (k, ()));";
    assert_eq!(indexes(reach), (4, (4, 6)));
    // A key that is itself a pair, with a reader that wants it so, and one that wants its fields.
    let pairs = "let d = edges | distinct; let w = d | map((a, b) -> ((a, b), ()));
        output \"a\" = w | join(edges | map(e -> (e, 1))); output \"b\" = d | map((a, b) -> (b, a)) | join(edges);";
    assert_eq!(indexes(pairs), (5, (4, 3)));
    let region = "let r = region { let a = nodes | map(k -> (k, ())) | join(edges); }; output \"a\" = r::a;";
    assert_eq!(indexes(region), (3, (2, 1)));
    let nested = "let r = region { let s = region { let a = ::nodes | map(k -> (k, ())) | join(::edges); }; let a = s::a; }; output \"a\" = r::a; output \"b\" = nodes | map(k -> (k, k));";
    assert_eq!(indexes(nested).1.0, 2);
}

/// Arrangements whose keys and values differ only in `()`, one-field tuples and nesting are one.
/// The key and the value stay apart: rows arranged by `a` do not share with rows arranged by `(a, b)`.
#[test]
fn arrangements_that_differ_only_in_shape_are_one() {
    let indexes = |by: &str, left: &str, right: &str| {
        let text = format!("let x = input 0 : (int, int);
            output \"l\" = x | map({left}) | {by} | map(_ -> (0, 0));
            output \"r\" = x | map({right}) | {by} | map(_ -> (0, 0));");
        plan::report(&text, &|_| None, &Config::default()).unwrap().emit_ddp().unwrap().text.matches("| arrange;").count()
    };
    for one in ["(a, _) -> a", "(a, _) -> (a)", "(a, _) -> (a, ())", "(a, _) -> ((a), ((), ()))"] {
        assert_eq!(indexes("count", one, "(a, _) -> ((), a)"), 1, "{one}");
    }
    assert_eq!(indexes("min", "(a, b) -> ((a, b), a)", "(a, b) -> (((a), (b, ())), (a))"), 1);
    assert_eq!(indexes("min", "(a, b) -> (a, b)", "(a, b) -> ((a, b), ())"), 2);
    assert_eq!(indexes("min", "(a, b) -> (a, b)", "(a, b) -> (b, a)"), 2);
}

/// Columns that nothing reads leave no `()` in an arrangement, lambdas keep the names they were
/// written with, and an arrangement that an output publishes keeps its shape.
#[test]
fn arrangements_are_flat_unless_published() {
    let plan = |text: &str| plan::report(text, &|_| None, &Config::default()).unwrap().emit_ddp().unwrap().text;
    let inside = plan("let x = input 0 : (int, (int, int, int));
        output \"out\" = x | map((id, (rank, _, _)) -> ((id), ((), (rank), ()))) | min | map(((id), (_, (rank), _)) -> (rank, id));");
    assert!(inside.contains("| map((id, (rank, _, _)) -> (id, rank));"), "{inside}");
    assert!(inside.contains("| map((id, rank) -> (rank, id));"), "{inside}");
    let published = plan("let x = input 0 : (int, int); output \"out\" = x | map((a, b) -> ((a, 0), (b))) | min;");
    assert!(published.contains("publish the existing arrangement"), "{published}");
    assert_eq!(published.matches("| map(").count(), 1, "{published}");
}

/// A join with a bound trace uses the trace's own arrangement, whatever shape its key has, and the
/// other side is arranged by a key of that shape. So does a loop, and a trace read by a half join.
#[test]
fn a_bound_trace_is_read_as_it_was_published() {
    use corgi::Shape::{Int, Prod, Unit};
    for (key, declared, shape) in [("k", "int", Int), ("(k)", "(int)", Prod(vec![Int])), ("(k, ())", "(int, ())", Prod(vec![Int, Unit]))] {
        for (body, arranged) in [
            (format!("t | join(q | map((k, v) -> ({key}, v)), (_, (a, b)) -> (a, b))"), 1),
            (format!("t | join(q | map((k, v) -> ({key}, v)) | min, (_, (a, b)) -> (a, b))"), 1),
            ("t | min".to_owned(), 0),
            (format!("q | map((k, v) -> ({key}, v)) | lift | half_join(t, 1, (_, ((a, b), _)) -> (a, b))"), 0),
        ] {
            let text = format!("let q = input 1 : (int, int); let t = input \"t\" : ({declared}, int); output \"out\" = {body};");
            let source = |name: &str| (name == "p::t").then(|| Prod(vec![shape.clone(), Int]));
            let plan = plan::report_bound(&text, &[("t", "p::t")], &source, &Config::default()).unwrap().emit_ddp().unwrap().text;
            assert_eq!(plan.matches("| arrange;").count(), arranged, "{plan}");
            assert!(plan.contains("Reuse the bound trace's index."), "{plan}");
        }
    }
}

/// Rows that are pairs and rows that are not, wrapped and read as they are, give the same answers
/// whichever passes run.
#[test]
fn whole_rows_as_keys_keep_every_answer() {
    let program = |row: &str, pattern: &str| format!(r#"
        let xs = input 0 : List(int) | flatmap(w -> w);
        let rows = xs | map(x -> {row});
        let once = rows | distinct;
        let wrapped = once | map(r -> (r, ()));
        let scaled = rows | map(({pattern}) -> ({row_a}, a)) | scale;
        let mixed = (once + (rows | negate) + rows) | filter(({pattern}) -> (a, 0) gt);
        loop1: {{
            let near = seen | map(({pattern}) -> (a, 1) sub) | filter(x -> (x, 0) gt) | map(x -> {row});
            set seen = once + near | distinct;
        }}
        let r = region {{ let joined = wrapped | join(mixed | map(r -> (r, 1)), (r, ((), n)) -> (r, n)); let same = once; }};
        output "out" = (r::joined | map((({pattern}), n) -> (0, (a, n))))
            + (loop1::seen | map(r -> (r, ())) | map((({pattern}), ()) -> (1, (a, 0))))
            + (r::same | count | map((({pattern}), n) -> (2, (a, n))))
            + (rows | join_function(({pattern}) -> ({row_a}, (0), a) enlist) | count | map((({pattern}), n) -> (3, (a, n))))
            + (scaled | count | map((({pattern}), n) -> (4, (a, n))))
            + (scaled | map(r -> (r, ())) | join(wrapped, (r, _) -> r) | map(({pattern}) -> (5, (a, 0))));
    "#, row_a = row.replace('x', "a"));
    let mut answers = Vec::new();
    for (row, pattern) in [("(x, (x, 2) mul)", "a, _"), ("(x, x, 1)", "a, _, _"), ("((x, 7), ())", "(a, _), ()")] {
        let text: &'static str = Box::leak(program(row, pattern).into_boxed_str());
        for bits in 0..8 {
            let config = Config { compose_maps: bits & 1 != 0, structural: bits & 2 != 0, projection: bits & 4 != 0, ..Config::default() };
            answers.push((format!("{row}: {config:?}"), run(text, config, 1 + bits % 2)));
        }
        answers.push((format!("{row}: none"), run(text, Config::none(), 1)));
    }
    assert!(answers[0].1.len() > 8, "{:?}", answers[0].1);
    for (name, answer) in &answers { assert_eq!(*answer, answers[0].1, "{name}"); }
}

/// An output without a key is refused whichever passes run.
#[test]
fn an_output_needs_a_key_under_every_config() {
    for config in [Config::none(), Config::default(), Config::all()] {
        let error = timely::execute_directly(move |worker| {
            let mut server = Server::new();
            server.set_passes(config);
            server.install(worker, "p", &lower::lower_tree(parse::pipe::parse("output \"out\" = input 0 : (int, int) | map((x, _) -> x) | distinct;"))).unwrap_err()
        });
        assert!(error.contains("output `out` needs rows of (key, val)"), "{config:?}: {error}");
    }
}

/// The passes finish when fusion is off, and a map that wraps rows meets a filter it cannot join.
#[test]
fn wrapping_after_a_filter_reaches_a_fixed_point() {
    let config = Config { structural: false, ..Config::all() };
    for body in ["edges | distinct", "edges | scale | count", "edges | scale | filter(a -> (a, 0) gt) | distinct | map(a -> (a, ()))", "edges | map(e -> (e, 2)) | scale | distinct",
        "edges | filter((a, b) -> (a, b) lt) | distinct", "edges | arrange | negate | filter((a, b) -> (a, b) lt) | distinct",
        "edges | lift | distinct | map((a, _) -> (a, a))", "edges | map((a, b) -> (b, a)) | filter((a, b) -> (a, b) lt) | negate | distinct | join(edges)"] {
        plan::report(&format!("let edges = input 0 : (int, int); output \"out\" = {body};"), &|_| None, &config).unwrap();
    }
}

/// `inspect` prints rows as the program has them, so they are not paired for it.
#[test]
fn inspect_prints_the_rows_it_is_given() {
    for body in ["xs | inspect(tap) | map(x -> (x, ()))", "xs | map(x -> (x, x)) | inspect(tap)", "(xs + xs) | distinct | inspect(tap) | map(x -> (x, ()))"] {
        let text = format!("let xs = input 0 : (int, int) | map((a, _) -> a); output \"out\" = {body}; output \"xs\" = xs | map(x -> (x, ()));");
        let shape = |config| {
            let text = plan::report(&text, &|_| None, &config).unwrap().emit_ddp().unwrap().text;
            let program = lower::lower_tree(parse::pipe::parse(&text));
            let (shapes, problems) = interactive::shapes::infer(&program, &|_| None);
            assert!(problems.conflicts.is_empty() && problems.unknown.is_empty(), "{text}");
            program.root.items.iter().find_map(|item| match item {
                interactive::scope_ir::Item::Op(interactive::scope_ir::Node::Inspect { input, .. }) => Some(shapes.of(input).unwrap().row),
                _ => None,
            }).unwrap()
        };
        assert_eq!(shape(Config::none()), shape(Config::all()), "{body}");
    }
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
            output "out" = rows | distinct | map({pattern} -> x) | count;
        "#).into_boxed_str());
        for config in [Config::none(), Config::default(), Config::all()] {
            for workers in [1, 2] { assert_eq!(run(text, config, workers), expected, "{row}: {config:?}"); }
        }
    }
}
