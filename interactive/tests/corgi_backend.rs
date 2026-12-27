//! The corgi backend's correctness gate: each canonical `.ddp` program must evaluate to its
//! recorded answer (`<prog>.expected`, beside it), at every worker count and over serializing
//! channels. The answers were recorded from the row backend while it lived, or by hand where
//! that backend could not run the program.
//!
//! Every evaluation goes through the server (`server::evaluate`): install, feed, tick,
//! snapshot — the same path a live install takes.

use corgi::{Handle, Heap};
use interactive::server::evaluate;
use interactive::{lower, parse};

/// Rows of integer tuples and unit values, as feed lines (`1,2`).
fn rows(rs: &[&[i64]]) -> Vec<String> {
    rs.iter().map(|f| f.iter().map(i64::to_string).collect::<Vec<_>>().join(",")).collect()
}

/// Per-program inputs (arity matches each `.ddp`'s `input N` usage).
fn inputs_for(prog: &str) -> Vec<Vec<String>> {
    let edges = rows(&[&[1, 2], &[2, 3], &[3, 4], &[5, 6], &[4, 2]]);
    match prog {
        "reach" => vec![edges, rows(&[&[1]])],
        "scc" => vec![edges.clone()],
        // cc_stages: components {1, 2, 3, 4} and {5, 6}.
        "cc_stages" => vec![edges.clone()],
        // cc_records: the same edges, keyed by source; components {1, 2, 3, 4} and {5, 6}.
        "cc_records" => vec![[(1, 2), (2, 3), (3, 4), (5, 6), (4, 2)].iter().map(|(s, d)| format!("{s} val={d}")).collect()],
        // kcore: the same edges. Symmetrized they leave a 2-core of {2, 3, 4} and peel
        // 1, 5 and 6 away, so the fixpoint has to retract as well as accumulate.
        "kcore" => vec![edges],
        // stable: edges (l_node, l_pref, r_node, r_pref)
        "stable" => vec![rows(&[&[1, 1, 10, 1], &[1, 2, 11, 1], &[2, 1, 10, 2], &[2, 2, 11, 2]])],
        "unnest" => vec![rows(&[&[1, 2], &[3, 4]])],
        "adt" => vec![edges.clone()],
        // ast: any pairs.
        "ast" => vec![edges],
        "binders" => vec![rows(&[&[1, 2], &[3, 4]])],
        // join_fallback: two keyed relations with overlapping keys (incl. a key with fanout).
        "join_fallback" => vec![
            rows(&[&[1, 10], &[2, 20], &[2, 21], &[3, 30]]),
            rows(&[&[1, 5], &[2, 6], &[4, 7]]),
        ],
        // scalar_ops: (key, a, b) triples; a values straddle the `> 2` and `= -5` tests.
        "scalar_ops" => vec![rows(&[&[1, 1, 9], &[1, 4, 8], &[2, 3, 7], &[3, -5, 6], &[3, 2, 5]])],
        "sum_ops" => vec![rows(&[&[1, 10], &[2, 20], &[2, 21]])],
        // reduce_term: keys with one value, several, and a repeated one.
        "reduce_term" => vec![rows(&[&[1, 10], &[2, 20], &[2, -21], &[2, 20], &[3, 30], &[3, 5]])],
        // sum_skew: any keyed pairs — the skew is in the program, not the data.
        "sum_skew" => vec![rows(&[&[1, 10], &[2, 20], &[2, 21], &[3, 30]])],
        "case_ops" => vec![rows(&[&[1, 10], &[2, 20], &[3, 14], &[3, 30]])],
        // lambda_slots: values on both sides of the `3` its sums split at, and a cycle.
        "lambda_slots" => vec![rows(&[&[1, 2], &[2, 3], &[3, 4], &[5, 6], &[4, 2], &[6, 5]])],
        // pair_keys: composite keys with overlap, fanout, and one-sided keys on both sides.
        "pair_keys" => vec![
            rows(&[&[1, 1, 10], &[1, 2, 20], &[2, 1, 30], &[2, 1, 31], &[9, 9, 90]]),
            rows(&[&[1, 1, 5], &[2, 1, 6], &[3, 3, 7]]),
        ],
        "signed_min" => vec![rows(&[
            &[1, 0],
            &[1, -1],
            &[1, -3],
            &[2, 5],
            &[2, -2],
        ])],
        // f64_math: (key, a, b) with x = a / 4, y = b / 2: negatives, zero, and a key with
        // two rows; then (key, n) integer exponents for the join, one key unmatched.
        "registered" => vec![rows(&[&[1], &[3], &[-4]])],
        "f64_math" => vec![
            rows(&[&[1, 10, 1], &[2, -6, 3], &[3, 0, -1], &[4, 9, 0], &[5, -1, -4], &[5, 7, 5]]),
            rows(&[&[1, 2], &[2, 3], &[3, -1], &[5, 0]]),
        ],
        // tour: edges (with a cycle and a chord) + roots.
        "tour" => vec![
            rows(&[&[1, 2], &[2, 3], &[3, 1], &[3, 4], &[5, 2]]),
            rows(&[&[1], &[5]]),
        ],
        other => panic!("no inputs configured for {other}"),
    }
}

/// Evaluate `prog` and assert the output is its recorded answer.
fn assert_matches_expected(prog: &str) {
    // Fixtures pinning individual lowerings live with the gate (tests/programs); the
    // algorithm programs double as examples and stay in examples/programs.
    let fixture = format!("{}/tests/programs/{prog}.ddp", env!("CARGO_MANIFEST_DIR"));
    let path = if std::path::Path::new(&fixture).exists() {
        fixture
    } else {
        format!("{}/examples/programs/{prog}.ddp", env!("CARGO_MANIFEST_DIR"))
    };
    register_test_functions();
    let src = std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("{path}: {e}"));
    let mut tree = lower::lower_tree(parse::pipe::parse(&src));
    interactive::passes::optimize(&mut tree);
    let inputs = inputs_for(prog);
    let recorded = path.replace(".ddp", ".expected");
    let want = std::fs::read_to_string(&recorded)
        .unwrap_or_else(|e| panic!("{prog} has no recorded answer at {recorded}: {e}"))
        .trim_end()
        .to_string();
    // The recorded answer, up to the last bits of floats: libm's functions differ there across
    // platforms, and the answers were recorded on one.
    let got = render(&evaluate(timely::Config::process(1), &tree, &inputs));
    assert!(same_answer(&got, &want), "{prog} disagrees with its recorded answer\n got: {got}\nwant: {want}");
    // At every worker count, exactly: the exchange places each key on one worker and every
    // operator is key-local from there, so the answer must not depend on how many workers ran it.
    // 3 is in the list on purpose — it is not a power of two, so it takes the modulus path rather
    // than the mask, and it cannot divide these inputs evenly.
    for workers in [2, 3, 4] {
        assert_eq!(
            render(&evaluate(timely::Config::process(workers), &tree, &inputs)),
            got,
            "{prog} at {workers} worker(s) disagrees with one worker",
        );
    }
    // The same programs again with serializing channels, so every exchanged container makes the
    // round trip through the wire format. This is the multi-process path: `Config::process` above
    // hands containers between threads as typed values and never encodes a byte.
    assert_eq!(
        render(&evaluate(serializing(3), &tree, &inputs)),
        got,
        "{prog} over serializing channels disagrees with one worker",
    );
}

/// Whether rendered answers agree, each float to within four units in the last place.
fn same_answer(got: &str, want: &str) -> bool {
    /// A line with each float replaced by `#`, and its floats: a word between the syntax's
    /// punctuation that reads as a float and not as an integer.
    fn split(line: &str) -> (String, Vec<f64>) {
        let (mut text, mut floats) = (String::new(), Vec::new());
        for word in line.split_inclusive(|c: char| "(), ".contains(c)) {
            let (word, punctuation) = word.split_at(word.trim_end_matches(|c: char| "(), ".contains(c)).len());
            match word.parse::<f64>() {
                Ok(x) if word.parse::<i64>().is_err() => { text.push('#'); floats.push(x) }
                _ => text.push_str(word),
            }
            text.push_str(punctuation);
        }
        (text, floats)
    }
    let close = |a: f64, b: f64| a == b || (a.is_nan() && b.is_nan()) || (a.signum() == b.signum() && (a.to_bits() as i64 - b.to_bits() as i64).abs() <= 4);
    got.lines().count() == want.lines().count() && got.lines().zip(want.lines()).all(|(g, w)| {
        let ((gt, gf), (wt, wf)) = (split(g), split(w));
        gt == wt && gf.len() == wf.len() && gf.iter().zip(&wf).all(|(&a, &b)| close(a, b))
    })
}

/// A program's output as text, one row per line: the export's name, then the row's key, value
/// and diff, as a feed writes them.
fn render(out: &std::collections::BTreeMap<String, interactive::runtime::container::Updates>) -> String {
    out.iter()
        .flat_map(|(name, updates)| updates.rows().into_iter().map(move |(k, v, d)| format!("{name} {k} {v} {d}")))
        .collect::<Vec<_>>()
        .join("\n")
}

/// `n` worker threads whose exchange channels serialize — the wire format in the loop.
fn serializing(n: usize) -> timely::Config {
    timely::Config {
        communication: timely::CommunicationConfig::ProcessBinary(n),
        worker: timely::WorkerConfig::default(),
    }
}

#[test] fn reach() { assert_matches_expected("reach"); }
#[test] fn scc() { assert_matches_expected("scc"); }

#[test]
fn scc_with_explicit_anchors_matches_shorthand() {
    let src = include_str!("../examples/programs/scc.ddp");
    let explicit = src.replace("join(fwd::labels", "join(outer::fwd::labels")
        .replace("join(bwd::labels", "join(outer::bwd::labels")
        .replace("output \"result\" = outer::scc", "output \"result\" = ::outer::scc")
        .replace("bwd: {", "bwd: { let observed = outer::fwd::labels;");
    let inputs = inputs_for("scc");
    let original = lower::lower_tree(parse::pipe::parse(src));
    let anchored = lower::lower_tree(parse::pipe::parse(&explicit));
    let want = render(&evaluate(timely::Config::process(1), &original, &inputs));
    let got = render(&evaluate(timely::Config::process(1), &anchored, &inputs));
    assert_eq!(got, want);
    assert_eq!(got, include_str!("../examples/programs/scc.expected").trim_end());
}
#[test] fn cc_stages() { assert_matches_expected("cc_stages"); }
#[test] fn cc_records() { assert_matches_expected("cc_records"); }
#[test] fn kcore() { assert_matches_expected("kcore"); }
#[test] fn stable() { assert_matches_expected("stable"); }
#[test] fn unnest() { assert_matches_expected("unnest"); }
#[test] fn adt() { assert_matches_expected("adt"); }
#[test] fn ast() { assert_matches_expected("ast"); }
#[test] fn binders() { assert_matches_expected("binders"); }
#[test] fn join_fallback() { assert_matches_expected("join_fallback"); }
#[test] fn scalar_ops() { assert_matches_expected("scalar_ops"); }
#[test] fn sum_ops() { assert_matches_expected("sum_ops"); }
#[test] fn sum_skew() { assert_matches_expected("sum_skew"); }
#[test] fn case_ops() { assert_matches_expected("case_ops"); }
#[test] fn lambda_slots() { assert_matches_expected("lambda_slots"); }

#[test] fn tour() { assert_matches_expected("tour"); }
#[test] fn pair_keys() { assert_matches_expected("pair_keys"); }
#[test] fn signed_min() { assert_matches_expected("signed_min"); }
#[test] fn f64_math() { assert_matches_expected("f64_math"); }
#[test] fn reduce_term() { assert_matches_expected("reduce_term"); }
#[test] fn registered() {
    assert_matches_expected("registered");
    // And the program does what it says: the refinement from 1 and 3 reaches every
    // number from 1 to 39 (grow stops at 20, so its last children are 38 and 39), and
    // -4 has no children.
    register_test_functions();
    let src = std::fs::read_to_string(format!("{}/tests/programs/registered.ddp", env!("CARGO_MANIFEST_DIR"))).unwrap();
    let tree = lower::lower_tree(parse::pipe::parse(&src));
    let out = evaluate(timely::Config::process(2), &tree, &inputs_for("registered"));
    let mut cells: Vec<i64> = out["cells"].rows().iter().map(|(k, _, _)| k.parse().unwrap()).collect();
    cells.sort();
    let mut want: Vec<i64> = (1..40).collect();
    want.insert(0, -4);
    assert_eq!(cells, want);
    assert_eq!(out["joined"].len(), 40);
}

/// A host kernel from its name, shapes and body.
struct Kernel { name: &'static str, input: corgi::Shape, output: corgi::Shape, body: fn(&mut Heap<'_>, Handle) -> Handle }

impl corgi::HostKernel for Kernel {
    fn name(&self) -> &str { self.name }
    fn input(&self) -> &corgi::Shape { &self.input }
    fn output(&self) -> &corgi::Shape { &self.output }
    fn eval(&self, h: &mut Heap<'_>, input: Handle) -> Handle { (self.body)(h, input) }
}

/// Register the function `name` of arguments `args`: its input is `()`, or the tuple of them.
fn register(name: &'static str, args: Vec<corgi::Shape>, output: corgi::Shape, body: fn(&mut Heap<'_>, Handle) -> Handle) -> interactive::lambda::Function {
    let input = if args.is_empty() { corgi::Shape::Unit } else { corgi::Shape::Prod(args) };
    let f: interactive::lambda::Function = std::sync::Arc::new(Kernel { name, input, output, body });
    interactive::lambda::register(std::sync::Arc::clone(&f));
    f
}

/// Take the first argument of a registered call.
fn first(h: &mut Heap<'_>, input: Handle) -> Handle {
    let arg = h.field_of(&input, 0);
    h.release(input);
    arg
}

/// The functions `registered.ddp` calls. Registering again replaces, so every test may do it.
fn register_test_functions() {
    use corgi::Shape;
    let (int, list) = (|| Shape::Int, |s| Shape::List(Box::new(s)));
    // A cell's children: two, while the cell is small and positive; none after.
    register("grow", vec![int()], list(Shape::Prod(vec![int(), int()])), |h, input| {
        let arg = first(h, input);
        let (mut ends, mut kids, mut parents) = (Vec::new(), Vec::new(), Vec::new());
        for &n in h.ints(&arg).iter() {
            if (1..20).contains(&n) { kids.extend([2 * n, 2 * n + 1]); parents.extend([n, n]) }
            ends.push(kids.len());
        }
        h.release(arg);
        let fields = [h.i64(kids), h.i64(parents)];
        let pairs = h.prod(fields);
        h.list_from_ends(ends, pairs).unwrap()
    });
    // A float from a pair of ints.
    register("blend", vec![Shape::Prod(vec![int(), int()])], Shape::Float, |h, input| {
        let pair = first(h, input);
        let (a, b) = h.unpair(pair);
        let out = h.ints(&a).iter().zip(h.ints(&b).iter()).map(|(&a, &b)| (a as f64).sqrt() - b as f64 / 3.0).collect();
        h.release(a);
        h.release(b);
        h.f64(out)
    });
    // A nested shape: (n * 3, [divisors of n under 5]).
    register("describe", vec![int()], Shape::Prod(vec![Shape::Prod(vec![int()]), list(int())]), |h, input| {
        let arg = first(h, input);
        let (mut ends, mut divisors, mut tripled) = (Vec::new(), Vec::new(), Vec::new());
        for &n in h.ints(&arg).iter() {
            divisors.extend((1..5).filter(|d| n % d == 0));
            ends.push(divisors.len());
            tripled.push(3 * n);
        }
        h.release(arg);
        let (tripled, divisors) = (h.i64(tripled), h.i64(divisors));
        let fields = [h.prod([tripled]), h.list_from_ends(ends, divisors).unwrap()];
        h.prod(fields)
    });
    // No arguments: the call passes a `Unit` column, so it still runs once per row.
    register("seven", vec![], int(), |h, input| {
        let rows = h.rows(&input);
        h.release(input);
        h.i64(vec![7; rows])
    });
    register("double", vec![int()], int(), |h, input| {
        let arg = first(h, input);
        let out = h.ints(&arg).iter().map(|x| 2 * x).collect();
        h.release(arg);
        h.i64(out)
    });
}

/// A filter predicate must be an `Int`: a tuple is rejected rather than keeping nothing.
#[test]
fn filter_requires_an_int_predicate() {
    let mut tree = lower::lower_tree(parse::pipe::parse(r#"input 0 as rows : ((int, int), ()); output "result" = rows | filter((k, ()) -> k);"#));
    interactive::passes::optimize(&mut tree);
    let inputs = vec![rows(&[&[1, 10], &[0, 20]])];
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || evaluate(timely::Config::process(1), &tree, &inputs)));
    assert!(result.is_err(), "accepted a tuple filter predicate");
}

/// A call whose argument does not have the declared shape is rejected when the program is typed.
#[test]
fn call_argument_shapes_are_checked() {
    register_test_functions();
    // `blend` takes a pair; pass it an Int.
    let mut tree = lower::lower_tree(parse::pipe::parse(r#"input 0 as rows : ((int), ()); output "result" = rows | map(((n), ()) -> ((n), (n call blend)));"#
));
    interactive::passes::optimize(&mut tree);
    let inputs = vec![rows(&[&[1], &[2]])];
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || evaluate(timely::Config::process(1), &tree, &inputs)));
    assert!(result.is_err(), "ran a call with a mis-shaped argument");
}

/// Registering a name again replaces the function. A keyword can never be called, so it cannot
/// be registered.
#[test]
fn reregistering_a_function_replaces_it() {
    let one = || register("reregistered", vec![corgi::Shape::Int], corgi::Shape::Int, first);
    let first = one();
    assert!(std::sync::Arc::ptr_eq(&first, &interactive::lambda::lookup("reregistered").unwrap()));
    let second = one();
    assert!(std::sync::Arc::ptr_eq(&second, &interactive::lambda::lookup("reregistered").unwrap()));
    assert!(std::panic::catch_unwind(|| register("let", vec![], corgi::Shape::Int, |_, x| x)).is_err());
}

#[test]
fn join_projects_the_same_row_as_map() {
    use interactive::server::{host_time, Server};

    timely::execute_directly(|worker| {
        let source = r#"
            input 0 as l : (int, int);
            input 1 as r : (int, (int, int));
            let pairs = l | join(r);
            output "pairs" = pairs;
            output "identity" = l | join(r, row -> row);
            output "mapped" = pairs | map((k, (x, (y, z))) -> (y, (z, k, x)));
            output "projected" = l | join(r, (k, (x, (y, z))) -> (y, (z, k, x)));
        "#;
        let mut server = Server::new();
        let mut program = lower::lower_tree(parse::pipe::parse(source));
        interactive::passes::optimize(&mut program);
        server.install(worker, "p", &program).unwrap();
        server.feed("p", &0.into(), "1 val=10 diff=2\n2 val=20", 0).unwrap();
        server.feed("p", &1.into(), "1 val=tuple(3,4) diff=3", 0).unwrap();
        server.feed("p", &0.into(), "1 val=10 diff=-1", 1).unwrap();
        for input in [0, 1] { server.advance_input("p", &input.into(), &host_time(2)).unwrap(); }
        for (t, diff) in [(0, 6), (1, 3)] {
            for (name, key, val) in [
                ("pairs", "1", "tuple(10,tuple(3,4))"),
                ("identity", "1", "tuple(10,tuple(3,4))"),
                ("mapped", "3", "tuple(4,1,10)"),
                ("projected", "3", "tuple(4,1,10)"),
            ] {
                let rows = server.snapshot_as_of(worker, &format!("p::{name}"), &host_time(t)).unwrap().rows();
                assert_eq!(rows, vec![(key.into(), val.into(), diff)], "{name} at {t}");
            }
        }
    });
}
