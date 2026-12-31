//! Host operators: a registered operator gives, after every tick, what a calculation over the inputs
//! gives, however the inputs arrive and wherever it runs, by its own steps and by reduce. The
//! `host` oracle of `oracles/difftest.rs` puts operators in random programs.

use std::collections::BTreeMap;
use std::sync::Arc;

use corgi::{build, Root, Shape};
use interactive::operator::{self, register, HostOperator, HostState};
use interactive::passes::Config;
use interactive::plan::ddp::DdpStage;
use interactive::runtime::container::Updates;
use interactive::runtime::diffs::Diffs;
use interactive::scope_ir::{Program, Source};
use interactive::server::{evaluate, evaluate_labelled, host_time, InputId, Server};
use interactive::{lower, parse, plan};
use timely::progress::Antichain;

/// The greatest `n` values of each key, where `n` is the sum of the key's rows in the second input.
struct Best;

#[derive(Default)]
struct Kept {
    keys: BTreeMap<i64, (BTreeMap<i64, i64>, i64)>,
    given: BTreeMap<i64, Vec<i64>>,
}

fn best(values: &BTreeMap<i64, i64>, n: i64) -> Vec<i64> {
    values.iter().rev().filter(|(_, d)| **d > 0).map(|(v, _)| *v).take(n.max(0) as usize).collect()
}

impl HostOperator for Best {
    fn name(&self) -> &str { "best" }
    fn output(&self, key: &Shape, inputs: &[Shape]) -> Result<Shape, String> {
        if *key != Shape::Int || inputs != [Shape::Int, Shape::Int] { return Err("needs two inputs of (Int, Int)".into()); }
        Ok(Shape::Int)
    }
    fn reduce(&self, inputs: &[Updates]) -> (Root, Diffs) {
        let values = ints(&inputs[0]).into_iter().map(|(_, v, d)| (v, d)).collect();
        let found = best(&values, ints(&inputs[1]).into_iter().map(|(_, v, d)| v * d).sum());
        (build(|h| h.i64(found.clone())).unwrap(), vec![1; found.len()].into())
    }
    fn start(&self) -> Box<dyn HostState> { Box::new(Kept::default()) }
}

fn ints(updates: &Updates) -> Vec<(i64, i64, i64)> {
    let (k, v) = (updates.keys.root().ints(), updates.vals.root().ints());
    (0..updates.len()).map(|i| (k[i], v[i], updates.diffs.ints()[i])).collect()
}

fn updates(rows: &[(i64, i64, i64)]) -> Updates {
    let column = |f: fn(&(i64, i64, i64)) -> i64| build(|h| h.i64(rows.iter().map(f).collect())).unwrap();
    Updates { keys: column(|r| r.0), vals: column(|r| r.1), diffs: rows.iter().map(|r| r.2).collect::<Vec<_>>().into() }
}

impl HostState for Kept {
    fn step(&mut self, changes: &[Updates]) -> Updates {
        let mut touched = std::collections::BTreeSet::new();
        for (k, v, d) in ints(&changes[0]) {
            *self.keys.entry(k).or_default().0.entry(v).or_default() += d;
            touched.insert(k);
        }
        for (k, v, d) in ints(&changes[1]) {
            self.keys.entry(k).or_default().1 += v * d;
            touched.insert(k);
        }
        let mut out = Vec::new();
        for k in touched {
            let (values, n) = &self.keys[&k];
            let now = best(values, *n);
            let old = self.given.insert(k, now.clone()).unwrap_or_default();
            out.extend(old.into_iter().map(|v| (k, v, -1)));
            out.extend(now.into_iter().map(|v| (k, v, 1)));
        }
        updates(&out)
    }
}

/// The rows the operator reads and gives both pass through other operators, so that every pass has
/// something to do on either side of it.
const PROGRAM: &str = r#"
    input rows : (int, (int, int));
    input limits : (int, int);
    let sums = rows | map((k, (x, y)) -> (k, (x, y) add));
    let top = sums | host best(limits);
    output found = top | map((k, v) -> (k, (v, 1) add));
    output joined = top | join(limits);
"#;

/// The program with the operator's definition in place of its steps.
fn by_reduce() -> String { PROGRAM.replace("host best", "host reduce best") }

type Row = (i64, i64, i64, i64);

/// Rows and limits of a tick: added, and half of them taken back three ticks later.
fn feeds(tick: u64) -> (Vec<Row>, Vec<(i64, i64, i64)>) {
    let hash = |n: u64| (n + 1).wrapping_mul(0x9E37_79B9_7F4A_7C15).rotate_left(29).wrapping_mul(0xBF58_476D_1CE4_E5B9) >> 7;
    let row = |tick: u64, i: u64| { let h = hash(8 * tick + i); ((h % 5) as i64, (h / 5 % 20) as i64, (h / 100 % 20) as i64) };
    let (mut rows, mut limits) = (Vec::new(), Vec::new());
    for i in 0..8 {
        let (k, x, y) = row(tick, i);
        rows.push((k, x, y, 1));
        if tick >= 3 && i % 2 == 0 { let (k, x, y) = row(tick - 3, i); rows.push((k, x, y, -1)); }
    }
    // Some ticks change no limit, and then one input is empty.
    if tick % 4 == 0 { limits.extend((0..5).map(|k| (k, 1 + ((tick / 4 + k as u64) % 3) as i64, 1))); }
    if tick % 4 == 2 && tick > 4 { limits.extend((0..5).map(|k| (k, 1 + (((tick - 6) / 4 + k as u64) % 3) as i64, -1))); }
    (rows, limits)
}

/// What `found` holds after `tick`, by calculation.
fn expected(tick: u64) -> Vec<(String, String, i64)> {
    let mut keys = BTreeMap::<i64, (BTreeMap<i64, i64>, i64)>::new();
    for tick in 0..=tick {
        let (rows, limits) = feeds(tick);
        for (k, x, y, d) in rows { *keys.entry(k).or_default().0.entry(x + y).or_default() += d; }
        for (k, n, d) in limits { keys.entry(k).or_default().1 += n * d; }
    }
    let mut out: Vec<_> = keys.iter().flat_map(|(k, (values, n))| best(values, *n).into_iter().map(move |v| (*k, v + 1))).collect();
    out.sort();
    out.into_iter().map(|(k, v)| (k.to_string(), v.to_string(), 1)).collect()
}

fn feed(server: &mut Server, program: &str, tick: u64) {
    let (rows, limits) = feeds(tick);
    for (k, x, y, d) in rows { server.feed(program, &"rows".into(), &format!("{k} val={x},{y} diff={d}"), tick).unwrap(); }
    for (k, n, d) in limits { server.feed(program, &"limits".into(), &format!("{k} val={n} diff={d}"), tick).unwrap(); }
}

fn seal(server: &mut Server, program: &str, tick: u64) {
    for input in ["rows", "limits"] { server.seal(program, &input.into(), &Antichain::from_elem(host_time(tick + 1))).unwrap(); }
}

const TICKS: u64 = 24;

/// One worker or several, with passes and without, each tick alone or several released together.
#[test]
fn every_tick_agrees_with_a_calculation() {
    register(Arc::new(Best));
    for (source, workers, every, passes) in [PROGRAM.to_owned(), by_reduce()].iter().flat_map(|source| {
        [(1, 1, true), (1, 1, false), (3, 1, true), (1, 5, true), (3, 5, false)].map(|(w, e, p)| (source.clone(), w, e, p))
    }) {
        let text = source.clone();
        let seen = timely::execute(timely::Config::process(workers), move |worker| {
            let mut server = Server::new();
            server.set_passes(if passes { Config::all() } else { Config::none() });
            server.install(worker, "p", &lower::lower_tree(parse::pipe::parse(&text))).unwrap();
            let mut seen = Vec::new();
            for tick in 0..TICKS {
                if worker.index() == 0 { feed(&mut server, "p", tick); }
                if (tick + 1) % every != 0 { continue; }
                seal(&mut server, "p", tick);
                server.spin(worker);
                // Every tick answers for itself, also those released together.
                for t in tick + 1 - every..=tick {
                    seen.push((t, server.snapshot_as_of(worker, "p::found", &host_time(t)).unwrap().rows()));
                }
            }
            seen
        }).unwrap().join().into_iter().next().unwrap().unwrap();
        assert!(seen.iter().map(|(_, rows)| rows.len()).sum::<usize>() > 100);
        for (tick, rows) in seen {
            assert_eq!(rows, expected(tick), "tick {tick}, {workers} workers, {every} at once, passes {passes}:\n{source}");
        }
    }
}

/// A program installed late reads the history of its imports as one step.
#[test]
fn a_late_install_agrees() {
    register(Arc::new(Best));
    for source in [PROGRAM.to_owned(), by_reduce()] { timely::execute_directly(|worker| {
        let text = source;
        let mut server = Server::new();
        let source = "input rows : (int, (int, int)); input limits : (int, int); output r = rows; output l = limits;";
        server.install(worker, "source", &lower::lower_tree(parse::pipe::parse(source))).unwrap();
        for tick in 0..TICKS {
            if tick == 13 {
                for name in ["source::r", "source::l"] { server.trim(name, Some(&host_time(12))).unwrap(); }
                let mut program: Program = lower::lower_tree(parse::pipe::parse(&text));
                program.bind([("rows", "source::r"), ("limits", "source::l")]).unwrap();
                assert!(program.root.imports.iter().all(|i| matches!(i.from, Source::Trace(_))));
                server.install(worker, "p", &program).unwrap();
            }
            feed(&mut server, "source", tick);
            seal(&mut server, "source", tick);
            server.spin(worker);
            if tick >= 13 { assert_eq!(server.snapshot(worker, "p::found").unwrap().rows(), expected(tick), "tick {tick}"); }
        }
    }); }
}

/// Every printed form reads back as the same program.
#[test]
fn printed_programs_plan_alike() {
    register(Arc::new(Best));
    for (source, step) in [(PROGRAM, "host best("), (&by_reduce(), "host reduce best(")] {
        for config in [Config::none(), Config::all()] {
            let first = plan::report(source, &|_| None, &config).unwrap();
            let parsed = first.emit_ddp_at(DdpStage::Parsed).unwrap().text;
            assert!(parsed.contains(&format!("sums | {step}limits)")), "{parsed}");
            assert!(first.compare_final(&plan::report(&parsed, &|_| None, &config).unwrap()).is_empty(), "{parsed}");
            let explicit = first.emit_ddp().unwrap().text;
            assert!(explicit.contains(step), "{explicit}");
            let second = plan::report(&explicit, &|_| None, &Config::none()).unwrap();
            assert!(first.compare_final(&second).is_empty(), "{explicit}");
        }
    }
}

/// Reading and printing a program does not need its operators. Validation does.
#[test]
fn an_operator_that_is_not_registered() {
    let source = PROGRAM.replace("best", "missing");
    let print = |text: &str| plan::report(text, &|_| None, &Config::all()).unwrap().emit_ddp_at(DdpStage::Parsed).unwrap().text;
    let printed = print(&source);
    assert!(printed.contains("sums | host missing(limits)"), "{printed}");
    assert_eq!(print(&printed), printed);
    refused(&source, "no operator `missing` is registered");
}

/// The operator reads fields that no other reader of its input wants, and whatever is read of its
/// own output.
#[test]
fn unread_output_does_not_change_the_input() {
    register(Arc::new(Best));
    let src = r#"
        input 0 as rows : (int, int);
        input 1 as limits : (int, int);
        let doubled = rows | map((k, v) -> (k, (v, v) add));
        output keys = doubled | host best(limits | map((k, n) -> (k, (n, 1) add))) | map((k, _) -> (k, ()));
    "#;
    let inputs: Vec<Vec<String>> = vec![(0..9).map(|v| format!("1 val={v}")).collect(), vec!["1 val=3".into()]];
    for config in [Config::none(), Config::all()] {
        let program = plan::report(src, &|_| None, &config).unwrap().stages.pop().unwrap().program;
        let rows = evaluate(timely::Config::process(2), &program, &inputs)["keys"].rows();
        assert_eq!(rows.iter().map(|(k, _, d)| (k.as_str(), *d)).collect::<Vec<_>>(), [("1", 4)]);
    }
}

fn refused(src: &str, why: &str) {
    let program = lower::lower_tree(parse::pipe::parse(src));
    let e = match interactive::validate::validate(&program, &|_| None) { Ok(_) => panic!("accepted {src}"), Err(e) => e.join("; ") };
    assert!(e.contains(why), "expected {why} in {e}");
}

#[test]
fn misuse_is_refused_before_rendering() {
    register(Arc::new(Best));
    let inputs = "input a : (int, int); input b : (int, int); input c : ((int, int), int);";
    refused(&format!("{inputs} output x = a | host best;"), "best: needs two inputs");
    refused(&format!("{inputs} output x = a | host best(c);"), "best keys");
    refused(&format!("{inputs} output x = a | map((k, v) -> (k, v, v)) | host best(b);"), "needs rows of (key, val)");
    refused(&format!("{inputs} l: {{ let x = a | host best(b); }} output x = l::x;"), "`host reduce best` computes the same");
}

/// A region keeps its parent's times.
#[test]
fn a_region_can_hold_one() {
    register(Arc::new(Best));
    let program = lower::lower_tree(parse::pipe::parse(
        "input a : (int, int); input b : (int, int); let s = region { let kept = a | host best(b); }; output x = s::kept;"));
    interactive::validate::validate(&program, &|_| None).unwrap();
}

/// In a loop, an operator's definition takes part in the fixed point, as edges come and go. Each
/// node passes on the greatest label that has reached it.
#[test]
fn a_loop_can_reduce_by_one() {
    register(Arc::new(Best));
    let source = |greatest: &str| format!(r#"
        input edges : (int, int);
        input labels : (int, int);
        input one : (int, int);
        spread: {{
            var all : (int, int);
            let kept = all | {greatest};
            set all = labels + (kept | join(edges, (_, (label, to)) -> (to, label)));
        }}
        output found = spread::kept;
    "#);
    let native = source("map((k, v) -> (k, v neg)) | min | map((k, v) -> (k, v neg))");
    for workers in [1, 3] {
        let seen = [native.clone(), source("host reduce best(one)")].map(|text| {
            timely::execute(timely::Config::process(workers), move |worker| {
                let mut server = Server::new();
                server.install(worker, "p", &lower::lower_tree(parse::pipe::parse(&text))).unwrap();
                (0..12u64).map(|tick| {
                    if worker.index() == 0 {
                        let mut feed = |input: &str, row: String| server.feed("p", &input.into(), &row, tick).unwrap();
                        if tick == 0 { for k in 0..12 { feed("one", format!("{k} val=1")); feed("labels", format!("{k} val={}", k * 7 % 12)); } }
                        for i in 0..4 { feed("edges", format!("{} val={}", (tick * 5 + i * 3) % 12, (tick * 7 + i) % 12)); }
                        if tick >= 3 { let old = tick - 3; for i in 0..4 { feed("edges", format!("{} val={} diff=-1", (old * 5 + i * 3) % 12, (old * 7 + i) % 12)); } }
                    }
                    for input in ["edges", "labels", "one"] { server.seal("p", &input.into(), &Antichain::from_elem(host_time(tick + 1))).unwrap(); }
                    server.spin(worker);
                    server.snapshot(worker, "p::found").unwrap().rows()
                }).collect::<Vec<_>>()
            }).unwrap().join().into_iter().next().unwrap().unwrap()
        });
        assert!(seen[0].iter().all(|rows| rows.len() == 12) && seen[0].windows(2).any(|w| w[0] != w[1]));
        assert_eq!(seen[0], seen[1], "{workers} workers");
    }
}

#[test]
#[should_panic(expected = "needs concrete shapes. Move it to the caller")]
fn a_function_cannot_use_one() {
    register(Arc::new(Best));
    lower::lower_tree(parse::pipe::parse("func f<T> { input x : (T, int); output y = x | host best(x); } input a : (int, int); let r = call f { x = a }; output x = r::y;"));
}

/// An output is explained by its key's rows in every input.
#[test]
fn an_explanation_has_the_rows_of_the_key() {
    register(Arc::new(Best));
    let program = lower::lower_tree(parse::pipe::parse("input 0 as a : (int, int); input 1 as b : (int, int); output x = a | host best(b);"));
    let mut explained = interactive::explain::explain(&program);
    interactive::passes::optimize(&mut explained);
    let inputs = [
        (InputId::Number(0), vec!["1 val=5".into(), "1 val=6".into(), "2 val=7".into()]),
        (InputId::Number(1), vec!["1 val=1".into(), "2 val=1".into()]),
        (InputId::Name("query".into()), vec!["1 val=tuple(6,0)".into()]),
    ].into();
    let out = evaluate_labelled(timely::Config::process(1), &explained, &inputs);
    let demanded = |i: usize| out[&format!("demand_{i}")].rows().into_iter().map(|r| r.0).collect::<Vec<_>>();
    assert_eq!((demanded(0), demanded(1)), (vec!["1".to_string(); 2], vec!["1".to_string()]));
}

/// The present values of either input, in no order and as several updates each.
struct Scattered;
struct ScatteredState(BTreeMap<(i64, i64), i64>);
impl HostOperator for Scattered {
    fn name(&self) -> &str { "scattered" }
    fn output(&self, _: &Shape, inputs: &[Shape]) -> Result<Shape, String> {
        if inputs == [Shape::Int, Shape::Int] { Ok(Shape::Int) } else { Err("needs two inputs of ints".into()) }
    }
    fn reduce(&self, inputs: &[Updates]) -> (Root, Diffs) {
        let read = inputs.iter().map(ints).collect::<Vec<_>>();
        for rows in &read { assert!(rows.windows(2).all(|w| w[0].1 < w[1].1) && rows.iter().all(|r| r.2 != 0), "{rows:?}"); }
        let mut sums = BTreeMap::new();
        for (_, v, d) in read.iter().flatten() { *sums.entry(*v).or_insert(0) += d; }
        let present: Vec<i64> = sums.into_iter().filter(|s| s.1 > 0).map(|s| s.0).rev().collect();
        let vals: Vec<i64> = present.iter().chain(&present).copied().chain([7, 7]).collect();
        let diffs: Vec<i64> = present.iter().map(|_| 3).chain(present.iter().map(|_| -2)).chain([1, -1]).collect();
        (build(|h| h.i64(vals)).unwrap(), diffs.into())
    }
    fn start(&self) -> Box<dyn HostState> { Box::new(ScatteredState(BTreeMap::new())) }
}
impl HostState for ScatteredState {
    fn step(&mut self, changes: &[Updates]) -> Updates {
        let mut out = vec![];
        for (k, v, d) in changes.iter().rev().flat_map(ints) {
            let sum = self.0.entry((k, v)).or_default();
            let was = *sum > 0;
            *sum += d;
            out.extend([(k, v, i64::from(*sum > 0) + 5), (k, v, -i64::from(was) - 5)]);
        }
        updates(&out)
    }
}

/// Definitions read rows in order, and neither they nor steps need to consolidate what they give.
#[test]
fn output_need_not_be_consolidated() {
    register(Arc::new(Scattered));
    let rows = |of: fn(i64) -> i64| updates(&(0..24).map(|i| (i % 3, of(i / 3), 1)).collect::<Vec<_>>());
    operator::check(&Scattered, &[rows(|v| v), rows(|v| 10 - v)], 0..100).unwrap();
    let inputs: Vec<Vec<String>> = vec![(0..9).rev().map(|v| format!("{} val={v}", v % 2)).collect(), (5..12).map(|v| format!("{} val={v}", v % 2)).collect()];
    for step in ["host", "host reduce"] {
        let src = format!("input 0 as a : (int, int); input 1 as b : (int, int); output x = a | {step} scattered(b);");
        let seen = evaluate(timely::Config::process(2), &lower::lower_tree(parse::pipe::parse(&src)), &inputs)["x"].rows();
        let mut wanted: Vec<_> = (0..12).map(|v| ((v % 2).to_string(), v.to_string(), 1)).collect();
        wanted.sort_by_key(|r| (r.0.clone(), r.1.parse::<i64>().unwrap()));
        assert_eq!(seen, wanted, "{step}");
    }
}

#[test]
fn the_steps_add_up_to_the_definition() {
    let rows = |values: std::ops::Range<i64>| updates(&values.flat_map(|v| [(1, v, 1), (2, v, 1), (3, v, 1)]).collect::<Vec<_>>());
    operator::check(&Best, &[rows(0..6), rows(-1..4)], 0..200).unwrap();
}
