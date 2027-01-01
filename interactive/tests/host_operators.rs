//! Host operators: a registered operator gives, after every tick, what a calculation over the inputs
//! gives, however the inputs arrive and wherever it runs, by its steps and by its function. The
//! `host` oracle of `oracles/difftest.rs` puts operators in random programs.

use std::collections::BTreeMap;
use std::sync::{Arc, Once};

use corgi::{build, Shape};
use interactive::operator::{self, HostOperator, HostState};
use interactive::passes::Config;
use interactive::plan::ddp::DdpStage;
use interactive::runtime::container::Updates;
use interactive::scope_ir::{Program, Source};
use interactive::server::{evaluate, evaluate_labelled, host_time, InputId, Server};
use interactive::{lower, parse, plan};
use timely::progress::Antichain;

/// Once in this process, for every test.
fn register() {
    static ONCE: Once = Once::new();
    ONCE.call_once(|| { operator::register(Arc::new(Best)); operator::register(Arc::new(Scattered)); });
}

/// The greatest `n` values of each key, where `n` is the sum of the key's limits.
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
    fn input(&self) -> (Shape, Shape) { (Shape::Int, Shape::Sum(vec![Shape::Int, Shape::Int])) }
    fn output(&self) -> Shape { Shape::Int }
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

/// Rows that `Best` reads: values, and limits.
fn tagged(values: &[(i64, i64, i64)], limits: &[(i64, i64, i64)]) -> Updates {
    let all = updates(&[values, limits].concat());
    let tags = [vec![0; values.len()], vec![1; limits.len()]].concat();
    let vals = build(|h| {
        let lanes = [values, limits].map(|rows| h.i64(rows.iter().map(|r| r.1).collect()));
        h.sum_from_tags(tags, lanes.into()).unwrap()
    });
    Updates { vals: vals.unwrap(), ..all }
}

impl HostState for Kept {
    fn step(&mut self, changes: &Updates) -> Updates {
        let changes = changes.by_variant();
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
    enum Row = Value int | Limit int;
    feed rows : (int, (int, int));
    feed limits : (int, int);
    let sums = rows | map((k, (x, y)) -> (k, (x, y) add));
    let both = (sums | map((k, v) -> (k, v inject Value))) + (limits | map((k, n) -> (k, n inject Limit)));
    let top = both | host best;
    output found = top | map((k, v) -> (k, (v, 1) add));
    output joined = top | join(limits);
"#;

/// What an operator computes, as an ordinary reduce.
const BY_REDUCE: &str = "reduce((k, vs) -> (k, vs) call best)";
fn by_reduce() -> String { PROGRAM.replace("host best", BY_REDUCE) }

/// The start of a program with two inputs as one.
const BOTH: &str = "enum Row = Value int | Limit int; feed 0 as a : (int, int); feed 1 as b : (int, int);
    let both = (a | map((k, v) -> (k, v inject Value))) + (b | map((k, v) -> (k, v inject Limit)));";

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
    register();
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
    register();
    for source in [PROGRAM.to_owned(), by_reduce()] { timely::execute_directly(move |worker| {
        // Its inputs are bound to what the other program publishes.
        let text = source.replace("feed ", "input ");
        let mut server = Server::new();
        let source = "feed rows : (int, (int, int)); feed limits : (int, int); output r = rows; output l = limits;";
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
    register();
    for (source, step) in [(PROGRAM, "host best"), (&by_reduce(), "call best")] {
        for config in [Config::none(), Config::all()] {
            let first = plan::report(source, &|_| None, &config).unwrap();
            let parsed = first.emit_ddp_at(DdpStage::Parsed).unwrap().text;
            assert!(parsed.contains(step), "{parsed}");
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
    assert!(printed.contains("both | host missing"), "{printed}");
    assert_eq!(print(&printed), printed);
    refused(&source, "no operator `missing` is registered");
}

/// The operator reads fields that no other reader of its input wants, and whatever is read of its
/// own output.
#[test]
fn unread_output_does_not_change_the_input() {
    register();
    let src = format!("{BOTH} output keys = both | host best | map((k, _) -> (k, ()));");
    let inputs: Vec<Vec<String>> = vec![(0..9).map(|v| format!("1 val={v}")).collect(), vec!["1 val=3".into()]];
    for config in [Config::none(), Config::all()] {
        let program = plan::report(&src, &|_| None, &config).unwrap().stages.pop().unwrap().program;
        let rows = evaluate(timely::Config::process(2), &program, &inputs)["keys"].rows();
        assert_eq!(rows.iter().map(|(k, _, d)| (k.as_str(), *d)).collect::<Vec<_>>(), [("1", 3)]);
    }
}

/// An operator keeps every field of its input, and the rest of the program still loses those that
/// nothing reads.
#[test]
fn unread_fields_elsewhere_are_dropped() {
    register();
    let src = format!("{BOTH} output keys = both | host best | map((k, _) -> (k, ()));
        let wide = a | map((k, v) -> (k, (v, (v, 77) mul)));
        output narrow = wide | join(b, (k, ((v, _), w)) -> (k, (v, w)));");
    let planned = |config: Config| plan::report(&src, &|_| None, &config).unwrap().emit_ddp().unwrap().text;
    let whole = "wide = a | map((k, v) -> (k, (v, (v, 77) mul)));";
    assert!(planned(Config::none()).contains(whole) && !planned(Config::all()).contains(whole), "{}", planned(Config::all()));
}

fn refused(src: &str, why: &str) {
    let program = lower::lower_tree(parse::pipe::parse(src));
    let e = match interactive::validate::validate(&program, &|_| None) { Ok(_) => panic!("accepted {src}"), Err(e) => e.join("; ") };
    assert!(e.contains(why), "expected {why} in {e}");
}

#[test]
fn misuse_is_refused_before_rendering() {
    register();
    refused("feed a : (int, int); output x = a | host best;", "host best reads (");
    refused(&format!("{BOTH} output x = both | map((k, v) -> (k, v, v)) | host best;"), "needs rows of (key, val)");
    refused(&format!("{BOTH} l: {{ let x = ::both | host best; }} output x = l::x;"), "`reduce((k, vs) -> (k, vs) call best)` computes the same");
}

/// A region keeps its parent's times.
#[test]
fn a_region_can_hold_one() {
    register();
    let program = lower::lower_tree(parse::pipe::parse(
        &format!("{BOTH} let s = region {{ let kept = ::both | host best; }}; output x = s::kept;")));
    interactive::validate::validate(&program, &|_| None).unwrap();
}

/// In a loop, an operator's function takes part in the fixed point, as edges come and go. Each
/// node passes on the greatest label that has reached it.
#[test]
fn a_loop_can_reduce_by_one() {
    register();
    let source = |greatest: &str| format!(r#"
        enum Row = Value int | Limit int;
        feed edges : (int, int);
        feed labels : (int, int);
        feed one : (int, int);
        spread: {{
            var all : (int, int);
            let kept = all | {greatest};
            set all = ::labels + (kept | join(::edges, (_, (label, to)) -> (to, label)));
        }}
        output found = spread::kept;
    "#);
    let native = source("map((k, v) -> (k, v neg)) | min | map((k, v) -> (k, v neg))");
    for workers in [1, 3] {
        let seen = [native.clone(), source(&format!("map((k, v) -> (k, v inject Value)) + (::one | map((k, n) -> (k, n inject Limit))) | {BY_REDUCE}"))].map(|text| {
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

/// A loop has one coordinate if the root has none. There the steps follow the rounds, also through
/// feedback, and give what the reduce gives.
#[test]
fn a_loop_can_hold_one_if_the_root_has_no_time() {
    register();
    let source = |kept: &str| format!(r#"
        enum Row = Value int | Limit int;
        feed edges : (int, int);
        feed labels : (int, int);
        feed one : (int, int);
        spread: {{
            var all : (int, int);
            let kept = all | map((k, v) -> (k, v inject Value)) + (::one | map((k, n) -> (k, n inject Limit))) | {kept};
            set all = ::labels + (kept | join(::edges, (_, (label, to)) -> (to, label)));
        }}
        output found = spread::kept;
    "#);
    for workers in [1, 3] {
        let [steps, reduce] = [source("host best"), source(BY_REDUCE)].map(|text| {
            timely::execute(timely::Config::process(workers), move |worker| {
                let mut server = Server::new();
                let program = lower::lower_tree_at_width(parse::pipe::parse(&text), [], 0).unwrap();
                server.install(worker, "p", &program).unwrap();
                // A ring, and the greatest label goes around it.
                let lines = |f: &dyn Fn(usize) -> usize| (0..12).filter(|k| k % worker.peers() == worker.index()).map(|k| format!("{k} val={}", f(k))).collect::<Vec<_>>().join("\n");
                let inputs = [("edges", lines(&|k| (k + 1) % 12)), ("labels", lines(&|k| k * 7 % 12)), ("one", lines(&|_| 1))];
                for (input, rows) in &inputs { server.feed_now("p", &(*input).into(), rows).unwrap(); }
                for (input, _) in &inputs { server.seal("p", &(*input).into(), &Antichain::new()).unwrap(); }
                server.snapshot(worker, "p::found").unwrap().rows()
            }).unwrap().join().into_iter().next().unwrap().unwrap()
        });
        assert_eq!(steps.len(), 12);
        assert!(steps.iter().all(|(_, label, diff)| label == "11" && *diff == 1), "{steps:?}");
        assert_eq!(steps, reduce, "{workers} workers");
    }
}

/// A collection function can use one. Its shapes and its caller's times are checked as anywhere.
#[test]
fn a_function_can_use_one() {
    register();
    let source = |call: &str| format!("enum Row = Value int | Limit int; func best_of {{ input x : (int, Row); output y = x | host best; }}
        feed 0 as a : (int, int); let rows = a | map((k, v) -> (k, v inject Value)) + (a | map((k, _) -> (k, 1 inject Limit))); {call}");
    let program = lower::lower_tree(parse::pipe::parse(&source("let r = call best_of { x = rows }; output x = r::y;")));
    let rows = evaluate(timely::Config::thread(), &program, &vec![vec!["1 val=4".into(), "1 val=5".into(), "1 val=3".into()]])["x"].rows();
    assert_eq!(rows.len(), 3);
    refused(&source("l: { let r = call best_of { x = ::rows }; let y = r::y; } output x = l::y;"), "needs times of one coordinate");
}

#[test]
#[should_panic(expected = "function `f`: root/n0: host best reads")]
fn a_function_checks_the_shapes() {
    register();
    lower::lower_tree(parse::pipe::parse("func f<T> { input x : (T, int); output y = x | host best; } feed a : (int, int); let r = call f { x = a }; output x = r::y;"));
}

/// An output is explained by its key's rows, wherever they are from.
#[test]
fn an_explanation_has_the_rows_of_the_key() {
    register();
    let program = lower::lower_tree(parse::pipe::parse(&format!("{BOTH} output x = both | host best;")));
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

/// The present values of each key, in no order and as several updates each.
struct Scattered;
struct ScatteredState(BTreeMap<(i64, i64), i64>);
impl HostOperator for Scattered {
    fn name(&self) -> &str { "scattered" }
    fn input(&self) -> (Shape, Shape) { (Shape::Int, Shape::Int) }
    fn output(&self) -> Shape { Shape::Int }
    fn start(&self) -> Box<dyn HostState> { Box::new(ScatteredState(BTreeMap::new())) }
}
impl HostState for ScatteredState {
    fn step(&mut self, changes: &Updates) -> Updates {
        let read = ints(changes);
        assert!(!read.is_empty() && read.windows(2).all(|w| (w[0].0, w[0].1) < (w[1].0, w[1].1)) && read.iter().all(|r| r.2 != 0), "{read:?}");
        let mut out = vec![];
        for (k, v, d) in read.into_iter().rev() {
            let sum = self.0.entry((k, v)).or_default();
            let was = *sum > 0;
            *sum += d;
            out.extend([(k, v, i64::from(*sum > 0) + 5), (k, v, -i64::from(was) - 5)]);
        }
        updates(&out)
    }
}

/// An operator reads rows in order, each once, and need not consolidate what it gives.
#[test]
fn output_need_not_be_consolidated() {
    register();
    let rows = updates(&(0..24).map(|i| (i % 3, i / 3, 1)).collect::<Vec<_>>());
    operator::check(&Scattered, &rows, &|_, _| Ok(()), 0..100).unwrap();
    let inputs: Vec<Vec<String>> = vec![(0..9).rev().chain(5..12).map(|v| format!("{} val={v}", v % 2)).collect()];
    for step in ["host scattered", "reduce((k, vs) -> (k, vs) call scattered)"] {
        let src = format!("feed 0 as a : (int, int); output x = a | {step};");
        let seen = evaluate(timely::Config::process(2), &lower::lower_tree(parse::pipe::parse(&src)), &inputs)["x"].rows();
        let mut wanted: Vec<_> = (0..12).map(|v| ((v % 2).to_string(), v.to_string(), 1)).collect();
        wanted.sort_by_key(|r| (r.0.clone(), r.1.parse::<i64>().unwrap()));
        assert_eq!(seen, wanted, "{step}");
    }
}

/// An operator's function is an ordinary one: it reads any list, in any order, also an empty one.
#[test]
fn the_function_reads_any_list() {
    register();
    let src = "feed 0 as a : (int, int);
        output some = a | map((k, v) -> (v, (k, ((((5, 1) enlist, (3, 1) enlist) append, ((5, 1) enlist, (4, 1) enlist) append) append, (4, -1) enlist) append) call scattered len));
        output none = a | map((k, v) -> (v, (k, ((5, 1) enlist, (5, -1) enlist) append) call scattered len));";
    let out = evaluate(timely::Config::thread(), &lower::lower_tree(parse::pipe::parse(src)), &vec![vec!["1 val=9".into()]]);
    assert_eq!(out["some"].rows(), [("9".to_string(), "2".to_string(), 1)]);
    assert_eq!(out["none"].rows(), [("9".to_string(), "0".to_string(), 1)]);
}

#[test]
fn the_steps_agree_with_the_rows() {
    let some = |values: std::ops::Range<i64>| values.flat_map(|v| [(1, v, 1), (2, v, 1), (3, v, 1)]).collect::<Vec<_>>();
    operator::check(&Best, &tagged(&some(0..6), &some(-1..4)), &|rows, given| {
        let rows = rows.by_variant();
        let wanted = best(&ints(&rows[0]).into_iter().map(|(_, v, d)| (v, d)).collect(), ints(&rows[1]).into_iter().map(|(_, n, d)| n * d).sum());
        let given: Vec<_> = ints(given).into_iter().rev().map(|r| r.1).collect();
        if given == wanted { Ok(()) } else { Err(format!("not {wanted:?}")) }
    }, 0..200).unwrap();
}

/// A name keeps its operator, and the function that goes with it.
#[test]
fn a_name_is_registered_once() {
    register();
    struct Function;
    impl corgi::HostKernel for Function {
        fn name(&self) -> &str { "best" }
        fn input(&self) -> &Shape { static S: std::sync::OnceLock<Shape> = std::sync::OnceLock::new(); S.get_or_init(|| Shape::Prod(vec![Shape::Int, Shape::Int])) }
        fn output(&self) -> &Shape { &Shape::Int }
        fn eval(&self, _: &mut corgi::Heap<'_>, _: corgi::Handle) -> corgi::Handle { unreachable!() }
    }
    for again in [|| operator::register(Arc::new(Best)), || interactive::lambda::register(Arc::new(Function))] {
        let e = std::panic::catch_unwind(again).unwrap_err();
        assert!(e.downcast_ref::<String>().unwrap().contains("`best` is registered"));
    }
    interactive::validate::validate(&lower::lower_tree(parse::pipe::parse(&by_reduce())), &|_| None).unwrap();
}
