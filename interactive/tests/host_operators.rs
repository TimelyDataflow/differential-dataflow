//! Host operators: a registered operator with state of its own gives, after every tick, what a
//! calculation over the inputs gives, however the inputs arrive and wherever it runs.

use std::collections::BTreeMap;
use std::sync::Arc;

use corgi::{build, Shape};
use interactive::operator::{register, HostOperator, HostState};
use interactive::passes::Config;
use interactive::plan::ddp::DdpStage;
use interactive::runtime::container::Updates;
use interactive::scope_ir::{Program, Source};
use interactive::server::{evaluate, host_time, Server};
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
    fn output(&self, inputs: &[(Shape, Shape)]) -> Result<(Shape, Shape), String> {
        let row = (Shape::Int, Shape::Int);
        if inputs != [row.clone(), row.clone()] { return Err("needs two inputs of (Int, Int)".into()); }
        Ok(row)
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
    let top = sums | best(limits);
    output found = top | map((k, v) -> (k, (v, 1) add));
    output joined = top | join(limits);
"#;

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
    for (workers, every, passes) in [(1, 1, true), (1, 1, false), (3, 1, true), (1, 5, true), (3, 5, false)] {
        let seen = timely::execute(timely::Config::process(workers), move |worker| {
            let mut server = Server::new();
            server.set_passes(if passes { Config::all() } else { Config::none() });
            server.install(worker, "p", &lower::lower_tree(parse::pipe::parse(PROGRAM))).unwrap();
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
            assert_eq!(rows, expected(tick), "tick {tick}, {workers} workers, {every} at once, passes {passes}");
        }
    }
}

/// A program installed late reads the history of its imports as one step.
#[test]
fn a_late_install_agrees() {
    register(Arc::new(Best));
    timely::execute_directly(|worker| {
        let mut server = Server::new();
        let source = "input rows : (int, (int, int)); input limits : (int, int); output r = rows; output l = limits;";
        server.install(worker, "source", &lower::lower_tree(parse::pipe::parse(source))).unwrap();
        for tick in 0..TICKS {
            if tick == 13 {
                for name in ["source::r", "source::l"] { server.trim(name, Some(&host_time(12))).unwrap(); }
                let mut program: Program = lower::lower_tree(parse::pipe::parse(PROGRAM));
                program.bind([("rows", "source::r"), ("limits", "source::l")]).unwrap();
                assert!(program.root.imports.iter().all(|i| matches!(i.from, Source::Trace(_))));
                server.install(worker, "p", &program).unwrap();
            }
            feed(&mut server, "source", tick);
            seal(&mut server, "source", tick);
            server.spin(worker);
            if tick >= 13 { assert_eq!(server.snapshot(worker, "p::found").unwrap().rows(), expected(tick), "tick {tick}"); }
        }
    });
}

/// Every printed form reads back as the same program.
#[test]
fn printed_programs_plan_alike() {
    register(Arc::new(Best));
    for config in [Config::none(), Config::all()] {
        let first = plan::report(PROGRAM, &|_| None, &config).unwrap();
        let parsed = first.emit_ddp_at(DdpStage::Parsed).unwrap().text;
        assert!(parsed.contains("sums | best(limits)"), "{parsed}");
        assert!(first.compare_final(&plan::report(&parsed, &|_| None, &config).unwrap()).is_empty(), "{parsed}");
        let explicit = first.emit_ddp().unwrap().text;
        let second = plan::report(&explicit, &|_| None, &Config::none()).unwrap();
        assert!(first.compare_final(&second).is_empty(), "{explicit}");
    }
}

/// The operator reads fields that no other reader of its input wants, and whatever is read of its
/// own output.
#[test]
fn unread_output_does_not_change_the_input() {
    register(Arc::new(Best));
    let src = r#"
        input 0 as rows : (int, int);
        input 1 as limits : (int, int);
        output keys = rows | best(limits) | map((k, _) -> (k, ()));
    "#;
    let program = lower::lower_tree(parse::pipe::parse(src));
    let inputs: Vec<Vec<String>> = vec![(0..9).map(|v| format!("1 val={v}")).collect(), vec!["1 val=4".into()]];
    let rows = evaluate(timely::Config::process(2), &program, &inputs)["keys"].rows();
    assert_eq!(rows.iter().map(|(k, _, d)| (k.as_str(), *d)).collect::<Vec<_>>(), [("1", 4)]);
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
    refused(&format!("{inputs} output x = a | best;"), "best: needs two inputs");
    refused(&format!("{inputs} output x = a | best(c);"), "best keys");
    refused(&format!("{inputs} output x = a | map((k, v) -> (k, v, v)) | best(b);"), "needs rows of (key, val)");
    let looped = "l: { let near = best_of | best(b); set best_of = a + near | distinct; }";
    refused(&format!("{inputs} {looped} output x = l::best_of;"), "needs times of one coordinate");
}

/// A region keeps its parent's times.
#[test]
fn a_region_can_hold_one() {
    register(Arc::new(Best));
    let program = lower::lower_tree(parse::pipe::parse(
        "input a : (int, int); input b : (int, int); let s = region { let kept = a | best(b); }; output x = s::kept;"));
    interactive::validate::validate(&program, &|_| None).unwrap();
}

#[test]
#[should_panic(expected = "expected a step or a registered operator after `|`, got `absent`")]
fn an_unknown_name_is_refused() {
    parse::pipe::parse("input a : (int, int); output x = a | absent(a);");
}

#[test]
#[should_panic(expected = "needs concrete shapes. Move it to the caller")]
fn a_function_cannot_use_one() {
    register(Arc::new(Best));
    lower::lower_tree(parse::pipe::parse("func f<T> { input x : (T, int); output y = x | best(x); } input a : (int, int); let r = call f { x = a }; output x = r::y;"));
}

#[test]
#[should_panic(expected = "the host operator `best` is not supported")]
fn explanations_refuse_it() {
    register(Arc::new(Best));
    interactive::explain::explain(&lower::lower_tree(parse::pipe::parse(PROGRAM)));
}
