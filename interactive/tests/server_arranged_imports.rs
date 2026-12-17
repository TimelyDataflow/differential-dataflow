//! Imports that arrive as the producer's arrangement (`Server::set_arranged_imports`) answer
//! exactly as imports that arrive as containers: a join and a reduce of an import at the root,
//! a join inside an iterative scope, and the import read as rows, through additions and
//! retractions of the shared trace, including for an importer installed late.

use interactive::server::host_time;
use timely::progress::Antichain;
use interactive::server::Server;
use interactive::{lower, parse};

type Snapshot = Vec<(String, String, i64)>;

const PRODUCER: &str = r#"output "edges" = input 0 : ((int, int), ()) | map(((src, dst), ()) -> (src, dst));"#;

/// A consumer of `edges`. Each install of it publishes its outputs under its own program name.
fn consumer() -> String {
    format!(
        r#"
        let edges = input "edges" : (int, int);
        let roots = input 0 : ((int), ()) | map(((n), ()) -> (n, ()));
        r: {{
            let step = reach | join(edges, (_, (_, dst)) -> (dst, ()));
            set reach = roots + step | distinct;
        }}
        output "hop" = roots | join(edges, (n, (_, dst)) -> (dst, n));
        output "degree" = edges | count;
        output "reach" = r::reach;
        output "flipped" = edges | map((src, dst) -> (dst, src));

        "#
    )
}

fn install(server: &mut Server, worker: &mut timely::worker::Worker, name: &str, src: &str) {
    let mut program = lower::lower_tree(parse::pipe::parse(src));
    // A consumer reads the producer's `edges`; the producer has no named input.
    if program.root.imports.iter().any(|i| i.name == "edges") { program.bind([("edges", "prod::edges")]).unwrap(); }
    interactive::passes::optimize(&mut program);
    server.install(worker, name, &program).unwrap();
}

fn edge(server: &mut Server, src: i64, dst: i64, diff: i64, time: u64) {
    server.feed("prod", &0.into(), &format!("{src},{dst} diff={diff}"), time).unwrap();
}

fn root(server: &mut Server, name: &str, node: i64, time: u64) {
    server.feed(name, &0.into(), &node.to_string(), time).unwrap();
}

/// Snapshot each named export, each expected to be non-empty.
fn take(server: &mut Server, worker: &mut timely::worker::Worker, names: &[String], snapshots: &mut Vec<Snapshot>) {
    for name in names {
        let rows = server.snapshot(worker, name).unwrap().rows();
        assert!(!rows.is_empty(), "export {name} is empty");
        snapshots.push(rows);
    }
}

/// Run the scenario, snapshotting every consumer export after each input change.
fn scenario(arranged: bool) -> Vec<Snapshot> {
    timely::execute_directly(move |worker| {
        let mut snapshots = Vec::new();
        let mut server = Server::new();
        server.set_arranged_imports(arranged);
        install(&mut server, worker, "prod", PRODUCER);
        for (s, d) in [(1, 2), (2, 3), (3, 4), (5, 6), (2, 7)] { edge(&mut server, s, d, 1, 0); }
        server.seal("prod", &0.into(), &Antichain::from_elem(host_time(1))).unwrap();
        server.spin(worker);

        let mut exports: Vec<String> = Vec::new();

        // An importer installed over an existing trace.
        install(&mut server, worker, "early", &consumer());
        exports.extend(["early::hop", "early::degree", "early::reach", "early::flipped"].map(String::from));
        root(&mut server, "early", 1, 1);
        for name in ["prod", "early"] {
            server.seal(name, &0.into(), &Antichain::from_elem(host_time(2))).unwrap();
        }
        server.spin(worker);
        take(&mut server, worker, &exports, &mut snapshots);

        // The shared trace changes: an addition, and a retraction that cuts reachability.
        edge(&mut server, 4, 5, 1, 2);
        edge(&mut server, 2, 3, -1, 2);
        for name in ["prod", "early"] {
            server.seal(name, &0.into(), &Antichain::from_elem(host_time(3))).unwrap();
        }
        server.spin(worker);
        server.trim(worker, "prod::edges", Some(&host_time(2))).unwrap();
        take(&mut server, worker, &exports, &mut snapshots);

        // An importer installed after the trace has history.
        install(&mut server, worker, "late", &consumer());
        exports.extend(["late::hop", "late::degree", "late::reach", "late::flipped"].map(String::from));
        root(&mut server, "late", 2, 3);
        edge(&mut server, 2, 3, 1, 3);
        for name in ["prod", "early", "late"] {
            server.seal(name, &0.into(), &Antichain::from_elem(host_time(4))).unwrap();
        }
        server.spin(worker);
        take(&mut server, worker, &exports, &mut snapshots);

        for time in 4..7 {
            edge(&mut server, 6, 1, 1, time);
            edge(&mut server, 6, 1, -1, time);
            for name in ["prod", "early", "late"] {
                server.seal(name, &0.into(), &Antichain::from_elem(host_time(time + 1))).unwrap();
            }
            server.spin(worker);
        }
        take(&mut server, worker, &exports, &mut snapshots);
        snapshots
    })
}

#[test]
fn arranged_imports_answer_as_unarranged_imports_do() {
    assert_eq!(scenario(true), scenario(false));
}

/// Observe the consumer alone, after the producer has already been installed.
fn install_operators(server: &mut Server, worker: &mut timely::worker::Worker, program: &interactive::scope_ir::Program) -> Vec<String> {
    use std::{cell::RefCell, rc::Rc};
    use timely::logging::{TimelyEvent, TimelyEventBuilder};

    let names = Rc::new(RefCell::new(Vec::new()));
    let sink = Rc::clone(&names);
    worker.log_register().unwrap().insert::<TimelyEventBuilder, _>("timely", move |_, data| {
        if let Some(events) = data {
            for (_, event) in events.drain(..) {
                if let TimelyEvent::Operates(e) = event { sink.borrow_mut().push(e.name); }
            }
        }
    });
    server.install(worker, "q", program).unwrap();
    worker.log_register().unwrap().flush();
    names.take()
}

#[test]
fn two_readers_share_one_portable_index() {
    use interactive::{passes::Config, plan};
    let text = r#"
        let x = input "edges" : (int, int);
        s: { let low = x | min; let bag = x | collect; }
        output "low" = s::low;
        output "bag" = s::bag;
    "#;
    for arranged in [true, false] {
        timely::execute_directly(move |worker| {
            let mut server = Server::new();
            install(&mut server, worker, "prod", PRODUCER);
            server.set_arranged_imports(arranged);
            let report = |src: &str, passes| plan::report_bound(src, &[("edges", "prod::edges")],
                &|t| server.trace_shape(t), &passes).unwrap();
            let optimized = report(text, Config::all());
            let ddp = optimized.emit_ddp().unwrap().text;
            assert_eq!(ddp.matches("| arrange;").count(), 1, "{ddp}");
            // The optimized plan can be authored directly, without any passes.
            let replay = report(&ddp, Config::none());
            assert!(optimized.compare_final(&replay).is_empty());
            assert_eq!(ddp, replay.emit_ddp().unwrap().text);

            server.set_passes(Config::none());
            let ops = install_operators(&mut server, worker, &optimized.stages.last().unwrap().program);
            // Both reductions leave the child as rows. Publishing them builds
            // two more arrangements, separate from the one shared input.
            let last = ops.iter().rposition(|n| n == "CorgiReduce").unwrap();
            let builds = |names: &[String]| names.iter().filter(|n| *n == "CorgiArrange").count();
            assert_eq!(builds(&ops[..last]), usize::from(!arranged), "{ops:?}");
            assert_eq!(builds(&ops[last..]), 2, "{ops:?}");

            edge(&mut server, 1, 5, 1, 0);
            for (t, diff, low, bag) in [(0, 2, "3", "list(3,3,5)"), (1, -2, "5", "list(5)")] {
                edge(&mut server, 1, 3, diff, t);
                server.seal("prod", &0.into(), &Antichain::from_elem(host_time(t + 1))).unwrap();
                server.spin(worker);
                for (name, value) in [("q::low", low), ("q::bag", bag)] {
                    assert_eq!(server.snapshot(worker, name).unwrap().rows(), vec![("1".into(), value.into(), 1)]);
                }
            }
        });
    }
}

#[test]
fn row_readers_flatten_each_index_once() {
    use interactive::passes::Config;
    // With passes off, both written Arranges still reuse an indexed import.
    // With passes on they share a single local index even on containers.
    for (arranged, passes, builds, flattens) in [
        (true, Config::none(), 0, 1), (false, Config::none(), 2, 2),
        (true, Config::all(), 0, 1), (false, Config::all(), 1, 1),
    ] {
        timely::execute_directly(move |worker| {
            let mut server = Server::new();
            install(&mut server, worker, "prod", PRODUCER);
            server.set_arranged_imports(arranged);
            server.set_passes(passes);
            let mut p = lower::lower_tree(parse::pipe::parse(r#"
                let x = input "edges" : (int, int);
                let idx = x | arrange;
                let other = x | arrange;
                output "a" = idx | map((k,v) -> (v,k));
                output "b" = other | map((k,v) -> (k,(v,1) add));
            "#));
            p.bind([("edges", "prod::edges")]).unwrap();
            let ops = install_operators(&mut server, worker, &p);
            assert_eq!(ops.iter().filter(|n| *n == "CorgiAsCollection").count(), flattens, "{ops:?}");
            assert_eq!(ops.iter().filter(|n| *n == "CorgiArrange").count(), 2 + builds, "{ops:?}");
        });
    }
}
