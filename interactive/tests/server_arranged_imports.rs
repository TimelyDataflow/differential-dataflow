//! Read a published arrangement directly and as rows, at the root and inside an iterative
//! scope, through additions and retractions, including for an importer installed late.

use interactive::server::host_time;
use timely::progress::Antichain;
use interactive::server::Server;
use interactive::{lower, parse, passes::Config};

type Snapshot = Vec<(String, String, i64)>;

const PRODUCER: &str = r#"feed 0 as rows : ((int, int), ()); output edges = rows | map(((src, dst), ()) -> (src, dst));"#;

/// A consumer of `edges`. Each install of it publishes its outputs under its own program name.
fn consumer() -> String {
    format!(
        r#"
        input edges : (int, int);
        feed 0 as roots_in : ((int), ());
        let roots = roots_in | map(((n), ()) -> (n, ()));
        r: {{
            let step = reach | join(::edges, (_, (_, dst)) -> (dst, ()));
            set reach = ::roots + step | distinct;
        }}
        output hop = roots | join(edges, (n, (_, dst)) -> (dst, n));
        output degree = edges | map((k, _) -> k) | count;
        output reach = r::reach;
        output flipped = edges | map((src, dst) -> (dst, src));
        output copy = edges | arrange;

        "#
    )
}

fn install(server: &mut Server, worker: &mut timely::worker::Worker, name: &str, src: &str) {
    let mut program = lower::lower_tree(parse::pipe::parse(src));
    // A consumer reads the producer's `edges`; the producer has no named input.
    if program.root.imports.iter().any(|i| i.name == "edges") { program.bind([("edges", "prod::edges")]).unwrap(); }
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
fn scenario(passes: Config) -> Vec<Snapshot> {
    timely::execute_directly(move |worker| {
        let mut snapshots = Vec::new();
        let mut server = Server::new();
        server.set_passes(passes);
        install(&mut server, worker, "prod", PRODUCER);
        for (s, d) in [(1, 2), (2, 3), (3, 4), (5, 6), (2, 7)] { edge(&mut server, s, d, 1, 0); }
        server.seal("prod", &0.into(), &Antichain::from_elem(host_time(1))).unwrap();
        server.spin(worker);

        let mut exports: Vec<String> = Vec::new();

        // An importer installed over an existing trace.
        install(&mut server, worker, "early", &consumer());
        exports.extend(["early::hop", "early::degree", "early::reach", "early::flipped", "early::copy"].map(String::from));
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
        server.trim("prod::edges", Some(&host_time(2))).unwrap();
        take(&mut server, worker, &exports, &mut snapshots);

        // An importer installed after the trace has history.
        install(&mut server, worker, "late", &consumer());
        exports.extend(["late::hop", "late::degree", "late::reach", "late::flipped", "late::copy"].map(String::from));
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
fn arranged_imports_agree_with_and_without_optimization() {
    assert_eq!(scenario(Config::all()), scenario(Config::none()));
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
fn feedback_builds_only_the_indexes_in_the_plan() {
    for passes in [Config::none(), Config::default()] {
        // Each output builds one index. Only an independent arrange on the cycle builds another.
        for (body, expected) in [
            ("set s = x; output out = s;", 1),
            ("set s = x + s | filter((k, _) -> (k, 9) lt) | map((k, v) -> ((k, 1) add, v)); output out = s;", 1),
            ("set s = x + s | arrange; output out = s;", 2),
            ("output out = x + s; set s = out;", 1),
        ] {
            timely::execute_directly(move |worker| {
                let text = format!("feed x : (int, int); var s : (int, int); {body}");
                let program = lower::lower_tree(parse::pipe::parse(&text));
                let mut server = Server::new();
                server.set_passes(passes);
                let ops = install_operators(&mut server, worker, &program);
                assert_eq!(ops.iter().filter(|n| *n == "CorgiArrange").count(), expected, "{text}\n{ops:?}");
            });
        }
    }
}

#[test]
fn two_readers_reuse_the_producers_index() {
    use interactive::plan;
    let text = r#"
        input edges as x : (int, int);
        s: { let low = ::x | min; let bag = ::x | collect; }
        output low = s::low;
        output bag = s::bag;
    "#;
    for passes in [Config::none(), Config::all()] {
        timely::execute_directly(move |worker| {
            let mut server = Server::new();
            install(&mut server, worker, "prod", PRODUCER);
            let report = |src: &str, passes| plan::report_bound(src, &[("edges", "prod::edges")],
                &|t| server.source_shape(t), &passes).unwrap();
            let plan = report(text, passes);
            let ddp = plan.emit_ddp().unwrap().text;
            // Only the two outputs, which leave the loop as rows.
            assert_eq!(ddp.matches("| arrange").count(), 2, "{ddp}");
            // The plan can be authored directly, without any passes.
            let replay = report(&ddp, Config::none());
            assert!(plan.compare_final(&replay).is_empty());
            assert_eq!(ddp, replay.emit_ddp().unwrap().text);

            server.set_passes(Config::none());
            let ops = install_operators(&mut server, worker, &plan.stages.last().unwrap().program);
            // Both reductions leave the child as rows. Publishing them builds
            // two arrangements. The input needs no build.
            let last = ops.iter().rposition(|n| n == "CorgiReduce").unwrap();
            let builds = |names: &[String]| names.iter().filter(|n| *n == "CorgiArrange").count();
            assert_eq!(builds(&ops[..last]), 0, "{ops:?}");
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
fn concat_reads_each_occurrence_of_an_arranged_input() {
    let flat = "output rows = x + x + x - x;";
    let tree = "let a = x + x; let b = x - x; output rows = a + b;";
    for (body, passes, expected) in [
        (flat, Config::none(), 1),
        (tree, Config::none(), 3),
        (tree, Config::default(), 1),
    ] {
        timely::execute_directly(move |worker| {
            let mut server = Server::new();
            install(&mut server, worker, "prod", PRODUCER);
            server.set_passes(passes);
            let text = format!(r#"input edges as x : (int, int); {body}"#);
            let p = lower::lower_tree_with_bindings(parse::pipe::parse(&text), [("edges", "prod::edges")]).unwrap();
            let ops = install_operators(&mut server, worker, &p);
            assert_eq!(ops.iter().filter(|n| *n == "Concatenate").count(), expected, "{ops:?}");
            assert_eq!(ops.iter().filter(|n| *n == "CorgiAsCollection").count(), 1);
            edge(&mut server, 1, 2, 1, 0);
            server.advance_input("prod", &0.into(), &host_time(1)).unwrap();
            assert_eq!(server.snapshot(worker, "q::rows").unwrap().rows(), [("1".into(), "2".into(), 2)]);
        });
    }
}

#[test]
fn row_readers_flatten_each_index_once() {
    // Both builds read the same rows. The default passes can remove both builds.
    for (passes, builds) in [(Config::none(), 2), (Config::default(), 0)] {
        timely::execute_directly(move |worker| {
            let mut server = Server::new();
            install(&mut server, worker, "prod", PRODUCER);
            server.set_passes(passes);
            let mut p = lower::lower_tree(parse::pipe::parse(r#"
                input edges as x : (int, int);
                let idx = x | arrange;
                let other = x | arrange;
                output a = idx | map((k,v) -> (v,k));
                output b = other | map((k,v) -> (k,(v,1) add));
            "#));
            p.bind([("edges", "prod::edges")]).unwrap();
            let ops = install_operators(&mut server, worker, &p);
            // Publishing a and b builds two more indexes.
            assert_eq!(ops.iter().filter(|n| *n == "CorgiArrange").count(), builds + 2, "{ops:?}");
            // Flatten the import once and each surviving index once.
            assert_eq!(ops.iter().filter(|n| *n == "CorgiAsCollection").count(), builds + 1, "{ops:?}");
        });
    }
}

#[test]
fn regions_pass_indexes_in_both_directions() {
    let text = r#"
        input edges as x : (int, int);
        let bundle = region {
            let inner = region {
                let rows = ::x;
                let low = ::x | min;
            };
        };
        output low = bundle::inner::low;
        output bag = bundle::inner::rows | collect;
        output singleton = bundle::inner::low | collect;
    "#;
    for passes in [Config::none(), Config::all()] {
        timely::execute_directly(move |worker| {
            let mut server = Server::new();
            install(&mut server, worker, "prod", PRODUCER);
            let report = |src: &str, passes| interactive::plan::report_bound(src, &[("edges", "prod::edges")],
                &|t| server.source_shape(t), &passes).unwrap();
            let plan = report(text, passes);
            let ddp = plan.emit_ddp().unwrap().text;
            assert!(ddp.contains("let bundle = region {"), "{ddp}");
            assert!(!ddp.contains("| arrange"), "{ddp}");
            let replay = report(&ddp, Config::none());
            assert!(plan.compare_final(&replay).is_empty(), "{ddp}");
            server.set_passes(Config::none());
            let ops = install_operators(&mut server, worker, &plan.stages.last().unwrap().program);
            for name in ["bundle", "inner", "CorgiReduce"] {
                assert!(ops.iter().any(|n| n == name), "{ops:?}");
            }
            for name in ["CorgiArrange", "CorgiAsCollection", "LeaveDynamic"] {
                assert!(!ops.iter().any(|n| n == name), "{ops:?}");
            }
            edge(&mut server, 1, 5, 1, 0);
            for (t, diff, low, bag) in [(0, 2, "3", "list(3,3,5)"), (1, -2, "5", "list(5)")] {
                edge(&mut server, 1, 3, diff, t);
                server.seal("prod", &0.into(), &Antichain::from_elem(host_time(t + 1))).unwrap();
                server.spin(worker);
                let singleton = format!("list({low})");
                for (name, value) in [("q::low", low), ("q::bag", bag), ("q::singleton", singleton.as_str())] {
                    assert_eq!(server.snapshot(worker, name).unwrap().rows(), vec![("1".into(), value.into(), 1)]);
                }
            }
        });
    }
}
