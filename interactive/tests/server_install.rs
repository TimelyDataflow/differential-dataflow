//! `Server::install` checks a program before installing anything for it.

use interactive::server::host_time;
use timely::progress::Antichain;
use interactive::scope_ir::Program;
use interactive::server::Server;
use interactive::{lower, parse};

fn program(src: &str) -> Program {
    let mut program = lower::lower_tree(parse::pipe::parse(src));
    interactive::passes::optimize(&mut program);
    program
}

#[test]
fn a_rejected_install_leaves_no_generated_sources() {
    timely::execute_directly(move |worker| {
        let mut server = Server::new();
        let valid = program(r#"feed 0 as rows : ((int), ()); output taken = rows;"#);
        server.install(worker, "first", &valid).unwrap();
        assert!(server.install(worker, "first", &valid).is_err());
        let mut invalid = program(r#"input taken : ((int), ()); input nope : ((int), ()); output x = taken + nope;"#);
        invalid.bind([("taken", "first::taken"), ("nope", "nope")]).unwrap();
        assert!(server.install(worker, "second", &invalid).is_err());
        assert!(server.trace_shape("second::x").is_none());
        server.drop_program(worker, "first").unwrap();
    });
}

#[test]
fn unread_imports_are_validated_before_passes() {
    timely::execute_directly(move |worker| {
        let mut server = Server::new();
        for passes in [interactive::passes::Config::default(), interactive::passes::Config::none()] {
            server.set_passes(passes);
            let mut invalid = lower::lower_tree(parse::pipe::parse(r#"input nope as dead : ((int), ());"#));
            let error = server.install(worker, "invalid", &invalid).unwrap_err();
            assert!(error.contains("nope=program::output"), "{error}");

            invalid.bind([("nope", "nope")]).unwrap();
            let error = server.install(worker, "invalid", &invalid).unwrap_err();
            assert!(error.contains("to unknown trace \"nope\""), "{error}");
        }
    });
}

#[test]
fn emitted_strict_join_keeps_updates_after_a_fresh_servers_as_of() {
    let text = r#"feed 0 as a : (int, int); feed 1 as b : (int, int);
        output out = a | lift | half_join(b, 1, (k, ((v, _), t)) -> (k, (v, t)));"#;
    let path = std::env::temp_dir().join(format!("ddir-as-of-{}.ddp", std::process::id()));
    std::fs::write(&path, text).unwrap();
    let emit = |args: &[&str]| {
        let output = std::process::Command::new(env!("CARGO_BIN_EXE_ddir-plan"))
            .arg("--emit-ddp").args(args).arg(&path).output().unwrap();
        assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
        String::from_utf8(output.stdout).unwrap()
    };
    let emitted = emit(&[]);
    assert!(emitted.contains("(t0, 0) ne"));
    assert!(emit(&["--as-of", "7"]).contains("(t0, 7) ne"));
    let wide = emit(&["--width", "2", "--as-of", "[7,3]"]);
    assert!(wide.contains("(t0, 7) ne") && wide.contains("(t1, 3) ne"), "{wide}");
    std::fs::remove_file(path).unwrap();
    timely::execute_directly(move |worker| {
        let mut server = Server::new();
        server.set_passes(interactive::passes::Config::none());
        for (name, text) in [("original", text), ("emitted", emitted.as_str())] {
            let text = text.replace("output out", &format!("output {name}"));
            let program = lower::lower_tree(parse::pipe::parse(&text));
            server.install(worker, name, &program).unwrap();
            server.feed(name, &1.into(), "1 val=20", 0).unwrap();
        }
        for name in ["original", "emitted"] {
            for input in [0, 1] {
                server.seal(name, &input.into(), &Antichain::from_elem(host_time(1))).unwrap();
            }
        }
        server.spin(worker);
        for name in ["original", "emitted"] { server.feed(name, &0.into(), "1 val=10", 1).unwrap(); }
        for name in ["original", "emitted"] {
            for input in [0, 1] {
                server.seal(name, &input.into(), &Antichain::from_elem(host_time(2))).unwrap();
            }
        }
        server.spin(worker);
        let original = server.snapshot(worker, "original::original").unwrap().rows();
        assert_eq!(original, vec![("1".into(), "tuple(10,tuple(1))".into(), 1)]);
        assert_eq!(server.snapshot(worker, "emitted::emitted").unwrap().rows(), original);
    });
}

/// A number finds only the input written with it.
#[test]
fn numbers_find_only_numbered_inputs() {
    use interactive::server::InputId;
    timely::execute_directly(|worker| {
        let mut server = Server::new();
        server.install(worker, "p", &program(r#"feed 0 as rows : (int, ()); feed b : (int, ()); output out = rows + b;"#)).unwrap();
        assert_eq!(server.has_input("p", &InputId::Number(0)), Ok(()));
        assert_eq!(server.has_input("p", &InputId::Name("b".into())), Ok(()));
        assert_eq!(server.has_input("p", &InputId::Number(1)), Err("program \"p\" has no input 1".into()));
    });
}

#[test]
fn a_missing_index_is_rejected_before_rewriting_or_installation() {
    use interactive::scope_ir::{Item, Node, Ref};
    timely::execute_directly(|worker| {
        let mut server = Server::new();
        let mut p = lower::lower_tree(parse::pipe::parse(r#"
            feed 0 as x : (int, int);
            let unused = x | min;
            output rows = x;
        "#));
        // Bypass the index without changing any shapes. Dead code elimination
        // would remove the malformed reader, so check the submitted tree too.
        let Item::Op(Node::Reduce { input, .. }) = &mut p.root.items[1] else { panic!() };
        *input = Ref::Import(0);
        let report = interactive::plan::report_program(p.clone(), &|_| None, &server.passes()).unwrap();
        assert!(report.stages[0].problems.iter().any(|e| e.contains("requires an arrangement")));
        let before = worker.next_dataflow_index();
        let error = server.install(worker, "p", &p).unwrap_err();
        assert!(error.contains("unused") && error.contains("requires an arrangement"), "{error}");
        assert_eq!(worker.next_dataflow_index(), before);
        assert!(server.trace_shape("p::rows").is_none());
    });
}

#[test]
fn standalone_planner_checks_import_widths_before_trimming_zeros() {
    let dir = std::env::temp_dir().join(format!("ddir-width-{}", std::process::id()));
    std::fs::create_dir(&dir).unwrap();
    std::fs::write(dir.join("source.ddp"), "feed 0 as fed : (int, int); output rows = fed;").unwrap();
    std::fs::write(dir.join("consumer.ddp"), r#"input x : (int, int); output out = x | lift;"#).unwrap();
    let plan = |args: &[&str]| std::process::Command::new(env!("CARGO_BIN_EXE_ddir-plan"))
        .current_dir(&dir).arg("--emit-ddp").args(args).output().unwrap();
    let unit = plan(&["--as-of", "()", "--width", "0", "source.ddp", "--width", "0", "--bind", "x=source::rows", "consumer.ddp"]);
    let wide = plan(&["source.ddp", "--width", "2", "--bind", "x=source::rows", "consumer.ddp"]);
    let narrow = plan(&["--width", "2", "source.ddp", "--bind", "x=source::rows", "consumer.ddp"]);
    std::fs::remove_dir_all(dir).unwrap();
    assert!(unit.status.success(), "{}", String::from_utf8_lossy(&unit.stderr));
    assert!(String::from_utf8_lossy(&unit.stdout).contains("G = []"));
    assert!(wide.status.success(), "{}", String::from_utf8_lossy(&wide.stderr));
    assert!(String::from_utf8_lossy(&wide.stdout).contains("G = [0, 0]"));
    assert!(!narrow.status.success());
    assert!(String::from_utf8_lossy(&narrow.stderr).contains("of width 2 into width 1"));
}

#[test]
fn two_labels_bound_to_one_trace_remain_distinct_without_passes() {
    use interactive::{passes::Config, plan};
    timely::execute_directly(|worker| {
        let mut server = Server::new();
        server.install(worker, "p", &program("feed x : (int, int); output rows = x;")).unwrap();
        let text = "input a : (int, int); input b : (int, int); output out = a + b;";
        let bindings = [("a", "p::rows"), ("b", "p::rows")];
        let shape = |t: &str| server.source_shape(t);
        let report = plan::report_bound(text, &bindings, &shape, &Config::none()).unwrap();
        let bound = &report.stages.last().unwrap().program;
        let ir = plan::report_program(bound.clone(), &shape, &Config::none()).unwrap();
        for view in [&report, &ir] {
            let emitted = view.emit_ddp().unwrap().text;
            assert_eq!(view.stages.last().unwrap().program.root.imports.len(), 2, "{emitted}");
            let replay = lower::lower_tree_with_bindings(parse::pipe::parse(&emitted), bindings).unwrap();
            let changes = view.compare_lowered(plan::ddp::DdpStage::AsOf, replay, &|_| server.source_shape("p::rows"));
            assert!(changes.is_empty(), "{changes:?}");
        }
        let direct = interactive::server::InstallPlan::new(bound, host_time(0));
        let shared = server.prepare_at("shared", bound, host_time(0)).unwrap();
        assert_eq!(shared.program().root.imports.len(), 1);
        server.install_plan(worker, "q", &direct).unwrap();
        assert_eq!(server.trace_info(), [("p::rows".into(), 1), ("q::out".into(), 0)]);
        server.feed("p", &"x".into(), "1 val=2", 0).unwrap();
        server.advance_input("p", &"x".into(), &host_time(1)).unwrap();
        assert_eq!(server.snapshot(worker, "q::out").unwrap().rows(), [("1".into(), "2".into(), 2)]);
        server.drop_program(worker, "q").unwrap();
        server.drop_program(worker, "p").unwrap();
    });
}

#[test]
fn installation_rechecks_the_prepared_read_floor() {
    timely::execute_directly(|worker| {
        let mut server = Server::new();
        server.install(worker, "p", &program("feed x : (int, int); output rows = x;")).unwrap();
        let mut bound = program("input x : (int, int); output rows = x;");
        bound.bind([("x", "p::rows")]).unwrap();
        let next = worker.next_dataflow_index();
        let old = server.prepare_at("q", &bound, host_time(3)).unwrap();
        assert_eq!(old.as_of(), &host_time(3));
        server.trim("p::rows", Some(&host_time(4))).unwrap();
        let error = server.install_plan(worker, "q", &old).unwrap_err();
        assert!(error.contains("before trace"), "{error}");
        assert_eq!(worker.next_dataflow_index(), next);
        let new = server.prepare_at("q", &bound, host_time(5)).unwrap();
        server.install_plan(worker, "q", &new).unwrap();
        assert_eq!(server.trace_since("q::rows"), Some(&host_time(5)));
    });
}

#[test]
fn prepared_ir_remembers_the_trace_shape() {
    use interactive::passes::Config;
    for passes in [Config::default(), Config::none()] {
        timely::execute_directly(move |worker| {
            let mut server = Server::new();
            server.set_passes(passes);
            let source = |value| program(&format!("feed x : (int, {value}); output rows = x;"));
            server.install(worker, "p", &source("()")).unwrap();
            let mut query = lower::lower_tree(parse::pipe::parse("
                input x : (int, ());
                feed y : (int, int);
                let d = x | distinct;
                output out = y(k, v) * !d(k, _) |- (k, v);
            "));
            query.bind([("x", "p::rows")]).unwrap();
            // Only hand-built IR can omit a trace's shape. With unit values the
            // optimizer can replace a distinct by row with a distinct by key.
            query.root.imports[0].shape = None;
            let old = server.prepare_at("q", &query, host_time(0)).unwrap();
            server.drop_program(worker, "p").unwrap();
            server.install(worker, "p", &source("int")).unwrap();
            let next = worker.next_dataflow_index();
            let error = server.install_plan(worker, "q", &old).unwrap_err();
            assert!(error.contains("p::rows") && error.contains("published as"), "{error}");
            assert_eq!(worker.next_dataflow_index(), next);

            // The original IR can still be prepared for the replacement.
            let new = server.prepare_at("q", &query, host_time(0)).unwrap();
            server.install_plan(worker, "q", &new).unwrap();
            server.feed("p", &"x".into(), "1 val=2\n1 val=3", 0).unwrap();
            server.feed("q", &"y".into(), "1 val=7", 0).unwrap();
            server.advance_input("p", &"x".into(), &host_time(1)).unwrap();
            server.advance_input("q", &"y".into(), &host_time(1)).unwrap();
            assert!(server.snapshot(worker, "q::out").unwrap().rows().is_empty());
        });
    }
}
