use super::*;
use interactive::{
    passes::Config,
    server::{host_time, InputId, Server},
};
use timely::progress::Antichain;

#[test]
fn rewrites_compose_and_preserve_bag_updates() {
    let original = lower(include_str!("chain.ddp"));
    let mut rewritten = original.clone();
    optimize(&mut rewritten);
    assert_eq!(rewritten.op_count(), 4); // arrange, map, arrange, concat
    assert!(original.op_count() > rewritten.op_count());
    // Keep the usual server passes from hiding a missed or incorrect rewrite.
    timely::execute_directly(move |worker| {
        let mut server = Server::new();
        server.set_passes(Config::none());
        server.install(worker, "before", &original).unwrap();
        server.install(worker, "after", &rewritten).unwrap();
        let input = InputId::Number(0);
        for (time, (delta, expected)) in [(2, 4), (-3, -2), (1, 0)].into_iter().enumerate() {
            let time = time as u64;
            for name in ["before", "after"] {
                server.feed(name, &input, &format!("7 diff={delta}"), time).unwrap();
                server.seal(name, &input, &Antichain::from_elem(host_time(time + 1))).unwrap();
            }
            server.spin(worker);
            for name in ["before::sum", "after::sum"] {
                let rows = server.snapshot_as_of(worker, name, &host_time(time)).unwrap().rows();
                if expected == 0 {
                    assert!(rows.is_empty());
                } else {
                    assert_eq!(rows.len(), 1);
                    assert_eq!((&*rows[0].0, rows[0].2), ("8", expected));
                }
            }
        }
    });
}

#[test]
fn fuse_only_single_reader_chains_in_order() {
    let mut p = lower(
        r#"
        let x = input 0 : (int, ());
        let inc = x | map((k, _) -> ((k, 1) add, ()));
        let dead = inc | negate;
        let kept = inc | filter((k, _) -> (k, 3) gt);
        output "answer" = kept | negate;
    "#,
    );
    optimize(&mut p);
    let [Item::Op(Node::Linear { ops, .. })] = &p.root.items[..] else { panic!("expected a chain") };
    assert_eq!(ops.len(), 3);
    timely::execute_directly(move |worker| {
        let mut server = Server::new();
        server.set_passes(Config::none());
        server.install(worker, "q", &p).unwrap();
        let x = InputId::Number(0);
        for (t, delta) in [(0, 2), (1, -2)] {
            server.feed("q", &x, &format!("2 diff={delta}\n3 diff={delta}"), t).unwrap();
            server.seal("q", &x, &Antichain::from_elem(host_time(t + 1))).unwrap();
            server.spin(worker);
            let rows = server.snapshot_as_of(worker, "q::answer", &host_time(t)).unwrap().rows();
            if t == 0 {
                assert_eq!(rows.len(), 1);
                assert_eq!((&*rows[0].0, rows[0].2), ("4", -2));
            } else {
                assert!(rows.is_empty());
            }
        }
    });
}

#[test]
fn an_export_or_second_reader_keeps_the_prefix() {
    for other in ["inc", "inc | negate", "inc + inc"] {
        let mut p = lower(&format!(
            r#"
            let x = input 0 : (int, ());
            let inc = x | map((k, _) -> ((k, 1) add, ()));
            let same = x | map((k, _) -> ((k, 1) add, ()));
            output "other" = {other};
            output "answer" = same | filter((k, _) -> (k, 3) gt) | negate;
        "#,
        ));
        optimize(&mut p);
        let answer = p.root.exports.iter().find(|e| e.name == "answer").unwrap();
        let Ref::Local(i) = answer.value else { unreachable!() };
        let Item::Op(Node::Linear { input: Ref::Local(j), ops }) = &p.root.items[i] else { panic!("shared prefix lost") };
        assert_eq!(ops.len(), 2);
        assert!(matches!(&p.root.items[*j], Item::Op(Node::Linear { ops, .. }) if ops.len() == 1));
    }
}

#[test]
fn preserve_effects_and_join_strictness() {
    let mut p = lower(
        r#"
        let x = input 0 : (int, int);
        let a = x | inspect(here);
        let b = x | inspect(here);
        let s = x | lift;
        output "a" = s | half_join(x, 1, (k, ((v, _), t)) -> (k, (v, t)));
        output "b" = s | half_join(x, 0, (k, ((v, _), t)) -> (k, (v, t)));
    "#,
    );
    optimize(&mut p);
    let items = &p.root.items;
    assert_eq!(items.iter().filter(|i| matches!(i, Item::Op(Node::Inspect { .. }))).count(), 2);
    assert_eq!(items.iter().filter(|i| matches!(i, Item::Op(Node::HalfJoin { .. }))).count(), 2);
}

#[test]
fn feedback_is_a_scope_boundary() {
    let mut p = lower(
        r#"
        let x = input 0 : (int, ());
        let unused = x | negate;
        let edges = input 1 : (int, int);
        reach: {
            let next = reach | join(edges, (_, (_, dst)) -> (dst, ()));
            set reach = x + next | distinct;
        }
        output "answer" = reach::reach;
    "#,
    );
    let original = p.clone();
    optimize(&mut p);
    assert!(p.op_count() < original.op_count());
    let inputs = [vec!["1".into()], vec!["1 val=2".into(), "2 val=1".into()]];
    let run = |p| server::evaluate(timely::Config::thread(), p, &inputs)["answer"].rows();
    let rows = run(&p);
    assert_eq!(rows.len(), 2);
    assert_eq!(rows, run(&original));
}

#[test]
fn an_imported_trace_already_supplies_an_index() {
    let mut p = lower(
        r#"
        let x = input 0 : (int, ());
        output "x" = x | arrange | arrange;
    "#,
    );
    p.bind([("0", "producer::index")]).unwrap();
    optimize(&mut p);
    assert!(p.root.items.is_empty());
    assert_eq!(p.root.exports[0].value, Ref::Import(0));
}

// A census, not a requirement that two optimizers pick the same plan.
// Shape changes and failure to reach a fixed point are regressions.
#[test]
#[ignore = "whole corpus, run in release mode"]
fn survey() {
    use interactive::plan::report_program;
    use std::path::Path;
    fn visit(dir: &Path, paths: &mut Vec<std::path::PathBuf>) {
        for entry in dir.read_dir().unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                visit(&path, paths);
            } else if path.extension().is_some_and(|x| x == "ddp") {
                paths.push(path);
            }
        }
    }
    let base = Path::new(env!("CARGO_MANIFEST_DIR"));
    let mut paths = Vec::new();
    for dir in ["examples", "tests/programs", "tests/plan_pairs/cases", "bench/ldbc"] {
        visit(&base.join(dir), &mut paths);
    }
    paths.sort();
    let (mut total, mut matched) = (0, 0);
    for path in paths {
        let path = path.strip_prefix(base).unwrap();
        // Two need host functions, one intentionally fails shape checking.
        if [
            "tests/programs/registered.ddp",
            "tests/plan_pairs/cases/registered.ddp",
            "tests/plan_pairs/cases/rejected_export.ddp",
        ]
        .iter()
        .any(|skip| path == Path::new(skip))
        {
            continue;
        }
        let mut p = lower(&std::fs::read_to_string(base.join(path)).unwrap());
        let report = |p: &Program, config| report_program(p.clone(), &|_| None, &config).unwrap();
        let rust = report(&p, Config::default());
        let before = p.op_count();
        optimize(&mut p);
        let after = report(&p, Config::none());
        let diffs = after.compare_final(&rust);
        total += 1;
        matched += usize::from(diffs.is_empty());
        println!(
            "{} lowered {} DDIR {} Rust {} {}",
            path.display(),
            before,
            p.op_count(),
            rust.stages.last().unwrap().program.op_count(),
            diffs.first().map_or("match", String::as_str)
        );
        optimize(&mut p);
        let again = report(&p, Config::none());
        assert_eq!(after.compare_final(&again), Vec::<String>::new(), "{}", path.display());
    }
    println!("{matched} of {total} plans match Rust structurally");
}
