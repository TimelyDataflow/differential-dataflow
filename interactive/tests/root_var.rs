//! Feedback advances the last time coordinate, including at the root and inside regions.
use interactive::{lower, parse, passes::Config, server::{host_time, Server}};
use timely::progress::Antichain;

/// `seen` and `fresh` after each epoch, the epoch's rows fed at it and the input sealed past it.
fn run(src: &'static str, epochs: Vec<Vec<&'static str>>) -> Vec<(Vec<(String, String, i64)>, Vec<(String, String, i64)>)> {
    timely::execute(timely::Config::process(1), move |worker| {
        let program = lower::lower_tree(parse::pipe::parse(src));
        let mut server = Server::new();
        server.install(worker, "p", &program).unwrap();
        let mut seen = Vec::new();
        for (epoch, feeds) in epochs.iter().enumerate() {
            server.feed("p", &0.into(), &feeds.join("\n"), epoch as u64).unwrap();
            server.seal("p", &0.into(), &Antichain::from_elem(host_time(epoch as u64 + 1))).unwrap();
            server.spin(worker);
            let mut a = server.snapshot(worker, "p::seen").unwrap().rows();
            let mut b = server.snapshot(worker, "p::fresh").unwrap().rows();
            a.sort();
            b.sort();
            seen.push((a, b));
        }
        seen
    }).unwrap().join().pop().unwrap().unwrap()
}

/// `seen` is everything `x` ever held: it takes what is new at each epoch, one epoch later, and
/// keeps it after `x` lets go.
/// When `seen_set` gains a row and `fresh` loses it, the two updates must cancel before the next epoch.
const REMEMBER: &str = r#"
    feed 0 as x : (int, ());
    var seen_set : (int, ());
    output fresh = x - (x | join(seen_set, (k, ((), ())) -> (k, ())));
    set seen_set = seen_set + fresh | arrange;
    output seen = seen_set;
"#;

fn keys(rows: &[(String, String, i64)]) -> Vec<(String, i64)> {
    rows.iter().map(|(k, _, d)| (k.clone(), *d)).collect()
}

#[test]
fn a_root_variable_is_its_set_value_one_epoch_later() {
    let out = run(REMEMBER, vec![vec!["1", "2"], vec![], vec!["1 diff=-1", "2 diff=-1", "3"], vec![], vec![]]);
    let s = |i: usize| keys(&out[i].0);
    let f = |i: usize| keys(&out[i].1);
    let one = |ks: &[&str]| ks.iter().map(|k| (k.to_string(), 1)).collect::<Vec<_>>();
    // Epoch 0: `seen` starts empty, so 1 and 2 are fresh.
    assert_eq!(s(0), one(&[]));
    assert_eq!(f(0), one(&["1", "2"]));
    // Epoch 1: `seen` holds them, and nothing is fresh.
    assert_eq!(s(1), one(&["1", "2"]));
    assert_eq!(f(1), one(&[]));
    // Epoch 2: `x` drops 1 and 2 and takes 3; `seen` keeps 1 and 2, and 3 is fresh.
    assert_eq!(s(2), one(&["1", "2"]));
    assert_eq!(f(2), one(&["3"]));
    // Epochs 3 and 4: `seen` holds all three, each once, however many epochs pass.
    assert_eq!(s(3), one(&["1", "2", "3"]));
    assert_eq!(s(4), one(&["1", "2", "3"]));
    assert_eq!(f(4), one(&[]));
}

const NESTED: &str = r#"
    feed 0 as x : (int, ());
    let bundle = region {
        let history = region {
            var seen : (int, ());
            let fresh = ::x - (::x | join(seen, (k, ((), ())) -> (k, ())));
            set seen = seen + fresh | arrange;
        };
    };
    output seen = bundle::history::seen;
    output fresh = bundle::history::fresh;
"#;

#[test]
fn regions_preserve_the_feedback_coordinate() {
    let epochs = vec![vec!["1", "2"], vec![], vec!["1 diff=-1", "3"], vec![]];
    assert_eq!(run(NESTED, epochs.clone()), run(REMEMBER, epochs));
    for src in [REMEMBER, NESTED] {
        check_product_time(src);
    }
}

#[test]
fn feedback_requires_a_coordinate_even_in_a_region() {
    timely::execute_directly(|worker| {
        let program = lower::lower_tree_at_width(parse::pipe::parse(NESTED), [], 0).unwrap();
        let error = Server::new().install(worker, "p", &program).unwrap_err();
        assert!(error.contains("seen") && error.contains("width 0"), "{error}");
        let report = interactive::plan::report_program(program, &|_| None, &Default::default());
        assert!(matches!(report, Err(e) if e.contains("seen")));
    });
}

fn check_product_time(src: &'static str) {
    timely::execute_directly(move |worker| {
        let at = |a, b| interactive::server::host_point([a, b]).unwrap();
        let program = lower::lower_tree_at_width(parse::pipe::parse(src), [], 2).unwrap();
        let report = interactive::plan::report_program(program.clone(), &|_| None, &Default::default()).unwrap();
        assert!(report.print().contains("feedback advances scope lane 1 by 1"));
        let mut server = Server::new();
        server.install(worker, "p", &program).unwrap();
        // At prefix 0 we see key 1. At prefix 1 a correction removes it before the first step.
        server.feed_at("p", &0.into(), "1", &at(0, 0)).unwrap();
        server.feed_at("p", &0.into(), "1 diff=-1", &at(1, 0)).unwrap();
        server.feed_at("p", &0.into(), "2", &at(1, 2)).unwrap();
        server.seal("p", &0.into(), &[at(2, 0), at(0, 4)].into_iter().collect()).unwrap();
        server.spin(worker);
        let mut seen = |a, b| keys(&server.snapshot_as_of(worker, "p::seen", &at(a, b)).unwrap().rows());
        assert!(seen(0, 0).is_empty());
        assert_eq!(seen(0, 1), [("1".into(), 1)]);
        assert!(seen(1, 1).is_empty());
        assert!(seen(1, 2).is_empty());
        assert_eq!(seen(1, 3), [("2".into(), 1)]);
    });
}

/// An inverse pair of maps can cancel, but bypassing the index between them
/// lets a row and its retraction circulate after the last input has closed.
#[test]
fn inverse_maps_keep_the_index_on_the_feedback_path() {
    let kept = |before: &str, x: &str| format!("let kept = {before} - ({before} | join({x}, (k, (old, _)) -> (k, old)));");
    let indexed = "let table = kept + ::x | map((k, v) -> (v, k)) | arrange;";
    let next = "table | map((v, k) -> (k, v))";
    for body in [
        format!("var before : (int, int); {}
            output table = kept + x | map((k, v) -> (v, k));
            set before = {next};", kept("before", "x")),
        format!("let r = loop {{
            var before : (int, int); {} {indexed} set before = {next};
        }}; output table = r::table;", kept("before", "::x")),
        format!("var before : (int, int);
            let r = region {{ {} {indexed} let next = {next}; }};
            set before = r::next; output table = r::table;", kept("::before", "::x")),
    ] {
        for passes in [Config::none(), Config::default(), Config::all()] {
            let program = lower::lower_tree(parse::pipe::parse(&format!("feed x : (int, int); {body}")));
            let finished = timely::execute_directly(move |worker| {
                let mut server = Server::new();
                server.set_passes(passes);
                server.install(worker, "p", &program).unwrap();
                server.feed("p", &"x".into(), "1 val=2", 0).unwrap();
                server.seal("p", &"x".into(), &Antichain::new()).unwrap();
                // A broken cycle would hang spin and worker shutdown.
                let finished = (0..100).any(|_| {
                    worker.step();
                    server.finished("p::table").unwrap()
                });
                for id in worker.installed_dataflows() { worker.drop_dataflow(id); }
                finished
            });
            assert!(finished, "{passes:?}: {body}");
        }
    }
}
