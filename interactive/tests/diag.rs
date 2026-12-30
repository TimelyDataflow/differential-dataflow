//! Diagnostics: the `diag.*` sources and the shipped views see the programs a server runs, and
//! their state stays bounded while programs are installed and dropped.
use timely::progress::Antichain;
use interactive::server::host_time;
use std::collections::BTreeMap;

use interactive::scope_ir::Program;
use interactive::server::Server;
use interactive::{diag, lower, parse};

const DIAG: &str = include_str!("../server/diag.ddp");

const PAIRS: &str = "
input 0 as edges : ((int, int), ());
let forward = edges | map(((a, b), ()) -> (a, b));
let both = forward | join(forward, (_, (x, y)) -> ((x, y), ()));
output NAME = both | distinct;
";

fn program(src: &str) -> Program {
    let mut p = lower::lower_tree(parse::pipe::parse(src));
    interactive::passes::optimize(&mut p);
    p
}

/// Printed text with each `list(..)` of integers written as the string of those bytes.
fn decode(text: &str) -> String {
    let mut out = String::new();
    let mut rest = text;
    while let Some(at) = rest.find("list(") {
        out.push_str(&rest[..at]);
        let after = &rest[at + 5..];
        let end = after.find(')').expect("a closed list");
        let bytes: Option<Vec<u8>> = after[..end].split(',').filter(|s| !s.is_empty()).map(|s| s.parse().ok()).collect();
        match bytes.and_then(|b| String::from_utf8(b).ok()) {
            Some(s) => out.push_str(&format!("{s:?}")),
            None => out.push_str(&rest[at..at + 5 + end + 1]),
        }
        rest = &after[end + 1..];
    }
    out.push_str(rest);
    out
}

/// A `count` view's rows: each key, decoded, and its count.
fn view(server: &mut Server, worker: &mut timely::worker::Worker, name: &str) -> BTreeMap<String, i64> {
    let rows = server.snapshot(worker, name).expect("a published view").rows();
    rows.into_iter().map(|(key, val, diff)| {
        assert_eq!(diff, 1, "a count row");
        (decode(&key), val.parse().expect("a count"))
    }).collect()
}

#[test]
fn views_see_programs_and_state_stays_bounded() {
    timely::execute_directly(move |worker| {
        let diagnostics = diag::register(worker);
        let mut server = Server::new();
        server.set_diagnostics(std::rc::Rc::clone(&diagnostics));
        let mut views = lower::lower_tree(parse::pipe::parse(DIAG));
        diag::bind_sources(&mut views).unwrap();
        interactive::passes::optimize(&mut views);
        server.install(worker, "diag", &views).unwrap();
        server.install(worker, "p", &program(&PAIRS.replace("NAME", "pairs"))).unwrap();
        server.feed("p", &0.into(), "1,2\n2,3\n3,1\n2,1", 0).unwrap();
        server.seal("p", &0.into(), &Antichain::from_elem(host_time(1))).unwrap();
        server.spin(worker);
        for _ in 0..2 {
            server.sample_diagnostics(worker).unwrap();
            server.spin(worker);
        }
        assert_eq!(server.input_time("p", &0.into()).unwrap(), &host_time(1));

        let time = view(&mut server, worker, "diag::time_by_statement");
        assert!(time.iter().any(|(k, &ns)| k.contains("\"p\"") && k.contains("\"pairs\"") && ns > 0), "{time:#?}");
        assert!(time.keys().all(|k| !k.contains("\"diag\"")), "the diagnostics program is left out: {time:#?}");
        let records = view(&mut server, worker, "diag::records_by_statement");
        assert!(records.iter().any(|(k, &n)| k.contains("\"p\"") && n > 0), "{records:#?}");
        let operators = view(&mut server, worker, "diag::operators_by_program");
        assert!(operators.get("\"p\"").is_some_and(|&n| n > 0), "{operators:#?}");

        // A program installed and dropped every epoch: its time still adds up, and nothing the
        // diagnostics hold grows with the number of installs.
        let mut held = Vec::new();
        for round in 0..30 {
            server.install(worker, "q", &program(&PAIRS.replace("NAME", "pairs"))).unwrap();
            server.feed("q", &0.into(), "1,2\n2,3", 0).unwrap();
            server.seal("q", &0.into(), &Antichain::from_elem(host_time(1))).unwrap();
            server.spin(worker);
            server.sample_diagnostics(worker).unwrap();
            server.spin(worker);
            server.drop_program(worker, "q").unwrap();
            let upper = server.sample_diagnostics(worker).unwrap();
            server.spin(worker);
            for (trace, _) in server.trace_info() {
                if trace.starts_with("diag.") || trace.starts_with("diag::") {
                    server.trim(&trace, Some(&host_time(upper - 1))).unwrap();
                }
            }
            if round == 9 || round == 29 {
                let (ops, triples) = diagnostics.borrow().size();
                let diag_records = diagnostics.borrow().records_by_program().get("diag").copied().unwrap_or(0);
                held.push((ops, triples, diag_records));
            }
        }
        let by_program = view(&mut server, worker, "diag::time_by_program");
        assert!(by_program.get("\"q\"").is_some_and(|&ns| ns > 0), "q's time survives its drops: {by_program:#?}");
        let live = view(&mut server, worker, "diag::operators_by_program");
        assert!(!live.contains_key("\"q\""), "q has no live operators: {live:#?}");
        assert_eq!(held[0].0, held[1].0, "live operators after 10 and 30 cycles: {held:?}");
        assert_eq!(held[0].1, held[1].1, "retired triples after 10 and 30 cycles: {held:?}");
        assert!(held[1].2 <= held[0].2 + held[0].2 / 4 + 64, "the diagnostics program's records stay flat: {held:?}");
        assert_eq!(diagnostics.borrow().unbalanced_records, 0, "DD's drop events retract every record");
    });
}

/// The first import creates the diagnostic trace, whose sampling time already needs a coordinate.
#[test]
fn diagnostic_sources_have_a_width_before_publication() {
    timely::execute_directly(|worker| {
        let mut server = Server::new();
        server.set_diagnostics(diag::register(worker));
        let text = r#"input time : ((int, int), ()); output rows = time;"#;
        let mut program = lower::lower_tree_at_width(parse::pipe::parse(text), [], 0).unwrap();
        diag::bind_sources(&mut program).unwrap();
        let error = server.install(worker, "p", &program).unwrap_err();
        assert!(error.contains("width 1 into width 0"), "{error}");
        assert!(server.published("diag.time").is_none());
    });
}

/// Installing a source for `q` would replace a program of the same name and strand its outputs.
#[test]
fn programs_cannot_take_the_name_of_a_source() {
    timely::execute_directly(|worker| {
        let mut server = Server::new();
        server.set_diagnostics(diag::register(worker));
        let rows = lower::lower_tree(parse::pipe::parse("input rows : (int, ()); output x = rows;"));
        let error = server.install(worker, "diag.time", &rows).unwrap_err();
        assert!(error.contains("reserved for a diagnostic source"), "{error}");

        let mut q = lower::lower_tree(parse::pipe::parse("input time : ((int, int), ()); output y = time;"));
        diag::bind_sources(&mut q).unwrap();
        server.install(worker, "q", &q).unwrap();
        server.drop_program(worker, "q").unwrap();
        server.spin(worker);
        assert!(server.trace_info().is_empty());
    });
}

/// Dropping the last reader reclaims a source, so a source installed without a reader would stay.
#[test]
fn an_unread_source_is_not_installed() {
    timely::execute_directly(|worker| {
        let mut server = Server::new();
        server.set_diagnostics(diag::register(worker));
        let text = "input time : ((int, int), ()); input rows : (int, ()); output x = rows;";
        let mut program = lower::lower_tree(parse::pipe::parse(text));
        diag::bind_sources(&mut program).unwrap();
        server.install(worker, "p", &program).unwrap();
        assert_eq!(server.trace_info(), [("p::x".to_string(), 0)]);
        // Without the passes the import remains, and so does its source.
        server.set_passes(interactive::passes::Config::none());
        server.install(worker, "q", &program).unwrap();
        assert_eq!(server.trace_info(), [("diag.time", 1), ("p::x", 0), ("q::x", 0)].map(|(name, n)| (name.to_string(), n)));
        server.drop_program(worker, "q").unwrap();
        assert_eq!(server.trace_info(), [("p::x".to_string(), 0)]);
    });
}
