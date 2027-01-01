//! Check that each emitted program lowers to the graph that produced it.

use std::collections::BTreeMap;
use interactive::{explain, lower, parse, plan};
use interactive::passes::Config;

const REPROS: [(&str, &str); 9] = [
    ("as-of filter on a half join",
    r#"feed a : (int, ()); feed b : (int, ());
        output out = a | lift | half_join(b, 1, (k, ((x, _), t)) -> (k, (x, t)));"#),
    ("F1",
    r#"feed 0 as rows : (int, ());
        s: { set x = ::rows; }
        output out = rows;
        let unused = s::x;"#),
    ("F2",
    r#"feed 0 as rows : (int, int);
        s: {
            let step = x | join(::rows, (k,(l,r)) -> (k,l));
            set x = (::rows + step) | min;
        }
        let dead = rows | map((k,v) -> (v,k));
        output out = rows;"#),
    ("F3",
    r#"feed 0 as rows : (int, int);
        let dead = rows | map((k,v) -> ((k,v),v)) | distinct;
        output out = rows;"#),
    ("F4",
    r#"feed 0 as rows : (int, int);
        let alias = rows | map((k,v) -> (k,v));
        s: { let both = ::rows + ::alias; }
        output out = s::both;"#),
    ("hoisted statements, exported aliases, and nested feedback",
    r#"feed 0 as rows : (int, int);
        outer: {
            var x : (int, int);
            inner: {
                let mapped = ::rows | map((k, v) -> (v, k));
                let joined = mapped | join(::rows, (k, (l, r)) -> (k, l));
                let reduced = joined | min;
            }
            set x = inner::reduced;
        }
        output out = outer::x;
        output invariant = outer::inner::reduced;"#),
    ("local arrangements survive ancestor reuse without structural cleanup (seed 20864)",
    r#"feed 0 as rows : (int, int);
        let twice = rows | arrange | arrange;
        let joined = rows | join(twice, (k, (l, r)) -> (k, l));
        child_scope: { let idx = ::rows | arrange; var x : (int, int); set x = idx; }
        output root = joined;
        output child = child_scope::x;"#),
    ("F3 after structural cleanup (seed 16619)",
    r#"feed 0 as rows : ((int, int), ());
        let both = rows + rows;
        let reduced = both | min;
        let dead = reduced + reduced;
        output out = rows;"#),
    ("reductions masked to the same spelling merge before printing",
    r#"feed 0 as rows : ((int, int), ());
        let sum = rows | reduce((_, vals) -> ((0, vals) fold ((acc, (_, d)) -> (acc, d) add), 1) enlist) | map((k, _) -> (k, ()));
        let all = rows | collect | map((k, _) -> (k, ()));
        output a = sum;
        output b = all;"#),
];

fn roundtrip(first: plan::Report, context: &str) {
    let printed = first.emit_ddp().unwrap();
    assert_eq!(printed.lambdas.graph_changed, 0, "{context}");
    let program = lower::lower_tree(parse::pipe::parse(&printed.text));
    let valid = interactive::validate::validate(&program, &|_| None).unwrap_or_else(|e| panic!("{context}: {e:?}"));
    let outputs: BTreeMap<_, _> = valid.outputs().map(|(name, shape)| (name.to_owned(), shape)).collect();
    assert_eq!(first.exports, outputs, "{context}");
    let differences = first.compare_lowered(plan::ddp::DdpStage::AsOf, program, &|_| None);
    assert!(differences.is_empty(), "{context}: {differences:?}");
}

#[test]
fn minimized_findings_roundtrip_with_every_pass_subset() {
    // Include invariant hoisting and parent-arrangement collapse as well as the original five.
    for mask in 0..1 << Config::NAMES.len() {
        let names = std::iter::once("none").chain(Config::NAMES.into_iter().enumerate()
            .filter(|(i, _)| mask & (1 << i) != 0).map(|(_, n)| n)).collect::<Vec<_>>().join(",");
        let config = Config::parse(&names).unwrap();
        for (finding, text) in REPROS {
            let report = plan::report(text, &|_| None, &config).unwrap();
            roundtrip(report, &format!("{finding}: {names}"));
        }
        let text = r#"feed 0 as rows : (int,int); output out = rows | arrange;"#;
        let program = lower::lower_tree(parse::pipe::parse(text));
        let report = plan::report_program(explain::explain(&program), &|_| None, &config).unwrap();
        roundtrip(report, &format!("F4 explanation: {names}"));
    }
}

#[test]
fn variable_declarations_remain_distinct_from_inferred_shapes() {
    for declaration in ["", "var x : (int, int);"] {
        let text = format!(r#"feed 0 as rows : (int, int);
            s: {{ {declaration} set x = ::rows | map((k,v) -> (k,v)); }}
            output out = rows;"#);
        let config = Config::parse("none,projection").unwrap();
        let report = plan::report(&text, &|_| None, &config).unwrap();
        let printed = report.emit_ddp().unwrap().text;
        assert_eq!(printed.contains("var x : (int, int);"), !declaration.is_empty());
        assert_eq!(printed.contains("var x;"), declaration.is_empty());
        assert!(report.stages.iter().all(|s| s.problems.is_empty()));
        roundtrip(report, declaration);
    }
}

#[test]
fn loop_and_region_remain_distinct_without_feedback() {
    let src = r#"
        feed 0 as region : (int, int);
        let loop = region;
        let timed = loop { let x = ::loop | lift; };
        let plain = region { let x = ::loop | lift; };
        output one = plain::x;
        output two = timed::x;
    "#;
    for config in [Config::none(), Config::all()] {
        let plan = plan::report(src, &|_| None, &config).unwrap();
        let printed = plan.emit_ddp().unwrap().text;
        assert!(printed.contains("let timed = loop {"), "{printed}");
        assert!(printed.contains("let plain = region {"), "{printed}");
        assert_ne!(plan.exports["one"], plan.exports["two"]);
        roundtrip(plan, "different clocks");
    }
}

#[test]
fn region_participates_in_dependency_ordering_as_a_unit() {
    let src = r#"
        feed 0 as rows : (int, ());
        let bundle = region { let a = ::rows; let b = ::c | negate; };
        let c = bundle::a | negate;
        output out = bundle::b;
    "#;
    let error = plan::report(src, &|_| None, &Config::none()).err().unwrap();
    assert!(error.contains("cycle between scopes or lets") && error.contains("bundle"), "{error}");
}

#[test]
fn feedback_breaks_cycles_in_its_own_scope() {
    let parent = r#"
        feed 0 as x : (int, ());
        let r = region { let next = ::x + ::s; };
        set s = r::next;
        output previous = s;
    "#;
    let nested = r#"
        feed 0 as x : (int, ());
        let r = region { set s = ::next; };
        let next = x + r::s;
        output previous = r::s;
    "#;
    roundtrip(plan::report(parent, &|_| None, &Config::none()).unwrap(), "parent feedback");
    let error = plan::report(nested, &|_| None, &Config::none()).err().unwrap();
    assert!(error.contains("cycle between scopes or lets in `root`") && error.contains("r::s"), "{error}");
}
