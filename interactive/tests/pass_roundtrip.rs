//! Minimized optional-pass round trips: compare topology, scalar graphs, and printed text.

use interactive::{explain, lower, parse, plan};
use interactive::passes::Config;

const REPROS: [(&str, &str); 10] = [
    ("F1",
    r#"input 0 as rows : (int, ());
        s: { set x = rows; }
        output out = rows;
        let unused = s::x;"#),
    ("F2",
    r#"input 0 as rows : (int, int);
        s: {
            let step = x | join(rows, (k,(l,r)) -> (k,l));
            set x = (rows + step) | min;
        }
        let dead = rows | map((k,v) -> (v,k));
        output out = rows;"#),
    ("F3",
    r#"input 0 as rows : (int, int);
        let dead = rows | map((k,v) -> ((k,v),v)) | distinct;
        output out = rows;"#),
    ("F4",
    r#"input 0 as rows : (int, int);
        let alias = rows | map((k,v) -> (k,v));
        s: { let both = rows + alias; }
        output out = s::both;"#),
    ("hoisted statements, exported aliases, and nested feedback",
    r#"input 0 as rows : (int, int);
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
        output invariant = ::outer::inner::reduced;"#),
    ("local arrangements survive ancestor reuse without structural cleanup (seed 20864)",
    r#"input 0 as rows : (int, int);
        let twice = rows | arrange | arrange;
        let joined = rows | join(twice, (k, (l, r)) -> (k, l));
        child_scope: { let idx = ::rows | arrange; var x : (int, int); set x = idx; }
        output root = joined;
        output child = child_scope::x;"#),
    ("F3 after structural cleanup (seed 16619)",
    r#"input 0 as rows : ((int, int), ());
        let both = rows + rows;
        let reduced = both | min;
        let dead = reduced + reduced;
        output out = rows;"#),
    ("reductions masked to the same spelling merge before printing",
    r#"input 0 as rows : ((int, int), ());
        let sum = rows | reduce((_, vals) -> ((0, vals) fold ((acc, (_, d)) -> (acc, d) add), 1) enlist) | map((k, _) -> (k, ()));
        let all = rows | collect | map((k, _) -> (k, ()));
        output a = sum;
        output b = all;"#),
    ("child scopes agree on export order after merging x into z",
    r#"input i : (int, int);
        input j : (int, int);
        p: { z: { let v = i; } y: { let v = j; } }
        q: { z: { let v = i; } y: { let v = j; } x: { let v = i; } }
        output out = p::z::v + p::y::v + q::z::v + q::y::v + q::x::v;"#),
    ("merging child exports exposes a redundant alias",
    r#"input i : (int, int);
        s: { t: { let b = i; } let c = t::b; }
        let x = s::c;
        let y = s::t::b;
        output out = x + y;"#),
];

fn roundtrip(first: plan::Report, config: Config, context: &str) {
    let printed = first.emit_ddp().unwrap();
    assert_eq!(printed.lambdas.graph_changed, 0, "{context}");
    let second = plan::report(&printed.text, &|_| None, &config).unwrap();
    let differences = first.compare_final(&second);
    assert!(differences.is_empty(), "{context}: {differences:?}");
    assert_eq!(printed.text, second.emit_ddp().unwrap().text, "{context}");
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
            roundtrip(report, config, &format!("{finding}: {names}"));
        }
        let text = r#"input 0 as rows : (int,int); output out = rows | arrange;"#;
        let program = lower::lower_tree(parse::pipe::parse(text));
        let report = plan::report_program(explain::explain(&program), &|_| None, &config).unwrap();
        roundtrip(report, config, &format!("F4 explanation: {names}"));
    }
}

#[test]
fn variable_declarations_remain_distinct_from_inferred_shapes() {
    for declaration in ["", "var x : (int, int);"] {
        let text = format!(r#"input 0 as rows : (int, int);
            s: {{ {declaration} set x = rows | map((k,v) -> (k,v)); }}
            output out = rows;"#);
        let config = Config::parse("none,projection").unwrap();
        let report = plan::report(&text, &|_| None, &config).unwrap();
        let printed = report.emit_ddp().unwrap().text;
        assert_eq!(printed.contains("var x : (int, int);"), !declaration.is_empty());
        assert_eq!(printed.contains("var x;"), declaration.is_empty());
        assert!(report.stages.iter().all(|s| s.problems.is_empty()));
        roundtrip(report, config, declaration);
    }
}

#[test]
fn loop_and_region_remain_distinct_without_feedback() {
    let src = r#"
        input 0 as region : (int, int);
        let loop = region;
        let timed = loop { let x = loop | lift; };
        let plain = region { let x = loop | lift; };
        output one = plain::x;
        output two = timed::x;
    "#;
    for config in [Config::none(), Config::all()] {
        let plan = plan::report(src, &|_| None, &config).unwrap();
        let printed = plan.emit_ddp().unwrap().text;
        assert!(printed.contains("let timed = loop {"), "{printed}");
        assert!(printed.contains("let plain = region {"), "{printed}");
        assert_ne!(plan.exports["one"], plan.exports["two"]);
        roundtrip(plan, Config::none(), "different clocks");
    }
}

#[test]
fn region_participates_in_dependency_ordering_as_a_unit() {
    let src = r#"
        input 0 as rows : (int, ());
        let bundle = region { let a = rows; let b = c | negate; };
        let c = bundle::a | negate;
        output out = bundle::b;
    "#;
    let error = plan::report(src, &|_| None, &Config::none()).err().unwrap();
    assert!(error.contains("cycle between scopes or lets") && error.contains("bundle"), "{error}");
}

#[test]
fn feedback_breaks_cycles_in_its_own_scope() {
    let parent = r#"
        input 0 as x : (int, ());
        let r = region { let next = x + s; };
        set s = r::next;
        output previous = s;
    "#;
    let nested = r#"
        input 0 as x : (int, ());
        let r = region { set s = next; };
        let next = x + r::s;
        output previous = r::s;
    "#;
    roundtrip(plan::report(parent, &|_| None, &Config::none()).unwrap(), Config::none(), "parent feedback");
    let error = plan::report(nested, &|_| None, &Config::none()).err().unwrap();
    assert!(error.contains("cycle between scopes or lets in `root`") && error.contains("r::s"), "{error}");
}
