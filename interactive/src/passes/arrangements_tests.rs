use super::*;
use crate::passes::Config;
use crate::scope_ir::Program;

fn program(text: &str) -> Program { crate::lower::lower_bound(text) }

fn count(scope: &Scope) -> usize {
    scope.items.iter().map(|item| match item {
        Item::Op(Node::Arrange(_)) => 1, Item::Sub(child) => count(child), _ => 0,
    }).sum()
}

/// The scope's only child scope.
fn scope(parent: &Scope) -> &Scope {
    let mut children = parent.items.iter().filter_map(|i| if let Item::Sub(child) = i { Some(child) } else { None });
    let child = children.next().expect("a child scope");
    assert!(children.next().is_none(), "one child scope");
    child
}

fn rewrite(text: &str, config: Config, removed: usize) -> Program {
    let mut p = program(text);
    let before = count(&p.root);
    let exports = crate::shapes::infer(&p, &|_| None).0.exports;
    super::super::optimize_with(&mut p, &|_| None, &config, &mut |_, _, _, _, _, _| {});
    assert_eq!(count(&p.root) + removed, before);
    let (shapes, problems) = crate::shapes::infer(&p, &|_| None);
    assert!(problems.unknown.is_empty() && problems.conflicts.is_empty(), "{problems:?}");
    assert_eq!(shapes.exports, exports);
    let once = format!("{p:?}");
    super::super::optimize_with(&mut p, &|_| None, &config, &mut |_, _, _, _, _, _| {});
    assert_eq!(once, format!("{p:?}"));
    p
}

fn hoist() -> Config { Config { hoist_invariant: true, ..Config::none() } }
fn collapse() -> Config { Config { collapse_parent_arranges: true, ..Config::none() } }

#[test]
fn siblings_share_and_late_parent_peer_moves_before_children() {
    for peer in ["", "let parent_idx = x | arrange; output parent = parent_idx;"] {
        let p = rewrite(&format!(r#"
            feed 0 as x : (int, int);
            left_scope: {{ let idx = ::x | arrange; let rows = ::x + idx; }}
            right_scope: {{ let idx = ::x | arrange; }}
            {peer}
            output left = left_scope::rows;
            output right = right_scope::idx;
        "#), hoist(), if peer.is_empty() { 1 } else { 2 });
        assert!(matches!(p.root.items[0], Item::Op(Node::Arrange(Ref::Import(0)))));
        // The invariant concat also moves, retaining its row and trace edges.
        assert!(matches!(&p.root.items[1], Item::Op(Node::Concat(refs))
            if refs == &vec![Ref::Import(0), Ref::Local(0)]));
        let Item::Sub(left) = &p.root.items[2] else { panic!() };
        assert!(matches!(left.exports[0].value, Ref::Import(_)));
    }
}

#[test]
fn lone_arrangements_move_but_time_and_feedback_stay() {
    for child in [
        "child: { inner: { let idx = ::x | arrange; } let idx = inner::idx; }",
    ] {
        let text = format!("feed 0 as x : (int, int); {child} output out = child::idx;");
        let after = rewrite(&text, hoist(), 0);
        assert!(matches!(after.root.items[0], Item::Op(Node::Arrange(Ref::Import(0)))));
        let Item::Sub(child) = &after.root.items[1] else { panic!() };
        assert_eq!(count(child), 0);
        assert!(child.imports.iter().any(|i| matches!(i.from, Source::Parent(Ref::Local(0)))));
    }
    for op in ["lift", "delay((_, _) -> (0, 1))"] {
        let p = rewrite(&format!(r#"
            feed 0 as x : (int, int);
            let idx = x | arrange;
            child_scope: {{ let idx = ::x | {op} | arrange; }}
            output root = idx;
            output child = child_scope::idx;
        "#), hoist(), 0);
        let Item::Sub(child) = &p.root.items[1] else { panic!() };
        assert_eq!(child.items.len(), 2, "{op}");
    }
    rewrite(r#"
        feed 0 as x : (int, int);
        let idx = x | arrange;
        child_scope: { var x : (int, int); let idx = x | arrange; set x = ::x; }
        output root = idx;
        output child = child_scope::idx;
    "#, hoist(), 0);
}

#[test]
fn collapse_follows_arrangements_but_not_collection_boundaries() {
    // A trace or a Reduce supplies an index through both child imports.
    // A writable input needs the first Arrange.
    for (source, removed) in [
        ("input trace as x : (int, ());", 2),
        ("feed 0 as x : (int, ());", 1),
        ("feed 0 as rows : (int, ()); let x = rows | min;", 2),
    ] {
        rewrite(&format!(r#"
            {source}
            child: {{ let idx = ::x | arrange; inner: {{ let idx = child::idx | arrange; }} }}
            output out = child::inner::idx;
        "#), collapse(), removed);
    }
    rewrite(r#"
        feed 0 as x : (int, ());
        producer: { let idx = ::x | arrange; }
        consumer: { let idx = ::producer::idx | arrange; }
        output out = consumer::idx;
    "#, collapse(), 0);
    rewrite(r#"
        outer: {
            var x : (int, ());
            let idx = x | arrange;
            inner: { let idx = outer::x | arrange; }
            set x = idx;
        }
        output out = outer::inner::idx;
    "#, collapse(), 0);
}

#[test]
fn switches_and_unlabelled_ir() {
    let text = r#"feed 0 as x : (int, ()); let idx = x | arrange;
        child: { let same = ::idx | arrange; let shared = ::x | arrange; }
        output same = child::same; output shared = child::shared;"#;
    let mut p = program(text);
    fn clear(scope: &mut Scope) {
        scope.labels.clear();
        scope.names.clear();
        for item in &mut scope.items { if let Item::Sub(child) = item { clear(child); } }
    }
    clear(&mut p.root);
    assert!(run(&mut p.root, true, true, &mut |_, _, _, _, _, _| {}));
    let (_, problems) = crate::shapes::infer(&p, &|_| None);
    assert!(problems.conflicts.is_empty() && problems.unknown.is_empty());
    assert_eq!(Config::parse("none,hoist-arranges"), Config::parse("none,hoist-invariant"));
    let first = crate::plan::report(text, &|_| None, &hoist()).unwrap();
    let child = scope(&first.stages.last().unwrap().program.root);
    assert!(child.imports.iter().any(|i| i.from == Source::Parent(Ref::Import(0))));
    let printed = first.emit_ddp().unwrap().text;
    let second = crate::plan::report(&printed, &|_| None, &Config::none()).unwrap();
    assert!(first.compare_final(&second).is_empty());
    assert_eq!(printed, second.emit_ddp().unwrap().text);
}

#[test]
fn inspections_exports_and_feedback_stay() {
    let p = rewrite(r#"
        feed 0 as x : (int, int);
        child: {
            var looped : (int, int);
            let mapped = ::x | map((k, v) -> (v, k));
            let seen = mapped | inspect("keep_this_label");
            set looped = mapped;
        }
        output mapped = child::mapped;
        output seen = child::seen;
        output looped = child::looped;
    "#, hoist(), 0);
    let child = scope(&p.root);
    assert!(matches!(&child.items[0], Item::Op(Node::Inspect { label, input: Ref::Import(_) }) if label == "keep_this_label"));
    assert_eq!(child.vars[0].name, "looped");
    assert!(matches!(child.binds[0].value, Ref::Import(_)));
    assert!(child.exports.iter().any(|e| e.name == "mapped" && matches!(e.value, Ref::Import(_))));
}

#[test]
fn batched_statements_keep_sibling_names_and_dependencies() {
    let p = rewrite(r#"
        feed 0 as x : (int, int);
        first: {
            let a = ::x | map((k, v) -> (k, (v, 1) add));
            let b = ::x | map((k, v) -> (v, k));
            let c = a + b;
        }
        second: {
            let a = ::x | map((k, v) -> (k, (v, 2) add));
            let b = ::x | map((k, v) -> (k, v neg));
            let c = a + b;
        }
        third: { let a = ::first::c | join(::second::c, (k, (a, b)) -> (k, (a, b) add)); }
        output one = first::c;
        output two = second::c;
        output three = third::a;
    "#, hoist(), 2);
    let names: Vec<_> = p.root.items.iter().enumerate().map(|(i, item)| match item {
        Item::Sub(child) => child.name.as_str(),
        Item::Op(_) => p.root.names.iter().find(|(_, r)| *r == Ref::Local(i)).unwrap().0.as_str(),
    }).collect();
    // `one` and `two` are the outputs' indexes, which the join in `third` now shares.
    assert_eq!(names, ["a", "b", "c", "x_map", "x_map2", "x_map_rows",
        "first", "one", "second", "two", "one_join", "third", "three"]);
}

#[test]
fn variant_inputs_and_half_joins_stop_motion_before_fusion() {
    let p = rewrite(r#"
        feed 0 as rows : (int, int);
        outer: {
            var x : (int, int);
            let variant = x | map((k, v) -> (v, k));
            inner: {
                let mapped = outer::variant | map((k, v) -> (v, k));
                let idx = mapped | arrange;
            }
            let mixed = variant + ::rows;
            let joined = mixed | join(::rows, (k, (l, r)) -> (k, l));
            let reduced = joined | min;
            set x = ::rows;
        }
        output out = outer::reduced;
        output inner = outer::inner::idx;
    "#, hoist(), 0);
    assert_eq!(p.root.items.len(), 4); // Only the arrange of imported rows escapes. Each output has one, after the scope.
    assert!(matches!(&p.root.items[2..], [Item::Op(Node::Arrange(Ref::ChildExport(1, _))), Item::Op(Node::Arrange(Ref::ChildExport(1, _)))]));
    let Item::Sub(outer) = &p.root.items[1] else { panic!() };
    assert!(matches!(outer.items[0], Item::Op(Node::Linear { input: Ref::Var(0), .. })));
    assert!(outer.items.iter().any(|i| matches!(i, Item::Op(Node::Reduce { .. }))));
    let inner = outer.items.iter().find_map(|i| if let Item::Sub(c) = i { Some(c) } else { None }).unwrap();
    assert!(inner.items.is_empty());
    let p = rewrite(r#"
        feed 0 as x : (int, int);
        let timed = x | map((k, v) -> (k, (v, (0, 0))));
        child: { let out = ::timed | half_join(::x, 0, (k, ((l, r), t)) -> (k, (l, t))); }
        output out = child::out;
    "#, hoist(), 0);
    let child = scope(&p.root);
    assert!(matches!(child.items[0], Item::Op(Node::HalfJoin { .. })));
    for (input, removed) in [("::x", 0), ("::x | join(::x, (k, (l, r)) -> (k, l))", 1)] {
        let p = rewrite(&format!(r#"
            feed 0 as x : (int, int);
            child: {{
                var again : (int, int);
                let mapped = {input} | map((k, v) -> (v, k));
                let timed = mapped | lift;
                set again = ::x;
            }}
            output out = child::timed;
        "#), Config::all(), removed);
        let child = scope(&p.root);
        assert_eq!(child.items.len(), 1);
        assert!(matches!(&child.items[0], Item::Op(Node::Linear { input: Ref::Import(_), ops })
            if matches!(ops.as_slice(), [LinearOp::Lift])));
    }
}

#[test]
fn regions_share_indexes_with_siblings_and_ancestors() {
    for (left, right, outputs) in [
        ("let a = region { let l = ::x | join(::y); };",
         "let b = region { let r = ::y | join(::x); };", "a::l + b::r"),
        ("let l = x | join(y);",
         "let b = region { let w = loop { let r = ::y | join(::x); }; };", "l + b::w::r"),
    ] {
        let src = format!(r#"
            feed 0 as x : (int, int);
            feed 1 as y : (int, int);
            {left}
            {right}
            output out = {outputs};
        "#);
        for config in [hoist(), Config::all()] {
            let p = rewrite(&src, config, 2);
            // One for each input, and the output's.
            assert_eq!(p.root.items.iter().filter(|i| matches!(i, Item::Op(Node::Arrange(_)))).count(), 3);
            p.root.check_indexes(None).unwrap();
        }
    }
}

#[test]
fn hoisting_reuses_an_index_exported_by_a_region() {
    let p = rewrite(r#"
        feed 0 as x : (int, int);
        let w = region { let c = ::x | min; };
        let r = loop { let a = ::w::c | arrange; };
        output a = r::a;
    "#, hoist(), 1);
    p.root.check_indexes(None).unwrap();
}

#[test]
fn invariants_cross_regions_inside_a_loop() {
    let p = rewrite(r#"
        feed 0 as x : (int, int);
        let w = loop {
            set previous = ::x;
            let r = region {
                let inner = region {
                    let m = ::x | map((k, v) -> v);
                    let c = m | count;
                    let changing = w::previous | negate;
                    let timed = ::x | lift;
                };
            };
        };
        output count = w::r::inner::c;
        output changing = w::r::inner::changing;
        output timed = w::r::inner::timed;
    "#, hoist(), 0);
    assert!(matches!(p.root.items.as_slice(), [
        Item::Op(Node::Linear { .. }), Item::Op(Node::Linear { .. }), Item::Op(Node::Arrange(_)), Item::Op(Node::Reduce { .. }), Item::Sub(_),
        // What leaves a loop leaves as rows, so each output has an index.
        Item::Op(Node::Arrange(Ref::ChildExport(4, 0))), Item::Op(Node::Arrange(Ref::ChildExport(4, 1))),
        Item::Op(Node::Arrange(Ref::ChildExport(4, 2))),
    ]));
    let mut inner = &p.root;
    for name in ["w", "r", "inner"] {
        inner = scope(inner);
        assert_eq!(inner.name, name);
    }
    assert_eq!(inner.items.len(), 2);
    p.root.check_indexes(None).unwrap();
}

#[test]
fn siblings_share_indexes_of_several_exports_of_one_child() {
    let p = rewrite(r#"
        feed 0 as x : (int, int);
        let parts = region {
            let small = ::x | filter((_, v) -> (v, 10) lt);
            let large = ::x | filter((_, v) -> (v, 10) ge);
            let other = ::x | negate;
        };
        let one_scope = region { let r = ::parts::small | join(::parts::large) | join(::parts::other, (k, (l, r)) -> (k, r)); };
        let two_scope = region { let r = ::parts::small | join(::parts::large) | join(::parts::other, (k, (l, r)) -> (k, l)); };
        output one = one_scope::r;
        output two = two_scope::r;
    "#, hoist(), 3);
    // The indexes follow the child in export order.
    let exports: Vec<_> = p.root.items.iter().filter_map(|i| match i {
        Item::Op(Node::Arrange(Ref::ChildExport(0, e))) => Some(*e), _ => None,
    }).collect();
    assert_eq!(exports, [0, 1, 2]);
    assert!(p.root.items[1..4].iter().all(|i| matches!(i, Item::Op(Node::Arrange(_)))));
    p.root.check_indexes(None).unwrap();
}
