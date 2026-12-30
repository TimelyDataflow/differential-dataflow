use super::*;
use crate::scope_ir::{Program, Source};
use super::super::{dead_code, Config};

fn program(text: &str) -> Program { crate::lower::lower_bound(text) }
fn optimized(text: &str) -> Program { let mut p = program(text); crate::passes::optimize(&mut p); p }
fn linears(scope: &Scope) -> Vec<&[LinearOp]> {
    scope.items.iter().filter_map(|item| match item {
        Item::Op(Node::Linear { ops, .. }) => Some(ops.as_slice()), _ => None,
    }).collect()
}

#[test]
fn composition_discards_arithmetic_and_uses_graphs() {
    let mut p = program(r#"input 0 as x : (int, int);
        output out = x | map((k, v) -> (k, (v, 19) mul)) | map((k, _) -> (k, ()));
    "#);
    // A composed slot's diagnostic source is allowed to disagree with its graph.
    if let Item::Op(Node::Linear { ops, .. }) = &mut p.root.items[0] {
        let LinearOp::Project(lambda) = &mut ops[0] else { unreachable!() };
        lambda.src = "let (k, v) = input in (v, k)".into();
    }
    crate::passes::optimize(&mut p);
    let chains = linears(&p.root);
    let [LinearOp::Project(lambda)] = chains[0] else { panic!("{p:?}") };
    assert_eq!(lambda.src, "let (a, _) = input in (a, ())");
    assert!(!format!("{:?}", lambda.graph().unwrap()).contains("Mul"));
    let once = format!("{p:?}");
    crate::passes::optimize(&mut p);
    assert_eq!(once, format!("{p:?}"));
}

#[test]
fn shared_edges_and_rejected_shapes_stay() {
    let p = optimized(r#"input 0 as x : (int, int);
        let shared = x | map((k, v) -> (k, (v, 1) add));
        output first = shared | map((k, v) -> (v, k));
        output second = shared | map((k, v) -> (k, (v, 2) mul));
    "#);
    assert!(p.root.names.iter().any(|(name, _)| name == "shared"));
    let p = optimized(r#"input 0 as rows : (int, int); output bad = rows | map(((k, v), _) -> (k, v)) | map((k, _) -> (k, ()));
    "#);
    assert!(!crate::shapes::infer(&p, &|_| None).1.conflicts.is_empty());
}

#[test]
fn unprintable_composition_keeps_maps() {
    let first = Lambda::new("let (k, v) = input in (k, v)".into(), &crate::lambda::base_scope());
    let mut b = corgi::Builder::default();
    let x = b.input();
    let k = b.add(Op::Field(0), vec![x]);
    let v = b.add(Op::Field(1), vec![x]);
    let woven = b.add(Op::Weave, vec![v]);
    let out = b.tuple(vec![k, woven]);
    let second = Lambda { src: "deliberately not the graph".into(), graph: Ok(std::sync::Arc::new(b.finish(out))), added_by: None };
    let list = Shape::List(Box::new(Shape::Int));
    let shape = Shape::Prod(vec![Shape::Int, Shape::Prod(vec![list.clone(), list.clone(), list])]);
    assert!(compose_run(&[&first, &second], &shape).is_none());
}

#[test]
fn dead_imports_keep_contracts_inputs_inspects_and_nested_readers() {
    let mut p = program(r#"
        input unused : (int, int);
        input 7 as fed : (int, int);
        let alias = fed;
        input republished : (int, int);
        input observed as observed_in : (int, int);
        let observed = observed_in | inspect("observed");
        input nested : (int, int);
        child_scope: { let result = nested; }
        output out = republished;
        output child = child_scope::result;
    "#);
    assert!(dead_code::run(&mut p.root) > 0);
    assert!(p.root.imports.iter().any(|i| i.from == Source::Input(7.into())));
    assert!(!p.root.names.iter().any(|(n, _)| n == "alias" || n == "unused"));
    assert!(crate::shapes::infer(&p, &|_| None).1.conflicts.is_empty());
    assert_eq!(dead_code::run(&mut p.root), 0);
    let report = crate::plan::report_bound(r#"input absent as dead : (int, ()); input 0 as rows : (int, ()); output out = rows;"#, &[("absent", "absent")], &|_| None, &crate::passes::Config::all()).unwrap();
    assert!(report.unresolved.is_empty());
    assert!(report.emit_ddp().is_ok());
}

#[test]
fn dead_child_exports_remap_parent_and_sibling_readers() {
    let mut p = program(r#"input 0 as rows : (int, int);
        s: {
            let a = rows | map((k,v) -> (v,k));
            let b = rows | map((k,v) -> (k,(v,1) add));
            let c = rows | map((k,v) -> (k,(v,2) add));
        }
        let unused = s::a;
        t: { set x = s::b; let observed = s::c | inspect("observed"); }
        output out = s::b;
    "#);
    assert!(dead_code::run(&mut p.root) > 0);
    let Item::Sub(s) = &p.root.items[0] else { panic!("expected s") };
    assert_eq!(s.exports.iter().map(|e| e.name.as_str()).collect::<Vec<_>>(), ["b", "c"]);
    assert_eq!(p.root.exports[0].value, Ref::ChildExport(0, 0));
    let Item::Sub(t) = &p.root.items[1] else { panic!("expected t") };
    assert_eq!(t.imports[0].from, Source::Parent(Ref::ChildExport(0, 0)));
    assert_eq!(t.imports[1].from, Source::Parent(Ref::ChildExport(0, 1)));
    assert!(!p.root.names.iter().any(|(name, _)| name == "unused"));
    assert!(crate::shapes::infer(&p, &|_| None).1.conflicts.is_empty());
    assert_eq!(dead_code::run(&mut p.root), 0);
}

#[test]
fn identical_imports_merge_but_different_contracts_remain() {
    let mut p = program(r#"input 0 as rows : (int, int);
        s: { let a = rows; }
        output out = rows;"#);
    let mut duplicate = p.root.imports[0].clone();
    duplicate.name = "alias".into();
    p.root.imports.push(duplicate.clone());
    duplicate.shape = Some(Shape::Prod(vec![Shape::Int, Shape::Unit]));
    p.root.imports.push(duplicate);
    p.root.exports[0].value = Ref::Import(1);
    p.root.names.push(("alias".into(), Ref::Import(1)));
    let Item::Sub(child) = &mut p.root.items[0] else { panic!("expected child") };
    child.imports[0].from = Source::Parent(Ref::Import(1));
    assert!(p.root.intern_imports());
    assert_eq!(p.root.imports.len(), 2);
    assert_eq!(p.root.exports[0].value, Ref::Import(0));
    assert_eq!(p.root.names.last().unwrap().1, Ref::Import(0));
    let Item::Sub(child) = &p.root.items[0] else { panic!("expected child") };
    assert_eq!(child.imports[0].from, Source::Parent(Ref::Import(0)));
    assert!(!p.root.intern_imports());
}

/// `s` and `t` are the same loop. Once merged, `q` exports it once, and its two readers are one.
#[test]
fn merged_children_leave_one_export() {
    let text = r#"input 0 as rows : (int, int);
        q: {
            set v = rows + v | distinct;
            s: { set x = rows + x + v | distinct; }
            t: { set x = rows + x + v | distinct; }
        }
        output one = q::s::x | negate;
        output two = q::t::x | negate;"#;
    let report = crate::plan::report(text, &|_| None, &Config::parse("none,structural").unwrap()).unwrap();
    let root = &report.stages.last().unwrap().program.root;
    let Item::Sub(q) = &root.items[0] else { panic!("expected q") };
    assert_eq!((q.exports.len(), root.items.len()), (1, 2));
    assert_eq!(root.exports[0].value, root.exports[1].value);
    // The printed plan says so too, without another pass.
    let printed = report.emit_ddp().unwrap().text;
    let again = crate::plan::report(&printed, &|_| None, &Config::none()).unwrap();
    assert_eq!(report.compare_final(&again), Vec::<String>::new(), "{printed}");
}

/// Moving `s::c` out of `s` leaves its name on the export. Moving `t::c` into `s` must respect it.
#[test]
fn hoisting_keeps_export_names_free() {
    let text = r#"input a : (int, int);
        s: {
            set v = a + v | distinct;
            let c = a | negate;
            t: { let c = v | min; }
        }
        output one = s::c;
        output two = s::t::c;"#;
    let report = crate::plan::report(text, &|_| None, &Config::parse("none,hoist-invariant").unwrap()).unwrap();
    let printed = report.emit_ddp().unwrap().text;
    let again = crate::plan::report(&printed, &|_| None, &Config::none()).unwrap();
    assert_eq!(report.compare_final(&again), Vec::<String>::new(), "{printed}");
}

#[test]
fn a_long_map_run_matches_pairwise_composition() {
    let text = "input 0 as x : (int, int); output out = x | map((k, v) -> (k, (v, 1) add));";
    let p = crate::lower::lower_tree(crate::parse::pipe::parse(text));
    let Item::Op(Node::Linear { ops, .. }) = &p.root.items[0] else { panic!() };
    let LinearOp::Project(map) = &ops[0] else { panic!() };
    let input = Shape::Prod(vec![Shape::Int, Shape::Int]);
    let mut pairwise = map.clone();
    for _ in 1..64 { pairwise = compose_run(&[&pairwise, map], &input).unwrap(); }
    let once = compose_run(&vec![map; 64], &input).unwrap();
    assert_eq!(once.src, pairwise.src);
    assert_eq!(once.graph().unwrap(), pairwise.graph().unwrap());
}
