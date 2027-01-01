//! `Server::install` knows the shapes of the traces it publishes, and rejects programs whose
//! shapes conflict before installing anything for them.

use interactive::server::host_time;
use timely::progress::Antichain;
use corgi::Shape;
use interactive::scope_ir::Program;
use interactive::server::Server;
use interactive::{lower, parse};

fn program(src: &str) -> Program { bound(src, &[]) }

/// `src`, with inputs bound to traces as `label=trace` binds them at load.
fn bound(src: &str, bindings: &[(&str, &str)]) -> Program {
    let mut program = lower::lower_tree(parse::pipe::parse(src));
    program.bind(bindings.iter().copied()).unwrap();
    interactive::passes::optimize(&mut program);
    program
}

fn ints(n: usize) -> Shape { Shape::Prod(vec![Shape::Int; n]) }

const PRODUCER: &str = r#"feed 0 as rows : ((int, int), ()); output edges = rows | map(((src, dst), ()) -> ((src), (dst)));"#;

#[test]
fn aliases_erase_in_collection_shapes_and_enum_payloads() {
    timely::execute_directly(|worker| {
        let mut server = Server::new();
        let src = r#"
            feed 0 as rows : (Key, Named);
            s: { var v : (Key, Named); set v = ::rows; }
            output out : (Key, Named) = s::v;
            type Named = Entry;
            enum Entry = Value Payload | Empty;
            type Payload = (Scalar, float, (), List(Scalar), Option(Scalar), Result(Scalar, float));
            type Key = Scalar;
            types: { type Scalar = int; }
        "#;
        server.install(worker, "aliases", &program(src)).unwrap();
        let payload = Shape::Prod(vec![Shape::Int, Shape::Float, Shape::Unit,
            Shape::List(Box::new(Shape::Int)), Shape::Sum(vec![Shape::Unit, Shape::Int]),
            Shape::Sum(vec![Shape::Int, Shape::Float])]);
        let expected = (Shape::Int, Shape::Sum(vec![payload, Shape::Unit]));
        assert_eq!(server.trace_shape("aliases::out"), Some(expected.clone()));
        let consumer = r#"
            type Key = int;
            type Payload = (int, float, (), List(int), Option(int), Result(int, float));
            enum Same = Other Payload | Nothing;
            type Named = Same;
            input out as out_in : (Key, Named);
            output out = out_in;
        "#;
        server.install(worker, "consumer", &bound(consumer, &[("out", "aliases::out")])).unwrap();
        assert_eq!(server.trace_shape("consumer::out"), Some(expected));
    });
}

#[test]
fn later_types_are_available_to_shapes_and_qualified_variants() {
    timely::execute_directly(|worker| {
        let src = r#"
            feed 0 as rows : (int, Inner);
            output out = rows | map((k, v) -> (k, v inject Outer::Wrap));
            enum Outer = Wrap Inner;
            enum Other = Wrap int;
            enum Inner = Leaf int;
        "#;
        Server::new().install(worker, "later", &program(src)).unwrap();
    });
}


#[test]
fn exports_publish_their_shapes() {
    timely::execute_directly(move |worker| {
        let mut server = Server::new();
        server.install(worker, "producer", &program(PRODUCER)).unwrap();
        assert_eq!(server.trace_shape("producer::edges"), Some((ints(1), ints(1))));
        // A bound input declares its shape too.
        let flipped = r#"input edges : ((int), (int)); output flipped = edges | map(((src), (dst)) -> ((dst), (src, 0)));"#;
        server.install(worker, "consumer", &bound(flipped, &[("edges", "producer::edges")])).unwrap();
        assert_eq!(server.trace_shape("consumer::flipped"), Some((ints(1), ints(2))));
        let mut loose = lower::lower_tree(parse::pipe::parse(r#"input edges : (int, int); output loose = edges | distinct;"#));
        loose.root.imports[0].shape = None;
        assert_eq!(loose.bind([("edges", "producer::edges")]).unwrap_err(), "input \"edges\" declares no shape");
        // A feed must declare its shape too.
        loose.root.imports[0].from = interactive::scope_ir::Source::Feed("edges".into());
        let err = server.install(worker, "loose", &loose).unwrap_err();
        assert!(err.contains("without declaring its shape"), "{err}");
        // Dropping a producer forgets its shapes.
        server.drop_program(worker, "consumer").unwrap();
        assert_eq!(server.trace_shape("consumer::flipped"), None);
    });
}

#[test]
fn a_bound_input_must_match_its_trace() {
    timely::execute_directly(move |worker| {
        let mut server = Server::new();
        server.install(worker, "producer", &program(PRODUCER)).unwrap();
        let edges = [("edges", "producer::edges")];
        server.install(worker, "agrees", &bound(r#"input edges : ((int), (int)); output a = edges;"#, &edges)).unwrap();
        let err = server.install(worker, "disagrees", &bound(r#"input edges : ((int, int), ()); output b = edges;"#, &edges)).unwrap_err();
        assert!(err.contains("published as"), "{err}");
        assert!(server.snapshot(worker, "disagrees::b").is_err(), "a rejected program publishes nothing");
    });
}

#[test]
fn conflicting_shapes_reject_the_install() {
    timely::execute_directly(move |worker| {
        let mut server = Server::new();
        // Join keys of different shapes.
        let join = r#"feed 0 as a : ((int), ()); feed 1 as b : ((int, int), ()); output j = a | join(b, (k, (_, _)) -> (k, ()));"#;
        let err = server.install(worker, "join", &program(join)).unwrap_err();
        assert!(err.contains("join keys"), "{err}");
        // A field of an integer, through a bound input.
        server.install(worker, "producer", &program(PRODUCER)).unwrap();
        let err = server.install(worker, "proj", &bound(r#"input edges : ((int), (int)); output p = edges | map(((src), _) -> ((src .1), ()));"#,
            &[("edges", "producer::edges")])).unwrap_err();
        assert!(err.contains("conflicting shapes"), "{err}");
        assert!(server.snapshot(worker, "proj::p").is_err());
    });
}

#[test]
fn declared_exports_publish_their_shapes() {
    timely::execute_directly(move |worker| {
        let mut server = Server::new();
        // An export may declare the shape it is inferred to have.
        server.install(worker, "declared", &program(r#"feed 0 as rows : ((int), ()); output d : ((int), ()) = rows;"#)).unwrap();
        assert_eq!(server.trace_shape("declared::d"), Some((ints(1), Shape::Unit)));
        // A declaration that disagrees with the inferred shape rejects the install.
        let err = server.install(worker, "wrong", &program(&PRODUCER.replace("output edges =", "output w : ((int), ()) ="))).unwrap_err();
        assert!(err.contains("output `w`"), "{err}");
    });
}

/// A collection whose shape nothing determines rejects the install: here a variable bound only
/// to itself, which a declared shape would settle.
#[test]
fn collections_without_a_shape_reject_the_install() {
    timely::execute_directly(move |worker| {
        let mut server = Server::new();
        let alone = r#"s: { set v = v | distinct; } output out = s::v;"#;
        let err = server.install(worker, "alone", &program(alone)).unwrap_err();
        assert!(err.contains("variable `v` has no shape"), "{err}");
        let declared = alone.replace("set v =", "var v : ((int), ());\nset v =");
        server.install(worker, "declared", &program(&declared)).unwrap();
    });
}

/// Rows fed or loaded in another shape than their input declares are refused, and none of
/// their batch is staged.
#[test]
fn rows_of_another_shape_are_refused() {
    timely::execute_directly(move |worker| {
        let mut server = Server::new();
        server.install(worker, "producer", &program(PRODUCER)).unwrap();
        let fed = server.feed("producer", &0.into(), "1", 0).unwrap_err();
        assert!(fed.contains("row 1") && fed.contains("expected 2 comma-separated integers"), "{fed}");
        let batch = server.feed("producer", &0.into(), "1,2\n3", 0).unwrap_err();
        assert!(batch.contains("row 2"), "{batch}");
        let file = std::env::temp_dir().join(format!("ddir-rows-{}.txt", std::process::id()));
        std::fs::write(&file, "1 2\n3 4 5\n").unwrap();
        let loaded = server.load(worker, "producer", &0.into(), file.to_str().unwrap(), 1).unwrap_err();
        assert!(loaded.contains("line 2"), "{loaded}");
        server.seal("producer", &0.into(), &Antichain::from_elem(host_time(1))).unwrap();
        server.spin(worker);
        assert!(server.snapshot(worker, "producer::edges").unwrap().is_empty(), "nothing refused was staged");
        server.feed("producer", &0.into(), "1,2\n3,4", 1).unwrap();
        // Integers read as Rust reads them, a leading `+` included.
        std::fs::write(&file, "5 6\n+7 -8\n").unwrap();
        server.load(worker, "producer", &0.into(), file.to_str().unwrap(), 1).unwrap();
        server.seal("producer", &0.into(), &Antichain::from_elem(host_time(2))).unwrap();
        server.spin(worker);
        assert_eq!(server.snapshot(worker, "producer::edges").unwrap().rows().len(), 4);
        std::fs::remove_file(&file).unwrap();
    });
}

#[test]
fn dead_bound_inputs_release_provider_dependencies_but_exports_keep_them() {
    timely::execute_directly(|worker| {
        let mut server = Server::new();
        server.install(worker, "producer", &program(PRODUCER)).unwrap();
        // Exercise install's optimizer too: this tree has not been optimized by the caller.
        let mut unused = lower::lower_tree(parse::pipe::parse(r#"
            input edges as unused : ((int), (int));
            feed 7 as fed : (int, ());
        "#));
        unused.bind([("edges", "producer::edges")]).unwrap();
        server.install(worker, "unused", &unused).unwrap();
        server.feed("unused", &7.into(), "1", 0).unwrap();
        server.drop_program(worker, "producer").unwrap();
        server.install(worker, "producer", &program(PRODUCER)).unwrap();
        server.install(worker, "contract", &bound(r#"input edges : ((int), (int)); output contract = edges;"#, &[("edges", "producer::edges")])).unwrap();
        assert!(server.drop_program(worker, "producer").unwrap_err().contains("live importer"));
        server.drop_program(worker, "contract").unwrap();
        server.drop_program(worker, "producer").unwrap();
    });
}
