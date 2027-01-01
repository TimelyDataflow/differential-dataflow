//! Structs: field names erase at parse, so a program that uses them plans and runs as its
//! positional version does.
use interactive::server::host_time;
use timely::progress::Antichain;
use interactive::{lower, parse, plan, passes::Config, server::Server};

fn program(src: &str) -> interactive::scope_ir::Program { lower::lower_tree(parse::pipe::parse(src)) }

fn report(src: &str) -> plan::Report { plan::report(src, &|_| None, &Config::all()).unwrap() }

fn rows(src: &str, feeds: &[(usize, &str)]) -> Vec<(String, String, i64)> {
    let p = program(src);
    let feeds: Vec<(usize, String)> = feeds.iter().map(|(i, text)| (*i, text.to_string())).collect();
    timely::execute_directly(move |worker| {
        let mut server = Server::new();
        server.set_passes(Config::all());
        server.install(worker, "p", &p).unwrap();
        for (i, text) in feeds { server.feed("p", &i.into(), &text, 0).unwrap(); }
        for imp in &p.root.imports {
            if let interactive::scope_ir::Source::Feed(i) = &imp.from {
                server.seal("p", &(i.clone()).into(), &Antichain::from_elem(host_time(1))).unwrap();
            }
        }
        server.spin(worker);
        server.snapshot(worker, "p::out").unwrap().rows()
    })
}

fn rejects(src: &str, expected: &str) {
    let panic = std::panic::catch_unwind(|| program(src)).expect_err("expected an error");
    let message = panic.downcast_ref::<String>().map(String::as_str)
        .or_else(|| panic.downcast_ref::<&str>().copied()).expect("a string panic");
    assert!(message.contains(expected), "expected {expected:?}, got {message:?} for {src}");
}

const DECLARED: &str = r#"
    enum Kind = Click | View int;
    struct Person = { id: int, city: int };
    struct Post = { author: Person, kind: Kind, likes: int };
"#;

/// Each program with names, and the same program written by position. The struct in a shape is
/// the tuple of its fields' shapes; a struct pattern or construction is a tuple ascribed that tuple.
const PAIRS: &[(&str, &str)] = &[
    // a field read through an ascribed parameter, and through a field declared as a struct
    ("feed 0 as rows : (int, Post); output out = rows | map((k, m : Post) -> (m.author.city, m.likes));",
     "feed 0 as rows : (int, ((int, int), Kind, int)); output out = rows | map((k, m : ((int, int), Kind, int)) -> (m.0.1, m.2));"),
    // struct patterns, nested, with `..`
    ("feed 0 as rows : (int, Post); output out = rows | map((k, Post { author = Person { city, .. }, likes, .. }) -> (city, likes));",
     "feed 0 as rows : (int, ((int, int), Kind, int)); output out = rows | map((k, ((_, city) : (int, int), _, likes) : ((int, int), Kind, int)) -> (city, likes));"),
    // a construction
    ("feed 0 as rows : (int, Person); output out = rows | map((k, p : Person) -> (k, Post { likes = 0, author = p, kind = () inject Click }));",
     "feed 0 as rows : (int, (int, int)); output out = rows | map((k, p : (int, int)) -> (k, (p, () inject Click, 0) : ((int, int), Kind, int)));"),
    // fragments: struct patterns erase to tuples, `_` for what `..` skips
    ("feed 0 as people : (int, Person);
      feed 1 as posts : (int, Post);
      output out = posts(p, Post { author = Person { id = a, .. }, kind = View(n), likes }) * people(a, Person { city, .. }) |- (city, (p, n, likes));",
     "feed 0 as people : (int, (int, int));
      feed 1 as posts : (int, ((int, int), Kind, int));
      output out = posts(p, ((a, _), View(n), likes)) * people(a, (_, city)) |- (city, (p, n, likes));"),
];

/// What `ddir-plan` prints by default: every stage, from lowering to the as-of drop.
#[test]
fn named_programs_plan_as_their_positional_versions() {
    for (named, positional) in PAIRS {
        let named = format!("{DECLARED}{named}");
        let positional = format!("{DECLARED}{positional}");
        assert_eq!(report(&named).print(), report(&positional).print(), "{named}");
    }
}

/// Emitted DDP keeps lambda source as written, so each stage must declare the structs it uses.
#[test]
fn emitted_ddp_declares_the_structs_it_names() {
    for (named, _) in PAIRS {
        let named = report(&format!("{DECLARED}{named}"));
        for (stage, emitted) in named.emit_ddp_stages().unwrap() {
            assert_eq!(emitted.lambdas.graph_changed, 0, "{}", emitted.text);
            let p = program(&emitted.text);
            interactive::validate::validate(&p, &|_| None).unwrap_or_else(|e| panic!("{stage:?}: {e:?}\n{}", emitted.text));
        }
    }
}

#[test]
fn named_fragments_run_as_their_positional_versions() {
    let feeds = [
        (0, "1 val=tuple(1,10)\n2 val=tuple(2,20)"),
        (1, "7 val=tuple(tuple(1,0),inject(1,5),3)\n8 val=tuple(tuple(2,0),inject(0,tuple()),4)\n9 val=tuple(tuple(2,0),inject(1,6),2)"),
    ];
    let (named, positional) = PAIRS[3];
    let out = rows(&format!("{DECLARED}{named}"), &feeds);
    assert_eq!(out, rows(&format!("{DECLARED}{positional}"), &feeds));
    assert_eq!(out.len(), 2, "{out:?}");
}

#[test]
fn struct_errors_say_what_is_wrong() {
    for (src, expected) in [
        ("struct P = { a: int, a: int };", "struct `P` declares `a` twice"),
        ("struct P = { a: int }; enum P = One;", "type `P` declared twice"),
        ("struct P = { a: Q }; struct Q = { b: P };", "recursive types: P -> Q -> P"),
        ("struct P = { a: Missing };", "unknown type `Missing`"),
        ("struct P = { a: int, b: int }; feed 0 as x : (int, P); output out = x(k, P { a }) |- (k, a);", "`P { … }` does not name `b`"),
        ("struct P = { a: int, b: int }; feed 0 as x : (int, P); output out = x(k, P { a, c, .. }) |- (k, a);", "struct `P` has no field `c`"),
        ("struct P = { a: int, b: int }; feed 0 as x : (int, P); output out = x(k, P { a, a = z, .. }) |- (k, a);", "`P { … }` names `a` twice"),
        ("feed 0 as x : (int, int); output out = x(k, Q { a, .. }) |- (k, a);", "unknown struct `Q`"),
    ] {
        rejects(src, expected);
    }
}

#[test]
fn aliases_keep_fields_and_survive_printing() {
    let src = r#"
        type Text = List(int);
        type User = Person;
        struct Person = { name: Text, city: int };
        type Resident = User;
        struct Home = { who: Resident };
        feed 0 as people : (int, Home);
        output by_city = people | map((k, h : Home) -> (h.who.city, h.who.name : Text));
        output names = people | map((k, h : Home) -> (k, h.who))
            | map((k, p : Resident) -> (k, p.name));
    "#;
    for (stage, emitted) in report(src).emit_ddp_stages().unwrap() {
        assert!(emitted.text.contains("type Text = List(int);"), "{}", emitted.text);
        interactive::validate::validate(&program(&emitted.text), &|_| None)
            .unwrap_or_else(|e| panic!("{stage:?}: {e:?}\n{}", emitted.text));
    }
}

#[test]
fn aliases_reserve_their_names_for_generated_enums() {
    let src = r#"
        type Sum0 = int;
        type __sum0 = Option(int);
        feed 0 as data : (Sum0, __sum0);
        output out = data | map((k : Sum0, v : __sum0) -> (k, v));
    "#;
    for (_, emitted) in report(src).emit_ddp_stages().unwrap() {
        interactive::validate::validate(&program(&emitted.text), &|_| None).unwrap();
    }
}
