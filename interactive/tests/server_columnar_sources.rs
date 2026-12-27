use interactive::server::host_time;
use timely::progress::Antichain;
use interactive::server::Server;
use interactive::{lower, parse};

fn install(server: &mut Server, worker: &mut timely::worker::Worker, name: &str, src: &str) {
    let mut program = lower::lower_tree(parse::pipe::parse(src));
    if program.root.imports.iter().any(|i| i.name == "loose") { program.bind([("loose", "undeclared::loose")]).unwrap(); }
    interactive::passes::optimize(&mut program);
    server.install(worker, name, &program).unwrap();
}

/// A fed input, read through another program's bound input.
const LOOSE: &str = r#"
    input 0 as rows : ((int), ());
    output "loose" = rows;
"#;

/// An input bound to that input's export, its shape checked at install.
const DECLARING: &str = r#"
    input loose as l : ((int), ());
    output "doubled" = l | map(((n), ()) -> (((n, 2) mul), ()));

"#;

/// Everything the server can read back, after the same installs, loads, feeds, and seals.
fn run(workers: usize) -> Vec<Vec<(String, String, i64)>> {
    let guards = timely::execute(timely::Config::process(workers), move |worker| {
        let mut server = Server::new();
        install(&mut server, worker, "undeclared", LOOSE);
        install(&mut server, worker, "declaring", DECLARING);
        let mut seen = Vec::new();
        for epoch in 1..5i64 {
            if worker.index() == 0 {
                for i in 0..10 {
                    server.feed("undeclared", &0.into(), &(i * epoch).to_string(), epoch as u64 - 1).unwrap();
                }
            }
            server.seal("undeclared", &0.into(), &Antichain::from_elem(host_time(epoch as u64))).unwrap();
            server.spin(worker);
            for name in ["undeclared::loose", "declaring::doubled"] {
                seen.push(server.snapshot(worker, name).unwrap().rows());
            }
        }
        seen
    })
    .unwrap();
    guards.join().into_iter().next().unwrap().unwrap()
}

#[test]
fn sources_read_alike_across_workers() {
    let want = run(1);
    assert!(want[want.len() - 2..].iter().all(|s| !s.is_empty()), "every read has rows by the last seal");
    assert_eq!(run(3), want, "3 workers");
}
