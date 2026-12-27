//! Export taps hand over each export's changes as columns, once, each at the epoch it happened:
//! summed over every sealed time, they are the export's contents, inserts and retractions of nested rows
//! alike.
use interactive::server::host_time;
use timely::progress::Antichain;
use interactive::runtime::container::Updates;
use interactive::server::Server;
use interactive::{lower, parse};

#[test]
fn tapped_changes_sum_to_the_export_and_are_taken_once() {
    timely::execute_directly(|worker| {
        let mut program = lower::lower_tree(parse::pipe::parse(r#"
            enum Three = A int | B int | C int;
            input 0 as pairs_in : ((int, int), ());
            let pairs = pairs_in | map(((a, b), ()) -> (a, b));
            output "plain" = pairs;
            output "lists" = pairs | collect;
            output "tagged" = pairs | map((a, b) -> (a, b inject C));

        "#));
        interactive::passes::optimize(&mut program);
        let mut server = Server::new();
        server.set_export_taps(true);
        server.install(worker, "taps", &program).unwrap();
        let rows = |shift: i64, diff: i64| (0..257).map(|i| format!("{},{} diff={diff}", i % 11, i - 128 + shift)).collect::<Vec<_>>().join("\n");
        let mut taken_by_export: Vec<Vec<Updates>> = vec![Vec::new(); 3];
        // Two sets of rows, the first retracted and then added again.
        for (epoch, (shift, diff)) in (0u64..).zip([(0, 1), (1000, 1), (0, -1), (0, 1)]) {
            server.feed("taps", &0.into(), &rows(shift, diff), epoch).unwrap();
            server.seal("taps", &0.into(), &Antichain::from_elem(host_time(epoch + 1))).unwrap();
            server.spin(worker);
            for (name, taken) in ["plain", "lists", "tagged"].into_iter().zip(&mut taken_by_export) {
                let changes = server.take_changes(&format!("taps::{name}"));
                assert!(!changes.is_empty(), "{name}, shift {shift}, diff {diff}");
                assert!(changes.iter().all(|c| c.times.to_vec().iter().all(|t| *t == interactive::server::host_time(epoch))), "{name}: changes at another epoch than {epoch}");
                taken.extend(changes.into_iter().map(|c| Updates { keys: c.keys, vals: c.vals, diffs: c.diffs }));
                assert!(server.take_changes(&format!("taps::{name}")).is_empty(), "{name}: changes taken twice");
                let contents = server.snapshot(worker, &format!("taps::{name}")).unwrap();
                let shape = (contents.keys.root().shape(), contents.vals.root().shape());
                assert_eq!(Updates::consolidate(taken.clone(), &shape), contents, "{name}, shift {shift}, diff {diff}");
            }
        }
        assert!(server.take_changes("missing").is_empty());
    });
}
