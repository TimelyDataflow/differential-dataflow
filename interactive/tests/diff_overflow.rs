//! Diffs wrap, as corgi's integers do: a sum or a negation that overflows wraps, and never panics.
//! The test matters in a debug build, where plain `i64` arithmetic panics on overflow.

use interactive::server::{HostTime, Server};
use interactive::{lower, parse};
use timely::progress::Antichain;

#[test]
fn diff_sums_and_negations_wrap() {
    timely::execute_directly(|worker| {
        let mut server = Server::new();
        let src = r#"
            let xs = input "xs" : (int, int);
            output "held" = xs;
            output "counted" = xs | count;
            output "negated" = xs | negate;
            output "negated_count" = xs | negate | count;
        "#;
        let mut program = lower::lower_tree(parse::pipe::parse(src));
        interactive::passes::optimize(&mut program);
        server.install_with_width(worker, "p", &program, 1).unwrap();
        let time = |t| HostTime::new(smallvec::smallvec![t]);
        let max = i64::MAX;
        // At time 0, one update's diffs sum past `i64::MAX` as the batch is formed, and the
        // other's is `i64::MIN`, whose negation is itself.
        server.feed_at("p", &"xs".into(), &format!("1 val=0 diff={max}\n1 val=0 diff=2\n2 val=0 diff={}", i64::MIN), &time(0)).unwrap();
        // Key 3 is `i64::MAX` at time 0, and its sum across the two times passes it, in the
        // reduce and in the snapshot.
        server.feed_at("p", &"xs".into(), &format!("3 val=0 diff={max}"), &time(0)).unwrap();
        // Time 0 is sealed and read before time 1 is fed, so that the reduce retires each time
        // on its own and evaluates each key once, at its time. A key with rows at both times in
        // one retire is replayed through DD's `Sweep`, whose sums are DD's and do not wrap.
        server.seal("p", &"xs".into(), &Antichain::from_elem(time(1))).unwrap();
        let at0 = ["p::held", "p::counted", "p::negated", "p::negated_count"].map(|output| server.snapshot_as_of(worker, output, &time(0)).unwrap().rows());
        server.feed_at("p", &"xs".into(), &format!("1 val=0 diff={max}\n3 val=0 diff=1"), &time(1)).unwrap();
        server.seal("p", &"xs".into(), &Antichain::new()).unwrap();

        // Each key's diff as of each time: key 1 is `MAX + 2` at time 0, which wraps to
        // `MIN + 1`, and `MIN + 1 + MAX = 0` at time 1, which cancels. Key 3 is `MAX + 1` at
        // time 1, which wraps to `MIN`.
        let row = |k: i64, v: i64, d: i64| (k.to_string(), v.to_string(), d);
        let (min1, min) = (i64::MIN + 1, i64::MIN);
        for (index, (output, want0, want1)) in [
            ("p::held", vec![row(1, 0, min1), row(2, 0, min), row(3, 0, max)], vec![row(2, 0, min), row(3, 0, min)]),
            ("p::counted", vec![row(1, min1, 1), row(2, min, 1), row(3, max, 1)], vec![row(2, min, 1), row(3, min, 1)]),
            ("p::negated", vec![row(1, 0, max), row(2, 0, min), row(3, 0, -max)], vec![row(2, 0, min), row(3, 0, min)]),
            ("p::negated_count", vec![row(1, max, 1), row(2, min, 1), row(3, -max, 1)], vec![row(2, min, 1), row(3, min, 1)]),
        ].into_iter().enumerate() {
            assert_eq!(at0[index], want0, "{output} at 0");
            assert_eq!(server.snapshot_as_of(worker, output, &time(1)).unwrap().rows(), want1, "{output} at 1");
        }
    });
}
