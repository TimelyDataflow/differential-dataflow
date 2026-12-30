//! `half_join`: a delta join, two half joins whose results are delayed to their data times, is the
//! join, at the root and inside an iterative scope, as inputs change over several epochs.

#[path = "half_join/product.rs"]
mod product;

use interactive::server::host_time;
use timely::progress::Antichain;
use interactive::server::Server;
use interactive::{lower, parse};

const PROGRAM: &str = r#"
    input 0 as a_in : ((int, int), ());
    let a = a_in | map(((k, x), ()) -> (k, x));
    input 1 as b_in : ((int, int), ());
    let b = b_in | map(((k, y), ()) -> (k, y));

    -- Each of `a`'s updates meets `b`'s at or before it, and each of `b`'s meets `a`'s strictly
    -- before it, so every pair meets once, at the later of its two times.
    let ab = a | lift | half_join(b, 0);
    let ba = b | lift | half_join(a, 1, (k, ((y, x), t)) -> (k, ((x, y), t)));
    output delta = (ab + ba) | delay((_, (_, t)) -> t) | map((k, (xy, _)) -> (k, xy));
    output join = a | join(b);

    -- Reachability from `a`'s keys along `b`'s edges, joining by each method.
    let roots = a | map((k, _) -> (k, ()));
    joined: {
        let step = reach | join(b, (_, ((), dst)) -> (dst, ()));
        set reach = roots + step | distinct;
    }
    halved: {
        let fwd = reach | lift | half_join(b, 0, (_, (((), dst), t)) -> (dst, ((), t)));
        let rev = b | lift | half_join(reach, 1, (_, ((dst, ()), t)) -> (dst, ((), t)));
        let step = (fwd + rev) | delay((_, (_, t)) -> t) | map((n, _) -> (n, ()));
        set reach = roots + step | distinct;
    }
    output reach_join = joined::reach;
    output reach_delta = halved::reach;
"#;

const TICKS: u64 = 24;

/// The rows fed at each tick, as `(input, key, value, diff)`: a few pseudo-random rows of small
/// keys and values each tick, each added and, a few ticks later, retracted. Enough ticks that the
/// arrangements' batches merge, and so compact.
fn feeds(tick: u64) -> Vec<(usize, i64, i64, i64)> {
    let row = |n: u64| {
        let h = n.wrapping_mul(0x9E37_79B9_7F4A_7C15).rotate_left(17).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        ((h % 2) as usize, ((h >> 8) % 6) as i64, ((h >> 16) % 6) as i64)
    };
    let mut rows = Vec::new();
    for i in 0..4 {
        let (input, k, v) = row(4 * tick + i);
        rows.push((input, k, v, 1));
        if tick >= 3 {
            let (input, k, v) = row(4 * (tick - 3) + i);
            rows.push((input, k, v, -1));
        }
    }
    rows
}

/// Many rows of few keys each tick, each added and, two ticks later, half of them retracted: a key
/// has many rows on both sides of each half join.
fn hot_feeds(tick: u64) -> Vec<(usize, i64, i64, i64)> {
    let mut rows = Vec::new();
    for i in 0..40 {
        let row = |tick: u64| ((i % 2) as usize, (i % 5 == 0) as i64, (40 * tick + i) as i64);
        let (input, k, v) = row(tick);
        rows.push((input, k, v, 1));
        if tick >= 2 && i % 4 < 2 {
            let (input, k, v) = row(tick - 2);
            rows.push((input, k, v, -1));
        }
    }
    rows
}

/// Every export after each tick, by name.
fn run(workers: usize) -> Vec<[Vec<(String, String, i64)>; 4]> { run_with(workers, feeds, 1) }

/// Every export after each `every` ticks of `feeds`, by name: with `every` above one, the rows
/// of several times are released together.
fn run_with(workers: usize, feeds: fn(u64) -> Vec<(usize, i64, i64, i64)>, every: u64) -> Vec<[Vec<(String, String, i64)>; 4]> {
    let guards = timely::execute(timely::Config::process(workers), move |worker| {
        let mut server = Server::new();
        let mut program = lower::lower_tree(parse::pipe::parse(PROGRAM));
        interactive::passes::optimize(&mut program);
        server.install(worker, "p", &program).unwrap();
        let mut seen = Vec::new();
        for tick in 0..TICKS {
            if worker.index() == 0 {
                for (input, k, v, d) in feeds(tick) {
                    server.feed("p", &input.into(), &format!("{k},{v} diff={d}"), tick).unwrap();
                }
            }
            if (tick + 1) % every != 0 { continue; }
            for input in [0, 1] {
                server.seal("p", &input.into(), &Antichain::from_elem(host_time(tick + 1))).unwrap();
            }
            server.spin(worker);
            seen.push(["delta", "join", "reach_delta", "reach_join"].map(|name| server.snapshot(worker, &format!("p::{name}")).unwrap().rows()));
        }
        seen
    })
    .unwrap();
    guards.join().into_iter().next().unwrap().unwrap()
}

#[test]
fn delta_joins_are_joins() {
    for workers in [1, 3] {
        for (tick, [delta, join, reach_delta, reach_join]) in run(workers).into_iter().enumerate() {
            assert!(!join.is_empty() && !reach_join.is_empty(), "tick {tick}: the joins have rows");
            assert_eq!(delta, join, "tick {tick}, {workers} workers: the delta join");
            assert_eq!(reach_delta, reach_join, "tick {tick}, {workers} workers: reachability");
        }
    }
}

/// A key with many rows on both sides, at many times, released one tick at a time and several.
#[test]
fn delta_joins_of_hot_keys_are_joins() {
    for every in [1, 8] {
        for (spin, [delta, join, reach_delta, reach_join]) in run_with(1, hot_feeds, every).into_iter().enumerate() {
            assert!(join.len() > 256, "spin {spin}: the join has many rows");
            assert_eq!(delta, join, "spin {spin}, every {every}: the delta join");
            assert_eq!(reach_delta, reach_join, "spin {spin}, every {every}: reachability");
        }
    }
}

const HOT_PRODUCER: &str = r#"
    input 0 as rows : (int, int);
    output a = rows;
    input 1 as rows1 : (int, int);
    output b = rows1;
"#;

/// The delta join and the join of two imports, each half join reading an imported arrangement.
const HOT_CONSUMER: &str = r#"
    input a : (int, int);
    input b : (int, int);
    let ab = a | lift | half_join(b, 0);
    let ba = b | lift | half_join(a, 1, (k, ((y, x), t)) -> (k, ((x, y), t)));
    output delta = (ab + ba) | delay((_, (_, t)) -> t) | map((k, (xy, _)) -> (k, xy));
    output join = a | join(b);
"#;

/// A consumer installed late reads its imports as of its install: the history before it, with
/// rows that were added and retracted, reads as one time, where those rows cancel.
#[test]
fn delta_joins_of_late_imports_are_joins() {
    use interactive::scope_ir::Source;
    for (late, trim) in [(0, true), (9, true), (9, false), (12, true)] {
        timely::execute_directly(move |worker| {
            let program = |src: &str| {
                let mut program = lower::lower_tree(parse::pipe::parse(src));
                let bindings: Vec<(String, String)> = program.root.imports.iter()
                    .filter(|i| matches!(i.from, Source::Input(interactive::server::InputId::Name(_))))
                    .map(|i| (i.name.clone(), format!("producer::{}", i.name))).collect();
                program.bind(bindings.iter().map(|(l, t)| (l.as_str(), t.as_str()))).unwrap();
                interactive::passes::optimize(&mut program);
                program
            };
            let mut server = Server::new();
            server.install(worker, "producer", &program(HOT_PRODUCER)).unwrap();
            for tick in 0..16 {
                if tick == late { server.install(worker, "consumer", &program(HOT_CONSUMER)).unwrap(); }
                for (input, k, v, d) in hot_feeds(tick) {
                    server.feed("producer", &input.into(), &format!("{k} val={v} diff={d}"), tick).unwrap();
                }
                for input in [0, 1] {
                    server.seal("producer", &input.into(), &Antichain::from_elem(host_time(tick + 1))).unwrap();
                }
                server.spin(worker);
                if trim {
                    for export in ["producer::a", "producer::b"] { server.trim(export, Some(&host_time(tick))).unwrap(); }
                }
                if tick >= late {
                    let [delta, join] = ["delta", "join"].map(|name| server.snapshot(worker, &format!("consumer::{name}")).unwrap().rows());
                    assert!(join.len() > 256, "tick {tick}: the join has many rows");
                    assert_eq!(delta, join, "tick {tick}, installed at {late}, trim {trim}: the delta join");
                }
            }
        });
    }
}

#[test]
fn projection_sees_joined_data_time_at_the_stream_timestamp() {

    timely::execute_directly(|worker| {
        let src = r#"
            input 0 as a : (int, int);
            input 1 as b : (int, int);
            let stream = a | lift;
            let match_row = stream | half_join(b, 1);
            output bare = match_row;
            output identity = stream | half_join(b, 1, row -> row);
            output mapped = match_row | map((k, ((l, r), (_, y))) -> (y, (k, (r, l))));
            output projected = stream | half_join(b, 1, (k, ((l, r), (_, y))) -> (y, (k, (r, l))));
            output changed = stream | half_join(b, 1, (k, ((l, _), (x, y))) -> (k, (l, (y, x))));
            output dropped = stream | half_join(b, 1, (_, ((l, r), _)) -> (r, l));
        "#;
        let point = |x, y| interactive::server::host_point([x, y]).unwrap();
        let mut server = Server::new();
        server.set_passes(interactive::passes::Config::all());
        let program = lower::lower_tree_at_width(parse::pipe::parse(src), [], 2).unwrap();
        server.install(worker, "p", &program).unwrap();
        server.feed_at("p", &0.into(), "7 val=10 diff=2", &point(1, 0)).unwrap();
        server.feed_at("p", &1.into(), "7 val=20 diff=-3", &point(0, 2)).unwrap();
        for input in [0, 1] { server.seal("p", &input.into(), &Antichain::new()).unwrap(); }

        // The arrangement is earlier in the total order. Its second coordinate
        // contributes to the data time (1, 2), even in a snapshot at (1, 0).
        for (name, key, val) in [
            ("bare", "7", "tuple(tuple(10,20),tuple(1,2))"),
            ("identity", "7", "tuple(tuple(10,20),tuple(1,2))"),
            ("mapped", "2", "tuple(7,tuple(20,10))"),
            ("projected", "2", "tuple(7,tuple(20,10))"),
            ("changed", "7", "tuple(10,tuple(2,1))"),
            ("dropped", "20", "10"),
        ] {
            let rows = server.snapshot_as_of(worker, &format!("p::{name}"), &point(1, 0)).unwrap().rows();
            assert_eq!(rows, vec![(key.into(), val.into(), -6)], "{name}");
        }
    });
}

/// With one possible time, only the non-strict half contributes at the root.
/// The same delta join inside the reachability loop still sees successive rounds.
#[test]
fn delta_join_with_no_outer_coordinates() {
    timely::execute(timely::Config::process(2), |worker| {
        let mut server = Server::new();
        let program = lower::lower_tree_at_width(parse::pipe::parse(PROGRAM), [], 0).unwrap();
        server.install(worker, "p", &program).unwrap();
        if worker.index() == 0 {
            server.feed_now("p", &0.into(), "1,9").unwrap();
        } else {
            server.feed_now("p", &1.into(), "1,2\n2,3\n3,1").unwrap();
        }
        server.seal("p", &0.into(), &Antichain::new()).unwrap();
        assert_eq!(server.latest_readable("p::join").unwrap(), None);
        server.seal("p", &1.into(), &Antichain::new()).unwrap();
        let [delta, join, reach_delta, reach_join] = ["delta", "join", "reach_delta", "reach_join"]
            .map(|name| server.snapshot(worker, &format!("p::{name}")).unwrap().rows());
        if worker.index() == 0 {
            assert_eq!(join.len(), 1);
            assert_eq!(reach_join.len(), 3);
            assert_eq!(delta, join);
            assert_eq!(reach_delta, reach_join);
        }
    }).unwrap().join().into_iter().for_each(|result| result.unwrap());
}

/// Both sides of a half join must preserve the empty time tuple through upstream operators.
#[test]
fn join_and_reduce_preserve_zero_width() {
    timely::execute_directly(|worker| {
        let text = r#"
            input 0 as a : (int, int);
            let b = a | join(a, (k, (v, _)) -> (k, v));
            let c = a | min;
            output rows = b | lift | half_join(c, 0, (k, ((v, w), ())) -> (k, (v, w)));
        "#;
        let program = lower::lower_tree_at_width(parse::pipe::parse(text), [], 0).unwrap();
        let mut server = Server::new();
        server.install(worker, "p", &program).unwrap();
        server.feed_now("p", &0.into(), "1 val=2\n1 val=3").unwrap();
        server.seal("p", &0.into(), &Antichain::new()).unwrap();
        let mut rows = server.snapshot(worker, "p::rows").unwrap().rows();
        rows.sort();
        assert_eq!(rows, [("1".into(), "tuple(2,2)".into(), 2), ("1".into(), "tuple(3,2)".into(), 2)]);
    });
}
