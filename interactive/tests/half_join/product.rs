//! `half_join` when the root time is a product, such as `(revision, tick)`.
//!
//! A half join compares times in the total order, which for a product is lexicographic.
//! Updates here arrive at incomparable times, under frontiers that are not single points, for long
//! enough that arrangements merge and compact.
//! Each output's updates are compared with a brute-force pairing of every update fed, so a wrong
//! time or multiplicity cannot hide behind a later correction.

use std::collections::BTreeMap;

use interactive::server::{host_point, HostTime, Server};
use interactive::{lower, parse};
use timely::progress::Antichain;
use timely::worker::Worker;
use timely::PartialOrder;

type Point = Vec<u64>;
/// Integer rows, with their time.
type Updates = BTreeMap<(Vec<i64>, Point), i64>;
/// `(key, value)` at a time, with a multiplicity.
type Fed = Vec<((i64, i64), Point, i64)>;

fn at(point: &[u64]) -> HostTime { host_point(point.iter().copied()).unwrap() }
fn lub(a: &[u64], b: &[u64]) -> Point { a.iter().zip(b).map(|(a, b)| *a.max(b)).collect() }

/// A deterministic source of small numbers.
struct Rng(u64);
impl Rng {
    fn below(&mut self, n: u64) -> u64 {
        self.0 = self.0.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
        (self.0 >> 33) % n
    }
}

/// Install `src` at a root width, keeping the changes to each output.
fn install(worker: &mut Worker, src: &str, width: usize) -> Server {
    let mut server = Server::new();
    server.set_export_taps(true);
    let program = lower::lower_tree_at_width(parse::pipe::parse(src), [], width).unwrap();
    server.install(worker, "p", &program).unwrap();
    server
}

fn feed(server: &mut Server, input: usize, rows: &Fed) {
    for ((k, v), time, diff) in rows {
        server.feed_at("p", &input.into(), &format!("{k} val={v} diff={diff}"), &at(time)).unwrap();
    }
}

fn seal(server: &mut Server, frontier: &[Point]) {
    let frontier: Antichain<_> = frontier.iter().map(|p| at(p)).collect();
    for input in [0, 1] { server.seal("p", &input.into(), &frontier).unwrap(); }
}

/// Add the changes to an output since the last call, each at the time it was given.
fn drain(server: &mut Server, output: &str, width: usize, into: &mut Updates) {
    for batch in server.take_changes(&format!("p::{output}")) {
        let lanes = batch.times.to_lanes();
        let rows = interactive::runtime::container::Updates { keys: batch.keys, vals: batch.vals, diffs: batch.diffs };
        for (i, (key, val, diff)) in rows.rows().into_iter().enumerate() {
            let numbers = |s: &str| s.split(|c: char| !(c.is_ascii_digit() || c == '-')).filter(|s| !s.is_empty()).map(|s| s.parse().unwrap()).collect::<Vec<i64>>();
            let row = [numbers(&key), numbers(&val)].concat();
            let time = (0..width).map(|l| lanes.get(l).map_or(0, |lane| lane[i])).collect();
            add(into, (row, time), diff);
        }
    }
}

fn add(into: &mut Updates, key: (Vec<i64>, Point), diff: i64) {
    let n = into.entry(key.clone()).or_default();
    *n += diff;
    if *n == 0 { into.remove(&key); }
}

const JOINS: &str = r#"
    input 0 as a : (int, int);
    input 1 as b : (int, int);
    let ab = a | lift | half_join(b, 0);
    let ba = b | lift | half_join(a, 1, (k, ((y, x), t)) -> (k, ((x, y), t)));
    output delta = (ab + ba) | delay((_, (_, t)) -> t) | map((k, (xy, _)) -> (k, xy));
    output join = a | join(b);
    -- One path alone, at the time of its stream, with the time it computed as data.
    output half = ab;
"#;

/// How the inputs' frontier moves between rounds.
#[derive(Clone, Copy, Debug)]
enum Closing {
    /// `(r+1, 0)`: every tick of a revision closes at once.
    Revisions,
    /// `(r+1, s+1)`: as above, and ticks through `s` settle.
    /// Rows are fed at the open revision alone. One fed ahead at `(r+2, s)` would close and never
    /// be answered, as `(r+1, s+1)` precedes it in the total order and stays open.
    Window,
    /// `(r, s+1)`: ticks settle while the revision stays, so rows at the open revision compact too.
    Ticks,
    /// `(r+1, 0)` and `(r, s)`: a revision closes a few ticks at a time.
    /// With a coordinate between them, `(r, 1, 0)` too, so that what is closed stays a prefix of
    /// the total order. Without it an update at `(r, 1, 0)` would close and never be answered.
    Staircase,
}

/// The delta join is the join, and each half is what the total order says, at every time.
#[test]
fn delta_joins_are_joins_at_incomparable_times() {
    for width in [2, 3] {
        for closing in [Closing::Revisions, Closing::Window, Closing::Ticks, Closing::Staircase] {
            for seed in 0..12 { check_joins(width, closing, seed); }
        }
    }
}

fn check_joins(width: usize, closing: Closing, seed: u64) {
    timely::execute_directly(move |worker| {
        let mut rng = Rng(seed * 77 + 5);
        let mut server = install(worker, JOINS, width);
        let mut fed: [Fed; 2] = Default::default();
        let mut seen: [Updates; 3] = Default::default();
        let mut frontier: Vec<Point> = vec![vec![0; width]];
        const ROUNDS: u64 = 36;
        for round in 0..ROUNDS {
            // Rows at or beyond the frontier, and up to twelve ticks ahead of it. Some retract earlier ones.
            for (input, all) in fed.iter_mut().enumerate() {
                let mut rows: Fed = Vec::new();
                for _ in 0..rng.below(5) {
                    let mut time = frontier[rng.below(frontier.len() as u64) as usize].clone();
                    let ahead = if matches!(closing, Closing::Window | Closing::Ticks) { 1 } else { 2 };
                    for (i, x) in time.iter_mut().enumerate() { *x += rng.below(if i + 1 == width { 12 } else { ahead }); }
                    let retract = !all.is_empty() && rng.below(3) == 0;
                    let row = if retract { all[rng.below(all.len() as u64) as usize].0 } else { (rng.below(3) as i64, rng.below(4) as i64) };
                    rows.push((row, time, if retract { -1 } else { 1 + rng.below(2) as i64 }));
                }
                feed(&mut server, input, &rows);
                all.extend(rows);
            }
            let (r, s) = (round / 3, round / 4);
            let point = |first: u64, last: u64| { let mut p = vec![0; width]; p[0] = first; p[width - 1] = last; p };
            frontier = match closing {
                _ if round + 1 == ROUNDS => vec![],
                Closing::Revisions => vec![point(round + 1, 0)],
                Closing::Window => vec![point(round + 1, s + 1)],
                Closing::Ticks => vec![point(round / 12, round + 1)],
                Closing::Staircase => {
                    let mut steps = vec![point(r + 1, 0), point(r, 4 * (round % 3 + 1))];
                    if width == 3 { steps.push(vec![r, 1, 0]); }
                    steps
                }
            };
            seal(&mut server, &frontier);
            server.spin(worker);
            for (name, into) in ["join", "delta", "half"].iter().zip(&mut seen) { drain(&mut server, name, width, into); }
        }
        let mut expect: [Updates; 2] = Default::default();
        for ((k, x), ta, da) in &fed[0] {
            for ((_, y), tb, db) in fed[1].iter().filter(|b| b.0.0 == *k) {
                let both = lub(ta, tb);
                add(&mut expect[0], (vec![*k, *x, *y], both.clone()), da * db);
                // Vectors compare lexicographically.
                if tb <= ta {
                    let row = [*k, *x, *y].into_iter().chain(both.iter().map(|&t| t as i64)).collect();
                    add(&mut expect[1], (row, ta.clone()), da * db);
                }
            }
        }
        let context = format!("width {width}, {closing:?}, seed {seed}");
        assert!(expect[0].len() > 50, "{context}: the join has updates");
        assert_eq!(seen[0], expect[0], "{context}: the join");
        assert_eq!(seen[1], expect[0], "{context}: the delta join");
        assert_eq!(seen[2], expect[1], "{context}: one half");
    });
}

const AS_OF: &str = r#"
    input 0 as events : (int, int);     -- (key, the tick it happens at)
    input 1 as state : (int, int);
    -- Naive: the event meets the state before it, and nothing revises the answer.
    output naive = events | lift | half_join(state, 0, (k, ((at, v), _)) -> (k, (at, v)));
    -- Both changes prompt an answer, which holds from the later revision and tick.
    -- It counts if the state is from no later a tick than the event, by the event's tick as data.
    let asked = events | lift | half_join(state, 0);
    let revised = state | lift | half_join(events, 1, (k, ((v, at), t)) -> (k, ((at, v), t)));
    output held = asked + revised
        | filter((_, ((at, _), (_, tick))) -> (tick, at) le)
        | delay((_, (_, t)) -> t) | map((k, (row, _)) -> (k, row));
"#;

/// What `output` holds at a point: the updates at or before it in the partial order.
fn as_of(updates: &Updates, point: &[u64]) -> Vec<(Vec<i64>, i64)> {
    let mut rows = BTreeMap::new();
    for ((row, time), diff) in updates {
        if at(time).less_equal(&at(point)) { *rows.entry(row.clone()).or_insert(0) += diff; }
    }
    rows.into_iter().filter(|(_, n)| *n != 0).collect()
}

/// The smallest history on which "an event meets the state at its time" goes wrong with revisions.
/// Revision 0 says the state is 10 from tick 0 and 20 from tick 5.
/// Revision 1 adds an event at tick 3, which should see 10.
/// `(0, 5)` precedes `(1, 3)` in the total order, so the half join sees 20 instead.
/// Revision 2 then changes the state from tick 2 to 30, and the half join does not hear of it.
#[test]
fn a_half_join_is_not_an_as_of_join_across_revisions() {
    timely::execute_directly(|worker| {
        let mut server = install(worker, AS_OF, 2);
        let mut seen: [Updates; 2] = Default::default();
        let steps: [(Fed, Fed); 3] = [
            (vec![], vec![((7, 10), vec![0, 0], 1), ((7, 10), vec![0, 5], -1), ((7, 20), vec![0, 5], 1)]),
            (vec![((7, 3), vec![1, 3], 1)], vec![]),
            (vec![], vec![((7, 10), vec![2, 2], -1), ((7, 30), vec![2, 2], 1), ((7, 30), vec![2, 5], -1), ((7, 10), vec![2, 5], 1)]),
        ];
        for (r, (events, state)) in steps.iter().enumerate() {
            feed(&mut server, 0, events);
            feed(&mut server, 1, state);
            seal(&mut server, &[vec![r as u64 + 1, 0]]);
            server.spin(worker);
            for (name, into) in ["naive", "held"].iter().zip(&mut seen) { drain(&mut server, name, 2, into); }
        }
        let [naive, held] = &seen;
        assert_eq!(as_of(naive, &[1, 3]), [(vec![7, 3, 20], 1)], "the naive answer comes from tick 5");
        assert_eq!(as_of(held, &[1, 3]), [(vec![7, 3, 10], 1)]);
        assert_eq!(as_of(naive, &[2, 9]), [(vec![7, 3, 20], 1)], "and is not revised");
        assert_eq!(as_of(held, &[2, 9]), [(vec![7, 3, 30], 1)]);
    });
}

/// Against an oracle at every point: `held` has each event with the state at its own tick, as the
/// revision knows it, while events and state both change and the past compacts.
#[test]
fn two_half_joins_make_an_as_of_join() {
    for seed in 0..40 {
        timely::execute_directly(move |worker| {
            let mut rng = Rng(seed);
            let mut server = install(worker, AS_OF, 2);
            let (mut events, mut state): (Fed, Fed) = Default::default();
            let mut held = Updates::new();
            let mut settled = 0;
            for r in 0..20 {
                let (mut new_events, mut new_state): (Fed, Fed) = Default::default();
                for _ in 0..rng.below(4) {
                    let (k, tick) = (rng.below(2) as i64, settled + rng.below(8));
                    if rng.below(2) == 0 { new_events.push(((k, tick as i64), vec![r, tick], 1)); }
                    else { new_state.push(((k, rng.below(5) as i64), vec![r, tick], if rng.below(3) == 0 { -1 } else { 1 })); }
                }
                feed(&mut server, 0, &new_events);
                feed(&mut server, 1, &new_state);
                events.extend(new_events);
                state.extend(new_state);
                settled += rng.below(3);
                seal(&mut server, &[vec![r + 1, settled]]);
                server.spin(worker);
                drain(&mut server, "held", 2, &mut held);
                for tick in settled.saturating_sub(3)..settled + 8 {
                    let mut expect = BTreeMap::new();
                    for ((k, at), time, n) in events.iter().filter(|e| e.1[0] <= r && e.1[1] <= tick) {
                        for ((_, v), _, m) in state.iter().filter(|s| s.0.0 == *k && s.1[0] <= r && s.1[1] <= time[1]) {
                            *expect.entry(vec![*k, *at, *v]).or_insert(0) += n * m;
                        }
                    }
                    let expect: Vec<_> = expect.into_iter().filter(|(_, n)| *n != 0).collect();
                    assert_eq!(as_of(&held, &[r, tick]), expect, "seed {seed} at ({r}, {tick})");
                }
            }
        });
    }
}

/// Which frontiers let a half join answer.
///
/// An update waits until nothing before it in the total order can still arrive.
/// The frontier `(2, 0)`, `(0, 5)` leaves revision 0 open at later ticks, all of which precede
/// `(1, 0)` in the total order, so an update there waits even though the join could finish it.
/// Closing revision 0 at every tick releases it.
///
/// A frontier of one point is not enough either, if a row was fed at a later revision than the
/// open one: closing tick 0 closes `(4, 0)`, which `(3, 1)` precedes.
/// Feeding only the open revision, and then moving to the point `(r+1, s+1)`, always answers.
#[test]
fn a_half_join_waits_for_the_whole_of_earlier_revisions() {
    timely::execute_directly(|worker| {
        fn steps(worker: &mut Worker, server: &mut Server, seen: &mut [Updates; 2]) {
            // Not `spin`, which would wait for the next frontier advance.
            for _ in 0..1000 { worker.step(); }
            for (name, into) in ["join", "delta"].iter().zip(seen) { drain(server, name, 2, into); }
        }
        let mut server = install(worker, JOINS, 2);
        let mut seen: [Updates; 2] = Default::default();
        feed(&mut server, 1, &vec![((7, 20), vec![0, 0], 1)]);
        feed(&mut server, 0, &vec![((7, 10), vec![1, 0], 1)]);
        // Everything through revision 1 and tick 4 is closed.
        seal(&mut server, &[vec![2, 0], vec![0, 5]]);
        steps(worker, &mut server, &mut seen);
        let row = BTreeMap::from([((vec![7, 10, 20], vec![1, 0]), 1)]);
        assert_eq!(seen, [row.clone(), Updates::new()], "only the join answers");
        seal(&mut server, &[vec![2, 0], vec![1, 5]]);
        steps(worker, &mut server, &mut seen);
        assert_eq!(seen, [row.clone(), row.clone()]);

        feed(&mut server, 0, &vec![((7, 11), vec![4, 0], 1)]);
        seal(&mut server, &[vec![3, 1]]);
        steps(worker, &mut server, &mut seen);
        let both = BTreeMap::from([((vec![7, 10, 20], vec![1, 0]), 1), ((vec![7, 11, 20], vec![4, 0]), 1)]);
        assert_eq!(seen, [both.clone(), row], "only the join answers");
        seal(&mut server, &[vec![4, 1]]);
        steps(worker, &mut server, &mut seen);
        assert_eq!(seen, [both.clone(), both]);
    });
}
