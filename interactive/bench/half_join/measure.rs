// Compiled into a private copy of interactive's tactic module by run.py.
use super::super::test_util::{container, ints, t};
use super::*;
use crate::runtime::join::CorgiJoinTactic;
use differential_dataflow::operators::join::{Fresh, JoinTactic};
use std::collections::BTreeMap;
use std::time::Instant;

type Answer = BTreeMap<(i64, i64, i64, Time, i64, i64), i64>;
fn check(c: &CC, answer: &mut Answer) {
    let keys = c.keys.root().ints();
    let pair = c.vals.root().child(0).unwrap();
    let s = c.vals.root().child(1).unwrap();
    let x = pair.child(0).unwrap().ints();
    let y = pair.child(1).unwrap().ints();
    let a = s.child(0).unwrap().ints();
    let b = s.child(1).unwrap().ints();
    for (i, &d) in c.diffs.iter().enumerate() {
        let k = (keys[i], x[i], y[i], c.times.get(i), a[i], b[i]);
        let count = answer.entry(k.clone()).or_default();
        *count += d;
        if *count == 0 {
            answer.remove(&k);
        }
    }
}

use super::super::test_util::Rng;
use differential_dataflow::trace::chunk::ChunkBatch;
thread_local! {pub(super) static MODE: std::cell::Cell<&'static str> = const {std::cell::Cell::new("stock")};}

// Extra control only for the one-row, positive request fixtures.
pub(super) fn find(
    c: usize,
    rows: &[(i64, u32, u32)],
    sorted: &[i64],
    hits: &mut Vec<lookup::Hit>,
) {
    thread_local! {static FIND: Graph<NumOp> = corgi::parse_ml("input find").unwrap();}
    let ids = rows.iter().map(|r| r.0).collect::<Vec<_>>();
    let mut h = Heap::new();
    let lists = [&ids[..], sorted].map(|lane| {
        let data = h.borrow_i64(lane);
        h.list_stride(lane.len(), 1, data).unwrap()
    });
    let input = h.prod(lists);
    let output = FIND.with(|g| h.eval(g, input).unwrap());
    let (_, pairs) = h.split_list(output);
    let (l, r) = h.unpair(pairs);
    let (lo, hi) = (h.ints(&l), h.ints(&r));
    for (i, &(_, r, u)) in rows.iter().enumerate() {
        if lo[i] < hi[i] {
            hits.push((r, u, c as u32, lo[i] as u32..hi[i] as u32));
        }
    }
}

#[test]
fn compare() {
    let reps: usize = std::env::var("REPS")
        .unwrap_or_else(|_| "9".into())
        .parse()
        .unwrap();
    println!("\nsample,case,layout,mode,rep,ns,raw,net");
    for (case, size, chunks, n, repeats, fan) in [
        ("small", 1 << 20, 256, 256, 1, 1),
        ("one", 1 << 20, 1, 65536, 1, 1),
        ("few", 1 << 22, 16, 65536, 1, 1),
        ("wide", 1 << 22, 256, 65536, 1, 1),
        ("repeat", 1 << 22, 256, 65536, 16, 1),
        ("miss", 1 << 22, 256, 65536, 1, 1),
        ("cancel", 1 << 20, 256, 65536, 2, 1),
        ("fan4", 1 << 18, 64, 32768, 1, 4),
        ("many", 1 << 18, 64, 32768, 4, 4),
        ("target", 1 << 22, 4, 65536, 1, 1),
        ("gaps", 1 << 22, 256, 65536, 1, 1),
        ("large", 1 << 22, 256, 524288, 1, 1),
        ("dense", 1 << 16, 16, 65536, 1, 1),
    ] {
        let spacing = if case == "gaps" { 16 } else { 1 };
        let per_chunk = size / chunks;
        let mut right = vec![];
        for c in 0..chunks {
            let keys: Vec<_> = (c * size / chunks..(c + 1) * size / chunks)
                .flat_map(|k| {
                    std::iter::repeat_n(2 * (k + c * per_chunk * (spacing - 1)) as i64, fan)
                })
                .collect();
            let vals: Vec<_> = (0..keys.len()).map(|i| (i % fan) as i64).collect();
            right.push(CorgiChunk::from_columns(
                ints(&keys),
                ints(&vals),
                std::iter::repeat_with(|| t(0, 0))
                    .take(keys.len())
                    .collect(),
                vec![-2; keys.len()],
            ));
        }
        let batch = Rc::new(ChunkBatch::new(right));
        let width = n / 16;
        let mut rng = Rng(43);
        let stride = spacing * size / (n / repeats);
        let mut rows = (0..n)
            .map(|i| {
                let offset = if case == "large" {
                    rng.below(stride as u64) as usize
                } else {
                    0
                };
                let k = 2 * ((i / repeats) * stride + offset) as i64 + i64::from(case == "miss");
                let x = if case == "cancel" { i / 2 } else { i };
                let d = if case == "cancel" && i % 2 == 1 {
                    -3
                } else {
                    3
                };
                (k, x as i64, d)
            })
            .collect::<Vec<_>>();
        let mut oracle = Answer::new();
        if case != "miss" && case != "cancel" {
            for &(k, x, d) in &rows {
                if (k as usize / 2) % (spacing * per_chunk) >= per_chunk {
                    continue;
                }
                for y in 0..fan {
                    oracle.insert((k, x, y as i64, t(1, 0), 1, 0), -2 * d);
                }
            }
        }
        for layout in ["ascending", "shuffled", "runs"] {
            if layout == "shuffled" {
                let mut rng = Rng(17);
                for i in (1..n).rev() {
                    rows.swap(i, rng.below((i + 1) as u64) as usize);
                }
            }
            if layout == "runs" {
                for run in rows.chunks_mut(width) {
                    run.sort_unstable();
                }
            }
            let mut input: Vec<_> = rows
                .chunks(width)
                .map(|rs| {
                    let cc = container(
                        &rs.iter().map(|r| r.0).collect::<Vec<_>>(),
                        &rs.iter().map(|r| r.1).collect::<Vec<_>>(),
                        &vec![(1, 0); width],
                        &vec![t(1, 0); width],
                        &rs.iter().map(|r| r.2).collect::<Vec<_>>(),
                    );
                    Run::new(cc.keys, cc.vals, cc.times, cc.diffs)
                })
                .collect();
            let mut modes = vec!["stock", "global", "force", "bucket"];
            if fan == 1 && case != "cancel" {
                modes.push("find");
            }
            let mut binary = CorgiJoinTactic::new(
                &Lambda::new(
                    "let (k, (x, s), y) = input in (k, ((x, y), s))".into(),
                    &Default::default(),
                ),
                [
                    Shape::Int,
                    Shape::Prod(vec![Shape::Int, Shape::Prod(vec![Shape::Int, Shape::Int])]),
                    Shape::Int,
                ],
                t(0, 0),
            );
            let mut left = vec![];
            if layout != "shuffled" && case != "cancel" {
                // The same lifted left columns. One ordered batch or 16 overlapping batches.
                modes.push("binary");
                let mut chunks: Vec<_> = input
                    .iter()
                    .map(|r| {
                        CorgiChunk::from_columns(
                            r.keys().clone(),
                            r.vals().clone(),
                            r.times().clone(),
                            r.diffs().to_vec(),
                        )
                    })
                    .collect();
                // Read HJ runs back from the prepared physical left chunks as well.
                input = chunks
                    .iter()
                    .map(|c| {
                        Run::new(
                            c.keys().clone(),
                            c.vals().clone(),
                            c.times().clone(),
                            c.diffs().to_vec(),
                        )
                    })
                    .collect();
                if layout == "ascending" {
                    left.push(Rc::new(ChunkBatch::new(chunks)));
                } else {
                    for chunk in chunks.drain(..) {
                        left.push(Rc::new(ChunkBatch::new(vec![chunk])));
                    }
                }
            }
            let mut tactic = CorgiHalfJoinTactic::new(
                &Lambda::new("let row = input in row".into(), &Default::default()),
                2,
                [Shape::Int, Shape::Int, Shape::Int],
                false,
                &t(0, 0),
            );
            for rep in 0..=reps {
                for j in 0..modes.len() {
                    let mode = modes[(rep + j) % modes.len()];
                    MODE.set(mode);
                    let runs = input.clone();
                    let trace = vec![Rc::clone(&batch)];
                    let lower = Antichain::from_elem(t(1, 0));
                    let mut got = Answer::new();
                    let mut raw = 0;
                    let lhs = left.clone();
                    let floor = t(0, 0);
                    let start = Instant::now();
                    let result = if mode == "binary" {
                        binary.prep(lhs, trace, Fresh::Input0, floor)
                    } else {
                        tactic.prep(runs, trace, lower)
                    };
                    for out in result {
                        raw += out.diffs.len();
                        if rep == 0 {
                            check(&out, &mut got);
                        }
                        std::hint::black_box(out);
                    }
                    let elapsed = start.elapsed().as_nanos();
                    if rep == 0 {
                        assert!(
                            got == oracle,
                            "{case} {layout} {mode} {} vs {}",
                            got.len(),
                            oracle.len()
                        );
                    } else {
                        assert_eq!(raw, oracle.len(), "{case} {mode}");
                        println!(
                            "sample,{case},{layout},{mode},{rep},{elapsed},{raw},{}",
                            oracle.len()
                        );
                    }
                }
            }
        }
    }
}
