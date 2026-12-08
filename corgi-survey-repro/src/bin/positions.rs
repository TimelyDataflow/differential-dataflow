//! The positions merge of DDIR (`interactive/src/runtime/merge_positions.rs`, copied unchanged as
//! `src/merge_positions.rs`), on the captured pairs and the two synthetic shapes.
//!
//! One merge call is what DDIR's `CorgiChunk::merge` does with it: view both chunks' rows and
//! diffs into a heap, merge by positions into pieces of `TARGET` rows, read each piece out with
//! `bridge::to_corgi`, and copy and read out the withheld suffix. Its time is the least of `runs`,
//! with the readout also timed on its own. Two variants: the module as it is (rows gathered by
//! position), and `merge_positions_blocks` (consecutive positions of one side gathered as one run).
//! A third, `merge_positions_steps` (with step timers), gives the time by step.
//!
//! Every output is checked against the merge it replaces (9018d09e's survey over whole rows, its
//! suffix and its runs, `survey_merge` below) and against `plan::reference_plan`, row by row and
//! diff by diff; the program panics on a mismatch.
//!
//! `cargo run --release --bin positions -- [data dir] [runs]`. Allocator: mimalloc 0.1.52.

#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

use std::time::{Duration, Instant};

use corgi::flat::bridge::{to_corgi, view};
use corgi::flat::heap::{Heap, Lens, V};
use corgi::flat::kernels::order::Run;
use corgi::Value;
use corgi_survey_repro::plan::{reference_plan, Plan};
use corgi_survey_repro::*;
use corgi_survey_repro::{merge_positions, merge_positions_blocks, merge_positions_steps};

const TARGET: usize = 1 << 20;

/// A merge's output: its pieces (each row's fields and the diffs) and the withheld suffix.
struct Out { pieces: Vec<(Vec<Value>, Value)>, suffix: Option<(usize, usize, Vec<Value>, Value)> }

fn read(h: &mut Heap, rows: V, diffs: V, readout: &mut Duration) -> (Vec<Value>, Value) {
    let start = Instant::now();
    let r = to_corgi(h, &rows);
    h.release(rows);
    let d = to_corgi(h, &diffs);
    h.release(diffs);
    let out = (r.into_prod("rows").unwrap(), d);
    *readout += start.elapsed();
    out
}

#[derive(Clone, Copy)]
enum Variant { Plain, Blocks, Steps }

/// One merge call of `p`, as `CorgiChunk::merge` makes it: its output, and the time of its
/// readout.
fn call(p: &Pair, variant: Variant) -> (Out, Duration) {
    let mut readout = Duration::ZERO;
    let mut h = Heap::new();
    if let Variant::Steps = variant { merge_positions_steps::steps::start(); }
    let (r1, d1) = (view(&mut h, &p.a), view(&mut h, &p.da));
    let (r2, d2) = (view(&mut h, &p.b), view(&mut h, &p.db));
    if let Variant::Steps = variant { merge_positions_steps::steps::mark("view"); }
    let (pieces, suffix) = match variant {
        Variant::Plain => { let m = merge_positions::merge(&mut h, &r1, &r2, &d1, &d2, TARGET); (m.pieces, m.suffix) }
        Variant::Blocks => { let m = merge_positions_blocks::merge(&mut h, &r1, &r2, &d1, &d2, TARGET); (m.pieces, m.suffix) }
        Variant::Steps => { let m = merge_positions_steps::merge(&mut h, &r1, &r2, &d1, &d2, TARGET); (m.pieces, m.suffix) }
    };
    let pieces: Vec<_> = pieces.into_iter().map(|(r, d)| read(&mut h, r, d, &mut readout)).collect();
    if let Variant::Steps = variant { merge_positions_steps::steps::mark("readout"); }
    let suffix = suffix.map(|(side, s)| {
        let (r, d, n) = if side == 0 { (&r1, &d1, p.a.len()) } else { (&r2, &d2, p.b.len()) };
        let (rr, dd) = (h.gather_spans(&[r], &[0], &[s], Lens::All(n - s)), h.gather_spans(&[d], &[0], &[s], Lens::All(n - s)));
        let (f, d) = read(&mut h, rr, dd, &mut readout);
        (side, s, f, d)
    });
    if let Variant::Steps = variant { merge_positions_steps::steps::mark("suffix"); }
    drop(h);
    (Out { pieces, suffix }, readout)
}

/// The merge of 9018d09e: a survey over whole rows, the survivor's trailing one-sided run
/// withheld, matched rows' diffs summed and zeros dropped, the runs copied in one piece.
fn survey_merge(p: &Pair) -> (Option<Value>, Vec<i64>, Option<(usize, usize)>) {
    let (n1, n2) = (p.a.len(), p.b.len());
    let mut h = Heap::new();
    let (r1, r2) = (view(&mut h, &p.a), view(&mut h, &p.b));
    let runs = h.survey(&r1, &r2);
    let (mut s1, mut s2) = (n1, n2);
    let mut body = runs.len();
    while body > 0 {
        match runs[body - 1] {
            Run::A(lo, _) if s2 == n2 => s1 = lo,
            Run::B(lo, _) if s1 == n1 => s2 = lo,
            _ => break,
        }
        body -= 1;
    }
    let (x, y) = (p.da.as_i64("diffs").unwrap(), p.db.as_i64("diffs").unwrap());
    let (mut tags, mut starts, mut lens, mut diffs) = (Vec::new(), Vec::new(), Vec::new(), Vec::new());
    for run in &runs[..body] {
        match *run {
            Run::A(lo, hi) => { tags.push(0); starts.push(lo); lens.push(hi - lo); diffs.extend_from_slice(&x[lo..hi]); }
            Run::B(lo, hi) => { tags.push(1); starts.push(lo); lens.push(hi - lo); diffs.extend_from_slice(&y[lo..hi]); }
            Run::Both(a_lo, a_hi, b_lo, b_hi) => {
                assert!(a_hi == a_lo + 1 && b_hi == b_lo + 1);
                let sum = x[a_lo].wrapping_add(y[b_lo]);
                if sum != 0 { tags.push(0); starts.push(a_lo); lens.push(1); diffs.push(sum); }
            }
        }
    }
    let rows = (!tags.is_empty()).then(|| {
        let g = h.gather_spans(&[&r1, &r2], &tags, &starts, Lens::Each(&lens));
        to_corgi(&mut h, &g)
    });
    let suffix = if s1 < n1 { Some((0, s1)) } else if s2 < n2 { Some((1, s2)) } else { None };
    (rows, diffs, suffix)
}

/// Check `out` against the survey merge and the reference plan. Panics on a mismatch.
fn check(name: &str, p: &Pair, out: &Out, plan: &Plan) {
    let (rows, diffs, suffix) = survey_merge(p);
    assert_eq!(out.suffix.as_ref().map(|s| (s.0, s.1)), suffix, "{name}: suffix");
    let mut k = 0;
    for (fields, d) in &out.pieces {
        let r = Value::Prod(fields.clone());
        let d = d.as_i64("diffs").unwrap();
        assert!(d.len() <= TARGET, "{name}: a piece of {} rows", d.len());
        assert_eq!(&d[..], &diffs[k..k + d.len()], "{name}: diffs differ from the survey merge");
        let expected = rows.as_ref().expect("rows where the survey merge has none");
        let (at, from): (Vec<usize>, Vec<usize>) = (0..d.len()).map(|i| (i, k + i)).unzip();
        assert!(corgi::arrange::compare_idx(&r, expected, &at, &from).iter().all(|&s| s == 0), "{name}: rows differ from the survey merge");
        // The reference plan: the same rows, from either side.
        for (side, src) in [(0u8, &p.a), (1, &p.b)] {
            let (at, from): (Vec<usize>, Vec<usize>) = plan[k..k + d.len()].iter().enumerate().filter(|e| e.1 .0 == side).map(|(i, e)| (i, e.1 as usize)).unzip();
            assert!(corgi::arrange::compare_idx(&r, src, &at, &from).iter().all(|&s| s == 0), "{name}: rows differ from the reference plan");
        }
        assert!(d.iter().zip(&plan[k..k + d.len()]).all(|(&x, e)| x == e.2), "{name}: diffs differ from the reference plan");
        k += d.len();
    }
    assert_eq!(k, diffs.len(), "{name}: rows merged");
    let withheld = out.suffix.as_ref().map_or(0, |s| s.3.len());
    assert_eq!(k + withheld, plan.len(), "{name}: rows merged and withheld against the plan");
}

/// Copied from `src/bin/emission.rs` (`long_runs`).
fn long_runs(p: &Pair, block: usize) -> Pair {
    let n = p.a.len();
    let runs = from_reference(&corgi::arrange::survey_groups(&kv(&p.a), &kv(&p.b)));
    assert!(runs.len() == n && runs.iter().enumerate().all(|(i, r)| *r == (2, i, i + 1, i, i + 1)));
    let (da, db) = (p.da.as_i64("diffs").unwrap(), p.db.as_i64("diffs").unwrap());
    let even = |i: usize| (i / block) % 2 == 0;
    let at_a: Vec<usize> = (0..n).filter(|&i| even(i)).collect();
    let (mut tags, mut offs, mut diffs_b) = (Vec::new(), Vec::new(), Vec::new());
    for i in 0..n {
        if !even(i) { tags.push(1); offs.push(i); diffs_b.push(db[i]); }
        else if i % block == 0 { tags.push(0); offs.push(i); diffs_b.push(if (i / block / 2) % 2 == 0 { da[i].wrapping_neg() } else { da[i] }); }
    }
    Pair {
        a: corgi::arrange::gather(&p.a, &at_a),
        b: corgi::arrange::gather_lanes(&[Some(&p.a), Some(&p.b)], &tags, &offs),
        da: Value::i64(at_a.iter().map(|&i| da[i]).collect()),
        db: Value::i64(diffs_b),
    }
}

/// Copied from the rank-merge prototype's `src/main.rs` (`deep`).
fn deep() -> Pair {
    let (mut a, mut b) = (vec![vec![]; 4], vec![vec![]; 4]);
    for g in 0..2048 {
        let width = if g % 2 == 0 { 1024 } else { 1 };
        for t in 0..width {
            for (side, cols) in [&mut a, &mut b].into_iter().enumerate() {
                cols[0].push(g / 4);
                cols[1].push(g % 4);
                cols[2].push(2 * t + if side == 0 || t % 8 == 0 { 0 } else { 1 });
                cols[3].push(if side == 1 && (g + t / 8) % 2 == 0 { -1 } else { 1 });
            }
        }
    }
    fn make(mut cols: Vec<Vec<i64>>) -> (Value, Value) {
        let d = Value::i64(cols.pop().unwrap());
        let mut it = cols.into_iter().map(Value::i64);
        (Value::Prod(vec![it.next().unwrap(), it.next().unwrap(), Value::Prod(vec![it.next().unwrap()])]), d)
    }
    let (a, da) = make(a);
    let (b, db) = make(b);
    Pair { a, b, da, db }
}

/// One shape: check each variant, then time `n` calls of each, interleaved, and keep the least.
/// Prints one line, and returns the plain, blocks, and readout times, and the steps.
fn run(name: &str, p: &Pair, n: usize) -> ([Duration; 3], Vec<(String, u64, Duration)>) {
    let (da, db) = (p.da.as_i64("diffs").unwrap().into_owned(), p.db.as_i64("diffs").unwrap().into_owned());
    let plan = reference_plan(p, &da, &db);
    for v in [Variant::Plain, Variant::Blocks, Variant::Steps] { check(name, p, &call(p, v).0, &plan); }
    merge_positions_steps::steps::take();
    let mut best = [Duration::MAX; 3];
    let mut steps: Vec<(String, u64, Duration)> = Vec::new();
    for _ in 0..n {
        for v in [Variant::Plain, Variant::Blocks] {
            let start = Instant::now();
            let (out, readout) = call(p, v);
            let t = start.elapsed();
            drop(out);
            match v { Variant::Plain => { best[0] = best[0].min(t); best[2] = best[2].min(readout); } _ => best[1] = best[1].min(t) }
        }
        let _ = call(p, Variant::Steps);
        // Each step's least over the runs.
        for (name, count, t) in merge_positions_steps::steps::take() {
            match steps.iter_mut().find(|e| e.0 == name) { Some(e) => { e.2 = e.2.min(t); } None => steps.push((name, count, t)) }
        }
    }
    println!("{name}\t{}\t{}\t{:.3}\t{:.3}\t{:.3}", p.a.len(), p.b.len(), ms(best[0]), ms(best[1]), ms(best[2]));
    (best, steps)
}

fn main() {
    let (dir, n) = args();
    println!("runs: {n}; allocator: mimalloc 0.1.52");
    println!("name\trows_a\trows_b\tpositions_ms\tpositions_blocks_ms\treadout_ms");
    let mut totals: Vec<(String, usize, [Duration; 3], Vec<(String, u64, Duration)>)> = vec![("captured".into(), 0, [Duration::ZERO; 3], Vec::new())];
    let mut long = None;
    for e in manifest(&dir) {
        let p = load(&dir, &e);
        let (t, steps) = run(&e.idx.to_string(), &p, n);
        let c = &mut totals[0];
        c.1 += p.a.len() + p.b.len();
        for (a, b) in c.2.iter_mut().zip(t) { *a += b; }
        for (name, count, t) in steps {
            match c.3.iter_mut().find(|e| e.0 == name) { Some(e) => { e.1 += count; e.2 += t; } None => c.3.push((name, count, t)) }
        }
        if e.idx == 2370 { long = Some(long_runs(&p, 4096)); }
    }
    for (name, p) in [("long", long.expect("pair 2370")), ("deep", deep())] {
        let (t, steps) = run(name, &p, n);
        totals.push((name.into(), p.a.len() + p.b.len(), t, steps));
    }
    for (name, rows, t, steps) in &totals {
        let r = *rows as f64;
        println!("{name}: {rows} input rows; positions {:.2} ns/row, with block copy {:.2} ns/row; readout {:.2} ns/row ({:.0}% of positions)",
            t[0].as_nanos() as f64 / r, t[1].as_nanos() as f64 / r, t[2].as_nanos() as f64 / r, 100.0 * t[2].as_secs_f64() / t[0].as_secs_f64());
        for (s, count, d) in steps { println!("  step {s:20} {:9.2} ms {:7.2} ns/row ({count} marks)", ms(*d), d.as_nanos() as f64 / r); }
    }
}
