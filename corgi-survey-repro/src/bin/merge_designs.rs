//! Two merge designs, each on corgi's reference engine and on flat, over the captured pairs.
//!
//! - Design 1 (DDIR at 1993629c): (1a) survey `(key, val)`; (1b) resolve the groups both sides
//!   hold, all at once: a group of one row on each side orders its pair by one comparison of
//!   times (`compare_idx`, or flat's `Heap::signs`), and the other groups' rows are sorted by time
//!   within their group (`sort_blocks` with the groups as labels, or flat's `sort_rows` with one
//!   segment per group); equal times sum their diffs.
//! - Design 2 (DDIR at 9018d09e): (2a) survey whole rows `(key, val, time)`; (2b) sum the diffs
//!   of the rows both sides hold, and drop zeros (on flat, a gather of the pairs' diffs, an
//!   elementwise add and a comparison with zero, as 9018d09e does).
//!
//! Each of the four ends in the same merge plan: the output rows in merge order, each as (side,
//! row, diff), a row both sides hold once with the summed diff, and zero sums dropped. The plans
//! must agree, or the program panics. Copying the output is left out.
//!
//! `cargo run --release --bin merge_designs -- [data dir] [runs]`. Each step's time is the least
//! of `runs`; on flat, viewing both sides (rows and diffs) into the heap is timed on its own.

use std::time::{Duration, Instant};

use corgi::arrange::{compare_idx, gather_lanes, sort_blocks, survey_groups};
use corgi::flat::heap::{Ends, Heap, V};
use corgi::flat::kernels::wise::{Bin, Num, Pred};
use corgi_survey_repro::*;
use corgi_survey_repro::plan::*;

/// Least times of the steps over `n` runs, and the last run's plan.
#[derive(Default, Clone, Copy)]
struct Times { view: Duration, a: Duration, b: Duration }

fn least(n: usize, mut f: impl FnMut() -> (Duration, Duration, Duration, Plan)) -> (Times, Plan) {
    let mut t = Times { view: Duration::MAX, a: Duration::MAX, b: Duration::MAX };
    let mut plan = Plan::new();
    for _ in 0..n {
        let (v, a, b, p) = f();
        t.view = t.view.min(v);
        t.a = t.a.min(a);
        t.b = t.b.min(b);
        plan = p;
    }
    (t, plan)
}

fn reference_one(p: &Pair, da: &[i64], db: &[i64]) -> (Duration, Duration, Duration, Plan) {
    let start = Instant::now();
    let runs = from_reference(&survey_groups(&kv(&p.a), &kv(&p.b)));
    let a = start.elapsed();
    let start = Instant::now();
    let (ta, tb) = (times(&p.a), times(&p.b));
    let g = groups(&runs);
    let signs = compare_idx(&ta, &tb, &g.pa, &g.pb);
    let (perm, same) = if g.tags.is_empty() { (Vec::new(), Vec::new()) } else {
        let order = gather_lanes(&[Some(&ta), Some(&tb)], &g.tags, &g.offs);
        let (perm, eq) = sort_blocks(&g.labels, &order);
        let same = (0..eq.len()).map(|q| q > 0 && eq[q] == eq[q - 1]).collect();
        (perm, same)
    };
    let plan = plan_one(&runs, &g, &signs, &perm, &same, da, db);
    (Duration::ZERO, a, start.elapsed(), plan)
}

fn reference_two(p: &Pair, da: &[i64], db: &[i64]) -> (Duration, Duration, Duration, Plan) {
    let start = Instant::now();
    let runs = from_reference(&survey_groups(&p.a, &p.b));
    let a = start.elapsed();
    let start = Instant::now();
    let (pa, pb) = both_pairs(&runs);
    let sums: Vec<i64> = pa.iter().zip(&pb).map(|(&x, &y)| da[x].wrapping_add(db[y])).collect();
    let keep: Vec<bool> = sums.iter().map(|&s| s != 0).collect();
    let plan = plan_two(&runs, &sums, &keep, da, db);
    (Duration::ZERO, a, start.elapsed(), plan)
}

/// Both sides' rows and diffs viewed into `h`.
fn view<'a>(h: &mut Heap<'a>, p: &'a Pair) -> (V, V, V, V) {
    use corgi::flat::bridge::view;
    (view(h, &p.a), view(h, &p.b), view(h, &p.da), view(h, &p.db))
}

fn flat_one(p: &Pair, da: &[i64], db: &[i64]) -> (Duration, Duration, Duration, Plan) {
    let start = Instant::now();
    let mut h = Heap::new();
    let (ra, rb, _, _) = view(&mut h, p);
    let v = start.elapsed();
    let start = Instant::now();
    let (ka, kb) = { let (x, y) = (h.field_of(&ra, 0), h.field_of(&ra, 1)); let ka = h.prod([x, y]); let (x, y) = (h.field_of(&rb, 0), h.field_of(&rb, 1)); (ka, h.prod([x, y])) };
    let runs: Vec<RunTuple> = from_flat(&h.survey(&ka, &kb));
    let a = start.elapsed();
    let start = Instant::now();
    let (ta, tb) = (h.field_of(&ra, 2), h.field_of(&rb, 2));
    let g = groups(&runs);
    let signs = h.signs(ta.id(), tb.id(), &g.pa, &g.pb);
    let (perm, same) = if g.tags.is_empty() { (Vec::new(), Vec::new()) } else {
        let order = h.gather(&[&ta, &tb], &g.tags, &g.offs);
        let (perm, starts) = h.sort_rows(&order, Ends::Col(&g.ends));
        let same = starts.iter().map(|&s| !s).collect();
        (perm, same)
    };
    let plan = plan_one(&runs, &g, &signs, &perm, &same, da, db);
    let b = start.elapsed();
    drop(h);
    (v, a, b, plan)
}

fn flat_two(p: &Pair, da: &[i64], db: &[i64]) -> (Duration, Duration, Duration, Plan) {
    let start = Instant::now();
    let mut h = Heap::new();
    let (ra, rb, dva, dvb) = view(&mut h, p);
    let v = start.elapsed();
    let start = Instant::now();
    let runs: Vec<RunTuple> = from_flat(&h.survey(&ra, &rb));
    let a = start.elapsed();
    let start = Instant::now();
    let (pa, pb) = both_pairs(&runs);
    let (x, y) = (h.gather_rows(&dva, &pa), h.gather_rows(&dvb, &pb));
    let sums = h.bin(x, y, Bin::Add);
    let shared = h.share(&sums);
    let nonzero = h.cmp_k(shared, Pred::Ne, Num::I(0));
    let keep: Vec<bool> = h.mask(&nonzero).iter().map(|&m| m != 0).collect();
    let plan = plan_two(&runs, &h.ints(&sums), &keep, da, db);
    let b = start.elapsed();
    drop(h);
    (v, a, b, plan)
}

fn main() {
    let (dir, n) = args();
    let entries = manifest(&dir);
    println!("runs per step: {n}; pairs: {}", entries.len());
    println!("idx\tprogram\trows_a\trows_b\tplan_rows\tref_1a\tref_1b\tref_2a\tref_2b\tflat_view\tflat_1a\tflat_1b\tflat_2a\tflat_2b\tshared_groups({SIZE_BUCKETS})");
    let mut total = [Duration::ZERO; 9];
    for e in &entries {
        let p = load(&dir, e);
        let (da, db) = (p.da.as_i64("diffs").unwrap(), p.db.as_i64("diffs").unwrap());
        let (r1, plan_r1) = least(n, || reference_one(&p, &da, &db));
        let (r2, plan_r2) = least(n, || reference_two(&p, &da, &db));
        let (f1, plan_f1) = least(n, || flat_one(&p, &da, &db));
        let (f2, plan_f2) = least(n, || flat_two(&p, &da, &db));
        for (name, plan) in [("reference design 2", &plan_r2), ("flat design 1", &plan_f1), ("flat design 2", &plan_f2)] {
            if plan != &plan_r1 {
                let at = plan.iter().zip(plan_r1.iter()).position(|(x, y)| x != y);
                panic!("pair {}: {name}'s plan differs from reference design 1's: {} against {} rows, first difference at {at:?}: {:?} against {:?}",
                    e.idx, plan.len(), plan_r1.len(), at.map(|i| plan[i]), at.map(|i| plan_r1[i]));
            }
        }
        let sizes = shared_sizes(&from_reference(&survey_groups(&kv(&p.a), &kv(&p.b))));
        let flat_view = f1.view.min(f2.view);
        let row = [r1.a, r1.b, r2.a, r2.b, flat_view, f1.a, f1.b, f2.a, f2.b];
        println!("{}\t{}\t{}\t{}\t{}\t{}\t{}", e.idx, e.program, e.rows_a, e.rows_b, plan_r1.len(),
            row.iter().map(|&d| format!("{:.3}", ms(d))).collect::<Vec<_>>().join("\t"), sizes.map(|s| s.to_string()).join("|"));
        for (t, x) in total.iter_mut().zip(row) { *t += x; }
    }
    let t: Vec<f64> = total.iter().map(|&d| ms(d)).collect();
    println!("totals (ms), steps a + b = sum:");
    println!("  reference  design 1: {:.1} + {:.1} = {:.1}   design 2: {:.1} + {:.1} = {:.1}", t[0], t[1], t[0] + t[1], t[2], t[3], t[2] + t[3]);
    println!("  flat       design 1: {:.1} + {:.1} = {:.1}   design 2: {:.1} + {:.1} = {:.1}   (view, not included: {:.1})", t[5], t[6], t[5] + t[6], t[7], t[8], t[7] + t[8], t[4]);
}
