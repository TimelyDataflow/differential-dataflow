//! The survey of each captured pair, four ways: corgi's reference `survey_groups` and flat's
//! `Heap::survey`, each over `(key, val)` and over whole rows `(key, val, time)`.
//!
//! `cargo run --release -- [data dir] [runs]` prints one line per pair and the totals. Each time
//! is the least of `runs` calls; a flat time includes viewing both sides into a new `Heap`, and the
//! view alone is also given. The flat and reference runs must agree, or the program panics.

use std::collections::HashSet;
use std::time::{Duration, Instant};

use corgi::flat::heap::Heap;
use corgi::Value;
use corgi_survey_repro::*;

/// The least total of `n` flat surveys, and that call's view time and runs.
fn flat(n: usize, x: &Value, y: &Value) -> (Duration, Duration, Vec<RunTuple>) {
    let mut best = (Duration::MAX, Duration::ZERO, Vec::new());
    for _ in 0..n {
        let start = Instant::now();
        let mut h = Heap::new();
        let (vx, vy) = (corgi::flat::bridge::view(&mut h, x), corgi::flat::bridge::view(&mut h, y));
        let view = start.elapsed();
        let runs = h.survey(&vx, &vy);
        let total = start.elapsed();
        drop(h);
        if total < best.0 { best = (total, view, from_flat(&runs)); }
    }
    best
}

/// The distinct values of each time lane, over both sides.
fn distinct_lanes(a: &Value, b: &Value) -> Vec<usize> {
    let (ta, tb) = (times(a), times(b));
    let lanes = |t: &Value| match t { Value::Prod(ls) => ls.clone(), _ => panic!("times are a product of lanes") };
    lanes(&ta).iter().zip(lanes(&tb).iter()).map(|(x, y)| {
        let mut set = HashSet::new();
        set.extend(x.as_i64("lane").unwrap().iter().copied());
        set.extend(y.as_i64("lane").unwrap().iter().copied());
        set.len()
    }).collect()
}

fn main() {
    let (dir, n) = args();
    let entries = manifest(&dir);
    println!("runs per variant: {n}; pairs: {}", entries.len());
    println!("idx\tprogram\tlabel\tselection\trows_a\trows_b\tldbc_survey_ms\tref_kv_ms\tflat_kv_ms\tflat_kv_view_ms\tref_rows_ms\tflat_rows_ms\tflat_rows_view_ms\truns_kv\truns_rows\tshared_kv_groups\tshared_sizes({SIZE_BUCKETS})\tshared_rows_groups\tdistinct_per_time_lane\tkey_shape\tval_shape");
    let mut total = [Duration::ZERO; 6];
    let mut ldbc = 0u64;
    for e in &entries {
        let p = load(&dir, e);
        let (akv, bkv) = (kv(&p.a), kv(&p.b));
        let (ref_kv, rkv) = best(n, || corgi::arrange::survey_groups(&akv, &bkv));
        let (flat_kv, flat_kv_view, fkv) = flat(n, &akv, &bkv);
        let (ref_rows, rrows) = best(n, || corgi::arrange::survey_groups(&p.a, &p.b));
        let (flat_rows, flat_rows_view, frows) = flat(n, &p.a, &p.b);
        let (rkv, rrows) = (from_reference(&rkv), from_reference(&rrows));
        for (unit, r, f) in [("(key, val)", &rkv, &fkv), ("whole rows", &rrows, &frows)] {
            if r != f {
                let at = r.iter().zip(f.iter()).position(|(x, y)| x != y);
                panic!("pair {}: flat and reference surveys over {unit} differ: {} against {} runs, first difference at {at:?}: {:?} against {:?}",
                    e.idx, r.len(), f.len(), at.map(|i| r[i]), at.map(|i| f[i]));
            }
        }
        let sizes = shared_sizes(&rkv);
        let shared_rows = rrows.iter().filter(|r| r.0 == 2).count();
        let shapes = fields(&p.a);
        println!("{}\t{}\t{}\t{}\t{}\t{}\t{:.3}\t{:.3}\t{:.3}\t{:.3}\t{:.3}\t{:.3}\t{:.3}\t{}\t{}\t{}\t{}\t{}\t{:?}\t{:?}\t{:?}",
            e.idx, e.program, e.label, e.selection, e.rows_a, e.rows_b, e.ldbc_survey_ns as f64 / 1e6,
            ms(ref_kv), ms(flat_kv), ms(flat_kv_view), ms(ref_rows), ms(flat_rows), ms(flat_rows_view),
            rkv.len(), rrows.len(), sizes.iter().sum::<usize>(), sizes.map(|s| s.to_string()).join("|"), shared_rows,
            distinct_lanes(&p.a, &p.b), corgi::shape_of_value(&shapes[0]), corgi::shape_of_value(&shapes[1]));
        for (t, x) in total.iter_mut().zip([ref_kv, flat_kv, flat_kv_view, ref_rows, flat_rows, flat_rows_view]) { *t += x; }
        ldbc += e.ldbc_survey_ns;
    }
    println!("totals (ms): ldbc_survey {:.1}  ref_kv {:.1}  flat_kv {:.1} (view {:.1})  ref_rows {:.1}  flat_rows {:.1} (view {:.1})",
        ldbc as f64 / 1e6, ms(total[0]), ms(total[1]), ms(total[2]), ms(total[3]), ms(total[4]), ms(total[5]));
    println!("ratios: flat/ref over (key, val) {:.2}; flat/ref over whole rows {:.2}; whole/(key, val) on reference {:.2}; whole/(key, val) on flat {:.2}; flat whole rows / reference (key, val) {:.2}",
        ms(total[1]) / ms(total[0]), ms(total[4]) / ms(total[3]), ms(total[3]) / ms(total[0]), ms(total[4]) / ms(total[1]), ms(total[4]) / ms(total[0]));
}
