//! Consolidation after a sort, three ways, on the captured pairs' rows: each pair's two sides end to
//! end, sorted by `Heap::sort_rows` (equal rows of the two sides fall into one run), then:
//!
//! - `heap`: DDIR's `heap::consolidate` at 53aec021, five heap steps: the diffs gathered by the
//!   permutation, made a list with a row a run, summed by `reduce`, compared with zero, filtered;
//! - `pass`: DDIR's `heap::consolidate` after it, one pass over `perm` and `starts`;
//! - `runs`: 1993629c's `consolidate_runs`, one pass over the sort's run labels, in Rust.
//!
//! Each returns the first row of each run whose diffs do not sum to zero, and the sum; the three
//! must agree, or the program panics. Each time is the least of `runs`; the sort is not timed.
//!
//! `cargo run --release --bin consolidate -- [data dir] [runs]`. Allocator: mimalloc 0.1.52.

#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

use std::time::{Duration, Instant};

use corgi::flat::bridge::view;
use corgi::flat::col::{Affine, ColData};
use corgi::flat::heap::{BoundsIn, Ends, Heap, V};
use corgi::flat::kernels::rows::Red;
use corgi::flat::kernels::wise::{Num, Pred};
use corgi::Value;
use corgi_survey_repro::*;

/// 53aec021's `heap::consolidate` (with `heap::select` inlined).
fn heap_steps(h: &mut Heap, diffs: &V, perm: &[usize], starts: &[bool]) -> (V, V) {
    let (mut ends, mut firsts) = (Vec::new(), Vec::new());
    for (q, &start) in starts.iter().enumerate() {
        if start {
            if q > 0 { ends.push(q); }
            firsts.push(perm[q] as i64);
        }
    }
    if !perm.is_empty() { ends.push(perm.len()); }
    let sorted = h.gather_rows(diffs, perm);
    let runs = h.list_with(ends, sorted);
    let sums = h.reduce(runs, Red::Add);
    let shared = h.share(&sums);
    let nonzero = h.cmp_k(shared, Pred::Ne, Num::I(0));
    let firsts = h.leaf(ColData::i64(firsts));
    let pair = h.prod([firsts, sums]);
    let n = h.rows(&pair);
    let pair = h.prod([nonzero, pair]);
    let list = h.list(BoundsIn::Stride { k: n, rows: 1 }, pair);
    let kept = h.filter(list);
    let kept = h.elems(kept);
    h.unpair(kept)
}

/// The `heap::consolidate` that replaces it: one pass over `perm` and `starts`.
fn one_pass(h: &mut Heap, diffs: &V, perm: &[usize], starts: &[bool]) -> (V, V) {
    let (firsts, sums) = {
        let d = h.ints(diffs);
        let (mut firsts, mut sums) = (Vec::new(), Vec::new());
        let mut q = 0;
        while q < perm.len() {
            let first = perm[q];
            let mut sum = d[first];
            q += 1;
            while q < perm.len() && !starts[q] {
                sum = sum.wrapping_add(d[perm[q]]);
                q += 1;
            }
            if sum != 0 {
                firsts.push(first as i64);
                sums.push(sum);
            }
        }
        (firsts, sums)
    };
    (h.leaf(ColData::i64(firsts)), h.leaf(ColData::i64(sums)))
}

/// 1993629c's `consolidate_runs`, with its `net`: `labels[q]` numbers the run of position `q`.
fn consolidate_runs(perm: &[usize], labels: &[u64], diffs: &[i64]) -> (Vec<usize>, Vec<i64>) {
    let runs = labels.last().map_or(0, |&l| l as usize + 1);
    let (mut rows, mut sums) = (Vec::with_capacity(runs), Vec::with_capacity(runs));
    let mut q = 0;
    while q < perm.len() {
        let start = q;
        while q < perm.len() && labels[q] == labels[start] { q += 1; }
        let mut it = perm[start..q].iter().map(|&row| diffs[row]);
        let mut sum = it.next().unwrap();
        for d in it { sum = sum.wrapping_add(d); }
        if sum != 0 {
            rows.push(perm[start]);
            sums.push(sum);
        }
    }
    if sums.len() * 2 < sums.capacity() { sums.shrink_to_fit(); }
    (rows, sums)
}

fn main() {
    let (dir, n) = args();
    println!("runs: {n}; allocator: mimalloc 0.1.52");
    println!("idx\trows\truns\tkept\theap_ms\tpass_ms\truns_ms");
    let (mut total, mut rows_all) = ([Duration::ZERO; 3], 0usize);
    for e in manifest(&dir) {
        let p = load(&dir, &e);
        let (na, nb) = (p.a.len(), p.b.len());
        let tags: Vec<usize> = std::iter::repeat(0).take(na).chain(std::iter::repeat(1).take(nb)).collect();
        let offs: Vec<usize> = (0..na).chain(0..nb).collect();
        let rows = corgi::arrange::gather_lanes(&[Some(&p.a), Some(&p.b)], &tags, &offs);
        let diffs: Vec<i64> = p.da.as_i64("diffs").unwrap().iter().chain(p.db.as_i64("diffs").unwrap().iter()).copied().collect();
        let m = rows.len();
        let (perm, starts) = { let mut h = Heap::new(); let v = view(&mut h, &rows); h.sort_rows(&v, Ends::Affine(Affine::stride(m, 1))) };
        let mut labels = Vec::with_capacity(m);
        let mut run = 0u64;
        for (q, &s) in starts.iter().enumerate() { if s && q > 0 { run += 1; } labels.push(run); }
        let diffs_value = Value::i64(diffs.clone());
        let mut best = [Duration::MAX; 3];
        let mut results: Vec<(Vec<i64>, Vec<i64>)> = Vec::new();
        for _ in 0..n {
            for k in 0..2 {
                let mut h = Heap::new();
                let d = view(&mut h, &diffs_value);
                let start = Instant::now();
                let (at, sums) = if k == 0 { heap_steps(&mut h, &d, &perm, &starts) } else { one_pass(&mut h, &d, &perm, &starts) };
                best[k] = best[k].min(start.elapsed());
                results.push((h.ints(&at).into_owned(), h.ints(&sums).into_owned()));
            }
            let start = Instant::now();
            let (at, sums) = consolidate_runs(&perm, &labels, &diffs);
            best[2] = best[2].min(start.elapsed());
            results.push((at.into_iter().map(|x| x as i64).collect(), sums));
        }
        assert!(results.windows(2).all(|w| w[0] == w[1]), "pair {}: the three consolidations differ", e.idx);
        println!("{}\t{m}\t{}\t{}\t{:.3}\t{:.3}\t{:.3}", e.idx, run + 1, results[0].0.len(), ms(best[0]), ms(best[1]), ms(best[2]));
        for (t, b) in total.iter_mut().zip(best) { *t += b; }
        rows_all += m;
    }
    let ns = |d: Duration| d.as_nanos() as f64 / rows_all as f64;
    println!("captured pairs, both sides together: {rows_all} rows; heap steps {:.1} ms ({:.2} ns/row), one pass {:.1} ms ({:.2} ns/row), 1993629c's pass {:.1} ms ({:.2} ns/row)",
        ms(total[0]), ns(total[0]), ms(total[1]), ns(total[1]), ms(total[2]), ns(total[2]));
}
