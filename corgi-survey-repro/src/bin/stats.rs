//! Distinct values in the captured merges: for each pair, each leaf column of keys, values and
//! times (distinct values on each side and over both, min, max, the bits of max − min, and runs of
//! equal adjacent values in the chunk's sorted order), and distinct whole keys, whole values and
//! `(key, val)` pairs on each side and over both. Every count is exact.
//!
//! `cargo run --release --bin stats -- [data dir] > results/stats.tsv`; `python3 distinct_summary.py
//! results/stats.tsv` summarizes it. Lines are tab separated: `PAIR ...` for whole columns and
//! `LEAF ...` for leaf columns, each after a header line starting `#`.

use corgi::arrange::{gather_lanes, sort_blocks};
use corgi::Value;
use corgi_survey_repro::distinct::row_leaves;
use corgi_survey_repro::*;

/// Distinct rows of `v`, by one sort.
fn distinct(v: &Value) -> usize {
    let (_, eq) = sort_blocks(&[], v);
    if eq.is_empty() { 0 } else { 1 + eq.windows(2).filter(|w| w[0] != w[1]).count() }
}

/// Distinct rows of `a`, of `b`, and of the two together.
fn distinct3(a: &Value, b: &Value) -> [usize; 3] {
    let (na, nb) = (a.len(), b.len());
    let tags: Vec<usize> = std::iter::repeat(0).take(na).chain(std::iter::repeat(1).take(nb)).collect();
    let offs: Vec<usize> = (0..na).chain(0..nb).collect();
    [distinct(a), distinct(b), distinct(&gather_lanes(&[Some(a), Some(b)], &tags, &offs))]
}

fn main() {
    let (dir, _) = args();
    println!("#PAIR\tidx\tprogram\tlabel\tselection\trows_a\trows_b\tkeys_a\tkeys_b\tkeys_both\tvals_a\tvals_b\tvals_both\tkv_a\tkv_b\tkv_both\tkey_shape\tval_shape");
    println!("#LEAF\tidx\tprogram\tlabel\tselection\tleaf\trows_a\trows_b\tdistinct_a\tdistinct_b\tdistinct_both\tmin\tmax\tbits\truns_a\truns_b");
    for e in manifest(&dir) {
        let p = load(&dir, &e);
        let (fa, fb) = (fields(&p.a), fields(&p.b));
        let keys = distinct3(&fa[0], &fb[0]);
        let vals = distinct3(&fa[1], &fb[1]);
        let kvs = distinct3(&kv(&p.a), &kv(&p.b));
        let n = |xs: [usize; 3]| xs.map(|x| x.to_string()).join("\t");
        println!("PAIR\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{:?}\t{:?}", e.idx, e.program, e.label, e.selection, e.rows_a, e.rows_b,
            n(keys), n(vals), n(kvs), corgi::shape_of_value(&fa[0]), corgi::shape_of_value(&fa[1]));
        for (leaf, s) in row_leaves(&p.a, &p.b) {
            println!("LEAF\t{}\t{}\t{}\t{}\t{leaf}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}", e.idx, e.program, e.label, e.selection,
                s.rows_a, s.rows_b, s.distinct_a, s.distinct_b, s.distinct_both, s.min, s.max, s.bits, s.runs_a, s.runs_b);
        }
    }
}
