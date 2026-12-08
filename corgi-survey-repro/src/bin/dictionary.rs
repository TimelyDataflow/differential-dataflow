//! A prototype of dictionary-coded chunks for merge, on corgi 915dfcc3, outside DDIR.
//!
//! Encode: each side's key, value and time columns become a dictionary (the sorted distinct
//! values of that column on that side, a corgi `Value`) and a `u32` ID per row, assigned in the
//! dictionary's order so that ID order is value order. Keys sort in the chunk's own order,
//! `(hash, key)`. Encoding is timed apart from the merge, as a stored chunk would already be
//! encoded.
//!
//! Merge, timed by step: (a) merge each column's two dictionaries, by a flat `Heap::survey` over
//! the distinct values; (b) remap both sides' IDs into the merged dictionaries; pack each row's
//! `(key_id, val_id, time_id)` into one `u64` when the merged dictionaries' ID bits fit in 64, or
//! else keep three `u32`s; (c) merge the two sorted sequences of triples, summing the diffs of equal
//! triples and dropping zeros, cut into pieces of at most `TARGET` rows; and emit the pieces in
//! dictionary form, sharing the merged dictionaries (not pruned), with the withheld suffix (the
//! rows after the other side ran out) left in its side's own encoding, as 9018d09e's merge pushes
//! it back unmerged.
//!
//! Every output, pieces and suffix, is decoded and checked against `plan::reference_plan`, row by
//! row and diff by diff; the check also runs the unpacked path on every input.
//!
//! `cargo run --release --bin dictionary -- [data dir] [runs]`: every captured pair, the long-run
//! shape built from pair 2370 (`long_runs`, copied from `emission.rs`) and the deep-history shape
//! (`deep`, copied from the rank-merge prototype). Each step's time is the least of `runs`.
//!
//! Built with mimalloc 0.1.52 as its allocator.

#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

use std::rc::Rc;
use std::time::{Duration, Instant};

use corgi::flat::bridge::{to_corgi, view};
use corgi::flat::col::Affine;
use corgi::flat::heap::{Ends, Heap, Lens};
use corgi::flat::kernels::order::Run;
use corgi::Value;
use corgi_survey_repro::plan::{reference_plan, Plan};
use corgi_survey_repro::*;

/// The chunk size DDIR's merge emits.
const TARGET: usize = 1 << 20;

/// One column of one side, dictionary coded.
struct Coded { dict: Value, ids: Vec<u32> }

/// A column whose equal values are adjacent (a chunk's keys): its distinct values are its runs.
fn encode_runs(col: &Value) -> Coded {
    let n = col.len();
    let mut h = Heap::new();
    let v = view(&mut h, col);
    let ends = h.group_bounds(&v);
    let mut ids = vec![0u32; n];
    let mut starts = Vec::with_capacity(ends.len());
    let mut s = 0;
    for (g, &e) in ends.iter().enumerate() {
        ids[s..e].fill(g as u32);
        starts.push(s);
        s = e;
    }
    let d = h.gather_rows(&v, &starts);
    Coded { dict: to_corgi(&mut h, &d), ids }
}

/// Any column: one sort gives its distinct values in order, and each row's rank among them.
fn encode_sort(col: &Value) -> Coded {
    let n = col.len();
    let mut h = Heap::new();
    let v = view(&mut h, col);
    let (perm, starts) = h.sort_rows(&v, Ends::Affine(Affine::stride(n, 1)));
    let mut ids = vec![0u32; n];
    let mut firsts = Vec::new();
    for (q, &p) in perm.iter().enumerate() {
        if starts[q] { firsts.push(p); }
        ids[p] = (firsts.len() - 1) as u32;
    }
    let d = h.gather_rows(&v, &firsts);
    Coded { dict: to_corgi(&mut h, &d), ids }
}

/// A side of a merge, dictionary coded: key, value and time columns, and the diffs.
struct Side { cols: [Coded; 3], diffs: Vec<i64> }

const STEPS: [&str; 10] = ["encode_key", "encode_val", "encode_time", "dict_key", "dict_val", "dict_time", "remap", "pack", "merge", "emit"];
type Steps = [Duration; 10];

fn encode(rows: &Value, diffs: &Value, t: &mut Steps) -> Side {
    let f = fields(rows);
    let start = Instant::now();
    let k = encode_runs(&f[0]);
    t[0] += start.elapsed();
    let start = Instant::now();
    let v = encode_sort(&f[1]);
    t[1] += start.elapsed();
    let start = Instant::now();
    let tm = encode_sort(&f[2]);
    t[2] += start.elapsed();
    Side { cols: [k, v, tm], diffs: diffs.as_i64("diffs").unwrap().into_owned() }
}

/// Merge two sorted dictionaries of distinct values: the merged dictionary, and where each side's
/// entries landed in it. Work follows the distinct values, not the rows.
fn merge_dicts(a: &Value, b: &Value) -> (Value, Vec<u32>, Vec<u32>) {
    let mut h = Heap::new();
    let (va, vb) = (view(&mut h, a), view(&mut h, b));
    let runs = h.survey(&va, &vb);
    let (mut ra, mut rb) = (vec![0u32; a.len()], vec![0u32; b.len()]);
    let (mut tags, mut starts, mut lens) = (Vec::new(), Vec::new(), Vec::new());
    let mut next = 0u32;
    for run in runs {
        match run {
            Run::A(lo, hi) => { for x in &mut ra[lo..hi] { *x = next; next += 1; } tags.push(0); starts.push(lo); lens.push(hi - lo); }
            Run::B(lo, hi) => { for x in &mut rb[lo..hi] { *x = next; next += 1; } tags.push(1); starts.push(lo); lens.push(hi - lo); }
            Run::Both(alo, ahi, blo, bhi) => {
                assert!(ahi == alo + 1 && bhi == blo + 1, "a dictionary holds a value twice");
                ra[alo] = next;
                rb[blo] = next;
                next += 1;
                tags.push(0); starts.push(alo); lens.push(1);
            }
        }
    }
    let merged = h.gather_spans(&[&va, &vb], &tags, &starts, Lens::Each(&lens));
    (to_corgi(&mut h, &merged), ra, rb)
}

fn bits(n: usize) -> u32 { if n <= 1 { 0 } else { 64 - ((n - 1) as u64).leading_zeros() } }

/// The IDs of an output piece: packed into one word a row, or a column each.
enum Ids { Packed { words: Vec<u64>, bits: [u32; 3] }, Columns([Vec<u32>; 3]) }

/// A chunk in dictionary form: shared dictionaries, IDs and diffs.
struct DictChunk { dicts: Rc<[Value; 3]>, ids: Ids, diffs: Vec<i64> }

/// The output of a merge: its pieces, and the withheld suffix with its side and first row.
struct Merged { pieces: Vec<DictChunk>, suffix: Option<(u8, usize, DictChunk)>, packed: bool }

/// Merge two sorted sequences of triples, summing equal ones and dropping zeros, in pieces of at
/// most `TARGET`; stop when either side runs out, and say where the other side's rest begins.
fn merge_triples<K: Copy + Ord>(a: &[K], b: &[K], da: &[i64], db: &[i64]) -> (Vec<(Vec<K>, Vec<i64>)>, Option<(u8, usize)>) {
    let (n, m) = (a.len(), b.len());
    let mut pieces = Vec::new();
    let cap = |left: usize| left.min(TARGET);
    let (mut ks, mut ds) = (Vec::with_capacity(cap(n + m)), Vec::with_capacity(cap(n + m)));
    let (mut i, mut j) = (0, 0);
    while i < n && j < m {
        let (x, y) = (a[i], b[j]);
        if x < y { ks.push(x); ds.push(da[i]); i += 1; }
        else if y < x { ks.push(y); ds.push(db[j]); j += 1; }
        else {
            let s = da[i].wrapping_add(db[j]);
            if s != 0 { ks.push(x); ds.push(s); }
            i += 1;
            j += 1;
        }
        if ks.len() == TARGET {
            pieces.push((std::mem::take(&mut ks), std::mem::take(&mut ds)));
            let left = (n - i) + (m - j);
            ks = Vec::with_capacity(cap(left));
            ds = Vec::with_capacity(cap(left));
        }
    }
    if !ks.is_empty() { pieces.push((ks, ds)); }
    let suffix = if i < n { Some((0, i)) } else if j < m { Some((1, j)) } else { None };
    (pieces, suffix)
}

fn merge(sa: &Side, sb: &Side, force_unpacked: bool, t: &mut Steps) -> Merged {
    // (a) The dictionaries.
    let mut merged: Vec<Value> = Vec::with_capacity(3);
    let mut remaps = Vec::with_capacity(3);
    for c in 0..3 {
        let start = Instant::now();
        let (d, ra, rb) = merge_dicts(&sa.cols[c].dict, &sb.cols[c].dict);
        merged.push(d);
        remaps.push((ra, rb));
        t[3 + c] += start.elapsed();
    }
    // (b) The IDs, into the merged dictionaries.
    let start = Instant::now();
    let remap = |ids: &[u32], to: &[u32]| -> Vec<u32> { ids.iter().map(|&x| to[x as usize]).collect() };
    let a: Vec<Vec<u32>> = (0..3).map(|c| remap(&sa.cols[c].ids, &remaps[c].0)).collect();
    let b: Vec<Vec<u32>> = (0..3).map(|c| remap(&sb.cols[c].ids, &remaps[c].1)).collect();
    t[6] += start.elapsed();
    let dicts = Rc::new([merged[0].clone(), merged[1].clone(), merged[2].clone()]);
    let w = [bits(merged[0].len()), bits(merged[1].len()), bits(merged[2].len())];
    let packed = !force_unpacked && w.iter().sum::<u32>() <= 64;
    let (pieces, suffix) = if packed {
        let start = Instant::now();
        let pack = |c: &[Vec<u32>]| -> Vec<u64> {
            c[0].iter().zip(&c[1]).zip(&c[2]).map(|((&k, &v), &tm)| ((k as u64) << (w[1] + w[2])) | ((v as u64) << w[2]) | tm as u64).collect()
        };
        let (pa, pb) = (pack(&a), pack(&b));
        t[7] += start.elapsed();
        // (c) The rows.
        let start = Instant::now();
        let (pieces, suffix) = merge_triples(&pa, &pb, &sa.diffs, &sb.diffs);
        t[8] += start.elapsed();
        let start = Instant::now();
        let pieces = pieces.into_iter().map(|(words, diffs)| DictChunk { dicts: Rc::clone(&dicts), ids: Ids::Packed { words, bits: w }, diffs }).collect::<Vec<_>>();
        t[9] += start.elapsed();
        (pieces, suffix)
    } else {
        let start = Instant::now();
        let triple = |c: &[Vec<u32>]| -> Vec<(u32, u32, u32)> { c[0].iter().zip(&c[1]).zip(&c[2]).map(|((&k, &v), &tm)| (k, v, tm)).collect() };
        let (ta, tb) = (triple(&a), triple(&b));
        t[7] += start.elapsed();
        let start = Instant::now();
        let (pieces, suffix) = merge_triples(&ta, &tb, &sa.diffs, &sb.diffs);
        t[8] += start.elapsed();
        let start = Instant::now();
        let pieces = pieces.into_iter().map(|(rows, diffs)| {
            let cols = [rows.iter().map(|r| r.0).collect(), rows.iter().map(|r| r.1).collect(), rows.iter().map(|r| r.2).collect()];
            DictChunk { dicts: Rc::clone(&dicts), ids: Ids::Columns(cols), diffs }
        }).collect::<Vec<_>>();
        t[9] += start.elapsed();
        (pieces, suffix)
    };
    // The withheld suffix, in its side's own encoding.
    let start = Instant::now();
    let suffix = suffix.map(|(side, s)| {
        let src = if side == 0 { sa } else { sb };
        let dicts = Rc::new([src.cols[0].dict.clone(), src.cols[1].dict.clone(), src.cols[2].dict.clone()]);
        let ids = Ids::Columns([src.cols[0].ids[s..].to_vec(), src.cols[1].ids[s..].to_vec(), src.cols[2].ids[s..].to_vec()]);
        (side, s, DictChunk { dicts, ids, diffs: src.diffs[s..].to_vec() })
    });
    t[9] += start.elapsed();
    Merged { pieces, suffix, packed }
}

/// A chunk's IDs as three columns.
fn columns(ids: &Ids) -> [Vec<u32>; 3] {
    match ids {
        Ids::Columns(c) => c.clone(),
        Ids::Packed { words, bits: w } => {
            let mask = |b: u32| if b == 0 { 0 } else { u64::MAX >> (64 - b) };
            [words.iter().map(|&x| (x >> (w[1] + w[2])) as u32).collect(),
             words.iter().map(|&x| ((x >> w[2]) & mask(w[1])) as u32).collect(),
             words.iter().map(|&x| (x & mask(w[2])) as u32).collect()]
        }
    }
}

/// Decode `out` and compare it with the reference plan, row by row and diff by diff.
fn check(name: &str, p: &Pair, out: &Merged, plan: &Plan) {
    let mut chunks: Vec<&DictChunk> = out.pieces.iter().collect();
    if let Some((side, s, c)) = &out.suffix {
        let tail = &plan[plan.len() - c.diffs.len()..];
        assert!(tail.iter().enumerate().all(|(i, &(sd, row, _))| sd == *side && row as usize == s + i), "{name}: the suffix is not the plan's tail");
        chunks.push(c);
    }
    let total: usize = chunks.iter().map(|c| c.diffs.len()).sum();
    assert_eq!(total, plan.len(), "{name}: {total} rows out, {} in the plan", plan.len());
    let (fa, fb) = (fields(&p.a), fields(&p.b));
    let mut k = 0;
    for c in chunks {
        let ids = columns(&c.ids);
        let entries = &plan[k..k + c.diffs.len()];
        for (side, f) in [(0u8, fa), (1, fb)] {
            let (at, rows): (Vec<usize>, Vec<usize>) = entries.iter().enumerate().filter(|e| e.1 .0 == side).map(|(i, e)| (i, e.1 as usize)).unzip();
            for col in 0..3 {
                let id: Vec<usize> = at.iter().map(|&i| ids[col][i] as usize).collect();
                let signs = corgi::arrange::compare_idx(&c.dicts[col], &f[col], &id, &rows);
                if let Some(i) = signs.iter().position(|&s| s != 0) {
                    panic!("{name}: output row {} column {col} differs from side {side} row {}", k + at[i], rows[i]);
                }
            }
        }
        for (i, (&d, e)) in c.diffs.iter().zip(entries).enumerate() {
            assert_eq!(d, e.2, "{name}: output row {} has diff {d}, the plan {}", k + i, e.2);
        }
        k += c.diffs.len();
    }
}

/// Copied from `src/bin/emission.rs` (`long_runs`): a pair whose runs are long, built from a
/// captured pair whose sides hold the same `(key, val)`s in order.
fn long_runs(p: &Pair, block: usize) -> Pair {
    let n = p.a.len();
    let runs = from_reference(&corgi::arrange::survey_groups(&kv(&p.a), &kv(&p.b)));
    assert!(runs.len() == n && runs.iter().enumerate().all(|(i, r)| *r == (2, i, i + 1, i, i + 1)), "sides do not hold the same (key, val)s in order");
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

/// Copied from `~/Projects/corgi-survey-investigation/survey-probe/rank-merge/src/main.rs`
/// (`deep`): 2,048 shared `(key, val)`s, four per key; half have 1,024 times a side and half one;
/// the left's times are even, the right's match every eighth and are one greater otherwise.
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

/// One shape: check (packed where it fits, and unpacked), then time `n` runs and keep each
/// step's least. Prints one line; returns the steps and the work measures.
fn run(name: &str, p: &Pair, n: usize) -> (Steps, [usize; 9]) {
    let (da, db) = (p.da.as_i64("diffs").unwrap().into_owned(), p.db.as_i64("diffs").unwrap().into_owned());
    let plan = reference_plan(p, &da, &db);
    let mut scratch: Steps = [Duration::ZERO; 10];
    let (sa, sb) = (encode(&p.a, &p.da, &mut scratch), encode(&p.b, &p.db, &mut scratch));
    let out = merge(&sa, &sb, false, &mut scratch);
    check(name, p, &out, &plan);
    check(&format!("{name} unpacked"), p, &merge(&sa, &sb, true, &mut scratch), &plan);
    let distinct = [0, 1, 2].map(|c| sa.cols[c].dict.len() + sb.cols[c].dict.len());
    let merged = [0, 1, 2].map(|c| out.pieces.first().map_or(0, |x| x.dicts[c].len()));
    let packed = out.packed as usize;
    let mut best: Steps = [Duration::MAX; 10];
    let mut total = Duration::MAX;
    for _ in 0..n {
        let mut t: Steps = [Duration::ZERO; 10];
        let (sa, sb) = (encode(&p.a, &p.da, &mut t), encode(&p.b, &p.db, &mut t));
        let start = Instant::now();
        let out = merge(&sa, &sb, false, &mut t);
        total = total.min(start.elapsed());
        drop(out);
        for (b, x) in best.iter_mut().zip(t) { *b = (*b).min(x); }
    }
    let rows = p.a.len() + p.b.len();
    let w = [rows, distinct[0], distinct[1], distinct[2], merged[0], merged[1], merged[2], packed, total.as_nanos() as usize];
    println!("{name}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{:.3}\t{}", p.a.len(), p.b.len(), distinct[0], distinct[1], distinct[2], merged[0], merged[1], merged[2],
        bits(merged[0]) + bits(merged[1]) + bits(merged[2]), packed, out.pieces.len(), ms(total), best.map(|d| format!("{:.3}", ms(d))).join("\t"));
    (best, w)
}

fn summary(label: &str, t: &Steps, w: &[usize; 9], pairs: usize) {
    let rows = w[0] as f64;
    println!("{label}: {pairs} pairs, {} input rows; distinct values over both sides' dictionaries: key {}, val {}, time {}; packed {} pairs",
        w[0], w[1], w[2], w[3], w[7]);
    let ns = |d: Duration| d.as_nanos() as f64;
    let enc: Duration = t[..3].iter().sum();
    let merge: Duration = t[3..].iter().sum();
    println!("  encode {:.1} ms ({:.2} ns/row); merge, least total {:.1} ms ({:.2} ns/row), sum of least steps {:.1} ms ({:.2} ns/row)",
        ms(enc), ns(enc) / rows, w[8] as f64 / 1e6, w[8] as f64 / rows, ms(merge), ns(merge) / rows);
    for (i, s) in STEPS.iter().enumerate() {
        let per_distinct = match i { 0 | 3 => w[1], 1 | 4 => w[2], 2 | 5 => w[3], _ => w[1] + w[2] + w[3] } as f64;
        println!("  {s:12} {:9.2} ms  {:7.2} ns/input row  {:9.2} ns/distinct value", ms(t[i]), ns(t[i]) / rows, ns(t[i]) / per_distinct.max(1.0));
    }
}

fn main() {
    let (dir, n) = args();
    println!("runs per step: {n}; allocator: mimalloc 0.1.52");
    println!("name\trows_a\trows_b\tdistinct_key\tdistinct_val\tdistinct_time\tmerged_key\tmerged_val\tmerged_time\tid_bits\tpacked\tpieces\tmerge_total_ms\t{}", STEPS.map(|s| format!("{s}_ms")).join("\t"));
    let (mut tt, mut tw, mut pairs) = ([Duration::ZERO; 10], [0usize; 9], 0);
    let mut packed_rows = 0;
    let mut long = None;
    for e in manifest(&dir) {
        let p = load(&dir, &e);
        let (t, w) = run(&e.idx.to_string(), &p, n);
        for (a, b) in tt.iter_mut().zip(t) { *a += b; }
        for (a, b) in tw.iter_mut().zip(w) { *a += b; }
        if w[7] == 1 { packed_rows += w[0]; }
        pairs += 1;
        if e.idx == 2370 { long = Some(long_runs(&p, 4096)); }
    }
    summary("captured", &tt, &tw, pairs);
    println!("  rows in packed pairs: {packed_rows} of {}", tw[0]);
    if let Some(p) = long {
        let (t, w) = run("long", &p, n);
        summary("long runs", &t, &w, 1);
    }
    let (t, w) = run("deep", &deep(), n);
    summary("deep history", &t, &w, 1);
}
