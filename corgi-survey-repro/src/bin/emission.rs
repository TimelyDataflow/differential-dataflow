//! Where DDIR's merge at 9018d09e spends its time after the survey, step by step, on flat.
//!
//! This follows `CorgiChunk::merge` at 9018d09e (`interactive/src/runtime/chunk.rs`) from the
//! views to the merged chunks' corgi `Value`s: the survey over whole rows, the survivor's suffix
//! (the trailing run of rows one side holds, withheld), the sums of the matched diffs and their
//! test against zero, the `Spans` of the output cut at `TARGET` rows, `gather_spans` for the
//! rows and for the diffs, and the readout by `bridge::to_corgi`, as `CorgiChunk::read` does; then
//! the suffix's copy and readout, and dropping the heap. Each step's time is the least of `runs`.
//!
//! The output is checked against an independent merge (design 1's plan on the reference engine,
//! `plan::reference_plan`), and the program panics on a mismatch.
//!
//! `cargo run --release --bin emission -- [data dir] [runs]` runs every captured pair, then one
//! synthetic pair with long runs built from captured pair 2370 (see `long_runs`).
//!
//! Built with mimalloc 0.1.52 as its allocator, as DDIR's server is.
//!
//! With the feature `moving_readout`, which needs corgi's `bridge::into_corgi` to be public (a
//! patched copy of corgi, not this crate's dependency), it also times the readout of every piece
//! by `to_corgi` (a copy) against `into_corgi` (which moves the columns the heap wrote).

#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

use std::time::{Duration, Instant};

use corgi::flat::bridge::{to_corgi, view};
use corgi::flat::heap::{Heap, Lens, V};
use corgi::flat::kernels::order::Run;
use corgi::flat::kernels::wise::{Bin, Num, Pred};
use corgi::Value;
use corgi_survey_repro::plan::{reference_plan, Plan};
use corgi_survey_repro::*;

/// The chunk size DDIR's merge emits.
const TARGET: usize = 1 << 20;

/// Copied from 9018d09e's `chunk.rs`: runs of rows to copy from several sources, cut into pieces
/// of at most `TARGET` rows.
#[derive(Default)]
struct Spans {
    tags: Vec<usize>,
    starts: Vec<usize>,
    diff_tags: Vec<usize>,
    diff_starts: Vec<usize>,
    lens: Vec<usize>,
    rows: usize,
    cuts: Vec<usize>,
}

impl Spans {
    fn push(&mut self, tag: usize, start: usize, diff_tag: usize, diff_start: usize, len: usize) {
        let (mut start, mut diff_start, mut len) = (start, diff_start, len);
        while len > 0 {
            let take = len.min(TARGET - self.rows % TARGET);
            self.tags.push(tag);
            self.starts.push(start);
            self.diff_tags.push(diff_tag);
            self.diff_starts.push(diff_start);
            self.lens.push(take);
            self.rows += take;
            if self.rows % TARGET == 0 { self.cuts.push(self.lens.len()); }
            start += take;
            diff_start += take;
            len -= take;
        }
    }

    fn pieces(&self) -> Vec<std::ops::Range<usize>> {
        let mut pieces = Vec::new();
        let mut from = 0;
        for &cut in self.cuts.iter().chain(std::iter::once(&self.lens.len())) {
            if cut > from { pieces.push(from..cut); }
            from = cut;
        }
        pieces
    }
}

const STEPS: [&str; 11] = ["view", "survey", "suffix_find", "sums", "spans", "gather_rows", "gather_diffs", "readout", "suffix_copy", "suffix_readout", "drop_heap"];
type Steps = [Duration; 11];

/// One output chunk: its rows' fields (keys, values, times), as `CorgiChunk::from_rows` splits
/// them, and its diffs.
struct Chunk { fields: Vec<Value>, diffs: Value }

/// A merge's output: the chunks it emits, the suffix it pushes back (its side and first row),
/// and what it worked on.
struct Output { chunks: Vec<Chunk>, suffix: Option<(u8, usize, Chunk)>, runs: usize, spans: usize }

/// `CorgiChunk::read`: rows and diffs read out by `to_corgi`, the rows split into their fields.
fn read(h: &mut Heap, rows: V, diffs: V) -> Chunk {
    let r = to_corgi(h, &rows);
    h.release(rows);
    let d = to_corgi(h, &diffs);
    h.release(diffs);
    Chunk { fields: r.into_prod("rows").unwrap(), diffs: d }
}

/// The survivor's suffix: where each side's withheld rows start, and the runs before them.
fn suffix(runs: &[Run], n1: usize, n2: usize) -> (usize, usize, usize) {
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
    (s1, s2, body)
}

/// The rows both sides hold, their summed diffs in `h`, and which sums are not zero.
fn sums(h: &mut Heap, runs: &[Run], d1: &V, d2: &V) -> (V, Vec<u8>) {
    let (pa, pb): (Vec<usize>, Vec<usize>) = runs.iter().filter_map(|run| match *run {
        Run::Both(a_lo, a_hi, b_lo, b_hi) => {
            assert!(a_hi == a_lo + 1 && b_hi == b_lo + 1, "merged chunks that are not consolidated");
            Some((a_lo, b_lo))
        }
        _ => None,
    }).unzip();
    let da = h.gather_rows(d1, &pa);
    let db = h.gather_rows(d2, &pb);
    let sums = h.bin(da, db, Bin::Add);
    let shared = h.share(&sums);
    let nonzero = h.cmp_k(shared, Pred::Ne, Num::I(0));
    let nonzero = h.mask(&nonzero).into_owned();
    (sums, nonzero)
}

fn spans(runs: &[Run], nonzero: &[u8]) -> Spans {
    let mut spans = Spans::default();
    let mut pair = 0;
    for run in runs {
        match *run {
            Run::A(lo, hi) => spans.push(0, lo, 0, lo, hi - lo),
            Run::B(lo, hi) => spans.push(1, lo, 1, lo, hi - lo),
            Run::Both(a_lo, ..) => {
                if nonzero[pair] != 0 { spans.push(0, a_lo, 2, pair, 1); }
                pair += 1;
            }
        }
    }
    spans
}

/// One merge of `p`, as 9018d09e's `CorgiChunk::merge`, timing each step.
fn emission(p: &Pair) -> (Steps, Output) {
    let mut t: Steps = [Duration::ZERO; 11];
    let mut clock = Instant::now();
    let mut lap = |t: &mut Steps, i: usize| { t[i] += clock.elapsed(); clock = Instant::now(); };
    let (n1, n2) = (p.a.len(), p.b.len());
    let mut h = Heap::new();
    let (r1, d1) = (view(&mut h, &p.a), view(&mut h, &p.da));
    let (r2, d2) = (view(&mut h, &p.b), view(&mut h, &p.db));
    lap(&mut t, 0);
    let all = h.survey(&r1, &r2);
    lap(&mut t, 1);
    let (s1, s2, body) = suffix(&all, n1, n2);
    let runs = &all[..body];
    lap(&mut t, 2);
    let (sums, nonzero) = sums(&mut h, runs, &d1, &d2);
    lap(&mut t, 3);
    let spans = spans(runs, &nonzero);
    lap(&mut t, 4);
    let mut chunks = Vec::new();
    for piece in spans.pieces() {
        let lens = Lens::Each(&spans.lens[piece.clone()]);
        let r = h.gather_spans(&[&r1, &r2], &spans.tags[piece.clone()], &spans.starts[piece.clone()], lens);
        lap(&mut t, 5);
        let d = h.gather_spans(&[&d1, &d2, &sums], &spans.diff_tags[piece.clone()], &spans.diff_starts[piece], lens);
        lap(&mut t, 6);
        chunks.push(read(&mut h, r, d));
        lap(&mut t, 7);
    }
    let mut withheld = None;
    for (side, s, n, r, d) in [(0u8, s1, n1, &r1, &d1), (1, s2, n2, &r2, &d2)] {
        if s < n {
            let (rr, dd) = (h.gather_spans(&[r], &[0], &[s], Lens::All(n - s)), h.gather_spans(&[d], &[0], &[s], Lens::All(n - s)));
            lap(&mut t, 8);
            withheld = Some((side, s, read(&mut h, rr, dd)));
            lap(&mut t, 9);
        }
    }
    drop(h);
    lap(&mut t, 10);
    (t, Output { chunks, suffix: withheld, runs: runs.len(), spans: spans.lens.len() })
}

/// The bytes of a chunk's columns, as corgi's byte encoding counts them.
fn bytes(c: &Chunk) -> (usize, usize) {
    (corgi::bytes::length_in_bytes(&Value::Prod(c.fields.clone())), corgi::bytes::length_in_bytes(&c.diffs))
}

/// Check `out` against design 1's plan on the reference engine: the same rows, in order, with
/// the same diffs. Panics on a mismatch.
fn check(name: &str, p: &Pair, out: &Output, plan: &Plan) {
    let mut chunks: Vec<&Chunk> = out.chunks.iter().collect();
    if let Some((side, s, c)) = &out.suffix {
        // The withheld rows come after every emitted row, in order; the plan holds them last.
        let n = c.diffs.len();
        let tail = &plan[plan.len() - n..];
        assert!(tail.iter().enumerate().all(|(i, &(sd, row, _))| sd == *side && row as usize == s + i), "{name}: the suffix is not the plan's tail");
        chunks.push(c);
    }
    let total: usize = chunks.iter().map(|c| c.diffs.len()).sum();
    assert_eq!(total, plan.len(), "{name}: {total} rows emitted and withheld, {} in the plan", plan.len());
    let mut k = 0;
    for c in chunks {
        let rows = Value::Prod(c.fields.clone());
        let diffs = c.diffs.as_i64("diffs").unwrap();
        let entries = &plan[k..k + diffs.len()];
        for (side, src) in [(0u8, &p.a), (1, &p.b)] {
            let (at, from): (Vec<usize>, Vec<usize>) = entries.iter().enumerate().filter(|e| e.1 .0 == side).map(|(i, e)| (i, e.1 as usize)).unzip();
            let signs = corgi::arrange::compare_idx(&rows, src, &at, &from);
            if let Some(i) = signs.iter().position(|&s| s != 0) {
                panic!("{name}: output row {} differs from side {side} row {}", k + at[i], from[i]);
            }
        }
        for (i, (&d, e)) in diffs.iter().zip(entries).enumerate() {
            assert_eq!(d, e.2, "{name}: output row {} has diff {d}, the plan {}", k + i, e.2);
        }
        k += diffs.len();
    }
}

/// A pair whose runs are long, built from a captured pair whose two sides hold the same
/// `(key, val)`s, one row each, in the same order (as most large captured pairs do). Rows are cut
/// into blocks of `block` rows by position. The first side keeps its rows in even blocks. The
/// second side keeps its own rows in odd blocks, and also holds the first side's row at the start
/// of each even block, with the negated diff in every other even block (the rows cancel) and the
/// same diff in the others (they sum). So the survey reports runs of `block - 1` rows of the
/// first side, `block` rows of the second, and one row both hold, in turn.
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

#[cfg(feature = "moving_readout")]
/// Every piece of one merge read out, by `to_corgi` and dropping the heap, against
/// `into_corgi`; each the least of `n`, and the two results checked equal.
fn readout_compare(p: &Pair, n: usize) -> (Duration, Duration) {
    fn pieces<'a>(h: &mut Heap<'a>, p: &'a Pair) -> V {
        let (r1, d1) = (view(h, &p.a), view(h, &p.da));
        let (r2, d2) = (view(h, &p.b), view(h, &p.db));
        let all = h.survey(&r1, &r2);
        let (_, _, body) = suffix(&all, p.a.len(), p.b.len());
        let (sums, nonzero) = sums(h, &all[..body], &d1, &d2);
        let spans = spans(&all[..body], &nonzero);
        let mut out = Vec::new();
        for piece in spans.pieces() {
            let lens = Lens::Each(&spans.lens[piece.clone()]);
            let r = h.gather_spans(&[&r1, &r2], &spans.tags[piece.clone()], &spans.starts[piece.clone()], lens);
            let d = h.gather_spans(&[&d1, &d2, &sums], &spans.diff_tags[piece.clone()], &spans.diff_starts[piece], lens);
            out.push(h.prod([r, d]));
        }
        if out.is_empty() { return h.unit(0); }
        h.prod(out)
    }
    let (mut copy, mut moving) = (Duration::MAX, Duration::MAX);
    for _ in 0..n {
        let mut h = Heap::new();
        let v = pieces(&mut h, p);
        let start = Instant::now();
        let a = to_corgi(&mut h, &v);
        drop(h);
        copy = copy.min(start.elapsed());
        let mut h = Heap::new();
        let v = pieces(&mut h, p);
        let start = Instant::now();
        let b = corgi::flat::bridge::into_corgi(h, &p.a, v);
        moving = moving.min(start.elapsed());
        assert!(a == b, "the two readouts differ");
    }
    (copy, moving)
}

/// Run one pair: the least of `n` for each step, the check, and the work measures.
fn run(name: &str, p: &Pair, n: usize, plan: &Plan) -> (Steps, [usize; 8]) {
    let mut best: Steps = [Duration::MAX; 11];
    let mut last = None;
    for _ in 0..n {
        let (t, out) = emission(p);
        for (b, x) in best.iter_mut().zip(t) { *b = (*b).min(x); }
        last = Some(out);
    }
    let out = last.unwrap();
    check(name, p, &out, plan);
    let (mut rb, mut db) = (0, 0);
    for c in &out.chunks { let (r, d) = bytes(c); rb += r; db += d; }
    let (sr, sd) = out.suffix.as_ref().map_or((0, 0), |s| bytes(&s.2));
    let rows: usize = out.chunks.iter().map(|c| c.diffs.len()).sum();
    let srows = out.suffix.as_ref().map_or(0, |s| s.2.diffs.len());
    (best, [out.runs, out.spans, out.chunks.len(), rows, srows, rb, db, sr + sd])
}

fn main() {
    let (dir, n) = args();
    let entries = manifest(&dir);
    println!("runs per step: {n}; allocator: mimalloc 0.1.52; pairs: {}", entries.len());
    println!("name\trows_a\trows_b\tsurvey_runs\tspans\tpieces\tout_rows\tsuffix_rows\tbytes_rows_out\tbytes_diffs_out\tbytes_suffix\t{}", STEPS.map(|s| format!("{s}_ms")).join("\t"));
    let mut total = ([Duration::ZERO; 11], [0usize; 8]);
    let show = |name: &str, p: &Pair, t: &Steps, w: &[usize; 8]| {
        println!("{name}\t{}\t{}\t{}\t{}", p.a.len(), p.b.len(), w.map(|x| x.to_string()).join("\t"), t.map(|d| format!("{:.3}", ms(d))).join("\t"));
    };
    let mut long = None;
    for e in &entries {
        let p = load(&dir, e);
        let (da, db) = (p.da.as_i64("diffs").unwrap().into_owned(), p.db.as_i64("diffs").unwrap().into_owned());
        let plan = reference_plan(&p, &da, &db);
        let (t, w) = run(&format!("pair {}", e.idx), &p, n, &plan);
        show(&format!("{}", e.idx), &p, &t, &w);
        for (a, b) in total.0.iter_mut().zip(t) { *a += b; }
        for (a, b) in total.1.iter_mut().zip(w) { *a += b; }
        if e.idx == 2370 { long = Some(long_runs(&p, 4096)); }
    }
    let summary = |label: &str, t: &Steps, w: &[usize; 8]| {
        println!("{label}: survey runs {}, spans {}, pieces {}, output rows {}, withheld rows {}; bytes gathered and read out: rows {}, diffs {}, suffix {}", w[0], w[1], w[2], w[3], w[4], w[5], w[6], w[7]);
        let after: Duration = t[2..].iter().sum();
        println!("  view {:.1} ms, survey {:.1} ms, after the survey {:.1} ms", ms(t[0]), ms(t[1]), ms(after));
        for (i, s) in STEPS.iter().enumerate().skip(2) {
            println!("  {s:15} {:9.1} ms  {:7.2} ns per survey run  {:6.2} ns per output row", ms(t[i]), t[i].as_nanos() as f64 / w[0].max(1) as f64, t[i].as_nanos() as f64 / (w[3] + w[4]).max(1) as f64);
        }
    };
    summary("captured pairs, totals", &total.0, &total.1);
    if let Some(p) = long {
        let (da, db) = (p.da.as_i64("diffs").unwrap().into_owned(), p.db.as_i64("diffs").unwrap().into_owned());
        let plan = reference_plan(&p, &da, &db);
        let (t, w) = run("long runs", &p, n, &plan);
        show("long", &p, &t, &w);
        summary("long runs (from pair 2370, blocks of 4096)", &t, &w);
        #[cfg(feature = "moving_readout")]
        {
            let (c, m) = readout_compare(&p, n);
            println!("long runs: readout of every piece, to_corgi and drop {:.2} ms, into_corgi {:.2} ms", ms(c), ms(m));
        }
    }
    #[cfg(feature = "moving_readout")]
    {
        let (mut c, mut m) = (Duration::ZERO, Duration::ZERO);
        for e in &entries {
            let p = load(&dir, e);
            let (x, y) = readout_compare(&p, n);
            c += x;
            m += y;
        }
        println!("captured pairs: readout of every piece, to_corgi and drop {:.1} ms, into_corgi {:.1} ms", ms(c), ms(m));
    }
}
