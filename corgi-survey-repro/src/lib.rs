//! Loading the captured merge-survey pairs, and the helpers both benches share.
//!
//! Each pair is two sides of one merge in DDIR at 9018d09e, captured on LDBC SF1: for side `a`
//! and side `b`, the whole rows `Prod([keys, vals, Prod(time lanes)])` and the diffs, each a corgi
//! `Value` in corgi's byte encoding (`corgi::bytes`). Each side is sorted by whole rows and
//! consolidated, as a DDIR chunk is.

pub mod distinct;
pub mod merge_items;
pub mod merge_positions;
pub mod merge_positions_blocks;
pub mod merge_positions_steps;
pub mod plan;

use std::path::Path;
use std::time::{Duration, Instant};

use corgi::arrange::GroupRun;
use corgi::flat::kernels::order::Run;
use corgi::Value;

/// One line of `data/manifest.tsv`.
#[derive(Clone, Debug)]
pub struct Entry {
    pub idx: u64,
    pub selection: String,
    pub label: String,
    pub operator: String,
    pub program: String,
    pub rows_a: usize,
    pub rows_b: usize,
    pub ldbc_view_ns: u64,
    pub ldbc_survey_ns: u64,
}

/// The manifest's entries, in capture order.
pub fn manifest(dir: &Path) -> Vec<Entry> {
    let text = std::fs::read_to_string(dir.join("manifest.tsv")).expect("data/manifest.tsv");
    text.lines().skip(1).map(|line| {
        let f: Vec<&str> = line.split('\t').collect();
        Entry {
            idx: f[0].parse().unwrap(), selection: f[1].into(), label: f[2].into(), operator: f[3].into(),
            program: f[4].into(), rows_a: f[5].parse().unwrap(), rows_b: f[6].parse().unwrap(),
            ldbc_view_ns: f[7].parse().unwrap(), ldbc_survey_ns: f[8].parse().unwrap(),
        }
    }).collect()
}

/// A captured pair: each side's whole rows and diffs.
pub struct Pair {
    pub a: Value,
    pub b: Value,
    pub da: Value,
    pub db: Value,
}

fn read_value(path: &Path) -> Value {
    let bytes = std::fs::read(path).unwrap_or_else(|e| panic!("{}: {e}", path.display()));
    let (value, used) = corgi::bytes::read_from(&bytes).unwrap_or_else(|e| panic!("{}: {e}", path.display()));
    assert_eq!(used, bytes.len(), "{}: trailing bytes", path.display());
    value
}

/// Load pair `e` from `dir`, checking its row counts against the manifest.
pub fn load(dir: &Path, e: &Entry) -> Pair {
    let file = |side: &str, what: &str| dir.join(format!("pair-{:05}-{side}{what}.bin", e.idx));
    let pair = Pair { a: read_value(&file("a", "")), b: read_value(&file("b", "")), da: read_value(&file("a", ".diffs")), db: read_value(&file("b", ".diffs")) };
    assert_eq!((pair.a.len(), pair.b.len()), (e.rows_a, e.rows_b), "pair {}: rows differ from the manifest", e.idx);
    assert_eq!((pair.da.len(), pair.db.len()), (e.rows_a, e.rows_b), "pair {}: diffs differ from the manifest", e.idx);
    pair
}

/// The fields of whole rows: keys, values, times.
pub fn fields(rows: &Value) -> &[Value] {
    match rows {
        Value::Prod(fs) if fs.len() == 3 => fs,
        _ => panic!("whole rows are a product of keys, values and times"),
    }
}

/// The `(key, val)` part of whole rows, sharing their columns.
pub fn kv(rows: &Value) -> Value { Value::Prod(fields(rows)[..2].to_vec()) }

/// The times of whole rows, a product of lanes, sharing their columns.
pub fn times(rows: &Value) -> Value { fields(rows)[2].clone() }

/// A run as a tuple: 0 for rows of the first side only, 1 for the second, 2 for both.
pub type RunTuple = (u8, usize, usize, usize, usize);

pub fn from_reference(runs: &[GroupRun]) -> Vec<RunTuple> {
    runs.iter().map(|r| match *r {
        GroupRun::A(lo, hi) => (0, lo, hi, 0, 0),
        GroupRun::B(lo, hi) => (1, lo, hi, 0, 0),
        GroupRun::Both(a, b, c, d) => (2, a, b, c, d),
    }).collect()
}

pub fn from_flat(runs: &[Run]) -> Vec<RunTuple> {
    runs.iter().map(|r| match *r {
        Run::A(lo, hi) => (0, lo, hi, 0, 0),
        Run::B(lo, hi) => (1, lo, hi, 0, 0),
        Run::Both(a, b, c, d) => (2, a, b, c, d),
    }).collect()
}

/// The groups both sides hold, from a `(key, val)` survey, counted by their rows on both sides
/// together: 2 (one on each side), 3-4, 5-8, 9-16, 17-64, 65-256, more.
pub fn shared_sizes(runs: &[RunTuple]) -> [usize; 7] {
    let mut out = [0; 7];
    for &(tag, a, b, c, d) in runs {
        if tag != 2 { continue; }
        let n = (b - a) + (d - c);
        let bucket = match n { 0..=2 => 0, 3..=4 => 1, 5..=8 => 2, 9..=16 => 3, 17..=64 => 4, 65..=256 => 5, _ => 6 };
        out[bucket] += 1;
    }
    out
}

pub const SIZE_BUCKETS: &str = "2|3-4|5-8|9-16|17-64|65-256|257+";

/// The least time of `n` calls of `f`, and the last call's result.
pub fn best<T>(n: usize, mut f: impl FnMut() -> T) -> (Duration, T) {
    let mut least = Duration::MAX;
    let mut out = None;
    for _ in 0..n {
        let start = Instant::now();
        let x = f();
        least = least.min(start.elapsed());
        out = Some(x);
    }
    (least, out.unwrap())
}

pub fn ms(d: Duration) -> f64 { d.as_secs_f64() * 1e3 }

/// Arguments: `[data dir] [runs]`, defaulting to `data` and 5.
pub fn args() -> (std::path::PathBuf, usize) {
    let mut a = std::env::args().skip(1);
    let dir = a.next().unwrap_or_else(|| "data".into()).into();
    let n = a.next().map(|x| x.parse().expect("runs")).unwrap_or(5);
    (dir, n)
}
