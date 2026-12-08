//! Merge plans: a merge's output rows in merge order, each as (side, row, diff), a row both sides
//! hold once with the summed diff, and zero sums dropped. Shared by `merge_designs` and
//! `emission`.

use corgi::arrange::{compare_idx, gather_lanes, sort_blocks, survey_groups};

use crate::{kv, times, from_reference, Pair, RunTuple};

/// One output row of a merge: its side (0 or 1), its row there, and its diff.
pub type Plan = Vec<(u8, u32, i64)>;

/// The sum of the diffs, wrapping, or `None` when it is zero.
pub fn net(diffs: impl Iterator<Item = i64>) -> Option<i64> {
    let sum = diffs.fold(0i64, |s, d| s.wrapping_add(d));
    (sum != 0).then_some(sum)
}

/// The groups both sides hold, split as 1993629c splits them: pairs of one row on each side, and
/// the rows of the other groups as (side, row) with their group's number as a label.
pub struct Groups { pub pa: Vec<usize>, pub pb: Vec<usize>, pub tags: Vec<usize>, pub offs: Vec<usize>, pub labels: Vec<u64>, pub ends: Vec<i64> }

pub fn groups(runs: &[RunTuple]) -> Groups {
    let mut g = Groups { pa: Vec::new(), pb: Vec::new(), tags: Vec::new(), offs: Vec::new(), labels: Vec::new(), ends: Vec::new() };
    for (class, &(_, a_lo, a_hi, b_lo, b_hi)) in runs.iter().filter(|r| r.0 == 2).enumerate() {
        if a_hi - a_lo == 1 && b_hi - b_lo == 1 {
            g.pa.push(a_lo);
            g.pb.push(b_lo);
        } else {
            g.tags.resize(g.tags.len() + (a_hi - a_lo), 0);
            g.offs.extend(a_lo..a_hi);
            g.tags.resize(g.tags.len() + (b_hi - b_lo), 1);
            g.offs.extend(b_lo..b_hi);
            g.labels.resize(g.tags.len(), class as u64);
            g.ends.push(g.tags.len() as i64);
        }
    }
    g
}

/// Design 1's plan, from the `(key, val)` runs, the signs of the pairs, and the sorted rows of the
/// other groups (`perm` over `g.tags`, with `same[q]` true where position `q` equals the one before
/// in its group).
pub fn plan_one(runs: &[RunTuple], g: &Groups, signs: &[i8], perm: &[usize], same: &[bool], da: &[i64], db: &[i64]) -> Plan {
    let diff = |side: usize, row: usize| if side == 0 { da[row] } else { db[row] };
    // Each group's surviving rows in order: (label, side, row, sum).
    let mut sorted: Vec<(u64, usize, usize, i64)> = Vec::new();
    let mut q = 0;
    while q < perm.len() {
        let start = q;
        q += 1;
        while q < perm.len() && same[q] { q += 1; }
        let first = perm[start];
        if let Some(sum) = net(perm[start..q].iter().map(|&p| diff(g.tags[p], g.offs[p]))) {
            sorted.push((g.labels[first], g.tags[first], g.offs[first], sum));
        }
    }
    let mut plan = Plan::with_capacity(runs.iter().map(|r| (r.2 - r.1) + (r.4 - r.3)).sum());
    let (mut class, mut pair, mut next) = (0u64, 0, 0);
    for &(tag, a, b, c, d) in runs {
        match tag {
            0 => plan.extend((a..b).map(|i| (0, i as u32, da[i]))),
            1 => plan.extend((a..b).map(|i| (1, i as u32, db[i]))),
            _ if pair < g.pa.len() && (g.pa[pair], g.pb[pair]) == (a, c) && b - a == 1 && d - c == 1 => {
                match signs[pair] {
                    -1 => { plan.push((0, a as u32, da[a])); plan.push((1, c as u32, db[c])); }
                    1 => { plan.push((1, c as u32, db[c])); plan.push((0, a as u32, da[a])); }
                    _ => if let Some(s) = net([da[a], db[c]].into_iter()) { plan.push((0, a as u32, s)); },
                }
                pair += 1;
                class += 1;
            }
            _ => {
                while next < sorted.len() && sorted[next].0 == class {
                    let (_, side, row, sum) = sorted[next];
                    plan.push((side as u8, row as u32, sum));
                    next += 1;
                }
                class += 1;
            }
        }
    }
    plan
}

/// Design 2's plan, from the whole-row runs and the sums of the pairs' diffs, with `keep[k]` true
/// where pair `k`'s sum is not zero.
pub fn plan_two(runs: &[RunTuple], sums: &[i64], keep: &[bool], da: &[i64], db: &[i64]) -> Plan {
    let mut plan = Plan::with_capacity(runs.iter().map(|r| (r.2 - r.1) + (r.4 - r.3)).sum());
    let mut pair = 0;
    for &(tag, a, b, c, d) in runs {
        match tag {
            0 => plan.extend((a..b).map(|i| (0, i as u32, da[i]))),
            1 => plan.extend((a..b).map(|i| (1, i as u32, db[i]))),
            _ => {
                assert!(b - a == 1 && d - c == 1, "a side is not consolidated");
                if keep[pair] { plan.push((0, a as u32, sums[pair])); }
                pair += 1;
            }
        }
    }
    plan
}

pub fn both_pairs(runs: &[RunTuple]) -> (Vec<usize>, Vec<usize>) {
    runs.iter().filter(|r| r.0 == 2).map(|r| (r.1, r.3)).unzip()
}

/// Design 1's plan on the reference engine, as DDIR's merge at 1993629c forms it: an independent
/// merge to check other merges against.
pub fn reference_plan(p: &Pair, da: &[i64], db: &[i64]) -> Plan {
    let runs = from_reference(&survey_groups(&kv(&p.a), &kv(&p.b)));
    let (ta, tb) = (times(&p.a), times(&p.b));
    let g = groups(&runs);
    let signs = compare_idx(&ta, &tb, &g.pa, &g.pb);
    let (perm, same) = if g.tags.is_empty() { (Vec::new(), Vec::new()) } else {
        let order = gather_lanes(&[Some(&ta), Some(&tb)], &g.tags, &g.offs);
        let (perm, eq) = sort_blocks(&g.labels, &order);
        let same = (0..eq.len()).map(|q| q > 0 && eq[q] == eq[q - 1]).collect();
        (perm, same)
    };
    plan_one(&runs, &g, &signs, &perm, &same, da, db)
}
