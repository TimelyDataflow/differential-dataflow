//! Checks that an operator's steps add up to its `reduce`.

use std::collections::BTreeMap;
use std::ops::Range;
use std::panic::{catch_unwind, AssertUnwindSafe};

use corgi::Shape;

use super::{HostOperator, HostState};
use crate::runtime::container::Updates;

/// The changes of each input, step by step.
type History = Vec<Vec<Updates>>;

/// Check `operator` on a random history for each seed. `rows` has the rows that each input may
/// hold; their diffs are ignored. A history adds and removes them with diffs of either sign and any
/// small size, and ends by removing everything. The error has the smallest history found to fail.
///
/// This shows that the steps and `reduce` agree. It does not show that either is what was meant.
///
/// Choose rows that collide: few keys, and values that differ in one part only.
pub fn check(operator: &dyn HostOperator, rows: &[Updates], seeds: Range<u64>) -> Result<(), String> {
    for seed in seeds {
        let history = random(rows, seed);
        if let Err(why) = check_history(operator, &history) {
            let (small, why) = shrink(operator, history, why);
            let steps: Vec<_> = small.iter().enumerate().map(|(t, inputs)| {
                let inputs: Vec<_> = inputs.iter().enumerate().filter(|(_, u)| !u.is_empty()).map(|(i, u)| format!("input {i}: {:?}", u.rows())).collect();
                format!("  step {t}: {}", inputs.join("; "))
            }).collect();
            return Err(format!("{}, seed {seed}: {why}\n{}", operator.name(), steps.join("\n")));
        }
    }
    Ok(())
}

/// Check `operator` on this history: at each step, the changes of each input.
///
/// After every step, the output so far must be what `reduce` gives for the input so far,
/// - for a state that read every step,
/// - for states that began late, and read the input up to then as one step,
/// - and for two states that shared the keys between them.
pub fn check_history(operator: &dyn HostOperator, history: &[Vec<Updates>]) -> Result<(), String> {
    let Some(first) = history.first() else { return Ok(()) };
    let shapes: Vec<_> = first.iter().map(|u| (u.keys.root().shape(), u.vals.root().shape())).collect();
    let output = operator.output(&shapes[0].0, &shapes.iter().map(|s| s.1.clone()).collect::<Vec<_>>())?;
    let output = (shapes[0].0.clone(), output);
    quietly(|| {
        let mut whole = Running::new(operator, &output);
        let mut halves = [Running::new(operator, &output), Running::new(operator, &output)];
        let mut late: Vec<(usize, Running)> = Vec::new();
        let mut so_far: Vec<Updates> = shapes.iter().map(Updates::empty).collect();
        for (t, changes) in history.iter().enumerate() {
            let changes: Vec<_> = changes.iter().zip(&shapes).map(|(u, s)| Updates::consolidate(vec![u.clone()], s)).collect();
            so_far = so_far.into_iter().zip(&changes).zip(&shapes).map(|((a, b), s)| Updates::consolidate(vec![a, b.clone()], s)).collect();
            let wanted = by_reduce(operator, &so_far, &shapes, &output)?;
            let agree = |state: &Running, who: &str| if state.output == wanted { Ok(()) } else {
                Err(format!("after step {t}, {who} gave {:?}, and reduce gives {:?}", state.output.rows(), wanted.rows()))
            };
            whole.step(&changes)?;
            agree(&whole, "the steps")?;
            for (half, state) in halves.iter_mut().enumerate() {
                state.step(&changes.iter().map(|u| share(u, half)).collect::<Vec<_>>())?;
            }
            let both = halves.iter().map(|s| s.output.clone()).collect();
            if Updates::consolidate(both, &output) != wanted {
                return Err(format!("after step {t}, two workers gave {:?} and {:?}, and reduce gives {:?}", halves[0].output.rows(), halves[1].output.rows(), wanted.rows()));
            }
            for (start, state) in &mut late {
                state.step(&changes)?;
                agree(state, &format!("a state that began after step {start}"))?;
            }
            if t % (history.len() / 4 + 1) == 0 {
                let mut state = Running::new(operator, &output);
                state.step(&so_far)?;
                agree(&state, "one step for the whole input")?;
                late.push((t, state));
            }
        }
        Ok(())
    })
}

/// The panic of `f`, as an error.
fn quietly(f: impl FnOnce() -> Result<(), String>) -> Result<(), String> {
    catch_unwind(AssertUnwindSafe(f)).unwrap_or_else(|e| {
        let text = e.downcast_ref::<String>().cloned().or_else(|| e.downcast_ref::<&str>().map(|s| s.to_string()));
        Err(format!("a panic: {}", text.unwrap_or_default()))
    })
}

/// A state, and the sum of what it gave.
struct Running<'a> {
    state: Box<dyn HostState>,
    output: Updates,
    shape: &'a (Shape, Shape),
}

impl<'a> Running<'a> {
    fn new(operator: &dyn HostOperator, shape: &'a (Shape, Shape)) -> Self {
        Self { state: operator.start(), output: Updates::empty(shape), shape }
    }

    fn step(&mut self, changes: &[Updates]) -> Result<(), String> {
        if changes.iter().all(Updates::is_empty) { return Ok(()); }
        let given = self.state.step(changes);
        given.check(self.shape)?;
        let given = Updates::consolidate(vec![given], self.shape);
        let keys: std::collections::BTreeSet<_> = changes.iter().flat_map(|u| u.rows()).map(|r| r.0).collect();
        if let Some(row) = given.rows().into_iter().find(|r| !keys.contains(&r.0)) {
            return Err(format!("a step gave {row:?}, whose key is not among its changes"));
        }
        self.output = Updates::consolidate(vec![std::mem::replace(&mut self.output, Updates::empty(self.shape)), given], self.shape);
        Ok(())
    }
}

/// What `reduce` gives for consolidated inputs, key by key.
fn by_reduce(operator: &dyn HostOperator, inputs: &[Updates], shapes: &[(Shape, Shape)], output: &(Shape, Shape)) -> Result<Updates, String> {
    let mut keys = BTreeMap::<String, Vec<Updates>>::new();
    for (i, input) in inputs.iter().enumerate() {
        for rows in input.by_key() {
            let key = rows.rows()[0].0.clone();
            keys.entry(key).or_insert_with(|| shapes.iter().map(Updates::empty).collect())[i] = rows;
        }
    }
    let mut parts = Vec::new();
    for inputs in keys.values() {
        let (vals, diffs) = operator.reduce(inputs);
        let any = inputs.iter().find(|u| !u.is_empty()).expect("a key has a row");
        let keys = any.select(&vec![0; diffs.len()]).keys;
        let part = Updates { keys, vals, diffs };
        part.check(output).map_err(|e| format!("reduce: {e}"))?;
        parts.push(part);
    }
    Ok(Updates::consolidate(parts, output))
}

/// One of two shares of the keys.
fn share(updates: &Updates, half: usize) -> Updates {
    let of = |key: &str| key.bytes().fold(7u64, |h, b| (h ^ u64::from(b)).wrapping_mul(0x100_0000_01b3)) >> 20 & 1;
    let mine: Vec<_> = updates.rows().iter().enumerate().filter(|(_, r)| of(&r.0) == half as u64).map(|(i, _)| i).collect();
    updates.select(&mine)
}

/// The rows `which` of `rows`, with these diffs.
fn rows_with(rows: &Updates, which: &[(usize, i64)]) -> Updates {
    let mut picked = rows.select(&which.iter().map(|w| w.0).collect::<Vec<_>>());
    picked.diffs = which.iter().map(|w| w.1).collect::<Vec<_>>().into();
    picked
}

fn random(rows: &[Updates], seed: u64) -> History {
    let mut state = seed;
    let mut below = |n: usize| {
        state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let x = (state ^ (state >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        let x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        ((x ^ (x >> 31)) % n as u64) as usize
    };
    // Some histories hold sets, as most programs do. The others have any diffs.
    let sets = below(2) == 0;
    let mut held: Vec<Vec<i64>> = rows.iter().map(|r| vec![0; r.len()]).collect();
    let mut history: History = (0..3 + below(20)).map(|t| {
        let size = if t == 0 || below(8) == 0 { 12 } else { 1 + below(3) };
        let mut picked: Vec<Vec<(usize, i64)>> = vec![Vec::new(); rows.len()];
        for _ in 0..size {
            let input = below(rows.len());
            if rows[input].is_empty() { continue; }
            let row = below(rows[input].len());
            let held = &mut held[input][row];
            let diff = if sets { 1 - 2 * *held } else { [1, 1, 2, -1, -1, -2, -*held][below(7)] };
            *held += diff;
            picked[input].push((row, diff));
        }
        rows.iter().zip(&picked).map(|(rows, which)| rows_with(rows, which)).collect()
    }).collect();
    history.push(rows.iter().zip(&held).map(|(rows, held)| {
        rows_with(rows, &held.iter().enumerate().filter(|(_, d)| **d != 0).map(|(i, d)| (i, -d)).collect::<Vec<_>>())
    }).collect());
    history
}

/// Drop steps and then rows for as long as the history still fails.
fn shrink(operator: &dyn HostOperator, mut history: History, mut why: String) -> (History, String) {
    // Each attempt may panic.
    let hook = std::panic::take_hook();
    std::panic::set_hook(Box::new(|_| {}));
    let mut attempt = |smaller: History, history: &mut History| match check_history(operator, &smaller) {
        Err(e) => { *history = smaller; why = e; true }
        Ok(()) => false,
    };
    let mut step = 0;
    while step < history.len() {
        let mut smaller = history.clone();
        smaller.remove(step);
        if !attempt(smaller, &mut history) { step += 1; }
    }
    for step in 0..history.len() {
        for input in 0..history[step].len() {
            let mut row = 0;
            while row < history[step][input].len() {
                let mut smaller = history.clone();
                let rows: Vec<_> = (0..history[step][input].len()).filter(|r| *r != row).collect();
                smaller[step][input] = history[step][input].select(&rows);
                if !attempt(smaller, &mut history) { row += 1; }
            }
        }
    }
    std::panic::set_hook(hook);
    (history, why)
}

#[cfg(test)]
mod tests {
    use super::*;
    use super::super::Diffs;
    use corgi::{build, Root};

    /// The number of a key's values that are present, with one of these mistakes.
    #[derive(Clone, Copy, PartialEq, Debug)]
    enum Mistake { None, ReadsAChangeAsARow, ForgetsAKey, MixesKeys, StrangeKey, Panics }
    struct Present(Mistake);
    #[derive(Default)]
    struct Kept { held: BTreeMap<(i64, i64), i64>, mistake: Option<Mistake> }

    fn ints(values: Vec<i64>) -> Root { build(|h| h.i64(values)).unwrap() }

    impl HostOperator for Present {
        fn name(&self) -> &str { "present" }
        fn output(&self, _: &Shape, inputs: &[Shape]) -> Result<Shape, String> {
            if inputs == [Shape::Int] { Ok(Shape::Int) } else { Err("needs one input of (Int, Int)".into()) }
        }
        fn reduce(&self, inputs: &[Updates]) -> (Root, Diffs) {
            let n = inputs[0].diffs.ints().iter().filter(|d| **d > 0).count() as i64;
            let given: Vec<_> = (n > 0).then_some(n).into_iter().collect();
            (ints(given.clone()), vec![1; given.len()].into())
        }
        fn start(&self) -> Box<dyn HostState> { Box::new(Kept { mistake: Some(self.0), ..Kept::default() }) }
    }

    impl HostState for Kept {
        fn step(&mut self, changes: &[Updates]) -> Updates {
            let mistake = self.mistake.unwrap();
            let (keys, vals) = (changes[0].keys.root().ints(), changes[0].vals.root().ints());
            let count = |held: &BTreeMap<(i64, i64), i64>, key: i64| held.iter().filter(|(k, d)| (k.0 == key || mistake == Mistake::MixesKeys) && **d > 0).count() as i64;
            let touched: std::collections::BTreeSet<i64> = keys.iter().copied().collect();
            let old: Vec<_> = touched.iter().map(|k| (*k, count(&self.held, *k))).collect();
            for (i, diff) in changes[0].diffs.ints().iter().enumerate() {
                let held = self.held.entry((keys[i], vals[i])).or_default();
                if mistake == Mistake::ReadsAChangeAsARow { *held = diff.signum(); } else { *held += diff; }
                assert!(mistake != Mistake::Panics || *held >= 0, "a negative count");
            }
            let mut rows = Vec::new();
            for (k, old) in old {
                if mistake == Mistake::ForgetsAKey && k == 1 && old > 0 { continue; }
                let new = count(&self.held, k);
                let named = if mistake == Mistake::StrangeKey { k + 100 } else { k };
                rows.extend([(named, old, -1), (named, new, 1)].into_iter().filter(|r| r.1 > 0));
            }
            Updates { keys: ints(rows.iter().map(|r| r.0).collect()), vals: ints(rows.iter().map(|r| r.1).collect()), diffs: rows.iter().map(|r| r.2).collect::<Vec<_>>().into() }
        }
    }

    #[test]
    fn mistakes_are_found_and_shown_small() {
        let rows = [Updates { keys: ints((0..12).map(|i| i % 3).collect()), vals: ints((0..12).map(|i| i / 3).collect()), diffs: vec![1; 12].into() }];
        check(&Present(Mistake::None), &rows, 0..100).unwrap();
        for (mistake, why) in [
            (Mistake::ReadsAChangeAsARow, "after step"), (Mistake::ForgetsAKey, "after step"), (Mistake::MixesKeys, "after step"),
            (Mistake::StrangeKey, "is not among its changes"), (Mistake::Panics, "a negative count"),
        ] {
            let found = check(&Present(mistake), &rows, 0..100).unwrap_err();
            assert!(found.contains(why), "{mistake:?}: {found}");
            assert!(found.lines().count() <= 4, "{mistake:?}: {found}");
        }
    }
}
