//! Checks that what an operator gives depends on its rows alone, by comparing it with itself.

use std::ops::Range;
use std::panic::{catch_unwind, AssertUnwindSafe};

use corgi::{build, Heap, Shape};

use super::{HostOperator, HostState};
use crate::runtime::container::Updates;
use crate::runtime::host::at_once;

/// What is right for an operator to give: whether the second, a key's output, answers the first, all
/// of its rows. Both are consolidated.
type Rule<'a> = &'a dyn Fn(&Updates, &Updates) -> Result<(), String>;

/// Check `operator` on a random history for each seed, as [`check_history`] does. `rows` has the
/// rows that the input may hold; their diffs are ignored. A history adds and removes them with diffs
/// of either sign and any small size, and ends by removing everything. The error has the smallest
/// history found to fail. An operator that panics does so again for every attempt to find a smaller
/// one, and each is reported as the process reports its panics.
///
/// Choose rows that collide: few keys, and values that differ in one part only.
pub fn check(operator: &dyn HostOperator, rows: &Updates, rule: Rule, seeds: Range<u64>) -> Result<(), String> {
    if rows.is_empty() { return Err(format!("{}: a check needs rows to choose from", operator.name())); }
    for seed in seeds {
        let history = random(rows, seed);
        if let Err(why) = check_history(operator, &history, rule) {
            let (small, why) = shrink(operator, history, rule, why);
            let steps: Vec<_> = small.iter().enumerate().map(|(t, rows)| format!("  step {t}: {:?}", rows.rows())).collect();
            return Err(format!("{}, seed {seed}: {why}\n{}", operator.name(), steps.join("\n")));
        }
    }
    Ok(())
}

/// Check `operator` on this history of changes, one step after another.
///
/// What a key's rows mean is what a new state gives for them alone, in one step. After every step,
/// that must be what is given so far by
/// - a state that read every step,
/// - states that began late, and read the input up to then as one step,
/// - and two states that shared the keys between them.
///
/// An operator that is always wrong in the same way passes this. `rule` is to catch that: it looks
/// at every key's rows and what they mean. It can compare them with an example, a simpler
/// calculation, or properties that every answer has. `&|_, _| Ok(())` asks for nothing.
pub fn check_history(operator: &dyn HostOperator, history: &[Updates], rule: Rule) -> Result<(), String> {
    let input = operator.input();
    let output = (input.0.clone(), operator.output());
    caught(|| {
        let mut whole = Running::new(operator, &output);
        let mut halves = [Running::new(operator, &output), Running::new(operator, &output)];
        let mut late: Vec<(usize, Running)> = Vec::new();
        let mut so_far = Updates::empty(&input);
        for (t, changes) in history.iter().enumerate() {
            changes.check(&input).map_err(|e| format!("step {t} of the history: {e}"))?;
            let changes = Updates::consolidate(vec![changes.clone()], &input);
            so_far = Updates::consolidate(vec![so_far, changes.clone()], &input);
            let mut wanted = Vec::new();
            for rows in so_far.by_key() {
                let given = at_once(operator, &rows, &output)?;
                rule(&rows, &given).map_err(|e| format!("after step {t}, {:?} gives {:?}: {e}", rows.rows(), given.rows()))?;
                wanted.push(given);
            }
            let wanted = Updates::consolidate(wanted, &output);
            let agree = |given: &Updates, who: &str| if *given == wanted { Ok(()) } else {
                Err(format!("after step {t}, {who} gave {:?}, and a new state for each key gives {:?}", given.rows(), wanted.rows()))
            };
            whole.step(&changes)?;
            agree(&whole.output, "the steps")?;
            for (half, state) in halves.iter_mut().enumerate() { state.step(&share(&changes, half as u64))?; }
            agree(&Updates::consolidate(halves.iter().map(|s| s.output.clone()).collect(), &output), "two workers")?;
            for (start, state) in &mut late {
                state.step(&changes)?;
                agree(&state.output, &format!("a state that began after step {start}"))?;
            }
            if t % (history.len() / 4 + 1) == 0 {
                let mut state = Running::new(operator, &output);
                state.step(&so_far)?;
                agree(&state.output, "one step for the whole input")?;
                late.push((t, state));
            }
        }
        Ok(())
    })
}

/// The panic of `f`, as an error.
fn caught(f: impl FnOnce() -> Result<(), String>) -> Result<(), String> {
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

    fn step(&mut self, changes: &Updates) -> Result<(), String> {
        if changes.is_empty() { return Ok(()); }
        let given = self.state.step(changes);
        given.check(self.shape)?;
        let given = Updates::consolidate(vec![given], self.shape);
        let known = keys(&[changes]);
        if keys(&[changes, &given]) != known {
            let strange = (0..given.len()).map(|i| given.select(&[i])).find(|row| keys(&[changes, row]) != known);
            return Err(format!("a step gave {:?}, whose key is not among its changes", strange.expect("a new key is in some row").rows()));
        }
        self.output = Updates::consolidate(vec![std::mem::replace(&mut self.output, Updates::empty(self.shape)), given], self.shape);
        Ok(())
    }
}

/// How many keys there are among `parts`. Keys that print alike may differ.
fn keys(parts: &[&Updates]) -> usize {
    let only = |part: &&Updates| Updates { keys: part.keys.clone(), vals: build(|h| h.unit(part.len())).unwrap(), diffs: vec![1; part.len()].into() };
    Updates::consolidate(parts.iter().map(only).collect(), &(parts[0].keys.root().shape(), Shape::Unit)).len()
}

/// One of two shares of the keys, split as DDIR splits them among workers.
fn share(updates: &Updates, half: u64) -> Updates {
    let mut h = Heap::new();
    let keys = updates.keys.import(&mut h);
    let mine: Vec<_> = h.row_hashes(&keys).iter().enumerate().filter(|(_, hash)| *hash & 1 == half).map(|(i, _)| i).collect();
    updates.select(&mine)
}

/// The rows `which` of `rows`, with these diffs.
fn rows_with(rows: &Updates, which: &[(usize, i64)]) -> Updates {
    let mut picked = rows.select(&which.iter().map(|w| w.0).collect::<Vec<_>>());
    picked.diffs = which.iter().map(|w| w.1).collect::<Vec<_>>().into();
    picked
}

fn random(rows: &Updates, seed: u64) -> Vec<Updates> {
    let mut state = seed;
    let mut below = |n: usize| {
        state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let x = (state ^ (state >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        let x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        ((x ^ (x >> 31)) % n as u64) as usize
    };
    // Some histories hold sets, as most programs do. The others have any diffs.
    let sets = below(2) == 0;
    let mut held = vec![0; rows.len()];
    let mut history: Vec<_> = (0..3 + below(20)).map(|t| {
        let size = if t == 0 || below(8) == 0 { 12 } else { 1 + below(3) };
        let picked: Vec<_> = (0..size).map(|_| {
            let row = below(rows.len());
            let held = &mut held[row];
            let diff = if sets { 1 - 2 * *held } else { [1, 1, 2, -1, -1, -2, -*held][below(7)] };
            *held += diff;
            (row, diff)
        }).collect();
        rows_with(rows, &picked)
    }).collect();
    history.push(rows_with(rows, &held.iter().enumerate().filter(|(_, d)| **d != 0).map(|(i, d)| (i, -d)).collect::<Vec<_>>()));
    history
}

/// Drop steps and then rows for as long as the history still fails.
fn shrink(operator: &dyn HostOperator, mut history: Vec<Updates>, rule: Rule, mut why: String) -> (Vec<Updates>, String) {
    let mut attempt = |smaller: Vec<Updates>, history: &mut Vec<Updates>| match check_history(operator, &smaller, rule) {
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
        let mut row = 0;
        while row < history[step].len() {
            let mut smaller = history.clone();
            let rows: Vec<_> = (0..history[step].len()).filter(|r| *r != row).collect();
            smaller[step] = history[step].select(&rows);
            if !attempt(smaller, &mut history) { row += 1; }
        }
    }
    (history, why)
}

#[cfg(test)]
mod tests {
    use super::*;
    use corgi::Root;
    use std::collections::{BTreeMap, BTreeSet};

    /// The number of a key's values that are present, with one of these mistakes.
    #[derive(Clone, Copy, PartialEq, Debug)]
    enum Mistake { None, ReadsAChangeAsARow, ForgetsAKey, MixesKeys, StrangeKey, Panics, CountsOneTooMany }
    struct Present(Mistake);
    struct Kept { held: BTreeMap<(i64, i64), i64>, mistake: Mistake }

    fn ints(values: Vec<i64>) -> Root { build(|h| h.i64(values)).unwrap() }

    impl HostOperator for Present {
        fn name(&self) -> &str { "present" }
        fn input(&self) -> (Shape, Shape) { (Shape::Int, Shape::Int) }
        fn output(&self) -> Shape { Shape::Int }
        fn start(&self) -> Box<dyn HostState> { Box::new(Kept { held: BTreeMap::new(), mistake: self.0 }) }
    }

    impl HostState for Kept {
        fn step(&mut self, changes: &Updates) -> Updates {
            let mistake = self.mistake;
            let (keys, vals) = (changes.keys.root().ints(), changes.vals.root().ints());
            let count = |held: &BTreeMap<(i64, i64), i64>, key: i64| held.iter().filter(|(k, d)| (k.0 == key || mistake == Mistake::MixesKeys) && **d > 0).count() as i64;
            let touched: BTreeSet<i64> = keys.iter().copied().collect();
            let old: Vec<_> = touched.iter().map(|k| (*k, count(&self.held, *k))).collect();
            for (i, diff) in changes.diffs.ints().iter().enumerate() {
                let held = self.held.entry((keys[i], vals[i])).or_default();
                if mistake == Mistake::ReadsAChangeAsARow { *held = diff.signum(); } else { *held += diff; }
                assert!(mistake != Mistake::Panics || *held >= 0, "a negative count");
            }
            let mut rows = Vec::new();
            for (k, old) in old {
                if mistake == Mistake::ForgetsAKey && k == 1 && old > 0 { continue; }
                let new = count(&self.held, k);
                let named = if mistake == Mistake::StrangeKey { k + 100 } else { k };
                let more = i64::from(mistake == Mistake::CountsOneTooMany);
                rows.extend([(named, old, -1), (named, new, 1)].into_iter().filter(|r| r.1 > 0).map(|r| (r.0, r.1 + more, r.2)));
            }
            Updates { keys: ints(rows.iter().map(|r| r.0).collect()), vals: ints(rows.iter().map(|r| r.1).collect()), diffs: rows.iter().map(|r| r.2).collect::<Vec<_>>().into() }
        }
    }

    #[test]
    fn mistakes_are_found_and_shown_small() {
        let rows = Updates { keys: ints((0..12).map(|i| i % 3).collect()), vals: ints((0..12).map(|i| i / 3).collect()), diffs: vec![1; 12].into() };
        check(&Present(Mistake::None), &rows, &|_, _| Ok(()), 0..100).unwrap();
        for (mistake, why) in [
            (Mistake::ReadsAChangeAsARow, "after step"), (Mistake::ForgetsAKey, "after step"), (Mistake::MixesKeys, "after step"),
            (Mistake::StrangeKey, "is not among its changes"), (Mistake::Panics, "a negative count"),
        ] {
            let found = check(&Present(mistake), &rows, &|_, _| Ok(()), 0..100).unwrap_err();
            assert!(found.contains(why), "{mistake:?}: {found}");
            assert!(found.lines().count() <= 4, "{mistake:?}: {found}");
        }
    }

    #[test]
    fn a_check_needs_rows() {
        let none = Updates::empty(&(Shape::Int, Shape::Int));
        let error = check(&Present(Mistake::None), &none, &|_, _| Ok(()), 0..1).unwrap_err();
        assert!(error.contains("needs rows"), "{error}");
    }

    /// An operator that is always wrong agrees with itself. Only a rule can tell.
    #[test]
    fn a_rule_says_what_is_right() {
        let rows = Updates { keys: ints(vec![1, 1, 2]), vals: ints(vec![1, 2, 1]), diffs: vec![1; 3].into() };
        let at_most = |rows: &Updates, given: &Updates| {
            let given: Vec<_> = given.vals.root().ints().to_vec();
            if given.iter().all(|n| *n <= rows.len() as i64) { Ok(()) } else { Err("more than there are".into()) }
        };
        check(&Present(Mistake::None), &rows, &at_most, 0..50).unwrap();
        check(&Present(Mistake::CountsOneTooMany), &rows, &|_, _| Ok(()), 0..50).unwrap();
        let found = check(&Present(Mistake::CountsOneTooMany), &rows, &at_most, 0..50).unwrap_err();
        assert!(found.contains("more than there are") && found.lines().count() == 2, "{found}");
    }

    /// Gives back what it reads, but not for one key if `drops`.
    struct Same { drops: bool }
    /// Two NaNs, which print alike and are not one key.
    const NANS: [u64; 2] = [0x7ff8_0000_0000_0001, 0x7ff8_0000_0000_0002];

    impl HostOperator for Same {
        fn name(&self) -> &str { "same" }
        fn input(&self) -> (Shape, Shape) { (Shape::Float, Shape::Int) }
        fn output(&self) -> Shape { Shape::Int }
        fn start(&self) -> Box<dyn HostState> { Box::new(Same { drops: self.drops }) }
    }
    impl HostState for Same {
        fn step(&mut self, changes: &Updates) -> Updates {
            let keys = changes.keys.root().floats();
            // It has every key of a new state alone, and loses one when it reads both.
            let both = NANS.iter().all(|nan| keys.iter().any(|k| k.to_bits() == *nan));
            let kept: Vec<_> = (0..keys.len()).filter(|i| !(self.drops && both && keys[*i].to_bits() == NANS[1])).collect();
            changes.select(&kept)
        }
    }

    #[test]
    fn keys_that_print_alike_are_apart() {
        let keys = NANS.iter().cycle().take(6).map(|bits| f64::from_bits(*bits)).collect();
        let rows = Updates { keys: build(|h| h.f64(keys)).unwrap(), vals: ints(vec![0, 0, 1, 1, 2, 2]), diffs: vec![1; 6].into() };
        let printed = rows.rows();
        assert!(printed.iter().all(|r| r.0 == printed[0].0));
        check(&Same { drops: false }, &rows, &|_, _| Ok(()), 0..50).unwrap();
        check(&Same { drops: true }, &rows, &|_, _| Ok(()), 0..50).unwrap_err();
    }
}
