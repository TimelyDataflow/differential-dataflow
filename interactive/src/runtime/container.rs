//! Shared Corgi key, value, time and diff columns.
//! Operators pass blocks through `Heap::eval` without transcoding rows between operators.
//!
//! Trait surface: `Accountable + Default + Clone` (= `timely::Container`) for dataflow edges,
//! `Negate`/`Enter`/`Leave`/`ResultsIn` for iterative scopes, and `ContainerBytes` (in
//! `bytes`) for crossing a process boundary. Splitting one of these across
//! workers is [`exchange`](crate::runtime::exchange)'s job.

use super::{EMPTY, LOCAL};
use corgi::{Root, Heap, Lens, ValidatedValue, build, publish};
use timely::Accountable;
use timely::progress::Timestamp;

use differential_dataflow::collection::containers::{Enter, Leave, Negate, ResultsIn};
use crate::ir::{Diff, Time};
use super::diffs::{Diffs, consolidate_runs};

use crate::runtime::times::Times;
use crate::runtime::feed::print;

/// Concatenate aligned columns a block at a time. A single block passes through.
pub(super) fn concat<const N: usize>(h: &mut Heap, columns: [Vec<corgi::Handle>; N]) -> [corgi::Handle; N] {
    let count = columns[0].len();
    if count == 1 { return columns.map(|mut c| c.pop().unwrap()); }
    let tags: Vec<_> = (0..count).collect();
    let lengths: Vec<_> = columns[0].iter().map(|v| h.rows(v)).collect();
    let starts = vec![0; count];
    columns.map(|blocks| {
        let result = h.gather_spans(&blocks.iter().collect::<Vec<_>>(), &tags, &starts, Lens::Each(&lengths));
        for block in blocks { h.release(block); }
        result
    })
}

/// A batch of `(key, val, time, diff)` updates: one column per component.
///
/// The resident payload of both dataflow edges and indexed runs. Arrangement
/// identifiers and ordering guarantees belong to the enclosing run.
pub struct CorgiContainer {
    /// Key column (shared frame).
    pub keys: Root,
    /// Val column (shared frame).
    pub vals: Root,
    /// Per-update times, at most as wide as the scope (the Rust side keeps the lattice algebra).
    pub times: Times,
    /// Per-update diffs.
    pub diffs: Diffs,
}

impl Default for CorgiContainer {
    fn default() -> Self {
        // Keys and values use empty unit sentinels. Diffs retain their integer shape.
        CorgiContainer { keys: EMPTY.clone(), vals: EMPTY.clone(), times: Times::default(), diffs: Diffs::default() }
    }
}

impl Clone for CorgiContainer {
    fn clone(&self) -> Self {
        // Cloning a root increments its Arc count — columns are shared, not copied.
        CorgiContainer { keys: self.keys.clone(), vals: self.vals.clone(), times: self.times.clone(), diffs: self.diffs.clone() }
    }
}

impl Accountable for CorgiContainer {
    #[inline]
    fn record_count(&self) -> i64 {
        self.times.len() as i64
    }
}

impl CorgiContainer {
    /// Test convenience: a container from updates whose keys and values are written as a feed
    /// writes them, at the collection's shapes.
    #[cfg(test)]
    pub(crate) fn from_updates(updates: Vec<((String, String), Time, Diff)>, kshape: &corgi::Shape, vshape: &corgi::Shape) -> Self {
        let mut decoder = crate::runtime::feed::FeedDecoder::new(kshape, vshape);
        let mut times = Vec::new();
        for ((key, val), time, diff) in updates {
            decoder.push(&key, Some(&val), diff).unwrap();
            times.push(time);
        }
        let Updates { keys, vals, diffs } = decoder.finish();
        CorgiContainer { keys, vals, times: Times::new(&times, times.iter().map(|time| time.len()).max().unwrap_or(0)), diffs }
    }

    /// Test convenience: the container's updates, their keys and values printed as a feed writes
    /// them.
    #[cfg(test)]
    pub(crate) fn into_updates(self) -> Vec<((String, String), Time, Diff)> {
        let rows = print(&self.keys).into_iter().zip(print(&self.vals));
        rows.zip(self.times.to_vec()).zip(self.diffs.ints().iter().copied()).map(|((row, time), diff)| (row, time, diff)).collect()
    }
}

/// A collection's updates as columns, without times: update `i` is row `i` of `keys` and `vals`,
/// with multiplicity `diffs.ints()[i]`. What a feed brings in, and what a snapshot gives back.
#[derive(Clone, Debug, PartialEq)]
pub struct Updates {
    pub keys: Root,
    pub vals: Root,
    pub diffs: Diffs,
}

impl Updates {
    /// No updates, at these shapes.
    pub(crate) fn empty((k, v): &(corgi::Shape, corgi::Shape)) -> Self {
        Updates { keys: build(|h| h.empty_for(k)).unwrap(), vals: build(|h| h.empty_for(v)).unwrap(), diffs: Diffs::default() }
    }

    pub fn len(&self) -> usize {
        self.diffs.len()
    }

    pub fn is_empty(&self) -> bool {
        self.diffs.is_empty()
    }

    /// The updates at `rows`, in that order.
    pub fn select(&self, rows: &[usize]) -> Self {
        let mut h = Heap::new();
        let [keys, vals] = [&self.keys, &self.vals].map(|root| {
            let column = root.import(&mut h);
            let selected = h.gather_rows(&column, rows);
            publish(&mut h, selected).unwrap()
        });
        let diffs = self.diffs.frame().import(&mut h);
        Updates {
            keys, vals,
            diffs: Diffs::gather(&mut h, &diffs, rows),
        }
    }

    /// `parts`, all of the shapes `shape`, as one: the updates of equal key and value summed, those
    /// summing to zero dropped, and the rest in key-then-value order.
    pub fn consolidate(parts: Vec<Updates>, shape: &(corgi::Shape, corgi::Shape)) -> Updates {
        let parts: Vec<Updates> = parts.into_iter().filter(|p| !p.is_empty()).collect();
        if parts.is_empty() {
            return Updates::empty(shape);
        }
        // The parts end to end, as one key-and-value column, then sorted.
        let mut h = corgi::Heap::new();
        let blocks: Vec<_> = parts.iter().map(|p| {
            let keys = p.keys.import(&mut h);
            let vals = p.vals.import(&mut h);
            h.prod([keys, vals])
        }).collect();
        let diffs: Vec<_> = parts.iter().map(|p| p.diffs.frame().import(&mut h)).collect();
        let [rows, diffs] = concat(&mut h, [blocks, diffs]);
        let (order, starts) = h.sort_segments(&rows, &[]);
        let (keep, sums) = consolidate_runs(&order, &starts, h.int_reader(&diffs));
        let kept = h.gather_rows(&rows, &keep);
        let (keys, vals) = h.unpair(kept);
        let (keys, vals) = (publish(&mut h, keys).unwrap(), publish(&mut h, vals).unwrap());
        Updates { keys, vals, diffs: sums.into() }
    }

    /// The updates of each key, in order. Updates of one key must be adjacent, as consolidated
    /// ones are.
    pub fn by_key(&self) -> Vec<Self> {
        let mut h = Heap::new();
        let keys = self.keys.import(&mut h);
        let mut start = 0;
        h.group_bounds(&keys).into_iter().map(|end| self.select(&(std::mem::replace(&mut start, end)..end).collect::<Vec<_>>())).collect()
    }

    /// The updates whose value is each variant of an enum, in order, with the variant's payload as
    /// their value.
    pub fn by_variant(&self) -> Vec<Self> {
        let vals = self.vals.root();
        let corgi::Shape::Sum(variants) = vals.shape() else { panic!("values of shape {} have no variants", vals.shape()) };
        let tags = vals.tags();
        (0..variants.len()).map(|variant| {
            let rows: Vec<_> = (0..self.len()).filter(|row| usize::from(tags[*row]) == variant).collect();
            let mut h = Heap::new();
            let (keys, diffs) = (self.keys.import(&mut h), self.diffs.frame().import(&mut h));
            let keys = h.gather_rows(&keys, &rows);
            let payloads = vals.child(variant).unwrap().import(&mut h);
            Updates { keys: publish(&mut h, keys).unwrap(), vals: publish(&mut h, payloads).unwrap(), diffs: Diffs::gather(&mut h, &diffs, &rows) }
        }).collect()
    }

    /// Whether the columns have one length and these shapes.
    pub(crate) fn check(&self, shape: &(corgi::Shape, corgi::Shape)) -> Result<(), String> {
        let rows = self.len();
        if self.keys.len() != rows || self.vals.len() != rows {
            return Err(format!("an output of {} keys, {} values and {rows} diffs", self.keys.len(), self.vals.len()));
        }
        let own = (self.keys.root().shape(), self.vals.root().shape());
        if own == *shape { Ok(()) } else { Err(format!("an output of shape ({}, {}), declared as ({}, {})", own.0, own.1, shape.0, shape.1)) }
    }

    /// The updates as text: each key and value as a feed writes it ([`print`]), and its diff.
    pub fn rows(&self) -> Vec<(String, String, Diff)> {
        print(&self.keys).into_iter().zip(print(&self.vals)).zip(self.diffs.ints().iter()).map(|((k,v), &d)| (k,v,d)).collect()
    }
}

// Preserve the command encoding of keys and values as frames and diffs as signed integers.
impl serde::Serialize for Updates {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let keys = self.keys.encoded().map_err(serde::ser::Error::custom)?;
        let vals = self.vals.encoded().map_err(serde::ser::Error::custom)?;
        serde::Serialize::serialize(&(keys, vals, self.diffs.ints()), serializer)
    }
}

impl<'de> serde::Deserialize<'de> for Updates {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let (keys, vals, diffs): (Vec<u8>, Vec<u8>, Vec<Diff>) = serde::Deserialize::deserialize(deserializer)?;
        let keys = Root::new(ValidatedValue::from_bytes(&keys, LOCAL).map_err(serde::de::Error::custom)?);
        let vals = Root::new(ValidatedValue::from_bytes(&vals, LOCAL).map_err(serde::de::Error::custom)?);
        if keys.len() != diffs.len() || vals.len() != diffs.len() {
            return Err(serde::de::Error::custom("updates: inconsistent row counts"));
        }
        Ok(Updates { keys, vals, diffs: diffs.into() })
    }
}

// --- Container traits required by the `Backend` bound + iterative scopes ---
// Enter and Leave are identity for DDIR's same-Time
// dynamic timestamp model (region entry doesn't change the time type; `leave_dynamic` pops the coord).

impl Negate for CorgiContainer {
    fn negate(mut self) -> Self {
        self.diffs = self.diffs.negate();
        self
    }
}

impl Enter<Time, Time> for CorgiContainer {
    type InnerContainer = Self;
    fn enter(self) -> Self {
        self
    }
}

impl Leave<Time, Time> for CorgiContainer {
    type OuterContainer = Self;
    fn leave(self) -> Self {
        self
    }
}

impl ResultsIn<<Time as Timestamp>::Summary> for CorgiContainer {
    fn results_in(self, step: &<Time as Timestamp>::Summary) -> Self {
        // The summary applies lane by lane; a row whose result overflows is dropped, as the
        // owned summary's `None` drops it.
        let (times, keep) = self.times.results_in(step.retain, &step.actions);
        let Some(keep) = keep else { return CorgiContainer { times, ..self } };
        let mut h = Heap::new();
        let [keys, vals] = [&self.keys, &self.vals].map(|root| {
            let column = root.import(&mut h);
            let selected = h.gather_rows(&column, &keep);
            publish(&mut h, selected).unwrap()
        });
        let diffs = self.diffs.frame().import(&mut h);
        let diffs = Diffs::gather(&mut h, &diffs, &keep);
        CorgiContainer { keys, vals, times, diffs }
    }
}
