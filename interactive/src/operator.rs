//! Host operators: reductions that the embedding program keeps current in its own way.
//!
//! A host operator reads one collection of `(key, value)` rows, and for each key gives values that
//! depend only on the key's present rows and their diffs. So it is a `reduce`, and a program can
//! write it as one, or let the operator keep the same answer current from the changes:
//!
//! ```text
//! rows | reduce((k, vs) -> (k, vs) call text_search)
//! rows | host text_search
//! ```
//!
//! The author writes the second, as [`HostState::step`], which may keep any state it likes.
//! [`register`] makes the function that the first calls from it: a new state, given all of a key's
//! rows in one step. That does a key's work again whenever one of its rows changes, but it can stand
//! wherever a `reduce` can. `host` needs times of exactly one coordinate, which are totally ordered: in
//! others, a step would have to answer for a time that is not after the one before it. So in a program
//! whose root times have one coordinate, as they do by default, it cannot stand in a loop.
//!
//! An operator over several collections reads their union, each row tagged with where it is from:
//!
//! ```text
//! enum Row = Document (int, List(int)) | Query (int, (List(int), int));
//! let rows = (documents | map((k, v) -> (k, v inject Document)))
//!     + (queries | map((k, v) -> (k, v inject Query)));
//! ```
//!
//! # What the author owes
//!
//! - The output depends on the rows that are present, and not on how they came to be: after any
//!   steps, it is what a new state gives for the same rows in one step.
//! - A key's output depends on its own rows only.
//! - Both hold for any diffs, also negative ones and ones above one.
//!
//! DDIR does not check this as it runs. [`check`] does, on random histories.
//!
//! # What DDIR does
//!
//! It exchanges the input by key, holds updates until their time is complete, nets them, and calls
//! `step` once for each time at which the input changed. An operator holds no capability and sees no
//! time, frontier or worker. Different workers hold different keys.

use std::sync::Arc;

use corgi::Shape;

use crate::runtime::container::Updates;
use crate::runtime::host::Registered;

mod check;
pub use check::{check, check_history};

/// An operator that programs can use by name.
pub trait HostOperator: Send + Sync + 'static {
    /// The name that programs use, after `host` and as a function.
    fn name(&self) -> &str;
    /// The shapes of the keys and values it reads.
    fn input(&self) -> (Shape, Shape);
    /// The shape of the values it gives.
    fn output(&self) -> Shape;
    /// The state of one worker, before any input.
    fn start(&self) -> Box<dyn HostState>;
}

/// What one worker keeps for one use of an operator.
pub trait HostState {
    /// The changes of the output at a time, from the changes of the input at that time. These are
    /// consolidated, in key-then-value order, and not empty. The output need not be consolidated.
    /// Its keys are among those of `changes`.
    fn step(&mut self, changes: &Updates) -> Updates;
}

/// Register `operator`, and the function it computes, under its name. Every process of a cluster
/// registers the same ones. A name is registered once, for good: a program means the same operator
/// whenever it is looked up.
pub fn register(operator: Arc<dyn HostOperator>) {
    crate::lambda::register_operator(Arc::new(Registered::new(operator)));
}
