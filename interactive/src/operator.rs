//! Host operators: reductions whose maintenance the embedding program supplies.
//!
//! A host operator is a `reduce` over several inputs. For each key there is a function `F` such
//! that, at every time,
//!
//! ```text
//! output = F(input_1, .., input_n)        F(nothing, .., nothing) = nothing
//! ```
//!
//! where each side is the key's values with their diffs. The operator supplies `F` itself, as
//! [`HostOperator::reduce`], and a way to maintain it from changes, as [`HostState::step`], which
//! may keep any state it likes. A program says which one runs:
//!
//! ```text
//! documents | host text_search(queries)          -- maintained by `step`
//! documents | host reduce text_search(queries)   -- `F`, by DDIR's own reduce
//! ```
//!
//! Both denote the same collection. The second evaluates `F` over all of a key's rows whenever one
//! of them changes. It can stand wherever a `reduce` can. The first needs times that are totally
//! ordered, so it cannot stand in a loop: a step there would have to answer for a time that is not
//! after the one before it.
//!
//! # What the author owes
//!
//! - `F` has an answer for every input, also for values with negative diffs, or with diffs above
//!   one. It is deterministic, and sees one key's rows and nothing else.
//! - The steps add up to `F`, exactly, however the changes were divided into steps.
//!
//! DDIR does not check this as it runs. [`check`] does, on random histories.
//!
//! # What DDIR does
//!
//! It exchanges the inputs by key, holds updates until their time is complete, nets them, and calls
//! `step` once for each time at which an input changed. An operator holds no capability and sees no
//! time, frontier or worker. Different workers hold different keys.

use std::collections::HashMap;
use std::sync::{Arc, OnceLock, RwLock};

use corgi::{Root, Shape};

use crate::runtime::container::Updates;
use crate::runtime::diffs::Diffs;

mod check;
pub use check::{check, check_history};

/// An operator that programs can use by name.
pub trait HostOperator: Send + Sync + 'static {
    /// The name that programs use, after `host`.
    fn name(&self) -> &str;
    /// The shape of the output's values, or why there is none, for a key and for input values of
    /// these shapes. The first input is the collection before the `|`.
    fn output(&self, key: &Shape, inputs: &[Shape]) -> Result<Shape, String>;
    /// `F`: a key's output values and their diffs, from all of its rows. Each input holds rows of
    /// that one key, consolidated and in value order. An input may be empty, but not all are. The
    /// output need not be consolidated.
    fn reduce(&self, inputs: &[Updates]) -> (Root, Diffs);
    /// The state of one worker, before any input.
    fn start(&self) -> Box<dyn HostState>;
}

/// What one worker keeps for one use of an operator.
pub trait HostState {
    /// The changes of the output at a time, from the changes of each input at that time. Each
    /// input is consolidated, in key-then-value order, and may be empty, but not all are. The
    /// output need not be consolidated. Its keys are among those of `changes`.
    fn step(&mut self, changes: &[Updates]) -> Updates;
}

/// A registered operator.
pub type Operator = Arc<dyn HostOperator>;

fn operators() -> &'static RwLock<HashMap<String, Operator>> {
    static REGISTRY: OnceLock<RwLock<HashMap<String, Operator>>> = OnceLock::new();
    REGISTRY.get_or_init(Default::default)
}

/// Register `operator` under its name, for programs validated afterwards. A program that uses it
/// can be parsed, lowered and printed without it. Every process of a cluster registers the same
/// ones. Registering a name again replaces it.
pub fn register(operator: Operator) {
    let name = crate::names::whole(operator.name()).unwrap_or_else(|| panic!("`{}` is not a name, and cannot be registered", operator.name())).into_owned();
    assert!(!crate::ir::KEYWORDS.contains(&name.as_str()), "`{name}` is a keyword and cannot be registered");
    operators().write().unwrap().insert(name, operator);
}

/// The registered operator called `name`, if any.
pub fn lookup(name: &str) -> Option<Operator> {
    operators().read().unwrap().get(name).cloned()
}

/// An operator and the shapes it is used at.
pub(crate) struct Use {
    pub operator: Operator,
    /// Whether DDIR's reduce runs `F`, rather than the operator's own steps.
    pub reduce: bool,
    pub key: Shape,
    pub inputs: Vec<Shape>,
    pub output: Shape,
}

impl Use {
    /// The operator `name` at inputs of these key and value shapes, or why it cannot be used there.
    pub(crate) fn new(name: &str, reduce: bool, inputs: Vec<(Shape, Shape)>) -> Result<Self, String> {
        let operator = lookup(name).ok_or_else(|| format!("no operator `{name}` is registered"))?;
        let (keys, inputs): (Vec<_>, Vec<_>) = inputs.into_iter().unzip();
        let key = keys.first().ok_or_else(|| format!("{name} needs an input"))?.clone();
        if let Some(other) = keys.iter().find(|k| **k != key) {
            return Err(format!("{name} keys {key} and {other}"));
        }
        let output = operator.output(&key, &inputs).map_err(|e| format!("{name}: {e}"))?;
        if !output.is_concrete() {
            return Err(format!("{name}: output {output} must be concrete"));
        }
        Ok(Self { operator, reduce, key, inputs, output })
    }
}
