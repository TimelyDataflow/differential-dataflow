//! Host operators: collections computed by the embedding program, with state it keeps.
//!
//! A [registered function](crate::lambda::register) sees one row. It cannot keep an index, or
//! know what it answered before. A host operator can: it reads the changes of its input
//! collections, one time after another, and answers with the changes of its output.
//!
//! ```text
//! documents | text_search(queries)
//! ```
//!
//! The renderer owns everything about time. It exchanges the inputs by key, holds updates until
//! their time is complete, nets them, and calls [`HostState::step`] once for each time at which an
//! input changed. An operator holds no capability and sees no frontier, so it cannot delay or
//! reorder the dataflow around it. Its state, which may be an arrangement, is its own.
//!
//! # The contract
//!
//! DDIR relies on these and cannot check them.
//!
//! - **A function of the inputs.** After each step the output, as the sum of all changes given so
//!   far, depends only on the inputs as the sum of all changes read so far. It does not depend on
//!   how the changes were divided into steps: a program installed late reads its history as one.
//! - **By key.** The output for a key depends only on the input rows with that key. Different
//!   workers hold different keys.
//!
//! The output rows need not have the key of the rows they came from.
//!
//! # Where one can stand
//!
//! Only where times are totally ordered: outside any loop, in a program whose times have one
//! coordinate. [`validate`](crate::validate) refuses others. In a loop, one step would have to
//! answer for a time that is not after the one before it, which needs the history of the inputs.

use std::collections::HashMap;
use std::sync::{Arc, OnceLock, RwLock};

use corgi::Shape;

use crate::runtime::container::Updates;

/// An operator that programs can use by name.
pub trait HostOperator: Send + Sync + 'static {
    /// The name that programs use.
    fn name(&self) -> &str;
    /// The key and value shapes of the output, or why there is none, for inputs of these key and
    /// value shapes. The first is the collection before the `|`. Their keys all have one shape.
    fn output(&self, inputs: &[(Shape, Shape)]) -> Result<(Shape, Shape), String>;
    /// The state of one worker, before any input.
    fn start(&self) -> Box<dyn HostState>;
}

/// What one worker keeps for one use of an operator.
pub trait HostState {
    /// The changes of the output at a time, from the changes of each input at that time. Each
    /// input is consolidated, in key-then-value order, and may be empty, but not all are. The
    /// output need not be consolidated.
    fn step(&mut self, changes: &[Updates]) -> Updates;
}

/// A registered operator.
pub type Operator = Arc<dyn HostOperator>;

fn operators() -> &'static RwLock<HashMap<String, Operator>> {
    static REGISTRY: OnceLock<RwLock<HashMap<String, Operator>>> = OnceLock::new();
    REGISTRY.get_or_init(Default::default)
}

/// Words that follow a `|` and are not keywords.
const STEPS: [&str; 6] = ["reduce", "half_join", "join_function", "lift", "delay", "scale"];

/// Register `operator` under its name, for programs parsed and installed afterwards. Every
/// process of a cluster registers the same ones. Registering a name again replaces it; a name may
/// not shadow a step of the language.
pub fn register(operator: Operator) {
    let name = crate::names::whole(operator.name()).unwrap_or_else(|| panic!("`{}` is not a name, and cannot be registered", operator.name())).into_owned();
    assert!(!STEPS.contains(&name.as_str()) && !crate::ir::KEYWORDS.contains(&name.as_str()), "`{name}` is a step of the language and cannot be registered");
    operators().write().unwrap().insert(name, operator);
}

/// The registered operator called `name`, if any.
pub fn lookup(name: &str) -> Option<Operator> {
    operators().read().unwrap().get(name).cloned()
}

/// An operator and the shapes it is used at.
pub(crate) struct Use {
    pub operator: Operator,
    pub inputs: Vec<(Shape, Shape)>,
    pub output: (Shape, Shape),
}

impl Use {
    /// The operator `name` at inputs of these shapes, or why it cannot be used there.
    pub(crate) fn new(name: &str, inputs: Vec<(Shape, Shape)>) -> Result<Self, String> {
        let operator = lookup(name).ok_or_else(|| format!("no operator `{name}` is registered"))?;
        let key = &inputs.first().ok_or_else(|| format!("{name} needs an input"))?.0;
        if let Some((other, _)) = inputs.iter().find(|(k, _)| k != key) {
            return Err(format!("{name} keys {key} and {other}"));
        }
        let output = operator.output(&inputs).map_err(|e| format!("{name}: {e}"))?;
        if !output.0.is_concrete() || !output.1.is_concrete() {
            return Err(format!("{name}: output ({}, {}) must be concrete", output.0, output.1));
        }
        Ok(Self { operator, inputs, output })
    }
}
