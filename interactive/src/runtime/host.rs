//! Runs [host operators](crate::operator). [`operator`] drives an operator's own steps: updates
//! wait here until their time is complete, and the state then steps through the times in order.
//! [`Registered`] is also the function that the steps maintain, for lambdas to call.

use std::collections::BTreeMap;
use std::sync::Arc;

use corgi::{publish, Field, Handle, Heap, HostKernel, Shape};
use differential_dataflow::{AsCollection, Collection};
use timely::dataflow::operators::Capability;
use timely::dataflow::operators::generic::operator::Operator as _;
use timely::order::PartialOrder;

use crate::ir::Time;
use crate::operator::HostOperator;
use super::container::{concat, CorgiContainer, Updates};
use super::exchange::CorgiPact;
use super::times::Times;

/// A host operator, its shapes, and the function it computes.
pub(crate) struct Registered {
    pub operator: Arc<dyn HostOperator>,
    /// The key and value shapes of the input and of the output.
    pub input: (Shape, Shape),
    pub output: (Shape, Shape),
    /// What the function reads and gives: `(key, List((value, diff)))` and `List((value, diff))`.
    arguments: Shape,
    result: Shape,
}

impl Registered {
    pub(crate) fn new(operator: Arc<dyn HostOperator>) -> Self {
        let (input, output) = (operator.input(), operator.output());
        for shape in [&input.0, &input.1, &output] {
            assert!(shape.is_concrete(), "`{}`: the shape {shape} must be concrete", operator.name());
        }
        let list = |val: &Shape| Shape::List(Box::new(Shape::Prod(vec![val.clone(), Shape::Int])));
        Registered {
            arguments: Shape::Prod(vec![input.0.clone(), list(&input.1)]),
            result: list(&output),
            output: (input.0.clone(), output),
            input,
            operator,
        }
    }
}

/// What `operator` means by `rows`, which are consolidated: what a new state gives for them in one
/// step. `output` has the key and value shapes of the result, which is consolidated.
pub(crate) fn at_once(operator: &dyn HostOperator, rows: &Updates, output: &(Shape, Shape)) -> Result<Updates, String> {
    if rows.is_empty() { return Ok(Updates::empty(output)); }
    let given = operator.start().step(rows);
    given.check(output)?;
    Ok(Updates::consolidate(vec![given], output))
}

impl HostKernel for Registered {
    fn name(&self) -> &str { self.operator.name() }
    fn input(&self) -> &Shape { &self.arguments }
    fn output(&self) -> &Shape { &self.result }
    fn eval(&self, h: &mut Heap<'_>, x: Handle) -> Handle {
        let (keys, lists) = h.unpair(x);
        let lists = publish(h, lists).unwrap();
        let ends: Vec<_> = lists.root().ends().iter().map(|end| *end as usize).collect();
        // Each list's rows, with its key. Lists may share a key, and are still apart.
        let which: Vec<_> = ends.iter().enumerate().scan(0, |start, (i, end)| Some(vec![i; end - std::mem::replace(start, *end)])).flatten().collect();
        let keys = h.gather_rows(&keys, &which);
        let keys = publish(h, keys).unwrap();
        let pairs = lists.root().child(0).unwrap();
        let mut own = Heap::new();
        let vals = pairs.child(0).unwrap().import(&mut own);
        let vals = publish(&mut own, vals).unwrap();
        let rows = Updates { keys, vals, diffs: pairs.child(1).unwrap().ints().into_owned().into() };

        let (mut start, mut total) = (0, 0);
        let mut parts = Vec::new();
        let ends = ends.into_iter().map(|end| {
            let list: Vec<_> = (std::mem::replace(&mut start, end)..end).collect();
            let list = Updates::consolidate(vec![rows.select(&list)], &self.input);
            let given = at_once(&*self.operator, &list, &self.output).unwrap_or_else(|e| panic!("{}: {e}", self.name()));
            total += given.len();
            if !given.is_empty() { parts.push(given); }
            total
        }).collect();
        if parts.is_empty() { parts.push(Updates::empty(&self.output)); }
        let mut own = Heap::new();
        let vals = parts.iter().map(|p| p.vals.import(&mut own)).collect();
        let diffs = parts.iter().map(|p| p.diffs.frame().import(&mut own)).collect();
        let [vals, diffs] = concat(&mut own, [vals, diffs]);
        let pairs = own.prod([vals, diffs]);
        let given = own.list_from_ends(ends, pairs).unwrap();
        let given = publish(&mut own, given).unwrap();
        copy(given.root(), &self.result, h)
    }
}

/// The rows of `container` at each of its times.
fn by_time(container: CorgiContainer) -> Vec<(Time, Updates)> {
    let times = container.times.to_vec();
    let rows = Updates { keys: container.keys, vals: container.vals, diffs: container.diffs };
    let mut at = BTreeMap::<Time, Vec<usize>>::new();
    for (i, time) in times.into_iter().enumerate() { at.entry(time).or_default().push(i); }
    if at.len() == 1 { return vec![(at.pop_first().unwrap().0, rows)]; }
    at.into_iter().map(|(time, which)| (time, rows.select(&which))).collect()
}

/// Render the steps of `used` over `input`, whose times are totally ordered.
pub(crate) fn operator<'s>(input: Collection<'s, Time, CorgiContainer>, used: Arc<Registered>) -> Collection<'s, Time, CorgiContainer> {
    let name = used.operator.name().to_owned();
    input.inner.unary_frontier(CorgiPact, &name.clone(), move |_capability, _info| {
        let mut state = used.operator.start();
        // What has arrived for each time, and the capability to answer at it.
        let mut waiting = BTreeMap::<Time, (Capability<Time>, Vec<Updates>)>::new();
        move |(input, frontier), output| {
            input.for_each(|capability, data| {
                if data.times.is_empty() { return; }
                let held = capability.retain_stamp(0);
                for (time, rows) in by_time(std::mem::take(data)) {
                    waiting.entry(time).or_insert_with_key(|time| {
                        let earlier = held.iter().find(|c| c.time().less_equal(time)).expect("an update is not before its message");
                        (earlier.delayed(time), Vec::new())
                    }).1.push(rows);
                }
            });
            while let Some(entry) = waiting.first_entry() {
                if frontier.less_equal(entry.key()) { break; }
                let (time, (capability, parts)) = entry.remove_entry();
                let changes = Updates::consolidate(parts, &used.input);
                if changes.is_empty() { continue; }
                let given = state.step(&changes);
                if let Err(e) = given.check(&used.output) { panic!("{name}: {e}"); }
                if given.is_empty() { continue; }
                let rows = given.len();
                let Updates { keys, vals, diffs } = given;
                let mut container = CorgiContainer { keys, vals, times: Times::constant(&time, 1, rows), diffs };
                output.session(&capability).give_container(&mut container);
            }
        }
    }).as_collection()
}

/// A copy of a column in `h`, which may outlive the column.
fn copy(column: Field<'_>, shape: &Shape, h: &mut Heap<'_>) -> Handle {
    match shape {
        Shape::Opaque(_) => unreachable!("data has concrete shapes"),
        Shape::Int => h.i64(column.ints().into_owned()),
        Shape::Float => h.f64(column.floats().to_vec()),
        Shape::Unit => h.unit(column.len()),
        Shape::Prod(fields) => {
            let fields: Vec<_> = fields.iter().enumerate().map(|(i, s)| copy(column.child(i).unwrap(), s, h)).collect();
            h.prod(fields)
        }
        Shape::List(element) => {
            let elements = copy(column.child(0).unwrap(), element, h);
            h.list_from_ends(column.ends().iter().map(|end| *end as usize).collect(), elements).unwrap()
        }
        Shape::Sum(lanes) => {
            let lanes = lanes.iter().enumerate().map(|(i, s)| copy(column.child(i).unwrap(), s, h)).collect();
            h.sum_from_tags(column.tags().iter().map(|tag| usize::from(*tag)).collect(), lanes).unwrap()
        }
    }
}
