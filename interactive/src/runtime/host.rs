//! Runs [host operators](crate::operator). [`operator`] drives an operator's own steps: updates
//! wait here until their time is complete, and the state then steps through the times in order.
//! [`tag`] and [`reducer`] make its definition a reducer for DDIR's reduce.

use std::collections::BTreeMap;

use corgi::{publish, Builder, Demand, Field, Handle, Heap, HostKernel, HostOp, NumOp, Shape};
use differential_dataflow::{AsCollection, Collection};
use timely::dataflow::Scope;
use timely::dataflow::channels::pact::Pipeline;
use timely::dataflow::operators::Capability;
use timely::dataflow::operators::generic::{OutputBuilder, builder_rc::OperatorBuilder, operator::Operator as _};
use timely::order::PartialOrder;

use crate::ir::Time;
use crate::lambda::{Kernel, ReduceKernel};
use crate::operator::{Operator, Use};
use super::container::{concat, CorgiContainer, Updates};
use super::exchange::CorgiPact;
use super::times::Times;

/// What has arrived for one time: the capability to answer at it, and each input's updates.
type Waiting = (Capability<Time>, Vec<Vec<Updates>>);

/// The rows of `container` at each of its times.
fn by_time(container: CorgiContainer) -> Vec<(Time, Updates)> {
    let times = container.times.to_vec();
    let rows = Updates { keys: container.keys, vals: container.vals, diffs: container.diffs };
    let mut at = BTreeMap::<Time, Vec<usize>>::new();
    for (i, time) in times.into_iter().enumerate() { at.entry(time).or_default().push(i); }
    if at.len() == 1 { return vec![(at.pop_first().unwrap().0, rows)]; }
    at.into_iter().map(|(time, which)| (time, rows.select(&which))).collect()
}

/// Render `used` over `inputs`, whose times are totally ordered.
pub(crate) fn operator<'s>(scope: Scope<'s, Time>, inputs: Vec<Collection<'s, Time, CorgiContainer>>, used: Use) -> Collection<'s, Time, CorgiContainer> {
    let name = used.operator.name().to_owned();
    let mut builder = OperatorBuilder::new(name.clone(), scope);
    let mut handles: Vec<_> = inputs.into_iter().map(|c| builder.new_input(c.inner, CorgiPact)).collect();
    let (output, stream) = builder.new_output();
    let mut output = OutputBuilder::from(output);
    let mut state = used.operator.start();
    let inputs: Vec<_> = used.inputs.iter().map(|val| (used.key.clone(), val.clone())).collect();
    let shape = (used.key, used.output);
    let mut waiting = BTreeMap::<Time, Waiting>::new();
    builder.build(move |_capability| move |frontiers| {
        for (i, handle) in handles.iter_mut().enumerate() {
            handle.for_each(|capability, data| {
                if data.times.is_empty() { return; }
                let held = capability.retain_stamp(0);
                for (time, rows) in by_time(std::mem::take(data)) {
                    let (_, parts) = waiting.entry(time).or_insert_with_key(|time| {
                        let earlier = held.iter().find(|c| c.time().less_equal(time)).expect("an update is not before its message");
                        (earlier.delayed(time), vec![Vec::new(); inputs.len()])
                    });
                    parts[i].push(rows);
                }
            });
        }
        let mut output = output.activate();
        while let Some(entry) = waiting.first_entry() {
            if frontiers.iter().any(|f| f.less_equal(entry.key())) { break; }
            let (time, (capability, parts)) = entry.remove_entry();
            let changes: Vec<_> = parts.into_iter().zip(&inputs).map(|(parts, shape)| Updates::consolidate(parts, shape)).collect();
            if changes.iter().all(Updates::is_empty) { continue; }
            let given = state.step(&changes);
            if given.is_empty() { continue; }
            if let Err(e) = given.check(&shape) { panic!("{name}: {e}"); }
            let rows = given.len();
            let Updates { keys, vals, diffs } = given;
            let mut container = CorgiContainer { keys, vals, times: Times::constant(&time, 1, rows), diffs };
            output.session(&capability).give_container(&mut container);
        }
    });
    stream.as_collection()
}

/// The shape of the reduce's values: the value shapes of the inputs, tagged when there are several.
fn tagged(inputs: &[Shape]) -> Shape {
    if let [one] = inputs { one.clone() } else { Shape::Sum(inputs.to_vec()) }
}

/// The rows of input `i`, their values made variant `i` of the inputs' shapes.
pub(crate) fn tag(input: Collection<'_, Time, CorgiContainer>, i: usize, shapes: Vec<Shape>) -> Collection<'_, Time, CorgiContainer> {
    if shapes.len() == 1 { return input; }
    input.inner.unary(Pipeline, "HostTag", move |_, _| move |input, output| {
        input.for_each(|cap, data| {
            let mut data = std::mem::take(data);
            let mut h = Heap::new();
            let vals = data.vals.import(&mut h);
            let tags = vec![i; h.rows(&vals)];
            let mut vals = Some(vals);
            let lanes = shapes.iter().enumerate().map(|(j, s)| if i == j { vals.take().unwrap() } else { h.empty_for(s) }).collect();
            let sum = h.sum_from_tags(tags, lanes).unwrap();
            let sum = publish(&mut h, sum).unwrap();
            drop(h);
            data.vals = sum;
            output.session(&cap).give_container(&mut data);
        });
    }).as_collection()
}

/// The operator's definition as a reducer over the tagged values.
pub(crate) fn reducer(used: Use) -> ReduceKernel {
    let list = |val: Shape| Shape::List(Box::new(Shape::Prod(vec![val, Shape::Int])));
    let input = Shape::Prod(vec![used.key.clone(), list(tagged(&used.inputs))]);
    let kernel = Definition { input: input.clone(), output: list(used.output.clone()), value: (used.key, used.output), inputs: used.inputs, operator: used.operator };
    let mut b = Builder::<NumOp>::default();
    let x = b.input();
    let out = b.add(NumOp::Host(HostOp(std::sync::Arc::new(kernel))), vec![x]);
    ReduceKernel { kernel: Kernel { graph: b.finish(out), input, reads: Demand::All }, limit: None, diff: Shape::Int, project_values: false }
}

/// `HostOperator::reduce`, from each key and its tagged values.
struct Definition {
    input: Shape,
    output: Shape,
    /// The key and value shapes of the output.
    value: (Shape, Shape),
    inputs: Vec<Shape>,
    operator: Operator,
}

impl HostKernel for Definition {
    fn name(&self) -> &str { self.operator.name() }
    fn input(&self) -> &Shape { &self.input }
    fn output(&self) -> &Shape { &self.output }
    fn eval(&self, h: &mut Heap<'_>, x: Handle) -> Handle {
        let (keys, lists) = h.unpair(x);
        let lists = publish(h, lists).unwrap();
        let keys = publish(h, keys).unwrap();
        let (vals, diffs) = (lists.root().child(0).unwrap().child(0).unwrap(), lists.root().child(0).unwrap().child(1).unwrap().ints());
        // Where each input's values are. A variant holds its values in the order of their tags.
        let tags = if self.inputs.len() == 1 { vec![0; vals.len()].into() } else { vals.tags() };
        let columns: Vec<_> = (0..self.inputs.len()).map(|i| {
            let mut h = Heap::new();
            let column = if self.inputs.len() == 1 { vals } else { vals.child(i).unwrap() }.import(&mut h);
            publish(&mut h, column).unwrap()
        }).collect();
        let mut next = vec![0; self.inputs.len()];
        let (mut start, mut ends, mut total, mut parts) = (0, Vec::new(), 0, Vec::new());
        for (key, end) in lists.root().ends().iter().map(|end| *end as usize).enumerate() {
            let mut own = vec![Vec::new(); self.inputs.len()];
            for row in start..end { own[usize::from(tags[row])].push(diffs[row]); }
            start = end;
            let inputs: Vec<_> = own.into_iter().enumerate().map(|(i, diffs)| {
                let from = next[i];
                next[i] += diffs.len();
                let mut h = Heap::new();
                let (keys, vals) = (keys.import(&mut h), columns[i].import(&mut h));
                let (keys, vals) = (h.gather_rows(&keys, &vec![key; diffs.len()]), h.gather_rows(&vals, &(from..from + diffs.len()).collect::<Vec<_>>()));
                Updates { keys: publish(&mut h, keys).unwrap(), vals: publish(&mut h, vals).unwrap(), diffs: diffs.into() }
            }).collect();
            let (vals, diffs) = self.operator.reduce(&inputs);
            let own = vals.root().shape();
            assert!(vals.len() == diffs.len() && own == self.value.1, "{}: reduce gave {} values of shape {own} and {} diffs, declared as {}", self.name(), vals.len(), diffs.len(), self.value.1);
            total += diffs.len();
            ends.push(total);
            parts.push((vals, diffs));
        }
        let mut own = Heap::new();
        let vals = parts.iter().map(|p| p.0.import(&mut own)).collect();
        let diffs = parts.iter().map(|p| p.1.frame().import(&mut own)).collect();
        let [vals, diffs] = concat(&mut own, [vals, diffs]);
        let pairs = own.prod([vals, diffs]);
        let given = own.list_from_ends(ends, pairs).unwrap();
        let given = publish(&mut own, given).unwrap();
        copy(given.root(), &self.output, h)
    }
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
