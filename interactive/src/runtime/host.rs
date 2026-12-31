//! The driver of a [host operator](crate::operator): updates wait here until their time is
//! complete, and the operator's state then steps through the times in order.

use std::collections::BTreeMap;

use differential_dataflow::{AsCollection, Collection};
use timely::dataflow::Scope;
use timely::dataflow::operators::Capability;
use timely::dataflow::operators::generic::{OutputBuilder, builder_rc::OperatorBuilder};
use timely::order::PartialOrder;

use crate::ir::Time;
use crate::operator::Use;
use super::container::{CorgiContainer, Updates};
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
    let mut waiting = BTreeMap::<Time, Waiting>::new();
    builder.build(move |_capability| move |frontiers| {
        for (i, handle) in handles.iter_mut().enumerate() {
            handle.for_each(|capability, data| {
                if data.times.is_empty() { return; }
                let held = capability.retain_stamp(0);
                for (time, rows) in by_time(std::mem::take(data)) {
                    let (_, parts) = waiting.entry(time).or_insert_with_key(|time| {
                        let earlier = held.iter().find(|c| c.time().less_equal(time)).expect("an update is not before its message");
                        (earlier.delayed(time), vec![Vec::new(); used.inputs.len()])
                    });
                    parts[i].push(rows);
                }
            });
        }
        let mut output = output.activate();
        while let Some(entry) = waiting.first_entry() {
            if frontiers.iter().any(|f| f.less_equal(entry.key())) { break; }
            let (time, (capability, parts)) = entry.remove_entry();
            let changes: Vec<_> = parts.into_iter().zip(&used.inputs).map(|(parts, shape)| Updates::consolidate(parts, shape)).collect();
            if changes.iter().all(Updates::is_empty) { continue; }
            let Updates { keys, vals, diffs } = state.step(&changes);
            let rows = diffs.len();
            if rows == 0 { continue; }
            assert!(keys.len() == rows && vals.len() == rows, "{name}: an output of {} keys, {} values and {rows} diffs", keys.len(), vals.len());
            let shape = (keys.root().shape(), vals.root().shape());
            assert!(shape == used.output, "{name}: an output of shape ({}, {}), declared as ({}, {})", shape.0, shape.1, used.output.0, used.output.1);
            let mut container = CorgiContainer { keys, vals, times: Times::constant(&time, 1, rows), diffs };
            output.session(&capability).give_container(&mut container);
        }
    });
    stream.as_collection()
}
