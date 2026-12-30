//! Reading published traces: snapshots, keyed peeks, and export taps' change streams.

use crate::level::Level;
use crate::runtime::times::Times;
use super::*;

impl Server {
    /// Read this worker's share of a trace with at most one time coordinate directly from its batches.
    /// Consolidate at its latest readable point using the same read checks as [`Server::snapshot`].
    pub(crate) fn snapshot_local(&self, worker: &mut Worker, name: &str) -> Result<Updates, String> {
        use differential_dataflow::trace::TraceReader;
        let point = self.latest_readable(name)?;
        let Some(point) = point else { return Ok(Updates::consolidate(Vec::new(), &self.outputs[name].shape)); };
        self.readable(name, &point)?;
        let output = &self.outputs[name];
        // The seal is shared, but probes can lag on different workers.
        while output.probe.less_equal(&point) { worker.step_or_park(None); }
        let mut trace = self.traces[name].clone();
        // The probe establishes completeness at point, but can fall inside a batch
        // already committed to the trace. Read all batches and filter by time.
        let batches = trace.batches_through(Antichain::new().borrow()).ok_or_else(|| format!("trace {name:?} has no readable cut"))?;
        let parts = crate::backend::corgi::batch_containers(batches)
            .into_iter()
            .map(|HostContainer { keys, vals, times, diffs }| {
                let part = Updates { keys, vals, diffs };
                let before = times.through(&point);
                if before.len() == part.len() { part } else { part.select(&before) }
            })
            .collect();
        Ok(Updates::consolidate(parts, &output.shape))
    }

    /// Return the latest complete, retained snapshot, consolidated on worker 0.
    /// Programs wider than one coordinate must name a point with [`Server::snapshot_as_of`].
    pub fn snapshot(&mut self, worker: &mut Worker, name: &str) -> Result<Updates, String> {
        self.peek(worker, name, None)
    }

    /// Accumulate updates <= `point`. Refuses points not closed by the program's input and
    /// import frontiers. Collective across workers; drains work already issued by the caller.
    pub fn snapshot_as_of(&mut self, worker: &mut Worker, name: &str, point: &HostTime) -> Result<Updates, String> {
        self.peek_as_of(worker, name, None, point)
    }

    /// Read the latest complete snapshot, optionally looking up one key in the arrangement.
    pub fn peek(&mut self, worker: &mut Worker, name: &str, key: Option<&str>) -> Result<Updates, String> {
        let point = self.latest_readable(name)?;
        self.read_snapshot(worker, name, key, point.as_ref())
    }

    /// Read at an explicit point, with the same progress and history rules for keyed and full reads.
    pub fn peek_as_of(&mut self, worker: &mut Worker, name: &str, key: Option<&str>, point: &HostTime) -> Result<Updates, String> {
        self.read_snapshot(worker, name, key, Some(point))
    }

    fn read_snapshot(&mut self, worker: &mut Worker, name: &str, key: Option<&str>, point: Option<&HostTime>) -> Result<Updates, String> {
        use timely::dataflow::operators::Probe;
        use timely::dataflow::operators::generic::Operator;

        if let Some(point) = point { self.readable(name, point)?; }
        let shape = self.outputs[name].shape.clone();
        // Parse on every worker before building the collective dataflow.
        let request = key.map(|text| {
            let mut decoder = crate::runtime::feed::FeedDecoder::new(&shape.0, &corgi::Shape::Unit);
            decoder.push(text, None, 1).map(|()| decoder.finish())
        }).transpose()?;
        let Some(point) = point else { return Ok(Updates::consolidate(Vec::new(), &shape)); };
        let mut published = self.published(name).expect("validated snapshot trace");
        let as_of = self.trace_since(name).expect("point is readable").clone();
        let level = Level::root(self.outputs[name].width);
        let parts: Rc<RefCell<Vec<Updates>>> = Rc::new(RefCell::new(Vec::new()));
        let parts_in = parts.clone();
        let mut probe = ProbeHandle::new();
        let id = worker.next_dataflow_index();
        host_dataflow(worker, |scope| {
            let point = point.clone();
            // The dataflow is dropped once drained, which releases the import.
            let containers = if let Some(request) = request {
                published.lookup(scope, request, &point, level, &shape)
            } else {
                published.import_containers(scope, "SnapshotImport", as_of).0
            };
            containers
                .inner
                .unary::<timely::container::CapacityContainerBuilder<HostContainer>, _, _, _>(crate::runtime::exchange::GatherPact, "Snapshot", move |_, _| {
                    move |input, _output| {
                        input.for_each(|_cap, data| {
                            let HostContainer { keys, vals, times, diffs } = std::mem::take(data);
                            let part = Updates { keys, vals, diffs };
                            let before = times.through(&point);
                            parts_in.borrow_mut().push(if before.len() == part.len() { part } else { part.select(&before) });
                        });
                    }
                })
                .probe_with(&mut probe);
        });
        while probe.less_equal(point) {
            // `readable` established that no future command is needed to close this point.
            // Drain the import and gather, including remote data and already-issued progress.
            worker.step_or_park(None);
        }
        worker.drop_dataflow(id);
        let parts = std::mem::take(&mut *parts.borrow_mut());
        Ok(Updates::consolidate(parts, &shape))
    }

    /// Most recent complete, retained point under the commanded input frontiers.
    pub fn latest_readable(&self, name: &str) -> Result<Option<HostTime>, String> {
        let output = self.outputs.get(name).ok_or_else(|| format!("no trace {name:?}"))?;
        let since = self.trace_since(name).ok_or_else(|| format!("trace {name:?} has released its history"))?;
        if output.width > 1 {
            return Err(format!("trace {name:?} has root width {}; name a point with snapshot_as_of or peek_as_of", output.width));
        }
        let frontier = self.target(name)?;
        let Some(upper) = frontier.elements().first() else {
            // With no future writes, the greatest point is the tuple of coordinate maxima.
            return Ok(Some(HostTime::new(smallvec::smallvec![Coord::MAX; output.width])));
        };
        let Some(&epoch) = upper.first() else { return Ok(None); };
        // A program that imports other traces starts where they are read from, and has
        // nothing complete to read until its own inputs have moved past that.
        let latest = HostTime::from(epoch.predecessor());
        Ok(since.less_equal(&latest).then_some(latest))
    }

    fn readable(&self, name: &str, point: &HostTime) -> Result<(), String> {
        let output = self.output(name, point)?;
        let since = self.trace_since(name);
        if !since.is_some_and(|since| since.less_equal(point)) { return Err(format!("point {} is before trace {name:?}'s read floor {}", progress::coordinates(point), progress::frontier_text(since.into_iter()))); }
        // Commanded capabilities are identical across workers. A local probe alone can lag
        // on some workers, causing them to refuse while others enter the collective gather.
        let mut frontier = Antichain::new();
        self.collect_frontier(&output.owner, &mut std::collections::HashSet::new(), &mut frontier);
        if frontier.less_equal(point) {
            return Err(format!("trace {name:?} is not closed at {}: input/import frontier {}; advance its inputs and imports before reading", progress::coordinates(point), progress::frontier_text(frontier.iter())));
        }
        Ok(())
    }

    /// The changes to export `name` that this worker's share of its arrangement has produced
    /// since the last call, one container per chunk (with [`Server::set_export_taps`]). Each worker
    /// drains its own.
    pub fn take_changes(&mut self, name: &str) -> Vec<HostContainer> {
        match self.outputs.get(name).and_then(|output| output.tap.as_ref()) {
            Some(tap) => crate::backend::corgi::batch_containers(std::mem::take(&mut *tap.borrow_mut())),
            None => Vec::new(),
        }
    }
}

impl Published {
    /// Join one request at `point` against this arrangement. A match at time `t` emerges
    /// at the join of `t` and `point`, so the snapshot includes it exactly when `t <= point`.
    fn lookup<'s>(
        &mut self,
        scope: timely::dataflow::Scope<'s, HostTime>,
        request: Updates,
        point: &HostTime,
        level: Level,
        shape: &ColumnShapes,
    ) -> differential_dataflow::Collection<'s, HostTime, HostContainer> {
        use crate::backend::{Backend, corgi::{Arr, CorgiBackend}};
        use differential_dataflow::AsCollection;
        use timely::container::CapacityContainerBuilder;
        use timely::dataflow::operators::generic::operator::source;

        let Updates { keys, vals, diffs } = request;
        let row = HostContainer { keys, vals, times: Times::constant(point, level.width(), 1), diffs };
        let stream = source::<_, CapacityContainerBuilder<HostContainer>, _, _>(scope, "PeekKey", |cap, _| {
            let mut request = (scope.worker().index() == 0).then_some((cap, row));
            move |output| {
                if let Some((cap, mut row)) = request.take() {
                    output.session(&cap).give_container(&mut row);
                }
            }
        });
        let keys = CorgiBackend::arrange(stream.as_collection(), level);
        let target = Arr { arranged: self.0.import_named(scope, "PeekImport"), since: point.clone() };
        let project = crate::ir::Lambda::new("let (k, (_, v)) = input in (k, v)".into(), &corgi::Scope::default());
        let project = crate::lambda::join_kernel(&project, [shape.0.clone(), corgi::Shape::Unit, shape.1.clone()]).expect("a rearrangement types at any shape");
        CorgiBackend::join(keys, target, project, level)
    }
}
