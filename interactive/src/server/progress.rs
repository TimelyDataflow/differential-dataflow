//! Per-input write capabilities, per-export progress and read floors.

use super::*;

/// A time as a client writes it: its first coordinate alone when the others are zero.
pub(super) fn coordinates(time: &HostTime) -> String {
    if time.len() <= 1 { time.first().copied().unwrap_or_default().to_string() } else { format!("[{}]", time.iter().map(Coord::to_string).collect::<Vec<_>>().join(",")) }
}

pub(super) fn frontier_text<'a>(times: impl Iterator<Item = &'a HostTime>) -> String {
    let points: Vec<_> = times.collect();
    match points.as_slice() {
        [t] => coordinates(t),
        ts => format!("[{}]", ts.iter().map(|t| format!("[{}]", t.iter().map(Coord::to_string).collect::<Vec<_>>().join(","))).collect::<Vec<_>>().join(",")),
    }
}

pub(super) fn caught_up(probe: &ProbeHandle<HostTime>, point: &HostTime) -> bool {
    probe.with_frontier(|frontier| frontier.iter().all(|t| point.less_equal(t)))
}

impl Server {
    fn input(&self, prog: &str, input: &InputId) -> Result<&ServerInput, String> {
        let installed = self.programs.get(prog).ok_or_else(|| format!("no program {prog:?}"))?;
        installed.inputs.get(input).ok_or_else(|| no_input(prog, input))
    }

    /// All minimal times at which the input can still write. Empty means finished.
    pub fn write_frontier(&self, prog: &str, input: &InputId) -> Result<Antichain<HostTime>, String> {
        Ok(self.input(prog, input)?.frontier().cloned().collect())
    }

    /// The time chosen by time=now. Incomparable capabilities require an explicit time.
    pub fn input_time(&self, prog: &str, input: &InputId) -> Result<&HostTime, String> {
        let handle = self.input(prog, input)?;
        handle.time().ok_or_else(|| if handle.frontier().next().is_none() {
            format!("input {prog:?}/{input} is sealed to []")
        } else {
            format!("input {prog:?}/{input} has multiple frontier elements; supply an explicit time")
        })
    }

    /// Advance one input to a singleton frontier.
    pub fn advance_input(&mut self, prog: &str, input: &InputId, point: &HostTime) -> Result<(), String> {
        self.seal(prog, input, &Antichain::from_elem(point.clone()))
    }

    /// Lower bound on the write frontier after all preceding commands take effect.
    pub fn target(&self, trace: &str) -> Result<Antichain<HostTime>, String> {
        let name = trace.to_string();
        let output = self.outputs.get(&name).ok_or_else(|| format!("no trace {trace:?}"))?;
        let mut frontier = Antichain::new();
        self.collect_frontier(&output.owner, &mut std::collections::HashSet::new(), &mut frontier);
        Ok(frontier)
    }

    /// Advance one input to a reachable antichain. An empty frontier finishes it permanently.
    pub fn seal(&mut self, prog: &str, input: &InputId, frontier: &Antichain<HostTime>) -> Result<(), String> {
        let installed = self.programs.get_mut(prog).ok_or_else(|| format!("no program {prog:?}"))?;
        if installed.origin != Origin::Program { return Err(format!("source {prog:?} is not writable")); }
        let handle = installed.inputs.get_mut(input).ok_or_else(|| no_input(prog, input))?;
        if frontier.iter().any(|point| point.len() > handle.width || !handle.frontier().any(|t| t.less_equal(point))) {
            return Err(format!("cannot seal input {prog:?}/{input} to {} from {} at width {}", frontier_text(frontier.iter()), frontier_text(handle.frontier()), handle.width));
        }
        handle.advance_to_frontier(frontier);
        Ok(())
    }

    /// Drive each export to or beyond the meet of its input and import frontiers.
    pub fn spin(&self, worker: &mut Worker) {
        for name in self.outputs.keys() {
            let target = self.target(name).expect("published output");
            self.wait_for_frontier(worker, name, &target).expect("input frontiers fit the output width");
        }
    }

    /// Wait for this export alone to reach a point frontier. Advance all of its producers
    /// first: this does not advance imports or unrelated inputs. Collective across workers.
    pub fn wait_for(&self, worker: &mut Worker, trace: &str, point: &HostTime) -> Result<(), String> {
        let output = self.output(trace, point)?;
        while !caught_up(&output.probe, point) { worker.step_or_park(None); }
        Ok(())
    }

    /// Wait for an output to reach an antichain frontier. A widened import may remain
    /// at [s, 0] while a local input is at [s-1, e]; neither point subsumes the other.
    pub fn wait_for_frontier(&self, worker: &mut Worker, trace: &str, frontier: &Antichain<HostTime>) -> Result<(), String> {
        let output = self.outputs.get(trace).ok_or_else(|| format!("no trace {trace:?}"))?;
        if frontier.elements().iter().any(|t| t.len() > output.width) { return Err("frontier exceeds trace width".into()); }
        while output.probe.with_frontier(|f| f.iter().any(|t| !frontier.less_equal(t))) { worker.step_or_park(None); }
        Ok(())
    }

    /// Whether this worker has seen the last of an output's changes. An output that feeds back on
    /// itself may never finish, even once its inputs have.
    pub fn finished(&self, trace: &str) -> Result<bool, String> {
        Ok(self.outputs.get(trace).ok_or_else(|| format!("no trace {trace:?}"))?.probe.done())
    }

    // A conservative target derived from commanded capabilities, never worker-local probes.
    // Imports form a DAG (producers exist before consumers); the set avoids revisiting diamonds.
    pub(super) fn collect_frontier(&self, prog: &str, seen: &mut std::collections::HashSet<String>, frontier: &mut Antichain<HostTime>) {
        if !seen.insert(prog.to_string()) { return; }
        let installed = &self.programs[prog];
        for time in installed.inputs.values().flat_map(|input| input.frontier()) { frontier.insert(time.clone()); }
        for trace in &installed.imports { self.collect_frontier(&self.outputs[trace].owner, seen, frontier); }
    }

    /// Advance the published read floor, discarding distinctions before it in one published
    /// trace. Collective and monotone. It does not wait for the output: the floor may be ahead
    /// of writes, or incomparable with the write frontier, as when a wider program imports a
    /// narrower trace. Physical compaction is limited to batches already in the trace. Readers
    /// and importers retain their own holds. None releases this handle immediately.
    pub fn trim(&mut self, trace: &str, since: Option<&HostTime>) -> Result<(), String> {
        if let Some(point) = since { self.output(trace, point)?; }
        let output = self.outputs.get_mut(trace).ok_or_else(|| format!("no trace {trace:?}"))?;
        let Some(point) = since else {
            // An empty read frontier still leaves a strong handle holding the trace in memory.
            output.since = Antichain::new();
            self.traces.remove(trace);
            return Ok(());
        };
        if !output.since.less_equal(point) { return Err("compaction must advance monotonically".into()); }
        let trace = self.traces.get_mut(trace).unwrap();
        output.since = Antichain::from_elem(point.clone());
        trace.set_logical_compaction(output.since.borrow());
        // The read floor needs no batch boundary, even if it is ahead of writes.
        // A later join inherits this hold and replays up to the trace upper.
        let mut physical = Antichain::new();
        trace.read_upper(&mut physical);
        trace.set_physical_compaction(physical.borrow());
        Ok(())
    }

    /// Advance each published trace's physical hold to its upper so the trace can merge its batches.
    /// Peeks and trace feeds read through the whole trace and filter updates by time.
    /// Handles released with `trim []` have already been removed.
    pub fn follow_physical(&mut self) {
        let mut hold = Antichain::new();
        for trace in self.traces.values_mut() {
            trace.read_upper(&mut hold);
            if !PartialOrder::less_equal(&hold.borrow(), &trace.get_physical_compaction()) {
                trace.set_physical_compaction(hold.borrow());
            }
        }
    }

    /// The declared width and readable history are independent of the stored point's length.
    pub fn trace_width(&self, trace: &str) -> Option<usize> {
        self.outputs.get(trace).map(|o| o.width)
    }

    pub fn trace_since(&self, trace: &str) -> Option<&HostTime> {
        self.outputs.get(trace).and_then(|o| o.since.elements().first())
    }

    pub(super) fn output(&self, name: &str, point: &HostTime) -> Result<&Output, String> {
        let output = self.outputs.get(name).ok_or_else(|| format!("no trace {name:?}"))?;
        if point.len() > output.width { return Err(format!("point {} exceeds trace {name:?}'s width {}", coordinates(point), output.width)); }
        Ok(output)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_the_optimizer_can_share_an_explicit_arrange_with_its_input() {
        use crate::passes::Config;
        for (passes, shared) in [(Config::none(), false), (Config::default(), true)] {
            timely::execute_directly(move |worker| {
                let mut server = Server::new();
                server.set_passes(passes);
                let program = crate::lower::lower_tree(crate::parse::pipe::parse("
                    func lowest<K> { input data : (K, int); output low = data | min; }
                    feed rows : (int, int);
                    let low = rows | min;
                    let r = region { let low = ::rows | min; };
                    let f = call lowest { data = rows | negate };
                    output direct = low;
                    output copy = low | arrange;
                    output region_direct = r::low;
                    output region_copy = r::low | arrange;
                    output call_direct = f::low;
                    output call_copy = f::low | arrange;
                "));
                let plan = server.prepare_at("p", &program, host_time(0)).unwrap();
                // Installation must preserve the choice even if the server defaults change.
                server.set_passes(if shared { Config::none() } else { Config::default() });
                server.install_plan(worker, "p", &plan).unwrap();
                let trace = |name: &str| server.traces[name].trace_box_unstable();
                for prefix in ["", "region_", "call_"] {
                    let direct = trace(&format!("p::{prefix}direct"));
                    let copy = trace(&format!("p::{prefix}copy"));
                    assert_eq!(Rc::ptr_eq(&direct, &copy), shared, "{prefix}copy");
                }
            });
        }
    }

    #[test]
    fn releasing_the_last_reader_frees_the_trace_but_keeps_the_tap() {
        timely::execute_directly(|worker| {
            let mut server = Server::new();
            server.set_export_taps(true);
            let program = crate::lower::lower_tree(crate::parse::pipe::parse("feed rows : (int, ()); output x = rows;"));
            server.install(worker, "p", &program).unwrap();
            let trace = Rc::downgrade(&server.traces["p::x"].trace_box_unstable());
            server.trim("p::x", None).unwrap();
            assert!(trace.upgrade().is_none());

            server.feed("p", &"rows".into(), "42", 0).unwrap();
            server.seal("p", &"rows".into(), &Antichain::from_elem(host_time(1))).unwrap();
            server.spin(worker);
            assert!(!server.take_changes("p::x").is_empty());
        });
    }

    #[test]
    fn releasing_a_trace_keeps_existing_importers_live() {
        timely::execute_directly(|worker| {
            let mut server = Server::new();
            let program = crate::lower::lower_tree(crate::parse::pipe::parse("feed rows : (int, ()); output x = rows;"));
            server.install(worker, "p", &program).unwrap();
            let mut program = crate::lower::lower_tree(crate::parse::pipe::parse("input rows : (int, ()); output x = rows;"));
            program.bind([("rows", "p::x")]).unwrap();
            server.install(worker, "copy", &program).unwrap();

            let published = server.trace_info();
            server.trim("p::x", None).unwrap();
            assert!(server.published("p::x").is_none());
            assert_eq!(server.trace_info(), published);
            assert!(server.loads_from_trace("p::x"));
            server.trim("p::x", None).unwrap();
            assert!(server.trim("p::x", Some(&host_time(0))).is_err());
            assert!(server.install(worker, "late", &program).is_err());

            server.feed("p", &"rows".into(), "42", 0).unwrap();
            server.seal("p", &"rows".into(), &Antichain::from_elem(host_time(1))).unwrap();
            server.spin(worker);
            assert_eq!(server.snapshot(worker, "copy::x").unwrap().len(), 1);
        });
    }

    /// The trace reaches 3 while the probe is at 2 and the other input keeps the readable point at 1.
    /// Trim can allow merges up to 3 and the load must still exclude the row at 2.
    #[test]
    fn a_trim_while_the_probe_trails_the_upper_keeps_the_trace_loadable() {
        timely::execute_directly(|worker| {
            let mut server = Server::new();
            let text = "feed 0 as x_in : ((int), ()); feed 1 as y_in : ((int), ()); output x = x_in; output y = y_in;";
            let mut program = crate::lower::lower_tree(crate::parse::pipe::parse(text));
            crate::passes::optimize(&mut program);
            server.install(worker, "p", &program).unwrap();
            for input in [0, 1] { server.seal("p", &input.into(), &Antichain::from_elem(host_time(2))).unwrap(); }
            server.spin(worker);
            // The batch sealed at 3 carries this row, and reaches the probe one step after the trace.
            server.feed("p", &0.into(), "1", 2).unwrap();
            server.seal("p", &0.into(), &Antichain::from_elem(host_time(3))).unwrap();
            let mut upper = Antichain::new();
            while upper != Antichain::from_elem(host_time(3)) {
                worker.step();
                server.traces.get_mut("p::x").unwrap().read_upper(&mut upper);
            }
            let probe = server.outputs["p::x"].probe.with_frontier(|f| f.to_owned());
            assert_eq!(probe, Antichain::from_elem(host_time(2)), "the probe should trail the upper");
            server.trim("p::x", Some(&host_time(1))).unwrap();
            assert_eq!(server.traces.get_mut("p::x").unwrap().get_physical_compaction(), upper.borrow());
            server.spin(worker);
            assert_eq!(server.load(worker, "p", &1.into(), "p::x", 1), Ok(0));
        });
    }
}
