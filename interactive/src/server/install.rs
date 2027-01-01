//! Installing a program: shapes checked, imports bound, the dataflow built, exports published.

use std::borrow::Cow;
use super::*;

/// A chosen program and the read floor its rewrites may assume.
/// The plan holds no traces.
/// Installation checks the current catalog at this same floor.
#[derive(Debug)]
pub struct InstallPlan<'a> {
    program: Cow<'a, st::Program>,
    as_of: HostTime,
}

impl<'a> InstallPlan<'a> {
    /// Choose a program directly, without running any passes.
    pub fn new(program: &'a st::Program, as_of: HostTime) -> Self {
        Self { program: Cow::Borrowed(program), as_of }
    }

    /// The program that installation will render.
    pub fn program(&self) -> &st::Program { &self.program }

    /// The time at which imports are read and new feeds start.
    pub fn as_of(&self) -> &HostTime { &self.as_of }
}

impl Server {
    /// Prepare and install `prog` under `name`: build its dataflow in `worker`, wiring each
    /// root `Source::Trace` to a registered trace and registering each output's
    /// trace for later imports, as `<name>::<output>` (see [`output_name`]). New
    /// inputs start at the join of their imports’ read floors, or at zero for a
    /// program with no imports.
    ///
    /// Diagnostic imports are installed on demand. Other imports need a published trace.
    pub fn install(&mut self, worker: &mut Worker, name: &str, prog: &st::Program) -> Result<(), String> {
        self.install_at(worker, name, prog, self.install_read_floor(prog))
    }

    /// Join the retained read floors of the program's imports. A new diagnostic
    /// source starts at its next sample time. With no imports the floor is zero.
    /// Installation separately validates that each named trace can be imported.
    pub fn install_read_floor(&self, prog: &st::Program) -> HostTime {
        let mut floor = host_time(0);
        for imp in &prog.root.imports {
            if let st::Source::Trace(name) = &imp.from {
                if let Some(since) = self.trace_since(name) {
                    floor = floor.join(since);
                } else if !self.is_published(name) && crate::diag::is_source(name) {
                    floor = floor.join(&HostTime::from(self.diagnostics_epoch));
                }
            }
        }
        floor
    }

    /// Prepare and install at an explicit import/read floor within the program’s root time.
    /// Wider imports are refused; narrower imports share their trace unchanged.
    /// New inputs start at `as_of`.
    pub fn install_at(
        &mut self, worker: &mut Worker, name: &str, prog: &st::Program,
        as_of: HostTime,
    ) -> Result<(), String> {
        let plan = if self.passes == crate::passes::Config::none() {
            InstallPlan::new(prog, as_of)
        } else {
            self.prepare_at(name, prog, as_of)?
        };
        self.install_plan(worker, name, &plan)
    }

    /// Check a bound program and apply the configured passes without creating a dataflow.
    /// Use [`Server::install_read_floor`] for the floor that [`Server::install`] would use.
    /// The plan records any trace shapes inferred from the catalog.
    /// Preparation reserves neither the name nor the traces.
    pub fn prepare_at<'a>(&mut self, name: &str, prog: &'a st::Program, as_of: HostTime) -> Result<InstallPlan<'a>, String> {
        self.preflight(name, prog, &as_of)?;
        // Validate the submitted program before any pass can remove an invalid binding.
        let published = |source: &st::Source| self.published_shape(source);
        let imports = crate::validate::check(prog, &published).map_err(|e| invalid(name, e))?.imports;
        let mut plan = InstallPlan::new(prog, as_of);
        // Rewrites can depend on a trace's shape even when the submitted IR omits it.
        // Keep that assumption for installation if the producer is replaced.
        for (i, shape) in imports.into_iter().enumerate() {
            if prog.root.imports[i].shape.is_none() {
                plan.program.to_mut().root.imports[i].shape = shape.map(|s| s.row);
            }
        }
        if self.passes != crate::passes::Config::none() {
            // Workers have the current provider shapes and as-of. A pass panic must return
            // an install error, before creating sources or changing the server's catalog.
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                crate::passes::run(plan.program.to_mut(), &published, &self.passes, &plan.as_of, &mut |_, _, _| {});
            })).map_err(|_| format!("program {:?} panicked during preparation", name))?;
        }
        Ok(plan)
    }

    fn published_shape(&self, source: &st::Source) -> Option<st::RowShape> {
        match source {
            st::Source::Trace(t) => self.source_shape(t),
            _ => None,
        }
    }

    fn preflight(&mut self, name: &str, prog: &st::Program, as_of: &HostTime) -> Result<(), String> {
        if as_of.len() > prog.root_width() {
            return Err("root width must contain the as-of point".into());
        }
        if self.programs.contains_key(name) {
            return Err(format!("a program named {:?} is already installed", name));
        }
        // A program's outputs are published as `<name>::<output>`, so the name is one path component.
        if name.is_empty() || name.contains("::") {
            return Err(format!("a program name must be non-empty and contain no `::`, got {:?}", name));
        }
        prog.check_root_width(name, |key| self.source_width(key))?;
        // A feed receives rows from outside, so it says what it holds, as a table declares its columns.
        for imp in &prog.root.imports {
            if let (st::Source::Feed(written), None) = (&imp.from, &imp.shape) {
                return Err(format!(
                    "program {:?} reads input {written} without declaring its shape; write `feed {} as name : shape;`",
                    name, written.label()
                ));
            }
        }
        // Validate every import before installing any diagnostic source.
        for imp in &prog.root.imports {
            if let st::Source::Trace(t) = &imp.from {
                let key = t;
                if let Some(output) = self.outputs.get(key) {
                    if !output.since.less_equal(as_of) || !self.traces.get_mut(key).unwrap().get_logical_compaction().less_equal(as_of) {
                        return Err(format!("as-of {} is before trace {key:?}'s compaction frontier", progress::coordinates(as_of)));
                    }
                } else {
                    if crate::diag::is_source(key) && self.diagnostics.is_none() {
                        return Err(format!(
                            "program {:?} binds input {:?} to {:?}, but diagnostics are off; start the server with DDIR_DIAGNOSTICS=1",
                            name, imp.name, t
                        ));
                    }
                    if !crate::diag::is_source(key) {
                        return Err(format!(
                            "program {:?} binds input {:?} to unknown trace {:?}; install its producer first",
                            name, imp.name, t
                        ));
                    }
                    if !HostTime::from(self.diagnostics_epoch).less_equal(as_of) {
                        return Err(format!("as-of {} is before diagnostic source {key:?}'s compaction frontier", progress::coordinates(as_of)));
                    }
                }
            }
        }
        Ok(())
    }

    /// Install the exact program at its chosen read floor, regardless of the current pass settings.
    /// Use [`InstallPlan::new`] to supply an authored plan or [`Server::prepare_at`] to apply passes first.
    pub fn install_plan(&mut self, worker: &mut Worker, name: &str, plan: &InstallPlan<'_>) -> Result<(), String> {
        let (prog, as_of) = (plan.program(), plan.as_of());
        let root_width = prog.root_width();
        self.preflight(name, prog, as_of)?;
        // What is rendered is what is validated: from here on nothing about the program can fail.
        let valid = crate::validate::validate(prog, &|s| self.published_shape(s)).map_err(|e| invalid(name, e))?;
        let output_shapes: Vec<_> = valid.outputs().map(|(export, shape)| (output_name(name, export), crate::shapes::columns(&shape))).collect();
        // Count each importing program once, even if it reads a trace through several inputs.
        let mut seen = std::collections::HashSet::new();
        let mut import_names = Vec::new();
        for imp in &prog.root.imports {
            let st::Source::Trace(key) = &imp.from else { continue };
            if !seen.insert(key) { continue; }
            if !self.is_published(key) { self.install_diagnostics(worker, key); }
            import_names.push(key.clone());
        }
        let export_names: Vec<String> = prog.root.exports.iter().map(|e| output_name(name, &e.name)).collect();

        let mut output_probes = HashMap::new();
        let root = &prog.root;
        let tapped = self.export_taps;
        let traces = &mut self.traces;

        // The id this dataflow will get; captured so `drop` can remove it.
        let dataflow_id = worker.next_dataflow_index();
        if let Some(diagnostics) = &self.diagnostics {
            diagnostics.borrow_mut().note_dataflow(dataflow_id, name);
        }

        #[allow(clippy::type_complexity)]
        let (published, inputs): (Vec<(String, crate::backend::corgi::ExportTrace, Option<crate::backend::corgi::ExportTap>)>, Vec<(InputId, ServerInput)>) =
            host_dataflow(worker, |scope| {
                use timely::dataflow::operators::core::UnorderedInput as _;
                use timely::dataflow::operators::Probe;
                use differential_dataflow::AsCollection;
                use crate::backend::corgi::{Arr, CorgiImport};
                let mut inputs: Vec<(InputId, ServerInput)> = Vec::new();

                // Writable inputs supply updates. A trace binding always supplies the
                // producer's index, including when some readers also need updates.
                let imports: Vec<CorgiImport> = root
                    .imports
                    .iter()
                    .map(|imp| match &imp.from {
                        st::Source::Feed(label) => {
                            let (handle, stream) = scope.new_unordered_input::<timely::container::CapacityContainerBuilder<InputContainer>>();
                            let shape = imp.shape.clone().expect("an input declares its shape (checked above)");
                            let shape = crate::shapes::columns(&shape);
                            let input = ServerInput::new(handle, shape, root_width);
                            inputs.push((label.clone(), input));
                            CorgiImport::Columns(stream.as_collection())
                        }
                        st::Source::Trace(t) => {
                            // The first binding point: resolve a named trace by importing it, as
                            // of the program's start.
                            let key = t;
                            let trace = traces.get_mut(key).expect("validated above");
                            debug_assert!(trace.get_logical_compaction().less_equal(as_of), "an import as of {as_of:?}, before its trace's compaction frontier");
                            let arranged = trace.import(scope);
                            CorgiImport::Export(Arr { arranged, since: as_of.clone() })
                        }
                        st::Source::Input(_) | st::Source::Parent(_) => unreachable!("validated root imports"),
                    })
                    .collect();

                // Each export is published as the arrangement the program names.
                let exports = crate::backend::corgi::render_program(valid, scope, imports);
                let published: Vec<_> = root
                    .exports
                    .iter()
                    .zip(exports)
                    .map(|(e, arranged)| {
                        let tap: Option<crate::backend::corgi::ExportTap> = tapped.then(Default::default);
                        let stream = match &tap {
                            Some(t) => crate::backend::corgi::tap_export(&arranged, t.clone()),
                            None => arranged.stream.clone(),
                        };
                        let probe = ProbeHandle::new();
                        stream.probe_with(&probe);
                        let published = output_name(name, &e.name);
                        output_probes.insert(published.clone(), probe);
                        (published, arranged.trace, tap)
                    })
                    .collect();

                (published, inputs)
            });

        self.shapes.extend(output_shapes);
        for (export_name, trace, tap) in published {
            self.outputs.insert(export_name.clone(), Output { width: root_width, owner: name.to_string(), probe: output_probes.remove(&export_name).unwrap(), since: Antichain::from_elem(as_of.clone()) });
            if let Some(tap) = tap { self.taps.insert(export_name.clone(), tap); }
            self.traces.insert(export_name, trace);
        }
        for t in &import_names {
            *self.importers.entry(t.clone()).or_insert(0) += 1;
        }
        let mut by_label: HashMap<InputId, ServerInput> = HashMap::new();
        for (label, mut handle) in inputs {
            handle.advance_to_point(as_of);
            by_label.insert(label, handle);
        }
        self.programs.insert(
            name.to_string(),
            Installed {
                inputs: by_label,
                imports: import_names,
                exports: export_names,
                dataflow_id,
                origin: Origin::Program,
            },
        );
        Ok(())
    }
}

fn invalid(name: &str, problems: Vec<String>) -> String {
    format!("program {name:?} is not valid: {}", problems.join("; "))
}
