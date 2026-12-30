//! Installing a program: shapes checked, imports bound, the dataflow built, exports published.

use super::*;
use timely::progress::frontier::AntichainRef;

impl Server {
    /// Install `prog` under `name`: build its dataflow in `worker`, wiring each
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

    /// Install at an explicit import/read floor within the program’s root time.
    /// Wider imports are refused; narrower imports share their trace unchanged.
    /// New inputs start at `as_of`.
    pub fn install_at(
        &mut self, worker: &mut Worker, name: &str, prog: &st::Program,
        as_of: HostTime,
    ) -> Result<(), String> {
        let root_width = prog.root_width();
        if as_of.len() > root_width {
            return Err("root width must contain the as-of point".into());
        }
        if self.programs.contains_key(name) {
            return Err(format!("a program named {:?} is already installed", name));
        }
        // A program's outputs are published as `<name>::<output>`, so the name is one path component.
        if name.is_empty() || name.contains("::") {
            return Err(format!("a program name must be non-empty and contain no `::`, got {:?}", name));
        }
        // A diagnostic source is itself installed as a program, under its own name.
        if crate::diag::is_source(name) {
            return Err(format!("the program name {name:?} is reserved for a diagnostic source"));
        }
        prog.check_root_width(name, |key| self.source_width(key))?;
        // An input is fed from outside, so it says what it holds, as a table declares its columns.
        for imp in &prog.root.imports {
            if let (st::Source::Input(written), None) = (&imp.from, &imp.shape) {
                return Err(format!(
                    "program {:?} reads input {written} without declaring its shape; write `input {} as name : shape;`",
                    name, written.label()
                ));
            }
        }
        // Nothing below may walk the program's references until they are known to lead somewhere.
        let invalid = |problems: Vec<String>| format!("program {name:?} is not valid: {}", problems.join("; "));
        crate::validate::structure(prog).map_err(invalid)?;
        // Validate every import before installing any diagnostic source.
        for imp in &prog.root.imports {
            if let st::Source::Trace(t) = &imp.from {
                let key = t;
                if let Some(output) = self.outputs.get(key) {
                    if !output.since.less_equal(&as_of) || !self.traces.get_mut(key).unwrap().get_logical_compaction().less_equal(&as_of) {
                        return Err(format!("as-of {} is before trace {key:?}'s compaction frontier", progress::coordinates(&as_of)));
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
                    if !HostTime::from(self.diagnostics_epoch).less_equal(&as_of) {
                        return Err(format!("as-of {} is before diagnostic source {key:?}'s compaction frontier", progress::coordinates(&as_of)));
                    }
                }
            }
        }
        let published = |source: &st::Source| match source {
            st::Source::Trace(t) => self.source_shape(t),
            _ => None,
        };
        crate::validate::check(prog, &published).map_err(invalid)?;
        // Validate the submitted program before any pass can remove an invalid binding.
        // Workers have the current provider shapes and as-of. A pass panic must return
        // an install error, before creating sources or changing the server's catalog.
        let mut optimized = prog.clone();
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            crate::passes::run(&mut optimized, &published, &self.passes, &as_of, &mut |_, _, _| {});
        })).map_err(|_| format!("program {:?} panicked during preparation", name))?;
        let prog = &optimized;
        // What is rendered is what is validated: from here on nothing about the program can fail.
        let valid = crate::validate::validate(prog, &published).map_err(invalid)?;
        let output_shapes: Vec<_> = valid.outputs().map(|(export, shape)| (output_name(name, export), crate::shapes::columns(&shape))).collect();

        let import_names: Vec<String> = prog
            .root
            .imports
            .iter()
            .filter_map(|imp| match &imp.from {
                st::Source::Trace(t) => Some(t.to_string()),
                _ => None,
            })
            .collect();
        let export_names: Vec<String> = prog.root.exports.iter().map(|e| output_name(name, &e.name)).collect();
        // The passes may have removed an unread import, so install only the sources that remain.
        // Every other import was found published above.
        for key in &import_names {
            if !self.is_published(key) { self.install_diagnostics(worker, key); }
        }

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
                        st::Source::Input(label) => {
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
                            debug_assert!(trace.get_logical_compaction().less_equal(&as_of), "an import as of {as_of:?}, before its trace's compaction frontier");
                            let arranged = trace.import(scope);
                            CorgiImport::Export(Arr { arranged, since: as_of.clone() })
                        }
                        st::Source::Parent(_) => unreachable!("root import from a parent scope"),
                    })
                    .collect();

                // Each export is published as the arrangement the program built, or arranged once.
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
        for (export_name, mut trace, tap) in published {
            // The program reads its imports from `as_of`, so its outputs mean nothing before it.
            // A re-exported trace brings its producer's hold, which can be earlier: release that history.
            trace.set_logical_compaction(AntichainRef::new(std::slice::from_ref(&as_of)));
            self.outputs.insert(export_name.clone(), Output { width: root_width, owner: name.to_string(), probe: output_probes.remove(&export_name).unwrap(), since: Antichain::from_elem(as_of.clone()) });
            if let Some(tap) = tap { self.taps.insert(export_name.clone(), tap); }
            self.traces.insert(export_name, trace);
        }
        for t in &import_names {
            *self.importers.entry(t.clone()).or_insert(0) += 1;
        }
        let mut by_label: HashMap<InputId, ServerInput> = HashMap::new();
        for (label, mut handle) in inputs {
            handle.advance_to_point(&as_of);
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
