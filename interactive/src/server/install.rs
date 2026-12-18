//! Installing a program: shapes checked, imports bound, the dataflow built, exports published.

use super::*;

impl Server {
    /// Install `prog` under `name`: build its dataflow in `worker`, wiring each
    /// root `Source::Trace` to a registered trace and registering each output's
    /// trace for later imports, as `<name>::<output>` (see [`output_name`]). New
    /// inputs start at the join of their imports’ read floors, or at zero for a
    /// program with no imports.
    ///
    /// Diagnostic imports are installed on demand. Other imports need a published trace.
    pub fn install(&mut self, worker: &mut Worker, name: &str, prog: &st::Program) -> Result<(), String> {
        self.install_with_width(worker, name, prog, 1)
    }

    /// Install with this many root coordinates, starting at the imports’ read floors.
    pub fn install_with_width(&mut self, worker: &mut Worker, name: &str, prog: &st::Program, width: usize) -> Result<(), String> {
        self.install_with_root(worker, name, prog, width, self.install_read_floor(prog))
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
                    floor = floor.join(&host_time(self.diagnostics_epoch));
                }
            }
        }
        floor
    }

    /// Check the root time requirements shared by planning and installation.
    /// A trace can have more coordinates than its current read floor.
    pub fn check_root_width(&self, name: &str, prog: &st::Program, root_width: usize) -> Result<(), String> {
        // A feedback variable at the root is not a loop: at each time t it holds what its `set`
        // held at t - 1, so a program can carry state from one time to the next. The step is
        // defined only when the root time has one coordinate.
        if let Some(var) = prog.root.root_feedback() {
            if root_width != 1 {
                return Err(format!(
                    "program {:?} has feedback variable `{}` at its root; a root variable steps a scalar time, and this root time has width {root_width}",
                    name, var.name
                ));
            }
        }
        for imp in &prog.root.imports {
            let st::Source::Trace(key) = &imp.from else { continue };
            if let Some(width) = self.trace_width(key).filter(|&width| width > root_width) {
                return Err(format!("cannot import trace {key:?} of width {width} into width {root_width}"));
            }
        }
        Ok(())
    }

    /// Install with `root_width` root coordinates and an explicit import/read floor.
    /// Wider imports are refused; narrower imports share their trace unchanged.
    /// New inputs start at `as_of`.
    pub fn install_with_root(
        &mut self, worker: &mut Worker, name: &str, prog: &st::Program,
        root_width: usize, as_of: HostTime,
    ) -> Result<(), String> {
        if root_width == 0 || as_of.len() > root_width {
            return Err("root width must be positive and contain the as-of point".into());
        }
        if self.programs.contains_key(name) {
            return Err(format!("a program named {:?} is already installed", name));
        }
        // A program's outputs are published as `<name>::<output>`, so the name is one path component.
        if name.is_empty() || name.contains("::") {
            return Err(format!("a program name must be non-empty and contain no `::`, got {:?}", name));
        }
        // Each output is published under its own name. The language refuses two outputs of one
        // name, but a program built as IR, such as an explanation, may not.
        let mut outputs = std::collections::HashSet::new();
        if let Some(e) = prog.root.exports.iter().find(|e| !outputs.insert(&e.name)) {
            return Err(format!("program {name:?} has two outputs named {:?}", e.name));
        }
        self.check_root_width(name, prog, root_width)?;
        // An input is fed from outside, so it says what it holds, as a table declares its columns.
        for imp in &prog.root.imports {
            if let (st::Source::Input(written), None) = (&imp.from, &imp.shape) {
                return Err(format!(
                    "program {:?} reads input {written} without declaring its shape; write `input {written} : (key, val)`",
                    name
                ));
            }
        }
        // Validate every import before installing any diagnostic source.
        let mut diagnostics = Vec::new();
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
                    if !host_time(self.diagnostics_epoch).less_equal(&as_of) {
                        return Err(format!("as-of {} is before diagnostic source {key:?}'s compaction frontier", progress::coordinates(&as_of)));
                    }
                    diagnostics.push(key.clone());
                }
            }
        }
        self.check_program(name, prog, root_width)?;
        // Validate the submitted program before any pass can remove an invalid binding.
        // Workers have the current provider shapes and as-of. A pass panic must return
        // an install error, before creating sources or changing the server's catalog.
        let mut optimized = prog.clone();
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            crate::passes::run(&mut optimized, &|source| match source {
                st::Source::Trace(t) => self.source_shape(t),
                _ => None,
            }, &self.passes, &as_of, root_width, &mut |_, _, _| {});
        })).map_err(|_| format!("program {:?} panicked during preparation", name))?;
        let prog = &optimized;
        let (scope_shapes, export_shapes) = self.check_program(name, prog, root_width)?;
        for key in diagnostics {
            if !self.is_published(&key) { self.install_diagnostics(worker, &key); }
        }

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
                let exports = crate::backend::corgi::render_program(root, scope, imports, &scope_shapes, root_width);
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

        for (export_name, shape) in export_shapes {
            self.shapes.insert(output_name(name, &export_name), shape);
        }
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

    /// Check index inputs and infer the shapes of `prog`'s collections, before anything is installed. An imported trace
    /// takes the shape it is published at; a declared import must match it. Returns the shapes,
    /// for rendering, and the shape of each export; or the conflicts that leave the program
    /// without meaning, or the collections whose shape nothing determines.
    fn check_program(&self, name: &str, prog: &st::Program, root_width: usize) -> Result<(crate::shapes::ScopeShapes, Vec<(String, RowShape)>), String> {
        prog.root.check_indexes(None)?;
        let published = |t: &str| self.source_shape(t);
        for imp in &prog.root.imports {
            if let (st::Source::Trace(t), Some(declared)) = (&imp.from, &imp.shape) {
                if let Some(shape) = published(t) {
                    if shape != *declared {
                        return Err(format!(
                            "program {:?} declares input {:?}, bound to {:?}, as {} but it is published as {}",
                            name, imp.name, t, fmt_shape(declared), fmt_shape(&shape)
                        ));
                    }
                }
            }
        }
        let (shapes, problems) = crate::shapes::infer(prog, &|src| match src {
            st::Source::Trace(t) => published(t),
            _ => None,
        }, root_width);
        if !problems.conflicts.is_empty() {
            return Err(format!("program {:?} has conflicting shapes: {}", name, problems.conflicts.join("; ")));
        }
        if !problems.unknown.is_empty() {
            return Err(format!("program {:?} has collections without a shape: {}", name, problems.unknown.join("; ")));
        }
        // Inference also serves abstract programs. Rendering requires data layouts.
        fn concrete(s: &crate::shapes::ScopeShapes) -> bool {
            use crate::shapes::ItemShapes;
            s.imports.iter().chain(&s.vars).flatten().all(|row| row.key.is_concrete() && row.val.is_concrete())
                && s.items.iter().all(|item| match item {
                    ItemShapes::Sub(child) => concrete(child),
                    ItemShapes::Op(_) => true,
                })
        }
        if !concrete(&shapes) {
            return Err(format!("program {name:?} needs concrete shapes before installation"));
        }
        let exports = prog.root.exports.iter().zip(&shapes.exports)
            .map(|(e, s)| {
                let c = s.as_ref().expect("every collection has a shape (checked above)");
                (e.name.clone(), (c.key.clone(), c.val.clone()))
            })
            .collect();
        Ok((shapes, exports))
    }
}
