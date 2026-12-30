//! A live, multi-worker DDIR server.
//!
//! Hosts a long-running timely worker group into which interpreted DDIR
//! programs are *installed* one at a time, and lets them share results by name.
//! An install parses, lowers, and renders a [`crate::scope_ir::Program`]
//! against a live registry of shared traces.
//!
//! # Typed commands
//!
//! The server executes a [`Command`] — already parsed, lowered, and validated.
//! Programs are parsed *off the worker threads* (on the intake side) and shipped
//! here as `scope_ir::Program`s; a malformed program is rejected before it ever
//! reaches a worker. Every input declares its shape, and data is checked at it
//! before anything is staged: a feed or load of rows of another shape is
//! refused, as is an import or binding of a trace published at another shape.
//! There is no per-program failure isolation: a panic inside a dataflow operator
//! can take down the shared server, disconnecting other clients. [`Command`]
//! is serializable so worker 0 can broadcast one ordered command stream to the
//! whole worker group.
//!
//! # The two binding points
//!
//! The named-trace IR (an input bound to a trace, and `output y`) flows through parse → lower
//! → `scope_ir`. The server resolves both ends:
//!
//! - **`Source::Trace(name)`** — import the registered trace into the new
//!   dataflow, as the producer's arrangement or as a root collection. A load's binding
//!   ([`Program::bind`](crate::scope_ir::Program::bind)) makes an input this source.
//! - **`Export(name, _)`** — arrange the output collection and register its
//!   trace under `<program>::<name>` ([`output_name`]), so a later install can import it.
//!
//! # Lifecycle
//!
//! - **install** builds a dataflow over bound traces + labelled inputs,
//!   publishing its exports. The dataflow's id (`next_dataflow_index`) is kept
//!   for teardown.
//! - **feed** stages updates, as text read at the input's declared shapes or
//!   as columns, at a chosen time or explicitly at the input’s singleton frontier. Updates can
//!   be scheduled into the future.
//! - **load** fills an input from a file or a published trace.
//! - **seal** moves one input’s write frontier or finishes the input.
//! - **spin** waits for each export to reach its commanded write frontier.
//! - **trim** releases readable history on one output.
//! - **drop** evicts a program — gated on its published traces having no live
//!   importer — and calls `worker.drop_dataflow`, which removes the operators
//!   outright and frees their state immediately. The gate is what makes that
//!   unilateral removal safe: nothing live still reads the dropped traces.
//!
//! # Layout
//!
//! This file holds the registry: [`Server`] and what it keeps per program, [`Command`], the
//! published-trace handle [`Published`], and program teardown ([`Server::drop_program`]).
//! The rest is one file per concern, each adding methods to [`Server`]:
//!
//! - `time`: scalar and product timestamps ([`Coord`], [`HostTime`], [`host_dataflow`]);
//! - `sources`: program inputs and diagnostic sources;
//! - `install`: installing a program;
//! - `feed`: feeding and loading inputs;
//! - `read`: snapshots, peeks and export taps;
//! - `diagnostics`: the `diag.*` sources' wiring;
//! - `evaluate`: [`evaluate`], the test suites' entry point.

use std::cell::RefCell;
use std::collections::HashMap;
use std::rc::Rc;

use differential_dataflow::operators::arrange::ShutdownButton;
use differential_dataflow::trace::TraceReader;
use timely::dataflow::operators::CapabilitySet;
use timely::dataflow::ProbeHandle;
use timely::progress::Antichain;
use timely::PartialOrder;
use differential_dataflow::lattice::Lattice;
use timely::worker::Worker;

use crate::runtime::container::Updates;
use crate::ir::Diff;
use crate::scope_ir as st;

mod diagnostics;
mod evaluate;
mod feed;
mod install;
mod read;
mod sources;
mod time;
mod progress;

pub use self::evaluate::{evaluate, evaluate_labelled};
pub use crate::coordinate::Coord;
pub use self::time::{host_dataflow, host_point, host_time, parse_point, parse_width, HostTime};
use self::sources::{InputContainer, ServerInput, COLUMN_BATCH};

/// The name an installed program's output is published under: `<program>::<output>`. Every
/// program has its own namespace, so two programs may name their outputs alike, and one program
/// text may be installed several times under different names. Diagnostic sources (`diag.*`) belong to no program and keep their
/// own names.
pub fn output_name(program: &str, output: &str) -> String {
    format!("{program}::{output}")
}

/// A published export as its readers see it: a trace of corgi chunks.
/// Its declared root width is available from [`Server::trace_width`].
#[derive(Clone)]
pub struct Published(pub crate::backend::corgi::ExportTrace);

impl Published {
    /// Import into `scope` as containers, one per chunk of each batch, read as of `as_of`
    /// (see [`Server::install_read_floor`]), with the import's shutdown button. Each worker reads its own
    /// share.
    pub fn import_containers<'s>(
        &mut self,
        scope: timely::dataflow::Scope<'s, HostTime>,
        name: &str,
        as_of: HostTime,
    ) -> (
        differential_dataflow::Collection<'s, HostTime, HostContainer>,
        ShutdownButton<CapabilitySet<HostTime>>,
    ) {
        debug_assert!(self.0.get_logical_compaction().less_equal(&as_of), "an import as of {as_of:?}, before its trace's compaction frontier");
        let (arranged, shutdown) = self.0.import_core(scope, name);
        (crate::backend::corgi::export_containers(arranged, as_of), shutdown)
    }
}

/// The shapes of the two columns rows are fed and published as: a key's and a value's. An input
/// whose rows are not pairs is fed the row as the key, and a unit value.
pub type ColumnShapes = (corgi::Shape, corgi::Shape);

/// A container of corgi columns at the program time, as a published trace's readers see them.
pub type HostContainer = crate::runtime::container::CorgiContainer;

/// Where an installed entry came from. Only `Program` is writable by `feed`;
#[derive(Clone, Copy, PartialEq)]
enum Origin {
    Program,
    /// A `diag.*` source, fed from the server's own logging at each sample (see [`crate::diag`]).
    Diagnostics,
}

fn fmt_shape((k, v): &ColumnShapes) -> String {
    format!("({k}, {v})")
}

pub use crate::scope_ir::InputId;

/// The error for a label `prog` has no input with.
pub fn no_input(prog: &str, input: &InputId) -> String {
    match input {
        InputId::Number(n) => format!("program {prog:?} has no input {n}"),
        InputId::Name(name) => format!("program {prog:?} has no input named {name:?}"),
    }
}

/// Update times for a batch. Every shard of a per-row batch retains its global admission bounds.
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub enum FeedTimes {
    /// One explicit point or, for `time=now`, the input’s sole frontier element.
    Shared(Option<HostTime>),
    /// One lane per coordinate, accompanied by the least points and width of the whole batch.
    PerRow { lanes: Vec<Vec<u64>>, least: Vec<HostTime>, width: usize },
}

/// A unit of server work, already parsed/lowered/validated on the intake side.
///
/// Serializable so worker 0 can circulate it to every worker; the workers
/// execute it without any further parsing.
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub enum Command {
    /// Install `program` under `name`.
    Install { name: String, program: st::Program },
    /// Update `input` of `prog` with one row, read into columns, at
    /// `time` (`None` for `time=now`).
    Feed {
        prog: String,
        input: InputId,
        columns: Updates,
        time: Option<HostTime>,
    },
    /// Stage one batch of updates, partitioned across the workers.
    FeedBatch { prog: String, input: InputId, columns: Updates, times: FeedTimes },
    /// Move `input` of program `prog` to `frontier` (see [`Server::seal`]).
    Seal { prog: String, input: InputId, frontier: Antichain<HostTime> },
    /// Fill `input` of `prog` from `source` — a published trace or a file path — at the given destination time (the sole input frontier point for `time=now`), each row's
    /// multiplicity scaled by `diff`. Collective: every worker feeds its own
    /// shard of the rows (see [`Server::load`]).
    Load {
        prog: String,
        input: InputId,
        time: Option<HostTime>,
        source: String,
        diff: Diff,
    },
    /// Run until every program's outputs have caught up with their inputs (see [`Server::spin`]).
    Spin,
    /// Sample the diagnostics inputs and advance their clock.
    SampleDiagnostics,
    /// Release the output's history before this time.
    Trim { trace: String, frontier: Option<HostTime> },
    /// Drop the named program.
    Drop { name: String },
    /// Report the registry. The driver assembles it from [`Server::program_info`],
    /// [`Server::trace_info`].
    List,
    /// Stop the server.
    Exit,
}

/// Everything the server holds for one installed program.
struct Installed {
    /// Each input's handle, by its label.
    inputs: HashMap<InputId, ServerInput>,
    /// Names of traces this program imports (for the importer refcount).
    imports: Vec<String>,
    /// Names of traces this program publishes (registry entries it owns).
    exports: Vec<String>,
    /// The timely dataflow id, used to `drop_dataflow` on teardown.
    dataflow_id: usize,
    /// Distinguishes writable program inputs from diagnostic sources.
    origin: Origin,

}

/// Progress and read validity belong to each export, including shared sources.
struct Output {
    /// Number of root time coordinates in this export.
    width: usize,
    /// Installed program that publishes this trace.
    owner: String,
    /// This worker's observed frontier of the export arrangement.
    probe: ProbeHandle<HostTime>,
    /// Logical compaction frontier. Empty once the publisher releases its history.
    since: Antichain<HostTime>,
}

/// A stable, transport-friendly description of one installed dataflow.
#[derive(Clone, Debug)]
pub struct ProgramInfo {
    pub name: String,
    pub inputs: Vec<InputId>,
    pub imports: Vec<String>,
    pub exports: Vec<String>,
    pub origin: &'static str,
}

/// A live registry of installed programs and the traces they publish.
pub struct Server {
    outputs: HashMap<String, Output>,
    /// Read handles for published exports.
    /// After `trim []` the output remains in `outputs` and existing importers keep their own handles.
    traces: HashMap<String, crate::backend::corgi::ExportTrace>,
    /// With export taps: each export's new batches on this worker, drained by `take_changes`: a
    /// standing change stream without a snapshot.
    taps: HashMap<String, crate::backend::corgi::ExportTap>,
    /// `set_export_taps`.
    export_taps: bool,
    /// Installed program name -> its handles and lifecycle bookkeeping.
    programs: HashMap<String, Installed>,
    /// Published trace name -> the shape of its rows: inferred from its producer's program, or
    /// fixed by the diagnostic schema.
    shapes: HashMap<String, ColumnShapes>,
    /// Trace name -> number of installed programs importing it (the drop gate).
    importers: HashMap<String, usize>,
    /// The passes install runs on programs installed afterwards (default all except projection).
    passes: crate::passes::Config,
    /// Next epoch for a sample of worker diagnostics.
    diagnostics_epoch: Coord,
    /// This worker's diagnostics, when they are on: the source of the `diag.*` collections.
    diagnostics: Option<Rc<RefCell<crate::diag::Diagnostics>>>,
}

impl Server {
    /// A fresh server with no installed programs.
    pub fn new() -> Self {
        Server {
            outputs: HashMap::new(),
            traces: HashMap::new(),
            taps: HashMap::new(),
            export_taps: false,
            programs: HashMap::new(),
            shapes: HashMap::new(),
            importers: HashMap::new(),
            passes: crate::passes::Config::default(),
            diagnostics_epoch: Coord::ZERO,
            diagnostics: None,
        }
    }

    fn is_published(&self, name: &str) -> bool {
        self.outputs.contains_key(name)
    }

    /// The passes install runs on programs installed afterwards (default all except projection). None of them is
    /// needed to run a program; they change how, not what, it computes.
    pub fn set_passes(&mut self, passes: crate::passes::Config) {
        self.passes = passes;
    }

    /// The passes install runs, for reports that describe an install.
    pub fn passes(&self) -> crate::passes::Config {
        self.passes
    }

    /// Also keep each export's new batches for [`Server::take_changes`] (default off). Affects
    /// programs installed afterwards.
    pub fn set_export_taps(&mut self, on: bool) {
        self.export_taps = on;
    }

    /// A reader for published trace `name`, for a transient peek or subscription dataflow.
    /// Returns `None` if the server has released its read handle.
    pub fn published(&self, name: &str) -> Option<Published> {
        self.traces.get(name).cloned().map(Published)
    }

    /// The shape of a published trace's rows.
    pub fn trace_shape(&self, name: &str) -> Option<ColumnShapes> {
        self.shapes.get(name).cloned()
    }

    /// The row, a pair, of a published trace or a source install can create on demand.
    pub fn source_shape(&self, name: &str) -> Option<st::RowShape> {
        self.trace_shape(name).or_else(|| crate::diag::shape(name)).map(|(key, val)| corgi::Shape::Prod(vec![key, val]))
    }

    /// The time width of the same sources as [`Server::source_shape`].
    pub fn source_width(&self, name: &str) -> Option<usize> {
        self.trace_width(name).or_else(|| crate::diag::is_source(name).then_some(1))
    }

    /// Whether `prog` has an input labelled `input`.
    pub fn has_input(&self, prog: &str, input: &InputId) -> Result<(), String> {
        let installed = self.programs.get(prog).ok_or_else(|| format!("no program {prog:?}"))?;
        installed.inputs.get(input).map(|_| ()).ok_or_else(|| no_input(prog, input))
    }

    /// Return registry state without coupling a caller to stdout formatting.
    pub fn program_info(&self) -> Vec<ProgramInfo> {
        let mut result: Vec<_> = self
            .programs
            .iter()
            .map(|(name, installed)| {
                let mut inputs: Vec<_> = installed.inputs.keys().cloned().collect();
                inputs.sort();
                ProgramInfo {
                    name: name.clone(),
                    inputs,
                    imports: installed.imports.clone(),
                    exports: installed.exports.clone(),
                    origin: match installed.origin {
                        Origin::Program => "program",
                        Origin::Diagnostics => "diagnostics",
                    },
                }
            })
            .collect();
        result.sort_by(|a, b| a.name.cmp(&b.name));
        result
    }

    pub fn trace_info(&self) -> Vec<(String, usize)> {
        let mut result: Vec<_> = self
            .outputs
            .keys()
            .map(|name| (name.clone(), self.importers.get(name).copied().unwrap_or(0)))
            .collect();
        result.sort_by(|a, b| a.0.cmp(&b.0));
        result
    }

    /// The diagnostic sources that `name` alone imports. They are installed on demand and have
    /// no independent owner, so they are dropped with it.
    fn sole_sources(&self, name: &str) -> Vec<&'static str> {
        let imports = |program: &Installed, source: &str| program.imports.iter().any(|trace| trace == source);
        let Some(installed) = self.programs.get(name) else { return Vec::new() };
        crate::diag::SOURCES.into_iter().filter(|source| imports(installed, source)
            && !self.programs.iter().any(|(other, program)| other != name && imports(program, source))).collect()
    }

    /// The traces that dropping `name` removes: its exports, and the diagnostic sources that it
    /// alone imports. The server counts importing programs; a caller with readers of its own
    /// must release those of these traces first.
    pub fn dropped_with(&self, name: &str) -> Vec<String> {
        let exports = self.programs.get(name).into_iter().flat_map(|installed| installed.exports.iter().cloned());
        exports.chain(self.sole_sources(name).into_iter().map(String::from)).collect()
    }

    /// Drop installed program `name`, releasing its dataflow immediately.
    ///
    /// Refuses (changing nothing) if any trace the program publishes still has a
    /// live importer — drop the consumers first. Otherwise it unregisters the
    /// program's published traces, closes its inputs, and calls
    /// `worker.drop_dataflow`, which removes the operators and frees their state
    /// at once. Safe because the gate guarantees no live dataflow still reads it.
    pub fn drop_program(&mut self, worker: &mut Worker, name: &str) -> Result<(), String> {
        let installed = self
            .programs
            .get(name)
            .ok_or_else(|| format!("no program {:?}", name))?;
        for ex in &installed.exports {
            let live = self.importers.get(ex).copied().unwrap_or(0);
            if live > 0 {
                return Err(format!(
                    "cannot drop {:?}: its trace {:?} has {} live importer(s); drop them first",
                    name, ex, live
                ));
            }
        }

        let sources = self.sole_sources(name);
        let installed = self.programs.remove(name).unwrap();
        for t in &installed.imports {
            if let Some(c) = self.importers.get_mut(t) {
                *c = c.saturating_sub(1);
            }
        }
        for ex in &installed.exports {
            self.importers.remove(ex);
            self.traces.remove(ex);
            self.outputs.remove(ex);
            self.shapes.remove(ex);
            self.taps.remove(ex);
        }
        let id = installed.dataflow_id;
        // Drop the input handles first (closes the inputs while the operators
        // still exist), then remove the dataflow outright.
        drop(installed);
        worker.drop_dataflow(id);
        for source in sources { self.drop_program(worker, source)?; }
        Ok(())
    }

}

impl Default for Server {
    fn default() -> Self {
        Server::new()
    }
}
