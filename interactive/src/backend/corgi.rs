//! The corgi rendering substrate: corgi columns are the native representation on dataflow edges,
//! arrangements are chains of sorted columnar chunks (`ChunkSpine<CorgiChunk>`, cursor-less), and
//! scalar logic runs columnar via `eval_graph`.
//!
//! All `Backend` methods are corgi-native: `linear` folds a `LinearOp` chain over each container
//! ([`apply_ops`]); `arrange` ingests columns without
//! a row round-trip; `join`, `reduce` and `half_join` are DD's tactics implemented over the
//! columnar chunks ([`CorgiJoinTactic`], [`CorgiReduceTactic`], [`CorgiHalfJoinTactic`]).

use crate::level::Level;
use timely::dataflow::Scope;
use timely::dataflow::channels::pact::Pipeline;
use timely::dataflow::operators::generic::Operator;
use timely::progress::{Antichain, Timestamp};

use differential_dataflow::AsCollection;
use differential_dataflow::Collection;
use differential_dataflow::operators::join::join_with_tactic;
use differential_dataflow::operators::reduce::reduce_with_tactic;
use differential_dataflow::trace::Span;
use differential_dataflow::trace::chunk::ChunkBatch;
use differential_dataflow::operators::arrange::arrangement::arrange_core;
use differential_dataflow::operators::arrange::{Arranged, TraceAgent};
use differential_dataflow::trace::chunk::{Chunk, ChunkBatcher};

use corgi::arrange::gather;
use corgi::Value as CValue;

use crate::backend::Backend;
use crate::runtime::chunk::{recover_key, CorgiChunk, CorgiChunker};
use crate::runtime::col_times::ColTime;
use crate::runtime::container::CorgiContainer;
use crate::runtime::exchange::CorgiPact;
use crate::runtime::half_join::{CorgiHalfJoinTactic, HalfJoinBatcher};
use crate::runtime::join::CorgiJoinTactic;
use differential_dogs3::operators::half_join::half_join_with_tactic;
use crate::runtime::reduce::CorgiReduceTactic;
use crate::lambda::{compile_flatmap, compile_join_function, compile_predicate, compile_projection};
use corgi::{Graph, NumOp, Shape};
use crate::ir::{Diff, Lambda, LinearOp, Reducer, Time};
use crate::scope_ir as st;

/// The corgi container on dataflow edges, and the columnar trace — the shorthands the `Backend`
/// methods below are written in terms of.
type CC = CorgiContainer<Time, Diff>;
type CTrace = differential_dataflow::trace::chunk::ChunkSpine<CorgiChunk<Time, Diff>>;

/// The compiled form of one `LinearOp`, at the shapes of the batches it reads, which install
/// inferred. A chain compiles once, when the operator is built; every batch reuses the graph, and
/// a batch of other shapes is the invariant violation, not a recompile.
pub(crate) struct Plan {
    shape: (Shape, Shape),
    /// The op's graph; `None` for the ops that compile none.
    graph: Option<Graph<NumOp>>,
}

impl Plan {
    /// `op` compiled at the shapes `kshape` and `vshape` it reads. A type error is a panic with
    /// corgi's message: install type-checked the program, so it is not reached. `level` is the
    /// op's root width and scope depth, which fix the width of a time as data.
    fn new(op: &LinearOp, kshape: Shape, vshape: Shape, level: Level) -> Plan {
        let (k, v) = (&kshape, &vshape);
        let (what, graph) = match op {
            LinearOp::Project(p) => ("map", Some(compile_projection(p, &[kshape.clone(), vshape.clone()]).map(|c| c.graph().clone()))),
            LinearOp::Filter(cond) => ("filter", Some(compile_predicate(cond, k, v))),
            LinearOp::FlatMap(list) => ("flatmap", Some(compile_flatmap(list, k, v))),
            LinearOp::JoinFunction(lambda) => ("join_function", Some(compile_join_function(lambda, k, v, level.width()))),
            LinearOp::Negate | LinearOp::Lift => ("", None),
        };
        let graph = graph.map(|g| g.unwrap_or_else(|e| panic!("{what}: type error at shapes ({kshape}, {vshape}): {e}")));
        Plan { shape: (kshape, vshape), graph }
    }

    /// The graph, for a batch of these shapes.
    fn graph(&self, kshape: &Shape, vshape: &Shape) -> &Graph<NumOp> {
        let (k, v) = &self.shape;
        assert!(k == kshape && v == vshape, "a batch of shape ({kshape}, {vshape}) reached an operator compiled at ({k}, {v})");
        self.graph.as_ref().expect("an op that compiles a graph")
    }
}

/// Apply a `LinearOp` chain to one corgi container (the corgi-native compute per batch).
/// Project = corgi `eval_graph`; Filter = corgi mask + `gather`; FlatMap = `eval_graph` to a list
/// column + a structural explode; Negate = Rust. Every slot is columnar — there is no row-wise
/// path inside the dataflow — and each op's graph was compiled when the operator was built
/// (`plans`). An empty batch passes through untouched: it has no rows to compute.
/// The data<->time ops are columnar and total: Lift reads every lane of `times` into `vals`; JoinFunction
/// explodes its list column as FlatMap does and joins each element's time lanes into `times`.
/// `level` locates the iteration coordinate and fixes the number of lanes as data.
fn apply_ops(mut c: CC, ops: &[LinearOp], level: Level, plans: &[Plan]) -> CC {
    // A container with no rows may have no SHAPE either, and each op below checks its batch's
    // shapes: an empty batch passes through untouched (every `LinearOp` maps zero rows to zero
    // rows), and nothing downstream reads its shape — `CorgiChunker::push_into` drops empty
    // containers before they reach `concat_blocks`, the one place shapes must agree. The check
    // belongs at the top of the LOOP, not before it: a filter can empty a batch mid-chain, and
    // the next op in the same `ops` slice must not check the erased container.
    for (op, plan) in ops.iter().zip(plans) {
        if c.times.is_empty() {
            return c;
        }
        let (kshape, vshape) = (corgi::shape_of_value(&c.keys), corgi::shape_of_value(&c.vals));
        c = match op {
            LinearOp::Project(_) => {
                let g = plan.graph(&kshape, &vshape);
                let mut cols = corgi::eval_graph(g, CValue::Prod(vec![c.keys, c.vals])).into_prod("linear project").unwrap();
                let vals = cols.pop().unwrap();
                let keys = cols.pop().unwrap();
                CorgiContainer { keys, vals, times: c.times, diffs: c.diffs }
            }
            LinearOp::Filter(_) => {
                let g = plan.graph(&kshape, &vshape);
                let mask = corgi::eval_graph(g, CValue::Prod(vec![c.keys.clone(), c.vals.clone()]));
                let mask = mask.as_i64("filter mask").unwrap();
                let keep: Vec<usize> = (0..mask.len()).filter(|&i| mask[i] != 0).collect();
                let keys = gather(&c.keys, &keep);
                let vals = gather(&c.vals, &keep);
                let times = c.times.gather(&keep);
                let diffs = keep.iter().map(|&i| c.diffs[i]).collect();
                CorgiContainer { keys, vals, times, diffs }
            }
            // Diffs wrap: the least diff is its own negation.
            LinearOp::Negate => {
                for d in c.diffs.iter_mut() {
                    *d = d.wrapping_neg();
                }
                c
            }
            // A time as data is the root coordinates and one per scope: `level.width()` lanes, the
            // column's own, shared. Keys, times and diffs are untouched.
            LinearOp::Lift => {
                debug_assert_eq!(c.times.width(), level.width(), "lift: times of another width than the scope's");
                let vals = CValue::Prod(vec![c.vals, c.times.value()]);
                CorgiContainer { keys: c.keys, vals, times: c.times, diffs: c.diffs }
            }
            LinearOp::JoinFunction(_) => {
                let g = plan.graph(&kshape, &vshape);
                // The explode is FlatMap's: the list's flat element storage holds the new key,
                // val, time and diff columns, and each row's span in the bounds is a repeat map
                // carrying its time and diff across. Each time lane then joins in by `join_lane`,
                // a negative coordinate being below the minimum, zero, which the max leaves alone.
                // The diffs multiply in one pass, and wrap as corgi's do.
                let (bounds, elems) =
                    corgi::eval_graph(g, CValue::Prod(vec![c.keys, c.vals])).into_list("join_function list").unwrap();
                let mut elem = elems.into_prod("join_function element").unwrap();
                let d2 = elem.pop().unwrap().into_i64("join_function diff").unwrap();
                // A time of one coordinate may be written bare, an integer rather than a tuple.
                let lanes = match elem.pop().unwrap() {
                    CValue::Prod(lanes) => lanes,
                    lane => vec![lane],
                };
                let mut row = elem.pop().unwrap().into_prod("join_function row").unwrap();
                let vals = row.pop().unwrap();
                let keys = row.pop().unwrap();
                let mut reps = Vec::with_capacity(d2.len());
                let mut start = 0usize;
                for (r, &end) in bounds.to_vec().iter().enumerate() {
                    reps.extend(std::iter::repeat_n(r, end - start));
                    start = end;
                }
                let mut times = c.times.gather(&reps);
                for (j, lane) in lanes.iter().enumerate() {
                    times.join_lane(j, &lane.as_i64("join_function time lane").unwrap());
                }
                let diffs = reps.iter().zip(d2).map(|(&r, d)| c.diffs[r].wrapping_mul(d)).collect();
                CorgiContainer { keys, vals, times, diffs }
            }
            LinearOp::FlatMap(_) => {
                let g = plan.graph(&kshape, &vshape);
                // The flat element storage is already the output rows. Repeat only time/diff.
                let (bounds, elems) =
                    corgi::eval_graph(g, CValue::Prod(vec![c.keys, c.vals])).into_list("flatmap list").unwrap();
                let mut row = elems.into_prod("flatmap row").unwrap();
                let vals = row.pop().unwrap();
                let keys = row.pop().unwrap();
                // Enlist's uniform 1:1 case can retain the original metadata columns.
                if bounds.strided() == Some(1) {
                    c = CorgiContainer { keys, vals, times: c.times, diffs: c.diffs };
                    continue;
                }
                let ends = bounds.to_vec();
                let mut start = 0;
                let zero_or_one = ends.iter().all(|&end| {
                    let len = end - start;
                    start = end;
                    len <= 1
                });
                let mut reps = Vec::with_capacity(ends.last().copied().unwrap_or(0));
                start = 0;
                for (r, end) in ends.into_iter().enumerate() {
                    if zero_or_one {
                        if end != start { reps.push(r); }
                    } else {
                        reps.extend(std::iter::repeat_n(r, end - start));
                    }
                    start = end;
                }
                CorgiContainer { keys, vals, times: c.times.gather(&reps),
                    diffs: reps.iter().map(|&r| c.diffs[r]).collect() }
            }
        };
    }
    c
}

/// The corgi backend's arrangement: one a program built, or a published export it imported.
/// Both are the same trace type at the same time, so every operator reads either in place.
///
/// An import is read as of `since`, the time its reader started: a published trace has compacted
/// to that time, from which on its accumulations are correct, and before which its batches can
/// hold counts no time had. Every reader advances the times it draws to `since`: a collection as
/// it flattens the chunks, a join, reduce or half join in its tactic. An
/// arrangement the program built is read as it is, which `since` at the minimum says.
///
/// A reader starts at one point at or beyond the imported trace's retained read floor.
/// Its frontier is the one time `since`, which is what the tactics take.
///
/// Readers read times at `width` lanes, the width of the scope the arrangement is read in. The
/// trace's batches may be narrower: an arrangement entered into a nested scope keeps the batches
/// of the scope that built it, and an import may be of a trace of fewer root coordinates than the
/// program's. Readers read such batches as `width` lanes, the missing ones zeros, as they load them.
#[derive(Clone)]
pub(crate) struct Arr<'scope> {
    pub(crate) arranged: Arranged<'scope, TraceAgent<CTrace>>,
    pub(crate) since: Time,
    pub(crate) width: usize,
}

impl<'scope> Arr<'scope> {
    /// An arrangement the program built at `width`, read as it is.
    fn built(arranged: Arranged<'scope, TraceAgent<CTrace>>, width: usize) -> Self {
        Arr { arranged, since: Time::minimum(), width }
    }
}

/// The time each coordinate of `t` less one, at least zero: the half join's compaction of its
/// arrangement. Every later stream time is at or beyond some such frontier element, and advancing
/// arranged times to it keeps their order against those stream times, strict and not.
fn step_back(t: &Time, out: &mut Antichain<Time>) {
    out.insert(Time::new(t.iter().map(|x| x.saturating_sub(1)).collect()));
}

/// The updates of a stream of columnar batches, as corgi containers, read as of `since`, their
/// times at `width` lanes.
///
/// Each chunk already IS a columnar container: its key/val columns clone by Arc bump,
/// so a chunk becomes a `CorgiContainer` for the price of copying its time lanes and
/// its diffs. One container per chunk — no concatenation, no gather, no
/// columns→rows→columns round-trip. The copied time lanes are advanced to `since` in
/// place, one lane-wise max; a container's rows may then coincide, which the arrange
/// that reads them consolidates. A chunk narrower than `width` gains lanes of zeros.
fn chunk_containers<'s, T: ColTime>(
    stream: timely::dataflow::Stream<'s, T, Vec<Span<T, std::rc::Rc<ChunkBatch<CorgiChunk<T, Diff>>>>>>,
    name: &str,
    since: T,
    width: usize,
) -> Collection<'s, T, CorgiContainer<T, Diff>> {
    let since = (since != T::minimum()).then(|| Antichain::from_elem(since));
    stream
        .unary(Pipeline, name, move |_, _| {
            move |input, output| {
                input.for_each(|cap, data| {
                    let mut session = output.session(&cap);
                    for batch in data.iter() {
                        let Some(payload) = batch.inner.clone() else { continue };
                        for ch in payload.chunks.iter().filter(|c| c.len() > 0) {
                            let mut times = ch.times().padded(width);
                            if let Some(since) = &since {
                                times.advance_by(since.borrow(), times.len());
                            }
                            let mut c = CorgiContainer {
                                // Drop the arrangement's leading identifier lane: edges carry
                                // the key the program wrote, so `$0` indexes what it always did.
                                keys: recover_key(ch.keys()),
                                vals: ch.vals().clone(),
                                times,
                                diffs: ch.diffs().to_vec(),
                            };
                            session.give_container(&mut c);
                        }
                    }
                });
            }
        })
        .as_collection()
}

/// The corgi rendering substrate. An uninhabited type used only as a type-level tag: it
/// carries the [`Backend`] impl (a namespace of rendering functions selected by type) and is
/// never a value — rendering goes through `render_tree::<CorgiBackend>`. The empty enum (vs a
/// unit struct) makes constructing one impossible, signalling "type only".
pub(crate) enum CorgiBackend {}

impl Backend for CorgiBackend {
    type Container = CC;
    type Arr<'scope> = Arr<'scope>;

    fn linear<'s>(c: Collection<'s, Time, CC>, ops: Vec<LinearOp>, level: Level, (k, v): st::RowShape) -> Collection<'s, Time, CC> {
        // Container-level: fold the LinearOp chain over each corgi batch (no inter-op transcode).
        // `level` is the scope depth, which fixes the number of time lanes.
        // Every op compiles now, at the shape it will see.
        let steps = crate::shapes::linear_shapes(&ops, k, v, level).expect("install inferred these shapes");
        let plans: Vec<Plan> = ops.iter().zip(steps).map(|(op, (key, val))| Plan::new(op, key, val, level)).collect();
        c.inner
            .unary(Pipeline, "CorgiLinear", move |_, _| {
                move |input, output| {
                    input.for_each(|cap, data| {
                        let mut out = apply_ops(std::mem::take(data), &ops, level, &plans);
                        output.session(&cap).give_container(&mut out);
                    });
                }
            })
            .as_collection()
    }

    fn arrange<'s>(c: Collection<'s, Time, CC>, level: Level) -> Self::Arr<'s> {
        // This is the backend's ONE inter-worker data movement. `CorgiPact` partitions each
        // container by the structural hash of its key column and gathers each destination's rows
        // into fresh contiguous columns, so every update for a key reaches one worker and both
        // sides of a join agree which. Every other operator here is key-local given correctly
        // placed arrangements, which is why substituting this for `Pipeline` is the whole of
        // multi-worker support. At one worker timely's `Exchange` short-circuits to a direct
        // push, so the single-worker path costs nothing.
        //
        // Column-native ingest: `CorgiChunker` sort-consolidates each input `CorgiContainer`'s
        // columns straight into a `CorgiChunk` (no drain-to-rows), then the standard chunk batcher +
        // builder. No columns→rows→columns round-trip at the arrangement boundary.
        Arr::built(arrange_core::<_, CC, _, CTrace>(
            c.inner,
            CorgiPact,
            "CorgiArrange",
            ChunkBatcher::<CorgiChunker<Time, Diff>, _>::new,
        ), level.width())
    }

    fn as_collection<'s>(a: Self::Arr<'s>) -> Collection<'s, Time, CC> {
        chunk_containers(a.arranged.stream, "CorgiAsCollection", a.since, a.width)
    }

    fn join<'s>(l: Self::Arr<'s>, r: Self::Arr<'s>, projection: &Lambda, ((k, v0), (_, v1)): (st::RowShape, st::RowShape)) -> Collection<'s, Time, CC> {
        // The join tactic works a block of keys at a time under the driver's fuel. It compiles
        // the projection once, now, at both inputs' shapes, and emits corgi columns directly as
        // `CorgiContainer`s: column-native, no row round-trip.
        //
        // An import is read as of its time. Reading one input as of a time `s` or both gives the
        // same output when the other's times are at or beyond `s` (`(t0 ∨ s) ∨ t1 = t0 ∨ t1`
        // then), as every program time is; two imports share one time. So the join reads both
        // inputs as of the join of the two times, a one-element frontier as `Arr` says.
        // Arrangements the program built have `since` at the minimum, where reading as of it
        // changes no time, so every join compiles to one operator.
        let since = differential_dataflow::lattice::Lattice::join(&l.since, &r.since);
        // Both inputs are of one scope, and read at its width.
        debug_assert_eq!(l.width, r.width, "join: inputs read at two widths");
        let tactic = CorgiJoinTactic::new(&projection.on_join_columns(), [k, v0, v1], since, l.width);
        join_with_tactic::<_, _, _, CC>(l.arranged, r.arranged, "Join", tactic).as_collection()
    }

    fn half_join<'s>(stream: Collection<'s, Time, CC>, arrangement: Self::Arr<'s>, strict: bool, projection: &Lambda, level: Level, ((k, v0), (_, v1)): (st::RowShape, st::RowShape)) -> Collection<'s, Time, CC> {
        // dogs3's driver owns progress and yielding; corgi supplies when an update is unblocked
        // (`HalfJoinBatcher`), and which released updates meet which arranged rows
        // (`CorgiHalfJoinTactic`).
        // `CorgiPact` places each update on the worker holding its key, as `arrange` placed the rows.
        // The stream's value is `(val, time)`, as `lift` makes it; the projection reads the val.
        //
        // An imported arrangement is read as of `since`, as a join's or reduce's is: the import's
        // rows also reach the program as a stream read as of `since` (through `as_collection`),
        // and a delta join meets each pair exactly once only if both paths compare the same times.
        // The tactic reads every arranged time as of `since`, in every unit, since the total
        // order the half join compares in is not preserved by advancing even against later stream
        // times. An arrangement the program built has `since` at the minimum, where that changes
        // no time, so every half join compiles to one operator.
        let Shape::Prod(mut v0) = v0 else { panic!("half_join: a stream value of shape {v0}, not (val, time)") };
        let Arr { arranged, since, width } = arrangement;
        debug_assert_eq!(width, level.width(), "half_join: an arrangement read at another width than the scope's");
        let tactic = CorgiHalfJoinTactic::new(projection, level.width(), [k, v0.swap_remove(0), v1], strict, &since);
        let yielding = |_timer: std::time::Instant, count: usize| count > 1_000_000;
        half_join_with_tactic(stream.inner, arranged, CorgiPact, step_back, yielding, HalfJoinBatcher::new(strict, level.width()), tactic).as_collection()
    }
    fn reduce<'s>(a: Self::Arr<'s>, reducer: &Reducer, limit: Option<usize>, shape: st::RowShape) -> Self::Arr<'s> {
        // An import is read as of its time; the output is the program's own, read as it is.
        let Arr { arranged, since, width } = a;
        let tactic = CorgiReduceTactic::new(reducer.clone(), limit, shape, since, width);
        Arr::built(reduce_with_tactic::<_, CTrace, _>(arranged, "CorgiReduce", tactic), width)
    }

    fn inspect<'s>(c: Collection<'s, Time, CC>, label: String) -> Collection<'s, Time, CC> {
        use std::fmt::Write;
        c.inner
            .unary(Pipeline, "CorgiInspect", move |_, _| {
                let mut line = String::new();
                move |input, output| {
                    input.for_each(|cap, data| {
                        let mut cont = std::mem::take(data);
                        if !cont.times.is_empty() {
                            // The batch's columns, as corgi shows them. Formatted before taking
                            // stderr's lock: nested Debug output otherwise writes many small
                            // fragments while holding it.
                            line.clear();
                            writeln!(&mut line, "  [{label}] keys={:?} vals={:?} times={:?} diffs={:?}", cont.keys, cont.vals, cont.times.to_vec(), cont.diffs).unwrap();
                            eprint!("{line}");
                        }
                        output.session(&cap).give_container(&mut cont);
                    });
                }
            })
            .as_collection()
    }

    fn enter_region<'s, 'r>(a: Self::Arr<'s>, region: Scope<'r, Time>) -> Self::Arr<'r> {
        Arr { arranged: a.arranged.enter_region(region), since: a.since, width: a.width + 1 }
    }
}

/// A root import for [`render_program`]: corgi containers, or a published export read as of the
/// time the program starts.
#[allow(clippy::large_enum_variant)] // One per import, consumed as the program renders.
pub(crate) enum CorgiImport<'s> {
    Columns(Collection<'s, Time, CC>),
    Export(Arr<'s>),
}

/// Render the root scope `s` with the corgi substrate ([`crate::backend::render_scope`]) at the
/// `shapes` install inferred, and arrange each export. A published export arrives as its
/// producer's arrangement, which the program's `arrange`s, joins, and reduces read in place; an
/// export that is already an arrangement is returned as it is. Shape ascriptions are the
/// driver's to check, before it renders.
pub(crate) fn render_program<'s>(
    s: &st::Scope,
    scope: Scope<'s, Time>,
    imports: Vec<CorgiImport<'s>>,
    shapes: &crate::shapes::ScopeShapes,
    root: usize,
) -> Vec<Arranged<'s, ExportTrace>> {
    assert_eq!(s.imports.len(), imports.len());
    let imports = imports.into_iter().map(|imp| match imp {
        CorgiImport::Columns(c) => crate::backend::Rendered::Collection(c),
        CorgiImport::Export(a) => crate::backend::Rendered::Arrangement(a),
    }).collect();
    let rendered = crate::backend::render_scope::<CorgiBackend>(s, scope, Level::root(root), imports, shapes);
    // An export that is not already an arrangement is arranged here, after its statement has
    // rendered: label those operators with the export, for diagnostics.
    let logger = scope.worker().logger_for::<crate::backend::LabelEventBuilder>("ddir/labels");
    let arranged = rendered.iter().zip(&s.exports).map(|(r, export)| {
        let first = scope.worker().peek_identifier();
        // A re-exported import is the producer's arrangement; its own readers import it as of
        // the times they start.
        let arranged = r.arrange(Level::root(root)).arranged;
        if let Some(logger) = &logger {
            let end = scope.worker().peek_identifier();
            logger.log(crate::backend::LabelEvent { first, end, label: format!("output {}", export.name) });
        }
        arranged
    }).collect();
    if let Some(logger) = &logger { logger.flush(); }
    arranged
}

/// A published export: a trace of corgi chunks at the program time, as the program built it.
pub(crate) type ExportTrace = TraceAgent<CTrace>;

/// Arrange a collection of times of `width` lanes as a published trace.
pub(crate) fn arrange_export<'s>(c: Collection<'s, Time, CC>, width: usize) -> Arranged<'s, ExportTrace> {
    CorgiBackend::arrange(c, Level::root(width)).arranged
}

/// The batches an export's arrangement has produced on this worker, not yet taken.
pub(crate) type ExportTap = std::rc::Rc<std::cell::RefCell<Vec<<ExportTrace as differential_dataflow::trace::TraceReader>::Batch>>>;

/// The updates in `batches`, one container per non-empty chunk. A chunk's key and value columns
/// are shared with the container, not copied.
pub(crate) fn batch_containers(batches: Vec<<ExportTrace as differential_dataflow::trace::TraceReader>::Batch>) -> Vec<CC> {
    batches.iter().flat_map(|batch| batch.chunks.iter().filter(|c| c.len() > 0)).map(|ch| CorgiContainer {
        keys: recover_key(ch.keys()),
        vals: ch.vals().clone(),
        times: ch.times().clone(),
        diffs: ch.diffs().to_vec(),
    }).collect()
}

/// Record each batch the arrangement emits into `tap`, passing the stream through.
pub(crate) fn tap_export<'s>(a: &Arranged<'s, ExportTrace>, tap: ExportTap) -> timely::dataflow::Stream<'s, Time, Vec<Span<Time, <ExportTrace as differential_dataflow::trace::TraceReader>::Batch>>> {
    a.stream.clone().unary(Pipeline, "ExportTap", move |_, _| {
        move |input, output| {
            input.for_each(|cap, data| {
                tap.borrow_mut().extend(data.iter().filter_map(|b| b.inner.clone()));
                output.session(&cap).give_container(data);
            });
        }
    })
}

/// The updates of an imported columnar export, as corgi containers, read as of `since` (see
/// [`Arr`]), their times at `width` lanes.
pub(crate) fn export_containers<'s>(a: Arranged<'s, ExportTrace>, since: Time, width: usize) -> Collection<'s, Time, CC> {
    chunk_containers(a.stream, "ExportContainers", since, width)
}
