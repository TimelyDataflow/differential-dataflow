//! Scope-tree rendering, generic over the substrate.
//!
//! The tree walk — scopes as timely regions, feedback variables, item-order
//! rendering — lives once in `render_tree`, generic over a `Backend`. A
//! backend fixes the differential container and supplies the substrate leaf
//! operators (`linear`/`join`/`reduce`/`arrange`/`inspect`);
//! enter/leave/concat/feedback and dropping child coordinates with `retime` are
//! container-generic. Time is always `ir::Time`; only the container varies.
//!
//! The server is a thin driver: it picks a backend and calls `render_tree`.


pub(crate) mod corgi;

use timely::Container;
use crate::level::Level;
use timely::dataflow::Scope;
use timely::progress::{PathSummary, Timestamp};
use differential_dataflow::{AsCollection, Collection};
use differential_dataflow::operators::iterate::Variable;
use crate::coordinate::Coord;
use differential_dataflow::dynamic::pointstamp::PointStampSummary;
use differential_dataflow::dynamic::feedback_summary;
use differential_dataflow::collection::containers::{Enter, Leave, ResultsIn};

use crate::ir::{Time, LinearOp};
use crate::lambda::{Kernel, ReduceKernel};
use crate::scope_ir as st;
use crate::validate::Code;

/// A rendering substrate: a differential container plus the leaf operators over
/// it. Collections are the plain container-generic `Collection<'s, Time, C>`;
/// only the arrangement type (`Arr`) is substrate-specific, and the walk only
/// ever clones it, so the bound is just `Clone`.
pub(crate) trait Backend {
    /// The differential update container. Region enter/leave (same timestamp)
    /// must be the identity on it, so the walk can recurse into child scopes.
    type Container: Container + Clone
        + ResultsIn<<Time as Timestamp>::Summary>
        + Enter<Time, Time, InnerContainer = Self::Container>
        + Leave<Time, Time, OuterContainer = Self::Container>;
    /// The arrangement produced by `arrange`/`reduce` and consumed by `join`.
    type Arr<'scope>: Clone;

    /// `kernels` are the compiled lambdas of `ops`, one per op, and `None` for an op without one.
    fn linear<'s>(c: Collection<'s, Time, Self::Container>, ops: Vec<LinearOp>, kernels: Vec<Option<Kernel>>, level: Level) -> Collection<'s, Time, Self::Container>;
    /// `level` fixes the width of the arrangement's times.
    fn arrange<'s>(c: Collection<'s, Time, Self::Container>, level: Level) -> Self::Arr<'s>;
    /// Bring an arrangement into a child region. Regions share the timestamp, so this shares
    /// the trace rather than rebuilding it.
    fn enter_region<'s, 'r>(a: Self::Arr<'s>, region: Scope<'r, Time>) -> Self::Arr<'r>;
    fn leave_region<'s, 'r>(a: Self::Arr<'s>, outer: Scope<'r, Time>) -> Self::Arr<'r>;
    fn as_collection<'s>(a: Self::Arr<'s>) -> Collection<'s, Time, Self::Container>;
    fn join<'s>(l: Self::Arr<'s>, r: Self::Arr<'s>, projection: Kernel, level: Level) -> Collection<'s, Time, Self::Container>;
    /// See `scope_ir::Node::HalfJoin`. `level` counts the enclosing loops, which fixes the width of a time
    /// as data.
    fn half_join<'s>(stream: Collection<'s, Time, Self::Container>, arrangement: Self::Arr<'s>, strict: bool, projection: Kernel, level: Level) -> Collection<'s, Time, Self::Container>;
    /// See `scope_ir::Node::Reduce`.
    fn reduce<'s>(a: Self::Arr<'s>, reducer: ReduceKernel, level: Level) -> Self::Arr<'s>;
    fn inspect<'s>(c: Collection<'s, Time, Self::Container>, label: String) -> Collection<'s, Time, Self::Container>;
    /// See [`crate::operator`]. Times have one coordinate unless `operator.reduce`.
    fn host<'s>(scope: Scope<'s, Time>, inputs: Vec<Collection<'s, Time, Self::Container>>, operator: crate::operator::Use, level: Level) -> Collection<'s, Time, Self::Container>;
}

/// Apply `step` to capabilities and rows, advertising the same summary to progress tracking.
fn retime<'s, C>(c: Collection<'s, Time, C>, step: PointStampSummary<Coord>, name: &str) -> Collection<'s, Time, C>
where
    C: Container + ResultsIn<PointStampSummary<Coord>>,
{
    use timely::dataflow::channels::pact::Pipeline;
    use timely::dataflow::operators::generic::{builder_rc::OperatorBuilder, OutputBuilder};
    use timely::dataflow::operators::CapabilitySet;
    use timely::progress::Antichain;

    let mut builder = OperatorBuilder::new(name.to_string(), c.inner.scope());
    let (output, stream) = builder.new_output();
    let mut output = OutputBuilder::from(output);
    let mut input = builder.new_input_connection(c.inner, Pipeline, [(0, Antichain::from_elem(step.clone()))]);
    builder.build(move |_capability| move |_frontier| {
        let mut output = output.activate();
        input.for_each(|cap, data| {
            // A message may carry several times: hold a capability for each, moved as the rows are.
            let caps: CapabilitySet<_> = cap.stamp().iter().filter_map(|t| step.results_in(t)).map(|t| cap.delayed(&t, 0)).collect();
            let mut moved = std::mem::take(data).results_in(&step);
            output.session(&caps).give_container(&mut moved);
        });
    });
    stream.as_collection()
}

/// Which statement built which operators: every operator whose worker-unique identifier is in
/// `first .. end` was rendered from a scope item labelled `label` (see `scope_ir::Scope::labels`).
/// Rendering logs one per item to the logger registered as `"ddir/labels"`, if any. A child
/// scope's items log before the scope's own event, so the first label an operator gets is the
/// most specific.
#[derive(Clone, Debug)]
pub struct LabelEvent {
    pub first: usize,
    pub end: usize,
    pub label: String,
}

/// The container builder of the `"ddir/labels"` logger.
pub type LabelEventBuilder = timely::container::CapacityContainerBuilder<Vec<(std::time::Duration, LabelEvent)>>;

/// A rendered item's value: a collection, or an arrangement.
///
/// Imports are rendered values too, so a driver can hand a scope an arrangement it already
/// maintains (a published trace) and the scope's `arrange`s and joins of it reuse it as is.
pub(crate) enum Rendered<'s, B: Backend> {
    Collection(Collection<'s, Time, B::Container>),
    Arrangement(B::Arr<'s>),
    /// An arrangement that the scope also reads as rows: both forms, so the rows
    /// are flattened out of it once rather than once per use.
    Both(B::Arr<'s>, Collection<'s, Time, B::Container>),
}

impl<'s, B: Backend> Clone for Rendered<'s, B> {
    fn clone(&self) -> Self {
        match self {
            Rendered::Collection(c) => Rendered::Collection(c.clone()),
            Rendered::Arrangement(a) => Rendered::Arrangement(a.clone()),
            Rendered::Both(a, c) => Rendered::Both(a.clone(), c.clone()),
        }
    }
}

impl<'s, B: Backend> Rendered<'s, B> {
    /// Bring the value into a child region. An arrangement enters as the same trace, and rows
    /// already flattened from one enter with it.
    fn enter<'r>(&self, region: Scope<'r, Time>) -> Rendered<'r, B> {
        match self {
            Rendered::Collection(c) => Rendered::Collection(c.clone().enter(region)),
            Rendered::Arrangement(a) => Rendered::Arrangement(B::enter_region(a.clone(), region)),
            Rendered::Both(a, c) => Rendered::Both(B::enter_region(a.clone(), region), c.clone().enter(region)),
        }
    }
    fn leave<'r>(self, outer: Scope<'r, Time>) -> Rendered<'r, B> {
        match self {
            Self::Collection(c) => Rendered::Collection(c.leave(outer)),
            Self::Arrangement(a) => Rendered::Arrangement(B::leave_region(a, outer)),
            Self::Both(a, c) => Rendered::Both(B::leave_region(a, outer), c.leave(outer)),
        }
    }
    pub(crate) fn collection(&self) -> Collection<'s, Time, B::Container> {
        match self {
            Rendered::Collection(c) | Rendered::Both(_, c) => c.clone(),
            Rendered::Arrangement(_) => unreachable!("row reader missing from scope demand"),
        }
    }
    fn with_rows(self, needed: bool) -> Self {
        match self {
            Self::Arrangement(a) if needed => {
                let rows = B::as_collection(a.clone());
                Self::Both(a, rows)
            }
            other => other,
        }
    }
    fn index(self) -> B::Arr<'s> {
        match self {
            Rendered::Arrangement(a) | Rendered::Both(a, _) => a,
            Rendered::Collection(_) => unreachable!("validated index input"),
        }
    }
    /// Only explicit Arrange and root publication can request a build here.
    fn ensure_index(self, level: Level) -> Self {
        match self {
            Self::Collection(c) => Self::Arrangement(B::arrange(c, level)),
            indexed => indexed, // Preserve any shared row stream on reuse.
        }
    }
}

/// A rendered scope item: an operator's value, or a child scope's surrendered
/// exports (loop outputs have already been retimed).
enum RItem<'s, B: Backend> {
    Op(Rendered<'s, B>),
    Sub(Vec<Rendered<'s, B>>),
}

fn resolve<'s, B: Backend>(
    items: &[RItem<'s, B>],
    imports: &[Rendered<'s, B>],
    var_cols: &[Collection<'s, Time, B::Container>],
    r: &st::Ref,
) -> Rendered<'s, B> {
    match r {
        st::Ref::Local(i) => match &items[*i] {
            RItem::Op(rendered) => rendered.clone(),
            RItem::Sub(_) => panic!("Ref::Local points at a child scope"),
        },
        st::Ref::Import(i) => imports[*i].clone(),
        st::Ref::Var(i) => Rendered::Collection(var_cols[*i].clone()),
        st::Ref::ChildExport(i, j) => match &items[*i] {
            RItem::Sub(exports) => exports[*j].clone(),
            RItem::Op(_) => panic!("Ref::ChildExport points at an operator"),
        },
    }
}

/// Flatten each arrangement once for local row readers. A region passes
/// indexes through. A loop has to retime every export as rows.
fn row_readers(s: &st::Scope) -> std::collections::HashSet<st::Ref> {
    let mut rows = std::collections::HashSet::new();
    for b in &s.binds { rows.insert(b.value.clone()); }
    if s.kind == st::ScopeKind::Loop {
        rows.extend(s.exports.iter().map(|e| e.value.clone()));
    }
    // An Arrange may reuse its input. Propagate its readers back to share
    // one flattening even across several names for the same index.
    for (i, item) in s.items.iter().enumerate().rev() {
        if let st::Item::Op(n) = item {
            for (r, access) in n.inputs() {
                if access == st::Access::Rows || (access == st::Access::Ensure && rows.contains(&st::Ref::Local(i))) {
                    rows.insert(r.clone());
                }
            }
        }
    }
    rows
}

/// Render feedback variables first, then items in order, then close the loops.
/// Export each value as rendered so regions and root publication can share indexes.
/// `code` holds the compiled lambdas of the scope's items, in order.
pub(crate) fn render_tree<'s, B: Backend>(
    s: &st::Scope,
    scope: Scope<'s, Time>,
    level: Level,
    imports: Vec<Rendered<'s, B>>,
    code: Vec<Code>,
) -> Vec<Rendered<'s, B>> {
    let rows = row_readers(s);
    let imports: Vec<_> = imports.into_iter().enumerate().map(|(k, imp)| imp.with_rows(rows.contains(&st::Ref::Import(k)))).collect();
    let mut var_handles: Vec<Option<Variable<'s, Time, B::Container>>> = Vec::new();
    let mut var_cols: Vec<Collection<'s, Time, B::Container>> = Vec::new();
    for _ in &s.vars {
        let step = feedback_summary::<Coord>(level.width(), Coord::ONE);
        let (var, col) = Variable::new(scope, step);
        var_handles.push(Some(var));
        var_cols.push(col);
    }

    let labels = (s.labels.len() == s.items.len()).then_some(&s.labels);
    let label_logger = labels.and_then(|_| scope.worker().logger_for::<LabelEventBuilder>("ddir/labels"));
    let mut items: Vec<RItem<'s, B>> = Vec::new();
    for (index, (item, code)) in s.items.iter().zip(code).enumerate() {
        let first = scope.worker().peek_identifier();
        match (item, code) {
            (st::Item::Op(node), code) => {
                let rendered = match (node, code) {
                    (st::Node::Linear { input, ops }, Code::Linear(kernels)) => {
                        let c = resolve(&items, &imports, &var_cols, input).collection();
                        Rendered::Collection(B::linear(c, ops.clone(), kernels, level))
                    },
                    (st::Node::Concat(refs), _) => {
                        let collection = |r| resolve(&items, &imports, &var_cols, r).collection();
                        Rendered::Collection(match refs.as_slice() {
                            [one] => collection(one),
                            _ => differential_dataflow::collection::concatenate(scope, refs.iter().map(collection)),
                        })
                    },
                    (st::Node::Arrange(r), _) => resolve(&items, &imports, &var_cols, r).ensure_index(level),
                    (st::Node::Join { left, right, .. }, Code::Join(projection)) => {
                        let l = resolve(&items, &imports, &var_cols, left).index();
                        let r = resolve(&items, &imports, &var_cols, right).index();
                        Rendered::Collection(B::join(l, r, projection, level))
                    },
                    (st::Node::HalfJoin { stream, arrangement, strict, .. }, Code::Join(projection)) => {
                        let c = resolve(&items, &imports, &var_cols, stream).collection();
                        let a = resolve(&items, &imports, &var_cols, arrangement).index();
                        Rendered::Collection(B::half_join(c, a, *strict, projection, level))
                    },
                    (st::Node::Reduce { input, .. }, Code::Reduce(reducer)) => {
                        let a = resolve(&items, &imports, &var_cols, input).index();
                        Rendered::Arrangement(B::reduce(a, reducer, level))
                    },
                    (st::Node::Inspect { input, label }, _) => {
                        let c = resolve(&items, &imports, &var_cols, input).collection();
                        Rendered::Collection(B::inspect(c, label.clone()))
                    },
                    (st::Node::Host { inputs, .. }, Code::Host(operator)) => {
                        let inputs = inputs.iter().map(|r| resolve(&items, &imports, &var_cols, r).collection()).collect();
                        Rendered::Collection(B::host(scope, inputs, operator, level))
                    },
                    // Named, so that a new kind of node is a compile error here.
                    (st::Node::Linear { .. } | st::Node::Join { .. } | st::Node::HalfJoin { .. } | st::Node::Reduce { .. } | st::Node::Host { .. }, _) =>
                        unreachable!("validation compiles each operator's lambdas"),
                };
                items.push(RItem::Op(rendered.with_rows(rows.contains(&st::Ref::Local(index)))));
            },
            (st::Item::Sub(child), Code::Sub(code)) => {
                let child_imports: Vec<Rendered<'s, B>> = child.imports.iter().map(|imp| match &imp.from {
                    st::Source::Parent(r) => resolve(&items, &imports, &var_cols, r),
                    other => panic!("non-root scope with external source {:?}", other),
                }).collect();
                let exported = scope.region_named(&child.name, |region| {
                    let entered = child_imports.iter().map(|imp| imp.enter(region)).collect();
                    let exports = render_tree::<B>(child, region, level.enter(child.kind), entered, code);
                    exports.into_iter().map(|value| match child.kind {
                        st::ScopeKind::Loop => Rendered::Collection(value.collection().leave(scope)),
                        st::ScopeKind::Region => value.leave(scope),
                    }).collect::<Vec<_>>()
                });
                let left = exported.into_iter().enumerate().map(|(j, value)| match child.kind {
                    st::ScopeKind::Loop => Rendered::Collection(retime(value.collection(), PointStampSummary {
                        retain: Some(level.width()), actions: Vec::new(),
                    }, "LeaveDynamic")),
                    st::ScopeKind::Region => value.with_rows(rows.contains(&st::Ref::ChildExport(index, j))),
                }).collect();
                items.push(RItem::Sub(left));
            },
            (st::Item::Sub(_), _) => unreachable!("a scope's code is a scope's"),
        }
        if let (Some(logger), Some(labels)) = (&label_logger, labels) {
            let end = scope.worker().peek_identifier();
            logger.log(LabelEvent { first, end, label: labels[index].clone() });
        }
    }
    if let Some(logger) = &label_logger {
        logger.flush();
    }

    for bind in &s.binds {
        let mut c = resolve(&items, &imports, &var_cols, &bind.value).collection();
        // Outside loops each step is visible. An update and its retraction at the same time
        // could both circulate at every later step along the last coordinate.
        // Arranging the bound value nets them first.
        if level.depth == 0 {
            c = B::as_collection(B::arrange(c, level));
        }
        var_handles[bind.var].take().expect("bind: variable already bound").set(c);
    }

    s.exports.iter().map(|e| resolve(&items, &imports, &var_cols, &e.value)).collect()
}
